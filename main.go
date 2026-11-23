// main executable.
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/alecthomas/kong"
	"github.com/bluenviron/gomavlib/v4"
	"github.com/bluenviron/gomavlib/v4/pkg/dialect"
	"github.com/bluenviron/gomavlib/v4/pkg/message"
	"github.com/bluenviron/mavp2p/pkg/dumper"
	"github.com/bluenviron/mavp2p/pkg/errorman"
	"github.com/bluenviron/mavp2p/pkg/fifofilter"
	"github.com/bluenviron/mavp2p/pkg/messageman"
	"gopkg.in/yaml.v3"
)

var version = "v0.0.0"

var (
	reArgs   = regexp.MustCompile("^([a-z]+):(.+)$")
	reSerial = regexp.MustCompile("^(.+?):([0-9]+)$")
)

// generateDialect 返回协议定制后的最小 dialect。
//
// 协议（10_deviceID与payload加密公共规范.md §2.2/§3.2）下 mavp2p 是「不解密的
// 有状态会话路由器」：加密任务帧按原样透传、明文待命心跳（msgID=0）与 QGC
// 登记心跳（msgID=80005）按帧头 deviceID 号段 + payload 长度判别。因此 **dialect
// 必须保持空**：
//
//   - 任何在 dialect 内的消息一旦以加密帧出现（任务帧全部加密，含 HEARTBEAT、
//     遥测等），gomavlib 会把它解码成结构化消息、转发时重新编码成明文而损坏；
//   - 路由决策只依赖帧头 deviceID 号段、来源 socketID（channel）、msgID 与
//     payload 长度，不依赖消息字段解码（见 pkg/messageman）。
//
// 消息一律以 message.MessageRaw 透传，frame.Reader 对未知消息不丢帧、不校验
// CRC（frame/reader.go），frame.Writer 对 MessageRaw 原样写出（frame/writer.go）。
func generateDialect() *dialect.Dialect {
	return &dialect.Dialect{Version: 3, Messages: []message.Message{}}
}

type endpointType struct {
	args string
	desc string
	make func(args string) (gomavlib.Endpoint, error)
}

var endpointTypes = map[string]endpointType{
	"serial": {
		"port:baudrate",
		"serial",
		func(args string) (gomavlib.Endpoint, error) {
			matches := reSerial.FindStringSubmatch(args)
			if matches == nil {
				return nil, fmt.Errorf("invalid address")
			}

			dev := matches[1]
			baud, _ := strconv.Atoi(matches[2])

			return &gomavlib.EndpointSerial{
				Device: dev,
				Baud:   baud,
			}, nil
		},
	},
	"udps": {
		"listen_ip:port",
		"udp, server mode",
		func(args string) (gomavlib.Endpoint, error) {
			return &gomavlib.EndpointUDPServer{Address: args}, nil
		},
	},
	"udpc": {
		"dest_ip:port",
		"udp, client mode",
		func(args string) (gomavlib.Endpoint, error) {
			return &gomavlib.EndpointUDPClient{Address: args}, nil
		},
	},
	"udpb": {
		"broadcast_ip:port",
		"udp, broadcast mode",
		func(args string) (gomavlib.Endpoint, error) {
			return &gomavlib.EndpointUDPBroadcast{BroadcastAddress: args}, nil
		},
	},
	"tcps": {
		"listen_ip:port",
		"tcp, server mode",
		func(args string) (gomavlib.Endpoint, error) {
			return &gomavlib.EndpointTCPServer{Address: args}, nil
		},
	},
	"tcpc": {
		"dest_ip:port",
		"tcp, client mode",
		func(args string) (gomavlib.Endpoint, error) {
			return &gomavlib.EndpointTCPClient{Address: args}, nil
		},
	},
}

func generateEndpointConfs(endpoints []string) ([]gomavlib.Endpoint, error) {
	if len(endpoints) < 1 {
		return nil, fmt.Errorf("at least one endpoint is required")
	}

	econfs := make([]gomavlib.Endpoint, len(endpoints))

	for i, e := range endpoints {
		matches := reArgs.FindStringSubmatch(e)
		if matches == nil {
			return nil, fmt.Errorf("invalid endpoint: %s", e)
		}
		key, args := matches[1], matches[2]

		etype, ok := endpointTypes[key]
		if !ok {
			return nil, fmt.Errorf("invalid endpoint: %s", e)
		}

		conf, err := etype.make(args)
		if err != nil {
			return nil, err
		}
		econfs[i] = conf
	}

	return econfs, nil
}

var cli struct {
	Version      bool `help:"Print version."`
	Quiet        bool `short:"q" help:"Suppress ALL log output, including warnings (not only info messages)."`
	Print        bool `help:"Print routed frames."`
	PrintErrors  bool
	ReadTimeout  time.Duration `help:"TCP/UDP client 端点（tcpc/udpc）建连尝试的超时；不是每次读的超时（读截止由 --idle-timeout 承担）。serial 端点两者都不适用。" default:"10s"`
	WriteTimeout time.Duration `help:"Timeout of write operations." default:"10s"`
	IdleTimeout  time.Duration `help:"Disconnect idle connections after a timeout." default:"60s"`
	UDPSendDelay time.Duration `help:"每个 UDP 数据报写出后，在该通道自己的写协程内等待的间隔，避免连续写包、给内核排空发送缓冲区留时间（0=关闭）。只作用于 datagram 端点，TCP 上不生效（仍会调用后立即返回）。注意 time.Sleep 会向上取整：请求 1µs 在 Linux 上实测约 30–40µs。" default:"1µs"`
	// 本 fork 的 dialect 为空（全部 MessageRaw 透传），gomavlib 的节点心跳与自动
	// stream-request 都以 errSkip 退出 ⇒ 下列 --hb-* 与 --streamreq-frequency 不生效；
	// 保留这些 flag 只为与上游命令行兼容。
	HbDisable                  bool          `help:"（本 fork 不生效：空 dialect 不发射节点心跳）Disable heartbeats."`
	HbVersion                  int           `enum:"1,2" help:"（本 fork 不生效）Mavlink version of heartbeats." default:"1"`
	HbSystemid                 int           `default:"125"`
	HbComponentid              int           `help:"（本 fork 不生效）Component ID of heartbeats." default:"191"`
	HbPeriod                   int           `help:"（本 fork 不生效）Period of heartbeats." default:"5"`
	StreamreqDisable           bool          `help:"关闭明文 RequestDataStream（msgID 66、payload<28B）的入口丢弃；默认两个端点都丢。注意它**不是**上游『自动请求』的开关——空 dialect 下自动请求本就不发生。"`
	StreamreqFrequency         int           `help:"（本 fork 不生效：空 dialect 不发起 stream request）Stream frequency to request." default:"4"`
	Dump                       bool          `help:"Dump telemetry to disk"`
	DumpPath                   string        `default:"dump/2006-01-02_15-04-05.tlog"`
	DumpDuration               time.Duration `help:"Maximum duration of each dump segment" default:"1h"`
	FifoEnable                 bool          `help:"Enable FIFO-based filtered message output."`
	FifoPath                   string        `default:"/tmp/mavp2p-filter.fifo"`
	FifoConfig                 string        `default:"../filter.yaml"`
	FifoFallbackPath           string        `default:"/tmp/mavp2p-filter-fallback.tlog"`
	FifoMgmtEndpoint           string        `help:"管理出口：写 FIFO 的同时用 UDP 把同一份报文镜像到该 ip:port。报文格式＝FIFO 那份（8B 时间戳+帧字节），是本仓库自定的约定；规范附录 A.1 的 MANAGEMENT_ENDPOINT 被标注为待定、不在协议范围。空=关闭，须同时开 --fifo-enable。"`
	GCSDeviceIDMax             uint32        `help:"GCS 段上界（protocol 附录 A.1 GCS_DEVICE_ID_MAX）" default:"10000000"`
	MaxQGCLinkedPX4            int           `help:"单帧 80005 声明的台数上限（protocol 附录 A.1 MAX_QGC_LINKED_PX4）；不是该 QGC 的关联总数，超过需分片" default:"16"`
	MapTTL                     time.Duration `help:"mavp2p 映射/在线/配对缓存 TTL（protocol 附录 A.1 MAP_TTL）" default:"60s"`
	StateIdleTimeout           time.Duration `help:"长期状态表空闲回收阈值：配对与防重放水位在加密流量静默超过该时长后回收（80005 周期登记不算流量）；诊断表各有自己的判据，见 messageman.prune" default:"10m"`
	StandbyGuard               time.Duration `help:"待命心跳防伪造闸的时间窗：该机近期有加密下行时，来自其它来源（源 IP 不同；任一侧 IP 未知时按通道身份）的明文待命心跳整帧丢弃。明文心跳无认证，无闸时一帧即可清配对/水位并改道上行；同源（源 IP 相同＝合法任务结束）不受影响" default:"5m"`
	EpochPendingTTL            time.Duration `help:"纪元置位（epochPending）的有效窗：收到该机明文待命心跳即置位，每条待命续期；到期撤销、水位不动。根帧＝该 deviceID 的第一帧上行加密心跳（msgID=0、block≥28），到达时消费置位并清双向水位。0=默认 30s，负值拒绝启动" default:"30s"`
	EpochPendingHoldCandidates bool          `help:"置位期间保留该 deviceID 的候选、不受 map_ttl 清除（根帧要靠候选做上行目标）；默认开" default:"true"`
	StandbyFanoutInterval      time.Duration `help:"每设备候选发布（扇出/Sink）聚合窗口；窗口内多帧合并为一次发布，任务结束路径不受限" default:"2s"`
	MaxCandidatesPerDevice     int           `help:"每设备上行候选上限（含至多 1 条保护候选）" default:"3"`
	MaxCandidatesGlobal        int           `help:"候选表总条数上限；满时拒绝新 deviceID 的普通候选（已有设备刷新不受影响）" default:"4096"`
	CandidateAdmitInterval     time.Duration `help:"每设备新增来源 IP 的最小间隔（刷新已有候选不受限）" default:"1s"`
	GlobalCandidateAdmitRate   int           `help:"全局新候选准入速率，令牌单位＝一次「新来源 IP 入表」" default:"50"`
	GlobalFanoutRate           int           `help:"全局候选发布预算，令牌单位＝一次聚合发布（不是帧数）" default:"100"`
	MaxUplinkTargets           int           `help:"上行目标集上限（含已验签通道），必须 ≥2；歧义期多播给目标集" default:"3"`
	VerifySocket               string        `help:"本地验签服务 Unix socket（oracle）。建链期/换通道的下行需要验签；服务不可用时这些帧 fail-closed 丢弃，已建链同通道帧不受影响" default:"/run/uavm/verify.sock"`
	VerifyTimeout              time.Duration `help:"单次验签请求超时；超时按失败丢弃该帧" default:"5ms"`
	VerifyQueuePerDevice       int           `help:"每设备验签排队上限（同一时刻 1 个 in-flight，按入队顺序处理）" default:"8"`
	VerifyQueueGlobal          int           `help:"全局验签排队上限；满时丢弃最新帧（不阻塞事件循环）" default:"256"`
	GCSEndpoint                string        `help:"地面站入口端点（QGC→载具的上行入口），写法与位置参数相同，例如 udps:0.0.0.0:5601。方向由入口端点决定：本端点进来的帧一律按上行，位置参数（载具端点）进来的帧一律按下行。必须配置，且不得与任何载具端点相同。"`
	Endpoints                  []string      `arg:"" optional:""`
}

type program struct {
	ctx        context.Context
	ctxCancel  func()
	wg         sync.WaitGroup
	node       *gomavlib.Node
	errorMan   *errorman.Manager
	messageMan *messageman.Manager
	dumper     *dumper.Dumper
	fifoFilter *fifofilter.Manager
}

// ---- 配置文件支持 ----
//
// kong 的 `ConfigurationLoader` 签名是 `func(io.Reader) (kong.Resolver, error)`
// （kong v1.16.1 options.go:450）。官方 yaml 支持在那个单独的 `kong-yaml` 包里，
// 而本仓库构建时**无外网**（模块缓存里也没有它），故这里自己实现一个 ——
// 复用已有的 `gopkg.in/yaml.v3`，**零新增依赖**。
//
// ‼️ 不复用 kong 自带的 `kong.JSON`，是因为它认不出的 key 会**静默返回 nil**、
// 该参数悄悄退回默认值。本实现在 Validate 里把认不出的 key 报成错误 ——
// 与 main.go 里 `--fifo-mgmt-endpoint` 那条检查同一原则（配置写错要当场暴露，
// 不能静默降级成「没有下游」）。

// yamlConfiguration 读入一份 YAML 并当作 kong 的默认值来源。
func yamlConfiguration(r io.Reader) (kong.Resolver, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	values := map[string]any{}
	if err := yaml.Unmarshal(data, &values); err != nil {
		return nil, err
	}
	return &yamlResolver{values: values}, nil
}

type yamlResolver struct {
	values map[string]any
}

// Resolve 按 flag 名找配置值，两种写法都认：
//
//	连字符换下划线（与 `--map-ttl` 直接对应）：map_ttl
//	camelCase：mapTtl
//
// ‼️ 连字符**原样**的 `map-ttl` 不在其中 —— 与 kong 内置的 kong.JSON 保持一致
// （其 resolver.go 的 JSON 函数只查这两个 key）。写错的后果由 Validate 兜住。
func (r *yamlResolver) Resolve(_ *kong.Context, _ *kong.Path, flag *kong.Flag) (any, error) {
	for _, key := range configKeys(flag.Name) {
		if v, ok := r.values[key]; ok {
			return v, nil
		}
	}
	return nil, nil
}

// Validate 把配置文件里**认不出的 key** 与**写不对的时长值**都报成错误。
//
// key 那一半：没有它，写错 key 只会**静默退回默认值**，配错的人要等到行为不对才发现。
// 两个真实的踩坑点：① 写成连字符原样的 `map-ttl`（kong 不认）；② 把单 QGC 关联上限
// 写成 `max_qgc_linked_px4` —— 它实际是 `--max-qgc-linked-px-4`，末尾的 4 是 kong
// 切出的独立一段（见 `--help`）。
//
// 值那一半（见 durationKeys）：key 对**不代表值对**。kong 对 duration 的转换是
// 「字符串走 time.ParseDuration，数字**直接当纳秒**且不报错」，于是 `map_ttl: 30`
// （想写 30 秒）会静默变成 30ns —— 三张状态表每个 prune tick 被整表清空，症状与
// 「飞机掉线」一模一样，没人会想到是配置单位写错。这一半只能在这里拦，它没有第二个关卡。
func (r *yamlResolver) Validate(app *kong.Application) error {
	known := map[string]struct{}{}
	var walk func(n *kong.Node)
	walk = func(n *kong.Node) {
		for _, f := range n.Flags {
			for _, k := range configKeys(f.Name) {
				known[k] = struct{}{}
			}
		}
		// 位置参数（只有 `endpoints` 一个）不是 flag，但在配置文件里写它是**合法的** ——
		// kong 那一遍覆盖不到它（见 endpointsFromConfig 的说明），由我们自己消费。
		// 不列进来的话，正确写法会被这里误报成「无法识别的配置项」。
		for _, p := range n.Positional {
			for _, k := range configKeys(p.Name) {
				known[k] = struct{}{}
			}
		}
		for _, c := range n.Children {
			walk(c)
		}
	}
	walk(app.Node)

	durKeys := durationKeys(app)

	var unknown []string
	var badDur []string
	for k, v := range r.values {
		if _, ok := known[k]; !ok {
			unknown = append(unknown, k)
			continue
		}
		if _, ok := durKeys[k]; !ok {
			continue
		}
		// 走到这里 = key 认得出、且它是 duration。值必须是带单位的字符串。
		s, isStr := v.(string)
		if !isStr {
			badDur = append(badDur, fmt.Sprintf("%s（当前值 %v）", k, v))
			continue
		}
		if _, err := time.ParseDuration(s); err != nil {
			badDur = append(badDur, fmt.Sprintf("%s（当前值 %q）", k, s))
		}
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		return fmt.Errorf("配置文件里有无法识别的配置项：%s（写法见 --help 的参数名换下划线，如 map_ttl；"+
			"写错 key 会静默失效，故在此拒绝启动）", strings.Join(unknown, "、"))
	}
	if len(badDur) > 0 {
		sort.Strings(badDur)
		return fmt.Errorf("配置文件里的时长必须写成带单位的字符串（如 30s、1h），不能写裸数字 —— "+
			"裸数字会被 kong 当成纳秒且不报错（写 30 想要 30 秒，实际得到 30ns）：%s",
			strings.Join(badDur, "、"))
	}
	return nil
}

// durationKeys 返回「值是 time.Duration」的配置键集合（两种写法都收）。
//
// 之所以单独一个函数、而不是把判断塞进 known：**只有 duration 有「裸数字静默变
// 纳秒」这个坑**。int flag 写裸数字本来就是对的（`max_qgc_linked_px_4: 16`），
// 一起拦会误伤。
func durationKeys(app *kong.Application) map[string]struct{} {
	out := map[string]struct{}{}
	durType := reflect.TypeOf(time.Duration(0))
	var walk func(n *kong.Node)
	walk = func(n *kong.Node) {
		for _, f := range n.Flags {
			// ‼️ Target 可能是**零值** reflect.Value，此时 .Type() **panic**（实测：
			// `reflect: call of reflect.Value.Type on zero Value`），**不**是返回 nil。
			// 曾经这里写着「返回 nil ⇒ 自然跳过，不需要额外判断」——那是错的，而且
			// 下一行正拿它当契约用。必须显式 IsValid() 挡掉。
			// 当前 kong 建出的每个 flag 的 Target 都 IsValid，所以这条守卫跑不到；
			// 它防的是将来有人加了 Target 未填充的 flag。
			if f.Value == nil || !f.Value.Target.IsValid() || f.Value.Target.Type() != durType {
				continue
			}
			for _, k := range configKeys(f.Name) {
				out[k] = struct{}{}
			}
		}
		for _, c := range n.Children {
			walk(c)
		}
	}
	walk(app.Node)
	return out
}

// configKeys 返回一个 flag 在配置文件里可用的 key，顺序即优先级。
func configKeys(flagName string) []string {
	return []string{
		strings.ReplaceAll(flagName, "-", "_"),
		camelKey(flagName),
	}
}

// camelKey 把 `max-qgc-linked-px-4` 转成 `maxQgcLinkedPx4`。与 kong 内置 kong.JSON
// 用的 snakeCase 等价（kong 那个函数名与产出不符，它实际产出 camelCase）。
func camelKey(name string) string {
	parts := strings.Split(name, "-")
	for i := 1; i < len(parts); i++ {
		if parts[i] != "" {
			parts[i] = strings.ToUpper(parts[i][:1]) + parts[i][1:]
		}
	}
	return strings.Join(parts, "")
}

// configPaths 是配置文件的搜索路径，按序加载、后者覆盖前者。
// ‼️ 同一份切片同时喂给 kong.Configuration 和 endpointsFromConfig —— 那个机制不覆盖
// 位置参数，endpoints 是这里单独读的一遍（见下）。若两处各写一份，一旦漂移就会出现
// 「kong 读的是一个文件、endpoints 读的是另一个」。
var configPaths = []string{
	"mavp2p.yaml",
	"~/.config/mavp2p/mavp2p.yaml",
}

// endpointsFromConfig 从配置文件里取 `endpoints`（位置参数）。
//
// ‼️ 为什么位置参数要单独读一遍，而不是像别的参数那样交给 kong：
// kong 的配置文件机制**结构性覆盖不到位置参数**。resolver 的签名是
// `Resolve(ctx, path, flag *Flag)`，而位置参数的 Flag **是 nil**
// （kong model.go:259 逐字写着 `Flag *Flag // Nil if positional argument.`），
// 且 Resolve() 只遍历 `path.Flags`（v1.16.1 context.go:620 逐字为
// `for _, flag := range path.Flags`）—— 位置参数走的是 `Path.Positional`
// （同文件 :509 逐字为 `Positional: arg`），那条路上根本没有 resolver 可调。
// 2026-10-05 实测确认：把 endpoints 写进配置文件，kong 侧完全无视它。
//
// 也不把配置文件里的 endpoints 拼进 args：`optional:""` 已经让「命令行没给位置参数」
// 不会报错，于是「命令行给没给」在 Parse 之后用 `len(cli.Endpoints)` 一望即知；
// 拼 args 反而要在 Parse 之前猜哪些 token 是位置参数（`--fifo-path /x` 的值也以
// 非 `-` 开头），猜错就会把路径当成端点。
//
// 返回空切片 = 配置文件里没写这一项，调用方据此保留命令行的值。
// 写法存在但不对（标量而非列表、列表项不是字符串）则报错返回 —— 与 Validate
// 同一个立场：宁可拒绝启动，也不让一个写错的配置**静默**退化成「没配」。
func endpointsFromConfig() ([]string, error) {
	var out []string
	for _, path := range configPaths {
		// 不存在/不可读就跳过 —— 与 kong 自己读文件的行为一致（os.IsNotExist / IsPermission）。
		// YAML 语法错误也在这里吞掉：那一遍由 kong 去报，不重复报同一个错。
		data, err := os.ReadFile(kong.ExpandPath(path))
		if err != nil {
			continue
		}
		values := map[string]any{}
		if err := yaml.Unmarshal(data, &values); err != nil {
			continue
		}
		raw, ok := values["endpoints"]
		if !ok {
			continue
		}
		// ‼️ 只认列表。写成 `endpoints: udps:0.0.0.0:5600`（漏了 `-`）是 YAML 里最常见的
		// 手误，而它的后果是「这个 key 被当成没写」—— 进程照常起来，只是端点是别的来源的，
		// 症状与配置文件没被读到一个样。所以这里出声。
		list, ok := raw.([]any)
		if !ok {
			return nil, fmt.Errorf("配置文件 %s 里的 endpoints 必须是列表（每行前面要有 `-`），例如：\n"+
				"  endpoints:\n    - udps:0.0.0.0:5600", path)
		}
		out = out[:0] // 后者覆盖前者（先清空，故后面的空列表也能正确把它清掉）
		for i, item := range list {
			s, ok := item.(string)
			if !ok {
				return nil, fmt.Errorf("配置文件 %s 里 endpoints 的第 %d 项不是字符串", path, i+1)
			}
			out = append(out, s)
		}
	}
	return out, nil
}

func newProgram(args []string) (*program, error) {
	parser, err := kong.New(&cli,
		kong.Description("mavp2p "+version),
		kong.UsageOnError(),
		// 配置文件只提供**默认值**，命令行给的参数优先级更高（kong context.go 的
		// Resolve()：「Flag has already been set on the command-line」即 continue）。
		// 两条路径按序打开、后者覆盖前者；文件不存在 kong 会**静默跳过**，
		// 故某台机器不放 yaml 也能正常启动（用下面的 default 值）。
		kong.Configuration(yamlConfiguration, configPaths...),
		kong.ValueFormatter(func(value *kong.Value) string {
			switch value.Name {
			case "print-errors":
				return "Print parse errors singularly, instead of printing only their quantity every 5 seconds."

			case "hb-systemid":
				return "System ID of heartbeats. It is recommended to set a different system id for each router in the network."

			case "endpoints":
				desc := "Space-separated list of **vehicle** endpoints (PX4 → mavp2p, downlink ingress). " +
					"At least one is required. Ground stations connect to --gcs-endpoint instead; " +
					"direction is decided by which endpoint a frame arrives on, never by counter parity. " +
					"Possible endpoints types are:\n\n"
				for k, etype := range endpointTypes {
					desc += fmt.Sprintf("%s:%s (%s)\n\n", k, etype.args, etype.desc)
				}
				return desc

			case "dump-path":
				return "Path of dump segments, in Golang's time.Format() format"

			case "fifo-path":
				return "Path of the FIFO named pipe for filtered message output."

			case "fifo-config":
				return "Path to YAML config file containing an array of Mavlink message IDs to filter."

			case "fifo-fallback-path":
				return "Path of the fallback file used when the FIFO is full or has no reader."

			default:
				return kong.DefaultHelpValueFormatter(value)
			}
		}))
	if err != nil {
		return nil, err
	}

	kongCtx, err := parser.Parse(args)
	if err != nil {
		return nil, err
	}

	// 显式再校验一遍。⚠️ 这**不是**唯一关卡 —— kong.Parse 内部已经调过 Validate
	// （v1.16.1 kong.go:349 逐字 `if err = ctx.Validate(); err != nil`，在 Apply 之后，
	// 且带 `exitCode: exitUsageError`）。2026-10-05 用一个「Validate 必返错」的
	// resolver 实测：Parse 确实把该错误冒了出来（`Parse 返回 err = PROBE_VALIDATE_CALLED`）。
	//
	// 留着这一行的理由不是「否则没人校验」（那是错的），而是把配置文件校验变成
	// **本函数自己的契约**：不随 kong 内部调用顺序的变动而静默失效。它是幂等的，
	// 成本只有一次 map 遍历。
	if err := kongCtx.Validate(); err != nil {
		return nil, err
	}

	if cli.Version {
		fmt.Println(version)
		os.Exit(0)
	}

	// endpoints 也允许写在配置文件里，但 kong 那一遍带不动它（见 endpointsFromConfig）。
	//
	// ‼️ 解析（=校验）与采用是**两件事**，不要合进同一个 if。配置文件里 endpoints 写成
	// 标量（漏了 `-`）要当场报错，而「命令行正好也给了端点」不该让这个错误消失 —— 那正是
	// endpointsFromConfig 自己声明要避免的「静默退化成没配」。故无条件解析一次。
	// 采用才讲优先级：命令行位置参数 > 配置文件 > 都没有（下面的 generateEndpointConfs
	// 会报「at least one endpoint is required」）。命令行给了就一个字节都不碰。
	fromConfig, err := endpointsFromConfig()
	if err != nil {
		return nil, err
	}
	if len(cli.Endpoints) == 0 {
		cli.Endpoints = fromConfig
	}

	// print usage if no args are provided
	// ‼️ 判据是「三个输入源都没给」：没有命令行位置参数、配置文件里也没有载具端点、
	// 且没有 --gcs-endpoint。endpoints 允许只写在配置文件里，那样 ARGV 就是光秃秃
	// 一个程序名，但进程该照常起来。只留 len(args) 的话，配置文件驱动的部署
	// （systemd unit 里不写任何端点）会被这里当成「用户啥也没给」拒掉。
	// 反过来，只给了 --gcs-endpoint 时不能落到这里：那是「缺载具端点」的配置错误，
	// 下面的针对性报错比通用 Usage 更能说明该补什么。
	//
	// ‼️ 读的是**入参 args**，不是 os.Args：在 main() 里两者等价（传的就是 os.Args[1:]），
	// 但只有读 args 才能在测试里走通这条分支 —— 读 os.Args 时进程是 `go test` 的 argv，
	// `len(os.Args) > 1` 恒成立，分支恒不进、恒不可测。
	if len(args) == 0 && len(cli.Endpoints) == 0 && cli.GCSEndpoint == "" {
		kongCtx.PrintUsage(false) //nolint:errcheck
		os.Exit(1)
	}

	// 负值会被 gomavlib 的 `WriteDelay <= 0` 当作「关闭」，即 `-1s` 静默等于 `0`。
	// 这与 MapTTL/StateIdleTimeout 的负值拒绝口径一致：配置写反要当场暴露。
	if cli.UDPSendDelay < 0 {
		return nil, fmt.Errorf("--udp-send-delay 不能为负（0=关闭）：%s", cli.UDPSendDelay)
	}
	// 负窗口会让防伪造闸恒不成立（静默退化成无防护）。零值是兜底默认，负值必须当场拒绝。
	if cli.StandbyGuard < 0 {
		return nil, fmt.Errorf("--standby-guard 不能为负（0=默认 5m）：%s", cli.StandbyGuard)
	}
	// 负窗口会让置位恒不成立（永远过期）⇒ 根帧永不豁免，静默退化成旧行为。
	if cli.EpochPendingTTL < 0 {
		return nil, fmt.Errorf("--epoch-pending-ttl 不能为负（0=默认 30s）：%s", cli.EpochPendingTTL)
	}
	if cli.MapTTL < 0 {
		return nil, fmt.Errorf("--map-ttl 不能为负（0=默认 60s）：%s", cli.MapTTL)
	}
	if cli.StateIdleTimeout < 0 {
		return nil, fmt.Errorf("--state-idle-timeout 不能为负（0=默认 10m）：%s", cli.StateIdleTimeout)
	}
	// 03 §4.11：时长参数负值拒绝；计数与速率参数一律 ≥1（0 不是「不限」）。
	// 显式写 0 会让对应机制静默关闭（例如 0 个候选 = 歧义期没有任何上行目标）。
	for _, d := range []struct {
		name string
		v    time.Duration
	}{
		{"standby-fanout-interval", cli.StandbyFanoutInterval},
		{"candidate-admit-interval", cli.CandidateAdmitInterval},
		{"verify-timeout", cli.VerifyTimeout},
	} {
		if d.v < 0 {
			return nil, fmt.Errorf("--%s 不能为负：%s", d.name, d.v)
		}
	}
	for _, c := range []struct {
		name string
		v    int
	}{
		{"max-candidates-per-device", cli.MaxCandidatesPerDevice},
		{"max-candidates-global", cli.MaxCandidatesGlobal},
		{"global-candidate-admit-rate", cli.GlobalCandidateAdmitRate},
		{"global-fanout-rate", cli.GlobalFanoutRate},
		{"max-uplink-targets", cli.MaxUplinkTargets},
		{"verify-queue-per-device", cli.VerifyQueuePerDevice},
		{"verify-queue-global", cli.VerifyQueueGlobal},
	} {
		if c.v < 1 {
			return nil, fmt.Errorf("--%s 必须 ≥1（0 不是「不限」）：%d", c.name, c.v)
		}
	}
	// 只留 1 个上行目标时，换端口的真机在晋升前收不到上行（目标集含已验签通道）。
	if cli.MaxUplinkTargets < 2 {
		return nil, fmt.Errorf("--max-uplink-targets 必须 ≥2（当前 %d）："+
			"目标集只含已验签通道时，换端口的真机在晋升前收不到上行", cli.MaxUplinkTargets)
	}
	if cli.VerifySocket == "" {
		return nil, fmt.Errorf("--verify-socket 不能为空：建链期下行需要本地验签服务")
	}

	// GCS 入口端点：方向由入口端点决定，故它是**必填**的。不提供「没配就退回单端口、
	// 靠 counter 奇偶猜方向」的兼容路径 —— 那正是本次删掉的判据。
	// 排在上面的 usage 分支**之后**：什么都没给时该打印用法，而不是报「缺 gcs-endpoint」。
	if cli.GCSEndpoint == "" {
		return nil, fmt.Errorf("--gcs-endpoint（或配置文件的 gcs_endpoint）是必填项：" +
			"方向由入口端点决定，地面站与载具必须走不同端点")
	}
	// 同串即同端点：两个角色共用一个监听口会让 roleOf 无法区分来源，必须在建资源前拒绝。
	// 这里只做**字符串**相等（写成两种拼法的同一地址不算命中），那种情况由随后
	// node.Initialize 的 bind 失败拦下 —— 不会静默共用。
	for _, e := range cli.Endpoints {
		if e == cli.GCSEndpoint {
			return nil, fmt.Errorf("--gcs-endpoint 与载具端点相同（%s）：地面站与载具必须走不同端点", e)
		}
	}

	// `--fifo-mgmt-endpoint` 依附于 `--fifo-enable` 这个总开关，单独给出它是**静默
	// no-op**：程序照常启动、不建 FIFO、不镜像、零提示，配错的人要等到下游一直收不到
	// 数据才发现。与 fifofilter.Initialize 第 7 步同一原则（配置写错要当场暴露，不能
	// 静默降级成「没有下游」），故在**建立任何资源之前**直接拒绝，省掉一路清理。
	if cli.FifoMgmtEndpoint != "" && !cli.FifoEnable {
		return nil, fmt.Errorf(
			"--fifo-mgmt-endpoint 依附于 --fifo-enable，单独给出不会生效（不建 FIFO、不镜像）；" +
				"请同时加 --fifo-enable，或去掉 --fifo-mgmt-endpoint")
	}

	if len(cli.Endpoints) == 0 {
		// 只给了 --gcs-endpoint：方向判据缺了另一半，必须当场点名缺的是什么，
		// 而不是让 generateEndpointConfs 报一句看不出该加哪个参数的
		// 「at least one endpoint is required」。
		return nil, fmt.Errorf("至少需要一个载具端点（位置参数，例如 udps:0.0.0.0:5600）：" +
			"只有 --gcs-endpoint 时方向判据缺了载具这一半")
	}
	endpointConfs, err := generateEndpointConfs(cli.Endpoints)
	if err != nil {
		return nil, fmt.Errorf("载具端点: %w", err)
	}

	gcsConfs, err := generateEndpointConfs([]string{cli.GCSEndpoint})
	if err != nil {
		return nil, fmt.Errorf("--gcs-endpoint: %w", err)
	}
	gcsEndpoint := gcsConfs[0]

	ctx, ctxCancel := context.WithCancel(context.Background())

	p := &program{
		ctx:       ctx,
		ctxCancel: ctxCancel,
	}

	dialect := generateDialect()

	p.node = &gomavlib.Node{
		// 两个角色都要在 Node 上真正监听：GCS 端点也是 gomavlib 的一个普通端点，
		// 只是它会同时被交给 messageman 用作方向判据（同一批指针，见下方的注入）。
		// 顺序无所谓，但**必须是同一批对象**：messageman.Initialize 会与这里交叉校验，
		// 重建一份同地址的端点会让该端口的帧全部判成 roleUnknown。
		Endpoints: append([]gomavlib.Endpoint{gcsEndpoint}, endpointConfs...),
		Dialect:   dialect,
		OutVersion: func() gomavlib.Version {
			if cli.HbVersion == 2 {
				return gomavlib.V2
			}
			return gomavlib.V1
		}(),
		OutSystemID:            byte(cli.HbSystemid),
		OutComponentID:         byte(cli.HbComponentid),
		HeartbeatDisable:       cli.HbDisable,
		HeartbeatPeriod:        (time.Duration(cli.HbPeriod) * time.Second),
		StreamRequestEnable:    !cli.StreamreqDisable,
		StreamRequestFrequency: cli.StreamreqFrequency,
		ReadTimeout:            cli.ReadTimeout,
		WriteTimeout:           cli.WriteTimeout,
		IdleTimeout:            cli.IdleTimeout,
		WriteDelay:             cli.UDPSendDelay,
	}
	err = p.node.Initialize()
	if err != nil {
		ctxCancel()
		return nil, err
	}

	p.errorMan = &errorman.Manager{
		Ctx:               ctx,
		Wg:                &p.wg,
		PrintSingleErrors: cli.PrintErrors,
	}
	err = p.errorMan.Initialize()
	if err != nil {
		ctxCancel()
		p.wg.Wait()
		p.node.Close()
		return nil, err
	}

	p.messageMan = &messageman.Manager{
		Ctx: ctx,
		Wg:  &p.wg,
		Config: messageman.Config{
			StreamReqDisable:              cli.StreamreqDisable,
			GCSDeviceIDMax:                cli.GCSDeviceIDMax,
			MaxQGCLinkedPX4:               cli.MaxQGCLinkedPX4,
			MapTTL:                        cli.MapTTL,
			StateIdleTimeout:              cli.StateIdleTimeout,
			StandbyGuard:                  cli.StandbyGuard,
			EpochPendingTTL:               cli.EpochPendingTTL,
			EpochPendingReleaseCandidates: !cli.EpochPendingHoldCandidates,

			StandbyFanoutInterval:    cli.StandbyFanoutInterval,
			MaxCandidatesPerDevice:   cli.MaxCandidatesPerDevice,
			MaxCandidatesGlobal:      cli.MaxCandidatesGlobal,
			CandidateAdmitInterval:   cli.CandidateAdmitInterval,
			GlobalCandidateAdmitRate: cli.GlobalCandidateAdmitRate,
			GlobalFanoutRate:         cli.GlobalFanoutRate,
			MaxUplinkTargets:         cli.MaxUplinkTargets,
			VerifySocket:             cli.VerifySocket,
			VerifyTimeout:            cli.VerifyTimeout,
			VerifyQueuePerDevice:     cli.VerifyQueuePerDevice,
			VerifyQueueGlobal:        cli.VerifyQueueGlobal,
			// 端点对象必须与 Node.Endpoints 里的**同一批指针**：roleOf 用指针比较
			// 认通道来源，另建一份内容相同的端点会让所有帧都判成 roleUnknown。
			GCSEndpoint:      gcsEndpoint,
			VehicleEndpoints: endpointConfs,
		},
		Node: p.node,
	}
	err = p.messageMan.Initialize()
	if err != nil {
		ctxCancel()
		p.wg.Wait()
		p.node.Close()
		return nil, err
	}

	if cli.Dump {
		p.dumper = &dumper.Dumper{
			Ctx:          ctx,
			Wg:           &p.wg,
			Dialect:      dialect,
			DumpPath:     cli.DumpPath,
			DumpDuration: cli.DumpDuration,
		}
		err = p.dumper.Initialize()
		if err != nil {
			ctxCancel()
			p.wg.Wait()
			p.node.Close()
			return nil, err
		}
	}

	if cli.FifoEnable {
		p.fifoFilter = &fifofilter.Manager{
			Ctx:          ctx,
			Wg:           &p.wg,
			Dialect:      dialect,
			FifoPath:     cli.FifoPath,
			ConfigPath:   cli.FifoConfig,
			FallbackPath: cli.FifoFallbackPath,
			MgmtEndpoint: cli.FifoMgmtEndpoint,
		}
		err = p.fifoFilter.Initialize()
		if err != nil {
			ctxCancel()
			p.wg.Wait()
			p.node.Close()
			return nil, err
		}
		// 下游出口接在会话路由器**之后**：FIFO 只收「已通过防重放、已确认为下行、
		// 已命中 px4Map」的帧，外加 PX4 明文待命心跳。改前它是事件循环里的平级旁路，
		// 会连 QGC 上行的加密心跳一起写进 FIFO——那帧在 2026-09-27 曾把 data_writer
		// **当时的**单水位判重抬起来、饿死下行遥测（实测零入库）；那层判重已按 §2.6 删除，
		// 所以这条接线今天的依据是 §3.2.5 对 FIFO 内容的定义，不是「下游会拦」。
		// 注入点必须早于 `go p.run()`（事件循环首次 ProcessFrame 之前）。
		p.messageMan.Sink = p.fifoFilter
	}

	if cli.Quiet {
		log.SetOutput(io.Discard)
	}

	log.Printf("mavp2p %s", version)
	log.Printf("router started with %d vehicle %s, GCS endpoint %s, udp-send-delay=%s, standby-guard=%s, verify-socket=%s",
		len(endpointConfs),
		func() string {
			if len(endpointConfs) == 1 {
				return "endpoint"
			}
			return "endpoints"
		}(),
		cli.GCSEndpoint,
		cli.UDPSendDelay,
		cli.StandbyGuard,
		cli.VerifySocket)

	p.wg.Add(1)
	go p.run()

	return p, nil
}

func (p *program) close() {
	p.ctxCancel()
	p.wg.Wait()
}

func (p *program) wait() {
	p.wg.Wait()
}

func (p *program) run() {
	defer p.wg.Done()

	defer p.node.Close()

	for {
		select {
		case e := <-p.node.Events():
			switch evt := e.(type) {
			case *gomavlib.EventChannelOpen:
				log.Printf("channel opened: %s", evt.Channel)

			case *gomavlib.EventChannelClose:
				// 带上该通道累计的「队列满」丢帧数：5s 节流 WARN 里的是**打印那一刻**的
				// 累计值，突发结束后不会再打第二条；通道关闭这一行是唯一能读到最终总数的地方。
				log.Printf("channel closed: %s, %s (dropped %d frames while write queue was full)",
					evt.Channel, evt.Error, evt.Channel.DroppedFrames())
				p.messageMan.ProcessChannelClose(evt)

			case *gomavlib.EventStreamRequested:
				log.Printf("stream requested to chan=%s sid=%d cid=%d", evt.Channel,
					evt.SystemID, evt.ComponentID)

			case *gomavlib.EventFrame:
				if cli.Print {
					log.Printf("%#v, %#v\n", evt.Frame, evt.Message())
				}
				p.messageMan.ProcessFrame(evt)
				if p.dumper != nil {
					p.dumper.ProcessFrame(evt)
				}
				// fifofilter 不在这里调用：它是 messageMan 的 Sink（见上方注入点），
				// 只能收到已通过会话路由全部过滤的下行帧。

			case *gomavlib.EventParseError:
				p.errorMan.ProcessError(evt)
			}

		case <-p.ctx.Done():
			return
		}
	}
}

func main() {
	p, err := newProgram(os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "ERR: %s\n", err)
		os.Exit(1)
	}
	defer p.close()

	p.wait()
}

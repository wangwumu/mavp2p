package messageman

import (
	"testing"
	"time"

	"github.com/bluenviron/gomavlib/v4"
	"github.com/stretchr/testify/require"
)

// 本文件钉住 §7.6 的待命三路径：置位 / 可疑丢弃 / 续期（候选）。
//
// 明文待命心跳本身无认证：它只能置位（记录「这台机此刻没有纪元」）并做路由侧清理，
// 不碰水位；水位在该 deviceID 的第一帧上行加密心跳到达时清（根帧放行）。
// 唯一的额外闸是「近期可信下行的异源压制」（`lastTrustedDownlink` + StandbyGuard）。

const standbyTestDID uint32 = 10001048

func newStandbyManager() (*Manager, *countSink) {
	m := newBareManager()
	sink := &countSink{}
	m.Sink = sink
	return m, sink
}

// TestStandbyArmsWithSessionEvidence 有会话证据（双向水位）的待命 ⇒ 置位：
// 删映射、配对保留但 PX4 通道置空、关会话门、强制登记保护候选、立即发布；
// **水位与最近可信下行都保留**（水位留给根帧放行时清）。
func TestStandbyArmsWithSessionEvidence(t *testing.T) {
	m, sink := newStandbyManager()
	now := time.Now()
	ch := &gomavlib.Channel{}

	m.px4Map[standbyTestDID] = &px4Entry{channel: ch, lastSeen: now, handshaked: true}
	m.lastTrustedDownlink[standbyTestDID] = trustedMark{
		at: now.Add(-time.Minute), channel: ch, sourceIP: "10.0.0.1",
	}
	up := nonceKey{deviceID: standbyTestDID, dir: dirUplink}
	down := nonceKey{deviceID: standbyTestDID, dir: dirDownlink}
	m.lastNonce[up] = nonceEntry{counter: 11, lastSeen: now}
	m.lastNonce[down] = nonceEntry{counter: 22, lastSeen: now}
	// 发布窗口处于生效状态：任务结束路径必须无视它。
	m.lastStandbyPublish[standbyTestDID] = now

	m.processStandbyHeartbeat(ch, standbyTestDID, standbyFrame(standbyTestDID))

	require.NotContains(t, m.px4Map, standbyTestDID, "置位必须删除映射（handshaked 随之消失）")
	require.Equal(t, nonceEntry{counter: 11, lastSeen: now}, m.lastNonce[up], "置位不得清上行水位")
	require.Equal(t, nonceEntry{counter: 22, lastSeen: now}, m.lastNonce[down], "置位不得清下行水位")
	_, pending := m.epochPending[standbyTestDID]
	require.True(t, pending, "置位必须落进 epochPending")
	gate, ok := m.sessionGate[standbyTestDID]
	require.True(t, ok)
	require.False(t, gate.endedAt.IsZero())
	require.True(t, gate.openedAt.IsZero(), "新会话尚未被 QGC 上行打开")

	cs := m.standbyCandidates[standbyTestDID]
	require.Len(t, cs, 1)
	require.True(t, cs[0].protected)
	require.Equal(t, "", cs[0].sourceIP, "保护候选指向本帧来源（零值测试通道无 IP）")
	require.Same(t, ch, cs[0].channel)

	require.Contains(t, m.lastTrustedDownlink, standbyTestDID, "可信证据保留给后续可疑判定")
	require.Contains(t, m.lastStandbyPublish, standbyTestDID)
	require.Equal(t, 1, sink.n, "置位必须发布（不受窗口/预算限制）")
}

// TestStandbyArmsOnUplinkOnlyWatermark 只剩**上行**水位（下行水位与可信标记已被
// 空闲回收扫走，11-22 形态）也照样置位：置位不要求任何方向的水位存在。
// 水位保持原样，等根帧到达时清——QGC 的随机 X 不会被旧上行水位拦死。
func TestStandbyArmsOnUplinkOnlyWatermark(t *testing.T) {
	m, sink := newStandbyManager()
	now := time.Now()
	ch := &gomavlib.Channel{}

	m.px4Map[standbyTestDID] = &px4Entry{channel: ch, lastSeen: now}
	m.lastTrustedDownlink[standbyTestDID] = trustedMark{
		at: now.Add(-time.Minute), channel: ch, sourceIP: "10.0.0.1",
	}
	up := nonceKey{deviceID: standbyTestDID, dir: dirUplink}
	m.lastNonce[up] = nonceEntry{counter: 11, lastSeen: now}

	m.processStandbyHeartbeat(ch, standbyTestDID, standbyFrame(standbyTestDID))

	require.NotContains(t, m.px4Map, standbyTestDID, "置位必须删映射")
	require.Equal(t, nonceEntry{counter: 11, lastSeen: now}, m.lastNonce[up], "置位不得清上行水位")
	_, pending := m.epochPending[standbyTestDID]
	require.True(t, pending, "置位不要求可信标记/下行水位")
	gate, ok := m.sessionGate[standbyTestDID]
	require.True(t, ok)
	require.False(t, gate.endedAt.IsZero())
	cs := m.standbyCandidates[standbyTestDID]
	require.Len(t, cs, 1)
	require.True(t, cs[0].protected)
	require.Equal(t, 1, sink.n)

	// 幂等：置位期间继续 1 Hz 待命 ⇒ 只续期，不得把会话门重新置为 endedAt、不得清水位。
	endedAt := gate.endedAt
	m.processStandbyHeartbeat(ch, standbyTestDID, standbyFrame(standbyTestDID))
	gate2, ok := m.sessionGate[standbyTestDID]
	require.True(t, ok)
	require.Equal(t, endedAt, gate2.endedAt, "第二次不得重新关会话门")
	require.Equal(t, nonceEntry{counter: 11, lastSeen: now}, m.lastNonce[up], "第二次不得清水位")
}

// TestStandbyBootAlsoArms 开机待命（从未有过加密会话）同样置位：置位不要求
// 「网关还记得上一次会话」。配对保留（只把 px4Ch 置空），80005 登记不被重置。
func TestStandbyBootAlsoArms(t *testing.T) {
	m, sink := newStandbyManager()
	now := time.Now()
	ch := &gomavlib.Channel{}

	m.pairs[pairKey{qgcCh: ch, px4DeviceID: standbyTestDID}] = &pairEntry{lastSeen: now}
	m.lastTrustedDownlink[standbyTestDID] = trustedMark{
		at: now.Add(-time.Minute), channel: ch, sourceIP: "10.0.0.1",
	}

	m.processStandbyHeartbeat(ch, standbyTestDID, standbyFrame(standbyTestDID))

	require.Len(t, m.pairs, 1, "开机待命不得删配对")
	_, pending := m.epochPending[standbyTestDID]
	require.True(t, pending, "开机待命必须置位")
	require.Contains(t, m.sessionGate, standbyTestDID, "置位必须关会话门")
	require.True(t, m.standbyCandidates[standbyTestDID][0].protected)
	require.Equal(t, 1, sink.n)
}

// TestSameStandbySourcePrefersIP 身份证据优先按源 IP：通道对象漂移（NAT 重建）不算换机，
// 源 IP 变化才算可疑。两侧 IP 未知时退回通道身份。
func TestSameStandbySourcePrefersIP(t *testing.T) {
	chA := &gomavlib.Channel{}
	chB := &gomavlib.Channel{}
	mark := trustedMark{channel: chA, sourceIP: "10.0.0.1"}

	require.True(t, sameStandbySource(mark, chB, "10.0.0.1"), "同源 IP、不同通道对象 ⇒ 同一台")
	require.False(t, sameStandbySource(mark, chB, "10.0.0.2"), "源 IP 变化 ⇒ 可疑")
	require.True(t, sameStandbySource(mark, chA, ""), "源 IP 未知 ⇒ 退回通道身份")
	require.False(t, sameStandbySource(mark, chB, ""), "未知 IP 且通道不同 ⇒ 可疑")
}

// TestStandbySuspiciousOtherChannelIsNoop 窗口内异通道 ⇒ 整帧丢弃，零状态变更。
func TestStandbySuspiciousOtherChannelIsNoop(t *testing.T) {
	m, sink := newStandbyManager()
	now := time.Now()
	trusted, attacker := &gomavlib.Channel{}, &gomavlib.Channel{}
	lastSeen := now.Add(-2 * time.Minute)

	m.px4Map[standbyTestDID] = &px4Entry{channel: trusted, lastSeen: lastSeen, handshaked: true}
	m.lastTrustedDownlink[standbyTestDID] = trustedMark{
		at: now.Add(-time.Minute), channel: trusted, sourceIP: "10.0.0.1",
	}
	up := nonceKey{deviceID: standbyTestDID, dir: dirUplink}
	down := nonceKey{deviceID: standbyTestDID, dir: dirDownlink}
	m.lastNonce[up] = nonceEntry{counter: 11, lastSeen: now}
	m.lastNonce[down] = nonceEntry{counter: 22, lastSeen: now}

	m.processStandbyHeartbeat(attacker, standbyTestDID, standbyFrame(standbyTestDID))

	require.NotContains(t, m.epochPending, standbyTestDID, "可疑帧不得置位")
	e := m.px4Map[standbyTestDID]
	require.Same(t, trusted, e.channel, "可疑帧不得改写映射通道")
	require.Equal(t, lastSeen, e.lastSeen, "可疑帧不得续期 lastSeen")
	require.Equal(t, nonceEntry{counter: 11, lastSeen: now}, m.lastNonce[up])
	require.Equal(t, nonceEntry{counter: 22, lastSeen: now}, m.lastNonce[down])
	require.Empty(t, m.standbyCandidates, "可疑帧不得登记候选")
	require.NotContains(t, m.sessionGate, standbyTestDID)
	require.Empty(t, m.lastStandbyPublish, "被丢弃的帧不得推进发布窗口")
	require.Zero(t, sink.n, "可疑帧不得进下游")
}

// TestStandbyAfterGuardWindowArms 超出 5m 窗口的异源 ⇒ 不再可疑，照常置位。
func TestStandbyAfterGuardWindowArms(t *testing.T) {
	m, sink := newStandbyManager()
	now := time.Now()
	trusted, other := &gomavlib.Channel{}, &gomavlib.Channel{}

	m.lastTrustedDownlink[standbyTestDID] = trustedMark{
		at: now.Add(-6 * time.Minute), channel: trusted, sourceIP: "10.0.0.1",
	}
	up := nonceKey{deviceID: standbyTestDID, dir: dirUplink}
	m.lastNonce[up] = nonceEntry{counter: 11, lastSeen: now}

	m.processStandbyHeartbeat(other, standbyTestDID, standbyFrame(standbyTestDID))

	cs := m.standbyCandidates[standbyTestDID]
	require.Len(t, cs, 1)
	require.True(t, cs[0].protected, "置位必须插保护候选")
	require.Same(t, other, cs[0].channel)
	require.NotContains(t, m.px4Map, standbyTestDID, "置位不得建权威映射")
	require.Contains(t, m.lastNonce, up, "置位不得动水位")
	_, pending := m.epochPending[standbyTestDID]
	require.True(t, pending)
	require.Equal(t, 1, sink.n)
}

// TestStandbyCandidatePublishThrottledByDevice 候选路径每设备 2s 聚合：两帧只发布一次。
func TestStandbyCandidatePublishThrottledByDevice(t *testing.T) {
	m, sink := newStandbyManager()
	ch := &gomavlib.Channel{}

	m.processStandbyHeartbeat(ch, standbyTestDID, standbyFrame(standbyTestDID))
	m.processStandbyHeartbeat(ch, standbyTestDID, standbyFrame(standbyTestDID))

	require.Equal(t, 1, sink.n, "2s 窗口内的第二帧不得重复发布")
	require.Len(t, m.standbyCandidates[standbyTestDID], 1, "同 IP 只刷新，不新增")
}

// TestStandbyArmingIgnoresFanoutBudget 置位不受全局发布预算限制。
func TestStandbyTaskEndIgnoresFanoutBudget(t *testing.T) {
	m, sink := newStandbyManager()
	now := time.Now()
	ch := &gomavlib.Channel{}

	m.px4Map[standbyTestDID] = &px4Entry{channel: ch, lastSeen: now}
	m.lastTrustedDownlink[standbyTestDID] = trustedMark{
		at: now.Add(-time.Minute), channel: ch, sourceIP: "10.0.0.1",
	}
	m.lastNonce[nonceKey{deviceID: standbyTestDID, dir: dirDownlink}] = nonceEntry{counter: 22, lastSeen: now}
	m.fanoutBucket.tokens = 0
	m.fanoutBucket.last = now

	m.processStandbyHeartbeat(ch, standbyTestDID, standbyFrame(standbyTestDID))

	require.Equal(t, 1, sink.n, "置位必须发布，即使全局预算已耗尽")
}

// TestDownlinkRefreshesTrustedMark 被接受的下行刷新最近可信通道。
// 用 D13（已握手 + 同通道）构造「被接受」：免验签帧同样刷新信任表，且不产生 IPC。
func TestDownlinkRefreshesTrustedMark(t *testing.T) {
	m, _ := newStandbyManager()
	ch := &gomavlib.Channel{}
	m.px4Map[standbyTestDID] = &px4Entry{
		channel: ch, lastSeen: time.Now(), handshaked: true,
	}

	m.processEncrypted(ch, standbyTestDID, downlinkFrame(standbyTestDID, 2), dirDownlink)

	mark, ok := m.lastTrustedDownlink[standbyTestDID]
	require.True(t, ok)
	require.Same(t, ch, mark.channel)
	require.False(t, mark.at.IsZero())
}

// TestDownlinkEstablishmentClearsCandidates 一帧**验签通过**的加密下行建立权威映射后，
// 歧义期结束 —— 候选必须清空，否则上行会一直多播到早先登记的来源，且「已建链」后的
// 心跳拦截条件永远不成立。
func TestDownlinkEstablishmentClearsCandidates(t *testing.T) {
	o := startFakeOracle(t, func(fakeOracleRequest) fakeOracleReply { return passReply() })
	m, _ := newStandbyManager()
	m.VerifySocket = o.path()
	m.VerifyTimeout = 500 * time.Millisecond
	ch := &gomavlib.Channel{}

	// 无映射、无可信证据 ⇒ 明文待命置位（候选 + 关会话门），不建权威映射。
	// 夹具用 QGC 通道本身发待命：保护候选于是指向它，后面根帧的投递目标 == 来源，
	// 扇出循环会跳过写操作——内部用例没有 gomavlib.Node 时靠这个同指针技巧观测路由决策。
	qgcCh := &gomavlib.Channel{}
	m.qgcOnline[qgcCh] = &qgcEntry{lastSeen: time.Now()}
	m.processStandbyHeartbeat(qgcCh, standbyTestDID, standbyFrame(standbyTestDID))
	require.NotEmpty(t, m.standbyCandidates[standbyTestDID])
	require.NotContains(t, m.px4Map, standbyTestDID)

	// 置位期间会话门是关的：先让 QGC 的根帧（上行加密心跳）消费置位并开门——真实时序。
	m.processEncrypted(qgcCh, standbyTestDID, verifyFrame(standbyTestDID, 0, 11, 37), dirUplink)
	require.NotContains(t, m.epochPending, standbyTestDID, "根帧必须消费置位")

	m.processEncrypted(ch, standbyTestDID, downlinkFrame(standbyTestDID, 2), dirDownlink)
	waitVerifyIdle(t, m)

	require.Contains(t, m.px4Map, standbyTestDID)
	require.Empty(t, m.standbyCandidates[standbyTestDID],
		"建立权威映射后候选必须清空，上行回到单播")
}

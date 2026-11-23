package messageman

import (
	"testing"
	"time"

	"github.com/bluenviron/gomavlib/v4"
	"github.com/stretchr/testify/require"
)

// 本文件钉住协议 §7.6 的两阶段「握手标记」（epochPending）：
//
//	置位（明文待命心跳）→ 根帧放行（上行加密心跳）→ 撤销（加密下行 / TTL 到期）
//
// 为什么是内部用例：判据全在**未导出**状态上 —— epochPending 表、双向 lastNonce、
// sessionGate 的开合、standbyCandidates 的存活。外部用例只能看「帧到没到对端」，
// 而这里要钉的恰恰是「到与不到之间，网关记住了什么」。

const epochDID = uint32(10001001)

// epochFixture 是一个「已置位」的网关快照。
//
// ‼️ 待命来源故意用**同一个 channel** 既当 PX4 侧（置位来源）又当 QGC 上行来源：
// 置位把它插成保护候选，而上行扇出末尾有 `if target != srcCh` ⇒ 写操作被跳过，
// 于是本文件不需要构造 gomavlib.Node（Node 留 nil，真去转发会 nil 解引用 panic）。
// 这条夹具约定与 pair_ttl_internal_test.go 同源，换来的是判据不会被 panic 打断。
type epochFixture struct {
	m   *Manager
	ch  *gomavlib.Channel
	did uint32
}

func newArmedEpoch(t *testing.T) *epochFixture {
	t.Helper()

	m := newBareManager()
	m.MapTTL = time.Minute
	ch := &gomavlib.Channel{}
	m.qgcOnline[ch] = &qgcEntry{lastSeen: time.Now()}

	// 9B 明文待命心跳 = 置位信号。
	m.processStandbyHeartbeat(ch, epochDID, verifyFrame(epochDID, 0, 0, 9))
	require.Contains(t, m.epochPending, epochDID,
		"夹具前提不成立：待命心跳没有置位，本文件每一格都会空转")

	return &epochFixture{m: m, ch: ch, did: epochDID}
}

func oldWatermarks(f *epochFixture) (nonceKey, nonceKey, nonceEntry) {
	up := nonceKey{deviceID: f.did, dir: dirUplink}
	down := nonceKey{deviceID: f.did, dir: dirDownlink}
	stale := nonceEntry{counter: 1001, lastSeen: time.Now().Add(-time.Minute)}
	f.m.lastNonce[up] = stale
	f.m.lastNonce[down] = stale
	return up, down, stale
}

// TestEpochRootHeartbeatConsumesPendingAndClearsWatermarks 钉 §7.6 步骤 2 的全部动作：
// 消费置位 → 跳判重放 → 清双向水位 → 打开会话门 → 写本帧 counter。
//
// 判定力来自「新起点 3 低于旧水位 1001」：不豁免判重放，这一帧在入口就被丢了，
// 后面每一条断言都不会成立。
func TestEpochRootHeartbeatConsumesPendingAndClearsWatermarks(t *testing.T) {
	f := newArmedEpoch(t)
	up, down, _ := oldWatermarks(f)

	f.m.processEncrypted(f.ch, f.did, verifyFrame(f.did, 0, 3, 37), dirUplink)

	require.NotContains(t, f.m.epochPending, f.did, "根帧必须消费置位（只此一帧）")
	require.NotContains(t, f.m.lastNonce, down, "根帧必须清下行水位")
	require.Equal(t, uint64(3), f.m.lastNonce[up].counter,
		"根帧必须成为上行新起点（先清后写，不得被自己抹掉）")

	g, ok := f.m.sessionGate[f.did]
	require.True(t, ok)
	require.False(t, g.endedAt.After(g.openedAt), "根帧被实际转发 ⇒ 会话门必须打开")

	// 只此一帧：下一帧低于水位的同形状心跳照常被判重放。
	m := f.m
	m.processEncrypted(f.ch, f.did, verifyFrame(f.did, 0, 2, 37), dirUplink)
	require.Equal(t, uint64(3), m.lastNonce[up].counter, "置位消费后不得再豁免第二帧")
}

// TestRootMustBeEncryptedHeartbeat 钉根帧的**形态**判据：GCS 端点 + msgID==0 +
// plen≥28，三者缺一不可。
//
// 用**非心跳加密上行**替换「任意加密上行」是 2026-11-23 的裁定：QGC 非引入方的
// 加密心跳被 isIntroducerFor 直接拒发，而任意加密上行只要 2 s 内有新鲜下行就会被
// allowsUplink 放行 —— 心跳把「能消费置位的发送方集合」缩到最小。
func TestRootMustBeEncryptedHeartbeat(t *testing.T) {
	cases := []struct {
		name  string
		msgID uint32
		plen  int
	}{
		{"非心跳加密上行", 33, 36},
		{"明文长度的 msgID=0", 0, 9},
		{"低于 28B 的 msgID=0", 0, 20},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newArmedEpoch(t)
			up, down, stale := oldWatermarks(f)

			// counter 取 1002 > 旧水位 1001：非根帧没有判重放豁免，取低值会在入口被丢，
			// 那样「置位还在」就分不清是「形态没被认成根」还是「整帧被丢了」。
			f.m.processEncrypted(f.ch, f.did, verifyFrame(f.did, tc.msgID, 1002, tc.plen), dirUplink)

			require.Contains(t, f.m.epochPending, f.did, "非根帧不得消费置位")
			require.Equal(t, stale, f.m.lastNonce[down], "非根帧不得清下行水位")
			require.Equal(t, uint64(1002), f.m.lastNonce[up].counter,
				"非根帧按正常路径写自己的 counter（不是「什么都不做」）")
		})
	}
}

// TestRootEarlyReturnKeepsPending 钉 §7.6 步骤 2 的**写点位置**：根帧的消费必须落在
// 登记闸、目标集闸之后。放在早退之前会出现半完成态 —— 置位没了、上行没有目标、
// 下一帧心跳不再算根，机构彻底卡死。
func TestRootEarlyReturnKeepsPending(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(f *epochFixture)
	}{
		{
			name: "未登记的 GCS 来源",
			mutate: func(f *epochFixture) {
				delete(f.m.qgcOnline, f.ch)
			},
		},
		{
			name: "候选被清空（上行无目标）",
			mutate: func(f *epochFixture) {
				delete(f.m.standbyCandidates, f.did)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newArmedEpoch(t)
			up, down, stale := oldWatermarks(f)
			tc.mutate(f)

			f.m.processEncrypted(f.ch, f.did, verifyFrame(f.did, 0, 3, 37), dirUplink)

			require.Contains(t, f.m.epochPending, f.did,
				"早退必须让置位保持有效，等下一帧心跳重试")
			require.Equal(t, stale, f.m.lastNonce[up], "早退不得写上行水位")
			require.Equal(t, stale, f.m.lastNonce[down], "早退不得清下行水位")
		})
	}
}

// TestEncryptedDownlinkRevokesPendingWithoutTouchingWatermarks 钉 §7.6 步骤 3：
// 见到该机的加密下行 ⇒ 撤销置位，水位原样。
//
// 两个位置要求一起钉：钩子必须在会话门**之前**（门关着，放门后永不触发）；
// 又必须在「置位之后」—— 置位前这张表里没有该 deviceID，旧纪元在途下行不会误触发。
func TestEncryptedDownlinkRevokesPendingWithoutTouchingWatermarks(t *testing.T) {
	f := newArmedEpoch(t)
	up, down, stale := oldWatermarks(f)

	f.m.processEncrypted(f.ch, f.did, verifyFrame(f.did, 33, 1002, 36), dirDownlink)

	require.NotContains(t, f.m.epochPending, f.did, "加密下行必须撤销置位")
	require.Equal(t, stale, f.m.lastNonce[up], "撤销不得清上行水位")
	require.Equal(t, stale, f.m.lastNonce[down], "撤销不得清下行水位")

	// 撤销之后同一帧形状不再有意义：再来一帧上行心跳既不是根，也不能把门打开到
	// 水位被清的状态（下行水位仍在，判重放照常工作）。
	f.m.processEncrypted(f.ch, f.did, verifyFrame(f.did, 0, 3, 37), dirUplink)
	require.Equal(t, stale, f.m.lastNonce[down], "撤销后的心跳不得清下行水位")
}

// TestEpochPendingTTLAndRenewal 钉 §7.6 步骤 3 的 TTL 语义：有效期由**最近一次**待命
// 心跳决定（不是一次性倒计时），过期即撤销且判定即删。
//
// 用 activeLocked 的可注入 now 把「续期前 / 续期后」放在同一时刻比较，避免 sleeps。
func TestEpochPendingTTLAndRenewal(t *testing.T) {
	f := newArmedEpoch(t)
	f.m.EpochPendingTTL = time.Minute

	// 续期前：最后一次待命是 30 s 前。探针取「现在 + 40 s」= 距待命 70 s > TTL ⇒ 过期。
	st := f.m.epochPending[f.did]
	st.lastStandbySeen = st.lastStandbySeen.Add(-30 * time.Second)
	f.m.epochPending[f.did] = st
	probe := time.Now().Add(40 * time.Second)
	require.False(t, f.m.epochPendingActiveLocked(f.did, probe),
		"距最近一次待命超过 TTL ⇒ 置位必须失效")
	require.NotContains(t, f.m.epochPending, f.did, "失效判定必须顺手删表")

	// 续期后：同一探针时刻，距待命只有 40 s < TTL ⇒ 仍有效；且不得重新置位。
	f.m.epochPending[f.did] = st
	f.m.processStandbyHeartbeat(f.ch, f.did, verifyFrame(f.did, 0, 0, 9))
	st2 := f.m.epochPending[f.did]
	require.Equal(t, st.armedAt, st2.armedAt, "续期不得重新置位（armedAt 不变）")
	require.True(t, f.m.epochPendingActiveLocked(f.did, probe),
		"1 Hz 待命心跳必须让置位在 PX4 待命期一直有效")
}

// TestPruneHoldsCandidatesWhilePending 钉 §7.6.1 第 5 条：px4Map 已删 ⇒ 根帧的上行目标
// **完全**依赖候选；候选一被 MapTTL 清掉，根帧就落在「无目标」早退上，机构卡死。
//
// 阴性对照不可省：置位结束后，同一条陈旧候选必须被正常清掉 —— 否则「候选还在」
// 不能归因于豁免。
func TestPruneHoldsCandidatesWhilePending(t *testing.T) {
	f := newArmedEpoch(t)
	f.m.MapTTL = 2 * time.Second

	// 候选拨老到远超 MapTTL；置位仍有效（epoch TTL 默认 30 s）。
	cs := f.m.standbyCandidates[f.did]
	require.Len(t, cs, 1, "夹具前提：置位必须插了一条保护候选")
	cs[0].lastSeen = cs[0].lastSeen.Add(-time.Minute)
	f.m.standbyCandidates[f.did] = cs

	f.m.prune()
	require.Len(t, f.m.standbyCandidates[f.did], 1,
		"置位期间候选不得被 MapTTL 清掉（根帧的目标集会变空）")

	// 阴性对照：置位结束 ⇒ 同一陈旧候选必须被清掉。
	delete(f.m.epochPending, f.did)
	f.m.prune()
	require.NotContains(t, f.m.standbyCandidates, f.did,
		"置位结束后候选仍活着 ⇒ 豁免条件写反了（恒保留），上一格没有判别力")

	// 参数口径：epoch_pending_hold_candidates=false ⇒ 不豁免。
	f2 := newArmedEpoch(t)
	f2.m.MapTTL = 2 * time.Second
	f2.m.EpochPendingReleaseCandidates = true
	cs2 := f2.m.standbyCandidates[f2.did]
	cs2[0].lastSeen = cs2[0].lastSeen.Add(-time.Minute)
	f2.m.standbyCandidates[f2.did] = cs2
	f2.m.prune()
	require.NotContains(t, f2.m.standbyCandidates, f2.did,
		"epoch_pending_hold_candidates=false 时必须照常按 MapTTL 清候选")
}

// TestSuspiciousStandbyDoesNotArm 回归钉住 §7.6.1 第 3 条的前提：置位路径不得绕过
// 身份守卫。异源且在 StandbyGuard 窗口内的待命必须整帧丢弃，连置位都不许。
//
// （standby_guard_internal_test.go 已覆盖同源/异源的判定细节；这里只补「可疑帧不置位」
// 这一条，因为置位是本文件其余用例的前提。）
func TestSuspiciousStandbyDoesNotArm(t *testing.T) {
	m := newBareManager()
	m.MapTTL = time.Minute
	trusted := &gomavlib.Channel{}
	spoof := &gomavlib.Channel{}
	m.lastTrustedDownlink[epochDID] = trustedMark{
		at: time.Now(), channel: trusted, sourceIP: "10.0.0.1",
	}

	m.processStandbyHeartbeat(spoof, epochDID, verifyFrame(epochDID, 0, 0, 9))

	require.NotContains(t, m.epochPending, epochDID,
		"可疑待命心跳不得置位：否则伪造者能关掉会话门、清掉路由，再消费置位把水位钉高")
	require.Empty(t, m.standbyCandidates[epochDID], "可疑帧也不得建候选")
	require.Empty(t, m.sessionGate, "可疑帧不得关会话门")
}

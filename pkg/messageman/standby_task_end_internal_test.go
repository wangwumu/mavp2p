package messageman

import (
	"testing"
	"time"

	"github.com/bluenviron/gomavlib/v4"
	"github.com/stretchr/testify/require"
)

// TestStandbyArmsEpochPending 钉住 §7.6 步骤 1（置位）的完整状态变更。
//
// 置位**不动水位**：水位只在该 deviceID 的第一帧上行加密心跳到达时清（根帧放行，
// 见 epoch_pending_internal_test.go）。置位只做路由侧清理：
//   - 删 px4Map（handshaked 随之消失）；
//   - 配对**保留**，只把 px4Ch 置空；
//   - 关会话门；
//   - 强制插保护候选并立即扇出；
//   - 双向水位保持原样。
//
// 为什么必须是内部用例：置位同时关会话门，而开门的第一条 QGC 上行必然重建配对
// ⇒「配对是否被保留」从外部行为上不容易观测。
func TestStandbyArmsEpochPending(t *testing.T) {
	m := newBareManager()
	now := time.Now()
	const did = uint32(10001001)

	srcCh := &gomavlib.Channel{}
	qgcCh := &gomavlib.Channel{}
	pk := pairKey{qgcCh: qgcCh, px4DeviceID: did}
	// qgcSeen 故意拨老：扇出目标为空，bare manager 没有 Node 可写；发布仍因 Sink 存在而成立。
	m.pairs[pk] = &pairEntry{
		px4Ch: srcCh, lastSeen: now, qgcSeen: now.Add(-time.Hour), lastTraffic: now,
	}
	m.px4Map[did] = &px4Entry{channel: srcCh, handshaked: true}
	m.lastTrustedDownlink[did] = trustedMark{at: now, channel: srcCh, sourceIP: "10.0.0.1"}
	nkDown := nonceKey{deviceID: did, dir: dirDownlink}
	nkUp := nonceKey{deviceID: did, dir: dirUplink}
	m.lastNonce[nkDown] = nonceEntry{counter: 9, lastSeen: now}
	m.lastNonce[nkUp] = nonceEntry{counter: 7, lastSeen: now}
	sink := &countSink{}
	m.Sink = sink

	fr := verifyFrame(did, 0, 0, 9)
	m.processStandbyHeartbeat(srcCh, did, fr)

	// 配对保留、PX4 通道置空。
	pe, hasPair := m.pairs[pk]
	require.True(t, hasPair, "置位不得删配对（QGC 的 80005 登记不该被重置）")
	require.Nil(t, pe.px4Ch, "置位必须把配对的 PX4 通道置空")

	_, hasPX4 := m.px4Map[did]
	require.False(t, hasPX4, "置位必须删已验签映射（handshaked 随条目消失）")

	// 水位保持原样——这是与旧「任务结束即清」实现的关键区别。
	require.Equal(t, nonceEntry{counter: 9, lastSeen: now}, m.lastNonce[nkDown], "置位不得清下行水位")
	require.Equal(t, nonceEntry{counter: 7, lastSeen: now}, m.lastNonce[nkUp], "置位不得清上行水位")

	st, pending := m.epochPending[did]
	require.True(t, pending, "置位必须落进 epochPending")
	require.Equal(t, st.lastStandbySeen, st.armedAt, "首条待命同时是置位时刻与续期时刻")

	g, ok := m.sessionGate[did]
	require.True(t, ok, "置位必须关会话门")
	require.True(t, g.endedAt.After(g.openedAt), "会话门必须处于关闭态")

	cs := m.standbyCandidates[did]
	require.Len(t, cs, 1)
	require.True(t, cs[0].protected)
	require.Same(t, srcCh, cs[0].channel)
	require.Equal(t, 1, sink.n, "置位必须发布")

	// 幂等：置位期间同源待命只续期，不重复清理。
	armed := st.armedAt
	m.processStandbyHeartbeat(srcCh, did, fr)

	st2, pending := m.epochPending[did]
	require.True(t, pending)
	require.Equal(t, armed, st2.armedAt, "重复待命不得重新置位（armedAt 不变）")
	require.False(t, st2.lastStandbySeen.Before(st.lastStandbySeen), "重复待命必须续期")
	g2, ok := m.sessionGate[did]
	require.True(t, ok)
	require.Equal(t, g.endedAt, g2.endedAt, "重复待命不得重关会话门")
	require.Equal(t, nonceEntry{counter: 9, lastSeen: now}, m.lastNonce[nkDown], "重复待命不得清水位")
	require.Equal(t, nonceEntry{counter: 7, lastSeen: now}, m.lastNonce[nkUp], "重复待命不得清水位")
	require.Len(t, m.standbyCandidates[did], 1, "重复待命不得新增候选")
}

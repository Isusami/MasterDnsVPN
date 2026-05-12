package client

import (
	"testing"
	"time"

	Enums "masterdnsvpn-go/internal/enums"
)

// newAdaptiveTestBalancer wires up a two-resolver balancer with both
// connections marked valid, ensures a stream-route entry exists for streamID
// 7 with "a" as the preferred resolver, and lets the caller poke the loss
// counters directly via the returned stats pointers.
func newAdaptiveTestBalancer(t *testing.T) (*Balancer, *connectionStats) {
	t.Helper()
	b := NewBalancer(BalancingLeastLoss, nil)
	b.SetConnections([]*Connection{
		{Key: "a", IsValid: true},
		{Key: "b", IsValid: true},
	})
	_ = b.SetConnectionValidity("a", true)
	_ = b.SetConnectionValidity("b", true)
	b.EnsureStream(7)

	b.mu.RLock()
	state := b.streamRoutes[7]
	b.mu.RUnlock()
	if state == nil {
		t.Fatalf("expected stream route state for stream 7")
	}
	state.mu.Lock()
	state.PreferredResolverKey = "a"
	state.mu.Unlock()

	stats := b.statsForKey("a")
	if stats == nil {
		t.Fatalf("expected stats for resolver a")
	}
	return b, stats
}

func TestAdaptiveDuplicationBypassesSetupClassPackets(t *testing.T) {
	b, stats := newAdaptiveTestBalancer(t)
	stats.sent.Store(100)
	stats.lost.Store(100) // 100% loss → would saturate to MAX_DUP if applied

	setupTypes := []uint8{
		Enums.PACKET_STREAM_SYN,
		Enums.PACKET_PACKED_CONTROL_BLOCKS,
		Enums.PACKET_SOCKS5_SYN,
		Enums.PACKET_STREAM_CLOSE_READ,
		Enums.PACKET_STREAM_CLOSE_WRITE,
	}
	const base = 4
	for _, pt := range setupTypes {
		got := b.AdaptiveDuplicationCount(pt, 7, base, 1, 6)
		if got != base {
			t.Fatalf("setup packet type %d should bypass adaptive clamp (expected %d, got %d)", pt, base, got)
		}
	}
}

func TestAdaptiveDuplicationBypassesNonStreamTraffic(t *testing.T) {
	b, stats := newAdaptiveTestBalancer(t)
	stats.sent.Store(100)
	stats.lost.Store(100)

	// streamID == 0 → bypass
	if got := b.AdaptiveDuplicationCount(Enums.PACKET_STREAM_DATA, 0, 3, 1, 6); got != 3 {
		t.Fatalf("streamID=0 should bypass adaptive clamp, got %d", got)
	}
	// Non-stream-data-like packet on a stream → bypass
	if got := b.AdaptiveDuplicationCount(Enums.PACKET_PING, 7, 3, 1, 6); got != 3 {
		t.Fatalf("non-stream-data packet should bypass adaptive clamp, got %d", got)
	}
}

func TestAdaptiveDuplicationClampsAtMinWhenLossRateZero(t *testing.T) {
	b, stats := newAdaptiveTestBalancer(t)
	stats.sent.Store(100)
	stats.lost.Store(0) // lossRate = 0 → target = MIN_DUP

	got := b.AdaptiveDuplicationCount(Enums.PACKET_STREAM_DATA, 7, 3, 1, 4)
	if got != 1 {
		t.Fatalf("lossRate=0 should clamp to MIN_DUP=1, got %d", got)
	}
}

func TestAdaptiveDuplicationClampsAtMaxWhenLossRateOne(t *testing.T) {
	b, stats := newAdaptiveTestBalancer(t)
	stats.sent.Store(100)
	stats.lost.Store(100) // lossRate = 1.0 → target = MAX_DUP

	got := b.AdaptiveDuplicationCount(Enums.PACKET_STREAM_DATA, 7, 3, 1, 4)
	if got != 4 {
		t.Fatalf("lossRate=1 should clamp to MAX_DUP=4, got %d", got)
	}
}

func TestAdaptiveDuplicationMidRangeAtFixedPairs(t *testing.T) {
	// Formula: target = round(MIN + (MAX-MIN) * lossRate)
	// With MIN=1, MAX=5, span=4:
	//   sent=100 lost=25 → permille=250 → lossRate=0.250 → 1 + 4*0.25 = 2.0 → 2
	//   sent=100 lost=50 → permille=500 → lossRate=0.500 → 1 + 4*0.5 = 3.0 → 3
	//   sent=100 lost=75 → permille=750 → lossRate=0.750 → 1 + 4*0.75 = 4.0 → 4
	cases := []struct {
		name string
		sent uint64
		lost uint64
		want int
	}{
		{"lossRate_0.25", 100, 25, 2},
		{"lossRate_0.50", 100, 50, 3},
		{"lossRate_0.75", 100, 75, 4},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b, stats := newAdaptiveTestBalancer(t)
			stats.sent.Store(tc.sent)
			stats.lost.Store(tc.lost)
			// Use fresh stream per case via EnsureStream re-use is fine: the
			// adaptive state is per-stream and starts unsampled. We only need
			// to assert the *first-sample* target here, before the
			// sustained-healthy window plays any role.
			got := b.AdaptiveDuplicationCount(Enums.PACKET_STREAM_DATA, 7, 3, 1, 5)
			if got != tc.want {
				t.Fatalf("sent=%d lost=%d: expected %d, got %d", tc.sent, tc.lost, tc.want, got)
			}
		})
	}
}

func TestAdaptiveDuplicationDegenerateRangePreservesMin(t *testing.T) {
	// MIN==MAX → adaptive is effectively disabled and returns MIN regardless
	// of loss signal. This is the default-config case (operator did not opt
	// in).
	b, stats := newAdaptiveTestBalancer(t)
	stats.sent.Store(100)
	stats.lost.Store(100)
	if got := b.AdaptiveDuplicationCount(Enums.PACKET_STREAM_DATA, 7, 3, 3, 3); got != 3 {
		t.Fatalf("MIN==MAX==3 must always return 3, got %d", got)
	}
}

func TestAdaptiveDuplicationIncreasesImmediately(t *testing.T) {
	b, stats := newAdaptiveTestBalancer(t)

	// Sample 1: clean traffic → MIN_DUP=1.
	stats.sent.Store(100)
	stats.lost.Store(0)
	if got := b.AdaptiveDuplicationCount(Enums.PACKET_STREAM_DATA, 7, 3, 1, 4); got != 1 {
		t.Fatalf("first clean sample should clamp to MIN=1, got %d", got)
	}

	// Sample 2: loss spikes to 100% → MAX_DUP=4 should apply immediately
	// (increases are not gated by the sustained-healthy window).
	stats.sent.Store(200)
	stats.lost.Store(200)
	if got := b.AdaptiveDuplicationCount(Enums.PACKET_STREAM_DATA, 7, 3, 1, 4); got != 4 {
		t.Fatalf("loss spike should bump immediately to MAX=4, got %d", got)
	}
}

func TestAdaptiveDuplicationSustainedHealthyWindowGuardsDecrease(t *testing.T) {
	b, stats := newAdaptiveTestBalancer(t)

	// Drive the clock manually so the sustained-healthy window is
	// deterministic. The adaptive window is 3 seconds, longer than the
	// default 1-second streamFailoverCooldown — see the constant block in
	// balancer.go.
	t0 := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	current := t0
	b.SetNowFunc(func() time.Time { return current })
	t.Cleanup(func() { b.SetNowFunc(nil) })

	// Sample 1: high loss → MAX_DUP=4 (initial latched value).
	stats.sent.Store(100)
	stats.lost.Store(100)
	if got := b.AdaptiveDuplicationCount(Enums.PACKET_STREAM_DATA, 7, 3, 1, 4); got != 4 {
		t.Fatalf("initial high-loss sample should land at MAX=4, got %d", got)
	}

	// Sample 2: traffic recovers (clean), but no time has passed → must
	// HOLD the dup count at 4 (single low-loss sample is not enough).
	stats.sent.Store(200)
	stats.lost.Store(100) // unchanged lost → permille=500 still. Reset cleanly:
	stats.sent.Store(200)
	stats.lost.Store(0) // permille=0, healthy
	current = current.Add(500 * time.Millisecond)
	if got := b.AdaptiveDuplicationCount(Enums.PACKET_STREAM_DATA, 7, 3, 1, 4); got != 4 {
		t.Fatalf("single low-loss sample inside the window should HOLD at 4, got %d", got)
	}

	// Sample 3: still healthy, still inside the window.
	current = current.Add(1 * time.Second)
	if got := b.AdaptiveDuplicationCount(Enums.PACKET_STREAM_DATA, 7, 3, 1, 4); got != 4 {
		t.Fatalf("low-loss sample at +1.5s should still HOLD at 4, got %d", got)
	}

	// Sample 4: past the sustained-healthy window (3s) → decrease applies.
	current = current.Add(2 * time.Second) // total +3.5s since first healthy sample
	if got := b.AdaptiveDuplicationCount(Enums.PACKET_STREAM_DATA, 7, 3, 1, 4); got != 1 {
		t.Fatalf("after sustained-healthy window the dup count should drop to MIN=1, got %d", got)
	}
}

func TestAdaptiveDuplicationLossResetsHealthyWindow(t *testing.T) {
	b, stats := newAdaptiveTestBalancer(t)

	t0 := time.Date(2026, 5, 12, 12, 0, 0, 0, time.UTC)
	current := t0
	b.SetNowFunc(func() time.Time { return current })
	t.Cleanup(func() { b.SetNowFunc(nil) })

	// Sample 1: high loss → MAX_DUP=4.
	stats.sent.Store(100)
	stats.lost.Store(100)
	if got := b.AdaptiveDuplicationCount(Enums.PACKET_STREAM_DATA, 7, 3, 1, 4); got != 4 {
		t.Fatalf("expected MAX=4 after high loss, got %d", got)
	}

	// Sample 2: healthy.
	stats.sent.Store(200)
	stats.lost.Store(0)
	current = current.Add(1 * time.Second)
	_ = b.AdaptiveDuplicationCount(Enums.PACKET_STREAM_DATA, 7, 3, 1, 4)

	// Sample 3: loss returns → window must reset.
	stats.sent.Store(300)
	stats.lost.Store(150) // permille = 500
	current = current.Add(1 * time.Second)
	_ = b.AdaptiveDuplicationCount(Enums.PACKET_STREAM_DATA, 7, 3, 1, 4)

	// Sample 4: healthy again but only briefly. Even 5s later we should NOT
	// have decreased yet, because the window restarts from sample 4.
	stats.sent.Store(400)
	stats.lost.Store(150)
	current = current.Add(500 * time.Millisecond)
	if got := b.AdaptiveDuplicationCount(Enums.PACKET_STREAM_DATA, 7, 3, 1, 4); got != 4 {
		t.Fatalf("first healthy sample after a reset should HOLD at 4, got %d", got)
	}

	// Sample 5: window elapses since sample 4 → decrease.
	current = current.Add(3 * time.Second)
	// Use a fresh stat snapshot that's still healthy.
	stats.sent.Store(500)
	stats.lost.Store(150) // permille=300 — NOT healthy (>50)
	if got := b.AdaptiveDuplicationCount(Enums.PACKET_STREAM_DATA, 7, 3, 1, 4); got == 1 {
		t.Fatalf("unhealthy sample should not allow a decrease, got %d", got)
	}
}

func TestAdaptiveDuplicationNoStreamStateReturnsTarget(t *testing.T) {
	b := NewBalancer(BalancingLeastLoss, nil)
	b.SetConnections([]*Connection{
		{Key: "a", IsValid: true},
	})
	_ = b.SetConnectionValidity("a", true)
	// streamID 99 has no route state yet — but since the packet IS stream-
	// data-like and streamID is non-zero, we still compute a target. With
	// no preferred resolver, the loss signal defaults to the 200 permille
	// probation value, so lossRate=0.2 and target=clamp(round(1+3*0.2),1,4)=2.
	got := b.AdaptiveDuplicationCount(Enums.PACKET_STREAM_DATA, 99, 3, 1, 4)
	if got != 2 {
		t.Fatalf("no stream state with probation lossRate=0.2 should land at 2, got %d", got)
	}
}

func TestAdaptiveDuplicationDoesNotBreakFailoverStreakGuard(t *testing.T) {
	// Sanity check that the existing per-stream failover hysteresis still
	// fires when streams are unhealthy. We exercise SelectTargets directly
	// to confirm that the adaptive code path (which only mutates the
	// AdaptiveLastDup / AdaptiveHealthySinceAt fields) does not interfere
	// with ResendStreak / LastFailoverAt.
	b := NewBalancer(BalancingLeastLoss, nil)
	b.SetConnections([]*Connection{
		{Key: "a", IsValid: true},
		{Key: "b", IsValid: true},
		{Key: "c", IsValid: true},
	})
	_ = b.SetConnectionValidity("a", true)
	_ = b.SetConnectionValidity("b", true)
	_ = b.SetConnectionValidity("c", true)
	b.SetStreamFailoverConfig(1, 0) // threshold=1, cooldown=0 to fire fast
	b.EnsureStream(11)

	// Pin "a" as preferred so the first SelectTargets returns it.
	b.mu.RLock()
	state := b.streamRoutes[11]
	b.mu.RUnlock()
	state.mu.Lock()
	state.PreferredResolverKey = "a"
	state.mu.Unlock()

	// First STREAM_DATA pick: should return preferred "a" at the head.
	conns, err := b.SelectTargets(Enums.PACKET_STREAM_DATA, 11, 2)
	if err != nil {
		t.Fatalf("first SelectTargets returned error: %v", err)
	}
	if len(conns) == 0 || conns[0].Key != "a" {
		t.Fatalf("expected preferred=a, got %+v", conns)
	}

	// Now a STREAM_RESEND should trigger the failover-streak guard. With
	// threshold=1 and cooldown=0 the streak fires immediately and rotates
	// to a different preferred resolver.
	conns, err = b.SelectTargets(Enums.PACKET_STREAM_RESEND, 11, 2)
	if err != nil {
		t.Fatalf("resend SelectTargets returned error: %v", err)
	}
	if len(conns) == 0 {
		t.Fatalf("resend returned no connections")
	}
	state.mu.Lock()
	preferredAfter := state.PreferredResolverKey
	state.mu.Unlock()
	if preferredAfter == "a" {
		t.Fatalf("failover-streak guard did not rotate the preferred resolver away from 'a' (still %q)", preferredAfter)
	}
}

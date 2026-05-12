package client

import "testing"

// statsForLossScoreTest looks up the underlying connectionStats for serverKey
// so individual tests can poke (sent, lost) directly without going through
// ReportSend / ReportTimeout (the latter has side effects that may auto-disable
// the resolver when the active set is small).
func statsForLossScoreTest(t *testing.T, b *Balancer, serverKey string) *connectionStats {
	t.Helper()
	stats := b.statsForKey(serverKey)
	if stats == nil {
		t.Fatalf("expected stats for resolver %q", serverKey)
	}
	return stats
}

func newLossScoreTestBalancer(t *testing.T) *Balancer {
	t.Helper()
	b := NewBalancer(BalancingLeastLoss, nil)
	b.SetConnections([]*Connection{
		{Key: "a", IsValid: true},
		{Key: "b", IsValid: true},
	})
	_ = b.SetConnectionValidity("a", true)
	_ = b.SetConnectionValidity("b", true)
	return b
}

func TestLossScoreInitialProbationForUnknownKey(t *testing.T) {
	b := NewBalancer(BalancingLeastLoss, nil)
	if got := b.LossScore("nonexistent"); got != 200 {
		t.Fatalf("expected 200 for unknown resolver, got %d", got)
	}
}

func TestLossScoreInitialProbationWhenSentBelowFive(t *testing.T) {
	b := newLossScoreTestBalancer(t)
	stats := statsForLossScoreTest(t, b, "a")
	stats.sent.Store(4)
	stats.lost.Store(0)
	if got := b.LossScore("a"); got != 200 {
		t.Fatalf("expected probation value 200 when sent<5, got %d", got)
	}
}

func TestLossScoreCleanTrafficReturnsZero(t *testing.T) {
	b := newLossScoreTestBalancer(t)
	stats := statsForLossScoreTest(t, b, "a")
	stats.sent.Store(100)
	stats.lost.Store(0)
	if got := b.LossScore("a"); got != 0 {
		t.Fatalf("expected 0 for clean traffic, got %d", got)
	}
}

func TestLossScoreExactRatioAtFixedPairs(t *testing.T) {
	cases := []struct {
		name string
		sent uint64
		lost uint64
		want uint64 // (lost * 1000) / sent
	}{
		{"5_sent_1_lost", 5, 1, 200},
		{"10_sent_1_lost", 10, 1, 100},
		{"100_sent_5_lost", 100, 5, 50},
		{"100_sent_25_lost", 100, 25, 250},
		{"100_sent_50_lost", 100, 50, 500},
		{"200_sent_50_lost", 200, 50, 250},
		{"1000_sent_750_lost", 1000, 750, 750},
		{"1000_sent_1000_lost", 1000, 1000, 1000},
	}

	// Per the plan: assert exact ratios at fixed (sent, lost) pairs rather
	// than pure monotonicity under increasing loss, because lossScoreLocked is
	// a ratio over a growing `sent` denominator — the rate can drop while
	// losses accumulate as sent grows.
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := newLossScoreTestBalancer(t)
			stats := statsForLossScoreTest(t, b, "a")
			stats.sent.Store(tc.sent)
			stats.lost.Store(tc.lost)
			got := b.LossScore("a")
			if got != tc.want {
				t.Fatalf("LossScore(a) with sent=%d lost=%d: got %d, want %d", tc.sent, tc.lost, got, tc.want)
			}
		})
	}
}

func TestLossScoreIsPerResolver(t *testing.T) {
	b := newLossScoreTestBalancer(t)
	statsA := statsForLossScoreTest(t, b, "a")
	statsA.sent.Store(100)
	statsA.lost.Store(0)
	statsB := statsForLossScoreTest(t, b, "b")
	statsB.sent.Store(100)
	statsB.lost.Store(50)

	if got := b.LossScore("a"); got != 0 {
		t.Fatalf("LossScore(a) clean: got %d, want 0", got)
	}
	if got := b.LossScore("b"); got != 500 {
		t.Fatalf("LossScore(b) at 50%% loss: got %d, want 500", got)
	}
}

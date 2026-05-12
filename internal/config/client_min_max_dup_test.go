// ==============================================================================
// MasterDnsVPN
// Author: MasterkinG32
// Github: https://github.com/masterking32
// Year: 2026
// ==============================================================================

package config

import (
	"os"
	"path/filepath"
	"testing"
)

// finalizeMinMaxDup is a small shorthand that funnels (rawDup, minDup, maxDup)
// through finalizeClientConfig and returns the resolved (effectiveDup, min,
// max) triple so tests can assert behavior without hand-building a full
// ClientConfig each time.
func finalizeMinMaxDup(t *testing.T, rawDup, rawMin, rawMax int) (int, int, int) {
	t.Helper()
	dir := t.TempDir()
	resolversPath := filepath.Join(dir, "client_resolvers.txt")
	if err := os.WriteFile(resolversPath, []byte("8.8.8.8\n"), 0o644); err != nil {
		t.Fatalf("WriteFile resolvers failed: %v", err)
	}
	cfg := defaultClientConfig()
	cfg.EncryptionKey = "secret"
	cfg.Domains = []string{"v.domain.com"}
	cfg.ConfigDir = dir
	cfg.ResolversFilePath = resolversPath
	cfg.PacketDuplicationCount = rawDup
	cfg.MinDup = rawMin
	cfg.MaxDup = rawMax
	out, err := finalizeClientConfig(cfg)
	if err != nil {
		t.Fatalf("finalizeClientConfig returned error: %v", err)
	}
	return out.PacketDuplicationCount, out.MinDup, out.MaxDup
}

func TestMinMaxDupDefaultToEffectivePacketDuplicationWhenUnset(t *testing.T) {
	dup, mn, mx := finalizeMinMaxDup(t, 3, 0, 0)
	if dup != 3 {
		t.Fatalf("expected effective PacketDuplicationCount=3, got %d", dup)
	}
	if mn != dup || mx != dup {
		t.Fatalf("expected MIN_DUP==MAX_DUP==effective dup (%d), got min=%d max=%d", dup, mn, mx)
	}
}

func TestMinMaxDupDefaultsHonorPacketDuplicationClamp(t *testing.T) {
	// Raw 99 clamps to 10; unset MIN/MAX should follow the clamped value.
	dup, mn, mx := finalizeMinMaxDup(t, 99, 0, 0)
	if dup != 10 {
		t.Fatalf("expected PacketDuplicationCount clamped to 10, got %d", dup)
	}
	if mn != 10 || mx != 10 {
		t.Fatalf("expected MIN/MAX to follow clamped dup=10, got min=%d max=%d", mn, mx)
	}
}

func TestMinMaxDupPreservesValidRange(t *testing.T) {
	dup, mn, mx := finalizeMinMaxDup(t, 3, 1, 5)
	if dup != 3 {
		t.Fatalf("expected dup=3, got %d", dup)
	}
	if mn != 1 || mx != 5 {
		t.Fatalf("expected MIN=1 MAX=5 to be preserved, got min=%d max=%d", mn, mx)
	}
}

func TestMinMaxDupClampsOutOfRangeBounds(t *testing.T) {
	// MIN below 1 → 1; MAX above 10 → 10.
	_, mn, mx := finalizeMinMaxDup(t, 3, -4, 50)
	if mn != 1 {
		t.Fatalf("expected MIN clamped to 1, got %d", mn)
	}
	if mx != 10 {
		t.Fatalf("expected MAX clamped to 10, got %d", mx)
	}
}

func TestMinMaxDupInvertedRangeFallsBackToEffectiveDup(t *testing.T) {
	// MIN > MAX after clamp should fall back to MIN=MAX=effective dup.
	dup, mn, mx := finalizeMinMaxDup(t, 3, 7, 2)
	if dup != 3 {
		t.Fatalf("expected effective dup=3, got %d", dup)
	}
	if mn != dup || mx != dup {
		t.Fatalf("inverted MIN>MAX should fall back to MIN=MAX=%d, got min=%d max=%d", dup, mn, mx)
	}
}

func TestMinMaxDupBoundsToTen(t *testing.T) {
	// MIN=MAX=10 is the upper inclusive bound and should be preserved as-is.
	_, mn, mx := finalizeMinMaxDup(t, 3, 10, 10)
	if mn != 10 || mx != 10 {
		t.Fatalf("expected MIN=MAX=10 to be preserved, got min=%d max=%d", mn, mx)
	}
}

func TestMinMaxDupReadsTOMLKeys(t *testing.T) {
	dir := t.TempDir()
	configPath := filepath.Join(dir, "client_config.toml")
	resolversPath := filepath.Join(dir, "client_resolvers.txt")

	if err := os.WriteFile(configPath, []byte(`
PROTOCOL_TYPE = "socks5"
DOMAINS = ["v.domain.com"]
ENCRYPTION_KEY = "secret"
PACKET_DUPLICATION_COUNT = 3
MIN_DUP = 1
MAX_DUP = 5
`), 0o644); err != nil {
		t.Fatalf("WriteFile config failed: %v", err)
	}
	if err := os.WriteFile(resolversPath, []byte("8.8.8.8\n"), 0o644); err != nil {
		t.Fatalf("WriteFile resolvers failed: %v", err)
	}

	cfg, err := LoadClientConfig(configPath)
	if err != nil {
		t.Fatalf("LoadClientConfig returned error: %v", err)
	}
	if cfg.MinDup != 1 {
		t.Fatalf("expected MIN_DUP=1 from TOML, got %d", cfg.MinDup)
	}
	if cfg.MaxDup != 5 {
		t.Fatalf("expected MAX_DUP=5 from TOML, got %d", cfg.MaxDup)
	}
	if cfg.PacketDuplicationCount != 3 {
		t.Fatalf("expected PACKET_DUPLICATION_COUNT=3, got %d", cfg.PacketDuplicationCount)
	}
}

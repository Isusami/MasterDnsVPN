package client

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"
)

// scanResolversTestOptions returns a deterministic ScanOnceOptions that
// accepts the first two of three resolvers and rejects the third on
// upload. The reject case exercises the result-filtering path in
// scanResolvers without touching the network.
func scanResolversTestOptions(t *testing.T) ScanOnceOptions {
	t.Helper()
	conns := []Connection{
		{Key: "a", Domain: "example.com", Resolver: "10.0.0.1", ResolverPort: 53, ResolverLabel: "10.0.0.1:53"},
		{Key: "b", Domain: "example.com", Resolver: "10.0.0.2", ResolverPort: 53, ResolverLabel: "10.0.0.2:53"},
		{Key: "c", Domain: "example.com", Resolver: "10.0.0.3", ResolverPort: 53, ResolverLabel: "10.0.0.3:53"},
	}
	transport := fakeUDPTransport(t)
	return ScanOnceOptions{
		Connections: conns,
		Workers:     2,
		ProbeOptionsFor: func(c Connection) ProbeResolverMTUOptions {
			return ProbeResolverMTUOptions{
				MaxUploadPayload: 100,
				NewTransport:     transport,
				UploadProbe: func(ctx context.Context, conn Connection, transport *udpQueryTransport, maxPayload int) (bool, int, int, time.Duration, error) {
					if conn.Resolver == "10.0.0.3" {
						return false, 0, 0, 0, nil
					}
					return true, 120, 160, 5 * time.Millisecond, nil
				},
				DownloadProbe: func(ctx context.Context, conn Connection, transport *udpQueryTransport, uploadMTU int) (bool, int, time.Duration, error) {
					return true, 240, 5 * time.Millisecond, nil
				},
			}
		},
	}
}

func TestScanResolversWritesAcceptedResolversToStdoutAndExitsZero(t *testing.T) {
	var stdout, stderr bytes.Buffer

	code := scanResolvers(context.Background(), scanResolversTestOptions(t), &stdout, &stderr)
	if code != 0 {
		t.Fatalf("expected exit code 0, got=%d (stderr=%q)", code, stderr.String())
	}

	gotLines := strings.Split(strings.TrimRight(stdout.String(), "\n"), "\n")
	wantLines := []string{"10.0.0.1", "10.0.0.2"}
	if len(gotLines) != len(wantLines) {
		t.Fatalf("unexpected stdout line count: got=%d want=%d (raw=%q)", len(gotLines), len(wantLines), stdout.String())
	}
	for i, want := range wantLines {
		if gotLines[i] != want {
			t.Fatalf("line %d: got=%q want=%q (raw=%q)", i, gotLines[i], want, stdout.String())
		}
	}
	if stderr.Len() != 0 {
		t.Fatalf("expected empty stderr on successful scan, got=%q", stderr.String())
	}
}

func TestScanResolversReturnsOneOnNilClient(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := ScanResolvers(context.Background(), nil, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("expected exit code 1 for nil client, got=%d", code)
	}
	if stderr.Len() == 0 {
		t.Fatal("expected stderr to describe the nil-client failure")
	}
}

func TestScanResolversReturnsZeroForEmptyResultsInC2(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := scanResolvers(context.Background(), ScanOnceOptions{}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("C2 contract: empty result must exit 0; got=%d (stderr=%q)", code, stderr.String())
	}
	if stdout.Len() != 0 {
		t.Fatalf("expected empty stdout for empty result, got=%q", stdout.String())
	}
}

package client

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"masterdnsvpn-go/internal/config"
)

// scanResolversTestOptions returns a deterministic ScanOnceOptions
// fixture that accepts the first two of three resolvers and rejects
// the third on upload. The reject case exercises the result-filtering
// path in scanResolvers without touching the network.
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

// rejectAllOptions returns a ScanOnceOptions whose probes always
// reject so the renderer produces zero output lines (exercises the
// exit-code-2 path).
func rejectAllOptions(t *testing.T) ScanOnceOptions {
	t.Helper()
	conns := []Connection{
		{Key: "a", Domain: "example.com", Resolver: "10.0.0.1", ResolverPort: 53, ResolverLabel: "10.0.0.1:53"},
		{Key: "b", Domain: "example.com", Resolver: "10.0.0.2", ResolverPort: 53, ResolverLabel: "10.0.0.2:53"},
	}
	transport := fakeUDPTransport(t)
	return ScanOnceOptions{
		Connections: conns,
		Workers:     1,
		ProbeOptionsFor: func(c Connection) ProbeResolverMTUOptions {
			return ProbeResolverMTUOptions{
				MaxUploadPayload: 100,
				NewTransport:     transport,
				UploadProbe: func(ctx context.Context, conn Connection, transport *udpQueryTransport, maxPayload int) (bool, int, int, time.Duration, error) {
					return false, 0, 0, 0, nil
				},
				DownloadProbe: func(ctx context.Context, conn Connection, transport *udpQueryTransport, uploadMTU int) (bool, int, time.Duration, error) {
					return true, 0, 0, nil
				},
			}
		},
	}
}

// failingWriter is an io.Writer that always returns the supplied error
// on Write, used to exercise the I/O-failure path in scanResolvers.
type failingWriter struct{ err error }

func (w failingWriter) Write([]byte) (int, error) { return 0, w.err }

func TestScanResolversWritesAcceptedResolversToStdoutAndExitsZero(t *testing.T) {
	var stdout, stderr bytes.Buffer

	code := scanResolvers(context.Background(), scanResolversTestOptions(t), nil, &stdout, &stderr)
	if code != scanExitOK {
		t.Fatalf("expected exit code %d, got=%d (stderr=%q)", scanExitOK, code, stderr.String())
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
	if code != scanExitFailure {
		t.Fatalf("expected exit code %d for nil client, got=%d", scanExitFailure, code)
	}
	if !strings.Contains(stderr.String(), "client must be initialized") {
		t.Fatalf("expected stderr to describe the nil-client failure, got=%q", stderr.String())
	}
}

func TestScanResolversReturnsTwoOnEmptyResults(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := scanResolvers(context.Background(), ScanOnceOptions{}, nil, &stdout, &stderr)
	if code != scanExitNoSurvivors {
		t.Fatalf("expected exit code %d for empty results, got=%d (stderr=%q)", scanExitNoSurvivors, code, stderr.String())
	}
	if stdout.Len() != 0 {
		t.Fatalf("expected empty stdout for empty result, got=%q", stdout.String())
	}
	if !strings.Contains(stderr.String(), "no resolvers survived") {
		t.Fatalf("expected stderr warning on empty results, got=%q", stderr.String())
	}
}

func TestScanResolversReturnsTwoWhenAllResolversAreRejected(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := scanResolvers(context.Background(), rejectAllOptions(t), nil, &stdout, &stderr)
	if code != scanExitNoSurvivors {
		t.Fatalf("expected exit code %d when nothing survives, got=%d (stderr=%q)", scanExitNoSurvivors, code, stderr.String())
	}
	if stdout.Len() != 0 {
		t.Fatalf("expected empty stdout when nothing survives, got=%q", stdout.String())
	}
	if !strings.Contains(stderr.String(), "no resolvers survived") {
		t.Fatalf("expected stderr warning when nothing survives, got=%q", stderr.String())
	}
}

func TestScanResolversReturnsOneOnWriteFailure(t *testing.T) {
	var stderr bytes.Buffer
	wantErr := errors.New("disk full")
	code := scanResolvers(context.Background(), scanResolversTestOptions(t), nil, failingWriter{err: wantErr}, &stderr)
	if code != scanExitFailure {
		t.Fatalf("expected exit code %d on write failure, got=%d (stderr=%q)", scanExitFailure, code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "write failure") {
		t.Fatalf("expected stderr to describe the write failure, got=%q", stderr.String())
	}
	if !strings.Contains(stderr.String(), wantErr.Error()) {
		t.Fatalf("expected stderr to mention the underlying error %q, got=%q", wantErr.Error(), stderr.String())
	}
}

func TestScanResolversHonorsConfiguredFormatTemplate(t *testing.T) {
	c := buildTestClientWithResolvers(config.ClientConfig{}, "ignored")
	c.mtuServersFileFormat = "{IP}:{UP_MTU}/{DOWN_MTU} via {DOMAIN}"

	var stdout, stderr bytes.Buffer
	code := scanResolvers(context.Background(), scanResolversTestOptions(t), c.scanLineRenderer(), &stdout, &stderr)
	if code != scanExitOK {
		t.Fatalf("expected exit code %d, got=%d (stderr=%q)", scanExitOK, code, stderr.String())
	}

	got := strings.TrimRight(stdout.String(), "\n")
	wantLines := []string{
		"10.0.0.1:53:120/240 via example.com",
		"10.0.0.2:53:120/240 via example.com",
	}
	want := strings.Join(wantLines, "\n")
	if got != want {
		t.Fatalf("custom format roundtrip mismatch\n got=%q\nwant=%q", got, want)
	}
}

func TestScanResolversFallsBackToIPWhenFormatIsBlank(t *testing.T) {
	c := buildTestClientWithResolvers(config.ClientConfig{}, "ignored")
	c.mtuServersFileFormat = "   "

	var stdout, stderr bytes.Buffer
	code := scanResolvers(context.Background(), scanResolversTestOptions(t), c.scanLineRenderer(), &stdout, &stderr)
	if code != scanExitOK {
		t.Fatalf("expected exit code %d, got=%d (stderr=%q)", scanExitOK, code, stderr.String())
	}

	got := strings.TrimRight(stdout.String(), "\n")
	want := "10.0.0.1\n10.0.0.2"
	if got != want {
		t.Fatalf("blank-format fallback mismatch\n got=%q\nwant=%q", got, want)
	}
}

package client

import (
	"context"
	"net"
	"reflect"
	"testing"
	"time"
)

// fakeUDPTransport returns a *udpQueryTransport that wraps a closed
// loopback packet conn. ProbeResolverMTU never reads from this
// transport in tests because the upload/download probe callables are
// stubbed; the conn just has to be safe to Close on the deferred path.
func fakeUDPTransport(t *testing.T) func(string) (*udpQueryTransport, error) {
	t.Helper()
	return func(string) (*udpQueryTransport, error) {
		conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
		if err != nil {
			return nil, err
		}
		return &udpQueryTransport{conn: conn}, nil
	}
}

func TestProbeResolverMTUReturnsAcceptedResultWhenBothProbesPass(t *testing.T) {
	conn := Connection{
		Key:           "k",
		Domain:        "example.com",
		Resolver:      "127.0.0.1",
		ResolverPort:  5353,
		ResolverLabel: "127.0.0.1:5353",
	}

	opts := ProbeResolverMTUOptions{
		MaxUploadPayload: 200,
		NewTransport:     fakeUDPTransport(t),
		UploadProbe: func(ctx context.Context, c Connection, transport *udpQueryTransport, maxPayload int) (bool, int, int, time.Duration, error) {
			if maxPayload != 200 {
				t.Fatalf("expected MaxUploadPayload to be threaded through, got=%d", maxPayload)
			}
			return true, 180, 240, 30 * time.Millisecond, nil
		},
		DownloadProbe: func(ctx context.Context, c Connection, transport *udpQueryTransport, uploadMTU int) (bool, int, time.Duration, error) {
			if uploadMTU != 180 {
				t.Fatalf("expected DownloadProbe to receive measured upload MTU, got=%d", uploadMTU)
			}
			return true, 360, 50 * time.Millisecond, nil
		},
	}

	got := ProbeResolverMTU(context.Background(), conn, opts)
	if !got.Accepted() {
		t.Fatalf("expected accepted result, got reason=%d", got.Reason)
	}
	want := ProbeResolverMTUResult{
		Conn:          conn,
		Reason:        mtuRejectNone,
		UploadBytes:   180,
		UploadChars:   240,
		DownloadBytes: 360,
		ResolveTime:   averageMTUProbeRTT(30*time.Millisecond, 50*time.Millisecond),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("unexpected result\n got=%+v\nwant=%+v", got, want)
	}
}

func TestProbeResolverMTURejectsOnUploadFailure(t *testing.T) {
	conn := Connection{Key: "k", Domain: "d", ResolverLabel: "r"}
	downloadCalled := false

	opts := ProbeResolverMTUOptions{
		MaxUploadPayload: 100,
		NewTransport:     fakeUDPTransport(t),
		UploadProbe: func(context.Context, Connection, *udpQueryTransport, int) (bool, int, int, time.Duration, error) {
			return false, 42, 60, 0, nil
		},
		DownloadProbe: func(context.Context, Connection, *udpQueryTransport, int) (bool, int, time.Duration, error) {
			downloadCalled = true
			return true, 0, 0, nil
		},
	}

	got := ProbeResolverMTU(context.Background(), conn, opts)
	if got.Reason != mtuRejectUpload {
		t.Fatalf("expected upload rejection, got reason=%d", got.Reason)
	}
	if got.UploadBytes != 42 || got.UploadChars != 60 {
		t.Fatalf("expected partial upload measurements to be preserved, got=%+v", got)
	}
	if downloadCalled {
		t.Fatal("download probe must not run after upload rejection")
	}
}

func TestProbeResolverMTURejectsOnDownloadFailure(t *testing.T) {
	conn := Connection{Key: "k", Domain: "d", ResolverLabel: "r"}

	opts := ProbeResolverMTUOptions{
		MaxUploadPayload: 100,
		NewTransport:     fakeUDPTransport(t),
		UploadProbe: func(context.Context, Connection, *udpQueryTransport, int) (bool, int, int, time.Duration, error) {
			return true, 150, 200, 25 * time.Millisecond, nil
		},
		DownloadProbe: func(context.Context, Connection, *udpQueryTransport, int) (bool, int, time.Duration, error) {
			return false, 11, 0, nil
		},
	}

	got := ProbeResolverMTU(context.Background(), conn, opts)
	if got.Reason != mtuRejectDownload {
		t.Fatalf("expected download rejection, got reason=%d", got.Reason)
	}
	if got.UploadBytes != 150 || got.UploadChars != 200 {
		t.Fatalf("expected upload measurements to be preserved on download failure, got=%+v", got)
	}
	if got.DownloadBytes != 11 {
		t.Fatalf("expected partial download bytes to be preserved, got=%d", got.DownloadBytes)
	}
	if got.ResolveTime != 0 {
		t.Fatalf("expected ResolveTime to remain zero on download failure, got=%s", got.ResolveTime)
	}
}

func TestProbeResolverMTURejectsOnTransportFailure(t *testing.T) {
	conn := Connection{Key: "k", Domain: "d", ResolverLabel: "r"}

	opts := ProbeResolverMTUOptions{
		NewTransport: func(string) (*udpQueryTransport, error) {
			return nil, net.ErrClosed
		},
		UploadProbe: func(context.Context, Connection, *udpQueryTransport, int) (bool, int, int, time.Duration, error) {
			t.Fatal("upload probe must not run when transport fails to open")
			return false, 0, 0, 0, nil
		},
		DownloadProbe: func(context.Context, Connection, *udpQueryTransport, int) (bool, int, time.Duration, error) {
			return false, 0, 0, nil
		},
	}

	got := ProbeResolverMTU(context.Background(), conn, opts)
	if got.Reason != mtuRejectUpload {
		t.Fatalf("expected upload rejection on transport failure, got reason=%d", got.Reason)
	}
}

// scanOnceFixture builds a deterministic fixture used by both
// TestScanOnce_MatchesInlineProbeLoopForFixture and the inline-loop
// reference. Each connection's ProbeOptionsFor returns a stub upload
// and download probe whose return values are derived from the
// connection's ResolverPort, so different inputs produce different
// outputs and we can compare aggregated outputs deterministically.
func scanOnceFixture(t *testing.T) ([]Connection, func(Connection) ProbeResolverMTUOptions) {
	t.Helper()
	conns := []Connection{
		{Key: "a", Domain: "d", Resolver: "10.0.0.1", ResolverPort: 100, ResolverLabel: "10.0.0.1:100"},
		{Key: "b", Domain: "d", Resolver: "10.0.0.2", ResolverPort: 200, ResolverLabel: "10.0.0.2:200"},
		{Key: "c", Domain: "d", Resolver: "10.0.0.3", ResolverPort: 300, ResolverLabel: "10.0.0.3:300"},
		{Key: "d", Domain: "d", Resolver: "10.0.0.4", ResolverPort: 400, ResolverLabel: "10.0.0.4:400"},
		{Key: "e", Domain: "d", Resolver: "10.0.0.5", ResolverPort: 500, ResolverLabel: "10.0.0.5:500"},
	}
	transport := fakeUDPTransport(t)
	probeFor := func(c Connection) ProbeResolverMTUOptions {
		port := c.ResolverPort
		return ProbeResolverMTUOptions{
			MaxUploadPayload: port,
			NewTransport:     transport,
			UploadProbe: func(context.Context, Connection, *udpQueryTransport, int) (bool, int, int, time.Duration, error) {
				if port%200 == 0 {
					return false, port / 2, 0, 0, nil
				}
				return true, port, port + 10, time.Duration(port) * time.Microsecond, nil
			},
			DownloadProbe: func(context.Context, Connection, *udpQueryTransport, int) (bool, int, time.Duration, error) {
				if port%300 == 0 {
					return false, 0, 0, nil
				}
				return true, port * 2, time.Duration(port*2) * time.Microsecond, nil
			},
		}
	}
	return conns, probeFor
}

func TestScanOnceMatchesInlineProbeLoopOnFixture(t *testing.T) {
	conns, probeFor := scanOnceFixture(t)

	inline := make([]ProbeResolverMTUResult, len(conns))
	for i, conn := range conns {
		inline[i] = ProbeResolverMTU(context.Background(), conn, probeFor(conn))
	}

	for _, workers := range []int{1, 2, 4, 8} {
		got := ScanOnce(context.Background(), ScanOnceOptions{
			Connections:     conns,
			Workers:         workers,
			ProbeOptionsFor: probeFor,
		})
		if !reflect.DeepEqual(got, inline) {
			t.Fatalf("ScanOnce(workers=%d) diverged from inline probe loop\n got=%+v\nwant=%+v", workers, got, inline)
		}
	}
}

func TestScanOnceReturnsEmptyForEmptyInput(t *testing.T) {
	got := ScanOnce(context.Background(), ScanOnceOptions{})
	if len(got) != 0 {
		t.Fatalf("expected nil/empty results for empty input, got=%v", got)
	}
}

func TestScanOnceReturnsZeroResultsWhenProbeOptionsForIsNil(t *testing.T) {
	conns := []Connection{{Key: "a", ResolverLabel: "r"}}
	got := ScanOnce(context.Background(), ScanOnceOptions{Connections: conns})
	if len(got) != 1 {
		t.Fatalf("expected one result slot for one input, got=%d", len(got))
	}
	want := ProbeResolverMTUResult{}
	if !reflect.DeepEqual(got[0], want) {
		t.Fatalf("expected zero-value result when ProbeOptionsFor is nil, got=%+v", got[0])
	}
}

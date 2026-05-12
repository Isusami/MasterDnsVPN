// ==============================================================================
// MasterDnsVPN
// Author: MasterkinG32
// Github: https://github.com/masterking32
// Year: 2026
// ==============================================================================
// Package client provides the core logic for the MasterDnsVPN client.
// This file (scancmd.go) implements the -scan-resolvers subcommand,
// which short-circuits the normal client startup to probe the loaded
// resolver catalog once and write the surviving entries to stdout.
// ==============================================================================
package client

import (
	"context"
	"fmt"
	"io"
)

// ScanResolvers is the entry point used by cmd/client when the
// -scan-resolvers flag is set. It builds a ScanOnceOptions from the
// supplied client (which must already have the resolver catalog loaded
// via Bootstrap) and dispatches to the inner scanResolvers helper.
//
// It returns the process exit code: 0 on a successful scan, 1 on a
// setup or write failure. C3 will introduce exit code 2 for the
// empty-result case and wire MTU_SERVERS_FILE_FORMAT into the output
// renderer.
func ScanResolvers(ctx context.Context, c *Client, stdout io.Writer, stderr io.Writer) int {
	if c == nil {
		fmt.Fprintln(stderr, "scan-resolvers: client must be initialized")
		return 1
	}
	return scanResolvers(ctx, c.buildScanOnceOptions(), stdout, stderr)
}

// scanResolvers is the dependency-injected core of ScanResolvers. It
// runs ScanOnce against opts and writes one "{IP}" line per surviving
// resolver to stdout. The split lets tests drive the renderer without
// needing live network probes or a fully-bootstrapped *Client.
func scanResolvers(ctx context.Context, opts ScanOnceOptions, stdout io.Writer, stderr io.Writer) int {
	results := ScanOnce(ctx, opts)
	for _, result := range results {
		if !result.Accepted() {
			continue
		}
		if _, err := fmt.Fprintln(stdout, result.Conn.Resolver); err != nil {
			fmt.Fprintf(stderr, "scan-resolvers: write failure: %v\n", err)
			return 1
		}
	}
	return 0
}

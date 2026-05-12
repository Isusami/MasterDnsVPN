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
	"strings"
)

// Process exit codes returned by the -scan-resolvers subcommand.
// Operators script around these so they are part of the public
// contract; treat changes as breaking.
const (
	scanExitOK              = 0 // wrote at least one surviving resolver
	scanExitFailure         = 1 // setup, config-load, or I/O failure
	scanExitNoSurvivors     = 2 // ScanOnce returned no surviving resolvers
	scanNoSurvivorsWarning  = "scan-resolvers: no resolvers survived the scan"
	scanNilClientErrorLine  = "scan-resolvers: client must be initialized"
	scanWriteFailureFormat  = "scan-resolvers: write failure: %v\n"
)

// scanLineRenderer turns an accepted ProbeResolverMTUResult into the
// text line written to stdout. Returning the empty string causes the
// renderer to skip that result entirely (it does not count toward the
// "wrote at least one resolver" tally that drives the exit code).
type scanLineRenderer func(result ProbeResolverMTUResult) string

// ScanResolvers is the entry point used by cmd/client when the
// -scan-resolvers flag is set. It builds a ScanOnceOptions and a line
// renderer from the supplied client (which must already have the
// resolver catalog loaded via Bootstrap) and dispatches to the inner
// scanResolvers helper.
//
// Returns the process exit code:
//
//	0 — wrote at least one surviving resolver to stdout.
//	1 — setup / config-load / I/O failure (a warning is written to stderr).
//	2 — ScanOnce returned no surviving resolvers (a warning is written to stderr).
//
// The line format honors MTU_SERVERS_FILE_FORMAT (TOML field
// MTUServersFileFormat). When unset, the default is "{IP}", i.e. the
// raw resolver IP.
func ScanResolvers(ctx context.Context, c *Client, stdout io.Writer, stderr io.Writer) int {
	if c == nil {
		fmt.Fprintln(stderr, scanNilClientErrorLine)
		return scanExitFailure
	}
	return scanResolvers(ctx, c.buildScanOnceOptions(), c.scanLineRenderer(), stdout, stderr)
}

// scanLineRenderer returns the renderer used by -scan-resolvers when
// formatting accepted results. When MTUServersFileFormat is unset (or
// trimmed to empty) the renderer falls back to "{IP}", i.e. the raw
// resolver IP, matching the C2 default. Otherwise it reuses
// formatMTULogLine so operators get the same placeholder vocabulary
// (and trimming semantics) they already use for the MTU success log
// file. Per-result MTU measurements are spliced onto the Connection
// copy so placeholders like {UP_MTU} / {DOWN_MTU} resolve to the
// values measured by ProbeResolverMTU rather than the stale catalog
// defaults.
func (c *Client) scanLineRenderer() scanLineRenderer {
	template := strings.TrimSpace(c.mtuServersFileFormat)
	if template == "" {
		return func(result ProbeResolverMTUResult) string {
			return result.Conn.Resolver
		}
	}
	return func(result ProbeResolverMTUResult) string {
		conn := result.Conn
		conn.UploadMTUBytes = result.UploadBytes
		conn.UploadMTUChars = result.UploadChars
		conn.DownloadMTUBytes = result.DownloadBytes
		conn.MTUResolveTime = result.ResolveTime
		return c.formatMTULogLine(template, &conn, "")
	}
}

// scanResolvers is the dependency-injected core of ScanResolvers. It
// runs ScanOnce against opts, renders each accepted result via render,
// writes one non-empty line per result to stdout, and reports an exit
// code per the contract documented on ScanResolvers. The split lets
// tests drive the renderer without needing a fully-bootstrapped
// *Client or live network probes.
func scanResolvers(ctx context.Context, opts ScanOnceOptions, render scanLineRenderer, stdout io.Writer, stderr io.Writer) int {
	if render == nil {
		render = func(result ProbeResolverMTUResult) string {
			return result.Conn.Resolver
		}
	}

	results := ScanOnce(ctx, opts)

	written := 0
	for _, result := range results {
		if !result.Accepted() {
			continue
		}
		line := render(result)
		if line == "" {
			continue
		}
		if _, err := fmt.Fprintln(stdout, line); err != nil {
			fmt.Fprintf(stderr, scanWriteFailureFormat, err)
			return scanExitFailure
		}
		written++
	}

	if written == 0 {
		fmt.Fprintln(stderr, scanNoSurvivorsWarning)
		return scanExitNoSurvivors
	}
	return scanExitOK
}

// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

// Package mcp serves the Stream Manager tools over the Model Context Protocol.
// The tools call internal/operation, the same code as the REST handlers.
package mcp

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// Options holds the settings of the MCP server.
type Options struct {
	// ReadOnly registers only the tools that do not change state.
	ReadOnly bool

	Version     string
	BuildNumber string
	BuildDate   string
}

// registry adds tools to the server and remembers which ones it registered.
type registry struct {
	server *mcpsdk.Server
	opts   Options
	tools  map[string]bool
	now    func() time.Time
}

// NewHandler returns the handler for the /mcp endpoint. It uses stateless
// Streamable HTTP, so it keeps no session and holds no connection open.
func NewHandler(opts Options) http.Handler {
	reg := newRegistry(opts)
	return mcpsdk.NewStreamableHTTPHandler(
		func(*http.Request) *mcpsdk.Server { return reg.server },
		&mcpsdk.StreamableHTTPOptions{Stateless: true},
	)
}

func newRegistry(opts Options) *registry {
	reg := &registry{
		server: mcpsdk.NewServer(
			&mcpsdk.Implementation{Name: "stream-manager", Version: opts.Version},
			&mcpsdk.ServerOptions{Instructions: instructions(opts.ReadOnly)},
		),
		opts:  opts,
		tools: map[string]bool{},
		now:   time.Now,
	}
	reg.addStatusTool()
	return reg
}

// addTool registers a tool. In read-only mode it skips every tool that is not
// marked read-only, so a hidden tool never appears in a list or in a hint.
func addTool[In, Out any](reg *registry, tool *mcpsdk.Tool, call func(context.Context, In) (Out, error)) {
	if reg.opts.ReadOnly && !tool.Annotations.ReadOnlyHint {
		return
	}
	mcpsdk.AddTool(reg.server, tool, func(ctx context.Context, _ *mcpsdk.CallToolRequest, in In) (*mcpsdk.CallToolResult, Out, error) {
		start := time.Now()
		out, err := call(ctx, in)
		var zero Out
		if err != nil {
			result, code := reg.errorResult(tool.Name, err)
			logCall(tool.Name, code, start)
			return result, zero, nil
		}
		logCall(tool.Name, "", start)
		return nil, out, nil
	})
	reg.tools[tool.Name] = true
}

// logCall writes one line for each tool call. It never logs the arguments,
// because a source_uri can hold a token.
func logCall(tool, errorCode string, start time.Time) {
	attrs := []any{"tool", tool, "outcome", "ok", "duration", time.Since(start)}
	if errorCode != "" {
		attrs = []any{"tool", tool, "outcome", "error", "error_code", errorCode, "duration", time.Since(start)}
	}
	slog.Info("mcp tool call", attrs...)
}

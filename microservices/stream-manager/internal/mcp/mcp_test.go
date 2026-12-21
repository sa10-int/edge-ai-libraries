// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/operation"
)

var notDestructive = false

var fixedNow = time.Date(2026, 6, 15, 14, 12, 1, 0, time.FixedZone("test", 3600))

func newTestRegistry(opts Options) *registry {
	reg := newRegistry(operation.Streams{}, opts)
	reg.now = func() time.Time { return fixedNow }
	return reg
}

// connect returns an MCP client that talks to the registry in memory.
func connect(t *testing.T, reg *registry) *mcpsdk.ClientSession {
	t.Helper()
	ctx := context.Background()
	clientTransport, serverTransport := mcpsdk.NewInMemoryTransports()
	serverSession, err := reg.server.Connect(ctx, serverTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = serverSession.Close() })
	client := mcpsdk.NewClient(&mcpsdk.Implementation{Name: "test", Version: "1"}, nil)
	session, err := client.Connect(ctx, clientTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session
}

func toolNames(t *testing.T, session *mcpsdk.ClientSession) []string {
	t.Helper()
	list, err := session.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(list.Tools))
	for _, tool := range list.Tools {
		names = append(names, tool.Name)
	}
	return names
}

func TestStatusTool(t *testing.T) {
	reg := newTestRegistry(Options{Version: "v1.2.3", BuildNumber: "42", BuildDate: "2026-06-01"})
	session := connect(t, reg)

	result, err := session.CallTool(context.Background(), &mcpsdk.CallToolParams{Name: "sm_get_status"})
	if err != nil {
		t.Fatal(err)
	}
	if result.IsError {
		t.Fatalf("unexpected error result: %+v", result.Content)
	}
	body, err := json.Marshal(result.StructuredContent)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"build_date":"2026-06-01","build_number":"42","server_time":"2026-06-15T13:12:01Z","status":"ok","version":"v1.2.3"}`
	assertJSONEqual(t, string(body), want)
}

func TestToolsListAnnotations(t *testing.T) {
	session := connect(t, newTestRegistry(Options{}))
	list, err := session.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(list.Tools) == 0 {
		t.Fatal("no tools registered")
	}
	for _, tool := range list.Tools {
		if !strings.HasPrefix(tool.Name, "sm_") || tool.Description == "" || tool.Annotations == nil {
			t.Errorf("tool %q needs the sm_ prefix, a description and annotations", tool.Name)
		}
	}
}

func TestReadOnlyRegistersOnlyReadOnlyTools(t *testing.T) {
	reg := newTestRegistry(Options{ReadOnly: true})
	called := false
	addTool(reg, &mcpsdk.Tool{Name: "sm_write", Description: "writes", Annotations: &mcpsdk.ToolAnnotations{DestructiveHint: &notDestructive}},
		func(context.Context, struct{}) (struct{}, error) { called = true; return struct{}{}, nil })

	names := toolNames(t, connect(t, reg))
	for _, name := range names {
		if name == "sm_write" {
			t.Fatal("read-only server listed a write tool")
		}
	}
	if reg.tools["sm_write"] {
		t.Fatal("read-only server remembered a write tool")
	}
	_, err := connect(t, reg).CallTool(context.Background(), &mcpsdk.CallToolParams{Name: "sm_write"})
	if err == nil || called {
		t.Fatalf("read-only server ran a write tool: err=%v called=%v", err, called)
	}

	writable := newTestRegistry(Options{})
	addTool(writable, &mcpsdk.Tool{Name: "sm_write", Description: "writes", Annotations: &mcpsdk.ToolAnnotations{DestructiveHint: &notDestructive}},
		func(context.Context, struct{}) (struct{}, error) { return struct{}{}, nil })
	if !writable.tools["sm_write"] {
		t.Fatal("writable server did not register a write tool")
	}
}

func TestInstructions(t *testing.T) {
	for _, readOnly := range []bool{false, true} {
		session := connect(t, newTestRegistry(Options{ReadOnly: readOnly}))
		text := session.InitializeResult().Instructions
		if !strings.Contains(text, "sm_get_status") || !strings.Contains(text, "RFC 3339 UTC") {
			t.Errorf("read-only=%v: instructions miss the basics: %q", readOnly, text)
		}
		for _, write := range []string{"sm_create_stream", "sm_update_stream_buffer", "sm_delete_stream"} {
			if got := strings.Contains(text, write); got == readOnly {
				t.Errorf("read-only=%v: instructions mention %s = %v", readOnly, write, got)
			}
		}
	}
}

func TestErrorResult(t *testing.T) {
	reg := newTestRegistry(Options{})
	notFound := operation.StreamManError{Status: 404, ErrorCode: "stream_not_found", ErrorDetail: "stream not found"}
	tests := []struct {
		name     string
		err      error
		wantCode string
		wantText string
	}{
		{"mapped", notFound, "stream_not_found", "stream not found"},
		{"wrapped", fmt.Errorf("lookup: %w", notFound), "stream_not_found", "stream not found"},
		{"zero status", operation.StreamManError{ErrorCode: "custom", ErrorDetail: "x"}, "internal_error", "internal error"},
		{"unmapped", errors.New("secret rtsp://camera/token=abc failed"), "internal_error", "internal error"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, code := reg.errorResult("sm_get_stream", tt.err)
			if !result.IsError || code != tt.wantCode {
				t.Fatalf("got isError=%v code=%q, want error with code %q", result.IsError, code, tt.wantCode)
			}
			text := result.Content[0].(*mcpsdk.TextContent).Text
			var body toolError
			if err := json.Unmarshal([]byte(text), &body); err != nil {
				t.Fatal(err)
			}
			if body.ErrorCode != tt.wantCode || body.ErrorDetail != tt.wantText || body.Hint == "" {
				t.Fatalf("got %+v, want code %q detail %q and a hint", body, tt.wantCode, tt.wantText)
			}
			if strings.Contains(text, "secret") || strings.Contains(text, "token") {
				t.Fatalf("error text leaked: %s", text)
			}
		})
	}
}

func TestHintNamesOnlyRegisteredTools(t *testing.T) {
	writeTools := []string{"sm_delete_stream", "sm_stop_recording"}
	for _, code := range []string{"not_ntp_synced", "active_dependency", "capacity_exhausted"} {
		readOnly := &registry{tools: map[string]bool{}}
		hint := readOnly.hint("sm_get_stream", code)
		if hint == "" {
			t.Errorf("%s: no hint without write tools", code)
		}
		for _, name := range writeTools {
			if strings.Contains(hint, name) {
				t.Errorf("%s: hint names unregistered tool %s: %q", code, name, hint)
			}
		}
	}

	all := &registry{tools: map[string]bool{"sm_delete_stream": true, "sm_stop_recording": true}}
	for code, name := range map[string]string{"not_ntp_synced": "sm_delete_stream", "active_dependency": "sm_stop_recording", "capacity_exhausted": "sm_delete_stream"} {
		if hint := all.hint("sm_create_stream", code); !strings.Contains(hint, name) {
			t.Errorf("%s: hint should name %s when registered: %q", code, name, hint)
		}
	}
	if hint := all.hint("sm_get_stream", "unknown_code"); hint != "" {
		t.Errorf("unknown code should have no hint, got %q", hint)
	}
}

func assertJSONEqual(t *testing.T, got, want string) {
	t.Helper()
	var g, w any
	if err := json.Unmarshal([]byte(got), &g); err != nil {
		t.Fatalf("got is not JSON: %v: %s", err, got)
	}
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatal(err)
	}
	gb, _ := json.Marshal(g)
	wb, _ := json.Marshal(w)
	if string(gb) != string(wb) {
		t.Fatalf("got  %s\nwant %s", gb, wb)
	}
}

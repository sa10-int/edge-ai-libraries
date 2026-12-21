// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package api_test

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/api"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/mcp"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/operation"
)

func newMCPRouter(readOnly bool) *gin.Engine {
	gin.SetMode(gin.TestMode)
	router := api.NewRouter(nil, nil, nil, "v0.0.1-test", "NA", "NA")
	api.MountMCP(router, mcp.NewHandler(operation.Streams{}, mcp.Options{ReadOnly: readOnly, Version: "v0.0.1-test", BuildNumber: "NA", BuildDate: "NA"}))
	return router
}

func postMCP(t *testing.T, handler http.Handler, req *http.Request) (int, map[string]any) {
	t.Helper()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec.Code, decodeMCPReply(t, rec.Body)
}

// decodeMCPReply reads a JSON reply or the data line of an event stream reply.
func decodeMCPReply(t *testing.T, body io.Reader) map[string]any {
	t.Helper()
	data, err := io.ReadAll(body)
	if err != nil {
		t.Fatal(err)
	}
	text := strings.TrimSpace(string(data))
	if !strings.HasPrefix(text, "{") {
		scanner := bufio.NewScanner(strings.NewReader(text))
		for scanner.Scan() {
			if line, ok := strings.CutPrefix(scanner.Text(), "data: "); ok {
				text = line
				break
			}
		}
	}
	var reply map[string]any
	if err := json.Unmarshal([]byte(text), &reply); err != nil {
		return nil
	}
	return reply
}

func mcpRequest(t *testing.T, method, rpc string) *http.Request {
	t.Helper()
	req := httptest.NewRequestWithContext(context.Background(), method, "/mcp", strings.NewReader(rpc))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	return req
}

const (
	initializeRPC = `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}`
	listToolsRPC  = `{"jsonrpc":"2.0","id":2,"method":"tools/list"}`
	callStatusRPC = `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"sm_get_status","arguments":{}}}`
)

func TestMCPStatelessCalls(t *testing.T) {
	router := newMCPRouter(false)

	code, reply := postMCP(t, router, mcpRequest(t, http.MethodPost, initializeRPC))
	if code != http.StatusOK || reply["result"] == nil {
		t.Fatalf("initialize: got %d %v", code, reply)
	}
	// A stateless server needs no session header on the next call.
	code, reply = postMCP(t, router, mcpRequest(t, http.MethodPost, listToolsRPC))
	if code != http.StatusOK || !strings.Contains(toJSON(t, reply), "sm_get_status") {
		t.Fatalf("tools/list: got %d %v", code, reply)
	}
	code, reply = postMCP(t, router, mcpRequest(t, http.MethodPost, callStatusRPC))
	if code != http.StatusOK || !strings.Contains(toJSON(t, reply), `\"status\":\"ok\"`) {
		t.Fatalf("tools/call: got %d %v", code, reply)
	}
}

func TestMCPDoesNotHoldStreamsOpen(t *testing.T) {
	rec := httptest.NewRecorder()
	newMCPRouter(false).ServeHTTP(rec, mcpRequest(t, http.MethodGet, ""))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET /mcp: got %d, want 405", rec.Code)
	}
}

func TestMCPNotMountedReturnsNotFound(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := api.NewRouter(nil, nil, nil, "v0.0.1-test", "NA", "NA")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, mcpRequest(t, http.MethodPost, initializeRPC))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("POST /mcp without MCP: got %d, want 404", rec.Code)
	}
}

func TestMCPRejectsForeignHostOnLoopback(t *testing.T) {
	server := httptest.NewServer(newMCPRouter(false)) // listens on 127.0.0.1
	defer server.Close()

	post := func(host string) int {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, server.URL+"/mcp", strings.NewReader(initializeRPC))
		if err != nil {
			t.Fatal(err)
		}
		req.Host = host
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode
	}
	if got := post("evil.example"); got != http.StatusForbidden {
		t.Fatalf("foreign Host on a loopback address: got %d, want 403", got)
	}
	if got := post("localhost:8080"); got != http.StatusOK {
		t.Fatalf("localhost Host on a loopback address: got %d, want 200", got)
	}
}

func TestMCPAcceptsForeignHostOnOtherAddress(t *testing.T) {
	req := mcpRequest(t, http.MethodPost, initializeRPC)
	req.Host = "stream-manager.example:8080"
	req = req.WithContext(context.WithValue(req.Context(), http.LocalAddrContextKey, net.Addr(&net.TCPAddr{IP: net.IPv4(10, 0, 0, 5), Port: 8080})))
	code, reply := postMCP(t, newMCPRouter(false), req)
	if code != http.StatusOK || reply["result"] == nil {
		t.Fatalf("foreign Host on a non-loopback address: got %d %v", code, reply)
	}
}

func toJSON(t *testing.T, v any) string {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

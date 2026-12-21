// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/model"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/operation"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/stream"
)

const testStreamID = "str-abc123"

var testCreated = time.Date(2026, 6, 15, 14, 0, 0, 0, time.UTC)

// fakeBuffers is an in-memory stream.Bufferer. It records the arguments of
// the last call and returns err when it is set.
type fakeBuffers struct {
	stream.Bufferer
	err          error
	sourceURI    string
	sensorID     string
	bufferLength time.Duration
	resizedTo    int
	removed      string
}

func (f *fakeBuffers) streamBuffer(id string) model.StreamBuffer {
	sb := model.StreamBuffer{
		StreamID: id, SensorID: "cam-1", State: "buffering", SyncConfidence: model.SyncNTPSynced,
		CreationTS: testCreated,
	}
	sb.BufferStat.Capacity = 30
	sb.FrameStat.Framerate = 25
	return sb
}

func (f *fakeBuffers) CreateBuffer(_ context.Context, sourceURI, sensorID string, length time.Duration) (string, error) {
	f.sourceURI, f.sensorID, f.bufferLength = sourceURI, sensorID, length
	return testStreamID, f.err
}

func (f *fakeBuffers) GetStream(_ context.Context, id string) (model.StreamBuffer, error) {
	if f.err != nil {
		return model.StreamBuffer{}, f.err
	}
	return f.streamBuffer(id), nil
}

func (f *fakeBuffers) ListStreams(context.Context) ([]model.StreamBuffer, error) {
	if f.err != nil {
		return nil, f.err
	}
	return []model.StreamBuffer{f.streamBuffer(testStreamID)}, nil
}

func (f *fakeBuffers) ResizeBuffer(_ context.Context, id string, length int) (model.StreamBuffer, error) {
	f.resizedTo = length
	if f.err != nil {
		return model.StreamBuffer{}, f.err
	}
	return f.streamBuffer(id), nil
}

func (f *fakeBuffers) RemoveBuffer(_ context.Context, id string) error {
	f.removed = id
	return f.err
}

func newStreamSession(t *testing.T, buffers *fakeBuffers, readOnly bool) (*registry, *mcpsdk.ClientSession) {
	t.Helper()
	reg := newRegistry(operation.Streams{Buffers: buffers}, Options{ReadOnly: readOnly})
	return reg, connect(t, reg)
}

func call(t *testing.T, session *mcpsdk.ClientSession, tool string, args map[string]any) *mcpsdk.CallToolResult {
	t.Helper()
	result, err := session.CallTool(context.Background(), &mcpsdk.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Fatalf("%s: %v", tool, err)
	}
	return result
}

func resultJSON(t *testing.T, result *mcpsdk.CallToolResult) string {
	t.Helper()
	if result.IsError {
		t.Fatalf("unexpected error result: %s", errorText(result))
	}
	data, err := json.Marshal(result.StructuredContent)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func errorText(result *mcpsdk.CallToolResult) string {
	var parts []string
	for _, content := range result.Content {
		if text, ok := content.(*mcpsdk.TextContent); ok {
			parts = append(parts, text.Text)
		}
	}
	return strings.Join(parts, "")
}

func toolErrorOf(t *testing.T, result *mcpsdk.CallToolResult) toolError {
	t.Helper()
	if !result.IsError {
		t.Fatalf("expected an error result, got %v", result.StructuredContent)
	}
	var body toolError
	if err := json.Unmarshal([]byte(errorText(result)), &body); err != nil {
		t.Fatalf("error text is not JSON: %v: %s", err, errorText(result))
	}
	return body
}

const streamJSON = `{"stream_id":"str-abc123","sensor_id":"cam-1","state":"buffering","sync_confidence":"ntp_synced",
"buffer":{"capacity":30,"held_bytes":0,"oldest_ts":null,"newest_ts":null},"stats":{"framerate":25,"dropped_frames":0},
"creation_ts":"2026-06-15T14:00:00Z"}`

func TestStreamToolsReturnRESTResults(t *testing.T) {
	buffers := &fakeBuffers{}
	_, session := newStreamSession(t, buffers, false)

	assertJSONEqual(t, resultJSON(t, call(t, session, "sm_get_stream", map[string]any{"stream_id": testStreamID})), streamJSON)
	assertJSONEqual(t, resultJSON(t, call(t, session, "sm_list_streams", nil)), `{"items":[`+streamJSON+`],"next_cursor":null}`)
	assertJSONEqual(t, resultJSON(t, call(t, session, "sm_create_stream",
		map[string]any{"sensor_id": "cam-1", "source_uri": "rtsp://camera.local/live"})), streamJSON)
	assertJSONEqual(t, resultJSON(t, call(t, session, "sm_update_stream_buffer",
		map[string]any{"stream_id": testStreamID, "buffer_length": 60})), streamJSON)
	assertJSONEqual(t, resultJSON(t, call(t, session, "sm_delete_stream", map[string]any{"stream_id": testStreamID})),
		`{"resource":"stream","id":"str-abc123","deleted":true}`)
}

func TestStreamToolsPassArguments(t *testing.T) {
	buffers := &fakeBuffers{}
	_, session := newStreamSession(t, buffers, false)

	call(t, session, "sm_create_stream", map[string]any{"sensor_id": "cam-1", "source_uri": "rtsp://camera.local/live"})
	if buffers.sensorID != "cam-1" || buffers.sourceURI != "rtsp://camera.local/live" || buffers.bufferLength != 0 {
		t.Fatalf("create without buffer_length: got %q %q %v", buffers.sensorID, buffers.sourceURI, buffers.bufferLength)
	}
	call(t, session, "sm_create_stream", map[string]any{"sensor_id": "cam-1", "source_uri": "rtsp://camera.local/live", "buffer_length": 45})
	if buffers.bufferLength != 45*time.Second {
		t.Fatalf("create with buffer_length 45: got %v", buffers.bufferLength)
	}
	call(t, session, "sm_update_stream_buffer", map[string]any{"stream_id": testStreamID, "buffer_length": 90})
	if buffers.resizedTo != 90 {
		t.Fatalf("update buffer: got %d, want 90", buffers.resizedTo)
	}
	call(t, session, "sm_delete_stream", map[string]any{"stream_id": testStreamID})
	if buffers.removed != testStreamID {
		t.Fatalf("delete: got %q", buffers.removed)
	}
}

func TestStreamToolErrors(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		tool     string
		args     map[string]any
		wantCode string
		wantHint string
		noHint   string
	}{
		{"unknown stream", stream.ErrStreamNotFound, "sm_get_stream", map[string]any{"stream_id": testStreamID}, "stream_not_found", "sm_list_streams", ""},
		{"malformed stream id", nil, "sm_get_stream", map[string]any{"stream_id": "../etc/passwd"}, "stream_not_found", "sm_list_streams", ""},
		{"duplicate source", stream.ErrStreamExists, "sm_create_stream", map[string]any{"sensor_id": "cam-1", "source_uri": "rtsp://camera.local/live"}, "stream_exists", "sm_list_streams", ""},
		{"unsupported source", stream.ErrUnsupportedSource, "sm_create_stream", map[string]any{"sensor_id": "cam-1", "source_uri": "rtsp://camera.local/live"}, "unsupported_media", "rtsp://", ""},
		{"bad sensor id", nil, "sm_create_stream", map[string]any{"sensor_id": "bad id!", "source_uri": "rtsp://camera.local/live"}, "invalid_request", "Correct the arguments", ""},
		{"credentials in source", nil, "sm_create_stream", map[string]any{"sensor_id": "cam-1", "source_uri": "rtsp://user:pass@camera.local/live"}, "invalid_request", "Correct the arguments", ""},
		{"buffer out of range", nil, "sm_update_stream_buffer", map[string]any{"stream_id": testStreamID, "buffer_length": 1}, "invalid_request", "Correct the arguments", ""},
		{"stream in use", stream.ErrActiveReaders, "sm_delete_stream", map[string]any{"stream_id": testStreamID}, "active_dependency", "End it", "sm_stop_recording"},
		{"internal failure", context.DeadlineExceeded, "sm_list_streams", nil, "internal_error", "Try again later", "DeadlineExceeded"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, session := newStreamSession(t, &fakeBuffers{err: tt.err}, false)
			result := call(t, session, tt.tool, tt.args)
			body := toolErrorOf(t, result)
			if body.ErrorCode != tt.wantCode || !strings.Contains(body.Hint, tt.wantHint) {
				t.Fatalf("got %+v, want code %q and a hint with %q", body, tt.wantCode, tt.wantHint)
			}
			if tt.noHint != "" && strings.Contains(errorText(result), tt.noHint) {
				t.Fatalf("result must not contain %q: %s", tt.noHint, errorText(result))
			}
			if strings.Contains(errorText(result), "pass") {
				t.Fatalf("result leaked the credentials: %s", errorText(result))
			}
		})
	}
}

func TestStreamToolsInReadOnlyMode(t *testing.T) {
	reg, session := newStreamSession(t, &fakeBuffers{}, true)
	got := toolNames(t, session)
	slices.Sort(got)
	if want := []string{"sm_get_status", "sm_get_stream", "sm_list_streams"}; !slices.Equal(got, want) {
		t.Fatalf("read-only tools: got %v, want %v", got, want)
	}
	for _, hidden := range []string{"sm_create_stream", "sm_update_stream_buffer", "sm_delete_stream"} {
		if reg.tools[hidden] {
			t.Errorf("read-only server registered %s", hidden)
		}
		if _, err := session.CallTool(context.Background(), &mcpsdk.CallToolParams{Name: hidden}); err == nil {
			t.Errorf("read-only server ran %s", hidden)
		}
	}
	body := toolErrorOf(t, call(t, session, "sm_get_stream", map[string]any{"stream_id": "../x"}))
	if strings.Contains(body.Hint, "sm_delete_stream") || strings.Contains(body.Hint, "sm_create_stream") {
		t.Fatalf("read-only hint names a hidden tool: %q", body.Hint)
	}
}

func TestStreamToolAnnotations(t *testing.T) {
	_, session := newStreamSession(t, &fakeBuffers{}, false)
	list, err := session.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	type want struct {
		readOnly    bool
		destructive *bool // nil means the tool is read-only and has no destructive hint
	}
	yes, no := true, false
	wants := map[string]want{
		"sm_get_status": {true, nil}, "sm_list_streams": {true, nil}, "sm_get_stream": {true, nil},
		"sm_create_stream": {false, &no}, "sm_update_stream_buffer": {false, &no}, "sm_delete_stream": {false, &yes},
	}
	if len(list.Tools) != len(wants) {
		t.Fatalf("got %d tools, want %d", len(list.Tools), len(wants))
	}
	for _, tool := range list.Tools {
		w, ok := wants[tool.Name]
		if !ok {
			t.Errorf("unexpected tool %s", tool.Name)
			continue
		}
		if tool.Annotations.ReadOnlyHint != w.readOnly {
			t.Errorf("%s: readOnlyHint = %v", tool.Name, tool.Annotations.ReadOnlyHint)
		}
		// MCP treats a missing destructiveHint as true, so write tools must set it.
		if !w.readOnly && (tool.Annotations.DestructiveHint == nil || *tool.Annotations.DestructiveHint != *w.destructive) {
			t.Errorf("%s: destructiveHint = %v, want %v", tool.Name, tool.Annotations.DestructiveHint, *w.destructive)
		}
	}
}

func TestToolCallLogsOneLineWithoutArguments(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	_, session := newStreamSession(t, &fakeBuffers{}, false)
	call(t, session, "sm_create_stream", map[string]any{"sensor_id": "cam-1", "source_uri": "rtsp://camera.local/live?token=SECRET"})
	call(t, session, "sm_get_stream", map[string]any{"stream_id": "../x"})

	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d log lines, want 2:\n%s", len(lines), logs.String())
	}
	for _, want := range []string{`tool=sm_create_stream outcome=ok`, `tool=sm_get_stream outcome=error error_code=stream_not_found`} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("log misses %q:\n%s", want, logs.String())
		}
	}
	if strings.Contains(logs.String(), "SECRET") || strings.Contains(logs.String(), "camera.local") {
		t.Fatalf("log holds tool arguments:\n%s", logs.String())
	}
}

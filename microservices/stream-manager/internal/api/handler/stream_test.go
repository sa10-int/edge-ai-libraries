// SPDX-FileCopyrightText: (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package handler

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/model"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/operation"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/stream"
)

type streamBufferStub struct {
	info    model.StreamBuffer
	streams []model.StreamBuffer
	err     error

	gotSensorID     string
	gotSourceURI    string
	gotBufferLength time.Duration
	gotStreamID     string
	gotResizeLength int
}

func (s *streamBufferStub) CreateBuffer(_ context.Context, sourceURI, sensorID string, bufferLength time.Duration) (string, error) {
	s.gotSourceURI, s.gotSensorID, s.gotBufferLength = sourceURI, sensorID, bufferLength
	return s.info.StreamID, s.err
}

func (*streamBufferStub) GetBuffer(context.Context, string, time.Time, time.Time) ([]model.BufferSlice, error) {
	return nil, nil
}

func (*streamBufferStub) AcquireBuffer(context.Context, string, time.Time, time.Time) (*stream.BufferLease, error) {
	return nil, nil
}

func (s *streamBufferStub) ResizeBuffer(_ context.Context, streamID string, seconds int) (model.StreamBuffer, error) {
	s.gotStreamID, s.gotResizeLength = streamID, seconds
	return s.info, s.err
}

func (s *streamBufferStub) RemoveBuffer(_ context.Context, streamID string) error {
	s.gotStreamID = streamID
	return s.err
}

func (s *streamBufferStub) GetStream(_ context.Context, streamID string) (model.StreamBuffer, error) {
	s.gotStreamID = streamID
	return s.info, nil
}

func (s *streamBufferStub) ListStreams(context.Context) ([]model.StreamBuffer, error) {
	return s.streams, s.err
}

func sampleStream(id string) model.StreamBuffer {
	sb := model.StreamBuffer{
		StreamID:       id,
		SensorID:       "camera",
		SourceURI:      "rtsp://host/live?token=secret",
		State:          "running",
		SyncConfidence: model.SyncNTPSynced,
		CreationTS:     time.Date(2026, 6, 15, 19, 42, 0, 0, time.FixedZone("IST", 19800)),
	}
	sb.BufferStat.Capacity = 30
	sb.BufferStat.HeldBytes = 4096
	sb.BufferStat.OldestTS = time.Date(2026, 6, 15, 19, 42, 5, 500_000_000, time.FixedZone("IST", 19800))
	sb.FrameStat.Framerate = 25
	sb.FrameStat.DroppedFrames = 3
	return sb
}

func sampleStreamJSON(id string) string {
	return `{"stream_id":"` + id + `","sensor_id":"camera","state":"running","sync_confidence":"ntp_synced",` +
		`"buffer":{"capacity":30,"held_bytes":4096,"oldest_ts":"2026-06-15T14:12:05.5Z","newest_ts":null},` +
		`"stats":{"framerate":25,"dropped_frames":3},"creation_ts":"2026-06-15T14:12:00Z"}`
}

func errorJSON(status int, code, detail string) string {
	return fmt.Sprintf(`{"status":%d,"error_code":%q,"error_detail":%q}`, status, code, detail)
}

func serveStreams(stub *streamBufferStub, method, target, body string) *httptest.ResponseRecorder {
	gin.SetMode(gin.TestMode)
	streams := StreamHandler{Streams: operation.Streams{Buffers: stub}}
	router := gin.New()
	router.POST("/v1/streams", streams.Create)
	router.GET("/v1/streams", streams.List)
	router.GET("/v1/streams/:stream-id", streams.Get)
	router.DELETE("/v1/streams/:stream-id", streams.Delete)
	router.PUT("/v1/streams/:stream-id/buffer", streams.UpdateBuffer)
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, httptest.NewRequest(method, target, strings.NewReader(body)))
	return recorder
}

func assertResponse(t *testing.T, recorder *httptest.ResponseRecorder, wantStatus int, wantBody string) {
	t.Helper()
	if recorder.Code != wantStatus {
		t.Fatalf("got status %d, want %d: %s", recorder.Code, wantStatus, recorder.Body)
	}
	if got := recorder.Body.String(); got != wantBody {
		t.Fatalf("got body\n%s\nwant\n%s", got, wantBody)
	}
}

func TestCreateStream(t *testing.T) {
	for _, tc := range []struct {
		name             string
		body             string
		err              error
		wantStatus       int
		wantBody         string
		wantBufferLength time.Duration
	}{
		{
			name:       "default buffer length",
			body:       `{"sensor_id":"camera","source_uri":"rtsp://host/live"}`,
			wantStatus: http.StatusCreated,
			wantBody:   sampleStreamJSON("stream-1"),
		},
		{
			name:             "explicit buffer length",
			body:             `{"sensor_id":"camera","source_uri":"rtsp://host/live","buffer_length":60}`,
			wantStatus:       http.StatusCreated,
			wantBody:         sampleStreamJSON("stream-1"),
			wantBufferLength: 60 * time.Second,
		},
		{
			name:       "malformed body",
			body:       `{"sensor_id":`,
			wantStatus: http.StatusBadRequest,
			wantBody:   errorJSON(400, "invalid_request", "request body is not valid JSON"),
		},
		{
			name:       "missing sensor id",
			body:       `{"source_uri":"rtsp://host/live"}`,
			wantStatus: http.StatusBadRequest,
			wantBody:   errorJSON(400, "invalid_request", "sensor_id is required"),
		},
		{
			name:       "credentials in source uri",
			body:       `{"sensor_id":"camera","source_uri":"rtsp://user:pass@host/live"}`,
			wantStatus: http.StatusBadRequest,
			wantBody:   errorJSON(400, "invalid_request", "source_uri must not contain credentials"),
		},
		{
			name:       "buffer length out of range",
			body:       `{"sensor_id":"camera","source_uri":"rtsp://host/live","buffer_length":4}`,
			wantStatus: http.StatusBadRequest,
			wantBody:   errorJSON(400, "invalid_request", "buffer_length must be between 5 and 300 seconds"),
		},
		{
			name:       "stream exists",
			body:       `{"sensor_id":"camera","source_uri":"rtsp://host/live"}`,
			err:        fmt.Errorf("%w: camera", stream.ErrStreamExists),
			wantStatus: http.StatusConflict,
			wantBody:   errorJSON(409, "stream_exists", fmt.Errorf("%w: camera", stream.ErrStreamExists).Error()),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &streamBufferStub{info: sampleStream("stream-1"), err: tc.err}
			recorder := serveStreams(stub, http.MethodPost, "/v1/streams", tc.body)
			assertResponse(t, recorder, tc.wantStatus, tc.wantBody)
			if tc.wantStatus != http.StatusCreated {
				return
			}
			if got := recorder.Header().Get("Location"); got != "/v1/streams/stream-1" {
				t.Fatalf("got Location %q", got)
			}
			if stub.gotSensorID != "camera" || stub.gotSourceURI != "rtsp://host/live" || stub.gotBufferLength != tc.wantBufferLength {
				t.Fatalf("got CreateBuffer(%q, %q, %v)", stub.gotSourceURI, stub.gotSensorID, stub.gotBufferLength)
			}
		})
	}
}

func TestListStreams(t *testing.T) {
	t.Run("streams", func(t *testing.T) {
		stub := &streamBufferStub{streams: []model.StreamBuffer{sampleStream("stream-1"), sampleStream("stream-2")}}
		assertResponse(t, serveStreams(stub, http.MethodGet, "/v1/streams", ""), http.StatusOK,
			`{"items":[`+sampleStreamJSON("stream-1")+`,`+sampleStreamJSON("stream-2")+`],"next_cursor":null}`)
	})
	t.Run("no streams", func(t *testing.T) {
		assertResponse(t, serveStreams(&streamBufferStub{}, http.MethodGet, "/v1/streams", ""), http.StatusOK,
			`{"items":[],"next_cursor":null}`)
	})
	t.Run("failure", func(t *testing.T) {
		stub := &streamBufferStub{err: errors.New("database is closed")}
		assertResponse(t, serveStreams(stub, http.MethodGet, "/v1/streams", ""), http.StatusInternalServerError,
			errorJSON(500, "internal_error", "internal error"))
	})
}

func TestGetStream(t *testing.T) {
	stub := &streamBufferStub{info: sampleStream("stream-1")}
	assertResponse(t, serveStreams(stub, http.MethodGet, "/v1/streams/stream-1", ""), http.StatusOK, sampleStreamJSON("stream-1"))
	if stub.gotStreamID != "stream-1" {
		t.Fatalf("got stream id %q", stub.gotStreamID)
	}
}

func TestDeleteStream(t *testing.T) {
	stub := &streamBufferStub{}
	assertResponse(t, serveStreams(stub, http.MethodDelete, "/v1/streams/stream-1", ""), http.StatusOK,
		`{"resource":"stream","id":"stream-1","deleted":true}`)
	if stub.gotStreamID != "stream-1" {
		t.Fatalf("got stream id %q", stub.gotStreamID)
	}
}

func TestStreamErrorMapping(t *testing.T) {
	for _, tc := range []struct {
		err      error
		wantBody string
	}{
		{stream.ErrStreamNotFound, errorJSON(404, "stream_not_found", "stream not found")},
		{fmt.Errorf("%w: camera", stream.ErrStreamExists), errorJSON(409, "stream_exists", fmt.Errorf("%w: camera", stream.ErrStreamExists).Error())},
		{stream.ErrNotNTPSynced, errorJSON(422, "not_ntp_synced", stream.ErrNotNTPSynced.Error())},
		{stream.ErrActiveReaders, errorJSON(409, "active_dependency", "active readers still need this buffer")},
		{fmt.Errorf("probe: %w", stream.ErrUnsupportedSource), errorJSON(415, "unsupported_media", stream.ErrUnsupportedSource.Error())},
		{stream.ErrInvalidRequest, errorJSON(400, "invalid_request", "invalid buffer request")},
		{fmt.Errorf("write: %w", syscall.ENOSPC), errorJSON(429, "capacity_exhausted", "not enough buffer storage")},
		{syscall.EDQUOT, errorJSON(429, "capacity_exhausted", "not enough buffer storage")},
		{errors.New("unexpected"), errorJSON(500, "internal_error", "internal error")},
	} {
		t.Run(tc.err.Error(), func(t *testing.T) {
			recorder := serveStreams(&streamBufferStub{err: tc.err}, http.MethodDelete, "/v1/streams/stream-1", "")
			if recorder.Body.String() != tc.wantBody {
				t.Fatalf("got body %s, want %s", recorder.Body, tc.wantBody)
			}
			if errorCode(t, recorder) == "" {
				t.Fatal("missing error code")
			}
		})
	}
}

func TestUpdateStreamBuffer(t *testing.T) {
	for _, tc := range []struct {
		name       string
		body       string
		err        error
		wantStatus int
		wantBody   string
	}{
		{"resize", `{"buffer_length":60}`, nil, http.StatusOK, sampleStreamJSON("stream-1")},
		{"missing length", `{}`, nil, http.StatusBadRequest, errorJSON(400, "invalid_request", "buffer_length is required")},
		{"length out of range", `{"buffer_length":301}`, nil, http.StatusBadRequest,
			errorJSON(400, "invalid_request", "buffer_length must be between 5 and 300 seconds")},
		{"unknown field", `{"buffer_length":60,"extra":1}`, nil, http.StatusBadRequest,
			errorJSON(400, "invalid_request", `unknown field "extra"`)},
		{"stream not found", `{"buffer_length":60}`, stream.ErrStreamNotFound, http.StatusNotFound,
			errorJSON(404, "stream_not_found", "stream not found")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &streamBufferStub{info: sampleStream("stream-1"), err: tc.err}
			assertResponse(t, serveStreams(stub, http.MethodPut, "/v1/streams/stream-1/buffer", tc.body), tc.wantStatus, tc.wantBody)
			if tc.wantStatus == http.StatusOK && (stub.gotStreamID != "stream-1" || stub.gotResizeLength != 60) {
				t.Fatalf("got ResizeBuffer(%q, %d)", stub.gotStreamID, stub.gotResizeLength)
			}
		})
	}
}

func TestGetFailedStreamNTPReadinessError(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		name       string
		info       model.StreamBuffer
		wantStatus int
		wantCode   string
	}{
		{
			name: "unverified after readiness timeout",
			info: model.StreamBuffer{
				State: "failed", SyncConfidence: model.SyncUnverified, IngestFailure: stream.ErrNotNTPSynced,
			},
			wantStatus: http.StatusUnprocessableEntity,
			wantCode:   "not_ntp_synced",
		},
		{
			name: "best effort after readiness timeout",
			info: model.StreamBuffer{
				State: "failed", SyncConfidence: model.SyncBestEffort, IngestFailure: stream.ErrNotNTPSynced,
			},
			wantStatus: http.StatusUnprocessableEntity,
			wantCode:   "not_ntp_synced",
		},
		{
			name: "unverified after another failure",
			info: model.StreamBuffer{
				State: "failed", SyncConfidence: model.SyncUnverified, IngestFailure: stream.ErrSourceFailed,
			},
			wantStatus: http.StatusOK,
		},
		{
			name: "unverified while connecting",
			info: model.StreamBuffer{
				State: "connecting", SyncConfidence: model.SyncUnverified,
			},
			wantStatus: http.StatusOK,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(recorder)
			c.Params = gin.Params{{Key: "stream-id", Value: "stream-1"}}
			c.Request = httptest.NewRequest(http.MethodGet, "/v1/streams/stream-1", nil)
			StreamHandler{Streams: operation.Streams{Buffers: &streamBufferStub{info: tc.info}}}.Get(c)
			if recorder.Code != tc.wantStatus {
				t.Fatalf("got status %d, want %d: %s", recorder.Code, tc.wantStatus, recorder.Body)
			}
			if tc.wantCode != "" && errorCode(t, recorder) != tc.wantCode {
				t.Fatalf("got response %s, want error code %q", recorder.Body, tc.wantCode)
			}
		})
	}
}

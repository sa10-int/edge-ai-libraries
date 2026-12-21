// SPDX-FileCopyrightText: (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package handler

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/api/common"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/model"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/record"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/storage"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/stream"
)

const (
	readyRecordingID  = "00000000-0000-4000-8000-000000000001"
	failedRecordingID = "00000000-0000-4000-8000-000000000002"
)

var recordingStart = time.Date(2026, 6, 15, 19, 42, 0, 0, time.FixedZone("IST", 19800))

func readyRecording() model.Recording {
	streamID, size := "stream-1", int64(2048)
	end := recordingStart.Add(time.Minute)
	return model.Recording{
		RecordingID: readyRecordingID, SensorID: "camera", StreamID: &streamID,
		StartTS: recordingStart, EndTS: &end,
		State: "ready", SizeBytes: &size, Metadata: map[string]any{"site": "gate-1"},
		CreationTS: recordingStart.Add(2 * time.Second),
	}
}

func failedRecording() model.Recording {
	detail := "recording interrupted by service restart"
	expiry := recordingStart.Add(24 * time.Hour)
	return model.Recording{
		RecordingID: failedRecordingID, SensorID: "camera-2",
		StartTS: recordingStart.Add(time.Hour),
		State:   "failed", CreationTS: recordingStart.Add(time.Hour), ExpiryTS: &expiry, ErrorDetail: &detail,
	}
}

const (
	readyRecordingJSON = `{"recording_id":"` + readyRecordingID + `","sensor_id":"camera","stream_id":"stream-1",` +
		`"start_ts":"2026-06-15T14:12:00Z","end_ts":"2026-06-15T14:13:00Z","state":"ready","size_bytes":2048,` +
		`"metadata":{"site":"gate-1"},"creation_ts":"2026-06-15T14:12:02Z","expiry_ts":null,"error_detail":null}`
	failedRecordingJSON = `{"recording_id":"` + failedRecordingID + `","sensor_id":"camera-2","stream_id":null,` +
		`"start_ts":"2026-06-15T15:12:00Z","end_ts":null,"state":"failed","size_bytes":null,` +
		`"metadata":{},"creation_ts":"2026-06-15T15:12:00Z","expiry_ts":"2026-06-16T14:12:00Z",` +
		`"error_detail":"recording interrupted by service restart"}`
)

// recordRouter serves the record routes from a real record.Service over a
// metadata store seeded with one ready and one failed recording.
func recordRouter(t *testing.T) http.Handler {
	t.Helper()
	gin.SetMode(gin.TestMode)
	dir := filepath.Join(t.TempDir(), "recordings")
	metadata, err := storage.OpenMetadataStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = metadata.Close() })
	media, err := storage.OpenMediaStore(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = media.Close() })
	records, err := record.NewService(&streamBufferStub{err: stream.ErrStreamNotFound}, metadata, media, 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = records.Close() })
	for _, rec := range []model.Recording{readyRecording(), failedRecording()} {
		filename, uri, err := media.PrepareMedia(t.Context(), rec.RecordingID)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filename, []byte("media"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, _, err := media.PutMedia(t.Context(), uri); err != nil {
			t.Fatal(err)
		}
		rec.RecordingPath = uri
		if _, err := metadata.CreateMetadata(t.Context(), rec); err != nil {
			t.Fatal(err)
		}
	}

	h := RecordHandler{Records: records}
	router := gin.New()
	withID := router.Group("/v1/records/:recording-id", common.RequireID("recording-id", "recording_not_found", "recording not found"))
	router.POST("/v1/records/start", h.Start)
	router.POST("/v1/records/stop", h.Stop)
	router.GET("/v1/records", h.List)
	withID.GET("", h.Get)
	withID.DELETE("", h.Delete)
	return router
}

func serve(router http.Handler, method, target, body string) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, httptest.NewRequest(method, target, strings.NewReader(body)))
	return recorder
}

func TestRecordStartValidation(t *testing.T) {
	router := recordRouter(t)
	future := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	for _, tc := range []struct {
		name, body, wantBody string
	}{
		{"missing stream", `{"start_ts":"2026-01-01T00:00:00Z"}`,
			errorJSON(400, "invalid_selector", "stream_id is required")},
		{"unknown field", `{"stream_id":"s","start_ts":"2026-01-01T00:00:00Z","stream_ids":["a"]}`,
			errorJSON(400, "invalid_request", `unknown field "stream_ids"`)},
		{"missing start", `{"stream_id":"s"}`, errorJSON(400, "invalid_request", "start_ts is required")},
		{"bad start", `{"stream_id":"s","start_ts":"2026-01-01T00:00:00+01:00"}`,
			errorJSON(400, "invalid_timestamp", "start_ts must be an RFC 3339 UTC timestamp ending in Z with at most 9 fractional digits")},
		{"future start", `{"stream_id":"s","start_ts":"` + future + `"}`,
			errorJSON(400, "invalid_timestamp", "start_ts must not be in the future")},
		{"zero duration", `{"stream_id":"s","start_ts":"2026-01-01T00:00:00Z","duration":0}`,
			errorJSON(400, "invalid_request", "duration must be greater than 0")},
		{"huge duration", `{"stream_id":"s","start_ts":"2026-01-01T00:00:00Z","duration":1e300}`,
			errorJSON(400, "invalid_request", "invalid recording request or filter")},
		{"pre-event out of range", `{"stream_id":"s","start_ts":"2026-01-01T00:00:00Z","pre_event_duration":301}`,
			errorJSON(400, "invalid_request", "pre_event_duration must be between 0 and 300")},
		{"sub-nanosecond pre-event", `{"stream_id":"s","start_ts":"2026-01-01T00:00:00Z","pre_event_duration":1e-12}`,
			errorJSON(400, "invalid_request", "invalid recording request or filter")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertResponse(t, serve(router, http.MethodPost, "/v1/records/start", tc.body), http.StatusBadRequest, tc.wantBody)
		})
	}
}

func TestRecordStop(t *testing.T) {
	router := recordRouter(t)
	assertResponse(t, serve(router, http.MethodPost, "/v1/records/stop", `{"recording_id":"`+readyRecordingID+`"}`), http.StatusOK, readyRecordingJSON)
	assertResponse(t, serve(router, http.MethodPost, "/v1/records/stop", `{"recording_id":"`+failedRecordingID+`"}`), http.StatusConflict,
		errorJSON(409, "record_not_ready", "recording cannot be changed in its current state"))
	assertResponse(t, serve(router, http.MethodPost, "/v1/records/stop", `{"recording_id":"unknown"}`), http.StatusNotFound,
		errorJSON(404, "recording_not_found", "recording not found"))
	assertResponse(t, serve(router, http.MethodPost, "/v1/records/stop", `{}`), http.StatusBadRequest,
		errorJSON(400, "invalid_request", "recording_id is required"))
}

func TestRecordGetAndDelete(t *testing.T) {
	router := recordRouter(t)
	assertResponse(t, serve(router, http.MethodGet, "/v1/records/"+readyRecordingID, ""), http.StatusOK, readyRecordingJSON)
	assertResponse(t, serve(router, http.MethodGet, "/v1/records/"+failedRecordingID, ""), http.StatusOK, failedRecordingJSON)
	assertResponse(t, serve(router, http.MethodDelete, "/v1/records/"+readyRecordingID, ""), http.StatusOK,
		`{"resource":"recording","id":"`+readyRecordingID+`","deleted":true}`)
	notFound := errorJSON(404, "recording_not_found", "recording not found")
	assertResponse(t, serve(router, http.MethodGet, "/v1/records/"+readyRecordingID, ""), http.StatusNotFound, notFound)
	assertResponse(t, serve(router, http.MethodDelete, "/v1/records/"+readyRecordingID, ""), http.StatusNotFound, notFound)
	assertResponse(t, serve(router, http.MethodGet, "/v1/records/.bad", ""), http.StatusNotFound, notFound)
}

func TestRecordList(t *testing.T) {
	router := recordRouter(t)
	for _, tc := range []struct {
		name, query string
		wantStatus  int
		wantBody    string
	}{
		{"all, newest first", "", http.StatusOK, `{"items":[` + failedRecordingJSON + `,` + readyRecordingJSON + `],"next_cursor":null}`},
		{"state filter", "?state=failed", http.StatusOK, `{"items":[` + failedRecordingJSON + `],"next_cursor":null}`},
		{"metadata filter", "?metadata[site]=gate-1", http.StatusOK, `{"items":[` + readyRecordingJSON + `],"next_cursor":null}`},
		{"sensor and stream filter", "?sensor_id=camera&stream_id=stream-1", http.StatusOK, `{"items":[` + readyRecordingJSON + `],"next_cursor":null}`},
		{"time filter", "?start_ts=2026-06-15T14:00:00Z&end_ts=2026-06-15T14:30:00Z", http.StatusOK, `{"items":[` + readyRecordingJSON + `],"next_cursor":null}`},
		{"no match", "?sensor_id=nobody", http.StatusOK, `{"items":[],"next_cursor":null}`},
		{"timestamp errors only", "?start_ts=bad&end_ts=2026-01-01T00:00:00+01:00", http.StatusBadRequest,
			errorJSON(400, "invalid_timestamp", "start_ts must be an RFC 3339 UTC timestamp ending in Z with at most 9 fractional digits\n"+
				"end_ts must be an RFC 3339 UTC timestamp ending in Z with at most 9 fractional digits")},
		{"mixed errors", "?limit=0&state=bogus&sensor_id=-x&start_ts=bad", http.StatusBadRequest,
			errorJSON(400, "invalid_request", "sensor_id must be 1-128 characters matching ^[A-Za-z0-9][A-Za-z0-9._:-]*$\n"+
				"state must be one of recording, finalizing, ready, failed\n"+
				"limit must be an integer between 1 and 100\n"+
				"start_ts must be an RFC 3339 UTC timestamp ending in Z with at most 9 fractional digits")},
		{"bad cursor", "?cursor=not-a-cursor", http.StatusBadRequest,
			errorJSON(400, "invalid_request", "invalid recording request or filter")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertResponse(t, serve(router, http.MethodGet, "/v1/records"+tc.query, ""), tc.wantStatus, tc.wantBody)
		})
	}

	t.Run("pagination", func(t *testing.T) {
		first := serve(router, http.MethodGet, "/v1/records?limit=1", "")
		var page struct {
			Items      []json.RawMessage `json:"items"`
			NextCursor *string           `json:"next_cursor"`
		}
		if err := json.Unmarshal(first.Body.Bytes(), &page); err != nil || len(page.Items) != 1 ||
			string(page.Items[0]) != failedRecordingJSON || page.NextCursor == nil || *page.NextCursor == "" {
			t.Fatalf("first page %d %s: %v", first.Code, first.Body, err)
		}
		assertResponse(t, serve(router, http.MethodGet, "/v1/records?limit=1&cursor="+url.QueryEscape(*page.NextCursor), ""), http.StatusOK,
			`{"items":[`+readyRecordingJSON+`],"next_cursor":null}`)
	})
}

func TestRecordErrors(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		err      error
		wantBody string
	}{
		{fmt.Errorf("get: %w", storage.ErrNotFound), errorJSON(404, "recording_not_found", "recording not found")},
		{stream.ErrStreamNotFound, errorJSON(404, "stream_not_found", "stream is not attached")},
		{stream.ErrHistoryUnavailable, errorJSON(409, "history_unavailable", "requested history is not available")},
		{stream.ErrSliceExpired, errorJSON(409, "history_unavailable", "requested history is not available")},
		{record.ErrInvalidRequest, errorJSON(400, "invalid_request", "invalid recording request or filter")},
		{storage.ErrInvalidFilter, errorJSON(400, "invalid_request", "invalid recording request or filter")},
		{record.ErrConflict, errorJSON(409, "record_not_ready", "recording cannot be changed in its current state")},
		{record.ErrCapacity, errorJSON(429, "capacity_exhausted", "recording capacity reached")},
		{storage.ErrStorageFull, errorJSON(507, "storage_full", "recording storage quota reached")},
		{record.ErrCleanup, errorJSON(503, "storage_unavailable", "recording cleanup failed; retry later")},
		{errors.New("disk on fire"), errorJSON(500, "internal_error", "internal error")},
	} {
		t.Run(tc.err.Error(), func(t *testing.T) {
			recorder := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(recorder)
			writeRecordError(c, tc.err)
			if recorder.Body.String() != tc.wantBody {
				t.Fatalf("got %d %s, want %s", recorder.Code, recorder.Body, tc.wantBody)
			}
			if errorCode(t, recorder) == "" {
				t.Fatal("missing error code")
			}
		})
	}
}

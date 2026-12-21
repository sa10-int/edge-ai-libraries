// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/api/common"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/model"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/operation"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/retrieve"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/storage"
)

const testRecordingID = "1f0d3c1e-2b9a-4e43-9f0e-6a3c5b1d2e7f"

var retrieveStart = time.Date(2026, 6, 15, 14, 12, 0, 0, time.UTC)

// fakeRetriever serves one file for every request, or fails with err.
type fakeRetriever struct {
	dir      string
	err      error
	openErr  error
	exact    bool
	duration time.Duration
	calls    int
	noExpiry bool

	gotRecordingID string
	gotFormat      string
	gotMatch       string
}

func (f *fakeRetriever) media(kind, name string, start time.Time) (retrieve.Media, error) {
	f.calls++
	if f.err != nil {
		return retrieve.Media{}, f.err
	}
	path := filepath.Join(f.dir, name)
	if err := os.WriteFile(path, []byte(kind+" bytes"), 0o600); err != nil {
		return retrieve.Media{}, err
	}
	var expiry *time.Time
	if !f.noExpiry {
		expiration := time.Now().Add(10 * time.Minute)
		expiry = &expiration
	}
	var requestedEnd *time.Time
	if kind == "clip" {
		end := start.Add(f.duration)
		requestedEnd = &end
	}
	return retrieve.Media{
		Result: model.MediaResult{
			RecordingID: testRecordingID, SensorID: "cam-1",
			RequestedStartTS: start, RequestedEndTS: requestedEnd,
			StartTS: retrieveStart.Add(1500 * time.Millisecond), ExpiryTS: expiry,
		},
		Name: name, Path: path, ExactMatch: f.exact,
	}, nil
}

func (f *fakeRetriever) Frame(_ context.Context, recordingID string, ts time.Time, format, match string) (retrieve.Media, error) {
	f.gotRecordingID, f.gotFormat, f.gotMatch = recordingID, format, match
	return f.media("frame", "frame-1500000000."+format, ts)
}

func (f *fakeRetriever) Clip(_ context.Context, recordingID string, start time.Time, duration time.Duration, format string) (retrieve.Media, error) {
	f.gotRecordingID, f.gotFormat = recordingID, format
	f.duration = duration
	return f.media("clip", "clip-1500000000-3000000000.mp4", start)
}

func (f *fakeRetriever) OpenMedia(_ context.Context, _, name string) (*os.File, retrieve.MediaFile, error) {
	if f.err != nil {
		return nil, retrieve.MediaFile{}, f.err
	}
	if f.openErr != nil {
		return nil, retrieve.MediaFile{}, f.openErr
	}
	file, err := os.Open(filepath.Join(f.dir, filepath.Base(name)))
	if err != nil {
		return nil, retrieve.MediaFile{}, retrieve.ErrMediaNotFound
	}
	contentType := map[string]string{".jpeg": "image/jpeg", ".png": "image/png", ".mp4": "video/mp4"}[filepath.Ext(name)]
	var expiry *time.Time
	if !f.noExpiry {
		expiration := time.Now().Add(10 * time.Minute)
		expiry = &expiration
	}
	return file, retrieve.MediaFile{ContentType: contentType, ExpiryTS: expiry}, nil
}

func retrieveRouter(f *fakeRetriever) *gin.Engine {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	h := RetrieveHandler{Retrievals: operation.Retrievals{Retriever: f}}
	requireID := common.RequireID("recording-id", "recording_not_found", "recording not found")
	group := router.Group("/v1/retrieve/:recording-id", requireID)
	group.GET("/frame", h.Frame)
	group.GET("/clip", h.Clip)
	router.GET("/v1/media/:recording-id/:file", requireID, h.Media)
	return router
}

func get(router http.Handler, target, accept string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, target, nil)
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec
}

func errorCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var body operation.StreamManError
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("error body %q: %v", rec.Body.String(), err)
	}
	if body.Status != rec.Code {
		t.Fatalf("body status %d differs from HTTP status %d", body.Status, rec.Code)
	}
	return body.ErrorCode
}

func TestRetrieveNegotiation(t *testing.T) {
	frame := "/v1/retrieve/" + testRecordingID + "/frame?timestamp=2026-06-15T14:12:01.5Z"
	clip := "/v1/retrieve/" + testRecordingID + "/clip?start_ts=2026-06-15T14:12:01.5Z&duration=1.5"
	cases := []struct {
		name, target, accept string
		status               int
		contentType          string
	}{
		{"frame default JSON", frame, "", http.StatusOK, "application/json"},
		{"frame any", frame, "*/*", http.StatusOK, "application/json"},
		{"frame JSON", frame, "application/json", http.StatusOK, "application/json"},
		{"frame jpeg", frame, "image/jpeg", http.StatusOK, "image/jpeg"},
		{"frame png from Accept", frame, "image/png", http.StatusOK, "image/png"},
		{"frame JSON png link", frame + "&format=png", "application/json", http.StatusOK, "application/json"},
		{"frame image wildcard", frame + "&format=png", "image/*", http.StatusOK, "image/png"},
		{"frame list follows supported response order", frame, "image/png, image/jpeg", http.StatusOK, "image/jpeg"},
		{"frame wrong image type", frame + "&format=png", "image/jpeg", http.StatusNotAcceptable, ""},
		{"frame video", frame, "video/mp4", http.StatusNotAcceptable, ""},
		{"clip default JSON", clip, "", http.StatusOK, "application/json"},
		{"clip mp4", clip, "video/mp4", http.StatusOK, "video/mp4"},
		{"clip list selects JSON", clip, "application/json, video/mp4", http.StatusOK, "application/json"},
		{"clip image", clip, "image/jpeg", http.StatusNotAcceptable, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeRetriever{dir: t.TempDir()}
			rec := get(retrieveRouter(f), tc.target, tc.accept)
			if rec.Code != tc.status {
				t.Fatalf("status %d, want %d: %s", rec.Code, tc.status, rec.Body)
			}
			if rec.Header().Get("Vary") != "Accept" {
				t.Fatalf("missing Vary: Accept: %v", rec.Header())
			}
			if tc.status == http.StatusNotAcceptable {
				if code := errorCode(t, rec); code != "not_acceptable" || f.calls != 0 {
					t.Fatalf("code %q after %d extractions; want not_acceptable before extracting", code, f.calls)
				}
				return
			}
			if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, tc.contentType) {
				t.Fatalf("Content-Type %q, want %q", got, tc.contentType)
			}
			if rec.Header().Get("X-Frame-Timestamp") != "2026-06-15T14:12:01.5Z" || rec.Header().Get("X-Exact-Match") != "false" {
				t.Fatalf("unexpected retrieve headers %v", rec.Header())
			}
			if tc.contentType == "application/json" {
				var fields map[string]json.RawMessage
				if err := json.Unmarshal(rec.Body.Bytes(), &fields); err != nil {
					t.Fatal(err)
				}
				for _, name := range []string{"media_type", "content_type"} {
					if _, exists := fields[name]; exists {
						t.Fatalf("JSON reply contains removed field %q: %s", name, rec.Body)
					}
				}
				var result model.MediaResult
				if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
					t.Fatal(err)
				}
				if rec.Header().Get("Cache-Control") != "no-store" || !strings.HasPrefix(result.URL, "/v1/media/"+testRecordingID+"/") {
					t.Fatalf("unexpected JSON reply %v %+v", rec.Header(), result)
				}
				if tc.name == "frame JSON png link" && !strings.HasSuffix(result.URL, ".png") {
					t.Fatalf("JSON link did not select PNG: %+v", result)
				}
				return
			}

			if !strings.HasPrefix(rec.Header().Get("Cache-Control"), "private, max-age=") || rec.Body.Len() == 0 {
				t.Fatalf("unexpected binary reply %v", rec.Header())
			}
		})
	}
}

func TestMediaRouteWithoutExpiry(t *testing.T) {
	f := &fakeRetriever{dir: t.TempDir(), noExpiry: true}
	router := retrieveRouter(f)
	response := get(router, "/v1/retrieve/"+testRecordingID+"/frame?timestamp=2026-06-15T14:12:01.5Z", "application/json")

	var result model.MediaResult
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.ExpiryTS != nil {
		t.Fatalf("expiry %v, want null", result.ExpiryTS)
	}

	media := get(router, result.URL, "")
	if media.Code != http.StatusOK || media.Header().Get("Cache-Control") != "private, no-cache" ||
		media.Header().Get("Expires") != "" {
		t.Fatalf("unexpected no-expiry media reply %d %v", media.Code, media.Header())
	}
}

func TestRetrieveRemovedURLRoutes(t *testing.T) {
	f := &fakeRetriever{dir: t.TempDir()}
	router := retrieveRouter(f)
	for _, endpoint := range []string{"frame", "clip"} {
		rec := get(router, "/v1/retrieve/"+testRecordingID+"/"+endpoint+"/url", "application/json")
		if rec.Code != http.StatusNotFound || f.calls != 0 {
			t.Fatalf("removed URL route returned %d after %d extractions", rec.Code, f.calls)
		}
	}
}

func TestRetrieveParameters(t *testing.T) {
	base := "/v1/retrieve/" + testRecordingID
	cases := []struct {
		name, target, code string
	}{
		{"missing timestamp", base + "/frame", "invalid_timestamp"},
		{"offset timestamp", base + "/frame?timestamp=2026-06-15T14:12:01%2B01:00", "invalid_timestamp"},
		{"bad format", base + "/frame?timestamp=2026-06-15T14:12:01Z&format=gif", "invalid_request"},
		{"bad match", base + "/frame?timestamp=2026-06-15T14:12:01Z&match=closest", "invalid_request"},
		{"missing start", base + "/clip?duration=1", "invalid_timestamp"},
		{"missing duration", base + "/clip?start_ts=2026-06-15T14:12:01Z", "invalid_request"},
		{"zero duration", base + "/clip?start_ts=2026-06-15T14:12:01Z&duration=0", "invalid_request"},
		{"negative duration", base + "/clip?start_ts=2026-06-15T14:12:01Z&duration=-1", "invalid_request"},
		{"NaN duration", base + "/clip?start_ts=2026-06-15T14:12:01Z&duration=NaN", "invalid_request"},
		{"infinite duration", base + "/clip?start_ts=2026-06-15T14:12:01Z&duration=Inf", "invalid_request"},
		{"huge duration", base + "/clip?start_ts=2026-06-15T14:12:01Z&duration=1e300", "invalid_request"},
		{"sub-nanosecond duration", base + "/clip?start_ts=2026-06-15T14:12:01Z&duration=1e-12", "invalid_request"},
		{"bad clip format", base + "/clip?start_ts=2026-06-15T14:12:01Z&duration=1&format=mkv", "invalid_request"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeRetriever{dir: t.TempDir()}
			rec := get(retrieveRouter(f), tc.target, "")
			if rec.Code != http.StatusBadRequest || errorCode(t, rec) != tc.code || f.calls != 0 {
				t.Fatalf("got %d %s after %d extractions, want 400 %s", rec.Code, rec.Body, f.calls, tc.code)
			}
		})
	}

	f := &fakeRetriever{dir: t.TempDir()}
	if rec := get(retrieveRouter(f), base+"/clip?start_ts=2026-06-15T14:12:01Z&duration=2.25", ""); rec.Code != http.StatusOK || f.duration != 2250*time.Millisecond {
		t.Fatalf("duration parsed as %v (status %d)", f.duration, rec.Code)
	}
}

func TestRetrieveErrors(t *testing.T) {
	cases := []struct {
		err    error
		status int
		code   string
	}{
		{retrieve.ErrNotFound, http.StatusNotFound, "recording_not_found"},
		{retrieve.ErrNotCovered, http.StatusNotFound, "frame_not_found"},
		{retrieve.ErrFrameNotFound, http.StatusNotFound, "frame_not_found"},
		{fmt.Errorf("%w: no keyframe", retrieve.ErrBeyondSearchLimit), http.StatusNotFound, "frame_not_found"},
		{retrieve.ErrMediaNotFound, http.StatusNotFound, "frame_not_found"},
		{retrieve.ErrNotReady, http.StatusConflict, "record_not_ready"},
		{retrieve.ErrBusy, http.StatusTooManyRequests, "capacity_exhausted"},
		{retrieve.ErrInvalidRequest, http.StatusBadRequest, "invalid_request"},
		{storage.ErrStorageFull, http.StatusInsufficientStorage, "storage_full"},
		{fmt.Errorf("%w: FFmpeg: exit status 1: /secret/path", retrieve.ErrExtraction), http.StatusServiceUnavailable, "storage_unavailable"},
		{fmt.Errorf("disk on fire"), http.StatusInternalServerError, "internal_error"},
	}
	targets := []string{
		"/v1/retrieve/" + testRecordingID + "/frame?timestamp=2026-06-15T14:12:01Z",
		"/v1/retrieve/" + testRecordingID + "/clip?start_ts=2026-06-15T14:12:01Z&duration=1",
		"/v1/retrieve/" + testRecordingID + "/clip?start_ts=2026-06-15T14:12:01Z&duration=1",
		"/v1/media/" + testRecordingID + "/frame-1.jpeg",
		"/v1/media/" + testRecordingID + "/clip-1-2.mp4",
	}
	for _, tc := range cases {
		for _, target := range targets {
			t.Run(tc.code+" "+strings.Split(target, "?")[0], func(t *testing.T) {
				rec := get(retrieveRouter(&fakeRetriever{dir: t.TempDir(), err: tc.err}), target, "")
				code := tc.code
				if code == "frame_not_found" && strings.Contains(target, "/clip") {
					code = "clip_not_found"
				}
				if rec.Code != tc.status || errorCode(t, rec) != code {
					t.Fatalf("got %d %s, want %d %s", rec.Code, rec.Body, tc.status, code)
				}
				if tc.err == retrieve.ErrNotCovered {
					detail := "the requested time is not covered by the record"
					if code == "clip_not_found" {
						detail = "the requested interval is not covered by the record"
					}
					if !strings.Contains(rec.Body.String(), detail) {
						t.Fatalf("got %s, want detail %q", rec.Body, detail)
					}
				}
				if tc.err == retrieve.ErrFrameNotFound && code == "clip_not_found" &&
					strings.Contains(rec.Body.String(), "frame") {
					t.Fatalf("clip error mentions a frame: %s", rec.Body)
				}
				if errors.Is(tc.err, retrieve.ErrBeyondSearchLimit) {
					detail := "no decodable frame is available for the requested time"
					if code == "clip_not_found" {
						detail = "no clip is available for the requested interval"
					}
					if !strings.Contains(rec.Body.String(), detail) {
						t.Fatalf("got %s, want detail %q", rec.Body, detail)
					}
					for _, internal := range []string{"5 minutes", "search limit", "keyframe"} {
						if strings.Contains(rec.Body.String(), internal) {
							t.Fatalf("error body leaks search details: %s", rec.Body)
						}
					}
				}
				if strings.Contains(rec.Body.String(), "secret") || strings.Contains(rec.Body.String(), "FFmpeg") {
					t.Fatalf("error body leaks internals: %s", rec.Body)
				}
			})
		}
	}
}

func TestSearchLimitLoggedInternally(t *testing.T) {
	var output bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	target := "/v1/retrieve/" + testRecordingID + "/frame?timestamp=2026-06-15T14:12:01Z"
	response := get(retrieveRouter(&fakeRetriever{
		dir: t.TempDir(), err: fmt.Errorf("%w: no keyframe", retrieve.ErrBeyondSearchLimit),
	}), target, "")
	if response.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", response.Code)
	}
	var entry struct {
		Message     string        `json:"msg"`
		RecordingID string        `json:"recording_id"`
		SearchLimit time.Duration `json:"search_limit"`
		Error       string        `json:"error"`
	}
	if err := json.Unmarshal(output.Bytes(), &entry); err != nil {
		t.Fatal(err)
	}
	if entry.Message != "retrieve search limit reached" || entry.RecordingID != testRecordingID ||
		entry.SearchLimit != retrieve.SearchLimit || !strings.Contains(entry.Error, "no keyframe") {
		t.Fatalf("unexpected search-limit log: %s", output.String())
	}
}

func TestClipBinaryMediaError(t *testing.T) {
	f := &fakeRetriever{dir: t.TempDir(), openErr: retrieve.ErrMediaNotFound}
	target := "/v1/retrieve/" + testRecordingID + "/clip?start_ts=2026-06-15T14:12:01Z&duration=1"
	rec := get(retrieveRouter(f), target, "video/mp4")
	if rec.Code != http.StatusNotFound || errorCode(t, rec) != "clip_not_found" {
		t.Fatalf("got %d %s, want 404 clip_not_found", rec.Code, rec.Body)
	}
}

func TestMediaRoute(t *testing.T) {
	f := &fakeRetriever{dir: t.TempDir(), exact: true}
	router := retrieveRouter(f)
	rec := get(router, "/v1/retrieve/"+testRecordingID+"/clip?start_ts=2026-06-15T14:12:01.5Z&duration=1.5", "")
	if rec.Header().Get("X-Exact-Match") != "true" {
		t.Fatalf("X-Exact-Match %q, want true", rec.Header().Get("X-Exact-Match"))
	}
	var result model.MediaResult
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}

	media := get(router, result.URL, "")
	maxAge, err := strconv.Atoi(strings.TrimPrefix(media.Header().Get("Cache-Control"), "private, max-age="))
	if media.Code != http.StatusOK || media.Header().Get("Content-Type") != "video/mp4" || media.Body.String() != "clip bytes" ||
		err != nil || maxAge <= 0 || maxAge > 600 || media.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("unexpected media reply %d %v %q", media.Code, media.Header(), media.Body)
	}

	ranged := httptest.NewRequest(http.MethodGet, result.URL, nil)
	ranged.Header.Set("Range", "bytes=0-3")
	partial := httptest.NewRecorder()
	router.ServeHTTP(partial, ranged)
	if partial.Code != http.StatusPartialContent || partial.Body.String() != "clip" {
		t.Fatalf("range request: %d %q", partial.Code, partial.Body)
	}

	for _, target := range []string{
		"/v1/media/" + testRecordingID + "/frame-9.jpeg",
		"/v1/media/not%20an%20id/frame-1.jpeg",
	} {
		rec := get(router, target, "")
		if rec.Code != http.StatusNotFound {
			t.Fatalf("%s: status %d, want 404", target, rec.Code)
		}
	}
}

func TestRetrieveJSONBodies(t *testing.T) {
	base := "/v1/retrieve/" + testRecordingID
	for _, tc := range []struct {
		name, target, wantBody string
	}{
		{"frame", base + "/frame?timestamp=2026-06-15T14:12:01.5Z",
			`{"recording_id":"` + testRecordingID + `","sensor_id":"cam-1","requested_start_ts":"2026-06-15T14:12:01.5Z",` +
				`"requested_end_ts":null,"start_ts":"2026-06-15T14:12:01.5Z","end_ts":null,` +
				`"url":"/v1/media/` + testRecordingID + `/frame-1500000000.jpeg","expiry_ts":null}`},
		{"clip", base + "/clip?start_ts=2026-06-15T14:12:01.5Z&duration=1.5",
			`{"recording_id":"` + testRecordingID + `","sensor_id":"cam-1","requested_start_ts":"2026-06-15T14:12:01.5Z",` +
				`"requested_end_ts":"2026-06-15T14:12:03Z","start_ts":"2026-06-15T14:12:01.5Z","end_ts":null,` +
				`"url":"/v1/media/` + testRecordingID + `/clip-1500000000-3000000000.mp4","expiry_ts":null}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := get(retrieveRouter(&fakeRetriever{dir: t.TempDir(), noExpiry: true}), tc.target, "")
			assertResponse(t, rec, http.StatusOK, tc.wantBody)
			for header, want := range map[string]string{
				"Cache-Control": "no-store", "X-Frame-Timestamp": "2026-06-15T14:12:01.5Z", "X-Exact-Match": "false", "Vary": "Accept",
			} {
				if got := rec.Header().Get(header); got != want {
					t.Fatalf("%s = %q, want %q", header, got, want)
				}
			}
		})
	}
}

func TestRetrieveArguments(t *testing.T) {
	base := "/v1/retrieve/" + testRecordingID
	for _, tc := range []struct {
		name, target, accept, wantFormat, wantMatch string
	}{
		{"frame defaults", base + "/frame?timestamp=2026-06-15T14:12:01Z", "", "jpeg", "nearest"},
		{"frame exact png", base + "/frame?timestamp=2026-06-15T14:12:01Z&format=png&match=exact", "", "png", "exact"},
		{"frame png from Accept", base + "/frame?timestamp=2026-06-15T14:12:01Z", "image/png", "png", "nearest"},
		{"clip", base + "/clip?start_ts=2026-06-15T14:12:01Z&duration=2", "", "mp4", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeRetriever{dir: t.TempDir()}
			if rec := get(retrieveRouter(f), tc.target, tc.accept); rec.Code != http.StatusOK {
				t.Fatalf("status %d: %s", rec.Code, rec.Body)
			}
			if f.gotRecordingID != testRecordingID || f.gotFormat != tc.wantFormat || f.gotMatch != tc.wantMatch {
				t.Fatalf("got (%q, %q, %q), want (%q, %q, %q)", f.gotRecordingID, f.gotFormat, f.gotMatch,
					testRecordingID, tc.wantFormat, tc.wantMatch)
			}
		})
	}
}

func TestRetrieveErrorBodies(t *testing.T) {
	frame := "/v1/retrieve/" + testRecordingID + "/frame?timestamp=2026-06-15T14:12:01Z"
	clip := "/v1/retrieve/" + testRecordingID + "/clip?start_ts=2026-06-15T14:12:01Z&duration=1"
	for _, tc := range []struct {
		err                 error
		wantFrame, wantClip string
		wantStatus          int
	}{
		{retrieve.ErrNotFound, errorJSON(404, "recording_not_found", "recording not found"),
			errorJSON(404, "recording_not_found", "recording not found"), 404},
		{retrieve.ErrNotCovered, errorJSON(404, "frame_not_found", "the requested time is not covered by the record"),
			errorJSON(404, "clip_not_found", "the requested interval is not covered by the record"), 404},
		{retrieve.ErrFrameNotFound, errorJSON(404, "frame_not_found", "no frame sits at exactly the requested time"),
			errorJSON(404, "clip_not_found", "no clip is available for the requested interval"), 404},
		{retrieve.ErrBeyondSearchLimit, errorJSON(404, "frame_not_found", "no decodable frame is available for the requested time"),
			errorJSON(404, "clip_not_found", "no clip is available for the requested interval"), 404},
		{retrieve.ErrMediaNotFound, errorJSON(404, "frame_not_found", "media not found or expired"),
			errorJSON(404, "clip_not_found", "media not found or expired"), 404},
		{retrieve.ErrNotReady, errorJSON(409, "record_not_ready", "record is not ready"),
			errorJSON(409, "record_not_ready", "record is not ready"), 409},
		{retrieve.ErrBusy, errorJSON(429, "capacity_exhausted", "extraction capacity reached, retry later"),
			errorJSON(429, "capacity_exhausted", "extraction capacity reached, retry later"), 429},
		{storage.ErrStorageFull, errorJSON(507, "storage_full", "recording storage quota reached"),
			errorJSON(507, "storage_full", "recording storage quota reached"), 507},
		{retrieve.ErrInvalidRequest, errorJSON(400, "invalid_request", "invalid retrieve request"),
			errorJSON(400, "invalid_request", "invalid retrieve request"), 400},
		{retrieve.ErrExtraction, errorJSON(503, "storage_unavailable", "media extraction failed"),
			errorJSON(503, "storage_unavailable", "media extraction failed"), 503},
		{errors.New("disk on fire"), errorJSON(500, "internal_error", "internal error"),
			errorJSON(500, "internal_error", "internal error"), 500},
		{context.Canceled, "", "", 200},
	} {
		t.Run(tc.err.Error(), func(t *testing.T) {
			assertResponse(t, get(retrieveRouter(&fakeRetriever{dir: t.TempDir(), err: tc.err}), frame, ""), tc.wantStatus, tc.wantFrame)
			assertResponse(t, get(retrieveRouter(&fakeRetriever{dir: t.TempDir(), err: tc.err}), clip, ""), tc.wantStatus, tc.wantClip)
		})
	}
}

func TestRetrieveValidationPrecedesNegotiation(t *testing.T) {
	base := "/v1/retrieve/" + testRecordingID
	for _, tc := range []struct {
		name, target, accept, wantBody string
	}{
		{"frame bad timestamp", base + "/frame?timestamp=yesterday", "video/mp4",
			errorJSON(400, "invalid_timestamp", "timestamp must be an RFC 3339 UTC timestamp ending in Z with at most 9 fractional digits")},
		{"frame bad format", base + "/frame?timestamp=2026-06-15T14:12:01Z&format=gif", "image/png",
			errorJSON(400, "invalid_request", "format must be jpeg or png")},
		{"clip bad duration", base + "/clip?start_ts=2026-06-15T14:12:01Z&duration=0", "image/png",
			errorJSON(400, "invalid_request", "duration must be a positive number of seconds")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeRetriever{dir: t.TempDir()}
			rec := get(retrieveRouter(f), tc.target, tc.accept)
			assertResponse(t, rec, http.StatusBadRequest, tc.wantBody)
			if vary := rec.Header().Get("Vary"); vary != "" || f.calls != 0 {
				t.Fatalf("Vary %q and %d extractions, want no negotiation and no extraction", vary, f.calls)
			}
		})
	}
}

func TestRetrieveParameterErrorBodies(t *testing.T) {
	base := "/v1/retrieve/" + testRecordingID
	timestampDetail := " must be an RFC 3339 UTC timestamp ending in Z with at most 9 fractional digits"
	durationDetail := errorJSON(400, "invalid_request", "duration must be a positive number of seconds")
	for _, tc := range []struct {
		name, target, accept string
		wantStatus           int
		wantBody             string
	}{
		{"missing timestamp", base + "/frame", "", 400, errorJSON(400, "invalid_timestamp", "timestamp"+timestampDetail)},
		{"bad format", base + "/frame?timestamp=2026-06-15T14:12:01Z&format=gif", "", 400,
			errorJSON(400, "invalid_request", "format must be jpeg or png")},
		{"bad match", base + "/frame?timestamp=2026-06-15T14:12:01Z&match=closest", "", 400,
			errorJSON(400, "invalid_request", "match must be nearest or exact")},
		{"frame not acceptable", base + "/frame?timestamp=2026-06-15T14:12:01Z", "video/mp4", 406,
			errorJSON(406, "not_acceptable", "the Accept header allows none of the available media types")},
		{"missing start", base + "/clip?duration=1", "", 400, errorJSON(400, "invalid_timestamp", "start_ts"+timestampDetail)},
		{"missing duration", base + "/clip?start_ts=2026-06-15T14:12:01Z", "", 400, durationDetail},
		{"sub-nanosecond duration", base + "/clip?start_ts=2026-06-15T14:12:01Z&duration=1e-12", "", 400, durationDetail},
		{"bad clip format", base + "/clip?start_ts=2026-06-15T14:12:01Z&duration=1&format=mkv", "", 400,
			errorJSON(400, "invalid_request", "format must be mp4")},
		{"clip not acceptable", base + "/clip?start_ts=2026-06-15T14:12:01Z&duration=1", "image/png", 406,
			errorJSON(406, "not_acceptable", "the Accept header allows none of the available media types")},
		{"malformed recording id", "/v1/retrieve/.bad/frame?timestamp=2026-06-15T14:12:01Z", "", 404,
			errorJSON(404, "recording_not_found", "recording not found")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertResponse(t, get(retrieveRouter(&fakeRetriever{dir: t.TempDir()}), tc.target, tc.accept), tc.wantStatus, tc.wantBody)
		})
	}
}

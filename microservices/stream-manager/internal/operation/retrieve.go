// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package operation

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/retrieve"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/storage"
)

// FrameRequest holds the raw frame query values. Callers apply the defaults
// (format jpeg, match nearest) so that an explicit empty value stays invalid.
type FrameRequest struct {
	RecordingID string
	Timestamp   string
	Format      string
	Match       string
}

// ClipRequest holds the raw clip query values. Duration is in seconds, for example "1.5".
type ClipRequest struct {
	RecordingID string
	StartTS     string
	Duration    string
	Format      string
}

// Retrievals holds the frame and clip operations shared by REST and MCP.
type Retrievals struct {
	Retriever retrieve.Retriever
}

// Frame extracts a frame. The result URL is relative to the server, for example /v1/media/<recording-id>/<file>.
func (r Retrievals) Frame(ctx context.Context, req FrameRequest) (retrieve.Media, error) {
	ts, err := req.parse()
	if err != nil {
		return retrieve.Media{}, err
	}
	media, err := r.Retriever.Frame(ctx, req.RecordingID, ts, req.Format, req.Match)
	if err != nil {
		return retrieve.Media{}, fromRetrieveError(err, req.RecordingID, false)
	}
	return withMediaURL(media), nil
}

// Clip cuts a clip. The result URL is relative to the server, for example /v1/media/<recording-id>/<file>.
func (r Retrievals) Clip(ctx context.Context, req ClipRequest) (retrieve.Media, error) {
	start, duration, err := req.parse()
	if err != nil {
		return retrieve.Media{}, err
	}
	media, err := r.Retriever.Clip(ctx, req.RecordingID, start, duration, req.Format)
	if err != nil {
		return retrieve.Media{}, fromRetrieveError(err, req.RecordingID, true)
	}
	return withMediaURL(media), nil
}

// OpenMedia opens an extracted frame or clip by its file name.
func (r Retrievals) OpenMedia(ctx context.Context, recordingID, name string) (*os.File, retrieve.MediaFile, error) {
	clip := strings.HasPrefix(name, "clip-")
	if CheckID("recording_id", recordingID) != nil {
		return nil, retrieve.MediaFile{}, fromRetrieveError(retrieve.ErrNotFound, recordingID, clip)
	}
	file, info, err := r.Retriever.OpenMedia(ctx, recordingID, name)
	if err != nil {
		return nil, retrieve.MediaFile{}, fromRetrieveError(err, recordingID, clip)
	}
	return file, info, nil
}

// Validate lets a caller reject a bad request before its own checks, such as
// content negotiation. Frame checks the request again, so Validate is optional.
func (r FrameRequest) Validate() error {
	_, err := r.parse()
	return err
}

func (r FrameRequest) parse() (time.Time, error) {
	if CheckID("recording_id", r.RecordingID) != nil {
		return time.Time{}, fromRetrieveError(retrieve.ErrNotFound, r.RecordingID, false)
	}
	ts, err := parseTimestamp("timestamp", r.Timestamp)
	if err != nil {
		return time.Time{}, badRequest("invalid_timestamp", err)
	}
	if r.Format != "jpeg" && r.Format != "png" {
		return time.Time{}, invalidRequest(errors.New("format must be jpeg or png"))
	}
	if r.Match != "nearest" && r.Match != "exact" {
		return time.Time{}, invalidRequest(errors.New("match must be nearest or exact"))
	}
	return ts, nil
}

// Validate lets a caller reject a bad request before its own checks, such as
// content negotiation. Clip checks the request again, so Validate is optional.
func (r ClipRequest) Validate() error {
	_, _, err := r.parse()
	return err
}

func (r ClipRequest) parse() (time.Time, time.Duration, error) {
	if CheckID("recording_id", r.RecordingID) != nil {
		return time.Time{}, 0, fromRetrieveError(retrieve.ErrNotFound, r.RecordingID, true)
	}
	start, err := parseTimestamp("start_ts", r.StartTS)
	if err != nil {
		return time.Time{}, 0, badRequest("invalid_timestamp", err)
	}
	duration, err := parseDuration(r.Duration)
	if err != nil {
		return time.Time{}, 0, invalidRequest(err)
	}
	if r.Format != "mp4" {
		return time.Time{}, 0, invalidRequest(errors.New("format must be mp4"))
	}
	return start, duration, nil
}

func parseDuration(s string) (time.Duration, error) {
	seconds, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(seconds) || seconds <= 0 || seconds > math.MaxInt64/float64(time.Second) {
		return 0, errors.New("duration must be a positive number of seconds")
	}
	duration := time.Duration(math.Round(seconds * float64(time.Second)))
	if duration <= 0 {
		return 0, errors.New("duration must be a positive number of seconds")
	}
	return duration, nil
}

func withMediaURL(media retrieve.Media) retrieve.Media {
	media.Result.URL = "/v1/media/" + media.Result.RecordingID + "/" + media.Name
	return media
}

// fromRetrieveError maps a retrieve failure to its StreamManError. A
// cancelled request is returned unchanged because no one reads the reply.
func fromRetrieveError(err error, recordingID string, clip bool) error {
	notFoundCode := "frame_not_found"
	if clip {
		notFoundCode = "clip_not_found"
	}
	switch {
	case errors.Is(err, retrieve.ErrNotFound):
		return StreamManError{Status: http.StatusNotFound, ErrorCode: "recording_not_found", ErrorDetail: "recording not found"}
	case errors.Is(err, retrieve.ErrNotCovered):
		detail := "the requested time is not covered by the record"
		if clip {
			detail = "the requested interval is not covered by the record"
		}
		return StreamManError{Status: http.StatusNotFound, ErrorCode: notFoundCode, ErrorDetail: detail}
	case errors.Is(err, retrieve.ErrFrameNotFound):
		detail := "no frame sits at exactly the requested time"
		if clip {
			detail = "no clip is available for the requested interval"
		}
		return StreamManError{Status: http.StatusNotFound, ErrorCode: notFoundCode, ErrorDetail: detail}
	case errors.Is(err, retrieve.ErrBeyondSearchLimit):
		slog.Warn("retrieve search limit reached", "recording_id", recordingID,
			"search_limit", retrieve.SearchLimit, "clip", clip, "error", err)
		detail := "no decodable frame is available for the requested time"
		if clip {
			detail = "no clip is available for the requested interval"
		}
		return StreamManError{Status: http.StatusNotFound, ErrorCode: notFoundCode, ErrorDetail: detail}
	case errors.Is(err, retrieve.ErrMediaNotFound):
		return StreamManError{Status: http.StatusNotFound, ErrorCode: notFoundCode, ErrorDetail: "media not found or expired"}
	case errors.Is(err, retrieve.ErrNotReady):
		return StreamManError{Status: http.StatusConflict, ErrorCode: "record_not_ready", ErrorDetail: "record is not ready"}
	case errors.Is(err, retrieve.ErrBusy):
		return StreamManError{Status: http.StatusTooManyRequests, ErrorCode: "capacity_exhausted", ErrorDetail: "extraction capacity reached, retry later"}
	case errors.Is(err, storage.ErrStorageFull):
		return StreamManError{Status: http.StatusInsufficientStorage, ErrorCode: "storage_full", ErrorDetail: "recording storage quota reached"}
	case errors.Is(err, retrieve.ErrInvalidRequest):
		return StreamManError{Status: http.StatusBadRequest, ErrorCode: "invalid_request", ErrorDetail: "invalid retrieve request"}
	case errors.Is(err, context.Canceled):
		return err
	case errors.Is(err, retrieve.ErrExtraction):
		slog.Error("retrieve extraction failed", "recording_id", recordingID)
		slog.Debug("retrieve extraction failure detail", "recording_id", recordingID, "error", err)
		return StreamManError{Status: http.StatusServiceUnavailable, ErrorCode: "storage_unavailable", ErrorDetail: "media extraction failed"}
	default:
		slog.Error("retrieve request failed", "recording_id", recordingID, "error", err)
		return InternalError()
	}
}

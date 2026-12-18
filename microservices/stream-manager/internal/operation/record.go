// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package operation

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/model"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/record"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/storage"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/stream"
)

const (
	maxPreEventDuration = 300
)

// RecordingResponse is the API view of a recording.
type RecordingResponse struct {
	RecordingID string         `json:"recording_id"`
	SensorID    string         `json:"sensor_id"`
	StreamID    *string        `json:"stream_id"`
	StartTS     time.Time      `json:"start_ts"`
	EndTS       *time.Time     `json:"end_ts"`
	State       string         `json:"state"`
	SizeBytes   *int64         `json:"size_bytes"`
	Metadata    map[string]any `json:"metadata"`
	CreationTS  time.Time      `json:"creation_ts"`
	ExpiryTS    *time.Time     `json:"expiry_ts"`
	ErrorDetail *string        `json:"error_detail"`
}

// RecordStartRequest records one stream.
// TODO: accept multiple stream_ids in one request.
type RecordStartRequest struct {
	StreamID         string         `json:"stream_id"`
	StartTS          *string        `json:"start_ts"`
	Duration         *float64       `json:"duration"`
	PreEventDuration *float64       `json:"pre_event_duration"`
	Metadata         map[string]any `json:"metadata"`
}

type RecordStartResponse struct {
	Recordings []RecordingResponse `json:"recordings"`
}

type RecordStopRequest struct {
	RecordingID string `json:"recording_id"`
}

type RecordingPageResponse struct {
	Items      []RecordingResponse `json:"items"`
	NextCursor *string             `json:"next_cursor"`
}

// RecordingQuery holds the raw recording filter values. Empty values are not applied.
type RecordingQuery struct {
	SensorID string
	StreamID string
	State    string
	StartTS  string
	EndTS    string
	ExpiryTS string
	Metadata map[string]string
	Cursor   string
	Limit    string
}

// Records holds the recording operations shared by REST and MCP.
type Records struct {
	Recordings *record.Service
}

func (r Records) Start(ctx context.Context, req RecordStartRequest) (RecordStartResponse, error) {
	startTS, code, err := req.validate(time.Now())
	if err != nil {
		return RecordStartResponse{}, badRequest(code, err)
	}
	var preEvent time.Duration
	if req.PreEventDuration != nil {
		if preEvent, err = record.Seconds(*req.PreEventDuration); err != nil {
			return RecordStartResponse{}, fromRecordError(err)
		}
	}
	options := record.StartOptions{
		StreamID: req.StreamID, StartTS: startTS, PreEvent: preEvent, Metadata: req.Metadata,
	}
	if req.Duration != nil {
		duration, err := record.Seconds(*req.Duration)
		if err != nil {
			return RecordStartResponse{}, fromRecordError(err)
		}
		options.Duration = &duration
	}
	rec, err := r.Recordings.Start(ctx, options)
	if err != nil {
		return RecordStartResponse{}, fromRecordError(err)
	}
	return RecordStartResponse{Recordings: []RecordingResponse{toRecordingResponse(rec)}}, nil
}

// Stop reports accepted when the recording is still finalizing.
func (r Records) Stop(ctx context.Context, req RecordStopRequest) (_ RecordingResponse, accepted bool, _ error) {
	if err := req.validate(); err != nil {
		return RecordingResponse{}, false, invalidRequest(err)
	}
	rec, accepted, err := r.Recordings.Stop(ctx, req.RecordingID)
	if err != nil {
		return RecordingResponse{}, false, fromRecordError(err)
	}
	return toRecordingResponse(rec), accepted, nil
}

func (r Records) List(ctx context.Context, query RecordingQuery) (RecordingPageResponse, error) {
	filter, err := parseRecordingFilter(query)
	if err != nil {
		return RecordingPageResponse{}, err
	}
	recs, next, err := r.Recordings.List(ctx, filter)
	if err != nil {
		return RecordingPageResponse{}, fromRecordError(err)
	}
	page := RecordingPageResponse{Items: make([]RecordingResponse, 0, len(recs)), NextCursor: optionalString(next)}
	for _, rec := range recs {
		page.Items = append(page.Items, toRecordingResponse(rec))
	}
	return page, nil
}

func (r Records) Get(ctx context.Context, id string) (RecordingResponse, error) {
	if CheckID("recording_id", id) != nil {
		return RecordingResponse{}, fromRecordError(storage.ErrNotFound)
	}
	rec, err := r.Recordings.Get(ctx, id)
	if err != nil {
		return RecordingResponse{}, fromRecordError(err)
	}
	return toRecordingResponse(rec), nil
}

func (r Records) Delete(ctx context.Context, id string) (DeletionResponse, error) {
	if CheckID("recording_id", id) != nil {
		return DeletionResponse{}, fromRecordError(storage.ErrNotFound)
	}
	if err := r.Recordings.DeleteRecording(ctx, id); err != nil {
		return DeletionResponse{}, fromRecordError(err)
	}
	return DeletionResponse{Resource: "recording", ID: id, Deleted: true}, nil
}

// fromRecordError maps a recording failure to its StreamManError.
func fromRecordError(err error) error {
	switch {
	case errors.Is(err, storage.ErrNotFound):
		return StreamManError{Status: http.StatusNotFound, ErrorCode: "recording_not_found", ErrorDetail: "recording not found"}
	case errors.Is(err, stream.ErrStreamNotFound):
		return StreamManError{Status: http.StatusNotFound, ErrorCode: "stream_not_found", ErrorDetail: "stream is not attached"}
	case errors.Is(err, stream.ErrHistoryUnavailable), errors.Is(err, stream.ErrSliceExpired):
		return StreamManError{Status: http.StatusConflict, ErrorCode: "history_unavailable", ErrorDetail: "requested history is not available"}
	case errors.Is(err, record.ErrInvalidRequest), errors.Is(err, storage.ErrInvalidFilter):
		return StreamManError{Status: http.StatusBadRequest, ErrorCode: "invalid_request", ErrorDetail: "invalid recording request or filter"}
	case errors.Is(err, record.ErrConflict):
		return StreamManError{Status: http.StatusConflict, ErrorCode: "record_not_ready", ErrorDetail: "recording cannot be changed in its current state"}
	case errors.Is(err, record.ErrCapacity):
		return StreamManError{Status: http.StatusTooManyRequests, ErrorCode: "capacity_exhausted", ErrorDetail: "recording capacity reached"}
	case errors.Is(err, storage.ErrStorageFull):
		return StreamManError{Status: http.StatusInsufficientStorage, ErrorCode: "storage_full", ErrorDetail: "recording storage quota reached"}
	case errors.Is(err, record.ErrCleanup):
		return StreamManError{Status: http.StatusServiceUnavailable, ErrorCode: "storage_unavailable", ErrorDetail: "recording cleanup failed; retry later"}
	default:
		slog.Error("recording operation failed", "error", err)
		return InternalError()
	}
}

func toRecordingResponse(rec model.Recording) RecordingResponse {
	md := rec.Metadata
	if md == nil {
		md = map[string]any{}
	}
	return RecordingResponse{
		RecordingID: rec.RecordingID,
		SensorID:    rec.SensorID,
		StreamID:    rec.StreamID,
		StartTS:     rec.StartTS.UTC(),
		EndTS:       toUTC(rec.EndTS),
		State:       rec.State,
		SizeBytes:   rec.SizeBytes,
		Metadata:    md,
		CreationTS:  rec.CreationTS.UTC(),
		ExpiryTS:    toUTC(rec.ExpiryTS),
		ErrorDetail: rec.ErrorDetail,
	}
}

func toUTC(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

func optionalString(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// validate checks the request and returns the parsed start_ts, or the
// error_code and reason for rejecting it.
func (r RecordStartRequest) validate(now time.Time) (time.Time, string, error) {
	if err := CheckID("stream_id", r.StreamID); err != nil {
		return time.Time{}, "invalid_selector", err
	}
	if r.StartTS == nil {
		return time.Time{}, "invalid_request", errors.New("start_ts is required")
	}
	startTS, err := parseTimestamp("start_ts", *r.StartTS)
	if err != nil {
		return time.Time{}, "invalid_timestamp", err
	}
	if startTS.After(now) {
		return time.Time{}, "invalid_timestamp", errors.New("start_ts must not be in the future")
	}
	if r.Duration != nil && *r.Duration <= 0 {
		return time.Time{}, "invalid_request", errors.New("duration must be greater than 0")
	}
	if r.PreEventDuration != nil && (*r.PreEventDuration < 0 || *r.PreEventDuration > maxPreEventDuration) {
		return time.Time{}, "invalid_request", fmt.Errorf("pre_event_duration must be between 0 and %d", maxPreEventDuration)
	}
	return startTS, "", nil
}

func (r RecordStopRequest) validate() error {
	return CheckID("recording_id", r.RecordingID)
}

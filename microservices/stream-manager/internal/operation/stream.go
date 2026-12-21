// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package operation

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"syscall"
	"time"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/model"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/stream"
)

type StreamCreateRequest struct {
	SensorID     string `json:"sensor_id"`
	SourceURI    string `json:"source_uri"`
	BufferLength *int   `json:"buffer_length"`
}

type StreamUpdateBufferRequest struct {
	BufferLength *int `json:"buffer_length"`
}

type StreamResponse struct {
	StreamID       string               `json:"stream_id"`
	SensorID       string               `json:"sensor_id"`
	State          string               `json:"state"`
	SyncConfidence model.SyncConfidence `json:"sync_confidence"`
	Buffer         BufferStatusResponse `json:"buffer"`
	Stats          StreamStatsResponse  `json:"stats"`
	CreationTS     time.Time            `json:"creation_ts"`
}

type BufferStatusResponse struct {
	Capacity  int        `json:"capacity"`
	HeldBytes int64      `json:"held_bytes"`
	OldestTS  *time.Time `json:"oldest_ts"`
	NewestTS  *time.Time `json:"newest_ts"`
}

type StreamStatsResponse struct {
	Framerate     float64 `json:"framerate"`
	DroppedFrames int64   `json:"dropped_frames"`
}

type StreamPageResponse struct {
	Items      []StreamResponse `json:"items"`
	NextCursor *string          `json:"next_cursor"`
}

type DeletionResponse struct {
	Resource string `json:"resource"`
	ID       string `json:"id"`
	Deleted  bool   `json:"deleted"`
}

// Streams holds the stream attachment operations shared by REST and MCP.
type Streams struct {
	Buffers stream.Bufferer
}

func (s Streams) Create(ctx context.Context, req StreamCreateRequest) (StreamResponse, error) {
	if err := req.validate(); err != nil {
		return StreamResponse{}, invalidRequest(err)
	}
	var bufferLength time.Duration
	if req.BufferLength != nil {
		bufferLength = time.Duration(*req.BufferLength) * time.Second
	}
	id, err := s.Buffers.CreateBuffer(ctx, req.SourceURI, req.SensorID, bufferLength)
	if err != nil {
		return StreamResponse{}, fromStreamError(err)
	}
	sb, err := s.Buffers.GetStream(ctx, id)
	if err != nil {
		return StreamResponse{}, fromStreamError(err)
	}
	return toStreamResponse(sb), nil
}

// List returns every attached stream; streams are not paginated.
func (s Streams) List(ctx context.Context) (StreamPageResponse, error) {
	streams, err := s.Buffers.ListStreams(ctx)
	if err != nil {
		return StreamPageResponse{}, fromStreamError(err)
	}
	page := StreamPageResponse{Items: make([]StreamResponse, 0, len(streams))}
	for _, sb := range streams {
		page.Items = append(page.Items, toStreamResponse(sb))
	}
	return page, nil
}

func (s Streams) Get(ctx context.Context, id string) (StreamResponse, error) {
	if CheckID("stream_id", id) != nil {
		return StreamResponse{}, fromStreamError(stream.ErrStreamNotFound)
	}
	sb, err := s.Buffers.GetStream(ctx, id)
	if err != nil {
		return StreamResponse{}, fromStreamError(err)
	}
	if sb.State == "failed" && errors.Is(sb.IngestFailure, stream.ErrNotNTPSynced) &&
		(sb.SyncConfidence == model.SyncBestEffort || sb.SyncConfidence == model.SyncUnverified) {
		return StreamResponse{}, fromStreamError(stream.ErrNotNTPSynced)
	}
	return toStreamResponse(sb), nil
}

func (s Streams) Delete(ctx context.Context, id string) (DeletionResponse, error) {
	if CheckID("stream_id", id) != nil {
		return DeletionResponse{}, fromStreamError(stream.ErrStreamNotFound)
	}
	if err := s.Buffers.RemoveBuffer(ctx, id); err != nil {
		return DeletionResponse{}, fromStreamError(err)
	}
	return DeletionResponse{Resource: "stream", ID: id, Deleted: true}, nil
}

func (s Streams) UpdateBuffer(ctx context.Context, id string, req StreamUpdateBufferRequest) (StreamResponse, error) {
	if CheckID("stream_id", id) != nil {
		return StreamResponse{}, fromStreamError(stream.ErrStreamNotFound)
	}
	if err := req.validate(); err != nil {
		return StreamResponse{}, invalidRequest(err)
	}
	sb, err := s.Buffers.ResizeBuffer(ctx, id, *req.BufferLength)
	if err != nil {
		return StreamResponse{}, fromStreamError(err)
	}
	return toStreamResponse(sb), nil
}

// fromStreamError maps a stream failure to its StreamManError.
func fromStreamError(err error) error {
	switch {
	case errors.Is(err, stream.ErrStreamNotFound):
		return StreamManError{Status: http.StatusNotFound, ErrorCode: "stream_not_found", ErrorDetail: "stream not found"}
	case errors.Is(err, stream.ErrStreamExists):
		return StreamManError{Status: http.StatusConflict, ErrorCode: "stream_exists", ErrorDetail: err.Error()}
	case errors.Is(err, stream.ErrNotNTPSynced):
		return StreamManError{Status: http.StatusUnprocessableEntity, ErrorCode: "not_ntp_synced", ErrorDetail: err.Error()}
	case errors.Is(err, stream.ErrActiveReaders):
		return StreamManError{Status: http.StatusConflict, ErrorCode: "active_dependency", ErrorDetail: "active readers still need this buffer"}
	case errors.Is(err, stream.ErrUnsupportedSource):
		return StreamManError{Status: http.StatusUnsupportedMediaType, ErrorCode: "unsupported_media", ErrorDetail: stream.ErrUnsupportedSource.Error()}
	case errors.Is(err, stream.ErrInvalidRequest):
		return StreamManError{Status: http.StatusBadRequest, ErrorCode: "invalid_request", ErrorDetail: "invalid buffer request"}
	case errors.Is(err, syscall.ENOSPC), errors.Is(err, syscall.EDQUOT):
		return StreamManError{Status: http.StatusTooManyRequests, ErrorCode: "capacity_exhausted", ErrorDetail: "not enough buffer storage"}
	default:
		slog.Error("stream operation failed", "error", err)
		return InternalError()
	}
}

func toStreamResponse(sb model.StreamBuffer) StreamResponse {
	return StreamResponse{
		StreamID:       sb.StreamID,
		SensorID:       sb.SensorID,
		State:          sb.State,
		SyncConfidence: sb.SyncConfidence,
		Buffer:         toBufferStatusResponse(sb),
		Stats: StreamStatsResponse{
			Framerate:     sb.FrameStat.Framerate,
			DroppedFrames: sb.FrameStat.DroppedFrames,
		},
		CreationTS: sb.CreationTS.UTC(),
	}
}

func toBufferStatusResponse(sb model.StreamBuffer) BufferStatusResponse {
	return BufferStatusResponse{
		Capacity:  sb.BufferStat.Capacity,
		HeldBytes: sb.BufferStat.HeldBytes,
		OldestTS:  optionalTime(sb.BufferStat.OldestTS),
		NewestTS:  optionalTime(sb.BufferStat.NewestTS),
	}
}

func optionalTime(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	u := t.UTC()
	return &u
}

func (r StreamCreateRequest) validate() error {
	if err := CheckID("sensor_id", r.SensorID); err != nil {
		return err
	}
	if err := checkSourceURI(r.SourceURI); err != nil {
		return err
	}
	if r.BufferLength != nil {
		return checkBufferLength(*r.BufferLength)
	}
	return nil
}

func (r StreamUpdateBufferRequest) validate() error {
	if r.BufferLength == nil {
		return errors.New("buffer_length is required")
	}
	return checkBufferLength(*r.BufferLength)
}

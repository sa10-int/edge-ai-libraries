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

type CreateStreamInput struct {
	SensorID     string `json:"sensor_id"`
	SourceURI    string `json:"source_uri"`
	BufferLength *int   `json:"buffer_length"`
}

type UpdateBufferInput struct {
	BufferLength *int `json:"buffer_length"`
}

type StreamView struct {
	StreamID       string               `json:"stream_id"`
	SensorID       string               `json:"sensor_id"`
	State          string               `json:"state"`
	SyncConfidence model.SyncConfidence `json:"sync_confidence"`
	Buffer         BufferStatusView     `json:"buffer"`
	Stats          StreamStatsView      `json:"stats"`
	CreationTS     time.Time            `json:"creation_ts"`
}

type BufferStatusView struct {
	Capacity  int        `json:"capacity"`
	HeldBytes int64      `json:"held_bytes"`
	OldestTS  *time.Time `json:"oldest_ts"`
	NewestTS  *time.Time `json:"newest_ts"`
}

type StreamStatsView struct {
	Framerate     float64 `json:"framerate"`
	DroppedFrames int64   `json:"dropped_frames"`
}

type StreamPage struct {
	Items      []StreamView `json:"items"`
	NextCursor *string      `json:"next_cursor"`
}

type Deletion struct {
	Resource string `json:"resource"`
	ID       string `json:"id"`
	Deleted  bool   `json:"deleted"`
}

// Streams holds the stream attachment operations shared by REST and MCP.
type Streams struct {
	Buffers stream.Bufferer
}

func (s Streams) Create(ctx context.Context, in CreateStreamInput) (StreamView, error) {
	if err := in.validate(); err != nil {
		return StreamView{}, InvalidRequest(err)
	}
	var bufferLength time.Duration
	if in.BufferLength != nil {
		bufferLength = time.Duration(*in.BufferLength) * time.Second
	}
	streamID, err := s.Buffers.CreateBuffer(ctx, in.SourceURI, in.SensorID, bufferLength)
	if err != nil {
		return StreamView{}, fromStreamError(err)
	}
	sb, err := s.Buffers.GetStream(ctx, streamID)
	if err != nil {
		return StreamView{}, fromStreamError(err)
	}
	return toStreamView(sb), nil
}

// List returns every attached stream; streams are not paginated.
func (s Streams) List(ctx context.Context) (StreamPage, error) {
	streams, err := s.Buffers.ListStreams(ctx)
	if err != nil {
		return StreamPage{}, fromStreamError(err)
	}
	page := StreamPage{Items: make([]StreamView, 0, len(streams))}
	for _, sb := range streams {
		page.Items = append(page.Items, toStreamView(sb))
	}
	return page, nil
}

func (s Streams) Get(ctx context.Context, streamID string) (StreamView, error) {
	if CheckID("stream_id", streamID) != nil {
		return StreamView{}, fromStreamError(stream.ErrStreamNotFound)
	}
	sb, err := s.Buffers.GetStream(ctx, streamID)
	if err != nil {
		return StreamView{}, fromStreamError(err)
	}
	if sb.State == "failed" && errors.Is(sb.IngestFailure, stream.ErrNotNTPSynced) &&
		(sb.SyncConfidence == model.SyncBestEffort || sb.SyncConfidence == model.SyncUnverified) {
		return StreamView{}, fromStreamError(stream.ErrNotNTPSynced)
	}
	return toStreamView(sb), nil
}

func (s Streams) Delete(ctx context.Context, streamID string) (Deletion, error) {
	if CheckID("stream_id", streamID) != nil {
		return Deletion{}, fromStreamError(stream.ErrStreamNotFound)
	}
	if err := s.Buffers.RemoveBuffer(ctx, streamID); err != nil {
		return Deletion{}, fromStreamError(err)
	}
	return Deletion{Resource: "stream", ID: streamID, Deleted: true}, nil
}

func (s Streams) UpdateBuffer(ctx context.Context, streamID string, in UpdateBufferInput) (StreamView, error) {
	if CheckID("stream_id", streamID) != nil {
		return StreamView{}, fromStreamError(stream.ErrStreamNotFound)
	}
	if err := in.validate(); err != nil {
		return StreamView{}, InvalidRequest(err)
	}
	sb, err := s.Buffers.ResizeBuffer(ctx, streamID, *in.BufferLength)
	if err != nil {
		return StreamView{}, fromStreamError(err)
	}
	return toStreamView(sb), nil
}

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

func toStreamView(sb model.StreamBuffer) StreamView {
	return StreamView{
		StreamID:       sb.StreamID,
		SensorID:       sb.SensorID,
		State:          sb.State,
		SyncConfidence: sb.SyncConfidence,
		Buffer: BufferStatusView{
			Capacity:  sb.BufferStat.Capacity,
			HeldBytes: sb.BufferStat.HeldBytes,
			OldestTS:  optionalTime(sb.BufferStat.OldestTS),
			NewestTS:  optionalTime(sb.BufferStat.NewestTS),
		},
		Stats: StreamStatsView{
			Framerate:     sb.FrameStat.Framerate,
			DroppedFrames: sb.FrameStat.DroppedFrames,
		},
		CreationTS: sb.CreationTS.UTC(),
	}
}

func optionalTime(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	utc := t.UTC()
	return &utc
}

func (in CreateStreamInput) validate() error {
	if err := CheckID("sensor_id", in.SensorID); err != nil {
		return err
	}
	if err := CheckSourceURI(in.SourceURI); err != nil {
		return err
	}
	if in.BufferLength != nil {
		return CheckBufferLength(*in.BufferLength)
	}
	return nil
}

func (in UpdateBufferInput) validate() error {
	if in.BufferLength == nil {
		return errors.New("buffer_length is required")
	}
	return CheckBufferLength(*in.BufferLength)
}

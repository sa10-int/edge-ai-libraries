// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package common

import (
	"errors"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/model"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/operation"
)

var recordingStates = map[string]bool{"recording": true, "finalizing": true, "ready": true, "failed": true}

// ParseRecordingFilter reads the GET /records query and reports every invalid
// parameter together. The error_code is invalid_timestamp when only
// timestamps are invalid, otherwise invalid_request.
func ParseRecordingFilter(c *gin.Context) (model.RecordingFilter, string, error) {
	f := model.RecordingFilter{
		SensorID: c.Query("sensor_id"),
		StreamID: c.Query("stream_id"),
		State:    c.Query("state"),
		Cursor:   c.Query("cursor"),
	}
	var requestErrs, timestampErrs []error
	for _, id := range []struct{ name, value string }{{"sensor_id", f.SensorID}, {"stream_id", f.StreamID}} {
		if id.value == "" {
			continue
		}
		if err := operation.CheckID(id.name, id.value); err != nil {
			requestErrs = append(requestErrs, err)
		}
	}
	for _, ts := range []struct {
		name string
		dst  *time.Time
	}{{"start_ts", &f.StartTS}, {"end_ts", &f.EndTS}, {"expiry_ts", &f.ExpiryTS}} {
		s := c.Query(ts.name)
		if s == "" {
			continue
		}
		t, err := operation.ParseTimestamp(ts.name, s)
		if err != nil {
			timestampErrs = append(timestampErrs, err)
			continue
		}
		*ts.dst = t
	}
	if !f.StartTS.IsZero() && !f.EndTS.IsZero() && !f.EndTS.After(f.StartTS) {
		timestampErrs = append(timestampErrs, errors.New("end_ts must be later than start_ts"))
	}
	if f.State != "" && !recordingStates[f.State] {
		requestErrs = append(requestErrs, errors.New("state must be one of recording, finalizing, ready, failed"))
	}
	if md := c.QueryMap("metadata"); len(md) > 0 {
		f.Metadata = make(map[string]any, len(md))
		for k, v := range md {
			f.Metadata[k] = v
		}
	}
	limit, err := operation.ParseLimit(c.Query("limit"))
	if err != nil {
		requestErrs = append(requestErrs, err)
	}
	f.Limit = limit
	if len(requestErrs) > 0 {
		return f, "invalid_request", errors.Join(append(requestErrs, timestampErrs...)...)
	}
	if len(timestampErrs) > 0 {
		return f, "invalid_timestamp", errors.Join(timestampErrs...)
	}
	return f, "", nil
}

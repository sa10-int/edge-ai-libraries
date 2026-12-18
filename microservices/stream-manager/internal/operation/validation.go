// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package operation

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/config"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/model"
)

const (
	maxSourceURILength = 2048
	defaultLimit       = 20
	maxLimit           = 100
	maxIDLength        = 128
)

var (
	idPattern       = regexp.MustCompile(`^[A-Za-z0-9_-][A-Za-z0-9._:-]*$`)
	sensorIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]*$`)
	recordingStates = map[string]bool{"recording": true, "finalizing": true, "ready": true, "failed": true}
)

func CheckID(name, id string) error {
	if id == "" {
		return fmt.Errorf("%s is required", name)
	}
	pattern := idPattern
	if name == "sensor_id" {
		pattern = sensorIDPattern
	}
	if len(id) > maxIDLength || !pattern.MatchString(id) {
		return fmt.Errorf("%s must be 1-%d characters matching %s", name, maxIDLength, pattern)
	}
	return nil
}

func parseLimit(s string) (int, error) {
	if s == "" {
		return defaultLimit, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 1 || n > maxLimit {
		return 0, fmt.Errorf("limit must be an integer between 1 and %d", maxLimit)
	}
	return n, nil
}

// parseTimestamp accepts RFC 3339 UTC with a Z suffix and at most nine
// fractional digits, within the range of int64 nanoseconds since 1970.
// Sample timestamp : 2026-06-15T14:12:00.123456789Z, 2026-06-15 14:12:00Z, 2026-06-15t14:12:00.123Z
func parseTimestamp(name, s string) (time.Time, error) {
	invalid := fmt.Errorf("%s must be an RFC 3339 UTC timestamp ending in Z with at most 9 fractional digits", name)
	if !strings.HasSuffix(s, "Z") {
		return time.Time{}, invalid
	}
	// time.Parse silently truncates digits beyond the ninth.
	if i := strings.IndexByte(s, '.'); i >= 0 && len(s)-i-2 > 9 {
		return time.Time{}, invalid
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, invalid
	}
	if !time.Unix(0, t.UnixNano()).Equal(t) {
		return time.Time{}, fmt.Errorf("%s is out of range", name)
	}
	return t.UTC(), nil
}

func checkSourceURI(s string) error {
	if s == "" {
		return errors.New("source_uri is required")
	}
	if len(s) > maxSourceURILength {
		return fmt.Errorf("source_uri must be at most %d characters", maxSourceURILength)
	}
	u, err := url.Parse(s)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return errors.New("source_uri must be an absolute URI")
	}
	if u.User != nil {
		return errors.New("source_uri must not contain credentials")
	}
	return nil
}

// checkBufferLength validates a length in whole seconds against the
// configured bounds.
func checkBufferLength(seconds int) error {
	minSeconds, maxSeconds := int(config.MinBufferLength/time.Second), int(config.MaxBufferLength/time.Second)
	if seconds < minSeconds || seconds > maxSeconds {
		return fmt.Errorf("buffer_length must be between %d and %d seconds", minSeconds, maxSeconds)
	}
	return nil
}

// parseRecordingFilter converts the query to a filter and reports every invalid
// parameter together. The error_code is invalid_timestamp when only
// timestamps are invalid, otherwise invalid_request.
func parseRecordingFilter(query RecordingQuery) (model.RecordingFilter, error) {
	f := model.RecordingFilter{
		SensorID: query.SensorID,
		StreamID: query.StreamID,
		State:    query.State,
		Cursor:   query.Cursor,
	}
	var requestErrs, timestampErrs []error
	for _, id := range []struct{ name, value string }{{"sensor_id", f.SensorID}, {"stream_id", f.StreamID}} {
		if id.value == "" {
			continue
		}
		if err := CheckID(id.name, id.value); err != nil {
			requestErrs = append(requestErrs, err)
		}
	}
	for _, ts := range []struct {
		name, value string
		dst         *time.Time
	}{{"start_ts", query.StartTS, &f.StartTS}, {"end_ts", query.EndTS, &f.EndTS}, {"expiry_ts", query.ExpiryTS, &f.ExpiryTS}} {
		if ts.value == "" {
			continue
		}
		t, err := parseTimestamp(ts.name, ts.value)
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
	if md := query.Metadata; len(md) > 0 {
		f.Metadata = make(map[string]any, len(md))
		for k, v := range md {
			f.Metadata[k] = v
		}
	}
	limit, err := parseLimit(query.Limit)
	if err != nil {
		requestErrs = append(requestErrs, err)
	}
	f.Limit = limit
	if len(requestErrs) > 0 {
		return f, invalidRequest(errors.Join(append(requestErrs, timestampErrs...)...))
	}
	if len(timestampErrs) > 0 {
		return f, badRequest("invalid_timestamp", errors.Join(timestampErrs...))
	}
	return f, nil
}

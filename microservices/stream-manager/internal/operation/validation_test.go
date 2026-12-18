// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package operation

import (
	"errors"
	"net/http"
	"testing"
)

func TestCheckIDAcceptsBase64URLPrefix(t *testing.T) {
	for _, value := range []string{"_RClKSovSHSUbIf_hlnCIw", "-RClKSovSHSUbIf_hlnCIw", "str-_RClKSovSHSUbIf_hlnCIw"} {
		if err := CheckID("recording-id", value); err != nil {
			t.Fatalf("rejected resource ID %q: %v", value, err)
		}
	}
	for _, value := range []string{"_sensor", "-sensor", ".sensor"} {
		if err := CheckID("sensor_id", value); err == nil {
			t.Fatalf("accepted invalid sensor ID %q", value)
		}
	}
}

func TestParseRecordingFilterReportsAllErrors(t *testing.T) {
	for _, tc := range []struct {
		name         string
		query        RecordingQuery
		code, detail string
	}{
		{"valid", RecordingQuery{SensorID: "cam", StartTS: "2026-01-01T00:00:00Z", Limit: "5"}, "", ""},
		{
			"timestamps only", RecordingQuery{StartTS: "bad", EndTS: "bad"}, "invalid_timestamp",
			"start_ts must be an RFC 3339 UTC timestamp ending in Z with at most 9 fractional digits\n" +
				"end_ts must be an RFC 3339 UTC timestamp ending in Z with at most 9 fractional digits",
		},
		{
			"reversed window", RecordingQuery{StartTS: "2026-01-02T00:00:00Z", EndTS: "2026-01-01T00:00:00Z"}, "invalid_timestamp",
			"end_ts must be later than start_ts",
		},
		{
			"mixed", RecordingQuery{StreamID: ".bad", State: "done", Limit: "0", ExpiryTS: "bad"}, "invalid_request",
			"stream_id must be 1-128 characters matching ^[A-Za-z0-9_-][A-Za-z0-9._:-]*$\n" +
				"state must be one of recording, finalizing, ready, failed\n" +
				"limit must be an integer between 1 and 100\n" +
				"expiry_ts must be an RFC 3339 UTC timestamp ending in Z with at most 9 fractional digits",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseRecordingFilter(tc.query)
			var opErr StreamManError
			if err != nil && (!errors.As(err, &opErr) || opErr.Status != http.StatusBadRequest) {
				t.Fatalf("got %v, want a 400 StreamManError", err)
			}
			if opErr.ErrorCode != tc.code || opErr.ErrorDetail != tc.detail {
				t.Fatalf("got code %q detail %q, want %q %q", opErr.ErrorCode, opErr.ErrorDetail, tc.code, tc.detail)
			}
		})
	}
}

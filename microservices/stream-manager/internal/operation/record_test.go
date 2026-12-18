// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package operation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/record"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/storage"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/stream"
)

func errorJSON(status int, code, detail string) string {
	return fmt.Sprintf(`{"status":%d,"error_code":%q,"error_detail":%q}`, status, code, detail)
}

// assertErrorJSON checks that err is a StreamManError with the given JSON body.
func assertErrorJSON(t *testing.T, err error, wantBody string) {
	t.Helper()
	var opErr StreamManError
	if !errors.As(err, &opErr) {
		t.Fatalf("got %v, want a StreamManError", err)
	}
	body, marshalErr := json.Marshal(opErr)
	if marshalErr != nil || string(body) != wantBody {
		t.Fatalf("got %s, want %s", body, wantBody)
	}
}

func TestRecordErrors(t *testing.T) {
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
			assertErrorJSON(t, fromRecordError(tc.err), tc.wantBody)
		})
	}
}

func TestRecordsRejectMalformedID(t *testing.T) {
	records := Records{} // a nil record.Service panics if the ID check is skipped
	notFound := errorJSON(404, "recording_not_found", "recording not found")
	for _, id := range []string{"", ".bad", "has space", "a/b"} {
		_, err := records.Get(context.Background(), id)
		assertErrorJSON(t, err, notFound)
		_, err = records.Delete(context.Background(), id)
		assertErrorJSON(t, err, notFound)
		_, _, err = records.Stop(context.Background(), RecordStopRequest{RecordingID: id})
		var opErr StreamManError
		if !errors.As(err, &opErr) || opErr.Status != 400 || opErr.ErrorCode != "invalid_request" {
			t.Fatalf("Stop(%q): got %v, want 400 invalid_request", id, err)
		}
	}
}

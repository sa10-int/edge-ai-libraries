// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package operation

import (
	"context"
	"errors"
	"net/http"
	"testing"
)

func TestStreamsRejectMalformedID(t *testing.T) {
	streams := Streams{} // a nil Bufferer panics if the ID check is skipped
	length := 60
	for name, call := range map[string]func(id string) error{
		"get":    func(id string) error { _, err := streams.Get(context.Background(), id); return err },
		"delete": func(id string) error { _, err := streams.Delete(context.Background(), id); return err },
		"update buffer": func(id string) error {
			_, err := streams.UpdateBuffer(context.Background(), id, StreamUpdateBufferRequest{BufferLength: &length})
			return err
		},
	} {
		for _, id := range []string{"", ".bad", "has space", "a/b"} {
			var opErr StreamManError
			if err := call(id); !errors.As(err, &opErr) || opErr.Status != http.StatusNotFound || opErr.ErrorCode != "stream_not_found" {
				t.Fatalf("%s(%q): got %v, want 404 stream_not_found", name, id, err)
			}
		}
	}
}

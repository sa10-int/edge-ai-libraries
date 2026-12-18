// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package operation

import (
	"context"
	"testing"
)

func TestRetrievalsRejectMalformedID(t *testing.T) {
	retrievals := Retrievals{} // a nil Retriever panics if the ID check is skipped
	notFound := errorJSON(404, "recording_not_found", "recording not found")
	for _, id := range []string{"", ".bad", "has space", "a/b"} {
		_, err := retrievals.Frame(context.Background(), FrameRequest{RecordingID: id, Timestamp: "2026-06-15T14:12:01Z", Format: "jpeg", Match: "nearest"})
		assertErrorJSON(t, err, notFound)
		_, err = retrievals.Clip(context.Background(), ClipRequest{RecordingID: id, StartTS: "2026-06-15T14:12:01Z", Duration: "1", Format: "mp4"})
		assertErrorJSON(t, err, notFound)
		for _, name := range []string{"frame-1.jpeg", "clip-1-2.mp4"} {
			_, _, err = retrievals.OpenMedia(context.Background(), id, name)
			assertErrorJSON(t, err, notFound)
		}
	}
}

func TestRetrievalsRequireExplicitDefaults(t *testing.T) {
	retrievals := Retrievals{}
	const id = "1f0d3c1e-2b9a-4e43-9f0e-6a3c5b1d2e7f"
	_, err := retrievals.Frame(context.Background(), FrameRequest{RecordingID: id, Timestamp: "2026-06-15T14:12:01Z", Match: "nearest"})
	assertErrorJSON(t, err, errorJSON(400, "invalid_request", "format must be jpeg or png"))
	_, err = retrievals.Frame(context.Background(), FrameRequest{RecordingID: id, Timestamp: "2026-06-15T14:12:01Z", Format: "png"})
	assertErrorJSON(t, err, errorJSON(400, "invalid_request", "match must be nearest or exact"))
	_, err = retrievals.Clip(context.Background(), ClipRequest{RecordingID: id, StartTS: "2026-06-15T14:12:01Z", Duration: "1"})
	assertErrorJSON(t, err, errorJSON(400, "invalid_request", "format must be mp4"))
}

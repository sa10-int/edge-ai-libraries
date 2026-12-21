// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package mcp

// instructions is the text the server sends on initialize. The read-only text
// does not name write tools, so a small model does not look for them.
func instructions(readOnly bool) string {
	const times = "All times are RFC 3339 UTC, for example 2026-06-15T14:12:01Z."
	if readOnly {
		return "Stream Manager buffers RTSP video streams. This server is read-only.\n" +
			"Call sm_get_status to get the server time.\n" +
			"Call sm_list_streams to see the attached streams and their stream_id values.\n" +
			"Call sm_get_stream with a stream_id to see the state of one stream.\n" +
			times
	}
	return "Stream Manager buffers RTSP video streams.\n" +
		"Call sm_get_status to get the server time.\n" +
		"Call sm_list_streams to see the attached streams and their stream_id values.\n" +
		"Call sm_create_stream with a sensor_id and an RTSP source_uri to attach a camera. Then call sm_get_stream to check its state.\n" +
		"Call sm_update_stream_buffer to change the buffer length of a stream.\n" +
		"Call sm_delete_stream to detach a stream.\n" +
		times
}

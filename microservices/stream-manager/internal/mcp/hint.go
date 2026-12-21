// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package mcp

import "strings"

// hint returns the next step for an error code. It names a tool only when the
// server registered that tool, so a read-only server never suggests a write tool.
func (reg *registry) hint(tool, code string) string {
	switch code {
	case "invalid_request", "invalid_timestamp":
		return "Correct the arguments as the error detail says, then call the tool again."
	case "stream_not_found":
		return "Call sm_list_streams to get a valid stream_id."
	case "stream_exists":
		return "This source is already attached for this sensor_id. Call sm_list_streams to find the stream."
	case "not_ntp_synced":
		return reg.join("The camera clock is not NTP synchronized. Fix the camera clock, then attach the stream again.",
			reg.ifRegistered("sm_delete_stream", "Call sm_delete_stream first if the failed stream still exists."))
	case "active_dependency":
		return reg.join("Another operation still uses this stream. End it, then try again.",
			reg.ifRegistered("sm_stop_recording", "Call sm_list_records to find the recording and sm_stop_recording to stop it."))
	case "unsupported_media":
		return "Use an rtsp:// or rtsps:// source_uri that carries H.264 or H.265 video."
	case "capacity_exhausted":
		return reg.join("Stream Manager has no more buffer storage. Use a smaller buffer_length.",
			reg.ifRegistered("sm_delete_stream", "Or call sm_delete_stream for a stream that you no longer need."))
	case "internal_error":
		return "Try again later. If the error continues, ask an operator to check the Stream Manager log."
	}
	return ""
}

// ifRegistered returns text when the server registered all of the tools it names.
func (reg *registry) ifRegistered(tool, text string) string {
	if reg.tools[tool] {
		return text
	}
	return ""
}

func (reg *registry) join(parts ...string) string {
	var kept []string
	for _, part := range parts {
		if part != "" {
			kept = append(kept, part)
		}
	}
	return strings.Join(kept, " ")
}

// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package mcp

import (
	"context"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/operation"
)

type createStreamInput struct {
	SensorID     string `json:"sensor_id" jsonschema:"name of the camera or sensor, for example cam-lobby"`
	SourceURI    string `json:"source_uri" jsonschema:"RTSP or RTSPS URL of the camera video, without a user name or password"`
	BufferLength *int   `json:"buffer_length,omitempty" jsonschema:"buffer length in seconds, from 5 to 300. Leave out to use the server default"`
}

type streamIDInput struct {
	StreamID string `json:"stream_id" jsonschema:"stream_id from sm_list_streams or sm_create_stream"`
}

type updateStreamBufferInput struct {
	StreamID     string `json:"stream_id" jsonschema:"stream_id from sm_list_streams or sm_create_stream"`
	BufferLength int    `json:"buffer_length" jsonschema:"new buffer length in seconds, from 5 to 300"`
}

func (reg *registry) addStreamTools() {
	readOnly := &mcpsdk.ToolAnnotations{ReadOnlyHint: true}
	addsData := &mcpsdk.ToolAnnotations{DestructiveHint: ptr(false)}

	addTool(reg, &mcpsdk.Tool{
		Name: "sm_create_stream",
		Description: "Attach an RTSP camera and keep a rolling buffer of its video. Returns the stream_id. " +
			"The stream starts in state connecting. Call sm_get_stream until it is buffering. " +
			"If it becomes failed, the camera is not reachable: call sm_delete_stream, correct the source_uri, and create the stream again.",
		Annotations: addsData,
	}, func(ctx context.Context, in createStreamInput) (operation.StreamResponse, error) {
		return reg.streams.Create(ctx, operation.StreamCreateRequest{
			SensorID: in.SensorID, SourceURI: in.SourceURI, BufferLength: in.BufferLength,
		})
	})

	addTool(reg, &mcpsdk.Tool{
		Name:        "sm_list_streams",
		Description: "List every attached stream with its stream_id, sensor_id, state and buffer range. Use it to find a stream_id.",
		Annotations: readOnly,
	}, func(ctx context.Context, _ struct{}) (operation.StreamPageResponse, error) {
		return reg.streams.List(ctx)
	})

	addTool(reg, &mcpsdk.Tool{
		Name: "sm_get_stream",
		Description: "Get one stream: its state (connecting, buffering or failed), the time range that its buffer holds and its frame rate. " +
			"Takes a stream_id from sm_list_streams.",
		Annotations: readOnly,
	}, func(ctx context.Context, in streamIDInput) (operation.StreamResponse, error) {
		return reg.streams.Get(ctx, in.StreamID)
	})

	addTool(reg, &mcpsdk.Tool{
		Name:        "sm_update_stream_buffer",
		Description: "Change the buffer length of a stream, in seconds. A longer buffer keeps more video from before a recording starts.",
		Annotations: addsData,
	}, func(ctx context.Context, in updateStreamBufferInput) (operation.StreamResponse, error) {
		return reg.streams.UpdateBuffer(ctx, in.StreamID, operation.StreamUpdateBufferRequest{BufferLength: &in.BufferLength})
	})

	addTool(reg, &mcpsdk.Tool{
		Name: "sm_delete_stream",
		Description: "Detach a stream and delete its buffer. This fails while a recording uses the stream. " +
			"Stop the recording first.",
		Annotations: &mcpsdk.ToolAnnotations{DestructiveHint: ptr(true)},
	}, func(ctx context.Context, in streamIDInput) (operation.DeletionResponse, error) {
		return reg.streams.Delete(ctx, in.StreamID)
	})
}

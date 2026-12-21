// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package mcp

import (
	"encoding/json"
	"errors"
	"log/slog"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/operation"
)

// toolError is the JSON text a failed tool call returns. The first two fields
// are the REST error fields. The hint tells the model what to do next.
type toolError struct {
	ErrorCode   string `json:"error_code"`
	ErrorDetail string `json:"error_detail"`
	Hint        string `json:"hint,omitempty"`
}

// errorResult builds the tool result for a failed operation. It also returns
// the error code for the call log. An error that is not a StreamManError
// becomes internal_error, and its text stays in the server log.
func (reg *registry) errorResult(tool string, err error) (*mcpsdk.CallToolResult, string) {
	var opErr operation.StreamManError
	if !errors.As(err, &opErr) || opErr.Status == 0 {
		slog.Error("mcp tool returned an unmapped error", "tool", tool, "error", err)
		opErr = operation.InternalError()
	}
	body, err := json.Marshal(toolError{
		ErrorCode:   opErr.ErrorCode,
		ErrorDetail: opErr.ErrorDetail,
		Hint:        reg.hint(tool, opErr.ErrorCode),
	})
	if err != nil {
		slog.Error("mcp tool error encoding failed", "tool", tool, "error", err)
		body = []byte(`{"error_code":"internal_error","error_detail":"internal error"}`)
	}
	return &mcpsdk.CallToolResult{
		IsError: true,
		Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: string(body)}},
	}, opErr.ErrorCode
}

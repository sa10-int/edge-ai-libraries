// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package mcp

import (
	"context"
	"time"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

type statusOutput struct {
	Status      string `json:"status"`
	Version     string `json:"version"`
	BuildNumber string `json:"build_number"`
	BuildDate   string `json:"build_date"`
	ServerTime  string `json:"server_time" jsonschema:"current server time, RFC 3339 UTC"`
}

func (reg *registry) addStatusTool() {
	addTool(reg, &mcpsdk.Tool{
		Name:        "sm_get_status",
		Description: "Check that Stream Manager runs. Returns its version and the current server time. Use the server time to turn a relative window such as \"the last hour\" into RFC 3339 timestamps.",
		Annotations: &mcpsdk.ToolAnnotations{ReadOnlyHint: true},
	}, func(context.Context, struct{}) (statusOutput, error) {
		return statusOutput{
			Status:      "ok",
			Version:     reg.opts.Version,
			BuildNumber: reg.opts.BuildNumber,
			BuildDate:   reg.opts.BuildDate,
			ServerTime:  reg.now().UTC().Format(time.RFC3339),
		}, nil
	})
}

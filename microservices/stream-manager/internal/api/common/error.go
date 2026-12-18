// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package common

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/operation"
)

// WriteError aborts the request with a StreamManError JSON body.
func WriteError(c *gin.Context, status int, code, detail string) {
	c.AbortWithStatusJSON(status, operation.StreamManError{Status: status, ErrorCode: code, ErrorDetail: detail})
}

// WriteOperationError aborts the request with the StreamManError returned by
// an operation, or with an internal error for any other error.
func WriteOperationError(c *gin.Context, err error) {
	var opErr operation.StreamManError
	if !errors.As(err, &opErr) || opErr.Status == 0 {
		slog.Error("operation returned an unmapped error", "error", err)
		opErr = operation.InternalError()
	}
	c.AbortWithStatusJSON(opErr.Status, opErr)
}

func WriteInternalError(c *gin.Context) {
	c.AbortWithStatusJSON(http.StatusInternalServerError, operation.InternalError())
}

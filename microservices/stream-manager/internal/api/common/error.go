// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package common

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/operation"
)

// WriteError aborts the request with a StreamManError JSON body.
func WriteError(c *gin.Context, status int, code, detail string) {
	c.AbortWithStatusJSON(status, operation.StreamManError{Status: status, ErrorCode: code, ErrorDetail: detail})
}

func WriteInternalError(c *gin.Context) {
	WriteError(c, http.StatusInternalServerError, "internal_error", "internal error")
}

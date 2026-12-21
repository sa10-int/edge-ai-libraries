// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

// MountMCP serves the MCP handler on /mcp. The route uses the middleware of the
// router, such as the body limit and panic recovery.
func MountMCP(router *gin.Engine, handler http.Handler) {
	router.Any("/mcp", gin.WrapH(handler))
}

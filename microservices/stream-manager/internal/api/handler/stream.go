// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package handler

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/api/common"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/operation"
)

// StreamHandler serves the Stream Attachment APIs.
type StreamHandler struct {
	Streams operation.Streams
}

// Create handles POST /streams.
func (h StreamHandler) Create(c *gin.Context) {
	var req operation.StreamCreateRequest
	if err := common.DecodeJSON(c, &req); err != nil {
		common.WriteError(c, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	response, err := h.Streams.Create(c.Request.Context(), req)
	if err != nil {
		common.WriteOperationError(c, err)
		return
	}
	c.Header("Location", "/v1/streams/"+response.StreamID)
	c.JSON(http.StatusCreated, response)
}

// List handles GET /streams.
func (h StreamHandler) List(c *gin.Context) {
	page, err := h.Streams.List(c.Request.Context())
	if err != nil {
		common.WriteOperationError(c, err)
		return
	}
	c.JSON(http.StatusOK, page)
}

// Get handles GET /streams/{stream-id}.
func (h StreamHandler) Get(c *gin.Context) {
	response, err := h.Streams.Get(c.Request.Context(), c.Param("stream-id"))
	if err != nil {
		common.WriteOperationError(c, err)
		return
	}
	c.JSON(http.StatusOK, response)
}

// Delete handles DELETE /streams/{stream-id}.
func (h StreamHandler) Delete(c *gin.Context) {
	deletion, err := h.Streams.Delete(c.Request.Context(), c.Param("stream-id"))
	if err != nil {
		common.WriteOperationError(c, err)
		return
	}
	c.JSON(http.StatusOK, deletion)
}

// UpdateBuffer handles PUT /streams/{stream-id}/buffer.
func (h StreamHandler) UpdateBuffer(c *gin.Context) {
	var req operation.StreamUpdateBufferRequest
	if err := common.DecodeJSON(c, &req); err != nil {
		common.WriteError(c, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	response, err := h.Streams.UpdateBuffer(c.Request.Context(), c.Param("stream-id"), req)
	if err != nil {
		common.WriteOperationError(c, err)
		return
	}
	c.JSON(http.StatusOK, response)
}

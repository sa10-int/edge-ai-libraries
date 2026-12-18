// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package handler

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/api/common"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/operation"
)

// RecordHandler serves the Recording Storage APIs.
type RecordHandler struct {
	Records operation.Records
}

// Start handles POST /records/start.
func (h RecordHandler) Start(c *gin.Context) {
	var req operation.RecordStartRequest
	if err := common.DecodeJSON(c, &req); err != nil {
		common.WriteError(c, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	response, err := h.Records.Start(c.Request.Context(), req)
	if err != nil {
		common.WriteOperationError(c, err)
		return
	}
	c.JSON(http.StatusCreated, response)
}

// Stop handles POST /records/stop.
func (h RecordHandler) Stop(c *gin.Context) {
	var req operation.RecordStopRequest
	if err := common.DecodeJSON(c, &req); err != nil {
		common.WriteError(c, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	response, accepted, err := h.Records.Stop(c.Request.Context(), req)
	if err != nil {
		common.WriteOperationError(c, err)
		return
	}
	status := http.StatusOK
	if accepted {
		status = http.StatusAccepted
	}
	c.JSON(status, response)
}

// List handles GET /records.
func (h RecordHandler) List(c *gin.Context) {
	page, err := h.Records.List(c.Request.Context(), operation.RecordingQuery{
		SensorID: c.Query("sensor_id"),
		StreamID: c.Query("stream_id"),
		State:    c.Query("state"),
		StartTS:  c.Query("start_ts"),
		EndTS:    c.Query("end_ts"),
		ExpiryTS: c.Query("expiry_ts"),
		Metadata: c.QueryMap("metadata"),
		Cursor:   c.Query("cursor"),
		Limit:    c.Query("limit"),
	})
	if err != nil {
		common.WriteOperationError(c, err)
		return
	}
	c.JSON(http.StatusOK, page)
}

// Get handles GET /records/{recording-id}.
func (h RecordHandler) Get(c *gin.Context) {
	response, err := h.Records.Get(c.Request.Context(), c.Param("recording-id"))
	if err != nil {
		common.WriteOperationError(c, err)
		return
	}
	c.JSON(http.StatusOK, response)
}

// Delete handles DELETE /records/{recording-id}.
func (h RecordHandler) Delete(c *gin.Context) {
	deletion, err := h.Records.Delete(c.Request.Context(), c.Param("recording-id"))
	if err != nil {
		common.WriteOperationError(c, err)
		return
	}
	c.JSON(http.StatusOK, deletion)
}

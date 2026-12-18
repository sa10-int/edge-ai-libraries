// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"github.com/gin-gonic/gin"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/api/common"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/api/handler"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/operation"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/record"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/retrieve"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/stream"
)

// NewRouter builds the HTTP engine with the API mounted under /v1. version,
// buildNumber, and buildDate are reported by the Service status API.
func NewRouter(buffers stream.Bufferer, recordings *record.Service, retriever retrieve.Retriever, version, buildNumber, buildDate string) *gin.Engine {
	router := gin.New()
	// adding global middlewares
	router.Use(gin.Logger(), common.Recovery(), common.BodyLimit())
	v1 := router.Group("/v1")

	statusHandler := handler.StatusHandler{Version: version, BuildNumber: buildNumber, BuildDate: buildDate}
	v1.GET("/status", statusHandler.Status)

	streamHandler := handler.StreamHandler{Streams: operation.Streams{Buffers: buffers}}
	streamRoutesWithID := v1.Group("/streams/:stream-id", common.RequireID("stream-id", "stream_not_found", "stream not found"))

	v1.POST("/streams", streamHandler.Create)
	v1.GET("/streams", streamHandler.List)
	streamRoutesWithID.GET("", streamHandler.Get)
	streamRoutesWithID.DELETE("", streamHandler.Delete)
	streamRoutesWithID.PUT("/buffer", streamHandler.UpdateBuffer)

	recordHandler := handler.RecordHandler{Records: operation.Records{Recordings: recordings}}
	recordRoutesWithID := v1.Group("/records/:recording-id", common.RequireID("recording-id", "recording_not_found", "recording not found"))

	v1.POST("/records/start", recordHandler.Start)
	v1.POST("/records/stop", recordHandler.Stop)
	v1.GET("/records", recordHandler.List)
	recordRoutesWithID.GET("", recordHandler.Get)
	recordRoutesWithID.DELETE("", recordHandler.Delete)

	retrieveHandler := handler.RetrieveHandler{Retrievals: operation.Retrievals{Retriever: retriever}}
	requireRecordingID := common.RequireID("recording-id", "recording_not_found", "recording not found")
	retrieveRoutesWithID := v1.Group("/retrieve/:recording-id", requireRecordingID)

	retrieveRoutesWithID.GET("/frame", retrieveHandler.Frame)
	retrieveRoutesWithID.GET("/clip", retrieveHandler.Clip)
	v1.GET("/media/:recording-id/:file", requireRecordingID, retrieveHandler.Media)

	// Serving Swagger UI
	router.GET("/docs/v1/*any", handler.ServeSwaggerUI)

	return router
}

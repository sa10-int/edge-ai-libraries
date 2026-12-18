// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package handler

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/api/common"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/operation"
	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/retrieve"
)

// retrieveWriteTimeout replaces the server write timeout on retrieve requests
const retrieveWriteTimeout = 15 * time.Minute

// RetrieveHandler serves the frame, clip, and media APIs.
type RetrieveHandler struct {
	Retrievals operation.Retrievals
}

func (h RetrieveHandler) Frame(c *gin.Context) {
	req := operation.FrameRequest{
		RecordingID: c.Param("recording-id"),
		Timestamp:   c.Query("timestamp"),
		Format:      c.DefaultQuery("format", "jpeg"),
		Match:       c.DefaultQuery("match", "nearest"),
	}
	if err := req.Validate(); err != nil {
		common.WriteOperationError(c, err)
		return
	}
	offers := []string{gin.MIMEJSON, "image/jpeg", "image/png"}
	if _, explicit := c.GetQuery("format"); explicit {
		offers = []string{gin.MIMEJSON, "image/" + req.Format}
	}
	selected, ok := negotiate(c, offers...)
	if !ok {
		return
	}
	asJSON := selected == gin.MIMEJSON
	if !asJSON {
		req.Format = strings.TrimPrefix(selected, "image/")
	}
	extendWriteDeadline(c)
	media, err := h.Retrievals.Frame(c.Request.Context(), req)
	if err != nil {
		writeRetrieveError(c, err)
		return
	}
	h.respond(c, media, asJSON)
}

func (h RetrieveHandler) Clip(c *gin.Context) {
	req := operation.ClipRequest{
		RecordingID: c.Param("recording-id"),
		StartTS:     c.Query("start_ts"),
		Duration:    c.Query("duration"),
		Format:      c.DefaultQuery("format", "mp4"),
	}
	if err := req.Validate(); err != nil {
		common.WriteOperationError(c, err)
		return
	}
	selected, ok := negotiate(c, gin.MIMEJSON, "video/mp4")
	if !ok {
		return
	}
	extendWriteDeadline(c)
	media, err := h.Retrievals.Clip(c.Request.Context(), req)
	if err != nil {
		writeRetrieveError(c, err)
		return
	}
	h.respond(c, media, selected == gin.MIMEJSON)
}

// Media handles GET /media/{recording-id}/{file}, serving a frame or clip
// until its expiry_ts.
func (h RetrieveHandler) Media(c *gin.Context) {
	extendWriteDeadline(c)
	file, info, err := h.Retrievals.OpenMedia(c.Request.Context(), c.Param("recording-id"), c.Param("file"))
	if err != nil {
		writeRetrieveError(c, err)
		return
	}
	defer closeMedia(file)
	serveMedia(c, file, info)
}

// respond writes media as a MediaResult or as its bytes.
func (h RetrieveHandler) respond(c *gin.Context, media retrieve.Media, asJSON bool) {
	c.Header("X-Frame-Timestamp", media.Result.StartTS.UTC().Format(time.RFC3339Nano))
	c.Header("X-Exact-Match", strconv.FormatBool(media.ExactMatch))
	if asJSON {
		c.Header("Cache-Control", "no-store")
		c.JSON(http.StatusOK, media.Result)
		return
	}
	file, info, err := h.Retrievals.OpenMedia(c.Request.Context(), media.Result.RecordingID, media.Name)
	if err != nil {
		writeRetrieveError(c, err)
		return
	}
	defer closeMedia(file)
	serveMedia(c, file, info)
}

func negotiate(c *gin.Context, offers ...string) (string, bool) {
	c.Writer.Header().Add("Vary", "Accept")
	header := strings.Join(c.Request.Header.Values("Accept"), ",")
	if strings.TrimSpace(header) == "" {
		return offers[0], true
	}
	ranges := strings.Split(header, ",")
	if len(header) <= 8192 && len(ranges) <= 64 {
		for _, offer := range offers {
			for _, accepted := range ranges {
				accepted = strings.ToLower(strings.TrimSpace(accepted))
				if accepted == offer || accepted == "*/*" ||
					(strings.HasSuffix(accepted, "/*") && strings.HasPrefix(offer, strings.TrimSuffix(accepted, "*"))) {
					return offer, true
				}
			}
		}
	}
	common.WriteError(c, http.StatusNotAcceptable, "not_acceptable", "the Accept header allows none of the available media types")
	return "", false
}

func serveMedia(c *gin.Context, file *os.File, info retrieve.MediaFile) {
	c.Header("Content-Type", info.ContentType)
	if info.ExpiryTS == nil {
		c.Header("Cache-Control", "private, no-cache")
	} else {
		maxAge := max(int64(time.Until(*info.ExpiryTS)/time.Second), 0)
		c.Header("Cache-Control", "private, max-age="+strconv.FormatInt(maxAge, 10))
		c.Header("Expires", info.ExpiryTS.UTC().Format(http.TimeFormat))
	}
	c.Header("X-Content-Type-Options", "nosniff")
	http.ServeContent(c.Writer, c.Request, "", time.Time{}, file)
}

func closeMedia(file *os.File) {
	if err := file.Close(); err != nil {
		slog.Warn("closing retrieve media failed", "error", err)
	}
}

// extendWriteDeadline lifts the server write timeout for this request.
func extendWriteDeadline(c *gin.Context) {
	err := http.NewResponseController(c.Writer).SetWriteDeadline(time.Now().Add(retrieveWriteTimeout))
	if err != nil && !errors.Is(err, http.ErrNotSupported) {
		slog.Warn("extending retrieve write deadline failed", "error", err)
	}
}

// writeRetrieveError writes the mapped error, or only aborts when the client cancelled the request.
func writeRetrieveError(c *gin.Context, err error) {
	if errors.Is(err, context.Canceled) {
		c.Abort()
		return
	}
	common.WriteOperationError(c, err)
}

// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package common

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/operation"
)

func TestWriteOperationError(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const internalErrorJSON = `{"status":500,"error_code":"internal_error","error_detail":"internal error"}`
	tests := []struct {
		name       string
		err        error
		wantStatus int
		wantBody   string
	}{
		{
			name:       "mapped error",
			err:        operation.StreamManError{Status: http.StatusNotFound, ErrorCode: "stream_not_found", ErrorDetail: "stream not found"},
			wantStatus: http.StatusNotFound,
			wantBody:   `{"status":404,"error_code":"stream_not_found","error_detail":"stream not found"}`,
		},
		{
			name:       "wrapped mapped error",
			err:        fmt.Errorf("context: %w", operation.StreamManError{Status: http.StatusConflict, ErrorCode: "stream_exists", ErrorDetail: "stream exists"}),
			wantStatus: http.StatusConflict,
			wantBody:   `{"status":409,"error_code":"stream_exists","error_detail":"stream exists"}`,
		},
		{
			name:       "unmapped error",
			err:        errors.New("disk failure at /var/lib/secret"),
			wantStatus: http.StatusInternalServerError,
			wantBody:   internalErrorJSON,
		},
		{
			name:       "mapped error without status",
			err:        operation.StreamManError{ErrorCode: "stream_not_found", ErrorDetail: "stream not found"},
			wantStatus: http.StatusInternalServerError,
			wantBody:   internalErrorJSON,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(recorder)

			WriteOperationError(c, tt.err)

			if !c.IsAborted() {
				t.Error("request is not aborted")
			}
			if recorder.Code != tt.wantStatus || recorder.Body.String() != tt.wantBody {
				t.Errorf("got %d %s, want %d %s", recorder.Code, recorder.Body, tt.wantStatus, tt.wantBody)
			}
		})
	}
}

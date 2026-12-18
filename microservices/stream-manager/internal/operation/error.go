// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package operation

import "net/http"

// StreamManError is the JSON envelope for every business-logic API failure.
type StreamManError struct {
	Status      int    `json:"status"`
	ErrorCode   string `json:"error_code"`
	ErrorDetail string `json:"error_detail"`
}

func (e StreamManError) Error() string { return e.ErrorDetail }

func InvalidRequest(err error) StreamManError {
	return badRequest("invalid_request", err)
}

func badRequest(code string, err error) StreamManError {
	return StreamManError{Status: http.StatusBadRequest, ErrorCode: code, ErrorDetail: err.Error()}
}

func InternalError() StreamManError {
	return StreamManError{Status: http.StatusInternalServerError, ErrorCode: "internal_error", ErrorDetail: "internal error"}
}

// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package operation

// StreamManError is the JSON envelope for every business-logic API failure.
type StreamManError struct {
	Status      int    `json:"status"`
	ErrorCode   string `json:"error_code"`
	ErrorDetail string `json:"error_detail"`
}

func (e StreamManError) Error() string { return e.ErrorDetail }

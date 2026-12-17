// SPDX-FileCopyrightText: Copyright (C) 2026 Intel Corporation
// SPDX-License-Identifier: Apache-2.0

package operation

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/open-edge-platform/edge-ai-libraries/microservices/stream-manager/internal/config"
)

const (
	maxSourceURILength = 2048
	defaultLimit       = 20
	maxLimit           = 100
	maxIDLength        = 128
)

var (
	idPattern       = regexp.MustCompile(`^[A-Za-z0-9_-][A-Za-z0-9._:-]*$`)
	sensorIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]*$`)
)

func CheckID(name, id string) error {
	if id == "" {
		return fmt.Errorf("%s is required", name)
	}
	pattern := idPattern
	if name == "sensor_id" {
		pattern = sensorIDPattern
	}
	if len(id) > maxIDLength || !pattern.MatchString(id) {
		return fmt.Errorf("%s must be 1-%d characters matching %s", name, maxIDLength, pattern)
	}
	return nil
}

func ParseLimit(s string) (int, error) {
	if s == "" {
		return defaultLimit, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 1 || n > maxLimit {
		return 0, fmt.Errorf("limit must be an integer between 1 and %d", maxLimit)
	}
	return n, nil
}

// ParseTimestamp accepts RFC 3339 UTC with a Z suffix and at most nine
// fractional digits, within the range of int64 nanoseconds since 1970.
// Sample timestamp : 2026-06-15T14:12:00.123456789Z, 2026-06-15 14:12:00Z, 2026-06-15t14:12:00.123Z
func ParseTimestamp(name, s string) (time.Time, error) {
	invalid := fmt.Errorf("%s must be an RFC 3339 UTC timestamp ending in Z with at most 9 fractional digits", name)
	if !strings.HasSuffix(s, "Z") {
		return time.Time{}, invalid
	}
	// time.Parse silently truncates digits beyond the ninth.
	if i := strings.IndexByte(s, '.'); i >= 0 && len(s)-i-2 > 9 {
		return time.Time{}, invalid
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, invalid
	}
	if !time.Unix(0, t.UnixNano()).Equal(t) {
		return time.Time{}, fmt.Errorf("%s is out of range", name)
	}
	return t.UTC(), nil
}

func CheckSourceURI(s string) error {
	if s == "" {
		return errors.New("source_uri is required")
	}
	if len(s) > maxSourceURILength {
		return fmt.Errorf("source_uri must be at most %d characters", maxSourceURILength)
	}
	u, err := url.Parse(s)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return errors.New("source_uri must be an absolute URI")
	}
	if u.User != nil {
		return errors.New("source_uri must not contain credentials")
	}
	return nil
}

// CheckBufferLength validates a length in whole seconds against the
// configured bounds.
func CheckBufferLength(seconds int) error {
	minSeconds, maxSeconds := int(config.MinBufferLength/time.Second), int(config.MaxBufferLength/time.Second)
	if seconds < minSeconds || seconds > maxSeconds {
		return fmt.Errorf("buffer_length must be between %d and %d seconds", minSeconds, maxSeconds)
	}
	return nil
}

// Copyright 2026-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

package rest

import (
	"io"
	"net/http"
	"sync/atomic"

	"github.com/couchbase/sync_gateway/base"
)

// DefaultMaxRequestSize is the default for api.max_request_size, in bytes. The largest item Sync Gateway stores is
// 20 MiB (a document or an attachment), so this leaves room for a max size document sent with a max size attachment
// inline as base64 (about 27 MiB), plus the JSON around them.
const DefaultMaxRequestSize int64 = 64 * 1024 * 1024

// maxRequestSize returns the maximum size of a request body in bytes, or 0 for no limit.
func (c *APIConfig) maxRequestSize() int64 {
	if c.MaxRequestSize == nil {
		return DefaultMaxRequestSize
	}
	return *c.MaxRequestSize
}

// requestTooLargeError is returned when a request body is larger than maxSize bytes.
func requestTooLargeError(maxSize int64) error {
	return base.HTTPErrorf(http.StatusRequestEntityTooLarge, "Request body is larger than the maximum of %d bytes set by api.max_request_size", maxSize)
}

// requestSizeLimit is the state of a size limit that is shared by the readers that enforce it, so that the handler
// can tell the limit was hit even when the code that read the body has wrapped or replaced the error.
type requestSizeLimit struct {
	maxSize  int64
	exceeded atomic.Bool
}

// limitedReadCloser returns an error after maxSize bytes have been read. Unlike io.LimitReader, it tells a body of
// exactly maxSize bytes apart from a bigger one, and reports the bigger one as an error instead of a silent EOF.
type limitedReadCloser struct {
	reader    io.ReadCloser
	remaining int64
	limit     *requestSizeLimit
}

// newLimitedReadCloser wraps reader so that reading more than limit.maxSize bytes from it fails with a 413 error. A
// nil reader, or a limit of 0 or less, returns reader unchanged.
func newLimitedReadCloser(reader io.ReadCloser, limit *requestSizeLimit) io.ReadCloser {
	if reader == nil || limit == nil || limit.maxSize <= 0 {
		return reader
	}
	return &limitedReadCloser{reader: reader, remaining: limit.maxSize, limit: limit}
}

func (l *limitedReadCloser) Read(p []byte) (int, error) {
	if l.remaining < 0 {
		return 0, requestTooLargeError(l.limit.maxSize)
	}
	// Ask for one byte more than is left, so that a body of exactly maxSize bytes ends with the reader's own EOF.
	if int64(len(p)) > l.remaining+1 {
		p = p[:l.remaining+1]
	}
	n, err := l.reader.Read(p)
	if int64(n) > l.remaining {
		n = int(l.remaining)
		l.remaining = -1
		l.limit.exceeded.Store(true)
		return n, requestTooLargeError(l.limit.maxSize)
	}
	l.remaining -= int64(n)
	return n, err
}

func (l *limitedReadCloser) Close() error {
	return l.reader.Close()
}

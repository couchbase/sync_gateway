// Copyright 2026-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

package rest

import (
	"compress/gzip"
	"io"
	"net/http"
	"sync/atomic"

	"github.com/couchbase/sync_gateway/base"
)

const (
	// DefaultMaxRequestSize is the default for api.max_request_size: no limit. A body sent without compression costs the
	// client as many bytes as it costs Sync Gateway, and a proxy in front of Sync Gateway can limit it. A default limit
	// would break clients that send large _bulk_docs requests today, so only an operator turns it on.
	DefaultMaxRequestSize int64 = 0

	// publicAuthMaxRequestSize limits the body of a route that anyone can call without credentials, such as
	// POST /{db}/_session. These bodies hold a name and password, or a token, so they are a few KB at most.
	publicAuthMaxRequestSize int64 = 1024 * 1024

	// gzipRatioFreeSize is how far gzip request bodies may decompress before gzipMaxRatio applies. It is the size of the
	// largest document or attachment Sync Gateway stores, so up to this size gzip costs no more than a plain request.
	gzipRatioFreeSize int64 = 20 * 1024 * 1024

	// gzipMaxRatio is how many times its compressed size a gzip request body may decompress to, past gzipRatioFreeSize.
	// JSON usually compresses 5 to 20 times, while a gzip bomb compresses about 1000 times. This stops a small body from
	// making Sync Gateway hold far more memory than the client sent.
	gzipMaxRatio int64 = 100
)

// maxRequestSize returns api.max_request_size in bytes, or 0 for no limit.
func (c *APIConfig) maxRequestSize() int64 {
	if c.MaxRequestSize == nil {
		return DefaultMaxRequestSize
	}
	return *c.MaxRequestSize
}

// requestSizeLimit holds the size limits for one request body. It is shared by every reader of the body, including each
// layer of gzip, so that the handler can tell a limit was hit even when the code that read the body has wrapped or
// replaced the error, and so that nested gzip (a gzip part inside a gzip body) can't multiply the allowed ratio.
type requestSizeLimit struct {
	// maxSize is the most bytes that may be read from the body as sent, and from each layer of gzip. 0 means no limit.
	maxSize int64
	// maxSizeSetting names the setting that set maxSize, for the error message. Empty if maxSize is fixed.
	maxSizeSetting string
	// wire counts the bytes of the body as sent, which the gzip ratio is checked against.
	wire *wireByteCounter
	// decompressedBytes counts the bytes read from every layer of gzip. The readers of one body are not used at the
	// same time, so this needs no lock.
	decompressedBytes int64
	// err is the first limit error, kept so that the handler can report it.
	err atomic.Pointer[base.HTTPError]
}

// fail records err as the reason the body was rejected, keeping the first one, and returns the recorded error.
func (l *requestSizeLimit) fail(err *base.HTTPError) *base.HTTPError {
	l.err.CompareAndSwap(nil, err)
	return l.err.Load()
}

// limitErr returns the error for a body that went past a limit, or nil if no limit was hit.
func (l *requestSizeLimit) limitErr() *base.HTTPError {
	if l == nil {
		return nil
	}
	return l.err.Load()
}

// tooLargeError is the error for a body larger than maxSize.
func (l *requestSizeLimit) tooLargeError() *base.HTTPError {
	if l.maxSizeSetting != "" {
		return base.HTTPErrorf(http.StatusRequestEntityTooLarge, "Request body is larger than the maximum of %d bytes set by %s", l.maxSize, l.maxSizeSetting)
	}
	return base.HTTPErrorf(http.StatusRequestEntityTooLarge, "Request body is larger than the maximum of %d bytes for this endpoint", l.maxSize)
}

// newGzipLimitReader returns a reader that decompresses input, sent with Content-Encoding: gzip, within the limits of
// limit. If limit is nil, input is treated as a whole body as sent, with only the gzip ratio limit.
func newGzipLimitReader(input io.Reader, limit *requestSizeLimit) (io.ReadCloser, error) {
	if limit == nil {
		wire := &wireByteCounter{reader: io.NopCloser(input)}
		limit = &requestSizeLimit{wire: wire}
		input = wire
	}
	gzipReader, err := gzip.NewReader(input)
	if err != nil {
		return nil, err
	}
	return &gzipLimitReader{reader: gzipReader, limit: limit}, nil
}

// gzipLimitReader stops a gzip stream once it decompresses past the limits of its request body.
type gzipLimitReader struct {
	reader io.ReadCloser
	limit  *requestSizeLimit
	// numBytes counts the bytes read from this gzip layer, which maxSize applies to.
	numBytes int64
}

func (g *gzipLimitReader) Read(p []byte) (int, error) {
	if err := g.limit.limitErr(); err != nil {
		return 0, err
	}
	n, err := g.reader.Read(p)
	// Bytes past a limit are not returned. A caller such as a JSON decoder may use the bytes that come with an error,
	// and could then finish reading a body that should have been rejected, without ever seeing the error.
	var limitErr *base.HTTPError
	if g.limit.maxSize > 0 && g.numBytes+int64(n) > g.limit.maxSize {
		n = int(g.limit.maxSize - g.numBytes)
		limitErr = g.limit.tooLargeError()
	}
	// The ratio is checked after the read, as decompressing may have read more of the body as sent.
	ratioBudget := max(gzipRatioFreeSize, gzipMaxRatio*g.limit.wire.numBytes) - g.limit.decompressedBytes
	if int64(n) > ratioBudget {
		n = int(max(ratioBudget, 0))
		if limitErr == nil {
			limitErr = base.HTTPErrorf(http.StatusRequestEntityTooLarge, "Request body decompresses to more than %d times its compressed size", gzipMaxRatio)
		}
	}
	g.numBytes += int64(n)
	g.limit.decompressedBytes += int64(n)
	if limitErr != nil {
		return n, g.limit.fail(limitErr)
	}
	return n, err
}

func (g *gzipLimitReader) Close() error {
	return g.reader.Close()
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
		return 0, l.limit.tooLargeError()
	}
	// Ask for one byte more than is left, so that a body of exactly maxSize bytes ends with the reader's own EOF.
	// Written as len(p)-1 so that a maxSize of math.MaxInt64 doesn't overflow.
	if int64(len(p))-1 > l.remaining {
		p = p[:l.remaining+1]
	}
	n, err := l.reader.Read(p)
	if int64(n) > l.remaining {
		n = int(l.remaining)
		l.remaining = -1
		return n, l.limit.fail(l.limit.tooLargeError())
	}
	l.remaining -= int64(n)
	return n, err
}

func (l *limitedReadCloser) Close() error {
	return l.reader.Close()
}

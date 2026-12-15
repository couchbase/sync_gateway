// Copyright 2023-Present Couchbase, Inc.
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

	"github.com/couchbase/sync_gateway/base"
)

type CountedRequestReader struct {
	numBytes int64
	reader   io.ReadCloser
	// wire is the body as sent by the client, before any decompression. GetBodyBytesCount drains this rather than
	// reader, so that counting an unread gzip body does not decompress it.
	wire     *wireByteCounter
	bodyRead bool
	// sizeLimit is the request size limit that the readers enforce, or nil if there is no limit.
	sizeLimit *requestSizeLimit
}

// wireByteCounter counts the bytes read from the body as sent, including any that a gzip reader has read ahead.
type wireByteCounter struct {
	reader   io.ReadCloser
	numBytes int64
}

func (w *wireByteCounter) Read(p []byte) (int, error) {
	n, err := w.reader.Read(p)
	w.numBytes += int64(n)
	return n, err
}

func (w *wireByteCounter) Close() error {
	return w.reader.Close()
}

// newLimitedReaderCounter returns a CountedRequestReader for a request body that fails with a 413 error once more than
// maxSize bytes are read, counting bytes after decompression for a gzip body. A maxSize of 0 or less means no limit.
func newLimitedReaderCounter(body io.ReadCloser, contentEncoding string, maxSize int64) (*CountedRequestReader, error) {
	sizeLimit := &requestSizeLimit{maxSize: maxSize}
	if body == nil {
		body = http.NoBody
	}
	// The body as sent is limited as well, so that draining it for the bytes read stat also stops at the limit.
	limitedBody := newLimitedReadCloser(body, sizeLimit)
	wire := &wireByteCounter{reader: limitedBody}
	switch contentEncoding {
	case "":
		c := &CountedRequestReader{reader: wire, wire: wire, sizeLimit: sizeLimit}
		return c, nil
	case "gzip":
		gzipReader, err := gzip.NewReader(wire)
		if err != nil {
			return nil, err
		}
		// A small gzip body can decompress to many times its size, so the decompressed bytes need their own limit.
		c := &CountedRequestReader{reader: newLimitedReadCloser(gzipReader, sizeLimit), wire: wire, sizeLimit: sizeLimit}
		return c, nil
	default:
		return nil, base.HTTPErrorf(http.StatusUnsupportedMediaType, "Unsupported Content-Encoding; use gzip")
	}
}

// sizeLimitExceeded returns true if a read of the body went past the request size limit.
func (c *CountedRequestReader) sizeLimitExceeded() bool {
	return c != nil && c.sizeLimit != nil && c.sizeLimit.exceeded.Load()
}

// Read overrides the Read method from io package that will add the number of bytes read to the CountedRequestReader struct for
// retrieval for the stat on the database
func (c *CountedRequestReader) Read(buf []byte) (int, error) {
	numBytesRead, err := c.reader.Read(buf)

	if !c.bodyRead {
		c.numBytes += int64(numBytesRead)
	}
	return numBytesRead, err
}

// GetBodyBytesCount will load the number of bytes read for the request from the CountedRequestReader struct. If count
// is 0 it's possible we haven't yet read the body, so the body as sent is read to count it. For a gzip body this counts
// the compressed bytes: decompressing a body that nothing will use costs CPU, and lets a small body count as a big one.
func (c *CountedRequestReader) GetBodyBytesCount() int64 {
	if c == nil {
		return 0
	}
	if c.numBytes == 0 && !c.bodyRead && c.wire != nil {
		_, _ = io.Copy(io.Discard, c.wire)
		c.numBytes = c.wire.numBytes
	}
	return c.numBytes
}

// Close to satisfy the interface
func (c *CountedRequestReader) Close() error {
	return c.reader.Close()
}

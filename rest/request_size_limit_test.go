// Copyright 2026-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

package rest

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"strings"
	"testing"

	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
)

// testMaxRequestSize is small so that tests can go past it without large allocations.
const testMaxRequestSize = 64 * 1024

func newRequestSizeLimitRestTester(t *testing.T, maxRequestSize int64) *RestTester {
	return NewRestTester(t, &RestTesterConfig{
		MutateStartupConfig: func(config *StartupConfig) {
			config.API.MaxRequestSize = &maxRequestSize
		},
	})
}

func gzipBytes(t *testing.T, data []byte) []byte {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	_, err := gz.Write(data)
	require.NoError(t, err)
	require.NoError(t, gz.Close())
	return buf.Bytes()
}

// sessionBody returns a login body whose name is nameLength bytes long.
func sessionBody(nameLength int) []byte {
	return []byte(`{"name":"` + strings.Repeat("a", nameLength) + `","password":"x"}`)
}

// TestRequestSizeLimitGzipSession checks that a small gzip body that decompresses past the limit is stopped with 413 on
// the session endpoint, which reads the body before it checks any credentials.
func TestRequestSizeLimitGzipSession(t *testing.T) {
	rt := newRequestSizeLimitRestTester(t, testMaxRequestSize)
	defer rt.Close()

	compressed := gzipBytes(t, sessionBody(16*testMaxRequestSize))
	require.Less(t, len(compressed), testMaxRequestSize/10, "compressed body should be far smaller than the limit")

	for _, unknownLength := range []bool{false, true} {
		rq := Request(http.MethodPost, "/"+rt.GetDatabase().Name+"/_session", string(compressed))
		rq.Header.Set("Content-Type", "application/json")
		rq.Header.Set("Content-Encoding", "gzip")
		if unknownLength {
			rq.ContentLength = -1
		}
		resp := rt.Send(rq)
		RequireStatus(t, resp, http.StatusRequestEntityTooLarge)
		assert.Contains(t, resp.Body.String(), "api.max_request_size")
	}

	// A gzip body that fits after decompression still gets to the credential check.
	rq := Request(http.MethodPost, "/"+rt.GetDatabase().Name+"/_session", string(gzipBytes(t, sessionBody(testMaxRequestSize/2))))
	rq.Header.Set("Content-Type", "application/json")
	rq.Header.Set("Content-Encoding", "gzip")
	RequireStatus(t, rt.Send(rq), http.StatusUnauthorized)
}

// TestRequestSizeLimitPlainBody checks the limit on a body sent without compression, with and without a Content-Length.
func TestRequestSizeLimitPlainBody(t *testing.T) {
	rt := newRequestSizeLimitRestTester(t, testMaxRequestSize)
	defer rt.Close()

	for _, unknownLength := range []bool{false, true} {
		rq := Request(http.MethodPost, "/"+rt.GetDatabase().Name+"/_session", string(sessionBody(testMaxRequestSize)))
		rq.Header.Set("Content-Type", "application/json")
		if unknownLength {
			rq.ContentLength = -1
		}
		RequireStatus(t, rt.Send(rq), http.StatusRequestEntityTooLarge)
	}

	// The limit applies to the admin port too, including where the handler wraps read errors as bad JSON.
	resp := rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/bigdoc", `{"a":"`+strings.Repeat("a", testMaxRequestSize)+`"}`)
	RequireStatus(t, resp, http.StatusRequestEntityTooLarge)

	// A body under the limit works.
	resp = rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/doc", `{"a":"`+strings.Repeat("a", testMaxRequestSize/2)+`"}`)
	RequireStatus(t, resp, http.StatusCreated)
}

// TestRequestSizeLimitMultipartGzipPart checks that a gzip JSON part of a multipart document is limited after
// decompression, even though the whole body as sent is under the limit.
func TestRequestSizeLimitMultipartGzipPart(t *testing.T) {
	rt := newRequestSizeLimitRestTester(t, testMaxRequestSize)
	defer rt.Close()

	multipartBody := func(docJSON []byte) (body []byte, contentType string) {
		var buf bytes.Buffer
		writer := multipart.NewWriter(&buf)
		part, err := writer.CreatePart(textproto.MIMEHeader{
			"Content-Type":     {"application/json"},
			"Content-Encoding": {"gzip"},
		})
		require.NoError(t, err)
		_, err = part.Write(gzipBytes(t, docJSON))
		require.NoError(t, err)
		require.NoError(t, writer.Close())
		return buf.Bytes(), "multipart/related; boundary=" + writer.Boundary()
	}

	body, contentType := multipartBody([]byte(`{"a":"` + strings.Repeat("a", 16*testMaxRequestSize) + `"}`))
	require.Less(t, len(body), testMaxRequestSize/10, "multipart body should be far smaller than the limit")
	resp := rt.SendAdminRequestWithHeaders(http.MethodPut, "/{{.keyspace}}/bigdoc", string(body), map[string]string{"Content-Type": contentType})
	RequireStatus(t, resp, http.StatusRequestEntityTooLarge)

	body, contentType = multipartBody([]byte(`{"a":"` + strings.Repeat("a", testMaxRequestSize/2) + `"}`))
	resp = rt.SendAdminRequestWithHeaders(http.MethodPut, "/{{.keyspace}}/doc", string(body), map[string]string{"Content-Type": contentType})
	RequireStatus(t, resp, http.StatusCreated)
}

// TestRequestSizeLimitAuthFailedGzipNotDecompressed checks that the bytes read stat for a request that fails
// authentication counts the gzip body as sent, without decompressing it.
func TestRequestSizeLimitAuthFailedGzipNotDecompressed(t *testing.T) {
	rt := newRequestSizeLimitRestTester(t, testMaxRequestSize)
	defer rt.Close()
	rt.CreateUser("alice", nil)

	compressed := gzipBytes(t, []byte(`{"docs":[{"a":"`+strings.Repeat("a", 16*testMaxRequestSize)+`"}]}`))
	resp := rt.SendUserRequestWithHeaders(http.MethodPost, "/{{.keyspace}}/_bulk_docs", string(compressed), map[string]string{"Content-Encoding": "gzip"}, "alice", "wrongpassword")
	RequireStatus(t, resp, http.StatusUnauthorized)

	base.RequireWaitForStat(t, rt.GetDatabase().DbStats.DatabaseStats.PublicRestBytesRead.Value, int64(len(compressed)))
}

func TestLimitedReadCloser(t *testing.T) {
	const maxSize = 10
	read := func(t *testing.T, length int) ([]byte, error) {
		limit := &requestSizeLimit{maxSize: maxSize}
		data, err := io.ReadAll(newLimitedReadCloser(io.NopCloser(bytes.NewReader(make([]byte, length))), limit))
		assert.Equal(t, err != nil, limit.exceeded.Load())
		return data, err
	}

	data, err := read(t, maxSize)
	require.NoError(t, err)
	assert.Len(t, data, maxSize)

	data, err = read(t, maxSize+1)
	status, _ := base.ErrorAsHTTPStatus(err)
	require.Equal(t, http.StatusRequestEntityTooLarge, status)
	assert.Len(t, data, maxSize)

	// A limit of 0 or less, or no limit, leaves the reader as it is.
	reader := io.NopCloser(bytes.NewReader(nil))
	assert.Equal(t, reader, newLimitedReadCloser(reader, &requestSizeLimit{maxSize: 0}))
	assert.Equal(t, reader, newLimitedReadCloser(reader, nil))
}

func TestMaxRequestSizeValidation(t *testing.T) {
	config := DefaultStartupConfig("")
	config.Bootstrap.Server = "walrus://"
	require.Equal(t, DefaultMaxRequestSize, config.API.maxRequestSize())

	config.API.MaxRequestSize = new(int64(-1))
	err := config.Validate(context.Background(), base.IsEnterpriseEdition())
	require.ErrorContains(t, err, "api.max_request_size")

	config.API.MaxRequestSize = new(int64(0))
	require.NoError(t, config.Validate(context.Background(), base.IsEnterpriseEdition()))
	require.Equal(t, int64(0), config.API.maxRequestSize())
}

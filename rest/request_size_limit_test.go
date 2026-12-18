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
	"crypto/rand"
	"encoding/hex"
	"io"
	"math"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"strings"
	"testing"

	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/db"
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

// sessionBody returns a login body whose password is passwordLength bytes long. The size goes in the password, not the
// name, because a user lookup with a name past the 250 byte KV key limit fails on Couchbase Server instead of returning
// not found, and not in an extra field, because the decoder rejects unknown fields before it reads their values.
func sessionBody(passwordLength int) []byte {
	return []byte(`{"name":"a","password":"` + strings.Repeat("a", passwordLength) + `"}`)
}

// sendSessionRequest sends POST /{db}/_session with body. If unknownLength is true, the request has no Content-Length,
// so only the limit on reading the body can stop it.
func sendSessionRequest(rt *RestTester, body []byte, gzipped bool, unknownLength bool) *TestResponse {
	rq := Request(http.MethodPost, "/"+rt.GetDatabase().Name+"/_session", string(body))
	rq.Header.Set("Content-Type", "application/json")
	if gzipped {
		rq.Header.Set("Content-Encoding", "gzip")
	}
	if unknownLength {
		rq.ContentLength = -1
	}
	return rt.Send(rq)
}

// TestRequestSizeLimitPublicAuthRoute checks that a route anyone can call, which reads the body before it checks any
// credentials, accepts at most publicAuthMaxRequestSize bytes with the default config, as sent and after decompression.
func TestRequestSizeLimitPublicAuthRoute(t *testing.T) {
	rt := NewRestTester(t, nil)
	defer rt.Close()

	bigBody := sessionBody(int(publicAuthMaxRequestSize))
	compressed := gzipBytes(t, sessionBody(16*int(publicAuthMaxRequestSize)))
	require.Less(t, int64(len(compressed)), publicAuthMaxRequestSize/10, "compressed body should be far smaller than the limit")

	for _, unknownLength := range []bool{false, true} {
		resp := sendSessionRequest(rt, bigBody, false, unknownLength)
		RequireStatus(t, resp, http.StatusRequestEntityTooLarge)
		assert.Contains(t, resp.Body.String(), "for this endpoint")

		resp = sendSessionRequest(rt, compressed, true, unknownLength)
		RequireStatus(t, resp, http.StatusRequestEntityTooLarge)
		assert.Contains(t, resp.Body.String(), "for this endpoint")
	}

	// Bodies under the limit still get to the credential check.
	RequireStatus(t, sendSessionRequest(rt, sessionBody(int(publicAuthMaxRequestSize/2)), false, false), http.StatusUnauthorized)
	RequireStatus(t, sendSessionRequest(rt, gzipBytes(t, sessionBody(int(publicAuthMaxRequestSize/2))), true, false), http.StatusUnauthorized)
}

// TestRequestSizeLimitDefaultNoMaxSize checks that by default a plain body bigger than the public route limit is accepted
// on routes that need credentials.
func TestRequestSizeLimitDefaultNoMaxSize(t *testing.T) {
	rt := NewRestTester(t, nil)
	defer rt.Close()
	rt.CreateUser("alice", []string{"*"})

	docBody := `{"a":"` + strings.Repeat("a", 2*int(publicAuthMaxRequestSize)) + `"}`
	RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/admindoc", docBody), http.StatusCreated)
	RequireStatus(t, rt.SendUserRequest(http.MethodPut, "/{{.keyspace}}/userdoc", docBody, "alice"), http.StatusCreated)
}

// TestRequestSizeLimitGzipRatio checks that a gzip body that decompresses past gzipRatioFreeSize and gzipMaxRatio times
// its size is stopped with 413 on a route that needs credentials, with no api.max_request_size set.
func TestRequestSizeLimitGzipRatio(t *testing.T) {
	rt := NewRestTester(t, nil)
	defer rt.Close()
	rt.CreateUser("alice", []string{"*"})

	compressed := gzipBytes(t, []byte(`{"a":"`+strings.Repeat("a", int(gzipRatioFreeSize)+1024*1024)+`"}`))
	resp := rt.SendUserRequestWithHeaders(http.MethodPut, "/{{.keyspace}}/bomb", string(compressed), map[string]string{"Content-Encoding": "gzip"}, "alice", RestTesterDefaultUserPassword)
	RequireStatus(t, resp, http.StatusRequestEntityTooLarge)
	assert.Contains(t, resp.Body.String(), "times its compressed size")

	// A gzip body under gzipRatioFreeSize works, however well it compresses.
	compressed = gzipBytes(t, []byte(`{"a":"`+strings.Repeat("a", 2*int(publicAuthMaxRequestSize))+`"}`))
	resp = rt.SendUserRequestWithHeaders(http.MethodPut, "/{{.keyspace}}/doc", string(compressed), map[string]string{"Content-Encoding": "gzip"}, "alice", RestTesterDefaultUserPassword)
	RequireStatus(t, resp, http.StatusCreated)
}

// TestGzipLimitReader checks the gzip ratio limit on its own, past gzipRatioFreeSize.
func TestGzipLimitReader(t *testing.T) {
	read := func(t *testing.T, data []byte, limit *requestSizeLimit) (int64, error) {
		reader, err := newGzipLimitReader(bytes.NewReader(gzipBytes(t, data)), limit)
		require.NoError(t, err)
		return io.Copy(io.Discard, reader)
	}
	requireTooLarge := func(t *testing.T, err error) {
		status, _ := base.ErrorAsHTTPStatus(err)
		require.Equal(t, http.StatusRequestEntityTooLarge, status, "unexpected error: %v", err)
	}
	overFreeSize := int(gzipRatioFreeSize) + 1024*1024

	t.Run("compresses more than the ratio", func(t *testing.T) {
		n, err := read(t, make([]byte, overFreeSize), nil)
		requireTooLarge(t, err)
		assert.Less(t, n, int64(overFreeSize))
	})

	t.Run("compresses less than the ratio", func(t *testing.T) {
		// Hex of random bytes compresses about 2 times.
		random := make([]byte, overFreeSize/2)
		_, err := rand.Read(random)
		require.NoError(t, err)
		n, err := read(t, []byte(hex.EncodeToString(random)), nil)
		require.NoError(t, err)
		assert.Equal(t, int64(overFreeSize), n)
	})

	t.Run("nested gzip shares the request's budget", func(t *testing.T) {
		// An outer layer of gzip has already used the request's free size, so an inner layer can't decompress more,
		// however small it is.
		limit := &requestSizeLimit{wire: &wireByteCounter{}, decompressedBytes: gzipRatioFreeSize}
		_, err := read(t, make([]byte, 1024), limit)
		requireTooLarge(t, err)
		assert.NotNil(t, limit.limitErr())
	})
}

// TestRequestSizeLimitPlainBody checks api.max_request_size on a body sent without compression, with and without a
// Content-Length.
func TestRequestSizeLimitPlainBody(t *testing.T) {
	rt := newRequestSizeLimitRestTester(t, testMaxRequestSize)
	defer rt.Close()

	for _, unknownLength := range []bool{false, true} {
		resp := sendSessionRequest(rt, sessionBody(testMaxRequestSize), false, unknownLength)
		RequireStatus(t, resp, http.StatusRequestEntityTooLarge)
		assert.Contains(t, resp.Body.String(), "api.max_request_size")
	}

	// The limit applies to the admin port too, including where the handler wraps read errors as bad JSON.
	resp := rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/bigdoc", `{"a":"`+strings.Repeat("a", testMaxRequestSize)+`"}`)
	RequireStatus(t, resp, http.StatusRequestEntityTooLarge)
	assert.Contains(t, resp.Body.String(), "api.max_request_size")

	// A body under the limit works.
	resp = rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/doc", `{"a":"`+strings.Repeat("a", testMaxRequestSize/2)+`"}`)
	RequireStatus(t, resp, http.StatusCreated)
}

// TestRequestSizeLimitGzipMaxSize checks that api.max_request_size limits a gzip body after decompression.
func TestRequestSizeLimitGzipMaxSize(t *testing.T) {
	rt := newRequestSizeLimitRestTester(t, testMaxRequestSize)
	defer rt.Close()

	resp := rt.SendAdminRequestWithHeaders(http.MethodPut, "/{{.keyspace}}/bigdoc", string(gzipBytes(t, []byte(`{"a":"`+strings.Repeat("a", testMaxRequestSize)+`"}`))), map[string]string{"Content-Encoding": "gzip"})
	RequireStatus(t, resp, http.StatusRequestEntityTooLarge)
	assert.Contains(t, resp.Body.String(), "api.max_request_size")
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
	rt := NewRestTester(t, nil)
	defer rt.Close()
	rt.CreateUser("alice", nil)

	compressed := gzipBytes(t, []byte(`{"docs":[{"a":"`+strings.Repeat("a", int(publicAuthMaxRequestSize))+`"}]}`))
	resp := rt.SendUserRequestWithHeaders(http.MethodPost, "/{{.keyspace}}/_bulk_docs", string(compressed), map[string]string{"Content-Encoding": "gzip"}, "alice", "wrongpassword")
	RequireStatus(t, resp, http.StatusUnauthorized)

	base.RequireWaitForStat(t, rt.GetDatabase().DbStats.DatabaseStats.PublicRestBytesRead.Value, int64(len(compressed)))
}

func TestLimitedReadCloser(t *testing.T) {
	const maxSize = 10
	read := func(t *testing.T, length int) ([]byte, error) {
		limit := &requestSizeLimit{maxSize: maxSize}
		data, err := io.ReadAll(newLimitedReadCloser(io.NopCloser(bytes.NewReader(make([]byte, length))), limit))
		assert.Equal(t, err != nil, limit.limitErr() != nil)
		return data, err
	}

	data, err := read(t, maxSize)
	require.NoError(t, err)
	assert.Len(t, data, maxSize)

	data, err = read(t, maxSize+1)
	status, _ := base.ErrorAsHTTPStatus(err)
	require.Equal(t, http.StatusRequestEntityTooLarge, status)
	assert.Len(t, data, maxSize)

	// The largest limit the config accepts reads the whole body.
	data, err = io.ReadAll(newLimitedReadCloser(io.NopCloser(strings.NewReader(`{"a":1}`)), &requestSizeLimit{maxSize: math.MaxInt64}))
	require.NoError(t, err)
	assert.Equal(t, `{"a":1}`, string(data))

	// A limit of 0 or less, or no limit, leaves the reader as it is.
	reader := io.NopCloser(bytes.NewReader(nil))
	assert.Equal(t, reader, newLimitedReadCloser(reader, &requestSizeLimit{maxSize: 0}))
	assert.Equal(t, reader, newLimitedReadCloser(reader, nil))
}

func TestMaxRequestSizeValidation(t *testing.T) {
	config := DefaultStartupConfig("")
	config.Bootstrap.Server = "walrus://"
	require.Equal(t, int64(0), config.API.maxRequestSize())

	config.API.MaxRequestSize = new(int64(-1))
	err := config.Validate(context.Background(), base.IsEnterpriseEdition())
	require.ErrorContains(t, err, "api.max_request_size")

	config.API.MaxRequestSize = new(int64(testMaxRequestSize))
	require.NoError(t, config.Validate(context.Background(), base.IsEnterpriseEdition()))
	require.Equal(t, int64(testMaxRequestSize), config.API.maxRequestSize())
}

// TestRequestSizeLimitBodyCompleteBeforeLimit checks that a body which goes past api.max_request_size is rejected even
// when the JSON in it ends within the limit. A JSON decoder can finish the document from the bytes read before the
// limit and never see the limit error, so the handler would otherwise write the document and succeed.
func TestRequestSizeLimitBodyCompleteBeforeLimit(t *testing.T) {
	// JSON decoders read in power of two sizes, so a limit that isn't one makes the read that returns the end of the
	// JSON also go past the limit, rather than stopping exactly at it.
	const maxRequestSize = testMaxRequestSize + 100
	rt := newRequestSizeLimitRestTester(t, maxRequestSize)
	defer rt.Close()

	doc := `{"a":"` + strings.Repeat("a", maxRequestSize-8) + `"}`
	require.Len(t, doc, maxRequestSize)
	rq := Request(http.MethodPut, rt.mustTemplateResource("/{{.keyspace}}/doc"), doc+" ")
	rq.ContentLength = -1
	resp := ServeTestRequest(rt.TestAdminHandler(), rq)
	RequireStatus(t, resp, http.StatusRequestEntityTooLarge)
	RequireStatus(t, rt.SendAdminRequest(http.MethodGet, "/{{.keyspace}}/doc", ""), http.StatusNotFound)
}

// TestRequestSizeLimitSessionBasicAuth checks that a login body over the limit doesn't create a session, even when the
// request has valid Basic auth that POST /{db}/_session would otherwise fall back to.
func TestRequestSizeLimitSessionBasicAuth(t *testing.T) {
	rt := NewRestTester(t, nil)
	defer rt.Close()
	rt.CreateUser("alice", nil)

	for _, gzipped := range []bool{false, true} {
		body := sessionBody(int(publicAuthMaxRequestSize))
		if gzipped {
			body = gzipBytes(t, body)
		}
		rq := Request(http.MethodPost, "/"+rt.GetDatabase().Name+"/_session", string(body))
		rq.Header.Set("Content-Type", "application/json")
		if gzipped {
			rq.Header.Set("Content-Encoding", "gzip")
		}
		rq.ContentLength = -1
		rq.SetBasicAuth("alice", RestTesterDefaultUserPassword)
		resp := rt.Send(rq)
		RequireStatus(t, resp, http.StatusRequestEntityTooLarge)
		assert.Empty(t, resp.Header().Values("Set-Cookie"), "gzipped=%v", gzipped)
	}
}

// TestRequestSizeLimitFormBody checks that a route which parses a form body, rather than reading the body itself, is
// limited too. The OIDC test provider's token endpoint can be called without credentials, so it has the 1 MiB limit.
func TestRequestSizeLimitFormBody(t *testing.T) {
	rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
	defer rt.Close()
	dbConfig := rt.NewDbConfig()
	dbConfig.Unsupported = &db.UnsupportedOptions{OidcTestProvider: &db.OidcTestProviderOptions{Enabled: true}}
	RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)

	rq := Request(http.MethodPost, "/db/_oidc_testing/token", "grant_type="+strings.Repeat("a", int(publicAuthMaxRequestSize)))
	rq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rq.ContentLength = -1
	RequireStatus(t, rt.Send(rq), http.StatusRequestEntityTooLarge)
}

//  Copyright 2026-Present Couchbase, Inc.
//
//  Use of this software is governed by the Business Source License included
//  in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
//  in that file, in accordance with the Business Source License, use of this
//  software will be governed by the Apache License, Version 2.0, included in
//  the file licenses/APL2.txt.

package rest

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
)

const (
	fakeCBSUser     = "alice"
	fakeCBSPassword = "password"
)

// fakeCBSAuth is a Couchbase Server management endpoint with one user, who has no roles or permissions.
type fakeCBSAuth struct {
	unavailable          atomic.Bool // respond to every request with a 503
	lock                 sync.Mutex
	requestedPermissions []string // the permissions in each checkPermissions request with valid credentials
}

func (f *fakeCBSAuth) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if f.unavailable.Load() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	username, password, _ := r.BasicAuth()
	if username != fakeCBSUser || password != fakeCBSPassword {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	switch r.URL.Path {
	case "/whoami":
		_, _ = w.Write([]byte(`{"roles":[]}`))
	case "/pools/default/checkPermissions":
		body, _ := io.ReadAll(r.Body)
		if len(body) == 0 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.lock.Lock()
		defer f.lock.Unlock()
		f.requestedPermissions = append(f.requestedPermissions, string(body))
		_, _ = w.Write([]byte(`{}`))
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (f *fakeCBSAuth) takeRequestedPermissions() []string {
	f.lock.Lock()
	defer f.lock.Unlock()
	permissions := f.requestedPermissions
	f.requestedPermissions = nil
	return permissions
}

// newRestTesterWithFakeCBSAuth returns a RestTester that checks admin credentials against a fakeCBSAuth.
func newRestTesterWithFakeCBSAuth(t *testing.T) (*RestTester, *fakeCBSAuth) {
	fakeCBS := &fakeCBSAuth{}
	server := httptest.NewServer(fakeCBS)
	t.Cleanup(server.Close)

	agent, err := gocbcore.CreateAgent(&gocbcore.AgentConfig{
		SeedConfig:     gocbcore.SeedConfig{HTTPAddrs: []string{strings.TrimPrefix(server.URL, "http://")}},
		SecurityConfig: gocbcore.SecurityConfig{Auth: gocbcore.PasswordAuthProvider{Username: fakeCBSUser, Password: fakeCBSPassword}},
	})
	require.NoError(t, err)

	rt := NewRestTesterPersistentConfigNoDB(t)
	sc := rt.ServerContext()
	originalAgent, originalClient, originalServer := sc.GoCBAgent, sc.NoX509HTTPClient, sc.Config.Bootstrap.Server
	sc.GoCBAgent, sc.NoX509HTTPClient = agent, server.Client()
	sc.Config.Bootstrap.Server = server.URL // admin auth is always refused when this is a walrus URL
	sc.Config.API.AdminInterfaceAuthentication = new(true)
	sc.Config.API.EnableAdminAuthenticationPermissionsCheck = new(true)
	t.Cleanup(func() {
		sc.GoCBAgent, sc.NoX509HTTPClient, sc.Config.Bootstrap.Server = originalAgent, originalClient, originalServer
		assert.NoError(t, agent.Close())
		rt.Close()
	})
	return rt, fakeCBS
}

func TestCreateDBAuth(t *testing.T) {
	const dbName = "newdb"
	t.Setenv("SG_TEST_BUCKET", "bucket1")
	rt, fakeCBS := newRestTesterWithFakeCBSAuth(t)

	testCases := []struct {
		name           string
		body           string
		expectedBucket string // the bucket to check permissions on, or empty if the body is invalid
	}{
		{name: "bucket", body: `{"bucket": "bucket1"}`, expectedBucket: "bucket1"},
		{name: "bucket with other properties", body: `{"num_index_replicas": 0, "bucket": "bucket1", "offline": true}`, expectedBucket: "bucket1"},
		{name: "bucket from variable", body: `{"bucket": "${SG_TEST_BUCKET}"}`, expectedBucket: "bucket1"},
		{name: "bucket from default value", body: `{"bucket": "${SG_TEST_UNSET:-bucket1}"}`, expectedBucket: "bucket1"},
		{name: "repeated bucket", body: `{"bucket": "bucket2", "bucket": "bucket1"}`, expectedBucket: "bucket1"},
		{name: "repeated bucket from default value", body: `{"bucket": "bucket2", "${SG_TEST_UNSET:-bucket}": "bucket1"}`, expectedBucket: "bucket1"},
		{name: "no bucket", body: `{}`, expectedBucket: dbName},
		{name: "empty body", body: ``},
		{name: "truncated body", body: `{"bucket": `},
		{name: "array body", body: `["bucket1"]`},
		{name: "numeric bucket", body: `{"bucket": 1}`},
		{name: "unquoted bucket", body: `{"bucket": bucket1}`},
		{name: "unquoted bucket from variable", body: `{"bucket": ${SG_TEST_BUCKET}}`},
		{name: "unquoted bucket from unbraced variable", body: `{"bucket": $SG_TEST_BUCKET}`},
		{name: "unexpected character", body: `{"bucket": "bucket1" x}`},
		{name: "unexpected character after variable", body: `{"bucket": "${SG_TEST_BUCKET}" x}`},
		{name: "unset variable", body: `{"bucket": "${SG_TEST_UNSET}"}`},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			resp := rt.SendAdminRequestWithAuth(http.MethodPut, "/"+dbName+"/", tc.body, fakeCBSUser, "wrong")
			RequireStatus(t, resp, http.StatusUnauthorized)
			assert.JSONEq(t, `{"error":"Unauthorized","reason":"Invalid login"}`, resp.Body.String())
			assert.Empty(t, fakeCBS.takeRequestedPermissions())

			resp = rt.SendAdminRequestWithAuth(http.MethodPut, "/"+dbName+"/", tc.body, fakeCBSUser, fakeCBSPassword)
			permissions := fakeCBS.takeRequestedPermissions()
			if tc.expectedBucket == "" {
				RequireStatus(t, resp, http.StatusBadRequest)
				assert.JSONEq(t, `{"error":"Bad Request","reason":"`+errInvalidCreateDBBody.Message+`"}`, resp.Body.String())
				assert.Empty(t, permissions)
				return
			}
			RequireStatus(t, resp, http.StatusForbidden)
			assert.JSONEq(t, `{"error":"Forbidden","reason":""}`, resp.Body.String())
			require.Len(t, permissions, 1)
			assert.Contains(t, permissions[0], "["+tc.expectedBucket+":")
			assert.NotContains(t, permissions[0], "bucket2")
		})
	}
}

// Credentials that couldn't be checked must not be treated as valid.
func TestCreateDBAuthServerUnavailable(t *testing.T) {
	rt, fakeCBS := newRestTesterWithFakeCBSAuth(t)
	fakeCBS.unavailable.Store(true)

	resp := rt.SendAdminRequestWithAuth(http.MethodPut, "/newdb/", `{"bucket": `, fakeCBSUser, "wrong")
	RequireStatus(t, resp, http.StatusInternalServerError)
	assert.Contains(t, resp.Body.String(), "Unable to check credentials")
}

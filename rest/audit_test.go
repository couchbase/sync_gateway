// Copyright 2024-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

package rest

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/couchbase/sync_gateway/auth"
	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/channels"
	"github.com/couchbase/sync_gateway/db"
	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
)

func TestAuditLoggingFields(t *testing.T) {
	ctx := base.TestCtx(t)
	if !base.IsEnterpriseEdition() {
		t.Skip("Audit logging only works in EE")
	}

	tempdir := base.TempLogDirWithLoggerRestore(t)
	base.InitializeMemoryLoggers()

	const (
		requestInfoHeaderName       = "extra-audit-logging-header"
		requestUser                 = "alice"
		revokedSessionUser          = "erin"
		filteredPublicUsername      = "bob"
		filteredPublicRoleUsername  = "charlie"
		filteredPublicRoleName      = "observer"
		filteredAdminUsername       = "TestAuditLoggingFields-charlie"
		unfilteredAdminRoleUsername = "TestAuditLoggingFields-diana"
		filteredAdminRoleUsername   = "TestAuditLoggingFields-bob"
		unauthorizedAdminUsername   = "TestAuditLoggingFields-alice"
	)
	var (
		filteredAdminRoleName = BucketFullAccessRole.RoleName
	)

	rt := NewRestTester(t, &RestTesterConfig{
		GuestEnabled:                   true,
		AdminInterfaceAuthentication:   !base.UnitTestUrlIsWalrus(), // disable admin auth for walrus so we can get coverage of both subtests
		metricsInterfaceAuthentication: true,
		PersistentConfig:               true,
		MutateStartupConfig: func(config *StartupConfig) {
			config.Unsupported.AuditInfoProvider = &AuditInfoProviderConfig{
				RequestInfoHeaderName: new(requestInfoHeaderName),
			}
			config.Logging = getAuditLoggingTestConfig(tempdir)
			config.Logging.Audit.EnabledEvents = base.AllGlobalAuditeventIDs
			require.NoError(t, config.SetupAndValidateLogging(ctx))
		},
	})
	defer rt.Close()

	runServerRBACTests := base.TestCanUseMobileRBAC(t)

	dbConfig := rt.NewDbConfig()
	dbConfig.Logging = &DbLoggingConfig{
		Audit: &DbAuditLoggingConfig{
			Enabled:       new(true),
			EnabledEvents: &base.AllDbAuditeventIDs, // enable everything for testing
			DisabledUsers: []base.AuditLoggingPrincipal{
				{Name: filteredPublicUsername, Domain: string(base.UserDomainSyncGateway)},
				{Name: filteredAdminUsername, Domain: string(base.UserDomainCBServer)},
			},
			DisabledRoles: []base.AuditLoggingPrincipal{
				{Name: filteredPublicRoleName, Domain: string(base.UserDomainSyncGateway)},
				{Name: filteredAdminRoleName, Domain: string(base.UserDomainCBServer)},
			},
		},
	}

	// initialize RestTester
	RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)

	rt.CreateUser(requestUser, nil)

	// sessions revoked before the audited actions run, so that only the failed login is audited
	rt.CreateUser(revokedSessionUser, nil)
	revokedCookieSessionID := rt.CreateSession(revokedSessionUser)
	revokedOneTimeSessionID := rt.CreateOneTimeSession(revokedSessionUser)
	rt.DeleteUserSession(revokedSessionUser)
	rt.CreateUser(filteredPublicUsername, nil)
	rt.CreateRole(filteredPublicRoleName, []string{channels.AllChannelWildcard})
	rt.CreateUser(filteredPublicRoleUsername, nil, filteredPublicRoleName)
	if runServerRBACTests {
		eps, httpClient, err := rt.ServerContext().ObtainManagementEndpointsAndHTTPClient()
		require.NoError(t, err)

		base.MakeUser(t, httpClient, eps[0], filteredAdminUsername, RestTesterDefaultUserPassword, []string{
			fmt.Sprintf("%s[%s]", MobileSyncGatewayRole.RoleName, rt.Bucket().GetName()),
		})
		defer base.DeleteUser(t, httpClient, eps[0], filteredAdminUsername)
		base.MakeUser(t, httpClient, eps[0], filteredAdminRoleUsername, RestTesterDefaultUserPassword, []string{
			fmt.Sprintf("%s[%s]", filteredAdminRoleName, rt.Bucket().GetName()),
		})
		defer base.DeleteUser(t, httpClient, eps[0], filteredAdminRoleUsername)
		base.MakeUser(t, httpClient, eps[0], unauthorizedAdminUsername, RestTesterDefaultUserPassword, []string{})
		defer base.DeleteUser(t, httpClient, eps[0], unauthorizedAdminUsername)

		// if we have another bucket available, use it to test cross-bucket role filtering (to ensure it doesn't)
		if base.GTestBucketPool.NumUsableBuckets() >= 2 {
			differentBucket := base.GetTestBucket(t)
			defer differentBucket.Close(ctx)
			differentBucketName := differentBucket.GetName()

			base.MakeUser(t, httpClient, eps[0], unfilteredAdminRoleUsername, RestTesterDefaultUserPassword, []string{
				fmt.Sprintf("%s[%s]", filteredAdminRoleName, differentBucketName),
				fmt.Sprintf("%s[%s]", MobileSyncGatewayRole.RoleName, rt.Bucket().GetName()),
			})
			defer base.DeleteUser(t, httpClient, eps[0], unfilteredAdminRoleUsername)
		}
	}

	// auditFieldValueIgnored is a special value for an audit field to skip value-specific checks whilst still ensuring the field property is set
	// used for unpredictable values, for example timestamps or request IDs (when the test is making concurrent or unordered requests)
	const auditFieldValueIgnored = "sg_test_audit_field_value_ignored"
	keyspace := rt.GetKeyspaces()[0]

	testCases := []struct {
		name string
		// auditableAction is a function that performs an action that should've been audited
		auditableAction func(t testing.TB)
		// expectedAuditEvents is a list of expected audit events and their fields for the given action... can be more than one event produced for a given action
		expectedAuditEventFields                 map[base.AuditID]base.AuditFields
		expectedStatNumAuditEventsFilteredByUser int64
		expectedStatNumAuditEventsFilteredByRole int64
	}{

		{
			name: "public silent request",
			auditableAction: func(t testing.TB) {
				RequireStatus(t, rt.SendRequest(http.MethodGet, "/_ping", ""), http.StatusOK)
			},
		},
		{
			name: "admin silent request, admin authentication enabled",
			auditableAction: func(t testing.TB) {
				if !rt.AdminInterfaceAuthentication {
					t.Skip("Skipping subtest that requires admin auth to be enabled")
				}
				RequireStatus(t, rt.SendAdminRequest(http.MethodGet, "/_expvar", ""), http.StatusUnauthorized)
			},
			expectedAuditEventFields: map[base.AuditID]base.AuditFields{
				base.AuditIDAdminUserAuthenticationFailed: {
					base.AuditFieldUserName: "",
				},
			},
		},
		{
			name: "admin silent request authenticated",
			auditableAction: func(t testing.TB) {
				RequireStatus(t, rt.SendAdminRequestWithAuth(http.MethodGet, "/_expvar", "", base.TestClusterUsername(), base.TestClusterPassword()), http.StatusOK)
			},
			expectedAuditEventFields: map[base.AuditID]base.AuditFields{
				base.AuditIDSyncGatewayStats: {
					base.AuditFieldStatsFormat: "expvar",
				},
			},
		},
		{
			name: "admin silent request bad creds",
			auditableAction: func(t testing.TB) {
				if !rt.AdminInterfaceAuthentication {
					t.Skip("Skipping subtest that requires admin auth to be enabled")
				}
				RequireStatus(t, rt.SendAdminRequestWithAuth(http.MethodGet, "/_expvar", "", "not a real user", base.TestClusterPassword()), http.StatusUnauthorized)
			},
			expectedAuditEventFields: map[base.AuditID]base.AuditFields{
				base.AuditIDAdminUserAuthenticationFailed: {
					base.AuditFieldUserName: "not a real user",
				},
			},
		},
		{
			name: "public request",
			auditableAction: func(t testing.TB) {
				RequireStatus(t, rt.SendRequest(http.MethodGet, "/", ""), http.StatusOK)
			},
			expectedAuditEventFields: map[base.AuditID]base.AuditFields{
				base.AuditIDPublicHTTPAPIRequest: {
					base.AuditFieldHTTPMethod: http.MethodGet,
					base.AuditFieldHTTPPath:   "/",
				},
			},
		},
		{
			name: "guest request",
			auditableAction: func(t testing.TB) {
				RequireStatus(t, rt.SendRequest(http.MethodGet, "/db/", ""), http.StatusOK)
			},
			expectedAuditEventFields: map[base.AuditID]base.AuditFields{
				base.AuditIDPublicUserAuthenticated: {
					base.AuditFieldCorrelationID: auditFieldValueIgnored,
					base.AuditFieldAuthMethod:    "guest",
				},
				base.AuditIDReadDatabase: {
					base.AuditFieldCorrelationID: auditFieldValueIgnored,
					base.AuditFieldRealUserID:    map[string]any{"domain": "sgw", "user": base.GuestUsername},
				},
				base.AuditIDPublicHTTPAPIRequest: {
					base.AuditFieldHTTPMethod: http.MethodGet,
					base.AuditFieldHTTPPath:   "/db/",
				},
			},
		},
		{
			name: "user request",
			auditableAction: func(t testing.TB) {
				RequireStatus(t, rt.SendUserRequest(http.MethodGet, "/db/", "", requestUser), http.StatusOK)
			},
			expectedAuditEventFields: map[base.AuditID]base.AuditFields{
				base.AuditIDPublicUserAuthenticated: {
					base.AuditFieldCorrelationID: auditFieldValueIgnored,
					base.AuditFieldRealUserID:    map[string]any{"domain": "sgw", "user": "alice"},
				},
				base.AuditIDReadDatabase: {
					base.AuditFieldCorrelationID: auditFieldValueIgnored,
					base.AuditFieldRealUserID:    map[string]any{"domain": "sgw", "user": "alice"},
				},
				base.AuditIDPublicHTTPAPIRequest: {
					base.AuditFieldHTTPMethod: http.MethodGet,
					base.AuditFieldHTTPPath:   "/db/",
				},
			},
		},
		{
			name: "injected request data",
			auditableAction: func(t testing.TB) {
				headers := map[string]string{
					requestInfoHeaderName: `{"extra":"field"}`,
					"Authorization":       GetBasicAuthHeader(t, requestUser, RestTesterDefaultUserPassword),
				}
				RequireStatus(t, rt.SendRequestWithHeaders(http.MethodGet, "/db/", "", headers), http.StatusOK)
			},
			expectedAuditEventFields: map[base.AuditID]base.AuditFields{
				base.AuditIDPublicUserAuthenticated: {
					base.AuditFieldCorrelationID: auditFieldValueIgnored,
					base.AuditFieldRealUserID:    map[string]any{"domain": "sgw", "user": "alice"},
					"extra":                      "field",
				},
				base.AuditIDReadDatabase: {
					base.AuditFieldCorrelationID: auditFieldValueIgnored,
					base.AuditFieldDatabase:      "db",
					base.AuditFieldRealUserID:    map[string]any{"domain": "sgw", "user": "alice"},
					"extra":                      "field",
				},
				base.AuditIDPublicHTTPAPIRequest: {
					base.AuditFieldHTTPMethod: http.MethodGet,
					base.AuditFieldHTTPPath:   "/db/",
				},
			},
		},
		{
			name: "rejected session cookie",
			auditableAction: func(t testing.TB) {
				headers := map[string]string{"Cookie": auth.DefaultCookieName + "=" + revokedCookieSessionID}
				RequireStatus(t, rt.SendRequestWithHeaders(http.MethodGet, "/db/", "", headers), http.StatusUnauthorized)
			},
			expectedAuditEventFields: map[base.AuditID]base.AuditFields{
				base.AuditIDPublicUserAuthenticationFailed: {
					base.AuditFieldCorrelationID: auditFieldValueIgnored,
					base.AuditFieldAuthMethod:    "cookie",
					base.AuditFieldDatabase:      "db",
					base.AuditFieldUserName:      revokedSessionUser,
				},
				base.AuditIDPublicHTTPAPIRequest: {
					base.AuditFieldHTTPMethod: http.MethodGet,
					base.AuditFieldHTTPPath:   "/db/",
				},
			},
		},
		{
			name: "rejected websocket token",
			auditableAction: func(t testing.TB) {
				headers := map[string]string{secWebSocketProtocolHeader: blipSessionIDPrefix + revokedOneTimeSessionID}
				RequireStatus(t, rt.SendRequestWithHeaders(http.MethodGet, "/db/_blipsync", "", headers), http.StatusUnauthorized)
			},
			expectedAuditEventFields: map[base.AuditID]base.AuditFields{
				base.AuditIDPublicUserAuthenticationFailed: {
					base.AuditFieldCorrelationID: auditFieldValueIgnored,
					base.AuditFieldAuthMethod:    "websocket_token",
					base.AuditFieldDatabase:      "db",
					base.AuditFieldUserName:      revokedSessionUser,
				},
				base.AuditIDPublicHTTPAPIRequest: {
					base.AuditFieldHTTPMethod: http.MethodGet,
					base.AuditFieldHTTPPath:   "/db/_blipsync",
				},
			},
		},
		{
			name: "rejected public request",
			auditableAction: func(t testing.TB) {
				RequireStatus(t, rt.SendUserRequest(http.MethodGet, "/db/", "", "incorrect"), http.StatusUnauthorized)
			},
			expectedAuditEventFields: map[base.AuditID]base.AuditFields{
				base.AuditIDPublicUserAuthenticationFailed: {
					base.AuditFieldCorrelationID: auditFieldValueIgnored,
					base.AuditFieldAuthMethod:    "basic",
					base.AuditFieldDatabase:      "db",
					"username":                   "incorrect",
				},
				base.AuditIDPublicHTTPAPIRequest: {
					base.AuditFieldHTTPMethod: http.MethodGet,
					base.AuditFieldHTTPPath:   "/db/",
				},
			},
		},
		{
			name: "anon admin request, admin authentication disabled",
			auditableAction: func(t testing.TB) {
				if rt.AdminInterfaceAuthentication {
					t.Skip("Skipping subtest that requires admin auth to be disabled")
				}
				RequireStatus(t, rt.SendAdminRequest(http.MethodGet, "/db/", ""), http.StatusOK)
			},
			expectedAuditEventFields: map[base.AuditID]base.AuditFields{
				base.AuditIDReadDatabase: {
					base.AuditFieldCorrelationID: auditFieldValueIgnored,
				},
				base.AuditIDAdminHTTPAPIRequest: {
					base.AuditFieldHTTPMethod: http.MethodGet,
					base.AuditFieldHTTPPath:   "/db/",
				},
			},
		},
		{
			name: "anon admin request, rejected",
			auditableAction: func(t testing.TB) {
				if !rt.AdminInterfaceAuthentication {
					t.Skip("Skipping subtest that requires admin auth to be enabled")
				}
				RequireStatus(t, rt.SendAdminRequest(http.MethodGet, "/db/", ""), http.StatusUnauthorized)
			},
			expectedAuditEventFields: map[base.AuditID]base.AuditFields{
				base.AuditIDAdminHTTPAPIRequest: {
					base.AuditFieldHTTPMethod: http.MethodGet,
					base.AuditFieldHTTPPath:   "/db/",
				},
				base.AuditIDAdminUserAuthenticationFailed: {
					base.AuditFieldUserName: "",
				},
			},
		},
		{
			name: "authed admin request",
			auditableAction: func(t testing.TB) {
				if !rt.AdminInterfaceAuthentication {
					t.Skip("Skipping subtest that requires admin auth")
				}
				RequireStatus(t, rt.SendAdminRequestWithAuth(http.MethodGet, "/db/", "", base.TestClusterUsername(), base.TestClusterPassword()), http.StatusOK)
			},
			expectedAuditEventFields: map[base.AuditID]base.AuditFields{
				base.AuditIDAdminUserAuthenticated: {
					base.AuditFieldCorrelationID: auditFieldValueIgnored,
					base.AuditFieldRealUserID:    map[string]any{"domain": "cbs", "user": base.TestClusterUsername()},
				},
				base.AuditIDReadDatabase: {
					base.AuditFieldCorrelationID: auditFieldValueIgnored,
					base.AuditFieldRealUserID:    map[string]any{"domain": "cbs", "user": base.TestClusterUsername()},
				},
				base.AuditIDAdminHTTPAPIRequest: {
					base.AuditFieldHTTPMethod: http.MethodGet,
					base.AuditFieldHTTPPath:   "/db/",
				},
			},
		},
		{
			name: "admin request bad credentials",
			auditableAction: func(t testing.TB) {
				if !rt.AdminInterfaceAuthentication {
					t.Skip("Skipping subtest that requires admin auth")
				}
				RequireStatus(t, rt.SendAdminRequestWithAuth(http.MethodGet, "/db/", "", "not_a_user", "not_a_password"), http.StatusUnauthorized)
			},
			expectedAuditEventFields: map[base.AuditID]base.AuditFields{
				base.AuditIDAdminUserAuthenticationFailed: {
					base.AuditFieldUserName: "not_a_user",
				},
				base.AuditIDAdminHTTPAPIRequest: {
					base.AuditFieldHTTPMethod: http.MethodGet,
					base.AuditFieldHTTPPath:   "/db/",
				},
			},
		},
		{
			name: "admin request not authorized",
			auditableAction: func(t testing.TB) {
				if !rt.AdminInterfaceAuthentication {
					t.Skip("Skipping subtest that requires admin auth")
				}
				RequireStatus(t, rt.SendAdminRequestWithAuth(http.MethodGet, "/db/", "", unauthorizedAdminUsername, RestTesterDefaultUserPassword), http.StatusForbidden)
			},
			expectedAuditEventFields: map[base.AuditID]base.AuditFields{
				base.AuditIDAdminUserAuthorizationFailed: {
					base.AuditFieldUserName: unauthorizedAdminUsername,
				},
				base.AuditIDAdminHTTPAPIRequest: {
					base.AuditFieldHTTPMethod: http.MethodGet,
					base.AuditFieldHTTPPath:   "/db/",
				},
			},
		},
		{
			name: "filtered public request",
			auditableAction: func(t testing.TB) {
				RequireStatus(t, rt.SendUserRequest(http.MethodGet, "/db/", "", filteredPublicUsername), http.StatusOK)
			},
			expectedStatNumAuditEventsFilteredByUser: 3, // http, auth, read db
		},
		{
			name: "filtered public role request",
			auditableAction: func(t testing.TB) {
				RequireStatus(t, rt.SendUserRequest(http.MethodGet, "/db/", "", filteredPublicRoleUsername), http.StatusOK)
			},
			expectedStatNumAuditEventsFilteredByRole: 3, // http, auth, read db
		},
		{
			name: "filtered admin request",
			auditableAction: func(t testing.TB) {
				if !runServerRBACTests {
					t.Skip("Skipping subtest that requires admin RBAC")
				}
				if !rt.AdminInterfaceAuthentication {
					t.Skip("Skipping subtest that requires admin auth")
				}
				RequireStatus(t, rt.SendAdminRequestWithAuth(http.MethodGet, "/db/", "", filteredAdminUsername, RestTesterDefaultUserPassword), http.StatusOK)
			},
			expectedStatNumAuditEventsFilteredByUser: 3, // http, auth, read db
		},
		{
			name: "filtered admin role request",
			auditableAction: func(t testing.TB) {
				if !runServerRBACTests {
					t.Skip("Skipping subtest that requires admin RBAC")
				}
				if !rt.AdminInterfaceAuthentication {
					t.Skip("Skipping subtest that requires admin auth")
				}
				RequireStatus(t, rt.SendAdminRequestWithAuth(http.MethodGet, "/db/", "", filteredAdminRoleUsername, RestTesterDefaultUserPassword), http.StatusOK)
			},
			expectedStatNumAuditEventsFilteredByRole: 3, // http, auth, read db
		},
		{
			name: "authed admin request role filtered on different bucket",
			auditableAction: func(t testing.TB) {
				if !rt.AdminInterfaceAuthentication {
					t.Skip("Skipping subtest that requires admin auth")
				}
				base.RequireNumTestBuckets(t, 2)
				RequireStatus(t, rt.SendAdminRequestWithAuth(http.MethodGet, "/db/", "", unfilteredAdminRoleUsername, RestTesterDefaultUserPassword), http.StatusOK)
			},
			expectedAuditEventFields: map[base.AuditID]base.AuditFields{
				base.AuditIDAdminUserAuthenticated: {
					base.AuditFieldCorrelationID: auditFieldValueIgnored,
					base.AuditFieldRealUserID:    map[string]any{"domain": "cbs", "user": unfilteredAdminRoleUsername},
				},
				base.AuditIDReadDatabase: {
					base.AuditFieldCorrelationID: auditFieldValueIgnored,
					base.AuditFieldRealUserID:    map[string]any{"domain": "cbs", "user": unfilteredAdminRoleUsername},
				},
				base.AuditIDAdminHTTPAPIRequest: {
					base.AuditFieldHTTPMethod: http.MethodGet,
					base.AuditFieldHTTPPath:   "/db/",
				},
			},
		},
		{
			name: "metrics request authenticated",
			auditableAction: func(t testing.TB) {
				headers := map[string]string{
					"Authorization": GetBasicAuthHeader(t, base.TestClusterUsername(), base.TestClusterPassword()),
				}
				RequireStatus(t, rt.SendMetricsRequestWithHeaders(http.MethodGet, "/metrics", "", headers), http.StatusOK)
			},
			expectedAuditEventFields: map[base.AuditID]base.AuditFields{
				base.AuditIDSyncGatewayStats: {
					base.AuditFieldStatsFormat: "prometheus",
				},
			},
		},
		{
			name: "metrics request no authentication",
			auditableAction: func(t testing.TB) {
				if !rt.AdminInterfaceAuthentication {
					t.Skip("Skipping subtest that requires admin auth to be enabled")
				}
				RequireStatus(t, rt.SendMetricsRequestWithHeaders(http.MethodGet, "/metrics", "", nil), http.StatusUnauthorized)
			},
			expectedAuditEventFields: map[base.AuditID]base.AuditFields{
				base.AuditIDAdminUserAuthenticationFailed: {
					base.AuditFieldUserName: "",
				},
			},
		},
		{
			name: "metrics request bad credentials",
			auditableAction: func(t testing.TB) {
				if !rt.AdminInterfaceAuthentication {
					t.Skip("Skipping subtest that requires admin auth to be enabled")
				}
				headers := map[string]string{
					"Authorization": GetBasicAuthHeader(t, "notauser", base.TestClusterPassword()),
				}
				RequireStatus(t, rt.SendMetricsRequestWithHeaders(http.MethodGet, "/metrics", "", headers), http.StatusUnauthorized)
			},
			expectedAuditEventFields: map[base.AuditID]base.AuditFields{
				base.AuditIDAdminUserAuthenticationFailed: {
					base.AuditFieldUserName: "notauser",
				},
			},
		},
		{
			name: "diagnostic request without admin auth",
			auditableAction: func(t testing.TB) {
				if rt.AdminInterfaceAuthentication {
					t.Skip("Skipping subtest that doesn't requires admin auth")
				}
				request := SyncFnDryRunPayload{
					Function: `function(doc) {
					channel(doc.channel);
					access(doc.accessUser, doc.accessChannel);
					role(doc.accessUser, doc.role);
					expiry(doc.expiry);
				}`,
					Doc: db.Body{
						"accessChannel": []string{"dynamicChan5412"},
						"accessUser":    "user",
						"channel":       []string{"dynamicChan222"},
						"expiry":        10,
					},
				}
				bodyBytes, err := json.Marshal(request)
				require.NoError(t, err)
				RequireStatus(t, rt.SendDiagnosticRequest(http.MethodPost, "/{{.keyspace}}/_sync", string(bodyBytes)), http.StatusOK)
			},
			expectedAuditEventFields: map[base.AuditID]base.AuditFields{
				base.AuditIDDiagnosticsHTTPAPIRequest: {
					base.AuditFieldHTTPMethod: http.MethodPost,
					base.AuditFieldHTTPPath:   fmt.Sprintf("/%s/_sync", keyspace),
				},
			},
		},
		{
			name: "diagnostic request with admin auth",
			auditableAction: func(t testing.TB) {
				if !rt.AdminInterfaceAuthentication {
					t.Skip("Skipping subtest that requires admin auth")
				}
				request := SyncFnDryRunPayload{
					Function: `function(doc) {
					channel(doc.channel);
					access(doc.accessUser, doc.accessChannel);
					role(doc.accessUser, doc.role);
					expiry(doc.expiry);
				}`,
					Doc: db.Body{
						"accessChannel": []string{"dynamicChan5412"},
						"accessUser":    "user",
						"channel":       []string{"dynamicChan222"},
						"expiry":        10,
					},
				}
				bodyBytes, err := json.Marshal(request)
				require.NoError(t, err)
				headers := map[string]string{
					"Authorization": GetBasicAuthHeader(t, base.TestClusterUsername(), base.TestClusterPassword()),
				}
				RequireStatus(t, rt.SendDiagnosticRequestWithHeaders(http.MethodPost, "/{{.keyspace}}/_sync", string(bodyBytes), headers), http.StatusOK)
			},
			expectedAuditEventFields: map[base.AuditID]base.AuditFields{
				base.AuditIDAdminUserAuthenticated: {
					base.AuditFieldCorrelationID: auditFieldValueIgnored,
					base.AuditFieldRealUserID:    map[string]any{"domain": "cbs", "user": base.TestClusterUsername()},
				},
				base.AuditIDDiagnosticsHTTPAPIRequest: {
					base.AuditFieldHTTPMethod: http.MethodPost,
					base.AuditFieldHTTPPath:   fmt.Sprintf("/%s/_sync", keyspace),
				},
			},
		},
	}
	for _, testCase := range testCases {
		rt.Run(testCase.name, func(t *testing.T) {
			numAuditEventsStatBefore := base.SyncGatewayStats.GlobalStats.AuditStat.NumAuditsLogged.Value()
			numAuditEventsFilteredByUserStatBefore := base.SyncGatewayStats.GlobalStats.AuditStat.NumAuditsFilteredByUser.Value()
			numAuditEventsFilteredByRoleStatBefore := base.SyncGatewayStats.GlobalStats.AuditStat.NumAuditsFilteredByRole.Value()

			output := base.AuditLogContents(t, testCase.auditableAction)

			numAuditEventsStatAfter := base.SyncGatewayStats.GlobalStats.AuditStat.NumAuditsLogged.Value()
			numAuditEventsFilteredByUserStatAfter := base.SyncGatewayStats.GlobalStats.AuditStat.NumAuditsFilteredByUser.Value()
			numAuditEventsFilteredByRoleStatAfter := base.SyncGatewayStats.GlobalStats.AuditStat.NumAuditsFilteredByRole.Value()

			numAuditEventsStat := numAuditEventsStatAfter - numAuditEventsStatBefore
			assert.Equal(t, int64(len(testCase.expectedAuditEventFields)), numAuditEventsStat)
			numAuditEventsFilteredByUserStat := numAuditEventsFilteredByUserStatAfter - numAuditEventsFilteredByUserStatBefore
			assert.Equal(t, testCase.expectedStatNumAuditEventsFilteredByUser, numAuditEventsFilteredByUserStat)
			numAuditEventsFilteredByRoleStat := numAuditEventsFilteredByRoleStatAfter - numAuditEventsFilteredByRoleStatBefore
			assert.Equal(t, testCase.expectedStatNumAuditEventsFilteredByRole, numAuditEventsFilteredByRoleStat)

			events := jsonLines(t, output)

			assert.Equalf(t, len(testCase.expectedAuditEventFields), len(events), "expected exactly %d audit events, got %d", len(testCase.expectedAuditEventFields), len(events))

			// for each expected event, check that it's present and the fields match what we expected
			for expectedAuditID, expectedEventFields := range testCase.expectedAuditEventFields {
				eventFound := false
				for _, event := range events {
					id, ok := event["id"]
					if !assert.Truef(t, ok, "audit event did not contain \"id\" field: %v", event) {
						continue
					}

					auditID := base.AuditID(id.(float64))
					if expectedAuditID == auditID {
						eventFound = true
						for k, expectedVal := range expectedEventFields {
							eventField, ok := event[k]
							if !assert.Truef(t, ok, "missing field %q in audit event %q (%s)", k, auditID, base.AuditEvents[auditID].Name) {
								continue
							}
							if expectedVal != auditFieldValueIgnored {
								assert.Equalf(t, expectedVal, eventField, "unexpected value for field %q in audit event %q (%s)", k, auditID, base.AuditEvents[auditID].Name)
							}
						}
					}

				}
				assert.Truef(t, eventFound, "expected event %s:%v not found in set of events", base.AuditEvents[expectedAuditID].Name, expectedAuditID)
			}

		})
	}
}

// jsonLines unmarshals each line in data as JSON
func jsonLines(t testing.TB, data []byte) []map[string]any {
	lines := bytes.Split(data, []byte("\n"))
	output := make([]map[string]any, 0, len(lines))
	for _, line := range lines {
		if bytes.TrimSpace(line) == nil {
			continue
		}
		var data map[string]any
		require.NoError(t, base.JSONUnmarshal(line, &data))
		output = append(output, data)
	}
	return output
}

func TestAuditDatabaseUpdate(t *testing.T) {
	rt := createAuditLoggingRestTester(t)
	defer rt.Close()

	dbConfig := rt.NewDbConfig()
	dbConfig.Logging = &DbLoggingConfig{
		Audit: &DbAuditLoggingConfig{
			Enabled: new(true),
			EnabledEvents: new([]uint{
				uint(base.AuditIDUpdateDatabaseConfig),
			}),
		},
	}

	// initialize RestTester
	RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)

	testCases := []struct {
		name   string
		method string
		path   string
		body   string
	}{
		{
			name:   "update sync function",
			method: http.MethodPut,
			path:   "/{{.keyspace}}/_config/sync",
			body:   `function(doc){}`,
		},
		{
			name:   "update import filter",
			method: http.MethodPut,
			path:   "/{{.keyspace}}/_config/import_filter",
			body:   `function(doc){}`,
		},
		{
			name:   "delete sync function",
			method: http.MethodDelete,
			path:   "/{{.keyspace}}/_config/sync",
			body:   ``,
		},
		{
			name:   "delete import filter",
			method: http.MethodDelete,
			path:   "/{{.keyspace}}/_config/import_filter",
			body:   ``,
		},
	}
	for _, testCase := range testCases {
		rt.Run(testCase.name, func(t *testing.T) {
			output := base.AuditLogContents(t, func(t testing.TB) {
				resp := rt.SendAdminRequest(testCase.method, testCase.path, testCase.body)
				RequireStatus(t, resp, http.StatusOK)
			})
			requireValidDatabaseUpdatedEventPayload(rt, output)
		})
	}
}

// requireValidDatabaseUpdatedEventPayload checks the audit log output for at least one database updated event, and validates that each payload can be used validly
func requireValidDatabaseUpdatedEventPayload(rt *RestTester, output []byte) {
	rt.TB().Helper()
	events := bytes.Split(output, []byte("\n"))
	foundEvent := false
	for _, rawEvent := range events {
		if bytes.TrimSpace(rawEvent) == nil {
			continue
		}
		var event struct {
			ID      base.AuditID `json:"id"`
			Payload string       `json:"payload"`
		}
		require.NoError(rt.TB(), base.JSONUnmarshal(rawEvent, &event))
		if event.ID != base.AuditIDUpdateDatabaseConfig {
			continue
		}
		require.NotEmpty(rt.TB(), event.Payload)
		RequireStatus(rt.TB(), rt.SendAdminRequest(http.MethodPost, "/{{.db}}/_config", event.Payload), http.StatusCreated)
		foundEvent = true
	}
	require.True(rt.TB(), foundEvent, "expected audit event not found")
}

func TestRedactConfigAsStr(t *testing.T) {
	testCases := []struct {
		name     string
		input    string
		expected string
		hasError bool
	}{
		{
			name:     "empty",
			input:    "",
			expected: "",
			hasError: true,
		},
		{
			name:     "simple",
			input:    `{"key":"value"}`,
			expected: `{"key":"value"}`,
		},
		{
			name:     "dbConfig",
			input:    string(base.MustJSONMarshal(t, DbConfig{})),
			expected: `{}`,
		},
		{
			name: "dbConfig with password",
			input: string(base.MustJSONMarshal(t, DbConfig{
				BucketConfig: BucketConfig{
					Password: "password",
				},
			})),
			expected: `{"password":"xxxxx"}`,
		},
		{
			name: "dbConfig with password and username",
			input: string(base.MustJSONMarshal(t, DbConfig{
				Users: map[string]*auth.PrincipalConfig{
					"alice": {
						Password: new("password1"),
					},
					"bob": {
						Password: new("password2"),
					},
				},
			})),
			expected: `{"users":{"alice":{"password":"xxxxx"},"bob":{"password":"xxxxx"}}}`,
		},
		{
			name: "dbConfig with replication username and password",
			input: string(base.MustJSONMarshal(t, DbConfig{
				Replications: map[string]*db.ReplicationConfig{
					"replication1": &db.ReplicationConfig{
						Username:       "alice1",
						Password:       "password1",
						RemotePassword: "hunter2",
					},
				},
			})),
			expected: `{"replications":{"replication1":{"replication_id":"","remote":"","username":"alice1","password":"xxxxx","remote_password":"xxxxx","direction":"","continuous":false}}}`,
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := base.TestCtx(t)
			output, err := redactConfigAsStr(ctx, testCase.input)
			if testCase.hasError {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.JSONEq(t, testCase.expected, output)

		})
	}
}

func TestEffectiveUserID(t *testing.T) {
	tempdir := base.TempLogDirWithLoggerRestore(t)
	base.InitializeMemoryLoggers()
	const (
		headerUser   = "user"
		headerDomain = "domain"
		cnfDomain    = "myDomain"
		cnfUser      = "bob"
		realUser     = "alice"
		realDomain   = "sgw"
	)
	reqHeaders := map[string]string{
		"user_header":   fmt.Sprintf(`{"%s": "%s", "%s":"%s"}`, headerDomain, cnfDomain, headerUser, cnfUser),
		"Authorization": GetBasicAuthHeader(t, realUser, RestTesterDefaultUserPassword),
	}

	rt := NewRestTester(t, &RestTesterConfig{
		GuestEnabled:     true,
		PersistentConfig: true,
		MutateStartupConfig: func(config *StartupConfig) {
			config.Unsupported.EffectiveUserHeaderName = new("user_header")
			config.Logging = getAuditLoggingTestConfig(tempdir)
			require.NoError(t, config.SetupAndValidateLogging(base.TestCtx(t)))
		},
	})
	defer rt.Close()
	RequireStatus(t, rt.CreateDatabase("db", rt.NewDbConfig()), http.StatusCreated)
	rt.CreateUser(realUser, nil)

	action := func(t testing.TB) {
		RequireStatus(t, rt.SendRequestWithHeaders(http.MethodGet, "/{{.db}}/", "", reqHeaders), http.StatusOK)
	}
	output := base.AuditLogContents(t, action)
	events := jsonLines(t, output)

	for _, event := range events {
		effective := event[base.AuditEffectiveUserID].(map[string]any)
		assert.Equal(t, cnfDomain, effective[base.AuditFieldEffectiveUserIDDomain])
		assert.Equal(t, cnfUser, effective[base.AuditFieldEffectiveUserIDUser])
		realUserEvent := event[base.AuditFieldRealUserID].(map[string]any)
		assert.Equal(t, realDomain, realUserEvent[base.AuditFieldRealUserIDDomain])
		assert.Equal(t, realUser, realUserEvent[base.AuditFieldRealUserIDUser])
	}
}

func TestAuditReplicationConfig(t *testing.T) {
	rt := createAuditLoggingRestTester(t)
	defer rt.Close()

	dbConfig := rt.NewDbConfig()
	dbConfig.Logging = &DbLoggingConfig{
		Audit: &DbAuditLoggingConfig{
			Enabled: new(true),
			EnabledEvents: new([]uint{
				uint(base.AuditIDISGRCreate),
				uint(base.AuditIDISGRUpdate),
			}),
		},
	}
	RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)

	testCases := []struct {
		name            string
		method          string
		path            string
		body            string
		status          int
		auditID         base.AuditID
		expectedPayload string
	}{
		{
			name:            "create",
			method:          http.MethodPut,
			path:            "/db/_replication/r1",
			body:            `{"remote":"http://remote.example.com:4984/db","remote_username":"alice","remote_password":"password","direction":"pull","continuous":true,"initial_state":"stopped","collections_enabled":true}`,
			status:          http.StatusCreated,
			auditID:         base.AuditIDISGRCreate,
			expectedPayload: `{"replication_id":"r1","remote":"http://remote.example.com:4984/db","remote_username":"alice","remote_password":"xxxxx","direction":"pull","continuous":true,"initial_state":"stopped","collections_enabled":true}`,
		},
		{
			name:            "update filter",
			method:          http.MethodPut,
			path:            "/db/_replication/r1",
			body:            `{"filter":"sync_gateway/bychannel","query_params":{"channels":["A"]}}`,
			status:          http.StatusOK,
			auditID:         base.AuditIDISGRUpdate,
			expectedPayload: `{"replication_id":"r1","filter":"sync_gateway/bychannel","query_params":{"channels":["A"]}}`,
		},
		{
			name:            "update credentials",
			method:          http.MethodPost,
			path:            "/db/_replication/",
			body:            `{"replication_id":"r1","remote_username":"bob","Remote_Password":"password"}`,
			status:          http.StatusOK,
			auditID:         base.AuditIDISGRUpdate,
			expectedPayload: `{"replication_id":"r1","remote_username":"bob","remote_password":"xxxxx"}`,
		},
		{
			name:            "create with deprecated properties",
			method:          http.MethodPut,
			path:            "/db/_replication/r2",
			body:            `{"remote":"http://remote.example.com:4984/db","username":"alice","password":"password","direction":"push","initial_state":"stopped","collections_enabled":true}`,
			status:          http.StatusCreated,
			auditID:         base.AuditIDISGRCreate,
			expectedPayload: `{"replication_id":"r2","remote":"http://remote.example.com:4984/db","username":"alice","password":"xxxxx","direction":"push","initial_state":"stopped","collections_enabled":true}`,
		},
		{
			name:            "create with userinfo",
			method:          http.MethodPut,
			path:            "/db/_replication/r3",
			body:            `{"remote":"http://alice:password@remote.example.com:4984/db","direction":"pull","initial_state":"stopped","collections_enabled":true}`,
			status:          http.StatusCreated,
			auditID:         base.AuditIDISGRCreate,
			expectedPayload: `{"replication_id":"r3","remote":"http://alice:xxxxx@remote.example.com:4984/db","direction":"pull","initial_state":"stopped","collections_enabled":true}`,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			output := base.AuditLogContents(t, func(t testing.TB) {
				RequireStatus(t, rt.SendAdminRequest(tc.method, tc.path, tc.body), tc.status)
			})
			events := jsonLines(t, output)
			require.Len(t, events, 1)
			assert.Equal(t, tc.auditID.String(), fmt.Sprint(events[0][base.AuditFieldID]))
			payload, ok := events[0][base.AuditFieldPayload].(string)
			require.True(t, ok)
			assert.JSONEq(t, tc.expectedPayload, payload)
			rt.WaitForReplicationStatus("r1", db.ReplicationStateStopped)
		})
	}
}

func TestAuditDocumentRead(t *testing.T) {
	rt := createAuditLoggingRestTester(t)
	defer rt.Close()

	dbConfig := rt.NewDbConfig()
	dbConfig.Logging = &DbLoggingConfig{
		Audit: &DbAuditLoggingConfig{
			Enabled: new(true),
			EnabledEvents: new([]uint{
				uint(base.AuditIDDocumentRead),
				uint(base.AuditIDDocumentMetadataRead),
			}),
		},
	}

	RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)

	const docID = "doc1"
	docVersion := rt.CreateTestDoc(docID)
	rt.WaitForPendingChanges()

	type testCase struct {
		name                 string
		method               string
		path                 string
		requestBody          string
		docID                string
		docReadVersions      []string
		docMetadataReadCount int
	}
	testCases := []testCase{
		{
			name:            "get doc",
			method:          http.MethodGet,
			path:            "/{{.keyspace}}/doc1",
			docID:           "doc1",
			docReadVersions: []string{docVersion.RevTreeID},
		},
		{
			name:            "get doc with rev",
			method:          http.MethodGet,
			path:            "/{{.keyspace}}/doc1?rev=" + docVersion.RevTreeID,
			docID:           "doc1",
			docReadVersions: []string{docVersion.RevTreeID},
		},
		{
			name:            "get doc with openrevs",
			method:          http.MethodGet,
			path:            "/{{.keyspace}}/doc1?open_revs=all",
			docID:           "doc1",
			docReadVersions: []string{docVersion.RevTreeID},
		},
		{
			name:   "_bulk_get",
			method: http.MethodPost,
			path:   "/{{.keyspace}}/_bulk_get",
			requestBody: string(base.MustJSONMarshal(t, db.Body{
				"docs": []db.Body{
					{"id": "doc1", "rev": docVersion.RevTreeID},
				},
			})),
			docID:           "doc1",
			docReadVersions: []string{docVersion.RevTreeID},
		},
		{
			// this doesn't actually provide the document body, no audit events
			name:   "_revs_diff",
			method: http.MethodPost,
			path:   "/{{.keyspace}}/_revs_diff",
			requestBody: string(base.MustJSONMarshal(t, db.Body{
				"doc1": []string{docVersion.RevTreeID},
			})),
			docID:           "doc1",
			docReadVersions: nil,
		},
		{
			name:                 "all_docs without body",
			method:               http.MethodGet,
			path:                 "/{{.keyspace}}/_all_docs",
			docID:                "doc1",
			docReadVersions:      nil,
			docMetadataReadCount: 0,
		},
		{
			name:            "all_docs",
			method:          http.MethodGet,
			path:            "/{{.keyspace}}/_all_docs?include_docs=true",
			docID:           "doc1",
			docReadVersions: []string{docVersion.RevTreeID},
		},
		{
			name:                 "all_docs with include_docs=true&channels=true",
			method:               http.MethodGet,
			path:                 "/{{.keyspace}}/_all_docs?include_docs=true&channels=true",
			docID:                "doc1",
			docReadVersions:      []string{docVersion.RevTreeID},
			docMetadataReadCount: 1,
		},
		{
			name:                 "all_docs with channels=true",
			method:               http.MethodGet,
			path:                 "/{{.keyspace}}/_all_docs?channels=true",
			docID:                "doc1",
			docReadVersions:      nil,
			docMetadataReadCount: 1,
		},
		{
			name:                 "all_docs with update_seq=true",
			method:               http.MethodGet,
			path:                 "/{{.keyspace}}/_all_docs?update_seq=true",
			docID:                "doc1",
			docReadVersions:      nil,
			docMetadataReadCount: 1,
		},
		{
			name:                 "all_docs with revs=true",
			method:               http.MethodGet,
			path:                 "/{{.keyspace}}/_all_docs?revs=true",
			docID:                "doc1",
			docReadVersions:      nil,
			docMetadataReadCount: 1,
		},
		{
			name:   "changes no bodies, no audit",
			method: http.MethodGet,
			path:   "/{{.keyspace}}/_changes?since=0",
			docID:  "doc1",
		},
		{
			name:            "changes with include_docs",
			method:          http.MethodGet,
			path:            "/{{.keyspace}}/_changes?since=0&include_docs=true",
			docID:           "doc1",
			docReadVersions: []string{docVersion.RevTreeID},
		},
		{
			name:                 "raw",
			method:               http.MethodGet,
			path:                 "/{{.keyspace}}/_raw/doc1",
			docID:                "doc1",
			docReadVersions:      []string{docVersion.RevTreeID},
			docMetadataReadCount: 1,
		},
		{
			name:   "raw, include doc=false",
			method: http.MethodGet,
			path:   "/{{.keyspace}}/_raw/doc1?include_doc=false",
			docID:  "doc1",
			// raw endpoint issues metadata and not doc read events
			docReadVersions:      nil,
			docMetadataReadCount: 1,
		},
		{
			name:                 "revtree",
			method:               http.MethodGet,
			path:                 "/{{.keyspace}}/_revtree/doc1",
			docID:                "doc1",
			docReadVersions:      nil,
			docMetadataReadCount: 1,
		},
	}
	if base.IsEnterpriseEdition() {
		testCases = append(testCases, testCase{
			name:            "get doc with replicator2",
			method:          http.MethodGet,
			path:            "/{{.keyspace}}/doc1?replicator2=true",
			docID:           "doc1",
			docReadVersions: []string{docVersion.RevTreeID},
		},
		)
	}
	for _, testCase := range testCases {
		rt.Run(testCase.name, func(t *testing.T) {
			output := base.AuditLogContents(t, func(t testing.TB) {
				resp := rt.SendAdminRequest(testCase.method, testCase.path, testCase.requestBody)
				RequireStatus(t, resp, http.StatusOK)
			})
			requireDocumentReadEvents(rt, output, testCase.docID, testCase.docReadVersions)
			requireDocumentMetadataReadEvents(rt, output, testCase.docID, docVersion.RevTreeID, testCase.docMetadataReadCount)
		})
	}
}

// TestNoAuditWhenDisabledAtDb tests to ensure when audit logging is disabled at the db that you will not get any events
// associated with the db in the audit log
func TestNoAuditWhenDisabledAtDb(t *testing.T) {
	rt := createAuditLoggingRestTester(t)
	defer rt.Close()

	dbConfig := rt.NewDbConfig()
	RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)

	// test create/view doc events and assert they don't show in audit log
	output := base.AuditLogContents(t, func(t testing.TB) {
		resp := rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/doc1", `{"key":"value"}`)
		RequireStatus(t, resp, http.StatusCreated)
	})
	events := jsonLines(rt.TB(), output)
	require.Len(t, events, 0)

	output = base.AuditLogContents(t, func(t testing.TB) {
		resp := rt.SendAdminRequest(http.MethodGet, "/{{.keyspace}}/doc1", "")
		RequireStatus(t, resp, http.StatusOK)
	})
	events = jsonLines(rt.TB(), output)
	require.Len(t, events, 0)

	// test event that is enabled by default on db (when audit is enabled)
	output = base.AuditLogContents(t, func(t testing.TB) {
		resp := rt.SendAdminRequest(http.MethodPost, "/{{.db}}/_config", `{"changes_request_plus":true}`)
		RequireStatus(t, resp, http.StatusCreated)
	})
	events = jsonLines(rt.TB(), output)
	require.Len(t, events, 0)
}

func TestAuditAttachmentEvents(t *testing.T) {
	rt := createAuditLoggingRestTester(t)
	defer rt.Close()

	dbConfig := rt.NewDbConfig()
	dbConfig.Logging = &DbLoggingConfig{
		Audit: &DbAuditLoggingConfig{
			Enabled: new(true),
			EnabledEvents: new([]uint{
				uint(base.AuditIDAttachmentCreate),
				uint(base.AuditIDAttachmentRead),
				uint(base.AuditIDAttachmentDelete),
				uint(base.AuditIDAttachmentUpdate),
			}),
		},
	}

	RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)

	testCases := []struct {
		name                  string
		setupCode             func(t testing.TB, docID string) DocVersion
		auditableCode         func(t testing.TB, docID string, docVersion DocVersion)
		attachmentCreateCount int
		attachmentReadCount   int
		attachmentUpdateCount int
		attachmentDeleteCount int
	}{
		{
			name: "add attachment",
			setupCode: func(_ testing.TB, docID string) DocVersion {
				return rt.CreateTestDoc(docID)
			},
			auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
				RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/"+docID+"/attachment1?rev="+docVersion.RevTreeID, "content"), http.StatusCreated)
			},
			attachmentCreateCount: 1,
		},
		{
			name: "add inline attachment",
			setupCode: func(_ testing.TB, docID string) DocVersion {
				return rt.CreateTestDoc(docID)
			},
			auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
				RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/"+docID+"?rev="+docVersion.RevTreeID, `{"_attachments":{"attachment1":{"data": "YQ=="}}}`), http.StatusCreated)
			},
			attachmentCreateCount: 1,
		},
		{
			name: "get attachment with rev",
			setupCode: func(t testing.TB, docID string) DocVersion {
				initialDocVersion := rt.CreateTestDoc(docID)
				RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/"+docID+"/attachment1?rev="+initialDocVersion.RevTreeID, "contentdoc2"), http.StatusCreated)
				docVersion, _ := rt.GetDoc(docID)
				return docVersion
			},
			auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
				RequireStatus(t, rt.SendAdminRequest(http.MethodGet, "/{{.keyspace}}/"+docID+"/attachment1?rev="+docVersion.RevTreeID, ""), http.StatusOK)
			},
			attachmentReadCount: 1,
		},
		{
			name: "bulk_get attachment with rev",
			setupCode: func(t testing.TB, docID string) DocVersion {
				initialDocVersion := rt.CreateTestDoc(docID)
				RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/"+docID+"/attachment1?rev="+initialDocVersion.RevTreeID, "contentdoc2"), http.StatusCreated)
				docVersion, _ := rt.GetDoc(docID)
				return docVersion
			},
			auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
				body := string(base.MustJSONMarshal(t, db.Body{
					"docs": []db.Body{
						{"id": docID, "rev": docVersion.RevTreeID},
					},
				}))
				RequireStatus(t, rt.SendAdminRequest(http.MethodPost, "/{{.keyspace}}/_bulk_get?attachments=true", body), http.StatusOK)
			},

			attachmentReadCount: 1,
		},
		{
			name: "all_docs attachment with rev",
			setupCode: func(_ testing.TB, docID string) DocVersion {
				return rt.CreateTestDoc(docID)
			},
			auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
				RequireStatus(t, rt.SendAdminRequest(http.MethodGet, "/{{.keyspace}}/_all_docs?include_docs=true", ""), http.StatusOK)
			},
		},
		{
			name: "update attachment",
			setupCode: func(t testing.TB, docID string) DocVersion {
				initialDocVersion := rt.CreateTestDoc(docID)
				RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/"+docID+"/attachment1?rev="+initialDocVersion.RevTreeID, "contentdoc2"), http.StatusCreated)
				docVersion, _ := rt.GetDoc(docID)
				return docVersion
			},
			auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
				RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/"+docID+"/attachment1?rev="+docVersion.RevTreeID, "content-update"), http.StatusCreated)
			},
			attachmentUpdateCount: 1,
		},
		{
			name: "update inline attachment",
			setupCode: func(t testing.TB, docID string) DocVersion {
				initialDocVersion := rt.CreateTestDoc(docID)
				RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/"+docID+"/attachment1?rev="+initialDocVersion.RevTreeID, "contentdoc2"), http.StatusCreated)
				docVersion, _ := rt.GetDoc(docID)
				return docVersion
			},
			auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
				RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/"+docID+"?rev="+docVersion.RevTreeID, `{"_attachments":{"attachment1":{"data": "YQ=="}}}`), http.StatusCreated)
			},
			attachmentUpdateCount: 1,
		},
		{
			name: "delete attachment",
			setupCode: func(t testing.TB, docID string) DocVersion {
				initialDocVersion := rt.CreateTestDoc(docID)
				RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/"+docID+"/attachment1?rev="+initialDocVersion.RevTreeID, "contentdoc2"), http.StatusCreated)
				docVersion, _ := rt.GetDoc(docID)
				return docVersion
			},
			auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
				RequireStatus(t, rt.SendAdminRequest(http.MethodDelete, "/{{.keyspace}}/"+docID+"/attachment1?rev="+docVersion.RevTreeID, ""), http.StatusOK)
			},
			attachmentDeleteCount: 1,
		},
		{
			name: "delete inline attachment",
			setupCode: func(t testing.TB, docID string) DocVersion {
				initialDocVersion := rt.CreateTestDoc(docID)
				RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/"+docID+"/attachment1?rev="+initialDocVersion.RevTreeID, "contentdoc2"), http.StatusCreated)
				docVersion, _ := rt.GetDoc(docID)
				return docVersion
			},
			auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
				RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/"+docID+"?rev="+docVersion.RevTreeID, `{"foo": "bar", "_attachments":{}}`), http.StatusCreated)
			},
			attachmentDeleteCount: 1,
		},
	}
	for _, testCase := range testCases {
		rt.Run(testCase.name, func(t *testing.T) {
			attachmentName := "attachment1"
			docID := strings.ReplaceAll(testCase.name, " ", "_")
			docVersion := testCase.setupCode(t, docID)
			output := base.AuditLogContents(t, func(t testing.TB) {
				testCase.auditableCode(t, docID, docVersion)
			})
			postAttachmentVersion, _ := rt.GetDoc(docID)

			requireAttachmentEvents(rt, base.AuditIDAttachmentCreate, output, docID, postAttachmentVersion.RevTreeID, attachmentName, testCase.attachmentCreateCount)
			requireAttachmentEvents(rt, base.AuditIDAttachmentRead, output, docID, postAttachmentVersion.RevTreeID, attachmentName, testCase.attachmentReadCount)
			requireAttachmentEvents(rt, base.AuditIDAttachmentUpdate, output, docID, postAttachmentVersion.RevTreeID, attachmentName, testCase.attachmentUpdateCount)
			// attachments get auto-deleted only without CCV
			if !rt.GetDatabase().CachedCCVEnabled.Load() {
				requireAttachmentEvents(rt, base.AuditIDAttachmentDelete, output, docID, postAttachmentVersion.RevTreeID, attachmentName, testCase.attachmentDeleteCount)
			}

		})
	}
}

func TestAuditDocumentCreateUpdateEvents(t *testing.T) {
	ctx := base.TestCtx(t)
	rt := createAuditLoggingRestTester(t)
	defer rt.Close()

	dbConfig := rt.NewDbConfig()
	dbConfig.Logging = &DbLoggingConfig{
		Audit: &DbAuditLoggingConfig{
			Enabled: new(true),
			EnabledEvents: new([]uint{
				uint(base.AuditIDDocumentCreate),
				uint(base.AuditIDDocumentUpdate),
			}),
		},
	}
	// this is not set automatically for CE
	dbConfig.AutoImport = new(true)

	RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)
	type testCase struct {
		name                string
		setupCode           func(t testing.TB, docID string) DocVersion
		auditableCode       func(t testing.TB, docID string, docVersion DocVersion)
		documentCreateCount int
		documentUpdateCount int
	}
	testCases := []testCase{
		{
			name: "create doc",
			auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
				RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/"+docID, `{"foo": "bar"}`), http.StatusCreated)
			},
			documentCreateCount: 1,
		},
		{
			name: "update doc",
			setupCode: func(_ testing.TB, docID string) DocVersion {
				return rt.CreateTestDoc(docID)
			},
			auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
				RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/"+docID+"?rev="+docVersion.RevTreeID, `{"foo": "bar"}`), http.StatusCreated)
			},
			documentUpdateCount: 1,
		},
	}
	testCases = append(testCases, []testCase{
		{
			name: "import doc",
			auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
				importCount := rt.GetDatabase().DbStats.SharedBucketImport().ImportCount.Value()
				_, err := rt.GetSingleDataStore().Add(ctx, docID, 0, db.Body{"foo": "bar"})
				require.NoError(t, err)
				base.RequireWaitForStat(t, func() int64 {
					return rt.GetDatabase().DbStats.SharedBucketImport().ImportCount.Value()
				}, importCount+1)
			},
		},
		{
			name: "import doc with inline sync meta",
			auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
				_, err := rt.GetSingleDataStore().Add(ctx, docID, 0, []byte(db.RawDocWithInlineSyncData(t)))
				require.NoError(t, err)
				// this may get picked up by auto import or on demand import
				_, _ = rt.GetDoc(docID)
			},
		}}...)
	for _, testCase := range testCases {
		rt.Run(testCase.name, func(t *testing.T) {
			docID := strings.ReplaceAll(testCase.name, " ", "_")
			var docVersion DocVersion
			if testCase.setupCode != nil {
				docVersion = testCase.setupCode(t, docID)
			}
			output := base.AuditLogContents(t, func(t testing.TB) {
				testCase.auditableCode(t, docID, docVersion)
			})
			postAttachmentVersion, _ := rt.GetDoc(docID)
			expectedVersion := postAttachmentVersion.CVOrRevTreeID()
			requireDocumentEvents(rt, base.AuditIDDocumentCreate, output, docID, expectedVersion, testCase.documentCreateCount)
			requireDocumentEvents(rt, base.AuditIDDocumentUpdate, output, docID, expectedVersion, testCase.documentUpdateCount)
		})
	}
}

func TestAuditChangesFeedStart(t *testing.T) {
	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {

		rt := createAuditLoggingRestTester(t)
		defer rt.Close()

		dbConfig := rt.NewDbConfig()
		dbConfig.Logging = &DbLoggingConfig{
			Audit: &DbAuditLoggingConfig{
				Enabled: new(true),
				EnabledEvents: new([]uint{
					uint(base.AuditIDChangesFeedStarted),
				}),
			},
		}

		RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)

		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, nil)
		defer btc.Close()

		const (
			requestUser = "alice"
		)

		rt.CreateUser(requestUser, []string{"*"})

		type testCase struct {
			name           string
			auditableCode  func(t testing.TB, docID string, docVersion DocVersion)
			expectedFields map[string]any // expected fields on changes audit event
		}
		testCases := []testCase{
			{
				name: "get changes",
				auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
					RequireStatus(t, rt.SendUserRequest(http.MethodGet, "/{{.keyspace}}/_changes", "", requestUser), http.StatusOK)
				},
				expectedFields: map[string]any{
					base.AuditFieldFeedType: "normal",
					base.AuditFieldSince:    "0",
				},
			},
			{
				name: "get changes since normal, feed type",
				auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
					RequireStatus(t, rt.SendUserRequest(http.MethodGet, "/{{.keyspace}}/_changes?since=10&feed=normal", "", requestUser), http.StatusOK)
				},
				expectedFields: map[string]any{
					base.AuditFieldFeedType: "normal",
					base.AuditFieldSince:    "10",
				},
			},
			{
				name: "get changes compound since, include_docs",
				auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
					RequireStatus(t, rt.SendUserRequest(http.MethodGet, "/{{.keyspace}}/_changes?since=10:5&include_docs=true", "", requestUser), http.StatusOK)
				},
				expectedFields: map[string]any{
					base.AuditFieldFeedType:    "normal",
					base.AuditFieldIncludeDocs: true,
					base.AuditFieldSince:       "10:5",
				},
			},
			{
				name: "get changes channel filters",
				auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
					RequireStatus(t, rt.SendUserRequest(http.MethodGet, "/{{.keyspace}}/_changes?filter="+base.ByChannelFilter+"&channels=A,B", "", requestUser), http.StatusOK)
				},
				expectedFields: map[string]any{
					base.AuditFieldChannels: []any{"A", "B"},
					base.AuditFieldFeedType: "normal",
					base.AuditFieldFilter:   base.ByChannelFilter,
					base.AuditFieldSince:    "0",
				},
			},
			{
				name: "get changes docid filters",
				auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
					RequireStatus(t, rt.SendUserRequest(http.MethodGet, "/{{.keyspace}}/_changes?filter="+base.DocIDsFilter+"&doc_ids=doc1,doc2", "", requestUser), http.StatusOK)
				},
				expectedFields: map[string]any{
					base.AuditFieldDocIDs:   []any{"doc1", "doc2"},
					base.AuditFieldFeedType: "normal",
					base.AuditFieldFilter:   base.DocIDsFilter,
					base.AuditFieldSince:    "0",
				},
			},
			{
				name: "post changes",
				auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
					requestBody := `{"feed":"normal", "since":10,"filter":"sync_gateway/bychannel","channels":"A,B"}`
					RequireStatus(t, rt.SendUserRequest(http.MethodPost, "/{{.keyspace}}/_changes", requestBody, requestUser), http.StatusOK)
				},
				expectedFields: map[string]any{
					base.AuditFieldChannels: []any{"A", "B"},
					base.AuditFieldFeedType: "normal",
					base.AuditFieldFilter:   base.ByChannelFilter,
					base.AuditFieldSince:    "10",
				},
			},
			{
				name: "get changes admin",
				auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
					RequireStatus(t, rt.SendAdminRequest(http.MethodGet, "/{{.keyspace}}/_changes?since=10", ""), http.StatusOK)
				},
				expectedFields: map[string]any{
					base.AuditFieldFeedType: "normal",
					base.AuditFieldSince:    "10",
				},
			},
			{
				name: "blip changes continuous",
				auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
					btcRunner.StartPull(btc.id)
					btcRunner.WaitForVersion(btc.id, docID, docVersion)
					btcRunner.UnsubPullChanges(btc.id)
				},
				expectedFields: map[string]any{
					base.AuditFieldFeedType: "continuous",
					base.AuditFieldSince:    "0",
				},
			},
			{
				name: "blip changes one shot",
				auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
					btcRunner.StartOneshotPull(btc.id)
					btcRunner.WaitForVersion(btc.id, docID, docVersion)
					btcRunner.UnsubPullChanges(btc.id)
				},
				expectedFields: map[string]any{
					base.AuditFieldFeedType: "normal",
					base.AuditFieldSince:    "0",
				},
			},
			{
				name: "blip changes with channels",
				auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
					btcRunner.StartPullSince(btc.id, BlipTesterPullOptions{Since: "0", Channels: "A,B"})
					btcRunner.WaitForVersion(btc.id, docID, docVersion)
					btcRunner.UnsubPullChanges(btc.id)
				},
				expectedFields: map[string]any{
					base.AuditFieldChannels: []any{"A", "B"},
					base.AuditFieldFeedType: "normal",
					base.AuditFieldFilter:   base.ByChannelFilter,
					base.AuditFieldSince:    "0",
				},
			},
			{
				name: "blip changes with docids",
				auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
					btcRunner.StartPullSince(btc.id, BlipTesterPullOptions{Since: "0", DocIDs: []string{docID, "non_existent"}})
					btcRunner.WaitForVersion(btc.id, docID, docVersion)
					btcRunner.UnsubPullChanges(btc.id)
				},
				expectedFields: map[string]any{
					base.AuditFieldDocIDs:   []any{"blip_changes_with_docids", "non_existent"},
					base.AuditFieldFeedType: "normal",
					base.AuditFieldFilter:   base.DocIDsFilter,
					base.AuditFieldSince:    "0",
				},
			},
			{
				// invalid specification, this would ignore channel filter and only use docids filter
				name: "blip changes with docids and channels",
				auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
					btcRunner.StartPullSince(btc.id, BlipTesterPullOptions{Since: "0", DocIDs: []string{docID, "non_existent"}, Channels: "A,B"})
					btcRunner.WaitForVersion(btc.id, docID, docVersion)
					btcRunner.UnsubPullChanges(btc.id)
				},
				expectedFields: map[string]any{
					base.AuditFieldDocIDs:   []any{"blip_changes_with_docids_and_channels", "non_existent"},
					base.AuditFieldChannels: []any{"A", "B"},
					base.AuditFieldFeedType: "normal",
					base.AuditFieldFilter:   base.DocIDsFilter,
					base.AuditFieldSince:    "0",
				},
			},
			{
				name: "blip changes with compound since",
				auditableCode: func(t testing.TB, docID string, docVersion DocVersion) {
					btcRunner.StartPullSince(btc.id, BlipTesterPullOptions{Since: "10:1"})
					btcRunner.WaitForVersion(btc.id, docID, docVersion)
					btcRunner.UnsubPullChanges(btc.id)
				},
				expectedFields: map[string]any{
					base.AuditFieldFeedType: "normal",
					base.AuditFieldSince:    "10:1",
				},
			},
		}
		for _, testCase := range testCases {
			rt.Run(testCase.name, func(t *testing.T) {
				docID := strings.ReplaceAll(testCase.name, " ", "_")
				docVersion := rt.PutDoc(docID, `{"channels": "A"}`)
				// the auditable code is using changes requests, which can fail if document isn't present yet
				rt.WaitForPendingChanges()
				output := base.AuditLogContents(t, func(t testing.TB) {
					testCase.auditableCode(t, docID, docVersion)
				})

				requireChangesStartEvent(rt.TB(), output, testCase.expectedFields)
			})
		}
	})
}

// requireDocumentMetadataReadEvents validates that there read events for each doc version specified. There should be only audit events for a given docid.
func requireDocumentMetadataReadEvents(rt *RestTester, output []byte, docID string, revid string, count int) {
	rt.TB().Helper()
	events := jsonLines(rt.TB(), output)
	countFound := 0
	for _, event := range events {
		// skip events that are the target eventID
		if base.AuditID(event[base.AuditFieldID].(float64)) != base.AuditIDDocumentMetadataRead {
			continue
		}
		require.Equal[any](rt.TB(), docID, event[base.AuditFieldDocID])
		countFound++
	}
	require.Equal(rt.TB(), count, countFound)
}

// requireDocumentReadEvents validates that there read events for each doc version specified. There should be only audit events for a given docid and it should be revid specified.
func requireDocumentReadEvents(rt *RestTester, output []byte, docID string, docVersions []string) {
	rt.TB().Helper()
	events := jsonLines(rt.TB(), output)
	var docVersionsFound []string
	for _, event := range events {
		// skip events that are the target eventID
		if base.AuditID(event[base.AuditFieldID].(float64)) != base.AuditIDDocumentRead {
			continue
		}
		require.Equal[any](rt.TB(), docID, event[base.AuditFieldDocID])
		docVersionsFound = append(docVersionsFound, event[base.AuditFieldDocVersion].(string))
	}
	require.Len(rt.TB(), docVersions, len(docVersionsFound), "expected exactly %d document read events, got %d", len(docVersions), len(docVersionsFound))
	require.Equal(rt.TB(), docVersions, docVersionsFound)
}

// requireAttachmentEvents validates that an attachment CRUD event occurred in the right number only on the correct document.
func requireAttachmentEvents(rt *RestTester, eventID base.AuditID, output []byte, docID, docVersionStr string, attachmentName string, count int) {
	rt.TB().Helper()
	events := jsonLines(rt.TB(), output)
	countFound := 0
	for _, event := range events {
		// skip events that are the target eventID
		if base.AuditID(event[base.AuditFieldID].(float64)) != eventID {
			continue
		}
		require.Equal[any](rt.TB(), docID, event[base.AuditFieldDocID])
		require.Equal(rt.TB(), docVersionStr, event[base.AuditFieldDocVersion].(string))
		require.Equal[any](rt.TB(), attachmentName, event[base.AuditFieldAttachmentID])
		countFound++
	}
	require.Equal(rt.TB(), count, countFound, "expected exactly %d %s events, got %d", count, base.AuditEvents[eventID].Name, countFound)
}

// requireDocumentEvents validates that a document CRUD event occurred on the right doc ID with the correct channels.
func requireDocumentEvents(rt *RestTester, eventID base.AuditID, output []byte, docID, docVersion string, count int) {
	rt.TB().Helper()
	events := jsonLines(rt.TB(), output)
	countFound := 0
	for _, event := range events {
		// skip events that are the target eventID
		if base.AuditID(event[base.AuditFieldID].(float64)) != eventID {
			continue
		}
		require.Equal[any](rt.TB(), docID, event[base.AuditFieldDocID])
		require.Equal(rt.TB(), docVersion, event[base.AuditFieldDocVersion].(string))
		countFound++
	}
	require.Equal(rt.TB(), count, countFound, "expected exactly %d %s events, got %d", count, base.AuditEvents[eventID].Name, countFound)
}

// requireChangesStartEvent validates that there is a changes start event with the specified fields
func requireChangesStartEvent(t testing.TB, output []byte, expectedFields map[string]any) {
	t.Helper()
	events := jsonLines(t, output)
	found := false
	for _, event := range events {

		if base.AuditID(event[base.AuditFieldID].(float64)) != base.AuditIDChangesFeedStarted {
			continue
		}
		require.False(t, found, "Received more than one changes feed started event")
		found = true

		for fieldID, expectedValue := range expectedFields {
			value, ok := event[fieldID]
			require.True(t, ok, fmt.Sprintf("Expected field %v not present", fieldID))
			require.Equal(t, expectedValue, value)
		}
		for _, fieldName := range []string{
			base.AuditFieldChannels,
			base.AuditFieldDocIDs,
			base.AuditFieldFeedType,
			base.AuditFieldFilter,
			base.AuditFieldIncludeDocs,
			base.AuditFieldSince,
		} {
			if _, ok := expectedFields[fieldName]; !ok {
				require.NotContains(t, maps.Keys(event), fieldName, fmt.Sprintf("Unexpected field %v present", fieldName))
			}
		}
	}
	require.True(t, found, "Did not receive expected changeFeedStart audit event")
}

func createAuditLoggingRestTester(t *testing.T) *RestTester {
	if !base.IsEnterpriseEdition() {
		t.Skip("Audit logging only works in EE")
	}
	tempdir := base.TempLogDirWithLoggerRestore(t)
	base.InitializeMemoryLoggers()
	rt := NewRestTester(t, &RestTesterConfig{
		GuestEnabled:     true, // for blip testing
		PersistentConfig: true,
		SyncFn:           `function(doc) {channel(doc.channels);}`,
		MutateStartupConfig: func(config *StartupConfig) {
			config.Logging = base.LoggingConfig{
				LogFilePath: tempdir,
				Audit: &base.AuditLoggerConfig{
					FileLoggerConfig: base.FileLoggerConfig{
						Enabled:             new(true),
						CollationBufferSize: new(0), // avoid data race in collation with FlushLogBuffers test code
					},
				},
				Console: &base.ConsoleLoggerConfig{
					FileLoggerConfig: base.FileLoggerConfig{
						Enabled:             new(true),
						CollationBufferSize: new(0), // avoid data race in collation with FlushLogBuffers test code
					},
				},
				Error: &base.FileLoggerConfig{
					CollationBufferSize: new(0), // avoid data race in collation with FlushLogBuffers test code
				},
				Warn: &base.FileLoggerConfig{
					CollationBufferSize: new(0), // avoid data race in collation with FlushLogBuffers test code
				},
				Info: &base.FileLoggerConfig{
					Enabled:             new(false),
					CollationBufferSize: new(0), // avoid data race in collation with FlushLogBuffers test code
				},
				Debug: &base.FileLoggerConfig{
					Enabled:             new(false),
					CollationBufferSize: new(0), // avoid data race in collation with FlushLogBuffers test code
				},
				Trace: &base.FileLoggerConfig{
					Enabled:             new(false),
					CollationBufferSize: new(0), // avoid data race in collation with FlushLogBuffers test code
				},
				Stats: &base.FileLoggerConfig{
					CollationBufferSize: new(0), // avoid data race in collation with FlushLogBuffers test code
				},
			}
			require.NoError(t, config.SetupAndValidateLogging(base.TestCtx(t)))
		},
	})
	return rt
}

// TestAuditBlipAttachmentCRUD uses BLIP replication to test attachment CRUD operations and ensures each event is audited correctly.
func TestAuditBlipAttachmentCRUD(t *testing.T) {
	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {

		rt := createAuditLoggingRestTester(t)
		defer rt.Close()

		dbConfig := rt.NewDbConfig()
		dbConfig.Logging = &DbLoggingConfig{
			Audit: &DbAuditLoggingConfig{
				Enabled: new(true),
				EnabledEvents: new([]uint{
					uint(base.AuditIDAttachmentCreate),
					uint(base.AuditIDAttachmentRead),
					uint(base.AuditIDAttachmentDelete),
					uint(base.AuditIDAttachmentUpdate),
				}),
			},
		}

		RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)

		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, nil)
		defer btc.Close()

		testCases := []struct {
			name                  string
			setupCode             func(t testing.TB, docID string) DocVersion
			auditableCode         func(t testing.TB, docID string, docVersion DocVersion)
			attachmentCreateCount int
			attachmentReadCount   int
			attachmentUpdateCount int
			attachmentDeleteCount int
			attachmentName        string
		}{
			{
				name:           "add attachment",
				attachmentName: "attachment1",
				setupCode: func(t testing.TB, docID string) DocVersion {
					attData := base64.StdEncoding.EncodeToString([]byte("attach"))
					return btcRunner.AddRev(btc.id, docID, EmptyDocVersion(), []byte(`{"key":"val","_attachments":{"attachment1":{"data":"`+attData+`"}}}`))
				},
				auditableCode: func(t testing.TB, docID string, version DocVersion) {
					btcRunner.StartPushWithOpts(btc.id, BlipTesterPushOptions{Continuous: false})
					// wait for the doc to be replicated, since that's what we're actually auditing
					rt.WaitForVersion(docID, version)
					base.RequireWaitForStat(t, func() int64 {
						return rt.GetDatabase().DbStats.CBLReplicationPush().AttachmentPushCount.Value()
					}, 1)
				},
				attachmentCreateCount: 1,
			},
		}
		for _, testCase := range testCases {
			rt.Run(testCase.name, func(t *testing.T) {
				docID := strings.ReplaceAll(testCase.name, " ", "_")
				var docVersion DocVersion
				if testCase.setupCode != nil {
					docVersion = testCase.setupCode(t, docID)
				}
				output := base.AuditLogContents(t, func(t testing.TB) {
					testCase.auditableCode(t, docID, docVersion)
				})

				// Known issue: CBG-4484 - We cannot use CV (the version returned from the client in vv mode) to assert for version in attachment events.
				// We don't know the CV when the attachments are being stored and audited (prior to the document write happening).
				rtVersion, _ := rt.GetDoc(docID)
				expectedVersion := rtVersion.RevTreeID

				requireAttachmentEvents(rt, base.AuditIDAttachmentCreate, output, docID, expectedVersion, testCase.attachmentName, testCase.attachmentCreateCount)
				requireAttachmentEvents(rt, base.AuditIDAttachmentRead, output, docID, expectedVersion, testCase.attachmentName, testCase.attachmentReadCount)
				requireAttachmentEvents(rt, base.AuditIDAttachmentUpdate, output, docID, expectedVersion, testCase.attachmentName, testCase.attachmentUpdateCount)
				requireAttachmentEvents(rt, base.AuditIDAttachmentDelete, output, docID, expectedVersion, testCase.attachmentName, testCase.attachmentDeleteCount)
			})
		}
	})
}

// TestAuditLoggingGlobals modifies all the global loggers
func TestAuditLoggingGlobals(t *testing.T) {
	globalFields := map[string]any{
		"global":  "field",
		"global2": "field2",
	}

	globalEnvVarName := "SG_TEST_GLOBAL_AUDIT_LOGGING"

	testCases := []struct {
		name              string
		globalAuditEvents *string
		startupErrorMsg   string
	}{
		{
			name: "no global fields",
		},
		{
			name:              "with global fields",
			globalAuditEvents: new(string(base.MustJSONMarshal(t, globalFields))),
		},
		{
			name:              "invalid json",
			globalAuditEvents: new(`notjson`),
			startupErrorMsg:   "Unable to unmarshal",
		},
		{
			name:              "empty env var",
			globalAuditEvents: new(""),
			startupErrorMsg:   "Unable to unmarshal",
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := base.TestCtx(t)
			logDir := base.TempLogDirWithLoggerRestore(t)
			base.InitializeMemoryLoggers()
			if testCase.globalAuditEvents != nil {
				require.NoError(t, os.Setenv(globalEnvVarName, *testCase.globalAuditEvents))
				defer func() {
					require.NoError(t, os.Unsetenv(globalEnvVarName))
				}()
			} else {
				require.NoError(t, os.Unsetenv(globalEnvVarName))
			}
			startupConfig := DefaultStartupConfig("")
			startupConfig.Logging = getAuditLoggingTestConfig(logDir)
			if testCase.globalAuditEvents != nil {
				startupConfig.Unsupported.AuditInfoProvider = &AuditInfoProviderConfig{
					GlobalInfoEnvVarName: new(globalEnvVarName),
				}
			}
			err := startupConfig.SetupAndValidateLogging(ctx)
			if testCase.startupErrorMsg != "" {
				require.ErrorContains(t, err, testCase.startupErrorMsg)
				return
			}
			require.NoError(t, err)
			output := base.AuditLogContents(t, func(tb testing.TB) {
				base.Audit(ctx, base.AuditIDPublicUserAuthenticated, map[string]any{base.AuditFieldAuthMethod: "basic"})
			})
			var event map[string]any
			require.NoError(t, json.Unmarshal(output, &event))
			require.Contains(t, maps.Keys(event), base.AuditFieldAuthMethod)
			for k, v := range globalFields {
				if testCase.globalAuditEvents != nil {
					require.Equal(t, v, event[k])
				} else {
					require.NotContains(t, maps.Keys(event), k)
				}
			}
		})
	}

}

// TestDatabaseAuditChanges verifies that the expect events are raised when the audit configuration is changed.
// Note: test cases are run sequentially, and depend on ordering, as events are only raised for changes in state
func TestDatabaseAuditChanges(t *testing.T) {

	if !base.IsEnterpriseEdition() {
		t.Skip("Audit logging only works in EE")
	}

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP)

	rt := createAuditLoggingRestTester(t)
	defer rt.Close()

	RequireStatus(t, rt.CreateDatabase("db", rt.NewDbConfig()), http.StatusCreated)

	// Create full db config payloads with audit enabled/disabled, for PUT /_config test cases
	auditEnabledFullConfig := rt.NewDbConfig()
	auditEnabledFullConfig.Logging = &DbLoggingConfig{
		Audit: &DbAuditLoggingConfig{
			Enabled: new(true),
		},
	}
	auditEnabledPutConfigPayload := base.MustJSONMarshal(t, auditEnabledFullConfig)
	auditDisabledPutConfigPayload := base.MustJSONMarshal(t, rt.NewDbConfig())

	type testCase struct {
		name                     string
		method                   string
		path                     string
		requestBody              string
		expectedStatus           int
		expectedEvents           []base.AuditID
		expectedEnabledEventList []any
	}
	testCases := []testCase{
		{
			name:           "disable via _config POST, already disabled",
			method:         http.MethodPost,
			path:           "/{{.db}}/_config",
			requestBody:    `{"logging":{"audit":{"enabled":false}}}`,
			expectedStatus: http.StatusCreated,
			expectedEvents: []base.AuditID{},
		},
		{
			name:           "enable via _config POST",
			method:         http.MethodPost,
			path:           "/{{.db}}/_config",
			requestBody:    `{"logging":{"audit":{"enabled":true}}}`,
			expectedStatus: http.StatusCreated,
			expectedEvents: []base.AuditID{base.AuditIDAuditEnabled},
		},
		{
			name:           "enable via _config POST, already enabled",
			method:         http.MethodPost,
			path:           "/{{.db}}/_config",
			requestBody:    `{"logging":{"audit":{"enabled":true}}}`,
			expectedStatus: http.StatusCreated,
			expectedEvents: []base.AuditID{},
		},
		{
			name:           "disable via _config POST",
			method:         http.MethodPost,
			path:           "/{{.db}}/_config",
			requestBody:    `{"logging":{"audit":{"enabled":false}}}`,
			expectedStatus: http.StatusCreated,
			expectedEvents: []base.AuditID{base.AuditIDAuditDisabled},
		},
		{
			name:           "enable via _config PUT",
			method:         http.MethodPut,
			path:           "/{{.db}}/_config",
			requestBody:    string(auditEnabledPutConfigPayload),
			expectedStatus: http.StatusCreated,
			expectedEvents: []base.AuditID{base.AuditIDAuditEnabled},
		},
		{
			name:           "disable via _config PUT",
			method:         http.MethodPut,
			path:           "/{{.db}}/_config",
			requestBody:    string(auditDisabledPutConfigPayload),
			expectedStatus: http.StatusCreated,
			expectedEvents: []base.AuditID{base.AuditIDAuditDisabled},
		},
		{
			name:           "enable via _config/audit",
			method:         http.MethodPost,
			path:           "/{{.db}}/_config/audit",
			requestBody:    `{"enabled":true}`,
			expectedStatus: http.StatusOK,
			expectedEvents: []base.AuditID{base.AuditIDAuditEnabled},
		},
		{
			name:           "enable via _config/audit, already enabled",
			method:         http.MethodPost,
			path:           "/{{.db}}/_config/audit",
			requestBody:    `{"enabled":true}`,
			expectedStatus: http.StatusOK,
			expectedEvents: []base.AuditID{},
		},
		{
			name:           "disable via _config/audit",
			method:         http.MethodPost,
			path:           "/{{.db}}/_config/audit",
			requestBody:    `{"enabled":false}`,
			expectedStatus: http.StatusOK,
			expectedEvents: []base.AuditID{base.AuditIDAuditDisabled},
		},
		{
			name:           "disable via _config/audit, already disabled",
			method:         http.MethodPost,
			path:           "/{{.db}}/_config/audit",
			requestBody:    `{"enabled":false}`,
			expectedStatus: http.StatusOK,
			expectedEvents: []base.AuditID{},
		},
		{
			name:                     "enable via _config/audit with events PUT",
			method:                   http.MethodPut,
			path:                     "/{{.db}}/_config/audit",
			requestBody:              `{"enabled":true, "events":{"53282":true}}`, // AuditIDPublicUserSessionCreated
			expectedStatus:           http.StatusOK,
			expectedEvents:           []base.AuditID{base.AuditIDAuditEnabled},
			expectedEnabledEventList: []any{float64(base.AuditIDPublicUserSessionCreated)},
		},
		{
			name:           "disable via _config/audit with events PUT",
			method:         http.MethodPut,
			path:           "/{{.db}}/_config/audit",
			requestBody:    `{"enabled":false, "events":{"53282":true}}`, // AuditIDPublicUserSessionCreated
			expectedStatus: http.StatusOK,
			expectedEvents: []base.AuditID{base.AuditIDAuditDisabled},
		},
		{
			name:                     "enable via _config/audit with events POST",
			method:                   http.MethodPost,
			path:                     "/{{.db}}/_config/audit",
			requestBody:              `{"enabled":true, "events":{"53283":true}}`, // AuditIDPublicUserSessionDeleted
			expectedStatus:           http.StatusOK,
			expectedEvents:           []base.AuditID{base.AuditIDAuditEnabled},
			expectedEnabledEventList: []any{float64(base.AuditIDPublicUserSessionCreated), float64(base.AuditIDPublicUserSessionDeleted)},
		},
	}
	for _, testCase := range testCases {
		rt.Run(testCase.name, func(t *testing.T) {
			output := base.AuditLogContents(t, func(t testing.TB) {
				RequireStatus(t, rt.SendAdminRequestWithAuth(testCase.method, testCase.path, testCase.requestBody, base.TestClusterUsername(), base.TestClusterPassword()), testCase.expectedStatus)
			})
			events := jsonLines(t, output)
			for _, expectedEventID := range testCase.expectedEvents {
				found := false
				for _, event := range events {
					eventID := base.AuditID(event[base.AuditFieldID].(float64))
					if eventID == expectedEventID {
						require.Equal[any](rt.TB(), "db", event[base.AuditFieldDatabase])
						if testCase.expectedEnabledEventList != nil {
							require.Equal[any](rt.TB(), testCase.expectedEnabledEventList, event[base.AuditFieldEnabledEvents])
						}
						found = true
					}
				}
				require.True(t, found, fmt.Sprintf("Expected event %v not present", expectedEventID))
			}
		})
	}
}

// TestAuditUserAccessHistoryRead verifies that AuditIDUserAccessHistoryRead is emitted with
// the expected db and username fields when the user access history endpoint is called.
func TestAuditUserAccessHistoryRead(t *testing.T) {
	rt := createAuditLoggingRestTester(t)
	defer rt.Close()

	dbConfig := rt.NewDbConfig()
	dbConfig.Logging = &DbLoggingConfig{
		Audit: &DbAuditLoggingConfig{
			Enabled: new(true),
			EnabledEvents: new([]uint{
				uint(base.AuditIDUserAccessHistoryRead),
			}),
		},
	}
	RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)

	const username = "alice"
	rt.CreateUser(username, []string{"*"})

	output := base.AuditLogContents(t, func(t testing.TB) {
		RequireStatus(t, rt.SendAdminRequest(http.MethodGet, "/db/_user/"+username+"/_access_history", ""), http.StatusOK)
	})
	events := jsonLines(t, output)
	require.Len(t, events, 1)
	event := events[0]
	assert.Equal[any](t, float64(base.AuditIDUserAccessHistoryRead), event[base.AuditFieldID])
	assert.Equal[any](t, "db", event[base.AuditFieldDatabase])
	assert.Equal[any](t, username, event[base.AuditFieldUserName])
}

// TestAuditUserAccessHistoryCompact verifies that AuditIDUserAccessHistoryCompact is emitted
// with the expected db, username, and channels fields when the compact endpoint is called.
func TestAuditUserAccessHistoryCompact(t *testing.T) {
	rt := createAuditLoggingRestTester(t)
	defer rt.Close()

	dbConfig := rt.NewDbConfig()
	dbConfig.Logging = &DbLoggingConfig{
		Audit: &DbAuditLoggingConfig{
			Enabled: new(true),
			EnabledEvents: new([]uint{
				uint(base.AuditIDUserAccessHistoryCompact),
			}),
		},
	}
	RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)

	const username = "alice"
	rt.CreateUser(username, []string{"*"})

	body := `{"channels":{"_default":{"_default":["A","B"]}}}`
	output := base.AuditLogContents(t, func(t testing.TB) {
		RequireStatus(t, rt.SendAdminRequest(http.MethodPost, "/db/_user/"+username+"/_access_history/compact", body), http.StatusOK)
	})
	events := jsonLines(t, output)
	require.Len(t, events, 1)
	event := events[0]
	assert.Equal[any](t, float64(base.AuditIDUserAccessHistoryCompact), event[base.AuditFieldID])
	assert.Equal[any](t, "db", event[base.AuditFieldDatabase])
	assert.Equal[any](t, username, event[base.AuditFieldUserName])
	assert.Equal[any](t, map[string]any{base.DefaultScope: map[string]any{base.DefaultCollection: []any{"A", "B"}}}, event[base.AuditFieldChannels])
}

func TestDocumentChannelHistoryCompactionAudit(t *testing.T) {
	rt := createAuditLoggingRestTester(t)
	defer rt.Close()

	dbConfig := rt.NewDbConfig()
	dbConfig.Logging = &DbLoggingConfig{
		Audit: &DbAuditLoggingConfig{
			Enabled: new(true),
			EnabledEvents: new([]uint{
				uint(base.AuditIDDocumentChannelHistoryCompact),
			}),
		},
	}
	RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)

	testCases := []struct {
		name   string
		docIDs []string
	}{
		{
			name:   "single doc",
			docIDs: []string{"single_doc"},
		},
		{
			name:   "multiple docs",
			docIDs: []string{"multi_doc_1", "multi_doc_2", "multi_doc_3"},
		},
	}

	for _, tc := range testCases {
		rt.Run(tc.name, func(t *testing.T) {
			for _, docID := range tc.docIDs {
				rt.CreateTestDoc(docID)
			}

			body := string(base.MustJSONMarshal(t, CompactDocChannelHistoryRequest{
				Seq: 1,
			}))
			output := base.AuditLogContents(t, func(t testing.TB) {
				for _, docID := range tc.docIDs {
					RequireStatus(t, rt.SendAdminRequest(http.MethodPost, "/{{.keyspace}}/_channel_history/"+docID+"/compact", body), http.StatusOK)
				}
			})

			for _, docID := range tc.docIDs {
				requireDocChannelAuditEvent(t, output, base.AuditIDDocumentChannelHistoryCompact, docID, "1", []any{})
			}
		})
	}
}

func requireDocChannelAuditEvent(t testing.TB, output []byte, eventID base.AuditID, docID, expectedSeq string, expectedChannels []any) {
	t.Helper()
	events := jsonLines(t, output)
	countFound := 0
	for _, event := range events {
		if base.AuditID(event[base.AuditFieldID].(float64)) != eventID {
			continue
		}
		if event[base.AuditFieldDocID] != docID {
			continue
		}
		countFound++
		require.Equal[any](t, expectedSeq, event[base.AuditFieldSequence])
		require.Equal[any](t, expectedChannels, event[base.AuditFieldChannels])
	}
	require.Equal(t, 1, countFound, "expected exactly 1 %s event for doc %q, got %d",
		base.AuditEvents[eventID].Name, docID, countFound)
}

// getAuditLoggingTestConfig returns a logging config with audit enabled and other loggers configured without collation to avoid CBG-4129
func getAuditLoggingTestConfig(tempdir string) base.LoggingConfig {
	return base.LoggingConfig{
		LogFilePath: tempdir,
		Audit: &base.AuditLoggerConfig{
			FileLoggerConfig: base.FileLoggerConfig{
				Enabled:             new(true),
				CollationBufferSize: new(0), // avoid data race in collation with FlushLogBuffers test code CBG-4129
			},
		},
		Console: &base.ConsoleLoggerConfig{
			FileLoggerConfig: base.FileLoggerConfig{
				Enabled: new(true),
			},
		},
		Info: &base.FileLoggerConfig{
			Enabled:             new(false),
			CollationBufferSize: new(0), // avoid data race in collation with FlushLogBuffers test code CBG-4129
		},
		Debug: &base.FileLoggerConfig{
			Enabled:             new(false),
			CollationBufferSize: new(0), // avoid data race in collation with FlushLogBuffers test code CBG-4129
		},
		Trace: &base.FileLoggerConfig{
			Enabled:             new(false),
			CollationBufferSize: new(0), // avoid data race in collation with FlushLogBuffers test code CBG-4129
		},
	}
}

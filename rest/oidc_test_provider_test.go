/*
Copyright 2020-Present Couchbase, Inc.

Use of this software is governed by the Business Source License included in
the file licenses/BSL-Couchbase.txt.  As of the Change Date specified in that
file, in accordance with the Business Source License, use of this software will
be governed by the Apache License, Version 2.0, included in the file
licenses/APL2.txt.
*/

package rest

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/couchbase/sync_gateway/auth"
	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/db"
	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
	"github.com/go-jose/go-jose/v4/jwt"
)

func TestCreateJWTToken(t *testing.T) {
	subject := "alice"
	issueURL := "http://127.0.0.1:4984/db/_oidc_testing"
	scopes := make(map[string]struct{})
	scopes["email"] = struct{}{}
	scopes["profile"] = struct{}{}
	authState := AuthState{
		CallbackURL: "http://127.0.0.1:4984/db/_oidc_callback",
		TokenTTL:    5 * time.Minute,
		Scopes:      scopes,
	}
	emailExpected := subject + "@syncgatewayoidctesting.com"
	nicknameExpected := "slim jim"
	tests := []struct {
		name          string              // Unit test name.
		idTokenFormat identityTokenFormat // Specific token format.
		algExpected   string              // Identifies the cryptographic algorithm used to secure the JWS.
		kidExpected   string              // Key Identifier; the hint indicating which key was used to secure the JWS.
		typExpected   any                 // Key Type; identifies the family of algorithms used with this key.
		x5tExpected   any                 // X.509 Certificate Thumbprint; used to identify specific certificates.
		verExpected   int                 // Version number; used in IBM Cloud App ID format.
	}{{
		name:          "create token in default format",
		idTokenFormat: defaultFormat,
		algExpected:   oidc.RS256,
		typExpected:   "JWT",
	}, {
		name:          "create token in IBM Cloud App ID format",
		idTokenFormat: ibmCloudAppIDFormat,
		algExpected:   oidc.RS256,
		typExpected:   "JWT",
		kidExpected:   testProviderKeyIdentifier,
		verExpected:   4,
	}, {
		name:          "create token in Microsoft Azure Active Directory V2.0 format",
		idTokenFormat: microsoftAzureADV2Format,
		algExpected:   oidc.RS256,
		typExpected:   "JWT",
		kidExpected:   testProviderKeyIdentifier,
		x5tExpected:   testProviderKeyIdentifier,
	}, {
		name:          "create token in Yahoo! format",
		idTokenFormat: yahooFormat,
		algExpected:   oidc.RS256,
		kidExpected:   testProviderKeyIdentifier,
	}}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			authState.IdentityTokenFormat = test.idTokenFormat
			rawToken, err := createJWT(subject, issueURL, authState)
			assert.NoError(t, err, "Couldn't to create JSON Web Token")
			assert.NotEmpty(t, rawToken, "Empty token received")
			token, err := jwt.ParseSigned(rawToken, auth.SupportedAlgorithmsSlice)
			require.NoError(t, err, "Error parsing signed token")
			claims := &jwt.Claims{}
			customClaims := &CustomClaims{}
			err = token.UnsafeClaimsWithoutVerification(claims, customClaims)
			require.NoError(t, err, "Error parsing signed token")
			jwtHeader := token.Headers[0]
			assert.Equal(t, test.algExpected, jwtHeader.Algorithm, "algorithm mismatch")
			assert.Equal(t, test.typExpected, jwtHeader.ExtraHeaders["typ"], "token type mismatch")
			assert.Equal(t, test.x5tExpected, jwtHeader.ExtraHeaders["x5t"], "certificate thumbprint mismatch")
			assert.Equal(t, test.kidExpected, jwtHeader.KeyID, "key id mismatch")
			assert.Equal(t, subject, claims.Subject, "Subject mismatch")
			assert.Equal(t, issueURL, claims.Issuer, "Issuer mismatch")
			assert.Equal(t, nicknameExpected, customClaims.Nickname, "Nickname mismatch")
			assert.Equal(t, emailExpected, customClaims.Email, "Email mismatch")
		})
	}
}

func TestExtractSubjectFromRefreshToken(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelDebug, base.KeyAuth)
	ctx := base.TestCtx(t)
	// Extract subject from invalid refresh token
	sub, err := extractSubjectFromRefreshToken(ctx, "invalid_refresh_token")
	require.Error(t, err, "invalid refresh token error")
	assert.Contains(t, err.Error(), strconv.Itoa(http.StatusBadRequest))
	assert.Empty(t, sub, "couldn't extract subject from refresh token")

	// Extract subject from a valid refresh token
	subject := "subject"
	accessToken := base64.StdEncoding.EncodeToString([]byte(subject))
	refreshToken := base64.StdEncoding.EncodeToString([]byte(subject + ":::" + accessToken))
	sub, err = extractSubjectFromRefreshToken(ctx, refreshToken)
	require.NoError(t, err, "invalid refresh token error")
	assert.Equal(t, subject, sub)
}

// restTesterConfigWithTestProviderEnabled returns RestTesterConfig with test provider
// enabled single provider configuration.
func restTesterConfigWithTestProviderEnabled() RestTesterConfig {
	providers := auth.OIDCProviderMap{
		"test": &auth.OIDCProvider{
			JWTConfigCommon: auth.JWTConfigCommon{
				Register: true,
				Issuer:   "${baseURL}/db/_oidc_testing",
				ClientID: new("sync_gateway"),
			},
			Name:          "test",
			ValidationKey: new("qux"),
			CallbackURL:   new("${baseURL}/db/_oidc_callback"),
		},
	}
	defaultProvider := "test"
	opts := auth.OIDCOptions{
		Providers:       providers,
		DefaultProvider: &defaultProvider,
	}
	restTesterConfig := RestTesterConfig{
		DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{
			OIDCConfig: &opts,
			Unsupported: &db.UnsupportedOptions{
				OidcTestProvider: &db.OidcTestProviderOptions{
					Enabled: true,
				},
			},
		}},
	}
	return restTesterConfig
}

func TestProviderOIDCAuthWithTlsSkipVerifyEnabled(t *testing.T) {
	restTesterConfig := restTesterConfigWithTestProviderEnabled()
	restTesterConfig.DatabaseConfig.Unsupported.OidcTlsSkipVerify = true
	restTester := NewRestTester(t, &restTesterConfig)
	defer restTester.Close()
	mockSyncGateway := httptest.NewTLSServer(restTester.TestPublicHandler())
	defer mockSyncGateway.Close()
	mockSyncGatewayURL := mockSyncGateway.URL
	provider := restTesterConfig.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
	provider.Issuer = mockSyncGateway.URL + "/db/_oidc_testing"
	provider.CallbackURL = new(mockSyncGateway.URL + "/db/_oidc_callback")

	// Send OpenID Connect request
	authURL := "/db/_oidc?provider=test&offline=true"
	requestURL := mockSyncGatewayURL + authURL
	request, err := http.NewRequest(http.MethodGet, requestURL, nil)
	require.NoError(t, err, "Error creating new request")
	jar, err := cookiejar.New(nil)
	require.NoError(t, err, "Error creating new cookie jar")

	// Set insecureSkipVerify on the test's HTTP client since both the _oidc and _oidc_testing
	// endpoints are being run with the same TLSServer.
	client := base.GetHttpClient(true)
	client.Jar = jar
	response, err := client.Do(request)
	require.NoError(t, err, "Error sending request")
	require.Equal(t, http.StatusOK, response.StatusCode)
	bodyBytes, err := io.ReadAll(response.Body)
	require.NoError(t, err, "Error reading response")
	bodyString := string(bodyBytes)
	require.NoError(t, response.Body.Close(), "Error closing response body")

	// Send authentication request
	requestURL = mockSyncGateway.URL + "/db/_oidc_testing/" + parseAuthURL(bodyString)
	form := url.Values{}
	form.Add("username", "alice")
	form.Add("authenticated", "Return a valid authorization code for this user")
	request, err = http.NewRequest(http.MethodPost, requestURL, bytes.NewBufferString(form.Encode()))
	require.NoError(t, err, "Error creating new request")
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	response, err = client.Do(request)
	require.NoError(t, err, "Error sending request")
	require.Equal(t, http.StatusOK, response.StatusCode)

	var authResponseActual OIDCTokenResponse
	require.NoError(t, err, json.NewDecoder(response.Body).Decode(&authResponseActual))
	require.NoError(t, response.Body.Close(), "Error closing response body")
	assert.NotEmpty(t, authResponseActual.SessionID, "session_id doesn't exist")
	assert.NotEmpty(t, authResponseActual.Username, "session_id doesn't exist")
	assert.NotEmpty(t, authResponseActual.IDToken, "id_token mismatch")
	assert.NotEmpty(t, authResponseActual.RefreshToken, "refresh_token mismatch")
}

func TestProviderOIDCAuthWithTlsSkipVerifyDisabled(t *testing.T) {
	base.LongRunningTest(t)

	restTesterConfig := restTesterConfigWithTestProviderEnabled()
	restTesterConfig.DatabaseConfig.Unsupported.OidcTlsSkipVerify = false
	restTester := NewRestTester(t, &restTesterConfig)
	defer restTester.Close()
	mockSyncGateway := httptest.NewTLSServer(restTester.TestPublicHandler())
	defer mockSyncGateway.Close()
	mockSyncGatewayURL := mockSyncGateway.URL
	provider := restTesterConfig.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
	provider.Issuer = mockSyncGateway.URL + "/db/_oidc_testing"
	provider.CallbackURL = new(mockSyncGateway.URL + "/db/_oidc_callback")

	// Send OpenID Connect request
	authURL := "/db/_oidc?provider=test&offline=true"
	requestURL := mockSyncGatewayURL + authURL
	request, err := http.NewRequest(http.MethodGet, requestURL, nil)
	require.NoError(t, err, "Error creating new request")
	jar, err := cookiejar.New(nil)
	require.NoError(t, err, "Error creating new cookie jar")

	// Set insecureSkipVerify on the test's HTTP client since both the _oidc and _oidc_testing
	// endpoints are being run with the same TLSServer.
	client := base.GetHttpClient(true)
	client.Jar = jar
	response, err := client.Do(request)
	require.NoError(t, err, "Error sending request")
	require.Equal(t, http.StatusInternalServerError, response.StatusCode)
	bodyBytes, err := io.ReadAll(response.Body)
	require.NoError(t, err, "Error reading response")
	bodyString := string(bodyBytes)
	assert.Contains(t, bodyString, "Unable to obtain client for provider")
	require.NoError(t, response.Body.Close(), "Error closing response body")
}

func TestOpenIDConnectTestProviderWithRealWorldToken(t *testing.T) {
	tests := []struct {
		name          string              // Unit test name.
		idTokenFormat identityTokenFormat // Specific token format.
		algExpected   string              // Identifies the cryptographic algorithm used to secure the JWS.
		kidExpected   string              // Key Identifier; the hint indicating which key was used to secure the JWS.
		typExpected   any                 // Key Type; identifies the family of algorithms used with this key.
		x5tExpected   any                 // X.509 Certificate Thumbprint; used to identify specific certificates.
		verExpected   int                 // Version number; used in IBM Cloud App ID format.
	}{{
		name:          "obtain session with bearer token in default format",
		idTokenFormat: defaultFormat,
		algExpected:   oidc.RS256,
		typExpected:   "JWT",
	}, {
		name:          "obtain session with bearer token in IBM Cloud App ID format",
		idTokenFormat: ibmCloudAppIDFormat,
		algExpected:   oidc.RS256,
		typExpected:   "JWT",
		kidExpected:   testProviderKeyIdentifier,
		verExpected:   4,
	}, {
		name:          "obtain session with bearer token in Microsoft Azure Active Directory V2.0 format",
		idTokenFormat: microsoftAzureADV2Format,
		algExpected:   oidc.RS256,
		typExpected:   "JWT",
		kidExpected:   testProviderKeyIdentifier,
		x5tExpected:   testProviderKeyIdentifier,
	}, {
		name:          "obtain session with bearer token in Yahoo! format",
		idTokenFormat: yahooFormat,
		algExpected:   oidc.RS256,
		kidExpected:   testProviderKeyIdentifier,
	}}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			providers := auth.OIDCProviderMap{
				"test": &auth.OIDCProvider{
					JWTConfigCommon: auth.JWTConfigCommon{
						Register:   true,
						Issuer:     "${baseURL}/db/_oidc_testing",
						ClientID:   new("sync_gateway"),
						UserPrefix: "foo",
					},
					Name:          "test",
					ValidationKey: new("qux"),
					CallbackURL:   new("${baseURL}/db/_oidc_callback"),
				},
			}
			defaultProvider := "test"
			opts := auth.OIDCOptions{Providers: providers, DefaultProvider: &defaultProvider}
			restTesterConfig := RestTesterConfig{
				DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{
					OIDCConfig: &opts,
					Unsupported: &db.UnsupportedOptions{
						OidcTestProvider: &db.OidcTestProviderOptions{
							Enabled: true,
						},
					},
				}}}
			restTester := NewRestTester(t,
				&restTesterConfig)
			defer restTester.Close()

			mockSyncGateway := httptest.NewServer(restTester.TestPublicHandler())
			defer mockSyncGateway.Close()
			mockSyncGatewayURL := mockSyncGateway.URL
			provider := restTesterConfig.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
			provider.Issuer = mockSyncGateway.URL + "/db/_oidc_testing"
			provider.CallbackURL = new(mockSyncGateway.URL + "/db/_oidc_callback")
			createUser(t, restTester, "foo_noah")

			// Send OpenID Connect request
			authURL := "/db/_oidc?provider=test&offline=true"
			requestURL := mockSyncGatewayURL + authURL
			request, err := http.NewRequest(http.MethodGet, requestURL, nil)
			require.NoError(t, err, "Error creating new request")
			jar, err := cookiejar.New(nil)
			require.NoError(t, err, "Error creating new cookie jar")
			client := &http.Client{}
			client.Jar = jar
			response, err := client.Do(request)
			require.NoError(t, err, "Error sending request")
			require.Equal(t, http.StatusOK, response.StatusCode)
			bodyBytes, err := io.ReadAll(response.Body)
			require.NoError(t, err, "Error reading response")
			bodyString := string(bodyBytes)
			require.NoError(t, response.Body.Close(), "Error closing response body")

			// Send authentication request
			requestURL = mockSyncGateway.URL + "/db/_oidc_testing/" + parseAuthURL(bodyString)
			form := url.Values{}
			form.Add(formKeyUsername, "noah")
			form.Add(formKeyAuthenticated, "Return a valid authorization code for this user")
			form.Add(formKeyIdTokenFormat, string(test.idTokenFormat))
			request, err = http.NewRequest(http.MethodPost, requestURL, bytes.NewBufferString(form.Encode()))
			require.NoError(t, err, "Error creating new request")
			request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			response, err = client.Do(request)
			require.NoError(t, err, "Error sending request")
			require.Equal(t, http.StatusOK, response.StatusCode)

			var authResponseActual OIDCTokenResponse
			require.NoError(t, err, json.NewDecoder(response.Body).Decode(&authResponseActual))
			require.NoError(t, response.Body.Close(), "Error closing response body")
			assert.NotEmpty(t, authResponseActual.SessionID, "session_id doesn't exist")
			assert.NotEmpty(t, authResponseActual.Username, "session_id doesn't exist")
			assert.NotEmpty(t, authResponseActual.IDToken, "id_token mismatch")
			assert.NotEmpty(t, authResponseActual.RefreshToken, "refresh_token mismatch")

			// Check token header
			token, err := jwt.ParseSigned(authResponseActual.IDToken, auth.SupportedAlgorithmsSlice)
			require.NoError(t, err, "Error parsing signed token")
			claims := &jwt.Claims{}
			customClaims := &CustomClaims{}
			err = token.UnsafeClaimsWithoutVerification(claims, customClaims)
			require.NoError(t, err, "Error parsing signed token")
			jwtHeader := token.Headers[0]
			assert.Equal(t, test.algExpected, jwtHeader.Algorithm, "algorithm mismatch")
			assert.Equal(t, test.typExpected, jwtHeader.ExtraHeaders["typ"], "token type mismatch")
			assert.Equal(t, test.x5tExpected, jwtHeader.ExtraHeaders["x5t"], "certificate thumbprint mismatch")
			assert.Equal(t, test.kidExpected, jwtHeader.KeyID, "key id mismatch")

			// Obtain session with Bearer token
			sessionEndpoint := mockSyncGatewayURL + "/" + restTester.DatabaseConfig.Name + "/_session"
			request, err = http.NewRequest(http.MethodPost, sessionEndpoint, strings.NewReader(`{}`))
			require.NoError(t, err, "Error creating new request")
			request.Header.Add("Authorization", BearerToken+" "+authResponseActual.IDToken)
			response, err = http.DefaultClient.Do(request)
			require.NoError(t, err, "Error sending request with bearer token")
			checkGoodAuthResponse(t, restTester, response, "foo_noah")
		})
	}
}

func TestOIDCWithBasicAuthDisabled(t *testing.T) {
	providers := auth.OIDCProviderMap{
		"test": &auth.OIDCProvider{
			JWTConfigCommon: auth.JWTConfigCommon{
				Register:   true,
				Issuer:     "${baseURL}/db/_oidc_testing",
				ClientID:   new("sync_gateway"),
				UserPrefix: "foo",
			},
			Name:          "test",
			ValidationKey: new("qux"),
			CallbackURL:   new("${baseURL}/db/_oidc_callback"),
		},
	}
	defaultProvider := "test"
	opts := auth.OIDCOptions{Providers: providers, DefaultProvider: &defaultProvider}

	restTesterConfig := RestTesterConfig{
		DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{
			OIDCConfig: &opts,
			Unsupported: &db.UnsupportedOptions{
				OidcTestProvider: &db.OidcTestProviderOptions{
					Enabled: true,
				},
			},
			DisablePasswordAuth: new(true),
		}}}
	restTester := NewRestTester(t,
		&restTesterConfig)
	defer restTester.Close()

	mockSyncGateway := httptest.NewServer(restTester.TestPublicHandler())
	defer mockSyncGateway.Close()
	mockSyncGatewayURL := mockSyncGateway.URL
	provider := restTesterConfig.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
	provider.Issuer = mockSyncGateway.URL + "/db/_oidc_testing"
	provider.CallbackURL = new(mockSyncGateway.URL + "/db/_oidc_callback")
	createUser(t, restTester, "foo_noah")

	// Send OpenID Connect request
	authURL := "/db/_oidc?provider=test&offline=true"
	requestURL := mockSyncGatewayURL + authURL
	request, err := http.NewRequest(http.MethodGet, requestURL, nil)
	require.NoError(t, err, "Error creating new request")
	jar, err := cookiejar.New(nil)
	require.NoError(t, err, "Error creating new cookie jar")
	client := http.Client{}
	client.Jar = jar
	response, err := client.Do(request)
	require.NoError(t, err, "Error sending request")
	require.Equal(t, http.StatusOK, response.StatusCode)
	bodyBytes, err := io.ReadAll(response.Body)
	require.NoError(t, err, "Error reading response")
	bodyString := string(bodyBytes)
	require.NoError(t, response.Body.Close(), "Error closing response body")

	// Send authentication request
	requestURL = mockSyncGateway.URL + "/db/_oidc_testing/" + parseAuthURL(bodyString)
	form := url.Values{}
	form.Add(formKeyUsername, "noah")
	form.Add(formKeyAuthenticated, "Return a valid authorization code for this user")
	form.Add(formKeyIdTokenFormat, string(defaultFormat))
	request, err = http.NewRequest(http.MethodPost, requestURL, bytes.NewBufferString(form.Encode()))
	require.NoError(t, err, "Error creating new request")
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	response, err = client.Do(request)
	require.NoError(t, err, "Error sending request")
	require.Equal(t, http.StatusOK, response.StatusCode)

	var authResponseActual OIDCTokenResponse
	require.NoError(t, err, json.NewDecoder(response.Body).Decode(&authResponseActual))
	require.NoError(t, response.Body.Close(), "Error closing response body")
	assert.NotEmpty(t, authResponseActual.SessionID, "session_id doesn't exist")
	assert.NotEmpty(t, authResponseActual.Username, "session_id doesn't exist")
	assert.NotEmpty(t, authResponseActual.IDToken, "id_token mismatch")
	assert.NotEmpty(t, authResponseActual.RefreshToken, "refresh_token mismatch")

	// Obtain session with Bearer token
	sessionEndpoint := mockSyncGatewayURL + "/" + restTester.DatabaseConfig.Name + "/_session"
	request, err = http.NewRequest(http.MethodPost, sessionEndpoint, strings.NewReader(`{}`))
	require.NoError(t, err, "Error creating new request")
	request.Header.Add("Authorization", BearerToken+" "+authResponseActual.IDToken)
	response, err = http.DefaultClient.Do(request)
	require.NoError(t, err, "Error sending request with bearer token")
	checkGoodAuthResponse(t, restTester, response, "foo_noah")

	// Now verify that we can perform a trivial request
	request, err = http.NewRequest(http.MethodGet, mockSyncGatewayURL+"/"+restTester.DatabaseConfig.Name, nil)
	require.NoError(t, err, "Error creating new request")
	response, err = client.Do(request)
	require.NoError(t, err, "Error sending request")
	require.Equal(t, http.StatusOK, response.StatusCode)
	require.NoError(t, response.Body.Close(), "Error closing response body")

	// Finally, forget the session and check that we're back to getting a 401, but with no WWW-Authenticate
	client.Jar = nil
	request, err = http.NewRequest(http.MethodGet, mockSyncGatewayURL+"/"+restTester.DatabaseConfig.Name, nil)
	require.NoError(t, err, "Error creating new request")
	response, err = client.Do(request)
	require.NoError(t, err, "Error sending request")
	require.Equal(t, http.StatusUnauthorized, response.StatusCode)
	require.NoError(t, response.Body.Close(), "Error closing response body")
}

func TestOidcTestProviderRequiresOptIn(t *testing.T) {
	endpoints := []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/db/_oidc_testing/.well-known/openid-configuration"},
		{http.MethodGet, "/db/_oidc_testing/authorize"},
		{http.MethodPost, "/db/_oidc_testing/token"},
		{http.MethodGet, "/db/_oidc_testing/certs"},
		{http.MethodPost, "/db/_oidc_testing/authenticate"},
	}
	testCases := []struct {
		name        string
		unsupported *db.UnsupportedOptions
		enabled     bool
	}{
		{name: "enabled", unsupported: &db.UnsupportedOptions{OidcTestProvider: &db.OidcTestProviderOptions{Enabled: true}}, enabled: true},
		{name: "no unsupported block"},
		{name: "no oidc_test_provider block", unsupported: &db.UnsupportedOptions{}},
		{name: "explicitly disabled", unsupported: &db.UnsupportedOptions{OidcTestProvider: &db.OidcTestProviderOptions{Enabled: false}}},
	}
	rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
	defer rt.Close()
	RequireStatus(t, rt.CreateDatabase("db", rt.NewDbConfig()), http.StatusCreated)

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dbConfig := rt.NewDbConfig()
			dbConfig.Unsupported = tc.unsupported
			RequireStatus(t, rt.ReplaceDbConfig("db", dbConfig), http.StatusCreated)
			for _, e := range endpoints {
				resp := rt.SendRequest(e.method, e.path, "")
				if tc.enabled {
					assert.NotEqual(t, http.StatusForbidden, resp.Code, "%s %s", e.method, e.path)
					continue
				}
				assert.Equal(t, errOidcTestProviderDisabled.Status, resp.Code, "%s %s", e.method, e.path)
				assert.Contains(t, resp.Body.String(), errOidcTestProviderDisabled.Message, "%s %s", e.method, e.path)
			}
		})
	}
}

func TestOidcTestProviderWithLocalJWT(t *testing.T) {
	rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
	defer rt.Close()

	dbConfig := rt.NewDbConfig()
	dbConfig.Unsupported = &db.UnsupportedOptions{OidcTestProvider: &db.OidcTestProviderOptions{Enabled: true}}
	dbConfig.LocalJWTConfig = auth.LocalJWTConfig{
		"local": auth.LocalJWTAuthConfig{
			JWTConfigCommon: auth.JWTConfigCommon{
				Issuer:   "http://issuer.example.com",
				ClientID: new("client"),
			},
			Algorithms: []string{"RS256"},
			JWKSURI:    "http://issuer.example.com/jwks",
		},
	}
	RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)
	rt.CreateUser("alice", nil)

	const body = "grant_type=authorization_code&code=YQ=="
	for _, path := range []string{"/db/", "/db/_oidc_testing/token"} {
		t.Run(path, func(t *testing.T) {
			method := http.MethodPost
			if path == "/db/" {
				method = http.MethodGet
			}
			for _, username := range []string{"client", "bob"} {
				headers := map[string]string{
					"Authorization": GetBasicAuthHeader(t, username, "password"),
					"Content-Type":  "application/x-www-form-urlencoded",
				}
				RequireStatus(t, rt.SendRequestWithHeaders(method, path, body, headers), http.StatusUnauthorized)
			}
		})
	}
}

// parseAuthURL returns the authentication URL extracted from user consent form.
func parseAuthURL(html string) string {
	re := regexp.MustCompile(`<form action="(.+)" method`)
	if submatch := re.FindStringSubmatch(html); submatch != nil {
		return submatch[1]
	}
	return ""
}

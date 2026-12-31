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
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/couchbase/sync_gateway/auth"
	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/channels"
	"github.com/couchbase/sync_gateway/db"
	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/gorilla/mux"
)

// A forceError is being used when you want to force an error of type 'forceErrorType'
type forceError struct {
	errorType            forceErrorType // An error type to be forced
	expectedErrorCode    int            // Expected HTTP response code
	expectedErrorMessage string         // Expected HTTP response message
}

// A forceErrorType represents the specific type of forceError to be forced.
type forceErrorType int

const (

	// noCodeErr option forces the /auth API to return a callback URL
	// with no authorization code.
	noCodeErr forceErrorType = iota + 1

	// callbackErr option forces the /auth API to return an auth error
	// in the callback URL with a short error description.
	callbackErr

	// untoldProviderErr option forces the /auth API to return an unknown
	// provider (provider which is not configured) the callback URL.
	untoldProviderErr

	// discoveryErr forces the /.well-known/openid-configuration API to return an
	// error response during custom provider discovery.
	discoveryErr

	// callbackTokenExchangeErr forces the /token API to return an error
	// response while exchanging authorization code for an access token.
	callbackTokenExchangeErr

	// callbackNoIDTokenErr forces the /token API to return no ID token in
	// the response while exchanging authorization code for an access token.
	callbackNoIDTokenErr

	// refreshTokenExchangeErr forces the /token API to return an error
	// response during token refresh.
	refreshTokenExchangeErr

	// refreshNoIDTokenErr forces the /token API to return no ID token in
	// the response during token refresh.
	refreshNoIDTokenErr

	// noAutoRegistrationErr forces SG to return an authentication error when the
	// user tries authenticate through OpenID connect with auto registration is disabled.
	noAutoRegistrationErr

	// notConfiguredProviderErr forces SG to return an authentication error when the
	// user initiate an auth request with a provider which is not configured.
	notConfiguredProviderErr

	// invalidStateErr forces the /auth API to return an invalid state token in the
	// callback URL.
	invalidStateErr
)

// grantType refers to the way a relying party gets an access token.
type grantType int

const (
	// grantTypeAuthCode tells the token endpoint that the
	// relying party is using the authorization code grant type.
	grantTypeAuthCode grantType = iota + 1

	// grantTypeRefreshToken tells the token endpoint that the
	// relying party is using the refresh token grant type.
	grantTypeRefreshToken
)

// BearerToken is used for setting JWT token type as well as the
// prefix for the Authorization HTTP header.
const BearerToken = "Bearer"

// The mockAuthServer represents a mock OAuth2 server for verifying OpenID Connect client code.
// It is not intended to be used as an actual OAuth 2 server. It lacks many features that would
// be required in a classic implementation. See https://tools.ietf.org/html/rfc6749 to know more
// about the OAuth 2.0 Authorization Framework specification.
type mockAuthServer struct {

	// URL represents base URL of the OAuth2 server of the
	// form http://ipaddr:port with no trailing slash.
	URL string

	// server is an underlying HTTP server listening on a system-chosen
	// port on the local loopback interface, for use in end-to-end HTTP tests.
	server *httptest.Server

	// The options represents a set of custom options to be injected on mock auth
	// server to generate the response on demand.
	options *options

	// signer represents a signer which takes a payload and produces a signed JWS object.
	signer jose.Signer

	// keys represents set of a public keys in JWK format that enable clients to validate
	// a JSON Web Token (JWT) issued by this OpenID Connect Provider.
	keys []jose.JSONWebKey
}

// options represents a set of settings to be configured on mock auth server
// to simulate the specific authentication behavior during test execution.
type options struct {

	// OpenID Connect  Provider Issuer URL
	issuer string

	// forceError represents a specific error expected by the relying party.
	forceError forceError

	// grantType refers to the way a relying party gets an access token.
	grantType grantType

	// tokenResponse represents the token response from SG on successful authentication.
	tokenResponse OIDCTokenResponse

	// claims represents a set of primary and secondary claims to be used to create the ID token.
	claims claimSet
}

// The newMockAuthServer returns a new mock OAuth Server but doesn't start it.
// The caller should call Start when needed, to start it up.
func newMockAuthServer() (*mockAuthServer, error) {
	server := new(mockAuthServer)
	if err := server.setupSignerWithKeys(); err != nil {
		return nil, err
	}
	server.options = new(options)
	return server, nil
}

// setupSignerWithKeys sets up an RSA signer to sign the token and a set of public keys in JWK format
// that enable clients to validate a JSON Web Token (JWT) issued by this OpenID Connect Provider.
// Returns an error if there is any failure in generating RSA key pairs or creating a new RSA signer.
func (s *mockAuthServer) setupSignerWithKeys() error {
	rsaPrivateKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return err
	}
	signingKey := jose.SigningKey{Algorithm: jose.RS256, Key: rsaPrivateKey}
	var signerOptions = jose.SignerOptions{}
	signerOptions.WithType("JWT")
	s.signer, err = jose.NewSigner(signingKey, &signerOptions)
	if err != nil {
		return err
	}
	s.keys = []jose.JSONWebKey{{Key: &rsaPrivateKey.PublicKey, KeyID: "kid", Use: "sig"}}
	return nil
}

// Start registers mock handlers and starts the mock OAuth server.
// The caller should call Shutdown when finished, to shut it down.
func (s *mockAuthServer) Start() {
	router := mux.NewRouter()
	router.HandleFunc(auth.GetStandardDiscoveryEndpoint("/{provider}"), s.discoveryHandler).Methods(http.MethodGet)
	router.HandleFunc("/{provider}/auth", s.authHandler).Methods(http.MethodGet, http.MethodPost)
	router.HandleFunc("/{provider}/token", s.tokenHandler).Methods(http.MethodPost)
	router.HandleFunc("/{provider}/keys", s.keysHandler).Methods(http.MethodGet)
	s.server = httptest.NewServer(router)
	s.URL = s.server.URL
}

// Shutdown shuts down the underlying httptest server and blocks
// until all outstanding requests on that server have completed.
func (s *mockAuthServer) Shutdown() {
	s.server.Close()
}

// discoveryHandler mocks the provider discovery endpoint with a mock response.
// Makes a JSON document available at the path formed by concatenating the string
// /.well-known/openid-configuration to the Issuer.
func (s *mockAuthServer) discoveryHandler(w http.ResponseWriter, r *http.Request) {
	if s.options.forceError.errorType == discoveryErr {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	issuer := s.options.issuer
	metadata := auth.ProviderMetadata{
		Issuer:                           issuer,
		TokenEndpoint:                    issuer + "/token",
		JwksUri:                          issuer + "/keys",
		AuthorizationEndpoint:            issuer + "/auth",
		IdTokenSigningAlgValuesSupported: []string{"RS256"},
		TokenEndpointAuthMethodsSupported: []string{
			"client_secret_basic",
			"client_secret_post",
			"client_secret_jwt",
			"private_key_jwt",
			"none",
		},
	}
	renderJSON(w, r, http.StatusOK, metadata)
}

// renderJSON renders the response data as "application/json" with the status code.
// It may report status 500 Internal Server Error if there is any failure in converting the
// response data to JSON document.
func renderJSON(w http.ResponseWriter, r *http.Request, statusCode int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	if err := json.NewEncoder(w).Encode(data); err != nil {
		base.ErrorfCtx(r.Context(), "Error rendering JSON response: %s", err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
}

// authHandler mocks the authentication process performed by the OAuth Authorization Server.
// The behavior of authHandler can be modified through the options map when needed.
// Clients are redirected to the specified callback URL after successful authentication.
func (s *mockAuthServer) authHandler(w http.ResponseWriter, r *http.Request) {
	var redirectionURL string
	state := r.URL.Query().Get(requestParamState)
	if s.options.forceError.errorType == invalidStateErr {
		state = "aW52YWxpZCBzdGF0ZQo=" // Invalid state to simulate CSRF
	}
	redirect := r.URL.Query().Get(requestParamRedirectURI)
	if redirect == "" {
		base.ErrorfCtx(r.Context(), "No redirect URL found in auth request")
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	if s.options.forceError.errorType == callbackErr {
		err := "?error=unsupported_response_type&error_description=response_type%20not%20supported"
		redirectionURL = fmt.Sprintf("%s?error=%s", redirect, err)
		http.Redirect(w, r, redirectionURL, http.StatusTemporaryRedirect)
	}
	code, err := base.GenerateRandomSecret()
	if err != nil {
		base.ErrorfCtx(r.Context(), "%s", err.Error())
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	if s.options.forceError.errorType == noCodeErr {
		code = ""
	}
	redirectionURL = fmt.Sprintf("%s?code=%s", redirect, code)
	if state != "" {
		redirectionURL = fmt.Sprintf("%s&state=%s", redirectionURL, state)
	}
	if s.options.forceError.errorType == untoldProviderErr {
		uri, err := auth.SetURLQueryParam(redirectionURL, requestParamProvider, "untold")
		if err != nil {
			base.ErrorfCtx(r.Context(), "error setting untold provider in mock callback URL")
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		redirectionURL = uri
	}
	http.Redirect(w, r, redirectionURL, http.StatusTemporaryRedirect)
}

// tokenHandler handles token handling performed by the OAuth Authorization Server.
// It mocks token response and makes it available as JSON document.
func (s *mockAuthServer) tokenHandler(w http.ResponseWriter, r *http.Request) {
	if (s.options.forceError.errorType == callbackTokenExchangeErr && s.options.grantType == grantTypeAuthCode) ||
		(s.options.forceError.errorType == refreshTokenExchangeErr && s.options.grantType == grantTypeRefreshToken) {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	claims := s.options.claims
	if reflect.DeepEqual(s.options.claims, claimSet{}) {
		claims = claimsAuthentic()
	}
	token, err := s.makeToken(claims)
	if err != nil || token == "" {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	response := OIDCTokenResponse{
		IDToken:      token,
		AccessToken:  "7d1d234f5fde713a94454f268833adcd39835fe8",
		RefreshToken: "e08c77351221346153d09ff64c123b24fc4c1905",
		TokenType:    BearerToken,
		Expires:      300, // Expires in 5 minutes from when the response was generated.
	}
	if (s.options.grantType == grantTypeAuthCode && s.options.forceError.errorType == callbackNoIDTokenErr) ||
		(s.options.grantType == grantTypeRefreshToken && s.options.forceError.errorType == refreshNoIDTokenErr) {
		response.IDToken = ""
	}
	s.options.tokenResponse = response
	renderJSON(w, r, http.StatusOK, response)
}

// claimSet represents a set of public and private claim values.
type claimSet struct {
	primaryClaims   jwt.Claims     // primaryClaims represents public claim values.
	secondaryClaims map[string]any // secondaryClaims represents private claim values.
}

// makeToken creates a default token with an expiry of 5 minutes.
func (s *mockAuthServer) makeToken(claimSet claimSet) (string, error) {
	primaryClaims := claimSet.primaryClaims
	secondaryClaims := claimSet.secondaryClaims
	if primaryClaims.Issuer == "" {
		primaryClaims.Issuer = s.options.issuer
	}
	builder := jwt.Signed(s.signer).Claims(primaryClaims).Claims(secondaryClaims)
	token, err := builder.Serialize()
	if err != nil {
		return "", err
	}
	return token, nil
}

// claimsAuthentic returns an authentic claim set that contains both primary
// and secondary claims.
func claimsAuthentic() claimSet {
	primaryClaims := jwt.Claims{
		ID:       "id0123456789",
		Subject:  "noah",
		Audience: jwt.Audience{"aud1", "aud2", "aud3", "baz"},
		IssuedAt: jwt.NewNumericDate(time.Now()),
		Expiry:   jwt.NewNumericDate(time.Now().Add(5 * time.Minute)),
	}
	secondaryClaims := map[string]any{"email": "noah@foo.com"}
	return claimSet{
		primaryClaims:   primaryClaims,
		secondaryClaims: secondaryClaims,
	}
}

// claimsAuthenticWithUsernameClaim returns an authentic claim set after
// setting the given secondary claims.
func claimsAuthenticWithExtraClaims(extra map[string]any) claimSet {
	claims := claimsAuthentic()
	claims.secondaryClaims = extra
	return claims
}

// claimsAuthenticWithUsernameClaim returns an authentic claim set after
// setting the given claim key and value as secondary claims.
func claimsAuthenticWithUsernameClaim(key string, value any) claimSet {
	return claimsAuthenticWithExtraClaims(map[string]any{key: value})
}

// keysHandler exposes a set of of a public keys in JWK format that enable clients
// to validate a JSON Web Token (JWT) issued by this OpenID Connect Provider.
func (s *mockAuthServer) keysHandler(w http.ResponseWriter, r *http.Request) {
	renderJSON(w, r, http.StatusOK, jose.JSONWebKeySet{Keys: s.keys})
}

// Verifies OpenID Connect callback URL in redirect link is returned in the Location
// header for both oidc and _oidc_challenge requests.
func TestGetOIDCCallbackURL(t *testing.T) {
	base.LongRunningTest(t)

	type test struct {
		name         string
		authURL      string
		issuer       string
		wantProvider string
	}
	tests := []test{
		{
			// Provider should be included in callback URL when the requested provider is not default.
			name:         "requested provider is not default",
			authURL:      "/db/${path}?provider=bar&offline=true",
			wantProvider: "bar",
			issuer:       "${path}/bar",
		}, {
			// Provider should NOT be included in callback URL when the requested provider is not default.
			name:    "requested provider is default",
			authURL: "/db/${path}?provider=foo&offline=true",
			issuer:  "${path}/foo",
		}, {
			// Provider should NOT be included in callback URL when no provider is requested.
			name:    "no provider is requested",
			authURL: "/db/${path}?offline=true",
			issuer:  "${path}/foo",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			providers := auth.OIDCProviderMap{"foo": mockProvider("foo"), "bar": mockProvider("bar")}
			openIDConnectOptions := auth.OIDCOptions{Providers: providers, DefaultProvider: new("foo")}
			rtConfig := RestTesterConfig{DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{OIDCConfig: &openIDConnectOptions}}}
			rt := NewRestTester(t, &rtConfig)
			defer rt.Close()

			mockAuthServer, err := newMockAuthServer()
			require.NoError(t, err, "Error creating mock oauth2 server")
			mockAuthServer.Start()
			defer mockAuthServer.Shutdown()
			refreshProviderConfig(providers, mockAuthServer.URL)
			tc.issuer = strings.ReplaceAll(tc.issuer, "${path}", mockAuthServer.URL)
			mockAuthServer.options.issuer = tc.issuer

			// Check _oidc_challenge behavior
			authURL := strings.ReplaceAll(tc.authURL, "${path}", "_oidc_challenge")
			resp := rt.SendAdminRequest(http.MethodGet, authURL, "")
			require.Equal(t, http.StatusUnauthorized, resp.Code)
			wwwAuthHeader := resp.Header().Get("Www-Authenticate")
			location := regexp.MustCompile(`login="(?P<login>.*?)"`).FindStringSubmatch(wwwAuthHeader)[1]

			require.NotEmpty(t, location, "error extracting location from header")
			locationURL, err := url.Parse(location)
			require.NoError(t, err, "error parsing location URL")
			redirectURI := locationURL.Query().Get(requestParamRedirectURI)
			redirectURL, err := url.Parse(redirectURI)
			require.NoError(t, err, "error parsing redirect_uri URL")
			assert.Equal(t, tc.wantProvider, redirectURL.Query().Get(auth.OIDCAuthProvider))

			// Check _oidc behavior
			authURL = strings.ReplaceAll(tc.authURL, "${path}", "_oidc")
			resp = rt.SendAdminRequest(http.MethodGet, authURL, "")
			require.Equal(t, http.StatusFound, resp.Code)
			location = resp.Header().Get("Location")

			require.NotEmpty(t, location, "error extracting location from header")
			locationURL, err = url.Parse(location)
			require.NoError(t, err, "error parsing location URL")
			redirectURI = locationURL.Query().Get(requestParamRedirectURI)
			redirectURL, err = url.Parse(redirectURI)
			require.NoError(t, err, "error parsing redirect_uri URL")
			assert.Equal(t, tc.wantProvider, redirectURL.Query().Get(auth.OIDCAuthProvider))
		})
	}
}

// mockProvider returns a new OIDCProvider.
func mockProvider(name string) *auth.OIDCProvider {
	return &auth.OIDCProvider{
		Name:          name,
		ValidationKey: new("qux"),
		JWTConfigCommon: auth.JWTConfigCommon{
			ClientID: new("baz"),
		},
	}
}

// mockProviderWith returns an OIDCProvider with the given options applied.
func mockProviderWith(name string, options ...mockProviderOption) *auth.OIDCProvider {
	baseProvider := mockProvider(name)
	for _, opt := range options {
		opt.Apply(baseProvider)
	}
	return baseProvider
}

type mockProviderOption interface {
	Apply(provider *auth.OIDCProvider)
}

type mockProviderRegister struct{}

func (m mockProviderRegister) Apply(provider *auth.OIDCProvider) {
	provider.Register = true
}

type mockProviderIncludeAccessToken struct{}

func (m mockProviderIncludeAccessToken) Apply(provider *auth.OIDCProvider) {
	provider.IncludeAccessToken = true
}

type mockProviderDisableCallbackState struct{}

func (m mockProviderDisableCallbackState) Apply(provider *auth.OIDCProvider) {
	provider.DisableCallbackState = true
}

type mockProviderUsernameClaim struct {
	string
}

func (m mockProviderUsernameClaim) Apply(provider *auth.OIDCProvider) {
	provider.UsernameClaim = m.string
}

type mockProviderUserPrefix struct {
	string
}

func (m mockProviderUserPrefix) Apply(provider *auth.OIDCProvider) {
	provider.UserPrefix = m.string
}

type mockProviderRolesClaim struct {
	string
}

func (m mockProviderRolesClaim) Apply(provider *auth.OIDCProvider) {
	provider.RolesClaim = m.string
}

type mockProviderChannelsClaim struct {
	string
}

func (m mockProviderChannelsClaim) Apply(provider *auth.OIDCProvider) {
	provider.ChannelsClaim = m.string
}

// E2E test that checks OpenID Connect Authorization Code Flow.
func TestOpenIDConnectAuthCodeFlow(t *testing.T) {
	base.LongRunningTest(t)

	type test struct {
		name                string
		providers           auth.OIDCProviderMap
		defaultProvider     string
		authURL             string
		forceAuthError      forceError
		forceRefreshError   forceError
		requireExistingUser bool
	}
	tests := []test{
		{
			// Successful new user authentication against single provider
			// with auto registration and access token enabled.
			name: "successful user registration against single provider",
			providers: auth.OIDCProviderMap{
				"foo": mockProviderWith("foo", mockProviderRegister{}, mockProviderIncludeAccessToken{}, mockProviderUserPrefix{"foo"}),
			},
			defaultProvider: "foo",
			authURL:         "/db/_oidc?provider=foo&offline=true",
		}, {
			// Unsuccessful new user authentication against single provider with
			// auto registration disabled.
			name: "unsuccessful user registration against single provider",
			providers: auth.OIDCProviderMap{
				"foo": mockProvider("foo"),
			},
			defaultProvider: "foo",
			authURL:         "/db/_oidc?provider=foo&offline=true",
			forceAuthError: forceError{
				errorType:            noAutoRegistrationErr,
				expectedErrorCode:    http.StatusUnauthorized,
				expectedErrorMessage: ErrInvalidLogin.Message,
			},
		}, {
			// Successful new user authentication against single provider with auto
			// registration enabled but access token NOT.
			name: "successful user registration against single provider without access token",
			providers: auth.OIDCProviderMap{
				"foo": mockProviderWith("foo", mockProviderRegister{}, mockProviderUserPrefix{"foo"}),
			},
			defaultProvider: "foo",
			authURL:         "/db/_oidc?provider=foo&offline=true",
		}, {
			// Successful new user authentication against multiple providers
			// with auto registration and access token enabled.
			name: "successful user registration against multiple providers",
			providers: auth.OIDCProviderMap{
				"foo": mockProviderWith("foo", mockProviderRegister{}, mockProviderIncludeAccessToken{}, mockProviderUserPrefix{"foo"}),
				"bar": mockProviderWith("bar", mockProviderRegister{}, mockProviderIncludeAccessToken{}, mockProviderUserPrefix{"bar"}),
			},
			defaultProvider: "foo",
			authURL:         "/db/_oidc?provider=foo&offline=true",
		}, {
			// Unsuccessful new user authentication against multiple providers with
			// auto registration disabled.
			name: "unsuccessful user registration against multiple providers",
			providers: auth.OIDCProviderMap{
				"foo": mockProvider("foo"),
				"bar": mockProvider("bar"),
			},
			defaultProvider: "foo",
			authURL:         "/db/_oidc?provider=foo&offline=true",
			forceAuthError: forceError{
				errorType:            noAutoRegistrationErr,
				expectedErrorCode:    http.StatusUnauthorized,
				expectedErrorMessage: ErrInvalidLogin.Message,
			},
		}, {
			// Successful new user authentication against multiple providers with auto
			// registration enabled but access token NOT.
			name: "successful user registration against multiple provider without access token",
			providers: auth.OIDCProviderMap{
				"foo": mockProviderWith("foo", mockProviderRegister{}, mockProviderUserPrefix{"foo"}),
				"bar": mockProviderWith("bar", mockProviderRegister{}, mockProviderUserPrefix{"bar"}),
			},
			defaultProvider: "foo",
			authURL:         "/db/_oidc?provider=foo&offline=true",
		}, {
			// Force /auth API NOT to return code in the callback URL and
			// make sure authentication is unsuccessful.
			name: "unsuccessful auth code received from oauth server",
			providers: auth.OIDCProviderMap{
				"foo": mockProvider("foo"),
			},
			defaultProvider: "foo",
			authURL:         "/db/_oidc?provider=foo&offline=true",
			forceAuthError: forceError{
				errorType:            noCodeErr,
				expectedErrorCode:    http.StatusBadRequest,
				expectedErrorMessage: "Code must be present on oidc callback",
			},
		}, {
			// Force /auth API to return a callback error and make sure
			// authentication is unsuccessful.
			name: "unsuccessful auth callback error received from oauth server",
			providers: auth.OIDCProviderMap{
				"foo": mockProvider("foo"),
			},
			defaultProvider: "foo",
			authURL:         "/db/_oidc?provider=foo&offline=true",
			forceAuthError: forceError{
				errorType:            callbackErr,
				expectedErrorCode:    http.StatusUnauthorized,
				expectedErrorMessage: "callback received an error",
			},
		}, {
			// Force /auth API to return an unknown provider in the callback
			// URL and make sure the authentication request is unsuccessful.
			name: "unsuccessful auth untold provider received from oauth server",
			providers: auth.OIDCProviderMap{
				"foo": mockProvider("foo"),
			},
			defaultProvider: "foo",
			authURL:         "/db/_oidc?provider=foo&offline=true",
			forceAuthError: forceError{
				errorType:            untoldProviderErr,
				expectedErrorCode:    http.StatusBadRequest,
				expectedErrorMessage: "Unable to identify provider for callback request",
			},
		}, {
			// Make sure authentication is unsuccessful when authenticating against a provider
			// which is not configured; i.e., specify a different provider in the auth request URL.
			name: "unsuccessful auth against not configured provider",
			providers: auth.OIDCProviderMap{
				"foo": mockProvider("foo"),
			},
			defaultProvider: "foo",
			authURL:         "/db/_oidc?provider=fred&offline=true", // Configured provider is 'foo', NOT 'fred'.
			forceAuthError: forceError{
				errorType:            notConfiguredProviderErr,
				expectedErrorCode:    http.StatusBadRequest,
				expectedErrorMessage: "OpenID Connect not configured for database",
			},
		}, {
			// Force discovery endpoint to return an error during provider discovery and make sure
			// the authentication is unsuccessful.
			name: "unsuccessful auth due to provider discovery failure",
			providers: auth.OIDCProviderMap{
				"foo": mockProvider("foo"),
			},
			defaultProvider: "foo",
			authURL:         "/db/_oidc?provider=foo&offline=true",
			forceAuthError: forceError{
				errorType:            discoveryErr,
				expectedErrorCode:    http.StatusInternalServerError,
				expectedErrorMessage: "Unable to obtain client for provider",
			},
		}, {
			// Make sure user registration is successful when access type is offline.
			name: "successful user registration with access type not offline",
			providers: auth.OIDCProviderMap{
				"foo": mockProviderWith("foo", mockProviderRegister{}, mockProviderIncludeAccessToken{}, mockProviderUserPrefix{"foo"}),
			},
			defaultProvider: "foo",
			authURL:         "/db/_oidc?provider=foo&offline=false",
		}, {
			// Force /token endpoint to return an error in callback URL while exchanging auth code
			// for a valid token. Make sure authentication is unsuccessful.
			name: "unsuccessful auth token exchange error",
			providers: auth.OIDCProviderMap{
				"foo": mockProvider("foo"),
			},
			defaultProvider: "foo",
			authURL:         "/db/_oidc?provider=foo&offline=true",
			forceAuthError: forceError{
				errorType:            callbackTokenExchangeErr,
				expectedErrorCode:    http.StatusInternalServerError,
				expectedErrorMessage: "",
			},
		}, {
			// Force /token endpoint NOT to return an id_token while exchanging auth code
			// for a valid token. Make sure authentication is unsuccessful.
			name: "unsuccessful auth no id token received from oauth server",
			providers: auth.OIDCProviderMap{
				"foo": mockProvider("foo"),
			},
			defaultProvider: "foo",
			authURL:         "/db/_oidc?provider=foo&offline=true",
			forceAuthError: forceError{
				errorType:            callbackNoIDTokenErr,
				expectedErrorCode:    http.StatusInternalServerError,
				expectedErrorMessage: "",
			},
		}, {
			// Force /token endpoint to return a token exchange error during token refresh.
			// Make sure initial auth request for user registration is successful but subsequent
			// token refresh request is NOT due to exchange error.
			name: "unsuccessful auth token exchange error during token refresh",
			providers: auth.OIDCProviderMap{
				"foo": mockProviderWith("foo", mockProviderRegister{}, mockProviderIncludeAccessToken{}, mockProviderUserPrefix{"foo"}),
			},
			defaultProvider: "foo",
			authURL:         "/db/_oidc?provider=foo&offline=true",
			forceRefreshError: forceError{
				errorType:            refreshTokenExchangeErr,
				expectedErrorCode:    http.StatusInternalServerError,
				expectedErrorMessage: "Unable to refresh token",
			},
		}, {
			// Force /token endpoint NOT to return an id_token during token refresh.
			// Make sure initial auth request for user registration is successful but subsequent
			// token refresh request is NOT due to no id_token in token response.
			name: "unsuccessful auth no id token received during token refresh",
			providers: auth.OIDCProviderMap{
				"foo": mockProviderWith("foo", mockProviderRegister{}, mockProviderIncludeAccessToken{}, mockProviderUserPrefix{"foo"}),
			},
			defaultProvider: "foo",
			authURL:         "/db/_oidc?provider=foo&offline=true",
			forceRefreshError: forceError{
				errorType:            refreshNoIDTokenErr,
				expectedErrorCode:    http.StatusInternalServerError,
				expectedErrorMessage: "",
			},
		}, {
			name: "successful registered user authentication against single provider",
			providers: auth.OIDCProviderMap{
				"foo": mockProviderWith("foo", mockProviderUserPrefix{"foo"}),
			},
			defaultProvider:     "foo",
			authURL:             "/db/_oidc?provider=foo&offline=true",
			requireExistingUser: true,
		}, {
			name: "successful registered user authentication against single provider with access token enabled",
			providers: auth.OIDCProviderMap{
				"foo": mockProviderWith("foo", mockProviderIncludeAccessToken{}, mockProviderUserPrefix{"foo"}),
			},
			defaultProvider:     "foo",
			authURL:             "/db/_oidc?provider=foo&offline=true",
			requireExistingUser: true,
		}, {
			name: "successful registered user authentication against multiple providers",
			providers: auth.OIDCProviderMap{
				"foo": mockProviderWith("foo", mockProviderUserPrefix{"foo"}),
				"bar": mockProviderWith("bar", mockProviderUserPrefix{"bar"}),
			},
			defaultProvider:     "foo",
			authURL:             "/db/_oidc?provider=foo&offline=true",
			requireExistingUser: true,
		}, {
			name: "successful registered user authentication against multiple providers with access token enabled",
			providers: auth.OIDCProviderMap{
				"foo": mockProviderWith("foo", mockProviderIncludeAccessToken{}, mockProviderUserPrefix{"foo"}),
				"bar": mockProviderWith("bar", mockProviderIncludeAccessToken{}, mockProviderUserPrefix{"bar"}),
			},
			defaultProvider:     "foo",
			authURL:             "/db/_oidc?provider=foo&offline=true",
			requireExistingUser: true,
		}, {
			name: "successful new user authentication with callback state disabled",
			providers: auth.OIDCProviderMap{
				"foo": mockProviderWith("foo", mockProviderRegister{}, mockProviderDisableCallbackState{}, mockProviderIncludeAccessToken{}, mockProviderUserPrefix{"foo"}),
			},
			defaultProvider: "foo",
			authURL:         "/db/_oidc?provider=foo&offline=true",
		}, {
			name: "unsuccessful new user authentication against csrf attack",
			providers: auth.OIDCProviderMap{
				"foo": mockProviderWith("foo", mockProviderRegister{}, mockProviderIncludeAccessToken{}),
			},
			defaultProvider: "foo",
			authURL:         "/db/_oidc?provider=foo&offline=true",
			forceAuthError: forceError{
				errorType:            invalidStateErr,
				expectedErrorCode:    http.StatusBadRequest,
				expectedErrorMessage: "State mismatch",
			},
		}, {
			name: "successful registered user authentication with callback state disabled",
			providers: auth.OIDCProviderMap{
				"foo": mockProviderWith("foo", mockProviderDisableCallbackState{}, mockProviderUserPrefix{"foo"}),
			},
			defaultProvider:     "foo",
			authURL:             "/db/_oidc?provider=foo&offline=true",
			requireExistingUser: true,
		}, {
			name: "unsuccessful registered user authentication against csrf attack",
			providers: auth.OIDCProviderMap{
				"foo": mockProviderWith("foo", mockProviderIncludeAccessToken{}),
			},
			defaultProvider: "foo",
			authURL:         "/db/_oidc?provider=foo&offline=true",
			forceAuthError: forceError{
				errorType:            invalidStateErr,
				expectedErrorCode:    http.StatusBadRequest,
				expectedErrorMessage: "State mismatch",
			},
			requireExistingUser: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mockAuthServer, err := newMockAuthServer()
			require.NoError(t, err, "Error creating mock oauth2 server")
			mockAuthServer.Start()
			defer mockAuthServer.Shutdown()

			mockAuthServer.options.issuer = mockAuthServer.URL + "/" + tc.defaultProvider
			refreshProviderConfig(tc.providers, mockAuthServer.URL)

			opts := auth.OIDCOptions{Providers: tc.providers, DefaultProvider: &tc.defaultProvider}
			restTesterConfig := RestTesterConfig{DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{OIDCConfig: &opts}}}
			restTester := NewRestTester(t, &restTesterConfig)
			defer restTester.Close()

			// Create the user first if the test requires a registered user.
			if tc.requireExistingUser {
				createUser(t, restTester, "foo_noah")
			}
			mockSyncGateway := httptest.NewServer(restTester.TestPublicHandler())
			defer mockSyncGateway.Close()
			mockSyncGatewayURL := mockSyncGateway.URL
			mockAuthServer.options.grantType = grantTypeAuthCode
			mockAuthServer.options.forceError = tc.forceAuthError

			// Initiate OpenID Connect Authorization Code flow.
			requestURL := mockSyncGatewayURL + tc.authURL
			request, err := http.NewRequest(http.MethodGet, requestURL, nil)
			require.NoError(t, err, "Error creating new request")
			jar, err := cookiejar.New(nil)
			require.NoError(t, err, "Error creating new cookie jar")
			client := &http.Client{Jar: jar}
			response, err := client.Do(request)
			require.NoError(t, err, "Error sending request")
			defer func() { assert.NoError(t, response.Body.Close()) }()
			if (forceError{}) != tc.forceAuthError {
				assertHttpResponse(t, response, tc.forceAuthError)
				return
			}
			// Validate received token response
			require.Equal(t, http.StatusOK, response.StatusCode)
			var authResponseActual OIDCTokenResponse
			require.NoError(t, err, json.NewDecoder(response.Body).Decode(&authResponseActual))
			assert.NotEmpty(t, authResponseActual.SessionID, "session_id doesn't exist")
			assert.Equal(t, "foo_noah", authResponseActual.Username, "name mismatch")

			authResponseExpected := mockAuthServer.options.tokenResponse
			assert.Equal(t, authResponseExpected.IDToken, authResponseActual.IDToken, "id_token mismatch")
			assert.Equal(t, authResponseExpected.RefreshToken, authResponseActual.RefreshToken, "refresh_token mismatch")
			if tc.providers["foo"].IncludeAccessToken {
				assert.Equal(t, authResponseExpected.AccessToken, authResponseActual.AccessToken, "access_token mismatch")
				assert.Equal(t, authResponseExpected.TokenType, authResponseActual.TokenType, "token_type mismatch")
				assert.True(t, (authResponseExpected.Expires-authResponseActual.Expires) <= 30, "expiry is not within 30 seconds of the expected value: expected %d got: %d", authResponseExpected.Expires, authResponseActual.Expires)
			}

			// Query db endpoint with Bearer token
			var responseBody map[string]any
			dbEndpoint := mockSyncGatewayURL + "/" + restTester.DatabaseConfig.Name
			request, err = http.NewRequest(http.MethodGet, dbEndpoint, nil)
			require.NoError(t, err, "Error creating new request")
			request.Header.Add("Authorization", BearerToken+" "+authResponseActual.IDToken)
			response, err = client.Do(request)
			require.NoError(t, err, "Error sending request with bearer token")
			defer func() { assert.NoError(t, response.Body.Close()) }()
			require.Equal(t, http.StatusOK, response.StatusCode)
			require.NoError(t, json.NewDecoder(response.Body).Decode(&responseBody))
			assert.Equal[any](t, restTester.DatabaseConfig.Name, responseBody["db_name"])

			// Refresh auth token using the refresh token received from OP.
			mockAuthServer.options.forceError = tc.forceRefreshError
			mockAuthServer.options.grantType = grantTypeRefreshToken
			requestURL = mockSyncGatewayURL + "/db/_oidc_refresh?refresh_token=" + authResponseActual.RefreshToken
			request, err = http.NewRequest(http.MethodGet, requestURL, nil)
			require.NoError(t, err, "Error creating new request")
			response, err = client.Do(request)
			require.NoError(t, err, "Error sending request")
			defer func() { assert.NoError(t, response.Body.Close()) }()
			if (forceError{}) != tc.forceRefreshError {
				assertHttpResponse(t, response, tc.forceRefreshError)
				return
			}
			require.Equal(t, http.StatusOK, response.StatusCode)

			// Validate received token refresh response.
			var refreshResponseActual OIDCTokenResponse
			require.NoError(t, err, json.NewDecoder(response.Body).Decode(&refreshResponseActual))
			refreshResponseExpected := mockAuthServer.options.tokenResponse
			assert.NotEmpty(t, refreshResponseActual.SessionID, "session_id doesn't exist")
			assert.Equal(t, "foo_noah", refreshResponseActual.Username, "name mismatch")
			assert.Equal(t, refreshResponseExpected.IDToken, refreshResponseActual.IDToken, "id_token mismatch")
			if tc.providers["foo"].IncludeAccessToken {
				assert.Equal(t, refreshResponseExpected.AccessToken, refreshResponseActual.AccessToken, "access_token mismatch")
				assert.Equal(t, refreshResponseExpected.TokenType, refreshResponseActual.TokenType, "token_type mismatch")
				assert.True(t, (refreshResponseExpected.Expires-refreshResponseActual.Expires) <= 30, "expiry is not within 30 seconds of the expected value: expected %d got: %d", refreshResponseExpected.Expires, refreshResponseActual.Expires)
			}
			// Query db endpoint with Bearer token
			request, err = http.NewRequest(http.MethodGet, dbEndpoint, nil)
			require.NoError(t, err, "Error creating new request")
			request.Header.Add("Authorization", BearerToken+" "+refreshResponseActual.IDToken)
			response, err = client.Do(request)
			require.NoError(t, err, "Error sending request with bearer token")
			defer func() { assert.NoError(t, response.Body.Close()) }()
			require.Equal(t, http.StatusOK, response.StatusCode)
			require.NoError(t, json.NewDecoder(response.Body).Decode(&responseBody))
			assert.Equal[any](t, restTester.DatabaseConfig.Name, responseBody["db_name"])

			// Make a keyspace-scoped request
			request, err = http.NewRequest(http.MethodPut, mockSyncGatewayURL+"/"+restTester.GetSingleKeyspace()+"/doc1", bytes.NewBufferString(`{"foo":"bar"}`))
			require.NoError(t, err, "Error creating new request")
			request.Header.Add("Authorization", BearerToken+" "+refreshResponseActual.IDToken)
			response, err = client.Do(request)
			require.NoError(t, err, "Error sending request with bearer token")
			defer func() { assert.NoError(t, response.Body.Close()) }()
			require.Equal(t, http.StatusCreated, response.StatusCode)
		})
	}
}

// TestOIDCAuthCodeFlowLogging checks what's logged for the callback and refresh requests.
func TestOIDCAuthCodeFlowLogging(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelInfo, base.KeyAll)

	mockAuthServer, err := newMockAuthServer()
	require.NoError(t, err)
	mockAuthServer.Start()
	defer mockAuthServer.Shutdown()

	const providerName = "foo"
	providers := auth.OIDCProviderMap{
		providerName: mockProviderWith(providerName, mockProviderRegister{}, mockProviderIncludeAccessToken{}, mockProviderUserPrefix{"foo"}),
	}
	mockAuthServer.options.issuer = mockAuthServer.URL + "/" + providerName
	refreshProviderConfig(providers, mockAuthServer.URL)

	rt := NewRestTester(t, &RestTesterConfig{DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{
		OIDCConfig: &auth.OIDCOptions{Providers: providers, DefaultProvider: new(providerName)},
	}}})
	defer rt.Close()
	mockSyncGateway := httptest.NewServer(rt.TestPublicHandler())
	defer mockSyncGateway.Close()

	jar, err := cookiejar.New(nil)
	require.NoError(t, err)
	client := &http.Client{Jar: jar}

	requireExpectedLogs := func(t *testing.T, grantType grantType, path string) OIDCTokenResponse {
		mockAuthServer.options.grantType = grantType
		var tokens OIDCTokenResponse
		logs := base.CaptureConsoleLogs(t, func() {
			response, err := client.Get(mockSyncGateway.URL + path)
			require.NoError(t, err)
			defer func() { assert.NoError(t, response.Body.Close()) }()
			require.Equal(t, http.StatusOK, response.StatusCode)
			require.NoError(t, base.JSONDecoder(response.Body).Decode(&tokens))
		})
		require.NotEmpty(t, tokens.IDToken)
		require.NotEmpty(t, tokens.AccessToken)
		require.Contains(t, logs, "Obtained token from Authorization Server for provider "+base.UD(providerName).Redact())
		// assert.NotContains would print all of the logs on failure.
		assert.False(t, strings.Contains(logs, tokens.IDToken), "unexpected id_token")
		assert.False(t, strings.Contains(logs, tokens.AccessToken), "unexpected access_token")
		if tokens.RefreshToken != "" {
			assert.False(t, strings.Contains(logs, tokens.RefreshToken), "unexpected refresh_token")
		}
		return tokens
	}

	tokens := requireExpectedLogs(t, grantTypeAuthCode, "/db/_oidc?provider=foo&offline=true")
	require.NotEmpty(t, tokens.RefreshToken)
	requireExpectedLogs(t, grantTypeRefreshToken, "/db/_oidc_refresh?refresh_token="+url.QueryEscape(tokens.RefreshToken))
}

// assertHttpResponse asserts the forceError against HTTP response.
func assertHttpResponse(t *testing.T, response *http.Response, forceError forceError) {
	t.Helper()
	bodyBytes, err := io.ReadAll(response.Body)
	require.NoError(t, err, "error reading response body")
	assert.Contains(t, string(bodyBytes), forceError.expectedErrorMessage)
	assert.Equal(t, forceError.expectedErrorCode, response.StatusCode)
	require.NoError(t, response.Body.Close(), "error closing response body")
}

// refreshProviderConfig updates the issuer URL and sets the discovery endpoint
// in provider configuration.
func refreshProviderConfig(providers auth.OIDCProviderMap, issuer string) {
	for name, provider := range providers {
		provider.Issuer = issuer + "/" + name
		provider.DiscoveryURI = auth.GetStandardDiscoveryEndpoint(provider.Issuer)
	}
}

// getCookie returns the specified cookie by name if it exists in the given
// set of cookies and nil otherwise.
func getCookie(cookies []*http.Cookie, name string) *http.Cookie {
	for _, cookie := range cookies {
		if cookie.Name == name {
			return cookie
		}
	}
	return nil
}

// createUser creates a user with the specified name.
func createUser(t *testing.T, restTester *RestTester, name string) {
	body := fmt.Sprintf(`{"name":"%s", "password":"pass", "email":"%s@couchbase.com"}`, name, name)
	userEndpoint := fmt.Sprintf("/db/_user/%s", url.QueryEscape(name))
	response := restTester.SendAdminRequest(http.MethodPut, userEndpoint, body)
	RequireStatus(t, response, http.StatusCreated)
	response = restTester.SendAdminRequest(http.MethodGet, userEndpoint, "")
	RequireStatus(t, response, http.StatusOK)
}

// deleteUser deletes the specified user.
func deleteUser(t *testing.T, restTester *RestTester, name string) {
	userEndpoint := fmt.Sprintf("/db/_user/%s", name)
	response := restTester.SendAdminRequest(http.MethodDelete, userEndpoint, "")
	RequireStatus(t, response, http.StatusOK)
	response = restTester.SendAdminRequest(http.MethodGet, userEndpoint, "")
	RequireStatus(t, response, http.StatusNotFound)
}

// createOIDCRequest creates the request with the sessionEndpoint and token put in.
// sessionEndpoint should end with "/_session".
func createOIDCRequest(t *testing.T, sessionEndpoint string, token string) *http.Request {
	request, err := http.NewRequest(http.MethodPost, sessionEndpoint, strings.NewReader(`{}`))
	require.NoError(t, err, "Error creating new request")
	request.Header.Add("Authorization", BearerToken+" "+token)
	return request
}

// E2E test that checks OpenID Connect Implicit Flow.
func TestOpenIDConnectImplicitFlow(t *testing.T) {
	type test struct {
		name                string
		providers           auth.OIDCProviderMap
		defaultProvider     string
		expectedError       forceError
		requireExistingUser bool
	}
	tests := []test{
		{
			// Successful new user authentication against single provider
			// when auto registration is enabled.
			name: "successful user registration against single provider",
			providers: auth.OIDCProviderMap{
				"foo": mockProviderWith("foo", mockProviderRegister{}, mockProviderUserPrefix{"foo"}),
			},
			defaultProvider: "foo",
		}, {
			// Unsuccessful new user authentication against single provider
			// when auto registration is NOT enabled.
			name: "unsuccessful user registration against single provider",
			providers: auth.OIDCProviderMap{
				"foo": mockProvider("foo"),
			},
			defaultProvider: "foo",
			expectedError: forceError{
				expectedErrorCode:    http.StatusUnauthorized,
				expectedErrorMessage: ErrInvalidLogin.Message,
			},
		}, {
			name: "successful registered user authentication against single provider",
			providers: auth.OIDCProviderMap{
				"foo": mockProviderWith("foo", mockProviderUserPrefix{"foo"}),
			},
			defaultProvider:     "foo",
			requireExistingUser: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mockAuthServer, err := newMockAuthServer()
			require.NoError(t, err, "Error creating mock oauth2 server")
			mockAuthServer.Start()
			defer mockAuthServer.Shutdown()
			mockAuthServer.options.issuer = mockAuthServer.URL + "/" + tc.defaultProvider
			refreshProviderConfig(tc.providers, mockAuthServer.URL)

			opts := auth.OIDCOptions{Providers: tc.providers, DefaultProvider: &tc.defaultProvider}
			restTesterConfig := RestTesterConfig{DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{OIDCConfig: &opts}}}
			restTester := NewRestTester(t, &restTesterConfig)
			defer restTester.Close()

			// Create the user first if the test requires a registered user.
			if tc.requireExistingUser {
				createUser(t, restTester, "foo_noah")
			}

			mockSyncGateway := httptest.NewServer(restTester.TestPublicHandler())
			defer mockSyncGateway.Close()
			mockSyncGatewayURL := mockSyncGateway.URL

			token, err := mockAuthServer.makeToken(claimsAuthentic())
			require.NoError(t, err, "Error obtaining signed token from OpenID Connect provider")
			require.NotEmpty(t, token, "Empty token retrieved from OpenID Connect provider")
			sessionEndpoint := mockSyncGatewayURL + "/" + restTester.DatabaseConfig.Name + "/_session"

			request := createOIDCRequest(t, sessionEndpoint, token)
			response, err := http.DefaultClient.Do(request)
			require.NoError(t, err, "Error sending request with bearer token")
			defer func() { assert.NoError(t, response.Body.Close()) }()

			if (forceError{}) != tc.expectedError {
				assertHttpResponse(t, response, tc.expectedError)
				return
			}
			checkGoodAuthResponse(t, restTester, response, "foo_noah")

			// try using cookie in a subsequent keyspace request
			c := getCookie(response.Cookies(), auth.DefaultCookieName)
			resp := restTester.SendRequestWithHeaders(http.MethodPut, "/{{.keyspace}}/doc1", `{"foo":"bar"}`, map[string]string{"Cookie": c.String()})
			RequireStatus(t, resp, http.StatusCreated)

			// try directly using bearer token in a keyspace request
			resp = restTester.SendRequestWithHeaders(http.MethodPut, "/{{.keyspace}}/doc2", `{"foo":"bar"}`, map[string]string{"Authorization": BearerToken + " " + token})
			RequireStatus(t, resp, http.StatusCreated)
		})
	}
}

// TestOpenIDConnectImplicitFlowInitWithKeyspace ensures that a keyspace request that initializes an OIDC provider works correctly and isn't reliant on a database endpoint to initialize the provider first.
func TestOpenIDConnectImplicitFlowInitWithKeyspace(t *testing.T) {
	testProviders := auth.OIDCProviderMap{
		"foo": mockProviderWith("foo", mockProviderUserPrefix{"foo"}),
	}
	defaultProvider := "foo"

	mockAuthServer, err := newMockAuthServer()
	require.NoError(t, err, "Error creating mock oauth2 server")
	mockAuthServer.Start()
	defer mockAuthServer.Shutdown()
	mockAuthServer.options.issuer = mockAuthServer.URL + "/" + defaultProvider
	refreshProviderConfig(testProviders, mockAuthServer.URL)

	opts := auth.OIDCOptions{Providers: testProviders, DefaultProvider: &defaultProvider}
	restTesterConfig := RestTesterConfig{DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{OIDCConfig: &opts}}}
	restTester := NewRestTester(t, &restTesterConfig)
	defer restTester.Close()

	createUser(t, restTester, "foo_noah")

	token, err := mockAuthServer.makeToken(claimsAuthentic())
	require.NoError(t, err, "Error obtaining signed token from OpenID Connect provider")
	require.NotEmpty(t, token, "Empty token retrieved from OpenID Connect provider")

	// try directly using bearer token in a keyspace request
	resp := restTester.SendRequestWithHeaders(http.MethodPut, "/{{.keyspace}}/doc1", `{"foo":"bar"}`, map[string]string{"Authorization": BearerToken + " " + token})
	RequireStatus(t, resp, http.StatusCreated)
}

// TestOpenIDConnectImplicitFlowReuseToken ensures that requests that use the same token containing channel grants don't end up recomputing or updating the user for each use.
func TestOpenIDConnectImplicitFlowReuseToken(t *testing.T) {
	defer db.SuspendSequenceBatching()() // allows assertions on last sequence of the database to hold true when request plus is used

	testProviders := auth.OIDCProviderMap{
		"foo": mockProviderWith("foo", mockProviderUserPrefix{"foo"}, mockProviderChannelsClaim{"channels"}),
	}
	defaultProvider := "foo"

	mockAuthServer, err := newMockAuthServer()
	require.NoError(t, err, "Error creating mock oauth2 server")
	mockAuthServer.Start()
	defer mockAuthServer.Shutdown()
	mockAuthServer.options.issuer = mockAuthServer.URL + "/" + defaultProvider
	refreshProviderConfig(testProviders, mockAuthServer.URL)

	opts := auth.OIDCOptions{Providers: testProviders, DefaultProvider: &defaultProvider}
	restTesterConfig := RestTesterConfig{SyncFn: channels.DocChannelsSyncFunction, DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{OIDCConfig: &opts}}}

	// JWT claim based grants do not support named collections
	restTester := NewRestTesterDefaultCollection(t, &restTesterConfig)
	defer restTester.Close()

	createUser(t, restTester, "foo_noah")

	token, err := mockAuthServer.makeToken(claimsAuthenticWithExtraClaims(map[string]any{"channels": []string{"foo"}}))
	require.NoError(t, err, "Error obtaining signed token from OpenID Connect provider")
	require.NotEmpty(t, token, "Empty token retrieved from OpenID Connect provider")

	// try directly using bearer token in a keyspace request
	resp := restTester.SendRequestWithHeaders(http.MethodPut, "/{{.keyspace}}/doc1", `{"channels":"foo"}`, map[string]string{"Authorization": BearerToken + " " + token})
	RequireStatus(t, resp, http.StatusCreated)
	docSeq := restTester.GetDocumentSequence("doc1")

	restTester.WaitForPendingChanges()

	ctx := base.DatabaseLogCtx(base.TestCtx(t), restTester.GetDatabase().Name, nil)
	u, err := restTester.GetDatabase().Authenticator(ctx).GetUser("foo_noah")
	require.NoError(t, err)
	firstJWTLastUpdated := u.JWTLastUpdated()

	lastSeq, err := restTester.GetDatabase().LastSequence(ctx)
	assert.NoError(t, err)

	// Observing an updated user inside the changes request isn't deterministic, as it depends on the timing of the DCP feed for the principal update made during the changes request...
	// If we send some of these, we can at least compare JWTLastUpdated timestamps to ensure it hasn't changed.
	const numChanges = 10
	var observedUserUpdateCount int64
	for range numChanges {
		resp = restTester.SendRequestWithHeaders(http.MethodGet, fmt.Sprintf("/{{.keyspace}}/_changes?since=%d", docSeq), ``, map[string]string{"Authorization": BearerToken + " " + token})
		RequireStatus(t, resp, http.StatusOK)
		var changesResp ChangesResults
		require.NoError(t, json.Unmarshal(resp.BodyBytes(), &changesResp))
		if !assert.Lenf(t, changesResp.Results, 0, "Expected no changes, got %d: %v", len(changesResp.Results), changesResp) {
			observedUserUpdateCount++
		}
	}
	assert.Equalf(t, int64(0), observedUserUpdateCount, "%d of %d changes observed user update (expected 0)", observedUserUpdateCount, numChanges)

	// since we made no changes to channels, we shouldn't expect the user to actually be updated with a new JWT timestamp.
	u, err = restTester.GetDatabase().Authenticator(ctx).GetUser("foo_noah")
	require.NoError(t, err)
	finalJWTLastUpdated := u.JWTLastUpdated()
	assert.Equal(t, firstJWTLastUpdated, finalJWTLastUpdated)

	finalLastSeq, err := restTester.GetDatabase().LastSequence(ctx)
	assert.NoError(t, err)
	assert.Equal(t, int64(lastSeq), int64(finalLastSeq))

	// add new channel - expect user to be updated after using this new token
	token, err = mockAuthServer.makeToken(claimsAuthenticWithExtraClaims(map[string]any{"channels": []string{"foo", "bar"}}))
	require.NoError(t, err, "Error obtaining signed token from OpenID Connect provider")
	require.NotEmpty(t, token, "Empty token retrieved from OpenID Connect provider")

	// request_plus used here after CBG-3164 found race where grant for channel is after the current sequence at cache
	resp = restTester.SendRequestWithHeaders(http.MethodGet, fmt.Sprintf("/{{.keyspace}}/_changes?request_plus=true&since=%d", docSeq), ``, map[string]string{"Authorization": BearerToken + " " + token})
	RequireStatus(t, resp, http.StatusOK)
	var changesResp ChangesResults
	require.NoError(t, json.Unmarshal(resp.BodyBytes(), &changesResp))
	assert.Lenf(t, changesResp.Results, 1, "Expected user update on changes feed")

	u, err = restTester.GetDatabase().Authenticator(ctx).GetUser("foo_noah")
	require.NoError(t, err)
	postUpdateJWTLastUpdated := u.JWTLastUpdated()
	base.AssertTimeGreaterThan(t, postUpdateJWTLastUpdated, finalJWTLastUpdated)

	postUpdateLastSeq, err := restTester.GetDatabase().LastSequence(ctx)
	assert.NoError(t, err)
	assert.Equal(t, int64(finalLastSeq+1), int64(postUpdateLastSeq))
}

// TestUserAPIReadOnlyFields:
//   - Test regression behaviour found in CBG-3641
//   - Create OIDC config and token to grant a user some channel and roles
//   - Retrieve the user and use this output in PUT request again t the same user, assert no error
//   - Fetch user again and assert that the user config is unchanged
//   - Change the fetched config to omit one of the read only fields and use this as payload against a new PUT to the same user
//   - Assert that the update doesn't error and user config is unchanged
func TestUserAPIReadOnlyFields(t *testing.T) {

	testProviders := auth.OIDCProviderMap{
		"foo": mockProviderWith("foo", mockProviderUserPrefix{"foo"}, mockProviderChannelsClaim{"channels"}, mockProviderRolesClaim{"roles"}),
	}
	defaultProvider := "foo"

	mockAuthServer, err := newMockAuthServer()
	require.NoError(t, err, "Error creating mock oauth2 server")
	mockAuthServer.Start()
	defer mockAuthServer.Shutdown()
	mockAuthServer.options.issuer = mockAuthServer.URL + "/" + defaultProvider
	refreshProviderConfig(testProviders, mockAuthServer.URL)

	opts := auth.OIDCOptions{Providers: testProviders, DefaultProvider: &defaultProvider}
	restTesterConfig := RestTesterConfig{SyncFn: channels.DocChannelsSyncFunction, DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{OIDCConfig: &opts}}}

	// JWT claim based grants do not support named collections
	restTester := NewRestTesterDefaultCollection(t, &restTesterConfig)
	defer restTester.Close()

	createUser(t, restTester, "foo_noah")

	token, err := mockAuthServer.makeToken(claimsAuthenticWithExtraClaims(map[string]any{"channels": []string{"foo"}, "roles": []string{"fooRole"}}))
	require.NoError(t, err, "Error obtaining signed token from OpenID Connect provider")
	require.NotEmpty(t, token, "Empty token retrieved from OpenID Connect provider")

	// use token
	resp := restTester.SendRequestWithHeaders(http.MethodPut, "/{{.keyspace}}/doc1", `{"channels":"foo"}`, map[string]string{"Authorization": BearerToken + " " + token})
	RequireStatus(t, resp, http.StatusCreated)

	// Get user to provide payload for a PUT request
	resp = restTester.SendAdminRequest(http.MethodGet, "/{{.db}}/_user/foo_noah", "")
	RequireStatus(t, resp, http.StatusOK)
	userOutput := resp.Body.String()

	resp = restTester.SendAdminRequest(http.MethodPut, "/{{.db}}/_user/foo_noah", userOutput)
	RequireStatus(t, resp, http.StatusOK)

	// Get user again and unmarshal output
	resp = restTester.SendAdminRequest(http.MethodGet, "/{{.db}}/_user/foo_noah", "")
	RequireStatus(t, resp, http.StatusOK)
	assert.Equal(t, userOutput, resp.Body.String())

	var newInfo auth.PrincipalConfig
	require.NoError(t, base.JSONUnmarshal(resp.Body.Bytes(), &newInfo))

	// omit one of the read only fields to ensure PUT request still works even without all read only fields specified
	newInfo.JWTIssuer = nil
	updatedRequest, err := base.JSONMarshal(&newInfo)
	require.NoError(t, err)

	resp = restTester.SendAdminRequest(http.MethodPut, "/{{.db}}/_user/foo_noah", string(updatedRequest))
	RequireStatus(t, resp, http.StatusOK)

	// assert that the user out put remains unchanged
	resp = restTester.SendAdminRequest(http.MethodGet, "/{{.db}}/_user/foo_noah", "")
	RequireStatus(t, resp, http.StatusOK)
	assert.Equal(t, userOutput, resp.Body.String())
}

// TestAdminAndJWTChannels validates interaction between admin channels and JWT channels, to ensure each are preserved when
// the other is changed
func TestAdminAndJWTChannels(t *testing.T) {

	testProviders := auth.OIDCProviderMap{
		"foo": mockProviderWith("foo", mockProviderUserPrefix{"foo"}, mockProviderChannelsClaim{"channels"}),
	}
	defaultProvider := "foo"

	mockAuthServer, err := newMockAuthServer()
	require.NoError(t, err, "Error creating mock oauth2 server")
	mockAuthServer.Start()
	defer mockAuthServer.Shutdown()
	mockAuthServer.options.issuer = mockAuthServer.URL + "/" + defaultProvider
	refreshProviderConfig(testProviders, mockAuthServer.URL)

	opts := auth.OIDCOptions{Providers: testProviders, DefaultProvider: &defaultProvider}
	restTesterConfig := RestTesterConfig{SyncFn: channels.DocChannelsSyncFunction, DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{OIDCConfig: &opts}}}

	// JWT claim based grants do not support named collections
	restTester := NewRestTesterDefaultCollection(t, &restTesterConfig)
	defer restTester.Close()

	// Create user with admin channels and roles
	ds := restTester.GetSingleDataStore()
	payload := GetUserPayload(t, "foo_noah", "pass", "", ds, []string{"ABC"}, []string{"role1"})
	response := restTester.SendAdminRequest(http.MethodPut, "/db/_user/foo_noah", payload)
	RequireStatus(t, response, http.StatusCreated)

	token, err := mockAuthServer.makeToken(claimsAuthenticWithExtraClaims(map[string]any{"channels": []string{"foo"}}))
	require.NoError(t, err, "Error obtaining signed token from OpenID Connect provider")
	require.NotEmpty(t, token, "Empty token retrieved from OpenID Connect provider")

	// Use bearer token in a keyspace request to update channels
	resp := restTester.SendRequestWithHeaders(http.MethodGet, "/{{.db}}/", "", map[string]string{"Authorization": BearerToken + " " + token})
	RequireStatus(t, resp, http.StatusOK)

	userConfig := restTester.GetUserAdminAPI("foo_noah")
	requireAdminChannels(t, base.SetFromArray([]string{"ABC"}), userConfig, ds)
	requireJWTChannels(t, base.SetFromArray([]string{"foo"}), userConfig, ds)

	// Update the admin channels to DEF, ensure JWT channels are preserved
	payload = GetUserPayload(t, "", "", "", restTester.GetSingleDataStore(), []string{"DEF"}, nil)
	response = restTester.SendAdminRequest(http.MethodPut, "/db/_user/foo_noah", payload)
	RequireStatus(t, response, http.StatusOK)

	userConfig = restTester.GetUserAdminAPI("foo_noah")
	requireAdminChannels(t, base.SetFromArray([]string{"DEF"}), userConfig, ds)
	requireJWTChannels(t, base.SetFromArray([]string{"foo"}), userConfig, ds)

	// Update token to update the channels claim to 'bar'
	updatedToken, err := mockAuthServer.makeToken(claimsAuthenticWithExtraClaims(map[string]any{"channels": []string{"bar"}}))
	require.NoError(t, err, "Error obtaining signed token from OpenID Connect provider")
	require.NotEmpty(t, token, "Empty token retrieved from OpenID Connect provider")
	resp = restTester.SendRequestWithHeaders(http.MethodGet, "/{{.db}}/", "", map[string]string{"Authorization": BearerToken + " " + updatedToken})
	RequireStatus(t, resp, http.StatusOK)

	userConfig = restTester.GetUserAdminAPI("foo_noah")
	requireAdminChannels(t, base.SetFromArray([]string{"DEF"}), userConfig, ds)
	requireJWTChannels(t, base.SetFromArray([]string{"bar"}), userConfig, ds)

	// Update token with no channel claims, ensure it removes JWT channels and preserves admin channels
	updatedToken, err = mockAuthServer.makeToken(claimsAuthenticWithExtraClaims(map[string]any{"otherClaim": "not a channel"}))
	require.NoError(t, err, "Error obtaining signed token from OpenID Connect provider")
	require.NotEmpty(t, token, "Empty token retrieved from OpenID Connect provider")
	resp = restTester.SendRequestWithHeaders(http.MethodGet, "/{{.db}}/", "", map[string]string{"Authorization": BearerToken + " " + updatedToken})
	RequireStatus(t, resp, http.StatusOK)
	userConfig = restTester.GetUserAdminAPI("foo_noah")
	requireAdminChannels(t, base.SetFromArray([]string{"DEF"}), userConfig, ds)
	requireJWTChannels(t, base.Set(nil), userConfig, ds)
}

// checkGoodAuthResponse asserts expected session response values against the given response.
func checkGoodAuthResponse(t *testing.T, rt *RestTester, response *http.Response, username string) {
	var responseBodyExpected map[string]any
	dataStore := rt.GetSingleDataStore()
	require.Equal(t, http.StatusOK, response.StatusCode)
	assert.Equal(t, "application/json", response.Header.Get("Content-Type"))
	var responseBodyActual map[string]any
	require.NoError(t, json.NewDecoder(response.Body).Decode(&responseBodyActual))
	sessionCookie := getCookie(response.Cookies(), auth.DefaultCookieName)
	require.NotNil(t, sessionCookie, "No session cookie found")
	require.NoError(t, response.Body.Close(), "error closing response body")
	if base.IsDefaultCollection(dataStore.ScopeName(), dataStore.CollectionName()) {
		responseBodyExpected = map[string]any{
			"authentication_handlers": []any{
				"default", "cookie",
			},
			"ok": true,
			"userCtx": map[string]any{
				"channels": map[string]any{"!": float64(1)},
				"name":     username,
			},
		}
	} else {
		responseBodyExpected = map[string]any{
			"authentication_handlers": []any{
				"default", "cookie",
			},
			"ok": true,
			"userCtx": map[string]any{
				"channels": any(nil),
				"name":     username,
			},
		}
	}
	assert.Equal(t, responseBodyExpected, responseBodyActual, "Session response mismatch")
}

// E2E test that checks OpenID Connect Implicit Flow edge cases.
func TestOpenIDConnectImplicitFlowEdgeCases(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelInfo, base.KeyAuth, base.KeyHTTP)

	const emailClaim = "email"
	var username = "foo_noah"
	providers := auth.OIDCProviderMap{
		"foo": mockProviderWith("foo", mockProviderRegister{}, mockProviderUserPrefix{"foo"}),
	}
	defaultProvider := "foo"
	mockAuthServer, err := newMockAuthServer()
	require.NoError(t, err, "Error creating mock oauth2 server")
	mockAuthServer.Start()
	defer mockAuthServer.Shutdown()
	mockAuthServer.options.issuer = mockAuthServer.URL + "/" + defaultProvider
	refreshProviderConfig(providers, mockAuthServer.URL)

	opts := auth.OIDCOptions{Providers: providers, DefaultProvider: &defaultProvider}
	restTesterConfig := RestTesterConfig{DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{OIDCConfig: &opts}}}
	restTester := NewRestTester(t, &restTesterConfig)
	defer restTester.Close()

	ctx := restTester.Context()
	mockSyncGateway := httptest.NewServer(restTester.TestPublicHandler())
	defer mockSyncGateway.Close()
	mockSyncGatewayURL := mockSyncGateway.URL
	authenticator := restTester.ServerContext().Database(ctx, "db").Authenticator(base.TestCtx(t))

	sendAuthRequest := func(claimSet claimSet) (*http.Response, error) {
		token, err := mockAuthServer.makeToken(claimSet)
		require.NoError(t, err, "Error obtaining signed token from OpenID Connect provider")
		require.NotEmpty(t, token, "Empty token retrieved from OpenID Connect provider")
		sessionEndpoint := mockSyncGatewayURL + "/" + restTester.DatabaseConfig.Name + "/_session"
		request := createOIDCRequest(t, sessionEndpoint, token)
		return http.DefaultClient.Do(request)
	}

	runBadAuthTest := func(claimSet claimSet) {
		response, err := sendAuthRequest(claimSet)
		defer func() { assert.NoError(t, response.Body.Close()) }()
		require.NoError(t, err, "Error sending request with bearer token")
		expectedAuthError := forceError{
			expectedErrorCode:    http.StatusUnauthorized,
			expectedErrorMessage: ErrInvalidLogin.Message,
		}
		assertHttpResponse(t, response, expectedAuthError)
	}

	runGoodAuthTest := func(claimSet claimSet, username string) {
		response, err := sendAuthRequest(claimSet)
		defer func() { assert.NoError(t, response.Body.Close()) }()
		require.NoError(t, err, "Error sending request with bearer token")
		checkGoodAuthResponse(t, restTester, response, username)
	}

	t.Run("new user authentication with an expired token", func(t *testing.T) {
		claimSet := claimsAuthentic()
		claimSet.primaryClaims.Expiry = jwt.NewNumericDate(time.Now().Add(-5 * time.Minute))
		runBadAuthTest(claimSet)
	})

	t.Run("registered user authentication with an expired token", func(t *testing.T) {
		createUser(t, restTester, username)
		claimSet := claimsAuthentic()
		claimSet.primaryClaims.Expiry = jwt.NewNumericDate(time.Now().Add(-5 * time.Minute))
		runBadAuthTest(claimSet)
		deleteUser(t, restTester, username)
	})

	t.Run("new user authentication with invalid audience claim", func(t *testing.T) {
		claimSet := claimsAuthentic()
		claimSet.primaryClaims.Audience = jwt.Audience{"aud1", "aud2", "aud3", "qux"}
		runBadAuthTest(claimSet)
	})

	t.Run("registered user authentication with invalid audience claim", func(t *testing.T) {
		createUser(t, restTester, username)
		claimSet := claimsAuthentic()
		claimSet.primaryClaims.Audience = jwt.Audience{"aud1", "aud2", "aud3", "qux"}
		runBadAuthTest(claimSet)
		deleteUser(t, restTester, username)
	})

	t.Run("new user authentication with no subject claim", func(t *testing.T) {
		claimSet := claimsAuthentic()
		claimSet.primaryClaims.Subject = ""
		runBadAuthTest(claimSet)
	})

	t.Run("registered user authentication with no subject claim", func(t *testing.T) {
		createUser(t, restTester, username)
		claimSet := claimsAuthentic()
		claimSet.primaryClaims.Subject = ""
		runBadAuthTest(claimSet)
		deleteUser(t, restTester, username)
	})

	t.Run("new user authentication with a bad email claim", func(t *testing.T) {
		claimSet := claimsAuthentic()
		claimSet.secondaryClaims[emailClaim] = "foo_noah@"
		runGoodAuthTest(claimSet, username)

		// Bad email shouldn't not be saved on successful authentication.
		user, err := restTester.ServerContext().Database(ctx, "db").Authenticator(base.TestCtx(t)).GetUser("foo_noah")
		require.NoError(t, err, "Error getting user from db")
		assert.Equal(t, username, user.Name())
		assert.Empty(t, user.Email(), "Bad email shouldn't be saved")
		deleteUser(t, restTester, username)
	})

	t.Run("registered user authentication with a bad email claim", func(t *testing.T) {
		createUser(t, restTester, username)
		claimSet := claimsAuthentic()
		claimSet.secondaryClaims[emailClaim] = "foo_noah@"
		runGoodAuthTest(claimSet, username)

		// Bad email shouldn't not be saved on successful authentication.
		user, err := restTester.ServerContext().Database(ctx, "db").Authenticator(base.TestCtx(t)).GetUser(username)
		require.NoError(t, err, "Error getting user from db")
		assert.Equal(t, username, user.Name())
		assert.Equal(t, "foo_noah@couchbase.com", user.Email(), "Bad email shouldn't be saved")
		deleteUser(t, restTester, "foo_noah")
	})

	t.Run("registered user authentication with a good email claim", func(t *testing.T) {
		createUser(t, restTester, username)
		claimSet := claimsAuthentic()
		claimSet.secondaryClaims[emailClaim] = "foo_noah@example.com"
		runGoodAuthTest(claimSet, username)

		// Good email should be updated on successful authentication.
		user, err := restTester.ServerContext().Database(ctx, "db").Authenticator(base.TestCtx(t)).GetUser(username)
		require.NoError(t, err, "Error getting user from db")
		assert.Equal(t, username, user.Name())
		assert.Equal(t, "foo_noah@example.com", user.Email(), "Email is not updated")
		deleteUser(t, restTester, username)
	})

	t.Run("new user authentication with bad issuer claim", func(t *testing.T) {
		claimSet := claimsAuthentic()
		claimSet.primaryClaims.Issuer = "https://login.unknownissuer.com"
		runBadAuthTest(claimSet)
	})

	t.Run("registered user authentication with bad issuer claim", func(t *testing.T) {
		createUser(t, restTester, username)
		claimSet := claimsAuthentic()
		claimSet.primaryClaims.Issuer = "https://login.unknownissuer.com"
		runBadAuthTest(claimSet)
		deleteUser(t, restTester, username)
	})

	t.Run("new user authentication with future time nbf claim", func(t *testing.T) {
		claimSet := claimsAuthentic()
		claimSet.primaryClaims.NotBefore = jwt.NewNumericDate(time.Now().Add(10 * time.Minute))
		runBadAuthTest(claimSet)
	})

	t.Run("new user authentication with current time nbf claim", func(t *testing.T) {
		claimSet := claimsAuthentic()
		claimSet.primaryClaims.NotBefore = jwt.NewNumericDate(time.Now())
		runGoodAuthTest(claimSet, username)
		deleteUser(t, restTester, username)
	})

	t.Run("new user authentication with past time nbf claim", func(t *testing.T) {
		claimSet := claimsAuthentic()
		claimSet.primaryClaims.NotBefore = jwt.NewNumericDate(time.Now().Add(-1 * time.Minute))
		runGoodAuthTest(claimSet, username)
		deleteUser(t, restTester, username)
	})

	t.Run("registered user authentication with future time nbf claim", func(t *testing.T) {
		createUser(t, restTester, username)
		claimSet := claimsAuthentic()
		claimSet.primaryClaims.NotBefore = jwt.NewNumericDate(time.Now().Add(10 * time.Minute))
		runBadAuthTest(claimSet)
		deleteUser(t, restTester, username)
	})

	t.Run("registered user authentication with current time nbf claim", func(t *testing.T) {
		createUser(t, restTester, username)
		claimSet := claimsAuthentic()
		claimSet.primaryClaims.NotBefore = jwt.NewNumericDate(time.Now())
		runGoodAuthTest(claimSet, username)
		deleteUser(t, restTester, username)
	})

	t.Run("registered user authentication with past time nbf claim", func(t *testing.T) {
		createUser(t, restTester, username)
		claimSet := claimsAuthentic()
		claimSet.primaryClaims.NotBefore = jwt.NewNumericDate(time.Now().Add(-1 * time.Minute))
		runGoodAuthTest(claimSet, username)
		deleteUser(t, restTester, username)
	})

	// If username_claim is set but user_prefix is not set, use that claim as the Sync Gateway username.
	t.Run("successful new user auth when username_claim is set but user_prefix is not set", func(t *testing.T) {
		username := "80249751"
		usernameClaim := "gpid"
		email := username + "@example.com"
		provider := restTester.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
		oldUsernameClaim := provider.UsernameClaim
		oldUserPrefix := provider.UserPrefix
		provider.UsernameClaim = usernameClaim
		provider.UserPrefix = ""
		require.NoError(t, provider.InitUserPrefix(base.TestCtx(t)), "Error initializing user_prefix")
		defer func() {
			provider.UsernameClaim = oldUsernameClaim
			provider.UserPrefix = oldUserPrefix
		}()
		claimSet := claimsAuthentic()
		claimSet.secondaryClaims[emailClaim] = email
		claimSet.secondaryClaims[usernameClaim] = username
		runGoodAuthTest(claimSet, username)
		user, err := authenticator.GetUser(username)
		require.NoError(t, err, "Error getting user from db")
		assert.Equal(t, username, user.Name(), "Username mismatch")
		assert.Equal(t, email, user.Email(), "Email is not updated")
		deleteUser(t, restTester, username)
	})

	t.Run("successful registered user auth when username_claim is set but user_prefix is not set", func(t *testing.T) {
		username := "80249751"
		usernameClaim := "gpid"
		email := username + "@example.com"
		provider := restTester.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
		oldUsernameClaim := provider.UsernameClaim
		oldUserPrefix := provider.UserPrefix
		provider.UsernameClaim = usernameClaim
		provider.UserPrefix = ""
		require.NoError(t, provider.InitUserPrefix(base.TestCtx(t)), "Error initializing user_prefix")
		defer func() {
			provider.UsernameClaim = oldUsernameClaim
			provider.UserPrefix = oldUserPrefix
		}()
		claimSet := claimsAuthentic()
		claimSet.secondaryClaims[emailClaim] = email
		claimSet.secondaryClaims[usernameClaim] = username
		createUser(t, restTester, username)
		runGoodAuthTest(claimSet, username)
		user, err := authenticator.GetUser(username)
		require.NoError(t, err, "Error getting user from db")
		assert.Equal(t, username, user.Name(), "Username mismatch")
		assert.Equal(t, email, user.Email(), "Email is not updated")
		deleteUser(t, restTester, username)
	})

	// If username_claim is set and user_prefix is also set, use [user_prefix]_[username_claim] as the Sync Gateway username.
	t.Run("successful new user auth when both username_claim and user_prefix are set", func(t *testing.T) {
		username := "80249751"
		usernameClaim := "gpid"
		email := username + "@example.com"
		provider := restTester.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
		oldUsernameClaim := provider.UsernameClaim
		oldUserPrefix := provider.UserPrefix
		provider.UsernameClaim = usernameClaim
		provider.UserPrefix = "foo"
		require.NoError(t, provider.InitUserPrefix(base.TestCtx(t)), "Error initializing user_prefix")
		usernameExpected := provider.UserPrefix + "_" + username
		defer func() {
			provider.UsernameClaim = oldUsernameClaim
			provider.UserPrefix = oldUserPrefix
		}()
		claimSet := claimsAuthentic()
		claimSet.secondaryClaims[emailClaim] = email
		claimSet.secondaryClaims[usernameClaim] = username
		runGoodAuthTest(claimSet, usernameExpected)
		user, err := authenticator.GetUser(usernameExpected)
		require.NoError(t, err, "Error getting user from db")
		assert.Equal(t, usernameExpected, user.Name(), "Username mismatch")
		assert.Equal(t, email, user.Email(), "Email is not updated")
		deleteUser(t, restTester, usernameExpected)
	})

	t.Run("successful registered user auth when both username_claim and user_prefix are set", func(t *testing.T) {
		username := "80249751"
		usernameClaim := "gpid"
		email := username + "@example.com"
		provider := restTester.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
		oldUsernameClaim := provider.UsernameClaim
		oldUserPrefix := provider.UserPrefix
		provider.UsernameClaim = usernameClaim
		provider.UserPrefix = "foo"
		require.NoError(t, provider.InitUserPrefix(base.TestCtx(t)), "Error initializing user_prefix")
		usernameExpected := provider.UserPrefix + "_" + username
		defer func() {
			provider.UsernameClaim = oldUsernameClaim
			provider.UserPrefix = oldUserPrefix
		}()
		claimSet := claimsAuthentic()
		claimSet.secondaryClaims[emailClaim] = email
		claimSet.secondaryClaims[usernameClaim] = username
		createUser(t, restTester, usernameExpected)
		runGoodAuthTest(claimSet, usernameExpected)
		user, err := authenticator.GetUser(usernameExpected)
		require.NoError(t, err, "Error getting user from db")
		assert.Equal(t, usernameExpected, user.Name(), "Username mismatch")
		assert.Equal(t, email, user.Email(), "Email is not updated")
		deleteUser(t, restTester, usernameExpected)
	})

	// If username_claim is not set and user_prefix is set, use [user_prefix]_[subject] as the Sync Gateway
	// username (existing behaviour).
	t.Run("successful new user auth when username_claim is not set but user_prefix is set", func(t *testing.T) {
		username := "80249751"
		usernameClaim := "gpid"
		email := username + "@example.com"
		provider := restTester.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
		oldUserPrefix := provider.UserPrefix
		provider.UserPrefix = "foo"
		require.NoError(t, provider.InitUserPrefix(base.TestCtx(t)), "Error initializing user_prefix")
		defer func() { provider.UserPrefix = oldUserPrefix }()
		claimSet := claimsAuthentic()
		claimSet.secondaryClaims[emailClaim] = email
		claimSet.secondaryClaims[usernameClaim] = username
		usernameExpected := provider.UserPrefix + "_" + claimSet.primaryClaims.Subject
		runGoodAuthTest(claimSet, usernameExpected)
		user, err := authenticator.GetUser(usernameExpected)
		require.NoError(t, err, "Error getting user from db")
		assert.Equal(t, usernameExpected, user.Name(), "Username mismatch")
		assert.Equal(t, email, user.Email(), "Email is not updated")
		deleteUser(t, restTester, usernameExpected)
	})

	t.Run("successful registered user auth when username_claim is not set but user_prefix is set", func(t *testing.T) {
		username := "80249751"
		usernameClaim := "gpid"
		email := username + "@example.com"
		provider := restTester.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
		oldUserPrefix := provider.UserPrefix
		provider.UserPrefix = "foo"
		require.NoError(t, provider.InitUserPrefix(base.TestCtx(t)), "Error initializing user_prefix")
		defer func() { provider.UserPrefix = oldUserPrefix }()
		claimSet := claimsAuthentic()
		claimSet.secondaryClaims[emailClaim] = email
		claimSet.secondaryClaims[usernameClaim] = username
		usernameExpected := provider.UserPrefix + "_" + claimSet.primaryClaims.Subject
		createUser(t, restTester, usernameExpected)
		runGoodAuthTest(claimSet, usernameExpected)
		user, err := authenticator.GetUser(usernameExpected)
		require.NoError(t, err, "Error getting user from db")
		assert.Equal(t, usernameExpected, user.Name(), "Username mismatch")
		assert.Equal(t, email, user.Email(), "Email is not updated")
		deleteUser(t, restTester, usernameExpected)
	})

	// If neither username_claim nor user_prefix are set, use [issuer]_[subject] as the Sync Gateway
	// username (existing behaviour).
	t.Run("successful new user auth when neither username_claim nor user_prefix are set", func(t *testing.T) {
		username := "80249751"
		usernameClaim := "gpid"
		email := username + "@example.com"
		provider := restTester.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
		oldUserPrefix := provider.UserPrefix
		provider.UserPrefix = ""
		require.NoError(t, provider.InitUserPrefix(base.TestCtx(t)), "Error initializing user_prefix")
		defer func() { provider.UserPrefix = oldUserPrefix }()
		claimSet := claimsAuthentic()
		claimSet.secondaryClaims[emailClaim] = email
		claimSet.secondaryClaims[usernameClaim] = username
		issuerURL, err := url.ParseRequestURI(provider.Issuer)
		require.NoError(t, err, "Error parsing issuer URL")
		usernameExpected := url.QueryEscape(issuerURL.Host+issuerURL.Path) + "_" + claimSet.primaryClaims.Subject
		runGoodAuthTest(claimSet, usernameExpected)
		user, err := authenticator.GetUser(usernameExpected)
		require.NoError(t, err, "Error getting user from db")
		assert.Equal(t, usernameExpected, user.Name(), "Username mismatch")
		assert.Equal(t, email, user.Email(), "Email is not updated")
		require.NoError(t, authenticator.DeleteUser(user), "Error deleting user %s", user.Name())
	})

	t.Run("successful registered user auth when neither username_claim nor user_prefix are set", func(t *testing.T) {
		username := "80249751"
		usernameClaim := "gpid"
		email := username + "@example.com"
		provider := restTester.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
		oldUserPrefix := provider.UserPrefix
		provider.UserPrefix = ""
		require.NoError(t, provider.InitUserPrefix(base.TestCtx(t)), "Error initializing user_prefix")
		defer func() { provider.UserPrefix = oldUserPrefix }()
		claimSet := claimsAuthentic()
		claimSet.secondaryClaims[emailClaim] = email
		claimSet.secondaryClaims[usernameClaim] = username
		issuerURL, err := url.ParseRequestURI(provider.Issuer)
		require.NoError(t, err, "Error parsing issuer URL")
		usernameExpected := url.QueryEscape(issuerURL.Host+issuerURL.Path) + "_" + claimSet.primaryClaims.Subject
		user, err := authenticator.NewUser(usernameExpected, "password", nil)
		require.NoError(t, err, "Error getting user from db")
		assert.Equal(t, usernameExpected, user.Name(), "Username mismatch")
		runGoodAuthTest(claimSet, usernameExpected)
		user, err = authenticator.GetUser(usernameExpected)
		require.NoError(t, err, "Error getting user from db")
		assert.Equal(t, usernameExpected, user.Name(), "Username mismatch")
		assert.Equal(t, email, user.Email(), "Email is not updated")
		require.NoError(t, authenticator.DeleteUser(user), "Error deleting user %s", user.Name())
	})

	// If username_claim is set but the specified claim property does not exist in the token, then reject the token.
	t.Run("unsuccessful new user auth when username_claim is set but claim not found in token", func(t *testing.T) {
		username := "80249751"
		usernameClaim := "gpid"
		email := username + "@example.com"
		provider := restTester.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
		oldUsernameClaim := provider.UsernameClaim
		oldUserPrefix := provider.UserPrefix
		provider.UsernameClaim = usernameClaim
		provider.UserPrefix = ""
		require.NoError(t, provider.InitUserPrefix(base.TestCtx(t)), "Error initializing user_prefix")
		defer func() {
			provider.UsernameClaim = oldUsernameClaim
			provider.UserPrefix = oldUserPrefix
		}()
		claimSet := claimsAuthentic()
		claimSet.secondaryClaims[emailClaim] = email
		runBadAuthTest(claimSet)
	})

	t.Run("unsuccessful registered user auth when username_claim is set but claim not found in token", func(t *testing.T) {
		username := "80249751"
		usernameClaim := "gpid"
		email := username + "@example.com"
		provider := restTester.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
		oldUsernameClaim := provider.UsernameClaim
		oldUserPrefix := provider.UserPrefix
		provider.UsernameClaim = usernameClaim
		provider.UserPrefix = ""
		require.NoError(t, provider.InitUserPrefix(base.TestCtx(t)), "Error initializing user_prefix")
		defer func() {
			provider.UsernameClaim = oldUsernameClaim
			provider.UserPrefix = oldUserPrefix
		}()
		claimSet := claimsAuthentic()
		claimSet.secondaryClaims[emailClaim] = email
		createUser(t, restTester, username)
		runBadAuthTest(claimSet)
		deleteUser(t, restTester, username)
	})

	// If the username associated with an OIDC subject changes, Sync Gateway does not maintain any connection
	// between the previous user and the current user. If register=true, a new user will be created if it does
	// not exist. If register=false, the user must be created prior to successful authentication with the token.
	t.Run("successful user auth when username_claim is set with different value in token", func(t *testing.T) {
		username := "bar_alice"
		usernameClaim := "gpid"
		email := username + "@example.com"
		provider := restTester.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
		oldUsernameClaim := provider.UsernameClaim
		oldUserPrefix := provider.UserPrefix
		provider.UsernameClaim = usernameClaim
		provider.UserPrefix = ""
		provider.Register = true
		require.NoError(t, provider.InitUserPrefix(base.TestCtx(t)), "Error initializing user_prefix")
		defer func() {
			provider.UsernameClaim = oldUsernameClaim
			provider.UserPrefix = oldUserPrefix
		}()
		claimSet := claimsAuthentic()
		claimSet.secondaryClaims[emailClaim] = email
		claimSet.secondaryClaims[usernameClaim] = username // Username in token
		createUser(t, restTester, "foo_alice")             // Registered username
		runGoodAuthTest(claimSet, username)
		user, err := authenticator.GetUser(username)
		require.NoError(t, err, "Error getting user from db")
		assert.Equal(t, username, user.Name(), "Username mismatch")
		assert.Equal(t, email, user.Email(), "Email is not updated")
		deleteUser(t, restTester, username)
		deleteUser(t, restTester, "foo_alice")
	})

	t.Run("unsuccessful user auth when username_claim is set with different value in token", func(t *testing.T) {
		username := "bar_alice"
		usernameClaim := "gpid"
		email := username + "@example.com"
		provider := restTester.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
		oldUsernameClaim := provider.UsernameClaim
		oldUserPrefix := provider.UserPrefix
		provider.UsernameClaim = usernameClaim
		provider.UserPrefix = ""
		provider.Register = false
		require.NoError(t, provider.InitUserPrefix(base.TestCtx(t)), "Error initializing user_prefix")
		defer func() {
			provider.UsernameClaim = oldUsernameClaim
			provider.UserPrefix = oldUserPrefix
		}()
		claimSet := claimsAuthentic()
		claimSet.secondaryClaims[emailClaim] = email
		claimSet.secondaryClaims[usernameClaim] = username // Username in token
		createUser(t, restTester, "foo_alice")             // Registered username
		runBadAuthTest(claimSet)
		deleteUser(t, restTester, "foo_alice")
	})

	t.Run("unsuccessful new user auth when username_claim is set but claim is of illegal type in token",
		func(t *testing.T) {
			username := "80249751"
			usernameClaim := "gpid"
			email := username + "@example.com"
			provider := restTester.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
			oldUsernameClaim := provider.UsernameClaim
			oldUserPrefix := provider.UserPrefix
			provider.UsernameClaim = usernameClaim
			provider.UserPrefix = ""
			require.NoError(t, provider.InitUserPrefix(base.TestCtx(t)), "Error initializing user_prefix")
			defer func() {
				provider.UsernameClaim = oldUsernameClaim
				provider.UserPrefix = oldUserPrefix
			}()
			claimSet := claimsAuthentic()
			claimSet.secondaryClaims[emailClaim] = email
			claimSet.secondaryClaims[usernameClaim] = []int{80249751}
			runBadAuthTest(claimSet)
		})

	t.Run("unsuccessful registered user auth when username_claim is set but claim is of illegal type in token", func(t *testing.T) {
		username := "80249751"
		usernameClaim := "gpid"
		email := username + "@example.com"
		provider := restTester.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
		oldUsernameClaim := provider.UsernameClaim
		oldUserPrefix := provider.UserPrefix
		provider.UsernameClaim = usernameClaim
		provider.UserPrefix = ""
		require.NoError(t, provider.InitUserPrefix(base.TestCtx(t)), "Error initializing user_prefix")
		defer func() {
			provider.UsernameClaim = oldUsernameClaim
			provider.UserPrefix = oldUserPrefix
		}()
		claimSet := claimsAuthentic()
		claimSet.secondaryClaims[emailClaim] = email
		claimSet.secondaryClaims[usernameClaim] = []int{80249751}
		createUser(t, restTester, username)
		runBadAuthTest(claimSet)
		deleteUser(t, restTester, username)
	})

	t.Run("successful new user auth when username_claim is set and claim is of legal float64 type in token", func(t *testing.T) {
		username := "80249751"
		usernameClaim := "gpid"
		email := username + "@example.com"
		provider := restTester.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
		oldUsernameClaim := provider.UsernameClaim
		oldUserPrefix := provider.UserPrefix
		provider.UsernameClaim = usernameClaim
		provider.UserPrefix = ""
		provider.Register = true
		require.NoError(t, provider.InitUserPrefix(base.TestCtx(t)), "Error initializing user_prefix")
		defer func() {
			provider.UsernameClaim = oldUsernameClaim
			provider.UserPrefix = oldUserPrefix
		}()
		claimSet := claimsAuthentic()
		claimSet.secondaryClaims[emailClaim] = email
		claimSet.secondaryClaims[usernameClaim] = float64(80249751)
		runGoodAuthTest(claimSet, username)
		user, err := authenticator.GetUser(username)
		require.NoError(t, err, "Error getting user from db")
		assert.Equal(t, username, user.Name(), "Username mismatch")
		assert.Equal(t, email, user.Email(), "Email is not updated")
		deleteUser(t, restTester, username)
	})

	t.Run("successful registered user auth when username_claim is set and claim is of legal float64 type in token",
		func(t *testing.T) {
			username := "80249751"
			usernameClaim := "gpid"
			email := username + "@example.com"
			provider := restTester.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
			oldUsernameClaim := provider.UsernameClaim
			oldUserPrefix := provider.UserPrefix
			provider.UsernameClaim = usernameClaim
			provider.UserPrefix = ""
			require.NoError(t, provider.InitUserPrefix(base.TestCtx(t)), "Error initializing user_prefix")
			defer func() {
				provider.UsernameClaim = oldUsernameClaim
				provider.UserPrefix = oldUserPrefix
			}()
			claimSet := claimsAuthentic()
			claimSet.secondaryClaims[emailClaim] = email
			claimSet.secondaryClaims[usernameClaim] = float64(80249751)
			createUser(t, restTester, username)
			runGoodAuthTest(claimSet, username)
			user, err := authenticator.GetUser(username)
			require.NoError(t, err, "Error getting user from db")
			assert.Equal(t, username, user.Name(), "Username mismatch")
			assert.Equal(t, email, user.Email(), "Email is not updated")
			deleteUser(t, restTester, username)
		})

	t.Run("successful new user auth when username_claim is set and claim is of legal json.Number type in token", func(t *testing.T) {
		username := "80249751"
		usernameClaim := "gpid"
		email := username + "@example.com"
		provider := restTester.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
		oldUsernameClaim := provider.UsernameClaim
		oldUserPrefix := provider.UserPrefix
		provider.UsernameClaim = usernameClaim
		provider.UserPrefix = ""
		provider.Register = true
		require.NoError(t, provider.InitUserPrefix(base.TestCtx(t)), "Error initializing user_prefix")
		defer func() {
			provider.UsernameClaim = oldUsernameClaim
			provider.UserPrefix = oldUserPrefix
		}()
		claimSet := claimsAuthentic()
		claimSet.secondaryClaims[emailClaim] = email
		claimSet.secondaryClaims[usernameClaim] = json.Number("80249751")
		runGoodAuthTest(claimSet, username)
		user, err := authenticator.GetUser(username)
		require.NoError(t, err, "Error getting user from db")
		assert.Equal(t, username, user.Name(), "Username mismatch")
		assert.Equal(t, email, user.Email(), "Email is not updated")
		deleteUser(t, restTester, username)
	})

	t.Run("successful registered user auth when username_claim is set and claim is of legal json.Number type in token", func(t *testing.T) {
		username := "80249751"
		usernameClaim := "gpid"
		email := username + "@example.com"
		provider := restTester.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider()
		oldUsernameClaim := provider.UsernameClaim
		oldUserPrefix := provider.UserPrefix
		provider.UsernameClaim = usernameClaim
		provider.UserPrefix = ""
		provider.Register = true
		require.NoError(t, provider.InitUserPrefix(base.TestCtx(t)), "Error initializing user_prefix")
		defer func() {
			provider.UsernameClaim = oldUsernameClaim
			provider.UserPrefix = oldUserPrefix
		}()
		claimSet := claimsAuthentic()
		claimSet.secondaryClaims[emailClaim] = email
		claimSet.secondaryClaims[usernameClaim] = json.Number("80249751")
		createUser(t, restTester, username)
		runGoodAuthTest(claimSet, username)
		user, err := authenticator.GetUser(username)
		require.NoError(t, err, "Error getting user from db")
		assert.Equal(t, username, user.Name(), "Username mismatch")
		assert.Equal(t, email, user.Email(), "Email is not updated")
		deleteUser(t, restTester, username)
	})
}

// Checks callback state cookie persistence across requests.
func TestCallbackStateClientCookies(t *testing.T) {
	providers := auth.OIDCProviderMap{
		"foo": mockProviderWith("foo", mockProviderRegister{}, mockProviderUserPrefix{"foo"}),
	}
	authURL := "/db/_oidc?provider=foo&offline=true"
	defaultProvider := "foo"
	mockAuthServer, err := newMockAuthServer()
	require.NoError(t, err, "Error creating mock oauth2 server")
	mockAuthServer.Start()
	defer mockAuthServer.Shutdown()
	mockAuthServer.options.issuer = mockAuthServer.URL + "/" + defaultProvider
	refreshProviderConfig(providers, mockAuthServer.URL)

	opts := auth.OIDCOptions{
		Providers:       providers,
		DefaultProvider: &defaultProvider,
	}
	restTesterConfig := RestTesterConfig{
		DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{
			OIDCConfig: &opts,
		}},
	}
	restTester := NewRestTester(t, &restTesterConfig)
	defer restTester.Close()

	mockSyncGateway := httptest.NewServer(restTester.TestPublicHandler())
	defer mockSyncGateway.Close()
	mockSyncGatewayURL := mockSyncGateway.URL

	requestURL := mockSyncGatewayURL + authURL
	request, err := http.NewRequest(http.MethodGet, requestURL, nil)
	require.NoError(t, err, "Error creating new request")

	t.Run("unsuccessful auth when callback state enabled with no cookies support from client", func(t *testing.T) {
		response, err := http.DefaultClient.Do(request)
		require.NoError(t, err, "Error sending request")
		defer func() { assert.NoError(t, response.Body.Close()) }()
		expectedAuthError := forceError{
			expectedErrorCode:    http.StatusBadRequest,
			expectedErrorMessage: ErrNoStateCookie.Message,
		}
		assertHttpResponse(t, response, expectedAuthError)
	})

	t.Run("successful auth when callback state enabled with cookies support from client", func(t *testing.T) {
		jar, err := cookiejar.New(nil)
		require.NoError(t, err, "Error creating new cookie jar")
		client := &http.Client{Jar: jar}
		response, err := client.Do(request)
		require.NoError(t, err, "Error sending request")
		defer func() { assert.NoError(t, response.Body.Close()) }()
		require.Equal(t, http.StatusOK, response.StatusCode)
		var authResponseActual OIDCTokenResponse
		require.NoError(t, err, json.NewDecoder(response.Body).Decode(&authResponseActual))
		assert.NotEmpty(t, authResponseActual.SessionID, "session_id doesn't exist")
		assert.Equal(t, "foo_noah", authResponseActual.Username, "name mismatch")
	})

	t.Run("successful auth when callback state disabled with no cookies support from client", func(t *testing.T) {
		restTester.DatabaseConfig.OIDCConfig.Providers.GetDefaultProvider().DisableCallbackState = true
		response, err := http.DefaultClient.Do(request)
		require.NoError(t, err, "Error sending request")
		defer func() { assert.NoError(t, response.Body.Close()) }()
		require.Equal(t, http.StatusOK, response.StatusCode)

		var authResponseActual OIDCTokenResponse
		require.NoError(t, err, json.NewDecoder(response.Body).Decode(&authResponseActual))
		assert.NotEmpty(t, authResponseActual.SessionID, "session_id doesn't exist")
		assert.Equal(t, "foo_noah", authResponseActual.Username, "name mismatch")
	})
}

// E2E test that checks OpenID Connect Authorization Code Flow with the specified username_claim
// as Sync Gateway username.
func TestOpenIDConnectAuthCodeFlowWithUsernameClaim(t *testing.T) {
	base.LongRunningTest(t)

	var (
		defaultProvider = "foo"
		authURL         = "/db/_oidc?provider=foo&offline=true"
		claimKey        = "uuid"
		claimValue      = "80249751"
	)
	type test struct {
		name                  string
		providers             auth.OIDCProviderMap
		authErrorExpected     forceError
		requireRegisteredUser bool
		// can contain "$issuer", which will be replaced with the test issuer
		registeredUsername string
		claims             claimSet
		// can contain "$issuer", which will be replaced with the test issuer
		usernameExpected string
	}
	tests := []test{
		{
			name: "successful new user auth when username_claim is set but user_prefix is not set",
			providers: auth.OIDCProviderMap{
				defaultProvider: mockProviderWith(defaultProvider, mockProviderRegister{}, mockProviderUsernameClaim{claimKey}),
			},
			claims:           claimsAuthenticWithUsernameClaim(claimKey, claimValue),
			usernameExpected: claimValue,
		}, {
			name: "successful registered user auth when username_claim is set but user_prefix is not set",
			providers: auth.OIDCProviderMap{
				defaultProvider: mockProviderWith(defaultProvider, mockProviderUsernameClaim{claimKey}),
			},
			claims:                claimsAuthenticWithUsernameClaim(claimKey, claimValue),
			usernameExpected:      claimValue,
			registeredUsername:    claimValue,
			requireRegisteredUser: true,
		}, {
			name: "successful new user auth when both username_claim and user_prefix are set",
			providers: auth.OIDCProviderMap{
				defaultProvider: mockProviderWith(defaultProvider, mockProviderRegister{}, mockProviderUsernameClaim{claimKey}, mockProviderUserPrefix{defaultProvider}),
			},
			claims:           claimsAuthenticWithUsernameClaim(claimKey, claimValue),
			usernameExpected: "foo_80249751",
		}, {
			name: "successful registered user auth when both username_claim and user_prefix are set",
			providers: auth.OIDCProviderMap{
				defaultProvider: mockProviderWith(defaultProvider, mockProviderUsernameClaim{claimKey}, mockProviderUserPrefix{defaultProvider}),
			},
			claims:                claimsAuthenticWithUsernameClaim(claimKey, claimValue),
			requireRegisteredUser: true,
			registeredUsername:    "foo_80249751",
			usernameExpected:      "foo_80249751",
		}, {
			name: "successful new user auth when username_claim is not set but user_prefix is set",
			providers: auth.OIDCProviderMap{
				defaultProvider: mockProviderWith(defaultProvider, mockProviderRegister{}, mockProviderUserPrefix{defaultProvider}),
			},
			claims:           claimsAuthenticWithUsernameClaim(claimKey, claimValue),
			usernameExpected: "foo_noah",
		}, {
			name: "successful registered user auth when username_claim is not set but user_prefix is set",
			providers: auth.OIDCProviderMap{
				defaultProvider: mockProviderWith(defaultProvider, mockProviderUserPrefix{defaultProvider}),
			},
			claims:                claimsAuthenticWithUsernameClaim(claimKey, claimValue),
			usernameExpected:      "foo_noah",
			registeredUsername:    "foo_noah",
			requireRegisteredUser: true,
		}, {
			name: "successful new user auth when neither username_claim nor user_prefix are set",
			providers: auth.OIDCProviderMap{
				defaultProvider: mockProviderWith(defaultProvider, mockProviderRegister{}),
			},
			claims:           claimsAuthenticWithUsernameClaim(claimKey, claimValue),
			usernameExpected: `$issuer_noah`,
		}, {
			name: "successful registered user auth when neither username_claim nor user_prefix are set",
			providers: auth.OIDCProviderMap{
				defaultProvider: mockProvider(defaultProvider),
			},
			claims:                claimsAuthenticWithUsernameClaim(claimKey, claimValue),
			usernameExpected:      `$issuer_noah`,
			registeredUsername:    `$issuer_noah`,
			requireRegisteredUser: true,
		}, {
			name: "unsuccessful new user auth when username_claim is set but claim not found in token",
			providers: auth.OIDCProviderMap{
				defaultProvider: mockProviderWith(defaultProvider, mockProviderRegister{}, mockProviderUsernameClaim{claimKey}),
			},
			claims: claimsAuthentic(),
			authErrorExpected: forceError{
				expectedErrorCode:    http.StatusInternalServerError,
				expectedErrorMessage: `specified claim \"uuid\" not found in id_token`,
			},
		}, {
			name: "unsuccessful registered user auth when username_claim is set but claim not found in token",
			providers: auth.OIDCProviderMap{
				defaultProvider: mockProviderWith(defaultProvider, mockProviderUsernameClaim{claimKey}),
			},
			claims:                claimsAuthentic(),
			requireRegisteredUser: true,
			registeredUsername:    "foo_noah",
			usernameExpected:      "foo_noah",
			authErrorExpected: forceError{
				expectedErrorCode:    http.StatusInternalServerError,
				expectedErrorMessage: `specified claim \"uuid\" not found in id_token`,
			},
		}, {
			name: "successful user auth when username_claim is set with different value in token",
			providers: auth.OIDCProviderMap{
				defaultProvider: mockProviderWith(defaultProvider, mockProviderRegister{}, mockProviderUsernameClaim{claimKey}),
			},
			claims:                claimsAuthenticWithUsernameClaim(claimKey, claimValue),
			requireRegisteredUser: true,
			registeredUsername:    "foo_noah",
			usernameExpected:      claimValue,
		}, {
			name: "unsuccessful user auth when username_claim is set with different value in token",
			providers: auth.OIDCProviderMap{
				defaultProvider: mockProviderWith(defaultProvider, mockProviderUsernameClaim{claimKey}),
			},
			claims:                claimsAuthenticWithUsernameClaim(claimKey, claimValue),
			requireRegisteredUser: true,
			registeredUsername:    "foo_noah",
			authErrorExpected: forceError{
				expectedErrorCode:    http.StatusUnauthorized,
				expectedErrorMessage: ErrInvalidLogin.Message,
			},
		}, {
			name: "unsuccessful new user auth when username_claim is set but claim is of illegal type in token",
			providers: auth.OIDCProviderMap{
				defaultProvider: mockProviderWith(defaultProvider, mockProviderRegister{}, mockProviderUsernameClaim{claimKey}),
			},
			claims: claimsAuthenticWithUsernameClaim(claimKey, []int{80249751}),
			authErrorExpected: forceError{
				expectedErrorCode:    http.StatusInternalServerError,
				expectedErrorMessage: `oidc: can't treat value of type: []interface {} as valid username`,
			},
		}, {
			name: "unsuccessful registered user auth when username_claim is set but claim is of illegal type in token",
			providers: auth.OIDCProviderMap{
				defaultProvider: mockProviderWith(defaultProvider, mockProviderRegister{}, mockProviderUsernameClaim{claimKey}),
			},
			claims: claimsAuthenticWithUsernameClaim(claimKey, []int{80249751}),
			authErrorExpected: forceError{
				expectedErrorCode:    http.StatusInternalServerError,
				expectedErrorMessage: `oidc: can't treat value of type: []interface {} as valid username`,
			},
			requireRegisteredUser: true,
			registeredUsername:    "foo_noah",
		}, {
			name: "successful new user auth when username_claim is set but claim is of legal type in token",
			providers: auth.OIDCProviderMap{
				defaultProvider: mockProviderWith(defaultProvider, mockProviderRegister{}, mockProviderUsernameClaim{claimKey}),
			},
			claims:           claimsAuthenticWithUsernameClaim(claimKey, 80249751),
			usernameExpected: "80249751",
		}, {
			name: "successful registered user auth when username_claim is set but claim is of legal type in token",
			providers: auth.OIDCProviderMap{
				defaultProvider: mockProviderWith(defaultProvider, mockProviderRegister{}, mockProviderUsernameClaim{claimKey}),
			},
			claims:                claimsAuthenticWithUsernameClaim(claimKey, 80249751),
			requireRegisteredUser: true,
			registeredUsername:    "80249751",
			usernameExpected:      "80249751",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mockAuthServer, err := newMockAuthServer()
			require.NoError(t, err, "Error creating mock oauth2 server")
			mockAuthServer.Start()
			defer mockAuthServer.Shutdown()
			mockAuthServer.options.issuer = mockAuthServer.URL + "/" + defaultProvider
			refreshProviderConfig(tc.providers, mockAuthServer.URL)

			opts := auth.OIDCOptions{
				Providers:       tc.providers,
				DefaultProvider: &defaultProvider,
			}
			restTesterConfig := RestTesterConfig{
				DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{
					OIDCConfig: &opts,
				}},
			}
			restTester := NewRestTester(t, &restTesterConfig)
			defer restTester.Close()

			issuerURL, err := url.Parse(mockAuthServer.options.issuer)
			require.NoError(t, err, "invalid issuer URL")

			// Create the user first if the test requires a registered user.
			if tc.requireRegisteredUser {
				registeredUsername := tc.registeredUsername
				if strings.Contains(registeredUsername, "$issuer") {
					// Note: createUser will URL-encode the username again. The double-encoding is intentional, otherwise
					// gorilla/mux will un-escape the slash and 404.
					// The Host+Path concatenation (rather than using the URL verbatim) is to match the behaviour of getOIDCUsername.
					registeredUsername = url.QueryEscape(strings.Replace(registeredUsername, "$issuer", issuerURL.Host+issuerURL.Path, -1))
				}
				createUser(t, restTester, registeredUsername)
			}
			mockSyncGateway := httptest.NewServer(restTester.TestPublicHandler())
			defer mockSyncGateway.Close()
			mockSyncGatewayURL := mockSyncGateway.URL
			mockAuthServer.options.claims = tc.claims

			// Initiate OpenID Connect Authorization Code flow.
			requestURL := mockSyncGatewayURL + authURL
			request, err := http.NewRequest(http.MethodGet, requestURL, nil)
			require.NoError(t, err, "Error creating new request")
			jar, err := cookiejar.New(nil)
			require.NoError(t, err, "Error creating new cookie jar")
			client := &http.Client{Jar: jar}
			response, err := client.Do(request)
			require.NoError(t, err, "Error sending request")
			defer func() { assert.NoError(t, response.Body.Close()) }()
			if (forceError{}) != tc.authErrorExpected {
				assertHttpResponse(t, response, tc.authErrorExpected)
				return
			}
			// Validate received token response
			require.Equal(t, http.StatusOK, response.StatusCode)
			var authResponseActual OIDCTokenResponse
			require.NoError(t, err, json.NewDecoder(response.Body).Decode(&authResponseActual))
			assert.NotEmpty(t, authResponseActual.SessionID, "session_id doesn't exist")
			expectedUsername := tc.usernameExpected
			if strings.Contains(expectedUsername, "$issuer") {
				expectedUsername = url.QueryEscape(strings.Replace(expectedUsername, "$issuer", issuerURL.Host+issuerURL.Path, -1))
			}
			assert.Equal(t, expectedUsername, authResponseActual.Username, "name mismatch")

			authResponseExpected := mockAuthServer.options.tokenResponse
			assert.Equal(t, authResponseExpected.IDToken, authResponseActual.IDToken, "id_token mismatch")
			assert.Equal(t, authResponseExpected.RefreshToken, authResponseActual.RefreshToken, "refresh_token mismatch")

			// Query db endpoint with Bearer token
			var responseBody map[string]any
			dbEndpoint := mockSyncGatewayURL + "/" + restTester.DatabaseConfig.Name
			request, err = http.NewRequest(http.MethodGet, dbEndpoint, nil)
			require.NoError(t, err, "Error creating new request")
			request.Header.Add("Authorization", BearerToken+" "+authResponseActual.IDToken)
			response, err = client.Do(request)
			require.NoError(t, err, "Error sending request with bearer token")
			defer func() { assert.NoError(t, response.Body.Close()) }()
			require.Equal(t, http.StatusOK, response.StatusCode)
			require.NoError(t, json.NewDecoder(response.Body).Decode(&responseBody))
			assert.Equal[any](t, restTester.DatabaseConfig.Name, responseBody["db_name"])
		})
	}
}

// CBG-1378 - test when OIDC provider is not reachable, and then becomes reachable
// at a later request
func TestEventuallyReachableOIDCClient(t *testing.T) {
	base.LongRunningTest(t)

	// Modified copy of TestOpenIDConnectImplicitFlow
	unreachableAddr := "http://0.0.0.0"
	tests := []struct {
		name                string
		providers           auth.OIDCProviderMap
		defaultProvider     string
		requireExistingUser bool
	}{
		{
			// Successful new user authentication against single provider
			// when auto registration is enabled.
			name: "successful user registration against single provider",
			providers: auth.OIDCProviderMap{
				"foo": mockProviderWith("foo", mockProviderRegister{}, mockProviderUserPrefix{"foo"}),
			},
			defaultProvider: "foo",
		},
		{
			name: "successful registered user authentication against single provider",
			providers: auth.OIDCProviderMap{
				"foo": mockProviderWith("foo", mockProviderUserPrefix{"foo"}),
			},
			defaultProvider:     "foo",
			requireExistingUser: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mockAuthServer, err := newMockAuthServer()
			require.NoError(t, err, "Error creating mock oauth2 server")
			mockAuthServer.Start()
			defer mockAuthServer.Shutdown()
			mockAuthServer.options.issuer = mockAuthServer.URL + "/" + tc.defaultProvider
			refreshProviderConfig(tc.providers, unreachableAddr)

			opts := auth.OIDCOptions{Providers: tc.providers, DefaultProvider: &tc.defaultProvider}
			restTesterConfig := RestTesterConfig{DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{OIDCConfig: &opts}}}
			restTester := NewRestTester(t, &restTesterConfig)
			defer restTester.Close()

			// Create the user first if the test requires a registered user.
			if tc.requireExistingUser {
				createUser(t, restTester, "foo_noah")
			}

			mockSyncGateway := httptest.NewServer(restTester.TestPublicHandler())
			defer mockSyncGateway.Close()
			mockSyncGatewayURL := mockSyncGateway.URL

			token, err := mockAuthServer.makeToken(claimsAuthentic())
			require.NoError(t, err, "Error obtaining signed token from OpenID Connect provider")
			require.NotEmpty(t, token, "Empty token retrieved from OpenID Connect provider")
			sessionEndpoint := mockSyncGatewayURL + "/" + restTester.DatabaseConfig.Name + "/_session"

			// Unreachable
			request := createOIDCRequest(t, sessionEndpoint, token)
			response, err := http.DefaultClient.Do(request)
			require.NoError(t, err, "Error sending request with bearer token")
			defer func() { assert.NoError(t, response.Body.Close()) }()
			assert.Equal(t, http.StatusUnauthorized, response.StatusCode) // Status code when unreachable

			// Now reachable - success
			refreshProviderConfig(restTester.DatabaseConfig.OIDCConfig.Providers, mockAuthServer.URL)
			request = createOIDCRequest(t, sessionEndpoint, token)
			response, err = http.DefaultClient.Do(request)
			require.NoError(t, err, "Error sending request with bearer token")
			defer func() { assert.NoError(t, response.Body.Close()) }()
			checkGoodAuthResponse(t, restTester, response, "foo_noah")

			// Unreachable again after being reachable - still success
			refreshProviderConfig(restTester.DatabaseConfig.OIDCConfig.Providers, unreachableAddr)
			request = createOIDCRequest(t, sessionEndpoint, token)
			response, err = http.DefaultClient.Do(request)
			require.NoError(t, err, "Error sending request with bearer token")
			defer func() { assert.NoError(t, response.Body.Close()) }()
			checkGoodAuthResponse(t, restTester, response, "foo_noah")
		})
	}
}

// E2E tests for mapping roles and channels from OIDC. Also see auth/oidc_test.go, which is more exhaustive wrt edge cases.
// Sets up a test document with various combinations of roles and channels granting (or not granting) access to it.
func TestOpenIDConnectRolesChannelsClaims(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelDebug, base.KeyAuth, base.KeyAccess, base.KeyHTTP)
	var (
		defaultProvider = "foo"
		authURL         = "/db/_oidc?provider=foo&offline=true"
		testDocName     = "testdoc"
	)
	type test struct {
		name            string
		providers       auth.OIDCProviderMap
		claims          claimSet
		testDocChannels []string
		roleChannels    map[string][]string
		expectAccess    bool
	}
	tests := []test{
		{
			name: "successful access to document with channels from OIDC",
			providers: auth.OIDCProviderMap{
				defaultProvider: mockProviderWith(defaultProvider, mockProviderRegister{}, mockProviderUserPrefix{defaultProvider}, mockProviderChannelsClaim{"channels"}),
			},
			claims:          claimsAuthenticWithExtraClaims(map[string]any{"channels": []string{"fooChan"}}),
			testDocChannels: []string{"fooChan"},
			expectAccess:    true,
		},
		{
			name: "unsuccessful access to document with channels from OIDC",
			providers: auth.OIDCProviderMap{
				defaultProvider: mockProviderWith(defaultProvider, mockProviderRegister{}, mockProviderUserPrefix{defaultProvider}, mockProviderChannelsClaim{"channels"}),
			},
			claims:          claimsAuthenticWithExtraClaims(map[string]any{"channels": []string{}}),
			testDocChannels: []string{"fooChan"},
			expectAccess:    false,
		},
		{
			name: "successful access to document with roles from OIDC",
			providers: auth.OIDCProviderMap{
				defaultProvider: mockProviderWith(defaultProvider, mockProviderRegister{}, mockProviderUserPrefix{defaultProvider}, mockProviderRolesClaim{"roles"}),
			},
			claims:          claimsAuthenticWithExtraClaims(map[string]any{"roles": []string{"fooRole"}}),
			roleChannels:    map[string][]string{"fooRole": {"barChan"}},
			testDocChannels: []string{"barChan"},
			expectAccess:    true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mockAuthServer, err := newMockAuthServer()
			require.NoError(t, err, "Error creating mock oauth2 server")
			mockAuthServer.Start()
			defer mockAuthServer.Shutdown()
			mockAuthServer.options.issuer = mockAuthServer.URL + "/" + defaultProvider
			refreshProviderConfig(tc.providers, mockAuthServer.URL)

			opts := auth.OIDCOptions{
				Providers:       tc.providers,
				DefaultProvider: &defaultProvider,
			}
			restTesterConfig := RestTesterConfig{
				DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{
					OIDCConfig: &opts,
				}},
			}
			restTester := NewRestTesterDefaultCollection(t, &restTesterConfig) // CBG-2618: fix collection channel access
			defer restTester.Close()

			// Create the test roles and document
			for roleName, channels := range tc.roleChannels {
				payload := struct {
					Name     string   `json:"name"`
					Channels []string `json:"admin_channels"`
				}{
					Name:     roleName,
					Channels: channels,
				}
				payloadJSON, err := json.Marshal(payload)
				require.NoError(t, err, "Failed to marshal role payload")
				res := restTester.SendAdminRequest(http.MethodPut, fmt.Sprintf("/%s/_role/%s", restTester.GetDatabase().Name, roleName), string(payloadJSON))
				RequireStatus(t, res, http.StatusCreated)
			}

			testDocBody := struct {
				Channels []string `json:"channels"`
			}{
				Channels: tc.testDocChannels,
			}
			testDocJSON, err := json.Marshal(testDocBody)
			require.NoError(t, err, "Failed to marshal test doc payload")
			res := restTester.SendAdminRequest(http.MethodPut, fmt.Sprintf("/%s/%s", restTester.GetDatabase().Name, testDocName), string(testDocJSON))
			RequireStatus(t, res, http.StatusCreated)

			mockSyncGateway := httptest.NewServer(restTester.TestPublicHandler())
			defer mockSyncGateway.Close()
			mockSyncGatewayURL := mockSyncGateway.URL
			mockAuthServer.options.claims = tc.claims

			// Initiate OpenID Connect Authorization Code flow.
			requestURL := mockSyncGatewayURL + authURL
			request, err := http.NewRequest(http.MethodGet, requestURL, nil)
			require.NoError(t, err, "Error creating new request")
			jar, err := cookiejar.New(nil)
			require.NoError(t, err, "Error creating new cookie jar")
			client := &http.Client{Jar: jar}
			response, err := client.Do(request)
			require.NoError(t, err, "Error sending request")
			defer func() { assert.NoError(t, response.Body.Close()) }()
			// Validate received token response
			require.Equal(t, http.StatusOK, response.StatusCode)
			var authResponseActual OIDCTokenResponse
			require.NoError(t, err, json.NewDecoder(response.Body).Decode(&authResponseActual))
			assert.NotEmpty(t, authResponseActual.SessionID, "session_id doesn't exist")

			authResponseExpected := mockAuthServer.options.tokenResponse
			assert.Equal(t, authResponseExpected.IDToken, authResponseActual.IDToken, "id_token mismatch")
			assert.Equal(t, authResponseExpected.RefreshToken, authResponseActual.RefreshToken, "refresh_token mismatch")

			// Request the test document and validate the response
			dbEndpoint := fmt.Sprintf("%s/%s/%s", mockSyncGatewayURL, restTester.DatabaseConfig.Name, testDocName)
			request, err = http.NewRequest(http.MethodGet, dbEndpoint, nil)
			require.NoError(t, err, "Error creating new request")
			request.Header.Add("Authorization", BearerToken+" "+authResponseActual.IDToken)
			response, err = client.Do(request)
			require.NoError(t, err, "Error sending request with bearer token")
			assert.NoError(t, response.Body.Close())
			if tc.expectAccess {
				assert.Equal(t, http.StatusOK, response.StatusCode)
			} else {
				assert.Equal(t, http.StatusForbidden, response.StatusCode)
			}
		})
	}
}

// Checks that we correctly handle the removal of an OIDC provider while it's in use
func TestOpenIDConnectProviderRemoval(t *testing.T) {
	base.LongRunningTest(t)

	const (
		providerName    = "foo"
		subject         = "noah"
		usernameClaim   = "username"
		channelsClaim   = "channels"
		testChannelName = "test_channel"
	)
	providers := auth.OIDCProviderMap{
		providerName: mockProviderWith(providerName, mockProviderRegister{}, mockProviderUserPrefix{""}, mockProviderUsernameClaim{usernameClaim}, mockProviderChannelsClaim{channelsClaim}),
	}
	mockAuthServer, err := newMockAuthServer()
	require.NoError(t, err, "Error creating mock oauth2 server")
	mockAuthServer.Start()
	defer mockAuthServer.Shutdown()
	mockAuthServer.options.issuer = mockAuthServer.URL + "/" + providerName
	refreshProviderConfig(providers, mockAuthServer.URL)

	rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
	defer rt.Close()

	oidcOptions := auth.OIDCOptions{Providers: providers, DefaultProvider: new(providerName)}
	dbConfig := rt.NewDbConfig()
	dbConfig.OIDCConfig = &oidcOptions

	RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)

	// Sanity check that we can authenticate properly
	jwt, err := mockAuthServer.makeToken(claimsAuthenticWithExtraClaims(map[string]any{
		usernameClaim: subject,
		channelsClaim: []string{testChannelName},
	}))
	require.NoError(t, err, "Failed to create test JWT")

	RequireStatus(t, rt.SendRequestWithHeaders(http.MethodPost, "/{{.db}}/_session", "{}", map[string]string{"Authorization": BearerToken + " " + jwt}), http.StatusOK)

	// Check that the user is present in the admin API
	res := rt.SendAdminRequest(http.MethodGet, "/{{.db}}/_user/"+subject, "")
	RequireStatus(t, res, http.StatusOK)
	var adminResult db.Body
	require.NoError(t, base.JSONUnmarshal(res.Body.Bytes(), &adminResult))

	assert.Equal(t, subject, adminResult["name"])
	assert.Equal[any](t, mockAuthServer.options.issuer, adminResult["jwt_issuer"])
	assert.Equal[any](t, []any{testChannelName}, adminResult["jwt_channels"])
	assert.NotEmpty(t, adminResult["jwt_last_updated"])
	// check it's a valid time
	_, err = time.Parse(time.RFC3339Nano, adminResult["jwt_last_updated"].(string))
	require.NoError(t, err)

	// Now simulate deleting the provider from the config.
	// Need to do this get-then-replace because of CBG-2122
	dbConfig = rt.NewDbConfig()
	delete(oidcOptions.Providers, providerName)
	providers["INVALID"] = mockProviderWith("INVALID")
	providers["INVALID"].Issuer = "INVALID"

	RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.db}}/_config?disable_oidc_validation=true", string(base.MustJSONMarshal(t, &dbConfig))), http.StatusCreated)

	// Check that the user is still present, but with no OIDC info
	res = rt.SendAdminRequest(http.MethodGet, "/{{.db}}/_user/"+subject, "")
	RequireStatus(t, res, http.StatusOK)
	adminResult = db.Body{}
	require.NoError(t, base.JSONUnmarshal(res.Body.Bytes(), &adminResult))

	assert.NotContains(t, maps.Keys(adminResult), "jwt_issuer", "Expected to not have jwt_issuer in /_user response")

	// Check that the user can't authenticate anymore
	RequireStatus(t, rt.SendRequestWithHeaders(http.MethodPost, "/{{.db}}/_session", "{}", map[string]string{"Authorization": BearerToken + " " + jwt}), http.StatusUnauthorized)

	// Finally, check that the user can sign in through basic auth, but their OIDC roles/channels get revoked
	RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.db}}/_user/"+subject, GetUserPayload(t, "", RestTesterDefaultUserPassword, "", rt.GetSingleDataStore(), nil, nil)), http.StatusOK)

	res = rt.SendUserRequest(http.MethodPost, "/{{.db}}/_session", "{}", subject)
	RequireStatus(t, res, http.StatusOK)

	var sessionResponse struct {
		UserCtx db.Body `json:"userCtx"`
	}
	require.NoError(t, base.JSONUnmarshal(res.Body.Bytes(), &sessionResponse))
	// session response only contains non collection channels, and is blank if there is no default collection
	if base.TestsUseNamedCollections() {
		require.Nil(t, sessionResponse.UserCtx["channels"])
	} else {
		require.Equal(t, slices.Collect(maps.Keys(sessionResponse.UserCtx["channels"].(map[string]any))), []string{"!"})

	}
}

// This test verifies the edge case of having two different OIDC providers with different role/channel configurations
// but with UsernameClaim set in a way that means they create users with the same username, yet with different access.
func TestOpenIDConnectIssuerChange(t *testing.T) {
	base.RequireNumTestBuckets(t, 2)

	base.SetUpTestLogging(t, base.LevelDebug, base.KeyAuth, base.KeyAccess, base.KeyHTTP)
	const (
		testDocName = "testDoc"
		subject     = "frodo"
	)

	ctx := base.TestCtx(t)
	// We need to create two different sync gateways, so that we have two different OIDC issuers to test with.
	// Note that we set the OIDC config after the mock SG is running, because we need to know its URL for the issuer field
	tb1 := base.GetTestBucket(t)
	defer tb1.Close(ctx)
	rt1Config := RestTesterConfig{
		DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{
			Unsupported: &db.UnsupportedOptions{
				OidcTestProvider: &db.OidcTestProviderOptions{Enabled: true},
			},
		}},
		CustomTestBucket: tb1,
	}
	rt1 := NewRestTesterDefaultCollection(t, &rt1Config) // CBG-2618: fix collection channel access
	defer rt1.Close()

	msg1 := httptest.NewServer(rt1.TestPublicHandler())
	defer msg1.Close()

	rt2 := NewRestTesterDefaultCollection(t, // CBG-2618: fix collection channel access
		&RestTesterConfig{DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{
			Unsupported: &db.UnsupportedOptions{
				OidcTestProvider: &db.OidcTestProviderOptions{
					Enabled: true,
				},
			},
		}}})
	defer rt2.Close()
	msg2 := httptest.NewServer(rt2.TestPublicHandler())
	defer msg2.Close()

	// We need to update the config now because there's a chicken-and-egg problem - we need to know the ports of the mock
	// sync gateways for the issuer fields
	newCfg := rt1.DatabaseConfig.DbConfig
	newCfg.OIDCConfig = &auth.OIDCOptions{
		Providers: auth.OIDCProviderMap{
			"test": &auth.OIDCProvider{
				JWTConfigCommon: auth.JWTConfigCommon{
					Issuer:   fmt.Sprintf("%s/%s/_oidc_testing", msg1.URL, rt1.DatabaseConfig.Name),
					ClientID: new("sync_gateway"),
					Register: true,
					// this UsernameClaim is critical - we'll generate two users from two different OIDC issuers but with the same username
					UsernameClaim: "username",
					ChannelsClaim: "channels",
				},
			},
			"test2": &auth.OIDCProvider{
				JWTConfigCommon: auth.JWTConfigCommon{
					Issuer:        fmt.Sprintf("%s/%s/_oidc_testing", msg2.URL, rt2.DatabaseConfig.Name),
					ClientID:      new("sync_gateway"),
					Register:      true,
					UsernameClaim: "username",
				},
			},
		},
	}
	updateReqJSON, err := json.Marshal(&newCfg)
	require.NoError(t, err, "Failed to marshal update request body")
	testRes := rt1.SendAdminRequest(http.MethodPut, fmt.Sprintf("/%s/_config", rt1Config.DatabaseConfig.Name), string(updateReqJSON))
	RequireStatus(t, testRes, http.StatusCreated)

	cookieJar, err := cookiejar.New(nil)
	require.NoError(t, err)
	httpClient := &http.Client{Jar: cookieJar}

	testDocBody := struct {
		Channels []string `json:"channels"`
	}{
		Channels: []string{"foo"},
	}
	testDocJSON, err := json.Marshal(testDocBody)
	require.NoError(t, err, "Failed to marshal test doc payload")
	tdRes := rt1.SendAdminRequest(http.MethodPut, fmt.Sprintf("/%s/%s", rt1.DatabaseConfig.Name, testDocName), string(testDocJSON))
	RequireStatus(t, tdRes, http.StatusCreated)

	jwt, err := createJWTWithExtraClaims(subject, fmt.Sprintf("%s/%s/_oidc_testing", msg1.URL, rt1.DatabaseConfig.Name), AuthState{TokenTTL: time.Hour}, map[string]any{
		"username": "frodo",
		"channels": "foo",
	})
	require.NoError(t, err, "Failed to create test JWT")
	base.DebugfCtx(base.TestCtx(t), base.KeyAll, "Test JWT: %v", jwt)

	req, err := http.NewRequest(http.MethodPost, fmt.Sprintf("%s/%s/_session", msg1.URL, rt1.DatabaseConfig.Name), bytes.NewReader([]byte("{}")))
	require.NoError(t, err, "Failed to create test session request")
	req.Header.Set("Authorization", BearerToken+" "+jwt)
	res, err := httpClient.Do(req)
	require.NoError(t, err, "Failed to execute test session request")
	assert.NoError(t, res.Body.Close())
	require.Equal(t, http.StatusOK, res.StatusCode, "Bad session request status")

	// Now, with that session, try to get the test doc
	req, err = http.NewRequest(http.MethodGet, fmt.Sprintf("%s/%s/%s", msg1.URL, rt1.DatabaseConfig.Name, testDocName), nil)
	require.NoError(t, err, "Failed to create test doc request")
	req.Header.Add("Authorization", BearerToken+" "+jwt)
	res, err = httpClient.Do(req)
	require.NoError(t, err, "Failed to send test doc request")
	assert.NoError(t, res.Body.Close())
	assert.Equal(t, http.StatusOK, res.StatusCode, "No access")

	// Now sign in again with a different issuer but the same username
	jwt, err = createJWTWithExtraClaims(subject, fmt.Sprintf("%s/%s/_oidc_testing", msg2.URL, rt2.DatabaseConfig.Name), AuthState{TokenTTL: time.Hour}, map[string]any{
		"username": "frodo",
	})
	require.NoError(t, err, "Failed to create test JWT")
	base.DebugfCtx(base.TestCtx(t), base.KeyAll, "Test JWT: %v", jwt)

	req, err = http.NewRequest(http.MethodPost, fmt.Sprintf("%s/%s/_session", msg1.URL, rt1.DatabaseConfig.Name), bytes.NewReader([]byte("{}")))
	require.NoError(t, err, "Failed to create test session request")
	req.Header.Set("Authorization", BearerToken+" "+jwt)
	res, err = httpClient.Do(req)
	require.NoError(t, err, "Failed to execute test session request")
	assert.NoError(t, res.Body.Close())
	require.Equal(t, http.StatusOK, res.StatusCode, "Bad session request status")

	req, err = http.NewRequest(http.MethodGet, fmt.Sprintf("%s/%s/%s", msg1.URL, rt1.DatabaseConfig.Name, testDocName), nil)
	require.NoError(t, err, "Failed to create test doc request")
	req.Header.Add("Authorization", BearerToken+" "+jwt)
	res, err = httpClient.Do(req)
	require.NoError(t, err, "Failed to send test doc request")
	assert.NoError(t, res.Body.Close())
	assert.Equal(t, http.StatusForbidden, res.StatusCode, "Shouldn't have access")
}

func TestPutDBConfigOIDC(t *testing.T) {
	base.LongRunningTest(t)

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP)

	ctx := base.TestCtx(t)
	tb := base.GetTestBucket(t)
	defer tb.Close(ctx)

	sc, closeFn := StartBootstrapServer(t)
	defer closeFn()

	resp := BootstrapAdminRequest(t, sc, http.MethodPut, "/db/",
		fmt.Sprintf(
			`{"bucket": "%s", "index": {"num_replicas": 0}, "use_views": %t}`,
			tb.GetName(), base.TestsDisableGSI(),
		),
	)
	resp.RequireStatus(http.StatusCreated)

	// Attempt to update the config with an invalid OIDC issuer - should fail
	invalidOIDCConfig := fmt.Sprintf(
		`{
			"bucket": "%s",
			"index": {"num_replicas": 0},
			"use_views": %t,
			"oidc": {
				"providers": {
					"test": {
						"issuer": "https://test.invalid",
						"client_id": "test"
					}
				}
			}
		}`,
		tb.GetName(), base.TestsDisableGSI(),
	)

	resp = BootstrapAdminRequest(t, sc, http.MethodPut, "/db/_config", invalidOIDCConfig)
	resp.RequireStatus(http.StatusBadRequest)

	// Now pass the parameter to skip the validation
	resp = BootstrapAdminRequest(t, sc, http.MethodPut, "/db/_config?disable_oidc_validation=true", invalidOIDCConfig)
	resp.RequireStatus(http.StatusCreated)

	// Enable the test provider and point an OIDC provider at it in the same update
	validOIDCConfig := fmt.Sprintf(
		`{
			"bucket": "%s",
			"index": {"num_replicas": 0},
			"use_views": %t,
			"unsupported": {
				"oidc_test_provider": {
					"enabled": true
				}
			},
			"oidc": {
				"providers": {
					"test": {
						"issuer": "http://%s/db/_oidc_testing",
						"client_id": "sync_gateway"
					}
				}
			}
		}`,
		tb.GetName(), base.TestsDisableGSI(), mustGetServerAddr(t, sc, publicServer),
	)

	resp = BootstrapAdminRequest(t, sc, http.MethodPut, "/db/_config", validOIDCConfig)
	resp.RequireStatus(http.StatusCreated)
}

// providerSpec declaratively describes one OIDC provider for TestNoOIDCValidationOnRemoval: which
// mock server it should be wired to, and whether that server should truthfully report this
// provider's issuer from its discovery endpoint. A spec with truthful=false remains mismatched
// against whatever its server is currently truthfully answering as - this is how "invalid"
// providers are expressed, with no separate validity flag needed.
type providerSpec struct {
	name      string
	server    string
	options   []mockProviderOption
	truthful  bool
	isDefault bool
}

// buildProviders constructs an OIDCProviderMap from specs, wiring each provider's Issuer/DiscoveryURI
// to the named mock server, and returns the name of the spec marked isDefault (if any).
func buildProviders(specs []providerSpec, servers map[string]*mockAuthServer) (auth.OIDCProviderMap, string) {
	providers := make(auth.OIDCProviderMap, len(specs))
	var defaultProvider string
	for _, spec := range specs {
		provider := mockProviderWith(spec.name, spec.options...)
		server := servers[spec.server]
		provider.Issuer = server.URL + "/" + spec.name
		provider.DiscoveryURI = auth.GetStandardDiscoveryEndpoint(provider.Issuer)
		if spec.truthful {
			server.options.issuer = provider.Issuer
		}
		if spec.isDefault {
			defaultProvider = spec.name
		}
		providers[spec.name] = provider
	}
	return providers, defaultProvider
}

// newMockAuthServers starts one mock OAuth2 server per name, keyed by name, and registers cleanup.
func newMockAuthServers(t *testing.T, names ...string) map[string]*mockAuthServer {
	servers := make(map[string]*mockAuthServer, len(names))
	for _, name := range names {
		s, err := newMockAuthServer()
		require.NoError(t, err, "Error creating mock oauth2 server")
		s.Start()
		t.Cleanup(s.Shutdown)
		servers[name] = s
	}
	return servers
}

// startProviderServer starts a mock OAuth2 server whose discovery document reports its issuer as
// <url>/issuerName, and registers cleanup. A provider built with a different name against the same
// server is therefore permanently invalid, since its issuer will never match what the server
// answers as - see providerOn.
func startProviderServer(t *testing.T, issuerName string) *mockAuthServer {
	server, err := newMockAuthServer()
	require.NoError(t, err, "Error creating mock oauth2 server")
	server.Start()
	t.Cleanup(server.Shutdown)
	server.options.issuer = server.URL + "/" + issuerName
	return server
}

// providerOn builds a provider named name whose issuer and discovery endpoint point at server.
// Whether it validates depends on whether server was started with the same name.
func providerOn(server *mockAuthServer, name string) *auth.OIDCProvider {
	provider := mockProviderWith(name, mockProviderRegister{})
	provider.Issuer = server.URL + "/" + name
	provider.DiscoveryURI = auth.GetStandardDiscoveryEndpoint(provider.Issuer)
	return provider
}

// updatePersistedConfig mutates the database config stored in the bucket without going through the
// admin API, simulating a change made by another Sync Gateway node. The node under test keeps its
// existing in-memory config, since nothing here triggers a reload.
func updatePersistedConfig(t *testing.T, rt *RestTester, dbName string, mutator func(*DatabaseConfig)) {
	sc := rt.ServerContext()
	ctx := rt.Context()
	_, err := sc.BootstrapContext.UpdateConfig(ctx, rt.Bucket().GetName(), sc.Config.Bootstrap.ConfigGroupID, dbName,
		func(bucketDbConfig *DatabaseConfig) (*DatabaseConfig, error) {
			mutator(bucketDbConfig)
			version, err := GenerateDatabaseConfigVersionID(ctx, bucketDbConfig.Version, &bucketDbConfig.DbConfig)
			if err != nil {
				return nil, err
			}
			bucketDbConfig.Version = version
			return bucketDbConfig, nil
		})
	require.NoError(t, err)
}

// makeProviderToken mints a JWT claiming to be issued by spec's own provider, signed by spec's own
// mock server. Whether it actually authenticates depends on spec.truthful: a genuine mismatch
// (truthful=false) makes real-time discovery fail regardless of any config-save-time validation skip.
func makeProviderToken(t *testing.T, servers map[string]*mockAuthServer, spec providerSpec, extraClaims map[string]any) string {
	server := servers[spec.server]
	claims := claimsAuthenticWithExtraClaims(extraClaims)
	claims.primaryClaims.Issuer = server.URL + "/" + spec.name
	token, err := server.makeToken(claims)
	require.NoError(t, err)
	return token
}

// verifyProviderAuth checks each spec authenticates as expected (per spec.truthful). It reuses a
// token from a prior call for the same provider name if one exists in tokens, and mints (and
// records) a new one otherwise - so a token minted before a config change gets re-checked as-is
// after the change, rather than re-derived.
func verifyProviderAuth(t *testing.T, rt *RestTester, servers map[string]*mockAuthServer, specs []providerSpec, extraClaims map[string]any, tokens map[string]string) {
	for _, spec := range specs {
		token, ok := tokens[spec.name]
		if !ok {
			token = makeProviderToken(t, servers, spec, extraClaims)
			tokens[spec.name] = token
		}
		expected := http.StatusUnauthorized
		if spec.truthful {
			expected = http.StatusOK
		}
		RequireStatus(t, rt.SendRequestWithHeaders(http.MethodPost, "/{{.db}}/_session", "{}", map[string]string{"Authorization": BearerToken + " " + token}), expected)
	}
}

func TestNoOIDCValidationOnRemoval(t *testing.T) {

	const (
		provider1       = "provider1"
		provider2       = "provider2"
		invalidProvider = "invalidProvider"
		subject         = "noah"
		usernameClaim   = "username"
		channelsClaim   = "channels"
		testChannelName = "test_channel"
	)

	validOpts := []mockProviderOption{mockProviderRegister{}, mockProviderUserPrefix{""}, mockProviderUsernameClaim{usernameClaim}, mockProviderChannelsClaim{channelsClaim}}

	servers := newMockAuthServers(t, "primary", "secondary")

	tests := []struct {
		name             string
		providers        []providerSpec
		updatedProviders []providerSpec
	}{
		{
			name: "remove a valid provider and default one remains",
			providers: []providerSpec{
				{name: provider1, server: "primary", options: validOpts, truthful: true, isDefault: true},
				{name: provider2, server: "secondary", options: validOpts, truthful: true},
			},
			updatedProviders: []providerSpec{
				{name: provider1, server: "primary", options: validOpts, truthful: true},
			},
		},
		{
			name: "remove default provider and another valid one remains",
			providers: []providerSpec{
				{name: provider1, server: "primary", options: validOpts, truthful: true, isDefault: true},
				{name: provider2, server: "secondary", options: validOpts, truthful: true},
			},
			updatedProviders: []providerSpec{
				{name: provider2, server: "secondary", options: validOpts, truthful: true, isDefault: true},
			},
		},
		{
			name: "remove valid provider and the invalid one remains",
			providers: []providerSpec{
				{name: provider1, server: "primary", options: validOpts, truthful: true, isDefault: true},
				{name: invalidProvider, server: "primary"},
			},
			updatedProviders: []providerSpec{
				{name: invalidProvider, server: "primary"},
			},
		},
		{
			name: "remove invalid provider and the default one remains",
			providers: []providerSpec{
				{name: provider1, server: "primary", options: validOpts, truthful: true, isDefault: true},
				{name: invalidProvider, server: "primary"},
			},
			updatedProviders: []providerSpec{
				{name: provider1, server: "primary", options: validOpts, truthful: true},
			},
		},
		{
			name: "remove valid provider and add new valid provider, while invalid remains",
			providers: []providerSpec{
				{name: provider1, server: "primary", options: validOpts, truthful: true, isDefault: true},
				{name: invalidProvider, server: "primary"},
			},
			updatedProviders: []providerSpec{
				{name: invalidProvider, server: "primary"},
				{name: provider2, server: "secondary", options: validOpts, truthful: true},
			},
		},
		{
			name: "remove default provider and promote another valid provider to default, invalid remains",
			providers: []providerSpec{
				{name: provider1, server: "primary", options: validOpts, truthful: true, isDefault: true},
				{name: invalidProvider, server: "primary"},
				{name: provider2, server: "secondary", options: validOpts, truthful: true},
			},
			updatedProviders: []providerSpec{
				{name: invalidProvider, server: "primary"},
				{name: provider2, server: "secondary", options: validOpts, truthful: true, isDefault: true},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {

			rt := NewRestTester(tt, &RestTesterConfig{PersistentConfig: true})
			defer rt.Close()

			extraClaims := map[string]any{
				usernameClaim: subject,
				channelsClaim: []string{testChannelName},
			}
			tokens := make(map[string]string)

			providers, defaultProvider := buildProviders(test.providers, servers)

			dbConfig := rt.NewDbConfig()
			dbConfig.OIDCConfig = &auth.OIDCOptions{
				Providers:       providers,
				DefaultProvider: new(defaultProvider),
			}

			// The invalid provider's issuer doesn't match its own discovery document (its mock server
			// truthfully answers as a different provider), so validation must be disabled to allow
			// database creation to succeed with both providers configured.
			RequireStatus(tt, rt.SendAdminRequest(http.MethodPut, "/db/?disable_oidc_validation=true", string(base.MustJSONMarshal(tt, &dbConfig))), http.StatusCreated)

			// Sanity check every provider in the initial config: valid ones authenticate, mismatched
			// ones don't. Tokens minted here get reused after the update below.
			verifyProviderAuth(tt, rt, servers, test.providers, extraClaims, tokens)

			updatedProviders, newDefaultProvider := buildProviders(test.updatedProviders, servers)
			dbConfig.OIDCConfig = &auth.OIDCOptions{
				Providers:       updatedProviders,
				DefaultProvider: new(newDefaultProvider),
			}

			RequireStatus(tt, rt.SendAdminRequest(http.MethodPut, "/{{.db}}/_config", string(base.MustJSONMarshal(tt, &dbConfig))), http.StatusCreated)

			// Re-check every provider in the final config using the SAME tokens minted before the
			// update where possible (only a genuinely new provider gets a freshly minted one here) -
			// valid ones should still authenticate, mismatched ones still shouldn't.
			verifyProviderAuth(tt, rt, servers, test.updatedProviders, extraClaims, tokens)

			// Confirm the pre-update token for any provider that got removed entirely no longer
			// authenticates - reusing the exact token from before the removal.
			for _, spec := range test.providers {
				if _, stillPresent := updatedProviders[spec.name]; stillPresent {
					continue
				}
				RequireStatus(tt, rt.SendRequestWithHeaders(http.MethodPost, "/{{.db}}/_session", "{}", map[string]string{"Authorization": BearerToken + " " + tokens[spec.name]}), http.StatusUnauthorized)
			}
		})
	}

}

// TestCreateDBWithInvalidOIDCProvider verifies that creating a brand new database with an OIDC
// provider whose issuer doesn't match its own discovery document fails validation by default.
// There's no existing database to compare against on creation, so every provider is inherently
// new and must still be validated unless disable_oidc_validation is explicitly passed.
func TestCreateDBWithInvalidOIDCProvider(t *testing.T) {
	mockAuthServer, err := newMockAuthServer()
	require.NoError(t, err, "Error creating mock oauth2 server")
	mockAuthServer.Start()
	defer mockAuthServer.Shutdown()
	mockAuthServer.options.issuer = mockAuthServer.URL + "/actual-issuer"

	invalidProvider := mockProvider("invalidProvider")
	invalidProvider.Issuer = mockAuthServer.URL + "/invalidProvider" // doesn't match mockAuthServer.options.issuer
	invalidProvider.DiscoveryURI = auth.GetStandardDiscoveryEndpoint(invalidProvider.Issuer)

	rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
	defer rt.Close()

	dbConfig := rt.NewDbConfig()
	dbConfig.OIDCConfig = &auth.OIDCOptions{
		Providers: auth.OIDCProviderMap{"invalidProvider": invalidProvider},
	}

	RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusBadRequest)
}

// TestOIDCRevalidationOnInPlaceProviderChange verifies that changing an existing provider in place -
// same name, but a discovery-relevant field altered - is re-validated rather than treated as
// already-known. SetRevalidationFlags (auth/oidc.go) compares provider content, not just names, so a
// changed Issuer must still be checked against its discovery document even though the provider name
// was already present in the running config.
func TestOIDCRevalidationOnInPlaceProviderChange(t *testing.T) {
	mockAuthServer, err := newMockAuthServer()
	require.NoError(t, err, "Error creating mock oauth2 server")
	mockAuthServer.Start()
	defer mockAuthServer.Shutdown()
	mockAuthServer.options.issuer = mockAuthServer.URL + "/provider1"

	provider := mockProviderWith("provider1", mockProviderRegister{})
	provider.Issuer = mockAuthServer.URL + "/provider1"
	provider.DiscoveryURI = auth.GetStandardDiscoveryEndpoint(provider.Issuer)

	rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
	defer rt.Close()

	dbConfig := rt.NewDbConfig()
	dbConfig.OIDCConfig = &auth.OIDCOptions{
		Providers: auth.OIDCProviderMap{"provider1": provider},
	}
	RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)

	// Update "provider1" in-place: same name, but the issuer now points somewhere that no longer
	// matches what mockAuthServer actually answers as. The provider's content genuinely changed, so
	// it must be re-validated and the update rejected.
	changedProvider := mockProviderWith("provider1", mockProviderRegister{})
	changedProvider.Issuer = mockAuthServer.URL + "/some-other-issuer"
	changedProvider.DiscoveryURI = auth.GetStandardDiscoveryEndpoint(changedProvider.Issuer)

	updatedDbConfig := rt.NewDbConfig()
	updatedDbConfig.OIDCConfig = &auth.OIDCOptions{
		Providers: auth.OIDCProviderMap{"provider1": changedProvider},
	}

	RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.db}}/_config", string(base.MustJSONMarshal(t, &updatedDbConfig))), http.StatusBadRequest)
}

// TestOIDCRevalidationSkippedWithTlsSkipVerify checks that resubmitting an OIDC provider's config
// completely unchanged still succeeds, both with and without oidc_tls_skip_verify enabled.
// This is why the comparison in auth/oidc.go deliberately excludes
// InsecureSkipVerify: it is populated server-side from db.Options.UnsupportedOptions.OidcTlsSkipVerify
// on the running provider, but is never populated on a provider parsed straight from a request body,
// so comparing it would report every provider as changed whenever that option is enabled.
func TestOIDCRevalidationSkippedWithTlsSkipVerify(t *testing.T) {
	for _, oidcSkipTlsVerify := range []bool{true, false} {
		t.Run(fmt.Sprintf("oidcSkipTlsVerify=%t", oidcSkipTlsVerify), func(t *testing.T) {
			// A fresh server per subtest, since it gets shut down mid-test below.
			mockAuthServer, err := newMockAuthServer()
			require.NoError(t, err, "Error creating mock oauth2 server")
			mockAuthServer.Start()
			defer mockAuthServer.Shutdown()
			mockAuthServer.options.issuer = mockAuthServer.URL + "/provider1"

			providers := auth.OIDCProviderMap{
				"provider1": mockProviderWith("provider1", mockProviderRegister{}),
			}
			refreshProviderConfig(providers, mockAuthServer.URL)
			rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
			defer rt.Close()

			dbConfig := rt.NewDbConfig()
			dbConfig.OIDCConfig = &auth.OIDCOptions{
				Providers: providers,
			}
			dbConfig.Unsupported = &db.UnsupportedOptions{OidcTlsSkipVerify: oidcSkipTlsVerify}

			RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)

			// Make the discovery URL unreachable, so a wrongly-forced revalidation would fail.
			mockAuthServer.Shutdown()

			// Resubmit "provider1" completely unchanged (same Issuer/DiscoveryURI/ClientID as at
			// creation). The update should succeed regardless of oidcSkipTlsVerify, since nothing
			// about the provider actually changed - even though its discovery URL is now unreachable.
			updatedProviders := auth.OIDCProviderMap{
				"provider1": mockProviderWith("provider1", mockProviderRegister{}),
			}
			refreshProviderConfig(updatedProviders, mockAuthServer.URL)

			updatedDbConfig := rt.NewDbConfig()
			updatedDbConfig.OIDCConfig = &auth.OIDCOptions{
				Providers: updatedProviders,
			}
			updatedDbConfig.Unsupported = &db.UnsupportedOptions{OidcTlsSkipVerify: oidcSkipTlsVerify}

			RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.db}}/_config", string(base.MustJSONMarshal(t, &updatedDbConfig))), http.StatusCreated)
		})
	}
}

// TestOIDCValidationSkippedOnUnrelatedConfigUpsert checks that a database config update with
// nothing to do with OIDC doesn't force revalidation of an existing, untouched provider.
// A POST (upsert/merge) that doesn't mention "oidc" at all parses to a nil OIDCConfig, so
// SetRevalidationFlags (auth/oidc.go) has nothing to mark on the incoming body. The existing
// provider still gets merged back in from the persisted config, but it compares unchanged against
// the running provider, so it is not re-validated as a side effect of an unrelated update.
func TestOIDCValidationSkippedOnUnrelatedConfigUpsert(t *testing.T) {
	mockAuthServer, err := newMockAuthServer()
	require.NoError(t, err, "Error creating mock oauth2 server")
	mockAuthServer.Start()
	defer mockAuthServer.Shutdown()
	mockAuthServer.options.issuer = mockAuthServer.URL + "/actual-issuer"

	invalidProvider := mockProvider("invalidProvider")
	invalidProvider.Issuer = mockAuthServer.URL + "/invalidProvider" // doesn't match mockAuthServer.options.issuer
	invalidProvider.DiscoveryURI = auth.GetStandardDiscoveryEndpoint(invalidProvider.Issuer)

	rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
	defer rt.Close()

	dbConfig := rt.NewDbConfig()
	dbConfig.OIDCConfig = &auth.OIDCOptions{
		Providers: auth.OIDCProviderMap{"invalidProvider": invalidProvider},
	}

	// disable_oidc_validation is required here purely to get the intentionally-invalid provider
	// accepted in the first place - it's not used again below.
	RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/db/?disable_oidc_validation=true", string(base.MustJSONMarshal(t, &dbConfig))), http.StatusCreated)

	// POST an update that's entirely unrelated to OIDC - the body has no "oidc" key at all, so
	// SetRevalidationFlags has nothing to mark. The already-configured "invalidProvider" is
	// merged back in unchanged and must not be re-validated as a side effect of this update.
	unrelatedUpdate := DbConfig{
		RevsLimit: new(uint32(1000)),
	}
	RequireStatus(t, rt.SendAdminRequest(http.MethodPost, "/{{.db}}/_config", string(base.MustJSONMarshal(t, &unrelatedUpdate))), http.StatusCreated)
}

// TestOIDCValidationSkippedOnSubResourceConfigUpdates checks that the sub-resource config endpoints -
// sync function, import filter, and audit config - never re-run OIDC discovery. None of them can
// change OIDC config, so none of them call SetRevalidationFlags, and ForceRevalidation therefore
// stays at its default of false for every provider merged in from the persisted config. A database
// carrying a provider whose discovery would fail must still accept all of these updates.
func TestOIDCValidationSkippedOnSubResourceConfigUpdates(t *testing.T) {
	mockAuthServer, err := newMockAuthServer()
	require.NoError(t, err, "Error creating mock oauth2 server")
	mockAuthServer.Start()
	defer mockAuthServer.Shutdown()
	mockAuthServer.options.issuer = mockAuthServer.URL + "/actual-issuer"

	invalidProvider := mockProvider("invalidProvider")
	invalidProvider.Issuer = mockAuthServer.URL + "/invalidProvider" // doesn't match mockAuthServer.options.issuer
	invalidProvider.DiscoveryURI = auth.GetStandardDiscoveryEndpoint(invalidProvider.Issuer)

	rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
	defer rt.Close()

	dbConfig := rt.NewDbConfig()
	dbConfig.OIDCConfig = &auth.OIDCOptions{
		Providers: auth.OIDCProviderMap{"invalidProvider": invalidProvider},
	}

	// disable_oidc_validation is required only to get the intentionally-invalid provider accepted at
	// creation - it is deliberately not passed on any of the updates below.
	RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/db/?disable_oidc_validation=true", string(base.MustJSONMarshal(t, &dbConfig))), http.StatusCreated)

	// Make the discovery URL unreachable too, so any revalidation would fail loudly rather than
	// merely mismatching.
	mockAuthServer.Shutdown()

	RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/_config/sync", `function(doc){channel(doc.channels);}`), http.StatusOK)
	RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/_config/import_filter", `function(doc){return true;}`), http.StatusOK)
	RequireStatus(t, rt.SendAdminRequest(http.MethodPost, "/{{.db}}/_config/audit", `{"enabled":true}`), http.StatusOK)
}

// TestOIDCRevalidationSkippedOnIdenticalConfigResubmit checks the headline behaviour directly:
// resubmitting a multi-provider config completely unchanged re-runs no discovery at all. The mock
// servers are shut down before the update, so any provider that got revalidated would fail.
func TestOIDCRevalidationSkippedOnIdenticalConfigResubmit(t *testing.T) {
	servers := newMockAuthServers(t, "primary", "secondary")
	servers["primary"].options.issuer = servers["primary"].URL + "/provider1"
	servers["secondary"].options.issuer = servers["secondary"].URL + "/provider2"

	buildConfig := func(rt *RestTester) *DbConfig {
		provider1 := mockProviderWith("provider1", mockProviderRegister{})
		provider1.Issuer = servers["primary"].URL + "/provider1"
		provider1.DiscoveryURI = auth.GetStandardDiscoveryEndpoint(provider1.Issuer)

		provider2 := mockProviderWith("provider2", mockProviderRegister{})
		provider2.Issuer = servers["secondary"].URL + "/provider2"
		provider2.DiscoveryURI = auth.GetStandardDiscoveryEndpoint(provider2.Issuer)

		dbConfig := rt.NewDbConfig()
		dbConfig.OIDCConfig = &auth.OIDCOptions{
			Providers:       auth.OIDCProviderMap{"provider1": provider1, "provider2": provider2},
			DefaultProvider: new("provider1"),
		}
		return &dbConfig
	}

	rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
	defer rt.Close()

	// Both providers are valid, so creation validates them for real and succeeds.
	RequireStatus(t, rt.CreateDatabase("db", *buildConfig(rt)), http.StatusCreated)

	// Now make both discovery endpoints unreachable and resubmit the identical config. Nothing
	// changed, so nothing should be revalidated.
	servers["primary"].Shutdown()
	servers["secondary"].Shutdown()

	RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.db}}/_config", string(base.MustJSONMarshal(t, buildConfig(rt)))), http.StatusCreated)
}

// TestOIDCNullProviderDefinition checks that an explicit null in the providers map is rejected or
// skipped gracefully rather than panicking into a 500. A null unmarshals to a nil *OIDCProvider,
// which both DbConfig.validate and the provider load in StartOnlineProcesses must tolerate - the
// latter matters because a null paired with a valid provider still passes validation.
func TestOIDCNullProviderDefinition(t *testing.T) {
	mockAuthServer, err := newMockAuthServer()
	require.NoError(t, err, "Error creating mock oauth2 server")
	mockAuthServer.Start()
	defer mockAuthServer.Shutdown()
	mockAuthServer.options.issuer = mockAuthServer.URL + "/provider1"

	validProvider := mockProviderWith("provider1", mockProviderRegister{})
	validProvider.Issuer = mockAuthServer.URL + "/provider1"
	validProvider.DiscoveryURI = auth.GetStandardDiscoveryEndpoint(validProvider.Issuer)

	t.Run("null provider only", func(t *testing.T) {
		rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
		defer rt.Close()

		dbConfig := rt.NewDbConfig()
		dbConfig.OIDCConfig = &auth.OIDCOptions{
			Providers: auth.OIDCProviderMap{"nullProvider": nil},
		}

		// The only provider is unusable, so validation reports no valid providers - a 400, not a 500.
		RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusBadRequest)
	})

	t.Run("null provider alongside a valid one", func(t *testing.T) {
		rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
		defer rt.Close()

		dbConfig := rt.NewDbConfig()
		dbConfig.OIDCConfig = &auth.OIDCOptions{
			Providers: auth.OIDCProviderMap{"provider1": validProvider, "nullProvider": nil},
		}

		// Rejected even though another provider is valid - a null would otherwise be accepted here
		// and then silently dropped when the database loads.
		RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusBadRequest)
	})

	t.Run("null provider rejected on config update", func(t *testing.T) {
		rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
		defer rt.Close()

		dbConfig := rt.NewDbConfig()
		dbConfig.OIDCConfig = &auth.OIDCOptions{
			Providers: auth.OIDCProviderMap{"provider1": validProvider},
		}
		RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)

		// Adding a null provider to an existing database is rejected the same way as at creation.
		updatedConfig := rt.NewDbConfig()
		updatedConfig.OIDCConfig = &auth.OIDCOptions{
			Providers: auth.OIDCProviderMap{"provider1": validProvider, "nullProvider": nil},
		}
		RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.db}}/_config", string(base.MustJSONMarshal(t, &updatedConfig))), http.StatusBadRequest)
	})
}

// TestOIDCRevalidationConsistentWhenOffline checks that an offline database skips revalidation for
// an unchanged provider exactly as an online one does. SetRevalidationFlags compares against
// DatabaseContext.ConfiguredOIDCProviders rather than OIDCProviders - the latter is populated only
// by StartOnlineProcesses, so keying on it would make every offline config update revalidate every
// provider, purely because of when the database happened to be updated.
func TestOIDCRevalidationConsistentWhenOffline(t *testing.T) {
	mockAuthServer, err := newMockAuthServer()
	require.NoError(t, err, "Error creating mock oauth2 server")
	mockAuthServer.Start()
	defer mockAuthServer.Shutdown()
	mockAuthServer.options.issuer = mockAuthServer.URL + "/provider1"

	provider := mockProviderWith("provider1", mockProviderRegister{})
	provider.Issuer = mockAuthServer.URL + "/provider1"
	provider.DiscoveryURI = auth.GetStandardDiscoveryEndpoint(provider.Issuer)

	rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
	defer rt.Close()

	dbConfig := rt.NewDbConfig()
	dbConfig.StartOffline = new(true)
	dbConfig.OIDCConfig = &auth.OIDCOptions{
		Providers: auth.OIDCProviderMap{"provider1": provider},
	}
	RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)

	// Make discovery unreachable, so anything that does get revalidated fails loudly.
	mockAuthServer.Shutdown()

	// Resubmitting the identical config against an offline database skips revalidation, exactly as
	// it would if the database were online.
	RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.db}}/_config", string(base.MustJSONMarshal(t, &dbConfig))), http.StatusCreated)

	// A genuine in-place change is still revalidated while offline, and fails because discovery is
	// unreachable - so the skip above is change detection, not a blanket offline exemption.
	changedProvider := mockProviderWith("provider1", mockProviderRegister{})
	changedProvider.Issuer = mockAuthServer.URL + "/some-other-issuer"
	changedProvider.DiscoveryURI = auth.GetStandardDiscoveryEndpoint(changedProvider.Issuer)

	changedConfig := rt.NewDbConfig()
	changedConfig.StartOffline = new(true)
	changedConfig.OIDCConfig = &auth.OIDCOptions{
		Providers: auth.OIDCProviderMap{"provider1": changedProvider},
	}
	RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.db}}/_config", string(base.MustJSONMarshal(t, &changedConfig))), http.StatusBadRequest)
}

// TestOIDCNoRevalidationForPeerAddedProvider asserts that a provider another node added to the
// persisted config, which this node has not loaded yet, does not make an unrelated config update
// re-run OIDC discovery.
func TestOIDCNoRevalidationForPeerAddedProvider(t *testing.T) {
	srv := startProviderServer(t, "other") // never answers as "peer"

	rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
	defer rt.Close()

	// This node loads a database with no OIDC config at all.
	RequireStatus(t, rt.CreateDatabase("db", rt.NewDbConfig()), http.StatusCreated)

	// A peer node adds a provider whose discovery document contradicts its issuer.
	updatePersistedConfig(t, rt, "db", func(cfg *DatabaseConfig) {
		cfg.OIDCConfig = &auth.OIDCOptions{Providers: auth.OIDCProviderMap{"peer": providerOn(srv, "peer")}}
	})
	require.Nil(t, rt.GetDatabase().Options.OIDCOptions, "this node must still be unaware of the peer's provider")

	// An update with nothing to do with OIDC must not be blocked by that provider.
	unrelated := DbConfig{RevsLimit: new(uint32(1234))}
	RequireStatus(t, rt.SendAdminRequest(http.MethodPost, "/{{.db}}/_config", string(base.MustJSONMarshal(t, &unrelated))), http.StatusCreated)
}

// TestOIDCRevalidationForProviderAbsentFromPersistedConfig asserts the other direction: a provider
// that is new relative to the persisted config is validated, even when it happens to match a copy
// this node still holds in memory.
func TestOIDCRevalidationForProviderAbsentFromPersistedConfig(t *testing.T) {
	srv := startProviderServer(t, "provider1")

	rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
	defer rt.Close()

	dbConfig := rt.NewDbConfig()
	dbConfig.OIDCConfig = &auth.OIDCOptions{Providers: auth.OIDCProviderMap{"provider1": providerOn(srv, "provider1")}}
	RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)

	// A peer node removed the provider. This node has not polled for that yet, so it still holds it.
	updatePersistedConfig(t, rt, "db", func(cfg *DatabaseConfig) { cfg.OIDCConfig = nil })
	require.NotNil(t, rt.GetDatabase().Options.OIDCOptions, "this node must still hold the provider the peer removed")

	// Discovery is now permanently broken for that provider.
	srv.Shutdown()

	// Re-adding it is an addition relative to the persisted config, so it must be validated - and fail.
	RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.db}}/_config", string(base.MustJSONMarshal(t, &dbConfig))), http.StatusBadRequest)
}

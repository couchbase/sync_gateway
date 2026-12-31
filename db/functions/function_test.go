/*
Copyright 2022-Present Couchbase, Inc.

Use of this software is governed by the Business Source License included in
the file licenses/BSL-Couchbase.txt.  As of the Change Date specified in that
file, in accordance with the Business Source License, use of this software will
be governed by the Apache License, Version 2.0, included in the file
licenses/APL2.txt.
*/

package functions

import (
	"context"
	"strings"
	"testing"

	"github.com/couchbase/sync_gateway/auth"
	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/channels"
	"github.com/couchbase/sync_gateway/db"
	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
)

var allowAll = &Allow{Channels: []string{"*"}}

var kUserFunctionConfig = FunctionsConfig{
	Definitions: FunctionsDefs{
		"square": &FunctionConfig{
			Type:  "javascript",
			Code:  "function(context, args) {return args.numero * args.numero;}",
			Args:  []string{"numero"},
			Allow: &Allow{Channels: []string{"wonderland"}},
		},
		"exceptional": &FunctionConfig{
			Type:  "javascript",
			Code:  `function(context, args) {throw "oops";}`,
			Allow: allowAll,
		},
		"call_fn": &FunctionConfig{
			Type:  "javascript",
			Code:  `function(context, args) {return context.user.function("square", {numero: 7});}`,
			Allow: allowAll,
		},
		"factorial": &FunctionConfig{
			Type: "javascript",
			Args: []string{"n"},
			Code: `function(context, args) {if (args.n <= 1) return 1;
						else return args.n * context.user.function("factorial", {n: args.n-1});}`,
			Allow: allowAll,
		},
		"great_and_terrible": &FunctionConfig{
			Type:  "javascript",
			Code:  `function(context, args) {return "I am OZ the great and terrible";}`,
			Allow: &Allow{Channels: []string{"oz", "narnia"}},
		},
		"call_forbidden": &FunctionConfig{
			Type:  "javascript",
			Code:  `function(context, args) {return context.user.function("great_and_terrible");}`,
			Allow: allowAll,
		},
		"sudo_call_forbidden": &FunctionConfig{
			Type:  "javascript",
			Code:  `function(context, args) {return context.admin.function("great_and_terrible");}`,
			Allow: allowAll,
		},
		"admin_only": &FunctionConfig{
			Type:  "javascript",
			Code:  `function(context, args) {return "OK";}`,
			Allow: nil, // no 'allow' property means admin-only
		},
		"require_admin": &FunctionConfig{
			Type:  "javascript",
			Code:  `function(context, args) {context.requireAdmin(); return "OK";}`,
			Allow: allowAll,
		},
		"sudo_call_require_admin": &FunctionConfig{
			Type:  "javascript",
			Code:  `function(context, args) {return context.admin.function("require_admin");}`,
			Allow: allowAll,
		},
		"spoof_admin": &FunctionConfig{
			Type:  "javascript",
			Code:  `function(context, args) {isAdmin = true; context.user.isAdmin = true; context.requireAdmin(); return "OK";}`,
			Allow: allowAll,
		},
		"user_only": &FunctionConfig{
			Type:  "javascript",
			Code:  `function(context, args) {if (!context.user.name) throw "No user"; return context.user.name;}`,
			Allow: &Allow{Channels: []string{"user-${context.user.name}"}},
		},
		"alice_only": &FunctionConfig{
			Type:  "javascript",
			Code:  `function(context, args) {context.requireUser("alice"); return "OK";}`,
			Allow: allowAll,
		},
		"pevensies_only": &FunctionConfig{
			Type:  "javascript",
			Code:  `function(context, args) {context.requireUser(["peter","jane","eustace","lucy"]); return "OK";}`,
			Allow: allowAll,
		},
		"wonderland_only": &FunctionConfig{
			Type:  "javascript",
			Code:  `function(context, args) {context.requireAccess("wonderland"); context.requireAccess(["wonderland", "snark"]); return "OK";}`,
			Allow: allowAll,
		},
		"narnia_only": &FunctionConfig{
			Type:  "javascript",
			Code:  `function(context, args) {context.requireAccess("narnia"); return "OK";}`,
			Allow: allowAll,
		},
		"hero_only": &FunctionConfig{
			Type:  "javascript",
			Code:  `function(context, args) {context.requireRole(["hero", "antihero"]); return "OK";}`,
			Allow: allowAll,
		},
		"villain_only": &FunctionConfig{
			Type:  "javascript",
			Code:  `function(context, args) {context.requireRole(["villain"]); return "OK";}`,
			Allow: allowAll,
		},

		"getDoc": &FunctionConfig{
			Type:  "javascript",
			Code:  `function(context, args) {return context.user.defaultCollection.get(args.docID);}`,
			Args:  []string{"docID"},
			Allow: allowAll,
		},
		"putDoc": &FunctionConfig{
			Type:     "javascript",
			Code:     `function(context, args) {return context.user.defaultCollection.save(args.doc, args.docID);}`,
			Args:     []string{"docID", "doc"},
			Mutating: true,
			Allow:    allowAll,
		},
		"delDoc": &FunctionConfig{
			Type:     "javascript",
			Code:     `function(context, args) {return context.user.defaultCollection.delete(args.docID);}`,
			Args:     []string{"docID"},
			Mutating: true,
			Allow:    allowAll,
		},

		"illegal_putDoc": &FunctionConfig{
			Type:  "javascript",
			Code:  `function(context, args) {context.user.function("putDoc", args);}`,
			Args:  []string{"docID", "doc"},
			Allow: allowAll,
		},

		"legal_putDoc": &FunctionConfig{
			Type:  "javascript",
			Code:  `function(context, args) {context.admin.function("putDoc", args);}`,
			Args:  []string{"docID", "doc"},
			Allow: allowAll,
		},
	},
}

// Adds a user "alice" to the database, with role "hero"
// and access to channels "wonderland" and "lookingglass".
func addUserAlice(t *testing.T, db *db.Database) auth.User {
	authenticator := db.Authenticator(base.TestCtx(t))
	hero, err := authenticator.NewRole("hero", base.SetOf("heroes"))
	require.NoError(t, err)
	require.NoError(t, authenticator.Save(hero))

	villain, err := authenticator.NewRole("villain", base.SetOf("villains"))
	require.NoError(t, err)
	require.NoError(t, authenticator.Save(villain))

	user, err := authenticator.NewUser("alice", "pass", base.SetOf("wonderland", "lookingglass", "city-London", "user-alice"))
	require.NoError(t, err)
	user.SetExplicitRoles(channels.TimedSet{"hero": channels.NewVbSimpleSequence(1)}, 1)
	require.NoError(t, authenticator.Save(user), "Save")

	// Have to call GetUser to get a user object that's properly configured:
	user, err = authenticator.GetUser("alice")
	require.NoError(t, err)
	return user
}

// Unit test for JS user functions.
func TestUserFunctions(t *testing.T) {
	base.LongRunningTest(t)

	db, ctx := setupTestDBWithFunctions(t, &kUserFunctionConfig)
	defer db.Close(ctx)

	assert.NotNil(t, db.Options.UserFunctions)
	assert.NotNil(t, db.Options.UserFunctions.Definitions["square"])

	// First run the tests as an admin:
	t.Run("AsAdmin", func(t *testing.T) { testUserFunctionsAsAdmin(t, ctx, db) })

	// Now create a user and make it current:
	db.SetUser(addUserAlice(t, db))
	assert.True(t, db.User().RoleNames().Contains("hero"))

	// Repeat the tests as user "alice":
	t.Run("AsUser", func(t *testing.T) { testUserFunctionsAsUser(t, ctx, db) })

	guest, err := db.Authenticator(ctx).GetUser("")
	require.NoError(t, err)
	db.SetUser(guest)
	t.Run("AsGuest", func(t *testing.T) { testUserFunctionsAsGuest(t, ctx, db) })
}

// User function tests that work the same for admin and non-admin user:
func testUserFunctionsCommon(t *testing.T, ctx context.Context, db *db.Database) {
	// Basic call passing a parameter:
	result, err := db.CallUserFunction(ctx, "square", map[string]any{"numero": 42}, true)
	assert.NoError(t, err)
	assert.EqualValues(t, 42*42, result)

	// Function that calls a function:
	result, err = db.CallUserFunction(ctx, "call_fn", nil, true)
	assert.NoError(t, err)
	assert.EqualValues(t, 7*7, result)

	// `requireUser` test that passes:
	result, err = db.CallUserFunction(ctx, "alice_only", nil, true)
	assert.NoError(t, err)
	assert.EqualValues(t, "OK", result)

	// `requireChannel` test that passes:
	result, err = db.CallUserFunction(ctx, "wonderland_only", nil, true)
	assert.NoError(t, err)
	assert.EqualValues(t, "OK", result)

	// `requireRole` test that passes:
	result, err = db.CallUserFunction(ctx, "hero_only", nil, true)
	assert.NoError(t, err)
	assert.EqualValues(t, "OK", result)

	// Max call depth:
	result, err = db.CallUserFunction(ctx, "factorial", map[string]any{"n": 20}, true)
	assert.NoError(t, err)
	assert.EqualValues(t, 2.43290200817664e+18, result)

	// ERRORS:

	// Missing a parameter:
	_, err = db.CallUserFunction(ctx, "square", nil, true)
	assertHTTPError(t, err, 400)
	assert.ErrorContains(t, err, "numero")
	assert.ErrorContains(t, err, "square")

	// Extra parameter:
	_, err = db.CallUserFunction(ctx, "square", map[string]any{"numero": 42, "number": 0}, true)
	assertHTTPError(t, err, 400)
	assert.ErrorContains(t, err, "number")
	assert.ErrorContains(t, err, "square")

	// Function throws an exception:
	_, err = db.CallUserFunction(ctx, "exceptional", nil, true)
	assert.ErrorContains(t, err, "oops")
	assert.ErrorContains(t, err, "exceptional")
	jserr := err.(*jsError)
	assert.NotNil(t, jserr)

	// Call depth limit:
	_, err = db.CallUserFunction(ctx, "factorial", map[string]any{"n": kUserFunctionMaxCallDepth + 1}, true)
	assert.ErrorContains(t, err, "User function recursion too deep")
	assert.ErrorContains(t, err, "factorial")
}

// User-function tests, run as admin:
func testUserFunctionsAsAdmin(t *testing.T, ctx context.Context, db *db.Database) {
	testUserFunctionsCommon(t, ctx, db)

	// Admin-only (success):
	result, err := db.CallUserFunction(ctx, "admin_only", nil, true)
	assert.NoError(t, err)
	assert.EqualValues(t, "OK", result)

	result, err = db.CallUserFunction(ctx, "require_admin", nil, true)
	assert.NoError(t, err)
	assert.EqualValues(t, "OK", result)

	result, err = db.CallUserFunction(ctx, "pevensies_only", nil, true)
	assert.NoError(t, err)
	assert.EqualValues(t, "OK", result)

	result, err = db.CallUserFunction(ctx, "narnia_only", nil, true)
	assert.NoError(t, err)
	assert.EqualValues(t, "OK", result)

	result, err = db.CallUserFunction(ctx, "villain_only", nil, true)
	assert.NoError(t, err)
	assert.EqualValues(t, "OK", result)

	// ERRORS:

	// Checking `context.user.name`:
	_, err = db.CallUserFunction(ctx, "user_only", nil, true)
	assert.ErrorContains(t, err, "No user")
	jserr := err.(*jsError)
	assert.NotNil(t, jserr)

	// No such function:
	_, err = db.CallUserFunction(ctx, "xxxx", nil, true)
	assertHTTPError(t, err, 404)
}

// User-function tests, run as user "alice":
func testUserFunctionsAsUser(t *testing.T, ctx context.Context, db *db.Database) {
	testUserFunctionsCommon(t, ctx, db)

	// Checking `context.user.name`:
	result, err := db.CallUserFunction(ctx, "user_only", nil, true)
	assert.NoError(t, err)
	assert.EqualValues(t, "alice", result)

	// Checking `context.admin.func`
	_, err = db.CallUserFunction(ctx, "sudo_call_forbidden", nil, true)
	assert.NoError(t, err)

	// No such function:
	_, err = db.CallUserFunction(ctx, "xxxx", nil, true)
	assertHTTPError(t, err, 403) // not 404 as for an admin

	_, err = db.CallUserFunction(ctx, "great_and_terrible", nil, true)
	assertHTTPError(t, err, 403)

	_, err = db.CallUserFunction(ctx, "call_forbidden", nil, true)
	assertHTTPError(t, err, 403)
	assert.ErrorContains(t, err, "great_and_terrible") // failed fn name should appear in error

	_, err = db.CallUserFunction(ctx, "admin_only", nil, true)
	assertHTTPError(t, err, 403)

	_, err = db.CallUserFunction(ctx, "require_admin", nil, true)
	assertHTTPError(t, err, 403)

	_, err = db.CallUserFunction(ctx, "pevensies_only", nil, true)
	assertHTTPError(t, err, 403)

	_, err = db.CallUserFunction(ctx, "narnia_only", nil, true)
	assertHTTPError(t, err, 403)

	_, err = db.CallUserFunction(ctx, "villain_only", nil, true)
	assertHTTPError(t, err, 403)
}

// User-function tests, run as the anonymous GUEST user, which has an empty name but is not an admin:
func testUserFunctionsAsGuest(t *testing.T, ctx context.Context, db *db.Database) {
	_, err := db.CallUserFunction(ctx, "require_admin", nil, true)
	assertHTTPError(t, err, 403)

	// A function can't change whether its caller is an admin:
	_, err = db.CallUserFunction(ctx, "spoof_admin", nil, true)
	assertHTTPError(t, err, 403)

	for _, name := range []string{"alice_only", "pevensies_only", "wonderland_only", "hero_only"} {
		t.Run(name, func(t *testing.T) {
			_, err := db.CallUserFunction(ctx, name, nil, true)
			assertHTTPError(t, err, 401)
		})
	}

	// `context.admin` runs the called function as an admin, whoever the caller is:
	result, err := db.CallUserFunction(ctx, "sudo_call_require_admin", nil, true)
	assert.NoError(t, err)
	assert.EqualValues(t, "OK", result)
}

// The guards must refuse a caller that isn't explicitly flagged as an admin, even if its name is missing.
func TestUserFunctionGuardsFailClosed(t *testing.T) {
	db, ctx := setupTestDBWithFunctions(t, &kUserFunctionConfig)
	defer db.Close(ctx)

	userInfo := map[string]any{"roles": map[string]any{}, "channels": []string{}}
	for _, name := range []string{"require_admin", "alice_only", "wonderland_only", "hero_only"} {
		t.Run(name, func(t *testing.T) {
			invocation, err := db.GetUserFunction(ctx, name, nil, true)
			require.NoError(t, err)
			_, err = invocation.(*jsInvocation).call(ctx, userInfo, nil)
			assertHTTPError(t, err, 403)
		})
	}
}

// Test CRUD operations
func TestUserFunctionsCRUD(t *testing.T) {
	dbCtx, ctx := setupTestDBWithFunctions(t, &kUserFunctionConfig)
	defer dbCtx.Close(ctx)

	ctx = db.GetSingleDatabaseCollection(t, dbCtx.DatabaseContext).AddCollectionContext(ctx)
	body := map[string]any{"key": "value"}

	// Create a doc with random ID:
	result, err := dbCtx.CallUserFunction(ctx, "putDoc", map[string]any{"docID": nil, "doc": body}, true)
	assert.NoError(t, err)
	assert.IsType(t, "", result)
	_, err = dbCtx.CallUserFunction(ctx, "getDoc", map[string]any{"docID": result}, true)
	assert.NoError(t, err)

	docID := "foo"

	// Missing document:
	result, err = dbCtx.CallUserFunction(ctx, "getDoc", map[string]any{"docID": docID}, true)
	assert.NoError(t, err)
	assert.Nil(t, result)

	docParams := map[string]any{
		"docID": docID,
		"doc":   body,
	}

	// Illegal mutation (passing mutationAllowed = false):
	_, err = dbCtx.CallUserFunction(ctx, "putDoc", docParams, false)
	assertHTTPError(t, err, 403)

	// Successful save (as admin):
	result, err = dbCtx.CallUserFunction(ctx, "putDoc", docParams, true)
	assert.NoError(t, err)
	assert.EqualValues[any](t, docID, result) // save() returns docID

	// Existing document:
	result, err = dbCtx.CallUserFunction(ctx, "getDoc", map[string]any{"docID": docID}, true)
	assert.NoError(t, err)
	revID, ok := result.(map[string]any)["_rev"].(string)
	assert.True(t, ok)
	assert.NotEmpty(t, revID)
	assert.True(t, strings.HasPrefix(revID, "1-"))
	body["_id"] = docID
	body["_rev"] = revID
	assert.EqualValues[any](t, body, result)

	// Update document with revID:
	body["key2"] = 2
	_, err = dbCtx.CallUserFunction(ctx, "putDoc", docParams, true)
	assert.NoError(t, err)

	// Save fails with conflict:
	body["key3"] = 3
	body["_rev"] = "9-9999"
	result, err = dbCtx.CallUserFunction(ctx, "putDoc", docParams, true)
	assert.NoError(t, err)
	assert.Nil(t, result)

	// Update document without revID:
	body["key3"] = 4
	delete(body, "_revid")
	result, err = dbCtx.CallUserFunction(ctx, "putDoc", docParams, true)
	assert.NoError(t, err)
	assert.Equal[any](t, docID, result)

	// Get doc again to verify revision:
	result, err = dbCtx.CallUserFunction(ctx, "getDoc", map[string]any{"docID": docID}, true)
	assert.NoError(t, err)
	revID, ok = result.(map[string]any)["_rev"].(string)
	assert.True(t, ok)
	assert.NotEmpty(t, revID)
	assert.True(t, strings.HasPrefix(revID, "3-"))

	// Illegal mutation (a non-mutating function calling putDoc)
	_, err = dbCtx.CallUserFunction(ctx, "illegal_putDoc", docParams, true)
	assertHTTPError(t, err, 403)

	// Legal mutation (a non-mutating function calling putDoc, but via 'admin')
	_, err = dbCtx.CallUserFunction(ctx, "legal_putDoc", docParams, true)
	assert.NoError(t, err)

	// Delete doc:
	_, err = dbCtx.CallUserFunction(ctx, "delDoc", map[string]any{"docID": docID}, true)
	assert.NoError(t, err)
}

// Test that JS syntax errors are detected when the db opens.
func TestUserFunctionSyntaxError(t *testing.T) {
	var kUserFunctionBadConfig = FunctionsConfig{
		Definitions: FunctionsDefs{
			"square": &FunctionConfig{
				Code:  "return args.numero * args.numero;",
				Args:  []string{"numero"},
				Allow: &Allow{Channels: []string{"wonderland"}},
			},
			"syntax_error": &FunctionConfig{
				Code:  "returm )42(",
				Allow: allowAll,
			},
		},
	}

	_, err := CompileFunctions(base.TestCtx(t), kUserFunctionBadConfig)
	assert.Error(t, err)
}

func TestUserFunctionsMaxFunctionCount(t *testing.T) {
	var twoFunctionConfig = FunctionsConfig{
		MaxFunctionCount: new(1),
		Definitions: FunctionsDefs{
			"square": &FunctionConfig{
				Type:  "javascript",
				Code:  "function(context, args) {return args.numero * args.numero;}",
				Args:  []string{"numero"},
				Allow: &Allow{Channels: []string{"wonderland"}},
			},
			"exceptional": &FunctionConfig{
				Type:  "javascript",
				Code:  `function(context, args) {throw "oops";}`,
				Allow: allowAll,
			},
		},
	}
	_, err := CompileFunctions(base.TestCtx(t), twoFunctionConfig)
	assert.ErrorContains(t, err, "too many functions declared (> 1)")
}

func TestUserFunctionsMaxCodeSize(t *testing.T) {
	var functionConfig = FunctionsConfig{
		MaxCodeSize: new(20),
		Definitions: FunctionsDefs{
			"square": &FunctionConfig{
				Type:  "javascript",
				Code:  "function(context, args) {return args.numero * args.numero;}",
				Args:  []string{"numero"},
				Allow: &Allow{Channels: []string{"wonderland"}},
			},
		},
	}
	_, err := CompileFunctions(base.TestCtx(t), functionConfig)
	assert.ErrorContains(t, err, "function code too large (> 20 bytes)")
}

// Low-level test of channel-name parameter expansion for user query/function auth
func TestUserFunctionAllow(t *testing.T) {
	db, ctx := setupTestDBWithFunctions(t, &kUserFunctionConfig)
	defer db.Close(ctx)

	authenticator := auth.NewAuthenticator(db.MetadataStore, db, db.AuthenticatorOptions(ctx))
	user, err := authenticator.NewUser("maurice", "pass", base.SetOf("city-Paris"))
	assert.NoError(t, err)

	params := map[string]any{
		"CITY":  "Paris",
		"BREAD": "Baguette",
		"YEAR":  2020,
		"WINE":  map[string]any{"blanc": "Sauterne", "rouge": "Bordeaux"},
		"WORDS": []string{"ouais", "fromage", "amour", "vachement"},
	}

	ch, err := expandPattern("someChannel", params, user)
	assert.NoError(t, err)
	assert.Equal(t, ch, "someChannel")

	ch, err = expandPattern("sales-${args.CITY}-all", params, user)
	assert.NoError(t, err)
	assert.Equal(t, "sales-Paris-all", ch)

	ch, err = expandPattern("sales${args.CITY}All", params, user)
	assert.NoError(t, err)
	assert.Equal(t, "salesParisAll", ch)

	ch, err = expandPattern("sales${args.CITY}-${args.BREAD}", params, user)
	assert.NoError(t, err)
	assert.Equal(t, "salesParis-Baguette", ch)

	ch, err = expandPattern("sales-upTo-${args.YEAR}", params, user)
	assert.NoError(t, err)
	assert.Equal(t, "sales-upTo-2020", ch)

	ch, err = expandPattern("wines-${args.WINE.blanc}", params, user)
	assert.NoError(t, err)
	assert.Equal(t, "wines-Sauterne", ch)

	ch, err = expandPattern("${args.WORDS[2]}", params, user)
	assert.NoError(t, err)
	assert.Equal(t, "amour", ch)

	ch, err = expandPattern("employee-${context.user.name}", params, user)
	assert.NoError(t, err)
	assert.Equal(t, "employee-maurice", ch)

	// Escaped `\$`:
	ch, err = expandPattern(`expen\$ive`, params, user)
	assert.NoError(t, err)
	assert.Equal(t, "expen$ive", ch)
	ch, err = expandPattern(`\$wow`, params, user)
	assert.NoError(t, err)
	assert.Equal(t, "$wow", ch)
	ch, err = expandPattern(`\${wow}`, params, user)
	assert.NoError(t, err)
	assert.Equal(t, "${wow}", ch)

	// error: missing brace
	_, err = expandPattern("$wow", params, user)
	assert.NotNil(t, err)
	_, err = expandPattern("foobar$", params, user)
	assert.NotNil(t, err)
	_, err = expandPattern("$w{ow}", params, user)
	assert.NotNil(t, err)
	_, err = expandPattern("knows-${args.CITY", params, user)
	assert.NotNil(t, err)
	_, err = expandPattern("knows-${args.CITY-${args.CITY}", params, user)
	assert.NotNil(t, err)

	// error: param value is not a string
	_, err = expandPattern("knows-${args.WORDS}", params, user)
	assert.NotNil(t, err)

	// error: undefined parameter
	_, err = expandPattern("sales-upTo-${}", params, user)
	assert.NotNil(t, err)
	_, err = expandPattern("sales-upTo-${args.FOO}", params, user)
	assert.NotNil(t, err)

	// error: not an arg or user
	_, err = expandPattern("sales-upTo-${FOO}", params, user)
	assert.NotNil(t, err)
	_, err = expandPattern("sales-upTo-${context.user}", params, user)
	assert.NotNil(t, err)
	_, err = expandPattern("sales-upTo-${context.bar.FOO}", params, user)
	assert.NotNil(t, err)

	// error: missing map item
	_, err = expandPattern("wines-${args.WINE.plonk}", params, user)
	assert.NotNil(t, err)
	_, err = expandPattern("wines-${args.WINE.blanc.x}", params, user)
	assert.NotNil(t, err)
}

func TestKeyPath(t *testing.T) {
	args := map[string]any{
		"CITY":  "Paris",
		"BREAD": "Baguette",
		"YEAR":  2020,
		"WINE": map[string]any{"blanc": "Sauterne", "rouge": "Bordeaux",
			"nested": map[string]any{"Z": 321}},
		"WORDS": []any{"ouais", "fromage", "amour", "vachement",
			map[string]any{"X": 123},
			[]any{"arrayInArray"}},
	}

	val, err := evalKeyPath(args, "CITY")
	if assert.NoError(t, err) {
		assert.Equal(t, "Paris", val.Interface())
	}
	val, err = evalKeyPath(args, "YEAR")
	if assert.NoError(t, err) {
		assert.Equal(t, 2020, val.Interface())
	}
	val, err = evalKeyPath(args, "WINE.blanc")
	if assert.NoError(t, err) {
		assert.Equal(t, "Sauterne", val.Interface())
	}
	val, err = evalKeyPath(args, "WINE.nested.Z")
	if assert.NoError(t, err) {
		assert.Equal(t, 321, val.Interface())
	}
	val, err = evalKeyPath(args, "WORDS[1]")
	if assert.NoError(t, err) {
		assert.Equal(t, "fromage", val.Interface())
	}
	val, err = evalKeyPath(args, "WORDS[4].X")
	if assert.NoError(t, err) {
		assert.Equal(t, 123, val.Interface())
	}
	val, err = evalKeyPath(args, "WORDS[5][0]")
	if assert.NoError(t, err) {
		assert.Equal(t, "arrayInArray", val.Interface())
	}
}

//////// UTILITY FUNCTIONS:

// If certain environment variables are set, for example to turn on XATTR support, then update
// the DatabaseContextOptions accordingly
func AddOptionsFromEnvironmentVariables(dbcOptions *db.DatabaseContextOptions) {
	if base.TestsDisableGSI() {
		dbcOptions.UseViews = true
	}
}

func assertHTTPError(t *testing.T, err error, status int) bool {
	t.Helper()
	var httpErr *base.HTTPError
	return assert.Error(t, err) &&
		assert.ErrorAs(t, err, &httpErr) &&
		assert.Equal(t, status, httpErr.Status, "Error is: %#v", err)
}

//////// SETUP FUNCTIONS

func setupTestDBWithFunctions(t *testing.T, fnConfig *FunctionsConfig) (*db.Database, context.Context) {
	cacheOptions := db.DefaultCacheOptions()
	options := db.DatabaseContextOptions{
		CacheOptions: &cacheOptions,
		Scopes:       db.GetScopesOptionsDefaultCollectionOnly(t),
	}
	var err error
	if fnConfig != nil {
		options.UserFunctions, err = CompileFunctions(base.TestCtx(t), *fnConfig)
		assert.NoError(t, err)
	}
	return db.SetupTestDBWithOptions(t, options)
}

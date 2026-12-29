//  Copyright 2022-Present Couchbase, Inc.
//
//  Use of this software is governed by the Business Source License included
//  in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
//  in that file, in accordance with the Business Source License, use of this
//  software will be governed by the Apache License, Version 2.0, included in
//  the file licenses/APL2.txt.

package db

import (
	"testing"

	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/channels"
	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
)

func TestDynamicChannelGrant(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyAccess)

	db, ctx := SetupTestDB(t)
	defer db.Close(ctx)
	dbCollection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)
	syncFn := `
	function(doc) {
		if(doc.type == "setaccess") {
			channel(doc.channel);
			access(doc.owner, doc.channel);
		} else {
			channel(doc.channel)
		}
	}`
	dbCollection.ChannelMapper = channels.NewChannelMapper(ctx, syncFn, db.Options.JavascriptTimeout)

	a := dbCollection.Authenticator(ctx)
	user, err := a.NewUser("user1", "letmein", nil)
	assert.NoError(t, err)
	assert.NoError(t, a.Save(user))
	dbCollection.user = user

	// Create a document in channel chan1
	doc1Body := Body{"channel": "chan1", "greeting": "hello"}
	_, _, err = dbCollection.PutExistingRevWithBody(ctx, "doc1", doc1Body, []string{"1-a"}, false, ExistingVersionWithUpdateToHLV)
	require.NoError(t, err)

	// Verify user cannot access document
	existingBody, err := dbCollection.Get1xBody(ctx, "doc1")
	require.Error(t, err)
	require.Nil(t, existingBody)

	// Write access granting document
	grantingBody := Body{"type": "setaccess", "owner": "user1", "channel": "chan1"}
	_, _, err = dbCollection.PutExistingRevWithBody(ctx, "grant1", grantingBody, []string{"1-a"}, false, ExistingVersionWithUpdateToHLV)
	require.NoError(t, err)

	// Verify reloaded user can access document
	require.NoError(t, dbCollection.ReloadUser(ctx))
	existingBody, err = dbCollection.Get1xBody(ctx, "doc1")
	require.NoError(t, err)
	require.NotNil(t, existingBody)
	assert.Equal(t, "hello", existingBody["greeting"])

	// Create a document in channel chan2
	doc2Body := Body{"channel": "chan2", "greeting": "hello"}
	_, _, err = dbCollection.PutExistingRevWithBody(ctx, "doc2", doc2Body, []string{"1-a"}, false, ExistingVersionWithUpdateToHLV)
	require.NoError(t, err)

	// Write access granting document for chan2 (tests invalidation when channels/inval_seq exists)
	grantingBody = Body{"type": "setaccess", "owner": "user1", "channel": "chan2"}
	_, _, err = dbCollection.PutExistingRevWithBody(ctx, "grant2", grantingBody, []string{"1-a"}, false, ExistingVersionWithUpdateToHLV)
	require.NoError(t, err)

	// Verify user can now access both documents
	require.NoError(t, dbCollection.ReloadUser(ctx))
	existingBody, err = dbCollection.Get1xBody(ctx, "doc1")
	require.NoError(t, err)
	require.NotNil(t, existingBody)
	existingBody, err = dbCollection.Get1xBody(ctx, "doc2")
	require.NoError(t, err)
	require.NotNil(t, existingBody)
}

// TestReloadUserDisabled checks that both ReloadUser methods fail once the user is disabled.
func TestReloadUserDisabled(t *testing.T) {
	db, ctx := SetupTestDB(t)
	defer db.Close(ctx)

	a := db.Authenticator(ctx)
	user, err := a.NewUser("user1", "letmein", nil)
	require.NoError(t, err)
	require.NoError(t, a.Save(user))
	db.SetUser(user)
	dbCollection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)
	require.NoError(t, db.ReloadUser(ctx))
	require.NoError(t, dbCollection.ReloadUser(ctx))

	user.SetDisabled(true)
	require.NoError(t, a.Save(user))
	require.ErrorIs(t, db.ReloadUser(ctx), ErrUserDisabled)
	require.ErrorIs(t, dbCollection.ReloadUser(ctx), ErrUserDisabled)
}

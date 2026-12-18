// Copyright 2026-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

package changecachetest

import (
	"context"
	"testing"
	"time"

	"github.com/couchbase/sync_gateway/channels"
	"github.com/couchbase/sync_gateway/db"
	"github.com/couchbase/sync_gateway/testing/require"
)

// updateChannelsFixture is a user waiter on channels ABC and DEF. No broadcast tick runs on its own, so every count
// the waiter sees comes from the stamp helpers below, in the order each test makes them.
type updateChannelsFixture struct {
	t            *testing.T
	ctx          context.Context
	database     *db.Database
	collectionID uint32
	waiter       *db.ChangeWaiter
	userKey      channels.ID
}

func newUpdateChannelsFixture(t *testing.T) *updateChannelsFixture {
	database, ctx := db.SetupTestDBWithCacheOptions(t, pinnedCacheOptions(noTickInterval))
	t.Cleanup(func() { database.Close(ctx) })
	collectionID := db.GetSingleDatabaseCollection(t, database.DatabaseContext).GetCollectionID()

	user, err := database.Authenticator(ctx).NewUser("bob", "letmein", channels.BaseSetOf(t, "ABC", "DEF"))
	require.NoError(t, err)
	userDb, err := db.GetDatabase(database.DatabaseContext, user)
	require.NoError(t, err)

	f := &updateChannelsFixture{
		t:            t,
		ctx:          ctx,
		database:     database,
		collectionID: collectionID,
		waiter:       userDb.NewUserWaiter(),
		userKey:      channels.NewID(database.MetadataKeys.UserKey(user.Name()), 0),
	}
	f.setChannels("ABC", "DEF")
	return f
}

// setChannels does what the changes feed does at the top of each loop, after a user reload.
func (f *updateChannelsFixture) setChannels(names ...string) {
	f.waiter.UpdateChannels(f.collectionID, channels.AtSequence(channels.BaseSetOf(f.t, names...), 1))
}

// stampChannel stamps a channel through the broadcast tick, as a cached change to it would be.
func (f *updateChannelsFixture) stampChannel(name string) {
	f.database.ChangeCacheForTest(f.t).MergeNotificationsForTest(f.t, channels.NewID(name, f.collectionID))
	f.database.GetMutationListener(f.t).BroadcastTickForTest(f.t, f.ctx)
}

// stampUser stamps the user key straight away, as a user doc update does.
func (f *updateChannelsFixture) stampUser() {
	f.database.GetMutationListener(f.t).NotifyKeyForTest(f.t, f.ctx, f.userKey)
}

// TestUpdateChannelsKeepsWaiterOpen checks that UpdateChannels leaves the waiter's next Wait correct for each way a
// key change can move the waiter's count. Wait reads the counts here only when the test calls it, so each stamp's
// order relative to that read is fixed.
func TestUpdateChannelsKeepsWaiterOpen(t *testing.T) {
	// A revocation stamps the user before the tick stamps a change to the revoked channel, so the count Wait returns
	// comes from the channel that UpdateChannels then removes. The next Wait must park, not report the listener
	// closed, and must still wake for the next change.
	t.Run("removed key held the count", func(t *testing.T) {
		f := newUpdateChannelsFixture(t) // keys [ABC, DEF, user], lastCounter 0

		// The revocation's user doc update notifies the user key straight away.
		f.stampUser() // user = N
		// A change to DEF is stamped by the tick before the feed reads the counts.
		f.stampChannel("DEF") // DEF = N+1
		// Wait reads max(ABC 0, DEF N+1, user N) = N+1.
		require.Equal(t, db.WaiterHasChanges, f.waiter.Wait(f.ctx)) // lastCounter = N+1, held by DEF

		// The feed reloads the user and drops DEF. The remaining keys' count is max(ABC 0, user N) = N, so lastCounter
		// goes back to the user's count.
		f.setChannels("ABC") // keys [ABC, user], lastCounter = N
		// Wait reads N, which equals lastCounter, so it parks.
		result := waitResult(f.ctx, f.waiter)
		requireNotWoken(t, result, "removing the key that held the count must not end or wake the wait")
		f.stampChannel("ABC") // ABC = N+2, above lastCounter N
		requireWoken(t, result, "a change to a remaining channel must still wake the waiter")
	})

	// As above, but a remaining channel is stamped after Wait read the counts and before UpdateChannels. That stamp
	// is higher than the count Wait returned, so UpdateChannels leaves lastCounter alone and the next Wait wakes for it.
	t.Run("remaining key stamped since wait", func(t *testing.T) {
		f := newUpdateChannelsFixture(t)                            // keys [ABC, DEF, user], lastCounter 0
		f.stampUser()                                               // user = N
		f.stampChannel("DEF")                                       // DEF = N+1
		require.Equal(t, db.WaiterHasChanges, f.waiter.Wait(f.ctx)) // lastCounter = N+1

		f.stampChannel("ABC") // ABC = N+2, a change the waiter hasn't woken for yet
		// The remaining keys' count is max(ABC N+2, user N) = N+2, above lastCounter, so lastCounter is not changed.
		f.setChannels("ABC") // keys [ABC, user], lastCounter = N+1
		// Wait reads N+2, above N+1, so it returns WaiterHasChanges at once.
		requireWoken(t, waitResult(f.ctx, f.waiter), "a stamp made since the last wait must wake the next one")
	})

	// A grant adds a channel stamped higher than the count Wait returned. UpdateChannels must not raise lastCounter to
	// it, so the next Wait wakes for it as it would without the key change.
	t.Run("added key stamped ahead", func(t *testing.T) {
		f := newUpdateChannelsFixture(t)
		f.setChannels("ABC")                                        // keys [ABC, user], lastCounter 0
		f.stampUser()                                               // user = N, the grant's user doc update
		require.Equal(t, db.WaiterHasChanges, f.waiter.Wait(f.ctx)) // lastCounter = N

		f.stampChannel("GHI") // GHI = N+1, not watched yet
		// The new keys' count is max(ABC 0, GHI N+1, user N) = N+1, above lastCounter, so lastCounter is not raised.
		f.setChannels("ABC", "GHI") // keys [ABC, GHI, user], lastCounter = N
		// Wait reads N+1, above N, so it returns WaiterHasChanges at once.
		requireWoken(t, waitResult(f.ctx, f.waiter), "a stamp on an added channel must wake the next wait")
	})

	// The removed channel's stamp is below the user's, so the count Wait returned survives the removal.
	t.Run("removed key below the count", func(t *testing.T) {
		f := newUpdateChannelsFixture(t)                            // keys [ABC, DEF, user], lastCounter 0
		f.stampChannel("DEF")                                       // DEF = N
		f.stampUser()                                               // user = N+1
		require.Equal(t, db.WaiterHasChanges, f.waiter.Wait(f.ctx)) // lastCounter = N+1, held by the user

		// The remaining keys' count is max(ABC 0, user N+1) = N+1, equal to lastCounter, so nothing changes.
		f.setChannels("ABC") // keys [ABC, user], lastCounter = N+1
		result := waitResult(f.ctx, f.waiter)
		requireNotWoken(t, result, "nothing has changed since the last wait")
		f.stampChannel("ABC") // ABC = N+2
		requireWoken(t, result, "a change to a remaining channel must wake the waiter")
	})

	// The feed calls UpdateChannels on every loop, mostly with the channels it already has.
	t.Run("unchanged keys", func(t *testing.T) {
		f := newUpdateChannelsFixture(t)                            // keys [ABC, DEF, user], lastCounter 0
		f.stampUser()                                               // user = N
		f.stampChannel("DEF")                                       // DEF = N+1
		require.Equal(t, db.WaiterHasChanges, f.waiter.Wait(f.ctx)) // lastCounter = N+1

		// Same keys, so the count is still N+1 and nothing changes.
		f.setChannels("ABC", "DEF") // lastCounter = N+1
		result := waitResult(f.ctx, f.waiter)
		requireNotWoken(t, result, "nothing has changed since the last wait")
		f.stampChannel("DEF") // DEF = N+2
		requireWoken(t, result, "a change to a watched channel must wake the waiter")
	})

	// Stopping the listener closes a waiter, including one whose count UpdateChannels lowered.
	t.Run("listener stop still closes", func(t *testing.T) {
		f := newUpdateChannelsFixture(t)                            // keys [ABC, DEF, user], lastCounter 0
		f.stampUser()                                               // user = N
		f.stampChannel("DEF")                                       // DEF = N+1
		require.Equal(t, db.WaiterHasChanges, f.waiter.Wait(f.ctx)) // lastCounter = N+1

		f.setChannels("ABC") // keys [ABC, user], lastCounter lowered to N
		result := waitResult(f.ctx, f.waiter)
		// Stop only wakes a Wait that is already parked, so give it time to park first.
		requireNotWoken(t, result, "nothing has changed since the last wait")
		// A stopped listener's Wait returns counts of 0. 0 is not above N and no termination check was raised, so
		// this is the one case that should report WaiterClosed.
		f.database.GetMutationListener(t).Stop(f.ctx)
		requireWaiterResult(t, result, db.WaiterClosed, "a stopped listener must close the waiter")
	})
}

// requireWaiterResult fails unless the Wait started by waitResult returns want within the caching-feed timeout.
func requireWaiterResult(t *testing.T, result <-chan uint32, want uint32, msg string) {
	t.Helper()
	timeout := 10 * time.Second * db.GetCachingFeedDelayFactor(t)
	select {
	case got := <-result:
		require.Equal(t, want, got, msg)
	case <-time.After(timeout):
		require.FailNow(t, "timed out waiting for wait to return", msg)
	}
}

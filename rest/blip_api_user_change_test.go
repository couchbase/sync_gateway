// Copyright 2026-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

package rest

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/channels"
	"github.com/couchbase/sync_gateway/db"
	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
	"github.com/couchbase/sync_gateway/testing/sgtest"
)

// updateUserChannels grants username exactly the given channel set via the admin API.
func updateUserChannels(rt *RestTester, username string, chans []string, roles []string) {
	rt.TB().Helper()
	resp := rt.SendAdminRequest(http.MethodPut, "/{{.db}}/_user/"+username,
		GetUserPayload(rt.TB(), "", RestTesterDefaultUserPassword, "", rt.GetSingleDataStore(), chans, roles))
	RequireStatus(rt.TB(), resp, http.StatusOK)
}

// updateRoleChannels sets the channel set on an existing role via the admin API.
func updateRoleChannels(rt *RestTester, roleName string, chans []string) {
	rt.TB().Helper()
	resp := rt.SendAdminRequest(http.MethodPut, "/{{.db}}/_role/"+roleName,
		GetRolePayload(rt.TB(), "", rt.GetSingleDataStore(), chans))
	RequireStatus(rt.TB(), resp, http.StatusOK)
}

// TestBlipContinuousPullUserChannelGrant covers the headline case: a continuous pull parked in
// ChangeWaiter.Wait with nothing to send, woken only by a channel grant on the user document, must
// back-fill the newly granted channel. If the feed wakes but fails to observe the user count moving,
// checkForUserUpdates skips the reload (it only reloads on a count change for continuous feeds) and
// the granted document is never sent.
func TestBlipContinuousPullUserChannelGrant(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg, base.KeyChanges, base.KeyCache)

	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, &RestTesterConfig{SyncFn: channels.DocChannelsSyncFunction})
		defer rt.Close()

		const (
			username     = "alice"
			grantedChan  = "chan1"
			deferredChan = "chan2"
		)
		rt.CreateUser(username, []string{grantedChan})

		// deferredDoc first, so its sequence is lower than visibleDoc's
		deferredDoc := rt.PutDoc("deferredDoc", `{"channels":["`+deferredChan+`"]}`)
		visibleDoc := rt.PutDoc("visibleDoc", `{"channels":["`+grantedChan+`"]}`)
		rt.WaitForPendingChanges()

		client := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{Username: username})
		defer client.Close()
		btcRunner.StartPull(client.id)

		// Once visibleDoc has arrived the feed is live and caught up, and deferredDoc - written
		// earlier, so ordered first - would already have arrived if it were visible.
		btcRunner.WaitForVersion(client.id, "visibleDoc", visibleDoc)
		_, found := btcRunner.GetVersion(client.id, "deferredDoc", deferredDoc)
		require.False(t, found, "document in an ungranted channel was replicated before the grant")

		// The grant is the only thing that happens from here - no document writes.
		userWaiter := rt.NewUserWaiter(username)
		updateUserChannels(rt, username, []string{grantedChan, deferredChan}, nil)
		db.WaitForUserWaiterChange(t, userWaiter)

		btcRunner.WaitForVersion(client.id, "deferredDoc", deferredDoc)
	})
}

// TestBlipContinuousPullRoleGrant is the same shape, but the grant arrives by adding a role to the
// user rather than a channel. This additionally exercises the RefreshUserKeys path, which rebuilds
// the waiter's principal key set when the user's roles change.
func TestBlipContinuousPullRoleGrant(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg, base.KeyChanges, base.KeyCache)

	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, &RestTesterConfig{SyncFn: channels.DocChannelsSyncFunction})
		defer rt.Close()

		const (
			username    = "alice"
			roleName    = "chan2-role"
			userChan    = "chan1"
			roleChan    = "chan2"
			deferredDoc = "deferredDoc"
			visibleDoc  = "visibleDoc"
		)
		rt.CreateRole(roleName, []string{roleChan})
		rt.CreateUser(username, []string{userChan})

		deferredVersion := rt.PutDoc(deferredDoc, `{"channels":["`+roleChan+`"]}`)
		visibleVersion := rt.PutDoc(visibleDoc, `{"channels":["`+userChan+`"]}`)
		rt.WaitForPendingChanges()

		client := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{Username: username})
		defer client.Close()
		btcRunner.StartPull(client.id)

		btcRunner.WaitForVersion(client.id, visibleDoc, visibleVersion)
		_, found := btcRunner.GetVersion(client.id, deferredDoc, deferredVersion)
		require.False(t, found, "document in the role's channel was replicated before the role grant")

		userWaiter := rt.NewUserWaiter(username)
		updateUserChannels(rt, username, []string{userChan}, []string{roleName})
		db.WaitForUserWaiterChange(t, userWaiter)

		btcRunner.WaitForVersion(client.id, deferredDoc, deferredVersion)
	})
}

// TestBlipContinuousPullRoleChannelGrant changes the ROLE document while the user document stays
// untouched. The waiter only wakes, and only sees its user count move, if the role's principal key is
// tracked alongside the user's - so this is the case that catches a change which tracks the user key
// but forgets the role keys. Nothing in the existing BLIP suite covers it.
func TestBlipContinuousPullRoleChannelGrant(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg, base.KeyChanges, base.KeyCache)

	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, &RestTesterConfig{SyncFn: channels.DocChannelsSyncFunction})
		defer rt.Close()

		const (
			username    = "alice"
			roleName    = "grant-role"
			roleChan    = "chan1"
			deferredCh  = "chan2"
			deferredDoc = "deferredDoc"
			visibleDoc  = "visibleDoc"
		)
		// The user holds the role from the start, so the user document never changes in this test.
		rt.CreateRole(roleName, []string{roleChan})
		rt.CreateUser(username, nil, roleName)

		deferredVersion := rt.PutDoc(deferredDoc, `{"channels":["`+deferredCh+`"]}`)
		visibleVersion := rt.PutDoc(visibleDoc, `{"channels":["`+roleChan+`"]}`)
		rt.WaitForPendingChanges()

		client := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{Username: username})
		defer client.Close()
		btcRunner.StartPull(client.id)

		btcRunner.WaitForVersion(client.id, visibleDoc, visibleVersion)
		_, found := btcRunner.GetVersion(client.id, deferredDoc, deferredVersion)
		require.False(t, found, "document in an ungranted channel was replicated before the role update")

		// Only the role document is written - the user document is untouched.
		userWaiter := rt.NewUserWaiter(username)
		updateRoleChannels(rt, roleName, []string{roleChan, deferredCh})
		db.WaitForUserWaiterChange(t, userWaiter)

		btcRunner.WaitForVersion(client.id, deferredDoc, deferredVersion)
	})
}

// TestBlipContinuousPullRoleChannelSwapPastCachedSequence moves a role from chan1 to chan2 while the update is past
// the cached sequence, the shape of a role edit racing the caching feed. The parked pull wakes on the role update,
// finds both the grant of chan2 and the revocation of chan1 past the cached sequence, and defers both. Nothing the
// user can see is written afterwards, so only the feed's poll of the cached sequence can pick them up once the gap
// fills: the deferred doc must then be backfilled.
func TestBlipContinuousPullRoleChannelSwapPastCachedSequence(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg, base.KeyChanges, base.KeyCache)

	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {
		defer db.SuspendSequenceBatching()()
		rt := NewRestTester(t, &RestTesterConfig{
			SyncFn: channels.DocChannelsSyncFunction,
			DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{
				CacheConfig: &CacheConfig{
					// The gap must stay pending until the test fills it.
					ChannelCacheConfig: &ChannelCacheConfig{MaxWaitPending: new(uint32(60_000))},
				},
			}},
		})
		defer rt.Close()

		const (
			username    = "alice"
			roleName    = "swap-role"
			revokedCh   = "chan1"
			deferredCh  = "chan2"
			deferredDoc = "deferredDoc"
			visibleDoc  = "visibleDoc"
		)
		rt.CreateRole(roleName, []string{revokedCh})
		rt.CreateUser(username, nil, roleName)

		// deferredDoc first, so it sits below the revoked doc and only a backfill can send it.
		deferredVersion := rt.PutDoc(deferredDoc, `{"channels":["`+deferredCh+`"]}`)
		visibleVersion := rt.PutDoc(visibleDoc, `{"channels":["`+revokedCh+`"]}`)
		rt.WaitForPendingChanges()

		// Stamp chan1 and chan2 for the docs above before the pull starts. Left to the listener's own tick, the stamp
		// could land after the gap is filled and wake the feed itself, so it would no longer depend on the poll.
		database := rt.GetDatabase()
		database.ChangeCacheForTest(t).WaitForDispatchForTest(t)
		database.GetMutationListener(t).BroadcastTickForTest(t, rt.Context())

		// The feed counts each time it parks, so a rise shows it has run an iteration and parked again.
		totalCaughtUp := database.DbStats.CBLReplicationPull().NumPullReplTotalCaughtUp
		caughtUpBefore := totalCaughtUp.Value()

		client := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{Username: username})
		defer client.Close()
		btcRunner.StartPull(client.id)
		btcRunner.WaitForVersion(client.id, visibleDoc, visibleVersion)
		base.RequireStatGreaterThan(t, totalCaughtUp, caughtUpBefore)

		// The gap holds the role update past the cached sequence. Its notification wakes the feed, which defers the
		// swap and parks: from then on, nothing it watches changes.
		caughtUpBefore = totalCaughtUp.Value()
		gapSeq, err := db.AllocateTestSequence(rt.Context(), database)
		require.NoError(t, err)
		updateRoleChannels(rt, roleName, []string{deferredCh})
		requirePendingBehindGap(rt, gapSeq, 1)
		base.RequireStatGreaterThan(t, totalCaughtUp, caughtUpBefore)
		// doc not found on client
		_, found := btcRunner.GetVersion(client.id, deferredDoc, deferredVersion)
		require.False(t, found)

		fillGap(rt, gapSeq)
		btcRunner.WaitForVersion(client.id, deferredDoc, deferredVersion)
	})
}

// TestBlipOneShotPullAfterUserChannelGrant covers the one-shot path, which reaches the user count
// through a different route: SimpleMultiChangesFeed baselines it during feed initialisation, and
// checkForUserUpdates force-reloads for non-continuous feeds regardless of the count. The grant is
// notified before the pull starts, so this asserts the feed initialisation sees the current user.
func TestBlipOneShotPullAfterUserChannelGrant(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg, base.KeyChanges, base.KeyCache)

	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, &RestTesterConfig{SyncFn: channels.DocChannelsSyncFunction})
		defer rt.Close()

		const (
			username     = "alice"
			grantedChan  = "chan1"
			deferredChan = "chan2"
		)
		rt.CreateUser(username, []string{grantedChan})

		deferredDoc := rt.PutDoc("deferredDoc", `{"channels":["`+deferredChan+`"]}`)
		visibleDoc := rt.PutDoc("visibleDoc", `{"channels":["`+grantedChan+`"]}`)
		rt.WaitForPendingChanges()

		client := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{Username: username})
		defer client.Close()

		userWaiter := rt.NewUserWaiter(username)
		updateUserChannels(rt, username, []string{grantedChan, deferredChan}, nil)
		db.WaitForUserWaiterChange(t, userWaiter)

		// A one-shot pull only sends what the cache has already seen
		rt.WaitForPendingChanges()

		btcRunner.StartOneshotPull(client.id)
		btcRunner.WaitForVersion(client.id, "visibleDoc", visibleDoc)
		btcRunner.WaitForVersion(client.id, "deferredDoc", deferredDoc)
	})
}

// TestBlipOneShotPullGrantMidConnection is the one-shot counterpart to the continuous test: the
// connection is established and used before the grant, so the second pull's feed initialisation runs
// against a BlipSyncContext whose user must have been refreshed by refreshUser on the inbound
// subChanges message. A stale user here means the second pull silently returns nothing new.
func TestBlipOneShotPullGrantMidConnection(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg, base.KeyChanges, base.KeyCache)

	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, &RestTesterConfig{SyncFn: channels.DocChannelsSyncFunction})
		defer rt.Close()

		const (
			username     = "alice"
			grantedChan  = "chan1"
			deferredChan = "chan2"
		)
		rt.CreateUser(username, []string{grantedChan})

		deferredDoc := rt.PutDoc("deferredDoc", `{"channels":["`+deferredChan+`"]}`)
		visibleDoc := rt.PutDoc("visibleDoc", `{"channels":["`+grantedChan+`"]}`)
		rt.WaitForPendingChanges()

		client := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{Username: username})
		defer client.Close()

		// First pull on the pre-grant user, so the connection is live and its user is cached
		btcRunner.StartOneshotPull(client.id)
		btcRunner.WaitForVersion(client.id, "visibleDoc", visibleDoc)
		_, found := btcRunner.GetVersion(client.id, "deferredDoc", deferredDoc)
		require.False(t, found, "document in an ungranted channel was replicated before the grant")

		userWaiter := rt.NewUserWaiter(username)
		updateUserChannels(rt, username, []string{grantedChan, deferredChan}, nil)
		db.WaitForUserWaiterChange(t, userWaiter)
		rt.WaitForPendingChanges()

		// The subChanges for this pull is an inbound BLIP message, so it runs refreshUser first
		btcRunner.StartOneshotPull(client.id)
		btcRunner.WaitForVersion(client.id, "deferredDoc", deferredDoc)
	})
}

// TestOpenConnectionsUserDisabledOrDeleted checks that connections opened before a user is disabled or deleted stop
// serving that user once the change is picked up.
func TestOpenConnectionsUserDisabledOrDeleted(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg, base.KeyChanges)

	rt := NewRestTester(t, &RestTesterConfig{SyncFn: channels.DocChannelsSyncFunction})
	defer rt.Close()

	type userOperation int
	const (
		disableUser userOperation = iota
		deleteUser
	)
	testCases := []struct {
		name      string
		username  string
		operation userOperation
	}{
		{name: "disabled", username: "alice", operation: disableUser},
		{name: "deleted", username: "bob", operation: deleteUser},
		{name: "guest disabled", username: base.GuestUsername, operation: disableUser},
	}

	const docBody = `{"channels":["chan"]}`
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Run("continuous BLIP pull", func(t *testing.T) {
				btcRunner := NewBlipTesterClientRunner(t)
				btcRunner.Run(func(t *testing.T) {
					expectedDoc := sgtest.SafeDocumentName(t, t.Name()+"_expected")
					unexpectedDoc := sgtest.SafeDocumentName(t, t.Name()+"_unexpected")
					rt.CreateUser(testCase.username, []string{"chan"})
					defer rt.SendAdminRequest(http.MethodDelete, "/{{.db}}/_user/"+testCase.username, "")
					btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{Username: testCase.username})
					defer btc.Close()

					expectedVersion := rt.PutDoc(expectedDoc, docBody)
					btcRunner.StartPull(btc.id)
					btcRunner.WaitForVersion(btc.id, expectedDoc, expectedVersion)

					switch testCase.operation {
					case disableUser:
						rt.DisableUser(testCase.username)
					case deleteUser:
						rt.DeleteUser(testCase.username)
					default:
						require.FailNow(t, "unknown user operation", "%d", testCase.operation)
					}
					unexpectedVersion := rt.PutDoc(unexpectedDoc, docBody)

					btcRunner.WaitForPullDisconnected(btc.id)
					_, found := btcRunner.GetVersion(btc.id, unexpectedDoc, unexpectedVersion)
					require.False(t, found, "document written after the user was %s was replicated", testCase.name)
				})
			})

			t.Run("push-only BLIP", func(t *testing.T) {
				btcRunner := NewBlipTesterClientRunner(t)
				btcRunner.Run(func(t *testing.T) {
					expectedDoc := sgtest.SafeDocumentName(t, t.Name()+"_expected")
					unexpectedDoc := sgtest.SafeDocumentName(t, t.Name()+"_unexpected")
					rt.CreateUser(testCase.username, []string{"chan"})
					defer rt.SendAdminRequest(http.MethodDelete, "/{{.db}}/_user/"+testCase.username, "")
					btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{Username: testCase.username})
					defer btc.Close()

					_, err := btcRunner.PushRev(btc.id, expectedDoc, nil, []byte(docBody))
					require.NoError(t, err)

					userWaiter := rt.NewUserWaiter(testCase.username)
					switch testCase.operation {
					case disableUser:
						rt.DisableUser(testCase.username)
					case deleteUser:
						rt.DeleteUser(testCase.username)
					default:
						require.FailNow(t, "unknown user operation", "%d", testCase.operation)
					}
					db.WaitForUserWaiterChange(t, userWaiter)

					_, err = btcRunner.PushRev(btc.id, unexpectedDoc, nil, []byte(docBody))
					require.Error(t, err)
					btcRunner.WaitForPushDisconnected(btc.id)
					RequireStatus(t, rt.SendAdminRequest(http.MethodGet, "/{{.keyspace}}/"+unexpectedDoc, ""), http.StatusNotFound)
				})
			})

			t.Run("continuous _changes", func(t *testing.T) {
				expectedDoc := sgtest.SafeDocumentName(t, t.Name()+"_expected")
				unexpectedDoc := sgtest.SafeDocumentName(t, t.Name()+"_unexpected")
				rt.CreateUser(testCase.username, []string{"chan"})
				defer rt.SendAdminRequest(http.MethodDelete, "/{{.db}}/_user/"+testCase.username, "")
				rt.PutDoc(expectedDoc, docBody)

				caughtUpStat := rt.GetDatabase().DbStats.CBLReplicationPull().NumPullReplCaughtUp
				caughtUpCount := caughtUpStat.Value()
				feed := rt.StartContinuousChanges("/{{.keyspace}}/_changes?feed=continuous&since=0", testCase.username)
				base.RequireStatGreaterThan(t, caughtUpStat, caughtUpCount)

				switch testCase.operation {
				case disableUser:
					rt.DisableUser(testCase.username)
				case deleteUser:
					rt.DeleteUser(testCase.username)
				default:
					require.FailNow(t, "unknown user operation", "%d", testCase.operation)
				}
				rt.PutDoc(unexpectedDoc, docBody)

				changes := ChangesResults{Results: feed.RequireEnded("continuous _changes feed was not closed after the user was %s", testCase.name)}
				assert.True(t, changes.IsSent(expectedDoc))
				assert.False(t, changes.IsSent(unexpectedDoc))
			})

			t.Run("longpoll _changes", func(t *testing.T) {
				unexpectedDoc := sgtest.SafeDocumentName(t, t.Name()+"_unexpected")
				rt.CreateUser(testCase.username, []string{"chan"})
				defer rt.SendAdminRequest(http.MethodDelete, "/{{.db}}/_user/"+testCase.username, "")
				rt.WaitForPendingChanges()
				since := rt.GetChanges("/{{.keyspace}}/_changes", testCase.username).Last_Seq
				caughtUpStat := rt.GetDatabase().DbStats.CBLReplicationPull().NumPullReplCaughtUp
				caughtUpCount := caughtUpStat.Value()

				var changes ChangesResults
				feedDone := make(chan struct{})
				go func() {
					defer close(feedDone)
					changes = rt.PostChanges("/{{.keyspace}}/_changes", fmt.Sprintf(`{"since":"%s", "feed":"longpoll"}`, since), testCase.username)
				}()
				base.RequireStatGreaterThan(t, caughtUpStat, caughtUpCount)

				switch testCase.operation {
				case disableUser:
					rt.DisableUser(testCase.username)
				case deleteUser:
					rt.DeleteUser(testCase.username)
				default:
					require.FailNow(t, "unknown user operation", "%d", testCase.operation)
				}
				rt.PutDoc(unexpectedDoc, docBody)

				base.RequireChanClosed(t, feedDone, "longpoll _changes feed was not closed after the user was %s", testCase.name)
				assert.False(t, changes.IsSent(unexpectedDoc))
			})
		})
	}
}

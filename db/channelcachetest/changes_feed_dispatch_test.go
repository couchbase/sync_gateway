/*
Copyright 2026-Present Couchbase, Inc.

Use of this software is governed by the Business Source License included in
the file licenses/BSL-Couchbase.txt.  As of the Change Date specified in that
file, in accordance with the Business Source License, use of this software will
be governed by the Apache License, Version 2.0, included in the file
licenses/APL2.txt.
*/

package channelcachetest

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/channels"
	"github.com/couchbase/sync_gateway/db"
	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
)

// TestChangesFeedSendsEverySequenceOnce is a feed-level gap and duplicate detector for concurrent caching. Documents
// in one, two or three of a user's channels are written out of order, with so little room in pending that most gaps
// are skipped and their sequences then arrive late, and eight dispatch workers cache them. A continuous changes feed
// on the user's channels must send every document, and send each once.
//
// The one duplicate tolerated is a document in more than one of the feed's channels: a late sequence's late-log
// entries become visible one channel at a time, so a feed reading between two of them sends it twice.
func TestChangesFeedSendsEverySequenceOnce(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelInfo, base.KeyChanges, base.KeyCache)

	const numDocs = 400
	cacheOptions := fastFeedBroadcast(db.ShortWaitCache())
	cacheOptions.CachePendingSeqMaxNum = 3
	cacheOptions.DispatchWorkers = 8
	database, ctx := db.SetupTestDBWithCacheOptions(t, cacheOptions)
	defer database.Close(ctx)

	authenticator := database.Authenticator(ctx)
	user, err := authenticator.NewUser("alice", "letmein", channels.BaseSetOf(t, "A", "B", "C"))
	require.NoError(t, err)
	require.NoError(t, authenticator.Save(user))
	collectionWithUser, ctx := db.GetSingleDatabaseCollectionWithUser(ctx, t, database)
	collectionWithUser.SetDatabaseCollectionUserForTest(t, user)
	collection := collectionWithUser.DatabaseCollection

	feed := startChangesFeed(ctx, t, collectionWithUser)
	drainUntilWait(t, feed)

	channelSets := [][]string{{"A"}, {"B"}, {"A", "B"}, {"A", "B", "C"}}
	channelsFor := func(seq uint64) []string { return channelSets[seq%uint64(len(channelSets))] }

	// Write in windows of eight, each shuffled, so later sequences keep arriving ahead of earlier ones.
	order := make([]uint64, 0, numDocs)
	for seq := uint64(1); seq <= numDocs; seq++ {
		order = append(order, seq)
	}
	rng := rand.New(rand.NewPCG(1, 2))
	for start := 0; start < numDocs; start += 8 {
		window := order[start:min(start+8, numDocs)]
		rng.Shuffle(len(window), func(i, j int) { window[i], window[j] = window[j], window[i] })
	}
	for _, seq := range order {
		db.WriteDirect(t, collection, channelsFor(seq), seq)
	}

	// Read until every document has been sent, then a little longer to catch a duplicate sent after it.
	sent := map[string]int{}
	readEntry := func(entry *db.ChangeEntry) {
		if entry != nil {
			sent[entry.ID]++
		}
	}
	deadline := time.After(30 * time.Second)
	for len(sent) < numDocs {
		select {
		case entry := <-feed:
			readEntry(entry)
		case <-deadline:
			require.FailNowf(t, "feed didn't send every document", "sent %d of %d", len(sent), numDocs)
		}
	}
	settle := time.After(500 * time.Millisecond)
	for settled := false; !settled; {
		select {
		case entry := <-feed:
			readEntry(entry)
		case <-settle:
			settled = true
		}
	}

	database.ChangeCacheForTest(t).UpdateStatsForTest(t, ctx)
	require.Positive(t, database.DbStats.Cache().NumSkippedSeqs.Value(), "the writes must make sequences arrive late")

	tolerated := 0
	for seq := uint64(1); seq <= numDocs; seq++ {
		docID := fmt.Sprintf("doc-%d", seq)
		count := sent[docID]
		switch {
		case count == 1:
		case count == 0:
			assert.Failf(t, "gap", "%s (sequence %d, channels %v) was never sent", docID, seq, channelsFor(seq))
		case count == 2 && len(channelsFor(seq)) > 1:
			// TODO: CBG-6123 - a late sequence can be sent twice to a feed pulling more than one of its channels.
			tolerated++
		default:
			assert.Failf(t, "duplicate", "%s (sequence %d, channels %v) was sent %d times", docID, seq, channelsFor(seq), count)
		}
	}
	t.Logf("%d of %d documents sent twice to the multi-channel feed (CBG-6123)", tolerated, numDocs)
}

// TestLateSequenceSentOnceToMultiChannelFeed reproduces CBG-6123 deterministically. Caching a late sequence appends it
// to each of its channels' late logs in turn, and a feed reads each channel's late log in turn without waiting for
// the appends to finish. A feed pulling both channels that reads between the two appends sends the sequence from the
// first channel, then from the second on its next read.
//
// The test plays the caching side by appending to each late log itself, at the point the race needs. A fix that
// changes how a late sequence is published to its channels changes those two steps with it.
func TestLateSequenceSentOnceToMultiChannelFeed(t *testing.T) {
	t.Skip("TODO: CBG-6123 - a late sequence becomes visible in its channels' late logs one at a time")

	database, ctx := db.SetupTestDB(t)
	defer database.Close(ctx)
	collection := db.GetSingleDatabaseCollection(t, database.DatabaseContext)
	collectionID := collection.GetCollectionID()
	cacheStats := database.DbStats.Cache()
	channelA := db.NewSingleChannelCacheForTest(t, collection, channels.NewID("A", collectionID), 0, cacheStats)
	channelB := db.NewSingleChannelCacheForTest(t, collection, channels.NewID("B", collectionID), 0, cacheStats)

	// The feed has read both channels' late logs to the end, and registered as a client of each.
	type lateRead struct {
		cache *db.SingleChannelCacheImplForTest
		since uint64
	}
	reads := []*lateRead{
		{cache: channelA, since: channelA.RegisterLateSequenceClient()},
		{cache: channelB, since: channelB.RegisterLateSequenceClient()},
	}
	sent := map[uint64]int{}
	// feedIteration reads every channel's late log since where it got to and sends what it found. Like the changes
	// feed, it sends a sequence found in more than one channel in the same iteration once.
	feedIteration := func() {
		inIteration := map[uint64]bool{}
		for _, read := range reads {
			entries, last, err := read.cache.GetLateSequencesSince(read.since)
			require.NoError(t, err)
			read.since = last
			for _, entry := range entries {
				if !inIteration[entry.Sequence] {
					inIteration[entry.Sequence] = true
					sent[entry.Sequence]++
				}
			}
		}
	}

	late := db.MakeLogEntry(107, "doc107", "1-a", []string{"A", "B"}, collectionID)
	late.Skipped = true
	// Caching 107 has appended it to A's late log and not yet to B's when the feed reads.
	channelA.AddLateSequence(late)
	feedIteration()
	channelB.AddLateSequence(late)
	feedIteration()

	assert.Equal(t, 1, sent[107], "a feed pulling A and B must send late sequence 107 once")
}

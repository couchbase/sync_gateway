//  Copyright 2026-Present Couchbase, Inc.
//
//  Use of this software is governed by the Business Source License included
//  in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
//  in that file, in accordance with the Business Source License, use of this
//  software will be governed by the Apache License, Version 2.0, included in
//  the file licenses/APL2.txt.

package db

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/channels"
	"github.com/couchbase/sync_gateway/db/dispatchtracker"
	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
)

// dispatchTestCache is a started change cache on its own database, for the dispatch tests in this file.
type dispatchTestCache struct {
	ctx          context.Context
	cache        *changeCache
	collectionID uint32
}

// startDispatchTestCache starts a change cache whose next expected sequence is nextSequence. setUp, if not nil, runs
// between Init and Start, where the dispatch limits and options can still be changed.
func startDispatchTestCache(t *testing.T, nextSequence uint64, options *CacheOptions, setUp func(*changeCache)) *dispatchTestCache {
	ctx := base.TestCtx(t)
	bucket := base.GetTestBucket(t)
	dbContext, err := NewDatabaseContext(ctx, "db", bucket, false, DatabaseContextOptions{
		Scopes: GetScopesOptions(t, bucket, 1),
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		dbContext.Close(ctx)
	})

	cache := &changeCache{}
	require.NoError(t, cache.Init(ctx, dbContext, dbContext.channelCache, options, dbContext.MetadataKeys))
	if setUp != nil {
		setUp(cache)
	}
	require.NoError(t, cache.Start(nextSequence-1))
	t.Cleanup(func() {
		cache.Stop(ctx)
	})
	return &dispatchTestCache{ctx: ctx, cache: cache, collectionID: GetSingleDatabaseCollection(t, dbContext).GetCollectionID()}
}

// docEntry returns a document entry at seq in channel A.
func (tc *dispatchTestCache) docEntry(seq uint64) *LogEntry {
	return MakeLogEntry(seq, fmt.Sprintf("doc%d", seq), "1-a", []string{"A"}, tc.collectionID)
}

// setMaxPending sets how many sequences may wait in pending before the oldest gap is skipped. The cache reads its
// options under its lock, from the background task as well as from processEntry.
func (tc *dispatchTestCache) setMaxPending(maxNum int) {
	tc.cache.lock.Lock()
	defer tc.cache.lock.Unlock()
	tc.cache.options.CachePendingSeqMaxNum = maxNum
}

// skipFirst skips sequence 1 by delivering 2 with no room in pending, then waits for 2 to be cached and restores room
// in pending, so later gaps wait rather than skip.
func (tc *dispatchTestCache) skipFirst(t *testing.T) {
	tc.setMaxPending(0)
	tc.cache.processEntry(tc.ctx, tc.docEntry(2))
	tc.cache.WaitForDispatchForTest(t)
	require.True(t, tc.cache.WasSkipped(1))
	tc.setMaxPending(1000)
}

// channelCache returns the cache for channel name, creating it if it doesn't exist. Entries are inserted only into
// caches that exist when they are cached, so a test creates the caches it reads before delivering anything.
func (tc *dispatchTestCache) channelCache(t *testing.T, name string) SingleChannelCache {
	single, err := tc.cache.channelCache.getSingleChannelCache(tc.ctx, channels.NewID(name, tc.collectionID))
	require.NoError(t, err)
	return single
}

// channelCacheHolds reports whether the channel cache for name holds seq.
func (tc *dispatchTestCache) channelCacheHolds(t *testing.T, name string, seq uint64) bool {
	_, entries := tc.channelCache(t, name).GetCachedChanges(ChangesOptions{})
	return slices.ContainsFunc(entries, func(e *LogEntry) bool { return e.Sequence == seq })
}

// TestDispatchReleasedAdvancesSequences covers which sequence a lock hold's dispatch moves the high cache sequence and
// publish cursor to when the released entries have no channels to insert into. Getting the high sequence wrong
// stalls changes feeds; getting the cursor wrong gives a channel cache created afterwards a looser validFrom than the
// released sequences justify. It stays in package db to reach the unused-sequence and principal entry points.
func TestDispatchReleasedAdvancesSequences(t *testing.T) {
	// requireSequences checks the high cache sequence, the publish cursor, and the validFrom of a channel cache
	// created after the release.
	requireSequences := func(t *testing.T, tc *dispatchTestCache, wantHigh uint64) {
		tc.cache.WaitForDispatchForTest(t)
		assert.Equal(t, wantHigh, tc.cache.channelCache.GetHighCacheSequence(), "high cache sequence")
		impl, ok := tc.cache.channelCache.(*channelCacheImpl)
		require.True(t, ok)
		assert.Equal(t, wantHigh, impl.publishCursor.Load(), "publish cursor")

		single, err := tc.cache.channelCache.getSingleChannelCache(tc.ctx, channels.NewID("A", tc.collectionID))
		require.NoError(t, err)
		singleImpl, ok := single.(*singleChannelCacheImpl)
		require.True(t, ok)
		validFrom, _ := singleImpl.GetCachedChanges(ChangesOptions{})
		assert.Equal(t, wantHigh+1, validFrom, "validFrom of a cache created after the release")
	}

	t.Run("unused range advances to its end sequence", func(t *testing.T) {
		tc := startDispatchTestCache(t, 5, nil, nil)
		tc.cache.releaseUnusedSequenceRange(tc.ctx, 5, 9, channels.NewFeedTimestampFromNow())
		requireSequences(t, tc, 9)
	})

	t.Run("unused sequence advances to itself", func(t *testing.T) {
		tc := startDispatchTestCache(t, 5, nil, nil)
		tc.cache.releaseUnusedSequence(tc.ctx, 5, channels.NewFeedTimestampFromNow())
		requireSequences(t, tc, 5)
	})

	t.Run("principal advances to itself", func(t *testing.T) {
		tc := startDispatchTestCache(t, 7, nil, nil)
		tc.cache.processEntry(tc.ctx, &LogEntry{
			Sequence:     7,
			DocID:        "_user/alice",
			IsPrincipal:  true,
			TimeReceived: channels.NewFeedTimestampFromNow(),
		})
		requireSequences(t, tc, 7)
	})

	// A range that fills the gap in front of a pending document releases both in one hold. Both sequences have to
	// reach the highest entry released, not stop at the end of the range that triggered the release.
	t.Run("release through pending advances to the highest entry", func(t *testing.T) {
		tc := startDispatchTestCache(t, 5, nil, nil)
		tc.cache.processEntry(tc.ctx, MakeLogEntry(8, "doc8", "1-a", []string{"B"}, tc.collectionID))
		require.Equal(t, uint64(4), tc.cache.channelCache.GetHighCacheSequence(), "doc 8 must wait in pending for 5-7")

		tc.cache.releaseUnusedSequenceRange(tc.ctx, 5, 7, channels.NewFeedTimestampFromNow())
		requireSequences(t, tc, 8)
	})
}

// recordingChannelCache records the dispatch calls the change cache makes, in order, and passes each to the real cache.
// The calls come from dispatch workers, so the record is guarded by a mutex.
type recordingChannelCache struct {
	ChannelCache
	lock  sync.Mutex
	calls []string
}

func (r *recordingChannelCache) record(call string) {
	r.lock.Lock()
	defer r.lock.Unlock()
	r.calls = append(r.calls, call)
}

func (r *recordingChannelCache) recorded() []string {
	r.lock.Lock()
	defer r.lock.Unlock()
	return slices.Clone(r.calls)
}

func (r *recordingChannelCache) advancePublishCursor(seq uint64) {
	r.record(fmt.Sprintf("cursor %d", seq))
	r.ChannelCache.advancePublishCursor(seq)
}

func (r *recordingChannelCache) dispatchEntry(ctx context.Context, change *LogEntry, changed []channels.ID) []channels.ID {
	r.record(fmt.Sprintf("dispatch %d", change.Sequence))
	return r.ChannelCache.dispatchEntry(ctx, change, changed)
}

func (r *recordingChannelCache) updateHighCacheSequence(seq uint64) {
	r.record(fmt.Sprintf("watermark %d", seq))
	r.ChannelCache.updateHighCacheSequence(seq)
}

// TestDispatchRaisesPublishCursorPerRun covers the order of the dispatch calls in a hold that releases several runs:
// each run raises the cursor to its own releasedThrough before its entries are looked up, and the watermark after. One
// worker caches the runs, so the calls are in ticket order.
func TestDispatchRaisesPublishCursorPerRun(t *testing.T) {
	recorder := &recordingChannelCache{}
	tc := startDispatchTestCache(t, 1, nil, func(c *changeCache) {
		c.SetDispatchLimitsForTest(t, 1, 16)
		c.options.DispatchWorkers = 1
		recorder.ChannelCache = c.channelCache
		c.channelCache = recorder
	})
	tc.cache.processEntry(tc.ctx, tc.docEntry(2))
	tc.cache.processEntry(tc.ctx, tc.docEntry(3))
	require.Empty(t, recorder.recorded(), "2 and 3 must wait in pending for 1")

	tc.cache.processEntry(tc.ctx, tc.docEntry(1))
	tc.cache.WaitForDispatchForTest(t)
	assert.Equal(t, []string{
		"cursor 1", "dispatch 1", "watermark 1",
		"cursor 2", "dispatch 2", "watermark 2",
		"cursor 3", "dispatch 3", "watermark 3",
	}, recorder.recorded())
}

// TestDispatchReleasesWholeCascade covers cutting a hold's release into runs. A hold releases everything it can, even
// a cascade larger than the tracker, so nothing that has arrived waits in pending for the time-out. A hold that needs
// more runs than the tracker holds waits for workers to retire runs, and returns once it has cut them all.
func TestDispatchReleasesWholeCascade(t *testing.T) {
	// requireState checks, after a hold, the next expected sequence, the number of entries left in pending, and the
	// number of runs dispatched so far. Every run retires within its hold, so the watermark has to have reached
	// everything released.
	requireState := func(t *testing.T, tc *dispatchTestCache, wantNext uint64, wantPending int, wantRuns uint64, msg string) {
		t.Helper()
		c := tc.cache
		c.WaitForDispatchForTest(t)
		c.lock.RLock()
		defer c.lock.RUnlock()
		assert.Equal(t, wantNext, c.nextSequence, "next sequence: %s", msg)
		assert.Len(t, c.pendingLogs, wantPending, "pending: %s", msg)
		assert.Equal(t, wantRuns+1, c.nextTicket, "next ticket: %s", msg)
		assert.Equal(t, c.nextTicket, c.tracker.Head(), "every run must have retired: %s", msg)
		assert.Equal(t, wantNext-1, c.channelCache.GetHighCacheSequence(), "watermark: %s", msg)
		assert.Empty(t, c._released, "released entries left uncut: %s", msg)
		assert.Zero(t, c._releasedHead, "released head: %s", msg)
	}
	limits := func(runSize int, capacity uint64) func(*changeCache) {
		return func(c *changeCache) {
			c.SetDispatchLimitsForTest(t, runSize, capacity)
		}
	}

	t.Run("a release is cut into runs of at most the run size", func(t *testing.T) {
		tc := startDispatchTestCache(t, 1, nil, limits(3, 16))
		for seq := uint64(2); seq <= 7; seq++ {
			tc.cache.processEntry(tc.ctx, tc.docEntry(seq))
		}
		requireState(t, tc, 1, 6, 0, "2-7 wait for 1")

		tc.cache.processEntry(tc.ctx, tc.docEntry(1))
		requireState(t, tc, 8, 0, 3, "1-7 are released as runs of 3, 3 and 1")
	})

	t.Run("a cascade larger than the tracker is released in one hold", func(t *testing.T) {
		// The tracker holds two runs of two, four entries, and the cascade is ten.
		tc := startDispatchTestCache(t, 1, nil, limits(2, 2))
		for seq := uint64(2); seq <= 10; seq++ {
			tc.cache.processEntry(tc.ctx, tc.docEntry(seq))
		}
		requireState(t, tc, 1, 9, 0, "2-10 wait for 1")

		tc.cache.processEntry(tc.ctx, tc.docEntry(1))
		requireState(t, tc, 11, 0, 5, "1-10 are released as five runs of two")
	})

	t.Run("the background release empties everything releasable in one pass", func(t *testing.T) {
		tc := startDispatchTestCache(t, 1, nil, func(c *changeCache) {
			c.SetDispatchLimitsForTest(t, 1, 2)
			// Init has already started the background task on the default interval, so it won't run during the
			// test. With no max wait, the call below releases, and skips whatever is missing.
			c.options.CachePendingSeqMaxWait = 0
		})
		for _, seq := range []uint64{2, 3, 5, 6} {
			tc.cache.processEntry(tc.ctx, tc.docEntry(seq))
		}
		// 1 and 4 never arrive. One background hold skips each gap in turn and releases everything behind them.
		require.NoError(t, tc.cache.InsertPendingEntries(tc.ctx))
		requireState(t, tc, 7, 0, 4, "the background hold skips 1 and 4 and releases 2, 3, 5 and 6")
		assert.Equal(t, uint64(0), tc.cache.GetMaxStableCachedForTest(t, tc.ctx), "1 is skipped, so nothing is stable")
	})
}

// TestCutRuns covers cutting released entries into runs: each run's entries, ticket and releasedThrough. Every entry
// must be in exactly one run, in release order. Rows with appended entries stop part way, as a hold waiting for
// tracker room does, and release more before cutting resumes.
func TestCutRuns(t *testing.T) {
	const firstTicket = 7

	// wantRun is a run's expected entries, by sequence, and releasedThrough.
	type wantRun struct {
		seqs            []uint64
		releasedThrough uint64
	}
	// late is an entry released on the late path: below nextSequence when released, so it may follow higher
	// sequences.
	late := func(seq uint64) *LogEntry { return &LogEntry{Sequence: seq, Skipped: true} }
	for _, test := range []struct {
		name         string
		runSize      int
		released     []*LogEntry
		nextSequence uint64 // derived from released when 0: one past its highest sequence
		// cutsBeforeAppend runs are cut first, then appended is released behind what is left and nextSequence
		// becomes nextSequenceAfter, and cutting resumes until the queue is empty.
		cutsBeforeAppend  int
		appended          []*LogEntry
		nextSequenceAfter uint64
		want              []wantRun
	}{
		{
			name:    "nothing released cuts no runs",
			runSize: 3,
		},
		{
			name:     "fewer than a run",
			runSize:  3,
			released: docEntries(10, 11),
			want:     []wantRun{{seqs: []uint64{10, 11}, releasedThrough: 11}},
		},
		{
			name:     "exactly one run",
			runSize:  3,
			released: docEntries(10, 12),
			want:     []wantRun{{seqs: []uint64{10, 11, 12}, releasedThrough: 12}},
		},
		{
			name:     "one past a run",
			runSize:  3,
			released: docEntries(10, 13),
			want: []wantRun{
				{seqs: []uint64{10, 11, 12}, releasedThrough: 12},
				{seqs: []uint64{13}, releasedThrough: 13},
			},
		},
		{
			name:     "exactly two runs",
			runSize:  3,
			released: docEntries(10, 15),
			want: []wantRun{
				{seqs: []uint64{10, 11, 12}, releasedThrough: 12},
				{seqs: []uint64{13, 14, 15}, releasedThrough: 15},
			},
		},
		{
			name:     "two runs and a partial run",
			runSize:  3,
			released: docEntries(10, 16),
			want: []wantRun{
				{seqs: []uint64{10, 11, 12}, releasedThrough: 12},
				{seqs: []uint64{13, 14, 15}, releasedThrough: 15},
				{seqs: []uint64{16}, releasedThrough: 16},
			},
		},
		{
			name:     "a run size of one",
			runSize:  1,
			released: docEntries(10, 12),
			want: []wantRun{
				{seqs: []uint64{10}, releasedThrough: 10},
				{seqs: []uint64{11}, releasedThrough: 11},
				{seqs: []uint64{12}, releasedThrough: 12},
			},
		},
		{
			name:     "an inner run ending in an unused range moves the watermark to the range's end",
			runSize:  2,
			released: []*LogEntry{{Sequence: 10}, {Sequence: 11, EndSequence: 14}, {Sequence: 15}},
			want: []wantRun{
				{seqs: []uint64{10, 11}, releasedThrough: 14},
				{seqs: []uint64{15}, releasedThrough: 15},
			},
		},
		{
			name:     "an unused range released from skipped ends an inner run at a run size of one",
			runSize:  1,
			released: []*LogEntry{{Sequence: 3, EndSequence: 6, UnusedSequence: true}, {Sequence: 20}, {Sequence: 21}},
			want: []wantRun{
				{seqs: []uint64{3}, releasedThrough: 6},
				{seqs: []uint64{20}, releasedThrough: 20},
				{seqs: []uint64{21}, releasedThrough: 21},
			},
		},
		{
			name:     "a late sequence ends an inner run at a run size of one",
			runSize:  1,
			released: []*LogEntry{{Sequence: 3, Skipped: true}, {Sequence: 20}, {Sequence: 21}},
			want: []wantRun{
				{seqs: []uint64{3}, releasedThrough: 3},
				{seqs: []uint64{20}, releasedThrough: 20},
				{seqs: []uint64{21}, releasedThrough: 21},
			},
		},
		// Late sequences and unused ranges behind higher sequences, as when a hold releases more while an earlier
		// hold's entries wait to be cut. An inner run's releasedThrough is the highest sequence anywhere in it.
		{
			name:     "a late sequence at the front of an inner run",
			runSize:  2,
			released: []*LogEntry{late(95), {Sequence: 107}, {Sequence: 108}},
			want: []wantRun{
				{seqs: []uint64{95, 107}, releasedThrough: 107},
				{seqs: []uint64{108}, releasedThrough: 108},
			},
		},
		{
			name:     "a late sequence in the middle of an inner run",
			runSize:  3,
			released: []*LogEntry{{Sequence: 106}, late(95), {Sequence: 107}, {Sequence: 108}},
			want: []wantRun{
				{seqs: []uint64{106, 95, 107}, releasedThrough: 107},
				{seqs: []uint64{108}, releasedThrough: 108},
			},
		},
		{
			name:     "a late sequence at the end of an inner run",
			runSize:  2,
			released: []*LogEntry{{Sequence: 107}, late(95), {Sequence: 108}},
			want: []wantRun{
				{seqs: []uint64{107, 95}, releasedThrough: 107},
				{seqs: []uint64{108}, releasedThrough: 108},
			},
		},
		{
			name:     "two late sequences ending an inner run",
			runSize:  3,
			released: []*LogEntry{{Sequence: 107}, late(95), late(96), {Sequence: 108}},
			want: []wantRun{
				{seqs: []uint64{107, 95, 96}, releasedThrough: 107},
				{seqs: []uint64{108}, releasedThrough: 108},
			},
		},
		{
			// The run's releasedThrough is below the run before it. The tracker keeps the highest releasedThrough
			// among the runs it retires, so the watermark doesn't move back.
			name:     "an inner run holding only a late sequence",
			runSize:  1,
			released: []*LogEntry{{Sequence: 107}, late(95), {Sequence: 108}},
			want: []wantRun{
				{seqs: []uint64{107}, releasedThrough: 107},
				{seqs: []uint64{95}, releasedThrough: 95},
				{seqs: []uint64{108}, releasedThrough: 108},
			},
		},
		{
			name:         "a late sequence as the final run, with skipped sequences after the release",
			runSize:      1,
			released:     []*LogEntry{{Sequence: 107}, late(95)},
			nextSequence: 110,
			want: []wantRun{
				{seqs: []uint64{107}, releasedThrough: 107},
				{seqs: []uint64{95}, releasedThrough: 109},
			},
		},
		{
			name:     "a late sequence behind entries waiting from an earlier hold",
			runSize:  2,
			released: []*LogEntry{{Sequence: 105}, {Sequence: 106}, {Sequence: 107}, late(95), {Sequence: 108}},
			want: []wantRun{
				{seqs: []uint64{105, 106}, releasedThrough: 106},
				{seqs: []uint64{107, 95}, releasedThrough: 107},
				{seqs: []uint64{108}, releasedThrough: 108},
			},
		},
		{
			name:     "an unused range released from skipped at the end of an inner run, behind higher sequences",
			runSize:  2,
			released: []*LogEntry{{Sequence: 107}, {Sequence: 101, EndSequence: 104, UnusedSequence: true}, {Sequence: 108}},
			want: []wantRun{
				{seqs: []uint64{107, 101}, releasedThrough: 107},
				{seqs: []uint64{108}, releasedThrough: 108},
			},
		},
		{
			name:              "a run that leaves entries uncut takes its highest sequence, and the run that empties the queue the later nextSequence",
			runSize:           2,
			released:          docEntries(10, 12),
			cutsBeforeAppend:  1,
			appended:          docEntries(13, 14),
			nextSequenceAfter: 20,
			want: []wantRun{
				{seqs: []uint64{10, 11}, releasedThrough: 11},
				{seqs: []uint64{12, 13}, releasedThrough: 13},
				{seqs: []uint64{14}, releasedThrough: 19},
			},
		},
		{
			name:              "a run that empties the queue takes nextSequence at its cut, before more is released",
			runSize:           2,
			released:          docEntries(10, 11),
			nextSequence:      15,
			cutsBeforeAppend:  1,
			appended:          docEntries(15, 15),
			nextSequenceAfter: 16,
			want: []wantRun{
				{seqs: []uint64{10, 11}, releasedThrough: 14},
				{seqs: []uint64{15}, releasedThrough: 15},
			},
		},
		{
			name:              "a late sequence released behind an entry left uncut",
			runSize:           2,
			released:          docEntries(105, 107),
			cutsBeforeAppend:  1,
			appended:          []*LogEntry{late(95)},
			nextSequenceAfter: 108,
			want: []wantRun{
				{seqs: []uint64{105, 106}, releasedThrough: 106},
				{seqs: []uint64{107, 95}, releasedThrough: 107},
			},
		},
		{
			name:              "a late sequence and a higher one released behind an entry left uncut",
			runSize:           2,
			released:          docEntries(105, 107),
			cutsBeforeAppend:  1,
			appended:          []*LogEntry{late(95), {Sequence: 108}},
			nextSequenceAfter: 109,
			want: []wantRun{
				{seqs: []uint64{105, 106}, releasedThrough: 106},
				{seqs: []uint64{107, 95}, releasedThrough: 107},
				{seqs: []uint64{108}, releasedThrough: 108},
			},
		},
		{
			name:         "the final run covers sequences skipped after the release",
			runSize:      2,
			released:     docEntries(10, 12),
			nextSequence: 20,
			want: []wantRun{
				{seqs: []uint64{10, 11}, releasedThrough: 11},
				{seqs: []uint64{12}, releasedThrough: 19},
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			nextSequence := uint64(10)
			if len(test.released) > 0 {
				last := test.released[len(test.released)-1]
				nextSequence = max(last.Sequence, last.EndSequence) + 1
			}
			for _, entry := range test.released {
				nextSequence = max(nextSequence, entry.Sequence+1)
			}
			if test.nextSequence != 0 {
				nextSequence = test.nextSequence
			}
			// _cutRun reads the tracker only to time the head run, so any tracker will do.
			tracker, err := dispatchtracker.NewForTest(1024)
			require.NoError(t, err)
			c := &changeCache{
				runSize:      test.runSize,
				tracker:      tracker,
				nextTicket:   firstTicket,
				nextSequence: nextSequence,
				_released:    test.released,
			}
			var runs []dispatchRun
			for len(runs) < test.cutsBeforeAppend {
				runs = append(runs, c._cutRun())
			}
			if test.appended != nil {
				c._released = append(c._released, test.appended...)
				c.nextSequence = test.nextSequenceAfter
				nextSequence = test.nextSequenceAfter
			}
			for c._releasedHead < len(c._released) {
				runs = append(runs, c._cutRun())
			}

			require.Len(t, runs, len(test.want), "number of runs")
			for i, run := range runs {
				seqs := make([]uint64, 0, len(*run.entries))
				for _, entry := range *run.entries {
					seqs = append(seqs, entry.Sequence)
				}
				assert.Equal(t, test.want[i].seqs, seqs, "run %d entries", i)
				assert.Equal(t, test.want[i].releasedThrough, run.releasedThrough, "run %d releasedThrough", i)
				assert.Equal(t, uint64(firstTicket+i), run.ticket, "run %d ticket", i)

				// Whatever the expected values say: a run covers its own entries, and nothing at or past
				// nextSequence, which hasn't been released.
				for _, entry := range *run.entries {
					assert.GreaterOrEqual(t, run.releasedThrough, max(entry.Sequence, entry.EndSequence), "run %d releasedThrough covers its entries", i)
				}
				assert.Less(t, run.releasedThrough, nextSequence, "run %d releasedThrough is below nextSequence", i)
			}
			assert.Equal(t, uint64(firstTicket+len(runs)), c.nextTicket, "one ticket per run")
		})
	}
}

// TestLateSequenceRemovedByItsRun covers a late arrival leaving skippedSeqs from the run that holds it. A later run
// could finish first, once runs are cached concurrently, and let the stable sequence pass it before it is cached.
func TestLateSequenceRemovedByItsRun(t *testing.T) {
	// 1 and 2 are skipped, then a cascade larger than the tracker is released, then 1 and 2 arrive late, each in its
	// own hold.
	lateSeqs := []uint64{1, 2}
	for _, test := range []struct {
		name     string
		runSize  int
		capacity uint64
	}{
		{name: "a run size of one", runSize: 1, capacity: 2},
		{name: "runs of two", runSize: 2, capacity: 2},
		{name: "runs of three", runSize: 3, capacity: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			// removedBy is the ticket of the run that removed each sequence from skippedSeqs. The hook runs on the one
			// worker, and the test reads the map only after WaitForDispatchForTest.
			removedBy := map[uint64]uint64{}
			tc := startDispatchTestCache(t, 1, nil, func(c *changeCache) {
				c.SetDispatchLimitsForTest(t, test.runSize, test.capacity)
				c.options.DispatchWorkers = 1
				c.SetRemoveSkippedHookForTest(t, func(ticket, seq uint64) {
					_, dup := removedBy[seq]
					assert.False(t, dup, "%d left skippedSeqs twice", seq)
					removedBy[seq] = ticket
				})
			})
			c := tc.cache
			// The cache reads its options under its lock, from the background task as well as these calls.
			setMaxPending := func(maxNum int) {
				c.lock.Lock()
				defer c.lock.Unlock()
				c.options.CachePendingSeqMaxNum = maxNum
			}

			// With no room in pending, 3 skips 1 and 2 at once.
			setMaxPending(0)
			c.processEntry(tc.ctx, tc.docEntry(3))
			require.True(t, c.WasSkipped(1) && c.WasSkipped(2))

			// 4 waits for 5 onwards behind it, then arrives and releases a cascade larger than the tracker.
			setMaxPending(1000)
			lastSeq := uint64(4 + 2*test.runSize*int(test.capacity))
			for seq := uint64(5); seq <= lastSeq; seq++ {
				c.processEntry(tc.ctx, tc.docEntry(seq))
			}
			c.processEntry(tc.ctx, tc.docEntry(4))
			numPending, _ := c.DispatchStateForTest(t)
			require.Zero(t, numPending, "the cascade is released in one hold")

			for _, seq := range lateSeqs {
				_, firstTicket := c.DispatchStateForTest(t)
				c.processEntry(tc.ctx, tc.docEntry(seq))
				_, nextTicket := c.DispatchStateForTest(t)
				c.WaitForDispatchForTest(t)

				assert.Equal(t, uint64(1), nextTicket-firstTicket, "runs dispatched by %d's hold", seq)
				assert.Equal(t, firstTicket, removedBy[seq], "%d must leave skippedSeqs from its hold's run", seq)
				assert.False(t, c.WasSkipped(seq))
			}
		})
	}
}

// docEntries returns entries for from through to.
func docEntries(from, to uint64) []*LogEntry {
	entries := make([]*LogEntry, 0, to-from+1)
	for seq := from; seq <= to; seq++ {
		entries = append(entries, &LogEntry{Sequence: seq})
	}
	return entries
}

// TestGetMaxStableCachedFollowsWatermark covers the stable sequence reported to feeds: it must never pass the
// watermark, since an entry above the watermark may not be cached yet, nor the oldest skipped sequence, which may
// still arrive.
func TestGetMaxStableCachedFollowsWatermark(t *testing.T) {
	tc := startDispatchTestCache(t, 1, nil, nil)
	c := tc.cache
	// Ordering has moved past 1-10, but nothing has been cached, so the watermark is still at 0. Only the dispatch
	// split can leave the two apart; here the test sets them directly.
	c.orderAndDispatch(tc.ctx, func() { c.nextSequence = 11 })
	assert.Equal(t, uint64(0), c._getMaxStableCached(tc.ctx), "the watermark bounds the stable sequence")

	c.channelCache.updateHighCacheSequence(8)
	assert.Equal(t, uint64(8), c._getMaxStableCached(tc.ctx), "the stable sequence follows the watermark")

	c.PushSkipped(tc.ctx, 5, 5)
	assert.Equal(t, uint64(4), c._getMaxStableCached(tc.ctx), "a skipped sequence below the watermark bounds the stable sequence")

	require.NoError(t, c.RemoveSkipped(5))
	assert.Equal(t, uint64(8), c._getMaxStableCached(tc.ctx))
}

// TestChangeCacheTrackerCapacity covers the size of the completion tracker. The database config always sets it, but
// options built without the config leave it zero, and the cache must then size it from max pending as the config does.
func TestChangeCacheTrackerCapacity(t *testing.T) {
	sizedFor100K, err := dispatchtracker.CapacityFor(100_000)
	require.NoError(t, err)
	require.Greater(t, sizedFor100K, uint64(dispatchtracker.MinCapacity), "the case below must size above the minimum")

	for _, test := range []struct {
		name            string
		maxRunsInFlight uint64
		maxNumPending   int
		want            uint64
		wantErr         bool
	}{
		{name: "configured", maxRunsInFlight: 2048, maxNumPending: 10, want: 2048},
		{name: "unset, sized from max pending", maxNumPending: 100_000, want: sizedFor100K},
		{name: "unset, no max pending", want: dispatchtracker.MinCapacity},
		{name: "invalid", maxRunsInFlight: 1000, maxNumPending: 10, wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := base.TestCtx(t)
			bucket := base.GetTestBucket(t)
			dbContext, err := NewDatabaseContext(ctx, "db", bucket, false, DatabaseContextOptions{
				Scopes: GetScopesOptions(t, bucket, 1),
			})
			require.NoError(t, err)
			defer dbContext.Close(ctx)

			options := DefaultCacheOptions()
			options.MaxRunsInFlight = test.maxRunsInFlight
			options.CachePendingSeqMaxNum = test.maxNumPending
			cache := &changeCache{}
			err = cache.Init(ctx, dbContext, dbContext.channelCache, &options, dbContext.MetadataKeys)
			if test.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.NoError(t, cache.Start(0))
			defer cache.Stop(ctx)
			assert.Equal(t, test.want, cache.tracker.Capacity())
			assert.Equal(t, dispatchtracker.RunSize, cache.runSize)
		})
	}
}

// TestPutNotifyBuffer covers the rules for returning a run's notify buffer to the pool: a pooled buffer must not keep
// channel names alive, and one grown past maxPooledNotifyBufferIDs is dropped rather than pinned in the pool.
func TestPutNotifyBuffer(t *testing.T) {
	t.Run("cleared before it is pooled", func(t *testing.T) {
		buf := make([]channels.ID, 2, 8)
		buf[0], buf[1] = channels.NewID("A", 1), channels.NewID("B", 1)
		putNotifyBuffer(&buf)
		assert.Empty(t, buf)
		assert.Equal(t, []channels.ID{{}, {}}, buf[:2], "the IDs must be zeroed, not only truncated")
	})

	t.Run("dropped when oversized", func(t *testing.T) {
		buf := make([]channels.ID, 1, maxPooledNotifyBufferIDs+1)
		buf[0] = channels.NewID("A", 1)
		putNotifyBuffer(&buf)
		// The buffer is left as it was, so the pool never got it: a pooled buffer is always cleared first.
		assert.Equal(t, []channels.ID{channels.NewID("A", 1)}, buf)
	})
}

// TestFlaggedSkippedEntryOrdering covers a copy flagged Skipped after its sequence was released, which DocChanged can
// cause by flagging without the lock. Ordering must drop it, or a feed reads it twice from a late log.
func TestFlaggedSkippedEntryOrdering(t *testing.T) {
	// Sequence 1 is skipped and 2 released in order before each row runs.
	const skippedSeq, inOrderSeq = uint64(1), uint64(2)
	flagged := func(entry *LogEntry) *LogEntry {
		entry.Skipped = true
		return entry
	}
	for _, test := range []struct {
		name        string
		lateArrival bool                                  // whether skippedSeq arrives late, unflagged, before the copy
		copyOf      func(tc *dispatchTestCache) *LogEntry // the entry ordered after the setup
		wantRuns    uint64                                // runs dispatched by the copy's hold
	}{
		{
			name:        "flagged copy after the late arrival is a duplicate",
			lateArrival: true,
			copyOf:      func(tc *dispatchTestCache) *LogEntry { return flagged(tc.docEntry(skippedSeq)) },
			wantRuns:    0,
		},
		{
			name:        "flagged unused copy after the late arrival is a duplicate",
			lateArrival: true,
			copyOf: func(tc *dispatchTestCache) *LogEntry {
				return &LogEntry{Sequence: skippedSeq, UnusedSequence: true, Skipped: true, CollectionID: tc.collectionID}
			},
			wantRuns: 0,
		},
		{
			name:        "unflagged copy after the late arrival is a duplicate",
			lateArrival: true,
			copyOf:      func(tc *dispatchTestCache) *LogEntry { return tc.docEntry(skippedSeq) },
			wantRuns:    0,
		},
		{
			name:     "flagged copy of a sequence released in order is a duplicate",
			copyOf:   func(tc *dispatchTestCache) *LogEntry { return flagged(tc.docEntry(inOrderSeq)) },
			wantRuns: 0,
		},
		{
			name:     "flagged late arrival is released once",
			copyOf:   func(tc *dispatchTestCache) *LogEntry { return flagged(tc.docEntry(skippedSeq)) },
			wantRuns: 1,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			removals := map[uint64]int{}
			tc := startDispatchTestCache(t, 1, nil, func(c *changeCache) {
				c.SetRemoveSkippedHookForTest(t, func(_, seq uint64) {
					removals[seq]++
				})
			})
			c := tc.cache

			// The channel cache must exist before the late arrival, or nothing is appended to its late log.
			single, err := c.channelCache.getSingleChannelCache(tc.ctx, channels.NewID("A", tc.collectionID))
			require.NoError(t, err)
			// Register as a feed does, so the late log keeps everything appended after this point for us to read,
			// rather than purging entries nobody is listening to.
			lateFeedSince := single.RegisterLateSequenceClient()
			numInLateFeed := func(seq uint64) int {
				entries, _, err := single.GetLateSequencesSince(lateFeedSince)
				require.NoError(t, err)
				n := 0
				for _, entry := range entries {
					if entry.Sequence == seq {
						n++
					}
				}
				return n
			}

			// With no room in pending, 2 skips 1 at once. The cache reads its options under its lock.
			func() {
				c.lock.Lock()
				defer c.lock.Unlock()
				c.options.CachePendingSeqMaxNum = 0
			}()
			c.processEntry(tc.ctx, tc.docEntry(inOrderSeq))
			c.WaitForDispatchForTest(t)
			require.True(t, c.WasSkipped(skippedSeq))

			wantRemovals, wantInLateFeed := 0, 0
			if test.lateArrival {
				c.processEntry(tc.ctx, tc.docEntry(skippedSeq))
				c.WaitForDispatchForTest(t)
				require.False(t, c.WasSkipped(skippedSeq))
				wantRemovals, wantInLateFeed = 1, 1
			}

			copyEntry := test.copyOf(tc)
			_, firstTicket := c.DispatchStateForTest(t)
			c.processEntry(tc.ctx, copyEntry)
			_, nextTicket := c.DispatchStateForTest(t)
			c.WaitForDispatchForTest(t)

			assert.Equal(t, test.wantRuns, nextTicket-firstTicket, "runs dispatched by the copy's hold")
			if test.wantRuns > 0 {
				wantRemovals, wantInLateFeed = 1, 1
			}
			assert.Equal(t, wantRemovals, removals[skippedSeq], "times %d left skippedSeqs", skippedSeq)
			assert.Equal(t, wantInLateFeed, numInLateFeed(skippedSeq), "times a late feed on channel A reads %d", skippedSeq)
			assert.Zero(t, numInLateFeed(inOrderSeq), "%d was never late", inOrderSeq)
			assert.Zero(t, removals[inOrderSeq], "%d was never skipped", inOrderSeq)
			assert.Equal(t, wantRemovals == 0, c.WasSkipped(skippedSeq), "%d is skipped until it arrives", skippedSeq)
		})
	}
}

// heldDispatchCache starts a cache with one dispatch worker, runs of one entry and a tracker of two, whose worker
// waits on hold before caching the first run. 2-4 wait in pending behind 1, so delivering 1 releases four runs, two
// more than the tracker holds.
func heldDispatchCache(t *testing.T, hold <-chan struct{}) *dispatchTestCache {
	tc := startDispatchTestCache(t, 1, nil, func(c *changeCache) {
		c.SetDispatchLimitsForTest(t, 1, 2)
		c.options.DispatchWorkers = 1
		c.SetDispatchRunHookForTest(t, func(ticket uint64) {
			if ticket == 1 {
				<-hold
			}
		})
	})
	for seq := uint64(2); seq <= 4; seq++ {
		tc.cache.processEntry(tc.ctx, tc.docEntry(seq))
	}
	return tc
}

// requireClosed waits for ch to close, failing with msg if it doesn't.
func requireClosed(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		require.FailNow(t, msg)
	}
}

// requireAdmissionWaits waits until n waits for tracker room have started and the hold that started the last one is in
// admitCond.Wait. admitWaiters alone isn't enough, as it is raised before the wait is counted and logged; but a hold
// keeps c.lock until it is in Wait, so a count read under the lock is complete, logging included.
func requireAdmissionWaits(t *testing.T, c *changeCache, n int64, msg string) {
	t.Helper()
	require.EventuallyWithT(t, func(collectT *assert.CollectT) {
		c.lock.RLock()
		defer c.lock.RUnlock()
		assert.Equal(collectT, n, c.db.DbStats.Cache().DispatchAdmissionWaits.Value())
	}, 10*time.Second, time.Millisecond, msg)
}

// TestDispatchWaitsForTrackerRoom covers the capacity wait. A hold whose release needs more runs than the tracker has
// room for waits, with the lock released, until a worker retires a run, and returns only once it has cut every run.
// A lost wake-up would leave the hold waiting with room free, which the test would see as a hang.
func TestDispatchWaitsForTrackerRoom(t *testing.T) {
	hold := make(chan struct{})
	tc := heldDispatchCache(t, hold)
	c := tc.cache

	holdDone := make(chan struct{})
	go func() {
		defer close(holdDone)
		c.processEntry(tc.ctx, tc.docEntry(1))
	}()
	// The hold cuts the first two runs, filling the tracker while the worker is held on the first, then waits.
	require.EventuallyWithT(t, func(collectT *assert.CollectT) { assert.Equal(collectT, 1, c.admitWaiters.Load()) },
		10*time.Second, time.Millisecond, "the hold must wait for tracker room")
	select {
	case <-holdDone:
		require.FailNow(t, "the hold returned with runs left to cut")
	default:
	}
	// The wait released the lock, so other callers can take it.
	numPending, nextTicket := c.DispatchStateForTest(t)
	assert.Zero(t, numPending, "the hold released all of 1-4")
	assert.Equal(t, uint64(3), nextTicket, "two runs cut before the wait")

	close(hold)
	requireClosed(t, holdDone, "the hold must be woken once runs retire, and cut the rest")
	c.WaitForDispatchForTest(t)
	assert.Zero(t, c.admitWaiters.Load())
	_, nextTicket = c.DispatchStateForTest(t)
	assert.Equal(t, uint64(5), nextTicket, "one run for each of 1-4")
	assert.Equal(t, uint64(4), c.channelCache.GetHighCacheSequence(), "watermark")
}

// TestDispatchStopWhileWaiting covers stopping the cache with a hold waiting for tracker room and a worker mid-run.
// The waiting hold must return without cutting what is left, which the stopping database doesn't need, and Stop must
// wait for the worker to finish its run and exit rather than leave it running.
func TestDispatchStopWhileWaiting(t *testing.T) {
	hold := make(chan struct{})
	tc := heldDispatchCache(t, hold)
	c := tc.cache

	holdDone := make(chan struct{})
	go func() {
		defer close(holdDone)
		c.processEntry(tc.ctx, tc.docEntry(1))
	}()
	require.EventuallyWithT(t, func(collectT *assert.CollectT) { assert.Equal(collectT, 1, c.admitWaiters.Load()) },
		10*time.Second, time.Millisecond, "the hold must wait for tracker room")

	stopDone := make(chan struct{})
	go func() {
		defer close(stopDone)
		c.Stop(tc.ctx)
	}()
	requireClosed(t, holdDone, "a stop must wake the waiting hold")
	func() {
		c.lock.RLock()
		defer c.lock.RUnlock()
		assert.Empty(t, c._released, "the waiting hold drops what it had left to cut")
		assert.Zero(t, c._releasedHead)
		assert.Equal(t, uint64(3), c.nextTicket, "no run cut after the stop")
	}()
	select {
	case <-stopDone:
		require.FailNow(t, "Stop returned with a worker still mid-run")
	default:
	}

	close(hold)
	requireClosed(t, stopDone, "Stop must return once the worker finishes its run")
}

// TestDispatchStats covers the dispatch stats with the head run held and a hold waiting for tracker room, and after
// it is released. The gauges must show the held-up work and return to zero once it is cached, and a wait must count
// once however often the hold is woken while there is still no room.
func TestDispatchStats(t *testing.T) {
	hold := make(chan struct{})
	tc := heldDispatchCache(t, hold)
	c := tc.cache
	stats := c.db.DbStats.Cache()
	readStats := func() {
		c.updateStats(tc.ctx)
	}

	readStats()
	assert.Zero(t, stats.DispatchRunsInFlight.Value(), "runs in flight before any release")
	assert.Zero(t, stats.DispatchHeadAge.Value(), "head age with nothing in flight")
	assert.Zero(t, stats.DispatchAdmissionWaits.Value(), "admission waits before any release")

	holdDone := make(chan struct{})
	go func() {
		defer close(holdDone)
		c.processEntry(tc.ctx, tc.docEntry(1))
	}()
	requireAdmissionWaits(t, c, 1, "the hold must wait for room")
	require.EventuallyWithT(t, func(collectT *assert.CollectT) { assert.Equal(collectT, 1, stats.DispatchWorkersBusy.Value()) },
		10*time.Second, time.Millisecond, "the worker must be held on the first run")

	readStats()
	assert.Equal(t, int64(2), stats.DispatchRunsInFlight.Value(), "runs in flight fill the tracker")
	assert.Equal(t, int64(1), stats.DispatchQueueDepth.Value(), "the second run waits for the held worker")
	assert.Equal(t, int64(4), stats.DispatchWatermarkLag.Value(), "1-4 released, none cached")
	// Polled rather than read once: a coarse clock can give the same reading at the cut and at the first read.
	var firstAge int64
	require.EventuallyWithT(t, func(collectT *assert.CollectT) {
		readStats()
		firstAge = stats.DispatchHeadAge.Value()
		assert.Positive(collectT, firstAge)
	}, 10*time.Second, time.Millisecond, "the held head run must have an age")
	require.EventuallyWithT(t, func(collectT *assert.CollectT) {
		readStats()
		assert.Greater(collectT, stats.DispatchHeadAge.Value(), firstAge)
	}, 10*time.Second, time.Millisecond, "the head age must grow while the head run is held")
	assert.Equal(t, int64(1), stats.DispatchAdmissionWaits.Value(), "one hold waiting")
	assert.Zero(t, stats.DispatchAdmissionWaitTime.Value(), "a wait's time is recorded when it ends")

	// Wake the hold while there is still no room: it goes back to waiting, which is still the same wait.
	for range 10 {
		c.wakeAdmitWaiters()
	}
	assert.Never(t, func() bool { return stats.DispatchAdmissionWaits.Value() != 1 }, 100*time.Millisecond, time.Millisecond,
		"a hold woken without room must not count another wait")

	close(hold)
	requireClosed(t, holdDone, "the hold must finish once runs retire")
	c.WaitForDispatchForTest(t)

	readStats()
	assert.Zero(t, stats.DispatchRunsInFlight.Value(), "runs in flight once cached")
	assert.Zero(t, stats.DispatchQueueDepth.Value(), "queue depth once cached")
	assert.Zero(t, stats.DispatchWatermarkLag.Value(), "watermark lag once cached")
	assert.Zero(t, stats.DispatchHeadAge.Value(), "head age once cached")
	assert.Zero(t, stats.DispatchWorkersBusy.Value(), "busy workers once cached")
	assert.GreaterOrEqual(t, stats.DispatchAdmissionWaits.Value(), int64(1), "the hold can wait again for the last run")
	assert.Positive(t, stats.DispatchAdmissionWaitTime.Value(), "time spent waiting")
}

// TestDispatchHeadAgeAfterIdle covers when a run becomes the head: a run cut while the tracker is empty is the head
// from its cut, not from the last time a retire moved the head. Otherwise the first run after an idle spell would
// report the whole spell as its age. Rather than wait out a spell, the cache's clock starts an hour back with the
// head marked just after that start, which is how a cache whose last retire was an hour ago looks. The bound is half
// that hour, far from both the correct age and the wrong one, so a coarse clock can't make it flaky.
func TestDispatchHeadAgeAfterIdle(t *testing.T) {
	const idle = time.Hour
	hold := make(chan struct{})
	tc := startDispatchTestCache(t, 1, nil, func(c *changeCache) {
		c.SetInitTimeForTest(t, time.Now().Add(-idle))
		c.headSince.Store(1) // nanoseconds since initTime: the head last moved just after the start, an hour ago
		c.SetDispatchRunHookForTest(t, func(uint64) {
			<-hold
		})
	})
	// Release the held worker before Stop waits for it, should the test fail first.
	releaseRun := sync.OnceFunc(func() { close(hold) })
	t.Cleanup(releaseRun)
	c := tc.cache
	stats := c.db.DbStats.Cache()

	c.processEntry(tc.ctx, tc.docEntry(1))
	require.EventuallyWithT(t, func(collectT *assert.CollectT) { assert.Equal(collectT, 1, stats.DispatchWorkersBusy.Value()) },
		10*time.Second, time.Millisecond, "the worker must be held on the run")
	c.updateStats(tc.ctx)
	assert.Less(t, stats.DispatchHeadAge.Value(), (idle / 2).Nanoseconds(),
		"a run cut into an empty tracker is the head from its cut, not from the last retire an hour ago")

	releaseRun()
	c.WaitForDispatchForTest(t)
}

// TestDispatchBackpressureLogs covers logging a spell of waiting for tracker room: once when it starts, not again for
// a second hold waiting in the same spell, and once when it ends after the quiet period.
func TestDispatchBackpressureLogs(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelInfo, base.KeyCache)
	hold := make(chan struct{})
	tc := heldDispatchCache(t, hold)
	c := tc.cache
	func() {
		c.lock.Lock()
		defer c.lock.Unlock()
		c.backpressure.quietPeriod = time.Millisecond
	}()
	const startMsg = "Change cache waiting for room to cache sequences"
	const endMsg = "Change cache no longer waiting for room to cache sequences"

	holdDone := make(chan struct{})
	base.AssertLogContains(t, startMsg, func() {
		go func() {
			defer close(holdDone)
			c.processEntry(tc.ctx, tc.docEntry(1))
		}()
		requireAdmissionWaits(t, c, 1, "the first hold must wait for tracker room")
	})

	// Sequence 5 is released behind 3 and 4, which the first hold hasn't cut, so its hold waits too.
	secondDone := make(chan struct{})
	base.AssertLogNotContains(t, startMsg, func() {
		go func() {
			defer close(secondDone)
			c.processEntry(tc.ctx, tc.docEntry(5))
		}()
		requireAdmissionWaits(t, c, 2, "the second hold must wait for tracker room")
	})

	// The spell ends at the first hold after the quiet period that doesn't wait. That can be the background task
	// releasing pending sequences, at any point after the waits end, so the capture starts before they do.
	base.AssertLogContains(t, endMsg, func() {
		close(hold)
		requireClosed(t, holdDone, "the first hold must finish once runs retire")
		requireClosed(t, secondDone, "the second hold must finish once runs retire")
		c.WaitForDispatchForTest(t)
		time.Sleep(10 * time.Millisecond)
		c.processEntry(tc.ctx, tc.docEntry(6))
	})
	c.lock.RLock()
	defer c.lock.RUnlock()
	assert.True(t, c.backpressure.since.IsZero(), "the spell is over")
	assert.Zero(t, c.backpressure.waits, "the next spell counts from zero")
}

// TestLateSequenceCachedBeforeLeavingSkipped covers the order a run handles a late sequence in: it must be in its
// channel caches before it leaves the skipped list. The stable sequence stops at the oldest skipped sequence, so a
// late sequence that left the list first would let feeds read past it before it was cached, and miss it.
func TestLateSequenceCachedBeforeLeavingSkipped(t *testing.T) {
	// The hook runs on a dispatch worker; the test reads the map only after WaitForDispatchForTest. channelA is set
	// before anything is delivered.
	cachedAtRemoval := map[uint64]bool{}
	var channelA SingleChannelCache
	tc := startDispatchTestCache(t, 1, nil, func(c *changeCache) {
		c.SetRemoveSkippedHookForTest(t, func(_, seq uint64) {
			_, entries := channelA.GetCachedChanges(ChangesOptions{})
			cachedAtRemoval[seq] = slices.ContainsFunc(entries, func(e *LogEntry) bool { return e.Sequence == seq })
		})
	})
	channelA = tc.channelCache(t, "A")
	tc.skipFirst(t)

	tc.cache.processEntry(tc.ctx, tc.docEntry(1))
	tc.cache.WaitForDispatchForTest(t)

	cached, removed := cachedAtRemoval[1]
	require.True(t, removed, "1 must leave the skipped list once it arrives")
	assert.True(t, cached, "1 must be in channel A's cache before it leaves the skipped list")
}

// TestLateSequenceBehindBacklog covers a late sequence released behind entries still waiting for tracker room. Its
// run is cut only once those are, so it must stay in the skipped list until then, and leave it from its own run: an
// earlier run removing it would let the stable sequence pass it before it is cached.
func TestLateSequenceBehindBacklog(t *testing.T) {
	var blockTicket atomic.Uint64
	hold := make(chan struct{})
	// The hooks run on the one worker; the test reads the map only after WaitForDispatchForTest.
	removedBy := map[uint64]uint64{}
	tc := startDispatchTestCache(t, 1, nil, func(c *changeCache) {
		c.SetDispatchLimitsForTest(t, 1, 2)
		c.options.DispatchWorkers = 1
		c.SetDispatchRunHookForTest(t, func(ticket uint64) {
			if ticket == blockTicket.Load() {
				<-hold
			}
		})
		c.SetRemoveSkippedHookForTest(t, func(ticket, seq uint64) {
			removedBy[seq] = ticket
		})
	})
	c := tc.cache
	tc.channelCache(t, "A")
	tc.skipFirst(t)

	// 4-6 wait in pending behind 3. Delivering 3 releases 3-6 as four runs: the first two fill the tracker, with the
	// worker held on the first, and 5 and 6 are left waiting for room.
	for seq := uint64(4); seq <= 6; seq++ {
		c.processEntry(tc.ctx, tc.docEntry(seq))
	}
	_, firstTicket := c.DispatchStateForTest(t)
	blockTicket.Store(firstTicket)
	cascadeDone := make(chan struct{})
	go func() {
		defer close(cascadeDone)
		c.processEntry(tc.ctx, tc.docEntry(3))
	}()
	requireAdmissionWaits(t, c, 1, "the cascade's hold must wait for tracker room")

	// 1 arrives late and is released behind 5 and 6, so its hold waits too.
	lateDone := make(chan struct{})
	go func() {
		defer close(lateDone)
		c.processEntry(tc.ctx, tc.docEntry(1))
	}()
	requireAdmissionWaits(t, c, 2, "the late sequence's hold must wait for tracker room")
	assert.True(t, c.WasSkipped(1), "1 stays skipped while its run waits to be cut")

	close(hold)
	requireClosed(t, cascadeDone, "the cascade's hold must finish once runs retire")
	requireClosed(t, lateDone, "the late sequence's hold must finish once runs retire")
	c.WaitForDispatchForTest(t)

	// 3-6 took the four tickets from firstTicket, and 1 the one after.
	assert.Equal(t, firstTicket+4, removedBy[1], "1 must leave the skipped list from its own run")
	assert.False(t, c.WasSkipped(1))
	assert.False(t, c.lateInFlight.contains(1), "1 leaves the in-flight set once its run has cached it")
	assert.True(t, tc.channelCacheHolds(t, "A", 1), "1 is cached")
	assert.Equal(t, uint64(6), c.channelCache.GetHighCacheSequence(), "watermark")
}

// TestDuplicateOfInFlightLateSequenceIgnored covers a duplicate of a late sequence released but not yet cached. It is
// still in the skipped list, so only the in-flight set stops the duplicate being released, cached and sent twice.
func TestDuplicateOfInFlightLateSequenceIgnored(t *testing.T) {
	var blockTicket atomic.Uint64
	hold := make(chan struct{})
	var removals atomic.Int32
	tc := startDispatchTestCache(t, 1, nil, func(c *changeCache) {
		c.options.DispatchWorkers = 1
		c.SetDispatchRunHookForTest(t, func(ticket uint64) {
			if ticket == blockTicket.Load() {
				<-hold
			}
		})
		c.SetRemoveSkippedHookForTest(t, func(_, seq uint64) {
			if seq == 1 {
				removals.Add(1)
			}
		})
	})
	c := tc.cache
	tc.skipFirst(t)

	// 1 arrives late, and its run is held before caching it.
	_, lateTicket := c.DispatchStateForTest(t)
	blockTicket.Store(lateTicket)
	c.processEntry(tc.ctx, tc.docEntry(1))
	_, afterLate := c.DispatchStateForTest(t)
	require.Equal(t, lateTicket+1, afterLate, "1 is released in one run")
	require.True(t, c.WasSkipped(1), "1 stays skipped until its run has cached it")

	c.processEntry(tc.ctx, tc.docEntry(1))
	_, afterDuplicate := c.DispatchStateForTest(t)
	assert.Equal(t, afterLate, afterDuplicate, "the duplicate must not be released")

	close(hold)
	c.WaitForDispatchForTest(t)
	assert.Equal(t, int32(1), removals.Load(), "1 leaves the skipped list once")
	assert.False(t, c.WasSkipped(1))
	// A sequence left in the in-flight set would stay there for the life of the cache.
	assert.False(t, c.lateInFlight.contains(1), "1 leaves the in-flight set once its run has cached it")
}

// TestDuplicatesOfLateSequencesRaceWorkers delivers every late sequence from several writers at once, while workers
// cache the runs that hold them, so duplicates arrive throughout each late sequence's release, removal from
// skippedSeqs and removal from lateInFlight. With runs of 1, each released entry takes one ticket, so a late sequence
// released twice shows as an extra ticket.
func TestDuplicatesOfLateSequencesRaceWorkers(t *testing.T) {
	const (
		late    = 500
		writers = 4
		rounds  = 40
	)
	tc := startDispatchTestCache(t, 1, nil, func(c *changeCache) {
		c.SetDispatchLimitsForTest(t, 1, 64)
		c.options.DispatchWorkers = 8
	})
	tc.setMaxPending(0)
	for round := range rounds {
		first := uint64(round)*(late+1) + 1
		_, ticketsBefore := tc.cache.DispatchStateForTest(t)
		tc.cache.processEntry(tc.ctx, tc.docEntry(first+late)) // skips first..first+late-1
		tc.cache.WaitForDispatchForTest(t)
		var wg sync.WaitGroup
		for range writers {
			wg.Go(func() {
				for _, i := range rand.Perm(late) {
					tc.cache.processEntry(tc.ctx, tc.docEntry(first+uint64(i)))
				}
			})
		}
		wg.Wait()
		tc.cache.WaitForDispatchForTest(t)
		_, ticketsAfter := tc.cache.DispatchStateForTest(t)
		require.Equal(t, uint64(late+1), ticketsAfter-ticketsBefore, "round %d: each sequence must be released once", round)
	}
}

// TestDispatchBackpressureManyWriters covers the capacity wait under many concurrent holds, with runs of one, a
// tracker of two and two workers. Writers deliver interleaved sequences, so nearly every hold waits for room. A lost
// wake-up shows as a hang, and every sequence must be cached, none skipped, once the writers finish.
func TestDispatchBackpressureManyWriters(t *testing.T) {
	const numWriters, perWriter = 8, 250
	const lastSeq = numWriters * perWriter
	hold := make(chan struct{})
	options := DefaultCacheOptions()
	// Writers held by backpressure leave sequences waiting in pending; a long wait keeps the pending timeout, rather
	// than backpressure, from skipping them on a slow machine.
	options.CachePendingSeqMaxWait = time.Minute
	tc := startDispatchTestCache(t, 1, &options, func(c *changeCache) {
		c.SetDispatchLimitsForTest(t, 1, 2)
		c.options.DispatchWorkers = 2
		// Hold the first run until writers are waiting, so the test always exercises the wait.
		c.SetDispatchRunHookForTest(t, func(ticket uint64) {
			if ticket == 1 {
				<-hold
			}
		})
	})
	c := tc.cache
	stats := c.db.DbStats.Cache()
	channelA := tc.channelCache(t, "A")

	var writers sync.WaitGroup
	for w := range numWriters {
		writers.Go(func() {
			for seq := uint64(w + 1); seq <= lastSeq; seq += numWriters {
				c.processEntry(tc.ctx, tc.docEntry(seq))
			}
		})
	}
	require.EventuallyWithT(t, func(collectT *assert.CollectT) {
		assert.Positive(collectT, stats.DispatchAdmissionWaits.Value())
	}, 10*time.Second, time.Millisecond, "writers must wait for tracker room")
	close(hold)
	writersDone := make(chan struct{})
	go func() {
		writers.Wait()
		close(writersDone)
	}()
	requireClosed(t, writersDone, "every writer must finish once runs retire")
	c.WaitForDispatchForTest(t)

	assert.Equal(t, uint64(lastSeq), c.channelCache.GetHighCacheSequence(), "watermark")
	numPending, _ := c.DispatchStateForTest(t)
	assert.Zero(t, numPending, "nothing left in pending")
	assert.Zero(t, c.skippedSeqs.getOldest(), "nothing skipped")
	// The first wait started before the head run was released, so it lasted at least until then.
	assert.Positive(t, stats.DispatchAdmissionWaitTime.Value(), "time spent waiting for room")
	_, entries := channelA.GetCachedChanges(ChangesOptions{})
	require.NotEmpty(t, entries)
	for i, e := range entries {
		assert.Equal(t, uint64(lastSeq-len(entries)+i+1), e.Sequence, "channel A holds the newest sequences, in order")
	}
}

// TestDispatchWorkersCacheConcurrently covers the worker count, which results alone can't show. Each run is held
// until the default number of runs are being cached at once, which fewer workers would never reach.
func TestDispatchWorkersCacheConcurrently(t *testing.T) {
	const workers = DefaultDispatchWorkers
	release := make(chan struct{})
	var inRun atomic.Int32
	tc := startDispatchTestCache(t, 1, nil, func(c *changeCache) {
		c.SetDispatchLimitsForTest(t, 1, 16)
		c.SetDispatchRunHookForTest(t, func(uint64) {
			inRun.Add(1)
			<-release
		})
	})
	// Release the held workers before Stop waits for them, should the test fail first.
	releaseRuns := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseRuns)
	c := tc.cache

	// Each sequence arrives in order, so each is released and cut as a run of its own.
	for seq := uint64(1); seq <= workers; seq++ {
		c.processEntry(tc.ctx, tc.docEntry(seq))
	}
	require.EventuallyWithT(t, func(collectT *assert.CollectT) { assert.Equal(collectT, workers, inRun.Load()) },
		10*time.Second, time.Millisecond, "every worker must be caching a run at once")
	releaseRuns()
	c.WaitForDispatchForTest(t)
	assert.Equal(t, uint64(workers), c.channelCache.GetHighCacheSequence(), "watermark")
}

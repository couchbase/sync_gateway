/*
Copyright 2026-Present Couchbase, Inc.

Use of this software is governed by the Business Source License included in
the file licenses/BSL-Couchbase.txt.  As of the Change Date specified in that
file, in accordance with the Business Source License, use of this software will
be governed by the Apache License, Version 2.0, included in the file
licenses/APL2.txt.
*/

package db

import (
	"context"
	"sync"

	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/channels"
)

// maxPooledNotifyBufferIDs caps the capacity of a notify buffer returned to the pool. A run touching many channels
// grows its buffer, and pooling that buffer would pin its memory for as long as the pool keeps it, so it is dropped
// instead.
const maxPooledNotifyBufferIDs = 4096

// notifyBufferPool holds the buffers runs collect their changed channels in. A buffer goes from a run to the
// completion tracker, which keeps it until the watermark passes the run, and comes back to the pool once its channels
// have been merged into the notify accumulator.
var notifyBufferPool = sync.Pool{
	New: func() any {
		buf := make([]channels.ID, 0, 64)
		return &buf
	},
}

// getNotifyBuffer returns an empty buffer from the pool.
func getNotifyBuffer() *[]channels.ID {
	return notifyBufferPool.Get().(*[]channels.ID)
}

// putNotifyBuffer returns buf to the pool, or drops it if it has grown past maxPooledNotifyBufferIDs. The IDs are
// cleared before truncating, so the pooled buffer doesn't keep channel names alive.
func putNotifyBuffer(buf *[]channels.ID) {
	if buf == nil || cap(*buf) > maxPooledNotifyBufferIDs {
		return
	}
	clear(*buf)
	*buf = (*buf)[:0]
	notifyBufferPool.Put(buf)
}

// dispatchRun is up to runSize entries released by one lock hold, with everything needed to cache them and retire
// them in release order.
type dispatchRun struct {
	ticket          uint64      // Position in release order, from 1. Runs retire in ticket order whatever order they finish in.
	releasedThrough uint64      // The watermark may move here once this run and every earlier run are cached.
	entries         []*LogEntry // The released entries, in release order.
}

// _dispatchReleased cuts the released entries into runs with _cutRun, in release order, and dispatches each before
// cutting the next, then empties the queue for the next hold. Each run's slots are cleared once it is cached, so the
// backing array, which is reused, doesn't keep cached entries alive. Callers must hold c.lock.
//
// TODO: CBG-6120 - hand the runs to consumer goroutines instead of dispatching them here, waiting for room in the
// tracker before each cut. The runs will then keep sub-slices of c.released past the lock hold, so it must be replaced
// rather than reused.
func (c *changeCache) _dispatchReleased(ctx context.Context) {
	for c.releasedHead < len(c.released) {
		run := c._cutRun()
		c.dispatchRun(ctx, run)
		clear(run.entries)
	}
	c.released = c.released[:0]
	c.releasedHead = 0
}

// _cutRun cuts the next run, of at most runSize entries, from the front of the released entries not yet cut, and
// gives it the next ticket.
//
// The run that empties the queue gets nextSequence-1 as its releasedThrough, so the watermark also covers ranges
// skipped after the last release. That is right whichever hold cuts it: at the cut, under the lock, every sequence
// below nextSequence has been released, and so is in this run or an earlier one, or is in skippedSeqs, which the
// stable sequence accounts for.
//
// Any other run's releasedThrough is the highest sequence it holds, counting an unused range's end, wherever that
// entry is in the run. A late sequence or an unused range released from skippedSeqs is below nextSequence, so it can
// follow higher sequences in the queue, and a run ending in one still covers the higher sequences before it. The
// value is never too high, by the same argument: when an entry is released, every sequence below nextSequence has
// been released before it or is in skippedSeqs. A run holding only lower sequences gets a releasedThrough below an
// earlier run's, which is harmless, since the tracker moves the watermark to the highest releasedThrough among the
// runs it retires.
// Callers must hold c.lock, and there must be entries left to cut.
func (c *changeCache) _cutRun() dispatchRun {
	start := c.releasedHead
	end := min(start+c.runSize, len(c.released))
	run := dispatchRun{
		ticket:  c.nextTicket,
		entries: c.released[start:end],
	}
	c.nextTicket++
	c.releasedHead = end
	if end == len(c.released) {
		run.releasedThrough = c.nextSequence - 1
	} else {
		for _, entry := range run.entries {
			run.releasedThrough = max(run.releasedThrough, entry.Sequence, entry.EndSequence)
		}
	}
	return run
}

// dispatchRun caches run's entries, collecting the channels they change in a pooled buffer, then retires the run.
//
// It first raises the publish cursor to the run's releasedThrough, which covers every entry in the run, before looking
// up any channel cache. A channel cache created concurrently then either is found by the lookup or reads a cursor at or
// above the entry, and starts above it (see addChannelCache), so an entry is never missed by a cache whose validFrom
// is at or below it. Raising the cursor here rather than in the caller ties the raise to the dispatch it protects.
//
// Unused sequences and principals have no channels. A run with an unused entry, including an unused range that left
// skippedSeqs, adds unusedSeqChannelID once, so request_plus waiters are woken when an unused sequence becomes
// readable rather than when it arrives.
//
// A late sequence, which ordering marks Skipped, leaves skippedSeqs from the run that holds it, after the run's
// inserts. No other run would do: once runs are cached concurrently, a later run can finish first and remove the
// sequence before it is cached, and the stable sequence, which the watermark doesn't bound below a late sequence,
// would pass it.
//
// TODO: CBG-6120 - this becomes the consumer's body, and runs without c.lock.
func (c *changeCache) dispatchRun(ctx context.Context, run dispatchRun) {
	c.channelCache.advancePublishCursor(run.releasedThrough)
	buf := getNotifyBuffer()
	notifyUnused := false
	for _, change := range run.entries {
		if change.UnusedSequence {
			notifyUnused = true
			continue
		}
		if change.IsPrincipal {
			continue
		}
		start := len(*buf)
		*buf = c.channelCache.dispatchEntry(ctx, change, *buf)
		if base.LogDebugEnabled(ctx, base.KeyChanges) {
			base.DebugfCtx(ctx, base.KeyChanges, " #%d ==> channels %v", change.Sequence, base.UD((*buf)[start:]))
		}
		if change.TimeReceived != 0 {
			c.db.DbStats.Database().DCPCachingCount.Add(1)
			c.db.DbStats.Database().DCPCachingTime.Add(change.TimeReceived.Since())
		}
	}
	if notifyUnused {
		*buf = append(*buf, unusedSeqChannelID)
	}

	for _, change := range run.entries {
		if !change.Skipped {
			continue
		}
		if err := c.RemoveSkipped(change.Sequence); err != nil {
			base.DebugfCtx(ctx, base.KeyCache, "Error removing skipped sequence: #%d from cache: %v", change.Sequence, err)
		}
	}

	c.retire(ctx, run.ticket, run.releasedThrough, buf)
}

// retire records that run ticket is cached. If that lets the tracker retire one or more runs, the watermark moves to
// the highest releasedThrough among them first, and only then are their channels merged for notification, so a woken
// changes feed always finds the entries it was woken for. The buffers go back to the pool once merged.
//
// TODO: CBG-6120 - runs on consumer goroutines, each with its own scratch slice in place of c.retiredScratch.
func (c *changeCache) retire(ctx context.Context, ticket, releasedThrough uint64, buf *[]channels.ID) {
	retired, watermark := c.tracker.Complete(ctx, ticket, releasedThrough, buf, c.retiredScratch[:0])
	c.retiredScratch = retired
	if len(retired) == 0 {
		return
	}
	c.channelCache.updateHighCacheSequence(watermark)
	c.notifyAcc.MergeBuffers(retired)
	for _, b := range retired {
		putNotifyBuffer(b)
	}
	clear(retired)
}

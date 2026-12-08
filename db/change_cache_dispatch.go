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
	"time"

	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/channels"
	"github.com/couchbase/sync_gateway/db/dispatchtracker"
)

// DefaultDispatchWorkers is the number of goroutines that cache released runs into the channel caches.
const DefaultDispatchWorkers = 8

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

// runEntriesPool holds the slices runs carry their entries in. Each holds at most dispatchtracker.RunSize pointers,
// and is cleared before it goes back so the pool doesn't keep entries alive.
var runEntriesPool = sync.Pool{
	New: func() any {
		entries := make([]*LogEntry, 0, dispatchtracker.RunSize)
		return &entries
	},
}

// getRunEntries returns an empty slice from the pool that can hold n entries.
func getRunEntries(n int) *[]*LogEntry {
	entries := runEntriesPool.Get().(*[]*LogEntry)
	if cap(*entries) < n {
		// Only a test's run size can exceed the pooled capacity.
		*entries = make([]*LogEntry, 0, n)
	}
	return entries
}

// putRunEntries clears entries and returns it to the pool.
func putRunEntries(entries *[]*LogEntry) {
	if entries == nil || cap(*entries) > dispatchtracker.RunSize {
		return
	}
	clear(*entries)
	*entries = (*entries)[:0]
	runEntriesPool.Put(entries)
}

// dispatchHeadAgeWarnThreshold is how long the tracker's head run can hold the watermark back before
// checkDispatchHeadAge warns that a worker may be stuck caching it. Changes feeds see nothing past the watermark until
// it finishes.
const dispatchHeadAgeWarnThreshold = 10 * time.Second

// dispatchHeadAgeWarnInterval is the least time between warnings while the head run stays stuck.
const dispatchHeadAgeWarnInterval = time.Minute

// dispatchRun is up to runSize released entries, with what a worker needs to cache and retire them. Its entries are
// copied out of c._released at the cut, so the worker can read them after the lock hold has ended.
type dispatchRun struct {
	ticket          uint64       // Position in release order, from 1. Runs retire in ticket order whatever order they finish in.
	releasedThrough uint64       // The watermark may move here once this run and every earlier run are cached.
	entries         *[]*LogEntry // The released entries, in release order. Pooled, so held by pointer, and returned to the pool once the run is cached.
}

// lateInFlight holds the late sequences ordering has released whose run hasn't yet removed them from skippedSeqs.
// Ordering adds under c.lock and the worker removes after RemoveSkipped, so the duplicate check finds a released late
// sequence in one or the other (see _orderEntry). Its own mutex keeps workers off c.lock.
type lateInFlight struct {
	mu   sync.Mutex
	seqs map[uint64]struct{}
}

func (l *lateInFlight) add(seq uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.seqs[seq] = struct{}{}
}

func (l *lateInFlight) remove(seq uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.seqs, seq)
}

func (l *lateInFlight) contains(seq uint64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, ok := l.seqs[seq]
	return ok
}

// _dispatchReleased cuts the released entries into runs, in release order, and sends each to the dispatch workers. A
// run is cut only when the tracker has room for its ticket; otherwise the hold waits on admitCond, which releases
// c.lock. Other holds can release more meanwhile, and whichever wakes first cuts the next run. It returns once every
// released entry is cut, including those, so nothing is left in c._released once the hold returns and DCP feels the
// backpressure. If the cache stops during a wait, what is left is dropped. Callers must hold c.lock.
func (c *changeCache) _dispatchReleased(ctx context.Context) {
	for c._releasedHead < len(c._released) {
		if !c.tracker.HasRoom(c.nextTicket) {
			if !c._waitForRoom(ctx) {
				break
			}
			// Another hold may have cut every entry left while this one waited.
			continue
		}
		// A queued run isn't retired, so the queue, sized with the tracker, has room for every run the tracker
		// admits, and the send never blocks under c.lock.
		c.dispatchQueue <- c._cutRun()
	}
	// Every slot up to _releasedHead was cleared as it was cut, and only a stop leaves any after it.
	clear(c._released[c._releasedHead:])
	c._released = c._released[:0]
	c._releasedHead = 0
}

// _waitForRoom waits on admitCond until the tracker has room for the next ticket, and reports false if the cache
// stopped instead. admitWaiters is raised before the tracker is checked: a worker retiring a run moves the tracker's
// head and then reads admitWaiters, so either this check sees the room or the worker sees the waiter and broadcasts,
// and as it broadcasts under c.lock, the waiter is already in Wait.
//
// A call that has to wait counts as one admission wait however often it is woken, as another hold can take the room
// a retire freed.
// Callers must hold c.lock.
func (c *changeCache) _waitForRoom(ctx context.Context) bool {
	// A stopped cache drops what is left rather than wait, so the wait isn't counted either.
	if c.stopped.IsTrue() {
		return false
	}
	c.admitWaiters.Add(1)
	defer c.admitWaiters.Add(-1)
	if c.tracker.HasRoom(c.nextTicket) {
		return true
	}
	stats := c.db.DbStats.Cache()
	stats.DispatchAdmissionWaits.Add(1)
	base.DebugfCtx(ctx, base.KeyCache, "Change cache waiting for room for run %d, with %d of %d runs in flight", c.nextTicket, c.tracker.InFlight(c.nextTicket), c.tracker.Capacity())
	start := time.Now()
	defer func() {
		stats.DispatchAdmissionWaitTime.Add(time.Since(start).Nanoseconds())
	}()
	for !c.tracker.HasRoom(c.nextTicket) {
		if c.stopped.IsTrue() {
			return false
		}
		c.admitCond.Wait()
	}
	return true
}

// _cutRun cuts the next run, of at most runSize entries, from the front of the released entries not yet cut, and
// gives it the next ticket.
//
// Under the lock, every sequence below nextSequence is released or in skippedSeqs, which gives releasedThrough:
//   - The run that empties the queue gets nextSequence-1, so the watermark also covers ranges skipped after the
//     last release.
//   - Any other run gets the highest sequence it holds, counting an unused range's end. Late sequences and unused
//     ranges can follow higher sequences in the queue, so that may be anywhere in the run, and below an earlier
//     run's; the tracker keeps the highest among the runs it retires.
//
// The entries are copied into a pooled slice the run owns and their slots in c._released cleared, so the run can
// outlive the lock hold and c._released doesn't keep cut entries alive.
// Callers must hold c.lock, and there must be entries left to cut.
func (c *changeCache) _cutRun() dispatchRun {
	start := c._releasedHead
	end := min(start+c.runSize, len(c._released))
	entries := getRunEntries(end - start)
	*entries = append(*entries, c._released[start:end]...)
	clear(c._released[start:end])
	run := dispatchRun{
		ticket:  c.nextTicket,
		entries: entries,
	}
	if c.tracker.InFlight(c.nextTicket) == 0 {
		// The tracker is empty, so this run is the head from now; see headAge.
		c.markHead()
	}
	c.nextTicket++
	c._releasedHead = end
	if end == len(c._released) {
		run.releasedThrough = c.nextSequence - 1
	} else {
		for _, entry := range *entries {
			run.releasedThrough = max(run.releasedThrough, entry.Sequence, entry.EndSequence)
		}
	}
	return run
}

// dispatchWorker caches the runs it receives from the dispatch queue until the cache stops. Runs still queued then
// are dropped: the database is going offline. scratch collects the buffers of the runs each retire passes, and is
// reused across runs.
func (c *changeCache) dispatchWorker(ctx context.Context) {
	defer c.dispatchWorkersWG.Done()
	var scratch []*[]channels.ID
	for {
		select {
		case <-c.terminator:
			return
		case run := <-c.dispatchQueue:
			scratch = c.dispatchRun(ctx, run, scratch)
		}
	}
}

// dispatchRun caches run's entries and retires the run, on a dispatch worker without c.lock, and returns scratch for
// the next run. The publish cursor is raised before any channel cache lookup, so a cache created concurrently is
// either found or starts above the run (see addChannelCache).
//
// An unused entry wakes request_plus waiters once, when the run is readable. A late sequence leaves skippedSeqs only
// after the run's inserts, so the stable sequence cannot pass it before it is cached, and only then leaves
// lateInFlight, an order the duplicate check in _orderEntry relies on.
func (c *changeCache) dispatchRun(ctx context.Context, run dispatchRun, scratch []*[]channels.ID) []*[]channels.ID {
	busy := c.db.DbStats.Cache().DispatchWorkersBusy
	busy.Add(1)
	defer busy.Add(-1)
	if c.dispatchRunHook != nil {
		c.dispatchRunHook(run.ticket)
	}
	c.channelCache.advancePublishCursor(run.releasedThrough)
	buf := getNotifyBuffer()
	notifyUnused := false
	for _, change := range *run.entries {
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

	for _, change := range *run.entries {
		if !change.Skipped {
			continue
		}
		if err := c.RemoveSkipped(change.Sequence); err != nil {
			base.DebugfCtx(ctx, base.KeyCache, "Error removing skipped sequence: #%d from cache: %v", change.Sequence, err)
		} else if c.removeSkippedHook != nil {
			c.removeSkippedHook(run.ticket, change.Sequence)
		}
		c.lateInFlight.remove(change.Sequence)
	}
	putRunEntries(run.entries)

	scratch = c.retire(ctx, run.ticket, run.releasedThrough, buf, scratch)
	c.runsDispatched.Add(1)
	return scratch
}

// retire records that run ticket is cached. If that lets the tracker retire one or more runs, the watermark moves to
// the highest releasedThrough among them first, and only then are their channels merged for notification, so a woken
// changes feed always finds the entries it was woken for. The buffers go back to the pool once merged.
//
// The raise and merge happen after the tracker's lock is released, so a later retire can publish first: A retires runs
// 1-3, then B retires run 4 and raises the watermark before A does. That's safe, as the watermark only rises and each
// worker merges only after its own raise, so a woken feed still finds what it was woken for.
//
// Retiring frees tracker room, so a waiting ordering hold is woken; that takes c.lock, so only when one is waiting.
// scratch collects the retired buffers and is returned for reuse.
func (c *changeCache) retire(ctx context.Context, ticket, releasedThrough uint64, buf *[]channels.ID, scratch []*[]channels.ID) []*[]channels.ID {
	retired, watermark := c.tracker.Complete(ctx, ticket, releasedThrough, buf, scratch[:0])
	if len(retired) == 0 {
		return retired
	}
	// The head moved, so the new head run starts holding the watermark back now; see headAge.
	c.markHead()
	c.channelCache.updateHighCacheSequence(watermark)
	c.notifyAcc.MergeBuffers(retired)
	for _, b := range retired {
		putNotifyBuffer(b)
	}
	clear(retired)
	if c.admitWaiters.Load() > 0 {
		c.wakeAdmitWaiters()
	}
	return retired
}

// wakeAdmitWaiters wakes every ordering hold waiting for tracker room. Broadcasting under c.lock means a waiter that
// raised admitWaiters is already in Wait, so it can't miss the wake.
func (c *changeCache) wakeAdmitWaiters() {
	c.lock.Lock()
	defer c.lock.Unlock()
	c.admitCond.Broadcast()
}

// markHead records that the tracker's head run became the oldest in flight now, for headAge. It stores the monotonic
// time since headEpoch, so a wall clock change can't make the head age negative or jump.
func (c *changeCache) markHead() {
	c.headSince.Store(time.Since(c.headEpoch).Nanoseconds())
}

// headAge is how long the tracker's head run has held the watermark back, given inFlight runs; zero with nothing in
// flight. A run becomes the head when a retire moves the head to it or when it is cut into an empty tracker, and both
// call markHead: without the second, the first run after an idle spell would report the whole spell as its age.
// A stored zero is a real mark, from a cut in the clock's first tick after headEpoch, which a coarse clock makes
// likely. Runs in flight always have a mark, set under c.lock by the cut into the empty tracker; stats readers hold
// c.lock too.
func (c *changeCache) headAge(inFlight uint64) time.Duration {
	if inFlight == 0 {
		return 0
	}
	return max(time.Since(c.headEpoch)-time.Duration(c.headSince.Load()), 0)
}

// checkDispatchHeadAge warns, at most once per dispatchHeadAgeWarnInterval, when the tracker's head run has held the
// watermark back for longer than dispatchHeadAgeWarnThreshold. The background task calls it whether or not ordering is
// waiting for tracker room, so a stuck worker is reported even once no new waits start. It takes c.lock for reading,
// which a hold waiting for room has released.
func (c *changeCache) checkDispatchHeadAge(ctx context.Context) {
	var inFlight, capacity, watermark uint64
	var age time.Duration
	func() {
		c.lock.RLock()
		defer c.lock.RUnlock()
		if c.tracker == nil {
			return
		}
		inFlight, capacity = c.tracker.InFlight(c.nextTicket), c.tracker.Capacity()
		age = c.headAge(inFlight)
		watermark = c.channelCache.GetHighCacheSequence()
	}()
	if age < dispatchHeadAgeWarnThreshold {
		return
	}
	now := time.Now().UnixNano()
	if last := c.lastHeadAgeWarn.Load(); last != 0 && time.Duration(now-last) < dispatchHeadAgeWarnInterval {
		return
	}
	c.lastHeadAgeWarn.Store(now)
	base.WarnfCtx(ctx, "Change cache has held changes feeds at sequence %d for %v, waiting for the oldest of %d of %d runs in flight to be cached: a dispatch worker may be stuck", watermark, age.Round(time.Second), inFlight, capacity)
}

// _updateDispatchStats sets the dispatch gauges. They are set with the database's other calculated stats, every
// stats_log_frequency, rather than as runs are cut and retired, so dispatch pays nothing for them.
// Callers must hold c.lock, for reading at least.
func (c *changeCache) _updateDispatchStats() {
	if c.tracker == nil {
		return
	}
	stats := c.db.DbStats.Cache()
	inFlight := c.tracker.InFlight(c.nextTicket)
	stats.DispatchRunsInFlight.Set(int64(inFlight))
	stats.DispatchQueueDepth.Set(int64(len(c.dispatchQueue)))
	stats.DispatchHeadAge.Set(c.headAge(inFlight).Nanoseconds())
	// The watermark never passes nextSequence-1; the guard covers a cache that hasn't seen a sequence yet, whose
	// nextSequence can be 0.
	var lag uint64
	if watermark := c.channelCache.GetHighCacheSequence(); c.nextSequence > watermark+1 {
		lag = c.nextSequence - 1 - watermark
	}
	stats.DispatchWatermarkLag.Set(int64(lag))
}

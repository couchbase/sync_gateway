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

// runEntriesPool holds the slices a run carries its entries in from the cut to the worker that caches it. Each holds
// at most dispatchtracker.RunSize pointers, so a pooled slice never grows, and it is cleared before it goes back so
// the pool doesn't keep entries alive.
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

// dispatchBackpressureLogInterval is how often a spell of waiting for tracker room is logged again while it lasts.
const dispatchBackpressureLogInterval = time.Minute

// dispatchBackpressureQuietPeriod is how long ordering must go without waiting for tracker room before a spell of
// waiting is logged as over. Without it, a tracker hovering at capacity would log a start and an end every few holds.
const dispatchBackpressureQuietPeriod = 10 * time.Second

// dispatchBackpressure tracks a spell of ordering holds waiting for tracker room, so it is logged when it starts, at
// most once per dispatchBackpressureLogInterval while it lasts, and when it ends, rather than once per wait.
type dispatchBackpressure struct {
	since       time.Time     // When the spell's first wait started; zero when there is no spell.
	lastLogged  time.Time     // When the spell was last logged.
	lastWaitEnd time.Time     // When the spell's most recent wait ended.
	waits       int           // Waits in the spell.
	waitTime    time.Duration // Time spent waiting in the spell, summed across holds.
	quietPeriod time.Duration // dispatchBackpressureQuietPeriod, shorter in tests.
}

// dispatchRun is up to runSize entries released by ordering, with everything needed to cache them and retire them in
// release order. It travels by value on the dispatch queue, and its entries are its own: they are copied out of
// c.released at the cut, so the worker can read them after the lock hold that cut the run has ended.
type dispatchRun struct {
	ticket          uint64       // Position in release order, from 1. Runs retire in ticket order whatever order they finish in.
	releasedThrough uint64       // The watermark may move here once this run and every earlier run are cached.
	entries         *[]*LogEntry // The released entries, in release order. Pooled, so held by pointer, and returned to the pool once the run is cached.
}

// lateInFlight holds the late sequences that ordering has released but whose run hasn't yet removed them from
// skippedSeqs. Ordering adds a sequence under c.lock as it releases it, and the worker removes it after RemoveSkipped,
// so a late sequence is always in skippedSeqs, in this set, or both, until it has left both. The duplicate check
// treats a sequence in this set as already released, and reads this set before skippedSeqs, the reverse of the order
// they are emptied in; see _orderEntry. It has its own mutex, so workers never take c.lock for it.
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

// _dispatchReleased cuts the released entries into runs with _cutRun, in release order, and sends each to the
// dispatch workers. It returns only once every released entry has been cut, including entries released by other lock
// holds while it waited, so nothing stays in c.released between holds and DCP feels the backpressure.
//
// A run is cut only when the tracker has room for its ticket. When it hasn't, the hold waits on admitCond, which
// releases c.lock until a worker retires a run. Other ordering calls can run during the wait and release more entries
// behind the ones left, and whichever hold wakes first cuts the next run. The dispatch queue holds as many runs as
// the tracker, and every queued run has a ticket, so once the tracker has room the send can't block.
//
// If the cache stops while a hold waits, the entries left are dropped: the database is going offline.
// Callers must hold c.lock.
func (c *changeCache) _dispatchReleased(ctx context.Context) {
	for c.releasedHead < len(c.released) {
		if !c.tracker.HasRoom(c.nextTicket) {
			if !c._waitForRoom(ctx) {
				break
			}
			// Another hold may have cut every entry left while this one waited.
			continue
		}
		c._sendRun(ctx, c._cutRun())
	}
	// Every slot up to releasedHead was cleared as it was cut, and only a stop leaves any after it.
	clear(c.released[c.releasedHead:])
	c.released = c.released[:0]
	c.releasedHead = 0
	c._endBackpressureIfQuiet(ctx)
}

// _waitForRoom waits on admitCond until the tracker has room for the next ticket, and reports false if the cache
// stopped instead. admitWaiters is raised before the tracker is checked: a worker retiring a run moves the tracker's
// head and then reads admitWaiters, so either this check sees the room or the worker sees the waiter and broadcasts,
// and as it broadcasts under c.lock, the waiter is already in Wait.
//
// A call that has to wait counts as one admission wait however many times it is woken before there is room: another
// hold can take the room a retire freed, and the wake-ups are an implementation detail, not backpressure.
// Callers must hold c.lock.
func (c *changeCache) _waitForRoom(ctx context.Context) bool {
	c.admitWaiters.Add(1)
	defer c.admitWaiters.Add(-1)
	if c.tracker.HasRoom(c.nextTicket) {
		return true
	}
	start := time.Now()
	c._beginAdmissionWait(ctx, start)
	defer func() {
		// Wait has taken c.lock back by the time this runs.
		c._endAdmissionWait(time.Now(), start)
	}()
	for !c.tracker.HasRoom(c.nextTicket) {
		if c.stopped.IsTrue() {
			return false
		}
		c.admitCond.Wait()
	}
	return true
}

// _beginAdmissionWait counts a wait for tracker room, and logs the spell of waiting it starts or, at most once per
// dispatchBackpressureLogInterval, that the spell is still going. Callers must hold c.lock.
func (c *changeCache) _beginAdmissionWait(ctx context.Context, now time.Time) {
	c.db.DbStats.Cache().DispatchAdmissionWaits.Add(1)
	bp := &c.backpressure
	inFlight := c.tracker.InFlight(c.nextTicket)
	switch {
	case bp.since.IsZero():
		bp.since, bp.lastLogged = now, now
		base.InfofCtx(ctx, base.KeyCache, "Change cache waiting for room to cache sequences, with %d of %d runs in flight: caching is behind the incoming changes, which are held until it catches up", inFlight, c.tracker.Capacity())
	case now.Sub(bp.lastLogged) >= dispatchBackpressureLogInterval:
		bp.lastLogged = now
		base.InfofCtx(ctx, base.KeyCache, "Change cache still waiting for room to cache sequences after %v, with %d of %d runs in flight: %d waits totalling %v so far", now.Sub(bp.since), inFlight, c.tracker.Capacity(), bp.waits, bp.waitTime)
	}
	base.DebugfCtx(ctx, base.KeyCache, "Change cache waiting for room for run %d, with %d of %d runs in flight", c.nextTicket, inFlight, c.tracker.Capacity())
}

// _endAdmissionWait records a wait for tracker room that began at start. Callers must hold c.lock.
func (c *changeCache) _endAdmissionWait(now, start time.Time) {
	waited := now.Sub(start)
	c.db.DbStats.Cache().DispatchAdmissionWaitTime.Add(waited.Nanoseconds())
	bp := &c.backpressure
	bp.waits++
	bp.waitTime += waited
	bp.lastWaitEnd = now
}

// _endBackpressureIfQuiet logs the end of a spell of waiting for tracker room once no hold is waiting and none has
// for the quiet period. The spell is reported as ending when its last wait did, as the hold that notices can come
// later. Callers must hold c.lock.
func (c *changeCache) _endBackpressureIfQuiet(ctx context.Context) {
	bp := &c.backpressure
	if bp.since.IsZero() || c.admitWaiters.Load() > 0 || c.stopped.IsTrue() || time.Since(bp.lastWaitEnd) < bp.quietPeriod {
		return
	}
	base.InfofCtx(ctx, base.KeyCache, "Change cache no longer waiting for room to cache sequences after %v: %d waits totalling %v", bp.lastWaitEnd.Sub(bp.since), bp.waits, bp.waitTime)
	*bp = dispatchBackpressure{quietPeriod: bp.quietPeriod}
}

// _sendRun hands run to the dispatch workers. The queue has room for every run the tracker can hold, and run has a
// ticket, so the send never blocks while c.lock is held. Callers must hold c.lock.
func (c *changeCache) _sendRun(ctx context.Context, run dispatchRun) {
	select {
	case c.dispatchQueue <- run:
	default:
		base.AssertfCtx(ctx, "change cache dispatch queue full with %d runs at ticket %d: the queue must hold every run the tracker can", len(c.dispatchQueue), run.ticket)
		c.dispatchQueue <- run
	}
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
//
// The entries are copied into a pooled slice the run owns and their slots in c.released cleared, so the run can
// outlive the lock hold and c.released doesn't keep cut entries alive.
// Callers must hold c.lock, and there must be entries left to cut.
func (c *changeCache) _cutRun() dispatchRun {
	start := c.releasedHead
	end := min(start+c.runSize, len(c.released))
	entries := getRunEntries(end - start)
	*entries = append(*entries, c.released[start:end]...)
	clear(c.released[start:end])
	run := dispatchRun{
		ticket:  c.nextTicket,
		entries: entries,
	}
	if c.tracker.InFlight(c.nextTicket) == 0 {
		// The tracker is empty, so this run is the head from now; see headAge.
		c.markHead()
	}
	c.nextTicket++
	c.releasedHead = end
	if end == len(c.released) {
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

// dispatchRun caches run's entries, collecting the channels they change in a pooled buffer, then retires the run. It
// runs on a dispatch worker, without c.lock. It returns scratch, which retire may have grown, for the next run.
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
// inserts. No other run would do: runs are cached concurrently, so a later run can finish first and remove the
// sequence before it is cached, and the stable sequence, which the watermark doesn't bound below a late sequence,
// would pass it. It leaves lateInFlight only after that, so the duplicate check, which reads lateInFlight first, sees
// it in one or the other throughout.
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
// The tracker's lock serialises the head walk, but raising the watermark and merging happen after it, so a later walk
// can publish before an earlier one. For example, worker A retires runs 1-3 and releases the tracker's lock, then
// worker B retires run 4. B can raise the watermark to run 4's releasedThrough and merge run 4 before A raises it to
// run 3's. That's safe for two reasons. The watermark only rises, so A's late raise doesn't move it back. And each
// worker merges only after its own raise, so when A wakes feeds for runs 1-3 the watermark already covers them. Feeds
// B woke could already read runs 1-3, as a run is cached before it retires; only their wake was still to come.
//
// Retiring frees tracker room, so an ordering hold waiting for it is woken. That takes c.lock, so it happens only
// while a hold is waiting, after the tracker's lock is released. scratch collects the retired buffers and is returned
// for reuse.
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

// markHead records that the tracker's head run became the oldest in flight now, for headAge. It stores the time since
// initTime rather than the wall clock: time.Since reads the monotonic clock, so an NTP correction or a manual clock
// change can't make the head age negative or jump.
func (c *changeCache) markHead() {
	c.headSince.Store(time.Since(c.initTime).Nanoseconds())
}

// headAge is how long the tracker's head run has held the watermark back, given inFlight runs. A run becomes the head
// in one of two ways, and both call markHead:
//   - a retire moves the head past the runs before it, and
//   - the run is cut while the tracker is empty, so it is the head as soon as it is issued.
//
// Only the first would leave the age counting from the last retire, however long ago: after an hour idle, the next
// run would report an hour-old head the moment it was cut, and the first run of all would have no time to count
// from. Zero with nothing in flight.
//
// A stored zero is a real mark, not an unset one: a run cut within the clock's first tick after initTime stores 0,
// which a coarse clock makes likely. It needs no unset check, because a run in flight always has a mark:
// the cut that issued the first of them marked under c.lock, which stats readers hold too.
func (c *changeCache) headAge(inFlight uint64) time.Duration {
	if inFlight == 0 {
		return 0
	}
	return max(time.Since(c.initTime)-time.Duration(c.headSince.Load()), 0)
}

// _updateDispatchStats sets the dispatch gauges. Computed when stats are read, so dispatch pays nothing for them.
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
	// Everything below nextSequence has been released or skipped, so the watermark trails nextSequence-1 by what is
	// still in c.released, on the queue or with a worker. It never passes nextSequence-1; the guard covers a cache
	// that hasn't seen a sequence yet, whose nextSequence can be 0.
	var lag uint64
	if watermark := c.channelCache.GetHighCacheSequence(); c.nextSequence > watermark+1 {
		lag = c.nextSequence - 1 - watermark
	}
	stats.DispatchWatermarkLag.Set(int64(lag))
}

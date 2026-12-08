/*
Copyright 2026-Present Couchbase, Inc.

Use of this software is governed by the Business Source License included in
the file licenses/BSL-Couchbase.txt.  As of the Change Date specified in that
file, in accordance with the Business Source License, use of this software will
be governed by the Apache License, Version 2.0, included in the file
licenses/APL2.txt.
*/

package changecachetest

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	sgbucket "github.com/couchbase/sg-bucket"
	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/channels"
	"github.com/couchbase/sync_gateway/db"
	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
)

const (
	fuzzPendingSeqMaxWait = 5 * time.Second
	fuzzSkippedSeqMaxWait = 10 * time.Minute

	// fuzzMaxRecentSequences and fuzzMinRecentSequences mirror the pruning thresholds a write applies to a
	// document's recent_sequences.
	fuzzMaxRecentSequences = 20
	fuzzMinRecentSequences = 5
)

// fuzzCache is the part of the change cache the harness drives. The cache type itself is unexported in
// package db, so the harness holds it through this interface.
type fuzzCache interface {
	DocChanged(event sgbucket.FeedEvent, docType db.DocumentType)
	ProcessPrincipalDocForTest(t testing.TB, ctx context.Context, docID string, docJSON []byte, isUser bool, timeReceived channels.FeedTimestamp)
	DrainNotificationsForTest(tb testing.TB) channels.Set
	GetNextSequenceForTest(t testing.TB) uint64
	LastSequence() uint64
	GetMaxStableCachedForTest(t testing.TB, ctx context.Context) uint64
	SkippedSeqsForTest(t testing.TB) *db.SkippedSequenceSkiplist
	SequenceStateForTest(t testing.TB, ctx context.Context) (nextSequence, maxStable uint64, skipped []uint64)
	WasSkipped(x uint64) bool
	SetDispatchLimitsForTest(tb testing.TB, runSize int, capacity uint64)
	DispatchStateForTest(tb testing.TB) (numPending int, nextTicket uint64)
	Start(initialSequence uint64) error
	Stop(ctx context.Context)
}

// fuzzEnv is the state shared by every script run: one database context, built once because creating it
// is far too slow to repeat per input.
type fuzzEnv struct {
	dbContext    *db.DatabaseContext
	ctx          context.Context
	collectionID uint32
}

func newFuzzEnv(tb testing.TB) *fuzzEnv {
	ctx := base.TestCtx(tb)
	bucket := base.GetTestBucket(tb)
	dbContext, err := db.NewDatabaseContext(ctx, "db", bucket, false, db.DatabaseContextOptions{
		Scopes: db.GetScopesOptions(tb, bucket, 1),
	})
	require.NoError(tb, err)
	tb.Cleanup(func() { dbContext.Close(ctx) })

	ctx = dbContext.AddDatabaseLogContext(ctx)
	require.NoError(tb, dbContext.StartOnlineProcesses(ctx))
	return &fuzzEnv{
		dbContext:    dbContext,
		ctx:          ctx,
		collectionID: db.GetSingleDatabaseCollection(tb, dbContext).GetCollectionID(),
	}
}

// fuzzEventKind says what a simulated feed event carries.
type fuzzEventKind uint8

const (
	eventDoc fuzzEventKind = iota
	eventUnused
	eventUnusedRange
	eventPrincipal
)

// fuzzEvent is one mutation the simulated DCP feed can deliver. It is built when its sequences are
// allocated and delivered, possibly more than once, later.
type fuzzEvent struct {
	kind     fuzzEventKind
	fromSeq  uint64 // first (or only) sequence the event carries
	toSeq    uint64 // last sequence; equal to fromSeq except for a range
	docID    string
	feed     sgbucket.FeedEvent // eventDoc, eventUnused and eventUnusedRange
	rev      *fuzzRev           // eventDoc: the write this event carries
	json     []byte             // eventPrincipal body
	isUser   bool               // eventPrincipal
	delivery int                // times delivered so far
}

// fuzzDoc tracks what a document looked like at its last write, to build the next write's sync data.
type fuzzDoc struct {
	generation int
	recentSeqs []uint64
	channels   channels.ChannelMap // active channels map to nil; channels it left map to their removal
}

// fuzzFeed is a simulated changes feed reading a fixed set of channels. It keeps a since per channel and only
// ever advances it to the stable sequence, so it relies on the cache never adding an entry at or below a
// stable sequence it has reported. This is a simplification of the harness: a real feed also reads above the stable
// sequence, and the cache's invariants do not depend on this feed's bound.
type fuzzFeed struct {
	channels []string
	since    map[string]uint64
	received []fuzzReceived // everything received, in receipt order
}

// fuzzHarness drives a real change cache from a script. It is built and used only inside a synctest
// bubble, so the cache's background tasks run on fake time.
type fuzzHarness struct {
	t            *testing.T
	env          *fuzzEnv
	cfg          fuzzConfig
	cache        fuzzCache
	channelCache *db.ChannelCacheImplForTest
	feeds        [fuzzNumFeeds]*fuzzFeed

	nextSeq       uint64 // next sequence the simulated server will allocate
	docs          [fuzzNumDocs]*fuzzDoc
	undelivered   []*fuzzEvent // oldest first
	withheld      []*fuzzEvent // oldest first
	delivered     []*fuzzEvent // in first-delivery order, one entry per event
	principals    int
	slept         bool              // time passed since the last check, so the cache's age prune may have run
	lastValidFrom map[string]uint64 // each channel cache's validFrom at the previous check
	dropped       bool              // an event was dropped as superseded, so its sequences are left for the cache to abandon

	model        *fuzzModel
	ops          []fuzzOp // the script being run, for failure messages
	opIndex      int
	curOp        fuzzOp
	phase        string // set for the harness's own steps after the ops, which have no op
	trace        []fuzzTraceStep
	stepEvent    *fuzzEvent // the event the current step allocated, withheld or delivered
	stepNote     string     // why the current step did nothing, if it did
	stepDelivery int        // how many times stepEvent has been delivered, counting this step
	stopped      bool
	armed        *fuzzQuery                       // the cache state a feed read started from, which the query it triggers records
	pinned       map[string]db.SingleChannelCache // channel caches with late clients registered; see pinLateLogs
	lateModel    map[string][]fuzzLateEntry       // the late log the harness expects each pinned cache to hold
	lastNext     uint64                           // nextSequence at the previous check
	lastStable   uint64                           // max stable sequence at the previous check

	endCaches []string // each channel cache's contents after the end-state checks

	skippedLock    sync.Mutex
	skippedRemoved []fuzzRemoval // late sequences that left the skipped list since the last reset, as reported

	advanceCandidates atomic.Pointer[[]uint64] // sequences an advance records the skipped state of; see observeWatermark
	advanceLock       sync.Mutex
	advances          []fuzzAdvance // watermark advances not yet checked; see checkAdvances

	notifyLock    sync.Mutex
	notifications []string        // each notification's channel names, sorted and comma-joined, in arrival order
	notify        fuzzNotifyState // guarded by notifyLock
}

// fuzzResult is the cache state at the end of a run. Comparing two runs of one script checks the harness
// is deterministic.
type fuzzResult struct {
	NextSequence  uint64
	MaxStable     uint64
	Skipped       [][2]uint64
	Notifications []string
	Abandoned     []uint64
	Caches        []string               // each existing channel cache's contents at the end of the run
	Feeds         [fuzzNumFeeds][]string // everything each feed received
}

func newFuzzHarness(t *testing.T, env *fuzzEnv, cfg fuzzConfig) *fuzzHarness {
	h := &fuzzHarness{t: t, env: env, cfg: cfg, nextSeq: 1, model: newFuzzModel(), lastNext: 1, pinned: map[string]db.SingleChannelCache{}, lateModel: map[string][]fuzzLateEntry{}}
	for i := range h.feeds {
		h.feeds[i] = &fuzzFeed{channels: cfg.feedChannels(i), since: map[string]uint64{}}
	}
	return h
}

// start builds the channel cache and change cache for this run.
func (h *fuzzHarness) start() {
	t, ctx := h.t, h.env.ctx
	options := db.DefaultCacheOptions()
	options.CachePendingSeqMaxNum = h.cfg.PendingMaxNum
	options.CachePendingSeqMaxWait = fuzzPendingSeqMaxWait
	options.CacheSkippedSeqMaxWait = fuzzSkippedSeqMaxWait
	options.ChannelCacheMaxLength = h.cfg.ChannelMaxLen
	if minLength, ok := h.cfg.minLength(); ok {
		options.ChannelCacheMinLength = minLength
	}
	options.DispatchWorkers = h.cfg.Consumers

	// A channel cache created after sequences were cached backfills from the bucket's channel view, which
	// the model answers from every write, delivered or not.
	queryHandler := &db.QueryHandlerForTest{}
	queryHandler.SetQueryCallback(func(channel string, startSeq, endSeq uint64, limit int, activeOnly bool) (db.LogEntries, error) {
		if h.armed == nil {
			h.failf("channel view query for %s [%d,%d] outside a feed read", channel, startSeq, endSeq)
		}
		view := h.model.channelView(h.env.collectionID, channel, startSeq, endSeq, limit, activeOnly)
		// A query that hit its limit only vouches for the sequences up to its last result: the cache treats the
		// result as valid to there, so that is the range the view could have left a revision out of.
		coveredTo := endSeq
		if limit > 0 && len(view) >= limit {
			coveredTo = view[len(view)-1].Sequence
		}
		q := *h.armed
		q.channel, q.startSeq, q.endSeq, q.allocated = channel, startSeq, coveredTo, h.nextSeq
		h.model.queries = append(h.model.queries, q)
		return view, nil
	})
	channelCache, err := db.NewChannelCacheForTest(t, ctx, "db", options.ChannelCacheOptions, queryHandler.AsFactory,
		channels.NewActiveChannels(h.env.dbContext.DbStats.Cache().NumActiveChannels), h.env.dbContext.DbStats.Cache())
	require.NoError(t, err)
	h.channelCache = channelCache

	cache := db.NewChangeCacheForTest(t)
	h.cache = cache
	// The change cache publishes the watermark through this wrapper, so the harness sees every advance as it happens.
	observed := db.NewWatermarkObservingChannelCacheForTest(t, channelCache, h.observeWatermark)
	require.NoError(t, cache.Init(ctx, h.env.dbContext, observed, &options, h.env.dbContext.MetadataKeys))
	// The dispatch workers read the hook and the limits without a lock, and only start in Start, so they are set here.
	cache.SetRemoveSkippedHookForTest(t, h.recordSkippedRemoved)
	// Tiny limits cut every release into many runs, and wrap tickets around the tracker, all the time.
	cache.SetDispatchLimitsForTest(t, h.cfg.RunSize, uint64(h.cfg.TrackerCapacity))
	h.refreshAdvanceCandidates()
	require.NoError(t, cache.Start(0))

	if h.cfg.starChannel() {
		h.createChannelCache(channels.UserStarChannel)
	}
}

// stop shuts down everything start created, so no goroutine outlives the bubble. It is safe to call twice, since a
// failed check unwinds through a deferred stop.
func (h *fuzzHarness) stop() {
	if h.stopped || h.cache == nil {
		return
	}
	h.stopped = true
	h.cache.Stop(h.env.ctx)
	h.channelCache.Stop(h.env.ctx)
}

// flushCacheNotifications drains whatever the cache has merged since the last drain and records it.
func (h *fuzzHarness) flushCacheNotifications() {
	if chans := h.cache.DrainNotificationsForTest(h.t); chans != nil {
		h.recordNotification(chans)
	}
}

func (h *fuzzHarness) recordNotification(chans channels.Set) {
	names := make([]string, 0, len(chans))
	for id := range chans {
		names = append(names, id.Name)
	}
	slices.Sort(names)
	func() {
		h.notifyLock.Lock()
		defer h.notifyLock.Unlock()
		h.notifications = append(h.notifications, strings.Join(names, ","))
	}()
	// trackNotification takes notifyLock itself, after reading the cache's state without it held.
	h.trackNotification(chans)
}

// fuzzRemoval is a late sequence leaving the skipped list, and the ticket of the run that removed it.
type fuzzRemoval struct {
	ticket, seq uint64
}

// recordSkippedRemoved is the cache's hook for a sequence leaving the skipped list on arrival. It is called on a
// dispatch worker, possibly several at once, so it only records, under skippedLock.
func (h *fuzzHarness) recordSkippedRemoved(ticket, seq uint64) {
	h.skippedLock.Lock()
	defer h.skippedLock.Unlock()
	h.skippedRemoved = append(h.skippedRemoved, fuzzRemoval{ticket: ticket, seq: seq})
}

func (h *fuzzHarness) resetSkippedRemoved() {
	h.skippedLock.Lock()
	defer h.skippedLock.Unlock()
	h.skippedRemoved = nil
}

// takeSkippedRemoved returns the removals reported since the last reset, in release order. Reports from concurrent
// workers interleave across runs, and a stable sort by ticket restores release order.
func (h *fuzzHarness) takeSkippedRemoved() []fuzzRemoval {
	h.skippedLock.Lock()
	defer h.skippedLock.Unlock()
	removed := slices.Clone(h.skippedRemoved)
	slices.SortStableFunc(removed, func(a, b fuzzRemoval) int { return cmp.Compare(a.ticket, b.ticket) })
	return removed
}

func (h *fuzzHarness) channelID(name string) channels.ID {
	return channels.NewID(name, h.env.collectionID)
}

// result reads the end state. Call after stop, so the unlocked reads cannot race a background task.
func (h *fuzzHarness) result() fuzzResult {
	res := fuzzResult{
		NextSequence: h.cache.GetNextSequenceForTest(h.t),
		MaxStable:    h.cache.GetMaxStableCachedForTest(h.t, h.env.ctx),
	}
	for e := h.cache.SkippedSeqsForTest(h.t).ListForTest(h.t).Front(); e != nil; e = e.Next() {
		res.Skipped = append(res.Skipped, [2]uint64{e.Key().Start, e.Key().End})
	}
	h.notifyLock.Lock()
	defer h.notifyLock.Unlock()
	res.Notifications = slices.Clone(h.notifications)
	res.Abandoned = slices.Sorted(maps.Keys(h.model.abandoned))
	res.Caches = h.endCaches
	for i, feed := range h.feeds {
		for _, r := range feed.received {
			res.Feeds[i] = append(res.Feeds[i], r.String())
		}
	}
	return res
}

func (h *fuzzHarness) allocSeq() uint64 {
	seq := h.nextSeq
	h.nextSeq++
	return seq
}

// run executes ops in order, checking the cache's invariants after each, then settles the run and checks the
// end state.
func (h *fuzzHarness) run(ops []fuzzOp) {
	h.ops = ops
	for i, op := range ops {
		h.beginStep(i, op, "")
		h.step(op)
		h.checkAfterOp()
	}
	h.quiesce()
	h.checkEnd()
}

// sleep passes fake time so the cache's background tasks run, and records what they abandoned. Nothing is delivered
// while the harness sleeps, so a sequence that leaves the skipped list across a sleep was given up on by the cache's
// skipped-sequence cleanup, which ticks on its own timer whichever op is sleeping.
func (h *fuzzHarness) sleep(d time.Duration) {
	_, _, before := h.cache.SequenceStateForTest(h.t, h.env.ctx)
	h.slept = true
	time.Sleep(d)
	synctest.Wait()
	_, _, after := h.cache.SequenceStateForTest(h.t, h.env.ctx)
	h.resyncLateLogs()
	for _, seq := range before {
		if !slices.Contains(after, seq) {
			h.model.abandoned[seq] = true
		}
	}
}

// timeoutPending lets the cache's own InsertPendingEntries task run when fake time passes its deadline. The
// extra nanosecond keeps the harness's wake-up off the task's tick instant.
func (h *fuzzHarness) timeoutPending() {
	h.sleep(fuzzPendingSeqMaxWait + time.Nanosecond)
}

// cleanSkipped sleeps long enough for the cache to abandon skipped sequences that have waited the full max wait.
func (h *fuzzHarness) cleanSkipped() {
	h.sleep(fuzzSkippedSeqMaxWait + time.Nanosecond)
}

// quiesce delivers everything still outstanding, oldest first, then lets the cache time out whatever is left
// pending and has every feed read once more.
func (h *fuzzHarness) quiesce() {
	for len(h.undelivered) > 0 {
		ev := h.undelivered[0]
		h.undelivered = h.undelivered[1:]
		h.beginStep(len(h.ops), fuzzOp{}, "quiesce: deliver undelivered")
		h.deliver(ev)
		h.checkAfterOp()
	}
	for len(h.withheld) > 0 {
		ev := h.withheld[0]
		h.withheld = h.withheld[1:]
		h.beginStep(len(h.ops), fuzzOp{}, "quiesce: deliver withheld")
		h.deliver(ev)
		h.checkAfterOp()
	}
	// A background release empties pending: once nothing is delivered, every pending entry has waited the full max
	// wait by the time the task runs, so it skips each gap and releases everything behind it. Only the first timeout
	// can miss the task, when a delivery rather than the task last drained pending, as the task then waits a full max
	// wait from that delivery. So two timeouts always suffice.
	numPending, _ := h.cache.DispatchStateForTest(h.t)
	const maxTimeouts = 2
	for timeouts := 0; timeouts == 0 || numPending > 0; timeouts++ {
		if timeouts == maxTimeouts {
			h.failf("quiesce: %d entries still pending after %d timeouts", numPending, timeouts)
		}
		h.beginStep(len(h.ops), fuzzOp{}, "quiesce: time out pending")
		h.timeoutPending()
		h.checkAfterOp()
		numPending, _ = h.cache.DispatchStateForTest(h.t)
	}
	if h.dropped {
		// The sequences of dropped events were never delivered, so they are skipped until the cache abandons them. The
		// cleanup acts only on a sequence that has been skipped for its full max wait and wakes every half of it, so one
		// sleep of the max wait may fall short and two always suffice.
		h.beginStep(len(h.ops), fuzzOp{}, "quiesce: abandon dropped sequences")
		h.cleanSkipped()
		h.cleanSkipped()
		h.checkAfterOp()
	}
	for i := range h.feeds {
		h.beginStep(len(h.ops), fuzzOp{}, fmt.Sprintf("quiesce: feed %d reads", i))
		h.feedRead(i, 0)
		h.checkAfterOp()
	}
	h.beginStep(len(h.ops), fuzzOp{}, "quiesce: flush notifications")
	h.flushCacheNotifications()
	h.checkAfterOp()
	h.checkNoLostWakes()
}

func (h *fuzzHarness) step(op fuzzOp) {
	switch op.Code {
	case opWrite:
		h.write(op.writeDoc(), op.writeMask(), op.writeExtraSeq())
		h.stepEvent = h.undelivered[len(h.undelivered)-1]
	case opDeliver:
		if len(h.undelivered) == 0 {
			h.stepNote = "nothing undelivered"
		}
		h.deliverOne(op.deliverWindow(), op.deliverPick())
	case opWithhold:
		if len(h.undelivered) == 0 {
			h.stepNote = "nothing undelivered"
			break
		}
		h.stepEvent = h.withholdOldest()
	case opDeliverLate:
		if len(h.withheld) == 0 {
			h.stepNote = "nothing withheld"
			break
		}
		ev := h.withheld[0]
		h.withheld = h.withheld[1:]
		h.deliver(ev)
	case opDuplicate:
		if len(h.delivered) == 0 {
			h.stepNote = "nothing delivered yet"
			break
		}
		h.deliver(h.delivered[int(op.Args[0])%len(h.delivered)])
	case opUnused:
		h.unused()
		h.stepEvent = h.undelivered[len(h.undelivered)-1]
	case opUnusedRange:
		h.unusedRange(op.unusedRangeLen())
		h.stepEvent = h.undelivered[len(h.undelivered)-1]
	case opPrincipal:
		h.principal(op.principalIsUser())
		h.stepEvent = h.undelivered[len(h.undelivered)-1]
	case opTimeoutPending:
		h.timeoutPending()
	case opCleanSkipped:
		h.cleanSkipped()
	case opCreateCache:
		h.createChannelCache(fuzzChannelNames[op.channelIndex()])
	case opFeedRead:
		h.feedRead(op.feedIndex(), op.feedLimit())
	case opFlush:
		h.flushCacheNotifications()
		h.checkNoLostWakes()
	case opStall, opNop:
		// opStall is RESERVED and opNop is what unknown opcodes decode to.
	}
}

// write allocates the next sequence for a document and queues the feed event for it.
func (h *fuzzHarness) write(docIndex int, mask uint8, extraSeq bool) {
	doc := h.docs[docIndex]
	if doc == nil {
		doc = &fuzzDoc{channels: channels.ChannelMap{}}
		h.docs[docIndex] = doc
	}

	// A write that wastes a sequence (a conflict) allocates it ahead of the one the document lands on.
	var unusedSeqs []uint64
	if extraSeq {
		unusedSeqs = append(unusedSeqs, h.allocSeq())
	}
	seq := h.allocSeq()

	doc.generation++
	revID := fmt.Sprintf("%d-%032x", doc.generation, seq)

	// Channels the document was in and no longer is get a removal entry at this sequence; channels it
	// left earlier keep their older removal, and channels it joins (or rejoins) become active again.
	wanted := channelsInMask(mask)
	for name, entry := range doc.channels {
		if entry == nil && !slices.Contains(wanted, name) {
			doc.channels[name] = &channels.ChannelRemoval{Seq: seq, Rev: channels.RevAndVersion{RevTreeID: revID}}
		}
	}
	for _, name := range wanted {
		doc.channels[name] = nil
	}

	// Mirrors how a write prunes and extends recent_sequences.
	if len(doc.recentSeqs) >= fuzzMaxRecentSequences {
		doc.recentSeqs = slices.Clone(doc.recentSeqs[len(doc.recentSeqs)-fuzzMinRecentSequences:])
	}
	doc.recentSeqs = append(doc.recentSeqs, unusedSeqs...)
	doc.recentSeqs = append(doc.recentSeqs, seq)
	slices.Sort(doc.recentSeqs)

	docID := fmt.Sprintf("doc%d", docIndex)
	rev := &fuzzRev{
		docIndex:   docIndex,
		docID:      docID,
		generation: doc.generation,
		seq:        seq,
		revID:      revID,
		channels:   cloneChannelMap(doc.channels),
		recentSeqs: slices.Clone(doc.recentSeqs),
		unusedSeqs: unusedSeqs,
	}
	h.model.revs[docIndex] = append(h.model.revs[docIndex], rev)
	h.model.seqs[seq] = fuzzSeqRecord{kind: eventDoc, rev: rev}
	for _, unusedSeq := range unusedSeqs {
		h.model.seqs[unusedSeq] = fuzzSeqRecord{kind: eventUnused, burnedBy: rev}
	}
	syncData := db.SyncData{
		RevAndVersion:   channels.RevAndVersion{RevTreeID: revID},
		Sequence:        seq,
		UnusedSequences: unusedSeqs,
		RecentSequences: slices.Clone(doc.recentSeqs),
		Channels:        cloneChannelMap(doc.channels),
		History:         db.RevTree{revID: &db.RevInfo{ID: revID, Channels: base.SetOf(wanted...)}},
		TimeSaved:       time.Now(),
	}
	h.undelivered = append(h.undelivered, &fuzzEvent{
		kind:    eventDoc,
		fromSeq: seq,
		toSeq:   seq,
		docID:   docID,
		rev:     rev,
		feed:    feedEventForTest(h.t, docID, h.env.collectionID, syncData),
	})
}

// cloneChannelMap copies a channel map so later writes can't change the sync data of an event that is
// still waiting to be delivered.
func cloneChannelMap(m channels.ChannelMap) channels.ChannelMap {
	out := make(channels.ChannelMap, len(m))
	for k, v := range m {
		if v != nil {
			removal := *v
			v = &removal
		}
		out[k] = v
	}
	return out
}

func (h *fuzzHarness) unused() {
	seq := h.allocSeq()
	h.model.seqs[seq] = fuzzSeqRecord{kind: eventUnused}
	key := h.env.dbContext.MetadataKeys.UnusedSeqKey(seq)
	h.undelivered = append(h.undelivered, &fuzzEvent{
		kind: eventUnused, fromSeq: seq, toSeq: seq, docID: key,
		feed: sgbucket.FeedEvent{Key: []byte(key)},
	})
}

func (h *fuzzHarness) unusedRange(n int) {
	from := h.nextSeq
	h.nextSeq += uint64(n)
	to := h.nextSeq - 1
	for seq := from; seq <= to; seq++ {
		h.model.seqs[seq] = fuzzSeqRecord{kind: eventUnusedRange, from: from, to: to}
	}
	key := h.env.dbContext.MetadataKeys.UnusedSeqRangeKey(from, to)
	h.undelivered = append(h.undelivered, &fuzzEvent{
		kind: eventUnusedRange, fromSeq: from, toSeq: to, docID: key,
		feed: sgbucket.FeedEvent{Key: []byte(key)},
	})
}

func (h *fuzzHarness) principal(isUser bool) {
	seq := h.allocSeq()
	h.principals++
	name := fmt.Sprintf("p%d", h.principals)
	prefix := "_user:"
	if !isUser {
		prefix = "_role:"
	}
	h.model.seqs[seq] = fuzzSeqRecord{kind: eventPrincipal, name: prefix + name}
	h.undelivered = append(h.undelivered, &fuzzEvent{
		kind: eventPrincipal, fromSeq: seq, toSeq: seq, docID: prefix + name, isUser: isUser,
		json: []byte(fmt.Sprintf(`{"name":%q,"sequence":%d}`, name, seq)),
	})
}

// deliverOne delivers the pick'th of the first window undelivered events, modelling vBucket interleave.
func (h *fuzzHarness) deliverOne(window, pick int) {
	if len(h.undelivered) == 0 {
		return
	}
	window = min(window, len(h.undelivered))
	idx := pick % window
	ev := h.undelivered[idx]
	h.undelivered = slices.Delete(h.undelivered, idx, idx+1)
	h.deliver(ev)
}

// withholdOldest moves the oldest undelivered event to the withheld list, so it arrives late or not at all.
func (h *fuzzHarness) withholdOldest() *fuzzEvent {
	ev := h.undelivered[0]
	h.withheld = append(h.withheld, ev)
	h.undelivered = h.undelivered[1:]
	return ev
}

// deliver hands an event to the cache the way the caching feed does.
//
// A document's revisions reach the cache in sequence order, since they come from one vBucket in CAS order, and DCP
// deduplicates a revision that a newer one has superseded before it was sent. An event for an older revision of a
// document whose newer revision has been delivered is therefore dropped, and its sequences are never delivered: they
// stay skipped until the cache abandons them.
func (h *fuzzHarness) deliver(ev *fuzzEvent) {
	if ev.kind == eventDoc {
		if newer := h.model.highestDelivered(ev.rev.docIndex); newer != nil && newer.seq > ev.rev.seq {
			h.stepEvent = ev
			h.stepNote = fmt.Sprintf("dropped %s@%d: superseded by @%d (DCP dedup)", ev.docID, ev.rev.seq, newer.seq)
			h.dropped = true
			return
		}
	}
	if ev.delivery == 0 {
		h.delivered = append(h.delivered, ev)
	}
	ev.delivery++
	h.stepEvent, h.stepDelivery = ev, ev.delivery
	h.pinLateLogs()
	h.resetSkippedRemoved()
	nextBefore, _, _ := h.cache.SequenceStateForTest(h.t, h.env.ctx)
	h.claimSequences(ev)
	if ev.kind == eventDoc {
		h.model.delivered[ev.rev.seq] = true
	}
	h.refreshAdvanceCandidates()

	received := channels.NewFeedTimestampFromNow()
	feed := ev.feed
	feed.TimeReceived = time.Now()
	switch ev.kind {
	case eventDoc:
		h.cache.DocChanged(feed, db.DocTypeDocument)
	case eventUnused:
		h.cache.DocChanged(feed, db.DocTypeUnusedSeq)
	case eventUnusedRange:
		h.cache.DocChanged(feed, db.DocTypeUnusedSeqRange)
	case eventPrincipal:
		h.cache.ProcessPrincipalDocForTest(h.t, h.env.ctx, ev.docID, ev.json, ev.isUser, received)
	}
	// Let the dispatch workers cache everything the delivery released before checking. Idle workers wait on the
	// dispatch queue, which is durably blocking, so this returns once every run is cached and retired.
	synctest.Wait()
	h.checkLateLog(ev)
	h.checkNoNeedlessWait(nextBefore)
}

func (h *fuzzHarness) createChannelCache(name string) {
	_, err := db.GetSingleChannelCacheForTest(h.t, h.env.ctx, h.channelCache, h.channelID(name))
	require.NoError(h.t, err)
	h.checkCacheExists(name, "creating it")
}

// feedRead has a feed read every channel it watches since where it last got to. This simulated feed is deliberately
// simple: it reads the stable sequence first, so a sequence the cache has not yet made stable is never reported to
// it, and entries beyond that are dropped to be read next time.
func (h *fuzzHarness) feedRead(feedIndex, limit int) {
	feed := h.feeds[feedIndex]
	next, stable, skipped := h.cache.SequenceStateForTest(h.t, h.env.ctx)
	for _, name := range feed.channels {
		since := feed.since[name]
		// Arm the query callback with the state just before this read, which viewOmittedState uses to decide whether
		// the view was the cache's only route to a revision. It is captured here because the callback runs inside
		// GetChanges and must not read the caches itself. Disarming afterwards makes any other query fail loudly.
		before, queries := h.snapshot(name), len(h.model.queries)
		h.armed = &fuzzQuery{nextSequence: next, skipped: skipped, cache: before}
		entries, err := h.channelCache.GetChanges(h.env.ctx, h.channelID(name), db.ChangesOptions{
			Since:      db.SequenceID{Seq: since},
			Limit:      limit,
			ChangesCtx: h.env.ctx,
		})
		h.armed = nil
		require.NoError(h.t, err)
		h.checkCacheExists(name, "a feed read")
		h.checkReadServedBy(name, since, limit, before, len(h.model.queries) > queries)
		if limit > 0 && len(entries) > limit {
			h.failf("feed %d read channel %s with limit %d and was given %d entries", feedIndex, name, limit, len(entries))
		}
		lastReturned := since
		for _, e := range entries {
			if e.Sequence <= since {
				h.failf("feed %d read channel %s since %d and was given %s", feedIndex, name, since, describeEntry(e))
			}
			lastReturned = e.Sequence
			if e.Sequence > stable {
				continue
			}
			feed.received = append(feed.received, fuzzReceived{
				channel: name, seq: e.Sequence, docID: e.DocID, revID: e.RevID, removed: e.IsRemoved(),
			})
		}
		// A read that returned a full limit may have left entries behind, so the feed can only move on as far as the
		// last entry it was given. If that entry is beyond the stable sequence, everything up to stable was in the
		// batch, since a read returns the entries after since in order.
		if limit > 0 && len(entries) == limit && lastReturned <= stable {
			feed.since[name] = max(since, lastReturned)
		} else {
			feed.since[name] = max(since, stable)
		}
	}
}

// runFuzzScript runs data against a fresh cache inside its own synctest bubble and returns the end state.
func runFuzzScript(t *testing.T, env *fuzzEnv, data []byte) fuzzResult {
	cfg, ops := decodeScript(data)
	var res fuzzResult
	synctest.Test(t, func(t *testing.T) {
		h := newFuzzHarness(t, env, cfg)
		h.start()
		// A failed check ends this goroutine without returning, which would leave the cache's background tasks
		// running and turn the failure into a bubble deadlock panic.
		defer h.stop()
		h.run(ops)
		h.stop()
		res = h.result()
	})
	return res
}

func fuzzSeeds() map[string][]byte {
	cfg := func(c *fuzzConfig) {
		c.PendingMaxNum = 10
		c.ChannelMaxLen = 5
		c.FeedMasks = [fuzzNumFeeds]uint8{chanMask("A"), chanMask("A", "B"), chanMask("C", "D", "E"), chanMask("B", "E")}
	}
	return map[string][]byte{
		"abandonedDuringTimeouts": abandonedDuringTimeoutsSeed(180),
		"cascadeOverCapacity":     cascadeOverCapacitySeed(),
		// The first write is withheld until the others wait in pending behind it. Its arrival releases all three in
		// one hold, a run each at the smallest limits, and the duplicates that follow release nothing.
		"lateArrivalThenDuplicates": newScriptBuilder().config(cfg).
			Write(0, chanMask("A"), false).Write(1, chanMask("B"), false).Write(2, chanMask("A"), false).
			Withhold().Deliver(1).Deliver(1).DeliverLate().Flush().Duplicate(0).Flush().Duplicate(0).Flush().Bytes(),
		// As above, but an unused range arrives after the cascade instead of the duplicates.
		"lateArrivalThenUnusedRange": newScriptBuilder().config(cfg).
			Write(0, chanMask("A"), false).Write(1, chanMask("B"), false).Write(2, chanMask("A"), false).UnusedRange(2).
			Withhold().Deliver(1).Deliver(1).DeliverLate().Flush().Deliver(1).Flush().Bytes(),
		// An unused range arriving after it was skipped releases nothing, so the hold dispatches an empty run, which
		// still has to wake request_plus waiters.
		"skippedRangeOnly": newScriptBuilder().config(cfg).
			UnusedRange(3).Write(0, chanMask("A"), false).Withhold().Deliver(1).TimeoutPending().Flush().
			DeliverLate().Flush().Bytes(),
		// As above, but with writes behind the range, which the background release frees by skipping the range before
		// it arrives.
		"skippedRangeBehindWrites": newScriptBuilder().config(cfg).
			UnusedRange(3).Write(0, chanMask("A"), false).Write(1, chanMask("B"), false).Write(2, chanMask("A"), false).
			Withhold().Deliver(1).Deliver(1).Deliver(1).TimeoutPending().Flush().DeliverLate().Flush().Bytes(),
		// An unused sequence that waits in pending, and later one delivered twice, must not wake request_plus waiters:
		// the unused key is notified when an unused sequence becomes readable, not when it arrives.
		"unusedBufferedThenDuplicated": newScriptBuilder().config(cfg).
			Unused().Unused().DeliverAt(2, 1).Flush().Deliver(1).Flush().Duplicate(1).Flush().Bytes(),
		"inOrderWrites": newScriptBuilder().config(cfg).
			Write(0, chanMask("A"), false).Deliver(1).
			Write(1, chanMask("A", "B"), false).Deliver(1).
			Write(0, chanMask("B"), true).Deliver(2).Deliver(1).
			FeedRead(0).FeedRead(1).Flush().Bytes(),
		"withheldThenLate": newScriptBuilder().config(cfg).
			Write(0, chanMask("A"), false).Write(1, chanMask("A"), false).Write(2, chanMask("B"), false).
			Withhold().Deliver(1).Deliver(1).TimeoutPending().
			DeliverLate().CreateCache(0).FeedRead(0).CleanSkipped().Bytes(),
		"unusedRangeOverWithheld": newScriptBuilder().config(cfg).
			Write(0, chanMask("A"), false).Write(1, chanMask("B"), false).Write(2, chanMask("A"), false).
			Withhold().Withhold().UnusedRange(2).Deliver(1).Deliver(1).Deliver(1).
			TimeoutPending().DeliverLate().DeliverLate().Flush().Bytes(),
		"principalAndDuplicates": newScriptBuilder().config(cfg).config(func(c *fuzzConfig) { c.Flags |= 1 }).
			Principal(true).Write(0, chanMask("A", "C"), false).Unused().Principal(false).
			DeliverAt(4, 2).Deliver(1).Deliver(1).Deliver(1).Duplicate(0).Duplicate(1).Duplicate(2).
			Write(0, chanMask("C"), true).Deliver(1).Duplicate(3).TimeoutPending().Bytes(),
		// A cache created after a write backfills from the bucket view, which shows only each document's latest write.
		"backfillAfterRewrite": newScriptBuilder().config(cfg).
			Write(0, chanMask("B"), false).Deliver(1).Write(0, chanMask("B", "C"), false).
			FeedRead(2).Write(0, chanMask("C"), false).Deliver(1).Deliver(1).CreateCache(1).FeedRead(1).FeedRead(3).Bytes(),
		// A sequence abandoned by the skipped-list cleanup, then its own late arrival and a later revision of the same
		// document.
		"abandonedThenRewritten": newScriptBuilder().config(cfg).config(func(c *fuzzConfig) { c.Flags |= 1 }).
			Write(0, chanMask("A", "B"), false).Write(1, chanMask("A"), false).
			Withhold().Deliver(1).TimeoutPending().CleanSkipped().DeliverLate().
			Write(0, chanMask("B"), false).Deliver(1).FeedRead(0).FeedRead(1).Bytes(),
		// A document leaves a channel at a sequence that is skipped, and the cache replays it from a later revision.
		"lateRemovalReplay": newScriptBuilder().config(cfg).config(func(c *fuzzConfig) { c.Flags |= 1 }).
			CreateCache(0).CreateCache(1).CreateCache(2).
			Write(0, chanMask("A"), false).Write(0, chanMask("B"), false).Write(1, chanMask("A"), false).Write(2, chanMask("B"), false).
			Withhold().Withhold().Deliver(1).Deliver(1).TimeoutPending().
			Write(0, chanMask("C"), false).Deliver(1).FeedRead(0).FeedRead(1).DeliverLate().DeliverLate().FeedRead(0).FeedRead(1).Bytes(),
		// The document's own skipped sequence arrives, into caches that already exist.
		"lateOwnSequence": newScriptBuilder().config(cfg).config(func(c *fuzzConfig) { c.Flags |= 1 }).
			CreateCache(0).CreateCache(1).Write(0, chanMask("A", "B"), false).Write(1, chanMask("A"), false).Write(2, chanMask("B"), false).
			Withhold().Deliver(1).Deliver(1).TimeoutPending().FeedRead(0).DeliverLate().FeedRead(0).FeedRead(1).Bytes(),
		// More late arrivals in one channel than the channel cache's maximum length, so the late log hits its cap.
		"lateLogCap": newScriptBuilder().config(cfg).config(func(c *fuzzConfig) { c.ChannelMaxLen = 3 }).
			CreateCache(0).
			Write(0, chanMask("A"), false).Write(1, chanMask("A"), false).Write(2, chanMask("A"), false).
			Write(3, chanMask("A"), false).Write(4, chanMask("A"), false).Write(5, chanMask("A"), false).
			Withhold().Withhold().Withhold().Withhold().Withhold().Deliver(1).TimeoutPending().
			DeliverLate().DeliverLate().DeliverLate().DeliverLate().DeliverLate().FeedRead(0).Bytes(),
		// A revision skipped when the channel cache is created is not in the backfill, since the view shows only the
		// document's rewrite (sequence 5, beyond the cache's validFrom), and must still reach the cache when it
		// arrives late.
		"lateIntoBackfilledCache": newScriptBuilder().config(cfg).
			Write(0, chanMask("A"), false).Write(1, chanMask("A"), false).Write(2, chanMask("A"), false).
			Write(3, chanMask("B"), false).Write(0, chanMask("A"), false).
			Withhold().Deliver(1).Deliver(1).TimeoutPending().CreateCache(0).FeedRead(0).DeliverLate().FeedRead(0).Bytes(),
		// The same, but the first revision was processed before the cache existed, so the backfill is its only route
		// and its absence from the cache is expected.
		"processedBeforeBackfill": newScriptBuilder().config(cfg).
			Write(0, chanMask("A"), false).Write(1, chanMask("A"), false).Write(2, chanMask("A"), false).
			Write(3, chanMask("B"), false).Write(0, chanMask("A"), false).
			Deliver(1).Deliver(1).Deliver(1).CreateCache(0).FeedRead(0).Deliver(1).Deliver(1).FeedRead(0).Bytes(),
		// Delivering the first event processes its unused sequence, which flushes an overdue pending entry and skips the
		// document's own sequence just before the delivery processes it as a late arrival.
		"skipDuringDelivery": newScriptBuilder().config(cfg).config(func(c *fuzzConfig) { c.Flags |= 1 }).
			Write(0, chanMask("E"), true).TimeoutPending().Write(1, chanMask("E"), false).
			Withhold().Deliver(1).TimeoutPending().DeliverLate().Bytes(),
		// The same flush also skips a sequence that no delivery brings in, which stays skipped.
		"skipDuringDeliveryPartial": newScriptBuilder().config(cfg).config(func(c *fuzzConfig) { c.Flags |= 1 }).
			Write(0, chanMask("E"), true).Write(2, chanMask("E"), false).Write(1, chanMask("E"), false).TimeoutPending().
			Withhold().Withhold().Deliver(1).TimeoutPending().DeliverLate().Bytes(),
		// The flush that skips the document's own sequence also skips older sequences that the same delivery then
		// replays from recent_sequences, as unused sequences.
		"skipReplayDuringDelivery": newScriptBuilder().config(cfg).config(func(c *fuzzConfig) { c.PendingMaxNum = 3 }).
			Unused().Write(0, chanMask("E"), false).Unused().Unused().Write(0, chanMask("E"), false).
			Unused().Unused().Unused().Unused().Write(0, chanMask("E"), true).
			Withhold().Withhold().Withhold().Withhold().Withhold().Withhold().Bytes(),
		// The same, but the document left channel E at one of the replayed sequences, so its replay is a removal that
		// reaches the late logs of E and "*".
		"skipRemovalReplayDuringDelivery": newScriptBuilder().config(cfg).config(func(c *fuzzConfig) { c.PendingMaxNum = 3; c.Flags |= 1 }).
			CreateCache(4).
			Unused().Write(0, chanMask("E"), false).Unused().Unused().Write(0, chanMask("D"), false).
			Unused().Unused().Unused().Unused().Write(0, chanMask("D"), true).
			Withhold().Withhold().Withhold().Withhold().Withhold().Withhold().Bytes(),
		// Each notify site releases a document that was waiting for an earlier sequence, so its channels must be
		// notified by whichever event closed the gap.
		"notifyPrincipalReleasesPending": newScriptBuilder().config(cfg).
			Principal(true).Write(0, chanMask("A", "B"), false).Withhold().Deliver(1).DeliverLate().Flush().Bytes(),
		"notifyUnusedReleasesPending": newScriptBuilder().config(cfg).
			Unused().Write(0, chanMask("A"), false).Withhold().Deliver(1).DeliverLate().Flush().Bytes(),
		"notifyRangeReleasesPending": newScriptBuilder().config(cfg).
			UnusedRange(2).Write(0, chanMask("B"), false).Withhold().Deliver(1).DeliverLate().Flush().Bytes(),
		"notifySingleRangeReleasesPending": newScriptBuilder().config(cfg).
			UnusedRange(1).Write(0, chanMask("C"), false).Withhold().Deliver(1).DeliverLate().Flush().Bytes(),
		// A pending document is released by the cache's own background task, which has no event to notify from.
		"notifyBackgroundRelease": newScriptBuilder().config(cfg).
			Write(0, chanMask("A"), false).Write(1, chanMask("B"), false).Withhold().Deliver(1).TimeoutPending().Flush().Bytes(),
		// An unused range that is skipped and then arrives late is removed from the skipped list as a whole.
		"unusedRangeSkippedThenLate": newScriptBuilder().config(cfg).
			UnusedRange(2).Write(0, chanMask("A"), false).Withhold().Deliver(1).TimeoutPending().DeliverLate().Bytes(),
		// An event redelivered while its first copy is still waiting in the pending buffer is ignored.
		"duplicateOfPendingSequence": newScriptBuilder().config(cfg).
			Write(0, chanMask("A"), false).Write(1, chanMask("A"), false).Withhold().Deliver(1).Duplicate(0).DeliverLate().Bytes(),
		// Two copies of one unused range are pending, so popping the first finds the same start behind it.
		"duplicateRangePending": newScriptBuilder().config(cfg).
			Write(0, chanMask("A"), false).UnusedRange(3).Withhold().Deliver(1).Duplicate(0).DeliverLate().Bytes(),
		// A late entry below a channel cache's validFrom is not cached, since the cache was created after it was skipped.
		"lateBelowValidFrom": newScriptBuilder().config(cfg).
			Write(0, chanMask("A"), false).Write(1, chanMask("A"), false).Withhold().Deliver(1).TimeoutPending().
			CreateCache(0).DeliverLate().Bytes(),
		// A late revision replaces the document's older entry, which sits directly before its place in the log.
		"lateReplacesAdjacentEntry": newScriptBuilder().config(cfg).CreateCache(0).
			Write(0, chanMask("A"), false).Write(0, chanMask("A"), false).Write(1, chanMask("A"), false).Write(2, chanMask("A"), false).
			Deliver(1).Withhold().Deliver(1).Deliver(1).TimeoutPending().DeliverLate().Bytes(),
		// A late revision replaces the document's older entry, with another entry between them.
		"lateReplacesEntryAcrossOthers": newScriptBuilder().config(cfg).CreateCache(0).
			Write(0, chanMask("A"), false).Write(1, chanMask("A"), false).Write(0, chanMask("A"), false).
			Write(2, chanMask("A"), false).Write(3, chanMask("A"), false).
			Deliver(1).Deliver(1).Withhold().Deliver(1).Deliver(1).TimeoutPending().DeliverLate().Bytes(),
		// A feed reading below a cache that already holds entries backfills them in front, until the cache is full.
		"backfillStopsAtCapacity": newScriptBuilder().config(cfg).
			Write(0, chanMask("A"), false).Write(1, chanMask("A"), false).Write(2, chanMask("A"), false).
			Write(3, chanMask("A"), false).Write(4, chanMask("A"), false).
			Deliver(1).Deliver(1).Deliver(1).Deliver(1).Deliver(1).CreateCache(0).
			Write(5, chanMask("A"), false).Write(6, chanMask("A"), false).Deliver(1).Deliver(1).FeedRead(0).FeedRead(0).Bytes(),
		// An empty cache backfilling more rows than it can hold keeps only the newest.
		"backfillExceedsEmptyCache": newScriptBuilder().config(cfg).
			Write(0, chanMask("A"), false).Write(1, chanMask("A"), false).Write(2, chanMask("A"), false).
			Write(3, chanMask("A"), false).Write(4, chanMask("A"), false).Write(5, chanMask("A"), false).Write(6, chanMask("A"), false).
			Deliver(1).Deliver(1).Deliver(1).Deliver(1).Deliver(1).Deliver(1).Deliver(1).CreateCache(0).FeedRead(0).Bytes(),
		// The same with room for everything the view returns.
		"backfillFitsInCache": newScriptBuilder().config(cfg).
			Write(0, chanMask("A"), false).Write(1, chanMask("A"), false).Deliver(1).Deliver(1).CreateCache(0).
			Write(2, chanMask("A"), false).Deliver(1).FeedRead(0).Bytes(),
		// A late log entry is dropped once it is older than the late log's age, even with a listener on it.
		"lateLogAgesOut": newScriptBuilder().config(cfg).CreateCache(0).
			Write(0, chanMask("A"), false).Write(1, chanMask("A"), false).Withhold().Deliver(1).TimeoutPending().
			DeliverLate().CleanSkipped().Bytes(),
		// Entries age out of a channel cache, raising its validFrom, and a feed then reads below it and backfills.
		"ageOutThenBackfill": newScriptBuilder().config(cfg).config(func(c *fuzzConfig) { c.ChannelMaxLen = 6; c.ChannelMinLen = 2 }).
			CreateCache(0).
			Write(0, chanMask("A"), false).Write(1, chanMask("A"), false).Write(2, chanMask("A"), false).Write(3, chanMask("A"), false).
			Deliver(1).Deliver(1).Deliver(1).Deliver(1).FeedRead(0).CleanSkipped().FeedRead(1).Bytes(),
		// A limited read of a cache created late hits its limit inside the view query, so the backfill is only valid to
		// the last row and is not cached.
		"limitHitInQuery": newScriptBuilder().config(cfg).
			Write(0, chanMask("A"), false).Write(1, chanMask("A"), false).Write(2, chanMask("A"), false).Write(3, chanMask("A"), false).
			Deliver(1).Deliver(1).Deliver(1).Deliver(1).CreateCache(0).Write(4, chanMask("A"), false).Deliver(1).
			FeedReadLimit(0, 2).FeedReadLimit(0, 2).FeedRead(0).Bytes(),
		// The query returns fewer rows than the limit, so the limit is reached among the cache's own entries.
		"limitHitInCache": newScriptBuilder().config(cfg).
			Write(0, chanMask("A"), false).Deliver(1).CreateCache(0).
			Write(1, chanMask("A"), false).Write(2, chanMask("A"), false).Write(3, chanMask("A"), false).
			Deliver(1).Deliver(1).Deliver(1).FeedReadLimit(0, 3).FeedRead(0).Bytes(),
		// The cache is full, so a limited read that backfills has no room to prepend what the view returned.
		"limitedBackfillCacheFull": newScriptBuilder().config(cfg).config(func(c *fuzzConfig) { c.ChannelMaxLen = 3 }).
			Write(0, chanMask("A"), false).Deliver(1).CreateCache(0).
			Write(1, chanMask("A"), false).Write(2, chanMask("A"), false).Write(3, chanMask("A"), false).
			Deliver(1).Deliver(1).Deliver(1).FeedReadLimit(0, 2).FeedRead(0).Bytes(),
		// A rewritten document's older sequence never arrives, since DCP deduplicates it, and the revision that supersedes it
		// replays it from recent_sequences just as nextSequence is waiting for it.
		"replayAtNextSequence": newScriptBuilder().config(cfg).
			Write(0, chanMask("A"), false).Write(0, chanMask("A"), false).Withhold().Deliver(1).Bytes(),
		// A document in no channel at all still has a sequence to cache.
		"writeInNoChannel": newScriptBuilder().config(cfg).
			Write(0, chanMask(), false).Deliver(1).Bytes(),
		// The age-based prune runs over a channel cache that holds nothing.
		"ageSweepOfEmptyCache": newScriptBuilder().config(cfg).config(func(c *fuzzConfig) { c.ChannelMinLen = 2 }).
			CreateCache(0).CleanSkipped().Write(0, chanMask("A"), false).Deliver(1).Bytes(),
		// A limited read asks for more entries than the cache holds.
		"limitAboveCachedCount": newScriptBuilder().config(cfg).
			Write(0, chanMask("A"), false).Deliver(1).FeedReadLimit(0, 5).FeedReadLimit(0, 5).Bytes(),
		// The end-of-run feed reads start below a cache's validFrom and the view has nothing in range, so the answer is the
		// cache alone.
		"backfillFindsNothing": newScriptBuilder().config(cfg).
			Unused().Deliver(1).Unused().CreateCache(0).Write(0, chanMask("A"), false).Bytes(),
		// The view returns only a document the cache already holds, so the backfill adds nothing.
		"backfillAddsNothing": newScriptBuilder().config(cfg).
			Write(0, chanMask("A"), false).Deliver(1).CreateCache(0).Write(0, chanMask("A"), false).Deliver(1).FeedRead(0).Bytes(),
		// An unused range is released while a later document is already pending behind a gap, and must not extend over
		// the gap's sequence, which is another document's.
		"unusedRangeBeforeGap": newScriptBuilder().config(cfg).CreateCache(0).
			Write(0, chanMask("A"), false).UnusedRange(2).Write(1, chanMask("A"), false).Write(2, chanMask("B"), false).
			Withhold().Deliver(1).Withhold().Deliver(1).DeliverLate().Bytes(),
		// A late revision takes the place of the document's older entry beyond other entries, and the cache then prunes by
		// length from the front, which relies on the log staying in sequence order.
		"lateReplacementThenPrune": newScriptBuilder().config(cfg).CreateCache(0).
			Write(0, chanMask("A"), false).Write(1, chanMask("A"), false).Write(0, chanMask("A"), false).
			Write(2, chanMask("A"), false).Write(3, chanMask("A"), false).Write(4, chanMask("A"), false).Write(5, chanMask("A"), false).
			Deliver(1).Deliver(1).Withhold().Deliver(1).Deliver(1).TimeoutPending().DeliverLate().
			Deliver(1).Deliver(1).Bytes(),
		// A cache that has pruned entries by length and by age forgets those documents, so a feed's backfill from the view
		// can add them back.
		"lengthPruneThenBackfill": newScriptBuilder().config(cfg).config(func(c *fuzzConfig) { c.PendingMaxNum = 3; c.ChannelMaxLen = 3; c.ChannelMinLen = 2 }).
			Write(1, chanMask("A"), false).Write(4, chanMask("A"), false).Write(2, chanMask("A"), false).Write(0, chanMask("A"), false).
			Deliver(1).DeliverAt(3, 2).Deliver(1).FeedRead(0).Write(4, chanMask("A"), false).CleanSkipped().FeedRead(1).Bytes(),
		// A cache created by a feed read prunes by length from the front while an older document is still skipped. The prune
		// forgets exactly the entries it removes, and the late arrival then lands consistently with the cache's validFrom.
		"lengthPruneThenLateArrival": newScriptBuilder().config(cfg).config(func(c *fuzzConfig) { c.PendingMaxNum = 3; c.ChannelMaxLen = 3 }).
			Write(1, chanMask("A"), false).Write(0, chanMask("A"), false).Write(2, chanMask("A"), false).Write(0, chanMask("A"), false).
			Deliver(1).Deliver(1).Withhold().FeedRead(0).Write(0, chanMask("A"), true).Write(7, chanMask("A"), false).Bytes(),
		// Found by fuzzing: one delivery adds late sequences from two runs to the same late log, with one worker, so the
		// late log check must find them in ticket order.
		"lateAddsFromTwoRunsOneWorker": newScriptBuilder().
			config(func(c *fuzzConfig) {
				c.RunSize = 17
				c.TrackerCapacity = 8
				c.ChannelMaxLen = 15
				c.Flags = 49
				c.FeedMasks = [fuzzNumFeeds]uint8{16, 16, 16, 16}
				c.ChannelMinLen = 48
				c.Spare = [5]uint8{48, 48, 48, 48, 48}
			}).
			add(opWrite, 48, 49, 48).add(opWrite, 48, 48, 48).add(opWrite, 48, 48, 48).add(opWrite, 48, 48, 48).
			add(opWrite, 48, 48, 48).Duplicate(48).Withhold().Unused().DeliverAt(5, 4).TimeoutPending().add(opNop).
			DeliverAt(8, 6).Bytes(),
	}
}

// abandonedDuringTimeoutsSeed skips a sequence and then lets the cache's own cleanup task abandon it while the
// harness only sleeps through pending timeouts: the task ticks every half of the skipped max wait, so it needs the
// skip to age past that wait, which takes timeouts*fuzzPendingSeqMaxWait of fake time.
func abandonedDuringTimeoutsSeed(timeouts int) []byte {
	b := newScriptBuilder().config(func(c *fuzzConfig) { c.PendingMaxNum = 10; c.Flags |= 1 }).
		Write(0, chanMask("E"), false).Unused().Withhold().Deliver(1)
	for range timeouts {
		b.TimeoutPending()
	}
	return b.DeliverLate().Bytes()
}

// cascadeOverCapacitySeed withholds the first of a run of writes until the rest wait in pending, so its late arrival
// releases a cascade four times what the tracker can hold in flight, cut into many runs in one hold. A later delivery
// and the background release follow it.
func cascadeOverCapacitySeed() []byte {
	const numWrites = 17
	b := newScriptBuilder().config(func(c *fuzzConfig) {
		c.RunSize = 2
		c.TrackerCapacity = 2
		c.PendingMaxNum = numWrites + 3 // nothing is skipped for want of room in pending
		c.ChannelMaxLen = 20
		c.FeedMasks = [fuzzNumFeeds]uint8{chanMask("A"), chanMask("A", "B"), chanMask("C", "D", "E"), chanMask("B", "E")}
	})
	for i := range numWrites {
		b.Write(i%fuzzNumDocs, chanMask(fuzzChannelNames[i%fuzzNumChans]), false)
	}
	b.Withhold()
	for range numWrites - 1 {
		b.Deliver(1)
	}
	return b.DeliverLate().Flush().FeedRead(0).
		Write(0, chanMask("A"), false).Deliver(1).Flush().FeedRead(1).
		TimeoutPending().Flush().FeedRead(2).Bytes()
}

// FuzzChangeCacheDispatch feeds arbitrary scripts to a real change cache. It checks that the cache neither
// panics, hangs nor races, and that what it holds and reports agrees with the simulated bucket: see
// change_cache_fuzz_check_test.go for the properties.
func FuzzChangeCacheDispatch(f *testing.F) {
	base.SetUpTestLogging(f, base.LevelWarn, base.KeyAll)
	env := newFuzzEnv(f)
	for _, seed := range fuzzSeeds() {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		runFuzzScript(t, env, data)
	})
}

func TestFuzzScriptRoundTrip(t *testing.T) {
	b := newScriptBuilder().config(func(c *fuzzConfig) {
		c.Consumers = 5
		c.RunSize = 32
		c.TrackerCapacity = 8
		c.PendingMaxNum = 50
		c.ChannelMaxLen = 3
		c.Flags = 0xF1 // unused flag bits must survive
		c.FeedMasks = [fuzzNumFeeds]uint8{1, 31, 6, 0}
		c.ChannelMinLen = 9
		c.Spare = [5]uint8{1, 2, 3, 4, 255}
	}).Write(7, chanMask("A", "E"), true).Deliver(8).DeliverAt(3, 31).Withhold().DeliverLate().Duplicate(200).
		Unused().UnusedRange(8).Principal(false).TimeoutPending().CleanSkipped().CreateCache(4).
		FeedRead(3).FeedReadLimit(2, 63).Flush().Stall(6)

	cfg, ops := decodeScript(b.Bytes())
	assert.Equal(t, b.cfg, cfg)
	assert.Equal(t, b.ops, ops)
	assert.Equal(t, b.Bytes(), (&scriptBuilder{cfg: cfg, ops: ops}).Bytes())

	// Every seed round-trips too.
	for name, seed := range fuzzSeeds() {
		cfg, ops := decodeScript(seed)
		assert.Equal(t, seed, (&scriptBuilder{cfg: cfg, ops: ops}).Bytes(), name)
	}
}

func TestFuzzScriptDecodeTotal(t *testing.T) {
	for _, data := range [][]byte{nil, {}, {0}, make([]byte, fuzzHeaderLen-1), make([]byte, fuzzHeaderLen),
		append(make([]byte, fuzzHeaderLen), byte(opWrite)),                // operands cut short
		append(make([]byte, fuzzHeaderLen), 0xFF, 0xFF, 0xFF, 0xFF, 0xFF), // unknown opcodes
	} {
		assert.NotPanics(t, func() { decodeScript(data) })
	}

	r := rand.New(rand.NewPCG(1, 2))
	for range 2000 {
		data := randomScriptBytes(r, int(r.UintN(1024)))
		cfg, ops := decodeScript(data)
		assert.LessOrEqual(t, len(ops), fuzzMaxOps)
		assert.GreaterOrEqual(t, cfg.PendingMaxNum, 3)
		assert.LessOrEqual(t, cfg.PendingMaxNum, 50)
		assert.GreaterOrEqual(t, cfg.ChannelMaxLen, 3)
		assert.LessOrEqual(t, cfg.ChannelMaxLen, 20)
	}

	// A script is capped at fuzzMaxOps however long the input is.
	long := append(make([]byte, fuzzHeaderLen), slices.Repeat([]byte{byte(opWithhold)}, 3*fuzzMaxOps)...)
	_, ops := decodeScript(long)
	assert.Len(t, ops, fuzzMaxOps)
}

// TestFuzzHarnessDeterministic runs every named seed twice and checks the runs agree. Most seeds leave the run size and
// tracker capacity at their smallest, where every entry is a run of its own and tickets wrap the tracker constantly,
// so each also runs with the largest limits, which no seed's script can fill: that keeps covering the scenario the
// seed was written for as production runs it, with each release cut into few runs.
func TestFuzzHarnessDeterministic(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelWarn, base.KeyAll)
	env := newFuzzEnv(t)
	for name, seed := range fuzzSeeds() {
		cfg, ops := decodeScript(seed)
		unlimited := (&scriptBuilder{cfg: cfg.withLargestLimits(), ops: ops}).Bytes()
		for variant, script := range map[string][]byte{"seedLimits": seed, "unlimited": unlimited} {
			t.Run(name+"/"+variant, func(t *testing.T) {
				first := runFuzzScript(t, env, script)
				second := runFuzzScript(t, env, script)
				assert.Equal(t, first, second)
				assert.NotEmpty(t, first.Notifications, "a seed script should cache something")
			})
		}
	}
}

// TestFuzzWorkerCountMatches is T1: a script must leave the cache in the same state with one dispatch worker as with
// eight. Comparing the outcomes catches a difference only concurrency can make (an entry missing, a notification or
// feed entry lost or doubled) even where no single check pins it.
func TestFuzzWorkerCountMatches(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelWarn, base.KeyAll)
	env := newFuzzEnv(t)
	for name, seed := range fuzzSeeds() {
		cfg, ops := decodeScript(seed)
		for variant, limits := range map[string]fuzzConfig{"seedLimits": cfg, "unlimited": cfg.withLargestLimits()} {
			t.Run(name+"/"+variant, func(t *testing.T) {
				one, eight := limits, limits
				one.Consumers, eight.Consumers = 1, 8
				withOne := runFuzzScript(t, env, (&scriptBuilder{cfg: one, ops: ops}).Bytes())
				withEight := runFuzzScript(t, env, (&scriptBuilder{cfg: eight, ops: ops}).Bytes())
				assert.Equal(t, withOne, withEight)
			})
		}
	}
}

func TestFuzzBuilderRender(t *testing.T) {
	script := newScriptBuilder().config(func(c *fuzzConfig) { c.PendingMaxNum = 10; c.Flags = 1 }).
		Write(0, chanMask("B", "C"), true).Write(1, 0, false).Deliver(2).DeliverAt(6, 3).Withhold().Unused().
		Principal(false).CreateCache(4).FeedRead(2).TimeoutPending().
		add(opWrite, 48, 48, 49). // operands the builder's decoded API cannot express
		add(opUnusedRange, 12).
		add(opNop)
	cfg, ops := decodeScript(script.Bytes())
	expected := `newScriptBuilder().
	config(func(c *fuzzConfig) { c.PendingMaxNum = 10; c.Flags = 1 }).
	Write(0, chanMask("B", "C"), true).
	Write(1, chanMask(), false).
	Deliver(2).
	DeliverAt(6, 3).
	Withhold().
	Unused().
	Principal(false).
	CreateCache(4).
	FeedRead(2).
	TimeoutPending().
	add(opWrite, 48, 48, 49).
	add(opUnusedRange, 12).
	add(opNop).
	Bytes()`
	assert.Equal(t, expected, renderBuilder(cfg, ops))
	assert.Equal(t, renderBuilder(cfg, ops), renderBuilder(decodeScript(script.Bytes())))
}

// TestFuzzBuilderRoundTrip checks that the calls renderBuilder prints rebuild the script they came from, byte for
// byte, including operands the decoded builder API cannot express. The text and the call it stands for are produced
// together, so applying the calls tests what the text says.
func TestFuzzBuilderRoundTrip(t *testing.T) {
	check := func(name string, data []byte) {
		cfg, ops := decodeScript(data)
		rebuilt := newScriptBuilder()
		for _, step := range builderSteps(cfg, ops) {
			step.apply(rebuilt)
		}
		assert.Equal(t, (&scriptBuilder{cfg: cfg, ops: ops}).Bytes(), rebuilt.Bytes(), name)
	}
	for name, seed := range fuzzSeeds() {
		check(name, seed)
	}
	r := rand.New(rand.NewPCG(3, 4))
	for i := range 500 {
		check(fmt.Sprintf("random %d", i), randomScriptBytes(r, int(r.UintN(200))))
	}
}

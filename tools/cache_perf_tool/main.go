// Copyright 2025-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

package main // main.go

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"runtime"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/channels"
	"github.com/couchbase/sync_gateway/db"
	"github.com/couchbase/sync_gateway/db/dispatchtracker"
	"github.com/couchbaselabs/rosmar"
	"github.com/felixge/fgprof"
)

var numGoroutines atomic.Int32

const (
	processEntry = "processEntry"
	dcp          = "dcp"

	generatorTemplate = "template"
	generatorMarshal  = "marshal"
)

func main() {
	mode := flag.String("mode", processEntry, "Mode for the tool to run in, either dcp or processEntry.")
	nodes := flag.Int("sgwNodes", 1, "Number of sgw nodes to abstract. NOTE only relevant for processEntry mode.")
	batchSize := flag.Int("batchSize", 10, "Batch size for the sequence allocator.")
	timeToRun := flag.Duration("duration", 5*time.Minute, "Duration to run the test for in minutes. Examples:  3m for 3 minutes, 30s for 30 seconds etc")
	delays := flag.String("writeDelay", "0", "Delay between writes in milliseconds. Must be entered in format <delayMS>,<delayMS>,<delayMS>.")
	profileInterval := flag.Duration("profileInterval", 0*time.Second, "Interval for profiling to be triggered on, example 10s would be every 10 seconds.")
	numChannelsPerDoc := flag.Int("numChannels", 1, "Number of channels to create per document.")
	totalNumberOfChans := flag.Int("totalNumberOfChans", 1, "Total number of channels to create in the system.")
	numOfChangesFeeds := flag.Int("numChangesFeeds", 0, "Number of changes feeds to create. Used only for DCP mode.")
	channelsPerClient := flag.Int("channelsPerClient", 0, "Number of channels per client to wait on. Used only for DCP mode.")
	rapidUpdateDocs := flag.Bool("rapidUpdateDocs", false, "Have documents rapidly updated (use of recent sequences). Used only for DCP mode.")
	numDCPWorkers := flag.Int("numDCPWorkers", 8, "Number of DCP workers to create. Default is 8. Used only for DCP mode.")
	writerGoroutines := flag.Int("writerGoroutines", 0, "Number of goroutines to drive the data vBuckets from, each writing to a round-robin share. 0 (the default) starts one writer goroutine per vBucket. Fewer writers remove generator-side contention so the cache, not the generator, is measured, but they also reduce arrival disorder, so only compare runs at the same value. Requires -writeDelay 0. Used only for DCP mode.")
	numVBuckets := flag.Int("numVBuckets", 1024, "Number of vBuckets (1-1024). Used only for DCP mode. This sizes the DCP client AND the set of vBuckets the generator writes to, so runs with different values are not comparable with each other. With -writerGoroutines 0 the generator starts one writer goroutine per vBucket, so this is also the offered write concurrency; otherwise -writerGoroutines sets the writer count. Writer starts are staggered by 100ms before -duration begins: numVBuckets*100ms with one writer per vBucket, writerGoroutines*100ms otherwise. Default is 1024.")
	starChannel := flag.Bool("starChannel", false, "Activate the \"*\" channel cache, so every change is also inserted into that one cache, as it is in production when any user with \"*\" access has a feed open. Off by default, which leaves the star cache inactive and never inserted into.")
	starChannelFeeds := flag.Int("starChannelFeeds", 0, "Number of changes feeds watching only the \"*\" channel, reading the star cache on every wake. Implies -starChannel. Used only for DCP mode.")
	generator := flag.String("generator", generatorTemplate, "How DCP mode builds each document's _sync: \""+generatorTemplate+"\" fills per-write values into pre-marshalled templates, allocating only the value the feed receives; \""+generatorMarshal+"\" marshals every document from scratch. The marshal generator's garbage is collected in the same process as the cache, so it lowers measured throughput; use it to measure what templates save.")
	dispatchWorkers := flag.Int("dispatchWorkers", 0, "Number of change cache dispatch workers, which add released sequences to the channel caches. 0 (the default) keeps the cache's default.")
	trackerCapacity := flag.Uint64("trackerCapacity", 0, fmt.Sprintf("Change cache tracker capacity, in runs of sequences in flight between ordering and the channel caches. A power of two no larger than %d; values below the production minimum of %d are allowed, so the tracker fills under modest load. 0 (the default) sizes it as production does.", dispatchtracker.MaxCapacity, dispatchtracker.MinCapacity))
	slowRunEvery := flag.Uint64("slowRunEvery", 0, "Make every Nth dispatch run wait -slowRunDelay before it is cached, standing in for a slow channel cache insert. 0 (the default) slows none.")
	slowRunDelay := flag.Duration("slowRunDelay", 50*time.Millisecond, "How long each run picked by -slowRunEvery waits before it is cached.")
	loadStepAfter := flag.Duration("loadStepAfter", 0, "Once the writers are running, write flat out for this long, then pause every writer for -loadStepDelay before each write, so the offered write rate drops. 0 (the default) keeps writing flat out. Requires -writeDelay 0. Used only for DCP mode.")
	loadStepDelay := flag.Duration("loadStepDelay", 10*time.Millisecond, "The pause each writer takes before every write after -loadStepAfter.")
	dispatchStatsFile := flag.String("dispatchStatsFile", "", "Write a per-second CSV of change cache dispatch, backpressure, skipped-sequence and GC stats to this file. Empty (the default) writes none.")
	flag.Parse()

	if *nodes < 1 {
		log.Fatalf("Invalid number of nodes: %d", *nodes)
	}
	if *numOfChangesFeeds < 0 {
		log.Fatalf("Invalid number of changes feeds: %d", *numOfChangesFeeds)
	}
	if *batchSize < 1 || *batchSize > 10 {
		log.Fatalf("Invalid batch size: %d", *batchSize)
	}
	if *timeToRun < 1 {
		log.Fatalf("Invalid duration: %d", *timeToRun)
	}
	if *numChannelsPerDoc < 0 {
		log.Fatalf("Invalid number of channels: %d", *numChannelsPerDoc)
	}
	if profileInterval.Seconds() != 0 && *profileInterval >= *timeToRun {
		log.Fatalf("Invalid profile interval: %d, must be less than the duration of test: %d", *profileInterval, *timeToRun)
	}
	// 0 is allowed for both channel flags: it gives a no-channel-cache baseline (documents cached with
	// no channel population to write into), which isolates the rest of the write path. The check that
	// matters is that the system has at least as many channels as each document is assigned to,
	// otherwise the generator wraps and silently assigns fewer channels per document than requested.
	if *totalNumberOfChans < 0 || (*numChannelsPerDoc > 0 && *totalNumberOfChans < *numChannelsPerDoc) {
		log.Fatalf("Invalid total number of channels: %d (must be >= 0, and >= numChannels=%d)", *totalNumberOfChans, *numChannelsPerDoc)
	}
	if *channelsPerClient < 0 {
		log.Fatalf("Invalid number of channels per client: %d", *channelsPerClient)
	}
	if *numDCPWorkers < 1 {
		log.Fatalf("Invalid number of DCP workers: %d", *numDCPWorkers)
	}
	// Bounded rather than just >0: the value is cast to uint16 for the DCP client, so anything above
	// 65535 wraps - and a value wrapping to 0 makes the client fall back to reading the vBucket count
	// off the bucket, which is a zero-value struct here and panics. 1024 is the real ceiling.
	if *numVBuckets < 1 || *numVBuckets > 1024 {
		log.Fatalf("Invalid number of vBuckets: %d, must be in [1,1024]", *numVBuckets)
	}

	delayList, err := extractDelays(*delays, *mode)
	if err != nil {
		return
	}
	// need to have a delay for each node defined so we have variable write throughput
	if len(delayList) != *nodes && *mode == processEntry {
		log.Printf("invalid number of delays, number of input delays should match number of nodes: "+
			"Delays=%d and number of nodes=%d", len(delayList), *nodes)
		return
	}
	if *generator != generatorTemplate && *generator != generatorMarshal {
		log.Fatalf("Invalid generator: %q, must be %q or %q", *generator, generatorTemplate, generatorMarshal)
	}
	if *starChannelFeeds < 0 {
		log.Fatalf("Invalid number of star channel feeds: %d", *starChannelFeeds)
	}
	if *starChannelFeeds > 0 && *mode != dcp {
		log.Fatalf("-starChannelFeeds is only supported in %s mode", dcp)
	}
	// Fatal rather than ignored: a run that silently fell back to one writer per vBucket would measure a
	// different workload from the one requested.
	if *writerGoroutines < 0 {
		log.Fatalf("Invalid number of writer goroutines: %d", *writerGoroutines)
	}
	if *writerGoroutines > 0 {
		if *mode != dcp {
			log.Fatalf("-writerGoroutines is only supported in %s mode", dcp)
		}
		for _, d := range delayList {
			if d != 0 {
				log.Fatalf("-writerGoroutines requires -writeDelay 0 for every vBucket, got %v", delayList)
			}
		}
	}

	if *dispatchWorkers < 0 {
		log.Fatalf("Invalid number of dispatch workers: %d", *dispatchWorkers)
	}
	// The production minimum doesn't apply, so pressure runs can fill the tracker, but the maximum does: the tracker
	// and the dispatch queue are both allocated at this size.
	if *trackerCapacity != 0 && (*trackerCapacity&(*trackerCapacity-1) != 0 || *trackerCapacity > dispatchtracker.MaxCapacity) {
		log.Fatalf("Invalid tracker capacity: %d, must be a power of two no larger than %d", *trackerCapacity, dispatchtracker.MaxCapacity)
	}
	if *loadStepAfter < 0 || *loadStepDelay < 0 || *slowRunDelay < 0 {
		log.Fatalf("Invalid load step or slow run duration: -loadStepAfter=%v -loadStepDelay=%v -slowRunDelay=%v", *loadStepAfter, *loadStepDelay, *slowRunDelay)
	}
	if *loadStepAfter > 0 {
		if *mode != dcp {
			log.Fatalf("-loadStepAfter is only supported in %s mode", dcp)
		}
		// The load step pauses the flat-out writers; a writer with its own delay doesn't take the pause, and would
		// keep its rate across the step.
		for _, d := range delayList {
			if d != 0 {
				log.Fatalf("-loadStepAfter requires -writeDelay 0 for every vBucket, got %v", delayList)
			}
		}
	}

	parentCtx := context.Background()
	ctx, cancelFunc := context.WithCancelCause(parentCtx)

	// Need a bucket type for creating the database context
	var walrusBucket *rosmar.Bucket
	bucketName := "cacheTest" + "rosmar_"
	url := rosmar.InMemoryURL
	walrusBucket, err = rosmar.OpenBucket(url, bucketName, rosmar.CreateOrOpen)
	if err != nil {
		log.Fatalf("Error opening walrus bucket: %v", err)
	}
	defer walrusBucket.Close(parentCtx)

	if profileInterval.Seconds() > 1 {
		// start CPU profiling here
		cpuProfBuf := bytes.Buffer{}
		err = pprof.StartCPUProfile(&cpuProfBuf)
		if err != nil {
			log.Printf("Error starting CPU profile: %v", err)
			return
		}
		defer func() {
			pprof.StopCPUProfile()
			cpuProfileBuffer, err := io.ReadAll(&cpuProfBuf)
			if err != nil {
				log.Printf("error reading cpuProfBuf: %v", err)
				return
			}
			err = os.WriteFile("cpu.prof", cpuProfileBuffer, os.ModePerm)
			if err != nil {
				log.Printf("error writing cpu profile to file: %v", err)
				return
			}
		}()
		fileName := fmt.Sprintf("fprof-%s.prof", time.Now().Format(time.RFC3339))
		fProfBuf := bytes.Buffer{}
		stopFn := fgprof.Start(&fProfBuf, fgprof.FormatPprof)
		defer func() {
			err := stopFn()
			if err != nil {
				log.Printf("Error stopping fprof profile: %v", err)
				return
			}
			err = os.WriteFile(fileName, fProfBuf.Bytes(), os.ModePerm)
			if err != nil {
				log.Printf("Error writing fprof profile to file: %v", err)
				return
			}
		}()
		go heapProfiling(ctx, *profileInterval)
		go mutexProfiling(ctx, *profileInterval)
		go blockProfiling(ctx, *profileInterval)
		go goroutineProfiling(ctx, *profileInterval)
	}

	// new syncSeqMock to be used for the sequence allocator
	seqAllocator := newSyncSeq()
	_ = seqAllocator.nextBatch(1) // init atomic on syncSeqMock to 1

	var t *testing.T
	cacheOpts := db.DefaultCacheOptions()
	if *dispatchWorkers > 0 {
		cacheOpts.DispatchWorkers = *dispatchWorkers
	}
	dbContext, err := db.NewDatabaseContext(ctx, "db", walrusBucket, false, db.DatabaseContextOptions{
		Scopes: map[string]db.ScopeOptions{
			base.DefaultScope: {
				Collections: map[string]db.CollectionOptions{
					base.DefaultCollection: {},
				},
			},
		},
		CacheOptions: &cacheOpts,
	})
	if err != nil {
		log.Printf("Error creating database context: %v", err)
		return
	}
	defer dbContext.Close(ctx)

	// stats goroutine
	go csvStats(ctx, dbContext)

	if *dispatchStatsFile != "" {
		go dispatchStats(ctx, dbContext, *dispatchStatsFile)
	}

	// init change cache and unlock mutex for the test
	dbContext.StartChangeCacheWithDispatchOptions(t, parentCtx, db.ChangeCacheDispatchOptions{
		TrackerCapacity: *trackerCapacity,
		RunHook:         slowRunHook(*slowRunEvery, *slowRunDelay),
	})

	// init channels
	for i := 0; i < *totalNumberOfChans; i++ {
		chanName := "test-" + strconv.Itoa(i)
		err = dbContext.InitChannel(ctx, t, chanName)
		if err != nil {
			log.Printf("Error initializing channel %s: %v", chanName, err)
			return
		}
	}

	// The star cache only receives entries once it is active, and nothing else in the tool activates it.
	// Activated here, alongside the test-N caches, so it is active before the first write.
	if *starChannel || *starChannelFeeds > 0 {
		err = dbContext.InitChannel(ctx, t, channels.UserStarChannel)
		if err != nil {
			log.Printf("Error initializing channel %s: %v", channels.UserStarChannel, err)
			return
		}
	}

	// build change waiters (spoofing running changes feeds)
	if *numOfChangesFeeds > 0 && *mode == dcp {
		go startChanges(ctx, t, dbContext, *channelsPerClient, *numOfChangesFeeds, *totalNumberOfChans)
	}
	if *starChannelFeeds > 0 {
		go startStarFeeds(ctx, t, dbContext, *starChannelFeeds)
	}

	// mode selection logic
	if *mode == dcp {
		bucket := &base.GocbV2Bucket{}
		// setup dcp generator object and create fake dcp client
		seqAlloc := newSequenceAllocator(*batchSize, seqAllocator)
		dcpGen := &dcpDataGen{seqAlloc: seqAlloc, delays: delayList, dbCtx: dbContext, numChannelsPerDoc: *numChannelsPerDoc,
			numTotalChannels: *totalNumberOfChans, simRapidUpdate: *rapidUpdateDocs, numVBuckets: *numVBuckets,
			writerGoroutines: *writerGoroutines}
		if *generator == generatorTemplate {
			dcpGen.templates, err = newSyncTemplates(dcpGen)
			if err != nil {
				log.Printf("Error building _sync templates: %v", err)
				return
			}
		}
		mutationListener := dbContext.GetMutationListener(t)
		cacheFeedStatsMap := dbContext.DbStats.Database().CacheFeedMapStats
		client, err := createDCPClient(t, ctx, bucket, mutationListener.ProcessFeedEvent, cacheFeedStatsMap.Map, *numDCPWorkers, uint16(*numVBuckets))
		if err != nil {
			log.Printf("Error creating DCP client: %v", err)
			return
		}
		dcpGen.client = client

		// create vBucket mutations. This blocks until every writer is running - the writers are staggered
		// by 100ms each (~100s by default, see vBucketCreation), and
		// only then does the -duration timer below start.
		dcpGen.vBucketCreation(ctx)
		runThroughput.markGeneratorReady()
		if *loadStepAfter > 0 {
			time.AfterFunc(*loadStepAfter, func() {
				log.Printf("Load step: writers now pause %v before each write", *loadStepDelay)
				dcpGen.throttle.Store(int64(*loadStepDelay))
			})
		}
	} else if *mode == processEntry {
		p := &processEntryGen{t: t, dbCtx: dbContext, delays: delayList, seqAlloc: seqAllocator, numNodes: *nodes,
			batchSize: *batchSize, numChansPerDoc: *numChannelsPerDoc, totalChans: *totalNumberOfChans}
		// create new sgw node abstraction and spawn write goroutines
		p.spawnDocCreationGoroutine(ctx)
		runThroughput.markGeneratorReady()
	} else {
		log.Printf("Invalid mode: %s", *mode)
		return
	}
	defer printEndofTestStatsFile(ctx, dbContext)

	// duration of test logic
	time.Sleep(*timeToRun)
	cancelFunc(errors.New("test duration complete"))
	// A feed parked in ChangeWaiter.Wait does not observe ctx, and with the writers stopped nothing else
	// would wake it, so it would never exit or merge its counters into the totals. Waking every waiter
	// lets each one see the cancelled ctx and return. The key only needs to be non-empty.
	dbContext.GetMutationListener(t).NotifyCheckForTermination(parentCtx, base.SetOf("cache_perf_tool_shutdown"))

	workerFunc := func() (shouldRetry bool, err error, val any) {
		return numGoroutines.Load() != int32(0), nil, val
	}
	err, _ = base.RetryLoop(parentCtx, "wait for writing goroutines to stop", workerFunc, base.CreateSleeperFunc(500, 100))
	if err != nil {
		log.Printf("Error waiting for stat value (%d) to reach 0: %v", numGoroutines.Load(), err)
	}

}

func startChanges(ctx context.Context, t *testing.T, dbContext *db.DatabaseContext, clientChans int, numClients int, totalSystemChannels int) {
	mutationListener := dbContext.GetMutationListener(t)
	chanIDList := make([]channels.ID, 0, clientChans)
	chanCount := 0
	var chanID channels.ID
	for range numClients {
		for range clientChans { // create clientChans number of channels for each change waiter
			if chanCount == totalSystemChannels {
				chanCount = 0 // reset channel count so we don't go over system channels count
			}
			chanID = channels.NewID("test-"+strconv.Itoa(chanCount), base.DefaultCollectionID)
			chanIDList = append(chanIDList, chanID)
			chanCount++
		}
		chans, err := channels.SetOf(chanIDList...)
		if err != nil {
			log.Printf("Error creating channel set: %v", err)
			return
		}
		chanIDList = make([]channels.ID, 0, clientChans) // overwrite the list for next client
		waiter := mutationListener.NewWaiterWithChannels(chans, nil, true)
		go runFeed(ctx, t, dbContext, waiter, chans, &feedTotals)
	}
}

// startStarFeeds starts numFeeds simulated changes feeds that each watch only the "*" channel, the way
// an admin or all-channels user's feed does. They read the star cache on every wake, so they add
// read-side contention on the one cache every change is inserted into. Their counters are kept apart
// from the per-channel feeds' so the two kinds of feed can be compared.
func startStarFeeds(ctx context.Context, t *testing.T, dbContext *db.DatabaseContext, numFeeds int) {
	mutationListener := dbContext.GetMutationListener(t)
	chans := channels.SetOfNoValidate(channels.NewID(channels.UserStarChannel, base.DefaultCollectionID))
	for range numFeeds {
		waiter := mutationListener.NewWaiterWithChannels(chans, nil, true)
		go runFeed(ctx, t, dbContext, waiter, chans, &starFeedTotals)
	}
}

// runFeed simulates one changes feed: wait for a notification on any watched channel, then read each
// watched channel's cache from where this feed last read it. It runs until ctx is cancelled and merges
// its counters into totals on exit.
func runFeed(ctx context.Context, t *testing.T, dbContext *db.DatabaseContext, wait *db.ChangeWaiter, chanMap channels.Set, totals *feedTotalsAccumulator) {
	numGoroutines.Add(1)
	defer numGoroutines.Add(-1)
	var counters feedCounters
	defer totals.merge(&counters)
	// Per-feed cursor: remember the last sequence each watched channel has been read up to, so each
	// wake reads only the delta (like a real changes feed passing `since`), not the whole channel log.
	sinceByChan := make(map[channels.ID]uint64, len(chanMap))
	for ctx.Err() == nil {
		num := wait.Wait(ctx)
		if num == db.WaiterClosed {
			return
		} else if num == db.WaiterHasChanges {
			counters.wakes++
			readAny := false
			// get cached changes for map, simulating changes feeds actually using the channel cache
			for id := range chanMap {
				changes, err := dbContext.GetCachedChangesSince(t, ctx, id, sinceByChan[id])
				if err != nil {
					log.Printf("Error getting cached changes: %v", err)
					return
				}
				if n := len(changes); n > 0 {
					sinceByChan[id] = changes[n-1].Sequence
					counters.entriesRead += int64(n)
					counters.newestAgeNs += changes[n-1].TimeReceived.Since()
					counters.nonEmptyReads++
					readAny = true
				}
			}
			if readAny {
				counters.wakesWithData++
			}
		}
	}
}

// steadyWindowSecs is the trailing window the steady-state throughput figure is taken over. 300s is
// long enough to average out the notify cadence and short enough to exclude the writer ramp (~100s by
// default), during which throughput is still climbing and would drag the whole-run average down.
const steadyWindowSecs = 300

// throughputSample is one reading of the cumulative cached-sequence counter, taken at the same
// moment as (and carrying the same values as) a row of the per-second stderr CSV.
type throughputSample struct {
	unixSec int64
	count   int64
	// cachingTimeNs is DCPCachingTime at the same moment, so the mean caching time over any window is
	// the change in cachingTimeNs over the change in count.
	cachingTimeNs int64
}

// runThroughput accumulates the per-second series csvStats already reads, so the end-of-run summary
// can state sequences cached per second directly instead of every consumer re-deriving it from the
// CSV. One sample per second, so the memory cost is negligible even for a multi-hour run.
var runThroughput throughputSeries

type throughputSeries struct {
	lock sync.Mutex
	// samples is the per-second series, oldest first.
	samples []throughputSample
	// readyUnixSec is when the write generator reached full offered load; samples before it are
	// excluded from the steady-state window. In DCP mode the writers are started 100ms apart, so by
	// default (one writer for each of 1024 vBuckets) the run spends its first ~100s ramping - and that
	// ramp happens BEFORE the -duration timer starts, which is exactly the trap this guards: without
	// it, a run given a -duration shorter than the steady window would report a steady figure that
	// silently averages in the ramp.
	readyUnixSec int64
}

// markGeneratorReady records that every writer is now running, so the steady-state window can start
// from here rather than from the first sample.
func (s *throughputSeries) markGeneratorReady() {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.readyUnixSec = time.Now().Unix()
}

func (s *throughputSeries) record(unixSec int64, count int64, cachingTimeNs int64) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.samples = append(s.samples, throughputSample{unixSec: unixSec, count: count, cachingTimeNs: cachingTimeNs})
}

// rates returns sequences cached per second over the whole sampled run, and over the steady-state
// window: the last windowSecs, never reaching back past the point the generator came up to full
// load. window is the length of that steady window as actually measured - shorter than windowSecs
// when the run did not last that long after ramp, and 0 when the run was too short to give a steady
// window at all, in which case steady is 0 too rather than a ramp-contaminated number.
func (s *throughputSeries) rates(windowSecs int64) (overall, steady float64, window int64) {
	s.lock.Lock()
	defer s.lock.Unlock()

	n := len(s.samples)
	if n < 2 {
		return 0, 0, 0
	}
	first, last := s.samples[0], s.samples[n-1]
	if last.unixSec > first.unixSec {
		overall = float64(last.count-first.count) / float64(last.unixSec-first.unixSec)
	}

	if start, ok := s._steadyBounds(windowSecs); ok {
		window = last.unixSec - start.unixSec
		steady = float64(last.count-start.count) / float64(window)
	}
	return overall, steady, window
}

// steadyAvgCachingTimeMs is the mean time to cache one sequence over the same steady window rates
// uses. Unlike avg_time_per_seq_ms, which averages over the whole run, it excludes the ramp and earlier
// parts of the run, so it reflects the run's steady state. 0 when there is no steady window.
func (s *throughputSeries) steadyAvgCachingTimeMs(windowSecs int64) float64 {
	s.lock.Lock()
	defer s.lock.Unlock()
	start, ok := s._steadyBounds(windowSecs)
	if !ok {
		return 0
	}
	last := s.samples[len(s.samples)-1]
	return avgCachingTimeMs(last.cachingTimeNs-start.cachingTimeNs, last.count-start.count)
}

// _steadyBounds returns the first sample of the steady window: the last windowSecs of the run, never
// reaching back past the point the generator came up to full load. ok is false when the run was too
// short after ramp to give a window at all. The caller must hold s.lock.
func (s *throughputSeries) _steadyBounds(windowSecs int64) (start throughputSample, ok bool) {
	n := len(s.samples)
	if n < 2 {
		return throughputSample{}, false
	}
	last := s.samples[n-1]
	cutoff := max(last.unixSec-windowSecs, s.readyUnixSec)
	// Walk back to the earliest sample still inside the window.
	for i := n - 1; i >= 0 && s.samples[i].unixSec >= cutoff; i-- {
		start = s.samples[i]
		ok = true
	}
	return start, ok && last.unixSec > start.unixSec
}

// avgCachingTimeMs is the running mean time to cache one sequence, in ms - DCPCachingTime and
// DCPCachingCount are both accumulated at the same point in dispatchRun, so they cover the same
// entries. Guarded so a run that has not cached anything yet reports 0 rather than NaN, which would
// otherwise land in the CSV.
func avgCachingTimeMs(timeNano, count int64) float64 {
	if count <= 0 {
		return 0
	}
	return (float64(timeNano) / float64(count)) / 1e6
}

func printEndofTestStatsFile(ctx context.Context, dbContext *db.DatabaseContext) {
	// Print the csv file to stdout
	dbContext.UpdateCalculatedStats(ctx)
	dbStats := dbContext.DbStats
	// calculate here avg time to cache seq in ms
	count := dbStats.Database().DCPCachingCount.Value()
	timeNano := dbStats.Database().DCPCachingTime.Value()
	avgTimeMs := avgCachingTimeMs(timeNano, count)
	timeMS := timeNano / 1e6

	_, _ = fmt.Fprintf(os.Stdout, "timestamp,")
	_, _ = fmt.Fprintf(os.Stdout, "high_seq_feed,")
	_, _ = fmt.Fprintf(os.Stdout, "pending_seq_len,")
	_, _ = fmt.Fprintf(os.Stdout, "high_seq_stable,")
	_, _ = fmt.Fprintf(os.Stdout, "current_skipped_seq_count,")
	_, _ = fmt.Fprintf(os.Stdout, "num_skipped_seqs,")
	_, _ = fmt.Fprintf(os.Stdout, "skipped_sequence_skip_list_nodes,")
	_, _ = fmt.Fprintf(os.Stdout, "dcp_caching_count,")
	_, _ = fmt.Fprintf(os.Stdout, "dcp_caching_time,")
	_, _ = fmt.Fprintf(os.Stdout, "avg_time_per_seq_ms")
	_, _ = fmt.Fprintf(os.Stdout, "\n")

	// print end of run stats
	_, _ = fmt.Fprintf(os.Stdout, "%d,", time.Now().Unix())
	_, _ = fmt.Fprintf(os.Stdout, "%d,", dbStats.Database().HighSeqFeed.Value())
	_, _ = fmt.Fprintf(os.Stdout, "%d,", dbStats.Cache().PendingSeqLen.Value())
	_, _ = fmt.Fprintf(os.Stdout, "%d,", dbStats.Cache().HighSeqStable.Value())
	_, _ = fmt.Fprintf(os.Stdout, "%d,", dbStats.Cache().NumCurrentSeqsSkipped.Value())
	_, _ = fmt.Fprintf(os.Stdout, "%d,", dbStats.Cache().NumSkippedSeqs.Value())
	_, _ = fmt.Fprintf(os.Stdout, "%d,", dbStats.Cache().SkippedSequenceSkiplistNodes.Value())
	_, _ = fmt.Fprintf(os.Stdout, "%d,", count)
	_, _ = fmt.Fprintf(os.Stdout, "%d,", timeMS)
	_, _ = fmt.Fprintf(os.Stdout, "%f", avgTimeMs)
	_, _ = fmt.Fprintf(os.Stdout, "\n")

	// Sequences cached per second, on their own labelled lines so this can be parsed straight out of
	// the summary rather than re-derived from the per-second CSV. Both rates are computed from that
	// same series, so they agree with it exactly.
	//
	// These count sequences that were CACHED, which is narrower than sequences processed:
	// DCPCachingCount is incremented in dispatchRun (db/change_cache_dispatch.go), which skips
	// UnusedSequence and IsPrincipal entries, so a sequence only lands here if it reached the
	// channel dispatch. The deduplicated sequences a -rapidUpdateDocs event replays via
	// RecentSequences are marked UnusedSequence unless they are channel removals, so they are ordered
	// but never cached, and do not appear in these rates. seqs_per_event below reports that fan-out.
	//
	//   - _overall covers every sample of the run, so it INCLUDES the writer ramp (~100s by default)
	//     during which throughput is still climbing. Use it only for whole-run accounting.
	//   - _steady covers the last steadyWindowSecs of post-ramp run and is the figure to compare
	//     between runs.
	//   - _steady_window_secs is the window that was actually measured. It is less than
	//     steadyWindowSecs when the run did not last that long after ramp; if it is 0 the run was too
	//     short to give a steady window at all and _steady is 0 rather than a ramp-blended number.
	overallRate, steadyRate, steadyWindow := runThroughput.rates(steadyWindowSecs)
	_, _ = fmt.Fprintf(os.Stdout, "seqs_cached_per_sec_overall,%f\n", overallRate)
	_, _ = fmt.Fprintf(os.Stdout, "seqs_cached_per_sec_steady,%f\n", steadyRate)
	_, _ = fmt.Fprintf(os.Stdout, "seqs_cached_per_sec_steady_window_secs,%d\n", steadyWindow)

	// B5 amplification, as two ratios against DCPReceivedCount (one per DCP event delivered to
	// DocChanged). Labelled lines again, so the positional per-second CSV recipe is undisturbed.
	//
	//   - seqs_per_event is the processEntry fan-out per event, taken from HighSeqFeed: the highest
	//     sequence processEntry has seen. The generator allocates sequences contiguously from 1 and
	//     every allocated sequence is delivered - as a document's own sequence, or in its
	//     RecentSequences - so that high-water mark is the number of sequences the feed carried.
	//     Expect 1.0 without -rapidUpdateDocs and ~3.0 with it (half the events carry 5 sequences).
	//   - seqs_cached_per_event uses DCPCachingCount, so it counts only the sequences that became
	//     real channel-cache entries, and stays at 1.0 under -rapidUpdateDocs. The gap between the two
	//     ratios is the point: the amplified calls are cheap unused-sequence ordering ops that skip
	//     the channel dispatch entirely.
	//
	// Both are 0 in processEntry mode, which bypasses DCP delivery so DCPReceivedCount stays 0.
	received := dbStats.Database().DCPReceivedCount.Value()
	var seqsPerEvent, seqsCachedPerEvent float64
	if received > 0 {
		seqsPerEvent = float64(dbStats.Database().HighSeqFeed.Value()) / float64(received)
		seqsCachedPerEvent = float64(count) / float64(received)
	}
	_, _ = fmt.Fprintf(os.Stdout, "dcp_received_count,%d\n", received)
	_, _ = fmt.Fprintf(os.Stdout, "seqs_per_event,%f\n", seqsPerEvent)
	_, _ = fmt.Fprintf(os.Stdout, "seqs_cached_per_event,%f\n", seqsCachedPerEvent)

	// The mean time to cache a sequence over the steady window, alongside avg_time_per_seq_ms above,
	// which is the mean over the whole run, ramp included.
	_, _ = fmt.Fprintf(os.Stdout, "avg_time_per_seq_ms_steady,%f\n", runThroughput.steadyAvgCachingTimeMs(steadyWindowSecs))

	printFeedTotals(os.Stdout)

	// How often, and for how long in total, ordering waited for room in the change cache's tracker: the backpressure
	// a run put on the caching feed.
	_, _ = fmt.Fprintf(os.Stdout, "dispatch_admission_waits,%d\n", dbStats.Cache().DispatchAdmissionWaits.Value())
	_, _ = fmt.Fprintf(os.Stdout, "dispatch_admission_wait_time_ms,%d\n", dbStats.Cache().DispatchAdmissionWaitTime.Value()/int64(time.Millisecond))
}

func csvStats(ctx context.Context, dbContext *db.DatabaseContext) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	numGoroutines.Add(1)
	defer numGoroutines.Add(-1)
	_, _ = fmt.Fprintf(os.Stderr, "timestamp,")
	_, _ = fmt.Fprintf(os.Stderr, "high_seq_feed,")
	_, _ = fmt.Fprintf(os.Stderr, "pending_seq_len,")
	_, _ = fmt.Fprintf(os.Stderr, "high_seq_stable,")
	_, _ = fmt.Fprintf(os.Stderr, "current_skipped_seq_count,")
	_, _ = fmt.Fprintf(os.Stderr, "num_skipped_seqs,")
	_, _ = fmt.Fprintf(os.Stderr, "skipped_sequence_skip_list_nodes,")
	_, _ = fmt.Fprintf(os.Stderr, "dcp_caching_count,")
	_, _ = fmt.Fprintf(os.Stderr, "dcp_caching_time,")
	_, _ = fmt.Fprintf(os.Stderr, "avg_time_per_seq_ms")
	_, _ = fmt.Fprintf(os.Stderr, "\n")

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			dbContext.UpdateCalculatedStats(ctx)
			dbStats := dbContext.DbStats
			// calculate here avg time to cache seq in ms
			count := dbStats.Database().DCPCachingCount.Value()
			timeNano := dbStats.Database().DCPCachingTime.Value()
			avgTimeMs := avgCachingTimeMs(timeNano, count)
			timeMS := timeNano / 1e6
			now := time.Now().Unix()
			// Keep the series for the end-of-run seqs-cached-per-second lines, using the same timestamp
			// and counter value printed below so the summary and the CSV cannot disagree.
			runThroughput.record(now, count, timeNano)
			_, _ = fmt.Fprintf(os.Stderr, "%d,", now)
			_, _ = fmt.Fprintf(os.Stderr, "%d,", dbStats.Database().HighSeqFeed.Value())
			_, _ = fmt.Fprintf(os.Stderr, "%d,", dbStats.Cache().PendingSeqLen.Value())
			_, _ = fmt.Fprintf(os.Stderr, "%d,", dbStats.Cache().HighSeqStable.Value())
			_, _ = fmt.Fprintf(os.Stderr, "%d,", dbStats.Cache().NumCurrentSeqsSkipped.Value())
			_, _ = fmt.Fprintf(os.Stderr, "%d,", dbStats.Cache().NumSkippedSeqs.Value())
			_, _ = fmt.Fprintf(os.Stderr, "%d,", dbStats.Cache().SkippedSequenceSkiplistNodes.Value())
			_, _ = fmt.Fprintf(os.Stderr, "%d,", count)
			_, _ = fmt.Fprintf(os.Stderr, "%d,", timeMS)
			_, _ = fmt.Fprintf(os.Stderr, "%f", avgTimeMs)
			_, _ = fmt.Fprintf(os.Stderr, "\n")
		}
	}
}

func extractDelays(delayStr string, mode string) ([]time.Duration, error) {
	var delays []time.Duration
	if delayStr == "" {
		return delays, nil
	}
	delayList := strings.SplitSeq(delayStr, ",")
	for delay := range delayList {
		delayInt, err := strconv.Atoi(delay)
		if err != nil {
			log.Printf("Error parsing delay: %v", err)
			return nil, err
		}
		if delayInt < 0 {
			log.Printf("Invalid delay: %d, you can have a minimum delay of 0ms", delayInt)
			return nil, fmt.Errorf("invalid delay")
		}
		if mode == processEntry {
			if delayInt > 150 {
				log.Printf("Invalid delay: %d, you can have a max delay of 150ms and minimum delay of 0ms", delayInt)
				return nil, fmt.Errorf("invalid delay")
			}
		}
		delays = append(delays, time.Duration(delayInt)*time.Millisecond)
	}
	return delays, nil
}

func heapProfiling(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	numGoroutines.Add(1)
	defer numGoroutines.Add(-1)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fileName := fmt.Sprintf("heap-%s.prof", time.Now().Format(time.RFC3339))
			heapProfBuf := bytes.Buffer{}
			err := pprof.WriteHeapProfile(&heapProfBuf)
			if err != nil {
				log.Printf("Error writing heap profile: %v", err)
				return
			}

			err = os.WriteFile(fileName, heapProfBuf.Bytes(), os.ModePerm)
			if err != nil {
				log.Printf("Error writing heap profile to file: %v", err)
				return
			}
		}
	}
}

func mutexProfiling(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	numGoroutines.Add(1)
	defer numGoroutines.Add(-1)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fileName := fmt.Sprintf("mutex-%s.prof", time.Now().Format(time.RFC3339))
			mutexProfBuf := bytes.Buffer{}
			runtime.SetMutexProfileFraction(1)
			time.Sleep(interval)
			err := pprof.Lookup("mutex").WriteTo(&mutexProfBuf, 0)
			if err != nil {
				log.Printf("Error writing mutex profile: %v", err)
				return
			}
			runtime.SetMutexProfileFraction(0)
			err = os.WriteFile(fileName, mutexProfBuf.Bytes(), os.ModePerm)
			if err != nil {
				log.Printf("Error writing mutex profile to file: %v", err)
				return
			}
		}
	}
}

func blockProfiling(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	numGoroutines.Add(1)
	defer numGoroutines.Add(-1)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fileName := fmt.Sprintf("block-%s.prof", time.Now().Format(time.RFC3339))
			blockProfBuf := bytes.Buffer{}
			runtime.SetBlockProfileRate(1)
			time.Sleep(interval)
			err := pprof.Lookup("block").WriteTo(&blockProfBuf, 0)
			if err != nil {
				log.Printf("Error writing block profile: %v", err)
				return
			}
			runtime.SetBlockProfileRate(0)

			err = os.WriteFile(fileName, blockProfBuf.Bytes(), os.ModePerm)
			if err != nil {
				log.Printf("Error writing block profile to file: %v", err)
				return
			}
		}
	}
}

func goroutineProfiling(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	numGoroutines.Add(1)
	defer numGoroutines.Add(-1)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fileName := fmt.Sprintf("goroutine-%s.prof", time.Now().Format(time.RFC3339))
			goroutineProfBuf := bytes.Buffer{}
			err := pprof.Lookup("goroutine").WriteTo(&goroutineProfBuf, 1)
			if err != nil {
				log.Printf("Error writing goroutine profile: %v", err)
				return
			}

			err = os.WriteFile(fileName, goroutineProfBuf.Bytes(), os.ModePerm)
			if err != nil {
				log.Printf("Error writing goroutine profile to file: %v", err)
				return
			}
		}
	}
}

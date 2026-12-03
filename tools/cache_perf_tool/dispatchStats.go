/*
Copyright 2026-Present Couchbase, Inc.

Use of this software is governed by the Business Source License included in
the file licenses/BSL-Couchbase.txt.  As of the Change Date specified in that
file, in accordance with the Business Source License, use of this software will
be governed by the Apache License, Version 2.0, included in the file
licenses/APL2.txt.
*/

package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"runtime"
	"strings"
	"time"

	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/db"
)

// dispatchStatsColumns are the columns of the -dispatchStatsFile CSV, one row per second. They cover what the pressure
// runs look at: how fast sequences are cached, how far caching is behind ordering and why (runs in flight, the
// queue, the head run's age, busy workers, waits for tracker room), whether ordering is falling back on skips and
// late arrivals, and what memory and GC are doing.
var dispatchStatsColumns = []string{
	"timestamp",
	"dcp_received_count",
	"dcp_caching_count",
	"high_seq_feed",
	"high_seq_cached",
	"high_seq_stable",
	"pending_seq_len",
	"current_skipped_seq_count",
	"num_skipped_seqs",
	"num_entries_in_late_feed",
	"dispatch_runs_in_flight",
	"dispatch_queue_depth",
	"dispatch_watermark_lag",
	"dispatch_head_age_ms",
	"dispatch_workers_busy",
	"dispatch_admission_waits",
	"dispatch_admission_wait_time_ms",
	"heap_alloc_mb",
	"num_gc",
	"gc_pause_total_ms",
}

// writeDispatchStatsHeader writes the -dispatchStatsFile header line.
func writeDispatchStatsHeader(w io.Writer) error {
	_, err := fmt.Fprintln(w, strings.Join(dispatchStatsColumns, ","))
	return err
}

// writeDispatchStatsRow writes one -dispatchStatsFile row from stats the caller has just refreshed.
func writeDispatchStatsRow(w io.Writer, now time.Time, dbStats *base.DbStats, mem *runtime.MemStats) error {
	database, cache := dbStats.Database(), dbStats.Cache()
	_, err := fmt.Fprintf(w, "%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d\n",
		now.Unix(),
		database.DCPReceivedCount.Value(),
		database.DCPCachingCount.Value(),
		database.HighSeqFeed.Value(),
		cache.HighSeqCached.Value(),
		cache.HighSeqStable.Value(),
		cache.PendingSeqLen.Value(),
		cache.NumCurrentSeqsSkipped.Value(),
		cache.NumSkippedSeqs.Value(),
		cache.NumEntriesInLateFeed.Value(),
		cache.DispatchRunsInFlight.Value(),
		cache.DispatchQueueDepth.Value(),
		cache.DispatchWatermarkLag.Value(),
		cache.DispatchHeadAge.Value()/int64(time.Millisecond),
		cache.DispatchWorkersBusy.Value(),
		cache.DispatchAdmissionWaits.Value(),
		cache.DispatchAdmissionWaitTime.Value()/int64(time.Millisecond),
		mem.HeapAlloc/(1<<20),
		mem.NumGC,
		mem.PauseTotalNs/uint64(time.Millisecond),
	)
	return err
}

// dispatchStats writes a row to path every second until ctx is done. It keeps its own file, so the stderr CSV that
// existing runs parse is unchanged.
func dispatchStats(ctx context.Context, dbContext *db.DatabaseContext, path string) {
	numGoroutines.Add(1)
	defer numGoroutines.Add(-1)
	f, err := os.Create(path)
	if err != nil {
		log.Printf("Error creating dispatch stats file: %v", err)
		return
	}
	defer func() {
		if err := f.Close(); err != nil {
			log.Printf("Error closing dispatch stats file: %v", err)
		}
	}()
	if err := writeDispatchStatsHeader(f); err != nil {
		log.Printf("Error writing dispatch stats file: %v", err)
		return
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var mem runtime.MemStats
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			dbContext.UpdateCalculatedStats(ctx)
			runtime.ReadMemStats(&mem)
			if err := writeDispatchStatsRow(f, now, dbContext.DbStats, &mem); err != nil {
				log.Printf("Error writing dispatch stats file: %v", err)
				return
			}
		}
	}
}

// slowRunHook returns a dispatch run hook that sleeps for delay before caching every everyN-th run, or nil if
// everyN is 0.
func slowRunHook(everyN uint64, delay time.Duration) func(ticket uint64) {
	if everyN == 0 {
		return nil
	}
	return func(ticket uint64) {
		if ticket%everyN == 0 {
			time.Sleep(delay)
		}
	}
}

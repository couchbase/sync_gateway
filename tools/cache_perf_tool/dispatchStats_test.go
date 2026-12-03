// Copyright 2026-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

package main

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
)

// TestDispatchStatsRowMatchesHeader checks every -dispatchStatsFile row has a value for each header column, so the
// two can't drift apart as columns are added.
func TestDispatchStatsRowMatchesHeader(t *testing.T) {
	// A database name of its own, as the stats are registered globally.
	const dbName = "dispatchStatsRowTest"
	dbStats, err := base.SyncGatewayStats.NewDBStats(dbName, false, false, false, false, nil, nil)
	require.NoError(t, err)
	t.Cleanup(func() { base.SyncGatewayStats.ClearDBStats(dbName) })
	dbStats.Cache().DispatchHeadAge.Set(int64(1500 * time.Millisecond))
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)

	var out bytes.Buffer
	require.NoError(t, writeDispatchStatsHeader(&out))
	require.NoError(t, writeDispatchStatsRow(&out, time.Now(), dbStats, &mem))
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	require.Len(t, lines, 2)
	header, row := strings.Split(lines[0], ","), strings.Split(lines[1], ",")
	require.Len(t, row, len(header))
	for i, column := range header {
		if column == "dispatch_head_age_ms" {
			assert.Equal(t, "1500", row[i], "head age is reported in milliseconds")
		}
	}
}

// TestSlowRunHook checks -slowRunEvery picks every Nth run, and that 0 slows none.
func TestSlowRunHook(t *testing.T) {
	assert.Nil(t, slowRunHook(0, time.Hour), "0 installs no hook")

	const delay = 50 * time.Millisecond
	hook := slowRunHook(3, delay)
	require.NotNil(t, hook)
	start := time.Now()
	hook(3)
	assert.GreaterOrEqual(t, time.Since(start), delay, "run 3 of every 3 waits")
	start = time.Now()
	hook(4)
	assert.Less(t, time.Since(start), delay, "run 4 doesn't wait")
}

// TestLoadStepThrottlesWriters checks the -loadStepAfter pause reaches the flat-out writers: with a pause of 50ms, a
// writer can make at most a handful of writes in 200ms, where unthrottled it makes thousands. Only the upper bound is
// checked, as a slow machine makes fewer writes, never more.
func TestLoadStepThrottlesWriters(t *testing.T) {
	recorder := newStreamRecorder()
	dcp := &dcpDataGen{
		seqAlloc:          newSequenceAllocator(10, newSyncSeq()),
		client:            recorder,
		numChannelsPerDoc: 1,
		numTotalChannels:  1,
		numVBuckets:       2,
	}
	var err error
	dcp.templates, err = newSyncTemplates(dcp)
	require.NoError(t, err)
	dcp.throttle.Store(int64(50 * time.Millisecond))

	ctx, cancel := context.WithCancelCause(t.Context())
	go dcp.flatOutWriter(ctx, []uint16{0})
	time.Sleep(200 * time.Millisecond)
	cancel(errors.New("test finished"))
	waitForWritersToExit(t)

	recorder.check(t)
	assert.LessOrEqual(t, recorder.lastSeq[0], uint64(5), "writes made in 200ms with a 50ms pause before each")
}

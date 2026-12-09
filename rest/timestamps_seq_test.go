// Copyright 2026-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

package rest

import (
	"math"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/db"
	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
)

// TestTimestampsOfflineOnline makes sure that a database can be taken offline and back online, and that coming
// back online records the current sequence straight away.
func TestTimestampsOfflineOnline(t *testing.T) {
	rt := NewRestTester(t, nil)
	defer rt.Close()
	ctx := rt.Context()

	rt.CreateTestDoc("doc1")
	lastSeq, err := rt.GetDatabase().LastSequence(ctx)
	require.NoError(t, err)

	rt.TakeDbOffline()
	assert.False(t, rt.GetDatabase().TimestampsManager.IsRunning(), "an offline database must not run a timestamps manager")

	// make the newest entry older than the update frequency, so that coming online adds one
	key := rt.GetDatabase().MetadataKeys.TimestampsSeqKey()
	stale := db.TimestampsSeqArray{Timestamps: []db.TimestampsSeqPair{{Seq: 0, Timestamp: time.Now().Add(-24 * time.Hour).Unix()}}}
	require.NoError(t, rt.MetadataStore().Set(ctx, key, 0, nil, stale))

	beforeOnline := time.Now().Unix()
	rt.TakeDbOnline()

	var tsDoc db.TimestampsSeqArray
	_, err = rt.MetadataStore().Get(ctx, key, &tsDoc)
	require.NoError(t, err)
	require.NotEmpty(t, tsDoc.Timestamps)
	newest := tsDoc.Timestamps[len(tsDoc.Timestamps)-1]
	assert.GreaterOrEqual(t, newest.Seq, lastSeq)
	assert.GreaterOrEqual(t, newest.Timestamp, beforeOnline)
}

// TestTimestampsMissingDocRecreatedOnline makes sure that a timestamps document deleted while the database is online is
// created again with an entry for the current sequence once the database is taken offline and back online.
func TestTimestampsMissingDocRecreatedOnline(t *testing.T) {
	rt := NewRestTester(t, nil)
	defer rt.Close()
	ctx := rt.Context()

	rt.CreateTestDoc("doc1")
	lastSeq, err := rt.GetDatabase().LastSequence(ctx)
	require.NoError(t, err)

	key := rt.GetDatabase().MetadataKeys.TimestampsSeqKey()
	require.NoError(t, rt.MetadataStore().Delete(ctx, key))

	rt.TakeDbOffline()
	beforeOnline := time.Now().Unix()
	rt.TakeDbOnline()

	var tsDoc db.TimestampsSeqArray
	_, err = rt.MetadataStore().Get(ctx, key, &tsDoc)
	require.NoError(t, err)
	require.Len(t, tsDoc.Timestamps, 1)
	assert.GreaterOrEqual(t, tsDoc.Timestamps[0].Seq, lastSeq)
	assert.GreaterOrEqual(t, tsDoc.Timestamps[0].Timestamp, beforeOnline)
}

// TestClientPartitionWindowBelowMinimum makes sure that a database whose config holds a client_partition_window_secs
// below the minimum, such as a config saved by an earlier version, runs with MinClientPartitionWindow and trims the
// timestamps document by it.
func TestClientPartitionWindowBelowMinimum(t *testing.T) {
	const day = 24 * time.Hour
	for _, windowSecs := range []int{-5, 0, 60} {
		t.Run(strconv.Itoa(windowSecs), func(t *testing.T) {
			// RestTester does not validate the database config, which matches loading a saved config from the bucket.
			rt := NewRestTester(t, &RestTesterConfig{
				DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{ClientPartitionWindowSecs: new(windowSecs)}},
			})
			defer rt.Close()
			ctx := rt.Context()
			require.Equal(t, base.MinClientPartitionWindow, rt.GetDatabase().ClientPartitionWindow())

			rt.TakeDbOffline()

			// one entry a day for 10 days, all older than the window
			now := time.Now()
			var history db.TimestampsSeqArray
			for ts := now.Add(-10 * day); !ts.After(now.Add(-day)); ts = ts.Add(day) {
				history.Timestamps = append(history.Timestamps, db.TimestampsSeqPair{Timestamp: ts.Unix()})
			}
			key := rt.GetDatabase().MetadataKeys.TimestampsSeqKey()
			require.NoError(t, rt.MetadataStore().Set(ctx, key, 0, nil, history))

			// the newest entry is a day old, older than the update frequency, so coming online adds one
			rt.TakeDbOnline()

			var tsDoc db.TimestampsSeqArray
			_, err := rt.MetadataStore().Get(ctx, key, &tsDoc)
			require.NoError(t, err)
			// only the newest entry before the start of the window is kept, followed by the new entry
			require.Len(t, tsDoc.Timestamps, 2)
			assert.Equal(t, history.Timestamps[len(history.Timestamps)-1], tsDoc.Timestamps[0])
		})
	}
}

// TestClientPartitionWindowAboveMaximum makes sure that a database whose config holds a client_partition_window_secs
// above the maximum runs with MaxClientPartitionWindow, also when the value overflows a time.Duration.
func TestClientPartitionWindowAboveMaximum(t *testing.T) {
	for _, windowSecs := range []int{maxClientPartitionWindowSecs + 1, math.MaxInt} {
		t.Run(strconv.Itoa(windowSecs), func(t *testing.T) {
			// RestTester does not validate the database config, which matches loading a saved config from the bucket.
			rt := NewRestTester(t, &RestTesterConfig{
				DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{ClientPartitionWindowSecs: new(windowSecs)}},
			})
			defer rt.Close()
			require.Equal(t, base.MaxClientPartitionWindow, rt.GetDatabase().ClientPartitionWindow())
		})
	}
}

// TestClientPartitionWindowValidation makes sure that the REST API rejects a client_partition_window_secs outside of the
// valid range when a database is created or its config is updated.
func TestClientPartitionWindowValidation(t *testing.T) {
	rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
	defer rt.Close()

	outOfRange := []int{minClientPartitionWindowSecs - 1, maxClientPartitionWindowSecs + 1}
	dbConfig := rt.NewDbConfig()
	for _, windowSecs := range outOfRange {
		dbConfig.ClientPartitionWindowSecs = new(windowSecs)
		RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusBadRequest)
	}

	dbConfig.ClientPartitionWindowSecs = new(minClientPartitionWindowSecs)
	RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)

	for _, windowSecs := range outOfRange {
		RequireStatus(t, rt.UpsertDbConfig("db", DbConfig{ClientPartitionWindowSecs: new(windowSecs)}), http.StatusBadRequest)
	}
	RequireStatus(t, rt.UpsertDbConfig("db", DbConfig{ClientPartitionWindowSecs: new(maxClientPartitionWindowSecs)}), http.StatusCreated)
	RequireStatus(t, rt.ReplaceDbConfig("db", dbConfig), http.StatusCreated)
}

// savedClientPartitionWindow is a client_partition_window_secs outside of the valid range, which a config saved by an
// earlier version can hold, and the window that Sync Gateway uses for it.
type savedClientPartitionWindow struct {
	name   string
	secs   int
	window time.Duration
}

var savedClientPartitionWindows = []savedClientPartitionWindow{
	{name: "below minimum", secs: 60, window: base.MinClientPartitionWindow},
	{name: "above maximum", secs: math.MaxInt, window: base.MaxClientPartitionWindow},
}

// TestSavedClientPartitionWindowOutOfRange makes sure that a database whose saved config holds a
// client_partition_window_secs outside of the valid range can still be updated, and that the update keeps the saved
// value. An update that changes the window to a value outside of the range is still rejected.
func TestSavedClientPartitionWindowOutOfRange(t *testing.T) {
	tests := []struct {
		name         string
		startOffline bool
		update       func(t *testing.T, rt *RestTester, savedSecs int)
	}{
		{
			name: "offline",
			update: func(t *testing.T, rt *RestTester, _ int) {
				RequireStatus(t, rt.SendAdminRequest(http.MethodPost, "/{{.db}}/_offline", ""), http.StatusOK)
				require.Equal(t, "Offline", rt.GetDBState())
			},
		},
		{
			name:         "online",
			startOffline: true,
			update: func(t *testing.T, rt *RestTester, _ int) {
				RequireStatus(t, rt.SendAdminRequest(http.MethodPost, "/{{.db}}/_online", ""), http.StatusOK)
				rt.WaitForDBOnline()
			},
		},
		{
			name: "config update",
			update: func(t *testing.T, rt *RestTester, _ int) {
				RequireStatus(t, rt.UpsertDbConfig("db", DbConfig{ClientPartitionWindowSecs: new(minClientPartitionWindowSecs - 1)}), http.StatusBadRequest)
				RequireStatus(t, rt.UpsertDbConfig("db", DbConfig{RevsLimit: new(uint32(1000))}), http.StatusCreated)
			},
		},
		{
			name: "config replace with the saved window",
			update: func(t *testing.T, rt *RestTester, savedSecs int) {
				dbConfig := rt.NewDbConfig()
				dbConfig.ClientPartitionWindowSecs = new(savedSecs)
				RequireStatus(t, rt.ReplaceDbConfig("db", dbConfig), http.StatusCreated)
			},
		},
		{
			name: "sync function update",
			update: func(t *testing.T, rt *RestTester, _ int) {
				RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/_config/sync", `function(doc) {channel(doc.channels);}`), http.StatusOK)
			},
		},
	}
	for _, savedWindow := range savedClientPartitionWindows {
		t.Run(savedWindow.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
					defer rt.Close()
					RequireStatus(t, rt.CreateDatabase("db", rt.NewDbConfig()), http.StatusCreated)
					if test.startOffline {
						rt.TakeDbOffline()
					}

					saveClientPartitionWindow(t, rt, savedWindow)

					test.update(t, rt, savedWindow.secs)

					sc := rt.ServerContext()
					var savedConfig DatabaseConfig
					_, err := sc.BootstrapContext.GetConfig(rt.Context(), rt.Bucket().GetName(), sc.Config.Bootstrap.ConfigGroupID, "db", &savedConfig)
					require.NoError(t, err)
					require.NotNil(t, savedConfig.ClientPartitionWindowSecs)
					assert.Equal(t, savedWindow.secs, *savedConfig.ClientPartitionWindowSecs)
					assert.Equal(t, savedWindow.window, rt.GetDatabase().ClientPartitionWindow())
				})
			}
		})
	}
}

// TestSavedClientPartitionWindowOutOfRangeConfigResponse makes sure that, for a database whose saved config holds a
// client_partition_window_secs outside of the valid range, the database config reports the saved value, and the runtime
// config reports the window that the database uses.
func TestSavedClientPartitionWindowOutOfRangeConfigResponse(t *testing.T) {
	for _, savedWindow := range savedClientPartitionWindows {
		t.Run(savedWindow.name, func(t *testing.T) {
			rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
			defer rt.Close()
			RequireStatus(t, rt.CreateDatabase("db", rt.NewDbConfig()), http.StatusCreated)
			saveClientPartitionWindow(t, rt, savedWindow)

			runtimeSecs := int(savedWindow.window / time.Second)
			tests := []struct {
				name     string
				path     string
				expected int
				window   func(t *testing.T, body []byte) *int
			}{
				{name: "database config", path: "/{{.db}}/_config", expected: savedWindow.secs},
				{name: "database config with include_runtime", path: "/{{.db}}/_config?include_runtime=true", expected: runtimeSecs},
				{
					name:     "server config with include_runtime",
					path:     "/_config?include_runtime=true",
					expected: runtimeSecs,
					window: func(t *testing.T, body []byte) *int {
						var serverCfg RunTimeServerConfigResponse
						require.NoError(t, base.JSONUnmarshal(body, &serverCfg))
						require.NotNil(t, serverCfg.Databases["db"])
						return serverCfg.Databases["db"].ClientPartitionWindowSecs
					},
				},
			}
			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					resp := rt.SendAdminRequest(http.MethodGet, test.path, "")
					RequireStatus(t, resp, http.StatusOK)
					var window *int
					if test.window != nil {
						window = test.window(t, resp.BodyBytes())
					} else {
						var cfg DbConfig
						require.NoError(t, base.JSONUnmarshal(resp.BodyBytes(), &cfg))
						window = cfg.ClientPartitionWindowSecs
					}
					require.NotNil(t, window)
					assert.Equal(t, test.expected, *window)
				})
			}
		})
	}
}

// saveClientPartitionWindow writes the client_partition_window_secs of savedWindow to the saved config of the database
// without validation, then reloads the database from it, as a node does after an upgrade.
func saveClientPartitionWindow(t *testing.T, rt *RestTester, savedWindow savedClientPartitionWindow) {
	updatePersistedConfig(t, rt, "db", func(config *DatabaseConfig) {
		config.ClientPartitionWindowSecs = new(savedWindow.secs)
	})
	rt.ServerContext().ForceDbConfigsReload(t, rt.Context())
	require.Equal(t, savedWindow.window, rt.GetDatabase().ClientPartitionWindow())
}

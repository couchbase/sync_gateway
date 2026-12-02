// Copyright 2026-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

package rest

import (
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
	assert.Nil(t, rt.GetDatabase().TimestampsManager, "an offline database must not run a timestamps manager")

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
// created again with an empty array once the database is taken offline and back online.
func TestTimestampsMissingDocRecreatedOnline(t *testing.T) {
	rt := NewRestTester(t, nil)
	defer rt.Close()
	ctx := rt.Context()

	rt.CreateTestDoc("doc1")

	key := rt.GetDatabase().MetadataKeys.TimestampsSeqKey()
	require.NoError(t, rt.MetadataStore().Delete(ctx, key))

	rt.TakeDbOffline()
	rt.TakeDbOnline()

	var tsDoc db.TimestampsSeqArray
	_, err := rt.MetadataStore().Get(ctx, key, &tsDoc)
	require.NoError(t, err)
	require.Len(t, tsDoc.Timestamps, 0)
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

// TestClientPartitionWindowValidation makes sure that the REST API rejects a client_partition_window_secs below the
// minimum when a database is created or its config is updated.
func TestClientPartitionWindowValidation(t *testing.T) {
	rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
	defer rt.Close()

	minSecs := int(base.MinClientPartitionWindow / time.Second)
	dbConfig := rt.NewDbConfig()
	dbConfig.ClientPartitionWindowSecs = new(minSecs - 1)
	RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusBadRequest)

	dbConfig.ClientPartitionWindowSecs = new(minSecs)
	RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)

	RequireStatus(t, rt.UpsertDbConfig("db", DbConfig{ClientPartitionWindowSecs: new(minSecs - 1)}), http.StatusBadRequest)
	RequireStatus(t, rt.ReplaceDbConfig("db", dbConfig), http.StatusCreated)
}

// TestSavedClientPartitionWindowBelowMinimum makes sure that a database whose saved config holds a
// client_partition_window_secs below the minimum, such as a config saved by an earlier version, can still be updated.
// The update raises the saved window to the minimum, but an explicit value below the minimum is still rejected.
func TestSavedClientPartitionWindowBelowMinimum(t *testing.T) {
	tests := []struct {
		name         string
		startOffline bool
		update       func(t *testing.T, rt *RestTester)
	}{
		{
			name: "offline",
			update: func(t *testing.T, rt *RestTester) {
				RequireStatus(t, rt.SendAdminRequest(http.MethodPost, "/{{.db}}/_offline", ""), http.StatusOK)
				require.Equal(t, "Offline", rt.GetDBState())
			},
		},
		{
			name:         "online",
			startOffline: true,
			update: func(t *testing.T, rt *RestTester) {
				RequireStatus(t, rt.SendAdminRequest(http.MethodPost, "/{{.db}}/_online", ""), http.StatusOK)
				rt.WaitForDBOnline()
			},
		},
		{
			name: "config update",
			update: func(t *testing.T, rt *RestTester) {
				RequireStatus(t, rt.UpsertDbConfig("db", DbConfig{ClientPartitionWindowSecs: new(60)}), http.StatusBadRequest)
				RequireStatus(t, rt.UpsertDbConfig("db", DbConfig{RevsLimit: new(uint32(1000))}), http.StatusCreated)
			},
		},
		{
			name: "sync function update",
			update: func(t *testing.T, rt *RestTester) {
				RequireStatus(t, rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/_config/sync", `function(doc) {channel(doc.channels);}`), http.StatusOK)
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
			defer rt.Close()
			RequireStatus(t, rt.CreateDatabase("db", rt.NewDbConfig()), http.StatusCreated)
			if test.startOffline {
				rt.TakeDbOffline()
			}

			saveClientPartitionWindowBelowMinimum(t, rt)

			test.update(t, rt)

			sc := rt.ServerContext()
			var saved DatabaseConfig
			_, err := sc.BootstrapContext.GetConfig(rt.Context(), rt.Bucket().GetName(), sc.Config.Bootstrap.ConfigGroupID, "db", &saved)
			require.NoError(t, err)
			require.NotNil(t, saved.ClientPartitionWindowSecs)
			assert.Equal(t, minClientPartitionWindowSecs, *saved.ClientPartitionWindowSecs)
		})
	}
}

// TestSavedClientPartitionWindowBelowMinimumConfigResponse makes sure that, for a database whose saved config holds a
// client_partition_window_secs below the minimum, the database config reports the saved value, and the runtime config
// reports the minimum, which is the window that the database uses.
func TestSavedClientPartitionWindowBelowMinimumConfigResponse(t *testing.T) {
	rt := NewRestTester(t, &RestTesterConfig{PersistentConfig: true})
	defer rt.Close()
	RequireStatus(t, rt.CreateDatabase("db", rt.NewDbConfig()), http.StatusCreated)
	saveClientPartitionWindowBelowMinimum(t, rt)

	tests := []struct {
		name     string
		path     string
		expected int
		window   func(t *testing.T, body []byte) *int
	}{
		{name: "database config", path: "/{{.db}}/_config", expected: savedClientPartitionWindowSecs},
		{name: "database config with include_runtime", path: "/{{.db}}/_config?include_runtime=true", expected: minClientPartitionWindowSecs},
		{
			name:     "server config with include_runtime",
			path:     "/_config?include_runtime=true",
			expected: minClientPartitionWindowSecs,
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
}

// savedClientPartitionWindowSecs is the client_partition_window_secs below the minimum that
// saveClientPartitionWindowBelowMinimum saves.
const savedClientPartitionWindowSecs = 60

// saveClientPartitionWindowBelowMinimum writes a client_partition_window_secs below the minimum to the saved config of
// the database without validation, then reloads the database from it, as a node does after an upgrade.
func saveClientPartitionWindowBelowMinimum(t *testing.T, rt *RestTester) {
	updatePersistedConfig(t, rt, "db", func(config *DatabaseConfig) {
		config.ClientPartitionWindowSecs = new(savedClientPartitionWindowSecs)
	})
	rt.ServerContext().ForceDbConfigsReload(t, rt.Context())
	require.Equal(t, base.MinClientPartitionWindow, rt.GetDatabase().ClientPartitionWindow())
}

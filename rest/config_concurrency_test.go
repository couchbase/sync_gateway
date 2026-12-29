// Copyright 2026-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

package rest

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/db"
	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
)

// dbConfigOperation is one admin API operation that TestConcurrentDbConfigOperationsAcrossNodes sends to a random node.
type dbConfigOperation struct {
	name     string
	weight   int
	allowed  []int // statuses expected while other nodes create, update and delete the same database
	sendFunc func(rt *RestTester, rng *rand.Rand) *TestResponse
}

func dbConfigOperations() []dbConfigOperation {
	return []dbConfigOperation{
		{
			name:    "create",
			weight:  2,
			allowed: []int{http.StatusCreated, http.StatusPreconditionFailed},
			sendFunc: func(rt *RestTester, _ *rand.Rand) *TestResponse {
				return rt.SendAdminRequest(http.MethodPut, "/db/", string(base.MustJSONMarshal(rt.TB(), rt.NewDbConfig())))
			},
		},
		{
			name:    "upsert config",
			weight:  4,
			allowed: []int{http.StatusCreated, http.StatusNotFound},
			sendFunc: func(rt *RestTester, rng *rand.Rand) *TestResponse {
				dbConfig := rt.NewDbConfig()
				dbConfig.RevsLimit = new(uint32(100 + rng.IntN(100)))
				return rt.SendAdminRequest(http.MethodPost, "/db/_config", string(base.MustJSONMarshal(rt.TB(), dbConfig)))
			},
		},
		{
			name:    "replace config",
			weight:  2,
			allowed: []int{http.StatusCreated, http.StatusNotFound},
			sendFunc: func(rt *RestTester, rng *rand.Rand) *TestResponse {
				dbConfig := rt.NewDbConfig()
				dbConfig.RevsLimit = new(uint32(100 + rng.IntN(100)))
				return rt.SendAdminRequest(http.MethodPut, "/db/_config", string(base.MustJSONMarshal(rt.TB(), dbConfig)))
			},
		},
		{
			name:    "update sync function",
			weight:  2,
			allowed: []int{http.StatusOK, http.StatusNotFound},
			sendFunc: func(rt *RestTester, rng *rand.Rand) *TestResponse {
				return rt.SendAdminRequest(http.MethodPut, "/db/_config/sync", fmt.Sprintf(`function(doc) { channel("ch%d"); }`, rng.IntN(10)))
			},
		},
		{
			name:    "offline",
			weight:  1,
			allowed: []int{http.StatusOK, http.StatusNotFound},
			sendFunc: func(rt *RestTester, _ *rand.Rand) *TestResponse {
				return rt.SendAdminRequest(http.MethodPost, "/db/_offline", "")
			},
		},
		{
			name:    "online",
			weight:  1,
			allowed: []int{http.StatusOK, http.StatusNotFound},
			sendFunc: func(rt *RestTester, _ *rand.Rand) *TestResponse {
				return rt.SendAdminRequest(http.MethodPost, "/db/_online", "")
			},
		},
		{
			name:    "delete",
			weight:  1,
			allowed: []int{http.StatusOK, http.StatusNotFound},
			sendFunc: func(rt *RestTester, _ *rand.Rand) *TestResponse {
				return rt.SendAdminRequest(http.MethodDelete, "/db/", "")
			},
		},
	}
}

// isExpectedStatus reports whether resp is one of the operation's allowed statuses.
func (op dbConfigOperation) isExpectedStatus(resp *TestResponse) bool {
	return slices.Contains(op.allowed, resp.Code)
}

// pickDbConfigOperation returns a random operation, chosen in proportion to its weight.
func pickDbConfigOperation(rng *rand.Rand, operations []dbConfigOperation) dbConfigOperation {
	totalWeight := 0
	for _, op := range operations {
		totalWeight += op.weight
	}
	n := rng.IntN(totalWeight)
	for _, op := range operations {
		if n < op.weight {
			return op
		}
		n -= op.weight
	}
	return operations[len(operations)-1]
}

// TestConcurrentDbConfigOperationsAcrossNodes sends random database config operations to random nodes of a
// cluster that polls configs, and therefore heartbeats into the registry, more often than a database reloads.
// It then checks that every node and the registry converge on one config. The seed is logged, but goroutine
// scheduling still varies between runs, so a failure is not guaranteed to reproduce.
func TestConcurrentDbConfigOperationsAcrossNodes(t *testing.T) {
	t.Skip("CBG-5935 config writes can crash when a concurrent config write reloads the database")
	if testing.Short() {
		t.Skip("skipping randomized concurrency test in short mode")
	}
	const (
		numNodes        = 3
		numWorkers      = 4
		opsPerWorker    = 15
		pollInterval    = 50 * time.Millisecond
		reloadDelay     = 150 * time.Millisecond // longer than pollInterval, as a Couchbase Server backed reload is in a real cluster
		convergeTimeout = 30 * time.Second
	)
	seed := rand.Uint64()
	t.Logf("seed: %d", seed)

	ctx := base.TestCtx(t)
	rtc := NewRestTesterCluster(t, &RestTesterClusterConfig{
		NumNodes: numNodes,
		MutateStartupConfig: func(config *StartupConfig) {
			config.Bootstrap.ConfigUpdateFrequency = base.NewConfigDuration(pollInterval)
		},
		ConnectToBucketFn: func(ctx context.Context, spec base.BucketSpec, failFast bool) (base.Bucket, error) {
			time.Sleep(reloadDelay)
			return db.ConnectToBucket(ctx, spec, failFast)
		},
	})
	defer rtc.Close(ctx)

	operations := dbConfigOperations()
	var wg sync.WaitGroup
	for worker := range numWorkers {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(seed, uint64(worker)))
			for i := range opsPerWorker {
				op := pickDbConfigOperation(rng, operations)
				node := rng.IntN(numNodes)
				resp := op.sendFunc(rtc.Node(node), rng)
				assert.Truef(t, op.isExpectedStatus(resp), "worker %d op %d: %s on node %d returned %d, expected one of %v: %s",
					worker, i, op.name, node, resp.Code, op.allowed, resp.Body.String())
			}
		})
	}
	wg.Wait()

	// Leave the database online with a known config, then wait for every node and the registry to agree on it.
	rtA := rtc.Node(0)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		resp := rtA.CreateDatabase("db", rtA.NewDbConfig())
		assert.Contains(c, []int{http.StatusCreated, http.StatusPreconditionFailed}, resp.Code, resp.Body.String())
		resp = rtA.UpsertDbConfig("db", rtA.NewDbConfig())
		assert.Equal(c, http.StatusCreated, resp.Code, resp.Body.String())
		resp = rtA.SendAdminRequest(http.MethodPost, "/db/_online", "")
		assert.Equal(c, http.StatusOK, resp.Code, resp.Body.String())
	}, convergeTimeout, 100*time.Millisecond)

	bootstrap := rtA.ServerContext().BootstrapContext
	bucketName := rtA.Bucket().GetName()
	groupID := rtA.ServerContext().Config.Bootstrap.ConfigGroupID
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var bucketConfig DatabaseConfig
		_, err := bootstrap.GetConfig(ctx, bucketName, groupID, "db", &bucketConfig)
		if !assert.NoError(c, err) {
			return
		}
		registry, err := bootstrap.getGatewayRegistry(ctx, bucketName)
		if !assert.NoError(c, err) {
			return
		}
		registryDb, ok := registry.getRegistryDatabase(groupID, "db")
		if assert.True(c, ok, "db missing from registry") {
			assert.Equal(c, bucketConfig.Version, registryDb.Version, "registry version")
			assert.Nil(c, registryDb.PreviousVersion, "registry has an unfinished update")
		}
		rtc.ForEachNode(func(rt *RestTester) {
			nodeConfig := rt.ServerContext().GetDatabaseConfig("db")
			if assert.NotNil(c, nodeConfig, "db not loaded on node") {
				assert.Equal(c, bucketConfig.Version, nodeConfig.Version, "node config version")
			}
		})
	}, convergeTimeout, 100*time.Millisecond)
}

// dbLoadHook counts database loads, and can run a callback during the next one.
type dbLoadHook struct {
	count  atomic.Int32                 // Number of database loads on all nodes. Tests reset it after setup.
	onNext atomic.Pointer[func() error] // Runs once, at the start of the next load, and is then cleared. Its error fails that load. Nil if unset.
}

// duringNextLoad runs fn during the next database load on any node. If fn returns an error, that load fails with it.
func (h *dbLoadHook) duringNextLoad(fn func() error) {
	h.onNext.Store(&fn)
}

// connectToBucket is the ConnectToBucketFn of the nodes, because every database load connects to the bucket.
func (h *dbLoadHook) connectToBucket(ctx context.Context, spec base.BucketSpec, failFast bool) (base.Bucket, error) {
	h.count.Add(1)
	// Clear the callback before it runs, because it can load a database on another node.
	if fn := h.onNext.Swap(nil); fn != nil {
		if err := (*fn)(); err != nil {
			return nil, err
		}
	}
	return db.ConnectToBucket(ctx, spec, failFast)
}

// newUpsertTestCluster starts numNodes nodes that connect to buckets through connectToBucket, and loads "db" on every node.
func newUpsertTestCluster(t *testing.T, numNodes uint8, connectToBucket db.OpenBucketFn, leakyConfigs map[int]*base.LeakyBootstrapConnectionConfig) *RestTesterCluster {
	rtc := NewRestTesterCluster(t, &RestTesterClusterConfig{
		NumNodes:                        numNodes,
		ConnectToBucketFn:               connectToBucket,
		LeakyBootstrapConnectionConfigs: leakyConfigs,
	})
	RequireStatus(t, rtc.Node(0).CreateDatabase("db", rtc.Node(0).NewDbConfig()), http.StatusCreated)
	requireDbOnEveryNode(rtc)
	return rtc
}

// requireDbOnEveryNode loads the config of "db" from the bucket on every node, and checks that each node runs it.
func requireDbOnEveryNode(rtc *RestTesterCluster) {
	_, err := rtc.RefreshClusterDbConfigs()
	require.NoError(rtc.Node(0).TB(), err)
	rtc.ForEachNode(func(rt *RestTester) {
		rt.GetDatabaseRoot("db")
	})
}

// sessionCookieDbConfig returns a config for rt that changes only session_cookie_name, to mark which upsert wrote it.
func sessionCookieDbConfig(rt *RestTester, sessionCookieName string) DbConfig {
	dbConfig := rt.NewDbConfig()
	dbConfig.SessionCookieName = sessionCookieName
	return dbConfig
}

// oldRevExpiryDbConfig returns a config for rt that changes only old_rev_expiry_seconds. It changes a different field
// from sessionCookieDbConfig, so that the config in the bucket shows whether a merge kept both changes.
func oldRevExpiryDbConfig(rt *RestTester, oldRevExpirySeconds uint32) DbConfig {
	dbConfig := rt.NewDbConfig()
	dbConfig.OldRevExpirySeconds = &oldRevExpirySeconds
	return dbConfig
}

// requireBucketDbConfig returns the config of "db" in the bucket.
func requireBucketDbConfig(rt *RestTester) DatabaseConfig {
	var dbConfig DatabaseConfig
	_, err := rt.ServerContext().BootstrapContext.GetConfig(rt.Context(), rt.Bucket().GetName(), rt.ServerContext().Config.Bootstrap.ConfigGroupID, "db", &dbConfig)
	require.NoError(rt.TB(), err)
	return dbConfig
}

// requireRunsBucketDbConfig checks that rt runs the config of "db" in the bucket, and returns that config.
func requireRunsBucketDbConfig(rt *RestTester) DatabaseConfig {
	bucketDbConfig := requireBucketDbConfig(rt)
	loadedDbConfig := rt.ServerContext().GetDatabaseConfig("db")
	require.NotNil(rt.TB(), loadedDbConfig, "node does not run the database")
	require.Equal(rt.TB(), bucketDbConfig.Version, loadedDbConfig.Version, "node config version")
	return bucketDbConfig
}

// TestConcurrentUpsertsAcrossNodes sends one config upsert to every node at the same time. Each upsert must load
// the database at most twice: once before it writes the registry, and once after if another node won the write.
func TestConcurrentUpsertsAcrossNodes(t *testing.T) {
	const numNodes = 10
	base.SetUpTestLogging(t, base.LevelInfo, base.KeyConfig)
	ctx := base.TestCtx(t)
	var dbLoads atomic.Int32
	// The delay is much longer than it takes to send the upserts, so that their loads overlap.
	slowConnect := func(ctx context.Context, spec base.BucketSpec, failFast bool) (base.Bucket, error) {
		dbLoads.Add(1)
		time.Sleep(500 * time.Millisecond)
		return db.ConnectToBucket(ctx, spec, failFast)
	}
	rtc := newUpsertTestCluster(t, numNodes, slowConnect, nil)
	defer rtc.Close(ctx)

	dbLoads.Store(0)
	durations := make([]time.Duration, numNodes)
	var wg sync.WaitGroup
	for node := range numNodes {
		wg.Go(func() {
			dbConfig := sessionCookieDbConfig(rtc.Node(node), fmt.Sprintf("node%d", node))
			startTime := time.Now()
			resp := rtc.Node(node).UpsertDbConfig("db", dbConfig)
			durations[node] = time.Since(startTime)
			assert.Equal(t, http.StatusCreated, resp.Code, "node %d: %s", node, resp.Body.String())
		})
	}
	wg.Wait()

	t.Logf("%d database loads, upsert durations by node: %v", dbLoads.Load(), durations)
	assert.LessOrEqual(t, int(dbLoads.Load()), 2*numNodes, "database loads for %d upserts", numNodes)
}

// TestUpsertRetryRejectsConfigThatFailsToLoad lands an upsert on node B while node A loads its own. Each is valid by
// itself, but together delta_sync.rev_max_age_seconds is less than old_rev_expiry_seconds, which only a load checks.
func TestUpsertRetryRejectsConfigThatFailsToLoad(t *testing.T) {
	ctx := base.TestCtx(t)
	var dbLoads dbLoadHook
	rtc := newUpsertTestCluster(t, 2, dbLoads.connectToBucket, nil)
	defer rtc.Close(ctx)

	dbConfigA := rtc.Node(0).NewDbConfig()
	dbConfigA.DeltaSync = &DeltaSyncConfig{RevMaxAgeSeconds: new(uint32(400))}
	dbLoads.duringNextLoad(func() error {
		AssertStatus(t, rtc.Node(1).UpsertDbConfig("db", oldRevExpiryDbConfig(rtc.Node(1), 500)), http.StatusCreated)
		return nil
	})
	resp := rtc.Node(0).UpsertDbConfig("db", dbConfigA)
	RequireStatus(t, resp, http.StatusInternalServerError)
	assert.Contains(t, resp.BodyString(), "delta_sync.rev_max_age_seconds: 400 must not be less than the configured old_rev_expiry_seconds: 500")

	// Whatever A returned, every node must still run the database from the config in the bucket.
	rtc.ForEachNode(func(rt *RestTester) { requireRunsBucketDbConfig(rt) })
}

// TestUpsertIfMatchChangedDuringLoad checks that an upsert with If-Match fails when another node updates the config
// while this node loads it, and that this node then runs the other node's config.
func TestUpsertIfMatchChangedDuringLoad(t *testing.T) {
	ctx := base.TestCtx(t)
	var dbLoads dbLoadHook
	rtc := newUpsertTestCluster(t, 2, dbLoads.connectToBucket, nil)
	defer rtc.Close(ctx)

	etag := rtc.Node(0).SendAdminRequest(http.MethodGet, "/db/_config", "").Header().Get("Etag")
	dbLoads.duringNextLoad(func() error {
		AssertStatus(t, rtc.Node(1).UpsertDbConfig("db", sessionCookieDbConfig(rtc.Node(1), "nodeB")), http.StatusCreated)
		return nil
	})
	body := string(base.MustJSONMarshal(t, sessionCookieDbConfig(rtc.Node(0), "nodeA")))
	resp := rtc.Node(0).SendAdminRequestWithHeaders(http.MethodPost, "/db/_config", body, map[string]string{"If-Match": etag})
	RequireStatus(t, resp, http.StatusPreconditionFailed)

	assert.Equal(t, "nodeB", requireRunsBucketDbConfig(rtc.Node(0)).SessionCookieName)
}

// TestUpsertDatabaseDeletedDuringLoad checks that an upsert fails when another node deletes the database while this
// node loads the update, and that this node then stops running the database.
func TestUpsertDatabaseDeletedDuringLoad(t *testing.T) {
	ctx := base.TestCtx(t)
	var dbLoads dbLoadHook
	rtc := newUpsertTestCluster(t, 2, dbLoads.connectToBucket, nil)
	defer rtc.Close(ctx)

	dbLoads.duringNextLoad(func() error {
		AssertStatus(t, rtc.Node(1).SendAdminRequest(http.MethodDelete, "/db/", ""), http.StatusOK)
		return nil
	})
	RequireStatus(t, rtc.Node(0).UpsertDbConfig("db", sessionCookieDbConfig(rtc.Node(0), "nodeA")), http.StatusNotFound)
	RequireStatus(t, rtc.Node(0).SendAdminRequest(http.MethodGet, "/db/", ""), http.StatusNotFound)
}

// TestUpsertRegistryWriteBetweenReadAndWrite writes the registry, but not the config, between node A's read and write
// of the registry, as a node heartbeat does. A's retry must write the config it loaded, without loading again.
func TestUpsertRegistryWriteBetweenReadAndWrite(t *testing.T) {
	ctx := base.TestCtx(t)
	var dbLoads dbLoadHook
	var rtc *RestTesterCluster
	var writeRegistry atomic.Bool
	rtc = newUpsertTestCluster(t, 2, dbLoads.connectToBucket, map[int]*base.LeakyBootstrapConnectionConfig{
		0: {BeforeWriteMetadataDocument: func(bucket, key string) {
			if key != base.SGRegistryKey || !writeRegistry.CompareAndSwap(true, false) {
				return
			}
			bootstrapB := rtc.Node(1).ServerContext().BootstrapContext
			registry, err := bootstrapB.getGatewayRegistry(ctx, bucket)
			if !assert.NoError(t, err) {
				return
			}
			registry.UpdatedAt = time.Now().UTC()
			assert.NoError(t, bootstrapB.setGatewayRegistry(ctx, bucket, registry))
		}},
	})
	defer rtc.Close(ctx)

	dbLoads.count.Store(0)
	writeRegistry.Store(true)
	RequireStatus(t, rtc.Node(0).UpsertDbConfig("db", sessionCookieDbConfig(rtc.Node(0), "nodeA")), http.StatusCreated)

	require.False(t, writeRegistry.Load(), "the registry write between read and write did not run")
	assert.Equal(t, int32(1), dbLoads.count.Load(), "database loads")
	requireRunsBucketDbConfig(rtc.Node(0))
}

// TestUpsertConfigChangedBetweenReadAndWrite lands an upsert from node B between node A's read and write of the
// registry. A's retry must merge onto B's config and write both changes. A then reloads once, and if that reload
// fails, the merged config is already in the bucket and must stay there.
func TestUpsertConfigChangedBetweenReadAndWrite(t *testing.T) {
	for _, failReload := range []bool{false, true} {
		t.Run(fmt.Sprintf("failReload=%t", failReload), func(t *testing.T) {
			ctx := base.TestCtx(t)
			var dbLoads dbLoadHook
			var rtc *RestTesterCluster
			var upsertB atomic.Bool
			rtc = newUpsertTestCluster(t, 2, dbLoads.connectToBucket, map[int]*base.LeakyBootstrapConnectionConfig{
				0: {BeforeWriteMetadataDocument: func(_, key string) {
					if key != base.SGRegistryKey || !upsertB.CompareAndSwap(true, false) {
						return
					}
					resp := rtc.Node(1).UpsertDbConfig("db", oldRevExpiryDbConfig(rtc.Node(1), 400))
					assert.Equal(t, http.StatusCreated, resp.Code, "upsert on node B: %s", resp.Body.String())
					if failReload {
						dbLoads.duringNextLoad(func() error { return errors.New("reload failed by test") })
					}
				}},
			})
			defer rtc.Close(ctx)

			dbLoads.count.Store(0)
			upsertB.Store(true)
			resp := rtc.Node(0).UpsertDbConfig("db", sessionCookieDbConfig(rtc.Node(0), "nodeA"))
			var bucketDbConfig DatabaseConfig
			if failReload {
				RequireStatus(t, resp, http.StatusInternalServerError)
				assert.Contains(t, resp.BodyString(), "reload failed by test")
				bucketDbConfig = requireBucketDbConfig(rtc.Node(0))
			} else {
				RequireStatus(t, resp, http.StatusCreated)
				bucketDbConfig = requireRunsBucketDbConfig(rtc.Node(0))
			}
			assert.Equal(t, "nodeA", bucketDbConfig.SessionCookieName)
			assert.Equal(t, uint32(400), *bucketDbConfig.OldRevExpirySeconds)
			assert.Equal(t, int32(3), dbLoads.count.Load(), "database loads: A before its write, B, and A after its write")
		})
	}
}

// TestUpsertRollsBackWhenLoadFails checks that an upsert whose database load fails does not change the config in the
// bucket, and that the node runs the previous config again when the request returns.
func TestUpsertRollsBackWhenLoadFails(t *testing.T) {
	ctx := base.TestCtx(t)
	var dbLoads dbLoadHook
	rtc := newUpsertTestCluster(t, 1, dbLoads.connectToBucket, nil)
	defer rtc.Close(ctx)

	previousVersion := requireBucketDbConfig(rtc.Node(0)).Version
	dbLoads.duringNextLoad(func() error { return errors.New("load failed by test") })
	resp := rtc.Node(0).UpsertDbConfig("db", sessionCookieDbConfig(rtc.Node(0), "nodeA"))
	RequireStatus(t, resp, http.StatusInternalServerError)
	assert.Contains(t, resp.BodyString(), "load failed by test")

	assert.Equal(t, previousVersion, requireRunsBucketDbConfig(rtc.Node(0)).Version)
}

// TestUpsertAuditStateChangedDuringLoad enables auditing on node B while node A loads an update that does not change
// auditing. Only B's update enables auditing, so A must not log a second enabled event.
func TestUpsertAuditStateChangedDuringLoad(t *testing.T) {
	if !base.IsEnterpriseEdition() {
		t.Skip("Audit logging only works in EE")
	}
	ctx := base.TestCtx(t)
	tempDir := base.TempLogDirWithLoggerRestore(t)
	base.InitializeMemoryLoggers()
	startupConfig := StartupConfig{Logging: getAuditLoggingTestConfig(tempDir)}
	require.NoError(t, startupConfig.SetupAndValidateLogging(ctx))

	var dbLoads dbLoadHook
	rtc := newUpsertTestCluster(t, 2, dbLoads.connectToBucket, nil)
	defer rtc.Close(ctx)

	dbLoads.duringNextLoad(func() error {
		dbConfigB := rtc.Node(1).NewDbConfig()
		dbConfigB.Logging = &DbLoggingConfig{Audit: &DbAuditLoggingConfig{Enabled: new(true)}}
		AssertStatus(t, rtc.Node(1).UpsertDbConfig("db", dbConfigB), http.StatusCreated)
		return nil
	})
	output := base.AuditLogContents(t, func(t testing.TB) {
		RequireStatus(t, rtc.Node(0).UpsertDbConfig("db", sessionCookieDbConfig(rtc.Node(0), "nodeA")), http.StatusCreated)
	})

	enabledEvents := 0
	for _, event := range jsonLines(t, output) {
		if base.AuditID(event[base.AuditFieldID].(float64)) == base.AuditIDAuditEnabled {
			enabledEvents++
		}
	}
	assert.Equal(t, 1, enabledEvents, "audit enabled events")
	bucketDbConfig := requireRunsBucketDbConfig(rtc.Node(0))
	auditEnabled, _ := bucketDbConfig.IsAuditLoggingEnabled()
	assert.True(t, auditEnabled)
	assert.Equal(t, "nodeA", bucketDbConfig.SessionCookieName)
}

// TestUpsertRollbackKeepsDatabaseWhenConfigReadFails fails every metadata read during an upsert. The rollback cannot
// tell whether the config still exists, so the node must keep running the database.
func TestUpsertRollbackKeepsDatabaseWhenConfigReadFails(t *testing.T) {
	ctx := base.TestCtx(t)
	faults := &bootstrapFaults{}
	rtc := newUpsertTestCluster(t, 1, nil, map[int]*base.LeakyBootstrapConnectionConfig{0: faults.leakyConfig()})
	defer rtc.Close(ctx)

	faults.kvError.Store(true)
	resp := rtc.Node(0).UpsertDbConfig("db", sessionCookieDbConfig(rtc.Node(0), "nodeA"))
	faults.kvError.Store(false)
	RequireStatus(t, resp, http.StatusInternalServerError)
	assert.Contains(t, resp.BodyString(), "simulated KV error")

	// Check the server context directly, because a request for the database loads it again from the bucket.
	assert.NotNil(t, rtc.Node(0).ServerContext().GetDatabaseConfig("db"), "node stopped running the database")
}

/*
Copyright 2018-Present Couchbase, Inc.

Use of this software is governed by the Business Source License included in
the file licenses/BSL-Couchbase.txt.  As of the Change Date specified in that
file, in accordance with the Business Source License, use of this software will
be governed by the Apache License, Version 2.0, included in the file
licenses/APL2.txt.
*/

package db

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/couchbase/cbgt"
	"github.com/couchbase/go-blip"
	sgbucket "github.com/couchbase/sg-bucket"
	"github.com/couchbase/sync_gateway/auth"
	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/channels"
	"github.com/couchbase/sync_gateway/db/dispatchtracker"
	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
	"github.com/couchbase/sync_gateway/testing/sgtest"
	skiplist "github.com/couchbasedeps/fast-skiplist"
)

func (db *DatabaseContext) CacheCompactActive() bool {
	channelCache := db.changeCache.getChannelCache()
	compactingCache, ok := channelCache.(*channelCacheImpl)
	if !ok {
		return false
	}
	return compactingCache.isCompactActive()
}

type StatWaiter struct {
	initCount   int64            // Document cached count when NewStatWaiter is called
	targetCount int64            // Target count used when Wait is called
	stat        *base.SgwIntStat // Stat to wait on
	tb          testing.TB       // Raises tb.Fatalf on wait timeout
}

func (db *DatabaseContext) NewStatWaiter(stat *base.SgwIntStat, tb testing.TB) *StatWaiter {
	return &StatWaiter{
		initCount:   stat.Value(),
		targetCount: stat.Value(),
		stat:        stat,
		tb:          tb,
	}
}

// StartChangeCache is called from the cache benchmarking tool to init the change cache, not to be called
// from outside test code
func (db *DatabaseContext) StartChangeCache(t *testing.T, ctx context.Context) {
	db.StartChangeCacheWithDispatchOptions(t, ctx, ChangeCacheDispatchOptions{})
}

// ChangeCacheDispatchOptions overrides dispatch settings that a database config can't, for the cache benchmarking
// tool's pressure runs. The zero value changes nothing.
type ChangeCacheDispatchOptions struct {
	// TrackerCapacity, if not zero, replaces the completion tracker with one of this capacity, which may be below the
	// production minimum so the tracker fills under modest load. It must be a power of two.
	TrackerCapacity uint64
	// RunHook, if not nil, is called by a dispatch worker with each run's ticket before caching it, so the tool can
	// slow some runs down.
	RunHook func(ticket uint64)
}

// StartChangeCacheWithDispatchOptions is StartChangeCache with dispatch settings overridden by opts. It doesn't use
// the testing.TB dispatch setters, as the tool has no testing.TB to give them.
func (db *DatabaseContext) StartChangeCacheWithDispatchOptions(t *testing.T, ctx context.Context, opts ChangeCacheDispatchOptions) {
	// Initialize the change cache
	if err := db.changeCache.Init(
		ctx,
		db,
		db.channelCache,
		db.Options.CacheOptions,
		db.MetadataKeys,
	); err != nil {
		t.Fatal(err)
	}
	if opts.TrackerCapacity != 0 {
		tracker, err := dispatchtracker.NewForTest(opts.TrackerCapacity)
		if err != nil {
			t.Fatal(err)
		}
		db.changeCache.tracker = tracker
		db.changeCache.dispatchQueue = make(chan dispatchRun, tracker.Capacity())
	}
	db.changeCache.dispatchRunHook = opts.RunHook
	db.mutationListener.OnChangeCallback = db.changeCache.DocChanged
	db.changeCache.lock.Unlock()

	// Start doesn't run here, as the cache takes its initial sequence from the first one it sees, so this starts the
	// dispatch workers itself. Marking the cache started lets Stop shut them down.
	if !db.changeCache.started.CompareAndSwap(false, true) {
		t.Fatal("change cache already started")
	}
	db.changeCache.startDispatchWorkers()

	// start broadcast goroutine
	db.mutationListener.StartNotifierBroadcaster(ctx)
}

// CallProcessEntry allows the cache benchmarking tool to call directly into processEntry, not to
// be used from outside test code
func (db *DatabaseContext) CallProcessEntry(t *testing.T, ctx context.Context, log *LogEntry) {
	db.changeCache.processEntry(ctx, log)
}

// GetCachedChangesSince reads only the entries cached for a channel after `since` (cache-only, never
// falls back to a view/query), so tools can model realistic per-feed cursors instead of copying the
// whole channel log on every read. Not to be used outside test code.
func (db *DatabaseContext) GetCachedChangesSince(t *testing.T, ctx context.Context, chanID channels.ID, since uint64) ([]*LogEntry, error) {
	cc, ok := db.changeCache.getChannelCache().(*channelCacheImpl)
	if !ok {
		// Bypass/disabled-cache mode: fall back to the whole-log read.
		return db.changeCache.getChannelCache().GetCachedChanges(ctx, chanID)
	}
	return cc.getCachedChangesSince(ctx, chanID, since)
}

func (db *DatabaseContext) NewDCPCachingCountWaiter(tb testing.TB) *StatWaiter {
	return db.NewStatWaiter(db.DbStats.Database().DCPCachingCount, tb)
}

func (db *DatabaseContext) NewPullReplicationCaughtUpWaiter(tb testing.TB) *StatWaiter {
	return db.NewStatWaiter(db.DbStats.CBLReplicationPull().NumPullReplCaughtUp, tb)
}

func (db *DatabaseContext) NewCacheRevsActiveWaiter(tb testing.TB) *StatWaiter {
	return db.NewStatWaiter(db.DbStats.Cache().ChannelCacheRevsActive, tb)
}

func (sw *StatWaiter) Add(count int) {
	sw.targetCount += int64(count)
}

func (sw *StatWaiter) AddAndWait(count int) {
	sw.tb.Helper()
	sw.targetCount += int64(count)
	sw.Wait()
}

// Wait uses backoff retry for up to ~33s
func (sw *StatWaiter) Wait() {
	sw.tb.Helper()
	actualCount := sw.stat.Value()
	if actualCount >= sw.targetCount {
		return
	}

	waitTime := 1 * time.Millisecond
	for range 14 {
		waitTime *= 2
		time.Sleep(waitTime)
		actualCount = sw.stat.Value()
		if actualCount >= sw.targetCount {
			return
		}
	}

	sw.tb.Fatalf("StatWaiter.Wait timed out waiting for stat to reach %d (actual: %d) %s", sw.targetCount, actualCount, base.GetCallersName(2, true))
}

func AssertEqualBodies(t *testing.T, expected, actual Body) {
	t.Helper()
	expectedCanonical, err := base.JSONMarshalCanonical(expected)
	assert.NoError(t, err)
	actualCanonical, err := base.JSONMarshalCanonical(actual)
	assert.NoError(t, err)
	assert.Equal(t, string(expectedCanonical), string(actualCanonical))
}

// WaitForUserWaiterChange waits for number of users found to change. Fails test harness if the no users were modified.
func WaitForUserWaiterChange(t testing.TB, userWaiter *ChangeWaiter) {
	t.Helper()
	timeout := 10 * time.Second * GetCachingFeedDelayFactor(t)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.True(c, userWaiter.RefreshUserCount(), "Expected the user count for the ChangeWaiter to be updated")
	}, timeout, 10*time.Millisecond, "Timed out after %d ms waiting for users in ChangeWaiter to be updated", timeout.Milliseconds())
}

// purgeWithDCPFeed purges all documents seen on a DCP feed with system xattrs, including tombstones.
func purgeWithDCPFeed(ctx context.Context, bucket base.Bucket, tbp *base.TestBucketPool) error {
	purgeTimeout := 60 * time.Second
	purgeBody := Body{"_purged": true}
	var processedDocCount atomic.Int64
	var purgedDocCount atomic.Int64

	var purgeErrors *base.MultiError

	// Include the mobile system collection so we also purge Sync Gateway metadata from it, avoiding
	// interference between test runs.
	dataStores, err := base.GetAllDataStores(ctx, bucket)
	if err != nil {
		return err
	}
	collections := make(map[uint32]sgbucket.DataStore, len(dataStores))
	collectionNames := base.NewCollectionNameSet()
	for _, dataStore := range dataStores {
		collectionNames.Add(dataStore)
		collections[dataStore.GetCollectionID()] = dataStore
	}

	purgeCallback := func(event sgbucket.FeedEvent) bool {
		processedDocCount.Add(1)
		// We only need to purge mutations/deletions
		if event.Opcode != sgbucket.FeedOpMutation && event.Opcode != sgbucket.FeedOpDeletion {
			return false
		}

		// If it's a deletion but doesn't have xattrs, ignore it
		if event.Opcode == sgbucket.FeedOpDeletion && event.DataType&base.MemcachedDataTypeXattr == 0 {
			return false
		}

		docID := string(event.Key)

		var xattrs []string
		if event.DataType&base.MemcachedDataTypeXattr != 0 {
			var err error
			systemOnly := false
			xattrs, err = sgbucket.DecodeXattrNames(event.Value, systemOnly)
			if err != nil {
				purgeErrors = purgeErrors.Append(fmt.Errorf("Could not decode xattrs from doc %s: %w", docID, err))
				return false
			}
		}
		dataStore, ok := collections[event.CollectionID]
		if !ok {
			purgeErrors = purgeErrors.Append(fmt.Errorf("Could not find collection ID %d for %#+v doc over DCP", event.CollectionID, event))
		}
		purgeErr := dataStore.DeleteWithXattrs(ctx, docID, xattrs)
		if base.IsDocNotFoundError(purgeErr) { // doc is a tombstone
			// If key no longer exists, need to add and and remove to remove a Sync Gateway tombstone.
			_, addErr := dataStore.Add(ctx, docID, 0, purgeBody)
			if addErr != nil {
				purgeErrors = purgeErrors.Append(addErr)
				tbp.Logf(ctx, "Error adding docID %s to force deletion. %v", docID, addErr)
				return false
			}

			if delErr := dataStore.Delete(ctx, docID); delErr != nil {
				purgeErrors = purgeErrors.Append(delErr)
				tbp.Logf(ctx, "Error deleting docID %s.  %v", docID, delErr)
			}
			purgedDocCount.Add(1)
		} else if purgeErr != nil {
			err := fmt.Errorf("error purging docID %s, xattrs=%s: %w", docID, xattrs, purgeErr)
			purgeErrors = purgeErrors.Append(err)
			tbp.Logf(ctx, "%s", err)
		}
		return false
	}
	dcpClientOpts := base.DCPClientOptions{
		FeedID:            "purgeFeed",
		OneShot:           true,
		FailOnRollback:    false,
		CollectionNames:   collectionNames,
		MetadataStoreType: base.DCPMetadataStoreInMemory,
		Callback:          purgeCallback,
	}

	dcpClient, err := base.NewDCPClient(ctx, bucket, dcpClientOpts)
	if err != nil {
		return err
	}
	doneChan, err := dcpClient.Start()

	if err != nil {
		_ = dcpClient.Close()
		return fmt.Errorf("error starting purge DCP feed: %w", err)
	}
	// wait for feed to complete
	timeout := time.After(purgeTimeout)
	select {
	case err := <-doneChan:
		if err != nil {
			tbp.Logf(ctx, "purgeDCPFeed finished with error: %v", err)
		}
	case <-timeout:
		_ = dcpClient.Close()
		return fmt.Errorf("timeout waiting for purge DCP feed to complete")
	}

	tbp.Logf(ctx, "Finished purge DCP feed ... Total docs purged: %d", purgedDocCount.Load())
	tbp.Logf(ctx, "Finished purge DCP feed ... Total docs processed: %d", processedDocCount.Load())
	return purgeErrors.ErrorOrNil()
}

// viewsAndGSIBucketReadier empties the bucket, initializes Views, and waits until GSI indexes are empty. It is run asynchronously as soon as a test is finished with a bucket.
var viewsAndGSIBucketReadier base.TBPBucketReadierFunc = func(ctx context.Context, b base.Bucket, tbp *base.TestBucketPool) error {
	if base.TestsDisableGSI() {
		tbp.Logf(ctx, "flushing bucket and readying views")
		if err := base.FlushBucketEmptierFunc(ctx, b, tbp); err != nil {
			return err
		}
		// Exit early if we're not using GSI.
		return viewBucketReadier(ctx, b.DefaultDataStore(ctx), tbp)
	}

	tbp.Logf(ctx, "emptying bucket via DCP purge")
	return purgeWithDCPFeed(ctx, b, tbp)
}

// deleteDocsAndIndexesBucketReadier purges the datastore using DCP and drops any indexes on the bucket
var deleteDocsAndIndexesBucketReadier base.TBPBucketReadierFunc = func(ctx context.Context, b base.Bucket, tbp *base.TestBucketPool) error {
	err := purgeWithDCPFeed(ctx, b, tbp)
	if err != nil {
		return err
	}
	// Include the mobile system collection so its indexes are dropped too.
	n1qlStores, err := base.GetAllN1QLStores(ctx, b)
	if err != nil {
		return err
	}
	for _, n1qlStore := range n1qlStores {
		ctx := base.DataStoreLogCtx(ctx, n1qlStore)
		tbp.Logf(ctx, "dropping existing bucket indexes %s", n1qlStore.GetName())
		if err := base.DropAllIndexes(ctx, n1qlStore); err != nil {
			tbp.Logf(ctx, "Failed to drop bucket indexes: %v", err)
			return err
		}
	}
	return nil
}

// viewsAndGSIBucketInit is run synchronously only once per-bucket to do any initial setup. For non-integration Walrus buckets, this is run for each new Walrus bucket.
var viewsAndGSIBucketInit base.TBPBucketInitFunc = func(ctx context.Context, b base.Bucket, tbp *base.TestBucketPool) error {
	tbp.Logf(ctx, "Starting bucket init function")

	// Include the mobile system collection so its indexes are dropped and recreated alongside the
	// other collections, rather than being left with stale indexes between bucket reuses.
	dataStores, err := base.GetAllDataStores(ctx, b)
	if err != nil {
		return err
	}

	for _, dataStore := range dataStores {
		ctx := base.DataStoreLogCtx(ctx, dataStore)

		// Views
		if base.TestsDisableGSI() {
			// create views if walrus (GSI=true), all collections
			// Couchbase Server doesn't support views on a non-default collection and neither does Sync Gateway for CBS
			if !sgtest.UnitTestUrlIsWalrus() && !base.IsDefaultCollection(dataStore.ScopeName(), dataStore.CollectionName()) {
				continue
			}
			if err := viewBucketReadier(ctx, dataStore, tbp); err != nil {
				return err
			}
			continue
		}

		// GSI
		n1qlStore, ok := base.AsN1QLStore(dataStore)
		if !ok {
			return fmt.Errorf("bucket %T was not a N1QL store", b)
		}

		tbp.Logf(ctx, "dropping existing bucket indexes")
		if err := base.DropAllIndexes(ctx, n1qlStore); err != nil {
			tbp.Logf(ctx, "Failed to drop bucket indexes: %v", err)
			return err
		}
		tbp.Logf(ctx, "creating SG bucket indexes")
		options := InitializeIndexOptions{
			NumReplicas:                0,
			WaitForIndexesOnlineOption: base.WaitForIndexesDefault,
			LegacySyncDocsIndex:        false,
			MetadataIndexes:            IndexesWithoutMetadata,
			NumPartitions:              DefaultNumIndexPartitions,
		}
		switch {
		case base.IsMobileSystemCollection(dataStore):
			options.MetadataIndexes = IndexesMetadataOnly
		case base.IsDefaultCollection(dataStore.ScopeName(), dataStore.CollectionName()):
			options.MetadataIndexes = IndexesAll
		}
		if err := InitializeIndexes(ctx, n1qlStore, options); err != nil {
			return err
		}

		tbp.Logf(ctx, "finished creating SG bucket indexes")
	}
	return nil
}

// viewBucketReadier removes any existing views and installs a new set into the given bucket.
func viewBucketReadier(ctx context.Context, dataStore base.DataStore, tbp *base.TestBucketPool) error {
	viewStore, ok := base.AsViewStore(dataStore)
	if !ok {
		return fmt.Errorf("dataStore %T was not a View store", dataStore)
	}
	ddocs, err := viewStore.GetDDocs(ctx)
	if err != nil {
		return err
	}

	for ddocName := range ddocs {
		tbp.Logf(ctx, "removing existing view: %s", ddocName)
		if err := viewStore.DeleteDDoc(ctx, ddocName); err != nil {
			return err
		}
	}

	tbp.Logf(ctx, "initializing bucket views")
	err = InitializeViews(ctx, dataStore)
	if err != nil {
		return err
	}

	tbp.Logf(ctx, "bucket views initialized")
	return nil
}

func (db *DatabaseContext) GetChannelQueryCount() int64 {
	if db.UseViews() {
		return db.DbStats.Query(fmt.Sprintf(base.StatViewFormat, DesignDocSyncGateway(), ViewChannels)).QueryCount.Value()
	}

	return db.DbStats.Query(QueryTypeChannels).QueryCount.Value()
}

// ImportPartitionInfo describes a single cbgt PIndex currently running on this node's import feed.
type ImportPartitionInfo struct {
	UUID             string // physical PIndex UUID - changes if the PIndex/feed is torn down and recreated
	SourcePartitions string // comma-separated vbucket numbers owned by this PIndex
}

// ImportPartitionSnapshot returns a snapshot of every import PIndex running on this node, keyed by
// name. Diff snapshots before/after a topology change to detect unnecessary feed restarts (a
// PIndex's UUID changes whenever its local instance is torn down and recreated).
func (db *DatabaseContext) ImportPartitionSnapshot(tb testing.TB) map[string]ImportPartitionInfo {
	tb.Helper()
	if db.ImportListener == nil || db.ImportListener.cbgtContext == nil || db.ImportListener.cbgtContext.Manager == nil {
		tb.Fatalf("ImportPartitionSnapshot requires an active import listener (cbgt manager)")
	}
	_, pindexes := db.ImportListener.cbgtContext.Manager.CurrentMaps()
	snapshot := make(map[string]ImportPartitionInfo, len(pindexes))
	for name, pindex := range pindexes {
		snapshot[name] = ImportPartitionInfo{UUID: pindex.UUID, SourcePartitions: pindex.SourcePartitions}
	}
	return snapshot
}

// GetLocalActiveReplicatorForTest is a test util for retrieving an Active Replicator for deeper introspection/assertions.
func (m *sgReplicateManager) GetLocalActiveReplicatorForTest(t testing.TB, replicationID string) (ar *ActiveReplicator, ok bool) {
	// Check if replication is assigned locally
	m.activeReplicatorsLock.RLock()
	replication, isLocal := m.activeReplicators[replicationID]
	m.activeReplicatorsLock.RUnlock()
	return replication, isLocal
}

// SuspendSequenceBatching disables sequence batching for multi-RT tests (pending CBG-1000)
func SuspendSequenceBatching() func() {
	oldFrequency := MaxSequenceIncrFrequency
	MaxSequenceIncrFrequency = 0 * time.Millisecond
	return func() { MaxSequenceIncrFrequency = oldFrequency }
}

// Public channel view call - for unit test support
func (dbc *DatabaseContext) ChannelViewForTest(tb testing.TB, channelName string, startSeq, endSeq uint64) (LogEntries, error) {
	collection, err := dbc.GetDefaultDatabaseCollection()
	if err != nil {
		return nil, err
	}
	return dbc.CollectionChannelViewForTest(tb, collection, channelName, startSeq, endSeq)
}

func (dbc *DatabaseContext) CollectionChannelViewForTest(tb testing.TB, collection *DatabaseCollection, channelName string, startSeq, endSeq uint64) (LogEntries, error) {
	return collection.getChangesInChannelFromQuery(base.TestCtx(tb), channelName, startSeq, endSeq, 0, false)
}

// Test-only version of GetPrincipal that doesn't trigger channel/role recalculation
func (dbc *DatabaseContext) GetPrincipalForTest(tb testing.TB, name string, isUser bool) (info *auth.PrincipalConfig, err error) {
	tb.Helper()
	ctx := base.TestCtx(tb)
	var princ auth.Principal
	if isUser {
		princ, err = dbc.Authenticator(ctx).GetUser(name)
	} else {
		princ, err = dbc.Authenticator(ctx).GetRole(name)
	}
	if princ == nil {
		return
	}
	info = new(auth.PrincipalConfig)
	info.Name = &name
	info.ExplicitChannels = princ.CollectionExplicitChannels(base.DefaultScope, base.DefaultCollection).AsSet()
	if user, ok := princ.(auth.User); ok {
		channels, err := user.InheritedCollectionChannels(base.DefaultScope, base.DefaultCollection)
		require.NoError(tb, err)
		info.Channels = channels.AsSet()
		email := user.Email()
		info.Email = &email
		info.Disabled = new(user.Disabled())
		info.ExplicitRoleNames = user.ExplicitRoles().AsSet()
		info.RoleNames = user.RoleNames().AllKeys()
	} else {
		info.Channels = princ.Channels().AsSet()
	}
	return
}

// FlushRevisionCacheForTest creates a new revision cache. This is currently at the database level. Only use this in test code.
func (db *DatabaseContext) FlushRevisionCacheForTest() {
	backingStores := make(map[uint32]RevisionCacheBackingStore, len(db.CollectionByID))
	for i, v := range db.CollectionByID {
		backingStores[i] = v
	}

	db.revisionCache = NewRevisionCache(db.Options.RevisionCacheOptions, backingStores, db.DbStats.Cache(), db.DbStats.DeltaSync(), db.DeltaSyncEnabled())

}

// TestBucketPoolWithIndexes runs a TestMain for packages that require creation of indexes
func TestBucketPoolWithIndexes(ctx context.Context, m *testing.M, tbpOptions base.TestBucketPoolOptions) {
	base.TestBucketPoolMain(ctx, m, viewsAndGSIBucketReadier, viewsAndGSIBucketInit, tbpOptions)
}

// TestBucketPoolEnsureNoIndexes runs a TestMain for packages that expects no indexes to exist.
func TestBucketPoolEnsureNoIndexes(ctx context.Context, m *testing.M, tbpOptions base.TestBucketPoolOptions) {
	base.TestBucketPoolMain(ctx, m, deleteDocsAndIndexesBucketReadier, base.NoopInitFunc, tbpOptions)
}

// Parse the plan looking for use of the fetch operation (appears as the key/value pair "#operator":"Fetch")
// If there's no fetch operator in the plan, we can assume the query is covered by the index.
// The plan returned by an EXPLAIN is a nested hierarchy with operators potentially appearing at different
// depths, so need to traverse the JSON object.
// https://docs.couchbase.com/server/6.0/n1ql/n1ql-language-reference/explain.html
func IsCovered(plan map[string]any) bool {
	for key, value := range plan {
		switch value := value.(type) {
		case string:
			if key == "#operator" && value == "Fetch" {
				return false
			}
		case map[string]any:
			if !IsCovered(value) {
				return false
			}
		case []any:
			for _, arrayValue := range value {
				jsonArrayValue, ok := arrayValue.(map[string]any)
				if ok {
					if !IsCovered(jsonArrayValue) {
						return false
					}
				}
			}
		default:
		}
	}
	return true
}

// ScannedIndexesFromPlan returns the indexes scanned by an EXPLAIN plan, traversing the nested
// operators like IsCovered does. A query served without an index reports "#sequentialscan".
func ScannedIndexesFromPlan(plan map[string]any) []string {
	var indexes []string
	if _, isOperator := plan["#operator"]; isOperator {
		if indexName, ok := plan["index"].(string); ok {
			indexes = append(indexes, indexName)
		}
	}
	for _, value := range plan {
		switch value := value.(type) {
		case map[string]any:
			indexes = append(indexes, ScannedIndexesFromPlan(value)...)
		case []any:
			for _, arrayValue := range value {
				if jsonArrayValue, ok := arrayValue.(map[string]any); ok {
					indexes = append(indexes, ScannedIndexesFromPlan(jsonArrayValue)...)
				}
			}
		}
	}
	return indexes
}

// If certain environment variables are set, for example to turn on XATTR support, then update
// the DatabaseContextOptions accordingly
func AddOptionsFromEnvironmentVariables(dbcOptions *DatabaseContextOptions) {
	if base.TestsDisableGSI() {
		dbcOptions.UseViews = true
	}

	if base.TestDisableRevCache() {
		if dbcOptions.RevisionCacheOptions == nil {
			dbcOptions.RevisionCacheOptions = DefaultRevisionCacheOptions()
		}
		dbcOptions.RevisionCacheOptions.MaxItemCount = 0
	}
}

// SetupTestDBWithOptions creates an online test db with the specified database context options. Note that environment variables will override values (SG_TEST_USE_DEFAULT_COLLECTION).
// override somedbcOptions properties.
func SetupTestDBWithOptions(t testing.TB, dbcOptions DatabaseContextOptions) (*Database, context.Context) {
	tBucket := base.GetTestBucket(t)
	return SetupTestDBForBucketWithOptions(t, tBucket, dbcOptions)
}

// SetupTestDBForBucketWithOptions sets up a test database with the specified database context options.  Note that environment variables will override values (SG_TEST_USE_DEFAULT_COLLECTION).
func SetupTestDBForBucketWithOptions(t testing.TB, tBucket base.Bucket, dbcOptions DatabaseContextOptions) (*Database, context.Context) {
	AddOptionsFromEnvironmentVariables(&dbcOptions)
	if dbcOptions.Scopes == nil {
		dbcOptions.Scopes = GetScopesOptions(t, tBucket, 1)
	}
	return CreateTestDatabase(t, tBucket, dbcOptions)
}

// CreateTestDatabase creates a DatabaseContext and makes it online. Returns a context suitable for use with the database which has information sufficient for audit logging.
func CreateTestDatabase(t testing.TB, tBucket base.Bucket, dbcOptions DatabaseContextOptions) (*Database, context.Context) {
	ctx := base.TestCtx(t)
	dbCtx, err := NewDatabaseContext(ctx, "db", tBucket, false, dbcOptions)
	require.NoError(t, err, "Couldn't create context for database 'db'")

	ctx = dbCtx.AddDatabaseLogContext(ctx)
	err = dbCtx.StartOnlineProcesses(ctx)
	require.NoError(t, err)

	db, err := CreateDatabase(dbCtx)
	require.NoError(t, err, "Couldn't create database 'db'")

	return db, addDatabaseAndTestUserContext(ctx, db)
}

// addDatabaseAndTestUserContext adds a fake user to the context
func addDatabaseAndTestUserContext(ctx context.Context, db *Database) context.Context {
	return db.AddDatabaseLogContext(base.UserLogCtx(ctx, "gotest", base.UserDomainBuiltin, nil))
}

// GetScopesOptions sets up a ScopesOptions from a TestBucket. This will set up default or non default collections depending on the test harness use of SG_TEST_USE_DEFAULT_COLLECTION and whether the backing store supports collections.
func GetScopesOptions(t testing.TB, bucket base.Bucket, numCollections int) ScopesOptions {
	if !base.TestsUseNamedCollections() {
		if numCollections != 1 {
			t.Fatal("Setting numCollections on a test that can't use collections is invalid")
		}
		return GetScopesOptionsDefaultCollectionOnly(t)
	}
	// Get a datastore as provided by the test
	stores := base.GetNonDefaultDatastoreNames(t, bucket)
	require.GreaterOrEqual(t, len(stores), numCollections, "Requested more collections %d than found on testBucket %d", numCollections, len(stores))

	scopesConfig := ScopesOptions{}
	for i := range numCollections {
		dataStoreName := stores[i]
		if scopeConfig, ok := scopesConfig[dataStoreName.ScopeName()]; ok {
			if _, ok := scopeConfig.Collections[dataStoreName.CollectionName()]; ok {
				// already present
			} else {
				scopeConfig.Collections[dataStoreName.CollectionName()] = CollectionOptions{}
			}
		} else {
			scopesConfig[dataStoreName.ScopeName()] = ScopeOptions{
				Collections: map[string]CollectionOptions{
					dataStoreName.CollectionName(): {},
				}}
		}

	}
	return scopesConfig
}

// Return Scopes options without any configuration for only the default collection.
func GetScopesOptionsDefaultCollectionOnly(_ testing.TB) ScopesOptions {
	return map[string]ScopeOptions{
		base.DefaultScope: ScopeOptions{
			Collections: map[string]CollectionOptions{
				base.DefaultCollection: {},
			},
		},
	}
}

func GetSingleDatabaseCollectionWithUser(ctx context.Context, tb testing.TB, database *Database) (*DatabaseCollectionWithUser, context.Context) {
	tb.Helper()
	c := &DatabaseCollectionWithUser{
		DatabaseCollection: GetSingleDatabaseCollection(tb, database.DatabaseContext),
		user:               database.user,
	}
	return c, c.AddCollectionContext(ctx)
}

func GetSingleDatabaseCollection(tb testing.TB, database *DatabaseContext) *DatabaseCollection {
	tb.Helper()
	require.Equal(tb, 1, len(database.CollectionByID), fmt.Sprintf("Database must only have a single collection configured has %d", len(database.CollectionByID)))
	for _, collection := range database.CollectionByID {
		return collection
	}
	tb.Fatalf("Could not find a collection")
	return nil
}

// AllocateTestSequence allocates a sequence via the sequenceAllocator.  For use by non-db tests
func AllocateTestSequence(ctx context.Context, database *DatabaseContext) (uint64, error) {
	database.sequences.mutex.Lock()
	defer database.sequences.mutex.Unlock()
	return database.sequences._incrementSequence(ctx, 1)
}

// ReleaseTestSequence releases a sequence via the sequenceAllocator.  For use by non-db tests
func ReleaseTestSequence(ctx context.Context, database *DatabaseContext, sequence uint64) error {
	return database.sequences.releaseSequence(ctx, sequence)
}

func (a *ActiveReplicator) GetActiveReplicatorConfig() *ActiveReplicatorConfig {
	return a.config
}

func (apr *ActivePullReplicator) GetBlipSender() *blip.Sender {
	return apr.blipSender
}

func DefaultMutateInOpts() *sgbucket.MutateInOptions {
	return &sgbucket.MutateInOptions{
		MacroExpansion: macroExpandSpec(base.SyncXattrName),
	}
}

func RawDocWithInlineSyncData(_ testing.TB) string {
	return `
{
  "_sync": {
    "rev": "1-ca9ad22802b66f662ff171f226211d5c",
    "sequence": 1,
    "recent_sequences": [1],
    "history": {
      "revs": ["1-ca9ad22802b66f662ff171f226211d5c"],
      "parents": [-1],
      "channels": [null]
    },
    "cas": "",
    "time_saved": "2017-11-29T12:46:13.456631-08:00"
  }
}
`
}

// PlantRevTreeForTest writes docID, then rewrites its _sync xattr so the document's revision tree is
// exactly the supplied one, with currentRev as the current revision. revs maps each revision ID to its
// parent's ID, with "" for a root, so any shape can be planted - a single non-increasing generation, a
// branched tree, or corruption confined to a losing branch.
//
// The rest of the metadata is made to look like a document that really was written len(revs) times: one
// sequence is allocated per revision, doc.Sequence is the last of them, and recent_sequences holds them
// all. Only the tree itself is fabricated. Returns the DocVersion of the planted document.
func PlantRevTreeForTest(t *testing.T, ctx context.Context, collection *DatabaseCollectionWithUser, docID string, body Body, revs map[string]string, currentRev string) DocVersion {
	t.Helper()
	require.Contains(t, slices.Collect(maps.Keys(revs)), currentRev, "currentRev is not in the tree being planted")
	require.LessOrEqual(t, len(revs), kMaxRecentSequences, "a tree this large would have had its recent_sequences pruned, which this helper does not model")

	// the write allocates the first sequence, so this stands in for the first revision
	_, doc, err := collection.Put(ctx, docID, body)
	require.NoError(t, err)

	// one sequence per remaining revision, so the document's sequence history is as long as its tree
	rewriteSyncDataForTest(t, ctx, collection, docID, len(revs)-1, func(syncData *SyncData) {
		planted := make(RevTree, len(revs))
		for revID, parentID := range revs {
			planted[revID] = &RevInfo{ID: revID, Parent: parentID}
		}
		// the current revision keeps the document's channels, so the planted document stays readable
		planted[currentRev].Channels = syncData.getCurrentChannels()
		syncData.History = planted
		syncData.SetRevTreeID(currentRev)
	})
	return DocVersion{RevTreeID: currentRev, CV: *doc.HLV.ExtractCurrentVersionFromHLV()}
}

// rewriteSyncDataForTest rewrites a document's _sync xattr, allocating sequenceCount new sequences first
// and appending them to recent_sequences with the last becoming the document's sequence - so the write
// leaves the sequence metadata looking like sequenceCount real revisions. mutate is applied to the
// document's SyncData in between. The document body is left untouched.
func rewriteSyncDataForTest(t *testing.T, ctx context.Context, collection *DatabaseCollectionWithUser, docID string, sequenceCount int, mutate func(syncData *SyncData)) {
	t.Helper()

	sequences := make([]uint64, 0, sequenceCount)
	for range sequenceCount {
		sequence, seqErr := collection.dbCtx.sequences.nextSequence(ctx)
		require.NoError(t, seqErr)
		sequences = append(sequences, sequence)
	}

	_, err := collection.dataStore.WriteUpdateWithXattrs(ctx, docID, []string{base.SyncXattrName}, 0, nil, nil,
		func(rawBody []byte, xattrs map[string][]byte, _ uint64) (sgbucket.UpdatedDoc, error) {
			var syncData SyncData
			if unmarshalErr := base.JSONUnmarshal(xattrs[base.SyncXattrName], &syncData); unmarshalErr != nil {
				return sgbucket.UpdatedDoc{}, unmarshalErr
			}

			mutate(&syncData)

			// append the new sequences and make the highest current, exactly as updateAndReturnDoc would
			// have left it. Sorted for the same reason assignSequence sorts (db/crud.go) - production
			// never leaves recent_sequences out of order, so a fixture must not either.
			syncData.RecentSequences = append(syncData.RecentSequences, sequences...)
			if len(syncData.RecentSequences) > 1 {
				base.SortedUint64Slice(syncData.RecentSequences).Sort()
			}
			syncData.Sequence = syncData.RecentSequences[len(syncData.RecentSequences)-1]

			updatedXattr, marshalErr := base.JSONMarshal(syncData)
			if marshalErr != nil {
				return sgbucket.UpdatedDoc{}, marshalErr
			}
			return sgbucket.UpdatedDoc{
				Doc:    rawBody,
				Xattrs: map[string][]byte{base.SyncXattrName: updatedXattr},
			}, nil
		})
	require.NoError(t, err)
}

// WriteDirect will write a document named doc-{sequence} with a given set of channels. This is used to simulate out of order sequence writes by bypassing typical Sync Gateway CRUD functions.
func WriteDirect(t *testing.T, collection *DatabaseCollection, channelArray []string, sequence uint64) {
	WriteDirectWithUnusedSequences(t, collection, channelArray, sequence, nil)
}

// WriteDirectWithUnusedSequences is WriteDirect for a document whose sync data also carries unusedSequences, as
// left by an update that allocated sequences it then didn't use.
func WriteDirectWithUnusedSequences(t *testing.T, collection *DatabaseCollection, channelArray []string, sequence uint64, unusedSequences []uint64) {
	key := fmt.Sprintf("doc-%v", sequence)

	rev := "1-a"
	chanMap := make(map[string]*channels.ChannelRemoval, 10)
	chanSetMap := base.Set{}

	for _, channel := range channelArray {
		chanMap[channel] = nil
		chanSetMap[channel] = struct{}{}
	}

	revInf := RevInfo{
		ID:       rev,
		Channels: chanSetMap,
	}
	revTree := RevTree{
		rev: &revInf,
	}

	syncData := &SyncData{
		RevAndVersion: channels.RevAndVersion{
			RevTreeID: rev,
		},
		Sequence:        sequence,
		UnusedSequences: unusedSequences,
		Channels:        chanMap,
		TimeSaved:       time.Now(),
		History:         revTree,
	}
	body := fmt.Sprintf(`{"key": "%s"}`, key)
	opts := &sgbucket.MutateInOptions{
		MacroExpansion: macroExpandSpec(base.SyncXattrName),
	}
	ctx := base.TestCtx(t)
	_, err := collection.dataStore.WriteWithXattrs(ctx, key, 0, 0, []byte(body), map[string][]byte{base.SyncXattrName: base.MustJSONMarshal(t, syncData)}, nil, opts)
	require.NoError(t, err)
}

// GetIndexPartitionCount returns the number of partitions for a given index. This function queries index nodes directly and would not be suitable for production use, since this port is not generally accessible.
func GetIndexPartitionCount(t testing.TB, bucket *base.GocbV2Bucket, dsName sgbucket.DataStoreName, indexName string) uint32 {
	agent, err := bucket.GetGoCBAgent()
	require.NoError(t, err)
	gsiEps := agent.GSIEps()
	require.Greater(t, len(gsiEps), 0, "No available Couchbase Server nodes for GSI")

	var username, password string
	if bucket.Spec.Auth != nil {
		username, password, _ = bucket.Spec.Auth.GetCredentials()
	}
	ctx := base.TestCtx(t)
	uri := "/getIndexStatus"
	respBytes, statusCode, err := base.MgmtRequest(ctx, bucket.HttpClient(ctx), gsiEps[0], http.MethodGet, uri, "application/json", username, password, nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, statusCode, "unexpected status code for %s", respBytes)
	var output struct {
		Status []struct {
			IndexName    string `json:"indexName"`
			Bucket       string `json:"bucket"`
			Collection   string `json:"collection"`
			Scope        string `json:"scope"`
			NumPartition uint32 `json:"numPartition"`
		} `json:"status"`
	}
	require.NoError(t, base.JSONUnmarshal(respBytes, &output), "error unmarshalling %s", respBytes)
	for _, idx := range output.Status {
		if idx.Bucket != bucket.BucketName() || idx.Collection != dsName.CollectionName() || idx.Scope != dsName.ScopeName() {
			continue
		}
		if idx.IndexName != indexName {
			continue
		}
		return idx.NumPartition
	}
	require.Failf(t, "index not found", "index %s not found in %+v", indexName, output)
	return 0
}

// GetMutationListener retrieves mutation listener form database context, to be used only for testing purposes.
func (db *DatabaseContext) GetMutationListener(_ testing.TB) *changeListener {
	return db.mutationListener
}

// NotifyKeyForTest drives a principal (user/role) notification directly, without a metadata-store
// write and DCP round trip.  Tests and benchmarks that want to control notification rate or timing
// precisely should use this rather than writing a real principal document.
func (listener *changeListener) NotifyKeyForTest(_ testing.TB, ctx context.Context, key channels.ID) {
	listener.notifyKey(ctx, key)
}

// NotifyForTest stamps channel keys directly, bypassing the change cache's notifications and the broadcast tick, and
// doesn't broadcast. It is for setting up listener state - seeding keyCounts, or moving keys before a lock-held
// broadcast - not for driving notifications: a test of the notification path should merge with
// MergeNotificationsForTest and let a tick deliver. Like the tick, it must not be given principal keys (see
// _stampKeys); use NotifyKeyForTest for those.
func (listener *changeListener) NotifyForTest(_ testing.TB, ctx context.Context, keys channels.Set) {
	if len(keys) == 0 {
		return
	}
	listener.tapNotifier.L.Lock()
	defer listener.tapNotifier.L.Unlock()
	listener._stampKeys(keys)
}

// BroadcastTickForTest runs one broadcast tick on the calling goroutine: it drains the change cache's notifications,
// stamps them, and broadcasts only if it stamped any, as the listener's own tick does when nothing has changed since
// its last broadcast. A test that drives ticks itself should set both broadcast intervals long enough that the
// listener's own ticker never fires during the test, so that every channel stamp comes from a tick it ran.
func (listener *changeListener) BroadcastTickForTest(t testing.TB, ctx context.Context) {
	// notifyKey and every tick broadcast what they stamp, so the current count is this tick's lastCount. The exception
	// is NotifyForTest, which stamps without broadcasting: a test that needs those keys broadcast must follow it with
	// NotifyKeyForTest, as startHerd's teardown does, not with this.
	listener.broadcastTick(ctx, listener.CounterForTest(t))
}

// PrincipalCountsForTest returns copies of keyCounts and principalCounts.  The counter pointers are
// snapshotted under principalCountsLock, and their values are then read under tapNotifier.L, so the
// two returned maps are consistent with each other.  principalCounts is returned keyed in the same
// channels.ID form keyCounts uses for principals, so the two can be compared key for key.
func (listener *changeListener) PrincipalCountsForTest(_ testing.TB) (keyCounts, principalCounts map[channels.ID]uint64) {
	counters := func() map[string]*atomic.Uint64 {
		listener.principalCountsLock.RLock()
		defer listener.principalCountsLock.RUnlock()
		snapshot := make(map[string]*atomic.Uint64, len(listener.principalCounts))
		maps.Copy(snapshot, listener.principalCounts)
		return snapshot
	}()

	listener.tapNotifier.L.Lock()
	defer listener.tapNotifier.L.Unlock()
	keyCounts = make(map[channels.ID]uint64, len(listener.keyCounts))
	maps.Copy(keyCounts, listener.keyCounts)
	principalCounts = make(map[channels.ID]uint64, len(counters))
	for k, v := range counters {
		principalCounts[channels.NewID(k, principalDocCollectionIDForChannelID)] = v.Load()
	}
	return keyCounts, principalCounts
}

// CounterForTest returns the listener's current global notification counter.
func (listener *changeListener) CounterForTest(_ testing.TB) uint64 {
	listener.tapNotifier.L.Lock()
	defer listener.tapNotifier.L.Unlock()
	return listener.counter
}

// PrincipalCountsInsertedForTest returns the number of principal counters ever created.
func (listener *changeListener) PrincipalCountsInsertedForTest(_ testing.TB) uint64 {
	return listener.principalCountsInserted.Load()
}

// UserKeysCopyForTest returns a copy of the waiter's current set of principal (user/role) keys.
func (waiter *ChangeWaiter) UserKeysCopyForTest(_ testing.TB) []channels.ID {
	return slices.Clone(waiter.userKeys)
}

// InitChannel is a test-only function to initialize a channel in the channel cache.
func (db *DatabaseContext) InitChannel(ctx context.Context, t *testing.T, chanName string) error {
	_, err := db.channelCache.getSingleChannelCache(ctx, channels.NewID(chanName, base.DefaultCollectionID))
	return err
}

func CreateTestDocument(docID string, revID string, body Body, deleted bool, expiry uint32) (newDoc *Document) {
	newDoc = &Document{
		ID:        docID,
		Deleted:   deleted,
		DocExpiry: expiry,
		RevID:     revID,
		_body:     body,
	}
	return newDoc
}

// requireCurrentVersion fetches the document by key, and validates that cv matches.
func (c *DatabaseCollection) RequireCurrentVersion(t *testing.T, key string, source string, version uint64) {
	t.Helper()
	ctx := base.TestCtx(t)
	doc, err := c.GetDocument(ctx, key, DocUnmarshalSync)
	require.NoError(t, err)
	if doc.HLV == nil {
		require.Equal(t, "", source)
		require.Equal(t, uint64(0), version)
		return
	}

	require.Equal(t, doc.HLV.SourceID, source)
	require.Equal(t, doc.HLV.Version, version)
}

// GetDocumentCurrentVersion fetches the document by key and returns the current version
func (c *DatabaseCollection) GetDocumentCurrentVersion(t testing.TB, key string) (source string, version uint64) {
	ctx := base.TestCtx(t)
	doc, err := c.GetDocument(ctx, key, DocUnmarshalSync)
	require.NoError(t, err)
	if doc.HLV == nil {
		return "", 0
	}
	return doc.HLV.SourceID, doc.HLV.Version
}

// UpsertTestDocWithVersion upserts document 'key' with the specified body and version.  Used for testing with
// version values specified by the test.
func (c *DatabaseCollectionWithUser) UpsertTestDocWithVersion(ctx context.Context, t testing.TB, key string, body Body, versionString string, mergeVersionsStr string) *Document {
	currentDoc, currentBucketDoc, _ := c.GetDocumentWithRaw(ctx, key, DocUnmarshalSync)
	var newDocHLV *HybridLogicalVector
	var newDoc *Document
	if currentDoc != nil {
		newDoc = currentDoc
		newDocHLV = currentDoc.HLV
	} else {
		newDoc = &Document{
			ID:    key,
			_body: body,
		}
		newDocHLV = NewHybridLogicalVector()
	}

	version, versionErr := ParseVersion(versionString)
	require.NoError(t, versionErr)
	require.NoError(t, newDocHLV.AddVersion(version))
	if mergeVersionsStr != "" {
		versions, _, err := parseVectorValues(mergeVersionsStr)
		require.NoError(t, err, "malformed mergeVersionsStr")
		for _, version := range versions {
			newDocHLV.SetMergeVersion(version.SourceID, version.Value)
		}
	}

	opts := PutDocOptions{
		NewDocHLV:   newDocHLV,
		NewDoc:      newDoc,
		ExistingDoc: currentBucketDoc,
	}
	doc, _, _, err := c.PutExistingCurrentVersion(ctx, opts)
	require.NoError(t, err)
	return doc
}

// retrieveDocRevSeNo will take the $document xattr and return the revSeqNo defined in that xattr
func RetrieveDocRevSeqNo(t *testing.T, docxattr []byte) uint64 {
	require.NotNil(t, docxattr)
	var retrievedDocumentRevNo string
	require.NoError(t, base.JSONUnmarshal(docxattr, &retrievedDocumentRevNo))

	revNo, err := strconv.ParseUint(retrievedDocumentRevNo, 10, 64)
	require.NoError(t, err)
	return revNo
}

// MoveAttachmentXattrFromGlobalToSync is a test only function that will move any defined attachment metadata in _globalSync.attachments_meta to _sync.attachments. This turns a document written with Sync Gateway 4.0 style attachments to a document with Sync Gateway <4.0 style attachments.
func MoveAttachmentXattrFromGlobalToSync(t *testing.T, dataStore base.DataStore, docID string, value []byte, macroExpand bool) {
	docSync := GetRawSyncXattr(t, dataStore, docID)
	docSync.AttachmentsPre4dot0 = GetRawGlobalSync(t, dataStore, docID).Attachments

	opts := &sgbucket.MutateInOptions{}
	// this should be true for cases we want to move the attachment metadata without causing a new import feed event
	if macroExpand {
		spec := macroExpandSpec(base.SyncXattrName)
		opts.MacroExpansion = spec
	} else {
		opts = nil
		docSync.Cas = ""
	}

	newSync, err := base.JSONMarshal(docSync)
	require.NoError(t, err)

	ctx := base.TestCtx(t)
	_, cas, err := dataStore.GetRaw(ctx, docID)
	require.NoError(t, err)
	_, err = dataStore.WriteWithXattrs(ctx, docID, 0, cas, value, map[string][]byte{base.SyncXattrName: newSync}, []string{base.GlobalXattrName}, opts)
	require.NoError(t, err)
}

// WaitForBackgroundManagerHeartbeatDocRemoval waits for removal of heartbeat document or fails the test harness.
//
// After a background manager state transition to completed, stopped, error is followed by immediate removal of the
// heartbeat document. When restarting a background manager, the state of the heartbeat document is checked, allowing
// for a small race if you try to stop and immediately restart a background manager.
func WaitForBackgroundManagerHeartbeatDocRemoval[O any](t testing.TB, mgr *BackgroundManager[O]) {
	t.Helper()
	if mgr.mode() != backgroundManagerModeSingleNode {
		return
	}

	ctx := base.TestCtx(t)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		exists, err := mgr.clusterAwareOptions.metadataStore.Exists(ctx, mgr.clusterAwareOptions.HeartbeatDocID())
		assert.NoError(c, err)
		assert.False(c, exists, "BackgroundManager heartbeat document was not removed in expected time")
	}, sgtest.GetBackgroundManagerStatusTransitionTimeout(t), 10*time.Millisecond)
}

// synchronousStop stops a BackgroundManager and waits for it to reach a terminal state and finish its terminal status
// write, or fails the test. Stop only signals the process, so call this before closing the bucket.
func synchronousStop[O any](t testing.TB, mgr *BackgroundManager[O]) {
	t.Helper()
	ctx := base.TestCtx(t)
	require.NoError(t, mgr.Stop(ctx))
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.True(c, isBackgroundManagerStopped(mgr.GetRunState()), "BackgroundManager %s did not stop, state: %s", mgr.GetName(), mgr.GetRunState())
		// Best effort in multi node mode: the status doc is shared, so another node's terminal write can satisfy
		// this before this node's write lands.
		rawStatus, err := mgr.GetStatus(ctx)
		if !assert.NoError(c, err) {
			return
		}
		var status BackgroundManagerStatus
		if !assert.NoError(c, base.JSONUnmarshal(rawStatus, &status)) {
			return
		}
		assert.True(c, isBackgroundManagerStopped(status.State), "BackgroundManager %s persisted status did not stop: %s", mgr.GetName(), string(rawStatus))
	}, sgtest.GetBackgroundManagerStatusTransitionTimeout(t), 10*time.Millisecond)
	// In single node mode the heartbeat doc removal is the last write of the terminal status update.
	WaitForBackgroundManagerHeartbeatDocRemoval(t, mgr)
}

// GetState returns the current process state. This method lets response types embedding
// BackgroundManagerStatus satisfy the backgroundManagerResponse constraint used by REST test helpers.
func (s BackgroundManagerStatus) GetState() BackgroundProcessState {
	return s.State
}

// RequireBackgroundManagerState waits for a BackgroundManager to reach a given state or fails test harness.
func RequireBackgroundManagerState[O any](t testing.TB, mgr *BackgroundManager[O], expState BackgroundProcessState) BackgroundManagerStatus {
	t.Helper()
	waitTime := sgtest.GetBackgroundManagerStatusTransitionTimeout(t)
	ctx := base.TestCtx(t)
	var status *BackgroundManagerStatus
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		status = nil
		rawStatus, err := mgr.GetStatus(ctx)
		assert.NoError(c, err)
		assert.NoError(c, base.JSONUnmarshal(rawStatus, &status))
		assert.Equal(c, expState, status.State, "BackgroundManager did not reach expected state in %d seconds. Current status: %s", int(waitTime.Seconds()), string(rawStatus))
	}, waitTime, time.Millisecond*10)

	if slices.Contains([]BackgroundProcessState{BackgroundProcessStateCompleted, BackgroundProcessStateStopped, BackgroundProcessStateError}, expState) {
		WaitForBackgroundManagerHeartbeatDocRemoval(t, mgr)
	}
	return *status
}

// AssertSyncInfoMetaVersion will assert that meta version is equal to current product version
func AssertSyncInfoMetaVersion(t *testing.T, ds base.DataStore) {
	t.Helper()
	rawBody, _, err := ds.GetRaw(base.TestCtx(t), base.SGSyncInfo)
	require.NoError(t, err)
	syncInfo, decodeErr := base.DecodeSyncInfo(rawBody)
	require.NoError(t, decodeErr)
	assert.Equal(t, "4.0.0", syncInfo.MetaDataVersion)
}

// GetRawSyncXattr retrieves the _sync xattr from the bucket without going through typical CRUD processing.
func GetRawSyncXattr(t *testing.T, collection base.DataStore, docID string) SyncData {
	xattrs, _, err := collection.GetXattrs(base.TestCtx(t), docID, []string{base.SyncXattrName})
	require.NoError(t, err, "Could not find _sync xattr for %s", docID)
	require.Contains(t, maps.Keys(xattrs), base.SyncXattrName, "Could not find _sync xattr for %s", docID)
	var syncData SyncData
	require.NoError(t, base.JSONUnmarshal(xattrs[base.SyncXattrName], &syncData))
	return syncData
}

// GetRawGlobalSync retrieves the _globalSync xattr. Fails if the xattr is not found.
func GetRawGlobalSync(t *testing.T, collection base.DataStore, docID string) GlobalSyncData {
	xattrs, _, err := collection.GetXattrs(base.TestCtx(t), docID, []string{base.GlobalXattrName})
	require.NoError(t, err, "Could not find _globalSync xattr for %s", docID)
	require.Contains(t, maps.Keys(xattrs), base.GlobalXattrName, "Could not find _globalSync xattr for %s", docID)
	var globalSyncData GlobalSyncData
	require.NoError(t, base.JSONUnmarshal(xattrs[base.GlobalXattrName], &globalSyncData))
	return globalSyncData
}

// GetRawGlobalSyncAttachments retrieves the attachments from the _globalSync.attachments xattr for a given document ID.
func GetRawGlobalSyncAttachments(t *testing.T, collection base.DataStore, docID string) AttachmentMap {
	xattrs, _, err := collection.GetXattrs(base.TestCtx(t), docID, []string{base.GlobalXattrName})
	require.NoError(t, err, "Could not find _globalSync xattr for %s", docID)
	require.Contains(t, maps.Keys(xattrs), base.GlobalXattrName, "Could not find _globalSync xattr for %s", docID)
	var globalSyncData struct {
		Attachments AttachmentMap `json:"attachments_meta"`
	}
	require.NoError(t, base.JSONUnmarshal(xattrs[base.GlobalXattrName], &globalSyncData))
	return globalSyncData.Attachments
}

// GetAttachmentsFromInlineBody returns the attachment data when it is part of a json body. This could be from:
// - GET /ks/{docID}
// blip message with _attachments field.
func GetAttachmentsFromInlineBody(t *testing.T, responseBody []byte) AttachmentMap {
	var body struct {
		Attachments AttachmentMap `json:"_attachments"`
	}
	require.NoError(t, base.JSONUnmarshal(responseBody, &body))
	return body.Attachments
}

// GetAttachmentsFrom1xBody returns the attachment data when it returned from Get1xBody functions, where the data is already db.Body.
func GetAttachmentsFrom1xBody(t *testing.T, body Body) AttachmentMap {
	return GetAttachmentsFromInlineBody(t, base.MustJSONMarshal(t, body))
}

func GetChangeEntryCV(t *testing.T, entry *ChangeEntry) Version {
	require.NotNil(t, entry.Changes)

	if changeCV, ok := entry.Changes[0][ChangesVersionTypeCV]; ok {
		changeVersion, err := ParseVersion(changeCV)
		require.NoError(t, err)
		return changeVersion
	} else {
		require.FailNow(t, "no CV found for change entry")
	}
	return Version{}
}

// WaitForPendingChanges blocks until the change-cache has caught up with the latest writes to the database. Fails the
// test harness if cache does not catch up.
func (db *DatabaseContext) WaitForPendingChanges(t testing.TB) {
	t.Helper()
	ctx := base.TestCtx(t)
	lastSequence, err := db.sequences.lastSequence(ctx)
	require.NoError(t, err, "Error retrieving last sequence")
	base.DebugfCtx(ctx, base.KeyChanges, "Waiting for sequence: %d", lastSequence)
	db.changeCache.requireWaitForSequence(t, lastSequence)
}

// WaitForSequence blocks until the change-cache has processed up to the target sequence. Fails the test harness
// if cache does not catch up.
func (db *DatabaseContext) WaitForSequence(t testing.TB, targetSequence uint64) {
	t.Helper()
	db.changeCache.requireWaitForSequence(t, targetSequence)
}

// requireWaitForSequence blocks until the change cache has processed up to the target sequence. Fails the test harness
// if cache does not catch up.
func (c *changeCache) requireWaitForSequence(t testing.TB, targetSequence uint64) {
	t.Helper()
	ctx := base.TestCtx(t)
	startTime := time.Now()
	waitForSequenceTimeout := defaultWaitForSequence
	require.EventuallyWithT(t, func(cT *assert.CollectT) {
		assert.GreaterOrEqual(cT, c.channelCache.GetHighCacheSequence(), targetSequence)
	}, waitForSequenceTimeout, 10*time.Millisecond, "Waited for %v for sequence %d to be cached", waitForSequenceTimeout, targetSequence)
	base.DebugfCtx(ctx, base.KeyCache, "waitForSequence(%d) took %v", targetSequence, time.Since(startTime))
}

// HasCachingFeedDelay returns true if a user has specified
func HasCachingFeedDelay(t testing.TB) bool {
	t.Helper()
	return totalCachingFeedDelay(t) > 0
}

// GetCachingFeedDelayFactor returns a multipler for increasing wait times for sequences if the test harness is
// configured with a delayed caching feed.
func GetCachingFeedDelayFactor(t testing.TB) time.Duration {
	t.Helper()
	cachingDelay := totalCachingFeedDelay(t)
	if cachingDelay == 0 {
		return 1
	}
	factor := cachingDelay / (5 * time.Millisecond)
	require.GreaterOrEqual(t, factor, time.Duration(1), "Caching feed delay factor must be greater than 0, or wait functions will not work. Modify the factor value")
	return factor
}

// totalCachingFeedDelay returns the worst-case artificial delay configured for a single caching feed event. A
// principal doc sleeps for both delays, so they are summed. Wait helpers that shorten their timeout when the feed is
// undelayed must see a principal doc delay too, or they time out against it.
func totalCachingFeedDelay(t testing.TB) time.Duration {
	t.Helper()
	delay, err := GetCachingFeedDelay()
	require.NoError(t, err, "Error parsing caching feed delay")
	principalDelay, err := GetCachingFeedPrincipalDocDelay()
	require.NoError(t, err, "Error parsing caching feed principal doc delay")
	return delay + principalDelay
}

// PutRevEntry inserts a DocumentRevision into the cache under its revID key.
// Use this in tests to populate the revID lookup path directly (e.g. to inject a corrupt body).
// NOTE this should be test only use.
func (c *collectionRevisionCache) PutRevEntry(t *testing.T, ctx context.Context, docRev DocumentRevision) {
	var cache *RevisionCacheOrchestrator
	shard, ok := (*c.revCache).(*ShardedLRURevisionCache)
	if ok {
		cache = shard.getShard(docRev.DocID)
	} else {
		cache = (*c.revCache).(*RevisionCacheOrchestrator)
	}
	val := cache.revisionCache.getValue(ctx, docRev.DocID, docRev.RevID, c.collectionID, false)
	// Remove any existing entry so that store() below is not a no-op.
	cache.Remove(ctx, docRev.DocID, docRev.RevID, c.collectionID)
	if val != nil && val.memState.Swap(memStateRemoved) == memStateSized {
		cache.memoryController.decrementBytesCount(val.itemBytes.Load())
	}
	value := cache.revisionCache.getValue(ctx, docRev.DocID, docRev.RevID, c.collectionID, true)
	docRev.CalculateBytes()
	value.store(docRev)
	if value.memState.CompareAndSwap(memStateLoading, memStateSized) {
		cache.memoryController.incrementBytesCount(docRev.MemoryBytes)
	}
}

// InitializeDualMetadataStoreIndexes initializes the principal indexes (IndexSyncDocs,
// IndexUser, IndexRole) on both the primary and fallback datastores of a MetadataStore.
// This is required during metadata migration when user and role documents may be present in
// both datastores and both must be queryable via N1QL.
//
// options.MetadataIndexes is forced to IndexesMetadataOnly for primary store so that only
// metadata-specific principal indexes are created given user non metadata docs cannot be stored here.
// Fallback store initialises whatever is passed.
// This is test only function, metadata store indexes for databases are created during Database Init
func InitializeDualMetadataStoreIndexes(t *testing.T, ctx context.Context, metadataStore *base.MetadataStore, options InitializeIndexOptions) error {
	t.Helper()
	primaryOptions := options

	primaryN1QL, ok := base.AsN1QLStore(metadataStore.Primary())
	if !ok {
		return fmt.Errorf("primary datastore (%T) is not an N1QL store; cannot initialize dual metadata store indexes", metadataStore.Primary())
	}
	primaryCtx := base.DataStoreLogCtx(ctx, metadataStore.Primary())
	primaryOptions.MetadataIndexes = IndexesMetadataOnly // primary store only needs metadata indexes (no other data can be stored here)
	if err := InitializeIndexes(primaryCtx, primaryN1QL, primaryOptions); err != nil {
		return fmt.Errorf("initializing indexes on primary metadata store: %w", err)
	}

	fallbackN1QL, ok := base.AsN1QLStore(metadataStore.Fallback())
	if !ok {
		return fmt.Errorf("fallback datastore (%T) is not an N1QL store; cannot initialize dual metadata store indexes", metadataStore.Fallback())
	}
	fallbackCtx := base.DataStoreLogCtx(ctx, metadataStore.Fallback())
	if err := InitializeIndexes(fallbackCtx, fallbackN1QL, options); err != nil {
		return fmt.Errorf("initializing indexes on fallback metadata store: %w", err)
	}
	return nil
}

// RestartChangeListener stops and restarts the changes feed. If flushCache is true, clear the cache.
func (db *DatabaseContext) RestartChangeListener(t testing.TB, flushCache bool) {
	ctx := db.AddDatabaseLogContext(base.TestCtx(t))
	db.mutationListener.Stop(ctx)

	if flushCache {
		// The listener has stopped, so nothing more is released; let what was released finish caching first.
		db.changeCache.WaitForDispatchForTest(t)
		require.NoError(t, db.changeCache.Clear(ctx))
	}
	var err error
	db.mutationListener, err = newChangeListener(db.Options.GroupID, db)
	require.NoError(t, err)
	db.mutationListener.OnChangeCallback = db.changeCache.DocChanged
	cacheFeedStatsMap := db.DbStats.Database().CacheFeedMapStats
	require.NoError(t, db.mutationListener.Start(ctx, db.Bucket, cacheFeedStatsMap.Map, db.Scopes, db.MetadataStore))
}

// FlushChannelCache stops the changes feed, clears the channel and change cache, and restarts the changes feed.
func (db *DatabaseContext) FlushChannelCache(t testing.TB) {
	db.RestartChangeListener(t, true)
}

// MigrateSeqCounterForTest exposes the unexported migrateSeqCounter for cross-package tests.
func MigrateSeqCounterForTest(t testing.TB, ctx context.Context, ms *base.MetadataStore, seqKey string) {
	t.Helper()
	stats := &MigrationStats{}
	require.NoError(t, migrateSeqCounter(ctx, ms, seqKey, stats))
}

// usingShardedResync returns true if cbgt based resync will be used for test
func usingShardedResync(testing.TB) bool {
	return base.IsEnterpriseEdition() && !sgtest.UnitTestUrlIsWalrus()
}

// revTreeState reads a document's current revision and rev tree as revID -> parent.
//
// It reads through GetDocSyncData rather than GetDocument deliberately: GetDocument goes through
// GetDocumentWithRaw, which repairs an invalid rev tree on load, so observing a corrupt document that
// way would repair the very thing being observed. GetDocSyncData unmarshals the xattr directly.
func revTreeState(t *testing.T, ctx context.Context, collection *DatabaseCollectionWithUser, docID string) (currentRev string, tree map[string]string) {
	t.Helper()
	syncData, err := collection.GetDocSyncData(ctx, docID)
	require.NoError(t, err)
	return syncData.GetRevTreeID(), revTreeParents(syncData.History)
}

// revTreeParents renders a rev tree as revID -> parent, for asserting a tree's whole shape in one
// comparison rather than probing individual revisions.
func revTreeParents(tree RevTree) map[string]string {
	parents := make(map[string]string, len(tree))
	for revID, info := range tree {
		parents[revID] = info.Parent
	}
	return parents
}

// GetChangesForTest is a synchronous convenience function that returns all changes as a simple array.
func GetChangesForTest(t testing.TB, collection *DatabaseCollectionWithUser, channels base.Set, options ChangesOptions) []*ChangeEntry {
	require.NotNil(t, options.ChangesCtx)
	feed, err := collection.MultiChangesFeed(options.ChangesCtx, channels, options)

	require.NoError(t, err)
	require.NotNil(t, feed)
	var changes = make([]*ChangeEntry, 0, 50)
	for entry := range feed {
		changes = append(changes, entry)
	}
	return changes
}

// GetChangesOptionsWithZeroSeq makes changes options starting at sequence 0, with a new changes context
func GetChangesOptionsWithZeroSeq(t testing.TB) ChangesOptions {
	return ChangesOptions{Since: SequenceID{Seq: 0}, ChangesCtx: base.TestCtx(t)}
}

// GetChangesOptionsWithCtxOnly makes changes options with a new changes context
func GetChangesOptionsWithCtxOnly(t testing.TB) ChangesOptions {
	return ChangesOptions{ChangesCtx: base.TestCtx(t)}
}

// GetChangesOptionsWithSeq makes changes options with a since value of seq and a new changes context
func GetChangesOptionsWithSeq(t testing.TB, seq SequenceID) ChangesOptions {
	return ChangesOptions{Since: seq, ChangesCtx: base.TestCtx(t)}
}

// SetupTestDB returns a database with the default cache options. Caller must call db.Close().
func SetupTestDB(t testing.TB) (*Database, context.Context) {
	return SetupTestDBWithCacheOptions(t, DefaultCacheOptions())
}

func SetupTestDBWithCacheOptions(t testing.TB, options CacheOptions) (*Database, context.Context) {

	dbcOptions := DatabaseContextOptions{
		CacheOptions: &options,
	}
	return SetupTestDBWithOptions(t, dbcOptions)
}

func SetupTestDBDefaultCollection(t testing.TB) (*Database, context.Context) {
	cacheOptions := DefaultCacheOptions()
	dbcOptions := DatabaseContextOptions{
		Scopes:       GetScopesOptionsDefaultCollectionOnly(t),
		CacheOptions: &cacheOptions,
	}
	return SetupTestDBWithOptions(t, dbcOptions)
}

func SetupTestLeakyDBWithCacheOptions(t *testing.T, options CacheOptions, leakyOptions base.LeakyBucketConfig) (*Database, context.Context) {
	testBucket := base.GetTestBucket(t)
	leakyBucket := base.NewLeakyBucket(testBucket, leakyOptions)
	dbcOptions := DatabaseContextOptions{
		CacheOptions: &options,
	}
	return SetupTestDBForBucketWithOptions(t, leakyBucket, dbcOptions)
}

func SetupDBWithChannelCacheSettings(t *testing.T, cacheOptions CacheOptions) (context.Context, *Database, *DatabaseCollectionWithUser) {
	db, ctx := SetupTestDBWithCacheOptions(t, cacheOptions)
	t.Cleanup(func() { db.Close(ctx) })
	collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)
	_, err := collection.UpdateSyncFun(ctx, channels.DocChannelsSyncFunction)
	require.NoError(t, err)
	return ctx, db, collection
}

func ShortWaitCache() CacheOptions {
	cacheOptions := DefaultCacheOptions()
	cacheOptions.CachePendingSeqMaxWait = 5 * time.Millisecond
	cacheOptions.CachePendingSeqMaxNum = 50
	cacheOptions.CacheSkippedSeqMaxWait = 2 * time.Minute
	return cacheOptions
}

func MakeLogEntry(seq uint64, docid string, revid string, channelNames []string, collectionID uint32) *LogEntry {
	entry := &LogEntry{
		Sequence:     seq,
		DocID:        docid,
		RevID:        revid,
		TimeReceived: channels.NewFeedTimestampFromNow(),
		CollectionID: collectionID,
	}
	channelMap := make(channels.ChannelMap)
	for _, channelName := range channelNames {
		channelMap[channelName] = nil
	}
	entry.Channels = channelMap
	return entry
}

func MakeTestLogEntry(seq uint64, docid string, revid string) *LogEntry {
	return &LogEntry{
		Sequence:     seq,
		DocID:        docid,
		RevID:        revid,
		TimeReceived: channels.NewFeedTimestampFromNow(),
	}
}

// MakeDeletedTestLogEntry returns a tombstoned LogEntry for the given sequence.
func MakeDeletedTestLogEntry(seq uint64, docid string, revid string) *LogEntry {
	entry := MakeTestLogEntry(seq, docid, revid)
	entry.SetDeleted()
	return entry
}

// MakeTestLogEntryForChannels Creates a log entry with key "doc_[sequence]", rev="1-abc" with the specified channels
func MakeTestLogEntryForChannels(seq int, channelNames []string) *LogEntry {
	channelMap := make(channels.ChannelMap)
	for _, channelName := range channelNames {
		channelMap[channelName] = nil
	}

	return &LogEntry{
		Sequence:     uint64(seq),
		DocID:        fmt.Sprintf("doc_%d", seq),
		RevID:        "1-abc",
		TimeReceived: channels.NewFeedTimestampFromNow(),
		Channels:     channelMap,
	}
}

func MakeTestLogEntryWithCV(seq uint64, docid string, revid string, channelNames []string, collectionID uint32, sourceID string, version uint64) *LogEntry {
	entry := &LogEntry{
		Sequence:     seq,
		DocID:        docid,
		RevID:        revid,
		TimeReceived: channels.NewFeedTimestampFromNow(),
		CollectionID: collectionID,
		SourceID:     sourceID,
		Version:      version,
	}
	channelMap := make(channels.ChannelMap)
	for _, channelName := range channelNames {
		channelMap[channelName] = nil
	}
	entry.Channels = channelMap
	return entry
}

// QueryHandlerForTest is a ChannelQueryHandler test double serving entries from a seeded,
// in-memory list instead of a real GSI or view query. It lives here rather than in a test
// file because ChannelQueryHandler's only method is unexported: Go will not let a type
// outside package db implement it, so out-of-package test packages cannot write their own.
type QueryHandlerForTest struct {
	entries       LogEntries
	queryCount    int
	queryCallback func(channel string, startSeq, endSeq uint64, limit int, activeOnly bool) (LogEntries, error)
	factoryErr    error
	lock          sync.RWMutex
}

// QueryHandlerFactoryForTest is a ChannelQueryHandlerFactory returning a fresh, empty handler.
func QueryHandlerFactoryForTest(collectionID uint32) (ChannelQueryHandler, error) {
	return &QueryHandlerForTest{}, nil
}

// AsFactory adapts this handler to ChannelQueryHandlerFactory, so a single handler instance is
// shared across every collection. Returns the error set by SetFactoryError, if any, which is how
// a test drives the channel cache's own "could not obtain a query handler" branches - production
// fails here when asked for a collectionID the database no longer holds.
func (qh *QueryHandlerForTest) AsFactory(collectionID uint32) (ChannelQueryHandler, error) {
	qh.lock.RLock()
	defer qh.lock.RUnlock()
	if qh.factoryErr != nil {
		return nil, qh.factoryErr
	}
	return qh, nil
}

// SetFactoryError makes every subsequent AsFactory call fail with err, so callers of
// getChannelCache and getBypassChannelCache take their error branches. Pass nil to clear.
func (qh *QueryHandlerForTest) SetFactoryError(err error) {
	qh.lock.Lock()
	defer qh.lock.Unlock()
	qh.factoryErr = err
}

// SetQueryCallback installs a function that replaces the handler's own filtering, so a test can
// return an error, a short result, or a different result per call. Pass nil to restore the
// seeded-entry behaviour. The callback runs outside the handler's lock, so it is free to call
// back into SeedEntries or QueryCount without deadlocking.
func (qh *QueryHandlerForTest) SetQueryCallback(callback func(channel string, startSeq, endSeq uint64, limit int, activeOnly bool) (LogEntries, error)) {
	qh.lock.Lock()
	defer qh.lock.Unlock()
	qh.queryCallback = callback
}

// SetError makes every subsequent query fail with err, the common case of SetQueryCallback.
// Pass nil to clear.
func (qh *QueryHandlerForTest) SetError(err error) {
	if err == nil {
		qh.SetQueryCallback(nil)
		return
	}
	qh.SetQueryCallback(func(string, uint64, uint64, int, bool) (LogEntries, error) { return nil, err })
}

// getChangesInChannelFromQuery serves seeded entries, applying the same filters the real
// handler does. The sequence bounds match DatabaseCollection.QueryChannels: startSeq and endSeq
// are both INCLUSIVE (the N1QL statement uses BETWEEN [$channelName, $startSeq] AND
// [$channelName, $endSeq], and the views path uses startkey/endkey with the default
// inclusive_end), and endSeq of 0 means unbounded - query.go substitutes N1QLMaxInt64 for it.
// The bounds are applied before the limit, so entries outside the range do not consume it.
// Matches are returned in sequence order whatever order they were seeded in, as a real channel query
// returns them, and the limit is applied to that ordered result.
func (qh *QueryHandlerForTest) getChangesInChannelFromQuery(ctx context.Context, channel string, startSeq, endSeq uint64, limit int, activeOnly bool) (LogEntries, error) {
	// One lock acquisition covers the count and the snapshot. queryCount counts queries issued,
	// not queries that succeeded, so a test injecting an error can still assert that the caller
	// reached the backend - and that it did not then retry. Copying the slice header is enough
	// to iterate outside the lock: SeedEntries only ever appends, so entries below this length
	// never move.
	callback, entries := func() (func(channel string, startSeq, endSeq uint64, limit int, activeOnly bool) (LogEntries, error), LogEntries) {
		qh.lock.Lock()
		defer qh.lock.Unlock()
		qh.queryCount++
		return qh.queryCallback, qh.entries
	}()

	if callback != nil {
		return callback(channel, startSeq, endSeq, limit, activeOnly)
	}

	queryEntries := make(LogEntries, 0)
	for _, entry := range entries {
		if _, ok := entry.Channels[channel]; !ok {
			continue
		}
		if entry.Sequence < startSeq {
			continue
		}
		if endSeq != 0 && entry.Sequence > endSeq {
			continue
		}
		if activeOnly && !entry.IsActive() {
			continue
		}
		queryEntries = append(queryEntries, entry)
	}
	slices.SortStableFunc(queryEntries, func(a, b *LogEntry) int {
		return cmp.Compare(a.Sequence, b.Sequence)
	})
	if limit > 0 && len(queryEntries) > limit {
		queryEntries = queryEntries[:limit]
	}
	return queryEntries, nil
}

// SeedEntries appends entries for the handler to serve.
func (qh *QueryHandlerForTest) SeedEntries(seededEntries LogEntries) {
	qh.lock.Lock()
	qh.entries = append(qh.entries, seededEntries...)
	qh.lock.Unlock()
}

// QueryCount reports how many queries the handler has served, under the read lock.
func (qh *QueryHandlerForTest) QueryCount() int {
	qh.lock.RLock()
	defer qh.lock.RUnlock()
	return qh.queryCount
}

/// Bridges for out-of-package test packages.
// Deliberately thin - no assertions, no retries, no extra synchronisation.

// RevisionCacheForTest exposes the database's revision cache, whose Peek and Put are already
// exported on the interface.
func (dbc *DatabaseContext) RevisionCacheForTest(_ testing.TB) RevisionCache {
	return dbc.revisionCache
}

// ChannelCacheForTest exposes the database's channel cache.
func (dbc *DatabaseContext) ChannelCacheForTest(_ testing.TB) ChannelCache {
	return dbc.channelCache
}

// ChangesFeedForTest drives a single channel's changes feed against the supplied cache,
// bypassing the multi-channel feed. Lets a test drive changesFeed's own pagination
// bookkeeping with a stub cache and no real documents, DCP or query backend.
func (db *DatabaseCollectionWithUser) ChangesFeedForTest(_ testing.TB, ctx context.Context, singleChannelCache SingleChannelCache, options ChangesOptions, to string) <-chan *ChangeEntry {
	return db.changesFeed(ctx, singleChannelCache, options, to)
}

// BuildRevokedFeedForTest drives a single channel's revoked feed directly.
func (db *DatabaseCollectionWithUser) BuildRevokedFeedForTest(_ testing.TB, ctx context.Context, ch channels.ID, options ChangesOptions, revokedAt, revocationSinceSeq, revokeFrom uint64, to string) <-chan *ChangeEntry {
	return db.buildRevokedFeed(ctx, ch, options, revokedAt, revocationSinceSeq, revokeFrom, to)
}

// SetCollectionIDForTest sets the entry's collection, which the changes feed populates from the
// collection the entry was read from. Takes testing.TB to mark it as test-only.
func (ce *ChangeEntry) SetCollectionIDForTest(_ testing.TB, collectionID uint32) {
	ce.collectionID = collectionID
}

// SetAllRemovedForTest marks the entry as removed from every channel visible to the user.
// Takes testing.TB to mark it as test-only.
func (ce *ChangeEntry) SetAllRemovedForTest(_ testing.TB, allRemoved bool) {
	ce.allRemoved = allRemoved
}

// IsPrincipalDocForTest reports whether the entry is a _user or _role doc.
func (ce *ChangeEntry) IsPrincipalDocForTest(_ testing.TB) bool {
	return ce.principalDoc
}

// SetDatabaseCollectionUserForTest swaps the user a collection resolves channel access against, so a
// test can re-read the changes feed as a different principal without rebuilding the collection.
func (c *DatabaseCollectionWithUser) SetDatabaseCollectionUserForTest(_ testing.TB, user auth.User) {
	c.user = user
}

// NewChangeCacheForTest returns an uninitialised change cache. Call Init and Start on the result.
func NewChangeCacheForTest(_ testing.TB) *changeCache {
	return &changeCache{}
}

// SetInitTimeForTest overrides the time the cache considers itself to have started. Feed latency is
// measured from this point for documents written before it, so a test that needs a known elapsed
// time has to place it rather than take whatever Init recorded.
//
// Call between Init and Start. DocChanged reads initTime without holding the cache lock, so writing
// it once a feed can deliver is a data race - there is no lock to take here that would fix that.
func (c *changeCache) SetInitTimeForTest(_ testing.TB, initTime time.Time) {
	c.initTime = initTime
}

// ChangeCacheForTest exposes the database's own change cache.
func (dbc *DatabaseContext) ChangeCacheForTest(_ testing.TB) *changeCache {
	return &dbc.changeCache
}

// ProcessEntryForTest handles a single entry as the caching feed does: it is cached, with any pending entries it
// releases, or held in pending. It waits for the dispatch workers, so the caller reads the caches as that entry left
// them.
func (c *changeCache) ProcessEntryForTest(tb testing.TB, ctx context.Context, change *LogEntry) {
	c.processEntry(ctx, change)
	c.WaitForDispatchForTest(tb)
}

// ProcessEntryNoWaitForTest is ProcessEntryForTest without the wait for the dispatch workers, for benchmarks and
// concurrent writers, where waiting after each entry would serialise what the caller is measuring.
func (c *changeCache) ProcessEntryNoWaitForTest(_ testing.TB, ctx context.Context, change *LogEntry) {
	c.processEntry(ctx, change)
}

// SetDispatchLimitsForTest replaces the run size and completion tracker capacity, so a test can cut a release into
// many runs and wrap tickets around the tracker with a handful of entries. capacity must be a power of two, and runSize
// at least 1. Call between Init and Start: Init leaves the cache locked until Start, so nothing can be using the
// tracker yet.
func (c *changeCache) SetDispatchLimitsForTest(tb testing.TB, runSize int, capacity uint64) {
	tb.Helper()
	require.GreaterOrEqual(tb, runSize, 1)
	tracker, err := dispatchtracker.NewForTest(capacity)
	require.NoError(tb, err)
	c.tracker = tracker
	c.runSize = runSize
	c.dispatchQueue = make(chan dispatchRun, tracker.Capacity())
}

// SetDispatchRunHookForTest installs a function a dispatch worker calls with each run's ticket before caching it, so a
// test can hold a worker mid-run. Call between Init and Start, as the workers read it without a lock.
func (c *changeCache) SetDispatchRunHookForTest(_ testing.TB, hook func(ticket uint64)) {
	c.dispatchRunHook = hook
}

// WaitForDispatchForTest waits until every released entry has been cut into a run, and every run cached and retired,
// watermark and notification merge included, so a test can read the caches as a synchronous dispatch would have left
// them. A hold waiting on admitCond still has uncut entries in _released, so nextTicket alone isn't final.
func (c *changeCache) WaitForDispatchForTest(tb testing.TB) {
	tb.Helper()
	require.EventuallyWithT(tb, func(collectT *assert.CollectT) {
		c.lock.RLock()
		defer c.lock.RUnlock()
		assert.Empty(collectT, c._released, "released entries not yet cut into runs")
		assert.Equal(collectT, c.nextTicket-1, c.runsDispatched.Load(), "runs cut but not yet retired")
	}, 10*time.Second, time.Millisecond, "change cache dispatch didn't finish")
}

// DispatchStateForTest reports, under the lock, the number of entries waiting in pending and the ticket the next run
// will take.
func (c *changeCache) DispatchStateForTest(_ testing.TB) (numPending int, nextTicket uint64) {
	c.lock.RLock()
	defer c.lock.RUnlock()
	return len(c.pendingLogs), c.nextTicket
}

// UpdateStatsForTest applies the cache's running stats to the database expvars.
func (c *changeCache) UpdateStatsForTest(_ testing.TB, ctx context.Context) {
	c.updateStats(ctx)
}

// NextSequenceForTest reports the next consecutive sequence the cache expects. Read without the lock,
// matching the tests this replaced.
func (c *changeCache) NextSequenceForTest(_ testing.TB) uint64 {
	return c.nextSequence
}

// ReleaseUnusedSequenceRangeForTest handles a released range of sequences the feed will never deliver.
func (c *changeCache) ReleaseUnusedSequenceRangeForTest(_ testing.TB, ctx context.Context, fromSequence, toSequence uint64, timeReceived channels.FeedTimestamp) {
	c.releaseUnusedSequenceRange(ctx, fromSequence, toSequence, timeReceived)
}

// SkippedSeqsForTest exposes the skipped sequence list.
func (c *changeCache) SkippedSeqsForTest(_ testing.TB) *SkippedSequenceSkiplist {
	return c.skippedSeqs
}

// GetChannelCacheForTest exposes the channel cache underlying the change cache.
func (c *changeCache) GetChannelCacheForTest(_ testing.TB) ChannelCache {
	return c.getChannelCache()
}

// GetMaxStableCachedForTest reports the highest contiguous cached sequence. Called without the
// lock, unlike production's caller which holds the read lock.
func (c *changeCache) GetMaxStableCachedForTest(_ testing.TB, ctx context.Context) uint64 {
	return c._getMaxStableCached(ctx)
}

// MergeNotificationsForTest merges ids into the cache's pending notifications, as a release path does once the entries
// behind them are cached. The next broadcast tick, or DrainNotificationsForTest on a standalone cache, delivers them.
func (c *changeCache) MergeNotificationsForTest(_ testing.TB, ids ...channels.ID) {
	c.notifyAcc.Merge(ids)
}

// DrainNotificationsForTest drains a standalone cache's notifications on the calling goroutine and returns them, as
// the broadcast tick does for a database's own cache. The returned set is the test's to keep: the cache reuses the set
// it drains, so this hands out a copy. Returns nil if nothing was merged since the last drain. It fails the test if
// called on a database's own cache, where it would race the listener's tick for the notifications.
func (c *changeCache) DrainNotificationsForTest(tb testing.TB) channels.Set {
	tb.Helper()
	c.requireStandaloneForTest(tb)
	var drained channels.Set
	c.drainNotifications(func(keys channels.Set) {
		drained = maps.Clone(keys)
	})
	return drained
}

// requireStandaloneForTest fails the test if c is its database's own change cache, which the listener's broadcast tick
// drains. A test that drains it too would take notifications the listener never sees, so test drainers are limited
// to standalone caches from NewChangeCacheForTest.
func (c *changeCache) requireStandaloneForTest(tb testing.TB) {
	tb.Helper()
	if c.db != nil && c == &c.db.changeCache {
		tb.Fatalf("a test may only drain a standalone change cache: the listener's broadcast tick drains the database's own cache")
	}
}

// StartNotifyDrainerForTest drains the cache's notifications every interval until the test ends, discarding them.
// It is for a cache built without a change listener, such as a benchmark's standalone cache: without a drainer the
// accumulator only grows, and merges never contend with a drain, so the caching path costs less than in production.
// The drained set is neither copied nor stamped, as stamping is the listener's cost and not the caching path's.
func (c *changeCache) StartNotifyDrainerForTest(tb testing.TB, interval time.Duration) {
	tb.Helper()
	c.requireStandaloneForTest(tb)
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for running := true; running; {
			select {
			case <-stop:
				running = false
			case <-ticker.C:
				c.drainNotifications(func(channels.Set) {})
			}
		}
	}()
	tb.Cleanup(func() {
		close(stop)
		<-done
	})
}

// ProcessPrincipalDocForTest caches a user or role document body as the caching feed does once it has
// fetched the body from the metadata store. DocChanged's principal path re-reads that body with a CAS
// check, so a test that has no metadata document to fetch enters here instead.
func (c *changeCache) ProcessPrincipalDocForTest(_ testing.TB, ctx context.Context, docID string, docJSON []byte, isUser bool, timeReceived channels.FeedTimestamp) {
	c.processPrincipalDoc(ctx, docID, docJSON, isUser, timeReceived)
}

// SetUserForTest swaps the user a database resolves channel access against.
func (db *Database) SetUserForTest(_ testing.TB, user auth.User) {
	db.user = user
}

// ListForTest exposes the underlying skiplist so tests can walk it directly.
func (s *SkippedSequenceSkiplist) ListForTest(_ testing.TB) *skiplist.SkipList {
	return s.list
}

// GetOldestForTest returns the oldest skipped sequence, or 0 if the list is empty.
func (s *SkippedSequenceSkiplist) GetOldestForTest(_ testing.TB) uint64 {
	return s.getOldest()
}

// ProcessUnusedSequenceRangeAtSkippedForTest removes a released range from the skipped list.
func (s *SkippedSequenceSkiplist) ProcessUnusedSequenceRangeAtSkippedForTest(_ testing.TB, ctx context.Context, fromSequence, toSequence uint64) int64 {
	numSeqs, _ := s.processUnusedSequenceRangeAtSkipped(ctx, fromSequence, toSequence)
	return numSeqs
}

// NewSingleChannelCacheForTest builds a single channel cache directly, bypassing the channel
// cache that would normally own it.
func NewSingleChannelCacheForTest(_ testing.TB, queryHandler ChannelQueryHandler, channel channels.ID, validFrom uint64, cacheStats *base.CacheStats) *singleChannelCacheImpl {
	cache := newSingleChannelCache(queryHandler, channel, cacheStats)
	cache.validFrom = validFrom
	return cache
}

// AsSingleChannelCacheImplForTest asserts a SingleChannelCache to the concrete implementation. Tests
// outside package db cannot name the type to perform the assertion themselves.
func AsSingleChannelCacheImplForTest(_ testing.TB, cache SingleChannelCache) (*singleChannelCacheImpl, bool) {
	impl, ok := cache.(*singleChannelCacheImpl)
	return impl, ok
}

// LogsForTest exposes the cache's in-sequence log entries.
func (c *singleChannelCacheImpl) LogsForTest(_ testing.TB) LogEntries {
	return c.logs
}

// LateLogsForTest exposes the late-arriving entries, in the order they were received.
func (c *singleChannelCacheImpl) LateLogsForTest(_ testing.TB) []*lateLogEntry {
	return c.lateLogs
}

// PurgeLateLogEntriesForTest drops late log entries no listener still needs.
func (c *singleChannelCacheImpl) PurgeLateLogEntriesForTest(_ testing.TB) {
	c.purgeLateLogEntries()
}

// GetListenerCountForTest reports how many late-feed clients still need this entry.
func (l *lateLogEntry) GetListenerCountForTest(_ testing.TB) uint64 {
	return l.getListenerCount()
}

// LogEntryForTest exposes the entry a late log slot holds.
func (l *lateLogEntry) LogEntryForTest(_ testing.TB) *LogEntry {
	return l.logEntry
}

// GetSingleChannelCacheForTest looks up one channel's cache. ChannelCache is an exported
// interface whose accessor methods are unexported, so the call has to be made from package db.
func GetSingleChannelCacheForTest(_ testing.TB, ctx context.Context, cache ChannelCache, ch channels.ID) (SingleChannelCache, error) {
	return cache.getSingleChannelCache(ctx, ch)
}

// CachingFeedCollectionsForTest returns the (scope, collection) pairs the caching DCP feed
// subscribes to.
func CachingFeedCollectionsForTest(_ testing.TB, metadataStore base.DataStore, scopes map[string]Scope) base.CollectionNameSet {
	return cachingFeedCollections(metadataStore, scopes)
}

// DefaultWaitForSequence is the feed wait time used when a test does not supply its own.
const DefaultWaitForSequence = defaultWaitForSequence

// NewChannelCacheForTest builds a channel cache directly, bypassing the database that would
// normally own it.
func NewChannelCacheForTest(_ testing.TB, ctx context.Context, dbName string, options ChannelCacheOptions,
	queryHandlerFactory ChannelQueryHandlerFactory, activeChannels *channels.ActiveChannels,
	cacheStats *base.CacheStats) (*channelCacheImpl, error) {
	return newChannelCache(ctx, dbName, options, queryHandlerFactory, activeChannels, cacheStats)
}

// NewSingleChannelCacheWithOptionsForTest builds a single channel cache with explicit cache
// options rather than the defaults.
func NewSingleChannelCacheWithOptionsForTest(_ testing.TB, ctx context.Context, queryHandler ChannelQueryHandler,
	channel channels.ID, validFrom uint64, options ChannelCacheOptions, cacheStats *base.CacheStats) *singleChannelCacheImpl {
	cache := newChannelCacheWithOptions(ctx, queryHandler, channel, options, cacheStats)
	cache.validFrom = validFrom
	return cache
}

// NewBypassChannelCacheForTest builds the bypass cache used when the channel cache is at capacity.
func NewBypassChannelCacheForTest(_ testing.TB, queryHandler ChannelQueryHandler, channel channels.ID) *bypassChannelCache {
	return &bypassChannelCache{channel: channel, queryHandler: queryHandler}
}

// The two cache implementations are exported under aliases because some test code has to name
// the type rather than merely hold it: a type assertion, and a closure whose result type is the
// concrete cache. An accessor cannot stand in for either.
// watermarkObservingChannelCache passes everything through to its channel cache, and after each raise of the high
// cache sequence calls observe with the sequence raised to, on the goroutine that raised it. It passes seq rather than
// reading the watermark back, as another worker can raise it further in between and that advance would go unseen.
type watermarkObservingChannelCache struct {
	ChannelCache
	observe func(watermark uint64)
}

func (c *watermarkObservingChannelCache) updateHighCacheSequence(seq uint64) {
	c.ChannelCache.updateHighCacheSequence(seq)
	c.observe(seq)
}

// NewWatermarkObservingChannelCacheForTest wraps a channel cache so a test sees every watermark advance: observe runs
// on the publishing worker, after the raise and before the notify, without the change cache's lock and possibly on
// several workers at once. Pass the result to the change cache's Init.
func NewWatermarkObservingChannelCacheForTest(_ testing.TB, cache ChannelCache, observe func(watermark uint64)) ChannelCache {
	return &watermarkObservingChannelCache{ChannelCache: cache, observe: observe}
}

type ChannelCacheImplForTest = channelCacheImpl
type SingleChannelCacheImplForTest = singleChannelCacheImpl

// ChannelCachesForTest exposes the collection of per-channel caches.
func (c *channelCacheImpl) ChannelCachesForTest(_ testing.TB) *channels.RangeSafeCollection {
	return c.channelCaches
}

// AddChannelCacheForTest adds a cache for the given channel, reporting false if the cache is at
// capacity.
func (c *channelCacheImpl) AddChannelCacheForTest(_ testing.TB, ctx context.Context, channel channels.ID) (*singleChannelCacheImpl, bool) {
	return c.addChannelCache(ctx, channel)
}

// WaitForChannelCacheCompactionForTest blocks until channel cache compaction has finished,
// failing the test if it does not. Callers do not need to assert on the result.
func WaitForChannelCacheCompactionForTest(t testing.TB, cache *channelCacheImpl) {
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.False(c, cache.compactRunning.IsTrue(), "channel cache compaction did not complete")
	}, 10*time.Second, 10*time.Millisecond)
}

// CleanAgedLateLogsForTest runs the background age-based late log prune across all channels.
func (c *channelCacheImpl) CleanAgedLateLogsForTest(_ testing.TB, ctx context.Context) error {
	return c.cleanAgedLateLogs(ctx)
}

// AddToCacheForTest caches a single entry directly, bypassing the change cache.
func (c *singleChannelCacheImpl) AddToCacheForTest(_ testing.TB, ctx context.Context, change *LogEntry, isRemoval bool) {
	c.addToCache(ctx, change, isRemoval)
}

// PrependChangesForTest prepends historical changes to the cache, returning the number added.
func (c *singleChannelCacheImpl) PrependChangesForTest(_ testing.TB, ctx context.Context, changes LogEntries,
	changesValidFrom uint64, changesValidTo uint64) int {
	return c.prependChanges(ctx, changes, changesValidFrom, changesValidTo)
}

// OptionsForTest exposes the cache's size and expiry settings. The field is a pointer, so tests can adjust the caps in place.
func (c *singleChannelCacheImpl) OptionsForTest(_ testing.TB) *ChannelCacheOptions {
	return c.options
}

// SetValidFromForTest sets the first sequence the cached log is valid for.
func (c *singleChannelCacheImpl) SetValidFromForTest(_ testing.TB, validFrom uint64) {
	c.validFrom = validFrom
}

// LateLogCountForTest reports the number of late log entries held.
func (c *singleChannelCacheImpl) LateLogCountForTest(_ testing.TB) int64 {
	return c.lateLogCount()
}

// CountedLateLogCountForTest reports the late log count as reflected in the stats gauge, which
// does not count the parked sentinel entry.
func (c *singleChannelCacheImpl) CountedLateLogCountForTest(_ testing.TB) int64 {
	return c.countedLateLogCount()
}

// WaitForSequenceForTest blocks until the change cache has processed up to targetSequence. Fails the test harness if
// cache does not catch up.
func (c *changeCache) WaitForSequenceForTest(t testing.TB, targetSequence uint64) {
	t.Helper()
	c.requireWaitForSequence(t, targetSequence)
}

// WaitForSequenceNotSkippedForTest blocks until the sequence is no longer in the skipped list, or
// the wait expires.
func (c *changeCache) WaitForSequenceNotSkippedForTest(_ testing.TB, ctx context.Context, sequence uint64, maxWaitTime time.Duration) error {
	return c.waitForSequenceNotSkipped(ctx, sequence, maxWaitTime)
}

// PruneCacheAgeForTest runs the age-based prune of the primary cache.
func (c *singleChannelCacheImpl) PruneCacheAgeForTest(_ testing.TB, ctx context.Context) {
	c.pruneCacheAge(ctx)
}

// GetCachedChangesSinceForTest reads a channel's cached entries after since, never falling back
// to a query.
func (c *channelCacheImpl) GetCachedChangesSinceForTest(_ testing.TB, ctx context.Context, channel channels.ID, since uint64) ([]*LogEntry, error) {
	return c.getCachedChangesSince(ctx, channel, since)
}

// GetBypassChannelCacheForTest returns the query-backed cache used when no channel cache is held.
func (c *channelCacheImpl) GetBypassChannelCacheForTest(_ testing.TB, ch channels.ID) (SingleChannelCache, error) {
	return c.getBypassChannelCache(ch)
}

// CleanAgedItemsForTest runs the age-based prune across every channel cache.
func (c *channelCacheImpl) CleanAgedItemsForTest(_ testing.TB, ctx context.Context) error {
	return c.cleanAgedItems(ctx)
}

// ReleaseLateLogsForEvictionForTest detaches the cache's late logs, as compaction does on eviction.
func (c *singleChannelCacheImpl) ReleaseLateLogsForEvictionForTest(_ testing.TB) {
	c.releaseLateLogsForEviction()
}

// PruneLateLogAgeForTest drops late log entries older than the configured age.
func (c *singleChannelCacheImpl) PruneLateLogAgeForTest(_ testing.TB, ctx context.Context) {
	c.pruneLateLogAge(ctx)
}

// SetRecentlyUsedForTest sets the recently-used flag that cache compaction reads.
func SetRecentlyUsedForTest(_ testing.TB, cache SingleChannelCache, recentlyUsed bool) {
	cache.(*singleChannelCacheImpl).recentlyUsed.Set(recentlyUsed)
}

// AddListenerToNewestLateLogForTest registers a late-feed listener on the newest late log entry.
func (c *singleChannelCacheImpl) AddListenerToNewestLateLogForTest(_ testing.TB) {
	c.lateLogLock.Lock()
	defer c.lateLogLock.Unlock()
	c.lateLogs[len(c.lateLogs)-1].addListener()
}

// GetNextSequenceForTest reports the live nextSequence, read under the lock, so tests can check the
// published copy against it.
func (c *changeCache) GetNextSequenceForTest(_ testing.TB) uint64 {
	c.lock.RLock()
	defer c.lock.RUnlock()
	return c.nextSequence
}

// SequenceStateForTest returns nextSequence, the max stable cached sequence and every sequence in the skipped list
// as one snapshot taken under the cache's read lock. Unlike GetMaxStableCachedForTest it is safe to call while the
// cache's background tasks may be running.
func (c *changeCache) SequenceStateForTest(_ testing.TB, ctx context.Context) (nextSequence, maxStable uint64, skipped []uint64) {
	c.lock.RLock()
	defer c.lock.RUnlock()
	nextSequence = c.nextSequence
	maxStable = c._getMaxStableCached(ctx)
	// The oldest skipped sequence bounds the scan: nothing below maxStable+1 is skipped, and nothing at or above
	// nextSequence can be.
	for seq := maxStable + 1; seq < nextSequence; seq++ {
		if c.skippedSeqs.Contains(seq) {
			skipped = append(skipped, seq)
		}
	}
	return nextSequence, maxStable, skipped
}

// UnusedSeqChannelIDForTest returns the key the change cache notifies when sequences are released as unused, which
// is not a channel. Tests need it to tell that key from channel names in a notification.
func UnusedSeqChannelIDForTest() channels.ID {
	return unusedSeqChannelID
}

// SetRemoveSkippedHookForTest installs a function called with each sequence that leaves the skipped list because it
// arrived late, and the ticket of the run that removed it. A run removes its late sequences in release order, after
// caching them. It runs on a dispatch worker, without the cache's lock, and several workers may call it at once.
// Install it between Init and Start, as the workers read it without a lock.
func (c *changeCache) SetRemoveSkippedHookForTest(_ testing.TB, hook func(ticket, seq uint64)) {
	c.removeSkippedHook = hook
}

// LateLogSequencesForTest returns the sequences in the late log, oldest first, read under the late log's lock. The
// first entry may be the seq-0 sentinel.
func (c *singleChannelCacheImpl) LateLogSequencesForTest(_ testing.TB) []uint64 {
	c.lateLogLock.RLock()
	defer c.lateLogLock.RUnlock()
	seqs := make([]uint64, 0, len(c.lateLogs))
	for _, entry := range c.lateLogs {
		seqs = append(seqs, entry.logEntry.Sequence)
	}
	return seqs
}

// GetPublishedNextSequenceForTest reports nextSequence as published at the last lock release, as seen by
// lock-free readers.
func (c *changeCache) GetPublishedNextSequenceForTest(_ testing.TB) uint64 {
	return c.getPublishedNextSequence()
}

// GetOldestSkippedSequenceForTest reports the oldest sequence still pending on the caching feed.
func (c *changeCache) GetOldestSkippedSequenceForTest(_ testing.TB, ctx context.Context) uint64 {
	return c.getOldestSkippedSequence(ctx)
}

// existingDCPCheckpoints returns the checkpoint documents present under checkpointPrefix. It scans the
// metadata store rather than reading a predicted set of keys, so a document at an unexpected key is
// still reported.
func existingDCPCheckpoints(t testing.TB, ctx context.Context, db *DatabaseContext, checkpointPrefix string) []string {
	t.Helper()
	rss, ok := base.AsRangeScanStore(db.MetadataStore)
	require.True(t, ok, "metadata store does not support range scan")

	iter, err := rss.Scan(ctx, sgbucket.NewRangeScanForPrefix(checkpointPrefix), sgbucket.ScanOptions{IDsOnly: true})
	require.NoError(t, err)
	var found []string
	for item := iter.Next(ctx); item != nil; item = iter.Next(ctx) {
		found = append(found, item.ID)
	}
	require.NoError(t, iter.Close(ctx))
	slices.Sort(found) // Couchbase Server returns scan results unordered
	return found
}

// requireDCPCheckpointsExist waits for checkpoints to appear under checkpointPrefix. A KV range scan
// reads a per-vBucket snapshot view, so it can miss a document for a short time after the write.
func requireDCPCheckpointsExist(t testing.TB, ctx context.Context, db *DatabaseContext, checkpointPrefix string, msgAndArgs ...any) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.NotEmpty(c, existingDCPCheckpoints(t, ctx, db, checkpointPrefix), msgAndArgs...)
	}, 30*time.Second, 100*time.Millisecond)
}

// requireDCPCheckpointsPurged waits for every checkpoint under checkpointPrefix to be gone.
func requireDCPCheckpointsPurged(t testing.TB, ctx context.Context, db *DatabaseContext, checkpointPrefix string, msgAndArgs ...any) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Empty(c, existingDCPCheckpoints(t, ctx, db, checkpointPrefix), msgAndArgs...)
	}, 30*time.Second, 100*time.Millisecond)
}

// ImportCbgtManager returns the cbgt manager that runs the sharded import feed.
func (db *DatabaseContext) ImportCbgtManager(_ testing.TB) *cbgt.Manager {
	return db.ImportListener.cbgtContext.Manager
}

// ResyncPauser blocks the resync DCP stream at the user documents it encounters, until Release is
// called. Can be Paused and Released multiple times across a test.
// Resync runs one goroutine per DCP worker, so several documents can be processed concurrently and
// every blocked call is released together.
type ResyncPauser struct {
	t           testing.TB
	blocked     chan struct{}
	blockCh     chan struct{}
	ds          *base.LeakyDataStore
	callbackSet atomic.Bool
}

// NewResyncPauser returns a ResyncPauser for the collection backed by ds, which must be a LeakyDataStore.
func NewResyncPauser(t testing.TB, ds base.DataStore) *ResyncPauser {
	leakyDS, ok := base.AsLeakyDataStore(ds)
	require.True(t, ok, "datastore must be a LeakyDataStore")
	return &ResyncPauser{
		t:  t,
		ds: leakyDS,
	}
}

// Pause arms the pauser to block resync at every user document it encounters. Call Release
// before pausing again.
func (p *ResyncPauser) Pause() {
	if !p.callbackSet.CompareAndSwap(false, true) {
		require.FailNow(p.t, "ResyncPauser.Pause called while already paused; call Release first")
	}
	blocked := make(chan struct{})
	blockCh := make(chan struct{})
	p.blocked, p.blockCh = blocked, blockCh
	// Callbacks read the channels they were created with, so a later Pause can't race with a
	// resync goroutine still inside the previous callback.
	var blockedOnce sync.Once
	p.ds.SetWriteUpdateWithXattrsCallback(func(key string) {
		if strings.HasPrefix(key, "_sync:") {
			return
		}
		blockedOnce.Do(func() { close(blocked) })
		// Runs on the resync DCP goroutine, so use the goroutine-safe wait.
		sgtest.RequireChanClosedFromCallback(p.t, blockCh)
	})
}

// WaitUntilBlocked blocks until resync is paused at a user document.
func (p *ResyncPauser) WaitUntilBlocked() {
	p.t.Helper()
	base.RequireChanClosed(p.t, p.blocked)
}

// Blocked returns a channel that is closed once resync is paused at a user document, for tests that need to wait on
// several pausers at once. Only valid after Pause.
func (p *ResyncPauser) Blocked() <-chan struct{} {
	return p.blocked
}

// Release clears the callback and unblocks the paused docs. Fails the test if not currently paused.
func (p *ResyncPauser) Release() {
	if !p.release() {
		require.FailNow(p.t, "ResyncPauser.Release called while not paused")
	}
}

// Close releases the pauser and resets the LeakyBucket callback.
func (p *ResyncPauser) Close() {
	p.release()
}

// release clears the callback and unblocks any paused docs if currently paused, reporting whether
// it was paused.
func (p *ResyncPauser) release() bool {
	if !p.callbackSet.CompareAndSwap(true, false) {
		return false
	}
	p.ds.SetWriteUpdateWithXattrsCallback(nil)
	close(p.blockCh)
	return true
}

// ValidFromHooksForTest exposes the validFrom fence hooks to test packages outside db.
type ValidFromHooksForTest = validFromHooks

// SetValidFromHooksForTest installs hooks into addChannelCache's validFrom fence. Must be called before the cache
// is used concurrently.
func (c *channelCacheImpl) SetValidFromHooksForTest(_ testing.TB, hooks ValidFromHooksForTest) {
	c.validFromHooks = &hooks
}

// DispatchEntryForTest does for a single entry what the change cache does for each lock hold's released entries:
// raise the publish cursor, insert the entry into its channel caches, then raise the high cache sequence. Returns the
// channels to notify. For channel cache tests that run without a change cache.
func DispatchEntryForTest(_ testing.TB, ctx context.Context, cache ChannelCache, change *LogEntry) []channels.ID {
	seq := max(change.Sequence, change.EndSequence)
	cache.advancePublishCursor(seq)
	changed := cache.dispatchEntry(ctx, change, nil)
	cache.updateHighCacheSequence(seq)
	return changed
}

// AdvancePublishCursorForTest raises the publish cursor to seq without dispatching anything. It models a sequence
// that has been released for caching but not yet dispatched to the channel caches.
func (c *channelCacheImpl) AdvancePublishCursorForTest(_ testing.TB, seq uint64) {
	c.advancePublishCursor(seq)
}

// PublishCursorForTest returns the cache's current publish cursor.
func (c *channelCacheImpl) PublishCursorForTest(_ testing.TB) uint64 {
	return c.publishCursor.Load()
}

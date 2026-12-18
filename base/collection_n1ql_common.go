/*
Copyright 2021-Present Couchbase, Inc.

Use of this software is governed by the Business Source License included in
the file licenses/BSL-Couchbase.txt.  As of the Change Date specified in that
file, in accordance with the Business Source License, use of this software will
be governed by the Apache License, Version 2.0, included in the file
licenses/APL2.txt.
*/

package base

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/couchbase/gocb/v2"
	sgbucket "github.com/couchbase/sg-bucket"
	pkgerrors "github.com/pkg/errors"
)

// gocb v1 and v2 have distinct declarations of consistency mode, but values are consistent
// for options used by SG (NotBounded, RequestPlus).  Defining our own version here to avoid
// versioned gocb imports outside of bucket/collection implementations.
type ConsistencyMode int

const (
	// NotBounded indicates no data consistency is required.
	NotBounded = ConsistencyMode(1)
	// RequestPlus indicates that request-level data consistency is required.
	RequestPlus = ConsistencyMode(2)
)

type WaitForIndexesOnlineOption int8

const (
	// WaitForIndexesDefault will wait a standard amount of time for indexes to come online
	WaitForIndexesDefault WaitForIndexesOnlineOption = iota

	// WaitForIndexesFailfast will fail immediately if the indexes are not online
	WaitForIndexesFailfast
	// WaitForIndexesInfinite will wait an indefinite amount of time for indexes to come online, or until the context is cancelled.
	WaitForIndexesInfinite
)

// N1QLStore defines the set of operations Sync Gateway uses to manage and interact with N1QL
type N1QLStore interface {
	GetName() string
	ScopeName() string
	CollectionName() string
	BuildDeferredIndexes(ctx context.Context, indexSet []string) error
	CreateIndex(ctx context.Context, indexName string, expression string, filterExpression string, options *N1qlIndexOptions) error
	CreateIndexIfNotExists(ctx context.Context, indexName string, expression string, filterExpression string, options *N1qlIndexOptions) error
	CreatePrimaryIndex(ctx context.Context, indexName string, options *N1qlIndexOptions) error
	DropIndex(ctx context.Context, indexName string) error
	ExplainQuery(ctx context.Context, statement string, params map[string]any) (plan map[string]any, err error)
	GetIndexMeta(ctx context.Context, indexName string) (exists bool, meta *IndexMeta, err error)
	Query(ctx context.Context, statement string, params map[string]any, consistency ConsistencyMode, adhoc bool) (results sgbucket.QueryResultIterator, err error)
	IsErrNoResults(error) bool
	EscapedKeyspace() string
	IndexMetaBucketID() string
	IndexMetaScopeID() string
	IndexMetaKeyspaceID() string
	BucketName() string
	WaitForIndexesOnline(ctx context.Context, indexNames []string, option WaitForIndexesOnlineOption) error

	// executeQuery performs the specified query without any built-in retry handling and returns the resultset
	executeQuery(statement string) (sgbucket.QueryResultIterator, error)

	// executeStatement executes the specified statement and closes the response, returning any errors received.
	executeStatement(statement string) error

	// getIndexes retrieves all index names, used by test harness
	GetIndexes() (indexes []string, err error)

	// waitUntilQueryServiceReady waits until the query service is ready to accept requests
	waitUntilQueryServiceReady(timeout time.Duration) error

	sgbucket.BucketStoreFeatureIsSupported
}

func ExplainQuery(ctx context.Context, store N1QLStore, statement string, params map[string]any) (plan map[string]any, err error) {
	explainStatement := fmt.Sprintf("EXPLAIN %s", statement)
	explainResults, explainErr := store.Query(ctx, explainStatement, params, RequestPlus, true)

	if explainErr != nil {
		return nil, explainErr
	}

	firstRow := explainResults.NextBytes(ctx)
	err = explainResults.Close(ctx)
	if err != nil {
		return nil, err
	}

	unmarshalErr := JSONUnmarshal(firstRow, &plan)
	return plan, unmarshalErr
}

type indexManager struct {
	cluster        *gocb.QueryIndexManager
	collection     *gocb.CollectionQueryIndexManager
	bucketName     string
	scopeName      string
	collectionName string
}

func (im *indexManager) GetAllIndexes() ([]gocb.QueryIndex, error) {
	opts := &gocb.GetAllQueryIndexesOptions{}

	if im.collection != nil {
		return im.collection.GetAllIndexes(opts)
	}
	// ScopeName and CollectionName options are deprecated (and skipped for staticcheck) as of gocb v2.7.0
	// (GOCBC-1391). When these run on more than a single collection (CBG-3026) this should be replaced with
	// a N1QL query rather than a gocb call.
	opts.ScopeName = im.scopeName           // nolint:staticcheck
	opts.CollectionName = im.collectionName // nolint:staticcheck
	return im.cluster.GetAllIndexes(im.bucketName, opts)
}

// CreateIndex issues a CREATE INDEX query in the N1QLStore keyspace, using the form:
//
//	CREATE INDEX indexName ON bucket.Name(expression) WHERE filterExpression WITH options
//
// Sample usage with resulting statement:
//
//	  CreateIndex("myIndex", "field1, field2, nested.field", "field1 > 0", N1qlIndexOptions{numReplica:1})
//	CREATE INDEX myIndex on myBucket(field1, field2, nested.field) WHERE field1 > 0 WITH {"numReplica":1}
func CreateIndex(ctx context.Context, store N1QLStore, indexName string, expression string, filterExpression string, options *N1qlIndexOptions) error {
	return createIndex(ctx, store, indexName, expression, filterExpression, false, options)
}

// CreateIndexIfNotExists issues a CREATE INDEX query in the N1QLStore keyspace, using the form:
//
//	CREATE INDEX indexName ON bucket.Name(expression) IF NOT EXISTS WHERE filterExpression WITH options
//
// Sample usage with resulting statement:
//
//	  CreateIndex("myIndex", "field1, field2, nested.field", "field1 > 0", N1qlIndexOptions{numReplica:1})
//	CREATE INDEX myIndex on myBucket(field1, field2, nested.field) WHERE field1 > 0 WITH {"numReplica":1}
func CreateIndexIfNotExists(ctx context.Context, store N1QLStore, indexName string, expression string, filterExpression string, options *N1qlIndexOptions) error {
	return createIndex(ctx, store, indexName, expression, filterExpression, true, options)
}

// createIndex is a common function for CreateIndex and CreateIndexIfNotExists
func createIndex(ctx context.Context, store N1QLStore, indexName string, expression string, filterExpression string, ifNotExists bool, options *N1qlIndexOptions) error {
	var ifNotExistsStr string
	// Server 7.1+ - we can still safely _not_ use this when it's not available, because we have equivalent error handling inside this function to swallow `ErrAlreadyExists`.
	// Would still prefer to use it when we can, to guard us against future error string changes, which is why we do both conditionally.
	if ifNotExists && store.IsSupported(sgbucket.BucketStoreFeatureN1qlIfNotExistsDDL) {
		ifNotExistsStr = " IF NOT EXISTS"
	}

	// Add filter expression, when present
	var filterExpressionStr string
	if filterExpression != "" {
		filterExpressionStr = " WHERE " + filterExpression
	}
	var partitionExpresionStr string
	if options.NumPartitions != nil && *options.NumPartitions > 1 {
		partitionExpresionStr = " PARTITION BY HASH(META().id)"
	}

	createStatement := fmt.Sprintf("CREATE INDEX `%s`%s ON %s(%s)%s %s", indexName, ifNotExistsStr, store.EscapedKeyspace(), expression, partitionExpresionStr, filterExpressionStr)

	// Replace any KeyspaceQueryToken references in the index expression
	createStatement = strings.ReplaceAll(createStatement, KeyspaceQueryToken, store.EscapedKeyspace())

	createErr := createIndexFromStatement(ctx, store, indexName, createStatement, options)
	if IsIndexAlreadyExistsError(createErr) || IsCreateDuplicateIndexError(createErr) {
		// Pre-7.1 compatibility: Swallow this error like Server does when specifying `IF NOT EXISTS`
		if ifNotExists {
			return nil
		}
		return ErrAlreadyExists
	}
	return createErr
}

func CreatePrimaryIndex(ctx context.Context, store N1QLStore, indexName string, options *N1qlIndexOptions) error {
	createStatement := fmt.Sprintf("CREATE PRIMARY INDEX `%s` ON %s", indexName, store.EscapedKeyspace())
	return createIndexFromStatement(ctx, store, indexName, createStatement, options)
}

// ErrIndexBackgroundRetry is returned when an index creation operation returned an error but just needs to wait for a server-side readiness or retry.
var ErrIndexBackgroundRetry = errors.New("Indexer error - waiting for server background retry")

func createIndexFromStatement(ctx context.Context, store N1QLStore, indexName string, createStatement string, options *N1qlIndexOptions) error {

	if options != nil {
		withClause, marshalErr := JSONMarshal(options)
		if marshalErr != nil {
			return marshalErr
		}
		createStatement = fmt.Sprintf(`%s with %s`, createStatement, withClause)
	}

	TracefCtx(ctx, KeyQuery, "Attempting to create index %q using statement: [%s]", indexName, UD(createStatement))

	err := store.executeStatement(createStatement)
	if err == nil {
		return nil
	}

	if IsIndexerRetryIndexError(err) || IsCreateDuplicateIndexError(err) {
		DebugfCtx(ctx, KeyQuery, "Index %q is already being created on server: %v", indexName, err)
		return fmt.Errorf("%w: %s", ErrIndexBackgroundRetry, err.Error())
	}

	return pkgerrors.WithStack(RedactErrorf("Error creating index with statement: %s.  Error: %v", UD(createStatement), err))
}

// Waits for index to exist/not exist.  Used in response to background create/drop processing by server.
func waitForIndexExistence(ctx context.Context, store N1QLStore, indexName string, shouldExist bool) error {

	worker := func() (shouldRetry bool, err error, value any) {
		// GetIndexMeta has its own error retry handling,
		// but keep the retry logic up here for checking if the index exists.
		exists, _, err := store.GetIndexMeta(ctx, indexName)
		if err != nil {
			return false, err, nil
		}
		// If it's in the desired state, we're done
		if exists == shouldExist {
			return false, nil, nil
		}
		// Retry
		return true, nil, nil
	}

	// Kick off retry loop
	err, _ := RetryLoop(ctx, "waitForIndexExistence", worker, CreateMaxDoublingSleeperFunc(25, 100, 15000))
	if err != nil {
		return pkgerrors.Wrapf(err, "Error during waitForIndexExistence for index %s", indexName)
	}

	return nil
}

// buildIndexNotFoundRecreateAfter is the number of BUILD INDEX attempts that may fail with "not found" before
// BuildDeferredIndexesWithRecreate stops treating it as a propagation delay and creates the indexes again.
// The recreate runs on the 3rd attempt, after sleeps of about 1s and 2s, so a new index has about 3s on average to
// show up in system:indexes.
const buildIndexNotFoundRecreateAfter = 3

// BuildDeferredIndexes issues a build command for any deferred sync gateway indexes associated with the N1QLStore keyspace.
func BuildDeferredIndexes(ctx context.Context, s N1QLStore, indexSet []string) error {
	return BuildDeferredIndexesWithRecreate(ctx, s, indexSet, nil)
}

// BuildDeferredIndexesWithRecreate issues a build command for the given deferred indexes. If the build keeps failing
// with an index not found error, recreate is called before each later attempt so that an index whose create was lost
// on the server is created again. recreate must be safe to repeat (e.g. CREATE INDEX ... IF NOT EXISTS). With a nil
// recreate, only the build is retried.
func BuildDeferredIndexesWithRecreate(ctx context.Context, s N1QLStore, indexSet []string, recreate func(context.Context) error) error {
	if len(indexSet) == 0 {
		return nil
	}

	InfofCtx(ctx, KeyQuery, "Building deferred indexes: %v", indexSet)

	// An index not found error usually means a newly created index has not shown up in system:indexes yet, which a
	// short wait fixes. It can also mean the create never happened: when two nodes send the same
	// CREATE INDEX ... IF NOT EXISTS at once, the indexers can reject both as duplicates while Query still reports
	// success to both. Retrying the build alone can't fix that, so after a few attempts the indexes are created again.
	worker := func(state RetryState) (shouldRetry bool, err error, value any) {
		err = buildIndexes(ctx, s, indexSet)
		if !IsIndexNotFoundError(err) {
			return err != nil, err, nil
		}
		// A missing keyspace also reads "not found", but creating its indexes again can't succeed and each recreate
		// runs the full CREATE INDEX retry loop, so only the build is retried.
		if recreate == nil || state.Attempt < buildIndexNotFoundRecreateAfter || isKeyspaceNotFoundError(err) {
			DebugfCtx(ctx, KeyQuery, "Index not found error when building indexes - will retry: %v", err)
			return true, err, nil
		}
		WarnfCtx(ctx, "Index not found when building indexes after %d attempts - the index may not have been created, creating indexes again: %v", state.Attempt, err)
		if recreateErr := recreate(ctx); recreateErr != nil {
			WarnfCtx(ctx, "Error creating indexes again - will retry: %v", recreateErr)
		}
		return true, err, nil
	}
	// Initial retry about 1s, doubling to about 30s, for 20 attempts (about 8m in total). Every node starting the
	// same database runs this loop, often in step, so jitter spreads out their builds and their index re-creates -
	// two nodes re-creating the same index at the same moment is the race that makes a create get lost.
	sleeper := CreateMaxDoublingJitterSleeperFunc(20, 1000, 30000)
	err, _ := RetryLoopWithOptions(ctx, "BuildDeferredIndexes", worker, sleeper)
	if err != nil {
		return err
	}

	return nil
}

// BuildIndexes executes a BUILD INDEX statement in the N1QLStore keyspace, using the form:
//
//	BUILD INDEX ON `bucket.Name`(`index1`, `index2`, ...)
func buildIndexes(ctx context.Context, s N1QLStore, indexNames []string) error {
	if len(indexNames) == 0 {
		return nil
	}

	// Not using strings.Join because we want to escape each index name
	indexNameList := StringSliceToN1QLArray(indexNames, "`")

	buildStatement := fmt.Sprintf("BUILD INDEX ON %s(%s)", s.EscapedKeyspace(), indexNameList)
	err := s.executeStatement(buildStatement)

	if IsIndexerRetryBuildError(err) {
		InfofCtx(ctx, KeyQuery, "Indexer returned error that will be automatically retried by the index service - waiting for that to complete. Error:%v", err)
		return nil
	}
	return err
}

// IndexMeta represents a Couchbase GSI index.
type IndexMeta struct {
	Name  string `json:"name"`  // name of the index
	State string `json:"state"` // can be online, building, pending, online, offline, etc
}

type getIndexMetaRetryValues struct {
	exists bool
	meta   IndexMeta
}

func GetIndexMeta(ctx context.Context, store N1QLStore, indexName string) (exists bool, meta *IndexMeta, err error) {
	worker := func() (shouldRetry bool, err error, value *getIndexMetaRetryValues) {
		metas, err := GetIndexesMeta(ctx, store, []string{indexName})
		if err != nil {
			// retry
			WarnfCtx(ctx, "Error from GetIndexMeta for index %s: %v will retry", indexName, err)
			return true, err, nil
		}
		meta, exists := metas[indexName]
		return false, nil, &getIndexMetaRetryValues{
			exists: exists,
			meta:   meta,
		}
	}

	// Kick off retry loop
	err, val := RetryLoop(ctx, "GetIndexMeta", worker, CreateMaxDoublingSleeperFunc(25, 100, 15000))
	if err != nil {
		return false, nil, pkgerrors.Wrapf(err, "Error during GetIndexMeta for index %s", indexName)
	}

	return val.exists, &val.meta, nil
}

// GetIndexesMeta returns the status of a given set of indexes as a map. If an index is not present, the value will be omitted from the map.
func GetIndexesMeta(ctx context.Context, store N1QLStore, indexNames []string) (map[string]IndexMeta, error) {
	if indexNames == nil {
		return nil, fmt.Errorf("Must specify index names")
	}
	whereIndexes := make([]string, 0, len(indexNames))
	for _, indexName := range indexNames {
		whereIndexes = append(whereIndexes, strconv.Quote(indexName))
	}
	statement := fmt.Sprintf("SELECT name,state FROM system:indexes WHERE indexes.name IN [%s] AND indexes.keyspace_id = '%s'", strings.Join(whereIndexes, ","), store.IndexMetaKeyspaceID())
	if store.IndexMetaBucketID() != "" {
		statement += fmt.Sprintf(" AND indexes.bucket_id = '%s'", store.IndexMetaBucketID())
	}
	if store.IndexMetaScopeID() != "" {
		statement += fmt.Sprintf(" AND indexes.scope_id = '%s'", store.IndexMetaScopeID())
	}
	results, err := store.executeQuery(statement)
	if store.IsErrNoResults(err) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	defer func() {
		err := results.Close(ctx)
		if err != nil {
			WarnfCtx(ctx, "Error closing results from GetIndexesMeta: %v", err)
		}
	}()

	indexes := make(map[string]IndexMeta)
	var meta IndexMeta
	for results.Next(ctx, &meta) {
		indexes[meta.Name] = meta
	}
	return indexes, nil
}

// DropIndex drops the specified index from the N1QLStore keyspace.
func DropIndex(ctx context.Context, store N1QLStore, indexName string) error {
	statement := fmt.Sprintf("DROP INDEX default:%s.`%s`", store.EscapedKeyspace(), indexName)

	err := store.executeStatement(statement)
	if err != nil && !IsIndexerRetryIndexError(err) {
		return err
	}

	if IsIndexerRetryIndexError(err) {
		InfofCtx(ctx, KeyQuery, "Indexer error dropping index - waiting for server background retry.  Error:%v", err)
		// Wait for bucket to be dropped in background before returning
		return waitForIndexExistence(ctx, store, indexName, false)
	}

	return err
}

// GetAllN1QLStores returns all N1QL stores in the bucket, including the mobile system collection
// (_system._mobile).
func GetAllN1QLStores(ctx context.Context, bucket Bucket) ([]N1QLStore, error) {
	dataStores, err := GetAllDataStores(ctx, bucket)
	if err != nil {
		return nil, err
	}

	n1qlStores := make([]N1QLStore, 0, len(dataStores))
	for _, ds := range dataStores {
		ns, ok := AsN1QLStore(ds)
		if !ok {
			return nil, RedactErrorf("%s.%s.%s is not a N1QLStore is of type %T", MD(ds.GetName()), MD(ds.ScopeName()), MD(ds.CollectionName()), ds)
		}
		n1qlStores = append(n1qlStores, ns)
	}
	return n1qlStores, nil
}

// AsN1QLStore tries to return the given DataStore as a N1QLStore.
func AsN1QLStore(dataStore DataStore) (N1QLStore, bool) {

	switch typedDataStore := withoutKVOpCounting(dataStore).(type) {
	case *Collection:
		return typedDataStore, true
	case *LeakyDataStore:
		return typedDataStore, true
	default:
		// bail out for unrecognised/unsupported data store types
		return nil, false
	}
}

// Index not found errors (returned by DropIndex) don't have a specific N1QL error code - they are of the form:
//
//	[5000] GSI index testIndex_not_found not found.
//
// Stuck with doing a string compare to differentiate between 'not found' and other errors
func IsIndexNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "not found")
}

// isKeyspaceNotFoundError returns true for a query error about a keyspace that does not exist, of the form:
//
//	Keyspace not found in CB datastore: default:bucket.scope.collection
func isKeyspaceNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "Keyspace not found")
}

// 'IsIndexerRetry' type errors are of the form:
// error:[5000] GSI CreateIndex() - cause: Encountered transient error.  Index creation will be retried in background.  Error: Index testIndex_value will retry building in the background for reason: Bucket test_data_bucket In Recovery.
// error:[5000] GSI Drop() - cause: Fail to drop index on some indexer nodes.  Error=Encountered error when dropping index: Indexer In Recovery. Drop index will be retried in background.
// error:[5000] BuildIndexes - cause: Build index fails.  %vIndex testIndexDeferred will retry building in the background for reason: Build Already In Progress. Bucket test_data_bucket.
//
// https://issues.couchbase.com/browse/MB-19358 is filed to request improved indexer error codes for these scenarios (and others)
func IsIndexerRetryIndexError(err error) bool {
	if err == nil {
		return false
	}
	retryableStrings := []string{
		"will retry",
		"will be retried",
		// [{\"code\":5000,\"message\":\"GSI Drop() - cause: Fail to Drop Index due to internal errors. Cleanup may happen in the background.  Error=DeleteScheduleCreateToken:*:Rev mismatch.\"}]
		"Drop Index due to internal errors. Cleanup may happen in the background",
	}
	for _, s := range retryableStrings {
		if strings.Contains(err.Error(), s) {
			return true
		}
	}
	return false
}

func IsCreateDuplicateIndexError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "duplicate index name")
}

func IsIndexerRetryBuildError(err error) bool {
	if err == nil {
		return false
	}
	if strings.Contains(err.Error(), "will retry") || strings.Contains(err.Error(), "will be retried") {
		return true
	}
	return false
}

func IsIndexAlreadyExistsError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "already exists")
}

// Check for transient indexer errors (can be retried)
func isTransientIndexerError(err error) bool {
	if err == nil {
		return false
	} else if strings.Contains(err.Error(), "Indexer rollback") {
		return true
	} else if IsIndexerRetryBuildError(err) {
		return true
	}

	return false
}

func SlowQueryLog(ctx context.Context, startTime time.Time, threshold time.Duration, messageFormat string, args ...any) {
	if elapsed := time.Since(startTime); elapsed > threshold {
		InfofCtx(ctx, KeyQuery, messageFormat+" took "+elapsed.String(), args...)
	}
}

// Converts to a format like `value1`,`value2` when quote=`
func StringSliceToN1QLArray(values []string, quote string) string {
	if len(values) == 0 {
		return ""
	}
	asString := fmt.Sprintf("%s%s%s", quote, values[0], quote)
	for i := 1; i < len(values); i++ {
		asString = fmt.Sprintf("%s,%s%s%s", asString, quote, values[i], quote)
	}
	return asString
}

// gocbResultRaw wraps a raw gocb result (both view and n1ql) to implement
// the sgbucket.QueryResultIterator interface
type gocbResultRaw interface {

	// NextBytes returns the next row as bytes.
	NextBytes() []byte

	// Err returns any errors that have occurred on the stream
	Err() error

	// Close marks the results as closed, returning any errors that occurred during reading the results.
	Close() error

	// MetaData returns any meta-data that was available from this query as bytes.
	MetaData() ([]byte, error)
}

// GoCBQueryIterator wraps a gocb v2 ViewResultRaw to implement sgbucket.QueryResultIterator
type gocbRawIterator struct {
	rawResult                  gocbResultRaw
	concurrentQueryOpLimitChan chan struct{}
}

// Unmarshal a single result row into valuePtr, and then close the iterator
func (i *gocbRawIterator) One(ctx context.Context, valuePtr any) error {
	if !i.Next(ctx, valuePtr) {
		err := i.Close(ctx)
		if err != nil {
			return nil
		}
		return gocb.ErrNoResult
	}

	// Ignore any errors occurring after we already have our result
	//  - follows approach used by gocb v1 One() implementation
	_ = i.Close(ctx)
	return nil
}

// Unmarshal the next result row into valuePtr.  Returns false when reaching end of result set
func (i *gocbRawIterator) Next(ctx context.Context, valuePtr any) bool {

	nextBytes := i.rawResult.NextBytes()
	if nextBytes == nil {
		return false
	}

	err := JSONUnmarshal(nextBytes, &valuePtr)
	if err != nil {
		WarnfCtx(ctx, "Unable to marshal view result row into value: %v", err)
		return false
	}
	return true
}

// Retrieve raw bytes for the next result row
func (i *gocbRawIterator) NextBytes(_ context.Context) []byte {
	return i.rawResult.NextBytes()
}

// Closes the iterator.  Returns any row-level errors seen during iteration.
func (i *gocbRawIterator) Close(_ context.Context) error {
	// Have to iterate over any remaining results to clear the reader
	// Otherwise we get "the result must be closed before accessing the meta-data" on close details on CBG-1666
	for i.rawResult.NextBytes() != nil {
		// noop to drain results
	}

	defer func() {
		if i.concurrentQueryOpLimitChan != nil {
			<-i.concurrentQueryOpLimitChan
		}
	}()

	// check for errors before closing?
	closeErr := i.rawResult.Close()
	if closeErr != nil {
		return closeErr
	}
	resultErr := i.rawResult.Err()
	return resultErr
}

func IndexMetaKeyspaceID(bucketName, scopeName, collectionName string) string {
	if IsDefaultCollection(scopeName, collectionName) {
		return bucketName
	}
	return collectionName
}

// WaitForIndexesOnline takes set of indexes and watches them till they're online.
func WaitForIndexesOnline(ctx context.Context, keyspace string, mgr *indexManager, indexNames []string, waitOption WaitForIndexesOnlineOption) error {
	var retrySleeper RetrySleeper
	initialWaitTime := 100
	maxSleepTime := 5000
	switch waitOption {
	case WaitForIndexesDefault:
		retrySleeper = CreateMaxDoublingSleeperFunc(180, initialWaitTime, maxSleepTime)
	case WaitForIndexesFailfast:
		retrySleeper = CreateFastFailRetrySleeperFunc()
	case WaitForIndexesInfinite:
		retrySleeper = CreateIndefiniteMaxDoublingSleeperFunc(initialWaitTime, maxSleepTime)
	default:
		return fmt.Errorf("Invalid WaitForIndexesOnlineOption: %d", waitOption)
	}

	onlineIndexes := make(map[string]bool)

	err, _ := RetryLoop(ctx, "WaitForIndexesOnline", func() (shouldRetry bool, err error, _ any) {
		watchedOnlineIndexCount := 0
		currIndexes, err := mgr.GetAllIndexes()
		if err != nil {
			return false, err, nil
		}
		// check each of the current indexes state, add to map once finished to make sure each index online is only being logged once
		for i := range currIndexes {
			name := currIndexes[i].Name
			// use slices.Contains since the number of indexes is expected to be small
			if currIndexes[i].State == IndexStateOnline && slices.Contains(indexNames, name) {
				if !onlineIndexes[name] {
					InfofCtx(ctx, KeyAll, "Index %s is online", MD(name))
					onlineIndexes[name] = true
				}
			}
		}
		// check online index against indexes we watch to have online, increase counter as each comes online
		var offlineIndexes []string
		for _, listVal := range indexNames {
			if onlineIndexes[listVal] {
				watchedOnlineIndexCount++
			} else {
				offlineIndexes = append(offlineIndexes, listVal)
			}
		}

		if watchedOnlineIndexCount == len(indexNames) {
			return false, nil, nil
		}
		DebugfCtx(ctx, KeyAll, "Indexes %s not ready - retrying...", strings.Join(offlineIndexes, ", "))
		return true, nil, nil
	}, retrySleeper)
	return err
}

// GetSystemCollectionIndexesMeta queries system:all_indexes (which, unlike system:indexes, includes
// indexes on system-scope collections such as _system._mobile) and returns state metadata for the
// named indexes.  bucketName, scopeName, and collectionName identify the target keyspace.
func GetSystemCollectionIndexesMeta(ctx context.Context, store N1QLStore, scopeName, collectionName string, indexNames []string) (map[string]IndexMeta, error) {
	if len(indexNames) == 0 {
		return nil, fmt.Errorf("must specify at least one index name")
	}

	quotedNames := make([]string, 0, len(indexNames))
	for _, name := range indexNames {
		quotedNames = append(quotedNames, strconv.Quote(name))
	}

	// bucket_id, scope_id, and keyspace_id are trusted internal values originating from the
	// CBS cluster topology (not user input), so direct interpolation is safe here.
	// Index names are escaped via strconv.Quote above.
	statement := fmt.Sprintf(
		"SELECT name, state FROM system:all_indexes WHERE bucket_id = '%s' AND scope_id = '%s' AND keyspace_id = '%s' AND name IN [%s]",
		store.BucketName(),
		scopeName,
		collectionName,
		strings.Join(quotedNames, ","),
	)

	results, err := store.executeQuery(statement)
	if store.IsErrNoResults(err) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	defer func() {
		if closeErr := results.Close(ctx); closeErr != nil {
			WarnfCtx(ctx, "Error closing results from GetSystemCollectionIndexesMeta: %v", closeErr)
		}
	}()

	indexes := make(map[string]IndexMeta)
	var meta IndexMeta
	for results.Next(ctx, &meta) {
		indexes[meta.Name] = meta
	}
	return indexes, nil
}

// WaitForSystemCollectionIndexesOnline waits for the named indexes to come online on a
// system-scope collection (e.g. _system._mobile).  CBS omits system-scope indexes from
// system:indexes, so this function queries system:all_indexes instead.  store is used only
// to run the query; scopeName and collectionName identify the target keyspace within the
// store's bucket.
func WaitForSystemCollectionIndexesOnline(ctx context.Context, store N1QLStore, scopeName, collectionName string, indexNames []string, waitOption WaitForIndexesOnlineOption) error {
	var retrySleeper RetrySleeper
	initialWaitTime := 100
	maxSleepTime := 5000
	switch waitOption {
	case WaitForIndexesDefault:
		retrySleeper = CreateMaxDoublingSleeperFunc(180, initialWaitTime, maxSleepTime)
	case WaitForIndexesFailfast:
		retrySleeper = CreateFastFailRetrySleeperFunc()
	case WaitForIndexesInfinite:
		retrySleeper = CreateIndefiniteMaxDoublingSleeperFunc(initialWaitTime, maxSleepTime)
	default:
		return fmt.Errorf("invalid WaitForIndexesOnlineOption: %d", waitOption)
	}

	onlineIndexes := make(map[string]bool)
	keyspace := strings.Join([]string{store.BucketName(), scopeName, collectionName}, ".")

	err, _ := RetryLoop(ctx, "WaitForSystemCollectionIndexesOnline", func() (shouldRetry bool, err error, _ any) {
		watchedOnlineIndexCount := 0
		currIndexes, err := GetSystemCollectionIndexesMeta(ctx, store, scopeName, collectionName, indexNames)
		if err != nil {
			return false, err, nil
		}
		for _, idx := range currIndexes {
			if idx.State == IndexStateOnline {
				if !onlineIndexes[idx.Name] {
					InfofCtx(ctx, KeyAll, "Index %s on %s is online", MD(idx.Name), MD(keyspace))
					onlineIndexes[idx.Name] = true
				}
			}
		}
		var offlineIndexes []string
		for _, name := range indexNames {
			if onlineIndexes[name] {
				watchedOnlineIndexCount++
			} else {
				offlineIndexes = append(offlineIndexes, name)
			}
		}
		if watchedOnlineIndexCount == len(indexNames) {
			return false, nil, nil
		}
		DebugfCtx(ctx, KeyAll, "Indexes %s on %s not ready - retrying...", strings.Join(offlineIndexes, ", "), MD(keyspace))
		return true, nil, nil
	}, retrySleeper)
	return err
}

func GetAllIndexes(mgr *indexManager) (indexes []string, err error) {
	indexes = []string{}
	indexInfo, err := mgr.GetAllIndexes()
	if err != nil {
		return indexes, err
	}

	for _, indexInfo := range indexInfo {
		indexes = append(indexes, indexInfo.Name)
	}
	return indexes, nil
}

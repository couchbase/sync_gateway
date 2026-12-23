/*
Copyright 2017-Present Couchbase, Inc.

Use of this software is governed by the Business Source License included in
the file licenses/BSL-Couchbase.txt.  As of the Change Date specified in that
file, in accordance with the Business Source License, use of this software will
be governed by the Apache License, Version 2.0, included in the file
licenses/APL2.txt.
*/

package base

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/couchbase/cbgt"
	sgbucket "github.com/couchbase/sg-bucket"
	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
	"github.com/couchbase/sync_gateway/testing/sgtest"
	"github.com/couchbaselabs/rosmar"
)

// Code that is test-related that needs to be accessible from non-base packages, and therefore can't live in
// util_test.go, which is only accessible from the base package.

type TestBucket struct {
	Bucket
	BucketSpec BucketSpec
	closeFn    func(context.Context)
	t          testing.TB
}

var _ Bucket = &TestBucket{}

// DefaultDataStore is intentionally not implemented for TestBucket
// DEPRECATED: Should use GetSingleDataStore
func (b *TestBucket) DefaultDataStore(ctx context.Context) sgbucket.DataStore {
	return b.Bucket.DefaultDataStore(ctx)
}

// NamedDataStore is intentionally not implemented for TestBucket
// DEPRECATED: Should use GetNamedDataStore
func (b *TestBucket) NamedDataStore(ctx context.Context, name sgbucket.DataStoreName) (sgbucket.DataStore, error) {
	return b.Bucket.NamedDataStore(ctx, name)
}

func (tb TestBucket) Close(ctx context.Context) {
	tb.closeFn(ctx)
}

func (tb *TestBucket) GetUnderlyingBucket() Bucket {
	return tb.Bucket
}

// LeakyBucketClone wraps the underlying bucket on the TestBucket with a LeakyBucket and returns a new TestBucket handle.
func (tb *TestBucket) LeakyBucketClone(c LeakyBucketConfig) *TestBucket {
	return &TestBucket{
		Bucket:     NewLeakyBucket(tb.Bucket, c),
		BucketSpec: tb.BucketSpec,
		closeFn:    tb.Close,
		t:          tb.t,
	}
}

// NoCloseClone returns a leaky bucket with a no-op close function for the given bucket.
func NoCloseClone(b Bucket) *LeakyBucket {
	return NewLeakyBucket(b, LeakyBucketConfig{IgnoreClose: true})
}

// NoCloseClone returns a new test bucket referencing the same underlying bucket and bucketspec, but
// with an IgnoreClose leaky bucket, and a no-op close function.  Used when multiple references to the same bucket are needed.
func (tb *TestBucket) NoCloseClone() *TestBucket {
	return &TestBucket{
		Bucket:     NoCloseClone(tb.Bucket),
		BucketSpec: tb.BucketSpec,
		closeFn:    func(context.Context) {},
		t:          tb.t,
	}
}

// GetTestBucket returns a test bucket from a pool.
func GetTestBucket(t testing.TB) *TestBucket {
	return getTestBucket(t, false)
}

// getTestBucket returns a bucket from the bucket pool.  Persistent flag determines behaviour for walrus
// buckets only - Couchbase bucket behaviour is defined by the bucket pool readier/init.
func getTestBucket(t testing.TB, persistent bool) *TestBucket {
	bucket, spec, closeFn := GTestBucketPool.getTestBucketAndSpec(t, persistent)
	return &TestBucket{
		Bucket:     bucket,
		BucketSpec: spec,
		closeFn:    closeFn,
		t:          t,
	}
}

// GetNamedDataStore returns a named datastore from the TestBucket. Each number (starting from 0, indicates which data store you'll get.
func (tb *TestBucket) GetNamedDataStore(count int) (DataStore, error) {
	dataStoreNames := tb.GetNonDefaultDatastoreNames()
	if len(dataStoreNames) == 0 {
		tb.t.Fatalf("You are requesting a named datastore on TestBucket that has none.")
	}
	if count > len(dataStoreNames) {
		tb.t.Fatalf("You are requesting more datastores %d than are available on this test instance %d", count, len(dataStoreNames))
	}
	return tb.Bucket.NamedDataStore(TestCtx(tb.t), dataStoreNames[count])
}

// Return a sorted list of data store names
func (tb *TestBucket) GetNonDefaultDatastoreNames() []sgbucket.DataStoreName {
	return GetNonDefaultDatastoreNames(tb.t, tb)
}

// GetSingleDataStore returns a DataStore that can be used for testing.
// This may be the default collection, or a named collection depending on whether SG_TEST_USE_DEFAULT_COLLECTION is set.
func (b *TestBucket) GetSingleDataStore() sgbucket.DataStore {
	if TestsUseNamedCollections() {
		ds, err := b.GetNamedDataStore(0)
		require.NoError(b.t, err)
		return ds
	}
	return b.Bucket.DefaultDataStore(TestCtx(b.t))
}

func (b *TestBucket) GetMetadataStore() sgbucket.DataStore {
	return b.Bucket.DefaultDataStore(TestCtx(b.t))
}

// GetMobileSystemDataStore returns the _system._mobile DataStore from the bucket.
// The test is skipped if the backing store does not support system collections
// (i.e. Couchbase Server < 7.6).
func (b *TestBucket) GetMobileSystemDataStore() DataStore {
	if !b.Bucket.IsSupported(sgbucket.BucketStoreFeatureSystemCollections) {
		b.t.Skipf("Skipping test - backing store does not support system collections (%s.%s)", SystemScope, SystemCollectionMobile)
	}
	ds, err := b.Bucket.NamedDataStore(TestCtx(b.t), ScopeAndCollectionName{Scope: SystemScope, Collection: SystemCollectionMobile})
	require.NoErrorf(b.t, err, "Failed to get %s.%s DataStore", SystemScope, SystemCollectionMobile)
	return ds
}

func (b *TestBucket) CreateDataStore(ctx context.Context, name sgbucket.DataStoreName) error {
	dynamicDataStore, ok := b.Bucket.(sgbucket.DynamicDataStoreBucket)
	if !ok {
		return fmt.Errorf("Bucket %T doesn't support dynamic collection creation", b.Bucket)
	}
	return dynamicDataStore.CreateDataStore(ctx, name)
}

func (b *TestBucket) DropDataStore(ctx context.Context, name sgbucket.DataStoreName) error {
	dynamicDataStore, ok := b.GetUnderlyingBucket().(sgbucket.DynamicDataStoreBucket)
	if !ok {
		return fmt.Errorf("Bucket %T doesn't support dynamic collection creation", b.GetUnderlyingBucket())
	}
	return dynamicDataStore.DropDataStore(ctx, name)
}

// GetDefaultDataStore returns the default DataStore. This is likely never actually wanted over GetSingleDataStore, so is left commented until absolutely required.
// func (b *TestBucket) GetDefaultDataStore() sgbucket.DataStore {
// 	b.t.Logf("Using default collection - Are you sure you want this instead of GetSingleDataStore() ?")
// 	return b.Bucket.DefaultDataStore()
// }

// rosmarUriFromPath works to convert a path to a rosmar uri.
func rosmarUriFromPath(path string) string {
	// convert windows paths to unix style paths for rosmar, plus leading /
	uri := rosmar.URLScheme + "://"
	if runtime.GOOS == "windows" {
		if filepath.IsAbs(path) {
			uri += "/"
		}
	}
	return uri + strings.ReplaceAll(path, `\`, `/`)
}

// Should Sync Gateway skip TLS verification. Default: DefaultTestTLSSkipVerify
func TestTLSSkipVerify() bool {
	tlsSkipVerify, isSet := os.LookupEnv(TestEnvTLSSkipVerify)
	if !isSet {
		return DefaultTestTLSSkipVerify
	}

	val, err := strconv.ParseBool(tlsSkipVerify)
	if err != nil {
		panic(fmt.Sprintf("unable to parse %q value %q: %v", TestEnvTLSSkipVerify, tlsSkipVerify, err))
	}

	return val
}

// TestUseSystemMetadataCollection returns true if Sync Gateway should use the system metadata collection in tests. Default: DefaultTestUseSystemMetadataCollection
func TestUseSystemMetadataCollection() bool {
	useSystemMetadataCollection, isSet := os.LookupEnv(TestEnvUseSystemMetadataCollection)
	if !isSet {
		return DefaultTestUseSystemMetadataCollection
	}

	val, err := strconv.ParseBool(useSystemMetadataCollection)
	if err != nil {
		panic(fmt.Sprintf("unable to parse %q value %q: %v", TestEnvUseSystemMetadataCollection, useSystemMetadataCollection, err))
	}

	return val
}

// TestUseCouchbaseServerDockerName returns whether the Couchbase Server under test is running in a local Docker
// container, and if so, the container's name. SG_TEST_COUCHBASE_SERVER_DOCKER_NAME overrides the lookup when set.
// Otherwise, the container is found by matching the host in SG_TEST_COUCHBASE_SERVER_URL against the docker network
// IP addresses of currently running containers, since tools like cbdinocluster assign a random container name per node.
// If GTestBucketPool has already computed this (the common case), the cached value is reused instead of
// re-running docker commands on every call.
func TestUseCouchbaseServerDockerName() (bool, string) {
	if GTestBucketPool != nil {
		name, found := GTestBucketPool.DockerContainerNameForServer()
		return found, name
	}
	name, found := sgtest.GetServerDockerContainer(UnitTestUrl())
	return found, name
}

func TestX509LocalServer() (bool, string) {
	testX509LocalServer, isSet := os.LookupEnv(TestEnvX509Local)
	if !isSet {
		return false, ""
	}

	val, err := strconv.ParseBool(testX509LocalServer)
	if err != nil {
		panic(fmt.Sprintf("unable to parse %q value %q: %v", TestEnvX509Local, testX509LocalServer, err))
	}

	username, isSet := os.LookupEnv(TestEnvX509LocalUser)
	if !isSet {
		panic("TestEnvX509LocalUser must be set when TestEnvX509Local=true")
	}

	return val, username
}

// TestSupportsMobileXDCR returns true to mobile XDCR bucket setting has been set to true for test bucket, false otherwise
func TestSupportsMobileXDCR() bool {
	// rosmar always supports mobile XDCR
	if !GTestBucketPool.integrationMode {
		return true
	}
	return GTestBucketPool.cluster.isServerEnterprise()
}

// TestsDisableGSI returns true if tests should be forced to avoid any GSI-specific code.
func TestsDisableGSI() bool {
	// Disable GSI when running with Walrus
	if !TestUseCouchbaseServer() && UnitTestUrlIsWalrus() {
		return true
	}

	// Default to enable GSI, but disable with SG_TEST_USE_GSI=false
	useGSI := true
	if envUseGSI := os.Getenv(TestEnvSyncGatewayDisableGSI); envUseGSI != "" {
		useGSI, _ = strconv.ParseBool(envUseGSI)
	}

	return !useGSI
}

// TestDisableRevCache returns true if environment variable SG_TEST_DISABLE_REV_CACHE is set to true
func TestDisableRevCache() bool {
	if disableRevCache := os.Getenv(TestEnvDisableRevCache); disableRevCache != "" {
		val, _ := strconv.ParseBool(disableRevCache)
		return val
	}
	return false
}

// TestUseCouchbaseServer reports whether tests are configured to run against a real Couchbase Server cluster.
// Deprecated: use sgtest.TestUseCouchbaseServer() in new code.
func TestUseCouchbaseServer() bool {
	return sgtest.TestUseCouchbaseServer()
}

// UnitTestUrlIsWalrus reports whether tests are running against an in-memory Walrus/Rosmar store.
// Deprecated: use sgtest.UnitTestUrlIsWalrus() in new code.
func UnitTestUrlIsWalrus() bool {
	return sgtest.UnitTestUrlIsWalrus()
}

// TestClusterVersion returns the Couchbase Server version backing the test bucket pool. It fails the
// test if there is no cluster connection (i.e. not running against Couchbase Server).
func TestClusterVersion(t testing.TB) *ComparableBuildVersion {
	require.NotNil(t, GTestBucketPool, "GTestBucketPool is not initialized")
	require.NotNil(t, GTestBucketPool.cluster, "no cluster connection available - not running against Couchbase Server")
	version := GTestBucketPool.cluster.version
	return &version
}

// RequireAtLeastServerVersionForTest skips the test unless the Couchbase Server backing the test bucket
// pool meets the minimum version for its release train, matched on major.minor. Pass one minimum per
// train that needs a floor, e.g. RequireAtLeastServerVersionForTest(t, "7.6.12", "8.0.3") for a feature
// backported to those patch releases. Trains newer than every minimum given qualify automatically, so
// the newest train needs listing only to exclude some of its builds - and doing so raises the bar for
// every unlisted train. Trains older than all the minimums never qualify. This is a no-op when not
// running against Couchbase Server, since those tests are gated separately.
func RequireAtLeastServerVersionForTest(t testing.TB, minReleaseVersions ...string) {
	if !sgtest.TestUseCouchbaseServer() {
		return
	}
	minVersions := make([]*ComparableBuildVersion, 0, len(minReleaseVersions))
	for _, v := range minReleaseVersions {
		parsed, err := NewComparableBuildVersionFromString(v)
		require.NoError(t, err, "couldn't parse minimum version %q", v)
		minVersions = append(minVersions, parsed)
	}
	serverVersion := TestClusterVersion(t)
	if !serverVersion.AtLeastReleaseVersion(minVersions...) {
		t.Skipf("Test requires Couchbase Server %v, but running against %v", minReleaseVersions, serverVersion)
	}
}

func TestUseWalrus() bool {
	backingStore := os.Getenv(TestEnvSyncGatewayBackingStore)
	return strings.EqualFold(backingStore, TestEnvBackingStoreWalrus)
}

// Check the whether tests are being run with SG_TEST_BACKING_STORE=Couchbase
func TestUseExistingBucket() bool {
	return TestUseExistingBucketName() != ""
}

func TestUseExistingBucketName() string {
	return os.Getenv(TestEnvUseExistingBucket)
}

type TestAuthenticator struct {
	Username   string
	Password   string
	BucketName string
}

func (t TestAuthenticator) GetCredentials() (username, password, bucketname string) {
	return t.Username, t.Password, t.BucketName
}

// DropAllIndexes removes all indexes defined on the bucket or collection
func DropAllIndexes(ctx context.Context, n1QLStore N1QLStore) error {

	// Retrieve all indexes on the bucket/collection
	indexes, err := n1QLStore.GetIndexes()
	if err != nil {
		return err
	}

	wg := sync.WaitGroup{}
	wg.Add(len(indexes))

	asyncErrors := make(chan error, len(indexes))
	defer close(asyncErrors)

	for _, index := range indexes {

		go func(indexToDrop string) {

			defer wg.Done()

			InfofCtx(ctx, KeySGTest, "Dropping index %s on bucket %s...", indexToDrop, n1QLStore.GetName())
			dropErr := n1QLStore.DropIndex(ctx, indexToDrop)
			if dropErr != nil {
				// Retry dropping index if first try fails before returning error
				dropRetry := n1QLStore.DropIndex(ctx, indexToDrop)
				if dropRetry != nil {
					asyncErrors <- dropErr
					ErrorfCtx(ctx, "...failed to drop index %s on bucket %s: %s", indexToDrop, n1QLStore.GetName(), dropErr)
					return
				}
			}
			InfofCtx(ctx, KeySGTest, "...successfully dropped index %s on bucket %s", indexToDrop, n1QLStore.GetName())
		}(index)

	}

	// Wait until all goroutines finish
	wg.Wait()

	// Check if any errors were put into the asyncErrors channel.  If any, just return the first one
	select {
	case asyncError := <-asyncErrors:
		return asyncError
	default:
	}
	// DROP INDEX is asynchronous, but generally quick. Wait for all indexes to disappear as part of the test harness.
	err, _ = RetryLoop(ctx, "Waiting for no indexes on the bucket", func() (shouldRetry bool, err error, _ any) {
		// Retrieve all indexes on the bucket/collection
		indexes, err = n1QLStore.GetIndexes()
		if err != nil {
			return false, err, nil
		}
		if len(indexes) == 0 {
			return false, nil, nil
		}
		return true, nil, nil
	}, CreateSleeperFunc(500, 100))
	if err != nil {
		return fmt.Errorf("%w: indexes still exist, but all are expected to be gone: %v", err, indexes)
	}
	return nil
}

// Generates a string of size int
const alphaNumeric = "0123456789abcdefghijklmnopqrstuvwxyz"

func CreateProperty(size int) (result string) {
	resultBytes := make([]byte, size)
	for i := range size {
		resultBytes[i] = alphaNumeric[i%len(alphaNumeric)]
	}
	return string(resultBytes)
}

// SetUpTestGoroutineDump will collect a goroutine pprof profile when teardownFn is called. Intended to be run at the end of TestMain to give us insight into goroutine leaks.
func SetUpTestGoroutineDump(m *testing.M) (teardownFn func()) {
	const numExpected = 1

	timestamp := time.Now().Unix()
	filename := fmt.Sprintf("test-pprof-%s-%d.pb.gz", "goroutine", timestamp)
	// create the file upfront so we know we're able to write to it before we run tests
	file, err := os.Create(filename)
	if err != nil {
		panic(err)
	}

	wd, err := os.Getwd()
	if err != nil {
		panic(err)
	}

	return func() {
		goroutines := pprof.Lookup("goroutine")
		if n := goroutines.Count(); n > numExpected {
			if err := goroutines.WriteTo(os.Stderr, 2); err != nil {
				panic(err)
			}
			if err := goroutines.WriteTo(file, 0); err != nil {
				panic(err)
			}
			log.Printf(color("\n"+
				"TEST: =================================================\n"+
				"TEST: Leaked goroutines after testing: got %d expected %d\n"+
				"TEST: =================================================\n", LevelError), n, numExpected)
			log.Printf("TEST: Written goroutine profile to: %s%c%s", wd, os.PathSeparator, file.Name())
		} else {
			log.Print(color("TEST: No leaked goroutines found", LevelDebug))
		}
	}
}

// SetUpGlobalTestMemoryWatermark will periodically write an in-use memory watermark,
// and will cause the tests to fail on teardown if the watermark has exceeded the threshold.
func SetUpGlobalTestMemoryWatermark(m *testing.M, memWatermarkThresholdMB uint64) (teardownFn func()) {
	sampleFrequency := time.Second * 5
	if freq := os.Getenv("SG_TEST_PROFILE_FREQUENCY"); freq != "" {
		var err error
		sampleFrequency, err = time.ParseDuration(freq)
		if err != nil {
			log.Fatalf("TEST: profile frequency %q was not a valid duration: %v", freq, err)
		} else if sampleFrequency == 0 {
			// disabled
			return func() {}
		}
	}

	var inuseHighWaterMarkMB float64

	ctx, ctxCancel := context.WithCancelCause(context.Background())
	wg := sync.WaitGroup{}
	wg.Add(1)

	go func(ctx context.Context) {
		defer wg.Done()

		sampleFn := func() {
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			heapInuseMB := float64(ms.HeapInuse) / float64(1024*1024)
			stackInuseMB := float64(ms.StackInuse) / float64(1024*1024)
			totalInuseMB := heapInuseMB + stackInuseMB
			// log.Printf("TEST: Memory usage recorded heap: %.2f MB stack: %.2f MB", heapInuseMB, stackInuseMB)
			if totalInuseMB > inuseHighWaterMarkMB {
				log.Printf("TEST: Memory high water mark increased to %.2f MB (heap: %.2f MB stack: %.2f MB)", totalInuseMB, heapInuseMB, stackInuseMB)
				inuseHighWaterMarkMB = totalInuseMB
			}
		}

		t := time.NewTicker(sampleFrequency)
		defer t.Stop()

		for {
			select {
			case <-ctx.Done():
				sampleFn() // one last reading just before we exit
				return
			case <-t.C:
				sampleFn()
			}
		}
	}(ctx)

	return func() {
		ctxCancel(errors.New("SetUpGlobalTestMemoryWatermark teardown"))
		wg.Wait()

		if inuseHighWaterMarkMB > float64(memWatermarkThresholdMB) {
			// Exit during teardown to fail the suite if they exceeded the threshold. Benchmarks and fuzzing hold memory
			// of their own (what a benchmark allocates, the fuzzer's corpus and coverage data), so for them the
			// threshold is only reported.
			flagSet := func(name string) bool {
				f := flag.Lookup(name)
				return f != nil && f.Value.String() != ""
			}
			if flagSet("test.bench") || flagSet("test.fuzz") {
				log.Printf("Would be fatal if not running benchmarks or fuzzing FATAL - TEST: Memory high water mark %.2f MB exceeded threshold (%d MB)", inuseHighWaterMarkMB, memWatermarkThresholdMB)
			} else {
				log.Fatalf("FATAL - TEST: Memory high water mark %.2f MB exceeded threshold (%d MB)", inuseHighWaterMarkMB, memWatermarkThresholdMB)
			}
		} else {
			log.Printf("TEST: Memory high water mark %.2f MB", inuseHighWaterMarkMB)
		}
	}
}

// SetUpGlobalTestProfiling will cause a packages tests to periodically write a profiles to the package's directory.
func SetUpGlobalTestProfiling(m *testing.M) (teardownFn func()) {
	freq := os.Getenv("SG_TEST_PROFILE_FREQUENCY")
	if freq == "" {
		return func() {}
	}

	d, err := time.ParseDuration(freq)
	if err != nil {
		log.Fatalf("TEST: profile frequency %q was not a valid duration: %v", freq, err)
	} else if d == 0 {
		// disabled
		return func() {}
	}

	profiles := []string{
		"goroutine",
		// "threadcreate",
		"heap",
		// "allocs",
		// "block",
		// "mutex",
	}

	log.Printf("TEST: profiling for %v with frequency: %v", profiles, freq)

	ctx, ctxCancel := context.WithCancelCause(context.Background())
	wg := sync.WaitGroup{}
	wg.Add(1)

	go func(ctx context.Context) {
		defer wg.Done()

		sampleFn := func() {
			timestamp := time.Now().Unix()
			for _, profile := range profiles {
				filename := fmt.Sprintf("test-pprof-%s-%d.pb.gz", profile, timestamp)
				f, err := os.Create(filename)
				if err != nil {
					log.Fatalf("TEST: couldn't open pprof %s file: %v", profile, err)
				}
				err = pprof.Lookup(profile).WriteTo(f, 0)
				if err != nil {
					log.Fatalf("TEST: couldn't write pprof %s file: %v", profile, err)
				}
				err = f.Close()
				if err != nil {
					log.Fatalf("TEST: couldn't close pprof %s file: %v", profile, err)
				}
				log.Printf("TEST: %s profile written to: %v", profile, filename)
			}
		}

		t := time.NewTicker(d)
		defer t.Stop()

		for {
			select {
			case <-ctx.Done():
				sampleFn() // one last reading just before we exit
				return
			case <-t.C:
				sampleFn()
			}
		}
	}(ctx)

	return func() {
		ctxCancel(errors.New("SetUpGlobalTestProfiling teardown"))
		wg.Wait()
	}
}

var GlobalTestLoggingSet = AtomicBool{}

// SetUpGlobalTestLogging sets a global log level at runtime by using the SG_TEST_LOG_LEVEL environment variable.
// This global level overrides any tests that specify their own test log level with SetUpTestLogging.
func SetUpGlobalTestLogging(ctx context.Context) (teardownFn func()) {
	if logLevel := os.Getenv(TestEnvGlobalLogLevel); logLevel != "" {
		var l LogLevel
		err := l.UnmarshalText([]byte(logLevel))
		if err != nil {
			FatalfCtx(ctx, "TEST: Invalid log level used for %q: %s", TestEnvGlobalLogLevel, err)
		}
		caller := GetCallersName(1, false)
		InfofCtx(context.Background(), KeyAll, "%s: Setup logging: level: %v - keys: %v", caller, logLevel, KeyAll)
		teardown := setTestLogging(l, caller, KeyAll)
		GlobalTestLoggingSet.Set(true)
		return func() {
			teardown()
			GlobalTestLoggingSet.Set(false)
		}
	}
	// noop
	return func() { GlobalTestLoggingSet.Set(false) }
}

// SetUpTestLogging will set the given log level and log keys, and revert the changes at the end of the current test.
//
// This function will panic if called multiple times in the same test.
func SetUpTestLogging(tb testing.TB, logLevel LogLevel, logKeys ...LogKey) {
	caller := GetCallersName(1, false)
	InfofCtx(context.Background(), KeyAll, "%s: Setup logging: level: %v - keys: %v", caller, logLevel, logKeys)
	cleanup := setTestLogging(logLevel, caller, logKeys...)
	tb.Cleanup(cleanup)
}

// RestoreGlobalLoggersAfterTest closes any file loggers and puts the default test loggers back at the end of the test.
//
// If the test writes log files, use TempLogDirWithLoggerRestore instead.
func RestoreGlobalLoggersAfterTest(t *testing.T) {
	t.Cleanup(func() {
		for _, logger := range getFileLoggers() {
			assert.NoError(t, logger.Close())
		}
		ctx := TestCtx(t)
		initializeLoggers(ctx)
		SetUpGlobalTestLogging(ctx)

	})
}

// TempLogDirWithLoggerRestore returns a temp directory for log files, and calls RestoreGlobalLoggersAfterTest.
//
// Write file logs there and not to a later t.TempDir(): cleanups run in reverse order, so a later t.TempDir() is
// removed while the loggers still hold its files open, which fails on Windows.
func TempLogDirWithLoggerRestore(t *testing.T) (logDir string) {
	logDir = t.TempDir()
	RestoreGlobalLoggersAfterTest(t)
	return logDir
}

// DisableTestLogging is an alias for SetUpTestLogging(LevelNone, KeyNone)
// This function will panic if called multiple times in the same test.
func DisableTestLogging(tb testing.TB) {
	caller := ""
	cleanup := setTestLogging(LevelNone, caller, KeyNone)
	tb.Cleanup(cleanup)
}

// SetUpBenchmarkLogging will set the given log level and key, and do log processing for that configuration,
// but discards the output, instead of writing it to console.
func SetUpBenchmarkLogging(tb testing.TB, logLevel LogLevel, logKeys ...LogKey) {
	teardownFnOrig := setTestLogging(logLevel, "", logKeys...)

	// discard all logging output for benchmarking (but still execute logging as normal)
	consoleLogger.Load().logger.SetOutput(io.Discard)
	tb.Cleanup(func() {
		logger := consoleLogger.Load()
		// revert back to original output
		if logger != nil && logger.output != nil {
			logger.logger.SetOutput(logger.output)
		} else {
			logger.logger.SetOutput(os.Stderr)
		}
		teardownFnOrig()
	})
}

func setTestLogging(logLevel LogLevel, caller string, logKeys ...LogKey) (teardownFn func()) {
	if GlobalTestLoggingSet.IsTrue() {
		// noop, test log level is already set globally
		return func() {
			if caller != "" {
				InfofCtx(context.Background(), KeyAll, "%v: Reset logging", caller)
			}
		}
	}

	logger := consoleLogger.Load()
	initialLogLevel := LevelInfo
	initialLogKey := logKeyMask(KeyHTTP)

	// Check that a previous invocation has not forgotten to call teardownFn
	if *logger.LogLevel != initialLogLevel ||
		*logger.LogKeyMask != *initialLogKey {
		panic(fmt.Sprintf("Logging is in an unexpected state! Did a previous test forget to call the teardownFn of SetUpTestLogging?, LogLevel=%s, expected=%s; LogKeyMask=%s, expected=%s", logger.LogLevel, initialLogLevel, logger.LogKeyMask, initialLogKey))
	}
	if errorLogger.Load() != nil {
		panic("Logging is in an expected state, an earlier test possibly needed to call RestoreGlobalLoggersAfterTest")
	}
	logger.LogLevel.Set(logLevel)
	logger.LogKeyMask.Set(logKeyMask(logKeys...))
	updateExternalLoggers()

	return func() {
		logger := consoleLogger.Load()
		// Return logging to a default state
		logger.LogLevel.Set(initialLogLevel)
		logger.LogKeyMask.Set(initialLogKey)
		updateExternalLoggers()
		if caller != "" {
			InfofCtx(context.Background(), KeyAll, "%v: Reset logging", caller)
		}
	}
}

// Make a deep copy from src into dst.
// Copied from https://github.com/getlantern/deepcopy, commit 7f45deb8130a0acc553242eb0e009e3f6f3d9ce3 (Apache 2 licensed)
func DeepCopyInefficient(dst any, src any) error {
	if dst == nil {
		return fmt.Errorf("dst cannot be nil")
	}
	if src == nil {
		return fmt.Errorf("src cannot be nil")
	}
	b, err := JSONMarshal(src)
	if err != nil {
		return fmt.Errorf("Unable to marshal src: %s", err)
	}
	d := JSONDecoder(bytes.NewBuffer(b))
	d.UseNumber()
	err = d.Decode(dst)
	if err != nil {
		return fmt.Errorf("Unable to unmarshal into dst: %s", err)
	}
	return nil
}

func FileExists(filename string) bool {
	info, err := os.Stat(filename)
	if err != nil {
		return false
	}
	return !info.IsDir()
}

func DirExists(filename string) bool {
	info, err := os.Stat(filename)
	if err != nil {
		return false
	}
	return info.IsDir()
}

// AssertWaitForStat will retry for up to 20 seconds until the result of getStatFunc is equal to the expected value.
func AssertWaitForStat[T int64 | uint64](t testing.TB, getStatFunc func() T, expected T) (val T) {
	t.Helper()
	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		val = getStatFunc()
		assert.Equal(c, expected, val)
	}, 20*time.Second, 100*time.Millisecond)
	return val
}

// RequireWaitForStat will retry for up to 20 seconds until the result of getStatFunc is equal to the expected value.
func RequireWaitForStat[T int64 | uint64](t testing.TB, getStatFunc func() T, expected T, msgAndArgs ...any) (val T) {
	t.Helper()
	require.NotNil(t, getStatFunc, "Function for RequireWaitForStat cannot be nil")
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		val = getStatFunc()
		assert.Equal(c, expected, val, msgAndArgs...)
	}, 20*time.Second, 100*time.Millisecond)
	return val
}

// RequireStatGreaterThan will retry for up to 20 seconds until the value of stat is greater than expected. The
// failure message includes the stat name when stat has a Name method, for example SgwIntStat.
func RequireStatGreaterThan[T int64 | uint64](t testing.TB, stat interface{ Value() T }, expected T, msgAndArgs ...any) {
	t.Helper()
	statName := fmt.Sprintf("%T", stat)
	if namedStat, ok := stat.(interface{ Name() string }); ok {
		statName = namedStat.Name()
	}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Greater(c, stat.Value(), expected, "stat %s", statName)
	}, 20*time.Second, 10*time.Millisecond, msgAndArgs...)
}

// TestRequiresCollections will skip the current test if the Couchbase Server version it is running against does not
// support collections.
func TestRequiresCollections(t testing.TB) {
	if !GTestBucketPool.canUseNamedCollections() {
		t.Skipf("Skipping test - collections not enabled")
	}
}

// TestRequiresGocbDCPClient will skip the current test if using rosmar.
func TestRequiresGocbDCPClient(t testing.TB) {
	if UnitTestUrlIsWalrus() {
		t.Skip("rosmar doesn't support GocbDCPClient")
	}
}

// CbgtDestKeyRegistered returns true if a running cbgt manager was started for destKey.
func CbgtDestKeyRegistered(_ testing.TB, destKey string) bool {
	return cbgtGlobals.hasDestKey(destKey)
}

// CbgtNodeUUIDs returns the UUIDs of the nodes in the cbgt NODE_DEFS_KNOWN of cfg.
func CbgtNodeUUIDs(t testing.TB, cfg cbgt.Cfg) []string {
	nodes, err := ListCbgtNodes(TestCtx(t), cfg)
	require.NoError(t, err)
	uuids := make([]string, 0, len(nodes))
	for _, node := range nodes {
		uuids = append(uuids, node.UUID)
	}
	return uuids
}

// TestRequiresCbgt will skip the current test if not using EE, or if using rosmar.
func TestRequiresCbgt(t testing.TB) {
	if !IsEnterpriseEdition() {
		t.Skip("cbgt requires EE")
	}
	if UnitTestUrlIsWalrus() {
		t.Skip("rosmar doesn't support cbgt")
	}
}

// TestRequiresDistributedResync will skip the current test if distributed resync is unavailable, which requires
// Enterprise Edition and a Couchbase Server backing store.
func TestRequiresDistributedResync(t testing.TB) {
	if !IsEnterpriseEdition() {
		t.Skip("Distributed resync requires EE")
	}
	if UnitTestUrlIsWalrus() {
		t.Skip("Distributed resync not supported for rosmar")
	}
}

// RequireDocNotFoundError asserts that the given error represents a document not found error.
func RequireDocNotFoundError(t testing.TB, e error) {
	t.Helper()
	require.True(t, IsDocNotFoundError(e), fmt.Sprintf("Expected error to be a doc not found error, but was: %v", e))
}

// RequireXattrDeleteOnDocumentInsertError asserts that the given error represents error deleting xattrs during document delete
func RequireXattrDeleteOnDocumentInsertError(t testing.TB, e error) {
	t.Helper()
	require.True(t, errors.Is(e, sgbucket.ErrDeleteXattrOnDocumentInsert))
}

// RequireXattrNotFoundError asserts that the given error represents an xattr not found error.
func RequireXattrNotFoundError(t testing.TB, e error) {
	t.Helper()
	require.True(t, IsXattrNotFoundError(e), fmt.Sprintf("Expected error to be an xattr not found error, but was: %v", e))
}

func requireCasMismatchError(t testing.TB, err error) {
	t.Helper()
	require.Error(t, err, "Expected an error of type IsCasMismatch %+v\n", err)
	require.True(t, IsCasMismatch(err), "Expected error of type IsCasMismatch but got %+v\n", err)
}

// RequireAllAssertions ensures that all assertion results were true/ok, and fails the test if any were not.
// Usage:
//
//	RequireAllAssertions(t,
//	    assert.True(t, condition1),
//	    assert.True(t, condition2),
//	)
func RequireAllAssertions(t *testing.T, assertionResults ...bool) {
	t.Helper()
	var failed bool
	for _, ok := range assertionResults {
		if !ok {
			failed = true
			break
		}
	}
	require.Falsef(t, failed, "One or more assertions failed: %v", assertionResults)
}

// LongRunningTest skips the test if running in -short mode, and logs if the test completed quickly under other circumstances.
func LongRunningTest(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping long running test in short mode")
		return
	}
	const shortTestThreshold = 250 * time.Millisecond
	start := time.Now()
	t.Cleanup(func() {
		testDuration := time.Since(start)
		if !t.Failed() && !t.Skipped() && testDuration < shortTestThreshold {
			t.Logf("TEST: %q was marked as long running, but finished in %v (less than %v) - consider removing LongRunningTest", t.Name(), testDuration, shortTestThreshold)
		}
	})
}

func AssertTimeGreaterThan(t *testing.T, e1, e2 time.Time, msgAndArgs ...any) bool {
	t.Helper()
	return AssertTimestampGreaterThan(t, e1.UnixNano(), e2.UnixNano(), msgAndArgs...)
}

func AssertTimestampGreaterThan(t *testing.T, e1, e2 int64, msgAndArgs ...any) bool {
	t.Helper()
	// time.Nanoseconds has poor precision on Windows - equal is good enough there...
	if runtime.GOOS == "windows" {
		return assert.GreaterOrEqual(t, e1, e2, msgAndArgs...)
	}
	return assert.Greater(t, e1, e2, msgAndArgs...)
}

func GetVbucketForKey(ctx context.Context, bucket Bucket, key string) (uint32, error) {
	maxVbNo, err := bucket.GetMaxVbno(ctx)
	if err != nil {
		return 0, err
	}
	return sgbucket.VBHash(key, maxVbNo), nil
}

// MoveDocument moves the document from src to dst
// Note: does not handle xattr contents
func MoveDocument(t testing.TB, docID string, dst, src DataStore) {
	ctx := TestCtx(t)
	var data any

	srcCAS, err := src.Get(ctx, docID, &data)
	require.NoError(t, err)

	ok, err := dst.Add(ctx, docID, 0, data)
	require.NoError(t, err)
	require.True(t, ok)

	_, err = src.Remove(ctx, docID, srcCAS)
	require.NoError(t, err)
}

// FastRandBytes returns a set of random bytes. Uses a low quality random generator.
func FastRandBytes(t testing.TB, size int) []byte {
	b := make([]byte, size)
	// staticcheck wants to use crypto/rand as math/rand is deprecated in go 1.20, but we don't need that for testing
	_, err := rand.Read(b) // nolint:staticcheck
	require.NoError(t, err)
	return b
}

// MustJSONMarshal marshals the given value to JSON, and errors the test if it can not be turned into json.
func MustJSONMarshal(t testing.TB, v any) []byte {
	b, err := JSONMarshal(v)
	require.NoError(t, err)
	return b
}

// numFilesInDir counts the number of files in a given directory
func numFilesInDir(t *testing.T, dir string, recursive bool) int {
	numFiles := 0
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if d.Name() == filepath.Base(dir) {
			// skip counting the root directory
			return nil
		}
		if !recursive && d.IsDir() {
			return fs.SkipDir
		}
		numFiles++
		return nil
	})
	require.NoError(t, err)
	return numFiles
}

// CreateTestBucketName will create a test bucket name using the test bucket prefix and the suffix you pass in
func CreateTestBucketName(suffix string) string {
	return fmt.Sprintf("%s%s", tbpBucketNamePrefix, suffix)
}

// GetNonDefaultDatastoreNames returns a list of non-default datastore names from the given bucket.
func GetNonDefaultDatastoreNames(t testing.TB, bucket Bucket) []sgbucket.DataStoreName {
	allDataStoreNames, err := bucket.ListDataStores(TestCtx(t))
	require.NoError(t, err)
	var keyspaces []string
	for _, name := range allDataStoreNames {
		if IsDefaultCollection(name.ScopeName(), name.CollectionName()) {
			continue
		}
		keyspaces = append(keyspaces, fmt.Sprintf("%s.%s", name.ScopeName(), name.CollectionName()))
	}
	sort.Strings(keyspaces)
	var nonDefaultDataStoreNames []sgbucket.DataStoreName
	for _, keyspace := range keyspaces {
		scopeAndCollection := strings.Split(keyspace, ScopeCollectionSeparator)
		nonDefaultDataStoreNames = append(nonDefaultDataStoreNames,
			ScopeAndCollectionName{
				Scope:      scopeAndCollection[0],
				Collection: scopeAndCollection[1]})
	}
	return nonDefaultDataStoreNames
}

// DropAllBucketIndexes removes all indexes from all N1QL stores in the bucket.
func DropAllBucketIndexes(t testing.TB, tb *TestBucket) {
	ctx := TestCtx(t)
	n1qlStores, err := GetAllN1QLStores(ctx, tb)
	require.NoError(t, err)

	for _, ns := range n1qlStores {
		dropErr := DropAllIndexes(ctx, ns)
		require.NoError(t, dropErr)
	}
}

// TestClusterSpec returns the cluster spec for the test bucket pool.
func TestClusterSpec(t *testing.T) CouchbaseClusterSpec {
	return GTestBucketPool.clusterSpec
}

// RequireKeysEqual asserts that a map has the expected keys.
func RequireKeysEqual[T any](t testing.TB, expectedKeys []string, actual map[string]T, msgAndArgs ...any) {
	t.Helper()
	require.ElementsMatch(t, expectedKeys, slices.Collect(maps.Keys(actual)), msgAndArgs...)
}

// RequireXattrNotFound asserts that the given xattr is not found on the document.
func RequireXattrNotFound(t testing.TB, dataStore sgbucket.DataStore, docID string, xattrName string) {
	t.Helper()
	xattrs, _, err := dataStore.GetXattrs(TestCtx(t), docID, []string{xattrName})
	require.Error(t, err, fmt.Sprintf("Expected xattr %q to not be found on document %q but has contents %s", xattrName, docID, xattrs[xattrName]))
	RequireXattrNotFoundError(t, err)
}

// underGoTest returns true if the tests are being run via 'go test'
func underGoTest() bool {
	return testing.Testing()
}

// TestRequiresViews skips a test if the backing bucket doesn't support views.
func TestRequiresViews(t testing.TB) {
	if !GTestBucketPool.supportsViews() {
		t.Skip("Skipping test - views not supported with this bucket configuration")
	}
}

// TestRequiresDeltaSync will skip the current test if not running with EE.
func TestRequiresDeltaSync(t testing.TB) {
	if !IsEnterpriseEdition() {
		t.Skipf("Skipping test - Delta Sync requires EE")
	}
}

const (
	TestChanTimeout = 30 * time.Second

	// TestIndexInitTimeout is for channel waits gated on real index creation against Couchbase Server. The index
	// service serializes CREATE/BUILD INDEX work across every database sharing the cluster, so a single collection
	// can take tens of seconds when the cluster is busy - far longer than the in-process handshakes TestChanTimeout
	// is sized for.
	TestIndexInitTimeout = 3 * time.Minute
)

// RequireChanSend performs a blocking send on a channel with a TestChanTimeout timeout. Fails the test if the send cannot complete in time.
// msgAndArgs is an optional Printf-style description of what is being waited on, included in the failure message.
func RequireChanSend[T any](t testing.TB, ch chan<- T, val T, msgAndArgs ...any) {
	t.Helper()
	RequireChanSendWithTimeout(t, ch, val, TestChanTimeout, msgAndArgs...)
}

// RequireChanSendWithTimeout performs a blocking send on a channel with a timeout. Fails the test if the send cannot complete in time.
func RequireChanSendWithTimeout[T any](t testing.TB, ch chan<- T, val T, timeout time.Duration, msgAndArgs ...any) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case ch <- val:
	case <-timer.C:
		require.FailNow(t, fmt.Sprintf("timed out after %v waiting for channel send", timeout), msgAndArgs...)
	}
}

// RequireChanRecv reads from a channel with a TestChanTimeout timeout. Fails the test if no value arrives in time,
// or if the channel is closed without a value being sent - use RequireChanClosed for channels that signal by closing.
// msgAndArgs is an optional Printf-style description of what is being waited on, included in the failure message.
func RequireChanRecv[T any](t testing.TB, ch <-chan T, msgAndArgs ...any) T {
	t.Helper()
	return RequireChanRecvWithTimeout(t, ch, TestChanTimeout, msgAndArgs...)
}

// RequireChanRecvWithTimeout reads from a channel with a timeout. Fails the test if no value arrives in time.
func RequireChanRecvWithTimeout[T any](t testing.TB, ch <-chan T, timeout time.Duration, msgAndArgs ...any) T {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case val, ok := <-ch:
		if !ok {
			require.FailNow(t, "channel closed without sending a value", msgAndArgs...)
		}
		return val
	case <-timer.C:
		require.FailNow(t, fmt.Sprintf("timed out after %v waiting for channel read", timeout), msgAndArgs...)
		return *new(T) // unreachable
	}
}

// RequireChanClosedWithTimeout waits for channel to be closed. Will drain the channel if required.
// Fails the test if the channel is not closed in time.
func RequireChanClosedWithTimeout[T any](t testing.TB, ch <-chan T, timeout time.Duration, msgAndArgs ...any) {
	t.Helper()
	for {
		select {
		case _, ok := <-ch:
			// drain the channel until it's closed, but fail if it isn't closed within the timeout
			if ok {
				continue
			}
			return
		case <-time.After(timeout):
			require.FailNow(t, fmt.Sprintf("timed out after %v waiting for channel close", timeout), msgAndArgs...)
		}
	}
}

// RequireNoErrorOnChanCloseWithTimeout waits for an error channel to be closed, failing the test if a non-nil
// error is sent before the close, or if the channel isn't closed within the timeout.  Use this for channels that
// report success by closing without a send, and failure by sending an error before closing.
// msgAndArgs is an optional Printf-style description of what is being waited on, included in the failure message.
func RequireNoErrorOnChanCloseWithTimeout(t testing.TB, ch <-chan error, timeout time.Duration, msgAndArgs ...any) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case err, ok := <-ch:
			if !ok {
				return
			}
			require.NoError(t, err, msgAndArgs...)
		case <-timer.C:
			require.FailNow(t, fmt.Sprintf("timed out after %v waiting for channel close", timeout), msgAndArgs...)
		}
	}
}

// RequireChanClosed waits for channel to be closed. Will drain the channel if required.
// Fails the test if the channel is not closed in TestChanTimeout.
// msgAndArgs is an optional Printf-style description of what is being waited on, included in the failure message.
func RequireChanClosed[T any](t testing.TB, ch <-chan T, msgAndArgs ...any) {
	t.Helper()
	RequireChanClosedWithTimeout(t, ch, TestChanTimeout, msgAndArgs...)
}

// RequireDocsVisibleToRangeScan blocks until every docID is returned by a KV range scan of
// the given datastore, failing the test if they are not all visible within 30 seconds.
//
// KV range scan reads from a per-vBucket snapshot view rather than from in-memory mutations,
// so a scan issued immediately after a write can miss the just-written doc until the
// vBucket's scan view catches up. Tests that seed docs and then exercise range-scan-backed
// code must call this between the seed and the scan, otherwise the
// scan can observe zero docs and the test flakes.
//
// The datastore must support range scan; the test fails if it does not. On Rosmar (in-memory)
// docs are visible immediately, so this returns on the first poll.
func RequireDocsVisibleToRangeScan(t testing.TB, dataStore sgbucket.DataStore, docIDs []string) {
	t.Helper()
	ctx := TestCtx(t)
	rss, ok := AsRangeScanStore(dataStore)
	require.True(t, ok, "datastore does not support range scan")

	want := make(map[string]struct{}, len(docIDs))
	for _, id := range docIDs {
		want[id] = struct{}{}
	}

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		remaining := maps.Clone(want)
		// One scan per doc keyed on its full ID as the prefix - cheaper than scanning a
		// shared prefix and filtering, and robust to the docIDs not sharing a common prefix.
		for id := range remaining {
			iter, scanErr := rss.Scan(ctx, sgbucket.NewRangeScanForPrefix(id), sgbucket.ScanOptions{IDsOnly: true})
			if !assert.NoError(c, scanErr) {
				return
			}
			for item := iter.Next(ctx); item != nil; item = iter.Next(ctx) {
				delete(remaining, item.ID)
			}
			assert.NoError(c, iter.Close(ctx))
		}
		assert.Empty(c, remaining, "docs not yet visible to range scan")
	}, 30*time.Second, 100*time.Millisecond)
}

// WaitWithTimeout calls for the WaitGroup.Wait() and fails the test if the Wait does not return within the timeout.
func WaitWithTimeout(t testing.TB, wg *sync.WaitGroup, timeout time.Duration) {
	t.Helper()
	// Create a channel so that a goroutine waiting on the waitgroup can send it's result (if any)
	wgFinished := make(chan bool)

	go func() {
		wg.Wait()
		wgFinished <- true
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-wgFinished:
		return
	case <-timer.C:
		require.FailNow(t, fmt.Sprintf("Timed out waiting after %.2f sec", timeout.Seconds()))
	}
}

// PrintLogsOnlyOnFailure captures console and stdlib log output while f runs, and writes the captured output to stderr
// at the end of the test only if the test failed, or straight away if f panics. Use it around code that panics on
// purpose, so the recovered stack traces do not clutter the output of passing tests. A panic in a goroutine that f
// starts crashes the process before the captured output can be written.
func PrintLogsOnlyOnFailure(t testing.TB, f func()) {
	t.Helper()
	b := &syncBuffer{}
	t.Cleanup(func() {
		if t.Failed() {
			_, _ = os.Stderr.Write(b.Bytes())
		}
	})

	logger := consoleLogger.Load()
	consoleOutput := logger.logger.Writer()
	// PanicfCtx falls back to the stdlib logger when the file loggers are not set up
	stdlibOutput := log.Writer()
	logger.logger.SetOutput(b)
	log.SetOutput(b)
	defer func() {
		FlushLogBuffers()
		logger.FlushBufferToLog()
		logger.logger.SetOutput(consoleOutput)
		log.SetOutput(stdlibOutput)
		// cleanups run before a panicking test is marked failed, so print here rather than relying on t.Failed()
		if r := recover(); r != nil {
			_, _ = os.Stderr.Write(b.Bytes())
			panic(r)
		}
	}()
	f()
}

// syncBuffer is a bytes.Buffer that is safe for concurrent writes from multiple loggers.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// Write appends p to the buffer.
func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// Bytes returns the contents of the buffer.
func (b *syncBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Bytes()
}

// CaptureConsoleLogs returns the console logs produced by function f. The logs are also written to stderr.
func CaptureConsoleLogs(t testing.TB, f func()) string {
	t.Helper()
	b := &bytes.Buffer{}
	// A deferred reset in this function would run after b.String() is evaluated, while other goroutines can still
	// write to b. The closure restores the output (and takes the logger mutex) before the read, even if f panics.
	func() {
		consoleLogger.Load().logger.SetOutput(io.MultiWriter(b, os.Stderr))
		defer consoleLogger.Load().logger.SetOutput(os.Stderr)
		f()
		FlushLogBuffers()
		consoleLogger.Load().FlushBufferToLog()
	}()
	return b.String()
}

// AssertLogContains asserts that the logs produced by function f contain string s.
func AssertLogContains(t *testing.T, s string, f func()) {
	t.Helper()
	assert.Contains(t, CaptureConsoleLogs(t, f), s)
}

// AssertLogNotContains asserts that the logs produced by function f do not contain string s.
func AssertLogNotContains(t *testing.T, s string, f func()) {
	t.Helper()
	assert.NotContains(t, CaptureConsoleLogs(t, f), s)
}

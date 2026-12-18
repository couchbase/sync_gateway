// Copyright 2026-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

package indextest

import (
	"context"
	"net/http"
	"sync"
	"testing"

	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/db"
	"github.com/couchbase/sync_gateway/rest"
	"github.com/couchbase/sync_gateway/testing/require"
)

// lostIndexCreates counts CREATE INDEX calls per index name, and loses the first create of each index in lostNames:
// it reports success without creating the index. This is what Couchbase Server does when two nodes race the same
// CREATE INDEX ... IF NOT EXISTS and the indexers reject both as duplicates.
type lostIndexCreates struct {
	lostNames []string
	lock      sync.Mutex
	counts    map[string]int
}

// recordCreate counts a create of indexName and returns true if that create should be lost.
func (l *lostIndexCreates) recordCreate(indexName string) (lose bool) {
	l.lock.Lock()
	defer l.lock.Unlock()
	l.counts[indexName]++
	return l.counts[indexName] == 1 && base.ContainsString(l.lostNames, indexName)
}

func (l *lostIndexCreates) count(indexName string) int {
	l.lock.Lock()
	defer l.lock.Unlock()
	return l.counts[indexName]
}

// lostCreateN1QLStore is a N1QLStore whose CREATE INDEX ... IF NOT EXISTS calls go through lostIndexCreates.
type lostCreateN1QLStore struct {
	base.N1QLStore
	creates *lostIndexCreates
}

func (s *lostCreateN1QLStore) CreateIndexIfNotExists(ctx context.Context, indexName string, expression string, filterExpression string, options *base.N1qlIndexOptions) error {
	if s.creates.recordCreate(indexName) {
		return nil
	}
	return s.N1QLStore.CreateIndexIfNotExists(ctx, indexName, expression, filterExpression, options)
}

// TestInitializeIndexesRecreatesLostIndex checks that database start-up creates an index again when BUILD INDEX can't
// find it because its create was lost on the server.
func TestInitializeIndexesRecreatesLostIndex(t *testing.T) {
	if base.UnitTestUrlIsWalrus() || base.TestsDisableGSI() {
		t.Skip("This test only works against Couchbase Server with GSI enabled")
	}

	creates := &lostIndexCreates{
		// Only one of these is created, depending on whether the database uses the legacy sync docs index.
		lostNames: []string{"sg_roles_x1", "sg_syncDocs_x1"},
		counts:    make(map[string]int),
	}

	rt := rest.NewRestTester(t, &rest.RestTesterConfig{PersistentConfig: true})
	defer rt.Close()
	rt.ServerContext().DatabaseInitManager.SetInitializeIndexesFunc(t, func(ctx context.Context, n1qlStore base.N1QLStore, options db.InitializeIndexOptions) error {
		return db.InitializeIndexes(ctx, &lostCreateN1QLStore{N1QLStore: n1qlStore, creates: creates}, options)
	})

	rest.RequireStatus(t, rt.CreateDatabase("db", rt.NewDbConfig()), http.StatusCreated)
	rt.WaitForDBOnline()

	lostIndexName := "sg_roles_x1"
	if rt.GetDatabase().UseLegacySyncDocsIndex() {
		lostIndexName = "sg_syncDocs_x1"
	}
	require.GreaterOrEqual(t, creates.count(lostIndexName), 2, "expected %s to be created again after the first create was lost", lostIndexName)

	// Indexes are created on the primary store of a dual metadata store, as in ServerContext.
	var metadataStore base.DataStore = rt.GetDatabase().MetadataStore
	if dual, isDual := metadataStore.(*base.MetadataStore); isDual {
		metadataStore = dual.Primary()
	}
	n1qlStore, ok := base.AsN1QLStore(metadataStore)
	require.True(t, ok, "metadata store %T is not a N1QLStore", metadataStore)
	// Look the index up the same way InitializeIndexes does: system:indexes leaves out _system._mobile, and the
	// system:all_indexes lookup doesn't match _default._default.
	var indexesMeta map[string]base.IndexMeta
	var err error
	if base.IsMobileSystemCollection(n1qlStore) {
		indexesMeta, err = base.GetSystemCollectionIndexesMeta(base.TestCtx(t), n1qlStore, n1qlStore.ScopeName(), n1qlStore.CollectionName(), []string{lostIndexName})
	} else {
		indexesMeta, err = base.GetIndexesMeta(base.TestCtx(t), n1qlStore, []string{lostIndexName})
	}
	require.NoError(t, err)
	lostIndexMeta, ok := indexesMeta[lostIndexName]
	require.True(t, ok, "expected index %s to exist", lostIndexName)
	require.Equal(t, base.IndexStateOnline, lostIndexMeta.State)
}

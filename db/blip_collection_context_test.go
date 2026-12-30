// Copyright 2026-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

package db

import (
	"testing"

	"github.com/couchbase/sync_gateway/testing/require"
)

func TestBlipCollectionsMarkCaughtUp(t *testing.T) {
	t.Run("named collections", func(t *testing.T) {
		first, second := &blipSyncCollectionContext{}, &blipSyncCollectionContext{}
		collections := &blipCollections{}
		collections.set([]*blipSyncCollectionContext{first, second})

		require.False(t, collections.markCaughtUp(first))
		require.False(t, collections.markCaughtUp(first), "a repeated collection must not count as the other one")
		require.True(t, collections.markCaughtUp(second))
		require.False(t, collections.markCaughtUp(second), "only one call can complete the replication")
	})
	t.Run("non-collection aware", func(t *testing.T) {
		collection := &blipSyncCollectionContext{}
		collections := &blipCollections{}
		collections.setNonCollectionAware(collection)

		require.True(t, collections.markCaughtUp(collection))
		require.False(t, collections.markCaughtUp(collection))
	})
}

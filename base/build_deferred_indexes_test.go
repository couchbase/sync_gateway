// Copyright 2026-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

package base

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
)

// buildErrorsN1QLStore is a N1QLStore that only handles BUILD INDEX statements. Each build returns the next error from
// buildErrs, and builds after the last one succeed. Any other method panics on the nil embedded N1QLStore.
type buildErrorsN1QLStore struct {
	N1QLStore
	lock       sync.Mutex
	buildErrs  []error
	buildCalls int
}

func (s *buildErrorsN1QLStore) EscapedKeyspace() string {
	return "`bucket`.`scope`.`collection`"
}

func (s *buildErrorsN1QLStore) executeStatement(statement string) error {
	if !strings.HasPrefix(statement, "BUILD INDEX") {
		return errors.New("unexpected statement: " + statement)
	}
	s.lock.Lock()
	defer s.lock.Unlock()
	s.buildCalls++
	if s.buildCalls > len(s.buildErrs) {
		return nil
	}
	return s.buildErrs[s.buildCalls-1]
}

func (s *buildErrorsN1QLStore) numBuildCalls() int {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.buildCalls
}

// recreateCounter is a recreate function for BuildDeferredIndexesWithRecreate that counts its calls and returns err.
type recreateCounter struct {
	lock  sync.Mutex
	calls int
	err   error
}

func (r *recreateCounter) recreate(context.Context) error {
	r.lock.Lock()
	defer r.lock.Unlock()
	r.calls++
	return r.err
}

func (r *recreateCounter) numCalls() int {
	r.lock.Lock()
	defer r.lock.Unlock()
	return r.calls
}

func TestBuildDeferredIndexesWithRecreate(t *testing.T) {
	indexNotFoundErr := errors.New("[5000] GSI index sg_roles_x1 not found.")

	testCases := []struct {
		name              string
		buildErrs         []error
		withRecreate      bool
		recreateErr       error
		wantBuildCalls    int
		wantRecreateCalls int
	}{
		{
			name:           "built first time",
			withRecreate:   true,
			wantBuildCalls: 1,
		},
		{
			// Fewer not found errors than buildIndexNotFoundRecreateAfter are a propagation delay, so no recreate.
			name:           "index shows up before the recreate threshold",
			buildErrs:      []error{indexNotFoundErr, indexNotFoundErr},
			withRecreate:   true,
			wantBuildCalls: 3,
		},
		{
			name:              "lost index is created again",
			buildErrs:         []error{indexNotFoundErr, indexNotFoundErr, indexNotFoundErr},
			withRecreate:      true,
			wantBuildCalls:    4,
			wantRecreateCalls: 1,
		},
		{
			// The build still can't find the index after a failed recreate, so the next attempt recreates again.
			name:              "recreate error is retried",
			buildErrs:         []error{indexNotFoundErr, indexNotFoundErr, indexNotFoundErr, indexNotFoundErr},
			withRecreate:      true,
			recreateErr:       errors.New("recreate failed"),
			wantBuildCalls:    5,
			wantRecreateCalls: 2,
		},
		{
			name:           "nil recreate only retries the build",
			buildErrs:      []error{indexNotFoundErr, indexNotFoundErr, indexNotFoundErr},
			wantBuildCalls: 4,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Each retry sleeps for real (about 1s, 2s, 4s), so run the cases side by side.
			t.Parallel()
			store := &buildErrorsN1QLStore{buildErrs: tc.buildErrs}
			counter := &recreateCounter{err: tc.recreateErr}
			var recreate func(context.Context) error
			if tc.withRecreate {
				recreate = counter.recreate
			}

			err := BuildDeferredIndexesWithRecreate(TestCtx(t), store, []string{"sg_roles_x1"}, recreate)
			require.NoError(t, err)
			assert.Equal(t, tc.wantBuildCalls, store.numBuildCalls())
			assert.Equal(t, tc.wantRecreateCalls, counter.numCalls())
		})
	}
}

// TestBuildDeferredIndexesKeyspaceNotFoundDoesNotRecreate checks that a BUILD INDEX error for a missing keyspace, which
// also contains "not found", doesn't make BuildDeferredIndexesWithRecreate create the indexes again. Each recreate runs
// the full CREATE INDEX retry loop, which can't succeed on a keyspace that doesn't exist.
func TestBuildDeferredIndexesKeyspaceNotFoundDoesNotRecreate(t *testing.T) {
	keyspaceNotFoundErr := errors.New("Keyspace not found in CB datastore: default:bucket.scope.collection")
	buildErrs := make([]error, 20)
	for i := range buildErrs {
		buildErrs[i] = keyspaceNotFoundErr
	}
	store := &buildErrorsN1QLStore{buildErrs: buildErrs}
	counter := &recreateCounter{}

	// The first recreate would come on the 3rd build, at most 4.5s in with the jittered 1s and 2s sleeps.
	ctx, cancel := context.WithTimeout(TestCtx(t), 6*time.Second)
	defer cancel()
	_ = BuildDeferredIndexesWithRecreate(ctx, store, []string{"sg_roles_x1"}, counter.recreate)
	require.GreaterOrEqual(t, store.numBuildCalls(), buildIndexNotFoundRecreateAfter)
	assert.Equal(t, 0, counter.numCalls(), "recreate should not be called for a keyspace not found error")
}

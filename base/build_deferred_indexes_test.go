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
	"testing"

	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
)

// scriptedN1QLStore is a N1QLStore that only handles index creates and builds. Each call returns the next error from
// createErrs or buildErrs, and calls after the last one succeed. Any other method panics on the nil embedded N1QLStore.
type scriptedN1QLStore struct {
	N1QLStore
	createErrs  []error
	buildErrs   []error
	createCalls int
	buildCalls  int
}

func (s *scriptedN1QLStore) CreateIndexIfNotExists(context.Context, string, string, string, *N1qlIndexOptions) error {
	s.createCalls++
	if s.createCalls > len(s.createErrs) {
		return nil
	}
	return s.createErrs[s.createCalls-1]
}

func (s *scriptedN1QLStore) EscapedKeyspace() string {
	return "`bucket`.`scope`.`collection`"
}

func (s *scriptedN1QLStore) executeStatement(statement string) error {
	if !strings.HasPrefix(statement, "BUILD INDEX") {
		return errors.New("unexpected statement: " + statement)
	}
	s.buildCalls++
	if s.buildCalls > len(s.buildErrs) {
		return nil
	}
	return s.buildErrs[s.buildCalls-1]
}

var testRolesIndex = []IndexDefinition{{Name: "sg_roles_x1", Expression: "roles", Options: &N1qlIndexOptions{DeferBuild: true}}}

func TestCreateAndBuildDeferredIndexesRetry(t *testing.T) {
	indexNotFoundErr := errors.New("[5000] GSI index sg_roles_x1 not found.")
	// A syntax error stops the retries, and any other create error is retried.
	createErr := errors.New("syntax error")
	transientCreateErr := errors.New("Index creation failed")
	transientBuildErr := errors.New("Indexer is not ready")

	testCases := []struct {
		name            string
		createErrs      []error
		buildErrs       []error
		wantErr         error
		wantCreateCalls int
		wantBuildCalls  int
	}{
		{
			name:            "built first time",
			wantCreateCalls: 1,
			wantBuildCalls:  1,
		},
		{
			name:            "first create error is returned without a build",
			createErrs:      []error{createErr},
			wantErr:         createErr,
			wantCreateCalls: 1,
			wantBuildCalls:  0,
		},
		{
			name:            "transient create error is retried",
			createErrs:      []error{transientCreateErr},
			wantCreateCalls: 2,
			wantBuildCalls:  1,
		},
		{
			name:            "lost index is created again",
			buildErrs:       []error{indexNotFoundErr},
			wantCreateCalls: 2,
			wantBuildCalls:  2,
		},
		{
			name:            "create error after a failed build is returned",
			createErrs:      []error{nil, createErr},
			buildErrs:       []error{indexNotFoundErr},
			wantErr:         createErr,
			wantCreateCalls: 2,
			wantBuildCalls:  1,
		},
		{
			name:            "build error other than not found is retried",
			buildErrs:       []error{transientBuildErr},
			wantCreateCalls: 2,
			wantBuildCalls:  2,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Each retry sleeps for real (about 1s), so run the cases side by side.
			t.Parallel()
			store := &scriptedN1QLStore{createErrs: tc.createErrs, buildErrs: tc.buildErrs}

			err := CreateAndBuildDeferredIndexes(TestCtx(t), store, testRolesIndex)
			if tc.wantErr != nil {
				require.ErrorContains(t, err, tc.wantErr.Error())
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.wantCreateCalls, store.createCalls)
			assert.Equal(t, tc.wantBuildCalls, store.buildCalls)
		})
	}
}

// TestCreateAndBuildDeferredIndexesCreatesAllBeforeRetry checks that an error that may clear up on one index doesn't
// stop the other indexes from being created in the same attempt.
func TestCreateAndBuildDeferredIndexesCreatesAllBeforeRetry(t *testing.T) {
	indexes := []IndexDefinition{
		{Name: "sg_roles_x1", Expression: "roles", Options: &N1qlIndexOptions{DeferBuild: true}},
		{Name: "sg_access_x1", Expression: "access", Options: &N1qlIndexOptions{DeferBuild: true}},
	}
	store := &scriptedN1QLStore{createErrs: []error{errors.New("Index creation failed")}}

	require.NoError(t, CreateAndBuildDeferredIndexes(TestCtx(t), store, indexes))
	// Both indexes in the first attempt, then both again in the second.
	assert.Equal(t, 4, store.createCalls)
	assert.Equal(t, 1, store.buildCalls)
}

/*
Copyright 2018-Present Couchbase, Inc.

Use of this software is governed by the Business Source License included in
the file licenses/BSL-Couchbase.txt.  As of the Change Date specified in that
file, in accordance with the Business Source License, use of this software will
be governed by the Apache License, Version 2.0, included in the file
licenses/APL2.txt.
*/

package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"text/template"
	"time"

	"github.com/couchbase/go-blip"
	"github.com/couchbase/gocb/v2"
	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/channels"
	"github.com/couchbase/sync_gateway/db"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// This test performs the following steps against the Sync Gateway passive blip replicator:
//
// - Setup
//   - Create an httptest server listening on a port that wraps the Sync Gateway Admin Handler
//   - Make a BLIP/Websocket client connection to Sync Gateway
//
// - Test
//   - Verify Sync Gateway will accept the doc revision that is about to be sent
//   - Send the doc revision in a rev request
//   - Call changes endpoint and verify that it knows about the revision just sent
//   - Call subChanges api and make sure we get expected changes back
//
// Replication Spec: https://github.com/couchbase/couchbase-lite-core/wiki/Replication-Protocol#proposechanges
func TestBlipPushRevisionInspectChanges(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg)

	bt := NewBlipTesterFromSpec(t, BlipTesterSpec{GuestEnabled: true})
	defer bt.Close()
	bt.restTester.GetDatabase().EnableAllowConflicts(bt.TB())

	// Verify Sync Gateway will accept the doc revision that is about to be sent
	var changeList [][]interface{}
	changesRequest := bt.newRequest()
	changesRequest.SetProfile("changes")
	changesRequest.SetBody([]byte(`[["1", "foo", "1-abc", false]]`)) // [sequence, docID, revID]
	sent := bt.sender.Send(changesRequest)
	assert.True(t, sent)
	changesResponse := changesRequest.Response()
	assert.Equal(t, changesRequest.SerialNumber(), changesResponse.SerialNumber())
	body, err := changesResponse.Body()
	assert.NoError(t, err, "Error reading changes response body")
	err = base.JSONUnmarshal(body, &changeList)
	require.NoError(t, err, "Error unmarshalling response body: %s", body)
	require.Len(t, changeList, 1) // Should be 1 row, corresponding to the single doc that was queried in changes
	changeRow := changeList[0]
	assert.Len(t, changeRow, 0) // Should be empty, meaning the server is saying it doesn't have the revision yet

	// Send the doc revision in a rev request
	_, _, revResponse, err := bt.SendRev(
		"foo",
		"1-abc",
		[]byte(`{"key": "val"}`),
		blip.Properties{},
	)
	assert.NoError(t, err)

	_, err = revResponse.Body()
	assert.NoError(t, err, "Error unmarshalling response body")

	// Call changes with a hypothetical new revision, assert that it returns last pushed revision
	var changeList2 [][]interface{}
	changesRequest2 := bt.newRequest()
	changesRequest2.SetProfile("changes")
	changesRequest2.SetBody([]byte(`[["2", "foo", "2-xyz", false]]`)) // [sequence, docID, revID]
	sent2 := bt.sender.Send(changesRequest2)
	assert.True(t, sent2)
	changesResponse2 := changesRequest2.Response()
	assert.Equal(t, changesRequest2.SerialNumber(), changesResponse2.SerialNumber())
	body2, err := changesResponse2.Body()
	assert.NoError(t, err, "Error reading changes response body")
	err = base.JSONUnmarshal(body2, &changeList2)
	assert.NoError(t, err, "Error unmarshalling response body")
	assert.Len(t, changeList2, 1) // Should be 1 row, corresponding to the single doc that was queried in changes
	changeRow2 := changeList2[0]
	assert.Len(t, changeRow2, 1) // Should have 1 item in row, which is the rev id of the previous revision pushed
	assert.Equal(t, "1-abc", changeRow2[0])

	// Call subChanges api and make sure we get expected changes back
	receivedChangesRequestWg := sync.WaitGroup{}

	// When this test sends subChanges, Sync Gateway will send a changes request that must be handled
	bt.blipContext.HandlerForProfile["changes"] = func(request *blip.Message) {

		log.Printf("got changes message: %+v", request)
		body, err := request.Body()
		log.Printf("changes body: %v, err: %v", string(body), err)

		if string(body) != "null" {

			// Expected changes body: [[1,"foo","1-abc"]]
			changeListReceived := [][]interface{}{}
			err = base.JSONUnmarshal(body, &changeListReceived)
			assert.NoError(t, err, "Error unmarshalling changes received")
			assert.Len(t, changeListReceived, 1)
			change := changeListReceived[0] // [1,"foo","1-abc"]
			assert.Len(t, change, 3)
			assert.Equal(t, float64(1), change[0].(float64)) // Expect sequence to be 1, since first item in DB
			assert.Equal(t, "foo", change[1])                // Doc id of pushed rev
			assert.Equal(t, "1-abc", change[2])              // Rev id of pushed rev

		}

		if !request.NoReply() {
			// Send an empty response to avoid the Sync: Invalid response to 'changes' message
			response := request.Response()
			emptyResponseVal := []interface{}{}
			emptyResponseValBytes, err := base.JSONMarshal(emptyResponseVal)
			assert.NoError(t, err, "Error marshalling response")
			response.SetBody(emptyResponseValBytes)
		}

		receivedChangesRequestWg.Done()

	}

	// Send subChanges to subscribe to changes, which will cause the "changes" profile handler above to be called back
	subChangesRequest := bt.newRequest()
	subChangesRequest.SetProfile("subChanges")
	subChangesRequest.Properties["continuous"] = "true"
	// Expect two callbacks on the "changes" profile handler: one for the pushed rev, and one empty (body
	// "null") request that the handler ignores. Count them before sending, since the handler can run as
	// soon as subChanges is on the wire.
	receivedChangesRequestWg.Add(2)
	sent = bt.sender.Send(subChangesRequest)
	assert.True(t, sent)
	subChangesResponse := subChangesRequest.Response()
	assert.Equal(t, subChangesRequest.SerialNumber(), subChangesResponse.SerialNumber())

	// Wait until we got the expected callback on the "changes" profile handler
	timeoutErr := WaitWithTimeout(&receivedChangesRequestWg, time.Second*5)
	assert.NoError(t, timeoutErr, "Timed out waiting")
}

// Start subChanges w/ continuous=true, batchsize=10
// Make several updates
// Wait until we get the expected updates
func TestContinuousChangesSubscription(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg, base.KeyChanges, base.KeyCache)

	bt := NewBlipTester(t)
	defer func() {
		unsubChangesRequest := bt.newRequest()
		blip.NewRequest()
		unsubChangesRequest.SetProfile(db.MessageUnsubChanges)
		assert.True(t, bt.sender.Send(unsubChangesRequest))
		unsubChangesResponse := unsubChangesRequest.Response()
		assert.Equal(t, "", unsubChangesResponse.Properties[db.BlipErrorCode])
		bt.Close()
	}()
	// Counter/Waitgroup to help ensure that all callbacks on continuous changes handler are received
	receivedChangesWg := sync.WaitGroup{}

	// When this test sends subChanges, Sync Gateway will send a changes request that must be handled
	lastReceivedSeq := float64(0)
	var numbatchesReceived int32
	nonIntegerSequenceReceived := false
	changeCount := 0
	bt.blipContext.HandlerForProfile["changes"] = func(request *blip.Message) {

		body, err := request.Body()
		require.NoError(t, err)
		if string(body) != "null" {

			atomic.AddInt32(&numbatchesReceived, 1)

			// Expected changes body: [[1,"foo","1-abc"]]
			changeListReceived := [][]interface{}{}
			err = base.JSONUnmarshal(body, &changeListReceived)
			assert.NoError(t, err, "Error unmarshalling changes received")

			for _, change := range changeListReceived {

				// The change should have three items in the array
				// [1,"foo","1-abc"]
				assert.Len(t, change, 3)

				// Make sure sequence numbers are monotonically increasing
				receivedSeq, ok := change[0].(float64)
				if ok {
					assert.True(t, receivedSeq > lastReceivedSeq)
					lastReceivedSeq = receivedSeq
				} else {
					nonIntegerSequenceReceived = true
					log.Printf("Unexpected non-integer sequence received: %v", change[0])
				}

				// Verify doc id and rev id have expected vals
				docID := change[1].(string)
				assert.True(t, strings.HasPrefix(docID, "foo"))
				assert.Equal(t, "1-abc", change[2]) // Rev id of pushed rev
				changeCount++
				receivedChangesWg.Done()
			}

		}

		if !request.NoReply() {
			// Send an empty response to avoid the Sync: Invalid response to 'changes' message
			response := request.Response()
			emptyResponseVal := []interface{}{}
			emptyResponseValBytes, err := base.JSONMarshal(emptyResponseVal)
			assert.NoError(t, err, "Error marshalling response")
			response.SetBody(emptyResponseValBytes)
		}

	}

	// Send subChanges to subscribe to changes, which will cause the "changes" profile handler above to be called back
	subChangesRequest := bt.newRequest()
	subChangesRequest.SetProfile("subChanges")
	subChangesRequest.Properties["continuous"] = "true"
	subChangesRequest.Properties["batch"] = "10" // default batch size is 200, lower this to 10 to make sure we get multiple batches
	subChangesRequest.SetCompressed(false)
	sent := bt.sender.Send(subChangesRequest)
	assert.True(t, sent)
	subChangesResponse := subChangesRequest.Response()
	assert.Equal(t, subChangesRequest.SerialNumber(), subChangesResponse.SerialNumber())

	for i := 1; i < 1500; i++ {
		// // Add a change: Send an unsolicited doc revision in a rev request
		receivedChangesWg.Add(1)
		_, _, revResponse, err := bt.SendRev(
			fmt.Sprintf("foo-%d", i),
			"1-abc",
			[]byte(`{"key": "val"}`),
			blip.Properties{},
		)
		require.NoError(t, err)

		_, err = revResponse.Body()
		assert.NoError(t, err, "Error unmarshalling response body")

	}

	// Wait until all expected changes are received by change handler
	require.NoError(t, WaitWithTimeout(&receivedChangesWg, time.Second*30))

	// Since batch size was set to 10, and 15 docs were added, expect at _least_ 2 batches
	numBatchesReceivedSnapshot := atomic.LoadInt32(&numbatchesReceived)
	assert.True(t, numBatchesReceivedSnapshot >= 2)

	assert.False(t, nonIntegerSequenceReceived, "Unexpected non-integer sequence seen.")
}

// Make several updates
// Start subChanges w/ continuous=false, batchsize=20
// Validate we get the expected updates and changes ends
func TestBlipOneShotChangesSubscription(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg)

	bt := NewBlipTester(t)
	defer bt.Close()

	// Counter/Waitgroup to help ensure that all callbacks on continuous changes handler are received
	receivedChangesWg := sync.WaitGroup{}
	receivedCaughtUpChange := false

	// Build set of docids
	docIdsReceived := make(map[string]bool)
	for i := 1; i < 105; i++ {
		docIdsReceived[fmt.Sprintf("preOneShot-%d", i)] = false
	}

	// When this test sends subChanges, Sync Gateway will send a changes request that must be handled
	lastReceivedSeq := float64(0)
	var numbatchesReceived int32
	nonIntegerSequenceReceived := false
	bt.blipContext.HandlerForProfile["changes"] = func(request *blip.Message) {

		body, err := request.Body()
		require.NoError(t, err)

		if string(body) != "null" {

			atomic.AddInt32(&numbatchesReceived, 1)

			// Expected changes body: [[1,"foo","1-abc"]]
			changeListReceived := [][]interface{}{}
			err = base.JSONUnmarshal(body, &changeListReceived)
			assert.NoError(t, err, "Error unmarshalling changes received")

			for _, change := range changeListReceived {

				// The change should have three items in the array
				// [1,"foo","1-abc"]
				assert.Len(t, change, 3)

				// Make sure sequence numbers are monotonically increasing
				receivedSeq, ok := change[0].(float64)
				if ok {
					assert.True(t, receivedSeq > lastReceivedSeq)
					lastReceivedSeq = receivedSeq
				} else {
					nonIntegerSequenceReceived = true
					log.Printf("Unexpected non-integer sequence received: %v", change[0])
				}

				// Verify doc id and rev id have expected vals
				docID := change[1].(string)
				assert.True(t, strings.HasPrefix(docID, "preOneShot"))
				assert.Equal(t, "1-abc", change[2]) // Rev id of pushed rev
				docIdsReceived[docID] = true
				receivedChangesWg.Done()
			}

		} else {
			receivedCaughtUpChange = true
			receivedChangesWg.Done()

		}

		if !request.NoReply() {
			// Send an empty response to avoid the Sync: Invalid response to 'changes' message
			response := request.Response()
			emptyResponseVal := []interface{}{}
			emptyResponseValBytes, err := base.JSONMarshal(emptyResponseVal)
			assert.NoError(t, err, "Error marshalling response")
			response.SetBody(emptyResponseValBytes)
		}

	}

	// Increment waitgroup to account for the expected 'caught up' nil changes entry.
	receivedChangesWg.Add(1)

	cacheWaiter := bt.DatabaseContext().NewDCPCachingCountWaiter(t)
	cacheWaiter.Add(len(docIdsReceived))
	// Add documents
	for docID := range docIdsReceived {
		// // Add a change: Send an unsolicited doc revision in a rev request
		_, _, revResponse, err := bt.SendRev(
			docID,
			"1-abc",
			[]byte(`{"key": "val"}`),
			blip.Properties{},
		)
		require.NoError(t, err)
		_, err = revResponse.Body()
		assert.NoError(t, err, "Error unmarshalling response body")
		receivedChangesWg.Add(1)
	}

	// Wait for documents to be processed and available for changes
	cacheWaiter.Wait()

	// Send subChanges to subscribe to changes, which will cause the "changes" profile handler above to be called back
	subChangesRequest := bt.newRequest()
	subChangesRequest.SetProfile("subChanges")
	subChangesRequest.Properties["continuous"] = "false"
	subChangesRequest.Properties["batch"] = "10" // default batch size is 200, lower this to 10 to make sure we get multiple batches
	subChangesRequest.SetCompressed(false)
	sent := bt.sender.Send(subChangesRequest)
	assert.True(t, sent)
	subChangesResponse := subChangesRequest.Response()
	assert.Equal(t, subChangesRequest.SerialNumber(), subChangesResponse.SerialNumber())

	// Wait until all expected changes are received by change handler
	// receivedChangesWg.Wait()
	timeoutErr := WaitWithTimeout(&receivedChangesWg, time.Second*60)
	assert.NoError(t, timeoutErr, "Timed out waiting for all changes.")

	// Since batch size was set to 10, and 15 docs were added, expect at _least_ 2 batches
	numBatchesReceivedSnapshot := atomic.LoadInt32(&numbatchesReceived)
	assert.True(t, numBatchesReceivedSnapshot >= 2)

	// Validate all expected documents were received.
	for docID, received := range docIdsReceived {
		if !received {
			t.Errorf("Did not receive expected doc %s in changes", docID)
		}
	}

	// Validate that the 'caught up' message was sent
	assert.True(t, receivedCaughtUpChange)

	// Create a few more changes, validate that they aren't sent (subChanges has been closed).
	// Validated by the prefix matching in the subChanges callback, as well as waitgroup check below.
	for i := 0; i < 5; i++ {
		// // Add a change: Send an unsolicited doc revision in a rev request
		_, _, revResponse, err := bt.SendRev(
			fmt.Sprintf("postOneShot_%d", i),
			"1-abc",
			[]byte(`{"key": "val"}`),
			blip.Properties{},
		)
		require.NoError(t, err)
		_, err = revResponse.Body()
		assert.NoError(t, err, "Error unmarshalling response body")
		receivedChangesWg.Add(1)
	}

	// Wait long enough to ensure the changes aren't being sent
	expectedTimeoutErr := WaitWithTimeout(&receivedChangesWg, time.Second*1)
	if expectedTimeoutErr == nil {
		t.Errorf("Received additional changes after one-shot should have been closed.")
	}

	// Validate integer sequences
	assert.False(t, nonIntegerSequenceReceived, "Unexpected non-integer sequence seen.")
}

// Test subChanges w/ docID filter
func TestBlipSubChangesDocIDFilter(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg)

	bt := NewBlipTester(t)
	defer bt.Close()
	// Counter/Waitgroup to help ensure that all callbacks on continuous changes handler are received
	receivedChangesWg := sync.WaitGroup{}
	receivedCaughtUpChange := false

	// Build set of docids
	docIDsSent := make([]string, 0)
	docIDsExpected := make([]string, 0)
	docIDsReceived := make(map[string]bool)
	for i := 1; i <= 100; i++ {
		docID := fmt.Sprintf("docIDFiltered-%d", i)
		docIDsSent = append(docIDsSent, docID)
		// Filter to every 5th doc
		if i%5 == 0 {
			docIDsExpected = append(docIDsExpected, docID)
			docIDsReceived[docID] = false
		}
	}

	// When this test sends subChanges, Sync Gateway will send a changes request that must be handled
	lastReceivedSeq := float64(0)
	var numbatchesReceived int32
	nonIntegerSequenceReceived := false

	bt.blipContext.HandlerForProfile["changes"] = func(request *blip.Message) {

		body, err := request.Body()
		require.NoError(t, err)

		if string(body) != "null" {

			atomic.AddInt32(&numbatchesReceived, 1)

			// Expected changes body: [[1,"foo","1-abc"]]
			changeListReceived := [][]interface{}{}
			err = base.JSONUnmarshal(body, &changeListReceived)
			assert.NoError(t, err, "Error unmarshalling changes received")

			for _, change := range changeListReceived {

				// The change should have three items in the array
				// [1,"foo","1-abc"]
				assert.Len(t, change, 3)

				// Make sure sequence numbers are monotonically increasing
				receivedSeq, ok := change[0].(float64)
				if ok {
					assert.True(t, receivedSeq > lastReceivedSeq)
					lastReceivedSeq = receivedSeq
				} else {
					nonIntegerSequenceReceived = true
					log.Printf("Unexpected non-integer sequence received: %v", change[0])
				}

				// Verify doc id and rev id have expected vals
				docID := change[1].(string)
				assert.True(t, strings.HasPrefix(docID, "docIDFiltered"))
				assert.Equal(t, "1-abc", change[2]) // Rev id of pushed rev
				log.Printf("Changes got docID: %s", docID)

				// Ensure we only receive expected docs
				_, isExpected := docIDsReceived[docID]
				if !isExpected {
					t.Errorf("Received unexpected docId: %s", docID)
				} else {
					// Add to received set, to ensure we get all expected docs
					docIDsReceived[docID] = true
					receivedChangesWg.Done()
				}

			}

		} else {
			receivedCaughtUpChange = true
			receivedChangesWg.Done()

		}

		if !request.NoReply() {
			// Send an empty response to avoid the Sync: Invalid response to 'changes' message
			response := request.Response()
			emptyResponseVal := []interface{}{}
			emptyResponseValBytes, err := base.JSONMarshal(emptyResponseVal)
			assert.NoError(t, err, "Error marshalling response")
			response.SetBody(emptyResponseValBytes)
		}

	}

	// Increment waitgroup to account for the expected 'caught up' nil changes entry.
	receivedChangesWg.Add(1)

	cacheWaiter := bt.DatabaseContext().NewDCPCachingCountWaiter(t)

	// Add documents
	for _, docID := range docIDsSent {
		// // Add a change: Send an unsolicited doc revision in a rev request
		_, _, revResponse, err := bt.SendRev(
			docID,
			"1-abc",
			[]byte(`{"key": "val"}`),
			blip.Properties{},
		)
		assert.NoError(t, err)
		_, err = revResponse.Body()
		assert.NoError(t, err, "Error unmarshalling response body")
	}
	receivedChangesWg.Add(len(docIDsExpected))

	// Wait for documents to be processed and available for changes
	// 105 docs +
	cacheWaiter.AddAndWait(len(docIDsExpected))

	// TODO: Attempt a subChanges w/ continuous=true and docID filter

	// Send subChanges to subscribe to changes, which will cause the "changes" profile handler above to be called back
	subChangesRequest := bt.newRequest()
	subChangesRequest.SetProfile("subChanges")
	subChangesRequest.Properties["continuous"] = "false"
	subChangesRequest.Properties["batch"] = "10" // default batch size is 200, lower this to 5 to make sure we get multiple batches
	subChangesRequest.SetCompressed(false)

	body := db.SubChangesBody{DocIDs: docIDsExpected}
	bodyBytes, err := base.JSONMarshal(body)
	assert.NoError(t, err, "Error marshalling subChanges body.")

	subChangesRequest.SetBody(bodyBytes)

	sent := bt.sender.Send(subChangesRequest)
	assert.True(t, sent)
	subChangesResponse := subChangesRequest.Response()
	assert.Equal(t, subChangesRequest.SerialNumber(), subChangesResponse.SerialNumber())

	// Wait until all expected changes are received by change handler
	// receivedChangesWg.Wait()
	timeoutErr := WaitWithTimeout(&receivedChangesWg, time.Second*15)
	assert.NoError(t, timeoutErr, "Timed out waiting for all changes.")

	// Since batch size was set to 10, and 15 docs were added, expect at _least_ 2 batches
	numBatchesReceivedSnapshot := atomic.LoadInt32(&numbatchesReceived)
	assert.True(t, numBatchesReceivedSnapshot >= 2)

	// Validate all expected documents were received.
	for docID, received := range docIDsReceived {
		if !received {
			t.Errorf("Did not receive expected doc %s in changes", docID)
		}
	}

	// Validate that the 'caught up' message was sent
	assert.True(t, receivedCaughtUpChange)

	// Validate integer sequences
	assert.False(t, nonIntegerSequenceReceived, "Unexpected non-integer sequence seen.")
}

// Push proposed changes and ensure that the server accepts them
//
// 1. Start sync gateway in no-conflicts mode
// 2. Send changes push request with multiple doc revisions
// 3. Make sure there are no panics
// 4. Make sure that the server responds to accept the changes (empty array)
func TestProposedChangesNoConflictsMode(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg)

	bt := NewBlipTesterFromSpec(t, BlipTesterSpec{
		GuestEnabled: true,
	})
	defer bt.Close()

	proposeChangesRequest := bt.newRequest()
	proposeChangesRequest.SetProfile("proposeChanges")
	proposeChangesRequest.SetCompressed(true)

	// According to proposeChanges spec:
	// proposedChanges entries are of the form: [docID, revID, serverRevID]
	// where serverRevID is optional
	changesBody := `
[["foo", "1-abc"],
["foo2", "1-abc"]]
`
	proposeChangesRequest.SetBody([]byte(changesBody))
	sent := bt.sender.Send(proposeChangesRequest)
	assert.True(t, sent)
	proposeChangesResponse := proposeChangesRequest.Response()
	body, err := proposeChangesResponse.Body()
	assert.NoError(t, err, "Error getting changes response body")

	var changeList [][]interface{}
	err = base.JSONUnmarshal(body, &changeList)
	assert.NoError(t, err, "Error getting changes response body")

	// The common case of an empty array response tells the sender to send all of the proposed revisions,
	// so the changeList returned by Sync Gateway is expected to be empty
	assert.Len(t, changeList, 0)

}

// Validate SG sends conflicting rev when requested
func TestProposedChangesIncludeConflictingRev(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg)

	bt := NewBlipTesterFromSpec(t, BlipTesterSpec{
		GuestEnabled: true,
	})
	defer bt.Close()

	// Write existing docs to server directly (not via blip)
	rt := bt.restTester
	resp := rt.PutDoc("conflictingInsert", `{"version":1}`)
	conflictingInsertRev := resp.RevTreeID

	resp = rt.PutDoc("matchingInsert", `{"version":1}`)
	matchingInsertRev := resp.RevTreeID

	resp = rt.PutDoc("conflictingUpdate", `{"version":1}`)
	conflictingUpdateRev1 := resp.RevTreeID
	conflictingUpdateRev2 := rt.UpdateDocRev("conflictingUpdate", resp.RevTreeID, `{"version":2}`)

	resp = rt.PutDoc("matchingUpdate", `{"version":1}`)
	matchingUpdateRev1 := resp.RevTreeID
	matchingUpdateRev2 := rt.UpdateDocRev("matchingUpdate", resp.RevTreeID, `{"version":2}`)

	resp = rt.PutDoc("newUpdate", `{"version":1}`)
	newUpdateRev1 := resp.RevTreeID

	type proposeChangesCase struct {
		key           string
		revID         string
		parentRevID   string
		expectedValue interface{}
	}

	proposeChangesCases := []proposeChangesCase{
		proposeChangesCase{
			key:           "conflictingInsert",
			revID:         "1-abc",
			parentRevID:   "",
			expectedValue: map[string]interface{}{"status": float64(db.ProposedRev_Conflict), "rev": conflictingInsertRev},
		},
		proposeChangesCase{
			key:           "newInsert",
			revID:         "1-abc",
			parentRevID:   "",
			expectedValue: float64(db.ProposedRev_OK),
		},
		proposeChangesCase{
			key:           "matchingInsert",
			revID:         matchingInsertRev,
			parentRevID:   "",
			expectedValue: float64(db.ProposedRev_Exists),
		},
		proposeChangesCase{
			key:           "conflictingUpdate",
			revID:         "2-abc",
			parentRevID:   conflictingUpdateRev1,
			expectedValue: map[string]interface{}{"status": float64(db.ProposedRev_Conflict), "rev": conflictingUpdateRev2},
		},
		proposeChangesCase{
			key:           "newUpdate",
			revID:         "2-abc",
			parentRevID:   newUpdateRev1,
			expectedValue: float64(db.ProposedRev_OK),
		},
		proposeChangesCase{
			key:           "matchingUpdate",
			revID:         matchingUpdateRev2,
			parentRevID:   matchingUpdateRev1,
			expectedValue: float64(db.ProposedRev_Exists),
		},
	}

	proposeChangesRequest := bt.newRequest()
	proposeChangesRequest.SetProfile("proposeChanges")
	proposeChangesRequest.SetCompressed(true)
	proposeChangesRequest.Properties[db.ProposeChangesConflictsIncludeRev] = "true"

	// proposedChanges entries are of the form: [docID, revID, parentRevID], where parentRevID is optional
	proposedChanges := make([][]interface{}, 0)
	for _, c := range proposeChangesCases {
		changeEntry := []interface{}{
			c.key,
			c.revID,
		}
		if c.parentRevID != "" {
			changeEntry = append(changeEntry, c.parentRevID)
		}
		proposedChanges = append(proposedChanges, changeEntry)
	}
	proposeChangesBody, marshalErr := json.Marshal(proposedChanges)
	require.NoError(t, marshalErr)

	proposeChangesRequest.SetBody(proposeChangesBody)
	sent := bt.sender.Send(proposeChangesRequest)
	assert.True(t, sent)
	proposeChangesResponse := proposeChangesRequest.Response()
	bodyReader, err := proposeChangesResponse.BodyReader()
	assert.NoError(t, err, "Error getting changes response body reader")

	var changeList []interface{}
	decoder := base.JSONDecoder(bodyReader)
	decodeErr := decoder.Decode(&changeList)
	require.NoError(t, decodeErr)

	for i, entry := range changeList {
		assert.Equal(t, proposeChangesCases[i].expectedValue, entry)
	}

}

// Connect to public port with authentication
func TestPublicPortAuthentication(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg)

	rt := NewRestTester(t, &RestTesterConfig{
		SyncFn: channels.DocChannelsSyncFunction,
	})
	defer rt.Close()
	const (
		user1 = "user1"
		user2 = "user2"
	)
	rt.CreateUser(user1, []string{user1})
	rt.CreateUser(user2, []string{"*"})
	btUser1 := NewBlipTesterFromSpecWithRT(rt,
		&BlipTesterSpec{
			connectingUsername: user1,
		})
	defer btUser1.Close()

	// Send the user1 doc
	_, _, _, err := btUser1.SendRev(
		"foo",
		"1-abc",
		[]byte(`{"key": "val", "channels": ["user1"]}`),
		blip.Properties{},
	)
	require.NoError(t, err, "Error sending revision")

	btUser2 := NewBlipTesterFromSpecWithRT(rt, &BlipTesterSpec{
		connectingUsername: user2,
	})
	defer btUser2.Close()

	// Send the user2 doc, which is in a "random" channel, but it should be accessible due to * channel access
	_, _, _, err = btUser2.SendRev(
		"foo2",
		"1-abcd",
		[]byte(`{"key": "val", "channels": ["NBC"]}`),
		blip.Properties{},
	)
	require.NoError(t, err, "Error sending revision")

	// Assert that user1 received a single expected change
	changesChannelUser1 := btUser1.WaitForNumChanges(1)
	assert.Len(t, changesChannelUser1, 1)
	change := changesChannelUser1[0]
	AssertChangeEquals(t, change, ExpectedChange{docId: "foo", revId: "1-abc", sequence: "*", deleted: base.Ptr(false)})
	// Assert that user2 received user1's change as well as it's own change
	changesChannelUser2 := btUser2.WaitForNumChanges(2)
	assert.Len(t, changesChannelUser2, 2)
	change = changesChannelUser2[0]
	AssertChangeEquals(t, change, ExpectedChange{docId: "foo", revId: "1-abc", sequence: "*", deleted: base.Ptr(false)})

	change = changesChannelUser2[1]
	AssertChangeEquals(t, change, ExpectedChange{docId: "foo2", revId: "1-abcd", sequence: "*", deleted: base.Ptr(false)})

}

// Connect to public port with authentication, and validate user update during a replication
func TestPublicPortAuthenticationUserUpdate(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg)

	// Initialize restTester here, so that we can use custom sync function, and later modify user
	syncFunction := `
function(doc, oldDoc) {
  requireAccess("ABC")
}

`
	rtConfig := RestTesterConfig{
		SyncFn: syncFunction,
	}
	rt := NewRestTester(t, &rtConfig)
	defer rt.Close()

	const username = "user1"
	rt.CreateUser(username, nil)

	// Create bliptester that is connected as user1, with no access to channel ABC
	bt := NewBlipTesterFromSpecWithRT(rt, &BlipTesterSpec{
		connectingUsername: "user1",
	})
	defer bt.Close()

	// Attempt to send a doc, should be rejected
	_, _, _, sendErr := bt.SendRev(
		"foo",
		"1-abc",
		[]byte(`{"key": "val"}`),
		blip.Properties{},
	)
	assert.Error(t, sendErr, "Expected error sending rev (403 sg missing channel access)")

	// Set up a ChangeWaiter for this test, to block until the user change notification happens
	dbc := rt.GetDatabase()
	ctx := rt.Context()
	user1, err := dbc.Authenticator(ctx).GetUser(username)
	require.NoError(t, err)

	userDb, err := db.GetDatabase(dbc, user1)
	require.NoError(t, err)

	userWaiter := userDb.NewUserWaiter()

	// Update the user to grant them access to ABC
	response := rt.SendAdminRequest("PUT", "/db/_user/user1", GetUserPayload(t, "user1", "", "", rt.GetSingleDataStore(), []string{"ABC"}, nil))
	RequireStatus(t, response, 200)

	// Wait for notification
	db.WaitForUserWaiterChange(t, userWaiter)

	// Attempt to send the doc again, should succeed if the blip context also received notification
	_, _, _, sendErr = bt.SendRev(
		"foo",
		"1-abc",
		[]byte(`{"key": "val"}`),
		blip.Properties{},
	)
	assert.NoError(t, sendErr)

	// Validate that the doc was written (GET request doesn't get a 404)
	getResponse := rt.SendAdminRequest("GET", "/{{.keyspace}}/foo", "")
	RequireStatus(t, getResponse, 200)

}

// Start subChanges w/ continuous=true, batchsize=20
// Write a doc that grants access to itself for the active replication's user
func TestContinuousChangesDynamicGrant(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg, base.KeyChanges, base.KeyCache)
	// Initialize restTester here, so that we can use custom sync function, and later modify user
	syncFunction := `
function(doc, oldDoc) {
  access(doc.accessUser, doc.accessChannel)
  channel(doc.channels)
}

`

	rtConfig := RestTesterConfig{SyncFn: syncFunction}
	rt := NewRestTester(t, &rtConfig)
	defer rt.Close()

	const user1 = "user1"
	rt.CreateUser(user1, nil)
	// Create bliptester that is connected as user1, with no access to channel ABC
	bt := NewBlipTesterFromSpecWithRT(rt, &BlipTesterSpec{
		connectingUsername: user1,
	})
	defer bt.Close()

	// Counter/Waitgroup to help ensure that all callbacks on continuous changes handler are received
	receivedChangesWg := sync.WaitGroup{}
	revsFinishedWg := sync.WaitGroup{}

	// When this test sends subChanges, Sync Gateway will send a changes request that must be handled
	lastReceivedSeq := float64(0)
	var numbatchesReceived int32
	nonIntegerSequenceReceived := false
	changeCount := 0
	bt.blipContext.HandlerForProfile["changes"] = func(request *blip.Message) {

		body, err := request.Body()
		require.NoError(t, err)
		responseVal := [][]interface{}{}
		if string(body) != "null" {

			atomic.AddInt32(&numbatchesReceived, 1)

			// Expected changes body: [[1,"foo","1-abc"]]
			changeListReceived := [][]interface{}{}
			err = base.JSONUnmarshal(body, &changeListReceived)
			assert.NoError(t, err, "Error unmarshalling changes received")

			for _, change := range changeListReceived {

				// The change should have three items in the array
				// [1,"foo","1-abc"]
				assert.Len(t, change, 3)

				// Make sure sequence numbers are monotonically increasing
				receivedSeq, ok := change[0].(float64)
				if ok {
					assert.True(t, receivedSeq > lastReceivedSeq)
					lastReceivedSeq = receivedSeq
				} else {
					nonIntegerSequenceReceived = true
					log.Printf("Unexpected non-integer sequence received: %v", change[0])
				}

				revID := change[2].(string)
				responseVal = append(responseVal, []interface{}{revID})
				changeCount++
				receivedChangesWg.Done()
			}

		}

		if !request.NoReply() {
			// Send an empty response to avoid the Sync: Invalid response to 'changes' message
			response := request.Response()
			responseValBytes, err := base.JSONMarshal(responseVal)
			assert.NoError(t, err, "Error marshalling response")
			response.SetBody(responseValBytes)
		}

	}

	// -------- Rev handler callback --------
	bt.blipContext.HandlerForProfile["rev"] = func(request *blip.Message) {
		defer revsFinishedWg.Done()
		body, err := request.Body()
		require.NoError(t, err)

		var doc RestDocument
		err = base.JSONUnmarshal(body, &doc)
		if err != nil {
			panic(fmt.Sprintf("Unexpected err: %v", err))
		}
		log.Printf("got rev message: %+v", doc)
		_, isRemoved := doc[db.BodyRemoved]
		assert.False(t, isRemoved)

	}

	// Send subChanges to subscribe to changes, which will cause the "changes" profile handler above to be called back
	subChangesRequest := bt.newRequest()
	subChangesRequest.SetProfile("subChanges")
	subChangesRequest.Properties["continuous"] = "true"
	subChangesRequest.Properties["batch"] = "10" // default batch size is 200, lower this to 10 to make sure we get multiple batches
	subChangesRequest.SetCompressed(false)
	sent := bt.sender.Send(subChangesRequest)
	assert.True(t, sent)
	subChangesResponse := subChangesRequest.Response()
	assert.Equal(t, subChangesRequest.SerialNumber(), subChangesResponse.SerialNumber())

	// Write a doc that grants user1 access to channel ABC, and doc is also in channel ABC
	receivedChangesWg.Add(1)
	revsFinishedWg.Add(1)
	response := rt.SendAdminRequest("PUT", "/{{.keyspace}}/grantDoc", `{"accessUser":"user1", "accessChannel":"ABC", "channels":["ABC"]}`)
	RequireStatus(t, response, 201)
	rt.WaitForPendingChanges()

	// Wait until all expected changes are received by change handler
	timeoutErr := WaitWithTimeout(&receivedChangesWg, time.Second*5)
	assert.NoError(t, timeoutErr, "Timed out waiting for all changes.")

	revTimeoutErr := WaitWithTimeout(&revsFinishedWg, time.Second*5)
	assert.NoError(t, revTimeoutErr, "Timed out waiting for all revs.")

	assert.False(t, nonIntegerSequenceReceived, "Unexpected non-integer sequence seen.")

}

// Start subChanges w/ continuous=true, batchsize=20
// Start sending rev messages for documents that grant access to themselves for the active replication's user
func TestConcurrentRefreshUser(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg, base.KeyChanges, base.KeyCache)
	// Initialize restTester here, so that we can use custom sync function, and later modify user
	syncFunction := `
function(doc, oldDoc) {
  access(doc.accessUser, doc.accessChannel)
  channel(doc.channels)
}

`
	rtConfig := RestTesterConfig{SyncFn: syncFunction}
	rt := NewRestTester(t, &rtConfig)
	defer rt.Close()

	const user1 = "user1"
	rt.CreateUser(user1, nil)
	// Create bliptester that is connected as user1, with no access to channel ABC
	bt := NewBlipTesterFromSpecWithRT(rt, &BlipTesterSpec{
		connectingUsername: user1,
	})
	defer bt.Close()

	// Counter/Waitgroup to help ensure that all callbacks on continuous changes handler are received
	receivedChangesWg := sync.WaitGroup{}
	revsFinishedWg := sync.WaitGroup{}

	// When this test sends subChanges, Sync Gateway will send a changes request that must be handled
	lastReceivedSeq := float64(0)
	var numbatchesReceived int32
	nonIntegerSequenceReceived := false
	changeCount := 0
	bt.blipContext.HandlerForProfile["changes"] = func(request *blip.Message) {

		body, err := request.Body()
		require.NoError(t, err)
		responseVal := [][]interface{}{}
		if string(body) != "null" {

			atomic.AddInt32(&numbatchesReceived, 1)

			// Expected changes body: [[1,"foo","1-abc"]]
			changeListReceived := [][]interface{}{}
			err = base.JSONUnmarshal(body, &changeListReceived)
			assert.NoError(t, err, "Error unmarshalling changes received")

			for _, change := range changeListReceived {

				// The change should have three items in the array
				// [1,"foo","1-abc"]
				assert.Len(t, change, 3)

				// Make sure sequence numbers are monotonically increasing
				receivedSeq, ok := change[0].(float64)
				if ok {
					assert.True(t, receivedSeq > lastReceivedSeq)
					lastReceivedSeq = receivedSeq
				} else {
					nonIntegerSequenceReceived = true
					log.Printf("Unexpected non-integer sequence received: %v", change[0])
				}

				revID := change[2].(string)
				responseVal = append(responseVal, []interface{}{revID})
				changeCount++
				receivedChangesWg.Done()
			}

		}

		if !request.NoReply() {
			// Send changes response
			// TODO: Sleeping here to avoid race in CBG-462, which appears to be occurring when there's very low latency
			// between the sendBatchOfChanges request and the response
			time.Sleep(10 * time.Millisecond)
			response := request.Response()
			responseValBytes, err := base.JSONMarshal(responseVal)
			assert.NoError(t, err, "Error marshalling response")
			response.SetBody(responseValBytes)
		}

	}

	// -------- Rev handler callback --------
	bt.blipContext.HandlerForProfile["rev"] = func(request *blip.Message) {
		defer revsFinishedWg.Done()
		body, err := request.Body()
		require.NoError(t, err)

		var doc RestDocument
		err = base.JSONUnmarshal(body, &doc)
		if err != nil {
			panic(fmt.Sprintf("Unexpected err: %v", err))
		}
		_, isRemoved := doc[db.BodyRemoved]
		require.False(t, isRemoved, fmt.Sprintf("Document %v shouldn't be removed", request.Properties[db.RevMessageID]))

	}

	// Send subChanges to subscribe to changes, which will cause the "changes" profile handler above to be called back
	subChangesRequest := bt.newRequest()
	subChangesRequest.SetProfile("subChanges")
	subChangesRequest.Properties["continuous"] = "true"
	subChangesRequest.Properties["batch"] = "10" // default batch size is 200, lower this to 10 to make sure we get multiple batches
	subChangesRequest.SetCompressed(false)
	sent := bt.sender.Send(subChangesRequest)
	assert.True(t, sent)
	subChangesResponse := subChangesRequest.Response()
	assert.Equal(t, subChangesRequest.SerialNumber(), subChangesResponse.SerialNumber())

	// Simulate sending docs from the client
	receivedChangesWg.Add(100)
	revsFinishedWg.Add(100)
	beforeChangesSent := time.Now().UnixMilli()
	// Sending revs may take a while if using views (GSI=false) due to the CBS views engine taking a while to execute the queries
	// regarding rebuilding the users access grants (due to the constant invalidation of this).
	// This blip tester is running as the user so the users access grants are rebuilt instantly when invalidated instead of the usual lazy-loading.
	for i := 0; i < 100; i++ {
		docID := fmt.Sprintf("foo_%d", i)
		_, _, _, sendErr := bt.SendRev(
			docID,
			"1-abc",
			[]byte(`{"accessUser": "user1",
			"accessChannel":"`+docID+`",
			"channels":["`+docID+`"]}`),
			blip.Properties{},
		)
		require.NoError(t, sendErr)
	}

	timeout := 30 * time.Second
	// Wait until all expected changes are received by change handler
	timeoutErr := WaitWithTimeout(&receivedChangesWg, timeout)
	assert.NoError(t, timeoutErr, "Timed out waiting for all changes.")
	fmt.Println("Revs sent and changes received in", time.Now().UnixMilli()-beforeChangesSent, "ms")

	revTimeoutErr := WaitWithTimeout(&revsFinishedWg, timeout)
	assert.NoError(t, revTimeoutErr, "Timed out waiting for all revs.")

	assert.False(t, nonIntegerSequenceReceived, "Unexpected non-integer sequence seen.")

}

// Test send and retrieval of a doc.
//
//	Validate deleted handling (includes check for https://github.com/couchbase/sync_gateway/issues/3341)
func TestBlipSendAndGetRev(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg)

	rt := NewRestTester(t, nil)
	defer rt.Close()
	const user1 = "user1"
	rt.CreateUser(user1, nil)
	btSpec := BlipTesterSpec{
		connectingUsername: user1,
	}
	bt := NewBlipTesterFromSpecWithRT(rt, &btSpec)
	defer bt.Close()

	// Send non-deleted rev
	sent, _, resp, err := bt.SendRev("sendAndGetRev", "1-abc", []byte(`{"key": "val", "channels": ["user1"]}`), blip.Properties{})
	assert.True(t, sent)
	assert.NoError(t, err)
	assert.Equal(t, "", resp.Properties["Error-Code"])

	// Get non-deleted rev
	response := bt.restTester.SendAdminRequest("GET", "/{{.keyspace}}/sendAndGetRev?rev=1-abc", "")
	RequireStatus(t, response, 200)
	var responseBody RestDocument
	assert.NoError(t, base.JSONUnmarshal(response.Body.Bytes(), &responseBody), "Error unmarshalling GET doc response")
	_, ok := responseBody[db.BodyDeleted]
	assert.False(t, ok)

	// Tombstone the document
	history := []string{"1-abc"}
	sent, _, resp, err = bt.SendRevWithHistory("sendAndGetRev", "2-bcd", history, []byte(`{"key": "val", "channels": ["user1"]}`), blip.Properties{"deleted": "true"})
	assert.True(t, sent)
	assert.NoError(t, err)
	assert.Equal(t, "", resp.Properties["Error-Code"])

	// Get the tombstoned document
	response = bt.restTester.SendAdminRequest("GET", "/{{.keyspace}}/sendAndGetRev?rev=2-bcd", "")
	RequireStatus(t, response, 200)
	responseBody = RestDocument{}
	assert.NoError(t, base.JSONUnmarshal(response.Body.Bytes(), &responseBody), "Error unmarshalling GET doc response")
	deletedValue, deletedOK := responseBody[db.BodyDeleted].(bool)
	assert.True(t, deletedOK)
	assert.True(t, deletedValue)
}

// Sends many revisions concurrently and ensures that SG limits the processing on the server-side with MaxConcurrentRevs
func TestBlipSendConcurrentRevs(t *testing.T) {

	const (
		maxConcurrentRevs    = 10
		concurrentSendRevNum = 50
		// Once all maxConcurrentRevs slots are held, every remaining rev has to wait for one.
		expectedThrottledRevs = concurrentSendRevNum - maxConcurrentRevs
	)
	docIDPrefix := t.Name() + "-"

	var rt *RestTester
	throttledRevs := func() int64 {
		return rt.GetDatabase().DbStats.CBLReplicationPush().WriteThrottledCount.Value()
	}
	rt = NewRestTester(t, &RestTesterConfig{
		LeakyBucketConfig: &base.LeakyBucketConfig{
			// Hold each rev inside its throttle slot until all of the remaining revs have been
			// throttled waiting for a slot. Without this the test relies on the client being able
			// to push more than maxConcurrentRevs revs to the server in the time it takes the
			// server to write one, which isn't true on a slow or busy machine (CBG-3741).
			UpdateCallback: func(docID string) {
				if !strings.HasPrefix(docID, docIDPrefix) {
					return
				}
				deadline := time.Now().Add(time.Second * 20)
				for throttledRevs() < expectedThrottledRevs && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
			},
		},
		maxConcurrentRevs: base.Ptr(maxConcurrentRevs),
	})
	defer rt.Close()
	const user1 = "user1"
	rt.CreateUser(user1, nil)
	btSpec := BlipTesterSpec{
		connectingUsername: user1,
	}
	bt := NewBlipTesterFromSpecWithRT(rt, &btSpec)
	defer bt.Close()

	wg := sync.WaitGroup{}
	for i := range concurrentSendRevNum {
		docID := fmt.Sprintf("%s%d", docIDPrefix, i)
		wg.Go(func() {
			_, _, _, err := bt.SendRev(docID, "1-abc", []byte(`{"key": "val", "channels": ["user1"]}`), blip.Properties{})
			assert.NoError(t, err)
		})
	}

	require.NoError(t, WaitWithTimeout(&wg, time.Second*30))

	throttleCount := rt.GetDatabase().DbStats.CBLReplicationPush().WriteThrottledCount.Value()
	throttleTime := rt.GetDatabase().DbStats.CBLReplicationPush().WriteThrottledTime.Value()
	throttleDuration := time.Duration(throttleTime) * time.Nanosecond

	assert.Equal(t, int64(expectedThrottledRevs), throttleCount, "Expected throttled revs")
	assert.Greater(t, throttleTime, int64(0), "Expected non-zero throttled revs time")

	t.Logf("Throttled revs: %d, Throttled duration: %s", throttleCount, throttleDuration)
}

// TestBlipRevsThrottleUnblockedOnClose tests that revs waiting for a free inFlightRevsThrottle slot
// are released when the connection is closed, instead of staying blocked for as long as the revs
// holding the slots take to be written.
func TestBlipRevsThrottleUnblockedOnClose(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelInfo, base.KeySync, base.KeySyncMsg)

	const (
		user1 = "user1"
		// minimum allowed by StartupConfig validation, and the default
		maxConcurrentRevs = db.DefaultMaxConcurrentRevs
		// revs that can't get a slot, and so can only be unblocked by the connection closing
		numThrottledRevs = 3
	)
	docIDPrefix := SafeDocumentName(t, t.Name()) + "-"

	// Hold every rev that has a throttle slot inside its write until the end of the test, so that a
	// slot is never handed back to the revs that are waiting for one.
	var revsHoldingSlot atomic.Int64
	releaseRevs := make(chan struct{})
	rt := NewRestTester(t, &RestTesterConfig{
		LeakyBucketConfig: &base.LeakyBucketConfig{
			UpdateCallback: func(docID string) {
				if !strings.HasPrefix(docID, docIDPrefix) {
					return
				}
				revsHoldingSlot.Add(1)
				<-releaseRevs
			},
		},
		maxConcurrentRevs: base.Ptr(maxConcurrentRevs),
	})
	defer rt.Close()
	// let the in-flight writes finish before the RestTester is closed
	defer close(releaseRevs)

	pushStats := rt.GetDatabase().DbStats.CBLReplicationPush()
	// revsWaitingForSlot is incremented by processRev immediately before it blocks on the throttle
	revsWaitingForSlot := pushStats.WriteThrottledCount
	// revsFinished counts the revs that have returned from processRev, successfully or not - both
	// stats are set by the same deferred function. A rev released by a terminator check returns
	// ErrClosedBLIPSender, so in practice these all land in DocPushErrorCount, but summing keeps the
	// assertion about the rev no longer waiting, rather than about how it was ended.
	revsFinished := func() int64 {
		return pushStats.DocPushCount.Value() + pushStats.DocPushErrorCount.Value()
	}

	rt.CreateUser(user1, nil)
	bt := NewBlipTesterFromSpecWithRT(rt, &BlipTesterSpec{connectingUsername: user1})
	defer bt.Close()

	// Push more revs than there are slots. Responses are never awaited - the point of the test is
	// what happens to the revs that don't have a slot when the connection goes away.
	for i := range maxConcurrentRevs + numThrottledRevs {
		docID := fmt.Sprintf("%s%d", docIDPrefix, i)
		bt.Send(bt.newRevMessage(docID, "1-abc", []byte(`{"key": "val", "channels": ["user1"]}`), nil))
	}

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, int64(maxConcurrentRevs), revsHoldingSlot.Load(), "revs holding a throttle slot")
		assert.Equal(c, int64(numThrottledRevs), revsWaitingForSlot.Value(), "revs waiting for a throttle slot")
	}, time.Second*20, time.Millisecond*50, "revs never blocked on a full inFlightRevsThrottle")
	require.Equal(t, int64(0), revsFinished(), "no rev should have been able to finish yet")

	// Closing the connection should release the revs that are waiting for a throttle slot.
	bt.sender.Close()

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, int64(numThrottledRevs), revsFinished())
	}, time.Second*20, time.Millisecond*50, "revs waiting for an inFlightRevsThrottle slot were not released when the connection was closed")
	// no throttled rev ever got a slot, so all of the recorded wait comes from the close path
	require.Greater(t, pushStats.WriteThrottledTime.Value(), int64(0), "time spent waiting before the connection closed was not recorded")
}

// Test send and retrieval of a doc with a large numeric value.  Ensure proper large number handling.
//
//	Validate deleted handling (includes check for https://github.com/couchbase/sync_gateway/issues/3341)
func TestBlipSendAndGetLargeNumberRev(t *testing.T) {
	base.LongRunningTest(t)

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg)

	rt := NewRestTester(t, nil)
	defer rt.Close()
	const user1 = "user1"
	rt.CreateUser(user1, nil)
	btSpec := BlipTesterSpec{
		connectingUsername: user1,
	}
	bt := NewBlipTesterFromSpecWithRT(rt, &btSpec)
	defer bt.Close()

	// Send non-deleted rev
	sent, _, resp, err := bt.SendRev("largeNumberRev", "1-abc", []byte(`{"key": "val", "largeNumber":9223372036854775807, "channels": ["user1"]}`), blip.Properties{})
	assert.True(t, sent)
	assert.NoError(t, err)
	assert.Equal(t, "", resp.Properties["Error-Code"])

	// Get non-deleted rev
	response := bt.restTester.SendAdminRequest("GET", "/{{.keyspace}}/largeNumberRev?rev=1-abc", "")
	RequireStatus(t, response, 200) // Check the raw bytes, because unmarshalling the response would be another opportunity for the number to get modified
	responseString := string(response.Body.Bytes())
	if !strings.Contains(responseString, `9223372036854775807`) {
		t.Errorf("Response does not contain the expected number format.  Response: %s", responseString)
	}
}

func AssertChangeEquals(t *testing.T, change []interface{}, expectedChange ExpectedChange) {
	if err := expectedChange.Equals(change); err != nil {
		t.Errorf("Change %+v does not equal expected change: %+v.  Error: %v", change, expectedChange, err)
	}
}

// Make sure it's not possible to have two outstanding subChanges w/ continuous=true.
// Expected behavior is that the first continuous change subscription should get discarded in favor of 2nd.
func TestConcurrentChangesSubscriptions(t *testing.T) {
	// TODO: Write tests to cover scenario
	t.Skip("not tested")
}

// Create a continuous changes subscription that has docs in multiple channels, and make sure
// all docs are received
func TestMultiChannelContinousChangesSubscription(t *testing.T) {
	// TODO: Write tests to cover scenario
	t.Skip("not tested")
}

// Test setting and getting checkpoints
func TestBlipSetCheckpoint(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg)

	rt := NewRestTester(t, nil)
	defer rt.Close()
	const user1 = "user1"
	rt.CreateUser(user1, nil)
	btSpec := BlipTesterSpec{
		connectingUsername: user1,
	}
	bt := NewBlipTesterFromSpecWithRT(rt, &btSpec)
	defer bt.Close()

	// Create new checkpoint
	checkpointBody := []byte(`{"client_seq":"1000"}`)
	sent, _, resp, err := bt.SetCheckpoint("testclient", "", checkpointBody)
	assert.True(t, sent)
	assert.NoError(t, err)
	assert.Equal(t, "", resp.Properties["Error-Code"])

	checkpointRev := resp.Rev()
	assert.Equal(t, "0-1", checkpointRev)

	// Validate checkpoint existence in bucket (local file name "/" needs to be URL encoded as %252F)
	response := rt.SendAdminRequest("GET", "/{{.keyspace}}/_local/checkpoint%252Ftestclient", "")
	RequireStatus(t, response, 200)
	var responseBody map[string]interface{}
	err = base.JSONUnmarshal(response.Body.Bytes(), &responseBody)
	require.NoError(t, err)
	assert.Equal(t, "1000", responseBody["client_seq"])

	// Attempt to update the checkpoint with previous rev
	checkpointBody = []byte(`{"client_seq":"1005"}`)
	sent, _, resp, err = bt.SetCheckpoint("testclient", checkpointRev, checkpointBody)
	assert.True(t, sent)
	assert.NoError(t, err)
	assert.Equal(t, "", resp.Properties["Error-Code"])
	checkpointRev = resp.Rev()
	assert.Equal(t, "0-2", checkpointRev)
}

// Test no-conflicts mode replication (proposeChanges endpoint)
func TestNoConflictsModeReplication(t *testing.T) {
	// TODO: Write tests to cover scenario
	t.Skip("not tested")
}

// Reproduce issue where ReloadUser was not being called, and so it was
// using a stale channel access grant for the user.
// Reproduces https://github.com/couchbase/sync_gateway/issues/2717
func TestReloadUser(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg)

	syncFn := `
		function(doc) {
			if (doc._id == "access1") {
				// if its an access grant doc, grant access
				access(doc.accessUser, doc.accessChannel);
			} else {
                // otherwise if its a normal access doc, require access then add to channels
				requireAccess("PBS");
				channel(doc.channels);
			}
		}
    `

	// Setup
	rtConfig := RestTesterConfig{
		SyncFn: syncFn,
	}
	rt := NewRestTester(t, &rtConfig)
	defer rt.Close()
	const username = "user1"
	rt.CreateUser(username, nil)
	ctx := rt.Context()
	bt := NewBlipTesterFromSpecWithRT(rt, &BlipTesterSpec{
		connectingUsername: username,
	})
	defer bt.Close()

	// Set up a ChangeWaiter for this test, to block until the user change notification happens
	dbc := rt.GetDatabase()
	user1, err := dbc.Authenticator(ctx).GetUser(username)
	require.NoError(t, err)

	userDb, err := db.GetDatabase(dbc, user1)
	require.NoError(t, err)

	userWaiter := userDb.NewUserWaiter()

	// Put document that triggers access grant for user to channel PBS
	response := rt.SendAdminRequest("PUT", "/{{.keyspace}}/access1", `{"accessUser":"user1", "accessChannel":["PBS"]}`)
	RequireStatus(t, response, 201)

	// Wait for notification
	db.WaitForUserWaiterChange(t, userWaiter)

	// Add a doc in the PBS channel
	_, _, addRevResponse, err := bt.SendRev(
		"foo",
		"1-abc",
		[]byte(`{"key": "val", "channels": ["PBS"]}`),
		blip.Properties{},
	)
	assert.NoError(t, err)

	// Make assertions on response to make sure the change was accepted
	addRevResponseBody, err := addRevResponse.Body()
	assert.NoError(t, err, "Unexpected error")
	errorCode, hasErrorCode := addRevResponse.Properties["Error-Code"]
	assert.False(t, hasErrorCode)
	if hasErrorCode {
		t.Fatalf("Unexpected error sending revision.  Error code: %v.  Response body: %s", errorCode, addRevResponseBody)
	}

}

// Grant a user access to a channel via the Sync Function and a doc change, and make sure
// it shows up in the user's changes feed
func TestAccessGrantViaSyncFunction(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg)

	// Setup
	rtConfig := RestTesterConfig{
		SyncFn: `function(doc) {channel(doc.channels); access(doc.accessUser, doc.accessChannel);}`,
	}
	rt := NewRestTester(t, &rtConfig)
	defer rt.Close()
	const username = "user1"
	rt.CreateUser(username, nil)
	bt := NewBlipTesterFromSpecWithRT(rt, &BlipTesterSpec{
		connectingUsername: username,
	})
	defer bt.Close()

	// Add a doc in the PBS channel
	_, _, _, err := bt.SendRev(
		"foo",
		"1-abc",
		[]byte(`{"key": "val", "channels": ["PBS"]}`),
		blip.Properties{},
	)

	require.NoError(t, err)

	// Put document that triggers access grant for user to channel PBS
	response := rt.SendAdminRequest("PUT", "/{{.keyspace}}/access1", `{"accessUser":"user1", "accessChannel":["PBS"]}`)
	RequireStatus(t, response, 201)

	// Add another doc in the PBS channel
	_, _, _, err = bt.SendRev(
		"foo2",
		"1-abc",
		[]byte(`{"key": "val", "channels": ["PBS"]}`),
		blip.Properties{},
	)
	require.NoError(t, err)

	// Make sure we can see it by getting changes
	changes := bt.WaitForNumChanges(2)
	log.Printf("changes: %+v", changes)
	assert.Len(t, changes, 2)

}

// Grant a user access to a channel via the REST Admin API, and make sure
// it shows up in the user's changes feed
func TestAccessGrantViaAdminApi(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg)

	bt := NewBlipTesterFromSpec(t, BlipTesterSpec{
		connectingUsername: "user1",
		syncFn:             channels.DocChannelsSyncFunction,
	})
	defer bt.Close()
	dataStore := bt.restTester.GetSingleDataStore()

	// Add a doc in the PBS channel
	_, _, _, _ = bt.SendRev(
		"foo",
		"1-abc",
		[]byte(`{"key": "val", "channels": ["PBS"]}`),
		blip.Properties{},
	)

	// Update the user doc to grant access to PBS
	response := bt.restTester.SendAdminRequest("PUT", "/db/_user/user1", GetUserPayload(t, "user1", "", "", dataStore, []string{"user1", "PBS"}, nil))
	RequireStatus(t, response, 200)

	// Add another doc in the PBS channel
	_, _, _, _ = bt.SendRev(
		"foo2",
		"1-abc",
		[]byte(`{"key": "val", "channels": ["PBS"]}`),
		blip.Properties{},
	)

	// Make sure we can see both docs in the changes
	changes := bt.WaitForNumChanges(2)
	assert.Len(t, changes, 2)

}

func TestCheckpoint(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg)

	bt := NewBlipTesterFromSpec(t, BlipTesterSpec{
		connectingUsername: "user1",
	})
	defer bt.Close()

	client := "testClient"

	// Get the checkpoint -- expect to be missing at this point
	request := bt.newRequest()
	request.SetCompressed(true)
	request.SetProfile("getCheckpoint")
	request.Properties["client"] = client
	sent := bt.sender.Send(request)
	if !sent {
		panic(fmt.Sprintf("Failed to get checkpoint for client: %v", client))
	}
	checkpointResponse := request.Response()

	// Expect to get no checkpoint
	errorcode, ok := checkpointResponse.Properties["Error-Code"]
	assert.True(t, ok)
	assert.Equal(t, "404", errorcode)

	// Set a checkpoint
	requestSetCheckpoint := bt.newRequest()
	requestSetCheckpoint.SetCompressed(true)
	requestSetCheckpoint.SetProfile("setCheckpoint")
	requestSetCheckpoint.Properties["client"] = client
	checkpointBody := db.Body{"Key": "Value"}
	assert.NoError(t, requestSetCheckpoint.SetJSONBody(checkpointBody))
	// requestSetCheckpoint.Properties["rev"] = "rev1"
	sent = bt.sender.Send(requestSetCheckpoint)
	if !sent {
		panic(fmt.Sprintf("Failed to set checkpoint for client: %v", client))
	}
	checkpointResponse = requestSetCheckpoint.Response()
	body, err := checkpointResponse.Body()
	assert.NoError(t, err, "Unexpected error")
	log.Printf("responseSetCheckpoint body: %s", body)

	// Get the checkpoint and make sure it has the expected value
	requestGetCheckpoint2 := bt.newRequest()
	requestGetCheckpoint2.SetCompressed(true)
	requestGetCheckpoint2.SetProfile("getCheckpoint")
	requestGetCheckpoint2.Properties["client"] = client
	sent = bt.sender.Send(requestGetCheckpoint2)
	if !sent {
		panic(fmt.Sprintf("Failed to get checkpoint for client: %v", client))
	}
	checkpointResponse = requestGetCheckpoint2.Response()
	body, err = checkpointResponse.Body()
	assert.NoError(t, err, "Unexpected error")
	log.Printf("body: %s", body)
	assert.True(t, strings.Contains(string(body), "Key"))
	assert.True(t, strings.Contains(string(body), "Value"))

}

// Put a revision that is rejected by the sync function and assert that Sync Gateway
// returns an error code
func TestPutInvalidRevSyncFnReject(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg)

	syncFn := `
		function(doc) {
			requireAccess("PBS");
			channel(doc.channels);
		}
    `

	// Setup
	rtConfig := RestTesterConfig{SyncFn: syncFn}
	rt := NewRestTester(t, &rtConfig)
	defer rt.Close()
	const user1 = "user1"
	rt.CreateUser(user1, nil)
	bt := NewBlipTesterFromSpecWithRT(rt, &BlipTesterSpec{
		connectingUsername: user1,
	})
	defer bt.Close()

	// Add a doc that will be rejected by sync function, since user
	// does not have access to the CNN channel
	revRequest := bt.newRequest()
	revRequest.SetCompressed(false)
	revRequest.SetProfile("rev")
	revRequest.Properties["id"] = "foo"
	revRequest.Properties["rev"] = "1-aaa"
	revRequest.Properties["deleted"] = "false"
	revRequest.SetBody([]byte(`{"key": "val", "channels": ["CNN"]}`))
	sent := bt.sender.Send(revRequest)
	assert.True(t, sent)

	revResponse := revRequest.Response()

	// Since doc is rejected by sync function, expect a 403 error
	errorCode, hasErrorCode := revResponse.Properties["Error-Code"]
	assert.True(t, hasErrorCode)
	require.Equal(t, "403", errorCode)

	// Make sure that a one-off GetChanges() returns no documents
	changes := bt.GetChanges()
	assert.Len(t, changes, 0)

}

func TestPutInvalidRevMalformedBody(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg)

	const username = "user1"
	bt := NewBlipTesterFromSpec(t, BlipTesterSpec{
		connectingUsername: username,
	})
	defer bt.Close()

	// Add a doc that will be rejected by sync function, since user
	// does not have access to the CNN channel
	revRequest := blip.NewRequest()
	revRequest.SetCompressed(false)
	revRequest.SetProfile("rev")
	revRequest.Properties["deleted"] = "false"
	revRequest.SetBody([]byte(`{"key": "val", "channels": [" MALFORMED JSON DOC`))

	sent := bt.sender.Send(revRequest)
	assert.True(t, sent)

	revResponse := revRequest.Response()

	// Since doc is rejected by sync function, expect a 403 error
	errorCode, hasErrorCode := revResponse.Properties["Error-Code"]
	assert.True(t, hasErrorCode)
	require.Equal(t, "400", errorCode)

	// Make sure that a one-off GetChanges() returns no documents
	changes := bt.GetChanges()
	assert.Len(t, changes, 0)

}

func TestPutRevNoConflictsMode(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg)

	const username = "user1"
	bt := NewBlipTesterFromSpec(t, BlipTesterSpec{
		connectingUsername: username,
	})
	defer bt.Close()

	sent, _, resp, err := bt.SendRev("foo", "1-abc", []byte(`{"key": "val"}`), blip.Properties{})
	assert.True(t, sent)
	require.NoError(t, err)                            // no error
	assert.Equal(t, "", resp.Properties["Error-Code"]) // no error

	sent, _, resp, err = bt.SendRev("foo", "1-def", []byte(`{"key": "val"}`), blip.Properties{"noconflicts": "true"})
	assert.True(t, sent)
	assert.NotEqual(t, nil, err)                          // conflict error
	assert.Equal(t, "409", resp.Properties["Error-Code"]) // conflict

	sent, _, resp, err = bt.SendRev("foo", "1-ghi", []byte(`{"key": "val"}`), blip.Properties{"noconflicts": "false"})
	assert.True(t, sent)
	assert.NotEqual(t, nil, err)                          // conflict error
	assert.Equal(t, "409", resp.Properties["Error-Code"]) // conflict

}

func TestPutRevConflictsMode(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg)

	bt := NewBlipTesterFromSpec(t, BlipTesterSpec{
		connectingUsername: "user1",
	})
	defer bt.Close()

	bt.restTester.GetDatabase().EnableAllowConflicts(bt.TB())

	sent, _, resp, err := bt.SendRev("foo", "1-abc", []byte(`{"key": "val"}`), blip.Properties{})
	assert.True(t, sent)
	require.NoError(t, err)                            // no error
	assert.Equal(t, "", resp.Properties["Error-Code"]) // no error

	sent, _, resp, err = bt.SendRev("foo", "1-def", []byte(`{"key": "val"}`), blip.Properties{"noconflicts": "false"})
	assert.True(t, sent)
	assert.NoError(t, err)                             // no error
	assert.Equal(t, "", resp.Properties["Error-Code"]) // no error

	sent, _, resp, err = bt.SendRev("foo", "1-ghi", []byte(`{"key": "val"}`), blip.Properties{"noconflicts": "true"})
	assert.True(t, sent)
	assert.NotEqual(t, nil, err)                          // conflict error
	assert.Equal(t, "409", resp.Properties["Error-Code"]) // conflict

}

// TestPutRevV4:
//   - Create blip tester to run with V4 protocol
//   - Use send rev with CV defined in rev field and history field with PV/MV defined
//   - Retrieve the doc from bucket and assert that the HLV is set to what has been sent over the blip tester
func TestPutRevV4(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg)

	// Create blip tester with v4 protocol
	bt := NewBlipTesterFromSpec(t, BlipTesterSpec{
		allowConflicts:     false,
		connectingUsername: "user1",
		blipProtocols:      []string{db.CBMobileReplicationV4.SubprotocolString()},
	})
	defer bt.Close()
	collection, ctx := bt.restTester.GetSingleTestDatabaseCollection()

	docID := t.Name()

	// 1. Send rev with history
	history := "1@b, 2@a"
	sent, _, resp, err := bt.SendRev(docID, "3@c", []byte(`{"key": "val"}`), blip.Properties{"history": history})
	assert.True(t, sent)
	require.NoError(t, err)
	assert.Equal(t, "", resp.Properties["Error-Code"])

	// Validate against the bucket doc's HLV
	doc, _, err := collection.GetDocWithXattrs(ctx, docID, db.DocUnmarshalNoHistory)
	require.NoError(t, err)
	require.Equal(t, db.HybridLogicalVector{
		CurrentVersionCAS: doc.Cas,
		SourceID:          "c",
		Version:           3,
		PreviousVersions:  db.HLVVersions{"a": 2, "b": 1},
	}, *doc.HLV)

	// 2. Update the document with a non-conflicting revision, where only cv is updated
	sent, _, resp, err = bt.SendRev(docID, "4@c", []byte(`{"key": "val"}`), blip.Properties{"history": history})
	assert.True(t, sent)
	require.NoError(t, err)
	assert.Equal(t, "", resp.Properties["Error-Code"])

	// Validate against the bucket doc's HLV
	doc, _, err = collection.GetDocWithXattrs(ctx, docID, db.DocUnmarshalNoHistory)
	require.NoError(t, err)
	require.Equal(t, db.HybridLogicalVector{
		CurrentVersionCAS: doc.Cas,
		SourceID:          "c",
		Version:           4,
		PreviousVersions:  db.HLVVersions{"a": 2, "b": 1},
	}, *doc.HLV)

	// 3. Update the document again with a non-conflicting revision from a different source (previous cv moved to pv)
	updatedHistory := "1@b, 2@a, 4@c"
	sent, _, resp, err = bt.SendRev(docID, "1@d", []byte(`{"key": "val"}`), blip.Properties{"history": updatedHistory})
	assert.True(t, sent)
	require.NoError(t, err)
	assert.Equal(t, "", resp.Properties["Error-Code"])

	// Validate against the bucket doc's HLV
	doc, _, err = collection.GetDocWithXattrs(ctx, docID, db.DocUnmarshalNoHistory)
	require.NoError(t, err)
	require.Equal(t, db.HybridLogicalVector{
		CurrentVersionCAS: doc.Cas,
		SourceID:          "d",
		Version:           1,
		PreviousVersions:  db.HLVVersions{"c": 4, "a": 2, "b": 1},
	}, *doc.HLV)

	// 4. Update the document again with a non-conflicting revision from a different source, and additional sources in history (previous cv moved to pv, and pv expanded)
	updatedHistory = "1@b, 2@a, 4@c, 1@d"
	sent, _, resp, err = bt.SendRev(docID, "1@e", []byte(`{"key": "val"}`), blip.Properties{"history": updatedHistory})
	assert.True(t, sent)
	require.NoError(t, err)
	assert.Equal(t, "", resp.Properties["Error-Code"])

	// Validate against the bucket doc's HLV
	doc, _, err = collection.GetDocWithXattrs(ctx, docID, db.DocUnmarshalNoHistory)
	require.NoError(t, err)
	require.Equal(t, db.HybridLogicalVector{
		CurrentVersionCAS: doc.Cas,
		SourceID:          "e",
		Version:           1,
		PreviousVersions:  db.HLVVersions{"d": 1, "c": 4, "a": 2, "b": 1},
	}, *doc.HLV)

	// 5. Attempt to update the document again with a conflicting revision from a different source (previous cv not in pv), expect conflict
	sent, _, resp, err = bt.SendRev(docID, db.EncodeTestVersion("1@pqr"), []byte(`{"key": "val"}`), blip.Properties{"history": db.EncodeTestHistory(updatedHistory)})
	assert.True(t, sent)
	require.Error(t, err)
	assert.Equal(t, "409", resp.Properties["Error-Code"])

	// 6. Test sending rev with merge versions included in history (note new key)
	newDocID := t.Name() + "_2"
	mvHistory := "3@d, 3@e; 1@b, 2@a"
	sent, _, resp, err = bt.SendRev(newDocID, "3@c", []byte(`{"key": "val"}`), blip.Properties{"history": mvHistory})
	assert.True(t, sent)
	require.NoError(t, err)
	assert.Equal(t, "", resp.Properties["Error-Code"])

	// assert on bucket doc
	doc, _, err = collection.GetDocWithXattrs(ctx, newDocID, db.DocUnmarshalNoHistory)
	require.NoError(t, err)

	require.Equal(t, db.HybridLogicalVector{
		CurrentVersionCAS: doc.Cas,
		SourceID:          "c",
		Version:           3,
		MergeVersions:     db.HLVVersions{"d": 3, "e": 3},
		PreviousVersions:  db.HLVVersions{"a": 2, "b": 1},
	}, *doc.HLV)
}

// Repro attempt for SG #3281
//
// - Set up a user w/ access to channel A
// - Write two revision of a document (both in channel A)
// - Write two more revisions of the document, no longer in channel A
// - Have the user issue a rev request for rev 3.
//
// Expected:
// - Users gets a removed:true response
//
// Actual:
// - Same as Expected (this test is unable to repro SG #3281, but is being left in as a regression test)
func TestGetRemovedDoc(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelDebug, base.KeyAll)

	rt := NewRestTester(t, &RestTesterConfig{SyncFn: channels.DocChannelsSyncFunction})
	defer rt.Close()
	const (
		user1 = "user1"
		user2 = "user2"
	)
	rt.CreateUser(user1, []string{user1})
	rt.CreateUser(user2, []string{user1})
	btSpec := BlipTesterSpec{
		connectingUsername: user1,
		blipProtocols:      []string{db.CBMobileReplicationV2.SubprotocolString()},
	}
	bt := NewBlipTesterFromSpecWithRT(rt, &btSpec)
	defer bt.Close()

	// Workaround data race (https://gist.github.com/tleyden/0ace70b8a38b76a7beee95529610b6cf) that happens because
	// there are multiple goroutines accessing the bt.blipContext.HandlerForProfile map.
	// The workaround uses a separate blipTester, and therefore a separate context.  It uses a different
	// user to avoid an error when the NewBlipTesterFromSpec tries to create the user (eg, user1 already exists error)
	btSpec2 := BlipTesterSpec{
		connectingUsername: user1,
		blipProtocols:      []string{db.CBMobileReplicationV2.SubprotocolString()},
	}
	bt2 := NewBlipTesterFromSpecWithRT(rt, &btSpec2)
	defer bt2.Close()

	// Add rev-1 in channel user1
	sent, _, resp, err := bt.SendRev("foo", "1-abc", []byte(`{"key": "val", "channels": ["user1"]}`), blip.Properties{})
	assert.True(t, sent)
	require.NoError(t, err)                        // no error
	assert.Empty(t, resp.Properties["Error-Code"]) // no error

	// Add rev-2 in channel user1
	history := []string{"1-abc"}
	sent, _, resp, err = bt.SendRevWithHistory("foo", "2-bcd", history, []byte(`{"key": "val", "channels": ["user1"]}`), blip.Properties{"noconflicts": "true"})
	assert.True(t, sent)
	require.NoError(t, err)                        // no error
	assert.Empty(t, resp.Properties["Error-Code"]) // no error

	// wait for rev 2 to arrive to cache cache
	rt.WaitForPendingChanges()

	// Try to get rev 2 via BLIP API and assert that _removed == false
	resultDoc, err := bt.GetDocAtRev("foo", "2-bcd")
	require.NoError(t, err, "Unexpected Error")
	assert.False(t, resultDoc.IsRemoved())

	// Add rev-3, remove from channel user1 and put into channel another_channel
	history = []string{"2-bcd", "1-abc"}
	sent, _, resp, err = bt.SendRevWithHistory("foo", "3-cde", history, []byte(`{"key": "val", "channels": ["another_channel"]}`), blip.Properties{"noconflicts": "true"})
	assert.True(t, sent)
	assert.NoError(t, err)                         // no error
	assert.Empty(t, resp.Properties["Error-Code"]) // no error

	// Add rev-4, keeping it in channel another_channel
	history = []string{"3-cde", "2-bcd", "1-abc"}
	sent, _, resp, err = bt.SendRevWithHistory("foo", "4-def", history, []byte("{}"), blip.Properties{"noconflicts": "true", "deleted": "true"})
	assert.True(t, sent)
	assert.NoError(t, err)                         // no error
	assert.Empty(t, resp.Properties["Error-Code"]) // no error

	rt.WaitForPendingChanges()

	// Flush rev cache in case this prevents the bug from showing up (didn't make a difference)
	rt.GetDatabase().FlushRevisionCacheForTest()

	// Delete any temp revisions in case this prevents the bug from showing up (didn't make a difference)
	tempRevisionDocID := base.RevPrefix + "foo:5:3-cde"
	err = rt.GetSingleDataStore().Delete(tempRevisionDocID)
	assert.NoError(t, err, "Unexpected Error")

	// Try to get rev 3 via BLIP API and assert that there's a norev - modern clients will receive a replacement rev instead
	_, err = bt2.GetDocAtRev("foo", "3-cde")
	require.ErrorContains(t, err, "404 missing", "Expected norev 404 error")

	// Try to get rev 3 via REST API, and assert that it's now missing
	headers := map[string]string{}
	headers["Authorization"] = GetBasicAuthHeader(t, btSpec.connectingUsername, RestTesterDefaultUserPassword)
	response := rt.SendRequestWithHeaders("GET", "/{{.keyspace}}/foo?rev=3-cde", "", headers)
	RequireStatus(t, response, http.StatusNotFound)
}

// Reproduce issue SG #3738
//
// - Add 5 docs to channel ABC
// - Purge one doc via _purge REST API
// - Flush rev cache
// - Send subChanges request
// - Reply to all changes saying all docs are wanted
// - Wait to receive rev messages for all 5 docs
//   - Expected: receive all 5 docs (4 revs and 1 norev)
//   - Actual: only receive 4 docs (4 revs)
func TestMissingNoRev(t *testing.T) {
	rt := NewRestTester(t, &RestTesterConfig{GuestEnabled: true})
	defer rt.Close()

	bt := NewBlipTesterFromSpecWithRT(rt, nil)
	defer bt.Close()

	// Create 5 docs
	for i := 0; i < 5; i++ {
		docID := fmt.Sprintf("doc-%d", i)
		docRev := fmt.Sprintf("1-abc%d", i)
		sent, _, resp, err := bt.SendRev(docID, docRev, []byte(`{"key": "val", "channels": ["ABC"]}`), blip.Properties{})
		assert.True(t, sent)
		require.NoError(t, err, "resp is %s", resp)
	}

	// Pull docs, expect to pull 5 docs since none of them has purged yet.
	bt.WaitForNumDocsViaChanges(5)

	// Purge one doc
	doc0Id := fmt.Sprintf("doc-%d", 0)
	collection, ctx := rt.GetSingleTestDatabaseCollectionWithUser()
	err := collection.Purge(ctx, doc0Id, true)
	assert.NoError(t, err, "failed")

	// Flush rev cache
	rt.GetDatabase().FlushRevisionCacheForTest()

	// Pull docs, expect to pull 4 since one was purged.  (also expect to NOT get stuck)
	bt.WaitForNumDocsViaChanges(4)

}

// TestSendReplacementRevision ensures that an alternative revision is sent instead of a norev when a client opts for replacement revs.
// Create doc with rev 1-..., make the client request changes, and then update the document underneath the client's changes request to force a norev, with 2-... being sent as an optional replacement
func TestSendReplacementRevision(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelTrace, base.KeyHTTP, base.KeyHTTPResp, base.KeyCRUD, base.KeySync, base.KeySyncMsg)

	userChannels := []string{"ABC", "DEF"}
	rev1Channel := "ABC"

	tests := []struct {
		name                      string
		expectReplacementRev      bool
		clientSendReplacementRevs bool
		replacementRevChannel     string
		replicationChannels       string // empty string means no filter (user's accessible channels)
	}{
		{
			name:                      "no replacements",
			expectReplacementRev:      false,
			clientSendReplacementRevs: false,
			replacementRevChannel:     "ABC",
			replicationChannels:       "ABC,XYZ",
		},
		{
			name:                      "opt-in",
			expectReplacementRev:      true,
			clientSendReplacementRevs: true,
			replacementRevChannel:     "ABC",
			replicationChannels:       "ABC,XYZ",
		},
		{
			name:                      "opt-in no channel filter",
			expectReplacementRev:      true,
			clientSendReplacementRevs: true,
			replacementRevChannel:     "ABC",
			replicationChannels:       "", // no filter - uses user's accessible channels
		},
		{
			name:                      "opt-in filtered channel",
			expectReplacementRev:      false,
			clientSendReplacementRevs: true,
			replacementRevChannel:     "DEF", // accessible but filtered out
			replicationChannels:       "ABC,XYZ",
		},
		{
			name:                      "opt-in inaccessible channel",
			expectReplacementRev:      false,
			clientSendReplacementRevs: true,
			replacementRevChannel:     "XYZ", // inaccessible
			replicationChannels:       "ABC,XYZ",
		},
	}

	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {
		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				rt := NewRestTester(t,
					&RestTesterConfig{
						SyncFn: channels.DocChannelsSyncFunction,
					})
				defer rt.Close()

				const alice = "alice"
				rt.CreateUser(alice, userChannels)

				docID := test.name
				version1 := rt.PutDoc(docID, fmt.Sprintf(`{"foo":"bar","channels":["%s"]}`, rev1Channel))
				updatedVersion := make(chan DocVersion)
				collection, ctx := rt.GetSingleTestDatabaseCollection()

				// underneath the client's response to changes - we'll update the document so the requested rev is not available by the time SG receives the changes response.
				changesEntryCallbackFn := func(changeEntryDocID, changeEntryRevID string) {
					if changeEntryDocID == docID && changeEntryRevID == version1.RevTreeID || changeEntryRevID == version1.CV.String() {
						base.RequireChanSend(t, updatedVersion, rt.UpdateDoc(docID, version1, fmt.Sprintf(`{"foo":"buzz","channels":["%s"]}`, test.replacementRevChannel)))

						// also purge revision backup and flush cache to ensure request for rev 1-... cannot be fulfilled
						err := collection.PurgeOldRevisionJSON(ctx, docID, version1.RevTreeID)
						require.NoError(t, err)
						rt.GetDatabase().FlushRevisionCacheForTest()
					}
				}

				opts := &BlipTesterClientOpts{
					Username:             alice,
					sendReplacementRevs:  test.clientSendReplacementRevs,
					changesEntryCallback: changesEntryCallbackFn,
				}
				btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, opts)
				defer btc.Close()

				// one shot or else we'll carry on to send rev 2-... normally, and we can't assert correctly on the final state of the client
				rt.WaitForPendingChanges()
				btcRunner.StartPullSince(btc.id, BlipTesterPullOptions{Channels: test.replicationChannels, Continuous: false})

				// block until we've written the update and got the new version to use in assertions
				version2 := base.RequireChanRecv(t, updatedVersion)

				if test.expectReplacementRev {
					// version 2 was sent instead
					_ = btcRunner.SingleCollection(btc.id).WaitForVersion(docID, version2)

					// rev message with a replacedRev property referring to the originally requested rev
					msg2, ok := btcRunner.SingleCollection(btc.id).GetPullRevMessage(docID, version2)
					require.True(t, ok)
					assert.Equal(t, db.MessageRev, msg2.Profile())
					if btc.UseHLV() {
						assert.Equal(t, version2.CV.String(), msg2.Properties[db.RevMessageRev])
						assert.Equal(t, version1.CV.String(), msg2.Properties[db.RevMessageReplacedRev])
					} else {
						assert.Equal(t, version2.RevTreeID, msg2.Properties[db.RevMessageRev])
						assert.Equal(t, version1.RevTreeID, msg2.Properties[db.RevMessageReplacedRev])
					}

					// the blip test framework records a message entry for the originally requested rev as well, but it should point to the message sent for rev 2
					// this is an artifact of the test framework to make assertions for tests not explicitly testing replacement revs easier
					msg1, ok := btcRunner.SingleCollection(btc.id).GetPullRevMessage(docID, version1)
					require.True(t, ok)
					assert.Equal(t, msg1, msg2)

					base.RequireWaitForStat(t, rt.GetDatabase().DbStats.CBLReplicationPull().ReplacementRevSendCount.Value, 1)
					base.RequireWaitForStat(t, rt.GetDatabase().DbStats.CBLReplicationPull().NoRevSendCount.Value, 0)
				} else {
					// requested revision (or any alternative) did not get replicated
					data := btcRunner.SingleCollection(btc.id).WaitForVersion(docID, version1)
					assert.Nil(t, data)

					// no message for rev 2
					_, ok := btcRunner.SingleCollection(btc.id).GetPullRevMessage(docID, version2)
					require.False(t, ok)

					// norev message for the requested rev
					msg, ok := btcRunner.SingleCollection(btc.id).GetPullRevMessage(docID, version1)
					require.True(t, ok)
					assert.Equal(t, db.MessageNoRev, msg.Profile())

					base.RequireWaitForStat(t, rt.GetDatabase().DbStats.CBLReplicationPull().NoRevSendCount.Value, 1)
					base.RequireWaitForStat(t, rt.GetDatabase().DbStats.CBLReplicationPull().ReplacementRevSendCount.Value, 0)
				}
			})
		}
	})
}

// TestBlipPullRevMessageHistory tests that a simple pull replication contains history in the rev message.
func TestBlipPullRevMessageHistory(t *testing.T) {

	sgUseDeltas := base.IsEnterpriseEdition()
	rtConfig := RestTesterConfig{
		DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{
			DeltaSync: &DeltaSyncConfig{
				Enabled: &sgUseDeltas,
			},
		}},
		GuestEnabled: true,
	}
	btcRunner := NewBlipTesterClientRunner(t)

	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, &rtConfig)
		defer rt.Close()

		client := btcRunner.NewBlipTesterClientOptsWithRT(rt, nil)
		defer client.Close()
		client.ClientDeltas = true

		btcRunner.StartPull(client.id)

		const docID = "doc1"
		// create doc1 rev 1-0335a345b6ffed05707ccc4cbc1b67f4
		version1 := rt.PutDoc(docID, `{"hello": "world!"}`)

		data := btcRunner.WaitForVersion(client.id, docID, version1)
		assert.Equal(t, `{"hello":"world!"}`, string(data))

		// create doc1 rev 2-959f0e9ad32d84ff652fb91d8d0caa7e
		version2 := rt.UpdateDoc(docID, version1, `{"hello": "alice"}`)

		data = btcRunner.WaitForVersion(client.id, docID, version2)
		assert.Equal(t, `{"hello":"alice"}`, string(data))

		msg, ok := btcRunner.GetPullRevMessage(client.id, docID, version2)
		require.True(t, ok)
		client.AssertOnBlipHistory(t, msg, version1)
	})
}

// TestPullReplicationUpdateOnOtherHLVAwarePeer:
//   - Main purpose is to test if history is correctly populated on HLV aware replication
//   - Making use of HLV agent to mock a doc from a HLV aware peer coming over replicator
//   - Update this same doc through sync gateway then assert that the history is populated with the old current version
func TestPullReplicationUpdateOnOtherHLVAwarePeer(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelDebug, base.KeyAll)
	rtConfig := RestTesterConfig{
		GuestEnabled: true,
	}
	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.SkipSubtest[RevtreeSubtestName] = true // V4 replication only test

	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, &rtConfig)
		defer rt.Close()
		collection, ctx := rt.GetSingleTestDatabaseCollectionWithUser()

		client := btcRunner.NewBlipTesterClientOptsWithRT(rt, nil)
		defer client.Close()

		btcRunner.StartPull(client.id)

		const docID = "doc1"
		otherSource := "otherSource"
		hlvHelper := db.NewHLVAgent(t, rt.GetSingleDataStore(), otherSource, "_vv")
		existingHLVKey := "doc1"
		cas := hlvHelper.InsertWithHLV(ctx, existingHLVKey, nil)

		// force import of this write
		_, _ = rt.GetDoc(docID)
		bucketDoc, _, err := collection.GetDocWithXattrs(ctx, docID, db.DocUnmarshalAll)
		require.NoError(t, err)

		// create doc version of the above doc write
		version1 := DocVersion{
			RevTreeID: bucketDoc.GetRevTreeID(),
			CV: db.Version{
				SourceID: hlvHelper.Source,
				Value:    cas,
			},
		}

		_ = btcRunner.WaitForVersion(client.id, docID, version1)

		// update the above doc
		version2 := rt.UpdateDoc(docID, version1, `{"hello": "world!"}`)

		data := btcRunner.WaitForVersion(client.id, docID, version2)
		assert.Equal(t, `{"hello":"world!"}`, string(data))

		msg, ok := btcRunner.GetPullRevMessage(client.id, docID, version2)
		require.True(t, ok)

		client.AssertOnBlipHistory(t, msg, version1)
	})
}

func TestBlipClientSendDelete(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelDebug, base.KeyAll)
	rtConfig := RestTesterConfig{
		GuestEnabled: true,
	}
	btcRunner := NewBlipTesterClientRunner(t)

	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, &rtConfig)
		defer rt.Close()

		client := btcRunner.NewBlipTesterClientOptsWithRT(rt, nil)
		defer client.Close()

		btcRunner.StartPush(client.id)

		// add doc and wait for arrival at rest tester
		const docID = "doc1"
		docVersion := btcRunner.AddRev(client.id, docID, EmptyDocVersion(), []byte(`{"key": "val"}`))
		rt.WaitForVersion(docID, docVersion)

		// delete doc and wait for deletion at rest tester
		deleteVersion := btcRunner.DeleteDoc(client.id, docID, &docVersion)
		rt.WaitForTombstone(docID, deleteVersion)
	})
}

// Reproduces CBG-617 (a client using activeOnly for the initial replication, and then still expecting to get subsequent tombstones afterwards)
func TestActiveOnlyContinuous(t *testing.T) {

	rtConfig := &RestTesterConfig{GuestEnabled: true}

	btcRunner := NewBlipTesterClientRunner(t)
	const docID = "doc1"

	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, rtConfig)
		defer rt.Close()

		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, nil)
		defer btc.Close()

		version := rt.PutDoc(docID, `{"test": true}`)

		// start an initial pull
		btcRunner.StartPullSince(btc.id, BlipTesterPullOptions{Continuous: true, Since: "0", ActiveOnly: true})
		rev := btcRunner.WaitForVersion(btc.id, docID, version)
		assert.Equal(t, `{"test":true}`, string(rev))

		// delete the doc and make sure the client still gets the tombstone replicated
		deletedVersion := rt.DeleteDoc(docID, version)

		rev = btcRunner.WaitForVersion(btc.id, docID, deletedVersion)
		assert.Equal(t, `{}`, string(rev))
	})
}

// Test that exercises Sync Gateway's norev handler
func TestBlipNorev(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelDebug, base.KeyAll)

	rtConfig := &RestTesterConfig{GuestEnabled: true}
	btcRunner := NewBlipTesterClientRunner(t)

	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, rtConfig)
		defer rt.Close()

		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, nil)
		defer btc.Close()

		norevMsg := db.NewNoRevMessage()
		norevMsg.SetId("docid")
		norevMsg.SetRev("1-a")
		require.NoError(t, norevMsg.SetSequence(db.SequenceID{Seq: 50}))
		norevMsg.SetError("404")
		norevMsg.SetReason("couldn't send xyz")
		btc.addCollectionProperty(norevMsg.Message)

		// Couchbase Lite always sends noreply=true for norev messages
		// but set to false so we can block waiting for a reply
		norevMsg.SetNoReply(false)

		// Request that the handler used to process the message is sent back in the response
		norevMsg.Properties[db.SGShowHandler] = "true"

		btc.pushReplication.sendMsg(norevMsg.Message)

		// Check that the response we got back was processed by the norev handler
		resp := norevMsg.Response()
		assert.NotNil(t, resp)
		assert.Equal(t, "handleNoRev", resp.Properties[db.SGHandler])
	})
}

// TestNoRevSetSeq makes sure the correct string is used with the corresponding function
func TestNoRevSetSeq(t *testing.T) {
	norevMsg := db.NewNoRevMessage()
	assert.Equal(t, "", norevMsg.Properties[db.NorevMessageSeq])
	assert.Equal(t, "", norevMsg.Properties[db.NorevMessageSequence])

	require.NoError(t, norevMsg.SetSequence(db.SequenceID{Seq: 50}))
	assert.Equal(t, "50", norevMsg.Properties[db.NorevMessageSequence])

	norevMsg.SetSeq(db.SequenceID{Seq: 60})
	assert.Equal(t, "60", norevMsg.Properties[db.NorevMessageSeq])

}

func TestRemovedMessageWithAlternateAccess(t *testing.T) {
	defer db.SuspendSequenceBatching()()
	base.SetUpTestLogging(t, base.LevelDebug, base.KeyAll)

	btcRunner := NewBlipTesterClientRunner(t)

	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, &RestTesterConfig{SyncFn: channels.DocChannelsSyncFunction})
		defer rt.Close()

		const user = "user"
		rt.CreateUser(user, []string{"A", "B"})
		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{
			Username:        user,
			ClientDeltas:    false,
			SendRevocations: true,
		})
		defer btc.Close()

		const docID = "doc"
		version := rt.PutDoc(docID, `{"channels": ["A", "B"]}`)

		changes := rt.WaitForChanges(1, "/{{.keyspace}}/_changes?since=0&revocations=true", "user", true)
		assert.Equal(t, "doc", changes.Results[0].ID)
		RequireChangeRev(t, version, changes.Results[0].Changes[0], db.ChangesVersionTypeRevTreeID)

		btcRunner.StartOneshotPull(btc.id)
		_ = btcRunner.WaitForVersion(btc.id, docID, version)

		version = rt.UpdateDoc(docID, version, `{"channels": ["B"]}`)

		changes = rt.WaitForChanges(1, fmt.Sprintf("/{{.keyspace}}/_changes?since=%s&revocations=true", changes.Last_Seq), "user", true)
		assert.Equal(t, docID, changes.Results[0].ID)
		RequireChangeRev(t, version, changes.Results[0].Changes[0], db.ChangesVersionTypeRevTreeID)

		btcRunner.StartOneshotPull(btc.id)
		_ = btcRunner.WaitForVersion(btc.id, docID, version)

		version = rt.UpdateDoc(docID, version, `{"channels": []}`)
		const docMarker = "docmarker"
		docMarkerVersion := rt.PutDoc(docMarker, `{"channels": ["!"]}`)

		changes = rt.WaitForChanges(2, fmt.Sprintf("/{{.keyspace}}/_changes?since=%s&revocations=true", changes.Last_Seq), "user", true)
		assert.Equal(t, "doc", changes.Results[0].ID)
		RequireChangeRev(t, version, changes.Results[0].Changes[0], db.ChangesVersionTypeRevTreeID)
		assert.Equal(t, "3-1bc9dd04c8a257ba28a41eaad90d32de", changes.Results[0].Changes[0]["rev"])
		assert.False(t, changes.Results[0].Revoked)
		assert.Equal(t, "docmarker", changes.Results[1].ID)
		RequireChangeRev(t, docMarkerVersion, changes.Results[1].Changes[0], db.ChangesVersionTypeRevTreeID)
		assert.Equal(t, "1-999bcad4aab47f0a8a24bd9d3598060c", changes.Results[1].Changes[0]["rev"])
		assert.False(t, changes.Results[1].Revoked)

		btcRunner.StartOneshotPull(btc.id)
		_ = btcRunner.WaitForVersion(btc.id, docMarker, docMarkerVersion)

		changesMsg := btc.getMostRecentChangesMessage()

		var messageBody []interface{}
		require.NoError(t, changesMsg.ReadJSONBody(&messageBody))
		require.Len(t, messageBody, 3)
		require.Len(t, messageBody[0], 4) // Rev 2 of doc, being sent as removal from channel A
		require.Len(t, messageBody[1], 4) // Rev 3 of doc, being sent as removal from channel B
		require.Len(t, messageBody[2], 3)

		deletedFlags, err := messageBody[0].([]interface{})[3].(json.Number).Int64()
		id := messageBody[0].([]interface{})[1]
		require.NoError(t, err)
		assert.Equal(t, "doc", id)
		assert.Equal(t, int64(4), deletedFlags)
	})
}

// TestRemovedMessageWithAlternateAccessAndChannelFilteredReplication tests the following scenario:
//
//	User has access to channel A and B
//	  Document rev 1 is in A and B
//	  Document rev 2 is in channel C
//	  Document rev 3 is in channel B
//	User issues changes requests with since=0 for channel A
//	  Revocation should not be issued because the user currently has access to channel B, even though they didn't
//	  have access to the removal revision (rev 2).  CBG-2277
func TestRemovedMessageWithAlternateAccessAndChannelFilteredReplication(t *testing.T) {
	defer db.SuspendSequenceBatching()()
	base.SetUpTestLogging(t, base.LevelDebug, base.KeyAll)

	btcRunner := NewBlipTesterClientRunner(t)

	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, &RestTesterConfig{SyncFn: channels.DocChannelsSyncFunction})
		defer rt.Close()

		const user = "user"
		rt.CreateUser(user, []string{"A", "B"})
		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{
			Username:        user,
			ClientDeltas:    false,
			SendRevocations: true,
		})
		defer btc.Close()

		const (
			docID = "doc"
		)
		version := rt.PutDoc(docID, `{"channels": ["A", "B"]}`)

		changes := rt.WaitForChanges(1, "/{{.keyspace}}/_changes?since=0&revocations=true", "user", true)
		assert.Equal(t, docID, changes.Results[0].ID)
		RequireChangeRev(t, version, changes.Results[0].Changes[0], db.ChangesVersionTypeRevTreeID)

		btcRunner.StartOneshotPull(btc.id)
		_ = btcRunner.WaitForVersion(btc.id, docID, version)

		version = rt.UpdateDoc(docID, version, `{"channels": ["C"]}`)
		rt.WaitForPendingChanges()

		// At this point changes should send revocation, as document isn't in any of the user's channels
		changes = rt.WaitForChanges(1, "/{{.keyspace}}/_changes?filter=sync_gateway/bychannel&channels=A&since=0&revocations=true", "user", true)
		assert.Equal(t, docID, changes.Results[0].ID)
		RequireChangeRev(t, version, changes.Results[0].Changes[0], db.ChangesVersionTypeRevTreeID)

		btcRunner.StartPullSince(btc.id, BlipTesterPullOptions{Channels: "A", Continuous: false})
		_ = btcRunner.WaitForVersion(btc.id, docID, version)

		_ = rt.UpdateDoc(docID, version, `{"channels": ["B"]}`)
		markerID := "docmarker"
		markerVersion := rt.PutDoc(markerID, `{"channels": ["A"]}`)
		rt.WaitForPendingChanges()

		// Revocation should not be sent over blip, as document is now in user's channels - only marker document should be received
		changes = rt.WaitForChanges(2, "/{{.keyspace}}/_changes?filter=sync_gateway/bychannel&channels=A&since=0&revocations=true", "user", true)
		assert.Equal(t, "doc", changes.Results[0].ID)
		assert.Equal(t, markerID, changes.Results[1].ID)

		btcRunner.StartPullSince(btc.id, BlipTesterPullOptions{Channels: "A", Continuous: false})
		_ = btcRunner.WaitForVersion(btc.id, markerID, markerVersion)

		changesMsg := btc.getMostRecentChangesMessage()
		var messageBody []interface{}
		require.NoError(t, changesMsg.ReadJSONBody(&messageBody))
		require.Len(t, messageBody, 1)
		require.Len(t, messageBody[0], 3) // marker doc
		require.Equal(t, "docmarker", messageBody[0].([]interface{})[1])
	})
}

// Make sure that a client cannot open multiple subChanges subscriptions on a single blip context (SG #3222)
// - Open a one-off subChanges request, ensure it works.
// - Open a subsequent continuous request, and ensure it works.
// - Open another continuous subChanges, and asserts that it gets an error on the 2nd one, because the first is still running.
// - Open another one-off subChanges request, assert we still get an error.
//
// Asserts on stats to test for regression of CBG-1824: Make sure SubChangesOneShotActive gets decremented when one shot
// sub changes request has completed
func TestMultipleOutstandingChangesSubscriptions(t *testing.T) {

	base.LongRunningTest(t)

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyAll)

	// TODO: CBG-2653: change this to use NewBlipTester
	bt := NewBlipTesterDefaultCollection(t)
	defer bt.Close()

	bt.blipContext.HandlerForProfile["changes"] = func(request *blip.Message) {
		if !request.NoReply() {
			// Send an empty response to avoid the Sync: Invalid response to 'changes' message
			response := request.Response()
			emptyResponseVal := []interface{}{}
			emptyResponseValBytes, err := base.JSONMarshal(emptyResponseVal)
			assert.NoError(t, err, "Error marshalling response")
			response.SetBody(emptyResponseValBytes)
		}
	}

	pullStats := bt.restTester.GetDatabase().DbStats.CBLReplicationPull()
	require.EqualValues(t, 0, pullStats.NumPullReplTotalContinuous.Value())
	require.EqualValues(t, 0, pullStats.NumPullReplActiveContinuous.Value())
	require.EqualValues(t, 0, pullStats.NumPullReplTotalOneShot.Value())
	require.EqualValues(t, 0, pullStats.NumPullReplActiveOneShot.Value())
	require.EqualValues(t, 0, pullStats.NumPullReplSinceZero.Value())

	// Open an initial continuous = false subChanges request, which we'd expect to release the lock after it's "caught up".
	subChangesRequest := bt.newRequest()
	subChangesRequest.SetProfile("subChanges")
	subChangesRequest.Properties["continuous"] = "false"
	subChangesRequest.SetCompressed(false)
	sent := bt.sender.Send(subChangesRequest)
	require.True(t, sent)
	subChangesResponse := subChangesRequest.Response()
	require.Equal(t, subChangesResponse.SerialNumber(), subChangesRequest.SerialNumber())
	errorCode := subChangesResponse.Properties["Error-Code"]
	log.Printf("errorCode: %v", errorCode)
	respBody, err := subChangesResponse.Body()
	require.NoError(t, err)
	require.Equal(t, "", errorCode, "resp: %s", respBody)

	base.RequireWaitForStat(t, pullStats.NumPullReplTotalOneShot.Value, 1)
	base.RequireWaitForStat(t, pullStats.NumPullReplActiveOneShot.Value, 0)
	base.RequireWaitForStat(t, pullStats.NumPullReplTotalContinuous.Value, 0)
	base.RequireWaitForStat(t, pullStats.NumPullReplActiveContinuous.Value, 0)
	base.RequireWaitForStat(t, pullStats.NumPullReplSinceZero.Value, 1)

	// Send continuous subChanges to subscribe to changes, which will cause the "changes" profile handler above to be called back
	subChangesRequest = bt.newRequest()
	subChangesRequest.SetProfile("subChanges")
	subChangesRequest.Properties["continuous"] = "true"
	subChangesRequest.SetCompressed(false)
	sent = bt.sender.Send(subChangesRequest)
	require.True(t, sent)
	subChangesResponse = subChangesRequest.Response()
	require.Equal(t, subChangesResponse.SerialNumber(), subChangesRequest.SerialNumber())
	errorCode = subChangesResponse.Properties["Error-Code"]
	log.Printf("errorCode: %v", errorCode)
	respBody, err = subChangesResponse.Body()
	require.NoError(t, err)
	require.Equal(t, "", errorCode, "resp: %s", respBody)

	base.RequireWaitForStat(t, pullStats.NumPullReplTotalOneShot.Value, 1)
	base.RequireWaitForStat(t, pullStats.NumPullReplActiveOneShot.Value, 0)
	base.RequireWaitForStat(t, pullStats.NumPullReplTotalContinuous.Value, 1)
	base.RequireWaitForStat(t, pullStats.NumPullReplActiveContinuous.Value, 1)
	base.RequireWaitForStat(t, pullStats.NumPullReplSinceZero.Value, 2)

	// Send a second continuous subchanges request, expect an error
	subChangesRequest = bt.newRequest()
	subChangesRequest.SetProfile("subChanges")
	subChangesRequest.Properties["continuous"] = "true"
	subChangesRequest.SetCompressed(false)
	sent = bt.sender.Send(subChangesRequest)
	require.True(t, sent)
	subChangesResponse = subChangesRequest.Response()
	require.Equal(t, subChangesResponse.SerialNumber(), subChangesRequest.SerialNumber())
	errorCode = subChangesResponse.Properties["Error-Code"]
	log.Printf("errorCode2: %v", errorCode)
	assert.Equal(t, "500", errorCode)

	base.RequireWaitForStat(t, pullStats.NumPullReplTotalOneShot.Value, 1)
	base.RequireWaitForStat(t, pullStats.NumPullReplActiveOneShot.Value, 0)
	base.RequireWaitForStat(t, pullStats.NumPullReplTotalContinuous.Value, 1)
	base.RequireWaitForStat(t, pullStats.NumPullReplActiveContinuous.Value, 1)
	base.RequireWaitForStat(t, pullStats.NumPullReplSinceZero.Value, 2)

	// Even a subsequent continuous = false subChanges request should return an error. This isn't restricted to only continuous changes.
	subChangesRequest = bt.newRequest()
	subChangesRequest.SetProfile("subChanges")
	subChangesRequest.Properties["continuous"] = "false"
	subChangesRequest.SetCompressed(false)
	sent = bt.sender.Send(subChangesRequest)
	require.True(t, sent)
	subChangesResponse = subChangesRequest.Response()
	require.Equal(t, subChangesResponse.SerialNumber(), subChangesRequest.SerialNumber())
	errorCode = subChangesResponse.Properties["Error-Code"]
	log.Printf("errorCode: %v", errorCode)
	respBody, err = subChangesResponse.Body()
	require.NoError(t, err)
	assert.Equal(t, "500", errorCode, "resp: %s", respBody)

	base.RequireWaitForStat(t, pullStats.NumPullReplTotalOneShot.Value, 1)
	base.RequireWaitForStat(t, pullStats.NumPullReplActiveOneShot.Value, 0)
	base.RequireWaitForStat(t, pullStats.NumPullReplTotalContinuous.Value, 1)
	base.RequireWaitForStat(t, pullStats.NumPullReplActiveContinuous.Value, 1)
	base.RequireWaitForStat(t, pullStats.NumPullReplSinceZero.Value, 2)

	bt.sender.Close() // Close continuous sub changes feed

	base.RequireWaitForStat(t, pullStats.NumPullReplActiveOneShot.Value, 0)
	base.RequireWaitForStat(t, pullStats.NumPullReplActiveContinuous.Value, 0)
}

func TestBlipInternalPropertiesHandling(t *testing.T) {

	testCases := []struct {
		name                        string
		inputBody                   map[string]interface{}
		rejectMsg                   string
		errorCode                   string
		skipDocContentsVerification *bool
	}{
		{
			name:      "Valid document",
			inputBody: map[string]interface{}{"document": "is valid"},
		},
		{
			name:      "Valid document with special prop",
			inputBody: map[string]interface{}{"_cookie": "is valid"},
		},
		{
			name:      "Invalid _sync",
			inputBody: map[string]interface{}{"_sync": true},
			errorCode: "404",
			rejectMsg: "top-level property '_sync' is a reserved internal property",
		},
		{
			name:      "Valid _id",
			inputBody: map[string]interface{}{"_id": "documentid"},
			errorCode: "404",
			rejectMsg: "top-level property '_id' is a reserved internal property",
		},
		{
			name:      "Valid _rev",
			inputBody: map[string]interface{}{"_rev": "1-abc"},
			errorCode: "404",
			rejectMsg: "top-level property '_rev' is a reserved internal property",
		},
		{
			// The rev message's deleted property decides deletion, so this body is stored as a live doc.
			name:      "Valid _deleted",
			inputBody: map[string]any{"_deleted": true},
		},
		{
			name:      "Invalid _attachments",
			inputBody: map[string]interface{}{"_attachments": false},
			errorCode: "400",
			rejectMsg: "Invalid _attachments",
		},
		{
			name:                        "Valid _attachments",
			inputBody:                   map[string]interface{}{"_attachments": map[string]interface{}{"attch": map[string]interface{}{"data": "c2d3IGZ0dw=="}}},
			skipDocContentsVerification: base.Ptr(true),
		},
		{
			name:                        "_revisions",
			inputBody:                   map[string]interface{}{"_revisions": false},
			skipDocContentsVerification: base.Ptr(true),
			rejectMsg:                   "top-level property '_revisions' is a reserved internal property",
			errorCode:                   "404",
		},
		{
			name:                        "Valid _exp",
			inputBody:                   map[string]interface{}{"_exp": "123"},
			skipDocContentsVerification: base.Ptr(true),
		},
		{
			name:      "Invalid _exp",
			inputBody: map[string]interface{}{"_exp": "abc"},
			errorCode: "400",
			rejectMsg: "Unable to parse expiry",
		},
		{
			name:      "_purged",
			inputBody: map[string]interface{}{"_purged": false},
			rejectMsg: "user defined top-level property '_purged' is not allowed",
			errorCode: "400",
		},
		{
			name:      "_removed",
			inputBody: map[string]interface{}{"_removed": false},
			rejectMsg: "revision is not accessible",
			errorCode: "404",
		},
		{
			name:      "_sync_cookies",
			inputBody: map[string]interface{}{"_sync_cookies": true},
			rejectMsg: "user defined top-level properties that start with '_sync_' are not allowed",
			errorCode: "400",
		},
		{
			name: "Valid user defined uppercase properties", // Uses internal properties names but in upper case
			// Known issue: _SYNC causes unmarshal error when not using xattrs
			inputBody: map[string]interface{}{
				"_ID": true, "_REV": true, "_DELETED": true, "_ATTACHMENTS": true, "_REVISIONS": true,
				"_EXP": true, "_PURGED": true, "_REMOVED": true, "_SYNC_COOKIES": true,
			},
		},
	}

	btcRunner := NewBlipTesterClientRunner(t)

	btcRunner.Run(func(t *testing.T) {
		// Setup
		rt := NewRestTester(t,
			&RestTesterConfig{
				GuestEnabled: true,
			})
		defer rt.Close()

		client := btcRunner.NewBlipTesterClientOptsWithRT(rt, nil)
		defer client.Close()

		// Track last sequence for next changes feed
		var changes ChangesResults

		for i, test := range testCases {
			rt.Run(test.name, func(t *testing.T) {
				docID := fmt.Sprintf("test%d", i)
				rawBody, err := json.Marshal(test.inputBody)
				require.NoError(t, err)

				// push each rev manually so we can error check the replication synchronously
				revRequest := blip.NewRequest()
				revRequest.SetProfile(db.MessageRev)
				revRequest.Properties[db.RevMessageID] = docID
				revRequest.Properties[db.RevMessageRev] = "1-abc" // use a fake rev
				revRequest.SetBody(rawBody)
				client.addCollectionProperty(revRequest)
				client.pushReplication.sendMsg(revRequest)
				resp := revRequest.Response()
				respBody, err := resp.Body()
				require.NoError(t, err)
				if test.rejectMsg != "" {
					require.Contains(t, string(respBody), test.rejectMsg)
					require.Equal(t, test.errorCode, resp.Properties["Error-Code"])
					return
				}
				require.Len(t, respBody, 0, "Expected nil response body got %s", string(respBody))

				// Wait for rev to be received on RT
				rt.WaitForPendingChanges()
				changes = rt.WaitForChanges(1, fmt.Sprintf("/{{.keyspace}}/_changes?since=%s", changes.Last_Seq), "", true)

				var bucketDoc map[string]interface{}
				_, err = rt.GetSingleDataStore().Get(docID, &bucketDoc)
				assert.NoError(t, err)
				body := rt.GetDocBody(docID)
				// Confirm input body is in the bucket doc
				if test.skipDocContentsVerification == nil || !*test.skipDocContentsVerification {
					for k, v := range test.inputBody {
						assert.Equal(t, v, bucketDoc[k])
						assert.Equal(t, v, body[k])
					}
				}
			})
		}
	})
}

// TestBlipRevRejectionLogsDocID confirms that a rejected rev's INFO-level SyncMsg log line includes the document ID.
func TestBlipRevRejectionLogsDocID(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg)

	rt := NewRestTester(t, &RestTesterConfig{GuestEnabled: true})
	defer rt.Close()

	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {
		client := btcRunner.NewBlipTesterClientOptsWithRT(rt, nil)
		defer client.Close()

		const docID = "docWithReservedProperty"
		revRequest := blip.NewRequest()
		revRequest.SetProfile(db.MessageRev)
		revRequest.Properties[db.RevMessageID] = docID
		revRequest.Properties[db.RevMessageRev] = "1-abc"
		revRequest.SetBody([]byte(`{"_rev": "1-abc"}`))
		client.addCollectionProperty(revRequest)

		var (
			resp    *blip.Message
			body    []byte
			bodyErr error
		)
		base.AssertLogContains(t, "Id:<ud>"+docID+"</ud>", func() {
			client.pushReplication.sendMsg(revRequest)
			resp = revRequest.Response()
			if resp != nil {
				body, bodyErr = resp.Body()
			}
		})
		require.NotNil(t, resp)
		require.NoError(t, bodyErr)
		require.Contains(t, string(body), "top-level property '_rev' is a reserved internal property")
		require.Equal(t, "404", resp.Properties[db.BlipErrorCode])
	})
}

// TestBlipSDKDocWithDeletedProperty writes a live doc through the SDK with a top-level "_deleted": true property.
// Import keeps the property, so a pull sends it to the client in the body of a live revision. When the client
// pushes the doc back with the property still set, Sync Gateway stores it as a live doc with the property kept.
func TestBlipSDKDocWithDeletedProperty(t *testing.T) {
	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, &RestTesterConfig{GuestEnabled: true})
		defer rt.Close()

		docID := SafeDocumentName(t, t.Name())
		_, err := rt.GetSingleDataStore().AddRaw(docID, 0, []byte(`{"_deleted":true,"foo":"bar"}`))
		require.NoError(t, err)

		// GetDoc requires a 200, so the imported doc is live.
		version, body := rt.GetDoc(docID)
		assert.Equal(t, true, body[db.BodyDeleted])
		rt.WaitForPendingChanges()

		client := btcRunner.NewBlipTesterClientOptsWithRT(rt, nil)
		defer client.Close()

		btcRunner.StartOneshotPull(client.ID())
		msg := btcRunner.WaitForPullRevMessage(client.ID(), docID, version)
		_, deletedProperty := msg.Properties[db.RevMessageDeleted]
		assert.False(t, deletedProperty, "imported doc is live, so the rev must not be marked deleted")
		msgBody, err := msg.Body()
		require.NoError(t, err)
		assert.JSONEq(t, `{"_deleted":true,"foo":"bar"}`, string(msgBody))

		newVersion := btcRunner.AddRev(client.ID(), docID, &version, []byte(`{"_deleted":true,"foo":"baz"}`))
		btcRunner.StartPush(client.ID())
		rt.WaitForVersion(docID, newVersion)

		collection, ctx := rt.GetSingleTestDatabaseCollection()
		doc, err := collection.GetDocument(ctx, docID, db.DocUnmarshalAll)
		require.NoError(t, err)
		assert.False(t, doc.IsDeleted())
		storedBody, err := doc.BodyBytes(ctx)
		require.NoError(t, err)
		assert.JSONEq(t, `{"_deleted":true,"foo":"baz"}`, string(storedBody))
	})
}

// TestBlipDeletedRevBody sends deleted revs with a body, as a Sync Gateway older than 4.2 does for a stored tombstone
// body. A deleted rev has no body, so the body is ignored, except for a removal body, whose _removed property must
// still be rejected.
func TestBlipDeletedRevBody(t *testing.T) {
	testCases := []struct {
		name      string
		body      string
		rejectMsg string
	}{
		{
			name: "_deleted in body",
			body: `{"_deleted":true,"foo":"bar"}`,
		},
		{
			name:      "removal",
			body:      `{"_removed":true}`,
			rejectMsg: "revision is not accessible",
		},
	}

	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, &RestTesterConfig{GuestEnabled: true})
		defer rt.Close()

		client := btcRunner.NewBlipTesterClientOptsWithRT(rt, nil)
		defer client.Close()

		for i, tc := range testCases {
			rt.Run(tc.name, func(t *testing.T) {
				docID := fmt.Sprintf("doc%d", i)
				revRequest := blip.NewRequest()
				revRequest.SetProfile(db.MessageRev)
				revRequest.Properties[db.RevMessageID] = docID
				revRequest.Properties[db.RevMessageRev] = "1-abc"
				revRequest.Properties[db.RevMessageDeleted] = "1"
				revRequest.SetBody([]byte(tc.body))
				client.addCollectionProperty(revRequest)
				client.pushReplication.sendMsg(revRequest)

				resp := revRequest.Response()
				respBody, err := resp.Body()
				require.NoError(t, err)
				if tc.rejectMsg != "" {
					require.Contains(t, string(respBody), tc.rejectMsg)
					return
				}
				require.Empty(t, respBody)

				collection, ctx := rt.GetSingleTestDatabaseCollection()
				doc, err := collection.GetDocument(ctx, docID, db.DocUnmarshalAll)
				require.NoError(t, err)
				assert.True(t, doc.IsDeleted())
				storedBody, err := doc.BodyBytes(ctx)
				require.NoError(t, err)
				assert.JSONEq(t, `{}`, string(storedBody))
			})
		}
	})
}

// CBG-2053: Test that the handleRev stats still increment correctly when going through the processRev function with
// the stat mapping (processRevStats)
func TestProcessRevIncrementsStat(t *testing.T) {
	base.RequireNumTestBuckets(t, 2)

	sgrRunner := NewSGRTestRunner(t)

	sgrRunner.Run(func(t *testing.T) {
		activeRT, remoteRT, remoteURLString := sgrRunner.SetupSGRPeers(t)
		activeCtx := activeRT.Context()
		remoteURL, err := url.Parse(remoteURLString)
		require.NoError(t, err)

		replicationID := SafeDocumentName(t, t.Name())

		stats, err := base.SyncGatewayStats.NewDBStats("test", false, false, false, nil, nil)
		require.NoError(t, err)
		dbstats, err := stats.DBReplicatorStats(replicationID)
		require.NoError(t, err)

		ar, err := db.NewActiveReplicator(activeCtx, &db.ActiveReplicatorConfig{
			ID:                     replicationID,
			Direction:              db.ActiveReplicatorTypePull,
			ActiveDB:               &db.Database{DatabaseContext: activeRT.GetDatabase()},
			RemoteDBURL:            remoteURL,
			Continuous:             true,
			ReplicationStatsMap:    dbstats,
			CollectionsEnabled:     !activeRT.GetDatabase().OnlyDefaultCollection(),
			SupportedBLIPProtocols: sgrRunner.SupportedSubprotocols,
		})
		require.NoError(t, err)

		// Confirm all stats starting on 0
		require.NotNil(t, ar.Pull)
		pullStats := ar.Pull.GetStats()
		require.EqualValues(t, 0, pullStats.HandleRevCount.Value())
		require.EqualValues(t, 0, pullStats.HandleRevBytes.Value())
		require.EqualValues(t, 0, pullStats.HandlePutRevCount.Value())

		const docID = "doc"
		version := remoteRT.CreateTestDoc(docID)

		assert.NoError(t, ar.Start(activeCtx))
		defer func() { require.NoError(t, ar.Stop()) }()

		activeRT.WaitForPendingChanges()
		sgrRunner.WaitForVersion(docID, activeRT, version)

		base.RequireWaitForStat(t, pullStats.HandleRevCount.Value, 1)
		assert.NotEqualValues(t, 0, pullStats.HandleRevBytes.Value())
		// Confirm connected client count has not increased, which uses same processRev code
		assert.EqualValues(t, 0, pullStats.HandlePutRevCount.Value())
	})
}

// Attempt to send rev as GUEST when read-only guest is enabled
func TestSendRevAsReadOnlyGuest(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg)

	bt := NewBlipTesterFromSpec(t, BlipTesterSpec{
		GuestEnabled: true,
	})
	defer bt.Close()

	// Send rev as guest with read-only=false
	revRequest := bt.newRequest()
	revRequest.SetCompressed(false)
	revRequest.SetProfile("rev")
	revRequest.Properties["deleted"] = "false"
	revRequest.Properties["id"] = "writeGuest"
	revRequest.Properties["rev"] = "1-abc"
	revRequest.SetBody([]byte(`{"key": "val"}`))

	sent := bt.sender.Send(revRequest)
	assert.True(t, sent)
	revResponse := revRequest.Response()

	errorCode, ok := revResponse.Properties[db.BlipErrorCode]
	require.False(t, ok)
	require.Equal(t, errorCode, "")

	body, err := revResponse.Body()
	require.NoError(t, err)
	log.Printf("response body: %s", body)

	// Send rev as guest with read-only=true
	bt.DatabaseContext().Options.UnsupportedOptions.GuestReadOnly = true

	revRequest = bt.newRequest()
	revRequest.SetCompressed(false)
	revRequest.SetProfile("rev")
	revRequest.Properties["deleted"] = "false"
	revRequest.Properties["id"] = "readOnlyGuest"
	revRequest.Properties["rev"] = "1-abc"
	revRequest.SetBody([]byte(`{"key": "val"}`))

	sent = bt.sender.Send(revRequest)
	assert.True(t, sent)
	revResponse = revRequest.Response()

	errorCode, ok = revResponse.Properties[db.BlipErrorCode]
	assert.True(t, ok)
	assert.Equal(t, "403", errorCode)

	body, err = revResponse.Body()
	require.NoError(t, err)
	log.Printf("response body: %s", body)

}

// Tests changes made in CBG-2151 to return errors from sendRevision unless it's a document not found error,
// in which case a noRev should be sent.
func TestSendRevisionNoRevHandling(t *testing.T) {
	base.LongRunningTest(t)

	testCases := []struct {
		error       error
		expectNoRev bool
	}{
		{
			error:       gocb.ErrDocumentNotFound,
			expectNoRev: true,
		},
		{
			error:       gocb.ErrOverload,
			expectNoRev: false,
		},
	}
	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {
		for _, test := range testCases {
			t.Run(fmt.Sprintf("%s", test.error), func(t *testing.T) {
				docName := fmt.Sprintf("%s", test.error)
				rt := NewRestTester(t,
					&RestTesterConfig{
						GuestEnabled:      true,
						LeakyBucketConfig: &base.LeakyBucketConfig{},
					},
				)
				defer rt.Close()

				leakyDataStore, ok := base.AsLeakyDataStore(rt.Bucket().DefaultDataStore())
				require.True(t, ok)

				btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, nil)
				defer btc.Close()

				// Change noRev handler so it's known when a noRev is received
				receivedNoRevs := make(chan *blip.Message)
				btc.pullReplication.bt.blipContext.HandlerForProfile[db.MessageNoRev] = func(msg *blip.Message) {
					fmt.Println("Received noRev", msg.Properties)
					base.RequireChanSend(t, receivedNoRevs, msg)
				}

				version := rt.PutDoc(docName, `{"foo": "bar"}`)

				// Make the LeakyBucket return an error
				leakyDataStore.SetGetRawCallback(func(key string) error {
					return test.error
				})
				leakyDataStore.SetGetWithXattrCallback(func(key string) error {
					return test.error
				})

				// Flush cache so document has to be retrieved from the leaky bucket
				rt.GetDatabase().FlushRevisionCacheForTest()

				btcRunner.StartPull(btc.id)

				// Wait 3 seconds for noRev to be received
				select {
				case msg := <-receivedNoRevs:
					if test.expectNoRev {
						assert.Equal(t, docName, msg.Properties["id"])
					} else {
						require.Fail(t, "Received unexpected noRev message", msg)
					}
				case <-time.After(3 * time.Second):
					if test.expectNoRev {
						require.Fail(t, "Didn't receive expected noRev")
					}
				}

				// Make sure document did not get replicated
				_, found := btcRunner.GetVersion(btc.id, docName, version)
				assert.False(t, found)
			})
		}
	})
}

func TestUnsubChanges(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelInfo, base.KeyAll)
	rtConfig := &RestTesterConfig{GuestEnabled: true}

	btcRunner := NewBlipTesterClientRunner(t)
	const (
		doc1ID = "doc1ID"
		doc2ID = "doc2ID"
	)

	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, rtConfig)
		defer rt.Close()

		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, nil)
		defer btc.Close()
		// Confirm no error message or panic is returned in response
		btcRunner.UnsubPullChanges(btc.id)

		// Sub changes
		btcRunner.StartPull(btc.id)

		doc1Version := rt.PutDoc(doc1ID, `{"key": "val1"}`)
		_ = btcRunner.WaitForVersion(btc.id, doc1ID, doc1Version)

		activeReplStat := rt.GetDatabase().DbStats.CBLReplicationPull().NumPullReplActiveContinuous
		require.EqualValues(t, 1, activeReplStat.Value())

		btcRunner.UnsubPullChanges(btc.id)
		// Wait for unsub changes to stop the sub changes being sent before sending document up
		base.RequireWaitForStat(t, activeReplStat.Value, 0)

		// Confirm no more changes are being sent
		doc2Version := rt.PutDoc(doc2ID, `{"key": "val1"}`)
		err := rt.WaitForConditionWithOptions(func() bool {
			_, found := btcRunner.GetVersion(btc.id, "doc2", doc2Version)
			return found
		}, 10, 100)
		assert.Error(t, err)

		// Confirm no error message is still returned when no subchanges active
		btcRunner.UnsubPullChanges(btc.id)

		// Confirm the pull replication can be restarted and it syncs doc2
		btcRunner.StartPull(btc.id)
		_ = btcRunner.WaitForVersion(btc.id, doc2ID, doc2Version)
	})
}

// TestRequestPlusPull tests that a one-shot pull replication waits for pending changes when request plus is set on the replication.
func TestRequestPlusPull(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyDCP, base.KeyChanges, base.KeyHTTP)
	defer db.SuspendSequenceBatching()() // Required for slow sequence simulation

	rtConfig := RestTesterConfig{
		SyncFn: `function(doc) {
				channel(doc.channel);
				if (doc.accessUser != "") {
					access(doc.accessUser, doc.accessChannel)
				}
			}`,
	}
	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, &rtConfig)
		defer rt.Close()
		database := rt.GetDatabase()

		const bernard = "bernard"
		rt.CreateUser(bernard, nil)
		client := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{
			Username: bernard,
		})
		defer client.Close()

		// Put a doc in channel PBS
		response := rt.SendAdminRequest("PUT", "/{{.keyspace}}/pbs-1", `{"channel":["PBS"]}`)
		RequireStatus(t, response, 201)

		// Allocate a sequence but do not write a doc for it - will block DCP buffering until sequence is skipped
		slowSequence, seqErr := db.AllocateTestSequence(database)
		require.NoError(t, seqErr)

		// Write a document granting user 'bernard' access to PBS
		response = rt.SendAdminRequest("PUT", "/{{.keyspace}}/grantDoc", `{"accessUser":"bernard", "accessChannel":"PBS"}`)
		RequireStatus(t, response, 201)

		caughtUpStart := database.DbStats.CBLReplicationPull().NumPullReplTotalCaughtUp.Value()

		// Start a regular one-shot pull
		btcRunner.StartPullSince(client.id, BlipTesterPullOptions{Continuous: true, RequestPlus: true})

		// Wait for the one-shot changes feed to go into wait mode before releasing the slow sequence
		require.NoError(t, database.WaitForTotalCaughtUp(caughtUpStart+1))

		// Release the slow sequence
		releaseErr := db.ReleaseTestSequence(base.TestCtx(t), database, slowSequence)
		require.NoError(t, releaseErr)

		// The one-shot pull should unblock and replicate the document in the granted channel
		data := btcRunner.WaitForDoc(client.id, "pbs-1")
		assert.Equal(t, `{"channel":["PBS"]}`, string(data))
	})
}

// TestRequestPlusPull tests that a one-shot pull replication waits for pending changes when request plus is set on the db config.
func TestRequestPlusPullDbConfig(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyDCP, base.KeyChanges, base.KeyHTTP)
	defer db.SuspendSequenceBatching()() // Required for slow sequence simulation

	rtConfig := RestTesterConfig{
		SyncFn: `function(doc) {
				channel(doc.channel);
				if (doc.accessUser != "") {
					access(doc.accessUser, doc.accessChannel)
				}
			}`,
		DatabaseConfig: &DatabaseConfig{
			DbConfig: DbConfig{
				ChangesRequestPlus: base.Ptr(true),
			},
		},
	}

	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, &rtConfig)
		defer rt.Close()
		database := rt.GetDatabase()

		const bernard = "bernard"
		rt.CreateUser(bernard, nil)
		client := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{
			Username: bernard,
		})
		defer client.Close()

		// Put a doc in channel PBS
		response := rt.SendAdminRequest("PUT", "/{{.keyspace}}/pbs-1", `{"channel":["PBS"]}`)
		RequireStatus(t, response, 201)

		// Allocate a sequence but do not write a doc for it - will block DCP buffering until sequence is skipped
		slowSequence, seqErr := db.AllocateTestSequence(database)
		require.NoError(t, seqErr)

		// Write a document granting user 'bernard' access to PBS
		response = rt.SendAdminRequest("PUT", "/{{.keyspace}}/grantDoc", `{"accessUser":"bernard", "accessChannel":"PBS"}`)
		RequireStatus(t, response, 201)

		caughtUpStart := database.DbStats.CBLReplicationPull().NumPullReplTotalCaughtUp.Value()

		// Start a regular one-shot pull
		btcRunner.StartOneshotPull(client.id)

		// Wait for the one-shot changes feed to go into wait mode before releasing the slow sequence
		require.NoError(t, database.WaitForTotalCaughtUp(caughtUpStart+1))

		// Release the slow sequence
		releaseErr := db.ReleaseTestSequence(base.TestCtx(t), database, slowSequence)
		require.NoError(t, releaseErr)

		// The one-shot pull should unblock and replicate the document in the granted channel
		data := btcRunner.WaitForDoc(client.id, "pbs-1")
		assert.Equal(t, `{"channel":["PBS"]}`, string(data))
	})
}

// TestBlipMessageAfterUserDelete ensures a blip message on a connection whose user has since been
// deleted fails with CBLReconnectErrorCode, CBL's cue to reconnect and re-authenticate.  Uses a
// one-shot pull so no continuous changes feed is running, which would tear down the connection and
// race with the message below - TestBlipPullReplicationUserDeleted covers that teardown.
func TestBlipMessageAfterUserDelete(t *testing.T) {
	rtConfig := RestTesterConfig{
		SyncFn: channels.DocChannelsSyncFunction,
	}
	const docID = "doc1"

	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, &rtConfig)
		defer rt.Close()

		const username = "bernard"
		rt.CreateUser(username, []string{"chan1"})
		client := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{
			Username: username,
		})
		defer client.Close()

		version := rt.PutDoc(docID, `{"channels": ["chan1"]}`)

		// A one-shot pull only sends what the cache has already seen
		rt.WaitForPendingChanges()

		btcRunner.StartOneshotPull(client.id)
		btcRunner.WaitForVersion(client.id, docID, version)

		// refreshUser only reloads once the deletion has been notified over the caching feed
		userWaiter := rt.NewUserWaiter(username)
		rt.DeleteUser(username)
		db.WaitForUserWaiterChange(t, userWaiter)

		unsubChangesRequest := blip.NewRequest()
		unsubChangesRequest.SetProfile(db.MessageUnsubChanges)
		btcRunner.SingleCollection(client.id).sendPullMsg(unsubChangesRequest)

		response := unsubChangesRequest.Response()
		require.Equal(t, strconv.Itoa(db.CBLReconnectErrorCode), response.Properties[db.BlipErrorCode])
	})
}

func TestImportInvalidSyncGetsNoRev(t *testing.T) {
	if !base.TestUseXattrs() {
		t.Skip("Test performs import, not valid for non-xattr mode")
	}
	base.SetUpTestLogging(t, base.LevelDebug, base.KeyMigrate, base.KeyHTTP, base.KeySync, base.KeySyncMsg, base.KeyCache, base.KeyChanges, base.KeySGTest)
	btcRunner := NewBlipTesterClientRunner(t)
	docID := "doc" + t.Name()
	docID2 := "doc2" + t.Name()

	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, &RestTesterConfig{
			AutoImport: base.Ptr(false),
			SyncFn:     channels.DocChannelsSyncFunction,
		})
		defer rt.Close()

		const bob = "bob"
		rt.CreateUser(bob, []string{"ABC"})
		collection, ctx := rt.GetSingleTestDatabaseCollection()

		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{
			Username: bob,
		})
		defer btc.Close()
		version := rt.PutDoc(docID, `{"some":"data", "channels":["ABC"]}`)
		version2 := rt.PutDoc(docID2, `{"some":"data", "channels":["ABC"]}`)
		rt.WaitForPendingChanges()

		// get changes resident in channel cache
		changes := rt.PostChangesAdmin("/{{.keyspace}}/_changes?filter=sync_gateway/bychannel&channels=ABC", "{}")
		require.Len(t, changes.Results, 2)

		rt.GetDatabase().FlushRevisionCacheForTest()

		// alter sync data to be invalid
		cas, err := collection.GetCollectionDatastore().Get(docID, nil)
		require.NoError(t, err)
		_, err = collection.GetCollectionDatastore().WriteWithXattrs(ctx, docID, 0, cas, []byte(`{"foo" : "bar"}`), map[string][]byte{base.SyncXattrName: []byte(`{"rev": "1-cd809becc169215072fd567eebd8b8de","sequence": 1,"recent_sequences": [1],"attachments": {}, "history": {},"cas": "","time_saved": "2017-11-29T12:46:13.456631-08:00"}`)}, nil, nil)
		require.NoError(t, err)
		// add a doc with invalid inline sync data
		err = collection.GetCollectionDatastore().SetRaw(docID2, 0, nil, []byte(`{"some":"data", "_sync": {}}`))
		require.NoError(t, err)

		btcRunner.StartOneshotPull(btc.id)
		msg := btcRunner.WaitForPullRevMessage(btc.id, docID, version)
		require.Equal(t, db.MessageNoRev, msg.Profile())

		msg = btcRunner.WaitForPullRevMessage(btc.id, docID2, version2)
		require.Equal(t, db.MessageNoRev, msg.Profile())
	})
}

// TestOnDemandImportBlipFailure turns off feed-based import to be able to trigger on-demand import
// during a blip pull replication, by:
//  1. Write a document that's accessible to the client, and force import of this doc
//  2. Update the document
//  3. Flush the rev cache
//  4. Perform a pull replication.  Client will get a changes message for the initial revision of the document,
//     then SGW will detect the document needs to be imported when the rev is requested.  Should triggers norev handling
//     in the case where the import was unsuccessful
func TestOnDemandImportBlipFailure(t *testing.T) {
	if !base.TestUseXattrs() {
		t.Skip("Test performs import, not valid for non-xattr mode")
	}
	base.SetUpTestLogging(t, base.LevelDebug, base.KeyHTTP, base.KeySync, base.KeySyncMsg, base.KeyCache, base.KeyChanges, base.KeySGTest)
	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {
		syncFn := `function(doc) {
						if (doc.invalid) {
							throw("invalid document")
						}
						channel(doc.channel)
					}`
		importFilter := `function(doc) {
						if (doc.doNotImport) {
							return false
						}
						return true
					}`

		rt := NewRestTester(t, &RestTesterConfig{
			SyncFn:       syncFn,
			ImportFilter: importFilter,
			AutoImport:   base.Ptr(false),
		})
		defer rt.Close()

		testCases := []struct {
			name        string
			channel     string // used to avoid cross-traffic between tests
			updatedBody []byte
		}{

			{
				name:        "_id property",
				channel:     "a",
				updatedBody: []byte(`{"_id": "doc1"}`),
			},
			{
				name:        "_exp property",
				channel:     "b",
				updatedBody: []byte(`{"_exp": 1}`),
			},
			{
				name:        "_rev property",
				channel:     "c",
				updatedBody: []byte(`{"_rev": "abc1"}`),
			},
			{
				name:        "_revisions property",
				channel:     "d",
				updatedBody: []byte(`{"_revisions": {"start": 0, "ids": ["foo", "def]"}}`),
			},
			{
				name:        "_purged property",
				channel:     "e",
				updatedBody: []byte(`{"_purged": true}`),
			},
			{
				name:        "invalid json",
				channel:     "f",
				updatedBody: []byte(``),
			},
			{
				name:        "rejected by sync function",
				channel:     "g",
				updatedBody: []byte(`{"invalid": true}`),
			},
			{
				name:        "rejected by import filter",
				channel:     "h",
				updatedBody: []byte(`{"doNotImport": true}`),
			},
		}
		for i, testCase := range testCases {
			rt.Run(testCase.name, func(t *testing.T) {
				docID := fmt.Sprintf("doc%d_%s,", i, testCase.name)
				validBody := fmt.Sprintf(`{"foo":"bar", "channel":%q}`, testCase.channel)
				username := fmt.Sprintf("user_%d", i)

				rt.CreateUser(username, []string{testCase.channel})
				revID := rt.PutDoc(docID, validBody)

				// Wait for initial revision to arrive over DCP before mutating
				rt.WaitForPendingChanges()

				// Issue a changes request for the channel before updating the document, to ensure the valid revision is
				// resident in the channel cache (query results may be unreliable in the case of the 'invalid json' update)
				changes := rt.PostChangesAdmin("/{{.keyspace}}/_changes?filter=sync_gateway/bychannel&channels="+testCase.channel, "{}")
				require.Len(t, changes.Results, 1)

				err := rt.GetSingleDataStore().SetRaw(docID, 0, nil, testCase.updatedBody)
				require.NoError(t, err)

				rt.WaitForPendingChanges()
				rt.GetDatabase().FlushRevisionCacheForTest()

				btc2 := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{
					Username: username,
				})
				defer btc2.Close()

				btcRunner.StartOneshotPull(btc2.id)

				msg := btcRunner.WaitForPullRevMessage(btc2.id, docID, revID)
				require.Equal(t, db.MessageNoRev, msg.Profile())
			})
		}
	})
}

// TestBlipDatabaseClose verifies that the client connection is closed when the database is closed.
// Starts a continuous pull replication then updates the db to trigger a close.
func TestBlipDatabaseClose(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg, base.KeyChanges, base.KeyCache)
	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTesterPersistentConfig(t)
		defer rt.Close()
		const alice = "alice"
		rt.CreateUser(alice, []string{"*"})
		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt,
			&BlipTesterClientOpts{
				Username: alice,
			})
		defer btc.Close()
		var blipContextClosed atomic.Bool
		btcRunner.clients[btc.id].pullReplication.bt.blipContext.OnExitCallback = func() {
			log.Printf("on exit callback invoked")
			blipContextClosed.Store(true)
		}

		// put a doc, and make sure blip connection is established
		markerDoc := "markerDoc"
		markerDocVersion := rt.PutDoc(markerDoc, `{"mark": "doc"}`)
		rt.WaitForPendingChanges()
		btcRunner.StartPull(btc.id)

		btcRunner.WaitForVersion(btc.id, markerDoc, markerDocVersion)

		RequireStatus(t, rt.SendAdminRequest(http.MethodDelete, "/{{.db}}/", ""), http.StatusOK)

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.True(c, blipContextClosed.Load())
		}, time.Second*10, time.Millisecond*100)
	})
}

func TestPutRevBlip(t *testing.T) {
	bt := NewBlipTesterFromSpec(t, BlipTesterSpec{GuestEnabled: true, blipProtocols: []string{db.CBMobileReplicationV4.SubprotocolString()}})
	defer bt.Close()

	_, _, _, err := bt.SendRev(
		"foo",
		"2@stZPWD8vS/O3nsx9yb2Brw",
		[]byte(`{"key": "val"}`),
		blip.Properties{},
	)
	require.NoError(t, err)

	_, _, _, err = bt.SendRev(
		"foo",
		"fa1@stZPWD8vS/O3nsx9yb2Brw",
		[]byte(`{"key": "val2"}`),
		blip.Properties{},
	)
	require.NoError(t, err)
}

func TestBlipMergeVersions(t *testing.T) {
	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.SkipSubtest[RevtreeSubtestName] = true // requires hlv
	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTesterPersistentConfig(t)
		defer rt.Close()
		const alice = "alice"
		rt.CreateUser(alice, []string{"*"})
		opts := &BlipTesterClientOpts{
			Username: alice,
		}
		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, opts)
		defer btc.Close()

		docID := t.Name()
		revRequest := blip.NewRequest()
		revRequest.SetProfile(db.MessageRev)
		revRequest.Properties[db.RevMessageID] = docID
		revRequest.Properties[db.RevMessageRev] = "3@CBL1"
		revRequest.Properties[db.RevMessageHistory] = "2@DEF,2@GHI;"
		revRequest.SetBody([]byte(`{"key": "val"}`))
		btc.addCollectionProperty(revRequest)
		btc.pushReplication.sendMsg(revRequest)

		resp := revRequest.Response()
		respBody, err := resp.Body()
		require.NoError(t, err)
		require.Empty(t, string(respBody))

		collection, ctx := rt.GetSingleTestDatabaseCollection()
		doc, _, err := collection.GetDocWithXattrs(ctx, docID, db.DocUnmarshalNoHistory)
		require.NoError(t, err)
		require.Equal(t, db.HybridLogicalVector{
			CurrentVersionCAS: doc.Cas,
			Version:           3,
			SourceID:          "CBL1",
			MergeVersions: db.HLVVersions{
				"DEF": 2,
				"GHI": 2,
			}}, *doc.HLV)

		btcRunner.StartPull(btc.id)
		btcRunner.WaitForDoc(btc.id, docID)

		revMsg := btcRunner.WaitForPullRevMessage(btc.id, docID, DocVersion{CV: db.Version{SourceID: "CBL1", Value: 3}})

		require.Equal(t, "3@CBL1", revMsg.Properties[db.RevMessageRev])
		// mv is not ordered so either string is valid
		require.Contains(t, []string{"2@DEF,2@GHI;", "2@GHI,2@DEF;"}, revMsg.Properties[db.RevMessageHistory])

		revRequest = blip.NewRequest()
		revRequest.SetProfile(db.MessageRev)
		revRequest.Properties[db.RevMessageID] = docID
		revRequest.Properties[db.RevMessageRev] = "4@CBL1"
		revRequest.SetBody([]byte(`{"key": "val2"}`))
		btc.addCollectionProperty(revRequest)
		btc.pushReplication.sendMsg(revRequest)

		resp = revRequest.Response()
		respBody, err = resp.Body()
		require.NoError(t, err)
		require.Empty(t, string(respBody))
		doc, _, err = collection.GetDocWithXattrs(ctx, docID, db.DocUnmarshalNoHistory)
		require.NoError(t, err)
		require.Equal(t, db.HybridLogicalVector{
			CurrentVersionCAS: doc.Cas,
			Version:           4,
			SourceID:          "CBL1",
			PreviousVersions: db.HLVVersions{
				"DEF": 2,
				"GHI": 2,
			}}, *doc.HLV)
	})
}

// Starts a continuous pull replication then updates the db to trigger a close.
func TestChangesFeedExitDisconnect(t *testing.T) {

	base.SetUpTestLogging(t, base.LevelInfo, base.KeyHTTP, base.KeySync, base.KeySyncMsg, base.KeyChanges, base.KeyCache)
	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {
		var shouldChannelQueryError atomic.Bool
		rt := NewRestTester(t, &RestTesterConfig{
			LeakyBucketConfig: &base.LeakyBucketConfig{
				QueryCallback: func(ddoc, viewname string, params map[string]any) error {
					if viewname == "channels" && shouldChannelQueryError.Load() {
						return gocb.ErrTimeout
					}
					return nil
				},
				N1QLQueryCallback: func(_ context.Context, statement string, params map[string]any, consistency base.ConsistencyMode, adhoc bool) error {
					if strings.Contains(statement, "sg_channels") && shouldChannelQueryError.Load() {
						return gocb.ErrTimeout
					}
					return nil
				},
			},
		})
		defer rt.Close()
		const alice = "alice"
		rt.CreateUser(alice, []string{"*"})
		rt.CreateTestDoc("doc1")
		rt.WaitForPendingChanges()
		collection, ctx := rt.GetSingleTestDatabaseCollection()
		err := collection.FlushChannelCache(ctx)
		require.NoError(t, err)
		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt,
			&BlipTesterClientOpts{Username: alice},
		)
		defer btc.Close()
		var blipContextClosed atomic.Bool
		btcRunner.clients[btc.id].pullReplication.bt.blipContext.OnExitCallback = func() {
			blipContextClosed.Store(true)
		}

		shouldChannelQueryError.Store(true)
		btcRunner.StartPull(btc.id)

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.True(c, blipContextClosed.Load())
		}, time.Second*10, time.Millisecond*100)
	})
}

func TestBlipPushRevOnResurrection(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelDebug, base.KeyHTTP, base.KeySync, base.KeySyncMsg, base.KeyChanges, base.KeyCache, base.KeySGTest)
	btcRunner := NewBlipTesterClientRunner(t)

	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, &RestTesterConfig{
			PersistentConfig: true,
		})
		defer rt.Close()

		dbConfig := rt.NewDbConfig()
		dbConfig.AutoImport = base.Ptr(false)
		RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)
		docID := "doc1"
		rt.CreateTestDoc(docID)

		rt.PurgeDoc(docID)

		RequireStatus(t, rt.SendAdminRequest(http.MethodGet, "/{{.keyspace}}/"+docID, ""), http.StatusNotFound)

		const alice = "alice"
		rt.CreateUser(alice, nil)
		opts := &BlipTesterClientOpts{Username: "alice"}
		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, opts)
		defer btc.Close()

		btcRunner.StartPush(btc.id)
		docVersion := btcRunner.AddRev(btc.id, docID, EmptyDocVersion(), []byte(`{"resurrect":true}`))
		rt.WaitForVersion(docID, docVersion)
	})
}

func TestBlipPullConflict(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelDebug, base.KeySync, base.KeySyncMsg, base.KeySGTest)
	btcRunner := NewBlipTesterClientRunner(t)

	btcRunner.SkipSubtest[RevtreeSubtestName] = true

	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTesterPersistentConfig(t)
		defer rt.Close()

		const (
			alice   = "alice"
			cblBody = `{"actor": "cbl"}`
			sgBody  = `{"actor": "sg"}`
			docID   = "doc1"
		)
		rt.CreateUser(alice, []string{"*"})
		sgVersion := rt.PutDoc(docID, `{"actor": "sg"}`)
		rt.WaitForPendingChanges()

		opts := &BlipTesterClientOpts{
			Username: alice,
		}
		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, opts)
		defer btc.Close()

		client := btcRunner.SingleCollection(btc.id)
		preConflictCBLVersion := btcRunner.AddRev(btc.id, docID, EmptyDocVersion(), []byte(cblBody))
		require.NotEqual(t, sgVersion, preConflictCBLVersion)
		_, preConflictHLV, _ := client.GetDoc(docID)
		require.Empty(t, preConflictHLV.PreviousVersions)
		require.Empty(t, preConflictHLV.MergeVersions)

		btcRunner.StartOneshotPull(btc.id)

		// expect resolution as CBL wins (local wins)
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			body, postConflictHLV, _ := client.GetDoc(docID)
			assert.Equal(c, db.HybridLogicalVector{
				CurrentVersionCAS: 0,
				Version:           preConflictCBLVersion.CV.Value,
				SourceID:          preConflictCBLVersion.CV.SourceID,
				PreviousVersions: db.HLVVersions{
					sgVersion.CV.SourceID: sgVersion.CV.Value,
				},
			}, *postConflictHLV)
			assert.Equal(c, string(body), cblBody)
		}, time.Second*10, time.Millisecond*10)
	})
}

func TestManyChannelsRemovedOnDocUpdate(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelDebug, base.KeyHTTP, base.KeySync, base.KeySyncMsg, base.KeyChanges, base.KeyCache, base.KeySGTest)

	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, &RestTesterConfig{
			SyncFn: channels.DocChannelsSyncFunction,
		})
		defer rt.Close()

		const alice = "alice"
		docID := SafeDocumentName(t, t.Name())
		rt.CreateUser(alice, []string{"*"})
		sgVersion := rt.CreateDocNoHLV(docID, db.Body{"channels": []string{"A", "B", "C", "D", "E", "F", "G", "H", "I", "J", "K", "L", "M", "N", "O", "P", "Q", "R", "S", "T"}}).ExtractDocVersion()
		rt.WaitForPendingChanges()

		opts := &BlipTesterClientOpts{
			Username: alice,
		}
		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, opts)
		defer btc.Close()

		clientVersion := btcRunner.AddRevTreeRev(btc.id, docID, sgVersion.RevTreeID, EmptyDocVersion(), []byte(`{"channels": ["A", "B", "C", "D", "E", "F", "G", "H", "I", "J", "K", "L", "M", "N", "O", "P", "Q", "R", "S", "T"]}`))
		clientVersion = btcRunner.AddRevTreeRev(btc.id, docID, "2-abc", &clientVersion, []byte(`{"channels": ["A"]}`))

		btcRunner.StartPush(btc.id)

		rt.WaitForVersion(docID, clientVersion)

		collection, ctx := rt.GetSingleTestDatabaseCollection()
		doc, _, err := collection.GetDocWithXattrs(ctx, docID, db.DocUnmarshalNoHistory)
		require.NoError(t, err)
		if btc.UseHLV() {
			encodedHLV, err := db.LegacyRevToRevTreeEncodedVersion("2-abc")
			require.NoError(t, err)
			require.Equal(t, db.HybridLogicalVector{
				CurrentVersionCAS: doc.Cas,
				Version:           encodedHLV.Value,
				SourceID:          encodedHLV.SourceID,
			}, *doc.HLV)
		} else {
			require.Equal(t, doc.Cas, doc.HLV.CurrentVersionCAS)
			require.Equal(t, rt.GetDatabase().EncodedSourceID, doc.HLV.SourceID)
			require.Empty(t, doc.HLV.PreviousVersions)
			require.Empty(t, doc.HLV.MergeVersions)
			// Version is generated by the SG HLC, not the CAS macro.
			require.NotZero(t, doc.HLV.Version)
		}

		// assert channel removals are present in sync data
		channelRemovals := doc.SyncData.Channels
		require.Len(t, channelRemovals, 20)  // 19 removals but should also include non-removed channel "A" but just with no removal info
		require.Nil(t, channelRemovals["A"]) // channel "A" should not have removal info since it's not removed)
		for _, channel := range []string{"B", "C", "D", "E", "F", "G", "H", "I", "J", "K", "L", "M", "N", "O", "P", "Q", "R", "S", "T"} {
			channelRemovalInfo, ok := channelRemovals[channel]
			require.True(t, ok)
			require.NotNil(t, channelRemovalInfo)
			assert.Equal(t, doc.Sequence, channelRemovalInfo.Seq)
			assert.Equal(t, doc.GetRevTreeID(), channelRemovalInfo.Rev.RevTreeID)
			assert.Equal(t, doc.HLV.GetCurrentVersionString(), channelRemovalInfo.Rev.CV())
		}
	})

}

func TestPushHLVOntoLegacyRev(t *testing.T) {
	t.Skip("CBG-4909 skipping due to conflict resolution not yet implemented for CBL rev tree")

	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.SkipSubtest[RevtreeSubtestName] = true // revtree subtest not relevant to this test
	btcRunner.Run(func(t *testing.T) {
		// Steps:
		// 1. Rev 1-abc is created on SGW
		// 2. Client pulls this revision (one shot)
		// 3. Doc is mutated on SGW to get 2-abc (legacy rev only)
		// 4. Doc is updated on CBL to get 100@CBL1 (HLV)
		// 5. Client attempts to push this doc update
		rt := NewRestTester(t,
			&RestTesterConfig{
				SyncFn: channels.DocChannelsSyncFunction,
			})
		defer rt.Close()

		docID := SafeDocumentName(t, t.Name())

		const alice = "alice"
		rt.CreateUser(alice, []string{"ABC"})

		opts := &BlipTesterClientOpts{Username: alice}
		client := btcRunner.NewBlipTesterClientOptsWithRT(rt, opts)

		// create legacy doc on rt and have CBL pull it
		doc := rt.CreateDocNoHLV(docID, db.Body{"channels": []string{"ABC"}})
		btcRunner.StartOneshotPull(client.id)

		docInitVersion := doc.ExtractDocVersion()
		btcRunner.WaitForVersion(client.id, docID, docInitVersion)

		// update doc again in legacy mode on rt
		_ = rt.CreateDocNoHLV(docID, db.Body{"channels": []string{"ABC"}, "_rev": docInitVersion.RevTreeID})

		// update doc on client to have vv given to it and attempt to push it
		newVersion := btcRunner.AddRev(client.id, docID, &docInitVersion, []byte(`{"channels": ["ABC"]}`))

		btcRunner.StartPush(client.id)
		btcRunner.StartPull(client.id)

		rt.WaitForVersion(docID, newVersion)
	})
}

func TestTombstoneCount(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelDebug, base.KeyAll)
	rtConfig := RestTesterConfig{
		GuestEnabled: true,
	}
	btcRunner := NewBlipTesterClientRunner(t)

	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, &rtConfig)
		defer rt.Close()

		client := btcRunner.NewBlipTesterClientOptsWithRT(rt, nil)
		defer client.Close()

		btcRunner.StartPush(client.id)

		const docID1 = "doc1"
		docVersion := btcRunner.AddRev(client.id, docID1, EmptyDocVersion(), []byte(`{"key": "val"}`))
		rt.WaitForVersion(docID1, docVersion)

		deleteVersion := btcRunner.DeleteDoc(client.id, docID1, &docVersion)
		rt.WaitForTombstone(docID1, deleteVersion)
		assert.Equal(t, int64(1), rt.GetDatabase().DbStats.DatabaseStats.TombstoneCount.Value())

		const docID2 = "doc2"
		version := rt.CreateTestDoc(docID2)
		rt.DeleteDoc(docID2, version)
		assert.Equal(t, int64(2), rt.GetDatabase().DbStats.DatabaseStats.TombstoneCount.Value())
	})

}

func TestBlipNoRevOnCorruptHistory(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelTrace, base.KeyHTTP, base.KeySync, base.KeySyncMsg)
	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTesterPersistentConfig(t)
		defer rt.Close()

		const user = "user"
		rt.CreateUser(user, []string{"*"})
		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{
			Username: user,
		})
		defer btc.Close()

		ctx := rt.Context()
		seq, err := rt.GetDatabase().NextSequence(ctx)
		require.NoError(t, err)
		// document contains an invalid revtree
		//
		// 3-c is a child of 3-d, a revision must be one or more generations higher than it its parent, not equal
		badSyncRaw := `{
			"cas": "expand",
			"channel_set":  null,
			"channels": null,
			"channel_set_history": null,
			"history": {
				"parents": [
					3,
					0,
					-1,
					2
				],
				"revs": [
					"3-d",
					"3-c",
					"1-a",
					"2-b"
				]
			},
			"rev": "3-c",
			"sequence": {{.seq}},
			"value_crc32c": "expand"
		}`
		tmpl := template.Must(template.New("badSync").Option("missingkey=error").Parse(badSyncRaw))
		var badSyncData bytes.Buffer
		require.NoError(t, tmpl.Execute(&badSyncData, map[string]any{
			"seq": seq,
		}))

		docID := SafeDocumentName(t, t.Name())
		mutateInOptions := db.DefaultMutateInOpts()
		_, err = rt.GetSingleDataStore().WriteWithXattrs(
			ctx,
			docID,
			0,
			0,
			[]byte(`{"key":"value"}`),
			map[string][]byte{
				base.SyncXattrName: badSyncData.Bytes(),
			},
			nil,
			mutateInOptions,
		)
		require.NoError(t, err)

		rt.WaitForPendingChanges()
		expectedVersion := DocVersion{RevTreeID: "3-c"}

		btcRunner.StartOneshotPull(btc.id)
		msg := btcRunner.WaitForPullRevMessage(btc.id, docID, expectedVersion)
		require.Equal(t, db.MessageNoRev, msg.Profile())
	})
}

func TestBlipNoRevOnCorruptHistoryDelta(t *testing.T) {
	base.TestRequiresDeltaSync(t)
	base.SetUpTestLogging(t, base.LevelDebug, base.KeyHTTP, base.KeySync, base.KeySyncMsg, base.KeyCache, base.KeyCRUD, base.KeySGTest)
	btcRunner := NewBlipTesterClientRunner(t)
	// a norev message is only sent on delta sync when v2 protocol is used, otherwise the deleted flag on a changes
	// message is used
	btcRunner.RunSubprotocolV2(func(t *testing.T) {
		rt := NewRestTester(t,
			&RestTesterConfig{
				PersistentConfig: true,
				SyncFn:           channels.DocChannelsSyncFunction,
			},
		)
		defer rt.Close()

		dbConfig := rt.NewDbConfig()
		dbConfig.DeltaSync = &DeltaSyncConfig{Enabled: base.Ptr(true)}
		dbConfig.AutoImport = false
		RequireStatus(t, rt.CreateDatabase("db", dbConfig), http.StatusCreated)

		const user = "user"
		const channelA = "A"
		rt.CreateUser(user, []string{channelA})
		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{
			Username:     user,
			ClientDeltas: true,
		})
		defer btc.Close()

		ctx := rt.Context()
		docID := SafeDocumentName(t, t.Name())
		docRev1 := rt.CreateDocNoHLV(docID, db.Body{"delta": true, "channels": []string{channelA}})
		btcRunner.StartOneshotPull(btc.id)
		btcRunner.WaitForVersion(btc.id, docID, DocVersion{RevTreeID: docRev1.GetRevTreeID()})
		seq, err := rt.GetDatabase().NextSequence(ctx)
		require.NoError(t, err)
		// document contains an invalid revtree
		//
		// 3-c is a child of 3-d, a revision must be one or more generations higher than it its parent, not equal
		badSyncRaw := `{
			"cas": "expand",
			"channel_set":  [
				{
					"end": {{.rev3seq}},
					"name": "A",
					"start": {{.rev1seq}}
				}
			],
			"channels": {
				"A": {
					"rev": "{{.rev1}}",
					"seq": {{.rev3seq}}
				}
			},
			"channel_set_history": null,
			"history": {
				"parents": [
					3,
					0,
					-1,
					2
				],
				"revs": [
					"3-d",
					"3-c",
					"{{.rev1}}",
					"2-b"
				]
			},
			"rev": "3-c",
			"sequence": {{.rev3seq}},
			"value_crc32c": "expand"
		}`
		tmpl := template.Must(template.New("badSync").Option("missingkey=error").Parse(badSyncRaw))
		var badSyncData bytes.Buffer
		require.NoError(t, tmpl.Execute(&badSyncData, map[string]any{
			"rev1":    docRev1.GetRevTreeID(),
			"rev1seq": docRev1.Sequence,
			"rev3seq": seq,
		}))

		mutateInOptions := db.DefaultMutateInOpts()
		_, err = rt.GetSingleDataStore().WriteWithXattrs(
			ctx,
			docID,
			0,
			docRev1.Cas,
			[]byte(`{"key":"value"}`),
			map[string][]byte{
				base.SyncXattrName: badSyncData.Bytes(),
			},
			nil,
			mutateInOptions,
		)
		require.NoError(t, err)

		rt.WaitForPendingChanges()
		expectedVersion := DocVersion{RevTreeID: "3-c"}

		btcRunner.StartOneshotPull(btc.id)
		msg := btcRunner.WaitForPullRevMessage(btc.id, docID, expectedVersion)
		require.Equal(t, db.MessageNoRev, msg.Profile())
	})
}

func TestChannelRemovalWithSpecialCharsInName(t *testing.T) {
	if base.UnitTestUrlIsWalrus() {
		t.Skip("rosmar doesn't support escaping characters in sub doc keys")
	}
	base.SetUpTestLogging(t, base.LevelDebug, base.KeyAll)
	btcRunner := NewBlipTesterClientRunner(t)

	btcRunner.Run(func(t *testing.T) {
		// Sync function assigns each doc to "chan<doc.chan>" and grants alice access
		// via a per-doc "test.<docID>" channel, so the channels under test exercise
		// subdoc-path backtick escaping for special characters such as dots and/or
		// square brackets.
		rtConfig := RestTesterConfig{
			SyncFn: `function (doc, oldDoc) {
  var testChannel = "test." + doc._id;
  access("alice", testChannel);

  if (doc.chan && doc.chan.length > 0) {
    var testChannel2 = "chan" + doc.chan;
    channel(testChannel2);
  }}`,
		}
		rt := NewRestTester(t, &rtConfig)
		defer rt.Close()

		collection, ctx := rt.GetSingleTestDatabaseCollectionWithUser()

		const username = "alice"
		rt.CreateUser(username, nil)

		opts := &BlipTesterClientOpts{Username: username}
		client := btcRunner.NewBlipTesterClientOptsWithRT(rt, opts)
		defer client.Close()

		btcRunner.StartPush(client.id)

		// assertChannelRemoval pushes two revisions of a document so that the first
		// channel is revoked, then checks that the removal version is recorded correctly.
		assertChannelRemoval := func(docID, rev1, initialChan, rev2, updatedChan, expectedRemovedChannel string) {
			t.Helper()
			v := btcRunner.AddRevTreeRev(client.id, docID, rev1, EmptyDocVersion(), []byte(fmt.Sprintf(`{"chan": %q}`, initialChan)))
			rt.WaitForVersion(docID, v)

			v = btcRunner.AddRevTreeRev(client.id, docID, rev2, &v, []byte(fmt.Sprintf(`{"chan": %q}`, updatedChan)))
			rt.WaitForVersion(docID, v)

			xattrs, _, err := collection.GetCollectionDatastore().GetXattrs(ctx, docID, []string{base.SyncXattrName, base.VvXattrName})
			require.NoError(t, err)

			var syncData db.SyncData
			syncXattr, ok := xattrs[base.SyncXattrName]
			require.True(t, ok, "missing _sync xattr")
			require.NoError(t, base.JSONUnmarshal(syncXattr, &syncData))

			var hlv db.HybridLogicalVector
			vvXattr, ok := xattrs[base.VvXattrName]
			require.True(t, ok, "missing _vv xattr")
			require.NoError(t, base.JSONUnmarshal(vvXattr, &hlv))

			removalData, ok := syncData.Channels[expectedRemovedChannel]
			require.True(t, ok, "channel %q not found in sync data", expectedRemovedChannel)

			assert.Equal(t, hlv.Version, base.HexCasToUint64(removalData.Rev.CurrentVersion))
			assert.Equal(t, hlv.SourceID, removalData.Rev.CurrentSource)
			assert.Equal(t, syncData.RevAndVersion.RevTreeID, removalData.Rev.RevTreeID)
		}

		// Dots in channel name — path component must be backtick-escaped.
		assertChannelRemoval(
			"38839af8-7874-4e28-b369-51b265d7e6ce",
			"1-abc", "channel.test1",
			"2-abc", "channel.test2",
			"chanchannel.test1",
		)
		// Brackets with an index — e.g. "example[10]ChannelName". Brackets are CBS
		// array-index syntax in subdoc paths; the dot prefix means the component is
		// backtick-wrapped so the brackets are treated as literals.
		assertChannelRemoval(
			"bracket-index-7874-4e28-b369-51b265d7e6ce",
			"1-abc", "example[10]ChannelName",
			"2-abc", "example[11]ChannelName",
			"chanexample[10]ChannelName",
		)
		// Empty brackets — same escaping concern as above.
		assertChannelRemoval(
			"bracket-empty-7874-4e28-b369-51b265d7e6ce",
			"1-abc", "literal[]bracketchannel",
			"2-abc", "literalbothchannels",
			"chanliteral[]bracketchannel",
		)
		// Brackets with index at end of name — CBS would interpret this as an array
		// index operator if not escaped; the dot prefix ensures backtick-wrapping.
		assertChannelRemoval(
			"bracket-suffix-7874-4e28-b369-51b265d7e6ce",
			"1-abc", "exampleChannelName[10]",
			"2-abc", "exampleChannelName[11]",
			"chanexampleChannelName[10]",
		)
	})
}

// TestBlipPullReplicationUserDeleted ensures that deleting a user terminates a running BLIP pull
// replication for that user.  Unlike the HTTP _changes tests, a changes feed error here tears down the
// whole websocket connection.
func TestBlipPullReplicationUserDeleted(t *testing.T) {
	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, &RestTesterConfig{SyncFn: channels.DocChannelsSyncFunction})
		defer rt.Close()

		const (
			username = "alice"
			channel  = "chan1"
		)
		rt.CreateUser(username, []string{channel})

		client := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{Username: username})
		defer client.Close()
		btcRunner.StartPull(client.id)

		pullStats := rt.GetDatabase().DbStats.CBLReplicationPull()
		dbStats := rt.GetDatabase().DbStats.Database()

		// Replicate a doc to the client, so we know the continuous changes feed is running
		beforeDelete := rt.PutDoc("beforeDelete", `{"channels":["`+channel+`"]}`)
		btcRunner.WaitForVersion(client.id, "beforeDelete", beforeDelete)
		require.Equal(t, int64(1), pullStats.NumPullReplActiveContinuous.Value())

		// BlipTesterClient opens separate websockets for pull and push, so only one is torn down here
		replicationsBeforeDelete := dbStats.NumReplicationsActive.Value()

		rt.DeleteUser(username)

		// The changes feed ends...
		base.RequireWaitForStat(t, pullStats.NumPullReplActiveContinuous.Value, 0)
		// ...and takes the whole blip connection with it
		base.RequireWaitForStat(t, dbStats.NumReplicationsActive.Value, replicationsBeforeDelete-1)

		// A doc written in the deleted user's channel afterwards isn't replicated, and no new
		// subChanges is started
		rt.PutDoc("afterDelete", `{"channels":["`+channel+`"]}`)
		rt.WaitForPendingChanges()
		require.Equal(t, int64(0), pullStats.NumPullReplActiveContinuous.Value())
		require.Equal(t, int64(1), pullStats.NumPullReplTotalContinuous.Value())
	})
}

// TestBlipPullReplicationRolePurge ensures that purging a role revokes the role's channels from a
// running BLIP pull replication for a user who holds that role.
func TestBlipPullReplicationRolePurge(t *testing.T) {
	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, &RestTesterConfig{SyncFn: channels.DocChannelsSyncFunction})
		defer rt.Close()

		const (
			username = "alice"
			roleName = "chan1-role"
			// roleChannel is granted only via the role, userChannel is granted directly
			roleChannel = "chan1"
			userChannel = "chan2"
		)
		rt.CreateRole(roleName, []string{roleChannel})
		rt.CreateUser(username, []string{userChannel}, roleName)

		client := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{Username: username})
		defer client.Close()
		btcRunner.StartPull(client.id)

		// Prove the role grant is in effect before the purge
		beforePurge := rt.PutDoc("beforePurge", `{"channels":["`+roleChannel+`"]}`)
		btcRunner.WaitForVersion(client.id, "beforePurge", beforePurge)

		// The purge has to be notified before the writes below, otherwise the replication wakes on the
		// document notification alone and is still holding the stale channel set.
		userWaiter := rt.NewUserWaiter(username)
		RequireStatus(t, rt.SendAdminRequest(http.MethodDelete, "/{{.db}}/_role/"+roleName+"?purge=true", ""), http.StatusOK)
		db.WaitForUserWaiterChange(t, userWaiter)

		// Changes are sent in sequence order, so once afterPurgeAllowed arrives, afterPurgeRevoked would
		// already have arrived if the revoked channel were still being served.
		revoked := rt.PutDoc("afterPurgeRevoked", `{"channels":["`+roleChannel+`"]}`)
		allowed := rt.PutDoc("afterPurgeAllowed", `{"channels":["`+userChannel+`"]}`)
		btcRunner.WaitForVersion(client.id, "afterPurgeAllowed", allowed)

		_, found := btcRunner.GetVersion(client.id, "afterPurgeRevoked", revoked)
		require.False(t, found, "document in the purged role's channel was replicated to the client")
	})
}

func TestMissingBackupBodyWhenTombstoneBranchPromotedToWinningBranch(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelDebug, base.KeyCRUD, base.KeyImport, base.KeyCache, base.KeySyncMsg)

	const (
		docID                = "testDoc"
		username             = "alice"
		localBranchGen       = 16
		remoteBranchGen      = 9
		expectedWinnerGen    = remoteBranchGen + 1 // 10 - minted by resolveDocLocalWins
		expectedTombstoneGen = localBranchGen + 1  // 17 - minted by tombstoneActiveRevision
	)

	// The pulling client either opts in to replacement revs or it doesn't - the promoted tombstone
	// reaches it by a different route in each case.
	testCases := []struct {
		name                string
		sendReplacementRevs bool
	}{
		{name: "replacement rev off", sendReplacementRevs: false},
		{name: "replacement rev on", sendReplacementRevs: true},
	}

	btcRunner := NewBlipTesterClientRunner(t)
	btcRunner.SkipSubtest[VersionVectorSubtestName] = true // rev tree only test
	btcRunner.Run(func(t *testing.T) {
		for _, testCase := range testCases {
			t.Run(testCase.name, func(t *testing.T) {
				rt := NewRestTester(t, &RestTesterConfig{
					DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{
						AutoImport: false,
					}},
					SyncFn: channels.DocChannelsSyncFunction,
				})
				defer rt.Close()

				collection, ctx := rt.GetSingleTestDatabaseCollectionWithUser()

				dataStore := rt.GetSingleDataStore()
				rt.CreateUser(username, []string{"chanA"})
				client := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{
					Username: username,
				})
				defer client.Close()

				// --- the client builds the local branch and pushes it ---------------------------------------
				version := btcRunner.AddRev(client.id, docID, EmptyDocVersion(), []byte(`{"channels": ["chanA"], "test":"doc","gen":1}`))
				for gen := 2; gen <= localBranchGen; gen++ {
					version = btcRunner.AddRev(client.id, docID, &version,
						[]byte(fmt.Sprintf(`{"test":"doc","gen":%d, "channels": ["chanA"]}`, gen)))
				}
				btcRunner.StartPushWithOpts(client.id, BlipTesterPushOptions{Since: "0", Continuous: false})
				rt.WaitForVersion(docID, version)
				localGen, _ := db.ParseRevID(ctx, version.RevTreeID)
				require.Equal(t, localBranchGen, localGen)

				// --- ISGR pulls a conflicting revision, and the conflict is resolved -------------------------
				// DefaultConflictResolver sees both sides live and picks
				// the higher generation, which is the local branch - so resolveDocLocalWins runs
				//
				//  1. it rewrites the local body as a child of the REMOTE branch, making the winner at
				//      remoteGen+1;
				//   2. it then calls tombstoneActiveRevision, which tombstones the
				//      original local branch and adds that tombstone to the rev tree - no Body, no BodyKey - so nothing is
				//      ever persisted for it in the _sync xattr's history.bodymap. The generation-16 body goes to
				//      a _sync:rev: document with an old_rev_expiry_seconds TTL.
				//
				//	Driving PutExistingRevWithConflictResolution directly rather than standing up a second cluster:
				//  it is the same function an ISGR active pull calls.

				history := make([]string, 0, remoteBranchGen)
				for gen := remoteBranchGen; gen >= 1; gen-- {
					history = append(history, fmt.Sprintf("%d-%s", gen, strings.Repeat("a", 32)))
				}
				remoteLeaf := history[0]
				remoteHistory := history
				remoteDoc := &db.Document{ID: docID, RevID: remoteLeaf}
				remoteDoc.UpdateBody(db.Body{"branch": "remote", "channels": []string{"chanA"}})

				_, rawBucketDoc, _ := collection.GetDocumentWithRaw(ctx, docID, db.DocUnmarshalSync)
				opts := db.PutDocOptions{
					NewDoc:                         remoteDoc,
					RevTreeHistory:                 remoteHistory,
					NoConflicts:                    true,
					ConflictResolver:               db.NewConflictResolver(db.DefaultConflictResolver, nil),
					ForceAllowConflictingTombstone: false,
					ExistingDoc:                    rawBucketDoc,
				}
				_, _, err := collection.PutExistingRevWithConflictResolution(ctx, opts)
				require.NoError(t, err, "ISGR conflict resolution should succeed")

				// should have one active branch and one tombstone branch
				doc, err := collection.GetDocument(ctx, docID, db.DocUnmarshalAll)
				require.NoError(t, err)
				require.False(t, doc.IsDeleted(), "the live winner should beat the tombstone")
				require.Len(t, doc.History.GetLeaves(), 2)

				// The winner is created by SGW as a child of the remote branch, not the remote revision itself, so
				// it is a new revID at remoteGen+1.
				winnerRev := doc.GetRevTreeID()
				winnerGen, _ := db.ParseRevID(ctx, winnerRev)
				require.Equal(t, expectedWinnerGen, winnerGen)
				require.NotEqual(t, remoteLeaf, winnerRev, "localWins mints a new revision, it does not reuse the remote one")
				tombstoneLeaf := ""
				for _, leaf := range doc.History.GetLeaves() {
					if doc.History[leaf].Deleted {
						tombstoneLeaf = leaf
					}
				}
				require.NotEmpty(t, tombstoneLeaf, "expected a tombstoned leaf")
				require.Empty(t, doc.History[tombstoneLeaf].Body, "the tombstone should hold no inline body")
				require.Empty(t, doc.History[tombstoneLeaf].BodyKey, "the tombstone should hold no body key")
				require.False(t, doc.History[tombstoneLeaf].HasAttachments)

				tombstoneGen, _ := db.ParseRevID(ctx, tombstoneLeaf)
				require.Equal(t, expectedTombstoneGen, tombstoneGen)

				// --- old_rev_expiry_seconds elapses ---------------------------------------------------------
				// manually delete backup revs to simulate this in interest of time
				deleteBackupRevisionBodies(t, rt, docID)

				importCountBefore := rt.GetDatabase().DbStats.SharedBucketImport().ImportCount.Value()

				// --- the deletion that only a read will notice ----------------------------------------------
				require.NoError(t, dataStore.Delete(docID))

				// Evict the revision cache, so serving the document requires a read from the bucket rather than
				// being answered from cache - the situation for any document that has not been read recently.
				rt.GetDatabase().FlushRevisionCacheForTest()

				// A second client, which has never seen this document, replicates. The changes feed offers the
				// pre-delete revision (nothing has imported the deletion), the client asks for it, the read finds a
				// non-SG write and imports the deletion on demand. That import tombstones the gen-10 winner, which
				// leaves the gen-17 tombstone branch as the winner - the branch whose body is no longer available.
				client2 := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{
					Username:            username,
					sendReplacementRevs: testCase.sendReplacementRevs,
				})
				defer client2.Close()
				// Continuous, so that the tombstone written by the on-demand import is replicated once it reaches
				// the channel cache, rather than falling outside a one-shot feed that has already caught up.
				btcRunner.StartPull(client2.id)

				require.EventuallyWithT(t, func(c *assert.CollectT) {
					assert.Greater(c, rt.GetDatabase().DbStats.SharedBucketImport().ImportCount.Value(), importCountBefore,
						"waiting for the on-demand import of the deletion")
				}, 10*time.Second, 50*time.Millisecond)
				// The import must not fail on the promoted branch's missing body - recalculateSyncFnForActiveRev
				// can't run the sync function for it, but that leaves the revision channel-less rather than
				// aborting the write.
				assert.Equal(t, int64(0), rt.GetDatabase().DbStats.SharedBucketImport().ImportErrorCount.Value(),
					"the on-demand import should not fail on the missing body of the promoted tombstone")

				// The sync function couldn't be run for the promoted tombstone, so it holds no channels -
				// chanA is marked as a removal, flagged as a deletion so the pull below sends a tombstone.
				importedDoc, err := collection.GetDocument(ctx, docID, db.DocUnmarshalAll)
				require.NoError(t, err)
				require.Equal(t, tombstoneLeaf, importedDoc.GetRevTreeID(), "the tombstone branch should have been promoted")
				require.True(t, importedDoc.IsDeleted())
				chanARemoval, inChanA := importedDoc.Channels["chanA"]
				require.True(t, inChanA)
				require.NotNil(t, chanARemoval, "chanA should be marked as a removal, not left active")
				assert.True(t, chanARemoval.Deleted)

				client2Collection := btcRunner.SingleCollection(client2.id)
				tombstoneVersion := DocVersion{RevTreeID: tombstoneLeaf}

				// The requested revision is gone, so the client gets a norev for it. This holds even for a
				// client opted in to replacement revs: the replacement is the active revision, and a tombstone
				// carries no channels, so the user is not authorized for it and the lookup fails with
				// ErrForbidden. That is not specific to the promoted branch - an ordinary Sync Gateway delete
				// produces the same norev for an unavailable revision.
				//
				// 4.0.8's BlipTesterCollectionClient cannot hand back the norev message it received
				// (WaitForPullNoRevMessage arrives with CBG-5547), so the norev is asserted through the
				// stat rather than by looking up the message for winnerRev.
				base.RequireWaitForStat(t, rt.GetDatabase().DbStats.CBLReplicationPull().NoRevSendCount.Value, 1)
				assert.Equal(t, int64(0), rt.GetDatabase().DbStats.CBLReplicationPull().ReplacementRevSendCount.Value(),
					"a channel-less tombstone is never sent as a replacement rev")

				// wait for tombstone to reach client
				client2Collection.WaitForVersion(docID, tombstoneVersion)
				msg, ok := client2Collection.GetPullRevMessage(docID, tombstoneVersion)
				require.True(t, ok)
				assert.Equal(t, db.MessageRev, msg.Profile())
				assert.Equal(t, tombstoneLeaf, msg.Properties[db.RevMessageRev])
				assert.Empty(t, msg.Properties[db.RevMessageReplacedRev], "the tombstone is a mutation, not a replacement rev")
				assert.Equal(t, "1", msg.Properties[db.RevMessageDeleted])

				isTombstone, err := client2Collection.IsVersionTombstone(docID, tombstoneVersion)
				require.NoError(t, err)
				assert.True(t, isTombstone, "the client should hold the promoted branch as a tombstone")
			})
		}
	})
}

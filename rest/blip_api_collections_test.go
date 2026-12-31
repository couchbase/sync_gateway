// Copyright 2022-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

package rest

import (
	"fmt"
	"maps"
	"net/http"
	"strconv"
	"testing"

	"github.com/couchbase/go-blip"
	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/db"
	"github.com/couchbase/sync_gateway/testing/require"
)

func TestBlipGetCollections(t *testing.T) {
	ctx := base.TestCtx(t)
	base.LongRunningTest(t)

	// FIXME as part of CBG-2203 to enable subtest checkpointExistsWithErrorInNonDefaultCollection
	base.TestRequiresCollections(t)

	// checkpointIDWithError := "checkpointError"

	const defaultScopeAndCollection = "_default._default"
	rtConfig := &RestTesterConfig{GuestEnabled: true}
	btcRunner := NewBlipTesterClientRunner(t)

	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTesterMultipleCollections(t, rtConfig, 1)
		defer rt.Close()
		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{
			SkipCollectionsInitialization: true,
		})
		defer btc.Close()

		checkpointID1 := "checkpoint1"
		checkpoint1Body := db.Body{"seq": "123"}
		collection, _ := btc.rt.GetSingleTestDatabaseCollection()
		scopeAndCollection := fmt.Sprintf("%s.%s", collection.ScopeName, collection.Name)
		revID, _, err := collection.PutSpecial(ctx, db.DocTypeLocal, db.CheckpointDocIDPrefix+checkpointID1, checkpoint1Body)
		require.NoError(t, err)
		checkpoint1RevID := "0-1"
		require.Equal(t, checkpoint1RevID, revID)
		testCases := []struct {
			name        string
			requestBody db.GetCollectionsRequestBody
			resultBody  []db.Body
			errorCode   string
		}{
			{
				name: "noDocInDefaultCollection",
				requestBody: db.GetCollectionsRequestBody{
					CheckpointIDs: []string{"id"},
					Collections:   []string{defaultScopeAndCollection},
				},
				resultBody: []db.Body{nil},
				errorCode:  "",
			},
			{
				name: "mismatchedLengthOnInput",
				requestBody: db.GetCollectionsRequestBody{
					CheckpointIDs: []string{"id", "id2"},
					Collections:   []string{defaultScopeAndCollection},
				},
				resultBody: []db.Body{nil},
				errorCode:  fmt.Sprintf("%d", http.StatusBadRequest),
			},
			{
				name: "inDefaultCollection",
				requestBody: db.GetCollectionsRequestBody{
					CheckpointIDs: []string{checkpointID1},
					Collections:   []string{defaultScopeAndCollection},
				},
				resultBody: []db.Body{nil},
				errorCode:  "",
			},
			{
				name: "badScopeSpecificationEmptyString",
				// bad scope specification - empty string
				requestBody: db.GetCollectionsRequestBody{
					CheckpointIDs: []string{checkpointID1},
					Collections:   []string{""},
				},
				resultBody: []db.Body{nil},
				errorCode:  fmt.Sprintf("%d", http.StatusBadRequest),
			},
			{
				name: "presentNonDefaultCollection",
				requestBody: db.GetCollectionsRequestBody{
					CheckpointIDs: []string{checkpointID1},
					Collections:   []string{scopeAndCollection},
				},
				resultBody: []db.Body{checkpoint1Body},
				errorCode:  "",
			},
			{
				name: "unseenInNonDefaultCollection",
				requestBody: db.GetCollectionsRequestBody{
					CheckpointIDs: []string{"id"},
					Collections:   []string{scopeAndCollection},
				},
				resultBody: []db.Body{db.Body{}},
				errorCode:  "",
			},
			// {
			//	name: "checkpointExistsWithErrorInNonDefaultCollection",
			//	requestBody: db.GetCollectionsRequestBody{
			//		CheckpointIDs: []string{checkpointIDWithError},
			//		Collections:   []string{scopeAndCollection},
			//	},
			//	resultBody: []db.Body{nil},
			//	errorCode:  "",
			// },
		}

		for _, testCase := range testCases {
			rt.Run(testCase.name, func(t *testing.T) {
				getCollectionsRequest, err := db.NewGetCollectionsMessage(testCase.requestBody)
				require.NoError(t, err)

				btc.pushReplication.sendMsg(getCollectionsRequest)

				// Check that the response we got back was processed by the norev handler
				resp := getCollectionsRequest.Response()
				require.NotNil(t, resp)
				errorCode, hasErrorCode := resp.Properties[db.BlipErrorCode]
				require.Equal(t, hasErrorCode, testCase.errorCode != "", "Request returned unexpected error %+v", resp.Properties)
				require.Equal(t, errorCode, testCase.errorCode)
				if testCase.errorCode != "" {
					return
				}
				var checkpoints []db.Body
				err = resp.ReadJSONBody(&checkpoints)
				require.NoErrorf(t, err, "Actual error %+v", checkpoints)

				require.Equal(t, testCase.resultBody, checkpoints)
			})
		}
	})
}

func TestBlipReplicationNoDefaultCollection(t *testing.T) {
	ctx := base.TestCtx(t)
	base.TestRequiresCollections(t)

	rtConfig := &RestTesterConfig{
		GuestEnabled: true,
	}
	btcRunner := NewBlipTesterClientRunner(t)

	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, rtConfig)
		defer rt.Close()

		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, nil)
		defer btc.Close()
		checkpointID1 := "checkpoint1"
		checkpoint1Body := db.Body{"seq": "123"}
		collection, _ := btc.rt.GetSingleTestDatabaseCollection()
		revID, _, err := collection.PutSpecial(ctx, db.DocTypeLocal, db.CheckpointDocIDPrefix+checkpointID1, checkpoint1Body)
		require.NoError(t, err)
		checkpoint1RevID := "0-1"
		require.Equal(t, checkpoint1RevID, revID)

		subChangesRequest := blip.NewRequest()
		subChangesRequest.SetProfile(db.MessageSubChanges)

		btc.pullReplication.sendMsg(subChangesRequest)
		resp := subChangesRequest.Response()
		require.Equal(t, strconv.Itoa(http.StatusBadRequest), resp.Properties[db.BlipErrorCode])
	})
}

func TestBlipGetCollectionsAndSetCheckpoint(t *testing.T) {
	ctx := base.TestCtx(t)
	base.TestRequiresCollections(t)

	rtConfig := &RestTesterConfig{
		GuestEnabled: true,
	}
	btcRunner := NewBlipTesterClientRunner(t)

	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, rtConfig)
		defer rt.Close()

		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, nil)
		defer btc.Close()

		checkpointID1 := "checkpoint1"
		checkpoint1Body := db.Body{"seq": "123"}
		collection, _ := btc.rt.GetSingleTestDatabaseCollection()
		revID, _, err := collection.PutSpecial(ctx, db.DocTypeLocal, db.CheckpointDocIDPrefix+checkpointID1, checkpoint1Body)
		require.NoError(t, err)
		checkpoint1RevID := "0-1"
		require.Equal(t, checkpoint1RevID, revID)
		getCollectionsRequest, err := db.NewGetCollectionsMessage(db.GetCollectionsRequestBody{
			CheckpointIDs: []string{checkpointID1},
			Collections:   []string{fmt.Sprintf("%s.%s", collection.ScopeName, collection.Name)},
		})

		require.NoError(t, err)

		btc.pushReplication.sendMsg(getCollectionsRequest)

		// Check that the response we got back was processed by the GetCollections
		resp := getCollectionsRequest.Response()
		require.NotNil(t, resp)
		errorCode, hasErrorCode := resp.Properties[db.BlipErrorCode]
		require.False(t, hasErrorCode)
		require.Equal(t, errorCode, "")
		var checkpoints []db.Body
		err = resp.ReadJSONBody(&checkpoints)
		require.NoErrorf(t, err, "Actual error %+v", checkpoints)
		require.Equal(t, []db.Body{checkpoint1Body}, checkpoints)

		// make sure other functions get called

		requestGetCheckpoint := blip.NewRequest()
		requestGetCheckpoint.SetProfile(db.MessageGetCheckpoint)
		requestGetCheckpoint.Properties[db.BlipClient] = checkpointID1
		requestGetCheckpoint.Properties[db.BlipCollection] = "0"
		btc.pushReplication.sendMsg(requestGetCheckpoint)
		resp = requestGetCheckpoint.Response()
		require.NotNil(t, resp)
		errorCode, hasErrorCode = resp.Properties[db.BlipErrorCode]
		require.Equal(t, errorCode, "")
		require.False(t, hasErrorCode)
		var checkpoint db.Body
		err = resp.ReadJSONBody(&checkpoint)
		require.NoErrorf(t, err, "Actual error %+v", checkpoint)

		require.Equal(t, db.Body{"seq": "123"}, checkpoint)
	})
}

func TestCollectionsReplication(t *testing.T) {
	base.LongRunningTest(t)

	base.TestRequiresCollections(t)

	rtConfig := &RestTesterConfig{
		GuestEnabled: true,
	}
	const docID = "doc1"
	btcRunner := NewBlipTesterClientRunner(t)

	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t, rtConfig)
		defer rt.Close()

		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, nil)
		defer btc.Close()

		version := btc.rt.PutDoc(docID, `{}`)

		btc.rt.WaitForPendingChanges()
		btcRunner.StartOneshotPull(btc.id)

		btcRunner.WaitForVersion(btc.id, docID, version)
	})
}

func TestBlipReplicationMultipleCollections(t *testing.T) {
	base.LongRunningTest(t)

	rtConfig := &RestTesterConfig{
		GuestEnabled: true,
	}
	btcRunner := NewBlipTesterClientRunner(t)

	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTesterMultipleCollections(t, rtConfig, 2)
		defer rt.Close()

		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, nil)
		defer btc.Close()

		docName := "doc1"
		body := `{"foo":"bar"}`
		versions := make([]DocVersion, 0, len(btc.rt.GetKeyspaces()))
		for _, collection := range btc.rt.GetDbCollections() {
			docVersion := rt.PutDocInCollection(collection.Name, docName, `{"foo": "bar"}`)
			versions = append(versions, docVersion)
		}
		btc.rt.WaitForPendingChanges()

		// start all the clients first
		for _, collectionClient := range btc.collectionClients {
			collectionClient.StartOneshotPull()
		}

		for i, collectionClient := range btc.collectionClients {
			msg := collectionClient.WaitForVersion(docName, versions[i])
			require.Equal(t, body, string(msg))
		}

		for _, collectionClient := range btc.collectionClients {
			collectionClient.UnsubPullChanges()
		}
	})
}

func TestBlipReplicationMultipleCollectionsMismatchedDocSizes(t *testing.T) {
	base.LongRunningTest(t)

	rtConfig := &RestTesterConfig{
		GuestEnabled: true,
	}
	btcRunner := NewBlipTesterClientRunner(t)

	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTesterMultipleCollections(t, rtConfig, 2)
		defer rt.Close()

		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, nil)
		defer btc.Close()

		body := `{"foo":"bar"}`
		collectionDocIDs := make(map[string][]string)
		collectionVersions := make(map[string][]DocVersion)
		require.Len(t, btc.rt.GetKeyspaces(), 2)
		for i, collection := range btc.rt.GetDbCollections() {
			// intentionally create collections with different size replications to ensure one collection finishing won't cancel another one
			docCount := 10
			if i == 0 {
				docCount = 1
			}
			blipName := btc.rt.getCollectionsForBLIP()[i]
			for j := 0; j < docCount; j++ {
				docName := fmt.Sprintf("doc%d", j)
				version := rt.PutDocInCollection(collection.Name, docName, `{"foo": "bar"}`)

				collectionVersions[blipName] = append(collectionVersions[blipName], version)
				collectionDocIDs[blipName] = append(collectionDocIDs[blipName], docName)
			}
		}
		btc.rt.WaitForPendingChanges()

		// start all the clients first
		for _, collectionClient := range btc.collectionClients {
			collectionClient.StartOneshotPull()
		}

		for _, collectionClient := range btc.collectionClients {
			versions := collectionVersions[collectionClient.collection]
			docIDs := collectionDocIDs[collectionClient.collection]
			msg := collectionClient.WaitForVersion(docIDs[len(docIDs)-1], versions[len(versions)-1])
			require.Equal(t, body, string(msg))
		}

		for _, collectionClient := range btc.collectionClients {
			collectionClient.UnsubPullChanges()
		}
	})
}

func TestBlipRequestErrors(t *testing.T) {
	base.TestRequiresCollections(t)

	rt := NewRestTester(t, &RestTesterConfig{
		DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{
			Unsupported: &db.UnsupportedOptions{ConnectedClient: true},
		}},
	})
	defer rt.Close()
	rt.CreateUser("alice", nil)
	bt := NewBlipTesterFromSpecWithRT(rt, &BlipTesterSpec{connectingUsername: "alice"})
	defer bt.Close()

	testCases := []struct {
		name       string
		profile    string
		properties blip.Properties
		body       string
		errorCode  string
	}{
		{name: "unknown checkpoint", profile: db.MessageGetCheckpoint, properties: blip.Properties{db.BlipCollection: "0", "client": "c"}, errorCode: "404"},
		{name: "collection not an int", profile: db.MessageGetCheckpoint, properties: blip.Properties{db.BlipCollection: "a", "client": "c"}, errorCode: "400"},
		{name: "collection above range", profile: db.MessageGetCheckpoint, properties: blip.Properties{db.BlipCollection: "1", "client": "c"}, errorCode: "400"},
		{name: "collection below range", profile: db.MessageGetCheckpoint, properties: blip.Properties{db.BlipCollection: "-1", "client": "c"}, errorCode: "400"},

		{name: "proposeChanges", profile: db.MessageProposeChanges, body: `[["doc","1-a"],["doc2","2-b","1-a"]]`},
		{name: "proposeChanges empty entry", profile: db.MessageProposeChanges, body: `[[]]`, errorCode: "400"},
		{name: "proposeChanges no rev", profile: db.MessageProposeChanges, body: `[["doc"]]`, errorCode: "400"},
		{name: "proposeChanges docID type", profile: db.MessageProposeChanges, body: `[[1,"1-a"]]`, errorCode: "400"},
		{name: "proposeChanges rev type", profile: db.MessageProposeChanges, body: `[["doc",1]]`, errorCode: "400"},
		{name: "proposeChanges parent rev type", profile: db.MessageProposeChanges, body: `[["doc","2-b",1]]`, errorCode: "400"},

		{name: "changes", profile: db.MessageChanges, body: `[[1,"doc","1-a"],[2,"doc2","1-a",0]]`},
		{name: "changes empty entry", profile: db.MessageChanges, body: `[[]]`, errorCode: "400"},
		{name: "changes no rev", profile: db.MessageChanges, body: `[[1,"doc"]]`, errorCode: "400"},
		{name: "changes docID type", profile: db.MessageChanges, body: `[[1,2,"1-a"]]`, errorCode: "400"},
		{name: "changes rev type", profile: db.MessageChanges, body: `[[1,"doc",null]]`, errorCode: "400"},

		{name: "function without name", profile: db.MessageFunction, body: `{}`, errorCode: "400"},
		{name: "unknown function", profile: db.MessageFunction, properties: blip.Properties{db.QueryName: "f"}, body: `{}`, errorCode: "403"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			rq := bt.newRequest()
			rq.SetProfile(tc.profile)
			rq.Properties[db.ChangesMessageIgnoreNoConflicts] = "true"
			maps.Copy(rq.Properties, tc.properties)
			rq.SetBody([]byte(tc.body))
			bt.Send(rq)
			resp := rq.Response()
			body, err := resp.Body()
			require.NoError(t, err)
			require.Equal(t, tc.errorCode, resp.Properties["Error-Code"], "%s", body)
			if tc.errorCode != "" {
				require.Equal(t, "HTTP", resp.Properties["Error-Domain"])
			}
		})
	}
}

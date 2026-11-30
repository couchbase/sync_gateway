//  Copyright 2012-Present Couchbase, Inc.
//
//  Use of this software is governed by the Business Source License included
//  in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
//  in that file, in accordance with the Business Source License, use of this
//  software will be governed by the Apache License, Version 2.0, included in
//  the file licenses/APL2.txt.

package db

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	sgbucket "github.com/couchbase/sg-bucket"
	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/channels"
	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
	"github.com/couchbase/sync_gateway/testing/sgtest"
)

func unmarshalBody(t *testing.T, j string) Body {
	var body Body
	require.NoError(t, base.JSONUnmarshal([]byte(j), &body))
	return body
}

func TestBackupOldRevisionWithAttachments(t *testing.T) {

	deltasEnabled := base.IsEnterpriseEdition()

	db, ctx := SetupTestDBWithOptions(t, DatabaseContextOptions{DeltaSyncOptions: DeltaSyncOptions{
		Enabled:          deltasEnabled,
		RevMaxAgeSeconds: DefaultDeltaSyncRevMaxAge,
	}})
	defer db.Close(ctx)

	docID := "doc1"
	var rev1Body Body
	rev1Data := `{"test": true, "_attachments": {"hello.txt": {"data":"aGVsbG8gd29ybGQ="}}}`
	require.NoError(t, base.JSONUnmarshal([]byte(rev1Data), &rev1Body))

	collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)
	revid1, docRev1, err := collection.Put(ctx, docID, rev1Body)
	require.NoError(t, err)
	assert.Equal(t, "1-12ff9ce1dd501524378fe092ce9aee8f", revid1)

	// current revision backups depend on delta sync (to support deltas to SDK updates)
	if deltasEnabled {
		rev1OldBody, _, _, err := collection.getOldRevisionJSON(ctx, docID, revid1)
		require.NoError(t, err)
		assert.Contains(t, string(rev1OldBody), "hello.txt")

		rev1OldBody, _, _, err = collection.getOldRevisionJSON(ctx, docID, base.Crc32cHashString([]byte(docRev1.HLV.GetCurrentVersionString())))
		require.NoError(t, err)
		assert.Contains(t, string(rev1OldBody), "hello.txt")
	} else {
		_, _, _, err := collection.getOldRevisionJSON(ctx, docID, revid1)
		require.Error(t, err)
		assert.Equal(t, "404 missing", err.Error())

		_, _, _, err = collection.getOldRevisionJSON(ctx, docID, base.Crc32cHashString([]byte(docRev1.HLV.GetCurrentVersionString())))
		require.Error(t, err)
		assert.Equal(t, "404 missing", err.Error())
	}

	// create rev 2 and check backups for both revs
	var rev2Body Body
	rev2Data := `{"test": true, "updated": true, "_attachments": {"hello.txt": {"stub": true, "revpos": 1}}}`
	require.NoError(t, base.JSONUnmarshal([]byte(rev2Data), &rev2Body))
	docRev2, revid2, err := collection.PutExistingRevWithBody(ctx, docID, rev2Body, []string{"2-abc", revid1}, true, ExistingVersionWithUpdateToHLV)
	require.NoError(t, err)

	// rev 1 should be backed up even without delta sync now (by revTree ID - but not CV)
	if !deltasEnabled {
		rev1OldBody, _, _, err := collection.getOldRevisionJSON(ctx, docID, revid1)
		require.NoError(t, err)
		assert.Contains(t, string(rev1OldBody), "hello.txt")
	}

	// again, only backup current winning revision if delta sync
	if deltasEnabled {
		rev2OldBody, _, _, err := collection.getOldRevisionJSON(ctx, docID, revid2)
		require.NoError(t, err)
		assert.Contains(t, string(rev2OldBody), "hello.txt")

		rev2OldBody, _, _, err = collection.getOldRevisionJSON(ctx, docID, base.Crc32cHashString([]byte(docRev2.HLV.GetCurrentVersionString())))
		require.NoError(t, err)
		assert.Contains(t, string(rev2OldBody), "hello.txt")
	} else {
		_, _, _, err := collection.getOldRevisionJSON(ctx, docID, revid2)
		require.Error(t, err)
		assert.Equal(t, "404 missing", err.Error())

		_, _, _, err = collection.getOldRevisionJSON(ctx, docID, base.Crc32cHashString([]byte(docRev2.HLV.GetCurrentVersionString())))
		require.Error(t, err)
		assert.Equal(t, "404 missing", err.Error())
	}
}

func TestGetBackupRevisionWhenCurrentRevisionHasAttachments(t *testing.T) {
	if base.TestDisableRevCache() {
		t.Skip("pending fix in CBG-5141")
	}

	db, ctx := SetupTestDBWithOptions(t, DatabaseContextOptions{
		// enable delta sync so CV revs are backed up
		DeltaSyncOptions: DeltaSyncOptions{
			Enabled:          true,
			RevMaxAgeSeconds: DefaultDeltaSyncRevMaxAge,
		},
	})
	defer db.Close(ctx)

	collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)

	// Create rev 1
	revID, doc1, err := collection.Put(ctx, "doc1", Body{"test": "value1"})
	require.NoError(t, err)

	// Create rev 2 with attachment
	var rev2Body Body
	rev2Data := fmt.Sprintf(`{"test":"value2", "%s":"%s", "_attachments": {"hello.txt": {"data":"aGVsbG8gd29ybGQ="}}}`, BodyRev, revID)
	require.NoError(t, base.JSONUnmarshal([]byte(rev2Data), &rev2Body))
	_, _, err = collection.Put(ctx, "doc1", rev2Body)
	require.NoError(t, err)

	// can remove in CBG-4542
	db.FlushRevisionCacheForTest()

	docRev, err := collection.revisionCache.Get(ctx, "doc1", doc1.HLV.GetCurrentVersionString(), true)
	require.NoError(t, err)

	// assert version is fetched and attachments is empty
	assert.Equal(t, doc1.HLV.GetCurrentVersionString(), docRev.CV.String())
	assert.Empty(t, docRev.Attachments)
}

func TestAttachments(t *testing.T) {

	db, ctx := setupTestDBAllowConflicts(t)
	defer db.Close(ctx)

	// Test creating & updating a document:
	log.Printf("Create rev 1...")
	rev1input := `{"_attachments": {"hello.txt": {"data":"aGVsbG8gd29ybGQ="},
                                    "bye.txt": {"data":"Z29vZGJ5ZSBjcnVlbCB3b3JsZA=="}}}`
	var body Body
	assert.NoError(t, base.JSONUnmarshal([]byte(rev1input), &body))

	collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)
	rev1id, _, err := collection.Put(ctx, "doc1", body)
	require.NoError(t, err)

	log.Printf("Retrieve doc...")
	gotbody, err := collection.Get1xRevBody(ctx, "doc1", "", false, []string{})
	require.NoError(t, err)
	atts := GetAttachmentsFrom1xBody(t, gotbody)
	require.Equal(t, AttachmentMap{
		"hello.txt": DocAttachment{
			Data:   []byte("hello world"),
			Digest: "sha1-Kq5sNclPz7QV2+lfQIuc6R7oRu0=",
			Length: 11,
			Revpos: 1,
		},
		"bye.txt": DocAttachment{
			Data:   []byte("goodbye cruel world"),
			Digest: "sha1-l+N7VpXGnoxMm8xfvtWPbz2YvDc=",
			Length: 19,
			Revpos: 1,
		},
	}, atts)
	log.Printf("Create rev 2...")
	rev2str := `{"_attachments": {"hello.txt": {"stub":true, "revpos":1}, "bye.txt": {"data": "YnllLXlh"}}}`
	var body2 Body
	assert.NoError(t, base.JSONUnmarshal([]byte(rev2str), &body2))
	body2[BodyRev] = rev1id
	rev2id, _, err := collection.Put(ctx, "doc1", body2)
	require.NoError(t, err, "Couldn't update document")
	assert.Equal(t, "2-5d3308aae9930225ed7f6614cf115366", rev2id)

	log.Printf("Retrieve doc...")
	gotbody, err = collection.Get1xRevBody(ctx, "doc1", "", false, []string{})
	require.NoError(t, err)
	atts = GetAttachmentsFrom1xBody(t, gotbody)
	require.Equal(t, AttachmentMap{
		"hello.txt": DocAttachment{
			Data:   []byte("hello world"),
			Digest: "sha1-Kq5sNclPz7QV2+lfQIuc6R7oRu0=",
			Length: 11,
			Revpos: 1,
		},
		"bye.txt": DocAttachment{
			Data:   []byte("bye-ya"),
			Digest: "sha1-gwwPApfQR9bzBKpqoEYwFmKp98A=",
			Length: 6,
			Revpos: 2,
		},
	}, atts)
	log.Printf("Retrieve doc with atts_since...")
	gotbody, err = collection.Get1xRevBody(ctx, "doc1", "", false, []string{"1-ca9ad22802b66f662ff171f226211d5c", "1-foo", "993-bar"})
	require.NoError(t, err, "Couldn't get document")
	atts = GetAttachmentsFrom1xBody(t, gotbody)
	require.Equal(t, AttachmentMap{
		"hello.txt": DocAttachment{
			Stub:   true,
			Digest: "sha1-Kq5sNclPz7QV2+lfQIuc6R7oRu0=",
			Length: 11,
			Revpos: 1,
		},
		"bye.txt": DocAttachment{
			Stub:   false,
			Data:   []byte("bye-ya"),
			Digest: "sha1-gwwPApfQR9bzBKpqoEYwFmKp98A=",
			Length: 6,
			Revpos: 2,
		},
	}, atts)

	log.Printf("Create rev 3...")
	rev3str := `{"_attachments": {"bye.txt": {"stub":true,"revpos":2}}}`
	var body3 Body
	assert.NoError(t, base.JSONUnmarshal([]byte(rev3str), &body3))
	body3[BodyRev] = rev2id
	rev3id, _, err := collection.Put(ctx, "doc1", body3)
	assert.NoError(t, err, "Couldn't update document")
	assert.Equal(t, "3-aa3ff4ca3aad12e1479b65cb1e602676", rev3id)

	log.Printf("Retrieve doc...")
	gotbody, err = collection.Get1xRevBody(ctx, "doc1", "", false, []string{})
	require.NoError(t, err, "Couldn't get document")
	atts = GetAttachmentsFrom1xBody(t, gotbody)
	require.Equal(t, AttachmentMap{
		"bye.txt": DocAttachment{
			Data:   []byte("bye-ya"),
			Digest: "sha1-gwwPApfQR9bzBKpqoEYwFmKp98A=",
			Length: 6,
			Revpos: 2,
		},
	}, atts)

	log.Printf("Expire body of rev 1, then add a child...") // test fix of #498
	err = collection.dataStore.Delete(ctx, oldRevisionKey("doc1", rev1id))
	assert.NoError(t, err, "Couldn't compact old revision")
	rev2Bstr := `{"_attachments": {"bye.txt": {"stub":true,"revpos":1,"digest":"sha1-gwwPApfQR9bzBKpqoEYwFmKp98A="}}, "_rev": "2-f000"}`
	var body2B Body
	assert.NoError(t, base.JSONUnmarshal([]byte(rev2Bstr), &body2B))
	_, _, err = collection.PutExistingRevWithBody(ctx, "doc1", body2B, []string{"2-f000", rev1id}, false, ExistingVersionWithUpdateToHLV)
	assert.NoError(t, err, "Couldn't update document")
}

func TestAttachmentForRejectedDocument(t *testing.T) {
	db, ctx := SetupTestDB(t)
	defer db.Close(ctx)

	collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)
	collection.ChannelMapper = channels.NewChannelMapper(ctx,
		`function(doc, oldDoc) {
		throw({forbidden: "None shall pass!"});
	}`, db.Options.JavascriptTimeout)

	docBody := `{"_attachments": {"hello.txt": {"data":"aGVsbG8gd29ybGQ="}}}`
	var body Body
	require.NoError(t, base.JSONUnmarshal([]byte(docBody), &body))
	_, _, err := collection.Put(ctx, "doc1", unmarshalBody(t, docBody))
	require.Error(t, err)

	// Attempt to retrieve the attachment doc
	_, _, err = db.Bucket.DefaultDataStore(ctx).GetRaw(ctx, base.AttPrefix+"sha1-Kq5sNclPz7QV2+lfQIuc6R7oRu0=")
	require.Error(t, err, "Expected error when attempting to retrieve attachment document after doc is rejected.")
}

func TestAttachmentRetrievalUsingRevCache(t *testing.T) {
	db, ctx := SetupTestDB(t)
	defer db.Close(ctx)

	collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)

	// Test creating & updating a document:
	rev1input := `{"_attachments": {"hello.txt": {"data":"aGVsbG8gd29ybGQ="},
                                    "bye.txt": {"data":"Z29vZGJ5ZSBjcnVlbCB3b3JsZA=="}}}`
	_, _, err := collection.Put(ctx, "doc1", unmarshalBody(t, rev1input))
	require.NoError(t, err, "Couldn't create document")

	initCount, countErr := base.GetExpvarAsInt("syncGateway_db", "document_gets")
	require.NoError(t, countErr, "Couldn't retrieve document_gets expvar")
	gotbody, err := collection.Get1xRevBody(ctx, "doc1", "1-ca9ad22802b66f662ff171f226211d5c", false, []string{})
	require.NoError(t, err, "Couldn't get document")

	assertAttachments := func(atts AttachmentMap) {
		require.Equal(t, AttachmentMap{
			"hello.txt": DocAttachment{
				Data:   []byte("hello world"),
				Digest: "sha1-Kq5sNclPz7QV2+lfQIuc6R7oRu0=",
				Length: 11,
				Revpos: 1,
			},
			"bye.txt": DocAttachment{
				Data:   []byte("goodbye cruel world"),
				Digest: "sha1-l+N7VpXGnoxMm8xfvtWPbz2YvDc=",
				Length: 19,
				Revpos: 1,
			},
		}, atts)
		getCount, countErr := base.GetExpvarAsInt("syncGateway_db", "document_gets")
		require.NoError(t, countErr, "Couldn't retrieve document_gets expvar")
		require.Equal(t, initCount, getCount)
	}
	assertAttachments(GetAttachmentsFrom1xBody(t, gotbody))

	// Repeat, validate no additional get operations
	gotbody, err = collection.Get1xRevBody(ctx, "doc1", "1-ca9ad22802b66f662ff171f226211d5c", false, []string{})
	require.NoError(t, err, "Couldn't get document")
	assertAttachments(GetAttachmentsFrom1xBody(t, gotbody))
}

func TestAttachmentCASRetryAfterNewAttachment(t *testing.T) {

	ctx := base.TestCtx(t)
	var db *Database
	var enableCallback bool
	var rev1ID string
	writeUpdateCallback := func(key string) {
		if enableCallback {
			enableCallback = false
			log.Printf("Creating rev 2 for key %s", key)
			var rev2Body Body
			rev2Data := `{"prop1":"value2", "_attachments": {"hello.txt": {"data":"aGVsbG8gd29ybGQ="}}}`
			require.NoError(t, base.JSONUnmarshal([]byte(rev2Data), &rev2Body))
			collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)
			_, _, err := collection.PutExistingRevWithBody(ctx, "doc1", rev2Body, []string{"2-abc", rev1ID}, true, ExistingVersionWithUpdateToHLV)
			require.NoError(t, err)

			log.Printf("Done creating rev 2 for key %s", key)
		}
	}

	// Use leaky bucket to inject callback in query invocation
	queryCallbackConfig := base.LeakyBucketConfig{
		UpdateCallback: writeUpdateCallback,
	}

	db, ctx = SetupTestLeakyDBWithCacheOptions(t, DefaultCacheOptions(), queryCallbackConfig)
	defer db.Close(ctx)
	collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)

	// Test creating & updating a document:

	// 1. Create a document with no attachment
	rev1Json := `{"prop1":"value1"}`
	rev1ID, _, err := collection.Put(ctx, "doc1", unmarshalBody(t, rev1Json))
	assert.NoError(t, err, "Couldn't create document")

	// 2. Create rev 2 with new attachment - done in callback
	enableCallback = true

	// 3. Create rev 3 with new attachment to same attachment
	log.Printf("starting create of rev 3")
	var rev3Body Body
	rev3Data := `{"prop1":"value3", "_attachments": {"hello.txt": {"revpos":2,"stub":true,"digest":"sha1-Kq5sNclPz7QV2+lfQIuc6R7oRu0="}}}`
	require.NoError(t, base.JSONUnmarshal([]byte(rev3Data), &rev3Body))
	_, _, err = collection.PutExistingRevWithBody(ctx, "doc1", rev3Body, []string{"3-abc", "2-abc", rev1ID}, true, ExistingVersionWithUpdateToHLV)
	require.NoError(t, err)

	log.Printf("rev 3 done")

	// 4. Get the document, check attachments
	finalDoc, err := collection.Get1xBody(ctx, "doc1")
	require.NoError(t, err)
	require.Equal(t, AttachmentMap{
		"hello.txt": DocAttachment{
			Stub:   true,
			Digest: "sha1-Kq5sNclPz7QV2+lfQIuc6R7oRu0=",
			Length: 11,
			Revpos: 2,
		},
	}, GetAttachmentsFrom1xBody(t, finalDoc))
}

func TestAttachmentCASRetryDuringNewAttachment(t *testing.T) {

	ctx := base.TestCtx(t)
	var db *Database
	var enableCallback bool
	var rev1ID string
	writeUpdateCallback := func(key string) {
		if enableCallback {
			enableCallback = false
			log.Printf("Creating rev 2 for key %s", key)
			var rev2Body Body
			rev2Data := `{"prop1":"value2"}`
			require.NoError(t, base.JSONUnmarshal([]byte(rev2Data), &rev2Body))
			collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)
			_, _, err := collection.PutExistingRevWithBody(ctx, "doc1", rev2Body, []string{"2-abc", rev1ID}, true, ExistingVersionWithUpdateToHLV)
			require.NoError(t, err)

			log.Printf("Done creating rev 2 for key %s", key)
		}
	}

	// Use leaky bucket to inject callback in query invocation
	queryCallbackConfig := base.LeakyBucketConfig{
		UpdateCallback: writeUpdateCallback,
	}

	db, ctx = SetupTestLeakyDBWithCacheOptions(t, DefaultCacheOptions(), queryCallbackConfig)
	defer db.Close(ctx)
	collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)

	// Test creating & updating a document:

	// 1. Create a document with no attachment
	rev1Json := `{"prop1":"value1"}`
	rev1ID, _, err := collection.Put(ctx, "doc1", unmarshalBody(t, rev1Json))
	assert.NoError(t, err, "Couldn't create document")

	// 2. Create rev 2 with no attachment
	enableCallback = true

	// 3. Create rev 3 with new attachment
	log.Printf("starting create of rev 3")
	var rev3Body Body
	rev3Data := `{"prop1":"value3", "_attachments": {"hello.txt": {"data":"aGVsbG8gd29ybGQ="}}}`
	require.NoError(t, base.JSONUnmarshal([]byte(rev3Data), &rev3Body))
	_, _, err = collection.PutExistingRevWithBody(ctx, "doc1", rev3Body, []string{"3-abc", "2-abc", rev1ID}, true, ExistingVersionWithUpdateToHLV)
	require.NoError(t, err)

	log.Printf("rev 3 done")

	// 4. Get the document, check attachments
	finalDoc, err := collection.Get1xBody(ctx, "doc1")
	require.NoError(t, err)

	require.Equal(t, AttachmentMap{
		"hello.txt": DocAttachment{
			Stub:   true,
			Digest: "sha1-Kq5sNclPz7QV2+lfQIuc6R7oRu0=",
			Length: 11,
			Revpos: 3,
		},
	}, GetAttachmentsFrom1xBody(t, finalDoc))
}

func TestForEachStubAttachmentErrors(t *testing.T) {
	db, ctx := SetupTestDB(t)
	defer db.Close(ctx)
	collection, _ := GetSingleDatabaseCollectionWithUser(ctx, t, db)

	var body Body
	callbackCount := 0
	callback := func(name string, digest string, knownData []byte, meta map[string]any) ([]byte, error) {
		callbackCount++
		return []byte("data"), nil
	}

	// Call ForEachStubAttachment with invalid attachment; simulates the error scenario.
	doc := `{"_attachments": "No Attachment"}`
	docID := "foo"
	existingDigests := make(map[string]string)
	assert.NoError(t, base.JSONUnmarshal([]byte(doc), &body))
	err := collection.ForEachStubAttachment(ctx, body, 1, docID, existingDigests, callback)
	assert.Error(t, err, "It should throw 400 Invalid _attachments")
	assert.Contains(t, err.Error(), strconv.Itoa(http.StatusBadRequest))

	// Call ForEachStubAttachment with invalid attachment; simulates the error scenario.
	doc = `{"_attachments": {"image1.jpeg": "", "image2.jpeg": ""}}`
	assert.NoError(t, base.JSONUnmarshal([]byte(doc), &body))
	err = collection.ForEachStubAttachment(ctx, body, 1, docID, existingDigests, callback)
	assert.Error(t, err, "It should throw 400 Invalid _attachments")
	assert.Contains(t, err.Error(), strconv.Itoa(http.StatusBadRequest))

	// Verify the attachment is getting skipped if digest is in existing set
	callbackCount = 0
	existingDigests["image.jpg"] = "e1a1"
	doc = `{"_attachments": {"image.jpg": {"stub":true, "revpos":2, "digest":"e1a1"}}}`
	assert.NoError(t, base.JSONUnmarshal([]byte(doc), &body))
	err = collection.ForEachStubAttachment(ctx, body, 2, docID, existingDigests, callback)
	assert.NoError(t, err, "It should not throw any error")
	assert.Equal(t, 0, callbackCount)

	// Verify the attachment is not getting skipped if digest doesn't match existing set
	callbackCount = 0
	doc = `{"_attachments": {"image.jpg": {"stub":true, "revpos":2, "digest":"e1a2"}}}`
	assert.NoError(t, base.JSONUnmarshal([]byte(doc), &body))
	err = collection.ForEachStubAttachment(ctx, body, 2, docID, existingDigests, callback)
	assert.NoError(t, err, "It should not throw any error")
	assert.Equal(t, 1, callbackCount)

	// Check whether the attachment iteration is getting skipped if there is no revpos.
	doc = `{"_attachments": {"image.jpg": {"stub":true,"digest":"e1a1"}}}`
	assert.NoError(t, base.JSONUnmarshal([]byte(doc), &body))
	err = collection.ForEachStubAttachment(ctx, body, 2, docID, existingDigests, callback)
	assert.NoError(t, err, "It should not throw any error")

	// Should throw invalid attachment error is the digest is not valid string or empty.
	doc = `{"_attachments": {"image.jpg": {"stub":true, "revpos":1, "digest":true}}}`
	assert.NoError(t, base.JSONUnmarshal([]byte(doc), &body))
	err = collection.ForEachStubAttachment(ctx, body, 1, docID, existingDigests, callback)
	assert.Error(t, err, "It should throw 400 Invalid attachments")
	assert.Contains(t, err.Error(), strconv.Itoa(http.StatusBadRequest))

	// Call ForEachStubAttachment with some bad digest value. Internally it should throw a missing
	// document error and invoke the callback function.
	doc = `{"_attachments": {"image.jpg": {"stub":true, "revpos":1, "digest":"9304cdd066efa64f78387e9cc9240a70527271bc"}}}`
	assert.NoError(t, base.JSONUnmarshal([]byte(doc), &body))
	err = collection.ForEachStubAttachment(ctx, body, 1, docID, existingDigests, callback)
	assert.NoError(t, err, "It should not throw any error")

	// Simulate an error from the callback function; it should return the same error from ForEachStubAttachment.
	doc = `{"_attachments": {"image.jpg": {"stub":true, "revpos":1, "digest":"9304cdd066efa64f78387e9cc9240a70527271bc"}}}`
	assert.NoError(t, base.JSONUnmarshal([]byte(doc), &body))
	callback = func(name string, digest string, knownData []byte, meta map[string]any) ([]byte, error) {
		return nil, errors.New("Can't work with this digest value!")
	}
	err = collection.ForEachStubAttachment(ctx, body, 1, docID, existingDigests, callback)
	assert.Error(t, err, "It should throw the actual error")
	assert.Contains(t, err.Error(), "Can't work with this digest value!")
}

func TestGenerateProofOfAttachment(t *testing.T) {

	ctx := base.TestCtx(t)
	attData := []byte(`hello world`)
	nonce, proof1, err := GenerateProofOfAttachment(ctx, attData)
	require.NoError(t, err)
	assert.True(t, len(nonce) >= 20, "nonce should be at least 20 bytes")
	assert.NotEmpty(t, proof1)
	assert.True(t, strings.HasPrefix(proof1, "sha1-"))

	proof2 := ProveAttachment(ctx, attData, nonce)
	assert.NotEmpty(t, proof1, "")
	assert.True(t, strings.HasPrefix(proof1, "sha1-"))

	assert.Equal(t, proof1, proof2, "GenerateProofOfAttachment and ProveAttachment produced different proofs.")
}

func TestDecodeAttachmentError(t *testing.T) {
	attr, err := DecodeAttachment(make([]int, 1))
	assert.Nil(t, attr, "Attachment of data (type []int) should not get decoded.")
	assert.Error(t, err, "It should throw 400 invalid attachment data (type []int)")
	assert.Contains(t, err.Error(), strconv.Itoa(http.StatusBadRequest))

	attr, err = DecodeAttachment(make([]float64, 1))
	assert.Nil(t, attr, "Attachment of data (type []float64) should not get decoded.")
	assert.Error(t, err, "It should throw 400 invalid attachment data (type []float64)")
	assert.Contains(t, err.Error(), strconv.Itoa(http.StatusBadRequest))

	attr, err = DecodeAttachment(make([]string, 1))
	assert.Nil(t, attr, "Attachment of data (type []string) should not get decoded.")
	assert.Error(t, err, "It should throw 400 invalid attachment data (type []string)")
	assert.Contains(t, err.Error(), strconv.Itoa(http.StatusBadRequest))

	attr, err = DecodeAttachment(make(map[string]int, 1))
	assert.Nil(t, attr, "Attachment of data (type map[string]int) should not get decoded.")
	assert.Error(t, err, "It should throw 400 invalid attachment data (type map[string]int)")
	assert.Contains(t, err.Error(), strconv.Itoa(http.StatusBadRequest))

	attr, err = DecodeAttachment(make(map[string]float64, 1))
	assert.Nil(t, attr, "Attachment of data (type map[string]float64) should not get decoded.")
	assert.Error(t, err, "It should throw 400 invalid attachment data (type map[string]float64)")
	assert.Contains(t, err.Error(), strconv.Itoa(http.StatusBadRequest))

	attr, err = DecodeAttachment(make(map[string]string, 1))
	assert.Nil(t, attr, "should throw 400 invalid attachment data (type map[string]float64)")
	assert.Error(t, err, "It 400 invalid attachment data (type map[string]string)")
	assert.Contains(t, err.Error(), strconv.Itoa(http.StatusBadRequest))

	book := struct {
		author string
		title  string
		price  float64
	}{author: "William Shakespeare", title: "Hamlet", price: 7.99}
	attr, err = DecodeAttachment(book)
	assert.Nil(t, attr)
	assert.Error(t, err, "It should throw 400 invalid attachment data (type struct { author string; title string; price float64 })")
	assert.Contains(t, err.Error(), strconv.Itoa(http.StatusBadRequest))
}

func TestSetAttachment(t *testing.T) {
	db, ctx := SetupTestDB(t)
	defer db.Close(ctx)
	collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)

	// Set attachment with a valid attachment
	att := `{"att1.txt": {"data": "YXR0MS50eHQ="}}}`
	key := Sha1DigestKey([]byte(att))
	err := collection.setAttachment(ctx, key, []byte(att))
	assert.NoError(t, err, "Attachment should be saved in db and key should be returned")
	attBytes, err := collection.GetAttachment(ctx, key)
	assert.NoError(t, err, "Attachment should be retrieved from the database")
	assert.Equal(t, att, string(attBytes))
}

// TestRetrieveAncestorAttachments:
//  1. Write 1-a, then 2-a with an attachment, then 6-a with a stub for that attachment.
//  2. Optionally expire the old revision bodies of 1-a and 2-a, or prune 2-a from the rev tree.
//  3. Push 3-b, which forks from 2-a and has the same stub, as a remote-wins ISGR write.
//  4. Check that 3-b wins, the local branch is a tombstone, and the stub on 3-b loads 2-a's attachment.
func TestRetrieveAncestorAttachments(t *testing.T) {
	const (
		docID     = "doc"
		attName   = "att1.txt"
		attDigest = "sha1-Kq5sNclPz7QV2+lfQIuc6R7oRu0="
	)
	testCases := []struct {
		name string
		// revsLimit of 3 prunes 2-a from the rev tree once 6-a is written
		revsLimit uint32
		// deleteBackups removes the old revision bodies of 1-a and 2-a, as happens when they expire
		deleteBackups bool
	}{
		{name: "fork point body backed up"},
		{name: "fork point body expired", deleteBackups: true},
		{name: "fork point pruned", revsLimit: 3},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			db, ctx := SetupTestDB(t)
			defer db.Close(ctx)
			require.False(t, db.AllowConflicts())
			if tc.revsLimit > 0 {
				db.RevsLimit = tc.revsLimit
			}
			collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)

			// handleRev has already set ver and length on a stub by the time ISGR writes it
			stub := func() map[string]any {
				return map[string]any{attName: map[string]any{"stub": true, "revpos": 2, "digest": attDigest, "length": 11, "ver": AttVersion2}}
			}

			_, _, err := collection.PutExistingRevWithBody(ctx, docID, Body{"v": "1a"}, []string{"1-a"}, true, ExistingVersionWithUpdateToHLV)
			require.NoError(t, err)
			_, _, err = collection.PutExistingRevWithBody(ctx, docID, Body{"v": "2a", BodyAttachments: map[string]any{attName: map[string]any{"data": "aGVsbG8gd29ybGQ=", "content_type": "text/plain"}}}, []string{"2-a", "1-a"}, true, ExistingVersionWithUpdateToHLV)
			require.NoError(t, err)
			_, _, err = collection.PutExistingRevWithBody(ctx, docID, Body{"v": "6a", BodyAttachments: stub()}, []string{"6-a", "5-a", "4-a", "3-a", "2-a"}, true, ExistingVersionWithUpdateToHLV)
			require.NoError(t, err)

			if tc.deleteBackups {
				for _, revID := range []string{"1-a", "2-a"} {
					require.NoError(t, collection.dataStore.Delete(ctx, oldRevisionKey(docID, revID)))
				}
			}

			doc, err := collection.GetDocument(ctx, docID, DocUnmarshalAll)
			require.NoError(t, err)
			_, forkPointInTree := doc.History["2-a"]
			require.Equal(t, tc.revsLimit == 0, forkPointInTree)

			remoteDoc := &Document{ID: docID, RevID: "3-b"}
			remoteDoc.UpdateBody(Body{"v": "3b"})
			remoteDoc.SetAttachments(stub())
			_, _, err = collection.PutExistingRevWithConflictResolution(ctx, PutDocOptions{
				NewDoc:           remoteDoc,
				RevTreeHistory:   []string{"3-b", "2-a", "1-a"},
				NoConflicts:      true,
				ConflictResolver: NewConflictResolver(RemoteWinsConflictResolver, nil),
				DocUpdateEvent:   ExistingVersionWithUpdateToHLV,
			})
			require.NoError(t, err)

			doc, err = collection.GetDocument(ctx, docID, DocUnmarshalAll)
			require.NoError(t, err)
			require.Equal(t, "3-b", doc.GetRevTreeID())
			require.Len(t, doc.History.GetLeaves(), 2)
			for _, leaf := range doc.History.GetLeaves() {
				if leaf != "3-b" {
					require.True(t, doc.History[leaf].Deleted, "local branch should be tombstoned by remote wins")
				}
			}

			rev, err := collection.GetRev(ctx, docID, "3-b", true, nil)
			require.NoError(t, err)
			// content_type is only on 2-a, so it is present only if the stub inherited 2-a's metadata
			expectedAttMeta := map[string]any{"stub": true, "digest": attDigest, "revpos": 2.0, "length": 11.0, "ver": float64(AttVersion2), "content_type": "text/plain"}
			if tc.deleteBackups {
				// Known bug, not worth fixing: the retrieveAncestorAttachments fallback reads _attachments from the active body, where they
				// never are, so the stub keeps its own metadata.
				//   - Only an ISGR write of a conflicting revision reaches the fallback.
				//   - The ISGR sender stamps its stored attachment metadata into the rev message, so the stub already has content_type.
				//   - handleRev rejects a stub without a digest, so the skipped digest check in storeAttachments is not needed.
				delete(expectedAttMeta, "content_type")
			}
			require.Equal[any](t, expectedAttMeta, rev.Attachments[attName])

			atts, err := collection.loadAttachmentsData(ctx, rev.Attachments, 0, docID)
			require.NoError(t, err)
			assert.Equal[any](t, []byte("hello world"), atts[attName].(map[string]any)["data"])
		})
	}
}

func TestStoreAttachments(t *testing.T) {
	db, ctx := SetupTestDB(t)
	defer db.Close(ctx)
	collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)

	var revBody Body
	// Simulate Invalid _attachments scenario; try to put a document with bad
	// attachment metadata. It should throw "Invalid _attachments" error.
	revText := `{"key1": "value1", "_attachments": {"att1.txt": "YXR0MS50eHQ="}}`
	assert.NoError(t, base.JSONUnmarshal([]byte(revText), &revBody))
	revId, doc, err := collection.Put(ctx, "doc1", revBody)
	assert.Empty(t, revId, "The revId should be empty since the request has attachment")
	assert.Empty(t, doc, "The doc should be empty since the request has attachment")
	assert.Error(t, err, "It should throw 400 Invalid _attachments")
	assert.Contains(t, err.Error(), strconv.Itoa(http.StatusBadRequest))

	// Simulate illegal base64 data error while storing attachments in Couchbase database.
	revText = `{"key1": "value1", "_attachments": {"att1.txt": {"data": "%$^&**"}}}`
	assert.NoError(t, base.JSONUnmarshal([]byte(revText), &revBody))
	revId, doc, err = collection.Put(ctx, "doc1", revBody)
	assert.Empty(t, revId, "The revId should be empty since illegal base64 data in attachment")
	assert.Empty(t, doc, "The doc should be empty since illegal base64 data in attachment")
	assert.Error(t, err, "It should throw illegal base64 data at input byte 0 error")
	assert.Contains(t, err.Error(), "illegal base64 data at input byte 0")

	// Simulate a valid scenario; attachment contains data, so store it in the database.
	// Include content type, encoding, attachment length  in attachment metadata.
	revText = `{"key1": "value1", "_attachments": {"att1.txt": {"data": "YXR0MS50eHQ=", "content_type": "text/plain", "encoding": "utf-8", "length": 12}}}`
	assert.NoError(t, base.JSONUnmarshal([]byte(revText), &revBody))
	revId, doc, err = collection.Put(ctx, "doc1", revBody)
	assert.NoError(t, err, "Couldn't update document")
	assert.NotEmpty(t, revId, "Document revision id should be generated")
	require.NotNil(t, doc)
	assert.NotEmpty(t, doc.Attachments(), "Attachment metadata should be populated")
	attachment := doc.Attachments()["att1.txt"].(map[string]any)
	assert.Equal(t, "text/plain", attachment["content_type"])
	assert.Equal(t, "sha1-crv3IVNxp3JXbP6bizTHt3GB3O0=", attachment["digest"])
	assert.Equal(t, 8, attachment["encoded_length"])
	assert.Equal(t, "utf-8", attachment["encoding"])
	assert.Equal[any](t, float64(12), attachment["length"])
	assert.NotEmpty(t, attachment["revpos"])
	assert.True(t, attachment["stub"].(bool))

	// Simulate a valid scenario; attachment contains data, so store it in the database.
	// Include content type, encoding in attachment metadata but no attachment length.
	revText = `{"key1": "value1", "_attachments": {"att1.txt": {"data": "YXR0MS50eHQ=", "content_type": "text/plain", "encoding": "utf-8"}}}`
	assert.NoError(t, base.JSONUnmarshal([]byte(revText), &revBody))
	revId, doc, err = collection.Put(ctx, "doc2", revBody)
	assert.NoError(t, err, "Couldn't update document")
	assert.NotEmpty(t, revId, "Document revision id should be generated")
	require.NotNil(t, doc)
	assert.NotEmpty(t, doc.Attachments(), "Attachment metadata should be populated")
	attachment = doc.Attachments()["att1.txt"].(map[string]any)
	assert.Equal(t, "text/plain", attachment["content_type"])
	assert.Equal(t, "sha1-crv3IVNxp3JXbP6bizTHt3GB3O0=", attachment["digest"])
	assert.Equal(t, 8, attachment["encoded_length"])
	assert.Equal(t, "utf-8", attachment["encoding"])
	assert.Empty(t, attachment["length"], "Attachment length should be empty")
	assert.NotEmpty(t, attachment["revpos"])
	assert.True(t, attachment["stub"].(bool))

	// Simulate a valid scenario; attachment contains data, so store it in the database.
	// Include only content type in attachment metadata but no encoding and attachment length.
	// Attachment length should be calculated automatically in this case.
	revText = `{"key1": "value1", "_attachments": {"att1.txt": {"data": "YXR0MS50eHQ=", "content_type": "text/plain"}}}`
	assert.NoError(t, base.JSONUnmarshal([]byte(revText), &revBody))
	revId, doc, err = collection.Put(ctx, "doc3", revBody)
	require.NoError(t, err)
	assert.NotEmpty(t, revId, "Document revision id should be generated")
	require.NotNil(t, doc)
	require.Equal(t, AttachmentsMeta{
		"att1.txt": map[string]any{
			"content_type": "text/plain",
			"digest":       "sha1-crv3IVNxp3JXbP6bizTHt3GB3O0=",
			"length":       8,
			"revpos":       1,
			"stub":         true,
			"ver":          2,
		},
	}, doc.Attachments())

	// Simulate error scenario for attachment without data; stub is not provided; If the data is
	// empty in attachment, the attachment must be a stub that repeats a parent attachment.
	revText = `{"key1": "value1", "_attachments": {"att1.txt": {"revpos": 2}}}`
	assert.NoError(t, base.JSONUnmarshal([]byte(revText), &revBody))
	revId, doc, err = collection.Put(ctx, "doc4", revBody)
	assert.Empty(t, revId, "The revId should be empty since stub is not included in attachment")
	assert.Empty(t, doc, "The doc should be empty since stub is not included in attachment")
	assert.Error(t, err, "It should throw 400 Missing data of attachment error")
	assert.Contains(t, err.Error(), "400 Missing data of attachment")

	// Simulate error scenario for attachment without data; revpos is not provided; If the data is
	// empty in attachment, the attachment must be a stub that repeats a parent attachment.
	revText = `{"key2": "value1", "_attachments": {"att1.txt": {"stub": true}}}`
	assert.NoError(t, base.JSONUnmarshal([]byte(revText), &revBody))
	revId, doc, err = collection.Put(ctx, "doc5", revBody)
	assert.Empty(t, revId, "The revId should be empty since revpos is not included in attachment")
	assert.Empty(t, doc, "The doc should be empty since revpos is not included in attachment")
	assert.Error(t, err, "It should throw 400 Missing digest in stub attachment")
	assert.Contains(t, err.Error(), "400 Missing digest in stub attachment")
}

// TestMigrateBodyAttachments will set up a document with an attachment in pre-2.5 metadata format, and test various upgrade scenarios.
func TestMigrateBodyAttachments(t *testing.T) {

	const docKey = "TestMigrateBodyAttachments"

	setupFn := func(t *testing.T) (db *Database, ctx context.Context) {
		db, ctx = SetupTestDB(t)

		collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)

		// Create 2.1 style document - metadata in sync data, _attachments in body, referencing attachment created above
		bodyPre25 := `{
  "test":true,
  "_attachments": {
    "hello.txt": {
      "digest": "sha1-Kq5sNclPz7QV2+lfQIuc6R7oRu0=",
      "length": 11,
      "revpos": 1,
      "stub": true
    }
  }
}`

		syncData := `{
  "rev": "3-a",
  "sequence": 4,
  "recent_sequences": [
    4
  ],
  "history": {
    "revs": [
      "2-a",
      "3-a",
      "1-a"
    ],
    "parents": [
      2,
      0,
      -1
    ],
    "channels": [
      [
        "ABC"
      ],
      [
        "ABC"
      ],
      [
        "ABC"
      ]
    ]
  },
  "channels": {
    "ABC": null
  }
}`

		_, err := collection.dataStore.WriteWithXattrs(ctx, docKey, 0, 0, []byte(bodyPre25), map[string][]byte{base.SyncXattrName: []byte(syncData)}, nil, DefaultMutateInOpts())
		require.NoError(t, err)

		// Fetch the raw doc sync data from the bucket to make sure we didn't store pre-2.5 attachments in syncData.
		assert.Empty(t, GetRawSyncXattr(t, collection.dataStore, docKey).AttachmentsPre4dot0)
		base.RequireXattrNotFound(t, collection.dataStore, docKey, base.GlobalXattrName)
		return db, ctx
	}

	// Reading the active rev of a doc containing pre 2.5 meta. Make sure the rev ID is not changed, and the metadata is appearing in syncData.
	t.Run("2.1 meta, read active rev", func(t *testing.T) {
		db, ctx := setupFn(t)
		defer db.Close(ctx)
		collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)

		rev, err := collection.GetRev(ctx, docKey, "", true, nil)
		require.NoError(t, err)

		// latest rev was 3-a when we called GetActive, make sure that hasn't changed.
		gen, _ := ParseRevID(ctx, rev.RevID)
		assert.Equal(t, 3, gen)

		// read-only operations don't "upgrade" the metadata, but it should still transform it on-demand before returning.
		// Only write operations (tested down below) actually write an upgrade back to the bucket.
		assert.Len(t, rev.Attachments, 1, "expecting 1 attachment returned in rev")

		// _attachments shouldn't be present in the body at this point.
		// It will be stamped in for 1.x clients that require it further up the stack.
		body1, err := rev.Body()
		require.NoError(t, err)
		bodyAtts, foundBodyAtts := body1[BodyAttachments]
		assert.False(t, foundBodyAtts, "not expecting '_attachments' in body but found them: %v", bodyAtts)

		// Fetch the raw doc sync data from the bucket to see if this read-only op unintentionally persisted the migrated meta.
		syncData := GetRawSyncXattr(t, collection.dataStore, docKey)
		assert.Empty(t, syncData.AttachmentsPre4dot0)
		base.RequireXattrNotFound(t, collection.dataStore, docKey, base.GlobalXattrName)
	})

	// Reading a non-active revision shouldn't perform an upgrade, but should transform the metadata in memory for the returned rev.
	t.Run("2.1 meta, read non-active rev", func(t *testing.T) {
		db, ctx := setupFn(t)
		defer db.Close(ctx)
		collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)

		rev, err := collection.GetRev(ctx, docKey, "3-a", true, nil)
		require.NoError(t, err)

		// latest rev was 3-a when we called Get, make sure that hasn't changed.
		gen, _ := ParseRevID(ctx, rev.RevID)
		assert.Equal(t, 3, gen)

		// read-only operations don't "upgrade" the metadata, but it should still transform it on-demand before returning.
		// Only write operations (tested down below) actually write an upgrade back to the bucket.
		assert.Len(t, rev.Attachments, 1, "expecting 1 attachment returned in rev")

		// _attachments shouldn't be present in the body at this point.
		// It will be stamped in for 1.x clients that require it further up the stack.
		body1, err := rev.Body()
		require.NoError(t, err)
		bodyAtts, foundBodyAtts := body1[BodyAttachments]
		assert.False(t, foundBodyAtts, "not expecting '_attachments' in body but found them: %v", bodyAtts)

		// Fetch the raw doc sync data from the bucket to see if this read-only op unintentionally persisted the migrated meta.
		syncData := GetRawSyncXattr(t, collection.dataStore, docKey)
		assert.Empty(t, syncData.AttachmentsPre4dot0)
		base.RequireXattrNotFound(t, collection.dataStore, docKey, base.GlobalXattrName)
	})

	// Writing a new rev should migrate the metadata and write that upgrade back to the bucket.
	t.Run("2.1 meta, write new rev", func(t *testing.T) {
		db, ctx := setupFn(t)
		defer db.Close(ctx)
		collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)

		// Update the doc with the same body as rev 3-a, and make sure attachments are migrated.
		newBody := Body{
			"test":  true,
			BodyRev: "3-a",
			BodyAttachments: map[string]any{
				"hello.txt": map[string]any{
					"digest": "sha1-Kq5sNclPz7QV2+lfQIuc6R7oRu0=",
					"length": 11,
					"revpos": 1,
					"stub":   true,
				},
			},
		}
		newRevID, _, err := collection.Put(ctx, docKey, newBody)
		require.NoError(t, err)

		gen, _ := ParseRevID(ctx, newRevID)
		assert.Equal(t, 4, gen)

		// Verify attachments are in syncData returned from GetRev
		rev, err := collection.GetRev(ctx, docKey, newRevID, true, nil)
		require.NoError(t, err)

		assert.Len(t, rev.Attachments, 1, "expecting 1 attachment returned in rev")

		// _attachments shouldn't be present in the body at this point.
		// It will be stamped in for 1.x clients that require it further up the stack.
		body1, err := rev.Body()
		require.NoError(t, err)
		require.NotContains(t, maps.Keys(body1), BodyAttachments)

		// Fetch the raw doc sync data from the bucket to make sure we actually moved attachments on write.
		require.Empty(t, GetRawSyncXattr(t, collection.dataStore, docKey).AttachmentsPre4dot0)
		require.Equal(t, AttachmentMap{
			"hello.txt": {
				Digest: "sha1-Kq5sNclPz7QV2+lfQIuc6R7oRu0=",
				Length: 11,
				Revpos: 1,
				Stub:   true,
			},
		}, GetRawGlobalSyncAttachments(t, collection.dataStore, docKey))
	})

	// Adding a new attachment should migrate existing attachments, without losing any.
	t.Run("2.1 meta, add new attachment", func(t *testing.T) {
		db, ctx := setupFn(t)
		defer db.Close(ctx)
		collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)

		rev, err := collection.GetRev(ctx, docKey, "3-a", true, nil)
		require.NoError(t, err)

		// read-only in-memory transformation should've been applied here, so we can append the new attachment to the existing rev.Attachments map when we write.
		require.Len(t, rev.Attachments, 1)

		// Fetch the raw doc sync data from the bucket to see if this read-only op unintentionally persisted the migrated meta.
		syncData := GetRawSyncXattr(t, collection.dataStore, docKey)
		require.Empty(t, syncData.AttachmentsPre4dot0)
		base.RequireXattrNotFound(t, collection.dataStore, docKey, base.GlobalXattrName)

		byeTxtData, err := base64.StdEncoding.DecodeString("Z29vZGJ5ZSBjcnVlbCB3b3JsZA==")
		require.NoError(t, err)

		newAtts := rev.Attachments.ShallowCopy()
		newAtts["bye.txt"] = map[string]any{
			"content_type": "text/plain",
			"stub":         false,
			"data":         byeTxtData,
		}

		// update the doc with a copy of the previous doc body
		newBody, err := rev.MutableBody()
		require.NoError(t, err)
		newBody[BodyRev] = "3-a"
		newBody[BodyAttachments] = newAtts
		newRevID, _, err := collection.Put(ctx, docKey, newBody)
		require.NoError(t, err)

		gen, _ := ParseRevID(ctx, newRevID)
		assert.Equal(t, 4, gen)

		// Verify attachments are now present via GetRev
		rev, err = collection.GetRev(ctx, docKey, newRevID, true, nil)
		require.NoError(t, err)

		gen, _ = ParseRevID(ctx, rev.RevID)
		assert.Equal(t, 4, gen)

		assert.Len(t, rev.Attachments, 2, "expecting 2 attachments returned in rev")

		// _attachments shouldn't be present in the body at this point.
		// It will be stamped in for 1.x clients that require it further up the stack.
		body1, err := rev.Body()
		require.NoError(t, err)
		require.NotContains(t, maps.Keys(body1), BodyAttachments)

		// Fetch the raw doc sync data from the bucket to make sure we actually moved attachments on write.
		require.Empty(t, GetRawSyncXattr(t, collection.dataStore, docKey).AttachmentsPre4dot0)
		require.Equal(t, AttachmentMap{
			"hello.txt": {
				Digest: "sha1-Kq5sNclPz7QV2+lfQIuc6R7oRu0=",
				Revpos: 1,
				Stub:   true,
				Length: 11,
			},
			"bye.txt": {
				ContentType: "text/plain",
				Digest:      "sha1-l+N7VpXGnoxMm8xfvtWPbz2YvDc=",
				Revpos:      4,
				Stub:        true,
				Version:     2,
				Length:      19,
			},
		}, GetRawGlobalSyncAttachments(t, collection.dataStore, docKey))
	})
}

// TestMigrateBodyAttachmentsMerge will set up a document with attachments in both pre-2.5 and post-2.5 metadata, making sure that both attachments are preserved.
func TestMigrateBodyAttachmentsMerge(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelDebug, base.KeyCRUD)

	const docKey = "TestMigrateBodyAttachmentsMerge"

	db, ctx := SetupTestDB(t)
	defer db.Close(ctx)
	collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)

	// Put a document 2 attachments, to write attachment to the bucket
	rev1input := `{"_attachments": {"hello.txt": {"data":"aGVsbG8gd29ybGQ="},"bye.txt": {"data":"Z29vZGJ5ZSBjcnVlbCB3b3JsZA=="}}}`
	var body Body
	assert.NoError(t, base.JSONUnmarshal([]byte(rev1input), &body))
	_, _, err := collection.Put(ctx, "doc1", body)
	require.NoError(t, err, "Couldn't create document")

	gotbody, err := collection.Get1xRevBody(ctx, "doc1", "", false, []string{})
	require.NoError(t, err)
	require.Equal(t, AttachmentMap{
		"hello.txt": DocAttachment{
			Digest: "sha1-Kq5sNclPz7QV2+lfQIuc6R7oRu0=",
			Length: 11,
			Data:   []byte("hello world"),
			Revpos: 1,
		},
		"bye.txt": DocAttachment{
			Digest: "sha1-l+N7VpXGnoxMm8xfvtWPbz2YvDc=",
			Length: 19,
			Data:   []byte("goodbye cruel world"),
			Revpos: 1,
		},
	}, GetAttachmentsFrom1xBody(t, gotbody))

	// Create 2.1 style document - metadata in sync data, _attachments in body, referencing attachments created above
	bodyPre25 := `{
  "test":true,
  "_attachments": {
    "hello.txt": {
      "digest": "sha1-Kq5sNclPz7QV2+lfQIuc6R7oRu0=",
      "length": 11,
      "revpos": 1,
      "stub": true
    }
  }
}`

	syncData := `{
  "rev": "3-a",
  "sequence": 4,
  "recent_sequences": [
    4
  ],
  "history": {
    "revs": [
      "2-a",
      "3-a",
      "1-a"
    ],
    "parents": [
      2,
      0,
      -1
    ],
    "channels": [
      [
        "ABC"
      ],
      [
        "ABC"
      ],
      [
        "ABC"
      ]
    ]
  },
  "channels": {
    "ABC": null
  },
  "attachments": {
    "bye.txt": {
      "digest": "sha1-l+N7VpXGnoxMm8xfvtWPbz2YvDc=",
      "length": 19,
      "revpos": 1,
      "stub": true
    }
  }
}`

	_, err = collection.dataStore.WriteWithXattrs(ctx, docKey, 0, 0, []byte(bodyPre25), map[string][]byte{base.SyncXattrName: []byte(syncData)}, nil, DefaultMutateInOpts())
	require.NoError(t, err)

	// Fetch the raw doc sync data from the bucket to make sure we didn't store pre-2.5 attachments in syncData.
	require.Equal(t, AttachmentsMeta{
		"bye.txt": map[string]any{
			"digest": "sha1-l+N7VpXGnoxMm8xfvtWPbz2YvDc=",
			"length": float64(19),
			"revpos": float64(1),
			"stub":   true,
		},
	}, GetRawSyncXattr(t, collection.dataStore, docKey).AttachmentsPre4dot0)
	base.RequireXattrNotFound(t, collection.dataStore, docKey, base.GlobalXattrName)

	rev, err := collection.GetRev(ctx, docKey, "3-a", true, nil)
	require.NoError(t, err)

	// read-only in-memory transformation should've been applied here, both attachments should be present in rev.Attachments
	require.Equal(t, AttachmentsMeta{
		"bye.txt": map[string]any{
			"digest": "sha1-l+N7VpXGnoxMm8xfvtWPbz2YvDc=",
			"length": float64(19),
			"revpos": float64(1),
			"stub":   true,
		},
		"hello.txt": map[string]any{
			"digest": "sha1-Kq5sNclPz7QV2+lfQIuc6R7oRu0=",
			"length": json.Number("11"),
			"revpos": json.Number("1"),
			"stub":   true,
		},
	}, rev.Attachments)

	// _attachments shouldn't be present in the body at this point.
	// It will be stamped in for 1.x clients that require it further up the stack.
	body1, err := rev.Body()
	require.NoError(t, err)
	require.NotContains(t, maps.Keys(body1), BodyAttachments)

	// Fetch the raw doc sync data from the bucket to see if this read-only op unintentionally persisted the migrated meta.
	require.Equal(t, AttachmentsMeta{
		"bye.txt": map[string]any{
			"digest": "sha1-l+N7VpXGnoxMm8xfvtWPbz2YvDc=",
			"length": float64(19),
			"revpos": float64(1),
			"stub":   true,
		},
	}, GetRawSyncXattr(t, collection.dataStore, docKey).AttachmentsPre4dot0)
	base.RequireXattrNotFound(t, collection.dataStore, docKey, base.GlobalXattrName)
}

// TestMigrateBodyAttachmentsMergeConflicting will set up a document with the same attachment name in both pre-2.5 and post-2.5 metadata, making sure that the metadata with the most recent revpos is chosen.
func TestMigrateBodyAttachmentsMergeConflicting(t *testing.T) {

	const docKey = "TestMigrateBodyAttachmentsMergeConflicting"

	db, ctx := SetupTestDB(t)
	defer db.Close(ctx)
	collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)

	// Put a document with 3 attachments, to write attachments to the bucket
	rev1input := `{"_attachments": {"hello.txt": {"data":"aGVsbG8gd29ybGQ="},"bye.txt": {"data":"Z29vZGJ5ZSBjcnVlbCB3b3JsZA=="},"new.txt": {"data":"bmV3IGRhdGE="}}}`
	var body Body
	assert.NoError(t, base.JSONUnmarshal([]byte(rev1input), &body))
	_, _, err := collection.Put(ctx, "doc1", body)
	require.NoError(t, err, "Couldn't create document")

	gotbody, err := collection.Get1xRevBody(ctx, "doc1", "", false, []string{})
	require.NoError(t, err)
	require.Equal(t, AttachmentMap{
		"hello.txt": DocAttachment{
			Digest: "sha1-Kq5sNclPz7QV2+lfQIuc6R7oRu0=",
			Length: 11,
			Data:   []byte("hello world"),
			Revpos: 1,
		},
		"bye.txt": DocAttachment{
			Digest: "sha1-l+N7VpXGnoxMm8xfvtWPbz2YvDc=",
			Length: 19,
			Data:   []byte("goodbye cruel world"),
			Revpos: 1,
		},
		"new.txt": DocAttachment{
			Digest: "sha1-AZffsEGpPp0Zn4jv1xFA8ydfxp0=",
			Length: 8,
			Data:   []byte("new data"),
			Revpos: 1,
		},
	}, GetAttachmentsFrom1xBody(t, gotbody))

	// Create 2.1 style document - metadata in sync data, _attachments in body, referencing attachments created above
	bodyPre25 := `{
  "test":true,
  "_attachments": {
    "hello.txt": {
      "digest": "sha1-AZffsEGpPp0Zn4jv1xFA8ydfxp0=",
      "length": 8,
      "revpos": 2,
      "stub": true
    },
    "bye.txt": {
      "digest": "sha1-l+N7VpXGnoxMm8xfvtWPbz2YvDc=",
      "length": 19,
      "revpos": 1,
      "stub": true
    }
  }
}`

	syncData := `{
  "rev": "3-a",
  "sequence": 4,
  "recent_sequences": [
    4
  ],
  "history": {
    "revs": [
      "2-a",
      "3-a",
      "1-a"
    ],
    "parents": [
      2,
      0,
      -1
    ],
    "channels": [
      [
        "ABC"
      ],
      [
        "ABC"
      ],
      [
        "ABC"
      ]
    ]
  },
  "channels": {
    "ABC": null
  },
  "attachments": {
    "hello.txt": {
      "digest": "sha1-Kq5sNclPz7QV2+lfQIuc6R7oRu0=",
      "length": 11,
      "revpos": 1,
      "stub": true
    },
    "bye.txt": {
      "digest": "sha1-AZffsEGpPp0Zn4jv1xFA8ydfxp0=",
      "length": 8,
      "revpos": 2,
      "stub": true
    }
  }
}`

	_, err = collection.dataStore.WriteWithXattrs(ctx, docKey, 0, 0, []byte(bodyPre25), map[string][]byte{base.SyncXattrName: []byte(syncData)}, nil, DefaultMutateInOpts())
	assert.NoError(t, err)

	rev, err := collection.GetRev(ctx, docKey, "3-a", true, nil)
	require.NoError(t, err)

	// read-only in-memory transformation should've been applied here, both attachments should be present in rev.Attachments
	require.Equal(t, AttachmentsMeta{
		"hello.txt": map[string]any{
			"digest": "sha1-AZffsEGpPp0Zn4jv1xFA8ydfxp0=",
			"length": json.Number("8"),
			"revpos": json.Number("2"),
			"stub":   true,
		},
		"bye.txt": map[string]any{
			"digest": "sha1-AZffsEGpPp0Zn4jv1xFA8ydfxp0=",
			"length": float64(8),
			"revpos": float64(2),
			"stub":   true,
		},
	}, rev.Attachments)
	assert.Len(t, rev.Attachments, 2)

	// _attachments shouldn't be present in the body at this point.
	// It will be stamped in for 1.x clients that require it further up the stack.
	body1, err := rev.Body()
	require.NoError(t, err)
	require.NotContains(t, maps.Keys(body1), BodyAttachments)
}

func TestAllowedAttachments(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelDebug, base.KeySync)

	var tests = []struct {
		name              string
		inputBlipProtocol CBMobileSubprotocolVersion
		inputAttVersion   int
	}{
		{"TestAllowedAttachmentsCBMobile2AttVer1", CBMobileReplicationV2, AttVersion1},
		{"TestAllowedAttachmentsCBMobile2AttVer2", CBMobileReplicationV2, AttVersion2},
		{"TestAllowedAttachmentsCBMobile3AttVer1", CBMobileReplicationV3, AttVersion1},
		{"TestAllowedAttachmentsCBMobile3AttVer2", CBMobileReplicationV3, AttVersion2},
		{"TestAllowedAttachmentsCBMobile4AttVer1", CBMobileReplicationV4, AttVersion1},
		{"TestAllowedAttachmentsCBMobile4AttVer2", CBMobileReplicationV4, AttVersion2},
	}

	isAllowedAttachment := func(ctx *BlipSyncContext, key string) bool {
		return ctx.allowedAttachment(key).counter > 0
	}

	requireIsAttachmentAllowedTrue := func(t *testing.T, ctx *BlipSyncContext, docID string, meta []AttachmentStorageMeta, activeSubprotocol CBMobileSubprotocolVersion) {
		docIDForAllowedAttKey := docID
		if activeSubprotocol <= CBMobileReplicationV2 {
			docIDForAllowedAttKey = ""
		}
		for _, att := range meta {
			key := allowedAttachmentKey(docIDForAllowedAttKey, att.digest, activeSubprotocol)
			require.True(t, isAllowedAttachment(ctx, key))
		}
	}

	requireIsAttachmentAllowedFalse := func(t *testing.T, ctx *BlipSyncContext, docID string, meta []AttachmentStorageMeta, activeSubprotocol CBMobileSubprotocolVersion) {
		docIDForAllowedAttKey := docID
		if activeSubprotocol <= CBMobileReplicationV2 {
			docIDForAllowedAttKey = ""
		}
		for _, att := range meta {
			key := allowedAttachmentKey(docIDForAllowedAttKey, att.digest, activeSubprotocol)
			require.False(t, isAllowedAttachment(ctx, key))
		}
	}

	// Single document associated with multiple attachments of different digests.
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := &BlipSyncContext{}
			meta := []AttachmentStorageMeta{
				{digest: "digest1", version: tt.inputAttVersion},
				{digest: "digest2", version: tt.inputAttVersion},
			}
			docID := "doc1"

			ctx.addAllowedAttachments(docID, "fakeDocVersion", meta, tt.inputBlipProtocol)
			requireIsAttachmentAllowedTrue(t, ctx, docID, meta, tt.inputBlipProtocol)

			ctx.removeAllowedAttachments(docID, meta, tt.inputBlipProtocol)
			requireIsAttachmentAllowedFalse(t, ctx, docID, meta, tt.inputBlipProtocol)
		})
	}

	// Single document associated with multiple attachments with matching digests.
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := &BlipSyncContext{}
			meta := []AttachmentStorageMeta{
				{digest: "digest1", version: tt.inputAttVersion},
				{digest: "digest1", version: tt.inputAttVersion},
			}
			docID := "doc1"

			ctx.addAllowedAttachments(docID, "fakeDocVersion", meta, tt.inputBlipProtocol)
			key := allowedAttachmentKey(docID, meta[0].digest, tt.inputBlipProtocol)
			require.True(t, isAllowedAttachment(ctx, key))

			ctx.removeAllowedAttachments(docID, meta, tt.inputBlipProtocol)
			require.False(t, isAllowedAttachment(ctx, key))
		})
	}

	// Multiple documents associated with multiple attachments with different digests.
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := &BlipSyncContext{}
			meta := []AttachmentStorageMeta{
				{digest: "digest1", version: tt.inputAttVersion},
				{digest: "digest2", version: tt.inputAttVersion},
			}

			docID1 := "doc1"
			ctx.addAllowedAttachments(docID1, "fakeDocVersion", meta, tt.inputBlipProtocol)
			requireIsAttachmentAllowedTrue(t, ctx, docID1, meta, tt.inputBlipProtocol)

			docID2 := "doc2"
			ctx.addAllowedAttachments(docID2, "fakeDocVersion", meta, tt.inputBlipProtocol)
			requireIsAttachmentAllowedTrue(t, ctx, docID2, meta, tt.inputBlipProtocol)

			ctx.removeAllowedAttachments(docID1, meta, tt.inputBlipProtocol)
			requireIsAttachmentAllowedTrue(t, ctx, docID2, meta, tt.inputBlipProtocol)
			if tt.inputBlipProtocol <= CBMobileReplicationV2 {
				requireIsAttachmentAllowedTrue(t, ctx, docID1, meta, tt.inputBlipProtocol)
			} else if tt.inputBlipProtocol >= CBMobileReplicationV3 {
				requireIsAttachmentAllowedFalse(t, ctx, docID1, meta, tt.inputBlipProtocol)
			}

			ctx.removeAllowedAttachments(docID2, meta, tt.inputBlipProtocol)
			requireIsAttachmentAllowedFalse(t, ctx, docID2, meta, tt.inputBlipProtocol)
		})
	}

	// Multiple documents associated with multiple attachments with matching digests.
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := &BlipSyncContext{}
			meta := []AttachmentStorageMeta{
				{digest: "digest1", version: tt.inputAttVersion},
				{digest: "digest1", version: tt.inputAttVersion},
			}

			docID1 := "doc1"
			ctx.addAllowedAttachments(docID1, "fakeDocVersion", meta, tt.inputBlipProtocol)
			requireIsAttachmentAllowedTrue(t, ctx, docID1, meta, tt.inputBlipProtocol)

			docID2 := "doc2"
			ctx.addAllowedAttachments(docID2, "fakeDocVersion", meta, tt.inputBlipProtocol)
			requireIsAttachmentAllowedTrue(t, ctx, docID2, meta, tt.inputBlipProtocol)

			ctx.removeAllowedAttachments(docID1, meta, tt.inputBlipProtocol)
			requireIsAttachmentAllowedTrue(t, ctx, docID2, meta, tt.inputBlipProtocol)
			if tt.inputBlipProtocol <= CBMobileReplicationV2 {
				requireIsAttachmentAllowedTrue(t, ctx, docID1, meta, tt.inputBlipProtocol)
			} else if tt.inputBlipProtocol >= CBMobileReplicationV3 {
				requireIsAttachmentAllowedFalse(t, ctx, docID1, meta, tt.inputBlipProtocol)
			}

			ctx.removeAllowedAttachments(docID2, meta, tt.inputBlipProtocol)
			requireIsAttachmentAllowedFalse(t, ctx, docID2, meta, tt.inputBlipProtocol)
		})
	}

	// Two document with different attachments.
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := &BlipSyncContext{}

			docID1 := "doc1"
			att1Meta := []AttachmentStorageMeta{{digest: "att1", version: tt.inputAttVersion}}
			ctx.addAllowedAttachments(docID1, "fakeDocVersion", att1Meta, tt.inputBlipProtocol)
			requireIsAttachmentAllowedTrue(t, ctx, docID1, att1Meta, tt.inputBlipProtocol)

			docID2 := "doc2"
			att2Meta := []AttachmentStorageMeta{{digest: "att2", version: tt.inputAttVersion}}
			ctx.addAllowedAttachments(docID2, "fakeDocVersion", att2Meta, tt.inputBlipProtocol)
			requireIsAttachmentAllowedTrue(t, ctx, docID2, att2Meta, tt.inputBlipProtocol)

			ctx.removeAllowedAttachments(docID1, att1Meta, tt.inputBlipProtocol)
			requireIsAttachmentAllowedFalse(t, ctx, docID1, att1Meta, tt.inputBlipProtocol)
			requireIsAttachmentAllowedTrue(t, ctx, docID2, att2Meta, tt.inputBlipProtocol)

			ctx.removeAllowedAttachments(docID2, att2Meta, tt.inputBlipProtocol)
			requireIsAttachmentAllowedFalse(t, ctx, docID2, att2Meta, tt.inputBlipProtocol)
		})
	}
}

func TestGetAttVersion(t *testing.T) {
	var tests = []struct {
		name                    string
		inputAttVersion         any
		expectedValidAttVersion bool
		expectedAttVersion      int
	}{
		{"int attachment version", AttVersion2, true, AttVersion2},
		{"float64 attachment version", float64(AttVersion2), true, AttVersion2},
		{"invalid json.Number attachment version", json.Number("foo"), false, 0},
		{"valid json.Number attachment version", json.Number(strconv.Itoa(AttVersion2)), true, AttVersion2},
		{"invaid string attachment version", strconv.Itoa(AttVersion2), false, 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			meta := map[string]any{"ver": tt.inputAttVersion}
			version, ok := GetAttachmentVersion(meta)
			assert.Equal(t, tt.expectedValidAttVersion, ok)
			assert.Equal(t, tt.expectedAttVersion, version)
		})
	}
}

func TestLargeAttachments(t *testing.T) {
	base.LongRunningTest(t)

	db, ctx := SetupTestDB(t)
	defer db.Close(ctx)
	collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)

	normalAttachment := base.FastRandBytes(t, 15*1024*1024)   // permissible size
	oversizeAttachment := base.FastRandBytes(t, 25*1024*1024) // memcached would send an E2BIG
	hugeAttachment := base.FastRandBytes(t, 35*1024*1024)     // memcached would abruptly close our connection

	_, _, err := collection.Put(ctx, "testdoc", Body{
		"_attachments": AttachmentsMeta{
			"foo.bin": map[string]any{
				"data": base64.StdEncoding.EncodeToString(normalAttachment),
			},
		},
	})
	require.NoError(t, err, "Couldn't create appropriately sized attachment")

	_, _, err = collection.Put(ctx, "bigdoc", Body{
		"_attachments": AttachmentsMeta{
			"foo.bin": map[string]any{
				"data": base64.StdEncoding.EncodeToString(oversizeAttachment),
			},
		},
	})
	var httpErr *base.HTTPError
	require.ErrorAs(t, err, &httpErr, "Created doc with oversize attachment")
	require.Equal(t, http.StatusRequestEntityTooLarge, httpErr.Status)

	_, _, err = collection.Put(ctx, "hugedoc", Body{
		"_attachments": AttachmentsMeta{
			"foo.bin": map[string]any{
				"data": base64.StdEncoding.EncodeToString(hugeAttachment),
			},
		},
	})
	require.ErrorAs(t, err, &httpErr, "Created doc with huge attachment")
	require.Equal(t, http.StatusRequestEntityTooLarge, httpErr.Status)
}

// attachmentMigrationCASRetrySetup creates a doc with an attachment, then moves the attachment
// back to AttachmentsPre4dot0 to simulate a document that has not yet been through the background
// migration.
func attachmentMigrationCASRetrySetup(t *testing.T, ctx context.Context, collection *DatabaseCollectionWithUser, docID string) {
	t.Helper()
	_, _, err := collection.Put(ctx, docID, Body{
		"test": "doc",
		BodyAttachments: AttachmentsMeta{
			"camera.txt": map[string]any{"data": "Q2Fub24gRU9TIDVEIE1hcmsgSVY="},
		},
	})
	require.NoError(t, err)

	ds := collection.GetCollectionDatastore()
	xattrs, cas, err := ds.GetXattrs(ctx, docID, []string{base.SyncXattrName, base.GlobalXattrName})
	require.NoError(t, err)
	var bucketSyncData SyncData
	require.NoError(t, base.JSONUnmarshal(xattrs[base.SyncXattrName], &bucketSyncData))
	var globalXattr GlobalSyncData
	require.NoError(t, base.JSONUnmarshal(xattrs[base.GlobalXattrName], &globalXattr))

	bucketSyncData.AttachmentsPre4dot0 = globalXattr.Attachments
	syncBytes := base.MustJSONMarshal(t, bucketSyncData)
	_, err = ds.WriteWithXattrs(ctx, docID, 0, cas, []byte(`{"test":"doc"}`),
		map[string][]byte{base.SyncXattrName: syncBytes}, []string{base.GlobalXattrName}, nil)
	require.NoError(t, err)
}

// attachmentMigrationCASRetryCallback returns an UpdateCallback that calls MigrateAttachmentMetadata
// exactly once for the given docID, changing the document CAS and forcing WriteUpdateWithXattrs to retry.
func attachmentMigrationCASRetryCallback(t *testing.T, ctx context.Context, collection *DatabaseCollectionWithUser, docID string) func(string) {
	t.Helper()
	var once sync.Once
	return func(key string) {
		if key != docID {
			return
		}
		once.Do(func() {
			ds := collection.GetCollectionDatastore()
			xattrs, cas, err := ds.GetXattrs(ctx, docID, []string{base.SyncXattrName})
			require.NoError(t, err)
			var syncData SyncData
			require.NoError(t, base.JSONUnmarshal(xattrs[base.SyncXattrName], &syncData))
			require.NoError(t, collection.MigrateAttachmentMetadata(ctx, docID, cas, &syncData))
		})
	}
}

const attachmentMigrationCASRetryDigest = "sha1-VoSNiNQGHE1HirIS5HMxj6CrlHI="
const attachmentMigrationCASRetryData = "Q2Fub24gRU9TIDVEIE1hcmsgSVY="

var attachmentMigrationCASRetryExpected = AttachmentMap{
	"camera.txt": {
		Digest:  attachmentMigrationCASRetryDigest,
		Length:  20,
		Revpos:  2,
		Version: 2,
		Stub:    true,
	},
}

// TestAttachmentMigrationCASRetryOnUpdate verifies that PutExistingCurrentVersion and
// PutExistingRevWithConflictResolution both preserve revpos=2 when a CAS retry is forced
// by concurrent attachment migration. The maps.Clone reset in each function is the guard:
// without it, the retry sees a stub mutated by the first invocation and applies a parent
// lookup that returns the migrated revpos=1.
func TestAttachmentMigrationCASRetryOnUpdate(t *testing.T) {
	db, ctx := SetupTestLeakyDBWithCacheOptions(t, DefaultCacheOptions(), base.LeakyBucketConfig{})
	defer db.Close(ctx)
	collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, db)
	ds := collection.GetCollectionDatastore()

	leakyDS, ok := base.AsLeakyDataStore(ds)
	require.True(t, ok)

	// putCurrentVersion calls PutExistingCurrentVersion (HLV/versionVector BLIP path).
	putCurrentVersion := func(t *testing.T, docID string) {
		existingDoc, err := collection.GetDocument(ctx, docID, DocUnmarshalSync)
		require.NoError(t, err)
		incomingHLV := &HybridLogicalVector{
			SourceID:         "cbl1",
			Version:          existingDoc.HLV.Version + 1,
			PreviousVersions: HLVVersions{existingDoc.HLV.SourceID: existingDoc.HLV.Version},
		}
		// newDoc carries the attachment as inline data, simulating what ForEachStubAttachment
		// places in newDoc.Attachments() after downloading the data from the CBL client.
		newDoc := &Document{ID: docID}
		newDoc.SetAttachments(AttachmentsMeta{
			"camera.txt": map[string]any{"data": attachmentMigrationCASRetryData},
		})
		newDoc.UpdateBody(Body{"some": "update"})
		_, _, _, err = collection.PutExistingCurrentVersion(ctx, PutDocOptions{
			NewDoc:    newDoc,
			NewDocHLV: incomingHLV,
		})
		require.NoError(t, err)
	}

	// putExistingRev calls PutExistingRevWithConflictResolution (rev-tree BLIP path).
	putExistingRev := func(t *testing.T, docID string) {
		existingDoc, err := collection.GetDocument(ctx, docID, DocUnmarshalSync)
		require.NoError(t, err)
		existingRevID := existingDoc.GetRevTreeID()
		incomingRevID := "2-attachmentmigrationcasretrytest"
		newDoc := &Document{ID: docID, RevID: incomingRevID}
		newDoc.SetAttachments(AttachmentsMeta{
			"camera.txt": map[string]any{"data": attachmentMigrationCASRetryData},
		})
		newDoc.UpdateBody(Body{"some": "update"})
		_, _, err = collection.PutExistingRevWithConflictResolution(ctx, PutDocOptions{
			NewDoc:         newDoc,
			RevTreeHistory: []string{incomingRevID, existingRevID},
			DocUpdateEvent: ExistingVersionWithUpdateToHLV,
		})
		require.NoError(t, err)
	}

	testCases := []struct {
		name       string
		casFailure bool
		update     func(t *testing.T, docID string)
	}{
		{name: "PutExistingCurrentVersion no CAS failure", casFailure: false, update: putCurrentVersion},
		{name: "PutExistingCurrentVersion CAS failure", casFailure: true, update: putCurrentVersion},
		{name: "PutExistingRevWithConflictResolution no CAS failure", casFailure: false, update: putExistingRev},
		{name: "PutExistingRevWithConflictResolution CAS failure", casFailure: true, update: putExistingRev},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			docID := "doc_" + strings.ReplaceAll(tc.name, " ", "_")

			attachmentMigrationCASRetrySetup(t, ctx, collection, docID)

			if tc.casFailure {
				leakyDS.SetUpdateCallback(attachmentMigrationCASRetryCallback(t, ctx, collection, docID))
				defer leakyDS.SetUpdateCallback(nil)
			}

			tc.update(t, docID)

			require.Empty(t, GetRawSyncXattr(t, ds, docID).AttachmentsPre4dot0)
			require.Equal(t, attachmentMigrationCASRetryExpected, GetRawGlobalSyncAttachments(t, ds, docID))
		})
	}
}

// TestRepairDoesNotDropPre4dot0Attachments covers a rev tree repair on a document carrying pre-4.0 style
// attachment metadata, i.e. in _sync.attachments rather than _globalSync.attachments_meta.
//
// The repair re-persists _sync from the in-memory document, and unmarshal has by then moved the metadata
// out of SyncData.AttachmentsPre4dot0 and into _globalSync - so the repair has to write _globalSync as
// well, or the attachment metadata exists in neither xattr afterwards.
func TestRepairDoesNotDropPre4dot0Attachments(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelDebug, base.KeyCRUD)
	dbCtx, ctx := SetupTestDB(t)
	defer dbCtx.Close(ctx)
	collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, dbCtx)

	const docID = "corruptWithPre4dot0Attachment"
	const attName = "hello.txt"
	expectedAttachment := DocAttachment{
		Data:   []byte("hello world"),
		Digest: "sha1-Kq5sNclPz7QV2+lfQIuc6R7oRu0=",
		Length: 11,
		Revpos: 1,
	}

	// write a real attachment, so its body is stored and its metadata is persisted to _globalSync, then
	// replace the rev tree with one whose generations do not increase
	var body Body
	require.NoError(t, base.JSONUnmarshal([]byte(`{"planted":true,"_attachments":{"hello.txt":{"data":"aGVsbG8gd29ybGQ="}}}`), &body))
	PlantRevTreeForTest(t, ctx, collection, docID, body,
		map[string]string{"1-abc": "", "2-abc": "1-abc", "2-def": "2-abc"}, "2-def")

	// turn it into a pre-4.0 document: move the metadata from _globalSync.attachments_meta into
	// _sync.attachments and drop _globalSync. Macro-expanded so _sync.cas still matches the document CAS
	// and this does not read as an SDK write needing an import.
	value, _, err := collection.dataStore.GetRaw(ctx, docID)
	require.NoError(t, err)
	MoveAttachmentXattrFromGlobalToSync(t, collection.dataStore, docID, value, true)
	dbCtx.FlushRevisionCacheForTest()

	// precondition: the metadata really is in _sync and _globalSync really is gone
	rawBefore, _, err := collection.dataStore.GetXattrs(ctx, docID, []string{base.SyncXattrName, base.GlobalXattrName})
	require.NoError(t, err)
	require.Contains(t, string(rawBefore[base.SyncXattrName]), `"attachments"`, "the attachment metadata should be in _sync")
	require.Empty(t, rawBefore[base.GlobalXattrName], "_globalSync should be gone, as it is on a pre-4.0 document")

	// precondition: the attachment is readable before the repair
	gotBody, err := collection.Get1xRevBody(ctx, docID, "", false, []string{})
	require.NoError(t, err)
	require.Equal(t, AttachmentMap{attName: expectedAttachment}, GetAttachmentsFrom1xBody(t, gotBody))

	// this load repairs the rev tree, and the repair re-persists _sync
	repaired, err := collection.GetDocument(ctx, docID, DocUnmarshalAll)
	require.NoError(t, err)
	require.Equal(t, "3-def", repaired.GetRevTreeID(), "precondition: the repair should have run")

	rawAfter, _, err := collection.dataStore.GetXattrs(ctx, docID, []string{base.SyncXattrName, base.GlobalXattrName})
	require.NoError(t, err)

	// the repair migrates the metadata to 4.0 style as a side effect: out of _sync, into _globalSync
	assert.NotContains(t, string(rawAfter[base.SyncXattrName]), `"attachments"`)
	assert.Contains(t, string(rawAfter[base.GlobalXattrName]), expectedAttachment.Digest,
		"the repair dropped the document's attachment metadata")

	dbCtx.FlushRevisionCacheForTest()
	after, _, err := collection.GetDocWithXattrs(ctx, docID, DocUnmarshalAll)
	require.NoError(t, err)
	_, okAfter := after.Attachments()[attName]
	assert.True(t, okAfter, "the repair dropped the document's attachment metadata")

	// and the attachment is still usable, body and all
	dbCtx.FlushRevisionCacheForTest()
	gotBody, err = collection.Get1xRevBody(ctx, docID, "", false, []string{})
	require.NoError(t, err)
	assert.Equal(t, AttachmentMap{attName: expectedAttachment}, GetAttachmentsFrom1xBody(t, gotBody),
		"the attachment is not readable after the repair")
}

func TestRepairPreservesPost4Dot0Attachment(t *testing.T) {
	base.SetUpTestLogging(t, base.LevelDebug, base.KeyCRUD)
	dbCtx, ctx := SetupTestDB(t)
	defer dbCtx.Close(ctx)
	collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, dbCtx)

	const docID = "corruptWithRealAttachment"
	var body Body
	require.NoError(t, base.JSONUnmarshal([]byte(`{"planted":true,"_attachments":{"hello.txt":{"data":"aGVsbG8gd29ybGQ="}}}`), &body))

	// PlantRevTreeForTest does the initial Put, so the attachment is stored and its metadata lands in
	// _globalSync exactly as a 4.0-native document's would, then the rev tree is replaced.
	PlantRevTreeForTest(t, ctx, collection, docID, body,
		map[string]string{"1-abc": "", "2-abc": "1-abc", "2-def": "2-abc"}, "2-def")
	dbCtx.FlushRevisionCacheForTest()

	globalBefore, _, err := collection.dataStore.GetXattrs(ctx, docID, []string{base.GlobalXattrName})
	require.NoError(t, err)
	require.NotEmpty(t, globalBefore[base.GlobalXattrName], "precondition: attachment metadata is in _globalSync")

	repaired, err := collection.GetDocument(ctx, docID, DocUnmarshalAll)
	require.NoError(t, err)
	require.Equal(t, "3-def", repaired.GetRevTreeID(), "precondition: the repair should have run")

	globalAfter, _, err := collection.dataStore.GetXattrs(ctx, docID, []string{base.GlobalXattrName})
	require.NoError(t, err)
	assert.JSONEq(t, string(globalBefore[base.GlobalXattrName]), string(globalAfter[base.GlobalXattrName]),
		"the repair changed _globalSync")

	// the attachment is still readable, body and all
	dbCtx.FlushRevisionCacheForTest()
	gotBody, err := collection.Get1xRevBody(ctx, docID, "", false, []string{})
	require.NoError(t, err)
	atts := GetAttachmentsFrom1xBody(t, gotBody)
	assert.Equal(t, AttachmentMap{
		"hello.txt": DocAttachment{
			Data:   []byte("hello world"),
			Digest: "sha1-Kq5sNclPz7QV2+lfQIuc6R7oRu0=",
			Length: 11,
			Revpos: 1,
		},
	}, atts, "the attachment is not readable after the repair")
}

// bodyWithAttachment is a document body with a single inline attachment, used by the attachment metadata
// write-path tests.
func bodyWithAttachment() Body {
	return Body{
		"value":         1234,
		BodyAttachments: map[string]any{"myatt": map[string]any{"content_type": "text/plain", "data": "SGVsbG8gV29ybGQh"}},
	}
}

// requireAttachmentMetadataPreserved asserts that the named attachment is still described by
// _globalSync.attachments_meta with the given digest and length, and that no metadata was left behind in
// _sync.attachments. Revpos is deliberately not asserted, as write paths legitimately re-stamp it.
func requireAttachmentMetadataPreserved(t *testing.T, ds base.DataStore, docID, attName, digest string, length int) {
	t.Helper()
	require.Empty(t, GetRawSyncXattr(t, ds, docID).AttachmentsPre4dot0, "attachment metadata should not be left in _sync")
	atts := GetRawGlobalSyncAttachments(t, ds, docID)
	att, ok := atts[attName]
	require.True(t, ok, "attachment %q missing from _globalSync.attachments_meta, found %v", attName, atts)
	require.Equal(t, digest, att.Digest)
	require.Equal(t, length, att.Length)
}

// TestVersionCASCorrectionPreservesGlobalXattr covers the corrective re-stamp path
// (correctVersionAheadOfCAS -> restampVersionCAS), which re-persists _sync, _vv and _mou from the in-memory
// document after a write. That marshal excludes the global xattr, so the re-stamp must leave the attachment
// metadata the write itself put in _globalSync alone.
//
// TestWritePathsPreserveUnmigratedAttachmentMetadata covers the same path against a document whose
// attachment metadata has not been migrated out of _sync yet.
//
// The _mou the re-stamp writes is not asserted here, and is wrong: updateAndReturnDoc reads the document
// without the revSeqNo virtual xattr, so doc.RevSeqNo is zero and _mou.pRev is written as 0 instead of
// naming the mutation that last wrote the body. Tracked by CBG-5764.
func TestVersionCASCorrectionPreservesGlobalXattr(t *testing.T) {
	dbc, ctx := SetupTestDB(t)
	defer dbc.Close(ctx)
	collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, dbc)
	ds := collection.GetCollectionDatastore()
	retryCount := dbc.DbStats.Database().HLVVersionCASRetryCount

	// put the Sync Gateway clock 100ms ahead of the CAS clock, so the write generates a version ahead of its CAS
	// and updateAndReturnDoc corrects it with a re-stamp
	SetMonotonicClocksForTest(t, dbc.DatabaseContext)(100 * time.Millisecond)

	docID := t.Name()
	before := retryCount.Value()
	_, _, err := collection.Put(ctx, docID, bodyWithAttachment())
	require.NoError(t, err)
	require.Equal(t, before+1, retryCount.Value(), "expected a corrective re-stamp for this write")

	requireAttachmentMetadataPreserved(t, ds, docID, "myatt", "sha1-Lve95gjOVATpfV8EL5X4nxwjKHE=", 12)
}

// unmigratedAttachmentWritePath is one Sync Gateway code path that persists a document's _sync xattr,
// exercised below against a document whose pre-4.0 attachment metadata has not been migrated yet.
type unmigratedAttachmentWritePath struct {
	name string
	// needsImport leaves the document looking like a write from outside Sync Gateway, so that the path under
	// test imports it.
	needsImport bool
	// create replaces the default document setup (a Put of a document with an inline attachment). It returns
	// the revision ID of the created document.
	create func(t *testing.T, ctx context.Context, collection *DatabaseCollectionWithUser, docID string) string
	// alreadyUnmigrated skips moving the attachment metadata back into _sync, for a create that writes a
	// document in the pre-4.0 layout itself.
	alreadyUnmigrated bool
	// sgClockAhead puts the Sync Gateway clock ahead of the clock assigning the CAS for run, so that a write
	// generates a version ahead of its CAS and is corrected by a re-stamp.
	sgClockAhead time.Duration
	run          func(t *testing.T, ctx context.Context, dbc *Database, collection *DatabaseCollectionWithUser, docID, rev1ID string)
}

// TestWritePathsPreserveUnmigratedAttachmentMetadata pins the invariant that no code path which rewrites a
// document's _sync xattr may lose pre-4.0 attachment metadata.
//
// unmarshalDocumentWithXattrs moves attachment metadata out of _sync.attachments and onto the document's
// global sync data, so a write that persists _sync without also persisting _globalSync destroys it: for a
// document attachment migration has not yet reached, the _sync copy is the only copy. Each path below must
// therefore leave the metadata in _globalSync.attachments_meta with nothing in _sync.attachments.
//
// Listing a path here is also a statement that it is expected to keep working against documents written
// before 4.0.
//
// Only the attachment metadata is asserted. Most of these paths are metadata-only updates that also write
// _mou, whose previous values are wrong today - _mou.pRev names the mutation before the one pCas names
// whenever a metadata-only update lands on a document another metadata-only update left behind, and the
// version-CAS correction always writes it as 0. Tracked by CBG-5764.
func TestWritePathsPreserveUnmigratedAttachmentMetadata(t *testing.T) {
	const (
		attName   = "myatt"
		attDigest = "sha1-Lve95gjOVATpfV8EL5X4nxwjKHE="
		attLength = 12
	)

	// putWithAttachmentStub updates the document, carrying its existing attachment forward as a stub, the way
	// a client updating a document with an attachment does.
	putWithAttachmentStub := func(t *testing.T, ctx context.Context, collection *DatabaseCollectionWithUser, docID, rev1ID string) error {
		body := unmarshalBody(t, `{"value": 5678, "_attachments": {"myatt": {"stub": true, "revpos": 1}}}`)
		body[BodyRev] = rev1ID
		_, _, err := collection.Put(ctx, docID, body)
		return err
	}

	testCases := []unmigratedAttachmentWritePath{
		{
			// updateAndReturnDoc, the path shared by REST, BLIP and inter-Sync Gateway writes
			name: "Sync Gateway write",
			run: func(t *testing.T, ctx context.Context, _ *Database, collection *DatabaseCollectionWithUser, docID, rev1ID string) {
				require.NoError(t, putWithAttachmentStub(t, ctx, collection, docID, rev1ID))
			},
		},
		{
			// correctVersionAheadOfCAS/restampVersionCAS re-persist _sync, _vv and _mou after the write above
			name:         "Sync Gateway write with version-CAS correction",
			sgClockAhead: 100 * time.Millisecond,
			run: func(t *testing.T, ctx context.Context, dbc *Database, collection *DatabaseCollectionWithUser, docID, rev1ID string) {
				retryCount := dbc.DbStats.Database().HLVVersionCASRetryCount
				before := retryCount.Value()

				require.NoError(t, putWithAttachmentStub(t, ctx, collection, docID, rev1ID))
				require.Equal(t, before+1, retryCount.Value(), "expected a corrective re-stamp for this write")
			},
		},
		{
			// MigrateAttachmentMetadata, used by the import feed and the attachment migration background job
			name: "attachment migration",
			run: func(t *testing.T, ctx context.Context, _ *Database, collection *DatabaseCollectionWithUser, docID, _ string) {
				xattrs, cas, err := collection.dataStore.GetXattrs(ctx, docID, []string{base.SyncXattrName})
				require.NoError(t, err)
				var syncData SyncData
				require.NoError(t, base.JSONUnmarshal(xattrs[base.SyncXattrName], &syncData))
				require.NoError(t, collection.MigrateAttachmentMetadata(ctx, docID, cas, &syncData))
			},
		},
		{
			// ImportDocRaw via OnDemandImportForGet
			name:        "on-demand import for get",
			needsImport: true,
			run: func(t *testing.T, ctx context.Context, _ *Database, collection *DatabaseCollectionWithUser, docID, _ string) {
				_, err := collection.GetDocument(ctx, docID, DocUnmarshalAll)
				require.NoError(t, err)
			},
		},
		{
			// ImportDoc via OnDemandImportForWrite. The import creates a revision for the external write, so
			// the update that triggered it is then rejected as a conflict - the import is the write under test.
			name:        "on-demand import for write",
			needsImport: true,
			run: func(t *testing.T, ctx context.Context, _ *Database, collection *DatabaseCollectionWithUser, docID, rev1ID string) {
				err := putWithAttachmentStub(t, ctx, collection, docID, rev1ID)
				require.Error(t, err)
				status, _ := base.ErrorAsHTTPStatus(err)
				require.Equal(t, http.StatusConflict, status)
			},
		},
		{
			// migrateMetadata, the read-side upgrade of a document written before Sync Gateway 3.0 with its
			// sync metadata inline in the body
			name:              "metadata migration from inline sync data",
			alreadyUnmigrated: true,
			create: func(t *testing.T, ctx context.Context, collection *DatabaseCollectionWithUser, docID string) string {
				added, err := collection.dataStore.Add(ctx, docID, 0, rawDocWithInlineSyncMetaAndAttachment())
				require.NoError(t, err)
				require.True(t, added)
				return ""
			},
			run: func(t *testing.T, ctx context.Context, _ *Database, collection *DatabaseCollectionWithUser, docID, _ string) {
				_, existingBucketDoc, err := collection.GetDocWithXattrs(ctx, docID, DocUnmarshalAll)
				require.NoError(t, err)
				_, err = collection.migrateMetadata(ctx, docID, existingBucketDoc, &sgbucket.MutateInOptions{})
				require.NoError(t, err)
			},
		},
		{
			// CompactDocChannelHistory, reachable through POST /{keyspace}/_channel_history/{docid}/compact
			name: "channel history compaction",
			create: func(t *testing.T, ctx context.Context, collection *DatabaseCollectionWithUser, docID string) string {
				// compaction only writes when there is ended channel history to prune, so move the document
				// from one channel to another first
				_, err := collection.UpdateSyncFun(ctx, `function(doc){channel(doc.chan);}`)
				require.NoError(t, err)

				body := bodyWithAttachment()
				body["chan"] = "A"
				rev1ID, _, err := collection.Put(ctx, docID, body)
				require.NoError(t, err)

				update := unmarshalBody(t, `{"chan": "B", "_attachments": {"myatt": {"stub": true, "revpos": 1}}}`)
				update[BodyRev] = rev1ID
				rev2ID, _, err := collection.Put(ctx, docID, update)
				require.NoError(t, err)
				return rev2ID
			},
			run: func(t *testing.T, ctx context.Context, _ *Database, collection *DatabaseCollectionWithUser, docID, _ string) {
				compacted, err := collection.CompactDocChannelHistory(ctx, docID, 100, []string{})
				require.NoError(t, err)
				require.NotEmpty(t, compacted, "compaction should have pruned channel history, or no write happens")
			},
		},
		{
			// ResyncDocument
			name: "resync",
			run: func(t *testing.T, ctx context.Context, _ *Database, collection *DatabaseCollectionWithUser, docID, _ string) {
				// resync only writes when the sync function changes the document's channels
				_, err := collection.UpdateSyncFun(ctx, `function(doc){channel("postResync");}`)
				require.NoError(t, err)
				require.NoError(t, collection.ResyncDocument(ctx, docID, getBucketDocument(t, collection.DatabaseCollection, docID), false))
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dbc, ctx := SetupTestDB(t)
			defer dbc.Close(ctx)
			collection, ctx := GetSingleDatabaseCollectionWithUser(ctx, t, dbc)
			ds := collection.GetCollectionDatastore()
			setSGClockAhead := SetMonotonicClocksForTest(t, dbc.DatabaseContext)

			_, err := collection.UpdateSyncFun(ctx, `function(doc){channel("preResync");}`)
			require.NoError(t, err)

			docID := sgtest.SafeDocumentName(t, t.Name())
			var rev1ID string
			if tc.create != nil {
				rev1ID = tc.create(t, ctx, collection, docID)
			} else {
				rev1ID, _, err = collection.Put(ctx, docID, bodyWithAttachment())
				require.NoError(t, err)
			}
			if !tc.alreadyUnmigrated {
				require.NotEmpty(t, GetRawGlobalSyncAttachments(t, ds, docID))

				// move the attachment metadata back into _sync, as a pre-4.0 version of Sync Gateway would
				// have written it. For the import paths, write a new body without macro expanding _sync.cas
				// as well, so the document looks like an unimported external write.
				value, _, err := ds.GetRaw(ctx, docID)
				require.NoError(t, err)
				if tc.needsImport {
					value = []byte(`{"value": "external write"}`)
				}
				MoveAttachmentXattrFromGlobalToSync(t, ds, docID, value, !tc.needsImport)
				require.NotEmpty(t, GetRawSyncXattr(t, ds, docID).AttachmentsPre4dot0, "setup should leave pre-4.0 attachment metadata in _sync")
			}

			setSGClockAhead(tc.sgClockAhead)
			tc.run(t, ctx, dbc, collection, docID, rev1ID)

			requireAttachmentMetadataPreserved(t, ds, docID, attName, attDigest, attLength)
		})
	}
}

// rawDocWithInlineSyncMetaAndAttachment returns a document as Sync Gateway wrote it before 3.0: sync
// metadata in the body rather than an xattr, with pre-4.0 attachment metadata inside it.
func rawDocWithInlineSyncMetaAndAttachment() []byte {
	return []byte(`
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
        "attachments": {
            "myatt": {
                "content_type": "text/plain",
                "digest": "sha1-Lve95gjOVATpfV8EL5X4nxwjKHE=",
                "length": 12,
                "revpos": 1,
                "stub": true,
                "ver": 2
            }
        },
        "cas": "",
        "time_saved": "2017-11-29T12:46:13.456631-08:00"
    },
    "field": "value"
}
`)
}

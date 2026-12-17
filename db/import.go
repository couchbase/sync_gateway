/*
Copyright 2017-Present Couchbase, Inc.

Use of this software is governed by the Business Source License included in
the file licenses/BSL-Couchbase.txt.  As of the Change Date specified in that
file, in accordance with the Business Source License, use of this software will
be governed by the Apache License, Version 2.0, included in the file
licenses/APL2.txt.
*/

package db

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	sgbucket "github.com/couchbase/sg-bucket"
	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/channels"
	"github.com/robertkrimen/otto"
)

type ImportMode uint8

const (
	ImportFromFeed = ImportMode(iota) // Feed-based import.  Attempt to import once - cancels import on cas write failure of the imported doc.
	ImportOnDemand                    // On-demand import. Reattempt import on cas write failure of the imported doc until either the import succeeds, or existing doc is an SG write.
)

type importDocOptions struct {
	expiry   *uint32
	isDelete bool
	revSeqNo uint64
	mode     ImportMode
}

// Imports a document that was written by someone other than sync gateway, given the existing state of the doc in raw bytes
func (db *DatabaseCollectionWithUser) ImportDocRaw(ctx context.Context, docid string, value []byte, xattrs map[string][]byte, importOpts importDocOptions, cas uint64) (docOut *Document, err error) {

	defer db.recordImportAttempt(time.Now())
	var body Body
	if importOpts.isDelete {
		body = Body{}
	} else {
		err := body.Unmarshal(value)
		if err != nil {
			db.dbStats().SharedBucketImport().ImportErrorCount.Add(1)
			base.InfofCtx(ctx, base.KeyImport, "Unmarshal error during importDoc %v", err)
			return nil, base.HTTPErrorf(http.StatusNotFound, "Error unmarshalling %s: %s", base.UD(docid).Redact(), err)
		}

		err = validateImportBody(body)
		if err != nil {
			return nil, err
		}
		delete(body, BodyPurged)
	}

	existingBucketDoc := &sgbucket.BucketDocument{
		Body:   value,
		Xattrs: xattrs,
		Cas:    cas,
	}

	return db.importDoc(ctx, docid, body, importOpts.expiry, importOpts.isDelete, importOpts.revSeqNo, existingBucketDoc, importOpts.mode)
}

// Import a document, given the existing state of the doc in *document format.
func (db *DatabaseCollectionWithUser) ImportDoc(ctx context.Context, docid string, existingDoc *Document, importOpts importDocOptions) (docOut *Document, err error) {

	defer db.recordImportAttempt(time.Now())
	if existingDoc == nil {
		return nil, base.RedactErrorf("No existing doc present when attempting to import %s", base.UD(docid))
	}

	// TODO: We need to remarshal the existing doc into bytes.  Less performance overhead than the previous bucket op to get the value in WriteUpdateWithXattr,
	//       but should refactor import processing to support using the already-unmarshalled doc.
	existingBucketDoc := &sgbucket.BucketDocument{
		Cas:    existingDoc.Cas,
		Xattrs: make(map[string][]byte),
	}
	if db.UserXattrKey() != "" {
		existingBucketDoc.Xattrs[db.UserXattrKey()] = existingDoc.rawUserXattr
	}

	// If we marked this as having inline Sync Data ensure that the existingBucketDoc we pass to importDoc has syncData
	// in the body so we can detect this and perform the migrate
	if existingDoc.inlineSyncData {
		existingBucketDoc.Body, err = existingDoc.MarshalJSON()
		existingBucketDoc.Xattrs = nil
	} else {
		if existingDoc.Deleted {
			existingBucketDoc.Xattrs[base.SyncXattrName], err = base.JSONMarshal(existingDoc.SyncData)
			if err == nil && existingDoc.MetadataOnlyUpdate != nil {
				existingBucketDoc.Xattrs[base.MouXattrName], err = base.JSONMarshal(existingDoc.MetadataOnlyUpdate)
			}
			if existingDoc.HLV != nil {
				existingBucketDoc.Xattrs[base.VvXattrName], err = base.JSONMarshal(existingDoc.HLV)
				if err != nil {
					return nil, fmt.Errorf("could not remarshal HLV: %w", err)
				}
			}
		} else {
			existingBucketDoc.Body, existingBucketDoc.Xattrs[base.SyncXattrName], existingBucketDoc.Xattrs[base.VvXattrName], existingBucketDoc.Xattrs[base.MouXattrName], existingBucketDoc.Xattrs[base.GlobalXattrName], err = existingDoc.MarshalWithXattrs()
		}
	}

	if err != nil {
		return nil, err
	}

	return db.importDoc(ctx, docid, existingDoc.Body(ctx), importOpts.expiry, importOpts.isDelete, importOpts.revSeqNo, existingBucketDoc, importOpts.mode)
}

// recordImportAttempt adds an import that started at startTime to the import attempt stats. It is deferred by
// ImportDocRaw and ImportDoc, which every import goes through, so that the time spent reading the document before
// importDoc runs is counted, and imports that fail at any stage are counted the same way as successful ones. The time is
// added before the count, so anyone who sees the count go up knows that attempt's time is already included.
func (db *DatabaseCollectionWithUser) recordImportAttempt(startTime time.Time) {
	importStats := db.dbStats().SharedBucketImport()
	importStats.ImportAttemptProcessingTime.Add(time.Since(startTime).Nanoseconds())
	importStats.ImportAttemptCount.Add(1)
}

// Import document
//
//	docid  - document key
//	body - marshalled body of document to be imported
//	isDelete - whether the document to be imported is a delete
//	existingDoc - bytes/cas/expiry of the  document to be imported (including xattr when available)
//	mode - ImportMode - ImportFromFeed or ImportOnDemand
func (db *DatabaseCollectionWithUser) importDoc(ctx context.Context, docid string, body Body, expiry *uint32, isDelete bool, revNo uint64, existingDoc *sgbucket.BucketDocument, mode ImportMode) (docOut *Document, err error) {

	base.DebugfCtx(ctx, base.KeyImport, "Attempting to import doc %q...", base.UD(docid))
	importStartTime := time.Now()

	if existingDoc == nil {
		return nil, base.RedactErrorf("No existing doc present when attempting to import %s", base.UD(docid))
	} else if body == nil {
		if !isDelete {
			// only deletes can have an empty (null) body and be imported
			return nil, base.ErrEmptyDocument
		}
		body = Body{}
	}

	newDoc := &Document{
		ID:      docid,
		Deleted: isDelete,
	}

	var newRev string
	var alreadyImportedDoc *Document

	mutationOptions := &sgbucket.MutateInOptions{PreserveExpiry: true}

	docUpdateEvent := Import
	// do not update rev cache for any imports (CBG-4494 and CBG-4550)
	const updateRevCache = false
	docOut, _, err = db.updateAndReturnDoc(ctx, newDoc.ID, true, expiry, mutationOptions, docUpdateEvent, existingDoc, true, updateRevCache, func(doc *Document) (resultDocument *Document, resultAttachmentData updatedAttachments, createNewRevIDSkipped bool, updatedExpiry *uint32, resultErr error) {
		// Perform cas mismatch check first, as we want to identify cas mismatch before triggering migrate handling.
		// If there's a cas mismatch, the doc has been updated since the version that triggered the import.  Handling depends on import mode.
		if doc.Cas != existingDoc.Cas {
			// If this is a feed import, cancel on cas failure (doc has been updated )
			if mode == ImportFromFeed {
				return nil, nil, false, nil, base.ErrImportCasFailure
			}

			// If this is an on-demand import, we want to continue to import the current version of the doc.  Re-initialize existing doc based on the latest doc
			if mode == ImportOnDemand {
				revNo = doc.RevSeqNo
				body = doc.Body(ctx)
				if body == nil {
					return nil, nil, false, nil, base.ErrEmptyDocument
				}

				existingDoc = &sgbucket.BucketDocument{
					Cas: doc.Cas,
				}

				if !mutationOptions.PreserveExpiry {
					// Reload the doc expiry if GoCB is not preserving expiry
					expiry, getExpiryErr := db.dataStore.GetExpiry(ctx, newDoc.ID)
					if getExpiryErr != nil {
						return nil, nil, false, nil, getExpiryErr
					}
					existingDoc.Expiry = expiry
					updatedExpiry = &expiry
				}

				if doc.inlineSyncData {
					existingDoc.Body, err = doc.MarshalBodyAndSync()
				} else {
					existingDoc.Body, err = doc.BodyBytes(ctx)
				}

				if err != nil {
					return nil, nil, false, nil, err
				}
			}
		}

		metadataOnlyUpdate := true
		// If the existing doc is a legacy SG write (_sync in body), check for migrate instead of import.
		_, ok := body[base.SyncPropertyName]
		if ok || doc.inlineSyncData {
			migratedDoc, migrateErr := db.migrateMetadata(ctx, newDoc.ID, existingDoc, mutationOptions)
			if migrateErr != nil {
				return nil, nil, false, updatedExpiry, migrateErr
			}
			// Migration successful, doesn't require import - return ErrDocumentMigrated to cancel import processing
			alreadyImportedDoc = migratedDoc
			return nil, nil, false, updatedExpiry, base.ErrDocumentMigrated
		}

		// Check if the doc has been deleted
		if doc.Cas == 0 {
			base.DebugfCtx(ctx, base.KeyImport, "Document has been removed from the bucket before it could be imported - cancelling import.")
			return nil, nil, false, updatedExpiry, base.ErrImportCancelled
		}

		// If this is a delete, and there is no xattr on the existing doc,
		// we shouldn't import.  (SG purge arriving over DCP feed)
		if isDelete && doc.GetRevTreeID() == "" {
			base.DebugfCtx(ctx, base.KeyImport, "Import not required for delete mutation with no existing SG xattr (SG purge): %s", base.UD(newDoc.ID))
			return nil, nil, false, updatedExpiry, base.ErrImportCancelled
		}

		// Is this doc an SG Write?
		isSgWrite, crc32Match, bodyChanged := doc.IsSGWrite(ctx, existingDoc.Body)
		if crc32Match {
			db.dbStats().Database().Crc32MatchCount.Add(1)
		}

		// If the current version of the doc is an SG write, document has been updated by SG subsequent to the update that triggered this import.
		// Cancel import
		if isSgWrite {
			base.DebugfCtx(ctx, base.KeyImport, "During import, existing doc (%s) identified as SG write.  Canceling import.", base.UD(docid))
			alreadyImportedDoc = doc
			return nil, nil, false, updatedExpiry, base.ErrAlreadyImported
		}

		// If there's a filter function defined, evaluate to determine whether we should import this doc
		importFilter := db.importFilter()
		if importFilter != nil {
			var shouldImport bool
			var err error

			if isDelete && body == nil {
				deleteBody := Body{BodyDeleted: true}
				shouldImport, err = importFilter.EvaluateFunction(ctx, deleteBody)
			} else if isDelete && body != nil {
				deleteBody := body.ShallowCopy()
				deleteBody[BodyDeleted] = true
				shouldImport, err = importFilter.EvaluateFunction(ctx, deleteBody)
			} else {
				shouldImport, err = importFilter.EvaluateFunction(ctx, body)
			}

			if err != nil {
				base.InfofCtx(ctx, base.KeyImport, "Error returned for doc %s while evaluating import function - will not be imported. %s", base.UD(docid), err)
				return nil, nil, false, updatedExpiry, base.ErrImportCancelledFilter
			}
			if !shouldImport {
				base.DebugfCtx(ctx, base.KeyImport, "Doc %s excluded by document import function - will not be imported.", base.UD(docid))
				// TODO: If this document has a current revision (this is a document that was previously mobile-enabled), do additional opt-out processing
				// pending https://github.com/couchbase/sync_gateway/issues/2750
				return nil, nil, false, updatedExpiry, base.ErrImportCancelledFilter
			}
		}

		var rawBodyForRevID []byte
		var wasStripped bool
		if len(existingDoc.Body) > 0 {
			rawBodyForRevID = existingDoc.Body
		} else {
			var bodyWithoutInternalProps Body
			bodyWithoutInternalProps, wasStripped = StripInternalProperties(body)
			rawBodyForRevID, err = base.JSONMarshalCanonical(bodyWithoutInternalProps)
			if err != nil {
				return nil, nil, false, nil, err
			}
		}

		shouldGenerateNewRev := bodyChanged || len(doc.rawUserXattr) == 0

		// If the body has changed then the document has been updated and we should generate a new revision. Otherwise
		// the import was triggered by a user xattr mutation and therefore should not generate a new revision.
		if shouldGenerateNewRev {
			// The active rev is the parent for an import
			parentRev := doc.GetRevTreeID()
			generation, _ := ParseRevID(ctx, parentRev)
			generation++
			newRev = CreateRevIDWithBytes(generation, parentRev, rawBodyForRevID)
			if err != nil {
				return nil, nil, false, updatedExpiry, err
			}
			base.DebugfCtx(ctx, base.KeyImport, "Created new rev ID for doc %q / %q", base.UD(newDoc.ID), newRev)
			// body[BodyRev] = newRev
			newDoc.RevID = newRev
			err := doc.History.addRevision(ctx, newDoc.ID, RevInfo{ID: newRev, Parent: parentRev, Deleted: isDelete})
			if err != nil {
				base.InfofCtx(ctx, base.KeyImport, "Error adding new rev ID for doc %q / %q, Error: %v", base.UD(newDoc.ID), newRev, err)
			}

			// If the previous revision body is available in the rev cache,
			// make a temporary copy in the bucket for other nodes/clusters
			if db.backupOldRev() && doc.GetRevTreeID() != "" {
				backupErr := db.backupPreImportRevision(ctx, newDoc.ID, doc.GetRevTreeID())
				if backupErr != nil {
					base.InfofCtx(ctx, base.KeyImport, "Optimistic backup of previous revision failed due to %s", backupErr)
				}
			}
		} else {
			newDoc.RevID = doc.GetRevTreeID()
		}

		// During import, oldDoc (doc.Body) is nil (since it's not guaranteed to be available)
		doc.RemoveBody()

		newDoc.UpdateBody(body)
		if !wasStripped && !isDelete {
			newDoc._rawBody = rawBodyForRevID
		}

		// Existing attachments are preserved while importing an updated body - we don't (currently) support changing
		// attachments through anything but SG. When importing a "delete" mutation, existing attachments are removed
		// to ensure obsolete attachments are removed from the bucket.
		if isDelete {
			doc.SetAttachments(nil)
		} else {
			newDoc.SetAttachments(doc.Attachments())
		}

		// If this is a metadata-only update, set metadataOnlyUpdate based on old doc's cas and mou
		if metadataOnlyUpdate {
			newDoc.MetadataOnlyUpdate = computeMetadataOnlyUpdate(doc.Cas, revNo, doc.MetadataOnlyUpdate)
		}

		return newDoc, nil, !shouldGenerateNewRev, updatedExpiry, nil
	})

	switch err {
	case base.ErrAlreadyImported, base.ErrDocumentMigrated:
		// If the doc was already imported, we want to return the imported version
		docOut = alreadyImportedDoc
	case nil:
		db.dbStats().SharedBucketImport().ImportCount.Add(1)
		db.collectionStats.ImportCount.Add(1)
		db.dbStats().SharedBucketImport().ImportHighSeq.Set(int64(docOut.SyncData.Sequence))
		db.dbStats().SharedBucketImport().ImportProcessingTime.Add(time.Since(importStartTime).Nanoseconds())
		base.Audit(ctx, base.AuditIDDocumentImport, base.AuditFields{
			base.AuditFieldDocID:      docid,
			base.AuditFieldDocVersion: newRev,
		})
		base.DebugfCtx(ctx, base.KeyImport, "Imported %s (delete=%v) as rev %s", base.UD(newDoc.ID), isDelete, newRev)
	case base.ErrImportCancelled:
		// Import was cancelled (SG purge) - don't return error.
		base.DebugfCtx(ctx, base.KeyImport, "Import cancelled for purged doc %s\n", base.UD(newDoc.ID))
	case base.ErrImportCancelledFilter:
		// Import was cancelled based on import filter.  Return error (required for on-demand write import logic), but don't log as error/warning. Already logged above.
		return nil, err
	case base.ErrImportCasFailure:
		// Import was cancelled due to CAS failure.
		db.dbStats().SharedBucketImport().ImportCancelCAS.Add(1)
		return nil, err
	case base.ErrImportCancelledPurged:
		// Import ignored
		return nil, err
	default:
		// sync function rejections are logged where the sync function runs
		if !errors.Is(err, base.ErrSyncFunctionRejection) {
			base.InfofCtx(ctx, base.KeyImport, "Error importing doc %q: %v", base.UD(newDoc.ID), err)
		}
		db.dbStats().SharedBucketImport().ImportErrorCount.Add(1)
		return nil, err

	}

	return docOut, nil
}

// Migrates document metadata from document body to system xattr.  On CAS failure, retrieves current doc body and retries
// migration if _sync property exists.  If _sync property is not found, returns doc and sets requiresImport to true
func (db *DatabaseCollectionWithUser) migrateMetadata(ctx context.Context, docid string, existingDoc *sgbucket.BucketDocument, opts *sgbucket.MutateInOptions) (docOut *Document, err error) {

	// Unmarshal the existing doc in legacy SG format
	doc, unmarshalErr := unmarshalDocument(docid, existingDoc.Body)
	if unmarshalErr != nil {
		return nil, unmarshalErr
	}
	doc.Cas = existingDoc.Cas

	// If no sync metadata is present, return for import handling
	if !doc.HasValidSyncData() {
		base.InfofCtx(ctx, base.KeyMigrate, "During migrate, doc %q doesn't have valid sync data.", base.UD(docid))
		return doc, fmt.Errorf("not imported, invalid sync data found")
	}

	// Move any large revision bodies to external storage
	err = doc.migrateRevisionBodies(ctx, db.dataStore)
	if err != nil {
		base.InfofCtx(ctx, base.KeyMigrate, "Error migrating revision bodies to external storage, doc %q, (cas=%d), Error: %v", base.UD(docid), doc.Cas, err)
	}

	// Persist the document in xattr format
	value, syncXattr, vvXattr, _, globalXattr, marshalErr := doc.MarshalWithXattrs()
	if marshalErr != nil {
		return nil, marshalErr
	}

	xattrs := map[string][]byte{
		base.SyncXattrName: syncXattr,
	}
	if vvXattr != nil {
		xattrs[base.VvXattrName] = vvXattr
	}
	if globalXattr != nil {
		xattrs[base.GlobalXattrName] = globalXattr
	}

	var casOut uint64
	var writeErr error
	var xattrsToDelete []string
	if doc.hasFlag(channels.Deleted) {
		// Migration of tombstone.  Delete body, update xattrs
		casOut, writeErr = db.dataStore.WriteTombstoneWithXattrs(ctx, docid, existingDoc.Expiry, existingDoc.Cas, xattrs, xattrsToDelete, true, opts)
	} else {
		// Non-tombstone - update doc and xattrs
		casOut, writeErr = db.dataStore.WriteWithXattrs(ctx, docid, existingDoc.Expiry, existingDoc.Cas, value, xattrs, xattrsToDelete, opts)
	}
	if writeErr == nil {
		doc.Cas = casOut
		base.InfofCtx(ctx, base.KeyMigrate, "Successfully migrated doc %q", base.UD(docid))
		return doc, nil
	}

	// If it was a cas mismatch, propagate an error as far up the stack as possible to force a full refresh + retry
	if base.IsCasMismatch(writeErr) {
		return nil, base.ErrCasFailureShouldRetry
	}

	// On any other error, return it as-is since it shouldn't necessarily retry in this case
	return nil, writeErr

}

// backupPreImportRev attempts to make a temporary backup of a revision body if the
// revision is currently resident in the revision cache.  This is the import parallel for
// the temporary revision bodies made during SG writes.  Allows in-flight replications on
// other Sync Gateway nodes to serve the previous revision
// (https://github.com/couchbase/sync_gateway/issues/3740)
func (db *DatabaseCollectionWithUser) backupPreImportRevision(ctx context.Context, docid, revid string) error {

	// If Delta Sync is enabled, this will already be handled by the backup handling used for delta generation
	if db.deltaSyncEnabled() {
		return nil
	}

	previousRev, ok := db.revisionCache.Peek(ctx, docid, revid)
	if !ok {
		return nil
	}

	var kvPairs []base.KVPair
	if len(previousRev.Attachments) > 0 {
		kvPairs = append(kvPairs, base.KVPair{Key: BodyAttachments, Val: previousRev.Attachments})
	}

	if previousRev.Deleted {
		kvPairs = append(kvPairs, base.KVPair{Key: BodyDeleted, Val: true})
	}

	// Stamp _attachments and _deleted into backup
	oldRevJSON, err := base.InjectJSONProperties(previousRev.BodyBytes, kvPairs...)
	if err != nil {
		return err
	}

	setOldRevErr := db.setOldRevisionJSON(ctx, docid, revid, oldRevJSON, previousRev.Deleted, db.oldRevExpirySeconds(), previousRev.Channels)
	if setOldRevErr != nil {
		return fmt.Errorf("Persistence error: %v", setOldRevErr)
	}

	return nil
}

// ////// Import Filter Function

// Compiles a JavaScript event function to a jsImportFilterRunner object.
func newImportFilterRunnerWithLogging(ctx context.Context, funcSource string, timeout time.Duration, errorLogFunc, infoLogFunc func(string)) (sgbucket.JSServerTask, error) {
	importFilterRunner := &jsEventTask{}
	err := importFilterRunner.InitWithLogging(funcSource, timeout, errorLogFunc, infoLogFunc)
	if err != nil {
		return nil, err
	}

	importFilterRunner.After = func(result otto.Value, err error) (any, error) {
		nativeValue, _ := result.Export()
		return nativeValue, err
	}

	return importFilterRunner, nil
}

func newImportFilterRunner(ctx context.Context, funcSource string, timeout time.Duration) (sgbucket.JSServerTask, error) {
	errLogFunc := func(s string) { base.ErrorfCtx(ctx, base.KeyJavascript.String()+": Import %s", base.UD(s)) }
	infoLogFunc := func(s string) { base.InfofCtx(ctx, base.KeyJavascript, "Import %s", base.UD(s)) }
	return newImportFilterRunnerWithLogging(ctx, funcSource, timeout, errLogFunc, infoLogFunc)
}

type ImportFilterFunction struct {
	*sgbucket.JSServer
}

func NewImportFilterFunction(ctx context.Context, fnSource string, timeout time.Duration) *ImportFilterFunction {
	return &ImportFilterFunction{
		JSServer: sgbucket.NewJSServer(ctx, fnSource, timeout, kTaskCacheSize,
			func(ctx context.Context, fnSource string, timeout time.Duration) (sgbucket.JSServerTask, error) {
				return newImportFilterRunner(ctx, fnSource, timeout)
			}),
	}
}

// Calls a jsEventFunction returning an interface{}
func (i *ImportFilterFunction) EvaluateFunction(ctx context.Context, doc Body) (bool, error) {

	result, err := i.Call(ctx, doc)
	if err != nil {
		base.WarnfCtx(ctx, "Unexpected error invoking import filter for document %s - processing aborted, document will not be imported.  Error: %v", base.UD(doc), err)
		return false, err
	}
	ok, err := parseImportFilterOutput(result)
	if err != nil {
		base.WarnfCtx(ctx, "Unexpected error parsing output from import filter for document %s - processing aborted, document will not be imported.  Error: %v", base.UD(doc), err)
	}
	return ok, err
}

// ImportFilterDryRun Runs a document through the import filter and returns a boolean and error
func (db *DatabaseCollectionWithUser) ImportFilterDryRun(ctx context.Context, doc Body, importFn string, errorLogFunc, infoLogFunc func(string)) (bool, error) {

	// fetch configured import filter if one is not specified
	if importFn == "" {
		importFilter := db.importFilter()
		if importFilter == nil {
			return true, nil
		}
		importFn = importFilter.Function()
	}

	// create new import filter runner for this dry run
	jsTimeout := time.Duration(base.DefaultJavascriptTimeoutSecs) * time.Second
	importRunner, err := newImportFilterRunnerWithLogging(ctx, importFn, jsTimeout, errorLogFunc, infoLogFunc)
	if err != nil {
		return false, errors.New("failed to create import filter runner: " + err.Error())
	}
	importOutput, err := importRunner.Call(ctx, doc)
	if err != nil {
		return false, &base.ImportFilterDryRunError{Err: err}
	}

	return parseImportFilterOutput(importOutput)
}

func parseImportFilterOutput(output interface{}) (bool, error) {
	switch result := output.(type) {
	case bool:
		return result, nil
	case string:
		boolResult, err := strconv.ParseBool(result)
		if err != nil {
			return false, err
		}
		return boolResult, nil
	default:
		return false, errors.New("Import filter function returned non-boolean value.")
	}

}

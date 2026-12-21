//  Copyright 2012-Present Couchbase, Inc.
//
//  Use of this software is governed by the Business Source License included
//  in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
//  in that file, in accordance with the Business Source License, use of this
//  software will be governed by the Apache License, Version 2.0, included in
//  the file licenses/APL2.txt.

package rest

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/couchbase/sync_gateway/auth"
	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/channels"
	"github.com/couchbase/sync_gateway/db"
	"github.com/gorilla/mux"
	pkgerrors "github.com/pkg/errors"
)

const kDefaultDBOnlineDelay = 0

const paramDisableOIDCValidation = "disable_oidc_validation"

// GetUsers  - GET /{db}/_user/
const paramNameOnly = "name_only"
const paramLimit = "limit"
const paramDeleted = "deleted"

// ////// DATABASE MAINTENANCE:

// "Create" a database (actually just register an existing bucket)
func (h *handler) handleCreateDB() error {
	h.assertAdminOnly()
	dbName := h.PathVar("newdb")
	dbctx := base.DatabaseLogCtx(h.ctx(), dbName, nil)
	contextNoCancel := base.NewNonCancelCtxForDatabase(dbctx)
	rawBytes, config, err := h.readSanitizeDbConfigJSON()
	if err != nil {
		return err
	}

	validateOIDC := !h.getBoolQuery(paramDisableOIDCValidation)

	if config.Name != "" && dbName != config.Name {
		return base.HTTPErrorf(http.StatusBadRequest, "When providing a name in the JSON body (%s), ensure it matches the name in the path (%s).", config.Name, dbName)
	}

	config.Name = dbName
	if h.server.persistentConfig {
		if err := config.validatePersistentDbConfig(); err != nil {
			return base.NewHTTPError(http.StatusBadRequest, err.Error())
		}

		// No database exists yet, so there is nothing to compare against: a nil existing map marks
		// every provider as new, leaving OIDC validation governed solely by disable_oidc_validation.
		if err := config.OIDCConfig.SetRevalidationFlags(nil); err != nil {
			return base.NewHTTPError(http.StatusBadRequest, err.Error())
		}

		validateReplications := true
		validateClientPartitionWindow := true
		if err := config.validate(h.ctx(), validateOIDC, validateReplications, validateClientPartitionWindow); err != nil {
			return base.NewHTTPError(http.StatusBadRequest, err.Error())
		}

		version, err := GenerateDatabaseConfigVersionID(h.ctx(), "", config)
		if err != nil {
			return err
		}

		bucket := config.GetBucketName()

		// Before computing metadata ID or taking a copy of the "persistedDbConfig", stamp bucket if missing...
		// Ensures all newly persisted configs have a bucket field set to detect bucket moves via backup/restore or XDCR
		if config.Bucket == nil {
			config.Bucket = &bucket
		}

		// Resolve the bucket's bootstrap-doc target before any read/write so a new DB with
		// per-DB use_system_metadata_collection on a blank bucket lands its registry +
		// dbconfig directly in _system._mobile rather than stamping into _default._default.
		// Subsequent bootstrap-doc ops on this bucket reuse the cached decision.
		optInHint := resolveUseSystemMetadataCollection(h.server.Config, config)
		if err := h.server.BootstrapContext.Connection.SetBucketBootstrapTargetHint(h.ctx(), bucket, optInHint); err != nil {
			base.WarnfCtx(h.ctx(), "Failed to resolve bootstrap target for bucket %q: %v", base.MD(bucket), err)
		}

		// Once a bucket's bootstrap metadata has migrated to _system._mobile, every database on it
		// must opt into the system metadata collection. A non-opted-in database would stamp its
		// bootstrap config into _default._default, which peer nodes reading the migrated registry
		// from _system._mobile can never find. Reject the create before persisting anything.
		if !optInHint {
			targetIsSystemMobile, targetErr := h.server.BootstrapContext.Connection.BucketBootstrapTargetIsSystemMobile(h.ctx(), bucket, false)
			if targetErr != nil {
				base.WarnfCtx(h.ctx(), "Unable to determine bootstrap target for bucket %s while validating use_system_metadata_collection for db %s: %v", base.MD(bucket), base.MD(dbName), targetErr)
			} else if targetIsSystemMobile {
				return base.HTTPErrorf(http.StatusBadRequest, "database %s must enable use_system_metadata_collection: bucket %s bootstrap metadata resides in %s", base.MD(dbName), base.MD(bucket), base.MD(base.MobileSystemScopeAndCollectionName().String()))
			}
		}

		metadataID, metadataIDError := h.server.BootstrapContext.ComputeMetadataIDForDbConfig(h.ctx(), config)
		if metadataIDError != nil {
			base.WarnfCtx(h.ctx(), "Unable to compute metadata ID - using standard metadataID.  Error: %v", metadataIDError)
			metadataID = h.server.BootstrapContext.standardMetadataID(config.Name)
		}

		// copy config before setup to persist the raw config the user supplied
		var persistedDbConfig DbConfig
		if err := base.DeepCopyInefficient(&persistedDbConfig, config); err != nil {
			return base.HTTPErrorf(http.StatusInternalServerError, "couldn't create copy of db config: %v", err)
		}

		dbCreds, _ := h.server.Config.DatabaseCredentials[dbName]
		bucketCreds, _ := h.server.Config.BucketCredentials[bucket]
		if err := config.setup(h.ctx(), dbName, h.server.Config.Bootstrap, dbCreds, bucketCreds); err != nil {
			return err
		}

		loadedConfig := DatabaseConfig{
			Version:    version,
			MetadataID: metadataID,
			DbConfig:   *config,
		}

		persistedConfig := DatabaseConfig{
			Version:    version,
			MetadataID: metadataID,
			DbConfig:   persistedDbConfig,
			SGVersion:  base.ProductVersion.String(),
		}

		h.server._databasesLock.Lock()
		defer h.server._databasesLock.Unlock()

		if _, exists := h.server._databases[dbName]; exists {
			return base.HTTPErrorf(http.StatusPreconditionFailed, // what CouchDB returns
				"Duplicate database name %q", dbName)
		}

		_, err = h.server._applyConfig(contextNoCancel, loadedConfig, true, false)
		if err != nil {
			return databaseLoadErrorAsHTTPError(err)
		}

		// now we've started the db successfully, we can persist it to the cluster first checking if this db used to be a corrupt db
		// if it used to be corrupt we need to remove it from the invalid database map on server context and remove the old corrupt config from the bucket
		err = h.removeCorruptConfigIfExists(contextNoCancel.Ctx, bucket, h.server.Config.Bootstrap.ConfigGroupID, dbName)
		if err != nil {
			// we cannot continue on with database creation with possibility of the corrupt database config in the bucket for this db
			// thus we need to unload the requested database config to prevent the cluster being in an inconsistent state
			h.server._removeDatabase(contextNoCancel.Ctx, dbName)
			return err
		}
		cas, err := h.server.BootstrapContext.InsertConfig(contextNoCancel.Ctx, bucket, h.server.Config.Bootstrap.ConfigGroupID, &persistedConfig)
		if err != nil {
			// unload the requested database config to prevent the cluster being in an inconsistent state
			h.server._removeDatabase(contextNoCancel.Ctx, dbName)
			var httpError *base.HTTPError
			if errors.As(err, &httpError) {
				// Collection conflict returned as http error with conflict details
				return err
			} else if errors.Is(err, base.ErrAuthError) {
				return base.HTTPErrorf(http.StatusForbidden, "auth failure accessing provided bucket using bootstrap credentials: %s", bucket)
			} else if errors.Is(err, base.ErrAlreadyExists) {
				// on-demand config load if someone else beat us to db creation
				if _, err := h.server._fetchAndLoadDatabase(contextNoCancel, dbName, false); err != nil {
					base.WarnfCtx(h.ctx(), "Couldn't load database after conflicting create: %v", err)
				}
				return base.HTTPErrorf(http.StatusPreconditionFailed, // what CouchDB returns
					"Duplicate database name %q", dbName)
			}
			return base.HTTPErrorf(http.StatusInternalServerError, "couldn't save database config: %v", err)
		}
		// store the cas in the loaded config after a successful insert
		h.server._dbConfigs[dbName].cfgCas = cas
	} else {
		// Intentionally pass in an empty BootstrapConfig to avoid inheriting any credentials or server when running with a legacy config (CBG-1764)
		if err := config.setup(h.ctx(), dbName, BootstrapConfig{}, nil, nil); err != nil {
			return err
		}

		// load database in-memory for non-persistent nodes
		if _, err := h.server.AddDatabaseFromConfigFailFast(contextNoCancel, DatabaseConfig{DbConfig: *config}); err != nil {
			return databaseLoadErrorAsHTTPError(err)
		}
	}

	configStr, err := redactConfigAsStr(h.ctx(), string(rawBytes))
	if err != nil {
		base.WarnfCtx(h.ctx(), "Error redacting config for audit logging: %v", err)
	}
	base.Audit(h.ctx(), base.AuditIDCreateDatabase,
		base.AuditFields{
			base.AuditFieldDatabase: dbName,
			base.AuditFieldPayload:  configStr,
		},
	)
	return base.HTTPErrorf(http.StatusCreated, "created")
}

// getAuthScopeHandleCreateDB determines the auth scope for a PUT /{db}/ request.
// This is a special case because we don't have a database initialized yet, so we need to infer the bucket from db config.
func getAuthScopeHandleCreateDB(ctx context.Context, h *handler) (bucketName string, err error) {

	// grab a copy of the request body and restore body buffer for later handlers
	bodyJSON, readErr := h.readBody()
	if readErr != nil {
		return "", base.HTTPErrorf(http.StatusInternalServerError, "Unable to read body: %v", readErr)
	}
	// mark the body as already read to avoid double-counting bytes for stats once it gets read again
	h.requestBody.bodyRead = true
	h.requestBody.reader = io.NopCloser(bytes.NewReader(bodyJSON))

	var dbConfigBody struct {
		Bucket string `json:"bucket"`
	}

	bodyJSON, err = sanitiseConfig(ctx, bodyJSON, h.server.Config.Unsupported.AllowDbConfigEnvVars)
	if err != nil {
		return "", err
	}

	d := base.JSONDecoder(bytes.NewBuffer(bodyJSON))
	err = d.Decode(&dbConfigBody)
	if err != nil {
		return "", err
	}

	if dbConfigBody.Bucket == "" {
		dbName := h.PathVar("newdb")
		if dbName == "" {
			return "", base.HTTPErrorf(http.StatusBadRequest, "bucket or db name not specified in request")
		}
		// imply bucket name from db name in path if not in body
		return dbName, nil
	}

	return dbConfigBody.Bucket, nil
}

// Take a DB online, first reload the DB config
func (h *handler) handleDbOnline() error {
	h.assertAdminOnly()
	dbState := atomic.LoadUint32(&h.db.State)
	// If the DB is already transitioning to: online or is online silently return
	if dbState == db.DBOnline || dbState == db.DBStarting {
		return nil
	}

	// If the DB is currently re-syncing return an error asking the user to retry later
	if dbState == db.DBResyncing {
		return base.HTTPErrorf(http.StatusServiceUnavailable, "Database _resync is in progress, this may take some time, try again later")
	}

	body, err := h.readBody()
	if err != nil {
		return err
	}

	var input struct {
		Delay int `json:"delay"`
	}

	input.Delay = kDefaultDBOnlineDelay

	if len(body) > 0 {
		err = base.JSONUnmarshal(body, &input)
		if err != nil {
			return err
		}
	}

	contextNoCancel := base.NewNonCancelCtxForDatabase(h.ctx())

	base.InfofCtx(h.ctx(), base.KeyCRUD, "Taking Database : %v, online in %v seconds", base.MD(h.db.Name), input.Delay)
	// allow db to come online in background in its own goroutine
	go func(ctx base.NonCancellableContext) {
		var err error
		defer func() {
			if err != nil {
				// Reset DB state back to Offline on setup failure to avoid being stuck in DBStarting.
				// CAS rather than store, so a reload that closed this context keeps DBStopping.
				atomic.CompareAndSwapUint32(&h.db.State, db.DBStarting, db.DBOffline)
			}
		}()
		// If the server was closed during the delay, skip the reload entirely.
		// The nil-guard in _getOrAddDatabaseFromConfig is the definitive safety net,
		// but this early check avoids acquiring locks and doing expensive work
		// (bucket connection, index setup) against a torn-down ServerContext.
		select {
		case <-h.server.serverCtx.Done():
			base.InfofCtx(ctx.Ctx, base.KeyCRUD, "Database %v online cancelled: server context closed", base.MD(h.db.Name))
			return
		case <-time.After(time.Duration(input.Delay) * time.Second):
			// continue
		}
		h.db.AccessLock.Lock()
		defer h.db.AccessLock.Unlock()
		if !atomic.CompareAndSwapUint32(&h.db.State, db.DBOffline, db.DBStarting) {
			base.InfofCtx(contextNoCancel.Ctx, base.KeyCRUD, "Unable to take Database : %v online , database must be in Offline state", base.MD(h.db.Name))
			return
		}
		if !h.server.persistentConfig {
			newDbConfig := &DbConfig{StartOffline: new(false)}
			err = h.updateNonPersistentDbConfig(contextNoCancel, h.db.Name, false, false, true, newDbConfig)
			if err != nil {
				base.WarnfCtx(contextNoCancel.Ctx, "database reload failed during db online, Err: %v", err)
				return
			}
		} else {
			var oldConfig DbConfig
			// persistent config here
			// Close doesn't take AccessLock, so it can nil the bucket after the CAS above succeeded.
			bucketRef, open := h.db.BucketIfOpen()
			if !open {
				err = base.RedactErrorf("database %q was closed while being brought online", base.MD(h.db.Name))
				base.InfofCtx(contextNoCancel.Ctx, base.KeyCRUD, "%v", err)
				return
			}
			bucket := bucketRef.GetName()
			dbName := h.db.Name
			var cas uint64
			var updatedDbConfig *DatabaseConfig
			cas, err = h.server.BootstrapContext.UpdateConfig(contextNoCancel.Ctx, bucket, h.server.Config.Bootstrap.ConfigGroupID, dbName, func(bucketDbConfig *DatabaseConfig) (updatedConfig *DatabaseConfig, err error) {
				oldConfig = bucketDbConfig.DbConfig

				// set config to offline false to start online processes
				bucketDbConfig.StartOffline = new(false)

				if err := bucketDbConfig.validateConfigUpdate(contextNoCancel.Ctx, oldConfig, false); err != nil {
					return nil, base.NewHTTPError(http.StatusBadRequest, err.Error())
				}

				bucketDbConfig.Version, err = GenerateDatabaseConfigVersionID(ctx.Ctx, bucketDbConfig.Version, &bucketDbConfig.DbConfig)
				if err != nil {
					return nil, err
				}

				bucketDbConfig.SGVersion = base.ProductVersion.String()
				updatedDbConfig = bucketDbConfig
				return bucketDbConfig, nil
			})
			if err != nil {
				base.WarnfCtx(ctx.Ctx, "database reload failed during db online, Err: %v", err)
				return
			}
			if err = h.updateConfigAndReloadDatabase(contextNoCancel, dbName, bucket, cas, updatedDbConfig); err != nil {
				base.WarnfCtx(ctx.Ctx, "database reload failed during db online, Err: %v", err)
				return
			}
		}
	}(contextNoCancel)

	base.Audit(h.ctx(), base.AuditIDUpdateDatabaseConfig, base.AuditFields{base.AuditFieldPayload: `{"offline": false}`})
	base.Audit(h.ctx(), base.AuditIDDatabaseOnline, nil)

	return nil
}

// Take a DB offline
func (h *handler) handleDbOffline() error {
	h.assertAdminOnly()

	var oldConfig DbConfig
	contextNoCancel := base.NewNonCancelCtxForDatabase(h.ctx())
	// Block until all current calls have returned, including _changes feeds
	h.db.AccessLock.Lock()
	defer h.db.AccessLock.Unlock()

	if atomic.CompareAndSwapUint32(&h.db.State, db.DBOnline, db.DBStopping) {
		if !h.server.persistentConfig {
			newDbConfig := &DbConfig{StartOffline: new(true)}
			err := h.updateNonPersistentDbConfig(contextNoCancel, h.db.Name, false, false, true, newDbConfig)
			if err != nil {
				return err
			}
		} else {
			bucket := h.db.Bucket.GetName()
			dbName := h.db.Name
			var updatedDbConfig *DatabaseConfig
			cas, err := h.server.BootstrapContext.UpdateConfig(contextNoCancel.Ctx, bucket, h.server.Config.Bootstrap.ConfigGroupID, dbName, func(bucketDbConfig *DatabaseConfig) (updatedConfig *DatabaseConfig, err error) {
				oldConfig = bucketDbConfig.DbConfig

				// set config to offline true
				bucketDbConfig.StartOffline = new(true)

				if err := bucketDbConfig.validateConfigUpdate(contextNoCancel.Ctx, oldConfig, false); err != nil {
					return nil, base.NewHTTPError(http.StatusBadRequest, err.Error())
				}

				bucketDbConfig.Version, err = GenerateDatabaseConfigVersionID(contextNoCancel.Ctx, bucketDbConfig.Version, &bucketDbConfig.DbConfig)
				if err != nil {
					return nil, err
				}

				bucketDbConfig.SGVersion = base.ProductVersion.String()
				updatedDbConfig = bucketDbConfig
				return bucketDbConfig, nil
			})
			if err != nil {
				return err
			}
			if err := h.updateConfigAndReloadDatabase(contextNoCancel, dbName, bucket, cas, updatedDbConfig); err != nil {
				return err
			}
		}
	} else {
		dbState := atomic.LoadUint32(&h.db.State)
		// If the DB is already transitioning to: offline or is offline silently return
		if dbState == db.DBOffline || dbState == db.DBResyncing || dbState == db.DBStopping {
			return nil
		}

		msg := "Unable to take Database offline, database must be in Online state but was " + db.RunStateString[dbState]
		if dbState == db.DBOnline {
			msg = "Unable to take Database offline, another operation was already in progress. Please try again."
		}

		base.InfofCtx(contextNoCancel.Ctx, base.KeyCRUD, "%s", msg)
		return base.NewHTTPError(http.StatusServiceUnavailable, msg)
	}
	base.Audit(h.ctx(), base.AuditIDUpdateDatabaseConfig, base.AuditFields{base.AuditFieldPayload: `{"offline": true}`})
	base.Audit(h.ctx(), base.AuditIDDatabaseOffline, nil)
	return nil
}

// handleIndexInit allows async index initialization status to be viewed
func (h *handler) handleGetIndexInit() error {
	b, err := h.db.AsyncIndexInitManager.GetStatus(h.ctx())
	if err != nil {
		return err
	}
	h.writeRawJSON(b)
	return nil
}

type PostIndexInitRequest struct {
	NumPartitions            *uint32 `json:"num_partitions"`
	SeparatePrincipalIndexes *bool   `json:"create_separate_principal_indexes"`
}

func (req PostIndexInitRequest) Validate() error {
	if req.NumPartitions == nil && req.SeparatePrincipalIndexes == nil {
		return base.HTTPErrorf(http.StatusBadRequest, "at least one of num_partitions or create_separate_principal_indexes is required")
	}
	if req.NumPartitions != nil && *req.NumPartitions < 1 {
		return base.HTTPErrorf(http.StatusBadRequest, "num_partitions must be greater than 0")
	}
	return nil
}

// handleIndexInit allows async index initialization to be run or managed
func (h *handler) handlePostIndexInit() error {
	action := cmp.Or(h.getQuery("action"), "start")

	if action == "stop" {
		// Stop (closing the terminator) must happen before Cancel (which sends context.Canceled to doneChan).
		// AsyncIndexInitManager.Run suppresses errors when terminator.IsClosed(); if Cancel fires first,
		// Run may receive the error before the terminator is closed and return it as a real failure.
		if err := h.db.AsyncIndexInitManager.Stop(h.ctx()); err != nil {
			return err
		}
		h.server.DatabaseInitManager.Cancel(h.db.Name, fmt.Sprintf("Initialization stopped by %s", h.rq.URL))
		b, err := h.db.AsyncIndexInitManager.GetStatus(h.ctx())
		if err != nil {
			return err
		}
		h.writeRawJSON(b)
		return nil
	}

	if action != "start" {
		return base.HTTPErrorf(http.StatusBadRequest, "action %q not supported... must be either 'start' or 'stop'", action)
	}

	// This handler runs offline, so the state check in validateAndWriteHeaders doesn't apply. There's
	// no point initialising indexes for a database that is being torn down. Stopping an init is still
	// allowed above, since that doesn't touch the bucket.
	if atomic.LoadUint32(&h.db.State) == db.DBStopping {
		return base.HTTPErrorf(http.StatusServiceUnavailable, "Database is stopping, try again later")
	}

	var req PostIndexInitRequest
	if err := h.readJSONInto(&req); err != nil {
		return err
	}
	if err := req.Validate(); err != nil {
		return err
	}

	currentDbConfig := h.server.GetDatabaseConfig(h.db.Name)

	if h.db.UseViews() {
		return base.HTTPErrorf(http.StatusBadRequest, "_index_init is a GSI-only feature and is not supported when using views")
	}

	var newDbConfig DatabaseConfig
	if err := base.DeepCopyInefficient(&newDbConfig, currentDbConfig); err != nil {
		return err
	}
	newDbConfig.Index.NumPartitions = req.NumPartitions

	scopes := make([]string, 0, len(newDbConfig.Scopes)+2)
	for scope := range newDbConfig.Scopes {
		scopes = append(scopes, scope)
	}
	// include _default because a named scope can still initialize metadata indexes in _default._default, and
	// _mobile because metadata indexes are initialized in the _mobile collection
	scopes = append(scopes, base.DefaultScope, base.SystemScope)
	statusTracker := db.NewIndexStatusTracker(scopes...)

	var statusCallback CollectionCallbackFunc = func(dbName string, scName base.ScopeAndCollectionName, status db.CollectionIndexStatus) {
		statusTracker.Set(scName, status)
		if err := h.db.AsyncIndexInitManager.UpdateStatusClusterAware(h.ctx()); err != nil {
			base.WarnfCtx(h.ctx(), "Unable to update async index job status on cluster : %v", err)
		}
	}

	useLegacySyncDocsIndex := h.db.UseLegacySyncDocsIndex()
	if req.SeparatePrincipalIndexes != nil {
		useLegacySyncDocsIndex = !(*req.SeparatePrincipalIndexes)
	}
	// Skip metadata index initialization on _default._default if it has been dropped (e.g. after a
	// completed metadata migration) — building indexes on a missing collection would retry until the
	// op times out. Default to attempting init on _default if existence can't be determined.
	// The state check above is a point-in-time read and this handler holds no AccessLock, so the
	// database can still be closed underneath us before we get here.
	bucket, open := h.db.BucketIfOpen()
	if !open {
		return base.HTTPErrorf(http.StatusServiceUnavailable, "Database is stopping, try again later")
	}
	defaultCollectionPresent := true
	if exists, existsErr := defaultCollectionExists(h.ctx(), bucket); existsErr != nil {
		base.WarnfCtx(h.ctx(), "db:%s unable to determine whether _default._default exists while reinitializing indexes: %v — will attempt index init on _default", base.MD(h.db.Name), existsErr)
	} else {
		defaultCollectionPresent = exists
	}

	done, err := h.server.DatabaseInitManager.InitializeDatabaseWithStatusCallback(h.ctx(), h.server.initialStartupConfig, &newDbConfig, statusCallback, useLegacySyncDocsIndex, defaultCollectionPresent, h.db.MetadataMigrationComplete(h.ctx()))
	if err != nil {
		return err
	}

	opts := db.AsyncIndexInitOptions{
		StatusTracker: statusTracker,
		DoneChan:      done,
	}
	err = h.db.AsyncIndexInitManager.Start(h.ctx(), opts)
	if err != nil {
		return err
	}

	b, err := h.db.AsyncIndexInitManager.GetStatus(h.ctx())
	if err != nil {
		return err
	}
	h.writeRawJSON(b)
	return nil
}

// Get admin database info
func (h *handler) handleGetDbConfig() error {
	if redact, _ := h.getOptBoolQuery("redact", true); !redact {
		return base.HTTPErrorf(http.StatusBadRequest, "redact=false is no longer supported")
	}

	// load config from bucket once for:
	// - Populate an up to date ETag header
	// - Applying if refresh_config is set
	// - Returning if include_runtime=false
	var responseConfig *DbConfig
	if h.server.BootstrapContext.Connection != nil {
		found, dbConfig, err := h.server.fetchDatabase(h.ctx(), h.db.Name)
		if err != nil {
			return err
		}

		if !found || dbConfig == nil {
			return base.HTTPErrorf(http.StatusNotFound, "database config not found")
		}

		h.setEtag(dbConfig.Version)
		// refresh_config=true forces the config loaded out of the bucket to be applied on the node
		if h.getBoolQuery("refresh_config") && h.server.BootstrapContext.Connection != nil {
			// set cas=0 to force a refresh
			dbConfig.cfgCas = 0
			h.server.applyConfigs(h.ctx(), map[string]DatabaseConfig{h.db.Name: *dbConfig})
		}

		responseConfig = &dbConfig.DbConfig

		// Strip out bootstrap credentials that are stamped into the config
		responseConfig.Username = ""
		responseConfig.Password = ""
		responseConfig.CACertPath = ""
		responseConfig.KeyPath = ""
		responseConfig.CertPath = ""
	} else {
		// non-persistent mode just returns running database config
		responseConfig = h.server.GetDbConfig(h.db.Name)
	}

	// include_runtime controls whether to return the raw bucketDbConfig, or the runtime version populated with default values, etc.
	includeRuntime, _ := h.getOptBoolQuery("include_runtime", false)
	if includeRuntime {

		var err error
		responseConfig, err = runtimeDbConfig(h.server.Config, h.server.GetDbConfig(h.db.Name), h.db.DatabaseContext)
		if err != nil {
			return err
		}
	}

	// defensive check - there could've been an in-flight request to remove the database between entering the handler and getting the config above.
	if responseConfig == nil {
		return base.HTTPErrorf(http.StatusNotFound, "database config not found")
	}

	var err error
	responseConfig, err = responseConfig.Redacted(h.ctx())
	if err != nil {
		return err
	}

	// include_javascript=false omits config fields that contain javascript code
	includeJavascript, _ := h.getOptBoolQuery("include_javascript", true)
	if !includeJavascript {
		responseConfig.Sync = nil
		responseConfig.ImportFilter = nil
		if responseConfig.EventHandlers != nil {
			for _, evt := range responseConfig.EventHandlers.DocumentChanged {
				evt.Filter = ""
			}
			for _, evt := range responseConfig.EventHandlers.DBStateChanged {
				evt.Filter = ""
			}
		}
	}

	base.Audit(h.ctx(), base.AuditIDReadDatabaseConfig, nil)
	h.writeJSON(responseConfig)
	return nil
}

type RunTimeServerConfigResponse struct {
	*StartupConfig
	RuntimeInformation `json:"runtime_information"`
	Databases          map[string]*DbConfig `json:"databases"`
}

// RuntimeInformation is a struct that holds runtime-only info in without interfering or being lost inside the actual StartupConfig properties.
type RuntimeInformation struct {
	ClusterUUID string `json:"cluster_uuid"`
}

// Get admin config info
func (h *handler) handleGetConfig() error {
	if redact, _ := h.getOptBoolQuery("redact", true); !redact {
		return base.HTTPErrorf(http.StatusBadRequest, "redact=false is no longer supported")
	}

	includeRuntime, _ := h.getOptBoolQuery("include_runtime", false)
	if includeRuntime {
		cfg := RunTimeServerConfigResponse{}
		var err error

		allDbNames := h.server.AllDatabaseNames()
		databaseMap := make(map[string]*DbConfig, len(allDbNames))
		cfg.StartupConfig, err = h.server.Config.Redacted()
		if err != nil {
			return err
		}

		for _, dbName := range allDbNames {
			// defensive check - in-flight requests could've removed this database since we got the name of it
			dbConfig := h.server.GetDbConfig(dbName)
			if dbConfig == nil {
				continue
			}

			database, err := h.server.GetDatabase(h.ctx(), dbName)
			if err != nil {
				return err
			}

			dbConfig, err = runtimeDbConfig(h.server.Config, dbConfig, database)
			if err != nil {
				return err
			}

			databaseMap[dbName], err = dbConfig.Redacted(h.ctx())
			if err != nil {
				return err
			}
		}

		// grab cluster uuid for runtime config
		clusterUUID, err := h.server.getClusterUUID(h.ctx())
		if err != nil {
			base.InfofCtx(h.ctx(), base.KeyConfig, "Could not determine cluster UUID: %s", err)
		}
		cfg.ClusterUUID = clusterUUID

		// because loggers can be changed at runtime, we need to work backwards to get the config that would've created the actually running instances
		cfg.Logging = *base.BuildLoggingConfigFromLoggers(h.server.Config.Logging)
		cfg.Databases = databaseMap

		h.writeJSON(cfg)
	} else {
		cfg, err := h.server.initialStartupConfig.Redacted()
		if err != nil {
			return err
		}
		h.writeJSON(cfg)
	}

	return nil
}

func (h *handler) handlePutConfig() error {

	type FileLoggerPutConfig struct {
		Enabled *bool `json:"enabled,omitempty"`
	}

	type ConsoleLoggerPutConfig struct {
		LogLevel *base.LogLevel `json:"log_level,omitempty"`
		LogKeys  []string       `json:"log_keys,omitempty"`
	}

	// Probably need to make our own to remove log file path / redaction level
	type ServerPutConfig struct {
		Logging struct {
			Console *ConsoleLoggerPutConfig `json:"console,omitempty"`
			Error   FileLoggerPutConfig     `json:"error"`
			Warn    FileLoggerPutConfig     `json:"warn"`
			Info    FileLoggerPutConfig     `json:"info"`
			Debug   FileLoggerPutConfig     `json:"debug"`
			Trace   FileLoggerPutConfig     `json:"trace"`
			Stats   FileLoggerPutConfig     `json:"stats"`
			Audit   FileLoggerPutConfig     `json:"audit"`
		} `json:"logging"`
		ReplicationLimit *int `json:"max_concurrent_replications,omitempty"`
	}

	var config ServerPutConfig
	err := base.WrapJSONUnknownFieldErr(ReadJSONFromMIMERawErr(h.rq.Header, h.requestBody, &config))
	if err != nil {
		if pkgerrors.Cause(err) == base.ErrUnknownField {
			return base.HTTPErrorf(http.StatusBadRequest, "Unable to configure given options at runtime: %v", err)
		}
		return err
	}

	// Go over all loggers and use
	if config.Logging.Console != nil {
		if config.Logging.Console.LogLevel != nil {
			base.ConsoleLogLevel().Set(*config.Logging.Console.LogLevel)
		}

		if config.Logging.Console.LogKeys != nil {
			testMap := make(map[string]bool)
			for _, key := range config.Logging.Console.LogKeys {
				testMap[key] = true
			}

			base.UpdateLogKeys(h.ctx(), testMap, true)
		}
	}

	if config.Logging.Error.Enabled != nil {
		base.EnableErrorLogger(*config.Logging.Error.Enabled)
	}

	if config.Logging.Warn.Enabled != nil {
		base.EnableWarnLogger(*config.Logging.Warn.Enabled)
	}

	if config.Logging.Info.Enabled != nil {
		base.EnableInfoLogger(*config.Logging.Info.Enabled)
	}

	if config.Logging.Debug.Enabled != nil {
		base.EnableDebugLogger(*config.Logging.Debug.Enabled)
	}

	if config.Logging.Trace.Enabled != nil {
		base.EnableTraceLogger(*config.Logging.Trace.Enabled)
	}

	if config.Logging.Stats.Enabled != nil {
		base.EnableStatsLogger(*config.Logging.Stats.Enabled)
	}

	if config.Logging.Audit.Enabled != nil {
		base.EnableAuditLogger(h.ctx(), *config.Logging.Audit.Enabled)
	}

	if config.ReplicationLimit != nil {
		if *config.ReplicationLimit < 0 {
			return base.HTTPErrorf(http.StatusBadRequest, "replication limit cannot be less than 0")
		}
		h.server.Config.Replicator.MaxConcurrentReplications = *config.ReplicationLimit
		h.server.ActiveReplicationsCounter.lock.Lock()
		h.server.ActiveReplicationsCounter.activeReplicatorLimit = *config.ReplicationLimit
		h.server.ActiveReplicationsCounter.lock.Unlock()
	}

	return base.HTTPErrorf(http.StatusOK, "Updated")
}

// updateConfigAndReloadDatabase applies the post-UpdateConfig steps shared by several handlers: it stamps
// the CAS on the config, runs setup (credential injection etc.), acquires _databasesLock and reloads
// the database. ctx must be non-cancellable because it is used inside a goroutine or across long-lived
// operations.
func (h *handler) updateConfigAndReloadDatabase(ctx base.NonCancellableContext, dbName, bucket string, cas uint64, updatedDbConfig *DatabaseConfig) error {
	updatedDbConfig.cfgCas = cas

	dbCreds, _ := h.server.Config.DatabaseCredentials[dbName]
	bucketCreds, _ := h.server.Config.BucketCredentials[bucket]
	if err := updatedDbConfig.setup(ctx.Ctx, dbName, h.server.Config.Bootstrap, dbCreds, bucketCreds); err != nil {
		return err
	}

	h.server._databasesLock.Lock()
	defer h.server._databasesLock.Unlock()

	// TODO: Dynamic update instead of reload
	return h.server._reloadDatabaseWithConfig(ctx, *updatedDbConfig, false, false)
}

func (h *handler) updateNonPersistentDbConfig(ctx base.NonCancellableContext, dbName string, validateOIDC, validateConfigUpdate, mergeConfig bool, dbConfig *DbConfig) error {
	updatedDbConfig := &DatabaseConfig{}
	oldDBConfig := h.server.GetDatabaseConfig(dbName).DatabaseConfig.DbConfig
	updatedDbConfig.DbConfig = oldDBConfig
	if mergeConfig {
		base.TracefCtx(ctx.Ctx, base.KeyConfig, "merging upserted config into bucket config")
		if err := base.ConfigMerge(&updatedDbConfig.DbConfig, dbConfig); err != nil {
			return err
		}
	} else {
		base.TracefCtx(ctx.Ctx, base.KeyConfig, "using config as-is without merge")
		updatedDbConfig.DbConfig = *dbConfig
	}
	// only validate config update if we need to.
	if validateConfigUpdate {
		err := updatedDbConfig.validateConfigUpdate(ctx.Ctx, oldDBConfig,
			validateOIDC)
		if err != nil {
			return base.NewHTTPError(http.StatusBadRequest, err.Error())
		}
	}

	dbCreds, _ := h.server.Config.DatabaseCredentials[dbName]
	if err := updatedDbConfig.setup(ctx.Ctx, dbName, h.server.Config.Bootstrap, dbCreds, nil); err != nil {
		return err
	}
	if err := h.server.ReloadDatabaseWithConfig(ctx, *updatedDbConfig); err != nil {
		return err
	}
	return nil
}

// handlePutDbConfig Upserts a new database config
func (h *handler) handlePutDbConfig() (err error) {
	h.assertAdminOnly()
	contextNoCancel := base.NewNonCancelCtxForDatabase(h.ctx())

	var dbConfig *DbConfig

	auditFields := base.AuditFields{}
	if h.permissionsResults[PermUpdateDb.PermissionName] {
		// user authorized to change all fields
		var err error
		var rawBytes []byte
		rawBytes, dbConfig, err = h.readSanitizeDbConfigJSON()
		if err != nil {
			return err
		}
		configStr, err := redactConfigAsStr(h.ctx(), string(rawBytes))
		if err != nil {
			base.WarnfCtx(h.ctx(), "Error redacting config for audit logging: %v", err)
		}
		auditFields[base.AuditFieldPayload] = configStr
	} else {
		hasAuthPerm := h.permissionsResults[PermConfigureAuth.PermissionName]
		hasSyncPerm := h.permissionsResults[PermConfigureSyncFn.PermissionName]
		var rawBytes []byte
		rawBytes, err := io.ReadAll(h.requestBody)
		if err != nil {
			return err
		}
		configStr, err := redactConfigAsStr(h.ctx(), string(rawBytes))
		if err != nil {
			base.WarnfCtx(h.ctx(), "Error redacting config for audit logging: %v", err)
		}
		auditFields[base.AuditFieldPayload] = configStr

		var mapDbConfig map[string]any
		err = ReadJSONFromMIMERawErr(h.rq.Header, io.NopCloser(bytes.NewReader(rawBytes)), &mapDbConfig)
		if err != nil {
			return err
		}

		unknownFileKeys := make([]string, 0)
		for key, _ := range mapDbConfig {
			if key == "sync" && hasSyncPerm || key == "guest" && hasAuthPerm {
				continue
			}
			unknownFileKeys = append(unknownFileKeys, key)
		}

		if len(unknownFileKeys) > 0 {
			return base.HTTPErrorf(http.StatusForbidden, "not authorized to update field: %s", strings.Join(unknownFileKeys, ","))
		}

		err = ReadJSONFromMIMERawErr(h.rq.Header, io.NopCloser(bytes.NewReader(rawBytes)), &dbConfig)
		if err != nil {
			return err
		}
	}

	bucket := h.db.Bucket.GetName()
	if dbConfig.Bucket != nil {
		bucket = *dbConfig.Bucket
	}

	// Set dbName based on path value (since db doesn't necessarily exist), and update in incoming config in case of insert
	dbName := h.PathVar("db")
	if dbConfig.Name != "" && dbName != dbConfig.Name {
		return base.HTTPErrorf(http.StatusBadRequest, "Cannot update database name. "+
			"This requires removing and re-creating the database with a new name")
	}

	if dbConfig.Name == "" {
		dbConfig.Name = dbName
	}

	validateOIDC := !h.getBoolQuery(paramDisableOIDCValidation)

	validateReplications := true
	// validateConfigUpdate checks client_partition_window_secs against the saved config.
	validateClientPartitionWindow := false
	err = dbConfig.validate(h.ctx(), validateOIDC, validateReplications, validateClientPartitionWindow)
	if err != nil {
		return base.NewHTTPError(http.StatusBadRequest, err.Error())
	}

	if !h.server.persistentConfig {
		err = h.updateNonPersistentDbConfig(contextNoCancel, dbName, validateOIDC, true, false, dbConfig)
		if err != nil {
			return err
		}
		base.Audit(h.ctx(), base.AuditIDUpdateDatabaseConfig, auditFields)
		return base.HTTPErrorf(http.StatusCreated, "updated")
	}

	// As a create does, load the config before persisting it, so that a config that cannot load never reaches the bucket.
	_, loadedDbConfig, err := h.server.BootstrapContext.getRegistryAndDatabase(h.ctx(), bucket, h.server.Config.Bootstrap.ConfigGroupID, dbName)
	if err != nil {
		return h.rollBackDbConfigUpdate(contextNoCancel, bucket, dbName, err)
	}
	if loadedDbConfig == nil {
		return h.rollBackDbConfigUpdate(contextNoCancel, bucket, dbName, base.ErrNotFound)
	}
	previousAuditEnabled, _ := loadedDbConfig.IsAuditLoggingEnabled()
	if err := h.mergeDbConfigUpdate(loadedDbConfig, dbConfig, validateOIDC); err != nil {
		return h.rollBackDbConfigUpdate(contextNoCancel, bucket, dbName, err)
	}
	if err := h.loadDbConfig(contextNoCancel, bucket, dbName, loadedDbConfig); err != nil {
		return h.rollBackDbConfigUpdate(contextNoCancel, bucket, dbName, err)
	}

	updatedDbConfig := loadedDbConfig
	cas, err := h.server.BootstrapContext.UpdateConfig(h.ctx(), bucket, h.server.Config.Bootstrap.ConfigGroupID, dbConfig.Name, func(bucketDbConfig *DatabaseConfig) (*DatabaseConfig, error) {
		if bucketDbConfig.cfgCas == loadedDbConfig.cfgCas {
			return loadedDbConfig, nil
		}
		// Another node updated the config during the load. Merge onto its config and check it without loading it,
		// so that a retry does not hold a slow load between reading and writing the registry.
		previousAuditEnabled, _ = bucketDbConfig.IsAuditLoggingEnabled()
		if err := h.mergeDbConfigUpdate(bucketDbConfig, dbConfig, validateOIDC); err != nil {
			return nil, err
		}
		if _, err := dbcOptionsFromConfig(h.ctx(), h.server, &bucketDbConfig.DbConfig, dbName); err != nil {
			return nil, err
		}
		updatedDbConfig = bucketDbConfig
		return bucketDbConfig, nil
	})
	if err != nil {
		return h.rollBackDbConfigUpdate(contextNoCancel, bucket, dbName, err)
	}
	if updatedDbConfig != loadedDbConfig {
		if err := h.updateConfigAndReloadDatabase(contextNoCancel, dbName, bucket, cas, updatedDbConfig); err != nil {
			return err
		}
	}
	updatedAuditEnabled, updatedAuditEvents := updatedDbConfig.IsAuditLoggingEnabled()
	auditDbAuditEnabled(h.ctx(), dbName, previousAuditEnabled, updatedAuditEnabled, updatedAuditEvents)
	// store the cas in the loaded config after a successful update
	h.setEtag(updatedDbConfig.Version)
	h.server._databasesLock.Lock()
	defer h.server._databasesLock.Unlock()
	// Another request or the config poller can remove or reload the database after this update loaded it.
	if loadedConfig, ok := h.server._dbConfigs[dbName]; ok && loadedConfig.Version == updatedDbConfig.Version {
		loadedConfig.cfgCas = cas
	}

	base.Audit(h.ctx(), base.AuditIDUpdateDatabaseConfig, auditFields)
	return base.HTTPErrorf(http.StatusCreated, "updated")
}

// mergeDbConfigUpdate applies update to bucketDbConfig in place, as a merge for a POST or a replace for a PUT.
func (h *handler) mergeDbConfigUpdate(bucketDbConfig *DatabaseConfig, update *DbConfig, validateOIDC bool) error {
	if h.headerDoesNotMatchEtag(bucketDbConfig.Version) {
		return base.HTTPErrorf(http.StatusPreconditionFailed, "Provided If-Match header does not match current config version")
	}
	oldBucketDbConfig := bucketDbConfig.DbConfig
	previousCollectionMap := bucketDbConfig.Scopes.CollectionMap()

	// Snapshot the persisted providers before the merge below, to compare against when deciding
	// which providers need revalidating. This has to be a deep copy: oldBucketDbConfig is a
	// shallow copy, so on a POST its provider map is the same one ConfigMerge mutates in place,
	// and every provider would then compare as unchanged.
	//
	// The persisted config is the right basis rather than this node's loaded one - another node
	// may have updated the config in the bucket and this node not polled it yet, which would
	// otherwise mean comparing against a stale view.
	var persistedOIDCProviders auth.OIDCProviderMap
	if oldBucketDbConfig.OIDCConfig != nil {
		if err := base.DeepCopyInefficient(&persistedOIDCProviders, oldBucketDbConfig.OIDCConfig.Providers); err != nil {
			return err
		}
	}

	if h.rq.Method == http.MethodPost {
		base.TracefCtx(h.ctx(), base.KeyConfig, "merging upserted config into bucket config")
		if err := base.ConfigMerge(&bucketDbConfig.DbConfig, update); err != nil {
			return err
		}
	} else {
		base.TracefCtx(h.ctx(), base.KeyConfig, "using config as-is without merge")
		bucketDbConfig.DbConfig = *update
	}

	// Update ImportVersion if new collections are being added to the database
	if bucketDbConfig.Scopes.HasNewCollection(previousCollectionMap) {
		bucketDbConfig.ImportVersion++
		base.InfofCtx(h.ctx(), base.KeyConfig, "Import version incremented to %d, new collections detected", bucketDbConfig.ImportVersion)
	}

	if err := update.validatePersistentDbConfig(); err != nil {
		return base.NewHTTPError(http.StatusBadRequest, err.Error())
	}
	// Mark only the providers that are new or changed relative to the persisted config, so an
	// update that leaves a provider untouched does not re-run discovery against it. Done on the
	// merged config, so on a POST it also covers providers carried over from the bucket.
	if err := bucketDbConfig.OIDCConfig.SetRevalidationFlags(persistedOIDCProviders); err != nil {
		return base.NewHTTPError(http.StatusBadRequest, err.Error())
	}

	if err := bucketDbConfig.validateConfigUpdate(h.ctx(), oldBucketDbConfig, validateOIDC); err != nil {
		return base.NewHTTPError(http.StatusBadRequest, err.Error())
	}

	version, err := GenerateDatabaseConfigVersionID(h.ctx(), bucketDbConfig.Version, &bucketDbConfig.DbConfig)
	if err != nil {
		return err
	}
	bucketDbConfig.Version = version

	bucketDbConfig.SGVersion = base.ProductVersion.String()
	return nil
}

// loadDbConfig loads config on this node without persisting it.
func (h *handler) loadDbConfig(ctx base.NonCancellableContext, bucket, dbName string, config *DatabaseConfig) error {
	// take a copy to stamp credentials and load before we persist
	var tmpConfig DatabaseConfig
	if err := base.DeepCopyInefficient(&tmpConfig, config); err != nil {
		return err
	}

	// we need to set the new dbConfig cfgCas to the old version to avoid the background task polling server for config changes from reloading a
	// previous persisted config during the update dbConfig process
	tmpConfig.cfgCas = config.cfgCas
	dbCreds, _ := h.server.Config.DatabaseCredentials[dbName]
	bucketCreds, _ := h.server.Config.BucketCredentials[bucket]
	if err := tmpConfig.setup(h.ctx(), dbName, h.server.Config.Bootstrap, dbCreds, bucketCreds); err != nil {
		return err
	}
	return h.server.ReloadDatabaseWithConfig(ctx, tmpConfig)
}

// rollBackDbConfigUpdate reloads the config in the bucket after a failed update, and returns the update's error.
func (h *handler) rollBackDbConfigUpdate(ctx base.NonCancellableContext, bucket, dbName string, err error) error {
	base.WarnfCtx(h.ctx(), "Couldn't update config for database - rolling back: %v", err)
	h.server._databasesLock.Lock()
	defer h.server._databasesLock.Unlock()
	// failed to start the new database config - rollback and return the original error for the user
	// pass forceReload flag down stack to reset the cas to force the reload of the previous config from the bucket
	found, fetchErr := h.server._fetchAndLoadDatabase(ctx, dbName, true)
	if found {
		return err
	}
	// The fetch also reports a failed read as not found, so confirm in the bucket that the config is gone. TODO: CBG-6298
	_, bucketDbConfig, lookupErr := h.server.BootstrapContext.getRegistryAndDatabase(ctx.Ctx, bucket, h.server.Config.Bootstrap.ConfigGroupID, dbName)
	if lookupErr == nil && bucketDbConfig == nil {
		h.server._removeDatabase(ctx.Ctx, dbName)
		return err
	}
	base.WarnfCtx(h.ctx(), "got error rolling back database %q after failed update: %v", base.UD(dbName), errors.Join(fetchErr, lookupErr))
	return err
}

type HandleDbAuditConfigBody struct {
	Enabled       *bool                        `json:"enabled,omitempty"`
	Events        map[string]any               `json:"events,omitempty"`
	DisabledUsers []base.AuditLoggingPrincipal `json:"disabled_users,omitempty"`
	DisabledRoles []base.AuditLoggingPrincipal `json:"disabled_roles,omitempty"`
}

type HandleDbAuditConfigBodyVerboseEvent struct {
	Name        *string `json:"name,omitempty"`
	Description *string `json:"description,omitempty"`
	Enabled     *bool   `json:"enabled,omitempty"`
	Filterable  *bool   `json:"filterable,omitempty"`
}

// GET audit config for database
func (h *handler) handleGetDbAuditConfig() error {
	h.assertAdminOnly()

	showOnlyFilterable := h.getBoolQuery("filterable")
	verbose := h.getBoolQuery("verbose")

	var (
		etagVersion          string
		dbAuditEnabled       bool
		dbAuditDisabledUsers []base.AuditLoggingPrincipal
		dbAuditDisabledRoles []base.AuditLoggingPrincipal
		enabledEvents        = make(map[base.AuditID]struct{})
	)

	if h.server.BootstrapContext.Connection != nil {
		found, dbConfig, err := h.server.fetchDatabase(h.ctx(), h.db.Name)
		if err != nil {
			return err
		}

		if !found {
			return base.HTTPErrorf(http.StatusNotFound, "database config not found")
		}

		etagVersion = dbConfig.Version

		runtimeConfig, err := MergeDatabaseConfigWithDefaults(h.server.Config, &dbConfig.DbConfig)
		if err != nil {
			return err
		}

		// grab runtime version of config, so that we can see what events would be enabled
		if runtimeConfig.Logging != nil && runtimeConfig.Logging.Audit != nil {
			dbAuditEnabled = base.ValDefault(runtimeConfig.Logging.Audit.Enabled, false)
			if runtimeConfig.Logging.Audit.EnabledEvents != nil {
				for _, event := range *runtimeConfig.Logging.Audit.EnabledEvents {
					enabledEvents[base.AuditID(event)] = struct{}{}
				}
			}
			dbAuditDisabledUsers = runtimeConfig.Logging.Audit.DisabledUsers
			dbAuditDisabledRoles = runtimeConfig.Logging.Audit.DisabledRoles
		}
	} else {
		return base.HTTPErrorf(http.StatusServiceUnavailable, "audit config not available in non-persistent mode")
	}

	events := make(map[string]any, len(base.AuditEvents))
	for id, descriptor := range base.AuditEvents {
		// skip global and non-filterable events
		if descriptor.IsGlobalEvent || (showOnlyFilterable && !descriptor.FilteringPermitted) {
			continue
		}

		idStr := id.String()
		_, eventEnabled := enabledEvents[id]

		if verbose {
			events[idStr] = HandleDbAuditConfigBodyVerboseEvent{
				Name:        stringPtrOrNil(descriptor.Name),
				Description: stringPtrOrNil(descriptor.Description),
				Enabled:     &eventEnabled,
				Filterable:  new(descriptor.FilteringPermitted),
			}
		} else {
			events[idStr] = &eventEnabled
		}
	}

	resp := HandleDbAuditConfigBody{
		Enabled:       &dbAuditEnabled,
		Events:        events,
		DisabledUsers: dbAuditDisabledUsers,
		DisabledRoles: dbAuditDisabledRoles,
	}

	h.setEtag(etagVersion)
	h.writeJSON(resp)
	return nil
}

// PUT/POST audit config for database
func (h *handler) handlePutDbAuditConfig() error {

	var bodyRaw []byte
	var previousAuditEnabled, updatedAuditEnabled bool
	var updatedAuditEvents []uint
	err := h.mutateDbConfig(func(config *DbConfig) error {
		previousAuditEnabled, _ = config.IsAuditLoggingEnabled()
		bodyRaw, err := h.readBody()
		if err != nil {
			return err
		}
		var body HandleDbAuditConfigBody
		if err := base.JSONUnmarshal(bodyRaw, &body); err != nil {
			return err
		}

		// isReplace if the request is a PUT, and we want to overwrite existing config
		isReplace := h.rq.Method == http.MethodPut

		// This API endpoint takes audit config in a format that does not match the actual DbConfig stored, so translate the request here.
		toChange := make(map[base.AuditID]bool, len(body.Events))
		var multiError *base.MultiError
		for id, val := range body.Events {
			// find the event
			auditID, err := base.ParseAuditID(id)
			if err != nil {
				multiError = multiError.Append(fmt.Errorf("invalid audit event ID: %q", id))
				continue
			}
			_, ok := base.AuditEvents[auditID]
			if !ok {
				multiError = multiError.Append(fmt.Errorf("unknown audit event ID: %q", auditID))
				continue
			}

			var eventEnabled bool
			switch valT := val.(type) {
			case bool:
				eventEnabled = valT
			case map[string]any:
				// verbose format
				eventEnabled = valT["enabled"].(bool)
			}

			// check if explicitly disabled events are allowed to be filtered
			// we'll ensure that non-filterable events are always considered enabled at runtime instead of at config persistence time
			// this will ensure we are able to add events in the future that are non-filterable and have them work correctly
			if e, ok := base.AuditEvents[auditID]; !ok {
				multiError = multiError.Append(fmt.Errorf("unknown audit event ID: %q", auditID))
			} else if e.IsGlobalEvent {
				multiError = multiError.Append(fmt.Errorf("event %q is not configurable at the database level", auditID))
			} else if !e.FilteringPermitted && !eventEnabled {
				multiError = multiError.Append(fmt.Errorf("event %q is not filterable and cannot be disabled", auditID))
			} else {
				toChange[auditID] = eventEnabled
			}
		}
		if err := multiError.ErrorOrNil(); err != nil {
			return base.HTTPErrorf(http.StatusBadRequest, "couldn't update audit configuration: %s", err)
		}

		if config.Logging == nil {
			config.Logging = &DbLoggingConfig{}
		}
		if config.Logging.Audit == nil {
			config.Logging.Audit = &DbAuditLoggingConfig{}
		}

		mutateConfigFromDbAuditConfigBody(isReplace, config.Logging.Audit, &body, toChange)
		updatedAuditEnabled, updatedAuditEvents = config.IsAuditLoggingEnabled()
		return nil
	})
	if err != nil {
		return err
	}

	auditDbAuditEnabled(h.ctx(), h.db.Name, previousAuditEnabled, updatedAuditEnabled, updatedAuditEvents)
	base.Audit(h.ctx(), base.AuditIDAuditConfigChanged, base.AuditFields{
		base.AuditFieldAuditScope: "db",
		base.AuditFieldPayload:    string(bodyRaw),
	})
	return nil
}

func mutateConfigFromDbAuditConfigBody(isReplace bool, existingAuditConfig *DbAuditLoggingConfig, requestAuditConfig *HandleDbAuditConfigBody, eventsToChange map[base.AuditID]bool) {
	if isReplace {
		existingAuditConfig.Enabled = requestAuditConfig.Enabled
		existingAuditConfig.DisabledUsers = requestAuditConfig.DisabledUsers
		existingAuditConfig.DisabledRoles = requestAuditConfig.DisabledRoles

		// we don't need to do anything to "disable" events, other than not enable them
		existingAuditConfig.EnabledEvents = func() *[]uint {
			enabledEvents := make([]uint, 0)
			for event, shouldEnable := range eventsToChange {
				if shouldEnable {
					enabledEvents = append(enabledEvents, uint(event))
				}
			}
			return &enabledEvents
		}()
	} else {
		if requestAuditConfig.Enabled != nil {
			existingAuditConfig.Enabled = requestAuditConfig.Enabled
		}
		if requestAuditConfig.DisabledUsers != nil {
			existingAuditConfig.DisabledUsers = requestAuditConfig.DisabledUsers
		}
		if requestAuditConfig.DisabledRoles != nil {
			existingAuditConfig.DisabledRoles = requestAuditConfig.DisabledRoles
		}
		if len(eventsToChange) > 0 {
			if existingAuditConfig.EnabledEvents == nil {
				// initialize to non-nil set of defaults before modifying from request
				existingAuditConfig.EnabledEvents = &base.DefaultDbAuditEventIDs
			}
			// build EnabledEvents back up in temp based on request - avoids mutating slice in-place during iteration
			// slice[:0] reuses underlying array to avoid alloc of a new slice
			newEnabledEvents := (*existingAuditConfig.EnabledEvents)[:0]
			for _, event := range *existingAuditConfig.EnabledEvents {
				if _, ok := eventsToChange[base.AuditID(event)]; !ok {
					// existing enabled event and not in request - don't change
					newEnabledEvents = append(newEnabledEvents, event)
				}
			}
			for id, enabled := range eventsToChange {
				if enabled {
					newEnabledEvents = append(newEnabledEvents, uint(id))
				}
			}
			*existingAuditConfig.EnabledEvents = newEnabledEvents
		}
	}
}

// GET collection config sync function
func (h *handler) handleGetCollectionConfigSync() error {
	h.assertAdminOnly()
	var (
		etagVersion  string
		syncFunction string
	)

	if h.server.BootstrapContext.Connection != nil {
		found, dbConfig, err := h.server.fetchDatabase(h.ctx(), h.db.Name)
		if err != nil {
			return err
		}

		if !found {
			return base.HTTPErrorf(http.StatusNotFound, "database config not found")
		}

		etagVersion = dbConfig.Version

		if dbConfig.Scopes != nil {
			scope, ok := dbConfig.Scopes[h.collection.ScopeName]
			if ok {
				collectionConfig, ok := scope.Collections[h.collection.Name]
				if ok && collectionConfig.SyncFn != nil {
					syncFunction = *collectionConfig.SyncFn

				}
			}
		} else if dbConfig.Sync != nil {
			syncFunction = *dbConfig.Sync
		}
	}

	h.setEtag(etagVersion)
	h.writeJavascript(syncFunction)
	base.Audit(h.ctx(), base.AuditIDReadDatabaseConfig, nil)
	return nil
}

// DELETE a collection sync function
func (h *handler) handleDeleteCollectionConfigSync() error {
	h.assertAdminOnly()

	if !h.server.persistentConfig {
		return base.HTTPErrorf(http.StatusBadRequest, "endpoint only supports persistent config mode")
	}

	bucket := h.db.Bucket.GetName()
	var updatedConfigStr string
	var updatedDbConfig *DatabaseConfig
	contextNoCancel := base.NewNonCancelCtxForDatabase(h.ctx())
	cas, err := h.server.BootstrapContext.UpdateConfig(h.ctx(), bucket, h.server.Config.Bootstrap.ConfigGroupID, h.db.Name, func(bucketDbConfig *DatabaseConfig) (updatedConfig *DatabaseConfig, err error) {
		if h.headerDoesNotMatchEtag(bucketDbConfig.Version) {
			return nil, base.HTTPErrorf(http.StatusPreconditionFailed, "Provided If-Match header does not match current config version")
		}
		if bucketDbConfig.Scopes != nil {
			config := bucketDbConfig.Scopes[h.collection.ScopeName].Collections[h.collection.Name]
			config.SyncFn = nil
			bucketDbConfig.Scopes[h.collection.ScopeName].Collections[h.collection.Name] = config
			updatedConfigStr = fmt.Sprintf(`{"scopes": {"%s": {"collections": { "%s": { "sync": null}}}}}`, h.collection.ScopeName, h.collection.Name)
		} else if base.IsDefaultCollection(h.collection.ScopeName, h.collection.Name) {
			bucketDbConfig.Sync = nil
			updatedConfigStr = `{"sync": null}`
		}

		bucketDbConfig.Version, err = GenerateDatabaseConfigVersionID(h.ctx(), bucketDbConfig.Version, &bucketDbConfig.DbConfig)
		if err != nil {
			return nil, err
		}

		bucketDbConfig.SGVersion = base.ProductVersion.String()
		updatedDbConfig = bucketDbConfig

		return bucketDbConfig, nil
	})
	if err != nil {
		return err
	}
	if err := h.updateConfigAndReloadDatabase(contextNoCancel, h.db.Name, bucket, cas, updatedDbConfig); err != nil {
		return err
	}

	base.Audit(h.ctx(), base.AuditIDUpdateDatabaseConfig, base.AuditFields{base.AuditFieldPayload: updatedConfigStr})
	return base.HTTPErrorf(http.StatusOK, "sync function removed")
}

func (h *handler) handlePutCollectionConfigSync() error {
	h.assertAdminOnly()

	if !h.server.persistentConfig {
		return base.HTTPErrorf(http.StatusBadRequest, "endpoint only supports persistent config mode")
	}

	js, err := h.readJavascript()
	if err != nil {
		return err
	}

	contextNoCancel := base.NewNonCancelCtxForDatabase(h.ctx())

	bucket := h.db.Bucket.GetName()
	dbName := h.db.Name

	var updatedConfigStr string
	var updatedDbConfig *DatabaseConfig
	cas, err := h.server.BootstrapContext.UpdateConfig(h.ctx(), bucket, h.server.Config.Bootstrap.ConfigGroupID, dbName, func(bucketDbConfig *DatabaseConfig) (updatedConfig *DatabaseConfig, err error) {
		if h.headerDoesNotMatchEtag(bucketDbConfig.Version) {
			return nil, base.HTTPErrorf(http.StatusPreconditionFailed, "Provided If-Match header does not match current config version")
		}

		if bucketDbConfig.Scopes != nil {
			config := bucketDbConfig.Scopes[h.collection.ScopeName].Collections[h.collection.Name]
			config.SyncFn = &js
			bucketDbConfig.Scopes[h.collection.ScopeName].Collections[h.collection.Name] = config
			updatedConfigStr = fmt.Sprintf(`{"scopes": {"%s": {"collections": { "%s": { "sync": "%s"}}}}}`, h.collection.ScopeName, h.collection.Name, js)
		} else if base.IsDefaultCollection(h.collection.ScopeName, h.collection.Name) {
			bucketDbConfig.Sync = &js
			updatedConfigStr = fmt.Sprintf(`{"sync": "%s"}`, js)
		}

		validateReplications := false
		validateClientPartitionWindow := false
		if err := bucketDbConfig.validate(h.ctx(), !h.getBoolQuery(paramDisableOIDCValidation), validateReplications, validateClientPartitionWindow); err != nil {
			return nil, base.NewHTTPError(http.StatusBadRequest, err.Error())
		}

		bucketDbConfig.Version, err = GenerateDatabaseConfigVersionID(h.ctx(), bucketDbConfig.Version, &bucketDbConfig.DbConfig)
		if err != nil {
			return nil, err
		}

		bucketDbConfig.SGVersion = base.ProductVersion.String()
		updatedDbConfig = bucketDbConfig
		return bucketDbConfig, nil
	})
	if err != nil {
		return err
	}
	if err := h.updateConfigAndReloadDatabase(contextNoCancel, dbName, bucket, cas, updatedDbConfig); err != nil {
		return err
	}

	base.Audit(h.ctx(), base.AuditIDUpdateDatabaseConfig, base.AuditFields{base.AuditFieldPayload: updatedConfigStr})
	return base.HTTPErrorf(http.StatusOK, "updated")
}

// GET collection config import filter function
func (h *handler) handleGetCollectionConfigImportFilter() error {
	h.assertAdminOnly()
	var (
		etagVersion          string
		importFilterFunction string
	)

	if h.server.BootstrapContext.Connection != nil {
		found, dbConfig, err := h.server.fetchDatabase(h.ctx(), h.db.Name)
		if err != nil {
			return err
		}
		if !found {
			return base.HTTPErrorf(http.StatusNotFound, "database config not found")
		}
		etagVersion = dbConfig.Version
		if dbConfig.Scopes != nil {
			scope, ok := dbConfig.Scopes[h.collection.ScopeName]
			if ok {
				collectionConfig, ok := scope.Collections[h.collection.Name]
				if ok && collectionConfig.ImportFilter != nil {
					importFilterFunction = *collectionConfig.ImportFilter

				}
			}
		} else {
			if dbConfig.ImportFilter != nil {
				importFilterFunction = *dbConfig.ImportFilter
			}
		}
	}

	h.setEtag(etagVersion)
	h.writeJavascript(importFilterFunction)
	base.Audit(h.ctx(), base.AuditIDReadDatabaseConfig, nil)
	return nil
}

// DELETE a collection config import filter
func (h *handler) handleDeleteCollectionConfigImportFilter() error {
	h.assertAdminOnly()

	if !h.server.persistentConfig {
		return base.HTTPErrorf(http.StatusBadRequest, "endpoint only supports persistent config mode")
	}

	contextNoCancel := base.NewNonCancelCtxForDatabase(h.ctx())

	bucket := h.db.Bucket.GetName()
	dbName := h.db.Name

	updatedConfigStr := ""
	var updatedDbConfig *DatabaseConfig
	cas, err := h.server.BootstrapContext.UpdateConfig(h.ctx(), bucket, h.server.Config.Bootstrap.ConfigGroupID, dbName, func(bucketDbConfig *DatabaseConfig) (updatedConfig *DatabaseConfig, err error) {

		if h.headerDoesNotMatchEtag(bucketDbConfig.Version) {
			return nil, base.HTTPErrorf(http.StatusPreconditionFailed, "Provided If-Match header does not match current config version")
		}

		if bucketDbConfig.Scopes != nil {
			config := bucketDbConfig.Scopes[h.collection.ScopeName].Collections[h.collection.Name]
			config.ImportFilter = nil
			bucketDbConfig.Scopes[h.collection.ScopeName].Collections[h.collection.Name] = config
			updatedConfigStr = fmt.Sprintf(`{"scopes": {"%s": {"collections": { "%s": { "import_filter": null}}}}}`, h.collection.ScopeName, h.collection.Name)
		} else if base.IsDefaultCollection(h.collection.ScopeName, h.collection.Name) {
			bucketDbConfig.ImportFilter = nil
			updatedConfigStr = `{"import_filter":null}`
		}

		bucketDbConfig.Version, err = GenerateDatabaseConfigVersionID(h.ctx(), bucketDbConfig.Version, &bucketDbConfig.DbConfig)
		if err != nil {
			return nil, err
		}

		bucketDbConfig.SGVersion = base.ProductVersion.String()
		updatedDbConfig = bucketDbConfig
		return bucketDbConfig, nil
	})
	if err != nil {
		return err
	}
	if err := h.updateConfigAndReloadDatabase(contextNoCancel, dbName, bucket, cas, updatedDbConfig); err != nil {
		return err
	}

	base.Audit(h.ctx(), base.AuditIDUpdateDatabaseConfig, base.AuditFields{base.AuditFieldPayload: updatedConfigStr})
	return base.HTTPErrorf(http.StatusOK, "import filter removed")
}

// PUT a new database config import filter function
func (h *handler) handlePutCollectionConfigImportFilter() error {
	h.assertAdminOnly()

	if !h.server.persistentConfig {
		return base.HTTPErrorf(http.StatusBadRequest, "endpoint only supports persistent config mode")
	}

	js, err := h.readJavascript()
	if err != nil {
		return err
	}
	bucket := h.db.Bucket.GetName()
	dbName := h.db.Name

	contextNoCancel := base.NewNonCancelCtxForDatabase(h.ctx())

	var updatedConfigStr string
	var updatedDbConfig *DatabaseConfig
	cas, err := h.server.BootstrapContext.UpdateConfig(h.ctx(), bucket, h.server.Config.Bootstrap.ConfigGroupID, dbName, func(bucketDbConfig *DatabaseConfig) (updatedConfig *DatabaseConfig, err error) {

		if h.headerDoesNotMatchEtag(bucketDbConfig.Version) {
			return nil, base.HTTPErrorf(http.StatusPreconditionFailed, "Provided If-Match header does not match current config version")
		}

		if bucketDbConfig.Scopes != nil {
			config := bucketDbConfig.Scopes[h.collection.ScopeName].Collections[h.collection.Name]
			config.ImportFilter = &js
			bucketDbConfig.Scopes[h.collection.ScopeName].Collections[h.collection.Name] = config
			updatedConfigStr = fmt.Sprintf(`{"scopes":{"%s":{"collections":{"%s":{"import_filter": "%s"}}}}}`, h.collection.ScopeName, h.collection.Name, js)
		} else if base.IsDefaultCollection(h.collection.ScopeName, h.collection.Name) {
			bucketDbConfig.ImportFilter = &js
			updatedConfigStr = fmt.Sprintf(`{"import_filter":"%s"}`, js)
		}

		validateReplications := false
		validateClientPartitionWindow := false
		if err := bucketDbConfig.validate(h.ctx(), !h.getBoolQuery(paramDisableOIDCValidation), validateReplications, validateClientPartitionWindow); err != nil {
			return nil, base.NewHTTPError(http.StatusBadRequest, err.Error())
		}

		bucketDbConfig.Version, err = GenerateDatabaseConfigVersionID(h.ctx(), bucketDbConfig.Version, &bucketDbConfig.DbConfig)
		if err != nil {
			return nil, err
		}

		bucketDbConfig.SGVersion = base.ProductVersion.String()
		updatedDbConfig = bucketDbConfig
		return bucketDbConfig, nil
	})
	if err != nil {
		return err
	}
	if err := h.updateConfigAndReloadDatabase(contextNoCancel, dbName, bucket, cas, updatedDbConfig); err != nil {
		return err
	}

	base.Audit(h.ctx(), base.AuditIDUpdateDatabaseConfig, base.AuditFields{base.AuditFieldPayload: updatedConfigStr})
	return base.HTTPErrorf(http.StatusOK, "updated")
}

// handleDeleteDB when running in persistent config mode, deletes a database config from the bucket and removes it from the current node.
// In non-persistent mode, the endpoint just removes the database from the node.
func (h *handler) handleDeleteDB() error {
	h.assertAdminOnly()
	dbName := h.PathVar("db")

	if h.server.persistentConfig {
		bucket, found, err := h.server.bucketNameFromDbName(h.ctx(), dbName)
		if err != nil {
			return base.HTTPErrorf(http.StatusInternalServerError, "couldn't find bucket for database %q: %s", base.MD(dbName), err.Error())
		}
		// A peer delete and a config poller unload can remove the database after routing found it.
		if !found {
			return base.HTTPErrorf(http.StatusNotFound, "no such database %q", base.MD(dbName))
		}
		err = h.server.BootstrapContext.DeleteConfig(h.ctx(), bucket, h.server.Config.Bootstrap.ConfigGroupID, dbName)
		// A not found error means another node removed the database from the registry before this node's config poller removed it.
		if err != nil && !base.IsDocNotFoundError(err) {
			return base.HTTPErrorf(http.StatusInternalServerError, "couldn't remove database %q from bucket %q: %s", base.MD(dbName), base.MD(bucket), err.Error())
		}
		// Ignore the result, so that a config that never loaded on this node can still be deleted.
		h.server.RemoveDatabase(h.ctx(), dbName, fmt.Sprintf("called from %s", h.rq.URL))
		h.writeRawJSON([]byte("{}"))
		base.Audit(h.ctx(), base.AuditIDDeleteDatabase, nil)
		return nil
	}

	if !h.server.RemoveDatabase(h.ctx(), dbName, fmt.Sprintf("called from %s", h.rq.URL)) {
		return base.HTTPErrorf(http.StatusNotFound, "no such database %q", base.MD(dbName))
	}
	h.writeRawJSON([]byte("{}"))
	base.Audit(h.ctx(), base.AuditIDDeleteDatabase, nil)
	return nil
}

// handleGetRawDoc returns the raw version of the stored document for diagnostic purposes.
// It can optionally redact UserData in the sync metadata and allows a custom salt for correlating with collected logs.
func (h *handler) handleGetRawDoc() error {
	h.assertAdminOnly()

	var (
		docID                     = h.PathVar("docid")
		includeDoc, includeDocSet = h.getOptBoolQuery("include_doc", true)
		redact                    = h.getBoolQuery("redact")
		redactSalt                = h.getQuery("salt")
	)

	if redact {
		// cannot explicitly include doc and redact - it doesn't make sense since the doc body itself is considered UserData and eligible for redaction.
		if includeDocSet && includeDoc {
			return base.HTTPErrorf(http.StatusBadRequest, "redact and include_doc cannot be true at the same time. "+
				"If you want to redact you must specify include_doc=false")
		}
		// if include_doc was not explicitly set, and we want to redact, then automatically set include_doc to false
		includeDoc = false
	} else if redactSalt != "" {
		return base.HTTPErrorf(http.StatusBadRequest, "redactSalt can only be used when redact=true")
	}

	opts := db.GetRawDocOpts{
		IncludeDoc: includeDoc,
		Redact:     redact,
		RedactSalt: redactSalt,
	}
	docBody, xattrValues, err := h.collection.GetRawDoc(h.ctx(), docID, &opts)
	if err != nil {
		return err
	}

	responseBody := []byte(base.EmptyDocument)
	if docBody != nil {
		responseBody = docBody
	}

	responseBody, err = base.InjectJSONProperties(responseBody, base.KVPair{Key: "_xattrs", Val: xattrValues})
	if err != nil {
		return base.HTTPErrorf(http.StatusInternalServerError, "couldn't inject xattrs into response: %s", err)
	}

	base.Audit(h.ctx(), base.AuditIDDocumentMetadataRead, base.AuditFields{
		base.AuditFieldDocID: docID,
	})
	if includeDoc && base.AuditEventIsEnabled(h.ctx(), base.AuditIDDocumentRead) {
		// best-effort attempt to extract a revision from the raw sync data
		docCurrentRev := "unknown"
		if syncData, ok := xattrValues[base.SyncXattrName]; ok {
			var sdRev struct {
				Rev channels.RevAndVersion `json:"rev"`
			}
			if err := json.Unmarshal(syncData, &sdRev); err != nil {
				// syncData is not normally generally redacted, but in this case we know it's malformed in some way and want the raw data in the log message.
				// This data may contain channel names, etc. which _are_ classed as UserData, so tag the whole thing.
				base.WarnfCtx(h.ctx(), "couldn't unmarshal doc %q SyncData xattr value %q: %s", base.UD(docID), base.UD(syncData), err)
			} else {
				docCurrentRev = sdRev.Rev.RevTreeID
			}
		}
		base.Audit(h.ctx(), base.AuditIDDocumentRead, base.AuditFields{
			base.AuditFieldDocID:      docID,
			base.AuditFieldDocVersion: docCurrentRev,
		})
	}

	h.writeRawJSON(responseBody)
	return nil
}

func (h *handler) handleGetRevTree() error {
	h.assertAdminOnly()
	docid := h.PathVar("docid")
	doc, err := h.collection.GetDocument(h.ctx(), docid, db.DocUnmarshalAll)

	if doc != nil {
		h.writeText([]byte(doc.History.RenderGraphvizDot()))
		base.Audit(h.ctx(), base.AuditIDDocumentMetadataRead, base.AuditFields{base.AuditFieldDocID: docid})
	}
	return err
}

func (h *handler) handleGetLogging() error {
	base.WarnfCtx(h.ctx(), "Using deprecated /_logging endpoint. Use /_config endpoints instead.")
	h.writeJSON(base.GetLogKeys())
	return nil
}

type DatabaseStatus struct {
	SequenceNumber    uint64                  `json:"seq"`
	ServerUUID        string                  `json:"server_uuid"`
	State             string                  `json:"state"`
	RequireResync     []string                `json:"require_resync"`
	ReplicationStatus []*db.ReplicationStatus `json:"replication_status"`
	SGRCluster        *db.SGRCluster          `json:"cluster"`
	MetadataStoreMode base.MetadataStoreMode  `json:"metadata_store_mode,omitempty"`
}

type RuntimeStatus struct {
	GoMemlimitBytes        int64   `json:"go_memlimit_bytes"`
	GoMaxprocs             int     `json:"go_maxprocs"`
	CgroupMemoryLimitBytes *uint64 `json:"cgroup_memory_limit_bytes,omitempty"`
}

type Status struct {
	Databases            map[string]DatabaseStatus `json:"databases"`
	Version              string                    `json:"version"`
	Vendor               vendor                    `json:"vendor"`
	Runtime              *RuntimeStatus            `json:"runtime,omitempty"`
	NodeUID              string                    `json:"node_uid,omitempty"`
	ClusterCompatVersion string                    `json:"cluster_compat_version,omitempty"`
}

func (h *handler) handleGetStatus() error {

	var status = Status{
		Databases: make(map[string]DatabaseStatus),
		Vendor:    vendor{Name: base.ProductNameString},
		Runtime:   h.server.RuntimeStatus,
	}

	// This handler is supposed to be admin-only anyway, but being defensive if this is opened up in the routes file.
	if h.shouldShowProductVersion() {
		status.Version = base.LongVersionString
		status.Vendor.Version = base.ProductAPIVersion
		status.NodeUID = h.server.NodeUID
		if v := h.server.ClusterCompatVersion(); v != nil {
			status.ClusterCompatVersion = v.String()
		}
	}

	var databases []*db.DatabaseContext
	if snapshot := h.server.databasesSnapshot.Load(); snapshot != nil {
		databases = *snapshot
	}
	for _, database := range databases {
		err := func() error {
			// Close takes BucketLock for write, so the database stays open while this read lock is held.
			database.BucketLock.RLock()
			defer database.BucketLock.RUnlock()
			if database.Bucket == nil {
				return nil
			}
			lastSeq := uint64(0)
			runState := db.RunStateString[atomic.LoadUint32(&database.State)]

			// Don't bother trying to lookup LastSequence() if offline
			if runState != db.RunStateString[db.DBOffline] {
				lastSeq, _ = database.LastSequence(h.ctx())
			}

			var replicationsStatus []*db.ReplicationStatus
			var cluster *db.SGRCluster
			// A failed StartOnlineProcesses leaves the database registered with no replication manager.
			if database.SGReplicateMgr != nil {
				var err error
				replicationsStatus, err = database.SGReplicateMgr.GetReplicationStatusAll(h.ctx(), db.DefaultReplicationStatusOptions())
				if err != nil {
					return err
				}
				cluster, err = database.SGReplicateMgr.GetSGRCluster()
				if err != nil {
					return err
				}
				for _, replication := range cluster.Replications {
					replication.ReplicationConfig = *replication.Redacted(h.ctx())
				}
			}

			status.Databases[database.Name] = DatabaseStatus{
				SequenceNumber:    lastSeq,
				State:             runState,
				ServerUUID:        database.ServerUUID,
				ReplicationStatus: replicationsStatus,
				SGRCluster:        cluster,
				RequireResync:     database.RequireResync.ScopeAndCollectionNames(),
				MetadataStoreMode: base.GetMetadataStoreMode(database.MetadataStore),
			}
			return nil
		}()
		if err != nil {
			return err
		}
	}

	h.writeJSON(status)
	return nil
}

func (h *handler) handleSetLogging() error {
	base.WarnfCtx(h.ctx(), "Using deprecated /_logging endpoint. Use /_config endpoints instead.")

	body, err := h.readBody()
	if err != nil {
		return nil
	}

	var newLogLevel base.LogLevel
	var setLogLevel bool
	if level := h.getQuery("logLevel"); level != "" {
		if err := newLogLevel.UnmarshalText([]byte(level)); err != nil {
			return base.NewHTTPError(http.StatusBadRequest, err.Error())
		}
		setLogLevel = true
	} else if level := h.getIntQuery("level", 0); level != 0 {
		base.WarnfCtx(h.ctx(), "Using deprecated query parameter: %q. Use %q instead.", "level", "logLevel")
		switch base.GetRestrictedInt(&level, 0, 1, 3, false) {
		case 1:
			newLogLevel = base.LevelInfo
		case 2:
			newLogLevel = base.LevelWarn
		case 3:
			newLogLevel = base.LevelError
		}
		setLogLevel = true
	}

	if setLogLevel {
		base.InfofCtx(h.ctx(), base.KeyAll, "Setting log level to: %v", newLogLevel)
		base.ConsoleLogLevel().Set(newLogLevel)

		// empty body is OK if request is just setting the log level
		if len(body) == 0 {
			return nil
		}
	}

	var keys map[string]bool
	if err := base.JSONUnmarshal(body, &keys); err != nil {

		// return a better error if a user is setting log level inside the body
		var logLevel map[string]string
		if err := base.JSONUnmarshal(body, &logLevel); err == nil {
			if _, ok := logLevel["logLevel"]; ok {
				return base.HTTPErrorf(http.StatusBadRequest, "Can't set log level in body, please use \"logLevel\" query parameter instead.")
			}
		}

		return base.HTTPErrorf(http.StatusBadRequest, "Invalid JSON or non-boolean values for log key map")
	}

	base.UpdateLogKeys(h.ctx(), keys, h.rq.Method == "PUT")
	return nil
}

func (h *handler) handleSGCollectStatus() error {
	status := "stopped"
	if h.server.SGCollect.IsRunning() {
		status = "running"
	}

	h.writeRawJSONStatus(http.StatusOK, []byte(`{"status":"`+status+`"}`))
	base.Audit(h.ctx(), base.AuditIDSyncGatewayCollectInfoStatus, nil)
	return nil
}

func (h *handler) handleSGCollectCancel() error {
	err := h.server.SGCollect.Stop()
	if err != nil {
		return base.HTTPErrorf(http.StatusBadRequest, "Error stopping sgcollect_info: %v", err)
	}

	h.writeRawJSONStatus(http.StatusOK, []byte(`{"status":"cancelled"}`))

	base.Audit(h.ctx(), base.AuditIDSyncGatewayCollectInfoStop, nil)
	return nil
}

func (h *handler) handleSGCollect() error {
	body, err := h.readBody()
	if err != nil {
		return err
	}

	var params SGCollectOptions
	if err = base.JSONUnmarshal(body, &params); err != nil {
		return base.HTTPErrorf(http.StatusBadRequest, "Unable to parse request body: %v", err)
	}

	if multiError := params.Validate(); multiError != nil {
		return base.HTTPErrorf(http.StatusBadRequest, "Invalid options used for sgcollect_info: %v", multiError)
	}

	addr, err := h.server.getServerAddr(adminServer)
	if err != nil {
		return base.HTTPErrorf(http.StatusInternalServerError, "Error getting admin server address: %v", err)
	}
	if h.server.Config.API.HTTPS.TLSCertPath != "" {
		addr = "https://" + addr
	} else {
		addr = "http://" + addr
	}
	params.adminURL = addr

	zipFilename := SGCollectFilename()

	logFilePath := h.server.Config.Logging.LogFilePath

	ctx := base.CorrelationIDLogCtx(context.WithoutCancel(h.ctx()), fmt.Sprintf("SGCollect-%03d", h.serialNumber))

	if err := h.server.SGCollect.Start(ctx, logFilePath, zipFilename, params); err != nil {
		return base.HTTPErrorf(http.StatusInternalServerError, "Error running sgcollect_info: %v", err)
	}

	h.writeRawJSONStatus(http.StatusOK, []byte(`{"status":"started"}`))

	auditFields := base.AuditFields{
		"output_dir":   params.OutputDirectory,
		"upload_host":  params.UploadHost,
		"customer":     params.Customer,
		"ticket":       params.Ticket,
		"keep_zip":     params.KeepZip,
		"zip_filename": zipFilename,
	}
	base.Audit(h.ctx(), base.AuditIDSyncGatewayCollectInfoStart, auditFields)

	return nil
}

// ////// USERS & ROLES:

func internalUserName(name string) string {
	if name == base.GuestUsername {
		return ""
	}
	return name
}

func externalUserName(name string) string {
	if name == "" {
		return base.GuestUsername
	}
	return name
}

// marshalPrincipal outputs a PrincipalConfig in a format for REST API endpoints.
func marshalPrincipal(database *db.Database, princ auth.Principal, includeDynamicGrantInfo bool) (*auth.PrincipalConfig, error) {
	name := externalUserName(princ.Name())
	info := auth.PrincipalConfig{
		Name:             &name,
		ExplicitChannels: princ.ExplicitChannels().AsSet(),
	}

	collectionAccess := princ.GetCollectionsAccess()
	if collectionAccess != nil && !database.OnlyDefaultCollection() {
		info.CollectionAccess = make(map[string]map[string]*auth.CollectionAccessConfig)
		for scopeName, scope := range collectionAccess {
			scopeAccessConfig := make(map[string]*auth.CollectionAccessConfig)
			for collectionName, collection := range scope {
				_, err := database.GetDatabaseCollection(scopeName, collectionName)
				// collection doesn't exist anymore, but did at some point
				if err != nil {
					continue
				}
				collectionAccessConfig := &auth.CollectionAccessConfig{
					ExplicitChannels_: collection.ExplicitChannels().AsSet(),
				}
				if includeDynamicGrantInfo {
					if user, ok := princ.(auth.User); ok {
						channels, err := user.InheritedCollectionChannels(scopeName, collectionName)
						if err != nil {
							return nil, err
						}
						collectionAccessConfig.Channels_ = channels.AsSet()
						collectionAccessConfig.JWTChannels_ = user.CollectionJWTChannels(scopeName, collectionName).AsSet()
						lastUpdated := collection.JWTLastUpdated
						if lastUpdated != nil && !lastUpdated.IsZero() {
							collectionAccessConfig.JWTLastUpdated = lastUpdated
						}
					} else {
						collectionAccessConfig.Channels_ = princ.CollectionChannels(scopeName, collectionName).AsSet()
					}
				}
				scopeAccessConfig[collectionName] = collectionAccessConfig
			}
			info.CollectionAccess[scopeName] = scopeAccessConfig
		}
	}

	if user, ok := princ.(auth.User); ok {
		email := user.Email()
		info.Email = &email
		info.Disabled = new(user.Disabled())
		info.ExplicitRoleNames = user.ExplicitRoles().AsSet()
		if includeDynamicGrantInfo {
			channels, err := user.InheritedCollectionChannels(base.DefaultScope, base.DefaultCollection)
			if err != nil {
				return nil, err
			}
			info.Channels = channels.AsSet()
			info.RoleNames = user.RoleNames().AllKeys()
			info.JWTIssuer = new(user.JWTIssuer())
			info.JWTRoles = user.JWTRoles().AsSet()
			info.JWTChannels = user.JWTChannels().AsSet()
			lastUpdated := user.JWTLastUpdated()
			if !lastUpdated.IsZero() {
				info.JWTLastUpdated = &lastUpdated
			}
		}
	} else {
		if includeDynamicGrantInfo {
			info.Channels = princ.Channels().AsSet()
		}
	}
	return &info, nil
}

// Handles PUT and POST for a user or a role.
func (h *handler) updatePrincipal(name string, isUser bool) error {
	h.assertAdminOnly()
	// Unmarshal the request body into a PrincipalConfig struct:
	body, _ := h.readBody()

	var newInfo auth.PrincipalConfig
	var err error
	if err = base.JSONUnmarshal(body, &newInfo); err != nil {
		return err
	}

	if h.rq.Method == "POST" {
		// On POST, take the name from the "name" property in the request body:
		if newInfo.Name == nil {
			return base.HTTPErrorf(http.StatusBadRequest, "Missing name property")
		}
	} else {
		// ON PUT, verify the name matches, if given:
		if newInfo.Name == nil {
			newInfo.Name = &name
		} else if *newInfo.Name != name {
			return base.HTTPErrorf(http.StatusBadRequest, "Name mismatch (can't change name)")
		}
	}

	// Check read only fields in request against existing read only fields on the user, if the request attempts to
	// change them, return error.
	internalName := internalUserName(*newInfo.Name)
	var unchanged bool
	user, _ := h.db.Authenticator(h.ctx()).GetUser(internalName)
	if user != nil {
		newInfo, unchanged = checkUserAPIReadOnlyFields(newInfo, user)
		if !unchanged {
			return base.HTTPErrorf(http.StatusBadRequest, "Can't change read-only properties")
		}
	}

	if err = auth.ValidatePrincipalName(internalName); err != nil {
		return base.NewHTTPError(http.StatusBadRequest, err.Error())
	}

	newInfo.Name = &internalName
	replaced, princ, err := h.db.UpdatePrincipal(h.ctx(), &newInfo, isUser, h.rq.Method != "POST")
	if err != nil {
		return err
	} else if replaced {
		// update event
		if isUser {
			user := princ.(auth.User)
			if user != nil {
				base.Audit(h.ctx(), base.AuditIDUserUpdate, base.AuditFields{
					"username": internalName,
					"roles":    user.ExplicitRoles().AllKeys(),
					"channels": getAuditEventAccess(h.db, princ),
					"db":       h.db.Name,
				})
			}
		} else {
			base.Audit(h.ctx(), base.AuditIDRoleUpdate, base.AuditFields{
				"role":           internalName,
				"admin_channels": getAuditEventAccess(h.db, princ),
				"db":             h.db.Name,
			})
		}
		h.writeStatus(http.StatusOK, "OK")
	} else {
		// create event
		if isUser {
			user := princ.(auth.User)
			if user != nil {
				base.Audit(h.ctx(), base.AuditIDUserCreate, base.AuditFields{
					"username": internalName,
					"roles":    user.ExplicitRoles().AllKeys(),
					"channels": getAuditEventAccess(h.db, princ),
					"db":       h.db.Name,
				})
			}
		} else {
			base.Audit(h.ctx(), base.AuditIDRoleCreate, base.AuditFields{
				"role":           internalName,
				"admin_channels": getAuditEventAccess(h.db, princ),
				"db":             h.db.Name,
			})
		}
		h.writeStatus(http.StatusCreated, "Created")
	}
	return nil
}

func getAuditEventAccess(db *db.Database, princ auth.Principal) map[string]map[string][]string {
	auditEventAccess := make(map[string]map[string][]string)
	if db.OnlyDefaultCollection() {
		collectionAccess := make(map[string][]string)
		collectionAccess[base.DefaultCollection] = princ.ExplicitChannels().AllKeys()
		auditEventAccess[base.DefaultScope] = collectionAccess
	} else {
		auditEventAccess = auth.GetExplicitCollectionChannelsForAuditEvent(princ.GetCollectionsAccess())
		// we support specifying both collection access and legacy way for default collection, if there are some channels
		// specified for default collection in legacy way, add them here
		defaultChannels := princ.ExplicitChannels().AllKeys()
		if db.HasDefaultCollection() && len(auditEventAccess[base.DefaultScope][base.DefaultCollection]) == 0 {
			auditEventAccess[base.DefaultScope][base.DefaultCollection] = defaultChannels
		}
	}
	return auditEventAccess
}

// Handles PUT or POST to /_user/*
func (h *handler) putUser() error {
	username := mux.Vars(h.rq)["name"]
	return h.updatePrincipal(username, true)
}

// Handles PUT or POST to /_role/*
func (h *handler) putRole() error {
	rolename := mux.Vars(h.rq)["name"]
	return h.updatePrincipal(rolename, false)
}

func (h *handler) deleteUser() error {
	h.assertAdminOnly()
	username := mux.Vars(h.rq)["name"]

	// Can't delete the guest user, only disable.
	if username == base.GuestUsername {
		return base.HTTPErrorf(http.StatusMethodNotAllowed,
			"The %s user cannot be deleted. Only disabled via an update.", base.GuestUsername)
	}

	user, err := h.db.Authenticator(h.ctx()).GetUser(username)
	if user == nil {
		if err == nil {
			err = kNotFoundError
		}
		return err
	}
	err = h.db.Authenticator(h.ctx()).DeleteUser(user)
	if err == nil {
		base.Audit(h.ctx(), base.AuditIDUserDelete, base.AuditFields{
			"db":       h.db.Name,
			"username": username,
		})
	}
	return err
}

func (h *handler) deleteRole() error {
	h.assertAdminOnly()
	purge := h.getBoolQuery("purge")
	roleName := mux.Vars(h.rq)["name"]
	err := h.db.DeleteRole(h.ctx(), roleName, purge)
	if err == nil {
		base.Audit(h.ctx(), base.AuditIDRoleDelete, base.AuditFields{
			"db":   h.db.Name,
			"role": roleName,
		})
	}
	return err

}

func (h *handler) getUserInfo() error {
	h.assertAdminOnly()
	username := internalUserName(mux.Vars(h.rq)["name"])
	user, err := h.db.Authenticator(h.ctx()).GetUser(username)
	if user == nil {
		if err == nil {
			err = kNotFoundError
		}
		return err
	}
	// If not specified will default to false
	includeDynamicGrantInfo := h.permissionsResults[PermReadPrincipalAppData.PermissionName]
	info, err := marshalPrincipal(h.db, user, includeDynamicGrantInfo)
	if err != nil {
		return err
	}
	// If the user's OIDC issuer is no longer valid, remove the OIDC information to avoid confusing users
	// (it'll get removed permanently the next time the user signs in)
	if info.JWTIssuer != nil {
		issuerValid := false
		for _, provider := range h.db.OIDCProviders {
			if provider.Issuer == *info.JWTIssuer {
				issuerValid = true
				break
			}
		}
		if !issuerValid {
			info.JWTIssuer = nil
			info.JWTLastUpdated = nil
			info.JWTRoles = nil
			info.JWTChannels = nil
		}
	}
	bytes, err := base.JSONMarshal(info)
	if err == nil {
		base.Audit(h.ctx(), base.AuditIDUserRead, base.AuditFields{
			"db":       h.db.Name,
			"username": username,
		})
	}
	h.writeRawJSON(bytes)
	return err
}

func (h *handler) getRoleInfo() error {
	h.assertAdminOnly()
	name := mux.Vars(h.rq)["name"]
	role, err := h.db.Authenticator(h.ctx()).GetRole(name)
	if role == nil {
		if err == nil {
			err = kNotFoundError
		}
		return err
	}
	// If not specified will default to false
	includeDynamicGrantInfo := h.permissionsResults[PermReadPrincipalAppData.PermissionName]
	info, err := marshalPrincipal(h.db, role, includeDynamicGrantInfo)
	if err != nil {
		return err
	}
	b, err := base.JSONMarshal(info)
	if err == nil {
		base.Audit(h.ctx(), base.AuditIDRoleRead, base.AuditFields{
			"db":   h.db.Name,
			"role": name,
		})
	}
	h.writeRawJSON(b)
	return err
}

func (h *handler) getUsers() error {

	limit := h.getIntQuery(paramLimit, 0)
	nameOnly, _ := h.getOptBoolQuery(paramNameOnly, true)

	if limit > 0 && nameOnly {
		return base.HTTPErrorf(http.StatusBadRequest, "Use of %s only supported when %s=false", paramLimit, paramNameOnly)
	}

	var bytes []byte
	var marshalErr error
	if nameOnly {
		var users []string
		var err error
		if h.db.Options.UseViews {
			users, _, err = h.db.AllPrincipalIDs(h.ctx())
		} else {
			users, err = h.db.GetUserNames(h.ctx())
		}
		if err != nil {
			return err
		}
		bytes, marshalErr = base.JSONMarshal(users)
	} else {
		if h.db.Options.UseViews {
			return base.HTTPErrorf(http.StatusBadRequest, "Use of %s=false not supported when database has use_views=true", paramNameOnly)
		}
		users, err := h.db.GetUsers(h.ctx(), int(limit))
		if err != nil {
			return err
		}
		bytes, marshalErr = base.JSONMarshal(users)
	}

	if marshalErr != nil {
		return marshalErr
	}

	auditFields := base.AuditFields{
		base.AuditFieldNameOnly: nameOnly,
	}
	if limit > 0 {
		auditFields[base.AuditFieldLimit] = limit
	}
	base.Audit(h.ctx(), base.AuditIDUsersAll, auditFields)

	h.writeRawJSON(bytes)
	return nil
}

func (h *handler) getRoles() error {
	includeDeleted, _ := h.getOptBoolQuery(paramDeleted, false)

	roles, err := h.db.GetRoleIDs(h.ctx(), h.db.Options.UseViews, includeDeleted)

	if err != nil {
		return err
	}

	bytes, err := base.JSONMarshal(roles)

	base.Audit(h.ctx(), base.AuditIDRolesAll, base.AuditFields{base.AuditFieldIncludeDeleted: includeDeleted})
	h.writeRawJSON(bytes)
	return err
}

func (h *handler) handlePurge() error {
	h.assertAdminOnly()

	message := "OK"

	// Get the list of docs to purge

	input, err := h.readJSON()
	if err != nil {
		return base.HTTPErrorf(http.StatusBadRequest, "_purge document ID's must be passed as a JSON")
	}

	startTime := time.Now()
	docIDs := make([]string, 0)

	h.setHeader("Content-Type", "application/json")
	h.setHeader("Cache-Control", "private, max-age=0, no-cache, no-store")
	_, _ = h.response.Write([]byte("{\"purged\":{\r\n"))
	var first bool = true

	for key, value := range input {
		// For each one validate that the revision list is set to ["*"], otherwise skip doc and log warning
		base.InfofCtx(h.ctx(), base.KeyCRUD, "purging document = %v", base.UD(key))

		if revisionList, ok := value.([]any); ok {

			// There should only be a single revision entry of "*"
			if len(revisionList) != 1 {
				base.InfofCtx(h.ctx(), base.KeyCRUD, "Revision list for doc ID %v, should contain exactly one entry", base.UD(key))
				continue // skip this entry its not valid
			}

			if revisionList[0] != "*" {
				base.InfofCtx(h.ctx(), base.KeyCRUD, "Revision entry for doc ID %v, should be the '*' revison", base.UD(key))
				continue // skip this entry its not valid
			}

			// Attempt to delete document, if successful add to response, otherwise log warning
			err = h.collection.Purge(h.ctx(), key, true)
			if err == nil {

				docIDs = append(docIDs, key)

				if first {
					first = false
				} else {
					_, _ = h.response.Write([]byte(","))
				}

				s := fmt.Sprintf("\"%v\" : [\"*\"]\n", key)
				_, _ = h.response.Write([]byte(s))

			} else {
				base.InfofCtx(h.ctx(), base.KeyCRUD, "Failed to purge document %v, err = %v", base.UD(key), err)
				continue // skip this entry its not valid
			}

		} else {
			base.InfofCtx(h.ctx(), base.KeyCRUD, "Revision list for doc ID %v, is not an array, ", base.UD(key))
			continue // skip this entry its not valid
		}
	}

	if len(docIDs) > 0 {
		count := h.collection.RemoveFromChangeCache(h.ctx(), docIDs, startTime)
		base.DebugfCtx(h.ctx(), base.KeyCache, "Purged %d items from caches", count)
	}

	_, _ = h.response.Write([]byte("}\n}\n"))
	h.logStatusWithDuration(http.StatusOK, message)

	return nil
}

// sg-replicate endpoints
func (h *handler) getReplications() error {
	replications, err := h.db.SGReplicateMgr.GetReplications()
	if err != nil {
		return err
	}

	for _, replication := range replications {
		if replication.AssignedNode == h.db.UUID {
			replication.AssignedNode = replication.AssignedNode + " (local)"
		} else {
			replication.AssignedNode = replication.AssignedNode + " (non-local)"
		}
		replication.ReplicationConfig = *replication.Redacted(h.ctx())
	}

	base.Audit(h.ctx(), base.AuditIDISGRAllRead, nil)
	h.writeJSON(replications)
	return nil
}

func (h *handler) getReplication() error {
	replicationID := mux.Vars(h.rq)["replicationID"]
	replication, err := h.db.SGReplicateMgr.GetReplication(replicationID)
	if replication == nil {
		if err == nil {
			return kNotFoundError
		}
		return err
	}
	base.Audit(h.ctx(), base.AuditIDISGRRead, base.AuditFields{base.AuditFieldReplicationID: replicationID})
	h.writeJSON(replication.Redacted(h.ctx()))
	return nil
}

func (h *handler) putReplication() error {

	body, readErr := h.readBody()
	if readErr != nil {
		return readErr
	}
	body = base.ConvertBackQuotedStrings(body)

	replicationConfig := &db.ReplicationUpsertConfig{}
	if err := base.JSONUnmarshal(body, replicationConfig); err != nil {
		return err
	}

	if h.rq.Method == "PUT" {
		replicationID := mux.Vars(h.rq)["replicationID"]

		if replicationConfig.ID != "" && replicationConfig.ID != replicationID {
			return base.HTTPErrorf(http.StatusBadRequest, "Replication ID in body %q does not match request URI", replicationConfig.ID)
		}
		replicationConfig.ID = replicationID
	}

	created, err := h.db.SGReplicateMgr.UpsertReplication(h.ctx(), replicationConfig)
	if err != nil {
		return err
	}
	auditFields := base.AuditFields{base.AuditFieldReplicationID: replicationConfig.ID, base.AuditFieldPayload: string(body)}
	if created {
		h.writeStatus(http.StatusCreated, "Created")
		base.Audit(h.ctx(), base.AuditIDISGRCreate, auditFields)
	} else {
		base.Audit(h.ctx(), base.AuditIDISGRUpdate, auditFields)
	}
	return nil
}

func (h *handler) deleteReplication() error {
	replicationID := mux.Vars(h.rq)["replicationID"]
	err := h.db.SGReplicateMgr.DeleteReplication(replicationID)
	if err != nil {
		return err
	}
	base.Audit(h.ctx(), base.AuditIDISGRDelete, base.AuditFields{base.AuditFieldReplicationID: replicationID})
	return nil
}

func (h *handler) getReplicationsStatus() error {
	replicationsStatus, err := h.db.SGReplicateMgr.GetReplicationStatusAll(h.ctx(), h.getReplicationStatusOptions())
	if err != nil {
		return err
	}
	base.Audit(h.ctx(), base.AuditIDISGRAllStatus, nil)
	h.writeJSON(replicationsStatus)
	return nil
}

func (h *handler) getReplicationStatus() error {
	replicationID := mux.Vars(h.rq)["replicationID"]
	status, err := h.db.SGReplicateMgr.GetReplicationStatus(h.ctx(), replicationID, h.getReplicationStatusOptions())
	if err != nil {
		return err
	}
	base.Audit(h.ctx(), base.AuditIDISGRStatus, base.AuditFields{base.AuditFieldReplicationID: replicationID})
	h.writeJSON(status)
	return nil
}

func (h *handler) getReplicationStatusOptions() db.ReplicationStatusOptions {
	activeOnly, _ := h.getOptBoolQuery("activeOnly", false)
	localOnly, _ := h.getOptBoolQuery("localOnly", false)
	includeError, _ := h.getOptBoolQuery("includeError", true)
	includeConfig, _ := h.getOptBoolQuery("includeConfig", false)
	return db.ReplicationStatusOptions{
		ActiveOnly:    activeOnly,
		LocalOnly:     localOnly,
		IncludeError:  includeError,
		IncludeConfig: includeConfig,
	}
}

func (h *handler) putReplicationStatus() error {
	replicationID := mux.Vars(h.rq)["replicationID"]

	action := h.getQuery("action")
	if action == "" {
		return base.HTTPErrorf(http.StatusBadRequest, "Query parameter 'action' must be specified")
	}

	updatedStatus, auditEventID, err := h.db.SGReplicateMgr.PutReplicationStatus(h.ctx(), replicationID, action)
	if err != nil {
		return err
	}
	base.Audit(h.ctx(), auditEventID, base.AuditFields{base.AuditFieldReplicationID: replicationID})
	h.writeJSON(updatedStatus)
	return nil
}

// Cluster information, returned by _cluster_info API request
type ClusterInfo struct {
	LegacyConfig bool                  `json:"legacy_config,omitempty"`
	Buckets      map[string]BucketInfo `json:"buckets,omitempty"`
}

type BucketInfo struct {
	Registry                     *GatewayRegistry              `json:"registry,omitempty"`
	MigrationStatus              *base.MetadataMigrationStatus `json:"migration_status,omitempty"`
	EnableCrossClusterVersioning bool                          `json:"enable_cross_cluster_versioning"`
	BootstrapTarget              string                        `json:"bootstrap_target,omitempty"`
}

// Get SG cluster information.  Iterates over all buckets associated with the server, and returns cluster
// information (registry) for each
func (h *handler) handleGetClusterInfo() error {

	clusterInfo := ClusterInfo{
		Buckets: make(map[string]BucketInfo),
	}

	eccv := h.server.getBucketCCVSettings()
	if h.server.persistentConfig {

		bucketNames, err := h.server.GetBucketNames(h.ctx())
		if err != nil {
			return err
		}

		clusterInfo = ClusterInfo{
			Buckets: make(map[string]BucketInfo, len(bucketNames)),
		}

		for _, bucketName := range bucketNames {
			registry, err := h.server.BootstrapContext.getGatewayRegistry(h.ctx(), bucketName)
			if err != nil {
				base.InfofCtx(h.ctx(), base.KeyAll, "Unable to retrieve registry for bucket %s during getClusterInfo: %v", base.MD(bucketName), err)
				continue
			}

			bucketInfo := BucketInfo{
				Registry:                     registry,
				EnableCrossClusterVersioning: eccv[bucketName],
			}

			// Grab metadata migration status for bucket, if it exists, and add to response
			migrationStatus, _, err := h.server.BootstrapContext.Connection.GetMetadataMigrationStatus(h.ctx(), bucketName)
			if err != nil && !base.IsDocNotFoundError(err) {
				base.InfofCtx(h.ctx(), base.KeyAll, "Unable to retrieve metadata migration status for bucket %s during /_cluster_info: %v. Returning response without this information.", base.MD(bucketName), err)
			} else {
				bucketInfo.MigrationStatus = migrationStatus
			}

			// If there's a cached bootstrap target for this bucket, add it to the response. getGatewayRegistry above
			// can populate the cache, so we need to refresh for each iteration.
			cachedTargets := h.server.BootstrapContext.Connection.CachedBootstrapTargets()
			if target, ok := cachedTargets[bucketName]; ok {
				bucketInfo.BootstrapTarget = target
			}

			clusterInfo.Buckets[bucketName] = bucketInfo
		}
	} else {
		clusterInfo.LegacyConfig = true

		for bucketName, eccvVal := range eccv {
			bucketInfo := BucketInfo{
				EnableCrossClusterVersioning: eccvVal,
			}
			clusterInfo.Buckets[bucketName] = bucketInfo
		}
	}

	base.Audit(h.ctx(), base.AuditIDClusterInfoRead, nil)
	h.writeJSON(clusterInfo)
	return nil
}

type GetUserAccessHistoryResponse struct {
	Channels auth.CollectionAccessHistory `json:"channels"`
}

type CompactUserAccessHistoryResponse struct {
	CompactedChannels auth.CollectionAccessHistory `json:"compacted_channels"`
}

func (h *handler) getUserChannelHistory() error {
	h.assertAdminOnly()
	username := internalUserName(mux.Vars(h.rq)["name"])
	user, err := h.db.Authenticator(h.ctx()).GetUser(username)
	if err != nil {
		return err
	}
	if user == nil {
		return kNotFoundError
	}

	collectionAccessHistory := user.GetCollectionAccessHistory()

	userChannelHistory := GetUserAccessHistoryResponse{
		Channels: collectionAccessHistory,
	}

	base.Audit(h.ctx(), base.AuditIDUserAccessHistoryRead, base.AuditFields{
		base.AuditFieldDatabase: h.db.Name,
		base.AuditFieldUserName: username,
	})

	h.writeJSON(userChannelHistory)

	return err
}

func (h *handler) compactUserChannelHistory() error {
	h.assertAdminOnly()
	var reqUserChannelHistory GetUserAccessHistoryResponse
	err := h.readJSONInto(&reqUserChannelHistory)
	if err != nil {
		return base.HTTPErrorf(http.StatusBadRequest, "Invalid request payload: %v", err)
	}

	username := internalUserName(mux.Vars(h.rq)["name"])
	authenticator := h.db.Authenticator(h.ctx())
	user, err := authenticator.GetUser(username)
	if err != nil {
		return err
	}
	if user == nil {
		return kNotFoundError
	}

	colAccessHistoryMap := make(map[string]map[string][]string)
	for scope, cols := range reqUserChannelHistory.Channels {
		colAccessHistoryMap[scope] = make(map[string][]string)
		for col, colVal := range cols {
			colAccessHistoryMap[scope][col] = user.CompactChannelHistory(scope, col, colVal)
		}
	}

	userCompactedChannelHistory := CompactUserAccessHistoryResponse{
		CompactedChannels: colAccessHistoryMap,
	}

	err = authenticator.Save(user)
	if err != nil {
		return err
	}

	chanHistory := reqUserChannelHistory.Channels
	if chanHistory == nil {
		chanHistory = auth.CollectionAccessHistory{}
	}
	base.Audit(h.ctx(), base.AuditIDUserAccessHistoryCompact, base.AuditFields{
		base.AuditFieldDatabase: h.db.Name,
		base.AuditFieldUserName: username,
		base.AuditFieldChannels: chanHistory,
	})

	h.writeJSON(userCompactedChannelHistory)
	return nil
}

// databaseLoadErrorAsHTTPError converts an error loading a database into an error with an http status code. Pulled into a function so we can duplicate persistent and non persistent config logic.
func databaseLoadErrorAsHTTPError(err error) error {
	var httpErr *base.HTTPError
	if errors.As(err, &httpErr) {
		return httpErr
	}
	if errors.Is(err, base.ErrAuthError) {
		return base.HTTPErrorf(http.StatusForbidden, "The specified bucket/scope/collection does not exist, or the provided credentials do not have access to it")
	}
	if errors.Is(err, base.ErrAlreadyExists) {
		return base.HTTPErrorf(http.StatusConflict, "couldn't load database: %s", err)
	}
	return base.HTTPErrorf(http.StatusInternalServerError, "couldn't load database: %v", err)
}

// checkUserAPIReadOnlyFields will return true if read only user fields are unchanged, else false. If a read only field
// is unchanged it will nil the field so the update to principle ignores it.
func checkUserAPIReadOnlyFields(newInfo auth.PrincipalConfig, user auth.User) (auth.PrincipalConfig, bool) {
	if newInfo.JWTIssuer != nil {
		if *newInfo.JWTIssuer != user.JWTIssuer() {
			return newInfo, false
		}
		newInfo.JWTIssuer = nil
	}
	if len(newInfo.JWTRoles) > 0 {
		userJWTRoles := user.JWTRoles().AsSet()
		if !newInfo.JWTRoles.Equals(userJWTRoles) {
			return newInfo, false
		}
		newInfo.JWTRoles = nil
	}
	if len(newInfo.JWTChannels) > 0 {
		userJWTChan := user.JWTChannels().AsSet()
		if !newInfo.JWTChannels.Equals(userJWTChan) {
			return newInfo, false
		}
		newInfo.JWTChannels = nil
	}
	return newInfo, true
}

// auditDbAuditEnabled writes any audit events for changes in whether db auditing is enabled
func auditDbAuditEnabled(ctx context.Context, dbName string, previousEnabled, newEnabled bool, events []uint) {

	if !base.IsAuditEnabled() {
		return
	}

	auditFields := base.AuditFields{
		base.AuditFieldAuditScope: "db",
		base.AuditFieldDatabase:   dbName,
	}

	if previousEnabled != newEnabled {
		if newEnabled {
			auditFields[base.AuditFieldEnabledEvents] = events
			base.Audit(ctx, base.AuditIDAuditEnabled, auditFields)
		} else {
			base.Audit(ctx, base.AuditIDAuditDisabled, auditFields)
		}
	}

}

//  Copyright 2012-Present Couchbase, Inc.
//
//  Use of this software is governed by the Business Source License included
//  in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
//  in that file, in accordance with the Business Source License, use of this
//  software will be governed by the Apache License, Version 2.0, included in
//  the file licenses/APL2.txt.

package base

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/couchbase/gocb/v2"
	"github.com/couchbase/gocbcore/v10/memd"
	"github.com/couchbase/gomemcached"
	sgbucket "github.com/couchbase/sg-bucket"
	pkgerrors "github.com/pkg/errors"
)

type sgError struct {
	message string
}

var (
	ErrRevTreeAddRevFailure  = &sgError{"Failure adding Rev to RevTree"}
	ErrImportCancelled       = &sgError{"Import cancelled"}
	ErrAlreadyImported       = &sgError{"Document already imported"}
	ErrImportCasFailure      = &sgError{"CAS failure during import"}
	ErrViewTimeoutError      = &sgError{"Timeout performing Query"}
	ErrImportCancelledFilter = &sgError{"Import cancelled based on import filter"}
	ErrDocumentMigrated      = &sgError{"Document migrated"}
	ErrFatalBucketConnection = &sgError{"Fatal error connecting to bucket"}
	ErrAuthError             = &sgError{"Authentication failure"}
	ErrCasFailureShouldRetry = sgbucket.ErrCasFailureShouldRetry
	ErrIndexerError          = &sgError{"Indexer error"}
	ErrAlreadyExists         = &sgError{"Already exists"}
	ErrNotFound              = &sgError{"Not Found"}
	ErrUpdateCancel          = &sgError{"Cancel update"}
	ErrImportCancelledPurged = HTTPErrorf(http.StatusNotFound, "Import Cancelled Due to Purge")
	ErrChannelFeed           = &sgError{"Error while building channel feed"}
	ErrTimeout               = &sgError{"Operation timed out"}
	ErrPathNotFound          = sgbucket.ErrPathNotFound
	ErrPathExists            = sgbucket.ErrPathExists

	// ErrXattrNotFound is returned if all requested xattrs are not present
	ErrXattrNotFound = &sgError{"Xattr Not Found"}

	// ErrXattrPartialFound is returned if only a subset of requested xattrs are found
	ErrXattrPartialFound = &sgError{"Some Requested Xattrs Not Found"}

	// ErrPartialViewErrors is returned if the view call contains any partial errors.
	// This is more of a warning, and inspecting ViewResult.Errors is required for detail.
	ErrPartialViewErrors = &sgError{"Partial errors in view"}

	// ErrEmptyDocument is returned when trying to insert a document with a null body.
	ErrEmptyDocument = &sgError{"Document body is empty"}

	// ErrDeltaSourceIsTombstone is returned to indicate delta sync should do a full body replication due to the
	// delta source being a tombstone (therefore having an empty body)
	ErrDeltaSourceIsTombstone = &sgError{"From rev is a tombstone"}

	// ErrConfigVersionMismatch is returned when the db config document doesn't match the requested version
	ErrConfigVersionMismatch = &sgError{"Config version mismatch"}

	// ErrConfigRegistryRollback is returned when a db config fetch triggered a registry rollback based on version mismatch (config is older)
	ErrConfigRegistryRollback = &sgError{"Config registry rollback"}

	// ErrConfigRegistryReloadRequired is returned when a db config fetch requires a registry reload based on version mismatch (config is newer)
	ErrConfigRegistryReloadRequired = &sgError{"Config registry reload required"}

	// ErrReplicationLimitExceeded is returned when then replication connection threshold is exceeded
	ErrReplicationLimitExceeded = &sgError{"Replication limit exceeded. Try again later."}

	// ErrSkippedSequencesMissing is returned when attempting to remove a sequence range form the skipped sequence list and at least one sequence in that range is not present
	ErrSkippedSequencesMissing = &sgError{"Sequence range has sequences that aren't present in skipped list"}

	// ErrMaxSequenceReleasedExceeded is returned when the maximum number of sequences to be released as part of nextSequenceGreaterThan is exceeded
	ErrMaxSequenceReleasedExceeded = &sgError{"Maximum number of sequences to release to catch up with document sequence exceeded"}

	// ErrInvalidJSON is returned when the JSON being unmarshalled cannot be parsed.
	ErrInvalidJSON = HTTPErrorf(http.StatusBadRequest, "Invalid JSON")

	// ErrSyncFunctionRejection matches, with errors.Is, a document rejection from the sync function, such as throw()
	// or a failed requireAccess(). Create one with NewSyncFunctionRejectionError.
	ErrSyncFunctionRejection = errors.New("Sync function rejection")
)

func (e *sgError) Error() string {
	if e.message != "" {
		return e.message
	}
	return "Unknown error"
}

// Simple error implementation wrapping an HTTP response status.
type HTTPError struct {
	Status  int
	Message string
}

func (err *HTTPError) Error() string {
	return fmt.Sprintf("%d %s", err.Status, err.Message)
}

// HTTPErrorf creates an HTTPError with an http status code and a formatted message.
func HTTPErrorf(status int, format string, args ...any) *HTTPError {
	return NewHTTPError(status, fmt.Errorf(format, args...).Error())
}

// NewHTTPError creates an HTTPError with an http status code and a message. Use HTTPErrorf for printf style messages.
func NewHTTPError(status int, message string) *HTTPError {
	return &HTTPError{status, message}
}

// Attempts to map an error to an HTTP status code and message, matching anywhere in the error's wrap chain. If the
// chain holds more than one known error, the first check below that matches wins, whatever the wrap depth. Defaults to 500 if it doesn't recognize the error. Returns 200 for a nil error.
func ErrorAsHTTPStatus(err error) (int, string) {
	if err == nil {
		return 200, "OK"
	}

	if rejection, ok := errors.AsType[*syncFunctionRejectionError](err); ok {
		return rejection.err.Status, rejection.err.Message
	}

	switch {
	case errors.Is(err, gocb.ErrDocumentNotFound), errors.Is(err, ErrNotFound):
		return http.StatusNotFound, "missing"
	case errors.Is(err, gocb.ErrDocumentExists), errors.Is(err, ErrAlreadyExists):
		return http.StatusConflict, "Conflict"
	case errors.Is(err, gocb.ErrTimeout):
		return http.StatusServiceUnavailable, "Database timeout error (gocb.ErrTimeout)"
	case errors.Is(err, gocb.ErrOverload):
		return http.StatusServiceUnavailable, "Database server is over capacity (gocb.ErrOverload)"
	case errors.Is(err, gocb.ErrTemporaryFailure):
		return http.StatusServiceUnavailable, "Database server is over capacity (gocb.ErrTemporaryFailure)"
	case errors.Is(err, gocb.ErrValueTooLarge), isKVError(err, memd.StatusTooBig):
		return http.StatusRequestEntityTooLarge, "Document too large!"
	case errors.Is(err, ErrViewTimeoutError):
		return http.StatusServiceUnavailable, ErrViewTimeoutError.Error()
	case errors.Is(err, ErrReplicationLimitExceeded):
		return http.StatusServiceUnavailable, ErrReplicationLimitExceeded.Error()
	case errors.Is(err, ErrEmptyDocument):
		return http.StatusBadRequest, "Document body is empty"
	}

	if httpErr, ok := errors.AsType[*HTTPError](err); ok {
		return httpErr.Status, httpErr.Message
	}
	if mcResponse, ok := errors.AsType[*gomemcached.MCResponse](err); ok {
		switch mcResponse.Status {
		case gomemcached.KEY_ENOENT:
			return http.StatusNotFound, "missing"
		case gomemcached.KEY_EEXISTS:
			return http.StatusConflict, "Conflict"
		case gomemcached.E2BIG:
			return http.StatusRequestEntityTooLarge, "Too Large: " + string(mcResponse.Body)
		case gomemcached.TMPFAIL:
			return http.StatusServiceUnavailable, "Database server is over capacity (gomemcached.TMPFAIL)"
		default:
			return http.StatusBadGateway, fmt.Sprintf("%s (%s)", string(mcResponse.Body), mcResponse.Status.String())
		}
	}
	if _, ok := errors.AsType[sgbucket.DocTooBigErr](err); ok {
		return http.StatusRequestEntityTooLarge, "Document too large!"
	}
	if _, ok := errors.AsType[sgbucket.CasMismatchErr](err); ok {
		return http.StatusConflict, "Conflict"
	}
	if _, ok := errors.AsType[sgbucket.MissingError](err); ok {
		return http.StatusNotFound, "missing"
	}
	if _, ok := errors.AsType[sgbucket.XattrMissingError](err); ok {
		return http.StatusNotFound, "missing"
	}
	if syntaxErr, ok := errors.AsType[*json.SyntaxError](err); ok {
		return http.StatusBadRequest, fmt.Sprintf("Invalid JSON: \"%v\"", syntaxErr)
	}
	if unmarshalTypeErr, ok := errors.AsType[*json.UnmarshalTypeError](err); ok {
		return http.StatusBadRequest, fmt.Sprintf("Invalid JSON: \"%v\"", unmarshalTypeErr)
	}
	if jsonIterErr, ok := errors.AsType[*JSONIterError](err); ok {
		return http.StatusBadRequest, fmt.Sprintf("Invalid JSON: \"%v\"", jsonIterErr)
	}
	if retryTimeoutErr, ok := errors.AsType[*RetryTimeoutError](err); ok {
		return http.StatusGatewayTimeout, retryTimeoutErr.Error()
	}
	return http.StatusInternalServerError, fmt.Sprintf("Internal error: %v", pkgerrors.Cause(err))
}

// Returns the standard CouchDB error string for an HTTP error status.
// These are important for compatibility, as some REST APIs don't show numeric statuses,
// only these strings.
func CouchHTTPErrorName(status int) string {
	switch status {
	case 400:
		return "bad_request"
	case 401:
		return "unauthorized"
	case 404:
		return "not_found"
	case 403:
		return "forbidden"
	case 406:
		return "not_acceptable"
	case 409:
		return "conflict"
	case 412:
		return "file_exists"
	case 415:
		return "bad_content_type"
	}
	return fmt.Sprintf("%d", status)
}

// IsCounterNonNumeric returns true if err indicates a counter Incr/Decr was attempted
// against a document whose body isn't a numeric counter. Two shapes are recognised:
//
//   - gocb / Couchbase Server: memcached StatusBadDelta (DELTA_BADVAL).
//   - Rosmar (until updated): a json.UnmarshalTypeError surfaced when the SDK tries to
//     decode the body as a uint64.
//
// The migration manager's poison pill replaces the seq counter with a JSON pill body,
// which trips this predicate on the wrapper's fallback.Incr and routes execution into the
// self-heal branch.
func IsCounterNonNumeric(err error) bool {
	if err == nil {
		return false
	}
	if isKVError(err, memd.StatusBadDelta) {
		return true
	}
	var jsonTypeErr *json.UnmarshalTypeError
	return errors.As(err, &jsonTypeErr)
}

// IsDocNotFoundError returns true if an error is a doc-not-found error
func IsDocNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrNotFound) {
		return true
	}

	if errors.Is(err, gocb.ErrDocumentNotFound) {
		return true
	}

	var missingError sgbucket.MissingError
	if errors.As(err, &missingError) {
		return true
	}
	unwrappedErr := pkgerrors.Cause(err)

	switch unwrappedErr := unwrappedErr.(type) {
	case *gomemcached.MCResponse:
		return unwrappedErr.Status == gomemcached.KEY_ENOENT || unwrappedErr.Status == gomemcached.NOT_STORED
	case *HTTPError:
		return unwrappedErr.Status == http.StatusNotFound
	default:
		return false
	}
}

// IsCollectionOutdatedError returns true if an error indicates the target collection no longer
// matches the collection ID on the request - i.e. it was dropped or recreated underneath an
// in-flight operation, which is terminal for the current collection ID.
//
// This is either an explicit collection/scope-not-found error, or - for KV point ops, which
// gocbcore always-retries on KV_COLLECTION_OUTDATED - a timeout whose only retry reason is that
// one. A timeout that also lists other reasons (rebalance, socket loss) may still be transient, so
// it is left to the normal retry path.
func IsCollectionOutdatedError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, gocb.ErrCollectionNotFound) || errors.Is(err, gocb.ErrScopeNotFound) {
		return true
	}
	timeoutErr, ok := errors.AsType[*gocb.TimeoutError](err)
	if !ok || len(timeoutErr.RetryReasons) == 0 {
		return false
	}
	// gocbcore dedupes RetryReasons, so this is a set comparison.
	for _, reason := range timeoutErr.RetryReasons {
		if reason != gocb.KVCollectionOutdatedRetryReason {
			return false
		}
	}
	return true
}

// IsTemporaryKvError returns true if a kv operation has an error that is likely to be ephemeral. This represents
// situations where Couchbase Server is under load and would be expected to return a success or failure in a future call.
func IsTemporaryKvError(err error) bool {
	if err == nil {
		return false
	}
	// define list of temporary errors
	temporaryKVError := []error{
		ErrTimeout,                 // Sync Gateway client-side timeout
		gocb.ErrTimeout,            // SDK op timeout.  Wrapped by gocb.ErrAmbiguousTimeout, gocb.ErrUnambiguousTimeout,
		gocb.ErrOverload,           // SDK client-side pipeline queue full, request was not submitted to server
		gocb.ErrTemporaryFailure,   // Couchbase Server returned temporary failure error
		gocb.ErrCircuitBreakerOpen, // SDK client-side circuit breaker blocked request
	}

	// iterate through to check incoming error is one of them
	for _, tempKVErr := range temporaryKVError {
		if errors.Is(err, tempKVErr) {
			return true
		}
	}

	return false
}

func IsTimeoutError(err error) bool {
	if err == nil {
		return false
	}

	if errors.Is(err, gocb.ErrTimeout) || errors.Is(err, ErrTimeout) {
		return true
	}

	return false
}

func IsXattrNotFoundError(err error) bool {
	if unwrappedErr := pkgerrors.Cause(err); unwrappedErr == nil {
		return false
	} else if unwrappedErr == ErrXattrNotFound {
		return true
	} else if _, ok := unwrappedErr.(sgbucket.XattrMissingError); ok {
		return true
	}
	return false
}

// MultiError manages a set of errors.  Callers must use ErrorOrNil when returning MultiError to callers
// in order to properly handle nil checks on the returned MultiError
//  Sample usage:
//    func ErrorSet(error1, error2 err) err {
//      var myErrors *MultiError
//      myErrors.Append(error1)
//      myErrors.Append(error2)
//      return myErrors.ErrorOrNil()
//    }

type MultiError struct {
	Errors []error
}

// Append adds an error to the set.  If err is a *MultiError, the inner errors are added to
// the set individually
func (me *MultiError) Append(err error) *MultiError {
	if me == nil {
		me = &MultiError{
			Errors: make([]error, 0),
		}
	}
	switch typedErr := err.(type) {
	case nil:
		return me
	case *MultiError:
		for _, e := range typedErr.Errors {
			me.Errors = append(me.Errors, e)
		}
	default:
		me.Errors = append(me.Errors, err)
	}
	return me
}

// Error implements the error interface, and formats the errors one per line
func (me *MultiError) Error() string {
	if me == nil {
		return ""
	}
	message := fmt.Sprintf("%d errors:\n", len(me.Errors))
	delimiter := ""
	for _, err := range me.Errors {
		message += delimiter + err.Error()
		delimiter = "\n"
	}
	return message
}

// Len returns length of the inner error slice
func (me *MultiError) Len() int {
	if me == nil {
		return 0
	}
	return len(me.Errors)
}

// ErrorOrNil
func (me *MultiError) ErrorOrNil() error {
	if me == nil || len(me.Errors) == 0 {
		return nil
	}
	return me
}

const syncFnDryRunErrorPrefix = "Error returned from Sync Function"

// SyncFnDryRunError is returned when the sync function dry run returns an error.
// It wraps the original error for errors.Is and the type supports errors.As
type SyncFnDryRunError struct {
	Err error
}

func (e *SyncFnDryRunError) Error() string {
	if e == nil {
		return syncFnDryRunErrorPrefix
	}
	if e.Err == nil {
		return syncFnDryRunErrorPrefix
	}
	return syncFnDryRunErrorPrefix + ": " + e.Err.Error()
}

func (e *SyncFnDryRunError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// syncFunctionRejectionError is a sync function rejection. It keeps the message of the *HTTPError it wraps.
type syncFunctionRejectionError struct {
	err *HTTPError
}

// NewSyncFunctionRejectionError returns an error for a sync function rejection that matches ErrSyncFunctionRejection.
func NewSyncFunctionRejectionError(err *HTTPError) error {
	return &syncFunctionRejectionError{err: err}
}

func (e *syncFunctionRejectionError) Error() string { return e.err.Error() }

func (e *syncFunctionRejectionError) Unwrap() error { return e.err }

func (e *syncFunctionRejectionError) Is(target error) bool { return target == ErrSyncFunctionRejection }

const importFilterErrorPrefix = "Error returned from Import Filter"

// ImportFilterError is returned when the import filter dry run returns an error.
// It wraps the original error for errors.Is and the type supports errors.As
type ImportFilterDryRunError struct {
	Err error
}

func (e *ImportFilterDryRunError) Error() string {
	if e == nil {
		return importFilterErrorPrefix
	}
	if e.Err == nil {
		return importFilterErrorPrefix
	}
	return importFilterErrorPrefix + ": " + e.Err.Error()
}

func (e *ImportFilterDryRunError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

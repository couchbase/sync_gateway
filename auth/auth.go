//  Copyright 2012-Present Couchbase, Inc.
//
//  Use of this software is governed by the Business Source License included
//  in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
//  in that file, in accordance with the Business Source License, use of this
//  software will be governed by the Apache License, Version 2.0, included in
//  the file licenses/APL2.txt.

package auth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/couchbase/sync_gateway/base"
	ch "github.com/couchbase/sync_gateway/channels"
	"github.com/go-jose/go-jose/v4/jwt"
	pkgerrors "github.com/pkg/errors"
	"golang.org/x/crypto/bcrypt"
)

// Authenticator manages user authentication for a database.

type Authenticator struct {
	datastore       base.DataStore
	channelComputer ChannelComputer
	AuthenticatorOptions
	bcryptCostChanged bool
}

type AuthenticatorOptions struct {
	ClientPartitionWindow    time.Duration
	ChannelsWarningThreshold *uint32
	SessionCookieName        string
	BcryptCost               int
	LogCtx                   context.Context

	// Collections defines the set of collections used by the authenticator when rebuilding channels.
	// Channels are only recomputed for collections included in this set.
	// This can be used to limit (re-)computation of channel access to only those collections relevant to
	// a given operation. If not specified, is set to _default._default in NewAuthenticator constructor.
	Collections map[string]map[string]struct{}
	// MetaKeys generates key formats used to persist auth users, roles and sessions
	MetaKeys *base.MetadataKeys
	// PurgeSequence returns the sequence at or below which a user load compacts the user's channel history.
	// A return of 0 skips compaction, and a nil PurgeSequence turns compaction off.
	PurgeSequence func() uint64
}

// Interface for deriving the set of channels and roles a User/Role has access to.
// The instantiator of an Authenticator must provide an implementation.
type ChannelComputer interface {
	// ComputeChannelsForPrincipal returns the set of channels granted to the principal by documents in scope.collection
	ComputeChannelsForPrincipal(ctx context.Context, p Principal, scope string, collection string) (ch.TimedSet, error)

	// ComputeRolesForUser returns the set of roles granted to the user by documents in all collections
	ComputeRolesForUser(ctx context.Context, u User) (ch.TimedSet, error)
}

type userByEmailInfo struct {
	Username string
}

const (
	PrincipalUpdateMaxCasRetries = 20                 // Maximum number of attempted retries on cas failure updating principal
	DefaultBcryptCost            = bcrypt.DefaultCost // The default bcrypt cost to use for hashing passwords
)

// Constants used in CalculateMaxHistoryEntriesPerGrant
const (
	maximumHistoryBytes          = 1024 * 1024 // 1MB
	averageHistoryKeyBytes       = 250         // This is an estimate of key size in bytes, this includes channel name, the unix timestamp, "entries" key
	averageHistoryEntryPairBytes = 14          // Assume each sequence is 7 digits
	minHistoryEntriesPerGrant    = 1           // Floor of history entries count to ensure there is at least 1 entry
	maxHistoryEntriesPerGrant    = 10          // Ceiling of history entries count to ensure there is no more than 10 entries
)

const (
	GuestUserReadOnly = "Anonymous access is read-only"
)

var defaultCollectionMap = map[string]map[string]struct{}{base.DefaultScope: {base.DefaultCollection: struct{}{}}}

// Creates a new Authenticator that stores user info in the given Bucket.  Uses the default metadataKeys format
func NewAuthenticator(datastore base.DataStore, channelComputer ChannelComputer, options AuthenticatorOptions) *Authenticator {

	if len(options.Collections) == 0 {
		options.Collections = defaultCollectionMap
	}

	if options.MetaKeys == nil {
		options.MetaKeys = base.DefaultMetadataKeys
	}

	return &Authenticator{
		datastore:            datastore,
		channelComputer:      channelComputer,
		AuthenticatorOptions: options,
	}
}

func DefaultAuthenticatorOptions(ctx context.Context) AuthenticatorOptions {
	return AuthenticatorOptions{
		ClientPartitionWindow: base.DefaultClientPartitionWindow,
		SessionCookieName:     DefaultCookieName,
		BcryptCost:            DefaultBcryptCost,
		LogCtx:                ctx,
	}
}

func (auth *Authenticator) GetPrincipal(name string, isUser bool) (Principal, error) {
	if isUser {
		return auth.GetUser(name)
	}
	return auth.GetRole(name)
}

// Looks up the information for a user.
// If the username is "" it will return the default (guest) User object, not nil.
// By default the guest User has access to everything, i.e. Admin Party! This can
// be changed by altering its list of channels and saving the changes via SetUser.
func (auth *Authenticator) GetUser(name string) (User, error) {
	princ, err := auth.getPrincipal(auth.DocIDForUser(name), func() Principal {
		return &userImpl{
			roleImpl: roleImpl{
				docID: auth.DocIDForUser(name),
			},
		}
	})
	if err != nil {
		return nil, err
	} else if princ == nil {
		if name == "" {
			princ = auth.defaultGuestUser()
		} else {
			return nil, nil
		}
	}
	princ.(*userImpl).auth = auth
	return princ.(User), err
}

// Looks up the information for a role.
func (auth *Authenticator) GetRole(name string) (Role, error) {
	role, err := auth.GetRoleIncDeleted(name)
	if role != nil && role.IsDeleted() {
		return nil, err
	}
	return role, err
}

func (auth *Authenticator) GetRoleIncDeleted(name string) (Role, error) {
	docID := auth.DocIDForRole(name)
	princ, err := auth.getPrincipal(docID, func() Principal {
		return &roleImpl{
			docID: docID,
		}
	})
	role, _ := princ.(Role)
	return role, err
}

// Common implementation of GetUser and GetRole. factory() parameter returns a new empty instance.
// Returns (nil, nil) if the principal doesn't exist, or (nil, error) if getting it failed for some reason.
func (auth *Authenticator) getPrincipal(docID string, factory func() Principal) (Principal, error) {
	var princ Principal

	cas, err := auth.datastore.Update(auth.LogCtx, docID, 0, func(currentValue []byte) ([]byte, *uint32, bool, error) {
		// Be careful: this block can be invoked multiple times if there are races!
		if currentValue == nil {
			princ = nil
			return nil, nil, false, base.ErrUpdateCancel
		}

		princ = factory()
		if err := base.JSONUnmarshal(currentValue, princ); err != nil {
			return nil, nil, false, pkgerrors.WithStack(base.RedactErrorf("base.JSONUnmarshal() error for doc ID: %s in getPrincipal().  Error: %v", base.UD(docID), err))
		}
		changed := false
		if !princ.IsDeleted() {
			// Check whether any collection's channel list has been invalidated by a doc update -- if so, rebuild it:
			channelsChanged, err := auth.RebuildChannels(princ)
			if err != nil {
				base.WarnfCtx(auth.LogCtx, "RebuildChannels returned error: %v", err)
				return nil, nil, false, err
			}
			if channelsChanged {
				changed = true
			}
		}
		if user, ok := princ.(User); ok {
			if user.RoleNames() == nil {
				if err := auth.RebuildRoles(user); err != nil {
					base.WarnfCtx(auth.LogCtx, "RebuildRoles returned error: %v", err)
					return nil, nil, false, err
				}
				changed = true
			}
		}
		if auth.compactHistory(princ) {
			changed = true
		}

		if changed {
			// Save the updated doc:
			updatedBytes, marshalErr := base.JSONMarshal(princ)
			if marshalErr != nil {
				marshalErr = pkgerrors.WithStack(base.RedactErrorf("base.JSONUnmarshal() error for doc ID: %s in getPrincipal(). Error: %v", base.UD(docID), marshalErr))
			}
			return updatedBytes, nil, false, marshalErr
		} else {
			// Principal is valid, so stop the update
			return nil, nil, false, base.ErrUpdateCancel
		}
	})

	if err != nil && err != base.ErrUpdateCancel {
		return nil, err
	}

	// If a principal was found, set the cas
	if princ != nil {
		princ.SetCas(cas)
	}

	return princ, nil
}

// compactHistory removes the channel history of a user that ended at or before the purge sequence in every collection
// of the authenticator, and returns true if it removed any. It reads the purge sequence only when the user has channel history.
func (auth *Authenticator) compactHistory(princ Principal) bool {
	if auth.PurgeSequence == nil {
		return false
	}
	if _, isUser := princ.(User); !isUser {
		return false
	}
	var histories []TimedSetHistory
	for scope, collections := range auth.Collections {
		for collection := range collections {
			if history := princ.CollectionChannelHistory(scope, collection); len(history) > 0 {
				histories = append(histories, history)
			}
		}
	}
	if len(histories) == 0 {
		return false
	}
	purgeSeq := auth.PurgeSequence()
	if purgeSeq == 0 {
		return false
	}
	compacted := false
	for _, history := range histories {
		if len(history.PruneHistoryBySequence(purgeSeq)) > 0 {
			compacted = true
		}
	}
	if !compacted {
		return false
	}
	base.DebugfCtx(auth.LogCtx, base.KeyAccess, "Compacted channel history of %q at purge sequence %d", base.UD(princ.Name()), purgeSeq)
	return true
}

// Rebuild channels computes the full set of channels for all collections defined for the authenticator.
// For each collection in Authenticator.collections:
//   - if there is no CollectionAccess on the principal for the collection, rebuilds channels for that collection
//   - If CollectionAccess on the principal has been invalidated, rebuilds channels for that collection
func (auth *Authenticator) RebuildChannels(princ Principal) (changed bool, err error) {

	changed = false
	for scope, collections := range auth.Collections {
		for collection, _ := range collections {
			// If collection channels are nil, they have been invalidated and must be rebuilt
			if princ.CollectionChannels(scope, collection) == nil {
				err := auth.rebuildCollectionChannels(princ, scope, collection)
				if err != nil {
					return changed, err
				}
				changed = true
			}
		}
	}
	return changed, nil
}

func (auth *Authenticator) rebuildCollectionChannels(princ Principal, scope, collection string) error {

	// For the default collection, rebuild the top-level channels properties on the principal.  Otherwise rebuild the appropriate entry
	// in the principal CollectionAccess map.
	var ca PrincipalCollectionAccess
	if base.IsDefaultCollection(scope, collection) {
		ca = princ
	} else {
		ca = princ.getOrCreateCollectionAccess(scope, collection)
	}

	channels := ca.ExplicitChannels().Copy()

	if auth.channelComputer != nil {
		viewChannels, err := auth.channelComputer.ComputeChannelsForPrincipal(auth.LogCtx, princ, scope, collection)
		if err != nil {
			base.WarnfCtx(auth.LogCtx, "channelComputer.ComputeChannelsForPrincipal returned error for %v: %v", base.UD(princ), err)
			return err
		}
		channels.Add(viewChannels)
	}

	if userCollectionAccess, ok := ca.(UserCollectionAccess); ok {
		if jwt := userCollectionAccess.JWTChannels(); jwt != nil {
			channels.Add(jwt)
		}
	}

	// always grant access to the public document channel
	channels.AddChannel(ch.DocumentPublicChannel, 1)

	channelHistory := auth.calculateHistory(princ.Name(), ca.GetChannelInvalSeq(), ca.InvalidatedChannels(), channels, ca.ChannelHistory())

	if len(channelHistory) != 0 {
		ca.SetChannelHistory(channelHistory)
	}

	base.InfofCtx(auth.LogCtx, base.KeyAccess, "Recomputed channels for %q (%s.%s): %s", base.UD(princ.Name()), base.MD(scope), base.MD(collection), base.UD(channels))
	ca.SetChannelInvalSeq(0)
	ca.setChannels(channels)

	return nil
}

// Calculates history for either roles or channels
func (auth *Authenticator) calculateHistory(princName string, invalSeq uint64, invalGrants ch.TimedSet, newGrants ch.TimedSet, currentHistory TimedSetHistory) TimedSetHistory {
	// Initialize history if currently empty
	if currentHistory == nil {
		currentHistory = map[string]GrantHistory{}
	}

	// Iterate over invalidated grants
	for previousName, previousInfo := range invalGrants {

		// Check if the invalidated grant exists in the new set
		// If principal still has access to this grant then we don't need to build any history for it so skip
		if _, ok := newGrants[previousName]; ok {
			continue
		}

		// If we got here we know the grant has been revoked from the principal

		// Start building history for the principal. If it currently doesn't exist initialize it.
		currentHistoryForGrant, ok := currentHistory[previousName]
		if !ok {
			currentHistoryForGrant = GrantHistory{}
		}

		// Add grant to history
		currentHistoryForGrant.UpdatedAt = time.Now().Unix()
		currentHistoryForGrant.Entries = append(currentHistoryForGrant.Entries, GrantHistorySequencePair{
			StartSeq: previousInfo.Sequence,
			EndSeq:   invalSeq,
		})
		currentHistory[previousName] = currentHistoryForGrant
	}

	if prunedHistory := currentHistory.PruneHistory(auth.ClientPartitionWindow); len(prunedHistory) > 0 {
		base.DebugfCtx(auth.LogCtx, base.KeyCRUD, "RebuildChannels: Pruned principal history on %s for %s", base.UD(princName), base.UD(prunedHistory))
	}

	// Ensure no entries are larger than the allowed threshold
	maxHistoryEntriesPerGrant := CalculateMaxHistoryEntriesPerGrant(len(currentHistory))
	for grantName, grantHistory := range currentHistory {
		if len(grantHistory.Entries) > maxHistoryEntriesPerGrant {
			grantHistory.Entries[1].StartSeq = grantHistory.Entries[0].StartSeq
			grantHistory.Entries = grantHistory.Entries[1:]
			currentHistory[grantName] = grantHistory
		}
	}

	return currentHistory
}

func CalculateMaxHistoryEntriesPerGrant(channelCount int) int {
	maxEntries := 0

	if channelCount != 0 {
		maxEntries = (maximumHistoryBytes/channelCount - averageHistoryKeyBytes) / averageHistoryEntryPairBytes
	}

	// Even if we can fit it limit entries to 10
	maxEntries = base.Min(maxEntries, maxHistoryEntriesPerGrant)

	// In the event maxEntries is negative or 0 we should set a floor of 1 entry
	maxEntries = base.Max(maxEntries, minHistoryEntriesPerGrant)

	return maxEntries
}

func (auth *Authenticator) RebuildRoles(user User) error {
	var roles ch.TimedSet
	if auth.channelComputer != nil {
		var err error
		roles, err = auth.channelComputer.ComputeRolesForUser(auth.LogCtx, user)
		if err != nil {
			base.WarnfCtx(auth.LogCtx, "channelComputer.ComputeRolesForUser failed on user %s: %v", base.UD(user.Name()), err)
			return err
		}
	}
	if roles == nil {
		roles = ch.TimedSet{} // it mustn't be nil; nil means it's unknown
	}

	if explicit := user.ExplicitRoles(); explicit != nil {
		roles.Add(explicit)
	}

	if jwt := user.JWTRoles(); jwt != nil {
		roles.Add(jwt)
	}

	roleHistory := auth.calculateHistory(user.Name(), user.GetRoleInvalSeq(), user.InvalidatedRoles(), roles, user.RoleHistory())

	if len(roleHistory) != 0 {
		user.SetRoleHistory(roleHistory)
	}

	base.InfofCtx(auth.LogCtx, base.KeyAccess, "Computed roles for %q: %s", base.UD(user.Name()), base.UD(roles))
	user.SetRoleInvalSeq(0)
	user.setRolesSince(roles)
	return nil
}

// Looks up a User by email address.
func (auth *Authenticator) GetUserByEmail(email string) (User, error) {
	var info userByEmailInfo
	_, err := auth.datastore.Get(auth.LogCtx, auth.MetaKeys.UserEmailKey(email), &info)
	if base.IsDocNotFoundError(err) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	return auth.GetUser(info.Username)
}

// CAS-safe save of the information for a user/role.  For updates, expects the incoming principal to have
// p.Cas to be set correctly (done automatically for principals retrieved via auth functions).
func (auth *Authenticator) Save(p Principal) error {
	if err := p.validate(); err != nil {
		return err
	}

	casOut, writeErr := auth.datastore.WriteCas(auth.LogCtx, p.DocID(), 0, p.Cas(), p, 0)
	if writeErr != nil {
		return writeErr
	}
	p.SetCas(casOut)

	if user, ok := p.(User); ok {
		if user.Email() != "" {
			info := userByEmailInfo{user.Name()}
			if err := auth.datastore.Set(auth.LogCtx, auth.MetaKeys.UserEmailKey(user.Email()), 0, nil, info); err != nil {
				return err
			}
			// FIX: Fail if email address is already registered to another user
			// FIX: Unregister old email address if any
		}
	}
	base.InfofCtx(auth.LogCtx, base.KeyAuth, "Saved principal w/ name:%s, seq: #%d", base.UD(p.Name()), p.Sequence())
	return nil
}

// Used for resync.  Cancels update if provided resyncID matches existing on the principal
func (auth *Authenticator) UpdateSequenceNumberForResync(p Principal, seq uint64, resyncID string) error {

	if resyncID == "" {
		return errors.New("resyncID must not be empty")
	}
	if p.ResyncID() == resyncID {
		return nil
	}
	p.SetSequence(seq)
	p.SetResyncID(resyncID)
	casOut, writeErr := auth.datastore.WriteCas(auth.LogCtx, p.DocID(), 0, p.Cas(), p, 0)
	if writeErr != nil {
		return writeErr
	}
	p.SetCas(casOut)

	return nil
}

func (auth *Authenticator) InvalidateDefaultChannels(name string, isUser bool, invalSeq uint64) error {
	return auth.InvalidateChannels(name, isUser, base.ScopeAndCollectionNames{base.DefaultScopeAndCollectionName()}, invalSeq)
}

// Invalidates the channel list of a user/role by setting the ChannelInvalSeq to a non-zero value
func (auth *Authenticator) InvalidateChannels(name string, isUser bool, collections base.ScopeAndCollectionNames, invalSeq uint64) error {
	var princ Principal
	var docID string

	if isUser {
		docID = auth.DocIDForUser(name)
		princ = &userImpl{
			roleImpl: roleImpl{
				docID: docID,
			},
		}
	} else {
		docID = auth.DocIDForRole(name)
		princ = &roleImpl{
			docID: docID,
		}
	}

	base.InfofCtx(auth.LogCtx, base.KeyAccess, "Invalidate access of %q", base.UD(name))

	// Attempt to use subdoc if we're only modifying a single collection
	if len(collections) == 1 {
		scope := collections[0].ScopeName()
		collection := collections[0].CollectionName()

		subdocPath := "channel_inval_seq"
		if scope != base.DefaultScope || collection != base.DefaultCollection {
			subdocPath = "collection_access." + scope + "." + collection + "." + subdocPath
		}

		if subdocStore, ok := base.AsSubdocStore(auth.datastore); ok {
			err := subdocStore.SubdocInsert(auth.LogCtx, docID, subdocPath, 0, invalSeq)
			if err != nil && err != base.ErrAlreadyExists && err != base.ErrPathExists && err != base.ErrPathNotFound && !base.IsDocNotFoundError(err) {
				return err
			}
			return nil
		}
	}

	_, err := auth.datastore.Update(auth.LogCtx, docID, 0, func(current []byte) (updated []byte, expiry *uint32, isDelete bool, err error) {
		// If user/role doesn't exist cancel update
		if current == nil {
			return nil, nil, false, base.ErrUpdateCancel
		}

		err = base.JSONUnmarshal(current, &princ)
		if err != nil {
			return nil, nil, false, err
		}

		changed := false
		for _, collectionName := range collections {
			scope := collectionName.ScopeName()
			collection := collectionName.CollectionName()
			if princ.CollectionChannels(scope, collection) != nil {
				princ.setCollectionChannelInvalSeq(scope, collection, invalSeq)
				changed = true
			}
		}

		if !changed {
			return nil, nil, false, base.ErrUpdateCancel
		}

		updated, err = base.JSONMarshal(princ)
		return updated, nil, false, err
	})

	if err == base.ErrUpdateCancel {
		return nil
	}

	return err
}

// Invalidates the role list of a user by setting the RoleInvalSeq property to a non-zero value
func (auth *Authenticator) InvalidateRoles(username string, invalSeq uint64) error {
	docID := auth.DocIDForUser(username)
	base.InfofCtx(auth.LogCtx, base.KeyAccess, "Invalidate roles of %q", base.UD(username))

	if subdocStore, ok := base.AsSubdocStore(auth.datastore); ok {
		err := subdocStore.SubdocInsert(auth.LogCtx, docID, "role_inval_seq", 0, invalSeq)
		if err != nil && err != base.ErrAlreadyExists && err != base.ErrPathNotFound && err != base.ErrPathExists && !base.IsDocNotFoundError(err) {
			return err
		}
		return nil
	}

	_, err := auth.datastore.Update(auth.LogCtx, docID, 0, func(current []byte) (updated []byte, expiry *uint32, isDelete bool, err error) {
		// If user doesn't exist cancel update
		if current == nil {
			return nil, nil, false, base.ErrUpdateCancel
		}

		var user userImpl
		err = base.JSONUnmarshal(current, &user)
		if err != nil {
			return nil, nil, false, base.ErrUpdateCancel
		}

		// If user's roles are invalidated already we can cancel update
		if user.RoleNames() == nil {
			return nil, nil, false, base.ErrUpdateCancel
		}

		user.SetRoleInvalSeq(invalSeq)

		updated, err = base.JSONMarshal(&user)
		return updated, nil, false, err
	})

	if err == base.ErrUpdateCancel {
		return nil
	}

	return err
}

// Invalidates the computed roles and channels of a user by setting the ChannelInvalSeq to a non-zero value for all specified collections.
func (auth *Authenticator) InvalidateRolesAndChannels(username string, collections base.ScopeAndCollectionNames, invalSeq uint64) error {

	docID := auth.DocIDForUser(username)
	base.InfofCtx(auth.LogCtx, base.KeyAccess, "Invalidate computed role and channel access of %q for collections %v", base.UD(username), collections)

	_, err := auth.datastore.Update(auth.LogCtx, docID, 0, func(current []byte) (updated []byte, expiry *uint32, isDelete bool, err error) {
		// If user/role doesn't exist cancel update
		if current == nil {
			return nil, nil, false, base.ErrUpdateCancel
		}

		var user userImpl
		err = base.JSONUnmarshal(current, &user)
		if err != nil {
			return nil, nil, false, base.ErrUpdateCancel
		}

		changed := false
		// Invalidate channel access per collection
		for _, collection := range collections {
			scope := collection.ScopeName()
			collection := collection.CollectionName()
			if user.CollectionChannels(scope, collection) != nil {
				user.setCollectionChannelInvalSeq(scope, collection, invalSeq)
				changed = true
			}
		}

		// Invalidate role access
		if user.RoleNames() != nil {
			user.SetRoleInvalSeq(invalSeq)
			changed = true
		}

		if !changed {
			return nil, nil, false, base.ErrUpdateCancel
		}

		updated, err = base.JSONMarshal(&user)
		return updated, nil, false, err
	})

	if err == base.ErrUpdateCancel {
		return nil
	}

	return err
}

// Updates user email and writes user doc
func (auth *Authenticator) UpdateUserEmail(u User, email string) error {

	updateUserEmailCallback := func(currentPrincipal Principal) (updatedPrincipal Principal, err error) {
		currentUser, ok := currentPrincipal.(User)
		if !ok {
			return nil, base.ErrUpdateCancel
		}

		if currentUser.Email() == email {
			return currentUser, base.ErrUpdateCancel
		}

		base.DebugfCtx(auth.LogCtx, base.KeyAuth, "Updating user %s email to: %v", base.UD(u.Name()), base.UD(email))
		err = currentUser.SetEmail(email)
		if err != nil {
			return nil, err
		}
		currentUser.SetUpdatedAt()

		return currentUser, nil
	}

	return auth.casUpdatePrincipal(u, updateUserEmailCallback)
}

// rehashPassword will check the bcrypt cost of the given hash
// and will reset the user's password if the configured cost has since changed
// Callers must verify password is correct before calling this
func (auth *Authenticator) rehashPassword(user User, password string) error {

	// Exit early if bcryptCost has not been set
	if !auth.bcryptCostChanged {
		return nil
	}
	var hashCost int
	rehashPasswordCallback := func(currentPrincipal Principal) (updatedPrincipal Principal, err error) {

		currentUserImpl, ok := currentPrincipal.(*userImpl)
		if !ok {
			return nil, base.ErrUpdateCancel
		}

		hashCost, costErr := bcrypt.Cost(currentUserImpl.PasswordHash_)
		if costErr == nil && hashCost != auth.BcryptCost {
			// the cost of the existing hash is different than the configured bcrypt cost.
			// We'll re-hash the password to adopt the new cost:
			err = currentUserImpl.SetPassword(password)
			if err != nil {
				return nil, err
			}
			currentUserImpl.SetUpdatedAt()
			return currentUserImpl, nil
		} else {
			return nil, base.ErrUpdateCancel
		}
	}

	if err := auth.casUpdatePrincipal(user, rehashPasswordCallback); err != nil {
		return err
	}

	base.DebugfCtx(auth.LogCtx, base.KeyAuth, "User account %q changed password hash cost from %d to %d",
		base.UD(user.Name()), hashCost, auth.BcryptCost)
	return nil
}

type casUpdatePrincipalCallback func(p Principal) (updatedPrincipal Principal, err error)

// Updates principal using the specified callback function, then does a cas-safe write of the updated principal
// to the bucket.  On CAS failure, reloads the principal and reapplies the update, with up to PrincipalUpdateMaxCasRetries
func (auth *Authenticator) casUpdatePrincipal(p Principal, callback casUpdatePrincipalCallback) error {
	var err error
	for i := 1; i <= PrincipalUpdateMaxCasRetries; i++ {
		updatedPrincipal, err := callback(p)
		if err != nil {
			if err == base.ErrUpdateCancel {
				return nil
			} else {
				return err
			}
		}

		saveErr := auth.Save(updatedPrincipal)
		if saveErr == nil {
			return nil
		}

		if !base.IsCasMismatch(saveErr) {
			return err
		}

		base.InfofCtx(auth.LogCtx, base.KeyAuth, "CAS mismatch in casUpdatePrincipal, retrying.  Principal:%s", base.UD(p.Name()))

		switch p.(type) {
		case User:
			p, err = auth.GetUser(p.Name())
		case Role:
			p, err = auth.GetRole(p.Name())
		default:
			return fmt.Errorf("Unsupported principal type in casUpdatePrincipal (%T)", p)
		}

		if err != nil {
			return fmt.Errorf("Error reloading principal after CAS failure: %w", err)
		}
		if p == nil {
			return base.ErrNotFound
		}
	}
	base.InfofCtx(auth.LogCtx, base.KeyAuth, "Unable to update principal after %d attempts.  Principal:%s Error:%v", PrincipalUpdateMaxCasRetries, base.UD(p.Name()), err)
	return err
}

func (auth *Authenticator) DeleteUser(user User) error {
	if user.Email() != "" {
		if err := auth.datastore.Delete(auth.LogCtx, auth.MetaKeys.UserEmailKey(user.Email())); err != nil {
			base.InfofCtx(auth.LogCtx, base.KeyAuth, "Error deleting document ID for user email %s. Error: %v", base.UD(user.Email()), err)
		}
	}
	return auth.datastore.Delete(auth.LogCtx, user.DocID())
}

// PurgeRole removes the role document from the bucket.
func (auth *Authenticator) PurgeRole(role Role) error {
	return auth.datastore.Delete(auth.LogCtx, role.DocID())
}

// DeleteRole deletes the role. This invalidates the role at deleteSeq
func (auth *Authenticator) DeleteRole(role Role, deleteSeq uint64) error {
	return auth.casUpdatePrincipal(role, func(p Principal) (updatedPrincipal Principal, err error) {
		if p == nil || p.IsDeleted() {
			return p, base.ErrUpdateCancel
		}
		p.setDeleted(true)
		p.SetSequence(deleteSeq)
		p.SetUpdatedAt()

		// Update channel history for default collection
		channelHistory := auth.calculateHistory(p.Name(), deleteSeq, p.Channels(), nil, p.ChannelHistory())
		if len(channelHistory) != 0 {
			p.SetChannelHistory(channelHistory)
		}
		p.SetChannelInvalSeq(deleteSeq)

		// Update channel history for non-default collections
		roleCollectionAccess := role.GetCollectionsAccess()
		for _, scope := range roleCollectionAccess {
			for _, collectionAccess := range scope {
				collectionChannelHistory := auth.calculateHistory(p.Name(), deleteSeq, collectionAccess.Channels(), nil, collectionAccess.ChannelHistory())
				if len(collectionChannelHistory) != 0 {
					collectionAccess.SetChannelHistory(collectionChannelHistory)
				}
				collectionAccess.SetChannelInvalSeq(deleteSeq)
			}
		}

		return p, nil

	})
}

// Authenticates a user given the username and password.
// If the username and password are both "", it will return a default empty User object, not nil.
func (auth *Authenticator) AuthenticateUser(username string, password string) (User, error) {
	user, err := auth.GetUser(username)
	if err != nil && !base.IsDocNotFoundError(err) {
		return nil, err
	}

	if user == nil {
		base.InfofCtx(auth.LogCtx, base.KeyAuth, "HTTP auth failed for username=%q: user not found", base.UD(username))
		return nil, nil
	}

	authenticated, reason := user.AuthenticateWithReason(password)
	if !authenticated {
		base.InfofCtx(auth.LogCtx, base.KeyAuth, "HTTP auth failed for username=%q: %s", base.UD(username), reason)
		return nil, nil
	}

	return user, nil
}

func (auth *Authenticator) AuthenticateUntrustedJWT(rawToken string, oidcProviders OIDCProviderMap, localJWT LocalJWTProviderMap, callbackURLFunc OIDCCallbackURLFunc) (User, PrincipalConfig, error) {

	// Parse using the full list of supported algorithms, algorithm checking done during verify
	token, err := jwt.ParseSigned(rawToken, SupportedAlgorithmsSlice)
	if err != nil {
		base.DebugfCtx(auth.LogCtx, base.KeyAuth, "Error parsing JWT in AuthenticateUntrustedJWT: %v", err)
		return nil, PrincipalConfig{}, err
	}
	issuer, audiences, err := getIssuerWithAudience(token)
	if err != nil {
		base.DebugfCtx(auth.LogCtx, base.KeyAuth, "Error extracting issuer/audiences in AuthenticateUntrustedJWT: %v", err)
		return nil, PrincipalConfig{}, err
	}

	var authenticator jwtAuthenticator

	if single, ok := oidcProviders.getProviderWhenSingle(); ok && len(localJWT) == 0 {
		authenticator = single
	}
	if authenticator == nil {
		for providerName, provider := range oidcProviders {
			if provider.ValidFor(auth.LogCtx, issuer, audiences) {
				base.TracefCtx(auth.LogCtx, base.KeyAuth, "Using OIDC provider %q", providerName)
				authenticator = provider
				break
			}
		}
	}
	if authenticator == nil {
		for providerName, provider := range localJWT {
			if provider.ValidFor(auth.LogCtx, issuer, audiences) {
				base.TracefCtx(auth.LogCtx, base.KeyAuth, "Using local JWT provider %q", providerName)
				authenticator = provider
				break
			}
		}
	}
	if authenticator == nil {
		base.DebugfCtx(auth.LogCtx, base.KeyAuth, "No matching JWT/OIDC provider for issuer %v and audiences %v", base.UD(issuer), base.UD(audiences))
		return nil, PrincipalConfig{}, ErrNoMatchingProvider
	}

	var identity *Identity
	identity, err = authenticator.verifyToken(auth.LogCtx, rawToken, callbackURLFunc)
	if err != nil {
		base.DebugfCtx(auth.LogCtx, base.KeyAuth, "JWT invalid for provider %q: %v", err, authenticator.GetName())
		return nil, PrincipalConfig{}, base.HTTPErrorf(http.StatusUnauthorized, "Invalid JWT")
	}

	user, updates, _, err := auth.authenticateJWTIdentity(identity, authenticator)
	return user, updates, err
}

// Authenticates a user based on a JWT token obtained directly from a provider (auth code flow, refresh flow).
// Verifies the token claims, but doesn't require signature verification if allow_unsigned_provider_tokens is enabled.
// If the token is validated but the user for the username defined in the subject claim doesn't exist,
// creates the user when autoRegister=true.
func (auth *Authenticator) AuthenticateTrustedJWT(token string, provider *OIDCProvider, callbackURLFunc OIDCCallbackURLFunc) (user User,
	updates PrincipalConfig, tokenExpiry time.Time, err error) {

	var identity *Identity
	if provider.AllowUnsignedProviderTokens {
		// Verify claims - ensures that the token we received from the provider is valid for Sync Gateway
		identity, err = VerifyClaims(token, base.ValDefault(provider.ClientID, ""), provider.Issuer)
		if err != nil {
			base.InfofCtx(auth.LogCtx, base.KeyAuth, "Error verifying raw token in AuthenticateTrustedJWT: %v", err)
			return nil, PrincipalConfig{}, time.Time{}, err
		}
	} else {
		// Verify claims and signature on the JWT.
		var verifyErr error
		identity, verifyErr = provider.verifyToken(auth.LogCtx, token, callbackURLFunc)
		if verifyErr != nil {
			return nil, PrincipalConfig{}, time.Time{}, verifyErr
		}
	}

	return auth.authenticateJWTIdentity(identity, provider)
}

// authenticateOIDCIdentity obtains a Sync Gateway User for the JWT. Expects that the JWT has already been verified for OIDC compliance.
// TODO: possibly move this function to oidc.go
func (auth *Authenticator) authenticateJWTIdentity(identity *Identity, provider jwtAuthenticator) (user User, updates PrincipalConfig, tokenExpiry time.Time, err error) {
	// Note: any errors returned from this function will be converted to 403s with a generic message, so we need to
	// separately log them to ensure they're preserved for debugging.
	if identity == nil || identity.Subject == "" {
		base.InfofCtx(auth.LogCtx, base.KeyAuth, "Empty subject found in OIDC identity: %v", base.UD(identity))
		return nil, PrincipalConfig{}, time.Time{}, errors.New("subject not found in OIDC identity")
	}
	common := provider.common()
	username, err := getJWTUsername(common, identity)
	if err != nil {
		base.InfofCtx(auth.LogCtx, base.KeyAuth, "Error retrieving OIDCUsername for provider %q: %v", provider.GetName(), err)
		return nil, PrincipalConfig{}, time.Time{}, err
	}
	base.DebugfCtx(auth.LogCtx, base.KeyAuth, "Got username %q from JWT for provider %q", base.UD(username), provider.GetName())

	var jwtRoles, jwtChannels base.Set
	if common.RolesClaim != "" {
		jwtRoles, err = getJWTClaimAsSet(identity, common.RolesClaim)
		if err != nil {
			return nil, PrincipalConfig{}, time.Time{}, fmt.Errorf("failed to find JWT roles: %w", err)
		}
	} else {
		jwtRoles = base.Set{}
	}
	if common.ChannelsClaim != "" {
		jwtChannels, err = getJWTClaimAsSet(identity, common.ChannelsClaim)
		if err != nil {
			return nil, PrincipalConfig{}, time.Time{}, fmt.Errorf("failed to find JWT channels: %w", err)
		}
	} else {
		jwtChannels = base.Set{}
	}

	user, err = auth.GetUser(username)
	if err != nil {
		base.InfofCtx(auth.LogCtx, base.KeyAuth, "Error retrieving user for username %q: %v", base.UD(username), err)
		return nil, PrincipalConfig{}, time.Time{}, err
	}

	updates = PrincipalConfig{
		Name:        new(username),
		Email:       &identity.Email,
		JWTIssuer:   &common.Issuer,
		JWTRoles:    jwtRoles,
		JWTChannels: jwtChannels,
	}

	if user != nil {
		return user, updates, identity.Expiry, nil
	}

	// Auto-registration. This will normally be done when token is originally returned
	// to client by oidc callback, but also needed here to handle clients obtaining their own tokens.
	if common.Register {
		base.DebugfCtx(auth.LogCtx, base.KeyAuth, "Registering new user: %v with email: %v", base.UD(username), base.UD(identity.Email))
		user, err := auth.RegisterNewUser(username, identity.Email)
		if err != nil {
			base.InfofCtx(auth.LogCtx, base.KeyAuth, "Error registering new user: %v", err)
			return nil, PrincipalConfig{}, time.Time{}, err
		}
		return user, updates, identity.Expiry, nil
	}

	base.InfofCtx(auth.LogCtx, base.KeyAuth, "User %q not found and provider %q does not have Register enabled", base.UD(username), provider.GetName())
	return nil, PrincipalConfig{}, time.Time{}, nil
}

// Registers a new user account based on the given verified username and optional email address.
// Password will be random. The user will have access to no channels.  If the user already exists
// (race with a concurrent registration), returns the existing user with a nil error.
func (auth *Authenticator) RegisterNewUser(username, email string) (User, error) {
	secret, err := base.GenerateRandomSecret()
	if err != nil {
		return nil, err
	}

	user, err := auth.NewUserNoChannels(username, secret)
	if err != nil {
		return nil, err
	}

	if len(email) > 0 {
		if err := user.SetEmail(email); err != nil {
			base.WarnfCtx(auth.LogCtx, "Skipping SetEmail for user %q - Invalid email address provided: %q", base.UD(username), base.UD(email))
		}
	}
	user.SetUpdatedAt()
	user.SetCreatedAt(time.Now().UTC())

	err = auth.Save(user)
	if base.IsCasMismatch(err) {
		existing, getErr := auth.GetUser(username)
		if getErr != nil {
			return nil, getErr
		}
		if existing == nil {
			return nil, err
		}
		return existing, nil
	} else if err != nil {
		return nil, err
	}

	return user, err
}

func (a *Authenticator) DocIDForUser(username string) string {
	return a.MetaKeys.UserKey(username)
}

func (a *Authenticator) DocIDForRole(name string) string {
	return a.MetaKeys.RoleKey(name)
}

func (a *Authenticator) DocIDForUserEmail(email string) string {
	return a.MetaKeys.UserEmailKey(email)
}

func (a *Authenticator) DocIDForSession(sessionID string) string {
	return a.MetaKeys.SessionKey(sessionID)
}

func GetExplicitCollectionChannelsForAuditEvent(collAccess map[string]map[string]*CollectionAccess) map[string]map[string][]string {
	channelAccess := make(map[string]map[string][]string)
	for scopeName, scope := range collAccess {
		explicitChans := make(map[string][]string)
		for collectionName, collection := range scope {
			explicitChans[collectionName] = collection.ExplicitChannels().AllKeys()
		}
		channelAccess[scopeName] = explicitChans
	}
	return channelAccess
}

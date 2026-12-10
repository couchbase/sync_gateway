// Copyright 2022-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.
package rest

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/couchbase/sync_gateway/auth"
	"github.com/couchbase/sync_gateway/base"
	"github.com/couchbase/sync_gateway/channels"
	"github.com/couchbase/sync_gateway/db"
	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
	"github.com/couchbase/sync_gateway/testing/sgtest"
)

type ChannelRevocationTester struct {
	restTester *RestTester
	test       testing.TB

	fillerDocVersion   DocVersion
	roleVersion        DocVersion
	roleChannelVersion DocVersion
	userChannelVersion DocVersion

	roles        UserRolesTemp
	roleChannels ChannelsTemp
	userChannels ChannelsTemp
}

const (
	revocationTestRole = "foo"
	revocationTestUser = "user"
)

func (tester *ChannelRevocationTester) addRole(user, role string) {
	if tester.roles.Roles == nil {
		tester.roles.Roles = map[string][]string{}
	}

	tester.roles.Roles[user] = append(tester.roles.Roles[user], fmt.Sprintf("role:%s", role))
	tester.roleVersion = tester.restTester.UpdateDoc("userRoles", tester.roleVersion, string(base.MustJSONMarshal(tester.test, tester.roles)))
	tester.restTester.WaitForPendingChanges()
}

func (tester *ChannelRevocationTester) removeRole(user, role string) {
	delIdx := -1
	roles := tester.roles.Roles[user]
	for idx, val := range roles {
		if val == fmt.Sprintf("role:%s", role) {
			delIdx = idx
			break
		}
	}
	tester.roles.Roles[revocationTestUser] = append(roles[:delIdx], roles[delIdx+1:]...)
	tester.roleVersion = tester.restTester.UpdateDoc("userRoles", tester.roleVersion, string(base.MustJSONMarshal(tester.test, tester.roles)))
	tester.restTester.WaitForPendingChanges()
}

// addRoleChannel grants a channel for the default collection to a role
func (tester *ChannelRevocationTester) addRoleChannel(role, channel string) {
	if tester.roleChannels.Channels == nil {
		tester.roleChannels.Channels = map[string][]string{}
	}

	role = fmt.Sprintf("role:%s", role)

	tester.roleChannels.Channels[role] = append(tester.roleChannels.Channels[role], channel)
	tester.roleChannelVersion = tester.restTester.UpdateDoc("roleChannels", tester.roleChannelVersion, string(base.MustJSONMarshal(tester.test, tester.roleChannels)))
	tester.restTester.WaitForPendingChanges()
}

func (tester *ChannelRevocationTester) removeRoleChannel(role, channel string) {
	delIdx := -1
	role = fmt.Sprintf("role:%s", role)
	channelsSlice := tester.roleChannels.Channels[role]
	for idx, val := range channelsSlice {
		if val == channel {
			delIdx = idx
			break
		}
	}
	tester.roleChannels.Channels[role] = append(channelsSlice[:delIdx], channelsSlice[delIdx+1:]...)
	tester.roleChannelVersion = tester.restTester.UpdateDoc("roleChannels", tester.roleChannelVersion, string(base.MustJSONMarshal(tester.test, tester.roleChannels)))
	tester.restTester.WaitForPendingChanges()
}

func (tester *ChannelRevocationTester) addUserChannel(user, channel string) {
	if tester.userChannels.Channels == nil {
		tester.userChannels.Channels = map[string][]string{}
	}

	tester.userChannels.Channels[user] = append(tester.userChannels.Channels[user], channel)
	tester.userChannelVersion = tester.restTester.UpdateDoc("userChannels", tester.userChannelVersion, string(base.MustJSONMarshal(tester.test, tester.userChannels)))
	tester.restTester.WaitForPendingChanges()
}

func (tester *ChannelRevocationTester) removeUserChannel(user string, channel string) {
	delIdx := -1
	channelsSlice := tester.userChannels.Channels[user]
	for idx, val := range channelsSlice {
		if val == channel {
			delIdx = idx
			break
		}
	}
	tester.userChannels.Channels[revocationTestUser] = append(channelsSlice[:delIdx], channelsSlice[delIdx+1:]...)
	tester.userChannelVersion = tester.restTester.UpdateDoc("userChannels", tester.userChannelVersion, string(base.MustJSONMarshal(tester.test, tester.userChannels)))
	tester.restTester.WaitForPendingChanges()
}

// fillToSeq writes filler documents (with empty bodies) for each sequence between the current db sequence and the requested sequence
func (tester *ChannelRevocationTester) fillToSeq(seq uint64) {
	ctx := base.DatabaseLogCtx(base.TestCtx(tester.test), tester.restTester.GetDatabase().Name, nil)
	currentSeq, err := tester.restTester.GetDatabase().LastSequence(ctx)
	require.NoError(tester.test, err)

	loopCount := seq - currentSeq
	for i := 0; i < int(loopCount); i++ {
		tester.fillerDocVersion = tester.restTester.UpdateDoc("fillerDoc", tester.fillerDocVersion, "{}")
	}
}

func (tester *ChannelRevocationTester) getChanges(sinceSeq any, expectedLength int) ChangesResults {
	// Ensure any previous mutations have caught up before issuing changes request
	tester.restTester.WaitForPendingChanges()

	return tester.restTester.WaitForChangesWithOptions(expectedLength, WaitForChangesOptions{
		Method:   http.MethodGet,
		URL:      fmt.Sprintf("/{{.keyspace}}/_changes?since=%v&revocations=true", sinceSeq),
		Username: "user",
	})
}

func InitScenario(t testing.TB, rtConfig *RestTesterConfig) (ChannelRevocationTester, *RestTester) {

	defaultSyncFn := `
			function (doc, oldDoc){
				if (doc._id === 'userRoles'){
					for (var key in doc.roles){
						role(key, doc.roles[key]);
					}
				}
				if (doc._id === 'roleChannels'){
					for (var key in doc.channels){
						access(key, doc.channels[key]);
					}
				}
				if (doc._id === 'userChannels'){
					for (var key in doc.channels){
						access(key, doc.channels[key]);
					}
				}
				if (doc._id.indexOf("doc") >= 0){
					channel(doc.channels);
				}
			}`

	if rtConfig == nil {
		rtConfig = &RestTesterConfig{
			SyncFn: defaultSyncFn,
		}
	} else if rtConfig.SyncFn == "" {
		rtConfig.SyncFn = defaultSyncFn
	}

	rt := NewRestTester(t, rtConfig)

	revocationTester := ChannelRevocationTester{
		test:       rt.TB(),
		restTester: rt,
	}

	rt.CreateUser(revocationTestUser, nil)

	resp := rt.SendAdminRequest("PUT", "/{{.db}}/_role/foo", `{}`)
	RequireStatus(t, resp, http.StatusCreated)

	return revocationTester, rt
}

func TestRevocationScenario1(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	resp := rt.SendAdminRequest("PUT", "/{{.keyspace}}/doc1", `{"channels": "ch1"}`)
	RequireStatus(t, resp, http.StatusCreated)

	revocationTester.fillToSeq(4)
	revocationTester.addRoleChannel("foo", "ch1")

	changes := revocationTester.getChanges(5, 0)
	assert.Equal(t, "5", changes.Last_Seq.String())

	revocationTester.fillToSeq(19)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(25)

	changes = revocationTester.getChanges(5, 1)
	assert.Equal(t, "20:3", changes.Last_Seq.String())

	revocationTester.fillToSeq(40)

	changes = revocationTester.getChanges(25, 0)
	assert.Equal(t, "25", changes.Last_Seq.String())

	revocationTester.fillToSeq(44)
	revocationTester.removeRole("user", "foo")
	revocationTester.fillToSeq(54)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(64)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(74)
	revocationTester.addRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(80)

	changes = revocationTester.getChanges(40, 1)
	assert.Equal(t, "75:3", changes.Last_Seq.String())

	revocationTester.fillToSeq(84)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(94)
	revocationTester.removeRole("user", "foo")
	revocationTester.fillToSeq(110)

	changes = revocationTester.getChanges(80, 1)
	assert.Equal(t, "85:3", changes.Last_Seq.String())
	assert.True(t, changes.Results[0].Revoked)
}

func TestRevocationScenario2(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	resp := rt.SendAdminRequest("PUT", "/{{.keyspace}}/doc1", `{"channels": "ch1"}`)
	RequireStatus(t, resp, http.StatusCreated)

	revocationTester.fillToSeq(4)
	revocationTester.addRoleChannel("foo", "ch1")

	changes := revocationTester.getChanges(5, 0)
	assert.Equal(t, "5", changes.Last_Seq.String())

	revocationTester.fillToSeq(19)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(25)

	changes = revocationTester.getChanges(5, 1)
	assert.Equal(t, "20:3", changes.Last_Seq.String())

	revocationTester.fillToSeq(44)
	revocationTester.removeRole("user", "foo")

	revocationTester.fillToSeq(50)
	changes = revocationTester.getChanges(25, 1)
	assert.Equal(t, "45:3", changes.Last_Seq.String())
	assert.True(t, changes.Results[0].Revoked)

	revocationTester.fillToSeq(54)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(64)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(74)
	revocationTester.addRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(80)

	changes = revocationTester.getChanges(50, 1)
	assert.Equal(t, "75:3", changes.Last_Seq.String())

	revocationTester.fillToSeq(84)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(94)
	revocationTester.removeRole("user", "foo")
	revocationTester.fillToSeq(110)

	changes = revocationTester.getChanges(80, 1)
	assert.Equal(t, "85:3", changes.Last_Seq.String())
	assert.True(t, changes.Results[0].Revoked)
}

func TestRevocationScenario3(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	resp := rt.SendAdminRequest("PUT", "/{{.keyspace}}/doc1", `{"channels": "ch1"}`)
	RequireStatus(t, resp, http.StatusCreated)

	revocationTester.fillToSeq(4)
	revocationTester.addRoleChannel("foo", "ch1")

	changes := revocationTester.getChanges(5, 0)
	assert.Equal(t, "5", changes.Last_Seq.String())

	revocationTester.fillToSeq(19)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(25)

	changes = revocationTester.getChanges(5, 1)
	assert.Equal(t, "20:3", changes.Last_Seq.String())

	revocationTester.fillToSeq(44)
	revocationTester.removeRole("user", "foo")
	revocationTester.fillToSeq(54)
	revocationTester.removeRoleChannel("foo", "ch1")

	revocationTester.fillToSeq(60)
	changes = revocationTester.getChanges(25, 1)
	assert.Equal(t, "45:3", changes.Last_Seq.String())
	assert.True(t, changes.Results[0].Revoked)

	revocationTester.fillToSeq(64)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(74)
	revocationTester.addRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(80)

	changes = revocationTester.getChanges(50, 1)
	assert.Equal(t, "75:3", changes.Last_Seq.String())

	revocationTester.fillToSeq(84)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(94)
	revocationTester.removeRole("user", "foo")
	revocationTester.fillToSeq(110)

	changes = revocationTester.getChanges(80, 1)
	assert.Equal(t, "85:3", changes.Last_Seq.String())
	assert.True(t, changes.Results[0].Revoked)
}

func TestRevocationScenario4(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	resp := rt.SendAdminRequest("PUT", "/{{.keyspace}}/doc1", `{"channels": "ch1"}`)
	RequireStatus(t, resp, http.StatusCreated)

	revocationTester.fillToSeq(4)
	revocationTester.addRoleChannel("foo", "ch1")

	changes := revocationTester.getChanges(5, 0)
	assert.Equal(t, "5", changes.Last_Seq.String())

	revocationTester.fillToSeq(19)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(25)

	changes = revocationTester.getChanges(5, 1)
	assert.Equal(t, "20:3", changes.Last_Seq.String())

	revocationTester.fillToSeq(44)
	revocationTester.removeRole("user", "foo")
	revocationTester.fillToSeq(54)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(64)
	revocationTester.addRole("user", "foo")

	revocationTester.fillToSeq(70)
	changes = revocationTester.getChanges(25, 1)
	assert.Equal(t, "55:3", changes.Last_Seq.String())
	assert.True(t, changes.Results[0].Revoked)

	revocationTester.fillToSeq(74)
	revocationTester.addRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(80)

	changes = revocationTester.getChanges(50, 1)
	assert.Equal(t, "75:3", changes.Last_Seq.String())

	revocationTester.fillToSeq(84)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(94)
	revocationTester.removeRole("user", "foo")
	revocationTester.fillToSeq(110)

	changes = revocationTester.getChanges(80, 1)
	assert.Equal(t, "85:3", changes.Last_Seq.String())
	assert.True(t, changes.Results[0].Revoked)
}

func TestRevocationScenario5(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	resp := rt.SendAdminRequest("PUT", "/{{.keyspace}}/doc1", `{"channels": "ch1"}`)
	RequireStatus(t, resp, http.StatusCreated)

	revocationTester.fillToSeq(4)
	revocationTester.addRoleChannel("foo", "ch1")

	changes := revocationTester.getChanges(5, 0)
	assert.Equal(t, "5", changes.Last_Seq.String())

	revocationTester.fillToSeq(19)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(25)

	changes = revocationTester.getChanges(5, 1)
	assert.Equal(t, "20:3", changes.Last_Seq.String())

	revocationTester.fillToSeq(44)
	revocationTester.removeRole("user", "foo")
	revocationTester.fillToSeq(54)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(64)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(74)
	revocationTester.addRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(80)

	changes = revocationTester.getChanges(25, 1)
	assert.Equal(t, "75:3", changes.Last_Seq.String())

	revocationTester.fillToSeq(84)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(94)
	revocationTester.removeRole("user", "foo")
	revocationTester.fillToSeq(110)

	changes = revocationTester.getChanges(80, 1)
	assert.Equal(t, "85:3", changes.Last_Seq.String())
	assert.True(t, changes.Results[0].Revoked)
}

func TestRevocationScenario6(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	resp := rt.SendAdminRequest("PUT", "/{{.keyspace}}/doc1", `{"channels": "ch1"}`)
	RequireStatus(t, resp, http.StatusCreated)

	revocationTester.fillToSeq(4)
	revocationTester.addRoleChannel("foo", "ch1")

	changes := revocationTester.getChanges(5, 0)
	assert.Equal(t, "5", changes.Last_Seq.String())

	revocationTester.fillToSeq(19)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(25)

	changes = revocationTester.getChanges(5, 1)
	assert.Equal(t, "20:3", changes.Last_Seq.String())

	revocationTester.fillToSeq(44)
	revocationTester.removeRole("user", "foo")
	revocationTester.fillToSeq(54)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(64)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(74)
	revocationTester.addRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(84)
	revocationTester.removeRoleChannel("foo", "ch1")

	revocationTester.fillToSeq(90)

	changes = revocationTester.getChanges(25, 1)
	assert.Equal(t, "55:3", changes.Last_Seq.String())
	assert.True(t, changes.Results[0].Revoked)

	revocationTester.fillToSeq(94)
	revocationTester.removeRole("user", "foo")
	revocationTester.fillToSeq(110)

	changes = revocationTester.getChanges(90, 0)
	assert.Equal(t, "90", changes.Last_Seq.String())
}

func TestRevocationScenario7(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	resp := rt.SendAdminRequest("PUT", "/{{.keyspace}}/doc1", `{"channels": "ch1"}`)
	RequireStatus(t, resp, http.StatusCreated)

	revocationTester.fillToSeq(4)
	revocationTester.addRoleChannel("foo", "ch1")

	changes := revocationTester.getChanges(5, 0)
	assert.Equal(t, "5", changes.Last_Seq.String())

	revocationTester.fillToSeq(19)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(25)

	changes = revocationTester.getChanges(5, 1)
	assert.Equal(t, "20:3", changes.Last_Seq.String())

	revocationTester.fillToSeq(44)
	revocationTester.removeRole("user", "foo")
	revocationTester.fillToSeq(54)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(64)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(74)
	revocationTester.addRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(84)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(94)
	revocationTester.removeRole("user", "foo")

	revocationTester.fillToSeq(100)

	changes = revocationTester.getChanges(25, 1)
	assert.Equal(t, "45:3", changes.Last_Seq.String())
	assert.True(t, changes.Results[0].Revoked)

	revocationTester.fillToSeq(110)

	changes = revocationTester.getChanges(100, 0)
	assert.Equal(t, "100", changes.Last_Seq.String())
}

func TestRevocationScenario8(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	resp := rt.SendAdminRequest("PUT", "/{{.keyspace}}/doc1", `{"channels": "ch1"}`)
	RequireStatus(t, resp, http.StatusCreated)

	revocationTester.fillToSeq(4)
	revocationTester.addRoleChannel("foo", "ch1")

	changes := revocationTester.getChanges(5, 0)
	assert.Equal(t, "5", changes.Last_Seq.String())

	revocationTester.fillToSeq(19)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(44)
	revocationTester.removeRole("user", "foo")

	revocationTester.fillToSeq(50)
	changes = revocationTester.getChanges(5, 0)
	assert.Equal(t, "5", changes.Last_Seq.String())

	revocationTester.fillToSeq(54)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(64)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(74)
	revocationTester.addRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(84)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(94)
	revocationTester.removeRole("user", "foo")

	revocationTester.fillToSeq(110)
	changes = revocationTester.getChanges(50, 0)
	assert.Equal(t, "50", changes.Last_Seq.String())
}

func TestRevocationScenario9(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	resp := rt.SendAdminRequest("PUT", "/{{.keyspace}}/doc1", `{"channels": "ch1"}`)
	RequireStatus(t, resp, http.StatusCreated)

	revocationTester.fillToSeq(4)
	revocationTester.addRoleChannel("foo", "ch1")

	changes := revocationTester.getChanges(5, 0)
	assert.Equal(t, "5", changes.Last_Seq.String())

	revocationTester.fillToSeq(19)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(44)
	revocationTester.removeRole("user", "foo")
	revocationTester.fillToSeq(54)
	revocationTester.removeRoleChannel("foo", "ch1")

	revocationTester.fillToSeq(60)
	changes = revocationTester.getChanges(5, 0)
	assert.Equal(t, "5", changes.Last_Seq.String())

	revocationTester.fillToSeq(64)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(74)
	revocationTester.addRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(84)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(94)
	revocationTester.removeRole("user", "foo")

	revocationTester.fillToSeq(110)
	changes = revocationTester.getChanges(60, 0)
	assert.Equal(t, "60", changes.Last_Seq.String())
}

func TestRevocationScenario10(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	resp := rt.SendAdminRequest("PUT", "/{{.keyspace}}/doc1", `{"channels": "ch1"}`)
	RequireStatus(t, resp, http.StatusCreated)

	revocationTester.fillToSeq(4)
	revocationTester.addRoleChannel("foo", "ch1")

	changes := revocationTester.getChanges(5, 0)
	assert.Equal(t, "5", changes.Last_Seq.String())

	revocationTester.fillToSeq(19)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(44)
	revocationTester.removeRole("user", "foo")
	revocationTester.fillToSeq(54)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(64)
	revocationTester.addRole("user", "foo")

	revocationTester.fillToSeq(70)
	changes = revocationTester.getChanges(5, 0)
	assert.Equal(t, "5", changes.Last_Seq.String())

	revocationTester.fillToSeq(74)
	revocationTester.addRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(84)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(94)
	revocationTester.removeRole("user", "foo")

	revocationTester.fillToSeq(110)
	changes = revocationTester.getChanges(70, 0)
	assert.Equal(t, "70", changes.Last_Seq.String())
}

func TestRevocationScenario11(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	resp := rt.SendAdminRequest("PUT", "/{{.keyspace}}/doc1", `{"channels": "ch1"}`)
	RequireStatus(t, resp, http.StatusCreated)

	revocationTester.fillToSeq(4)
	revocationTester.addRoleChannel("foo", "ch1")

	changes := revocationTester.getChanges(5, 0)
	assert.Equal(t, "5", changes.Last_Seq.String())

	revocationTester.fillToSeq(19)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(44)
	revocationTester.removeRole("user", "foo")
	revocationTester.fillToSeq(54)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(64)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(74)
	revocationTester.addRoleChannel("foo", "ch1")

	revocationTester.fillToSeq(80)
	changes = revocationTester.getChanges(5, 1)
	assert.Equal(t, "75:3", changes.Last_Seq.String())

	revocationTester.fillToSeq(84)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(94)
	revocationTester.removeRole("user", "foo")

	revocationTester.fillToSeq(110)
	changes = revocationTester.getChanges(80, 1)
	assert.Equal(t, "85:3", changes.Last_Seq.String())
	assert.True(t, changes.Results[0].Revoked)
}

func TestRevocationScenario12(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	resp := rt.SendAdminRequest("PUT", "/{{.keyspace}}/doc1", `{"channels": "ch1"}`)
	RequireStatus(t, resp, http.StatusCreated)

	revocationTester.fillToSeq(4)
	revocationTester.addRoleChannel("foo", "ch1")

	changes := revocationTester.getChanges(5, 0)
	assert.Equal(t, "5", changes.Last_Seq.String())

	revocationTester.fillToSeq(19)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(44)
	revocationTester.removeRole("user", "foo")
	revocationTester.fillToSeq(54)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(64)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(74)
	revocationTester.addRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(84)
	revocationTester.removeRoleChannel("foo", "ch1")

	revocationTester.fillToSeq(90)
	changes = revocationTester.getChanges(5, 0)
	assert.Equal(t, "5", changes.Last_Seq.String())

	revocationTester.fillToSeq(94)
	revocationTester.removeRole("user", "foo")

	revocationTester.fillToSeq(110)
	changes = revocationTester.getChanges(90, 0)
	assert.Equal(t, "90", changes.Last_Seq.String())
}

func TestRevocationScenario13(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	resp := rt.SendAdminRequest("PUT", "/{{.keyspace}}/doc1", `{"channels": "ch1"}`)
	RequireStatus(t, resp, http.StatusCreated)

	revocationTester.fillToSeq(4)
	revocationTester.addRoleChannel("foo", "ch1")

	changes := revocationTester.getChanges(5, 0)
	assert.Equal(t, "5", changes.Last_Seq.String())

	revocationTester.fillToSeq(19)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(44)
	revocationTester.removeRole("user", "foo")
	revocationTester.fillToSeq(54)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(64)
	revocationTester.addRole("user", "foo")
	revocationTester.fillToSeq(74)
	revocationTester.addRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(84)
	revocationTester.removeRoleChannel("foo", "ch1")
	revocationTester.fillToSeq(94)
	revocationTester.removeRole("user", "foo")

	revocationTester.fillToSeq(100)
	changes = revocationTester.getChanges(5, 0)
	assert.Equal(t, "5", changes.Last_Seq.String())

	revocationTester.fillToSeq(110)
	changes = revocationTester.getChanges(100, 0)
	assert.Equal(t, "100", changes.Last_Seq.String())
}

func TestRevocationScenario14(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	resp := rt.SendAdminRequest("PUT", "/{{.keyspace}}/doc1", `{"channels": "ch1"}`)
	RequireStatus(t, resp, http.StatusCreated)

	revocationTester.fillToSeq(4)
	revocationTester.addRoleChannel("foo", "ch1")

	changes := revocationTester.getChanges(5, 0)
	assert.Equal(t, "5", changes.Last_Seq.String())

	revocationTester.fillToSeq(19)
	revocationTester.addRole("user", "foo")

	revocationTester.fillToSeq(25)
	changes = revocationTester.getChanges(5, 1)
	assert.Equal(t, "20:3", changes.Last_Seq.String())

	revocationTester.fillToSeq(44)
	revocationTester.removeRole("user", "foo")

	changes = revocationTester.getChanges(25, 1)
	assert.Equal(t, "45:3", changes.Last_Seq.String())
	assert.True(t, changes.Results[0].Revoked)
}

func TestEnsureRevocationAfterDocMutation(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	// Give role access to channel A and give user access to role
	revocationTester.addRoleChannel("foo", "A")
	revocationTester.addRole("user", "foo")

	// Skip to seq 4 Create doc channel A
	revocationTester.fillToSeq(4)
	const docID = "doc"
	version := rt.PutDoc(docID, `{"channels": "A"}`)

	// Skip to seq 10 then do pull since 4 to get doc
	revocationTester.fillToSeq(10)
	changes := revocationTester.getChanges(4, 1)
	assert.Equal(t, "5", changes.Last_Seq.String())

	// Skip to seq 14 then revoke role from user
	revocationTester.fillToSeq(14)
	revocationTester.removeRole("user", "foo")

	// Skip to seq 19 and then update doc foo
	revocationTester.fillToSeq(19)
	_ = rt.UpdateDoc(docID, version, `{"channels": "A"}`)
	rt.WaitForPendingChanges()

	// Get changes and ensure doc is revoked through ID-only revocation
	changes = revocationTester.getChanges(10, 1)
	assert.Equal(t, "15:20", changes.Last_Seq.String())
	assert.True(t, changes.Results[0].Revoked)
}

func TestEnsureRevocationUsingDocHistory(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	// Give role access to channel A and give user access to role
	revocationTester.addRoleChannel("foo", "A")
	revocationTester.addRole("user", "foo")

	// Skip to seq 4 Create doc channel A
	revocationTester.fillToSeq(4)
	const docID = "doc"
	version := rt.PutDoc(docID, `{"channels": "A"}`)

	// Do pull to get doc
	changes := revocationTester.getChanges(4, 1)
	assert.Equal(t, "5", changes.Last_Seq.String())

	// Revoke channel from role at seq 8
	revocationTester.fillToSeq(7)
	revocationTester.removeRoleChannel("foo", "A")

	// Remove doc from A and re-add
	version = rt.UpdateDoc(docID, version, "{}")
	_ = rt.UpdateDoc(docID, version, `{"channels": "A"}`)

	changes = revocationTester.getChanges(5, 1)
	assert.Equal(t, "8:10", changes.Last_Seq.String())
	assert.True(t, changes.Results[0].Revoked)
}

// TestRevocationLimitDoesNotSkipLaterSequences stops a changes feed on a revocation entry whose Seq is
// after the revocation. Resuming from the last_seq given must still deliver docs written in between.
func TestRevocationLimitDoesNotSkipLaterSequences(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	revocationTester.addUserChannel("user", "A")
	revocationTester.addUserChannel("user", "B")

	revocationTester.fillToSeq(9)
	docAVersion := rt.PutDoc("docA", `{"channels": "A"}`)
	changes := revocationTester.getChanges(9, 1)
	require.Equal(t, "10", changes.Last_Seq.String())

	// Revoke A at 11, write docB to B at 12, then update docA at 13
	revocationTester.removeUserChannel("user", "A")
	_ = rt.PutDoc("docB", `{"channels": "B"}`)
	_ = rt.UpdateDoc("docA", docAVersion, `{"channels": "A"}`)
	rt.WaitForPendingChanges()

	// The docA revocation is ordered at 11, ahead of docB, so limit=1 returns only the revocation
	changes = rt.WaitForChangesWithOptions(1, WaitForChangesOptions{
		Method:   http.MethodGet,
		URL:      "/{{.keyspace}}/_changes?since=10&revocations=true&limit=1",
		Username: "user",
	})
	require.Equal(t, "docA", changes.Results[0].ID)
	require.True(t, changes.Results[0].Revoked)
	require.Equal(t, "11:13", changes.Last_Seq.String())

	changes = revocationTester.getChanges(changes.Last_Seq, 1)
	assert.Equal(t, "docB", changes.Results[0].ID)
}

// TestRevocationLimitWithGrantAtSameSequence revokes A and grants B in the same user update, then stops a
// changes feed on a revocation entry with Seq after that update. Resuming must still deliver B's later docs.
func TestRevocationLimitWithGrantAtSameSequence(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	rt := NewRestTester(t, &RestTesterConfig{SyncFn: channels.DocChannelsSyncFunction})
	defer rt.Close()

	const username = "user"
	rt.CreateUser(username, []string{"A"})
	a1Version := rt.PutDoc("a1", `{"channels": "A"}`)
	rt.WaitForPendingChanges()
	require.Equal(t, "2", rt.GetChanges("/{{.keyspace}}/_changes?revocations=true", username).Last_Seq.String())

	// Write b1 at 3, swap the user from A to B at 4, write b2 at 5, then update a1 at 6
	_ = rt.PutDoc("b1", `{"channels": "B"}`)
	resp := rt.SendAdminRequest(http.MethodPut, "/{{.db}}/_user/"+username,
		GetUserPayload(t, "", RestTesterDefaultUserPassword, "", rt.GetSingleDataStore(), []string{"B"}, nil))
	RequireStatus(t, resp, http.StatusOK)
	_ = rt.PutDoc("b2", `{"channels": "B"}`)
	_ = rt.UpdateDoc("a1", a1Version, `{"channels": "A"}`)
	rt.WaitForPendingChanges()

	// B's backfill (Seq < 4) sorts before the a1 revocation (Seq 6 > 4) within the entries at 4
	changes := rt.GetChanges("/{{.keyspace}}/_changes?since=2&revocations=true&limit=2", username)
	require.Len(t, changes.Results, 2)
	require.Equal(t, "b1", changes.Results[0].ID)
	require.Equal(t, "4:3", changes.Results[0].Seq.String())
	require.Equal(t, "a1", changes.Results[1].ID)
	require.True(t, changes.Results[1].Revoked)
	require.Equal(t, "4:6", changes.Last_Seq.String())

	// B's backfill is finished, so the resume sends only what follows the entries at 4
	changes = rt.GetChanges("/{{.keyspace}}/_changes?revocations=true&since="+changes.Last_Seq.String(), username)
	changes.RequireDocIDs(t, []string{"_user/" + username, "b2"})
}

// TestRevocationLimitWithGrantAtSameSequenceAndSkippedSequence is TestRevocationLimitWithGrantAtSameSequence with
// a skipped sequence in B, which must still be delivered once it arrives.
func TestRevocationLimitWithGrantAtSameSequenceAndSkippedSequence(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	rt := NewRestTester(t, &RestTesterConfig{
		SyncFn: channels.DocChannelsSyncFunction,
		DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{
			CacheConfig: &CacheConfig{
				// Move sequence 4 to skipped quickly
				ChannelCacheConfig: &ChannelCacheConfig{MaxWaitPending: new(uint32(5))},
			},
		}},
	})
	defer rt.Close()

	const username = "user"
	rt.CreateUser(username, []string{"A"})
	a1Version := rt.PutDoc("a1", `{"channels": "A"}`)
	rt.WaitForPendingChanges()
	require.Equal(t, "2", rt.GetChanges("/{{.keyspace}}/_changes?revocations=true", username).Last_Seq.String())

	// Swap the user from A to B at 3, allocate 4 without writing it, then update a1 at 5
	resp := rt.SendAdminRequest(http.MethodPut, "/{{.db}}/_user/"+username,
		GetUserPayload(t, "", RestTesterDefaultUserPassword, "", rt.GetSingleDataStore(), []string{"B"}, nil))
	RequireStatus(t, resp, http.StatusOK)
	skippedSeq, err := db.AllocateTestSequence(rt.Context(), rt.GetDatabase())
	require.NoError(t, err)
	require.Equal(t, uint64(4), skippedSeq)
	_ = rt.UpdateDoc("a1", a1Version, `{"channels": "A"}`)
	rt.WaitForPendingChanges()

	base.RequireWaitForStat(t, func() int64 {
		rt.GetDatabase().UpdateCalculatedStats(rt.Context())
		return rt.GetDatabase().DbStats.Cache().NumCurrentSeqsSkipped.Value()
	}, 1)

	changes := rt.GetChanges("/{{.keyspace}}/_changes?since=2&revocations=true&limit=1", username)
	changes.RequireDocIDs(t, []string{"a1"})
	require.True(t, changes.Results[0].Revoked)

	// Write sequence 4 into B late
	collection, _ := rt.GetSingleTestDatabaseCollection()
	db.WriteDirect(t, collection, []string{"B"}, skippedSeq)
	rt.WaitForSequenceNotSkipped(skippedSeq)

	changes = rt.GetChanges("/{{.keyspace}}/_changes?revocations=true&since="+changes.Last_Seq.String(), username)
	changes.GetChangeEntry(t, "doc-4")
}

// newRevocationGapConfig returns a RestTester config whose cache keeps a gap pending until the test fills it. Its sync
// function grants doc.channels to doc.accessUser when that is set, and otherwise puts the doc in doc.channels.
func newRevocationGapConfig() *RestTesterConfig {
	return &RestTesterConfig{
		SyncFn: `function(doc) {
			if (doc.accessUser) {
				access(doc.accessUser, doc.channels);
			} else {
				channel(doc.channels);
			}
		}`,
		DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{
			CacheConfig: &CacheConfig{
				ChannelCacheConfig: &ChannelCacheConfig{MaxWaitPending: new(uint32(60_000))},
			},
		}},
	}
}

// allocateGap allocates a sequence without writing it, so the cache stops below it until fillGap.
func allocateGap(rt *RestTester) uint64 {
	t := rt.TB()
	t.Helper()
	gapSeq, err := db.AllocateTestSequence(rt.Context(), rt.GetDatabase())
	require.NoError(t, err)
	return gapSeq
}

// requirePendingBehindGap waits until numPending sequences are pending behind gapSeq, with the cache stopped just
// below it.
func requirePendingBehindGap(rt *RestTester, gapSeq uint64, numPending int) {
	t := rt.TB()
	t.Helper()
	changeCache := rt.GetDatabase().ChangeCacheForTest(t)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		pending, _ := changeCache.DispatchStateForTest(t)
		assert.Equal(c, numPending, pending, "sequences pending behind gap %d", gapSeq)
	}, 10*time.Second, time.Millisecond)
	require.Equal(t, gapSeq-1, rt.GetDatabase().ChannelCacheForTest(t).GetHighCacheSequence())
}

// fillGap writes gapSeq as a doc in a channel no test user can see, and waits for the cache to catch up past it.
func fillGap(rt *RestTester, gapSeq uint64) {
	t := rt.TB()
	t.Helper()
	collection, _ := rt.GetSingleTestDatabaseCollection()
	db.WriteDirect(t, collection, []string{"gapChannel"}, gapSeq)
	rt.WaitForPendingChanges()
}

// readUntilEmpty reads the user's changes feed with revocations from cr.Last_Seq, limit entries per request, until a
// request returns nothing. It appends the entries to cr.Results, moves cr.Last_Seq on, and returns how many it read.
func (cr *ChangesResults) readUntilEmpty(rt *RestTester, username string, limit int) int {
	t := rt.TB()
	t.Helper()
	const maxPages = 20
	numEntries := 0
	for page, more := 0, true; more; page++ {
		require.Less(t, page, maxPages, "changes feed did not end, last since %s", cr.Last_Seq)
		uri := "/{{.keyspace}}/_changes?revocations=true&since=" + cr.Last_Seq.String()
		if limit > 0 {
			uri += fmt.Sprintf("&limit=%d", limit)
		}
		changes := rt.GetChanges(uri, username)
		cr.Results = append(cr.Results, changes.Results...)
		cr.Last_Seq = changes.Last_Seq
		numEntries += len(changes.Results)
		more = len(changes.Results) > 0
	}
	return numEntries
}

// requireBackfillAfterPendingAccessSwap moves the user from channel A to channel B with swapAccess while the change
// cache is still below the swap's sequence, and checks the user still gets channel B's backfill. The changes request
// made before the cache catches up finds B's grant past the cached sequence and defers B's backfill, so it must not
// send A's revocation either: that would move since to the swap's sequence, after which B is only read from above the
// revoked doc's sequence.
func requireBackfillAfterPendingAccessSwap(rt *RestTester, username string, swapAccess func()) {
	t := rt.TB()
	t.Helper()
	// b1 is below a1, so only a backfill can send it once since is past a1.
	_ = rt.PutDoc("b1", `{"channels": "B"}`)
	_ = rt.PutDoc("a1", `{"channels": "A"}`)
	rt.WaitForPendingChanges()
	var changes ChangesResults
	changes.readUntilEmpty(rt, username, 0)
	require.True(t, changes.IsSent("a1"))

	gapSeq := allocateGap(rt)
	swapAccess()
	requirePendingBehindGap(rt, gapSeq, 1)
	changes.readUntilEmpty(rt, username, 0)
	fillGap(rt, gapSeq)
	changes.readUntilEmpty(rt, username, 0)

	assert.True(t, changes.IsRevoked("a1"), "a1 must be revoked once the user loses A")
	assert.True(t, changes.IsSent("b1"), "b1 must be backfilled once the user gains B, last since %s", changes.Last_Seq)
}

// TestRoleChannelSwapPastCachedSequenceBackfillsGrantedChannel swaps a role's admin channels from A to B in one
// update while the update is past the cached sequence.
func TestRoleChannelSwapPastCachedSequenceBackfillsGrantedChannel(t *testing.T) {
	defer db.SuspendSequenceBatching()()
	rt := NewRestTester(t, newRevocationGapConfig())
	defer rt.Close()

	const username, roleName = "user", "role"
	resp := rt.SendAdminRequest(http.MethodPut, "/{{.db}}/_role/"+roleName, GetRolePayload(t, "", rt.GetSingleDataStore(), []string{"A"}))
	RequireStatus(t, resp, http.StatusCreated)
	rt.CreateUser(username, nil, roleName)

	requireBackfillAfterPendingAccessSwap(rt, username, func() {
		resp := rt.SendAdminRequest(http.MethodPut, "/{{.db}}/_role/"+roleName, GetRolePayload(t, "", rt.GetSingleDataStore(), []string{"B"}))
		RequireStatus(t, resp, http.StatusOK)
	})
}

// TestAccessGrantSwapPastCachedSequenceBackfillsGrantedChannel swaps the user from A to B with one write of a doc
// whose sync function calls access(), so the grant and the revocation are at that doc's sequence, past the cached
// sequence.
func TestAccessGrantSwapPastCachedSequenceBackfillsGrantedChannel(t *testing.T) {
	defer db.SuspendSequenceBatching()()
	rt := NewRestTester(t, newRevocationGapConfig())
	defer rt.Close()

	const username = "user"
	rt.CreateUser(username, nil)
	grantsVersion := rt.PutDoc("grants", `{"accessUser": "`+username+`", "channels": "A"}`)

	requireBackfillAfterPendingAccessSwap(rt, username, func() {
		_ = rt.UpdateDoc("grants", grantsVersion, `{"accessUser": "`+username+`", "channels": "B"}`)
	})
}

// TestRevocationPastCachedSequenceKeepsRetainedChannelChanges revokes A from a user who keeps C, while the revocation
// is past the cached sequence. The sequences are:
//
//	#1 user with A and C, #2 a1 in A, #3 gap, #4 c1 in C, #5 user loses A
//
// The gap stops the cache at #2. Sending a1's revocation then, as 5:2, would move since to 5:2. Once the gap fills,
// C would be read from after #4, as its grant is older than the revocation, so c1 would never be sent.
func TestRevocationPastCachedSequenceKeepsRetainedChannelChanges(t *testing.T) {
	defer db.SuspendSequenceBatching()()
	rt := NewRestTester(t, newRevocationGapConfig())
	defer rt.Close()

	const username = "user"
	rt.CreateUser(username, []string{"A", "C"})
	_ = rt.PutDoc("a1", `{"channels": "A"}`)
	rt.WaitForPendingChanges()
	var changes ChangesResults
	changes.readUntilEmpty(rt, username, 0)
	require.True(t, changes.IsSent("a1"))

	gapSeq := allocateGap(rt)
	_ = rt.PutDoc("c1", `{"channels": "C"}`)
	rt.SetUserChannels(username, "C")
	requirePendingBehindGap(rt, gapSeq, 2)
	changes.readUntilEmpty(rt, username, 0)
	fillGap(rt, gapSeq)
	changes.readUntilEmpty(rt, username, 0)

	assert.True(t, changes.IsRevoked("a1"), "a1 must be revoked once the user loses A")
	assert.True(t, changes.IsSent("c1"), "c1 must be sent, as the user keeps C, last since %s", changes.Last_Seq)
}

// TestRevocationSentForDocUpdatedPastCachedSequence revokes A at a sequence the cache has reached, from a doc whose
// latest update hasn't been cached yet. The sequences are:
//
//	#1 user with A, #2 a1 in A, #3 user loses A, #4 gap, #5 a1 updated, still in A
//
// The revocation feed reads the bucket rather than the cache, so a1's revocation comes back as 3:5, past the cached
// sequence #3. It must still be sent: the revocation itself is cached, and only revocations past the cached sequence
// wait for it.
func TestRevocationSentForDocUpdatedPastCachedSequence(t *testing.T) {
	defer db.SuspendSequenceBatching()()
	rt := NewRestTester(t, newRevocationGapConfig())
	defer rt.Close()

	const username = "user"
	rt.CreateUser(username, []string{"A"})
	a1Version := rt.PutDoc("a1", `{"channels": "A"}`)
	rt.WaitForPendingChanges()
	changes := rt.GetChanges("/{{.keyspace}}/_changes?revocations=true", username)
	changes.GetChangeEntry(t, "a1")

	rt.SetUserChannels(username)
	rt.WaitForPendingChanges()

	gapSeq := allocateGap(rt)
	_ = rt.UpdateDoc("a1", a1Version, `{"channels": "A"}`)
	requirePendingBehindGap(rt, gapSeq, 1)

	changes = rt.GetChanges("/{{.keyspace}}/_changes?revocations=true&since="+changes.Last_Seq.String(), username)
	revocation := changes.GetChangeEntry(t, "a1")
	assert.True(t, revocation.Revoked, "a1 must be revoked")
	assert.Equal(t, "3:5", revocation.Seq.String())
}

// TestDeferredRevocationOneShotChanges checks that a one-shot changes request holds back a revocation past the
// cached sequence, and that the next request sends it once the gap fills. The sequences are:
//
//	#1 user with A, #2 a1 in A, #3 gap, #4 user loses A
func TestDeferredRevocationOneShotChanges(t *testing.T) {
	defer db.SuspendSequenceBatching()()
	rt := NewRestTester(t, newRevocationGapConfig())
	defer rt.Close()

	const username = "user"
	rt.CreateUser(username, []string{"A"})
	_ = rt.PutDoc("a1", `{"channels": "A"}`)
	rt.WaitForPendingChanges()
	var changes ChangesResults
	changes.readUntilEmpty(rt, username, 0)
	require.True(t, changes.IsSent("a1"))

	gapSeq := allocateGap(rt)
	rt.SetUserChannels(username)
	requirePendingBehindGap(rt, gapSeq, 1)
	require.Zero(t, changes.readUntilEmpty(rt, username, 0), "the revocation is held back while the cache is below it")

	fillGap(rt, gapSeq)
	changes.readUntilEmpty(rt, username, 0)
	assert.True(t, changes.IsRevoked("a1"), "a1 must be revoked once the cache passes the revocation")
}

// TestDeferredRevocationSentAfterGapSkipped revokes A while the revocation is past the cached sequence, and the gap
// is then skipped instead of filled. The sequences are:
//
//	#1 user with A, #2 a1 in A, #3 gap, #4 user loses A, #5 and #6 docs the user can't see
//
// #6 takes the pending count over max_num_pending, so #3 is skipped and the cache moves to #6.
func TestDeferredRevocationSentAfterGapSkipped(t *testing.T) {
	defer db.SuspendSequenceBatching()()
	rtConfig := newRevocationGapConfig()
	rtConfig.DatabaseConfig.CacheConfig.ChannelCacheConfig.MaxNumPending = new(2)
	rt := NewRestTester(t, rtConfig)
	defer rt.Close()

	const username = "user"
	rt.CreateUser(username, []string{"A"})
	_ = rt.PutDoc("a1", `{"channels": "A"}`)
	rt.WaitForPendingChanges()
	var changes ChangesResults
	changes.readUntilEmpty(rt, username, 0)
	require.True(t, changes.IsSent("a1"))

	gapSeq := allocateGap(rt)
	require.Equal(t, uint64(3), gapSeq)
	rt.SetUserChannels(username)
	requirePendingBehindGap(rt, gapSeq, 1)
	require.Zero(t, changes.readUntilEmpty(rt, username, 0), "the revocation is held back while the cache is below it")

	_ = rt.PutDoc("hidden1", `{"channels": "gapChannel"}`)
	_ = rt.PutDoc("hidden2", `{"channels": "gapChannel"}`)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, uint64(6), rt.GetDatabase().ChannelCacheForTest(t).GetHighCacheSequence())
	}, 10*time.Second, time.Millisecond)
	require.True(t, rt.GetDatabase().ChangeCacheForTest(t).WasSkipped(gapSeq))

	changes.readUntilEmpty(rt, username, 0)
	assert.True(t, changes.IsRevoked("a1"), "a1 must be revoked once the gap is skipped")
}

// TestRevocationsEitherSideOfCachedSequence revokes several channels below the cached sequence and B past it. The
// revocations below the cached sequence must not wait for B's, and nothing in C may be lost. Revocations are read in
// map order, so more channels below the cached sequence make it likelier that one is read after B's.
func TestRevocationsEitherSideOfCachedSequence(t *testing.T) {
	defer db.SuspendSequenceBatching()()
	rt := NewRestTester(t, newRevocationGapConfig())
	defer rt.Close()

	const username = "user"
	cachedRevocations := []string{"A1", "A2", "A3", "A4", "A5", "A6", "A7", "A8"}
	rt.CreateUser(username, append([]string{"B", "C"}, cachedRevocations...))
	for _, channel := range append([]string{"B"}, cachedRevocations...) {
		_ = rt.PutDoc("doc"+channel, `{"channels": "`+channel+`"}`)
	}
	rt.WaitForPendingChanges()
	var changes ChangesResults
	changes.readUntilEmpty(rt, username, 0)
	require.True(t, changes.IsSent("docB"))

	rt.SetUserChannels(username, "B", "C")
	rt.WaitForPendingChanges()

	gapSeq := allocateGap(rt)
	_ = rt.PutDoc("c1", `{"channels": "C"}`)
	rt.SetUserChannels(username, "C")
	requirePendingBehindGap(rt, gapSeq, 2)

	changes.readUntilEmpty(rt, username, 0)
	for _, channel := range cachedRevocations {
		assert.True(t, changes.IsRevoked("doc"+channel), "doc%s must be revoked before the gap fills, as its revocation is cached", channel)
	}
	assert.False(t, changes.IsRevoked("docB"), "docB's revocation is held back while the cache is below it")

	fillGap(rt, gapSeq)
	changes.readUntilEmpty(rt, username, 0)
	assert.True(t, changes.IsRevoked("docB"), "docB must be revoked once the user loses B")
	assert.True(t, changes.IsSent("c1"), "c1 must be sent, as the user keeps C, last since %s", changes.Last_Seq)
}

// TestDeferredRevocationDuringTriggeredByResume resumes a grant's backfill from a TriggeredBy since, while a later
// revocation is past the cached sequence. The rest of the backfill must be sent at once, and the revocation once the
// gap fills. The sequences are:
//
//	#1 user with A, #2 a1 in A, #3 b1 in B, #4 b2 in B, #5 user gets B, #6 gap, #7 user loses A
func TestDeferredRevocationDuringTriggeredByResume(t *testing.T) {
	defer db.SuspendSequenceBatching()()
	rt := NewRestTester(t, newRevocationGapConfig())
	defer rt.Close()

	const username = "user"
	rt.CreateUser(username, []string{"A"})
	_ = rt.PutDoc("a1", `{"channels": "A"}`)
	_ = rt.PutDoc("b1", `{"channels": "B"}`)
	_ = rt.PutDoc("b2", `{"channels": "B"}`)
	rt.SetUserChannels(username, "A", "B")
	rt.WaitForPendingChanges()

	changes := rt.GetChanges("/{{.keyspace}}/_changes?revocations=true&since=2&limit=1", username)
	changes.RequireDocIDs(t, []string{"b1"})
	require.Equal(t, "5:3", changes.Last_Seq.String())

	gapSeq := allocateGap(rt)
	require.Equal(t, uint64(6), gapSeq)
	rt.SetUserChannels(username, "B")
	requirePendingBehindGap(rt, gapSeq, 1)

	changes.readUntilEmpty(rt, username, 1)
	assert.True(t, changes.IsSent("b2"), "b2 must be backfilled, as B's grant is cached, last since %s", changes.Last_Seq)
	assert.Empty(t, changes.RevokedDocIDs(), "the revocation is held back while the cache is below it")

	fillGap(rt, gapSeq)
	changes.readUntilEmpty(rt, username, 1)
	assert.Equal(t, []string{"a1"}, changes.RevokedDocIDs(), "last since %s", changes.Last_Seq)
}

// requireLongpollWokenByPendingRevocation parks a longpoll feed on a revocation of channel A, made by revoke, while
// the revocation is past the cached sequence. The gap is filled with a doc the user can't see, so only polling the
// cache can send the revocation once the gap fills.
func requireLongpollWokenByPendingRevocation(rt *RestTester, username string, revoke func()) {
	t := rt.TB()
	t.Helper()
	_ = rt.PutDoc("a1", `{"channels": "A"}`)
	rt.WaitForPendingChanges()
	var changes ChangesResults
	changes.readUntilEmpty(rt, username, 0)
	require.True(t, changes.IsSent("a1"))

	gapSeq := allocateGap(rt)
	revoke()
	requirePendingBehindGap(rt, gapSeq, 1)

	caughtUpWaiter := rt.GetDatabase().NewPullReplicationCaughtUpWaiter(t)
	longpollDone := make(chan *TestResponse, 1)
	go func() {
		longpollDone <- rt.SendUserRequest(http.MethodGet,
			"/{{.keyspace}}/_changes?feed=longpoll&timeout=20000&revocations=true&since="+changes.Last_Seq.String(), "", username)
	}()
	caughtUpWaiter.AddAndWait(1)
	fillGap(rt, gapSeq)

	var longpollResp *TestResponse
	select {
	case longpollResp = <-longpollDone:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "longpoll feed did not wake once the cache passed the revocation")
	}
	RequireStatus(t, longpollResp, http.StatusOK)
	var longpollChanges ChangesResults
	require.NoError(t, base.JSONUnmarshal(longpollResp.Body.Bytes(), &longpollChanges))
	assert.True(t, longpollChanges.IsRevoked("a1"), "a1 must be revoked once the cache passes the revocation")
}

// TestSyncFunctionRevocationPastCachedSequenceWakesLongpoll revokes A from the user with a sync function access()
// change. The sequences are:
//
//	#1 user, #2 grants doc gives A, #3 a1 in A, #4 gap, #5 grants doc takes A away
func TestSyncFunctionRevocationPastCachedSequenceWakesLongpoll(t *testing.T) {
	defer db.SuspendSequenceBatching()()
	rt := NewRestTester(t, newRevocationGapConfig())
	defer rt.Close()

	const username = "user"
	rt.CreateUser(username, nil)
	grantsVersion := rt.PutDoc("grants", `{"accessUser": "`+username+`", "channels": "A"}`)

	requireLongpollWokenByPendingRevocation(rt, username, func() {
		_ = rt.UpdateDoc("grants", grantsVersion, `{"accessUser": "`+username+`", "channels": []}`)
	})
}

// TestRoleRevocationPastCachedSequenceWakesLongpoll revokes A from the user by taking it off the user's role. The
// role doc is notified when it is written, while the gap still holds it, so that wake comes too early to send the
// revocation. The sequences are:
//
//	#1 role with A, #2 user with the role, #3 a1 in A, #4 gap, #5 role loses A
func TestRoleRevocationPastCachedSequenceWakesLongpoll(t *testing.T) {
	defer db.SuspendSequenceBatching()()
	rt := NewRestTester(t, newRevocationGapConfig())
	defer rt.Close()

	const username, roleName = "user", "role"
	resp := rt.SendAdminRequest(http.MethodPut, "/{{.db}}/_role/"+roleName, GetRolePayload(t, "", rt.GetSingleDataStore(), []string{"A"}))
	RequireStatus(t, resp, http.StatusCreated)
	rt.CreateUser(username, nil, roleName)

	requireLongpollWokenByPendingRevocation(rt, username, func() {
		resp := rt.SendAdminRequest(http.MethodPut, "/{{.db}}/_role/"+roleName, GetRolePayload(t, "", rt.GetSingleDataStore(), []string{}))
		RequireStatus(t, resp, http.StatusOK)
	})
}

// TestRevocationLimitDoesNotRevokeDocsNeverAccessible stops a changes feed part way through one channel's
// revocation, then resumes into a second channel's revocation. Docs written to the second channel after access
// was lost must not be sent as revocations.
func TestRevocationLimitDoesNotRevokeDocsNeverAccessible(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	rt := NewRestTester(t, &RestTesterConfig{SyncFn: channels.DocChannelsSyncFunction})
	defer rt.Close()

	const username = "user"
	updateUserChannels := func(chans []string) {
		resp := rt.SendAdminRequest(http.MethodPut, "/{{.db}}/_user/"+username,
			GetUserPayload(t, "", RestTesterDefaultUserPassword, "", rt.GetSingleDataStore(), chans, nil))
		RequireStatus(t, resp, http.StatusOK)
		// The cache skips a user doc's feed event if the doc has changed again before it's processed, so wait for each
		// update to be seen, otherwise its sequence ends up skipped and last_seq gains a LowSeq
		rt.WaitForPendingChanges()
	}

	rt.CreateUser(username, []string{"A", "C"})
	a1Version := rt.PutDoc("a1", `{"channels": "A"}`)
	_ = rt.PutDoc("c1", `{"channels": "C"}`)
	rt.WaitForPendingChanges()
	require.Equal(t, "3", rt.GetChanges("/{{.keyspace}}/_changes?revocations=true", username).Last_Seq.String())

	// Revoke A at 4, revoke C at 5, write c_secret to C at 6, then update a1 at 7
	updateUserChannels([]string{"C"})
	updateUserChannels([]string{})
	_ = rt.PutDoc("c_secret", `{"channels": "C"}`)
	_ = rt.UpdateDoc("a1", a1Version, `{"channels": "A"}`)
	rt.WaitForPendingChanges()

	changes := rt.GetChanges("/{{.keyspace}}/_changes?since=3&revocations=true&limit=1", username)
	changes.RequireDocIDs(t, []string{"a1"})
	require.Equal(t, "4:7", changes.Last_Seq.String())

	changes = rt.GetChanges("/{{.keyspace}}/_changes?revocations=true&since="+changes.Last_Seq.String(), username)
	changes.RequireDocIDs(t, []string{"c1", "_user/" + username})
	require.True(t, changes.GetChangeEntry(t, "c1").Revoked)
}

func TestRevocationWithAdminChannels(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	rt := NewRestTester(t, &RestTesterConfig{SyncFn: channels.DocChannelsSyncFunction})
	defer rt.Close()
	dataStore := rt.GetSingleDataStore()

	rt.CreateUser("user", []string{"A"})

	resp := rt.SendAdminRequest("PUT", "/{{.keyspace}}/doc", `{"channels": ["A"]}`)
	RequireStatus(t, resp, http.StatusCreated)

	changes := rt.WaitForChanges(2, "/{{.keyspace}}/_changes?since=0&revocations=true", "user", false)

	assert.Equal(t, "doc", changes.Results[1].ID)
	assert.False(t, changes.Results[0].Revoked)

	resp = rt.SendAdminRequest("PUT", "/db/_user/user", GetUserPayload(t, "", "letmein", "", dataStore, []string{}, nil))
	RequireStatus(t, resp, http.StatusOK)

	changes = rt.WaitForChanges(2, fmt.Sprintf("/{{.keyspace}}/_changes?since=%d&revocations=true", 2), "user", false)

	assert.Equal(t, "doc", changes.Results[0].ID)
	assert.True(t, changes.Results[0].Revoked)

	body := fmt.Sprintf(`{"channels": {%q:{%q:["A"]}}}`, dataStore.ScopeName(), dataStore.CollectionName())
	resp = rt.SendAdminRequest("POST", "/db/_user/user/_access_history/compact", body)
	RequireStatus(t, resp, http.StatusOK)

	changes = rt.WaitForChanges(1, fmt.Sprintf("/{{.keyspace}}/_changes?since=%d&revocations=true", 2), "user", false)
	assert.Equal(t, "_user/user", changes.Results[0].ID)
}

func TestRevocationWithAdminRoles(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	rt := NewRestTester(t, &RestTesterConfig{SyncFn: channels.DocChannelsSyncFunction})
	defer rt.Close()

	resp := rt.SendAdminRequest("PUT", "/db/_role/role", GetRolePayload(t, "", rt.GetSingleDataStore(), []string{"A"}))
	RequireStatus(t, resp, http.StatusCreated)

	resp = rt.SendAdminRequest("PUT", "/db/_user/user", `{"admin_roles": ["role"], "password": "letmein"}`)
	RequireStatus(t, resp, http.StatusCreated)

	resp = rt.SendAdminRequest("PUT", "/{{.keyspace}}/doc", `{"channels": ["A"]}`)
	RequireStatus(t, resp, http.StatusCreated)

	changes := rt.WaitForChanges(2, "/{{.keyspace}}/_changes?since=0&revocations=true", "user", false)

	assert.Equal(t, "doc", changes.Results[1].ID)
	assert.False(t, changes.Results[1].Revoked)

	resp = rt.SendAdminRequest("PUT", "/db/_user/user", `{"admin_roles": []}`)
	RequireStatus(t, resp, http.StatusOK)

	changes = rt.WaitForChanges(2, fmt.Sprintf("/{{.keyspace}}/_changes?since=%d&revocations=true", 3), "user", false)

	assert.Equal(t, "doc", changes.Results[0].ID)
	assert.True(t, changes.Results[0].Revoked)
}

func TestRevocationMutationMovesIntoRevokedChannel(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	revocationTester.addRole("user", "foo")
	revocationTester.addRoleChannel("foo", "A")

	revocationTester.fillToSeq(4)
	const docID = "doc"
	const doc2ID = "doc2"
	docVersion := rt.PutDoc(docID, `{"channels": []}`)
	doc2Version := rt.PutDoc(doc2ID, `{"channels": ["A"]}`)

	changes := revocationTester.getChanges(0, 2)
	assert.Len(t, changes.Results, 2)
	assert.Equal(t, doc2ID, changes.Results[1].ID)

	revocationTester.removeRole("user", "foo")
	_ = rt.UpdateDoc(docID, docVersion, `{"channels": ["A"]}`)
	_ = rt.UpdateDoc(doc2ID, doc2Version, `{"channels": ["A"], "val": "mutate"}`)

	changes = revocationTester.getChanges(6, 1)
	assert.Len(t, changes.Results, 1)
	assert.Equal(t, doc2ID, changes.Results[0].ID)
	assert.True(t, changes.Results[0].Revoked)
}

func TestRevocationResumeAndLowSeqCheck(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	resp := rt.SendAdminRequest("PUT", "/db/_role/foo2", `{}`)
	RequireStatus(t, resp, http.StatusCreated)

	revocationTester.addRole("user", "foo")
	revocationTester.addRoleChannel("foo", "ch1")

	revocationTester.addRole("user", "foo2")
	revocationTester.addRoleChannel("foo2", "ch2")

	revocationTester.fillToSeq(9)
	const doc1ID = "doc1"
	const doc2ID = "doc2"
	doc1Version := rt.PutDoc(doc1ID, `{"channels": ["ch1"]}`)
	doc2Version := rt.PutDoc(doc2ID, `{"channels": ["ch2"]}`)

	changes := revocationTester.getChanges(0, 3)

	revocationTester.fillToSeq(19)
	revocationTester.removeRoleChannel("foo", "ch1")

	revocationTester.fillToSeq(29)
	revocationTester.removeRoleChannel("foo2", "ch2")

	revocationTester.fillToSeq(39)
	doc1Version = rt.UpdateDoc(doc1ID, doc1Version, `{"channels": ["ch1"], "val": "mutate"}`)

	revocationTester.fillToSeq(49)
	doc2Version = rt.UpdateDoc(doc2ID, doc2Version, `{"channels": ["ch2"], "val": "mutate"}`)

	changes = revocationTester.getChanges(changes.Last_Seq, 2)
	assert.Equal(t, doc1ID, changes.Results[0].ID)
	assert.Equal(t, doc1Version.RevTreeID, changes.Results[0].Changes[0]["rev"])
	assert.True(t, changes.Results[0].Revoked)
	assert.Equal(t, doc2ID, changes.Results[1].ID)
	assert.Equal(t, doc2Version.RevTreeID, changes.Results[1].Changes[0]["rev"])
	assert.True(t, changes.Results[1].Revoked)

	changes = revocationTester.getChanges("20:40", 1)
	assert.Equal(t, doc2ID, changes.Results[0].ID)
	assert.True(t, changes.Results[0].Revoked)

	// Check no results with 60
	changes = revocationTester.getChanges("60", 0)

	// Ensure 11 low sequence means we get revocations from that far back
	changes = revocationTester.getChanges("20:0:60", 1)
	assert.Equal(t, doc2ID, changes.Results[0].ID)
	assert.True(t, changes.Results[0].Revoked)

}

func TestRevocationResumeSameRoleAndLowSeqCheck(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	revocationTester.addRole("user", "foo")
	revocationTester.addRoleChannel("foo", "ch1")
	revocationTester.addRoleChannel("foo", "ch2")

	revocationTester.fillToSeq(9)
	const doc1ID = "doc1"
	const doc2ID = "doc2"
	doc1Version := rt.PutDoc(doc1ID, `{"channels": ["ch1"]}`)
	doc2Version := rt.PutDoc(doc2ID, `{"channels": ["ch2"]}`)

	changes := revocationTester.getChanges(0, 3)

	revocationTester.fillToSeq(19)
	revocationTester.removeRoleChannel("foo", "ch1")

	revocationTester.fillToSeq(29)
	revocationTester.removeRoleChannel("foo", "ch2")

	revocationTester.fillToSeq(39)
	_ = rt.UpdateDoc(doc1ID, doc1Version, `{"channels": ["ch1"], "val": "mutate"}`)

	revocationTester.fillToSeq(49)
	_ = rt.UpdateDoc(doc2ID, doc2Version, `{"channels": ["ch2"], "val": "mutate"}`)

	changes = revocationTester.getChanges(changes.Last_Seq, 2)
	assert.Equal(t, doc1ID, changes.Results[0].ID)
	assert.True(t, changes.Results[0].Revoked)
	assert.Equal(t, doc2ID, changes.Results[1].ID)
	assert.True(t, changes.Results[1].Revoked)

	changes = revocationTester.getChanges("20:40", 1)
	assert.Equal(t, doc2ID, changes.Results[0].ID)
	assert.True(t, changes.Results[0].Revoked)

	// Check no results with 60
	changes = revocationTester.getChanges("60", 0)

	// Ensure 11 low sequence means we get revocations from that far back
	changes = revocationTester.getChanges("11:0:60", 2)
	assert.Equal(t, doc1ID, changes.Results[0].ID)
	assert.True(t, changes.Results[0].Revoked)
	assert.Equal(t, doc2ID, changes.Results[1].ID)
	assert.True(t, changes.Results[1].Revoked)
}

func TestRevocationsWithQueryLimit(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, &RestTesterConfig{
		DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{
			QueryPaginationLimit: new(2),
			CacheConfig: &CacheConfig{
				RevCacheConfig: &RevCacheConfig{
					MaxItemCount: new(uint32(0)),
				},
				ChannelCacheConfig: &ChannelCacheConfig{
					MaxNumber: new(0),
				},
			},
		}},
	})
	defer rt.Close()

	revocationTester.addRole("user", "foo")
	revocationTester.addRoleChannel("foo", "ch1")

	revocationTester.fillToSeq(9)
	_ = rt.PutDoc("doc1", `{"channels": ["ch1"]}`)
	_ = rt.PutDoc("doc2", `{"channels": ["ch1"]}`)
	_ = rt.PutDoc("doc3", `{"channels": ["ch1"]}`)

	changes := revocationTester.getChanges("0", 4)

	revocationTester.removeRole("user", "foo")

	// Run changes once (which has its own wait)
	sinceVal := changes.Last_Seq
	changes = revocationTester.getChanges(sinceVal, 3)

	var queryKey string
	if base.TestsDisableGSI() {
		queryKey = fmt.Sprintf(base.StatViewFormat, db.DesignDocSyncGateway(), db.ViewChannels)
	} else {
		queryKey = db.QueryTypeChannels
	}

	// Once we know the changes will return to right count run again to validate queries ran
	channelQueryCountBefore := rt.GetDatabase().DbStats.Query(queryKey).QueryCount.Value()
	changes = revocationTester.getChanges(sinceVal, 3)
	channelQueryCountAfter := rt.GetDatabase().DbStats.Query(queryKey).QueryCount.Value()

	assert.Equal(t, int64(3), channelQueryCountAfter-channelQueryCountBefore)
}

func TestRevocationsWithQueryLimit2Channels(t *testing.T) {
	defer db.SuspendSequenceBatching()()
	revocationTester, rt := InitScenario(t, &RestTesterConfig{
		DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{
			AutoImport:           false,
			QueryPaginationLimit: new(2),
		}},
	})
	defer rt.Close()

	revocationTester.addRole("user", "foo")
	revocationTester.addRoleChannel("foo", "ch1")
	revocationTester.addUserChannel("user", "ch2")

	revocationTester.fillToSeq(9)
	_ = rt.PutDoc("doc1", `{"channels": ["ch1", "ch2"]}`)
	_ = rt.PutDoc("doc2", `{"channels": ["ch1", "ch2"]}`)
	_ = rt.PutDoc("doc3", `{"channels": ["ch1", "ch2"]}`)

	changes := revocationTester.getChanges("0", 4)

	revocationTester.removeRole("user", "foo")

	_ = changes.Last_Seq
	// This changes feed would loop if CBG-3273 was still an issue
	changes = revocationTester.getChanges(0, 4)

	// Get one of the 3 docs which the user should still have access to
	resp := rt.SendUserRequestWithHeaders("GET", "/{{.keyspace}}/doc1", "", nil, "user", RestTesterDefaultUserPassword)
	RequireStatus(t, resp, 200)

	// Revoke access to ch2
	revocationTester.removeUserChannel("user", "ch2")
	changes = revocationTester.getChanges(0, 7)
	// Get a doc to ensure no access
	resp = rt.SendUserRequestWithHeaders("GET", "/{{.keyspace}}/doc1", "", nil, "user", RestTesterDefaultUserPassword)
	RequireStatus(t, resp, 403)
}

func TestRevocationsWithQueryLimitChangesLimit(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	revocationTester, rt := InitScenario(t, &RestTesterConfig{
		DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{
			QueryPaginationLimit: new(2),
			CacheConfig: &CacheConfig{
				RevCacheConfig: &RevCacheConfig{
					MaxItemCount: new(uint32(0)),
				},
				ChannelCacheConfig: &ChannelCacheConfig{
					MaxNumber: new(0),
				},
			},
		}},
	})
	defer rt.Close()

	revocationTester.addRole("user", "foo")
	revocationTester.addRoleChannel("foo", "ch1")

	revocationTester.fillToSeq(9)
	_ = rt.PutDoc("doc1", `{"channels": ["ch1"]}`)
	_ = rt.PutDoc("doc2", `{"channels": ["ch1"]}`)
	_ = rt.PutDoc("doc3", `{"channels": ["ch1"]}`)

	changes := revocationTester.getChanges("0", 4)

	revocationTester.removeRole("user", "foo")

	rt.WaitForPendingChanges()
	waitForUserChangesWithLimit := func(sinceVal any, limit int) ChangesResults {
		return rt.WaitForChangesWithOptions(limit, WaitForChangesOptions{
			Method:   http.MethodGet,
			URL:      fmt.Sprintf("/{{.keyspace}}/_changes?since=%v&revocations=true&limit=%d", sinceVal, limit),
			Username: "user",
		})
	}

	sinceVal := changes.Last_Seq
	changes = waitForUserChangesWithLimit(sinceVal, 2)
	assert.Len(t, changes.Results, 2)

	changes = waitForUserChangesWithLimit(sinceVal, 3)
	assert.Len(t, changes.Results, 3)
}

func TestRevocationUserHasDocAccessDocNotFound(t *testing.T) {
	ctx := base.TestCtx(t)
	revocationTester, rt := InitScenario(t, &RestTesterConfig{
		DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{
			QueryPaginationLimit: new(2),
			CacheConfig: &CacheConfig{
				RevCacheConfig: &RevCacheConfig{
					MaxItemCount: new(uint32(0)),
				},
				ChannelCacheConfig: &ChannelCacheConfig{
					MaxNumber: new(0),
				},
			},
		}},
		LeakyBucketConfig: &base.LeakyBucketConfig{},
	})
	defer rt.Close()

	revocationTester.addRole("user", "foo")
	revocationTester.addRoleChannel("foo", "A")

	resp := rt.SendAdminRequest("PUT", "/{{.keyspace}}/doc", `{"channels": ["A"]}`)
	RequireStatus(t, resp, http.StatusCreated)

	changes := revocationTester.getChanges(0, 2)
	assert.Len(t, changes.Results, 2)

	revocationTester.removeRoleChannel("foo", "A")
	rt.WaitForPendingChanges()

	leakyDataStore, ok := base.AsLeakyDataStore(rt.GetSingleDataStore())
	require.True(t, ok)
	shouldDeleteDoc := true
	leakyDataStore.SetGetRawCallback(func(s string) error {
		if shouldDeleteDoc {
			shouldDeleteDoc = false
			require.NoError(t, leakyDataStore.Delete(ctx, "doc"))
		}
		return nil
	})

	changes = revocationTester.getChanges(changes.Last_Seq, 1)
	require.Len(t, changes.Results, 1)
	assert.True(t, changes.Results[0].Revoked)
	assert.Equal(t, changes.Results[0].ID, "doc")
}

// Test does not directly run wasDocInChannelAtSeq but aims to test this through performing revocation operations
// that will hit the various cases that wasDocInChannelAtSeq will handle
func TestWasDocInChannelAtSeq(t *testing.T) {
	defer db.SuspendSequenceBatching()()
	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	revocationTester.addRole("user", "foo")
	revocationTester.addRoleChannel("foo", "a")
	revocationTester.addRoleChannel("foo", "c")

	const docID = "doc"
	version := rt.PutDoc(docID, `{"channels": ["a"]}`)

	changes := revocationTester.getChanges(0, 2)
	assert.Len(t, changes.Results, 2)

	revocationTester.removeRoleChannel("foo", "a")
	revocationTester.removeRoleChannel("foo", "c")

	_ = rt.UpdateDoc(docID, version, `{"channels": []}`)
	_ = rt.PutDoc("doc2", `{"channels": ["b", "a"]}`)

	changes = revocationTester.getChanges(changes.Last_Seq, 1)
	assert.Len(t, changes.Results, 1)

	revocationTester.addRoleChannel("foo", "c")
	const doc3ID = "doc3"
	doc3Version := rt.PutDoc(doc3ID, `{"channels": ["c"]}`)
	changes = revocationTester.getChanges(changes.Last_Seq, 1)
	assert.Len(t, changes.Results, 1)

	revocationTester.removeRoleChannel("foo", "c")
	_ = rt.UpdateDoc(doc3ID, doc3Version, `{"channels": ["c"]}`)
	changes = revocationTester.getChanges(changes.Last_Seq, 1)
	assert.Len(t, changes.Results, 1)
}

// Test does not directly run channelGrantedPeriods but aims to test this through performing revocation operations
// that will hit the various cases that channelGrantedPeriods will handle
func TestChannelGrantedPeriods(t *testing.T) {
	defer db.SuspendSequenceBatching()()
	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	revocationTester.addUserChannel("user", "a")
	const docID = "doc"
	version := rt.PutDoc(docID, `{"channels": ["a"]}`)
	changes := revocationTester.getChanges(0, 2)
	assert.Len(t, changes.Results, 2)

	revocationTester.removeUserChannel("user", "a")
	version = rt.UpdateDoc(docID, version, `{"mutate": "mutate", "channels": ["a"]}`)
	changes = revocationTester.getChanges(changes.Last_Seq, 1)
	assert.Len(t, changes.Results, 1)

	revocationTester.addUserChannel("user", "a")
	changes = revocationTester.getChanges(changes.Last_Seq, 1)
	assert.Len(t, changes.Results, 1)

	revocationTester.removeUserChannel("user", "a")
	version = rt.UpdateDoc(docID, version, `{"mutate": "mutate2", "channels": ["a"]}`)
	changes = revocationTester.getChanges(changes.Last_Seq, 1)
	assert.Len(t, changes.Results, 1)

	revocationTester.addUserChannel("user", "a")
	version = rt.UpdateDoc(docID, version, `{"mutate": "mutate3", "channels": ["a"]}`)
	changes = revocationTester.getChanges(changes.Last_Seq, 1)
	assert.Len(t, changes.Results, 1)

	revocationTester.addRole("user", "foo")
	revocationTester.addRoleChannel("foo", "b")
	version = rt.UpdateDoc(docID, version, `{"channels": ["b"]}`)
	changes = revocationTester.getChanges(changes.Last_Seq, 1)

	revocationTester.removeRoleChannel("foo", "b")
	revocationTester.removeRole("user", "foo")
	_ = rt.UpdateDoc(docID, version, `{"mutate": "mutate", "channels": ["b"]}`)
	changes = revocationTester.getChanges(changes.Last_Seq, 1)
}

func TestChannelHistoryPruning(t *testing.T) {
	defer db.SuspendSequenceBatching()()
	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()
	c := rt.GetSingleDataStore().CollectionName()
	s := rt.GetSingleDataStore().ScopeName()

	revocationTester.addRole("user", "foo")
	revocationTester.addRoleChannel("foo", "a")

	resp := rt.SendAdminRequest("PUT", "/{{.keyspace}}/doc1", `{"channels": ["a"]}`)
	RequireStatus(t, resp, http.StatusCreated)

	// Enter a load of history by looping over adding and removing a channel. Needs a get changes in there to trigger
	// the actual rebuild
	var changes ChangesResults
	for range 20 {
		changes = revocationTester.getChanges(0, 2)
		assert.Len(t, changes.Results, 2)
		revocationTester.removeRoleChannel("foo", "a")
		changes = revocationTester.getChanges(0, 2)
		assert.Len(t, changes.Results, 2)
		revocationTester.addRoleChannel("foo", "a")
	}

	// Validate history is pruned properly with first entry merged to span a wider period
	authenticator := rt.GetDatabase().Authenticator(base.TestCtx(t))
	role, err := authenticator.GetRole("foo")
	assert.NoError(t, err)
	require.Contains(t, maps.Keys(role.CollectionChannelHistory(s, c)), "a")
	require.Len(t, role.CollectionChannelHistory(s, c)["a"].Entries, 10)
	assert.Equal(t, role.CollectionChannelHistory(s, c)["a"].Entries[0], auth.GrantHistorySequencePair{StartSeq: 4, EndSeq: 26})

	// Add an additional channel to ensure only the latter one is pruned
	revocationTester.addRoleChannel("foo", "b")
	resp = rt.SendAdminRequest("PUT", "/{{.keyspace}}/doc2", `{"channels": ["b"]}`)
	RequireStatus(t, resp, http.StatusCreated)
	changes = revocationTester.getChanges(changes.Last_Seq, 2)
	assert.Len(t, changes.Results, 2)
	revocationTester.removeRoleChannel("foo", "b")
	changes = revocationTester.getChanges(changes.Last_Seq, 1)
	assert.Len(t, changes.Results, 1)

	// Override role history with a unix time older than 30 days. Means next time rebuildRoles is ran we will end up
	// pruning those entries.
	role, err = authenticator.GetRole("foo")
	assert.NoError(t, err)
	channelHistory := role.CollectionChannelHistory(s, c)
	aHistory := channelHistory["a"]
	aHistory.UpdatedAt = time.Now().Add(-31 * time.Hour * 24).Unix()
	channelHistory["a"] = aHistory

	role.SetChannelHistory(channelHistory)
	err = authenticator.Save(role)
	assert.NoError(t, err)

	// Add another so we have something to wait on
	revocationTester.addRoleChannel("foo", "random")
	resp = rt.SendAdminRequest("PUT", "/{{.keyspace}}/doc3", `{"channels": ["random"]}`)
	RequireStatus(t, resp, http.StatusCreated)

	changes = revocationTester.getChanges(changes.Last_Seq, 1)
	assert.Len(t, changes.Results, 1)

	role, err = authenticator.GetRole("foo")
	assert.NoError(t, err)

	assert.NotContains(t, maps.Keys(role.CollectionChannelHistory(s, c)), "a")
	assert.Contains(t, maps.Keys(role.CollectionChannelHistory(s, c)), "b")
}

func TestChannelRevocationWithContiguousSequences(t *testing.T) {
	defer db.SuspendSequenceBatching()()
	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	revocationTester.addUserChannel("user", "a")
	const docID = "doc"
	version := rt.PutDoc(docID, `{"channels": "a"}`)
	changes := revocationTester.getChanges(0, 2)
	assert.Len(t, changes.Results, 2)

	revocationTester.removeUserChannel("user", "a")
	version = rt.UpdateDoc(docID, version, `{"mutate": "mutate", "channels": "a"}`)
	changes = revocationTester.getChanges(changes.Last_Seq, 1)
	assert.Len(t, changes.Results, 1)
	assert.Equal(t, "doc", changes.Results[0].ID)
	assert.True(t, changes.Results[0].Revoked)

	revocationTester.addUserChannel("user", "a")
	changes = revocationTester.getChanges(changes.Last_Seq, 1)
	assert.Len(t, changes.Results, 1)
	assert.Equal(t, "doc", changes.Results[0].ID)
	assert.False(t, changes.Results[0].Revoked)

	revocationTester.removeUserChannel("user", "a")
	_ = rt.UpdateDoc(docID, version, `{"mutate": "mutate2", "channels": "a"}`)
	changes = revocationTester.getChanges(changes.Last_Seq, 1)
	assert.Len(t, changes.Results, 1)
	assert.Equal(t, "doc", changes.Results[0].ID)
	assert.True(t, changes.Results[0].Revoked)
}

func TestRevocationWithUserXattrs(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	if !base.IsEnterpriseEdition() {
		t.Skipf("test is EE only - user xattrs")
	}

	xattrKey := "channelInfo"

	revocationTester, rt := InitScenario(t, &RestTesterConfig{
		DatabaseConfig: &DatabaseConfig{DbConfig: DbConfig{
			AutoImport:   true,
			UserXattrKey: &xattrKey,
		}},
		SyncFn: `
			function (doc, oldDoc, meta){
				if (doc._id === 'accessDoc' && meta.xattrs.channelInfo !== undefined){
					for (var key in meta.xattrs.channelInfo.userChannels){
						access(key, meta.xattrs.channelInfo.userChannels[key]);
					}
				}
				if (doc._id.indexOf("doc") >= 0){
					channel(doc.channels);
				}
			}`,
	})

	defer rt.Close()
	data := rt.GetSingleDataStore()

	resp := rt.SendAdminRequest("PUT", "/{{.keyspace}}/accessDoc", `{}`)
	RequireStatus(t, resp, http.StatusCreated)

	ctx := rt.Context()

	cas, err := data.Get(ctx, "accessDoc", nil)
	require.NoError(t, err)

	_, err = data.UpdateXattrs(ctx, "accessDoc", 0, cas, map[string][]byte{xattrKey: []byte(`{"userChannels" : {"user": "a"}}`)}, nil)
	require.NoError(t, err)

	_ = rt.PutDoc("doc", `{"channels": "a"}`)

	changes := revocationTester.getChanges(0, 2)
	assert.Len(t, changes.Results, 2)

	cas, err = data.Get(ctx, "accessDoc", nil)
	require.NoError(t, err)

	require.NoError(t, data.RemoveXattrs(ctx, "accessDoc", []string{xattrKey}, cas))

	changes = revocationTester.getChanges(changes.Last_Seq, 1)
	assert.Len(t, changes.Results, 1)
}

func TestReplicatorRevocations(t *testing.T) {
	base.LongRunningTest(t)

	base.RequireNumTestBuckets(t, 2)

	sgrRunner := NewSGRTestRunner(t)
	sgrRunner.Run(func(t *testing.T) {
		// Passive
		revocationTester, rt2 := InitScenario(t, nil)
		defer rt2.Close()

		// Active
		rt1 := NewRestTester(t,
			&RestTesterConfig{
				CustomTestBucket: base.GetTestBucket(t),
				SyncFn:           channels.DocChannelsSyncFunction,
			})
		defer rt1.Close()
		ctx1 := rt1.Context()

		revocationTester.addRole("user", "foo")
		revocationTester.addRoleChannel("foo", "chanA")

		resp := rt2.SendAdminRequest("PUT", "/{{.keyspace}}/doc1", `{"channels": "chanA"}`)
		RequireStatus(t, resp, http.StatusCreated)
		rt2.WaitForPendingChanges()

		srv := httptest.NewServer(rt2.TestPublicHandler())
		defer srv.Close()

		passiveDBURL, err := url.Parse(srv.URL + "/db")
		require.NoError(t, err)

		passiveDBURL.User = url.UserPassword("user", RestTesterDefaultUserPassword)
		id := sgtest.SafeDocumentName(t, t.Name())

		ar, err := db.NewActiveReplicator(ctx1, &db.ActiveReplicatorConfig{
			ID:          id,
			Direction:   db.ActiveReplicatorTypePull,
			RemoteDBURL: passiveDBURL,
			ActiveDB: &db.Database{
				DatabaseContext: rt1.GetDatabase(),
			},
			Continuous:             false,
			PurgeOnRemoval:         true,
			ReplicationStatsMap:    DbReplicatorStats(t, rt1.GetDatabase(), id),
			CollectionsEnabled:     base.TestsUseNamedCollections(),
			SupportedBLIPProtocols: sgrRunner.SupportedSubprotocols,
		})
		require.NoError(t, err)

		require.NoError(t, ar.Start(ctx1))
		rt1.WaitForReplicationStatus(ar.ID, db.ReplicationStateStopped)

		resp = rt1.SendAdminRequest("GET", "/{{.keyspace}}/doc1", "")
		RequireStatus(t, resp, http.StatusOK)

		revocationTester.removeRole("user", "foo")

		require.NoError(t, ar.Start(ctx1))
		rt1.WaitForReplicationStatus(ar.ID, db.ReplicationStateStopped)

		resp = rt1.SendAdminRequest("GET", "/{{.keyspace}}/doc1", "")
		RequireStatus(t, resp, http.StatusNotFound)
	})
}

func TestReplicatorRevocationsNoRev(t *testing.T) {
	base.LongRunningTest(t)

	base.RequireNumTestBuckets(t, 2)

	sgrRunner := NewSGRTestRunner(t)
	sgrRunner.Run(func(t *testing.T) {
		// Passive
		revocationTester, rt2 := InitScenario(t, nil)
		defer rt2.Close()

		// Active
		rt1 := NewRestTester(t,
			&RestTesterConfig{
				CustomTestBucket: base.GetTestBucket(t),
				SyncFn:           channels.DocChannelsSyncFunction,
			})
		defer rt1.Close()
		ctx1 := rt1.Context()

		revocationTester.addRole("user", "foo")
		revocationTester.addRoleChannel("foo", "chanA")

		const doc1ID = "doc1"
		doc1Version := rt2.PutDoc(doc1ID, `{"channels": "chanA"}`)
		rt2.WaitForPendingChanges()

		srv := httptest.NewServer(rt2.TestPublicHandler())
		defer srv.Close()

		passiveDBURL, err := url.Parse(srv.URL + "/db")
		require.NoError(t, err)

		passiveDBURL.User = url.UserPassword("user", RestTesterDefaultUserPassword)
		id := sgtest.SafeDocumentName(t, t.Name())

		ar, err := db.NewActiveReplicator(ctx1, &db.ActiveReplicatorConfig{
			ID:          id,
			Direction:   db.ActiveReplicatorTypePull,
			RemoteDBURL: passiveDBURL,
			ActiveDB: &db.Database{
				DatabaseContext: rt1.GetDatabase(),
			},
			Continuous:             false,
			PurgeOnRemoval:         true,
			ReplicationStatsMap:    DbReplicatorStats(t, rt1.GetDatabase(), id),
			CollectionsEnabled:     base.TestsUseNamedCollections(),
			SupportedBLIPProtocols: sgrRunner.SupportedSubprotocols,
		})
		require.NoError(t, err)

		require.NoError(t, ar.Start(ctx1))
		rt1.WaitForReplicationStatus(ar.ID, db.ReplicationStateStopped)

		resp := rt1.SendAdminRequest("GET", "/{{.keyspace}}/doc1", "")
		RequireStatus(t, resp, http.StatusOK)

		revocationTester.removeRole("user", "foo")

		_ = rt2.UpdateDoc(doc1ID, doc1Version, `{"channels": "chanA", "mutate": "val"}`)
		rt2.WaitForPendingChanges()

		require.NoError(t, ar.Start(ctx1))
		rt1.WaitForReplicationStatus(ar.ID, db.ReplicationStateStopped)

		resp = rt1.SendAdminRequest("GET", "/{{.keyspace}}/doc1", "")
		RequireStatus(t, resp, http.StatusNotFound)
	})
}

func TestReplicatorRevocationsNoRevButAlternateAccess(t *testing.T) {
	base.LongRunningTest(t)

	base.RequireNumTestBuckets(t, 2)

	sgrRunner := NewSGRTestRunner(t)
	sgrRunner.Run(func(t *testing.T) {
		// Passive
		revocationTester, rt2 := InitScenario(t, nil)
		defer rt2.Close()

		// Active
		rt1 := NewRestTester(t,
			&RestTesterConfig{
				CustomTestBucket: base.GetTestBucket(t),
				SyncFn:           channels.DocChannelsSyncFunction,
			})
		defer rt1.Close()
		ctx1 := rt1.Context()

		revocationTester.addRole("user", "foo")
		revocationTester.addRoleChannel("foo", "chanA")

		resp := rt2.SendAdminRequest("PUT", "/db/_role/foo2", `{}`)
		RequireStatus(t, resp, http.StatusCreated)

		revocationTester.addRole("user", "foo2")
		revocationTester.addRoleChannel("foo2", "chanB")

		const doc1ID = "doc1"
		doc1Version := rt2.PutDoc(doc1ID, `{"channels": ["chanA", "chanB"]}`)
		rt2.WaitForPendingChanges()

		srv := httptest.NewServer(rt2.TestPublicHandler())
		defer srv.Close()

		passiveDBURL, err := url.Parse(srv.URL + "/db")
		require.NoError(t, err)

		passiveDBURL.User = url.UserPassword("user", RestTesterDefaultUserPassword)
		id := sgtest.SafeDocumentName(t, t.Name())

		ar, err := db.NewActiveReplicator(ctx1, &db.ActiveReplicatorConfig{
			ID:          id,
			Direction:   db.ActiveReplicatorTypePull,
			RemoteDBURL: passiveDBURL,
			ActiveDB: &db.Database{
				DatabaseContext: rt1.GetDatabase(),
			},
			Continuous:             false,
			PurgeOnRemoval:         true,
			ReplicationStatsMap:    DbReplicatorStats(t, rt1.GetDatabase(), id),
			CollectionsEnabled:     base.TestsUseNamedCollections(),
			SupportedBLIPProtocols: sgrRunner.SupportedSubprotocols,
		})
		require.NoError(t, err)

		require.NoError(t, ar.Start(ctx1))
		rt1.WaitForReplicationStatus(ar.ID, db.ReplicationStateStopped)

		resp = rt1.SendAdminRequest("GET", "/{{.keyspace}}/doc1", "")
		RequireStatus(t, resp, http.StatusOK)

		revocationTester.removeRole("user", "foo")

		_ = rt2.UpdateDoc(doc1ID, doc1Version, `{"channels": ["chanA", "chanB"], "mutate": "val"}`)
		rt2.WaitForPendingChanges()

		require.NoError(t, ar.Start(ctx1))
		rt1.WaitForReplicationStatus(ar.ID, db.ReplicationStateStopped)

		resp = rt1.SendAdminRequest("GET", "/{{.keyspace}}/doc1", "")
		RequireStatus(t, resp, http.StatusOK)
	})
}

func TestReplicatorRevocationsMultipleAlternateAccess(t *testing.T) {
	base.LongRunningTest(t)

	base.RequireNumTestBuckets(t, 2)

	sgrRunner := NewSGRTestRunner(t)
	sgrRunner.Run(func(t *testing.T) {
		// Passive
		revocationTester, rt2 := InitScenario(t, nil)
		defer rt2.Close()
		rt2ds := rt2.GetSingleDataStore()

		// Active
		rt1 := NewRestTester(t,
			&RestTesterConfig{
				DatabaseConfig: &DatabaseConfig{
					DbConfig: DbConfig{
						Name: "active",
					},
				},
				CustomTestBucket: base.GetTestBucket(t),
				SyncFn:           channels.DocChannelsSyncFunction,
				GuestEnabled:     true,
			})
		defer rt1.Close()
		ctx1 := rt1.Context()

		// Setup replicator
		srv := httptest.NewServer(rt2.TestPublicHandler())
		defer srv.Close()

		passiveDBURL, err := url.Parse(srv.URL + "/" + rt2.GetDatabase().Name)
		require.NoError(t, err)

		passiveDBURL.User = url.UserPassword(revocationTestUser, RestTesterDefaultUserPassword)
		id := sgtest.SafeDocumentName(t, t.Name())

		revocationTester.addRole(revocationTestUser, revocationTestRole)
		rt2.WaitForPendingChanges()

		ar, err := db.NewActiveReplicator(ctx1, &db.ActiveReplicatorConfig{
			ID:          id,
			Direction:   db.ActiveReplicatorTypePull,
			RemoteDBURL: passiveDBURL,
			ActiveDB: &db.Database{
				DatabaseContext: rt1.GetDatabase(),
			},
			Continuous:             true,
			PurgeOnRemoval:         true,
			ReplicationStatsMap:    DbReplicatorStats(t, rt1.GetDatabase(), id),
			CollectionsEnabled:     base.TestsUseNamedCollections(),
			SupportedBLIPProtocols: sgrRunner.SupportedSubprotocols,
		})
		require.NoError(t, err)
		require.NoError(t, ar.Start(ctx1))

		defer func() {
			require.NoError(t, ar.Stop())
		}()

		// perform role grant to allow for all channels
		resp := rt2.SendAdminRequest("PUT", "/db/_role/"+revocationTestRole, GetRolePayload(t, "", rt2ds, []string{"A", "B", "C"}))

		_ = rt2.PutDoc("docA", `{"channels": ["A"]}`)
		RequireStatus(t, resp, http.StatusOK)
		_ = rt2.PutDoc("docAB", `{"channels": ["A", "B"]}`)
		RequireStatus(t, resp, http.StatusOK)
		_ = rt2.PutDoc("docB", `{"channels": ["B"]}`)
		RequireStatus(t, resp, http.StatusOK)
		_ = rt2.PutDoc("docABC", `{"channels": ["A", "B", "C"]}`)
		RequireStatus(t, resp, http.StatusOK)
		_ = rt2.PutDoc("docC", `{"channels": ["C"]}`)
		RequireStatus(t, resp, http.StatusOK)

		// Wait for docs to turn up on local / rt1
		rt1.WaitForChanges(5, "/{{.keyspace}}/_changes?since=0", "", true)

		// Revoke C and ensure docC gets purged from local
		resp = rt2.SendAdminRequest("PUT", "/db/_role/"+revocationTestRole, GetRolePayload(t, "", rt2ds, []string{"A", "B"}))
		RequireStatus(t, resp, http.StatusOK)
		rt2.WaitForPendingChanges()

		rt1.WaitForNotFound("docC")

		// Revoke B and ensure docB gets purged from local
		resp = rt2.SendAdminRequest("PUT", "/db/_role/"+revocationTestRole, GetRolePayload(t, "", rt2ds, []string{"A"}))
		RequireStatus(t, resp, http.StatusOK)

		rt1.WaitForNotFound("docB")

		// Revoke A and ensure docA, docAB, docABC gets purged from local
		resp = rt2.SendAdminRequest("PUT", "/db/_role/"+revocationTestRole, GetRolePayload(t, "", rt2ds, []string{}))
		RequireStatus(t, resp, http.StatusOK)

		rt1.WaitForNotFound("docA")
		rt1.WaitForNotFound("docAB")
		rt1.WaitForNotFound("docABC")
	})
}

func TestReplicatorRevocationsWithTombstoneResurrection(t *testing.T) {
	base.LongRunningTest(t)

	defer db.SuspendSequenceBatching()()

	base.RequireNumTestBuckets(t, 2)

	sgrRunner := NewSGRTestRunner(t)
	sgrRunner.Run(func(t *testing.T) {
		// Passive
		_, rt2 := InitScenario(t, nil)
		defer rt2.Close()
		rt2ds := rt2.GetSingleDataStore()

		// Active
		rt1 := NewRestTester(t,
			&RestTesterConfig{
				CustomTestBucket: base.GetTestBucket(t),
				SyncFn:           channels.DocChannelsSyncFunction,
			})
		defer rt1.Close()
		ctx1 := rt1.Context()

		resp := rt2.SendAdminRequest("PUT", "/db/_user/user", GetUserPayload(t, "user", "letmein", "", rt2ds, []string{"A", "B"}, nil))
		RequireStatus(t, resp, http.StatusOK)

		// Setup replicator
		srv := httptest.NewServer(rt2.TestPublicHandler())
		defer srv.Close()

		passiveDBURL, err := url.Parse(srv.URL + "/db")
		require.NoError(t, err)

		passiveDBURL.User = url.UserPassword("user", "letmein")
		id := sgtest.SafeDocumentName(t, t.Name())

		ar, err := db.NewActiveReplicator(ctx1, &db.ActiveReplicatorConfig{
			ID:          id,
			Direction:   db.ActiveReplicatorTypePull,
			RemoteDBURL: passiveDBURL,
			ActiveDB: &db.Database{
				DatabaseContext: rt1.GetDatabase(),
			},
			Continuous:             true,
			PurgeOnRemoval:         true,
			ReplicationStatsMap:    DbReplicatorStats(t, rt1.GetDatabase(), id),
			CollectionsEnabled:     base.TestsUseNamedCollections(),
			SupportedBLIPProtocols: sgrRunner.SupportedSubprotocols,
		})
		require.NoError(t, err)

		const docAID = "docA"
		const docA1ID = "docA1"
		docAVersion := rt2.PutDoc(docAID, `{"channels": ["A"]}`)
		docA1Version := rt2.PutDoc(docA1ID, `{"channels": ["A"]}`)
		_ = rt2.PutDoc("docA2", `{"channels": ["A"]}`)

		_ = rt2.PutDoc("docB", `{"channels": ["B"]}`)

		require.NoError(t, ar.Start(ctx1))

		rt1.WaitForChanges(4, "/{{.keyspace}}/_changes?since=0", "", true)

		require.NoError(t, ar.Stop())
		rt1.WaitForReplicationStatus(ar.ID, db.ReplicationStateStopped)

		rt2.DeleteDoc(docAID, docAVersion)
		rt2.DeleteDoc(docA1ID, docA1Version)

		resp = rt2.SendAdminRequest("PUT", "/db/_user/user", GetUserPayload(t, "user", "letmein", "", rt2ds, []string{"B"}, nil))
		RequireStatus(t, resp, http.StatusOK)

		require.NoError(t, ar.Start(ctx1))

		defer func() {
			assert.NoError(t, ar.Stop())
		}()

		rt1.WaitForNotFound("docA")

		rt1.WaitForNotFound("docA1")

		rt1.WaitForNotFound("docA2")
	})
}

func TestReplicatorRevocationsWithChannelFilter(t *testing.T) {
	base.LongRunningTest(t)

	base.RequireNumTestBuckets(t, 2)

	sgrRunner := NewSGRTestRunner(t)
	sgrRunner.Run(func(t *testing.T) {
		// Passive
		_, rt2 := InitScenario(t, nil)
		defer rt2.Close()
		rt2ds := rt2.GetSingleDataStore()

		// Active
		rt1 := NewRestTester(t, &RestTesterConfig{
			SyncFn: channels.DocChannelsSyncFunction,
		})
		defer rt1.Close()
		ctx1 := rt1.Context()

		// Setup replicator
		srv := httptest.NewServer(rt2.TestPublicHandler())
		defer srv.Close()

		passiveDBURL, err := url.Parse(srv.URL + "/db")
		require.NoError(t, err)
		const (
			username = "user"
			password = RestTesterDefaultUserPassword
		)

		id := sgtest.SafeDocumentName(t, t.Name())
		passiveDBURL.User = url.UserPassword(username, password)

		_ = rt2.PutDoc("docA", `{"channels": ["ABC"]}`)
		rt2.WaitForPendingChanges()

		ar, err := db.NewActiveReplicator(ctx1, &db.ActiveReplicatorConfig{
			ID:          id,
			Direction:   db.ActiveReplicatorTypePull,
			RemoteDBURL: passiveDBURL,
			ActiveDB: &db.Database{
				DatabaseContext: rt1.GetDatabase(),
			},
			Continuous:             false,
			PurgeOnRemoval:         true,
			FilterChannels:         []string{"ABC"},
			ReplicationStatsMap:    DbReplicatorStats(t, rt1.GetDatabase(), id),
			CollectionsEnabled:     base.TestsUseNamedCollections(),
			SupportedBLIPProtocols: sgrRunner.SupportedSubprotocols,
		})
		require.NoError(t, err)

		resp := rt2.SendAdminRequest("PUT", "/{{.db}}/_user/user", GetUserPayload(t, username, password, "", rt2ds, []string{"ABC"}, nil))
		RequireStatus(t, resp, http.StatusOK)

		rt2.WaitForPendingChanges()
		require.NoError(t, ar.Start(ctx1))

		defer func() {
			assert.NoError(t, ar.Stop())
		}()

		// Wait for docs to turn up on local / rt1
		rt1.WaitForChanges(1, "/{{.keyspace}}/_changes?since=0", "", true)

		// Revoke A and ensure ABC chanel access and ensure DocA is purged from local
		resp = rt2.SendAdminRequest("PUT", "/{{.db}}/_user/user", GetUserPayload(t, username, password, "", rt2ds, []string{}, nil))
		RequireStatus(t, resp, http.StatusOK)
		rt2.WaitForPendingChanges()

		require.NoError(t, ar.Stop())

		require.NoError(t, ar.Start(ctx1))

		rt1.WaitForNotFound("docA")
	})
}

func TestReplicatorRevocationsWithStarChannel(t *testing.T) {
	base.LongRunningTest(t)

	base.RequireNumTestBuckets(t, 2)

	sgrRunner := NewSGRTestRunner(t)
	sgrRunner.Run(func(t *testing.T) {
		// Passive
		_, rt2 := InitScenario(t, nil)
		defer rt2.Close()
		rt2ds := rt2.GetSingleDataStore()

		// Active
		rt1 := NewRestTester(t,
			&RestTesterConfig{
				CustomTestBucket: base.GetTestBucket(t),
				SyncFn:           channels.DocChannelsSyncFunction,
			})
		defer rt1.Close()
		ctx1 := rt1.Context()

		// Setup replicator
		srv := httptest.NewServer(rt2.TestPublicHandler())
		defer srv.Close()

		passiveDBURL, err := url.Parse(srv.URL + "/db")
		require.NoError(t, err)

		passiveDBURL.User = url.UserPassword("user", RestTesterDefaultUserPassword)
		id := sgtest.SafeDocumentName(t, t.Name())

		_ = rt2.PutDoc("docA", `{"channels": ["A"]}`)
		_ = rt2.PutDoc("docAB", `{"channels": ["A","B"]}`)
		_ = rt2.PutDoc("docB", `{"channels": ["B"]}`)
		_ = rt2.PutDoc("docABC", `{"channels": ["A","B", "C"]}`)
		_ = rt2.PutDoc("docC", `{"channels": ["C"]}`)
		rt2.WaitForPendingChanges()

		ar, err := db.NewActiveReplicator(ctx1, &db.ActiveReplicatorConfig{
			ID:          id,
			Direction:   db.ActiveReplicatorTypePull,
			RemoteDBURL: passiveDBURL,
			ActiveDB: &db.Database{
				DatabaseContext: rt1.GetDatabase(),
			},
			Continuous:             false,
			PurgeOnRemoval:         true,
			ReplicationStatsMap:    DbReplicatorStats(t, rt1.GetDatabase(), id),
			CollectionsEnabled:     base.TestsUseNamedCollections(),
			SupportedBLIPProtocols: sgrRunner.SupportedSubprotocols,
		})
		require.NoError(t, err)

		resp := rt2.SendAdminRequest("PUT", "/db/_user/user", GetUserPayload(t, "user", RestTesterDefaultUserPassword, "", rt2ds, []string{"*"}, nil))
		RequireStatus(t, resp, http.StatusOK)
		rt2.WaitForPendingChanges()

		require.NoError(t, ar.Start(ctx1))

		defer func() {
			assert.NoError(t, ar.Stop())
		}()

		// Wait for docs to turn up on local / rt1
		rt1.WaitForChanges(5, "/{{.keyspace}}/_changes?since=0", "", true)

		// Revoke A and ensure docA, docAB, docABC get purged from local
		resp = rt2.SendAdminRequest("PUT", "/db/_user/user", GetUserPayload(t, "user", RestTesterDefaultUserPassword, "", rt2ds, []string{}, nil))
		RequireStatus(t, resp, http.StatusOK)
		rt2.WaitForPendingChanges()

		assert.NoError(t, ar.Stop())

		require.NoError(t, ar.Start(ctx1))

		rt1.WaitForNotFound("docA")

		rt1.WaitForNotFound("docAB")

		rt1.WaitForNotFound("docABC")
	})
}

func TestReplicatorRevocationsFromZero(t *testing.T) {
	base.LongRunningTest(t)

	defer db.SuspendSequenceBatching()()

	base.RequireNumTestBuckets(t, 2)

	sgrRunner := NewSGRTestRunner(t)
	sgrRunner.Run(func(t *testing.T) {
		// Passive
		_, rt2 := InitScenario(t, nil)
		defer rt2.Close()
		rt2ds := rt2.GetSingleDataStore()

		// Active
		rt1 := NewRestTester(t,
			&RestTesterConfig{
				CustomTestBucket: base.GetTestBucket(t),
				SyncFn:           channels.DocChannelsSyncFunction,
			})
		defer rt1.Close()
		ctx1 := rt1.Context()

		resp := rt2.SendAdminRequest("PUT", "/db/_user/user", GetUserPayload(t, "user", "letmein", "", rt2ds, []string{"A", "B"}, nil))
		RequireStatus(t, resp, http.StatusOK)

		// Setup replicator
		srv := httptest.NewServer(rt2.TestPublicHandler())
		defer srv.Close()

		passiveDBURL, err := url.Parse(srv.URL + "/db")
		require.NoError(t, err)

		passiveDBURL.User = url.UserPassword("user", "letmein")
		id := sgtest.SafeDocumentName(t, t.Name())

		activeReplCfg := &db.ActiveReplicatorConfig{
			ID:          id,
			Direction:   db.ActiveReplicatorTypePull,
			RemoteDBURL: passiveDBURL,
			ActiveDB: &db.Database{
				DatabaseContext: rt1.GetDatabase(),
			},
			Continuous:             false,
			PurgeOnRemoval:         true,
			ReplicationStatsMap:    DbReplicatorStats(t, rt1.GetDatabase(), id),
			CollectionsEnabled:     base.TestsUseNamedCollections(),
			SupportedBLIPProtocols: sgrRunner.SupportedSubprotocols,
		}

		ar, err := db.NewActiveReplicator(ctx1, activeReplCfg)
		require.NoError(t, err)

		docAVersion := rt2.PutDoc("docA", `{"channels": ["A"]}`)
		docA1Version := rt2.PutDoc("docA1", `{"channels": ["A"]}`)
		docA2Version := rt2.PutDoc("docA2", `{"channels": ["A"]}`)
		rt2.WaitForPendingChanges()

		require.NoError(t, ar.Start(ctx1))

		rt1.WaitForChanges(3, "/{{.keyspace}}/_changes?since=0", "", true)

		rt1.WaitForReplicationStatus(ar.ID, db.ReplicationStateStopped)

		// Be sure docs have arrived
		sgrRunner.WaitForDocReplicated("docA", rt2, rt1, docAVersion)
		sgrRunner.WaitForDocReplicated("docA1", rt2, rt1, docA1Version)
		sgrRunner.WaitForDocReplicated("docA2", rt2, rt1, docA2Version)

		// Reset checkpoint (since 0)
		require.NoError(t, ar.Reset())

		resp = rt2.SendAdminRequest("PUT", "/db/_user/user", GetUserPayload(t, "user", "letmein", "", rt2ds, []string{"B"}, nil))
		RequireStatus(t, resp, http.StatusOK)
		rt2.WaitForPendingChanges()

		require.NoError(t, ar.Start(ctx1))

		rt1.WaitForReplicationStatus(ar.ID, db.ReplicationStateStopped)

		rt1.WaitForNotFound("docA")

		rt1.WaitForNotFound("docA1")

		rt1.WaitForNotFound("docA2")
	})
}

func TestRevocationMessage(t *testing.T) {
	base.LongRunningTest(t)
	base.SetUpTestLogging(t, base.LevelDebug, base.KeySGTest, base.KeyCRUD, base.KeyHTTP, base.KeyCache)

	btcRunner := NewBlipTesterClientRunner(t)

	btcRunner.Run(func(t *testing.T) {
		revocationTester, rt := InitScenario(t, nil)
		defer rt.Close()

		revocationTester.addRoleChannel("foo", "A")
		revocationTester.addRole("user", "foo")

		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{
			Username:     "user",
			ClientDeltas: false,
		})
		defer btc.Close()

		// Skip to seq 4 and then create doc in channel A
		revocationTester.fillToSeq(4)
		version := rt.PutDoc("doc", `{"channels": "A"}`)

		// Start pull
		rt.WaitForPendingChanges()
		btcRunner.StartOneshotPull(btc.id)

		// Wait for doc revision to come over
		_ = btcRunner.WaitForPullRevMessage(btc.id, "doc", version)

		// The blip connection caches the user, and only reloads it once the caching feed notifies on
		// the user doc - the change cache catching up is not enough to guarantee that has happened.
		userWaiter := rt.NewUserWaiter("user")

		// Remove role from user
		revocationTester.removeRole("user", "foo")
		db.WaitForUserWaiterChange(t, userWaiter)

		const doc1ID = "doc1"
		version = rt.PutDoc(doc1ID, `{"channels": "!"}`)

		revocationTester.fillToSeq(10)
		version = rt.UpdateDoc(doc1ID, version, `{}`)

		// Start a pull since 5 to receive revocation and removal
		rt.WaitForPendingChanges()
		btcRunner.StartPullSince(btc.id, BlipTesterPullOptions{Continuous: false, Since: "5"})

		// Wait for doc1 rev2 - This is the last rev we expect so we can be sure replication is complete here
		_ = btcRunner.WaitForVersion(btc.id, doc1ID, version)

		messages := btc.pullReplication.GetMessages()

		testCases := []struct {
			Name            string
			DocID           string
			ExpectedDeleted int64
		}{
			{
				Name:            "Revocation",
				DocID:           "doc",
				ExpectedDeleted: int64(2),
			},
			{
				Name:            "Removed",
				DocID:           "doc1",
				ExpectedDeleted: int64(4),
			},
		}

		for _, testCase := range testCases {
			rt.Run(testCase.Name, func(t *testing.T) {
				// Verify the deleted property in the changes message is "2" this indicated a revocation
				for _, msg := range messages {
					if msg.Properties[db.BlipProfile] == db.MessageChanges {
						var changesMessages [][]any
						err := msg.ReadJSONBody(&changesMessages)
						if err != nil {
							continue
						}

						if len(changesMessages) != 2 || len(changesMessages[0]) != 4 {
							continue
						}

						criteriaMet := false
						for _, changesMessage := range changesMessages {
							castedNum, ok := changesMessage[3].(json.Number)
							if !ok {
								continue
							}
							intDeleted, err := castedNum.Int64()
							if err != nil {
								continue
							}
							if docName, ok := changesMessage[1].(string); ok && docName == testCase.DocID && intDeleted == testCase.ExpectedDeleted {
								criteriaMet = true
								break
							}
						}

						assert.True(t, criteriaMet)
					}
				}
			})
		}

	})
}

func TestRevocationNoRev(t *testing.T) {
	base.LongRunningTest(t)

	defer db.SuspendSequenceBatching()()

	btcRunner := NewBlipTesterClientRunner(t)
	const docID = "doc"
	const waitMarkerID = "docmarker"

	btcRunner.Run(func(t *testing.T) {
		revocationTester, rt := InitScenario(t, nil)
		defer rt.Close()

		revocationTester.addRoleChannel("foo", "A")
		revocationTester.addRole("user", "foo")

		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{
			Username:     "user",
			ClientDeltas: false,
		})
		defer btc.Close()

		// Skip to seq 4 and then create doc in channel A
		revocationTester.fillToSeq(4)

		version := rt.PutDoc(docID, `{"channels": "A"}`)
		rt.WaitForPendingChanges()
		firstOneShotSinceSeq := rt.GetDocumentSequence("doc")

		// OneShot pull to grab doc
		rt.WaitForPendingChanges()
		btcRunner.StartOneshotPull(btc.id)

		_ = btcRunner.WaitForVersion(btc.id, docID, version)

		// The blip connection caches the user, and only reloads it once the caching feed notifies on
		// the user doc - the change cache catching up is not enough to guarantee that has happened.
		userWaiter := rt.NewUserWaiter("user")

		// Remove role from user
		revocationTester.removeRole("user", "foo")
		db.WaitForUserWaiterChange(t, userWaiter)

		_ = rt.UpdateDoc(docID, version, `{"channels": "A", "val": "mutate"}`)

		waitMarkerVersion := rt.PutDoc(waitMarkerID, `{"channels": "!"}`)
		rt.WaitForPendingChanges()

		lastSeqStr := strconv.FormatUint(firstOneShotSinceSeq, 10)
		btcRunner.StartPullSince(btc.id, BlipTesterPullOptions{Continuous: false, Since: lastSeqStr})

		_ = btcRunner.WaitForVersion(btc.id, waitMarkerID, waitMarkerVersion)

		changesMsg := btc.getMostRecentChangesMessage()
		var messageBody []any
		require.NoError(t, changesMsg.ReadJSONBody(&messageBody))
		require.Len(t, messageBody, 2)
		require.Len(t, messageBody[0], 4)

		deletedFlag, err := messageBody[0].([]any)[3].(json.Number).Int64()
		require.NoError(t, err)

		assert.Equal(t, deletedFlag, int64(2))
	})
}

func TestRevocationGetSyncDataError(t *testing.T) {
	base.LongRunningTest(t)

	defer db.SuspendSequenceBatching()()
	btcRunner := NewBlipTesterClientRunner(t)
	const docID = "doc"
	const waitMarkerID = "docmarker"

	btcRunner.Run(func(t *testing.T) {
		var throw atomic.Bool
		// Two callbacks to cover usage with CBS/Xattrs and without
		revocationTester, rt := InitScenario(
			t, &RestTesterConfig{
				LeakyBucketConfig: &base.LeakyBucketConfig{
					GetWithXattrCallback: func(key string) error {
						if throw.Load() && key == docID {
							return fmt.Errorf("Leaky Bucket GetWithXattrCallback Error")
						}
						return nil
					}, GetRawCallback: func(key string) error {
						if throw.Load() && key == docID {
							return fmt.Errorf("Leaky Bucket GetRawCallback Error")
						}
						return nil
					},
				},
				// we need to insert on write to rev cache for this test as the LeakyBucketConfig above
				// intercepts the GetWithXattr call when attempting to load revision from bucket for sending revision
				// to client
				DatabaseConfig: &DatabaseConfig{
					DbConfig: DbConfig{
						CacheConfig: &CacheConfig{
							RevCacheConfig: &RevCacheConfig{
								InsertOnWrite: new(true),
							},
						},
					},
				},
			},
		)

		defer rt.Close()

		revocationTester.addRoleChannel("foo", "A")
		revocationTester.addRole("user", "foo")

		btc := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{
			Username:     "user",
			ClientDeltas: false,
		})
		defer btc.Close()

		// Skip to seq 4 and then create doc in channel A
		revocationTester.fillToSeq(4)
		version := rt.PutDoc(docID, `{"channels": "A"}`)

		// OneShot pull to grab doc
		rt.WaitForPendingChanges()
		btcRunner.StartOneshotPull(btc.id)

		firstOneShotSinceSeq := rt.GetDocumentSequence("doc")
		_ = btcRunner.WaitForVersion(btc.id, docID, version)

		// store throw bool for doc now first rev has arrived
		throw.Store(true)
		// The blip connection caches the user, and only reloads it once the caching feed notifies on
		// the user doc - the change cache catching up is not enough to guarantee that has happened.
		userWaiter := rt.NewUserWaiter("user")

		// Remove role from user
		revocationTester.removeRole("user", "foo")
		db.WaitForUserWaiterChange(t, userWaiter)

		_ = rt.UpdateDoc(docID, version, `{"channels": "A", "val": "mutate"}`)
		rt.WaitForPendingChanges()

		waitMarkerVersion := rt.PutDoc(waitMarkerID, `{"channels": "!"}`)
		rt.WaitForPendingChanges()

		lastSeqStr := strconv.FormatUint(firstOneShotSinceSeq, 10)
		btcRunner.StartPullSince(btc.id, BlipTesterPullOptions{Continuous: false, Since: lastSeqStr})

		_ = btcRunner.WaitForVersion(btc.id, waitMarkerID, waitMarkerVersion)
	})
}

// Regression test for CBG-2183.
func TestBlipRevokeNonExistentRole(t *testing.T) {
	base.LongRunningTest(t)

	btcRunner := NewBlipTesterClientRunner(t)

	btcRunner.Run(func(t *testing.T) {
		rt := NewRestTester(t,
			&RestTesterConfig{
				GuestEnabled: false,
			})
		defer rt.Close()

		dataStore := rt.GetSingleDataStore()

		// 1. Create user with admin_roles including two roles not previously defined (a1 and a2, for example)
		res := rt.SendAdminRequest(http.MethodPut, fmt.Sprintf("/%s/_user/bilbo", rt.GetDatabase().Name), GetUserPayload(t, "bilbo", RestTesterDefaultUserPassword, "", dataStore, []string{"c1"}, []string{"a1", "a2"}))
		RequireStatus(t, res, http.StatusCreated)

		// Create a doc so we have something to replicate
		res = rt.SendAdminRequest(http.MethodPut, "/{{.keyspace}}/testdoc", `{"channels": ["c1"]}`)
		RequireStatus(t, res, http.StatusCreated)

		// 3. Update the user to not reference one of the roles (update to ['a1'], for example)
		// [also revoke channel c1 so the doc shows up in the revocation queries]
		res = rt.SendAdminRequest(http.MethodPut, fmt.Sprintf("/%s/_user/bilbo", rt.GetDatabase().Name), GetUserPayload(t, "bilbo", RestTesterDefaultUserPassword, "", dataStore, []string{}, []string{"a1"}))
		RequireStatus(t, res, http.StatusOK)

		// 4. Try to sync
		bt := btcRunner.NewBlipTesterClientOptsWithRT(rt, &BlipTesterClientOpts{
			Username: "bilbo",
		})
		defer bt.Close()

		btcRunner.StartPull(bt.id)

		// in the failing case we'll panic before hitting this
		base.RequireWaitForStat(t, func() int64 {
			return rt.GetDatabase().DbStats.CBLReplicationPull().NumPullReplCaughtUp.Value()
		}, 1)
	})
}

func TestReplicatorSwitchPurgeNoReset(t *testing.T) {
	base.LongRunningTest(t)

	defer db.SuspendSequenceBatching()()

	base.RequireNumTestBuckets(t, 2)

	sgrRunner := NewSGRTestRunner(t)
	sgrRunner.Run(func(t *testing.T) {
		peers := sgrRunner.SetupSGRPeersWithOptions(t, TestISGRPeerOpts{UserChannelAccess: []string{"A", "B"}})
		rt1, rt2 := peers.ActiveRT, peers.PassiveRT

		replicationID := sgtest.SafeDocumentName(t, t.Name())

		for i := range 10 {
			_ = rt2.PutDoc(fmt.Sprintf("docA%d", i), `{"channels": ["A"]}`)
		}

		var lastDocID string
		for i := range 7 {
			lastDocID = fmt.Sprintf("docB%d", i)
			_ = rt2.PutDoc(lastDocID, `{"channels": ["B"]}`)
		}

		rt2.WaitForPendingChanges()

		rt1.CreateReplication(replicationID, peers.PassiveDBURL, db.ActiveReplicatorTypePull, nil, true, db.ConflictResolverDefault, "")
		rt1.WaitForReplicationStatus(replicationID, db.ReplicationStateRunning)

		changesResults := rt1.WaitForChanges(17, "/{{.keyspace}}/_changes?since=0", "", true)

		// Going to stop & start replication between these actions to make out of order seq no's more likely. More likely
		// to hit CBG-1591
		WaitForISGRPullSequence(rt1, replicationID, rt2.GetDocumentSequence(lastDocID))
		rt1.StopReplication(replicationID)

		resp := rt2.SendAdminRequest(http.MethodPut, "/{{.db}}/_user/alice", GetUserPayload(t, "", RestTesterDefaultUserPassword, "", rt2.GetSingleDataStore(), []string{"B"}, nil))
		RequireStatus(t, resp, http.StatusOK)

		// Add another few docs to 'bump' rt1's seq no. Otherwise it'll end up revoking next time as the above user PUT is
		// not processed by the rt1 receiver.
		for i := 7; i < 15; i++ {
			lastDocID = fmt.Sprintf("docB%d", i)
			_ = rt2.PutDoc(lastDocID, `{"channels": ["B"]}`)
		}

		rt2.WaitForPendingChanges()

		rt1.StartReplication(replicationID)

		changesResults = rt1.WaitForChanges(8, fmt.Sprintf("/{{.keyspace}}/_changes?since=%v", changesResults.Last_Seq), "", true)

		// Stopping before the revoked channel's sequence is checkpointed would rewind the next replication past the
		// revocation, and the channel A docs would be purged once purge_on_removal is turned on below.
		WaitForISGRPullSequence(rt1, replicationID, rt2.GetDocumentSequence(lastDocID))
		rt1.StopReplication(replicationID)

		// Flip purge_on_removal on. This is not part of the checkpoint hash, so the replication keeps its checkpoint.
		resp = rt1.SendAdminRequest(http.MethodPut, "/{{.db}}/_replication/"+replicationID, `{"purge_on_removal": true}`)
		RequireStatus(t, resp, http.StatusOK)

		// Send a doc to act as a 'marker' so we know when replication has completed
		_ = rt2.PutDoc("docMarker", `{"channels": ["B"]}`)

		rt1.StartReplication(replicationID)

		// Validate none of the documents are purged after flipping option
		rt2.WaitForPendingChanges()

		changesResults = rt1.WaitForChanges(1, fmt.Sprintf("/{{.keyspace}}/_changes?since=%v", changesResults.Last_Seq), "", true)

		for i := range 10 {
			resp = rt1.SendAdminRequest("GET", fmt.Sprintf("/{{.keyspace}}/docA%d", i), "")
			RequireStatus(t, resp, http.StatusOK)
		}

		for i := range 7 {
			resp = rt1.SendAdminRequest("GET", fmt.Sprintf("/{{.keyspace}}/docB%d", i), "")
			RequireStatus(t, resp, http.StatusOK)
		}

		// Shutdown replicator to close out
		rt1.StopReplication(replicationID)
	})
}

func TestRevocationDeletedRole(t *testing.T) {
	defer db.SuspendSequenceBatching()()
	revocationTester, rt := InitScenario(t, nil)
	defer rt.Close()

	// Add a document in channel a
	const docID = "doc"
	_ = rt.PutDoc(docID, `{"channels": "a"}`)

	// Grant role "foo" channel "a"
	revocationTester.addRoleChannel(revocationTestRole, "a")

	// Grant user "user" role "foo"
	revocationTester.addRole(revocationTestUser, revocationTestRole)

	// Expect two changes - pseudo-user doc and "doc"
	changes := revocationTester.getChanges(0, 2)
	require.Len(t, changes.Results, 2)
	require.Equal(t, "doc", changes.Results[1].ID)

	// Delete the role
	resp := rt.SendAdminRequest("DELETE", fmt.Sprintf("/{{.db}}/_role/%s", revocationTestRole), "")
	RequireStatus(t, resp, http.StatusOK)

	// Issue new changes request, confirm revocation for "doc"
	changes = revocationTester.getChanges(changes.Last_Seq, 1)
	assert.Len(t, changes.Results, 1)
	assert.Equal(t, "doc", changes.Results[0].ID)
	assert.True(t, changes.Results[0].Revoked)
}

func TestRevokedFeedCrashLosesRevocations(t *testing.T) {
	defer db.SuspendSequenceBatching()()

	const triggerDocID = "doc-ch105"
	var (
		armed      atomic.Bool
		panicFired atomic.Int32
	)

	leakyConfig := base.LeakyBucketConfig{
		GetWithXattrCallback: func(key string) error {
			if !armed.Load() {
				return nil
			}
			if key != triggerDocID {
				return nil
			}
			// Fire exactly once so the recover catches a single panic and we don't
			// loop on retries triggered by the changes feed.
			if panicFired.Add(1) != 1 {
				return nil
			}
			panic("injected revoked-feed panic for " + key)
		},
	}

	revocationTester, rt := InitScenario(t, &RestTesterConfig{
		LeakyBucketConfig: &leakyConfig,
	})
	defer rt.Close()

	// foo grants both ch1 and ch2, so removing foo later revokes every doc.
	revocationTester.addRole("user", "foo")
	revocationTester.addRoleChannel("foo", "ch1")
	revocationTester.addRoleChannel("foo", "ch2")

	const numDocs = 10
	for i := 0; i < numDocs; i++ {
		_ = rt.PutDoc(fmt.Sprintf("doc-ch1%02d", i), `{"channels": ["ch1"]}`)
	}

	for i := 0; i < numDocs; i++ {
		_ = rt.PutDoc(fmt.Sprintf("doc-ch2%02d", i), `{"channels": ["ch2"]}`)
	}

	// User catches up: user doc + all 2*numDocs docs visible as normal changes.
	initial := revocationTester.getChanges("0", 2*numDocs+1)
	sinceVal := initial.Last_Seq.String()

	// Revoke the role -> ch1 and ch2 access is lost -> revocations for all
	// 2*numDocs docs are pending.
	revocationTester.removeRole("user", "foo")
	rt.WaitForPendingChanges()

	// Arm the panic AFTER the test setup so that the bucket reads done during
	// PutDoc/_changes during setup don't trip the trigger.
	armed.Store(true)
	defer armed.Store(false)

	var panickedChanges ChangesResults
	base.PrintLogsOnlyOnFailure(t, func() {
		panickedChanges = rt.GetChanges(
			fmt.Sprintf("/{{.keyspace}}/_changes?since=%s&revocations=true", sinceVal),
			"user",
		)
	})

	require.Equal(t, int32(1), panicFired.Load(),
		"the leaky bucket callback must have actually panicked during the changes request")

	// The panic fires partway through the ch1 revocations, so the panicked
	// response is necessarily incomplete: it cannot contain all 2*numDocs
	// revocations.
	revokedSeen := map[string]bool{}
	for _, e := range panickedChanges.Results {
		if e.Revoked {
			revokedSeen[e.ID] = true
		}
	}
	require.Less(t, len(revokedSeen), 2*numDocs,
		"test invariant: panic should have suppressed at least one revocation")

	// Follow-up request from the advanced last_seq must recover every revocation
	// the panic suppressed. Before the fix, last_seq moved past the suppressed
	// revocations and they were lost forever.
	followup := rt.GetChanges(
		fmt.Sprintf("/{{.keyspace}}/_changes?since=%s&revocations=true",
			panickedChanges.Last_Seq.String()),
		"user",
	)
	for _, e := range followup.Results {
		if e.Revoked {
			revokedSeen[e.ID] = true
		}
	}

	// Every doc (ch1 and ch2) must eventually be seen as revoked across the
	// panicked response plus the follow-up.
	var missing []string
	for i := 0; i < numDocs; i++ {
		for _, prefix := range []string{"doc-ch1", "doc-ch2"} {
			id := fmt.Sprintf("%s%02d", prefix, i)
			if !revokedSeen[id] {
				missing = append(missing, id)
			}
		}
	}
	assert.Empty(t, missing,
		"revocations were permanently lost after panic recovery: %v", missing)
	assert.Len(t, revokedSeen, 2*numDocs,
		"expected every doc to be revoked exactly once across the panicked response and follow-up")
}

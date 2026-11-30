// Copyright 2026-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
)

func TestFailuresContainAny(t *testing.T) {
	const xmlData = `<?xml version="1.0" encoding="UTF-8"?>
<testsuites tests="3" failures="1" errors="0" time="0.001980">
	<testsuite tests="3" failures="1" time="0.002000" name="probe">
		<testcase classname="probe" name="TestFail" time="0.000000">
			<failure message="Failed" type="">=== RUN   TestFail&#xA;    p_test.go:4: Detailed error: unambiguous timeout | x&#xA;--- FAIL: TestFail (0.00s)&#xA;</failure>
		</testcase>
		<testcase classname="probe" name="TestPass" time="0.000000"></testcase>
	</testsuite>
	<testsuite tests="1" failures="0" time="0.001000" name="other">
		<testcase classname="other" name="TestPassWithLog" time="0.000000"><system-out>bucket not found</system-out></testcase>
	</testsuite>
</testsuites>`
	path := filepath.Join(t.TempDir(), "integration.xml")
	require.NoError(t, os.WriteFile(path, []byte(xmlData), 0o600))

	found, err := failuresContainAny(path, "nothing", "unambiguous timeout")
	require.NoError(t, err)
	assert.True(t, found)

	found, err = failuresContainAny(path, "bucket not found")
	require.NoError(t, err)
	assert.False(t, found)
}

func TestPrefixTestcaseClassnamesFillsPackageForTestMain(t *testing.T) {
	const xmlData = `<?xml version="1.0" encoding="UTF-8"?>
<testsuites tests="2" failures="1" errors="0" time="1">
	<testsuite tests="1" failures="0" time="1" name="github.com/couchbase/sync_gateway/rest/indextest">
		<testcase classname="rest/indextest" name="TestPass" time="0"></testcase>
	</testsuite>
	<testsuite tests="0" failures="0" time="1" name="github.com/couchbase/sync_gateway/rest/manualbucketpooltest">
		<testcase classname="" name="TestMain" time="0"><failure message="Failed" type="">panic: test timed out after 45m0s</failure></testcase>
	</testsuite>
</testsuites>`
	dir := t.TempDir()
	input := filepath.Join(dir, "in.xml")
	output := filepath.Join(dir, "out.xml")
	require.NoError(t, os.WriteFile(input, []byte(xmlData), 0o600))

	initLogger(testing.Verbose())
	require.NoError(t, prefixTestcaseClassnames(input, output, "integration-EE-"))

	out, err := os.ReadFile(output)
	require.NoError(t, err)
	assert.Contains(t, string(out), `classname="integration-EE-rest/indextest" name="TestPass"`)
	assert.Contains(t, string(out), `classname="integration-EE-rest/manualbucketpooltest" name="TestMain"`)
}

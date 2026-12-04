/*
Copyright 2019-Present Couchbase, Inc.

Use of this software is governed by the Business Source License included in
the file licenses/BSL-Couchbase.txt.  As of the Change Date specified in that
file, in accordance with the Business Source License, use of this software will
be governed by the Apache License, Version 2.0, included in the file
licenses/APL2.txt.
*/

package base

import (
	"context"
	"fmt"
	"log"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/couchbase/cbgt"

	"github.com/couchbase/sync_gateway/testing/assert"
	"github.com/couchbase/sync_gateway/testing/require"
)

// TestHeartbeatListener uses a shared node store, and maintains a count of stale notifications
type TestHeartbeatListener struct {
	name             string
	nodeStore        *TestHeartbeatNodeStore // shared definition of nodes
	staleDetectCount uint32
}

type TestHeartbeatNodeStore struct {
	nodes map[string]struct{}
	lock  sync.Mutex
}

func NewTestHeartbeatNodeStore() *TestHeartbeatNodeStore {
	return &TestHeartbeatNodeStore{
		nodes: make(map[string]struct{}),
	}
}

func (ns *TestHeartbeatNodeStore) GetNodes() []string {
	nodeSet := make([]string, 0)
	ns.lock.Lock()
	for uuid, _ := range ns.nodes {
		nodeSet = append(nodeSet, uuid)
	}
	ns.lock.Unlock()
	return nodeSet

}
func (ns *TestHeartbeatNodeStore) AddNode(nodeUUID string) {
	ns.lock.Lock()
	ns.nodes[nodeUUID] = struct{}{}
	ns.lock.Unlock()
}

func (ns *TestHeartbeatNodeStore) RemoveNode(nodeUUID string) {
	ns.lock.Lock()
	_, ok := ns.nodes[nodeUUID]
	if ok {
		delete(ns.nodes, nodeUUID)
	}
	ns.lock.Unlock()
}

func NewTestHeartbeatListener(handlerID string, nodeStore *TestHeartbeatNodeStore) *TestHeartbeatListener {
	testListener := &TestHeartbeatListener{
		name:      handlerID,
		nodeStore: nodeStore,
	}
	return testListener
}

func (th *TestHeartbeatListener) StaleHeartbeatDetected(nodeUUID string) {
	log.Printf("Handler %s detected stale heartbeat for %v, will be removed", th.name, nodeUUID)
	th.nodeStore.RemoveNode(nodeUUID)
	atomic.AddUint32(&th.staleDetectCount, 1)
}

func (th *TestHeartbeatListener) GetNodes(_ context.Context) (nodeUUIDs []string, err error) {
	nodeSet := th.nodeStore.GetNodes()
	return nodeSet, nil
}

func (th *TestHeartbeatListener) Stop() {
}

// TestNewCouchbaseHeartbeater starts three heartbeaters (simulating three nodes), then stops a node
// and validates the node triggers heartbeat-based removal on one of the remaining nodes.
func TestCouchbaseHeartbeaters(t *testing.T) {

	if testing.Short() {
		t.Skip("Skipping heartbeattest in short mode")
	}

	SetUpTestLogging(t, LevelDebug, KeyDCP)

	keyprefix := SyncDocPrefix + t.Name()

	ctx := TestCtx(t)
	testBucket := GetTestBucket(t)
	defer testBucket.Close(ctx)

	dataStore := testBucket.GetSingleDataStore()

	// Setup heartbeaters and listeners
	nodeCount := 3
	nodes := make([]*couchbaseHeartBeater, nodeCount)
	listeners := make([]*documentBackedListener, nodeCount)
	for i := range nodeCount {
		nodeUUID := fmt.Sprintf("node%d", i)
		node, err := NewCouchbaseHeartbeater(dataStore, keyprefix, nodeUUID)
		assert.NoError(t, err)

		// Lower heartbeat expiry to avoid long-running test
		assert.NoError(t, node.SetExpirySeconds(2))

		// Start node
		assert.NoError(t, node.Start(ctx))

		// Create and register listener.
		// Simulates service starting on node, and self-registering the nodeUUID to that listener's node set
		listener, err := NewDocumentBackedListener(dataStore, keyprefix)
		require.NoError(t, err)
		assert.NoError(t, listener.AddNode(ctx, nodeUUID))
		assert.NoError(t, node.RegisterListener(listener))

		nodes[i] = node
		listeners[i] = listener
	}

	// Wait for node0 to start running (and persist initial heartbeat docs) before stopping
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Positive(c, nodes[0].checkCount)
		assert.Positive(c, nodes[0].sendCount)
	}, 10*time.Second, 100*time.Millisecond)

	// Stop node 0
	nodes[0].Stop(ctx)

	// Wait for another node to detect node0 has stopped sending heartbeats and remove it. Live nodes are not
	// checked, since a stall on a loaded host can push them past the short expiry.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		activeNodes, err := listeners[1].GetNodes(ctx)
		assert.NoError(c, err)
		assert.NotContains(c, activeNodes, "node0")
	}, 10*time.Second, 100*time.Millisecond)

	// Stop heartbeaters
	nodes[1].Stop(ctx)
	nodes[2].Stop(ctx)
}

// TestNewCouchbaseHeartbeater simulates three nodes, with two services (listeners).
func TestCouchbaseHeartbeatersMultipleListeners(t *testing.T) {

	if testing.Short() {
		t.Skip("Skipping heartbeattest in short mode")
	}

	ctx := TestCtx(t)
	keyprefix := SyncDocPrefix + t.Name()
	testBucket := GetTestBucket(t)
	defer testBucket.Close(ctx)

	dataStore := testBucket.GetSingleDataStore()

	// Setup heartbeaters and listeners
	nodeCount := 3
	nodes := make([]*couchbaseHeartBeater, nodeCount)
	importListeners := make([]*documentBackedListener, nodeCount)
	sgrListeners := make([]*documentBackedListener, nodeCount)
	for i := range nodeCount {
		nodeUUID := fmt.Sprintf("node%d", i)
		node, err := NewCouchbaseHeartbeater(dataStore, keyprefix, nodeUUID)
		assert.NoError(t, err)

		// Lower heartbeat expiry to avoid long-running test
		assert.NoError(t, node.SetExpirySeconds(2))

		// Start node
		assert.NoError(t, node.Start(ctx))

		// Create and register import listener on all nodes.
		// Simulates service starting on node, and self-registering the nodeUUID to that listener's node set
		importListener, err := NewDocumentBackedListener(dataStore, keyprefix+":import")
		require.NoError(t, err)
		assert.NoError(t, importListener.AddNode(ctx, nodeUUID))
		assert.NoError(t, node.RegisterListener(importListener))
		importListeners[i] = importListener

		// Create and register sgr listener on two nodes
		if i < 2 {
			sgrListener, err := NewDocumentBackedListener(dataStore, keyprefix+":sgr")
			require.NoError(t, err)
			assert.NoError(t, sgrListener.AddNode(ctx, nodeUUID))
			assert.NoError(t, node.RegisterListener(sgrListener))
			sgrListeners[i] = sgrListener
		}

		nodes[i] = node
	}

	// Wait for node1 to start running (and persist initial heartbeat docs) before stopping
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Positive(c, nodes[0].checkCount)
		assert.Positive(c, nodes[0].sendCount)
	}, 10*time.Second, 100*time.Millisecond)

	// Stop node 1
	nodes[0].Stop(ctx)

	// Wait for both listener types to remove node0. Live nodes are not checked, since a stall on a loaded
	// host can push them past the short expiry.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		activeImportNodes, err := importListeners[1].GetNodes(ctx)
		assert.NoError(c, err)
		assert.NotContains(c, activeImportNodes, "node0")

		activeReplicateNodes, err := sgrListeners[1].GetNodes(ctx)
		assert.NoError(c, err)
		assert.NotContains(c, activeReplicateNodes, "node0")
		assert.NotContains(c, activeReplicateNodes, "node2")
	}, 10*time.Second, 100*time.Millisecond)

	// Stop heartbeaters
	nodes[1].Stop(ctx)
	nodes[2].Stop(ctx)
}

// TestNewCouchbaseHeartbeater simulates three nodes.  The minimum time window for failed node
// detection is 2 seconds, based on Couchbase Server's minimum document expiry TTL of
// one second, so retry polling is required.
func TestCBGTManagerHeartbeater(t *testing.T) {

	TestRequiresCbgt(t)

	if testing.Short() {
		t.Skip("Skipping heartbeattest in short mode")
	}

	keyprefix := SyncDocPrefix + t.Name()

	ctx := TestCtx(t)
	testBucket := GetTestBucket(t)
	defer testBucket.Close(ctx)

	dataStore := testBucket.GetSingleDataStore()

	cfgCB, err := NewCbgtCfgMem(ctx)
	require.NoError(t, err)

	// Simulate the three nodes self-registering into the cfg
	nodeDefs := cbgt.NewNodeDefs("1.0.0")
	nodeDefs.NodeDefs["node1"] = &cbgt.NodeDef{UUID: "node1"}
	nodeDefs.NodeDefs["node2"] = &cbgt.NodeDef{UUID: "node2"}
	nodeDefs.NodeDefs["node3"] = &cbgt.NodeDef{UUID: "node3"}
	_, err = cbgt.CfgSetNodeDefs(cfgCB, cbgt.NODE_DEFS_KNOWN, nodeDefs, 0)
	require.NoError(t, err)

	// Create three heartbeaters (representing three nodes)
	node1, err := NewCouchbaseHeartbeater(dataStore, keyprefix, "node1")
	assert.NoError(t, err)
	node2, err := NewCouchbaseHeartbeater(dataStore, keyprefix, "node2")
	assert.NoError(t, err)
	node3, err := NewCouchbaseHeartbeater(dataStore, keyprefix, "node3")
	assert.NoError(t, err)

	assert.NoError(t, node1.SetExpirySeconds(2))
	assert.NoError(t, node2.SetExpirySeconds(2))
	assert.NoError(t, node3.SetExpirySeconds(2))

	assert.NoError(t, node1.Start(ctx))
	assert.NoError(t, node2.Start(ctx))
	assert.NoError(t, node3.Start(ctx))

	// Create three heartbeat listeners, associate one with each node
	testUUID := cbgt.NewUUID()
	var eventHandlers cbgt.ManagerEventHandlers
	options := make(map[string]string)
	options[cbgt.FeedAllotmentOption] = cbgt.FeedAllotmentOnePerPIndex
	options["managerLoadDataDir"] = "false"
	cfg, err := NewCbgtCfgMem(ctx)
	require.NoError(t, err)

	testManager := cbgt.NewManagerEx(
		SGCbgtMetadataVersion,
		cfg,
		testUUID,
		nil,
		"",
		1,
		"",
		testUUID,
		"",
		"some-datasource",
		eventHandlers,
		options)
	listener1, err := NewShardedDCPHeartbeatListener(ctx, &CbgtContext{
		Cfg:     cfgCB,
		Manager: testManager,
	})
	require.NoError(t, err)
	defer listener1.Stop()
	assert.NoError(t, node1.RegisterListener(listener1))

	listener2, err := NewShardedDCPHeartbeatListener(ctx, &CbgtContext{
		Cfg:     cfgCB,
		Manager: testManager,
	})
	require.NoError(t, err)
	defer listener2.Stop()
	assert.NoError(t, node2.RegisterListener(listener2))

	listener3, err := NewShardedDCPHeartbeatListener(ctx, &CbgtContext{
		Cfg:     cfgCB,
		Manager: testManager,
	})
	require.NoError(t, err)
	defer listener3.Stop()
	assert.NoError(t, node3.RegisterListener(listener3))

	// Wait for node1 to start running (and persist initial heartbeat docs) before stopping
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Positive(c, node1.checkCount)
		assert.Positive(c, node1.sendCount)
	}, 10*time.Second, 100*time.Millisecond)

	// Stop node 1
	node1.Stop(ctx)

	// Wait for another node to detect node1 has stopped sending heartbeats
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		nodeSet, err := listener2.GetNodes(ctx)
		assert.NoError(c, err)
		assert.Less(c, len(nodeSet), 3)
	}, 10*time.Second, 100*time.Millisecond)

	// Validate current node list
	activeNodes, err := listener2.GetNodes(ctx)
	require.NoError(t, err, "Error getting node list")
	require.Len(t, activeNodes, 2)
	assert.NotContains(t, activeNodes, "node1")
	assert.Contains(t, activeNodes, "node2")
	assert.Contains(t, activeNodes, "node3")

	// Stop heartbeaters
	node2.Stop(ctx)
	node3.Stop(ctx)
}

// documentBackedListener stores set of nodes in a single node list document.  On stale notification,
// removes node from the list.
type documentBackedListener struct {
	nodeListKey            string     // key for the tracking document
	datastore              DataStore  // bucket used for document storage
	nodeIDs                []string   // Set of nodes from the latest retrieval
	cas                    uint64     // CAS from latest retrieval of tracking document
	lock                   sync.Mutex // lock for nodes access
	staleNotificationCount uint64     // stats - counter for stale heartbeat notifications
}

func NewDocumentBackedListener(datastore DataStore, keyPrefix string) (*documentBackedListener, error) {

	handler := &documentBackedListener{
		nodeListKey: keyPrefix + ":HeartbeatNodeList",
		datastore:   datastore,
	}
	return handler, nil
}

func (dh *documentBackedListener) Name() string {
	return dh.nodeListKey
}

func (dh *documentBackedListener) GetNodes(ctx context.Context) ([]string, error) {
	dh.lock.Lock()
	defer dh.lock.Unlock()
	err := dh.loadNodeIDs(ctx)
	return slices.Clone(dh.nodeIDs), err
}

func (dh *documentBackedListener) Stop() {
}

func (dh *documentBackedListener) StaleHeartbeatDetected(ctx context.Context, nodeUUID string) {
	_ = dh.RemoveNode(ctx, nodeUUID)
	atomic.AddUint64(&dh.staleNotificationCount, 1)
}

func (dh *documentBackedListener) StaleNotificationCount() uint64 {
	return atomic.LoadUint64(&dh.staleNotificationCount)
}

// Adds the node to the tracking document
func (dh *documentBackedListener) AddNode(ctx context.Context, nodeID string) error {
	return dh.updateNodeList(ctx, nodeID, false)
}

// Removes the node to the tracking document
func (dh *documentBackedListener) RemoveNode(ctx context.Context, nodeID string) error {
	return dh.updateNodeList(ctx, nodeID, true)
}

// Adds or removes a nodeID from the node list document
func (dh *documentBackedListener) updateNodeList(ctx context.Context, nodeID string, remove bool) error {

	dh.lock.Lock()
	defer dh.lock.Unlock()

	// Retry loop handles CAS failure
	for {
		// Reload the node set if it hasn't been initialized (or has been marked out of date by previous CAS write failure)
		if dh.cas == 0 {
			if err := dh.loadNodeIDs(ctx); err != nil {
				return err
			}
		}

		// Check whether nodeID already exists in the set
		nodeIndex := -1
		for index, existingNodeID := range dh.nodeIDs {
			if existingNodeID == nodeID {
				nodeIndex = index
				break
			}
		}

		if remove { // RemoveNode handling
			if nodeIndex == -1 {
				return nil // NodeID isn't part of set, doesn't need to be removed
			}
			dh.nodeIDs = append(dh.nodeIDs[:nodeIndex], dh.nodeIDs[nodeIndex+1:]...)
		} else { // AddNode handling
			if nodeIndex > -1 {
				return nil // NodeID is already part of set, doesn't need to be added
			}
			dh.nodeIDs = append(dh.nodeIDs, nodeID)
		}

		InfofCtx(ctx, KeyCluster, "Updating nodeList document (%s) with node IDs: %v", dh.nodeListKey, dh.nodeIDs)

		casOut, err := dh.datastore.WriteCas(ctx, dh.nodeListKey, 0, dh.cas, dh.nodeIDs, 0)

		if err == nil { // Successful update
			dh.cas = casOut
			return nil
		}

		if !IsCasMismatch(err) { // Unexpected error
			return err
		}

		// CAS mismatch - reset cas to trigger reload and try again
		dh.cas = 0
	}

}

func (dh *documentBackedListener) loadNodeIDs(ctx context.Context) error {

	docBytes, cas, err := NewIdleKVOpDataStore(dh.datastore).GetRaw(ctx, dh.nodeListKey)
	if err != nil {
		dh.cas = 0
		dh.nodeIDs = []string{}
		if !IsDocNotFoundError(err) {
			return err
		}
	}

	if cas == dh.cas {
		// node list hasn't changed since the last load
		return nil
	}

	// Update the in-memory list and cas
	if unmarshalErr := JSONUnmarshal(docBytes, &dh.nodeIDs); unmarshalErr != nil {
		return unmarshalErr
	}
	dh.cas = cas

	return nil

}

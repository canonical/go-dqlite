package app_test

import (
	"testing"

	"github.com/canonical/go-dqlite/v3/app"
	"github.com/canonical/go-dqlite/v3/client"
	"github.com/stretchr/testify/assert"
)

func TestRolesChanges_List(t *testing.T) {
	onlineNode1 := client.NodeInfo{ID: 1, Address: "1", Role: client.Voter}
	onlineNode2 := client.NodeInfo{ID: 2, Address: "2", Role: client.Voter}
	offlineNode := client.NodeInfo{ID: 3, Address: "3", Role: client.Voter}

	rc := &app.RolesChanges{
		State: map[client.NodeInfo]*client.NodeMetadata{
			onlineNode1: {FailureDomain: 1},
			onlineNode2: {FailureDomain: 2},
			offlineNode: nil,
		},
	}

	assert.ElementsMatch(t, []client.NodeInfo{onlineNode1, onlineNode2}, rc.List(client.Voter, true, nil))
	assert.ElementsMatch(t, []client.NodeInfo{onlineNode1}, rc.List(client.Voter, true, map[uint64]bool{1: true}))
	assert.ElementsMatch(t, []client.NodeInfo{offlineNode}, rc.List(client.Voter, false, nil))
	assert.Empty(t, rc.List(client.Voter, false, map[uint64]bool{1: true}))
}

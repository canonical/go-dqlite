package client_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	dqlite "github.com/canonical/go-dqlite/v3"
	"github.com/canonical/go-dqlite/v3/client"
	"github.com/stretchr/testify/require"
)

func TestMembership(t *testing.T) {
	infos := setup(t)

	store := client.NewInmemNodeStore()
	store.Set(context.Background(), infos[:1])

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	client, err := client.FindLeader(ctx, store)
	require.NoError(t, err)
	defer client.Close()

	err = client.Add(ctx, infos[1])
	require.NoError(t, err)
}

func setup(t *testing.T) []client.NodeInfo {
	t.Helper()

	n := 3
	infos := make([]client.NodeInfo, n)

	for i := range infos {
		id := uint64(i + 1)
		address := fmt.Sprintf("@test-%d", id)
		dir := t.TempDir()
		node, err := dqlite.New(id, address, dir, dqlite.WithBindAddress(address))
		require.NoError(t, err)
		infos[i].ID = id
		infos[i].Address = address
		err = node.Start()
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, node.Close())
		})
	}

	return infos
}

// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package peeridentity

import (
	"context"
	"testing"

	metaMock "github.com/pingcap/tiflow/engine/pkg/meta/mock"
	metaModel "github.com/pingcap/tiflow/engine/pkg/meta/model"
	"github.com/pingcap/tiflow/pkg/errors"
	"github.com/stretchr/testify/require"
)

func TestMessageIdentityRegistration(t *testing.T) {
	ctx := context.Background()
	_, err := NewStore(metaMock.NewMockClientConn())
	require.NoError(t, err)
	store := metaMock.NewMetaMock()
	registered := map[string]string{"legacy": "legacy:8300"}
	var lookupErr error
	lookup := func(_ context.Context, id string) (string, error) {
		if lookupErr != nil {
			return "", lookupErr
		}
		return registered[id], nil
	}
	identity, err := New(ctx, store, "node:8300", lookup)
	require.NoError(t, err)
	key, err := identity.resolvePublicKey(ctx, "legacy")
	require.NoError(t, err)
	require.Empty(t, key)
	_, err = identity.resolvePublicKey(ctx, "unknown")
	require.Error(t, err)
	// A pending upgraded node must not be treated as legacy after registration.
	registered["new"] = "node:8300"
	_, err = identity.resolvePublicKey(ctx, "new")
	require.Error(t, err)
	require.Error(t, identity.Bind(ctx, ""))
	require.NoError(t, identity.Bind(ctx, "new"))
	key, err = identity.resolvePublicKey(ctx, "new")
	require.NoError(t, err)
	require.EqualValues(t, identity.privateKey.Public(), key)

	// A restart must preserve the old ID's key and bind a fresh key to the new ID.
	restarted, err := New(ctx, store, "node:8300", lookup)
	require.NoError(t, err)
	oldKey, err := restarted.resolvePublicKey(ctx, "new")
	require.NoError(t, err)
	require.Equal(t, key, oldKey)
	registered["restarted"] = "node:8300"
	_, err = restarted.resolvePublicKey(ctx, "restarted")
	require.Error(t, err)
	require.NoError(t, restarted.Bind(ctx, "restarted"))
	newKey, err := identity.resolvePublicKey(ctx, "restarted")
	require.NoError(t, err)
	require.EqualValues(t, restarted.privateKey.Public(), newKey)
	require.NotEqual(t, key, newKey)
	// An allocated but unbound ID at a signed node's address must not downgrade.
	registered["unbound"] = "node:8300"
	_, err = identity.resolvePublicKey(ctx, "unbound")
	require.Error(t, err)

	// Retained keys alone must not authorize a node that has left discovery.
	delete(registered, "new")
	_, err = identity.resolvePublicKey(ctx, "new")
	require.Error(t, err)
	lookupErr = errors.New("discovery unavailable")
	_, err = identity.resolvePublicKey(ctx, "legacy")
	require.ErrorIs(t, err, lookupErr)
	lookupErr = nil
	_, err = identity.store.Put(ctx, "node/restarted", "bad key")
	require.NoError(t, err)
	_, err = identity.resolvePublicKey(ctx, "restarted")
	require.Error(t, err)
	_, err = identity.store.Put(ctx, "address/legacy:8300", "bad record")
	require.NoError(t, err)
	_, err = identity.resolvePublicKey(ctx, "legacy")
	require.Error(t, err)
	identity.store = &unavailableStore{KVClient: store}
	_, err = identity.resolvePublicKey(ctx, "unbound")
	require.Error(t, err)
}

type unavailableStore struct{ metaModel.KVClient }

type unavailableError struct{ error }

func (*unavailableError) IsRetryable() bool { return true }

func (*unavailableStore) Get(context.Context, string, ...metaModel.OpOption) (*metaModel.GetResponse, metaModel.Error) {
	return nil, &unavailableError{errors.New("identity store unavailable")}
}

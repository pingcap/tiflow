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

// Package peeridentity binds engine nodes to their signing keys for P2P authentication.
package peeridentity

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"

	"github.com/pingcap/tiflow/engine/pkg/meta"
	metaModel "github.com/pingcap/tiflow/engine/pkg/meta/model"
	"github.com/pingcap/tiflow/engine/pkg/p2p"
	"github.com/pingcap/tiflow/pkg/errors"
	p2pImpl "github.com/pingcap/tiflow/pkg/p2p"
)

// NodeAddressResolver resolves only registered engine nodes, never stream metadata.
type NodeAddressResolver func(context.Context, p2p.NodeID) (string, error)

// Identity binds an engine node's signing key to its registered ID.
// The framework metastore and node discovery are its identity trust roots.
type Identity struct {
	store      metaModel.KVClient
	address    string
	privateKey ed25519.PrivateKey
	lookup     NodeAddressResolver
}

type addressIdentity struct {
	NodeID    p2p.NodeID `json:"node-id"`
	PublicKey []byte     `json:"public-key"`
}

// NewStore opens the shared identity namespace in the framework metastore.
func NewStore(conn metaModel.ClientConn) (metaModel.KVClient, error) {
	return meta.NewKVClientWithNamespace(conn, "engine_p2p", "node-identities")
}

// New publishes a pending identity before registering the node.
// Call Bind with the allocated node ID before starting the message service.
func New(ctx context.Context, store metaModel.KVClient, address string, lookup NodeAddressResolver) (*Identity, error) {
	if address == "" || lookup == nil {
		return nil, errors.New("engine message identity requires an address and node discovery")
	}
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	pending, err := json.Marshal(addressIdentity{PublicKey: publicKey})
	if err != nil {
		return nil, err
	}
	if _, err := store.Put(ctx, "address/"+address, string(pending)); err != nil {
		return nil, err
	}
	return &Identity{store: store, address: address, privateKey: privateKey, lookup: lookup}, nil
}

// Bind publishes the key for the allocated ID. Retain per-ID keys across address
// reuse so a previous signed identity is never mistaken for a legacy node.
func (i *Identity) Bind(ctx context.Context, nodeID p2p.NodeID) error {
	if nodeID == "" {
		return errors.New("engine message identity requires a registered node ID")
	}
	publicKey := i.privateKey.Public().(ed25519.PublicKey)
	bound, err := json.Marshal(addressIdentity{NodeID: nodeID, PublicKey: publicKey})
	if err != nil {
		return err
	}
	_, err = i.store.Txn(ctx).Do(
		metaModel.OpPut("node/"+nodeID, string(publicKey)),
		metaModel.OpPut("address/"+i.address, string(bound)),
	).Commit()
	return err
}

func (i *Identity) resolvePublicKey(ctx context.Context, nodeID p2p.NodeID) (ed25519.PublicKey, error) {
	address, err := i.lookup(ctx, nodeID)
	if err != nil {
		return nil, err
	}
	if address == "" {
		return nil, errors.Errorf("engine node %q is not registered", nodeID)
	}
	resp, err := i.store.Get(ctx, "node/"+nodeID)
	if err != nil {
		return nil, err
	}
	if len(resp.Kvs) > 0 {
		key := ed25519.PublicKey(resp.Kvs[0].Value)
		if len(key) != ed25519.PublicKeySize {
			return nil, errors.New("invalid registered engine public key")
		}
		return key, nil
	}
	resp, err = i.store.Get(ctx, "address/"+address)
	if err != nil {
		return nil, err
	}
	if len(resp.Kvs) == 0 {
		return nil, nil // Registered legacy node.
	}
	var identity addressIdentity
	if err := json.Unmarshal(resp.Kvs[0].Value, &identity); err != nil {
		return nil, err
	}
	if identity.NodeID == "" || len(identity.PublicKey) != ed25519.PublicKeySize {
		return nil, errors.New("engine message identity registration is incomplete or invalid")
	}
	if identity.NodeID == nodeID {
		// Bind may have completed between the two reads above.
		return ed25519.PublicKey(identity.PublicKey), nil
	}
	return nil, errors.New("engine public key is bound to a different node ID")
}

// ServerOption enables verification against registered engine identities.
func (i *Identity) ServerOption() p2p.MessageServerOpt {
	return func(config *p2p.Config) { config.PeerPublicKeyResolver = i.resolvePublicKey }
}

// ClientOption enables signed streams and registry-based rolling compatibility.
func (i *Identity) ClientOption() p2p.MessageClientOpt {
	return func(config *p2pImpl.MessageClientConfig) {
		config.PrivateKey = i.privateKey
		config.PeerPublicKeyResolver = i.resolvePublicKey
	}
}

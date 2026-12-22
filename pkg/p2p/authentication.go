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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package p2p provides peer-to-peer messaging over gRPC.
package p2p

import (
	"context"
	"crypto/ed25519"
	"time"

	"github.com/pingcap/tiflow/proto/p2p"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	streamChallengeHeader  = "ticdc-p2p-challenge-bin"
	streamChallengeSize    = 32
	streamHandshakeTimeout = 10 * time.Second
)

// PeerPublicKeyResolver obtains a capture's public key from a trusted registry.
// An empty key with no error identifies a registered legacy capture. Missing
// registrations must return an error. Keys supplied by a stream are not trusted.
type PeerPublicKeyResolver func(context.Context, NodeID) (ed25519.PublicKey, error)

func streamAuthMessage(meta *p2p.StreamMeta, challenge []byte) ([]byte, error) {
	unsigned := *meta
	unsigned.Signature = nil
	data, err := unsigned.Marshal()
	if err != nil {
		return nil, err
	}
	message := append([]byte("ticdc-p2p-stream-v1\x00"), challenge...)
	return append(message, data...), nil
}

func signStreamMeta(meta *p2p.StreamMeta, challenge []byte, key ed25519.PrivateKey) error {
	if meta == nil || len(challenge) != streamChallengeSize || len(key) != ed25519.PrivateKeySize {
		return status.Error(codes.Unauthenticated, "invalid peer stream signing credentials or challenge")
	}
	message, err := streamAuthMessage(meta, challenge)
	if err != nil {
		return err
	}
	meta.Signature = ed25519.Sign(key, message)
	return nil
}

func (m *MessageServer) verifyStreamIdentity(ctx context.Context, meta *p2p.StreamMeta, challenge []byte) error {
	if meta == nil || len(challenge) != streamChallengeSize || m.config.PeerPublicKeyResolver == nil {
		return status.Error(codes.Unauthenticated, "peer stream authentication is required")
	}
	key, err := m.config.PeerPublicKeyResolver(ctx, meta.SenderId)
	if err != nil {
		return status.Error(codes.Unauthenticated, "peer identity is not registered")
	}
	// Old captures cannot sign streams. Permit their original protocol only when
	// the trusted registry explicitly identifies the sender as a legacy capture.
	if len(key) == 0 && len(meta.Signature) == 0 {
		return nil
	}
	if len(key) != ed25519.PublicKeySize || len(meta.Signature) != ed25519.SignatureSize {
		return status.Error(codes.Unauthenticated, "peer stream authentication is required")
	}
	message, err := streamAuthMessage(meta, challenge)
	if err != nil {
		return err
	}
	if !ed25519.Verify(key, message, meta.Signature) {
		return status.Error(codes.Unauthenticated, "invalid peer stream signature")
	}
	return nil
}

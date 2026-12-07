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

package p2p

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	cerror "github.com/pingcap/tiflow/pkg/errors"
	"github.com/pingcap/tiflow/proto/p2p"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestPeerStreamIdentity(t *testing.T) {
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	_, attackerKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	challenge := make([]byte, streamChallengeSize)
	_, err = rand.Read(challenge)
	require.NoError(t, err)
	resolver := func(_ context.Context, id NodeID) (ed25519.PublicKey, error) {
		if id != "victim" {
			return nil, fmt.Errorf("unknown peer")
		}
		return publicKey, nil
	}
	cases := []struct {
		name   string
		mutate func(*p2p.StreamMeta, []byte, *MessageServerConfig)
		valid  bool
	}{
		{name: "valid registered sender", valid: true},
		{name: "unsigned", mutate: func(m *p2p.StreamMeta, _ []byte, _ *MessageServerConfig) { m.Signature = nil }},
		{name: "forged epoch", mutate: func(m *p2p.StreamMeta, _ []byte, _ *MessageServerConfig) { m.Epoch = math.MaxInt64 }},
		{name: "forged sender", mutate: func(m *p2p.StreamMeta, _ []byte, _ *MessageServerConfig) { m.SenderId = "attacker" }},
		{name: "unsigned unknown sender", mutate: func(m *p2p.StreamMeta, _ []byte, _ *MessageServerConfig) {
			m.SenderId = "attacker"
			m.Signature = nil
		}},
		{name: "forged receiver", mutate: func(m *p2p.StreamMeta, _ []byte, _ *MessageServerConfig) { m.ReceiverId = "other" }},
		{name: "forged address", mutate: func(m *p2p.StreamMeta, _ []byte, _ *MessageServerConfig) { m.SenderAdvertisedAddr = "other:8300" }},
		{name: "replayed handshake", mutate: func(_ *p2p.StreamMeta, nonce []byte, _ *MessageServerConfig) { nonce[0] ^= 1 }},
		{name: "attacker key", mutate: func(m *p2p.StreamMeta, nonce []byte, _ *MessageServerConfig) {
			require.NoError(t, signStreamMeta(m, nonce, attackerKey))
		}},
		{name: "missing registry", mutate: func(_ *p2p.StreamMeta, _ []byte, cfg *MessageServerConfig) { cfg.PeerPublicKeyResolver = nil }},
		{name: "registry failure", mutate: func(_ *p2p.StreamMeta, _ []byte, cfg *MessageServerConfig) {
			cfg.PeerPublicKeyResolver = func(context.Context, NodeID) (ed25519.PublicKey, error) {
				return nil, fmt.Errorf("registry unavailable")
			}
		}},
		{name: "signed metadata cannot claim a legacy registration", mutate: func(_ *p2p.StreamMeta, _ []byte, cfg *MessageServerConfig) {
			cfg.PeerPublicKeyResolver = func(context.Context, NodeID) (ed25519.PublicKey, error) { return nil, nil }
		}},
		{name: "registered legacy capture", valid: true, mutate: func(m *p2p.StreamMeta, _ []byte, cfg *MessageServerConfig) {
			m.Signature = nil
			cfg.PeerPublicKeyResolver = func(context.Context, NodeID) (ed25519.PublicKey, error) { return nil, nil }
		}},
		{name: "malformed registered key", mutate: func(m *p2p.StreamMeta, _ []byte, cfg *MessageServerConfig) {
			m.Signature = nil
			cfg.PeerPublicKeyResolver = func(context.Context, NodeID) (ed25519.PublicKey, error) { return []byte("bad key"), nil }
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			meta := &p2p.StreamMeta{SenderId: "victim", ReceiverId: "receiver", Epoch: 1}
			nonce := append([]byte(nil), challenge...)
			require.NoError(t, signStreamMeta(meta, nonce, privateKey))
			cfg := *defaultServerConfig4Testing
			cfg.PeerPublicKeyResolver = resolver
			if tc.mutate != nil {
				tc.mutate(meta, nonce, &cfg)
			}
			server := NewMessageServer("receiver", &cfg)
			err := server.verifyStreamIdentity(context.Background(), meta, nonce)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.Equal(t, codes.Unauthenticated, status.Code(err), "%v", err)
			}
		})
	}
}

func TestUnauthenticatedEpochCannotReplacePeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	server, newClient, closer := newServerForTesting(t, "receiver")
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	_, attackerKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	server.config.PeerPublicKeyResolver = func(_ context.Context, id NodeID) (ed25519.PublicKey, error) {
		if id != "victim" {
			return nil, fmt.Errorf("unknown peer")
		}
		return publicKey, nil
	}
	server.authenticateStream = server.verifyStreamIdentity
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = server.Run(ctx, nil) }()
	defer func() { cancel(); wg.Wait(); closer() }()
	delivered := make(chan int64, 4)
	mustAddHandler(ctx, t, server, "topic", &testTopicContent{}, func(sender string, value interface{}) error {
		require.Equal(t, "victim", sender)
		delivered <- value.(*testTopicContent).Index
		return nil
	})
	client, closeClient := newClient()
	defer closeClient()
	openStream := func(meta *p2p.StreamMeta, key ed25519.PrivateKey) MessageClientStream {
		stream, err := client.SendMessage(ctx)
		require.NoError(t, err)
		header, err := stream.Header()
		require.NoError(t, err)
		nonces := header.Get(streamChallengeHeader)
		require.Len(t, nonces, 1)
		if key != nil {
			require.NoError(t, signStreamMeta(meta, []byte(nonces[0]), key))
		}
		require.NoError(t, stream.Send(&p2p.MessagePacket{Meta: meta}))
		return stream
	}
	meta := &p2p.StreamMeta{SenderId: "victim", ReceiverId: "receiver", Epoch: 1}
	genuine := openStream(meta, privateKey)
	var accepted *cdcPeer
	require.Eventually(t, func() bool {
		server.peerLock.RLock()
		defer server.peerLock.RUnlock()
		accepted = server.peers["victim"]
		return accepted != nil
	}, time.Second, time.Millisecond*10)
	for _, attack := range []struct {
		name string
		meta *p2p.StreamMeta
		key  ed25519.PrivateKey
	}{
		{"unsigned high epoch", &p2p.StreamMeta{SenderId: "victim", ReceiverId: "receiver", Epoch: math.MaxInt64}, nil},
		{"forged high epoch", &p2p.StreamMeta{SenderId: "victim", ReceiverId: "receiver", Epoch: math.MaxInt64}, attackerKey},
		{"replayed signature", &p2p.StreamMeta{SenderId: "victim", ReceiverId: "receiver", Epoch: 1, Signature: meta.Signature}, nil},
	} {
		t.Run(attack.name, func(t *testing.T) {
			stream := openStream(attack.meta, attack.key)
			_, err := stream.Recv()
			require.Equal(t, codes.Unauthenticated, status.Code(err), "%v", err)
			server.peerLock.RLock()
			require.Same(t, accepted, server.peers["victim"])
			require.EqualValues(t, 1, server.peers["victim"].Epoch)
			server.peerLock.RUnlock()
		})
	}
	sendAndCheck := func(stream MessageClientStream, index int64) {
		content, err := json.Marshal(&testTopicContent{Index: index})
		require.NoError(t, err)
		require.NoError(t, stream.Send(&p2p.MessagePacket{Entries: []*p2p.MessageEntry{{Topic: "topic", Sequence: index, Content: content}}}))
		select {
		case got := <-delivered:
			require.Equal(t, index, got)
		case <-ctx.Done():
			t.Fatal("legitimate sender was blocked after a forged epoch")
		}
	}
	sendAndCheck(genuine, 1)
	reconnected := openStream(&p2p.StreamMeta{SenderId: "victim", ReceiverId: "receiver", Epoch: 2}, privateKey)
	require.Eventually(t, func() bool {
		server.peerLock.RLock()
		defer server.peerLock.RUnlock()
		peer := server.peers["victim"]
		return peer != nil && peer.Epoch == 2
	}, time.Second, time.Millisecond*10)
	sendAndCheck(reconnected, 2)
}

func TestRejectedDuplicateCannotDeliverMessages(t *testing.T) {
	server := NewMessageServer("receiver", defaultServerConfig4Testing)
	ctx := context.Background()
	accepted := &p2p.StreamMeta{SenderId: "sender", ReceiverId: "receiver", Epoch: 1}
	require.NoError(t, server.registerPeer(ctx, newStreamHandle(accepted, make(chan p2p.SendMessageResponse, 1)), ""))
	duplicate := *accepted
	err := server.registerPeer(ctx, newStreamHandle(&duplicate, make(chan p2p.SendMessageResponse, 1)), "")
	require.True(t, cerror.ErrPeerMessageDuplicateConnection.Equal(err))
	entry := &p2p.MessageEntry{Topic: "topic", Sequence: 1}
	server.handleMessage(ctx, &duplicate, entry)
	require.Empty(t, server.pendingMessages)
	server.handleMessage(ctx, accepted, entry)
	require.Len(t, server.pendingMessages, 1)
}

type challengeClientStream struct {
	*mockSendMessageClient
	header      metadata.MD
	headerCalls int
}

func (s *challengeClientStream) Header() (metadata.MD, error) {
	s.headerCalls++
	return s.header, nil
}

func TestClientSelectsRegisteredPeerProtocol(t *testing.T) {
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	challenge := make([]byte, streamChallengeSize)
	_, err = rand.Read(challenge)
	require.NoError(t, err)
	departedPeerErr := cerror.ErrCaptureNotExist.GenWithStackByArgs("receiver")
	for _, tc := range []struct {
		name               string
		header             metadata.MD
		resolver           PeerPublicKeyResolver
		legacy             bool
		sendMeta           bool
		rejectBeforeStream bool
		expectedError      error
	}{
		{name: "no registry does not allow downgrade"},
		{name: "short challenge", header: metadata.Pairs(streamChallengeHeader, "short")},
		{name: "duplicate challenge", header: metadata.Pairs(streamChallengeHeader, string(challenge), streamChallengeHeader, string(challenge))},
		{name: "valid challenge", header: metadata.Pairs(streamChallengeHeader, string(challenge)), sendMeta: true},
		{name: "registered modern receiver cannot downgrade", resolver: func(context.Context, NodeID) (ed25519.PublicKey, error) { return publicKey, nil }},
		{name: "registered legacy receiver", resolver: func(context.Context, NodeID) (ed25519.PublicKey, error) { return nil, nil }, legacy: true, sendMeta: true},
		{name: "registry failure cannot downgrade", resolver: func(context.Context, NodeID) (ed25519.PublicKey, error) {
			return nil, fmt.Errorf("registry unavailable")
		}, rejectBeforeStream: true},
		{name: "unknown receiver cannot downgrade", resolver: func(context.Context, NodeID) (ed25519.PublicKey, error) { return nil, fmt.Errorf("not registered") }, rejectBeforeStream: true},
		{name: "departed receiver is not an authentication error", resolver: func(context.Context, NodeID) (ed25519.PublicKey, error) { return nil, departedPeerErr }, rejectBeforeStream: true, expectedError: departedPeerErr},
		{name: "malformed registered key cannot downgrade", resolver: func(context.Context, NodeID) (ed25519.PublicKey, error) { return []byte("bad key"), nil }, rejectBeforeStream: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := *clientConfigForUnitTesting
			cfg.PrivateKey = privateKey
			if tc.resolver != nil {
				cfg.PeerPublicKeyResolver = func(ctx context.Context, id NodeID) (ed25519.PublicKey, error) {
					require.Equal(t, "receiver", id)
					return tc.resolver(ctx, id)
				}
			}
			client := NewGrpcMessageClient("victim", &cfg)
			stream := &challengeClientStream{mockSendMessageClient: newMockSendMessageClient(context.Background()), header: tc.header}
			grpcClient := &mockCDCPeerToPeerClient{}
			if !tc.rejectBeforeStream {
				grpcClient.On("SendMessage", mock.Anything, []grpc.CallOption(nil)).Return(stream, nil)
			}
			if tc.sendMeta {
				stream.On("Send", mock.Anything).Return(fmt.Errorf("stop after metadata")).Run(func(args mock.Arguments) {
					meta := args.Get(0).(*p2p.MessagePacket).Meta
					if tc.legacy {
						require.Empty(t, meta.Signature)
						return
					}
					cfg := *defaultServerConfig4Testing
					cfg.PeerPublicKeyResolver = func(context.Context, NodeID) (ed25519.PublicKey, error) { return publicKey, nil }
					require.NoError(t, NewMessageServer("receiver", &cfg).verifyStreamIdentity(
						context.Background(), args.Get(0).(*p2p.MessagePacket).Meta, challenge))
				})
			}
			err := client.launchStream(context.Background(), grpcClient, &p2p.StreamMeta{SenderId: "victim", ReceiverId: "receiver", Epoch: 1})
			require.Error(t, err)
			if tc.expectedError != nil {
				require.ErrorIs(t, err, tc.expectedError)
			}
			if tc.sendMeta {
				require.ErrorContains(t, err, "stop after metadata")
			} else {
				stream.AssertNotCalled(t, "Send", mock.Anything)
			}
			if tc.rejectBeforeStream {
				grpcClient.AssertNotCalled(t, "SendMessage", mock.Anything, mock.Anything)
			}
			expectedHeaderCalls := 1
			if tc.legacy || tc.rejectBeforeStream {
				expectedHeaderCalls = 0
			}
			require.Equal(t, expectedHeaderCalls, stream.headerCalls)
		})
	}
}

func TestLegacyPeerRequiresSignatureAfterUpgrade(t *testing.T) {
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	var registeredKey ed25519.PublicKey
	cfg := *defaultServerConfig4Testing
	cfg.PeerPublicKeyResolver = func(context.Context, NodeID) (ed25519.PublicKey, error) { return registeredKey, nil }
	server := NewMessageServer("receiver", &cfg)
	meta := &p2p.StreamMeta{SenderId: "sender", ReceiverId: "receiver", Epoch: 1}
	challenge := make([]byte, streamChallengeSize)
	_, err = rand.Read(challenge)
	require.NoError(t, err)
	require.NoError(t, server.verifyStreamIdentity(context.Background(), meta, challenge))

	registeredKey = publicKey
	require.Equal(t, codes.Unauthenticated, status.Code(server.verifyStreamIdentity(context.Background(), meta, challenge)))
	require.NoError(t, signStreamMeta(meta, challenge, privateKey))
	require.NoError(t, server.verifyStreamIdentity(context.Background(), meta, challenge))
}

func TestLegacyClientToNewServer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	server, newClient, closer := newServerForTesting(t, "receiver")
	server.config.PeerPublicKeyResolver = func(_ context.Context, id NodeID) (ed25519.PublicKey, error) {
		if id != "legacy" {
			return nil, fmt.Errorf("unknown capture")
		}
		return nil, nil
	}
	server.authenticateStream = server.verifyStreamIdentity
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = server.Run(ctx, nil) }()
	defer func() { cancel(); wg.Wait(); closer() }()
	delivered := make(chan int64, 1)
	mustAddHandler(ctx, t, server, "topic", &testTopicContent{}, func(sender string, value interface{}) error {
		require.Equal(t, "legacy", sender)
		delivered <- value.(*testTopicContent).Index
		return nil
	})
	client, closeClient := newClient()
	defer closeClient()
	stream, err := client.SendMessage(ctx)
	require.NoError(t, err)
	// This is the old handshake: send unsigned metadata without reading headers.
	require.NoError(t, stream.Send(&p2p.MessagePacket{Meta: &p2p.StreamMeta{
		SenderId: "legacy", ReceiverId: "receiver", Epoch: 1,
	}}))
	content, err := json.Marshal(&testTopicContent{Index: 1})
	require.NoError(t, err)
	require.NoError(t, stream.Send(&p2p.MessagePacket{Entries: []*p2p.MessageEntry{{
		Topic: "topic", Sequence: 1, Content: content,
	}}}))
	response, err := stream.Recv()
	require.NoError(t, err)
	require.Len(t, response.Ack, 1)
	require.Equal(t, "topic", response.Ack[0].Topic)
	require.EqualValues(t, 1, response.Ack[0].LastSeq)
	select {
	case index := <-delivered:
		require.EqualValues(t, 1, index)
	case <-ctx.Done():
		t.Fatal("legacy peer could not deliver a message during a rolling upgrade")
	}
}

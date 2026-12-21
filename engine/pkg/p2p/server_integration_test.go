// Copyright 2022 PingCAP, Inc.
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

package p2p_test

import (
	"context"
	"fmt"
	"math"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/phayes/freeport"
	"github.com/pingcap/tiflow/engine/internal/pkg/peeridentity"
	metaMock "github.com/pingcap/tiflow/engine/pkg/meta/mock"
	"github.com/pingcap/tiflow/engine/pkg/p2p"
	"github.com/pingcap/tiflow/pkg/errors"
	protocol "github.com/pingcap/tiflow/proto/p2p"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func makeListenerForServerTests(t *testing.T) (l net.Listener, addr string) {
	port := freeport.GetPort()
	addr = fmt.Sprintf("127.0.0.1:%d", port)
	l, err := net.Listen("tcp", addr)
	require.NoError(t, err)
	return
}

type msgContent struct{}

func TestMessageRPCServiceBasics(t *testing.T) {
	for _, dependent := range []bool{false, true} {
		t.Run(fmt.Sprintf("dependent=%t", dependent), func(t *testing.T) {
			testMessageRPCService(t, dependent)
		})
	}
}

func testMessageRPCService(t *testing.T, dependent bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	l, addr := makeListenerForServerTests(t)
	store := metaMock.NewMetaMock()
	lookup := func(_ context.Context, nodeID p2p.NodeID) (string, error) {
		switch nodeID {
		case "test-node-1":
			return addr, nil
		case "test-client-1":
			return "client:8300", nil
		case "legacy-client":
			return "legacy:8300", nil
		default:
			return "", errors.New("engine node is not registered")
		}
	}
	serverIdentity, err := peeridentity.New(ctx, store, addr, lookup)
	require.NoError(t, err)
	require.NoError(t, serverIdentity.Bind(ctx, "test-node-1"))
	clientIdentity, err := peeridentity.New(ctx, store, "client:8300", lookup)
	require.NoError(t, err)
	require.NoError(t, clientIdentity.Bind(ctx, "test-client-1"))

	var service *p2p.MessageRPCService
	var externalServer *grpc.Server
	var wg sync.WaitGroup
	if dependent {
		externalServer = grpc.NewServer()
		service, err = p2p.NewDependentMessageRPCService("test-node-1", nil, externalServer, serverIdentity.ServerOption())
		require.NoError(t, err)
		wg.Add(1)
		go func() { defer wg.Done(); _ = externalServer.Serve(l) }()
	} else {
		service, err = p2p.NewMessageRPCService("test-node-1", nil, serverIdentity.ServerOption())
		require.NoError(t, err)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		if dependent {
			_ = service.Serve(ctx, nil)
		} else {
			_ = service.Serve(ctx, l)
		}
	}()
	defer func() {
		cancel()
		if externalServer != nil {
			externalServer.Stop()
			_ = l.Close()
		}
		wg.Wait()
	}()

	var called atomic.Bool
	ok, err := service.MakeHandlerManager().RegisterHandler(ctx, "test-topic-1", &msgContent{}, func(sender p2p.NodeID, value p2p.MessageValue) error {
		require.Equal(t, "test-client-1", sender)
		require.IsType(t, &msgContent{}, value)
		require.False(t, called.Swap(true))
		return nil
	})
	require.NoError(t, err)
	require.True(t, ok)

	// Neither an unregistered ID nor an unsigned registered ID may poison the
	// peer table before the legitimate signed sender connects.
	rpcConn, err := grpc.DialContext(ctx, addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer rpcConn.Close()
	for _, sender := range []string{"unknown-engine-node", "test-client-1"} {
		stream, err := protocol.NewCDCPeerToPeerClient(rpcConn).SendMessage(ctx)
		require.NoError(t, err)
		require.NoError(t, stream.Send(&protocol.MessagePacket{Meta: &protocol.StreamMeta{
			SenderId: sender, ReceiverId: "test-node-1", Epoch: math.MaxInt64,
		}}))
		_, err = stream.Recv()
		require.Equal(t, codes.Unauthenticated, status.Code(err))
	}
	legacyDelivered := make(chan struct{}, 1)
	ok, err = service.MakeHandlerManager().RegisterHandler(ctx, "legacy-topic", &msgContent{}, func(sender p2p.NodeID, _ p2p.MessageValue) error {
		require.Equal(t, "legacy-client", sender)
		legacyDelivered <- struct{}{}
		return nil
	})
	require.NoError(t, err)
	require.True(t, ok)
	legacyStream, err := protocol.NewCDCPeerToPeerClient(rpcConn).SendMessage(ctx)
	require.NoError(t, err)
	require.NoError(t, legacyStream.Send(&protocol.MessagePacket{Meta: &protocol.StreamMeta{
		SenderId: "legacy-client", ReceiverId: "test-node-1", Epoch: 1,
	}}))
	require.NoError(t, legacyStream.Send(&protocol.MessagePacket{Entries: []*protocol.MessageEntry{{
		Topic: "legacy-topic", Sequence: 1, Content: []byte(`{}`),
	}}}))
	legacyAck, err := legacyStream.Recv()
	require.NoError(t, err)
	require.Len(t, legacyAck.Ack, 1)
	require.EqualValues(t, 1, legacyAck.Ack[0].LastSeq)
	select {
	case <-legacyDelivered:
	case <-ctx.Done():
		t.Fatal("registered legacy engine sender could not deliver a message")
	}

	router := p2p.NewMessageRouter("test-client-1", "client:8300", clientIdentity.ClientOption())
	defer router.Close()
	router.AddPeer("test-node-1", addr)
	require.NoError(t, p2p.NewMessageSender(router).SendToNodeB(ctx, "test-node-1", "test-topic-1", &msgContent{}))
	require.Eventually(t, called.Load, 5*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		seq, ok := router.GetClient("test-node-1").CurrentAck("test-topic-1")
		return ok && seq == 1
	}, time.Second, 10*time.Millisecond)
}

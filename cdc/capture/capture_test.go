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

package capture

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/errors"
	"github.com/pingcap/tiflow/cdc/model"
	mock_owner "github.com/pingcap/tiflow/cdc/owner/mock"
	mock_processor "github.com/pingcap/tiflow/cdc/processor/mock"
	"github.com/pingcap/tiflow/cdc/vars"
	"github.com/pingcap/tiflow/pkg/config"
	cerror "github.com/pingcap/tiflow/pkg/errors"
	"github.com/pingcap/tiflow/pkg/etcd"
	mock_etcd "github.com/pingcap/tiflow/pkg/etcd/mock"
	"github.com/pingcap/tiflow/pkg/migrate"
	"github.com/pingcap/tiflow/pkg/p2p"
	"github.com/pingcap/tiflow/pkg/security"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/client/pkg/v3/logutil"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func TestReset(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	// init etcd mocker
	clientURL, etcdServer, err := etcd.SetupEmbedEtcd(t.TempDir())
	require.Nil(t, err)
	logConfig := logutil.DefaultZapLoggerConfig
	logConfig.Level = zap.NewAtomicLevelAt(zapcore.DebugLevel)
	etcdCli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{clientURL.String()},
		Context:     ctx,
		LogConfig:   &logConfig,
		DialTimeout: 3 * time.Second,
	})
	require.NoError(t, err)

	client, err := etcd.NewCDCEtcdClient(ctx, etcdCli, etcd.DefaultCDCClusterID)
	require.Nil(t, err)
	// Close the client before the test function exits to prevent possible
	// ctx leaks.
	// Ref: https://github.com/grpc/grpc-go/blob/master/stream.go#L229
	defer client.Close()

	cp := NewCapture4Test(nil)
	cp.EtcdClient = client

	// simulate network isolation scenarios
	etcdServer.Close()
	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		_, err = cp.reset(ctx)
		require.Regexp(t, ".*context canceled.*", err)
		wg.Done()
	}()
	time.Sleep(100 * time.Millisecond)
	info, err := cp.Info()
	require.Nil(t, err)
	require.NotNil(t, info)
	cancel()
	wg.Wait()
}

type mockEtcdClient struct {
	etcd.CDCEtcdClient
	clientv3.Lease
	called chan struct{}
}

func (m *mockEtcdClient) GetEtcdClient() *etcd.Client {
	cli := &clientv3.Client{Lease: m}
	return etcd.Wrap(cli, map[string]prometheus.Counter{})
}

func (m *mockEtcdClient) Grant(_ context.Context, _ int64) (*clientv3.LeaseGrantResponse, error) {
	select {
	case m.called <- struct{}{}:
	default:
	}
	return nil, context.DeadlineExceeded
}

func TestRetryInternalContextDeadlineExceeded(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	called := make(chan struct{}, 2)
	cp := NewCapture4Test(nil)
	// In the current implementation, the first RPC is grant.
	// the mock client always retry DeadlineExceeded for the RPC.
	cp.EtcdClient = &mockEtcdClient{called: called}

	errCh := make(chan error, 1)
	go func() {
		errCh <- cp.Run(ctx)
	}()
	time.Sleep(100 * time.Millisecond)
	// Waiting for Grant to be called.
	<-called
	time.Sleep(100 * time.Millisecond)
	// Make sure it retrys
	<-called

	// Do not retry context canceled.
	cancel()
	select {
	case err := <-errCh:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		require.Fail(t, "timeout")
	}
}

func TestInfo(t *testing.T) {
	cp := NewCapture4Test(nil)
	cp.info = nil
	require.NotPanics(t, func() { cp.Info() })
}

func TestDrainCaptureBySignal(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mm := mock_processor.NewMockManager(ctrl)
	me := mock_etcd.NewMockCDCEtcdClient(ctrl)
	cp := &captureImpl{
		info: &model.CaptureInfo{
			ID:            "capture-for-test",
			AdvertiseAddr: "127.0.0.1", Version: "test",
		},
		processorManager: mm,
		config:           config.GetDefaultServerConfig(),
		EtcdClient:       me,
	}
	require.Equal(t, model.LivenessCaptureAlive, cp.Liveness())

	done := cp.Drain()
	select {
	case <-done:
		require.Equal(t, model.LivenessCaptureStopping, cp.Liveness())
	case <-time.After(time.Second):
		require.Fail(t, "timeout")
	}
}

func TestDrainWaitsOwnerResign(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	mo := mock_owner.NewMockOwner(ctrl)
	mm := mock_processor.NewMockManager(ctrl)
	me := mock_etcd.NewMockCDCEtcdClient(ctrl)
	cp := &captureImpl{
		EtcdClient: me,
		info: &model.CaptureInfo{
			ID:            "capture-for-test",
			AdvertiseAddr: "127.0.0.1", Version: "test",
		},
		processorManager: mm,
		owner:            mo,
		config:           config.GetDefaultServerConfig(),
	}
	require.Equal(t, model.LivenessCaptureAlive, cp.Liveness())

	mo.EXPECT().AsyncStop().Do(func() {}).AnyTimes()

	done := cp.Drain()
	select {
	case <-time.After(3 * time.Second):
		require.Fail(t, "timeout")
	case <-done:
		require.Equal(t, model.LivenessCaptureStopping, cp.Liveness())
	}
}

type mockElection struct {
	campaignRequestCh chan struct{}
	campaignGrantCh   chan struct{}

	campaignFlag, resignFlag bool
}

func (e *mockElection) campaign(ctx context.Context, key string) error {
	e.campaignRequestCh <- struct{}{}
	<-e.campaignGrantCh
	e.campaignFlag = true
	return nil
}

func (e *mockElection) resign(ctx context.Context) error {
	e.resignFlag = true
	return nil
}

func TestCampaignLiveness(t *testing.T) {
	t.Parallel()

	me := &mockElection{
		campaignRequestCh: make(chan struct{}, 1),
		campaignGrantCh:   make(chan struct{}, 1),
	}
	cp := &captureImpl{
		config:   config.GetDefaultServerConfig(),
		info:     &model.CaptureInfo{ID: "test"},
		election: me,
	}
	globalVars := vars.NewGlobalVars4Test()
	ctx := context.Background()
	cp.liveness.Store(model.LivenessCaptureStopping)
	err := cp.campaignOwner(ctx, globalVars)
	require.Nil(t, err)
	require.False(t, me.campaignFlag)

	// Force set alive.
	cp.liveness = model.LivenessCaptureAlive
	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		defer wg.Done()
		// Grant campaign
		g := <-me.campaignRequestCh
		// Set liveness to stopping
		cp.liveness.Store(model.LivenessCaptureStopping)
		me.campaignGrantCh <- g
	}()
	err = cp.campaignOwner(ctx, globalVars)
	require.Nil(t, err)
	require.True(t, me.campaignFlag)
	require.True(t, me.resignFlag)

	wg.Wait()
}

func TestIsFatalInitError(t *testing.T) {
	t.Parallel()

	tsoErr := errors.New("rpc error: code = Unknown desc = [PD:tso:ErrGenerateTimestamp]generate timestamp failed, requested pd is not leader of cluster")
	require.False(t, isFatalInitError(tsoErr))
	require.False(t, isFatalInitError(cerror.WrapError(cerror.ErrNewStore, tsoErr)))
	require.False(t, isFatalInitError(cerror.ErrReachMaxTry.Wrap(tsoErr)))
	require.False(t, isFatalInitError(cerror.WrapError(cerror.ErrPDEtcdAPIError, tsoErr)))
	require.False(t, isFatalInitError(cerror.WrapError(cerror.ErrCaptureRegister, tsoErr)))

	require.True(t, isFatalInitError(cerror.ErrVersionIncompatible.GenWithStackByArgs("test")))
	require.True(t, isFatalInitError(cerror.ErrReachMaxTry.Wrap(cerror.ErrVersionIncompatible.GenWithStackByArgs("test"))))
	require.True(t, isFatalInitError(cerror.WrapError(cerror.ErrToTLSConfigFailed, os.ErrNotExist)))
	require.True(t, isFatalInitError(cerror.ErrInvalidServerOption.GenWithStack("invalid")))
	require.True(t, isFatalInitError(cerror.WrapError(cerror.ErrNewSemVersion, errors.New("bad semver"))))
}

type stubLeaseEtcdClient struct {
	etcd.CDCEtcdClient
	clientv3.Lease
	cli    *clientv3.Client
	calls  atomic.Int64
	errFn  func() error
	called chan struct{}
}

func newStubLeaseEtcdClient(t *testing.T, called chan struct{}, errFn func() error) *stubLeaseEtcdClient {
	t.Helper()
	cli, err := clientv3.New(clientv3.Config{
		Endpoints: []string{"127.0.0.1:0"},
		Context:   t.Context(),
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = cli.Close()
	})
	stub := &stubLeaseEtcdClient{
		cli:    cli,
		called: called,
		errFn:  errFn,
	}
	cli.Lease = stub
	return stub
}

func (m *stubLeaseEtcdClient) GetEtcdClient() *etcd.Client {
	return etcd.Wrap(m.cli, map[string]prometheus.Counter{})
}

func (m *stubLeaseEtcdClient) Grant(_ context.Context, _ int64) (*clientv3.LeaseGrantResponse, error) {
	return &clientv3.LeaseGrantResponse{ID: 1}, nil
}

func (m *stubLeaseEtcdClient) KeepAlive(_ context.Context, _ clientv3.LeaseID) (<-chan *clientv3.LeaseKeepAliveResponse, error) {
	m.calls.Add(1)
	if m.called != nil {
		select {
		case m.called <- struct{}{}:
		default:
		}
	}
	return nil, m.errFn()
}

func (m *stubLeaseEtcdClient) Close() error {
	return nil
}

func TestRunRetriesResetTransientError(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	called := make(chan struct{}, 2)
	cp := NewCapture4Test(nil)
	cp.EtcdClient = newStubLeaseEtcdClient(t, called, func() error {
		return cerror.ErrReachMaxTry.Wrap(
			errors.New("rpc error: code = Unknown desc = [PD:tso:ErrGenerateTimestamp]generate timestamp failed, requested pd is not leader of cluster"),
		)
	})

	errCh := make(chan error, 1)
	go func() {
		errCh <- cp.Run(ctx)
	}()

	<-called
	<-called
	cancel()

	select {
	case err := <-errCh:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		require.Fail(t, "timeout waiting for capture Run to exit")
	}
}

func TestRunExitsOnFatalInitError(t *testing.T) {
	t.Parallel()

	stub := newStubLeaseEtcdClient(t, nil, func() error {
		return cerror.ErrVersionIncompatible.GenWithStackByArgs("incompatible")
	})
	cp := NewCapture4Test(nil)
	cp.EtcdClient = stub

	err := cp.Run(t.Context())
	require.Error(t, err)
	require.True(t, cerror.ErrVersionIncompatible.Equal(err))
	require.Equal(t, int64(1), stub.calls.Load())
}

func TestResetClosesSessionOnUpstreamFailure(t *testing.T) {
	clientURL, etcdServer, err := etcd.SetupEmbedEtcd(t.TempDir())
	require.NoError(t, err)
	defer etcdServer.Close()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	logConfig := logutil.DefaultZapLoggerConfig
	logConfig.Level = zap.NewAtomicLevelAt(zapcore.DebugLevel)
	etcdCli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{clientURL.String()},
		Context:     ctx,
		LogConfig:   &logConfig,
		DialTimeout: 3 * time.Second,
	})
	require.NoError(t, err)
	client, err := etcd.NewCDCEtcdClient(ctx, etcdCli, etcd.DefaultCDCClusterID)
	require.NoError(t, err)
	defer client.Close()

	cfg := config.GetDefaultServerConfig()
	cfg.Security = &security.Credential{
		CAPath: "/nonexistent/ca.pem",
	}
	cp := &captureImpl{
		config:      cfg,
		EtcdClient:  client,
		grpcService: p2p.NewServerWrapper(cfg.Debug.Messages.ToMessageServerConfig()),
		migrator:    &migrate.NoOpMigrator{},
	}

	_, err = cp.reset(ctx)
	require.Error(t, err)
	require.True(t, isFatalInitError(err))
	require.Nil(t, cp.upstreamManager)
	require.Nil(t, cp.session)
}

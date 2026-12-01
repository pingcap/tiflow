// Copyright 2021 PingCAP, Inc.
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

package cdc

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/golang/mock/gomock"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"
	"github.com/pingcap/tiflow/cdc/capture"
	mock_capture "github.com/pingcap/tiflow/cdc/capture/mock"
	"github.com/pingcap/tiflow/pkg/config"
	"github.com/pingcap/tiflow/pkg/upstream"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
)

type testCase struct {
	url    string
	method string
}

func (a *testCase) String() string {
	return fmt.Sprintf("%s:%s", a.method, a.url)
}

func TestPProfPath(t *testing.T) {
	router := gin.New()
	RegisterRoutes(router, capture.NewCapture4Test(nil), nil)

	apis := []*testCase{
		{"/debug/pprof/", http.MethodGet},
		{"/debug/pprof/cmdline", http.MethodGet},
		{"/debug/pprof/symbol", http.MethodGet},
		// these two apis make will make ut slow
		//{"/debug/pprof/profile", http.MethodGet},
		//{"/debug/pprof/trace", http.MethodGet},
		{"/debug/pprof/threadcreate", http.MethodGet},
		{"/debug/pprof/allocs", http.MethodGet},
		{"/debug/pprof/block", http.MethodGet},
		{"/debug/pprof/goroutine?debug=1", http.MethodGet},
		{"/debug/pprof/mutex?debug=1", http.MethodGet},
	}
	for _, api := range apis {
		w := httptest.NewRecorder()
		req, _ := http.NewRequestWithContext(context.Background(), api.method, api.url, nil)
		router.ServeHTTP(w, req)
		require.Equal(t, 200, w.Code, api.String())
	}
}

func TestLogLevelAuthentication(t *testing.T) {
	originalConfig := config.GetGlobalServerConfig()
	originalLevel := log.GetLevel()
	t.Cleanup(func() {
		config.StoreGlobalServerConfig(originalConfig)
		log.SetLevel(originalLevel)
	})

	routes := []struct {
		path string
		body string
	}{
		{"/admin/log", `"debug"`},
		{"/api/v1/log", `{"log_level":"debug"}`},
		{"/api/v2/log", `{"log_level":"debug"}`},
	}
	cases := []struct {
		name         string
		authRequired bool
		username     string
		upstreamDown bool
		status       int
	}{
		{name: "authentication disabled", status: http.StatusOK},
		{name: "missing credentials", authRequired: true, status: http.StatusUnauthorized},
		{name: "disallowed user", authRequired: true, username: "other", status: http.StatusUnauthorized},
		{name: "upstream unavailable", authRequired: true, upstreamDown: true, status: http.StatusInternalServerError},
	}
	for _, route := range routes {
		for _, tc := range cases {
			t.Run(route.path+"/"+tc.name, func(t *testing.T) {
				cfg := originalConfig.Clone()
				cfg.Security.ClientUserRequired = tc.authRequired
				cfg.Security.ClientAllowedUser = []string{"ticdc"}
				config.StoreGlobalServerConfig(cfg)
				log.SetLevel(zapcore.InfoLevel)

				cp := mock_capture.NewMockCapture(gomock.NewController(t))
				cp.EXPECT().IsReady().Return(true).AnyTimes()
				if tc.authRequired {
					manager := upstream.NewManager4Test(nil)
					if tc.upstreamDown {
						manager = upstream.NewManager(context.Background(), upstream.CaptureTopologyCfg{})
						t.Cleanup(manager.Close)
					}
					cp.EXPECT().GetUpstreamManager().Return(manager, nil)
				}
				router := gin.New()
				RegisterRoutes(router, cp, nil)
				req := httptest.NewRequest(http.MethodPost, route.path, bytes.NewBufferString(route.body))
				if tc.username != "" {
					req.SetBasicAuth(tc.username, "test-password")
				}
				w := httptest.NewRecorder()
				router.ServeHTTP(w, req)

				require.Equal(t, tc.status, w.Code, w.Body.String())
				if tc.status == http.StatusOK {
					require.Equal(t, zapcore.DebugLevel, log.GetLevel())
				} else {
					require.Equal(t, zapcore.InfoLevel, log.GetLevel())
				}
			})
		}
	}
}

func TestHandleFailpoint(t *testing.T) {
	router := gin.New()
	RegisterRoutes(router, capture.NewCapture4Test(nil), nil)
	fp := "github.com/pingcap/tiflow/cdc/TestHandleFailpoint"
	uri := fmt.Sprintf("/debug/fail/%s", fp)
	body := bytes.NewReader([]byte("return(true)"))
	req, err := http.NewRequestWithContext(context.Background(), "PUT", uri, body)
	require.Nil(t, err)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	require.True(t, w.Code >= 200 && w.Code <= 300)

	failpointHit := false
	failpoint.Inject("TestHandleFailpoint", func() {
		failpointHit = true
	})
	require.True(t, failpointHit)

	req, err = http.NewRequestWithContext(context.Background(), "DELETE", uri, body)
	require.Nil(t, err)
	w = httptest.NewRecorder()
	router.ServeHTTP(w, req)
	require.True(t, w.Code >= 200 && w.Code <= 300)

	failpointHit = false
	failpoint.Inject("TestHandleFailpoint", func() {
		failpointHit = true
	})
	require.False(t, failpointHit)
}

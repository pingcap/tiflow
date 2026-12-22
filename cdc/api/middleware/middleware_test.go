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

package middleware

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/pingcap/tiflow/cdc/capture"
	"github.com/pingcap/tiflow/pkg/config"
	"github.com/stretchr/testify/require"
)

type testCaptureInfoProvider struct {
	capture.Capture
	ready bool
}

func (c *testCaptureInfoProvider) IsReady() bool {
	return c.ready
}

func TestCheckServerReadyMiddleware(t *testing.T) {
	capture := &testCaptureInfoProvider{ready: false}
	router := gin.New()
	router.Use(CheckServerReadyMiddleware(capture))
	router.Use(LogMiddleware())
	router.Use(ErrorHandleMiddleware())
	router.GET("/test", func(c *gin.Context) {
		c.Status(http.StatusOK)
	})

	w := httptest.NewRecorder()
	req, err := http.NewRequestWithContext(context.Background(),
		"GET", "/test", nil)
	require.Nil(t, err)
	router.ServeHTTP(w, req)
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	capture.ready = true
	w = httptest.NewRecorder()
	req, err = http.NewRequestWithContext(context.Background(),
		"GET", "/test", nil)
	require.Nil(t, err)
	router.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code)
}

type testUserVerifier struct {
	t     *testing.T
	calls int
}

func (v *testUserVerifier) VerifyTiDBUser(_ context.Context, username, password string) error {
	v.calls++
	require.NotEmpty(v.t, username)
	if password != "correct-password" {
		return errors.New("invalid password")
	}
	return nil
}

func TestAuthenticateMiddleware(t *testing.T) {
	originalConfig := config.GetGlobalServerConfig()
	t.Cleanup(func() { config.StoreGlobalServerConfig(originalConfig) })
	cases := []struct {
		name         string
		method       string
		username     string
		password     string
		authDisabled bool
		upstreamDown bool
		status       int
		verifyCalls  int
	}{
		{name: "missing credentials", status: http.StatusUnauthorized},
		{name: "empty username", password: "correct-password", status: http.StatusUnauthorized},
		{name: "unlisted user", username: "unlisted", password: "correct-password", status: http.StatusUnauthorized},
		{name: "wrong password", username: "allowed", password: "wrong", status: http.StatusUnauthorized, verifyCalls: 1},
		{name: "allowed GET", method: http.MethodGet, username: "allowed", password: "correct-password", status: http.StatusNoContent, verifyCalls: 1},
		{name: "allowed POST", method: http.MethodPost, username: "allowed", password: "correct-password", status: http.StatusNoContent, verifyCalls: 1},
		{name: "allowed PUT", method: http.MethodPut, username: "allowed", password: "correct-password", status: http.StatusNoContent, verifyCalls: 1},
		{name: "allowed DELETE", method: http.MethodDelete, username: "allowed", password: "correct-password", status: http.StatusNoContent, verifyCalls: 1},
		{name: "second allowed user", username: "second", password: "correct-password", status: http.StatusNoContent, verifyCalls: 1},
		{name: "upstream unavailable", username: "allowed", password: "correct-password", upstreamDown: true, status: http.StatusInternalServerError},
		{name: "authentication disabled", authDisabled: true, status: http.StatusNoContent},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := originalConfig.Clone()
			cfg.Security.ClientUserRequired = !tc.authDisabled
			cfg.Security.ClientAllowedUser = []string{"", "allowed", "second"}
			config.StoreGlobalServerConfig(cfg)
			verifier := &testUserVerifier{t: t}
			getVerifierCalls := 0
			getVerifier := func() (tidbUserVerifier, error) {
				getVerifierCalls++
				if tc.upstreamDown {
					return nil, errors.New("upstream unavailable")
				}
				return verifier, nil
			}
			router := gin.New()
			router.Use(ErrorHandleMiddleware(), authenticateMiddleware(getVerifier))
			handled := false
			router.Any("/test", func(c *gin.Context) {
				handled = true
				c.Status(http.StatusNoContent)
			})
			method := tc.method
			if method == "" {
				method = http.MethodPost
			}
			req := httptest.NewRequestWithContext(t.Context(), method, "/test", nil)
			if tc.username != "" || tc.password != "" {
				req.SetBasicAuth(tc.username, tc.password)
			}
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
			require.Equal(t, tc.status, w.Code, w.Body.String())
			require.Equal(t, tc.status == http.StatusNoContent, handled)
			require.Equal(t, tc.verifyCalls, verifier.calls)
			if tc.authDisabled || tc.username == "" && tc.password == "" {
				require.Zero(t, getVerifierCalls)
			} else {
				require.Equal(t, 1, getVerifierCalls)
			}
		})
	}
}

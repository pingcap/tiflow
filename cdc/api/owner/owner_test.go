// Copyright 2020 PingCAP, Inc.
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

package owner

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/golang/mock/gomock"
	"github.com/pingcap/tiflow/cdc/api"
	mock_capture "github.com/pingcap/tiflow/cdc/capture/mock"
	"github.com/pingcap/tiflow/cdc/model"
	mock_owner "github.com/pingcap/tiflow/cdc/owner/mock"
	"github.com/pingcap/tiflow/pkg/httputil"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/client/v3/concurrency"
)

func TestHTTPStatus(t *testing.T) {
	t.Parallel()
	router := gin.New()
	RegisterOwnerAPIRoutes(router, nil)
	ts := httptest.NewServer(router)
	defer ts.Close()

	addr := ts.URL
	testReisgnOwner(t, addr)
	testHandleChangefeedAdmin(t, addr)
	testHandleRebalance(t, addr)
	testHandleMoveTable(t, addr)
	testHandleChangefeedQuery(t, addr)
}

func testReisgnOwner(t *testing.T, addr string) {
	uri := fmt.Sprintf("%s/capture/owner/resign", addr)
	testRequestNonOwnerFailed(t, uri)
}

func testHandleChangefeedAdmin(t *testing.T, addr string) {
	uri := fmt.Sprintf("%s/capture/owner/admin", addr)
	testRequestNonOwnerFailed(t, uri)
}

func TestChangefeedAdminRejectsInvalidJobType(t *testing.T) {
	t.Parallel()
	for _, typ := range []string{
		"", "invalid", "0", "4", "5", "100", "-1",
		"4294967297", "4294967298", "4294967299",
		"9223372036854775807", "-9223372036854775808", "9223372036854775808",
	} {
		t.Run(typ, func(t *testing.T) {
			t.Parallel()
			// Invalid input must be rejected before looking up or enqueueing to the owner.
			cp := mock_capture.NewMockCapture(gomock.NewController(t))
			h := &ownerAPI{capture: cp}
			form := url.Values{
				api.OpVarAdminJob:     {typ},
				api.OpVarChangefeedID: {"test-changefeed"},
			}
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/capture/owner/admin", strings.NewReader(form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			w := httptest.NewRecorder()
			h.handleChangefeedAdmin(w, req)
			require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
			require.Contains(t, w.Body.String(), "invalid admin job type")
		})
	}
}

func TestChangefeedAdminAcceptsSupportedJobs(t *testing.T) {
	t.Parallel()
	for _, typ := range []model.AdminJobType{model.AdminStop, model.AdminResume, model.AdminRemove} {
		t.Run(typ.String(), func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			cp := mock_capture.NewMockCapture(ctrl)
			o := mock_owner.NewMockOwner(ctrl)
			cp.EXPECT().GetOwner().Return(o, nil)
			o.EXPECT().EnqueueJob(model.AdminJob{
				CfID: model.DefaultChangeFeedID("test-changefeed"),
				Type: typ,
			}, gomock.Any()).Do(func(_ model.AdminJob, done chan<- error) { close(done) })
			form := url.Values{
				api.OpVarAdminJob:     {strconv.Itoa(int(typ))},
				api.OpVarChangefeedID: {"test-changefeed"},
			}
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/capture/owner/admin", strings.NewReader(form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			w := httptest.NewRecorder()
			(&ownerAPI{capture: cp}).handleChangefeedAdmin(w, req)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			require.JSONEq(t, `{"status":true,"message":""}`, w.Body.String())
		})
	}
}

func testHandleRebalance(t *testing.T, addr string) {
	uri := fmt.Sprintf("%s/capture/owner/rebalance_trigger", addr)
	testRequestNonOwnerFailed(t, uri)
}

func testHandleMoveTable(t *testing.T, addr string) {
	uri := fmt.Sprintf("%s/capture/owner/move_table", addr)
	testRequestNonOwnerFailed(t, uri)
}

func testHandleChangefeedQuery(t *testing.T, addr string) {
	uri := fmt.Sprintf("%s/capture/owner/changefeed/query", addr)
	testRequestNonOwnerFailed(t, uri)
}

func testRequestNonOwnerFailed(t *testing.T, uri string) {
	cli, err := httputil.NewClient(nil)
	require.Nil(t, err)
	resp, err := cli.PostForm(context.Background(), uri, url.Values{})
	require.Nil(t, err)
	data, err := io.ReadAll(resp.Body)
	require.Nil(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.Equal(t, concurrency.ErrElectionNotLeader.Error(), string(data))
}

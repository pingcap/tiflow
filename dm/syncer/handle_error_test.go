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

package syncer

import (
	"context"
	"fmt"
	"testing"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/pingcap/tiflow/dm/pb"
	"github.com/pingcap/tiflow/dm/pkg/binlog"
	"github.com/pingcap/tiflow/dm/pkg/conn"
	"github.com/pingcap/tiflow/dm/syncer/binlogstream"
	"github.com/pingcap/tiflow/dm/syncer/dbconn"
	"github.com/stretchr/testify/require"
)

func TestHandleError(t *testing.T) {
	t.Parallel()

	var (
		cfg    = genDefaultSubTaskConfig4Test()
		syncer = NewSyncer(cfg, nil, nil)
		task   = "test"
		ctx    = context.Background()
		cases  = []struct {
			req    *pb.HandleWorkerErrorRequest
			errMsg string
		}{
			{
				req:    &pb.HandleWorkerErrorRequest{Op: pb.ErrorOp_Replace, Task: task, BinlogPos: "", Sqls: []string{""}},
				errMsg: fmt.Sprintf("source '%s' has no error", syncer.cfg.SourceID),
			},
			{
				req:    &pb.HandleWorkerErrorRequest{Op: pb.ErrorOp_Replace, Task: task, BinlogPos: "wrong_binlog_pos", Sqls: []string{""}},
				errMsg: ".*invalid --binlog-pos .* in handle-error operation.*",
			},
			{
				req:    &pb.HandleWorkerErrorRequest{Op: pb.ErrorOp_Replace, Task: task, BinlogPos: "mysql-bin.000001:2345", Sqls: []string{"wrong_sql"}},
				errMsg: ".* sql wrong_sql: .*",
			},
			{
				req:    &pb.HandleWorkerErrorRequest{Op: pb.ErrorOp_Replace, Task: task, BinlogPos: "mysql-bin.000001:2345", Sqls: []string{"alter table tb add column a int;"}},
				errMsg: ".*without schema name not valid.*",
			},
			{
				// UNLOCK TABLES is an ast.DDLNode without any TableName, so
				// FetchDDLTables returns an empty slice and tables[0] used to panic.
				req:    &pb.HandleWorkerErrorRequest{Op: pb.ErrorOp_Replace, Task: task, BinlogPos: "mysql-bin.000001:2345", Sqls: []string{"unlock tables"}},
				errMsg: ".*injected DDL has no table.*",
			},
			{
				req:    &pb.HandleWorkerErrorRequest{Op: pb.ErrorOp_Replace, Task: task, BinlogPos: "mysql-bin.000001:2345", Sqls: []string{"insert into db.tb values(1,2);"}},
				errMsg: ".*only support replace or inject with DDL currently.*",
			},
			{
				req:    &pb.HandleWorkerErrorRequest{Op: pb.ErrorOp_Replace, Task: task, BinlogPos: "mysql-bin.000001:2345", Sqls: []string{"alter table db.tb add column a int;"}},
				errMsg: "",
			},
			{
				req:    &pb.HandleWorkerErrorRequest{Op: pb.ErrorOp_Inject, Task: task, BinlogPos: "", Sqls: []string{""}},
				errMsg: fmt.Sprintf("source '%s' has no error", syncer.cfg.SourceID),
			},
			{
				req:    &pb.HandleWorkerErrorRequest{Op: pb.ErrorOp_Inject, Task: task, BinlogPos: "wrong_binlog_pos", Sqls: []string{""}},
				errMsg: ".*invalid --binlog-pos .* in handle-error operation.*",
			},
			{
				req:    &pb.HandleWorkerErrorRequest{Op: pb.ErrorOp_Inject, Task: task, BinlogPos: "mysql-bin.000001:2345", Sqls: []string{"wrong_sql"}},
				errMsg: ".* sql wrong_sql: .*",
			},
			{
				req:    &pb.HandleWorkerErrorRequest{Op: pb.ErrorOp_Inject, Task: task, BinlogPos: "mysql-bin.000001:2345", Sqls: []string{"alter table db.tb add column a int;"}},
				errMsg: "",
			},
			{
				req:    &pb.HandleWorkerErrorRequest{Op: pb.ErrorOp_Skip, Task: task, BinlogPos: "mysql-bin.000001:2345", Sqls: []string{}},
				errMsg: "",
			},
			{
				req:    &pb.HandleWorkerErrorRequest{Op: pb.ErrorOp_List, Task: task, BinlogPos: "mysql-bin.000001:2344", Sqls: []string{}},
				errMsg: "",
			},
		}
	)
	mockDB, err := conn.MockDefaultDBProvider()
	require.NoError(t, err)
	upstreamDB, err := conn.GetUpstreamDB(&cfg.From) // used to get parser
	require.NoError(t, err)
	syncer.fromDB = &dbconn.UpStreamConn{BaseDB: upstreamDB}
	syncer.streamerController = binlogstream.NewStreamerController4Test(nil, nil)

	for _, cs := range cases {
		commandsJSON, err := syncer.HandleError(ctx, cs.req)
		if cs.req.Op == pb.ErrorOp_List {
			require.Equal(t, "[{\"op\":1,\"task\":\"test\",\"binlogPos\":\"(mysql-bin.000001, 2345)\"}]", commandsJSON)
		}
		if len(cs.errMsg) == 0 {
			require.NoError(t, err)
		} else {
			require.Error(t, err)
			require.Regexp(t, cs.errMsg, err.Error())
		}
	}
	require.NoError(t, mockDB.ExpectationsWereMet())
}

func TestHandleErrorSkipWithoutBinlogPos(t *testing.T) {
	t.Parallel()

	cfg := genDefaultSubTaskConfig4Test()
	syncer := NewSyncer(cfg, nil, nil)
	syncer.streamerController = binlogstream.NewStreamerController4Test(nil, nil)

	failedLocation := binlog.Location{Position: mysql.Position{Name: "mysql-bin.000001", Pos: 2345}}
	syncer.setErrLocation(&failedLocation, &failedLocation, false)

	_, err := syncer.HandleError(context.Background(), &pb.HandleWorkerErrorRequest{
		Op:   pb.ErrorOp_Skip,
		Task: "test",
	})
	require.NoError(t, err)

	commands := syncer.streamerController.ListEqualAndAfter(failedLocation.Position.String())
	require.Len(t, commands, 1)
	require.Equal(t, pb.ErrorOp_Skip, commands[0].Op)
	require.Equal(t, failedLocation.Position.String(), commands[0].BinlogPos)

	for _, op := range []pb.ErrorOp{pb.ErrorOp_List, pb.ErrorOp_Revert} {
		_, err = syncer.HandleError(context.Background(), &pb.HandleWorkerErrorRequest{
			Op:   op,
			Task: "test",
		})
		require.EqualError(t, err, "only support to handle ddl error currently, see https://docs.pingcap.com/tidb-data-migration/stable/error-handling for other errors")
	}
}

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
	"strings"
	"testing"

	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/util/filter"
	"github.com/pingcap/tiflow/dm/pb"
	"github.com/pingcap/tiflow/dm/pkg/binlog"
	"github.com/pingcap/tiflow/dm/pkg/conn"
	tcontext "github.com/pingcap/tiflow/dm/pkg/context"
	"github.com/pingcap/tiflow/dm/syncer/binlogstream"
	"github.com/pingcap/tiflow/dm/syncer/dbconn"
	"github.com/pingcap/tiflow/dm/syncer/metrics"
	bf "github.com/pingcap/tiflow/pkg/binlog-filter"
	"github.com/stretchr/testify/require"
)

type realNameOnlinePlugin struct {
	mockOnlinePlugin
}

func (realNameOnlinePlugin) RealName(table string) string {
	return strings.TrimSuffix(strings.TrimPrefix(table, "_"), "_gho")
}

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
	for _, sql := range []string{
		"DROP DATABASE db",
		"CREATE USER 'u'@'localhost'",
		"ALTER USER 'u'@'localhost' IDENTIFIED BY 'test'",
		"GRANT ALL ON db.* TO 'u'@'localhost'",
		"ALTER TABLE MySQL.user ADD COLUMN x INT",
		"RENAME TABLE allowed.t1 TO mysql.t2",
		"RENAME TABLE allowed.t1 TO t2",
	} {
		_, err := syncer.genEvents(ctx, []string{sql})
		require.Error(t, err, sql)
	}

	syncer.baList, err = filter.New(true, &filter.Rules{
		DoTables: []*filter.Table{{Schema: "allowed", Name: "t1"}},
	})
	require.NoError(t, err)
	for _, sql := range []string{
		"ALTER TABLE disallowed.t1 ADD COLUMN x INT",
		"ALTER TABLE allowed.t2 ADD COLUMN x INT",
		"RENAME TABLE allowed.t1 TO disallowed.t2",
	} {
		_, err := syncer.genEvents(ctx, []string{sql})
		require.ErrorContains(t, err, "block-allow list", sql)
	}
	const sql = "alter table allowed.t1 add column x int; /* original */"
	sqls := []string{sql}
	events, err := syncer.genEvents(ctx, sqls)
	require.NoError(t, err)
	require.Equal(t, sql, sqls[0])
	require.Len(t, events, 1)
	require.Equal(t, replication.QUERY_EVENT, events[0].Header.EventType)
	query := events[0].Event.(*replication.QueryEvent)
	require.Equal(t, "allowed", string(query.Schema))
	require.Equal(t, "ALTER TABLE `allowed`.`t1` ADD COLUMN `x` INT", string(query.Query))

	// Escaped backslashes must survive restore and preserve the default value on replay.
	backslashSQL := "ALTER TABLE allowed.t1 ADD COLUMN s VARCHAR(32) DEFAULT 'tail\\\\\\\\'"
	events, err = syncer.genEvents(ctx, []string{backslashSQL})
	require.NoError(t, err)
	require.Len(t, events, 1)
	restoredBackslash := string(events[0].Event.(*replication.QueryEvent).Query)
	require.Equal(t, "ALTER TABLE `allowed`.`t1` ADD COLUMN `s` VARCHAR(32) DEFAULT 'tail\\\\\\\\'", restoredBackslash)
	_, err = parser.New().ParseOneStmt(restoredBackslash, "", "")
	require.NoError(t, err, restoredBackslash)

	// Online-DDL shadow tables should map to their real table name for baList checks
	// while keeping the original shadow table name in the restored event.
	syncer.onlineDDL = realNameOnlinePlugin{}
	events, err = syncer.genEvents(ctx, []string{"ALTER TABLE allowed._t1_gho ADD COLUMN y INT"})
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Equal(t, "ALTER TABLE `allowed`.`_t1_gho` ADD COLUMN `y` INT", string(events[0].Event.(*replication.QueryEvent).Query))
	_, err = syncer.genEvents(ctx, []string{"ALTER TABLE allowed._t2_gho ADD COLUMN y INT"})
	require.ErrorContains(t, err, "block-allow list")

	// Unquoted sql-pattern ignore rules still match the submitted SQL via ec.filterSQL
	// even though the injected QueryEvent carries the AST-restored backquoted SQL.
	submittedSQL := "alter table allowed.t1 add column aaa int"
	events, err = syncer.genEvents(ctx, []string{submittedSQL})
	require.NoError(t, err)
	restoredSQL := string(events[0].Event.(*replication.QueryEvent).Query)
	require.Equal(t, "ALTER TABLE `allowed`.`t1` ADD COLUMN `aaa` INT", restoredSQL)
	stmt, err := parser.New().ParseOneStmt(restoredSQL, "", "")
	require.NoError(t, err)
	binlogFilter, err := bf.NewBinlogEvent(false, []*bf.BinlogEventRule{{
		SchemaPattern: "allowed",
		TablePattern:  "t1",
		SQLPattern:    []string{"alter table .* add column aaa int"},
		Action:        bf.Ignore,
	}})
	require.NoError(t, err)
	ddlWorker := &DDLWorker{
		baList:       syncer.baList,
		binlogFilter: binlogFilter,
		logger:       syncer.tctx.L(),
		trackDDL:     func(string, *ddlInfo, *eventContext) error { return nil },
		saveTablePoint: func(*filter.Table, binlog.Location) {
		},
	}
	qec := &queryEventContext{
		eventContext: &eventContext{filterSQL: submittedSQL},
		originSQL:    restoredSQL,
	}
	info := &ddlInfo{
		originDDL:    restoredSQL,
		stmtCache:    stmt,
		sourceTables: []*filter.Table{{Schema: "allowed", Name: "t1"}},
	}
	skipReason, _, err := ddlWorker.skipQueryEvent(qec, info)
	require.NoError(t, err)
	require.Equal(t, skipReasonBinlogFilter, skipReason)
	require.NoError(t, mockDB.ExpectationsWereMet())
}

func TestHandleErrorDeferredSQLFilter(t *testing.T) {
	t.Parallel()

	const submitted = "\t ALTER TABLE db.t ADD CONSTRAINT fk FOREIGN KEY (x) REFERENCES db.p (x) \r\n"
	const restored = "ALTER TABLE `db`.`t` ADD CONSTRAINT `fk` FOREIGN KEY (`x`) REFERENCES `db`.`p` (`x`)"
	tctx := tcontext.Background()
	controller := binlogstream.NewStreamerController4Test(nil, &MockStreamer{events: []*replication.BinlogEvent{{
		Header: &replication.EventHeader{EventType: replication.QUERY_EVENT, LogPos: 104, EventSize: 100},
		Event:  &replication.QueryEvent{Query: []byte("BEGIN")},
	}}})
	req := &pb.HandleWorkerErrorRequest{Op: pb.ErrorOp_Inject, BinlogPos: "(, 4)", Sqls: []string{submitted}}
	require.NoError(t, controller.Set(req, []*replication.BinlogEvent{{
		Header: &replication.EventHeader{EventType: replication.QUERY_EVENT},
		Event:  &replication.QueryEvent{Schema: []byte("db"), Query: []byte(restored)},
	}}))
	ev, op, err := controller.GetEvent(tctx)
	require.NoError(t, err)
	require.Equal(t, pb.ErrorOp_Inject, op)
	require.Equal(t, submitted, controller.LastOriginSQL())

	binlogFilter, err := bf.NewBinlogEvent(false, []*bf.BinlogEventRule{{
		SchemaPattern: "*",
		SQLPattern:    []string{`^ ALTER TABLE db\.t ADD CONSTRAINT .* \z`},
		Action:        bf.Ignore,
	}})
	require.NoError(t, err)
	skipped := false
	worker := &DDLWorker{
		logger:                  tctx.L(),
		metricsProxies:          metrics.DefaultMetricsProxies.CacheForOneTask(t.Name(), "worker", "source"),
		foreignKeyChecksEnabled: true,
		binlogFilter:            binlogFilter,
		recordSkipSQLsLocation: func(*eventContext) error {
			skipped = true
			return nil
		},
	}
	query := ev.Event.(*replication.QueryEvent)
	ec := eventContext{tctx: tctx, header: ev.Header}
	require.ErrorContains(t, worker.HandleQueryEvent(query, ec, string(query.Query)), "foreign_key_checks=1")
	require.False(t, skipped)

	// The deferred filter must trim control characters but keep both spaces.
	ec.filterSQL = controller.LastOriginSQL()
	require.NoError(t, worker.HandleQueryEvent(query, ec, string(query.Query)))
	require.True(t, skipped)
}

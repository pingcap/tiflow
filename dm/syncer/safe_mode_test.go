// Copyright 2022 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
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
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	pmysql "github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/util/filter"
	"github.com/pingcap/tiflow/dm/config"
	"github.com/pingcap/tiflow/dm/pb"
	"github.com/pingcap/tiflow/dm/pkg/binlog"
	"github.com/pingcap/tiflow/dm/pkg/binlog/event"
	"github.com/pingcap/tiflow/dm/pkg/conn"
	tcontext "github.com/pingcap/tiflow/dm/pkg/context"
	"github.com/pingcap/tiflow/dm/pkg/cputil"
	"github.com/pingcap/tiflow/dm/pkg/gtid"
	"github.com/pingcap/tiflow/dm/pkg/ha"
	"github.com/pingcap/tiflow/dm/pkg/log"
	"github.com/pingcap/tiflow/dm/pkg/retry"
	"github.com/pingcap/tiflow/dm/pkg/schema"
	"github.com/pingcap/tiflow/dm/pkg/utils"
	"github.com/pingcap/tiflow/dm/syncer/binlogstream"
	"github.com/pingcap/tiflow/dm/syncer/dbconn"
	"github.com/pingcap/tiflow/dm/syncer/metrics"
	mode "github.com/pingcap/tiflow/dm/syncer/safe-mode"
	"github.com/pingcap/tiflow/pkg/sqlmodel"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/tests/v3/integration"
	"go.uber.org/zap"
)

type mockCheckpointForSafeMode struct {
	CheckPoint

	safeModeExitPoint        *binlog.Location
	flushedSafeModeExitPoint int
	globalPoint              binlog.Location
	tablePoint               map[string]map[string]binlog.Location
}

func (c *mockCheckpointForSafeMode) SafeModeExitPoint() *binlog.Location {
	return c.safeModeExitPoint
}

func (c *mockCheckpointForSafeMode) SaveSafeModeExitPoint(point *binlog.Location) {
	c.safeModeExitPoint = point
}

func (c *mockCheckpointForSafeMode) FlushSafeModeExitPoint(*tcontext.Context) error {
	c.flushedSafeModeExitPoint++
	return nil
}

func (c *mockCheckpointForSafeMode) GlobalPoint() binlog.Location {
	return c.globalPoint
}

func (c *mockCheckpointForSafeMode) TablePoint() map[string]map[string]binlog.Location {
	return c.tablePoint
}

func TestEnableSafeModeInitializationPhase(t *testing.T) {
	integration.BeforeTestExternal(t)
	mockCluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	defer mockCluster.Terminate(t)
	etcdTestCli := mockCluster.RandClient()

	require.NoError(t, log.InitLogger(&log.Config{Level: "debug"}))
	l := log.With(zap.String("unit test", "TestEnableSafeModeInitializationPhase"))
	s := &Syncer{
		tctx:     tcontext.Background().WithLogger(l),
		safeMode: mode.NewSafeMode(), cli: etcdTestCli,
		cfg: &config.SubTaskConfig{
			Name: "test", SourceID: "test",
			SyncerConfig: config.SyncerConfig{
				CheckpointFlushInterval: 1,
			},
			Flavor: mysql.MySQLFlavor,
		},
	}

	// test enable by task cliArgs (disable is tested in it test)
	duration, err := time.ParseDuration("2s")
	require.NoError(t, err)
	s.cfg.SafeMode = true // task cliArgs take precedence over persistent safe mode
	s.cliArgs = &config.TaskCliArgs{SafeModeDuration: duration.String()}
	s.enableSafeModeInitializationPhase(s.tctx)
	require.True(t, s.safeMode.Enable())
	s.Lock()
	require.Nil(t, s.exitSafeModeTS) // not meet the first binlog
	firstBinlogTS := int64(1)
	require.NoError(t, s.initSafeModeExitTS(firstBinlogTS))
	require.NotNil(t, s.exitSafeModeTS) // not meet the first binlog
	require.Equal(t, int64(3), *s.exitSafeModeTS)
	require.Equal(t, firstBinlogTS, *s.firstMeetBinlogTS)
	s.Unlock()
	require.NoError(t, s.checkAndExitSafeModeByBinlogTS(s.tctx, *s.exitSafeModeTS)) // not exit when binlog TS == exit TS
	require.True(t, s.safeMode.Enable())
	require.NoError(t, s.checkAndExitSafeModeByBinlogTS(s.tctx, *s.exitSafeModeTS+int64(1))) // exit when binlog TS > exit TS
	require.False(t, s.safeMode.Enable())
	s.Lock()
	require.Nil(t, s.exitSafeModeTS)
	require.Equal(t, "", s.cliArgs.SafeModeDuration)
	s.Unlock()

	// test enable by config
	s.cliArgs = nil
	s.cfg.SafeMode = true
	s.cfg.SafeModeDuration = "0s" // test safeMode's priority higher than SafeModeDuration's
	mockCheckpoint := &mockCheckpointForSafeMode{}
	mockCheckpoint.globalPoint = binlog.Location{}
	mockCheckpoint.tablePoint = make(map[string]map[string]binlog.Location)
	s.checkpoint = mockCheckpoint
	s.enableSafeModeInitializationPhase(s.tctx)
	require.True(t, s.safeMode.Enable())

	// test enable by SafeModeExitPoint (disable is tested in it test)
	s.cfg.SafeMode = false
	s.cfg.SafeModeDuration = ""
	mockCheckpoint.safeModeExitPoint = &binlog.Location{Position: mysql.Position{Name: "mysql-bin.000123", Pos: 123}}
	mockCheckpoint.globalPoint = binlog.Location{Position: mysql.Position{Name: "mysql-bin.000123", Pos: 120}}
	s.initInitExecutedLoc()
	s.enableSafeModeInitializationPhase(s.tctx)
	require.True(t, s.safeMode.Enable())

	// test enable by initPhaseSeconds
	s.checkpoint = &mockCheckpointForSafeMode{}
	s.enableSafeModeInitializationPhase(s.tctx)
	time.Sleep(time.Second) // wait for enableSafeModeInitializationPhase running
	require.True(t, s.safeMode.Enable())
	time.Sleep(time.Second * 2) // wait for enableSafeModeInitializationPhase exit
	require.False(t, s.safeMode.Enable())

	// test SafeModeDuration="3s"
	s = &Syncer{
		tctx:     tcontext.Background().WithLogger(l),
		safeMode: mode.NewSafeMode(), cli: etcdTestCli,
		cfg: &config.SubTaskConfig{
			Name: "test", SourceID: "test",
			SyncerConfig: config.SyncerConfig{
				CheckpointFlushInterval: 1,
				SafeModeDuration:        "3s",
			},
			Flavor: mysql.MySQLFlavor,
		},
		checkpoint: &mockCheckpointForSafeMode{},
	}
	s.enableSafeModeInitializationPhase(s.tctx)
	time.Sleep(time.Second * 2) // wait for enableSafeModeInitializationPhase running
	require.True(t, s.safeMode.Enable())
	time.Sleep(time.Second * 4) // wait for enableSafeModeInitializationPhase exit
	require.False(t, s.safeMode.Enable())
}

func TestEnableSafeModeByCliArgsWithExitPoint(t *testing.T) {
	integration.BeforeTestExternal(t)
	mockCluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	defer mockCluster.Terminate(t)
	etcdTestCli := mockCluster.RandClient()

	require.NoError(t, log.InitLogger(&log.Config{Level: "debug"}))
	l := log.With(zap.String("unit test", "TestEnableSafeModeByCliArgsWithExitPoint"))

	newSyncer := func(exitPos, globalPos uint32) (*Syncer, *mockCheckpointForSafeMode) {
		cp := &mockCheckpointForSafeMode{
			safeModeExitPoint: &binlog.Location{Position: mysql.Position{Name: "mysql-bin.000123", Pos: exitPos}},
			globalPoint:       binlog.Location{Position: mysql.Position{Name: "mysql-bin.000123", Pos: globalPos}},
			tablePoint:        make(map[string]map[string]binlog.Location),
		}
		s := &Syncer{
			tctx:       tcontext.Background().WithLogger(l),
			safeMode:   mode.NewSafeMode(),
			cli:        etcdTestCli,
			checkpoint: cp,
			cliArgs:    &config.TaskCliArgs{SafeModeDuration: "2s"},
			cfg: &config.SubTaskConfig{
				Name:     "test",
				SourceID: "test",
				SyncerConfig: config.SyncerConfig{
					CheckpointFlushInterval: 1,
					SafeModeDuration:        "0s",
				},
				Flavor: mysql.MySQLFlavor,
			},
		}
		return s, cp
	}

	t.Run("exitPoint equals beginLocation", func(t *testing.T) {
		s, cp := newSyncer(120, 120)
		s.enableSafeModeInitializationPhase(s.tctx)
		require.Nil(t, cp.SafeModeExitPoint())
		require.Equal(t, 1, cp.flushedSafeModeExitPoint)
		require.True(t, s.safeMode.Enable())

		require.NoError(t, s.initSafeModeExitTS(10))
		require.NoError(t, s.checkAndExitSafeModeByBinlogTS(s.tctx, 12))
		require.True(t, s.safeMode.Enable())
		require.NoError(t, s.checkAndExitSafeModeByBinlogTS(s.tctx, 13))
		require.False(t, s.safeMode.Enable())
		require.Equal(t, "", s.cliArgs.SafeModeDuration)
	})

	t.Run("exitPoint before beginLocation", func(t *testing.T) {
		s, cp := newSyncer(100, 120)
		s.enableSafeModeInitializationPhase(s.tctx)
		require.Nil(t, cp.SafeModeExitPoint())
		require.Equal(t, 1, cp.flushedSafeModeExitPoint)
		require.True(t, s.safeMode.Enable())

		require.NoError(t, s.initSafeModeExitTS(10))
		require.NoError(t, s.checkAndExitSafeModeByBinlogTS(s.tctx, 12))
		require.True(t, s.safeMode.Enable())
		require.NoError(t, s.checkAndExitSafeModeByBinlogTS(s.tctx, 13))
		require.False(t, s.safeMode.Enable())
		require.Equal(t, "", s.cliArgs.SafeModeDuration)
	})

	t.Run("exitPoint after beginLocation, exitPoint crossed first", func(t *testing.T) {
		s, cp := newSyncer(123, 120)
		s.enableSafeModeInitializationPhase(s.tctx)
		require.NotNil(t, cp.SafeModeExitPoint())
		require.Equal(t, 0, cp.flushedSafeModeExitPoint)
		require.True(t, s.safeMode.Enable())

		// Simulate main loop crossing SafeModeExitPoint.
		require.NoError(t, s.safeMode.Add(s.tctx, -1))
		require.True(t, s.safeMode.Enable())

		require.NoError(t, s.initSafeModeExitTS(10))
		require.NoError(t, s.checkAndExitSafeModeByBinlogTS(s.tctx, 13))
		require.False(t, s.safeMode.Enable())
		require.Equal(t, "", s.cliArgs.SafeModeDuration)
	})

	t.Run("exitPoint after beginLocation, cli duration expires first", func(t *testing.T) {
		s, cp := newSyncer(123, 120)
		s.enableSafeModeInitializationPhase(s.tctx)
		require.NotNil(t, cp.SafeModeExitPoint())
		require.Equal(t, 0, cp.flushedSafeModeExitPoint)
		require.True(t, s.safeMode.Enable())

		require.NoError(t, s.initSafeModeExitTS(10))
		require.NoError(t, s.checkAndExitSafeModeByBinlogTS(s.tctx, 13))
		require.True(t, s.safeMode.Enable())
		require.Equal(t, "", s.cliArgs.SafeModeDuration)

		// Simulate main loop crossing SafeModeExitPoint afterwards.
		require.NoError(t, s.safeMode.Add(s.tctx, -1))
		require.False(t, s.safeMode.Enable())
	})
}

func TestSyncerProcessCliSafeModeWithExitPoint(t *testing.T) {
	integration.BeforeTestExternal(t)
	mockCluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	defer mockCluster.Terminate(t)
	etcdTestCli := mockCluster.RandClient()

	require.NoError(t, log.InitLogger(&log.Config{Level: "debug"}))

	genEventsWithTS := func(t *testing.T, g *event.Generator, ts uint32, fn func() ([]*replication.BinlogEvent, error)) []*replication.BinlogEvent {
		t.Helper()
		evs, err := fn()
		require.NoError(t, err)
		for _, ev := range evs {
			ev.Header.Timestamp = ts
		}
		return evs
	}

	genDMLBatch := func(t *testing.T, g *event.Generator, ts uint32) []*replication.BinlogEvent {
		t.Helper()
		var out []*replication.BinlogEvent
		colTypes := []byte{mysql.MYSQL_TYPE_LONG, mysql.MYSQL_TYPE_STRING}
		for _, tc := range []struct {
			typ  replication.EventType
			rows [][]interface{}
		}{
			{replication.WRITE_ROWS_EVENTv2, [][]interface{}{{int32(1), "a"}}},
			{replication.DELETE_ROWS_EVENTv2, [][]interface{}{{int32(1), "a"}}},
			{replication.UPDATE_ROWS_EVENTv2, [][]interface{}{{int32(2), "b"}, {int32(1), "b"}}},
		} {
			evs, _, err := g.GenDMLEvents(tc.typ, []*event.DMLData{{
				TableID:    8,
				Schema:     "test_1",
				Table:      "t_1",
				ColumnType: colTypes,
				Rows:       tc.rows,
			}}, int64(ts))
			require.NoError(t, err)
			for _, ev := range evs {
				ev.Header.Timestamp = ts
			}
			out = append(out, evs...)
		}
		return out
	}

	runCase := func(t *testing.T, exitAtBegin bool) {
		t.Helper()
		testJobs.Lock()
		testJobs.jobs = testJobs.jobs[:0]
		testJobs.Unlock()

		cfg := genDefaultSubTaskConfig4Test()
		cfg.SourceID = "source_1"
		cfg.Name = "syncer_cli_safe_mode_ut"
		cfg.BAList = &filter.Rules{
			DoDBs:    []string{"test_1"},
			DoTables: []*filter.Table{{Schema: "test_1", Name: "t_1"}},
		}
		cfg.To.Session = map[string]string{
			"sql_mode":             "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_AUTO_CREATE_USER,NO_ENGINE_SUBSTITUTION",
			"tidb_skip_utf8_check": "0",
		}
		require.NoError(t, ha.PutTaskCliArgs(etcdTestCli, cfg.Name, []string{cfg.SourceID}, config.TaskCliArgs{
			SafeModeDuration: "10s",
		}))

		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		mockGetServerUnixTS(mock)

		dbConn, err := db.Conn(context.Background())
		require.NoError(t, err)
		checkPointDB, checkPointMock, err := sqlmock.New()
		require.NoError(t, err)
		defer checkPointDB.Close()
		checkPointDBConn, err := checkPointDB.Conn(context.Background())
		require.NoError(t, err)

		syncer := NewSyncer(cfg, etcdTestCli, nil)
		syncer.fromDB = &dbconn.UpStreamConn{BaseDB: conn.NewBaseDBForTest(db)}
		syncer.toDBConns = []*dbconn.DBConn{
			dbconn.NewDBConn(cfg, conn.NewBaseConnForTest(dbConn, &retry.FiniteRetryStrategy{})),
			dbconn.NewDBConn(cfg, conn.NewBaseConnForTest(dbConn, &retry.FiniteRetryStrategy{})),
		}
		syncer.ddlDBConn = dbconn.NewDBConn(cfg, conn.NewBaseConnForTest(dbConn, &retry.FiniteRetryStrategy{}))
		syncer.downstreamTrackConn = dbconn.NewDBConn(cfg, conn.NewBaseConnForTest(dbConn, &retry.FiniteRetryStrategy{}))
		mock.ExpectBegin()
		mock.ExpectExec(fmt.Sprintf("SET SESSION SQL_MODE = '%s'", pmysql.DefaultSQLMode)).WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectCommit()
		mock.ExpectQuery("SHOW CREATE TABLE " + "`test_1`.`t_1`").WillReturnRows(
			sqlmock.NewRows([]string{"Table", "Create Table"}).
				AddRow("t_1", "create table t_1(id int primary key, name varchar(24))"))

		syncer.schemaTracker, err = schema.NewTestTracker(context.Background(), cfg.Name, syncer.ddlDBConn, log.L())
		require.NoError(t, err)
		syncer.exprFilterGroup = NewExprFilterGroup(tcontext.Background(), utils.NewSessionCtx(nil), nil)
		require.NoError(t, syncer.genRouter())
		syncer.metricsProxies = metrics.DefaultMetricsProxies.CacheForOneTask("task", "worker", "source")

		checkPointMock.ExpectBegin()
		checkPointMock.ExpectExec(fmt.Sprintf("CREATE SCHEMA IF NOT EXISTS `%s`", cfg.MetaSchema)).WillReturnResult(sqlmock.NewResult(1, 1))
		checkPointMock.ExpectCommit()
		checkPointMock.ExpectBegin()
		checkPointMock.ExpectExec(fmt.Sprintf("CREATE TABLE IF NOT EXISTS `%s`.`%s`", cfg.MetaSchema, cputil.SyncerCheckpoint(cfg.Name))).WillReturnResult(sqlmock.NewResult(1, 1))
		checkPointMock.ExpectCommit()
		syncer.checkpoint.(*RemoteCheckPoint).dbConn = dbconn.NewDBConn(cfg, conn.NewBaseConnForTest(checkPointDBConn, &retry.FiniteRetryStrategy{}))
		syncer.checkpointFlushWorker = &checkpointFlushWorker{
			input:              nil,
			cp:                 syncer.checkpoint,
			execError:          &syncer.execError,
			afterFlushFn:       syncer.afterFlushCheckpoint,
			updateJobMetricsFn: func(bool, string, *job) {},
		}
		require.NoError(t, syncer.checkpoint.(*RemoteCheckPoint).prepare(tcontext.Background()))
		syncer.checkpoint.(*RemoteCheckPoint).globalPointSaveTime = time.Now()
		syncer.reset()

		prevGSet, err := gtid.ParserGTID(cfg.Flavor, "3ccc475b-2343-11e7-be21-6c0b84d59f30:1-14")
		require.NoError(t, err)
		latestGSet, err := gtid.ParserGTID(cfg.Flavor, "3ccc475b-2343-11e7-be21-6c0b84d59f30:14")
		require.NoError(t, err)
		g, err := event.NewGenerator(cfg.Flavor, cfg.ServerID, 0, latestGSet, prevGSet, 0)
		require.NoError(t, err)

		var generatedEvents []*replication.BinlogEvent
		events1 := append(
			genEventsWithTS(t, g, 1000, func() ([]*replication.BinlogEvent, error) {
				evs, _, genErr := g.GenCreateDatabaseEvents("test_1")
				return evs, genErr
			}),
			genEventsWithTS(t, g, 1000, func() ([]*replication.BinlogEvent, error) {
				evs, _, genErr := g.GenCreateTableEvents("test_1", "create table test_1.t_1(id int primary key, name varchar(24))")
				return evs, genErr
			})...,
		)
		events1 = append(events1, genDMLBatch(t, g, 1000)...)

		var expectJobs []*expectJob
		expectJobs = append(expectJobs,
			&expectJob{flush, nil, nil},
			&expectJob{ddl, []string{"CREATE DATABASE IF NOT EXISTS `test_1`"}, nil},
			&expectJob{flush, nil, nil},
			&expectJob{ddl, []string{"CREATE TABLE IF NOT EXISTS `test_1`.`t_1` (`id` INT PRIMARY KEY,`name` VARCHAR(24))"}, nil},
			&expectJob{dml, []string{"REPLACE INTO `test_1`.`t_1` (`id`,`name`) VALUES (?,?)"}, [][]interface{}{{int64(1), "a"}}},
			&expectJob{dml, []string{"DELETE FROM `test_1`.`t_1` WHERE `id` = ? LIMIT 1"}, [][]interface{}{{int64(1)}}},
			&expectJob{dml, []string{"DELETE FROM `test_1`.`t_1` WHERE `id` = ? LIMIT 1", "REPLACE INTO `test_1`.`t_1` (`id`,`name`) VALUES (?,?)"}, [][]interface{}{{int64(2)}, {int64(1), "b"}}},
		)

		if exitAtBegin {
			exitLoc := binlog.MustZeroLocation(mysql.MySQLFlavor)
			syncer.checkpoint.SaveSafeModeExitPoint(&exitLoc)
			generatedEvents = append(events1, genDMLBatch(t, g, 1015)...)
		} else {
			exitLoc := binlog.MustZeroLocation(mysql.MySQLFlavor)
			exitLoc.Position.Pos = events1[len(events1)-1].Header.LogPos
			syncer.checkpoint.SaveSafeModeExitPoint(&exitLoc)
			events2 := genDMLBatch(t, g, 1005)
			events3 := genDMLBatch(t, g, 1015)
			generatedEvents = append(append(events1, events2...), events3...)
			// events2 crosses SafeModeExitPoint while ts=1005 <= exitSafeModeTS=1010, so safe-mode stays ON.
			expectJobs = append(expectJobs,
				&expectJob{dml, []string{"REPLACE INTO `test_1`.`t_1` (`id`,`name`) VALUES (?,?)"}, [][]interface{}{{int64(1), "a"}}},
				&expectJob{dml, []string{"DELETE FROM `test_1`.`t_1` WHERE `id` = ? LIMIT 1"}, [][]interface{}{{int64(1)}}},
				&expectJob{dml, []string{"DELETE FROM `test_1`.`t_1` WHERE `id` = ? LIMIT 1", "REPLACE INTO `test_1`.`t_1` (`id`,`name`) VALUES (?,?)"}, [][]interface{}{{int64(2)}, {int64(1), "b"}}},
			)
		}
		expectJobs = append(expectJobs,
			&expectJob{dml, []string{"INSERT INTO `test_1`.`t_1` (`id`,`name`) VALUES (?,?)"}, [][]interface{}{{int64(1), "a"}}},
			&expectJob{dml, []string{"DELETE FROM `test_1`.`t_1` WHERE `id` = ? LIMIT 1"}, [][]interface{}{{int64(1)}}},
			&expectJob{dml, []string{"UPDATE `test_1`.`t_1` SET `id` = ?, `name` = ? WHERE `id` = ? LIMIT 1"}, [][]interface{}{{int64(1), "b", int64(2)}}},
			&expectJob{flush, nil, nil},
		)

		mockStreamerProducer := &MockStreamProducer{generatedEvents}
		mockStreamer, err := mockStreamerProducer.GenerateStreamFrom(binlog.MustZeroLocation(mysql.MySQLFlavor))
		require.NoError(t, err)
		syncer.streamerController = binlogstream.NewStreamerController4Test(mockStreamerProducer, mockStreamer)
		syncer.checkpointFlushWorker = &checkpointFlushWorker{
			input:              make(chan *checkpointFlushTask, 16),
			cp:                 syncer.checkpoint,
			execError:          &syncer.execError,
			afterFlushFn:       syncer.afterFlushCheckpoint,
			updateJobMetricsFn: func(bool, string, *job) {},
		}
		syncer.handleJobFunc = syncer.addJobToMemory
		syncer.ddlWorker = NewDDLWorker(&syncer.tctx.Logger, syncer)

		checkPointMock.ExpectBegin()
		checkPointMock.ExpectExec(".*INSERT INTO .* VALUES.* ON DUPLICATE KEY UPDATE.*").WillReturnResult(sqlmock.NewResult(0, 1))
		checkPointMock.ExpectCommit()

		ctx, cancel := context.WithCancel(context.Background())
		resultCh := make(chan pb.ProcessResult, 4)
		errCh := make(chan error, 4)
		go syncer.Process(ctx, resultCh)
		go func() {
			for r := range resultCh {
				for _, e := range r.Errors {
					errCh <- fmt.Errorf("process error: %s", e.String())
				}
			}
		}()

		executeSQLAndWait(len(expectJobs))
		syncer.mockFinishJob(expectJobs)

		cancel()
		syncer.Close()
		require.True(t, syncer.isClosed())
		require.Empty(t, errCh)

		testJobs.Lock()
		jobs := append([]*job(nil), testJobs.jobs...)
		testJobs.jobs = testJobs.jobs[:0]
		testJobs.Unlock()

		require.Len(t, jobs, len(expectJobs))
		for i, ej := range expectJobs {
			require.Equal(t, ej.tp, jobs[i].tp)
			switch ej.tp {
			case ddl:
				require.Equal(t, ej.sqlInJob, jobs[i].ddls)
			case dml:
				if !jobs[i].safeMode {
					sqlStr, args := jobs[i].dml.GenSQL(defaultDMLType[jobs[i].dml.Type()])
					require.Equal(t, ej.sqlInJob, []string{sqlStr})
					require.Equal(t, ej.args, [][]interface{}{args})
					continue
				}
				switch jobs[i].dml.Type() {
				case sqlmodel.RowChangeInsert:
					sqlStr, args := jobs[i].dml.GenSQL(sqlmodel.DMLReplace)
					require.Equal(t, ej.sqlInJob, []string{sqlStr})
					require.Equal(t, ej.args, [][]interface{}{args})
				case sqlmodel.RowChangeUpdate:
					sqlStr, args := jobs[i].dml.GenSQL(sqlmodel.DMLDelete)
					sqlStr2, args2 := jobs[i].dml.GenSQL(sqlmodel.DMLReplace)
					require.Equal(t, ej.sqlInJob, []string{sqlStr, sqlStr2})
					require.Equal(t, ej.args, [][]interface{}{args, args2})
				case sqlmodel.RowChangeDelete:
					sqlStr, args := jobs[i].dml.GenSQL(sqlmodel.DMLDelete)
					require.Equal(t, ej.sqlInJob, []string{sqlStr})
					require.Equal(t, ej.args, [][]interface{}{args})
				}
			}
		}
		require.Equal(t, "", syncer.cliArgs.SafeModeDuration)
		require.NoError(t, mock.ExpectationsWereMet())
		require.NoError(t, checkPointMock.ExpectationsWereMet())
	}

	t.Run("exitPoint after beginLocation", func(t *testing.T) {
		runCase(t, false)
	})
	t.Run("exitPoint equals beginLocation", func(t *testing.T) {
		runCase(t, true)
	})
}

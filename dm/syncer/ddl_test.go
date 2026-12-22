// Copyright 2019 PingCAP, Inc.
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
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/pingcap/check"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	pmysql "github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/util/filter"
	regexprrouter "github.com/pingcap/tidb/pkg/util/regexpr-router"
	router "github.com/pingcap/tidb/pkg/util/table-router"
	"github.com/pingcap/tiflow/dm/config"
	"github.com/pingcap/tiflow/dm/config/dbconfig"
	"github.com/pingcap/tiflow/dm/pkg/binlog"
	"github.com/pingcap/tiflow/dm/pkg/conn"
	tcontext "github.com/pingcap/tiflow/dm/pkg/context"
	"github.com/pingcap/tiflow/dm/pkg/log"
	parserpkg "github.com/pingcap/tiflow/dm/pkg/parser"
	"github.com/pingcap/tiflow/dm/pkg/terror"
	"github.com/pingcap/tiflow/dm/syncer/metrics"
	onlineddl "github.com/pingcap/tiflow/dm/syncer/online-ddl-tools"
	bf "github.com/pingcap/tiflow/pkg/binlog-filter"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

var _ = check.Suite(&testDDLSuite{})

type testDDLSuite struct{}

func (s *testDDLSuite) newSubTaskCfg(dbCfg dbconfig.DBConfig) *config.SubTaskConfig {
	return &config.SubTaskConfig{
		From:             dbCfg,
		To:               dbCfg,
		ServerID:         101,
		MetaSchema:       "test",
		Name:             "syncer_ut",
		Mode:             config.ModeIncrement,
		Flavor:           "mysql",
		ShadowTableRules: []string{config.DefaultShadowTableRules},
		TrashTableRules:  []string{config.DefaultTrashTableRules},
	}
}

func (s *testDDLSuite) TestAnsiQuotes(c *check.C) {
	ansiQuotesCases := []string{
		"create database `test`",
		"create table `test`.`test`(id int)",
		"create table `test`.\"test\" (id int)",
		"create table \"test\".`test` (id int)",
		"create table \"test\".\"test\"",
		"create table test.test (\"id\" int)",
		"insert into test.test (\"id\") values('a')",
	}

	db, mock, err := sqlmock.New()
	mock.ExpectQuery("SHOW VARIABLES LIKE").
		WillReturnRows(sqlmock.NewRows([]string{"Variable_name", "Value"}).
			AddRow("sql_mode", "ANSI_QUOTES"))
	c.Assert(err, check.IsNil)

	parser, err := conn.GetParser(tcontext.Background(), conn.NewBaseDBForTest(db))
	c.Assert(err, check.IsNil)

	for _, sql := range ansiQuotesCases {
		_, err = parser.ParseOneStmt(sql, "", "")
		c.Assert(err, check.IsNil)
	}
}

func (s *testDDLSuite) TestDDLWithDashComments(c *check.C) {
	sql := `--
-- this is a comment.
--
CREATE TABLE test.test_table_with_c (id int);
`
	parser := parser.New()
	_, err := parserpkg.Parse(parser, sql, "", "")
	c.Assert(err, check.IsNil)
}

func (s *testDDLSuite) TestCommentQuote(c *check.C) {
	sql := "ALTER TABLE schemadb.ep_edu_course_message_auto_reply MODIFY answer JSON COMMENT '回复的内容-格式为list，有两个字段：\"answerType\"：//''发送客服消息类型：1-文本消息，2-图片，3-图文链接''；  answer：回复内容';"
	expectedSQL := "ALTER TABLE `schemadb`.`ep_edu_course_message_auto_reply` MODIFY COLUMN `answer` JSON COMMENT '回复的内容-格式为list，有两个字段：\"answerType\"：//''发送客服消息类型：1-文本消息，2-图片，3-图文链接''；  answer：回复内容'"

	tctx := tcontext.Background().WithLogger(log.With(zap.String("test", "TestCommentQuote")))
	testEC := &eventContext{
		tctx: tctx,
	}
	qec := &queryEventContext{
		eventContext: testEC,
		ddlSchema:    "schemadb",
		originSQL:    sql,
		p:            parser.New(),
	}
	stmt, err := parseOneStmt(qec)
	c.Assert(err, check.IsNil)

	qec.splitDDLs, err = parserpkg.SplitDDL(stmt, qec.ddlSchema)
	c.Assert(err, check.IsNil)

	syncer := NewSyncer(&config.SubTaskConfig{Flavor: mysql.MySQLFlavor}, nil, nil)
	syncer.tctx = tctx
	c.Assert(syncer.genRouter(), check.IsNil)

	ddlWorker := NewDDLWorker(&tctx.Logger, syncer)
	for _, sql := range qec.splitDDLs {
		sqls, err := ddlWorker.processOneDDL(qec, sql)
		c.Assert(err, check.IsNil)
		qec.appliedDDLs = append(qec.appliedDDLs, sqls...)
	}
	c.Assert(len(qec.appliedDDLs), check.Equals, 1)
	c.Assert(qec.appliedDDLs[0], check.Equals, expectedSQL)
}

func (s *testDDLSuite) TestResolveDDLSQL(c *check.C) {
	// duplicate with pkg/parser
	sqls := []string{
		"create schema `s1`",
		"create schema if not exists `s1`",
		"drop schema `s1`",
		"drop schema if exists `s1`",
		"drop table `s1`.`t1`",
		"drop table `s1`.`t1`, `s2`.`t2`",
		"drop table `s1`.`t1`, `s2`.`t2`, `xx`",
		"create table `s1`.`t1` (id int)",
		"create table `s1`.`t1` (`id` int) engine=InnoDB start transaction",
		"create table `t1` (id int)",
		"create table `t1` like `t2`",
		"create table `s1`.`t1` like `t2`",
		"create table `s1`.`t1` like `s1`.`t2`",
		"create table `t1` like `xx`.`t2`",
		"truncate table `t1`",
		"truncate table `s1`.`t1`",
		"rename table `s1`.`t1` to `s2`.`t2`",
		"rename table `t1` to `t2`, `s1`.`t1` to `s1`.`t2`",
		"drop index i1 on `s1`.`t1`",
		"drop index i1 on `t1`",
		"create index i1 on `t1`(`c1`)",
		"create index i1 on `s1`.`t1`(`c1`)",
		"alter table `t1` add column c1 int, drop column c2",
		"alter table `s1`.`t1` add column c1 int, rename to `t2`, drop column c2",
		"alter table `s1`.`t1` add column c1 int, rename to `xx`.`t2`, drop column c2",
	}

	expectedSQLs := [][]string{
		{"CREATE DATABASE IF NOT EXISTS `s1`"},
		{"CREATE DATABASE IF NOT EXISTS `s1`"},
		{"DROP DATABASE IF EXISTS `s1`"},
		{"DROP DATABASE IF EXISTS `s1`"},
		{"DROP TABLE IF EXISTS `s1`.`t1`"},
		{"DROP TABLE IF EXISTS `s1`.`t1`"},
		{"DROP TABLE IF EXISTS `s1`.`t1`"},
		{"CREATE TABLE IF NOT EXISTS `s1`.`t1` (`id` INT)"},
		{"CREATE TABLE IF NOT EXISTS `s1`.`t1` (`id` INT) ENGINE = InnoDB"},
		{},
		{},
		{},
		{"CREATE TABLE IF NOT EXISTS `s1`.`t1` LIKE `s1`.`t2`"},
		{},
		{},
		{"TRUNCATE TABLE `s1`.`t1`"},
		{},
		{"RENAME TABLE `s1`.`t1` TO `s1`.`t2`"},
		{"DROP INDEX /*T! IF EXISTS  */`i1` ON `s1`.`t1`"},
		{},
		{},
		{"CREATE INDEX `i1` ON `s1`.`t1` (`c1`)"},
		{},
		{"ALTER TABLE `s1`.`t1` ADD COLUMN `c1` INT"},
		{"ALTER TABLE `s1`.`t1` ADD COLUMN `c1` INT"},
	}

	targetSQLs := [][]string{
		{"CREATE DATABASE IF NOT EXISTS `xs1`"},
		{"CREATE DATABASE IF NOT EXISTS `xs1`"},
		{"DROP DATABASE IF EXISTS `xs1`"},
		{"DROP DATABASE IF EXISTS `xs1`"},
		{"DROP TABLE IF EXISTS `xs1`.`t1`"},
		{"DROP TABLE IF EXISTS `xs1`.`t1`"},
		{"DROP TABLE IF EXISTS `xs1`.`t1`"},
		{"CREATE TABLE IF NOT EXISTS `xs1`.`t1` (`id` INT)"},
		{"CREATE TABLE IF NOT EXISTS `xs1`.`t1` (`id` INT) ENGINE = InnoDB"},
		{},
		{},
		{},
		{"CREATE TABLE IF NOT EXISTS `xs1`.`t1` LIKE `xs1`.`t2`"},
		{},
		{},
		{"TRUNCATE TABLE `xs1`.`t1`"},
		{},
		{"RENAME TABLE `xs1`.`t1` TO `xs1`.`t2`"},
		{"DROP INDEX /*T! IF EXISTS  */`i1` ON `xs1`.`t1`"},
		{},
		{},
		{"CREATE INDEX `i1` ON `xs1`.`t1` (`c1`)"},
		{},
		{"ALTER TABLE `xs1`.`t1` ADD COLUMN `c1` INT"},
		{"ALTER TABLE `xs1`.`t1` ADD COLUMN `c1` INT"},
	}
	tctx := tcontext.Background().WithLogger(log.With(zap.String("test", "TestResolveDDLSQL")))

	cfg := &config.SubTaskConfig{
		Flavor: mysql.MySQLFlavor,
		BAList: &filter.Rules{
			DoDBs: []string{"s1"},
		},
	}
	var err error
	syncer := NewSyncer(cfg, nil, nil)
	syncer.tctx = tctx
	syncer.baList, err = filter.New(syncer.cfg.CaseSensitive, syncer.cfg.BAList)
	syncer.metricsProxies = metrics.DefaultMetricsProxies.CacheForOneTask("task", "worker", "source")
	c.Assert(err, check.IsNil)

	syncer.tableRouter, err = regexprrouter.NewRegExprRouter(false, []*router.TableRule{
		{
			SchemaPattern: "s1",
			TargetSchema:  "xs1",
		},
	})
	c.Assert(err, check.IsNil)

	testEC := &eventContext{
		tctx: tctx,
	}
	statusVars := []byte{4, 0, 0, 0, 0, 46, 0}
	syncer.idAndCollationMap = map[int]string{46: "utf8mb4_bin"}
	ddlWorker := NewDDLWorker(&tctx.Logger, syncer)
	for i, sql := range sqls {
		qec := &queryEventContext{
			eventContext:    testEC,
			ddlSchema:       "test",
			originSQL:       sql,
			appliedDDLs:     make([]string, 0),
			p:               parser.New(),
			eventStatusVars: statusVars,
		}
		stmt, err := parseOneStmt(qec)
		c.Assert(err, check.IsNil)

		qec.splitDDLs, err = parserpkg.SplitDDL(stmt, qec.ddlSchema)
		c.Assert(err, check.IsNil)
		for _, sql2 := range qec.splitDDLs {
			sqls, err := ddlWorker.processOneDDL(qec, sql2)
			c.Assert(err, check.IsNil)
			for _, sql3 := range sqls {
				if len(sql3) == 0 {
					continue
				}
				qec.appliedDDLs = append(qec.appliedDDLs, sql3)
			}
		}
		c.Assert(qec.appliedDDLs, check.DeepEquals, expectedSQLs[i])
		c.Assert(targetSQLs[i], check.HasLen, len(qec.appliedDDLs))
		for j, sql2 := range qec.appliedDDLs {
			ddlInfo, err2 := ddlWorker.genDDLInfo(qec, sql2)
			c.Assert(err2, check.IsNil)
			c.Assert(targetSQLs[i][j], check.Equals, ddlInfo.routedDDL)
		}
	}
}

func (s *testDDLSuite) TestGenDDLInfoWithoutTable(c *check.C) {
	tctx := tcontext.Background().WithLogger(log.With(zap.String("test", "TestGenDDLInfoWithoutTable")))
	cfg := &config.SubTaskConfig{Flavor: mysql.MySQLFlavor}
	syncer := NewSyncer(cfg, nil, nil)
	syncer.tctx = tctx
	c.Assert(syncer.genRouter(), check.IsNil)

	ddlWorker := NewDDLWorker(&tctx.Logger, syncer)
	// `UNLOCK TABLES` has no table, so genDDLInfo must return an error instead
	// of letting callers index sourceTables[0].
	qec := &queryEventContext{
		eventContext: &eventContext{tctx: tctx},
		ddlSchema:    "db",
		originSQL:    "unlock tables",
		p:            parser.New(),
	}
	_, err := ddlWorker.genDDLInfo(qec, "unlock tables")
	c.Assert(err, check.NotNil)
	c.Assert(err.Error(), check.Matches, ".*no table found in the DDL.*")
}

func (s *testDDLSuite) TestRejectForeignKeyDDL(c *check.C) {
	tctx := tcontext.Background().WithLogger(log.With(zap.String("test", "TestRejectForeignKeyDDL")))
	testEC := &eventContext{tctx: tctx}

	cfg := &config.SubTaskConfig{
		Flavor: mysql.MySQLFlavor,
		To: dbconfig.DBConfig{
			Session: map[string]string{"foreign_key_checks": "1"},
		},
	}
	syncer := NewSyncer(cfg, nil, nil)
	syncer.tctx = tctx
	c.Assert(syncer.genRouter(), check.IsNil)

	ddlWorker := NewDDLWorker(&tctx.Logger, syncer)
	cases := []string{
		"CREATE TABLE fk_demo.child (id INT PRIMARY KEY, parent_id INT, CONSTRAINT fk_child_parent FOREIGN KEY (parent_id) REFERENCES fk_demo.parent(id))",
		"ALTER TABLE fk_demo.child ADD CONSTRAINT fk_child_parent FOREIGN KEY (parent_id) REFERENCES fk_demo.parent(id)",
	}
	for _, sql := range cases {
		qec := &queryEventContext{
			eventContext: testEC,
			ddlSchema:    "fk_demo",
			originSQL:    sql,
			p:            parser.New(),
		}
		_, err := ddlWorker.genDDLInfo(qec, sql)
		c.Assert(err, check.NotNil)
		c.Assert(err.Error(), check.Matches, ".*foreign_key_checks=1.*")
	}

	cfgOff := &config.SubTaskConfig{
		Flavor: mysql.MySQLFlavor,
		To: dbconfig.DBConfig{
			Session: map[string]string{"foreign_key_checks": "0"},
		},
	}
	syncerOff := NewSyncer(cfgOff, nil, nil)
	syncerOff.tctx = tctx
	c.Assert(syncerOff.genRouter(), check.IsNil)

	ddlWorkerOff := NewDDLWorker(&tctx.Logger, syncerOff)
	qecOff := &queryEventContext{
		eventContext: testEC,
		ddlSchema:    "fk_demo",
		originSQL:    cases[0],
		p:            parser.New(),
	}
	_, err := ddlWorkerOff.genDDLInfo(qecOff, cases[0])
	c.Assert(err, check.IsNil)
}

func (s *testDDLSuite) TestParseOneStmt(c *check.C) {
	cases := []struct {
		sql      string
		isDDL    bool
		hasError bool
	}{
		{
			sql:      "FLUSH",
			isDDL:    false,
			hasError: true,
		},
		{
			sql:      "BEGIN",
			isDDL:    false,
			hasError: false,
		},
		{
			sql:      "CREATE TABLE do_db.do_table (c1 INT)",
			isDDL:    true,
			hasError: false,
		},
		{
			sql:      "INSERT INTO do_db.do_table VALUES (1)",
			isDDL:    false,
			hasError: false,
		},
		{
			sql:      "INSERT INTO ignore_db.ignore_table VALUES (1)",
			isDDL:    false,
			hasError: false,
		},
		{
			sql:      "UPDATE `ignore_db`.`ignore_table` SET c1=2 WHERE c1=1",
			isDDL:    false,
			hasError: false,
		},
		{
			sql:      "DELETE FROM `ignore_table` WHERE c1=2",
			isDDL:    false,
			hasError: false,
		},
		{
			sql:      "SELECT * FROM ignore_db.ignore_table",
			isDDL:    false,
			hasError: false,
		},
		{
			sql:      "#",
			isDDL:    false,
			hasError: false,
		},
		{
			sql:      "# this is a comment",
			isDDL:    false,
			hasError: false,
		},
		{
			sql:      "# a comment with DDL\nCREATE TABLE do_db.do_table (c1 INT)",
			isDDL:    true,
			hasError: false,
		},
		{
			sql:      "# a comment with DML\nUPDATE `ignore_db`.`ignore_table` SET c1=2 WHERE c1=1",
			isDDL:    false,
			hasError: false,
		},
		{
			sql:      "NOT A SQL",
			isDDL:    false,
			hasError: true,
		},
	}
	tctx := tcontext.Background().WithLogger(log.With(zap.String("test", "TestparseOneStmt")))
	qec := &queryEventContext{
		eventContext: &eventContext{
			tctx: tctx,
		},
		p: parser.New(),
	}

	for _, cs := range cases {
		qec.originSQL = cs.sql
		stmt, err := parseOneStmt(qec)
		if cs.hasError {
			c.Assert(err, check.NotNil)
		} else {
			c.Assert(err, check.IsNil)
		}
		_, ok := stmt.(ast.DDLNode)
		c.Assert(ok, check.Equals, cs.isDDL)
	}
}

func (s *testDDLSuite) TestParseStartTransactionTableOption(c *check.C) {
	const sql = `CREATE TABLE "t" ("id" INT) ENGINE=InnoDB START TRANSACTION START TRANSACTION`

	defaultParser := parser.New()
	defaultParser.SetSQLMode(pmysql.ModeANSIQuotes)
	_, err := defaultParser.ParseOneStmt(sql, "", "")
	c.Assert(err, check.NotNil)

	tctx := tcontext.Background()
	p := parser.New()
	p.SetSQLMode(pmysql.ModeANSIQuotes)
	qec := &queryEventContext{
		eventContext: &eventContext{tctx: tctx},
		ddlSchema:    "s1",
		originSQL:    sql,
		p:            p,
	}
	stmt, err := parseOneStmt(qec)
	c.Assert(err, check.IsNil)

	createTableStmt, ok := stmt.(*ast.CreateTableStmt)
	c.Assert(ok, check.IsTrue)
	c.Assert(createTableStmt.Options, check.HasLen, 1)
	c.Assert(createTableStmt.Options[0].Tp, check.Equals, ast.TableOptionEngine)

	splitDDLs, err := parserpkg.SplitDDL(stmt, qec.ddlSchema)
	c.Assert(err, check.IsNil)
	c.Assert(splitDDLs, check.DeepEquals, []string{
		"CREATE TABLE IF NOT EXISTS `s1`.`t` (`id` INT) ENGINE = InnoDB",
	})
}

func (s *testDDLSuite) TestResolveGeneratedColumnSQL(c *check.C) {
	testCases := []struct {
		sql      string
		expected string
	}{
		{
			"ALTER TABLE `test`.`test` ADD COLUMN d int(11) GENERATED ALWAYS AS (c + 1) VIRTUAL",
			"ALTER TABLE `test`.`test` ADD COLUMN `d` INT(11) GENERATED ALWAYS AS(`c`+1) VIRTUAL",
		},
		{
			"ALTER TABLE `test`.`test` ADD COLUMN d int(11) AS (1 + 1) STORED",
			"ALTER TABLE `test`.`test` ADD COLUMN `d` INT(11) GENERATED ALWAYS AS(1+1) STORED",
		},
	}

	tctx := tcontext.Background().WithLogger(log.With(zap.String("test", "TestResolveGeneratedColumnSQL")))
	syncer := NewSyncer(&config.SubTaskConfig{Flavor: mysql.MySQLFlavor}, nil, nil)
	syncer.tctx = tctx
	c.Assert(syncer.genRouter(), check.IsNil)
	p := parser.New()
	ddlWorker := NewDDLWorker(&tctx.Logger, syncer)
	for _, tc := range testCases {
		qec := &queryEventContext{
			eventContext: &eventContext{
				tctx: tctx,
			},
			originSQL:   tc.sql,
			appliedDDLs: make([]string, 0),
			ddlSchema:   "test",
			p:           p,
		}
		stmt, err := parseOneStmt(qec)
		c.Assert(err, check.IsNil)

		qec.splitDDLs, err = parserpkg.SplitDDL(stmt, qec.ddlSchema)
		c.Assert(err, check.IsNil)
		for _, sql := range qec.splitDDLs {
			sqls, err := ddlWorker.processOneDDL(qec, sql)
			c.Assert(err, check.IsNil)
			qec.appliedDDLs = append(qec.appliedDDLs, sqls...)
		}

		c.Assert(len(qec.appliedDDLs), check.Equals, 1)
		c.Assert(qec.appliedDDLs[0], check.Equals, tc.expected)
	}
}

func (s *testDDLSuite) TestResolveOnlineDDL(c *check.C) {
	cases := []struct {
		sql       string
		expectSQL string
	}{
		// *****GHOST*****
		// real table
		{
			sql:       "ALTER TABLE `test`.`t1` ADD COLUMN `n` INT",
			expectSQL: "ALTER TABLE `test`.`t1` ADD COLUMN `n` INT",
		},
		// trash table
		{
			sql: "CREATE TABLE IF NOT EXISTS `test`.`_t1_del` (`n` INT)",
		},
		// ghost table
		{
			sql: "ALTER TABLE `test`.`_t1_gho` ADD COLUMN `n` INT",
		},
		// *****PT*****
		// real table
		{
			sql:       "ALTER TABLE `test`.`t1` ADD COLUMN `n` INT",
			expectSQL: "ALTER TABLE `test`.`t1` ADD COLUMN `n` INT",
		},
		// trash table
		{
			sql: "CREATE TABLE IF NOT EXISTS `test`.`_t1_old` (`n` INT)",
		},
		// ghost table
		{
			sql: "ALTER TABLE `test`.`_t1_new` ADD COLUMN `n` INT",
		},
	}
	tctx := tcontext.Background().WithLogger(log.With(zap.String("test", "TestResolveOnlineDDL")))
	p := parser.New()

	testEC := &eventContext{tctx: tctx}
	cluster, err := conn.NewCluster()
	c.Assert(err, check.IsNil)
	c.Assert(cluster.Start(), check.IsNil)
	mockClusterPort := cluster.Port
	dbCfg := config.GetDBConfigForTest()
	dbCfg.Port = mockClusterPort
	dbCfg.Password = ""
	cfg := s.newSubTaskCfg(dbCfg)

	var qec *queryEventContext
	for _, ca := range cases {
		plugin, err := onlineddl.NewRealOnlinePlugin(tctx, cfg, nil)
		c.Assert(err, check.IsNil)
		syncer := NewSyncer(cfg, nil, nil)
		syncer.tctx = tctx
		syncer.onlineDDL = plugin
		c.Assert(plugin.Clear(tctx), check.IsNil)
		c.Assert(syncer.genRouter(), check.IsNil)
		qec = &queryEventContext{
			eventContext: testEC,
			ddlSchema:    "test",
			appliedDDLs:  make([]string, 0),
			p:            p,
		}
		qec.originSQL = ca.sql
		stmt, err := parseOneStmt(qec)
		c.Assert(err, check.IsNil)
		_, ok := stmt.(ast.DDLNode)
		c.Assert(ok, check.IsTrue)
		qec.splitDDLs, err = parserpkg.SplitDDL(stmt, qec.ddlSchema)
		c.Assert(err, check.IsNil)
		ddlWorker := NewDDLWorker(&tctx.Logger, syncer)
		for _, sql := range qec.splitDDLs {
			sqls, err := ddlWorker.processOneDDL(qec, sql)
			c.Assert(err, check.IsNil)
			qec.appliedDDLs = append(qec.appliedDDLs, sqls...)
		}
		if len(ca.expectSQL) != 0 {
			c.Assert(qec.appliedDDLs, check.HasLen, 1)
			c.Assert(qec.appliedDDLs[0], check.Equals, ca.expectSQL)
		}
	}
	cluster.Stop()
}

func (s *testDDLSuite) TestMistakeOnlineDDLRegex(c *check.C) {
	cases := []struct {
		onlineType string
		trashName  string
		ghostname  string
		matchGho   bool
	}{
		{
			config.GHOST,
			"_t1_del",
			"_t1_gho_invalid",
			false,
		},
		{
			config.GHOST,
			"_t1_del_invalid",
			"_t1_gho",
			true,
		},
		{
			config.PT,
			"_t1_old",
			"_t1_new_invalid",
			false,
		},
		{
			config.PT,
			"_t1_old_invalid",
			"_t1_new",
			true,
		},
	}
	tctx := tcontext.Background().WithLogger(log.With(zap.String("test", "TestMistakeOnlineDDLRegex")))
	p := parser.New()

	ec := eventContext{tctx: tctx}
	cluster, err := conn.NewCluster()
	c.Assert(err, check.IsNil)
	c.Assert(cluster.Start(), check.IsNil)
	mockClusterPort := cluster.Port
	c.Assert(err, check.IsNil)
	dbCfg := config.GetDBConfigForTest()
	dbCfg.Port = mockClusterPort
	dbCfg.Password = ""
	cfg := s.newSubTaskCfg(dbCfg)
	for _, ca := range cases {
		plugin, err := onlineddl.NewRealOnlinePlugin(tctx, cfg, nil)
		c.Assert(err, check.IsNil)
		syncer := NewSyncer(cfg, nil, nil)
		c.Assert(syncer.genRouter(), check.IsNil)
		syncer.onlineDDL = plugin
		c.Assert(plugin.Clear(tctx), check.IsNil)

		// ghost table
		sql := fmt.Sprintf("ALTER TABLE `test`.`%s` ADD COLUMN `n` INT", ca.ghostname)
		qec := &queryEventContext{
			eventContext: &ec,
			ddlSchema:    "test",
			p:            p,
		}
		ddlWorker := NewDDLWorker(&tctx.Logger, syncer)
		sqls, err := ddlWorker.processOneDDL(qec, sql)
		c.Assert(err, check.IsNil)
		table := ca.ghostname
		matchRules := config.ShadowTableRules
		if ca.matchGho {
			c.Assert(sqls, check.HasLen, 0)
			table = ca.trashName
			matchRules = config.TrashTableRules
		} else {
			c.Assert(sqls, check.HasLen, 1)
			c.Assert(sqls[0], check.Equals, sql)
		}
		sql = fmt.Sprintf("RENAME TABLE `test`.`t1` TO `test`.`%s`, `test`.`%s` TO `test`.`t1`", ca.trashName, ca.ghostname)
		qec = &queryEventContext{
			eventContext: &ec,
			ddlSchema:    "test",
			p:            p,
		}
		sqls, err = ddlWorker.processOneDDL(qec, sql)
		c.Assert(terror.ErrConfigOnlineDDLMistakeRegex.Equal(err), check.IsTrue)
		c.Assert(sqls, check.HasLen, 0)
		c.Assert(err, check.ErrorMatches, ".*"+sql+".*"+table+".*"+matchRules+".*")
	}
	cluster.Stop()
}

func (s *testDDLSuite) TestDropSchemaInSharding(c *check.C) {
	var (
		targetTable = &filter.Table{
			Schema: "target_db",
			Name:   "tbl",
		}
		sourceDB = "db1"
		source1  = "`db1`.`tbl1`"
		source2  = "`db1`.`tbl2`"
		tctx     = tcontext.Background()
	)
	dbCfg := config.GetDBConfigForTest()
	cfg := s.newSubTaskCfg(dbCfg)
	cfg.ShardMode = config.ShardPessimistic
	syncer := NewSyncer(cfg, nil, nil)
	// nolint:dogsled
	_, _, _, _, err := syncer.sgk.AddGroup(targetTable, []string{source1}, nil, true)
	c.Assert(err, check.IsNil)
	// nolint:dogsled
	_, _, _, _, err = syncer.sgk.AddGroup(targetTable, []string{source2}, nil, true)
	c.Assert(err, check.IsNil)
	c.Assert(syncer.sgk.Groups(), check.HasLen, 2)
	pessimist := NewPessimistDDL(&syncer.tctx.Logger, syncer)
	c.Assert(pessimist.dropSchemaInSharding(tctx, sourceDB), check.IsNil)
	c.Assert(syncer.sgk.Groups(), check.HasLen, 0)
}

func (s *testDDLSuite) TestClearOnlineDDL(c *check.C) {
	var (
		targetTable = &filter.Table{
			Schema: "target_db",
			Name:   "tbl",
		}
		source1 = "`db1`.`tbl1`"
		key1    = "db1tbl1"
		source2 = "`db1`.`tbl2`"
		key2    = "db1tbl2"
		tctx    = tcontext.Background()
	)
	dbCfg := config.GetDBConfigForTest()
	cfg := s.newSubTaskCfg(dbCfg)
	cfg.ShardMode = config.ShardPessimistic
	syncer := NewSyncer(cfg, nil, nil)
	mock := mockOnlinePlugin{
		map[string]struct{}{key1: {}, key2: {}},
	}
	syncer.onlineDDL = mock

	// nolint:dogsled
	_, _, _, _, err := syncer.sgk.AddGroup(targetTable, []string{source1}, nil, true)
	c.Assert(err, check.IsNil)
	// nolint:dogsled
	_, _, _, _, err = syncer.sgk.AddGroup(targetTable, []string{source2}, nil, true)
	c.Assert(err, check.IsNil)

	pessimist := NewPessimistDDL(&syncer.tctx.Logger, syncer)
	c.Assert(pessimist.clearOnlineDDL(tctx, targetTable), check.IsNil)
	c.Assert(mock.toFinish, check.HasLen, 0)
}

func (s *testDDLSuite) TestAdjustDatabaseCollation(c *check.C) {
	statusVarsArray := [][]byte{
		{
			4, 0, 0, 0, 0, 46, 0,
		},
		{
			4, 0, 0, 0, 0, 21, 1,
		},
	}

	sqls := []string{
		"create database if not exists `test`",
		"create database `test` CHARACTER SET=utf8mb4 COLLATE=utf8mb4_general_ci",
		"create database `test` CHARACTER SET=utf8mb4",
		"create database `test` COLLATE=utf8mb4_general_ci",
	}

	expectedSQLs := [][]string{
		{
			"CREATE DATABASE IF NOT EXISTS `test` COLLATE = utf8mb4_bin",
			"CREATE DATABASE `test` CHARACTER SET = utf8mb4 COLLATE = utf8mb4_general_ci",
			"CREATE DATABASE `test` CHARACTER SET = utf8mb4 COLLATE = utf8mb4_general_ci",
			"CREATE DATABASE `test` COLLATE = utf8mb4_general_ci",
		},
		{
			"CREATE DATABASE IF NOT EXISTS `test` COLLATE = utf8mb4_vi_0900_ai_ci",
			"CREATE DATABASE `test` CHARACTER SET = utf8mb4 COLLATE = utf8mb4_general_ci",
			"CREATE DATABASE `test` CHARACTER SET = utf8mb4 COLLATE = utf8mb4_general_ci",
			"CREATE DATABASE `test` COLLATE = utf8mb4_general_ci",
		},
	}

	tctx := tcontext.Background().WithLogger(log.With(zap.String("test", "TestAdjustTableCollation")))
	syncer := NewSyncer(&config.SubTaskConfig{
		Flavor:              mysql.MySQLFlavor,
		CollationCompatible: config.StrictCollationCompatible,
	}, nil, nil)
	syncer.tctx = tctx
	p := parser.New()
	tab := &filter.Table{
		Schema: "test",
		Name:   "t",
	}

	charsetAndDefaultCollationMap := map[string]string{"utf8mb4": "utf8mb4_general_ci"}
	idAndCollationMap := map[int]string{46: "utf8mb4_bin", 277: "utf8mb4_vi_0900_ai_ci"}
	ddlWorker := NewDDLWorker(&tctx.Logger, syncer)
	for i, statusVars := range statusVarsArray {
		for j, sql := range sqls {
			ddlInfo := &ddlInfo{
				originDDL:    sql,
				routedDDL:    sql,
				sourceTables: []*filter.Table{tab},
				targetTables: []*filter.Table{tab},
			}
			stmt, err := p.ParseOneStmt(sql, "", "")
			c.Assert(err, check.IsNil)
			c.Assert(stmt, check.NotNil)
			ddlInfo.stmtCache = stmt
			ddlWorker.adjustCollation(ddlInfo, statusVars, charsetAndDefaultCollationMap, idAndCollationMap)
			routedDDL, err := parserpkg.RenameDDLTable(ddlInfo.stmtCache, ddlInfo.targetTables)
			c.Assert(err, check.IsNil)
			c.Assert(routedDDL, check.Equals, expectedSQLs[i][j])
		}
	}
}

func TestAdjustCollation(t *testing.T) {
	sqls := []string{
		"create table `test`.`t1` (id int) CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci",
		"create table `test`.`t1` (id int) CHARSET=utf8mb4",
		"create table `test`.`t1` (id int) COLLATE=utf8mb4_general_ci",
		"create table `test`.`t1` (id int)",
		"create table `test`.`t1` (name varchar(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin)",
		"create table `test`.`t1` (id int, name varchar(20) CHARACTER SET utf8mb4, work varchar(20))",
		"create table `test`.`t1` (id int, name varchar(20), work varchar(20))",
		"create table `test`.`t1` (id int, name varchar(20) COLLATE utf8mb4_general_ci, work varchar(20))",
		"create table `test`.`t1` (id int, name varchar(20) COLLATE utf8mb4_general_ci, work varchar(20) CHARACTER SET utf8mb4)",
		"create table `test`.`t1` (id int, name varchar(20) CHARACTER SET utf8mb4, work varchar(20)) COLLATE=utf8mb4_general_ci",
		"create table `test`.`t1` (id int, name varchar(20) CHARACTER SET utf8mb4, work varchar(20)) COLLATE=latin1_swedish_ci",
		"create table `test`.`t1` (id int, name varchar(20), work varchar(20)) COLLATE=utf8mb4_general_ci",
		"create table `test`.`t1` (id int, name varchar(20) COLLATE utf8mb4_general_ci, work varchar(20)) COLLATE=utf8mb4_general_ci",
		"create table `test`.`t1` (id int, name varchar(20) COLLATE utf8mb4_general_ci, work varchar(20) CHARACTER SET utf8mb4) COLLATE=utf8mb4_general_ci",
		"create table `test`.`t1` (id int, name varchar(20) CHARACTER SET utf8mb4, work varchar(20)) CHARSET=utf8mb4 ",
		"create table `test`.`t1` (id int, name varchar(20) CHARACTER SET latin1, work varchar(20)) CHARSET=utf8mb4 ",
		"create table `test`.`t1` (id int, name varchar(20), work varchar(20)) CHARSET=utf8mb4",
		"create table `test`.`t1` (id int, name varchar(20) COLLATE utf8mb4_general_ci, work varchar(20)) CHARSET=utf8mb4",
		"create table `test`.`t1` (id int, name varchar(20) COLLATE utf8mb4_general_ci, work varchar(20) CHARACTER SET utf8mb4) CHARSET=utf8mb4",
	}

	expectedSQLs := []string{
		"CREATE TABLE `test`.`t` (`id` INT) DEFAULT CHARACTER SET = UTF8MB4 DEFAULT COLLATE = UTF8MB4_GENERAL_CI",
		"CREATE TABLE `test`.`t` (`id` INT) DEFAULT CHARACTER SET = UTF8MB4 DEFAULT COLLATE = UTF8MB4_GENERAL_CI",
		"CREATE TABLE `test`.`t` (`id` INT) DEFAULT COLLATE = UTF8MB4_GENERAL_CI",
		"CREATE TABLE `test`.`t` (`id` INT)",
		"CREATE TABLE `test`.`t` (`name` VARCHAR(20) CHARACTER SET UTF8MB4 COLLATE utf8mb4_bin)",
		"CREATE TABLE `test`.`t` (`id` INT,`name` VARCHAR(20) CHARACTER SET UTF8MB4 COLLATE utf8mb4_general_ci,`work` VARCHAR(20))",
		"CREATE TABLE `test`.`t` (`id` INT,`name` VARCHAR(20),`work` VARCHAR(20))",
		"CREATE TABLE `test`.`t` (`id` INT,`name` VARCHAR(20) COLLATE utf8mb4_general_ci,`work` VARCHAR(20))",
		"CREATE TABLE `test`.`t` (`id` INT,`name` VARCHAR(20) COLLATE utf8mb4_general_ci,`work` VARCHAR(20) CHARACTER SET UTF8MB4 COLLATE utf8mb4_general_ci)",
		"CREATE TABLE `test`.`t` (`id` INT,`name` VARCHAR(20) CHARACTER SET UTF8MB4 COLLATE utf8mb4_general_ci,`work` VARCHAR(20)) DEFAULT COLLATE = UTF8MB4_GENERAL_CI",
		"CREATE TABLE `test`.`t` (`id` INT,`name` VARCHAR(20) CHARACTER SET UTF8MB4 COLLATE utf8mb4_general_ci,`work` VARCHAR(20)) DEFAULT COLLATE = LATIN1_SWEDISH_CI",
		"CREATE TABLE `test`.`t` (`id` INT,`name` VARCHAR(20),`work` VARCHAR(20)) DEFAULT COLLATE = UTF8MB4_GENERAL_CI",
		"CREATE TABLE `test`.`t` (`id` INT,`name` VARCHAR(20) COLLATE utf8mb4_general_ci,`work` VARCHAR(20)) DEFAULT COLLATE = UTF8MB4_GENERAL_CI",
		"CREATE TABLE `test`.`t` (`id` INT,`name` VARCHAR(20) COLLATE utf8mb4_general_ci,`work` VARCHAR(20) CHARACTER SET UTF8MB4 COLLATE utf8mb4_general_ci) DEFAULT COLLATE = UTF8MB4_GENERAL_CI",
		"CREATE TABLE `test`.`t` (`id` INT,`name` VARCHAR(20) CHARACTER SET UTF8MB4 COLLATE utf8mb4_general_ci,`work` VARCHAR(20)) DEFAULT CHARACTER SET = UTF8MB4 DEFAULT COLLATE = UTF8MB4_GENERAL_CI",
		"CREATE TABLE `test`.`t` (`id` INT,`name` VARCHAR(20) CHARACTER SET LATIN1 COLLATE latin1_swedish_ci,`work` VARCHAR(20)) DEFAULT CHARACTER SET = UTF8MB4 DEFAULT COLLATE = UTF8MB4_GENERAL_CI",
		"CREATE TABLE `test`.`t` (`id` INT,`name` VARCHAR(20),`work` VARCHAR(20)) DEFAULT CHARACTER SET = UTF8MB4 DEFAULT COLLATE = UTF8MB4_GENERAL_CI",
		"CREATE TABLE `test`.`t` (`id` INT,`name` VARCHAR(20) COLLATE utf8mb4_general_ci,`work` VARCHAR(20)) DEFAULT CHARACTER SET = UTF8MB4 DEFAULT COLLATE = UTF8MB4_GENERAL_CI",
		"CREATE TABLE `test`.`t` (`id` INT,`name` VARCHAR(20) COLLATE utf8mb4_general_ci,`work` VARCHAR(20) CHARACTER SET UTF8MB4 COLLATE utf8mb4_general_ci) DEFAULT CHARACTER SET = UTF8MB4 DEFAULT COLLATE = UTF8MB4_GENERAL_CI",
	}

	tctx := tcontext.Background().WithLogger(log.With(zap.String("test", "TestAdjustTableCollation")))
	syncer := NewSyncer(&config.SubTaskConfig{
		Flavor:              mysql.MySQLFlavor,
		CollationCompatible: config.StrictCollationCompatible,
	}, nil, nil)
	syncer.tctx = tctx
	p := parser.New()
	tab := &filter.Table{
		Schema: "test",
		Name:   "t",
	}
	statusVars := []byte{4, 0, 0, 0, 0, 46, 0}
	charsetAndDefaultCollationMap := map[string]string{"utf8mb4": "utf8mb4_general_ci", "latin1": "latin1_swedish_ci"}
	idAndCollationMap := map[int]string{46: "utf8mb4_bin"}
	ddlWorker := NewDDLWorker(&tctx.Logger, syncer)
	for i, sql := range sqls {
		ddlInfo := &ddlInfo{
			originDDL:    sql,
			routedDDL:    sql,
			sourceTables: []*filter.Table{tab},
			targetTables: []*filter.Table{tab},
		}
		stmt, err := p.ParseOneStmt(sql, "", "")
		require.NoError(t, err)
		require.NotNil(t, stmt)
		ddlInfo.stmtCache = stmt
		ddlWorker.adjustCollation(ddlInfo, statusVars, charsetAndDefaultCollationMap, idAndCollationMap)
		routedDDL, err := parserpkg.RenameDDLTable(ddlInfo.stmtCache, ddlInfo.targetTables)
		require.NoError(t, err)
		require.Equal(t, expectedSQLs[i], routedDDL)
	}
}

type mockOnlinePlugin struct {
	toFinish map[string]struct{}
}

func (m mockOnlinePlugin) Apply(tctx *tcontext.Context, tables []*filter.Table, statement string, stmt ast.StmtNode, p *parser.Parser) ([]string, error) {
	return nil, nil
}

func (m mockOnlinePlugin) Finish(tctx *tcontext.Context, table *filter.Table) error {
	tableID := table.Schema + table.Name
	if _, ok := m.toFinish[tableID]; !ok {
		return errors.New("finish table not found")
	}
	delete(m.toFinish, tableID)
	return nil
}

func (m mockOnlinePlugin) TableType(table string) onlineddl.TableType {
	// 5 is _ _gho/ghc/del or _ _old/new
	if len(table) > 5 && strings.HasPrefix(table, "_") {
		if strings.HasSuffix(table, "_gho") || strings.HasSuffix(table, "_new") {
			return onlineddl.GhostTable
		}

		if strings.HasSuffix(table, "_ghc") || strings.HasSuffix(table, "_del") || strings.HasSuffix(table, "_old") {
			return onlineddl.TrashTable
		}
	}
	return onlineddl.RealTable
}

func (m mockOnlinePlugin) RealName(table string) string {
	return ""
}

func (m mockOnlinePlugin) ResetConn(tctx *tcontext.Context) error {
	return nil
}

func (m mockOnlinePlugin) Clear(tctx *tcontext.Context) error {
	return nil
}

func (m mockOnlinePlugin) Close() {
}

func (m mockOnlinePlugin) CheckAndUpdate(tctx *tcontext.Context, schemas map[string]string, tables map[string]map[string]string) error {
	return nil
}

func (m mockOnlinePlugin) CheckRegex(stmt ast.StmtNode, schema string, flavor conn.LowerCaseTableNamesFlavor) error {
	return nil
}

func TestProcessOneDDLSkipEventReason(t *testing.T) {
	baList, err := filter.New(false, &filter.Rules{
		DoDBs: []string{"sync_db"},
	})
	require.NoError(t, err)

	binlogFilter, err := bf.NewBinlogEvent(false, []*bf.BinlogEventRule{
		{
			SchemaPattern: "sync_db",
			TablePattern:  "filtered_tbl",
			Events:        []bf.EventType{bf.CreateTable},
			Action:        bf.Ignore,
		},
	})
	require.NoError(t, err)

	tableRouter, err := regexprrouter.NewRegExprRouter(false, nil)
	require.NoError(t, err)

	ddlWorker := &DDLWorker{
		logger:         log.L(),
		name:           "task-test",
		sourceID:       "source-test",
		baList:         baList,
		binlogFilter:   binlogFilter,
		tableRouter:    tableRouter,
		metricsProxies: metrics.DefaultMetricsProxies.CacheForOneTask("task-test", "worker-test", "source-test"),
		trackDDL:       func(string, *ddlInfo, *eventContext) error { return nil },
		saveTablePoint: func(*filter.Table, binlog.Location) {},
	}

	loc := binlog.MustZeroLocation(mysql.MySQLFlavor)
	p := parser.New()

	cases := []struct {
		name          string
		schema        string
		sql           string
		expectReason  string
		expectTable   string
		expectSkipped bool
	}{
		{
			name:          "builtin skipped DDL",
			schema:        "sync_db",
			sql:           "DROP TEMPORARY TABLE `sync_db`.`tmp1`",
			expectReason:  skipReasonBuiltIn,
			expectSkipped: true,
		},
		{
			name:          "balist skipped table",
			schema:        "other_db",
			sql:           "CREATE TABLE `other_db`.`t1` (id INT)",
			expectReason:  skipReasonBlockAllowList,
			expectTable:   "`other_db`.`t1`",
			expectSkipped: true,
		},
		{
			name:          "binlog filter skipped table",
			schema:        "sync_db",
			sql:           "CREATE TABLE `sync_db`.`filtered_tbl` (id INT)",
			expectReason:  skipReasonBinlogFilter,
			expectTable:   "`sync_db`.`filtered_tbl`",
			expectSkipped: true,
		},
		{
			name:          "synced table not skipped",
			schema:        "sync_db",
			sql:           "CREATE TABLE `sync_db`.`t1` (id INT)",
			expectSkipped: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			core, recorded := observer.New(zap.WarnLevel)
			obsLogger := log.Logger{Logger: zap.New(core)}
			qec := &queryEventContext{
				eventContext: &eventContext{
					tctx:          tcontext.NewContext(context.Background(), obsLogger),
					startTime:     time.Now(),
					startLocation: loc,
					endLocation:   loc,
					lastLocation:  loc,
				},
				p:         p,
				ddlSchema: tc.schema,
				originSQL: tc.sql,
			}

			sqls, runErr := ddlWorker.processOneDDL(qec, tc.sql)
			require.NoError(t, runErr)
			if !tc.expectSkipped {
				require.Equal(t, []string{tc.sql}, sqls)
				require.Equal(t, 0, recorded.FilterMessage("skip event").Len())
				return
			}

			require.Nil(t, sqls)
			entries := recorded.FilterMessage("skip event").All()
			require.Len(t, entries, 1)
			ctxMap := entries[0].ContextMap()
			require.Equal(t, "query", ctxMap["event"])
			require.Equal(t, tc.expectReason, ctxMap["skip_reason"])
			require.Equal(t, tc.sql, ctxMap["statement"])
			require.Contains(t, ctxMap, "query event context")
			if tc.expectTable != "" {
				require.Equal(t, tc.expectTable, ctxMap["table"])
			} else {
				require.NotContains(t, ctxMap, "table")
			}
		})
	}
}

func TestHandleQueryEventSkipFallbackReason(t *testing.T) {
	binlogFilter, err := bf.NewBinlogEvent(false, []*bf.BinlogEventRule{
		{
			SchemaPattern: "*",
			SQLPattern:    []string{`^UNSUPPORTED\s+CUSTOM\s+DDL`},
			Action:        bf.Ignore,
		},
	})
	require.NoError(t, err)

	loc := binlog.MustZeroLocation(mysql.MySQLFlavor)

	cases := []struct {
		name         string
		sql          string
		expectReason string
	}{
		{
			name:         "builtin CREATE VIEW rejected by SplitDDL reports builtin",
			sql:          "CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`%` SQL SECURITY DEFINER VIEW `sync_db`.`v` AS SELECT 1",
			expectReason: skipReasonBuiltIn,
		},
		{
			name:         "configured sql-pattern fallback reports binlog_filter",
			sql:          "UNSUPPORTED CUSTOM DDL foo",
			expectReason: skipReasonBinlogFilter,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			core, recorded := observer.New(zap.WarnLevel)
			obsLogger := log.Logger{Logger: zap.New(core)}

			ddlWorker := &DDLWorker{
				logger:                 obsLogger,
				name:                   "task-test",
				sourceID:               "source-test",
				binlogFilter:           binlogFilter,
				metricsProxies:         metrics.DefaultMetricsProxies.CacheForOneTask("task-test", "worker-test", "source-test"),
				recordSkipSQLsLocation: func(*eventContext) error { return nil },
			}

			ev := &replication.QueryEvent{
				Schema: []byte("sync_db"),
				Query:  []byte(tc.sql),
			}
			ec := eventContext{
				tctx:          tcontext.NewContext(context.Background(), obsLogger),
				header:        &replication.EventHeader{Timestamp: 1},
				startTime:     time.Now(),
				startLocation: loc,
				endLocation:   loc,
				lastLocation:  loc,
			}

			runErr := ddlWorker.HandleQueryEvent(ev, ec, tc.sql)
			require.NoError(t, runErr)

			entries := recorded.FilterMessage("skip event").All()
			require.Len(t, entries, 1)
			ctxMap := entries[0].ContextMap()
			require.Equal(t, "query", ctxMap["event"])
			require.Equal(t, tc.expectReason, ctxMap["skip_reason"])
			require.Contains(t, ctxMap, "query event context")
		})
	}
}

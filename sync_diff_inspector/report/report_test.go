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

package report

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/tidb/pkg/parser"
	dmlog "github.com/pingcap/tiflow/dm/pkg/log"
	"github.com/pingcap/tiflow/sync_diff_inspector/chunk"
	"github.com/pingcap/tiflow/sync_diff_inspector/config"
	"github.com/pingcap/tiflow/sync_diff_inspector/source/common"
	"github.com/pingcap/tiflow/sync_diff_inspector/utils"
	"github.com/stretchr/testify/require"
)

var task *config.TaskConfig = &config.TaskConfig{
	OutputDir:     "output_dir",
	FixDir:        "output_dir/123456/fix-on-tidb1",
	CheckpointDir: "output_dir/123456/checkpoint",
}

func TestReport(t *testing.T) {
	ctx := context.Background()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	report := NewReport(task)
	createTableSQL1 := "create table `test`.`tbl`(`a` int, `b` varchar(10), `c` float, `d` datetime, primary key(`a`, `b`))"
	tableInfo1, err := utils.GetTableInfoBySQL(createTableSQL1, parser.New())
	require.NoError(t, err)
	createTableSQL2 := "create table `atest`.`atbl`(`a` int, `b` varchar(10), `c` float, `d` datetime, primary key(`a`, `b`))"
	tableInfo2, err := utils.GetTableInfoBySQL(createTableSQL2, parser.New())
	require.NoError(t, err)

	tableDiffs := []*common.TableDiff{
		{
			Schema:    "test",
			Table:     "tbl",
			Info:      tableInfo1,
			Collation: "[123]",
		},
		{
			Schema:    "atest",
			Table:     "atbl",
			Info:      tableInfo2,
			Collation: "[123]",
		},
		{
			Schema:    "ctest",
			Table:     "atbl",
			Info:      tableInfo2,
			Collation: "[123]",
		},
		{
			Schema:    "dtest",
			Table:     "atbl",
			Info:      tableInfo2,
			Collation: "[123]",
		},
	}
	configs := []*Config{
		{
			Host: "127.0.0.1",
			Port: 3306,
			User: "root",
		},
		{
			Host: "127.0.0.1",
			Port: 3307,
			User: "root",
		},
		{
			Host: "127.0.0.1",
			Port: 4000,
			User: "root",
		},
	}

	configsBytes := make([][]byte, 3)
	for i := 0; i < 3; i++ {
		buf := new(bytes.Buffer)
		err := toml.NewEncoder(buf).Encode(configs[i])
		require.NoError(t, err)
		configsBytes[i] = buf.Bytes()
	}
	report.Init(tableDiffs, configsBytes[:2], configsBytes[2])

	// Test CalculateTotal
	mock.ExpectQuery("select sum.*").WillReturnRows(sqlmock.NewRows([]string{"data"}).AddRow("123"))
	mock.ExpectQuery("select sum.*where table_schema=.*").WillReturnRows(sqlmock.NewRows([]string{"data"}).AddRow("456"))
	report.CalculateTotalSize(ctx, db)

	// Test Table Report
	report.SetTableStructCheckResult("test", "tbl", true, false, common.AllTableExistFlag)
	report.SetTableDataCheckResult("test", "tbl", true, 100, 200, 222, 222, &chunk.CID{1, 1, 1, 1, 2})
	report.SetTableMeetError("test", "tbl", errors.New("eeee"))

	payload, err := json.Marshal(report)
	require.NoError(t, err)

	var persisted Report
	require.NoError(t, json.Unmarshal(payload, &persisted))

	newReport := NewReport(task)
	newReport.LoadReport(&persisted)

	require.Equal(t, newReport.TotalSize, int64(0))
	result, ok := newReport.TableResults["test"]["tbl"]
	require.True(t, ok)
	require.Nil(t, result.MeetError)
	require.True(t, result.DataEqual)
	require.True(t, result.StructEqual)

	require.Equal(t, newReport.getSortedTables(), [][]string{{"`atest`.`atbl`", "0", "0"}, {"`ctest`.`atbl`", "0", "0"}, {"`dtest`.`atbl`", "0", "0"}, {"`test`.`tbl`", "222", "222"}})
	require.Equal(t, newReport.getDiffRows(), [][]string{})

	newReport.SetTableStructCheckResult("atest", "atbl", true, false, common.AllTableExistFlag)
	newReport.SetTableDataCheckResult("atest", "atbl", false, 111, 222, 333, 333, &chunk.CID{1, 1, 1, 1, 2})
	require.Equal(t, newReport.getSortedTables(), [][]string{{"`ctest`.`atbl`", "0", "0"}, {"`dtest`.`atbl`", "0", "0"}, {"`test`.`tbl`", "222", "222"}})
	require.Equal(t, newReport.getDiffRows(), [][]string{{"`atest`.`atbl`", "succeed", "true", "+111/-222", "333", "333"}})

	newReport.SetTableStructCheckResult("atest", "atbl", false, false, common.AllTableExistFlag)
	require.Equal(t, newReport.getSortedTables(), [][]string{{"`ctest`.`atbl`", "0", "0"}, {"`dtest`.`atbl`", "0", "0"}, {"`test`.`tbl`", "222", "222"}})
	require.Equal(t, newReport.getDiffRows(), [][]string{{"`atest`.`atbl`", "succeed", "false", "+111/-222", "333", "333"}})

	newReport.SetTableStructCheckResult("ctest", "atbl", false, true, common.AllTableExistFlag)

	newReport.SetTableStructCheckResult("dtest", "atbl", false, true, common.DownstreamTableLackFlag)

	buf := new(bytes.Buffer)
	newReport.Print(buf)
	info := buf.String()
	require.Contains(t, info, "The structure of `atest`.`atbl` is not equal\n")
	require.Contains(t, info, "The data of `atest`.`atbl` is not equal\n")
	require.Contains(t, info, "The structure of `ctest`.`atbl` is not equal, and data-check is skipped\n")
	require.Contains(t, info, "The data of `dtest`.`atbl` does not exist in downstream database\n")
	require.Contains(t, info, "\n"+
		"The rest of tables are all equal.\n\n"+
		"A total of 0 tables have been compared, 0 tables finished, 0 tables failed, 0 tables skipped.\n"+
		"The patch file has been generated in \n\t'output_dir/123456/fix-on-tidb1/'\n"+
		"You can view the comparison details through 'output_dir/sync_diff.log'\n")
}

func TestCalculateTotal(t *testing.T) {
	ctx := context.Background()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	report := NewReport(task)
	createTableSQL := "create table `test`.`tbl`(`a` int, `b` varchar(10), `c` float, `d` datetime, primary key(`a`, `b`))"
	tableInfo, err := utils.GetTableInfoBySQL(createTableSQL, parser.New())
	require.NoError(t, err)

	tableDiffs := []*common.TableDiff{
		{
			Schema:    "test",
			Table:     "tbl",
			Info:      tableInfo,
			Collation: "[123]",
		},
	}
	configs := []*Config{
		{
			Host: "127.0.0.1",
			Port: 3306,
			User: "root",
		},
		{
			Host: "127.0.0.1",
			Port: 3307,
			User: "root",
		},
		{
			Host: "127.0.0.1",
			Port: 4000,
			User: "root",
		},
	}

	configsBytes := make([][]byte, 3)
	for i := 0; i < 3; i++ {
		buf := new(bytes.Buffer)
		err := toml.NewEncoder(buf).Encode(configs[i])
		require.NoError(t, err)
		configsBytes[i] = buf.Bytes()
	}
	report.Init(tableDiffs, configsBytes[:2], configsBytes[2])

	// Normal
	mock.ExpectQuery("select sum.*").WillReturnRows(sqlmock.NewRows([]string{"data"}).AddRow("123"))
	report.CalculateTotalSize(ctx, db)
	require.Equal(t, report.TotalSize, int64(123))
}

func TestPrint(t *testing.T) {
	redactLog := dmlog.IsRedactLogEnabled()
	t.Cleanup(func() { dmlog.SetRedactLog(redactLog) })
	dmlog.SetRedactLog(false)

	report := NewReport(task)
	createTableSQL := "create table `test`.`tbl`(`a` int, `b` varchar(10), `c` float, `d` datetime, primary key(`a`, `b`))"
	tableInfo, err := utils.GetTableInfoBySQL(createTableSQL, parser.New())
	require.NoError(t, err)

	tableDiffs := []*common.TableDiff{
		{
			Schema:    "test",
			Table:     "tbl",
			Info:      tableInfo,
			Collation: "[123]",
		},
		{
			Schema:    "test",
			Table:     "tbl1",
			Info:      tableInfo,
			Collation: "[123]",
		},
	}
	configs := []*Config{
		{
			Host: "127.0.0.1",
			Port: 3306,
			User: "root",
		},
		{
			Host: "127.0.0.1",
			Port: 3307,
			User: "root",
		},
		{
			Host: "127.0.0.1",
			Port: 4000,
			User: "root",
		},
	}

	configsBytes := make([][]byte, 3)
	for i := 0; i < 3; i++ {
		buf := new(bytes.Buffer)
		err := toml.NewEncoder(buf).Encode(configs[i])
		require.NoError(t, err)
		configsBytes[i] = buf.Bytes()
	}
	report.Init(tableDiffs, configsBytes[:2], configsBytes[2])

	var buf *bytes.Buffer
	// All Pass
	report.SetTableStructCheckResult("test", "tbl", true, false, common.AllTableExistFlag)
	report.SetTableDataCheckResult("test", "tbl", true, 0, 0, 22, 22, &chunk.CID{0, 0, 0, 0, 1})
	buf = new(bytes.Buffer)
	report.Print(buf)
	require.Equal(t, buf.String(), "A total of 0 table have been compared and all are equal.\n"+
		"You can view the comparison details through 'output_dir/sync_diff.log'\n")

	// Error
	report.SetTableMeetError("test", "tbl1", errors.New("123"))
	report.SetTableStructCheckResult("test", "tbl1", false, false, common.AllTableExistFlag)
	buf = new(bytes.Buffer)
	report.Print(buf)
	require.Equal(t, buf.String(), "Error in comparison process:\n"+
		"123 error occurred in `test`.`tbl1`\n"+
		"You can view the comparison details through 'output_dir/sync_diff.log'\n")
}

func TestGetSnapshot(t *testing.T) {
	report := NewReport(task)
	createTableSQL1 := "create table `test`.`tbl`(`a` int, `b` varchar(10), `c` float, `d` datetime, primary key(`a`, `b`))"
	tableInfo1, err := utils.GetTableInfoBySQL(createTableSQL1, parser.New())
	require.NoError(t, err)
	createTableSQL2 := "create table `atest`.`tbl`(`a` int, `b` varchar(10), `c` float, `d` datetime, primary key(`a`, `b`))"
	tableInfo2, err := utils.GetTableInfoBySQL(createTableSQL2, parser.New())
	require.NoError(t, err)
	createTableSQL3 := "create table `xtest`.`tbl`(`a` int, `b` varchar(10), `c` float, `d` datetime, primary key(`a`, `b`))"
	tableInfo3, err := utils.GetTableInfoBySQL(createTableSQL3, parser.New())
	require.NoError(t, err)

	tableDiffs := []*common.TableDiff{
		{
			Schema:    "test",
			Table:     "tbl",
			Info:      tableInfo1,
			Collation: "[123]",
		}, {
			Schema:    "atest",
			Table:     "tbl",
			Info:      tableInfo2,
			Collation: "[123]",
		}, {
			Schema:    "xtest",
			Table:     "tbl",
			Info:      tableInfo3,
			Collation: "[123]",
		},
	}
	configs := []*Config{
		{
			Host: "127.0.0.1",
			Port: 3306,
			User: "root",
		},
		{
			Host: "127.0.0.1",
			Port: 3307,
			User: "root",
		},
		{
			Host: "127.0.0.1",
			Port: 4000,
			User: "root",
		},
	}

	configsBytes := make([][]byte, 3)
	for i := 0; i < 3; i++ {
		buf := new(bytes.Buffer)
		err := toml.NewEncoder(buf).Encode(configs[i])
		require.NoError(t, err)
		configsBytes[i] = buf.Bytes()
	}
	report.Init(tableDiffs, configsBytes[:2], configsBytes[2])

	report.SetTableStructCheckResult("test", "tbl", true, false, common.AllTableExistFlag)
	report.SetTableDataCheckResult("test", "tbl", false, 100, 100, 200, 300, &chunk.CID{0, 0, 0, 1, 10})
	report.SetTableDataCheckResult("test", "tbl", true, 0, 0, 300, 300, &chunk.CID{0, 0, 0, 3, 10})
	report.SetTableDataCheckResult("test", "tbl", false, 200, 200, 400, 500, &chunk.CID{0, 0, 0, 3, 10})

	report.SetTableStructCheckResult("atest", "tbl", true, false, common.AllTableExistFlag)
	report.SetTableDataCheckResult("atest", "tbl", false, 100, 100, 500, 600, &chunk.CID{0, 0, 0, 0, 10})
	report.SetTableDataCheckResult("atest", "tbl", true, 0, 0, 600, 600, &chunk.CID{0, 0, 0, 3, 10})
	report.SetTableDataCheckResult("atest", "tbl", false, 200, 200, 700, 800, &chunk.CID{0, 0, 0, 3, 10})

	report.SetTableStructCheckResult("xtest", "tbl", true, false, common.AllTableExistFlag)
	report.SetTableDataCheckResult("xtest", "tbl", false, 100, 100, 800, 900, &chunk.CID{0, 0, 0, 0, 10})
	report.SetTableDataCheckResult("xtest", "tbl", true, 0, 0, 900, 900, &chunk.CID{0, 0, 0, 1, 10})
	report.SetTableDataCheckResult("xtest", "tbl", false, 200, 200, 1000, 1100, &chunk.CID{0, 0, 0, 3, 10})

	reportSnap, err := report.GetSnapshot(&chunk.CID{0, 0, 0, 1, 10}, "test", "tbl")
	require.NoError(t, err)
	require.Equal(t, reportSnap.TotalSize, report.TotalSize)
	require.Equal(t, reportSnap.Result, report.Result)
	for key, value := range report.TableResults {
		if _, ok := reportSnap.TableResults[key]; !ok {
			v, ok := value["tbl"]
			require.True(t, ok)
			require.Equal(t, v.Schema, "atest")
			continue
		}

		if _, ok := reportSnap.TableResults[key]["tbl"]; !ok {
			require.Equal(t, key, "atest")
			continue
		}

		v1 := value["tbl"]
		v2 := reportSnap.TableResults[key]["tbl"]
		require.Equal(t, v1.Schema, v2.Schema)
		require.Equal(t, v1.Table, v2.Table)
		require.Equal(t, v1.StructEqual, v2.StructEqual)
		require.Equal(t, v1.DataEqual, v2.DataEqual)
		require.Equal(t, v1.MeetError, v2.MeetError)

		chunkMap1 := v1.ChunkMap
		chunkMap2 := v2.ChunkMap
		for id, r1 := range chunkMap1 {
			sid := new(chunk.CID)
			if _, ok := chunkMap2[id]; !ok {
				require.NoError(t, sid.FromString(id))
				require.Equal(t, sid.Compare(&chunk.CID{0, 0, 0, 3, 10}), 0)
				continue
			}
			require.NoError(t, sid.FromString(id))
			require.True(t, sid.Compare(&chunk.CID{0, 0, 0, 1, 10}) <= 0)
			r2 := chunkMap2[id]
			require.Equal(t, r1.RowsAdd, r2.RowsAdd)
			require.Equal(t, r1.RowsDelete, r2.RowsDelete)
		}

	}
}

func TestCommitSummary(t *testing.T) {
	outputDir := "./"
	report := NewReport(&config.TaskConfig{OutputDir: outputDir, FixDir: task.FixDir})
	createTableSQL1 := "create table `test`.`tbl`(`a` int, `b` varchar(10), `c` float, `d` datetime, primary key(`a`, `b`))"
	tableInfo1, err := utils.GetTableInfoBySQL(createTableSQL1, parser.New())
	require.NoError(t, err)
	createTableSQL2 := "create table `atest`.`tbl`(`a` int, `b` varchar(10), `c` float, `d` datetime, primary key(`a`, `b`))"
	tableInfo2, err := utils.GetTableInfoBySQL(createTableSQL2, parser.New())
	require.NoError(t, err)
	createTableSQL3 := "create table `xtest`.`tbl`(`a` int, `b` varchar(10), `c` float, `d` datetime, primary key(`a`, `b`))"
	tableInfo3, err := utils.GetTableInfoBySQL(createTableSQL3, parser.New())
	require.NoError(t, err)
	createTableSQL4 := "create table `xtest`.`tb1`(`a` int, `b` varchar(10), `c` float, `d` datetime, primary key(`a`, `b`))"
	tableInfo4, err := utils.GetTableInfoBySQL(createTableSQL4, parser.New())
	require.NoError(t, err)
	tableDiffs := []*common.TableDiff{
		{
			Schema:    "test",
			Table:     "tbl",
			Info:      tableInfo1,
			Collation: "[123]",
		}, {
			Schema:    "atest",
			Table:     "tbl",
			Info:      tableInfo2,
			Collation: "[123]",
		}, {
			Schema:    "xtest",
			Table:     "tbl",
			Info:      tableInfo3,
			Collation: "[123]",
		}, {
			Schema:    "ytest",
			Table:     "tbl",
			Info:      tableInfo3,
			Collation: "[123]",
		}, {
			Schema:    "xtest",
			Table:     "tb1",
			Info:      tableInfo4,
			Collation: "[123]",
		}, {
			Schema:    "xtest",
			Table:     "tb2",
			Info:      tableInfo4,
			Collation: "[123]",
		},
	}
	configs := []*Config{
		{
			Host: "127.0.0.1",
			Port: 3306,
			User: "root",
		},
		{
			Host: "127.0.0.1",
			Port: 3307,
			User: "root",
		},
		{
			Host: "127.0.0.1",
			Port: 4000,
			User: "root",
		},
	}

	configsBytes := make([][]byte, 3)
	for i := 0; i < 3; i++ {
		buf := new(bytes.Buffer)
		err := toml.NewEncoder(buf).Encode(configs[i])
		require.NoError(t, err)
		configsBytes[i] = buf.Bytes()
	}
	report.Init(tableDiffs, configsBytes[:2], configsBytes[2])

	report.SetTableStructCheckResult("test", "tbl", true, false, common.AllTableExistFlag)
	report.SetTableDataCheckResult("test", "tbl", true, 100, 200, 400, 400, &chunk.CID{0, 0, 0, 1, 10})

	report.SetTableStructCheckResult("atest", "tbl", true, false, common.AllTableExistFlag)
	report.SetTableDataCheckResult("atest", "tbl", false, 100, 200, 500, 600, &chunk.CID{0, 0, 0, 2, 10})

	report.SetTableStructCheckResult("xtest", "tbl", false, false, common.AllTableExistFlag)
	report.SetTableDataCheckResult("xtest", "tbl", false, 100, 200, 600, 700, &chunk.CID{0, 0, 0, 3, 10})

	report.SetTableStructCheckResult("xtest", "tb1", false, true, common.UpstreamTableLackFlag)
	report.SetTableDataCheckResult("xtest", "tb1", false, 0, 200, 0, 200, &chunk.CID{0, 0, 0, 4, 10})

	report.SetTableStructCheckResult("xtest", "tb2", false, true, common.DownstreamTableLackFlag)
	report.SetTableDataCheckResult("xtest", "tb2", false, 100, 0, 100, 0, &chunk.CID{0, 0, 0, 5, 10})

	err = report.CommitSummary()
	require.NoError(t, err)
	filename := path.Join(outputDir, "summary.txt")
	file, err := os.Open(filename)
	require.NoError(t, err)

	p := make([]byte, 2048)
	file.Read(p)
	str := string(p)
	require.Contains(t, str, "Summary\n\n\n\n"+
		"Source Database\n\n\n\n"+
		"host = \"127.0.0.1\"\n"+
		"port = 3306\n"+
		"user = \"root\"\n\n"+
		"host = \"127.0.0.1\"\n"+
		"port = 3307\n"+
		"user = \"root\"\n\n"+
		"Target Databases\n\n\n\n"+
		"host = \"127.0.0.1\"\n"+
		"port = 4000\n"+
		"user = \"root\"\n\n"+
		"Comparison Result\n\n\n\n"+
		"The table structure and data in following tables are equivalent\n\n"+
		"+---------------+---------+-----------+\n"+
		"|     TABLE     | UPCOUNT | DOWNCOUNT |\n"+
		"+---------------+---------+-----------+\n"+
		"| `test`.`tbl`  |     400 |       400 |\n"+
		"| `ytest`.`tbl` |       0 |         0 |\n"+
		"+---------------+---------+-----------+\n\n\n"+
		"The following tables contains inconsistent data\n\n"+
		"+---------------+---------+--------------------+----------------+---------+-----------+\n"+
		"|     TABLE     | RESULT  | STRUCTURE EQUALITY | DATA DIFF ROWS | UPCOUNT | DOWNCOUNT |\n"+
		"+---------------+---------+--------------------+----------------+---------+-----------+\n")
	require.Contains(t, str,
		"| `atest`.`tbl` | succeed | true               | +100/-200      |     500 |       600 |\n")
	require.Contains(t, str,
		"| `xtest`.`tbl` | succeed | false              | +100/-200      |     600 |       700 |\n")
	require.Contains(t, str,
		"| `xtest`.`tb1` | skipped | false              | +0/-200        |       0 |       200 |\n")
	require.Contains(t, str,
		"| `xtest`.`tb2` | skipped | false              | +100/-0        |     100 |         0 |\n")

	file.Close()
	err = os.Remove(filename)
	require.NoError(t, err)
}

func TestLoadReportRecomputesResultFromSerializedTableResults(t *testing.T) {
	report := NewReport(task)
	createTableSQL := "create table `test`.`tbl`(`a` int primary key, `b` int)"
	tableInfo, err := utils.GetTableInfoBySQL(createTableSQL, parser.New())
	require.NoError(t, err)

	tableDiffs := []*common.TableDiff{{
		Schema: "test",
		Table:  "tbl",
		Info:   tableInfo,
	}}
	report.Init(tableDiffs, nil, nil)
	report.SetTableStructCheckResult("test", "tbl", true, false, common.AllTableExistFlag)
	report.SetTableDataCheckResult("test", "tbl", false, 1, 0, 10, 11, &chunk.CID{0, 0, 0, 0, 1})
	report.SetTableMeetError("test", "tbl", errors.New("transient"))

	payload, err := json.Marshal(report)
	require.NoError(t, err)

	var loaded Report
	require.NoError(t, json.Unmarshal(payload, &loaded))
	require.Empty(t, loaded.Result)
	require.Nil(t, loaded.TableResults["test"]["tbl"].MeetError)

	resumed := NewReport(task)
	resumed.Init(tableDiffs, nil, nil)
	resumed.LoadReport(&loaded)

	require.Equal(t, Fail, resumed.Result)
	require.Nil(t, resumed.TableResults["test"]["tbl"].MeetError)
	require.False(t, resumed.TableResults["test"]["tbl"].DataEqual)
}

func TestCommitSummaryComparisonErrors(t *testing.T) {
	redact := dmlog.IsRedactLogEnabled()
	t.Cleanup(func() { dmlog.SetRedactLog(redact) })
	dmlog.SetRedactLog(false)

	dir := t.TempDir()
	r := NewReport(&config.TaskConfig{OutputDir: dir})
	r.Init([]*common.TableDiff{
		{Schema: "shop", Table: "orders"},
		{Schema: "shop", Table: "items"},
	}, nil, nil)
	r.SetTableMeetError("shop", "orders", errors.New("No database selected"))
	r.SetTableMeetError("shop", "items", errors.New("checksum failed"))

	require.NoError(t, r.CommitSummary())
	data, err := os.ReadFile(path.Join(dir, "summary.txt"))
	require.NoError(t, err)
	require.Contains(t, string(data), "Comparison failed for the following tables:\n"+
		"`shop`.`items`: checksum failed\n`shop`.`orders`: No database selected\n")
	require.NotContains(t, string(data), "equivalent")
	require.NotContains(t, string(data), "UPCOUNT")
	require.Zero(t, r.PassNum)

	dmlog.SetRedactLog(true)
	require.NoError(t, r.CommitSummary())
	data, err = os.ReadFile(path.Join(dir, "summary.txt"))
	require.NoError(t, err)
	require.Contains(t, string(data), "`shop`.`orders`: details redacted")
	require.NotContains(t, string(data), "No database selected")
}

func TestCommitSummaryMixedResults(t *testing.T) {
	dir := t.TempDir()
	r := NewReport(&config.TaskConfig{OutputDir: dir})
	r.Init([]*common.TableDiff{
		{Schema: "shop", Table: "matched"},
		{Schema: "shop", Table: "changed"},
		{Schema: "shop", Table: "orders"},
		{Schema: "shop", Table: "missing"},
	}, nil, nil)
	r.SetTableStructCheckResult("shop", "changed", false, false, common.AllTableExistFlag)
	// A later error takes precedence over a partial comparison.
	r.SetTableStructCheckResult("shop", "orders", false, false, common.AllTableExistFlag)
	r.SetTableMeetError("shop", "orders", errors.New("checksum failed"))

	require.NoError(t, r.CommitSummary())
	data, err := os.ReadFile(path.Join(dir, "summary.txt"))
	require.NoError(t, err)
	summary := string(data)
	require.NotContains(t, summary, "equivalent")
	require.Contains(t, summary, "`shop`.`orders`: ")
	require.Equal(t, 1, strings.Count(summary, "`shop`.`orders`"))
	require.Contains(t, summary, "| `shop`.`matched`")
	require.Contains(t, summary, "| `shop`.`changed`")
	require.Equal(t, int32(1), r.FailedNum)

	r.SetTableStructCheckResult("shop", "missing", false, true, common.DownstreamTableLackFlag)
	require.NoError(t, r.CommitSummary())
	data, err = os.ReadFile(path.Join(dir, "summary.txt"))
	require.NoError(t, err)
	require.Contains(t, string(data), "| `shop`.`missing` | skipped")
	require.Equal(t, int32(1), r.PassNum)
	require.Equal(t, int32(1), r.FailedNum)
	require.Equal(t, int32(1), r.SkippedNum)

	var out bytes.Buffer
	require.NoError(t, r.Print(&out))
	require.Contains(t, out.String(), "error occurred in `shop`.`orders`")
	require.NotContains(t, out.String(), "The rest of tables are all equal")
}

// summaryBlock returns the non-empty lines of the section whose heading line
// equals title, from the line after the heading up to the blank line that ends
// the section.
func summaryBlock(t *testing.T, summary, title string) []string {
	t.Helper()
	lines := strings.Split(summary, "\n")
	for i, line := range lines {
		if line != title {
			continue
		}
		block := make([]string, 0)
		for _, next := range lines[i+1:] {
			if next == "" {
				if len(block) > 0 {
					break
				}
				continue
			}
			block = append(block, next)
		}
		require.NotEmpty(t, block, "summary.txt section %q is empty", title)
		return block
	}
	require.FailNow(t, "summary.txt has no section", "title %q not found in:\n%s", title, summary)
	return nil
}

// summaryTableRows returns the data rows of the table of a summary section as
// trimmed cells, so a check reads cells instead of searching free text.
func summaryTableRows(t *testing.T, block []string) [][]string {
	t.Helper()
	rows := make([][]string, 0)
	for _, line := range block {
		if !strings.HasPrefix(line, "|") {
			continue
		}
		cells := strings.Split(strings.Trim(line, "|"), "|")
		for i := range cells {
			cells[i] = strings.TrimSpace(cells[i])
		}
		if strings.EqualFold(cells[0], "TABLE") {
			continue
		}
		rows = append(rows, cells)
	}
	require.NotEmpty(t, rows, "summary.txt section has no table rows: %v", block)
	return rows
}

// TestCommitSummaryDoesNotReportNotComparedTableAsEqual covers the review of pull request
// #13157 (discussion r5100728373): tables after a comparison error are never compared and
// keep the defaults of Init. Once marked as not compared, summary.txt must not list them as
// matching or count them as passing, both with and without the earlier structure check.
func TestCommitSummaryDoesNotReportNotComparedTableAsEqual(t *testing.T) {
	redact := dmlog.IsRedactLogEnabled()
	t.Cleanup(func() { dmlog.SetRedactLog(redact) })
	dmlog.SetRedactLog(false)

	for _, tc := range []struct {
		name          string
		structChecked bool
	}{
		{name: "data_only"},
		{name: "struct_checked", structChecked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			r := NewReport(&config.TaskConfig{OutputDir: dir})
			r.Init([]*common.TableDiff{
				{Schema: "shop", Table: "orders"},
				{Schema: "shop", Table: "items"},
			}, nil, nil)
			if tc.structChecked {
				r.SetTableStructCheckResult("shop", "orders", true, false, common.AllTableExistFlag)
				r.SetTableStructCheckResult("shop", "items", true, false, common.AllTableExistFlag)
			}
			r.SetTableMeetError("shop", "orders", errors.New("No database selected"))
			r.MarkTableNotCompared("shop", "items")

			require.NoError(t, r.CommitSummary())
			data, err := os.ReadFile(path.Join(dir, "summary.txt"))
			require.NoError(t, err)
			summary := string(data)

			failed := summaryBlock(t, summary, "Comparison failed for the following tables:")
			require.Equal(t, []string{"`shop`.`orders`: No database selected"}, failed)

			notCompared := summaryBlock(t, summary, "The following tables were not compared")
			require.Equal(t, [][]string{{"`shop`.`items`", "not compared", "-", "-", "-", "-"}}, summaryTableRows(t, notCompared))

			require.NotContains(t, summary, "equivalent")
			require.NotContains(t, summary, "matching structure and data")
			require.Equal(t, 1, strings.Count(summary, "`shop`.`items`"))
			require.Zero(t, r.PassNum)
			require.Zero(t, r.FailedNum)
			require.Zero(t, r.SkippedNum)

			var out bytes.Buffer
			require.NoError(t, r.Print(&out))
			require.Contains(t, out.String(), "`shop`.`items` was not compared")
			require.NotContains(t, out.String(), "The rest of tables are all equal")
		})
	}
}

// TestCommitSummaryKeepsComparedTablesAndSkipsExcludedTables covers a run that stops on an
// error after a compared empty table, a matched table, a changed table and missing tables
// were handled, and after some remaining tables were marked not compared. Compared results
// and tables excluded from marking (structure difference, missing side, own error) keep
// their own result.
func TestCommitSummaryKeepsComparedTablesAndSkipsExcludedTables(t *testing.T) {
	redact := dmlog.IsRedactLogEnabled()
	t.Cleanup(func() { dmlog.SetRedactLog(redact) })
	dmlog.SetRedactLog(false)

	dir := t.TempDir()
	r := NewReport(&config.TaskConfig{OutputDir: dir})
	r.Init([]*common.TableDiff{
		{Schema: "shop", Table: "empty"},
		{Schema: "shop", Table: "matched"},
		{Schema: "shop", Table: "changed"},
		{Schema: "shop", Table: "missing"},
		{Schema: "shop", Table: "missing2"},
		{Schema: "shop", Table: "ignored"},
		{Schema: "shop", Table: "structDiff"},
		{Schema: "shop", Table: "orders"},
		{Schema: "shop", Table: "items"},
		{Schema: "shop", Table: "late"},
	}, nil, nil)
	for _, table := range []string{"empty", "matched", "changed", "orders", "items", "late"} {
		r.SetTableStructCheckResult("shop", table, true, false, common.AllTableExistFlag)
	}
	r.SetTableStructCheckResult("shop", "missing", false, true, common.DownstreamTableLackFlag)
	r.SetTableStructCheckResult("shop", "missing2", false, true, common.UpstreamTableLackFlag)
	r.SetTableStructCheckResult("shop", "ignored", false, true, common.AllTableExistFlag)
	r.SetTableStructCheckResult("shop", "structDiff", false, false, common.AllTableExistFlag)
	r.SetTableDataCheckResult("shop", "empty", true, 0, 0, 0, 0, &chunk.CID{TableIndex: 0, ChunkCnt: 1})
	r.SetTableDataCheckResult("shop", "matched", true, 0, 0, 3, 3, &chunk.CID{TableIndex: 1, ChunkCnt: 1})
	r.SetTableDataCheckResult("shop", "changed", false, 1, 2, 4, 3, &chunk.CID{TableIndex: 2, ChunkCnt: 1})
	r.SetTableMeetError("shop", "orders", errors.New("checksum failed"))

	for _, table := range []string{"items", "late"} {
		r.MarkTableNotCompared("shop", table)
	}
	// These tables must keep their existing result instead of being marked.
	for _, table := range []string{"ignored", "missing", "missing2", "structDiff", "orders"} {
		r.MarkTableNotCompared("shop", table)
	}

	require.NoError(t, r.CommitSummary())
	data, err := os.ReadFile(path.Join(dir, "summary.txt"))
	require.NoError(t, err)
	summary := string(data)

	failed := summaryBlock(t, summary, "Comparison failed for the following tables:")
	require.Equal(t, []string{"`shop`.`orders`: checksum failed"}, failed)

	notCompared := summaryBlock(t, summary, "The following tables were not compared")
	require.Equal(t, [][]string{
		{"`shop`.`items`", "not compared", "-", "-", "-", "-"},
		{"`shop`.`late`", "not compared", "-", "-", "-", "-"},
	}, summaryTableRows(t, notCompared))

	inconsistent := summaryBlock(t, summary, "The following tables contains inconsistent data")
	require.ElementsMatch(t, [][]string{
		{"`shop`.`changed`", "succeed", "true", "+1/-2", "4", "3"},
		{"`shop`.`missing`", "skipped", "false", "+0/-0", "0", "0"},
		{"`shop`.`missing2`", "skipped", "false", "+0/-0", "0", "0"},
		{"`shop`.`ignored`", "succeed", "false", "+0/-0", "0", "0"},
		{"`shop`.`structDiff`", "succeed", "false", "+0/-0", "0", "0"},
	}, summaryTableRows(t, inconsistent))

	equal := summaryBlock(t, summary, "Tables with matching structure and data:")
	require.Equal(t, [][]string{
		{"`shop`.`empty`", "0", "0"},
		{"`shop`.`matched`", "3", "3"},
	}, summaryTableRows(t, equal))

	require.NotContains(t, summary, "equivalent")
	for _, name := range []string{"empty", "matched", "changed", "missing", "missing2", "ignored", "structDiff", "orders", "items", "late"} {
		require.Equal(t, 1, strings.Count(summary, "`shop`.`"+name+"`"), "%s is listed once", name)
	}
	require.Equal(t, int32(2), r.PassNum)
	require.Equal(t, int32(3), r.FailedNum)
	require.Equal(t, int32(2), r.SkippedNum)

	var out bytes.Buffer
	require.NoError(t, r.Print(&out))
	require.Contains(t, out.String(), "checksum failed error occurred in `shop`.`orders`")
	require.Contains(t, out.String(), "`shop`.`items` was not compared")
	require.Contains(t, out.String(), "`shop`.`late` was not compared")
	for _, name := range []string{"empty", "matched", "changed", "missing", "missing2", "ignored", "structDiff"} {
		require.NotContains(t, out.String(), "`shop`.`"+name+"` was not compared")
	}
	require.NotContains(t, out.String(), "The rest of tables are all equal")
}

// TestMarkTableNotComparedClearedByResultAndNormalOutput checks that recording a result clears
// an earlier not-compared mark and that runs without marked tables keep the normal output.
func TestMarkTableNotComparedClearedByResultAndNormalOutput(t *testing.T) {
	redact := dmlog.IsRedactLogEnabled()
	t.Cleanup(func() { dmlog.SetRedactLog(redact) })
	dmlog.SetRedactLog(false)

	t.Run("cleared_by_result", func(t *testing.T) {
		dir := t.TempDir()
		r := NewReport(&config.TaskConfig{OutputDir: dir})
		r.Init([]*common.TableDiff{
			{Schema: "shop", Table: "orders"},
			{Schema: "shop", Table: "items"},
		}, nil, nil)
		r.SetTableStructCheckResult("shop", "orders", true, false, common.AllTableExistFlag)
		r.SetTableStructCheckResult("shop", "items", true, false, common.AllTableExistFlag)
		r.MarkTableNotCompared("shop", "orders")
		r.SetTableMeetError("shop", "orders", errors.New("checksum failed"))
		r.MarkTableNotCompared("shop", "items")
		r.SetTableDataCheckResult("shop", "items", true, 0, 0, 2, 2, &chunk.CID{TableIndex: 1, ChunkCnt: 1})

		require.NoError(t, r.CommitSummary())
		data, err := os.ReadFile(path.Join(dir, "summary.txt"))
		require.NoError(t, err)
		summary := string(data)
		require.Contains(t, summary, "`shop`.`orders`: checksum failed")
		require.NotContains(t, summary, "The following tables were not compared")
		equal := summaryBlock(t, summary, "Tables with matching structure and data:")
		require.Equal(t, [][]string{{"`shop`.`items`", "2", "2"}}, summaryTableRows(t, equal))
		require.Equal(t, int32(1), r.PassNum)
		require.Zero(t, r.FailedNum)
		require.Zero(t, r.SkippedNum)
	})

	t.Run("all_tables_reported", func(t *testing.T) {
		dir := t.TempDir()
		r := NewReport(&config.TaskConfig{OutputDir: dir})
		r.Init([]*common.TableDiff{
			{Schema: "shop", Table: "empty"},
			{Schema: "shop", Table: "matched"},
		}, nil, nil)
		r.SetTableStructCheckResult("shop", "empty", true, false, common.AllTableExistFlag)
		r.SetTableStructCheckResult("shop", "matched", true, false, common.AllTableExistFlag)
		r.SetTableDataCheckResult("shop", "empty", true, 0, 0, 0, 0, &chunk.CID{TableIndex: 0, ChunkCnt: 1})
		r.SetTableDataCheckResult("shop", "matched", true, 0, 0, 2, 2, &chunk.CID{TableIndex: 1, ChunkCnt: 1})
		require.NoError(t, r.CommitSummary())
		data, err := os.ReadFile(path.Join(dir, "summary.txt"))
		require.NoError(t, err)
		summary := string(data)
		require.Contains(t, summary, "The table structure and data in following tables are equivalent")
		require.Contains(t, summary, "UPCOUNT")
		require.NotContains(t, summary, "STRUCTURE EQUALITY")
		require.NotContains(t, summary, "not compared")
		require.Equal(t, [][]string{
			{"`shop`.`empty`", "0", "0"},
			{"`shop`.`matched`", "2", "2"},
		}, summaryTableRows(t, summaryBlock(t, summary, "The table structure and data in following tables are equivalent")))
		require.Equal(t, int32(2), r.PassNum)
		require.Zero(t, r.FailedNum)
		require.Zero(t, r.SkippedNum)
		var out bytes.Buffer
		require.NoError(t, r.Print(&out))
		require.Contains(t, out.String(), "A total of 2 table have been compared and all are equal.")
		require.NotContains(t, out.String(), "not compared")
	})

	t.Run("structure_only", func(t *testing.T) {
		dir := t.TempDir()
		r := NewReport(&config.TaskConfig{OutputDir: dir})
		r.Init([]*common.TableDiff{
			{Schema: "shop", Table: "first"},
			{Schema: "shop", Table: "second"},
		}, nil, nil)
		r.SetTableStructCheckResult("shop", "first", true, false, common.AllTableExistFlag)
		r.SetTableStructCheckResult("shop", "second", true, false, common.AllTableExistFlag)
		require.NoError(t, r.CommitSummary())
		data, err := os.ReadFile(path.Join(dir, "summary.txt"))
		require.NoError(t, err)
		summary := string(data)
		require.Contains(t, summary, "The table structure and data in following tables are equivalent")
		require.NotContains(t, summary, "not compared")
		require.Equal(t, int32(2), r.PassNum)
	})
}

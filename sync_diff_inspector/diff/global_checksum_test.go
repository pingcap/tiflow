// Copyright 2026 PingCAP, Inc.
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

package diff

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/pingcap/errors"
	"github.com/pingcap/log"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/util/dbutil"
	dmlog "github.com/pingcap/tiflow/dm/pkg/log"
	"github.com/pingcap/tiflow/sync_diff_inspector/checkpoints"
	"github.com/pingcap/tiflow/sync_diff_inspector/chunk"
	"github.com/pingcap/tiflow/sync_diff_inspector/config"
	"github.com/pingcap/tiflow/sync_diff_inspector/progress"
	"github.com/pingcap/tiflow/sync_diff_inspector/report"
	"github.com/pingcap/tiflow/sync_diff_inspector/source"
	"github.com/pingcap/tiflow/sync_diff_inspector/source/common"
	"github.com/pingcap/tiflow/sync_diff_inspector/splitter"
	"github.com/pingcap/tiflow/sync_diff_inspector/utils"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest"
)

type mockChecksumIterator struct {
	chunks []*chunk.Range
	next   int
}

func (m *mockChecksumIterator) Next() (*chunk.Range, error) {
	if m.next >= len(m.chunks) {
		return nil, nil
	}
	c := m.chunks[m.next]
	m.next++
	return c.Clone(), nil
}

func (m *mockChecksumIterator) Close() {}

type mockChecksumSource struct {
	iterator  *mockChecksumIterator
	iterators map[int]*mockChecksumIterator

	startRange   *splitter.RangeInfo
	tables       []*common.TableDiff
	infos        map[int]*source.ChecksumInfo
	infosByTable map[int]map[int]*source.ChecksumInfo
	// barriers maps chunk index to a channel that must be closed before
	// GetCountAndMD5 returns for that chunk. Used for deterministic ordering.
	barriers map[int]<-chan struct{}
	// onCalled is invoked with the chunk index when GetCountAndMD5 starts.
	onCalled         func(idx int)
	getIteratorCalls []int
}

func (m *mockChecksumSource) getIterator(
	tableIndex int,
	startRange *splitter.RangeInfo,
) (*mockChecksumIterator, int, error) {
	if startRange != nil {
		m.startRange = startRange.Copy()
	} else {
		m.startRange = nil
	}
	m.getIteratorCalls = append(m.getIteratorCalls, tableIndex)
	if m.iterators != nil {
		iter, ok := m.iterators[tableIndex]
		if !ok {
			return nil, 0, fmt.Errorf("missing iterator for table %d", tableIndex)
		}
		return iter, len(iter.chunks), nil
	}
	return m.iterator, len(m.iterator.chunks), nil
}

func (m *mockChecksumSource) GetTableAnalyzer() source.TableAnalyzer {
	return nil
}

func (m *mockChecksumSource) GetRangeIterator(context.Context, *splitter.RangeInfo, source.TableAnalyzer, int) (source.RangeIterator, error) {
	return nil, nil
}

func (m *mockChecksumSource) GetCountAndMD5(ctx context.Context, tableRange *splitter.RangeInfo) *source.ChecksumInfo {
	tableIdx := tableRange.ChunkRange.Index.TableIndex
	idx := tableRange.ChunkRange.Index.ChunkIndex
	if m.onCalled != nil {
		m.onCalled(idx)
	}
	if ch, ok := m.barriers[idx]; ok {
		select {
		case <-ctx.Done():
			return &source.ChecksumInfo{Err: ctx.Err()}
		case <-ch:
		}
	}
	infos := m.infos
	if m.infosByTable != nil {
		var ok bool
		infos, ok = m.infosByTable[tableIdx]
		if !ok {
			return &source.ChecksumInfo{Err: fmt.Errorf("missing checksum infos for table %d", tableIdx)}
		}
	}
	info, ok := infos[idx]
	if !ok {
		return &source.ChecksumInfo{Err: fmt.Errorf("missing checksum info for table %d chunk %d", tableIdx, idx)}
	}
	ret := *info
	return &ret
}

func (m *mockChecksumSource) GetCountForLackTable(context.Context, *splitter.RangeInfo) int64 {
	return 0
}

func (m *mockChecksumSource) GetRowsIterator(context.Context, *splitter.RangeInfo) (source.RowDataIterator, error) {
	return nil, nil
}

func (m *mockChecksumSource) GenerateFixSQL(source.DMLType, map[string]*dbutil.ColumnData, map[string]*dbutil.ColumnData, int) string {
	return ""
}

func (m *mockChecksumSource) GetTables() []*common.TableDiff {
	return m.tables
}

func (m *mockChecksumSource) GetSourceStructInfo(context.Context, int) ([]*model.TableInfo, error) {
	return nil, nil
}

func (m *mockChecksumSource) GetDB() *sql.DB {
	return nil
}

func (m *mockChecksumSource) GetSnapshot() string {
	return ""
}

func (m *mockChecksumSource) Close() {}

func (m *mockChecksumSource) GetGlobalChecksumIterator(
	_ context.Context,
	tableIndex int,
	startRange *splitter.RangeInfo,
) (splitter.ChunkIterator, int, error) {
	return m.getIterator(tableIndex, startRange)
}

func newChecksumChunk(idx int) *chunk.Range {
	return &chunk.Range{
		Index: &chunk.CID{
			ChunkIndex: idx,
			ChunkCnt:   2,
		},
	}
}

func TestGetSourceGlobalChecksumKeepsCheckpointOrder(t *testing.T) {
	df := &Diff{checkThreadCount: 2}
	state := &checkpoints.ChecksumSourceState{}

	// Use a channel barrier to deterministically force chunk 0 to complete
	// after chunk 1, without relying on wall-clock timing.
	chunk1Started := make(chan struct{})
	src := &mockChecksumSource{
		iterator: &mockChecksumIterator{
			chunks: []*chunk.Range{newChecksumChunk(0), newChecksumChunk(1)},
		},
		infos: map[int]*source.ChecksumInfo{
			0: {Count: 5, Checksum: 7},
			1: {Count: 11, Checksum: 13},
		},
		barriers: map[int]<-chan struct{}{
			0: chunk1Started, // chunk 0 waits until chunk 1 has started
		},
		onCalled: func(idx int) {
			if idx == 1 {
				close(chunk1Started)
			}
		},
	}

	iter, _, err := src.GetGlobalChecksumIterator(context.Background(), 0, nil)
	require.NoError(t, err)

	count, checksum, err := df.getSourceGlobalChecksum(context.Background(), src, 0, iter, state, "")
	require.NoError(t, err)
	require.Equal(t, int64(16), count)
	require.Equal(t, uint64(10), checksum)

	require.Equal(t, int64(16), state.Count)
	require.Equal(t, uint64(10), state.Checksum)
	require.NotNil(t, state.LastRange)
	require.Equal(t, 1, state.LastRange.Index.ChunkIndex)
}

func TestGetSourceGlobalChecksumResumeFromLastRange(t *testing.T) {
	lastRange := newChecksumChunk(3)
	state := &checkpoints.ChecksumSourceState{
		LastRange: lastRange,
		Count:     9,
		Checksum:  12,
	}

	src := &mockChecksumSource{
		iterator: &mockChecksumIterator{},
		infos:    map[int]*source.ChecksumInfo{},
	}
	df := &Diff{checkThreadCount: 1}

	iter, _, err := src.GetGlobalChecksumIterator(context.Background(), 0, &splitter.RangeInfo{ChunkRange: lastRange.Clone()})
	require.NoError(t, err)

	count, checksum, err := df.getSourceGlobalChecksum(context.Background(), src, 0, iter, state, "")
	require.NoError(t, err)
	require.Equal(t, int64(9), count)
	require.Equal(t, uint64(12), checksum)

	require.NotNil(t, src.startRange)
	require.NotNil(t, src.startRange.ChunkRange)
	require.Equal(t, 3, src.startRange.ChunkRange.Index.ChunkIndex)
	require.NotSame(t, state.LastRange, src.startRange.ChunkRange)
}

// queryChecksumSource keeps chunk scheduling in memory while using the real
// checksum query path, so this test covers logging across package boundaries.
type queryChecksumSource struct {
	*mockChecksumSource
	db *sql.DB
}

func (s *queryChecksumSource) GetCountAndMD5(ctx context.Context, r *splitter.RangeInfo) *source.ChecksumInfo {
	table := s.tables[r.GetTableIndex()]
	c := r.GetChunk()
	count, checksum, err := utils.GetCountAndMD5Checksum(ctx, s.db, table.Schema, table.Table, table.Info, c.Where, "", c.Args)
	return &source.ChecksumInfo{Count: count, Checksum: checksum, Err: err}
}

func TestGlobalChecksumRedaction(t *testing.T) {
	previous := dmlog.IsRedactLogEnabled()
	t.Cleanup(func() { dmlog.SetRedactLog(previous) })
	tableInfo, err := utils.GetTableInfoBySQL("CREATE TABLE test.tbl (id varchar(100) DEFAULT 'private-default')", parser.New())
	require.NoError(t, err)
	queryErr := &mysql.MySQLError{Number: 1064, Message: "syntax error near 'private-range'"}
	for _, failQuery := range []bool{false, true} {
		for _, redact := range []bool{false, true} {
			t.Run(fmt.Sprintf("query-error=%t/redact=%t", failQuery, redact), func(t *testing.T) {
				dmlog.SetRedactLog(redact)
				logs := new(zaptest.Buffer)
				level := zap.NewAtomicLevelAt(zap.DebugLevel)
				core := zapcore.NewCore(zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()), logs, level)
				t.Cleanup(log.ReplaceGlobals(zap.New(core), &log.ZapProperties{Core: core, Syncer: logs, Level: level}))

				db, mock, err := sqlmock.New()
				require.NoError(t, err)
				defer db.Close()
				query := mock.ExpectQuery("SELECT COUNT.*FROM `test`\\.`tbl` WHERE `id` != 'private-range' AND `id` > \\?;").WithArgs("private-bound")
				if failQuery {
					query.WillReturnError(queryErr)
				} else {
					query.WillReturnRows(sqlmock.NewRows([]string{"CNT", "CHECKSUM"}).AddRow(17, 19))
				}
				tables := []*common.TableDiff{{Schema: "test", Table: "tbl", Info: tableInfo}}
				newSource := func() *mockChecksumSource {
					return &mockChecksumSource{
						iterator: &mockChecksumIterator{chunks: []*chunk.Range{{
							Index: &chunk.CID{ChunkCnt: 1}, Where: "`id` != 'private-range' AND `id` > ?", Args: []any{"private-bound"},
						}}},
						tables: tables, infos: map[int]*source.ChecksumInfo{0: {Count: 17, Checksum: 19}},
					}
				}
				checkpointDir := t.TempDir()
				df := &Diff{
					upstream: &queryChecksumSource{mockChecksumSource: newSource(), db: db}, downstream: newSource(),
					checkThreadCount: 1, cp: new(checkpoints.Checkpoint),
					report: report.NewReport(&config.TaskConfig{OutputDir: checkpointDir}), CheckpointDir: checkpointDir,
				}
				df.report.Init(tables, nil, nil)
				var output bytes.Buffer
				progress.Init(1, 0)
				progress.SetOutput(&output)
				require.NoError(t, df.equalByGlobalChecksum(context.Background()))
				progress.Close()
				require.NoError(t, df.report.Print(&output))
				require.NoError(t, mock.ExpectationsWereMet())
				result := df.report.TableResults["test"]["tbl"]
				if failQuery {
					require.Same(t, queryErr, errors.Cause(result.MeetError))
				} else {
					require.Nil(t, result.MeetError)
					require.True(t, result.DataEqual)
					require.Equal(t, int64(17), result.UpCount)
					require.Equal(t, result.UpCount, result.DownCount)
				}
				wholeOutput := logs.String() + output.String()
				if redact {
					require.NotContains(t, wholeOutput, "private-")
				} else {
					for _, value := range []string{"private-default", "private-range", "private-bound"} {
						require.Contains(t, wholeOutput, value)
					}
				}
			})
		}
	}
}

func TestGlobalChecksumErrorCheckpointStopsAtCurrentTable(t *testing.T) {
	checkpointDir := t.TempDir()
	tableDiffs := []*common.TableDiff{
		{
			Schema: "test",
			Table:  "tbl0",
		},
		{
			Schema: "test",
			Table:  "tbl1",
		},
	}
	taskCfg := &config.TaskConfig{
		OutputDir: checkpointDir,
		FixDir:    filepath.Join(checkpointDir, "fix"),
	}

	errSrc := &mockChecksumSource{
		iterators: map[int]*mockChecksumIterator{
			0: {
				chunks: []*chunk.Range{
					{
						Index: &chunk.CID{
							TableIndex: 0,
							ChunkIndex: 0,
							ChunkCnt:   1,
						},
					},
				},
			},
			1: {
				chunks: []*chunk.Range{
					{
						Index: &chunk.CID{
							TableIndex: 1,
							ChunkIndex: 0,
							ChunkCnt:   1,
						},
					},
				},
			},
		},
		tables: tableDiffs,
		infosByTable: map[int]map[int]*source.ChecksumInfo{
			0: {
				0: {Err: fmt.Errorf("transient checksum error")},
			},
			1: {
				0: {Count: 8, Checksum: 11},
			},
		},
	}
	okSrc := &mockChecksumSource{
		iterators: map[int]*mockChecksumIterator{
			0: {
				chunks: []*chunk.Range{
					{
						Index: &chunk.CID{
							TableIndex: 0,
							ChunkIndex: 0,
							ChunkCnt:   1,
						},
					},
				},
			},
			1: {
				chunks: []*chunk.Range{
					{
						Index: &chunk.CID{
							TableIndex: 1,
							ChunkIndex: 0,
							ChunkCnt:   1,
						},
					},
				},
			},
		},
		tables: tableDiffs,
		infosByTable: map[int]map[int]*source.ChecksumInfo{
			0: {
				0: {Count: 5, Checksum: 7},
			},
			1: {
				0: {Count: 8, Checksum: 11},
			},
		},
	}

	df := &Diff{
		upstream:         errSrc,
		downstream:       okSrc,
		workSource:       okSrc,
		checkThreadCount: 1,
		cp:               new(checkpoints.Checkpoint),
		report:           report.NewReport(taskCfg),
		CheckpointDir:    checkpointDir,
	}
	df.report.Init(tableDiffs, nil, nil)
	progress.Init(len(tableDiffs), 0)
	progress.SetOutput(io.Discard)

	err := df.equalByGlobalChecksum(context.Background())
	require.NoError(t, err)

	state, reportInfo, err := df.cp.LoadChecksumState(filepath.Join(checkpointDir, checkpointFile))
	require.NoError(t, err)
	require.NotNil(t, state)
	require.NotNil(t, reportInfo)
	require.Equal(t, 0, state.TableIndex)

	result := reportInfo.TableResults["test"]["tbl0"]
	require.NotNil(t, result)
	require.True(t, result.DataEqual)
	require.Empty(t, result.ChunkMap)
	require.Zero(t, result.UpCount)
	require.Zero(t, result.DownCount)
	result = reportInfo.TableResults["test"]["tbl1"]
	require.NotNil(t, result)
	require.True(t, result.DataEqual)
	require.Empty(t, result.ChunkMap)
	require.Zero(t, result.UpCount)
	require.Zero(t, result.DownCount)
	require.Equal(t, []int{0}, errSrc.getIteratorCalls)
	require.Equal(t, []int{0}, okSrc.getIteratorCalls)

	progress.Close()
}

type structInfoChecksumSource struct {
	*mockChecksumSource
	structInfos map[int][]*model.TableInfo
}

func (s *structInfoChecksumSource) GetSourceStructInfo(_ context.Context, tableIndex int) ([]*model.TableInfo, error) {
	return s.structInfos[tableIndex], nil
}

func summarySectionLines(t *testing.T, summary, title string) []string {
	t.Helper()
	lines := []string{}
	found := false
	for _, line := range strings.Split(summary, "\n") {
		if !found {
			if line == title {
				found = true
			}
			continue
		}
		if line == "" {
			if len(lines) > 0 {
				break
			}
			continue
		}
		lines = append(lines, line)
	}
	require.True(t, found, "summary.txt has no section %q:\n%s", title, summary)
	require.NotEmpty(t, lines, "summary.txt section %q is empty", title)
	return lines
}

func summaryTableNamesAndRows(t *testing.T, block []string) ([][]string, []string) {
	t.Helper()
	rows := [][]string{}
	names := []string{}
	for _, line := range block {
		if !strings.HasPrefix(line, "|") {
			continue
		}
		parts := strings.Split(strings.Trim(line, "|"), "|")
		for i := range parts {
			parts[i] = strings.TrimSpace(parts[i])
		}
		if len(parts) == 0 || strings.EqualFold(parts[0], "table") {
			continue
		}
		rows = append(rows, parts)
		names = append(names, parts[0])
	}
	require.NotEmpty(t, rows, "summary.txt section has no table rows: %v", block)
	return rows, names
}

func parseTableInfoForDefaultInterruptTest(t *testing.T, sql string) *model.TableInfo {
	t.Helper()
	info, err := utils.GetTableInfoBySQL(sql, parser.New())
	require.NoError(t, err)
	return info
}

func newChecksumIteratorsForInterruptTest(tables []*common.TableDiff) map[int]*mockChecksumIterator {
	iterators := map[int]*mockChecksumIterator{}
	for i := range tables {
		iterators[i] = &mockChecksumIterator{chunks: []*chunk.Range{{
			Index: &chunk.CID{TableIndex: i, ChunkIndex: 0, ChunkCnt: 1},
		}}}
	}
	return iterators
}

// TestGlobalChecksumDefaultInterruptAndResume covers the default flow (structure check for all
// tables, then global checksum data comparison): the first run stops on an error and marks the
// remaining normal tables as not compared while skipping an ignored-data table, a missing table
// and a table with a structure difference; the restored second run completes some tables, stops
// on another error, keeps the already completed tables (including an empty matched table) and
// marks only the remaining normal table as not compared.
func TestGlobalChecksumDefaultInterruptAndResume(t *testing.T) {
	redact := dmlog.IsRedactLogEnabled()
	t.Cleanup(func() { dmlog.SetRedactLog(redact) })
	dmlog.SetRedactLog(false)

	dir := t.TempDir()
	taskCfg := &config.TaskConfig{OutputDir: dir, FixDir: filepath.Join(dir, "fix")}
	normalSQL := func(table string) string {
		return fmt.Sprintf("CREATE TABLE shop.%s (a INT NOT NULL, b INT NOT NULL, PRIMARY KEY (a))", table)
	}
	downInfo := map[string]*model.TableInfo{}
	for _, table := range []string{"z_done_empty", "y_done_rows", "x_orders", "w_later", "s_error2", "r_tail"} {
		downInfo[table] = parseTableInfoForDefaultInterruptTest(t, normalSQL(table))
	}
	downInfo["q_ignore"] = parseTableInfoForDefaultInterruptTest(t, "CREATE TABLE shop.q_ignore (a INT NOT NULL, PRIMARY KEY (a))")
	downInfo["o_struct"] = parseTableInfoForDefaultInterruptTest(t, "CREATE TABLE shop.o_struct (a INT NOT NULL, b INT NOT NULL, PRIMARY KEY (a))")

	tables := []*common.TableDiff{
		{Schema: "shop", Table: "z_done_empty", Info: downInfo["z_done_empty"]},
		{Schema: "shop", Table: "y_done_rows", Info: downInfo["y_done_rows"]},
		{Schema: "shop", Table: "x_orders", Info: downInfo["x_orders"]},
		{Schema: "shop", Table: "w_later", Info: downInfo["w_later"]},
		{Schema: "shop", Table: "s_error2", Info: downInfo["s_error2"]},
		{Schema: "shop", Table: "r_tail", Info: downInfo["r_tail"]},
		{Schema: "shop", Table: "q_ignore", Info: downInfo["q_ignore"]},
		{Schema: "shop", Table: "p_missing", TableLack: common.DownstreamTableLackFlag},
		{Schema: "shop", Table: "o_struct", Info: downInfo["o_struct"]},
	}
	structInfos := map[int][]*model.TableInfo{}
	for i, table := range tables {
		switch table.Table {
		case "q_ignore":
			upstream := parseTableInfoForDefaultInterruptTest(t, "CREATE TABLE shop.q_ignore (a INT NOT NULL, b INT NOT NULL, PRIMARY KEY (a))")
			structInfos[i] = []*model.TableInfo{upstream}
		case "o_struct":
			upstream := parseTableInfoForDefaultInterruptTest(t, "CREATE TABLE shop.o_struct (a INT NOT NULL, b INT NOT NULL, UNIQUE KEY uk_b (b))")
			structInfos[i] = []*model.TableInfo{upstream}
		case "p_missing":
			structInfos[i] = nil
		default:
			structInfos[i] = []*model.TableInfo{downInfo[table.Table].Clone()}
		}
	}

	newDiff := func(errInfos, okInfos map[int]map[int]*source.ChecksumInfo) *Diff {
		errSrc := &structInfoChecksumSource{
			mockChecksumSource: &mockChecksumSource{
				iterators:    newChecksumIteratorsForInterruptTest(tables),
				tables:       tables,
				infosByTable: errInfos,
			},
			structInfos: structInfos,
		}
		okSrc := &mockChecksumSource{
			iterators:    newChecksumIteratorsForInterruptTest(tables),
			tables:       tables,
			infosByTable: okInfos,
		}
		return &Diff{
			upstream:         errSrc,
			downstream:       okSrc,
			workSource:       okSrc,
			checkThreadCount: 1,
			cp:               new(checkpoints.Checkpoint),
			report:           report.NewReport(taskCfg),
			CheckpointDir:    dir,
			FixSQLDir:        filepath.Join(dir, "fix"),
		}
	}
	run := func(name string, errInfos, okInfos map[int]map[int]*source.ChecksumInfo) (*Diff, string, string, string) {
		df := newDiff(errInfos, okInfos)
		df.report.Init(tables, nil, nil)
		require.NoError(t, df.initCheckpoint())
		require.NoError(t, df.StructEqual(context.Background()))
		require.NoError(t, df.Equal(context.Background()))
		var out bytes.Buffer
		require.NoError(t, df.report.CommitSummary())
		require.NoError(t, df.report.Print(&out))
		summaryBytes, err := os.ReadFile(filepath.Join(dir, "summary.txt"))
		require.NoError(t, err)
		ckptBytes, err := os.ReadFile(filepath.Join(dir, checkpointFile))
		require.NoError(t, err)
		t.Logf("%s summary.txt:\n%s", name, summaryBytes)
		t.Logf("%s console:\n%s", name, out.String())
		t.Logf("%s checkpoint:\n%s", name, ckptBytes)
		return df, string(summaryBytes), out.String(), string(ckptBytes)
	}

	// First run: z 0/0 and y 10/10 match, x_orders errors. w/s/r remain uncompared,
	// q_ignore (IgnoreDataCheck), p_missing (missing) and o_struct (structure
	// difference) keep their existing results.
	run1Err := map[int]map[int]*source.ChecksumInfo{
		0: {0: {Count: 0, Checksum: 0}},
		1: {0: {Count: 10, Checksum: 7}},
		2: {0: {Err: errors.New("No database selected")}},
		3: {0: {Count: 0, Checksum: 0}},
		4: {0: {Count: 0, Checksum: 0}},
		5: {0: {Count: 0, Checksum: 0}},
	}
	run1OK := map[int]map[int]*source.ChecksumInfo{
		0: {0: {Count: 0, Checksum: 0}},
		1: {0: {Count: 10, Checksum: 7}},
		2: {0: {Err: errors.New("No database selected")}},
		3: {0: {Count: 0, Checksum: 0}},
		4: {0: {Count: 0, Checksum: 0}},
		5: {0: {Count: 0, Checksum: 0}},
	}
	progress.SetOutput(io.Discard)
	df1, summary1, console1, ckpt1 := run("run1", run1Err, run1OK)
	progress.Close()

	require.Contains(t, ckpt1, `"table-index":2`)
	failed1 := summarySectionLines(t, summary1, "Comparison failed for the following tables:")
	require.Equal(t, []string{"`shop`.`x_orders`: No database selected"}, failed1)
	notCompared1 := summarySectionLines(t, summary1, "The following tables were not compared")
	rows1, names1 := summaryTableNamesAndRows(t, notCompared1)
	require.ElementsMatch(t, []string{"`shop`.`w_later`", "`shop`.`s_error2`", "`shop`.`r_tail`"}, names1)
	for _, row := range rows1 {
		require.Equal(t, []string{row[0], "not compared", "-", "-", "-", "-"}, row)
	}
	equal1 := summarySectionLines(t, summary1, "Tables with matching structure and data:")
	_, equalNames1 := summaryTableNamesAndRows(t, equal1)
	require.ElementsMatch(t, []string{"`shop`.`y_done_rows`", "`shop`.`z_done_empty`"}, equalNames1)
	inconsistent1 := summarySectionLines(t, summary1, "The following tables contains inconsistent data")
	_, inconsistentNames1 := summaryTableNamesAndRows(t, inconsistent1)
	require.ElementsMatch(t, []string{"`shop`.`q_ignore`", "`shop`.`p_missing`", "`shop`.`o_struct`"}, inconsistentNames1)
	require.Equal(t, int32(2), df1.report.PassNum)
	require.Equal(t, int32(2), df1.report.FailedNum)
	require.Equal(t, int32(1), df1.report.SkippedNum)
	require.Equal(t, report.Error, df1.report.Result)
	require.Contains(t, console1, "`shop`.`x_orders`")
	for _, name := range []string{"w_later", "s_error2", "r_tail"} {
		require.Contains(t, console1, "`shop`.`"+name+"` was not compared")
	}
	for _, name := range []string{"q_ignore", "p_missing", "o_struct"} {
		require.NotContains(t, console1, "`shop`.`"+name+"` was not compared")
	}
	require.NotContains(t, console1, "The rest of tables are all equal")

	// Restored run: structure check reruns, x_orders and w_later complete, s_error2
	// errors and only r_tail remains uncompared. z (empty) and the other completed
	// tables keep their matched result (the snapshot already dropped UpCount/DownCount
	// before this change, so y/x restored counts follow the existing snapshot defect).
	run2Err := map[int]map[int]*source.ChecksumInfo{
		0: {0: {Count: 0, Checksum: 0}},
		1: {0: {Count: 10, Checksum: 7}},
		2: {0: {Count: 5, Checksum: 9}},
		3: {0: {Count: 0, Checksum: 0}},
		4: {0: {Err: errors.New("checksum failed")}},
		5: {0: {Count: 0, Checksum: 0}},
	}
	run2OK := map[int]map[int]*source.ChecksumInfo{
		0: {0: {Count: 0, Checksum: 0}},
		1: {0: {Count: 10, Checksum: 7}},
		2: {0: {Count: 5, Checksum: 9}},
		3: {0: {Count: 0, Checksum: 0}},
		4: {0: {Count: 0, Checksum: 0}},
		5: {0: {Count: 0, Checksum: 0}},
	}
	progress.SetOutput(io.Discard)
	df2, summary2, console2, ckpt2 := run("run2_resume", run2Err, run2OK)
	progress.Close()

	require.Contains(t, ckpt2, `"table-index":4`)
	failed2 := summarySectionLines(t, summary2, "Comparison failed for the following tables:")
	require.Equal(t, []string{"`shop`.`s_error2`: checksum failed"}, failed2)
	notCompared2 := summarySectionLines(t, summary2, "The following tables were not compared")
	rows2, names2 := summaryTableNamesAndRows(t, notCompared2)
	require.Equal(t, []string{"`shop`.`r_tail`"}, names2)
	require.Equal(t, []string{"`shop`.`r_tail`", "not compared", "-", "-", "-", "-"}, rows2[0])
	equal2 := summarySectionLines(t, summary2, "Tables with matching structure and data:")
	rowsEqual2, equalNames2 := summaryTableNamesAndRows(t, equal2)
	require.ElementsMatch(t, []string{"`shop`.`w_later`", "`shop`.`x_orders`", "`shop`.`y_done_rows`", "`shop`.`z_done_empty`"}, equalNames2)
	for _, row := range rowsEqual2 {
		if row[0] == "`shop`.`z_done_empty`" {
			require.Equal(t, []string{"`shop`.`z_done_empty`", "0", "0"}, row)
		}
	}
	inconsistent2 := summarySectionLines(t, summary2, "The following tables contains inconsistent data")
	_, inconsistentNames2 := summaryTableNamesAndRows(t, inconsistent2)
	require.ElementsMatch(t, []string{"`shop`.`q_ignore`", "`shop`.`p_missing`", "`shop`.`o_struct`"}, inconsistentNames2)
	require.Equal(t, int32(4), df2.report.PassNum)
	require.Equal(t, int32(2), df2.report.FailedNum)
	require.Equal(t, int32(1), df2.report.SkippedNum)
	require.Equal(t, report.Error, df2.report.Result)
	require.Contains(t, console2, "`shop`.`s_error2`")
	require.Contains(t, console2, "`shop`.`r_tail` was not compared")
	for _, name := range []string{"w_later", "x_orders", "y_done_rows", "z_done_empty"} {
		require.NotContains(t, console2, "`shop`.`"+name+"` was not compared")
	}
	for _, name := range []string{"q_ignore", "p_missing", "o_struct"} {
		require.NotContains(t, console2, "`shop`.`"+name+"` was not compared")
	}
	require.NotContains(t, console2, "The rest of tables are all equal")
}

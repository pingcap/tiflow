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

package splitter

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/util/dbutil"
	dmlog "github.com/pingcap/tiflow/dm/pkg/log"
	"github.com/pingcap/tiflow/sync_diff_inspector/chunk"
	"github.com/pingcap/tiflow/sync_diff_inspector/progress"
	"github.com/pingcap/tiflow/sync_diff_inspector/source/common"
	"github.com/pingcap/tiflow/sync_diff_inspector/utils"
	"go.uber.org/zap"
)

// LimitIterator is the iterator with limit
type LimitIterator struct {
	table     *common.TableDiff
	tagChunk  *chunk.Range
	queryTmpl string

	indexID int64

	chunksCh chan *chunk.Range
	errCh    chan error
	cancel   context.CancelFunc
	dbConn   *sql.DB

	progressID   string
	columnOffset map[string]int
	chunkCount   int

	// restarted is true if the checkpoint of an unfinished table could not be
	// used, so the table is being split again from its beginning.
	restarted bool
}

// NewLimitIterator return a new iterator
func NewLimitIterator(ctx context.Context, progressID string, table *common.TableDiff, dbConn *sql.DB) (*LimitIterator, error) {
	return NewLimitIteratorWithCheckpoint(ctx, progressID, table, dbConn, nil)
}

// NewLimitIteratorWithCheckpoint return a new iterator
func NewLimitIteratorWithCheckpoint(
	ctx context.Context,
	progressID string,
	table *common.TableDiff,
	dbConn *sql.DB,
	startRange *RangeInfo,
) (*LimitIterator, error) {
	indices, err := utils.GetBetterIndex(ctx, dbConn, table.Schema, table.Table, table.Info)
	if err != nil {
		return nil, errors.Trace(err)
	}
	var indexColumns []*model.ColumnInfo
	var tagChunk *chunk.Range
	columnOffset := make(map[string]int)
	chunksCh := make(chan *chunk.Range, DefaultChannelBuffer)
	errCh := make(chan error)
	undone := startRange == nil
	beginBucketID := 0
	restarted := false
	var indexID int64
	for _, index := range indices {
		if index == nil {
			continue
		}
		if startRange != nil && startRange.IndexID != index.ID {
			continue
		}
		log.Debug("Limit select index", zap.String("index", index.Name.O))

		indexColumns = utils.GetColumnsFromIndex(index, table.Info)

		if len(indexColumns) < len(index.Columns) {
			// some column in index is ignored.
			log.Debug("indexColumns empty, try next index")
			indexColumns = nil
			continue
		}

		indexID = index.ID
		for i, indexColumn := range indexColumns {
			columnOffset[indexColumn.Name.O] = i
		}

		if startRange != nil && len(startRange.ChunkRange.Bounds) != len(indexColumns) &&
			!startRange.ChunkRange.IsLastChunkForTable() {
			// The bounds can't be mapped to the selected index, so there is no
			// position to resume from. Check the whole table again.
			log.Warn("checkpoint node columns are not equal to selected index columns, "+
				"skip checkpoint and restart the table from the beginning.",
				zap.String("db", table.Schema), zap.String("table", table.Table),
				zap.String("index", index.Name.O))
			// Only the row bounds restart. Chunk IDs go on after the saved one,
			// so later checkpoints can advance and fix SQL files don't collide.
			beginBucketID = startRange.ChunkRange.Index.BucketIndexRight + 1
			startRange = nil
			undone = true
			restarted = true
		}

		if startRange != nil {
			tagChunk = chunk.NewChunkRange(table.Info)
			bounds := startRange.ChunkRange.Bounds
			for _, bound := range bounds {
				undone = undone || bound.HasUpper
				tagChunk.Update(bound.Column, bound.Upper, "", bound.HasUpper, false)
			}

			beginBucketID = startRange.ChunkRange.Index.BucketIndexRight + 1

		} else {
			tagChunk = chunk.NewChunkRangeOffset(columnOffset, table.Info)
		}

		break
	}

	if indexColumns == nil {
		return nil, errors.NotFoundf("not found index")
	}

	tagChunk.IndexColumnNames = utils.GetColumnNames(indexColumns)

	remainingRows := int64(0)
	if undone {
		where, args := "TRUE", []any(nil)
		if startRange != nil {
			where, args = tagChunk.ToString(table.Collation)
		}
		remainingRows, err = getRowCount(ctx, dbConn, table.Schema, table.Table, where, args)
		if err != nil {
			return nil, errors.Trace(err)
		}
	}

	chunkSize := table.ChunkSize
	if chunkSize <= 0 {
		if len(table.Info.Indices) != 0 {
			chunkSize = utils.CalculateChunkSize(remainingRows)
		} else {
			// no index
			// will use table scan
			// so we use one chunk
			chunkSize = remainingRows
		}
	}
	log.Info("get chunk size for table", zap.Int64("chunk size", chunkSize),
		zap.String("db", table.Schema), zap.String("table", table.Table))

	lctx, cancel := context.WithCancel(ctx)
	queryTmpl := generateLimitQueryTemplate(indexColumns, table, chunkSize)

	limitIterator := &LimitIterator{
		table,
		tagChunk,
		queryTmpl,

		indexID,

		chunksCh,
		errCh,

		cancel,
		dbConn,

		progressID,
		columnOffset,
		int((remainingRows + chunkSize - 1) / chunkSize),
		restarted,
	}

	if progressID != "" {
		progress.StartTable(progressID, 0, false)
	}
	if !undone {
		// this table is finished.
		close(chunksCh)
	} else {
		go limitIterator.produceChunks(lctx, beginBucketID)
	}

	return limitIterator, nil
}

// Restarted reports whether the given checkpoint was dropped and the table is
// split again from its beginning.
func (lmt *LimitIterator) Restarted() bool {
	return lmt.restarted
}

// Close close the iterator
func (lmt *LimitIterator) Close() {
	lmt.cancel()
}

// Next return the next chunk
func (lmt *LimitIterator) Next() (*chunk.Range, error) {
	select {
	case err := <-lmt.errCh:
		return nil, errors.Trace(err)
	case c, ok := <-lmt.chunksCh:
		if !ok && c == nil {
			return nil, nil
		}
		if c != nil {
			failpoint.Inject("print-chunk-info", func() {
				lowerBounds := make([]string, len(c.Bounds))
				upperBounds := make([]string, len(c.Bounds))
				for i, bound := range c.Bounds {
					lowerBounds[i] = bound.Lower
					upperBounds[i] = bound.Upper
				}
				log.Info("failpoint print-chunk-info injected (limit splitter)",
					dmlog.ZapRedact(zap.Strings("lowerBounds", lowerBounds)),
					dmlog.ZapRedact(zap.Strings("upperBounds", upperBounds)),
					zap.String("indexCode", c.Index.ToString()))
			})
		}
		return c, nil
	}
}

// GetIndexID get the current index id
func (lmt *LimitIterator) GetIndexID() int64 {
	return lmt.indexID
}

// Len returns estimated remaining chunks for this iterator.
func (lmt *LimitIterator) Len() int {
	return lmt.chunkCount
}

func (lmt *LimitIterator) produceChunks(ctx context.Context, bucketID int) {
	defer func() {
		if lmt.progressID != "" {
			progress.UpdateTotal(lmt.progressID, 0, true)
		}
		close(lmt.chunksCh)
	}()
	for {
		where, args := lmt.tagChunk.ToString(lmt.table.Collation)
		query := fmt.Sprintf(lmt.queryTmpl, where)
		dataMap, err := lmt.getLimitRow(ctx, query, args)
		if err != nil {
			select {
			case <-ctx.Done():
			case lmt.errCh <- errors.Trace(err):
			}
			return
		}

		chunkRange := lmt.tagChunk
		lmt.tagChunk = nil
		if dataMap == nil {
			// there is no row in result set
			chunk.InitChunk(chunkRange, chunk.Limit, bucketID, bucketID, lmt.table.Collation, lmt.table.Range)
			select {
			case <-ctx.Done():
			case lmt.chunksCh <- chunkRange:
			}
			return
		}

		newTagChunk := chunk.NewChunkRangeOffset(lmt.columnOffset, lmt.table.Info)
		newTagChunk.IndexColumnNames = chunkRange.IndexColumnNames
		for column, data := range dataMap {
			newTagChunk.Update(column, string(data.Data), "", !data.IsNull, false)
			chunkRange.Update(column, "", string(data.Data), false, !data.IsNull)
		}

		chunk.InitChunk(chunkRange, chunk.Limit, bucketID, bucketID, lmt.table.Collation, lmt.table.Range)
		bucketID++
		if lmt.progressID != "" {
			progress.UpdateTotal(lmt.progressID, 1, false)
		}
		select {
		case <-ctx.Done():
			return
		case lmt.chunksCh <- chunkRange:
		}
		lmt.tagChunk = newTagChunk

		failpoint.Inject("check-one-chunk", func() {
			log.Info("failpoint check-one-chunk injected, stop producing new chunks.")
			failpoint.Return()
		})
	}
}

func (lmt *LimitIterator) getLimitRow(ctx context.Context, query string, args []interface{}) (map[string]*dbutil.ColumnData, error) {
	rows, err := lmt.dbConn.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return nil, nil
	}
	dataMap, err := dbutil.ScanRow(rows)
	if err != nil {
		return nil, err
	}
	return dataMap, nil
}

func generateLimitQueryTemplate(indexColumns []*model.ColumnInfo, table *common.TableDiff, chunkSize int64) string {
	fields := make([]string, 0, len(indexColumns))
	for _, columnInfo := range indexColumns {
		fields = append(fields, dbutil.ColumnName(columnInfo.Name.O))
	}
	columns := strings.Join(fields, ", ")
	orderBy := utils.BuildOrderByClause(indexColumns, table.Collation)
	tableName := dbutil.TableName(table.Schema, table.Table)

	return fmt.Sprintf("SELECT %s FROM %s WHERE %%s ORDER BY %s LIMIT %d,1",
		columns, tableName, orderBy, chunkSize)
}

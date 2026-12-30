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

package source

import (
	"context"
	"testing"

	"github.com/pingcap/tiflow/sync_diff_inspector/chunk"
	"github.com/pingcap/tiflow/sync_diff_inspector/source/common"
	"github.com/pingcap/tiflow/sync_diff_inspector/splitter"
	"github.com/stretchr/testify/require"
)

type restartedIterator struct{ left int }

func (r *restartedIterator) Next() (*chunk.Range, error) {
	if r.left == 0 {
		return nil, nil
	}
	r.left--
	return &chunk.Range{Index: &chunk.CID{}}, nil
}

func (r *restartedIterator) Close() {}

func (r *restartedIterator) Restarted() bool { return true }

type restartedAnalyzer struct{}

func (restartedAnalyzer) AnalyzeSplitter(
	context.Context, *common.TableDiff, *splitter.RangeInfo,
) (splitter.ChunkIterator, error) {
	return &restartedIterator{left: 2}, nil
}

func TestChunksIteratorMarksRestartedTable(t *testing.T) {
	ctx := context.Background()
	tables := []*common.TableDiff{{Schema: "test", Table: "t"}}
	saved := &splitter.RangeInfo{ChunkRange: &chunk.Range{Index: &chunk.CID{}}}

	iter, err := NewChunksIterator(ctx, restartedAnalyzer{}, tables, saved, 1)
	require.NoError(t, err)
	defer iter.Close()

	for _, marked := range []bool{true, false} {
		r, err := iter.Next(ctx)
		require.NoError(t, err)
		require.NotNil(t, r)
		require.Equal(t, marked, r.TableRestarted)
	}
}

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

package checkpoints

import (
	"context"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tiflow/sync_diff_inspector/chunk"
	"github.com/stretchr/testify/require"
)

func TestSaveChunk(t *testing.T) {
	checker := new(Checkpoint)
	checker.Init()
	ctx := context.Background()
	cur := checker.GetChunkSnapshot()
	id, err := checker.SaveChunk(ctx, "TestSaveChunk", cur, nil)
	require.NoError(t, err)
	require.Nil(t, id)
	wg := &sync.WaitGroup{}
	rounds := 100
	for i := 0; i < rounds; i++ {
		wg.Add(1)
		go func(i int) {
			node := &Node{
				ChunkRange: &chunk.Range{
					Index: &chunk.CID{
						TableIndex:       0,
						BucketIndexLeft:  i / 10,
						BucketIndexRight: i / 10,
						ChunkIndex:       i % 10,
						ChunkCnt:         10,
					},
					Bounds: []*chunk.Bound{
						{
							HasLower: i != 0,
							Lower:    strconv.Itoa(i + 1000),
							Upper:    strconv.Itoa(i + 1000 + 1),
							HasUpper: i != rounds,
						},
					},
					IndexColumnNames: []pmodel.CIStr{pmodel.NewCIStr("col1"), pmodel.NewCIStr("col2")},
				},

				State: SuccessState,
			}
			if rand.Intn(4) == 0 {
				time.Sleep(time.Duration(rand.Intn(3)) * time.Second)
			}
			checker.Insert(node)
			wg.Done()
		}(i)
	}
	wg.Wait()
	defer os.Remove("TestSaveChunk")

	cur = checker.GetChunkSnapshot()
	require.NotNil(t, cur)
	id, err = checker.SaveChunk(ctx, "TestSaveChunk", cur, nil)
	require.NoError(t, err)
	require.Equal(t, id.Compare(&chunk.CID{TableIndex: 0, BucketIndexLeft: 9, BucketIndexRight: 9, ChunkIndex: 9}), 0)
}

func TestLoadChunk(t *testing.T) {
	checker := new(Checkpoint)
	checker.Init()
	ctx := context.Background()
	rounds := 100
	testColNames := []pmodel.CIStr{pmodel.NewCIStr("col1"), pmodel.NewCIStr("col2")}
	wg := &sync.WaitGroup{}
	for i := 0; i < rounds; i++ {
		wg.Add(1)
		go func(i int) {
			node := &Node{
				ChunkRange: &chunk.Range{
					Bounds: []*chunk.Bound{
						{
							HasLower: i != 0,
							Lower:    strconv.Itoa(i + 1000),
							Upper:    strconv.Itoa(i + 1000 + 1),
							HasUpper: i != rounds,
						},
					},
					Index: &chunk.CID{
						TableIndex:       0,
						BucketIndexLeft:  i / 10,
						BucketIndexRight: i / 10,
						ChunkIndex:       i % 10,
						ChunkCnt:         10,
					},
					IndexColumnNames: testColNames,
				},
			}
			checker.Insert(node)
			wg.Done()
		}(i)
	}
	wg.Wait()
	defer os.Remove("TestLoadChunk")
	cur := checker.GetChunkSnapshot()
	id, err := checker.SaveChunk(ctx, "TestLoadChunk", cur, nil)
	require.NoError(t, err)
	node, _, err := checker.LoadChunk("TestLoadChunk")
	require.NoError(t, err)
	require.Equal(t, node.GetID().Compare(id), 0)
	require.Equal(t, node.ChunkRange.IndexColumnNames, testColNames)
}

func TestSaveLoadChecksumState(t *testing.T) {
	checker := new(Checkpoint)
	checker.Init()
	ctx := context.Background()

	state := &ChecksumState{
		TableIndex: 3,
		Upstream: &ChecksumSourceState{
			LastRange: &chunk.Range{
				Index: &chunk.CID{
					TableIndex:       3,
					BucketIndexLeft:  0,
					BucketIndexRight: 0,
					ChunkIndex:       1,
					ChunkCnt:         5,
				},
			},
			Checksum: 123,
			Count:    456,
			Done:     false,
		},
		Downstream: &ChecksumSourceState{
			Checksum: 789,
			Count:    100,
			Done:     true,
		},
	}

	checkpointFile := filepath.Join(t.TempDir(), "TestSaveLoadChecksumState")
	err := checker.SaveChecksumState(ctx, checkpointFile, state, nil)
	require.NoError(t, err)

	loaded, _, err := checker.LoadChecksumState(checkpointFile)
	require.NoError(t, err)
	require.NotNil(t, loaded)
	require.Equal(t, 3, loaded.TableIndex)
	require.Equal(t, uint64(123), loaded.Upstream.Checksum)
	require.Equal(t, int64(456), loaded.Upstream.Count)
	require.False(t, loaded.Upstream.Done)
	require.NotNil(t, loaded.Upstream.LastRange)
	require.Equal(t, 1, loaded.Upstream.LastRange.Index.ChunkIndex)
	require.Equal(t, uint64(789), loaded.Downstream.Checksum)
	require.Equal(t, int64(100), loaded.Downstream.Count)
	require.True(t, loaded.Downstream.Done)
}

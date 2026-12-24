// Copyright 2022 PingCAP, Inc.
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

package storage

import (
	"context"
	"errors"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	backuppb "github.com/pingcap/kvproto/pkg/brpb"
	berrors "github.com/pingcap/tidb/br/pkg/errors"
	"github.com/pingcap/tidb/pkg/objstore/recording"
	"github.com/pingcap/tidb/pkg/objstore/s3like"
	"github.com/pingcap/tidb/pkg/objstore/s3store"
	"github.com/pingcap/tidb/pkg/objstore/s3store/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func TestIsS3OrLocalDisk(t *testing.T) {
	cases := []struct {
		path  string
		s3    bool
		local bool
	}{
		{
			path:  "",
			s3:    false,
			local: false,
		},
		{
			path:  "1invalid:",
			s3:    false,
			local: false,
		},
		{
			path:  "file:///tmp/storage",
			s3:    false,
			local: true,
		},
		{
			path:  "/tmp/storage",
			s3:    false,
			local: true,
		},
		{
			path:  "./tmp/storage",
			s3:    false,
			local: true,
		},
		{
			path:  "tmp/storage",
			s3:    false,
			local: true,
		},
		{
			path:  "s3:///bucket/more/prefix",
			s3:    true,
			local: false,
		},
		{
			path:  "s3://bucket2/prefix",
			s3:    true,
			local: false,
		},
		{
			path:  "s3://bucket3/prefix/path?endpoint=https://127.0.0.1:9000&force_path_style=0&SSE=aws:kms&sse-kms-key-id=TestKey&xyz=abc",
			s3:    true,
			local: false,
		},
		{
			// git secrets will report error when it's a real AK, so we use a truncated one
			path:  "s3://bucket4/prefix/path?access-key=NXN7IOSAAKDEEOLF&secret-access-key=nRE/7Dt+PaIbYKrK/ExCiX=XMLPNw",
			s3:    true,
			local: false,
		},
	}

	for _, c := range cases {
		require.Equal(t, c.s3, IsS3Path(c.path))
		require.Equal(t, c.local, IsLocalDiskPath(c.path))
	}
}

func TestIsS3AndAdjustAndTrimPath(t *testing.T) {
	testPaths := []struct {
		isURLFormat bool
		rawPath     string
		expectPath  string
	}{
		{true, "file:///tmp/storage", "file:///tmp/storage_placeholder"},
		{false, "/tmp/storage", "/tmp/storage_placeholder"},
		{false, "./tmp/storage", "./tmp/storage_placeholder"},
		{false, "./tmp/storage/", "./tmp/storage_placeholder"},
		{false, "tmp/storage", "tmp/storage_placeholder"},
		{true, "s3:///bucket/more/prefix", "s3:///bucket/more/prefix_placeholder"},
		{true, "s3://bucket2/prefix", "s3://bucket2/prefix_placeholder"},
		{true, "s3://bucket2/prefix/", "s3://bucket2/prefix_placeholder"},
		{
			true, "s3://bucket3/prefix/path?endpoint=https://127.0.0.1:9000&force_path_style=0&SSE=aws:kms&sse-kms-key-id=TestKey&xyz=abc",
			"s3://bucket3/prefix/path_placeholder?endpoint=https://127.0.0.1:9000&force_path_style=0&SSE=aws:kms&sse-kms-key-id=TestKey&xyz=abc",
		},
		{
			// git secrets will report error when it's a real AK, so we use a truncated one
			true, "s3://bucket3/prefix/path?access-key=NXN7IOSAAKDEEOLF&secret-access-key=nRE/7Dt+PaIbYKrK/ExCiX=XMLPNw",
			"s3://bucket3/prefix/path_placeholder?access-key=NXN7IOSAAKDEEOLF&secret-access-key=nRE/7Dt%2BPaIbYKrK/ExCiX=XMLPNw",
		},
	}

	testUniqueIDs := []struct {
		test   string
		expect string
	}{
		{"mysql-replica-01", "mysql-replica-01"},
		{"t-Ë!s`t", "t-%C3%8B%21s%60t"},
		{"abc???bcd", "abc%3F%3F%3Fbcd"},
		{"ab?c/b%cËd", "ab%3Fc/b%25c%C3%8Bd"},
		{"a%2F%3Fbc", "a%252F%253Fbc"},
	}

	testSeparators := []string{".", string(filepath.Separator)}

	for _, testUniqueID := range testUniqueIDs {
		for _, testPath := range testPaths {
			for _, testSeparator := range testSeparators {
				// ""
				res, err := AdjustPath("", "")
				require.NoError(t, err)
				require.Equal(t, "", res)
				res, err = AdjustPath(testPath.rawPath, "")
				require.NoError(t, err)
				require.Equal(t, testPath.rawPath, res)
				res, err = AdjustPath("", testSeparator+testUniqueID.test)
				require.NoError(t, err)
				require.Equal(t, "", res)
				// error
				_, err = AdjustPath("1invalid:", testSeparator+testUniqueID.test)
				require.Error(t, err)
				require.True(t, berrors.ErrStorageInvalidConfig.Equal(err), "unexpected error: %v", err)
				require.NotContains(t, err.Error(), "1invalid:")
				// normal
				var expectPath string
				if testPath.isURLFormat {
					expectPath = strings.ReplaceAll(testPath.expectPath, "_placeholder", testSeparator+testUniqueID.expect)
				} else {
					expectPath = strings.ReplaceAll(testPath.expectPath, "_placeholder", testSeparator+testUniqueID.test)
				}
				res, err = AdjustPath(testPath.rawPath, testSeparator+testUniqueID.test)
				require.NoError(t, err)
				require.Equal(t, expectPath, res)
				// repeat
				res, err = AdjustPath(expectPath, testSeparator+testUniqueID.test)
				require.NoError(t, err)
				require.Equal(t, expectPath, res)
				// trim
				res, err = TrimPath(expectPath, testSeparator+testUniqueID.test)
				require.NoError(t, err)
				require.Equal(t, strings.ReplaceAll(testPath.expectPath, "_placeholder", ""), res)
			}
		}
	}
}

type s3Suite struct {
	controller *gomock.Controller
	s3         *mock.MockS3API
	storage    *s3like.Storage
}

func createS3Suite(c gomock.TestReporter) (s *s3Suite, clean func()) {
	s = new(s3Suite)
	s.controller = gomock.NewController(c)
	s.s3 = mock.NewMockS3API(s.controller)
	s.storage = s3store.NewS3StorageForTest(
		s.s3,
		&backuppb.S3{
			Region:       "us-west-2",
			Bucket:       "bucket",
			Prefix:       "prefix/",
			Acl:          "acl",
			Sse:          "sse",
			StorageClass: "sc",
		},
		&recording.AccessStats{},
	)

	clean = func() {
		s.controller.Finish()
	}

	return
}

func TestCollectDirFilesAndRemove(t *testing.T) {
	fileNames := []string{"schema.sql", "table.sql"}
	ctx := context.Background()

	// test local
	localDir := t.TempDir()
	for _, fileName := range fileNames {
		f, err := os.Create(path.Join(localDir, fileName))
		require.NoError(t, err)
		err = f.Close()
		require.NoError(t, err)
	}
	localRes, err := CollectDirFiles(ctx, localDir, nil)
	require.NoError(t, err)
	for _, fileName := range fileNames {
		_, ok := localRes[fileName]
		require.True(t, ok)
	}

	// current dir
	pwd, err := os.Getwd()
	require.NoError(t, err)
	tempDir, err := os.MkdirTemp(pwd, "TestCollectDirFiles")
	require.NoError(t, err)
	defer os.RemoveAll(tempDir)
	for _, fileName := range fileNames {
		f, err1 := os.Create(path.Join(tempDir, fileName))
		require.NoError(t, err1)
		err1 = f.Close()
		require.NoError(t, err1)
	}
	localRes, err = CollectDirFiles(ctx, "./"+path.Base(tempDir), nil)
	require.NoError(t, err)
	for _, fileName := range fileNames {
		_, ok := localRes[fileName]
		require.True(t, ok)
	}

	// test s3
	s, clean := createS3Suite(t)
	defer clean()

	objects := make([]types.Object, 0, len(fileNames))
	for _, fileName := range fileNames {
		object := types.Object{
			Key:  aws.String(path.Join("prefix", fileName)),
			Size: aws.Int64(100),
		}
		objects = append(objects, object)
	}

	s.s3.EXPECT().
		ListObjectsV2(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, input *s3.ListObjectsV2Input, opt ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
			require.Equal(t, "bucket", aws.ToString(input.Bucket))
			require.Equal(t, "prefix/", aws.ToString(input.Prefix))
			require.Equal(t, "", aws.ToString(input.ContinuationToken))
			require.Equal(t, "", aws.ToString(input.StartAfter))
			require.Equal(t, int32(1000), aws.ToInt32(input.MaxKeys))
			require.Equal(t, "", aws.ToString(input.Delimiter))
			return &s3.ListObjectsV2Output{
				IsTruncated: aws.Bool(false),
				Contents:    objects,
			}, nil
		})

	localRes, err = CollectDirFiles(ctx, "", s.storage)
	require.NoError(t, err)
	for _, fileName := range fileNames {
		_, ok := localRes[fileName]
		require.True(t, ok)
	}
}

func TestRemoveAll(t *testing.T) {
	fileNames := []string{"schema.sql", "table.sql"}

	// test local
	localDir := t.TempDir()
	defer os.RemoveAll(localDir)
	for _, fileName := range fileNames {
		f, err := os.Create(path.Join(localDir, fileName))
		require.NoError(t, err)
		err = f.Close()
		require.NoError(t, err)
	}
	err := RemoveAll(context.Background(), localDir, nil)
	require.NoError(t, err)
	_, err = os.Stat(localDir)
	require.True(t, os.IsNotExist(err))

	// test s3
	s, clean := createS3Suite(t)
	defer clean()
	ctx := context.Background()

	objects := make([]types.Object, 0, len(fileNames))
	for _, fileName := range fileNames {
		object := types.Object{
			Key:  aws.String(path.Join("prefix", fileName)),
			Size: aws.Int64(100),
		}
		objects = append(objects, object)
	}

	firstCall := s.s3.EXPECT().
		ListObjectsV2(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, input *s3.ListObjectsV2Input, opt ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
			require.Equal(t, "bucket", aws.ToString(input.Bucket))
			require.Equal(t, "prefix/", aws.ToString(input.Prefix))
			require.Equal(t, "", aws.ToString(input.ContinuationToken))
			require.Equal(t, "", aws.ToString(input.StartAfter))
			require.Equal(t, int32(1000), aws.ToInt32(input.MaxKeys))
			require.Equal(t, "", aws.ToString(input.Delimiter))
			return &s3.ListObjectsV2Output{
				IsTruncated: aws.Bool(false),
				Contents:    objects,
			}, nil
		})
	secondCall := s.s3.EXPECT().
		DeleteObject(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, input *s3.DeleteObjectInput, opt ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
			require.Equal(t, "bucket", aws.ToString(input.Bucket))
			require.True(t, aws.ToString(input.Key) == "prefix/schema.sql" || aws.ToString(input.Key) == "prefix/table.sql")
			return &s3.DeleteObjectOutput{}, nil
		}).After(firstCall)
	thirdCall := s.s3.EXPECT().
		DeleteObject(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, input *s3.DeleteObjectInput, opt ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
			require.Equal(t, "bucket", aws.ToString(input.Bucket))
			require.True(t, aws.ToString(input.Key) == "prefix/schema.sql" || aws.ToString(input.Key) == "prefix/table.sql")
			return &s3.DeleteObjectOutput{}, nil
		}).After(secondCall)
	fourthCall := s.s3.EXPECT().
		DeleteObject(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, input *s3.DeleteObjectInput, opt ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
			require.Equal(t, "bucket", aws.ToString(input.Bucket))
			require.Equal(t, "prefix/", aws.ToString(input.Key))
			return &s3.DeleteObjectOutput{}, nil
		}).After(thirdCall)

	s.s3.EXPECT().
		HeadObject(gomock.Any(), gomock.Any()).
		Return(nil, &types.NoSuchKey{}).After(fourthCall)

	err = RemoveAll(context.Background(), "", s.storage)
	require.NoError(t, err)

	exists, err := s.storage.FileExists(ctx, "")
	require.NoError(t, err)
	require.False(t, exists)
}

func TestIsNotExistError(t *testing.T) {
	// test local
	localDir := t.TempDir()
	defer os.RemoveAll(localDir)
	_, err := os.Open(path.Join(localDir, "test.log"))
	require.Error(t, err)
	res := IsNotExistError(err)
	require.True(t, res)

	// test s3
	s, clean := createS3Suite(t)
	defer clean()
	ctx := context.Background()

	s.s3.EXPECT().
		GetObject(gomock.Any(), gomock.Any()).
		Return(nil, &types.NoSuchKey{})

	_, err = s.storage.ReadFile(ctx, "test.log")
	require.Error(t, err)
	res = IsNotExistError(err)
	require.True(t, res)

	// test other local error
	_, err = os.ReadFile(localDir)
	require.Error(t, err)
	res = IsNotExistError(err)
	require.False(t, res)

	// test other s3 error
	s.s3.EXPECT().
		GetObject(gomock.Any(), gomock.Any()).
		Return(nil, errors.New("just some unrelated error"))

	_, err = s.storage.ReadFile(ctx, "test.log")
	require.Error(t, err)
	res = IsNotExistError(err)
	require.False(t, res)
}

func TestValidateLocalRemoveDir(t *testing.T) {
	for _, dir := range []string{"/", "/etc", "/root", ".", "..", "../dump", "dump/../../etc", "dump/.."} {
		require.Error(t, validateLocalRemoveDir(dir), dir)
	}
	for _, dir := range []string{"", "./dumped_data", "dumped_data", "/tmp/dump", "/data/dump/task"} {
		require.NoError(t, validateLocalRemoveDir(dir), dir)
	}

	t.Chdir("/")
	require.Error(t, validateLocalRemoveDir("etc"))
	require.NoError(t, validateLocalRemoveDir("tmp/dump"))
}

func TestRemoveAllLocalDirectoryGuard(t *testing.T) {
	ctx := context.Background()
	for _, dir := range []string{"file:///etc", "local:///etc", "file:///%65tc", "local:///%65tc", "file:///tmp/dump/.."} {
		require.Error(t, RemoveAll(ctx, dir, nil), dir)
	}
	for _, scheme := range []string{"", "file://", "local://"} {
		dir := t.TempDir()
		file := filepath.Join(dir, "dump.sql")
		require.NoError(t, os.WriteFile(file, []byte("test"), 0o600))
		require.NoError(t, RemoveAll(ctx, scheme+dir, nil))
		_, err := os.Stat(file)
		require.True(t, os.IsNotExist(err))
	}
	t.Chdir(t.TempDir())
	cwd, err := os.Getwd()
	require.NoError(t, err)
	marker := filepath.Join(cwd, "keep")
	require.NoError(t, os.WriteFile(marker, []byte("keep"), 0o600))
	for _, dir := range []string{cwd, cwd + "/.", "FILE://" + cwd, "LoCaL://" + cwd} {
		require.Error(t, RemoveAll(ctx, dir, nil), dir)
		content, err := os.ReadFile(marker)
		require.NoError(t, err)
		require.Equal(t, "keep", string(content))
	}
	t.Chdir("/")
	require.Error(t, RemoveAll(ctx, "etc", nil))
}

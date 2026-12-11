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

	gstorage "cloud.google.com/go/storage"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/aws/smithy-go"
	perrors "github.com/pingcap/errors"
	backuppb "github.com/pingcap/kvproto/pkg/brpb"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/objstore/objectio"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
)

// AdjustPath adjust rawURL, add uniqueId as path suffix, returns a new path.
// This function supports both local dir or s3 path. It can be used like the following:
// 1. adjust subtask's `LoaderConfig.Dir`, uniqueID like `.test-mysql01`.
// 2. add Lightning checkpoint's fileName to rawURL, uniqueID like `/tidb_lightning_checkpoint.pb`.
func AdjustPath(rawURL string, uniqueID string) (string, error) {
	if rawURL == "" || uniqueID == "" {
		return rawURL, nil
	}
	u, err := objstore.ParseRawURL(rawURL)
	if err != nil {
		return "", perrors.Trace(err)
	}
	// not url format, we don't use url library to avoid being escaped or unescaped
	if u.Scheme == "" {
		// avoid duplicate add uniqueID, and trim suffix '/' like './dump_data/'
		trimPath := strings.TrimRight(rawURL, string(filepath.Separator))
		if !strings.HasSuffix(trimPath, uniqueID) {
			return trimPath + uniqueID, nil
		}
		return rawURL, nil
	}
	// u.Path is an unescaped string and can be used as normal
	trimPath := strings.TrimRight(u.Path, string(filepath.Separator))
	if !strings.HasSuffix(trimPath, uniqueID) {
		u.Path = trimPath + uniqueID
		// u.String will return escaped url and can be used safely in other steps
		return u.String(), err
	}
	return rawURL, nil
}

// TrimPath trims rawURL suffix which is uniqueID, supports local and s3.
func TrimPath(rawURL string, uniqueID string) (string, error) {
	if rawURL == "" || uniqueID == "" {
		return rawURL, nil
	}
	u, err := objstore.ParseRawURL(rawURL)
	if err != nil {
		return "", perrors.Trace(err)
	}
	// not url format, we don't use url library to avoid being escaped or unescaped
	if u.Scheme == "" {
		return strings.TrimSuffix(rawURL, uniqueID), nil
	}
	// u.Path is an unescaped string and can be used as normal
	u.Path = strings.TrimSuffix(u.Path, uniqueID)
	// u.String will return escaped url and can be used safely in other steps
	return u.String(), err
}

// IsS3Path judges if rawURL is s3 path.
func IsS3Path(rawURL string) bool {
	if rawURL == "" {
		return false
	}
	u, err := objstore.ParseRawURL(rawURL)
	if err != nil {
		return false
	}
	return u.Scheme == "s3"
}

// IsLocalDiskPath judges if path is local disk path.
func IsLocalDiskPath(rawURL string) bool {
	if rawURL == "" {
		return false
	}
	u, err := objstore.ParseRawURL(rawURL)
	if err != nil {
		return false
	}
	return u.Scheme == "" || u.Scheme == "file"
}

// CreateStorage creates ExternalStore.
func CreateStorage(ctx context.Context, path string) (storeapi.Storage, error) {
	backend, err := objstore.ParseBackend(path, nil)
	if err != nil {
		return nil, err
	}
	return objstore.New(ctx, backend, &storeapi.Options{})
}

// CollectDirFiles gets files in dir.
func CollectDirFiles(ctx context.Context, dir string, storage storeapi.Storage) (map[string]struct{}, error) {
	var err error
	if storage == nil {
		storage, err = CreateStorage(ctx, dir)
		if err != nil {
			return nil, err
		}
	}
	files := make(map[string]struct{})

	err = storage.WalkDir(ctx, &storeapi.WalkOption{}, func(filePath string, size int64) error {
		name := path.Base(filePath)
		files[name] = struct{}{}
		return nil
	})

	return files, err
}

// validateLocalRemoveDir refuses to treat the filesystem root or a top-level
// directory as a recursive deletion root.
func validateLocalRemoveDir(dir string) error {
	if strings.TrimSpace(dir) == "" {
		return nil
	}
	for _, component := range strings.Split(dir, string(filepath.Separator)) {
		if component == ".." {
			return perrors.Errorf("refuse to remove %q: it contains a parent directory reference", dir)
		}
	}
	if filepath.Clean(dir) == "." {
		return perrors.Errorf("refuse to remove %q: it points to the current directory", dir)
	}
	clean, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	cwd, err := os.Getwd()
	if err != nil {
		return err
	}
	if clean == cwd {
		return perrors.Errorf("refuse to remove %q: it points to the current directory", dir)
	}
	if clean == string(filepath.Separator) || filepath.Dir(clean) == string(filepath.Separator) {
		return perrors.Errorf("refuse to remove %q: use a dedicated subdirectory instead of the filesystem root or a top-level directory", dir)
	}
	return nil
}

// RemoveAll remove files in dir.
func RemoveAll(ctx context.Context, dir string, storage storeapi.Storage) error {
	var err error
	var backend *backuppb.StorageBackend
	if storage == nil {
		backend, err = objstore.ParseBackend(dir, nil)
		if err != nil {
			return err
		}
		if local := backend.GetLocal(); local != nil {
			u, err := objstore.ParseRawURL(dir)
			if err != nil {
				return err
			}
			rawPath := dir
			if u.Scheme != "" {
				rawPath = u.Path
			}
			if err = validateLocalRemoveDir(rawPath); err != nil {
				return err
			}
			if err = validateLocalRemoveDir(local.Path); err != nil {
				return err
			}
		}
		storage, err = objstore.New(ctx, backend, &storeapi.Options{})
		if err != nil {
			return err
		}
	}

	err = storage.WalkDir(ctx, &storeapi.WalkOption{}, func(filePath string, size int64) error {
		err2 := storage.DeleteFile(ctx, filePath)
		// ignore not exist error when we delete files and backend is gcs/azure blob storage
		if backend != nil && backend.GetGcs() != nil && perrors.Cause(err2) == gstorage.ErrObjectNotExist {
			return nil
		}
		if backend != nil && backend.GetAzureBlobStorage() != nil && bloberror.HasCode(err2, bloberror.BlobNotFound) {
			return nil
		}
		return err2
	})
	if err == nil {
		err = storage.DeleteFile(ctx, "")
		// ignore not exist error when we delete files and backend is gcs/azure blob storage
		if backend != nil && backend.GetGcs() != nil && perrors.Cause(err) == gstorage.ErrObjectNotExist {
			return nil
		}
		if backend != nil && backend.GetAzureBlobStorage() != nil && bloberror.HasCode(err, bloberror.BlobNotFound) {
			return nil
		}
	}
	return err
}

func ReadFile(ctx context.Context, dir, fileName string, storage storeapi.Storage) ([]byte, error) {
	var err error
	if storage == nil {
		storage, err = CreateStorage(ctx, dir)
		if err != nil {
			return nil, err
		}
	}
	return storage.ReadFile(ctx, fileName)
}

func OpenFile(ctx context.Context, dir, fileName string, storage storeapi.Storage) (objectio.Reader, error) {
	var err error
	if storage == nil {
		storage, err = CreateStorage(ctx, dir)
		if err != nil {
			return nil, err
		}
	}
	return storage.Open(ctx, fileName, nil)
}

func IsNotExistError(err error) bool {
	if err == nil {
		return false
	}
	err = perrors.Cause(err)
	if os.IsNotExist(err) {
		return true
	}
	if aerr, ok := err.(awserr.Error); ok {
		switch aerr.Code() {
		case s3.ErrCodeNoSuchBucket, s3.ErrCodeNoSuchKey, "NotFound":
			return true
		}
	}
	var noSuchBucket *types.NoSuchBucket
	if errors.As(err, &noSuchBucket) {
		return true
	}
	var noSuchKey *types.NoSuchKey
	if errors.As(err, &noSuchKey) {
		return true
	}
	var notFound *types.NotFound
	if errors.As(err, &notFound) {
		return true
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NoSuchBucket", "NoSuchKey", "NotFound":
			return true
		}
	}
	return false
}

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

package config

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"reflect"
	"sync"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/tidb/pkg/util/filter"
	"github.com/pingcap/tiflow/dm/config/dbconfig"
	"github.com/pingcap/tiflow/dm/config/security"
	"github.com/pingcap/tiflow/dm/pkg/encrypt"
	"github.com/pingcap/tiflow/dm/pkg/terror"
	"github.com/pingcap/tiflow/dm/pkg/utils"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
)

func TestSubTask(t *testing.T) {
	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)

	t.Cleanup(func() {
		encrypt.InitCipher(nil)
	})
	encrypt.InitCipher(key)
	encryptedPass, err := utils.Encrypt("1234")
	require.NoError(t, err)
	require.NotEqual(t, "1234", encryptedPass)
	cfg := &SubTaskConfig{
		Name:            "test-task",
		IsSharding:      true,
		ShardMode:       "optimistic",
		SourceID:        "mysql-instance-01",
		OnlineDDL:       false,
		OnlineDDLScheme: PT,
		From: dbconfig.DBConfig{
			Host:     "127.0.0.1",
			Port:     3306,
			User:     "root",
			Password: encryptedPass,
		},
		To: dbconfig.DBConfig{
			Host:     "127.0.0.1",
			Port:     4306,
			User:     "root",
			Password: "",
		},
	}
	cfg.From.Adjust()
	cfg.To.Adjust()

	clone1, err := cfg.Clone()
	require.NoError(t, err)
	require.Equal(t, cfg, clone1)

	clone1.From.Password = "1234"
	clone2, err := cfg.DecryptedClone()
	require.NoError(t, err)
	require.Equal(t, clone1, clone2)

	cfg.From.Password = "xxx"
	_, err = cfg.DecryptedClone()
	require.NoError(t, err)
	err = cfg.Adjust(true)
	require.NoError(t, err)
	require.True(t, cfg.OnlineDDL)
	err = cfg.Adjust(false)
	require.NoError(t, err)

	cfg.From.Password = ""
	clone3, err := cfg.DecryptedClone()
	require.NoError(t, err)
	require.Equal(t, cfg, clone3)

	err = cfg.Adjust(true)
	require.NoError(t, err)

	cfg.ValidatorCfg = ValidatorConfig{Mode: ValidationFast}
	err = cfg.Adjust(true)
	require.NoError(t, err)

	cfg.ValidatorCfg = ValidatorConfig{Mode: "invalid-mode"}
	err = cfg.Adjust(true)
	require.True(t, terror.ErrConfigValidationMode.Equal(err))

	encrypt.InitCipher(nil)
	cfg.From.Password = encryptedPass
	_, err = cfg.DecryptedClone()
	require.ErrorContains(t, err, "not initialized")
	cfg.From.Password = ""
	cfg.To.Password = encryptedPass
	_, err = cfg.DecryptedClone()
	require.ErrorContains(t, err, "not initialized")
}

func TestSubTaskAdjustFail(t *testing.T) {
	newSubTaskConfig := func() *SubTaskConfig {
		return &SubTaskConfig{
			Name:      "test-task",
			SourceID:  "mysql-instance-01",
			OnlineDDL: true,
			From: dbconfig.DBConfig{
				Host:     "127.0.0.1",
				Port:     3306,
				User:     "root",
				Password: "Up8156jArvIPymkVC+5LxkAT6rek",
			},
			To: dbconfig.DBConfig{
				Host:     "127.0.0.1",
				Port:     4306,
				User:     "root",
				Password: "",
			},
		}
	}
	testCases := []struct {
		genFunc func() *SubTaskConfig
		errMsg  string
	}{
		{
			func() *SubTaskConfig {
				cfg := newSubTaskConfig()
				cfg.Name = ""
				return cfg
			},
			"Message: task name should not be empty",
		},
		{
			func() *SubTaskConfig {
				cfg := newSubTaskConfig()
				cfg.SourceID = ""
				return cfg
			},
			"Message: empty source-id not valid",
		},
		{
			func() *SubTaskConfig {
				cfg := newSubTaskConfig()
				cfg.SourceID = "source-id-length-more-than-thirty-two"
				return cfg
			},
			"Message: too long source-id not valid",
		},
		{
			func() *SubTaskConfig {
				cfg := newSubTaskConfig()
				cfg.ShardMode = "invalid-shard-mode"
				return cfg
			},
			"Message: shard mode invalid-shard-mode not supported",
		},
		{
			func() *SubTaskConfig {
				cfg := newSubTaskConfig()
				cfg.OnlineDDLScheme = "rtc"
				return cfg
			},
			"Message: online scheme rtc not supported",
		},
		{
			func() *SubTaskConfig {
				cfg := newSubTaskConfig()
				cfg.ShardMode = ShardPessimistic
				cfg.LoaderConfig.ImportMode = LoadModeImportInto
				return cfg
			},
			"Message: import-into mode does not support sharding",
		},
		{
			func() *SubTaskConfig {
				cfg := newSubTaskConfig()
				cfg.ShardMode = ShardPessimistic
				cfg.LoaderConfig.ImportMode = "ImPorT-InTo"
				return cfg
			},
			"Message: import-into mode does not support sharding",
		},
		{
			func() *SubTaskConfig {
				cfg := newSubTaskConfig()
				cfg.IsSharding = true
				cfg.LoaderConfig.ImportMode = LoadModeImportInto
				return cfg
			},
			"Message: import-into mode does not support sharding",
		},
		{
			func() *SubTaskConfig {
				cfg := newSubTaskConfig()
				cfg.LoaderConfig.ImportMode = LoadModeImportInto
				cfg.LoaderConfig.Dir = "/local/path"
				return cfg
			},
			"Message: import-into mode requires shared storage",
		},
		{
			func() *SubTaskConfig {
				cfg := newSubTaskConfig()
				cfg.LoaderConfig.ImportMode = "ImPorT-InTo"
				cfg.LoaderConfig.Dir = "/local/path"
				return cfg
			},
			"Message: import-into mode requires shared storage",
		},
		{
			func() *SubTaskConfig {
				cfg := newSubTaskConfig()
				cfg.LoaderConfig.ImportMode = LoadModeImportInto
				cfg.LoaderConfig.Dir = "./relative/path"
				return cfg
			},
			"Message: import-into mode requires shared storage",
		},
		{
			func() *SubTaskConfig {
				cfg := newSubTaskConfig()
				cfg.LoaderConfig.ImportMode = LoadModeImportInto
				cfg.LoaderConfig.Dir = ""
				return cfg
			},
			"Message: import-into mode requires shared storage",
		},
		{
			func() *SubTaskConfig {
				cfg := newSubTaskConfig()
				cfg.To.Session = map[string]string{"foreign_key_checks": "1"}
				cfg.SyncerConfig.Compact = true
				return cfg
			},
			"Message: `compact` is not supported when foreign_key_checks=1",
		},
		{
			func() *SubTaskConfig {
				cfg := newSubTaskConfig()
				cfg.To.Session = map[string]string{"foreign_key_checks": "1"}
				cfg.SyncerConfig.MultipleRows = true
				return cfg
			},
			"Message: `multiple-rows` is not supported when foreign_key_checks=1",
		},
	}

	for _, tc := range testCases {
		cfg := tc.genFunc()
		err := cfg.Adjust(true)
		require.ErrorContains(t, err, tc.errMsg)
	}
}

func TestSubTaskAdjustAllowsDMLBoundaryOptionsWhenForeignKeyChecksOff(t *testing.T) {
	cfg := &SubTaskConfig{
		Name:     "test-task",
		SourceID: "mysql-instance-01",
		To: dbconfig.DBConfig{
			Session: map[string]string{"foreign_key_checks": "0"},
		},
		SyncerConfig: SyncerConfig{
			Compact:      true,
			MultipleRows: true,
		},
	}
	require.NoError(t, cfg.Adjust(false))
}

func TestSubTaskBlockAllowList(t *testing.T) {
	filterRules1 := &filter.Rules{
		DoDBs: []string{"s1"},
	}

	filterRules2 := &filter.Rules{
		DoDBs: []string{"s2"},
	}

	cfg := &SubTaskConfig{
		Name:     "test",
		SourceID: "source-1",
		BWList:   filterRules1,
	}

	// BAList is nil, will set BAList = BWList
	err := cfg.Adjust(false)
	require.NoError(t, err)
	require.Equal(t, filterRules1, cfg.BAList)

	// BAList is not nil, will not update it
	cfg.BAList = filterRules2
	err = cfg.Adjust(false)
	require.NoError(t, err)
	require.Equal(t, filterRules2, cfg.BAList)
}

func TestSubTaskAdjustLoaderS3Dir(t *testing.T) {
	cfg := &SubTaskConfig{
		Name:     "test",
		SourceID: "source-1",
		Mode:     ModeAll,
	}

	// default loader
	cfg.LoaderConfig = DefaultLoaderConfig()
	err := cfg.Adjust(false)
	require.NoError(t, err)
	require.Equal(t, defaultDir+"."+cfg.Name, cfg.LoaderConfig.Dir)

	// file
	cfg.LoaderConfig = LoaderConfig{
		PoolSize:   defaultPoolSize,
		Dir:        "file:///tmp/storage",
		ImportMode: LoadModeSQL,
	}
	err = cfg.Adjust(false)
	require.NoError(t, err)
	require.Equal(t, "file:///tmp/storage"+"."+cfg.Name, cfg.LoaderConfig.Dir)

	cfg.LoaderConfig = LoaderConfig{
		PoolSize:   defaultPoolSize,
		Dir:        "./dump_data",
		ImportMode: LoadModeSQL,
	}
	err = cfg.Adjust(false)
	require.NoError(t, err)
	require.Equal(t, "./dump_data"+"."+cfg.Name, cfg.LoaderConfig.Dir)

	// s3
	cfg.LoaderConfig = LoaderConfig{
		PoolSize:   defaultPoolSize,
		Dir:        "s3://bucket2/prefix",
		ImportMode: LoadModeSQL,
	}
	err = cfg.Adjust(false)
	require.NoError(t, err)
	require.Equal(t, "s3://bucket2/prefix"+"/"+cfg.Name+"."+cfg.SourceID, cfg.LoaderConfig.Dir)

	cfg.LoaderConfig = LoaderConfig{
		PoolSize:   defaultPoolSize,
		Dir:        "s3://bucket3/prefix/path?endpoint=https://127.0.0.1:9000&force_path_style=0&SSE=aws:kms&sse-kms-key-id=TestKey&xyz=abc",
		ImportMode: LoadModeSQL,
	}
	err = cfg.Adjust(false)
	require.NoError(t, err)
	require.Equal(t, "s3://bucket3/prefix/path/"+cfg.Name+"."+cfg.SourceID+"?endpoint=https://127.0.0.1:9000&force_path_style=0&SSE=aws:kms&sse-kms-key-id=TestKey&xyz=abc", cfg.LoaderConfig.Dir)

	// invaild dir
	cfg.LoaderConfig = LoaderConfig{
		PoolSize:   defaultPoolSize,
		Dir:        "1invalid:",
		ImportMode: LoadModeSQL,
	}
	err = cfg.Adjust(false)
	require.ErrorContains(t, err, "Message: loader's dir 1invalid: is invalid")

	// use loader and not s3
	cfg.LoaderConfig = LoaderConfig{
		PoolSize:   defaultPoolSize,
		Dir:        "file:///tmp/storage",
		ImportMode: LoadModeSQL,
	}
	err = cfg.Adjust(false)
	require.NoError(t, err)
	require.Equal(t, "file:///tmp/storage."+cfg.Name, cfg.LoaderConfig.Dir)

	cfg.LoaderConfig = LoaderConfig{
		PoolSize:   defaultPoolSize,
		Dir:        "./dumpdir",
		ImportMode: LoadModeSQL,
	}
	err = cfg.Adjust(false)
	require.NoError(t, err)
	require.Equal(t, "./dumpdir."+cfg.Name, cfg.LoaderConfig.Dir)

	// use loader and s3
	cfg.LoaderConfig = LoaderConfig{
		PoolSize:   defaultPoolSize,
		Dir:        "s3://bucket2/prefix",
		ImportMode: LoadModeLoader,
	}
	err = cfg.Adjust(false)
	require.ErrorContains(t, err, "Message: loader's dir s3://bucket2/prefix is s3 dir, but s3 is not supported")

	// not all or full mode
	cfg.Mode = ModeIncrement
	cfg.LoaderConfig = LoaderConfig{
		PoolSize:   defaultPoolSize,
		Dir:        "1invalid:",
		ImportMode: LoadModeSQL,
	}
	err = cfg.Adjust(false)
	require.NoError(t, err)
	require.Equal(t, "1invalid:", cfg.LoaderConfig.Dir)
}

func TestStorageCredentialsInConfigErrors(t *testing.T) {
	for _, tc := range []struct {
		dir  string
		mode LoadMode
	}{
		{"s3://bucket/path?access-key=private-ak&secret-access-key=private-sk", LoadModeLoader},
		{"s3://bucket:bad/path?secret-access-key=private-sk", LoadModeSQL},
	} {
		cfg := &SubTaskConfig{
			Name: "task-one", SourceID: "source-one", Mode: ModeAll,
			LoaderConfig: LoaderConfig{Dir: tc.dir, ImportMode: tc.mode, PoolSize: defaultPoolSize},
		}
		err := cfg.Adjust(false)
		require.Error(t, err)
		require.NotContains(t, err.Error(), "private-")
		require.Equal(t, tc.dir, cfg.Dir)
	}
}

func TestDBConfigClone(t *testing.T) {
	a := &dbconfig.DBConfig{
		Host:     "127.0.0.1",
		Port:     4306,
		User:     "root",
		Password: "123",
		Session:  map[string]string{"1": "1"},
		RawDBCfg: dbconfig.DefaultRawDBConfig(),
	}

	// When add new fields, also update this value
	require.Equal(t, 9, reflect.Indirect(reflect.ValueOf(a)).NumField())

	b := a.Clone()
	require.Equal(t, a, b)
	require.NotSame(t, a.RawDBCfg, b.RawDBCfg)

	a.RawDBCfg.MaxIdleConns = 123
	require.NotEqual(t, a, b)

	packet := 1
	a.MaxAllowedPacket = &packet
	b = a.Clone()
	require.Equal(t, a, b)
	require.NotSame(t, a.MaxAllowedPacket, b.MaxAllowedPacket)

	a.Session["2"] = "2"
	require.NotEqual(t, a, b)

	a.RawDBCfg = nil
	a.Security = &security.Security{}
	b = a.Clone()
	require.Equal(t, a, b)
	require.NotSame(t, a.Security, b.Security)
}

func TestFetchTZSetting(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	mock.ExpectQuery("SELECT cast\\(TIMEDIFF\\(NOW\\(6\\), UTC_TIMESTAMP\\(6\\)\\) as time\\);").
		WillReturnRows(mock.NewRows([]string{""}).AddRow("01:00:00"))
	tz, err := FetchTimeZoneSetting(context.Background(), db)
	require.NoError(t, err)
	require.Equal(t, "+01:00", tz)
}

func TestSubTaskConfigMarshalAtomic(t *testing.T) {
	var (
		uuid     = "test-uuid"
		dumpUUID = "test-dump-uuid"
	)
	cfg := &SubTaskConfig{
		Name:             "test",
		SourceID:         "source-1",
		UUID:             uuid,
		DumpUUID:         dumpUUID,
		IOTotalBytes:     atomic.NewUint64(100),
		DumpIOTotalBytes: atomic.NewUint64(200),
	}
	require.Equal(t, cfg.IOTotalBytes.Load(), uint64(100))
	require.Equal(t, cfg.DumpIOTotalBytes.Load(), uint64(200))

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			data, err := json.Marshal(cfg)
			require.NoError(t, err)
			jsonMap := make(map[string]interface{})
			err = json.Unmarshal(data, &jsonMap)
			require.NoError(t, err)

			// Check atomic values exist and are numbers
			ioBytes, ok := jsonMap["io-total-bytes"].(float64)
			require.True(t, ok, "io-total-bytes should be a number")
			require.GreaterOrEqual(t, ioBytes, float64(100))

			dumpBytes, ok := jsonMap["dump-io-total-bytes"].(float64)
			require.True(t, ok, "dump-io-total-bytes should be a number")
			require.GreaterOrEqual(t, dumpBytes, float64(200))

			// UUID fields should not be present in JSON
			_, hasUUID := jsonMap["uuid"]
			_, hasDumpUUID := jsonMap["dump-uuid"]
			require.False(t, hasUUID, "UUID should not be in JSON")
			require.False(t, hasDumpUUID, "DumpUUID should not be in JSON")
		}()

		wg.Add(1)
		go func() {
			defer wg.Done()

			newCfg, err := cfg.Clone()
			require.NoError(t, err)

			// Check atomic values exist and are numbers
			require.GreaterOrEqual(t, newCfg.IOTotalBytes.Load(), uint64(100))
			require.GreaterOrEqual(t, newCfg.DumpIOTotalBytes.Load(), uint64(200))
			require.Equal(t, newCfg.UUID, uuid)
			require.Equal(t, newCfg.DumpUUID, dumpUUID)
		}()

		wg.Add(1)
		go func() {
			defer wg.Done()
			cfg.IOTotalBytes.Add(1)
			cfg.DumpIOTotalBytes.Add(1)
		}()
	}
	wg.Wait()

	require.Equal(t, cfg.IOTotalBytes.Load(), uint64(110))
	require.Equal(t, cfg.DumpIOTotalBytes.Load(), uint64(210))
}

func TestLoaderConfigImportModeImportInto(t *testing.T) {
	cfg := &SubTaskConfig{
		Name:     "test",
		SourceID: "source",
		Mode:     ModeFull,
		From: dbconfig.DBConfig{
			Host: "127.0.0.1",
			Port: 3306,
			User: "root",
		},
		To: dbconfig.DBConfig{
			Host: "127.0.0.1",
			Port: 4000,
			User: "root",
		},
	}

	// Test import-into mode is valid
	cfg.LoaderConfig = LoaderConfig{
		PoolSize:   defaultPoolSize,
		Dir:        "s3://bucket/prefix",
		ImportMode: LoadModeImportInto,
	}
	err := cfg.Adjust(false)
	require.NoError(t, err)
	require.Equal(t, LoadModeImportInto, cfg.LoaderConfig.ImportMode)

	// Test invalid mode
	cfg.LoaderConfig = LoaderConfig{
		PoolSize:   defaultPoolSize,
		Dir:        "s3://bucket/prefix",
		ImportMode: "invalid-mode",
	}
	err = cfg.Adjust(false)
	require.ErrorContains(t, err, "invalid load mode")
}

func TestSubTaskConfigRedacted(t *testing.T) {
	cfg := NewSubTaskConfig()
	cfg.Name = "task-one"
	cfg.LoaderConfig.Dir = "./dump"
	require.Equal(t, cfg.String(), cfg.Redacted().String(),
		"log formatting must not change for ordinary configurations")
	raw := "s3://bucket/path?access-key=private-ak&secret-access-key=private-sk"
	cfg.LoaderConfig.Dir = raw
	before := cfg.String()
	output := cfg.Redacted().String()
	require.NotContains(t, output, "private-")
	require.Contains(t, output, "bucket/path")
	require.Equal(t, before, cfg.String())
	require.Equal(t, raw, cfg.LoaderConfig.Dir)

	// database passwords and inline TLS contents are not exposed by Redacted
	cfg.From.Password = "upstream-secret"
	cfg.To.Password = "downstream-secret"
	cfg.To.Security = &security.Security{
		SSLCABytes:    []byte("ca"),
		SSLCertBytes:  []byte("cert"),
		SSLKeyBytes:   []byte("key"),
		SSLKeyBase64:  "key-base64",
		CertAllowedCN: []string{"cn"},
	}
	cfg.LoaderConfig.Security = &security.Security{
		SSLCABytes:  []byte("loader-ca"),
		SSLKeyBytes: []byte("loader-key"),
	}
	redacted := cfg.Redacted()
	require.Equal(t, ObfuscatedPasswordForFeedback, redacted.From.Password)
	require.Equal(t, ObfuscatedPasswordForFeedback, redacted.To.Password)
	require.Empty(t, redacted.To.Security.SSLCABytes)
	require.Empty(t, redacted.To.Security.SSLCertBytes)
	require.Empty(t, redacted.To.Security.SSLKeyBytes)
	require.Empty(t, redacted.To.Security.SSLKeyBase64)
	require.Equal(t, []string{"cn"}, []string(redacted.To.Security.CertAllowedCN))
	require.Empty(t, redacted.LoaderConfig.Security.SSLCABytes)
	require.Empty(t, redacted.LoaderConfig.Security.SSLKeyBytes)
	// the original config must not be modified
	require.Equal(t, "downstream-secret", cfg.To.Password)
	require.Equal(t, []byte("key"), cfg.To.Security.SSLKeyBytes)
}

// TestSubTaskConfigRedactedStorage covers the API-facing variant: the subtask
// config API feeds sync_diff_inspector, so database credentials must survive
// while storage credentials are still hidden.
func TestSubTaskConfigRedactedStorage(t *testing.T) {
	cfg := NewSubTaskConfig()
	cfg.Name = "task-one"
	raw := "s3://bucket/path?access-key=private-ak&secret-access-key=private-sk"
	cfg.LoaderConfig.Dir = raw
	cfg.From.Password = "upstream-secret"
	cfg.To.Password = "downstream-secret"
	cfg.To.Security = &security.Security{
		SSLCABytes:  []byte("ca"),
		SSLKeyBytes: []byte("key"),
	}
	cfg.LoaderConfig.Security = &security.Security{SSLKeyBytes: []byte("loader-key")}

	sanitized := cfg.RedactedStorage()
	require.NotContains(t, sanitized.LoaderConfig.Dir, "private-")
	require.Contains(t, sanitized.LoaderConfig.Dir, "bucket/path")
	require.Equal(t, "upstream-secret", sanitized.From.Password)
	require.Equal(t, "downstream-secret", sanitized.To.Password)
	require.Equal(t, []byte("key"), sanitized.To.Security.SSLKeyBytes)
	require.Equal(t, []byte("loader-key"), sanitized.LoaderConfig.Security.SSLKeyBytes)
	// the original config must not be modified
	require.Equal(t, raw, cfg.LoaderConfig.Dir)

	out, err := sanitized.Toml()
	require.NoError(t, err)
	require.Contains(t, out, "downstream-secret")
	require.NotContains(t, out, "private-sk")
}

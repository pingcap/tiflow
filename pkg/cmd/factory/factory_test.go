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

package factory

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/stretchr/testify/require"
)

func TestStoreCredentialsPermissions(t *testing.T) {
	for _, existing := range []bool{false, true} {
		name := "new"
		if existing {
			name = "existing"
		}
		t.Run(name, func(t *testing.T) {
			filename := filepath.Join(t.TempDir(), defaultCrendentialConfigFile)
			dir := filepath.Dir(filename)
			if existing {
				require.NoError(t, os.MkdirAll(dir, 0o755))
				require.NoError(t, os.Chmod(dir, 0o755))
				require.NoError(t, os.WriteFile(filename, []byte("old contents that must be truncated before writing new credentials"), 0o644))
				require.NoError(t, os.Chmod(filename, 0o644))
			}
			auth := &ClientAuth{User: "test-user", Password: "test-password"}
			require.NoError(t, auth.storeToPath(filename))
			for path, mode := range map[string]os.FileMode{dir: 0o700, filename: 0o600} {
				info, err := os.Stat(path)
				require.NoError(t, err)
				require.Equal(t, mode, info.Mode().Perm())
			}
			var stored ClientAuth
			_, err := toml.DecodeFile(filename, &stored)
			require.NoError(t, err)
			require.Equal(t, *auth, stored)
		})
	}
}

func TestStoreCredentialsDirectoryError(t *testing.T) {
	dir := filepath.Join(t.TempDir(), ".ticdc")
	require.NoError(t, os.WriteFile(dir, []byte("not a directory"), 0o600))
	auth := &ClientAuth{Password: "test-password"}
	err := auth.storeToPath(filepath.Join(dir, "credentials"))
	require.Error(t, err)
	require.NotContains(t, err.Error(), auth.Password)
	contents, err := os.ReadFile(dir)
	require.NoError(t, err)
	require.Equal(t, "not a directory", string(contents))
}

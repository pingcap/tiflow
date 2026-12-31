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

package config

import (
	"bytes"
	"fmt"
	"os"
	"path"
	"reflect"
	"testing"

	"github.com/pingcap/tiflow/dm/config/security"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

const (
	caFile        = "ca.pem"
	caFileContent = `
-----BEGIN CERTIFICATE-----
test no content
-----END CERTIFICATE-----
`
	certFile        = "cert.pem"
	certFileContent = `
-----BEGIN CERTIFICATE-----
test no content
-----END CERTIFICATE-----
`
	keyFile        = "key.pem"
	keyFileContent = `
-----BEGIN RSA PRIVATE KEY-----
test no content
-----END RSA PRIVATE KEY-----
`
)

var (
	caFilePath   string
	certFilePath string
	keyFilePath  string
)

func createTestFixture(t *testing.T) {
	t.Helper()

	dir := t.TempDir()

	caFilePath = path.Join(dir, caFile)
	err := os.WriteFile(caFilePath, []byte(caFileContent), 0o644)
	require.NoError(t, err)

	certFilePath = path.Join(dir, certFile)
	err = os.WriteFile(certFilePath, []byte(certFileContent), 0o644)
	require.NoError(t, err)

	keyFilePath = path.Join(dir, keyFile)
	err = os.WriteFile(keyFilePath, []byte(keyFileContent), 0o644)
	require.NoError(t, err)
}

func TestPessimistSuite(t *testing.T) {
	suite.Run(t, new(testTLSConfig))
}

type testTLSConfig struct {
	suite.Suite

	noContent []byte
}

func (c *testTLSConfig) SetupSuite() {
	createTestFixture(c.T())
	c.noContent = []byte("test no content")
}

func (c *testTLSConfig) TestLoadAndClearContent() {
	s := &security.Security{
		SSLCA:   caFilePath,
		SSLCert: certFilePath,
		SSLKey:  keyFilePath,
	}
	err := s.LoadTLSContent()
	c.Require().NoError(err)
	c.Require().Greater(len(s.SSLCABytes), 0)
	c.Require().Greater(len(s.SSLCertBytes), 0)
	c.Require().Greater(len(s.SSLKeyBytes), 0)

	c.Require().True(bytes.Contains(s.SSLCABytes, c.noContent))
	c.Require().True(bytes.Contains(s.SSLCertBytes, c.noContent))
	c.Require().True(bytes.Contains(s.SSLKeyBytes, c.noContent))

	s.ClearSSLBytesData()
	c.Require().Len(s.SSLCABytes, 0)
	c.Require().Len(s.SSLCertBytes, 0)
	c.Require().Len(s.SSLKeyBytes, 0)

	s.SSLCABase64 = "MTIz"
	err = s.LoadTLSContent()
	c.Require().NoError(err)
	c.Require().Greater(len(s.SSLCABytes), 0)
}

func TestLoadTLSContentRejectsEmptyFiles(t *testing.T) {
	empty := path.Join(t.TempDir(), "empty.pem")
	require.NoError(t, os.WriteFile(empty, nil, 0o600))
	for _, s := range []security.Security{{SSLCA: empty}, {SSLCert: empty}, {SSLKey: empty}} {
		require.ErrorContains(t, s.LoadTLSContent(), "is empty")
	}

	// Inline content takes precedence. The marker must block file fallback.
	s := &security.Security{SSLCA: empty, SSLCABase64: "Y2E="}
	require.NoError(t, s.LoadTLSContent())
	require.Equal(t, []byte("ca"), s.SSLCABytes)
	redacted := s.Clone()
	redacted.RedactTLSContent()
	require.ErrorContains(t, redacted.LoadTLSContent(), "redacted by get-config")
}

func TestRedactMixedTLSContent(t *testing.T) {
	file := path.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(file, []byte("file-ca"), 0o600))
	s := &security.Security{SSLCA: file, SSLCABase64: "Y2E="}
	require.NoError(t, s.LoadTLSContent())
	require.Equal(t, []byte("ca"), s.SSLCABytes)
	s.RedactTLSContent()
	require.Equal(t, file, s.SSLCA)
	require.ErrorContains(t, s.LoadTLSContent(), "redacted by get-config")
	require.Empty(t, s.SSLCABytes)

	// Explicitly choosing the path works, including after a file-only export.
	s.SSLCABase64 = ""
	require.NoError(t, s.LoadTLSContent())
	s.RedactTLSContent()
	require.NoError(t, s.LoadTLSContent())
	require.Equal(t, []byte("file-ca"), s.SSLCABytes)
}

func TestClearInlineTLSContent(t *testing.T) {
	original := &security.Security{
		SSLCA: "ca.pem", SSLCert: "cert.pem", SSLKey: "key.pem",
		SSLCABytes: []byte("ca"), SSLCertBytes: []byte("cert"), SSLKeyBytes: []byte("key"),
		SSLCABase64: "Y2E=", SSLCertBase64: "Y2VydA==", SSLKeyBase64: "a2V5",
	}
	require.NoError(t, original.CertAllowedCN.Set("client"))
	redacted := original.Clone()
	redacted.ClearSSLBytesData()
	require.Empty(t, redacted.SSLCABytes)
	require.Empty(t, redacted.SSLCertBytes)
	require.Empty(t, redacted.SSLKeyBytes)
	require.Empty(t, redacted.SSLCABase64)
	require.Empty(t, redacted.SSLCertBase64)
	require.Empty(t, redacted.SSLKeyBase64)
	require.Equal(t, original.SSLCA, redacted.SSLCA)
	require.Equal(t, original.SSLCert, redacted.SSLCert)
	require.Equal(t, original.SSLKey, redacted.SSLKey)
	require.Equal(t, original.CertAllowedCN, redacted.CertAllowedCN)
	require.Equal(t, "a2V5", original.SSLKeyBase64)
	require.Equal(t, []byte("key"), original.SSLKeyBytes)
	redacted.ClearSSLBytesData() // also safe for already-empty content
}

func (c *testTLSConfig) TestTLSTaskConfig() {
	taskRowStr := fmt.Sprintf(`---
name: test
task-mode: all
target-database:
    host: "127.0.0.1"
    port: 3307
    user: "root"
    password: "123456"
    security:
      ssl-ca: %s
      ssl-cert: %s
      ssl-key: %s
block-allow-list:
  instance:
    do-dbs: ["dm_benchmark"]
mysql-instances:
  - source-id: "mysql-replica-01-tls"
    block-allow-list: "instance"
`, caFilePath, certFilePath, keyFilePath)
	task1 := NewTaskConfig()
	err := task1.RawDecode(taskRowStr)
	c.Require().NoError(err)
	c.Require().NoError(task1.TargetDB.Security.LoadTLSContent())
	// test load tls content
	c.Require().True(bytes.Contains(task1.TargetDB.Security.SSLCABytes, c.noContent))
	c.Require().True(bytes.Contains(task1.TargetDB.Security.SSLCertBytes, c.noContent))
	c.Require().True(bytes.Contains(task1.TargetDB.Security.SSLKeyBytes, c.noContent))

	// test after to string, taskStr can be `Decode` normally
	taskStr := task1.String()
	task2 := NewTaskConfig()
	err = task2.FromYaml(taskStr)
	c.Require().NoError(err)
	c.Require().True(bytes.Contains(task2.TargetDB.Security.SSLCABytes, c.noContent))
	c.Require().True(bytes.Contains(task2.TargetDB.Security.SSLCertBytes, c.noContent))
	c.Require().True(bytes.Contains(task2.TargetDB.Security.SSLKeyBytes, c.noContent))
	c.Require().NoError(task2.adjust())
}

func (c *testTLSConfig) TestClone() {
	s := &security.Security{
		SSLCA:         "a",
		SSLCert:       "b",
		SSLKey:        "c",
		CertAllowedCN: []string{"d"},
		SSLCABytes:    nil,
		SSLKeyBytes:   []byte("e"),
		SSLCertBytes:  []byte("f"),
	}
	// When add new fields, also update this value
	// TODO: check it
	c.Require().Equal(10, reflect.TypeOf(*s).NumField())
	clone := s.Clone()
	c.Require().Equal(s, clone)
	clone.CertAllowedCN[0] = "g"
	c.Require().NotEqual(s, clone)
}

func TestWriteTLSContentToFiles(t *testing.T) {
	taskName := "TestWriteTLSContentToFiles"
	s := &security.Security{
		SSLCA:         "a",
		SSLCert:       "b",
		SSLKey:        "c",
		CertAllowedCN: []string{"d"},
		SSLCABytes:    []byte("e"),
		SSLKeyBytes:   []byte("f"),
		SSLCertBytes:  []byte("g"),
	}
	err := s.WriteTLSContentToFiles(taskName)
	require.NoError(t, err)
	require.Contains(t, s.SSLCA, taskName)
	require.Contains(t, s.SSLCert, taskName)
	require.Contains(t, s.SSLKey, taskName)
}

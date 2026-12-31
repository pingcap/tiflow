// Copyright 2020 PingCAP, Inc.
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

package security

import (
	"encoding/base64"
	"fmt"
	"os"

	certificate "github.com/pingcap/tiflow/pkg/security"
)

// Security config.
type Security struct {
	SSLCA         string   `toml:"ssl-ca" json:"ssl-ca" yaml:"ssl-ca"`
	SSLCert       string   `toml:"ssl-cert" json:"ssl-cert" yaml:"ssl-cert"`
	SSLKey        string   `toml:"ssl-key" json:"ssl-key" yaml:"ssl-key"`
	CertAllowedCN strArray `toml:"cert-allowed-cn" json:"cert-allowed-cn" yaml:"cert-allowed-cn"`
	SSLCABytes    []byte   `toml:"ssl-ca-bytes" json:"-" yaml:"ssl-ca-bytes"`
	SSLKeyBytes   []byte   `toml:"ssl-key-bytes" json:"-" yaml:"ssl-key-bytes"`
	SSLCertBytes  []byte   `toml:"ssl-cert-bytes" json:"-" yaml:"ssl-cert-bytes"`
	SSLCABase64   string   `toml:"ssl-ca-base64" json:"-" yaml:"ssl-ca-base64"`
	SSLKeyBase64  string   `toml:"ssl-key-base64" json:"-" yaml:"ssl-key-base64"`
	SSLCertBase64 string   `toml:"ssl-cert-base64" json:"-" yaml:"ssl-cert-base64"`
}

// used for parse string slice in flag.
type strArray []string

func (i *strArray) String() string {
	return fmt.Sprint([]string(*i))
}

func (i *strArray) Set(value string) error {
	*i = append(*i, value)
	return nil
}

// Not valid base64, so even older clients cannot decode it as TLS material.
const redactedTLS = "<redacted>"

// ValidateTLSContent rejects get-config markers without reading local files.
func (s *Security) ValidateTLSContent() error {
	if s == nil {
		return nil
	}
	if s.SSLCABase64 == redactedTLS || s.SSLCertBase64 == redactedTLS || s.SSLKeyBase64 == redactedTLS {
		return fmt.Errorf("TLS content was redacted by get-config; replace the placeholders with TLS material before reuse")
	}
	return nil
}

// LoadTLSContent loads TLS config from file or base64 fields.
func (s *Security) LoadTLSContent() error {
	if err := s.ValidateTLSContent(); err != nil {
		return err
	}
	var firstErr error
	convertAndAssign := func(source string, convert func(string) ([]byte, error), target *[]byte) {
		if firstErr != nil {
			return
		}
		// already loaded. And DM does not support certificate rotation.
		if len(*target) > 0 {
			return
		}

		if source == "" {
			return
		}

		dat, err := convert(source)
		if err != nil {
			firstErr = err
			return
		}
		*target = dat
	}

	convertAndAssign(s.SSLCABase64, base64.StdEncoding.DecodeString, &s.SSLCABytes)
	convertAndAssign(s.SSLKeyBase64, base64.StdEncoding.DecodeString, &s.SSLKeyBytes)
	convertAndAssign(s.SSLCertBase64, base64.StdEncoding.DecodeString, &s.SSLCertBytes)
	convertAndAssign(s.SSLCA, readTLSFile, &s.SSLCABytes)
	convertAndAssign(s.SSLKey, readTLSFile, &s.SSLKeyBytes)
	convertAndAssign(s.SSLCert, readTLSFile, &s.SSLCertBytes)
	return firstErr
}

func readTLSFile(path string) ([]byte, error) {
	data, err := os.ReadFile(path)
	// An empty file must not turn configured TLS into a plaintext connection.
	if err == nil && len(data) == 0 {
		return nil, fmt.Errorf("TLS file %q is empty", path)
	}
	return data, err
}

// ClearSSLBytesData clears inline TLS content in both byte and base64 forms.
// Certificate paths and allowed common names are preserved.
// Callers redacting responses must use a copy, not the live configuration.
func (s *Security) ClearSSLBytesData() {
	s.SSLCABytes = s.SSLCABytes[:0]
	s.SSLKeyBytes = s.SSLKeyBytes[:0]
	s.SSLCertBytes = s.SSLCertBytes[:0]
	s.SSLCABase64 = ""
	s.SSLKeyBase64 = ""
	s.SSLCertBase64 = ""
}

// RedactTLSContent preserves a marker for explicit base64 even if there is
// also a path: the file may hold different credentials. Bytes cached from
// a file alone can still be reloaded from that path.
func (s *Security) RedactTLSContent() {
	original := *s
	s.ClearSSLBytesData()
	if original.SSLCABase64 != "" || (s.SSLCA == "" && len(original.SSLCABytes) > 0) {
		s.SSLCABase64 = redactedTLS
	}
	if original.SSLCertBase64 != "" || (s.SSLCert == "" && len(original.SSLCertBytes) > 0) {
		s.SSLCertBase64 = redactedTLS
	}
	if original.SSLKeyBase64 != "" || (s.SSLKey == "" && len(original.SSLKeyBytes) > 0) {
		s.SSLKeyBase64 = redactedTLS
	}
}

// Clone returns a deep copy of Security.
func (s *Security) Clone() *Security {
	if s == nil {
		return nil
	}
	clone := *s
	clone.CertAllowedCN = append(strArray(nil), s.CertAllowedCN...)
	clone.SSLCABytes = append([]byte(nil), s.SSLCABytes...)
	clone.SSLKeyBytes = append([]byte(nil), s.SSLKeyBytes...)
	clone.SSLCertBytes = append([]byte(nil), s.SSLCertBytes...)
	clone.SSLCA = s.SSLCA
	clone.SSLCert = s.SSLCert
	clone.SSLKey = s.SSLKey
	return &clone
}

// WriteTLSContentToFiles write tls content to temp file and update tls path fields.
func (s *Security) WriteTLSContentToFiles(fileName string) error {
	var err error
	if s.SSLCA, err = certificate.WriteFile(fileName, s.SSLCABytes); err != nil {
		return err
	}
	if s.SSLCert, err = certificate.WriteFile(fileName, s.SSLCertBytes); err != nil {
		return err
	}
	if s.SSLKey, err = certificate.WriteFile(fileName, s.SSLKeyBytes); err != nil {
		return err
	}
	return nil
}

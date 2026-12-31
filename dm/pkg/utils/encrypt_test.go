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

package utils

import (
	"crypto/rand"
	"encoding/base64"
	"testing"

	"github.com/pingcap/tiflow/dm/pkg/encrypt"
	"github.com/pingcap/tiflow/dm/pkg/terror"
	"github.com/stretchr/testify/require"
)

func TestEncrypt(t *testing.T) {
	t.Cleanup(func() {
		encrypt.InitCipher(nil)
	})
	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)
	encrypt.InitCipher(key)

	plaintext := "abc@123"
	ciphertext, err := Encrypt(plaintext)
	require.NoError(t, err)

	plaintext2, err := Decrypt(ciphertext)
	require.NoError(t, err)
	require.Equal(t, plaintext, plaintext2)
	require.Equal(t, plaintext2, DecryptOrPlaintext(ciphertext))

	// invalid base64 string
	plaintext2, err = Decrypt("invalid-base64")
	require.True(t, terror.ErrEncCipherTextBase64Decode.Equal(err))
	require.Equal(t, "", plaintext2)
	require.Equal(t, "invalid-base64", DecryptOrPlaintext("invalid-base64"))

	// invalid ciphertext
	plaintext2, err = Decrypt(base64.StdEncoding.EncodeToString([]byte("invalid-plaintext")))
	require.Regexp(t, ".*can not decrypt password.*", err)
	require.Equal(t, "", plaintext2)

	require.Equal(t, "invalid-plaintext", DecryptOrPlaintext("invalid-plaintext"))

	encrypt.InitCipher(nil)
	_, err = Encrypt(plaintext)
	require.ErrorContains(t, err, "not initialized")

	base64Str := base64.StdEncoding.EncodeToString([]byte("plaintext"))
	plaintext2, err = Decrypt(base64Str)
	require.Regexp(t, ".*can not decrypt password.*", err)
	require.ErrorContains(t, err, "not initialized")
	require.Equal(t, "", plaintext2)
	require.Equal(t, base64Str, DecryptOrPlaintext(base64Str))
}

func TestEncryptLegacyIfInitialized(t *testing.T) {
	t.Cleanup(func() {
		encrypt.InitCipher(nil)
	})
	const password = "abc@123"
	encrypt.InitCipher(nil)
	got, err := EncryptLegacyIfInitialized(password)
	require.NoError(t, err)
	require.Equal(t, password, got)

	encrypt.InitCipher(make([]byte, 32))
	got, err = EncryptLegacyIfInitialized(password)
	require.NoError(t, err)
	require.NotEqual(t, password, got)
	decoded, err := base64.StdEncoding.DecodeString(got)
	require.NoError(t, err)
	require.False(t, encrypt.HasAEADPrefix(decoded))
	plaintext, err := DecryptIfEncrypted(got)
	require.NoError(t, err)
	require.Equal(t, password, plaintext)

	encrypt.InitCipher([]byte("invalid"))
	got, err = EncryptLegacyIfInitialized(password)
	require.Error(t, err)
	require.Empty(t, got)
}

func TestDecryptIfEncrypted(t *testing.T) {
	t.Cleanup(func() {
		encrypt.InitCipher(nil)
	})
	key := make([]byte, 32)
	encrypt.InitCipher(key)
	for _, password := range []string{"", "abc@123", "YWJj"} {
		got, err := DecryptIfEncrypted(password)
		require.NoError(t, err)
		require.Equal(t, password, got)
	}

	const password = "legacy password"
	legacy, err := encrypt.EncryptLegacy([]byte(password))
	require.NoError(t, err)
	encoded := base64.StdEncoding.EncodeToString(legacy)
	got, err := DecryptIfEncrypted(encoded)
	require.NoError(t, err)
	require.Equal(t, password, got)

	ciphertext, err := encrypt.Encrypt([]byte(password))
	require.NoError(t, err)
	valid := base64.StdEncoding.EncodeToString(ciphertext)
	mutatedHeader := append([]byte(nil), ciphertext...)
	mutatedHeader[16] = '@'
	got, err = DecryptIfEncrypted(base64.StdEncoding.EncodeToString(mutatedHeader))
	require.Error(t, err)
	require.Empty(t, got)
	ciphertext[len(ciphertext)-1] ^= 1
	got, err = DecryptIfEncrypted(base64.StdEncoding.EncodeToString(ciphertext))
	require.Error(t, err)
	require.Empty(t, got)

	encrypt.InitCipher(nil)
	got, err = DecryptIfEncrypted(encoded)
	require.NoError(t, err)
	require.Equal(t, encoded, got)
	got, err = DecryptIfEncrypted(valid)
	require.ErrorContains(t, err, "not initialized")
	require.Empty(t, got)

	key[0] = 1
	encrypt.InitCipher(key)
	got, err = DecryptIfEncrypted(valid)
	require.Error(t, err)
	require.Empty(t, got)
}

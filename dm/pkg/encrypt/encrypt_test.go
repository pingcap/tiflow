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

package encrypt

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCipher(t *testing.T) {
	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)

	t.Cleanup(func() {
		InitCipher(nil)
	})
	InitCipher(nil)
	require.IsType(t, &notInitializedCipher{}, defaultCipher)
	_, err = EncryptLegacy(nil)
	require.ErrorContains(t, err, "not initialized")

	InitCipher(key)
	require.IsType(t, &aesCipher{}, defaultCipher)

	require.NotEqual(t, ivSep[0], gcmPrefix[aes.BlockSize])
	for _, password := range []string{"", "a plain text"} {
		ciphertext, err := Encrypt([]byte(password))
		require.NoError(t, err)
		require.True(t, HasAEADPrefix(ciphertext))
		require.Len(t, ciphertext, len(gcmPrefix)+12+len(password)+16)

		plaintext, err := Decrypt(ciphertext)
		require.NoError(t, err)
		require.Equal(t, password, string(plaintext))

		_, err = Decrypt(ciphertext[:len(gcmPrefix)])
		require.Error(t, err)
		mutatedHeader := append([]byte(nil), ciphertext...)
		mutatedHeader[aes.BlockSize] = ivSep[0]
		require.True(t, HasAEADPrefix(mutatedHeader))
		_, err = Decrypt(mutatedHeader)
		require.Error(t, err)
		for i := len(gcmPrefix); i < len(ciphertext); i++ {
			ciphertext[i] ^= 1
			_, err = Decrypt(ciphertext)
			require.Error(t, err, "modified byte %d", i)
			ciphertext[i] ^= 1
		}
	}
}

func TestDecryptLegacyCFB(t *testing.T) {
	key := make([]byte, 32)
	block, err := aes.NewCipher(key)
	require.NoError(t, err)
	iv := make([]byte, aes.BlockSize)
	plaintext := []byte("legacy password")
	ciphertext := append(iv, ivSep...)
	ciphertext = append(ciphertext, plaintext...)
	body := ciphertext[len(iv)+len(ivSep):]
	cipher.NewCFBEncrypter(block, iv).XORKeyStream(body, plaintext)

	c := &aesCipher{secretKey: key}
	got, err := c.Decrypt(ciphertext)
	require.NoError(t, err)
	require.Equal(t, plaintext, got)

	_, err = c.Decrypt(iv)
	require.Error(t, err)
	ciphertext[len(iv)] = '!'
	_, err = c.Decrypt(ciphertext)
	require.Error(t, err)
}

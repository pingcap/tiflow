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
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"

	"github.com/pingcap/tiflow/dm/pkg/log"
	"github.com/pingcap/tiflow/dm/pkg/terror"
	"github.com/pingcap/tiflow/pkg/errors"
)

var (
	ivSep = []byte("@")
	// Byte aes.BlockSize must differ from the legacy CFB separator, and any
	// malformed header sharing gcmFamilyPrefix is rejected before legacy CFB.
	gcmFamilyPrefix = []byte("dm-password-gcm-")
	gcmPrefix       = []byte("dm-password-gcm-v1@")
)

// HasAEADPrefix reports whether ciphertext carries an AEAD header prefix.
func HasAEADPrefix(ciphertext []byte) bool {
	return bytes.HasPrefix(ciphertext, gcmFamilyPrefix)
}

// Cipher is the interface for encrypt/decrypt.
type Cipher interface {
	Encrypt(plaintext []byte) ([]byte, error)
	Decrypt(ciphertext []byte) ([]byte, error)
}

// defaultCipher is the default cipher, it should be initialized using
// InitCipher before any call to Encrypt and Decrypt.
// we keep it as a global variable to avoid change existing call site.
var defaultCipher Cipher = &notInitializedCipher{}

// InitCipher initializes the defaultCipher.
func InitCipher(key []byte) {
	if len(key) == 0 {
		log.L().Warn("empty secret key, password in config file will be in plain text")
		defaultCipher = &notInitializedCipher{}
		return
	}
	log.L().Info("password in config file will be encrypted")
	defaultCipher = &aesCipher{secretKey: key}
}

// IsInitialized returns whether the defaultCipher is initialized or not.
func IsInitialized() bool {
	_, ok := defaultCipher.(*aesCipher)
	return ok
}

// DM will guess whether the password is encrypted or not.
// to compatible with this behavior when InitCipher is not called,
// we use a notInitializedCipher to always return error.
type notInitializedCipher struct{}

const secretKeyNotInitializedError = `secret key not initialized. To enable encryption:
1. Create a file containing a 32-byte (64-character) hexadecimal AES-256 secret key.
2. Set 'secret-key-path' in DM-master's configuration file to point to this key file.
3. Restart DM-master to apply the configuration.
For details, see: https://docs.pingcap.com/tidb/stable/dm-customized-secret-key`

func (n *notInitializedCipher) Encrypt([]byte) ([]byte, error) {
	return nil, errors.New(secretKeyNotInitializedError)
}

func (n *notInitializedCipher) Decrypt([]byte) ([]byte, error) {
	return nil, errors.New(secretKeyNotInitializedError)
}

type aesCipher struct {
	secretKey []byte
}

func (c *aesCipher) Encrypt(plaintext []byte) ([]byte, error) {
	block, err := aes.NewCipher(c.secretKey)
	if err != nil {
		return nil, terror.ErrEncryptGenCipher.Delegate(err)
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, terror.ErrEncryptGenCipher.Delegate(err)
	}
	nonce, err := genIV(gcm.NonceSize())
	if err != nil {
		return nil, err
	}

	ciphertext := make([]byte, 0, len(gcmPrefix)+len(nonce)+len(plaintext)+gcm.Overhead())
	ciphertext = append(ciphertext, gcmPrefix...)
	ciphertext = append(ciphertext, nonce...)
	return gcm.Seal(ciphertext, nonce, plaintext, gcmPrefix), nil
}

func (c *aesCipher) Decrypt(ciphertext []byte) ([]byte, error) {
	block, err := aes.NewCipher(c.secretKey)
	if err != nil {
		return nil, err
	}

	if HasAEADPrefix(ciphertext) {
		if !bytes.HasPrefix(ciphertext, gcmPrefix) {
			return nil, terror.ErrCiphertextContextNotValid.Generate()
		}
		gcm, err := cipher.NewGCM(block)
		if err != nil {
			return nil, terror.ErrEncryptGenCipher.Delegate(err)
		}
		headerLen := len(gcmPrefix) + gcm.NonceSize()
		minLen := headerLen + gcm.Overhead()
		if len(ciphertext) < minLen {
			return nil, terror.ErrCiphertextLenNotValid.Generate(minLen, len(ciphertext))
		}
		nonce := ciphertext[len(gcmPrefix):headerLen]
		plaintext, err := gcm.Open(nil, nonce, ciphertext[headerLen:], gcmPrefix)
		if err != nil {
			return nil, terror.ErrCiphertextContextNotValid.Generate()
		}
		return plaintext, nil
	}

	if len(ciphertext) < block.BlockSize()+len(ivSep) {
		return nil, terror.ErrCiphertextLenNotValid.Generate(block.BlockSize()+len(ivSep), len(ciphertext))
	}

	if !bytes.Equal(ciphertext[block.BlockSize():block.BlockSize()+len(ivSep)], ivSep) {
		return nil, terror.ErrCiphertextContextNotValid.Generate()
	}

	iv := ciphertext[:block.BlockSize()]
	ciphertext = ciphertext[block.BlockSize()+len(ivSep):]
	plaintext := make([]byte, len(ciphertext))

	stream := cipher.NewCFBDecrypter(block, iv)
	stream.XORKeyStream(plaintext, ciphertext)

	return plaintext, nil
}

func genIV(n int) ([]byte, error) {
	b := make([]byte, n)
	_, err := rand.Read(b)
	return b, terror.ErrEncryptGenIV.Delegate(err)
}

// Encrypt encrypts plaintext to ciphertext.
func Encrypt(plaintext []byte) ([]byte, error) {
	return defaultCipher.Encrypt(plaintext)
}

// EncryptLegacy uses unauthenticated AES-CFB only for downgrade exports to older DM versions.
func EncryptLegacy(plaintext []byte) ([]byte, error) {
	c, ok := defaultCipher.(*aesCipher)
	if !ok {
		return nil, errors.New(secretKeyNotInitializedError)
	}
	block, err := aes.NewCipher(c.secretKey)
	if err != nil {
		return nil, terror.ErrEncryptGenCipher.Delegate(err)
	}
	iv, err := genIV(aes.BlockSize)
	if err != nil {
		return nil, err
	}

	headerLen := len(iv) + len(ivSep)
	ciphertext := make([]byte, headerLen+len(plaintext))
	copy(ciphertext, iv)
	copy(ciphertext[len(iv):], ivSep)
	cipher.NewCFBEncrypter(block, iv).XORKeyStream(ciphertext[headerLen:], plaintext)
	return ciphertext, nil
}

// Decrypt decrypts ciphertext to plaintext.
func Decrypt(ciphertext []byte) ([]byte, error) {
	return defaultCipher.Decrypt(ciphertext)
}

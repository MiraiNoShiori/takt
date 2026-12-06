package security

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"strings"
)

const cipherVersionPrefix = "v1:"

var (
	ErrSecretKeyNotConfigured = errors.New("TAKT_SECRET_KEY is required to encrypt or decrypt secrets and alert channel credentials")
	ErrInvalidCiphertext      = errors.New("invalid encrypted payload")
)

// CryptoBox encrypts and decrypts sensitive values using AES-256-GCM.
type CryptoBox struct {
	aead cipher.AEAD
}

// NewCryptoBox derives a 256-bit AES key from rawKey using SHA-256.
// Passing an empty rawKey returns an unconfigured box that rejects crypto operations cleanly.
func NewCryptoBox(rawKey string) (*CryptoBox, error) {
	trimmed := strings.TrimSpace(rawKey)
	if trimmed == "" {
		return &CryptoBox{}, nil
	}
	sum := sha256.Sum256([]byte(trimmed))
	block, err := aes.NewCipher(sum[:])
	if err != nil {
		return nil, fmt.Errorf("create aes cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("create gcm: %w", err)
	}
	return &CryptoBox{aead: aead}, nil
}

// Configured reports whether a valid encryption key has been loaded.
func (b *CryptoBox) Configured() bool {
	return b != nil && b.aead != nil
}

// Encrypt seals plaintext into a versioned base64 string (v1:<base64(nonce||ciphertext)>).
func (b *CryptoBox) Encrypt(plaintext string) (string, error) {
	if !b.Configured() {
		return "", ErrSecretKeyNotConfigured
	}
	nonce := make([]byte, b.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", fmt.Errorf("generate nonce: %w", err)
	}
	sealed := b.aead.Seal(nonce, nonce, []byte(plaintext), nil)
	return cipherVersionPrefix + base64.StdEncoding.EncodeToString(sealed), nil
}

// Decrypt opens a versioned ciphertext string produced by Encrypt.
func (b *CryptoBox) Decrypt(encoded string) (string, error) {
	if !b.Configured() {
		return "", ErrSecretKeyNotConfigured
	}
	if !strings.HasPrefix(encoded, cipherVersionPrefix) {
		return "", ErrInvalidCiphertext
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(encoded, cipherVersionPrefix))
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidCiphertext, err)
	}
	nonceSize := b.aead.NonceSize()
	if len(raw) < nonceSize+b.aead.Overhead() {
		return "", ErrInvalidCiphertext
	}
	nonce, ciphertext := raw[:nonceSize], raw[nonceSize:]
	plain, err := b.aead.Open(nil, nonce, ciphertext, nil)
	if err != nil {
		return "", fmt.Errorf("%w: authentication failed", ErrInvalidCiphertext)
	}
	return string(plain), nil
}

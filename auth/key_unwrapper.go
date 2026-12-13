package auth

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
)

const (
	// gcmNonceSize is the AES-GCM nonce size in bytes.
	gcmNonceSize = 12
)

// SigningKeyEntry represents a single derived signing key from Tigris.
type SigningKeyEntry struct {
	Date       string `json:"date"`   // YYYYMMDD format
	Region     string `json:"region"` // e.g., "auto"
	SigningKey string `json:"key"`    // hex-encoded 32-byte kSigning
}

// KeyUnwrapper decrypts derived signing keys from the X-Tigris-Proxy-Signing-Keys
// response header. Keys are encrypted with AES-256-GCM, with the client's access
// key as AAD. The encryption key depends on the proxy protocol of the request the
// header answers. Protocol 1 (Unwrap) uses SHA256(proxy_secret_key). Protocol 2
// (UnwrapV2) uses the SigV4 signing key of the proxy secret key for region "auto"
// and service "tigris-proxy-wrap", for the UTC day of the X-Tigris-Proxy-Timestamp
// TAG sent on that request.
type KeyUnwrapper struct {
	gcm      cipher.AEAD
	dateKeys *proxyDateKeys
}

// NewKeyUnwrapper creates a new key unwrapper using the proxy secret key.
func NewKeyUnwrapper(proxySecretKey string) (*KeyUnwrapper, error) {
	// Derive 256-bit encryption key from proxy secret
	keyHash := sha256.Sum256([]byte(proxySecretKey))

	block, err := aes.NewCipher(keyHash[:])
	if err != nil {
		return nil, fmt.Errorf("failed to create AES cipher: %w", err)
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("failed to create GCM: %w", err)
	}

	return &KeyUnwrapper{gcm: gcm, dateKeys: newProxyDateKeys(proxySecretKey)}, nil
}

// Unwrap decrypts and parses the X-Tigris-Proxy-Signing-Keys header value that
// answers a proxy protocol 1 request.
// The accessKey is used as additional authenticated data (AAD) to prevent
// ciphertext transplant attacks between different clients.
func (u *KeyUnwrapper) Unwrap(headerValue string, accessKey string) ([]SigningKeyEntry, error) {
	return openSigningKeys(u.gcm, headerValue, accessKey)
}

func (u *KeyUnwrapper) UnwrapV2(headerValue, accessKey, proxyTimestamp string) ([]SigningKeyEntry, error) {
	date, err := proxyDateOf(proxyTimestamp)
	if err != nil {
		return nil, err
	}

	key, err := u.dateKeys.forDate(date)
	if err != nil {
		return nil, err
	}

	return openSigningKeys(key.gcm, headerValue, accessKey)
}

func openSigningKeys(gcm cipher.AEAD, headerValue, accessKey string) ([]SigningKeyEntry, error) {
	// Base64 decode
	raw, err := base64.StdEncoding.DecodeString(headerValue)
	if err != nil {
		return nil, fmt.Errorf("failed to base64 decode signing keys header: %w", err)
	}

	// Validate minimum length: nonce (12) + at least 1 byte ciphertext + GCM tag (16)
	if len(raw) < gcmNonceSize+1+gcm.Overhead() {
		return nil, fmt.Errorf("signing keys header too short: %d bytes", len(raw))
	}

	// Split nonce and ciphertext+tag
	nonce := raw[:gcmNonceSize]
	ciphertext := raw[gcmNonceSize:]

	// Decrypt with client access key as AAD
	plaintext, err := gcm.Open(nil, nonce, ciphertext, []byte(accessKey))
	if err != nil {
		return nil, fmt.Errorf("failed to decrypt signing keys: %w", err)
	}

	// Parse JSON
	var entries []SigningKeyEntry
	if err := json.Unmarshal(plaintext, &entries); err != nil {
		return nil, fmt.Errorf("failed to parse signing keys JSON: %w", err)
	}

	return entries, nil
}

package auth

import (
	"crypto/aes"
	"crypto/cipher"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	ProxyProtocolV1 = 1
	ProxyProtocolV2 = 2

	proxySignatureV2Prefix = "v2="
	proxyKeyRegion         = "auto"
	proxySignService       = "tigris-proxy-sign"
	proxyWrapService       = "tigris-proxy-wrap"
	proxyDateLayout        = "20060102"
	maxProxyDateKeys       = 3
)

func IsProxySignatureV2(signature string) bool {
	return strings.HasPrefix(signature, proxySignatureV2Prefix)
}

func proxyDateOf(timestamp string) (string, error) {
	seconds, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		return "", fmt.Errorf("invalid proxy timestamp %q: %w", timestamp, err)
	}

	return time.Unix(seconds, 0).UTC().Format(proxyDateLayout), nil
}

type proxyDateKey struct {
	signKey []byte
	gcm     cipher.AEAD
}

type proxyDateKeys struct {
	secret string

	mu   sync.Mutex
	keys map[string]*proxyDateKey
}

func newProxyDateKeys(secret string) *proxyDateKeys {
	return &proxyDateKeys{secret: secret, keys: map[string]*proxyDateKey{}}
}

func (k *proxyDateKeys) forDate(date string) (*proxyDateKey, error) {
	k.mu.Lock()
	defer k.mu.Unlock()

	if key, ok := k.keys[date]; ok {
		return key, nil
	}

	key, err := deriveProxyDateKey(k.secret, date)
	if err != nil {
		return nil, err
	}

	if len(k.keys) >= maxProxyDateKeys {
		clear(k.keys)
	}
	k.keys[date] = key

	return key, nil
}

func deriveProxyDateKey(secret, date string) (*proxyDateKey, error) {
	kDate := hmacSHA256([]byte("AWS4"+secret), []byte(date))

	block, err := aes.NewCipher(proxyLadderKey(kDate, proxyWrapService))
	if err != nil {
		return nil, fmt.Errorf("failed to create AES cipher: %w", err)
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("failed to create GCM: %w", err)
	}

	return &proxyDateKey{signKey: proxyLadderKey(kDate, proxySignService), gcm: gcm}, nil
}

func proxyLadderKey(kDate []byte, service string) []byte {
	kRegion := hmacSHA256(kDate, []byte(proxyKeyRegion))
	kService := hmacSHA256(kRegion, []byte(service))

	return hmacSHA256(kService, []byte(terminationString))
}

package auth

import (
	"time"

	expirable "github.com/hashicorp/golang-lru/v2/expirable"
)

// DefaultAuthzCacheTTL is the default TTL for authorization cache entries.
const DefaultAuthzCacheTTL = 10 * time.Minute

// maxAuthzCacheSize is the maximum number of entries in the authorization cache.
// Each entry is an (access_key, bucket, operation) string key (~68 bytes) mapped to struct{} (0 bytes),
// plus LRU node overhead (~200 bytes). At ~260 bytes per entry, 1M entries ≈ 260MB.
const maxAuthzCacheSize = 1_000_000

// AuthzOperation identifies the S3 object operation class cached in AuthzCache.
// Each operation class is authorized and expires independently per (accessKey, bucket).
type AuthzOperation uint8

const (
	// AuthzRead authorizes cached object reads (GetObject / HeadObject).
	AuthzRead AuthzOperation = iota
	// AuthzWrite authorizes local object writes (PutObject) in tiered mode.
	AuthzWrite
	// AuthzDelete authorizes local object deletes (DeleteObject) in tiered mode.
	AuthzDelete
)

// String returns the canonical name of the authorization operation.
func (op AuthzOperation) String() string {
	switch op {
	case AuthzRead:
		return "read"
	case AuthzWrite:
		return "write"
	case AuthzDelete:
		return "delete"
	default:
		return "unknown"
	}
}

func (op AuthzOperation) valid() bool {
	return op == AuthzRead || op == AuthzWrite || op == AuthzDelete
}

// AuthzCache caches authorization decisions at the (access_key, bucket, operation) level.
// Read entries are granted after a client GetObject or HeadObject succeeds upstream,
// write entries after a plain PutObject succeeds upstream, and delete entries after a
// plain DeleteObject succeeds upstream. Revoke clears all operations for the
// (access_key, bucket) pair when Tigris returns 403, and entries expire independently
// after a configurable TTL.
//
// Uses hashicorp/golang-lru/v2/expirable for TTL-based expiration and bounded size.
type AuthzCache struct {
	cache *expirable.LRU[string, struct{}]
}

// NewAuthzCache creates a new authorization cache with the given TTL.
func NewAuthzCache(ttl time.Duration) *AuthzCache {
	if ttl <= 0 {
		ttl = DefaultAuthzCacheTTL
	}
	return &AuthzCache{
		cache: expirable.NewLRU[string, struct{}](maxAuthzCacheSize, nil, ttl),
	}
}

// IsAuthorized checks if the given access key has cached read authorization for the given bucket.
// Returns false if the entry is expired or not found.
func (c *AuthzCache) IsAuthorized(accessKey, bucket string) bool {
	return c.IsAuthorizedFor(accessKey, bucket, AuthzRead)
}

// IsAuthorizedFor checks if the given access key is authorized for the given operation on bucket.
// Returns false for unknown operations or when the entry is expired or not found.
func (c *AuthzCache) IsAuthorizedFor(accessKey, bucket string, op AuthzOperation) bool {
	if !op.valid() {
		return false
	}
	_, ok := c.cache.Get(authzKey(accessKey, bucket, op))
	return ok
}

// Grant records that the given access key has read authorization for the given bucket.
// The entry will expire after the configured TTL.
func (c *AuthzCache) Grant(accessKey, bucket string) {
	c.GrantOperation(accessKey, bucket, AuthzRead)
}

// GrantOperation records that the given access key is authorized for the given operation on bucket.
// Unknown operations are ignored. Each operation expires independently after the configured TTL.
func (c *AuthzCache) GrantOperation(accessKey, bucket string, op AuthzOperation) {
	if !op.valid() {
		return
	}
	c.cache.Add(authzKey(accessKey, bucket, op), struct{}{})
}

// Revoke immediately removes all cached operation authorizations for the given access key and bucket.
func (c *AuthzCache) Revoke(accessKey, bucket string) {
	c.cache.Remove(authzKey(accessKey, bucket, AuthzRead))
	c.cache.Remove(authzKey(accessKey, bucket, AuthzWrite))
	c.cache.Remove(authzKey(accessKey, bucket, AuthzDelete))
}

// Count returns the number of entries currently in the cache.
func (c *AuthzCache) Count() int {
	return c.cache.Len()
}

// authzKey builds the composite map key for the authorization cache.
func authzKey(accessKey, bucket string, op AuthzOperation) string {
	return accessKey + "\x00" + bucket + "\x00" + op.String()
}

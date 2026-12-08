package auth

import (
	"time"

	expirable "github.com/hashicorp/golang-lru/v2/expirable"
)

// DefaultAuthzCacheTTL is the default TTL for authorization cache entries.
const DefaultAuthzCacheTTL = 10 * time.Minute

// maxAuthzCacheSize is the maximum number of entries in the authorization cache.
// Each entry is an (access_key, bucket) string key (~60 bytes) mapped to struct{} (0 bytes),
// plus LRU node overhead (~200 bytes). At ~250 bytes per entry, 1M entries ≈ 250MB.
const maxAuthzCacheSize = 1_000_000

// Write operations the cache records separately from the read grant. A read
// grant never implies either: Tigris authorizes reads and writes independently
// (read-only roles, key-scoped shares, per-action IAM policies), so a write
// served locally must rest on upstream having accepted that same write from
// the key on the bucket.
const (
	WritePutObject    = "PutObject"
	WriteDeleteObject = "DeleteObject"
)

var writeOperations = []string{WritePutObject, WriteDeleteObject}

// AuthzCache caches authorization decisions at the (access_key, bucket) level.
// The read grant is recorded after a client GetObject or HeadObject succeeds
// upstream; a write grant after upstream accepts a plain object PutObject or
// DeleteObject from the key. Every grant of the pair is revoked when Tigris
// returns 403, and expires after a configurable TTL.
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

// IsAuthorized checks if the given access key is authorized for the given bucket.
// Returns false if the entry is expired or not found.
func (c *AuthzCache) IsAuthorized(accessKey, bucket string) bool {
	_, ok := c.cache.Get(authzKey(accessKey, bucket))
	return ok
}

// Grant records that the given access key is authorized for the given bucket.
// The entry will expire after the configured TTL.
func (c *AuthzCache) Grant(accessKey, bucket string) {
	c.cache.Add(authzKey(accessKey, bucket), struct{}{})
}

// IsWriteAuthorized reports whether upstream has accepted the given write
// operation from the access key on the bucket within the TTL. Unknown
// operations are never authorized.
func (c *AuthzCache) IsWriteAuthorized(accessKey, bucket, operation string) bool {
	if !isWriteOperation(operation) {
		return false
	}
	_, ok := c.cache.Get(writeAuthzKey(accessKey, bucket, operation))
	return ok
}

// GrantWrite records that upstream accepted the given write operation from the
// access key on the bucket. Unknown operations are ignored.
func (c *AuthzCache) GrantWrite(accessKey, bucket, operation string) {
	if !isWriteOperation(operation) {
		return
	}
	c.cache.Add(writeAuthzKey(accessKey, bucket, operation), struct{}{})
}

// Revoke immediately removes every authorization, read and write, for the
// given access key and bucket.
func (c *AuthzCache) Revoke(accessKey, bucket string) {
	c.cache.Remove(authzKey(accessKey, bucket))
	for _, operation := range writeOperations {
		c.cache.Remove(writeAuthzKey(accessKey, bucket, operation))
	}
}

// Count returns the number of entries currently in the cache.
func (c *AuthzCache) Count() int {
	return c.cache.Len()
}

// authzKey builds the composite map key for the read grant.
func authzKey(accessKey, bucket string) string {
	return accessKey + "\x00" + bucket
}

// writeAuthzKey builds the composite map key for a write grant. The operation
// follows a second separator, so it can never collide with a read key, whose
// bucket name cannot contain NUL.
func writeAuthzKey(accessKey, bucket, operation string) string {
	return accessKey + "\x00" + bucket + "\x00" + operation
}

func isWriteOperation(operation string) bool {
	for _, known := range writeOperations {
		if operation == known {
			return true
		}
	}
	return false
}

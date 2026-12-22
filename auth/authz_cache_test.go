package auth

import (
	"testing"
	"time"
)

func TestAuthzCache_GrantAndCheck(t *testing.T) {
	cache := NewAuthzCache(10 * time.Minute)

	if cache.IsAuthorized("AKID1", "my-bucket") {
		t.Error("IsAuthorized() should return false for empty cache")
	}

	cache.Grant("AKID1", "my-bucket")

	if !cache.IsAuthorized("AKID1", "my-bucket") {
		t.Error("IsAuthorized() should return true after Grant")
	}

	// Different bucket should not be authorized
	if cache.IsAuthorized("AKID1", "other-bucket") {
		t.Error("IsAuthorized() should return false for different bucket")
	}

	// Different access key should not be authorized
	if cache.IsAuthorized("AKID2", "my-bucket") {
		t.Error("IsAuthorized() should return false for different access key")
	}
}

func TestAuthzCache_Revoke(t *testing.T) {
	cache := NewAuthzCache(10 * time.Minute)

	cache.Grant("AKID1", "my-bucket")
	if !cache.IsAuthorized("AKID1", "my-bucket") {
		t.Fatal("IsAuthorized() should return true after Grant")
	}

	cache.Revoke("AKID1", "my-bucket")
	if cache.IsAuthorized("AKID1", "my-bucket") {
		t.Error("IsAuthorized() should return false after Revoke")
	}
}

func TestAuthzCache_Expiry(t *testing.T) {
	// Use a very short TTL for testing
	cache := NewAuthzCache(10 * time.Millisecond)

	cache.Grant("AKID1", "my-bucket")
	if !cache.IsAuthorized("AKID1", "my-bucket") {
		t.Fatal("IsAuthorized() should return true immediately after Grant")
	}

	// Wait for expiry
	time.Sleep(20 * time.Millisecond)

	if cache.IsAuthorized("AKID1", "my-bucket") {
		t.Error("IsAuthorized() should return false after TTL expires")
	}
}

func TestAuthzCache_Count(t *testing.T) {
	cache := NewAuthzCache(10 * time.Minute)

	if cache.Count() != 0 {
		t.Errorf("Count() = %d, want 0", cache.Count())
	}

	cache.Grant("AKID1", "bucket1")
	cache.Grant("AKID1", "bucket2")
	cache.Grant("AKID2", "bucket1")

	if cache.Count() != 3 {
		t.Errorf("Count() = %d, want 3", cache.Count())
	}
}

func TestAuthzCache_DefaultTTL(t *testing.T) {
	// Zero TTL should use default
	cache := NewAuthzCache(0)

	cache.Grant("AKID1", "bucket1")
	if !cache.IsAuthorized("AKID1", "bucket1") {
		t.Error("IsAuthorized() should return true with default TTL")
	}
}

func TestAuthzCache_RevokeNonexistent(t *testing.T) {
	cache := NewAuthzCache(10 * time.Minute)

	// Should not panic
	cache.Revoke("AKID1", "nonexistent-bucket")
}

func TestAuthzCache_OperationScoping(t *testing.T) {
	cache := NewAuthzCache(10 * time.Minute)

	cache.Grant("AKID1", "my-bucket")
	if !cache.IsAuthorized("AKID1", "my-bucket") || !cache.IsAuthorizedFor("AKID1", "my-bucket", AuthzRead) {
		t.Fatal("Grant should authorize AuthzRead")
	}
	if cache.IsAuthorizedFor("AKID1", "my-bucket", AuthzWrite) {
		t.Fatal("read grant must not authorize AuthzWrite")
	}
	if cache.IsAuthorizedFor("AKID1", "my-bucket", AuthzDelete) {
		t.Fatal("read grant must not authorize AuthzDelete")
	}

	cache.GrantOperation("AKID2", "my-bucket", AuthzWrite)
	if !cache.IsAuthorizedFor("AKID2", "my-bucket", AuthzWrite) {
		t.Fatal("GrantOperation(AuthzWrite) should authorize AuthzWrite")
	}
	if cache.IsAuthorized("AKID2", "my-bucket") || cache.IsAuthorizedFor("AKID2", "my-bucket", AuthzDelete) {
		t.Fatal("write grant must not authorize AuthzRead or AuthzDelete")
	}
	if cache.IsAuthorizedFor("AKID2", "other-bucket", AuthzWrite) {
		t.Fatal("write grant must remain bucket-scoped")
	}

	cache.GrantOperation("AKID3", "my-bucket", AuthzDelete)
	if !cache.IsAuthorizedFor("AKID3", "my-bucket", AuthzDelete) {
		t.Fatal("GrantOperation(AuthzDelete) should authorize AuthzDelete")
	}
	if cache.IsAuthorized("AKID3", "my-bucket") || cache.IsAuthorizedFor("AKID3", "my-bucket", AuthzWrite) {
		t.Fatal("delete grant must not authorize AuthzRead or AuthzWrite")
	}

	// Unknown operations fail closed.
	unknown := AuthzOperation(99)
	if unknown.String() != "unknown" {
		t.Fatalf("unknown.String() = %q, want unknown", unknown.String())
	}
	cache.GrantOperation("AKID4", "my-bucket", unknown)
	if cache.IsAuthorizedFor("AKID4", "my-bucket", unknown) {
		t.Fatal("unknown operation must not be authorized")
	}
}

func TestAuthzCache_RevokeClearsAllOperations(t *testing.T) {
	cache := NewAuthzCache(10 * time.Minute)

	cache.GrantOperation("AKID1", "bucket-a", AuthzRead)
	cache.GrantOperation("AKID1", "bucket-a", AuthzWrite)
	cache.GrantOperation("AKID1", "bucket-a", AuthzDelete)
	cache.GrantOperation("AKID1", "bucket-b", AuthzWrite)
	cache.GrantOperation("AKID2", "bucket-a", AuthzWrite)

	cache.Revoke("AKID1", "bucket-a")

	for _, op := range []AuthzOperation{AuthzRead, AuthzWrite, AuthzDelete} {
		if cache.IsAuthorizedFor("AKID1", "bucket-a", op) {
			t.Fatalf("Revoke did not clear %s grant for AKID1/bucket-a", op)
		}
	}
	if !cache.IsAuthorizedFor("AKID1", "bucket-b", AuthzWrite) {
		t.Fatal("Revoke affected another bucket")
	}
	if !cache.IsAuthorizedFor("AKID2", "bucket-a", AuthzWrite) {
		t.Fatal("Revoke affected another access key")
	}
}

func TestAuthzCache_IndependentOperationExpiry(t *testing.T) {
	const ttl = 300 * time.Millisecond
	cache := NewAuthzCache(ttl)

	cache.GrantOperation("AKID1", "my-bucket", AuthzRead)
	time.Sleep(ttl / 2)
	cache.GrantOperation("AKID1", "my-bucket", AuthzWrite)

	// Wait for AuthzRead to expire on its own TTL; AuthzWrite was granted half a
	// TTL later and must still be live when AuthzRead expires.
	deadline := time.After(ttl + 200*time.Millisecond)
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for cache.IsAuthorizedFor("AKID1", "my-bucket", AuthzRead) {
		select {
		case <-deadline:
			t.Fatal("AuthzWrite grant unexpectedly extended AuthzRead TTL")
		case <-ticker.C:
		}
	}

	if !cache.IsAuthorizedFor("AKID1", "my-bucket", AuthzWrite) {
		t.Fatal("AuthzWrite grant expired prematurely")
	}
}

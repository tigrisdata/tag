package handlers

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cacheclient "github.com/tigrisdata/ocache/client"
	"github.com/tigrisdata/tag/auth"
	"github.com/tigrisdata/tag/cache"
	"github.com/tigrisdata/tag/config"
	"github.com/tigrisdata/tag/proxy"
)

func waitBucketMetaCached(t *testing.T, c *cache.Cache, bucket, key string) {
	t.Helper()
	deadline := time.After(3 * time.Second)
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		if meta, found, err := c.GetMeta(context.Background(), bucket, key); err == nil && found && meta != nil && meta.IsPublicRead() {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for cached public-read meta %s/%s", bucket, key)
		case <-ticker.C:
		}
	}
}

func signLocalAuthRequest(t *testing.T, req *http.Request, accessKey, secretKey, region string, now time.Time) []byte {
	t.Helper()
	amzDate := now.UTC().Format("20060102T150405Z")
	dateStamp := now.UTC().Format("20060102")
	payloadHash := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)

	canonicalHeaders := fmt.Sprintf("host:%s\nx-amz-content-sha256:%s\nx-amz-date:%s\n", req.Host, payloadHash, amzDate)
	signedHeaders := "host;x-amz-content-sha256;x-amz-date"
	canonicalRequest := strings.Join([]string{
		req.Method,
		req.URL.Path,
		req.URL.RawQuery,
		canonicalHeaders,
		signedHeaders,
		payloadHash,
	}, "\n")
	crHash := sha256.Sum256([]byte(canonicalRequest))
	scope := fmt.Sprintf("%s/%s/s3/aws4_request", dateStamp, region)
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		scope,
		hex.EncodeToString(crHash[:]),
	}, "\n")

	hmacSHA256 := func(key, data []byte) []byte {
		mac := hmac.New(sha256.New, key)
		mac.Write(data)
		return mac.Sum(nil)
	}
	kDate := hmacSHA256([]byte("AWS4"+secretKey), []byte(dateStamp))
	kRegion := hmacSHA256(kDate, []byte(region))
	kService := hmacSHA256(kRegion, []byte("s3"))
	kSigning := hmacSHA256(kService, []byte("aws4_request"))
	sig := hex.EncodeToString(hmacSHA256(kSigning, []byte(stringToSign)))

	req.Header.Set("Authorization", fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		accessKey, scope, signedHeaders, sig,
	))
	return kSigning
}

func newBucketRevocationServer(t *testing.T, upstreamURL string, mem cacheclient.CacheClient, withLocalAuth bool, configure func(*config.Config)) (*Server, *cache.Cache, *auth.DerivedKeyStore, *auth.AuthzCache) {
	t.Helper()
	cfg := config.NewDefault()
	cfg.Upstream.Endpoint = upstreamURL
	if configure != nil {
		configure(cfg)
	}
	cacheStore := cache.NewCacheWithClient(mem, &cfg.Cache)

	var (
		localAuth   *proxy.LocalAuthConfig
		derivedKeys *auth.DerivedKeyStore
		authzCache  *auth.AuthzCache
	)
	if withLocalAuth {
		derivedKeys = auth.NewDerivedKeyStore(auth.DefaultDerivedKeyTTL)
		authzCache = auth.NewAuthzCache(auth.DefaultAuthzCacheTTL)
		unwrapper, err := auth.NewKeyUnwrapper("proxy-sk")
		if err != nil {
			t.Fatalf("NewKeyUnwrapper() error = %v", err)
		}
		localAuth = &proxy.LocalAuthConfig{
			DerivedKeyStore: derivedKeys,
			Validator:       auth.NewRequestValidator(derivedKeys),
			KeyUnwrapper:    unwrapper,
			AuthzCache:      authzCache,
		}
	}

	forwarder := proxy.NewForwarder(
		nil,
		cfg.Upstream.Endpoint,
		cfg.Upstream.Region,
		cfg.Upstream.MaxIdleConnsPerHost,
		auth.NewProxySigner("proxy-ak", "proxy-sk"),
		localAuth,
	)
	svc := proxy.NewService(forwarder, cacheStore, cfg)
	t.Cleanup(svc.Stop)
	srv := NewServer(svc, "127.0.0.1", 0, false, cfg.Server.MaxInflightRequests)
	return srv, cacheStore, derivedKeys, authzCache
}

func TestBucketAccessRevocationBlocksAnonymousCacheHits(t *testing.T) {
	const (
		revokedBucket = "policy-revocation-bucket"
		otherBucket   = "other-public-bucket"
		clientAK      = "client-ak"
		clientSK      = "client-sk"
	)

	routes := []struct {
		name         string
		method       string
		path         string
		aclHeader    string
		body         string
		expectStatus int
	}{
		{name: "delete_policy", method: http.MethodDelete, path: "/" + revokedBucket + "?policy", expectStatus: http.StatusNoContent},
		{name: "delete_policy_trailing_slash", method: http.MethodDelete, path: "/" + revokedBucket + "/?policy", expectStatus: http.StatusNoContent},
		{name: "put_policy", method: http.MethodPut, path: "/" + revokedBucket + "?policy", body: `{"Version":"2012-10-17","Statement":[]}`, expectStatus: http.StatusOK},
		{name: "put_policy_trailing_slash", method: http.MethodPut, path: "/" + revokedBucket + "/?policy", body: `{"Version":"2012-10-17","Statement":[]}`, expectStatus: http.StatusOK},
		{name: "put_acl", method: http.MethodPut, path: "/" + revokedBucket + "?acl", aclHeader: "private", expectStatus: http.StatusOK},
		{name: "put_acl_trailing_slash", method: http.MethodPut, path: "/" + revokedBucket + "/?acl", aclHeader: "private", expectStatus: http.StatusOK},
		{name: "put_public_access_block", method: http.MethodPut, path: "/" + revokedBucket + "?publicAccessBlock", body: `<PublicAccessBlockConfiguration/>`, expectStatus: http.StatusOK},
		{name: "delete_public_access_block", method: http.MethodDelete, path: "/" + revokedBucket + "?publicAccessBlock", expectStatus: http.StatusNoContent},
		{name: "put_ownership_controls", method: http.MethodPut, path: "/" + revokedBucket + "?ownershipControls", body: `<OwnershipControls/>`, expectStatus: http.StatusOK},
		{name: "delete_bucket", method: http.MethodDelete, path: "/" + revokedBucket, expectStatus: http.StatusNoContent},
		{name: "delete_bucket_trailing_slash", method: http.MethodDelete, path: "/" + revokedBucket + "/", expectStatus: http.StatusNoContent},
	}

	for _, withLocalAuth := range []bool{true, false} {
		modeName := "local_auth"
		if !withLocalAuth {
			modeName = "legacy_no_local_auth"
		}
		for _, tc := range routes {
			t.Run(modeName+"/"+tc.name, func(t *testing.T) {
				objects := map[string]map[string]string{
					revokedBucket: {
						"reports/q4.txt": "confidential-q4-revenue",
						"notes.txt":      "confidential-internal-notes",
					},
					otherBucket: {
						"public.txt": "still-public-content",
					},
				}

				var revokedPublic atomic.Bool
				revokedPublic.Store(true)
				var authUpstreamReads atomic.Int64

				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					bucket, key := proxy.ParseBucketKey(r)
					if bucket == revokedBucket && key == "" && (r.Method == http.MethodPut || r.Method == http.MethodDelete) {
						revokedPublic.Store(false)
						w.WriteHeader(tc.expectStatus)
						return
					}
					if r.Method == http.MethodGet || r.Method == http.MethodHead {
						if r.Header.Get("Authorization") != "" {
							authUpstreamReads.Add(1)
						}
						if bucket == revokedBucket && !revokedPublic.Load() && r.Header.Get("Authorization") == "" {
							w.WriteHeader(http.StatusForbidden)
							if r.Method == http.MethodGet {
								_, _ = io.WriteString(w, `<Error><Code>AccessDenied</Code></Error>`)
							}
							return
						}
						body, ok := objects[bucket][key]
						if !ok {
							w.WriteHeader(http.StatusNotFound)
							return
						}
						// Omit X-Amz-Acl: public access is inherited from bucket policy/ACL.
						w.Header().Set("Content-Type", "text/plain")
						w.Header().Set("ETag", `"etag-`+key+`"`)
						w.Header().Set("Content-Length", strconv.Itoa(len(body)))
						w.WriteHeader(http.StatusOK)
						if r.Method == http.MethodGet {
							_, _ = io.WriteString(w, body)
						}
						return
					}
					w.WriteHeader(http.StatusNotFound)
				}))
				defer upstream.Close()

				srv, cacheStore, derivedKeys, authzCache := newBucketRevocationServer(
					t, upstream.URL, cacheclient.NewMemoryCache(), withLocalAuth, nil,
				)
				router := srv.Router()

				// 1. Warm cached objects via anonymous GETs in both buckets.
				for bucket, bucketObjs := range objects {
					for key, wantBody := range bucketObjs {
						rec := httptest.NewRecorder()
						router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil))
						if rec.Code != http.StatusOK || rec.Body.String() != wantBody {
							t.Fatalf("warm GET /%s/%s = (status=%d body=%q)", bucket, key, rec.Code, rec.Body.String())
						}
						waitBucketMetaCached(t, cacheStore, bucket, key)

						recHit := httptest.NewRecorder()
						router.ServeHTTP(recHit, httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil))
						if recHit.Code != http.StatusOK || recHit.Header().Get("X-Cache") != "HIT" {
							t.Fatalf("pre-revocation GET /%s/%s = (status=%d X-Cache=%q), want (200, HIT)",
								bucket, key, recHit.Code, recHit.Header().Get("X-Cache"))
						}
					}
				}

				// 2. Revoke bucket public access through TAG.
				var bodyReader io.Reader
				if tc.body != "" {
					bodyReader = strings.NewReader(tc.body)
				}
				revokeReq := httptest.NewRequest(tc.method, tc.path, bodyReader)
				revokeReq.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=owner-ak/20260101/auto/s3/aws4_request, SignedHeaders=host, Signature=deadbeef")
				if tc.aclHeader != "" {
					revokeReq.Header.Set("X-Amz-Acl", tc.aclHeader)
				}
				revokeRec := httptest.NewRecorder()
				router.ServeHTTP(revokeRec, revokeReq)
				if revokeRec.Code != tc.expectStatus {
					t.Fatalf("revocation %s %s status = %d, want %d", tc.method, tc.path, revokeRec.Code, tc.expectStatus)
				}

				// 3. Every post-revocation anonymous GET, HEAD, and Range GET on the
				// revoked bucket must return 403 Forbidden and never leak cached bytes.
				for key, secretBody := range objects[revokedBucket] {
					for _, method := range []string{http.MethodGet, http.MethodHead} {
						rec := httptest.NewRecorder()
						router.ServeHTTP(rec, httptest.NewRequest(method, "/"+revokedBucket+"/"+key, nil))
						if rec.Code != http.StatusForbidden {
							t.Errorf("post-revocation anonymous %s /%s/%s = (status=%d X-Cache=%q body=%q), want 403",
								method, revokedBucket, key, rec.Code, rec.Header().Get("X-Cache"), rec.Body.String())
						}
						if method == http.MethodGet && bytes.Contains(rec.Body.Bytes(), []byte(secretBody)) {
							t.Errorf("post-revocation anonymous GET /%s/%s leaked body", revokedBucket, key)
						}
					}
					rangeReq := httptest.NewRequest(http.MethodGet, "/"+revokedBucket+"/"+key, nil)
					rangeReq.Header.Set("Range", "bytes=0-4")
					rangeRec := httptest.NewRecorder()
					router.ServeHTTP(rangeRec, rangeReq)
					if rangeRec.Code != http.StatusForbidden {
						t.Errorf("post-revocation anonymous Range GET /%s/%s = (status=%d X-Cache=%q), want 403",
							revokedBucket, key, rangeRec.Code, rangeRec.Header().Get("X-Cache"))
					}
				}

				// 4. Unrelated public bucket stays warm and anonymously readable.
				otherRec := httptest.NewRecorder()
				router.ServeHTTP(otherRec, httptest.NewRequest(http.MethodGet, "/"+otherBucket+"/public.txt", nil))
				if otherRec.Code != http.StatusOK || otherRec.Header().Get("X-Cache") != "HIT" {
					t.Errorf("unrelated bucket GET = (status=%d X-Cache=%q), want (200, HIT)",
						otherRec.Code, otherRec.Header().Get("X-Cache"))
				}

				// 5. Authenticated caller with local auth still gets cache HITs on the
				// revoked bucket without contacting upstream.
				if withLocalAuth {
					now := time.Now().UTC()
					authzCache.Grant(clientAK, revokedBucket)
					for _, method := range []string{http.MethodGet, http.MethodHead} {
						authReq := httptest.NewRequest(method, "http://example.com/"+revokedBucket+"/notes.txt", nil)
						kSigning := signLocalAuthRequest(t, authReq, clientAK, clientSK, "auto", now)
						derivedKeys.Store(clientAK, now.Format("20060102"), "auto", kSigning)
						authRec := httptest.NewRecorder()
						router.ServeHTTP(authRec, authReq)
						if authRec.Code != http.StatusOK || authRec.Header().Get("X-Cache") != "HIT" {
							t.Errorf("authenticated %s after bucket revocation = (status=%d X-Cache=%q), want (200, HIT)",
								method, authRec.Code, authRec.Header().Get("X-Cache"))
						}
					}
					if authUpstreamReads.Load() != 0 {
						t.Errorf("authenticated cached reads contacted upstream %d times, want 0", authUpstreamReads.Load())
					}
				}
			})
		}
	}
}

func TestBucketAccessMutation_Non2xxAndReadOnlyRequestsDoNotRevoke(t *testing.T) {
	const (
		bucket = "protected-public-bucket"
		key    = "asset.txt"
		body   = "public-asset-bytes"
	)

	var upstreamObjectHits atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, k := proxy.ParseBucketKey(r)
		if k == "" {
			// Reject all bucket access mutations; allow reads and non-access mutations.
			if (r.URL.Query().Has("policy") || r.URL.Query().Has("acl") || r.URL.Query().Has("publicAccessBlock")) &&
				(r.Method == http.MethodPut || r.Method == http.MethodDelete) {
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, `<Error><Code>AccessDenied</Code></Error>`)
				return
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		upstreamObjectHits.Add(1)
		w.Header().Set("ETag", `"etag-asset"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, body)
		}
	}))
	defer upstream.Close()

	srv, cacheStore, _, _ := newBucketRevocationServer(t, upstream.URL, cacheclient.NewMemoryCache(), true, nil)
	router := srv.Router()

	// Warm the object.
	warmRec := httptest.NewRecorder()
	router.ServeHTTP(warmRec, httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil))
	if warmRec.Code != http.StatusOK {
		t.Fatalf("warm GET status = %d, want 200", warmRec.Code)
	}
	waitBucketMetaCached(t, cacheStore, bucket, key)
	if upstreamObjectHits.Load() != 1 {
		t.Fatalf("upstream object hits after warm = %d, want 1", upstreamObjectHits.Load())
	}

	// Rejected bucket mutations + read-only/non-access bucket operations must NOT revoke cache.
	nonRevokingRequests := []struct {
		method     string
		path       string
		wantStatus int
	}{
		{http.MethodDelete, "/" + bucket + "?policy", http.StatusForbidden},
		{http.MethodPut, "/" + bucket + "?policy", http.StatusForbidden},
		{http.MethodPut, "/" + bucket + "?acl", http.StatusForbidden},
		{http.MethodPut, "/" + bucket + "?publicAccessBlock", http.StatusForbidden},
		{http.MethodGet, "/" + bucket + "?policy", http.StatusOK},
		{http.MethodGet, "/" + bucket + "?acl", http.StatusOK},
		{http.MethodPut, "/" + bucket + "?cors", http.StatusOK},
		{http.MethodDelete, "/" + bucket + "?cors", http.StatusOK},
		{http.MethodPut, "/" + bucket + "?versioning", http.StatusOK},
		{http.MethodPut, "/" + bucket + "?lifecycle", http.StatusOK},
		{http.MethodDelete, "/" + bucket + "?tagging", http.StatusOK},
	}

	for _, tc := range nonRevokingRequests {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
		if rec.Code != tc.wantStatus {
			t.Fatalf("%s %s status = %d, want %d", tc.method, tc.path, rec.Code, tc.wantStatus)
		}

		// Cached anonymous GET and HEAD must remain HITs without contacting upstream.
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			hitRec := httptest.NewRecorder()
			router.ServeHTTP(hitRec, httptest.NewRequest(method, "/"+bucket+"/"+key, nil))
			if hitRec.Code != http.StatusOK || hitRec.Header().Get("X-Cache") != "HIT" {
				t.Errorf("after %s %s: anonymous %s = (status=%d X-Cache=%q), want (200, HIT)",
					tc.method, tc.path, method, hitRec.Code, hitRec.Header().Get("X-Cache"))
			}
		}
	}

	if got := upstreamObjectHits.Load(); got != 1 {
		t.Errorf("upstream object hits = %d, want 1 (non-revoking requests should not evict cache)", got)
	}
}

func TestBucketAccessRevocation_ReEnablePublicAndReRevoke(t *testing.T) {
	const (
		bucket = "lifecycle-bucket"
		key    = "data.txt"
		body   = "lifecycle-payload"
	)

	var bucketPublic atomic.Bool
	bucketPublic.Store(true)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, k := proxy.ParseBucketKey(r)
		if k == "" && r.URL.Query().Has("policy") {
			if r.Method == http.MethodDelete {
				bucketPublic.Store(false)
				w.WriteHeader(http.StatusNoContent)
				return
			}
			if r.Method == http.MethodPut {
				b, _ := io.ReadAll(r.Body)
				bucketPublic.Store(strings.Contains(string(b), "Allow"))
				w.WriteHeader(http.StatusOK)
				return
			}
		}
		if k == "" && r.URL.Query().Has("acl") && r.Method == http.MethodPut {
			bucketPublic.Store(r.Header.Get("X-Amz-Acl") == "public-read")
			w.WriteHeader(http.StatusOK)
			return
		}
		if !bucketPublic.Load() && r.Header.Get("Authorization") == "" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.Header().Set("ETag", `"etag-data"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, body)
		}
	}))
	defer upstream.Close()

	srv, cacheStore, _, _ := newBucketRevocationServer(t, upstream.URL, cacheclient.NewMemoryCache(), true, nil)
	router := srv.Router()

	// Warm -> HIT -> Revoke -> 403.
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("warm GET status = %d", rec.Code)
	}
	waitBucketMetaCached(t, cacheStore, bucket, key)

	revRec := httptest.NewRecorder()
	router.ServeHTTP(revRec, httptest.NewRequest(http.MethodDelete, "/"+bucket+"?policy", nil))
	if revRec.Code != http.StatusNoContent {
		t.Fatalf("DELETE ?policy status = %d", revRec.Code)
	}

	deniedRec := httptest.NewRecorder()
	router.ServeHTTP(deniedRec, httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil))
	if deniedRec.Code != http.StatusForbidden {
		t.Fatalf("post-revoke GET status = %d, want 403", deniedRec.Code)
	}

	// Re-enable public access via PUT ?policy -> miss refreshes epoch -> subsequent GET/HEAD hit.
	pubRec := httptest.NewRecorder()
	router.ServeHTTP(pubRec, httptest.NewRequest(http.MethodPut, "/"+bucket+"?policy", strings.NewReader(`{"Effect":"Allow"}`)))
	if pubRec.Code != http.StatusOK {
		t.Fatalf("PUT ?policy (allow) status = %d", pubRec.Code)
	}

	epochAfterAllow, err := cacheStore.GetBucketPublicReadEpoch(context.Background(), bucket)
	if err != nil || epochAfterAllow == 0 {
		t.Fatalf("epoch after re-allow = (%d, %v), want non-zero", epochAfterAllow, err)
	}

	refreshRec := httptest.NewRecorder()
	router.ServeHTTP(refreshRec, httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil))
	if refreshRec.Code != http.StatusOK || refreshRec.Header().Get("X-Cache") != "MISS" {
		t.Fatalf("first GET after re-enable = (status=%d X-Cache=%q), want (200, MISS)",
			refreshRec.Code, refreshRec.Header().Get("X-Cache"))
	}

	// Wait for the refreshed meta carrying epochAfterAllow.
	deadline := time.After(3 * time.Second)
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		if meta, found, err := cacheStore.GetMeta(context.Background(), bucket, key); err == nil && found && meta.PublicReadEpoch == epochAfterAllow {
			break
		}
		select {
		case <-deadline:
			t.Fatal("timed out waiting for refreshed PublicReadEpoch")
		case <-ticker.C:
		}
	}

	hitRec := httptest.NewRecorder()
	router.ServeHTTP(hitRec, httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil))
	if hitRec.Code != http.StatusOK || hitRec.Header().Get("X-Cache") != "HIT" {
		t.Fatalf("second GET after re-enable = (status=%d X-Cache=%q), want (200, HIT)",
			hitRec.Code, hitRec.Header().Get("X-Cache"))
	}

	// Revoke a second time via PUT ?acl -> must return 403 again.
	aclReq := httptest.NewRequest(http.MethodPut, "/"+bucket+"?acl", nil)
	aclReq.Header.Set("X-Amz-Acl", "private")
	aclRec := httptest.NewRecorder()
	router.ServeHTTP(aclRec, aclReq)
	if aclRec.Code != http.StatusOK {
		t.Fatalf("PUT ?acl (private) status = %d", aclRec.Code)
	}

	deniedAgain := httptest.NewRecorder()
	router.ServeHTTP(deniedAgain, httptest.NewRequest(http.MethodHead, "/"+bucket+"/"+key, nil))
	if deniedAgain.Code != http.StatusForbidden {
		t.Fatalf("HEAD after second revocation status = %d, want 403", deniedAgain.Code)
	}
}

func TestBucketAccessRevocation_MultiNodeSharedCache(t *testing.T) {
	const (
		bucket = "cluster-policy-bucket"
		key    = "shared.txt"
		body   = "cluster-secret"
	)

	var bucketPublic atomic.Bool
	bucketPublic.Store(true)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, k := proxy.ParseBucketKey(r)
		if k == "" && r.Method == http.MethodDelete && r.URL.Query().Has("policy") {
			bucketPublic.Store(false)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if !bucketPublic.Load() && r.Header.Get("Authorization") == "" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.Header().Set("ETag", `"etag-shared"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, body)
		}
	}))
	defer upstream.Close()

	sharedMem := cacheclient.NewMemoryCache()
	nodeA, cacheA, _, _ := newBucketRevocationServer(t, upstream.URL, sharedMem, true, nil)
	nodeB, _, _, _ := newBucketRevocationServer(t, upstream.URL, sharedMem, true, nil)

	// Warm on Node A.
	rec := httptest.NewRecorder()
	nodeA.Router().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("Node A warm GET status = %d", rec.Code)
	}
	waitBucketMetaCached(t, cacheA, bucket, key)

	// Revoke via Node B.
	revRec := httptest.NewRecorder()
	nodeB.Router().ServeHTTP(revRec, httptest.NewRequest(http.MethodDelete, "/"+bucket+"?policy", nil))
	if revRec.Code != http.StatusNoContent {
		t.Fatalf("Node B revocation status = %d", revRec.Code)
	}

	// Node A must immediately reject anonymous GET and HEAD from the shared cache.
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		checkRec := httptest.NewRecorder()
		nodeA.Router().ServeHTTP(checkRec, httptest.NewRequest(method, "/"+bucket+"/"+key, nil))
		if checkRec.Code != http.StatusForbidden {
			t.Errorf("Node A post-revocation %s status = %d (X-Cache=%q), want 403",
				method, checkRec.Code, checkRec.Header().Get("X-Cache"))
		}
	}
}

func TestBucketAccessRevocation_BlockModeRangeEntry(t *testing.T) {
	const (
		bucket    = "block-policy-bucket"
		key       = "large.bin"
		blockSize = 4096
	)
	payload := bytes.Repeat([]byte("S"), blockSize*2)

	var (
		mu           sync.RWMutex
		bucketPublic = true
	)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, k := proxy.ParseBucketKey(r)
		if k == "" && r.Method == http.MethodDelete && r.URL.Query().Has("policy") {
			mu.Lock()
			bucketPublic = false
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
			return
		}
		mu.RLock()
		isPub := bucketPublic
		mu.RUnlock()
		if !isPub && r.Header.Get("Authorization") == "" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.Header().Set("ETag", `"etag-large"`)
		w.Header().Set("Content-Type", "application/octet-stream")
		if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
			parts := strings.Split(strings.TrimPrefix(rng, "bytes="), "-")
			start, _ := strconv.Atoi(parts[0])
			end, _ := strconv.Atoi(parts[1])
			if end >= len(payload) {
				end = len(payload) - 1
			}
			slice := payload[start : end+1]
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
			w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(slice)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = w.Write(payload)
		}
	}))
	defer upstream.Close()

	srv, cacheStore, _, _ := newBucketRevocationServer(t, upstream.URL, cacheclient.NewMemoryCache(), true, func(cfg *config.Config) {
		cfg.Cache.SetBlockCachingEnabled(true)
		cfg.Cache.BlockSize = blockSize
		cfg.Cache.SizeThreshold = 1 << 20
	})
	router := srv.Router()

	// Warm block-mode entry via anonymous Range GET.
	rangeReq := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
	rangeReq.Header.Set("Range", "bytes=0-1023")
	rangeRec := httptest.NewRecorder()
	router.ServeHTTP(rangeRec, rangeReq)
	if rangeRec.Code != http.StatusPartialContent {
		t.Fatalf("warm anonymous range GET status = %d, want 206", rangeRec.Code)
	}
	waitBucketMetaCached(t, cacheStore, bucket, key)

	// Confirm block-mode anonymous cache hit before revocation.
	hitReq := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
	hitReq.Header.Set("Range", "bytes=0-1023")
	hitRec := httptest.NewRecorder()
	router.ServeHTTP(hitRec, hitReq)
	if hitRec.Code != http.StatusPartialContent || hitRec.Header().Get("X-Cache") != "HIT" {
		t.Fatalf("pre-revocation block-mode range GET = (status=%d X-Cache=%q), want (206, HIT)",
			hitRec.Code, hitRec.Header().Get("X-Cache"))
	}

	// Revoke bucket policy.
	revRec := httptest.NewRecorder()
	router.ServeHTTP(revRec, httptest.NewRequest(http.MethodDelete, "/"+bucket+"?policy", nil))
	if revRec.Code != http.StatusNoContent {
		t.Fatalf("DELETE ?policy status = %d, want 204", revRec.Code)
	}

	// Post-revocation anonymous Range GET, full GET, and HEAD must all get 403.
	afterRange := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
	afterRange.Header.Set("Range", "bytes=0-1023")
	afterRangeRec := httptest.NewRecorder()
	router.ServeHTTP(afterRangeRec, afterRange)
	if afterRangeRec.Code != http.StatusForbidden {
		t.Errorf("post-revocation block-mode Range GET status = %d (X-Cache=%q), want 403",
			afterRangeRec.Code, afterRangeRec.Header().Get("X-Cache"))
	}

	for _, method := range []string{http.MethodGet, http.MethodHead} {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(method, "/"+bucket+"/"+key, nil))
		if rec.Code != http.StatusForbidden {
			t.Errorf("post-revocation block-mode %s status = %d (X-Cache=%q), want 403",
				method, rec.Code, rec.Header().Get("X-Cache"))
		}
	}
}

package handlers

import (
	"context"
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

func waitForCachedMeta(t *testing.T, c *cache.Cache, bucket, key string) *cache.CachedObjectMeta {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		meta, found, err := c.GetMeta(context.Background(), bucket, key)
		if err == nil && found && meta != nil {
			return meta
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for %s/%s to populate cache", bucket, key)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func newTransparentACLTestServer(t *testing.T, upstreamURL string, cfg *config.Config) (http.Handler, *cache.Cache) {
	t.Helper()
	if cfg == nil {
		cfg = config.NewDefault()
	}
	derivedKeys := auth.NewDerivedKeyStore(48 * time.Hour)
	authzCache := auth.NewAuthzCache(10 * time.Minute)
	proxySigner := auth.NewProxySigner("tid_proxy_key", "tsec_proxy_secret")
	keyUnwrapper, err := auth.NewKeyUnwrapper("tsec_proxy_secret")
	if err != nil {
		t.Fatalf("NewKeyUnwrapper: %v", err)
	}
	fwd := proxy.NewForwarder(nil, upstreamURL, "auto", 10, proxySigner, &proxy.LocalAuthConfig{
		DerivedKeyStore: derivedKeys,
		Validator:       auth.NewRequestValidator(derivedKeys),
		KeyUnwrapper:    keyUnwrapper,
		AuthzCache:      authzCache,
	})
	c := cache.NewCacheWithClient(cacheclient.NewMemoryCache(), &cfg.Cache)
	svc := proxy.NewService(fwd, c, cfg)
	t.Cleanup(func() { svc.Stop() })

	srv := NewServer(svc, "127.0.0.1", 0, false, 0)
	return srv.Router(), c
}

func TestObjectACLRevocationInvalidatesPublicReadCache(t *testing.T) {
	const (
		bucket          = "acl-revocation-bucket"
		siblingKey      = "still-public.txt"
		secretBody      = "top-secret-after-revocation"
		siblingBody     = "sibling-public-content"
		etag            = `"acl-revocation-v1"`
		siblingETag     = `"sibling-v1"`
		ownerAuthHeader = "AWS4-HMAC-SHA256 Credential=owner/20260101/auto/s3/aws4_request, SignedHeaders=host, Signature=deadbeef"
		privateACLXML   = `<AccessControlPolicy xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Owner><ID>owner</ID></Owner><AccessControlList><Grant><Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="CanonicalUser"><ID>owner</ID></Grantee><Permission>FULL_CONTROL</Permission></Grant></AccessControlList></AccessControlPolicy>`
	)

	tests := []struct {
		name           string
		key            string
		requestPath    string
		putQuery       string
		explicitACL    string
		cannedACL      string
		putBody        string
		blockSize      int64
		wantPutQueries map[string]string
	}{
		{
			name:        "canned_private_header",
			key:         "confidential.txt",
			requestPath: "/" + bucket + "/confidential.txt",
			putQuery:    "acl",
			explicitACL: "public-read",
			cannedACL:   "private",
		},
		{
			name:        "private_xml_policy_inherited_public",
			key:         "confidential.txt",
			requestPath: "/" + bucket + "/confidential.txt",
			putQuery:    "acl",
			explicitACL: "", // bucket-inherited public-read inferred on anonymous GET
			putBody:     privateACLXML,
		},
		{
			name:        "sdk_query_params_and_version_id",
			key:         "dir/sub/my file.txt",
			requestPath: "/" + bucket + "/dir/sub/my%20file.txt",
			putQuery:    "acl=&x-id=PutObjectAcl&versionId=v1",
			explicitACL: "public-read",
			cannedACL:   "private",
			wantPutQueries: map[string]string{
				"x-id":      "PutObjectAcl",
				"versionId": "v1",
			},
		},
		{
			name:        "block_mode_cached_public_object",
			key:         "large-public.bin",
			requestPath: "/" + bucket + "/large-public.bin",
			putQuery:    "acl",
			explicitACL: "public-read",
			cannedACL:   "private",
			blockSize:   8,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var (
				mu             sync.Mutex
				publicRead     = true
				putACLRequests atomic.Int32
			)

			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				reqBucket, reqKey := proxy.ParseBucketKey(r)
				if reqBucket != bucket {
					w.WriteHeader(http.StatusNotFound)
					return
				}

				if r.Method == http.MethodPut && r.URL.Query().Has("acl") {
					if r.Header.Get("Authorization") == "" {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					if reqKey != tc.key {
						t.Errorf("upstream PUT ?acl key = %q, want %q", reqKey, tc.key)
					}
					for qk, qv := range tc.wantPutQueries {
						if got := r.URL.Query().Get(qk); got != qv {
							t.Errorf("upstream PUT ?acl query %s = %q, want %q", qk, got, qv)
						}
					}
					bodyBytes, _ := io.ReadAll(r.Body)
					if tc.cannedACL != "" && r.Header.Get("X-Amz-Acl") != tc.cannedACL {
						t.Errorf("upstream PUT ?acl X-Amz-Acl = %q, want %q", r.Header.Get("X-Amz-Acl"), tc.cannedACL)
					}
					if tc.putBody != "" && string(bodyBytes) != tc.putBody {
						t.Errorf("upstream PUT ?acl body = %q, want %q", string(bodyBytes), tc.putBody)
					}
					putACLRequests.Add(1)
					mu.Lock()
					publicRead = false
					mu.Unlock()
					w.WriteHeader(http.StatusOK)
					return
				}

				if reqKey == siblingKey {
					w.Header().Set("Content-Type", "text/plain")
					w.Header().Set("ETag", siblingETag)
					w.Header().Set("X-Amz-Acl", "public-read")
					w.Header().Set("Content-Length", strconv.Itoa(len(siblingBody)))
					w.WriteHeader(http.StatusOK)
					if r.Method != http.MethodHead {
						_, _ = w.Write([]byte(siblingBody))
					}
					return
				}

				if reqKey != tc.key {
					w.WriteHeader(http.StatusNotFound)
					return
				}

				mu.Lock()
				isPublic := publicRead
				mu.Unlock()

				if r.Header.Get("Authorization") == "" && !isPublic {
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusForbidden)
					if r.Method != http.MethodHead {
						_, _ = w.Write([]byte(`<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>`))
					}
					return
				}

				w.Header().Set("Content-Type", "text/plain")
				w.Header().Set("ETag", etag)
				if isPublic && tc.explicitACL != "" {
					w.Header().Set("X-Amz-Acl", tc.explicitACL)
				}
				if rng := r.Header.Get("Range"); rng != "" && r.Method == http.MethodGet {
					part := secretBody[:4]
					w.Header().Set("Content-Range", "bytes 0-3/"+strconv.Itoa(len(secretBody)))
					w.Header().Set("Content-Length", strconv.Itoa(len(part)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write([]byte(part))
					return
				}
				w.Header().Set("Content-Length", strconv.Itoa(len(secretBody)))
				w.WriteHeader(http.StatusOK)
				if r.Method != http.MethodHead {
					_, _ = w.Write([]byte(secretBody))
				}
			}))
			defer upstream.Close()

			cfg := config.NewDefault()
			if tc.blockSize > 0 {
				cfg.Cache.BlockSize = tc.blockSize
			}
			router, c := newTransparentACLTestServer(t, upstream.URL, cfg)

			// Seed sibling key so we can verify invalidation is scoped to the target key.
			sibW := httptest.NewRecorder()
			router.ServeHTTP(sibW, httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+siblingKey, nil))
			if sibW.Code != http.StatusOK {
				t.Fatalf("seed sibling GET status = %d, want 200", sibW.Code)
			}
			waitForCachedMeta(t, c, bucket, siblingKey)

			// 1. Populate cache with an anonymous GET while the object is public-read.
			coldW := httptest.NewRecorder()
			router.ServeHTTP(coldW, httptest.NewRequest(http.MethodGet, tc.requestPath, nil))
			if coldW.Code != http.StatusOK || coldW.Body.String() != secretBody {
				t.Fatalf("initial public GET = (%d, %q), want (200, %q)", coldW.Code, coldW.Body.String(), secretBody)
			}
			meta := waitForCachedMeta(t, c, bucket, tc.key)
			if !meta.IsPublicRead() {
				t.Fatalf("cached entry ACL = %q, want public-read", meta.ACL)
			}
			if tc.blockSize > 0 && meta.BlockSize != tc.blockSize {
				t.Fatalf("cached entry BlockSize = %d, want %d", meta.BlockSize, tc.blockSize)
			}

			// Confirm anonymous GET, Range GET, and HEAD all serve from cache before revocation.
			for _, pre := range []struct {
				method      string
				rangeHeader string
				wantCode    int
			}{
				{http.MethodGet, "", http.StatusOK},
				{http.MethodGet, "bytes=0-3", http.StatusPartialContent},
				{http.MethodHead, "", http.StatusOK},
			} {
				req := httptest.NewRequest(pre.method, tc.requestPath, nil)
				if pre.rangeHeader != "" {
					req.Header.Set("Range", pre.rangeHeader)
				}
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, req)
				if rec.Code != pre.wantCode || rec.Header().Get(proxy.XCacheHeader) != proxy.XCacheHit {
					t.Fatalf("pre-revocation %s (Range=%q) = (%d, X-Cache=%q), want (%d, HIT)",
						pre.method, pre.rangeHeader, rec.Code, rec.Header().Get(proxy.XCacheHeader), pre.wantCode)
				}
			}

			// 2. Revoke public access through TAG via PUT /{bucket}/{key}?acl.
			putReq := httptest.NewRequest(http.MethodPut, tc.requestPath+"?"+tc.putQuery, strings.NewReader(tc.putBody))
			putReq.Header.Set("Authorization", ownerAuthHeader)
			if tc.cannedACL != "" {
				putReq.Header.Set("X-Amz-Acl", tc.cannedACL)
			}
			putW := httptest.NewRecorder()
			router.ServeHTTP(putW, putReq)
			if putW.Code != http.StatusOK {
				t.Fatalf("PUT ?acl status = %d, want 200 (body=%q)", putW.Code, putW.Body.String())
			}
			if got := putACLRequests.Load(); got != 1 {
				t.Fatalf("upstream received %d PUT ?acl request(s), want 1", got)
			}

			// 3. Post-revocation anonymous GET, Range GET, and HEAD must all return 403 Forbidden.
			for _, post := range []struct {
				method      string
				rangeHeader string
			}{
				{http.MethodGet, ""},
				{http.MethodGet, "bytes=0-3"},
				{http.MethodHead, ""},
			} {
				req := httptest.NewRequest(post.method, tc.requestPath, nil)
				if post.rangeHeader != "" {
					req.Header.Set("Range", post.rangeHeader)
				}
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, req)
				if rec.Code != http.StatusForbidden {
					t.Errorf("post-revocation anonymous %s (Range=%q) returned status=%d (want 403), X-Cache=%q, body=%q",
						post.method, post.rangeHeader, rec.Code, rec.Header().Get(proxy.XCacheHeader), rec.Body.String())
				}
				if strings.Contains(rec.Body.String(), secretBody[:4]) {
					t.Errorf("post-revocation anonymous %s (Range=%q) leaked revoked object bytes: %q",
						post.method, post.rangeHeader, rec.Body.String())
				}
				if gotETag := rec.Header().Get("ETag"); gotETag == etag {
					t.Errorf("post-revocation anonymous %s leaked cached ETag %q", post.method, gotETag)
				}
			}

			// 4. Sibling key in the same bucket must remain cached.
			sibHitW := httptest.NewRecorder()
			router.ServeHTTP(sibHitW, httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+siblingKey, nil))
			if sibHitW.Code != http.StatusOK || sibHitW.Header().Get(proxy.XCacheHeader) != proxy.XCacheHit {
				t.Errorf("sibling key GET = (%d, X-Cache=%q), want (200, HIT)", sibHitW.Code, sibHitW.Header().Get(proxy.XCacheHeader))
			}

			// 5. Authenticated GET still succeeds and caches non-public metadata;
			// a follow-up anonymous GET must remain 403 Forbidden.
			authReq := httptest.NewRequest(http.MethodGet, tc.requestPath, nil)
			authReq.Header.Set("Authorization", ownerAuthHeader)
			authW := httptest.NewRecorder()
			router.ServeHTTP(authW, authReq)
			if authW.Code != http.StatusOK || authW.Body.String() != secretBody {
				t.Fatalf("authenticated GET after revocation = (%d, %q), want (200, %q)", authW.Code, authW.Body.String(), secretBody)
			}
			recached := waitForCachedMeta(t, c, bucket, tc.key)
			if recached.IsPublicRead() {
				t.Fatalf("authenticated GET after revocation cached ACL=%q (public-read)", recached.ACL)
			}

			followAnonW := httptest.NewRecorder()
			router.ServeHTTP(followAnonW, httptest.NewRequest(http.MethodGet, tc.requestPath, nil))
			if followAnonW.Code != http.StatusForbidden {
				t.Errorf("anonymous GET after authenticated recache = %d, want 403", followAnonW.Code)
			}
		})
	}
}

func TestObjectACLFailedOrReadOnlyRequestsPreserveCache(t *testing.T) {
	const (
		bucket = "acl-preserve-bucket"
		key    = "public.txt"
		body   = "cached-public-body"
		etag   = `"pub-v1"`
	)

	var (
		mu             sync.Mutex
		putACLStatus   = http.StatusForbidden
		upstreamReads  atomic.Int32
		getACLRequests atomic.Int32
	)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("acl") {
			if r.Method == http.MethodGet {
				getACLRequests.Add(1)
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`<AccessControlPolicy/>`))
				return
			}
			mu.Lock()
			status := putACLStatus
			mu.Unlock()
			w.WriteHeader(status)
			_, _ = w.Write([]byte(`<Error><Code>AccessDenied</Code></Error>`))
			return
		}
		upstreamReads.Add(1)
		w.Header().Set("Content-Type", "text/plain")
		w.Header().Set("ETag", etag)
		w.Header().Set("X-Amz-Acl", "public-read")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write([]byte(body))
		}
	}))
	defer upstream.Close()

	router, c := newTransparentACLTestServer(t, upstream.URL, nil)

	// Populate cache.
	coldW := httptest.NewRecorder()
	router.ServeHTTP(coldW, httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil))
	if coldW.Code != http.StatusOK {
		t.Fatalf("seed GET status = %d, want 200", coldW.Code)
	}
	waitForCachedMeta(t, c, bucket, key)

	// Read-only GET ?acl must not evict the cached object.
	getACLW := httptest.NewRecorder()
	router.ServeHTTP(getACLW, httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key+"?acl", nil))
	if getACLW.Code != http.StatusOK || getACLRequests.Load() != 1 {
		t.Fatalf("GET ?acl = (%d, count=%d), want (200, 1)", getACLW.Code, getACLRequests.Load())
	}

	// Failed/unauthorized PUT ?acl responses must not evict the cached object.
	for _, status := range []int{http.StatusForbidden, http.StatusBadRequest, http.StatusInternalServerError} {
		mu.Lock()
		putACLStatus = status
		mu.Unlock()

		putReq := httptest.NewRequest(http.MethodPut, "/"+bucket+"/"+key+"?acl", nil)
		putReq.Header.Set("X-Amz-Acl", "private")
		putW := httptest.NewRecorder()
		router.ServeHTTP(putW, putReq)
		if putW.Code != status {
			t.Fatalf("PUT ?acl status = %d, want %d", putW.Code, status)
		}

		readsBefore := upstreamReads.Load()
		getW := httptest.NewRecorder()
		router.ServeHTTP(getW, httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil))
		if getW.Code != http.StatusOK || getW.Header().Get(proxy.XCacheHeader) != proxy.XCacheHit || getW.Body.String() != body {
			t.Errorf("after failed PUT ?acl (%d), GET = (%d, X-Cache=%q, body=%q), want (200, HIT, %q)",
				status, getW.Code, getW.Header().Get(proxy.XCacheHeader), getW.Body.String(), body)
		}
		headW := httptest.NewRecorder()
		router.ServeHTTP(headW, httptest.NewRequest(http.MethodHead, "/"+bucket+"/"+key, nil))
		if headW.Code != http.StatusOK || headW.Header().Get(proxy.XCacheHeader) != proxy.XCacheHit {
			t.Errorf("after failed PUT ?acl (%d), HEAD = (%d, X-Cache=%q), want (200, HIT)",
				status, headW.Code, headW.Header().Get(proxy.XCacheHeader))
		}
		if upstreamReads.Load() != readsBefore {
			t.Errorf("after failed PUT ?acl (%d), upstream received %d unexpected read(s)", status, upstreamReads.Load()-readsBefore)
		}
	}
}

func TestObjectACLSigningModeInvalidatesOnSuccessAndPreservesOnAuthFailure(t *testing.T) {
	const (
		bucket   = "signing-acl-bucket"
		key      = "doc.txt"
		body     = "signed-object-body"
		etag     = `"sig-v1"`
		accessAK = "AKIAIOSFODNN7EXAMPLE"
		secretSK = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
	)

	var putACLCalls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && r.URL.Query().Has("acl") {
			putACLCalls.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer upstream.Close()

	cfg := config.NewDefault()
	cfg.Mode = config.ModeSigning
	creds := auth.NewCredentialStore()
	creds.AddCredential(accessAK, secretSK)
	fwd := proxy.NewForwarder(creds, upstream.URL, "us-east-1", 10, nil, nil)
	c := cache.NewCacheWithClient(cacheclient.NewMemoryCache(), &cfg.Cache)
	svc := proxy.NewService(fwd, c, cfg)
	t.Cleanup(func() { svc.Stop() })

	srv := NewServer(svc, "127.0.0.1", 0, false, 0)
	router := srv.Router()

	meta := &cache.CachedObjectMeta{
		Bucket:        bucket,
		Key:           key,
		ETag:          etag,
		ACL:           "public-read",
		ContentType:   "text/plain",
		ContentLength: int64(len(body)),
		StatusCode:    http.StatusOK,
	}
	if err := c.PutWithMeta(context.Background(), bucket, key, meta, []byte(body), 60); err != nil {
		t.Fatalf("seed cache: %v", err)
	}

	// Unauthenticated PUT ?acl in signing mode fails local auth and must not evict cache.
	unauthW := httptest.NewRecorder()
	router.ServeHTTP(unauthW, httptest.NewRequest(http.MethodPut, "/"+bucket+"/"+key+"?acl", nil))
	if unauthW.Code != http.StatusForbidden && unauthW.Code != http.StatusBadRequest {
		t.Fatalf("unsigned PUT ?acl status = %d, want 400 or 403", unauthW.Code)
	}
	if putACLCalls.Load() != 0 {
		t.Fatalf("unsigned PUT ?acl reached upstream %d time(s), want 0", putACLCalls.Load())
	}
	if _, found, _ := c.GetMeta(context.Background(), bucket, key); !found {
		t.Fatal("unsigned PUT ?acl evicted cached metadata in signing mode")
	}

	// Validly signed PUT ?acl returning 200 OK must invalidate cached metadata.
	signer := auth.NewRequestSigner(upstream.URL, "us-east-1")
	signedReq, err := signer.SignRequest(context.Background(), http.MethodPut, "/"+bucket+"/"+key+"?acl", nil, "UNSIGNED-PAYLOAD", accessAK, secretSK, http.Header{
		"X-Amz-Acl": []string{"private"},
	})
	if err != nil {
		t.Fatalf("SignRequest: %v", err)
	}
	signedW := httptest.NewRecorder()
	router.ServeHTTP(signedW, signedReq)
	if signedW.Code != http.StatusOK {
		t.Fatalf("signed PUT ?acl status = %d, want 200 (body=%q)", signedW.Code, signedW.Body.String())
	}
	if putACLCalls.Load() != 1 {
		t.Fatalf("signed PUT ?acl upstream calls = %d, want 1", putACLCalls.Load())
	}
	if _, found, _ := c.GetMeta(context.Background(), bucket, key); found {
		t.Fatal("signed PUT ?acl 200 OK failed to invalidate cached metadata in signing mode")
	}
}

func TestObjectACLTieredModePreservesAuthoritativeMetadata(t *testing.T) {
	const (
		bucket      = "tiered-acl-bucket"
		localKey    = "small-local.txt"
		upstreamKey = "large-upstream.bin"
	)

	var putACLCalls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && r.URL.Query().Has("acl") {
			putACLCalls.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Header.Get("Authorization") == "" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	cfg := config.NewDefault()
	cfg.Mode = config.ModeTiered
	legacyFalse := false
	cfg.Cache.LegacyCoordination = &legacyFalse
	router, c := newTransparentACLTestServer(t, upstream.URL, cfg)

	localMeta := &cache.CachedObjectMeta{
		Bucket:        bucket,
		Key:           localKey,
		ETag:          `"local-v1"`,
		ACL:           "public-read",
		ContentLength: 5,
		StatusCode:    http.StatusOK,
	}
	if err := c.PutWithMeta(context.Background(), bucket, localKey, localMeta, []byte("hello"), 60); err != nil {
		t.Fatalf("seed local-tier object: %v", err)
	}
	upstreamMeta := &cache.CachedObjectMeta{
		Bucket:        bucket,
		Key:           upstreamKey,
		ETag:          `"upstream-v1"`,
		ACL:           "public-read",
		ContentLength: 1024,
		StatusCode:    http.StatusOK,
		BodyUpstream:  true,
	}
	if wrote, err := c.PutMetaIfVersion(context.Background(), bucket, upstreamKey, upstreamMeta, 60, cache.VersionAny); err != nil || !wrote {
		t.Fatalf("seed upstream-tier marker: wrote=%v err=%v", wrote, err)
	}

	for _, k := range []string{localKey, upstreamKey} {
		putW := httptest.NewRecorder()
		router.ServeHTTP(putW, httptest.NewRequest(http.MethodPut, "/"+bucket+"/"+k+"?acl", nil))
		if putW.Code != http.StatusOK {
			t.Fatalf("tiered PUT ?acl for %s status = %d, want 200", k, putW.Code)
		}
		if _, found, err := c.GetMeta(context.Background(), bucket, k); err != nil || !found {
			t.Errorf("tiered PUT ?acl deleted authoritative metadata for %s (found=%v, err=%v)", k, found, err)
		}
		// Anonymous GET in tiered mode forwards to upstream regardless of local metadata.
		anonW := httptest.NewRecorder()
		router.ServeHTTP(anonW, httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+k, nil))
		if anonW.Code != http.StatusForbidden {
			t.Errorf("tiered anonymous GET for %s status = %d, want 403", k, anonW.Code)
		}
	}
	if putACLCalls.Load() != 2 {
		t.Fatalf("tiered PUT ?acl upstream calls = %d, want 2", putACLCalls.Load())
	}
}

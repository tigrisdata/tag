package proxy

import (
	"context"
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
)

func newTransparentRevalService(t *testing.T, upstreamURL, proxyAK, proxySK string, cfg *config.Config) (*Service, *cache.Cache, *auth.DerivedKeyStore, *auth.AuthzCache) {
	t.Helper()
	derivedKeys := auth.NewDerivedKeyStore(48 * time.Hour)
	authzCache := auth.NewAuthzCache(10 * time.Minute)
	proxySigner := auth.NewProxySigner(proxyAK, proxySK)
	keyUnwrapper, err := auth.NewKeyUnwrapper(proxySK)
	if err != nil {
		t.Fatalf("NewKeyUnwrapper: %v", err)
	}
	fwd := NewForwarder(nil, upstreamURL, "auto", 10, proxySigner, &LocalAuthConfig{
		DerivedKeyStore: derivedKeys,
		Validator:       auth.NewRequestValidator(derivedKeys),
		KeyUnwrapper:    keyUnwrapper,
		AuthzCache:      authzCache,
	})
	if cfg == nil {
		cfg = config.NewDefault()
	}
	c := cache.NewCacheWithClient(cacheclient.NewMemoryCache(), &cfg.Cache)
	svc := NewService(fwd, c, cfg)
	t.Cleanup(func() {
		svc.Stop()
	})
	return svc, c, derivedKeys, authzCache
}

func TestAnonymousRevalidation_PrivateObjectDoesNotUseProxyCredsOrDisclose(t *testing.T) {
	const (
		bucket      = "private-now-bucket"
		key         = "secret.txt"
		oldPublic   = "old-public-v1"
		oldETag     = `"public-v1"`
		privateBody = "TOP-SECRET-PRIVATE-DATA"
		privateETag = `"private-v2"`
		proxyAK     = "tid_tag_proxy_key"
		proxySK     = "tsec_tag_proxy_secret"
	)

	var (
		mu              sync.Mutex
		upstreamStatus  = http.StatusForbidden
		upstreamErrBody = "<Error><Code>AccessDenied</Code></Error>"
		upstreamETag    = privateETag
	)
	var signedCalls, unsignedCalls atomic.Int32

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		anonStatus := upstreamStatus
		errBody := upstreamErrBody
		etag := upstreamETag
		mu.Unlock()

		authHeader := r.Header.Get("Authorization")
		if authHeader == "" {
			unsignedCalls.Add(1)
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(anonStatus)
			if r.Method != http.MethodHead {
				_, _ = w.Write([]byte(errBody))
			}
			return
		}
		if strings.Contains(authHeader, proxyAK) {
			signedCalls.Add(1)
		}
		w.Header().Set("ETag", etag)
		w.Header().Set("Content-Type", "text/plain")
		if rng := r.Header.Get("Range"); rng != "" && r.Method == http.MethodGet {
			part := privateBody[:10]
			w.Header().Set("Content-Range", "bytes 0-9/23")
			w.Header().Set("Content-Length", "10")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte(part))
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(privateBody)))
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write([]byte(privateBody))
		}
	}))
	defer upstream.Close()

	svc, c, _, _ := newTransparentRevalService(t, upstream.URL, proxyAK, proxySK, nil)

	seedPublic := func(t *testing.T) {
		t.Helper()
		meta := &cache.CachedObjectMeta{
			Bucket:        bucket,
			Key:           key,
			ETag:          oldETag,
			ACL:           "public-read",
			ContentType:   "text/plain",
			ContentLength: int64(len(oldPublic)),
			StatusCode:    http.StatusOK,
		}
		if err := c.PutWithMeta(context.Background(), bucket, key, meta, []byte(oldPublic), 0); err != nil {
			t.Fatalf("seed cache: %v", err)
		}
	}

	cases := []struct {
		name         string
		method       string
		cacheControl string
		rangeHeader  string
		ifNoneMatch  string
		anonStatus   int
		errBody      string
		etag         string
	}{
		{"GET_no_cache_overwritten_private", http.MethodGet, "no-cache", "", "", http.StatusForbidden, "<Error><Code>AccessDenied</Code></Error>", privateETag},
		{"GET_max_age_0_overwritten_private", http.MethodGet, "max-age=0", "", "", http.StatusForbidden, "<Error><Code>AccessDenied</Code></Error>", privateETag},
		{"GET_range_no_cache_overwritten_private", http.MethodGet, "no-cache", "bytes=0-9", "", http.StatusForbidden, "<Error><Code>AccessDenied</Code></Error>", privateETag},
		{"GET_range_max_age_0_overwritten_private", http.MethodGet, "max-age=0", "bytes=0-9", "", http.StatusForbidden, "<Error><Code>AccessDenied</Code></Error>", privateETag},
		{"HEAD_no_cache_overwritten_private", http.MethodHead, "no-cache", "", "", http.StatusForbidden, "", privateETag},
		{"HEAD_max_age_0_overwritten_private", http.MethodHead, "max-age=0", "", "", http.StatusForbidden, "", privateETag},
		{"GET_no_cache_same_etag_acl_revoked", http.MethodGet, "no-cache", "", oldETag, http.StatusForbidden, "<Error><Code>AccessDenied</Code></Error>", oldETag},
		{"HEAD_no_cache_same_etag_acl_revoked", http.MethodHead, "no-cache", "", oldETag, http.StatusForbidden, "", oldETag},
		{"GET_no_cache_deleted_404", http.MethodGet, "no-cache", "", "", http.StatusNotFound, "<Error><Code>NoSuchKey</Code></Error>", ""},
		{"HEAD_no_cache_deleted_404", http.MethodHead, "no-cache", "", "", http.StatusNotFound, "", ""},
		{"GET_no_cache_unauthorized_401", http.MethodGet, "no-cache", "", "", http.StatusUnauthorized, "<Error><Code>Unauthorized</Code></Error>", ""},
		{"HEAD_no_cache_unauthorized_401", http.MethodHead, "no-cache", "", "", http.StatusUnauthorized, "", ""},
		{"GET_no_cache_gone_410", http.MethodGet, "no-cache", "", "", http.StatusGone, "<Error><Code>Gone</Code></Error>", ""},
		{"HEAD_no_cache_gone_410", http.MethodHead, "no-cache", "", "", http.StatusGone, "", ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mu.Lock()
			upstreamStatus = tc.anonStatus
			upstreamErrBody = tc.errBody
			upstreamETag = tc.etag
			mu.Unlock()
			signedCalls.Store(0)
			unsignedCalls.Store(0)
			seedPublic(t)

			req := httptest.NewRequest(tc.method, "/"+bucket+"/"+key, nil)
			req.Header.Set("Cache-Control", tc.cacheControl)
			if tc.rangeHeader != "" {
				req.Header.Set("Range", tc.rangeHeader)
			}
			if tc.ifNoneMatch != "" {
				req.Header.Set("If-None-Match", tc.ifNoneMatch)
			}

			w := httptest.NewRecorder()
			var err error
			if tc.method == http.MethodHead {
				err = svc.HandleHeadObject(w, req)
			} else {
				err = svc.HandleGetObject(w, req)
			}
			if err != nil {
				t.Fatalf("%s returned error: %v", tc.method, err)
			}

			if got := signedCalls.Load(); got != 0 {
				t.Errorf("anonymous %s sent %d proxy-signed upstream request(s), want 0", tc.method, got)
			}
			if got := unsignedCalls.Load(); got != 1 {
				t.Errorf("anonymous %s sent %d unsigned upstream request(s), want 1", tc.method, got)
			}
			if w.Code != tc.anonStatus {
				t.Errorf("status = %d, want %d (body=%q)", w.Code, tc.anonStatus, w.Body.String())
			}
			if strings.Contains(w.Body.String(), privateBody[:10]) || strings.Contains(w.Body.String(), oldPublic) {
				t.Errorf("unexpected body disclosure: %q", w.Body.String())
			}
			if tc.method != http.MethodHead && w.Body.String() != tc.errBody {
				t.Errorf("body = %q, want %q", w.Body.String(), tc.errBody)
			}
			if tc.method == http.MethodHead && w.Body.Len() != 0 {
				t.Errorf("HEAD body length = %d, want 0", w.Body.Len())
			}
			if gotETag := w.Header().Get("ETag"); gotETag == privateETag || gotETag == oldETag {
				t.Errorf("disclosed ETag=%q on denied anonymous %s", gotETag, tc.method)
			}
			if got := w.Header().Get(XCacheHeader); got != XCacheMiss {
				t.Errorf("X-Cache = %q, want %q", got, XCacheMiss)
			}

			// Stale public-read metadata must be invalidated so subsequent anonymous
			// reads without Cache-Control: no-cache also do not serve the revoked entry.
			if _, found, _ := c.GetMeta(context.Background(), bucket, key); found {
				t.Errorf("stale public-read metadata survived anonymous %d response", tc.anonStatus)
			}

			// Follow-up plain anonymous GET must also receive the upstream denial.
			followReq := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
			followW := httptest.NewRecorder()
			if err := svc.HandleGetObject(followW, followReq); err != nil {
				t.Fatalf("follow-up GET error: %v", err)
			}
			if followW.Code != tc.anonStatus {
				t.Errorf("follow-up anonymous GET status = %d, want %d", followW.Code, tc.anonStatus)
			}
			if got := signedCalls.Load(); got != 0 {
				t.Errorf("follow-up anonymous GET sent %d proxy-signed upstream request(s), want 0", got)
			}
		})
	}
}

func TestAnonymousRevalidation_StillPublicAndAuthenticatedControl(t *testing.T) {
	const (
		bucket   = "public-bucket"
		key      = "doc.txt"
		oldBody  = "old-public-body"
		oldETag  = `"pub-v1"`
		newBody  = "new-public-body-v2"
		newETag  = `"pub-v2"`
		proxyAK  = "tid_tag_proxy_key"
		proxySK  = "tsec_tag_proxy_secret"
		clientAK = "tid_client_key"
		clientSK = "tsec_client_secret"
	)

	type upstreamMode int
	const (
		modeUnchangedPublic upstreamMode = iota
		modeUpdatedPublic
		modeUpdatedPublicExplicitACL
		modeRangeNotSatisfiable
		modeBadRequest
		modeTooManyRequests
		modeRequestTimeout
		modeServerError
		modePrivateOnly
	)

	var (
		mu             sync.Mutex
		mode           = modeUnchangedPublic
		signedCalls    atomic.Int32
		unsignedCalls  atomic.Int32
		lastIfNoneSeen string
	)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		curMode := mode
		lastIfNoneSeen = r.Header.Get("If-None-Match")
		mu.Unlock()

		isSigned := r.Header.Get("Authorization") != ""
		if isSigned {
			signedCalls.Add(1)
		} else {
			unsignedCalls.Add(1)
		}

		switch curMode {
		case modeServerError:
			w.WriteHeader(http.StatusInternalServerError)
			return
		case modeBadRequest:
			w.WriteHeader(http.StatusBadRequest)
			return
		case modeTooManyRequests:
			w.WriteHeader(http.StatusTooManyRequests)
			return
		case modeRequestTimeout:
			w.WriteHeader(http.StatusRequestTimeout)
			return
		case modeRangeNotSatisfiable:
			w.Header().Set("Content-Range", "bytes */4")
			w.Header().Set("Content-Type", "application/xml")
			body := "<Error><Code>InvalidRange</Code></Error>"
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			if r.Method != http.MethodHead {
				_, _ = w.Write([]byte(body))
			}
			return
		case modeUpdatedPublicExplicitACL:
			w.Header().Set("ETag", newETag)
			w.Header().Set("X-Amz-Acl", "public-read-write")
			w.Header().Set("Content-Type", "text/plain")
			w.Header().Set("Content-Length", strconv.Itoa(len(newBody)))
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				_, _ = w.Write([]byte(newBody))
			}
			return
		case modePrivateOnly:
			if !isSigned {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.Header().Set("ETag", newETag)
			w.Header().Set("Content-Type", "text/plain")
			w.Header().Set("Content-Length", strconv.Itoa(len(newBody)))
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				_, _ = w.Write([]byte(newBody))
			}
			return
		case modeUnchangedPublic:
			if r.Header.Get("If-None-Match") == oldETag {
				w.Header().Set("ETag", oldETag)
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("ETag", oldETag)
			w.Header().Set("Content-Type", "text/plain")
			w.Header().Set("Content-Length", strconv.Itoa(len(oldBody)))
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				_, _ = w.Write([]byte(oldBody))
			}
		case modeUpdatedPublic:
			// Omit X-Amz-Acl intentionally to verify bucket-inherited public-read inference.
			w.Header().Set("ETag", newETag)
			w.Header().Set("Content-Type", "text/plain")
			if rng := r.Header.Get("Range"); rng == "bytes=0-3" && r.Method == http.MethodGet {
				w.Header().Set("Content-Range", "bytes 0-3/"+strconv.Itoa(len(newBody)))
				w.Header().Set("Content-Length", "4")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write([]byte(newBody[:4]))
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(newBody)))
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				_, _ = w.Write([]byte(newBody))
			}
		}
	}))
	defer upstream.Close()

	svc, c, derivedKeys, authzCache := newTransparentRevalService(t, upstream.URL, proxyAK, proxySK, nil)

	seedPublic := func(t *testing.T) {
		t.Helper()
		meta := &cache.CachedObjectMeta{
			Bucket:        bucket,
			Key:           key,
			ETag:          oldETag,
			ACL:           "public-read",
			ContentType:   "text/plain",
			ContentLength: int64(len(oldBody)),
			StatusCode:    http.StatusOK,
		}
		if err := c.PutWithMeta(context.Background(), bucket, key, meta, []byte(oldBody), 0); err != nil {
			t.Fatalf("seed cache: %v", err)
		}
	}

	t.Run("unchanged_public_304_GET_range_HEAD", func(t *testing.T) {
		mu.Lock()
		mode = modeUnchangedPublic
		mu.Unlock()
		seedPublic(t)
		signedCalls.Store(0)
		unsignedCalls.Store(0)

		// Full GET no-cache -> 304 from upstream, 200 HIT from cache
		req := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
		req.Header.Set("Cache-Control", "no-cache")
		w := httptest.NewRecorder()
		if err := svc.HandleGetObject(w, req); err != nil {
			t.Fatalf("GET: %v", err)
		}
		if w.Code != http.StatusOK || w.Body.String() != oldBody || w.Header().Get(XCacheHeader) != XCacheHit {
			t.Fatalf("GET = (%d, %q, X-Cache=%q), want (200, %q, HIT)", w.Code, w.Body.String(), w.Header().Get(XCacheHeader), oldBody)
		}
		mu.Lock()
		seen := lastIfNoneSeen
		mu.Unlock()
		if seen != oldETag {
			t.Errorf("upstream If-None-Match = %q, want %q", seen, oldETag)
		}

		// Range GET no-cache -> 304 from upstream, 206 HIT from cache
		rngReq := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
		rngReq.Header.Set("Cache-Control", "no-cache")
		rngReq.Header.Set("Range", "bytes=0-2")
		rngW := httptest.NewRecorder()
		if err := svc.HandleGetObject(rngW, rngReq); err != nil {
			t.Fatalf("Range GET: %v", err)
		}
		if rngW.Code != http.StatusPartialContent || rngW.Body.String() != oldBody[:3] || rngW.Header().Get(XCacheHeader) != XCacheHit {
			t.Fatalf("Range GET = (%d, %q, X-Cache=%q), want (206, %q, HIT)", rngW.Code, rngW.Body.String(), rngW.Header().Get(XCacheHeader), oldBody[:3])
		}

		// HEAD no-cache -> 304 from upstream, 200 HIT from cache
		headReq := httptest.NewRequest(http.MethodHead, "/"+bucket+"/"+key, nil)
		headReq.Header.Set("Cache-Control", "no-cache")
		headW := httptest.NewRecorder()
		if err := svc.HandleHeadObject(headW, headReq); err != nil {
			t.Fatalf("HEAD: %v", err)
		}
		if headW.Code != http.StatusOK || headW.Header().Get(XCacheHeader) != XCacheHit || headW.Header().Get("ETag") != oldETag {
			t.Fatalf("HEAD = (%d, X-Cache=%q, ETag=%q), want (200, HIT, %q)", headW.Code, headW.Header().Get(XCacheHeader), headW.Header().Get("ETag"), oldETag)
		}

		if got := signedCalls.Load(); got != 0 {
			t.Errorf("signedCalls = %d, want 0", got)
		}
		if got := unsignedCalls.Load(); got != 3 {
			t.Errorf("unsignedCalls = %d, want 3", got)
		}
	})

	t.Run("updated_public_200_caches_as_public_read", func(t *testing.T) {
		mu.Lock()
		mode = modeUpdatedPublic
		mu.Unlock()
		seedPublic(t)
		signedCalls.Store(0)
		unsignedCalls.Store(0)

		req := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
		req.Header.Set("Cache-Control", "no-cache")
		w := httptest.NewRecorder()
		if err := svc.HandleGetObject(w, req); err != nil {
			t.Fatalf("GET: %v", err)
		}
		if w.Code != http.StatusOK || w.Body.String() != newBody || w.Header().Get(XCacheHeader) != XCacheRevalidated {
			t.Fatalf("GET = (%d, %q, X-Cache=%q), want (200, %q, REVALIDATED)", w.Code, w.Body.String(), w.Header().Get(XCacheHeader), newBody)
		}
		if got := w.Header().Get("X-Amz-Acl"); got != "" {
			t.Errorf("client response leaked synthetic X-Amz-Acl=%q", got)
		}
		meta, found, _ := c.GetMeta(context.Background(), bucket, key)
		if !found || meta.ETag != newETag || !meta.IsPublicRead() {
			t.Fatalf("updated meta = (found=%v, etag=%q, acl=%q), want (true, %q, public-read)", found, meta.ETag, meta.ACL, newETag)
		}

		// Subsequent plain anonymous GET must hit the refreshed public-read entry.
		before := unsignedCalls.Load()
		hitReq := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
		hitW := httptest.NewRecorder()
		if err := svc.HandleGetObject(hitW, hitReq); err != nil {
			t.Fatalf("follow-up HIT GET: %v", err)
		}
		if hitW.Code != http.StatusOK || hitW.Body.String() != newBody || hitW.Header().Get(XCacheHeader) != XCacheHit {
			t.Fatalf("follow-up GET = (%d, %q, X-Cache=%q), want (200, %q, HIT)", hitW.Code, hitW.Body.String(), hitW.Header().Get(XCacheHeader), newBody)
		}
		if unsignedCalls.Load() != before || signedCalls.Load() != 0 {
			t.Errorf("calls after HIT: unsigned=%d (before=%d), signed=%d", unsignedCalls.Load(), before, signedCalls.Load())
		}
	})

	t.Run("updated_public_206_rewarms_unsigned_as_public_read", func(t *testing.T) {
		mu.Lock()
		mode = modeUpdatedPublic
		mu.Unlock()
		seedPublic(t)
		signedCalls.Store(0)
		unsignedCalls.Store(0)

		req := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
		req.Header.Set("Cache-Control", "no-cache")
		req.Header.Set("Range", "bytes=0-3")
		w := httptest.NewRecorder()
		if err := svc.HandleGetObject(w, req); err != nil {
			t.Fatalf("Range GET: %v", err)
		}
		if w.Code != http.StatusPartialContent || w.Body.String() != newBody[:4] || w.Header().Get(XCacheHeader) != XCacheRevalidated {
			t.Fatalf("Range GET = (%d, %q, X-Cache=%q), want (206, %q, REVALIDATED)", w.Code, w.Body.String(), w.Header().Get(XCacheHeader), newBody[:4])
		}

		// Wait for the detached unsigned rewarm to publish the new public-read entry.
		deadline := time.After(2 * time.Second)
		for {
			meta, found, _ := c.GetMeta(context.Background(), bucket, key)
			if found && meta.ETag == newETag {
				if !meta.IsPublicRead() {
					t.Fatalf("rewarmed entry ACL=%q, want public-read", meta.ACL)
				}
				break
			}
			select {
			case <-deadline:
				t.Fatalf("timed out waiting for unsigned background rewarm (found=%v)", found)
			case <-time.After(10 * time.Millisecond):
			}
		}
		if got := signedCalls.Load(); got != 0 {
			t.Errorf("anonymous 206 revalidation/rewarm made %d signed call(s), want 0", got)
		}
	})

	t.Run("updated_public_HEAD_200_invalidates_stale", func(t *testing.T) {
		mu.Lock()
		mode = modeUpdatedPublic
		mu.Unlock()
		seedPublic(t)
		signedCalls.Store(0)
		unsignedCalls.Store(0)

		req := httptest.NewRequest(http.MethodHead, "/"+bucket+"/"+key, nil)
		req.Header.Set("Cache-Control", "no-cache")
		w := httptest.NewRecorder()
		if err := svc.HandleHeadObject(w, req); err != nil {
			t.Fatalf("HEAD: %v", err)
		}
		if w.Code != http.StatusOK || w.Header().Get("ETag") != newETag || w.Header().Get(XCacheHeader) != XCacheRevalidated {
			t.Fatalf("HEAD = (%d, ETag=%q, X-Cache=%q), want (200, %q, REVALIDATED)", w.Code, w.Header().Get("ETag"), w.Header().Get(XCacheHeader), newETag)
		}
		if w.Body.Len() != 0 {
			t.Errorf("HEAD body length = %d, want 0", w.Body.Len())
		}
		if _, found, _ := c.GetMeta(context.Background(), bucket, key); found {
			t.Error("expected stale metadata to be invalidated after public HEAD 200 revalidation")
		}
		if got := signedCalls.Load(); got != 0 {
			t.Errorf("signedCalls = %d, want 0", got)
		}
		if got := unsignedCalls.Load(); got != 1 {
			t.Errorf("unsignedCalls = %d, want 1", got)
		}
	})

	t.Run("upstream_500_serves_stale_public", func(t *testing.T) {
		mu.Lock()
		mode = modeServerError
		mu.Unlock()
		seedPublic(t)
		signedCalls.Store(0)

		req := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
		req.Header.Set("Cache-Control", "no-cache")
		w := httptest.NewRecorder()
		if err := svc.HandleGetObject(w, req); err != nil {
			t.Fatalf("GET: %v", err)
		}
		if w.Code != http.StatusOK || w.Body.String() != oldBody || w.Header().Get(XCacheHeader) != XCacheHit {
			t.Fatalf("GET on 500 = (%d, %q, X-Cache=%q), want stale (200, %q, HIT)", w.Code, w.Body.String(), w.Header().Get(XCacheHeader), oldBody)
		}

		headReq := httptest.NewRequest(http.MethodHead, "/"+bucket+"/"+key, nil)
		headReq.Header.Set("Cache-Control", "no-cache")
		headW := httptest.NewRecorder()
		if err := svc.HandleHeadObject(headW, headReq); err != nil {
			t.Fatalf("HEAD: %v", err)
		}
		if headW.Code != http.StatusOK || headW.Header().Get(XCacheHeader) != XCacheHit {
			t.Fatalf("HEAD on 500 = (%d, X-Cache=%q), want stale (200, HIT)", headW.Code, headW.Header().Get(XCacheHeader))
		}
		if got := signedCalls.Load(); got != 0 {
			t.Errorf("signedCalls = %d, want 0", got)
		}
	})

	t.Run("updated_public_200_preserves_explicit_acl", func(t *testing.T) {
		mu.Lock()
		mode = modeUpdatedPublicExplicitACL
		mu.Unlock()
		seedPublic(t)
		signedCalls.Store(0)

		req := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
		req.Header.Set("Cache-Control", "no-cache")
		w := httptest.NewRecorder()
		if err := svc.HandleGetObject(w, req); err != nil {
			t.Fatalf("GET: %v", err)
		}
		if w.Code != http.StatusOK || w.Body.String() != newBody {
			t.Fatalf("GET = (%d, %q), want (200, %q)", w.Code, w.Body.String(), newBody)
		}
		meta, found, _ := c.GetMeta(context.Background(), bucket, key)
		if !found || meta.ACL != "public-read-write" {
			t.Fatalf("updated meta = (found=%v, acl=%q), want (true, public-read-write)", found, meta.ACL)
		}
		if got := signedCalls.Load(); got != 0 {
			t.Errorf("signedCalls = %d, want 0", got)
		}
	})

	t.Run("anonymous_transient_4xx_serves_stale", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			mode upstreamMode
		}{
			{"429_TooManyRequests", modeTooManyRequests},
			{"408_RequestTimeout", modeRequestTimeout},
		} {
			t.Run(tc.name, func(t *testing.T) {
				mu.Lock()
				mode = tc.mode
				mu.Unlock()
				seedPublic(t)
				signedCalls.Store(0)

				req := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
				req.Header.Set("Cache-Control", "no-cache")
				w := httptest.NewRecorder()
				if err := svc.HandleGetObject(w, req); err != nil {
					t.Fatalf("GET on %s: %v", tc.name, err)
				}
				if w.Code != http.StatusOK || w.Body.String() != oldBody || w.Header().Get(XCacheHeader) != XCacheHit {
					t.Fatalf("GET on %s = (%d, %q, X-Cache=%q), want stale (200, %q, HIT)", tc.name, w.Code, w.Body.String(), w.Header().Get(XCacheHeader), oldBody)
				}
				if meta, found, _ := c.GetMeta(context.Background(), bucket, key); !found || meta.ETag != oldETag {
					t.Fatalf("cached meta after anonymous GET %s = (found=%v, etag=%v), want surviving %q", tc.name, found, meta, oldETag)
				}

				headReq := httptest.NewRequest(http.MethodHead, "/"+bucket+"/"+key, nil)
				headReq.Header.Set("Cache-Control", "no-cache")
				headW := httptest.NewRecorder()
				if err := svc.HandleHeadObject(headW, headReq); err != nil {
					t.Fatalf("HEAD on %s: %v", tc.name, err)
				}
				if headW.Code != http.StatusOK || headW.Header().Get(XCacheHeader) != XCacheHit || headW.Header().Get("ETag") != oldETag {
					t.Fatalf("HEAD on %s = (%d, X-Cache=%q, ETag=%q), want stale (200, HIT, %q)", tc.name, headW.Code, headW.Header().Get(XCacheHeader), headW.Header().Get("ETag"), oldETag)
				}
				if meta, found, _ := c.GetMeta(context.Background(), bucket, key); !found || meta.ETag != oldETag {
					t.Fatalf("cached meta after anonymous HEAD %s = (found=%v, etag=%v), want surviving %q", tc.name, found, meta, oldETag)
				}
				if got := signedCalls.Load(); got != 0 {
					t.Errorf("signedCalls = %d, want 0", got)
				}
			})
		}

		// Range revalidation returning 416 (for example, object shrank after caching so a range
		// valid against old cached length is now out of bounds upstream) must relay upstream's
		// 416 directly instead of serving a stale 206 or 304, while preserving cached metadata.
		t.Run("range_revalidation_416_relays_upstream_without_serving_stale", func(t *testing.T) {
			mu.Lock()
			mode = modeRangeNotSatisfiable
			mu.Unlock()
			seedPublic(t)

			// 1. Anonymous Range valid against old 15-byte cached entry ("old-public-body"),
			// but out of bounds against new 4-byte upstream object.
			signedCalls.Store(0)
			req := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
			req.Header.Set("Cache-Control", "no-cache")
			req.Header.Set("Range", "bytes=5-9")
			w := httptest.NewRecorder()
			if err := svc.HandleGetObject(w, req); err != nil {
				t.Fatalf("GET 416 shrunk range: %v", err)
			}
			if w.Code != http.StatusRequestedRangeNotSatisfiable ||
				w.Header().Get("Content-Range") != "bytes */4" ||
				w.Header().Get(XCacheHeader) != XCacheMiss ||
				!strings.Contains(w.Body.String(), "InvalidRange") ||
				strings.Contains(w.Body.String(), oldBody[5:10]) {
				t.Fatalf("GET 416 shrunk range = (%d, Content-Range=%q, X-Cache=%q, body=%q), want (416, bytes */4, MISS, InvalidRange)",
					w.Code, w.Header().Get("Content-Range"), w.Header().Get(XCacheHeader), w.Body.String())
			}
			if meta, found, _ := c.GetMeta(context.Background(), bucket, key); !found || meta.ETag != oldETag {
				t.Fatalf("cached meta after GET 416 = (found=%v, etag=%v), want surviving %q", found, meta, oldETag)
			}
			if got := signedCalls.Load(); got != 0 {
				t.Errorf("signedCalls = %d, want 0", got)
			}

			// 2. Anonymous Range + If-None-Match matching stale ETag must also relay 416, not stale 304.
			signedCalls.Store(0)
			condReq := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
			condReq.Header.Set("Cache-Control", "no-cache")
			condReq.Header.Set("Range", "bytes=5-9")
			condReq.Header.Set("If-None-Match", oldETag)
			condW := httptest.NewRecorder()
			if err := svc.HandleGetObject(condW, condReq); err != nil {
				t.Fatalf("conditional GET 416: %v", err)
			}
			if condW.Code != http.StatusRequestedRangeNotSatisfiable ||
				condW.Header().Get("Content-Range") != "bytes */4" ||
				condW.Header().Get(XCacheHeader) != XCacheMiss {
				t.Fatalf("conditional GET 416 = (%d, Content-Range=%q, X-Cache=%q), want (416, bytes */4, MISS)",
					condW.Code, condW.Header().Get("Content-Range"), condW.Header().Get(XCacheHeader))
			}
			if got := signedCalls.Load(); got != 0 {
				t.Errorf("signedCalls = %d, want 0", got)
			}

			// 3. Authenticated Range revalidation returning 416 also relays upstream 416 without serving stale.
			now := time.Now().UTC()
			date := now.Format("20060102")
			creds := auth.NewCredentialStore()
			creds.AddCredential(clientAK, clientSK)
			signingKey, err := creds.GetSigningKey(clientAK, date, "auto")
			if err != nil {
				t.Fatalf("GetSigningKey: %v", err)
			}
			derivedKeys.Store(clientAK, date, "auto", signingKey)
			authzCache.Grant(clientAK, bucket)

			signedCalls.Store(0)
			signer := auth.NewRequestSigner(upstream.URL, "auto")
			authReq, err := signer.SignObjectRequest(context.Background(), http.MethodGet, bucket, key, nil, "UNSIGNED-PAYLOAD", clientAK, clientSK, http.Header{
				"Cache-Control": []string{"no-cache"},
				"Range":         []string{"bytes=5-9"},
			})
			if err != nil {
				t.Fatalf("SignObjectRequest 416: %v", err)
			}
			authW := httptest.NewRecorder()
			if err := svc.HandleGetObject(authW, authReq); err != nil {
				t.Fatalf("authenticated GET 416: %v", err)
			}
			if authW.Code != http.StatusRequestedRangeNotSatisfiable ||
				authW.Header().Get("Content-Range") != "bytes */4" ||
				authW.Header().Get(XCacheHeader) != XCacheMiss {
				t.Fatalf("authenticated GET 416 = (%d, Content-Range=%q, X-Cache=%q), want (416, bytes */4, MISS)",
					authW.Code, authW.Header().Get("Content-Range"), authW.Header().Get(XCacheHeader))
			}
			if got := signedCalls.Load(); got != 1 {
				t.Errorf("authenticated signedCalls = %d, want 1", got)
			}

			// 4. Unexpected 416 on a non-range GET still falls back to stale cache.
			signedCalls.Store(0)
			nonRangeReq := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
			nonRangeReq.Header.Set("Cache-Control", "no-cache")
			nonRangeW := httptest.NewRecorder()
			if err := svc.HandleGetObject(nonRangeW, nonRangeReq); err != nil {
				t.Fatalf("non-range GET on unexpected 416: %v", err)
			}
			if nonRangeW.Code != http.StatusOK || nonRangeW.Body.String() != oldBody || nonRangeW.Header().Get(XCacheHeader) != XCacheHit {
				t.Fatalf("non-range GET on unexpected 416 = (%d, %q, X-Cache=%q), want stale (200, %q, HIT)",
					nonRangeW.Code, nonRangeW.Body.String(), nonRangeW.Header().Get(XCacheHeader), oldBody)
			}
			if got := signedCalls.Load(); got != 0 {
				t.Errorf("signedCalls = %d, want 0", got)
			}
		})
	})

	t.Run("authenticated_control_still_uses_proxy_creds", func(t *testing.T) {
		mu.Lock()
		mode = modePrivateOnly
		mu.Unlock()
		seedPublic(t)
		signedCalls.Store(0)
		unsignedCalls.Store(0)

		now := time.Now().UTC()
		date := now.Format("20060102")
		creds := auth.NewCredentialStore()
		creds.AddCredential(clientAK, clientSK)
		signingKey, err := creds.GetSigningKey(clientAK, date, "auto")
		if err != nil {
			t.Fatalf("GetSigningKey: %v", err)
		}
		derivedKeys.Store(clientAK, date, "auto", signingKey)
		authzCache.Grant(clientAK, bucket)

		signer := auth.NewRequestSigner(upstream.URL, "auto")
		extra := http.Header{"Cache-Control": []string{"no-cache"}}
		signedReq, err := signer.SignObjectRequest(context.Background(), http.MethodGet, bucket, key, nil, "UNSIGNED-PAYLOAD", clientAK, clientSK, extra)
		if err != nil {
			t.Fatalf("SignObjectRequest GET: %v", err)
		}
		w := httptest.NewRecorder()
		if err := svc.HandleGetObject(w, signedReq); err != nil {
			t.Fatalf("authenticated GET: %v", err)
		}
		if w.Code != http.StatusOK || w.Body.String() != newBody || w.Header().Get(XCacheHeader) != XCacheRevalidated {
			t.Fatalf("authenticated GET = (%d, %q, X-Cache=%q), want (200, %q, REVALIDATED)", w.Code, w.Body.String(), w.Header().Get(XCacheHeader), newBody)
		}
		if got := signedCalls.Load(); got != 1 {
			t.Errorf("authenticated GET revalidation signedCalls = %d, want 1", got)
		}
		if got := unsignedCalls.Load(); got != 0 {
			t.Errorf("authenticated GET revalidation unsignedCalls = %d, want 0", got)
		}

		// Authenticated private revalidation without X-Amz-Acl must NOT stamp public-read,
		// so a subsequent anonymous GET receives 403 without disclosing private data.
		meta, found, _ := c.GetMeta(context.Background(), bucket, key)
		if !found || meta.ETag != newETag {
			t.Fatalf("authenticated cached meta = (found=%v, etag=%v), want (true, %q)", found, meta, newETag)
		}
		if meta.IsPublicRead() {
			t.Fatalf("authenticated private revalidation stamped ACL=%q (public-read)", meta.ACL)
		}
		anonReq := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
		anonW := httptest.NewRecorder()
		if err := svc.HandleGetObject(anonW, anonReq); err != nil {
			t.Fatalf("follow-up anonymous GET: %v", err)
		}
		if anonW.Code != http.StatusForbidden || strings.Contains(anonW.Body.String(), newBody) {
			t.Fatalf("follow-up anonymous GET after authenticated revalidation = (%d, %q), want 403 with no private body", anonW.Code, anonW.Body.String())
		}

		// Authenticated HEAD forced revalidation must also retain proxy credentials.
		seedPublic(t)
		signedCalls.Store(0)
		unsignedCalls.Store(0)
		signedHeadReq, err := signer.SignObjectRequest(context.Background(), http.MethodHead, bucket, key, nil, "UNSIGNED-PAYLOAD", clientAK, clientSK, extra)
		if err != nil {
			t.Fatalf("SignObjectRequest HEAD: %v", err)
		}
		headW := httptest.NewRecorder()
		if err := svc.HandleHeadObject(headW, signedHeadReq); err != nil {
			t.Fatalf("authenticated HEAD: %v", err)
		}
		if headW.Code != http.StatusOK || headW.Header().Get("ETag") != newETag || headW.Header().Get(XCacheHeader) != XCacheRevalidated {
			t.Fatalf("authenticated HEAD = (%d, ETag=%q, X-Cache=%q), want (200, %q, REVALIDATED)", headW.Code, headW.Header().Get("ETag"), headW.Header().Get(XCacheHeader), newETag)
		}
		if got := signedCalls.Load(); got != 1 {
			t.Errorf("authenticated HEAD revalidation signedCalls = %d, want 1", got)
		}
		if got := unsignedCalls.Load(); got != 0 {
			t.Errorf("authenticated HEAD revalidation unsignedCalls = %d, want 0", got)
		}

		// Authenticated 4xx on forced GET/HEAD revalidation preserves stale fallback.
		mu.Lock()
		mode = modeBadRequest
		mu.Unlock()
		seedPublic(t)
		signedGet400, err := signer.SignObjectRequest(context.Background(), http.MethodGet, bucket, key, nil, "UNSIGNED-PAYLOAD", clientAK, clientSK, extra)
		if err != nil {
			t.Fatalf("SignObjectRequest GET 400: %v", err)
		}
		get400W := httptest.NewRecorder()
		if err := svc.HandleGetObject(get400W, signedGet400); err != nil {
			t.Fatalf("authenticated GET on 400: %v", err)
		}
		if get400W.Code != http.StatusOK || get400W.Body.String() != oldBody || get400W.Header().Get(XCacheHeader) != XCacheHit {
			t.Fatalf("authenticated GET on 400 = (%d, %q, X-Cache=%q), want stale (200, %q, HIT)", get400W.Code, get400W.Body.String(), get400W.Header().Get(XCacheHeader), oldBody)
		}
		signedHead400, err := signer.SignObjectRequest(context.Background(), http.MethodHead, bucket, key, nil, "UNSIGNED-PAYLOAD", clientAK, clientSK, extra)
		if err != nil {
			t.Fatalf("SignObjectRequest HEAD 400: %v", err)
		}
		head400W := httptest.NewRecorder()
		if err := svc.HandleHeadObject(head400W, signedHead400); err != nil {
			t.Fatalf("authenticated HEAD on 400: %v", err)
		}
		if head400W.Code != http.StatusOK || head400W.Header().Get(XCacheHeader) != XCacheHit {
			t.Fatalf("authenticated HEAD on 400 = (%d, X-Cache=%q), want stale (200, HIT)", head400W.Code, head400W.Header().Get(XCacheHeader))
		}
	})
}

func TestAnonymousBlockCache_PrivateRestrictionDoesNotUseProxyCreds(t *testing.T) {
	const (
		bucket      = "block-private-bucket"
		key         = "large.bin"
		etag        = `"same-etag-v1"`
		privateBody = "AAAABBBBCCCC" // 3 blocks of 4 bytes
		proxyAK     = "tid_tag_proxy_key"
		proxySK     = "tsec_tag_proxy_secret"
	)

	var signedCalls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "" {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte("<Error><Code>AccessDenied</Code></Error>"))
			return
		}
		if strings.Contains(r.Header.Get("Authorization"), proxyAK) {
			signedCalls.Add(1)
		}
		w.Header().Set("ETag", etag)
		w.Header().Set("Content-Type", "application/octet-stream")
		if rng := r.Header.Get("Range"); rng != "" {
			ranges, err := parseRangeHeader(rng, int64(len(privateBody)))
			if err == nil && len(ranges) == 1 {
				part := privateBody[ranges[0].start : ranges[0].end+1]
				w.Header().Set("Content-Range", "bytes "+strconv.FormatInt(ranges[0].start, 10)+"-"+strconv.FormatInt(ranges[0].end, 10)+"/"+strconv.Itoa(len(privateBody)))
				w.Header().Set("Content-Length", strconv.Itoa(len(part)))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write([]byte(part))
				return
			}
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(privateBody)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(privateBody))
	}))
	defer upstream.Close()

	cfg := config.NewDefault()
	cfg.Cache.BlockSize = 4
	svc, c, _, _ := newTransparentRevalService(t, upstream.URL, proxyAK, proxySK, cfg)

	// Seed a partially-populated public-read block entry: only block 0 is cached,
	// blocks 1 and 2 are absent. Upstream has now restricted the object to private
	// while keeping the exact same ETag.
	seedPartialBlocks := func(t *testing.T) {
		t.Helper()
		ctx := context.Background()
		if err := c.PutBlock(ctx, bucket, key, etag, 4, 0, []byte("AAAA"), 0); err != nil {
			t.Fatalf("PutBlock: %v", err)
		}
		meta := &cache.CachedObjectMeta{
			Bucket:        bucket,
			Key:           key,
			ETag:          etag,
			ACL:           "public-read",
			ContentType:   "application/octet-stream",
			ContentLength: int64(len(privateBody)),
			StatusCode:    http.StatusOK,
			BlockSize:     4,
		}
		if wrote, err := c.PutMetaIfVersion(ctx, bucket, key, meta, 60, cache.VersionAny); err != nil || !wrote {
			t.Fatalf("PutMetaIfVersion: wrote=%v err=%v", wrote, err)
		}
	}

	t.Run("missing_block_range_get", func(t *testing.T) {
		signedCalls.Store(0)
		seedPartialBlocks(t)

		req := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
		req.Header.Set("Range", "bytes=4-7")
		w := httptest.NewRecorder()
		if err := svc.HandleGetObject(w, req); err != nil {
			t.Fatalf("Range GET: %v", err)
		}
		if got := signedCalls.Load(); got != 0 {
			t.Errorf("anonymous block range GET triggered %d proxy-signed upstream request(s), want 0", got)
		}
		if w.Code != http.StatusForbidden {
			t.Errorf("status = %d, want 403 (body=%q)", w.Code, w.Body.String())
		}
		if strings.Contains(w.Body.String(), "BBBB") {
			t.Errorf("disclosed private uncached block: %q", w.Body.String())
		}
	})

	t.Run("forced_revalidation_block_get", func(t *testing.T) {
		signedCalls.Store(0)
		seedPartialBlocks(t)

		req := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
		req.Header.Set("Cache-Control", "no-cache")
		w := httptest.NewRecorder()
		if err := svc.HandleGetObject(w, req); err != nil {
			t.Fatalf("forced reval GET: %v", err)
		}
		if got := signedCalls.Load(); got != 0 {
			t.Errorf("anonymous block forced-reval GET triggered %d proxy-signed upstream request(s), want 0", got)
		}
		if w.Code != http.StatusForbidden {
			t.Errorf("status = %d, want 403 (body=%q)", w.Code, w.Body.String())
		}
		if _, found, _ := c.GetMeta(context.Background(), bucket, key); found {
			t.Error("expected stale block-mode metadata to be invalidated on forced revalidation")
		}
	})
}

func TestAnonymousBlockCache_DoesNotShareInFlightSignedFetch(t *testing.T) {
	const (
		bucket      = "block-coalesce-bucket"
		key         = "shared.bin"
		etag        = `"same-etag-v1"`
		privateBody = "AAAABBBBCCCC" // 3 blocks of 4 bytes
		proxyAK     = "tid_tag_proxy_key"
		proxySK     = "tsec_tag_proxy_secret"
		clientAK    = "tid_client_key"
		clientSK    = "tsec_client_secret"
	)

	type handlerResult struct {
		code int
		body string
		err  error
	}

	newSignedRangeReq := func(t *testing.T, upstreamURL, rangeHeader string) *http.Request {
		t.Helper()
		signer := auth.NewRequestSigner(upstreamURL, "auto")
		extra := http.Header{"Range": []string{rangeHeader}}
		req, err := signer.SignObjectRequest(context.Background(), http.MethodGet, bucket, key, nil, "UNSIGNED-PAYLOAD", clientAK, clientSK, extra)
		if err != nil {
			t.Fatalf("SignObjectRequest: %v", err)
		}
		return req
	}

	seedClientAuth := func(t *testing.T, derivedKeys *auth.DerivedKeyStore, authzCache *auth.AuthzCache) {
		t.Helper()
		date := time.Now().UTC().Format("20060102")
		creds := auth.NewCredentialStore()
		creds.AddCredential(clientAK, clientSK)
		signingKey, err := creds.GetSigningKey(clientAK, date, "auto")
		if err != nil {
			t.Fatalf("GetSigningKey: %v", err)
		}
		derivedKeys.Store(clientAK, date, "auto", signingKey)
		authzCache.Grant(clientAK, bucket)
	}

	seedPartialPublic := func(t *testing.T, c *cache.Cache) {
		t.Helper()
		ctx := context.Background()
		if err := c.PutBlock(ctx, bucket, key, etag, 4, 0, []byte("AAAA"), 0); err != nil {
			t.Fatalf("PutBlock: %v", err)
		}
		meta := &cache.CachedObjectMeta{
			Bucket:        bucket,
			Key:           key,
			ETag:          etag,
			ACL:           "public-read",
			ContentType:   "application/octet-stream",
			ContentLength: int64(len(privateBody)),
			StatusCode:    http.StatusOK,
			BlockSize:     4,
		}
		if wrote, err := c.PutMetaIfVersion(ctx, bucket, key, meta, 60, cache.VersionAny); err != nil || !wrote {
			t.Fatalf("PutMetaIfVersion: wrote=%v err=%v", wrote, err)
		}
	}

	writeRange := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", etag)
		w.Header().Set("Content-Type", "application/octet-stream")
		ranges, err := parseRangeHeader(r.Header.Get("Range"), int64(len(privateBody)))
		if err == nil && len(ranges) == 1 {
			part := privateBody[ranges[0].start : ranges[0].end+1]
			w.Header().Set("Content-Range", "bytes "+strconv.FormatInt(ranges[0].start, 10)+"-"+strconv.FormatInt(ranges[0].end, 10)+"/"+strconv.Itoa(len(privateBody)))
			w.Header().Set("Content-Length", strconv.Itoa(len(part)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte(part))
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(privateBody)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(privateBody))
	}

	for _, tc := range []struct {
		name        string
		rangeHeader string
		wantAuth    string
	}{
		// Single-block range exercises serveAssembledRange -> fetchOneBlockForAssembly.
		{"auth_leader_anon_concurrent_assembled_range", "bytes=4-7", "BBBB"},
		// Multi-block range (> BlockSize) exercises ensureBlocksCached -> fetchOneBlock.
		{"auth_leader_anon_concurrent_multi_block_range", "bytes=4-11", "BBBBCCCC"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			signedStarted := make(chan struct{})
			var signedStartedOnce sync.Once
			releaseSigned := make(chan struct{})
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(releaseSigned) }) }

			var signedCalls, unsignedCalls atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") == "" {
					unsignedCalls.Add(1)
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusForbidden)
					_, _ = w.Write([]byte("<Error><Code>AccessDenied</Code></Error>"))
					return
				}
				signedCalls.Add(1)
				signedStartedOnce.Do(func() { close(signedStarted) })
				select {
				case <-releaseSigned:
				case <-r.Context().Done():
					return
				}
				writeRange(w, r)
			}))
			t.Cleanup(func() {
				release()
				upstream.Close()
			})

			cfg := config.NewDefault()
			cfg.Cache.BlockSize = 4
			svc, c, derivedKeys, authzCache := newTransparentRevalService(t, upstream.URL, proxyAK, proxySK, cfg)
			t.Cleanup(release) // LIFO: runs before svc.Stop() and upstream.Close().
			seedClientAuth(t, derivedKeys, authzCache)
			seedPartialPublic(t, c)

			// 1. Start an authenticated request that initiates a signed block fetch and pauses at upstream.
			authDone := make(chan handlerResult, 1)
			authReq := newSignedRangeReq(t, upstream.URL, tc.rangeHeader)
			go func() {
				w := httptest.NewRecorder()
				err := svc.HandleGetObject(w, authReq)
				authDone <- handlerResult{code: w.Code, body: w.Body.String(), err: err}
			}()

			select {
			case <-signedStarted:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for signed block fetch to start")
			}

			// 2. While the signed fetch is in flight in Service.blockFetches, issue an anonymous read
			// for the exact same missing block(s). It must NOT join the signed fetch.
			anonDone := make(chan handlerResult, 1)
			go func() {
				req := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
				req.Header.Set("Range", tc.rangeHeader)
				w := httptest.NewRecorder()
				err := svc.HandleGetObject(w, req)
				anonDone <- handlerResult{code: w.Code, body: w.Body.String(), err: err}
			}()

			var anonRes handlerResult
			select {
			case anonRes = <-anonDone:
				// Expected: anonymous request resolved via its own unsigned upstream check
				// without waiting for the in-flight signed fetch.
			case <-time.After(500 * time.Millisecond):
				// If a regression caused anonymous to join the signed fetch, unblock so
				// the test reports the disclosure failure instead of timing out.
				release()
				select {
				case anonRes = <-anonDone:
				case <-time.After(5 * time.Second):
					t.Fatal("timed out waiting for anonymous block range GET")
				}
			}

			release()
			var authRes handlerResult
			select {
			case authRes = <-authDone:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for authenticated block range GET")
			}

			if anonRes.err != nil {
				t.Fatalf("anonymous Range GET error: %v", anonRes.err)
			}
			if anonRes.code != http.StatusForbidden {
				t.Errorf("anonymous Range GET status = %d, want 403 (body=%q)", anonRes.code, anonRes.body)
			}
			if strings.Contains(anonRes.body, "BBBB") || strings.Contains(anonRes.body, "CCCC") {
				t.Errorf("anonymous Range GET disclosed private block bytes: %q", anonRes.body)
			}
			if got := unsignedCalls.Load(); got == 0 {
				t.Errorf("anonymous Range GET made 0 unsigned upstream calls (joined signed fetch)")
			}

			if authRes.err != nil {
				t.Fatalf("authenticated Range GET error: %v", authRes.err)
			}
			if authRes.code != http.StatusPartialContent || authRes.body != tc.wantAuth {
				t.Errorf("authenticated Range GET = (%d, %q), want (206, %q)", authRes.code, authRes.body, tc.wantAuth)
			}
			if got := signedCalls.Load(); got == 0 {
				t.Errorf("authenticated Range GET made 0 signed upstream calls")
			}

			// The anonymous 403 must also invalidate the stale public-read metadata so a
			// subsequent anonymous read for previously cached block 0 is denied.
			if _, found, _ := c.GetMeta(context.Background(), bucket, key); found {
				t.Error("expected stale public-read block-mode metadata to be invalidated after anonymous 403")
			}
			followReq := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
			followReq.Header.Set("Range", "bytes=0-3")
			followW := httptest.NewRecorder()
			if err := svc.HandleGetObject(followW, followReq); err != nil {
				t.Fatalf("follow-up anonymous Range GET error: %v", err)
			}
			if followW.Code != http.StatusForbidden || strings.Contains(followW.Body.String(), "AAAA") {
				t.Errorf("follow-up anonymous Range GET = (%d, %q), want 403 without cached block bytes", followW.Code, followW.Body.String())
			}
		})
	}

	t.Run("anon_leader_auth_concurrent_isolated", func(t *testing.T) {
		anonStarted := make(chan struct{})
		var anonStartedOnce sync.Once
		releaseAnon := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseAnon) }) }

		var signedCalls, unsignedCalls atomic.Int32
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") == "" {
				unsignedCalls.Add(1)
				anonStartedOnce.Do(func() { close(anonStarted) })
				select {
				case <-releaseAnon:
				case <-r.Context().Done():
					return
				}
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte("<Error><Code>AccessDenied</Code></Error>"))
				return
			}
			signedCalls.Add(1)
			writeRange(w, r)
		}))
		t.Cleanup(func() {
			release()
			upstream.Close()
		})

		cfg := config.NewDefault()
		cfg.Cache.BlockSize = 4
		svc, c, derivedKeys, authzCache := newTransparentRevalService(t, upstream.URL, proxyAK, proxySK, cfg)
		t.Cleanup(release)
		seedClientAuth(t, derivedKeys, authzCache)
		seedPartialPublic(t, c)

		// 1. Anonymous caller starts missing-block fetch and pauses at upstream.
		anonDone := make(chan handlerResult, 1)
		go func() {
			req := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
			req.Header.Set("Range", "bytes=4-7")
			w := httptest.NewRecorder()
			err := svc.HandleGetObject(w, req)
			anonDone <- handlerResult{code: w.Code, body: w.Body.String(), err: err}
		}()

		select {
		case <-anonStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for anonymous block fetch to start")
		}

		// 2. Authenticated caller arrives concurrently and must NOT join the anonymous fetch.
		authDone := make(chan handlerResult, 1)
		authReq := newSignedRangeReq(t, upstream.URL, "bytes=4-7")
		go func() {
			w := httptest.NewRecorder()
			err := svc.HandleGetObject(w, authReq)
			authDone <- handlerResult{code: w.Code, body: w.Body.String(), err: err}
		}()

		var authRes handlerResult
		authCompletedBeforeAnonReleased := false
		select {
		case authRes = <-authDone:
			authCompletedBeforeAnonReleased = true
		case <-time.After(500 * time.Millisecond):
			release()
			select {
			case authRes = <-authDone:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for authenticated block range GET")
			}
		}

		release()
		var anonRes handlerResult
		select {
		case anonRes = <-anonDone:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for anonymous block range GET")
		}

		if !authCompletedBeforeAnonReleased {
			t.Errorf("authenticated Range GET blocked on in-flight anonymous block fetch")
		}

		if authRes.err != nil || authRes.code != http.StatusPartialContent || authRes.body != "BBBB" {
			t.Errorf("authenticated Range GET = (%d, %q, err=%v), want (206, BBBB, nil)", authRes.code, authRes.body, authRes.err)
		}
		if signedCalls.Load() != 1 {
			t.Errorf("signedCalls = %d, want 1", signedCalls.Load())
		}
		if anonRes.err != nil || anonRes.code != http.StatusForbidden || strings.Contains(anonRes.body, "BBBB") {
			t.Errorf("anonymous Range GET = (%d, %q, err=%v), want (403, no private body, nil)", anonRes.code, anonRes.body, anonRes.err)
		}
		if unsignedCalls.Load() == 0 {
			t.Errorf("unsignedCalls = 0, want >= 1")
		}
	})

	t.Run("two_anonymous_callers_coalesce_unsigned", func(t *testing.T) {
		anonStarted := make(chan struct{})
		var anonStartedOnce sync.Once
		releaseAnon := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseAnon) }) }

		var signedCalls, unsignedCalls atomic.Int32
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "" {
				signedCalls.Add(1)
			} else {
				unsignedCalls.Add(1)
			}
			anonStartedOnce.Do(func() { close(anonStarted) })
			select {
			case <-releaseAnon:
			case <-r.Context().Done():
				return
			}
			writeRange(w, r)
		}))
		t.Cleanup(func() {
			release()
			upstream.Close()
		})

		cfg := config.NewDefault()
		cfg.Cache.BlockSize = 4
		svc, c, _, _ := newTransparentRevalService(t, upstream.URL, proxyAK, proxySK, cfg)
		t.Cleanup(release)
		seedPartialPublic(t, c)

		firstDone := make(chan handlerResult, 1)
		go func() {
			req := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
			req.Header.Set("Range", "bytes=4-7")
			w := httptest.NewRecorder()
			err := svc.HandleGetObject(w, req)
			firstDone <- handlerResult{code: w.Code, body: w.Body.String(), err: err}
		}()

		select {
		case <-anonStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for first anonymous block fetch")
		}

		// Launch second anonymous caller and wait until it has registered as a consumer
		// on the shared anonymous blockFetchState before releasing upstream.
		secondDone := make(chan handlerResult, 1)
		go func() {
			req := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
			req.Header.Set("Range", "bytes=4-7")
			w := httptest.NewRecorder()
			err := svc.HandleGetObject(w, req)
			secondDone <- handlerResult{code: w.Code, body: w.Body.String(), err: err}
		}()

		anonKey := blockFetchKey(cache.MakeBlockKey(bucket, key, etag, 4, 1), true)
		deadline := time.After(2 * time.Second)
		for {
			svc.blockFetchMu.Lock()
			st := svc.blockFetches[anonKey]
			consumers := 0
			if st != nil {
				st.mu.Lock()
				consumers = st.consumers
				st.mu.Unlock()
			}
			svc.blockFetchMu.Unlock()
			if consumers >= 2 {
				break
			}
			select {
			case <-deadline:
				t.Fatalf("timed out waiting for second anonymous caller to coalesce on %q (consumers=%d)", anonKey, consumers)
			case <-time.After(time.Millisecond):
			}
		}

		release()
		firstRes := <-firstDone
		secondRes := <-secondDone

		if firstRes.err != nil || firstRes.code != http.StatusPartialContent || firstRes.body != "BBBB" {
			t.Errorf("first anonymous Range GET = (%d, %q, err=%v), want (206, BBBB, nil)", firstRes.code, firstRes.body, firstRes.err)
		}
		if secondRes.err != nil || secondRes.code != http.StatusPartialContent || secondRes.body != "BBBB" {
			t.Errorf("second anonymous Range GET = (%d, %q, err=%v), want (206, BBBB, nil)", secondRes.code, secondRes.body, secondRes.err)
		}
		if got := signedCalls.Load(); got != 0 {
			t.Errorf("signedCalls = %d, want 0", got)
		}
		if got := unsignedCalls.Load(); got != 1 {
			t.Errorf("unsignedCalls = %d, want 1 (two anonymous callers should coalesce)", got)
		}
	})
}

type cancelOnWriteRecorder struct {
	*httptest.ResponseRecorder
	cancel context.CancelFunc
	once   sync.Once
}

func (w *cancelOnWriteRecorder) Write(p []byte) (int, error) {
	w.once.Do(w.cancel)
	return w.ResponseRecorder.Write(p)
}

func TestAnonymousColdMiss_CanceledAndRangeBackgroundWarmStayUnsigned(t *testing.T) {
	const (
		bucket  = "public-cold-bucket"
		body    = "public-cold-object-payload"
		etag    = `"cold-v1"`
		proxyAK = "tid_tag_proxy_key"
		proxySK = "tsec_tag_proxy_secret"
	)

	t.Run("canceled_anonymous_full_get_warms_unsigned", func(t *testing.T) {
		const key = "canceled-cold.txt"
		var signedCalls, unsignedCalls atomic.Int32
		releaseFirst := make(chan struct{})

		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "" {
				signedCalls.Add(1)
			} else {
				unsignedCalls.Add(1)
			}
			call := unsignedCalls.Load() + signedCalls.Load()
			w.Header().Set("ETag", etag)
			w.Header().Set("Content-Type", "text/plain")
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.WriteHeader(http.StatusOK)
			if call == 1 {
				// Deliver first chunk so the client cancels mid-stream before the inline
				// cache write can finish, triggering fetchAndBroadcast's detached warm.
				_, _ = w.Write([]byte(body[:6]))
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				select {
				case <-r.Context().Done():
				case <-releaseFirst:
				}
				return
			}
			_, _ = w.Write([]byte(body))
		}))
		defer upstream.Close()
		defer close(releaseFirst)

		svc, c, _, _ := newTransparentRevalService(t, upstream.URL, proxyAK, proxySK, nil)

		reqCtx, cancel := context.WithCancel(context.Background())
		defer cancel()
		req := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil).WithContext(reqCtx)
		w := &cancelOnWriteRecorder{ResponseRecorder: httptest.NewRecorder(), cancel: cancel}

		_ = svc.HandleGetObject(w, req)

		deadline := time.After(2 * time.Second)
		for {
			meta, found, _ := c.GetMeta(context.Background(), bucket, key)
			if found && meta.ETag == etag {
				if !meta.IsPublicRead() {
					t.Fatalf("warmed cold entry ACL = %q, want public-read", meta.ACL)
				}
				break
			}
			select {
			case <-deadline:
				t.Fatalf("timed out waiting for unsigned background warm after canceled anonymous miss (unsignedCalls=%d, signedCalls=%d)", unsignedCalls.Load(), signedCalls.Load())
			case <-time.After(10 * time.Millisecond):
			}
		}
		if got := signedCalls.Load(); got != 0 {
			t.Errorf("canceled anonymous miss/warm made %d signed call(s), want 0", got)
		}
		if got := unsignedCalls.Load(); got < 2 {
			t.Errorf("expected at least 2 unsigned upstream calls (initial + warm), got %d", got)
		}
	})

	t.Run("cold_anonymous_range_get_warms_unsigned", func(t *testing.T) {
		const key = "range-cold.txt"
		var signedCalls, unsignedCalls atomic.Int32

		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "" {
				signedCalls.Add(1)
			} else {
				unsignedCalls.Add(1)
			}
			w.Header().Set("ETag", etag)
			w.Header().Set("Content-Type", "text/plain")
			if rng := r.Header.Get("Range"); rng == "bytes=0-5" {
				w.Header().Set("Content-Range", "bytes 0-5/"+strconv.Itoa(len(body)))
				w.Header().Set("Content-Length", "6")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write([]byte(body[:6]))
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(body))
		}))
		defer upstream.Close()

		svc, c, _, _ := newTransparentRevalService(t, upstream.URL, proxyAK, proxySK, nil)

		req := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
		req.Header.Set("Range", "bytes=0-5")
		w := httptest.NewRecorder()
		if err := svc.HandleGetObject(w, req); err != nil {
			t.Fatalf("cold anonymous Range GET: %v", err)
		}
		if w.Code != http.StatusPartialContent || w.Body.String() != body[:6] {
			t.Fatalf("cold anonymous Range GET = (%d, %q), want (206, %q)", w.Code, w.Body.String(), body[:6])
		}

		deadline := time.After(2 * time.Second)
		for {
			meta, found, _ := c.GetMeta(context.Background(), bucket, key)
			if found && meta.ETag == etag {
				if !meta.IsPublicRead() {
					t.Fatalf("warmed range entry ACL = %q, want public-read", meta.ACL)
				}
				break
			}
			select {
			case <-deadline:
				t.Fatalf("timed out waiting for unsigned background warm after cold anonymous range miss (unsignedCalls=%d, signedCalls=%d)", unsignedCalls.Load(), signedCalls.Load())
			case <-time.After(10 * time.Millisecond):
			}
		}
		if got := signedCalls.Load(); got != 0 {
			t.Errorf("cold anonymous range miss/warm made %d signed call(s), want 0", got)
		}
		if got := unsignedCalls.Load(); got < 2 {
			t.Errorf("expected at least 2 unsigned upstream calls (range + warm), got %d", got)
		}
	})
}

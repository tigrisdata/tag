package proxy

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	cacheclient "github.com/tigrisdata/ocache/client"
	"github.com/tigrisdata/tag/auth"
	"github.com/tigrisdata/tag/cache"
	"github.com/tigrisdata/tag/config"
)

func waitForCachedMeta(t *testing.T, c *cache.Cache, bucket, key string, timeout time.Duration) *cache.CachedObjectMeta {
	t.Helper()
	deadline := time.After(timeout)
	for {
		if meta, found, err := c.GetMeta(context.Background(), bucket, key); err == nil && found && meta != nil {
			return meta
		}
		select {
		case <-time.After(5 * time.Millisecond):
		case <-deadline:
			t.Fatalf("timed out waiting for cached metadata for %s/%s", bucket, key)
			return nil
		}
	}
}

func newSigV2TransparentTestService(t *testing.T, upstreamURL string, cfg *config.Config) (*Service, *cache.Cache) {
	t.Helper()
	const (
		proxyAccessKey = "tid_tag_proxy"
		proxySecretKey = "tsec_tag_proxy_secret"
	)

	proxySigner := auth.NewProxySigner(proxyAccessKey, proxySecretKey)
	derivedKeys := auth.NewDerivedKeyStore(time.Hour)
	keyUnwrapper, err := auth.NewKeyUnwrapper(proxySecretKey)
	if err != nil {
		t.Fatalf("NewKeyUnwrapper: %v", err)
	}
	localAuth := &LocalAuthConfig{
		DerivedKeyStore: derivedKeys,
		Validator:       auth.NewRequestValidator(derivedKeys),
		KeyUnwrapper:    keyUnwrapper,
		AuthzCache:      auth.NewAuthzCache(10 * time.Minute),
	}
	fwd := NewForwarder(nil, upstreamURL, "auto", 10, proxySigner, localAuth)
	memCache := cacheclient.NewMemoryCache()
	c := cache.NewCacheWithClient(memCache, &cfg.Cache)
	svc := NewService(fwd, c, cfg)
	t.Cleanup(func() { svc.Stop() })
	return svc, c
}

func TestHasNoAuthCredentials(t *testing.T) {
	tests := []struct {
		name     string
		rawURL   string
		headers  http.Header
		wantAnon bool
	}{
		{
			name:     "plain anonymous request",
			rawURL:   "/bucket/key",
			wantAnon: true,
		},
		{
			name:     "anonymous with non-auth query params",
			rawURL:   "/bucket/key?x-id=GetObject&foo=bar",
			wantAnon: true,
		},
		{
			name:     "anonymous with stray non-credential presign leftovers",
			rawURL:   "/bucket/key?X-Amz-Expires=60&X-Amz-Date=20260101T000000Z&Expires=9999999999",
			wantAnon: true,
		},
		{
			name:     "SigV4 Authorization header",
			rawURL:   "/bucket/key",
			headers:  http.Header{"Authorization": {"AWS4-HMAC-SHA256 Credential=AKID/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=deadbeef"}},
			wantAnon: false,
		},
		{
			name:     "SigV2 Authorization header",
			rawURL:   "/bucket/key",
			headers:  http.Header{"Authorization": {"AWS tid_owner:validSigV2"}},
			wantAnon: false,
		},
		{
			name:     "multi-value Authorization header with empty first line",
			rawURL:   "/bucket/key",
			headers:  http.Header{"Authorization": {"", "AWS tid_owner:validSigV2"}},
			wantAnon: false,
		},
		{
			name:     "X-Amz-Security-Token header without Authorization",
			rawURL:   "/bucket/key",
			headers:  http.Header{"X-Amz-Security-Token": {"session-token"}},
			wantAnon: false,
		},
		{
			name:     "SigV4 presigned query",
			rawURL:   "/bucket/key?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKID%2F20260101%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20260101T000000Z&X-Amz-Expires=300&X-Amz-SignedHeaders=host&X-Amz-Signature=deadbeef",
			wantAnon: false,
		},
		{
			name:     "SigV4 signature only",
			rawURL:   "/bucket/key?X-Amz-Signature=deadbeef",
			wantAnon: false,
		},
		{
			name:     "SigV4 security token only",
			rawURL:   "/bucket/key?X-Amz-Security-Token=tok",
			wantAnon: false,
		},
		{
			name:     "SigV4 duplicate empty-first credential",
			rawURL:   "/bucket/key?X-Amz-Credential=&X-Amz-Credential=AKID%2F20260101%2Fus-east-1%2Fs3%2Faws4_request",
			wantAnon: false,
		},
		{
			name:     "SigV4 lowercase credential",
			rawURL:   "/bucket/key?x-amz-credential=AKID%2F20260101%2Fus-east-1%2Fs3%2Faws4_request",
			wantAnon: false,
		},
		{
			name:     "SigV2 presigned query",
			rawURL:   "/bucket/key?AWSAccessKeyId=tid_owner&Signature=validSigV2&Expires=9999999999",
			wantAnon: false,
		},
		{
			name:     "SigV2 AWSAccessKeyId only",
			rawURL:   "/bucket/key?AWSAccessKeyId=tid_owner",
			wantAnon: false,
		},
		{
			name:     "SigV2 Signature only",
			rawURL:   "/bucket/key?Signature=validSigV2",
			wantAnon: false,
		},
		{
			name:     "SigV2 SecurityToken query",
			rawURL:   "/bucket/key?SecurityToken=tok",
			wantAnon: false,
		},
		{
			name:     "SigV2 lowercase query params",
			rawURL:   "/bucket/key?awsaccesskeyid=tid_owner&signature=validSigV2&expires=9999999999",
			wantAnon: false,
		},
		{
			name:     "SigV2 percent-encoded query key",
			rawURL:   "/bucket/key?%41WSAccessKeyId=tid_owner&Signature=validSigV2&Expires=9999999999",
			wantAnon: false,
		},
		{
			name:     "SigV2 duplicate empty-first AWSAccessKeyId",
			rawURL:   "/bucket/key?AWSAccessKeyId=&AWSAccessKeyId=tid_owner",
			wantAnon: false,
		},
		{
			name:     "malformed semicolon-separated query fails closed",
			rawURL:   "/bucket/key?AWSAccessKeyId=tid_owner;Signature=validSigV2;Expires=9999999999",
			wantAnon: false,
		},
		{
			name:     "malformed percent escape in query fails closed",
			rawURL:   "/bucket/key?foo=%ZZ&AWSAccessKeyId=tid_owner",
			wantAnon: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			path, rawQuery, _ := strings.Cut(tt.rawURL, "?")
			req.URL = &url.URL{Path: path, RawQuery: rawQuery}
			for k, vals := range tt.headers {
				req.Header[k] = append([]string(nil), vals...)
			}

			if got := hasNoAuthCredentials(req); got != tt.wantAnon {
				t.Errorf("hasNoAuthCredentials(%q) = %v, want %v", tt.rawURL, got, tt.wantAnon)
			}
		})
	}
}

func TestSigV2PresignedGet_DoesNotExposePrivateObjectToAnonymous(t *testing.T) {
	const (
		privateBucket = "private-bucket"
		publicBucket  = "public-bucket"
		secretPayload = "PRIVATE-SIGV2-OBJECT-PAYLOAD"
		publicPayload = "PUBLIC-BUCKET-OBJECT-PAYLOAD"
	)

	serveObject := func(w http.ResponseWriter, r *http.Request, payload, etag string) {
		w.Header().Set("ETag", etag)
		w.Header().Set("Content-Type", "text/plain")
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.WriteHeader(http.StatusOK)
			return
		}
		if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
			parts := strings.SplitN(strings.TrimPrefix(rng, "bytes="), "-", 2)
			start, _ := strconv.Atoi(parts[0])
			end, _ := strconv.Atoi(parts[1])
			if end >= len(payload) {
				end = len(payload) - 1
			}
			slice := payload[start : end+1]
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
			w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte(slice))
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(payload))
	}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bucket, _ := ParseBucketKey(r)
		q := r.URL.Query()
		isValidSigV2 := q.Get("AWSAccessKeyId") == "tid_owner" && q.Get("Signature") == "validSigV2" && q.Get("Expires") != ""
		hasSigV2Params := q.Has("AWSAccessKeyId") || q.Has("Signature")
		isProxySigned := strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=tid_tag_proxy/")

		if bucket == publicBucket {
			// Even on a public bucket, an invalid/expired SigV2 presigned URL is rejected by S3.
			if hasSigV2Params && !isValidSigV2 {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte("<Error><Code>AccessDenied</Code></Error>"))
				return
			}
			serveObject(w, r, publicPayload, `"pub-v1"`)
			return
		}

		if isValidSigV2 || isProxySigned {
			serveObject(w, r, secretPayload, `"priv-sigv2-v1"`)
			return
		}
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte("<Error><Code>AccessDenied</Code></Error>"))
	}))
	defer upstream.Close()

	t.Run("full GET 200", func(t *testing.T) {
		cfg := config.NewDefault()
		svc, c := newSigV2TransparentTestService(t, upstream.URL, cfg)

		sigV2Req := httptest.NewRequest(http.MethodGet, "/"+privateBucket+"/secret.txt?AWSAccessKeyId=tid_owner&Signature=validSigV2&Expires=9999999999", nil)
		sigV2Rec := httptest.NewRecorder()
		if err := svc.HandleGetObject(sigV2Rec, sigV2Req); err != nil {
			t.Fatalf("SigV2 presigned GET failed: %v", err)
		}
		if sigV2Rec.Code != http.StatusOK || sigV2Rec.Body.String() != secretPayload {
			t.Fatalf("SigV2 presigned GET = %d %q, want 200 %q", sigV2Rec.Code, sigV2Rec.Body.String(), secretPayload)
		}
		if gotACL := sigV2Rec.Header().Get("X-Amz-Acl"); gotACL != "" {
			t.Errorf("SigV2 presigned GET leaked synthetic X-Amz-Acl=%q", gotACL)
		}

		meta := waitForCachedMeta(t, c, privateBucket, "secret.txt", 2*time.Second)
		if meta.IsPublicRead() {
			t.Errorf("cached metadata for SigV2-fetched private object was marked public-read (ACL=%q)", meta.ACL)
		}

		// Anonymous GET must not read the cached private object.
		anonGet := httptest.NewRequest(http.MethodGet, "/"+privateBucket+"/secret.txt", nil)
		anonGetRec := httptest.NewRecorder()
		if err := svc.HandleGetObject(anonGetRec, anonGet); err != nil {
			t.Fatalf("anonymous GET failed: %v", err)
		}
		if anonGetRec.Code != http.StatusForbidden || bytes.Contains(anonGetRec.Body.Bytes(), []byte(secretPayload)) {
			t.Errorf("unauthenticated GET got status=%d x-cache=%q body=%q, want 403 without private payload",
				anonGetRec.Code, anonGetRec.Header().Get(XCacheHeader), anonGetRec.Body.String())
		}

		// Anonymous HEAD must also miss cache and receive 403.
		anonHead := httptest.NewRequest(http.MethodHead, "/"+privateBucket+"/secret.txt", nil)
		anonHeadRec := httptest.NewRecorder()
		if err := svc.HandleHeadObject(anonHeadRec, anonHead); err != nil {
			t.Fatalf("anonymous HEAD failed: %v", err)
		}
		if anonHeadRec.Code != http.StatusForbidden {
			t.Errorf("unauthenticated HEAD got status=%d x-cache=%q, want 403",
				anonHeadRec.Code, anonHeadRec.Header().Get(XCacheHeader))
		}
	})

	t.Run("block-mode range GET 206", func(t *testing.T) {
		cfg := config.NewDefault()
		cfg.Cache.SetBlockCachingEnabled(true)
		cfg.Cache.BlockSize = 8
		svc, c := newSigV2TransparentTestService(t, upstream.URL, cfg)

		sigV2Range := httptest.NewRequest(http.MethodGet, "/"+privateBucket+"/big.bin?AWSAccessKeyId=tid_owner&Signature=validSigV2&Expires=9999999999", nil)
		sigV2Range.Header.Set("Range", "bytes=0-7")
		sigV2Rec := httptest.NewRecorder()
		if err := svc.HandleGetObject(sigV2Rec, sigV2Range); err != nil {
			t.Fatalf("SigV2 presigned Range GET failed: %v", err)
		}
		if sigV2Rec.Code != http.StatusPartialContent || sigV2Rec.Body.String() != secretPayload[:8] {
			t.Fatalf("SigV2 presigned Range GET = %d %q, want 206 %q", sigV2Rec.Code, sigV2Rec.Body.String(), secretPayload[:8])
		}

		meta := waitForCachedMeta(t, c, privateBucket, "big.bin", 2*time.Second)
		if meta.BlockSize != 8 {
			t.Fatalf("cached meta BlockSize = %d, want 8 (block-mode entry)", meta.BlockSize)
		}
		if meta.IsPublicRead() {
			t.Errorf("block-mode metadata for SigV2-fetched private object was marked public-read (ACL=%q)", meta.ACL)
		}

		// Anonymous Range GET must not read private blocks from cache.
		anonRange := httptest.NewRequest(http.MethodGet, "/"+privateBucket+"/big.bin", nil)
		anonRange.Header.Set("Range", "bytes=0-7")
		anonRangeRec := httptest.NewRecorder()
		if err := svc.HandleGetObject(anonRangeRec, anonRange); err != nil {
			t.Fatalf("anonymous Range GET failed: %v", err)
		}
		if anonRangeRec.Code != http.StatusForbidden || bytes.Contains(anonRangeRec.Body.Bytes(), []byte(secretPayload[:8])) {
			t.Errorf("unauthenticated Range GET got status=%d x-cache=%q body=%q, want 403",
				anonRangeRec.Code, anonRangeRec.Header().Get(XCacheHeader), anonRangeRec.Body.String())
		}

		// Anonymous full GET must also receive 403.
		anonFull := httptest.NewRequest(http.MethodGet, "/"+privateBucket+"/big.bin", nil)
		anonFullRec := httptest.NewRecorder()
		if err := svc.HandleGetObject(anonFullRec, anonFull); err != nil {
			t.Fatalf("anonymous full GET failed: %v", err)
		}
		if anonFullRec.Code != http.StatusForbidden || bytes.Contains(anonFullRec.Body.Bytes(), []byte(secretPayload)) {
			t.Errorf("unauthenticated full GET got status=%d x-cache=%q body=%q, want 403",
				anonFullRec.Code, anonFullRec.Header().Get(XCacheHeader), anonFullRec.Body.String())
		}
	})

	t.Run("sub-block range GET 206 background warm", func(t *testing.T) {
		cfg := config.NewDefault()
		cfg.Cache.SetBlockCachingEnabled(false)
		svc, c := newSigV2TransparentTestService(t, upstream.URL, cfg)

		sigV2Range := httptest.NewRequest(http.MethodGet, "/"+privateBucket+"/small.bin?AWSAccessKeyId=tid_owner&Signature=validSigV2&Expires=9999999999", nil)
		sigV2Range.Header.Set("Range", "bytes=0-7")
		sigV2Rec := httptest.NewRecorder()
		if err := svc.HandleGetObject(sigV2Rec, sigV2Range); err != nil {
			t.Fatalf("SigV2 presigned Range GET failed: %v", err)
		}
		if sigV2Rec.Code != http.StatusPartialContent {
			t.Fatalf("SigV2 presigned Range GET status = %d, want 206", sigV2Rec.Code)
		}

		meta := waitForCachedMeta(t, c, privateBucket, "small.bin", 2*time.Second)
		if meta.IsPublicRead() {
			t.Errorf("background-warmed metadata for SigV2-fetched private object was marked public-read (ACL=%q)", meta.ACL)
		}

		anonGet := httptest.NewRequest(http.MethodGet, "/"+privateBucket+"/small.bin", nil)
		anonGetRec := httptest.NewRecorder()
		if err := svc.HandleGetObject(anonGetRec, anonGet); err != nil {
			t.Fatalf("anonymous GET failed: %v", err)
		}
		if anonGetRec.Code != http.StatusForbidden || bytes.Contains(anonGetRec.Body.Bytes(), []byte(secretPayload)) {
			t.Errorf("unauthenticated GET got status=%d x-cache=%q body=%q, want 403",
				anonGetRec.Code, anonGetRec.Header().Get(XCacheHeader), anonGetRec.Body.String())
		}
	})

	t.Run("public object anonymous caching and invalid SigV2 rejection", func(t *testing.T) {
		cfg := config.NewDefault()
		svc, c := newSigV2TransparentTestService(t, upstream.URL, cfg)

		// Control: genuine anonymous GET caches public-read and serves subsequent anonymous hits.
		anon1 := httptest.NewRequest(http.MethodGet, "/"+publicBucket+"/open.txt", nil)
		rec1 := httptest.NewRecorder()
		if err := svc.HandleGetObject(rec1, anon1); err != nil {
			t.Fatalf("anonymous public GET failed: %v", err)
		}
		if rec1.Code != http.StatusOK || rec1.Body.String() != publicPayload {
			t.Fatalf("anonymous public GET = %d %q, want 200 %q", rec1.Code, rec1.Body.String(), publicPayload)
		}
		meta := waitForCachedMeta(t, c, publicBucket, "open.txt", 2*time.Second)
		if !meta.IsPublicRead() {
			t.Fatalf("genuine anonymous public GET was not cached public-read (ACL=%q)", meta.ACL)
		}

		anon2 := httptest.NewRequest(http.MethodGet, "/"+publicBucket+"/open.txt", nil)
		rec2 := httptest.NewRecorder()
		if err := svc.HandleGetObject(rec2, anon2); err != nil {
			t.Fatalf("second anonymous public GET failed: %v", err)
		}
		if rec2.Code != http.StatusOK || rec2.Header().Get(XCacheHeader) != XCacheHit {
			t.Errorf("second anonymous public GET = %d X-Cache=%q, want 200 HIT", rec2.Code, rec2.Header().Get(XCacheHeader))
		}

		// Expired/invalid SigV2 presigned GET and HEAD must not bypass upstream validation via the public-read cache.
		badSigV2Get := httptest.NewRequest(http.MethodGet, "/"+publicBucket+"/open.txt?AWSAccessKeyId=tid_owner&Signature=expiredSig&Expires=1", nil)
		badGetRec := httptest.NewRecorder()
		if err := svc.HandleGetObject(badGetRec, badSigV2Get); err != nil {
			t.Fatalf("invalid SigV2 GET failed: %v", err)
		}
		if badGetRec.Code != http.StatusForbidden {
			t.Errorf("invalid SigV2 GET on cached public object = %d X-Cache=%q, want 403", badGetRec.Code, badGetRec.Header().Get(XCacheHeader))
		}

		badSigV2Head := httptest.NewRequest(http.MethodHead, "/"+publicBucket+"/open.txt?AWSAccessKeyId=tid_owner&Signature=expiredSig&Expires=1", nil)
		badHeadRec := httptest.NewRecorder()
		if err := svc.HandleHeadObject(badHeadRec, badSigV2Head); err != nil {
			t.Fatalf("invalid SigV2 HEAD failed: %v", err)
		}
		if badHeadRec.Code != http.StatusForbidden {
			t.Errorf("invalid SigV2 HEAD on cached public object = %d X-Cache=%q, want 403", badHeadRec.Code, badHeadRec.Header().Get(XCacheHeader))
		}
	})
}

func TestBuildTransparentRequest_SigV2PreservesPathStyle(t *testing.T) {
	signer := auth.NewProxySigner("proxy-ak", "proxy-sk")
	fwd := &transparentForwarder{
		baseForwarder:    newBaseForwarder("https://t3.storage.dev", "auto", 10),
		proxySigner:      signer,
		upstreamEndpoint: "https://t3.storage.dev",
	}

	sigV2Req := httptest.NewRequest(http.MethodGet, "/private-bucket/secret.txt?AWSAccessKeyId=tid_owner&Signature=validSigV2&Expires=9999999999", nil)
	fwdSigV2, err := fwd.buildTransparentRequest(context.Background(), sigV2Req)
	if err != nil {
		t.Fatalf("buildTransparentRequest(SigV2): %v", err)
	}
	if fwdSigV2.URL.Host != "t3.storage.dev" || fwdSigV2.URL.Path != "/private-bucket/secret.txt" {
		t.Errorf("SigV2 forwarded to host=%q path=%q, want path-style t3.storage.dev /private-bucket/secret.txt",
			fwdSigV2.URL.Host, fwdSigV2.URL.Path)
	}

	strayAnonReq := httptest.NewRequest(http.MethodGet, "/public-bucket/open.txt?X-Amz-Expires=60&Expires=123", nil)
	fwdAnon, err := fwd.buildTransparentRequest(context.Background(), strayAnonReq)
	if err != nil {
		t.Fatalf("buildTransparentRequest(stray anonymous): %v", err)
	}
	if fwdAnon.URL.Host != "public-bucket.t3.storage.dev" || fwdAnon.URL.Path != "/open.txt" {
		t.Errorf("stray-param anonymous forwarded to host=%q path=%q, want vhost public-bucket.t3.storage.dev /open.txt",
			fwdAnon.URL.Host, fwdAnon.URL.Path)
	}
}

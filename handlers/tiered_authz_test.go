package handlers

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	cacheclient "github.com/tigrisdata/ocache/client"
	"github.com/tigrisdata/tag/auth"
	"github.com/tigrisdata/tag/cache"
	"github.com/tigrisdata/tag/config"
	"github.com/tigrisdata/tag/proxy"
)

type tieredAuthzPerms struct {
	allowRead    bool
	allowWrite   bool
	allowDelete  bool
	writePrefix  string
	deletePrefix string
}

type tieredAuthzPrincipal struct {
	secretKey string
	buckets   map[string]tieredAuthzPerms
}

type tieredAuthzUpstream struct {
	region      string
	proxyAK     string
	proxySecret string

	mu           sync.Mutex
	principals   map[string]tieredAuthzPrincipal
	objects      map[string][]byte
	etags        map[string]string
	proxyDeletes int
	getHits      map[string]int
	onPut        func(path string, r *http.Request)
	server       *httptest.Server
}

func newTieredAuthzUpstream(t *testing.T, region, proxyAK, proxySecret string) *tieredAuthzUpstream {
	t.Helper()
	u := &tieredAuthzUpstream{
		region:      region,
		proxyAK:     proxyAK,
		proxySecret: proxySecret,
		principals:  make(map[string]tieredAuthzPrincipal),
		objects:     make(map[string][]byte),
		etags:       make(map[string]string),
		getHits:     make(map[string]int),
	}
	u.server = httptest.NewServer(http.HandlerFunc(u.serveHTTP))
	t.Cleanup(u.server.Close)
	return u
}

func (u *tieredAuthzUpstream) addPrincipal(ak, sk, bucket string, perms tieredAuthzPerms) {
	u.mu.Lock()
	defer u.mu.Unlock()
	p, ok := u.principals[ak]
	if !ok {
		p = tieredAuthzPrincipal{secretKey: sk, buckets: make(map[string]tieredAuthzPerms)}
	}
	p.buckets[bucket] = perms
	u.principals[ak] = p
}

func (u *tieredAuthzUpstream) setOnPut(fn func(path string, r *http.Request)) {
	u.mu.Lock()
	u.onPut = fn
	u.mu.Unlock()
}

func (u *tieredAuthzUpstream) proxyDeleteCount() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.proxyDeletes
}

func (u *tieredAuthzUpstream) getHitCount(path string) int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.getHits[path]
}

func (u *tieredAuthzUpstream) hasObject(path string) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	_, ok := u.objects[path]
	return ok
}

func (u *tieredAuthzUpstream) wrapSigningKeys(ak, sk, date string) (string, error) {
	hmacSHA256 := func(key, data []byte) []byte {
		h := hmac.New(sha256.New, key)
		h.Write(data)
		return h.Sum(nil)
	}
	kDate := hmacSHA256([]byte("AWS4"+sk), []byte(date))
	kRegion := hmacSHA256(kDate, []byte(u.region))
	kService := hmacSHA256(kRegion, []byte("s3"))
	kSigning := hmacSHA256(kService, []byte("aws4_request"))

	payload, err := json.Marshal([]auth.SigningKeyEntry{{
		Date:       date,
		Region:     u.region,
		SigningKey: hex.EncodeToString(kSigning),
	}})
	if err != nil {
		return "", err
	}
	aesKey := sha256.Sum256([]byte(u.proxySecret))
	block, err := aes.NewCipher(aesKey[:])
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(gcm.Seal(nonce, nonce, payload, []byte(ak))), nil
}

func (u *tieredAuthzUpstream) serveHTTP(w http.ResponseWriter, r *http.Request) {
	authInfo, err := auth.ParseAuthInfo(r)
	if err != nil {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	ak := authInfo.AccessKey
	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	bucket, key, _ := strings.Cut(trimmed, "/")

	if ak == u.proxyAK {
		switch r.Method {
		case http.MethodGet:
			u.mu.Lock()
			body, ok := u.objects[r.URL.Path]
			etag := u.etags[r.URL.Path]
			u.mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("ETag", etag)
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(body)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
		case http.MethodDelete:
			u.mu.Lock()
			u.proxyDeletes++
			delete(u.objects, r.URL.Path)
			delete(u.etags, r.URL.Path)
			u.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
		return
	}

	u.mu.Lock()
	principal, known := u.principals[ak]
	onPut := u.onPut
	u.mu.Unlock()
	if !known {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	perms := principal.buckets[bucket]
	attachKeys := func() {
		if wrapped, err := u.wrapSigningKeys(ak, principal.secretKey, authInfo.Date); err == nil {
			w.Header().Set("X-Tigris-Proxy-Signing-Keys", wrapped)
		}
	}

	switch r.Method {
	case http.MethodGet, http.MethodHead:
		if !perms.allowRead {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		u.mu.Lock()
		u.getHits[r.URL.Path]++
		body, ok := u.objects[r.URL.Path]
		etag := u.etags[r.URL.Path]
		u.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		attachKeys()
		w.Header().Set("ETag", etag)
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(body)))
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = w.Write(body)
		}
	case http.MethodPut:
		if onPut != nil {
			onPut(r.URL.Path, r)
		}
		if !perms.allowWrite || (perms.writePrefix != "" && !strings.HasPrefix(key, perms.writePrefix)) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if r.Header.Get("X-Amz-Content-Sha256") == proxy.StreamingPayloadHash+"-TRAILER" {
			// Reject forged chunk/trailer signatures when forwarded untouched.
			w.WriteHeader(http.StatusForbidden)
			return
		}
		raw, _ := io.ReadAll(r.Body)
		body := raw
		if r.Header.Get("X-Amz-Content-Sha256") == proxy.StreamingUnsignedTrailerHash {
			// Decode simple single-chunk unsigned trailer payload for test verification.
			if idx := bytes.Index(raw, []byte("\r\n")); idx >= 0 {
				rest := raw[idx+2:]
				if end := bytes.Index(rest, []byte("\r\n0\r\n")); end >= 0 {
					body = append([]byte(nil), rest[:end]...)
				}
			}
		}
		ifMatch := strings.TrimSpace(r.Header.Get("If-Match"))
		ifNoneMatch := strings.TrimSpace(r.Header.Get("If-None-Match"))

		u.mu.Lock()
		_, exists := u.objects[r.URL.Path]
		curETag := u.etags[r.URL.Path]
		if ifMatch != "" {
			if !exists {
				u.mu.Unlock()
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if ifMatch != "*" && ifMatch != curETag {
				u.mu.Unlock()
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
		}
		if ifNoneMatch != "" && exists && (ifNoneMatch == "*" || ifNoneMatch == curETag) {
			u.mu.Unlock()
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		}
		sum := md5.Sum(body)
		etag := fmt.Sprintf(`"%x"`, sum)
		u.objects[r.URL.Path] = append([]byte(nil), body...)
		u.etags[r.URL.Path] = etag
		u.mu.Unlock()

		attachKeys()
		w.Header().Set("ETag", etag)
		w.WriteHeader(http.StatusOK)
	case http.MethodDelete:
		if !perms.allowDelete || (perms.deletePrefix != "" && !strings.HasPrefix(key, perms.deletePrefix)) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		u.mu.Lock()
		delete(u.objects, r.URL.Path)
		delete(u.etags, r.URL.Path)
		u.mu.Unlock()
		attachKeys()
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

type tieredAuthzEnv struct {
	t        *testing.T
	region   string
	upstream *tieredAuthzUpstream
	authz    *auth.AuthzCache
	store    *cache.Cache
	router   http.Handler
}

func newTieredAuthzEnv(t *testing.T, threshold int64) *tieredAuthzEnv {
	t.Helper()
	const (
		region  = "us-east-1"
		proxyAK = "tid_proxy_0001"
		proxySK = "tsec_proxy_secret_0001"
	)
	upstream := newTieredAuthzUpstream(t, region, proxyAK, proxySK)
	derivedKeys := auth.NewDerivedKeyStore(auth.DefaultDerivedKeyTTL)
	authzCache := auth.NewAuthzCache(auth.DefaultAuthzCacheTTL)
	unwrapper, err := auth.NewKeyUnwrapper(proxySK)
	if err != nil {
		t.Fatalf("NewKeyUnwrapper: %v", err)
	}
	fwd := proxy.NewForwarder(
		auth.NewCredentialStore(),
		upstream.server.URL,
		region,
		10,
		auth.NewProxySigner(proxyAK, proxySK),
		&proxy.LocalAuthConfig{
			DerivedKeyStore: derivedKeys,
			Validator:       auth.NewRequestValidator(derivedKeys),
			KeyUnwrapper:    unwrapper,
			AuthzCache:      authzCache,
		},
	)
	cfg := config.NewDefault()
	cfg.Mode = config.ModeTiered
	cfg.Cache.SizeThreshold = threshold
	cfg.Cache.SetBlockCachingEnabled(false)
	cfg.Cache.SetLegacyCoordination(false)
	cfg.Upstream.Region = region

	store := cache.NewCacheWithClient(cacheclient.NewMemoryCache(), &cfg.Cache)
	svc := proxy.NewService(fwd, store, cfg)
	t.Cleanup(svc.Stop)
	return &tieredAuthzEnv{
		t:        t,
		region:   region,
		upstream: upstream,
		authz:    authzCache,
		store:    store,
		router:   NewServer(svc, "127.0.0.1", 0, false, 0).Router(),
	}
}

func (e *tieredAuthzEnv) newSignedRequest(method, path string, body []byte, ak, sk string, extra http.Header) *http.Request {
	e.t.Helper()
	var rdr io.Reader
	if body != nil {
		rdr = bytes.NewReader(body)
	}
	req := httptest.NewRequest(method, "http://tag.local"+path, rdr)
	req.Host = "tag.local"
	if method == http.MethodPut {
		req.ContentLength = int64(len(body))
		req.Header.Set("Content-Length", fmt.Sprintf("%d", len(body)))
	}
	for k, vals := range extra {
		for _, v := range vals {
			req.Header.Add(k, v)
		}
	}
	h := sha256.Sum256(body)
	payloadHash := hex.EncodeToString(h[:])
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	if err := v4.NewSigner().SignHTTP(
		req.Context(),
		aws.Credentials{AccessKeyID: ak, SecretAccessKey: sk},
		req,
		payloadHash,
		"s3",
		e.region,
		time.Now().UTC(),
	); err != nil {
		e.t.Fatalf("SignHTTP: %v", err)
	}
	return req
}

func (e *tieredAuthzEnv) doSigned(method, path string, body []byte, ak, sk string, extra http.Header) *httptest.ResponseRecorder {
	e.t.Helper()
	rec := httptest.NewRecorder()
	e.router.ServeHTTP(rec, e.newSignedRequest(method, path, body, ak, sk, extra))
	return rec
}

func (e *tieredAuthzEnv) waitForLocalBody(bucket, key string) {
	e.t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		meta, found, err := e.store.GetMeta(e.t.Context(), bucket, key)
		if err == nil && found && meta != nil && !meta.BodyUpstream {
			return
		}
		select {
		case <-deadline:
			e.t.Fatalf("timed out waiting for %s/%s to re-tier into local cache", bucket, key)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestTieredTransparentAuthzEnforcesMutationsUpstream(t *testing.T) {
	const (
		bucket   = "authz-bucket"
		writerAK = "tid_writer_01"
		writerSK = "tsec_writer_01"
		readerAK = "tid_reader_01"
		readerSK = "tsec_reader_01"
		prefixAK = "tid_prefix_01"
		prefixSK = "tsec_prefix_01"
	)

	t.Run("read_only_client_cannot_mutate_local_or_delete_upstream", func(t *testing.T) {
		env := newTieredAuthzEnv(t, 64)
		env.upstream.addPrincipal(writerAK, writerSK, bucket, tieredAuthzPerms{allowRead: true, allowWrite: true, allowDelete: true})
		env.upstream.addPrincipal(readerAK, readerSK, bucket, tieredAuthzPerms{allowRead: true})

		// Seed both an upstream-tier (>64 B) and a re-tiered local-tier (<=64 B) object.
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/upstream-obj", bytes.Repeat([]byte("U"), 128), writerAK, writerSK, nil); rec.Code != http.StatusOK {
			t.Fatalf("seed upstream-obj = %d, want 200", rec.Code)
		}
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/local-obj", []byte("legit-local"), writerAK, writerSK, nil); rec.Code != http.StatusOK {
			t.Fatalf("seed local-obj = %d, want 200", rec.Code)
		}
		// Prime writer's read grant and trigger re-tier-on-read so local-obj lives in the local tier.
		if rec := env.doSigned(http.MethodGet, "/"+bucket+"/local-obj", nil, writerAK, writerSK, nil); rec.Code != http.StatusOK {
			t.Fatalf("first GET local-obj = %d, want 200", rec.Code)
		}
		if rec := env.doSigned(http.MethodGet, "/"+bucket+"/local-obj", nil, writerAK, writerSK, nil); rec.Code != http.StatusOK {
			t.Fatalf("validated GET local-obj = %d, want 200", rec.Code)
		}
		env.waitForLocalBody(bucket, "local-obj")

		primeReader := func() {
			if rec := env.doSigned(http.MethodGet, "/"+bucket+"/upstream-obj", nil, readerAK, readerSK, nil); rec.Code != http.StatusOK {
				t.Fatalf("reader GET upstream-obj = %d, want 200", rec.Code)
			}
			if !env.authz.IsAuthorized(readerAK, bucket) {
				t.Fatal("expected reader read grant in AuthzCache")
			}
		}

		// 1. Read-only PUT over local-tier object -> 403, local object intact.
		primeReader()
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/local-obj", []byte("poisoned"), readerAK, readerSK, nil); rec.Code != http.StatusForbidden {
			t.Fatalf("read-only PUT /local-obj = %d, want 403", rec.Code)
		}
		if rec := env.doSigned(http.MethodGet, "/"+bucket+"/local-obj", nil, writerAK, writerSK, nil); rec.Code != http.StatusOK || rec.Body.String() != "legit-local" {
			t.Fatalf("GET local-obj after read-only PUT = (%d, %q), want (200, %q)", rec.Code, rec.Body.String(), "legit-local")
		}

		// 2. Read-only DELETE of local-tier object -> 403, local object intact.
		primeReader()
		if rec := env.doSigned(http.MethodDelete, "/"+bucket+"/local-obj", nil, readerAK, readerSK, nil); rec.Code != http.StatusForbidden {
			t.Fatalf("read-only DELETE /local-obj = %d, want 403", rec.Code)
		}
		if rec := env.doSigned(http.MethodGet, "/"+bucket+"/local-obj", nil, writerAK, writerSK, nil); rec.Code != http.StatusOK || rec.Body.String() != "legit-local" {
			t.Fatalf("GET local-obj after read-only DELETE = (%d, %q), want (200, %q)", rec.Code, rec.Body.String(), "legit-local")
		}

		// 3. Read-only cross-tier small PUT over upstream-tier object -> 403, 0 proxy-signed deletes.
		primeReader()
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/upstream-obj", []byte("small"), readerAK, readerSK, nil); rec.Code != http.StatusForbidden {
			t.Fatalf("read-only cross-tier PUT /upstream-obj = %d, want 403", rec.Code)
		}
		if got := env.upstream.proxyDeleteCount(); got != 0 {
			t.Fatalf("proxy-signed upstream DELETEs = %d, want 0", got)
		}
		if !env.upstream.hasObject("/" + bucket + "/upstream-obj") {
			t.Fatal("upstream-obj was removed from upstream")
		}
	})

	t.Run("prefix_scoped_writer_cannot_mutate_or_delete_outside_prefix", func(t *testing.T) {
		env := newTieredAuthzEnv(t, 64)
		env.upstream.addPrincipal(writerAK, writerSK, bucket, tieredAuthzPerms{allowRead: true, allowWrite: true, allowDelete: true})
		env.upstream.addPrincipal(prefixAK, prefixSK, bucket, tieredAuthzPerms{
			allowRead:    true,
			allowWrite:   true,
			allowDelete:  true,
			writePrefix:  "alice/",
			deletePrefix: "alice/",
		})

		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/bob/upstream", bytes.Repeat([]byte("B"), 128), writerAK, writerSK, nil); rec.Code != http.StatusOK {
			t.Fatalf("seed bob/upstream = %d, want 200", rec.Code)
		}
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/bob/local", []byte("bob-secret"), writerAK, writerSK, nil); rec.Code != http.StatusOK {
			t.Fatalf("seed bob/local = %d, want 200", rec.Code)
		}
		if rec := env.doSigned(http.MethodGet, "/"+bucket+"/bob/local", nil, writerAK, writerSK, nil); rec.Code != http.StatusOK {
			t.Fatalf("first GET bob/local = %d, want 200", rec.Code)
		}
		if rec := env.doSigned(http.MethodGet, "/"+bucket+"/bob/local", nil, writerAK, writerSK, nil); rec.Code != http.StatusOK {
			t.Fatalf("second GET bob/local = %d, want 200", rec.Code)
		}
		env.waitForLocalBody(bucket, "bob/local")

		primePrefixReader := func() {
			if rec := env.doSigned(http.MethodGet, "/"+bucket+"/bob/local", nil, prefixAK, prefixSK, nil); rec.Code != http.StatusOK {
				t.Fatalf("prefix GET bob/local = %d, want 200", rec.Code)
			}
			if !env.authz.IsAuthorized(prefixAK, bucket) {
				t.Fatal("expected prefix principal read grant in AuthzCache")
			}
		}

		// Prime bucket-wide read grant AND execute allowed write/delete under alice/*.
		primePrefixReader()
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/alice/ok", []byte("ok"), prefixAK, prefixSK, nil); rec.Code != http.StatusOK {
			t.Fatalf("prefix PUT alice/ok = %d, want 200", rec.Code)
		}
		if rec := env.doSigned(http.MethodDelete, "/"+bucket+"/alice/ok", nil, prefixAK, prefixSK, nil); rec.Code != http.StatusNoContent {
			t.Fatalf("prefix DELETE alice/ok = %d, want 204", rec.Code)
		}

		// Mutations outside alice/* must all be denied 403 by upstream even with an active read grant.
		primePrefixReader()
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/bob/local", []byte("tampered"), prefixAK, prefixSK, nil); rec.Code != http.StatusForbidden {
			t.Fatalf("prefix PUT bob/local = %d, want 403", rec.Code)
		}
		primePrefixReader()
		if rec := env.doSigned(http.MethodDelete, "/"+bucket+"/bob/local", nil, prefixAK, prefixSK, nil); rec.Code != http.StatusForbidden {
			t.Fatalf("prefix DELETE bob/local = %d, want 403", rec.Code)
		}
		primePrefixReader()
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/bob/upstream", []byte("small"), prefixAK, prefixSK, nil); rec.Code != http.StatusForbidden {
			t.Fatalf("prefix PUT bob/upstream = %d, want 403", rec.Code)
		}
		if got := env.upstream.proxyDeleteCount(); got != 0 {
			t.Fatalf("proxy-signed upstream DELETEs = %d, want 0", got)
		}
		if !env.upstream.hasObject("/" + bucket + "/bob/upstream") {
			t.Fatal("bob/upstream deleted from upstream")
		}
		if rec := env.doSigned(http.MethodGet, "/"+bucket+"/bob/local", nil, writerAK, writerSK, nil); rec.Code != http.StatusOK || rec.Body.String() != "bob-secret" {
			t.Fatalf("bob/local after prefix attempts = (%d, %q), want (200, %q)", rec.Code, rec.Body.String(), "bob-secret")
		}
	})

	t.Run("write_then_read_never_404s_and_retiers_for_local_reads", func(t *testing.T) {
		env := newTieredAuthzEnv(t, 64)
		env.upstream.addPrincipal(writerAK, writerSK, bucket, tieredAuthzPerms{allowRead: true, allowWrite: true, allowDelete: true})

		// Write two small objects with no prior GET/HEAD (no cached AuthzRead).
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/first", []byte("one"), writerAK, writerSK, nil); rec.Code != http.StatusOK {
			t.Fatalf("PUT first = %d, want 200", rec.Code)
		}
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/second", []byte("two"), writerAK, writerSK, nil); rec.Code != http.StatusOK {
			t.Fatalf("PUT second = %d, want 200", rec.Code)
		}
		// Immediate read-back must succeed (never 404).
		if rec := env.doSigned(http.MethodGet, "/"+bucket+"/second", nil, writerAK, writerSK, nil); rec.Code != http.StatusOK || rec.Body.String() != "two" {
			t.Fatalf("immediate GET second = (%d, %q), want (200, %q)", rec.Code, rec.Body.String(), "two")
		}
		// Validated GET triggers re-tier-on-read; subsequent GET/HEAD serve locally with 0 upstream hits.
		if rec := env.doSigned(http.MethodGet, "/"+bucket+"/second", nil, writerAK, writerSK, nil); rec.Code != http.StatusOK || rec.Body.String() != "two" {
			t.Fatalf("second GET second = (%d, %q), want (200, %q)", rec.Code, rec.Body.String(), "two")
		}
		env.waitForLocalBody(bucket, "second")

		hitsBefore := env.upstream.getHitCount("/" + bucket + "/second")
		if rec := env.doSigned(http.MethodGet, "/"+bucket+"/second", nil, writerAK, writerSK, nil); rec.Code != http.StatusOK || rec.Body.String() != "two" {
			t.Fatalf("local GET second = (%d, %q), want (200, %q)", rec.Code, rec.Body.String(), "two")
		}
		if rec := env.doSigned(http.MethodHead, "/"+bucket+"/second", nil, writerAK, writerSK, nil); rec.Code != http.StatusOK {
			t.Fatalf("local HEAD second = %d, want 200", rec.Code)
		}
		if hitsAfter := env.upstream.getHitCount("/" + bucket + "/second"); hitsAfter != hitsBefore {
			t.Fatalf("local GET/HEAD after re-tier hit upstream %d times, want 0", hitsAfter-hitsBefore)
		}
	})

	t.Run("conditional_puts_after_retier_delete_trailer_and_concurrent_large_put", func(t *testing.T) {
		env := newTieredAuthzEnv(t, 64)
		env.upstream.addPrincipal(writerAK, writerSK, bucket, tieredAuthzPerms{allowRead: true, allowWrite: true, allowDelete: true})

		// Seed small object and re-tier it into the local tier.
		put1 := env.doSigned(http.MethodPut, "/"+bucket+"/cond", []byte("v1"), writerAK, writerSK, nil)
		if put1.Code != http.StatusOK {
			t.Fatalf("PUT cond v1 = %d, want 200", put1.Code)
		}
		etag1 := put1.Header().Get("ETag")
		if rec := env.doSigned(http.MethodGet, "/"+bucket+"/cond", nil, writerAK, writerSK, nil); rec.Code != http.StatusOK {
			t.Fatalf("first GET cond = %d, want 200", rec.Code)
		}
		if rec := env.doSigned(http.MethodGet, "/"+bucket+"/cond", nil, writerAK, writerSK, nil); rec.Code != http.StatusOK {
			t.Fatalf("second GET cond = %d, want 200", rec.Code)
		}
		env.waitForLocalBody(bucket, "cond")

		// If-None-Match: * on live re-tiered object -> 412, preserves v1.
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/cond", []byte("clobber"), writerAK, writerSK, http.Header{"If-None-Match": {"*"}}); rec.Code != http.StatusPreconditionFailed {
			t.Fatalf("If-None-Match:* on re-tiered object = %d, want 412", rec.Code)
		}

		// Matching If-Match on re-tiered object -> 200, updates to v2.
		put2 := env.doSigned(http.MethodPut, "/"+bucket+"/cond", []byte("v2"), writerAK, writerSK, http.Header{"If-Match": {etag1}})
		if put2.Code != http.StatusOK {
			t.Fatalf("matching If-Match on re-tiered object = %d, want 200", put2.Code)
		}
		etag2 := put2.Header().Get("ETag")
		if rec := env.doSigned(http.MethodGet, "/"+bucket+"/cond", nil, writerAK, writerSK, nil); rec.Code != http.StatusOK || rec.Body.String() != "v2" {
			t.Fatalf("GET cond after If-Match = (%d, %q), want (200, %q)", rec.Code, rec.Body.String(), "v2")
		}

		// Matching If-Match with STREAMING-UNSIGNED-PAYLOAD-TRAILER forwards untouched and succeeds 200.
		var sawUnsignedTrailerSha, sawUnsignedTrailerHdr string
		env.upstream.setOnPut(func(path string, r *http.Request) {
			if path == "/"+bucket+"/cond" {
				sawUnsignedTrailerSha = r.Header.Get("X-Amz-Content-Sha256")
				sawUnsignedTrailerHdr = r.Header.Get("X-Amz-Trailer")
			}
		})
		wire := []byte("2\r\nv3\r\n0\r\nx-amz-checksum-crc32:AAAAAA==\r\n\r\n")
		trailerReq := httptest.NewRequest(http.MethodPut, "http://tag.local/"+bucket+"/cond", bytes.NewReader(wire))
		trailerReq.Host = "tag.local"
		trailerReq.ContentLength = int64(len(wire))
		trailerReq.Header.Set("Content-Length", fmt.Sprintf("%d", len(wire)))
		trailerReq.Header.Set("Content-Encoding", "aws-chunked")
		trailerReq.Header.Set("X-Amz-Decoded-Content-Length", "2")
		trailerReq.Header.Set("X-Amz-Content-Sha256", proxy.StreamingUnsignedTrailerHash)
		trailerReq.Header.Set("X-Amz-Trailer", "x-amz-checksum-crc32")
		trailerReq.Header.Set("If-Match", etag2)
		if err := v4.NewSigner().SignHTTP(
			trailerReq.Context(),
			aws.Credentials{AccessKeyID: writerAK, SecretAccessKey: writerSK},
			trailerReq,
			proxy.StreamingUnsignedTrailerHash,
			"s3",
			env.region,
			time.Now().UTC(),
		); err != nil {
			t.Fatalf("SignHTTP unsigned trailer: %v", err)
		}
		trailerRec := httptest.NewRecorder()
		env.router.ServeHTTP(trailerRec, trailerReq)
		if trailerRec.Code != http.StatusOK {
			t.Fatalf("STREAMING-UNSIGNED-PAYLOAD-TRAILER If-Match = %d, want 200", trailerRec.Code)
		}
		if sawUnsignedTrailerSha != proxy.StreamingUnsignedTrailerHash || sawUnsignedTrailerHdr != "x-amz-checksum-crc32" {
			t.Fatalf("upstream saw sha=%q trailer=%q, want untouched headers", sawUnsignedTrailerSha, sawUnsignedTrailerHdr)
		}

		// Forged STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER forwards untouched and is rejected 403 by upstream.
		forgedWire := []byte("6;chunk-signature=0000000000000000000000000000000000000000000000000000000000000000\r\nforged\r\n0;chunk-signature=0000000000000000000000000000000000000000000000000000000000000000\r\nx-amz-checksum-crc32:AAAAAA==\r\nx-amz-trailer-signature:0000000000000000000000000000000000000000000000000000000000000000\r\n\r\n")
		forgedReq := httptest.NewRequest(http.MethodPut, "http://tag.local/"+bucket+"/cond", bytes.NewReader(forgedWire))
		forgedReq.Host = "tag.local"
		forgedReq.ContentLength = int64(len(forgedWire))
		forgedReq.Header.Set("Content-Length", fmt.Sprintf("%d", len(forgedWire)))
		forgedReq.Header.Set("Content-Encoding", "aws-chunked")
		forgedReq.Header.Set("X-Amz-Decoded-Content-Length", "6")
		forgedReq.Header.Set("X-Amz-Content-Sha256", proxy.StreamingPayloadHash+"-TRAILER")
		forgedReq.Header.Set("X-Amz-Trailer", "x-amz-checksum-crc32")
		forgedReq.Header.Set("If-Match", trailerRec.Header().Get("ETag"))
		if err := v4.NewSigner().SignHTTP(
			forgedReq.Context(),
			aws.Credentials{AccessKeyID: writerAK, SecretAccessKey: writerSK},
			forgedReq,
			proxy.StreamingPayloadHash+"-TRAILER",
			"s3",
			env.region,
			time.Now().UTC(),
		); err != nil {
			t.Fatalf("SignHTTP forged trailer: %v", err)
		}
		forgedRec := httptest.NewRecorder()
		env.router.ServeHTTP(forgedRec, forgedReq)
		if forgedRec.Code != http.StatusForbidden {
			t.Fatalf("forged STREAMING-*-TRAILER PUT = %d, want 403", forgedRec.Code)
		}
		env.upstream.setOnPut(nil)

		// Delete the re-tiered object, then recreate with If-None-Match: * -> must succeed 200.
		if rec := env.doSigned(http.MethodDelete, "/"+bucket+"/cond", nil, writerAK, writerSK, nil); rec.Code != http.StatusNoContent {
			t.Fatalf("DELETE cond = %d, want 204", rec.Code)
		}
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/cond", []byte("recreated"), writerAK, writerSK, http.Header{"If-None-Match": {"*"}}); rec.Code != http.StatusOK {
			t.Fatalf("If-None-Match:* after DELETE = %d, want 200", rec.Code)
		}
		if rec := env.doSigned(http.MethodGet, "/"+bucket+"/cond", nil, writerAK, writerSK, nil); rec.Code != http.StatusOK || rec.Body.String() != "recreated" {
			t.Fatalf("GET cond after recreate = (%d, %q), want (200, %q)", rec.Code, rec.Body.String(), "recreated")
		}

		// Concurrent small If-None-Match:* PUT racing a 128-byte large PUT cannot overwrite the large PUT.
		atUpstream := make(chan struct{})
		releaseSmall := make(chan struct{})
		var gateOnce, relOnce sync.Once
		release := func() { relOnce.Do(func() { close(releaseSmall) }) }
		var seenUnconditional atomic.Int32
		env.upstream.setOnPut(func(path string, r *http.Request) {
			if path == "/"+bucket+"/race-key" && r.Header.Get("If-None-Match") == "*" {
				gateOnce.Do(func() {
					close(atUpstream)
					<-releaseSmall
				})
			} else if path == "/"+bucket+"/race-key" && r.ContentLength < 64 {
				seenUnconditional.Add(1)
			}
		})
		smallReq := env.newSignedRequest(http.MethodPut, "/"+bucket+"/race-key", []byte("small-10bt"), writerAK, writerSK, http.Header{"If-None-Match": {"*"}})
		smallCode := make(chan int, 1)
		var wg sync.WaitGroup
		t.Cleanup(func() {
			release()
			wg.Wait()
		})
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec := httptest.NewRecorder()
			env.router.ServeHTTP(rec, smallReq)
			smallCode <- rec.Code
		}()
		select {
		case <-atUpstream:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for small If-None-Match:* PUT at upstream")
		}
		largeBody := bytes.Repeat([]byte("L"), 128)
		largeRec := env.doSigned(http.MethodPut, "/"+bucket+"/race-key", largeBody, writerAK, writerSK, nil)
		if largeRec.Code != http.StatusOK {
			t.Fatalf("concurrent large PUT = %d, want 200", largeRec.Code)
		}
		release()
		wg.Wait()
		if got := <-smallCode; got != http.StatusPreconditionFailed {
			t.Fatalf("small conditional PUT losing race to large PUT = %d, want 412", got)
		}
		if seenUnconditional.Load() != 0 {
			t.Fatalf("small conditional PUT was stripped to unconditional %d times, want 0", seenUnconditional.Load())
		}
		if rec := env.doSigned(http.MethodGet, "/"+bucket+"/race-key", nil, writerAK, writerSK, nil); rec.Code != http.StatusOK || !bytes.Equal(rec.Body.Bytes(), largeBody) {
			t.Fatalf("GET race-key = (%d, %d bytes), want (200, 128 bytes)", rec.Code, rec.Body.Len())
		}
	})
}

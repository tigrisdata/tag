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
	"sync"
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

type tieredAuthzPermissions struct {
	allowRead      bool
	allowWrite     bool
	allowDelete    bool
	allowTagging   bool
	allowCopyWrite bool
}

type tieredAuthzUpstream struct {
	mu                  sync.Mutex
	objects             map[string][]byte
	etags               map[string]string
	perms               map[string]map[string]tieredAuthzPermissions // accessKey -> bucket -> perms
	secrets             map[string]string                            // accessKey -> secretKey
	proxyAccessKey      string
	wrapKey             []byte
	upstreamHits        int
	proxyDeleteCount    int
	proxyDeleteKeys     []string
	proxyDeleteDoneChan chan string
}

func newTieredAuthzUpstream(proxyAK, proxySK string) *tieredAuthzUpstream {
	wrapKey := sha256.Sum256([]byte(proxySK))
	return &tieredAuthzUpstream{
		objects:             make(map[string][]byte),
		etags:               make(map[string]string),
		perms:               make(map[string]map[string]tieredAuthzPermissions),
		secrets:             map[string]string{proxyAK: proxySK},
		proxyAccessKey:      proxyAK,
		wrapKey:             wrapKey[:],
		proxyDeleteDoneChan: make(chan string, 16),
	}
}

func (u *tieredAuthzUpstream) addPrincipal(ak, sk, bucket string, perms tieredAuthzPermissions) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.secrets[ak] = sk
	if u.perms[ak] == nil {
		u.perms[ak] = make(map[string]tieredAuthzPermissions)
	}
	u.perms[ak][bucket] = perms
}

func (u *tieredAuthzUpstream) setPermissions(ak, bucket string, perms tieredAuthzPermissions) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.perms[ak] == nil {
		u.perms[ak] = make(map[string]tieredAuthzPermissions)
	}
	u.perms[ak][bucket] = perms
}

func (u *tieredAuthzUpstream) resetHits() {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.upstreamHits = 0
}

func (u *tieredAuthzUpstream) hits() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.upstreamHits
}

func (u *tieredAuthzUpstream) proxyDeletes() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.proxyDeleteCount
}

func (u *tieredAuthzUpstream) hasObject(path string) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	_, ok := u.objects[path]
	return ok
}

func (u *tieredAuthzUpstream) serveHTTP(w http.ResponseWriter, r *http.Request) {
	u.mu.Lock()
	u.upstreamHits++
	u.mu.Unlock()

	authInfo, err := auth.ParseAuthInfo(r)
	if err != nil {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	ak := authInfo.AccessKey
	bucket, key := proxy.ParseBucketKey(r)
	if bucket == "" || key == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	objPath := "/" + bucket + "/" + key

	u.mu.Lock()
	secret, knownSecret := u.secrets[ak]
	isProxy := ak == u.proxyAccessKey
	p := u.perms[ak][bucket]
	u.mu.Unlock()

	if !knownSecret {
		w.WriteHeader(http.StatusForbidden)
		return
	}

	if isProxy {
		if r.Method == http.MethodDelete {
			u.mu.Lock()
			if ifMatch := r.Header.Get("If-Match"); ifMatch != "" && u.etags[objPath] != "" && ifMatch != u.etags[objPath] {
				u.mu.Unlock()
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			u.proxyDeleteCount++
			u.proxyDeleteKeys = append(u.proxyDeleteKeys, objPath)
			delete(u.objects, objPath)
			delete(u.etags, objPath)
			u.mu.Unlock()
			select {
			case u.proxyDeleteDoneChan <- objPath:
			default:
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.WriteHeader(http.StatusForbidden)
		return
	}

	// Teach TAG the principal's signing key whenever the proxy sent proxy headers.
	attachDerivedKeys := func() {
		if r.Header.Get("X-Tigris-Proxy-Access-Key") == "" {
			return
		}
		headerVal, encErr := u.encryptDerivedKey(ak, secret, authInfo.Date, authInfo.Region)
		if encErr == nil {
			w.Header().Set("X-Tigris-Proxy-Signing-Keys", headerVal)
		}
	}

	q := r.URL.Query()
	isTagging := q.Has("tagging")
	isCopy := len(r.Header.Values("X-Amz-Copy-Source")) > 0

	switch r.Method {
	case http.MethodGet, http.MethodHead:
		if !p.allowRead {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		u.mu.Lock()
		body, exists := u.objects[objPath]
		etag := u.etags[objPath]
		u.mu.Unlock()
		if !exists {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		attachDerivedKeys()
		w.Header().Set("ETag", etag)
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(body)))
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = w.Write(body)
		}

	case http.MethodPut:
		if isTagging {
			if !p.allowTagging {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			attachDerivedKeys()
			w.WriteHeader(http.StatusOK)
			return
		}
		if isCopy {
			if !p.allowCopyWrite {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			attachDerivedKeys()
			w.Header().Set("ETag", `"copied"`)
			w.WriteHeader(http.StatusOK)
			return
		}
		if !p.allowWrite {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		body, _ := io.ReadAll(r.Body)
		sum := md5.Sum(body)
		etag := fmt.Sprintf(`"%x"`, sum)
		u.mu.Lock()
		u.objects[objPath] = body
		u.etags[objPath] = etag
		u.mu.Unlock()
		attachDerivedKeys()
		w.Header().Set("ETag", etag)
		w.WriteHeader(http.StatusOK)

	case http.MethodDelete:
		if isTagging {
			if !p.allowTagging {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			attachDerivedKeys()
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if !p.allowDelete {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		u.mu.Lock()
		delete(u.objects, objPath)
		delete(u.etags, objPath)
		u.mu.Unlock()
		attachDerivedKeys()
		w.WriteHeader(http.StatusNoContent)

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (u *tieredAuthzUpstream) encryptDerivedKey(ak, sk, date, region string) (string, error) {
	hmacSHA256 := func(key, data []byte) []byte {
		h := hmac.New(sha256.New, key)
		h.Write(data)
		return h.Sum(nil)
	}
	kDate := hmacSHA256([]byte("AWS4"+sk), []byte(date))
	kRegion := hmacSHA256(kDate, []byte(region))
	kService := hmacSHA256(kRegion, []byte("s3"))
	kSigning := hmacSHA256(kService, []byte("aws4_request"))

	payload := []auth.SigningKeyEntry{
		{
			Date:       date,
			Region:     region,
			SigningKey: hex.EncodeToString(kSigning),
		},
	}
	plaintext, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	block, err := aes.NewCipher(u.wrapKey)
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
	ciphertext := gcm.Seal(nonce, nonce, plaintext, []byte(ak))
	return base64.StdEncoding.EncodeToString(ciphertext), nil
}

type tieredAuthzEnv struct {
	t        *testing.T
	router   http.Handler
	upstream *tieredAuthzUpstream
	authz    *auth.AuthzCache
	region   string
}

func newTieredAuthzEnv(t *testing.T, sizeThreshold int64) *tieredAuthzEnv {
	t.Helper()
	const (
		proxyAK = "tid_proxy_key_0001"
		proxySK = "tsec_proxy_secret_0001"
		region  = "auto"
	)

	upstream := newTieredAuthzUpstream(proxyAK, proxySK)
	srv := httptest.NewServer(http.HandlerFunc(upstream.serveHTTP))
	t.Cleanup(srv.Close)

	derivedKeys := auth.NewDerivedKeyStore(auth.DefaultDerivedKeyTTL)
	authzCache := auth.NewAuthzCache(auth.DefaultAuthzCacheTTL)
	unwrapper, err := auth.NewKeyUnwrapper(proxySK)
	if err != nil {
		t.Fatalf("NewKeyUnwrapper: %v", err)
	}
	localAuth := &proxy.LocalAuthConfig{
		DerivedKeyStore: derivedKeys,
		Validator:       auth.NewRequestValidator(derivedKeys),
		KeyUnwrapper:    unwrapper,
		AuthzCache:      authzCache,
	}

	creds := auth.NewCredentialStore()
	fwd := proxy.NewForwarder(creds, srv.URL, region, 10, auth.NewProxySigner(proxyAK, proxySK), localAuth)

	cfg := config.NewDefault()
	cfg.Mode = config.ModeTiered
	cfg.Cache.SizeThreshold = sizeThreshold
	cfg.Cache.SetBlockCachingEnabled(false)
	cfg.Cache.SetLegacyCoordination(false)
	cfg.Upstream.Region = region

	c := cache.NewCacheWithClient(cacheclient.NewMemoryCache(), &cfg.Cache)
	svc := proxy.NewService(fwd, c, cfg)
	t.Cleanup(svc.Stop)

	return &tieredAuthzEnv{
		t:        t,
		router:   NewServer(svc, "127.0.0.1", 0, false, 0).Router(),
		upstream: upstream,
		authz:    authzCache,
		region:   region,
	}
}

func (e *tieredAuthzEnv) doSigned(method, path string, body []byte, ak, sk string, extra http.Header) *httptest.ResponseRecorder {
	e.t.Helper()
	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}
	req := httptest.NewRequest(method, "http://tag.local"+path, bodyReader)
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
	if ak != "" {
		h := sha256.Sum256(body)
		payloadHash := hex.EncodeToString(h[:])
		req.Header.Set("X-Amz-Content-Sha256", payloadHash)
		signer := v4.NewSigner()
		if err := signer.SignHTTP(
			req.Context(),
			aws.Credentials{AccessKeyID: ak, SecretAccessKey: sk},
			req,
			payloadHash,
			"s3",
			e.region,
			time.Now().UTC(),
		); err != nil {
			e.t.Fatalf("SignHTTP %s %s: %v", method, path, err)
		}
	}
	rec := httptest.NewRecorder()
	e.router.ServeHTTP(rec, req)
	return rec
}

func TestTieredTransparentOperationScopedAuthz(t *testing.T) {
	const (
		bucket      = "test-bucket"
		bucketB     = "other-bucket"
		writerAK    = "tid_writer_0001"
		writerSK    = "tsec_writer_0001"
		readerAK    = "tid_reader_0002"
		readerSK    = "tsec_reader_0002"
		writeOnlyAK = "tid_writeonly_0003"
		writeOnlySK = "tsec_writeonly_0003"
		delOnlyAK   = "tid_delonly_0004"
		delOnlySK   = "tsec_delonly_0004"
		subresAK    = "tid_subres_0005"
		subresSK    = "tsec_subres_0005"
	)

	env := newTieredAuthzEnv(t, 64)
	env.upstream.addPrincipal(writerAK, writerSK, bucket, tieredAuthzPermissions{allowRead: true, allowWrite: true, allowDelete: true})
	env.upstream.addPrincipal(writerAK, writerSK, bucketB, tieredAuthzPermissions{allowRead: true})
	env.upstream.addPrincipal(readerAK, readerSK, bucket, tieredAuthzPermissions{allowRead: true})
	env.upstream.addPrincipal(writeOnlyAK, writeOnlySK, bucket, tieredAuthzPermissions{allowWrite: true})
	env.upstream.addPrincipal(delOnlyAK, delOnlySK, bucket, tieredAuthzPermissions{allowDelete: true})
	env.upstream.addPrincipal(subresAK, subresSK, bucket, tieredAuthzPermissions{allowRead: true, allowTagging: true, allowCopyWrite: true})

	// Seed an upstream-tier object (> 64 bytes) via writer: learns writer keys + AuthzWrite (not AuthzRead).
	largeBody := bytes.Repeat([]byte("U"), 128)
	if rec := env.doSigned(http.MethodPut, "/"+bucket+"/upstream-obj", largeBody, writerAK, writerSK, nil); rec.Code != http.StatusOK {
		t.Fatalf("seed upstream-obj status = %d, want 200", rec.Code)
	}
	if !env.authz.IsAuthorizedFor(writerAK, bucket, auth.AuthzWrite) {
		t.Fatal("writer did not receive AuthzWrite after 200 PUT")
	}
	if env.authz.IsAuthorizedFor(writerAK, bucket, auth.AuthzRead) || env.authz.IsAuthorizedFor(writerAK, bucket, auth.AuthzDelete) {
		t.Fatal("PUT unexpectedly granted AuthzRead or AuthzDelete")
	}
	// Writer reads upstream-obj to also acquire AuthzRead for local-tier verification reads.
	if rec := env.doSigned(http.MethodGet, "/"+bucket+"/upstream-obj", nil, writerAK, writerSK, nil); rec.Code != http.StatusOK {
		t.Fatalf("writer GET upstream-obj status = %d, want 200", rec.Code)
	}
	// Seed a second upstream-tier object in bucketB (via a dedicated bucketB writer) to test cross-bucket isolation.
	env.upstream.addPrincipal("tid_writer_b", "tsec_writer_b", bucketB, tieredAuthzPermissions{allowRead: true, allowWrite: true, allowDelete: true})
	if rec := env.doSigned(http.MethodPut, "/"+bucketB+"/b-upstream", largeBody, "tid_writer_b", "tsec_writer_b", nil); rec.Code != http.StatusOK {
		t.Fatalf("seed bucketB upstream-obj status = %d, want 200", rec.Code)
	}
	if rec := env.doSigned(http.MethodPut, "/"+bucketB+"/b-local", []byte("bucket-b-local"), "tid_writer_b", "tsec_writer_b", nil); rec.Code != http.StatusOK {
		t.Fatalf("seed bucketB local-obj status = %d, want 200", rec.Code)
	}

	// Writer now has AuthzWrite on test-bucket: small PUT must land directly on local tier with zero upstream hits.
	env.upstream.resetHits()
	if rec := env.doSigned(http.MethodPut, "/"+bucket+"/local-obj", []byte("legit-local"), writerAK, writerSK, nil); rec.Code != http.StatusOK {
		t.Fatalf("writer local PUT status = %d, want 200", rec.Code)
	}
	if hits := env.upstream.hits(); hits != 0 {
		t.Fatalf("write-authorized small PUT hit upstream %d times, want 0", hits)
	}

	// Helper to ensure reader has fresh AuthzRead on test-bucket before each mutation probe.
	primeReader := func(t *testing.T) {
		t.Helper()
		if rec := env.doSigned(http.MethodGet, "/"+bucket+"/upstream-obj", nil, readerAK, readerSK, nil); rec.Code != http.StatusOK {
			t.Fatalf("prime reader GET status = %d, want 200", rec.Code)
		}
		if !env.authz.IsAuthorizedFor(readerAK, bucket, auth.AuthzRead) {
			t.Fatal("reader did not receive AuthzRead grant after 200 GET")
		}
		if env.authz.IsAuthorizedFor(readerAK, bucket, auth.AuthzWrite) || env.authz.IsAuthorizedFor(readerAK, bucket, auth.AuthzDelete) {
			t.Fatal("reader unexpectedly received write or delete grant from GET")
		}
	}

	t.Run("read_only_client_can_read_local_tier_with_zero_upstream_calls", func(t *testing.T) {
		primeReader(t)
		env.upstream.resetHits()
		rec := env.doSigned(http.MethodGet, "/"+bucket+"/local-obj", nil, readerAK, readerSK, nil)
		if rec.Code != http.StatusOK || rec.Body.String() != "legit-local" {
			t.Fatalf("reader local GET = %d %q, want 200 %q", rec.Code, rec.Body.String(), "legit-local")
		}
		if hits := env.upstream.hits(); hits != 0 {
			t.Fatalf("reader local GET hit upstream %d times, want 0", hits)
		}
	})

	t.Run("read_only_put_local_tier_denied_and_object_intact", func(t *testing.T) {
		primeReader(t)
		rec := env.doSigned(http.MethodPut, "/"+bucket+"/local-obj", []byte("poisoned"), readerAK, readerSK, nil)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("read-only PUT /local-obj status = %d, want 403", rec.Code)
		}
		getRec := env.doSigned(http.MethodGet, "/"+bucket+"/local-obj", nil, writerAK, writerSK, nil)
		if getRec.Code != http.StatusOK || getRec.Body.String() != "legit-local" {
			t.Fatalf("local-obj after denied PUT = %d %q, want 200 %q", getRec.Code, getRec.Body.String(), "legit-local")
		}
	})

	t.Run("read_only_conditional_put_local_tier_denied_and_object_intact", func(t *testing.T) {
		primeReader(t)
		rec := env.doSigned(http.MethodPut, "/"+bucket+"/local-obj", []byte("poisoned-cond"), readerAK, readerSK, http.Header{
			"If-Match": {"*"},
		})
		if rec.Code != http.StatusForbidden {
			t.Fatalf("read-only conditional PUT /local-obj status = %d, want 403", rec.Code)
		}
		getRec := env.doSigned(http.MethodGet, "/"+bucket+"/local-obj", nil, writerAK, writerSK, nil)
		if getRec.Code != http.StatusOK || getRec.Body.String() != "legit-local" {
			t.Fatalf("local-obj after denied conditional PUT = %d %q, want 200 %q", getRec.Code, getRec.Body.String(), "legit-local")
		}
	})

	t.Run("read_only_delete_local_tier_denied_and_object_intact", func(t *testing.T) {
		primeReader(t)
		rec := env.doSigned(http.MethodDelete, "/"+bucket+"/local-obj", nil, readerAK, readerSK, nil)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("read-only DELETE /local-obj status = %d, want 403", rec.Code)
		}
		getRec := env.doSigned(http.MethodGet, "/"+bucket+"/local-obj", nil, writerAK, writerSK, nil)
		if getRec.Code != http.StatusOK || getRec.Body.String() != "legit-local" {
			t.Fatalf("local-obj after denied DELETE = %d %q, want 200 %q", getRec.Code, getRec.Body.String(), "legit-local")
		}
	})

	t.Run("read_only_cross_tier_put_denied_and_no_proxy_delete", func(t *testing.T) {
		primeReader(t)
		beforeDeletes := env.upstream.proxyDeletes()
		rec := env.doSigned(http.MethodPut, "/"+bucket+"/upstream-obj", []byte("small-overwrite"), readerAK, readerSK, nil)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("read-only cross-tier PUT /upstream-obj status = %d, want 403", rec.Code)
		}
		if got := env.upstream.proxyDeletes(); got != beforeDeletes {
			t.Fatalf("upstream received %d proxy-signed DELETEs, want 0", got-beforeDeletes)
		}
		if !env.upstream.hasObject("/" + bucket + "/upstream-obj") {
			t.Fatal("upstream-obj was deleted from upstream after read-only PUT")
		}
	})

	t.Run("anonymous_mutations_denied_and_local_object_intact", func(t *testing.T) {
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/local-obj", []byte("anon-poison"), "", "", nil); rec.Code != http.StatusForbidden {
			t.Fatalf("anonymous PUT /local-obj status = %d, want 403", rec.Code)
		}
		if rec := env.doSigned(http.MethodDelete, "/"+bucket+"/local-obj", nil, "", "", nil); rec.Code != http.StatusForbidden {
			t.Fatalf("anonymous DELETE /local-obj status = %d, want 403", rec.Code)
		}
		getRec := env.doSigned(http.MethodGet, "/"+bucket+"/local-obj", nil, writerAK, writerSK, nil)
		if getRec.Code != http.StatusOK || getRec.Body.String() != "legit-local" {
			t.Fatalf("local-obj after anonymous mutations = %d %q, want 200 %q", getRec.Code, getRec.Body.String(), "legit-local")
		}
	})

	t.Run("write_only_client_cannot_read_or_delete_local_tier_but_can_put_locally", func(t *testing.T) {
		// First PUT goes upstream to prove write permission and grant AuthzWrite.
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/wo-1", []byte("w1"), writeOnlyAK, writeOnlySK, nil); rec.Code != http.StatusOK {
			t.Fatalf("write-only first PUT status = %d, want 200", rec.Code)
		}
		// Second small PUT lands locally without upstream calls.
		env.upstream.resetHits()
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/wo-2", []byte("w2"), writeOnlyAK, writeOnlySK, nil); rec.Code != http.StatusOK {
			t.Fatalf("write-only second PUT status = %d, want 200", rec.Code)
		}
		if hits := env.upstream.hits(); hits != 0 {
			t.Fatalf("write-only second small PUT hit upstream %d times, want 0", hits)
		}
		// Write-only client must NOT be able to GET, HEAD, or DELETE local-tier objects.
		if rec := env.doSigned(http.MethodGet, "/"+bucket+"/local-obj", nil, writeOnlyAK, writeOnlySK, nil); rec.Code != http.StatusForbidden {
			t.Fatalf("write-only GET /local-obj status = %d, want 403", rec.Code)
		}
		if rec := env.doSigned(http.MethodHead, "/"+bucket+"/local-obj", nil, writeOnlyAK, writeOnlySK, nil); rec.Code != http.StatusForbidden {
			t.Fatalf("write-only HEAD /local-obj status = %d, want 403", rec.Code)
		}
		// Re-prime AuthzWrite (403 above revoked bucket grants).
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/wo-3", []byte("w3"), writeOnlyAK, writeOnlySK, nil); rec.Code != http.StatusOK {
			t.Fatalf("write-only re-prime PUT status = %d, want 200", rec.Code)
		}
		if rec := env.doSigned(http.MethodDelete, "/"+bucket+"/local-obj", nil, writeOnlyAK, writeOnlySK, nil); rec.Code != http.StatusForbidden {
			t.Fatalf("write-only DELETE /local-obj status = %d, want 403", rec.Code)
		}
		getRec := env.doSigned(http.MethodGet, "/"+bucket+"/local-obj", nil, writerAK, writerSK, nil)
		if getRec.Code != http.StatusOK || getRec.Body.String() != "legit-local" {
			t.Fatalf("local-obj after write-only DELETE = %d %q, want 200 %q", getRec.Code, getRec.Body.String(), "legit-local")
		}
	})

	t.Run("delete_only_client_cannot_read_or_put_local_tier_but_can_delete_locally", func(t *testing.T) {
		// Seed two local objects to delete.
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/del-target-1", []byte("d1"), writerAK, writerSK, nil); rec.Code != http.StatusOK {
			t.Fatalf("seed del-target-1 status = %d, want 200", rec.Code)
		}
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/del-target-2", []byte("d2"), writerAK, writerSK, nil); rec.Code != http.StatusOK {
			t.Fatalf("seed del-target-2 status = %d, want 200", rec.Code)
		}
		// First DELETE goes upstream to prove delete permission and grant AuthzDelete.
		if rec := env.doSigned(http.MethodDelete, "/"+bucket+"/del-target-1", nil, delOnlyAK, delOnlySK, nil); rec.Code != http.StatusNoContent {
			t.Fatalf("delete-only first DELETE status = %d, want 204", rec.Code)
		}
		// Delete-only client must NOT read or write local-tier objects.
		if rec := env.doSigned(http.MethodGet, "/"+bucket+"/local-obj", nil, delOnlyAK, delOnlySK, nil); rec.Code != http.StatusForbidden {
			t.Fatalf("delete-only GET /local-obj status = %d, want 403", rec.Code)
		}
		if rec := env.doSigned(http.MethodHead, "/"+bucket+"/local-obj", nil, delOnlyAK, delOnlySK, nil); rec.Code != http.StatusForbidden {
			t.Fatalf("delete-only HEAD /local-obj status = %d, want 403", rec.Code)
		}
		// Re-prime AuthzDelete after 403 revocation so the PUT probe tests AuthzDelete-only state.
		if rec := env.doSigned(http.MethodDelete, "/"+bucket+"/del-target-1", nil, delOnlyAK, delOnlySK, nil); rec.Code != http.StatusNoContent {
			t.Fatalf("delete-only re-prime DELETE status = %d, want 204", rec.Code)
		}
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/local-obj", []byte("delonly-poison"), delOnlyAK, delOnlySK, nil); rec.Code != http.StatusForbidden {
			t.Fatalf("delete-only PUT /local-obj status = %d, want 403", rec.Code)
		}
		// Re-prime AuthzDelete after 403 revocation, then verify second local DELETE needs zero upstream hits.
		if rec := env.doSigned(http.MethodDelete, "/"+bucket+"/del-target-1", nil, delOnlyAK, delOnlySK, nil); rec.Code != http.StatusNoContent {
			t.Fatalf("delete-only re-prime DELETE status = %d, want 204", rec.Code)
		}
		env.upstream.resetHits()
		if rec := env.doSigned(http.MethodDelete, "/"+bucket+"/del-target-2", nil, delOnlyAK, delOnlySK, nil); rec.Code != http.StatusNoContent {
			t.Fatalf("delete-only second local DELETE status = %d, want 204", rec.Code)
		}
		if hits := env.upstream.hits(); hits != 0 {
			t.Fatalf("delete-only second local DELETE hit upstream %d times, want 0", hits)
		}
	})

	t.Run("subresource_put_delete_and_copy_do_not_grant_plain_write_or_delete", func(t *testing.T) {
		if rec := env.doSigned(http.MethodGet, "/"+bucket+"/upstream-obj", nil, subresAK, subresSK, nil); rec.Code != http.StatusOK {
			t.Fatalf("subres GET status = %d, want 200", rec.Code)
		}
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/upstream-obj?tagging", []byte("<Tagging/>"), subresAK, subresSK, nil); rec.Code != http.StatusOK {
			t.Fatalf("subres PUT ?tagging status = %d, want 200", rec.Code)
		}
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/copied-obj", nil, subresAK, subresSK, http.Header{"X-Amz-Copy-Source": {"/" + bucket + "/upstream-obj"}}); rec.Code != http.StatusOK {
			t.Fatalf("subres CopyObject status = %d, want 200", rec.Code)
		}
		if rec := env.doSigned(http.MethodDelete, "/"+bucket+"/upstream-obj?tagging", nil, subresAK, subresSK, nil); rec.Code != http.StatusNoContent {
			t.Fatalf("subres DELETE ?tagging status = %d, want 204", rec.Code)
		}
		if env.authz.IsAuthorizedFor(subresAK, bucket, auth.AuthzWrite) || env.authz.IsAuthorizedFor(subresAK, bucket, auth.AuthzDelete) {
			t.Fatal("subresource PUT/DELETE or CopyObject must not grant AuthzWrite or AuthzDelete")
		}
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/local-obj", []byte("subres-poison"), subresAK, subresSK, nil); rec.Code != http.StatusForbidden {
			t.Fatalf("subres plain PUT /local-obj status = %d, want 403", rec.Code)
		}
		if rec := env.doSigned(http.MethodDelete, "/"+bucket+"/local-obj", nil, subresAK, subresSK, nil); rec.Code != http.StatusForbidden {
			t.Fatalf("subres plain DELETE /local-obj status = %d, want 403", rec.Code)
		}
	})

	t.Run("cross_bucket_write_grant_does_not_authorize_other_bucket", func(t *testing.T) {
		// writerAK has R/W/D on test-bucket, but read-only on other-bucket.
		if rec := env.doSigned(http.MethodGet, "/"+bucketB+"/b-upstream", nil, writerAK, writerSK, nil); rec.Code != http.StatusOK {
			t.Fatalf("writer GET other-bucket status = %d, want 200", rec.Code)
		}
		if rec := env.doSigned(http.MethodPut, "/"+bucketB+"/b-local", []byte("cross-bucket-poison"), writerAK, writerSK, nil); rec.Code != http.StatusForbidden {
			t.Fatalf("cross-bucket PUT status = %d, want 403", rec.Code)
		}
		if rec := env.doSigned(http.MethodDelete, "/"+bucketB+"/b-local", nil, writerAK, writerSK, nil); rec.Code != http.StatusForbidden {
			t.Fatalf("cross-bucket DELETE status = %d, want 403", rec.Code)
		}
	})

	t.Run("authorized_writer_cross_tier_put_cleans_up_upstream_and_revocation_clears_all_ops", func(t *testing.T) {
		// Authorized writer overwrites upstream-obj with a small local object: must succeed locally
		// and trigger proxy-signed conditional cleanup DELETE upstream.
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/upstream-obj", []byte("now-local"), writerAK, writerSK, nil); rec.Code != http.StatusOK {
			t.Fatalf("authorized cross-tier PUT status = %d, want 200", rec.Code)
		}
		select {
		case deletedPath := <-env.upstream.proxyDeleteDoneChan:
			if deletedPath != "/"+bucket+"/upstream-obj" {
				t.Fatalf("unexpected proxy-deleted path %q", deletedPath)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for authorized cross-tier upstream cleanup DELETE")
		}
		if env.upstream.hasObject("/" + bucket + "/upstream-obj") {
			t.Fatal("upstream-obj still present upstream after authorized cross-tier cleanup")
		}

		// Revoke writer's permissions upstream and trigger an upstream 403 via a forwarded op (large PUT).
		env.upstream.setPermissions(writerAK, bucket, tieredAuthzPermissions{})
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/revoked-large", largeBody, writerAK, writerSK, nil); rec.Code != http.StatusForbidden {
			t.Fatalf("revoked large PUT status = %d, want 403", rec.Code)
		}
		for _, op := range []auth.AuthzOperation{auth.AuthzRead, auth.AuthzWrite, auth.AuthzDelete} {
			if env.authz.IsAuthorizedFor(writerAK, bucket, op) {
				t.Fatalf("upstream 403 did not revoke %s grant", op)
			}
		}
		// Subsequent small local PUT must now be forwarded and denied.
		if rec := env.doSigned(http.MethodPut, "/"+bucket+"/local-obj", []byte("post-revoke"), writerAK, writerSK, nil); rec.Code != http.StatusForbidden {
			t.Fatalf("post-revoke local PUT status = %d, want 403", rec.Code)
		}
	})
}

package proxy

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	cacheclient "github.com/tigrisdata/ocache/client"
	"github.com/tigrisdata/tag/auth"
	"github.com/tigrisdata/tag/cache"
	"github.com/tigrisdata/tag/config"
	"github.com/tigrisdata/tag/s3err"
)

const (
	writeAuthzBucket       = "wbucket"
	writeAuthzRegion       = "us-east-1"
	writeAuthzWriterKey    = "write-authz-writer-key"
	writeAuthzWriterSecret = "write-authz-writer-secret"
	writeAuthzReaderKey    = "write-authz-reader-key"
	writeAuthzReaderSecret = "write-authz-reader-secret"
	writeAuthzProxyKey     = "write-authz-proxy-key"
)

// writeAuthzFixture is tiered mode behind a real transparent forwarder with
// local auth, in front of an upstream that models Tigris: the writer key may do
// anything, the reader key may only read, and TAG's own key is trusted for the
// cross-tier cleanup DELETE.
type writeAuthzFixture struct {
	service   *Service
	cache     *cache.Cache
	forwarder RequestForwarder
	authz     *auth.AuthzCache
	forwards  *atomic.Int64
	time      time.Time
}

func newWriteAuthzFixture(t *testing.T) *writeAuthzFixture {
	t.Helper()

	var forwards atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		accessKey, _ := auth.ExtractAccessKey(r)
		// Count client requests only: the cross-tier cleanup DELETE TAG issues
		// in the background under its own key is not a forwarded client request.
		if accessKey != writeAuthzProxyKey {
			forwards.Add(1)
		}
		write := r.Method == http.MethodPut || r.Method == http.MethodDelete
		if write && accessKey == writeAuthzReaderKey {
			s3err.WriteError(w, r, s3err.ErrAccessDenied)
			return
		}
		switch r.Method {
		case http.MethodPut:
			w.Header().Set("ETag", `"upstream-etag"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("upstream body"))
		}
	}))
	t.Cleanup(upstream.Close)

	cfg := config.NewDefault()
	cfg.Mode = config.ModeTiered
	cfg.Cache.SetBlockCachingEnabled(false)
	cfg.Cache.SetLegacyCoordination(false)
	cfg.Cache.SizeThreshold = 1024
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate tiered test config: %v", err)
	}

	now := time.Now().UTC()
	credentials := auth.NewCredentialStore()
	derivedKeys := auth.NewDerivedKeyStore(auth.DefaultDerivedKeyTTL)
	for accessKey, secret := range map[string]string{writeAuthzWriterKey: writeAuthzWriterSecret, writeAuthzReaderKey: writeAuthzReaderSecret} {
		credentials.AddCredential(accessKey, secret)
		key, err := credentials.GetSigningKey(accessKey, now.Format("20060102"), writeAuthzRegion)
		if err != nil {
			t.Fatalf("derive signing key for %s: %v", accessKey, err)
		}
		derivedKeys.Store(accessKey, now.Format("20060102"), writeAuthzRegion, key)
	}
	unwrapper, err := auth.NewKeyUnwrapper("write-authz-proxy-secret")
	if err != nil {
		t.Fatalf("key unwrapper: %v", err)
	}
	authz := auth.NewAuthzCache(auth.DefaultAuthzCacheTTL)
	forwarder := NewForwarder(credentials, upstream.URL, writeAuthzRegion, 10,
		auth.NewProxySigner(writeAuthzProxyKey, "write-authz-proxy-secret"),
		&LocalAuthConfig{
			DerivedKeyStore: derivedKeys,
			Validator:       auth.NewRequestValidator(derivedKeys),
			KeyUnwrapper:    unwrapper,
			AuthzCache:      authz,
		})

	store := cache.NewCacheWithClient(cacheclient.NewMemoryCache(), &cfg.Cache)
	return &writeAuthzFixture{
		service:   NewService(forwarder, store, cfg),
		cache:     store,
		forwarder: forwarder,
		authz:     authz,
		forwards:  &forwards,
		time:      now,
	}
}

// do sends a SigV4-signed request for key as accessKey and returns the response.
func (f *writeAuthzFixture) do(t *testing.T, method, key, body, accessKey, secret string) *httptest.ResponseRecorder {
	t.Helper()
	payload := []byte(body)
	r := httptest.NewRequest(method, "http://s3.test/"+writeAuthzBucket+"/"+key, bytes.NewReader(payload))
	r.ContentLength = int64(len(payload))
	r.Header.Set("X-Amz-Content-Sha256", payloadSHA256(payload))
	credentials := aws.Credentials{AccessKeyID: accessKey, SecretAccessKey: secret, Source: "tiered write authz test"}
	contentLength := r.ContentLength
	r.ContentLength = -1
	if err := v4.NewSigner().SignHTTP(context.Background(), credentials, r, payloadSHA256(payload), "s3", writeAuthzRegion, f.time); err != nil {
		t.Fatalf("sign %s %s: %v", method, key, err)
	}
	r.ContentLength = contentLength
	r.Body = io.NopCloser(bytes.NewReader(payload))

	w := httptest.NewRecorder()
	var err error
	switch method {
	case http.MethodPut:
		err = f.service.HandlePutObject(w, r)
	case http.MethodGet:
		err = f.service.HandleGetObject(w, r)
	case http.MethodDelete:
		err = f.service.HandleDeleteObject(w, r)
	default:
		t.Fatalf("unsupported method %s", method)
	}
	if err != nil {
		t.Fatalf("%s %s as %s: %v", method, key, accessKey, err)
	}
	return w
}

func (f *writeAuthzFixture) requireLocalBody(t *testing.T, key, want string) {
	t.Helper()
	before := f.forwards.Load()
	w := f.do(t, http.MethodGet, key, "", writeAuthzWriterKey, writeAuthzWriterSecret)
	if w.Code != http.StatusOK || w.Body.String() != want {
		t.Fatalf("writer GET %s = %d %q, want 200 %q", key, w.Code, w.Body.String(), want)
	}
	if n := f.forwards.Load(); n != before {
		t.Fatalf("writer GET %s forwarded upstream (%d -> %d); the object should be served from the local tier", key, before, n)
	}
}

// A key whose only grant is the read grant a GetObject earns must not be able
// to overwrite or delete objects at the local tier, where no upstream check
// runs: its PUT and DELETE forward to upstream, which refuses them, and the
// local object is untouched.
func TestTieredReadGrantDoesNotAuthorizeLocalWrites(t *testing.T) {
	f := newWriteAuthzFixture(t)

	// The reader reads through upstream once, which is how it earns its grant.
	if w := f.do(t, http.MethodGet, "doc", "", writeAuthzReaderKey, writeAuthzReaderSecret); w.Code != http.StatusOK {
		t.Fatalf("reader GET = %d, want 200 from upstream", w.Code)
	}
	if !f.authz.IsAuthorized(writeAuthzReaderKey, writeAuthzBucket) {
		t.Fatal("reader's GET through upstream did not record a read grant")
	}

	// The writer earns its grants the same way, then stores the object locally.
	if w := f.do(t, http.MethodGet, "doc", "", writeAuthzWriterKey, writeAuthzWriterSecret); w.Code != http.StatusOK {
		t.Fatalf("writer GET = %d, want 200 from upstream", w.Code)
	}
	if w := f.do(t, http.MethodPut, "doc", "owner v1", writeAuthzWriterKey, writeAuthzWriterSecret); w.Code != http.StatusOK {
		t.Fatalf("writer PUT v1 = %d, want 200", w.Code)
	}
	if !f.authz.IsWriteAuthorized(writeAuthzWriterKey, writeAuthzBucket, auth.WritePutObject) {
		t.Fatal("upstream-accepted PUT did not record a PutObject grant")
	}
	before := f.forwards.Load()
	if w := f.do(t, http.MethodPut, "doc", "owner v2", writeAuthzWriterKey, writeAuthzWriterSecret); w.Code != http.StatusOK {
		t.Fatalf("writer PUT v2 = %d, want 200", w.Code)
	}
	if n := f.forwards.Load(); n != before {
		t.Fatalf("writer's second small PUT forwarded (%d -> %d), want the local tier", before, n)
	}
	f.requireLocalBody(t, "doc", "owner v2")

	// The reader's PUT must reach upstream and be refused there.
	before = f.forwards.Load()
	w := f.do(t, http.MethodPut, "doc", "pwned", writeAuthzReaderKey, writeAuthzReaderSecret)
	if w.Code != http.StatusForbidden {
		t.Fatalf("reader PUT = %d, want 403: a read grant authorized a local-tier write", w.Code)
	}
	if n := f.forwards.Load(); n != before+1 {
		t.Fatalf("reader PUT forwards = %d, want %d (upstream must authorize it)", n, before+1)
	}
	f.requireLocalBody(t, "doc", "owner v2")

	// So must the reader's DELETE. Upstream's 403 also revoked its read grant,
	// so re-grant to show the DELETE gate does not rest on the revocation.
	f.authz.Grant(writeAuthzReaderKey, writeAuthzBucket)
	before = f.forwards.Load()
	w = f.do(t, http.MethodDelete, "doc", "", writeAuthzReaderKey, writeAuthzReaderSecret)
	if w.Code != http.StatusForbidden {
		t.Fatalf("reader DELETE = %d, want 403: a read grant authorized a local-tier delete", w.Code)
	}
	if n := f.forwards.Load(); n != before+1 {
		t.Fatalf("reader DELETE forwards = %d, want %d (upstream must authorize it)", n, before+1)
	}
	f.requireLocalBody(t, "doc", "owner v2")
	if f.authz.IsWriteAuthorized(writeAuthzReaderKey, writeAuthzBucket, auth.WritePutObject) ||
		f.authz.IsWriteAuthorized(writeAuthzReaderKey, writeAuthzBucket, auth.WriteDeleteObject) {
		t.Fatal("a refused write recorded a write grant")
	}
}

// The writer's first DELETE forwards, since only upstream can authorize it;
// once accepted there the local-tier copy is removed and later DELETEs are
// served locally.
func TestTieredWriteGrantLearnedFromUpstreamDelete(t *testing.T) {
	f := newWriteAuthzFixture(t)

	f.authz.Grant(writeAuthzWriterKey, writeAuthzBucket)
	f.authz.GrantWrite(writeAuthzWriterKey, writeAuthzBucket, auth.WritePutObject)
	if w := f.do(t, http.MethodPut, "doc", "owner v1", writeAuthzWriterKey, writeAuthzWriterSecret); w.Code != http.StatusOK {
		t.Fatalf("writer PUT = %d, want 200", w.Code)
	}
	f.requireLocalBody(t, "doc", "owner v1")

	before := f.forwards.Load()
	if w := f.do(t, http.MethodDelete, "doc", "", writeAuthzWriterKey, writeAuthzWriterSecret); w.Code != http.StatusNoContent {
		t.Fatalf("writer's first DELETE = %d, want 204", w.Code)
	}
	if n := f.forwards.Load(); n != before+1 {
		t.Fatalf("writer's first DELETE forwards = %d, want %d (upstream authorizes the first delete)", n, before+1)
	}
	if !f.authz.IsWriteAuthorized(writeAuthzWriterKey, writeAuthzBucket, auth.WriteDeleteObject) {
		t.Fatal("upstream-accepted DELETE did not record a DeleteObject grant")
	}
	if w := f.do(t, http.MethodGet, "doc", "", writeAuthzWriterKey, writeAuthzWriterSecret); w.Code != http.StatusNotFound {
		t.Fatalf("GET after forwarded DELETE = %d, want 404 (local copy removed)", w.Code)
	}

	if w := f.do(t, http.MethodPut, "doc", "owner v2", writeAuthzWriterKey, writeAuthzWriterSecret); w.Code != http.StatusOK {
		t.Fatalf("writer PUT v2 = %d, want 200", w.Code)
	}
	before = f.forwards.Load()
	if w := f.do(t, http.MethodDelete, "doc", "", writeAuthzWriterKey, writeAuthzWriterSecret); w.Code != http.StatusNoContent {
		t.Fatalf("writer's second DELETE = %d, want 204", w.Code)
	}
	if n := f.forwards.Load(); n != before {
		t.Fatalf("writer's second DELETE forwarded (%d -> %d), want the local tier", before, n)
	}
	if w := f.do(t, http.MethodGet, "doc", "", writeAuthzWriterKey, writeAuthzWriterSecret); w.Code != http.StatusNotFound {
		t.Fatalf("GET after local DELETE = %d, want 404", w.Code)
	}
}

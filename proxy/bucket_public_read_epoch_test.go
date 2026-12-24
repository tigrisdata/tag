package proxy

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	cacheclient "github.com/tigrisdata/ocache/client"
	ocachecoordinator "github.com/tigrisdata/ocache/coordinator"
	"github.com/tigrisdata/tag/auth"
	"github.com/tigrisdata/tag/cache"
	"github.com/tigrisdata/tag/config"
	"github.com/tigrisdata/tag/metrics"
)

type countingEpochCacheClient struct {
	cacheclient.CacheClient
	epochKey      string
	epochGets     atomic.Int64
	epochPuts     atomic.Int64
	failGetErr    atomic.Pointer[error]
	failPutCount  atomic.Int64
	putErr        error
	onEpochPut    func()
	metaPutNotify chan struct{}
}

func (c *countingEpochCacheClient) Get(ctx context.Context, key string) ([]byte, error) {
	if key == c.epochKey {
		c.epochGets.Add(1)
		if errPtr := c.failGetErr.Load(); errPtr != nil && *errPtr != nil {
			return nil, *errPtr
		}
	}
	return c.CacheClient.Get(ctx, key)
}

func (c *countingEpochCacheClient) Put(ctx context.Context, key string, data []byte, ttlSeconds int64) error {
	if key == c.epochKey {
		c.epochPuts.Add(1)
		if c.failPutCount.Add(-1) >= 0 {
			return c.putErr
		}
		err := c.CacheClient.Put(ctx, key, data, ttlSeconds)
		if err == nil && c.onEpochPut != nil {
			c.onEpochPut()
		}
		return err
	}
	err := c.CacheClient.Put(ctx, key, data, ttlSeconds)
	if err == nil && c.metaPutNotify != nil && len(key) >= 5 && key[:5] == "meta|" {
		select {
		case c.metaPutNotify <- struct{}{}:
		default:
		}
	}
	return err
}

func (c *countingEpochCacheClient) PutIfVersion(ctx context.Context, key string, data []byte, ttlSeconds int64, expected uint64) (uint64, error) {
	v, err := c.CacheClient.PutIfVersion(ctx, key, data, ttlSeconds, expected)
	if err == nil && c.metaPutNotify != nil && len(key) >= 5 && key[:5] == "meta|" {
		select {
		case c.metaPutNotify <- struct{}{}:
		default:
		}
	}
	return v, err
}

func newAnonymousLocalAuthForwarder(t *testing.T, upstreamURL string) (RequestForwarder, *auth.DerivedKeyStore, *auth.AuthzCache) {
	t.Helper()
	derivedKeys := auth.NewDerivedKeyStore(auth.DefaultDerivedKeyTTL)
	authzCache := auth.NewAuthzCache(auth.DefaultAuthzCacheTTL)
	unwrapper, err := auth.NewKeyUnwrapper("test-proxy-secret")
	if err != nil {
		t.Fatalf("NewKeyUnwrapper() error = %v", err)
	}
	fwd := NewForwarder(
		nil,
		upstreamURL,
		"auto",
		10,
		auth.NewProxySigner("test-proxy-access", "test-proxy-secret"),
		&LocalAuthConfig{
			DerivedKeyStore: derivedKeys,
			Validator:       auth.NewRequestValidator(derivedKeys),
			KeyUnwrapper:    unwrapper,
			AuthzCache:      authzCache,
		},
	)
	return fwd, derivedKeys, authzCache
}

func waitMetaCached(t *testing.T, c *cache.Cache, bucket, key string) *cache.CachedObjectMeta {
	t.Helper()
	deadline := time.After(3 * time.Second)
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		if meta, found, err := c.GetMeta(context.Background(), bucket, key); err == nil && found && meta != nil {
			return meta
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for cached meta %s/%s", bucket, key)
		case <-ticker.C:
		}
	}
}

func TestBucketPublicReadRevocation_MidFlightAnonymousPopulateFenced(t *testing.T) {
	const (
		bucket = "race-policy-bucket"
		key    = "secret.txt"
		body   = "secret-payload"
	)

	var bucketPublic atomic.Bool
	bucketPublic.Store(true)

	inFlightStarted := make(chan struct{})
	releaseInFlight := make(chan struct{})
	var firstGetSeen atomic.Bool

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete && r.URL.Query().Has("policy") {
			bucketPublic.Store(false)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			if firstGetSeen.CompareAndSwap(false, true) {
				close(inFlightStarted)
				<-releaseInFlight
				w.Header().Set("Content-Type", "text/plain")
				w.Header().Set("ETag", `"v1"`)
				w.Header().Set("Content-Length", strconv.Itoa(len(body)))
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, body)
				return
			}
			if !bucketPublic.Load() && r.Header.Get("Authorization") == "" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.Header().Set("ETag", `"v1"`)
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

	cfg := config.NewDefault()
	cfg.Upstream.Endpoint = upstream.URL
	mem := cacheclient.NewMemoryCache()
	store := cache.NewCacheWithClient(mem, &cfg.Cache)
	fwd, _, _ := newAnonymousLocalAuthForwarder(t, upstream.URL)
	svc := NewService(fwd, store, cfg)

	getDone := make(chan error, 1)
	var released atomic.Bool
	releaseOnce := func() {
		if released.CompareAndSwap(false, true) {
			close(releaseInFlight)
		}
	}
	t.Cleanup(func() {
		releaseOnce()
		for range getDone {
		}
		svc.Stop()
	})

	// 1. Start an anonymous GET while bucket is public; pause inside upstream.
	go func() {
		defer close(getDone)
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
		getDone <- svc.HandleGetObject(rec, req)
	}()

	select {
	case <-inFlightStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for in-flight anonymous GET to reach upstream")
	}

	// 2. Revoke bucket policy through TAG while the anonymous GET is mid-flight.
	revokeRec := httptest.NewRecorder()
	revokeReq := httptest.NewRequest(http.MethodDelete, "/"+bucket+"?policy", nil)
	if err := svc.HandleBucketAccessMutation(revokeRec, revokeReq); err != nil {
		t.Fatalf("HandleBucketAccessMutation() error = %v", err)
	}
	if revokeRec.Code != http.StatusNoContent {
		t.Fatalf("revocation status = %d, want 204", revokeRec.Code)
	}

	// 3. Release the pre-revocation anonymous GET so it finishes and caches metadata
	// AFTER the revocation completed.
	releaseOnce()
	select {
	case err := <-getDone:
		if err != nil {
			t.Fatalf("in-flight HandleGetObject() error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for in-flight GET to complete")
	}

	meta := waitMetaCached(t, store, bucket, key)
	if meta.PublicReadEpoch != 0 {
		t.Fatalf("in-flight meta.PublicReadEpoch = %d, want 0 (pre-revocation epoch)", meta.PublicReadEpoch)
	}

	// 4. Subsequent anonymous GET and HEAD must be fenced by the newer epoch and
	// forwarded to upstream, returning 403 Forbidden instead of serving the cached body.
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(method, "/"+bucket+"/"+key, nil)
		var err error
		if method == http.MethodGet {
			err = svc.HandleGetObject(rec, req)
		} else {
			err = svc.HandleHeadObject(rec, req)
		}
		if err != nil {
			t.Fatalf("post-revocation %s error = %v", method, err)
		}
		if rec.Code != http.StatusForbidden {
			t.Errorf("post-revocation anonymous %s status = %d (X-Cache=%q), want 403",
				method, rec.Code, rec.Header().Get(XCacheHeader))
		}
		if bytes.Contains(rec.Body.Bytes(), []byte(body)) {
			t.Errorf("post-revocation anonymous %s leaked cached body", method)
		}
	}
}

func TestBucketPublicReadRevocation_Revalidation200MidFlightFenced(t *testing.T) {
	const (
		bucket = "race-reval-bucket"
		key    = "doc.txt"
		v1Body = "version-one"
		v2Body = "version-two-secret"
	)

	var bucketPublic atomic.Bool
	bucketPublic.Store(true)
	revalStarted := make(chan struct{})
	releaseReval := make(chan struct{})
	var revalSeen atomic.Bool

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete && r.URL.Query().Has("policy") {
			bucketPublic.Store(false)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.Header.Get("If-None-Match") != "" && revalSeen.CompareAndSwap(false, true) {
			close(revalStarted)
			<-releaseReval
			w.Header().Set("Content-Type", "text/plain")
			w.Header().Set("ETag", `"v2"`)
			w.Header().Set("Content-Length", strconv.Itoa(len(v2Body)))
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, v2Body)
			return
		}
		if !bucketPublic.Load() && r.Header.Get("Authorization") == "" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.Header().Set("ETag", `"v1"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(v1Body)))
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, v1Body)
		}
	}))
	defer upstream.Close()

	cfg := config.NewDefault()
	cfg.Upstream.Endpoint = upstream.URL
	mem := cacheclient.NewMemoryCache()
	store := cache.NewCacheWithClient(mem, &cfg.Cache)
	fwd, _, _ := newAnonymousLocalAuthForwarder(t, upstream.URL)
	svc := NewService(fwd, store, cfg)

	// Warm v1 while bucket is public.
	warmRec := httptest.NewRecorder()
	if err := svc.HandleGetObject(warmRec, httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)); err != nil {
		t.Fatalf("warm GET error = %v", err)
	}
	waitMetaCached(t, store, bucket, key)

	revalDone := make(chan error, 1)
	var released atomic.Bool
	releaseOnce := func() {
		if released.CompareAndSwap(false, true) {
			close(releaseReval)
		}
	}
	t.Cleanup(func() {
		releaseOnce()
		for range revalDone {
		}
		svc.Stop()
	})

	// Start anonymous no-cache revalidation; pause upstream's 200 response.
	go func() {
		defer close(revalDone)
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)
		req.Header.Set("Cache-Control", "no-cache")
		revalDone <- svc.HandleGetObject(rec, req)
	}()

	select {
	case <-revalStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for conditional revalidation request")
	}

	// Revoke bucket policy while revalidation 200 is in flight.
	revokeRec := httptest.NewRecorder()
	if err := svc.HandleBucketAccessMutation(revokeRec, httptest.NewRequest(http.MethodDelete, "/"+bucket+"?policy", nil)); err != nil {
		t.Fatalf("HandleBucketAccessMutation() error = %v", err)
	}

	releaseOnce()
	select {
	case err := <-revalDone:
		if err != nil {
			t.Fatalf("revalidation HandleGetObject() error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for revalidation to finish")
	}

	// Wait for v2 metadata to land (if written), then assert anonymous GET/HEAD get 403.
	deadline := time.After(2 * time.Second)
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		if meta, found, err := store.GetMeta(context.Background(), bucket, key); err == nil && found && meta.ETag == `"v2"` {
			break
		}
		select {
		case <-deadline:
			t.Fatal("timed out waiting for v2 metadata commit")
		case <-ticker.C:
		}
	}

	for _, method := range []string{http.MethodGet, http.MethodHead} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(method, "/"+bucket+"/"+key, nil)
		var err error
		if method == http.MethodGet {
			err = svc.HandleGetObject(rec, req)
		} else {
			err = svc.HandleHeadObject(rec, req)
		}
		if err != nil {
			t.Fatalf("post-revocation %s error = %v", method, err)
		}
		if rec.Code != http.StatusForbidden {
			t.Errorf("post-revocation anonymous %s status = %d (X-Cache=%q), want 403",
				method, rec.Code, rec.Header().Get(XCacheHeader))
		}
	}
}

func TestBucketPublicReadRevocation_FailClosedOnEpochReadError(t *testing.T) {
	const (
		bucket = "fail-closed-bucket"
		key    = "item.txt"
		body   = "cached-item"
	)

	var upstreamHits atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer upstream.Close()

	cfg := config.NewDefault()
	cfg.Upstream.Endpoint = upstream.URL
	mem := cacheclient.NewMemoryCache()
	cc := &countingEpochCacheClient{
		CacheClient: mem,
		epochKey:    cache.MakeBucketPublicReadEpochKey(bucket),
	}
	store := cache.NewCacheWithClient(cc, &cfg.Cache)

	// Seed a public-read entry with epoch 0.
	meta := &cache.CachedObjectMeta{
		Bucket:        bucket,
		Key:           key,
		ETag:          `"e1"`,
		ContentLength: int64(len(body)),
		StatusCode:    http.StatusOK,
		ACL:           "public-read",
	}
	if err := store.PutBodyStream(context.Background(), bucket, key, meta.ETag, bytes.NewReader([]byte(body)), 60); err != nil {
		t.Fatalf("PutBodyStream error = %v", err)
	}
	if wrote, err := store.PutMetaIfVersion(context.Background(), bucket, key, meta, 60, cache.VersionAny); err != nil || !wrote {
		t.Fatalf("PutMetaIfVersion = (%v, %v)", wrote, err)
	}

	// Inject routing error containing "not found" text (ErrNodeNotFound).
	routingErr := ocachecoordinator.ErrNodeNotFound
	cc.failGetErr.Store(&routingErr)

	fwd, _, _ := newAnonymousLocalAuthForwarder(t, upstream.URL)
	svc := NewService(fwd, store, cfg)
	defer svc.Stop()

	// Both GET and HEAD must fail closed (skip cache and consult upstream -> 403).
	recGet := httptest.NewRecorder()
	if err := svc.HandleGetObject(recGet, httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil)); err != nil {
		t.Fatalf("HandleGetObject error = %v", err)
	}
	if recGet.Code != http.StatusForbidden {
		t.Errorf("GET with epoch routing error status = %d, want 403", recGet.Code)
	}

	recHead := httptest.NewRecorder()
	if err := svc.HandleHeadObject(recHead, httptest.NewRequest(http.MethodHead, "/"+bucket+"/"+key, nil)); err != nil {
		t.Fatalf("HandleHeadObject error = %v", err)
	}
	if recHead.Code != http.StatusForbidden {
		t.Errorf("HEAD with epoch routing error status = %d, want 403", recHead.Code)
	}
	if upstreamHits.Load() != 2 {
		t.Errorf("upstream hits = %d, want 2", upstreamHits.Load())
	}

	// On an anonymous GET 200 miss when epoch read fails, TAG must NOT cache an
	// un-fenced public-read entry.
	upstream2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"e2"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, body)
	}))
	defer upstream2.Close()

	cfg2 := config.NewDefault()
	cfg2.Upstream.Endpoint = upstream2.URL
	fwd2, _, _ := newAnonymousLocalAuthForwarder(t, upstream2.URL)
	svc2 := NewService(fwd2, store, cfg2)
	defer svc2.Stop()

	recMiss := httptest.NewRecorder()
	if err := svc2.HandleGetObject(recMiss, httptest.NewRequest(http.MethodGet, "/"+bucket+"/uncached.txt", nil)); err != nil {
		t.Fatalf("HandleGetObject(miss) error = %v", err)
	}
	if recMiss.Code != http.StatusOK {
		t.Fatalf("HandleGetObject(miss) status = %d, want 200", recMiss.Code)
	}
	svc2.Stop()
	if _, found, err := store.GetMeta(context.Background(), bucket, "uncached.txt"); err != nil || found {
		t.Errorf("expected un-fenced anonymous entry not to be cached on epoch read error, got found=%v err=%v", found, err)
	}
}

func TestBucketPublicReadRevocation_RetryMetricsAndResponseWriterContract(t *testing.T) {
	const bucket = "retry-metrics-bucket"

	t.Run("transient_put_failure_retries_once_and_records_success", func(t *testing.T) {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		}))
		defer upstream.Close()

		cfg := config.NewDefault()
		cfg.Upstream.Endpoint = upstream.URL
		cc := &countingEpochCacheClient{
			CacheClient: cacheclient.NewMemoryCache(),
			epochKey:    cache.MakeBucketPublicReadEpochKey(bucket),
			putErr:      errors.New("transient backend error"),
		}
		cc.failPutCount.Store(1) // first Put fails, retry succeeds
		store := cache.NewCacheWithClient(cc, &cfg.Cache)
		fwd, _, _ := newAnonymousLocalAuthForwarder(t, upstream.URL)
		svc := NewService(fwd, store, cfg)
		defer svc.Stop()

		beforeSuccess := testutil.ToFloat64(metrics.CacheOperations.WithLabelValues("delete", "success"))
		beforeError := testutil.ToFloat64(metrics.CacheOperations.WithLabelValues("delete", "error"))

		rec := httptest.NewRecorder()
		if err := svc.HandleBucketAccessMutation(rec, httptest.NewRequest(http.MethodDelete, "/"+bucket+"?policy", nil)); err != nil {
			t.Fatalf("HandleBucketAccessMutation error = %v", err)
		}
		if rec.Code != http.StatusNoContent {
			t.Fatalf("status = %d, want 204", rec.Code)
		}
		if cc.epochPuts.Load() != 2 {
			t.Errorf("epoch Put attempts = %d, want 2", cc.epochPuts.Load())
		}
		if ep, err := store.GetBucketPublicReadEpoch(context.Background(), bucket); err != nil || ep == 0 {
			t.Errorf("epoch after retry = (%d, %v), want non-zero", ep, err)
		}
		afterSuccess := testutil.ToFloat64(metrics.CacheOperations.WithLabelValues("delete", "success"))
		afterError := testutil.ToFloat64(metrics.CacheOperations.WithLabelValues("delete", "error"))
		if afterSuccess != beforeSuccess+1 || afterError != beforeError {
			t.Errorf("metrics delta = (success=%.0f, error=%.0f), want (1, 0)",
				afterSuccess-beforeSuccess, afterError-beforeError)
		}
	})

	t.Run("persistent_put_failure_records_error_metric", func(t *testing.T) {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer upstream.Close()

		cfg := config.NewDefault()
		cfg.Upstream.Endpoint = upstream.URL
		cc := &countingEpochCacheClient{
			CacheClient: cacheclient.NewMemoryCache(),
			epochKey:    cache.MakeBucketPublicReadEpochKey(bucket),
			putErr:      errors.New("persistent backend error"),
		}
		cc.failPutCount.Store(10)
		store := cache.NewCacheWithClient(cc, &cfg.Cache)
		fwd, _, _ := newAnonymousLocalAuthForwarder(t, upstream.URL)
		svc := NewService(fwd, store, cfg)
		defer svc.Stop()

		beforeSuccess := testutil.ToFloat64(metrics.CacheOperations.WithLabelValues("delete", "success"))
		beforeError := testutil.ToFloat64(metrics.CacheOperations.WithLabelValues("delete", "error"))

		rec := httptest.NewRecorder()
		if err := svc.HandleBucketAccessMutation(rec, httptest.NewRequest(http.MethodPut, "/"+bucket+"?policy", nil)); err != nil {
			t.Fatalf("HandleBucketAccessMutation error = %v", err)
		}
		if cc.epochPuts.Load() != 2 {
			t.Errorf("epoch Put attempts = %d, want 2", cc.epochPuts.Load())
		}
		afterSuccess := testutil.ToFloat64(metrics.CacheOperations.WithLabelValues("delete", "success"))
		afterError := testutil.ToFloat64(metrics.CacheOperations.WithLabelValues("delete", "error"))
		if afterSuccess != beforeSuccess || afterError != beforeError+1 {
			t.Errorf("metrics delta = (success=%.0f, error=%.0f), want (0, 1)",
				afterSuccess-beforeSuccess, afterError-beforeError)
		}
	})

	t.Run("writer_handles_1xx_4xx_body_and_ordering", func(t *testing.T) {
		var order []string
		baseRec := httptest.NewRecorder()
		rw := &bucketAccessRevokingWriter{
			ResponseWriter: &orderingRecorder{
				ResponseWriter: baseRec,
				onWriteHeader: func(code int) {
					order = append(order, "header:"+strconv.Itoa(code))
				},
			},
			revoke: func() {
				order = append(order, "revoke")
			},
		}
		rw.WriteHeader(http.StatusContinue)
		rw.WriteHeader(http.StatusNoContent)
		_, _ = rw.Write([]byte("ignored"))

		wantOrder := []string{"header:100", "revoke", "header:204"}
		if len(order) != len(wantOrder) {
			t.Fatalf("order = %v, want %v", order, wantOrder)
		}
		for i := range wantOrder {
			if order[i] != wantOrder[i] {
				t.Errorf("order[%d] = %q, want %q (full=%v)", i, order[i], wantOrder[i], order)
			}
		}

		// 403 followed by XML error body must never trigger revoke.
		var revokedOn403 bool
		rw403 := &bucketAccessRevokingWriter{
			ResponseWriter: httptest.NewRecorder(),
			revoke: func() {
				revokedOn403 = true
			},
		}
		rw403.WriteHeader(http.StatusContinue)
		rw403.WriteHeader(http.StatusForbidden)
		_, _ = rw403.Write([]byte(`<Error><Code>AccessDenied</Code></Error>`))
		if revokedOn403 {
			t.Fatal("403 with body unexpectedly triggered revocation")
		}
	})
}

type orderingRecorder struct {
	http.ResponseWriter
	onWriteHeader func(code int)
}

func (o *orderingRecorder) WriteHeader(code int) {
	o.onWriteHeader(code)
	o.ResponseWriter.WriteHeader(code)
}

func TestBucketPublicReadRevocation_AuthenticatedCacheHitSkipsEpochLookup(t *testing.T) {
	const (
		bucket = "auth-hotpath-bucket"
		body   = "hello-world"
	)

	cfg := config.NewDefault()
	cc := &countingEpochCacheClient{
		CacheClient: cacheclient.NewMemoryCache(),
		epochKey:    cache.MakeBucketPublicReadEpochKey(bucket),
	}
	store := cache.NewCacheWithClient(cc, &cfg.Cache)

	for _, tc := range []struct {
		key string
		acl string
	}{
		{key: "private.txt", acl: ""},
		{key: "public.txt", acl: "public-read"},
	} {
		meta := &cache.CachedObjectMeta{
			Bucket:        bucket,
			Key:           tc.key,
			ETag:          `"e1"`,
			ContentLength: int64(len(body)),
			StatusCode:    http.StatusOK,
			ACL:           tc.acl,
		}
		if err := store.PutBodyStream(context.Background(), bucket, tc.key, meta.ETag, bytes.NewReader([]byte(body)), 60); err != nil {
			t.Fatalf("PutBodyStream error = %v", err)
		}
		if wrote, err := store.PutMetaIfVersion(context.Background(), bucket, tc.key, meta, 60, cache.VersionAny); err != nil || !wrote {
			t.Fatalf("PutMetaIfVersion = (%v, %v)", wrote, err)
		}
	}

	svc := NewService(&mockForwarder{}, store, cfg)
	defer svc.Stop()

	for _, key := range []string{"private.txt", "public.txt"} {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			req := httptest.NewRequest(method, "/"+bucket+"/"+key, nil)
			req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=ak/20260101/auto/s3/aws4_request, SignedHeaders=host, Signature=deadbeef")
			rec := httptest.NewRecorder()
			var err error
			if method == http.MethodGet {
				err = svc.HandleGetObject(rec, req)
			} else {
				err = svc.HandleHeadObject(rec, req)
			}
			if err != nil {
				t.Fatalf("authenticated %s %s error = %v", method, key, err)
			}
			if rec.Code != http.StatusOK || rec.Header().Get(XCacheHeader) != XCacheHit {
				t.Fatalf("authenticated %s %s = (status=%d, X-Cache=%q), want (200, HIT)",
					method, key, rec.Code, rec.Header().Get(XCacheHeader))
			}
		}
	}

	if got := cc.epochGets.Load(); got != 0 {
		t.Fatalf("authenticated cached GET/HEAD performed %d epoch lookups, want 0", got)
	}
}

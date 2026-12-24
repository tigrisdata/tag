package cache

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	cacheclient "github.com/tigrisdata/ocache/client"
	ocachecoordinator "github.com/tigrisdata/ocache/coordinator"
	ocachestorageerrors "github.com/tigrisdata/ocache/storage/errors"
	"github.com/tigrisdata/tag/config"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type epochTestClient struct {
	cacheclient.CacheClient
	getErr  error
	getData []byte
	getRaw  bool
	putErr  error
	lastKey string
	lastTTL int64
}

func (c *epochTestClient) Get(ctx context.Context, key string) ([]byte, error) {
	if c.getRaw {
		return c.getData, c.getErr
	}
	if c.getErr != nil {
		return nil, c.getErr
	}
	return c.CacheClient.Get(ctx, key)
}

func (c *epochTestClient) Put(ctx context.Context, key string, data []byte, ttlSeconds int64) error {
	c.lastKey = key
	c.lastTTL = ttlSeconds
	if c.putErr != nil {
		return c.putErr
	}
	return c.CacheClient.Put(ctx, key, data, ttlSeconds)
}

func TestBucketPublicReadEpoch_AbsentRevokeAndRoundTrip(t *testing.T) {
	ctx := context.Background()
	mem := cacheclient.NewMemoryCache()
	client := &epochTestClient{CacheClient: mem}
	cfg := config.NewDefault()
	cfg.Cache.TTL = 120 * time.Second
	cfg.Cache.SizeThreshold = 64 * 1024 * 1024
	c := NewCacheWithClient(client, &cfg.Cache)

	// Absent bucket reports epoch 0 with no error.
	got, err := c.GetBucketPublicReadEpoch(ctx, "bucket-a")
	if err != nil {
		t.Fatalf("GetBucketPublicReadEpoch(absent) error = %v", err)
	}
	if got != 0 {
		t.Fatalf("GetBucketPublicReadEpoch(absent) = %d, want 0", got)
	}

	// First revocation writes a non-zero epoch with TTL outliving meta + populate window.
	first, err := c.RevokeBucketPublicRead(ctx, "bucket-a")
	if err != nil {
		t.Fatalf("RevokeBucketPublicRead(first) error = %v", err)
	}
	if first == 0 {
		t.Fatal("RevokeBucketPublicRead(first) returned 0, want non-zero")
	}
	wantKey := MakeBucketPublicReadEpochKey("bucket-a")
	if client.lastKey != wantKey {
		t.Errorf("Put key = %q, want %q", client.lastKey, wantKey)
	}
	wantTTL := int64(120) + TombstoneTTLSeconds(cfg.Cache.SizeThreshold)
	if client.lastTTL != wantTTL {
		t.Errorf("Put TTL = %d, want %d", client.lastTTL, wantTTL)
	}

	got, err = c.GetBucketPublicReadEpoch(ctx, "bucket-a")
	if err != nil || got != first {
		t.Fatalf("GetBucketPublicReadEpoch(after first) = (%d, %v), want (%d, nil)", got, err, first)
	}

	// Unrelated bucket remains at epoch 0.
	other, err := c.GetBucketPublicReadEpoch(ctx, "bucket-b")
	if err != nil || other != 0 {
		t.Fatalf("GetBucketPublicReadEpoch(bucket-b) = (%d, %v), want (0, nil)", other, err)
	}

	// Second revocation advances to a distinct non-zero epoch.
	second, err := c.RevokeBucketPublicRead(ctx, "bucket-a")
	if err != nil {
		t.Fatalf("RevokeBucketPublicRead(second) error = %v", err)
	}
	if second == 0 || second == first {
		t.Fatalf("RevokeBucketPublicRead(second) = %d, want non-zero != %d", second, first)
	}
	got, err = c.GetBucketPublicReadEpoch(ctx, "bucket-a")
	if err != nil || got != second {
		t.Fatalf("GetBucketPublicReadEpoch(after second) = (%d, %v), want (%d, nil)", got, err, second)
	}

	// Disabled cache is a no-op.
	disabled := NewDisabledCache()
	if ep, err := disabled.GetBucketPublicReadEpoch(ctx, "bucket-a"); err != nil || ep != 0 {
		t.Fatalf("disabled GetBucketPublicReadEpoch = (%d, %v), want (0, nil)", ep, err)
	}
	if ep, err := disabled.RevokeBucketPublicRead(ctx, "bucket-a"); err != nil || ep != 0 {
		t.Fatalf("disabled RevokeBucketPublicRead = (%d, %v), want (0, nil)", ep, err)
	}

	// CachedObjectMeta JSON round-trip preserves PublicReadEpoch.
	meta := &CachedObjectMeta{
		Bucket:          "bucket-a",
		Key:             "obj.txt",
		StatusCode:      http.StatusOK,
		ACL:             "public-read",
		PublicReadEpoch: second,
	}
	raw, err := json.Marshal(meta)
	if err != nil {
		t.Fatalf("json.Marshal(meta) error = %v", err)
	}
	var decoded CachedObjectMeta
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("json.Unmarshal(meta) error = %v", err)
	}
	if decoded.PublicReadEpoch != second {
		t.Fatalf("decoded.PublicReadEpoch = %d, want %d", decoded.PublicReadEpoch, second)
	}
}

func TestBucketPublicReadEpoch_TypedNotFoundAndFailClosed(t *testing.T) {
	ctx := context.Background()

	absentCases := []struct {
		name string
		data []byte
		err  error
	}{
		{
			name: "grpc_not_found",
			err:  status.Error(codes.NotFound, "key not found"),
		},
		{
			name: "storage_not_found",
			err:  ocachestorageerrors.NewNotFoundError("get", "pubepoch|b"),
		},
		{
			name: "nil_data_nil_error",
		},
	}

	for _, tc := range absentCases {
		t.Run("absent_"+tc.name, func(t *testing.T) {
			client := &epochTestClient{
				CacheClient: cacheclient.NewMemoryCache(),
				getRaw:      true,
				getData:     tc.data,
				getErr:      tc.err,
			}
			c := NewCacheWithClient(client, &config.NewDefault().Cache)
			got, err := c.GetBucketPublicReadEpoch(ctx, "b")
			if err != nil || got != 0 {
				t.Fatalf("GetBucketPublicReadEpoch() = (%d, %v), want (0, nil)", got, err)
			}
		})
	}

	zeroBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(zeroBytes, 0)

	failClosedCases := []struct {
		name string
		data []byte
		err  error
	}{
		{
			name: "routing_node_not_found",
			err:  ocachecoordinator.ErrNodeNotFound,
		},
		{
			name: "plain_text_not_found",
			err:  errors.New("cluster ring node not found"),
		},
		{
			name: "grpc_unavailable",
			err:  status.Error(codes.Unavailable, "peer down"),
		},
		{
			name: "context_deadline",
			err:  context.DeadlineExceeded,
		},
		{
			name: "empty_value",
			data: []byte{},
		},
		{
			name: "short_value",
			data: []byte{1, 2, 3, 4},
		},
		{
			name: "long_value",
			data: []byte{1, 2, 3, 4, 5, 6, 7, 8, 9},
		},
		{
			name: "zero_epoch",
			data: zeroBytes,
		},
	}

	for _, tc := range failClosedCases {
		t.Run("fail_closed_"+tc.name, func(t *testing.T) {
			client := &epochTestClient{
				CacheClient: cacheclient.NewMemoryCache(),
				getRaw:      true,
				getData:     tc.data,
				getErr:      tc.err,
			}
			c := NewCacheWithClient(client, &config.NewDefault().Cache)
			if got, err := c.GetBucketPublicReadEpoch(ctx, "b"); err == nil {
				t.Fatalf("GetBucketPublicReadEpoch() = (%d, nil), want non-nil error", got)
			}
		})
	}

	t.Run("revoke_propagates_put_error", func(t *testing.T) {
		wantErr := errors.New("backend write failed")
		client := &epochTestClient{
			CacheClient: cacheclient.NewMemoryCache(),
			putErr:      wantErr,
		}
		c := NewCacheWithClient(client, &config.NewDefault().Cache)
		if _, err := c.RevokeBucketPublicRead(ctx, "b"); !errors.Is(err, wantErr) {
			t.Fatalf("RevokeBucketPublicRead() error = %v, want %v", err, wantErr)
		}
	})
}

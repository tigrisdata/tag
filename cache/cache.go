package cache

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/rs/zerolog/log"
	cacheclient "github.com/tigrisdata/ocache/client"
	"github.com/tigrisdata/ocache/coordinator"
	ocachestorageerrors "github.com/tigrisdata/ocache/storage/errors"
	"github.com/tigrisdata/tag/config"
	"github.com/tigrisdata/tag/metrics"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// localityChecker is an optional CacheClient capability: it reports whether a
// key is owned by the local node (a read is served from local storage) or must
// be pulled from a peer over gRPC. The embedded ocache cluster client
// implements it; clients that cannot tell simply do not, in which case serve
// locality is left unrecorded.
type localityChecker interface {
	IsLocal(key string) bool
}

// blockBytePutter is an optional CacheClient capability for a fully staged block.
// A client returns handled=false when its deployment-specific byte path cannot
// safely accept the request; Cache then uses the normal CacheClient path.
type blockBytePutter interface {
	PutBlockBytes(ctx context.Context, key string, data []byte, ttlSeconds int64) (handled bool, err error)
}

// ErrNotFound indicates the key was not found in the cache.
var ErrNotFound = errors.New("not found in cache")

// ErrInferredNotFound marks a body-read error that matched the legacy not-found
// text fallback without a typed absence signal. Returned wrappers carrying it
// also match ErrNotFound for existing proxy and block-cache callers; authoritative
// whole-body decisions must treat the marker as an error.
var ErrInferredNotFound = errors.New("body absence inferred from error text")

// ErrCacheDisabled indicates the cache is disabled.
var ErrCacheDisabled = errors.New("cache is disabled")

// Cache wraps ocache client for TAG.
type Cache struct {
	client     cacheclient.CacheClient
	defaultTTL int64 // seconds
	enabled    bool
	closed     bool // coord is the meta-key ordering strategy: legacy tombstones (default)
	// or CAS fences/versions. Selected once at construction; see coordinator.go.
	coord metaCoordinator
	// maxDiskUsage is the configured disk cap (0 = none); DiskUsageRatio
	// reports tracked usage against it when the client can report usage.
	maxDiskUsage int64
	// populateWindowTTL bounds the longest in-flight populate so bucket
	// public-read revocation epochs outlive both existing metadata and racing fills.
	populateWindowTTL int64
}

// ErrPopulateShed reports a body write the OWNING store refused because it is
// over its disk shed ratio (cache.populate_shed_disk_ratio, enforced by the
// engine at the owner). The object is intact upstream; callers serve it
// without caching and must never treat this as a cache fault.
var ErrPopulateShed = errors.New("cache populate shed: owner over disk budget")

// SheddableBodyPutter is implemented by clients whose engine can refuse a body
// write at the owning node when that node is over budget (ocache
// PutStreamSheddable). Implementations return ErrPopulateShed for a refusal.
type SheddableBodyPutter interface {
	PutStreamSheddable(ctx context.Context, key string, r io.Reader, ttlSeconds int64) error
}

// OverBudgetClassifier lets a client say which PutStreamSheddable errors are
// the owner's over-budget refusal; putBody reports those as ErrPopulateShed.
// A client that returns ErrPopulateShed itself needs no classifier.
type OverBudgetClassifier interface {
	IsOverBudget(err error) bool
}

// putBody writes a BODY or block key through the sheddable path when the client
// offers one, so an over-budget owner can refuse it before reading the body.
// Metadata, markers and tombstones never go through here: they must always land.
func (c *Cache) putBody(ctx context.Context, key string, r io.Reader, ttlSeconds int64) error {
	p, ok := c.client.(SheddableBodyPutter)
	if !ok {
		return c.client.PutStream(ctx, key, r, ttlSeconds)
	}
	err := p.PutStreamSheddable(ctx, key, r, ttlSeconds)
	if err == nil || errors.Is(err, ErrPopulateShed) {
		return err
	}
	if cl, ok := c.client.(OverBudgetClassifier); ok && cl.IsOverBudget(err) {
		return ErrPopulateShed
	}
	return err
}

// DiskUsageReporter is implemented by cache clients that can report the bytes
// their local store currently holds (the embedded engine's tracked total).
type DiskUsageReporter interface {
	DiskUsageBytes() int64
}

// DiskUsageRatio returns tracked local disk usage as a fraction of the
// configured cap. ok is false when there is no cap or the client cannot report
// usage, in which case callers must not shed on it.
func (c *Cache) DiskUsageRatio() (ratio float64, ok bool) {
	if c == nil || c.maxDiskUsage <= 0 || c.client == nil {
		return 0, false
	}
	r, isReporter := c.client.(DiskUsageReporter)
	if !isReporter {
		return 0, false
	}
	return float64(r.DiskUsageBytes()) / float64(c.maxDiskUsage), true
}

// NewCacheWithClient creates a cache with an injected client.
// This allows tests to use an in-memory cache implementation like cacheclient.NewMemoryCache().
func NewCacheWithClient(client cacheclient.CacheClient, cfg *config.CacheConfig) *Cache {
	ttl := int64(config.DefaultCacheTTL.Seconds())
	enabled := true // Default to enabled
	legacy := true  // Default to the legacy coordinator (see coordinator.go)
	var sizeThreshold, maxDiskUsage int64
	if cfg != nil {
		if cfg.TTL > 0 {
			ttl = int64(cfg.TTL.Seconds())
		}
		enabled = cfg.IsEnabled()
		legacy = cfg.IsLegacyCoordination()
		sizeThreshold = cfg.SizeThreshold
		maxDiskUsage = cfg.MaxDiskUsageBytes
	}
	populateWindowTTL := TombstoneTTLSeconds(sizeThreshold)
	var coord metaCoordinator
	if legacy {
		coord = &legacyCoordinator{client: client, tombstoneTTL: populateWindowTTL}
	} else {
		coord = &casCoordinator{client: client}
	}
	return &Cache{
		client:            client,
		defaultTTL:        ttl,
		enabled:           enabled,
		coord:             coord,
		maxDiskUsage:      maxDiskUsage,
		populateWindowTTL: populateWindowTTL,
	}
}

// NewDisabledCache creates a cache that is disabled.
// All operations return successfully with "not found" or nil results.
func NewDisabledCache() *Cache {
	return &Cache{
		enabled: false,
	}
}

// IsEnabled returns true if the cache is enabled.
func (c *Cache) IsEnabled() bool {
	return c.enabled && !c.closed
}

// ============================================================================
// Two-Key Pattern: Metadata and Body stored separately
// ============================================================================

// VersionAny requests a version-BUMPING unconditional meta write: last-write-
// wins like a plain Put, but implemented as a CAS loop so the row stays
// version-stamped. This upholds the package invariant that NO meta key is ever
// written with a plain Put — a plain Put resets the row to the storage layer's
// legacy version, which blinds DeleteIfETag's version guard for every
// subsequent conditional operation on the key.
const VersionAny = ^uint64(0)

// putMetaVersioned commits the meta bytes through the selected coordinator
// (see coordinator.go for both mechanisms' semantics).
func (c *Cache) putMetaVersioned(ctx context.Context, bucket, key, metaKey string, metaBytes []byte, ttl int64, expected uint64) (bool, error) {
	return c.coord.putMeta(ctx, bucket, key, metaKey, metaBytes, ttl, expected)
}
func (c *Cache) PutWithMeta(ctx context.Context, bucket, key string, meta *CachedObjectMeta, body []byte, ttl int) error {
	if !c.IsEnabled() {
		return nil
	}

	// Objects without an ETag are not cached: bodies are addressed by ETag, and an
	// ETag-less object would share a single unversioned body key that a concurrent
	// overwrite could clobber in place. Callers gate on IsCacheable (which also
	// excludes empty ETags); this is a defensive backstop for direct callers.
	if meta.ETag == "" {
		return nil
	}

	if ttl == 0 {
		ttl = int(c.defaultTTL)
	}

	metaKey := MakeMetaKey(bucket, key)
	bodyKey := MakeBodyKey(bucket, key, meta.ETag)

	// Encode metadata as JSON
	metaBytes, err := meta.Encode()
	if err != nil {
		log.Debug().Err(err).Str("bucket", bucket).Str("key", key).Msg("Cache meta encode error")
		return err
	}

	// Store body FIRST (can be empty for zero-byte objects)
	// This ensures metadata presence guarantees body availability
	if err := c.client.Put(ctx, bodyKey, body, int64(ttl)); err != nil {
		log.Debug().Err(err).Str("bucket", bucket).Str("key", key).Msg("Cache body put error")
		return err
	}

	// Store metadata AFTER body is complete. Version-bumping unconditional:
	// same last-write-wins semantics as before, but the row stays stamped.
	if _, err := c.putMetaVersioned(ctx, bucket, key, metaKey, metaBytes, int64(ttl), VersionAny); err != nil {
		log.Debug().Err(err).Str("bucket", bucket).Str("key", key).Msg("Cache meta put error")
		// Leave the versioned body to age out via TTL rather than deleting it
		// synchronously: a concurrent populate of the same ETag could have a reader
		// streaming this exact body key, and deleting it would truncate that reader.
		// Without a visible meta entry the orphaned body is unreachable until it expires.
		return err
	}

	log.Debug().
		Str("bucket", bucket).
		Str("key", key).
		Int("ttl", ttl).
		Int("meta_size", len(metaBytes)).
		Int("body_size", len(body)).
		Msg("Cached object with metadata")
	return nil
}

// ErrBodyLengthMismatch is returned by PutWithMetaStreamIfVersion when the
// number of body bytes the store consumed differs from meta.ContentLength. The
// metadata is not written in that case, so the entry never becomes visible.
var ErrBodyLengthMismatch = errors.New("cache body length mismatch")

// countingReader counts the bytes read through it.
type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// countingReadSeeker is countingReader for a seekable body. The store retries
// a local put only when the body it is handed implements io.Seeker (rewinding
// it with Seek(0, io.SeekStart) before each attempt), so a plain wrapper would
// silently cost a seekable body — the write-through fill's bytes.Reader — its
// retries. Seek forwards to the body and resets the count to the new absolute
// offset, so a retried attempt counts the bytes once.
type countingReadSeeker struct {
	*countingReader
	s io.Seeker
}

func (c *countingReadSeeker) Seek(offset int64, whence int) (int64, error) {
	pos, err := c.s.Seek(offset, whence)
	if err != nil {
		return pos, err
	}
	c.n = pos
	return pos, nil
}

// newCountingReader wraps body so the bytes the store consumes can be read
// back from the returned countingReader, preserving io.Seeker when body has it.
func newCountingReader(body io.Reader) (io.Reader, *countingReader) {
	counted := &countingReader{r: body}
	if seeker, ok := body.(io.Seeker); ok {
		return &countingReadSeeker{countingReader: counted, s: seeker}, counted
	}
	return counted, counted
}

// PutWithMetaStreamIfVersion is like PutWithMetaStream but commits the
// metadata under the caller's decision-time version precondition (see
// putMetaVersioned): body first, then the meta write that makes the entry
// visible — refused atomically if the entry changed (including a fenced
// delete) since the caller's token was read.
//
// The expected version is the meta write's precondition: a decision-time
// token (live version or absence token) for an ordered populate, VersionAny
// for last-write-wins. 0 is unordered put-if-absent under the CAS
// coordinator but is REFUSED by the legacy coordinator (nothing to order
// against) — production callers always carry a nonzero token.
//
// Returns wrote=true only when the metadata was actually written (the entry
// is now visible). It is false when the write was skipped without error — the
// object was not cacheable (no ETag) or the precondition was lost — so
// callers can distinguish a no-op from a real write.
func (c *Cache) PutWithMetaStreamIfVersion(
	ctx context.Context,
	bucket, key string,
	meta *CachedObjectMeta,
	body io.Reader,
	ttl int,
	expected uint64, // decision-time version precondition for the meta write
) (wrote bool, err error) {
	if !c.IsEnabled() {
		return false, nil
	}

	// Objects without an ETag are not cached: they would share a single
	// unversioned body key (MakeBodyKey(..., "")) that a concurrent overwrite could
	// clobber in place, truncating an in-flight reader — the hazard ETag-versioned
	// bodies exist to prevent. Callers gate on IsCacheable (which excludes empty
	// ETags) before building the stream; this is a backstop matching PutWithMeta.
	// Drain the body first so the producer side of the pipe never blocks.
	if meta.ETag == "" {
		_, _ = io.Copy(io.Discard, body)
		return false, nil
	}

	if ttl == 0 {
		ttl = int(c.defaultTTL)
	}

	metaKey := MakeMetaKey(bucket, key)
	bodyKey := MakeBodyKey(bucket, key, meta.ETag)

	// Encode metadata first (fail fast if encoding fails)
	metaBytes, err := meta.Encode()
	if err != nil {
		log.Debug().Err(err).Str("bucket", bucket).Str("key", key).Msg("Cache meta encode error")
		return false, err
	}

	// Stream body to cache, counting the bytes the store actually consumed so
	// the meta commit below can be refused for a body that does not match the
	// declared length. A seekable body stays seekable so the store keeps its
	// retry-with-rewind for it.
	countedBody, counted := newCountingReader(body)
	if err := c.putBody(ctx, bodyKey, countedBody, int64(ttl)); err != nil {
		if errors.Is(err, ErrPopulateShed) {
			metrics.RecordCachePopulateDiskShed("populate_owner")
			return false, err
		}
		log.Debug().Err(err).Str("bucket", bucket).Str("key", key).Msg("Cache body put error")
		return false, err
	}

	// The body must be exactly ContentLength before the meta makes it visible.
	// This mirrors putBlocksFromStream: a short body means the upstream stream
	// ended (or was cut) before Content-Length, and a long one is a malformed
	// upstream; either way a committed meta would claim a length the stored
	// body does not have, and a later hit would serve truncated or overlong
	// bytes under a full Content-Length. The producer side is responsible for
	// failing the pipe on a cut stream; this guard is the last line of defense
	// when that signal is lost (a store that accepts a short read as EOF, a
	// listener that closed without an error chunk). The versioned body is left
	// to age out via TTL, for the same reason as a lost precondition below.
	if meta.ContentLength >= 0 && counted.n != meta.ContentLength {
		err := fmt.Errorf("%w: wrote %d bytes, Content-Length %d", ErrBodyLengthMismatch, counted.n, meta.ContentLength)
		log.Debug().Err(err).Str("bucket", bucket).Str("key", key).Msg("Cache body length mismatch; meta not written")
		return false, err
	}

	// No tombstone gate: the version precondition below IS the invalidation
	// guard — a fenced delete (or any write) landing after the caller's
	// decision-time token makes this commit lose atomically. On a lost commit
	// the just-written versioned body is left to age out via TTL rather than
	// deleted synchronously: a concurrent populate of the same ETag could have
	// a reader streaming this exact body key, and deleting it would truncate
	// that reader. Without a visible meta entry the orphaned body is
	// unreachable and harmless until it expires.

	// Write metadata AFTER body (makes entry visible), under the version
	// precondition. A lost precondition leaves the newer entry in place and the
	// just-written body to TTL.
	wrote, err = c.putMetaVersioned(ctx, bucket, key, metaKey, metaBytes, int64(ttl), expected)
	if err != nil {
		log.Debug().Err(err).Str("bucket", bucket).Str("key", key).Msg("Cache meta put error")
		// Same rationale as the lost-precondition branch: leave the versioned body to TTL
		// rather than risk truncating a concurrent same-version reader.
		return false, err
	}
	if !wrote {
		return false, nil
	}

	log.Debug().
		Str("bucket", bucket).
		Str("key", key).
		Int("ttl", ttl).
		Int("meta_size", len(metaBytes)).
		Msg("Cached object with metadata (streamed, version-preconditioned)")
	return true, nil
}

// GetMetaWithVersion is GetMeta plus the decision-time TOKEN a subsequent
// commit must carry (semantics per coordinator: a store version in CAS mode,
// a wall-clock stamp in legacy mode). Absent entries return found=false with
// a valid token; callers test found, never token==0.
func (c *Cache) GetMetaWithVersion(ctx context.Context, bucket, key string) (*CachedObjectMeta, uint64, bool, error) {
	if !c.IsEnabled() {
		return nil, 0, false, nil
	}
	return c.coord.getMetaWithVersion(ctx, bucket, key)
}
func (c *Cache) GetMeta(ctx context.Context, bucket, key string) (*CachedObjectMeta, bool, error) {
	if !c.IsEnabled() {
		return nil, false, nil
	}

	metaKey := MakeMetaKey(bucket, key)

	// Get metadata
	metaBytes, err := c.client.Get(ctx, metaKey)
	if err != nil {
		if isNotFoundError(err) {
			log.Debug().Str("bucket", bucket).Str("key", key).Msg("Cache miss (meta only)")
			return nil, false, nil
		}
		log.Debug().Err(err).Str("bucket", bucket).Str("key", key).Msg("Cache meta get error")
		return nil, false, err
	}

	if metaBytes == nil {
		return nil, false, nil
	}

	// Decode metadata
	meta, err := DecodeMeta(metaBytes)
	if err != nil {
		log.Debug().Err(err).Str("bucket", bucket).Str("key", key).Msg("Cache meta decode error")
		return nil, false, err
	}

	log.Debug().
		Str("bucket", bucket).
		Str("key", key).
		Int("meta_size", len(metaBytes)).
		Msg("Cache hit (meta only)")
	return meta, true, nil
}

// GetBodyStream streams the cached object body directly to the provided writer.
// This avoids buffering the entire object in memory, which is critical for large objects.
// Use this after GetMeta(), passing the meta's ETag so the body read resolves to
// the exact version the metadata describes. Returns ErrNotFound if the body for
// that version is not in cache.
// PutBodyStream streams a whole-object body into the cache under the given
// discriminator (an ETag for content-addressed entries, a NewBodyRef id for
// the engine's streamed writes, where the ETag is unknown until EOF). Body
// only — the entry becomes visible when its metadata commits; a body whose
// meta never commits is an orphan that ages out by TTL, the same lifecycle
// as a displaced version.
func (c *Cache) PutBodyStream(ctx context.Context, bucket, key, discriminator string, r io.Reader, ttl int64) error {
	if !c.IsEnabled() {
		_, _ = io.Copy(io.Discard, r) // drain so a pipe producer never blocks
		return nil
	}
	if ttl <= 0 {
		ttl = c.defaultTTL
	}
	return c.putBody(ctx, MakeBodyKey(bucket, key, discriminator), r, ttl)
}

// DeleteBody removes one staged or orphaned body by its discriminator. Used
// by the engine's PUT abort paths (overrun, digest mismatch, refused
// conditional) to reclaim a body whose metadata will never commit; TTL is
// the backstop when this best-effort delete fails.
func (c *Cache) DeleteBody(ctx context.Context, bucket, key, discriminator string) error {
	if !c.IsEnabled() {
		return nil
	}
	return c.client.Delete(ctx, MakeBodyKey(bucket, key, discriminator))
}

func (c *Cache) GetBodyStream(ctx context.Context, bucket, key, etag string, w io.Writer) error {
	if !c.IsEnabled() {
		return ErrCacheDisabled
	}

	bodyKey := MakeBodyKey(bucket, key, etag)

	// Stream body directly to writer - no intermediate buffer
	err := c.client.GetStream(ctx, bodyKey, w)
	if err != nil {
		if isNotFoundError(err) {
			log.Debug().Str("bucket", bucket).Str("key", key).Msg("Cache miss (body stream)")
			return bodyNotFoundError(err)
		}
		log.Debug().Err(err).Str("bucket", bucket).Str("key", key).Msg("Cache body stream error")
		return err
	}

	c.recordServeLocality(bodyKey)
	log.Debug().
		Str("bucket", bucket).
		Str("key", key).
		Msg("Cache hit (body streamed)")
	return nil
}

// DeleteWithMeta removes both metadata and body from cache via the fenced CAS
// delete: the fence it leaves is what stops an in-flight populate that
// observed pre-delete state (including pre-delete absence) from completing.
//
// Both steps are attempted even if the first fails (best-effort invalidation), but a
// genuine backend failure of either is returned so callers don't report a successful
// invalidation while stale metadata is still readable. A not-found metadata delete is
// success — the entry is already gone.
func (c *Cache) DeleteWithMeta(ctx context.Context, bucket, key string) error {
	if !c.IsEnabled() {
		return nil
	}

	var errs []error

	// Delete only the metadata. That is sufficient to make subsequent reads miss
	// (a read resolves the body from meta.ETag, so with meta gone there is no body
	// lookup), and the fence left by the CAS delete blocks any in-flight
	// token-carrying repopulation. The
	// versioned body is intentionally left to age out via TTL rather than deleted
	// synchronously — deleting it could truncate an in-flight reader still
	// streaming that exact version.
	//
	// FENCED (ocache v1.13.0, #267): the delete goes through the CAS op family
	// so it leaves a fence, ordering every token-carrying populate that
	// observed pre-delete state — the sole invalidation mechanism.
	if err := c.deleteMetaFenced(ctx, bucket, key); err != nil {
		log.Debug().Err(err).Str("bucket", bucket).Str("key", key).Msg("Cache meta delete error")
		errs = append(errs, fmt.Errorf("delete meta: %w", err))
	}

	if len(errs) > 0 {
		return errors.Join(errs...)
	}

	log.Debug().Str("bucket", bucket).Str("key", key).Msg("Invalidated cache metadata (body ages out via TTL)")
	return nil
}

// deleteMetaFenced routes the unconditional invalidation through the selected
// coordinator (fenced CAS delete, or legacy tombstone + plain delete).
func (c *Cache) deleteMetaFenced(ctx context.Context, bucket, key string) error {
	return c.coord.deleteMeta(ctx, bucket, key)
}
func (c *Cache) Delete(ctx context.Context, bucket, key string) error {
	if !c.IsEnabled() {
		return nil
	}

	return c.DeleteWithMeta(ctx, bucket, key)
}

// DeleteMetaIfVersion invalidates the object's metadata only while it still
// carries the observed version token (from GetMetaWithVersion): the guard is
// the exact snapshot the caller examined, so an entry replaced in between —
// even by identical content reusing the same MD5 ETag — refuses the delete.
// Returns (false, nil) when replaced or absent. CAS-coordinator strength; the
// legacy coordinator refuses (see coordinator.go).
func (c *Cache) DeleteMetaIfVersion(ctx context.Context, bucket, key string, version uint64) (bool, error) {
	if !c.IsEnabled() {
		return false, nil
	}
	return c.coord.deleteMetaIfVersion(ctx, bucket, key, version)
}

// DeleteIfETag invalidates the object's metadata only while it still carries
// the given ETag, through the selected coordinator: an atomic versioned CAS
// in CAS mode; the pre-CAS narrowed compare-then-delete in legacy mode.
// Returns (false, nil) when the entry is absent, different, or replaced.
func (c *Cache) DeleteIfETag(ctx context.Context, bucket, key, staleETag string) (bool, error) {
	if !c.IsEnabled() {
		return false, nil
	}
	deleted, err := c.coord.deleteMetaIfETag(ctx, bucket, key, staleETag)
	if err == nil && deleted {
		// The versioned body is intentionally left to age out via TTL, as in
		// DeleteWithMeta.
		log.Debug().Str("bucket", bucket).Str("key", key).Msg("Invalidated cache metadata (ETag-guarded)")
	}
	return deleted, err
}
func (c *Cache) recordServeLocality(bodyKey string) {
	lc, ok := c.client.(localityChecker)
	if !ok {
		return
	}
	if lc.IsLocal(bodyKey) {
		metrics.RecordCacheServeLocality(metrics.LocalityLocal)
	} else {
		metrics.RecordCacheServeLocality(metrics.LocalityRemote)
	}
}

// IsBlockLocal reports whether the given block is owned by this node. known is
// false when the underlying client cannot report ownership, in which case
// callers must keep their existing synchronous write behavior.
func (c *Cache) IsBlockLocal(bucket, key, etag string, blockSize, blockIdx int64) (local, known bool) {
	lc, ok := c.client.(localityChecker)
	if !ok {
		return false, false
	}
	return lc.IsLocal(MakeBlockKey(bucket, key, etag, blockSize, blockIdx)), true
}

// ============================================================================
// Range request support
// ============================================================================

// GetRangeStream retrieves a byte range from the cached object body.
// Uses ocache's GetRangeStream for efficient partial reads from disk.
// start and end are inclusive byte positions (HTTP Range semantics).
// Pass the meta's ETag so the range resolves to the exact cached version.
// Returns ErrNotFound if the object is not in cache. A positive short backend read returns an
// error after writing its available bytes to w.
func (c *Cache) GetRangeStream(ctx context.Context, bucket, key, etag string, start, end int64, w io.Writer) error {
	if !c.IsEnabled() {
		return ErrCacheDisabled
	}
	return c.getRangeStreamByKey(ctx, MakeBodyKey(bucket, key, etag), bucket, key, start, end, w)
}

// GetBlockRangeStream streams an inclusive block-LOCAL byte range [start,end] of a single
// block of a block-mode object to w. blockIdx identifies the block; start and end are
// offsets WITHIN the block (0 = first byte of the block), not within the object. Pass the
// meta's ETag so the block resolves to the exact cached version. Returns ErrNotFound if the
// block is not in cache. A positive short backend read returns an error after writing its
// available bytes to w. See RFC 0001.
func (c *Cache) GetBlockRangeStream(ctx context.Context, bucket, key, etag string, blockSize, blockIdx, start, end int64, w io.Writer) error {
	if !c.IsEnabled() {
		return ErrCacheDisabled
	}
	return c.getRangeStreamByKey(ctx, MakeBlockKey(bucket, key, etag, blockSize, blockIdx), bucket, key, start, end, w)
}

// countingWriter wraps an io.Writer and counts the bytes written through it, so a range read
// can distinguish an absent key (embedded backend returns nil + zero bytes) from a real read.
type countingWriter struct {
	w       io.Writer
	written int64
}

func (cw *countingWriter) Write(p []byte) (int, error) {
	n, err := cw.w.Write(p)
	cw.written += int64(n)
	return n, err
}

// getRangeStreamByKey streams an inclusive byte range [start,end] of the blob at cacheKey to
// w, mapping ocache's not-found to ErrNotFound, handling ocache's read-byte-0 quirk, and
// rejecting successful reads that do not deliver the requested range in full. bucket/key are
// used for logging only.
func (c *Cache) getRangeStreamByKey(ctx context.Context, cacheKey, bucket, key string, start, end int64, w io.Writer) error {
	// Handle ocache quirk: reading byte 0 alone requires reading 2 bytes
	// and discarding the last byte
	if start == 0 && end == 0 {
		// Single byte at position 0 - need to read 2 bytes and discard last
		var buf bytes.Buffer
		err := c.client.GetRangeStream(ctx, cacheKey, 0, 1, &buf)
		if err != nil {
			if isNotFoundError(err) {
				log.Debug().Str("bucket", bucket).Str("key", key).Msg("Cache miss (range)")
				return bodyNotFoundError(err)
			}
			return err
		}
		// Absent-key gap: the embedded (RocksDB) backend returns a nil error with ZERO bytes for
		// a missing key on a range read, rather than the not-found the whole-blob GetStream path
		// surfaces. A present block always has a byte at offset 0, so zero bytes here means the
		// key is absent — map it to ErrNotFound. Without this a presence probe (BlockExistsErr,
		// which reads [0,0]) treats a never-stored block as present, so fetchOneBlock skips the
		// fetch (the block is never stored) yet the block-mode meta is still written, and a later
		// serve streams an empty body. See RFC 0001.
		if buf.Len() == 0 {
			log.Debug().Str("bucket", bucket).Str("key", key).Msg("Cache miss (range)")
			return ErrNotFound
		}
		c.recordServeLocality(cacheKey)
		// Write only the first byte
		_, err = w.Write(buf.Bytes()[:1])
		return err
	}

	// ocache now uses inclusive end (same as HTTP Range semantics). Count bytes written so the
	// absent-key gap (embedded returns nil + zero bytes rather than not-found) is mapped to
	// ErrNotFound below: the requested range [start,end] is inclusive and non-empty here, and an
	// in-bounds read of a present block always yields at least one byte, so zero bytes with no
	// error means the key is absent — not a legitimately empty read.
	cw := &countingWriter{w: w}
	err := c.client.GetRangeStream(ctx, cacheKey, start, end, cw)
	if err != nil {
		if isNotFoundError(err) {
			log.Debug().Str("bucket", bucket).Str("key", key).Msg("Cache miss (range)")
			return bodyNotFoundError(err)
		}
		log.Debug().Err(err).
			Str("bucket", bucket).
			Str("key", key).
			Int64("start", start).
			Int64("end", end).
			Msg("Cache range get error")
		return err
	}
	if cw.written == 0 {
		log.Debug().Str("bucket", bucket).Str("key", key).Msg("Cache miss (range)")
		return ErrNotFound
	}

	// The byte-zero probe above is intentionally handled separately: it asks the backend
	// for two bytes but only needs the first. For ordinary valid ranges, a positive read is
	// a hit only when the backend delivered the complete inclusive span.
	if start >= 0 && end >= start {
		want := end - start + 1
		if want > 0 {
			if cw.written < want {
				return fmt.Errorf("cache range short read: got %d of %d bytes: %w", cw.written, want, io.ErrUnexpectedEOF)
			}
			if cw.written > want {
				return fmt.Errorf("cache range over-read: got %d bytes, want %d", cw.written, want)
			}
		}
	}

	c.recordServeLocality(cacheKey)
	log.Debug().
		Str("bucket", bucket).
		Str("key", key).
		Int64("start", start).
		Int64("end", end).
		Int64("length", end-start+1).
		Msg("Cache hit (range)")
	return nil
}

// BodyExistsErr reports whether a whole-object body is present. A typed miss is
// (false, nil), while a probe failure—including a miss inferred only from error
// text—is (false, err). The result gates authoritative whole-object responses, so
// text alone cannot establish absence. Same first-byte probe as BlockExistsErr.
func (c *Cache) BodyExistsErr(ctx context.Context, bucket, key, etag string) (present bool, err error) {
	if !c.IsEnabled() || etag == "" {
		return false, nil
	}
	e := c.getRangeStreamByKey(ctx, MakeBodyKey(bucket, key, etag), bucket, key, 0, 0, io.Discard)
	if e == nil {
		return true, nil
	}
	if errors.Is(e, ErrInferredNotFound) {
		return false, e // text alone does not establish body absence
	}
	if errors.Is(e, ErrNotFound) {
		return false, nil // genuinely absent
	}
	return false, e // transient failure — not proof of absence
}

// BlockExists reports whether the given block of a block-mode object is present in cache.
// It probes the block's first byte (quirk-safe, cheap), so a not-found or any read error
// returns false — the caller then (re)fetches the block. See RFC 0001.
func (c *Cache) BlockExists(ctx context.Context, bucket, key, etag string, blockSize, blockIdx int64) bool {
	present, _ := c.BlockExistsErr(ctx, bucket, key, etag, blockSize, blockIdx)
	return present
}

// BlockExistsErr reports whether a block is present, distinguishing recognized cache misses
// (present=false, err=nil) from other probe failures (present=false, err!=nil), such as a canceled
// context or cluster gRPC error. For compatibility with block recovery, an untyped error that
// matches the legacy not-found text fallback remains a miss here; callers must use this only where
// that miss is equivalent to an absent block. BlockExists (bool) collapses misses and errors to false.
func (c *Cache) BlockExistsErr(ctx context.Context, bucket, key, etag string, blockSize, blockIdx int64) (present bool, err error) {
	if !c.IsEnabled() || etag == "" {
		return false, nil
	}
	e := c.getRangeStreamByKey(ctx, MakeBlockKey(bucket, key, etag, blockSize, blockIdx), bucket, key, 0, 0, io.Discard)
	if e == nil {
		return true, nil
	}
	if errors.Is(e, ErrNotFound) {
		return false, nil // genuinely absent
	}
	return false, e // transient failure — not proof of absence
}

// unaryPutRequestSize returns the encoded size of ocache's v1.9.0 PutRequest.
// PutRequest has string key = 1, int64 ttl_seconds = 2, and bytes data = 3. Keeping
// this check allocation-free matters on the staged-block path, while the exact size
// keeps an oversized custom block_size on PutStream instead of exceeding gRPC's limit.
func unaryPutRequestSize(key string, data []byte, ttlSeconds int64) int64 {
	var size int64
	if key != "" {
		size += 1 + int64(protoVarintSize(uint64(len(key)))) + int64(len(key))
	}
	if ttlSeconds != 0 {
		size += 1 + int64(protoVarintSize(uint64(ttlSeconds)))
	}
	if len(data) != 0 {
		size += 1 + int64(protoVarintSize(uint64(len(data)))) + int64(len(data))
	}
	return size
}

func protoVarintSize(v uint64) int {
	size := 1
	for v >= 0x80 {
		v >>= 7
		size++
	}
	return size
}

func canPutBlockUnaryForLimit(key string, data []byte, ttlSeconds, limit int64) bool {
	return unaryPutRequestSize(key, data, ttlSeconds) <= limit
}

func canPutBlockUnary(key string, data []byte, ttlSeconds int64) bool {
	// TAG uses embedded's default coordinator router. Bound the unary request by
	// both its send limit and ocache's client limit so either pinned setting can
	// become the limiting side without changing this path.
	limit := int64(min(cacheclient.MaxMessageSize, coordinator.MaxMessageSize))
	return canPutBlockUnaryForLimit(key, data, ttlSeconds, limit)
}

// PutBlock writes a fully validated block to cache. Clients that explicitly
// support a unary byte write receive it when the request fits ocache's configured
// message limit; all other clients retain the streaming path.
func (c *Cache) PutBlock(ctx context.Context, bucket, key, etag string, blockSize, blockIdx int64, data []byte, ttl int) error {
	if !c.IsEnabled() || etag == "" {
		return nil
	}
	if ttl == 0 {
		ttl = int(c.defaultTTL)
	}
	blockKey := MakeBlockKey(bucket, key, etag, blockSize, blockIdx)

	if canPutBlockUnary(blockKey, data, int64(ttl)) {
		if putter, ok := c.client.(blockBytePutter); ok {
			handled, err := putter.PutBlockBytes(ctx, blockKey, data, int64(ttl))
			if handled || err != nil {
				return c.blockPutResult(err, bucket, key, blockIdx)
			}
		}
	}

	return c.blockPutResult(c.putBody(ctx, blockKey, bytes.NewReader(data), int64(ttl)), bucket, key, blockIdx)
}

// blockPutResult classifies a block write's outcome: an owner's over-budget
// refusal is counted as a shed and passed through as ErrPopulateShed for the
// caller to treat as "not persisted", never as a cache failure.
func (c *Cache) blockPutResult(err error, bucket, key string, blockIdx int64) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrPopulateShed) {
		metrics.RecordCachePopulateDiskShed("block_owner")
		return err
	}
	log.Debug().Err(err).Str("bucket", bucket).Str("key", key).Int64("block", blockIdx).Msg("Cache block put error")
	return err
}

// PutBlockStream writes a single block of a block-mode object to cache. Blocks are
// ETag-scoped (MakeBlockKey) exactly like whole bodies, and — like bodies — are never
// deleted on invalidation; they age out by TTL. The block-mode meta (written version-
// preconditioned via PutMetaIfVersion) is the visibility gate, and reads only resolve blocks
// after a meta hit, so a block written for a since-deleted object is unreachable and
// harmless. An empty etag is not block-cached (no version discriminator). See RFC 0001.
func (c *Cache) PutBlockStream(ctx context.Context, bucket, key, etag string, blockSize, blockIdx int64, r io.Reader, ttl int) error {
	if !c.IsEnabled() || etag == "" {
		_, _ = io.Copy(io.Discard, r) // drain so a pipe producer never blocks
		return nil
	}
	if ttl == 0 {
		ttl = int(c.defaultTTL)
	}
	blockKey := MakeBlockKey(bucket, key, etag, blockSize, blockIdx)
	return c.blockPutResult(c.putBody(ctx, blockKey, r, int64(ttl)), bucket, key, blockIdx)
}

// PutMetaIfVersion writes only the object metadata (no body), committed under
// the caller's decision-time version precondition (see putMetaVersioned). It
// is the visibility gate for a block-mode entry — callers write the touched
// blocks first, then this meta last. See RFC 0001.
func (c *Cache) PutMetaIfVersion(
	ctx context.Context,
	bucket, key string,
	meta *CachedObjectMeta,
	ttl int,
	expected uint64,
) (wrote bool, err error) {
	if !c.IsEnabled() {
		return false, nil
	}
	if meta.ETag == "" {
		return false, nil
	}
	if ttl == 0 {
		ttl = int(c.defaultTTL)
	}
	metaKey := MakeMetaKey(bucket, key)
	metaBytes, err := meta.Encode()
	if err != nil {
		log.Debug().Err(err).Str("bucket", bucket).Str("key", key).Msg("Cache meta encode error")
		return false, err
	}
	return c.putMetaVersioned(ctx, bucket, key, metaKey, metaBytes, int64(ttl), expected)
}

// ============================================================================
// Bucket public-read revocation epochs
// ============================================================================

// bucketPublicReadEpochTTL returns a TTL for a bucket public-read revocation
// epoch that strictly outlives both pre-revocation metadata (defaultTTL) and
// any in-flight populate that started before revocation (populateWindowTTL + defaultTTL).
func (c *Cache) bucketPublicReadEpochTTL() int64 {
	ttl := c.defaultTTL
	if ttl <= 0 {
		ttl = int64(config.DefaultCacheTTL.Seconds())
	}
	window := c.populateWindowTTL
	if window <= 0 {
		window = MinTombstoneTTLSeconds
	}
	return ttl + window
}

// GetBucketPublicReadEpoch returns the current public-read revocation epoch for
// bucket. A genuinely absent key returns (0, nil). Any backend read failure,
// routing error, or malformed value returns a non-nil error so callers fail
// closed rather than assuming no revocation occurred.
func (c *Cache) GetBucketPublicReadEpoch(ctx context.Context, bucket string) (uint64, error) {
	if !c.IsEnabled() || c.client == nil || bucket == "" {
		return 0, nil
	}
	data, err := c.client.Get(ctx, MakeBucketPublicReadEpochKey(bucket))
	if err != nil {
		if data == nil && isTypedNotFoundError(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("read bucket public-read epoch for %s: %w", bucket, err)
	}
	if data == nil {
		return 0, nil
	}
	if len(data) != 8 {
		return 0, fmt.Errorf("malformed bucket public-read epoch for %s: got %d bytes, want 8", bucket, len(data))
	}
	epoch := binary.BigEndian.Uint64(data)
	if epoch == 0 {
		return 0, fmt.Errorf("malformed bucket public-read epoch for %s: zero epoch", bucket)
	}
	return epoch, nil
}

// RevokeBucketPublicRead advances bucket's public-read revocation epoch to a
// fresh non-zero random token so previously cached public-read entries for
// bucket are no longer served anonymously across the cluster.
func (c *Cache) RevokeBucketPublicRead(ctx context.Context, bucket string) (uint64, error) {
	if !c.IsEnabled() || c.client == nil || bucket == "" {
		return 0, nil
	}
	prev, _ := c.GetBucketPublicReadEpoch(ctx, bucket)
	next, err := newBucketPublicReadEpoch(prev)
	if err != nil {
		return 0, err
	}
	var data [8]byte
	binary.BigEndian.PutUint64(data[:], next)
	if err := c.client.Put(ctx, MakeBucketPublicReadEpochKey(bucket), data[:], c.bucketPublicReadEpochTTL()); err != nil {
		return 0, fmt.Errorf("write bucket public-read epoch for %s: %w", bucket, err)
	}
	return next, nil
}

func newBucketPublicReadEpoch(prev uint64) (uint64, error) {
	const maxAttempts = 16
	var buf [8]byte
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if _, err := rand.Read(buf[:]); err != nil {
			return 0, fmt.Errorf("generate bucket public-read epoch: %w", err)
		}
		v := binary.BigEndian.Uint64(buf[:])
		if v != 0 && v != prev {
			return v, nil
		}
	}
	return 0, fmt.Errorf("generate bucket public-read epoch: exhausted %d attempts without a distinct non-zero token", maxAttempts)
}

// isTypedNotFoundError reports only explicit gRPC or storage NotFound errors.
// Unlike isNotFoundError, it never matches arbitrary text containing "not found"
// (such as routing errors like ErrNodeNotFound), so revocation checks fail closed.
func isTypedNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	if status.Code(err) == codes.NotFound {
		return true
	}
	var storageErr *ocachestorageerrors.StorageError
	return errors.As(err, &storageErr) && storageErr.GetType() == ocachestorageerrors.TypeNotFound
}

// ============================================================================
// Utility methods
// ============================================================================

// Has checks if an object exists in the cache.
func (c *Cache) Has(ctx context.Context, bucket, key string) bool {
	if !c.IsEnabled() {
		return false
	}

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	// Check for metadata key
	metaKey := MakeMetaKey(bucket, key)
	metaBytes, err := c.client.Get(ctx, metaKey)
	return err == nil && metaBytes != nil
}

// ListKeys returns all keys matching the prefix.
func (c *Cache) ListKeys(ctx context.Context, prefix string) ([]string, error) {
	if !c.IsEnabled() {
		return nil, ErrCacheDisabled
	}

	return c.client.List(ctx, prefix)
}

// Close shuts down the cache client.
func (c *Cache) Close() error {
	if c.closed || !c.enabled {
		return nil
	}

	log.Info().Msg("Closing cache client")
	c.closed = true
	if c.client != nil {
		return c.client.Close()
	}
	return nil
}

// IsClosed returns true if the cache is closed.
func (c *Cache) IsClosed() bool {
	return c.closed
}

// GetConnectedNodes returns the list of ocache nodes this client is connected to.
func (c *Cache) GetConnectedNodes() []string {
	if !c.IsEnabled() || c.client == nil {
		return nil
	}
	return c.client.GetConnectedNodes()
}

// GetMode returns the connection mode (cluster or simple).
func (c *Cache) GetMode() string {
	if !c.IsEnabled() || c.client == nil {
		return "disabled"
	}
	return string(c.client.GetMode())
}

// bodyNotFoundError prevents non-NotFound gRPC and typed storage errors from
// becoming misses. The legacy text fallback still matches ErrNotFound for proxy
// and block callers, but carries ErrInferredNotFound so authoritative whole-body
// decisions can reject it.
func bodyNotFoundError(err error) error {
	if st, ok := status.FromError(err); ok {
		if st.Code() == codes.NotFound {
			return ErrNotFound
		}
		// An operational status can mention "not found" in its details without
		// proving the body is absent.
		return err
	}
	var storageErr *ocachestorageerrors.StorageError
	if errors.As(err, &storageErr) {
		if storageErr.GetType() == ocachestorageerrors.TypeNotFound {
			return ErrNotFound
		}
		return err
	}
	if errors.Is(err, ErrNotFound) {
		return err
	}
	if isNotFoundError(err) {
		// Do not unwrap the source error: the legacy fallback previously discarded
		// it, and exposing wrapped cancellation would alter proxy healing behavior.
		return fmt.Errorf("%w: %w: %v", ErrNotFound, ErrInferredNotFound, err)
	}
	return err
}

// isNotFoundError checks if the error indicates a cache miss.
func isNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	if st, ok := status.FromError(err); ok {
		return st.Code() == codes.NotFound
	}
	var storageErr *ocachestorageerrors.StorageError
	if errors.As(err, &storageErr) {
		return storageErr.GetType() == ocachestorageerrors.TypeNotFound
	}
	errStr := err.Error()
	return errStr == "key not found" ||
		errStr == "not found" ||
		strings.Contains(errStr, "NotFound") ||
		strings.Contains(errStr, "not found")
}

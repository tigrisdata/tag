package proxy

import (
	"context"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/golang-lru/v2/expirable"
	"github.com/rs/zerolog/log"
	"github.com/tigrisdata/tag/auth"
	"github.com/tigrisdata/tag/cache"
	"github.com/tigrisdata/tag/config"
	"github.com/tigrisdata/tag/metrics"
	"github.com/tigrisdata/tag/proxy/broadcast"
)

const (
	// X-Cache header constants for indicating cache status.
	XCacheHeader      = "X-Cache"
	XCacheHit         = "HIT"
	XCacheMiss        = "MISS"
	XCacheBypass      = "BYPASS"      // Cache-Control: no-store or a representation selector bypassed cache
	XCacheDisabled    = "DISABLED"    // Cache is disabled
	XCacheRevalidated = "REVALIDATED" // Object revalidated with upstream
)

// writeCacheStatus sets the X-Cache response header and records the matching
// hit/miss counter, keeping the header and tag_cache_{hits,misses}_total in
// lockstep. Call it once per response, where the status is committed — never pair
// it with a separate RecordCacheHit/RecordCacheMiss for the same response.
//
// HIT identifies a response committed using a cache entry, not per-byte provenance
// or transfer completion: a block stream can recover a suffix from upstream after
// commitment or later return an error. HIT increments hits; MISS increments misses.
// REVALIDATED, BYPASS, and DISABLED set the header but are neither hits nor misses:
// REVALIDATED (object changed on upstream) is tracked by the tag_revalidations_* metrics,
// and a bypassed/disabled request made no cache decision. Range-from-cache hits additionally
// call RecordRangeFromCacheHit for the specialized counter.
func writeCacheStatus(w http.ResponseWriter, status string) {
	w.Header().Set(XCacheHeader, status)
	switch status {
	case XCacheHit:
		metrics.RecordCacheHit()
	case XCacheMiss:
		metrics.RecordCacheMiss()
	}
}

// serveMetaHit commits a metadata-only cache-hit response: the entry's
// headers, the HIT status, the original status code, and the success metric.
// The one shape for every "answer from metadata" site — HEADs, marker serves,
// empty bodies — so a header added to one is added to all.
func serveMetaHit(w http.ResponseWriter, meta *cache.CachedObjectMeta, operation string, start time.Time) {
	meta.WriteHeaders(w)
	writeCacheStatus(w, XCacheHit)
	w.WriteHeader(meta.StatusCode)
	metrics.RecordRequest(operation, "success", metrics.SourceLocal, time.Since(start).Seconds())
}

// answerConditionalsFromMeta evaluates the client's conditional headers
// against cached metadata in RFC 7232 order — the 412 preconditions
// (If-Match / If-Unmodified-Since) before the 304 conditionals
// (If-None-Match / If-Modified-Since) — and writes the response when one
// decides. Returns true when it wrote; the caller serves normally otherwise.
func (s *Service) answerConditionalsFromMeta(w http.ResponseWriter, r *http.Request, meta *cache.CachedObjectMeta, operation string, start time.Time) bool {
	if writePreconditionFailed(w, r, meta) {
		metrics.RecordRequest(operation, "success", metrics.SourceLocal, time.Since(start).Seconds())
		return true
	}
	return s.writeNotModifiedFromCache(w, r, meta, operation, start)
}

// cacheMissStatus returns the X-Cache status for a request not served from cache:
// DISABLED when caching is off, BYPASS when the client opted out (Cache-Control:
// no-store), otherwise MISS. Only MISS counts as a cache miss.
func (s *Service) cacheMissStatus(bypassCache bool) string {
	switch {
	case !s.cache.IsEnabled():
		return XCacheDisabled
	case bypassCache:
		return XCacheBypass
	default:
		return XCacheMiss
	}
}

// Service provides the core caching proxy logic.
type Service struct {
	forwarder                   RequestForwarder
	cache                       *cache.Cache
	config                      *config.Config
	workers                     *serviceWorkers    // Owns detached work until Stop joins it
	cacheSemaphore              chan struct{}      // Count ceiling on concurrent cache-populate ops (nil = unlimited)
	populateBudget              *byteBudget        // Byte budget bounding all cache buffering — populate + block-serve staging (nil = unlimited)
	perPopulateCap              int64              // Max bytes a foreground broadcast populate can buffer
	backgroundPopulateWriterCap int64              // Bytes reserved for direct writer buffers before response inspection
	broadcastManager            *broadcast.Manager // For streaming request coalescing
	activeIndependentBroadcasts atomic.Int64       // Late GET broadcasts not keyed in the coalescing manager
	activeBackgroundFetches     sync.Map           // Dedup for background full-object fetches (range caching)
	// retier coordinates tiered-mode re-tier-on-read populates with writes:
	// claims[key] counts PUTs in flight (a claim cancels and excludes re-tiers
	// for the key), inflight[key] is the running re-tier's cancel func. One
	// mutex serializes claim/registration, so the PUT-vs-re-tier handshake is
	// ordering-free: a re-tier either registers before the claim (and is
	// canceled by it) or sees the claim and refuses to start.
	retierMu       sync.Mutex
	retierClaims   map[string]int
	retierInflight map[string]context.CancelFunc
	// retierRecentMismatch backs off re-tier attempts for a marker version
	// whose upstream fetch came back changed or gone: without it a marker
	// that is persistently stale versus the upstream object re-downloads and
	// discards the full body on EVERY validated GET for the marker's TTL.
	retierRecentMismatch *expirable.LRU[string, struct{}]
	// enginePutSlots bounds concurrent local-store engine PUTs, SEPARATE
	// from cacheSemaphore: engine PUTs are client-paced (a trickle upload
	// holds its slot for the transfer's whole duration), and before this
	// split 256 slow large uploads could pin every shared cache-write slot,
	// shedding all read-miss populates and collapsing the hit rate. Same
	// size as the shared pool — the point is isolation, not a lower count.
	enginePutSlots chan struct{}
	blockFetchMu   sync.Mutex                  // Guards blockFetches
	blockFetches   map[string]*blockFetchState // Coalesce block fetches while a detached remote write is pending
	// recentFooterWork suppresses repeat footer scans for an object version that was
	// already examined. Without it every tail read of a fully-warmed object re-probes
	// its metadata blocks, which in cluster mode are mostly remote.
	recentFooterWork *expirable.LRU[string, struct{}]
	// parquetFooterPrefetchSlots bounds read-triggered scans before they create a
	// goroutine or marker. Write-triggered warms retain their separate admission path.
	parquetFooterPrefetchSlots chan struct{}
	// upstreamReadSlots bounds tiered-mode upstream-tier GET forwards, carving
	// them out of the ingress admission limit: each holds its slot for the whole
	// relayed body, so without a sub-limit a burst of large-object reads can pin
	// every admission slot and starve local-tier reads. nil = unlimited.
	upstreamReadSlots chan struct{}
}

// setActiveBroadcasts includes private late-GET broadcasts alongside the manager's keyed broadcasts.
func (s *Service) setActiveBroadcasts() {
	metrics.SetActiveBroadcasts(s.broadcastManager.ActiveCount() + int(s.activeIndependentBroadcasts.Load()))
}

// NewService creates a new proxy service.
func NewService(forwarder RequestForwarder, cache *cache.Cache, cfg *config.Config) *Service {
	channelBuf := cfg.Broadcast.ChannelBuffer
	if channelBuf <= 0 {
		channelBuf = broadcast.DefaultChannelBuffer
	}

	// Concurrent cache-populate operations are bounded two independent ways, and a
	// populate must pass both:
	//   1. A hard COUNT ceiling (MaxConcurrentWrites) — caps total in-flight populates.
	//   2. A BYTE budget (MaxPopulateMemoryBytes) — caps aggregate buffered memory.
	// The byte budget is what prevents the OOM failure mode: foreground populates reserve
	// min(object size, their relay ceiling), while direct background populates reserve
	// their smaller writer/scratch ceiling. Many small foreground objects can populate
	// concurrently while large or buffer-heavy paths are throttled to keep memory bounded
	// (a byte-unaware count alone can pin many GB — e.g. 256 large populates × ~64–80MB).
	var cacheSem chan struct{}
	if cfg.Cache.MaxConcurrentWrites > 0 {
		cacheSem = make(chan struct{}, cfg.Cache.MaxConcurrentWrites)
	}
	var enginePutSlots chan struct{}
	if cfg.IsTiered() && cfg.Cache.MaxConcurrentWrites > 0 {
		enginePutSlots = make(chan struct{}, cfg.Cache.MaxConcurrentWrites)
	}

	perPopulateCap := perPopulateBufferBytes(cfg)
	// The response size is unknown at admission, so reserve the writer buffers first;
	// a block scratch buffer is added after the response selects block representation.
	backgroundPopulateWriterCap := backgroundPopulateWriterBufferBytes()

	var populateBudget *byteBudget
	// stagingCap is the share of the budget block-serve staging may hold; logged below.
	var stagingCap int64
	if cfg.Cache.MaxPopulateMemoryBytes > 0 {
		total := cfg.Cache.MaxPopulateMemoryBytes
		// Reserve a share of the budget for warm-on-write only when it's enabled;
		// otherwise there's no warm path to protect.
		reserveFraction := 0.0
		if cfg.Cache.WarmOnWrite {
			reserveFraction = cfg.Cache.WarmOnWriteReservedFraction
		}
		// Warm-on-write uses the direct background writer, so its reservation floor
		// must cover the largest direct representation (writer plus optional block
		// scratch) rather than the much larger foreground broadcast pipeline. The byte
		// budget still admits foreground populates against their own per-populate weight.
		populateBudget = newByteBudget(total, reserveFraction, backgroundPopulateBufferBytes(cfg))
		// Block-serve staging buffers (pre-commit range/first-block assembly, the streaming
		// pipeline's bounded prefetch window) draw from this SAME budget — so max_populate_memory_bytes is
		// an honest total, not a hidden 2x — but are capped at HALF of it. A warm multi-block
		// serve holds its staging bytes for the whole (possibly multi-second) response, and at
		// high concurrency those long holds would crowd cold-miss populates out of a shared,
		// uncapped budget (objects served but never cached, working set stays cold — a ~3x
		// warm-GET collapse; see #141). The half cap guarantees populates a constant floor of
		// total/2; staging still uses that whole half when populates are idle, and populates use
		// the whole budget when nothing is staging. The 2 GiB default dwarfs any realistic block,
		// so a staging buffer always fits; only a misconfigured budget of a few blocks or fewer
		// makes a buffer exceed the cap, and then that serve simply takes a degraded path
		// (probe-first / sequential / uncached remainder) — never a failed request.
		stagingCap = total / 2
		populateBudget.stagingCap = stagingCap
	}

	// The block buffer pool's retention cap must track the configured block size, or every
	// block staging buffer in a larger-block deployment would be allocated fresh and dropped.
	if bs := cfg.Cache.BlockSize; bs > maxPooledBlockBufBytes.Load() {
		maxPooledBlockBufBytes.Store(bs)
	}

	log.Info().
		Int("max_concurrent_writes", cfg.Cache.MaxConcurrentWrites).
		Int64("max_populate_memory_bytes", cfg.Cache.MaxPopulateMemoryBytes).
		Int64("per_populate_buffer_cap_bytes", perPopulateCap).
		Int64("background_populate_writer_buffer_cap_bytes", backgroundPopulateWriterCap).
		Int64("serve_staging_cap_bytes", stagingCap).
		Msg("Cache-populate limits configured")

	svc := &Service{
		forwarder:                   forwarder,
		cache:                       cache,
		config:                      cfg,
		workers:                     newServiceWorkers(),
		cacheSemaphore:              cacheSem,
		enginePutSlots:              enginePutSlots,
		populateBudget:              populateBudget,
		perPopulateCap:              perPopulateCap,
		backgroundPopulateWriterCap: backgroundPopulateWriterCap,
		broadcastManager:            broadcast.NewManager(channelBuf),
		blockFetches:                make(map[string]*blockFetchState),
		retierClaims:                make(map[string]int),
		retierInflight:              make(map[string]context.CancelFunc),
		parquetFooterPrefetchSlots:  make(chan struct{}, maxConcurrentParquetFooterPrefetches),
	}
	// Allocated only when the feature that uses it is on.
	if cfg.Cache.ParquetOptimization {
		svc.recentFooterWork = expirable.NewLRU[string, struct{}](maxFooterWorkTracking, nil, footerWorkCooldown)
	}
	if cfg.IsTiered() && cfg.Server.MaxUpstreamReads > 0 {
		svc.upstreamReadSlots = make(chan struct{}, cfg.Server.MaxUpstreamReads)
	}
	if cfg.IsTiered() {
		svc.retierRecentMismatch = expirable.NewLRU[string, struct{}](maxRetierMismatchTracking, nil, retierMismatchCooldown)
	}
	return svc
}

// perPopulateBufferBytes returns the maximum bytes a foreground broadcast
// populate can buffer: the broadcast listener channel (channel_buffer chunks) plus
// the cache-write queue in setupCacheListener (channel_buffer/4 chunks, floored at
// 64). Each queued chunk retains at least a pooled DefaultChunkSize backing array
// (broadcast.GetChunkBuf pools DefaultChunkSize buffers), so a smaller configured
// chunk_size still holds that much per chunk — charge the larger of the two.
func perPopulateBufferBytes(cfg *config.Config) int64 {
	chunkSize := int64(cfg.Broadcast.ChunkSize)
	if chunkSize < broadcast.DefaultChunkSize {
		chunkSize = broadcast.DefaultChunkSize
	}
	channelBuf := int64(cfg.Broadcast.ChannelBuffer)
	if channelBuf <= 0 {
		channelBuf = broadcast.DefaultChannelBuffer
	}
	queue := channelBuf / 4
	if queue < 64 {
		queue = 64 // matches setupCacheListener's cacheQueueSize floor
	}
	return (channelBuf + queue) * chunkSize
}

const (
	// backgroundCacheClientStreamBufferBytes covers the largest sender buffer retained by
	// the clustered cache client's streaming Put path.
	backgroundCacheClientStreamBufferBytes = int64(1 << 20)
	// backgroundCacheServerChunkBufferBytes covers the destination gRPC server's first
	// received chunk while a clustered streaming Put is reconstructed for storage.
	backgroundCacheServerChunkBufferBytes = int64(1 << 20)
	// backgroundStorageFileBufferBytes mirrors ocache/storage v1.11.0's fixed 1 MiB
	// FileManager.Write buffer.
	backgroundStorageFileBufferBytes = int64(1 << 20)
	// Storage.Put requests inline_threshold+1 bytes for its first read. With the
	// default 64 KiB threshold this request uses the large tier of ocache's shared
	// buffer pool, which can retain the 1 MiB capacity returned by FileManager.Write.
	// Charge that retained capacity, not only the requested 64 KiB plus one byte.
	backgroundStorageProbeBufferBytes = int64(1 << 20)
)

// backgroundPopulateBufferBytes returns the conservative memory reservation for
// a direct background full-object populate. The clustered cache client may retain a
// 1 MiB sender buffer and the destination gRPC server may retain its first chunk, while
// the embedded storage writer retains its 1 MiB first-read and 1 MiB file-copy buffers.
// Block-mode full fetches additionally retain one configured block scratch buffer while
// PutBlockStream consumes it. This path has no listener channel or intermediate queue,
// so it must not inherit the foreground relay ceiling.
func backgroundPopulateWriterBufferBytes() int64 {
	return backgroundCacheClientStreamBufferBytes + backgroundCacheServerChunkBufferBytes +
		backgroundStorageFileBufferBytes + backgroundStorageProbeBufferBytes
}

func backgroundPopulateBufferBytes(cfg *config.Config) int64 {
	writer := backgroundPopulateWriterBufferBytes()
	if cfg.Cache.IsBlockCachingEnabled() && cfg.Cache.BlockSize > 0 {
		writer += int64(cfg.Cache.BlockSize)
	}
	return writer
}

// populateWeight is the byte weight a foreground broadcast populate reserves
// against the memory budget: the object's size, capped at the foreground relay
// buffer ceiling. Unknown/negative sizes reserve the full ceiling. Background
// full-object populates use backgroundPopulateWeight because they stream directly
// into the cache and have a separate, smaller reservation ceiling.
func (s *Service) populateWeight(contentLength int64) int64 {
	w := s.perPopulateCap
	if contentLength > 0 && contentLength < w {
		w = contentLength
	}
	return s.clampPopulateWeight(w)
}

// diskOverBudget reports whether tracked disk usage has reached the configured
// shed ratio of the disk cap. When it has, eviction is behind ingest and every
// new body would be evicted before it is read back, so populates are shed and
// the object is served without caching. False when shedding is disabled, there
// is no disk cap, or the engine cannot report usage.
//
// The signal is THIS node's store. In a cluster the body may land on a peer,
// but a balanced ring fills every node at the same rate, so one node over
// budget means the ring is over budget; owner-side enforcement belongs in the
// engine.
func (s *Service) diskOverBudget() bool {
	if s.config == nil || s.cache == nil {
		return false
	}
	threshold := s.config.Cache.PopulateShedDiskRatio
	if threshold <= 0 {
		return false
	}
	ratio, ok := s.cache.DiskUsageRatio()
	return ok && ratio >= threshold
}

// backgroundPopulateWeight reserves the direct writer buffers before the upstream
// response reveals its size. A block scratch buffer is reserved separately after the
// response selects block representation. It does not clamp to a smaller memory budget:
// a direct writer cannot honor a budget below its minimum buffers, so acquireCacheSlot
// must reject that populate instead of admitting it with an under-sized reservation.
func (s *Service) backgroundPopulateWeight() int64 {
	w := s.backgroundPopulateWriterCap
	if w <= 0 {
		w = backgroundPopulateWriterBufferBytes()
	}
	if w < 1 {
		w = 1
	}
	return w
}

func (s *Service) clampPopulateWeight(w int64) int64 {
	if w < 1 {
		w = 1
	}
	if budget := s.config.Cache.MaxPopulateMemoryBytes; budget > 0 && w > budget {
		w = budget
	}
	return w
}

const (
	// maxFooterWorkTracking bounds the set of recently scanned object versions.
	maxFooterWorkTracking = 65536

	// footerWorkCooldown is how long a footer scan is suppressed for one object
	// version after it completes. Short enough that an evicted footer is re-warmed
	// promptly, long enough that a hot object is not re-scanned per read.
	footerWorkCooldown = 5 * time.Minute
)

// stagingWeight is the byte weight a block-serve staging buffer reserves against the
// serve-staging budget: the buffer's ACTUAL size, clamped only by the total budget (so a
// buffer larger than the whole budget still serves one-at-a-time, mirroring populateWeight).
// Unlike populateWeight it is NOT capped at perPopulateCap — that ceiling models the
// broadcast pipeline's buffering, which has no relationship to raw block-sized staging
// buffers; clamping to it would let the budget admit more bytes than are actually allocated
// (e.g. 32 64 MiB pipeline buffers reserved as one 80 MiB cap), silently breaking the very
// bound the budget exists to enforce.
func (s *Service) stagingWeight(n int64) int64 {
	if n < 1 {
		n = 1
	}
	if budget := s.config.Cache.MaxPopulateMemoryBytes; budget > 0 && n > budget {
		n = budget
	}
	return n
}

// populatePriority classifies a cache-populate for admission against the byte
// budget. warmWrite populates (cache-warm-on-write, which pre-cache data about to
// be read) get a reserved, prioritized slice of the budget so the read-miss
// full-object warm flood can't starve them; readMiss populates use the rest.

type populatePriority int

const (
	priorityReadMiss populatePriority = iota
	priorityWarmWrite
)

func (p populatePriority) metricSource() string {
	if p == priorityWarmWrite {
		return metrics.PopulateSourceWarmOnWrite
	}
	return metrics.PopulateSourceReadMiss
}

// warmPopulateAcquireTimeout bounds how long a warm-on-write populate waits for
// budget before giving up (and being shed like any other populate). With the
// reservation active this wait is normally sub-second; the cap just prevents a warm
// goroutine from holding a slot indefinitely if the budget is disabled-reservation
// and permanently contended.
const warmPopulateAcquireTimeout = 30 * time.Second

// byteBudget is a priority-aware weighted semaphore bounding the aggregate bytes
// reserved by concurrent cache-populate operations. Read-miss populates acquire
// non-blocking and leave headroom for pending warm-on-write demand (elastic: they
// use the whole budget when no warm-on-write is pending, and back off only by what
// pending warm-on-writes need, capped at reserveCap). Warm-on-write populates wait
// (bounded) for budget and, by registering their pending demand, get priority as
// read-miss populates release — so warm-on-write is never starved by the read-miss
// flood while no budget is wasted.
type byteBudget struct {
	mu          sync.Mutex
	cond        *sync.Cond // signaled on release so waiting warm-on-write acquirers wake
	total       int64      // configured budget; used to reject an impossible single reservation
	remaining   int64
	pendingWarm int64 // sum of weights of warm-on-write acquirers currently waiting
	reserveCap  int64 // max bytes read-miss/staging will hold back for pending warm-on-write
	// Block-serve staging buffers draw from this SAME budget (one honest total) but are bounded
	// to stagingCap, guaranteeing populates a floor of (remaining not below total-stagingCap) so
	// long-held serve buffers can never starve cold-miss populates (the #141 isolation). Staging
	// is unrestricted (stagingCap == total) unless a caller sets a smaller cap.
	stagingInUse int64 // bytes currently held by block-serve staging buffers
	stagingCap   int64 // max bytes staging may hold at once
}

// newByteBudget creates a budget of `total` bytes. reserveFraction (clamped to
// [0,1]) caps the share read-miss populates will yield to pending warm-on-write; 0
// disables the reservation (equal competition). When the reservation is enabled,
// reserveCap is floored at perPopulateCap (the largest weight a single populate
// reserves) so one warm-on-write populate can always fit in the reserve — otherwise
// a fraction*total smaller than a single populate would let read-miss oscillate just
// below the warm's required weight and starve it under a small budget.
func newByteBudget(total int64, reserveFraction float64, perPopulateCap int64) *byteBudget {
	// NaN is unordered, so it slips past the < / > clamps below; converting
	// total*NaN to int64 yields a garbage cap. Disable the reservation in that case.
	if math.IsNaN(reserveFraction) || reserveFraction < 0 {
		reserveFraction = 0
	} else if reserveFraction > 1 {
		reserveFraction = 1
	}
	cap := int64(float64(total) * reserveFraction)
	if reserveFraction > 0 && cap < perPopulateCap {
		cap = perPopulateCap
	}
	if cap > total {
		cap = total
	}
	// Default: staging may use the whole budget (no extra cap). Callers that run block-serve
	// staging (NewService) set a smaller stagingCap to guarantee populates a floor.
	b := &byteBudget{total: total, remaining: total, reserveCap: cap, stagingCap: total}
	b.cond = sync.NewCond(&b.mu)
	return b
}

// tryAcquireReadMiss reserves n bytes for a read-miss populate without blocking. It
// succeeds only if it leaves room for what pending warm-on-write populates need
// (min(pendingWarm, reserveCap)), protecting warm-on-write, while using the whole
// budget when nothing is pending.
func (b *byteBudget) tryAcquireReadMiss(n int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	reserve := b.pendingWarm
	if reserve > b.reserveCap {
		reserve = b.reserveCap
	}
	if b.remaining-n < reserve {
		return false
	}
	b.remaining -= n
	return true
}

// tryAcquireWarm reserves n bytes for a warm-on-write populate without waiting. It
// briefly registers the request as pending so a concurrent read-miss admission yields
// to it, but it never holds a count slot while waiting for already-held bytes.
func (b *byteBudget) tryAcquireWarm(n int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if n > b.total {
		return false
	}
	b.pendingWarm += n
	defer func() { b.pendingWarm -= n }()
	if b.remaining < n {
		return false
	}
	b.remaining -= n
	return true
}

// acquireWarm reserves n bytes for a warm-on-write populate, waiting (bounded by
// ctx) for budget and taking priority over read-miss populates: while it waits it
// registers pendingWarm so read-miss acquirers yield, then parks on the condition
// variable until a release wakes it (or ctx is cancelled). Returns false only on
// cancellation.
func (b *byteBudget) acquireWarm(ctx context.Context, n int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if n > b.total {
		return false
	}
	b.pendingWarm += n
	defer func() { b.pendingWarm -= n }()

	// Wake this waiter if ctx is cancelled while it's parked in cond.Wait() — the
	// condition variable itself has no timeout. stop() cancels the hook once we're
	// done (whether we acquired or gave up).
	stop := context.AfterFunc(ctx, func() {
		b.mu.Lock()
		b.cond.Broadcast()
		b.mu.Unlock()
	})
	defer stop()

	for b.remaining < n {
		if ctx.Err() != nil {
			return false
		}
		b.cond.Wait()
	}
	b.remaining -= n
	return true
}

func (b *byteBudget) release(n int64) {
	b.mu.Lock()
	b.remaining += n
	b.cond.Broadcast() // wake warm-on-write waiters to re-check the freed budget
	b.mu.Unlock()
}

// tryAcquireStaging reserves n bytes for a block-serve staging buffer without blocking. Staging
// draws from the same pool as populates, so the configured budget is an honest total, but is
// additionally bounded to stagingCap — this guarantees populates a floor (the budget can't drop
// below total-stagingCap through staging alone), so long-held serve buffers never starve
// cold-miss populates (without this isolation, warm-GET throughput collapsed ~3x; see #141). Like
// read-miss it also leaves room for pending warm-on-write, so warm is never starved regardless of
// how stagingCap and the warm reserve are configured. Pair a true return with releaseStaging(n).
func (b *byteBudget) tryAcquireStaging(n int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.stagingInUse+n > b.stagingCap {
		return false
	}
	reserve := b.pendingWarm
	if reserve > b.reserveCap {
		reserve = b.reserveCap
	}
	if b.remaining-n < reserve {
		return false
	}
	b.remaining -= n
	b.stagingInUse += n
	return true
}

// releaseStaging returns n staging bytes to the pool. It MUST pair with a successful
// tryAcquireStaging(n): using the plain release() would leave stagingInUse elevated, permanently
// shrinking the effective staging cap until restart.
func (b *byteBudget) releaseStaging(n int64) {
	b.mu.Lock()
	b.remaining += n
	b.stagingInUse -= n
	b.cond.Broadcast() // wake warm-on-write waiters to re-check the freed budget
	b.mu.Unlock()
}

// acquireCacheBytes reserves additional populate memory without taking another count
// slot. Warm-on-write reserves may wait; read-miss reservations remain non-blocking.
func (s *Service) acquireCacheBytes(ctx context.Context, weight int64, prio populatePriority) bool {
	if weight <= 0 || s.populateBudget == nil {
		return true
	}
	if prio == priorityWarmWrite {
		return s.populateBudget.acquireWarm(ctx, weight)
	}
	return s.populateBudget.tryAcquireReadMiss(weight)
}

// tryAcquireCacheBytes reserves representation-specific populate memory without
// waiting. A response has already consumed the initial writer reservation, so a
// missing block scratch buffer must shed the populate rather than hold its count slot.
func (s *Service) tryAcquireCacheBytes(weight int64, prio populatePriority) bool {
	if weight <= 0 || s.populateBudget == nil {
		return true
	}
	if prio == priorityWarmWrite {
		return s.populateBudget.tryAcquireWarm(weight)
	}
	return s.populateBudget.tryAcquireReadMiss(weight)
}

// acquireEnginePutSlot admits one local-store engine PUT: a slot from the
// engine's OWN pool (never the shared populate semaphore — see the field
// comment) plus the fixed streaming weight against the byte budget.
// Non-blocking: a client-facing PUT sheds with a retryable SlowDown.
func (s *Service) acquireEnginePutSlot(ctx context.Context, weight int64) bool {
	if s.enginePutSlots != nil {
		select {
		case s.enginePutSlots <- struct{}{}:
		default:
			return false
		}
	}
	if !s.acquireCacheBytes(ctx, weight, priorityReadMiss) {
		if s.enginePutSlots != nil {
			<-s.enginePutSlots
		}
		return false
	}
	return true
}

func (s *Service) releaseEnginePutSlot(weight int64) {
	if s.populateBudget != nil {
		s.populateBudget.release(weight)
	}
	if s.enginePutSlots != nil {
		<-s.enginePutSlots
	}
}

// acquireCacheSlot tries to reserve a cache-populate slot without blocking,
// reserving `weight` bytes against the memory budget. It returns true (and must be
// paired with releaseCacheSlot passing the SAME weight) when both the count slot
// and the byte budget are reserved, or when a limiter is disabled (nil). It returns
// false when either the count limit or the memory budget is saturated, in which
// case the caller should skip caching rather than block or spawn unbounded work.
func (s *Service) acquireCacheSlot(ctx context.Context, weight int64, prio populatePriority) bool {
	// A store that cannot evict as fast as it fills gains nothing from another
	// populate; shed before touching either limiter.
	if s.diskOverBudget() {
		source := "read_miss"
		if prio == priorityWarmWrite {
			source = "warm_on_write"
		}
		metrics.RecordCachePopulateDiskShed(source)
		return false
	}
	// Warm-on-write may block waiting for its reserved budget, so it reserves the
	// byte budget FIRST and takes the count slot only once budget is secured.
	// Reversing this (count-then-blocking-budget) would let a waiting warm hold a
	// count slot for the whole wait, shedding read-miss populates that have budget
	// headroom and exhausting MaxConcurrentWrites under a burst of warms.
	if prio == priorityWarmWrite {
		if !s.acquireCacheBytes(ctx, weight, prio) {
			return false
		}
		// The count slot is shared with read-miss populates, so protecting only the
		// byte budget still lets a read-miss flood that fills every slot shed a warm
		// that already holds its reserved bytes. Wait for a slot too, bounded by ctx
		// (the caller's warm-acquire deadline); free the held budget if it never comes.
		if s.cacheSemaphore != nil {
			select {
			case s.cacheSemaphore <- struct{}{}:
			case <-ctx.Done():
				if s.populateBudget != nil {
					s.populateBudget.release(weight) // hand back budget we can't use
				}
				return false
			}
		}
		return true
	}

	// Read-miss acquires non-blocking: count slot then byte budget.
	if s.cacheSemaphore != nil {
		select {
		case s.cacheSemaphore <- struct{}{}:
		default:
			return false
		}
	}
	if !s.acquireCacheBytes(ctx, weight, prio) {
		if s.cacheSemaphore != nil {
			<-s.cacheSemaphore // hand back the count slot we just took
		}
		return false
	}
	return true
}

// releaseCacheSlot releases a slot reserved by acquireCacheSlot. `weight` must
// match the value passed to the paired acquireCacheSlot.
func (s *Service) releaseCacheSlot(weight int64) {
	if s.populateBudget != nil {
		s.populateBudget.release(weight)
	}
	if s.cacheSemaphore != nil {
		<-s.cacheSemaphore
	}
}

// statusRecorder wraps http.ResponseWriter to capture the response status code
// written while forwarding an upstream response. Mutating handlers use the
// upstream status to gate post-forward cache re-invalidation on an actual 2xx,
// even when response delivery later fails; otherwise a rejected PUT/DELETE/COPY
// would still fence the destination and discard a valid racing refill, causing
// later reads to miss unnecessarily.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (rec *statusRecorder) WriteHeader(code int) {
	rec.status = code
	rec.ResponseWriter.WriteHeader(code)
}

func (rec *statusRecorder) Write(b []byte) (int, error) {
	if rec.status == 0 {
		rec.status = http.StatusOK
	}
	return rec.ResponseWriter.Write(b)
}

// Flush delegates to the underlying writer when it supports flushing, so wrapping
// never disables streaming for handlers that rely on http.Flusher.
func (rec *statusRecorder) Flush() {
	if f, ok := rec.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// wroteSuccess reports whether upstream returned a 2xx status.
func (rec *statusRecorder) wroteSuccess() bool {
	return rec.status >= 200 && rec.status < 300
}

// HandlePutObject handles PUT requests for objects.
// Invalidates cache BEFORE forwarding to ensure consistency.
func (s *Service) HandlePutObject(w http.ResponseWriter, r *http.Request) error {
	if s.config.IsTiered() {
		return s.handleTieredPut(w, r)
	}
	start := time.Now()
	bucket, key := ParseBucketKey(r)

	log.Debug().Str("bucket", bucket).Str("key", key).Msg("HandlePutObject")

	// Invalidate cache BEFORE forwarding to ensure consistency: it prevents
	// stale data from being served if forwarding succeeds but cache
	// invalidation fails. Proxy modes only — see preForwardInvalidate; in
	// tiered mode the key may hold a local-tier only-copy or a live marker
	// that a rejected forward must leave intact (tiered relies on the
	// post-success invalidation below).
	s.preForwardInvalidate(context.Background(), bucket, key)

	// Forward to Tigris, recording the upstream status. When eligible, forwardPutMaybeTee
	// tees the decoded body so we can populate the cache directly (write-through) instead of
	// a read-back warm-on-write GET; teed is non-nil only when a tee was attempted.
	// requestRejectsCache marks a no-store/private PUT that was plain-forwarded before tee
	// admission and must not start a read-back warm after a successful write.
	rec := &statusRecorder{ResponseWriter: w}
	teed, requestRejectsCache, err := s.forwardPutMaybeTee(r.Context(), rec, r, bucket, key)

	// Re-invalidate AFTER upstream confirms the write. A GET that raced the
	// in-flight PUT may have fetched the pre-PUT object and begun re-caching it;
	// this second invalidation bumps the fence past that write's decision-time
	// token, so its version-preconditioned commit loses —
	// restoring read-after-write semantics.
	// Gated on a 2xx: a rejected PUT leaves the object unchanged, so re-invalidating
	// would only discard a valid racing refill and cause an unnecessary later miss.
	// Routed through invalidateObject (like the pre-forward call) so a failure of this
	// read-after-write-critical invalidation is recorded and logged, not discarded.
	// The upstream 2xx confirms the mutation even if delivery of its response body failed.
	if rec.wroteSuccess() && s.cache.IsEnabled() {
		s.convergeInvalidation(context.Background(), bucket, key)
		teeHandled := requestRejectsCache
		if teed != nil {
			// writeThroughCache takes ownership of the reserved populate budget.
			teeHandled = s.writeThroughCache(bucket, key, teed)
			teed = nil
		}
		if !teeHandled {
			s.warmOnWrite(r, bucket, key)
		}
		// Independent of warmOnWrite: that caches whole objects and is off here,
		// while this caches only the metadata region (RFC 0002).
		s.warmParquetFooterOnWrite(r, bucket, key)
	}
	// Forward errored or upstream rejected the write: nothing cached, so release any budget
	// reserved for the tee.
	if teed != nil {
		s.releaseCacheSlot(teed.weight)
	}

	status := "success"
	if err != nil {
		status = "error"
	}
	metrics.RecordRequest("PutObject", status, metrics.SourceUpstream, time.Since(start).Seconds())

	return err
}

// HandleDeleteObject handles DELETE requests for objects.
// Invalidates cache BEFORE forwarding to ensure consistency.
func (s *Service) HandleDeleteObject(w http.ResponseWriter, r *http.Request) error {
	// Tiered mode: a local-tier object is deleted without touching upstream.
	// Anything else (upstream tier, no metadata, unvalidated caller) falls
	// through to the ordinary invalidate-and-forward below, which also clears
	// the local metadata marker.
	if s.config.IsTiered() {
		// Claim the key for the DELETE's whole duration, exactly as a PUT
		// does: a re-tier heals the object being deleted, and its commit
		// rides a context this cancels — so an in-flight heal cannot
		// resurrect the object after the version-guarded converge (which
		// only removes the pre-forward version) declines to out-delete the
		// heal's newer commit. New re-tiers are excluded until release.
		bucket, key := ParseBucketKey(r)
		s.claimRetierWrite(bucket, key)
		defer s.releaseRetierWrite(bucket, key)
		if handled, err := s.handleTieredDeleteLocal(w, r); handled {
			return err
		}
	}
	start := time.Now()
	bucket, key := ParseBucketKey(r)

	log.Debug().Str("bucket", bucket).Str("key", key).Msg("HandleDeleteObject")

	// Invalidate cache BEFORE forwarding to ensure consistency: it prevents
	// stale data from being served if forwarding succeeds but cache
	// invalidation fails. Proxy modes only — see preForwardInvalidate; in
	// tiered mode the key may hold a local-tier only-copy or a live marker
	// that a rejected forward must leave intact (tiered relies on the
	// post-success converge below).
	s.preForwardInvalidate(context.Background(), bucket, key)

	// Tiered: the post-success converge must be ORDERED. The unconditional
	// coordinator delete deliberately out-deletes racing writers — correct
	// for a proxy cache, but here a small PUT acked during the forward is
	// the local tier's only copy, and out-deleting it is data loss. Capture
	// the pre-forward token; the converge below removes exactly the state
	// this DELETE displaced, and anything newer keeps the key.
	var (
		delPrior      *cache.CachedObjectMeta
		delPriorVer   uint64
		delPriorKnown bool
	)
	if s.config.IsTiered() {
		delPrior, delPriorVer, delPriorKnown = s.captureMarkerPrior(r.Context(), bucket, key)
		_ = delPrior
	}

	// Forward to upstream, recording the upstream status.
	rec := &statusRecorder{ResponseWriter: w}
	err := s.forwarder.Forward(r.Context(), rec, r)

	// Re-invalidate AFTER upstream confirms the delete, for the same
	// read-after-write reason as HandlePutObject: a GET racing the in-flight
	// DELETE may have re-cached the not-yet-deleted object; this second
	// fence bump blocks that stale repopulation.
	// Gated on a 2xx: a rejected DELETE leaves the object present, so re-invalidating
	// would only discard a valid racing refill and cause an unnecessary later miss.
	// The upstream status remains authoritative when response-body delivery fails.
	if rec.wroteSuccess() && s.cache.IsEnabled() {
		if s.config.IsTiered() {
			s.convergeTieredDelete(bucket, key, delPriorVer, delPriorKnown)
		} else {
			s.convergeInvalidation(context.Background(), bucket, key)
		}
	}

	status := "success"
	if err != nil {
		status = "error"
	}
	metrics.RecordRequest("DeleteObject", status, metrics.SourceUpstream, time.Since(start).Seconds())

	return err
}

// HandleHeadObject handles HEAD requests for objects.
// Serves from cached metadata when available (no body fetch needed).
// Supports cache revalidation via Cache-Control: no-cache/max-age=0.
func (s *Service) HandleHeadObject(w http.ResponseWriter, r *http.Request) error {
	if s.config.IsTiered() {
		return s.handleTieredObject(w, r)
	}
	start := time.Now()
	ctx := r.Context()
	bucket, key := ParseBucketKey(r)
	forceRevalidate := shouldForceRevalidate(r)
	bypassCache := shouldBypassCache(r)

	log.Debug().Str("bucket", bucket).Str("key", key).Msg("HandleHeadObject")

	// Validate credentials before serving from cache
	result, accessKey, secretKey, err := s.forwarder.ValidateAndGetCredentials(r)
	if err != nil {
		metrics.RecordRequest("HeadObject", "auth_error", metrics.SourceLocal, time.Since(start).Seconds())
		return err
	}

	// A representation selector (?versionId, ?partNumber, response-* header
	// overrides) is not answered by the cached current-object metadata; forward
	// upstream as-is, exactly like the GET path.
	if hasRepresentationSelectors(r) {
		log.Debug().Str("bucket", bucket).Str("key", key).Strs("selectors", representationSelectorNames(r)).Msg("HEAD representation selector, forwarding upstream")
		return s.forwardRepresentationSelector(ctx, w, r, "HeadObject", start)
	}

	// Try to serve from cached metadata (no body needed)
	// Anonymous requests can also read from cache if the object's ACL is public-read.
	isAnonymous := isAnonymousRequest(r, result, err)
	if isAnonymous {
		// Never carry TAG's privileged proxy credentials into anonymous HEAD revalidation.
		accessKey, secretKey = "", ""
	}

	if (result == AuthValidated || isAnonymous) && !bypassCache && s.cache.IsEnabled() {
		meta, found, cacheErr := s.cache.GetMeta(ctx, bucket, key)
		cacheHit := cacheErr == nil && found && meta != nil
		if cacheHit && (isAnonymous || (meta.IsPublicRead() && hasNoAuthCredentials(r))) && !s.isPublicReadAllowed(ctx, bucket, meta) {
			cacheHit = false
			log.Debug().Str("bucket", bucket).Str("key", key).Msg("Skipping HEAD cache for anonymous request - object not public")
		}
		if cacheHit {
			// Client-triggered revalidation: Cache-Control: no-cache/max-age=0
			if forceRevalidate && meta.ETag != "" {
				log.Debug().Str("bucket", bucket).Str("key", key).Msg("HEAD cache hit requires revalidation (client-triggered)")
				return s.revalidateAndServeHead(ctx, w, r, bucket, key, accessKey, secretKey, meta, start)
			}

			if !forceRevalidate {
				log.Debug().Str("bucket", bucket).Str("key", key).Msg("HEAD served from cache")
				// 304 conditionals only, exactly like the proxy GET hit path
				// (writeNotModifiedFromCache): the 412 PRECONDITIONS
				// (If-Match/If-Unmodified-Since) are origin-state questions
				// RFC 9110 forbids answering from a possibly-stale cached
				// response — a mixed-writer overwrite would make TAG return a
				// hard 412 for an object whose live version matches. Those
				// belong only where TAG is authoritative (tiered/origin-less),
				// via answerConditionalsFromMeta.
				if s.writeNotModifiedFromCache(w, r, meta, "HeadObject", start) {
					return nil
				}
				serveMetaHit(w, meta, "HeadObject", start)
				return nil
			}
			// forceRevalidate but no ETag — fall through to upstream
		}
	}

	// Cache miss - forward to upstream. Set the X-Cache header (and the matching
	// hit/miss counter) before forwarding; a disabled/bypassed request is neither.
	if !s.cache.IsEnabled() {
		writeCacheStatus(w, XCacheDisabled)
	} else if bypassCache {
		writeCacheStatus(w, XCacheBypass)
	} else {
		writeCacheStatus(w, XCacheMiss)
	}
	err = s.forwarder.Forward(ctx, w, r)

	status := "success"
	if err != nil {
		status = "error"
	}
	metrics.RecordRequest("HeadObject", status, metrics.SourceUpstream, time.Since(start).Seconds())
	return err
}

// HandleCopyObject handles copy object requests.
// Invalidates cache BEFORE forwarding to ensure consistency.
func (s *Service) HandleCopyObject(w http.ResponseWriter, r *http.Request) error {
	bucket, key := ParseBucketKey(r)

	// CopyObject warming uses request Cache-Control as an admission policy just like
	// the PUT cache path. Decide before forwarding so a rejected copy can still take
	// both invalidation fences without starting either warmer.
	requestRejectsCache := false
	if !s.config.IsTiered() && s.cache.IsEnabled() && (s.config.Cache.WarmOnWrite || s.config.Cache.ParquetOptimization) {
		if cacheControls := r.Header["Cache-Control"]; len(cacheControls) > 0 {
			requestRejectsCache = hasNoCacheDirectives(cacheControls)
		}
	}

	log.Debug().Str("bucket", bucket).Str("key", key).Msg("HandleCopyObject")

	// Invalidate cache for destination object BEFORE forwarding to ensure
	// consistency: it prevents stale data from being served if forwarding
	// succeeds but cache invalidation fails. Proxy modes only — see
	// preForwardInvalidate; in tiered mode the destination may be a
	// local-tier only-copy that a failed copy must leave intact.
	if s.cache.IsEnabled() {
		s.preForwardInvalidate(context.Background(), bucket, key)
	}

	// Tiered: the post-success converge must be ORDERED, exactly as for a
	// forwarded DELETE. The unconditional converge out-deletes racing
	// writers — a small PUT acked while the copy is in flight is the local
	// tier's only copy, and out-deleting it is data loss. Claim the key
	// (cancels/excludes re-tiers) and capture the pre-forward token; the
	// converge removes only the state this copy displaced.
	var (
		cpPriorVer   uint64
		cpPriorKnown bool
	)
	if s.config.IsTiered() {
		s.claimRetierWrite(bucket, key)
		defer s.releaseRetierWrite(bucket, key)
		_, cpPriorVer, cpPriorKnown = s.captureMarkerPrior(r.Context(), bucket, key)
	}

	// Forward to upstream, capturing the response so we can confirm the copy
	// actually succeeded. CopyObject signals failure either with a non-2xx status
	// or — famously — a 200 OK carrying an <Error> body, and Forward would report
	// neither.
	capture, err := s.forwarder.ForwardWithCapture(r.Context(), w, r)

	// Re-invalidate the destination AFTER upstream confirms the copy, for the same
	// read-after-write reason as HandlePutObject: a GET racing the in-flight copy
	// may have re-cached the pre-copy destination object; this second fence bump
	// blocks that stale repopulation.
	// Gated on a confirmed-successful copy: a rejected copy leaves the destination
	// unchanged, so re-invalidating would only discard a valid racing refill.
	if err == nil && s3WriteSucceeded(capture) && s.cache.IsEnabled() {
		if s.config.IsTiered() {
			// The copied object lives upstream and reads as a miss until
			// re-put (documented v1 limitation); converge the displaced
			// destination state under its pre-forward token only.
			s.convergeTieredDelete(bucket, key, cpPriorVer, cpPriorKnown)
		} else {
			s.convergeInvalidation(context.Background(), bucket, key)
			if !requestRejectsCache {
				s.warmOnWrite(r, bucket, key)
				s.warmParquetFooterOnWrite(r, bucket, key)
			}
		}
	}

	return err
}

// s3WriteSucceeded reports whether a captured mutation response indicates the write
// actually happened: a 2xx status whose body is not an S3 <Error> document. Both
// CopyObject and CompleteMultipartUpload can return 200 OK with an error body for an
// operation that failed mid-flight, so status alone is not enough.
//
// It deliberately does NOT gate on capture.Complete. The two ways to be wrong are
// not symmetric: treating a failed write as successful only re-invalidates an object
// that didn't change (an extra cache miss), while treating a successful write as
// failed skips the invalidation and can leave a racing refill of the OLD object
// cached — serving stale data. So an unconfirmable outcome must be assumed
// successful. An incomplete capture still detects a failure whenever the <Error>
// root element was captured (isS3ErrorBody only reads the first element); only a body
// truncated before that root reads as success, which is the safe side.
func s3WriteSucceeded(capture *ResponseCapture) bool {
	if capture == nil || capture.StatusCode < 200 || capture.StatusCode >= 300 {
		return false
	}
	return !isS3ErrorBody(capture.Body)
}

// invalidateObject removes an object's cached metadata (a fenced CAS delete) and
// records the true outcome of the attempt. A failed backend invalidation is recorded
// as an error rather than success: a false-green delete metric would hide the very
// read-after-write hazard the invalidation exists to prevent, since the stale entry
// is still in place. It is a no-op when the cache is disabled.
// The error return matters only to origin-less callers, where the cache is the
// only store and an acked-but-failed delete keeps serving until TTL. Proxy-mode
// callers ignore it: there the origin is authoritative and the upstream DELETE
// already succeeded, so a failed local invalidation is a stale-cache blip.
// preForwardInvalidate is the proxy-mode "invalidate BEFORE forwarding"
// consistency step, shared by the mutating handlers (DELETE, CopyObject,
// CompleteMultipartUpload, bulk DeleteObjects). Dropping the cached entry up
// front protects against a failed forward; a GET racing a successful mutation
// can still refill the old upstream object, so the post-success converge remains
// necessary. In TIERED mode the cache is authoritative and a local-tier entry is
// the ONLY copy, so destroying it before upstream has authorized and confirmed
// the operation turns a rejected request into data loss (and drops a live marker
// on a failed upstream-tier op). Tiered mutation paths use their mode-specific
// post-success state updates instead.
// convergeInvalidation is the synchronous post-success invalidation used by
// proxy-mode mutation handlers. Most callers stream the upstream response before
// calling it; bulk DeleteObjects stages its captured response until this helper
// returns, under a context bounded by bulkDeleteFenceTimeout. One immediate retry absorbs a transient backend failure. Returning
// means the attempts finished, not that the backend fence succeeded; if both
// attempts fail, stale metadata may remain until TTL and the failure stays visible
// as tag_cache_operations_total{operation="delete",result="error"} (the dashboard's
// invalidation-errors panel). Callers that already committed a response cannot
// recall it; bulk DeleteObjects still waits for the helper to return before commit.
func (s *Service) convergeInvalidation(ctx context.Context, bucket, key string) {
	if s.invalidateObject(ctx, bucket, key) == nil {
		return
	}
	_ = s.invalidateObject(ctx, bucket, key)
}

// convergeTieredDelete is the tiered post-success invalidation for the
// forwarded DELETE paths: it removes exactly the state the DELETE displaced
// (the pre-forward token), so a small PUT acked during the forward — the
// local tier's only copy — is never out-deleted the way the proxy-mode
// unconditional converge deliberately does. A refused removal means a newer
// write owns the key, which is the correct outcome. With the prior unknown
// (its read failed) nothing is removed: the possibly-stale marker serves
// until TTL — an availability inconsistency, chosen over unguarded deletion
// in the mode where the cache is the store.
func (s *Service) convergeTieredDelete(bucket, key string, priorVersion uint64, priorKnown bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if !priorKnown {
		log.Warn().Str("bucket", bucket).Str("key", key).Msg("Tiered DELETE converge skipped - prior unknown; possibly-stale metadata serves until TTL")
		return
	}
	// One immediate retry absorbs the transient class (the discipline
	// convergeInvalidation also applies). A direct-streaming caller may already
	// have committed the upstream response; HandleDeleteObjects commits its
	// captured response after this helper returns. The version guard is kept on
	// both attempts. If the prior is unknown or both attempts return backend
	// errors, old metadata may remain authoritative until TTL; the failure stays
	// visible on the invalidation-errors metric. A version mismatch leaves the
	// newer state in place.
	_, err := s.cache.DeleteMetaIfVersion(ctx, bucket, key, priorVersion)
	if err != nil {
		_, err = s.cache.DeleteMetaIfVersion(ctx, bucket, key, priorVersion)
	}
	if err != nil {
		metrics.RecordCacheOperation("delete", "error")
		log.Debug().Err(err).Str("bucket", bucket).Str("key", key).Msg("Tiered DELETE converge failed after retry; stale metadata may serve until TTL")
		return
	}
	metrics.RecordCacheOperation("delete", "success")
}

func (s *Service) preForwardInvalidate(ctx context.Context, bucket, key string) {
	if s.config.IsTiered() {
		return
	}
	s.invalidateObject(ctx, bucket, key)
}

func (s *Service) invalidateObject(ctx context.Context, bucket, key string) error {

	if !s.cache.IsEnabled() {
		return nil
	}
	if err := s.cache.Delete(ctx, bucket, key); err != nil {
		metrics.RecordCacheOperation("delete", "error")
		log.Debug().Err(err).Str("bucket", bucket).Str("key", key).Msg("Cache invalidation failed")
		return err
	}
	metrics.RecordCacheOperation("delete", "success")
	return nil
}

// warmOnWrite repopulates the cache after a successful write by triggering a
// background full-object fetch, so a read soon after the write hits cache
// (cache-warm-on-write; see cache.warm_on_write). It is best-effort and fully
// detached: triggerBackgroundCacheFetch deduplicates concurrent warms, sheds under
// the populate byte budget, and reads its own decision-time token before the GET
// so an invalidation racing the warm refuses the commit. Safe to call on every
// successful write.
//
// Credentials and public-read handling depend on how the write was authenticated,
// because a write proves nothing about who may READ the object:
//
//   - Authenticated write (anonymous=false): warm with the write's credentials
//     (TAG's own in transparent mode, the client's in signing mode) via a signed
//     fetch, which is never marked public-read. The cached entry serves authenticated
//     reads; a signing-mode write-only client's warm will fail, exactly as its own
//     read would.
//   - Anonymous write (anonymous=true): warm with an UNSIGNED fetch. A successful
//     anonymous write only proves public-WRITE, so we must not infer public-read from
//     it. Instead the anonymous fetch itself is the probe: upstream returns 200 only if
//     the object is genuinely publicly READABLE (then it is cached public-read, so
//     anonymous reads hit) and 403 otherwise (nothing is cached, so a private object in
//     a public-write bucket is never exposed). This mirrors the read path, which
//     likewise caches public-read only after a successful anonymous read.
//
// Best-effort caveat: warms are keyed by bucket/key for dedup, so if any fetch for
// this key is already in flight — a concurrent read-path warm, or the warm from a
// rapid prior write to the same key — this warm coalesces into that one and is
// dropped. When it coalesces into a fetch that predates this write, that fetch's own
// populate is fence-blocked (its decision-time token predates this write's
// invalidation), so it writes nothing either: the key is simply left absent, not
// left stale. The next read then misses and inline-populates the current object.
// This can never serve a stale object — the same fence that blocks the racing
// populate is the read-after-write guard.
func (s *Service) warmOnWrite(r *http.Request, bucket, key string) {
	if !s.config.Cache.WarmOnWrite || !s.cache.IsEnabled() {
		return
	}
	// Never in tiered mode: a warm is a populate with none of tiered's guards
	// (no write claim, no tier decision), and it would establish a local-tier
	// entry for an object the mode documents as read-as-miss (copies,
	// multipart completions). The re-tier is tiered's one read-triggered
	// populate.
	if s.config.IsTiered() {
		return
	}

	// Anonymous write → anonymous warm (unsigned fetch, public-read learned from the
	// probe). See the doc comment: never infer public-read from a public write.
	if hasNoAuthCredentials(r) {
		// Token at trigger time: the absence token if this write's invalidation
		// succeeded, the surviving stale row's live version if it failed — the
		// warm then repairs exactly that state and loses to anything newer,
		// including a fenced delete landing mid-fetch.
		warmTok, ok := s.warmToken(s.workers.ctx, bucket, key)
		if !ok {
			return
		}
		metrics.WarmOnWriteTriggered.Inc()
		s.triggerBackgroundCacheFetch(bucket, key, "", "", true /*anonymous*/, priorityWarmWrite, warmTok)
		return
	}

	_, accessKey, secretKey, err := s.forwarder.ValidateAndGetCredentials(r)
	if err != nil || accessKey == "" || secretKey == "" {
		return
	}
	warmTok, ok := s.warmToken(s.workers.ctx, bucket, key)
	if !ok {
		return
	}
	metrics.WarmOnWriteTriggered.Inc()
	s.triggerBackgroundCacheFetch(bucket, key, accessKey, secretKey, false /*anonymous*/, priorityWarmWrite, warmTok)
}

// warmToken reads a warm trigger's decision-time token. ok=false means the
// token could not be read and the warm must be SKIPPED: expected=0 is the
// legacy unordered put-if-absent and would publish over a fence.
func (s *Service) warmToken(ctx context.Context, bucket, key string) (uint64, bool) {
	_, tok, _, err := s.cache.GetMetaWithVersion(ctx, bucket, key)
	if err != nil {
		log.Debug().Err(err).Str("bucket", bucket).Str("key", key).Msg("Warm skipped - decision-time token unavailable")
		return 0, false
	}
	return tok, true
}

// bucketRevocationTimeout bounds a bucket-level public-read epoch update after
// upstream confirms a 2xx policy or ACL mutation.
const bucketRevocationTimeout = 10 * time.Second

// isPublicReadAllowed reports whether meta may be served to an anonymous caller.
// It verifies both the entry's public-read ACL and the bucket's current
// public-read revocation epoch, failing closed on cache read errors.
// Authenticated callers never invoke this helper.
func (s *Service) isPublicReadAllowed(ctx context.Context, bucket string, meta *cache.CachedObjectMeta) bool {
	if meta == nil || !meta.IsPublicRead() {
		return false
	}
	epoch, err := s.cache.GetBucketPublicReadEpoch(ctx, bucket)
	if err != nil {
		log.Debug().Err(err).Str("bucket", bucket).Str("key", meta.Key).
			Msg("Skipping anonymous cache hit - bucket public-read epoch unavailable")
		return false
	}
	return meta.PublicReadEpoch == epoch
}

// capturePublicReadEpoch reads the bucket's decision-time public-read epoch
// before an anonymous upstream fetch. Non-anonymous callers return (0, true)
// without touching the cache. On a cache read failure for an anonymous caller,
// ok is false so the caller skips caching an un-fenced public-read entry.
func (s *Service) capturePublicReadEpoch(ctx context.Context, bucket string, anonymous bool) (uint64, bool) {
	if !anonymous || !s.cache.IsEnabled() {
		return 0, true
	}
	epoch, err := s.cache.GetBucketPublicReadEpoch(ctx, bucket)
	if err != nil {
		log.Debug().Err(err).Str("bucket", bucket).
			Msg("Skipping anonymous cache populate - bucket public-read epoch unavailable")
		return 0, false
	}
	return epoch, true
}

// convergeBucketPublicReadRevocation advances bucket's public-read revocation
// epoch after upstream confirms a 2xx access mutation, with one immediate retry
// to absorb transient backend errors (matching convergeInvalidation).
func (s *Service) convergeBucketPublicReadRevocation(ctx context.Context, bucket string) {
	if !s.cache.IsEnabled() || bucket == "" {
		return
	}
	revCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bucketRevocationTimeout)
	defer cancel()
	if _, err := s.cache.RevokeBucketPublicRead(revCtx, bucket); err == nil {
		metrics.RecordCacheOperation("delete", "success")
		return
	}
	if _, err := s.cache.RevokeBucketPublicRead(revCtx, bucket); err != nil {
		metrics.RecordCacheOperation("delete", "error")
		log.Warn().Err(err).Str("bucket", bucket).
			Msg("Bucket public-read cache revocation failed after retry; cached public entries may serve until TTL")
		return
	}
	metrics.RecordCacheOperation("delete", "success")
}

// bucketAccessRevokingWriter wraps http.ResponseWriter to advance the bucket's
// public-read revocation epoch before committing a confirmed 2xx status to the
// client. Direct streaming is preserved without buffering, non-2xx responses
// never trigger revocation, and a later downstream body-write error still
// retains the confirmed-success revocation.
type bucketAccessRevokingWriter struct {
	http.ResponseWriter
	headerWritten bool
	revoke        func()
}

func (w *bucketAccessRevokingWriter) WriteHeader(code int) {
	if code >= 100 && code < 200 && code != http.StatusSwitchingProtocols {
		w.ResponseWriter.WriteHeader(code)
		return
	}
	if !w.headerWritten {
		w.headerWritten = true
		if code >= 200 && code < 300 {
			w.revoke()
		}
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *bucketAccessRevokingWriter) Write(b []byte) (int, error) {
	if !w.headerWritten {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(b)
}

func (w *bucketAccessRevokingWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *bucketAccessRevokingWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// HandleBucketAccessMutation forwards a bucket-level access mutation
// (PutBucketPolicy, DeleteBucketPolicy, PutBucketAcl, PutPublicAccessBlock,
// PutBucketOwnershipControls, DeleteBucket) and, on a confirmed 2xx upstream
// response, advances the bucket's public-read revocation epoch so previously
// cached objects are no longer served anonymously from cache.
func (s *Service) HandleBucketAccessMutation(w http.ResponseWriter, r *http.Request) error {
	bucket, _ := ParseBucketKey(r)
	if !s.cache.IsEnabled() || bucket == "" {
		return s.forwarder.Forward(r.Context(), w, r)
	}
	rw := &bucketAccessRevokingWriter{
		ResponseWriter: w,
		revoke: func() {
			s.convergeBucketPublicReadRevocation(r.Context(), bucket)
		},
	}
	return s.forwarder.Forward(r.Context(), rw, r)
}

// HandlePassthrough handles requests that are passed through without caching.
func (s *Service) HandlePassthrough(w http.ResponseWriter, r *http.Request) error {
	return s.forwarder.Forward(r.Context(), w, r)
}

// HandleCompleteMultipartUpload handles CompleteMultipartUpload with idempotency caching.
// A fully captured successful response is cached for five seconds, bound to the
// locally validated caller, and replayed only to that same principal for the exact
// bucket, key, and upload ID. Any other caller is forwarded upstream, which gives
// the authoritative answer and never leaks the completed object's ETag or existence.
func (s *Service) HandleCompleteMultipartUpload(w http.ResponseWriter, r *http.Request) error {
	bucket, key := ParseBucketKey(r)
	uploadId := r.URL.Query().Get("uploadId")
	ctx := r.Context()

	log.Debug().Str("bucket", bucket).Str("key", key).Str("uploadId", uploadId).Msg("HandleCompleteMultipartUpload")

	// Identify the caller before forwarding. Only a locally validated principal can
	// replay a cached completion or have one saved for it, and the identity must be
	// taken now: a long completion can outlive the SigV4 age window before its
	// response is captured, so it could not be validated afterwards.
	var principal string
	if s.cache.IsEnabled() {
		principal = s.completionPrincipal(r)
	}

	// Check ocache first for idempotent completion (works across TAG pods).
	// A replay returns the already-completed response without touching upstream and
	// without changing the object, so it needs no read-cache invalidation — the first
	// completion (below) already invalidated it.
	if principal != "" {
		entry, found, err := s.cache.GetCompletion(ctx, bucket, key, uploadId, principal)
		// The cache read may have waited on a remote peer, during which an upstream
		// 403 can revoke the caller's grant; re-validate at the replay decision point.
		if err == nil && found && s.completionPrincipal(r) == principal {
			log.Debug().Str("uploadId", uploadId).Msg("CompleteMultipartUpload cache hit - returning cached response")
			for k, v := range entry.Headers {
				w.Header().Set(k, v)
			}
			w.WriteHeader(entry.StatusCode)
			_, _ = w.Write(entry.Body)
			return nil
		}
	}

	// Invalidate the object's read cache BEFORE forwarding. Completing a multipart
	// upload overwrites the object, so any previously cached version is now stale;
	// like PutObject/DeleteObject/CopyObject, invalidate up front so a forward that
	// succeeds but whose post-invalidation fails can't leave stale data served.
	// Proxy modes only — see preForwardInvalidate; in tiered mode the key may
	// hold a local-tier only-copy that a failed completion must leave intact.
	s.preForwardInvalidate(context.Background(), bucket, key)

	// Tiered: the completed object assembles UPSTREAM, so on success it gets a
	// BodyUpstream marker — like a large PUT — instead of the old read-as-miss
	// punt. Same discipline as handleTieredPut: the key is claimed for the
	// handler's duration (cancels and excludes re-tiers), and the prior + its
	// decision token are captured BEFORE the forward so the marker commit is
	// ordered against anything racing the completion. Credentials (when the
	// request validates) let the marker be built from an upstream HEAD with a
	// real Content-Length.
	var (
		mpPrior      *cache.CachedObjectMeta
		mpPriorVer   uint64
		mpPriorKnown bool
		mpAK, mpSK   string
	)
	if s.config.IsTiered() {
		s.claimRetierWrite(bucket, key)
		defer s.releaseRetierWrite(bucket, key)
		mpPrior, mpPriorVer, mpPriorKnown = s.captureMarkerPrior(ctx, bucket, key)
		if result, ak, sk, aerr := s.forwarder.ValidateAndGetCredentials(r); aerr == nil && result == AuthValidated {
			mpAK, mpSK = ak, sk
		}
	}

	// Forward to upstream with response capture
	capture, err := s.forwarder.ForwardWithCapture(ctx, w, r)
	if err != nil {
		return err
	}

	// Re-invalidate AFTER upstream confirms the completion, for the same
	// read-after-write reason as HandlePutObject: a GET racing the in-flight
	// completion may have re-cached the pre-overwrite object; this second fence bump
	// blocks that stale repopulation. Gated on a confirmed-successful completion
	// (2xx and not a 200-with-<Error> body) so a failed completion, which leaves the
	// object unchanged, doesn't discard a valid racing refill.
	completed := s3WriteSucceeded(capture)
	if completed && s.cache.IsEnabled() {
		if s.config.IsTiered() {
			// The marker IS the post-completion cache state: stamping it under
			// the pre-forward token replaces the proxy-mode invalidate (which
			// would bump the version and refuse the marker), and the object is
			// immediately readable — HEAD from the marker, GET forwarded.
			s.stampUpstreamMarkerAfterCompletion(bucket, key, completedMultipartETag(capture), mpAK, mpSK, mpPrior, mpPriorVer, mpPriorKnown)
		} else {
			s.convergeInvalidation(context.Background(), bucket, key)
			// Warm-on-write is the only way to make a multipart-completed object hot:
			// TAG never sees its assembled body, so a write-through tee is impossible.
			s.warmOnWrite(r, bucket, key)
			// The path that matters for parquet: ingestors write via multipart, so this
			// is where a freshly written file's metadata gets warmed (RFC 0002).
			writtenETag := completedMultipartETag(capture)
			footerETag := ""
			if s.config.Cache.MetaOnWrite && s.config.Cache.ParquetOptimization && isParquetKey(key) {
				footerETag = writtenETag
			}
			s.warmParquetFooterOnWriteWithETag(r, bucket, key, footerETag)
			// Prototype: establish the metadata entry so the first read does not pay an
			// upstream round trip to discover it. Multipart is the gap — write-through
			// cannot tee a body TAG never sees.
			s.cacheBlockMetaOnWrite(r, bucket, key, writtenETag)
		}
	}

	// Cache a genuine, fully captured success (not a 200-with-<Error> body) for
	// idempotent replays, bound to the caller validated at request start. A
	// completion whose caller could not be identified locally is not cached, so
	// it can never be replayed to anyone.
	if completed && capture.Complete && principal != "" {
		if cacheErr := s.cache.PutCompletion(ctx, bucket, key, uploadId, principal, capture.StatusCode, capture.Headers, capture.Body); cacheErr != nil {
			log.Debug().Err(cacheErr).Msg("Failed to cache completion response")
			// Don't fail the request if caching fails
		}
	}

	return nil
}

// completionPrincipal returns the access key of a caller the forwarder validates
// locally, or "" when the caller cannot be identified. In signing mode that is a
// signature check against the credential store; in transparent mode it is the
// signature check against learned keys plus the caller's current bucket grant —
// the same validation that gates serving cached objects. The access key comes
// from the client's own auth info in both modes (transparent mode's
// ValidateAndGetCredentials returns the proxy's upstream credentials).
func (s *Service) completionPrincipal(r *http.Request) string {
	validationRequest, ok := completionRequestForLocalValidation(r)
	if !ok {
		return ""
	}
	result, _, _, err := s.forwarder.ValidateAndGetCredentials(validationRequest)
	if err != nil || result != AuthValidated {
		return ""
	}
	authInfo, err := auth.ParseAuthInfo(r)
	if err != nil {
		return ""
	}
	return authInfo.AccessKey
}

// completionRequestForLocalValidation returns the request to validate locally.
// The validator requires X-Amz-Content-Sha256 on non-GET requests, but a presigned
// POST completion legitimately omits it and is signed over UNSIGNED-PAYLOAD; supply
// that marker on a clone so validation can run without changing the request that
// is forwarded upstream. A request that neither carries the hash nor is presigned
// cannot be validated locally.
func completionRequestForLocalValidation(r *http.Request) (*http.Request, bool) {
	if r.Header.Get("X-Amz-Content-Sha256") != "" {
		return r, true
	}
	if !auth.IsPresignedRequest(r) {
		return r, false
	}
	authInfo, err := auth.ParseAuthInfo(r)
	if err != nil || !authInfo.IsPresigned {
		return r, false
	}
	for _, header := range authInfo.SignedHeaders {
		if strings.EqualFold(header, "x-amz-content-sha256") {
			return r, false
		}
	}

	validationRequest := r.Clone(r.Context())
	validationRequest.Header = r.Header.Clone()
	validationRequest.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
	return validationRequest, true
}

// ParseBucketKey extracts bucket and key from request path.
func ParseBucketKey(r *http.Request) (bucket, key string) {
	path := strings.TrimPrefix(r.URL.Path, "/")
	parts := strings.SplitN(path, "/", 2)
	if len(parts) >= 1 {
		bucket = parts[0]
	}
	if len(parts) >= 2 {
		key = parts[1]
	}
	return
}

// hasNonEmptyHeader reports whether h contains any non-empty value for name.
func hasNonEmptyHeader(h http.Header, name string) bool {
	for _, v := range h.Values(name) {
		if v != "" {
			return true
		}
	}
	return false
}

// isAuthQueryParam reports whether a query parameter name carries S3
// authentication credentials, a signature, or a temporary security token
// (SigV4 or SigV2). Non-credential metadata such as stray expiry/date
// parameters is excluded so public-bucket links with leftover parameters remain
// anonymous.
func isAuthQueryParam(name string) bool {
	switch {
	case strings.EqualFold(name, "X-Amz-Credential"),
		strings.EqualFold(name, "X-Amz-Signature"),
		strings.EqualFold(name, "X-Amz-Security-Token"),
		strings.EqualFold(name, "AWSAccessKeyId"),
		strings.EqualFold(name, "Signature"),
		strings.EqualFold(name, "SecurityToken"):
		return true
	default:
		return false
	}
}

// hasNoAuthCredentials reports whether the request carries no S3 authentication
// credentials (neither auth headers nor SigV4/SigV2 query credentials).
// Malformed query strings fail closed and return false.
func hasNoAuthCredentials(r *http.Request) bool {
	if hasNonEmptyHeader(r.Header, "Authorization") ||
		hasNonEmptyHeader(r.Header, "X-Amz-Security-Token") {
		return false
	}
	if r.URL == nil || r.URL.RawQuery == "" {
		return true
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return false
	}
	for name := range query {
		if isAuthQueryParam(name) {
			return false
		}
	}
	return true
}

// isAnonymousRequest reports whether the request carries no authentication
// credentials and local auth returned AuthNotValidated with no error.
func isAnonymousRequest(r *http.Request, result AuthResult, authErr error) bool {
	return authErr == nil && result == AuthNotValidated && hasNoAuthCredentials(r)
}

// parseContentRange parses a "bytes START-END/TOTAL" Content-Range header. total is the object
// size (0 if the header is absent, the total is "*", or it is unparseable — total extraction is
// prefix-independent to preserve historical behavior). hasBounds is true only when the "bytes "
// prefix and numeric START-END are present and parsed, so the unsatisfied-range form
// "bytes */TOTAL" yields total>0 with hasBounds=false.
func parseContentRange(contentRange string) (start, end, total int64, hasBounds bool) {
	if contentRange == "" {
		return 0, 0, 0, false
	}
	slashIdx := strings.LastIndex(contentRange, "/")
	if slashIdx == -1 {
		return 0, 0, 0, false
	}
	if totalStr := contentRange[slashIdx+1:]; totalStr != "*" {
		if t, err := strconv.ParseInt(totalStr, 10, 64); err == nil {
			total = t
		}
	}
	const prefix = "bytes "
	if !strings.HasPrefix(contentRange, prefix) {
		return 0, 0, total, false
	}
	rangePart := contentRange[len(prefix):slashIdx] // "START-END" or "*"
	dashIdx := strings.IndexByte(rangePart, '-')
	if dashIdx == -1 {
		return 0, 0, total, false
	}
	s, err1 := strconv.ParseInt(rangePart[:dashIdx], 10, 64)
	e, err2 := strconv.ParseInt(rangePart[dashIdx+1:], 10, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, total, false
	}
	return s, e, total, true
}

// GetRegion returns the configured upstream region.
func (s *Service) GetRegion() string {
	return s.config.Upstream.Region
}

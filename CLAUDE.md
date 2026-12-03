# TAG (Tigris Acceleration Gateway)

High-performance S3-compatible caching proxy for Tigris object storage with embedded distributed cache.

## Build & Test Commands

```bash
# Build
make build          # Build the binary (auto-downloads dependencies)
make install-deps   # Install system dependencies (compression libs)

# Unit tests
make test           # Run unit tests
make test-auth      # Run auth package tests
make test-cache     # Run cache package tests
make test-proxy     # Run proxy package tests
make test-race      # Run tests with race detector
make test-coverage  # Generate coverage report

# Integration tests
make test-integration  # Run integration tests
make test-all          # Run all tests (unit + integration)

# Code quality
make lint           # Run linters (vet, gofmt check, mod tidy)
make lint-fix       # Fix linting issues
make fmt            # Format code
make check          # Run all checks (fmt, vet, test)

# Run
make run            # Run TAG with default options
make run-verbose    # Run TAG with debug logging

# S3 compatibility tests
make s3-test-local  # Start TAG locally with embedded cache
make s3-tests       # Run S3 compatibility tests (ceph s3-tests)
make s3-test-local-down  # Stop local TAG and cleanup

# Cleanup
make clean          # Remove binary and generated files
make clean-all      # Remove everything including cache data
```

Filter tests with `TEST` or `TESTRUN` variables:
```bash
TEST=TestGetObject make test
TESTRUN="TestBroadcast" make test-proxy
```

## Developer Setup

All dependencies are public, including the Tigris `ocache` modules (`github.com/tigrisdata/ocache/*`). No `GOPRIVATE` or Git URL rewriting is required — `make build`, `go mod tidy`, and `go get` work with a stock Go toolchain.

## Core Architecture

- **Embedded OCache**: Uses `github.com/tigrisdata/ocache/embedded` (no external cache server)
- **Optional Clustering**: Memberlist gossip for discovery, gRPC for cache key routing between nodes
- **Broadcast/Subscriber Pattern**: Request coalescing via `proxy/broadcast/` - streams chunks to multiple listeners simultaneously
- **Two-Key Cache Storage**: Objects stored as `meta|bucket|key` (headers/ETag) and `body|bucket|key` (raw bytes)
- **Meta Coordination Strategy**: Invalidation/populate ordering is a construction-time strategy (`cache/coordinator.go`, `cache.legacy_coordination`). Default is the legacy tombstone mechanism (safe for any cluster mix, including direct ≤v1.20 upgrades); flipping the flag off selects fenced CAS ops (ocache v1.13.0, ocache#267) where every populate commits under a decision-time version token and writes that observed pre-delete state lose atomically. The proxy layer is mode-blind — it carries an opaque token, never branches on the mode
- **Ingress Admission**: `server.max_inflight_requests` (default 1024) bounds concurrently-served S3 requests; excess is shed with 503 SlowDown. Operational endpoints (`/health`, `/metrics`, `/debug/pprof/*`) are exempt. `0`/unset = default, negative = disabled. In tiered mode `server.max_upstream_reads` (default 256) separately caps GETs relayed from upstream (upstream-tier and unvalidated), shedding the excess with 503 SlowDown so slow large relays cannot hold every slot.
- **Semaphore-Gated Cache Writes**: `cache.max_concurrent_writes` (default 256) bounds concurrent cache-populate operations; when saturated, objects are served from upstream without being cached. `0`/unset = default, negative = disabled.
- **Disk-Budget Populate Shedding**: `cache.populate_shed_disk_ratio` (default 1.05) sheds populates while tracked disk usage is at or above that fraction of `max_disk_usage_bytes`. Two layers: the proxy pre-checks THIS node (tiered PUTs go upstream, re-tiers and proxy populates skip) and the engine enforces it at the OWNING node for body writes (`cache.SheddableBodyPutter` / `ErrPopulateShed`: a refused tiered PUT answers 503 SlowDown, other populates skip). Metadata, markers and tombstones are never shed. `tag_cache_populate_disk_shed_total{source}`. Only with a disk cap; negative = disabled. `cache.populate_shed_reject` makes the local pre-check answer 503 SlowDown instead of placing the PUT upstream.

## Key Dependencies

- `github.com/tigrisdata/ocache/embedded` - Embedded cache with RocksDB storage
- `github.com/tigrisdata/ocache/client` - Cache client interface (CacheClient)
- `github.com/goccy/go-json` - Fast JSON (replaces encoding/json)
- `github.com/aws/aws-sdk-go-v2` - AWS SigV4 signing

## Commit & PR Conventions

PR titles and commit messages must use [Conventional Commits](https://www.conventionalcommits.org/) format with one of these prefixes: `feat`, `fix`, `perf`, `docs`, `style`, `refactor`, `test`, `build`, `ci`, `chore`, `revert`. Example: `feat: add chunked transfer encoding support`. PR title format is enforced by CI (`amannn/action-semantic-pull-request@v5`) — always verify PR titles match before submitting.

## User Preferences

- **Prioritize impact over complexity**: Focus on significant improvements without over-engineering
- **Zero added latency**: Prefer patterns like stream multiplexing over explicit batching delays
- **Linux + macOS support**: OS-specific optimizations must have viable fallbacks
- **Clear plan separation**: When changes span multiple codebases (OCache vs TAG), maintain distinct plans
- **High-signal code reviews only**: Focus exclusively on objective bugs and clear CLAUDE.md violations. Avoid subjective suggestions, nitpicks, pre-existing issues, linter-catchable issues, or general code quality concerns not explicitly mandated
- **Makefile help target**: New Makefile targets must include corresponding entries in the `help` target with usage examples
- **Local TLS testing**: Prefer Makefile targets for local TLS testing with self-signed certificates. Use `--insecure` / `-k` flags when needed

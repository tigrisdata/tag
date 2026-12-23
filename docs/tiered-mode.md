# Tiered Store Mode

`mode: tiered` (or `TAG_MODE=tiered`) runs TAG as a two-tier cache in front of
an upstream that is a cheap, capacity-priced store — not the system of record.
The caller (typically another cache layer) treats TAG's 404 as "not cached" and
falls back to its own authoritative store.

## Semantics

**Local metadata is authoritative for existence.** TAG keeps metadata for every
object it holds, stamped with the tier the body lives in. A metadata miss
answers `NoSuchKey` immediately — no upstream request, in either tier.

After a local-tier GET passes its body-presence probe, an unclassified body-read
failure before response commitment is returned as an error and leaves the
metadata intact for a retry. For a live request, the HTTP handler maps it to an
internal server error. Only confirmed absence or a detected body-length or
backend-corruption failure is converted to `NoSuchKey`; cleanup remains guarded
against a newer metadata version. Once response headers are committed, the
existing incomplete/aborted stream handling remains in force; TAG cannot replace
that response with an S3 error document.

**Small objects (declared size ≤ `cache.size_threshold`) are the local tier.**
In signing tiered mode, PUT streams the object directly into the local cache —
the body is never buffered in memory, so the threshold can be sized to the
workload without a per-request memory cost. The MD5 ETag is computed over the
decoded bytes as they stream; because the ETag cannot exist before the last
byte, the body is keyed by a per-write id carried in the metadata (`BodyRef`),
and the metadata commit is what makes the entry visible. After admission and any
local precondition pass and the full body passes its declared-length and any
Content-MD5 checks, a PUT routed to the local tier checks a concrete SigV4
payload hash against the streamed bytes before that commit. Conditional writes
against an upstream-tier marker stay on the forwarding path. `UNSIGNED-PAYLOAD`
and aws-chunked streaming markers retain their existing handling.
`If-Match`/`If-None-Match` are honored: nonempty field lines are evaluated as
one comma-separated entity-tag list, with strong comparison for `If-Match` and
weak comparison for `If-None-Match`. GET, HEAD, and DELETE are served entirely
locally, so small-object reads and writes in signing tiered mode generate zero
upstream traffic. In transparent tiered mode (Tigris endpoints), `AuthzCache`
caches only per-bucket read authorization, so `PUT` and `DELETE` always forward
upstream with the client's original signature unchanged; small writes land in
the upstream tier with a metadata marker and re-tier into the local tier on
their first validated read so subsequent GET and HEAD requests are served
locally without upstream traffic.

A forwarded `DeleteObjects` request removes local metadata only when a complete,
parseable 2xx result establishes that at least one requested delete for the key
succeeded; an incomplete or unparseable result does not authorize metadata
removal.

**Large objects are the upstream tier.** The PUT passes through to upstream and
TAG stores a metadata marker locally. HEAD answers from the marker; GET
forwards for the body — the mode's only body traffic. DELETE forwards and
drops the marker.

**Cross-tier overwrites clean up the displaced version.** When a small PUT
lands in the local tier over an upstream-tier object, TAG deletes the displaced
upstream copy asynchronously (best-effort — a failure leaves an orphan for the
upstream bucket's own expiry to collect; disabled on non-Tigris endpoints, see
below). A large write over a local-tier object frees the local copy. With no
prior metadata, nothing is cached and nothing is cleaned.

**Population is by writes, plus one healing read-populate.** There is no
write-through of large bodies and no general read-populate: every unique read
costs at most one upstream GET, and never an upstream write. The one
exception is **re-tier-on-read**: a validated GET that hits an upstream-tier
marker whose size fits the local tier triggers a one-shot background move of
the body into the local tier — streamed like the engine's PUT, so a heal
costs fixed memory regardless of object size and the threshold is never
budget-capped. This heals objects mis-placed by the cold-start
window below, capping the damage at one extra upstream fetch per object
instead of one body forward per read until TTL. Each background move is bound
to the marker version that triggered it; if a later write replaces that
metadata, the stale move cannot change the newer entry. The displaced
upstream copy is left for the upstream bucket's own expiry.

## Persistence

The local tier is a cache, not durable storage. In signing tiered mode, a small
object written directly to the local tier exists only in the embedded cache on
the pod that owns its key: there is no upstream copy and no replication to
other pods. Losing that pod's volume loses every local-tier-only object it
held. Local-tier entries are also stored under `cache.ttl` (default 24h) and
read as misses once they expire, exactly like a cache eviction. Large objects
(and small objects written through transparent tiered mode) keep their body
upstream; their metadata marker — and any re-tiered local copy — is still
subject to the same single-copy, TTL-bound storage.

The caller must therefore keep the authoritative copy elsewhere and treat
every TAG miss, whether from expiry, eviction, or data loss, as "not cached".
Tiered mode trades durability for local-tier serving on small objects; it is
not a store of record.

The local tier also has a budget. While the serving node's tracked usage is at
or above `cache.populate_shed_disk_ratio` (default 1.05) of
`max_disk_usage_bytes`, a local-tier small PUT is placed upstream with a marker
instead of in the local tier, and the re-tier that would normally pull a small
upstream-tier object into the local tier on read is skipped. Conditional writes
(`If-Match`, `If-None-Match`) are exempt from that check, since their
precondition is evaluated against the local copy; a conditional write against
an upstream-tier marker still forwards upstream, as it always has. In a cluster the body may belong to another node: when only
that owning node is over budget, it refuses the body after it has been
consumed and the PUT answers `503 SlowDown` for the client to retry. With
`cache.populate_shed_reject` the serving node's own pre-check answers
`503 SlowDown` too, instead of placing the body upstream, for deployments
where an upstream-tier object is slower to serve than a miss. Sheds are
counted in `tag_cache_populate_disk_shed_total`; see
[Deploy](deploy.md#upgrading-to-v1230).

## Authentication

The transparent-proxy flow, unchanged. Tiered local reads apply to requests
whose SigV4 signature and bucket read grant TAG validated locally; a request it
cannot validate yet (unknown key, anonymous) forwards to upstream exactly as in
transparent mode, and keys are learned from those responses. Because
`AuthzCache` caches only per-bucket read authorization, transparent-mode `PUT`
and `DELETE` mutations always forward to upstream with the client's original
signature unchanged so upstream enforces per-key write/delete IAM and
conditional preconditions; small writes land in the upstream tier with a
metadata marker (so immediate reads stay consistent), and re-tier-on-read moves
those objects into the local tier on their first validated read so subsequent
`GET` and `HEAD` requests are served locally without upstream traffic. Signing
tiered mode validates mutations locally against TAG's credential store and
continues to serve small `PUT` and `DELETE` requests directly from the local
tier.

**Forwarding flavor is decided by the endpoint.** Tiering is a caching
topology, not a forwarding flavor: a tiered deployment fronting a Tigris
domain (`*.tigris.dev`, `*.storage.dev`) forwards the transparent way (client
signature preserved, `X-Tigris-Proxy-*` identity headers, keys learned from
Tigris); one fronting any other endpoint — including `localhost`, which
transparent mode allows for local testing but which earns no trust claim
about the backend behind it — forwards the signing way (TAG validates the
caller against its credential store and re-signs). The startup log states
which flavor was selected.

**Credential requirement** (Tigris-backed tiered deployments): in transparent
tiered mode, `PUT` and `DELETE` forward to upstream under the client's own
signature (local auth is always enabled for transparent forwarding), so TAG's
background operations (re-tier `GET` and multipart marker `HEAD`) need only
**read** permission on TAG's proxy key; cross-tier cleanup `DELETE` requests
are not issued for transparent-mode writes. On any non-Tigris endpoint the
cleanup is also never issued (next paragraph), so TAG's *background* operations
need only **read** on the key (the re-tier fetch is a GET) and `rejected`
cannot occur. That is not the key's overall requirement: on the signing flavor
the same credential-store key re-signs every forwarded client operation —
large-object PUTs, upstream-tier DELETEs, multipart, copies — so it must carry
whatever those operations need.

**Non-Tigris endpoints: cross-tier cleanup is disabled.** The cleanup DELETE
carries `If-Match` so a racing replacement is never deleted, and that safety
rests on the backend *enforcing* the precondition — verified on Tigris only.
A backend that accepts but ignores `If-Match` would let the delete remove a
replacement that landed after the pre-check, a durable loss no metadata repair
can undo. So on any other endpoint TAG does not issue the delete at all: the
displaced upstream copy ages out by bucket expiry (the same outcome as
read-only credentials), counted as
`tag_tiered_cleanup_total{outcome="unverified_backend"}`, and the startup log
says so. Deployments whose keys are never overwritten (content- or
version-addressed) never trigger cleanup in the first place.

## Configuration

```yaml
mode: tiered
upstream:
  endpoint: "https://t3.storage.dev"   # the cache bucket's endpoint
cache:
  size_threshold: 1073741824           # tier boundary (default 1GB)
  ttl: 24h                             # applies to both tiers' metadata
```

Startup is fatal when tiered mode is combined with:

- `cache.block_caching_enabled: true` — tiered mode is whole-object only
  (individual blocks expiring would break authoritative local misses). Block
  caching defaults to **off** in this mode.
- `cache.enabled: false` — the local metadata store is the mode.
- `cache.legacy_coordination: true` — tiered mode requires CAS-strength meta
  coordination (the cache is authoritative and the local tier holds the only
  copy, so ordering races that are transient staleness in proxy mode would be
  data loss here). CAS coordination is selected **automatically** when the
  setting is unset; every node running tiered is CAS-capable by construction,
  so the proxy modes' legacy default has no upgrade population to protect in
  this mode.
- `upstream.transparent_proxy` set to anything — superseded by `mode`.

## Not implemented (v1)

Listings, multipart transfers, copies, tagging, and ACL operations pass
through to upstream. A multipart **completion** stamps an upstream-tier
marker — the assembled object is upstream-tier by construction — so
multipart-written objects are immediately readable (HEAD from the marker,
GET forwarded); the marker's metadata comes from an upstream HEAD when the
completing request validated, and falls back to an ETag-only marker with
unknown length otherwise. Objects created upstream without a marker-stamping
operation (a server-side copy) read as misses through TAG until written
again via a plain PUT. Client `Cache-Control` revalidation directives are
not consulted — the cache is the store.

A validated GET/HEAD carrying a query parameter the local engine does not
implement (`versionId`, `partNumber`, `attributes`, presigned
`response-content-*` overrides) answers 501 NotImplemented when the object is
local-tier or uncached — the local store is authoritative there and cannot
forward without breaking that authority. The same request against an
upstream-tier object forwards normally. Sub-resource PUTs with no dedicated
route (`retention`, `legal-hold`) forward to upstream without touching the
object's local metadata.

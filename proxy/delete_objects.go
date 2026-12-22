package proxy

import (
	"bytes"
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/rs/zerolog/log"
	"github.com/tigrisdata/tag/metrics"
)

// ============================================================================
// DeleteObjects (Multi-Object Delete) Support
// ============================================================================

// bulkDeleteFenceTimeout bounds the post-success cache fence a cache-enabled
// bulk delete waits on before committing its staged upstream response, so a
// stalled cache peer delays the client's 2xx by at most this long.
const bulkDeleteFenceTimeout = 10 * time.Second

// deleteObjectsRequest represents the S3 DeleteObjects request body.
type deleteObjectsRequest struct {
	XMLName xml.Name            `xml:"Delete"`
	Objects []deleteObjectEntry `xml:"Object"`
	Quiet   bool                `xml:"Quiet"`
}

type deleteObjectEntry struct {
	Key       string `xml:"Key"`
	VersionId string `xml:"VersionId,omitempty"`
}

// deleteObjectsResult represents the S3 DeleteObjects response. Only the per-object
// <Error> entries are captured: successful deletes may be omitted (Quiet mode), but
// errors are always listed in both modes, so a key had at least one successful
// delete iff more entries were requested for it than upstream reported as errored.
type deleteObjectsResult struct {
	XMLName xml.Name `xml:"DeleteResult"`
	Errors  []struct {
		Key string `xml:"Key"`
	} `xml:"Error"`
}

// erroredDeleteKeyCounts returns the number of failed <Error> entries per key, and
// whether the response parsed. Counting by key (not by version) is deliberate: it
// is robust to VersionId representation differences between request and response
// (omitted "" vs "null" vs a concrete id), which exact-tuple matching gets wrong.
// On a parse failure proxy-mode callers keep their conservative all-key
// invalidation fallback.
func erroredDeleteKeyCounts(body []byte) (map[string]int, bool) {
	var result deleteObjectsResult
	if err := xml.Unmarshal(body, &result); err != nil {
		return nil, false
	}
	counts := make(map[string]int)
	for _, e := range result.Errors {
		counts[e.Key]++
	}
	return counts, true
}

// isS3ErrorBody reports whether an XML body's root element is <Error>, the shape S3
// uses for an operation-level failure (including 200-status CopyObject failures).
func isS3ErrorBody(body []byte) bool {
	if len(body) == 0 {
		return false
	}
	dec := xml.NewDecoder(bytes.NewReader(body))
	for {
		tok, err := dec.Token()
		if err != nil {
			return false
		}
		if se, ok := tok.(xml.StartElement); ok {
			return se.Name.Local == "Error"
		}
	}
}

// deleteObjectsResponseStager retains only response headers and status. ForwardWithCapture
// owns the response body in ResponseCapture; acknowledging but discarding its writes here
// prevents a cache-enabled bulk-delete response from reaching the client before the
// post-success invalidations complete, without retaining a second body copy.
type deleteObjectsResponseStager struct {
	header     http.Header
	statusCode int
}

func newDeleteObjectsResponseStager() *deleteObjectsResponseStager {
	return &deleteObjectsResponseStager{header: make(http.Header)}
}

func (w *deleteObjectsResponseStager) Header() http.Header {
	return w.header
}

func (w *deleteObjectsResponseStager) deferResponseByteAccounting() {}

func (w *deleteObjectsResponseStager) WriteHeader(statusCode int) {
	if w.statusCode == 0 {
		w.statusCode = statusCode
	}
}

func (w *deleteObjectsResponseStager) Write(body []byte) (int, error) {
	if w.statusCode == 0 {
		w.statusCode = http.StatusOK
	}
	return len(body), nil
}

func (w *deleteObjectsResponseStager) commit(dst http.ResponseWriter, capture *ResponseCapture) {
	headers := w.header
	statusCode := w.statusCode
	var body []byte
	if capture != nil {
		if len(headers) == 0 {
			headers = capture.Headers
		}
		if statusCode == 0 {
			statusCode = capture.StatusCode
		}
		body = capture.Body
	}

	copyHeaders(dst.Header(), headers)
	if statusCode != 0 {
		dst.WriteHeader(statusCode)
	}
	if len(body) > 0 {
		n, err := dst.Write(body)
		metrics.BytesTransferred.WithLabelValues("out").Add(float64(n))
		if err != nil {
			log.Warn().Err(err).Msg("Failed to write captured bulk-delete response body")
		}
	}
}

// HandleDeleteObjects handles POST /{bucket}?delete for bulk object deletion.
// Proxy modes invalidate requested cache keys before forwarding; tiered mode
// converges authoritative metadata only after a complete, parsed result.
func (s *Service) HandleDeleteObjects(w http.ResponseWriter, r *http.Request) error {
	start := time.Now()
	bucket, _ := ParseBucketKey(r)

	log.Debug().Str("bucket", bucket).Msg("HandleDeleteObjects")

	// Read request body to buffer it for parsing and forwarding
	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		return fmt.Errorf("failed to read request body: %w", err)
	}
	r.Body = io.NopCloser(bytes.NewReader(bodyBytes))

	// Parse the request to identify keys and capture tiered versions before forwarding.
	// Proxy modes invalidate cache entries before forwarding for consistency; tiered
	// mode keeps authoritative metadata until an upstream result authorizes convergence.
	// requestedCounts tracks how many entries each key was requested under (the same
	// key may appear multiple times with different version IDs).
	var requestedCounts map[string]int
	// Tiered: pre-forward tokens per key, so the post-success converge is
	// ordered — see convergeTieredDelete.
	type tieredPrior struct {
		version uint64
		known   bool
	}
	var tieredPriors map[string]tieredPrior
	if s.config.IsTiered() {
		tieredPriors = make(map[string]tieredPrior)
	}
	if s.cache.IsEnabled() {
		requestBody := bodyBytes
		if IsStreamingPayload(r.Header.Get("X-Amz-Content-Sha256")) {
			// Use a decoded view for key extraction, but leave the buffered wire body
			// untouched for the configured forwarder's existing auth and forwarding path.
			decodedBody, decodeErr := io.ReadAll(newAWSChunkedReader(bytes.NewReader(bodyBytes)))
			if decodeErr == nil {
				requestBody = decodedBody
			} else {
				// Do not collect keys from a partial payload when its framing is incomplete.
				requestBody = nil
			}
		}
		var deleteReq deleteObjectsRequest
		if xmlErr := xml.Unmarshal(requestBody, &deleteReq); xmlErr == nil {
			requestedCounts = make(map[string]int)
			for _, obj := range deleteReq.Objects {
				// Proxy modes only — see preForwardInvalidate; in tiered
				// mode a listed key may be a local-tier only-copy that a
				// rejected bulk delete must leave intact (the per-key
				// post-success converge below carries tiered).
				s.preForwardInvalidate(context.Background(), bucket, obj.Key)
				if tieredPriors != nil {
					if _, seen := tieredPriors[obj.Key]; !seen {
						// Claim before capturing the token, held for the whole
						// bulk delete: cancels and excludes re-tiers so a heal
						// cannot resurrect a deleted key past the ordered
						// converge (see HandleDeleteObject).
						s.claimRetierWrite(bucket, obj.Key)
						defer s.releaseRetierWrite(bucket, obj.Key)
						_, v, known := s.captureMarkerPrior(context.Background(), bucket, obj.Key)
						tieredPriors[obj.Key] = tieredPrior{version: v, known: known}
					}
				}
				requestedCounts[obj.Key]++
				log.Debug().
					Str("bucket", bucket).
					Str("key", obj.Key).
					Msg("Cache invalidated for bulk-delete object")
			}
		}
	}

	// For parsed requests with cache keys to fence, stage response headers and
	// status while ForwardWithCapture retains the body for result classification.
	// Cache-disabled, malformed, and empty requests keep the direct streaming path.
	forwardWriter := w
	var responseStager *deleteObjectsResponseStager
	if s.cache.IsEnabled() && len(requestedCounts) > 0 {
		responseStager = newDeleteObjectsResponseStager()
		forwardWriter = responseStager
	}

	// Forward request to upstream, capturing the response so we can tell which
	// per-object deletes actually succeeded — S3 returns 200 OK with per-key
	// <Error> elements for partial failures.
	capture, err := s.forwarder.ForwardWithCapture(r.Context(), forwardWriter, r)

	// Reconcile cache state after a successful upstream status. For a parsed
	// result, a key is re-invalidated when at least one requested entry was
	// deleted — more entries were requested for the key than upstream reported as
	// errored. Counting by key (not VersionId) handles representation differences
	// and Quiet mode; keys whose entries all errored keep their metadata. Proxy modes
	// retain conservative all-key invalidation for an unparseable result. Tiered mode
	// processes results only when capture is complete and parsed, so an incomplete or
	// unparseable result cannot remove authoritative metadata.
	// Routed through invalidateObject so proxy-mode fence failures are recorded.
	if err == nil && capture != nil && capture.StatusCode >= 200 && capture.StatusCode < 300 && s.cache.IsEnabled() {
		// Upstream has committed the deletes, so a client disconnect must not
		// abandon the fence (WithoutCancel); the timeout keeps a stalled cache
		// peer from holding the staged response indefinitely. On expiry the
		// remaining per-key attempts fail fast, the captured 2xx is still
		// committed below, and the stale metadata ages out via TTL.
		fenceCtx, cancelFence := context.WithTimeout(context.WithoutCancel(r.Context()), bulkDeleteFenceTimeout)
		fencedKeys, skippedKeys := 0, 0
		erroredCounts, parsed := erroredDeleteKeyCounts(capture.Body)
		// Proxy-mode caches can conservatively discard every requested key when
		// the result cannot be parsed. Tiered metadata is authoritative, so only
		// a complete, parsed result can authorize a versioned local converge.
		if tieredPriors == nil || (capture.Complete && parsed) {
			for key, reqN := range requestedCounts {
				// Parse failures reach this loop only in proxy mode, which keeps its
				// conservative all-key invalidation fallback.
				if parsed && reqN <= erroredCounts[key] {
					continue // every requested entry for this key errored — object still present
				}
				// Once the shared deadline has passed, stop starting per-key fences in
				// either mode: the tiered helper runs under its own per-key timeout, so
				// without this check a large tiered batch could hold the 2xx for N times
				// that timeout. Skipped keys age out via TTL and are counted below.
				if fenceCtx.Err() != nil {
					skippedKeys++
					continue
				}
				fencedKeys++
				if tieredPriors != nil {
					p := tieredPriors[key]
					s.convergeTieredDelete(bucket, key, p.version, p.known)
					continue
				}
				s.convergeInvalidation(fenceCtx, bucket, key)
			}
		}
		if fenceCtx.Err() != nil {
			log.Warn().
				Str("bucket", bucket).
				Int("keys", fencedKeys).
				Int("skipped_keys", skippedKeys).
				Dur("timeout", bulkDeleteFenceTimeout).
				Msg("Bulk-delete cache fence did not converge within the timeout; responding with the upstream result, stale metadata may serve until TTL")
		}
		cancelFence()
	}

	if responseStager != nil {
		responseStager.commit(w, capture)
	}

	// Record metrics
	status := "success"
	if err != nil {
		status = "error"
	}
	metrics.RecordRequest("DeleteObjects", status, metrics.SourceUpstream, time.Since(start).Seconds())

	return err
}

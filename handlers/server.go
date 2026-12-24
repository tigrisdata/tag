package handlers

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/mux"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rs/zerolog/log"
	"github.com/tigrisdata/tag/metrics"
	"github.com/tigrisdata/tag/proxy"
	"github.com/tigrisdata/tag/s3err"
)

const (
	handlerStoppingBit uint64 = 1 << 63
	handlerCountMask   uint64 = handlerStoppingBit - 1
)

// Server is the HTTP server for S3-compatible API.
type Server struct {
	service      *proxy.Service
	router       *mux.Router
	httpServer   *http.Server
	bindAddr     string
	pprofEnabled bool
	tlsCertFile  string
	tlsKeyFile   string
	// admissionSem bounds concurrently-served S3 requests. nil disables admission
	// control (unlimited).
	admissionSem chan struct{}

	handlerState    atomic.Uint64
	handlerDoneOnce sync.Once
	handlersDone    chan struct{}
	cancelRequests  context.CancelFunc
}

// NewServer creates a new HTTP server.
func NewServer(service *proxy.Service, bindIP string, port int, pprofEnabled bool, maxInflight int) *Server {
	requestCtx, cancelRequests := context.WithCancel(context.Background())
	s := &Server{
		service:        service,
		bindAddr:       fmt.Sprintf("%s:%d", bindIP, port),
		pprofEnabled:   pprofEnabled,
		handlersDone:   make(chan struct{}),
		cancelRequests: cancelRequests,
	}

	if maxInflight > 0 {
		s.admissionSem = make(chan struct{}, maxInflight)
	}

	s.router = s.setupRouter()
	// Initialize before Start can run in another goroutine so Stop always sees
	// this same server, even when shutdown wins the race to start serving.
	s.httpServer = &http.Server{
		Addr:         s.bindAddr,
		Handler:      s.foregroundHandlerMiddleware(s.router),
		ReadTimeout:  5 * time.Minute,
		WriteTimeout: 5 * time.Minute,
		IdleTimeout:  120 * time.Second,
		BaseContext: func(net.Listener) context.Context {
			return requestCtx
		},
	}
	return s
}

// SetTLS configures TLS certificate and key files.
// When both are set, the server will use HTTPS instead of HTTP.
func (s *Server) SetTLS(certFile, keyFile string) {
	s.tlsCertFile = certFile
	s.tlsKeyFile = keyFile
}

// connectionTrackingMiddleware tracks active HTTP connections.
func (s *Server) connectionTrackingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		metrics.ActiveConnections.Inc()
		defer metrics.ActiveConnections.Dec()
		next.ServeHTTP(w, r)
	})
}

// enterHandler increments before checking the stop bit to order admission against
// shutdown. A late request drops the count and is rejected before calling next.
func (s *Server) enterHandler() bool {
	state := s.handlerState.Add(1)
	if state&handlerStoppingBit != 0 {
		s.leaveHandler()
		return false
	}
	return true
}

func (s *Server) leaveHandler() {
	state := s.handlerState.Add(^uint64(0))
	if state&handlerStoppingBit != 0 && state&handlerCountMask == 0 {
		s.handlerDoneOnce.Do(func() { close(s.handlersDone) })
	}
}

func (s *Server) closeHandlerAdmission() {
	state := s.handlerState.Or(handlerStoppingBit)
	if state&handlerCountMask == 0 {
		s.handlerDoneOnce.Do(func() { close(s.handlersDone) })
	}
}

// foregroundHandlerMiddleware closes handler admission before Stop starts draining.
// The count covers the handler's full synchronous lifetime, including any final
// cache consistency work after the response has been forwarded.
func (s *Server) foregroundHandlerMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.enterHandler() {
			s.rejectShutdownRequest(w, r)
			return
		}

		defer s.leaveHandler()
		next.ServeHTTP(w, r)
	})
}

// admissionMiddleware bounds the number of concurrently-served S3 requests. When
// the limit is saturated it sheds with 503 SlowDown so that overload becomes
// backpressure instead of unbounded goroutine/OS-thread/memory growth (the
// thread-exhaustion / OOM failure mode). Operational endpoints (health, metrics,
// pprof) are exempt so probes and observability keep working under load.
func (s *Server) admissionMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.admissionSem == nil || isExemptFromAdmission(r) {
			next.ServeHTTP(w, r)
			return
		}

		select {
		case s.admissionSem <- struct{}{}:
			metrics.InflightRequests.Inc()
			defer func() {
				<-s.admissionSem
				metrics.InflightRequests.Dec()
			}()
			next.ServeHTTP(w, r)
		default:
			metrics.AdmissionShed.Inc()
			s3err.WriteError(w, r, s3err.ErrSlowDown)
		}
	})
}

// isExemptFromAdmission reports whether a request is a non-S3 operational
// endpoint that must not be subject to admission control. It is a positive
// allowlist of the operational routes (/health, /metrics, /debug/pprof/*); every
// other route — including S3 object, bucket, and service-level ListBuckets ("/")
// operations — is subject to admission.
//
// The decision is made on the matched route's *path template*, not the request
// path. Templates are fixed at registration (e.g. "/{bucket}/{object:.+}",
// "/debug/pprof/heap"), so arbitrary S3 object keys cannot forge an exempt path:
// a request to /debug/pprof/large-key matches the object route whose template is
// "/{bucket}/{object:.+}", so it is correctly subject to admission.
func isExemptFromAdmission(r *http.Request) bool {
	return isOperationalRoute(mux.CurrentRoute(r))
}

func isOperationalRoute(route *mux.Route) bool {
	if route == nil {
		return false
	}
	tmpl, err := route.GetPathTemplate()
	if err != nil {
		return false
	}
	return tmpl == "/health" || tmpl == "/metrics" || strings.HasPrefix(tmpl, "/debug/pprof/")
}

// rejectShutdownRequest keeps S3 errors in TAG's XML wire format while leaving
// operational and unmatched paths on the ordinary HTTP 503 response.
func (s *Server) rejectShutdownRequest(w http.ResponseWriter, r *http.Request) {
	if s.matchesS3Operation(r) {
		s3err.WriteError(w, r, s3err.ErrServiceUnavailable)
		return
	}
	http.Error(w, "server is shutting down", http.StatusServiceUnavailable)
}

func (s *Server) matchesS3Operation(r *http.Request) bool {
	var match mux.RouteMatch
	if s.router.Match(r, &match) {
		return match.Route != nil && !isOperationalRoute(match.Route)
	}
	if match.MatchErr != mux.ErrMethodMismatch {
		return false
	}

	// Unsupported methods still belong to an S3 route when another supported
	// method matches the same path and query.
	for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPut, http.MethodPost, http.MethodDelete} {
		candidate := r.Clone(r.Context())
		candidate.Method = method
		var candidateMatch mux.RouteMatch
		if s.router.Match(candidate, &candidateMatch) && candidateMatch.Route != nil && !isOperationalRoute(candidateMatch.Route) {
			return true
		}
	}
	return false
}

// setupRouter configures the S3-compatible routes.
func (s *Server) setupRouter() *mux.Router {
	r := mux.NewRouter()
	r.SkipClean(true) // Preserve path for S3 compatibility

	// Mux rebuilds Router.Use chains on every match. Wrap the static route
	// handlers once after registration to preserve the same middleware order.

	// Health check endpoint. HEAD too: the image HEALTHCHECK's `wget --spider` sends HEAD.
	r.HandleFunc("/health", s.handleHealth).Methods("GET", "HEAD")

	// Metrics endpoint for Prometheus
	r.Handle("/metrics", promhttp.Handler()).Methods("GET")

	// pprof endpoints for profiling (if enabled)
	if s.pprofEnabled {
		r.HandleFunc("/debug/pprof/", pprof.Index)
		r.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		r.HandleFunc("/debug/pprof/profile", pprof.Profile)
		r.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		r.HandleFunc("/debug/pprof/trace", pprof.Trace)
		r.Handle("/debug/pprof/heap", pprof.Handler("heap"))
		r.Handle("/debug/pprof/goroutine", pprof.Handler("goroutine"))
		r.Handle("/debug/pprof/allocs", pprof.Handler("allocs"))
		r.Handle("/debug/pprof/block", pprof.Handler("block"))
		r.Handle("/debug/pprof/mutex", pprof.Handler("mutex"))
		r.Handle("/debug/pprof/threadcreate", pprof.Handler("threadcreate"))
		log.Info().Msg("pprof endpoints enabled at /debug/pprof/")
	}

	// S3 API routes - path style
	// The order matters - more specific routes should come first

	// CompleteMultipartUpload - POST with uploadId but no partNumber
	// Must be registered before generic handleObjectWithQuery to cache completion responses
	r.HandleFunc("/{bucket}/{object:.+}", s.handleCompleteMultipartUpload).
		Queries("uploadId", "{uploadId}").
		Methods("POST").
		MatcherFunc(func(r *http.Request, rm *mux.RouteMatch) bool {
			// Only match if partNumber is NOT present (CompleteMultipartUpload)
			// UploadPart has both uploadId and partNumber
			return r.URL.Query().Get("partNumber") == ""
		})

	// Object operations with query parameters (UploadPart, ListParts, AbortMultipartUpload, etc.)
	r.HandleFunc("/{bucket}/{object:.+}", s.handleObjectWithQuery).
		Queries("uploadId", "{uploadId}").
		Methods("PUT", "POST", "DELETE", "GET")

	// Multipart upload initiation
	r.HandleFunc("/{bucket}/{object:.+}", s.handleInitiateMultipart).
		Queries("uploads", "").
		Methods("POST")

	// Object tagging
	r.HandleFunc("/{bucket}/{object:.+}", s.handleObjectTagging).
		Queries("tagging", "").
		Methods("GET", "PUT", "DELETE")

	// Object ACL
	r.HandleFunc("/{bucket}/{object:.+}", s.handleObjectACL).
		Queries("acl", "").
		Methods("GET", "PUT")

	// Basic object operations
	r.HandleFunc("/{bucket}/{object:.+}", s.handleObject).Methods("GET", "HEAD", "PUT", "DELETE")

	// Copy object (PUT with X-Amz-Copy-Source header)
	// Handled in handleObject based on header presence

	// Bucket operations with query parameters
	// Each route is registered for both /{bucket} and /{bucket}/ because S3 clients
	// like warp send bucket-level requests with trailing slashes. We cannot strip
	// trailing slashes via middleware because that would break SigV4 signature
	// validation (the client signs the request with the original path).
	for _, prefix := range []string{"/{bucket}", "/{bucket}/"} {
		r.HandleFunc(prefix, s.handleBucketMultipartUploads).
			Queries("uploads", "").
			Methods("GET")

		r.HandleFunc(prefix, s.handleListObjectsV2).
			Queries("list-type", "2").
			Methods("GET")

		r.HandleFunc(prefix, s.handleBucketVersioning).
			Queries("versioning", "").
			Methods("GET", "PUT")

		r.HandleFunc(prefix, s.handleBucketACL).
			Queries("acl", "").
			Methods("GET", "PUT")

		r.HandleFunc(prefix, s.handleBucketLifecycle).
			Queries("lifecycle", "").
			Methods("GET", "PUT", "DELETE")

		r.HandleFunc(prefix, s.handleBucketPolicy).
			Queries("policy", "").
			Methods("GET", "PUT", "DELETE")

		r.HandleFunc(prefix, s.handleBucketCORS).
			Queries("cors", "").
			Methods("GET", "PUT", "DELETE")

		r.HandleFunc(prefix, s.handleBucketTagging).
			Queries("tagging", "").
			Methods("GET", "PUT", "DELETE")

		r.HandleFunc(prefix, s.handleBucketLocation).
			Queries("location", "").
			Methods("GET")

		// DeleteObjects (multi-object delete)
		r.HandleFunc(prefix, s.handleDeleteObjects).
			Queries("delete", "").
			Methods("POST")

		// Basic bucket operations (ListObjects V1, CreateBucket, DeleteBucket, HeadBucket)
		r.HandleFunc(prefix, s.handleBucket).Methods("GET", "HEAD", "PUT", "DELETE")
	}

	// List buckets (service level)
	r.HandleFunc("/", s.handleListBuckets).Methods("GET")

	if err := r.Walk(func(route *mux.Route, _ *mux.Router, _ []*mux.Route) error {
		if handler := route.GetHandler(); handler != nil {
			route.Handler(s.connectionTrackingMiddleware(s.admissionMiddleware(handler)))
		}
		return nil
	}); err != nil {
		panic(err)
	}
	return r
}

// Start starts the HTTP server.
// If TLS is configured via SetTLS, the server listens with HTTPS.
func (s *Server) Start() error {
	if s.tlsCertFile != "" && s.tlsKeyFile != "" {
		log.Info().Str("addr", s.bindAddr).Msg("Starting HTTPS server (TLS enabled)")
		return s.httpServer.ListenAndServeTLS(s.tlsCertFile, s.tlsKeyFile)
	}

	log.Info().Str("addr", s.bindAddr).Msg("Starting HTTP server")
	return s.httpServer.ListenAndServe()
}

// Router returns the HTTP router for testing.
func (s *Server) Router() http.Handler {
	return s.router
}

// Stop gracefully stops the HTTP server. If ctx ends during the drain or
// handler join, it cancels active request contexts and closes connections. It
// always waits for every admitted handler to finish before returning.
func (s *Server) Stop(ctx context.Context) error {
	server := s.httpServer
	if server == nil {
		return nil
	}

	s.closeHandlerAdmission()

	log.Info().Msg("Stopping HTTP server")
	err := server.Shutdown(ctx)
	var closeErr error
	var stopDeadline func() bool
	var deadlineCloseErr <-chan error
	// joinStart is set when the drain deadline passes while handlers are still
	// running, marking the start of the unbounded handler join below.
	var joinStart time.Time
	if err != nil {
		if s.cancelRequests != nil {
			s.cancelRequests()
		}
		closeErr = server.Close()
		joinStart = s.warnHandlerJoinPastDeadline(err)
	} else {
		closeResult := make(chan error, 1)
		deadlineCloseErr = closeResult
		stopDeadline = context.AfterFunc(ctx, func() {
			if s.cancelRequests != nil {
				s.cancelRequests()
			}
			closeResultErr := server.Close()
			// Written before the send so the receive below publishes it.
			joinStart = s.warnHandlerJoinPastDeadline(ctx.Err())
			closeResult <- closeResultErr
		})
	}

	<-s.handlersDone
	if stopDeadline != nil && !stopDeadline() {
		closeErr = <-deadlineCloseErr
	}
	if !joinStart.IsZero() {
		log.Info().Dur("waited", time.Since(joinStart)).Msg("In-flight HTTP handlers finished after the drain deadline")
	}
	if s.cancelRequests != nil {
		s.cancelRequests()
	}
	if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
		err = errors.Join(err, ctxErr)
	}
	if closeErr != nil {
		err = errors.Join(err, closeErr)
	}
	return err
}

// warnHandlerJoinPastDeadline logs once when the drain context ends while
// admitted handlers are still running, since Stop then waits for them without a
// bound. It returns when the wait began, or the zero time if nothing is running.
func (s *Server) warnHandlerJoinPastDeadline(cause error) time.Time {
	select {
	case <-s.handlersDone:
		return time.Time{}
	default:
	}
	log.Warn().
		Err(cause).
		Uint64("inflight_handlers", s.handlerState.Load()&handlerCountMask).
		Msg("HTTP drain deadline passed; shutdown is waiting past the drain deadline for in-flight handlers to finish")
	return time.Now()
}

// responseTracker wraps http.ResponseWriter to track whether headers have been
// committed. This prevents handleError from writing error XML after a handler
// has already started writing a response (which would corrupt the HTTP stream
// and break keep-alive connections).
type responseTracker struct {
	http.ResponseWriter
	committed bool
}

func (rt *responseTracker) WriteHeader(code int) {
	rt.committed = true
	rt.ResponseWriter.WriteHeader(code)
}

func (rt *responseTracker) Write(b []byte) (int, error) {
	rt.committed = true // implicit 200 if WriteHeader not called
	return rt.ResponseWriter.Write(b)
}

func (rt *responseTracker) Flush() {
	if f, ok := rt.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// handleWithError calls a handler function and handles any returned error.
// If headers have already been committed (e.g., the handler started streaming
// a response before encountering an error), the response is aborted so the
// server does not complete framing for a partial body or append error XML.
func handleWithError(w http.ResponseWriter, r *http.Request, handler func(http.ResponseWriter, *http.Request) error) {
	rt := &responseTracker{ResponseWriter: w}
	err := handler(rt, r)
	if err != nil {
		if rt.committed {
			log.Warn().Err(err).Str("path", r.URL.Path).
				Msg("Error after response headers committed, aborting response")
			// Go closes the connection without completing the response framing;
			// an HTTP/1.0 client, which reads an unknown-length body to EOF, cannot
			// tell that truncation from completion, an accepted limitation since
			// no real client speaks HTTP/1.0 to TAG.
			panic(http.ErrAbortHandler)
		} else {
			handleError(rt, r, err)
		}
	}
}

// handleHealth handles health check requests.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write([]byte("OK")); err != nil {
		log.Debug().Err(err).Msg("Failed to write health response")
	}
}

// handleError handles errors from service methods, mapping auth errors to S3 error codes.
func handleError(w http.ResponseWriter, r *http.Request, err error) {
	if authErr, ok := proxy.IsAuthError(err); ok {
		WriteAuthError(w, r, int(authErr.Code), err)
		return
	}
	s3err.WriteInternalError(w, r, err)
}

// getBucketName extracts the bucket name from request path variables.
func getBucketName(r *http.Request) string {
	vars := mux.Vars(r)
	return vars["bucket"]
}

// validBucketNameRegex validates basic S3 bucket name format:
// - Must start with a lowercase letter or number
// - Can contain lowercase letters, numbers, hyphens, and dots
// - Must end with a lowercase letter or number
var validBucketNameRegex = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]*[a-z0-9]$`)

// validateBucketName checks if bucket name follows S3 naming rules.
// Returns true if valid, false if invalid (error already written to response).
// S3 bucket naming rules:
// - 3-63 characters
// - Lowercase letters, numbers, hyphens, dots only
// - Must start and end with letter or number
// - Cannot contain consecutive dots (..)
// - Cannot contain dot-dash (.-) or dash-dot (-.) patterns
// - Cannot contain underscores
func validateBucketName(w http.ResponseWriter, r *http.Request) bool {
	bucket := getBucketName(r)
	if bucket == "" {
		log.Error().Str("path", r.URL.Path).Msg("Empty bucket name")
		s3err.WriteError(w, r, s3err.ErrInvalidArgument)
		return false
	}

	// Length check: 3-63 characters
	if len(bucket) < 3 || len(bucket) > 63 {
		log.Debug().Str("bucket", bucket).Msg("Bucket name length invalid")
		s3err.WriteError(w, r, s3err.ErrInvalidBucketName)
		return false
	}

	// Must match valid pattern (start/end with letter or number)
	if !validBucketNameRegex.MatchString(bucket) {
		log.Debug().Str("bucket", bucket).Msg("Bucket name format invalid")
		s3err.WriteError(w, r, s3err.ErrInvalidBucketName)
		return false
	}

	// Cannot contain consecutive dots (..)
	if strings.Contains(bucket, "..") {
		log.Debug().Str("bucket", bucket).Msg("Bucket name contains consecutive dots")
		s3err.WriteError(w, r, s3err.ErrInvalidBucketName)
		return false
	}

	// Cannot contain dot-dash (.-) or dash-dot (-.)
	if strings.Contains(bucket, ".-") || strings.Contains(bucket, "-.") {
		log.Debug().Str("bucket", bucket).Msg("Bucket name contains invalid dot-dash pattern")
		s3err.WriteError(w, r, s3err.ErrInvalidBucketName)
		return false
	}

	// Cannot contain underscore
	if strings.Contains(bucket, "_") {
		log.Debug().Str("bucket", bucket).Msg("Bucket name contains underscore")
		s3err.WriteError(w, r, s3err.ErrInvalidBucketName)
		return false
	}

	return true
}

// validateContentLength validates the Content-Length header for PUT requests.
// Returns true if valid, false if invalid (error already written to response).
// For AWS chunked transfer encoding (streaming SigV4), the decoded content length
// is provided in X-Amz-Decoded-Content-Length instead of Content-Length.
func validateContentLength(w http.ResponseWriter, r *http.Request) bool {
	// AWS chunked encoding: Content-Length reflects wire size (with chunk framing),
	// and the actual payload size is in X-Amz-Decoded-Content-Length.
	if proxy.IsStreamingPayload(r.Header.Get("X-Amz-Content-Sha256")) {
		v := r.Header.Get("X-Amz-Decoded-Content-Length")
		if v == "" {
			s3err.WriteError(w, r, s3err.ErrMissingContentLength)
			return false
		}
		decodedLen, err := strconv.ParseInt(v, 10, 64)
		if err != nil || decodedLen < 0 {
			s3err.WriteError(w, r, s3err.ErrBadContentLength)
			return false
		}
		return true
	}

	v := r.Header.Get("Content-Length")
	if v == "" {
		s3err.WriteError(w, r, s3err.ErrMissingContentLength)
		return false
	}
	contentLength, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		s3err.WriteError(w, r, s3err.ErrBadContentLength)
		return false
	}
	if contentLength < 0 {
		s3err.WriteError(w, r, s3err.ErrBadContentLength)
		return false
	}
	return true
}

// handleObject handles basic object operations (GET, HEAD, PUT, DELETE).
func (s *Server) handleObject(w http.ResponseWriter, r *http.Request) {
	// Validate bucket name
	if !validateBucketName(w, r) {
		return
	}

	// Check for copy operation (PUT with X-Amz-Copy-Source header)
	if r.Method == http.MethodPut && r.Header.Get("X-Amz-Copy-Source") != "" {
		handleWithError(w, r, s.service.HandleCopyObject)
		return
	}

	// Validate Content-Length for PUT (non-copy)
	if r.Method == http.MethodPut {
		if !validateContentLength(w, r) {
			return
		}
	}

	var handler func(http.ResponseWriter, *http.Request) error
	switch r.Method {
	case http.MethodGet:
		handler = s.service.HandleGetObject
	case http.MethodHead:
		handler = s.service.HandleHeadObject
	case http.MethodPut:
		handler = s.service.HandlePutObject
	case http.MethodDelete:
		handler = s.service.HandleDeleteObject
	default:
		s3err.WriteError(w, r, s3err.ErrMethodNotAllowed)
		return
	}

	handleWithError(w, r, handler)
}

// isBucketAccessMutationRequest reports whether a request routed to
// handleBucket mutates bucket-level access control (PublicAccessBlock,
// OwnershipControls, or DeleteBucket).
func isBucketAccessMutationRequest(r *http.Request) bool {
	q := r.URL.Query()
	if q.Has("publicAccessBlock") || q.Has("ownershipControls") {
		return r.Method == http.MethodPut || r.Method == http.MethodDelete
	}
	if r.Method == http.MethodDelete {
		for k := range q {
			if !strings.EqualFold(k, "x-id") && !strings.HasPrefix(strings.ToLower(k), "x-amz-") {
				return false
			}
		}
		return true
	}
	return false
}

// handleBucket handles basic bucket operations.
func (s *Server) handleBucket(w http.ResponseWriter, r *http.Request) {
	if !validateBucketName(w, r) {
		return
	}

	switch r.Method {
	case http.MethodGet, http.MethodHead:
		handleWithError(w, r, s.service.HandlePassthrough)
	case http.MethodPut, http.MethodDelete:
		if isBucketAccessMutationRequest(r) {
			handleWithError(w, r, s.service.HandleBucketAccessMutation)
			return
		}
		handleWithError(w, r, s.service.HandlePassthrough)
	default:
		s3err.WriteError(w, r, s3err.ErrMethodNotAllowed)
	}
}

// handleListBuckets handles ListBuckets operation.
func (s *Server) handleListBuckets(w http.ResponseWriter, r *http.Request) {
	handleWithError(w, r, s.service.HandlePassthrough)
}

// handleListObjectsV2 handles ListObjectsV2 operation.
func (s *Server) handleListObjectsV2(w http.ResponseWriter, r *http.Request) {
	if !validateBucketName(w, r) {
		return
	}
	handleWithError(w, r, s.service.HandlePassthrough)
}

// handleCompleteMultipartUpload handles CompleteMultipartUpload with idempotency caching.
// This caches successful completion responses in ocache to support idempotent calls,
// matching tigris-os behavior where a second CompleteMultipartUpload returns success.
func (s *Server) handleCompleteMultipartUpload(w http.ResponseWriter, r *http.Request) {
	if !validateBucketName(w, r) {
		return
	}
	handleWithError(w, r, s.service.HandleCompleteMultipartUpload)
}

// handleObjectWithQuery handles object operations with query parameters (multipart).
func (s *Server) handleObjectWithQuery(w http.ResponseWriter, r *http.Request) {
	if !validateBucketName(w, r) {
		return
	}
	handleWithError(w, r, s.service.HandlePassthrough)
}

// handleInitiateMultipart handles InitiateMultipartUpload.
func (s *Server) handleInitiateMultipart(w http.ResponseWriter, r *http.Request) {
	if !validateBucketName(w, r) {
		return
	}
	handleWithError(w, r, s.service.HandlePassthrough)
}

// handleBucketMultipartUploads handles ListMultipartUploads.
func (s *Server) handleBucketMultipartUploads(w http.ResponseWriter, r *http.Request) {
	if !validateBucketName(w, r) {
		return
	}
	handleWithError(w, r, s.service.HandlePassthrough)
}

// handleObjectTagging handles object tagging operations.
func (s *Server) handleObjectTagging(w http.ResponseWriter, r *http.Request) {
	if !validateBucketName(w, r) {
		return
	}
	handleWithError(w, r, s.service.HandlePassthrough)
}

// handleObjectACL handles object ACL operations.
func (s *Server) handleObjectACL(w http.ResponseWriter, r *http.Request) {
	if !validateBucketName(w, r) {
		return
	}
	handleWithError(w, r, s.service.HandlePassthrough)
}

// handleBucketVersioning handles bucket versioning operations.
func (s *Server) handleBucketVersioning(w http.ResponseWriter, r *http.Request) {
	if !validateBucketName(w, r) {
		return
	}
	handleWithError(w, r, s.service.HandlePassthrough)
}

// handleBucketACL handles bucket ACL operations.
func (s *Server) handleBucketACL(w http.ResponseWriter, r *http.Request) {
	if !validateBucketName(w, r) {
		return
	}
	if r.Method == http.MethodPut {
		handleWithError(w, r, s.service.HandleBucketAccessMutation)
		return
	}
	handleWithError(w, r, s.service.HandlePassthrough)
}

// handleBucketLifecycle handles bucket lifecycle operations.
func (s *Server) handleBucketLifecycle(w http.ResponseWriter, r *http.Request) {
	if !validateBucketName(w, r) {
		return
	}
	handleWithError(w, r, s.service.HandlePassthrough)
}

// handleBucketPolicy handles bucket policy operations.
func (s *Server) handleBucketPolicy(w http.ResponseWriter, r *http.Request) {
	if !validateBucketName(w, r) {
		return
	}
	if r.Method == http.MethodPut || r.Method == http.MethodDelete {
		handleWithError(w, r, s.service.HandleBucketAccessMutation)
		return
	}
	handleWithError(w, r, s.service.HandlePassthrough)
}

// handleBucketCORS handles bucket CORS operations.
func (s *Server) handleBucketCORS(w http.ResponseWriter, r *http.Request) {
	if !validateBucketName(w, r) {
		return
	}
	handleWithError(w, r, s.service.HandlePassthrough)
}

// handleBucketTagging handles bucket tagging operations.
func (s *Server) handleBucketTagging(w http.ResponseWriter, r *http.Request) {
	if !validateBucketName(w, r) {
		return
	}
	handleWithError(w, r, s.service.HandlePassthrough)
}

// handleBucketLocation handles GetBucketLocation operation.
// Returns the configured region directly instead of proxying to upstream.
func (s *Server) handleBucketLocation(w http.ResponseWriter, r *http.Request) {
	if !validateBucketName(w, r) {
		return
	}

	region := s.service.GetRegion()

	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">%s</LocationConstraint>`, region)
}

// handleDeleteObjects handles DeleteObjects (multi-object delete) operation.
func (s *Server) handleDeleteObjects(w http.ResponseWriter, r *http.Request) {
	if !validateBucketName(w, r) {
		return
	}
	handleWithError(w, r, s.service.HandleDeleteObjects)
}

package proxy

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/tigrisdata/tag/metrics"
)

type forwarderTestTransport func(*http.Request) (*http.Response, error)

func (f forwarderTestTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

type failedResponseBody struct {
	reader *strings.Reader
	err    error
	closed bool
}

func (b *failedResponseBody) Read(p []byte) (int, error) {
	if b.reader.Len() > 0 {
		return b.reader.Read(p)
	}
	return 0, b.err
}

func (b *failedResponseBody) Close() error {
	b.closed = true
	return nil
}

func TestExecuteAndStreamReturningMetaReturnsBodyReadError(t *testing.T) {
	readErr := errors.New("upstream response body failed")
	body := &failedResponseBody{reader: strings.NewReader("prefix"), err: readErr}
	headers := make(http.Header)
	headers.Set("ETag", `"upstream-etag"`)
	forwarder := newBaseForwarder("https://upstream.example.com", "us-east-1", 1)
	forwarder.httpClient = &http.Client{Transport: forwarderTestTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Header: headers, Body: body}, nil
	})}
	request, err := http.NewRequest(http.MethodGet, "https://upstream.example.com/bucket", nil)
	if err != nil {
		t.Fatal(err)
	}
	writer := httptest.NewRecorder()

	status, gotHeaders, err := forwarder.executeAndStreamReturningMeta(writer, request, 0, nil)
	if !errors.Is(err, readErr) {
		t.Fatalf("executeAndStreamReturningMeta error = %v, want %v", err, readErr)
	}
	if status != http.StatusOK {
		t.Errorf("status = %d, want %d", status, http.StatusOK)
	}
	if gotHeaders.Get("ETag") != `"upstream-etag"` {
		t.Errorf("captured ETag = %q, want upstream ETag", gotHeaders.Get("ETag"))
	}
	if writer.Body.String() != "prefix" {
		t.Errorf("client body = %q, want received prefix", writer.Body.String())
	}
	if !body.closed {
		t.Error("upstream response body was not closed")
	}
}

func TestExecuteAndStreamReturningMetaOwnsHeaders(t *testing.T) {
	upstreamHeaders := make(http.Header)
	upstreamHeaders.Set("ETag", `"upstream-etag"`)
	upstreamHeaders["X-Upstream-Metadata"] = []string{"first", "second"}

	forwarder := newBaseForwarder("https://upstream.example.com", "us-east-1", 1)
	forwarder.httpClient = &http.Client{Transport: forwarderTestTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     upstreamHeaders,
			Body:       io.NopCloser(strings.NewReader("response body")),
		}, nil
	})}

	writer := httptest.NewRecorder()
	request, err := http.NewRequest(http.MethodPut, "https://upstream.example.com/bucket/object", nil)
	if err != nil {
		t.Fatal(err)
	}
	status, headers, err := forwarder.executeAndStreamReturningMeta(writer, request, 0, nil)
	if err != nil {
		t.Fatalf("executeAndStreamReturningMeta: %v", err)
	}
	if status != http.StatusOK {
		t.Fatalf("status = %d, want %d", status, http.StatusOK)
	}
	if writer.Body.String() != "response body" {
		t.Errorf("client body = %q, want response body", writer.Body.String())
	}
	if writer.Header().Get("ETag") != `"upstream-etag"` {
		t.Errorf("client ETag = %q, want upstream ETag", writer.Header().Get("ETag"))
	}
	if headers.Get("ETag") != `"upstream-etag"` {
		t.Fatalf("captured ETag = %q, want upstream ETag", headers.Get("ETag"))
	}
	if got := headers.Values("X-Upstream-Metadata"); len(got) != 2 || got[0] != "first" || got[1] != "second" {
		t.Fatalf("captured metadata = %q, want [first second]", got)
	}

	upstreamHeaders.Set("ETag", `"changed-upstream-etag"`)
	upstreamHeaders["X-Upstream-Metadata"][0] = "changed"
	if headers.Get("ETag") != `"upstream-etag"` {
		t.Errorf("captured ETag changed with upstream map: %q", headers.Get("ETag"))
	}
	if got := headers.Values("X-Upstream-Metadata"); len(got) != 2 || got[0] != "first" || got[1] != "second" {
		t.Errorf("captured metadata changed with upstream slice: %q", got)
	}

	headers.Set("ETag", `"changed-captured-etag"`)
	if upstreamHeaders.Get("ETag") != `"changed-upstream-etag"` {
		t.Errorf("upstream ETag changed with captured map: %q", upstreamHeaders.Get("ETag"))
	}
}

type partialResponseWriter struct {
	header        http.Header
	statusCode    int
	bytesAccepted int
}

func (w *partialResponseWriter) Header() http.Header { return w.header }

func (w *partialResponseWriter) WriteHeader(statusCode int) {
	if w.statusCode == 0 {
		w.statusCode = statusCode
	}
}

func (w *partialResponseWriter) Write(body []byte) (int, error) {
	accepted := 3
	if accepted > len(body) {
		accepted = len(body)
	}
	w.bytesAccepted += accepted
	return accepted, io.ErrClosedPipe
}

func TestDeleteObjectsResponseStagerCountsClientAcceptedBytes(t *testing.T) {
	body := bytes.Repeat([]byte("x"), 10*1024)
	headers := make(http.Header)
	headers.Set("Content-Type", "application/xml")
	forwarder := newBaseForwarder("https://upstream.example.com", "us-east-1", 1)
	forwarder.httpClient = &http.Client{Transport: forwarderTestTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode:    http.StatusOK,
			Header:        headers.Clone(),
			Body:          io.NopCloser(bytes.NewReader(body)),
			ContentLength: int64(len(body)),
		}, nil
	})}

	outBytes := metrics.BytesTransferred.WithLabelValues("out")
	before := testutil.ToFloat64(outBytes)
	stager := newDeleteObjectsResponseStager()
	request, err := http.NewRequest(http.MethodPost, "https://upstream.example.com/bucket?delete", nil)
	if err != nil {
		t.Fatalf("create upstream request: %v", err)
	}
	capture, err := forwarder.executeAndCapture(stager, request, 0, nil)
	if err != nil {
		t.Fatalf("executeAndCapture: %v", err)
	}
	if len(capture.Body) != len(body) {
		t.Fatalf("captured bytes = %d, want %d", len(capture.Body), len(body))
	}
	if got := testutil.ToFloat64(outBytes) - before; got != 0 {
		t.Fatalf("outbound bytes counted before client commit = %v, want 0", got)
	}

	w := &partialResponseWriter{header: make(http.Header)}
	stager.commit(w, capture)
	if w.statusCode != http.StatusOK || w.bytesAccepted != 3 {
		t.Fatalf("client write status/bytes = %d/%d, want 200/3", w.statusCode, w.bytesAccepted)
	}
	if got := testutil.ToFloat64(outBytes) - before; got != 3 {
		t.Fatalf("outbound bytes = %v, want the 3 bytes accepted by the client writer", got)
	}

	fullBefore := testutil.ToFloat64(outBytes)
	fullStager := newDeleteObjectsResponseStager()
	fullRequest, err := http.NewRequest(http.MethodPost, "https://upstream.example.com/bucket?delete", nil)
	if err != nil {
		t.Fatalf("create full-write upstream request: %v", err)
	}
	fullCapture, err := forwarder.executeAndCapture(fullStager, fullRequest, 0, nil)
	if err != nil {
		t.Fatalf("executeAndCapture for full write: %v", err)
	}
	if got := testutil.ToFloat64(outBytes) - fullBefore; got != 0 {
		t.Fatalf("outbound bytes counted before full client commit = %v, want 0", got)
	}
	fullWriter := httptest.NewRecorder()
	fullStager.commit(fullWriter, fullCapture)
	if fullWriter.Code != http.StatusOK || !bytes.Equal(fullWriter.Body.Bytes(), body) {
		t.Fatalf("full client response = status %d and %d bytes", fullWriter.Code, fullWriter.Body.Len())
	}
	if got := testutil.ToFloat64(outBytes) - fullBefore; got != float64(len(body)) {
		t.Fatalf("outbound bytes after full client write = %v, want %d", got, len(body))
	}

	regularBefore := testutil.ToFloat64(outBytes)
	regularRequest, err := http.NewRequest(http.MethodPost, "https://upstream.example.com/bucket?delete", nil)
	if err != nil {
		t.Fatalf("create regular-write request: %v", err)
	}
	regularWriter := httptest.NewRecorder()
	regularCapture, err := forwarder.executeAndCapture(regularWriter, regularRequest, 0, nil)
	if err != nil {
		t.Fatalf("executeAndCapture for regular writer: %v", err)
	}
	if regularWriter.Code != http.StatusOK || !bytes.Equal(regularWriter.Body.Bytes(), body) || !bytes.Equal(regularCapture.Body, body) {
		t.Fatalf("regular client response = status %d, %d body bytes, %d captured bytes", regularWriter.Code, regularWriter.Body.Len(), len(regularCapture.Body))
	}
	if got := testutil.ToFloat64(outBytes) - regularBefore; got != float64(len(body)) {
		t.Fatalf("outbound bytes for regular writer = %v, want %d", got, len(body))
	}
}

func TestDoConditionalRequest_AnonymousUnsigned(t *testing.T) {
	lastMod := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC).Unix()

	for _, method := range []string{http.MethodGet, http.MethodHead} {
		t.Run(method, func(t *testing.T) {
			var gotReq *http.Request
			forwarder := newBaseForwarder("https://t3.storage.dev", "auto", 1)
			forwarder.httpClient = &http.Client{Transport: forwarderTestTransport(func(r *http.Request) (*http.Response, error) {
				gotReq = r
				h := http.Header{}
				h.Set(signingKeysHeader, "secret-keys-must-be-stripped")
				return &http.Response{
					StatusCode: http.StatusNotModified,
					Header:     h,
					Body:       io.NopCloser(strings.NewReader("")),
				}, nil
			})}

			var (
				resp *http.Response
				err  error
			)
			if method == http.MethodGet {
				resp, err = forwarder.DoConditionalGetRequest(context.Background(), "pub-bucket", "dir/a?b=1#c", "", "", `"v1"`, lastMod, "bytes=0-9")
			} else {
				resp, err = forwarder.DoConditionalHeadRequest(context.Background(), "pub-bucket", "dir/a?b=1#c", "", "", `"v1"`, lastMod)
			}
			if err != nil {
				t.Fatalf("conditional %s error: %v", method, err)
			}
			defer resp.Body.Close()

			if gotReq == nil {
				t.Fatal("expected upstream request")
			}
			if gotReq.Method != method {
				t.Errorf("method = %q, want %q", gotReq.Method, method)
			}
			if gotReq.URL.Host != "pub-bucket.t3.storage.dev" || gotReq.Host != "pub-bucket.t3.storage.dev" {
				t.Errorf("vhost = URL.Host=%q Host=%q, want pub-bucket.t3.storage.dev", gotReq.URL.Host, gotReq.Host)
			}
			if gotReq.URL.Path != "/dir/a?b=1#c" || gotReq.URL.RawQuery != "" {
				t.Errorf("path/query = %q / %q, want literal key /dir/a?b=1#c with empty query", gotReq.URL.Path, gotReq.URL.RawQuery)
			}
			if got := gotReq.Header.Get("Authorization"); got != "" {
				t.Errorf("anonymous conditional %s sent Authorization=%q", method, got)
			}
			if got := gotReq.Header.Get("X-Tigris-Proxy-Access-Key"); got != "" {
				t.Errorf("anonymous conditional %s sent X-Tigris-Proxy-Access-Key=%q", method, got)
			}
			if got := gotReq.Header.Get("If-None-Match"); got != `"v1"` {
				t.Errorf("If-None-Match = %q, want %q", got, `"v1"`)
			}
			if got := gotReq.Header.Get("If-Modified-Since"); got != time.Unix(lastMod, 0).UTC().Format(http.TimeFormat) {
				t.Errorf("If-Modified-Since = %q, want %q", got, time.Unix(lastMod, 0).UTC().Format(http.TimeFormat))
			}
			wantRange := ""
			if method == http.MethodGet {
				wantRange = "bytes=0-9"
			}
			if got := gotReq.Header.Get("Range"); got != wantRange {
				t.Errorf("Range = %q, want %q", got, wantRange)
			}
			if got := resp.Header.Get(signingKeysHeader); got != "" {
				t.Errorf("response leaked %s=%q", signingKeysHeader, got)
			}
		})
	}
}

func TestDoConditionalRequest_PartialCredentialsRejected(t *testing.T) {
	calls := 0
	forwarder := newBaseForwarder("https://upstream.example.com", "us-east-1", 1)
	forwarder.httpClient = &http.Client{Transport: forwarderTestTransport(func(*http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(""))}, nil
	})}

	if resp, err := forwarder.DoConditionalGetRequest(context.Background(), "b", "k", "only-ak", "", `"v1"`, 0, ""); err == nil {
		resp.Body.Close()
		t.Fatal("expected error for accessKey without secretKey")
	}
	if resp, err := forwarder.DoConditionalHeadRequest(context.Background(), "b", "k", "", "only-sk", `"v1"`, 0); err == nil {
		resp.Body.Close()
		t.Fatal("expected error for secretKey without accessKey")
	}
	if calls != 0 {
		t.Errorf("partial credentials triggered %d upstream request(s), want 0", calls)
	}
}

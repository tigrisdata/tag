package proxy

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/tigrisdata/tag/auth"
)

func TestBuildTransparentRequest_StreamingPayload(t *testing.T) {
	ps := auth.NewProxySigner("test-access-key", "test-secret-key")
	fwd := &transparentForwarder{
		baseForwarder:    newBaseForwarder("https://upstream.example.com", "us-east-1", 10),
		proxySigner:      ps,
		upstreamEndpoint: "https://upstream.example.com",
	}

	t.Run("adds Content-Encoding aws-chunked when missing", func(t *testing.T) {
		// minio-go sends STREAMING-AWS4-HMAC-SHA256-PAYLOAD but omits Content-Encoding
		chunkedBody := "4;chunk-signature=abc123\r\ntest\r\n0;chunk-signature=def456\r\n\r\n"

		req, _ := http.NewRequest(http.MethodPut, "http://localhost:8080/bucket/key", strings.NewReader(chunkedBody))
		req.ContentLength = int64(len(chunkedBody))
		req.Header.Set("X-Amz-Content-Sha256", StreamingPayloadHash)
		req.Header.Set("X-Amz-Decoded-Content-Length", "4")

		fwdReq, err := fwd.buildTransparentRequest(t.Context(), req)
		if err != nil {
			t.Fatalf("buildTransparentRequest() error = %v", err)
		}

		if ce := fwdReq.Header.Get("Content-Encoding"); ce != "aws-chunked" {
			t.Errorf("Content-Encoding = %q, want %q", ce, "aws-chunked")
		}

		// Body and ContentLength should be preserved (wire size, not decoded)
		if fwdReq.ContentLength != int64(len(chunkedBody)) {
			t.Errorf("ContentLength = %d, want %d", fwdReq.ContentLength, len(chunkedBody))
		}
	})

	t.Run("adds Content-Encoding for unsigned streaming payload", func(t *testing.T) {
		chunkedBody := "5\r\nhello\r\n0\r\n\r\n"

		req, _ := http.NewRequest(http.MethodPut, "http://localhost:8080/bucket/key", strings.NewReader(chunkedBody))
		req.ContentLength = int64(len(chunkedBody))
		req.Header.Set("X-Amz-Content-Sha256", StreamingUnsignedTrailerHash)
		req.Header.Set("X-Amz-Decoded-Content-Length", "5")

		fwdReq, err := fwd.buildTransparentRequest(t.Context(), req)
		if err != nil {
			t.Fatalf("buildTransparentRequest() error = %v", err)
		}

		if ce := fwdReq.Header.Get("Content-Encoding"); ce != "aws-chunked" {
			t.Errorf("Content-Encoding = %q, want %q", ce, "aws-chunked")
		}
	})

	t.Run("preserves existing Content-Encoding aws-chunked", func(t *testing.T) {
		chunkedBody := "4;chunk-signature=sig\r\ntest\r\n0;chunk-signature=sig\r\n\r\n"

		req, _ := http.NewRequest(http.MethodPut, "http://localhost:8080/bucket/key", strings.NewReader(chunkedBody))
		req.ContentLength = int64(len(chunkedBody))
		req.Header.Set("X-Amz-Content-Sha256", StreamingPayloadHash)
		req.Header.Set("X-Amz-Decoded-Content-Length", "4")
		req.Header.Set("Content-Encoding", "aws-chunked")

		fwdReq, err := fwd.buildTransparentRequest(t.Context(), req)
		if err != nil {
			t.Fatalf("buildTransparentRequest() error = %v", err)
		}

		// Should not duplicate aws-chunked
		if ce := fwdReq.Header.Get("Content-Encoding"); ce != "aws-chunked" {
			t.Errorf("Content-Encoding = %q, want %q", ce, "aws-chunked")
		}
	})

	t.Run("preserves combined Content-Encoding with aws-chunked", func(t *testing.T) {
		chunkedBody := "4;chunk-signature=sig\r\ntest\r\n0;chunk-signature=sig\r\n\r\n"

		req, _ := http.NewRequest(http.MethodPut, "http://localhost:8080/bucket/key", strings.NewReader(chunkedBody))
		req.ContentLength = int64(len(chunkedBody))
		req.Header.Set("X-Amz-Content-Sha256", StreamingPayloadHash)
		req.Header.Set("X-Amz-Decoded-Content-Length", "4")
		req.Header.Set("Content-Encoding", "aws-chunked,gzip")

		fwdReq, err := fwd.buildTransparentRequest(t.Context(), req)
		if err != nil {
			t.Fatalf("buildTransparentRequest() error = %v", err)
		}

		// Should not modify when aws-chunked already present
		if ce := fwdReq.Header.Get("Content-Encoding"); ce != "aws-chunked,gzip" {
			t.Errorf("Content-Encoding = %q, want %q", ce, "aws-chunked,gzip")
		}
	})

	t.Run("prepends aws-chunked to existing Content-Encoding", func(t *testing.T) {
		chunkedBody := "4;chunk-signature=sig\r\ntest\r\n0;chunk-signature=sig\r\n\r\n"

		req, _ := http.NewRequest(http.MethodPut, "http://localhost:8080/bucket/key", strings.NewReader(chunkedBody))
		req.ContentLength = int64(len(chunkedBody))
		req.Header.Set("X-Amz-Content-Sha256", StreamingPayloadHash)
		req.Header.Set("X-Amz-Decoded-Content-Length", "4")
		req.Header.Set("Content-Encoding", "gzip")

		fwdReq, err := fwd.buildTransparentRequest(t.Context(), req)
		if err != nil {
			t.Fatalf("buildTransparentRequest() error = %v", err)
		}

		if ce := fwdReq.Header.Get("Content-Encoding"); ce != "aws-chunked,gzip" {
			t.Errorf("Content-Encoding = %q, want %q", ce, "aws-chunked,gzip")
		}
	})

	t.Run("signed headers preserved", func(t *testing.T) {
		chunkedBody := "4;chunk-signature=abc\r\ntest\r\n0;chunk-signature=def\r\n\r\n"

		req, _ := http.NewRequest(http.MethodPut, "http://localhost:8080/bucket/key", strings.NewReader(chunkedBody))
		req.ContentLength = int64(len(chunkedBody))
		req.Header.Set("X-Amz-Content-Sha256", StreamingPayloadHash)
		req.Header.Set("X-Amz-Decoded-Content-Length", "4")
		req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=key/date/region/s3/aws4_request,SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length,Signature=sig")

		fwdReq, err := fwd.buildTransparentRequest(t.Context(), req)
		if err != nil {
			t.Fatalf("buildTransparentRequest() error = %v", err)
		}

		if got := fwdReq.Header.Get("X-Amz-Content-Sha256"); got != StreamingPayloadHash {
			t.Errorf("X-Amz-Content-Sha256 = %q, want %q", got, StreamingPayloadHash)
		}
		if got := fwdReq.Header.Get("X-Amz-Decoded-Content-Length"); got != "4" {
			t.Errorf("X-Amz-Decoded-Content-Length = %q, want %q", got, "4")
		}
		if got := fwdReq.Header.Get("Authorization"); got == "" {
			t.Error("Authorization header missing")
		}
	})

	t.Run("non-streaming payload no Content-Encoding added", func(t *testing.T) {
		req, _ := http.NewRequest(http.MethodPut, "http://localhost:8080/bucket/key", strings.NewReader("data"))
		req.ContentLength = 4
		req.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")

		fwdReq, err := fwd.buildTransparentRequest(t.Context(), req)
		if err != nil {
			t.Fatalf("buildTransparentRequest() error = %v", err)
		}

		if ce := fwdReq.Header.Get("Content-Encoding"); ce != "" {
			t.Errorf("Content-Encoding = %q, want empty for non-streaming", ce)
		}
	})

	t.Run("skips mutation when content-encoding is in SignedHeaders", func(t *testing.T) {
		chunkedBody := "4;chunk-signature=sig\r\ntest\r\n0;chunk-signature=sig\r\n\r\n"

		req, _ := http.NewRequest(http.MethodPut, "http://localhost:8080/bucket/key", strings.NewReader(chunkedBody))
		req.ContentLength = int64(len(chunkedBody))
		req.Header.Set("X-Amz-Content-Sha256", StreamingPayloadHash)
		req.Header.Set("X-Amz-Decoded-Content-Length", "4")
		req.Header.Set("Content-Encoding", "gzip")
		// content-encoding IS in SignedHeaders — must not be mutated
		req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=key/20260214/us-east-1/s3/aws4_request,SignedHeaders=content-encoding;host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length,Signature=sig")

		fwdReq, err := fwd.buildTransparentRequest(t.Context(), req)
		if err != nil {
			t.Fatalf("buildTransparentRequest() error = %v", err)
		}

		// Content-Encoding should be preserved as-is (no aws-chunked prepended)
		if ce := fwdReq.Header.Get("Content-Encoding"); ce != "gzip" {
			t.Errorf("Content-Encoding = %q, want %q (should not be mutated when signed)", ce, "gzip")
		}
	})

	t.Run("case-insensitive aws-chunked detection", func(t *testing.T) {
		chunkedBody := "4;chunk-signature=sig\r\ntest\r\n0;chunk-signature=sig\r\n\r\n"

		req, _ := http.NewRequest(http.MethodPut, "http://localhost:8080/bucket/key", strings.NewReader(chunkedBody))
		req.ContentLength = int64(len(chunkedBody))
		req.Header.Set("X-Amz-Content-Sha256", StreamingPayloadHash)
		req.Header.Set("X-Amz-Decoded-Content-Length", "4")
		req.Header.Set("Content-Encoding", "AWS-CHUNKED")

		fwdReq, err := fwd.buildTransparentRequest(t.Context(), req)
		if err != nil {
			t.Fatalf("buildTransparentRequest() error = %v", err)
		}

		// Should not duplicate — case-insensitive match should detect AWS-CHUNKED
		if ce := fwdReq.Header.Get("Content-Encoding"); ce != "AWS-CHUNKED" {
			t.Errorf("Content-Encoding = %q, want %q (should not duplicate)", ce, "AWS-CHUNKED")
		}
	})
}

func TestBuildTransparentRequest_DateHandling(t *testing.T) {
	ps := auth.NewProxySigner("test-access-key", "test-secret-key")
	fwd := &transparentForwarder{
		baseForwarder:    newBaseForwarder("https://upstream.example.com", "us-east-1", 10),
		proxySigner:      ps,
		upstreamEndpoint: "https://upstream.example.com",
	}

	tests := []struct {
		name          string
		dateHeader    string
		amzDateHeader string
		wantDate      string // expected Date header ("" means absent)
		wantAmzDate   bool   // whether X-Amz-Date should be present
	}{
		{
			name:          "both Date and X-Amz-Date present",
			dateHeader:    "Wed, 11 Feb 2026 05:55:14 GMT",
			amzDateHeader: "20260211T055514Z",
			wantDate:      "Wed, 11 Feb 2026 05:55:14 GMT",
			wantAmzDate:   true,
		},
		{
			name:          "only Date present - synthesize X-Amz-Date",
			dateHeader:    "Wed, 11 Feb 2026 05:55:14 -0000",
			amzDateHeader: "",
			wantDate:      "Wed, 11 Feb 2026 05:55:14 -0000",
			wantAmzDate:   true,
		},
		{
			name:          "only X-Amz-Date present",
			dateHeader:    "",
			amzDateHeader: "20260211T055514Z",
			wantDate:      "",
			wantAmzDate:   true,
		},
		{
			name:          "neither present",
			dateHeader:    "",
			amzDateHeader: "",
			wantDate:      "",
			wantAmzDate:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req, _ := http.NewRequest(http.MethodPut, "http://localhost:8080/bucket/key", nil)
			if tt.dateHeader != "" {
				req.Header.Set("Date", tt.dateHeader)
			}
			if tt.amzDateHeader != "" {
				req.Header.Set("X-Amz-Date", tt.amzDateHeader)
			}

			fwdReq, err := fwd.buildTransparentRequest(t.Context(), req)
			if err != nil {
				t.Fatalf("buildTransparentRequest() error = %v", err)
			}

			// Check Date header preserved
			gotDate := fwdReq.Header.Get("Date")
			if gotDate != tt.wantDate {
				t.Errorf("Date header = %q, want %q", gotDate, tt.wantDate)
			}

			// Check X-Amz-Date header
			gotAmzDate := fwdReq.Header.Get("X-Amz-Date")
			if tt.wantAmzDate && gotAmzDate == "" {
				t.Error("X-Amz-Date header is missing, want present")
			}
			if !tt.wantAmzDate && gotAmzDate != "" {
				t.Errorf("X-Amz-Date header = %q, want absent", gotAmzDate)
			}

			// When X-Amz-Date was explicitly set, it should be preserved as-is
			if tt.amzDateHeader != "" && gotAmzDate != tt.amzDateHeader {
				t.Errorf("X-Amz-Date header = %q, want %q (should be preserved)", gotAmzDate, tt.amzDateHeader)
			}

			// When synthesized from Date, verify ISO 8601 format
			if tt.amzDateHeader == "" && tt.dateHeader != "" && gotAmzDate != "" {
				if len(gotAmzDate) != 16 || gotAmzDate[8] != 'T' || gotAmzDate[15] != 'Z' {
					t.Errorf("Synthesized X-Amz-Date = %q, want ISO 8601 format (20060102T150405Z)", gotAmzDate)
				}
			}
		})
	}
}

func TestBuildTransparentRequest_BorrowsHeaderValues(t *testing.T) {
	fwd := &transparentForwarder{
		baseForwarder:    newBaseForwarder("https://upstream.example.com", "us-east-1", 10),
		proxySigner:      auth.NewProxySigner("test-access-key", "test-secret-key"),
		upstreamEndpoint: "https://upstream.example.com",
	}
	req, err := http.NewRequest(http.MethodPut, "http://localhost:8080/bucket/key", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = "client.example.com"
	unrelatedHeader := make([]string, 2, 4)
	unrelatedHeader[0] = "one"
	unrelatedHeader[1] = "two"
	req.Header = http.Header{
		"Authorization":             {"client-auth"},
		"Date":                      {"Wed, 11 Feb 2026 05:55:14 GMT"},
		"X-Amz-Content-Sha256":      {StreamingPayloadHash},
		"Content-Encoding":          {"gzip"},
		"X-Tigris-Forwarded-Host":   {"client-forwarded-host"},
		"X-Tigris-Proxy-Access-Key": {"client-access-key"},
		"X-Tigris-Proxy-Timestamp":  {"client-timestamp"},
		"X-Tigris-Proxy-Signature":  {"client-signature"},
		"X-Unrelated":               unrelatedHeader,
	}
	original := req.Header.Clone()
	unrelatedValues := req.Header["X-Unrelated"]
	authorizationValues := req.Header["Authorization"]

	fwdReq, err := fwd.buildTransparentRequest(t.Context(), req)
	if err != nil {
		t.Fatalf("buildTransparentRequest() error = %v", err)
	}

	if got := fwdReq.Header.Get("Authorization"); got != "client-auth" {
		t.Errorf("Authorization = %q, want client-auth", got)
	}
	if &fwdReq.Header["Authorization"][0] != &authorizationValues[0] {
		t.Error("Authorization value slice was copied")
	}
	if &fwdReq.Header["X-Unrelated"][0] != &unrelatedValues[0] {
		t.Error("unrelated header value slice was copied")
	}
	fwdReq.Header.Add("X-Unrelated", "three")
	if got := req.Header.Values("X-Unrelated"); !reflect.DeepEqual(got, []string{"one", "two"}) {
		t.Errorf("inbound multi-value header changed after outbound append = %v", got)
	}
	if got := fwdReq.Header.Values("X-Unrelated"); !reflect.DeepEqual(got, []string{"one", "two", "three"}) {
		t.Errorf("outbound multi-value header = %v, want appended value", got)
	}
	fwdReq.Header.Set("X-Borrowed-Map", "visible-only-on-forwarded-request")
	if got := req.Header.Get("X-Borrowed-Map"); got != "" {
		t.Errorf("inbound header map changed, got %q", got)
	}

	if got := fwdReq.Header.Get("X-Amz-Date"); got != "20260211T055514Z" {
		t.Errorf("X-Amz-Date = %q, want synthesized date", got)
	}
	if got := fwdReq.Header.Get("Content-Encoding"); got != "aws-chunked,gzip" {
		t.Errorf("Content-Encoding = %q, want aws-chunked,gzip", got)
	}
	for _, header := range []string{
		"X-Tigris-Forwarded-Host",
		"X-Tigris-Proxy-Access-Key",
		"X-Tigris-Proxy-Timestamp",
		"X-Tigris-Proxy-Signature",
	} {
		if got := fwdReq.Header.Get(header); got == original.Get(header) {
			t.Errorf("%s was not overwritten for upstream request", header)
		}
	}
	if !reflect.DeepEqual(req.Header, original) {
		t.Errorf("inbound headers changed during build = %#v, want %#v", req.Header, original)
	}
}

type transparentForwarderTestBody struct {
	request        *http.Request
	closeErr       error
	closeCalls     int
	headersAtClose http.Header
}

func (b *transparentForwarderTestBody) Read([]byte) (int, error) {
	return 0, io.EOF
}

func (b *transparentForwarderTestBody) Close() error {
	b.closeCalls++
	b.headersAtClose = b.request.Header.Clone()
	return b.closeErr
}

type transparentForwarderTestTransport struct {
	body *transparentForwarderTestBody
	err  error
}

func (t *transparentForwarderTestTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if t.err != nil {
		return nil, t.err
	}
	t.body.request = r
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       t.body,
	}, nil
}

func newTransparentForwarderForTest(transport http.RoundTripper) *transparentForwarder {
	base := newBaseForwarder("https://upstream.example.com", "us-east-1", 10)
	base.httpClient = &http.Client{Transport: transport}
	fwd := &transparentForwarder{
		baseForwarder:    base,
		proxySigner:      auth.NewProxySigner("test-access-key", "test-secret-key"),
		upstreamEndpoint: "https://upstream.example.com",
	}
	fwd.initInterceptor()
	return fwd
}

func newTransparentRequestForTest(t *testing.T) *http.Request {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, "http://localhost:8080/bucket/key", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = "client.example.com"
	req.Header.Set("Authorization", "client-auth")
	req.Header.Set("X-Tigris-Forwarded-Host", "client-forwarded-host")
	req.Header.Set("X-Tigris-Proxy-Access-Key", "client-access-key")
	req.Header.Set("X-Tigris-Proxy-Timestamp", "client-timestamp")
	req.Header.Set("X-Tigris-Proxy-Signature", "client-signature")
	return req
}

func TestTransparentForwarderKeepsInboundHeadersPrivateWhileBodyIsOpen(t *testing.T) {
	closeErr := errors.New("close failed")
	body := &transparentForwarderTestBody{closeErr: closeErr}
	fwd := newTransparentForwarderForTest(&transparentForwarderTestTransport{body: body})
	req := newTransparentRequestForTest(t)
	original := req.Header.Clone()

	resp, err := fwd.DoRequestWithCreds(t.Context(), req, "", "")
	if err != nil {
		t.Fatalf("DoRequestWithCreds() error = %v", err)
	}
	if !reflect.DeepEqual(req.Header, original) {
		t.Errorf("headers changed while response body was open = %#v, want %#v", req.Header, original)
	}
	if got := body.request.Header.Get("X-Tigris-Proxy-Access-Key"); got == original.Get("X-Tigris-Proxy-Access-Key") {
		t.Error("outbound request did not overwrite the client proxy header")
	}
	if err := resp.Body.Close(); !errors.Is(err, closeErr) {
		t.Errorf("response Body.Close() error = %v, want %v", err, closeErr)
	}
	if body.closeCalls != 1 {
		t.Errorf("underlying body Close calls = %d, want 1", body.closeCalls)
	}
	if !reflect.DeepEqual(req.Header, original) {
		t.Errorf("headers after response close = %#v, want %#v", req.Header, original)
	}
	if got := body.headersAtClose.Get("X-Tigris-Proxy-Access-Key"); got == original.Get("X-Tigris-Proxy-Access-Key") {
		t.Error("underlying body did not observe the outbound proxy header")
	}
}

func TestTransparentForwarderLeavesHeadersOnTransportError(t *testing.T) {
	transportErr := errors.New("transport failed")
	fwd := newTransparentForwarderForTest(&transparentForwarderTestTransport{err: transportErr})
	req := newTransparentRequestForTest(t)
	original := req.Header.Clone()

	resp, err := fwd.DoRequestWithCreds(t.Context(), req, "", "")
	if resp != nil {
		t.Errorf("DoRequestWithCreds() response = %#v, want nil", resp)
	}
	if err == nil || !strings.Contains(err.Error(), transportErr.Error()) {
		t.Fatalf("DoRequestWithCreds() error = %v, want %v", err, transportErr)
	}
	if !reflect.DeepEqual(req.Header, original) {
		t.Errorf("headers after transport error = %#v, want %#v", req.Header, original)
	}
}

func TestTransparentForwarderSynchronousPathsKeepHeadersPrivate(t *testing.T) {
	tests := []struct {
		name string
		call func(*transparentForwarder, http.ResponseWriter, *http.Request) error
	}{
		{
			name: "Forward",
			call: func(fwd *transparentForwarder, w http.ResponseWriter, r *http.Request) error {
				return fwd.Forward(r.Context(), w, r)
			},
		},
		{
			name: "ForwardWithCapture",
			call: func(fwd *transparentForwarder, w http.ResponseWriter, r *http.Request) error {
				_, err := fwd.ForwardWithCapture(r.Context(), w, r)
				return err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body := &transparentForwarderTestBody{}
			fwd := newTransparentForwarderForTest(&transparentForwarderTestTransport{body: body})
			req := newTransparentRequestForTest(t)
			original := req.Header.Clone()

			if err := tt.call(fwd, httptest.NewRecorder(), req); err != nil {
				t.Fatalf("forwarding error = %v", err)
			}
			if body.closeCalls != 1 {
				t.Errorf("underlying body Close calls = %d, want 1", body.closeCalls)
			}
			if !reflect.DeepEqual(req.Header, original) {
				t.Errorf("headers after forwarding = %#v, want %#v", req.Header, original)
			}
			if got := body.headersAtClose.Get("X-Tigris-Proxy-Access-Key"); got == original.Get("X-Tigris-Proxy-Access-Key") {
				t.Error("upstream body did not observe the generated proxy header")
			}
		})
	}
}

const transparentResponseTestSecret = "response-interceptor-test-secret"

func transparentResponseTestEnvelope(t *testing.T, accessKey string, plaintext []byte) string {
	t.Helper()
	hash := sha256.Sum256([]byte(transparentResponseTestSecret))
	block, err := aes.NewCipher(hash[:])
	if err != nil {
		t.Fatal(err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		t.Fatal(err)
	}
	raw := gcm.Seal(nonce, nonce, plaintext, []byte(accessKey))
	return base64.StdEncoding.EncodeToString(raw)
}

func transparentResponseTestRequest(t *testing.T, method, path, accessKey string) *http.Request {
	t.Helper()
	request, err := auth.NewRequestSigner("https://upstream.example.com", "us-east-1").SignRequest(
		context.Background(), method, path, nil, "", accessKey, "client-secret", nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	return request
}

func TestResponseInterceptorStripsSigningKeysOnFailureAndDisabledAuth(t *testing.T) {
	const accessKey = "INTERCEPTORKEY"
	entries, err := json.Marshal([]auth.SigningKeyEntry{{
		Date:       "20250211",
		Region:     "auto",
		SigningKey: strings.Repeat("a", 64),
	}})
	if err != nil {
		t.Fatal(err)
	}
	validEnvelope := transparentResponseTestEnvelope(t, accessKey, entries)
	wrongAADEnvelope := transparentResponseTestEnvelope(t, "OTHERACCESSKEY", entries)
	corruptRaw, err := base64.StdEncoding.DecodeString(validEnvelope)
	if err != nil {
		t.Fatal(err)
	}
	corruptRaw[len(corruptRaw)-1] ^= 0x80
	corruptEnvelope := base64.StdEncoding.EncodeToString(corruptRaw)
	malformedEnvelope := transparentResponseTestEnvelope(t, accessKey, []byte("{"))
	emptyEnvelope := transparentResponseTestEnvelope(t, accessKey, []byte("[]"))

	tests := []struct {
		name     string
		status   int
		envelope string
		authOn   bool
	}{
		{name: "wrong AAD", status: http.StatusOK, envelope: wrongAADEnvelope, authOn: true},
		{name: "corrupt ciphertext", status: http.StatusOK, envelope: corruptEnvelope, authOn: true},
		{name: "malformed list", status: http.StatusOK, envelope: malformedEnvelope, authOn: true},
		{name: "empty list", status: http.StatusOK, envelope: emptyEnvelope, authOn: true},
		{name: "non-2xx response", status: http.StatusForbidden, envelope: validEnvelope, authOn: true},
		{name: "local authentication disabled", status: http.StatusOK, envelope: validEnvelope, authOn: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			keys := auth.NewDerivedKeyStore(auth.DefaultDerivedKeyTTL)
			authz := auth.NewAuthzCache(time.Minute)
			fwd := &transparentForwarder{authzCache: authz}
			if tt.authOn {
				unwrapper, err := auth.NewKeyUnwrapper(transparentResponseTestSecret)
				if err != nil {
					t.Fatal(err)
				}
				fwd.derivedKeyStore = keys
				fwd.validator = auth.NewRequestValidator(keys)
				fwd.keyUnwrapper = unwrapper
			}
			response := &http.Response{
				StatusCode: tt.status,
				Header:     http.Header{signingKeysHeader: []string{tt.envelope}},
			}
			fwd.interceptResponse(response, transparentResponseTestRequest(t, http.MethodPost, "/bucket/key?uploads", accessKey))

			if got := response.Header.Get(signingKeysHeader); got != "" {
				t.Fatalf("internal signing-keys header was not stripped: %q", got)
			}
			if keys.HasKey(accessKey) {
				t.Fatal("failed, empty, non-2xx, or disabled response unexpectedly learned a signing key")
			}
			if authz.IsAuthorized(accessKey, "bucket") {
				t.Fatal("passthrough response unexpectedly granted read authorization")
			}
		})
	}
}

func TestSuccessfulObjectReadGrantsAuthorizationWithoutSigningKeyHeader(t *testing.T) {
	const accessKey = "READWITHOUTKEYHEADER"
	keys := auth.NewDerivedKeyStore(auth.DefaultDerivedKeyTTL)
	authz := auth.NewAuthzCache(time.Minute)
	unwrapper, err := auth.NewKeyUnwrapper(transparentResponseTestSecret)
	if err != nil {
		t.Fatal(err)
	}
	fwd := &transparentForwarder{
		derivedKeyStore: keys,
		validator:       auth.NewRequestValidator(keys),
		keyUnwrapper:    unwrapper,
		authzCache:      authz,
	}
	request := transparentResponseTestRequest(t, http.MethodGet, "/bucket/key", accessKey)
	response := &http.Response{StatusCode: http.StatusOK, Header: make(http.Header)}

	fwd.interceptResponse(response, request)

	if !authz.IsAuthorized(accessKey, "bucket") {
		t.Fatal("successful client GetObject did not grant bucket authorization without a signing-keys header")
	}
	if keys.HasKey(accessKey) {
		t.Fatal("read authorization unexpectedly created a signing key")
	}
}

func TestReadAuthorizationQueryClassifierAcceptsOnlyObjectReadQueries(t *testing.T) {
	const presignedReadParams = "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKID%2Fdate%2Fregion%2Fs3%2Faws4_request&X-Amz-Date=20261005T180039Z&X-Amz-Expires=900&X-Amz-SignedHeaders=host&X-Amz-Signature=signature&X-Amz-Security-Token=token&X-Amz-Checksum-Mode=ENABLED&x-amz-expected-bucket-owner=123456789012&x-amz-request-payer=requester"
	tests := []struct {
		name  string
		query string
		want  bool
	}{
		{name: "plain object read", want: true},
		{name: "versioned read", query: "versionId=v1", want: true},
		{name: "part read", query: "partNumber=2", want: true},
		{name: "response overrides", query: "response-cache-control=no-cache&response-content-disposition=attachment&response-content-encoding=gzip&response-content-language=en&response-content-type=text%2Fplain&response-expires=Wed%2C21%20Oct%202015%2007%3A28%3A00%20GMT", want: true},
		{name: "presigned GetObject", query: presignedReadParams + "&x-id=GetObject", want: true},
		{name: "presigned HeadObject", query: presignedReadParams, want: true},
		{name: "GetObjectAttributes", query: "attributes", want: false},
		{name: "attribute selector with read selectors", query: "attributes&versionId=v1&x-id=GetObjectAttributes", want: false},
		{name: "object tagging", query: "tagging", want: false},
		{name: "object ACL", query: "acl", want: false},
		{name: "list parts", query: "uploadId=upload", want: false},
		{name: "object lock retention", query: "retention", want: false},
		{name: "object lock legal hold", query: "legal-hold", want: false},
		{name: "torrent", query: "torrent", want: false},
		{name: "unknown operation", query: "unknown=1", want: false},
		{name: "malformed query", query: "attributes%ZZ", want: false},
		{name: "malformed separator", query: "attributes;versionId=v1", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isReadAuthorizationQuery(tt.query); got != tt.want {
				t.Fatalf("read authorization query = %v, want %v for %q", got, tt.want, tt.query)
			}
		})
	}
}

func TestPlainObjectQueryClassifier(t *testing.T) {
	const presignedParams = "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKID%2Fdate%2Fregion%2Fs3%2Faws4_request&X-Amz-Date=20261005T180039Z&X-Amz-Expires=900&X-Amz-SignedHeaders=host&X-Amz-Signature=signature&X-Amz-Security-Token=token"
	tests := []struct {
		name  string
		query string
		want  bool
	}{
		{name: "empty query", want: true},
		{name: "sdk x-id", query: "x-id=PutObject", want: true},
		{name: "presigned params", query: presignedParams, want: true},
		{name: "presigned with x-id", query: presignedParams + "&x-id=DeleteObject", want: true},
		{name: "tagging", query: "tagging", want: false},
		{name: "acl", query: "acl", want: false},
		{name: "retention", query: "retention", want: false},
		{name: "legal-hold", query: "legal-hold", want: false},
		{name: "versionId", query: "versionId=v1", want: false},
		{name: "multipart part", query: "partNumber=1&uploadId=u1", want: false},
		{name: "abort multipart", query: "uploadId=u1", want: false},
		{name: "unknown param", query: "foo=bar", want: false},
		{name: "malformed percent encoding", query: "tagging%ZZ", want: false},
		{name: "semicolon separator", query: "tagging;x-id=PutObject", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isPlainObjectQuery(tt.query); got != tt.want {
				t.Fatalf("isPlainObjectQuery(%q) = %v, want %v", tt.query, got, tt.want)
			}
		})
	}
}

func TestGrantAuthorizationOperationScoping(t *testing.T) {
	tests := []struct {
		name       string
		method     string
		path       string
		headers    http.Header
		status     int
		wantRead   bool
		wantWrite  bool
		wantDelete bool
	}{
		{name: "plain GET", method: http.MethodGet, path: "/bucket/key", status: http.StatusOK, wantRead: true},
		{name: "plain HEAD", method: http.MethodHead, path: "/bucket/key", status: http.StatusOK, wantRead: true},
		{name: "plain PUT", method: http.MethodPut, path: "/bucket/key", status: http.StatusOK, wantWrite: true},
		{name: "plain PUT with x-id", method: http.MethodPut, path: "/bucket/key?x-id=PutObject", status: http.StatusOK, wantWrite: true},
		{name: "plain DELETE", method: http.MethodDelete, path: "/bucket/key", status: http.StatusNoContent, wantDelete: true},
		{name: "plain DELETE with x-id", method: http.MethodDelete, path: "/bucket/key?x-id=DeleteObject", status: http.StatusNoContent, wantDelete: true},
		{name: "CopyObject PUT", method: http.MethodPut, path: "/bucket/key", headers: http.Header{"X-Amz-Copy-Source": {"/src/key"}}, status: http.StatusOK},
		{name: "CopyObject PUT repeated empty-first header", method: http.MethodPut, path: "/bucket/key", headers: http.Header{"X-Amz-Copy-Source": {"", "/src/key"}}, status: http.StatusOK},
		{name: "PUT tagging subresource", method: http.MethodPut, path: "/bucket/key?tagging", status: http.StatusOK},
		{name: "PUT acl subresource", method: http.MethodPut, path: "/bucket/key?acl", status: http.StatusOK},
		{name: "PUT upload part", method: http.MethodPut, path: "/bucket/key?partNumber=1&uploadId=u1", status: http.StatusOK},
		{name: "PUT bucket creation", method: http.MethodPut, path: "/bucket", status: http.StatusOK},
		{name: "DELETE tagging subresource", method: http.MethodDelete, path: "/bucket/key?tagging", status: http.StatusNoContent},
		{name: "DELETE abort multipart", method: http.MethodDelete, path: "/bucket/key?uploadId=u1", status: http.StatusNoContent},
		{name: "DELETE object version", method: http.MethodDelete, path: "/bucket/key?versionId=v1", status: http.StatusNoContent},
		{name: "DELETE bucket", method: http.MethodDelete, path: "/bucket", status: http.StatusNoContent},
		{name: "POST complete multipart", method: http.MethodPost, path: "/bucket/key?uploadId=u1", status: http.StatusOK},
		{name: "POST bulk delete", method: http.MethodPost, path: "/bucket?delete", status: http.StatusOK},
		{name: "non-2xx PUT", method: http.MethodPut, path: "/bucket/key", status: http.StatusForbidden},
		{name: "non-2xx DELETE", method: http.MethodDelete, path: "/bucket/key", status: http.StatusForbidden},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			const accessKey = "OPSCOPEKEY"
			keys := auth.NewDerivedKeyStore(auth.DefaultDerivedKeyTTL)
			authz := auth.NewAuthzCache(time.Minute)
			unwrapper, err := auth.NewKeyUnwrapper(transparentResponseTestSecret)
			if err != nil {
				t.Fatal(err)
			}
			fwd := &transparentForwarder{
				derivedKeyStore: keys,
				validator:       auth.NewRequestValidator(keys),
				keyUnwrapper:    unwrapper,
				authzCache:      authz,
			}
			req := transparentResponseTestRequest(t, tt.method, tt.path, accessKey)
			for k, vals := range tt.headers {
				for _, v := range vals {
					req.Header.Add(k, v)
				}
			}
			resp := &http.Response{StatusCode: tt.status, Header: make(http.Header)}
			fwd.interceptResponse(resp, req)

			if got := authz.IsAuthorizedFor(accessKey, "bucket", auth.AuthzRead); got != tt.wantRead {
				t.Errorf("AuthzRead = %v, want %v", got, tt.wantRead)
			}
			if got := authz.IsAuthorizedFor(accessKey, "bucket", auth.AuthzWrite); got != tt.wantWrite {
				t.Errorf("AuthzWrite = %v, want %v", got, tt.wantWrite)
			}
			if got := authz.IsAuthorizedFor(accessKey, "bucket", auth.AuthzDelete); got != tt.wantDelete {
				t.Errorf("AuthzDelete = %v, want %v", got, tt.wantDelete)
			}
		})
	}
}

func TestValidateLocallyRequiresOperationGrant(t *testing.T) {
	const (
		accessKey = "LOCALAUTHOPKEY"
		secretKey = "local-auth-op-secret"
		region    = "us-east-1"
	)

	now := time.Now().UTC()
	date := now.Format("20060102")
	creds := auth.NewCredentialStore()
	creds.AddCredential(accessKey, secretKey)
	signingKey, err := creds.GetSigningKey(accessKey, date, region)
	if err != nil {
		t.Fatal(err)
	}

	keys := auth.NewDerivedKeyStore(auth.DefaultDerivedKeyTTL)
	keys.Store(accessKey, date, region, signingKey)

	sign := func(method, path string, extraHeaders http.Header) *http.Request {
		req, err := auth.NewRequestSigner("https://upstream.example.com", region).SignRequest(
			context.Background(), method, path, nil, "", accessKey, secretKey, extraHeaders,
		)
		if err != nil {
			t.Fatal(err)
		}
		return req
	}

	tests := []struct {
		name       string
		grantOp    auth.AuthzOperation
		method     string
		path       string
		headers    http.Header
		wantResult AuthResult
	}{
		{name: "read grant validates GET", grantOp: auth.AuthzRead, method: http.MethodGet, path: "/bucket/key", wantResult: AuthValidated},
		{name: "read grant validates HEAD", grantOp: auth.AuthzRead, method: http.MethodHead, path: "/bucket/key", wantResult: AuthValidated},
		{name: "read grant rejects PUT", grantOp: auth.AuthzRead, method: http.MethodPut, path: "/bucket/key", wantResult: AuthNotValidated},
		{name: "read grant rejects DELETE", grantOp: auth.AuthzRead, method: http.MethodDelete, path: "/bucket/key", wantResult: AuthNotValidated},
		{name: "read grant validates CompleteMultipartUpload", grantOp: auth.AuthzRead, method: http.MethodPost, path: "/bucket/key?uploadId=u1", wantResult: AuthValidated},
		{name: "read grant rejects other POST", grantOp: auth.AuthzRead, method: http.MethodPost, path: "/bucket/key?uploads", wantResult: AuthNotValidated},
		{name: "write grant validates plain PUT", grantOp: auth.AuthzWrite, method: http.MethodPut, path: "/bucket/key", wantResult: AuthValidated},
		{name: "write grant rejects GET", grantOp: auth.AuthzWrite, method: http.MethodGet, path: "/bucket/key", wantResult: AuthNotValidated},
		{name: "write grant rejects HEAD", grantOp: auth.AuthzWrite, method: http.MethodHead, path: "/bucket/key", wantResult: AuthNotValidated},
		{name: "write grant rejects DELETE", grantOp: auth.AuthzWrite, method: http.MethodDelete, path: "/bucket/key", wantResult: AuthNotValidated},
		{name: "write grant rejects CopyObject PUT", grantOp: auth.AuthzWrite, method: http.MethodPut, path: "/bucket/key", headers: http.Header{"X-Amz-Copy-Source": {"/src/key"}}, wantResult: AuthNotValidated},
		{name: "write grant rejects subresource PUT", grantOp: auth.AuthzWrite, method: http.MethodPut, path: "/bucket/key?tagging", wantResult: AuthNotValidated},
		{name: "delete grant validates plain DELETE", grantOp: auth.AuthzDelete, method: http.MethodDelete, path: "/bucket/key", wantResult: AuthValidated},
		{name: "delete grant rejects GET", grantOp: auth.AuthzDelete, method: http.MethodGet, path: "/bucket/key", wantResult: AuthNotValidated},
		{name: "delete grant rejects PUT", grantOp: auth.AuthzDelete, method: http.MethodPut, path: "/bucket/key", wantResult: AuthNotValidated},
		{name: "delete grant rejects subresource DELETE", grantOp: auth.AuthzDelete, method: http.MethodDelete, path: "/bucket/key?versionId=v1", wantResult: AuthNotValidated},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authz := auth.NewAuthzCache(time.Minute)
			authz.GrantOperation(accessKey, "bucket", tt.grantOp)
			fwd := &transparentForwarder{
				proxySigner:     auth.NewProxySigner("proxy-ak", "proxy-sk"),
				derivedKeyStore: keys,
				validator:       auth.NewRequestValidator(keys),
				authzCache:      authz,
			}
			result, _, _, err := fwd.ValidateAndGetCredentials(sign(tt.method, tt.path, tt.headers))
			if err != nil {
				t.Fatalf("ValidateAndGetCredentials() error = %v", err)
			}
			if result != tt.wantResult {
				t.Fatalf("ValidateAndGetCredentials() = %v, want %v", result, tt.wantResult)
			}
		})
	}
}

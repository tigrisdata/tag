package proxy

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/tigrisdata/tag/auth"
)

func proxyV2TestHMAC(key, data []byte) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write(data)
	return mac.Sum(nil)
}

func proxyV2TestEnvelope(t *testing.T, timestamp, accessKey string, plaintext []byte) string {
	t.Helper()
	seconds, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	date := time.Unix(seconds, 0).UTC().Format("20060102")
	kDate := proxyV2TestHMAC([]byte("AWS4"+transparentResponseTestSecret), []byte(date))
	kService := proxyV2TestHMAC(proxyV2TestHMAC(kDate, []byte("auto")), []byte("tigris-proxy-wrap"))
	block, err := aes.NewCipher(proxyV2TestHMAC(kService, []byte("aws4_request")))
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
	return base64.StdEncoding.EncodeToString(gcm.Seal(nonce, nonce, plaintext, []byte(accessKey)))
}

func proxyV2TestForwarder(t *testing.T, version int) (*transparentForwarder, *auth.DerivedKeyStore) {
	t.Helper()
	keys := auth.NewDerivedKeyStore(auth.DefaultDerivedKeyTTL)
	unwrapper, err := auth.NewKeyUnwrapper(transparentResponseTestSecret)
	if err != nil {
		t.Fatal(err)
	}
	return &transparentForwarder{
		baseForwarder:    newBaseForwarder("https://upstream.example.com", "us-east-1", 10),
		proxySigner:      auth.NewProxySignerWithProtocol("proxy-access-key", transparentResponseTestSecret, version),
		upstreamEndpoint: "https://upstream.example.com",
		derivedKeyStore:  keys,
		validator:        auth.NewRequestValidator(keys),
		keyUnwrapper:     unwrapper,
		authzCache:       auth.NewAuthzCache(time.Minute),
	}, keys
}

func proxyV2TestEntries(t *testing.T) []byte {
	t.Helper()
	entries, err := json.Marshal([]auth.SigningKeyEntry{{
		Date:       "20261202",
		Region:     "auto",
		SigningKey: strings.Repeat("a", 64),
	}})
	if err != nil {
		t.Fatal(err)
	}
	return entries
}

func TestTransparentForwarderLearnsKeysFromAV2Response(t *testing.T) {
	const accessKey = "V2CLIENTKEY"
	fwd, keys := proxyV2TestForwarder(t, auth.ProxyProtocolV2)
	request := transparentResponseTestRequest(t, http.MethodGet, "/bucket/key", accessKey)

	sent, err := fwd.buildTransparentRequest(request.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	if !auth.IsProxySignatureV2(sent.Header.Get(proxySignatureHeader)) {
		t.Fatalf("forwarded signature %q is not v2", sent.Header.Get(proxySignatureHeader))
	}

	response := &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Request: sent}
	response.Header.Set(signingKeysHeader, proxyV2TestEnvelope(t, sent.Header.Get(proxyTimestampHeader), accessKey, proxyV2TestEntries(t)))

	fwd.interceptResponse(response, request)

	if !keys.HasKey(accessKey) {
		t.Fatal("v2 response did not teach the client's signing key")
	}
	if response.Header.Get(signingKeysHeader) != "" {
		t.Fatal("signing keys header was not stripped")
	}
}

func TestTransparentForwarderRefusesAV1EnvelopeOnAV2Request(t *testing.T) {
	const accessKey = "V2CLIENTKEY"
	fwd, keys := proxyV2TestForwarder(t, auth.ProxyProtocolV2)
	request := transparentResponseTestRequest(t, http.MethodGet, "/bucket/key", accessKey)

	sent, err := fwd.buildTransparentRequest(request.Context(), request)
	if err != nil {
		t.Fatal(err)
	}

	response := &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Request: sent}
	response.Header.Set(signingKeysHeader, transparentResponseTestEnvelope(t, accessKey, proxyV2TestEntries(t)))

	fwd.interceptResponse(response, request)

	if keys.HasKey(accessKey) {
		t.Fatal("a v1 envelope was accepted on a v2 request")
	}
}

func TestTransparentForwarderV1RequestStillLearnsKeys(t *testing.T) {
	const accessKey = "V1CLIENTKEY"
	fwd, keys := proxyV2TestForwarder(t, auth.ProxyProtocolV1)
	request := transparentResponseTestRequest(t, http.MethodGet, "/bucket/key", accessKey)

	sent, err := fwd.buildTransparentRequest(request.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	if auth.IsProxySignatureV2(sent.Header.Get(proxySignatureHeader)) {
		t.Fatal("a v1 signer produced a v2 signature")
	}

	response := &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Request: sent}
	response.Header.Set(signingKeysHeader, transparentResponseTestEnvelope(t, accessKey, proxyV2TestEntries(t)))

	fwd.interceptResponse(response, request)

	if !keys.HasKey(accessKey) {
		t.Fatal("v1 response did not teach the client's signing key")
	}
}

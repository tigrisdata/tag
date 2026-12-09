package auth

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	proxyVectorSecret    = "tsec_proxy_vector_secret"
	proxyVectorTimestamp = int64(1796212800)
	proxyVectorDate      = "20261202"
	proxyVectorCanonical = "cache.customer.com\n1796212800\nGET\n/bucket/object.jpg"
	proxyVectorSignKey   = "e8a209ddcf5327e711365ab8f2f977fff0a0c422e08895fd5e27917301ae904a"
	proxyVectorSignature = "v2=2b036df576cb9ded1d52a3c7a8160a3a81889d6943d28d4afd282cf0372279fb"
	proxyVectorWrapKey   = "72a32ad99662ecb70fe22741995bf1342f683e393236cffad1d837d3b56711e9"
)

func sealForTest(t *testing.T, wrapKey []byte, accessKey string, entries []SigningKeyEntry) string {
	t.Helper()

	payload, err := json.Marshal(entries)
	if err != nil {
		t.Fatalf("failed to marshal entries: %v", err)
	}

	block, err := aes.NewCipher(wrapKey)
	if err != nil {
		t.Fatalf("failed to create cipher: %v", err)
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatalf("failed to create GCM: %v", err)
	}

	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		t.Fatalf("failed to generate nonce: %v", err)
	}

	return base64.StdEncoding.EncodeToString(gcm.Seal(nonce, nonce, payload, []byte(accessKey)))
}

func ladderKeyForTest(secret, date, service string) []byte {
	kDate := hmacSHA256([]byte("AWS4"+secret), []byte(date))
	kRegion := hmacSHA256(kDate, []byte("auto"))
	kService := hmacSHA256(kRegion, []byte(service))

	return hmacSHA256(kService, []byte("aws4_request"))
}

func wrapKeyV2ForTest(secret, date string) []byte {
	return ladderKeyForTest(secret, date, "tigris-proxy-wrap")
}

func TestProxyProtocolV2Vector(t *testing.T) {
	key, err := deriveProxyDateKey(proxyVectorSecret, proxyVectorDate)
	if err != nil {
		t.Fatalf("deriveProxyDateKey() error = %v", err)
	}
	if got := hex.EncodeToString(key.signKey); got != proxyVectorSignKey {
		t.Errorf("sign key = %s, want %s", got, proxyVectorSignKey)
	}

	signer := NewProxySignerWithProtocol("tid_proxy", proxyVectorSecret, ProxyProtocolV2)
	if got := signer.sign(time.Unix(proxyVectorTimestamp, 0), proxyVectorCanonical); got != proxyVectorSignature {
		t.Errorf("signature = %s, want %s", got, proxyVectorSignature)
	}

	wrapKey, err := hex.DecodeString(proxyVectorWrapKey)
	if err != nil {
		t.Fatal(err)
	}
	want := []SigningKeyEntry{{Date: proxyVectorDate, Region: "auto", SigningKey: strings.Repeat("ab", 32)}}
	sealed := sealForTest(t, wrapKey, "tid_client", want)

	unwrapper, err := NewKeyUnwrapper(proxyVectorSecret)
	if err != nil {
		t.Fatalf("NewKeyUnwrapper() error = %v", err)
	}
	got, err := unwrapper.UnwrapV2(sealed, "tid_client", strconv.FormatInt(proxyVectorTimestamp, 10))
	if err != nil {
		t.Fatalf("UnwrapV2() error = %v", err)
	}
	if len(got) != 1 || got[0] != want[0] {
		t.Errorf("UnwrapV2() = %+v, want %+v", got, want)
	}
}

func TestIsProxySignatureV2(t *testing.T) {
	if !IsProxySignatureV2("v2=abcdef") {
		t.Error("v2= prefix not recognised")
	}
	if IsProxySignatureV2(strings.Repeat("a", 64)) {
		t.Error("a v1 signature was taken for v2")
	}
}

func TestComputeProxyHeadersV2(t *testing.T) {
	const secret = "test-secret-key"
	signer := NewProxySignerWithProtocol("test-access-key", secret, ProxyProtocolV2)

	headers := signer.ComputeProxyHeaders("cache.customer.com", "GET", "/bucket/object.jpg")

	date, err := proxyDateOf(headers.ProxyTimestamp)
	if err != nil {
		t.Fatalf("proxyDateOf() error = %v", err)
	}
	canonical := fmt.Sprintf("%s\n%s\n%s\n%s", "cache.customer.com", headers.ProxyTimestamp, "GET", "/bucket/object.jpg")
	want := "v2=" + hex.EncodeToString(hmacSHA256(ladderKeyForTest(secret, date, "tigris-proxy-sign"), []byte(canonical)))

	if headers.ProxySignature != want {
		t.Errorf("ProxySignature = %q, want %q", headers.ProxySignature, want)
	}
	if signer.ProtocolVersion() != ProxyProtocolV2 {
		t.Errorf("ProtocolVersion() = %d, want %d", signer.ProtocolVersion(), ProxyProtocolV2)
	}
}

func TestNewProxySignerSpeaksV1(t *testing.T) {
	const secret = "test-secret-key"
	signer := NewProxySigner("test-access-key", secret)

	headers := signer.ComputeProxyHeaders("cache.customer.com", "GET", "/bucket/object.jpg")

	canonical := fmt.Sprintf("%s\n%s\n%s\n%s", "cache.customer.com", headers.ProxyTimestamp, "GET", "/bucket/object.jpg")
	want := hex.EncodeToString(hmacSHA256([]byte(secret), []byte(canonical)))

	if headers.ProxySignature != want {
		t.Errorf("ProxySignature = %q, want %q", headers.ProxySignature, want)
	}
	if signer.ProtocolVersion() != ProxyProtocolV1 {
		t.Errorf("ProtocolVersion() = %d, want %d", signer.ProtocolVersion(), ProxyProtocolV1)
	}
}

func TestUnwrapV2(t *testing.T) {
	const (
		secret    = "my-proxy-secret-key"
		accessKey = "tid_client"
	)
	stamp := time.Date(2026, 11, 30, 23, 59, 59, 0, time.UTC)
	timestamp := strconv.FormatInt(stamp.Unix(), 10)
	want := []SigningKeyEntry{{Date: "20261130", Region: "auto", SigningKey: strings.Repeat("cd", 32)}}
	sealed := sealForTest(t, wrapKeyV2ForTest(secret, "20261130"), accessKey, want)

	unwrapper, err := NewKeyUnwrapper(secret)
	if err != nil {
		t.Fatalf("NewKeyUnwrapper() error = %v", err)
	}

	got, err := unwrapper.UnwrapV2(sealed, accessKey, timestamp)
	if err != nil {
		t.Fatalf("UnwrapV2() error = %v", err)
	}
	if len(got) != 1 || got[0] != want[0] {
		t.Errorf("UnwrapV2() = %+v, want %+v", got, want)
	}

	nextDay := strconv.FormatInt(stamp.Add(time.Second).Unix(), 10)
	if _, err := unwrapper.UnwrapV2(sealed, accessKey, nextDay); err == nil {
		t.Error("UnwrapV2() with the next day's timestamp succeeded")
	}
	if _, err := unwrapper.UnwrapV2(sealed, "tid_other", timestamp); err == nil {
		t.Error("UnwrapV2() with another access key succeeded")
	}
	if _, err := unwrapper.Unwrap(sealed, accessKey); err == nil {
		t.Error("Unwrap() opened a v2 envelope with the v1 key")
	}
	if _, err := unwrapper.UnwrapV2(sealed, accessKey, "not-a-timestamp"); err == nil {
		t.Error("UnwrapV2() accepted a malformed timestamp")
	}
}

func TestProxyDateKeysKeepsAFewDates(t *testing.T) {
	keys := newProxyDateKeys("secret")
	dates := []string{"20261129", "20261130", "20261201", "20261202", "20261203"}

	for _, date := range dates {
		key, err := keys.forDate(date)
		if err != nil {
			t.Fatalf("forDate(%s) error = %v", date, err)
		}
		want := ladderKeyForTest("secret", date, "tigris-proxy-sign")
		if hex.EncodeToString(key.signKey) != hex.EncodeToString(want) {
			t.Errorf("forDate(%s) returned the key of another date", date)
		}
		if len(keys.keys) > maxProxyDateKeys {
			t.Errorf("cache holds %d dates, want at most %d", len(keys.keys), maxProxyDateKeys)
		}
	}

	first, _ := keys.forDate("20261203")
	second, _ := keys.forDate("20261203")
	if first != second {
		t.Error("forDate() derived a cached date again")
	}
}

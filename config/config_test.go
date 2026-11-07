package config

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoad_ValidYAML(t *testing.T) {
	// Create a temporary config file
	content := `
server:
  http_port: 9000
  bind_ip: "127.0.0.1"
upstream:
  endpoint: "https://fly.storage.tigris.dev"
  region: "us-west-2"
  max_idle_conns_per_host: 256
cache:
  enabled: true
  ttl: 10m
  size_threshold: 104857600
  disk_path: "/var/cache/custom"
  node_id: "test-node-1"
  seed_nodes:
    - "node-0:7000"
    - "node-1:7000"
log:
  level: "debug"
`

	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	// Verify server config
	if cfg.Server.HTTPPort != 9000 {
		t.Errorf("HTTPPort = %d, want 9000", cfg.Server.HTTPPort)
	}
	if cfg.Server.BindIP != "127.0.0.1" {
		t.Errorf("BindIP = %q, want 127.0.0.1", cfg.Server.BindIP)
	}

	// Verify upstream config
	if cfg.Upstream.Endpoint != "https://fly.storage.tigris.dev" {
		t.Errorf("Upstream.Endpoint = %q, want https://fly.storage.tigris.dev", cfg.Upstream.Endpoint)
	}
	if cfg.Upstream.Region != "us-west-2" {
		t.Errorf("Upstream.Region = %q, want us-west-2", cfg.Upstream.Region)
	}
	if cfg.Upstream.MaxIdleConnsPerHost != 256 {
		t.Errorf("Upstream.MaxIdleConnsPerHost = %d, want explicit YAML cap 256", cfg.Upstream.MaxIdleConnsPerHost)
	}

	// Verify cache config
	if !cfg.Cache.IsEnabled() {
		t.Error("Cache.IsEnabled() = false, want true")
	}
	if cfg.Cache.TTL != 10*time.Minute {
		t.Errorf("Cache.TTL = %v, want 10m", cfg.Cache.TTL)
	}
	if cfg.Cache.SizeThreshold != 104857600 {
		t.Errorf("Cache.SizeThreshold = %d, want 104857600", cfg.Cache.SizeThreshold)
	}
	if cfg.Cache.DiskPath != "/var/cache/custom" {
		t.Errorf("Cache.DiskPath = %q, want /var/cache/custom", cfg.Cache.DiskPath)
	}
	if cfg.Cache.NodeID != "test-node-1" {
		t.Errorf("Cache.NodeID = %q, want test-node-1", cfg.Cache.NodeID)
	}
	if len(cfg.Cache.SeedNodes) != 2 {
		t.Errorf("Cache.SeedNodes length = %d, want 2", len(cfg.Cache.SeedNodes))
	}

	// Verify log config
	if cfg.Log.Level != "debug" {
		t.Errorf("Log.Level = %q, want debug", cfg.Log.Level)
	}
}

func TestLoad_Defaults(t *testing.T) {
	// Create a minimal config file (empty YAML)
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte("{}"), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	// Verify default values are applied
	if cfg.Server.HTTPPort != DefaultHTTPPort {
		t.Errorf("HTTPPort = %d, want %d", cfg.Server.HTTPPort, DefaultHTTPPort)
	}
	if cfg.Server.BindIP != DefaultBindIP {
		t.Errorf("BindIP = %q, want %q", cfg.Server.BindIP, DefaultBindIP)
	}
	if cfg.Server.MaxInflightRequests != DefaultServerMaxInflightRequests {
		t.Errorf("Server.MaxInflightRequests = %d, want %d", cfg.Server.MaxInflightRequests, DefaultServerMaxInflightRequests)
	}
	if DefaultMaxIdleConnsPerHost != DefaultServerMaxInflightRequests {
		t.Errorf("default upstream idle cap = %d, want default request limit %d", DefaultMaxIdleConnsPerHost, DefaultServerMaxInflightRequests)
	}
	if cfg.Upstream.MaxIdleConnsPerHost != DefaultMaxIdleConnsPerHost {
		t.Errorf("Upstream.MaxIdleConnsPerHost = %d, want %d", cfg.Upstream.MaxIdleConnsPerHost, DefaultMaxIdleConnsPerHost)
	}
	if cfg.Upstream.Endpoint != DefaultUpstreamEndpoint {
		t.Errorf("Upstream.Endpoint = %q, want %q", cfg.Upstream.Endpoint, DefaultUpstreamEndpoint)
	}
	if cfg.Upstream.Region != DefaultUpstreamRegion {
		t.Errorf("Upstream.Region = %q, want %q", cfg.Upstream.Region, DefaultUpstreamRegion)
	}
	if cfg.Cache.TTL != DefaultCacheTTL {
		t.Errorf("Cache.TTL = %v, want %v", cfg.Cache.TTL, DefaultCacheTTL)
	}
	if cfg.Cache.SizeThreshold != DefaultCacheSizeThreshold {
		t.Errorf("Cache.SizeThreshold = %d, want %d", cfg.Cache.SizeThreshold, DefaultCacheSizeThreshold)
	}
	if cfg.Log.Level != DefaultLogLevel {
		t.Errorf("Log.Level = %q, want %q", cfg.Log.Level, DefaultLogLevel)
	}
}

func TestLoad_EnvOverrides(t *testing.T) {
	// Create a config file
	content := `
server:
  http_port: 8080
upstream:
  endpoint: "https://fly.storage.tigris.dev"
log:
  level: "info"
`

	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	// Set environment variables
	t.Setenv("TAG_UPSTREAM_ENDPOINT", "https://t3.storage.dev")
	t.Setenv("TAG_UPSTREAM_REGION", "us-west-2")
	t.Setenv("TAG_MAX_IDLE_CONNS_PER_HOST", "128")
	t.Setenv("TAG_CACHE_NODE_ID", "env-node-1")
	t.Setenv("TAG_CACHE_DISK_PATH", "/env/cache/path")
	t.Setenv("TAG_CACHE_SEED_NODES", "env-node-0:7000,env-node-1:7000")
	t.Setenv("TAG_LOG_LEVEL", "warn")

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	// Verify env overrides
	if cfg.Upstream.Endpoint != "https://t3.storage.dev" {
		t.Errorf("Upstream.Endpoint = %q, want https://t3.storage.dev", cfg.Upstream.Endpoint)
	}
	if cfg.Upstream.Region != "us-west-2" {
		t.Errorf("Upstream.Region = %q, want us-west-2 (TAG_UPSTREAM_REGION override)", cfg.Upstream.Region)
	}
	if cfg.Upstream.MaxIdleConnsPerHost != 128 {
		t.Errorf("Upstream.MaxIdleConnsPerHost = %d, want TAG_MAX_IDLE_CONNS_PER_HOST override 128", cfg.Upstream.MaxIdleConnsPerHost)
	}
	if cfg.Cache.NodeID != "env-node-1" {
		t.Errorf("Cache.NodeID = %q, want env-node-1", cfg.Cache.NodeID)
	}
	if cfg.Cache.DiskPath != "/env/cache/path" {
		t.Errorf("Cache.DiskPath = %q, want /env/cache/path", cfg.Cache.DiskPath)
	}
	if len(cfg.Cache.SeedNodes) != 2 {
		t.Errorf("Cache.SeedNodes length = %d, want 2", len(cfg.Cache.SeedNodes))
	}
	if cfg.Log.Level != "warn" {
		t.Errorf("Log.Level = %q, want warn", cfg.Log.Level)
	}
}

func TestLoad_CacheTTLOverrideByEnv(t *testing.T) {
	content := `
cache:
  enabled: true
  ttl: 10m
`

	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	t.Setenv("TAG_CACHE_TTL", "12h")

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.Cache.TTL != 12*time.Hour {
		t.Errorf("Cache.TTL = %v, want 12h", cfg.Cache.TTL)
	}
}

func TestLoad_StorageTuningFromYAML(t *testing.T) {
	content := `
cache:
  enabled: true
  delete_batch_size: 500
  recovery_workers: 4
`

	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.Cache.DeleteBatchSize != 500 {
		t.Errorf("Cache.DeleteBatchSize = %d, want 500", cfg.Cache.DeleteBatchSize)
	}
	if cfg.Cache.RecoveryWorkers != 4 {
		t.Errorf("Cache.RecoveryWorkers = %d, want 4", cfg.Cache.RecoveryWorkers)
	}
}

func TestLoad_StorageTuningOverrideByEnv(t *testing.T) {
	content := `
cache:
  enabled: true
  delete_batch_size: 500
  recovery_workers: 4
`

	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	t.Setenv("TAG_CACHE_DELETE_BATCH_SIZE", "2000")
	t.Setenv("TAG_CACHE_RECOVERY_WORKERS", "8")

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.Cache.DeleteBatchSize != 2000 {
		t.Errorf("Cache.DeleteBatchSize = %d, want 2000", cfg.Cache.DeleteBatchSize)
	}
	if cfg.Cache.RecoveryWorkers != 8 {
		t.Errorf("Cache.RecoveryWorkers = %d, want 8", cfg.Cache.RecoveryWorkers)
	}
}

func TestLoad_EvictionPolicyDefaultsToLRU(t *testing.T) {
	content := "cache:\n  enabled: true\n"
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cache.EvictionPolicy != EvictionPolicyLRU {
		t.Errorf("Cache.EvictionPolicy = %q, want %q (default)", cfg.Cache.EvictionPolicy, EvictionPolicyLRU)
	}
}

func TestLoad_EvictionPolicyFromYAMLAndEnv(t *testing.T) {
	content := "cache:\n  enabled: true\n  eviction_policy: fifo\n"
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	// YAML value is honored (and normalized).
	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cache.EvictionPolicy != EvictionPolicyFIFO {
		t.Errorf("Cache.EvictionPolicy = %q, want %q from YAML", cfg.Cache.EvictionPolicy, EvictionPolicyFIFO)
	}

	// Env overrides YAML, case-insensitively.
	t.Setenv("TAG_CACHE_EVICTION_POLICY", "LRU")
	cfg, err = Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cache.EvictionPolicy != EvictionPolicyLRU {
		t.Errorf("Cache.EvictionPolicy = %q, want %q from env override", cfg.Cache.EvictionPolicy, EvictionPolicyLRU)
	}
}

func TestLoad_EvictionPolicyInvalidRejected(t *testing.T) {
	// A typo must fail fast rather than being forwarded to ocache's LRU fallback.
	t.Run("from yaml", func(t *testing.T) {
		content := "cache:\n  enabled: true\n  eviction_policy: fif0\n"
		tmpFile := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
			t.Fatalf("Failed to create temp file: %v", err)
		}
		if _, err := Load(tmpFile); err == nil {
			t.Error("Load() accepted invalid eviction_policy from YAML, want error")
		}
	})

	t.Run("from env", func(t *testing.T) {
		content := "cache:\n  enabled: true\n"
		tmpFile := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
			t.Fatalf("Failed to create temp file: %v", err)
		}
		t.Setenv("TAG_CACHE_EVICTION_POLICY", "bogus")
		if _, err := Load(tmpFile); err == nil {
			t.Error("Load() accepted invalid eviction_policy from env, want error")
		}
	})
}

func TestLoad_EvictionPolicyBlankEnvKeepsYAML(t *testing.T) {
	// A whitespace-only env var must not wipe a valid YAML/default value.
	content := "cache:\n  enabled: true\n  eviction_policy: fifo\n"
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}
	t.Setenv("TAG_CACHE_EVICTION_POLICY", "   ")

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cache.EvictionPolicy != EvictionPolicyFIFO {
		t.Errorf("Cache.EvictionPolicy = %q, want %q (blank env must not override YAML)", cfg.Cache.EvictionPolicy, EvictionPolicyFIFO)
	}
}

func TestLoad_WarmOnWrite(t *testing.T) {
	// Defaults to false.
	base := "cache:\n  enabled: true\n"
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(base), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}
	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cache.WarmOnWrite {
		t.Error("Cache.WarmOnWrite defaulted to true, want false")
	}

	// YAML enables it.
	yamlOn := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(yamlOn, []byte("cache:\n  enabled: true\n  warm_on_write: true\n"), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}
	cfg, err = Load(yamlOn)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if !cfg.Cache.WarmOnWrite {
		t.Error("Cache.WarmOnWrite = false from YAML warm_on_write: true, want true")
	}

	// Env overrides YAML in both directions.
	t.Setenv("TAG_CACHE_WARM_ON_WRITE", "false")
	cfg, err = Load(yamlOn)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cache.WarmOnWrite {
		t.Error("Cache.WarmOnWrite = true, want false from env override")
	}
}

func TestLoad_StorageTuningDefaults(t *testing.T) {
	content := `
cache:
  enabled: true
`

	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	// Unset values fall back to the ocache-sourced defaults.
	if cfg.Cache.DeleteBatchSize != DefaultCacheDeleteBatchSize {
		t.Errorf("Cache.DeleteBatchSize = %d, want %d", cfg.Cache.DeleteBatchSize, DefaultCacheDeleteBatchSize)
	}
	if cfg.Cache.RecoveryWorkers != DefaultCacheRecoveryWorkers {
		t.Errorf("Cache.RecoveryWorkers = %d, want %d", cfg.Cache.RecoveryWorkers, DefaultCacheRecoveryWorkers)
	}
}

func TestLoad_CachePopulateMemoryDefault(t *testing.T) {
	content := "cache:\n  enabled: true\n"
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cache.MaxPopulateMemoryBytes != DefaultCacheMaxPopulateMemoryBytes {
		t.Errorf("Cache.MaxPopulateMemoryBytes = %d, want %d", cfg.Cache.MaxPopulateMemoryBytes, DefaultCacheMaxPopulateMemoryBytes)
	}
}

func TestLoad_CachePopulateMemoryOverrideByEnv(t *testing.T) {
	content := "cache:\n  enabled: true\n"
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	// A negative value disables the memory cap (count-only).
	t.Setenv("TAG_CACHE_MAX_POPULATE_MEMORY", "-1")
	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cache.MaxPopulateMemoryBytes != -1 {
		t.Errorf("Cache.MaxPopulateMemoryBytes = %d, want -1 (disabled)", cfg.Cache.MaxPopulateMemoryBytes)
	}
}

func TestLoad_CachePopulateMemoryFromYAML(t *testing.T) {
	content := "cache:\n  enabled: true\n  max_populate_memory_bytes: 536870912\n"
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cache.MaxPopulateMemoryBytes != 536870912 {
		t.Errorf("Cache.MaxPopulateMemoryBytes = %d, want 536870912", cfg.Cache.MaxPopulateMemoryBytes)
	}
}

func TestLoad_WarmOnWriteReservedFractionDefault(t *testing.T) {
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte("cache:\n  enabled: true\n"), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}
	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cache.WarmOnWriteReservedFraction != DefaultWarmOnWriteReservedFraction {
		t.Errorf("WarmOnWriteReservedFraction = %v, want %v (default)",
			cfg.Cache.WarmOnWriteReservedFraction, DefaultWarmOnWriteReservedFraction)
	}
}

func TestLoad_WarmOnWriteReservedFractionOverrideAndClamp(t *testing.T) {
	cases := []struct {
		env  string
		want float64
	}{
		{"0.25", 0.25}, // in-range value honored
		{"0", DefaultWarmOnWriteReservedFraction},   // 0 means "use default", not disable
		{"NaN", DefaultWarmOnWriteReservedFraction}, // non-finite is malformed → default
		{"-1", 0},  // negative disables the reservation
		{"2.5", 1}, // above 1 clamps to 1
	}
	for _, tc := range cases {
		t.Run(tc.env, func(t *testing.T) {
			tmpFile := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(tmpFile, []byte("cache:\n  enabled: true\n"), 0o644); err != nil {
				t.Fatalf("Failed to create temp file: %v", err)
			}
			t.Setenv("TAG_CACHE_WARM_ON_WRITE_RESERVED_FRACTION", tc.env)
			cfg, err := Load(tmpFile)
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if cfg.Cache.WarmOnWriteReservedFraction != tc.want {
				t.Errorf("env=%s: WarmOnWriteReservedFraction = %v, want %v",
					tc.env, cfg.Cache.WarmOnWriteReservedFraction, tc.want)
			}
		})
	}
}

func TestLoad_BlockSizeDefaultAndOverride(t *testing.T) {
	cases := []struct {
		name string
		yaml string
		env  string
		want int64
	}{
		{"default", "cache:\n  enabled: true\n", "", DefaultCacheBlockSize},
		{"env override honored", "cache:\n  enabled: true\n", "1048576", 1048576}, // 1 MiB
		{"non-positive env ignored", "cache:\n  enabled: true\n", "-1", DefaultCacheBlockSize},
		// A negative block_size must never reach block arithmetic (it is a divisor): it
		// falls back to the default rather than passing through.
		{"negative yaml defaults", "cache:\n  enabled: true\n  block_size: -4096\n", "", DefaultCacheBlockSize},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmpFile := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(tmpFile, []byte(tc.yaml), 0o644); err != nil {
				t.Fatalf("Failed to create temp file: %v", err)
			}
			if tc.env != "" {
				t.Setenv("TAG_CACHE_BLOCK_SIZE", tc.env)
			}
			cfg, err := Load(tmpFile)
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if cfg.Cache.BlockSize != tc.want {
				t.Errorf("BlockSize = %d, want %d", cfg.Cache.BlockSize, tc.want)
			}
		})
	}
}

func TestLoad_SizeThresholdOverrideByEnv(t *testing.T) {
	cases := []struct {
		name string
		yaml string
		env  string
		want int64
	}{
		{"default", "cache:\n  enabled: true\n", "", DefaultCacheSizeThreshold},
		{"env override honored", "cache:\n  enabled: true\n", "268435456", 268435456}, // 256 MiB
		{"env overrides yaml", "cache:\n  enabled: true\n  size_threshold: 1048576\n", "268435456", 268435456},
		{"non-positive env ignored", "cache:\n  enabled: true\n", "-1", DefaultCacheSizeThreshold},
		{"malformed env ignored", "cache:\n  enabled: true\n", "big", DefaultCacheSizeThreshold},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmpFile := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(tmpFile, []byte(tc.yaml), 0o644); err != nil {
				t.Fatalf("Failed to create temp file: %v", err)
			}
			// Unconditional: an empty value reads as unset (envInt64 skips
			// blanks), and it shields the test from an inherited variable.
			t.Setenv("TAG_CACHE_SIZE_THRESHOLD", tc.env)
			cfg, err := Load(tmpFile)
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if cfg.Cache.SizeThreshold != tc.want {
				t.Errorf("SizeThreshold = %d, want %d", cfg.Cache.SizeThreshold, tc.want)
			}
		})
	}
}

func TestLoad_BlockCachingEnabledOverrideByEnv(t *testing.T) {
	cases := []struct {
		name string
		yaml string
		env  string
		want bool
	}{
		{"default on", "cache:\n  enabled: true\n", "", true},
		{"yaml on", "cache:\n  enabled: true\n  block_caching_enabled: true\n", "", true},
		{"env enables", "cache:\n  enabled: true\n", "true", true},
		{"env disables over yaml", "cache:\n  enabled: true\n  block_caching_enabled: true\n", "false", false},
		// An unparseable value is ignored (ParseBool errors), leaving the yaml value intact.
		{"invalid env keeps yaml", "cache:\n  enabled: true\n  block_caching_enabled: true\n", "notabool", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmpFile := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(tmpFile, []byte(tc.yaml), 0o644); err != nil {
				t.Fatalf("Failed to create temp file: %v", err)
			}
			if tc.env != "" {
				t.Setenv("TAG_CACHE_BLOCK_CACHING_ENABLED", tc.env)
			}
			cfg, err := Load(tmpFile)
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if cfg.Cache.IsBlockCachingEnabled() != tc.want {
				t.Errorf("BlockCachingEnabled = %v, want %v", cfg.Cache.IsBlockCachingEnabled(), tc.want)
			}
		})
	}
}

func TestLoad_StorageTuningInvalidEnvIgnored(t *testing.T) {
	content := `
cache:
  enabled: true
  delete_batch_size: 500
  recovery_workers: 4
`

	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	// Non-positive or non-numeric values are ignored, leaving YAML values intact.
	t.Setenv("TAG_CACHE_DELETE_BATCH_SIZE", "0")
	t.Setenv("TAG_CACHE_RECOVERY_WORKERS", "notanumber")

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.Cache.DeleteBatchSize != 500 {
		t.Errorf("Cache.DeleteBatchSize = %d, want 500 (invalid env ignored)", cfg.Cache.DeleteBatchSize)
	}
	if cfg.Cache.RecoveryWorkers != 4 {
		t.Errorf("Cache.RecoveryWorkers = %d, want 4 (invalid env ignored)", cfg.Cache.RecoveryWorkers)
	}
}

func TestLoad_CacheDisabledByEnv(t *testing.T) {
	// Create a config file with cache enabled
	content := `
cache:
  enabled: true
  node_id: "test-node"
`

	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	// Set environment variable to disable cache
	t.Setenv("TAG_CACHE_DISABLED", "true")

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	// Verify cache is disabled
	if cfg.Cache.IsEnabled() {
		t.Error("Cache.IsEnabled() = true, want false (disabled by env)")
	}
}

func TestLoad_InvalidYAML(t *testing.T) {
	// Create an invalid YAML file
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte("invalid: yaml: content: ["), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	_, err := Load(tmpFile)
	if err == nil {
		t.Error("Load() expected error for invalid YAML, got nil")
	}
}

func TestLoad_NonexistentFile(t *testing.T) {
	_, err := Load("/nonexistent/path/config.yaml")
	if err == nil {
		t.Error("Load() expected error for nonexistent file, got nil")
	}
}

func TestNewDefault(t *testing.T) {
	cfg := NewDefault()

	// Verify default values
	if cfg.Server.HTTPPort != DefaultHTTPPort {
		t.Errorf("HTTPPort = %d, want %d", cfg.Server.HTTPPort, DefaultHTTPPort)
	}
	if cfg.Upstream.Endpoint != DefaultUpstreamEndpoint {
		t.Errorf("Upstream.Endpoint = %q, want %q", cfg.Upstream.Endpoint, DefaultUpstreamEndpoint)
	}
	if cfg.Cache.TTL != DefaultCacheTTL {
		t.Errorf("Cache.TTL = %v, want %v", cfg.Cache.TTL, DefaultCacheTTL)
	}
}

func TestSplitEndpoints(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected []string
	}{
		{
			name:     "single endpoint",
			input:    "cache-0:9000",
			expected: []string{"cache-0:9000"},
		},
		{
			name:     "multiple endpoints",
			input:    "cache-0:9000,cache-1:9000,cache-2:9000",
			expected: []string{"cache-0:9000", "cache-1:9000", "cache-2:9000"},
		},
		{
			name:     "endpoints with spaces",
			input:    "cache-0:9000, cache-1:9000 , cache-2:9000",
			expected: []string{"cache-0:9000", "cache-1:9000", "cache-2:9000"},
		},
		{
			name:     "empty string",
			input:    "",
			expected: nil,
		},
		{
			name:     "only commas",
			input:    ",,,",
			expected: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := splitEndpoints(tt.input)

			if len(result) != len(tt.expected) {
				t.Errorf("splitEndpoints(%q) length = %d, want %d", tt.input, len(result), len(tt.expected))
				return
			}

			for i, v := range result {
				if v != tt.expected[i] {
					t.Errorf("splitEndpoints(%q)[%d] = %q, want %q", tt.input, i, v, tt.expected[i])
				}
			}
		})
	}
}

func TestCacheEnabledByDefault(t *testing.T) {
	// Create a minimal config file
	content := `
server:
  http_port: 8080
`

	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	// Verify cache is enabled by default (embedded mode)
	if !cfg.Cache.IsEnabled() {
		t.Error("Cache.IsEnabled() = false, want true (enabled by default)")
	}
}

func TestCacheDisabledByConfig(t *testing.T) {
	// Create a config file with cache explicitly disabled
	content := `
cache:
  enabled: false
`

	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	// Verify cache is disabled when explicitly set to false in config
	if cfg.Cache.IsEnabled() {
		t.Error("Cache.IsEnabled() = true, want false (explicitly disabled in config)")
	}
}

func TestTransparentProxy_EnabledByDefault(t *testing.T) {
	cfg := NewDefault()
	if !cfg.Upstream.IsTransparentProxy() {
		t.Error("IsTransparentProxy() = false, want true (enabled by default)")
	}
}

func TestTransparentProxy_DisabledByYAML(t *testing.T) {
	content := `
upstream:
  transparent_proxy: false
`
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.Upstream.IsTransparentProxy() {
		t.Error("IsTransparentProxy() = true, want false")
	}
}

func TestTransparentProxy_DisabledByEnv(t *testing.T) {
	t.Setenv("TAG_TRANSPARENT_PROXY", "false")

	cfg := NewDefault()
	if cfg.Upstream.IsTransparentProxy() {
		t.Error("IsTransparentProxy() = true, want false (disabled by env)")
	}
}

func TestTransparentProxy_DisabledByEnv_NumericZero(t *testing.T) {
	t.Setenv("TAG_TRANSPARENT_PROXY", "0")

	cfg := NewDefault()
	if cfg.Upstream.IsTransparentProxy() {
		t.Error("IsTransparentProxy() = true, want false (disabled by env with '0')")
	}
}

func TestValidateUpstreamEndpoint(t *testing.T) {
	tests := []struct {
		name        string
		endpoint    string
		transparent bool
		wantErr     bool
	}{
		// Transparent mode: Tigris allowlist enforced.
		{"tigris.dev domain", "https://fly.storage.tigris.dev", true, false},
		{"storage.dev domain", "https://t3.storage.dev", true, false},
		{"localhost", "http://localhost:8080", true, false},
		{"localhost no port", "http://localhost", true, false},
		{"disallowed domain", "https://evil.example.com", true, true},
		{"subdomain of tigris.dev", "https://sub.tigris.dev", true, false},
		{"not a suffix match", "https://nottrigris.dev", true, true},
		// Signing mode: any well-formed http(s) URL is allowed.
		{"third-party s3 signing", "https://s3.amazonaws.com", false, false},
		{"minio signing", "http://minio.internal:9000", false, false},
		{"tigris signing", "https://t3.storage.dev", false, false},
		// Well-formedness is enforced in both modes.
		{"hostless signing", "s3.amazonaws.com", false, true},
		{"hostless transparent", "s3.amazonaws.com", true, true},
		{"host:port without scheme", "host:9000", false, true},
		{"empty endpoint", "", false, true},
		{"non-http scheme", "ftp://example.com", false, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateUpstreamEndpoint(tt.endpoint, tt.transparent)
			if (err != nil) != tt.wantErr {
				t.Errorf("validateUpstreamEndpoint(%q, transparent=%v) error = %v, wantErr %v", tt.endpoint, tt.transparent, err, tt.wantErr)
			}
		})
	}
}

func TestLoad_InvalidUpstreamEndpoint(t *testing.T) {
	content := `
upstream:
  endpoint: "https://evil.example.com"
`
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	_, err := Load(tmpFile)
	if err == nil {
		t.Error("Load() should return error for disallowed upstream endpoint")
	}
}

func TestIsTigrisEndpoint(t *testing.T) {
	tests := []struct {
		name     string
		endpoint string
		want     bool
	}{
		{"tigris.dev domain", "https://fly.storage.tigris.dev", true},
		{"storage.dev domain", "https://t3.storage.dev", true},
		{"mixed-case tigris host", "https://T3.Storage.Dev", true},
		{"localhost is not Tigris", "http://localhost:8080", false},
		{"localhost no port is not Tigris", "http://localhost", false},
		{"third-party s3", "https://s3.amazonaws.com", false},
		{"minio", "http://minio.internal:9000", false},
		{"not a suffix match", "https://nottrigris.dev", false},
		{"lookalike host", "https://evil.tigris.dev.attacker.com", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsTigrisEndpoint(tt.endpoint); got != tt.want {
				t.Errorf("IsTigrisEndpoint(%q) = %v, want %v", tt.endpoint, got, tt.want)
			}
		})
	}
}

// The transparent-mode allowlist admits Tigris domains and localhost (any
// case) for local testing, and nothing else.
func TestIsTransparentEndpoint(t *testing.T) {
	tests := []struct {
		endpoint string
		want     bool
	}{
		{"https://t3.storage.dev", true},
		{"http://localhost:8080", true},
		{"http://Localhost", true},
		{"http://LOCALHOST:9000", true},
		{"http://minio.internal:9000", false},
		{"https://s3.amazonaws.com", false},
	}
	for _, tt := range tests {
		if got := IsTransparentEndpoint(tt.endpoint); got != tt.want {
			t.Errorf("IsTransparentEndpoint(%q) = %v, want %v", tt.endpoint, got, tt.want)
		}
	}
}

// Signing mode re-signs with standard SigV4 and works against any S3-compatible
// service, so the Tigris endpoint allowlist must not be enforced there.
func TestLoad_SigningModeAllowsNonTigrisEndpoint(t *testing.T) {
	content := `
upstream:
  transparent_proxy: false
  endpoint: "https://s3.amazonaws.com"
`
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() should allow a non-Tigris endpoint in signing mode, got error: %v", err)
	}
	if cfg.Upstream.IsTransparentProxy() {
		t.Error("expected signing mode (transparent proxy disabled)")
	}
	if cfg.Upstream.Endpoint != "https://s3.amazonaws.com" {
		t.Errorf("Upstream.Endpoint = %q, want https://s3.amazonaws.com", cfg.Upstream.Endpoint)
	}
}

// Transparent proxy mode still requires a Tigris endpoint, since the
// X-Tigris-Proxy-* identity headers are only meaningful to Tigris.
func TestLoad_TransparentModeRejectsNonTigrisEndpoint(t *testing.T) {
	content := `
upstream:
  transparent_proxy: true
  endpoint: "https://s3.amazonaws.com"
`
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	if _, err := Load(tmpFile); err == nil {
		t.Error("Load() should reject a non-Tigris endpoint in transparent proxy mode")
	}
}

// Even in signing mode a hostless/malformed endpoint must fail at startup rather
// than passing and breaking every proxied request when the upstream URL is built.
func TestLoad_SigningModeRejectsHostlessEndpoint(t *testing.T) {
	content := `
upstream:
  transparent_proxy: false
  endpoint: "s3.amazonaws.com"
`
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	if _, err := Load(tmpFile); err == nil {
		t.Error("Load() should reject a hostless endpoint (no scheme/host) even in signing mode")
	}
}

func TestCacheDefaultValues(t *testing.T) {
	cfg := NewDefault()

	// Verify cache is enabled by default
	if !cfg.Cache.IsEnabled() {
		t.Error("Cache.IsEnabled() = false, want true (enabled by default)")
	}

	// Verify default disk path
	if cfg.Cache.DiskPath != DefaultCacheDiskPath {
		t.Errorf("Cache.DiskPath = %q, want %q", cfg.Cache.DiskPath, DefaultCacheDiskPath)
	}

	// Verify default cluster and gRPC addresses
	if cfg.Cache.ClusterAddr != DefaultCacheClusterAddr {
		t.Errorf("Cache.ClusterAddr = %q, want %q", cfg.Cache.ClusterAddr, DefaultCacheClusterAddr)
	}
	if cfg.Cache.GRPCAddr != DefaultCacheGRPCAddr {
		t.Errorf("Cache.GRPCAddr = %q, want %q", cfg.Cache.GRPCAddr, DefaultCacheGRPCAddr)
	}

	// Verify gRPC auth is enabled by default
	if !cfg.Cache.IsGRPCAuthEnabled() {
		t.Error("Cache.IsGRPCAuthEnabled() = false, want true (enabled by default)")
	}

	// Verify storage tuning defaults (sourced from ocache)
	if cfg.Cache.DeleteBatchSize != DefaultCacheDeleteBatchSize {
		t.Errorf("Cache.DeleteBatchSize = %d, want %d", cfg.Cache.DeleteBatchSize, DefaultCacheDeleteBatchSize)
	}
	if cfg.Cache.RecoveryWorkers != DefaultCacheRecoveryWorkers {
		t.Errorf("Cache.RecoveryWorkers = %d, want %d", cfg.Cache.RecoveryWorkers, DefaultCacheRecoveryWorkers)
	}
}

func TestGRPCAuth_DisabledByYAML(t *testing.T) {
	content := `
cache:
  grpc_auth: false
`
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.Cache.IsGRPCAuthEnabled() {
		t.Error("IsGRPCAuthEnabled() = true, want false")
	}
}

func TestGRPCAuth_DisabledByEnv(t *testing.T) {
	t.Setenv("TAG_CACHE_GRPC_AUTH", "false")

	cfg := NewDefault()
	if cfg.Cache.IsGRPCAuthEnabled() {
		t.Error("IsGRPCAuthEnabled() = true, want false (disabled by env)")
	}
}

func TestGRPCAuth_EnabledByEnv(t *testing.T) {
	t.Setenv("TAG_CACHE_GRPC_AUTH", "true")

	cfg := NewDefault()
	if !cfg.Cache.IsGRPCAuthEnabled() {
		t.Error("IsGRPCAuthEnabled() = false, want true (enabled by env)")
	}
}

func TestGRPCAuth_UnrecognizedValueKeepsEnabled(t *testing.T) {
	// Unrecognized values like "True", "yes", "TRUE" must not silently disable auth
	for _, val := range []string{"True", "TRUE", "yes", "enabled", "typo"} {
		t.Run(val, func(t *testing.T) {
			t.Setenv("TAG_CACHE_GRPC_AUTH", val)
			cfg := NewDefault()
			if !cfg.Cache.IsGRPCAuthEnabled() {
				t.Errorf("IsGRPCAuthEnabled() = false with TAG_CACHE_GRPC_AUTH=%q, want true (only 'false'/'0' should disable)", val)
			}
		})
	}
}

func TestHTTPPort_OverrideByEnv(t *testing.T) {
	t.Setenv("TAG_HTTP_PORT", "9999")
	cfg := NewDefault()
	if cfg.Server.HTTPPort != 9999 {
		t.Errorf("Server.HTTPPort = %d, want 9999", cfg.Server.HTTPPort)
	}
}

func TestTLSEnabled(t *testing.T) {
	tests := []struct {
		name     string
		cert     string
		key      string
		expected bool
	}{
		{"both set", "/path/cert.pem", "/path/key.pem", true},
		{"neither set", "", "", false},
		{"only cert", "/path/cert.pem", "", false},
		{"only key", "", "/path/key.pem", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := ServerConfig{TLSCertFile: tt.cert, TLSKeyFile: tt.key}
			if got := s.TLSEnabled(); got != tt.expected {
				t.Errorf("TLSEnabled() = %v, want %v", got, tt.expected)
			}
		})
	}
}

func TestTLS_FromYAML(t *testing.T) {
	content := `
server:
  tls_cert_file: "/etc/tag/tls/cert.pem"
  tls_key_file: "/etc/tag/tls/key.pem"
`
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.Server.TLSCertFile != "/etc/tag/tls/cert.pem" {
		t.Errorf("TLSCertFile = %q, want /etc/tag/tls/cert.pem", cfg.Server.TLSCertFile)
	}
	if cfg.Server.TLSKeyFile != "/etc/tag/tls/key.pem" {
		t.Errorf("TLSKeyFile = %q, want /etc/tag/tls/key.pem", cfg.Server.TLSKeyFile)
	}
	if !cfg.Server.TLSEnabled() {
		t.Error("TLSEnabled() = false, want true")
	}
}

func TestTLS_FromEnv(t *testing.T) {
	t.Setenv("TAG_TLS_CERT_FILE", "/env/cert.pem")
	t.Setenv("TAG_TLS_KEY_FILE", "/env/key.pem")

	cfg := NewDefault()
	if cfg.Server.TLSCertFile != "/env/cert.pem" {
		t.Errorf("TLSCertFile = %q, want /env/cert.pem", cfg.Server.TLSCertFile)
	}
	if cfg.Server.TLSKeyFile != "/env/key.pem" {
		t.Errorf("TLSKeyFile = %q, want /env/key.pem", cfg.Server.TLSKeyFile)
	}
}

func TestTLS_EnvOverridesFile(t *testing.T) {
	content := `
server:
  tls_cert_file: "/file/cert.pem"
  tls_key_file: "/file/key.pem"
`
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	t.Setenv("TAG_TLS_CERT_FILE", "/env/cert.pem")
	t.Setenv("TAG_TLS_KEY_FILE", "/env/key.pem")

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.Server.TLSCertFile != "/env/cert.pem" {
		t.Errorf("TLSCertFile = %q, want /env/cert.pem (env override)", cfg.Server.TLSCertFile)
	}
	if cfg.Server.TLSKeyFile != "/env/key.pem" {
		t.Errorf("TLSKeyFile = %q, want /env/key.pem (env override)", cfg.Server.TLSKeyFile)
	}
}

func TestTLS_ValidationOnlyCert(t *testing.T) {
	content := `
server:
  tls_cert_file: "/path/cert.pem"
`
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	_, err := Load(tmpFile)
	if err == nil {
		t.Error("Load() should return error when only tls_cert_file is set")
	}
}

func TestTLS_ValidationOnlyKey(t *testing.T) {
	content := `
server:
  tls_key_file: "/path/key.pem"
`
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	_, err := Load(tmpFile)
	if err == nil {
		t.Error("Load() should return error when only tls_key_file is set")
	}
}

func TestTLS_DisabledByDefault(t *testing.T) {
	cfg := NewDefault()
	if cfg.Server.TLSEnabled() {
		t.Error("TLSEnabled() = true, want false (disabled by default)")
	}
}

// A stray leading/trailing space in a numeric env override must be tolerated (trimmed), not
// silently discarded — the exact failure that made a "4 GiB" populate-budget override fall back
// to the 1 GiB default in a benchmark run.
func TestLoad_MaxPopulateMemoryOverrideTrimsWhitespace(t *testing.T) {
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte("cache:\n  enabled: true\n"), 0o644); err != nil {
		t.Fatalf("write temp config: %v", err)
	}
	t.Setenv("TAG_CACHE_MAX_POPULATE_MEMORY", "  4294967296 ") // leading + trailing space

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cache.MaxPopulateMemoryBytes != 4294967296 {
		t.Errorf("MaxPopulateMemoryBytes = %d, want 4294967296 (whitespace-padded override must apply)", cfg.Cache.MaxPopulateMemoryBytes)
	}
}

// A genuinely malformed numeric override falls back to the default (does not crash, does not
// zero the value) — and Load still succeeds.
func TestLoad_MaxPopulateMemoryMalformedFallsBackToDefault(t *testing.T) {
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte("cache:\n  enabled: true\n"), 0o644); err != nil {
		t.Fatalf("write temp config: %v", err)
	}
	t.Setenv("TAG_CACHE_MAX_POPULATE_MEMORY", "4GB") // not a plain byte count

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cache.MaxPopulateMemoryBytes != DefaultCacheMaxPopulateMemoryBytes {
		t.Errorf("MaxPopulateMemoryBytes = %d, want default %d (malformed override must not apply)",
			cfg.Cache.MaxPopulateMemoryBytes, DefaultCacheMaxPopulateMemoryBytes)
	}
}

// The negative-disables contract survives trimming: "-1" (padded) still disables the budget.
func TestLoad_MaxPopulateMemoryNegativeDisables(t *testing.T) {
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte("cache:\n  enabled: true\n"), 0o644); err != nil {
		t.Fatalf("write temp config: %v", err)
	}
	t.Setenv("TAG_CACHE_MAX_POPULATE_MEMORY", " -1 ")

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cache.MaxPopulateMemoryBytes != -1 {
		t.Errorf("MaxPopulateMemoryBytes = %d, want -1 (negative disables, even whitespace-padded)", cfg.Cache.MaxPopulateMemoryBytes)
	}
}

// TestCompactionBPS_OverrideByEnv verifies TAG_CACHE_COMPACTION_BPS plumbs the
// compaction source-read budget into the cache config, and that non-positive or
// garbage values leave it unset (unthrottled, matching ocache's 0-disables
// convention).
func TestCompactionBPS_OverrideByEnv(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml int64 // value already set (as if from YAML) before the env override
		env  string
		want int64
	}{
		{"positive value enables throttle", 0, "16777216", 16777216},
		{"positive value overrides yaml", 1000, "16777216", 16777216},
		{"explicit zero disables a yaml throttle", 1000, "0", 0},
		{"whitespace-padded value accepted", 0, " 16777216 ", 16777216},
		{"negative ignored, yaml kept", 1000, "-1", 1000},
		{"garbage ignored, yaml kept", 1000, "fast", 1000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TAG_CACHE_COMPACTION_BPS", tc.env)
			cfg := NewDefault()
			cfg.Cache.CompactionBytesPerSecond = tc.yaml
			applyEnvOverrides(cfg)
			if cfg.Cache.CompactionBytesPerSecond != tc.want {
				t.Errorf("Cache.CompactionBytesPerSecond = %d, want %d", cfg.Cache.CompactionBytesPerSecond, tc.want)
			}
		})
	}
}

// TestParquetOptimization_OverrideByEnv verifies TAG_CACHE_PARQUET_OPTIMIZATION
// plumbs the parquet footer prefetch into the cache config. The optimization is
// speculative work, so an unrecognized value must leave it off rather than
// guessing the operator meant to enable it.
func TestParquetOptimization_OverrideByEnv(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml bool // value already set (as if from YAML) before the env override
		env  string
		want bool
	}{
		{"true enables", false, "true", true},
		{"one enables", false, "1", true},
		{"mixed case accepted", false, "True", true},
		{"whitespace-padded value accepted", false, " true ", true},
		{"false disables a yaml enable", true, "false", false},
		{"garbage disables rather than guessing", true, "yes-please", false},
		{"unset leaves yaml alone", true, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TAG_CACHE_PARQUET_OPTIMIZATION", tc.env)
			cfg := NewDefault()
			cfg.Cache.ParquetOptimization = tc.yaml
			applyEnvOverrides(cfg)
			if cfg.Cache.ParquetOptimization != tc.want {
				t.Errorf("Cache.ParquetOptimization = %v, want %v", cfg.Cache.ParquetOptimization, tc.want)
			}
		})
	}
}

// TestMetaOnWrite_OverrideByEnv verifies TAG_CACHE_META_ON_WRITE plumbs metadata
// caching on write into the cache config. It changes what a read-after-write sees,
// so an unrecognized value must leave it off rather than guessing.
func TestMetaOnWrite_OverrideByEnv(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml bool
		env  string
		want bool
	}{
		{"true enables", false, "true", true},
		{"one enables", false, "1", true},
		{"mixed case accepted", false, "True", true},
		{"false disables a yaml enable", true, "false", false},
		{"garbage disables rather than guessing", true, "maybe", false},
		{"unset leaves yaml alone", true, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TAG_CACHE_META_ON_WRITE", tc.env)
			cfg := NewDefault()
			cfg.Cache.MetaOnWrite = tc.yaml
			applyEnvOverrides(cfg)
			if cfg.Cache.MetaOnWrite != tc.want {
				t.Errorf("Cache.MetaOnWrite = %v, want %v", cfg.Cache.MetaOnWrite, tc.want)
			}
		})
	}
}

// The documented contract for both knobs: 0/unset uses the default, a NEGATIVE
// value disables — the env path must honor it like the yaml path does.
func TestLoad_NegativeEnvDisablesLimits(t *testing.T) {
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte("cache:\n  enabled: true\n"), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}
	t.Setenv("TAG_MAX_INFLIGHT_REQUESTS", "-1")
	t.Setenv("TAG_CACHE_MAX_CONCURRENT_WRITES", "-1")
	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Server.MaxInflightRequests != -1 {
		t.Errorf("MaxInflightRequests = %d, want -1 (disabled)", cfg.Server.MaxInflightRequests)
	}
	if cfg.Cache.MaxConcurrentWrites != -1 {
		t.Errorf("MaxConcurrentWrites = %d, want -1 (disabled)", cfg.Cache.MaxConcurrentWrites)
	}
}

// TestMaxUpstreamReads_OverrideByEnv pins the 0/unset = default, negative =
// disabled contract of TAG_MAX_UPSTREAM_READS, matching the yaml field.
func TestMaxUpstreamReads_OverrideByEnv(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml int
		env  string
		want int
	}{
		{"unset uses default", 0, "", DefaultServerMaxUpstreamReads},
		{"positive overrides default", 0, "64", 64},
		{"positive overrides yaml", 128, "32", 32},
		{"negative disables", 0, "-1", -1},
		{"zero keeps yaml", 128, "0", 128},
		{"garbage keeps yaml", 128, "lots", 128},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tmpFile := filepath.Join(t.TempDir(), "config.yaml")
			body := "cache:\n  enabled: true\n"
			if tc.yaml != 0 {
				body += fmt.Sprintf("server:\n  max_upstream_reads: %d\n", tc.yaml)
			}
			if err := os.WriteFile(tmpFile, []byte(body), 0o644); err != nil {
				t.Fatalf("write config: %v", err)
			}
			t.Setenv("TAG_MAX_UPSTREAM_READS", tc.env)
			cfg, err := Load(tmpFile)
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if cfg.Server.MaxUpstreamReads != tc.want {
				t.Errorf("MaxUpstreamReads = %d, want %d", cfg.Server.MaxUpstreamReads, tc.want)
			}
		})
	}
}

func TestLoad_LegacyCoordinationOverrideByEnv(t *testing.T) {
	cases := []struct {
		name       string
		yaml       string
		env        string
		wantLegacy bool
	}{
		// Legacy coordination is the default: unset yaml + unset env = legacy.
		{"default legacy", "cache:\n  enabled: true\n", "", true},
		{"yaml selects cas", "cache:\n  enabled: true\n  legacy_coordination: false\n", "", false},
		{"env selects cas", "cache:\n  enabled: true\n", "false", false},
		{"env 0 selects cas", "cache:\n  enabled: true\n", "0", false},
		{"env re-enables legacy over yaml", "cache:\n  enabled: true\n  legacy_coordination: false\n", "true", true},
		// Fail-safe: anything but an explicit "false"/"0" keeps legacy —
		// a typo must never flip a fleet onto the CAS coordinator.
		{"unrecognized env keeps legacy", "cache:\n  enabled: true\n", "no", true},
		{"unrecognized env overrides cas yaml", "cache:\n  enabled: true\n  legacy_coordination: false\n", "False ", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmpFile := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(tmpFile, []byte(tc.yaml), 0o644); err != nil {
				t.Fatalf("Failed to create temp file: %v", err)
			}
			if tc.env != "" {
				t.Setenv("TAG_CACHE_LEGACY_COORDINATION", tc.env)
			}
			cfg, err := Load(tmpFile)
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if cfg.Cache.IsLegacyCoordination() != tc.wantLegacy {
				t.Errorf("IsLegacyCoordination = %v, want %v", cfg.Cache.IsLegacyCoordination(), tc.wantLegacy)
			}
		})
	}
}

func TestLoad_PopulateShedRejectDefaultAndEnv(t *testing.T) {
	content := "cache:\n  enabled: true\n"
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cache.PopulateShedReject {
		t.Error("Cache.PopulateShedReject = true by default, want false (shed places upstream)")
	}

	t.Setenv("TAG_CACHE_POPULATE_SHED_REJECT", "true")
	if cfg, err = Load(tmpFile); err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if !cfg.Cache.PopulateShedReject {
		t.Error("Cache.PopulateShedReject = false with env true")
	}

	// The environment overrides YAML in both directions.
	yes := "cache:\n  enabled: true\n  populate_shed_reject: true\n"
	if err := os.WriteFile(tmpFile, []byte(yes), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TAG_CACHE_POPULATE_SHED_REJECT", "false")
	if cfg, err = Load(tmpFile); err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cache.PopulateShedReject {
		t.Error("Cache.PopulateShedReject = true with env false over YAML true")
	}
	t.Setenv("TAG_CACHE_POPULATE_SHED_REJECT", "")
	if cfg, err = Load(tmpFile); err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if !cfg.Cache.PopulateShedReject {
		t.Error("Cache.PopulateShedReject = false from YAML true")
	}
}

func TestLoad_PopulateShedDiskRatioDefaultAndEnv(t *testing.T) {
	content := "cache:\n  enabled: true\n"
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(content), 0o644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cache.PopulateShedDiskRatio != DefaultCachePopulateShedDiskRatio {
		t.Errorf("Cache.PopulateShedDiskRatio = %v, want default %v", cfg.Cache.PopulateShedDiskRatio, DefaultCachePopulateShedDiskRatio)
	}

	t.Setenv("TAG_CACHE_POPULATE_SHED_DISK_RATIO", "1.2")
	cfg, err = Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cache.PopulateShedDiskRatio != 1.2 {
		t.Errorf("Cache.PopulateShedDiskRatio = %v, want 1.2 from env", cfg.Cache.PopulateShedDiskRatio)
	}

	// Zero from the environment keeps the default rather than disabling the guard.
	t.Setenv("TAG_CACHE_POPULATE_SHED_DISK_RATIO", "0")
	cfg, err = Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cache.PopulateShedDiskRatio != DefaultCachePopulateShedDiskRatio {
		t.Errorf("Cache.PopulateShedDiskRatio = %v after env 0, want default %v", cfg.Cache.PopulateShedDiskRatio, DefaultCachePopulateShedDiskRatio)
	}

	// Non-finite values from the environment or YAML keep the default: NaN
	// would make the comparison silently false, +Inf would never trigger.
	for _, bad := range []string{"NaN", "+Inf", "-Inf"} {
		t.Setenv("TAG_CACHE_POPULATE_SHED_DISK_RATIO", bad)
		cfg, err = Load(tmpFile)
		if err != nil {
			t.Fatalf("Load() error = %v", err)
		}
		if cfg.Cache.PopulateShedDiskRatio != DefaultCachePopulateShedDiskRatio {
			t.Errorf("Cache.PopulateShedDiskRatio = %v after env %q, want default", cfg.Cache.PopulateShedDiskRatio, bad)
		}
	}
	t.Setenv("TAG_CACHE_POPULATE_SHED_DISK_RATIO", "")
	infFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(infFile, []byte("cache:\n  enabled: true\n  populate_shed_disk_ratio: .inf\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err = Load(infFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cache.PopulateShedDiskRatio != DefaultCachePopulateShedDiskRatio {
		t.Errorf("Cache.PopulateShedDiskRatio = %v from YAML .inf, want default", cfg.Cache.PopulateShedDiskRatio)
	}

	// Negative disables shedding and must survive default application.
	t.Setenv("TAG_CACHE_POPULATE_SHED_DISK_RATIO", "-1")
	cfg, err = Load(tmpFile)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Cache.PopulateShedDiskRatio != -1 {
		t.Errorf("Cache.PopulateShedDiskRatio = %v, want -1 (disabled)", cfg.Cache.PopulateShedDiskRatio)
	}
}

func TestProxyProtocolVersion(t *testing.T) {
	load := func(t *testing.T, yaml string) (*Config, error) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte(yaml), 0o644); err != nil {
			t.Fatal(err)
		}
		return Load(path)
	}

	t.Run("defaults to 1", func(t *testing.T) {
		cfg, err := load(t, "upstream:\n  endpoint: https://t3.storage.dev\n")
		if err != nil {
			t.Fatalf("Load() error = %v", err)
		}
		if cfg.Upstream.ProxyProtocol() != 1 {
			t.Errorf("ProxyProtocol() = %d, want 1", cfg.Upstream.ProxyProtocol())
		}
	})

	t.Run("2 from the file", func(t *testing.T) {
		cfg, err := load(t, "upstream:\n  endpoint: https://t3.storage.dev\n  proxy_protocol_version: 2\n")
		if err != nil {
			t.Fatalf("Load() error = %v", err)
		}
		if cfg.Upstream.ProxyProtocol() != 2 {
			t.Errorf("ProxyProtocol() = %d, want 2", cfg.Upstream.ProxyProtocol())
		}
	})

	t.Run("2 from the environment", func(t *testing.T) {
		t.Setenv("TAG_PROXY_PROTOCOL_VERSION", "2")
		cfg, err := load(t, "upstream:\n  endpoint: https://t3.storage.dev\n")
		if err != nil {
			t.Fatalf("Load() error = %v", err)
		}
		if cfg.Upstream.ProxyProtocol() != 2 {
			t.Errorf("ProxyProtocol() = %d, want 2", cfg.Upstream.ProxyProtocol())
		}
	})

	for name, yaml := range map[string]string{
		"an unknown version": "upstream:\n  endpoint: https://t3.storage.dev\n  proxy_protocol_version: 3\n",
		"a negative version": "upstream:\n  endpoint: https://t3.storage.dev\n  proxy_protocol_version: -1\n",
		"an explicit zero":   "upstream:\n  endpoint: https://t3.storage.dev\n  proxy_protocol_version: 0\n",
	} {
		t.Run(name+" is refused", func(t *testing.T) {
			if _, err := load(t, yaml); err == nil {
				t.Error("Load() accepted the version")
			}
		})
	}

	t.Run("zero from the environment is refused instead of overriding the file with 1", func(t *testing.T) {
		t.Setenv("TAG_PROXY_PROTOCOL_VERSION", "0")
		if _, err := load(t, "upstream:\n  endpoint: https://t3.storage.dev\n  proxy_protocol_version: 2\n"); err == nil {
			t.Error("Load() accepted the version")
		}
	})

	t.Run("1 from the environment overrides 2 from the file", func(t *testing.T) {
		t.Setenv("TAG_PROXY_PROTOCOL_VERSION", "1")
		cfg, err := load(t, "upstream:\n  endpoint: https://t3.storage.dev\n  proxy_protocol_version: 2\n")
		if err != nil {
			t.Fatalf("Load() error = %v", err)
		}
		if cfg.Upstream.ProxyProtocol() != 1 {
			t.Errorf("ProxyProtocol() = %d, want 1", cfg.Upstream.ProxyProtocol())
		}
	})

	t.Run("a malformed environment value is refused", func(t *testing.T) {
		t.Setenv("TAG_PROXY_PROTOCOL_VERSION", "two")
		if _, err := load(t, "upstream:\n  endpoint: https://t3.storage.dev\n"); err == nil {
			t.Error("Load() accepted the version")
		}
	})
}

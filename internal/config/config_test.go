package config_test

import (
	"bufio"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/awu123-create/ferry/internal/config"
)

func TestLoadServerConfig_Defaults(t *testing.T) {
	cfg, err := config.LoadServerConfig()
	if err != nil {
		t.Fatalf("LoadServerConfig returned unexpected error: %v", err)
	}
	if cfg.HTTPAddr != ":8080" || cfg.MetricsAddr != ":2112" {
		t.Fatalf("unexpected default addrs: http=%q metrics=%q", cfg.HTTPAddr, cfg.MetricsAddr)
	}
	if cfg.DefaultMaxAttempts != 6 {
		t.Fatalf("expected default max attempts = 6, got %d", cfg.DefaultMaxAttempts)
	}
	if cfg.DefaultTaskWindow != 2*time.Hour {
		t.Fatalf("expected default task window = 2h, got %v", cfg.DefaultTaskWindow)
	}
	if cfg.OutboxBatchSize != 100 || cfg.OutboxPollInterval != 500*time.Millisecond || cfg.OutboxBatchTimeout != 5*time.Second {
		t.Fatalf("unexpected outbox defaults: %+v", cfg)
	}
	if cfg.DelayedPollInterval != 100*time.Millisecond || cfg.DelayedBatchSize != 100 || cfg.DelayedLeaseTTL != 30*time.Second {
		t.Fatalf("unexpected delayed forwarder defaults: %+v", cfg)
	}
	if cfg.SchedulerErrorBackoffCap != 5*time.Second {
		t.Fatalf("expected SchedulerErrorBackoffCap = 5s, got %v", cfg.SchedulerErrorBackoffCap)
	}
	if cfg.ReconcileInterval != 60*time.Second {
		t.Fatalf("expected ReconcileInterval = 60s, got %v", cfg.ReconcileInterval)
	}
	if cfg.ReconcileGrace != 60*time.Second {
		t.Fatalf("expected ReconcileGrace = 60s, got %v", cfg.ReconcileGrace)
	}
	if cfg.ReconcileBatchSize != 500 {
		t.Fatalf("expected ReconcileBatchSize = 500, got %d", cfg.ReconcileBatchSize)
	}
	if cfg.KafkaDeliveryTimeout != 10*time.Second {
		t.Fatalf("expected KafkaDeliveryTimeout = 10s, got %v", cfg.KafkaDeliveryTimeout)
	}
}

func TestLoadServerConfig_KafkaDeliveryTimeoutOverridesAndValidation(t *testing.T) {
	t.Run("valid_override_above_batch_timeout", func(t *testing.T) {
		t.Setenv("FERRY_OUTBOX_BATCH_TIMEOUT", "10s")
		t.Setenv("FERRY_KAFKA_DELIVERY_TIMEOUT", "15s")

		cfg, err := config.LoadServerConfig()
		if err != nil {
			t.Fatalf("LoadServerConfig returned unexpected error: %v", err)
		}
		if cfg.KafkaDeliveryTimeout != 15*time.Second {
			t.Fatalf("expected KafkaDeliveryTimeout = 15s, got %v", cfg.KafkaDeliveryTimeout)
		}
	})

	t.Run("valid_equal_to_batch_timeout", func(t *testing.T) {
		t.Setenv("FERRY_OUTBOX_BATCH_TIMEOUT", "8s")
		t.Setenv("FERRY_KAFKA_DELIVERY_TIMEOUT", "8s")

		cfg, err := config.LoadServerConfig()
		if err != nil {
			t.Fatalf("LoadServerConfig returned unexpected error: %v", err)
		}
		if cfg.KafkaDeliveryTimeout != 8*time.Second {
			t.Fatalf("expected KafkaDeliveryTimeout = 8s, got %v", cfg.KafkaDeliveryTimeout)
		}
	})

	invalidCases := []struct {
		name         string
		batchTimeout string
		delivery     string
	}{
		{name: "zero_delivery_timeout", delivery: "0s"},
		{name: "negative_delivery_timeout", delivery: "-2s"},
		{name: "invalid_delivery_timeout", delivery: "oops"},
		{name: "shorter_than_default_batch_timeout", delivery: "4s"},
		{name: "default_shorter_than_raised_batch_timeout", batchTimeout: "12s"},
		{name: "explicit_shorter_than_batch_timeout", batchTimeout: "10s", delivery: "9s"},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.batchTimeout != "" {
				t.Setenv("FERRY_OUTBOX_BATCH_TIMEOUT", tc.batchTimeout)
			}
			if tc.delivery != "" {
				t.Setenv("FERRY_KAFKA_DELIVERY_TIMEOUT", tc.delivery)
			}
			if _, err := config.LoadServerConfig(); err == nil {
				t.Fatalf("expected validation error for batch=%q delivery=%q", tc.batchTimeout, tc.delivery)
			}
		})
	}
}

func TestLoadServerConfig_DelayedOverridesAndValidationErrors(t *testing.T) {
	t.Run("valid_overrides", func(t *testing.T) {
		t.Setenv("FERRY_DELAYED_POLL_INTERVAL", "50ms")
		t.Setenv("FERRY_DELAYED_BATCH_SIZE", "250")
		t.Setenv("FERRY_DELAYED_LEASE_TTL", "15s")
		t.Setenv("FERRY_SCHEDULER_ERROR_BACKOFF_CAP", "3s")

		cfg, err := config.LoadServerConfig()
		if err != nil {
			t.Fatalf("LoadServerConfig returned unexpected error: %v", err)
		}
		if cfg.DelayedPollInterval != 50*time.Millisecond ||
			cfg.DelayedBatchSize != 250 ||
			cfg.DelayedLeaseTTL != 15*time.Second ||
			cfg.SchedulerErrorBackoffCap != 3*time.Second {
			t.Fatalf("unexpected delayed config overrides: %+v", cfg)
		}
	})

	invalidCases := []struct {
		name string
		env  string
		val  string
	}{
		{name: "zero_delayed_poll_interval", env: "FERRY_DELAYED_POLL_INTERVAL", val: "0s"},
		{name: "bad_delayed_poll_interval", env: "FERRY_DELAYED_POLL_INTERVAL", val: "oops"},
		{name: "zero_delayed_batch_size", env: "FERRY_DELAYED_BATCH_SIZE", val: "0"},
		{name: "negative_delayed_lease_ttl", env: "FERRY_DELAYED_LEASE_TTL", val: "-1s"},
		{name: "zero_scheduler_backoff_cap", env: "FERRY_SCHEDULER_ERROR_BACKOFF_CAP", val: "0s"},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.env, tc.val)
			if _, err := config.LoadServerConfig(); err == nil {
				t.Fatalf("expected error for %s=%q", tc.env, tc.val)
			}
		})
	}
}

func TestLoadServerConfig_ValidationErrors(t *testing.T) {
	t.Run("invalid_max_attempts", func(t *testing.T) {
		t.Setenv("FERRY_DEFAULT_MAX_ATTEMPTS", "25")
		if _, err := config.LoadServerConfig(); err == nil {
			t.Fatal("expected error for FERRY_DEFAULT_MAX_ATTEMPTS=25")
		}
	})

	t.Run("invalid_duration", func(t *testing.T) {
		t.Setenv("FERRY_OUTBOX_POLL_INTERVAL", "not-a-duration")
		if _, err := config.LoadServerConfig(); err == nil {
			t.Fatal("expected error for invalid FERRY_OUTBOX_POLL_INTERVAL")
		}
	})

	t.Run("empty_kafka_brokers", func(t *testing.T) {
		t.Setenv("FERRY_KAFKA_BROKERS", " , ")
		if _, err := config.LoadServerConfig(); err == nil {
			t.Fatal("expected error for empty FERRY_KAFKA_BROKERS")
		}
	})
}

func TestLoadWorkerConfig_DefaultsAndOverrides(t *testing.T) {
	t.Setenv("FERRY_WORKER_CONCURRENCY", "16")
	t.Setenv("FERRY_SHUTDOWN_DRAIN_TIMEOUT", "10s")

	cfg, err := config.LoadWorkerConfig()
	if err != nil {
		t.Fatalf("LoadWorkerConfig returned unexpected error: %v", err)
	}
	if cfg.WorkerConcurrency != 16 {
		t.Fatalf("expected WorkerConcurrency=16, got %d", cfg.WorkerConcurrency)
	}
	if cfg.ShutdownDrainTimeout != 10*time.Second {
		t.Fatalf("expected ShutdownDrainTimeout=10s, got %v", cfg.ShutdownDrainTimeout)
	}
	if cfg.MaxResponseSnippetBytes != 1024 {
		t.Fatalf("expected MaxResponseSnippetBytes=1024, got %d", cfg.MaxResponseSnippetBytes)
	}
	if cfg.ExecutionLockFallbackDelay != 5*time.Second {
		t.Fatalf("expected default ExecutionLockFallbackDelay=5s, got %v", cfg.ExecutionLockFallbackDelay)
	}

	t.Setenv("FERRY_EXECUTION_LOCK_FALLBACK_DELAY", "2s")
	overridden, err := config.LoadWorkerConfig()
	if err != nil {
		t.Fatalf("LoadWorkerConfig override returned unexpected error: %v", err)
	}
	if overridden.ExecutionLockFallbackDelay != 2*time.Second {
		t.Fatalf("expected overridden ExecutionLockFallbackDelay=2s, got %v", overridden.ExecutionLockFallbackDelay)
	}
}

func TestLoadWorkerConfig_ValidationErrors(t *testing.T) {
	t.Run("zero_concurrency", func(t *testing.T) {
		t.Setenv("FERRY_WORKER_CONCURRENCY", "0")
		if _, err := config.LoadWorkerConfig(); err == nil {
			t.Fatal("expected error for FERRY_WORKER_CONCURRENCY=0")
		}
	})
	t.Run("zero_lock_fallback_delay", func(t *testing.T) {
		t.Setenv("FERRY_EXECUTION_LOCK_FALLBACK_DELAY", "0s")
		if _, err := config.LoadWorkerConfig(); err == nil {
			t.Fatal("expected error for FERRY_EXECUTION_LOCK_FALLBACK_DELAY=0s")
		}
	})
}

func TestLoadReceiverConfig_OverridesAndValidation(t *testing.T) {
	t.Setenv("FERRY_RECEIVER_DEFAULT_STATUS", "400")
	t.Setenv("FERRY_RECEIVER_DEFAULT_DELAY", "50ms")

	cfg, err := config.LoadReceiverConfig()
	if err != nil {
		t.Fatalf("LoadReceiverConfig returned unexpected error: %v", err)
	}
	if cfg.DefaultStatus != 400 || cfg.DefaultDelay != 50*time.Millisecond {
		t.Fatalf("unexpected receiver config: %+v", cfg)
	}

	t.Setenv("FERRY_RECEIVER_DEFAULT_STATUS", "999")
	if _, err := config.LoadReceiverConfig(); err == nil {
		t.Fatal("expected error for invalid FERRY_RECEIVER_DEFAULT_STATUS")
	}
}

func TestLoadServerConfig_ReconcileOverridesAndValidationErrors(t *testing.T) {
	t.Run("valid_overrides", func(t *testing.T) {
		t.Setenv("FERRY_RECONCILE_INTERVAL", "30s")
		t.Setenv("FERRY_RECONCILE_GRACE", "45s")
		t.Setenv("FERRY_RECONCILE_BATCH_SIZE", "200")

		cfg, err := config.LoadServerConfig()
		if err != nil {
			t.Fatalf("LoadServerConfig returned unexpected error: %v", err)
		}
		if cfg.ReconcileInterval != 30*time.Second || cfg.ReconcileGrace != 45*time.Second || cfg.ReconcileBatchSize != 200 {
			t.Fatalf("unexpected reconcile config overrides: %+v", cfg)
		}
	})

	t.Run("valid_batch_size_bounds", func(t *testing.T) {
		t.Setenv("FERRY_RECONCILE_BATCH_SIZE", "1000")
		if _, err := config.LoadServerConfig(); err != nil {
			t.Fatalf("expected batch size 1000 accepted, got %v", err)
		}
	})

	invalidCases := []struct {
		name string
		env  string
		val  string
	}{
		{name: "zero_reconcile_interval", env: "FERRY_RECONCILE_INTERVAL", val: "0s"},
		{name: "negative_reconcile_interval", env: "FERRY_RECONCILE_INTERVAL", val: "-1s"},
		{name: "bad_reconcile_interval", env: "FERRY_RECONCILE_INTERVAL", val: "oops"},
		{name: "zero_reconcile_grace", env: "FERRY_RECONCILE_GRACE", val: "0s"},
		{name: "negative_reconcile_grace", env: "FERRY_RECONCILE_GRACE", val: "-2s"},
		{name: "bad_reconcile_grace", env: "FERRY_RECONCILE_GRACE", val: "soon"},
		{name: "zero_reconcile_batch_size", env: "FERRY_RECONCILE_BATCH_SIZE", val: "0"},
		{name: "negative_reconcile_batch_size", env: "FERRY_RECONCILE_BATCH_SIZE", val: "-5"},
		{name: "over_limit_reconcile_batch_size", env: "FERRY_RECONCILE_BATCH_SIZE", val: "1001"},
		{name: "bad_reconcile_batch_size", env: "FERRY_RECONCILE_BATCH_SIZE", val: "many"},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.env, tc.val)
			if _, err := config.LoadServerConfig(); err == nil {
				t.Fatalf("expected validation error for %s=%q", tc.env, tc.val)
			}
		})
	}
}

func TestEnvExample_MatchesConfigAndTestEnvKeys(t *testing.T) {
	expected := collectConfigEnvKeys(t, "config.go")
	for _, dir := range []string{
		filepath.Join("..", "..", "cmd"),
		filepath.Join("..", "..", "internal"),
		filepath.Join("..", "..", "tests"),
	} {
		for k := range collectTestEnvKeys(t, dir) {
			expected[k] = struct{}{}
		}
	}

	actual := parseEnvExampleKeys(t, filepath.Join("..", "..", ".env.example"))

	var missing, extra []string
	for k := range expected {
		if _, ok := actual[k]; !ok {
			missing = append(missing, k)
		}
	}
	for k := range actual {
		if _, ok := expected[k]; !ok {
			extra = append(extra, k)
		}
	}
	slices.Sort(missing)
	slices.Sort(extra)

	if len(missing) > 0 || len(extra) > 0 {
		t.Fatalf(".env.example drifted from code: missing=%v extra=%v", missing, extra)
	}
}

func collectConfigEnvKeys(t *testing.T, filename string) map[string]struct{} {
	t.Helper()

	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, filename, nil, 0)
	if err != nil {
		t.Fatalf("parse %s: %v", filename, err)
	}

	keys := make(map[string]struct{})
	ast.Inspect(file, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok || len(call.Args) == 0 {
			return true
		}
		if !isEnvLookupCall(call.Fun) {
			return true
		}
		lit, ok := call.Args[0].(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			return true
		}
		key, err := strconv.Unquote(lit.Value)
		if err != nil {
			t.Fatalf("%s: unquote %s: %v", filename, lit.Value, err)
		}
		if strings.HasPrefix(key, "FERRY_") {
			keys[key] = struct{}{}
		}
		return true
	})

	if len(keys) == 0 {
		t.Fatalf("expected non-empty FERRY_* keys parsed from %s", filename)
	}
	return keys
}

func isEnvLookupCall(fn ast.Expr) bool {
	switch f := fn.(type) {
	case *ast.Ident:
		return strings.HasPrefix(f.Name, "env")
	case *ast.SelectorExpr:
		pkg, ok := f.X.(*ast.Ident)
		return ok && pkg.Name == "os" && (f.Sel.Name == "Getenv" || f.Sel.Name == "LookupEnv")
	default:
		return false
	}
}

func collectTestEnvKeys(t *testing.T, root string) map[string]struct{} {
	t.Helper()

	keys := make(map[string]struct{})
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), "_test.go") {
			return nil
		}
		fset := token.NewFileSet()
		file, parseErr := parser.ParseFile(fset, path, nil, 0)
		if parseErr != nil {
			return parseErr
		}
		var firstErr error
		ast.Inspect(file, func(n ast.Node) bool {
			if firstErr != nil {
				return false
			}
			call, ok := n.(*ast.CallExpr)
			if !ok || len(call.Args) == 0 {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			pkg, ok := sel.X.(*ast.Ident)
			if !ok || pkg.Name != "os" || (sel.Sel.Name != "Getenv" && sel.Sel.Name != "LookupEnv") {
				return true
			}
			lit, ok := call.Args[0].(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING {
				return true
			}
			key, unquoteErr := strconv.Unquote(lit.Value)
			if unquoteErr != nil {
				firstErr = unquoteErr
				return false
			}
			if strings.HasPrefix(key, "FERRY_TEST_") {
				keys[key] = struct{}{}
			}
			return true
		})
		return firstErr
	})
	if err != nil {
		t.Fatalf("walk %s for FERRY_TEST_* env keys: %v", root, err)
	}
	return keys
}

func parseEnvExampleKeys(t *testing.T, path string) map[string]struct{} {
	t.Helper()

	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil {
			t.Errorf("close %s: %v", path, closeErr)
		}
	}()

	keys := make(map[string]struct{})
	scanner := bufio.NewScanner(f)
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, _, ok := strings.Cut(line, "=")
		if !ok || strings.TrimSpace(key) == "" {
			t.Fatalf("%s:%d: expected KEY=VALUE entry, got %q", path, lineNo, line)
		}
		key = strings.TrimSpace(key)
		if _, dup := keys[key]; dup {
			t.Fatalf("%s:%d: duplicate env key %q", path, lineNo, key)
		}
		keys[key] = struct{}{}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan %s: %v", path, err)
	}
	return keys
}

func TestLoadWorkerConfig_BackoffDefaultsOverridesAndValidation(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		cfg, err := config.LoadWorkerConfig()
		if err != nil {
			t.Fatalf("LoadWorkerConfig returned unexpected error: %v", err)
		}
		if cfg.BackoffBase != 5*time.Second {
			t.Fatalf("expected default BackoffBase=5s, got %v", cfg.BackoffBase)
		}
		if cfg.BackoffMultiplier != 5 {
			t.Fatalf("expected default BackoffMultiplier=5, got %v", cfg.BackoffMultiplier)
		}
		if cfg.BackoffCap != 30*time.Minute {
			t.Fatalf("expected default BackoffCap=30m, got %v", cfg.BackoffCap)
		}
		if cfg.BackoffJitterRatio != 0.1 {
			t.Fatalf("expected default BackoffJitterRatio=0.1, got %v", cfg.BackoffJitterRatio)
		}
		if cfg.BackoffJitterCap != 30*time.Second {
			t.Fatalf("expected default BackoffJitterCap=30s, got %v", cfg.BackoffJitterCap)
		}
	})

	t.Run("valid_overrides", func(t *testing.T) {
		t.Setenv("FERRY_BACKOFF_BASE", "500ms")
		t.Setenv("FERRY_BACKOFF_MULTIPLIER", "2")
		t.Setenv("FERRY_BACKOFF_CAP", "10m")
		t.Setenv("FERRY_BACKOFF_JITTER_RATIO", "0.25")
		t.Setenv("FERRY_BACKOFF_JITTER_CAP", "1s")

		cfg, err := config.LoadWorkerConfig()
		if err != nil {
			t.Fatalf("LoadWorkerConfig with overrides returned unexpected error: %v", err)
		}
		if cfg.BackoffBase != 500*time.Millisecond || cfg.BackoffMultiplier != 2 ||
			cfg.BackoffCap != 10*time.Minute || cfg.BackoffJitterRatio != 0.25 || cfg.BackoffJitterCap != time.Second {
			t.Fatalf("unexpected backoff overrides: %+v", cfg)
		}
	})

	invalidCases := []struct {
		name string
		env  string
		val  string
	}{
		{name: "base_zero", env: "FERRY_BACKOFF_BASE", val: "0s"},
		{name: "base_negative", env: "FERRY_BACKOFF_BASE", val: "-5s"},
		{name: "cap_zero", env: "FERRY_BACKOFF_CAP", val: "0s"},
		{name: "multiplier_zero", env: "FERRY_BACKOFF_MULTIPLIER", val: "0"},
		{name: "multiplier_negative", env: "FERRY_BACKOFF_MULTIPLIER", val: "-2"},
		{name: "multiplier_nan", env: "FERRY_BACKOFF_MULTIPLIER", val: "NaN"},
		{name: "multiplier_inf", env: "FERRY_BACKOFF_MULTIPLIER", val: "Inf"},
		{name: "multiplier_not_a_number", env: "FERRY_BACKOFF_MULTIPLIER", val: "oops"},
		{name: "jitter_ratio_negative", env: "FERRY_BACKOFF_JITTER_RATIO", val: "-0.1"},
		{name: "jitter_ratio_nan", env: "FERRY_BACKOFF_JITTER_RATIO", val: "NaN"},
		{name: "jitter_ratio_inf", env: "FERRY_BACKOFF_JITTER_RATIO", val: "Inf"},
		{name: "jitter_cap_negative", env: "FERRY_BACKOFF_JITTER_CAP", val: "-1s"},
		{name: "base_not_a_duration", env: "FERRY_BACKOFF_BASE", val: "soon"},
		{name: "cap_not_a_duration", env: "FERRY_BACKOFF_CAP", val: "later"},
		{name: "jitter_cap_not_a_duration", env: "FERRY_BACKOFF_JITTER_CAP", val: "soon"},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.env, tc.val)
			if _, err := config.LoadWorkerConfig(); err == nil {
				t.Fatalf("expected validation error for %s=%q", tc.env, tc.val)
			}
		})
	}

	// 环境变量层不再拦截退避的领域区间（如 multiplier 上限）；真正的区间校验由
	// domain.BackoffPolicy.Validate 在 worker.NewWorker 构造时统一拦截。
	t.Run("domain_range_no_longer_rejected_at_env_layer", func(t *testing.T) {
		t.Setenv("FERRY_BACKOFF_MULTIPLIER", "20")
		if _, err := config.LoadWorkerConfig(); err != nil {
			t.Fatalf("expected env layer to accept out-of-domain-range multiplier, got %v", err)
		}
	})
}

package domain_test

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/awu123-create/ferry/internal/domain"
)

// jitterlessBackoff 返回零头占比为 0 的默认档位策略，用于验证标称退避档位的精确值。
func jitterlessBackoff() domain.BackoffPolicy {
	return domain.BackoffPolicy{Base: 5 * time.Second, Multiplier: 5, Cap: 30 * time.Minute}
}

func TestBackoffPolicy_Validate(t *testing.T) {
	invalid := []struct {
		name   string
		policy domain.BackoffPolicy
	}{
		{name: "base_below_1ms", policy: domain.BackoffPolicy{Base: time.Microsecond, Multiplier: 5, Cap: time.Minute}},
		{name: "base_above_cap", policy: domain.BackoffPolicy{Base: 10 * time.Minute, Multiplier: 5, Cap: time.Minute}},
		{name: "cap_above_24h", policy: domain.BackoffPolicy{Base: time.Second, Multiplier: 5, Cap: 25 * time.Hour}},
		{name: "multiplier_below_1", policy: domain.BackoffPolicy{Base: time.Second, Multiplier: 0.9, Cap: time.Minute}},
		{name: "multiplier_above_10", policy: domain.BackoffPolicy{Base: time.Second, Multiplier: 10.1, Cap: time.Minute}},
		{name: "multiplier_nan", policy: domain.BackoffPolicy{Base: time.Second, Multiplier: math.NaN(), Cap: time.Minute}},
		{name: "multiplier_inf", policy: domain.BackoffPolicy{Base: time.Second, Multiplier: math.Inf(1), Cap: time.Minute}},
		{name: "jitter_ratio_negative", policy: domain.BackoffPolicy{Base: time.Second, Multiplier: 5, Cap: time.Minute, JitterRatio: -0.1}},
		{name: "jitter_ratio_above_0_5", policy: domain.BackoffPolicy{Base: time.Second, Multiplier: 5, Cap: time.Minute, JitterRatio: 0.6}},
		{name: "jitter_ratio_nan", policy: domain.BackoffPolicy{Base: time.Second, Multiplier: 5, Cap: time.Minute, JitterRatio: math.NaN()}},
		{name: "jitter_ratio_inf", policy: domain.BackoffPolicy{Base: time.Second, Multiplier: 5, Cap: time.Minute, JitterRatio: math.Inf(-1)}},
		{name: "jitter_cap_negative", policy: domain.BackoffPolicy{Base: time.Second, Multiplier: 5, Cap: time.Minute, JitterRatio: 0.1, JitterCap: -time.Second}},
	}

	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.policy.Validate(); !errors.Is(err, domain.ErrValidation) {
				t.Fatalf("expected ErrValidation for %s, got %v", tc.name, err)
			}
		})
	}
}

func TestComputeRetryDelay_ExponentialLadderAndSaturation(t *testing.T) {
	policy := jitterlessBackoff()

	cases := []struct {
		name      string
		attemptNo int
		want      time.Duration
	}{
		{name: "first_failure_returns_base", attemptNo: 1, want: 5 * time.Second},
		{name: "second_failure_25s", attemptNo: 2, want: 25 * time.Second},
		{name: "third_failure_2m05s", attemptNo: 3, want: 2*time.Minute + 5*time.Second},
		{name: "fourth_failure_10m25s", attemptNo: 4, want: 10*time.Minute + 25*time.Second},
		{name: "fifth_failure_capped_at_30m", attemptNo: 5, want: 30 * time.Minute},
		{name: "twentieth_failure_still_capped", attemptNo: 20, want: 30 * time.Minute},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := domain.ComputeRetryDelay(domain.DeliveryResult{HTTPStatus: 500, ErrorKind: domain.AttemptErrorHTTP5xx}, tc.attemptNo, policy, 0.5)
			if got != tc.want {
				t.Fatalf("ComputeRetryDelay(attempt=%d) = %v, want %v", tc.attemptNo, got, tc.want)
			}
		})
	}

	t.Run("multiplier_1_keeps_base_every_attempt", func(t *testing.T) {
		flat := policy
		flat.Multiplier = 1
		got := domain.ComputeRetryDelay(domain.DeliveryResult{ErrorKind: domain.AttemptErrorNetwork}, 10, flat, 0.5)
		if got != 5*time.Second {
			t.Fatalf("expected flat 5s backoff at multiplier=1, got %v", got)
		}
	})

	t.Run("huge_multiplier_at_attempt_20_saturates_without_overflow", func(t *testing.T) {
		huge := domain.BackoffPolicy{Base: time.Millisecond, Multiplier: 10, Cap: 24 * time.Hour}
		got := domain.ComputeRetryDelay(domain.DeliveryResult{ErrorKind: domain.AttemptErrorNetwork}, 20, huge, 0.5)
		if got != 24*time.Hour {
			t.Fatalf("expected saturated 24h backoff, got %v", got)
		}
	})

	t.Run("retry_after_ignored_for_non_429_503_status", func(t *testing.T) {
		got := domain.ComputeRetryDelay(domain.DeliveryResult{HTTPStatus: 500, RetryAfter: ptrDuration(time.Hour), ErrorKind: domain.AttemptErrorHTTP5xx}, 1, policy, 0.5)
		if got != 5*time.Second {
			t.Fatalf("expected exponential 5s for 500 even with Retry-After set, got %v", got)
		}
	})
}

func TestComputeRetryDelay_ExponentialJitterBounds(t *testing.T) {
	policy := domain.BackoffPolicy{Base: 5 * time.Second, Multiplier: 5, Cap: 30 * time.Minute, JitterRatio: 0.1, JitterCap: 30 * time.Second}

	t.Run("unit_rand_0_subtracts_full_jitter", func(t *testing.T) {
		got := domain.ComputeRetryDelay(domain.DeliveryResult{HTTPStatus: 500, ErrorKind: domain.AttemptErrorHTTP5xx}, 1, policy, 0)
		if got != 4500*time.Millisecond {
			t.Fatalf("expected 5s - 0.5s = 4.5s, got %v", got)
		}
	})

	t.Run("unit_rand_0_5_returns_nominal", func(t *testing.T) {
		got := domain.ComputeRetryDelay(domain.DeliveryResult{HTTPStatus: 503, ErrorKind: domain.AttemptErrorHTTP5xx}, 1, policy, 0.5)
		if got != 5*time.Second {
			t.Fatalf("expected nominal 5s, got %v", got)
		}
	})

	t.Run("unit_rand_just_below_1_stays_below_plus_jitter", func(t *testing.T) {
		got := domain.ComputeRetryDelay(domain.DeliveryResult{HTTPStatus: 500, ErrorKind: domain.AttemptErrorHTTP5xx}, 1, policy, math.Nextafter(1, 0))
		if got <= 5400*time.Millisecond || got >= 5500*time.Millisecond {
			t.Fatalf("expected delay in [5.4s, 5.5s), got %v", got)
		}
	})

	t.Run("capped_attempt_jitter_bounded_by_jitter_cap", func(t *testing.T) {
		// 第 5 档触顶 30m，标称零头上限按 min(30m * 0.1, 30s) = 30s 封顶，不会偏移十几分钟。
		got := domain.ComputeRetryDelay(domain.DeliveryResult{ErrorKind: domain.AttemptErrorNetwork}, 5, policy, 0)
		if got != 29*time.Minute+30*time.Second {
			t.Fatalf("expected capped nominal 30m - 30s jitter, got %v", got)
		}
	})

	t.Run("zero_jitter_ratio_disables_randomness", func(t *testing.T) {
		for _, unitRand := range []float64{0, 0.3, 0.5, math.Nextafter(1, 0)} {
			got := domain.ComputeRetryDelay(domain.DeliveryResult{ErrorKind: domain.AttemptErrorTimeout}, 3, jitterlessBackoff(), unitRand)
			if got != 2*time.Minute+5*time.Second {
				t.Fatalf("expected exact nominal 2m05s at zero jitter, got %v", got)
			}
		}
	})
}

func TestComputeRetryDelay_RetryAfterHint(t *testing.T) {
	policy := domain.BackoffPolicy{Base: 5 * time.Second, Multiplier: 5, Cap: 30 * time.Minute, JitterRatio: 0.1, JitterCap: 30 * time.Second}
	retryAfter := func(status int, hint *time.Duration) domain.DeliveryResult {
		return domain.DeliveryResult{HTTPStatus: status, RetryAfter: hint, ErrorKind: domain.AttemptErrorHTTP429}
	}

	t.Run("429_hint_within_cap_adds_positive_jitter_only", func(t *testing.T) {
		got := domain.ComputeRetryDelay(retryAfter(429, ptrDuration(10*time.Second)), 1, policy, 0)
		if got != 10*time.Second {
			t.Fatalf("expected exact 10s hint at unit_rand=0, got %v", got)
		}
		got = domain.ComputeRetryDelay(retryAfter(429, ptrDuration(10*time.Second)), 1, policy, math.Nextafter(1, 0))
		if got <= 10*time.Second || got >= 11*time.Second {
			t.Fatalf("expected hint + [0, 1s) positive jitter, got %v", got)
		}
	})

	t.Run("503_hint_capped_to_3600s_before_jitter", func(t *testing.T) {
		got := domain.ComputeRetryDelay(retryAfter(503, ptrDuration(7200*time.Second)), 1, policy, 0)
		if got != 3600*time.Second {
			t.Fatalf("expected hint capped to 3600s, got %v", got)
		}
		// 封顶后叠加 [0, min(3600s*0.1, 30s)) 正向零头且不做二次削平，防止触顶任务挤在同一毫秒。
		got = domain.ComputeRetryDelay(retryAfter(503, ptrDuration(7200*time.Second)), 1, policy, math.Nextafter(1, 0))
		if got <= 3600*time.Second || got >= 3630*time.Second {
			t.Fatalf("expected capped hint + [0, 30s) positive jitter, got %v", got)
		}
	})

	t.Run("nil_hint_falls_back_to_exponential", func(t *testing.T) {
		got := domain.ComputeRetryDelay(retryAfter(429, nil), 1, policy, 0.5)
		if got != 5*time.Second {
			t.Fatalf("expected exponential 5s fallback for nil hint, got %v", got)
		}
	})

	t.Run("zero_hint_requeues_with_zero_wait", func(t *testing.T) {
		for _, unitRand := range []float64{0, 0.5, math.Nextafter(1, 0)} {
			got := domain.ComputeRetryDelay(retryAfter(429, ptrDuration(0)), 1, policy, unitRand)
			if got != 0 {
				t.Fatalf("expected zero wait for &0 hint (jitter floor is 0), got %v", got)
			}
		}
	})
}

func ptrDuration(d time.Duration) *time.Duration {
	return &d
}

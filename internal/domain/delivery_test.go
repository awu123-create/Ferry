package domain_test

import (
	"math"
	"testing"
	"time"

	"github.com/awu123-create/ferry/internal/domain"
)

func TestExecutionLockBudget(t *testing.T) {
	cases := []struct {
		name string
		ttl  time.Duration
		want time.Duration
	}{
		{name: "negative_returns_zero", ttl: -time.Second, want: 0},
		{name: "zero_returns_zero", ttl: 0, want: 0},
		{name: "one_nanosecond_floor", ttl: time.Nanosecond, want: time.Nanosecond},
		{name: "two_nanoseconds_strictly_below_ttl", ttl: 2 * time.Nanosecond, want: time.Nanosecond},
		{name: "three_nanoseconds_strictly_below_ttl", ttl: 3 * time.Nanosecond, want: 2 * time.Nanosecond},
		{name: "hundred_milliseconds", ttl: 100 * time.Millisecond, want: 75 * time.Millisecond},
		{name: "cancel_default_10s", ttl: 10 * time.Second, want: 7500 * time.Millisecond},
		{name: "worker_initial_15s", ttl: 15 * time.Second, want: 11250 * time.Millisecond},
		{name: "max_int64_no_overflow", ttl: time.Duration(math.MaxInt64), want: time.Duration(math.MaxInt64) - time.Duration(math.MaxInt64)/4},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := domain.ExecutionLockBudget(tc.ttl)
			if got != tc.want {
				t.Fatalf("ExecutionLockBudget(%v) = %v, want %v", tc.ttl, got, tc.want)
			}
			if tc.ttl >= 2*time.Nanosecond && got >= tc.ttl {
				t.Fatalf("expected budget (%v) strictly < ttl (%v)", got, tc.ttl)
			}
		})
	}
}

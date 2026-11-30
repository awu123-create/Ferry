package domain_test

import (
	"math"
	"testing"
	"time"

	"github.com/awu123-create/ferry/internal/domain"
)

func TestParseAttemptErrorKind(t *testing.T) {
	valid := []domain.AttemptErrorKind{
		domain.AttemptErrorNone,
		domain.AttemptErrorTimeout,
		domain.AttemptErrorNetwork,
		domain.AttemptErrorHTTP3xx,
		domain.AttemptErrorHTTP4xx,
		domain.AttemptErrorHTTP429,
		domain.AttemptErrorHTTP5xx,
		domain.AttemptErrorHTTPUnexpected,
	}
	for _, want := range valid {
		t.Run(string(want), func(t *testing.T) {
			got, err := domain.ParseAttemptErrorKind(string(want))
			if err != nil || got != want {
				t.Fatalf("ParseAttemptErrorKind(%q) = (%q, %v), want (%q, nil)", want, got, err, want)
			}
		})
	}
	if _, err := domain.ParseAttemptErrorKind("UNKNOWN_KIND"); err == nil {
		t.Fatal("expected error for unknown AttemptErrorKind")
	}
}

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

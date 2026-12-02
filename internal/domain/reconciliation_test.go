package domain_test

import (
	"testing"
	"time"

	"github.com/awu123-create/ferry/internal/domain"
)

func TestCeilUnixMilli(t *testing.T) {
	shanghai := time.FixedZone("Asia/Shanghai", 8*3600)
	baseUTC := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)

	tests := []struct {
		name string
		in   time.Time
		want int64
	}{
		{
			name: "exact_millisecond_unchanged",
			in:   baseUTC.Add(123 * time.Millisecond),
			want: baseUTC.UnixMilli() + 123,
		},
		{
			name: "sub_millisecond_microseconds_rounded_up",
			in:   baseUTC.Add(123*time.Millisecond + time.Microsecond),
			want: baseUTC.UnixMilli() + 124,
		},
		{
			name: "single_nanosecond_rounded_up",
			in:   baseUTC.Add(123*time.Millisecond + time.Nanosecond),
			want: baseUTC.UnixMilli() + 124,
		},
		{
			name: "non_utc_location_normalized",
			in:   baseUTC.In(shanghai).Add(500 * time.Microsecond),
			want: baseUTC.UnixMilli() + 1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := domain.CeilUnixMilli(tc.in); got != tc.want {
				t.Fatalf("CeilUnixMilli(%v) = %d, want %d", tc.in, got, tc.want)
			}
		})
	}
}

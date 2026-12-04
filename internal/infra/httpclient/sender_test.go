package httpclient_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/awu123-create/ferry/internal/domain"
	"github.com/awu123-create/ferry/internal/infra/httpclient"
)

func TestSender_PreservesRawBytesAndSignsPayload(t *testing.T) {
	rawPayload := []byte(`{"z":  1, "a":"raw-bytes"}`)
	taskID := uuid.New()
	sentAt := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)

	var gotBody []byte
	var gotSig, gotTS, gotTaskID, gotAttempt, gotCustom, gotContentType string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var err error
		gotBody, err = io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		gotSig = r.Header.Get("X-Ferry-Signature")
		gotTS = r.Header.Get("X-Ferry-Timestamp")
		gotTaskID = r.Header.Get("X-Ferry-Task-ID")
		gotAttempt = r.Header.Get("X-Ferry-Attempt")
		gotCustom = r.Header.Get("X-Custom")
		gotContentType = r.Header.Get("Content-Type")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("accepted"))
	}))
	defer srv.Close()

	// domain.NewTask 已拒绝 x-ferry-* 保留头：自定义 Headers 只含小写业务头与显式 Content-Type，
	// 系统强制头 X-Ferry-* 由 applyDeliveryHeaders 统一覆盖设置（不再需要静默过滤分支）。
	sender := httpclient.NewSender(1024)
	res := sender.Send(context.Background(), domain.DeliveryRequest{
		TaskID:        taskID,
		EndpointURL:   srv.URL,
		SigningSecret: "whsec_123",
		AttemptNo:     1,
		Timeout:       2 * time.Second,
		Headers: map[string]string{
			"x-custom":     "val",
			"content-type": "text/plain",
		},
		RawPayload: rawPayload,
		SentAt:     sentAt,
	})

	if res.ErrorKind != domain.AttemptErrorNone || res.HTTPStatus != http.StatusOK {
		t.Fatalf("expected 200 success, got %+v", res)
	}
	if string(gotBody) != string(rawPayload) {
		t.Fatalf("expected exact raw bytes %q, got %q", rawPayload, gotBody)
	}
	if gotTaskID != taskID.String() || gotAttempt != "1" || gotCustom != "val" || gotTS != strconv.FormatInt(sentAt.Unix(), 10) {
		t.Fatalf("unexpected headers: task=%q attempt=%q custom=%q ts=%q", gotTaskID, gotAttempt, gotCustom, gotTS)
	}
	if gotContentType != "text/plain" {
		t.Fatalf("expected explicit content-type preserved without default overwrite, got %q", gotContentType)
	}
	if !domain.VerifyPayloadSignature("whsec_123", gotSig, sentAt.Unix(), gotBody) {
		t.Fatalf("signature %q failed verification", gotSig)
	}
}

func TestSender_StatusClassificationTimeoutAndSnippetTruncation(t *testing.T) {
	largeBody := strings.Repeat("a", 2000)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/slow":
			time.Sleep(150 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
		case "/429":
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(largeBody))
		case "/400":
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte("bad request"))
		case "/503":
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()

	sender := httpclient.NewSender(128)
	id := uuid.New()

	timeoutRes := sender.Send(context.Background(), domain.DeliveryRequest{
		TaskID:      id,
		EndpointURL: srv.URL + "/slow",
		AttemptNo:   1,
		Timeout:     30 * time.Millisecond,
	})
	if timeoutRes.ErrorKind != domain.AttemptErrorTimeout {
		t.Fatalf("expected TIMEOUT, got %+v", timeoutRes)
	}

	rateRes := sender.Send(context.Background(), domain.DeliveryRequest{
		TaskID:      id,
		EndpointURL: srv.URL + "/429",
		AttemptNo:   1,
		Timeout:     time.Second,
	})
	if rateRes.ErrorKind != domain.AttemptErrorHTTP429 || len(rateRes.ResponseSnippet) != 128 {
		t.Fatalf("unexpected 429 result: %+v", rateRes)
	}

	badReqRes := sender.Send(context.Background(), domain.DeliveryRequest{
		TaskID:      id,
		EndpointURL: srv.URL + "/400",
		AttemptNo:   1,
		Timeout:     time.Second,
	})
	if badReqRes.ErrorKind != domain.AttemptErrorHTTP4xx || badReqRes.ResponseSnippet != "bad request" {
		t.Fatalf("unexpected 400 result: %+v", badReqRes)
	}

	srvErrRes := sender.Send(context.Background(), domain.DeliveryRequest{
		TaskID:      id,
		EndpointURL: srv.URL + "/503",
		AttemptNo:   1,
		Timeout:     time.Second,
	})
	if srvErrRes.ErrorKind != domain.AttemptErrorHTTP5xx {
		t.Fatalf("unexpected 503 result: %+v", srvErrRes)
	}
}

func TestSender_DoesNotFollowRedirectsAndTreats2xxBodyReadErrorAsSuccess(t *testing.T) {
	var targetHits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/redirect":
			http.Redirect(w, r, "/target", http.StatusFound)
		case "/target":
			targetHits++
			w.WriteHeader(http.StatusOK)
		case "/200-truncated":
			// 声明 100 字节响应体但写完状态码和部分字节后直接断开连接，模拟下游响应体截断。
			w.Header().Set("Content-Length", "100")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok-part"))
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, err := hj.Hijack(); err == nil {
					_ = conn.Close()
				}
			}
		}
	}))
	defer srv.Close()

	sender := httpclient.NewSender(128)
	id := uuid.New()

	redirRes := sender.Send(context.Background(), domain.DeliveryRequest{
		TaskID:      id,
		EndpointURL: srv.URL + "/redirect",
		AttemptNo:   1,
		Timeout:     time.Second,
		RawPayload:  []byte(`{"event":"paid"}`),
	})
	if redirRes.HTTPStatus != http.StatusFound || redirRes.ErrorKind != domain.AttemptErrorHTTP3xx {
		t.Fatalf("expected 302 HTTP_3XX without following redirect, got %+v", redirRes)
	}
	if targetHits != 0 {
		t.Fatalf("expected redirect target not called, got %d hits", targetHits)
	}

	truncRes := sender.Send(context.Background(), domain.DeliveryRequest{
		TaskID:      id,
		EndpointURL: srv.URL + "/200-truncated",
		AttemptNo:   1,
		Timeout:     time.Second,
		RawPayload:  []byte(`{"event":"paid"}`),
	})
	if truncRes.HTTPStatus != http.StatusOK || truncRes.ErrorKind != domain.AttemptErrorNone {
		t.Fatalf("expected 200 success even when body read fails, got %+v", truncRes)
	}
}

func TestSender_RetryAfterParsingCoversFormatsAndBounds(t *testing.T) {
	sender := httpclient.NewSender(1024)
	cases := []struct {
		name        string
		header      string
		wantNonZero bool
		check       func(t *testing.T, got time.Duration)
	}{
		{
			name:        "429_positive_seconds",
			header:      "3",
			wantNonZero: true,
			check: func(t *testing.T, got time.Duration) {
				t.Helper()
				if got <= 2*time.Second || got > 3*time.Second {
					t.Fatalf("expected remaining wait in (2s, 3s], got %v", got)
				}
			},
		},
		{
			name:        "503_positive_seconds",
			header:      "2",
			wantNonZero: true,
			check: func(t *testing.T, got time.Duration) {
				t.Helper()
				if got <= time.Second || got > 2*time.Second {
					t.Fatalf("expected remaining wait in (1s, 2s], got %v", got)
				}
			},
		},
		{
			name:        "seconds_above_3600_capped",
			header:      "7200",
			wantNonZero: true,
			check: func(t *testing.T, got time.Duration) {
				t.Helper()
				if got <= 59*time.Minute || got > time.Hour {
					t.Fatalf("expected remaining wait capped in (59m, 1h], got %v", got)
				}
			},
		},
		{
			name:        "huge_int64_no_overflow",
			header:      "9223372036854775807",
			wantNonZero: true,
			check: func(t *testing.T, got time.Duration) {
				t.Helper()
				if got <= 59*time.Minute || got > time.Hour {
					t.Fatalf("expected capped 1h instead of negative overflow, got %v", got)
				}
			},
		},
		{
			name:   "overflow_int64_ignored",
			header: "9223372036854775808",
		},
		{
			name:   "zero_seconds_ignored",
			header: "0",
		},
		{
			name:   "negative_seconds_ignored",
			header: "-1",
		},
		{
			name:   "signed_seconds_ignored",
			header: "+1",
		},
		{
			name:   "fractional_seconds_ignored",
			header: "1.5",
		},
		{
			name:   "blank_header_ignored",
			header: "  ",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := retryAfterProbe(t, sender, http.StatusTooManyRequests, func(h http.Header) {
				h.Set("Retry-After", tc.header)
			})
			if tc.wantNonZero && res.RetryAfter <= 0 {
				t.Fatalf("expected positive RetryAfter for header %q, got %v", tc.header, res.RetryAfter)
			}
			if !tc.wantNonZero && res.RetryAfter != 0 {
				t.Fatalf("expected zero RetryAfter for header %q, got %v", tc.header, res.RetryAfter)
			}
			if tc.check != nil && tc.wantNonZero {
				tc.check(t, res.RetryAfter)
			}
		})
	}

	t.Run("imf_fixdate_format", func(t *testing.T) {
		target := time.Now().UTC().Add(3 * time.Second)
		res := retryAfterProbe(t, sender, http.StatusTooManyRequests, func(h http.Header) {
			h.Set("Retry-After", target.Format(http.TimeFormat))
		})
		if res.RetryAfter <= 2*time.Second || res.RetryAfter > 3*time.Second {
			t.Fatalf("expected IMF-fixdate remaining wait in (2s, 3s], got %v", res.RetryAfter)
		}
	})

	t.Run("rfc850_format", func(t *testing.T) {
		target := time.Now().UTC().Add(3 * time.Second)
		res := retryAfterProbe(t, sender, http.StatusTooManyRequests, func(h http.Header) {
			h.Set("Retry-After", target.Format(time.RFC850))
		})
		if res.RetryAfter <= 2*time.Second || res.RetryAfter > 3*time.Second {
			t.Fatalf("expected RFC850 remaining wait in (2s, 3s], got %v", res.RetryAfter)
		}
	})

	t.Run("ansi_c_format", func(t *testing.T) {
		target := time.Now().UTC().Add(3 * time.Second)
		res := retryAfterProbe(t, sender, http.StatusTooManyRequests, func(h http.Header) {
			h.Set("Retry-After", target.Format(time.ANSIC))
		})
		if res.RetryAfter <= 2*time.Second || res.RetryAfter > 3*time.Second {
			t.Fatalf("expected ANSI C remaining wait in (2s, 3s], got %v", res.RetryAfter)
		}
	})

	t.Run("date_beyond_one_hour_capped", func(t *testing.T) {
		target := time.Now().UTC().Add(2 * time.Hour)
		res := retryAfterProbe(t, sender, http.StatusServiceUnavailable, func(h http.Header) {
			h.Set("Retry-After", target.Format(http.TimeFormat))
		})
		if res.RetryAfter <= 59*time.Minute || res.RetryAfter > time.Hour {
			t.Fatalf("expected date-based hint capped to 1h, got %v", res.RetryAfter)
		}
	})

	t.Run("past_date_returns_zero", func(t *testing.T) {
		target := time.Now().UTC().Add(-time.Minute)
		res := retryAfterProbe(t, sender, http.StatusTooManyRequests, func(h http.Header) {
			h.Set("Retry-After", target.Format(http.TimeFormat))
		})
		if res.RetryAfter != 0 {
			t.Fatalf("expected zero RetryAfter for past date, got %v", res.RetryAfter)
		}
	})

	t.Run("multi_value_header_ignored", func(t *testing.T) {
		res := retryAfterProbe(t, sender, http.StatusTooManyRequests, func(h http.Header) {
			h.Add("Retry-After", "5")
			h.Add("Retry-After", "9")
		})
		if res.RetryAfter != 0 {
			t.Fatalf("expected zero RetryAfter for conflicting multi-value header, got %v", res.RetryAfter)
		}
	})

	t.Run("non_429_503_status_ignores_header", func(t *testing.T) {
		for _, status := range []int{http.StatusOK, http.StatusInternalServerError, http.StatusRequestTimeout} {
			res := retryAfterProbe(t, sender, status, func(h http.Header) {
				h.Set("Retry-After", "30")
			})
			if res.RetryAfter != 0 {
				t.Fatalf("expected zero RetryAfter for status %d, got %v", status, res.RetryAfter)
			}
		}
	})

	t.Run("slow_body_read_deducts_elapsed_time", func(t *testing.T) {
		res := slowRetryAfterProbe(t, sender, http.StatusTooManyRequests, "2", 400*time.Millisecond)
		// 目标 2s 扣掉约 400ms 读体耗时后应落在 (1s, 2s)，证明耗时确实被扣减。
		if res.RetryAfter <= time.Second || res.RetryAfter > 2*time.Second {
			t.Fatalf("expected body-read time deducted from 2s hint, got %v", res.RetryAfter)
		}
	})

	t.Run("slow_body_read_expires_hint_returns_zero", func(t *testing.T) {
		res := slowRetryAfterProbe(t, sender, http.StatusTooManyRequests, "1", 1500*time.Millisecond)
		if res.RetryAfter != 0 {
			t.Fatalf("expected zero RetryAfter after hint expired during body read, got %v", res.RetryAfter)
		}
	})
}

func retryAfterProbe(t *testing.T, sender *httpclient.Sender, status int, setHeader func(http.Header)) domain.DeliveryResult {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		setHeader(w.Header())
		w.WriteHeader(status)
	}))
	defer srv.Close()

	return sender.Send(context.Background(), domain.DeliveryRequest{
		TaskID:      uuid.New(),
		EndpointURL: srv.URL,
		AttemptNo:   1,
		Timeout:     5 * time.Second,
	})
}

func slowRetryAfterProbe(t *testing.T, sender *httpclient.Sender, status int, hint string, bodyDelay time.Duration) domain.DeliveryResult {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", hint)
		w.WriteHeader(status)
		_, _ = w.Write([]byte(strings.Repeat("x", 128)))
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		time.Sleep(bodyDelay)
	}))
	defer srv.Close()

	return sender.Send(context.Background(), domain.DeliveryRequest{
		TaskID:      uuid.New(),
		EndpointURL: srv.URL,
		AttemptNo:   1,
		Timeout:     5 * time.Second,
	})
}

func TestSender_NonStandardStatusClassification(t *testing.T) {
	sender := httpclient.NewSender(128)

	cases := []struct {
		name       string
		status     int
		wantKind   domain.AttemptErrorKind
		wantSuffix string
	}{
		{name: "599_still_http_5xx", status: 599, wantKind: domain.AttemptErrorHTTP5xx, wantSuffix: "HTTP 599"},
		{name: "600_unexpected", status: 600, wantKind: domain.AttemptErrorHTTPUnexpected, wantSuffix: "HTTP 600 (unexpected status)"},
		{name: "601_unexpected", status: 601, wantKind: domain.AttemptErrorHTTPUnexpected, wantSuffix: "HTTP 601 (unexpected status)"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
			}))
			defer srv.Close()

			res := sender.Send(context.Background(), domain.DeliveryRequest{
				TaskID:      uuid.New(),
				EndpointURL: srv.URL,
				AttemptNo:   1,
				Timeout:     2 * time.Second,
			})
			if res.ErrorKind != tc.wantKind || !strings.HasSuffix(res.ErrorMessage, tc.wantSuffix) {
				t.Fatalf("status %d: expected kind=%s msg suffix=%q, got kind=%s msg=%q", tc.status, tc.wantKind, tc.wantSuffix, res.ErrorKind, res.ErrorMessage)
			}
		})
	}
}

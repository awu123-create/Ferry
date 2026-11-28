package kafka_test

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/awu123-create/ferry/internal/infra/kafka"
)

func TestNewReadyProducer_ValidationAndRecordDeliveryTimeout(t *testing.T) {
	for _, tc := range []struct {
		name    string
		timeout time.Duration
	}{
		{name: "zero_timeout", timeout: 0},
		{name: "negative_timeout", timeout: -time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := kafka.NewReadyProducer([]string{"127.0.0.1:9092"}, "ferry.test.ready", tc.timeout); err == nil {
				t.Fatalf("expected error for deliveryTimeout=%v", tc.timeout)
			}
		})
	}

	for _, want := range []time.Duration{10 * time.Second, 7 * time.Second} {
		producer, err := kafka.NewReadyProducer([]string{"127.0.0.1:9092"}, "ferry.test.ready", want)
		if err != nil {
			t.Fatalf("NewReadyProducer(%v) failed: %v", want, err)
		}
		got := producer.RecordDeliveryTimeoutForTest()
		producer.Close()
		if got != want {
			t.Fatalf("expected RecordDeliveryTimeout=%v, got %v", want, got)
		}
	}
}

func TestReadyProducer_PublishTaskIDsHonorsCallerContextDeadline(t *testing.T) {
	// 临时占用并立即关闭一个本地回环端口，确保连接被确定性拒绝而非访问外部地址。
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen ephemeral port: %v", err)
	}
	deadAddr := ln.Addr().String()
	_ = ln.Close()

	producer, err := kafka.NewReadyProducer([]string{deadAddr}, "ferry.test.unreachable", 10*time.Second)
	if err != nil {
		t.Fatalf("NewReadyProducer failed: %v", err)
	}
	t.Cleanup(producer.Close)

	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
	defer cancel()

	start := time.Now()
	err = producer.PublishTaskIDs(ctx, []uuid.UUID{uuid.New()})
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded on unreachable broker, got %v", err)
	}
	if elapsed >= time.Second {
		t.Fatalf("expected PublishTaskIDs to abort promptly with caller ctx, took %v", elapsed)
	}
}

package kafka

import (
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// RecordDeliveryTimeoutForTest 仅向同包黑盒测试暴露底层 Kafka 客户端配置的 RecordDeliveryTimeout。
func (p *ReadyProducer) RecordDeliveryTimeoutForTest() time.Duration {
	v, _ := p.client.OptValue(kgo.RecordDeliveryTimeout).(time.Duration)
	return v
}

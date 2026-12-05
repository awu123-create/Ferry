package pg

import "time"

// SetOutboxListenerPingInterval 向 package pg_test 暴露测试切口，
// 缩短 Outbox LISTEN 专用连接的空闲探活间隔以验证周期 Ping 语义。
// 必须在启动任何 WaitForOutboxNotification 监听协程之前调用。
func SetOutboxListenerPingInterval(s *Store, d time.Duration) {
	s.listenPingInterval = d
}

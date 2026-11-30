package domain

// 向 package domain_test 暴露确定性退避计算的最小测试切口（见 docs/standards/go/code.md 测试切口约定）。
var ComputeRetryDelay = computeRetryDelay

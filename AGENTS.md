# Ferry

- Ferry 是基于 Go + PostgreSQL + Kafka + Redis 的异步 HTTP 任务调度与 Webhook 可靠投递平台：PG 唯一业务真相、事务 Outbox 与五态状态机，Kafka 就绪流削峰，Redis 延迟调度与执行互斥。
- 验证入口统一走 `Makefile`：`make lint` / `make test` / `make build` / `make verify`；静态门禁由 `.golangci.yml` 与 `.pre-commit-config.yaml` 定义。
- 领域术语：`GLOSSARY.md`；架构设计、状态机契约与核心选型理由（Why Not）：`docs/ARCHITECTURE.md`；表结构唯一真源：`migrations/*.sql`。
- 分阶段演进规划（非现行代码事实）：`docs/specs/roadmap.md`。
- 任务跟踪、分支命名（`<type>/<id>-<slug>`）与 `docs/specs/` 规划边界：`docs/agents/issue-tracker.md`；Triage 标签词表：`docs/agents/triage-labels.md`。
- 领域文档消费规则：`docs/agents/domain.md`。
- GitHub PR、源分支更新/重开与合入 `main` 校验：`docs/agents/github.md`（PR 正文模板 `.github/pull_request_template.md`）。
- 真容器集成测试：`tests/integration/`（PG + Kafka + Redis，`make test-integration`）；端到端黑盒验收：`scripts/verify.sh`（`make verify`）。

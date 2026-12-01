# 对照安装与集成指南（INSTALL）

本指南帮助你将 **OpenAI 模拟缓存创建（Simulated Cache Creation）** 模块完整集成到标准 [Wei-Shaw/sub2api](https://github.com/Wei-Shaw/sub2api) 后端仓库并完成单测与日志验收。

---

## 一、前置要求

- Go 1.23+（与你的 `sub2api` 目标分支一致）
- PostgreSQL 与 Redis（含 `scheduler_outbox` 调度同步机制，用于热切换账号开关）
- 已配置模型定价表（确保需触发模拟的模型具有正数 `cache_creation_input_token_cost`）

---

## 二、5 步完整接入

### 第 1 步：复制核心引擎模块
将核心模块复制到 `backend/internal/service/`：
```bash
cp core-modules/openai_simulate_cache_creation.go <your-sub2api>/backend/internal/service/
```

### 第 2 步：更新 `apicompat` 用量类型与协议转换
对照 [`wiring/apicompat_usage_types.go`](./wiring/apicompat_usage_types.go) 与 [`wiring/service_and_handler_wiring.md`](./wiring/service_and_handler_wiring.md) 第 4 节：
1. 在 `internal/pkg/apicompat/types.go` 添加 `CacheCreationSimulationMetadata`、`CachedImageTokenDetails`、`ResponsesUsage.HasPositiveCacheCreationTokens()` 与 `ChatUsage.MarshalJSON()`；
2. 在 `responses_to_chatcompletions.go`、`chatcompletions_responses_bridge.go`、`responses_to_anthropic.go`、`chatcompletions_anthropic_bridge.go`、`anthropic_to_responses_response.go` 透传 `Sub2APICacheCreationSimulation` 与图片输入详情。

### 第 3 步：接入全链路调用钩子（Handler / HTTP / Bridge / WS / Cache）
严格按 [`wiring/service_and_handler_wiring.md`](./wiring/service_and_handler_wiring.md) 完成全部 8 个维度的接线：
1. Handler 入口调用 `service.BindCacheCreationBillingMapping`；
2. `OpenAIUsage` 与 `OpenAIForwardResult` 新增模拟字段；
3. HTTP Forward / Passthrough / Response Handling / Chat / Messages / Native Anthropic 接入 `simulateUsage`、`simulateBufferedSSE` 与 `nativeCacheSimulation`；
4. WebSocket Forwarder v1/v2、HTTP Bridge 与 `openai_ws_v2`（参考 [`wiring/ws_v2_relay_hook.go`](./wiring/ws_v2_relay_hook.go)）接入逐轮账号热刷新与帧转换；
5. `openai_gateway_usage.go` 接入 `logOpenAISimulatedCacheCreationUsage` 结构化审计日志；
6. `admin_account.go`、`account_repo.go`、`account_codex_snapshot.go` 与 `scheduler_cache.go`（参考 [`wiring/account_extra_and_cache_wiring.go`](./wiring/account_extra_and_cache_wiring.go)）接入参数校验与 Redis 投影白名单。

### 第 4 步：部署回归单测并执行校验
按对应包路径放入 5 个测试文件并运行检查：
```bash
cp tests/openai_simulate_cache_creation_test.go <your-sub2api>/backend/internal/service/
cp tests/openai_simulate_cache_creation_audit_test.go <your-sub2api>/backend/internal/service/
cp tests/cache_simulation_delta_test.go <your-sub2api>/backend/internal/pkg/apicompat/
cp tests/scheduler_cache_simulation_test.go <your-sub2api>/backend/internal/repository/
cp tests/ws_v2_cache_simulation_test.go <your-sub2api>/backend/internal/service/openai_ws_v2/cache_simulation_test.go

cd <your-sub2api>/backend
go vet ./internal/pkg/apicompat/... ./internal/repository/... ./internal/service/... ./internal/handler/...
go test -v ./internal/pkg/apicompat -run TestAnthropicResponsesPreservesCacheSimulationAcrossDelta
go test -v ./internal/repository -run 'TestFilterSchedulerExtraCacheCreationSimulation|TestUpdateCodexUsageSnapshotCacheSimulation'
go test -v ./internal/service/openai_ws_v2 -run TestCacheCreationSimulationRelay
go test -v ./internal/service -run 'TestOpenAISimulat|TestAdminAccountBulkUpdateCacheSimulation'
```

### 第 5 步：启用账号并验收日志
按 [`MAINTENANCE.md`](./MAINTENANCE.md) 的运维流程开启测试账号并检查日志：
- 命中模拟的请求会在容器日志输出 `openai_usage.cache_creation_simulated`；
- 在 `usage_logs` 中可看到 `input_tokens = 3`、`cache_creation_tokens > 0`、`cache_creation_5m_tokens = 0`、`cache_creation_1h_tokens = 0`、`cache_creation_cost > 0`。

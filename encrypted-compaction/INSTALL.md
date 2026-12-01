# 对照安装与集成指南（INSTALL）

本指南帮助你把本仓库中的 **OpenAI 跨上游加密上下文（Compaction / Encrypted Content）兼容系统**完整集成到标准 [Wei-Shaw/sub2api](https://github.com/Wei-Shaw/sub2api)（或其他 Go 实现的 OpenAI Responses API 网关）中，并完成单测与线上验证。

---

## 一、前置要求

- Go 1.23+（与目标 `sub2api` 版本一致）
- Redis（用于多实例共享密文签发归属 `openai:compaction-producer:<group>:<digest>` 与会话失效 lineage）
- 目标代码库为标准 `Wei-Shaw/sub2api`（包路径 `github.com/Wei-Shaw/sub2api/internal/service`）

---

## 二、5 步完整安装

### 第 1 步：复制 8 个纯净核心模块
将 `core-modules/` 下的全部 8 个 `.go` 文件复制到目标仓库的 `backend/internal/service/` 目录：
```bash
cp core-modules/*.go <your-sub2api>/backend/internal/service/
```
这 8 个文件**已经移除全部私有分支符号**，零私有业务依赖：
- `openai_compaction_producer.go`
- `openai_compaction_plan_a.go`
- `openai_encrypted_content_lineage.go`
- `openai_encrypted_content_locator.go`
- `openai_encrypted_content_sse_retry.go`
- `openai_encrypted_sticky.go`
- `openai_compact_fallback.go`
- `openai_sticky_compat.go`

### 第 2 步：接入 Redis 签发归属缓存与 Service 字段
1. 参考 [`wiring/redis_compaction_producer_cache.go`](./wiring/redis_compaction_producer_cache.go)，把 `CompactionProducer(...)` 方法添加到 `backend/internal/repository/gateway_cache.go`，并在 `GatewayCache` 接口补上同名签名；
2. 在 `backend/internal/service/openai_gateway_service.go` 的 `OpenAIGatewayService` 结构体中新增：
   ```go
   compactionProducers compactionProducerRegistry
   ```

### 第 3 步：按链路接入调用钩子（Wiring）
严格对照 [`wiring/service_and_handler_wiring.md`](./wiring/service_and_handler_wiring.md) 与 [`wiring/compact_redirect_and_phase_guard.go`](./wiring/compact_redirect_and_phase_guard.go)，依次接入：
1. **Handler 入口**（`openai_gateway_handler.go`）：入站 JSON 重复键检测、显式 compact 流标记、禁止协商后盲目 failover；
2. **HTTP Forward & Passthrough**（`openai_gateway_forward.go`、`openai_gateway_passthrough.go`）：发前预检 `prepareOpenAICompactionPlanAPreflight`、同源 lineage 保护、两段加密重试、显式 compact 协商回退；
3. **响应观察与完成态校验**（`openai_gateway_response_handling.go`）：流式/非流式响应调用 `observeOpenAICompaction` / `observeBufferedOpenAICompactions`，显式 compact 走 `validateExplicitOpenAICompactJSONBody` 与 `openAICompactStreamEvidence`；
4. **WebSocket / HTTP Bridge**（`openai_ws_forwarder_ingress.go`、`openai_ws_forwarder_v2.go`、`openai_ws_http_bridge.go`、`openai_ws_v2_passthrough_adapter.go`）：发帧前预检与流前段加密重试；
5. **调度器与重定向守卫**（`priority_scheduling_fairness.go`、`http_upstream.go`、`openai_http_phase_guard.go`）。

### 第 4 步：配置你的自有上游域名分类与环境变量
1. 打开 `backend/internal/service/openai_compaction_producer.go` 的 `incompatibleOpenAICompaction()` 函数，将 RFC 2606/5737 占位符替换为你的实际渠道域名：
   - **SIWC 格式渠道**（`siwc-compact...`）：替换 `relay-siwc.example.com`
   - **C2C 格式渠道**（`c2c:v<N>:...`）：替换 `relay-c2c-a.example.com` / `relay-c2c-b.example.com`
   - **原生 OpenAI Fernet 渠道**（`gAAAAA...`）：替换 `relay-native-a/b/c.example.com` / `198.51.100.43`
   > 提示：即使不配置静态域名表，只要密文经本网关产出，动态 `compactionProducer` 归属表也会按 `(account_id, host)` 自动识别跨上游切换并降级。
2. 在 `docker-compose.yml`（或运行环境）中配置开关：
   ```yaml
   environment:
     - OPENAI_COMPACTION_PLAN_A_GROUPS=all          # 全分组开启；灰度时可填逗号分隔分组 ID 如 101,102
     - OPENAI_STICKY_ENCRYPTED_LEGACY_READ_GRACE=true
   ```

### 第 5 步：复制回归单测并运行验收
1. 复制 `tests/` 下的 7 个纯 OpenAI 加密回归测试文件到 `backend/internal/service/`：
   ```bash
   cp tests/*.go <your-sub2api>/backend/internal/service/
   ```
2. 执行静态检查与定向回归单测：
   ```bash
   cd <your-sub2api>/backend
   go vet ./internal/service/... ./internal/repository/... ./internal/handler/...
   go test -v ./internal/service -run 'TestOpenAICompaction|TestOpenAIEncrypted|TestOpenAICompactFallback|TestOpenAIStickyCompat|TestV17'
   ```
3. **上线后日志验收**：观察容器日志中出现如下关键字即说明跨上游兼容已生效：
   - `[OpenAICompactionPlanA] event=preflight_foreign_compaction_degrade`（跨源预检降级生效，且同号续聊不出现该日志，即 0 损耗）
   - `invalid_encrypted_content_same_account_retry`（流前段/400 加密报错自动同号自愈）
   - `codex.remote_compact.succeeded`（显式压缩完成态与检查点校验通过）

---

## 三、校验文件完整性

拉取仓库后可执行以下命令校验全部文件 SHA-256：
```bash
shasum -a 256 -c SHA256SUMS
```

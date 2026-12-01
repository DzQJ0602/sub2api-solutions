# Cache Creation Simulation — 完整接线手册（Service / Handler / Bridge / WS / Cache）

本文档列出将 `core-modules/openai_simulate_cache_creation.go` 接入标准 `Wei-Shaw/sub2api` 全链路所需的精确修改点（已剔除与本特性无关的私有分支代码）。

---

## 1. Handler 入口：绑定渠道模型映射（4 处）

在请求完成 `ResolveChannelMappingAndRestrict` 解析后，立即调用 `service.BindCacheCreationBillingMapping(c, channelMapping, reqModel)`，确保即使触发了渠道模型映射，`supportsOpenAISimulatedCacheCreation` 也能按真实结算模型（`BillingModelSource`）校验缓存写入单价：

1. **`backend/internal/handler/openai_chat_completions.go`**（`ChatCompletions`）：
   ```go
   channelMapping, _ := h.gatewayService.ResolveChannelMappingAndRestrict(c.Request.Context(), apiKey.GroupID, reqModel)
   service.BindCacheCreationBillingMapping(c, channelMapping, reqModel)
   ```
2. **`backend/internal/handler/openai_gateway_handler.go`**：
   - `Responses`：`ResolveChannelMappingAndRestrict` 后调用 `service.BindCacheCreationBillingMapping(c, channelMapping, reqModel)`
   - `Messages`：`ResolveChannelMappingAndRestrict` 后调用 `service.BindCacheCreationBillingMapping(c, channelMappingMsg, reqModel)`
   - `ResponsesWebSocket`：首轮建连 `ResolveChannelMappingAndRestrict` 后及后续每轮切换模型回调内均调用 `service.BindCacheCreationBillingMapping(c, mapping, routeModel)`

---

## 2. Service 用量结构体与转发入口

### 2.1 `backend/internal/service/openai_gateway_service.go`
- 在 `OpenAIUsage` 新增：
  ```go
  SimulatedCacheCreation OpenAISimulatedCacheCreationMeta `json:"sub2api_cache_creation_simulation,omitzero"`
  ```
- 在 `OpenAIForwardResult` 新增非导出字段，用于 WS v2 长连接按轮次锁定审计账号：
  ```go
  cacheSimulationTurnAccount *Account
  ```

### 2.2 `backend/internal/service/openai_gateway_forward.go`
在 `Forward()` 计算 `billingModel, upstreamModel` 后注入上下文键：
```go
if account.IsOpenAISimulateCacheCreationEnabled() {
    ctx = context.WithValue(ctx, simulationForwardPriceKey{}, billingModel)
}
```

---

## 3. Responses HTTP / SSE / Passthrough / SSE-to-JSON 链路

### 3.1 `backend/internal/service/openai_gateway_response_handling.go`
- **`handleStreamingResponseWithReasoning`**：在读取到非 `response.failed` / 非 `error` 的 SSE `data:` 行后、`observeOpenAIStreamUsage` 之前改写：
  ```go
  if pendingSSEEventType != "response.failed" && pendingSSEEventType != "error" {
      if transformed, changed := s.simulateUsage(ctx, c, account, dataBytes, originalModel, mappedModel); changed {
          dataBytes = transformed
          data = string(transformed)
          line = "data: " + data
      }
  }
  ```
- **`handleNonStreamingResponse`**：在 `observeBufferedOpenAICompactions` 之前调用：
  ```go
  body, _ = s.simulateUsage(ctx, c, account, body, originalModel, mappedModel)
  ```
- **`handleSSEToJSONWithContext`**：在提取终态事件前调用：
  ```go
  body = s.simulateBufferedSSE(ctx, c, account, body, originalModel, mappedModel)
  ```
- **`openAIUsageFromGJSON` / `mergeOpenAIUsageNonZero` / `mergeOpenAIUsageMissing`**：
  - `openAIUsageFromGJSON` 补充 `SimulatedCacheCreation: parseCacheSimulationMeta(value)` 与 `ImageCacheReadTokens` 解析；
  - `mergeOpenAIUsageNonZero` 与 `mergeOpenAIUsageMissing` 在更新 `CacheCreationInputTokens` 时同步更新 `dst.SimulatedCacheCreation = src.SimulatedCacheCreation`。

### 3.2 `backend/internal/service/openai_gateway_passthrough.go`
与 `openai_gateway_response_handling.go` 对称接入三处：
1. `handleStreamingResponsePassthroughWithImage`（SSE 帧在 `observeOpenAIStreamUsage` 前调用 `s.simulateUsage`）
2. `handleNonStreamingResponsePassthrough`（`body, _ = s.simulateUsage(ctx, c, account, body, originalModel, mappedModel)`）
3. `handlePassthroughSSEToJSONWithContext`（`body = s.simulateBufferedSSE(ctx, c, account, body, originalModel, mappedModel)`）

---

## 4. Chat Completions 与 Messages 桥接链路（含 `apicompat`）

### 4.1 `apicompat` 转换层（参考 `wiring/apicompat_usage_types.go`）
1. `types.go`：
   - 为 `AnthropicUsage`、`ResponsesUsage`、`ChatUsage` 增加 `Sub2APICacheCreationSimulation *CacheCreationSimulationMetadata`；
   - `ResponsesUsage.UnmarshalJSON` 记录 `maskedCacheCreation`（当嵌套别名存在正数缓存写入而被置零遮蔽时，阻止二次模拟）；
   - `ChatUsage.MarshalJSON` 在存在模拟元数据时强制保留 `prompt_tokens_details.cached_tokens`（含 `0` 值）。
2. `responses_to_chatcompletions.go`、`chatcompletions_responses_bridge.go`、`responses_to_anthropic.go`、`chatcompletions_anthropic_bridge.go`、`anthropic_to_responses_response.go`：
   - 在相互转换函数及流式状态机（`ResponsesEventToAnthropicState`、`ChatCompletionsToAnthropicStreamState`、`AnthropicEventToResponsesState`）中透传 `Sub2APICacheCreationSimulation`、`ImageTokens` 与 `CachedTokensDetails`。

### 4.2 Service 桥接调用点
- **`openai_gateway_cc_pipeline.go`**：`scanCCStream` 与 `readCCUpstreamJSONResponse` 接收变长 `models ...string`，在解析前调用 `s.simulateUsage(nil, c, account, payload, models...)`。
- **`openai_gateway_chat_completions.go`**：`handleChatBufferedStreamingResponse` 向 `readOpenAICompatBufferedTerminal` 传入 `billingModel, originalModel, upstreamModel`；`handleChatStreamingResponse` 在 `processDataLine` 中调用 `s.simulateUsage`，并用 `compatResponseUsageSnapshot` 更新 `usage`。
- **`openai_gateway_chat_completions_raw.go`**：`streamRawChatCompletions` 在 `extractCCStreamUsage` 前调用 `s.simulateUsage`；`bufferRawChatCompletions` 在解析前调用 `s.simulateUsage`。
- **`openai_gateway_messages.go`**：`handleAnthropicBufferedStreamingResponse` / `readOpenAICompatBufferedTerminal` / `handleAnthropicStreamingResponse` 透传模型并在解析前调用 `s.simulateUsage`；新增 `compatResponseUsageSnapshot(raw OpenAIUsage, u *apicompat.ResponsesUsage)` 保留托管生图 token 计数并透传 `SimulatedCacheCreation`。
- **`openai_gateway_responses_chat_fallback.go` & `openai_gateway_messages_chat_fallback.go`**：向 `readCCUpstreamJSONResponse` 与 `scanCCStream` 传入 `billingModel, originalModel, upstreamModel`。

---

## 5. 原生 Anthropic 上游桥接链路

覆盖以下三个文件的缓冲与流式路径：
- `backend/internal/service/openai_gateway_responses_anthropic_native.go`
- `backend/internal/service/openai_gateway_chat_completions_anthropic_native.go`
- `backend/internal/service/openai_gateway_messages_anthropic_native.go`

接入方式一致：
1. 将 `account *Account` 传入流式/缓冲组装方法；
2. 声明 `var simulation nativeCacheSimulation`；
3. 在解析 `AnthropicStreamEvent` / 响应体前调用 `simulation.transform(s, ctx, c, account, payload, billingModel, originalModel, upstreamModel)`；
4. 调用 `simulation.resetUsageBuckets(&usage)` 处理跨帧显式归零或回退（例如首帧模拟后，后续 `message_delta` 将 `input_tokens` 下修至保留阈值内或补发真实 `cache_creation_input_tokens`）；
5. 构造 `OpenAIForwardResult` 时通过 `simulation.openAIUsage(&usage)` 附上 `SimulatedCacheCreation`。

---

## 6. WebSocket 全模式链路（含 WS v2 多轮热刷新）

1. **`openai_ws_forwarder_ingress.go` / `openai_ws_forwarder_v2.go` / `openai_ws_http_bridge.go`**：
   - 在解析客户端下发帧前，对上游消息调用 `s.simulateObservedUsage(ctx, c, responseModelObserver, account, msg, originalModel, mappedModel)`。
2. **`openai_ws_v2/passthrough_relay.go` & `openai_ws_v2_passthrough_adapter.go`**（参考 `wiring/ws_v2_relay_hook.go`）：
   - `RelayOptions` 新增 `TransformUpstreamFrame func(msgType coderws.MessageType, payload []byte) []byte`，在向客户端写出前转换帧；
   - Adapter 侧用 `atomic.Pointer[Account]`（`activeAccount`）与 `atomic.Pointer[upstreamResponseModelObserver]`（`turnObserver`）在每次 `BeforeWriteUpstream` 轮次重置，确保既有 WS 长连接无需断开即可热感知数据库/Redis 中账号开关的开启或关闭；
   - `OnTurnComplete` / `UnfinishedTurn` 将 `activeAccount.Load()` 写入 `OpenAIForwardResult.cacheSimulationTurnAccount`，并透传 `turn.Usage.SimulatedCacheCreation`。

---

## 7. 用量入账与结构化审计日志

在 **`backend/internal/service/openai_gateway_usage.go`** 的 `RecordUsage` 完成费用计算后调用：
```go
logOpenAISimulatedCacheCreationUsage(account, result, result.RequestID, firstUsageBillingModel(billingModels), actualInputTokens, usageLog.CacheCreationCost)
```
并补充函数定义：
```go
func logOpenAISimulatedCacheCreationUsage(account *Account, result *OpenAIForwardResult, requestID, model string, billedInput int, cacheCost float64) {
	if latest := result.cacheSimulationTurnAccount; account != nil && latest != nil && latest.ID == account.ID {
		account = latest
	}
	if m := result.Usage.SimulatedCacheCreation; account.IsOpenAISimulateCacheCreationEnabled() && m.Simulated {
		logger.L().Info("openai_usage.cache_creation_simulated",
			zap.String("request_id", requestID),
			zap.Int64("account_id", account.ID),
			zap.String("model", model),
			zap.Int("upstream_input_tokens", m.UpstreamInputTokens),
			zap.Int("upstream_cached_tokens", m.UpstreamCachedTokens),
			zap.Int("upstream_cache_write_tokens", m.UpstreamCacheWriteTokens),
			zap.Int("keep_input_tokens", m.KeepInputTokens),
			zap.Int("simulated_cache_write_tokens", m.SimulatedCacheWriteTokens),
			zap.Int("billed_input_tokens", billedInput),
			zap.Float64("cache_creation_cost", cacheCost),
		)
	}
}
```

---

## 8. 账号配置校验与 Redis 调度缓存白名单（参考 `wiring/account_extra_and_cache_wiring.go`）

1. **`admin_account.go`**：
   - `CreateAccount`：调用 `NormalizeCacheSimulationExtra(accountExtra)`；
   - `UpdateAccount`：调用 `normalizeOpenAISimulateCacheCreationUpdateExtra(account, input, normalizedExtra)`（保护未在编辑表单中回传的既有开关）；
   - `BulkUpdateAccounts`：调用 `NormalizeCacheSimulationExtra(input.Extra)` 防止批量修改绕过类型与 `[0, 1024]` 范围校验。
2. **`account_repo.go`**：在 `Create`、`updateAccount`、`UpdateExtra`、`BulkUpdate` 入口调用 `service.NormalizeCacheSimulationExtra(...)`。
3. **`account_codex_snapshot.go`**：在 `UpdateCodexUsageSnapshot` 写入前调用 `service.NormalizeCacheSimulationExtra(display)`。
4. **`scheduler_cache.go`**：在 `filterSchedulerExtra` 白名单加入 `service.OpenAISimulateCacheCreationExtraKey` 与 `service.OpenAISimulateCacheCreationKeepInputExtraKey`。

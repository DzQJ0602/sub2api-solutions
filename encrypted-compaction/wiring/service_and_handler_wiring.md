# 全链路标准接线对照手册（Wiring Guide）

本文档列出将 `core-modules/` 8 个纯加密/解码模块接入标准 [Wei-Shaw/sub2api](https://github.com/Wei-Shaw/sub2api)（或任意 OpenAI Responses API 网关）所需的**全部调用点与接线模板**。全篇不含任何私有业务模块依赖。

---

## 1. 存储与服务结构体（必选，缺了无法编译）

### 1.1 `backend/internal/repository/gateway_cache.go`
直接合并 [`wiring/redis_compaction_producer_cache.go`](./redis_compaction_producer_cache.go) 中的 `CompactionProducer(...)` 方法到 `gatewayCache`，并在 `GatewayCache` 接口（`internal/service/`）中增加对应方法签名：
```go
CompactionProducer(ctx context.Context, group int64, digest string, observed *CompactionProducer) (CompactionProducer, error)
```

### 1.2 `backend/internal/service/openai_gateway_service.go`
在 `OpenAIGatewayService` 结构体中添加本地并发归属注册表（与 Redis 双写/兜底）：
```go
type OpenAIGatewayService struct {
    compactionProducers compactionProducerRegistry
    // ... 原有字段 ...
}
```

---

## 2. 入口 Handler 接线（`backend/internal/handler/openai_gateway_handler.go`）

### 2.1 入站原始 JSON 重复键防护（在任何 body 改写前执行）
当请求路径包含 `compaction` 或 `\u` 转义字符时，先校验原始入站 JSON 是否存在重复键；存在重复键时标记禁止合成降级，防止畸形报文绕过密文预检：
```go
if (bytes.Contains(body, []byte("compaction")) || bytes.Contains(body, []byte(`\u`))) && !hasUniqueJSONMembers(body) {
    service.SetOpenAIRawRequestDisallowSynthetic(c, true)
}
```

### 2.2 显式 `/v1/responses/compact` 客户端流模式标记
在 `normalizeOpenAIResponsesCompactRequest` 中，如果客户端显式请求了 `stream: true`，记录标记供协商回退时保持流/非流协议一致：
```go
if stream, valid := parseOpenAICompatibleStream(body); valid && stream {
    service.MarkOpenAICompactNegotiationClientStream(c)
}
```

### 2.3 禁止压缩协商或已提交响应错误跨号 Failover
在 `openAIForwardMayFailover` 入口增加守卫：
```go
if c == nil || c.Writer == nil || service.IsResponseCommitted(c) || service.IsOpenAICompactRouteNegotiated(c) {
    return false
}
```

---

## 3. HTTP 普通转发链路（`backend/internal/service/openai_gateway_forward.go`）

### 3.1 发前跨源预检降级（Preflight）
在构造上游请求之前执行跨源预检；若发现全部为异源密文且无可见历史/摘要，直接返回 400 `compaction_history_required`（不白发上游）：
```go
if preflightBody, preflightChanged, preflightErr := s.prepareOpenAICompactionPlanAPreflight(
    ctx,
    lineageGroupID,
    account,
    body,
    openAICompactionWire{
        ambiguous: OpenAIRawRequestDisallowSynthetic(c),
        lineage:   func() string { return openAIEncryptedLineageKey(c, account.ID, sessionHash) },
    },
); preflightErr != nil {
    c.JSON(http.StatusBadRequest, gin.H{"error": gin.H{"code": "compaction_history_required", "message": preflightErr.Error()}})
    return nil, preflightErr
} else if preflightChanged > 0 {
    body = preflightBody
}
```

### 3.2 会话级失效密文预剥离（保护同源密文）
读取会话已记录的失效密文 lineage 时，先经 `protectOwnedCompactionLineage` 过滤，确保同源账号自己签发的密文不会被陈旧失效记录误剥：
```go
if store := s.getOpenAIWSStateStore(); store != nil && store.HasAnySessionInvalidEncryptedContent() {
    keys := s.protectOwnedCompactionLineage(
        ctx, lineageGroupID, account.ID,
        filterOpenAIPlanALineageDigests(lineageGroupID, store.GetSessionInvalidEncryptedContentDigests(lineageGroupID, lineageKey)),
    )
    if len(keys) > 0 {
        body, _ = s.stripSessionInvalidEncryptedContentLogged(body, keys, "http_encrypted_lineage_strip", account.ID, 0)
    }
}
```

### 3.3 HTTP 400 与 SSE 流前段的两段加密同号重试
1. 第 1 次遇到 `invalid_encrypted_content`（且下游未写出输出、上游未产生 output_tokens）：调用 `newOpenAIEncryptedAttemptRetryForGroup(lineageGroupID, body, rejection)` 剥离可选推理/工具密文并同号重试；
2. 若在 Plan A 开启的分组中仍被拒，允许第 2 次降级压缩项（`retry.degradedCompaction == true`）后同号重试；
3. 显式 `/v1/responses/compact` 遇到路由缺失错误码（如 404/route_not_found）时，调用 `prepareOpenAICompactRouteFallback(...)` 协商切换为 `/v1/responses` + `compaction_trigger` 流式压缩。

---

## 4. Passthrough 透传链路（`backend/internal/service/openai_gateway_passthrough.go`）

与 HTTP 转发对称，接入 4 个钩子：
1. **发前预检**：在 `buildUpstreamRequestOpenAIPassthrough` 前调用 `prepareOpenAICompactionPlanAPreflight(...)` 与 `protectOwnedCompactionLineage(...)`；
2. **显式 Compact 重定向禁用**：在透传上下文中对显式 `/responses/compact` 禁用 3xx 重定向，并在 `resp.StatusCode` 落入 `3xx` 时调用 `handleExplicitOpenAICompactUnexpectedRedirect(...)`；
3. **4xx/5xx 加密重试与路由协商**：当 `isOpenAIEncryptedHTTPRejection(resp.StatusCode, probeBody)` 为真且下游未写出输出时，调用 `newOpenAIEncryptedAttemptRetryForGroup(...)` 执行同号重试；当显式 compact 命中路由不存在时调用 `prepareOpenAICompactRouteFallback(...)`；
4. **流式/非流式响应观察**：
   - SSE 每帧读取后调用 `s.observeOpenAICompaction(ctx, groupID, account, dataBytes, eventType)`，并在显式 compact 流中用 `openAICompactSSEDataJoiner` + `openAICompactStreamEvidence` 聚合验证完成态与有效密文检查点；
   - 非流式 JSON 响应完成后调用 `s.observeBufferedOpenAICompactions(ctx, groupID, account, respBody)`，显式 compact 调用 `validateExplicitOpenAICompactJSONBody(respBody, IsOpenAICompactRouteNegotiated(c))` 与 `finishNegotiatedOpenAICompact(...)`。

---

## 5. 响应处理模块（`backend/internal/service/openai_gateway_response_handling.go`）

1. **流式响应（`handleStreamingResponse`）**：
   - 每收到 `response.completed` / `response.done` / `response.output_item.added` / `response.output_item.done` 帧时，调用 `s.observeOpenAICompaction(ctx, groupID, account, dataBytes, eventType)` 记录新签发的密文归属；
   - 在显式/协商 compact 流中使用 `openAICompactStreamEvidence` 追踪每个 item 的最终完成状态，防止无有效密文的假完成响应放行给客户端；
2. **非流式响应（`handleNonStreamingResponse`）**：
   - 解析出有效响应后调用 `s.observeBufferedOpenAICompactions(ctx, groupID, account, respBody)`；
   - 显式 compact 响应在缺少 `usage` 但携带有效加密检查点时，允许进入 `validateExplicitOpenAICompactJSONBody` 校验，不误判为 502。

---

## 6. WebSocket / HTTP Bridge 链路

在以下 4 个文件的发送前与响应观察处对称接入：
- `internal/service/openai_ws_forwarder_ingress.go`：发帧前调用 `prepareOpenAICompactionPlanAPreflight(...)`；
- `internal/service/openai_ws_forwarder_v2.go`：携带加密推理/压缩且开启 Plan A 时暂缓刷出空 SSE 首事件（`flushEarlyEvents = ... && !planAEncrypted`），以便流前段 `invalid_encrypted_content` 能无感同号重试；响应完成帧调用 `observeOpenAICompaction(...)`；
- `internal/service/openai_ws_http_bridge.go`：桥接请求发前调用 `prepareOpenAICompactionPlanAPreflight(...)`，允许两段压缩降级重试；
- `internal/service/openai_ws_v2_passthrough_adapter.go`：透传前调用 `prepareOpenAICompactionPlanAPreflight(...)`，并同步支持两段重试。

---

## 7. 调度粘性与重定向/超时守卫

1. **调度器粘性保护（`internal/service/priority_scheduling_fairness.go`）**：
   在判断是否允许打断粘性会话（sticky escape）时增加：
   ```go
   (req.EncryptedReasoning && isOpenAICompactionPlanAEnabledPtr(req.GroupID))
   ```
   使携带加密推理/压缩上下文的会话尽量固定在原签发账号上（减少不必要的跨号降级）。
2. **显式 Compact 重定向与首包超时保护**：
   参考 [`wiring/compact_redirect_and_phase_guard.go`](./compact_redirect_and_phase_guard.go)，在 `http_upstream.go` 的 `CheckRedirect` 与 `openai_http_phase_guard.go` 的 `handleOpenAIHTTPPhaseError` 中接入禁止重定向和禁止超时盲目跨号切流保护。

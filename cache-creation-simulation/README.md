# Sub2API OpenAI 模拟缓存创建（Simulated Cache Creation）独立完整模块

本模块面向 [Wei-Shaw/sub2api](https://github.com/Wei-Shaw/sub2api)（遵循 **LGPL-3.0** 协议），为只上报 `input_tokens` 与 `cached_tokens`、不上报 `cache_write_tokens` 的第三方 OpenAI 兼容上游提供**账号级可控的“模拟缓存创建”能力**：在完整保留上游原始测量并显式披露调整明细的前提下，将未命中缓存的新增文本输入（保留前 `3` tokens，可通过 `openai_simulate_cache_creation_keep_input` 配置 `0–1024`）按官方 `1.25×` 缓存写入单价计费，并同步注入 Responses / Chat Completions / Messages / WebSocket 响应负载与用量账单。

> **纯净开源 & 脱敏声明**：
> - 本目录已剥离所有私有分支耦合模块与真实生产环境信息，**不包含**任何真实服务器 IP、私有上游域名、真实账号/分组 ID 或密钥凭证。

---

## 一、核心设计：显式 `1.25×` 官价口径 + 元数据/审计双披露

与部分第三方上游直接回传缓存创建不同，当某 OpenAI API Key 账号仅开启 `extra.openai_simulate_cache_creation = true` 时，本模块遵循两条透明原则：

1. **客户端响应保留总输入并显式标注调整来源**：
   - 对 OpenAI Responses / Chat Completions 格式：保持外层 `input_tokens` / `prompt_tokens` 的含缓存总输入语义，同时写入 `*_details.cached_tokens`（零值显式输出以兼容严格反序列化客户端）与 `*_details.cache_write_tokens`；
   - 对 Anthropic Messages 格式：将未命中缓存的非保留输入拆入 `cache_creation_input_tokens`，`input_tokens` 设为保留值（默认 `3`），不填 `ephemeral_5m_input_tokens` / `ephemeral_1h_input_tokens`；
   - 所有受影响响应均额外附带显式元数据节点 `sub2api_cache_creation_simulation`：
     ```json
     {
       "simulated": true,
       "keep_input_tokens": 3,
       "simulated_cache_write_tokens": 1817,
       "upstream_input_tokens": 200604,
       "upstream_cached_tokens": 198784,
       "upstream_cache_write_tokens": 0
     }
     ```
2. **后台账单与结构化审计日志双轨留痕**：
   - `usage_logs` 落库：`input_tokens = keep`、`cache_creation_tokens = simulated_cache_write_tokens`、`cache_read_tokens = upstream_cached_tokens`、`cache_creation_5m_tokens = 0`、`cache_creation_1h_tokens = 0`，按模型实际有效定价（含长上下文 `>272K` 阶梯）自动计算 `cache_creation_cost`；
   - 网关日志：每笔模拟计费请求均记录一条结构化审计日志 `openai_usage.cache_creation_simulated`（含 `request_id`、`account_id`、`model`、`upstream_input_tokens`、`upstream_cached_tokens`、`keep_input_tokens`、`simulated_cache_write_tokens`、`billed_input_tokens`、`cache_creation_cost`）。

---

## 二、8 项关键安全守卫（Fail-Closed）

1. **零缓存写入单价模型强制跳过（防免费漏洞）**：仅当解析后的结算模型及响应声明模型同时满足 `BillingMode == token` 且 `CacheCreationPricePerToken > 0` 时才触发模拟；遇到无缓存写入单价的小模型/老模型（`CacheCreationPricePerToken == 0`）或按次计费模式时，**直接透传原值**。
2. **跨帧响应模型一致性观察**：同一流式请求中，若早期事件帧（如 `response.created`）声明了零写价模型或与后续帧冲突，终态帧即使省略 `model` 字段也会 fail-closed 跳过模拟。
3. **上游真实写入幂等保护（含遮蔽别名识别）**：若上游自身返回了任何正数缓存写入字段（含 `cache_write_tokens`、`cache_creation_input_tokens`、`ephemeral_5m/1h` 或已被嵌套零值遮蔽的正值别名 `maskedCacheCreation`），自动跳过二次模拟。
4. **多 `usage` 对象原子一致性**：若同一 JSON 同时存在 `response.usage`、`usage`、`data.response.usage`、`data.usage` 等多处用量节点，必须全部对象字段值一致且全部满足触发条件才同步改写，绝不部分改写导致客户端与计费对账不一致。
5. **错误/失败响应跳过守卫**：遇到 `type == "error"`、`type == "response.failed"`、`status == "failed"` 或任意非空 `error` 对象/字符串时严格跳过。
6. **图片输入 Token 精准扣减**：优先从 `input_tokens_details.image_tokens` 及 `tool_usage.image_gen` 扣除未命中缓存的图片输入 Token，仅对剩余纯文本输入执行拆分，避免把图片输入误算进缓存创建。
7. **WebSocket v2 长连接按轮热刷新**：通过 `atomic.Pointer[Account]` 与每轮重置的 `turnObserver`，已建立的 WS v2 透传长连接无需断开即可实时感知账号开关变更并锁定本轮审计账号。
8. **Anthropic 原生流式跨帧回退**：若 `message_start` 先触发模拟而后续 `message_delta` 显式下修 `input_tokens` 至阈值以内或补发真实 `cache_creation_input_tokens`，`nativeCacheSimulation` 会自动回滚模拟并清零临时写入计数。

---

## 三、目录结构

```text
cache-creation-simulation/
├── README.md                                       # 本文档：核心原理、安全守卫与模块索引
├── INSTALL.md                                      # 5 步对照集成与测试验收指南
├── MAINTENANCE.md                                  # 生产业务维护手册（上线前核查、快照、原子启用、Redis 收敛、计费巡检、秒级回滚）
├── core-modules/
│   └── openai_simulate_cache_creation.go           # 核心模拟引擎、价格/安全守卫、多负载改写与 Anthropic 原生流式状态机
├── wiring/
│   ├── apicompat_usage_types.go                    # apicompat 元数据结构、maskedCacheCreation 防护与 ChatUsage 序列化参考
│   ├── account_extra_and_cache_wiring.go           # 账号 Extra 参数校验与 Redis 调度缓存白名单参考
│   ├── ws_v2_relay_hook.go                         # WS v2 passthrough_relay 帧转换钩子与跨轮汇总参考
│   └── service_and_handler_wiring.md               # 全链路 8 层逐文件精确接线说明书
├── tests/
│   ├── openai_simulate_cache_creation_test.go      # 核心计量、线协议、apicompat、配置校验、单价守卫与批量更新单测
│   ├── openai_simulate_cache_creation_audit_test.go# 跨帧模型、包装用量、Anthropic 原生流式下修、WS v2 热刷新与多对象原子性单测
│   ├── cache_simulation_delta_test.go              # Anthropic 流式 delta 元数据保留单测
│   ├── scheduler_cache_simulation_test.go          # Redis 调度缓存白名单与 Codex 快照写入校验单测
│   └── ws_v2_cache_simulation_test.go              # WS v2 底层帧变换与用量解析单测
└── ops/
    ├── enable_accounts.sql                         # 原子启用账号 + 分组排除防误伤 + scheduler_outbox 投递模板
    ├── rollback_accounts.sql                       # 无需重启的秒级原子回滚 SQL 模板
    ├── verify_convergence.py                       # 只读 PG + Redis 四点收敛校验脚本（严禁输出凭证）
    └── verify_billing_audit.sql                    # 实流量 1.25x 计费与异常零元巡检 SQL
```

---

## 四、账号级配置开关

在账号 `extra` JSONB 中配置（支持管理员单账号编辑、批量编辑、Codex 快照合并与数据库原子更新）：

| 键名 | 类型 / 范围 | 默认值 | 说明 |
|---|---|---|---|
| `openai_simulate_cache_creation` | `bool` | `false` | 开启后仅对 `platform = 'openai'` 账号生效 |
| `openai_simulate_cache_creation_keep_input` | `int` (`0–1024`) | `3` | 模拟拆分后保留计入普通输入的未命中文本 Token 数 |

---

## 五、已知边界

- 仅当目标账号绑定了有效的模型定价卡且 `CacheCreationPricePerToken > 0` 时生效；若未配置或单价为 `0`，请求保持原样透传。
- 本模块仅负责站内用量拆分展示与官方口径 `1.25×` 计费；上游对你的真实采购账单仍取决于上游实际计价，如需保持采购成本统计按上游口径计算，请确保账号 `cost_multiplier` 配置与自身财务口径匹配。

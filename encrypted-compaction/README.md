# Sub2API OpenAI 跨上游加密上下文（Compaction / Encrypted Content）全量兼容开源版

本仓库**全量开源** OpenAI Responses API（`compaction`、`reasoning.encrypted_content`、`/v1/responses/compact`）的**跨上游密文识别、归属追踪、预检降级、同号自愈与压缩校验完整方案**（基于 [Wei-Shaw/sub2api](https://github.com/Wei-Shaw/sub2api) 衍生改造，遵循 **LGPL-3.0** 协议）。

> **纯净开源 & 零泄露声明**：
> - 本仓库**仅包含纯 OpenAI 加密/解码兼容系统本身**（核心算法 + 标准接线层 + 7 套完整回归单测 + 对照安装手册），不含任何私有业务模块；
> - 已彻底清除全部真实服务器 IP、私有上游域名、账号名称/ID、邮箱与密钥，所有示例上游均使用 RFC 2606（`*.example.com`）与 RFC 5737（`198.51.100.43`）占位符。

---

## 一、核心工作原理（5 层机制，不解密即可跨渠道安全混用）

多上游 OpenAI 账号池混用时，不同渠道（官方 OAuth、原生 API Key、第三方专有压缩中转）使用各自独立的加密密钥与密文封装格式。一旦同一会话跨上游切号，目标上游无法解密前序上游签发的密文，就会返回 `400 invalid_encrypted_content` 导致整段对话中断。

本方案**无需持有任何上游私钥，也不破解密文**，通过 5 层网关能力实现跨上游无缝混用：

1. **密文结构校验（无需私钥）**：区分原生 OpenAI Fernet（`gAAAAA...`，去尾 `=` 长度 ≥ 98）、C2C 专有封装（`c2c:v<N>:...`）、SIWC 专有封装（`siwc-compact...`），并拦截空值/占位符/非法字符与畸形 JSON 重复键；
2. **签发归属追踪（Producer Tracking）**：上游在普通响应、SSE 流或 `/v1/responses/compact` 返回密文时，按密文摘要写入 Redis + 内存双层归属表 `(account_id, host)`（`SetNX` 防覆盖）；
3. **发前跨源预检降级（Preflight Foreign Compaction Degrade）**：
   - **同号同源续聊**：**0 降级**，原样透传加密压缩上下文；
   - **跨上游切号**：保留 `summary` 明文摘要（无摘要时替换为安全占位提示），剥离异源 `encrypted_content` 与跨源 `previous_response_id`，并自动修复孤儿工具输出；
   - **单会话多跳串联**：如 `上游A → 上游B → 上游C → 上游A`，切回 `上游A` 时精准只保留 `上游A` 自己签发的密文，其余异源密文自动降级；
4. **运行期两段自愈与会话 Lineage 记忆**：未命中预检时，若上游在下游未输出前返回 `invalid_encrypted_content`，自动按报错定位剥离失效密文并在同号内最多执行两段安全重试，同时写入会话级失效 `lineage` 避免后续轮次重复触发；
5. **显式 `/v1/responses/compact` 严格校验与防误切号**：校验完成态、错误信封与有效密文检查点，支持路由缺失时的安全流式协商，并禁止异常状态下盲目跨号漂移重试导致重复计费。

---

## 二、仓库完整目录（完全体：算法 + 接线 + 单测 + 安装指南）

```text
.
├── README.md                                        # 本文档：架构原理、完整目录、配置与排查手册
├── INSTALL.md                                       # 手把手 5 步对照安装与验证指南
├── LICENSE                                          # GNU LGPL-3.0 开源协议
├── COPYING                                          # GNU GPL-3.0 配套协议文本
├── NOTICE                                           # 上游版权与脱敏声明
├── SHA256SUMS                                       # 全仓库文件 SHA-256 校验清单
├── core-modules/                                    # 8 个零私有依赖的核心 Go 算法模块（backend/internal/service/）
│   ├── openai_compaction_producer.go                # 密文格式校验、签发归属追踪、发前跨源预检降级
│   ├── openai_compaction_plan_a.go                  # 分组/全局开关、安全降级改写、孤儿工具输出修复、两段重试
│   ├── openai_encrypted_content_lineage.go          # 自包含密文报错判定、密文摘要、会话失效 lineage、工具输出恢复
│   ├── openai_encrypted_content_locator.go          # 上游加密报错定位、JSON 歧义/重复键防护、报错脱敏
│   ├── openai_encrypted_content_sse_retry.go        # SSE 流内 invalid_encrypted_content 判定与恢复信号
│   ├── openai_encrypted_sticky.go                   # 加密上下文检测与粘性亲和标记
│   ├── openai_compact_fallback.go                   # 显式 /responses/compact 校验、协商回退、SSE 帧证据聚合
│   └── openai_sticky_compat.go                      # 粘性会话哈希派生与旧加密读取兼容开关
├── wiring/                                          # 纯净标准接线层（0 私有业务代码）
│   ├── redis_compaction_producer_cache.go           # Redis SetNX/Get 签发归属缓存实现（对应 gateway_cache.go）
│   ├── compact_redirect_and_phase_guard.go          # 显式 /responses/compact 重定向与超时终态保护
│   └── service_and_handler_wiring.md                # Handler / HTTP / Passthrough / SSE / WS / 调度全链路精确接线模板
└── tests/                                           # 7 套纯净 OpenAI 加密/压缩全量回归单测
    ├── openai_compaction_producer_test.go           # 跨上游预检、多跳、JSON 歧义、SSE 帧证据、显式 compact 回归单测
    ├── openai_compaction_plan_a_test.go             # 开关灰度、预检降级、两段恢复、粘性防抢占单测
    ├── openai_compact_fallback_test.go              # /responses/compact 协商回退与模型映射单测
    ├── openai_encrypted_content_lineage_test.go     # 会话失效 lineage 追踪/剥离与工具输出恢复单测
    ├── openai_encrypted_content_sse_retry_test.go   # SSE 流前段加密报错重试单测
    ├── openai_encrypted_sticky_test.go              # 加密上下文粘性检测单测
    └── openai_sticky_compat_test.go                 # 粘性哈希兼容读取单测
```

---

## 三、快速接入

完整逐文件安装与测试步骤请直接阅读 **[INSTALL.md](./INSTALL.md)** 与 **[wiring/service_and_handler_wiring.md](./wiring/service_and_handler_wiring.md)**。

### 核心环境变量

| 环境变量 | 推荐值 | 说明 |
|---|---|---|
| `OPENAI_COMPACTION_PLAN_A_GROUPS` | `all`（或灰度分组 ID 如 `101,102`） | 开启跨上游预检降级、两段加密恢复与加密粘性保护；填 `off` 或留空关闭。 |
| `OPENAI_STICKY_ENCRYPTED_LEGACY_READ_GRACE` | `true` | 平滑兼容旧版粘性会话哈希键读取。 |

### 上游域名占位替换表（`core-modules/openai_compaction_producer.go`）

| 占位符 | 渠道类型 | 兼容密文格式 |
|---|---|---|
| `relay-siwc.example.com` | SIWC 专有压缩格式中转 | 仅接受 `siwc-compact...` |
| `relay-c2c-a.example.com`、`relay-c2c-b.example.com` | C2C 专有压缩格式中转 | 仅接受 `c2c:v<N>:...` |
| `api.openai.com` / OAuth / `relay-native-a/b/c.example.com` / `198.51.100.43` | 原生 OpenAI Fernet 渠道 | 仅接受 `gAAAAA...`（去尾 `=` 长度 ≥ 98） |

### 关键排查日志

| 日志关键字 | 含义 |
|---|---|
| `[OpenAICompactionPlanA] event=preflight_foreign_compaction_degrade` | 发前预检命中异源密文并安全降级，包含 `kept_digests`（保留的同源密文摘要）与 `degraded_digests`（降级的异源密文摘要）。 |
| `invalid_encrypted_content_lineage_mark` | 上游拒绝指定密文，已写入会话失效 lineage 供后续请求提前剥离。 |
| `invalid_encrypted_content_same_account_retry` | 未向下游输出前，自动剥离失效密文并在同号内重试成功。 |
| `codex.remote_compact.succeeded` | 显式 `/v1/responses/compact` 完成态与密文检查点校验通过。 |
| `Upstream encrypted content error (details redacted)` | 脱敏后的加密报错日志（避免明文或密文落盘）。 |

---

## 四、已知边界

1. **工具输出密文在 SSE 流中段报错**：部分上游先吐出 HTTP 200 SSE 流头，随后才在流中段返回 `Encrypted function output content could not be decrypted or decoded.`，此时流头已发出无法中途无感重放（可扩展工具输出密文的发前归属预检或流前缓冲解决）。
2. **超大上下文长等待后返回 HTTP 400**：上游等待超时期间若触发保活头写出或客户端断连，安全门禁会跳过同号重试。
3. **上游服务端持久化续接限制（`unsupported_persisted_item_context`）**：若第三方上游后端引擎本身不支持用 `previous_response_id` 重放含压缩/隐藏推理的持久化响应，纯增量续接无法靠网关无损补齐历史，需由上游修复或客户端改用无状态全量 `input`。

---

## 五、开源协议

本项目基于 **GNU Lesser General Public License v3.0 (LGPL-3.0)** 开源，详见 [LICENSE](../LICENSE)、[COPYING](../COPYING) 与 [NOTICE](../NOTICE)。

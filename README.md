# Sub2API 解决集合（Sub2API Solutions）

本仓库收录面向 [Wei-Shaw/sub2api](https://github.com/Wei-Shaw/sub2api)（OpenAI Responses / Chat Completions / Messages / WebSocket 网关）的**独立、可按需移植、已完整脱敏**的生产级增强方案集合。所有方案均遵循 **LGPL-3.0** 协议，剥离私有业务依赖与生产敏感信息，并配套接线手册、回归单测与业务运维脚本。

> **开源与零泄露声明**：
> - 仓库中不包含任何真实服务器 IP、生产上游域名、真实账号/分组 ID、用户数据、API Key 或密码；
> - 示例域名与地址均采用 RFC 2606（`*.example.com`）与 RFC 5737（`198.51.100.43`）占位。

---

## 一、解决集合总览

| 模块目录 | 解决的问题 | 核心交付物 | 协议 |
|---|---|---|---|
| **[`encrypted-compaction/`](./encrypted-compaction/)** | **OpenAI 跨上游加密上下文兼容**<br>解决多上游混用时 `compaction` / `reasoning.encrypted_content` / `/v1/responses/compact` 因私钥不互通导致的 `400 invalid_encrypted_content` 中断问题 | 8 个纯净核心 Go 模块 + 3 个接线文件 + 7 套回归单测 + `INSTALL.md` | LGPL-3.0 |
| **[`cache-creation-simulation/`](./cache-creation-simulation/)** | **OpenAI 模拟缓存创建（显式 `1.25×` 官价口径）**<br>为仅返回 `input_tokens` / `cached_tokens` 的第三方上游提供账号级可控模拟缓存创建、响应注入、账单结算与热运维工具 | 核心引擎 Go 模块 + 4 个接线文件（覆盖 Handler/HTTP/SSE/Bridge/Native Anthropic/WS v2/Cache） + 5 套回归单测 + `INSTALL.md` + `MAINTENANCE.md` + 4 个运维 SQL/脚本 | LGPL-3.0 |

---

## 二、快速导航

### 1. OpenAI 跨上游加密上下文兼容（[`encrypted-compaction/`](./encrypted-compaction/)）
- 文档与使用目录：[encrypted-compaction/README.md](./encrypted-compaction/README.md)
- 对照安装与单测验收：[encrypted-compaction/INSTALL.md](./encrypted-compaction/INSTALL.md)
- 核心接线模板：[encrypted-compaction/wiring/service_and_handler_wiring.md](./encrypted-compaction/wiring/service_and_handler_wiring.md)

### 2. OpenAI 模拟缓存创建（[`cache-creation-simulation/`](./cache-creation-simulation/)）
- 原理、安全守卫与开关说明：[cache-creation-simulation/README.md](./cache-creation-simulation/README.md)
- 对照安装与单测验收：[cache-creation-simulation/INSTALL.md](./cache-creation-simulation/INSTALL.md)
- **生产业务维护与回滚手册**：[cache-creation-simulation/MAINTENANCE.md](./cache-creation-simulation/MAINTENANCE.md)
- 全链路接线手册：[cache-creation-simulation/wiring/service_and_handler_wiring.md](./cache-creation-simulation/wiring/service_and_handler_wiring.md)

---

## 三、通用维护原则

1. **按模块独立集成**：两个模块相互解耦，可只取其中之一接入你的 `sub2api` 分支，也可按各自 `INSTALL.md` 一并集成。
2. **文件完整性校验**：仓库根目录提供统一 [`SHA256SUMS`](./SHA256SUMS)，拉取或二次归档后可执行：
   ```bash
   shasum -a 256 -c SHA256SUMS
   ```
3. **开源合规**：两个模块均基于 [Wei-Shaw/sub2api](https://github.com/Wei-Shaw/sub2api) 衍生改造，遵循 **GNU Lesser General Public License v3.0 (LGPL-3.0)**，详见 [LICENSE](./LICENSE)、[COPYING](./COPYING) 与 [NOTICE](./NOTICE)。

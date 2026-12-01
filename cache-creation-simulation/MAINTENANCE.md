# 模拟缓存创建 — 生产业务维护手册（MAINTENANCE）

本手册规范在生产环境中**安全启用、扩量、巡检与秒级回滚** `openai_simulate_cache_creation` 的标准运维流程（**热更新生效，全程无需重启容器**）。

---

## 一、安全红线

1. **严禁直接暴露或打印凭据**：所有查询、快照脚本不得输出或落盘 `accounts.credentials`、`api_key`、`refresh_token` 等字段；快照文件必须设为 `chmod 0600`。
2. **禁止同时修改无关调度状态**：批量开启缓存创建时，保持既有账号的 `status`、`schedulable`、`openai_apikey_responses_websockets_v2_mode` 等字段原样不动（例如已暂停的备用账号保持 `schedulable = false`）。
3. **显式排除豁免分组**：通过 `NOT EXISTS` 子句严格排除不应叠加 `1.25×` 缓存写入计费的专组或特殊低价组，并核实不存在横跨豁免组与普通组的混合绑定账号。
4. **先核定价再开开关**：新接入上游/模型前，必须确认对应模型具备有效正数缓存写入单价且分组/渠道未把 `cache_write_price` 覆写为 `0`。

---

## 二、上线前前置核查（Pre-Flight）

1. **确认运行镜像版本与服务健康**：
   ```bash
   curl -fsS http://127.0.0.1:8080/readyz
   ```
2. **核查目标账号清单、分组归属与是否存在混合绑定**：
   - 在 PostgreSQL 中查询 `platform = 'openai'` 且 `deleted_at IS NULL` 的目标上游账号；
   - 核对是否存在影子子账号（`parent_account_id IS NOT NULL`）或同时绑定在豁免分组与普通分组的账号；
   - 核对目标分组的 `model_pricing` 与 `channel_groups` / `channel_model_pricing`，确保无 `cache_write_price = 0` 的覆盖项。
3. **保存无凭证变更前快照（`chmod 0600`）**：
   - 按账号导出仅含 `id`、`name`、`platform`、`type`、`extra` 与 `snapshot_at_utc` 的 JSON 文件（严禁包含 `credentials`）。

---

## 三、原子启用与 Redis 四点收敛校验

1. **记录更新前基准**：
   - 记录 Redis 中当前 `sched:meta:rev:openai` 与 `sched:outbox:watermark`，并记录当前 UTC 时间戳 `T0`。
2. **执行原子更新 + Outbox 投递**：
   - 参考 [`ops/enable_accounts.sql`](./ops/enable_accounts.sql)，在单个 `WITH changed AS (UPDATE accounts ... RETURNING id) INSERT INTO scheduler_outbox ... RETURNING id, account_id, payload` 事务中写入 `"openai_simulate_cache_creation": true` 并投递 `account_changed` 事件。
   - 核对返回的 `outbox_id` 行数与目标账号集合完全一致。
3. **执行 Redis 4 点收敛与全库共检**：
   ```bash
   python3 ./ops/verify_convergence.py \
     --accounts 1001,1002 \
     --exclude-accounts 1003 \
     --outbox-id <MAX_OUTBOX_ID> \
     --rev-before <REV_BEFORE>
   ```
   确认全部满足以下 4 个条件：
   1. `sched:acc:<id>` 的 `Extra.openai_simulate_cache_creation == true`；
   2. `sched:meta:<id>` 的 `Extra.openai_simulate_cache_creation == true`；
   3. `sched:meta:rev:openai` 较更新前发生变更；
   4. `sched:outbox:watermark >= <MAX_OUTBOX_ID>`，且豁免账号保持 `null`、各账号 `schedulable` 与更新前一致。

---

## 四、实流量计费与日志验收

收敛后等待约 30 秒真实流量进入，按 [`ops/verify_billing_audit.sql`](./ops/verify_billing_audit.sql) 与容器日志做三项核验：

1. **在途窗口说明**：`T0` 前已经发起、但在 `T0` 后才完成的少量跨秒在途长请求（`created_at - duration_ms < T0`）仍按旧状态结算属正常现象；收敛后新发起的请求应 **100% 命中模拟**（除非该请求模型无缓存写入单价或上游已真实返回缓存写入）。
2. **`usage_logs` 口径核对**：
   - `input_tokens == keep`（默认 `3`）；
   - `cache_creation_tokens > 0`；
   - `cache_creation_5m_tokens == 0` 且 `cache_creation_1h_tokens == 0`；
   - `zero_cost_anom == 0`（无 `cache_creation_tokens > 0` 但 `cache_creation_cost <= 0` 的异常）；
   - `cache_creation_cost / cache_creation_tokens` 精确匹配模型基准写入单价（含长上下文 `>272K` 倍率）。
3. **容器日志核对**：
   - `docker logs --since <T0> sub2api` 中出现对应账号的 `openai_usage.cache_creation_simulated` 审计日志；
   - `panic` / `fatal` 计数为 `0`。

---

## 五、日常巡检建议

- **按周/变更后复跑 [`ops/verify_billing_audit.sql`](./ops/verify_billing_audit.sql)**：重点监控 `unsimulated_gt_keep`（需排除无写入单价的小模型）、`ttl_nz` 与 `zero_cost_anom`。
- **新增上游或复制账号时**：先查新账号的 `extra` 是否从模板复制继承了 `openai_simulate_cache_creation`——若复制自已开启账号而新账号位于豁免分组，需显式清理该键并投递 `scheduler_outbox`。
- **上游并发限流提示**：若看到个别账号处于 `status = error` / `schedulable = false` 且错误信息为上游并发名额满（如 custom `503`），属于上游配额/并发限制，与模拟缓存创建逻辑无关。

---

## 六、秒级即时回滚（无需重启容器）

若发现单账号或某批次需要立即关闭模拟缓存创建，直接执行 [`ops/rollback_accounts.sql`](./ops/rollback_accounts.sql)（替换目标账号 ID），通过原子事务剥离 `openai_simulate_cache_creation` 与 `openai_simulate_cache_creation_keep_input` 并写入 `scheduler_outbox`，约 **1 秒**即可随调度缓存刷新生效，随后可用 `verify_convergence.py --exclude-accounts <IDs>` 复核已恢复为 `null`。

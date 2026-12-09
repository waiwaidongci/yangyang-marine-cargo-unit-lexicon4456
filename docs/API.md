# HTTP 接口

| 方法 | 路径 | 响应 |
| --- | --- | --- |
| GET | /health | 数据库就绪状态与 WAL 模式 |
| GET | /v1/actions | 可执行的业务动作名 |
| POST | /v1/actions/{action} | 执行 JSON 对象并返回 result 及 replayed |
| GET | /v1/audit?limit=25 | 最近已提交动作，limit 可取 1–100 |

POST 请求使用 application/json 和固定 Content-Length，最多 256 KiB。错误返回
`{"error":{"code":"…","message":"…"}}`。400 表示请求格式错误，404 表示路由或动作
不存在，409 表示状态冲突，422 表示业务参数非法，503 表示暂时不可用。

只有明确声明可重放的动作才使用 Idempotency-Key。业务读取始终重新读取状态或权限。
审计接口只返回动作、时间和输入摘要。

## 恢复验收动作

| 动作 | 输入 | 输出要点 |
| --- | --- | --- |
| `shift-recovery-acceptance` | 可选 `version`、`sample_size`（默认 40）、`records`（原号数组） | `version`、`sample_size`、`sampled`（逐条 `status`/`reasons`/`basis`）、`recovery_ratio`、`full_recovery`、`missing_source_records`、`deactivation_scope`、`adjudication`、`basis`、`report_digest` |
| `recovery-isolation-ledger` | `{}` | 当前 `version`、`decision`、`report_digest`、`isolation_scope`（停用记录及原因/依据）、最近完整 `report` |

停用台账中的版本-记录不会被 `interpret-cargo-quantity` 的检索返回，因此无来源
记录不能作为签核依据。针对备份文件的验收与容灾切换是运维 CLI 子命令
`recovery-acceptance`、`recovery-switchover`、`recovery-readback`，见
[运维说明](OPERATIONS.md)。

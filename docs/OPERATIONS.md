# 运维说明

CLI 及 HTTP 使用同一 SQLite 文件。SEARCH_DB 可配置路径，SEARCH_HOST
和 SEARCH_PORT 可配置 HTTP 监听。默认绑定 127.0.0.1:8080。服务面向可信操作人员，
对外部署时由调用方提供认证、网络访问控制和 TLS。

连接开启外键校验，WAL 允许读取已提交快照。动作、审计及可选回执在同一写事务内
提交。业务拒绝会完整回滚当前动作。只读审计可以和业务动作并行。

维护时用 SQLite 的备份接口创建一致备份。恢复前停止进程并确认目标路径；
重启后运行 `python3 -m service.probe` 检查状态。容器重建时保留 Compose 卷。

## 备份完整性检查

```sh
python3 -m service snapshot state/demo-backup.sqlite3
python3 -m service inspect-snapshot state/demo-backup.sqlite3 --sha256 <64位摘要>
```

`inspect-snapshot` 只证明文件是独立、通过 `quick_check` 的 SQLite 副本并给出表行数；
它不核对已发布记录是否仍带来源证据。

## 容灾切换恢复验收

每班切换抽取 **40 条已发布记录**，按记录原号（`published_record.record`）逐条回读，
并核对完整来源链：

```text
published_record(version, record).packet
    -> intake(packet)                 来源通告包及摘要
    -> packet_mutation(packet, record) 当时接纳的变更与载荷
```

只有发布行、来源包、变更行和载荷全部一致才算可恢复。缺来源包、缺变更行、
载荷为空或与发布载荷不一致，都会计入 `unrecoverable` / `missing_source_records`，
报告 `recovery_ratio` 与 `full_recovery=false`，不再把缺源记录报成满额恢复。
全量预检是一条集合式反连接查询，20 万条记录耗时远低于 2 秒（本机实测约 0.2 秒，
含 SHA-256 与 quick_check 的整命令约 0.4 秒）。

### 1. 验收候选备份（只读，不改任何文件）

```sh
# 默认按记录号有序的系统等距抽样 40 条，结果可重跑复现
python3 -m service recovery-acceptance state/new-backup.sqlite3

# 也可以用本班“原查询”的 40 个原号清单（JSON 数组文件或内联 JSON）
python3 -m service recovery-acceptance state/new-backup.sqlite3 \
  --records shift-2026-12-09.json \
  --sha256 <预期摘要> \
  --report state/acceptance.json
```

`--records` 也接受 `["rec-a-001", ...]` 形式的内联 JSON。该命令有别名
`accept-recovery`、`verify-recovery`、`check-recovery`。输出关键字段：

- `version`：备份中的回读版本（发布头版本）；
- `sample_size` / `sampled`：实际抽样数与逐条回读结果，每条含 `status`、`reasons`、
  `basis`（来源包、source、packet_digest、变更位置、citation）和四项 `checks`；
- `recovered` / `unrecoverable` / `recovery_ratio`：可恢复比例；
- `precheck`：全量 `total`、`complete`、`missing_source`、`reason_counts` 与耗时；
- `deactivation_scope`（亦作 `isolation_scope`）：缺源记录的停用范围
  （版本、记录号清单、涉及来源包、原因计数）；
- `adjudication` / `decision`：裁定结果与理由；`basis`：汇总依据；
- `report_digest`：剔除计时字段后的确定性摘要，重跑不变。

验收发现缺源时命令仍以 0 退出并给出结构化报告；文件缺失、摘要不符、
SQLite 校验失败或表结构缺失时返回 2 与 `{"error":{"code":...}}`。

### 2. 裁定隔离还是整版回退

`recovery-switchover` 同时验收候选新备份与（可选的）旧备份，按确定性策略裁定：

| 情形 | 裁定 | 处置 |
| --- | --- | --- |
| 全量与抽样来源链完整 | `accept` | 直接提升候选备份 |
| 缺源记录可逐条枚举、缺源占比低于 `--max-missing-ratio`（默认 0.5），其余记录来源齐全 | `isolate` | 在暂存环境写入 `recovery_isolation` 停用台账，保留候选新版本，仅停用缺源范围 |
| 缺源占比达到阈值、或 40 条抽样无一可回读，且 `--fallback` 旧备份验收完整 | `rollback` | 暂存并提升来源齐全的旧备份版本，报告丢失的新版记录 |
| 裁定 `rollback` 但未提供可用旧备份 | 中止（409 `rollback_fallback_missing`） | 旧环境原样保留 |

也可用 `--decision auto|accept|isolate|rollback` 强制裁定，`--dry-run` 只输出
计划与范围不落盘。别名：`recovery-cutover`、`dr-switchover`、`switchover-recovery`。

本次演练的裁定为 **隔离**：新备份含最近一版（version 2），其最新来源包
`circular-b` 的 `intake`/`packet_mutation` 在备份中缺失，5 条新记录无来源；
旧备份来源齐全但只有 version 1，整版回退会丢失最近一版记录。因此保留 version 2，
把 5 条无来源记录写入停用范围；档案组在检索/签核路径中无法再命中这些记录
（`postings.retrieve` 排除 `recovery_isolation` 中的版本-记录），值班组则不丢版本。

### 3. 安全切换与回读

```sh
python3 -m service recovery-switchover \
  --backup state/new-backup-missing-sources.db \
  --target state/live.sqlite3 \
  --fallback state/old-backup.sqlite3 \
  --records shift-2026-12-09.json \
  --report state/switchover.json
```

切换过程：

1. 只读验收候选备份与旧备份，完成裁定；任何硬失败都发生在写入目标之前；
2. 在 `--target` 同目录创建随机暂存库，复制候选（隔离/直接接受）或旧备份（回退）；
3. 在暂存库建立 `recovery_isolation` 与 `recovery_acceptance_report` 台账并提交，
   执行 `quick_check`；
4. 用本班原号清单在暂存库按原号回读，确认每条好记录 `active_recovered`、
   缺源记录 `deactivated`；
5. 把现有 `--target` 硬链接保留为 `<target>.pre-switch-<digest12>`（旧环境留存，
   同文件系统不占额外数据）；
6. `os.replace` 原子提升暂存库到目标路径并 fsync 目录，再回读版本确认。

切换失败（备份不可读、验收硬失败、要求回退但无旧备份等）时不会替换 `--target`，
暂存文件与临时硬链接会被清理，旧环境数据与版本保持不变。重跑同一命令得到相同的
`report_digest`、版本、停用范围与依据（暂存随机名不出现在报告中）。

切换后回读版本、停用范围和依据：

```sh
python3 -m service recovery-readback state/live.sqlite3
# 别名：readback-recovery、recovery-status
```

输出 `version`、`decision`、`report_digest`、`isolation_scope`（含每条记录的
`reasons` 与 `basis`）以及最近一次完整验收报告。

### 4. HTTP / 业务动作

服务运行时同样提供两个动作（经 `POST /v1/actions/<name>` 或
`python3 -m service <name> --json ...`）：

- `shift-recovery-acceptance`：对当前服务库执行每班抽样验收，入参
  `{"version": 2, "sample_size": 40, "records": ["rec-..."]}`（均可省略）；
- `recovery-isolation-ledger`：回读当前库的停用台账与最近验收结论。

容器内示例：

```sh
docker compose exec api python3 -m service recovery-acceptance /data/new-backup.sqlite3
docker compose exec api python3 -m service recovery-readback /data/service.sqlite3
```

端到端脚本见 `examples/dr-recovery.sh`，它在临时目录中构造“新备份含最近一版但
缺源、旧备份来源齐全却缺这一版”的场景并依次执行验收、隔离切换和回读。

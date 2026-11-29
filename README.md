# 部署日志维护 / 报表转存 / 成品核对清理服务

值班员维护部署日志表的完整工作流：先用**真实长读事务**打开报表（打开时固定快照、
按流水号续页翻页），维护前把还在翻页的报表**转存**到数据库暂存区或 API 本地卷，
保全未读日志后结束原事务；需要从主表清掉已备份记录时，再凭一笔**已完成转存**的
编号和至多 100 个待删流水号，从成品实际取回记录逐号核对，全部一致且核查期间无更正
才整批删除，否则整批拒绝并在台账留痕。FastAPI + psycopg 3 实现，`docker compose`
一键启动。

## 一键启动

```bash
docker compose up --build
# API:   http://localhost:8000/docs   （Swagger 交互页，全部接口可直接试）
# PG:    localhost:55432  (postgres/postgres, 库 appdb)
# 本地卷: 容器内 /data/volume（docker 卷 local_volume）
```

启动时自动建表并播种 12 条样例部署日志（`APP_SEED_ROWS=0` 可关闭）。

## 核心概念与容量口径

| 对象 | 说明 |
| --- | --- |
| `deploy_log` | 部署日志主表，`seq` 为全局流水号，支持追加/更正/删除 |
| 报表 | 一条 `REPEATABLE READ READ ONLY` 长读事务 + `NO SCROLL` 只进服务端游标，快照在打开时固定，按 `seq` 翻页 |
| `dump_staging` | 数据库**暂存区**：转存先落这里，可整事务回滚清理 |
| `report_archive` | 数据库**成品区**：归档日志，`(report_id, seq)` 唯一，重跑幂等 |
| 本地卷 | `report-<id>.jsonl.partial`（暂存）→ `report-<id>.jsonl`（成品，原子 rename） |
| `dump_job` | 每次转存台账：预算、实际用量、状态、失败原因 |
| `purge_job` | 每次主表批量清理台账：转存编号、请求/删除数、通过或拒绝原因与逐条明细，重启可查 |

**字节上限怎么算**：请求里分别填写两个「新增正文字节上限」
（`db_staging_cap`、`local_volume_cap`）。同一份新内容 B 字节要先暂存、再转成品，
提交瞬间暂存与成品两份共存，因此峰值新增按 **2B** 计入，判定条件：

- 数据库：`现有暂存 + 现有成品 + 2B ≤ db_staging_cap`
- 本地卷：`卷内现有成品 + 现有半份 + 2B ≤ local_volume_cap`

**任一处放得下即转存**（优先数据库），两处都放不下返回 `507 Insufficient Storage`。
已通过翻页/上次转存交付过的页不在快照剩余集合里，**不会重复复制**。

## 标准操作流程（在 /docs 里点一遍即可）

1. `POST /reports` —— 打开报表，返回 `report_id`、长事务后端 `reader_pid`；
2. `GET /reports/{id}/pages?limit=5` —— 按流水号续页翻页；
3. （可选）`GET /reports/{id}/remaining` —— 查看未读行数与正文字节；
4. `POST /reports/{id}/dump` —— 填两个字节上限执行转存：
   - 成功：自动关闭原事务，并用**独立数据库连接**确认 `reader_pid` 已从
     `pg_stat_activity` 消失才返回 `committed`，响应含两个介质的实际用量；
   - `507`：空间不足，原事务和游标原样可用；
   - `500`：副本写失败，半份副本已清理（数据库回滚 / 删除 `.partial`），
     原事务与游标仍可用，可直接重试，不丢行不重复。
5. `GET /maintenance/long-transactions` —— 维护视图，核查库内长事务后端。

日志维护接口：`POST /logs`、`POST /logs/batch`、`PATCH /logs/{seq}`（更正）、
`DELETE /logs/{seq}`（删除）。转存期间这些写入和 `POST /reports` 新开报表都照常，
新日志只出现在新快照里，不影响正在转存的旧报表。

## 失败恢复语义

- **数据库路径**：暂存插入、成品转正放在一个独立事务里，任何失败整体 `ROLLBACK`，
  半份副本物理清除；承载长读事务的是另一条连接，完全不受影响。
- **本地卷路径**：先写 `.partial`，成功后原子 `rename` 成 `.jsonl`；失败立即删除
  `.partial`，已成品文件不受影响。
- 失败时游标已 `FETCH` 出的那一页缓存到会话 `pending_page`：`last_seq` 退回该页之前，
  `GET .../pages` 会带 `"replayed_from_failure_buffer": true` 原样重放且不清除缓冲，
  只有重新转存成功才清，保证 at-least-once、一行不丢。
- `fail_after_rows`（仅演练用）：写入指定行数后主动模拟副本写失败。

## 主表批量清理（成品核对通过才删，在 /docs 里操作）

转存完成后，值班员用下面的接口把**已有成品备份**的日志从主表清掉。请求只带两样：
一笔已完成转存的 `dump_id` 和至多 100 个待删流水号（不可重复、必须为正整数）。

```
POST /maintenance/purges
{ "dump_id": "…", "seqs": [12, 13, 14] }
```

服务端在**一个数据库事务**内按顺序做五道关，任一不过即回滚、主表一行不删、
返回 `409` 并在 `purge_job` 留下拒绝原因：

1. **转存完成性**：`dump_job.status='committed'` 且对应报表已 `archived`，
   转存未完成/编号不存在直接拒绝；
2. **主表可读 + 行锁**：`SELECT … FOR UPDATE NOWAIT` 锁住所选流水号，
   缺号拒绝；若某行正被别的事务更正（抢不到锁）也整批拒绝；
3. **成品取数**：只按所选流水号从实际成品取记录——数据库走
   `report_archive … WHERE seq = ANY(...)`，本地卷扫描
   `report-<id>.jsonl` 时跳过其余所有行（非所选流水号的正文不读取、不留存）；
   成品缺号、文件缺失/不是 `.jsonl` 成品、行内 `report_id` 不符、JSON 损坏均拒绝；
4. **逐号比对**：按流水号比对 `source`、`level`、`body` 三个字段，
   任一不符整批拒绝，明细给出具体流水号与失配字段；
5. **删前复核 + 删除**：用 `xmin` 再确认锁住的行在核查期间没有被 UPDATE，
   然后 `DELETE … WHERE seq = ANY(...)`，删除行数与请求数不一致也回滚拒绝。

**核查期间被更正怎么办**：FOR UPDATE 行锁让更正 UPDATE 在锁释放前只能等待；
若更正先占了行锁，清理在第 2 关 NOWAIT 即拒绝；若更正在清理开始前已提交，
第 4 关比对不符拒绝。两条路径都保证整批零删除，更正不会被静默吞掉。
`PATCH /logs/{seq}` 的 `hold_ms` 参数仅供演练：先 UPDATE 持锁、睡眠后再提交，
用来确定性复现“核查期间更正”的并发场景。

辅助接口：

- `GET /maintenance/purges` —— 清理台账（committed/rejected、原因、明细），
  数据在数据库里，**服务重启后仍可核查**；
- `GET /maintenance/archive-records?dump_id=…&seq=…` —— 按转存编号 + 单个
  流水号从实际成品取一条记录，供值班员独立核对（同样只读该流水号正文）；
  本地卷路径被限制在 `APP_LOCAL_VOLUME` 卷内，越界路径返回 409。

清理只删主表 `deploy_log`：数据库成品 `report_archive` 与本地卷 jsonl 原样保留，
删除后仍可用上面的核查接口读到成品记录。

## 本地开发（无 Docker 时）

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
export APP_DSN="postgresql://postgres@localhost:5432/appdb"
export APP_LOCAL_VOLUME=./volume
uvicorn app.main:app --reload
python -I tests/smoke_test.py       # 35 项端到端断言（转存全流程）
python -I tests/concurrent_test.py  # 并发粗压：转存与写入/开报表并行
python -I tests/purge_test.py       # 35 项成品核对清理断言（含并发更正）
```

## 目录

```
app/            FastAPI 应用（main 路由 / db 连接池 / reports 长事务 / dump 转存 / purge 核对清理）
sql/schema.sql  六张表的 DDL（含 purge_job 清理台账）
tests/          仅依赖标准库的端到端冒烟、并发与清理测试
docker-compose.yml / Dockerfile
```

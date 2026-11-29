"""主表批量清理（purge）：只在“成品核对一致、核查期间无更正”时删除。

业务规则（值班员视角）
----------------------
请求带一个**已完成转存**的 dump_id 和至多 100 个待删流水号。只有：

1. 该转存在 dump_job 中为 committed（转存确实完成），对应报表已 archived；
2. 主表中每个流水号都读得到（FOR UPDATE NOWAIT 先锁定，核查期间无法被更正）；
3. 从**实际成品**（数据库 report_archive，或本地卷 report-<id>.jsonl）
   按这些流水号取回记录，且成品记录一个不缺；
4. 逐号比对 source / level / body 全部一致；
5. 删前再用 xmin 复核一次：锁住的行在核查期间没有任何 UPDATE，
   且 DELETE 影响行数与请求数一致。

全部满足，才在同一事务内 DELETE 这批日志并提交。任何一条不满足，
整批拒绝：事务回滚，主表一行不删，purge_job 台账记录拒绝原因与明细。

“只读取所选流水号的正文”
------------------------
数据库侧 SQL 一律带 WHERE seq = ANY(%s)；本地卷侧逐行扫描 jsonl 时，
非所选 seq 的行只跳过、不入内存明细、不参与任何比对。

并发更正的两条拒绝路径
----------------------
* 核查开始前更正已提交：锁行后第一次取到的主表值就与成品不符 → mismatch 拒绝；
* 核查进行中发起更正：行已被本事务 FOR UPDATE 锁定，PATCH 的 UPDATE 只能
  排队等待，无法在本事务期间改变行内容；若更正先一步持有行锁，
  FOR UPDATE NOWAIT 立即抢锁失败 → locked 拒绝。删前的 xmin 复核作为
  纵深防御再确认一次。两种路径都整批不删。
"""
from __future__ import annotations

import json
import pathlib
import threading
import uuid
from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg.rows import dict_row

from . import db
from .config import settings

MAX_SEQS_PER_BATCH = 100

# 清理请求整体串行化：保证“核查→删除”窗口内不会与另一笔清理互相干扰；
# 与 PATCH 更正之间的隔离仍由数据库行锁（FOR UPDATE / xmin）负责。
_purge_guard = threading.RLock()


class PurgeRejected(RuntimeError):
    """整批清理被拒绝（HTTP 409），主表无任何删除，原因见 reason/details。"""

    def __init__(self, reason: str, details: list[dict[str, Any]] | None = None):
        super().__init__(reason)
        self.reason = reason
        self.details = details or []


@dataclass(frozen=True)
class ArchivedRecord:
    """从成品中实际取出的一条记录。"""

    seq: int
    source: str
    level: str
    body: str


# ---------------------------------------------------------------- 前置校验

def _validate_request(dump_id: uuid.UUID, seqs: list[int]) -> list[int]:
    if not seqs:
        raise PurgeRejected("待删流水号列表为空，至少提供 1 个流水号")
    if len(seqs) > MAX_SEQS_PER_BATCH:
        raise PurgeRejected(
            f"单批最多 {MAX_SEQS_PER_BATCH} 个流水号，实际 {len(seqs)} 个"
        )
    deduped = sorted(set(seqs))
    if any(s <= 0 for s in deduped):
        raise PurgeRejected("流水号必须为正整数")
    if len(deduped) != len(seqs):
        raise PurgeRejected("待删流水号存在重复，请去重后再提交")
    return deduped


def _load_committed_dump(
    conn: psycopg.Connection, dump_id: uuid.UUID
) -> dict[str, Any]:
    row = conn.execute(
        "SELECT j.dump_id, j.report_id, j.target, j.status, j.local_path, "
        "r.status AS report_status "
        "FROM dump_job j JOIN report r ON r.report_id = j.report_id "
        "WHERE j.dump_id = %s",
        (dump_id,),
    ).fetchone()
    if row is None:
        raise PurgeRejected(f"转存 {dump_id} 不存在，无法依据其成品清理")
    if row["status"] != "committed":
        raise PurgeRejected(
            f"转存 {dump_id} 未完成（dump_job 状态={row['status']}），拒绝清理"
        )
    if row["report_status"] != "archived":
        raise PurgeRejected(
            f"转存 {dump_id} 对应报表未归档（report 状态={row['report_status']}），"
            "拒绝清理"
        )
    if row["target"] not in ("database", "local_volume"):
        raise PurgeRejected(f"未知转存目标介质: {row['target']}")
    return dict(row)


# ---------------------------------------------------------------- 成品读取

def _read_database_archive(
    conn: psycopg.Connection, report_id: uuid.UUID, seqs: list[int]
) -> dict[int, ArchivedRecord]:
    """只从成品区读取所选流水号的记录（只读所选 seq 的正文）。"""
    rows = conn.execute(
        "SELECT seq, source, level, body FROM report_archive "
        "WHERE report_id = %s AND seq = ANY(%s)",
        (report_id, seqs),
    ).fetchall()
    return {
        int(r["seq"]): ArchivedRecord(
            int(r["seq"]), r["source"], r["level"], r["body"]
        )
        for r in rows
    }


def _read_local_archive(
    report_id: uuid.UUID, local_path: str | None, seqs: list[int]
) -> dict[int, ArchivedRecord]:
    """从本地卷成品 jsonl 中只挑所选流水号的行；非所选行直接跳过。

    文件必须是已 rename 的成品（.jsonl），.partial 半份副本不算成品。
    每行的 report_id 必须与转存台账一致，防止错读别的成品文件。
    """
    if not local_path:
        raise PurgeRejected("转存台账未记录本地卷成品路径，无法核对")
    path = pathlib.Path(local_path)
    volume_root = pathlib.Path(settings.local_volume_dir).resolve()
    try:
        resolved = path.resolve()
    except OSError as exc:
        raise PurgeRejected(f"本地卷成品路径不可解析: {path} ({exc})")
    if volume_root not in resolved.parents:
        raise PurgeRejected(
            f"成品路径 {path} 不在本地卷 {volume_root} 内，拒绝读取"
        )
    if path.suffix != ".jsonl":
        raise PurgeRejected(
            f"{path.name} 不是成品文件（成品仅认 .jsonl，.partial 为半份副本）"
        )
    if not path.is_file():
        raise PurgeRejected(f"本地卷成品文件不存在: {path}")

    wanted = set(seqs)
    rid = str(report_id)
    found: dict[int, ArchivedRecord] = {}
    with path.open("r", encoding="utf-8") as fh:
        for line_no, raw in enumerate(fh, start=1):
            raw = raw.strip()
            if not raw:
                continue
            try:
                obj = json.loads(raw)
            except json.JSONDecodeError as exc:
                raise PurgeRejected(
                    f"成品 {path.name} 第 {line_no} 行不是合法 JSON: {exc}"
                )
            seq = obj.get("seq")
            # 只读取/保留所选流水号的正文，其余行不做任何解析外的处理
            if not isinstance(seq, int) or seq not in wanted:
                continue
            if obj.get("report_id") != rid:
                raise PurgeRejected(
                    f"成品 {path.name} 第 {line_no} 行 report_id 与台账不符"
                )
            try:
                found[seq] = ArchivedRecord(
                    seq=seq,
                    source=str(obj["source"]),
                    level=str(obj["level"]),
                    body=str(obj["body"]),
                )
            except (KeyError, TypeError) as exc:
                raise PurgeRejected(
                    f"成品 {path.name} 第 {line_no} 行字段不完整: {exc}"
                )
    return found


# ---------------------------------------------------------------- 主流程

def execute_purge(dump_id: uuid.UUID, seqs: list[int]) -> dict[str, Any]:
    seqs = _validate_request(dump_id, seqs)
    purge_id = uuid.uuid4()
    with _purge_guard:
        conn = db.connect()
        conn.row_factory = dict_row
        try:
            try:
                conn.execute("BEGIN ISOLATION LEVEL READ COMMITTED")
                dump_row = _load_committed_dump(conn, dump_id)

                # 1. 锁定并读取主表中所选流水号（NOWAIT：正被更正的行抢不到锁）
                try:
                    locked = conn.execute(
                        "SELECT seq, source, level, body, xmin AS xmin_before "
                        "FROM deploy_log WHERE seq = ANY(%s) "
                        "ORDER BY seq FOR UPDATE NOWAIT",
                        (seqs,),
                    ).fetchall()
                except psycopg.errors.LockNotAvailable as exc:
                    raise PurgeRejected(
                        "有待删日志正被其他事务更正/锁定，为避免核查期间数据"
                        "变化，整批拒绝（请稍后重试）"
                    ) from exc

                details: list[dict[str, Any]] = []
                locked_map = {int(r["seq"]): r for r in locked}
                missing = [s for s in seqs if s not in locked_map]
                if missing:
                    details.append({"kind": "missing_in_main", "seqs": missing})
                    raise PurgeRejected(
                        f"主表中 {len(missing)} 个流水号读不到: "
                        f"{missing[:10]}{'…' if len(missing) > 10 else ''}",
                        details,
                    )

                # 2. 从“实际成品”只取所选流水号的记录
                if dump_row["target"] == "database":
                    archived = _read_database_archive(
                        conn, dump_row["report_id"], seqs
                    )
                else:
                    archived = _read_local_archive(
                        dump_row["report_id"], dump_row["local_path"], seqs
                    )

                missing_in_archive = [s for s in seqs if s not in archived]
                if missing_in_archive:
                    details.append(
                        {"kind": "missing_in_archive", "seqs": missing_in_archive}
                    )
                    raise PurgeRejected(
                        f"成品中缺少 {len(missing_in_archive)} 个流水号的记录: "
                        f"{missing_in_archive[:10]}"
                        f"{'…' if len(missing_in_archive) > 10 else ''}",
                        details,
                    )

                # 3. 逐号比对来源、级别、正文（成品实际值 vs 主表当前值）
                mismatches: list[dict[str, Any]] = []
                for s in seqs:
                    main, arch = locked_map[s], archived[s]
                    diffs = {}
                    for field in ("source", "level", "body"):
                        if main[field] != getattr(arch, field):
                            diffs[field] = {
                                "main": main[field],
                                "archive": getattr(arch, field),
                            }
                    if diffs:
                        mismatches.append({"seq": s, "fields": list(diffs)})
                if mismatches:
                    details.append({"kind": "mismatch", "items": mismatches})
                    raise PurgeRejected(
                        f"{len(mismatches)} 条记录与成品比对不符（字段: "
                        f"{sorted({f for m in mismatches for f in m['fields']})}），"
                        "整批拒绝",
                        details,
                    )

                # 4. 删除前 xmin 复核：FOR UPDATE 的锁保证别人无法改，
                #    这里再读一次 xmin 做显式双保险，任何变化都整批拒绝。
                recheck = conn.execute(
                    "SELECT seq, xmin AS xmin_after FROM deploy_log "
                    "WHERE seq = ANY(%s)",
                    (seqs,),
                ).fetchall()
                changed = [
                    int(r["seq"])
                    for r in recheck
                    if int(r["xmin_after"]) != int(locked_map[int(r["seq"])]["xmin_before"])
                ]
                if changed or len(recheck) != len(seqs):
                    gone = [s for s in seqs if s not in {int(r["seq"]) for r in recheck}]
                    details.append(
                        {"kind": "changed_during_verification",
                         "xmin_changed": changed, "disappeared": gone}
                    )
                    raise PurgeRejected(
                        "核查期间有待删日志被更正或删除，整批拒绝", details
                    )

                # 5. 全部通过：同事务删除整批，按行数兜底校验
                deleted = conn.execute(
                    "DELETE FROM deploy_log WHERE seq = ANY(%s)", (seqs,)
                ).rowcount
                if deleted != len(seqs):
                    raise PurgeRejected(
                        f"删除行数 {deleted} 与请求数 {len(seqs)} 不一致，"
                        "已回滚，整批拒绝"
                    )
                conn.commit()
            except PurgeRejected:
                conn.rollback()
                raise
            except Exception as exc:
                conn.rollback()
                raise PurgeRejected(f"清理过程发生异常，已整批回滚: {exc}") from exc
            finally:
                conn.close()

            _record_purge(purge_id, dump_id, dump_row["target"], seqs,
                          len(seqs), "committed", None, [
                              {"kind": "verified", "seqs": seqs}
                          ])
            return {
                "purge_id": str(purge_id),
                "dump_id": str(dump_id),
                "target": dump_row["target"],
                "status": "committed",
                "requested": len(seqs),
                "deleted": len(seqs),
                "deleted_seqs": seqs,
                "reject_reason": None,
            }
        except PurgeRejected as exc:
            # 台账在独立事务写入：核查事务已回滚、主表零删除，留痕不受影响
            try:
                _record_purge(purge_id, dump_id, _safe_target(dump_id),
                              seqs, 0, "rejected", exc.reason, exc.details)
            except Exception:
                # 台账失败不能掩盖真正的拒绝原因
                pass
            raise


def _safe_target(dump_id: uuid.UUID) -> str:
    """拒绝发生在介质确定之前时，台账仍需要一个合法 target 值。"""
    try:
        with db.pool.connection() as c:
            row = c.execute(
                "SELECT target FROM dump_job WHERE dump_id=%s", (dump_id,)
            ).fetchone()
        if row and row["target"] in ("database", "local_volume"):
            return row["target"]
    except Exception:
        pass
    return "database"


def _record_purge(
    purge_id: uuid.UUID,
    dump_id: uuid.UUID,
    target: str,
    seqs: list[int],
    deleted: int,
    status: str,
    reason: str | None,
    details: list[dict[str, Any]],
) -> None:
    payload = json.dumps(details, ensure_ascii=False)
    with db.pool.connection() as conn:
        conn.execute(
            "INSERT INTO purge_job(purge_id, dump_id, target, requested_seqs, "
            "deleted_seqs, status, reject_reason, detail) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb)",
            (purge_id, dump_id, target, len(seqs), deleted, status, reason, payload),
        )
        conn.commit()


def list_purges(limit: int = 50) -> list[dict[str, Any]]:
    with db.pool.connection() as conn:
        rows = conn.execute(
            "SELECT purge_id, dump_id, target, requested_seqs, deleted_seqs, "
            "status, reject_reason, detail, created_at "
            "FROM purge_job ORDER BY created_at DESC LIMIT %s",
            (max(1, min(limit, 200)),),
        ).fetchall()
    out = []
    for r in rows:
        d = dict(r)
        d["purge_id"] = str(d["purge_id"])
        d["dump_id"] = str(d["dump_id"])
        d["created_at"] = d["created_at"].isoformat()
        out.append(d)
    return out

"""流转取证：跨留存期重放续办号与投递租约。

重放申请（例如 R26，区间 18–20）核准时，把区间内每个序号逐一定性：

- ``never``：留存期内从未产生，直接交代来源缺口，不建立待取证项；
- ``sealed``：已有留存依据但暂不可读取（封存在归档里），建立待取证项；
- ``available``：在库且尚未派发，可以立即尝试领用；
- ``dispatched``：已经派出，只保留当时办结凭证，不可再派。

续办号存放在独立的 ``sevidence`` 表，和 ``deliveries`` 的业务编号分开，因此
同一序号不会因为续办、归档后重查而被重复派发。核准结果另外写回 ``replay``
模块的 ``办结记录``，后续查询、补交与领用都以该办结记录为准。

所有状态变更都在同一个 SQLite 事务内完成；核准、领用、补交并发时由
``BEGIN IMMEDIATE`` 串行化，已经派出的编号不可能被第二个请求再次派发。
"""

from contextlib import contextmanager
from datetime import datetime, timezone
import os
from pathlib import Path
import sqlite3
import time
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from app import store as store_module

router = APIRouter(prefix="/api/dispatch", tags=["投递"])

# 序号在留存侧的状态。available 只表示“现在可以领”，不代表已经派发。
STATE_AVAILABLE = "available"
STATE_DISPATCHED = "dispatched"
STATE_SEALED = "sealed"
STATE_NEVER = "never"

STATE_LABELS = {
    STATE_AVAILABLE: "在库待派发",
    STATE_DISPATCHED: "已派发",
    STATE_SEALED: "封存暂不可读",
    STATE_NEVER: "从未产生",
}


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


class Checkpoint(BaseModel):
    """留存侧对某个序号的取证口径。"""

    sequence: str = Field(min_length=1, max_length=100, pattern=r"\S")
    state: str = Field(pattern=r"^(available|dispatched|sealed|never)$")
    evidence_ref: str | None = Field(default=None, max_length=200)
    reason: str | None = Field(default=None, max_length=500)


class ReplayApproval(BaseModel):
    """跨留存期重放核准请求。``request_id`` 即申请登记编号（如 R26）。"""

    request_id: str = Field(min_length=1, max_length=100, pattern=r"\S")
    start: str = Field(min_length=1, max_length=100, pattern=r"\S")
    end: str = Field(min_length=1, max_length=100, pattern=r"\S")
    reason: str = Field(min_length=1, max_length=500, pattern=r"\S")
    replay_id: int | None = None
    checkpoints: list[Checkpoint] = Field(default_factory=list)
    operator: str | None = Field(default=None, max_length=100)
    remark: str | None = Field(default=None, max_length=1000)


class EvidenceFiling(BaseModel):
    """归档证明补交：迟到的封存凭证。"""

    sequence: str = Field(min_length=1, max_length=100, pattern=r"\S")
    evidence_ref: str = Field(min_length=1, max_length=200, pattern=r"\S")
    request_id: str | None = Field(default=None, max_length=100)
    operator: str | None = Field(default=None, max_length=100)
    remark: str | None = Field(default=None, max_length=1000)


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS deliveries (id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0)"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS sevidence ("
                "sequence TEXT PRIMARY KEY, reference TEXT, "
                "state TEXT NOT NULL, evidence_ref TEXT, reason TEXT, "
                "request_id TEXT, origin TEXT, worker TEXT, token TEXT, "
                "expires REAL, done INTEGER NOT NULL DEFAULT 0, "
                "delivery_id INTEGER, created REAL NOT NULL)"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS sevidence_claims ("
                "id INTEGER PRIMARY KEY, sequence TEXT NOT NULL, worker TEXT NOT NULL, "
                "token TEXT NOT NULL, claimed REAL NOT NULL, request_id TEXT)"
            )
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def public(row):
    state = (
        "已完成"
        if row["done"]
        else "执行中"
        if (row["expires"] or 0) > time.time()
        else "待领取"
    )
    return dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=state,
        worker=row["worker"],
    )


def resume_status(row: sqlite3.Row) -> str:
    """续办行的对外状态：派发结果与待取证结果必须可区分。"""
    if row["done"]:
        return "已完成"
    if row["state"] == STATE_SEALED:
        return "待取证"
    if row["state"] == STATE_NEVER:
        return "来源缺口"
    if (row["expires"] or 0) > time.time():
        return "执行中"
    if row["state"] == STATE_DISPATCHED:
        return "已派发"
    return "待领取"


def public_evidence(row: sqlite3.Row) -> dict[str, Any]:
    return dict(
        sequence=row["sequence"],
        reference=row["reference"],
        status=resume_status(row),
        state=row["state"],
        state_label=STATE_LABELS[row["state"]],
        evidence_ref=row["evidence_ref"],
        reason=row["reason"],
        request_id=row["request_id"],
        origin=row["origin"],
        done=bool(row["done"]),
    )


def sequence_keys(start: str, end: str) -> list[str]:
    """按申请区间列出序号。纯数字区间按数值枚举，否则按字典序取区间边界。"""
    if start.isdigit() and end.isdigit():
        low, high = int(start), int(end)
        if high < low:
            raise ValueError("截止序号不能小于起始序号")
        if high - low > 10_000:
            raise ValueError("序号区间过大")
        return [str(value) for value in range(low, high + 1)]
    if start > end:
        raise ValueError("截止序号不能小于起始序号")
    return [start, end]


def _now_text() -> str:
    return datetime.now(timezone.utc).isoformat()


def _checkpoint_for(
    conn: sqlite3.Connection, sequence: str, claimed: dict[str, Checkpoint]
) -> tuple[str, str | None, str | None, int | None]:
    """返回 ``(state, evidence_ref, reason, delivery_id)``。

    已有记录优先：调用方带来的盘点口径只用于初始化，不能把已经派发或已经
    补证的序号改回可领状态，否则并发核准会重复派发。执行中的租约过期后
    仍算已派出，必须重新领取才会再次占用。
    """
    row = conn.execute(
        "SELECT * FROM sevidence WHERE sequence=?", (sequence,)
    ).fetchone()
    if row is not None:
        return row["state"], row["evidence_ref"], row["reason"], row["delivery_id"]
    delivery = conn.execute(
        "SELECT * FROM deliveries WHERE reference=?", (sequence,)
    ).fetchone()
    if delivery is not None:
        state = (
            STATE_DISPATCHED
            if delivery["done"] or (delivery["expires"] or 0) > time.time()
            else STATE_AVAILABLE
        )
        return state, None, None, delivery["id"]
    if sequence in claimed:
        item = claimed[sequence]
        return item.state, item.evidence_ref, item.reason, None
    # 没有任何留存依据的序号：交代来源缺口，而不是建立待取证项。
    return STATE_NEVER, None, "留存期内无该序号的产生登记，来源缺口", None


def _upsert_evidence(
    conn: sqlite3.Connection,
    sequence: str,
    state: str,
    *,
    evidence_ref: str | None,
    reason: str | None,
    request_id: str | None,
    origin: str | None,
    delivery_id: int | None,
    created: float,
) -> None:
    reference = f"SEQ:{sequence}"
    row = conn.execute(
        "SELECT * FROM sevidence WHERE sequence=?", (sequence,)
    ).fetchone()
    if row is None:
        conn.execute(
            "INSERT INTO sevidence(sequence,reference,state,evidence_ref,reason,"
            "request_id,origin,delivery_id,created) VALUES (?,?,?,?,?,?,?,?,?)",
            (sequence, reference, state, evidence_ref, reason, request_id, origin,
             delivery_id, created),
        )
        return
    conn.execute(
        "UPDATE sevidence SET state=?, evidence_ref=COALESCE(?,evidence_ref), "
        "reason=?, request_id=COALESCE(?,request_id), origin=COALESCE(?,origin), "
        "delivery_id=COALESCE(?,delivery_id) WHERE sequence=?",
        (state, evidence_ref, reason, request_id, origin, delivery_id, sequence),
    )


# ---------------------------------------------------------------------------
# 留存盘点与续办号
# ---------------------------------------------------------------------------


@router.post("/evidence/stock")
def register_stock(item: Checkpoint):
    """登记留存事实：令序号处于从未产生 / 封存暂不可读 / 在库等待等状态。"""
    with database() as conn:
        now = time.time()
        if item.state == STATE_NEVER:
            row = conn.execute(
                "SELECT * FROM sevidence WHERE sequence=?", (item.sequence,)
            ).fetchone()
            if row is not None and (
                row["state"] != STATE_NEVER or row["done"]
                or (row["expires"] or 0) > now
            ):
                raise HTTPException(
                    409, f"序号 {item.sequence} 已有留存依据，不能记为从未产生")
            conn.execute("DELETE FROM sevidence WHERE sequence=?", (item.sequence,))
            return dict(
                sequence=item.sequence,
                state=STATE_NEVER,
                state_label=STATE_LABELS[STATE_NEVER],
                result="source_gap",
                status="来源缺口",
                reason=item.reason or f"序号 {item.sequence} 从未产生，来源缺口",
            )
        if item.state == STATE_DISPATCHED:
            raise HTTPException(409, "已派发状态只能由领取或派发结果产生")
        delivery_id = None
        if item.state == STATE_AVAILABLE:
            delivery = conn.execute(
                "SELECT id FROM deliveries WHERE reference=?", (item.sequence,)
            ).fetchone()
            delivery_id = delivery["id"] if delivery else None
        _upsert_evidence(
            conn, item.sequence, item.state,
            evidence_ref=item.evidence_ref,
            reason=item.reason,
            request_id=None,
            origin=None,
            delivery_id=delivery_id,
            created=now,
        )
        row = conn.execute(
            "SELECT * FROM sevidence WHERE sequence=?", (item.sequence,)
        ).fetchone()
        return public_evidence(row)


def _claim_sequence(
    conn: sqlite3.Connection,
    sequence: str,
    worker: str,
    *,
    now: float | None = None,
    request_id: str | None = None,
) -> dict[str, Any]:
    """占用一个可领的续办号。已派出的编号一律 409，保证不可再派。"""
    now = time.time() if now is None else now
    row = conn.execute(
        "SELECT * FROM sevidence WHERE sequence=?", (sequence,)
    ).fetchone()
    if row is None:
        delivery = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (sequence,)
        ).fetchone()
        if delivery is None:
            raise HTTPException(
                409, f"序号 {sequence} 从未产生或未登记留存依据，无续办项")
        if delivery["done"]:
            raise HTTPException(409, f"序号 {sequence} 已派出，不可再派")
        if (delivery["expires"] or 0) > now:
            raise HTTPException(409, f"序号 {sequence} 正在执行中")
        _upsert_evidence(
            conn, sequence, STATE_AVAILABLE,
            evidence_ref=None, reason=None, request_id=request_id,
            origin=None, delivery_id=delivery["id"], created=now,
        )
        row = conn.execute(
            "SELECT * FROM sevidence WHERE sequence=?", (sequence,)
        ).fetchone()
    if row["state"] == STATE_DISPATCHED or row["done"]:
        raise HTTPException(409, f"序号 {sequence} 已派出，不可再派")
    if row["state"] != STATE_AVAILABLE:
        raise HTTPException(409, f"序号 {sequence} 仍在封存中，需先补交归档证明")
    if (row["expires"] or 0) > now:
        raise HTTPException(409, f"序号 {sequence} 正由 {row['worker']} 执行中")
    token = uuid4().hex
    conn.execute(
        "UPDATE sevidence SET worker=?,token=?,expires=?,state=?,done=0 WHERE sequence=?",
        (worker, token, now + 60, STATE_DISPATCHED, sequence),
    )
    conn.execute(
        "INSERT INTO sevidence_claims(sequence,worker,token,claimed,request_id) "
        "VALUES (?,?,?,?,?)",
        (sequence, worker, token, now, request_id or row["request_id"]),
    )
    if row["delivery_id"] is not None:
        conn.execute(
            "UPDATE deliveries SET worker=?,token=?,expires=? WHERE id=?",
            (worker, token, now + 60, row["delivery_id"]),
        )
    return dict(
        sequence=sequence, reference=row["reference"], token=token, expires=now + 60,
        state=STATE_DISPATCHED, state_label=STATE_LABELS[STATE_DISPATCHED],
    )


@router.post("/evidence/claim")
def claim_evidence(item: Lease):
    """领取一个可立即尝试的续办号（在库、未派发、未执行中）。"""
    with database() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT sequence FROM sevidence "
            "WHERE state=? AND done=0 AND COALESCE(expires,0)<=? "
            "ORDER BY created, sequence LIMIT 1",
            (STATE_AVAILABLE, now),
        ).fetchone()
        if row is None:
            raise HTTPException(409, "暂时没有可领取的续办序号")
        return _claim_sequence(conn, row["sequence"], item.worker, now=now)


@router.post("/evidence/claim/{sequence}")
def claim_sequence(sequence: str, item: Lease):
    with database() as conn:
        return _claim_sequence(conn, sequence, item.worker)


@router.post("/evidence/{sequence}/ack")
def acknowledge_evidence(sequence: str, receipt: Receipt):
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM sevidence WHERE sequence=?", (sequence,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "续办序号不存在")
        if row["done"]:
            return dict(public_evidence(row), duplicate=True)
        if row["token"] != receipt.token or (row["expires"] or 0) <= time.time():
            raise HTTPException(409, "租约已失效，重新领取后确认")
        conn.execute(
            "UPDATE sevidence SET done=1, expires=NULL WHERE sequence=?", (sequence,)
        )
        if row["delivery_id"] is not None:
            conn.execute(
                "UPDATE deliveries SET done=1 WHERE id=?", (row["delivery_id"],)
            )
        row = conn.execute(
            "SELECT * FROM sevidence WHERE sequence=?", (sequence,)
        ).fetchone()
        return public_evidence(row)


@router.get("/evidence")
def list_evidence(
    request_id: str | None = None, sequence: str | None = None
):
    with database() as conn:
        sql = "SELECT * FROM sevidence"
        clauses, params = [], []
        if request_id:
            clauses.append("request_id=?")
            params.append(request_id)
        if sequence:
            clauses.append("sequence=?")
            params.append(sequence)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY created, sequence"
        return [public_evidence(row) for row in conn.execute(sql, params)]


@router.get("/evidence/{sequence}/receipt")
def evidence_receipt(sequence: str):
    """按原号查询当时的办结凭证；已派发的序号不会被再次派发。"""
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM sevidence WHERE sequence=?", (sequence,)
        ).fetchone()
        if row is None:
            delivery = conn.execute(
                "SELECT * FROM deliveries WHERE reference=?", (sequence,)
            ).fetchone()
            if delivery is None:
                raise HTTPException(404, f"序号 {sequence} 没有留存依据或续办记录")
            return dict(
                sequence=sequence, reference=delivery["reference"], status="已派发",
                state=STATE_DISPATCHED, state_label=STATE_LABELS[STATE_DISPATCHED],
                done=bool(delivery["done"]), evidence_ref=None, reason=None,
                request_id=None, claims=[], source="deliveries",
            )
        claims = conn.execute(
            "SELECT worker, token, claimed, request_id FROM sevidence_claims "
            "WHERE sequence=? ORDER BY id",
            (sequence,),
        ).fetchall()
        return dict(
            public_evidence(row),
            claims=[
                dict(worker=claim["worker"], token=claim["token"],
                     claimed=claim["claimed"], request_id=claim["request_id"])
                for claim in claims
            ],
        )


@router.post("/evidence/{sequence}/refile")
def refile_evidence(sequence: str, filing: EvidenceFiling):
    """补交归档证明：把暂不可读的序号接通到原申请，保留此前未能找回的原因。"""
    with database() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT * FROM sevidence WHERE sequence=?", (sequence,)
        ).fetchone()
        if row is None:
            raise HTTPException(409, f"序号 {sequence} 没有待取证的留存依据")
        if row["state"] == STATE_DISPATCHED or row["done"]:
            raise HTTPException(409, f"序号 {sequence} 已派出，不可再派")
        missing_reason = row["reason"] or "此前未能找回归档证明"
        reason = f"{missing_reason}；归档证明 {filing.evidence_ref} 已补交"
        _upsert_evidence(
            conn, sequence, STATE_AVAILABLE,
            evidence_ref=filing.evidence_ref,
            reason=reason,
            request_id=filing.request_id or row["request_id"],
            origin=row["origin"],
            delivery_id=row["delivery_id"],
            created=row["created"],
        )
        conn.execute("UPDATE sevidence SET created=? WHERE sequence=?", (now, sequence))
        row = conn.execute(
            "SELECT * FROM sevidence WHERE sequence=?", (sequence,)
        ).fetchone()
        return public_evidence(row)


# ---------------------------------------------------------------------------
# 重放核准：逐号定性、消费可续办号并保留办结记录
# ---------------------------------------------------------------------------


def _prior_outcomes(record: dict[str, Any] | None) -> dict[str, dict[str, Any]]:
    if not record:
        return {}
    return {
        str(item.get("sequence")): item
        for item in record.get("续办结果", [])
        if item.get("sequence") is not None
    }


def _outcome(
    sequence: str,
    result: str,
    status: str,
    state: str,
    *,
    reason: str | None = None,
    evidence_ref: str | None = None,
    **extra: Any,
) -> dict[str, Any]:
    outcome = dict(
        sequence=sequence,
        result=result,
        status=status,
        state=state,
        state_label=STATE_LABELS.get(state, state),
        evidence_ref=evidence_ref,
        reason=reason,
        claimable=result in ("available", "claimed"),
    )
    outcome.update(extra)
    return outcome


def evaluate_request(
    request: ReplayApproval,
    prior_record: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], str]:
    """核准主体：在一个事务里逐号定性并消费可立即续办的序号。

    已经派出的编号只回读当时的办结结果，绝不再次派发；补交后变为可用的
    序号则接入原申请并当场派发。返回 ``(续办结果, 核准状态)``。
    """
    try:
        keys = sequence_keys(request.start, request.end)
    except ValueError as error:
        raise HTTPException(422, str(error)) from error
    claimed = {item.sequence: item for item in request.checkpoints}
    prior = _prior_outcomes(prior_record)
    outcomes: list[dict[str, Any]] = []
    with database() as conn:
        now = time.time()
        for sequence in keys:
            previous = prior.get(sequence)
            if previous and previous.get("result") in ("claimed", "already_dispatched"):
                # 原来核准过的重放序号保留在办结记录里，不因重查而重派。
                outcomes.append(dict(previous))
                continue
            if previous and previous.get("result") == "source_gap":
                # 从未产生的序号保留来源缺口结论，不因重查建立待取证项。
                outcomes.append(dict(previous))
                continue
            state, evidence_ref, reason, delivery_id = _checkpoint_for(
                conn, sequence, claimed)
            if previous:
                evidence_ref = previous.get("evidence_ref") or evidence_ref
            if state == STATE_NEVER:
                outcomes.append(_outcome(
                    sequence, "source_gap", "来源缺口", STATE_NEVER,
                    reason=reason or f"序号 {sequence} 从未产生，来源缺口",
                ))
                continue
            if state == STATE_DISPATCHED:
                credentials = _prior_outcomes(prior_record).get(sequence) or {}
                outcomes.append(_outcome(
                    sequence, "already_dispatched", "已派发", STATE_DISPATCHED,
                    reason="该序号此前已经派出，不可再派",
                    evidence_ref=evidence_ref,
                    **{
                        key: credentials.get(key)
                        for key in ("token", "expires", "reference")
                        if credentials.get(key) is not None
                    },
                ))
                continue
            if state == STATE_SEALED:
                # 只对已有留存依据但暂不可读的序号建立待取证项。
                sealed_reason = reason or "已封存，暂不可读；未找到已登记的归档证明"
                _upsert_evidence(
                    conn, sequence, STATE_SEALED,
                    evidence_ref=evidence_ref, reason=sealed_reason,
                    request_id=request.request_id, origin=request.reason,
                    delivery_id=delivery_id, created=now,
                )
                outcomes.append(_outcome(
                    sequence, "pending_evidence", "待取证", STATE_SEALED,
                    reason=sealed_reason, evidence_ref=evidence_ref,
                ))
                continue
            # available：可以立即尝试。登记为续办号后当场派发。
            _upsert_evidence(
                conn, sequence, STATE_AVAILABLE,
                evidence_ref=evidence_ref, reason=reason,
                request_id=request.request_id, origin=request.reason,
                delivery_id=delivery_id, created=now,
            )
            try:
                lease = _claim_sequence(
                    conn, sequence,
                    request.operator or "重放核准",
                    now=now, request_id=request.request_id,
                )
            except HTTPException as error:
                outcomes.append(_outcome(
                    sequence, "retry_later", "暂不可领", STATE_AVAILABLE,
                    reason=str(error.detail), evidence_ref=evidence_ref,
                ))
                continue
            outcomes.append(_outcome(
                sequence, "claimed", "执行中", STATE_DISPATCHED,
                reason=reason, evidence_ref=evidence_ref,
                token=lease["token"], expires=lease["expires"],
                reference=lease["reference"],
            ))
    return outcomes, _request_status(outcomes)


def _request_status(outcomes: list[dict[str, Any]]) -> str:
    """申请级状态：待取证 > 可续办 > 已办结；来源缺口不阻断其余序号的续办。"""
    if any(
        item["result"] in ("pending_evidence", "retry_later")
        for item in outcomes
    ):
        return "待取证"
    if any(item["result"] == "available" for item in outcomes):
        return "可续办"
    if any(
        item["result"] in ("claimed", "already_dispatched")
        for item in outcomes
    ):
        return "已办结"
    return "来源缺口"


def build_record(
    request: ReplayApproval,
    outcomes: list[dict[str, Any]],
    status: str,
    *,
    credentials: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """生成办结记录。派发凭证单列在 ``办结凭证``，续办结果只留定性结论。"""
    credentials = dict(credentials or {})
    for item in outcomes:
        if item.get("result") in ("claimed", "already_dispatched") and item.get("token"):
            credentials[item["sequence"]] = {
                key: item.get(key)
                for key in ("token", "expires", "reference")
                if item.get(key) is not None
            }
    approved = [
        item["sequence"] for item in outcomes
        if item["result"] in ("claimed", "already_dispatched")
    ]
    pending = [
        item["sequence"] for item in outcomes
        if item["result"] == "available"
    ]
    unresolved = [
        dict(sequence=item["sequence"], result=item["result"],
             status=item["status"], reason=item["reason"])
        for item in outcomes
        if item["result"] not in ("claimed", "already_dispatched")
    ]
    stored = [
        {key: value for key, value in item.items() if key not in ("token", "expires")}
        for item in outcomes
    ]
    return {
        "申请编号": request.request_id,
        "起始序号": request.start,
        "截止序号": request.end,
        "重放原因": request.reason,
        "核准状态": status,
        "核准时刻": _now_text(),
        "已核准序号": approved,
        "已派发序号": approved,
        "待续办序号": pending,
        "未能找回": unresolved,
        "续办结果": stored,
        "办结凭证": credentials,
    }


def write_record(
    request: ReplayApproval,
    outcomes: list[dict[str, Any]],
    status: str,
    *,
    opened: str | None = None,
    record: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """把办结记录写回重放申请。后续操作以该记录为准。"""
    if record is None:
        record = build_record(request, outcomes, status)
    record["核准状态"] = status
    record["已核准序号"] = [
        item["sequence"] for item in outcomes
        if item["result"] in ("claimed", "already_dispatched")
    ]
    record["已派发序号"] = record["已核准序号"]
    record["待续办序号"] = [
        item["sequence"] for item in outcomes if item["result"] == "available"
    ]
    record["续办结果"] = outcomes
    with store_module.store.edit("replay"):
        rows = store_module.store.rows("replay")
        entry = None
        if request.replay_id is not None:
            entry = next(
                (row for row in rows if int(row.get("id", 0)) == request.replay_id),
                None,
            )
        if entry is None:
            entry = next(
                (row for row in rows
                 if str(row.get("登记编号") or "") == request.request_id),
                None,
            )
        if entry is None:
            entry = {
                "id": max((int(row.get("id", 0)) for row in rows), default=0) + 1,
                "起始序号": request.start,
                "截止序号": request.end,
                "重放原因": request.reason,
                "登记编号": request.request_id,
                "负责人": request.operator,
                "生效版本": None,
                "附注": request.remark,
                "status": "已确认",
            }
            rows.append(entry)
        entry["登记编号"] = entry.get("登记编号") or request.request_id
        entry["起始序号"] = entry.get("起始序号") or request.start
        entry["截止序号"] = entry.get("截止序号") or request.end
        entry["重放原因"] = entry.get("重放原因") or request.reason
        previous = entry.get("办结记录")
        if previous:
            record["首次核准时刻"] = (
                previous.get("首次核准时刻") or previous.get("核准时刻")
                or record["核准时刻"]
            )
            record["办结凭证"] = {
                **(previous.get("办结凭证") or {}),
                **(record.get("办结凭证") or {}),
            }
        record.setdefault("首次核准时刻", opened or record["核准时刻"])
        entry["办结记录"] = record
        entry["status"] = "待确认" if status == "待取证" else "已确认"
        entry["pending"] = entry["status"] != "已确认"
        return record


def read_record(request_id: str) -> dict[str, Any] | None:
    rows = store_module.store.rows("replay")
    for row in rows:
        record = row.get("办结记录")
        if record and str(record.get("申请编号") or row.get("登记编号")) == request_id:
            return dict(record, 记录ID=row.get("id"), 状态=row.get("status"))
    return None


def refresh_record(request_id: str, record: dict[str, Any]) -> dict[str, Any]:
    """按留存侧现状刷新办结记录里的续办结果。

    只有原本待取证、如今补证可用的序号会转为 ``available``（可续办资格），
    真正派发的动作仍由领取接口完成。记录里已派发的凭证与未能找回的原因保持不变。
    """
    sequences = [
        str(item.get("sequence"))
        for item in record.get("续办结果", [])
        if item.get("sequence") is not None
    ]
    items: dict[str, sqlite3.Row] = {}
    if sequences:
        with database() as conn:
            items = {
                row["sequence"]: row
                for row in conn.execute(
                    "SELECT * FROM sevidence WHERE sequence IN "
                    "(" + ",".join("?" for _ in sequences) + ")",
                    sequences,
                ).fetchall()
            }
    outcomes = []
    for outcome in record.get("续办结果", []):
        sequence = str(outcome.get("sequence"))
        row = items.get(sequence)
        item = dict(outcome)
        if row is not None and item.get("result") == "pending_evidence" \
                and row["state"] == STATE_AVAILABLE and not row["done"]:
            item.pop("token", None)
            item.pop("expires", None)
            item.update(
                result="available", status="待领取", state=STATE_AVAILABLE,
                state_label=STATE_LABELS[STATE_AVAILABLE],
                evidence_ref=row["evidence_ref"] or item.get("evidence_ref"),
                claimable=True,
            )
        if row is not None and row["state"] == STATE_DISPATCHED \
                and item.get("result") not in ("claimed", "already_dispatched"):
            prior_token = (record.get("办结凭证") or {}).get(sequence, {})
            item.pop("token", None)
            item.pop("expires", None)
            item.update(
                result="already_dispatched", status="已派发",
                state=STATE_DISPATCHED,
                state_label=STATE_LABELS[STATE_DISPATCHED], claimable=False,
            )
            if prior_token.get("token"):
                item["token"] = prior_token["token"]
        outcomes.append(item)
    credentials = dict(record.get("办结凭证") or {})
    for item in outcomes:
        if item.get("result") in ("claimed", "already_dispatched") and item.get("token"):
            credentials[item["sequence"]] = {
                key: item.get(key)
                for key in ("token", "expires", "reference")
                if item.get(key) is not None
            }
    record = dict(record)
    record["续办结果"] = outcomes
    record["核准状态"] = _request_status(outcomes)
    record["已核准序号"] = [
        item["sequence"] for item in outcomes
        if item["result"] in ("claimed", "already_dispatched")
    ]
    record["已派发序号"] = record["已核准序号"]
    record["待续办序号"] = [
        item["sequence"] for item in outcomes
        if item["result"] == "available"
    ]
    record["未能找回"] = [
        dict(sequence=item["sequence"], result=item["result"],
             status=item["status"], reason=item["reason"])
        for item in outcomes
        if item["result"] not in ("claimed", "already_dispatched")
    ]
    record["办结凭证"] = credentials
    return record


@router.post("/evidence/requests")
def approve_replay(request: ReplayApproval):
    """核准跨留存期重放：逐号定性并消费可续办的续办号。"""
    prior = read_record(request.request_id)
    outcomes, status = evaluate_request(request, prior)
    record = write_record(request, outcomes, status)
    claimed = [item for item in outcomes if item["result"] == "claimed"]
    return dict(
        request_id=request.request_id,
        start=request.start,
        end=request.end,
        status=status,
        outcomes=outcomes,
        record=record,
        consumed=[item["sequence"] for item in claimed],
    )


@router.get("/evidence/requests/{request_id}")
def request_record(request_id: str):
    """按申请编号（如 R26）查询办结记录与续办结果。"""
    record = read_record(request_id)
    if record is None:
        raise HTTPException(404, f"重放申请 {request_id} 尚无办结记录")
    record = refresh_record(request_id, record)
    with database() as conn:
        rows = conn.execute(
            "SELECT * FROM sevidence WHERE request_id=? ORDER BY created, sequence",
            (request_id,),
        ).fetchall()
    return dict(
        record,
        sequence_items=[public_evidence(row) for row in rows],
    )


@router.post("/evidence/requests/{request_id}/claim")
def claim_from_record(request_id: str, item: Lease):
    """按办结记录领用：一次只派出一个仍有续办资格的序号。

    记录里标记已派发的序号只回读当时凭证，不会再次派发；从未产生的序号
    交代来源缺口；仍待取证的序号给出待取证原因；补证后已可用的序号则接入
    原申请并当场派发。
    """
    record = read_record(request_id)
    if record is None:
        raise HTTPException(404, f"重放申请 {request_id} 尚无办结记录")
    record = refresh_record(request_id, record)
    granted = None
    results = []
    with database() as conn:
        for outcome in record.get("续办结果", []):
            sequence = str(outcome.get("sequence"))
            credentials = (record.get("办结凭证") or {}).get(sequence) or {}
            if outcome.get("result") in ("claimed", "already_dispatched"):
                results.append(_outcome(
                    sequence, "already_dispatched", "已派发", STATE_DISPATCHED,
                    reason="该序号已经派发，不可再派，只可查询当时办结凭证",
                    token=outcome.get("token") or credentials.get("token"),
                    evidence_ref=outcome.get("evidence_ref"),
                ))
                continue
            if outcome.get("result") == "source_gap":
                results.append(_outcome(
                    sequence, "source_gap", "来源缺口", STATE_NEVER,
                    reason=outcome.get("reason"),
                ))
                continue
            row = conn.execute(
                "SELECT * FROM sevidence WHERE sequence=?", (sequence,)
            ).fetchone()
            if row is None:
                results.append(_outcome(
                    sequence, "pending_evidence", "待取证", STATE_SEALED,
                    reason=outcome.get("reason"),
                ))
                continue
            if row["done"] or row["state"] == STATE_DISPATCHED:
                results.append(_outcome(
                    sequence, "already_dispatched", "已派发", STATE_DISPATCHED,
                    reason="该序号已经派发，不可再派，只可查询当时办结凭证",
                    evidence_ref=row["evidence_ref"],
                    token=credentials.get("token"),
                ))
                continue
            if row["state"] == STATE_AVAILABLE:
                if granted is None:
                    lease = _claim_sequence(
                        conn, sequence, item.worker, request_id=request_id)
                    granted = sequence
                    results.append(_outcome(
                        sequence, "claimed", "执行中", STATE_DISPATCHED,
                        reason=outcome.get("reason"), token=lease["token"],
                        expires=lease["expires"], reference=lease["reference"],
                        evidence_ref=row["evidence_ref"],
                    ))
                else:
                    results.append(_outcome(
                        sequence, "available", "待领取", STATE_AVAILABLE,
                        reason="可续办，等待下一次领取",
                        evidence_ref=row["evidence_ref"],
                    ))
                continue
            results.append(_outcome(
                sequence, "pending_evidence", "待取证", STATE_SEALED,
                reason=outcome.get("reason"),
            ))
    write_record(
        ReplayApproval(
            request_id=request_id,
            start=str(record.get("起始序号")),
            end=str(record.get("截止序号")),
            reason=str(record.get("重放原因")),
        ),
        results,
        _request_status(results),
        opened=record.get("首次核准时刻"),
        record=refresh_record(request_id, record),
    )
    return dict(request_id=request_id, granted=granted, outcomes=results)


@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        conn.execute(
            "INSERT INTO deliveries(reference,message) VALUES (?,?) ON CONFLICT(reference) DO NOTHING",
            (item.reference, item.message),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        return public(row)


@router.get("/jobs")
def jobs():
    with database() as conn:
        return [
            public(row)
            for row in conn.execute(
                "SELECT * FROM deliveries ORDER BY id DESC LIMIT 100"
            )
        ]


@router.post("/claim")
def claim(item: Lease):
    with database() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT id FROM deliveries WHERE done=0 AND COALESCE(expires,0)<=? ORDER BY id LIMIT 1",
            (now,),
        ).fetchone()
        if row is None:
            raise HTTPException(409, "暂时没有可领取的投递")
        token = uuid4().hex
        conn.execute(
            "UPDATE deliveries SET worker=?,token=?,expires=? WHERE id=?",
            (item.worker, token, now + 60, row["id"]),
        )
        return dict(id=row["id"], token=token, expires=now + 60)


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        if row["token"] != receipt.token or (
            not row["done"] and row["expires"] <= time.time()
        ):
            raise HTTPException(409, "租约已失效，重新领取后确认")
        conn.execute("UPDATE deliveries SET done=1 WHERE id=?", (job_id,))
        return dict(id=job_id, state="已完成")

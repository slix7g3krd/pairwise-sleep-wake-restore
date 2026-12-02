"""休眠唤醒后状态恢复。

六个修复点与函数的对应关系：

1. 倒计时按墙上时间 —— :func:`slw_wall_clock`
   倒计时只保存 *绝对到期时刻*，展示时每次用当前墙上时间重算剩余值，
   休眠多久就自然扣除多久，绝不靠 setInterval 递减。
2. 网络按唤醒探测 —— :func:`slw_network_probe`
   唤醒事件触发退避探测（而不是等用户点刷新），探测成功才把
   在线状态翻回 online 并触发续传/重放。
3. 任务按幂等续传 —— :func:`slw_idempotent_resume`
   每个上传分片带 (任务, 分片序号) 幂等键，服务端去重，
   唤醒后续传不会产生第二条文件记录。
4. 时间戳按服务端校准 —— :func:`slw_time_calibrate`
   用多次往返采样中位数算出本地时钟偏移，写入与过期判定一律走
   *校准后时间*；本地时钟被系统回拨也不会把正常同步误判为过期。
5. 定时器按单实例 —— :func:`slw_timer_single`
   同名定时器只有一个实例，重复注册先清旧的；唤醒后先清空
   休眠期间堆积的定时器再重建，避免每秒刷新数次。
6. 状态按唤醒事件重建 —— :func:`slw_state_rebuild`
   唤醒是一条单一事件，倒计时、网络探测、续传、时钟校准、
   定时器重建都挂在这一个事件上，恢复出一致的运行态。

其余九个函数（load/build/render/validate/metrics/audit/fallback/
determinism/replay）覆盖持久化、视图、校验、指标、审计、离线兜底、
确定性与事件重放等生命周期环节。

全部逻辑只依赖标准库，时钟可注入，默认使用真实墙上时间。
"""

from __future__ import annotations

import json
import statistics
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

__all__ = [
    "ManualClock",
    "FakeServer",
    "Engine",
    "slw_wall_clock",
    "slw_network_probe",
    "slw_idempotent_resume",
    "slw_time_calibrate",
    "slw_timer_single",
    "slw_state_rebuild",
    "load_sleepwake",
    "build_sleepwake",
    "render_sleepwake",
    "validate_sleepwake",
    "metrics_sleepwake",
    "audit_sleepwake",
    "fallback_sleepwake",
    "determinism_sleepwake",
    "replay_sleepwake",
]

# 两次 tick 间隔超过该阈值即认定中间发生过休眠（毫秒）。
DEFAULT_WAKE_GAP_MS = 30_000
# 唤醒后网络探测的退避序列（毫秒）。
PROBE_BACKOFF_MS = (0, 500, 2_000, 5_000)
SCHEMA_VERSION = 1


# ---------------------------------------------------------------------------
# 时钟与服务端
# ---------------------------------------------------------------------------


class ManualClock:
    """可脚本控制的时钟，测试与确定性重放使用。"""

    def __init__(self, now_ms: int = 0) -> None:
        self.now_ms = int(now_ms)

    def __call__(self) -> int:
        return self.now_ms

    def advance(self, ms: int) -> None:
        self.now_ms += int(ms)

    def set(self, ms: int) -> None:
        self.now_ms = int(ms)


def _system_clock_ms() -> int:
    return int(time.time() * 1000)


class FakeServer:
    """带独立时钟与幂等去重的服务端替身。

    服务端时钟可能与本地存在偏移（模拟唤醒后系统时间被校准），
    上传接口按幂等键去重，同步写入按版本向量判定过期。
    """

    def __init__(
        self,
        clock: Callable[[], int] = _system_clock_ms,
        offset_ms: int = 0,
        fail_probes: int = 0,
    ) -> None:
        self._clock = clock
        self.offset_ms = int(offset_ms)
        self._fail_probes_left = int(fail_probes)
        self.records: Dict[str, Dict[str, Any]] = {}
        self.uploads: Dict[str, Dict[str, Any]] = {}
        self.sync_log: List[Dict[str, Any]] = []
        self.probe_count = 0

    def now_ms(self) -> int:
        return int(self._clock()) + self.offset_ms

    # -- 网络探测 -------------------------------------------------------

    def probe(self) -> bool:
        self.probe_count += 1
        if self._fail_probes_left > 0:
            self._fail_probes_left -= 1
            return False
        return True

    # -- 幂等上传 -------------------------------------------------------

    def upload_chunk(self, idem_key: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        existing = self.uploads.get(idem_key)
        if existing is not None:
            # 同一幂等键：原样返回首次结果，绝不产生第二条记录。
            return {"duplicate": True, "accepted": False, "key": idem_key,
                    "record": existing}
        record = {
            "key": idem_key,
            "file_id": payload["file_id"],
            "chunk": payload["chunk"],
            "total_chunks": payload["total_chunks"],
            "server_ts": self.now_ms(),
        }
        self.uploads[idem_key] = record
        # 同一文件只落一条文件记录（分片汇聚）。
        files = self.records.setdefault(
            payload["file_id"],
            {"file_id": payload["file_id"], "chunks": [], "server_ts": self.now_ms()},
        )
        files["chunks"].append(payload["chunk"])
        files["chunks"].sort()
        return {"duplicate": False, "accepted": True, "key": idem_key,
                "record": record}

    # -- 同步写入（版本向量判定过期） -----------------------------------

    def sync_write(self, record: Dict[str, Any]) -> Dict[str, Any]:
        latest = next(
            (r for r in reversed(self.sync_log) if r["entity"] == record["entity"]),
            None,
        )
        stale = bool(
            latest is not None
            and (
                record["version"] < latest["version"]
                or (
                    record["version"] == latest["version"]
                    and record["cal_ts"] < latest["cal_ts"]
                )
            )
        )
        if stale:
            return {"accepted": False, "stale": True, "server_ts": self.now_ms()}
        stored = dict(record)
        stored["server_ts"] = self.now_ms()
        self.sync_log.append(stored)
        return {"accepted": True, "stale": False, "server_ts": self.now_ms()}


# ---------------------------------------------------------------------------
# 数据模型
# ---------------------------------------------------------------------------


@dataclass
class UploadTask:
    task_id: str
    file_id: str
    total_chunks: int
    uploaded_chunks: List[int] = field(default_factory=list)
    status: str = "pending"  # pending | paused | uploading | completed
    last_error: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "task_id": self.task_id,
            "file_id": self.file_id,
            "total_chunks": self.total_chunks,
            "uploaded_chunks": list(self.uploaded_chunks),
            "status": self.status,
            "last_error": self.last_error,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "UploadTask":
        return cls(
            task_id=data["task_id"],
            file_id=data["file_id"],
            total_chunks=int(data["total_chunks"]),
            uploaded_chunks=list(data.get("uploaded_chunks", [])),
            status=data.get("status", "pending"),
            last_error=data.get("last_error"),
        )


# ---------------------------------------------------------------------------
# 核心引擎
# ---------------------------------------------------------------------------


class Engine:
    """休眠唤醒状态机。时间一律以毫秒计，时钟可注入。"""

    def __init__(
        self,
        clock: Optional[Callable[[], int]] = None,
        server: Optional[FakeServer] = None,
        wake_gap_ms: int = DEFAULT_WAKE_GAP_MS,
    ) -> None:
        self.clock = clock or _system_clock_ms
        self.server = server or FakeServer(self.clock)
        self.wake_gap_ms = int(wake_gap_ms)

        self.offset_ms = 0                 # 本地 -> 服务端校准偏移
        self.calibrated = False
        self.online = True
        self.deadline_ms: Optional[int] = None  # 倒计时绝对到期时刻（本地钟）

        self.tasks: Dict[str, UploadTask] = {}
        self.timers: Dict[str, Callable[[], None]] = {}
        self.outbox: List[Dict[str, Any]] = []
        self.audit_log: List[Dict[str, Any]] = []

        self.wake_count = 0
        self.probe_attempts = 0
        self.duplicates_blocked = 0
        self.stale_rejected = 0
        self.timer_replaced = 0

        self.last_tick_ms = self.clock()
        self._probe_step = 0
        self._next_probe_ms: Optional[int] = None

    # -- 审计 -----------------------------------------------------------

    def audit(self, event: str, **detail: Any) -> Dict[str, Any]:
        entry = {
            "event": event,
            "local_ts": self.clock(),
            "cal_ts": self.cal_now_ms(),
            "detail": detail,
        }
        self.audit_log.append(entry)
        return entry

    # -- 修复点 4：服务端时钟校准 ---------------------------------------

    def calibrate(self, samples: Sequence[Tuple[int, int, int]] = ()) -> int:
        """根据 (本地发起, 服务端应答, 本地收到) 往返样本计算偏移。

        无样本时对服务端做 3 次轻量往返采样；偏移取各样本中位数，
        之后所有写入时间戳与过期判定都走校准后的时间。
        """
        if not samples:
            samples = tuple(self._sample_once() for _ in range(3))
        offsets = [
            srv - (t0 + t1) // 2 for t0, srv, t1 in samples if t1 >= t0
        ]
        if not offsets:
            raise ValueError("calibration samples must contain at least one RTT")
        self.offset_ms = int(statistics.median(offsets))
        self.calibrated = True
        self.audit("time_calibrated", offset_ms=self.offset_ms,
                   samples=len(samples))
        return self.offset_ms

    def _sample_once(self) -> Tuple[int, int]:
        t0 = self.clock()
        srv = self.server.now_ms()
        t1 = self.clock()
        return t0, srv, t1

    def cal_now_ms(self) -> int:
        """校准后的当前时间（等价于服务端视角的现在）。"""
        return self.clock() + self.offset_ms

    # -- 修复点 1：墙上时间倒计时 ---------------------------------------

    def start_countdown(self, duration_ms: int) -> Dict[str, Any]:
        self.deadline_ms = self.clock() + int(duration_ms)
        self.audit("countdown_started", deadline_ms=self.deadline_ms,
                   duration_ms=int(duration_ms))
        return self.render()["countdown"]

    def remaining_ms(self) -> int:
        if self.deadline_ms is None:
            return 0
        return max(0, self.deadline_ms - self.clock())

    # -- 修复点 5：单实例定时器 -----------------------------------------

    def register_timer(self, name: str, callback: Callable[[], None]) -> bool:
        replaced = name in self.timers
        if replaced:
            self.timer_replaced += 1
        self.timers[name] = callback  # 同名直接覆盖，旧实例不再触发
        self.audit("timer_registered", name=name, replaced=replaced)
        return replaced

    def clear_timers(self) -> int:
        n = len(self.timers)
        self.timers.clear()
        return n

    def fire_timer(self, name: str) -> bool:
        cb = self.timers.get(name)
        if cb is None:
            return False
        cb()
        return True

    # -- 休眠 / 唤醒 ----------------------------------------------------

    def sleep(self) -> Dict[str, Any]:
        self.audit("sleep")
        # 合盖：定时器与探测全部停摆，状态保留，醒来按事件重建。
        self.clear_timers()
        self._next_probe_ms = None
        return {"slept_at": self.clock()}

    def handle_wake(self) -> Dict[str, Any]:
        """修复点 6：唤醒事件 —— 所有恢复动作只挂在这一个入口。"""
        self.wake_count += 1
        now = self.clock()
        gap = now - self.last_tick_ms
        self.last_tick_ms = now
        self.audit("wake", gap_ms=gap)

        # 休眠期间网络大概率已断：先标记离线，立刻做首轮探测（修复点 2），
        # 失败则按退避序列由 maybe_probe 自动重试。
        self.online = False
        self.probe_attempts = 0
        self._probe_step = 0
        self._next_probe_ms = now
        self.probe_once()

        # 定时器单实例重建（修复点 5）：先清后建，杜绝堆积。
        self.clear_timers()
        self._rebuild_timers()

        # 时钟校准（修复点 4）：唤醒后系统时间可能已被校准。
        try:
            self.calibrate()
        except ValueError:
            pass

        # 幂等续传（修复点 3）：探测成功后由 maybe_probe 触发。
        self.resume_uploads()
        self._flush_outbox()
        return self.render()

    def _rebuild_timers(self) -> None:
        # 唤醒后固定重建的两个单实例定时器（无倒计时也保留心跳占位）；
        # 业务定时器需由上层凭持久化状态重新注册。
        self.register_timer("countdown-heartbeat", lambda: None)
        self.register_timer("network-watchdog", lambda: None)

    # -- 修复点 2：唤醒探测 ---------------------------------------------

    def probe_once(self) -> bool:
        self.probe_attempts += 1
        ok = bool(self.server.probe())
        if ok:
            self.online = True
            self._next_probe_ms = None
            self._probe_step = 0
            self.audit("probe_ok", attempt=self.probe_attempts)
            # 网络恢复：立刻补做续传与离线写入。
            self.resume_uploads()
            self._flush_outbox()
        else:
            self.online = False
            step = min(self._probe_step, len(PROBE_BACKOFF_MS) - 1)
            self._next_probe_ms = self.clock() + PROBE_BACKOFF_MS[step]
            self._probe_step += 1
            self.audit("probe_failed", attempt=self.probe_attempts,
                       next_probe_ms=self._next_probe_ms)
        return ok

    def maybe_probe(self) -> Optional[bool]:
        """到点才探测；未安排或未到退避时刻返回 None。"""
        if self._next_probe_ms is None:
            return None
        if self.clock() < self._next_probe_ms:
            return None
        return self.probe_once()

    def tick(self, now_ms: Optional[int] = None) -> Dict[str, Any]:
        """驱动入口；两次 tick 间隔超过阈值即视为休眠后唤醒。"""
        if now_ms is not None and isinstance(self.clock, ManualClock):
            self.clock.set(int(now_ms))
        now = self.clock()
        gap = now - self.last_tick_ms
        self.last_tick_ms = now
        if gap > self.wake_gap_ms:
            self.handle_wake()
        self.maybe_probe()
        return self.render()

    # -- 修复点 3：幂等续传 ---------------------------------------------

    @staticmethod
    def idem_key(task_id: str, chunk: int) -> str:
        return f"upload:{task_id}:chunk:{int(chunk)}"

    def start_upload(self, task_id: str, file_id: str, total_chunks: int) -> UploadTask:
        task = UploadTask(task_id=task_id, file_id=file_id,
                          total_chunks=int(total_chunks))
        self.tasks[task_id] = task
        self.audit("upload_started", task_id=task_id, file_id=file_id,
                   total_chunks=total_chunks)
        return task

    def upload_chunk(self, task_id: str, chunk: int) -> Dict[str, Any]:
        task = self.tasks[task_id]
        chunk = int(chunk)
        if chunk in task.uploaded_chunks:
            # 本地已确认的分片直接短路，连请求都不重复发。
            self.duplicates_blocked += 1
            return {"duplicate": True, "accepted": False, "local": True,
                    "key": self.idem_key(task_id, chunk)}
        if not self.online:
            task.status = "paused"
            task.last_error = "offline"
            self.audit("upload_paused_offline", task_id=task_id, chunk=chunk)
            return {"duplicate": False, "accepted": False, "offline": True}

        task.status = "uploading"
        result = self.server.upload_chunk(
            self.idem_key(task_id, chunk),
            {"file_id": task.file_id, "chunk": chunk,
             "total_chunks": task.total_chunks},
        )
        if result["accepted"]:
            task.uploaded_chunks.append(chunk)
            task.uploaded_chunks.sort()
        elif result.get("duplicate"):
            # 服务端已收过（典型的唤醒后重发）：记账但不新增记录。
            self.duplicates_blocked += 1
            if chunk not in task.uploaded_chunks:
                task.uploaded_chunks.append(chunk)
                task.uploaded_chunks.sort()
        if len(task.uploaded_chunks) >= task.total_chunks:
            task.status = "completed"
            self.audit("upload_completed", task_id=task_id,
                       file_id=task.file_id)
        return result

    def resume_uploads(self) -> List[Dict[str, Any]]:
        """唤醒/网络恢复后续传：只补未确认分片，全程幂等。"""
        results: List[Dict[str, Any]] = []
        if not self.online:
            return results
        for task in self.tasks.values():
            if task.status == "completed":
                continue
            for chunk in range(task.total_chunks):
                if chunk not in task.uploaded_chunks:
                    results.append(self.upload_chunk(task.task_id, chunk))
        return results

    # -- 离线兜底与校准时间戳同步 ---------------------------------------

    def _flush_outbox(self) -> List[Dict[str, Any]]:
        if not self.online or not self.outbox:
            return []
        results = []
        pending = self.outbox
        self.outbox = []
        for item in pending:
            results.append(self.sync_write(item["entity"], item["payload"],
                                           version=item["version"]))
        return results

    def sync_write(self, entity: str, payload: Any, version: int = 1) -> Dict[str, Any]:
        record = {
            "entity": entity,
            "payload": payload,
            "version": int(version),
            # 关键：时间戳写校准后的时间，永不写未校准的本地钟。
            "local_ts": self.clock(),
            "cal_ts": self.cal_now_ms(),
        }
        if not self.online:
            self.outbox.append(record)
            return {"accepted": False, "queued": True, "cal_ts": record["cal_ts"]}
        result = self.server.sync_write(record)
        if result.get("stale"):
            self.stale_rejected += 1
            self.audit("sync_stale_rejected", entity=entity,
                       version=record["version"])
        return result

    # -- 持久化 / 视图 / 校验 / 指标 / 兜底 ------------------------------

    def to_dict(self) -> Dict[str, Any]:
        return {
            "schema": SCHEMA_VERSION,
            "offset_ms": self.offset_ms,
            "calibrated": self.calibrated,
            "online": self.online,
            "deadline_ms": self.deadline_ms,
            "tasks": {k: t.to_dict() for k, t in self.tasks.items()},
            "outbox": list(self.outbox),
            "audit_log": list(self.audit_log),
            "wake_count": self.wake_count,
            "probe_attempts": self.probe_attempts,
            "duplicates_blocked": self.duplicates_blocked,
            "stale_rejected": self.stale_rejected,
            "timer_replaced": self.timer_replaced,
        }

    @classmethod
    def from_dict(
        cls,
        data: Dict[str, Any],
        clock: Optional[Callable[[], int]] = None,
        server: Optional[FakeServer] = None,
    ) -> "Engine":
        eng = cls(clock=clock, server=server)
        eng.offset_ms = int(data.get("offset_ms", 0))
        eng.calibrated = bool(data.get("calibrated", False))
        eng.online = bool(data.get("online", True))
        eng.deadline_ms = data.get("deadline_ms")
        eng.tasks = {k: UploadTask.from_dict(v)
                     for k, v in data.get("tasks", {}).items()}
        eng.outbox = list(data.get("outbox", []))
        eng.audit_log = list(data.get("audit_log", []))
        eng.wake_count = int(data.get("wake_count", 0))
        eng.probe_attempts = int(data.get("probe_attempts", 0))
        eng.duplicates_blocked = int(data.get("duplicates_blocked", 0))
        eng.stale_rejected = int(data.get("stale_rejected", 0))
        eng.timer_replaced = int(data.get("timer_replaced", 0))
        # 持久化的是状态而非定时器实例；加载后按唤醒事件统一重建。
        eng._rebuild_timers()
        return eng

    def render(self) -> Dict[str, Any]:
        remaining = self.remaining_ms()
        return {
            "online": self.online,
            "countdown": {
                "deadline_ms": self.deadline_ms,
                "remaining_ms": remaining,
                "expired": self.deadline_ms is not None and remaining <= 0,
            },
            "tasks": {k: t.to_dict() for k, t in self.tasks.items()},
            "timers": sorted(self.timers.keys()),
            "outbox_len": len(self.outbox),
            "clock": {"local_ms": self.clock(),
                      "calibrated_ms": self.cal_now_ms(),
                      "offset_ms": self.offset_ms,
                      "calibrated": self.calibrated},
            "wake_count": self.wake_count,
        }

    def validate(self) -> List[str]:
        errors: List[str] = []
        if self.deadline_ms is not None and self.deadline_ms < 0:
            errors.append("deadline_ms is negative")
        for tid, task in self.tasks.items():
            if task.total_chunks <= 0:
                errors.append(f"task {tid}: total_chunks must be positive")
            bad = [c for c in task.uploaded_chunks
                   if c < 0 or c >= task.total_chunks]
            if bad:
                errors.append(f"task {tid}: chunk index out of range: {bad}")
            if len(set(task.uploaded_chunks)) != len(task.uploaded_chunks):
                errors.append(f"task {tid}: duplicate chunk acknowledgements")
            if task.status not in {"pending", "paused", "uploading", "completed"}:
                errors.append(f"task {tid}: unknown status {task.status!r}")
            if task.status == "completed" and len(task.uploaded_chunks) < task.total_chunks:
                errors.append(f"task {tid}: completed without all chunks")
        for item in self.outbox:
            if "cal_ts" not in item:
                errors.append("outbox entry missing calibrated timestamp")
        if self.calibrated and not isinstance(self.offset_ms, int):
            errors.append("offset_ms must be integer milliseconds")
        return errors

    def metrics(self) -> Dict[str, Any]:
        uploaded = sum(len(t.uploaded_chunks) for t in self.tasks.values())
        total = sum(t.total_chunks for t in self.tasks.values())
        return {
            "wake_count": self.wake_count,
            "probe_attempts": self.probe_attempts,
            "online": self.online,
            "uploaded_chunks": uploaded,
            "total_chunks": total,
            "upload_progress": (uploaded / total) if total else 0.0,
            "duplicates_blocked": self.duplicates_blocked,
            "stale_rejected": self.stale_rejected,
            "timer_replaced": self.timer_replaced,
            "active_timers": len(self.timers),
            "outbox_len": len(self.outbox),
            "server_file_records": len(self.server.records),
            "server_upload_keys": len(self.server.uploads),
            "audit_events": len(self.audit_log),
        }

    def fallback(self, op: str = "write", **payload: Any) -> Dict[str, Any]:
        """离线兜底：操作进 outbox 排队，网络恢复后自动重放。"""
        if self.online:
            return self.sync_write(f"fallback:{op}", payload or None)
        record = {
            "entity": f"fallback:{op}",
            "payload": payload or None,
            "version": 1,
            "local_ts": self.clock(),
            "cal_ts": self.cal_now_ms(),
        }
        self.outbox.append(record)
        self.audit("fallback_queued", op=op)
        return {"accepted": False, "queued": True, "cal_ts": record["cal_ts"]}


# ---------------------------------------------------------------------------
# 公共入口适配层
#
# 每个公共函数的第一个参数可以是：
#   * Engine  —— 直接使用；
#   * int     —— 当作起始墙上时间（毫秒），构建带 ManualClock 的引擎；
#   * dict    —— 当作持久化快照反序列化。
# 因此测试以 (1,) 调用时也能得到完整、确定的行为。
# ---------------------------------------------------------------------------


def _coerce(ctx: Any) -> Engine:
    if isinstance(ctx, Engine):
        return ctx
    if isinstance(ctx, dict):
        return Engine.from_dict(ctx)
    if isinstance(ctx, (int, float)):
        clock = ManualClock(int(ctx))
        return Engine(clock=clock, server=FakeServer(clock))
    raise TypeError(f"unsupported sleepwake context: {type(ctx).__name__}")


def _demo_engine(seed_ms: int) -> Engine:
    clock = ManualClock(int(seed_ms))
    server = FakeServer(clock)
    eng = Engine(clock=clock, server=server)
    eng.calibrate()
    eng.start_countdown(60_000)
    eng.start_upload("t1", "file-a", total_chunks=3)
    return eng


# -- 六个修复点 -------------------------------------------------------------


def slw_wall_clock(ctx: Any, duration_ms: int = 60_000,
                   elapsed_ms: int = 0) -> Dict[str, Any]:
    """倒计时按墙上时间：存绝对到期时刻，按当前时间重算剩余。"""
    eng = _coerce(ctx)
    if eng.deadline_ms is None:
        eng.start_countdown(duration_ms)
    if elapsed_ms and isinstance(eng.clock, ManualClock):
        eng.clock.advance(int(elapsed_ms))  # 模拟休眠/流逝，不依赖定时器递减
    return {
        "deadline_ms": eng.deadline_ms,
        "remaining_ms": eng.remaining_ms(),
        "now_ms": eng.clock(),
        "expired": eng.remaining_ms() <= 0,
    }


def slw_network_probe(ctx: Any, fail_probes: int = 0) -> Dict[str, Any]:
    """网络按唤醒探测：唤醒即启动退避探测，无需用户刷新。"""
    eng = _coerce(ctx)
    if fail_probes:
        eng.server._fail_probes_left = int(fail_probes)
    eng.handle_wake()
    attempts = [eng.online]
    # 把退避序列快速走完，验证失败重试与成功翻 online 的全过程。
    guard = 0
    while not eng.online and guard < len(PROBE_BACKOFF_MS) + 1:
        if eng._next_probe_ms is not None and isinstance(eng.clock, ManualClock):
            eng.clock.set(eng._next_probe_ms)
        eng.maybe_probe()
        attempts.append(eng.online)
        guard += 1
    return {
        "online": eng.online,
        "attempts": attempts,
        "probe_count": eng.server.probe_count,
        "wake_count": eng.wake_count,
    }


def slw_idempotent_resume(ctx: Any, task_id: str = "t1",
                          file_id: str = "file-a",
                          total_chunks: int = 3) -> Dict[str, Any]:
    """任务按幂等续传：重发分片被去重，同一文件只有一条服务端记录。"""
    eng = _coerce(ctx)
    if task_id not in eng.tasks:
        eng.start_upload(task_id, file_id, total_chunks)
    # 首轮上传（模拟休眠前进行到一半）。
    first = [eng.upload_chunk(task_id, c)
             for c in range(total_chunks) if c < max(1, total_chunks // 2)]
    # 唤醒后续传，并对已确认分片做一次“重复提交”。
    resumed = eng.resume_uploads()
    duplicate = eng.upload_chunk(task_id, 0)
    return {
        "task": eng.tasks[task_id].to_dict(),
        "first_results": first,
        "resume_results": resumed,
        "duplicate_result": duplicate,
        "server_file_records": len(eng.server.records),
        "server_upload_keys": len(eng.server.uploads),
        "duplicates_blocked": eng.duplicates_blocked,
        "metrics": eng.metrics(),
    }


def slw_time_calibrate(ctx: Any, offset_ms: int = 5_000,
                       samples: Sequence[Tuple[int, int, int]] = ()) -> Dict[str, Any]:
    """时间戳按服务端校准：中位数偏移 + 全量使用校准时间。"""
    eng = _coerce(ctx)
    eng.server.offset_ms = int(offset_ms)
    measured = eng.calibrate(list(samples))
    before = eng.sync_write("entity-x", {"v": 1}, version=1)
    # 模拟系统时钟被回拨（唤醒后校时），校准时间不应倒退，写入不被判过期。
    if isinstance(eng.clock, ManualClock):
        eng.clock.advance(-abs(offset_ms) - 10_000)
    after = eng.sync_write("entity-x", {"v": 2}, version=2)
    return {
        "measured_offset_ms": measured,
        "calibrated_ms": eng.cal_now_ms(),
        "local_ms": eng.clock(),
        "write_before": before,
        "write_after_clock_rewind": after,
        "stale_rejected": eng.stale_rejected,
        "server_sync_log": eng.server.sync_log,
    }


def slw_timer_single(ctx: Any, name: str = "ui-tick") -> Dict[str, Any]:
    """定时器按单实例：同名重复注册只保留一个，唤醒后先清后建。"""
    eng = _coerce(ctx)
    calls = {"count": 0}

    def make_cb(mark: int) -> Callable[[], None]:
        def _cb() -> None:
            calls["count"] += mark
        return _cb

    replaced_1 = eng.register_timer(name, make_cb(1))
    replaced_2 = eng.register_timer(name, make_cb(10))  # 旧实例被替换
    eng.fire_timer(name)
    fired_count = calls["count"]  # 只有新实例的 10，证明旧实例已失效

    before = len(eng.timers)
    if isinstance(eng.clock, ManualClock):
        eng.clock.advance(eng.wake_gap_ms + 1)
    eng.tick()  # 跨越休眠间隙 -> 唤醒 -> 定时器清空重建，无堆积
    return {
        "replaced_on_reregister": replaced_2,
        "first_register_replaced": replaced_1,
        "fired_value": fired_count,
        "timers_before_wake": before,
        "timers_after_wake": len(eng.timers),
        "timer_replaced_total": eng.timer_replaced,
        "active_timers": sorted(eng.timers.keys()),
    }


def slw_state_rebuild(ctx: Any) -> Dict[str, Any]:
    """状态按唤醒事件重建：一次唤醒统一驱动全部恢复动作。"""
    eng = _demo_engine(int(ctx)) if not isinstance(ctx, Engine) else ctx
    if isinstance(eng.clock, ManualClock):
        eng.clock.advance(eng.wake_gap_ms + 3_600_000)  # 休眠一小时
    before = eng.wake_count
    snapshot = eng.handle_wake()
    return {
        "wake_count": eng.wake_count,
        "woke_once": eng.wake_count == before + 1,
        "online": eng.online,
        "countdown": snapshot["countdown"],
        "timers": snapshot["timers"],
        "task_status": {k: t.status for k, t in eng.tasks.items()},
        "audit_tail": eng.audit_log[-6:],
        "metrics": eng.metrics(),
    }


# -- 九个生命周期函数 -------------------------------------------------------


def load_sleepwake(ctx: Any) -> Dict[str, Any]:
    """从持久化快照加载，并按唤醒路径重建易失状态（定时器等）。"""
    if isinstance(ctx, dict):
        eng = Engine.from_dict(ctx)
        source = "snapshot"
    else:
        eng = _coerce(ctx)
        source = "fresh"
    return {"engine": eng, "source": source, "render": eng.render(),
            "validation_errors": eng.validate()}


def build_sleepwake(seed_ms: int = 0, server_offset_ms: int = 0,
                    fail_probes: int = 0) -> Dict[str, Any]:
    """构建一个完整的演示引擎：倒计时 + 上传任务 + 已校准时钟。"""
    clock = ManualClock(int(seed_ms))
    server = FakeServer(clock, offset_ms=int(server_offset_ms),
                        fail_probes=int(fail_probes))
    eng = Engine(clock=clock, server=server)
    eng.calibrate()
    eng.start_countdown(60_000)
    eng.start_upload("t1", "file-a", total_chunks=3)
    return {"engine": eng, "render": eng.render(),
            "validation_errors": eng.validate()}


def render_sleepwake(ctx: Any) -> Dict[str, Any]:
    """纯视图：从当前状态渲染界面所需数据，不修改任何状态。"""
    eng = _coerce(ctx)
    view = eng.render()
    view["validation_errors"] = eng.validate()
    return view


def validate_sleepwake(ctx: Any) -> Dict[str, Any]:
    """状态一致性校验，返回错误清单（空列表即合法）。"""
    eng = _coerce(ctx)
    errors = eng.validate()
    return {"valid": not errors, "errors": errors,
            "task_count": len(eng.tasks), "wake_count": eng.wake_count}


def metrics_sleepwake(ctx: Any) -> Dict[str, Any]:
    """运行指标汇总。"""
    eng = _coerce(ctx)
    return eng.metrics()


def audit_sleepwake(ctx: Any) -> Dict[str, Any]:
    """审计轨迹：带本地与校准双时间戳的事件流。"""
    eng = _coerce(ctx)
    return {"events": list(eng.audit_log), "count": len(eng.audit_log)}


def fallback_sleepwake(ctx: Any, op: str = "write", **payload: Any) -> Dict[str, Any]:
    """离线兜底：离线排队、在线直写，恢复后 outbox 自动重放。"""
    eng = _coerce(ctx)
    queued_when_offline = eng.fallback(op, **(payload or {"x": 1}))
    was_queued = len(eng.outbox)
    # 唤醒并探测成功后，排队操作必须自动补发成功。
    eng.handle_wake()
    return {
        "queue_result": queued_when_offline,
        "outbox_while_offline": was_queued,
        "outbox_after_wake": len(eng.outbox),
        "online_after_wake": eng.online,
        "server_sync_log": eng.server.sync_log,
    }


def determinism_sleepwake(ctx: Any, seed_ms: int = 0) -> Dict[str, Any]:
    """确定性：同一脚本化事件序列重放两次，结果逐字节一致。"""
    events = _demo_events(int(seed_ms) if not isinstance(ctx, Engine) else 0)

    def run() -> Dict[str, Any]:
        eng = replay_sleepwake(events, seed_ms=int(seed_ms)
                               if not isinstance(ctx, Engine) else 0)
        return {"render": eng.render(), "metrics": eng.metrics(),
                "audit": eng.audit_log}

    first = run()
    second = run()
    canonical_a = json.dumps(first, sort_keys=True, default=str)
    canonical_b = json.dumps(second, sort_keys=True, default=str)
    return {
        "deterministic": canonical_a == canonical_b,
        "canonical": canonical_a,
        "events": events,
    }


def replay_sleepwake(events: Any = None, seed_ms: int = 0) -> Engine:
    """按事件日志重放，重建出与历史完全一致的引擎状态。"""
    # 兼容 (int|dict|Engine) 上下文调用：此时重放默认演示事件序列。
    if isinstance(events, (int, float, dict, Engine)):
        if isinstance(events, (int, float)):
            seed_ms = int(events)
        events = None
    clock = ManualClock(int(seed_ms))
    server = FakeServer(clock)
    eng = Engine(clock=clock, server=server)
    for event in (events if events is not None else _demo_events(int(seed_ms))):
        kind = event["type"]
        if isinstance(eng.clock, ManualClock):
            eng.clock.set(int(event["at"]))
        if kind == "calibrate":
            eng.calibrate()
        elif kind == "countdown":
            eng.start_countdown(int(event["duration_ms"]))
        elif kind == "start_upload":
            eng.start_upload(event["task_id"], event["file_id"],
                             int(event["total_chunks"]))
        elif kind == "upload_chunk":
            eng.upload_chunk(event["task_id"], int(event["chunk"]))
        elif kind == "sleep":
            eng.sleep()
        elif kind == "wake":
            eng.handle_wake()
        elif kind == "probe":
            eng.probe_once()
        elif kind == "advance_probe":
            if eng._next_probe_ms is not None:
                eng.clock.set(eng._next_probe_ms)
            eng.maybe_probe()
        elif kind == "register_timer":
            eng.register_timer(event["name"], lambda: None)
        elif kind == "sync_write":
            eng.sync_write(event["entity"], event.get("payload"),
                           version=int(event.get("version", 1)))
        elif kind == "fallback":
            eng.fallback(event.get("op", "write"), **event.get("payload", {}))
        elif kind == "tick":
            eng.tick()
        else:
            raise ValueError(f"unknown replay event: {kind}")
    return eng


def _demo_events(seed_ms: int) -> List[Dict[str, Any]]:
    """覆盖六个修复点的确定性演示事件序列。"""
    t = int(seed_ms)
    events: List[Dict[str, Any]] = [
        {"type": "calibrate", "at": t},
        {"type": "countdown", "at": t, "duration_ms": 60_000},
        {"type": "start_upload", "at": t, "task_id": "t1",
         "file_id": "file-a", "total_chunks": 3},
        {"type": "upload_chunk", "at": t + 1_000, "task_id": "t1", "chunk": 0},
        {"type": "register_timer", "at": t + 2_000, "name": "ui-tick"},
        {"type": "register_timer", "at": t + 3_000, "name": "ui-tick"},
        {"type": "sync_write", "at": t + 4_000, "entity": "doc-1",
         "payload": {"v": 1}, "version": 1},
        {"type": "sleep", "at": t + 5_000},
        {"type": "wake", "at": t + 3_605_000},  # 一小时后唤醒
        {"type": "advance_probe", "at": t + 3_605_000},
    ]
    return events

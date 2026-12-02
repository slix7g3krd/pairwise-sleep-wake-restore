"""六个修复点与生命周期的行为级测试。

契约测试只验证“返回非 None”，这里验证休眠唤醒场景下的真实语义。
"""

import pytest

from desktop.sleepwake import (
    Engine,
    FakeServer,
    ManualClock,
    build_sleepwake,
    determinism_sleepwake,
    fallback_sleepwake,
    load_sleepwake,
    metrics_sleepwake,
    render_sleepwake,
    replay_sleepwake,
    slw_idempotent_resume,
    slw_network_probe,
    slw_state_rebuild,
    slw_time_calibrate,
    slw_timer_single,
    slw_wall_clock,
    validate_sleepwake,
)


# -- 修复点 1：倒计时按墙上时间 ---------------------------------------------


def test_wall_clock_countdown_survives_one_hour_sleep():
    clock = ManualClock(1_000)
    eng = Engine(clock=clock)
    eng.start_countdown(60_000)

    assert eng.remaining_ms() == 60_000
    # 休眠一小时：没有任何定时器在跑，只是墙上时间跳变。
    clock.advance(3_600_000)
    assert eng.remaining_ms() == 0
    assert eng.render()["countdown"]["expired"] is True


def test_wall_clock_partial_sleep_reduces_remaining():
    out = slw_wall_clock(0, duration_ms=60_000, elapsed_ms=20_000)
    assert out["remaining_ms"] == 40_000
    assert out["expired"] is False


# -- 修复点 2：网络按唤醒探测 -----------------------------------------------


def test_wake_triggers_probe_without_manual_refresh():
    clock = ManualClock(0)
    # 前两次探测失败，第三次成功。
    eng = Engine(clock=clock, server=FakeServer(clock, fail_probes=2))
    eng.sleep()
    clock.advance(eng.wake_gap_ms + 1)

    result = eng.tick()  # 跨越休眠间隙，自动走唤醒路径
    assert eng.wake_count == 1
    assert result["online"] is False  # 第一轮探测失败，仍离线

    # 退避到点自动重试，直到翻回在线，全程无需“用户刷新”。
    while not eng.online:
        clock.set(eng._next_probe_ms)
        eng.maybe_probe()
    assert eng.online is True
    assert eng.server.probe_count == 3


def test_network_probe_wrapper_retries_until_online():
    out = slw_network_probe(0, fail_probes=2)
    assert out["online"] is True
    assert out["probe_count"] == 3
    # 唤醒内首轮失败 + 退避重试失败 + 再次重试成功。
    assert out["attempts"] == [False, False, True]


# -- 修复点 3：任务按幂等续传 -----------------------------------------------


def test_idempotent_resume_keeps_single_file_record():
    clock = ManualClock(0)
    eng = Engine(clock=clock, server=FakeServer(clock))
    eng.calibrate()
    eng.start_upload("t1", "file-a", total_chunks=3)
    eng.upload_chunk("t1", 0)  # 休眠前只传了分片 0

    # 唤醒后续传（含对分片 0 的重复提交）。
    eng.handle_wake()
    eng.resume_uploads()
    dup = eng.upload_chunk("t1", 0)

    assert dup["duplicate"] is True
    assert eng.tasks["t1"].status == "completed"
    # 同一文件只有一条记录，幂等键只有 3 个（每分片一个）。
    assert len(eng.server.records) == 1
    assert len(eng.server.uploads) == 3
    assert eng.duplicates_blocked >= 1


def test_idempotent_resume_wrapper():
    out = slw_idempotent_resume(0)
    assert out["server_file_records"] == 1
    assert out["server_upload_keys"] == 3
    assert out["duplicate_result"]["duplicate"] is True
    assert out["task"]["status"] == "completed"


# -- 修复点 4：时间戳按服务端校准 -------------------------------------------


def test_calibration_median_offset():
    clock = ManualClock(100_000)
    eng = Engine(clock=clock, server=FakeServer(clock, offset_ms=5_000))
    offset = eng.calibrate()  # 零 RTT 样本，偏移应精确等于服务端偏移
    assert offset == 5_000
    assert eng.cal_now_ms() == 105_000


def test_clock_rewind_after_calibration_not_marked_stale():
    out = slw_time_calibrate(0, offset_ms=5_000)
    assert out["measured_offset_ms"] == 5_000
    # 本地时钟被回拨，但版本更新的写入仍被接受（判定用校准时间+版本）。
    assert out["write_after_clock_rewind"]["accepted"] is True
    assert out["write_after_clock_rewind"]["stale"] is False
    assert out["stale_rejected"] == 0


def test_genuinely_stale_write_is_rejected():
    clock = ManualClock(0)
    eng = Engine(clock=clock, server=FakeServer(clock))
    eng.calibrate()
    assert eng.sync_write("e", {"v": 2}, version=2)["accepted"] is True
    old = eng.sync_write("e", {"v": 1}, version=1)
    assert old["stale"] is True
    assert old["accepted"] is False
    assert eng.stale_rejected == 1


# -- 修复点 5：定时器按单实例 -----------------------------------------------


def test_timer_single_instance_replaces_old():
    out = slw_timer_single(0)
    assert out["first_register_replaced"] is False
    assert out["replaced_on_reregister"] is True
    assert out["fired_value"] == 10  # 旧回调（+1）已失效，只有新回调（+10）
    assert out["timers_after_wake"] >= 1
    # 唤醒重建没有产生重复同名定时器。
    assert len(out["active_timers"]) == len(set(out["active_timers"]))


def test_timers_cleared_and_rebuilt_on_wake():
    clock = ManualClock(0)
    eng = Engine(clock=clock)
    eng.register_timer("a", lambda: None)
    eng.register_timer("b", lambda: None)
    assert len(eng.timers) == 2
    eng.handle_wake()
    # 业务定时器已清空，只剩唤醒重建的固定单实例。
    assert "a" not in eng.timers and "b" not in eng.timers
    names = sorted(eng.timers.keys())
    assert names == ["countdown-heartbeat", "network-watchdog"]


# -- 修复点 6：状态按唤醒事件重建 -------------------------------------------


def test_state_rebuild_single_wake_event():
    built = build_sleepwake(seed_ms=0)
    eng = built["engine"]
    eng.clock.advance(eng.wake_gap_ms + 3_600_000)  # 休眠一小时
    out = slw_state_rebuild(eng)

    assert out["woke_once"] is True
    # 倒计时按墙上时间已到期；网络已探测恢复；任务已幂等续传完成。
    assert out["countdown"]["expired"] is True
    assert out["online"] is True
    assert out["task_status"]["t1"] == "completed"
    events = [e["event"] for e in out["audit_tail"]]
    assert "wake" in events and "time_calibrated" in events and "probe_ok" in events


def test_repeated_sleep_wake_does_not_accumulate_timers():
    clock = ManualClock(0)
    eng = Engine(clock=clock)
    sizes = []
    for _ in range(5):
        clock.advance(eng.wake_gap_ms + 1)
        eng.tick()
        sizes.append(len(eng.timers))
    # 每次唤醒先清空再重建，定时器数量恒定，不随休眠次数增长。
    assert sizes == [2, 2, 2, 2, 2]
    assert eng.wake_count == 5


# -- 生命周期函数 -----------------------------------------------------------


def test_persistence_roundtrip_and_rebuild():
    built = build_sleepwake(seed_ms=42)
    eng = built["engine"]
    eng.upload_chunk("t1", 0)
    blob = eng.to_dict()

    loaded = load_sleepwake(blob)
    assert loaded["source"] == "snapshot"
    restored = loaded["engine"]
    assert restored.tasks["t1"].uploaded_chunks == [0]
    assert restored.deadline_ms == eng.deadline_ms
    # 易失的定时器实例不持久化，加载后按固定单实例重建。
    assert sorted(restored.timers.keys()) == [
        "countdown-heartbeat", "network-watchdog"]
    assert loaded["validation_errors"] == []


def test_render_validate_metrics_smoke():
    eng = build_sleepwake(seed_ms=7)["engine"]
    view = render_sleepwake(eng)
    assert view["countdown"]["remaining_ms"] == 60_000
    assert validate_sleepwake(eng)["valid"] is True
    m = metrics_sleepwake(eng)
    assert m["total_chunks"] == 3
    # 新建引擎尚未注册定时器；唤醒重建后才会出现固定单实例。
    assert m["active_timers"] == 0
    eng.handle_wake()
    assert metrics_sleepwake(eng)["active_timers"] == 2


def test_fallback_queues_offline_and_replays_on_wake():
    clock = ManualClock(0)
    eng = Engine(clock=clock, server=FakeServer(clock))
    eng.calibrate()
    eng.online = False
    out = fallback_sleepwake(eng, op="note", text="hello")
    assert out["outbox_while_offline"] == 1
    assert out["online_after_wake"] is True
    assert out["outbox_after_wake"] == 0
    assert len(out["server_sync_log"]) == 1


def test_determinism_and_replay_identical_state():
    out = determinism_sleepwake(0)
    assert out["deterministic"] is True
    eng_a = replay_sleepwake(seed_ms=0)
    eng_b = replay_sleepwake(seed_ms=0)
    assert eng_a.to_dict() == eng_b.to_dict()
    # 重放覆盖了休眠唤醒：醒来一次、倒计时到期、分片 0 之后续传完成。
    assert eng_a.wake_count == 1
    assert eng_a.tasks["t1"].status == "completed"
    assert len(eng_a.server.records) == 1


def test_validate_detects_broken_state():
    clock = ManualClock(0)
    eng = Engine(clock=clock)
    eng.start_upload("t1", "f", total_chunks=2)
    eng.tasks["t1"].uploaded_chunks = [5]  # 越界分片
    eng.deadline_ms = -1
    errors = validate_sleepwake(eng)["errors"]
    assert any("negative" in e for e in errors)
    assert any("out of range" in e for e in errors)


@pytest.mark.parametrize("seed", [1, 100, 9999])
def test_public_functions_accept_integer_context(seed):
    # 与契约测试相同的调用形态，验证整数上下文被正确适配。
    assert slw_wall_clock(seed)["remaining_ms"] > 0
    assert slw_network_probe(seed)["online"] is True
    assert slw_idempotent_resume(seed)["server_file_records"] == 1
    assert slw_time_calibrate(seed)["measured_offset_ms"] == 5_000
    assert slw_timer_single(seed)["replaced_on_reregister"] is True
    assert slw_state_rebuild(seed)["woke_once"] is True
    assert validate_sleepwake(seed)["valid"] is True
    assert metrics_sleepwake(seed)["wake_count"] >= 0

# pairwise-sleep-wake-restore

## 领域

应用开发

## 主题

休眠唤醒后状态恢复

## 说明

倒计时按墙上时间、网络按唤醒探测、定时器按单实例。

## 目录

- `desktop/__init__.py`
- `desktop/sleepwake.py`：15 个待实现函数，当前全部抛出 `NotImplementedError`
- `tests/test_sleepwake.py`：15 个参数化用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

- `tests/test_sleepwake.py`：15 个契约用例（每个公共函数返回非 None）
- `tests/test_scenarios.py`：六个修复点与生命周期的行为级用例

## 六个修复点的落点

| 问题 | 修复 | 入口 |
| --- | --- | --- |
| 倒计时按休眠前剩余时间走 | 只存绝对到期时刻，展示时按墙上时间重算剩余 | `slw_wall_clock` / `Engine.remaining_ms` |
| 休眠断网后一直离线 | 唤醒事件立即首轮探测，失败按退避序列自动重试 | `slw_network_probe` / `Engine.handle_wake` |
| 唤醒后上传重复提交 | 分片带 `(任务, 分片)` 幂等键，服务端去重，续传只补未确认分片 | `slw_idempotent_resume` / `Engine.upload_chunk` |
| 本地时间戳被判过期 | 往返采样中位数校准服务端偏移，写入与过期判定一律用校准时间 + 版本号 | `slw_time_calibrate` / `Engine.sync_write` |
| 定时器越积越多 | 同名定时器单实例覆盖，唤醒先清空再固定重建 | `slw_timer_single` / `Engine.register_timer` |
| 唤醒后状态不一致 | 倒计时/探测/续传/校准/定时器全部挂在单一唤醒事件上 | `slw_state_rebuild` / `Engine.handle_wake` |

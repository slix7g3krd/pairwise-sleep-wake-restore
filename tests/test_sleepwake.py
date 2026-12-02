import pytest
import desktop.sleepwake as mod

CASES = [
    ("slw_wall_clock", (1,)),
    ("slw_network_probe", (1,)),
    ("slw_idempotent_resume", (1,)),
    ("slw_time_calibrate", (1,)),
    ("slw_timer_single", (1,)),
    ("slw_state_rebuild", (1,)),
    ("load_sleepwake", (1,)),
    ("build_sleepwake", (1,)),
    ("render_sleepwake", (1,)),
    ("validate_sleepwake", (1,)),
    ("metrics_sleepwake", (1,)),
    ("audit_sleepwake", (1,)),
    ("fallback_sleepwake", (1,)),
    ("determinism_sleepwake", (1,)),
    ("replay_sleepwake", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None

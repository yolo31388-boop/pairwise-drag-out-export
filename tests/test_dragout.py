import pytest
import desktop.dragout as mod

CASES = [
    ("dro_session_temp", (1,)),
    ("dro_copy_then_replace", (1,)),
    ("dro_batch_commit", (1,)),
    ("dro_result_truth", (1,)),
    ("dro_session_extend", (1,)),
    ("dro_rollback_cleanup", (1,)),
    ("load_dragout", (1,)),
    ("build_dragout", (1,)),
    ("render_dragout", (1,)),
    ("validate_dragout", (1,)),
    ("metrics_dragout", (1,)),
    ("audit_dragout", (1,)),
    ("fallback_dragout", (1,)),
    ("determinism_dragout", (1,)),
    ("replay_dragout", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None

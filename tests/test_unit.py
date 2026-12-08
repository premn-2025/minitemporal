"""Pure unit tests: no database."""

import pytest
from pydantic import ValidationError

from minitemporal.backoff import compute_backoff
from minitemporal.dag import Workflow, WorkflowSpec
from minitemporal.state_machine import IllegalTransition, check_run, check_task

# ------------------------------------------------------------------ backoff


def bo(attempt, **kw):
    params = {"initial_interval": 1.0, "backoff_coefficient": 2.0, "max_interval": 30.0, "jitter": False}
    params.update(kw)
    return compute_backoff(attempt, **params)


def test_backoff_grows_exponentially_and_caps():
    assert [bo(n) for n in range(1, 7)] == [1, 2, 4, 8, 16, 30]


def test_backoff_huge_attempt_does_not_overflow():
    assert bo(10_000) == 30.0


def test_backoff_equal_jitter_bounds():
    assert bo(3, jitter=True, rng=lambda: 0.0) == 2.0  # half of 4
    assert bo(3, jitter=True, rng=lambda: 1.0) == 4.0


def test_backoff_rejects_zero_attempt():
    with pytest.raises(ValueError):
        bo(0)


# ------------------------------------------------------------ state machine


@pytest.mark.parametrize(
    "src,dst",
    [("SCHEDULED", "RUNNING"), ("RUNNING", "COMPLETED"), ("RUNNING", "SCHEDULED"),
     ("RUNNING", "DEAD"), ("DEAD", "SCHEDULED"), ("SCHEDULED", "CANCELLED")],
)
def test_legal_task_transitions(src, dst):
    check_task(src, dst)


@pytest.mark.parametrize(
    "src,dst",
    [("COMPLETED", "RUNNING"), ("COMPLETED", "SCHEDULED"), ("SCHEDULED", "COMPLETED"),
     ("CANCELLED", "SCHEDULED"), ("DEAD", "COMPLETED")],
)
def test_illegal_task_transitions(src, dst):
    with pytest.raises(IllegalTransition):
        check_task(src, dst)


def test_run_transitions():
    check_run("RUNNING", "COMPLETED")
    check_run("FAILED", "RUNNING")
    with pytest.raises(IllegalTransition):
        check_run("COMPLETED", "RUNNING")
    with pytest.raises(IllegalTransition):
        check_run("CANCELLED", "RUNNING")


# --------------------------------------------------------------------- DAG


def diamond() -> WorkflowSpec:
    wf = Workflow("diamond")
    a = wf.step("a")
    b = wf.step("b", after=[a])
    c = wf.step("c", after=[a])
    wf.step("d", after=[b, c])
    return wf.spec()


def test_topo_order_respects_dependencies():
    order = diamond().topo_order()
    assert order.index("a") < order.index("b") < order.index("d")
    assert order.index("a") < order.index("c") < order.index("d")


def test_ready_steps_and_leaves():
    spec = diamond()
    assert [s.id for s in spec.ready_steps(set(), set())] == ["a"]
    assert sorted(s.id for s in spec.ready_steps({"a"}, {"a"})) == ["b", "c"]
    assert spec.ready_steps({"a", "b"}, {"a", "b", "c"}) == []  # d waits for c
    assert [s.id for s in spec.ready_steps({"a", "b", "c"}, {"a", "b", "c"})] == ["d"]
    assert spec.leaves() == ["d"]


@pytest.mark.parametrize(
    "steps,msg",
    [
        ([{"id": "a", "activity": "x", "depends_on": ["b"]},
          {"id": "b", "activity": "x", "depends_on": ["a"]}], "cycle"),
        ([{"id": "a", "activity": "x", "depends_on": ["a"]}], "itself"),
        ([{"id": "a", "activity": "x", "depends_on": ["zzz"]}], "unknown"),
        ([{"id": "a", "activity": "x"}, {"id": "a", "activity": "y"}], "duplicate"),
        ([], "at least 1"),
    ],
)
def test_invalid_specs_rejected(steps, msg):
    with pytest.raises(ValidationError, match=msg):
        WorkflowSpec.model_validate({"name": "bad", "steps": steps})


def test_unknown_fields_rejected():
    with pytest.raises(ValidationError):
        WorkflowSpec.model_validate({"name": "w", "steps": [{"id": "a", "activity": "x", "oops": 1}]})

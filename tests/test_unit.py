"""Pure unit tests: no database."""

import math

import pytest
from pydantic import ValidationError

from minitemporal.auth import Permission, Role, has_permission
from minitemporal.auth.passwords import hash_password, verify_password
from minitemporal.backoff import compute_backoff
from minitemporal.dag import Workflow, WorkflowSpec
from minitemporal.ratelimit import RateLimiter, TokenBucket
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


# -------------------------------------------------------------- token bucket


class FakeClock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


def test_bucket_allows_burst_then_throttles():
    b = TokenBucket(rate=2, capacity=3, now=0)
    assert [b.try_acquire(0) for _ in range(3)] == [0, 0, 0]
    assert b.try_acquire(0) == pytest.approx(0.5)  # 1 token at 2/s


def test_bucket_refills_over_time_up_to_capacity():
    b = TokenBucket(rate=2, capacity=3, now=0)
    for _ in range(3):
        b.try_acquire(0)
    assert b.try_acquire(0.5) == 0  # refilled one token
    assert b.try_acquire(0.5) > 0
    b.try_acquire(100)  # long idle: refills only to capacity
    assert b.tokens == pytest.approx(2)


def test_bucket_long_run_rate_is_bounded():
    clock, allowed = 0.0, 0
    b = TokenBucket(rate=10, capacity=5, now=0)
    for _ in range(10_000):  # hammer it for 10 simulated seconds
        clock += 0.001
        allowed += b.try_acquire(clock) == 0
    assert allowed == pytest.approx(5 + 10 * 10, abs=1)  # burst + rate * time


def test_bucket_zero_rate_never_refills():
    b = TokenBucket(rate=0, capacity=1, now=0)
    assert b.try_acquire(0) == 0
    assert math.isinf(b.try_acquire(1000))


def test_rate_limiter_isolates_keys_and_evicts_lru():
    clock = FakeClock()
    rl = RateLimiter(clock=clock, max_keys=2)
    assert rl.check("a", 1, 1) == 0
    assert rl.check("a", 1, 1) > 0
    assert rl.check("b", 1, 1) == 0  # independent bucket
    rl.check("c", 1, 1)  # evicts "a" (least recently used)
    assert rl.check("a", 1, 1) == 0  # fresh bucket


def test_rate_limiter_applies_new_limits():
    clock = FakeClock()
    rl = RateLimiter(clock=clock)
    for _ in range(5):
        rl.check("t", 1, 5)
    assert rl.check("t", 1, 5) > 0
    clock.t = 10
    assert rl.check("t", 1, 2) == 0  # capacity lowered to 2: tokens clamped
    assert rl.check("t", 1, 2) == 0
    assert rl.check("t", 1, 2) > 0


# ------------------------------------------------------------ passwords/RBAC


def test_password_hashing():
    h = hash_password("hunter2hunter2")
    assert h.startswith("scrypt$") and "hunter2" not in h
    assert verify_password("hunter2hunter2", h)
    assert not verify_password("hunter3hunter3", h)
    assert hash_password("same") != hash_password("same")  # salted
    assert not verify_password("x", "not-a-hash")
    assert not verify_password("x", "bcrypt$1$2$3$4$5")


def test_roles_are_strictly_ordered():
    for p in Permission:
        if has_permission(Role.VIEWER, p):
            assert has_permission(Role.OPERATOR, p)
        if has_permission(Role.OPERATOR, p):
            assert has_permission(Role.ADMIN, p)
    assert not has_permission(Role.VIEWER, Permission.RUNS_WRITE)
    assert not has_permission(Role.OPERATOR, Permission.USERS_ADMIN)

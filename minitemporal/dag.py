"""Declarative DAG workflow specs, validation, and a small Python DSL.

A workflow is a set of steps; each step runs one *activity* after all of its
`depends_on` steps complete. A step's activity receives:

    {"input": <workflow input>, "deps": {<dep_step_id>: <dep output>, ...}}

The workflow's output is {leaf_step_id: output} for every leaf step.
"""

from __future__ import annotations

from collections import deque
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, model_validator

NAME_PATTERN = r"^[A-Za-z0-9_.\-]{1,128}$"


class RetryPolicy(BaseModel):
    model_config = ConfigDict(extra="forbid")

    max_attempts: int = Field(3, ge=1, le=100)
    initial_interval: float = Field(1.0, ge=0, description="seconds before the 1st retry")
    backoff_coefficient: float = Field(2.0, ge=1.0)
    max_interval: float = Field(60.0, ge=0)
    jitter: bool = True
    non_retryable_errors: list[str] = Field(
        default_factory=list, description="exception type names that go straight to the DLQ"
    )


class StepSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str = Field(pattern=NAME_PATTERN)
    activity: str = Field(pattern=NAME_PATTERN)
    depends_on: list[str] = Field(default_factory=list)
    queue: str = Field("default", pattern=NAME_PATTERN)
    retry: RetryPolicy = Field(default_factory=RetryPolicy)
    timeout_seconds: float = Field(60.0, gt=0, le=24 * 3600)


class WorkflowSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(pattern=NAME_PATTERN)
    steps: list[StepSpec] = Field(min_length=1, max_length=1000)

    @model_validator(mode="after")
    def _validate_graph(self) -> WorkflowSpec:
        ids = [s.id for s in self.steps]
        dupes = {i for i in ids if ids.count(i) > 1}
        if dupes:
            raise ValueError(f"duplicate step ids: {sorted(dupes)}")
        known = set(ids)
        for s in self.steps:
            if s.id in s.depends_on:
                raise ValueError(f"step {s.id!r} depends on itself")
            missing = set(s.depends_on) - known
            if missing:
                raise ValueError(f"step {s.id!r} depends on unknown steps {sorted(missing)}")
            if len(set(s.depends_on)) != len(s.depends_on):
                raise ValueError(f"step {s.id!r} lists a dependency twice")
        self.topo_order()  # raises on cycles
        return self

    # --- graph helpers -------------------------------------------------------

    def step(self, step_id: str) -> StepSpec:
        for s in self.steps:
            if s.id == step_id:
                return s
        raise KeyError(step_id)

    def topo_order(self) -> list[str]:
        """Kahn's algorithm, O(V + E). Raises ValueError if the graph has a cycle."""
        indegree = {s.id: len(s.depends_on) for s in self.steps}
        children: dict[str, list[str]] = {s.id: [] for s in self.steps}
        for s in self.steps:
            for d in s.depends_on:
                children[d].append(s.id)
        queue = deque(sid for sid, deg in indegree.items() if deg == 0)
        order: list[str] = []
        while queue:
            sid = queue.popleft()
            order.append(sid)
            for c in children[sid]:
                indegree[c] -= 1
                if indegree[c] == 0:
                    queue.append(c)
        if len(order) != len(self.steps):
            cyclic = sorted(sid for sid, deg in indegree.items() if deg > 0)
            raise ValueError(f"workflow graph has a cycle involving {cyclic}")
        return order

    def leaves(self) -> list[str]:
        has_children = {d for s in self.steps for d in s.depends_on}
        return [s.id for s in self.steps if s.id not in has_children]

    def ready_steps(self, completed: set[str], existing: set[str]) -> list[StepSpec]:
        """Steps that have not been scheduled yet and whose dependencies are all done."""
        return [
            s
            for s in self.steps
            if s.id not in existing and all(d in completed for d in s.depends_on)
        ]


class Workflow:
    """Tiny builder DSL that produces a WorkflowSpec.

        wf = Workflow("order")
        charge = wf.step("charge", "charge_card")
        wf.step("ship", "ship_order", after=[charge], retry={"max_attempts": 5})
        spec = wf.spec()
    """

    def __init__(self, name: str) -> None:
        self.name = name
        self._steps: list[dict[str, Any]] = []

    def step(
        self, step_id: str, activity: str | None = None, *, after: list[str] | tuple = (), **opts: Any
    ) -> str:
        self._steps.append(
            {"id": step_id, "activity": activity or step_id, "depends_on": list(after), **opts}
        )
        return step_id

    def spec(self) -> WorkflowSpec:
        return WorkflowSpec.model_validate({"name": self.name, "steps": self._steps})

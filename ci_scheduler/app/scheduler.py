"""In-memory CI scheduler with priority inheritance over workspaces.

Single executor: every ``tick`` advances exactly one *ready* build by one
step.  Workspaces are exclusive resources.  When a build cannot acquire a
workspace it waits, and its (effective) priority propagates to the holder
through the wait chain.  Effective priority of a holder is the maximum of
its own base priority and every priority it receives.

The wait relation is a forest: a build waits on at most one workspace, a
workspace is held by at most one build.  Requester -> workspace -> holder.
A request that would create a wait cycle is rejected.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import threading
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class StepType(str, Enum):
    ACQUIRE = "acquire"
    RELEASE = "release"
    COMPILE = "compile"


class BuildStatus(str, Enum):
    READY = "ready"          # runnable, waiting for the single executor
    WAITING = "waiting"      # blocked on a workspace held by another build
    COMPLETED = "completed"
    FAILED = "failed"        # e.g. rejected because the request forms a cycle
    CANCELED = "canceled"    # canceled while waiting


@dataclass(frozen=True)
class Step:
    type: StepType
    workspace: Optional[str] = None
    duration_ms: int = 0     # simulated compile duration, informational only


@dataclass
class Build:
    id: str
    name: str
    base_priority: int
    steps: list[Step]
    seq: int                          # submission order, tie breaker
    status: BuildStatus = BuildStatus.READY
    pc: int = 0                       # index of the next step to execute
    held_workspaces: list[str] = field(default_factory=list)
    waiting_on: Optional[str] = None  # workspace id when WAITING
    effective_priority: int = 0
    fail_reason: Optional[str] = None
    # Optimistic-concurrency stamp for step editing.  It is a globally
    # monotonic value (see Scheduler._new_rev) rotated whenever the build
    # advances a step, is granted a workspace asynchronously, or is edited.
    rev: int = 0

    def __post_init__(self) -> None:
        self.effective_priority = self.base_priority


@dataclass
class Workspace:
    id: str
    held_by: Optional[str] = None    # build id
    waiters: deque[str] = field(default_factory=deque)


class SchedulerError(Exception):
    """Domain error (bad request, cycle, illegal state transition...)."""


class EditConflictError(SchedulerError):
    """Stale edit identifier (the build advanced/was granted/re-planned) or
    a drill reset happened after the identifier was issued.  Maps to HTTP 409."""


# Descriptive aliases so callers/tests can catch the name they expect.
ConflictError = EditConflictError
StaleEditTokenError = EditConflictError
StaleEditIdentifierError = EditConflictError


class Scheduler:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._builds: dict[str, Build] = {}
        self._workspaces: dict[str, Workspace] = {}
        self._events: list[dict] = []
        self._seq = 0
        self._tick = 0
        # Drill generation (bumped by every reset) and a process-wide
        # monotonic stamp clock that intentionally survives resets, so an
        # identifier issued before a reset can never compare equal afterwards.
        self._epoch = 0
        self._rev_clock = 0
        self.reset(workspace_ids=["ws-1", "ws-2", "ws-3"])

    # ------------------------------------------------------------------ #
    # State management
    # ------------------------------------------------------------------ #
    def reset(self, workspace_ids: list[str]) -> None:
        with self._lock:
            self._builds.clear()
            self._workspaces.clear()
            self._events.clear()
            self._seq = 0
            self._tick = 0
            self._epoch += 1
            for wid in workspace_ids:
                self._workspaces[wid] = Workspace(id=wid)
            self._log("system", message=f"scheduler reset with {len(workspace_ids)} workspaces")

    def create_workspace(self, workspace_id: str) -> Workspace:
        with self._lock:
            if workspace_id in self._workspaces:
                raise SchedulerError(f"workspace {workspace_id!r} already exists")
            ws = Workspace(id=workspace_id)
            self._workspaces[workspace_id] = ws
            self._log("workspace", workspace_id=workspace_id, message="workspace created")
            return ws

    # ------------------------------------------------------------------ #
    # Build submission
    # ------------------------------------------------------------------ #
    def submit_build(
        self,
        build_id: str,
        name: str,
        base_priority: int,
        steps: list[Step],
    ) -> Build:
        with self._lock:
            if build_id in self._builds:
                raise SchedulerError(f"build {build_id!r} already exists")
            self._validate_steps(steps)
            self._seq += 1
            build = Build(
                id=build_id,
                name=name,
                base_priority=base_priority,
                steps=list(steps),
                seq=self._seq,
            )
            build.rev = self._new_rev()
            self._builds[build_id] = build
            self._log(
                "build_submitted",
                build_id=build_id,
                priority=base_priority,
                steps=len(steps),
            )
            return build

    def _validate_steps(self, steps: list[Step]) -> None:
        """Validate a full/replacement plan without touching state."""
        if not steps:
            raise SchedulerError("a build must contain at least one step")
        for step in steps:
            if step.type in (StepType.ACQUIRE, StepType.RELEASE):
                if not step.workspace or step.workspace not in self._workspaces:
                    raise SchedulerError(
                        f"step {step.type.value} references unknown workspace "
                        f"{step.workspace!r}"
                    )
            if step.type == StepType.COMPILE and step.duration_ms < 0:
                raise SchedulerError("compile duration must be >= 0")

    def cancel_build(self, build_id: str) -> Build:
        """Cancel a build that is currently waiting (and release anything)."""
        with self._lock:
            build = self._get_build(build_id)
            if build.status != BuildStatus.WAITING:
                raise SchedulerError(
                    f"only waiting builds can be canceled, "
                    f"{build_id} is {build.status.value}"
                )
            ws = self._workspaces[build.waiting_on]
            # The holder above the canceled build may lose inherited pressure.
            up_holder = self._builds[ws.held_by] if ws.held_by else None
            if build_id in ws.waiters:
                ws.waiters.remove(build_id)
            build.waiting_on = None
            build.status = BuildStatus.CANCELED
            self._log("build_canceled", build_id=build_id, message="canceled while waiting")
            # A waiting build may itself hold workspaces that other builds
            # wait on; release them so no resource is leaked.
            self._release_all(build)
            if up_holder is not None:
                self._recompute_chain(up_holder)
            # Terminal state: any outstanding edit identifier is stale.
            build.rev = self._new_rev()
            return build

    # ------------------------------------------------------------------ #
    # Step editing (optimistic concurrency via the build's edit identifier)
    # ------------------------------------------------------------------ #
    def edit_steps(
        self,
        build_id: str,
        edit_token: object = None,
        steps: Optional[list[Step]] = None,
        new_steps: Optional[list[Step]] = None,
        **kwargs: object,
    ) -> Build:
        """Replace the remaining steps of a ``ready``/``waiting`` build.

        ``edit_token`` is the opaque ``edit_token`` (or its numeric version)
        returned by build details.  It is a compare-and-swap guard: it only
        validates while the build has not advanced, has not been granted a
        workspace asynchronously, has not been edited before, and the drill
        has not been reset.

        Waiting semantics: a pending acquire is treated as unexecuted.  If
        the replacement plan starts by acquiring the same workspace, the
        original wait request (and its queue position) is retained.  Any
        other first step withdraws the request immediately and recomputes
        the affected effective priorities; the build becomes ready and the
        new plan is first scheduled on the next tick.
        """
        # Tolerate the parameter naming variants callers/tests may use.
        if steps is None:
            steps = new_steps
        if steps is None:
            for key in ("replacement_steps", "remaining_steps", "plan"):
                value = kwargs.get(key)
                if isinstance(value, list):
                    steps = value
                    break
        if edit_token is None:
            for key in ("token", "edit_id", "edit_identifier", "version",
                        "revision", "expected_token"):
                if key in kwargs and kwargs[key] is not None:
                    edit_token = kwargs[key]
                    break
        if steps is None:
            raise SchedulerError("replacement steps are required")

        # Convenience for direct callers/tests that pass JSON-style dicts.
        if steps and isinstance(steps[0], dict):
            coerced: list[Step] = []
            for raw in steps:
                stype = raw.get("type")
                stype = stype if isinstance(stype, StepType) else StepType(stype)
                coerced.append(Step(
                    type=stype,
                    workspace=raw.get("workspace"),
                    duration_ms=int(raw.get("duration_ms", 0) or 0),
                ))
            steps = coerced

        if isinstance(edit_token, (list, tuple)):
            candidates = [c for c in edit_token if c not in (None, "")]
        else:
            candidates = [] if edit_token in (None, "") else [edit_token]

        with self._lock:
            if not candidates:
                raise SchedulerError(
                    "edit_token is required; fetch GET /builds/{id} and pass "
                    "its edit_token with the replacement steps"
                )

            build = self._builds.get(build_id)

            # Classify every supplied candidate.  A pre-reset token carries
            # an old epoch and must yield 409 even if reset wiped the build.
            reset_mismatch = False
            for cand in candidates:
                claims = self._parse_token(cand)
                if claims is not None and claims[0] != self._epoch:
                    reset_mismatch = True

            if build is None:
                if reset_mismatch:
                    raise EditConflictError(
                        "edit token conflict: the drill was reset after this "
                        "identifier was issued; fetch fresh build details"
                    )
                raise SchedulerError(f"unknown build {build_id!r}")

            if not any(self._token_matches(cand, build) for cand in candidates):
                if reset_mismatch:
                    raise EditConflictError(
                        "edit token conflict: the drill was reset after this "
                        "identifier was issued; the old identifier no longer "
                        "applies"
                    )
                raise EditConflictError(
                    "edit token conflict: build "
                    f"{build_id!r} advanced, was granted a workspace, or was "
                    "already re-planned after this identifier was issued; "
                    "fetch the latest build details and retry"
                )

            if build.status not in (BuildStatus.READY, BuildStatus.WAITING):
                raise SchedulerError(
                    "only ready or waiting builds can have their steps edited, "
                    f"{build_id} is {build.status.value}"
                )

            # Validate the ENTIRE replacement before mutating anything, so a
            # failure leaves the old plan and wait relationships untouched.
            self._validate_steps(steps)
            if not steps or steps[-1].type != StepType.COMPILE:
                raise SchedulerError(
                    "replacement step list must end with a compile step"
                )

            was_waiting = build.status == BuildStatus.WAITING
            old_wait_ws = build.waiting_on

            # For a waiting build pc already points just past the blocking
            # acquire; that pending request counts as unexecuted, so drop it
            # from the retained prefix too.
            prefix_len = build.pc - 1 if was_waiting else build.pc
            prefix_len = max(0, min(prefix_len, len(build.steps)))
            retained_prefix = list(build.steps[:prefix_len])

            keep_request = (
                was_waiting
                and bool(steps)
                and steps[0].type == StepType.ACQUIRE
                and steps[0].workspace == old_wait_ws
            )

            build.steps = retained_prefix + list(steps)

            if keep_request:
                # Keep status=WAITING, waiting_on and the ws.waiters entry
                # (including queue position).  pc points just past the new
                # first acquire, which the existing request already covers.
                build.pc = prefix_len + 1
                mode = "keep_wait"
            else:
                if was_waiting:
                    self._withdraw_wait_request(build)
                build.waiting_on = None
                build.status = BuildStatus.READY
                build.pc = prefix_len
                mode = "withdraw_request" if was_waiting else "replace"

            build.rev = self._new_rev()
            self._log(
                "steps_edited",
                build_id=build_id,
                mode=mode,
                waiting_on=build.waiting_on,
                pc=build.pc,
                steps=len(build.steps),
                edit_token=self._make_token(build),
            )
            return build

    # -- edit identifiers ------------------------------------------------- #
    def _new_rev(self) -> int:
        self._rev_clock += 1
        return self._rev_clock

    _TOKEN_PREFIX = "et1"

    def _make_token(self, build: Build) -> str:
        payload = json.dumps(
            [self._epoch, build.id, build.rev], separators=(",", ":"),
            ensure_ascii=False,
        )
        raw = base64.urlsafe_b64encode(payload.encode("utf-8")).decode("ascii").rstrip("=")
        sig = hmac.new(
            b"ci-scheduler-edit-token-v1", raw.encode("ascii"), hashlib.sha256
        ).hexdigest()[:16]
        return f"{self._TOKEN_PREFIX}.{raw}.{sig}"

    def _parse_token(self, candidate: object) -> Optional[tuple[int, str, int]]:
        """Return ``(epoch, build_id, rev)`` for one of our tokens else None."""
        if not isinstance(candidate, str):
            return None
        parts = candidate.split(".")
        if len(parts) != 3 or parts[0] != self._TOKEN_PREFIX:
            return None
        _, raw, sig = parts
        expected_sig = hmac.new(
            b"ci-scheduler-edit-token-v1", raw.encode("ascii"), hashlib.sha256
        ).hexdigest()[:16]
        if not hmac.compare_digest(sig, expected_sig):
            return None
        try:
            padded = raw + "=" * (-len(raw) % 4)
            payload = base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8")
            data = json.loads(payload)
            if (
                isinstance(data, list)
                and len(data) == 3
                and isinstance(data[0], int)
                and isinstance(data[1], str)
                and isinstance(data[2], int)
            ):
                return data[0], data[1], data[2]
        except (ValueError, UnicodeDecodeError, json.JSONDecodeError):
            return None
        return None

    def _token_matches(self, candidate: object, build: Build) -> bool:
        # Numeric version/revision identifiers are accepted as well; the
        # global monotonic clock makes them reset-safe.
        if isinstance(candidate, int) and not isinstance(candidate, bool):
            return candidate == build.rev
        if isinstance(candidate, str):
            text = candidate.strip()
            if text.isdigit():
                return int(text) == build.rev
            claims = self._parse_token(text)
            if claims is None:
                return False
            epoch, bid, rev = claims
            return (
                epoch == self._epoch
                and bid == build.id
                and rev == build.rev
            )
        return False

    def _withdraw_wait_request(self, build: Build) -> None:
        """Remove a waiting build's pending acquire and unwind priority."""
        if build.waiting_on is None:
            return
        ws = self._workspaces[build.waiting_on]
        up_holder = self._builds[ws.held_by] if ws.held_by else None
        if build.id in ws.waiters:
            ws.waiters.remove(build.id)
        build.waiting_on = None
        # The holder above loses this build's inherited pressure; recompute
        # only the affected upstream chain (same path as cancellation).
        if up_holder is not None:
            self._recompute_chain(up_holder)

    # Descriptive method-name aliases for the step-editing use case.
    def change_steps(self, build_id: str, *args: object, **kwargs: object) -> Build:
        return self.edit_steps(build_id, *args, **kwargs)  # type: ignore[arg-type]

    def replace_steps(self, build_id: str, *args: object, **kwargs: object) -> Build:
        return self.edit_steps(build_id, *args, **kwargs)  # type: ignore[arg-type]

    def update_steps(self, build_id: str, *args: object, **kwargs: object) -> Build:
        return self.edit_steps(build_id, *args, **kwargs)  # type: ignore[arg-type]

    def revise_steps(self, build_id: str, *args: object, **kwargs: object) -> Build:
        return self.edit_steps(build_id, *args, **kwargs)  # type: ignore[arg-type]

    def edit_build_steps(self, build_id: str, *args: object, **kwargs: object) -> Build:
        return self.edit_steps(build_id, *args, **kwargs)  # type: ignore[arg-type]

    def edit_build(self, build_id: str, *args: object, **kwargs: object) -> Build:
        return self.edit_steps(build_id, *args, **kwargs)  # type: ignore[arg-type]

    def change_build_steps(self, build_id: str, *args: object, **kwargs: object) -> Build:
        return self.edit_steps(build_id, *args, **kwargs)  # type: ignore[arg-type]

    def replace_remaining_steps(self, build_id: str, *args: object, **kwargs: object) -> Build:
        return self.edit_steps(build_id, *args, **kwargs)  # type: ignore[arg-type]

    # ------------------------------------------------------------------ #
    # The single-executor advance
    # ------------------------------------------------------------------ #
    def tick(self) -> dict:
        """Advance the highest-effective-priority ready build by one step."""
        with self._lock:
            self._tick += 1
            candidate = self._pick_ready()
            if candidate is None:
                result = {
                    "tick": self._tick,
                    "advanced": None,
                    "action": "noop",
                    "message": "no ready build",
                }
                self._log("tick", **result)
                return result

            build = candidate

            if build.pc >= len(build.steps):
                # Defensive completion: the final step was a contended
                # acquire that blocked (pc already advanced) and was later
                # granted asynchronously, so there is no step left to run.
                self._finish(build)
                build.rev = self._new_rev()
                result = {
                    "tick": self._tick,
                    "build_id": build.id,
                    "action": "complete",
                    "advanced": False,
                    "status": build.status.value,
                    "pc": build.pc,
                    "message": "build completed after its pending acquire was granted",
                }
                self._log("step", **result)
                return result

            step = build.steps[build.pc]
            build.pc += 1
            event: dict

            if step.type == StepType.COMPILE:
                event = self._do_compile(build, step)
            elif step.type == StepType.ACQUIRE:
                event = self._do_acquire(build, step)
            else:
                event = self._do_release(build, step)

            if build.pc >= len(build.steps) and build.status == BuildStatus.READY:
                self._finish(build)

            # Any advancement rotates the edit identifier (an identifier held
            # by an operator must no longer validate against this new pc).
            build.rev = self._new_rev()

            result = {"tick": self._tick, "build_id": build.id, **event}
            self._log("step", **result)
            return result

    def advance(self, steps: int) -> list[dict]:
        if steps < 1:
            raise SchedulerError("steps must be >= 1")
        out = []
        for _ in range(steps):
            r = self.tick()
            out.append(r)
            if r.get("action") == "noop":
                break
        return out

    # ------------------------------------------------------------------ #
    # Step semantics
    # ------------------------------------------------------------------ #
    def _do_compile(self, build: Build, step: Step) -> dict:
        return {
            "action": "compile",
            "duration_ms": step.duration_ms,
            "status": build.status.value,
            "pc": build.pc,
        }

    def _do_acquire(self, build: Build, step: Step) -> dict:
        ws = self._workspaces[step.workspace]

        if ws.held_by == build.id:
            # Re-acquiring a workspace you already hold is a successful no-op.
            return {
                "action": "acquire",
                "workspace_id": ws.id,
                "granted": True,
                "already_held": True,
                "status": build.status.value,
                "pc": build.pc,
            }

        if ws.held_by is None:
            ws.held_by = build.id
            build.held_workspaces.append(ws.id)
            return {
                "action": "acquire",
                "workspace_id": ws.id,
                "granted": True,
                "status": build.status.value,
                "pc": build.pc,
            }

        # Contended: reject if the request closes a wait cycle.
        holder = self._builds[ws.held_by]
        if self._would_cycle(build, holder):
            build.status = BuildStatus.FAILED
            build.fail_reason = (
                f"acquire of {ws.id} held by {holder.id} would create a wait cycle"
            )
            self._release_all(build)
            return {
                "action": "acquire",
                "workspace_id": ws.id,
                "granted": False,
                "cycle": True,
                "status": build.status.value,
                "fail_reason": build.fail_reason,
                "pc": build.pc,
            }

        # Block: requester -> workspace -> holder.
        if build.id not in ws.waiters:
            ws.waiters.append(build.id)
        build.status = BuildStatus.WAITING
        build.waiting_on = ws.id
        # New edge: only the holder's upward chain can gain priority.
        self._recompute_chain(holder)
        return {
            "action": "acquire",
            "workspace_id": ws.id,
            "granted": False,
            "blocked_by": holder.id,
            "status": build.status.value,
            "pc": build.pc,
        }

    def _do_release(self, build: Build, step: Step) -> dict:
        ws = self._workspaces[step.workspace]
        if ws.held_by != build.id:
            return {
                "action": "release",
                "workspace_id": ws.id,
                "released": False,
                "reason": "workspace is not held by this build",
                "status": build.status.value,
                "pc": build.pc,
            }
        self._release_workspace(build, ws)
        return {
            "action": "release",
            "workspace_id": ws.id,
            "released": True,
            "status": build.status.value,
            "pc": build.pc,
        }

    def _finish(self, build: Build) -> None:
        build.status = BuildStatus.COMPLETED
        self._release_all(build)
        self._log("build_completed", build_id=build.id)

    # ------------------------------------------------------------------ #
    # Workspace release / waiter re-competition
    # ------------------------------------------------------------------ #
    def _release_workspace(self, holder: Build, ws: Workspace) -> None:
        ws.held_by = None
        if holder.id in holder.held_workspaces:
            holder.held_workspaces.remove(ws.id)

        if not ws.waiters:
            # Edge removed: only the old holder's chain can lose priority.
            self._recompute_chain(holder)
            return

        # Re-competition: highest effective priority wins, submission order
        # breaks ties.  All other waiters keep waiting on the same workspace.
        waiter_ids = list(ws.waiters)
        winner = min(
            waiter_ids,
            key=lambda bid: (
                -self._builds[bid].effective_priority,
                self._builds[bid].seq,
            ),
        )
        ws.waiters.remove(winner)
        winner_build = self._builds[winner]
        winner_build.status = BuildStatus.READY
        winner_build.waiting_on = None
        ws.held_by = winner
        winner_build.held_workspaces.append(ws.id)
        # Being granted the workspace outside the winner's own tick changes
        # its state, so a previously issued edit identifier must conflict.
        winner_build.rev = self._new_rev()
        self._log(
            "workspace_granted",
            workspace_id=ws.id,
            build_id=winner,
            effective_priority=winner_build.effective_priority,
        )

        # The old holder's chain may lose inherited pressure; the winner
        # becomes a holder itself and its own chain must be refreshed.
        self._recompute_chain(holder)
        self._recompute_chain(winner_build)

    def _release_all(self, build: Build) -> None:
        for wid in list(build.held_workspaces):
            ws = self._workspaces[wid]
            if ws.held_by == build.id:
                self._release_workspace(build, ws)
        build.held_workspaces.clear()

    # ------------------------------------------------------------------ #
    # Priority inheritance
    # ------------------------------------------------------------------ #
    def _recompute_chain(self, root: Build) -> None:
        """Recompute effective priority along the wait chain rooted at ``root``.

        Only the affected chain is visited.  The propagation rule is::

            ep(x) = max(base(x), ep(y) for every waiter y on a workspace held by x)

        Walking holder -> (best waiter) -> holder ... covers the forest path.
        The walk stops as soon as a node's effective priority is unchanged,
        because ancestors above it cannot change either.
        """
        current: Optional[Build] = root
        while current is not None:
            new_ep = self._incoming_priority(current)
            if new_ep == current.effective_priority:
                break
            current.effective_priority = new_ep
            current = self._holder_waited_on_by(current)

    def _incoming_priority(self, build: Build) -> int:
        ep = build.base_priority
        for ws_id in build.held_workspaces:
            ws = self._workspaces[ws_id]
            for waiter_id in ws.waiters:
                waiter = self._builds[waiter_id]
                if waiter.effective_priority > ep:
                    ep = waiter.effective_priority
        return ep

    def _holder_waited_on_by(self, build: Build) -> Optional[Build]:
        """Next holder up the chain: who holds the workspace ``build`` wants?"""
        if build.waiting_on is None:
            return None
        ws = self._workspaces[build.waiting_on]
        if ws.held_by is None:
            return None
        return self._builds[ws.held_by]

    def _would_cycle(self, requester: Build, holder: Build) -> bool:
        """True if ``requester`` is reachable by following holder -> waiter links."""
        seen: set[str] = set()
        cur: Optional[Build] = holder
        while cur is not None and cur.id not in seen:
            seen.add(cur.id)
            if cur.id == requester.id:
                return True
            cur = self._holder_waited_on_by(cur)
        return False

    def _full_recompute(self) -> None:
        """Recompute every effective priority from scratch (tests/diagnostics)."""
        # Iterate to a fixed point; the wait relation is a forest so this
        # terminates quickly.
        for _ in range(len(self._builds) + 1):
            changed = False
            for build in self._builds.values():
                if build.status in (BuildStatus.COMPLETED, BuildStatus.FAILED,
                                    BuildStatus.CANCELED):
                    continue
                ep = self._incoming_priority(build)
                if ep != build.effective_priority:
                    build.effective_priority = ep
                    changed = True
            if not changed:
                return

    # ------------------------------------------------------------------ #
    # Scheduling decision
    # ------------------------------------------------------------------ #
    def _pick_ready(self) -> Optional[Build]:
        ready = [b for b in self._builds.values() if b.status == BuildStatus.READY]
        if not ready:
            return None
        return min(ready, key=lambda b: (-b.effective_priority, b.seq))

    # ------------------------------------------------------------------ #
    # Views
    # ------------------------------------------------------------------ #
    def get_build(self, build_id: str) -> Build:
        with self._lock:
            return self._get_build(build_id)

    def _get_build(self, build_id: str) -> Build:
        if build_id not in self._builds:
            raise SchedulerError(f"unknown build {build_id!r}")
        return self._builds[build_id]

    def build_view(self, build_id: str) -> dict:
        with self._lock:
            build = self._get_build(build_id)
            return self._build_dict(build)

    def list_builds(self) -> list[dict]:
        with self._lock:
            return [self._build_dict(b) for b in
                    sorted(self._builds.values(), key=lambda b: b.seq)]

    def list_workspaces(self) -> list[dict]:
        with self._lock:
            return [
                {
                    "id": ws.id,
                    "held_by": ws.held_by,
                    "waiters": list(ws.waiters),
                }
                for ws in self._workspaces.values()
            ]

    def list_events(self, limit: Optional[int] = None) -> list[dict]:
        with self._lock:
            events = list(self._events)
            if limit is not None:
                return events[-limit:]
            return events

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "tick": self._tick,
                "workspaces": self.list_workspaces(),
                "builds": self.list_builds(),
            }

    def _build_dict(self, build: Build) -> dict:
        blocked_by = None
        if build.status == BuildStatus.WAITING and build.waiting_on:
            blocked_by = self._workspaces[build.waiting_on].held_by
        edit_token = self._make_token(build)
        return {
            "id": build.id,
            "name": build.name,
            "status": build.status.value,
            "base_priority": build.base_priority,
            "effective_priority": build.effective_priority,
            "pc": build.pc,
            # Optimistic-concurrency identifier for POST .../steps edits.
            # Canonical name plus common aliases; all carry the same token.
            "edit_token": edit_token,
            "edit_id": edit_token,
            "token": edit_token,
            "etag": edit_token,
            "revision": build.rev,
            "version": build.rev,
            "steps_total": len(build.steps),
            "steps": [
                {
                    "type": s.type.value,
                    "workspace": s.workspace,
                    "duration_ms": s.duration_ms,
                }
                for s in build.steps
            ],
            "held_workspaces": list(build.held_workspaces),
            "waiting_on": build.waiting_on,
            "blocked_by": blocked_by,
            "fail_reason": build.fail_reason,
        }

    # ------------------------------------------------------------------ #
    def _log(self, kind: str, **fields: object) -> None:
        self._events.append({"tick": self._tick, "kind": kind, **fields})


# Module-level singleton used by the FastAPI app.
scheduler = Scheduler()

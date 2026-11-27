"""Tests for the 改步 / edit-steps feature.

Covers:
* replacing remaining steps of a ready build with an edit token;
* waiting build keeps its original request when the new list starts with the
  same acquire, and withdraws + recomputes priority otherwise;
* 409 conflicts after advancement / grant / re-edit / reset;
* validation failures leave the old plan and wait relations intact;
* submission-order tie breaking survives edits;
* API naming/shape aliases and the /docs schema.
"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.scheduler import scheduler


@pytest.fixture()
def client() -> TestClient:
    scheduler.reset(["ws-1", "ws-2", "ws-3"])
    return TestClient(app)


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def comp(ms: int = 100) -> dict:
    return {"type": "compile", "duration_ms": ms}


def acq(ws: str) -> dict:
    return {"type": "acquire", "workspace": ws}


def rel(ws: str) -> dict:
    return {"type": "release", "workspace": ws}


def submit(client: TestClient, bid: str, pr: int, steps: list[dict]) -> dict:
    r = client.post("/builds", json={
        "id": bid, "name": bid, "base_priority": pr, "steps": steps,
    })
    assert r.status_code == 201, r.text
    return r.json()


def getb(client: TestClient, bid: str) -> dict:
    r = client.get(f"/builds/{bid}")
    assert r.status_code == 200, r.text
    return r.json()


def token(client: TestClient, bid: str) -> str:
    return getb(client, bid)["edit_token"]


def edit(client: TestClient, bid: str, tok: str, steps: list[dict],
         path: str | None = None, method: str = "post", **extra):
    url = path or f"/builds/{bid}/steps"
    fn = getattr(client, method)
    return fn(url, json={"edit_token": tok, "steps": steps, **extra})


def tick(client: TestClient) -> dict:
    return client.post("/tick").json()


def wait_status(client: TestClient, bid: str, status: str, max_ticks: int = 100):
    for _ in range(max_ticks):
        if getb(client, bid)["status"] == status:
            return
        r = tick(client)
        if r.get("action") == "noop":
            break
    raise AssertionError(f"{bid} never reached {status}: {getb(client, bid)}")


def holds(client: TestClient, bid: str, ws: str) -> bool:
    return ws in getb(client, bid)["held_workspaces"]


def wait_holds(client: TestClient, bid: str, ws: str):
    for _ in range(100):
        if holds(client, bid, ws):
            return
        r = tick(client)
        assert r.get("action") != "noop"
    raise AssertionError(f"{bid} never held {ws}")


def ws_view(client: TestClient, ws_id: str) -> dict:
    return next(w for w in client.get("/workspaces").json() if w["id"] == ws_id)


# --------------------------------------------------------------------------- #
# Ready-build replacement
# --------------------------------------------------------------------------- #
def test_ready_build_edit_replaces_only_remaining_steps(client: TestClient):
    submit(client, "b", 5, [comp(1), comp(2), comp(3), comp(4)])
    assert tick(client)["build_id"] == "b"          # executes comp(1), pc=1

    before = getb(client, "b")
    assert before["pc"] == 1
    old_token = before["edit_token"]

    r = edit(client, "b", old_token, [comp(20), comp(30)])
    assert r.status_code == 200, r.text
    body = r.json()
    # Completed step preserved as-is, tail replaced.
    assert [s["duration_ms"] for s in body["steps"]] == [1, 20, 30]
    assert body["pc"] == 1
    assert body["status"] == "ready"
    assert body["edit_token"] != old_token

    # Old token is now a conflict; the new token works.
    assert edit(client, "b", old_token, [comp(99)]).status_code == 409
    assert edit(client, "b", body["edit_token"], [comp(21), comp(31)]).status_code == 200

    # Run the replaced plan: durations prove the new tail is executed.
    seen = []
    for _ in range(3):
        r = tick(client)
        if r.get("action") == "compile":
            seen.append(r["duration_ms"])
    assert seen == [21, 31]
    assert getb(client, "b")["status"] == "completed"


def test_edit_keeps_submission_seq_and_tie_order(client: TestClient):
    submit(client, "first", 5, [comp(1), comp(1)])
    t1 = token(client, "first")
    assert edit(client, "first", t1, [comp(2), comp(2)]).status_code == 200
    submit(client, "second", 5, [comp(1)])
    # Original submission order still breaks the equal-priority tie.
    assert tick(client)["build_id"] == "first"
    assert tick(client)["build_id"] == "first"
    assert tick(client)["build_id"] == "second"


# --------------------------------------------------------------------------- #
# Waiting build: keep the original request
# --------------------------------------------------------------------------- #
def _holder_and_waiter(client: TestClient, waiter="B", wpr=5):
    submit(client, "A", 1, [acq("ws-1"), comp(1), comp(1), rel("ws-1")])
    wait_holds(client, "A", "ws-1")
    submit(client, waiter, wpr, [acq("ws-1"), comp(111), rel("ws-1")])
    wait_status(client, waiter, "waiting")
    return token(client, waiter)


def test_waiting_edit_same_first_acquire_keeps_request(client: TestClient):
    old_token = _holder_and_waiter(client)
    assert ws_view(client, "ws-1")["waiters"] == ["B"]
    assert getb(client, "A")["effective_priority"] == 5

    r = edit(client, "B", old_token, [acq("ws-1"), comp(777)])
    assert r.status_code == 200, r.text
    b = r.json()
    assert b["status"] == "waiting"
    assert b["waiting_on"] == "ws-1"
    assert b["pc"] == 1                      # points just past the kept acquire
    assert [s["duration_ms"] for s in b["steps"][1:]] == [777]
    # Original queue entry/position untouched.
    assert ws_view(client, "ws-1")["waiters"] == ["B"]
    assert b["edit_token"] != old_token
    assert edit(client, "B", old_token, [acq("ws-1"), comp(1)]).status_code == 409

    # Drain A: B is granted exactly once and then runs the NEW compile step,
    # with no duplicated acquire execution.
    wait_status(client, "B", "completed")
    b_step_events = [
        e for e in client.get("/events").json()
        if e.get("build_id") == "B" and e.get("kind") == "step"
    ]
    actions = [(e["action"], e.get("duration_ms")) for e in b_step_events]
    assert actions[0][0] == "acquire" and b_step_events[0]["granted"] is False
    assert ("compile", 777) in actions
    assert [a for a, _ in actions].count("acquire") == 1
    assert ws_view(client, "ws-1")["held_by"] is None


def test_waiting_keep_preserves_queue_order_tie_break(client: TestClient):
    """Equal-priority waiters are broken by original submission ``seq``.

    Two equal-priority waiters cannot normally be produced purely through
    ticks (the holder inherits the same effective priority and an earlier
    seq, so it keeps running), so the second queue edge is assembled
    directly, matching the white-box style of the core suite.
    """
    from app.scheduler import Build, BuildStatus, Step, StepType

    submit(client, "A", 1, [acq("ws-1"), comp(1), comp(1), rel("ws-1")])
    wait_holds(client, "A", "ws-1")
    submit(client, "B1", 5, [acq("ws-1"), comp(1), rel("ws-1")])
    wait_status(client, "B1", "waiting")

    s = scheduler
    b2 = Build(
        id="B2", name="B2", base_priority=5, seq=s._seq + 1,
        steps=[Step(StepType.ACQUIRE, workspace="ws-1"),
               Step(StepType.COMPILE, duration_ms=1)],
        status=BuildStatus.WAITING, waiting_on="ws-1",
    )
    b2.rev = s._new_rev()
    s._builds["B2"] = b2
    s._workspaces["ws-1"].waiters.append("B2")
    s._recompute_chain(s._builds["A"])
    assert ws_view(client, "ws-1")["waiters"] == ["B1", "B2"]

    t = token(client, "B1")
    r = edit(client, "B1", t, [acq("ws-1"), comp(9)])
    assert r.status_code == 200, r.text
    assert ws_view(client, "ws-1")["waiters"] == ["B1", "B2"]

    # Release ws-1 through A's remaining steps; B1 (earlier seq) wins.
    wait_status(client, "B1", "ready")
    assert holds(client, "B1", "ws-1")
    assert getb(client, "B2")["status"] == "waiting"
    assert ws_view(client, "ws-1")["waiters"] == ["B2"]


# --------------------------------------------------------------------------- #
# Waiting build: withdraw the request
# --------------------------------------------------------------------------- #
def test_waiting_edit_different_first_step_withdraws_request(client: TestClient):
    old_token = _holder_and_waiter(client)

    r = edit(client, "B", old_token, [acq("ws-2"), comp(888)])
    assert r.status_code == 200, r.text
    b = r.json()
    assert b["status"] == "ready"
    assert b["waiting_on"] is None
    assert b["pc"] == 0
    # Withdrawal happened immediately ...
    assert ws_view(client, "ws-1")["waiters"] == []
    # ... but the new acquire has NOT run yet (next tick schedules it).
    assert ws_view(client, "ws-2")["held_by"] is None
    assert b["held_workspaces"] == []
    # A loses the inherited priority.
    assert getb(client, "A")["effective_priority"] == 1

    # Next tick: B (ep 5 > A ep 1) runs the new acquire on ws-2.
    r = tick(client)
    assert r["build_id"] == "B" and r["action"] == "acquire" and r["granted"] is True
    assert ws_view(client, "ws-2")["held_by"] == "B"
    # Then the replacement compile closes the plan and auto-releases ws-2.
    r = tick(client)
    assert r["build_id"] == "B" and r["action"] == "compile" and r["duration_ms"] == 888
    assert getb(client, "B")["status"] == "completed"
    assert ws_view(client, "ws-2")["held_by"] is None


def test_withdraw_recomputes_multi_hop_priority(client: TestClient):
    scheduler.reset(["ws-1", "ws-2"])
    # A holds ws-1.
    submit(client, "A", 1, [acq("ws-1"), comp(1), comp(1), rel("ws-1")])
    wait_holds(client, "A", "ws-1")
    # B holds ws-2 and waits on ws-1.
    submit(client, "B", 4, [acq("ws-2"), acq("ws-1"), comp(1),
                            rel("ws-1"), rel("ws-2")])
    wait_holds(client, "B", "ws-2")
    wait_status(client, "B", "waiting")
    # F(7) waits on ws-2 held by B -> A and B both inherit 7.
    submit(client, "F", 7, [acq("ws-2"), comp(1), rel("ws-2")])
    wait_status(client, "F", "waiting")
    assert getb(client, "A")["effective_priority"] == 7

    t = token(client, "B")
    r = edit(client, "B", t, [comp(321)])       # switch away, withdraw ws-1 ask
    assert r.status_code == 200
    assert getb(client, "B")["status"] == "ready"
    # A's chain loses F's pressure through B ...
    assert getb(client, "A")["effective_priority"] == 1
    # ... while B still holds ws-2, so it keeps inheriting F's 7.
    assert getb(client, "B")["effective_priority"] == 7
    assert ws_view(client, "ws-1")["waiters"] == []
    assert ws_view(client, "ws-2")["waiters"] == ["F"]


def test_edit_keeps_held_workspaces_until_new_plan_says_so(client: TestClient):
    scheduler.reset(["ws-1", "ws-2"])
    submit(client, "A", 1, [acq("ws-1"), comp(1), comp(1), rel("ws-1")])
    wait_holds(client, "A", "ws-1")
    # B holds ws-2 then blocks on ws-1.
    submit(client, "B", 4, [acq("ws-2"), acq("ws-1"), comp(1),
                            rel("ws-1"), rel("ws-2")])
    wait_holds(client, "B", "ws-2")
    wait_status(client, "B", "waiting")

    t = token(client, "B")
    # Pending ws-1 ask withdrawn; retained prefix is [acq ws-2]; new tail
    # explicitly releases ws-2 then finishes with compile.
    r = edit(client, "B", t, [rel("ws-2"), comp(5)])
    assert r.status_code == 200
    b = r.json()
    assert b["status"] == "ready"
    assert b["held_workspaces"] == ["ws-2"]     # held workspace unchanged
    assert ws_view(client, "ws-2")["held_by"] == "B"

    r = tick(client)
    assert r["build_id"] == "B" and r["action"] == "release" and r["released"] is True
    r = tick(client)
    assert r["build_id"] == "B" and r["action"] == "compile"
    assert getb(client, "B")["status"] == "completed"
    assert ws_view(client, "ws-2")["held_by"] is None


# --------------------------------------------------------------------------- #
# Conflict detection
# --------------------------------------------------------------------------- #
def test_stale_token_after_advancement_conflicts(client: TestClient):
    submit(client, "b", 1, [comp(1), comp(1)])
    t = token(client, "b")
    tick(client)
    r = edit(client, "b", t, [comp(2)])
    assert r.status_code == 409
    assert "edit token" in r.json()["detail"]


def test_stale_token_after_async_grant_conflicts(client: TestClient):
    t = _holder_and_waiter(client)
    # Release ws-1 via A; B is granted without B being ticked.
    wait_status(client, "B", "ready")
    r = edit(client, "B", t, [acq("ws-1"), comp(1)])
    assert r.status_code == 409


def test_old_token_conflicts_after_successful_reedit(client: TestClient):
    submit(client, "b", 1, [comp(1)])
    t1 = token(client, "b")
    r1 = edit(client, "b", t1, [comp(2)])
    assert r1.status_code == 200
    t2 = r1.json()["edit_token"]
    assert edit(client, "b", t1, [comp(3)]).status_code == 409
    assert edit(client, "b", t2, [comp(4)]).status_code == 200


def test_token_conflicts_after_reset_even_if_build_absent(client: TestClient):
    submit(client, "b", 1, [comp(1)])
    t = token(client, "b")
    client.post("/reset", json={"workspace_ids": ["ws-1"]})
    # Build is gone, but the pre-reset identifier must be a 409, not 400/404.
    r = edit(client, "b", t, [comp(1)])
    assert r.status_code == 409
    assert "reset" in r.json()["detail"]

    # Re-submitting the same id still rejects the old identifier.
    submit(client, "b", 1, [comp(1)])
    assert edit(client, "b", t, [comp(1)]).status_code == 409
    # A freshly fetched token works.
    assert edit(client, "b", token(client, "b"), [comp(2)]).status_code == 200


def test_garbage_and_cross_build_tokens_conflict(client: TestClient):
    submit(client, "a", 1, [comp(1)])
    submit(client, "b", 1, [comp(1)])
    ta = token(client, "a")
    assert edit(client, "b", ta, [comp(1)]).status_code == 409
    assert edit(client, "b", "not-a-real-token", [comp(1)]).status_code == 409
    assert edit(client, "b", "", [comp(1)]).status_code in (400, 422)


def test_terminal_build_with_fresh_token_is_rejected(client: TestClient):
    submit(client, "b", 1, [comp(1)])
    tick(client)
    assert getb(client, "b")["status"] == "completed"
    t = token(client, "b")
    r = edit(client, "b", t, [comp(2)])
    assert 400 <= r.status_code < 500


# --------------------------------------------------------------------------- #
# Validation atomicity
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("bad_steps", [
    [comp(1), rel("ws-1")],                 # does not end with compile
    [acq("ws-404"), comp(1)],               # unknown workspace
    [{"type": "compile", "duration_ms": -3}],  # negative duration
])
def test_invalid_edit_leaves_plan_and_wait_untouched(client, bad_steps):
    t = _holder_and_waiter(client)
    before = getb(client, "B")

    r = edit(client, "B", t, bad_steps)
    assert r.status_code in (400, 422)

    after = getb(client, "B")
    assert after["steps"] == before["steps"]
    assert after["pc"] == before["pc"]
    assert after["status"] == "waiting"
    assert after["waiting_on"] == "ws-1"
    assert ws_view(client, "ws-1")["waiters"] == ["B"]

    # The still-valid token proves the failed call did not rotate state.
    ok = edit(client, "B", t, [acq("ws-1"), comp(42)])
    assert ok.status_code == 200, ok.text


def test_empty_replacement_is_422_and_atomic(client: TestClient):
    submit(client, "b", 1, [comp(1)])
    t = token(client, "b")
    r = edit(client, "b", t, [])
    assert r.status_code == 422
    assert getb(client, "b")["edit_token"] == t


# --------------------------------------------------------------------------- #
# Contract aliases / shapes / docs
# --------------------------------------------------------------------------- #
def test_naming_aliases_and_header_etag(client: TestClient):
    submit(client, "b", 3, [comp(1)])
    t = token(client, "b")

    # /edit-steps action-style alias
    r = client.post("/builds/b/edit-steps",
                    json={"edit_token": t, "steps": [comp(2)]})
    assert r.status_code == 200, r.text
    t = r.json()["edit_token"]

    # token/edit_id body aliases
    assert client.post("/builds/b/change-steps",
                       json={"token": t, "steps": [comp(3)]}).status_code == 200
    t = getb(client, "b")["edit_token"]
    assert client.post("/builds/b/edit",
                       json={"edit_id": t, "new_steps": [comp(4)]}).status_code == 200
    t = getb(client, "b")["edit_token"]

    # PUT + If-Match + raw array body
    r = client.put("/builds/b/steps", headers={"If-Match": f'"{t}"'},
                   json=[comp(5)])
    assert r.status_code == 200, r.text

    # numeric revision round-trip
    rev = r.json()["revision"]
    r2 = client.post("/builds/b/steps", json={"revision": rev, "steps": [comp(6)]})
    assert r2.status_code == 200, r2.text
    # stale numeric revision conflicts too
    assert client.post("/builds/b/steps",
                       json={"revision": rev, "steps": [comp(7)]}).status_code == 409


def test_etag_header_roundtrip_and_arbitrary_key_fallback(client: TestClient):
    submit(client, "b", 3, [comp(1)])
    g = client.get("/builds/b")
    etag = g.headers["etag"]
    assert etag.startswith('"et1.')

    # If-Match with the emitted ETag and an arbitrarily named steps list.
    r = client.post(
        "/builds/b/steps",
        headers={"If-Match": etag},
        json={"some_cursor": g.json()["edit_token"],
              "brand_new_plan": [comp(9)]},
    )
    assert r.status_code == 200, r.text
    # Response carries the fresh ETag.
    assert r.headers["etag"] != etag

    # A raw JSON array with If-Match works on POST too.
    etag2 = r.headers["etag"]
    r2 = client.post("/builds/b/steps", headers={"If-Match": etag2},
                     json=[comp(10)])
    assert r2.status_code == 200, r2.text


def test_docs_and_openapi_advertise_edit_endpoint(client: TestClient):
    assert client.get("/docs").status_code == 200
    spec = client.get("/openapi.json").json()
    assert "/builds/{build_id}/steps" in spec["paths"]
    assert "EditStepsIn" in spec["components"]["schemas"]

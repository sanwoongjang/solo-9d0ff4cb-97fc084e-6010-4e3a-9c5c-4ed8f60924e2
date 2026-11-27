#!/usr/bin/env python3
"""End-to-end drill for 改步 (step editing) against a running instance.

Verifies over real HTTP the three required cases plus conflict handling:

1. ready build: replace remaining steps with a plan ending in compile;
2. waiting build whose new list still acquires the same workspace: the
   original wait request/queue position is kept;
3. waiting build switching to another workspace: the request is withdrawn
   immediately, inherited priority is recomputed, and the next tick runs
   the new steps;
4. old edit_token -> HTTP 409 after advancement / grant / re-edit / reset;
5. validation failure leaves the old plan and wait relation intact.

Usage: python scripts/demo_edit.py [base_url]
"""

from __future__ import annotations

import json
import sys
import time

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
failures: list[str] = []


def check(name: str, cond: bool, detail: object = "") -> None:
    mark = "PASS" if cond else "FAIL"
    print(f"[{mark}] {name}" + (f" :: {detail}" if detail and not cond else ""))
    if not cond:
        failures.append(name)


def post(c: httpx.Client, path: str, **body):
    return c.post(BASE + path, json=body or None)


def get(c: httpx.Client, path: str):
    r = c.get(BASE + path)
    r.raise_for_status()
    return r.json()


def acq(ws): return {"type": "acquire", "workspace": ws}
def rel(ws): return {"type": "release", "workspace": ws}
def comp(ms=100): return {"type": "compile", "duration_ms": ms}


def token(c, bid): return get(c, f"/builds/{bid}")["edit_token"]


def wait_status(c, bid, status):
    for _ in range(100):
        b = get(c, f"/builds/{bid}")
        if b["status"] == status:
            return b
        post(c, "/tick")
    raise RuntimeError(f"{bid} never reached {status}")


def wait_holds(c, bid, ws):
    for _ in range(100):
        if ws in get(c, f"/builds/{bid}")["held_workspaces"]:
            return
        post(c, "/tick")
    raise RuntimeError(f"{bid} never held {ws}")


def ws(c, wid):
    return next(w for w in get(c, "/workspaces") if w["id"] == wid)


def main() -> None:
    with httpx.Client(timeout=10) as c:
        post(c, "/reset", workspace_ids=["ws-1", "ws-2"])

        # ---- 1. ready build replacement --------------------------------
        post(c, "/builds", id="R", name="ready-edit", base_priority=5,
             steps=[comp(1), comp(2), comp(3)])
        post(c, "/tick")  # executes comp(1)
        t = token(c, "R")
        r = post(c, "/builds/R/steps", edit_token=t,
                 steps=[acq("ws-2"), comp(222)])
        check("ready edit -> 200", r.status_code == 200, r.text)
        body = r.json()
        check("completed step retained",
              [(s["type"], s["duration_ms"]) for s in body["steps"]]
              == [("compile", 1), ("acquire", 0), ("compile", 222)],
              body["steps"])
        check("pc preserved at 1", body["pc"] == 1)
        check("token rotated", body["edit_token"] != t)
        seq = []
        for _ in range(4):
            e = post(c, "/tick").json()
            if e.get("action") in ("acquire", "compile"):
                seq.append((e["action"], e.get("workspace_id"),
                            e.get("duration_ms")))
        check("new tail executed (acquire ws-2 then compile 222)",
              ("acquire", "ws-2", None) in seq
              and ("compile", None, 222) in seq, seq)
        check("ready build completed",
              get(c, "/builds/R")["status"] == "completed")

        # ---- 2. waiting build: keep original request -------------------
        post(c, "/builds", id="A", name="holder", base_priority=1,
             steps=[acq("ws-1"), comp(1), comp(1), rel("ws-1")])
        wait_holds(c, "A", "ws-1")
        post(c, "/builds", id="K", name="keep-wait", base_priority=6,
             steps=[acq("ws-1"), comp(111), rel("ws-1")])
        wait_status(c, "K", "waiting")
        t = token(c, "K")
        r = post(c, "/builds/K/steps", edit_token=t,
                 steps=[acq("ws-1"), comp(777)])
        b = r.json()
        check("keep-wait edit -> 200", r.status_code == 200, r.text)
        check("still waiting on ws-1",
              b["status"] == "waiting" and b["waiting_on"] == "ws-1")
        check("waiter queue entry retained", ws(c, "ws-1")["waiters"] == ["K"])
        check("pc just past kept acquire", b["pc"] == 1)
        wait_status(c, "K", "completed")
        kinds = [(e["action"], e.get("duration_ms"))
                 for e in get(c, "/events")
                 if e.get("kind") == "step" and e.get("build_id") == "K"]
        check("new compile 777 ran once and only one acquire step",
              ("compile", 777) in kinds
              and [a for a, _ in kinds].count("acquire") == 1, kinds)

        # ---- 3. waiting build: withdraw + recompute --------------------
        post(c, "/reset", workspace_ids=["ws-1", "ws-2"])
        post(c, "/builds", id="A2", name="holder2", base_priority=1,
             steps=[acq("ws-1"), comp(1), comp(1), rel("ws-1")])
        wait_holds(c, "A2", "ws-1")
        post(c, "/builds", id="W", name="switcher", base_priority=8,
             steps=[acq("ws-1"), comp(1), rel("ws-1")])
        wait_status(c, "W", "waiting")
        check("holder inherits 8 before edit",
              get(c, "/builds/A2")["effective_priority"] == 8)
        t = token(c, "W")
        r = post(c, "/builds/W/steps", edit_token=t,
                 steps=[acq("ws-2"), comp(888)])
        b = r.json()
        check("withdraw edit -> 200", r.status_code == 200, r.text)
        check("build ready, wait cleared",
              b["status"] == "ready" and b["waiting_on"] is None)
        check("ws-1 waiter removed immediately",
              ws(c, "ws-1")["waiters"] == [])
        check("holder priority falls back to 1",
              get(c, "/builds/A2")["effective_priority"] == 1)
        check("new acquire not executed inside edit",
              ws(c, "ws-2")["held_by"] is None)
        e = post(c, "/tick").json()
        check("next tick runs new acquire ws-2",
              e["build_id"] == "W" and e["action"] == "acquire"
              and e.get("workspace_id") == "ws-2" and e.get("granted"), e)
        e = post(c, "/tick").json()
        check("following tick runs compile 888 and completes W",
              e["action"] == "compile" and e["duration_ms"] == 888
              and get(c, "/builds/W")["status"] == "completed", e)

        # ---- 4. stale identifier conflicts -----------------------------
        post(c, "/reset", workspace_ids=["ws-1"])
        post(c, "/builds", id="C", name="conflict", base_priority=1,
             steps=[comp(1), comp(1)])
        t_adv = token(c, "C")
        post(c, "/tick")
        r = post(c, "/builds/C/steps", edit_token=t_adv, steps=[comp(2)])
        check("old token after advancement -> 409", r.status_code == 409,
              r.status_code)

        t_edit = token(c, "C")
        r1 = post(c, "/builds/C/steps", edit_token=t_edit, steps=[comp(3)])
        check("fresh token edit -> 200", r1.status_code == 200, r1.text)
        r2 = post(c, "/builds/C/steps", edit_token=t_edit, steps=[comp(4)])
        check("old token after re-edit -> 409", r2.status_code == 409)

        # grant conflict
        post(c, "/reset", workspace_ids=["ws-1"])
        post(c, "/builds", id="H", name="h", base_priority=1,
             steps=[acq("ws-1"), comp(1), comp(1), rel("ws-1")])
        wait_holds(c, "H", "ws-1")
        post(c, "/builds", id="G", name="g", base_priority=5,
             steps=[acq("ws-1"), comp(1), rel("ws-1")])
        wait_status(c, "G", "waiting")
        t_grant = token(c, "G")
        wait_status(c, "G", "ready")  # H releases -> G granted asynchronously
        r = post(c, "/builds/G/steps", edit_token=t_grant,
                 steps=[acq("ws-1"), comp(1)])
        check("old token after async grant -> 409", r.status_code == 409)

        # reset conflict
        post(c, "/reset", workspace_ids=["ws-1", "ws-2"])
        post(c, "/builds", id="Z", name="z", base_priority=1, steps=[comp(1)])
        t_reset = token(c, "Z")
        post(c, "/reset", workspace_ids=["ws-1"])
        r = post(c, "/builds/Z/steps", edit_token=t_reset, steps=[comp(1)])
        check("old token after reset -> 409", r.status_code == 409,
              r.status_code)

        # ---- 5. validation failure is atomic ----------------------------
        post(c, "/reset", workspace_ids=["ws-1"])
        post(c, "/builds", id="A3", name="h3", base_priority=1,
             steps=[acq("ws-1"), comp(1), comp(1), rel("ws-1")])
        wait_holds(c, "A3", "ws-1")
        post(c, "/builds", id="V", name="v", base_priority=5,
             steps=[acq("ws-1"), comp(1), rel("ws-1")])
        wait_status(c, "V", "waiting")
        before = get(c, "/builds/V")
        t = before["edit_token"]
        bad = post(c, "/builds/V/steps", edit_token=t,
                   steps=[comp(1), rel("ws-1")])  # does not end in compile
        check("non-compile ending -> 400", bad.status_code == 400,
              bad.status_code)
        after = get(c, "/builds/V")
        check("plan/pc/wait unchanged after failed validation",
              after["steps"] == before["steps"] and after["pc"] == before["pc"]
              and after["status"] == "waiting"
              and ws(c, "ws-1")["waiters"] == ["V"])
        ok = post(c, "/builds/V/steps", edit_token=t,
                  steps=[acq("ws-1"), comp(42)])
        check("same token still usable after validation failure",
              ok.status_code == 200, ok.text)

        # ---- docs -------------------------------------------------------
        d = c.get(BASE + "/docs")
        check("/docs renders", d.status_code == 200)
        spec = c.get(BASE + "/openapi.json").json()
        check("openapi advertises POST /builds/{build_id}/steps",
              "/builds/{build_id}/steps" in spec["paths"])

    print()
    if failures:
        print(f"EDIT DEMO FAILED: {len(failures)} check(s): {failures}")
        sys.exit(1)
    print("EDIT DEMO OK: keep-wait, withdraw+recompute, conflict "
          "(advance/grant/re-edit/reset) and atomic validation all verified.")


if __name__ == "__main__":
    for attempt in range(30):
        try:
            main()
            break
        except httpx.HTTPError as exc:
            if attempt == 29:
                raise
            time.sleep(0.5)

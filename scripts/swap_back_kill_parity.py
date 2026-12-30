#!/usr/bin/env python3
"""A swap back to the reference that has to kill the Rust server must leave the reference's
startup recovery with what it makes of its own crash.

./install's swap back sends the Rust server SIGTERM and, when it has not exited 30 seconds later,
SIGKILL. thread_launch_shutdown_parity.py covers the graceful stop; this covers the forced one. A
thread launched with t3_thread_launch is in its first turn when its server is killed outright
(SIGKILL, no SIGTERM: nothing settles its runs), and the reference then starts on the same home.
Each case runs reference -> reference (the reference after its own crash: the expectation) and
rust -> reference (the forced swap back), each on its own home.

- running: the turn is running a command when the server is killed.
- approval: the thread (approval-required) waits on a command approval when the server is killed.

Before the kill, each server's database must hold the run started and the provider turn that
proves its prompt arrived (as in thread_launch_shutdown_parity.py), so both kills cut off the
same point. Compared, from the reference that started second: the launched thread's runs
(status, whether the run continues another), its runtime requests' statuses, and its turn items
(type, status, notice title) in order. All data is fake: temporary homes, loopback addresses,
generated keys and fake CLIs.
"""
import argparse
import contextlib
import json
from pathlib import Path
import secrets
import shlex
from tempfile import TemporaryDirectory

import client_thread_parity as turns
from parity_harness import managed_server, run_concurrently
from thread_launch_shutdown_parity import (CASES, LIVE, effects_pending, item_statuses, launched_thread, outcome,
                                           save_conversation, stored_item_statuses, stored_run_statuses, turn_accepted)

ORDERS = {"reference -> reference": ("reference", "reference"), "rust -> reference": ("rust", "reference")}


def one(credentials, case, first, second):
    with TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        root = tmp / "home"
        scenario = {"name": f"claude launch shutdown {case}", "instance": "claudeAgent",
                    "model": "claude-opus-5-5", "scenario": CASES[case]["fixture"]}
        env, _, log = turns.scenario_env(tmp, "cross", root, scenario, turns.scenario_drivers(scenario))
        with contextlib.ExitStack() as stack:
            # Killed outright when the block ends: no SIGTERM, so nothing settles the run.
            url, cookie = managed_server(stack, shlex.split(first), root, *credentials, env=env, stop_timeout=None)
            seeded = turns.seed_turn(url, cookie, tmp / "checkouts", scenario)
            turns.rpc(url, cookie, "orchestration.dispatchCommand", seeded["dispatch"])
            launched = launched_thread(log)
            if launched is None:
                return {"error": "no thread was launched"}
            ready = turns.wait_for(url, cookie, CASES[case]["stop_when"], 60, thread=launched)
            if not CASES[case]["stop_when"](ready):
                raise RuntimeError(f"{case}: the launched thread never reached its kill point on {first}")
            previous = {}
            turns.wait_for(url, cookie, lambda p: (p == previous.get("p")) or previous.update(p=p) or False,
                           15, thread=launched)

            def recorded(p):
                shown = [run.get("status") for run in sorted(p.get("runs", []), key=lambda r: r.get("ordinal", 0))]
                return (shown and "starting" not in shown and stored_run_statuses(root, launched) == shown
                        and turn_accepted(root, launched) and stored_item_statuses(root, launched) == item_statuses(p))
            view = turns.wait_for(url, cookie, recorded, 60, thread=launched)
            if not recorded(view):
                raise RuntimeError(f"{case}: {first} never recorded the launched run as started "
                                   f"({stored_run_statuses(root, launched)})")
            if case == "running":
                save_conversation(root, view)
        # Killed: the database still holds the run live, as nothing settled it.
        left = stored_run_statuses(root, launched)
        if not any(status in LIVE for status in left):
            raise RuntimeError(f"{case}: {first} settled the launched run although it was killed ({left})")
        with contextlib.ExitStack() as stack:
            url, cookie = managed_server(stack, shlex.split(second), root, *credentials, env=env)

            def checkpointed(p):
                shown = {item.get("runId") for item in p.get("turnItems", []) if item.get("type") == "checkpoint"}
                return all(run.get("id") in shown for run in p.get("runs", []) if run.get("status") == "completed")

            def done(p):
                return (turns.startup_recorded(root, url) and p.get("runs")
                        and not any(run.get("status") in LIVE for run in p.get("runs", []))
                        and not effects_pending(root, launched) and checkpointed(p))
            settled = turns.wait_for(url, cookie, done, 90, thread=launched)
            if not done(settled):
                raise RuntimeError(f"{case}: {second} did not settle the launched thread after the kill: "
                                   f"{json.dumps(outcome(settled))[:800]}")
            return outcome(settled)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--original-command", required=True)
    parser.add_argument("--rust-command", required=True)
    parser.add_argument("--dump", type=Path, help="write each order's outcome here as JSON")
    args = parser.parse_args()
    git_home = TemporaryDirectory()
    turns.GIT_ISOLATION.update(turns.isolated_git_env(Path(git_home.name) / "git"))
    credentials = secrets.token_urlsafe(32), secrets.token_bytes(32)
    commands = {"reference": args.original_command, "rust": args.rust_command}
    results, failures = {}, 0
    for case in CASES:
        outcomes = dict(zip(ORDERS, run_concurrently([
            (lambda first=first, second=second: one(credentials, case, commands[first], commands[second]))
            for first, second in ORDERS.values()], len(ORDERS))))
        results[case] = outcomes
        expected = outcomes["reference -> reference"]
        actual = outcomes["rust -> reference"]
        for check in expected:
            same = expected.get(check) == actual.get(check)
            failures += not same
            print(f"{'PASS' if same else 'FAIL'} {case}, rust -> reference (killed): {check}")
            if not same:
                print(f"  reference -> reference {json.dumps(expected.get(check))[:1500]}")
                print(f"  rust -> reference      {json.dumps(actual.get(check))[:1500]}")
    if args.dump:
        args.dump.write_text(json.dumps(results, indent=1))
    print(f"{sum(len(r['reference -> reference']) for r in results.values()) - failures} forced swap-back checks "
          "matched the reference's recovery from its own kill")
    return int(failures != 0)


if __name__ == "__main__":
    raise SystemExit(main())

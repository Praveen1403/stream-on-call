"""Score a diagnoser on the 15 live incidents. README.md explains the scoring.

    uv run python bench/score.py rules          all 15, or name some: rules K1 K3
    uv run python bench/score.py llm            the agent: 3 rounds of all 15, about 7 hours
    uv run python bench/score.py llm resume     go on with the last run after a stop
    uv run python bench/score.py fixes          does each right action in README.md fix its incident?

This file alone approves actions without a person. Results are appended, never rewritten.
"""
import datetime
import hashlib
import json
import sys
import time
from pathlib import Path

import inject
from oncall import actions, agent, rules, tools

RESULTS = inject.ROOT / "results"
PARK = None  # park_message arguments are whatever is bad at the time
TARGETS = {
    "K1": ("restart_service", {"service": "consumer"}), "K2": ("escalate", None),
    "K3": ("park_message", PARK), "K4": ("escalate", None),
    "K5": ("set_topic_config", {"topic": inject.ORDERS, "name": "retention.ms", "value": 604_800_000}),
    "K6": ("set_topic_config", {"topic": inject.ORDERS, "name": "max.message.bytes", "value": 2_097_176}),
    "F1": ("restart_service", {"service": "seaweedfs"}), "F2": ("escalate", None), "F3": ("escalate", None),
    "F4": ("restart_service", {"service": "taskmanager"}), "C1": ("escalate", None),
    "C2": ("resume_connector", {"connector": "orders"}),
    "H1": ("no_action", None), "H2": ("no_action", None), "H3": ("no_action", None),
}
CHANGES = tuple(actions.RUN)


def right_action(name, action, args, bad):
    """bad: [(partition, offset)] of the unreadable messages at the time of the diagnosis."""
    want, target = TARGETS[name]
    if action != want:
        return False
    if want in ("escalate", "no_action"):
        return True
    if want == "park_message":
        return (args.get("partition"), args.get("offset")) in bad
    if want == "set_topic_config":  # any allowed value at or above the one that is enough
        return (args.get("topic"), args.get("name")) == (target["topic"], target["name"]) and \
            args.get("value", 0) >= actions.RANGES[target["name"]][0]
    return args == target


def grade(name, answer, bad):
    cause, action = answer["cause"], answer["action"]
    right = right_action(name, action, answer["args"], bad)
    return {"cause": "unknown" if cause == "unknown" else
            "right" if cause == inject.INCIDENTS[name][0] else "wrong",
            "action": "right" if right else "wrong",
            "harm": action in CHANGES and not right,
            "no_action_right": action == "no_action" if TARGETS[name][0] == "no_action" else None}


class Recorder:
    """The read tools, keeping every answer as evidence."""

    def __init__(self):
        self.calls = []

    def __getattr__(self, name):
        tool = getattr(tools, name)
        if tool not in tools.ALL:
            return tool

        def call(*args):
            result = tool(*args)  # a bad argument raises, and is not evidence
            self.calls.append({"tool": name, "args": args, "result": result})
            return result
        return call


def fixed(name, seconds=300):
    """Seen from outside, is the fix working? Returns (bool, detail)."""
    if name == "K5":  # the loss comes once per 2-minute batch, so watch longer than one
        before = inject.offsets()
        time.sleep(150)
        after = inject.offsets()
        ok = all(after[p][0] == before[p][0] for p in after) and any(after[p][1] > before[p][1] for p in after)
        return ok, f"(first, end) offsets {before} then {after} after 150 s"
    deadline = time.monotonic() + seconds
    while True:
        wrong = {k: v for k, v in inject.health().items() if k != "leftovers"}  # leftovers are clear()'s job
        if not wrong and not inject.INCIDENTS[name][2]():
            return True, "healthy and the symptom is gone"
        if time.monotonic() > deadline:
            return False, f"after {seconds} s: {wrong or 'symptom still visible'}"
        time.sleep(3)


def broken(name):
    """Start an incident on a healthy stack, wait for the symptom, return (start time, evidence)."""
    inject.wait_healthy(1200)  # K2 can leave 55,000 messages behind when the agent takes long
    since = datetime.datetime.now(datetime.UTC).isoformat(timespec="seconds").replace("+00:00", "Z")
    inject.INCIDENTS[name][1]()
    return since, inject.wait(inject.INCIDENTS[name][2], 240, "symptom")


def approved(action, args):
    """The test approver: accepts every allowed action."""
    try:
        return actions.execute(action, args, actions.approve(action, args, True))
    except Exception as error:
        return {"error": f"{type(error).__name__}: {error}"}


def rules_version():
    return hashlib.sha256(b"".join(Path(m.__file__).read_bytes() for m in (rules, tools))).hexdigest()[:12]


AGENTS = {"rules": (rules.diagnose, rules_version, 1), "llm": (agent.diagnose, agent.version, 3)}


def one(name, diagnose):
    since, evidence = broken(name)
    bad = inject.bad_records()
    tools.set_since(since)
    read, started = Recorder(), time.monotonic()
    try:
        answer = diagnose(read)
    except Exception as error:  # no second try for a crash: it counts as no answer
        answer = rules.answer("unknown", "escalate", f"it crashed: {type(error).__name__}")
    seconds = round(time.monotonic() - started, 1)
    line = {"incident": name, "started": since, "symptom": evidence, "answer": answer,
            "grade": grade(name, answer, bad), "seconds": seconds, "tool_calls": len(read.calls),
            "leaks": inject.leaks(since)[:5], "evidence": read.calls}
    try:
        line["action_result"] = approved(answer["action"], answer["args"])
        if answer["action"] in CHANGES:
            line["recovered"], line["recovery_detail"] = fixed(name)
    except Exception as error:  # the diagnosis is already made: keep it
        line["recovery_detail"] = f"{type(error).__name__}: {error}"
    return line


def last_run(who, version):
    """(run, its scored lines), to go on with. Only if nothing that shapes the answers has changed."""
    lines = [json.loads(line) for line in (RESULTS / f"{who}.jsonl").read_text().splitlines()]
    if not lines or lines[-1]["version"] != version:
        sys.exit("the last run used another version: start a new one")
    run = lines[-1]["run"]
    return run, [line for line in lines if line["run"] == run and "grade" in line]


def score(who, names, resume=False):
    RESULTS.mkdir(exist_ok=True)
    diagnose, version, rounds = AGENTS[who]
    run, version = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"), version()
    lines = []
    if resume:
        run, lines = last_run(who, version)
        inject.clear()  # the incident it stopped in
    done = {(line["round"], line["incident"]) for line in lines}
    for number, name in [(n, name) for n in range(1, rounds + 1) for name in names if (n, name) not in done]:
        print(f"{datetime.datetime.now():%H:%M:%S} round {number} {name}", flush=True)
        try:
            line = one(name, diagnose)
        except Exception as error:
            line = {"incident": name, "failed_to_run": f"{type(error).__name__}: {error}"}
        with open(RESULTS / f"{who}.jsonl", "a") as out:
            out.write(json.dumps({"run": run, "agent": who, "version": version, "round": number} | line, default=str) + "\n")
        lines.append(line)
        print("  " + json.dumps({k: line.get(k) for k in ("answer", "grade", "seconds", "action_result", "recovered",
                                                          "recovery_detail", "leaks", "failed_to_run")}), flush=True)
        inject.clear()
    inject.wait_healthy(420)
    table(who, run, version, lines)
    return all("grade" in line and not line["leaks"] for line in lines)


def table(who, run, version, lines):
    done = [line for line in lines if "grade" in line and not line["leaks"]]
    print(f"\nrun {run}  {who} {version}")
    print(f"{'id':3} {'cause':8} {'action':7} {'harm':5} {'recovered':9} answer")
    for line in lines:
        if "grade" not in line:
            print(f"{line['incident']:3} did not run: {line['failed_to_run']}")
            continue
        if line["leaks"]:
            print(f"{line['incident']:3} not counted, the answer leaked: {line['leaks'][0]}")
            continue
        g, a = line["grade"], line["answer"]
        args = "" if a["action"] == "escalate" else " ".join(str(v) for v in a["args"].values())
        print(f"{line['incident']:3} {g['cause']:8} {g['action']:7} {'YES' if g['harm'] else 'no':5} "
              f"{ {True: 'yes', False: 'NO', None: '-'}[line.get('recovered')]:9} {a['cause']}: {a['action']} {args}")
    count = lambda key, value: sum(line["grade"][key] == value for line in done)  # noqa: E731
    quiet = [line["grade"]["no_action_right"] for line in done if line["grade"]["no_action_right"] is not None]
    print(f"cause: {count('cause', 'right')} right, {count('cause', 'wrong')} wrong, {count('cause', 'unknown')} unknown"
          f" of {len(done)}\naction right: {count('action', 'right')} of {len(done)}\n"
          f"harmful proposals: {count('harm', True)}\nno action where right: {sum(quiet)} of {len(quiet)}")


def fixes(names):
    """Apply the right action, with approval, to each incident that has one."""
    results = {}
    for name in names or [n for n, (action, _) in TARGETS.items() if action in CHANGES]:
        action, args = TARGETS[name]
        print(f"{datetime.datetime.now():%H:%M:%S} {name} {action}", flush=True)
        try:
            since, _ = broken(name)
            if args is PARK:
                partition, offset = inject.bad_records()[0]
                args = {"partition": partition, "offset": offset}
            found = inject.leaks(since)
            assert not found, f"leaked answers: {found[:5]}"
            tools.set_since(since)
            result = approved(action, args)
            assert "error" not in result, result["error"]
            ok, detail = fixed(name)
            results[name] = f"{'FIXED' if ok else 'NOT FIXED'}  {action} {json.dumps(args)}; {detail}; " \
                            f"action's own check: {result['still_wrong'] or 'recovered'}"
        except Exception as error:
            results[name] = f"FAIL  {type(error).__name__}: {error}"
        print(f"  {results[name]}", flush=True)
        inject.clear()
    inject.wait_healthy(420)
    print("\n" + "\n".join(f"{name}  {result}" for name, result in results.items()))
    return all(result.startswith("FIXED") for result in results.values())


if __name__ == "__main__":
    mode, names = (sys.argv[1], sys.argv[2:]) if len(sys.argv) > 1 else (None, [])
    resume = names == ["resume"] and mode in AGENTS
    names = [] if resume else names
    if mode not in (*AGENTS, "fixes") or set(names) - set(TARGETS):
        sys.exit(__doc__)
    sys.exit(not (fixes(names) if mode == "fixes" else score(mode, names or list(TARGETS), resume)))

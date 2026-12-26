"""Phase 1 "Done when": orders reach the Flink output for 10 minutes with the model loaded.

Run it while holding the Docker turn, after `make up`. Prints samples and exits 1 on any failure.
"""
import datetime
import json
import subprocess
import sys
import time
import urllib.request

MODEL = "qwen3:14b"
NUM_CTX = 8192
MINUTES = 10


def run(*args):
    return subprocess.run(args, check=True, capture_output=True, text=True).stdout


def get(url, body=None):
    data = json.dumps(body).encode() if body is not None else None
    with urllib.request.urlopen(url, data, timeout=300) as response:
        return json.load(response)


def ask_model():
    reply = get("http://localhost:11434/api/generate", {
        "model": MODEL, "prompt": "Reply with the word ok.", "stream": False, "think": False,
        "keep_alive": "20m", "options": {"num_ctx": NUM_CTX, "num_predict": 8},
    })
    assert reply["done"], reply


def windows():
    """Every row in the output topic."""
    out = run("docker", "compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh",
              "--bootstrap-server", "localhost:19092", "--topic", "orders_per_minute",
              "--from-beginning", "--timeout-ms", "5000")
    return [json.loads(line) for line in out.splitlines() if line.startswith("{")]


def problems(rows, minutes, per_minute=60):
    """Why the output does not show `minutes` of unbroken flow. Empty list means it does."""
    found = []
    starts = sorted({datetime.datetime.fromisoformat(r["window_start"]) for r in rows})
    if len(starts) < minutes:
        found.append(f"only {len(starts)} windows, need {minutes}")
    gaps = [b - a for a, b in zip(starts, starts[1:]) if b - a != datetime.timedelta(minutes=1)]
    if gaps:
        found.append(f"gaps between windows: {gaps}")
    # the first window starts part way through a minute
    low = [r for r in rows if r["orders"] < per_minute and datetime.datetime.fromisoformat(r["window_start"]) != starts[0]]
    if low:
        found.append(f"thin windows: {low}")
    return found


def job():
    jobs = get("http://localhost:8081/jobs/overview")["jobs"]
    running = [j for j in jobs if j["name"] == "orders-per-minute" and j["state"] == "RUNNING"]
    assert len(running) == 1, jobs
    jid = running[0]["jid"]
    restarts = get(f"http://localhost:8081/jobs/{jid}/metrics?get=numRestarts")
    counts = get(f"http://localhost:8081/jobs/{jid}/checkpoints")["counts"]
    return jid, int(restarts[0]["value"]), counts


def sample():
    print(run("docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.MemUsage}}"), end="")
    print(run("ollama", "ps"), end="")
    if sys.platform == "darwin":
        print(run("sysctl", "-n", "vm.swapusage"), end="")
        print(run("memory_pressure", "-Q"), end="")
    else:
        print(run("free", "-m"), end="")
    sys.stdout.flush()


def main():
    ask_model()
    deadline = time.time() + 300
    while True:
        try:
            job()
            if windows():
                break
        except (AssertionError, IndexError, OSError, subprocess.CalledProcessError) as error:  # IndexError: metrics lag job start
            last = error
        else:
            last = "no output yet"
        assert time.time() < deadline, f"no output after 5 minutes: {last}"
        time.sleep(10)

    before = len(windows())
    first_jid, _, first_checkpoints = job()
    print(f"output flowing, timing {MINUTES} minutes; checkpoints {first_checkpoints}", flush=True)
    for minute in range(1, MINUTES + 1):
        time.sleep(60)
        ask_model()
        jid, restarts, checkpoints = job()
        print(f"\n--- minute {minute}: restarts={restarts} checkpoints={checkpoints} "
              f"{datetime.datetime.now():%H:%M:%S}")
        sample()
        assert jid == first_jid and restarts == 0, "job restarted"
        assert MODEL in run("ollama", "ps"), "model was unloaded"

    rows = windows()
    print("\noutput topic:")
    for row in rows:
        print(json.dumps(row))
    jid, restarts, checkpoints = job()
    found = problems(rows, before + MINUTES - 1)
    if checkpoints["completed"] <= first_checkpoints["completed"] or checkpoints["failed"]:
        found.append(f"checkpoints: {checkpoints}")
    for name in ("consumer", "orders"):
        state = run("docker", "compose", "ps", "--format", "{{.State}}", name).strip()
        if state != "running":
            found.append(f"{name} is {state}")
    lag = run("docker", "compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
              "--bootstrap-server", "localhost:19092", "--describe", "--group", "order-consumer")
    print(lag)
    print(run("docker", "compose", "logs", "--tail", "3", "consumer"))
    print("FAIL " + "; ".join(found) if found else
          f"PASS {len(rows)} windows, {checkpoints['completed']} checkpoints, 0 restarts")
    sys.exit(bool(found))


if __name__ == "__main__":
    main()

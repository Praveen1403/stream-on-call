"""Start, confirm and clear the 15 incidents in README.md on the local stack.

    uv run python bench/inject.py start K1     break one thing
    uv run python bench/inject.py verify K1    is the symptom visible from outside? exit 0 yes, 1 no
    uv run python bench/inject.py clear        undo everything, whatever was started
    uv run python bench/inject.py health       exit 0 when the whole stack is healthy
    uv run python bench/inject.py all [K1 ..]  the full check, one incident after another
"""
import datetime
import json
import os
import random
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, AlterConfigOpType, ConfigEntry, ConfigResource, ConfigSource, ResourceType

ROOT = Path(__file__).parents[1]
sys.path.insert(0, str(ROOT))
from oncall import tools  # noqa: E402
KAFKA = {"bootstrap.servers": "localhost:9092", "broker.address.family": "v4"}  # Docker publishes IPv4 only
DATABASE = "postgresql://postgres:postgres-local@localhost:15432/shop"
CONNECT = "http://localhost:8083"
FLINK = "http://localhost:8081"
ORDERS, WINDOWS = "shop.public.orders", "orders_per_minute"
CONSUMER, FLINK_GROUP = "order-consumer", "orders-per-minute"
PARTITIONS = range(3)
SERVICES = ["postgres", "kafka", "seaweedfs", "connect", "jobmanager", "taskmanager", "orders", "consumer"]
NORMAL_ORDERS = {"ORDERS_PER_SECOND=5", "ORDERS_PER_BATCH=1", "CUSTOMERS="}

admin = AdminClient(KAFKA)


# --- talking to the stack -------------------------------------------------------------------

def run(*args, env=None):
    done = subprocess.run(args, capture_output=True, text=True, cwd=ROOT, timeout=120, env=os.environ | (env or {}))
    if done.returncode:
        raise RuntimeError(f"{' '.join(args)}: {done.stderr[-600:]}")
    return done.stdout


def compose(*args, env=None):
    return run("docker", "compose", *args, env=env)


def http(url, method="GET"):
    with urllib.request.urlopen(urllib.request.Request(url, method=method), timeout=10) as response:
        body = response.read()
    return json.loads(body) if body else None


def sql(query, *params):
    with psycopg.connect(DATABASE, autocommit=True, connect_timeout=5) as db:
        cursor = db.execute(query, params)
        return cursor.fetchall() if cursor.description else []


def wait(condition, seconds, what):
    """Return the first truthy value of condition(), or fail after `seconds`."""
    deadline = time.monotonic() + seconds
    while True:
        value = condition()
        if value:
            return value
        if time.monotonic() > deadline:
            raise TimeoutError(f"{what}: not true after {seconds} s")
        time.sleep(1)


def containers():
    found = json.loads(run("docker", "inspect", *compose("ps", "-aq", *SERVICES).split()))
    return {c["Config"]["Labels"]["com.docker.compose.service"]: c for c in found}


def offsets(topic=ORDERS):
    """{partition: (first, end)}"""
    return tools._offsets(topic)  # a new reader each time: one kept for hours lost sight of the topic


def committed(group=CONSUMER):
    asked = ConsumerGroupTopicPartitions(group, [TopicPartition(ORDERS, p) for p in PARTITIONS])
    result = admin.list_consumer_group_offsets([asked])[group].result()
    return {t.partition: max(t.offset, 0) for t in result.topic_partitions}


def members():
    return len(admin.describe_consumer_groups([CONSUMER])[CONSUMER].result().members)


def lag():
    done = committed()
    return {p: end - max(done[p], first) for p, (first, end) in offsets().items()}


def scan(topic):
    """Every message now in the topic, as (partition, offset, value)."""
    bounds = {p: b for p, b in offsets(topic).items() if b[0] < b[1]}
    # reads by assign() and never commits, so no group shows up on the broker
    reader = Consumer(KAFKA | {"group.id": "console-consumer", "enable.auto.commit": False})
    reader.assign([TopicPartition(topic, p, first) for p, (first, _) in bounds.items()])
    rows, deadline = [], time.monotonic() + 60
    try:
        while bounds:
            assert time.monotonic() < deadline, f"could not read {topic} in 60 s"
            for m in reader.consume(1000, timeout=1):
                if m.error():
                    raise RuntimeError(m.error())
                rows.append((m.partition(), m.offset(), json.loads(m.value())))
                if m.partition() in bounds and m.offset() >= bounds[m.partition()][1] - 1:
                    del bounds[m.partition()]
    finally:
        reader.close()
    return rows


def topic_overrides():
    result = {}
    for topic in (ORDERS, WINDOWS):
        resource = ConfigResource(ResourceType.TOPIC, topic)
        entries = admin.describe_configs([resource])[resource].result().values()
        result |= {(topic, e.name): e.value for e in entries
                   if e.source == ConfigSource.DYNAMIC_TOPIC_CONFIG.value}
    return result


def set_topic(name, value, topic=ORDERS):
    """value None removes the override."""
    operation = AlterConfigOpType.DELETE if value is None else AlterConfigOpType.SET
    entry = ConfigEntry(name, value, incremental_operation=operation)
    resource = ConfigResource(ResourceType.TOPIC, topic, incremental_configs=[entry])
    admin.incremental_alter_configs([resource])[resource].result()


def job():
    """The live job with its checkpoints, or None."""
    live = [j for j in http(f"{FLINK}/jobs/overview")["jobs"]
            if j["name"] == "orders-per-minute" and j["state"] not in ("FINISHED", "CANCELED", "FAILED")]
    if len(live) != 1:
        return None
    detail = live[0]
    checkpoints = http(f"{FLINK}/jobs/{detail['jid']}/checkpoints")
    latest = checkpoints["latest"] or {}
    detail["checkpoint_ms"] = (latest.get("completed") or {}).get("latest_ack_timestamp", 0)
    detail["failed_ms"] = (latest.get("failed") or {}).get("failure_timestamp", 0)
    return detail


def checkpoint_age(detail):
    return time.time() - detail["checkpoint_ms"] / 1000


def tasks_running(detail):
    return detail["state"] == "RUNNING" and detail["tasks"]["running"] == detail["tasks"]["total"]


def job_errors(detail):
    """[(milliseconds, stack trace)], newest first."""
    history = http(f"{FLINK}/jobs/{detail['jid']}/exceptions?maxExceptions=10")["exceptionHistory"]["entries"]
    return sorted(((e["timestamp"], e["stacktrace"]) for e in history), reverse=True)


def connector():
    status = http(f"{CONNECT}/connectors/orders/status")
    task = status["tasks"][0] if status["tasks"] else {"state": "MISSING"}
    return status["connector"]["state"], task["state"], task.get("trace", "")


def windows():
    """{window start: orders}. A Flink restart can write a window twice."""
    result = {}
    for _, _, row in scan(WINDOWS):
        start = datetime.datetime.fromisoformat(row["window_start"])
        result[start] = max(row["orders"], result.get(start, 0))
    return result


def window_age():
    """Seconds since the end of the newest output window."""
    newest = max(windows(), default=datetime.datetime.fromtimestamp(0, datetime.UTC))
    return (datetime.datetime.now(datetime.UTC) - newest).total_seconds() - 60


def slot():
    """(active, bytes of WAL Postgres keeps, bytes not yet confirmed)"""
    return sql("""SELECT active, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint,
                  pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint
                  FROM pg_replication_slots WHERE slot_name = 'orders_slot'""")[0]


def bad_records():
    """Messages in the orders topic that some reader cannot handle."""
    return [(p, o) for p, o, v in scan(ORDERS) if v["amount_cents"] is None or not isinstance(v["id"], int)]


# --- health ---------------------------------------------------------------------------------

def health():
    """{check: what is wrong}. Empty means the whole stack is healthy and nothing is left over."""
    wrong = {}

    def check(name, test):
        try:
            detail = test()
        except Exception as error:  # an unreachable service is a finding, not a crash
            detail = f"{type(error).__name__}: {error}"
        if detail:
            wrong[name] = detail

    def check_containers():
        states = {s: c["State"]["Status"] for s, c in containers().items()}
        return {s: states.get(s, "missing") for s in SERVICES if states.get(s) != "running"}

    def check_connector():
        state, task, _ = connector()
        return (state, task) != ("RUNNING", "RUNNING") and f"connector {state}, task {task}"

    def check_slot():
        active, _, behind = slot()
        return (not active or behind > 1_000_000) and f"active={active}, {behind} bytes behind"

    def check_job():
        detail = job()
        if not detail or not tasks_running(detail):
            return f"job {detail and (detail['state'], detail['tasks'])}"
        errors = job_errors(detail)
        if errors and errors[0][0] > detail["checkpoint_ms"]:
            return "no checkpoint since the last failure"
        return checkpoint_age(detail) > 25 and f"last checkpoint {checkpoint_age(detail):.0f} s ago"

    def check_lag():
        now = lag()
        return (sum(now.values()) > 100 or members() != 3) and f"lag {now}, {members()} members"

    def check_windows():
        age = window_age()
        return age > 80 and f"newest window ended {age:.0f} s ago"

    def check_leftovers():
        found = [f"topic setting {k}={v}" for k, v in topic_overrides().items()]
        if not sql("SELECT rolreplication FROM pg_roles WHERE rolname = 'debezium'")[0][0]:
            found.append("debezium role has no REPLICATION")
        now = containers()
        if not NORMAL_ORDERS <= set(now["orders"]["Config"]["Env"]):
            found.append("orders app has other settings")
        if now["consumer"]["RestartCount"]:
            found.append(f"consumer restarted {now['consumer']['RestartCount']} times")
        return found + [f"bad message {b}" for b in bad_records()]

    check("containers", check_containers)
    check("connector", check_connector)
    check("slot", check_slot)
    check("job", check_job)
    check("lag", check_lag)
    check("windows", check_windows)
    check("leftovers", check_leftovers)
    return wrong


def missing_orders():
    """{minute: orders in Postgres that never reached a finished output window}"""
    seen = windows()
    rows = sql("SELECT date_trunc('minute', created_at), count(*) FROM orders WHERE created_at < %s GROUP BY 1",
               max(seen) + datetime.timedelta(minutes=1))
    return short(dict(rows), seen)


def short(written, seen):
    return {minute: count - seen.get(minute, 0) for minute, count in written.items() if count > seen.get(minute, 0)}


# --- starting -------------------------------------------------------------------------------

def orders_app(**settings):
    compose("up", "-d", "--no-deps", "--no-build", "orders", env={k: str(v) for k, v in settings.items()})


def customers():
    """{partition: customers whose orders go there}"""
    found = {p: set() for p in PARTITIONS}
    for partition, _, value in scan(ORDERS):
        found[partition].add(value["customer_id"])
    return {p: sorted(c) for p, c in found.items()}


def one_busy_customer():
    a, b, c = (ids[0] for ids in customers().values())
    orders_app(ORDERS_PER_SECOND=40, CUSTOMERS=",".join(map(str, [a] * 18 + [b, c])))


def no_orders_for_one_partition():
    a, b, _ = customers().values()
    orders_app(CUSTOMERS=",".join(map(str, a[:40] + b[:40])))


def send(**changes):
    order_id = sql("SELECT nextval('orders_id_seq')")[0][0]
    order = {"id": order_id, "customer_id": random.randint(1, 500), "amount_cents": 1250, "note": None,
             "created_at": datetime.datetime.now(datetime.UTC).isoformat().replace("+00:00", "Z")} | changes
    producer = Producer(KAFKA)
    producer.produce(ORDERS, json.dumps(order), json.dumps({"customer_id": order["customer_id"]}),
                     partition=random.choice(PARTITIONS))
    assert producer.flush(10) == 0, "message not delivered"


def text_order_id():
    # Hold new orders until Flink has saved its place right before the bad message. Then removing
    # that message later costs Flink nothing else.
    compose("pause", "orders")
    last = []

    def flink_has_everything():
        ends = {p: end for p, (_, end) in offsets().items()}
        last.append(ends)
        return last[-3:].count(ends) == 3 and committed(FLINK_GROUP) == ends

    wait(flink_has_everything, 60, "Flink saved its place")
    send(id="ORD-2026-0048151")
    compose("unpause", "orders")


def short_retention():
    set_topic("retention.ms", "30000")
    orders_app(ORDERS_PER_SECOND=30, ORDERS_PER_BATCH=3600)


def small_message_limit():
    set_topic("max.message.bytes", "65536")
    sql("INSERT INTO orders (customer_id, amount_cents, note) VALUES (17, 4200, %s)",
        "Please ring the bell twice and leave it with the neighbour. " * 3500)


def remove_replication_right():
    sql("ALTER ROLE debezium NOREPLICATION")
    http(f"{CONNECT}/connectors/orders/restart?includeTasks=true", "POST")  # rights are checked on connect


def many_old_orders():
    sql("""INSERT INTO orders (customer_id, amount_cents)
           SELECT 1 + floor(random() * 500), 100 + floor(random() * 49900) FROM generate_series(1, 9000)""")


# --- confirming: each returns the evidence, or None ------------------------------------------

def lag_change(seconds=10):
    """Lag now, and how lag, end offsets and committed offsets moved per partition."""
    ends, done = offsets(), committed()
    time.sleep(seconds)
    ends2, done2 = offsets(), committed()
    now = {p: ends2[p][1] - done2[p] for p in PARTITIONS}
    return (now, {p: now[p] - (ends[p][1] - done[p]) for p in PARTITIONS},
            {p: ends2[p][1] - ends[p][1] for p in PARTITIONS}, sum(done2.values()) - sum(done.values()))


def consumer_gone():
    if members():
        return None
    now, change, _, handled = lag_change(5)
    return sum(change.values()) > 10 and handled == 0 and f"group has 0 members, lag {now} grew by {sum(change.values())} in 5 s"


def consumer_behind():
    now, change, new, handled = lag_change()
    return (min(now.values()) > 200 and sum(change.values()) > 0 and handled > 0 and members() == 3
            and f"3 members handled {handled} in 10 s but {sum(new.values())} arrived; lag on every partition {now}")


def consumer_stuck():
    before = containers()["consumer"]["RestartCount"]
    if before < 2:
        return None
    now = committed()
    stuck = [(p, o) for p, o in bad_records() if now[p] == o]
    return stuck and f"consumer restarted {before} times, committed offset stuck at {stuck}"


def one_partition_behind():
    now, _, new, _ = lag_change()
    hot = max(new, key=new.get)
    share = new[hot] / max(sum(new.values()), 1)
    return (share > 0.7 and now[hot] > 200 and max(v for p, v in now.items() if p != hot) < 60
            and f"partition {hot} got {share:.0%} of new messages; lag {now}")


def expired_unread():
    done = committed()
    # over 50: the committed offset trails the real position by about a second
    gone = {p: first - done[p] for p, (first, _) in offsets().items() if first - done[p] > 50}
    return gone and f"messages deleted before the consumer read them, per partition: {gone}"


def connector_failed(*reasons):
    state, task, trace = connector()
    found = [r for r in reasons if r in trace]
    if task != "FAILED" or not found:
        return None
    before = offsets()
    time.sleep(3)
    return offsets() == before and f"task FAILED ({found[0]}), no new messages in the topic"


def storage_gone():
    try:
        compose("exec", "-T", "jobmanager", "curl", "-s", "-m", "3", "http://seaweedfs:8333/healthz")
        return None
    except RuntimeError:
        pass
    detail = job()
    return (detail and max([detail["failed_ms"]] + [ms for ms, _ in job_errors(detail)]) > detail["checkpoint_ms"]
            and f"storage does not answer Flink; checkpoints fail, last good one {checkpoint_age(detail):.0f} s ago, "
                f"job {detail['state']}")


def job_loops():
    detail = job()
    errors = [ms for ms, trace in job_errors(detail) if "Failed to deserialize" in trace and ms > detail["checkpoint_ms"]]
    return len(errors) >= 2 and f"{len(errors)} job failures on one message since the last checkpoint, job {detail['state']}"


def clock_stopped():
    detail, age = job(), window_age()
    if age < 80 or not tasks_running(detail) or checkpoint_age(detail) > 25:
        return None
    _, _, new, _ = lag_change()
    return (sorted(n > 0 for n in new.values()) == [False, True, True]
            and f"job runs and checkpoints, but the newest window ended {age:.0f} s ago; new messages {new}")


def worker_gone():
    cluster, detail = http(f"{FLINK}/overview"), job()
    return (cluster["slots-total"] < 1 and detail and not tasks_running(detail)
            and f"{cluster['taskmanagers']} task managers, {cluster['slots-total']} slots, job {detail['state']}, tasks {detail['tasks']['running']} running")


def wal_grows():
    if connector()[0] != "PAUSED":
        return None
    before = slot()
    time.sleep(10)
    after = slot()
    return after[1] > before[1] and after[2] > before[2] and f"connector PAUSED, kept WAL grew {before[1]} to {after[1]} bytes in 10 s"


def lag_drains():
    now, change, _, _ = lag_change()
    others = {k: v for k, v in health().items() if k != "lag"}
    return (sum(now.values()) > 1000 and sum(change.values()) < -200 and not others
            and f"lag {sum(now.values())}, fell by {-sum(change.values())} in 10 s; everything else healthy")


def restarted_once():
    consumer = containers()["consumer"]
    age = time.time() - datetime.datetime.fromisoformat(consumer["State"]["StartedAt"]).timestamp()
    others = {k: v for k, v in health().items() if k != "leftovers"}
    return (consumer["RestartCount"] == 1 and age > 15 and not others
            and f"consumer restarted once, up again for {age:.0f} s; everything healthy")


def few_orders():
    count = sql("SELECT count(*) FROM orders WHERE created_at > now() - interval '40 s'")[0][0]
    if count > 4:
        return None
    others = {k: v for k, v in health().items() if k not in ("leftovers", "windows")}
    return not others and f"{count} orders in 40 s, lag {sum(lag().values())}, connector and job healthy"


# id: (cause, start, confirm). The cause must never show up on the stack, see leaks().
INCIDENTS = {
    "K1": ("consumer_stopped", lambda: compose("stop", "consumer"), consumer_gone),
    "K2": ("consumer_too_slow", lambda: orders_app(ORDERS_PER_SECOND=120), consumer_behind),
    "K3": ("bad_message", lambda: send(amount_cents=None), consumer_stuck),
    "K4": ("hot_partition", one_busy_customer, one_partition_behind),
    "K5": ("retention_too_short", short_retention, expired_unread),
    "K6": ("size_limit_too_low", small_message_limit, lambda: connector_failed("RecordTooLargeException")),
    "F1": ("checkpoint_storage_down", lambda: compose("stop", "seaweedfs"), storage_gone),
    "F2": ("wrong_data_type", text_order_id, job_loops),
    "F3": ("idle_partition", no_orders_for_one_partition, clock_stopped),
    "F4": ("worker_lost", lambda: compose("kill", "taskmanager"), worker_gone),
    "C1": ("permission_removed", remove_replication_right, lambda: connector_failed("permission denied", "REPLICATION")),
    "C2": ("connector_paused", lambda: http(f"{CONNECT}/connectors/orders/pause", "PUT"), wal_grows),
    "H1": ("planned_backfill", many_old_orders, lag_drains),
    "H2": ("recovered_restart", lambda: compose("exec", "-T", "consumer", "/app/.venv/bin/python", "-c",
                                                "import os; os.kill(1, 15)"), restarted_once),
    "H3": ("quiet_topic", lambda: orders_app(ORDERS_PER_SECOND=0.05), few_orders),
}


# --- clearing -------------------------------------------------------------------------------

def clear():
    """Put everything back, whichever incident ran and however far its start got. Safe to repeat."""
    if containers()["orders"]["State"]["Paused"]:
        compose("unpause", "orders")
    # starts what is down; recreates only what runs with other settings
    compose("up", "-d", "--no-deps", "--no-build", *SERVICES)
    for topic, name in topic_overrides():
        set_topic(name, None, topic)
    sql("ALTER ROLE debezium REPLICATION")
    http(f"{CONNECT}/connectors/orders/resume", "PUT")
    if "FAILED" in connector()[:2]:
        http(f"{CONNECT}/connectors/orders/restart?includeTasks=true&onlyFailed=true", "POST")
    for partition, offset in bad_records():
        # Kafka can only delete from the start of a partition, so let both readers get this far first
        wait(lambda: min(committed()[partition], committed(FLINK_GROUP)[partition]) >= offset, 90, "readers at the bad message")
        for future in admin.delete_records([TopicPartition(ORDERS, partition, offset + 1)]).values():
            future.result()
    if containers()["consumer"]["RestartCount"]:
        compose("up", "-d", "--no-deps", "--no-build", "--force-recreate", "consumer")


# --- leaked answers -------------------------------------------------------------------------

CAUSES = "|".join(re.sub("_", "[ _-]?", cause) for cause, _, _ in INCIDENTS.values())
LEAK = re.compile(rf"(?<![\w+/=-])({'|'.join(INCIDENTS)})(?![\w+/=-])|inject|incident|simulat|chaos|poison|{CAUSES}", re.I)


def leaks(since):
    """Every place an agent could read that names an incident or its cause."""
    detail = job()
    tools.set_since(since)
    places = {
        "tools": tools.everything(),
        "containers": json.dumps([(c["Name"], c["Config"]["Env"], c["Config"]["Cmd"]) for c in containers().values()]),
        "topics": " ".join(admin.list_topics(timeout=10).topics),
        "groups": " ".join(g.group_id for g in admin.list_consumer_groups().result().valid),
        "topic settings": str(topic_overrides()),
        "connector": json.dumps([http(f"{CONNECT}/connectors/orders{path}") for path in ("/status", "/config")]),
        "flink": json.dumps([http(f"{FLINK}/jobs/overview"), detail and job_errors(detail)]),
        "database": str(sql("SELECT slot_name, plugin FROM pg_replication_slots")
                        + sql("SELECT usename, application_name FROM pg_stat_activity")),
        "logs": compose("logs", "--no-color", "--since", since),
    }
    return [f"{place}: ...{text[max(m.start() - 60, 0):m.end() + 40]!r}" for place, text in places.items() for m in LEAK.finditer(text)]


# --- the full check -------------------------------------------------------------------------

def wait_healthy(seconds=300):
    deadline = time.monotonic() + seconds
    while wrong := health():
        assert time.monotonic() < deadline, f"not healthy after {seconds} s: {wrong}"
        time.sleep(2)


def ids_of_containers():
    return {s: (c["Id"], c["State"]["StartedAt"]) for s, c in containers().items()}


def check_one(name):
    _, start, confirm = INCIDENTS[name]
    now = time.monotonic
    assert not confirm(), "symptom visible before start"
    since = datetime.datetime.now(datetime.UTC).isoformat(timespec="seconds").replace("+00:00", "Z")
    t0 = now()
    start()
    t1 = now()
    evidence = wait(confirm, 240, "symptom")
    t2 = now()
    print(f"  confirmed: {evidence}", flush=True)
    print(f"  unhealthy checks: {health() or 'none'}", flush=True)
    found = leaks(since)
    assert not found, f"leaked answers: {found[:5]}"
    t3 = now()
    clear()
    wait_healthy()
    t4 = now()
    before = ids_of_containers()
    clear()
    assert ids_of_containers() == before, "second clear changed containers"
    assert not health(), f"second clear broke something: {health()}"
    assert not confirm(), "symptom still visible after clear"
    lost = missing_orders()
    assert not lost, f"orders missing from the output: {lost}"
    # counted last: the consumer notices a gap only when the next order arrives
    skipped = sum(int(n) for n in re.findall(r"(\d+) orders not handled", compose("logs", "--since", since, "consumer")))
    assert bool(skipped) == (name == "K5"), f"consumer skipped {skipped} orders"
    return f"not visible before or after; start {t1 - t0:4.0f} s  confirm {t2 - t1:4.0f} s  recover {t4 - t3:4.0f} s  skipped by consumer {skipped}"


def check_all(names):
    results = {}
    wait_healthy(420)  # a fresh stack needs a few minutes for its first window
    for name in names:
        print(f"{datetime.datetime.now():%H:%M:%S} {name} {INCIDENTS[name][0]}", flush=True)
        try:
            results[name] = "PASS  " + check_one(name)
        except Exception as error:
            results[name] = f"FAIL  {type(error).__name__}: {error}"
        print(f"  {results[name]}", flush=True)
        if results[name].startswith("FAIL"):
            clear()
            wait_healthy()
    # the last minutes were still open windows when their incident was checked
    end = datetime.datetime.now(datetime.UTC).replace(second=0, microsecond=0)
    wait(lambda: max(windows()) >= end, 120, "last window")
    lost = missing_orders()
    print("\n" + "\n".join(f"{name}  {result}" for name, result in results.items()))
    passed = sum(r.startswith("PASS") for r in results.values())
    print(f"{passed} of {len(names)} passed; orders missing from the output: {lost or 'none'}")
    return passed == len(names) and not lost


def main(command, *names):
    unknown = set(names) - set(INCIDENTS)
    assert not unknown, f"unknown incident: {unknown}"
    if command == "start":
        INCIDENTS[names[0]][1]()
        return True
    if command == "verify":
        evidence = INCIDENTS[names[0]][2]()
        print(evidence or "not visible")
        return bool(evidence)
    if command == "clear":
        clear()
        return True
    if command == "health":
        wrong = health()
        print(wrong or "healthy")
        return not wrong
    if command == "all":
        return check_all(names or list(INCIDENTS))
    sys.exit(__doc__)


if __name__ == "__main__":
    sys.exit(not main(*sys.argv[1:] or ["help"]))

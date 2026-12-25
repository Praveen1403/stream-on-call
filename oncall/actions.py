"""The six allowed actions. The only code besides bench/ that may change the cluster.

execute() runs nothing without a token from approve(). A token works once, and only for the
action and arguments that were approved. The MCP server does not import this file.
"""
import json
import secrets
import subprocess
import time
import urllib.request

from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, Producer, TopicPartition
from confluent_kafka.admin import AlterConfigOpType, ConfigEntry, ConfigResource, NewTopic, ResourceType

from oncall import tools

PARKED = "orders_parked"
RESTARTABLE = ("consumer", "connect", "taskmanager", "seaweedfs")
RANGES = {"retention.ms": (3_600_000, 2_592_000_000), "max.message.bytes": (1_048_588, 10_485_760)}
ARGS = {"restart_service": ("service",), "park_message": ("partition", "offset"),
        "set_topic_config": ("topic", "name", "value"), "resume_connector": ("connector",),
        "escalate": ("reason",), "no_action": ()}

_approved = {}


class Refused(Exception):
    pass


def check(action, args):
    """The action and arguments as one comparable string, or Refused."""
    def need(ok, what):
        if not ok:
            raise Refused(f"{action}: {what}")

    def whole(value, low, high):
        return type(value) is int and low <= value <= high

    need(action in ARGS, "not an allowed action")
    need(isinstance(args, dict) and set(args) == set(ARGS[action]), f"takes exactly {ARGS[action]}")
    if action == "restart_service":
        need(args["service"] in RESTARTABLE, f"service must be one of {RESTARTABLE}")
    elif action == "park_message":
        need(whole(args["partition"], 0, 2) and whole(args["offset"], 0, 2**62), "bad partition or offset")
    elif action == "set_topic_config":
        need(args["topic"] in (tools.ORDERS, "orders_per_minute"), "not one of this project's topics")
        need(args["name"] in RANGES, f"name must be one of {tuple(RANGES)}")
        need(whole(args["value"], *RANGES[args["name"]]), f"value must be within {RANGES[args['name']]}")
    elif action == "resume_connector":
        need(args["connector"] == tools.CONNECTOR, "not this project's connector")
    elif action == "escalate":
        need(isinstance(args["reason"], str) and len(args["reason"]) <= 500, "reason must be a short text")
    return json.dumps([action, args], sort_keys=True)


def describe(action, args):
    """What the person is asked to approve."""
    check(action, args)
    extra = {"park_message": f" (stops the consumer, copies the message to {PARKED}, moves the group past it, "
                             "starts the consumer)",
             "set_topic_config": " (also restarts the connector's task if it has failed)"}
    return f"{action} {json.dumps(args)}{extra.get(action, '')}"


def approve(action, args, answer):
    """A single-use token for this exact proposal, only if the person's answer is True."""
    key = check(action, args)
    if answer is not True:
        raise Refused("not approved")
    token = secrets.token_hex(16)
    _approved[token] = key
    return token


def execute(action, args, approval=None):
    key = check(action, args)
    if not isinstance(approval, str) or _approved.pop(approval, None) != key:
        raise Refused("no valid approval for this action")
    if action in ("escalate", "no_action"):
        return {"changed": False}
    RUN[action](**args)
    return {"changed": True, "still_wrong": wait_recovered()}


def _compose(*args):
    subprocess.run(["docker", "compose", *args], cwd=tools.ROOT, check=True, capture_output=True, timeout=120)


def _connect(method, path):
    request = urllib.request.Request(f"{tools.CONNECT}/connectors/{tools.CONNECTOR}{path}", method=method)
    urllib.request.urlopen(request, timeout=10).close()


def restart_service(service):
    _compose("restart", service)


def resume_connector(connector):
    _connect("PUT", "/resume")


def set_topic_config(topic, name, value):
    entry = ConfigEntry(name, str(value), incremental_operation=AlterConfigOpType.SET)
    resource = ConfigResource(ResourceType.TOPIC, topic, incremental_configs=[entry])
    tools._admin().incremental_alter_configs([resource])[resource].result(10)
    # a task that failed on the old limit stays failed until it is restarted
    if any(t["state"] == "FAILED" for t in tools.connector_status().get("tasks", [])):
        _connect("POST", "/restart?includeTasks=true&onlyFailed=true")


def park_message(partition, offset):
    """Skip one unreadable message without deleting it: keep a copy, then move the group past it."""
    _compose("stop", "consumer")
    try:
        admin = tools._admin()
        deadline = time.monotonic() + 60
        while (now := tools.consumer_lag()).get("members") != 0:  # offsets move only in an empty group
            if time.monotonic() > deadline:
                raise Refused("the consumer group did not empty")
            time.sleep(1)
        if now["partitions"][str(partition)]["committed"] != offset:
            raise Refused("that is not the next message the consumer has to read")
        reader = Consumer(tools.KAFKA | {"group.id": "console-consumer", "enable.auto.commit": False})
        reader.assign([TopicPartition(tools.ORDERS, partition, offset)])
        message = reader.poll(15)
        reader.close()
        if message is None or message.error() or message.offset() != offset:
            raise Refused("could not read that message")
        if PARKED not in admin.list_topics(timeout=10).topics:
            admin.create_topics([NewTopic(PARKED, 1, 1)])[PARKED].result(15)
        producer = Producer(tools.KAFKA)
        producer.produce(PARKED, message.value(), message.key(),
                         headers={"source": f"{tools.ORDERS}/{partition}/{offset}"})
        if producer.flush(15):
            raise Refused("could not store the copy")
        moved = ConsumerGroupTopicPartitions(tools.GROUP, [TopicPartition(tools.ORDERS, partition, offset + 1)])
        for done in admin.alter_consumer_group_offsets([moved])[tools.GROUP].result(15).topic_partitions:
            if done.error:
                raise Refused(f"could not move the group: {done.error}")
    finally:
        _compose("restart", "consumer")


RUN = {"restart_service": restart_service, "park_message": park_message,
       "set_topic_config": set_topic_config, "resume_connector": resume_connector}


def not_recovered():
    """What the read tools still show as broken. Empty means recovered."""
    wrong = []
    connector = tools.connector_status()
    if connector.get("state") != "RUNNING" or [t["state"] for t in connector["tasks"]] != ["RUNNING"]:
        wrong.append("connector or its task is not running")
    flink = tools.flink_job_status()
    job, age = flink.get("job"), flink.get("last_checkpoint_age_s")
    if not job or job["state"] != "RUNNING" or job["tasks_running"] != job["tasks_total"] or age is None or age > 30:
        wrong.append("Flink job is not running with fresh checkpoints")
    first = tools.consumer_lag()
    time.sleep(5)
    second = tools.consumer_lag()
    if second.get("members") != 3 or second["total_lag"] > max(100, first.get("total_lag", 0) - 1):
        wrong.append("consumer is missing members or its lag is not falling")
    return wrong


def wait_recovered(seconds=120):
    deadline = time.monotonic() + seconds
    while (wrong := not_recovered()) and time.monotonic() < deadline:
        time.sleep(5)
    return wrong

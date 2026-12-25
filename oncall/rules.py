"""The rules-only baseline: fixed checks on the read tools, no model.

Written by someone who had read the incident list, so it is not a neutral baseline. The
thresholds come from how Kafka, Connect and Flink usually behave.
"""
import re
import time

from oncall import tools

# The fixed list a diagnosis chooses from. "unknown" means "I don't know".
CAUSES = ("consumer_stopped", "consumer_too_slow", "bad_message", "hot_partition", "retention_too_short",
          "size_limit_too_low", "checkpoint_storage_down", "wrong_data_type", "idle_partition", "worker_lost",
          "permission_removed", "connector_paused", "planned_backfill", "recovered_restart", "quiet_topic", "unknown")

SAMPLE_SECONDS = 20
BIG_LAG = 100


def answer(cause, action, why, **args):
    if action == "escalate":
        args = {"reason": why}
    return {"cause": cause, "action": action, "args": args, "why": why}


def diagnose(read=tools, sleep=time.sleep):
    first = read.consumer_lag()
    connector, flink = read.connector_status(), read.flink_job_status()
    config = read.topic_config(tools.ORDERS)
    consumer, storage = read.log_lines("consumer"), read.log_lines("seaweedfs")
    read.replication_slots()  # kept as evidence
    sleep(SAMPLE_SECONDS)
    second = read.consumer_lag()

    # the connector
    if connector.get("state") == "PAUSED":
        return answer("connector_paused", "resume_connector", "the connector is paused", connector=tools.CONNECTOR)
    failed = [t for t in connector.get("tasks", []) if t["state"] == "FAILED"]
    if failed:
        trace = " ".join(failed[0]["untrusted_text"])
        if re.search("RecordTooLarge|MessageSizeTooLarge", trace):
            return answer("size_limit_too_low", "set_topic_config", "the task failed on a message over the size limit",
                          topic=tools.ORDERS, name="max.message.bytes", value=2_097_176)
        if re.search("permission denied|not authori[sz]ed|authorization|REPLICATION", trace, re.I):
            return answer("permission_removed", "escalate", "the task was refused by the database")
        return answer("unknown", "escalate", "the connector task failed for a reason no rule covers")

    # Flink
    errors = " ".join(line for f in flink.get("recent_failures", []) for line in f["untrusted_text"])
    if flink.get("task_managers") == 0:
        return answer("worker_lost", "restart_service", "no task manager is connected", service="taskmanager")
    if storage.get("container") not in (None, "running"):
        return answer("checkpoint_storage_down", "restart_service", "checkpoint storage is not running",
                      service="seaweedfs")
    if re.search("deseriali[sz]|NumberFormatException|ClassCastException", errors):
        return answer("wrong_data_type", "escalate", "the job fails on a value it cannot read")

    # data deleted too early
    if "retention.ms" in config and 0 <= int(config["retention.ms"]["value"]) < 3_600_000:
        return answer("retention_too_short", "set_topic_config", "the topic keeps messages for under an hour",
                      topic=tools.ORDERS, name="retention.ms", value=604_800_000)

    # the consumer
    if "error" in first or "error" in second:
        return answer("unknown", "escalate", "Kafka could not be read")
    before, after = first["partitions"], second["partitions"]
    if consumer.get("restarts", 0) >= 2:
        named = re.findall(r"partition (\d+) offset (\d+)", " ".join(consumer["untrusted_text"]))
        for partition, offset in reversed(named):
            if after.get(partition, {}).get("committed") == int(offset):
                return answer("bad_message", "park_message", "the consumer keeps crashing on one message",
                              partition=int(partition), offset=int(offset))
    if consumer.get("container") != "running" or second["members"] == 0:
        return answer("consumer_stopped", "restart_service", "the group has no running consumer", service="consumer")
    new = {p: after[p]["end"] - before[p]["end"] for p in after}
    arrived = sum(new.values())
    if max(first["total_lag"], second["total_lag"]) > BIG_LAG:
        hot = max(new, key=new.get)
        if arrived >= 20 and new[hot] > 0.6 * arrived and after[hot]["lag"] > 0.6 * second["total_lag"]:
            return answer("hot_partition", "escalate", "one partition gets most messages and holds most lag")
        if second["total_lag"] < 0.95 * first["total_lag"]:
            return answer("planned_backfill", "no_action", "lag is high but falling")
        return answer("consumer_too_slow", "escalate", "all consumers run but lag does not fall")
    if consumer.get("restarts", 0) == 1 and second["members"] == 3:
        return answer("recovered_restart", "no_action", "the consumer restarted once and is working again")

    # time and traffic
    job = flink.get("job")
    healthy = (job is not None and job["state"] == "RUNNING" and flink.get("failures") == 0
               and connector.get("state") == "RUNNING")
    if healthy and (flink.get("watermark_behind_s") or 0) > 45 and min(new.values()) == 0 and max(new.values()) >= 5:
        return answer("idle_partition", "escalate", "one partition gets nothing and the watermark stands still")
    if healthy and arrived < SAMPLE_SECONDS / 2:
        return answer("quiet_topic", "no_action", "hardly any messages arrive and nothing is behind")
    if healthy:
        return answer("unknown", "no_action", "nothing looks wrong")
    return answer("unknown", "escalate", "something is off that no rule covers")

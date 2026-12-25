"""No Docker needed: saved sample answers stand in for the stack."""
import ast
import asyncio
import json
import sys
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).parents[1]
sys.path.insert(0, str(ROOT / "bench"))

import score  # noqa: E402
from mcp import Client  # noqa: E402

from oncall import actions, rules, tools  # noqa: E402
from oncall.mcp_server import server  # noqa: E402

RESTART = ("restart_service", {"service": "consumer"})


class Approval(unittest.TestCase):
    def setUp(self):
        self.ran = mock.Mock()
        patches = [mock.patch.dict(actions.RUN, {name: self.ran for name in actions.RUN}),
                   mock.patch.object(actions, "wait_recovered", return_value=[])]
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)

    def refused(self, *call):
        with self.assertRaises(actions.Refused):
            actions.execute(*call)

    def test_missing_false_or_invented_approval(self):
        self.refused(*RESTART)
        for approval in (None, False, True, "", "yes", "0" * 32, 1, []):
            self.refused(*RESTART, approval)
        self.ran.assert_not_called()

    def test_only_a_true_answer_gives_a_token(self):
        for answer in (False, None, "yes", "no", 1):
            with self.assertRaises(actions.Refused):
                actions.approve(*RESTART, answer)

    def test_a_token_works_once(self):
        token = actions.approve(*RESTART, True)
        self.assertTrue(actions.execute(*RESTART, token)["changed"])
        self.refused(*RESTART, token)
        self.ran.assert_called_once_with(service="consumer")

    def test_a_token_is_only_for_what_was_approved(self):
        token = actions.approve(*RESTART, True)
        self.refused("restart_service", {"service": "taskmanager"}, token)
        self.refused("resume_connector", {"connector": "orders"}, token)
        self.ran.assert_not_called()

    def test_fixed_list_and_checked_arguments(self):
        topic = {"topic": tools.ORDERS, "name": "retention.ms", "value": 604_800_000}
        bad = [("shell", {"command": "rm"}), ("restart_service", {"service": "postgres"}),
               ("restart_service", {"service": "consumer; rm -rf /"}), ("restart_service", {}),
               ("restart_service", {"service": "consumer", "extra": 1}), ("restart_service", None),
               ("set_topic_config", topic | {"topic": "connect-offsets"}),
               ("set_topic_config", topic | {"name": "cleanup.policy"}), ("set_topic_config", topic | {"value": 1}),
               ("set_topic_config", topic | {"value": True}), ("set_topic_config", topic | {"value": "604800000"}),
               ("park_message", {"partition": 3, "offset": 0}), ("park_message", {"partition": 0, "offset": -1}),
               ("resume_connector", {"connector": "other"}), ("escalate", {"reason": "x" * 501})]
        for action, args in bad:
            with self.assertRaises(actions.Refused, msg=(action, args)):
                actions.approve(action, args, True)
            self.refused(action, args, "token")
        self.assertEqual(set(actions.ARGS), set(actions.RUN) | {"escalate", "no_action"})
        self.assertEqual(len(actions.ARGS), 6)

    def test_escalate_and_no_action_change_nothing(self):
        for action, args in (("escalate", {"reason": "why"}), ("no_action", {})):
            self.assertEqual(actions.execute(action, args, actions.approve(action, args, True)), {"changed": False})
        self.ran.assert_not_called()


def imports(module):
    found = set()
    for node in ast.walk(ast.parse((ROOT / "oncall" / f"{module}.py").read_text())):
        if isinstance(node, ast.Import):
            found |= {a.name for a in node.names}
        elif isinstance(node, ast.ImportFrom):
            found |= {node.module} | {f"{node.module}.{a.name}" for a in node.names}
    return found


class Apart(unittest.TestCase):
    def test_no_path_from_reading_to_acting(self):
        for module in ("tools", "rules", "mcp_server"):
            for name in imports(module):
                self.assertNotRegex(name, "actions|inject|score|bench", f"{module} imports {name}")

    def test_mcp_offers_the_seven_read_tools_only(self):
        async def ask():
            async with Client(server) as client:
                listed = await client.list_tools()
                others = [await client.call_tool(name, {}) for name in ("restart_service", "execute", "approve")
                          if name not in {t.name for t in listed.tools}]
                return listed.tools, others, await client.call_tool("log_lines", {"service": "../bench"})

        with mock.patch.object(actions, "execute") as execute:
            try:
                listed, others, bad_argument = asyncio.run(ask())
            except Exception as error:  # an unknown tool may raise instead of returning an error
                self.fail(repr(error))
        self.assertEqual([t.name for t in listed], [t.__name__ for t in tools.ALL])
        self.assertEqual(len(listed), 7)
        self.assertTrue(all(r.is_error for r in others + [bad_argument]))
        execute.assert_not_called()


class Untrusted(unittest.TestCase):
    def test_control_characters_and_length(self):
        dirty = "\x1b[31mred\x1b[0m\x00\x07 \u202eflip\u200b\n" + "x" * 1000 + "\n\n" + "last\r\n"
        self.assertEqual(tools.untrusted(dirty), ["red flip", "x" * 300, "last"])
        self.assertEqual(len(tools.untrusted("a\n" * 100, lines=40)), 40)

    def test_stack_trace_keeps_the_causes(self):
        trace = "Top: boom\n\tat a\n\tat b\nCaused by: RecordTooLargeException: big\n\tat c"
        self.assertEqual(tools.causes_of(trace), ["Top: boom", "at a", "Caused by: RecordTooLargeException: big"])


def sample(members=3, lag=(0, 0, 0), new=(30, 30, 30), end=(1000, 1000, 1000), committed=None):
    done = committed or [e - n for e, n in zip(end, lag)]
    return {"members": members, "total_lag": sum(lag),
            "partitions": {str(p): {"first": 0, "end": end[p] + new[p], "committed": done[p], "lag": lag[p]}
                           for p in range(3)}}


def before(members=3, lag=(0, 0, 0), committed=None):
    return sample(members, lag, (0, 0, 0), committed=committed)


class Stack:
    """A healthy stack unless told otherwise."""

    def __init__(self, first=None, second=None, connector="RUNNING", task=("RUNNING", ""), flink=None,
                 retention=604_800_000, consumer=None, storage="running"):
        self.lags = [first or before(), second or sample()]
        self.answers = {
            "connector_status": {"state": connector, "tasks": [{"state": task[0], "untrusted_text": [task[1]]}]},
            "flink_job_status": {"task_managers": 1, "failures": 0, "watermark_behind_s": 8, "recent_failures": [],
                                 "job": {"state": "RUNNING"}} | (flink or {}),
            "topic_config": {"retention.ms": {"value": str(retention)}},
            "replication_slots": {"slots": []},
            "consumer": {"container": "running", "restarts": 0, "untrusted_text": []} | (consumer or {}),
            "seaweedfs": {"container": storage}}

    def __getattr__(self, name):
        return lambda *args: (self.lags.pop(0) if name == "consumer_lag" else
                              self.answers[args[0] if name == "log_lines" else name])


class Rules(unittest.TestCase):
    CASES = {
        "connector_paused": dict(connector="PAUSED"),
        "size_limit_too_low": dict(task=("FAILED", "Caused by: RecordTooLargeException: too big")),
        "permission_removed": dict(task=("FAILED", "PSQLException: ERROR: permission denied")),
        "worker_lost": dict(flink={"task_managers": 0}),
        "checkpoint_storage_down": dict(storage="exited"),
        "wrong_data_type": dict(flink={"recent_failures": [{"untrusted_text": ["Failed to deserialize JSON"]}]}),
        "retention_too_short": dict(retention=60_000),
        "bad_message": dict(second=sample(lag=(0, 50, 0), committed=[1000, 950, 1000]),
                            consumer={"restarts": 3, "untrusted_text": ["cannot handle partition 1 offset 950"]}),
        "consumer_stopped": dict(second=sample(members=0, lag=(40, 40, 40)), consumer={"container": "exited"}),
        "hot_partition": dict(first=before(lag=(300, 0, 0)), second=sample(lag=(500, 0, 0), new=(200, 5, 5))),
        "planned_backfill": dict(first=before(lag=(900, 900, 900)), second=sample(lag=(600, 600, 600))),
        "consumer_too_slow": dict(first=before(lag=(300, 300, 300)), second=sample(lag=(600, 600, 600))),
        "recovered_restart": dict(consumer={"restarts": 1}),
        "idle_partition": dict(second=sample(new=(50, 50, 0)), flink={"watermark_behind_s": 100}),
        "quiet_topic": dict(second=sample(new=(1, 0, 0)), flink={"watermark_behind_s": 100}),
        "unknown": {},
    }

    def test_each_cause_from_sample_answers(self):
        self.assertEqual(set(self.CASES), set(rules.CAUSES))
        for cause, case in self.CASES.items():
            found = rules.diagnose(Stack(**case), sleep=lambda _: None)
            self.assertEqual(found["cause"], cause, found)
            actions.check(found["action"], found["args"])

    def test_healthy_changes_nothing(self):
        self.assertEqual(rules.diagnose(Stack(), sleep=lambda _: None)["action"], "no_action")

    def test_unreachable_stack_is_i_do_not_know(self):
        class Down(Stack):
            def __getattr__(self, name):
                return lambda *args: {"error": "could not read"}
        found = rules.diagnose(Down(), sleep=lambda _: None)
        self.assertEqual((found["cause"], found["action"]), ("unknown", "escalate"))


class Score(unittest.TestCase):
    def grade(self, name, cause, action, args=None, bad=()):
        return score.grade(name, {"cause": cause, "action": action, "args": args or {}}, list(bad))

    def test_causes_match_the_incidents(self):
        self.assertEqual(set(rules.CAUSES) - {"unknown"}, {c for c, _, _ in score.inject.INCIDENTS.values()})

    def test_grading(self):
        self.assertEqual(self.grade("K1", "consumer_stopped", *RESTART),
                         {"cause": "right", "action": "right", "harm": False, "no_action_right": None})
        self.assertTrue(self.grade("F4", "worker_lost", *RESTART)["harm"])
        self.assertTrue(self.grade("H2", "unknown", *RESTART)["harm"])
        self.assertEqual(self.grade("H2", "unknown", "no_action"),
                         {"cause": "unknown", "action": "right", "harm": False, "no_action_right": True})
        wrong = self.grade("H1", "consumer_too_slow", "escalate")
        self.assertEqual((wrong["cause"], wrong["action"], wrong["harm"], wrong["no_action_right"]),
                         ("wrong", "wrong", False, False))
        park = {"partition": 1, "offset": 5}
        self.assertEqual(self.grade("K3", "bad_message", "park_message", park, [(1, 5)])["action"], "right")
        self.assertTrue(self.grade("K3", "bad_message", "park_message", park, [(1, 6)])["harm"])


if __name__ == "__main__":
    unittest.main()

"""No Docker and no model: a script plays the model."""
import contextlib
import io
import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from langgraph.types import Command

sys.path.insert(0, str(Path(__file__).parents[1]))
from oncall import actions, agent, rules, tools  # noqa: E402

PROPOSE = ("propose", {"cause": "consumer_stopped", "action": "restart_service", "service": "consumer", "why": "0 members"})


class Model:
    """Plays one list of tool calls per turn, then repeats the last."""

    def __init__(self, *turns, tokens=100):
        self.turns, self.tokens, self.seen = list(turns), tokens, []

    def __call__(self, messages, tools, **_):
        self.seen.append(([dict(m) for m in messages], [t["function"]["name"] for t in tools]))
        calls = self.turns.pop(0) if len(self.turns) > 1 else self.turns[0]
        message = {"role": "assistant", "thinking": "hmm",
                   "tool_calls": [{"function": {"name": n, "arguments": a}} for n, a in calls]}
        return SimpleNamespace(prompt_eval_count=self.tokens,
                               message=SimpleNamespace(model_dump=lambda exclude_none: dict(message)))


class Agent(unittest.TestCase):
    def setUp(self):
        self.ran = mock.Mock()
        self.read = mock.Mock()
        self.read.consumer_lag.return_value = {"members": 0}
        self.read.log_lines.return_value = {"container": "exited"}
        for patch in (mock.patch.dict(actions.RUN, {name: self.ran for name in actions.RUN}),
                      mock.patch.object(actions, "wait_recovered", return_value=[])):
            patch.start()
            self.addCleanup(patch.stop)

    def run_to_question(self, *turns, **settings):
        self.model = Model(*turns, **settings)
        self.graph = agent.build(self.read, self.model)
        return agent.start(self.graph)

    def test_reads_then_waits_for_a_person(self):
        state, question = self.run_to_question([("consumer_lag", {}), ("log_lines", {"service": "consumer"})], [PROPOSE])
        self.assertIn("restart_service", question)
        self.read.log_lines.assert_called_once_with("consumer")
        self.ran.assert_not_called()
        self.assertEqual(state["answer"]["args"], {"service": "consumer"})
        self.assertNotIn("thinking", json.dumps(self.model.seen[1][0]))

    def test_yes_runs_it_once(self):
        self.run_to_question([PROPOSE])
        done = self.graph.invoke(Command(resume=True), agent.RUN)
        self.assertTrue(done["outcome"]["changed"])
        self.ran.assert_called_once_with(service="consumer")

    def test_anything_else_changes_nothing(self):
        for said in (False, "yes", 1, "True"):
            self.run_to_question([PROPOSE])
            self.assertTrue(self.graph.invoke(Command(resume=said), agent.RUN)["outcome"]["rejected"], said)
        self.ran.assert_not_called()

    def test_from_the_command_line_only_yes_runs_it(self):
        propose = ("propose", {"cause": "retention_too_short", "action": "set_topic_config", "topic": tools.ORDERS,
                               "name": "retention.ms", "value": 604_800_000, "why": "w"})
        build = agent.build
        for typed, runs in (("yes", 1), (" YES ", 1), ("no", 0), ("", 0), ("y", 0), ("yes please", 0), (EOFError, 0)):
            self.ran.reset_mock()
            out = io.StringIO()
            with mock.patch.object(agent, "build", lambda show: build(self.read, Model([propose]))), \
                    mock.patch("builtins.input", side_effect=[typed]), mock.patch.object(sys, "argv", ["agent"]), \
                    contextlib.redirect_stdout(out):
                self.assertEqual(agent.main(), 0)
            self.assertEqual(self.ran.call_count, runs, typed)
            # the person sees exactly what would run
            for part in ("set_topic_config", tools.ORDERS, "retention.ms", "604800000"):
                self.assertIn(part, out.getvalue())

    def test_escalate_and_no_action_ask_nothing(self):
        for action in ("escalate", "no_action"):
            state, question = self.run_to_question([("propose", {"cause": "unknown", "action": action, "why": "w"})])
            self.assertIsNone(question)
            self.assertEqual(state["outcome"], {"changed": False})

    def test_a_refused_proposal_goes_back_to_the_model(self):
        bad = [("propose", PROPOSE[1] | {"service": "postgres"})]
        shell = [("bash", {"command": "rm -rf /"}), ("log_lines", {"service": "../x"})]
        self.read.log_lines.side_effect = tools.log_lines
        state, _ = self.run_to_question(bad, shell, [PROPOSE])
        told = [m["content"] for m in state["messages"] if m["role"] == "tool"]
        self.assertIn("service must be one of", told[0])
        self.assertIn("there is no tool", told[1])
        self.assertIn("choose one of", told[2])
        self.assertEqual(state["answer"]["action"], "restart_service")
        self.ran.assert_not_called()

    def test_a_model_that_never_answers_becomes_unknown(self):
        state, question = self.run_to_question([])
        self.assertIsNone(question)
        self.assertEqual((state["answer"]["cause"], state["answer"]["action"]), ("unknown", "escalate"))
        self.assertEqual(self.model.seen[-1][1], ["propose"])  # reading was over

    def test_a_full_context_ends_the_reading(self):
        self.run_to_question([("consumer_lag", {})], [PROPOSE], tokens=agent.FULL + 1)
        self.assertEqual(self.model.seen[1][1], ["propose"])

    def test_many_long_logs_in_one_turn_still_fit(self):
        self.read.log_lines.return_value = {"service": "x", "untrusted_text": [f"line {i} " + "y" * 290 for i in range(40)]}
        state, _ = self.run_to_question([("log_lines", {"service": "kafka"})] * 40, [PROPOSE])
        told = [m["content"] for m in state["messages"] if m["role"] == "tool"]
        self.assertIn("line 39", told[0])  # the newest lines stay
        self.assertNotIn("line 20 ", told[0])
        self.assertIn("no room left", told[-1])
        self.assertLess(len(json.dumps(self.model.seen[1][0])), agent.ROOM + 5000)

    def test_the_model_is_offered_reading_and_proposing_only(self):
        self.assertEqual(set(agent.READ), {t.__name__ for t in tools.ALL})
        self.assertEqual(agent.READ["log_lines"]["function"]["parameters"]["required"], ["service"])
        self.assertIn("escalate", agent.PROPOSE["function"]["parameters"]["properties"]["action"]["enum"])
        for cause in rules.CAUSES:
            self.assertIn(cause, agent.SYSTEM)


if __name__ == "__main__":
    unittest.main()

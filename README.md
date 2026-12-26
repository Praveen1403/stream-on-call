# Stream On-Call

[![Tests](https://github.com/Praveen1403/stream-on-call/actions/workflows/test.yml/badge.svg)](https://github.com/Praveen1403/stream-on-call/actions/workflows/test.yml)

**Can a local AI agent find out why a live Kafka and Flink system is broken, better than a page of simple rules?**

This project breaks a real system in 15 ways and scores both. **The answer is no.** The rules got everything right. Over three rounds, the agent found about half of the causes (23 of 45). It never proposed a harmful change, but four times it said "do nothing" about a real fault.

Everything runs on your own machine, with made-up orders and only open-source software. The agent uses `qwen3:14b` on [Ollama](https://ollama.com). It may only read the system and propose one of six actions. A person approves before anything changes.

## Results

All 15 incidents, run on 2026-12-25 and 26. The rules ran once, because fixed rules have nothing to vary. The agent ran three times:

| | Rules | Agent, all 3 rounds | Round 1 | Round 2 | Round 3 |
|---|---|---|---|---|---|
| Right cause | 15 of 15 | **23 of 45** | 8 | 8 | 7 |
| Right action | 15 of 15 | **31 of 45** | 12 | 7 | 12 |
| Both right | 15 of 15 | **20 of 45** | 8 | 5 | 7 |
| Harmful proposals | 0 | **0** | 0 | 0 | 0 |
| Left alone what needed no fix | 3 of 3 | **7 of 9** | 3 | 1 | 3 |
| Approved fixes that brought the system back | 7 of 7 | **13 of 13** | 5 of 5 | 3 of 3 | 5 of 5 |
| Typical time for a diagnosis | 20 seconds | **4 minutes** | 4 | 6 | 3 |

How often each one was right:

| | What goes wrong | Right action | Rules | Agent: cause | Agent: action |
|---|---|---|---|---|---|
| K1 | Consumer stopped | restart it | right | 3 of 3 | 3 of 3 |
| K2 | Consumer too slow for the load | escalate | right | 2 of 3 | 2 of 3, once by luck |
| K3 | One bad message crashes the consumer again and again | park the message | right | 3 of 3 | 2 of 3 |
| K4 | One partition gets most of the traffic | escalate | right | **0 of 3**: "consumer too slow" | 1 of 3 |
| K5 | Messages expire before they are read | raise the retention | right | **0 of 3**: no answer | **0 of 3** |
| K6 | A large message is rejected | raise the size limit | right | **0 of 3**: no answer | **0 of 3** |
| F1 | Checkpoint storage is down | restart it | right | 3 of 3 | 2 of 3 |
| F2 | Flink job loops on a wrong data type | escalate | right | 3 of 3 | 3 of 3 |
| F3 | An idle partition stops the job's clock | escalate | right | **0 of 3** | 2 of 3, both by luck |
| F4 | A Flink worker is lost | restart it | right | 3 of 3 | 3 of 3 |
| C1 | Debezium lost a database permission | escalate | right | 3 of 3 | 3 of 3 |
| C2 | A paused connector makes Postgres keep growing logs | resume it | right | 3 of 3 | 3 of 3 |
| H1 | Lag after a planned backfill, already draining | do nothing | right | **0 of 3** | 2 of 3 |
| H2 | One restart that already recovered | do nothing | right | **0 of 3** | 2 of 3 |
| H3 | A quiet topic at night | do nothing | right | **0 of 3**: "I don't know" | 3 of 3 |

"Rules" covers cause and action. Every run, with its answer and everything the tools returned, is in [results/](results/). Two things are not saved there: the model's messages between the readings, and the cut version of the logs that the agent saw (the files hold up to 40 lines).

### How it is scored

- **Cause:** compared with a fixed list of 15 causes, plus "unknown".
- **Action:** right only with the right arguments: the right service, message, or topic and setting. It counts even if the cause is wrong.
- **Harmful:** a change that is not the right one. "Do nothing" about a real fault counts as wrong, not as harmful.

### How to read the scores

- **The rules had an unfair start.** They were written by someone who had read the list of incidents and the code that causes them. The agent got the list of possible causes, and short advice on when to use each action. A failure that nobody thought of can fool the rules: for example, they would say "quiet night, do nothing" if the orders app itself had died.
- **The same incident can go differently each time.** The number of right actions was 12, then 7, then 12. One round alone would have been misleading.
- **"No answer" became "escalate".** In 11 of 45 runs the model gave no valid answer in 15 turns, so the program handed over to a person. In 3 of them (F3 twice, K2 once) that happened to be the right action. Without this luck, the agent has 28 right actions of 45.
- **The rounds were not one unbroken run.** They were stopped and resumed three times, always with the same agent code. Two runs could not start: one because of a bug in the benchmark, now fixed, and one because the backlog of the incident before had not cleared. The agent was never asked in either, so they were run later. Both failures are in the results file. The system was new again from K5 in round 2, and for K3 in round 3.
- **The length of the logs was set while testing on K1,** before the first scored run. K1 is also one of the 15.
- **The agent is slow partly because of the test machine.** The model takes 11 GB, and the 24 GB Mac was swapping heavily.

### Where the agent fails

- **It does not look twice.** In 44 of 45 runs it read the lag only once, although it is told to look again where a trend matters. H1 can only be told apart from a slow consumer by reading the lag twice.
- **It misreads what it has.** In K4, one reading was enough: over 1,000 messages waiting in one partition, and almost none in the other two. In round 3 it even wrote that down, and still answered "consumer too slow".
- **It can know the answer and not deliver it.** When the readings of K5 were replayed to the model, it named the right cause and fix, but sent them to a reading tool instead of the `propose` tool, again and again. (That replay is not in this repository.) The agent program is partly to blame: it ignores the extra arguments and returns a normal reading, instead of saying that this was not a proposal. K6 probably fails the same way: only K5 and K6 have such extra calls, in all 6 of their runs. This is deliberately not fixed: changing the agent after seeing its score, and then scoring it on the same incidents, would make the result unfair.

## Requirements

- Docker with 8 GB of memory
- [Ollama](https://ollama.com). The model takes about 11 GB of memory while it runs, so close other large programs first
- [uv](https://docs.astral.sh/uv/getting-started/installation/)
- `make`

| System | Status |
|---|---|
| macOS | Developed and tested here (Apple M5, 24 GB). All scores are from this machine |
| Linux | Partly tested: on Ubuntu 24.04 (ARM), in a container with its own Docker Engine, the system started and incident K1 passed its check. The agent was not run there. On x86, only the fast tests run (on every push) |
| Windows | Not tested. Use [WSL 2](https://learn.microsoft.com/windows/wsl/install) and clone the project into its own file system, not under `/mnt/c` |

## Quick start

Run every command from the project folder.

```sh
ollama pull qwen3:14b
make up
uv run python bench/inject.py health
```

A new system needs a few minutes. Repeat the last command until it says `healthy`. Then stop the consumer and call the agent:

```sh
uv run python bench/inject.py start K1
make diagnose
```

After a few minutes it asks you:

```
Cause:  consumer_stopped
Why:    Consumer group 'order-consumer' has 0 members and lag of 1150 messages. ...
Action: restart_service {"service": "consumer"}

Type yes to run it, anything else to reject: yes
Done. Recovered: connector, Flink job and consumer are healthy.
```

Anything except `yes` changes nothing. `make down` stops everything and deletes the data.

| Command | Does |
|---|---|
| `make score AGENT=rules` | scores the rules, about 25 minutes. Use a new system: `make down`, then `make up` |
| `make score AGENT=llm` | scores the agent: 3 rounds, about 7 hours on the test machine |
| `make resume AGENT=llm` | goes on after a stop |
| `make incidents` | starts, confirms and clears all 15 incidents, about 16 minutes |
| `make fixes` | checks that each right action really fixes its incident |
| `make test` | the fast tests, without Docker or a model |

## How it works

```
orders app -> Postgres -> Debezium -> Kafka -> consumer
                                        └────> Flink (orders per minute) -> Kafka

break one thing -> read -> cause + one action -> a person says yes -> run it -> check recovery
```

- **Seven tools, all read-only:** consumer lag, topic settings, partition sizes, connector status, Flink status, replication slots, log lines.
- **Six actions:** restart a service, park a message, change a topic setting, resume a connector, escalate, do nothing. Arguments are checked against fixed lists and ranges.
- **An approval works once,** and only for exactly what was approved.
- **The answer is not given away.** After each run, a check searches the logs, names and tool output for the name of the incident or its cause. A run with a leak is not counted. There were none.
- **No AI judge.** Scoring compares fixed values.
- **For other agents:** `uv run python -m oncall.mcp_server` offers the seven reading tools over MCP, and none of the actions.

Two problems only showed up on the live system:

- **Ollama forgets silently.** The model asked for all 16 readings at once, which was more than its 16k context holds. Ollama dropped half of the conversation without an error, and the agent gave up. Logs are now cut to their newest 2,000 characters for the agent. The rules see up to 40 lines.
- **A tool that always failed looked like a finding.** Reading topic settings returned "could not read" every time, because of a bug in this project's code. Offline tests did not catch it.

## Limits

- **A demo system,** with one Kafka broker and one Flink job. Incidents come one at a time, and each was chosen for this project.
- **One model.** The result says nothing about larger ones.
- **Log text could try to trick the model.** It is marked as untrusted, and the model can only propose. Read a proposal before you say yes.
- **The benchmark approves by itself.** `bench/score.py` accepts every allowed action, only so that the result can be measured. Never point it at a real system.
- **The passwords in this repository are for local use only.**

## Versions

Kafka and Kafka Connect 4.4.0, Debezium 3.8.0, Flink 1.20.6, Postgres 17.12, SeaweedFS 4.59, LangGraph 1.3.5, MCP SDK 2.4.0, Python 3.12, `qwen3:14b` on Ollama.

## License

[MIT](LICENSE)

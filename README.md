# Stream On-Call

Can a local AI agent find out why a live Kafka and Flink system is broken, better than a page of simple rules? This project breaks a real system in 15 ways and scores both.

**So far: no.** The rules got everything right. The agent found 8 of 15 causes. It never proposed a harmful change.

Everything runs on your own machine, with made-up orders and only open-source software. The agent uses `qwen3:14b` on [Ollama](https://ollama.com). It may only read the system and propose one of six actions. A person approves before anything changes.

## Result

One round of all 15 incidents, run on 2026-12-25:

| | Rules | Agent |
|---|---|---|
| Right cause | 15 of 15 | 8 of 15 |
| Right action | 15 of 15 | 12 of 15 |
| Harmful proposals | 0 | 0 |
| Left alone what needed no fix | 3 of 3 | 3 of 3 |
| Approved fixes that brought the system back | 7 of 7 | 5 of 5 |
| Typical time for a diagnosis | 20 seconds | 4 minutes |

| | What goes wrong | Right action | Rules | Agent: cause | Agent: action |
|---|---|---|---|---|---|
| K1 | Consumer stopped | restart it | right | right | right |
| K2 | Consumer too slow for the load | escalate | right | right | right |
| K3 | One bad message crashes the consumer again and again | park the message | right | right | right |
| K4 | One partition gets most of the traffic | escalate | right | **wrong**: "consumer too slow" | **wrong**: do nothing |
| K5 | Messages expire before they are read | raise the retention | right | **no answer** | **wrong**: escalate |
| K6 | A large message is rejected | raise the size limit | right | **no answer** | **wrong**: escalate |
| F1 | Checkpoint storage is down | restart it | right | right | right |
| F2 | Flink job loops on a wrong data type | escalate | right | right | right |
| F3 | An idle partition stops the job's clock | escalate | right | **no answer** | right, by luck |
| F4 | A Flink worker is lost | restart it | right | right | right |
| C1 | Debezium lost a database permission | escalate | right | right | right |
| C2 | A paused connector makes Postgres keep growing logs | resume it | right | right | right |
| H1 | Lag after a planned backfill, already draining | do nothing | right | **wrong**: "consumer too slow" | right |
| H2 | One restart that already recovered | do nothing | right | "I don't know" | right |
| H3 | A quiet topic at night | do nothing | right | "I don't know" | right |

"Rules" covers cause and action. Every run, with everything the tools returned, is in [results/](results/).

### Read this before you quote the score

- **The rules had an unfair start.** They were written by someone who had read the list of incidents and the code that causes them. The agent got only the list of possible causes. On a failure nobody thought of, the rules would say "unknown".
- **One round is not enough.** I planned three and stopped early in the second. In the four incidents of round 2 that finished (K1 to K4), the agent found the same causes, but got the action wrong for K2 and K3, which it had right before. So expect the score to move by a few points. Those four runs are in the results file, but not in the tables.
- **"No answer" became "escalate".** If the model gives no valid answer in 15 turns, the program hands over to a person. For F3 that happened to be the right action.
- **It is slow partly because of my machine.** The model takes 11 GB, and my 24 GB Mac was swapping heavily.

### Where the agent fails

- **It does not look twice.** It reads everything once, all in one go, although it is told to look again where a trend matters. K4 and H1 can only be told apart from a slow consumer by reading the lag twice.
- **It can know the answer and not deliver it.** I replayed the readings of K5 to the model. It named the right cause and fix, but sent them to a reading tool instead of the `propose` tool, again and again. I have not fixed this: changing the agent after seeing its score, and then scoring it on the same incidents, would be cheating.

## Try it

You need Docker with 8 GB of memory, [Ollama](https://ollama.com), [uv](https://docs.astral.sh/uv/getting-started/installation/) and `make`. I only ran this on macOS, on an Apple M5 with 24 GB. Close other big programs first.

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
| `make score AGENT=llm` | scores the agent: 3 rounds, about 7 hours on my Mac |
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
- **The answer is not given away.** Before a score counts, a check searches the logs, names and tool output for the name of the incident or its cause.
- **No AI judge.** Scoring compares fixed values.
- **For other agents:** `uv run python -m oncall.mcp_server` offers the seven reading tools over MCP, and none of the actions.

Two problems only showed up on the live system:

- **Ollama forgets silently.** The model asked for all 16 readings at once, which was more than its 16k context holds. Ollama dropped half of the conversation without an error, and the agent gave up. Logs are now cut to their newest 2,000 characters for the agent. The rules see up to 40 lines.
- **A tool that always failed looked like a finding.** Reading topic settings returned "could not read" every time, because of a bug in my code. Offline tests did not catch it.

## Limits

- **A demo system,** with one Kafka broker and one Flink job. Incidents come one at a time, and each is one I chose.
- **One model.** The result says nothing about larger ones.
- **Log text could try to trick the model.** It is marked as untrusted, and the model can only propose. Read a proposal before you say yes.
- **The benchmark approves by itself.** `bench/score.py` accepts every allowed action, only so that the result can be measured. Never point it at a real system.
- **The passwords in this repository are for local use only.**

## Versions

Kafka and Kafka Connect 4.4.0, Debezium 3.8.0, Flink 1.20.6, Postgres 17.12, SeaweedFS 4.59, LangGraph 1.3.5, MCP SDK 2.4.0, Python 3.12, `qwen3:14b` on Ollama.

## License

[MIT](LICENSE)

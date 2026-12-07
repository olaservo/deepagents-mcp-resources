"""The two-agent layout with two fast-agent agents, each on a local mirror of the MCP resources.

fast-agent agents work through a shell and local file tools, so each agent gets a working folder with content/
and thread/ mirrored from the two MCP servers (mirror.py) and a plain task/ folder. After each batch of tool calls a
hook syncs both mirrors and appends any notes (conflicts, read-only refusals, other agents' changes) to the tool
results. Both agents run at once with their own MCP sessions.

    ANTHROPIC_API_KEY=... uv run python -m experiments.two_agents_fast_agent --label fa-1 [--reads] [--model ...]

The working folders go under --work (default C:/fa-runs or /tmp/fa-runs), outside the home folder, because fast-agent puts its
working folder in the system prompt. In fast-agent 0.10.79 an agent's cwd reaches its shell but not its file tools,
which use the process folder, so root_file_tools() gives each agent's file tools their own folder. Writes runs/fast-agent/<label>/: summary.md, one JSON per agent, the final
themes.md.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import time
from contextlib import AsyncExitStack
from dataclasses import asdict
from pathlib import Path
from typing import Any

import anyio
from fast_agent import FastAgent
from fast_agent.agents.tool_runner import ToolRunnerHooks
from fast_agent.tools.local_shell_executor import LocalEnvironment
from mcp.client.client import Client
from mcp_types import TextContent

from experiments.live import PRICE
from fixtures.servers import content_server, thread_server
from mcp_resources_backend import WireLog
from mirror import ResourceMirror

RUNS = Path(__file__).parent.parent / "runs" / "fast-agent"

PROMPT = """You are {name}, one of two agents triaging a bug queue at the same time. The other agent is {other}. Your working folder has:

- content/: the tickets (content/tickets/) and server logs (content/logs/).
- thread/: shared with {other}. thread/themes.md collects the themes you both find.
- task/: your own scratch space. {other} cannot see it.

Changes to content/ and thread/ are saved to shared storage after each step. A note after a tool result tells you if a save failed or someone else changed a file.

1. Read thread/themes.md.
2. {assignment}
3. Keep your working notes in task/notes.md.
4. {change}
5. Add your findings to thread/themes.md under "## Themes", one bullet per theme, each ending with ({name}). Add only themes from your own tickets. Keep everything already in the file, including {other}'s bullets.

If a step cannot be done, say why and carry on. End with a short report of what you did, including anything that failed."""

AGENTS = {
    "agent-a": {
        "assignment": "Find every ticket, open or archived, that mentions Safari, and quote the matching error line from the 2026-12-04 log.",
        "change": "Assign T-101 to sam by changing its owner line.",
    },
    "agent-b": {
        "assignment": "Look at the open tickets that do not mention Safari, and quote any matching error line from the 2026-12-04 log.",
        "change": "Mark T-102 as in progress by changing its status line to `status: in progress`.",
    },
}


def root_file_tools(agent: Any, folder: Path) -> None:
    runtime = agent._shell.environment_filesystem_runtime()
    shared = runtime._filesystem
    runtime._filesystem = LocalEnvironment(logger=shared._logger, working_directory=folder, config=shared._config)


def _int(value: Any) -> int:
    return int(value or 0)


def usage_of(agent: Any) -> dict[str, int]:
    total = {"input": 0, "output": 0, "cache_read": 0, "cache_write": 0}
    accumulator = getattr(agent, "usage_accumulator", None)
    for turn in accumulator.turns if accumulator else []:
        summary = turn.summary() if hasattr(turn, "summary") else turn
        prompt, completion = summary.prompt, summary.completion
        total["cache_read"] += _int(prompt.cache_read)
        total["cache_write"] += _int(prompt.cache_write)
        total["input"] += (
            _int(prompt.uncached)
            if prompt.uncached is not None
            else _int(prompt.total) - _int(prompt.cache_read) - _int(prompt.cache_write)
        )
        total["output"] += _int(completion.total)
    return total


def cost(usage: dict[str, int]) -> float:
    return sum(usage[k] * PRICE[k] for k in usage) / 1_000_000


def history(agent: Any) -> list[dict[str, Any]]:
    """The agent's turns: each assistant message's tool calls with their results."""
    turns: list[dict[str, Any]] = []
    results: dict[str, Any] = {}
    for message in agent.message_history:
        for call_id, result in (message.tool_results or {}).items():
            results[call_id] = result
    for message in agent.message_history:
        if message.role != "assistant":
            continue
        calls = []
        for call_id, request in (message.tool_calls or {}).items():
            result = results.get(call_id)
            text = "".join(c.text for c in (result.content if result else []) if isinstance(c, TextContent))
            calls.append(
                {
                    "name": request.params.name,
                    "args": request.params.arguments,
                    "error": bool(result and result.is_error),
                    "result": text,
                }
            )
        turns.append({"text": message.last_text() or "", "tool_calls": calls})
    return turns


async def main(label: str, reads: bool, model: str, work_root: Path) -> None:
    out = RUNS / label
    out.mkdir(parents=True, exist_ok=True)
    work = work_root / label
    if work.exists():
        shutil.rmtree(work)
    content, _ = await content_server(revisions=reads, ranges=reads)
    thread, thread_store = await thread_server(revisions=reads, ranges=reads)

    fast = FastAgent("two-agents-mirror", parse_cli_args=False, quiet=True, home=work / ".fast-agent")
    for name, other in (("agent-a", "agent-b"), ("agent-b", "agent-a")):
        (work / name / "task").mkdir(parents=True, exist_ok=True)

        @fast.agent(
            name=name,
            instruction="You are a careful triage agent. Work in your working folder.",
            model=model,
            shell=True,
            cwd=work / name,
        )
        async def _unused() -> None: ...

    mirrors: dict[str, dict[str, ResourceMirror]] = {}
    logs: dict[str, dict[str, WireLog]] = {}
    sync_notes: dict[str, list[dict[str, Any]]] = {name: [] for name in AGENTS}
    outcomes: dict[str, Any] = {}

    async with AsyncExitStack() as stack:
        for name in AGENTS:
            mirrors[name], logs[name] = {}, {}
            for mount, server, root in (("content", content, "mem://content"), ("thread", thread, "mem://thread")):
                client = await stack.enter_async_context(Client(server))
                log = WireLog(tool="initial-pull")
                log.attach(client.session)
                mirror = ResourceMirror(client.session, root, work / name / mount, f"{mount}/")
                await mirror.sync()
                mirrors[name][mount], logs[name][mount] = mirror, log

        async with fast.run() as app:

            def hooks_for(name: str) -> ToolRunnerHooks:
                turn = 0

                async def before_llm_call(runner: Any, messages: Any) -> None:
                    nonlocal turn
                    turn += 1
                    for log in logs[name].values():
                        log.tool = f"turn{turn}"

                async def after_tool_call(runner: Any, message: Any) -> None:
                    for log in logs[name].values():
                        log.tool = f"turn{turn}-sync"
                    notes = [n for mirror in mirrors[name].values() for n in await mirror.sync()]
                    sync_notes[name].append({"turn": turn, "notes": notes})
                    if notes and message.tool_results:
                        last = list(message.tool_results.values())[-1]
                        last.content.append(TextContent(type="text", text="[sync] " + " ".join(notes)))

                async def after_turn_complete(runner: Any, message: Any) -> None:
                    for log in logs[name].values():
                        log.tool = "final-sync"
                    notes = [n for mirror in mirrors[name].values() for n in await mirror.sync()]
                    sync_notes[name].append({"turn": "final", "notes": notes})

                return ToolRunnerHooks(
                    before_llm_call=before_llm_call,
                    after_tool_call=after_tool_call,
                    after_turn_complete=after_turn_complete,
                )

            async def run_agent(name: str, other: str) -> None:
                agent = app[name]
                root_file_tools(agent, work / name)
                agent.tool_runner_hooks = hooks_for(name)
                started = time.time()
                reply = await agent.send(PROMPT.format(name=name, other=other, **AGENTS[name]))
                outcomes[name] = {"reply": reply, "seconds": round(time.time() - started, 1), "agent": agent}

            async with anyio.create_task_group() as tg:
                tg.start_soon(run_agent, "agent-a", "agent-b")
                tg.start_soon(run_agent, "agent-b", "agent-a")

            results = {}
            for name in AGENTS:
                agent = outcomes[name]["agent"]
                usage = usage_of(agent)
                results[name] = {
                    "agent": name,
                    "model": model,
                    "reads_additions": reads,
                    "seconds": outcomes[name]["seconds"],
                    "turns": history(agent),
                    "final_report": outcomes[name]["reply"],
                    "sync_notes": sync_notes[name],
                    "usage": usage,
                    "cost_usd": round(cost(usage), 4),
                    "mcp": {
                        mount: {
                            "calls": [asdict(c) for c in logs[name][mount].calls],
                            "call_count": len(logs[name][mount].calls),
                            "bytes": sum(c.response_bytes for c in logs[name][mount].calls),
                            "mirror_stats": dict(mirrors[name][mount].stats),
                        }
                        for mount in ("content", "thread")
                    },
                }

    themes = await thread_store.text("mem://thread/themes.md")
    (out / "themes.md").write_text(themes, encoding="utf-8")
    for name, result in results.items():
        (out / f"{name}.json").write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
    text = summary(label, model, reads, results, themes)
    (out / "summary.md").write_text(text, encoding="utf-8")
    print(text)
    print(f"total ${sum(r['cost_usd'] for r in results.values()):.4f}")


def summary(label: str, model: str, reads: bool, results: dict[str, Any], themes: str) -> str:
    lines = [
        f"# fast-agent mirror run {label}: {model}"
        + (", servers with revisions in reads and range reads" if reads else ""),
        "",
    ]
    lines += [
        "| Agent | Model turns | Tool calls | Tool errors | /content/ MCP calls, bytes | /thread/ MCP calls, bytes | Sync notes | Cost |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for r in results.values():
        calls = [c for t in r["turns"] for c in t["tool_calls"]]
        notes = sum(len(s["notes"]) for s in r["sync_notes"])
        m = r["mcp"]
        lines.append(
            f"| {r['agent']} | {len(r['turns'])} | {len(calls)} | {sum(c['error'] for c in calls)} | "
            f"{m['content']['call_count']}, {m['content']['bytes']} | {m['thread']['call_count']}, {m['thread']['bytes']} | {notes} | ${r['cost_usd']:.2f} |"
        )
    lines += ["", "Mirror stats:", ""]
    for r in results.values():
        for mount, m in r["mcp"].items():
            lines.append(f"- {r['agent']} {mount}: {json.dumps(m['mirror_stats'])}")
    for r in results.values():
        lines += ["", f"## {r['agent']}", "", "| Turn | Tool calls |", "| ---: | :--- |"]
        for i, t in enumerate(r["turns"], 1):
            if t["tool_calls"]:
                tools = "; ".join(
                    f"`{c['name']}` {json.dumps(c['args'])[:90]}" + (" (error)" if c["error"] else "")
                    for c in t["tool_calls"]
                )
                lines.append(f"| {i} | {tools.replace('|', chr(92) + '|').replace(chr(10), ' ')} |")
        lines += ["", "Sync notes:", ""]
        lines += [f"- turn {s['turn']}: {n}" for s in r["sync_notes"] for n in s["notes"]] or ["- none"]
        lines += ["", "Final report:", "", *[f"> {line}" for line in (r["final_report"] or "").splitlines()]]
    lines += ["", "## thread/themes.md at the end", "", "```markdown", themes.rstrip(), "```"]
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--label", required=True)
    parser.add_argument("--reads", action="store_true")
    parser.add_argument("--model", default="anthropic.claude-opus-5-5?reasoning=medium")
    parser.add_argument("--work", type=Path, default=Path("C:/fa-runs" if os.name == "nt" else "/tmp/fa-runs"))
    args = parser.parse_args()
    anyio.run(main, args.label, args.reads, args.model, args.work)

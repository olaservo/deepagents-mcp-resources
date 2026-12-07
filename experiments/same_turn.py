"""Does a read in the same turn as an edit of the same file see the edit? Scripted, no API calls.

One model turn holds two tool calls on /notes.md: edit_file, then read_file. Each backend runs the same script
ten times, and the script reports how often the read showed the edit.

    uv run python -m experiments.same_turn
"""

from __future__ import annotations

import tempfile
from pathlib import Path
from typing import Any

import anyio
from deepagents import create_deep_agent
from deepagents.backends import CompositeBackend, FilesystemBackend, StateBackend
from langchain_core.messages import AIMessage, ToolMessage
from mcp.client.client import Client

from experiments.scripted import ScriptedModel
from fixtures.servers import thread_server
from mcp_resources_backend import McpResourcesBackend

BEFORE = "# Notes\n\nstatus: open\n"


def script() -> list[AIMessage]:
    calls = [
        {
            "name": "edit_file",
            "args": {"file_path": "/notes.md", "old_string": "status: open", "new_string": "status: done"},
        },
        {"name": "read_file", "args": {"file_path": "/notes.md"}},
    ]
    turn = AIMessage(
        content="", tool_calls=[{**c, "id": f"call_{i}", "type": "tool_call"} for i, c in enumerate(calls)]
    )
    return [turn, AIMessage(content="Done.")]


async def run_once(backend: Any, files: dict[str, Any] | None = None) -> bool:
    agent = create_deep_agent(model=ScriptedModel(messages=iter(script())), backend=backend)
    state: dict[str, Any] = {"messages": [{"role": "user", "content": "Mark the note done."}]}
    if files is not None:
        state["files"] = files
    result = await agent.ainvoke(state)
    read = next(m for m in result["messages"] if isinstance(m, ToolMessage) and m.tool_call_id == "call_1")
    edit = next(m for m in result["messages"] if isinstance(m, ToolMessage) and m.tool_call_id == "call_0")
    assert "Successfully" in str(edit.content), edit.content
    return "status: done" in str(read.content)


async def main() -> None:
    from deepagents.backends.utils import create_file_data

    results: dict[str, list[bool]] = {"StateBackend": [], "FilesystemBackend": [], "McpResourcesBackend": []}
    for _ in range(10):
        results["StateBackend"].append(await run_once(StateBackend(), {"/notes.md": create_file_data(BEFORE)}))

        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "notes.md").write_text(BEFORE, encoding="utf-8")
            results["FilesystemBackend"].append(await run_once(FilesystemBackend(root_dir=tmp, virtual_mode=True)))

        server, store = await thread_server(revisions=True)
        await store.write("mem://thread/notes.md", __import__("mcp_ext_filesystems").TextContents(text=BEFORE), None)
        async with Client(server) as client:
            backend = CompositeBackend(
                default=StateBackend(), routes={"/": McpResourcesBackend(client.session, "mem://thread")}
            )
            results["McpResourcesBackend"].append(await run_once(backend))

    for name, seen in results.items():
        print(f"{name}: the read showed the edit in {sum(seen)} of {len(seen)} runs")


if __name__ == "__main__":
    anyio.run(main)

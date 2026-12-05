"""fast-agent 0.10.79: an agent's cwd applies to its shell but not to its file tools.

uv run python repro_cwd.py <folder holding x.txt>
"""

import asyncio
import sys
from pathlib import Path

from fast_agent import FastAgent

folder = Path(sys.argv[1]).resolve()
fast = FastAgent("cwd-repro", parse_cli_args=False, quiet=True, home=folder / ".fast-agent")


@fast.agent(name="probe", model="passthrough", shell=True, cwd=folder)
async def main() -> None:
    async with fast.run() as app:
        agent = app["probe"]
        tools = sorted(t.name for t in (await agent.list_tools()).tools)
        print("tools:", tools)
        shell = next(t for t in tools if t in ("bash", "execute", "shell"))
        listing = await agent.call_tool(shell, {"command": "Get-ChildItem -Name" if sys.platform == "win32" else "ls"})
        print("shell in cwd sees:", " ".join(c.text for c in listing.content).split("process_id")[0].split())
        read = await agent.call_tool("read_text_file", {"path": "x.txt"})
        print("read_text_file x.txt:", "error" if read.is_error else "ok", read.content[0].text[:200])


asyncio.run(main())

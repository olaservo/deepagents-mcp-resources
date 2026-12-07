"""An MCP Skills server (`io.modelcontextprotocol/skills`, ext-skills beta at c040fe2) over an InMemoryStore.

It serves `skills/list`, `skills/get` and `resources/directory/read` (`directoryRead: true`), and each file through
`resources/read`. It does not declare the Filesystems WG's Resource operations extension, so it is read-only.

Directory reads follow the spec strictly: a skill root (`skill://log-errors`) and the directories inside a skill
are directory resources. The scheme root (`skill://`) and organizational prefixes (`skill://acme/support`) are not.
"""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from typing import Any

import yaml
from fast_agent.mcp.skills_extension import (
    GetSkillRequestParams,
    GetSkillResult,
    ListSkillsRequestParams,
    ListSkillsResult,
    ReadResourceDirectoryRequestParams,
    ReadResourceDirectoryResult,
    SkillEntry,
    SkillResource,
)
from mcp.server.context import HandlerResult, ServerRequestContext
from mcp.server.extension import Extension, MethodBinding
from mcp.server.mcpserver import MCPServer
from mcp_ext_filesystems import InvalidResourceUri, TextContents
from mcp_types.version import MODERN_PROTOCOL_VERSIONS

from fixtures.servers import ReadableStore

SKILLS_EXTENSION = "io.modelcontextprotocol/skills"
_VERSIONS = frozenset(MODERN_PROTOCOL_VERSIONS)

FIND_ERRORS = '''"""Print each distinct ERROR message in a log with its count and first time."""

import sys
from collections import Counter

counts: Counter[str] = Counter()
first: dict[str, str] = {}
with open(sys.argv[1], encoding="utf-8") as log:
    for line in log:
        time, _, rest = line.strip().partition(" ")
        level, _, message = rest.partition(" ")
        if level == "ERROR":
            counts[message] += 1
            first.setdefault(message, time)
for message, count in counts.most_common():
    print(f"{count}x first {first[message]}  {message}")
'''

# Skill path (relative to skill://) to its files.
SKILLS: dict[str, dict[str, str]] = {
    "ticket-triage": {
        "SKILL.md": (
            "---\nname: ticket-triage\n"
            "description: Classify a bug ticket's severity and suggest an owner team. Use when triaging tickets.\n"
            "---\n\n# Ticket triage\n\n1. Read the ticket.\n2. Pick a severity using references/severity.md.\n"
            "3. Suggest an owner team from the area the ticket names.\n"
        ),
        "references/severity.md": (
            "# Severity\n\n- S1: outage or data loss for many users.\n- S2: a core flow fails for a group of users.\n"
            "- S3: a flow fails with a workaround.\n- S4: cosmetic.\n"
        ),
    },
    "log-errors": {
        "SKILL.md": (
            "---\nname: log-errors\n"
            "description: Group the ERROR lines in a server log by message. Use when asked what failed in a log.\n"
            "allowed-tools: Bash(python:*)\n"
            "---\n\n# Log errors\n\nRun `python scripts/find_errors.py <log file>` from this skill's folder. "
            "It prints each distinct error with its count and the time it first appeared.\n"
        ),
        "scripts/find_errors.py": FIND_ERRORS,
    },
    "acme/support/handoff": {
        "SKILL.md": (
            "---\nname: handoff\n"
            "description: Write a support handoff note for the next shift. Use at the end of a shift.\n"
            "---\n\n# Handoff\n\nFill in templates/handoff.md and keep it under ten lines.\n"
        ),
        "templates/handoff.md": "# Handoff\n\n- Open incidents:\n- Waiting on customers:\n- Watch next shift:\n",
    },
}

# A second server with a different skill of the same name, for collision checks.
OTHER_SKILLS: dict[str, dict[str, str]] = {
    "ticket-triage": {
        "SKILL.md": (
            "---\nname: ticket-triage\ndescription: Another team's triage rules.\n---\n\n"
            "# Ticket triage (other team)\n\nEverything is S2.\n"
        ),
    },
}


def digest(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def frontmatter(text: str) -> dict[str, Any]:
    _, head, _ = text.split("---\n", 2)
    return dict(yaml.safe_load(head))


class SkillsExtension(Extension):
    identifier = SKILLS_EXTENSION

    def __init__(self, store: ReadableStore, skill_paths: Sequence[str]) -> None:
        self._store = store
        self._roots = [f"skill://{path}" for path in skill_paths]

    def settings(self) -> dict[str, Any]:
        return {"directoryRead": True}

    def methods(self) -> Sequence[MethodBinding]:
        return [
            MethodBinding("skills/list", ListSkillsRequestParams, self._list, _VERSIONS),
            MethodBinding("skills/get", GetSkillRequestParams, self._get, _VERSIONS),
            MethodBinding(
                "resources/directory/read", ReadResourceDirectoryRequestParams, self._read_directory, _VERSIONS
            ),
        ]

    async def entry(self, root: str) -> SkillEntry:
        resources = []
        for uri in sorted(u for u in self._store._entries if u.startswith(root + "/")):
            data = (await self._store.text(uri)).encode()
            resources.append(SkillResource(uri=uri, digest=digest(data), size=len(data)))
        skill_md = f"{root}/SKILL.md"
        return SkillEntry(uri=skill_md, frontmatter=frontmatter(await self._store.text(skill_md)), resources=resources)

    async def _list(self, ctx: ServerRequestContext[Any, Any], params: ListSkillsRequestParams) -> HandlerResult:
        return ListSkillsResult(skills=[await self.entry(root) for root in self._roots])

    async def _get(self, ctx: ServerRequestContext[Any, Any], params: GetSkillRequestParams) -> HandlerResult:
        root = params.uri.removesuffix("/SKILL.md")
        if root not in self._roots or not params.uri.endswith("/SKILL.md"):
            raise InvalidResourceUri(params.uri, "not a skill this server serves")
        return GetSkillResult(skill=await self.entry(root))

    async def _read_directory(
        self, ctx: ServerRequestContext[Any, Any], params: ReadResourceDirectoryRequestParams
    ) -> HandlerResult:
        if not any(params.uri == root or params.uri.startswith(root + "/") for root in self._roots):
            raise InvalidResourceUri(params.uri, "not a directory resource")
        resources, next_cursor = await self._store.read_directory(params.uri, params.cursor)
        return ReadResourceDirectoryResult(resources=resources, next_cursor=next_cursor)


async def skills_server(
    name: str = "skills-demo", skills: dict[str, dict[str, str]] = SKILLS
) -> tuple[MCPServer, ReadableStore]:
    store = ReadableStore(scheme="skill")
    for path, files in skills.items():
        for rel, text in files.items():
            mime = "text/markdown" if rel.endswith(".md") else "text/x-python" if rel.endswith(".py") else "text/plain"
            await store.write(f"skill://{path}/{rel}", TextContents(text=text, mime_type=mime), None)
    server = MCPServer(name, extensions=[SkillsExtension(store, list(skills))])

    @server.resource("skill://{+path}")
    async def read(path: str) -> str:
        return await store.text(f"skill://{path}")

    return server, store

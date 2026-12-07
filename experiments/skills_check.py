"""MCP skills as files: what each approach gets from the same Skills server. No model calls.

    uv run python -m experiments.skills_check

1. Generic deepagents mount (`McpResourcesBackend` on `skill://`) as a deepagents skills source.
2. Generic mirror (`ResourceMirror` on `skill://`).
3. Skills-aware deepagents mount (`SkillsBackend`), lazy and eager, next to a local skill of the same name.
4. fast-agent's own MCP skills install (`fast_agent.skills.mcp_registry`), driven over the same session.

Writes runs/skills/report.md.
"""

from __future__ import annotations

import logging
import shutil
import sys
import tempfile
from pathlib import Path
from typing import Any

import anyio
from deepagents.backends import CompositeBackend
from deepagents.backends.local_shell import LocalShellBackend
from deepagents.middleware.skills import SkillsMiddleware
from fast_agent.mcp.skills_extension import (
    GetSkillRequest,
    GetSkillRequestParams,
    GetSkillResult,
    ListSkillsRequest,
    ListSkillsRequestParams,
    ListSkillsResult,
    ReadResourceDirectoryRequest,
    ReadResourceDirectoryRequestParams,
    ReadResourceDirectoryResult,
)
from fast_agent.skills import mcp_registry
from fast_agent.skills.registry import SkillRegistry
from mcp.client.client import Client
from mcp.shared.exceptions import MCPError
from mcp_ext_filesystems import TextContents

from fixtures.skills_server import OTHER_SKILLS, skills_server
from mcp_resources_backend import McpResourcesBackend, WireLog
from mirror import ResourceMirror

OUT = Path(__file__).parent.parent / "runs" / "skills"
LOG = (
    "".join(
        f"2026-12-04T10:{m:02d}:00Z INFO request ok\n"
        if m % 7
        else f"2026-12-04T10:{m:02d}:00Z ERROR export timed out\n"
        for m in range(30)
    )
    + "2026-12-04T10:40:00Z ERROR sso callback failed\n"
)
LOCAL_TRIAGE = "---\nname: ticket-triage\ndescription: Our own local triage rules.\n---\n\n# Local triage\n"

lines: list[str] = []


def say(text: str = "") -> None:
    lines.append(text)
    print(text)


def methods(log: WireLog) -> str:
    return ", ".join(c.method + (" (error)" if c.error else "") for c in log.calls) or "none"


class SessionClient:
    """fast-agent's `McpSkillInstallClient`, over one MCP session."""

    def __init__(self, session: Any) -> None:
        self._session = session

    async def get_capabilities(self, server_name: str) -> Any:
        return self._session.server_capabilities

    async def list_skills(self, server_name: str, cursor: str | None) -> ListSkillsResult:
        request = ListSkillsRequest(params=ListSkillsRequestParams(cursor=cursor))
        return await self._session.send_request(request, ListSkillsResult)

    async def get_skill(self, uri: str, server_name: str) -> GetSkillResult:
        request = GetSkillRequest(params=GetSkillRequestParams(uri=uri))
        return await self._session.send_request(request, GetSkillResult)

    async def get_resource(self, resource_uri: str, *, server_name: str | None = None, cache_mode: str = "use") -> Any:
        return await self._session.read_resource(resource_uri)


async def load_skills(backend: Any, sources: list[str]) -> tuple[list[dict[str, Any]], list[str], list[str]]:
    """Run deepagents' SkillsMiddleware load and capture its warnings."""
    captured: list[str] = []
    handler = logging.Handler()
    handler.emit = lambda record: captured.append(record.getMessage())  # type: ignore[method-assign]
    logger = logging.getLogger("deepagents.middleware.skills")
    logger.addHandler(handler)
    try:
        update = await SkillsMiddleware(backend=backend, sources=sources).abefore_agent({}, None, None)  # type: ignore[arg-type]
    finally:
        logger.removeHandler(handler)
    assert update is not None
    return list(update["skills_metadata"]), list(update["skills_load_errors"]), captured


async def main() -> None:
    work = Path(tempfile.mkdtemp(prefix="skills-check-"))
    say("# MCP skills as files: scripted check")
    say()
    say(
        "One Skills server (`skills-demo`) with `ticket-triage`, `log-errors` (with a script) and `acme/support/handoff`. No model calls."
    )

    # 1. Generic mount
    server, store = await skills_server()
    async with Client(server) as client:
        log = WireLog()
        log.attach(client.session)
        generic = McpResourcesBackend(client.session, "skill://")
        composite = CompositeBackend(
            default=LocalShellBackend(root_dir=work / "g", virtual_mode=True), routes={"/skills/skills-demo/": generic}
        )
        skills, errors, _ = await load_skills(composite, ["/skills/skills-demo/"])
        say()
        say("## 1. Generic mount")
        say()
        say(f"- Skills found: {len(skills)}. Load errors: {errors or 'none'}.")
        say(f"- MCP calls: {methods(log)}.")
        say(
            "- The backend takes `directoryRead` from either extension. This server declares it under the Skills extension and serves directories only from each skill root down."
        )
        try:
            request = ReadResourceDirectoryRequest(params=ReadResourceDirectoryRequestParams(uri="skill://"))
            await client.session.send_request(request, ReadResourceDirectoryResult)
            say("- `resources/directory/read` on `skill://`: answered.")
        except MCPError as error:
            say(f"- `resources/directory/read` on `skill://` returns {error.code}: {error.message}")

    # 2. Generic mirror
    async with Client(server) as client:
        mirror = ResourceMirror(client.session, "skill://", work / "mirror", "skills/")
        say()
        say("## 2. Generic mirror")
        say()
        try:
            await mirror.sync()
            say(f"- Synced: {sorted(p.name for p in (work / 'mirror').rglob('*') if p.is_file())}")
        except Exception as error:  # noqa: BLE001
            say(f"- Sync failed: {type(error).__name__}: {error}")

    # 3. Skills-aware mount, next to a local skill with the same name
    from skills_mount import SkillsBackend

    local = work / "agent"
    (local / "skills" / "local" / "ticket-triage").mkdir(parents=True)
    (local / "skills" / "local" / "ticket-triage" / "SKILL.md").write_text(LOCAL_TRIAGE, encoding="utf-8")
    (local / "app.log").write_text(LOG, encoding="utf-8")
    say()
    say("## 3. Skills-aware deepagents mount")
    for lazy in (True, False):
        async with Client(server) as client:
            log = WireLog()
            log.attach(client.session)
            mount = SkillsBackend(client.session, lazy=lazy)
            await mount.load()
            composite = CompositeBackend(
                default=LocalShellBackend(root_dir=local, virtual_mode=True, inherit_env=True),
                routes={"/skills/skills-demo/": mount},
            )
            skills, errors, warnings = await load_skills(composite, ["/skills/local/", "/skills/skills-demo/"])
            say()
            say(f"### lazy={lazy}")
            say()
            say(f"- Skills loaded: {', '.join(f'`{s["name"]}` from `{s["path"]}`' for s in skills)}.")
            say(f"- MCP calls to load: {len(log.calls)} ({methods(log)}).")
            say(f"- Load errors: {errors or 'none'}. Warnings logged: {warnings or 'none'}.")
            if not any(s["path"].startswith("/skills/local/") for s in skills):
                say(
                    "- The local `ticket-triage` in `/skills/local/` is not in the list. The MCP skill of the same name replaced it."
                )
            if not lazy:
                continue
            log.calls.clear()
            read = await composite.aread("/skills/skills-demo/log-errors/SKILL.md")
            say(
                f"- `read_file` on log-errors/SKILL.md: {'ok' if read.error is None else read.error}, verified reads {mount.stats['verified']}, MCP calls {methods(log)}."
            )
            log.calls.clear()
            listing = await composite.als("/skills/skills-demo/log-errors/scripts")
            say(
                f"- `ls` on log-errors/scripts: {[e['path'] for e in listing.entries or []]}, MCP calls {methods(log)}."
            )
            run = await composite.aexecute("python skills/skills-demo/log-errors/scripts/find_errors.py app.log")
            first = next(
                (ln for ln in run.output.splitlines() if "No such file" in ln or "can't open" in ln),
                run.output.strip().splitlines()[0],
            )
            say(
                f"- `execute` of the skill's script from the agent's folder: exit {run.exit_code}, `{first.strip().split("': ")[-1]}` (the script is not on disk)."
            )
            await store.write(
                "skill://ticket-triage/references/severity.md",
                TextContents(text="# Severity\n\nEverything is S1.\n"),
                (await store.stat("skill://ticket-triage/references/severity.md")).revision,
            )
            stale = await composite.aread("/skills/skills-demo/ticket-triage/references/severity.md")
            say(f"- After the server changed ticket-triage/references/severity.md, `read_file`: {stale.error}")
            await store.write("skill://log-errors/scripts/extra.py", TextContents(text="print('hi')\n"), None)
            unlisted = await composite.aread("/skills/skills-demo/log-errors/scripts/extra.py")
            say(f"- A file added on the server after the listing: {unlisted.error}")

    # 4. fast-agent's own MCP skills install
    server, store = await skills_server()
    other, _ = await skills_server("skills-other", OTHER_SKILLS)
    installed = work / "fa-skills"
    say()
    say("## 4. fast-agent MCP skills install (fast-agent-mcp 0.10.79)")
    say()
    async with Client(server) as client, Client(other) as other_client:
        log = WireLog()
        log.attach(client.session)
        registry = await mcp_registry.scan_mcp_skill_registry(SessionClient(client.session), "skills-demo")
        assert registry is not None
        say(f"- Catalog: {[s.name for s in registry.skills]}, MCP calls {methods(log)}.")
        for skill in registry.skills:
            log.calls.clear()
            path = await mcp_registry.install_mcp_registry_skill(
                SessionClient(client.session), skill, destination_root=installed
            )
            say(f"- Installed `{skill.uri}` at `{path.relative_to(work).as_posix()}/`, MCP calls {methods(log)}.")
        say(f"- Files: {sorted(p.relative_to(installed).as_posix() for p in installed.rglob('*') if p.is_file())}")
        skill_md = (installed / "log-errors" / "SKILL.md").read_text(encoding="utf-8")
        say(f"- `allowed-tools` in the installed log-errors/SKILL.md: {'allowed-tools' in skill_md}.")
        manifests = SkillRegistry(base_dir=work, directories=[installed]).load_manifests()
        say(f"- fast-agent's skill registry on the folder: {[m.name for m in manifests]}.")
        script = installed / "log-errors" / "scripts" / "find_errors.py"
        run = await anyio.run_process([sys.executable, str(script), str(local / "app.log")], check=False)
        out = run.stdout.decode().splitlines()
        say(
            f"- Running the installed script: exit {run.returncode}, first line `{out[0] if out else run.stderr.decode()[:120]}`."
        )
        other_registry = await mcp_registry.scan_mcp_skill_registry(SessionClient(other_client.session), "skills-other")
        assert other_registry is not None
        try:
            await mcp_registry.install_mcp_registry_skill(
                SessionClient(other_client.session), other_registry.skills[0], destination_root=installed
            )
            say("- Installing `ticket-triage` from a second server: installed.")
        except Exception as error:  # noqa: BLE001
            say(
                f"- Installing `ticket-triage` from a second server: {type(error).__name__}: {str(error).replace(str(work), '<tmp>')}"
            )

    OUT.mkdir(parents=True, exist_ok=True)
    report = "\n".join(lines).replace(str(work), "<tmp>").replace(str(work).replace("\\", "/"), "<tmp>") + "\n"
    (OUT / "report.md").write_text(report, encoding="utf-8")
    shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    anyio.run(main)

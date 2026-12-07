"""MCP skills mounted as files: the generic mount finds nothing, the skills-aware mount loads and verifies."""

from __future__ import annotations

import pytest
from mcp.client.client import Client
from mcp_ext_filesystems import TextContents

from experiments.skills_check import load_skills
from fixtures.skills_server import skills_server
from mcp_resources_backend import McpResourcesBackend, WireLog
from skills_mount import SkillsBackend

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


async def test_generic_mount_finds_no_skills() -> None:
    server, _ = await skills_server()
    async with Client(server) as client:
        skills, _, _ = await load_skills(McpResourcesBackend(client.session, "skill://"), ["/"])
    assert skills == []


async def test_lazy_mount_loads_the_catalog_with_one_call() -> None:
    server, _ = await skills_server()
    async with Client(server) as client:
        log = WireLog()
        log.attach(client.session)
        mount = SkillsBackend(client.session)
        await mount.load()
        skills, errors, _ = await load_skills(mount, ["/"])
    assert sorted(s["name"] for s in skills) == ["handoff", "log-errors", "ticket-triage"]
    assert errors == []
    assert [c.method for c in log.calls] == ["skills/list"]


async def test_reads_are_verified_against_the_entry() -> None:
    server, store = await skills_server()
    uri = "skill://ticket-triage/references/severity.md"
    async with Client(server) as client:
        mount = SkillsBackend(client.session)
        await mount.load()
        assert (await mount.aread("/ticket-triage/references/severity.md")).error is None
        assert (await mount.aread("/handoff/templates/handoff.md")).error is None
        await store.write(uri, TextContents(text="changed\n"), (await store.stat(uri)).revision)
        stale = await mount.aread("/ticket-triage/references/severity.md")
        await store.write("skill://log-errors/extra.py", TextContents(text="x\n"), None)
        unlisted = await mount.aread("/log-errors/extra.py")
    assert stale.error is not None and "does not match" in stale.error
    assert unlisted.error is not None and "not listed" in unlisted.error
    assert (mount.stats["verified"], mount.stats["verify_failed"], mount.stats["unlisted_refused"]) == (2, 1, 1)


async def test_listings_come_from_the_entry() -> None:
    server, _ = await skills_server()
    async with Client(server) as client:
        log = WireLog()
        mount = SkillsBackend(client.session)
        await mount.load()
        log.attach(client.session)
        root = await mount.als("/")
        inside = await mount.als("/handoff")
        found = await mount.aglob("**/*.py")
    assert [e["path"] for e in root.entries or []] == ["/ticket-triage/", "/log-errors/", "/handoff/"]
    assert sorted(e["path"] for e in inside.entries or []) == ["/handoff/SKILL.md", "/handoff/templates/"]
    assert [m["path"] for m in found.matches or []] == ["/log-errors/scripts/find_errors.py"]
    assert log.calls == []

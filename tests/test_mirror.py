"""The local mirror for shell-first harnesses: pull, push with preconditions, conflicts, read-only."""

from __future__ import annotations

from pathlib import Path

import pytest
from mcp.client.client import Client

from fixtures.servers import content_server, thread_server
from mirror import MINE, ResourceMirror

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


async def test_pull_then_push_an_edit(tmp_path: Path) -> None:
    server, store = await thread_server(revisions=True)
    async with Client(server) as client:
        mirror = ResourceMirror(client.session, "mem://thread", tmp_path, "thread/")
        assert await mirror.sync() == []
        themes = tmp_path / "themes.md"
        themes.write_text(themes.read_text() + "- Safari SSO (a)\n")
        (tmp_path / "notes").mkdir()
        (tmp_path / "notes" / "a.md").write_text("hello\n")
        assert await mirror.sync() == []
    assert "Safari SSO (a)" in await store.text("mem://thread/themes.md")
    assert await store.text("mem://thread/notes/a.md") == "hello\n"
    assert (mirror.stats["updates"], mirror.stats["creates"]) == (1, 1)


async def test_two_mirrors_conflict_and_the_second_redoes(tmp_path: Path) -> None:
    server, store = await thread_server(revisions=True)
    async with Client(server) as a, Client(server) as b:
        mirror_a = ResourceMirror(a.session, "mem://thread", tmp_path / "a", "thread/")
        mirror_b = ResourceMirror(b.session, "mem://thread", tmp_path / "b", "thread/")
        await mirror_a.sync()
        await mirror_b.sync()
        file_a, file_b = tmp_path / "a" / "themes.md", tmp_path / "b" / "themes.md"
        file_b.write_text(file_b.read_text() + "- export timeouts (b)\n")
        assert await mirror_b.sync() == []
        file_a.write_text(file_a.read_text() + "- Safari SSO (a)\n")
        notes = await mirror_a.sync()
        assert len(notes) == 1 and notes[0].startswith("Conflict: thread/themes.md")
        assert "export timeouts (b)" in file_a.read_text()
        assert "Safari SSO (a)" in (tmp_path / "a" / f"themes.md{MINE}").read_text()
        file_a.write_text(file_a.read_text() + "- Safari SSO (a)\n")
        assert await mirror_a.sync() == []
        assert await mirror_b.sync() == [
            "thread/themes.md was changed by someone else. The local file now has their version."
        ]
    final = await store.text("mem://thread/themes.md")
    assert "Safari SSO (a)" in final and "export timeouts (b)" in final
    assert file_b.read_text() == final


async def test_read_only_server_refuses_and_restores(tmp_path: Path) -> None:
    server, store = await content_server(revisions=True)
    async with Client(server) as client:
        mirror = ResourceMirror(client.session, "mem://content", tmp_path, "content/")
        await mirror.sync()
        ticket = tmp_path / "tickets" / "T-101.md"
        ticket.write_text(ticket.read_text().replace("owner: unassigned", "owner: sam"))
        (tmp_path / "tickets" / "T-103.md").unlink()
        notes = await mirror.sync()
    assert any("T-101.md is read-only" in n for n in notes)
    assert any("T-103.md is read-only" in n for n in notes)
    assert "owner: unassigned" in ticket.read_text()
    assert (tmp_path / "tickets" / "T-103.md").exists()
    assert "owner: sam" in (tmp_path / "tickets" / f"T-101.md{MINE}").read_text()
    assert "owner: unassigned" in await store.text("mem://content/tickets/T-101.md")


async def test_pull_without_revisions_in_reads(tmp_path: Path) -> None:
    server, _ = await content_server()
    async with Client(server) as client:
        mirror = ResourceMirror(client.session, "mem://content", tmp_path, "content/")
        await mirror.sync()
        await mirror.sync()
    assert sorted(p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*.md")) == [
        "tickets/T-101.md",
        "tickets/T-102.md",
        "tickets/T-103.md",
        "tickets/archive/T-090.md",
    ]
    # The second sync found every listed revision unchanged and read nothing.
    assert mirror.stats["reads"] == 5

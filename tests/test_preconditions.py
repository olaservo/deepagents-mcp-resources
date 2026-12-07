"""The revision the backend checks on write and delete, the cache after watching() ends, and error text."""

from __future__ import annotations

import pytest
from mcp.client.client import Client
from mcp_ext_filesystems import TextContents

from fixtures.servers import ReadableStore, thread_server, wg_server
from mcp_resources_backend import CHANGED_SINCE_READ, McpResourcesBackend

pytestmark = pytest.mark.anyio

THEMES = "mem://thread/themes.md"


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


async def other_writer_appends(store: ReadableStore, uri: str, line: str) -> None:
    stat = await store.stat(uri)
    await store.write(uri, TextContents(text=await store.text(uri) + line, mime_type="text/markdown"), stat.revision)


async def test_grep_does_not_vouch_for_a_stale_read() -> None:
    server, store = await thread_server(revisions=True)
    async with Client(server) as client:
        backend = McpResourcesBackend(client.session, "mem://thread")
        read = await backend.aread("/themes.md")
        await other_writer_appends(store, THEMES, "- export timeouts (b)\n")
        await backend.agrep("Themes", "/")
        stale = read.file_data["content"] + "- Safari SSO (a)\n"  # type: ignore[index]
        result = await backend.awrite("/themes.md", stale)
    assert result.error == CHANGED_SINCE_READ
    assert "export timeouts (b)" in await store.text(THEMES)


async def test_delete_is_conditional_on_the_read() -> None:
    server, store = await thread_server(revisions=True)
    async with Client(server) as client:
        backend = McpResourcesBackend(client.session, "mem://thread")
        await backend.aread("/themes.md")
        await other_writer_appends(store, THEMES, "- export timeouts (b)\n")
        refused = await backend.adelete("/themes.md")
        assert refused.error == CHANGED_SINCE_READ
        assert "export timeouts (b)" in await store.text(THEMES)
        await backend.aread("/themes.md")
        deleted = await backend.adelete("/themes.md")
    assert deleted.error is None


async def test_leaving_watching_makes_the_cache_revalidate() -> None:
    server, store = await thread_server()
    async with Client(server) as client:
        backend = McpResourcesBackend(client.session, "mem://thread", cache=True)
        async with backend.watching():
            await backend.aread("/themes.md")
        await other_writer_appends(store, THEMES, "- export timeouts (b)\n")
        text = (await backend.aread("/themes.md")).file_data["content"]  # type: ignore[index]
    assert "export timeouts (b)" in text
    assert backend.stats["hits"] == 0


async def test_overwriting_an_unread_file_keeps_its_mime_type() -> None:
    server, store = await wg_server()
    async with Client(server) as client:
        backend = McpResourcesBackend(client.session, "mem://tickets")
        result = await backend.awrite("/T-101.md", "# T-101\n")
    assert result.error is None
    assert (await store.stat("mem://tickets/T-101.md")).resource.mime_type == "text/markdown"


async def test_read_errors_carry_no_prefix_deepagents_adds_its_own() -> None:
    server, _ = await wg_server()
    async with Client(server) as client:
        backend = McpResourcesBackend(client.session, "mem://tickets")
        result = await backend.aread("/missing.md")
    assert result.error == "File '/missing.md' not found"

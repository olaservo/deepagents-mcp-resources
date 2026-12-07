"""A read-only deepagents mount of an MCP Skills server, aware of the Skills extension (ext-skills beta).

`McpResourcesBackend` mounts a resource tree by listing directories. A Skills server lists no directory above a
skill root, so the generic backend cannot find the skills. `SkillsBackend` finds them with `skills/list` and:

- Lays each skill out at `/<name>/`, one level deep, which is where deepagents' `SkillsMiddleware` looks. A
  prefixed skill such as `skill://acme/support/handoff` appears at `/handoff/`. Mount it at a path that names the
  server, such as `/skills/<server>/`, so the path encodes the server (spec, "Skill URIs").
- Answers `ls`, `glob` and `grep` listings from each entry's `resources`, with no MCP call.
- Checks each file it reads against the entry's digest and size, and refuses files the entry does not list.
- With `lazy=True`, answers deepagents' startup download of each `SKILL.md` with frontmatter rebuilt from the
  entry, so loading the catalog makes no read. `read_file` on `SKILL.md` fetches the real file.

Skills with `"dynamic"` resources and names that repeat within the server are skipped and recorded in `problems`.
"""

from __future__ import annotations

import base64
import hashlib

import yaml
from deepagents.backends.protocol import FileDownloadResponse, FileInfo, LsResult
from deepagents.backends.utils import FileData
from fast_agent.mcp.skills_extension import ListSkillsRequest, ListSkillsRequestParams, ListSkillsResult, SkillEntry
from mcp.client.session import ClientSession
from mcp.shared.exceptions import MCPError
from mcp_types import Resource

from mcp_resources_backend import McpResourcesBackend


class SkillChanged(MCPError):
    """A read did not match the held entry. Not INVALID_PARAMS, so `read_file` shows the message."""

    def __init__(self, uri: str, message: str) -> None:
        super().__init__(code=-32099, message=f"{uri}: {message}")


class SkillsBackend(McpResourcesBackend):
    def __init__(self, session: ClientSession, *, lazy: bool = True) -> None:
        super().__init__(session, "skill://")
        self._lazy = lazy
        self.entries: dict[str, SkillEntry] = {}
        self._roots: dict[str, str] = {}
        self._manifest: dict[str, tuple[str, int]] = {}
        self.problems: list[str] = []

    async def load(self) -> None:
        """Fetch the catalog with `skills/list`, following `nextCursor`."""
        entries: list[SkillEntry] = []
        cursor: str | None = None
        while True:
            page = await self._session.send_request(
                ListSkillsRequest(params=ListSkillsRequestParams(cursor=cursor)), ListSkillsResult
            )
            entries.extend(page.skills)
            if page.next_cursor is None:
                break
            cursor = page.next_cursor
        names = [e.frontmatter["name"] for e in entries]
        for entry, name in zip(entries, names, strict=True):
            if names.count(name) > 1:
                self.problems.append(f"{entry.uri}: name {name!r} repeats in this server's listing, skipped")
            elif entry.resources == "dynamic":
                self.problems.append(f"{entry.uri}: dynamic resources cannot be verified, skipped")
            else:
                self.entries[name] = entry
                self._roots[name] = entry.uri.removesuffix("/SKILL.md")
                for resource in entry.resources:
                    self._manifest[resource.uri] = (resource.digest, resource.size)

    @property
    def writable(self) -> bool:
        return False

    # Paths: /<name>/<file path> <-> <skill root>/<file path>

    def _uri(self, path: str) -> str:
        rel = path.strip("/")
        name, _, rest = rel.partition("/")
        root = self._roots.get(name)
        if root is None:
            return f"skill://{rel}"
        return f"{root}/{rest}" if rest else root

    def _path(self, uri: str) -> str | None:
        for name, root in self._roots.items():
            if uri == root:
                return f"/{name}"
            if uri.startswith(root + "/"):
                return f"/{name}/{uri[len(root) + 1 :]}"
        return None

    # Listings from the entries

    async def als(self, path: str) -> LsResult:
        base = path.strip("/")
        if not base:
            return LsResult(entries=[FileInfo(path=f"/{name}/", is_dir=True) for name in self._roots])
        files = [p for uri in self._manifest if (p := self._path(uri)) is not None]
        entries: dict[str, FileInfo] = {}
        for file_path in files:
            if not file_path.startswith(f"/{base}/"):
                continue
            head, _, rest = file_path[len(base) + 2 :].partition("/")
            child = f"/{base}/{head}"
            if rest:
                entries.setdefault(child, FileInfo(path=child + "/", is_dir=True))
            else:
                entries[child] = FileInfo(path=child, is_dir=False, size=self._manifest[self._uri(child)][1])
        if not entries:
            return LsResult(error=f"Error: Directory '{path}' not found")
        return LsResult(entries=list(entries.values()))

    async def _files_under(self, path: str | None) -> dict[str, Resource]:
        base = "/" + (path or "/").strip("/")
        files = {}
        for uri in self._manifest:
            file_path = self._path(uri)
            if file_path is not None and (base == "/" or file_path == base or file_path.startswith(base + "/")):
                files[file_path] = Resource(uri=uri, name=uri.rsplit("/", 1)[-1])
        return files

    # Verified reads

    @property
    def _range_read(self) -> bool:
        # A partial read cannot be checked against the entry's digest, so every read is whole.
        return False

    async def _fetch_rev(self, path: str) -> tuple[FileData, str | None, str | None]:
        uri = self._uri(path)
        expected = self._manifest.get(uri)
        if expected is None:
            self.stats["unlisted_refused"] += 1
            raise SkillChanged(uri, "not listed in the skill's entry. The skill may have changed on the server.")
        data, revision, mime_type = await super()._fetch_rev(path)
        raw = base64.b64decode(data["content"]) if data["encoding"] == "base64" else data["content"].encode()
        if len(raw) != expected[1] or "sha256:" + hashlib.sha256(raw).hexdigest() != expected[0]:
            self.stats["verify_failed"] += 1
            raise SkillChanged(uri, "content does not match the skill's entry. The skill changed on the server.")
        self.stats["verified"] += 1
        return data, revision, mime_type

    async def adownload_files(self, paths: list[str]) -> list[FileDownloadResponse]:
        if not self._lazy:
            return await super().adownload_files(paths)
        responses = []
        for path in paths:
            name, _, rest = path.strip("/").partition("/")
            entry = self.entries.get(name)
            if entry is not None and rest == "SKILL.md":
                self.stats["skill_md_from_entry"] += 1
                head = yaml.safe_dump(entry.frontmatter, sort_keys=False, allow_unicode=True)
                responses.append(FileDownloadResponse(path=path, content=f"---\n{head}---\n".encode()))
            else:
                responses.extend(await super().adownload_files([path]))
        return responses

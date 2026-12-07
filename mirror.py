"""Mirror an MCP resource subtree into a local folder, and write local changes back with revision preconditions.

For harnesses whose agents work through a shell and local file tools. The agent edits ordinary files. `sync()`
pushes what changed since the last sync, then pulls what changed on the server, and returns notes for the agent.

- Push: a changed file is written with `ifMatch` on the revision it was pulled at, a new file with
  `ifNoneMatch: "*"`, and a removed file is deleted with `ifMatch`.
- Pull: one `resources/directory/read` per directory. Files whose listed revision differs from the manifest are
  read again, unless the local copy changed too.
- Conflict: the file gets the server's current version and the agent's version is kept next to it as
  `<name>.mine`, which is never synced. Refused (`notSupported`): the file goes back to the server's version, and
  the agent's version is kept as `<name>.mine`.
"""

from __future__ import annotations

import hashlib
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

from mcp.client.session import ClientSession
from mcp.shared.exceptions import MCPError
from mcp_ext_filesystems import (
    REVISION_META_KEY,
    AlreadyExists,
    OperationNotSupported,
    ResourceNotFound,
    ResourceOperationsClient,
    RevisionMismatch,
    TextContents,
)
from mcp_ext_filesystems.wire import DIRECTORY_MIME_TYPE
from mcp_types import TextResourceContents

MINE = ".mine"


class _NotText(Exception):
    pass


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@dataclass
class _Entry:
    revision: str
    digest: str
    mime_type: str | None = None


@dataclass
class ResourceMirror:
    session: ClientSession
    root: str
    """Root URI without a trailing slash, for example `mem://thread`."""
    local: Path
    name: str = ""
    """How notes name this mirror, for example `thread/`."""
    manifest: dict[str, _Entry] = field(default_factory=dict)
    stats: Counter[str] = field(default_factory=Counter)
    skipped: set[str] = field(default_factory=set)
    """Server files that are not text, left out of the mirror."""

    def __post_init__(self) -> None:
        self._ops = ResourceOperationsClient(self.session)
        self._reads_carry_revision: bool | None = None
        self.local.mkdir(parents=True, exist_ok=True)

    def _uri(self, rel: str) -> str:
        return f"{self.root}/{rel}"

    def _path(self, rel: str) -> Path:
        return self.local / rel

    def _show(self, rel: str) -> str:
        return f"{self.name}{rel}"

    def _local_files(self) -> dict[str, bytes]:
        files: dict[str, bytes] = {}
        for path in self.local.rglob("*"):
            if path.is_file() and not path.name.endswith(MINE):
                # Windows tools write CRLF. Compare and push LF, as the server holds it.
                files[path.relative_to(self.local).as_posix()] = path.read_bytes().replace(b"\r\n", b"\n")
        return files

    # Server side

    async def _listing(self) -> dict[str, tuple[str | None, str | None]]:
        """Every file under the root: relative path to (listed revision, MIME type). A missing root is empty."""
        files: dict[str, tuple[str | None, str | None]] = {}
        pending = [self.root]
        while pending:
            uri = pending.pop()
            try:
                children = await self._ops.read_directory(uri)
            except ResourceNotFound:
                if uri == self.root:
                    break
                raise
            for resource in children:
                if resource.mime_type == DIRECTORY_MIME_TYPE:
                    pending.append(resource.uri)
                else:
                    rel = resource.uri[len(self.root) + 1 :]
                    files[rel] = ((resource.meta or {}).get(REVISION_META_KEY), resource.mime_type)
        self.stats["listings"] += 1
        return files

    async def _fetch(self, rel: str) -> tuple[bytes, str, str | None]:
        """Contents, revision and MIME type. Stat first once reads are known to carry no revision."""
        uri = self._uri(rel)
        revision = None
        if self._reads_carry_revision is False:
            revision = (await self._ops.stat(uri)).revision
        result = await self.session.read_resource(uri)
        contents = result.contents[0]
        if revision is None:
            revision = (contents.meta or {}).get(REVISION_META_KEY)
            self._reads_carry_revision = revision is not None
        if revision is None:
            revision = (await self._ops.stat(uri)).revision
            result = await self.session.read_resource(uri)
            contents = result.contents[0]
        self.stats["reads"] += 1
        if not isinstance(contents, TextResourceContents):
            raise _NotText(rel)
        return contents.text.encode(), revision, contents.mime_type

    async def _take_server_copy(self, rel: str) -> bool:
        """Put the server's current version in the local file. False if the server no longer has it.

        A binary file is not copied. It is recorded in `skipped` and left out of the mirror.
        """
        try:
            data, revision, mime_type = await self._fetch(rel)
        except _NotText:
            self.manifest.pop(rel, None)
            self.skipped.add(rel)
            return True
        except MCPError:
            self.manifest.pop(rel, None)
            return False
        path = self._path(rel)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        # Digest what _local_files will read back, with CRLF as LF, so an unchanged file is not pushed.
        self.manifest[rel] = _Entry(revision, _digest(data.replace(b"\r\n", b"\n")), mime_type)
        return True

    def _keep_mine(self, rel: str, data: bytes) -> str:
        mine = self._path(rel + MINE)
        mine.parent.mkdir(parents=True, exist_ok=True)
        mine.write_bytes(data)
        return self._show(rel + MINE)

    # Sync

    async def pull(self) -> list[str]:
        notes: list[str] = []
        first = not self.manifest
        listed = await self._listing()
        local = self._local_files()
        for rel, (revision, _) in sorted(listed.items()):
            if rel in self.skipped:
                continue
            entry = self.manifest.get(rel)
            if entry is not None and revision is not None and revision == entry.revision:
                continue
            here = local.get(rel)
            if entry is None and here is None:
                await self._take_server_copy(rel)
                if rel in self.skipped:
                    notes.append(f"{self._show(rel)} is not text, so it is not in the local folder.")
                elif not first:
                    notes.append(f"{self._show(rel)} was created by someone else and is now here.")
                continue
            if entry is not None and (here is None or _digest(here) == entry.digest):
                await self._take_server_copy(rel)
                notes.append(f"{self._show(rel)} was changed by someone else. The local file now has their version.")
                continue
            # Changed on both sides, or created on both sides: the next push reports the conflict.
        for rel in sorted(set(self.manifest) - set(listed)):
            entry = self.manifest.pop(rel)
            here = local.get(rel)
            if here is None:
                continue
            self._path(rel).unlink()
            if _digest(here) == entry.digest:
                notes.append(f"{self._show(rel)} was deleted by someone else.")
            else:
                # Deleted there, changed here. Keep the agent's version aside so the next push does not recreate it.
                self.stats["conflicts"] += 1
                mine = self._keep_mine(rel, here)
                notes.append(
                    f"Conflict: {self._show(rel)} was deleted by someone else after you changed it. Yours is in {mine}."
                )
        return notes

    async def push(self) -> list[str]:
        notes: list[str] = []
        local = self._local_files()
        for rel, data in sorted(local.items()):
            entry = self.manifest.get(rel)
            digest = _digest(data)
            if entry is not None and digest == entry.digest:
                continue
            uri = self._uri(rel)
            try:
                text = data.decode()
            except UnicodeDecodeError:
                notes.append(f"{self._show(rel)} is not UTF-8 text, so it was not saved to the server.")
                continue
            contents = TextContents(text=text, mime_type=entry.mime_type if entry else None)
            try:
                if entry is None:
                    result = await self._ops.write(uri, contents, if_none_match="*")
                    self.stats["creates"] += 1
                else:
                    result = await self._ops.write(uri, contents, if_match=entry.revision)
                    self.stats["updates"] += 1
            except (RevisionMismatch, AlreadyExists, ResourceNotFound):
                self.stats["conflicts"] += 1
                mine = self._keep_mine(rel, data)
                if await self._take_server_copy(rel):
                    notes.append(
                        f"Conflict: {self._show(rel)} was changed by someone else before your change was saved. "
                        f"The file now has their version. Yours is in {mine}. Redo your change on the file."
                    )
                else:
                    notes.append(f"Conflict: {self._show(rel)} was deleted by someone else. Yours is in {mine}.")
                continue
            except OperationNotSupported:
                self.stats["refused"] += 1
                mine = self._keep_mine(rel, data)
                restored = entry is not None and await self._take_server_copy(rel)
                if not restored:
                    self._path(rel).unlink()
                notes.append(
                    f"{self._show(rel)} is read-only on the server, so your change was not saved there. "
                    f"The file is back to the server's version. Yours is in {mine}."
                )
                continue
            self.manifest[rel] = _Entry(result.revision, digest, contents.mime_type)
        for rel in sorted(set(self.manifest) - set(local)):
            entry = self.manifest[rel]
            try:
                await self._ops.delete(self._uri(rel), if_match=entry.revision)
                self.stats["deletes"] += 1
                del self.manifest[rel]
            except (RevisionMismatch, ResourceNotFound):
                self.stats["conflicts"] += 1
                await self._take_server_copy(rel)
                notes.append(
                    f"Conflict: {self._show(rel)} was changed by someone else, so it was not deleted. It is back."
                )
            except OperationNotSupported:
                self.stats["refused"] += 1
                await self._take_server_copy(rel)
                notes.append(f"{self._show(rel)} is read-only on the server, so it was not deleted. It is back.")
        return notes

    async def sync(self) -> list[str]:
        """Push local changes, then pull the server's. Returns notes for the agent."""
        self.stats["syncs"] += 1
        return [*await self.push(), *await self.pull()]

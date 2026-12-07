# deepagents over MCP Resources

An agent's file tools, backed by an MCP server's resources. `McpResourcesBackend` serves [deepagents](https://github.com/langchain-ai/deepagents)' `ls`, `read_file`, `grep`, `glob`, `write_file`, `edit_file` and `delete` from MCP resources, with no changes to deepagents:

```python
backend = CompositeBackend(
    default=StateBackend(),
    routes={"/tickets/": McpResourcesBackend(session, "mem://tickets")},
)
agent = create_deep_agent(model=model, backend=backend)
```

On a server with only core `resources/list` and `resources/read` the mount is read-only. On a server with the [Resource operations](https://github.com/modelcontextprotocol/experimental-ext-filesystems/blob/main/docs/proposals/resource-operations.md) extension proposed by the [MCP Filesystems Working Group](https://github.com/modelcontextprotocol/experimental-ext-filesystems), writes, edits and deletes go through `resources/write` and `resources/delete` with revision preconditions.

This is an experiment, built to see what that proposal looks like from an agent framework, not a library. It also has a local-mirror version for fast-agent and a skills-aware mount for the MCP Skills extension. [openai/mcpfs](https://github.com/openai/mcpfs) does something related at the operating-system level: it mounts MCP servers as a read-only filesystem over FUSE.

## What it showed

On in-process test servers, with a scripted model and with `claude-opus-5-5`:

- A five-line `read_file` fetches the whole file: 3,475 bytes on the wire for a 312-character result. With a line-range read (`resources/range/read`, an addition tried here) it was 526 bytes. In every live run the model read whole files anyway.
- An edit takes three calls, `stat`, `read` and `write`, because read results carry no revision. With the revision in read results it takes two.
- With two agents sharing a file, the revision preconditions caught real write conflicts in every cache run. The backend reread and retried, and the model never saw them. No write overwrote another agent's change. Combined with deepagents' stale same-turn read (below), the hidden retry made one agent think its edit was lost and add it again.
- Agents found out a folder was read-only only by trying to write to it. The proposal has no way to say so up front yet.
- Per-URI subscriptions meant a new `subscriptions/listen` stream for each newly cached file, five per agent. The fast-agent mirror polls instead, at 33 to 58 MCP calls per agent on the read-only folder against 10 to 20 for the deepagents mount.
- An `edit_file` and a `read_file` on the same file in one turn can return the old file. That comes from deepagents, which does the same on its own backends ([deepagents#6983](https://github.com/langchain-ai/deepagents/issues/6983)).
- A generic mount finds no skills on a Skills server, which serves directories only from each skill root down. A skills-aware mount loads the catalog in one `skills/list` call and checks each file against its digest.

## Layout

- `mcp_resources_backend.py`: the backend, and `WireLog`, which records each request and the size of its result.
- `mirror.py`: `ResourceMirror`, which copies a resource subtree into a local folder and syncs changes back, for agents that work through a shell.
- `skills_mount.py`: `SkillsBackend`, a read-only deepagents mount of an MCP Skills server.
- `fixtures/`: the test servers. `servers.py` serves the same files on a plain server and a server with the extension, plus the read-only and shared servers for the two-agent runs. `skills_server.py` serves three skills.
- `experiments/`: the runs, each started with `uv run python -m experiments.<name>`.
  - `scripted`: one task on each server with a fake model that plays back fixed tool calls. No API calls.
  - `live`: the same task with `claude-opus-5-5`. Needs `ANTHROPIC_API_KEY`.
  - `two_agents`: two agents at once, each with a read-only `/content/`, a shared `/thread/` and a private `/task/`, both adding to `/thread/themes.md`. `--mode cache` or `--mode plain`, and `--reads` for the read additions. The layout is from slide 15 of the AGNTCon talk [The Unix Philosophy for AI Agents](https://hosted-files.sched.co/agntconmcpconeu26/eb/The%20Unix%20Philosophy%20for%20AI%20Agents%20-%20Filesystems%20as%20the%20Context%20Primitive%20-%202026-09-16.pdf#page=15). Needs `ANTHROPIC_API_KEY`.
  - `two_agents_fast_agent`: the same layout with two fast-agent agents on local mirrors. Needs `ANTHROPIC_API_KEY`.
  - `same_turn`: one scripted turn with `edit_file` then `read_file` on the same file, on deepagents' own backends and this one. No API calls.
  - `skills_check`: the generic mount, the mirror, the skills-aware mount and fast-agent's own skills install on one Skills server. No API calls.
- `tests/`: the backend, reads, mirror, skills and two-agent behaviour, with no API calls.

Results go to `runs/`, which is not committed.

## Run

```bash
uv sync
uv run pytest
uv run python -m experiments.scripted
```

Requires Python 3.12 or later. The WG's prototype SDK (`python/sdk/` in the WG repo) is a git dependency in `pyproject.toml`, pinned to a commit on the [`sdk/read-revision-range-read`](https://github.com/modelcontextprotocol/experimental-ext-filesystems/tree/sdk/read-revision-range-read) branch. That branch adds the two read additions below, on top of a client fix from [`sdk/directory-read-either-extension`](https://github.com/modelcontextprotocol/experimental-ext-filesystems/tree/sdk/directory-read-either-extension). Neither is merged yet, and the pin should move to a commit on the WG's `main` once they are.

## Details

"The proposal" is the WG's [Resource operations strawman](https://github.com/modelcontextprotocol/experimental-ext-filesystems/blob/main/docs/proposals/resource-operations.md), and PS*n* is one of its [problem statements](https://github.com/modelcontextprotocol/experimental-ext-filesystems/blob/main/docs/problem-statements.md).

### How each tool maps

| Tool | Core MCP only | With Resource operations |
| :--- | :--- | :--- |
| `ls` | `resources/list`, filtered by prefix | `resources/directory/read` |
| `read_file` | `resources/read` of the whole resource, sliced to the requested lines | Same, or `resources/range/read` for just those lines when the server advertises `rangeRead` |
| `grep` | List, then `resources/read` of every candidate file | Walk with `resources/directory/read`, then read every candidate |
| `glob` | `resources/list`, matched locally | Walk with `resources/directory/read`, matched locally |
| `write_file` | Refused | On a file the agent read or wrote, when the backend knows its revision: `resources/write` with `ifMatch` on that revision. Otherwise `ifNoneMatch: "*"`, and if the file exists, write again with `ifMatch` set to the `currentRevision` from the error |
| `edit_file` | Refused | `resources/read`, replace, `resources/write` with `ifMatch` on the revision in the read result. Without one, `resources/stat` first. Retries on `revisionMismatch` |
| `delete` | Refused | `resources/delete` with `ifMatch` on the revision the agent read or wrote. On a file it has not read, `resources/stat` first. A directory is walked and each file deleted |

The backend walks directories when either the Resource operations extension or the Skills extension declares `directoryRead`, as the proposal's Listing section says. It is async only. Run the agent with `ainvoke` or `astream`.

### Read additions

Both are on the pinned SDK branch only, to measure what they save:

- **Revision in read results.** `ResourceStore` gets a `read` method that returns contents and revision together. `fixtures/servers.py`'s `RevisionedReads` serves `resources/read` from the store with the revision in `contents[]._meta`. It overrides `MCPServer.read_resource`, because an extension cannot add per-read `_meta` ("SDK extension points" 3 in the proposal).
- **`resources/range/read`.** `ResourceOperations(range_read=True)` advertises `rangeRead` and serves `{uri, lines: {offset, limit}, ifMatch?}`. The result has the lines, the revision, `totalLines`, `size` and `nextOffset`. `ifMatch` pins a sequence of partial reads to one revision. Lines are what agents' file tools count (PS3 lists bytes, lines and cursors as options).

`wg_server(revisions=True, ranges=True)` turns both on. The experiments run it as the `wg-reads` server, next to `plain` and `wg`.

### Cache

With `McpResourcesBackend(session, root, cache=True)` the backend keeps each file it reads or writes, with its revision:

- A cold read is `resources/stat` then `resources/read`, because read results carry no revision.
- Inside `async with backend.watching():`, a `subscriptions/listen` stream marks an entry stale when the server sends `notifications/resources/updated` for it. A fresh entry is served with no request. Outside `watching()`, or once stale, an entry is revalidated with `resources/stat`.
- `edit_file` writes against the cached revision with no `stat`. On `revisionMismatch` it drops the entry and retries on the current file.
- `write_file` on a file the agent has read uses `ifMatch` with that revision, and on mismatch tells the model to read the file again. On a file it has not read, it overwrites as above.

Subscriptions are per URI and a stream's filter is fixed when it opens, so each newly cached file opens a stream for the larger set and closes the old one.

### fast-agent: a local mirror

fast-agent agents list and search files with their shell, so `mirror.py` mounts resources the other way round. `ResourceMirror` copies a resource subtree into a local folder and records each file's revision. The agent uses its shell and file tools on the copy. `sync()` writes changed files back with `ifMatch`, creates new ones with `ifNoneMatch: "*"`, deletes with `ifMatch`, then lists each directory and reads files whose listed revision changed. On a conflict the file gets the server's version and the agent's is kept as `<name>.mine`. On `notSupported` the file goes back to the server's version, with the agent's kept the same way. `experiments/two_agents_fast_agent.py` syncs after each batch of tool calls and adds any notes to the tool results.

### Skills as files

`fixtures/skills_server.py` serves three skills under the [Skills extension](https://github.com/modelcontextprotocol/ext-skills) (`skills/list`, `skills/get`, `resources/directory/read`). It serves directories only from each skill root down, so the generic backend and mirror find no skills on it. `SkillsBackend` finds skills with `skills/list`, lays each out at `/<name>/` for deepagents' `SkillsMiddleware`, answers listings from each entry, checks reads against the entry's digests, and can load the catalog with one call. `experiments/skills_check.py` compares it with the generic backend, the mirror and fast-agent's own MCP skills install.

## License

Apache License 2.0. See [LICENSE](LICENSE).

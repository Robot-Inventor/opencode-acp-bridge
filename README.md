# opencode-acp-bridge

> This project was forked from [gaojunran/opencode-acp-bridge](https://github.com/gaojunran/opencode-acp-bridge)

A Rust [ACP](https://agentclientprotocol.com) agent that connects Zed (or any
ACP v1 client) to one **shared** opencode server over its HTTP API — instead
of letting each editor window spawn its own private `opencode serve`.

- **One shared server** — every window attaches to the same `opencode serve`:
  the same sessions, the same state, and turns started anywhere (TUI included)
  stream live into every open thread
- **Small and fast** — a single tokio + reqwest binary (~10–20 MB RSS per
  window, millisecond startup) instead of a ~255 MB private server with ~8 s
  cold start per window
  ([opencode PR #52075](https://github.com/anomalyco/opencode/pull/52075))
- **Built for Zed's thread UI** — native diff cards with "Go to File",
  subagent cards with embedded transcripts, permission previews, form cards,
  tool-kind icons, and a context-usage ring
- **Wire-faithful** — the opencode 2.5.1 HTTP/SSE contract is
  captured in [`docs/opencode-api.md`](docs/opencode-api.md) and drives the
  mapping layer

## Install

With [mise](https://mise.jdx.dev):

```sh
mise use -g github:Robot-Inventor/opencode-acp-bridge
```

Prebuilt binaries for Linux (gnu/musl, x64/arm64), macOS (x64/arm64), and
Windows are attached to each
[release](https://github.com/Robot-Inventor/opencode-acp-bridge/releases) (plus
`SHA256SUMS`); mise puts the binary on its PATH shim
(`~/.local/share/mise/shims/opencode-acp-bridge` by default).

From source (stable Rust):

```sh
cargo build --release
```

## Configure Zed

The bridge connects to the shared OpenCode server and starts it when needed.
The default setup does not require credentials in the Zed config:

```jsonc
{
  "agent_servers": {
    "OpenCode": {
      "command": {
        // adjust to your install location (mise shim shown)
        "path": "~/.local/share/mise/shims/opencode-acp-bridge"
      }
    }
  }
}
```

Zed starts one bridge process per project window; all of them connect to the
same server.

To pin a specific server instead, pass the URL and password explicitly:

```jsonc
{
  "agent_servers": {
    "OpenCode": {
      "command": {
        "path": ".../opencode-acp-bridge",
        "args": ["--attach", "http://127.0.0.1:44041"],
        "env": { "OPENCODE_PASSWORD": "<server password>" }
      }
    }
  }
}
```

## Connection

| Mode | Server URL | Password |
| --- | --- | --- |
| default (no flags) | `~/.config/opencode/service.json` — `{port, password, hostname}`, with `0.0.0.0` mapped to `127.0.0.1`. If `port` is omitted, the OpenCode service default is used (`28894` on Windows, `49374` on macOS/Linux). If the file is absent, the `OPENCODE_URL` env var is used. | from the file, or the `OPENCODE_PASSWORD` / `OPENCODE_SERVER_PASSWORD` env |
| `--attach <url>` | the given URL | `OPENCODE_PASSWORD` / `OPENCODE_SERVER_PASSWORD` env (required) |
| `OPENCODE_URL` env | the given URL (fallback when no service file exists) | same env vars |

A present-but-broken service file is surfaced as-is (never masked by the env
fallback). The server is probed
at `initialize` (`GET /api/config`) and failures are classified — unreachable,
credentials rejected, HTTP status — with the connection source named in the
message.

### Automatic server start

When the probe finds the server unreachable and the connection comes from the
service file (or nothing is configured at all), the bridge starts the shared
daemon itself — `opencode serve --service`, the same command opencode's own
SDK uses — and adopts the connection from its registration file
(`$XDG_STATE_HOME/opencode/service.json`, defaulting to
`~/.local/state/opencode/service.json`). The daemon outlives the bridge, so later
windows find it already running; concurrent starts settle through
opencode's single-writer lease. The wait is capped at 30 s. An `--attach` or
`OPENCODE_URL` target is never started (the bridge must not silently replace
an explicitly named server), and neither are credentials-rejected or
broken-config setups — a running daemon cannot fix those. Every connection
or start failure reaches the ACP client as an initialize error; mid-session
connect failures (server died between turns) restart the daemon and retry
the failed call once, gated on `is_connect` so a prompt is never delivered
twice. A retried prompt subscribes to events again before sending.

Logs go to stderr (Zed collects them in its per-agent debug log; level from
`RUST_LOG`, default `info`). Exit codes: `0` normal, `1` ACP transport failure,
`2` usage error. OpenCode connection failures surface as ACP errors.

## Options

All of these are off by default:

| Flag | Effect |
| --- | --- |
| `--no-aft` | Disable the aft tool-call hoist adaptations (file/image content passthrough in tool results). Diff extraction stays enabled — `filediff`/`diff` are dialect-neutral and work either way. |
| `--zed-git-add` | Turn-scoped staging: at each user prompt, `git add --` the paths the previous turn changed (see *Turn-scoped staging* under Features). |
| `--show-synthetic` | Render server-injected `synthetic` inbox messages (background bash completions, subagent-completion notifications) as user chunks, live and on replay. Never affects staging. |
| `--shell-terminal` | Stream bash/shell output into an embedded display-only terminal card (≈1 s polling until the call ends). The card takes vertical space, so it is opt-in. |
| `--toks` | Append a footer to each completed turn — a horizontal rule and the OpenCode TUI-style rate (`*112.8 tok/s*`, one decimal, output + reasoning tokens over the provider-active time of the turn's steps). Display-only: the footer lives in the client view, not the server history, so session reloads do not show it. |
| `--cache-rate` | Append the turn's cache hit rate to the footer — cache reads over the turn's input-side tokens (`*77.8% cache*`, one decimal; fresh input + cache reads + cache writes, with writes counting as misses). `N/A cache` when the provider reports no cache or nothing was sent. Combine with `--toks` to render both on one line (`*112.8 tok/s · 77.8% cache*`). Same display-only footer as `--toks`. |
| `--help` / `--version` | Usage / version. |

## Features

### Sessions & streaming

- **Full session surface** — create, reopen with full history replay, list,
  delete, close (bridge-local cancellation + unregister), and fork (native
  opencode fork with full-transcript copy). Zed's *Import External Agent
  Threads* lists the server's sessions via `session/list` and imports them as
  archived threads that replay on open.
- **Client system prompts** (`sessionCapabilities.systemPrompt`, append mode
  only) — a `systemPrompt` on `session/new`/`load`/`resume`/`fork` is stored
  as the session's `acp-system-prompt` instruction entry and reaches the
  model at system level from the first step. `override` mode, non-text
  blocks, and content over the server's 256 KiB entry limit are rejected
  with `invalid_params` before any session is created or modified; omitting
  the prompt on load/resume keeps the stored entry.
- **Read-only history preview** (`_session/read`) — a Codex ACP-style
  experiment: streams a stored session's history as ordinary
  `session/update` notifications WITHOUT attaching it — no live sync, no
  work started, no permission ownership — for peeking at a session that is
  open in another window or otherwise not loadable. Advertised as
  `_meta.sessionRead` in `initialize`; the empty response arrives after the
  last replayed update and marks completion. Reading a session that is open
  on the same connection fails with `session_already_open`, unknown sessions
  with `-32002`, and subagent child sessions with `-32602` (they replay as
  part of their parent). Incremental read cursors are not issued: a
  `cursor` `replayFrom` origin fails `invalid_cursor`, while a `start`
  origin performs the same full read.
- **History-only message rewind** (`_session/rewind`) — the Codex ACP
  AIR-extensions request shape (`{sessionId, cursorId}` → `{rewound}` /
  `{rewound:false, reason}`), advertised as the bridge's own top-level
  `_meta.sessionRewind` like `_meta.sessionRead`: requests cut the session at
  a `before/<user message>` cursor and commit it, so same session id, no
  fork, and the working tree stays exactly as the removed turns left it
  (`files:false` on OpenCode's revert API never restores a file). AIR clients
  still will not offer it — the bridge does not emit `_meta.jetbrains.air` or
  the cursor `rewind` flag (the pinned ACP schema has no such field), so a
  client has to call the method explicitly. A running turn or a session the
  server still reports active is refused with `busy`, running background jobs
  with `backgroundWork`, and a revert another frontend has left staged with
  `revertPending` (re-staging there would restore that snapshot's files) —
  nothing is cut in any of those cases. The pending-revert guard is
  best-effort: OpenCode's revert API has no compare-and-swap, so a stage that
  races in from another client is caught by checking the returned boundary
  and abandoned instead of committed. Subagent child sessions, the first
  turn, `after` cursors, and the boundary's own assistant messages are
  rejected with `invalid_params`. On success the bridge drops the session's
  cursor timeline, the `--zed-git-add` pending paths collected from removed
  turns, and undelivered remote prompts. A rewind committed by another
  frontend (TUI `/undo`) resets the same state through
  `session.revert.committed` — immediately, or when the running turn ends if
  it lands mid-turn — and `session/load` / `_session/read` hide the range
  behind a staged revert. ACP has no transcript-truncation update, so an
  editor that did not initiate the rewind keeps its rendered history until it
  reloads.
- **Streaming turns** — text, reasoning (one chunk per part, official-parity
  message ids), and tool calls; cancel maps to `interrupt` with a bounded
  drain of in-flight tools.
- **Client MCP servers** — the MCP servers Zed declares for a project
  (`mcpServers` on `session/new`/`load`/`resume`/`fork`) are hosted by the
  bridge over opencode's experimental client MCP WebSocket: stdio servers are
  spawned locally and relayed, remote HTTP servers are spoken to as a
  Streamable HTTP client (JSON and SSE replies, session and protocol headers,
  the declared headers), and servers the client hosts over the ACP connection
  itself (MCP-over-ACP) are reached with `mcp/message` — the legacy MCP
  handshake opencode's client sends is answered locally because the binding
  has none, requests carry the binding's per-request metadata and the
  session's identity when the session is active on the connection, and
  provider notifications travel back. The socket's lifetime is the
  registration's lifetime, so closing the window or removing the server
  withdraws the tools, and a dropped socket is reopened while opencode
  restarts. opencode exposes the tools to every session of that project
  directory for as long as the window stays open — the TUI and other windows
  included — which is the accepted cost of sharing one server. SSE
  declarations are ignored for now.
- **Live sync of other frontends** — a persistent background listener streams
  turns started elsewhere (the TUI, or any client of the same server) into
  the connected editor: user messages, text/reasoning, tool calls, usage, and
  remote agent/model switches — no reload needed.
- **Editor attachments** — pasted images travel to the server as opencode
  attachments, and each `@`-file reference carries the lines it points at
  (Zed's `#L10:20` range → a `[path:line]` prefix), so the model sees the
  selection rather than just the file; on reload, user-message file chips
  replay as ACP resource links. Unmapped block types degrade to a warning,
  never an error.

### Editing & review

- **Diff blocks on every edit path** — `edit`, `write`, `apply_patch`, and
  plugin-hoisted tools alike, derived from server-side result metadata
  (`filediff` / `files[]`) with faithful trailing-newline reconstruction.
- **"Go to File" on diff cards** — tool calls carry the affected file as an
  ACP location (at running time and on completion), lighting up Zed's
  jump-to-file header.
- **Permission previews** — permission requests carry an inline diff preview
  (when the server provides `metadata.files`) plus the affected paths, so the
  approval card shows what will change.
- **Turn-scoped staging** (`--zed-git-add`) — each finished step's native
  snapshot diff (`step.ended.files`) is collected per root session (a
  subagent's steps accumulate under its parent), and the next user-initiated
  prompt — local or remote — runs `git add --` on exactly those paths before
  the turn starts. Covers `write`/`edit`/`apply_patch` and `bash` (any on-disk
  change in the session directory); only user prompts stage. Paths are
  validated against the local worktree (partial batches are retained, not
  staged; `git add` failures retry 3× and retain for the next prompt), so
  Zed's unstaged-changes view shows only the current turn's changes and your
  own working-tree edits are never touched. Accepted premise: one session at
  a time in a directory — concurrent manual edits within the turn window are
  staged too.

### Conversation UI

- **Tool kinds** — official-parity ACP kinds (`bash`/`shell` → execute,
  `edit`/`write`/`apply_patch` → edit, `read` → read, `grep`/`glob` →
  search, `webfetch` → fetch, `task`/`subagent` → think), so Zed picks the
  right icon and layout per tool.
- **Plan checklists** — a *completed* `todowrite` call is projected as a
  standard ACP `plan` update (or an identified `plan_update`, id
  `opencode-todo`, when the client advertises the `plan` capability),
  live and on `session/load` replay. The input list is the authoritative
  full list — plan state is never inferred from assistant prose. Requires
  opencode ≥ 2.1.0 with `"experimental": { "todo": true }` (off by
  default upstream), or any plugin that registers a completing
  `todowrite`; with neither, the server emits no plan data and no plan
  update is sent. Statuses map `pending`/`in_progress`/`completed`
  directly; `cancelled` entries drop out (ACP has no equivalent), and a
  missing `priority` defaults to `medium`.
- **Native subagent cards** — the parent announces the child with ACP v1
  `subagent_update` (title, running/idle state) and its task call declares
  `_meta.subagent_session_info`, so Zed creates the subagent thread behind
  the card: clicking it opens the embedded transcript, child events stream
  into it, tool boundaries aggregate onto the task card, continuations
  re-slice, background children outliving the parent turn stay visible, and
  the card is titled with the dispatch description. `session/load` replays
  the child's history too. The announcement is capability-gated on the
  client's `subagents` opt-in.
- **Permissions routed to the editor** — asks surface as ACP
  `requestPermission`, including asks originating from subagent child
  sessions.
- **Modes & pickers** — opencode agents (build/plan/…) as ACP modes, session
  model, agent, and the selected model's reasoning-effort variants as ACP
  config options (Zed's pickers), all switchable live, with remote switches
  and catalog reloads pushed back.
- **Slash commands & skills** — available commands and skills are pushed to
  the editor as they become available (cwd-scoped, re-pushed when the server
  announces a `skill.updated` / `command.updated` change); submitting one is
  routed client-side: `/compact` triggers compaction, catalog commands go
  through the server's command endpoint, a skill id attaches the skill via
  the prompt's structured `skills[]` field and keeps the typed text verbatim,
  anything else falls back to a plain prompt.
- **Native compaction entries** — clients that advertise ACP v1
  `session.compaction` get compaction as a
  first-class timeline entity: `compaction_update` progress with the summary
  streamed as `compaction_summary_chunk` while it is generated, then the
  completed update carrying the retained summary (or `failed` with the
  server's error). `session/load` replays each completed/failed compaction
  at its position in the history. Clients without the capability keep the
  legacy `_meta["opencode/compaction"]` marker, and child sessions always
  use the marker (official parity).
- **Forms** — opencode's `question` tool surfaces as an ACP elicitation form
  card (single/multi-select options and custom answers); answers route back
  to the server, Decline/Cancel cancel the form, and forms the client cannot
  render are cancelled cleanly instead of hanging the turn.
- **Context usage & failures** — the activity-bar ring shows the last step's
  token usage against the model's context window (`used / limit.context`)
  plus session cost; tool failures render the server's error message in the
  card.

## Compared to the official `opencode acp`

Anchored to opencode 2.5.1 — official behavior source-checked against the
v2.5.1 tag (Rust `packages/cli-rs/crates/acp`), bridge behavior verified
against a real server:

| Area | Official `opencode acp` | This bridge |
| --- | --- | --- |
| Process model ([#40696](https://github.com/anomalyco/opencode/issues/40696), PR [#52075](https://github.com/anomalyco/opencode/pull/52075)) | starts its own private server per editor process; sessions invisible across windows | one shared server — ~10–20 MB bridge process, ms-scale startup, sessions shared |
| Diff blocks for file edits ([#52636](https://github.com/anomalyco/opencode/issues/52636)) | rebuilt from core `metadata.files[]` for `edit`/`patch` only; core `write` publishes no result metadata and plugin payloads are not read, so `write` / plugin edits produce none | result-metadata driven, covers every edit path incl. plugin tools |
| Subagent permission asks ([#48232](https://github.com/anomalyco/opencode/issues/48232)) | the client request is addressed to the parent session with a namespaced toolCallId, so replies hang under client-side correlation (the reply itself is posted to the asking session) | routed to the asking session (the client request targets the CHILD session in native subagent mode), round-trip verified |
| Subagent (child) sessions | namespaced tool projections into the parent stream (`${child.id}:` cards, official #48232 fallback) | Zed's native subagent cards — v1 `subagent_update` announcement + `_meta.subagent_session_info` pairing, child-session streaming/replay, embedded transcript slices |
| Session & mode surface | `session/list` / `resume` / `delete` / `fork` / `close`, `set_mode`, command pushes (present in source); close also deletes a never-prompted empty session server-side | full parity, plus `current_mode_update` on remote switches; bridge-local `session/close` keeps the server session intact |
| Plan updates ([#40745](https://github.com/anomalyco/opencode/issues/40745)) | never emits `plan` | maps each completed `todowrite` call to a standard ACP `plan` / identified `plan_update`, live and on replay (needs opencode ≥ 2.1.0 with `experimental.todo`, or a plugin-registered `todowrite` — see *Plan checklists*) |

Without that opt-in (or on pre-2.1 servers with no such plugin) there is
still no plan wire data on either side, and none is inferred from
assistant prose.

## Development

The opencode 2.5.1 wire contract (REST + SSE envelopes, event taxonomy,
permission loop) is captured in `docs/opencode-api.md` — live-verified, and
the authority when touching `src/dto.rs` or the mapping layer. `cargo test`
runs the unit suite; end-to-end tests against a live server are gated behind
`BRIDGE_IT=1`.

## License

[MIT](LICENSE)

# opencode 2.5.1 HTTP API — verified wire contract

**Target dialect: opencode v2.5.1.** The endpoint surface, envelopes, and quirks
below were re-verified on 2026-12-14 against a live local 2.5.1 server (plus the
server's own `GET /openapi.json` dump, captured as
`tests/fixtures/openapi-251.json`). Captures in `tests/fixtures/` recorded on older
servers remain as evidence for the shapes they show; where a claim was only observed
on an older server, this document says so.

Official `opencode acp` behavior was source-checked against the v2.5.1 tag
(`packages/cli-rs/crates/acp/`, Rust) — see "Official 2.5.1 ACP adapter" below.

## Transport & auth

- JSON API is mounted under **`/api/*`**. Root paths (`/config`, `/session`, …) serve
  the web UI → HTML. Do not call root paths.
- Auth: **HTTP Basic**, username `opencode`, password = server's `OPENCODE_PASSWORD`
  env (`OPENCODE_SERVER_PASSWORD` is also honored; if neither is set the server
  generates a random password and prints `server password <pw>` to its console).
- Response envelope: `{"location": {"directory": …}?, "data": <payload>}`.
  Paginated lists add a top-level `"cursor"` alongside `data`.
- SSE: `GET /api/event` — `text/event-stream`; frames are `data: {json}` lines,
  keep-alives are `: heartbeat` comment lines. There is **no** Last-Event-ID replay.

## Bridge endpoint surface

| Purpose | Method & path | Body → data payload |
|---|---|---|
| Create session | `POST /api/session` | `{id?, title?, agent?, model?, location: {directory}, metadata?}` → session info |
| List sessions | `GET /api/session?directory=…&cursor=…` | → `{data: [session…], cursor?}` |
| Get session | `GET /api/session/{id}` | → session info |
| Update session | `PATCH /api/session/{id}` | `{title?…}` |
| Delete session | `DELETE /api/session/{id}` | |
| Prompt | `POST /api/session/{id}/prompt` | `{text, files?, agents?, skills?, metadata?, delivery?, resume?}` → inbox user msg (returns **immediately**) |
| Run command | `POST /api/session/{id}/command` | `{command, arguments?…}` |
| Compact/summarize | `POST /api/session/{id}/compact` | |
| Cancel turn | `POST /api/session/{id}/interrupt` | (dev calls this `abort`) |
| Fork | `POST /api/session/{id}/fork` | `{"before": "msg_…"` \| `null`} → the NEW session's info (agent/model/location inherited from the parent) |
| Rewind stage | `POST /api/session/{id}/revert/stage` | `{messageID, files?}` → staged revert; `files:false` skips the file restore (history-only) |
| Rewind clear | `DELETE /api/session/{id}/revert` | |
| Rewind commit | `POST /api/session/{id}/revert/commit` | deletes the boundary message and every later message (DB rows); files are not touched |
| Switch model | `POST /api/session/{id}/model` | `{model: {id, providerID, variant?}}` → 204 |
| Messages | `GET /api/session/{id}/message` | → `{data: [MessageRecord…], cursor}` (newest first) |
| Message detail | `GET /api/session/{id}/message/{msgID}` | → message record |
| Permissions list | `GET /api/session/{id}/permission` | → `{data: []}` |
| Permission get | `GET /api/session/{id}/permission/{requestID}` | |
| Permission reply | `POST /api/session/{id}/permission/{requestID}/reply` | `{decision: "once"\|"always"\|"reject", message?}` |
| Event stream | `GET /api/event` | SSE (see taxonomy) |
| Agents | `GET /api/agent` | → `{location, data: [...]}` (fixture `agents.json`) |
| Commands | `GET /api/command?location[directory]=<cwd>` | → `{location, data: [{name, description?}…]}` |
| Skills | `GET /api/skill?location[directory]=<cwd>` | → `{location, data: Skill.Info[]}`; `Skill.Info = {id, name, description?, autoinvoke?, path, content}` (description optional, `name`/`id`/`path`/`content` required) |
| Models | `GET /api/model` | → `{data: [{id, modelID, providerID, name}…]}` |
| Providers | `GET /api/provider` | → `{data: [{id, name, activation, package, settings}…]}` |
| Info | `GET /api/info` | → `{version, pid, hostname?, urls, paths: {tmp}, capabilities?}` (openapi `ServerInfo`); global server info — the connection probe hits this because it boots no Location |
| Config | `GET /api/config` | → config documents array |
| MCP add | `PUT /api/experimental/mcp/{server}` | (dev calls this `POST /mcp`) |
| Client MCP attach | `GET /api/experimental/client-mcp?name=…&location[directory]=…` | WebSocket upgrade; one JSON-RPC message per text frame; the client hosts the server's tools while the socket stays open; `name` must match `^[a-zA-Z0-9_-]+$`; Basic auth. The bridge captures these coordinates at attach time (a supervisor restart on another port/password re-attaches at the next session setup) and speaks plain `ws://` only — `https` attach gets no client MCP tools yet |
| Client MCP transports | ACP `mcpServers` | stdio servers are spawned in the session directory and relayed line-for-line; `http` servers are relayed as a Streamable HTTP client (POST per message; JSON or `text/event-stream` replies; `Mcp-Session-Id` and `MCP-Protocol-Version` captured from the initialize reply and replayed; declared headers sent on every request; failures become JSON-RPC `-32603` errors for the same id; a 404 re-initializes a fresh remote session on the next request from the cached initialize). `acp` servers are reached with `mcp/message` (MCP 2026-07-28): the legacy `initialize` is answered locally, requests carry the binding's `_meta` and the opencode session's identity when it is active on the connection, provider notifications are relayed, outer ACP errors keep their codes, and `notifications/cancelled` is not translated yet. SSE is ignored |
| Instruction entry put | `PUT /api/experimental/session/{id}/instructions/entries/{key}` | `{value}` (any JSON, ≤256 KiB serialized, else 413) → 204; durable per-session, renders as `<context key="{key}">…</context>` in the system-level instruction sources; changes announce at the next step boundary. Bridge use: ACP `systemPrompt` (append) under key `acp-system-prompt` |
| VCS diff | `GET /api/session/{id}/diff` | |
| Cancel inbox item | `DELETE /api/session/{id}/inbox/{inboxID}` | |
| Jobs list | `GET /api/experimental/job?sessionID=…&descendants=true` | → `{data: [Job.Info…]}` (active/unconsumed only; empty = idle) |
| Job cancel | `POST /api/experimental/job/{id}/cancel` | |
| Shell output | `GET /api/shell/{id}/output?location[directory]=<cwd>&cursor=…&limit=…` | cursor-incremental poll for `--shell-terminal` |
| Form reply | `POST /api/session/{id}/form/{formID}/reply` | |
| Form cancel | `DELETE /api/session/{id}/form/{formID}` | |
| Default model | `GET /api/model/default?location[directory]=<cwd>` | → `{data: Model.Info?}` |

Unverified-but-in-openapi fields are marked; when in doubt, read
`tests/fixtures/openapi-251.json` (the 2.5.1 server's own spec dump,
`GET /openapi.json`) — it is authoritative for request/response schemas;
fixtures are authoritative for real-world shapes.

### Verified response quirks (re-verified on 2.5.1, 2026-12-14)

- `PATCH /api/session/{id}`, `POST …/model`, and `DELETE …/{id}`
  return **204 No Content** — no envelope, no body.
- `POST …/interrupt` returns a **bare** `{"interrupted": …}` — NOT envelope-wrapped.
- `GET /api/config` returns a **bare array** — NOT envelope-wrapped.
- `POST …/compact` and `POST …/fork` **require a JSON object body** (empty body →
  `400 InvalidRequestError "Expected object"`); use `{}` for compact, `{"before": …}`
  for fork.
- `POST …/fork` on a session with **no messages** → `400`
  `{"_tag": "InvalidRequestError", "message": "Cannot fork empty session: <id>", "kind": "empty_session"}`.
- The revert routes answer `409` `{"_tag": "SessionBusyError"}` while a turn
  runs, and `404` for an unknown session or boundary message.
- `POST …/revert/commit` **physically deletes** the boundary message and every
  later message (plus inbox rows at or after the boundary). The v2 API has no
  unrevert.
- Submitting a prompt (or a compaction) while a revert is staged commits it
  first; the staged boundary is never visible to the model.
- `GET …/message` does **not** filter at a staged boundary — hiding the
  staged-back range is the client's job (the TUI cuts at `session.revert.messageID`).

## SSE event taxonomy (verified on the wire)

Envelope per frame:

```json
{"id": "evt_…", "created": 1790913415940, "type": "session.text.delta",
 "location": {"directory": "…"}, "data": {…}, "durable": {"aggregateID": "ses_…", "seq": 18, "version": 1}}
```

`id`/`created`/`location`/`durable`/`metadata` may be absent; `type` + `data` always
present. Plugin events (`rpc.aft.*`) also flow on this stream — skip unknown types.

### Turn lifecycle (verified: successful + failed tool turn)

Order observed for one prompt that reasoned, called `write`, then replied:

```
session.inbox.enqueued      {inboxID, sessionID, item: {type:"user"|"synthetic"|"compaction"|"move", payload:{text, description?, metadata?, files?}, delivery:"steer"}} — the item `type` discriminates the four inbox kinds (discriminated by `item.type`; the four payload schemas are `Session.Inbox.UserPayload` / `SyntheticPayload` / `CompactionPayload` / `MovePayload` in the 2.5.1 spec)
session.execution.started   {sessionID}
session.inbox.delivered     {sessionID, inboxID}
session.usage.updated       {sessionID, cost, tokens:{input,output,reasoning,cache:{read,write}}}   (×N)
session.renamed             {sessionID, title}
session.step.started        {sessionID, agent, model: ModelRef, assistantMessageID, snapshot, started}
session.reasoning.started   {sessionID, assistantMessageID, ordinal, state:{reasoningField}}
session.reasoning.delta     {sessionID, assistantMessageID, ordinal, delta}                        (×N)
session.reasoning.ended     {sessionID, assistantMessageID, ordinal, text}   (text = full reasoning)
session.tool.input.started  {sessionID, assistantMessageID, id: "call_…", name: "write"}
session.tool.input.ended    {sessionID, assistantMessageID, id, text}   (text = raw input JSON string)
session.tool.called         {sessionID, assistantMessageID, id, input: <parsed>, executed: false}
session.step.streamed       {sessionID, assistantMessageID}
session.tool.progress       {sessionID, assistantMessageID, id, metadata}  (may lack `location`)
session.tool.success        {sessionID, assistantMessageID, id, content: [ToolContent…], metadata: ToolMetadata, executed}
session.step.ended          {sessionID, assistantMessageID, finish, rawFinish, cost, tokens, snapshot, files}
  … second step: step.started → text.started → text.delta → text.ended → step.streamed → step.ended
session.execution.succeeded {sessionID}        -> foreground run finished (not the ACP turn end)
```

Failure path: `session.execution.failed {sessionID, error: {type, message}}` replaces
`execution.succeeded`. One `step` == one assistant message (`assistantMessageID`).
`ordinal` = part index inside that assistant message. Tool id is `call_*` (ACP
toolCallID).

### ACP turn completion gate

`session.execution.succeeded` is not the ACP turn completion boundary. A
stopped parent session can resume after a subagent or background shell, then
start another turn. After execution success the bridge polls
`GET /api/session/active` and the root inbox, then queries
`GET /api/experimental/job?sessionID=<root>&descendants=true`. The endpoint
returns active and unconsumed jobs, so an empty list is the completion signal.
It answers the ACP `session/prompt` with `end_turn` only after two consecutive
quiescent probes. Repeated stop, resume, and stop cycles stay in the same
prompt.

`experimental.job.updated` carries `Job.Info` records for background shells,
subagents, images, videos, and code mode. Job status is `running`,
`completed`, `error`, or `cancelled`. Cancelling an ACP turn interrupts the
root, cancels an undelivered local inbox item, and cancels tracked jobs owned
by its session tree.

### Other verified events

- `session.created {sessionID, slug, version, projectID, location, subpath}`
- `session.instructions.updated {sessionID, delta}`
- `model.updated` / `provider.updated` `{}` (directory changed → re-fetch model list)
- `skill.updated` / `command.updated` `{}` (a skill/command catalog source
  changed → re-fetch both lists; the scoping directory rides the ENVELOPE
  `location` field, not the payload — official schema is `ephemeral({})`;
  official adapter parity: reload on both, publish only when the built list
  changed)
- `project.updated {id, canonical, vcs, time, sandboxes}`
- `server.connected {}` (first frame after connect)
- `session.revert.staged {sessionID, revert: {messageID, snapshot?, files: []}}`
- `session.revert.cleared {sessionID}`
- `session.revert.committed {sessionID, to}`

### Session revert / history-only rewind (verified on 2.5.1, 2026-12-14)

`stage` computes the cut at `messageID` (pass a **user** message: the file plan
collects only assistant steps *after* the boundary, while `commit` deletes from
the boundary inclusive) and records a staged boundary on the session. Repeating
`stage` while one is pending restores the previous stage's files from its
captured snapshot first, so a second `files:false` stage can still roll files
back. A fresh `files:false` stage captures a snapshot and cancels the session's
background CodeMode REPL job, but restores nothing, and `clear` on it rewrites
nothing (`revert.files` is empty).

The bridge's `--zed-git-add` state is history-independent: paths collected from
a turn that a rewind removes cannot be told apart from the surviving turn's
paths, so the rewind drops the whole pending set.

The bridge refuses `_session/rewind` with `revertPending` while a revert is
already staged, because the re-stage above would restore the earlier stage's
files before this history-only cut could run. The check is best-effort: the
revert API has no compare-and-swap, so the bridge also verifies the boundary
in the stage response and abandons the stage if another client replaced it.

### Permission loop — fully verified on the wire (dual-subscriber probe)

Trigger: project config `[permission] bash = "ask"` (v1-compat, maps to action `shell`).
Prompt "use the bash tool to run: echo hi". Observed on a live server
(capture recorded on 2.0.21; the endpoints and event names are unchanged in
the 2.5.1 spec):

1. **`permission.asked`** — broadcast to **every** `/api/event` subscriber
   (dual-curl proof: both got the identical frame, 22/22). Also appears in
   `GET /api/session/{id}/permission` (`data[0]`) while pending. Ask persists
   ≥10 min without expiring. Frame:

   ```json
   {"id":"evt_…","created":…,"type":"permission.asked",
    "location":{"directory":"…"},
    "data":{"id":"per_…","sessionID":"ses_…","action":"shell",
            "resources":["echo hi"],"save":["echo *"],"metadata":{},
            "source":{"type":"tool","messageID":"msg_…","id":"call_…"}}}
    ```

   - `action` is **`shell`** for bash (not "bash"); `resources` = the command
     args; `save` = suggested rule pattern for an "always" reply.
   - `source.tool.id` is the tool-call ID → correlates with the pending
     `session.tool.called` part; `data.id` is the requestID for the reply route.
2. **`POST /api/session/{id}/permission/{requestID}/reply {"decision":"once"}`**
   → `204`. Turn resumes within ~2s.
3. **`permission.replied {sessionID, requestID, reply}`** echoes on the stream.
4. Resumed-turn sequence (single-session connected trace): `permission.replied` →
   `session.tool.progress` → `session.tool.success` (content `[{type:"text",text:"hi\n"}]` —
   the command really executed) → `session.step.ended` → `session.usage.updated` →
   `session.step.started` (model wraps up) → reasoning/text deltas →
   `session.step.ended` → `session.execution.succeeded`.

Failure mode when nobody replies (perm-loop test): the tool call stays at
`input.ended`, no further frames for the whole ask window; the model eventually
gets a refusal error and the turn ends `execution.succeeded` with the refusal
reasoned into the assistant message. No error event for the refused tool.

Bridge mapping → ACP `session/request_permission` (3 options: once / always /
reject); "always" sends `{"decision":"always"}` — server derives the rule from
`save`.

### Additional verified events (live turns)

- `session.tool.progress {sessionID, assistantMessageID, id, metadata}` — fires
  when a tool resumes after permission and during execution.
- `session.step.started` / `session.step.ended {assistantMessageID, finish?,
  snapshot, files: string[]}` — step boundaries; `session.step.streamed` at
  stream completion. On finish/failure `step.ended` carries
  the step's snapshot diff — `files` is `git diff --name-only --no-renames`
  between the step's start and end snapshot trees, as WORKTREE-TOP-relative
  paths within the session dir's scope (untracked files ≤ 2 MiB included;
  ignored files and paths outside the session dir excluded). `files: []`
  when startSnapshot == snapshot; `files` ABSENT when the capture failed
  (or the step was interrupted — no finish/failure => no capture at all).
- `session.reasoning.started/ended`, `session.text.started/ended` — block
  boundaries around the delta streams.
- `session.renamed {sessionID, title}` — auto title generation.
- `session.model.selected {sessionID, model}` — after set-model.
- `session.usage.updated {sessionID, tokens}` — per step end.
- `session.inbox.enqueued/delivered {inboxID, …}` — prompt admission.

### Enumerated in the 2.5.1 spec, not yet on our captures

The 2.5.1 OpenAPI event schemas enumerate the full taxonomy, including
`session.tool.failed`, `session.execution.interrupted`,
`session.retry.scheduled`, and `session.forked/moved/deleted/archived`.
The bridge decodes and consumes `tool.failed`, `execution.interrupted`, and
`retry.scheduled`; the fork/move/delete/archive lifecycle events have no DTO
tag and are skipped as unknown types. None of these has been captured live
yet — treat their payloads as spec-derived.

(`form.created` is decoded and consumed — see the official-adapter section.)

### Official 2.5.1 ACP adapter — behavior (source-checked)

The official adapter now lives in the Rust crate
`packages/cli-rs/crates/acp/` (tag v2.5.1); `opencode acp` starts its own
server process. Its event pump consumes the same `GET /api/event` stream:

- `session.text.delta` → `agent_message_chunk` (messageId = `assistantMessageID`)
- `session.reasoning.delta` → `agent_thought_chunk`, messageId =
  `` `${assistantMessageID}:reasoning:${ordinal}` ``
- `session.tool.input.started` → `tool_call` (pending) · `tool.called` →
  `tool_call_update` (input) · `tool.progress` → in_progress · `tool.success` →
  completed (content+metadata) · `tool.failed` → failed (`error.message`)
- `permission.asked` → ACP `requestPermission`. The request is addressed to the
  session the client attached (the PARENT for a child ask) with the toolCallId
  namespaced `${child.id}:${toolCallId}` and the title prefixed
  `${child.title}: …`; the reply is posted to the ask's own sessionID, so a
  client that correlates by session/toolCallId sees the ask under the parent,
  never under the child session that asked (#48232's failure mode persists in
  this form). Previews are computed live on ask (metadata `files[]` hunks,
  `Patch.derive` for patch hunks; title from input; locations fall back to
  `resources` minus `*`).
- `form.created` → capability-gated elicitation: when the client declares
  `clientCapabilities.elicitation.form` and the form is representable
  (`metadata.kind` question/websearch.provider; no credential-looking field
  keys; no external/when/hidden-required-without-default fields; options
  representable as oneOf), the adapter asks via `client/elicitation.create
  {mode:"form", requestedSchema}` and answers through `session.form.reply`;
  non-accept/invalid answers cancel. Non-declaring clients and unrepresentable
  forms still auto-cancel (#38121 addressed for elicitation-capable clients).
- `session.retry.scheduled` → `session_info_update` with retry `_meta`
- `session.execution.succeeded|interrupted|failed` → stopReason: end_turn /
  cancelled / error (`provider.auth` → authRequired error)
- usage: accumulated from `session.step.ended`, reported once in the
  PromptResponse plus a post-turn `usage_update {used, size, cost}` — size
  from the model catalog `limit.context`, cost from `session.get`.
  `session.usage.updated` and `session.renamed` are ignored by the official
  adapter (our incremental mappings are a superset — keep).
- `newSession`: `session.create({location:{directory}})` — **no model passed at
  create time** (the bridge applies client initial `configOptions` afterwards via
  `session/{id}/model`, and otherwise uses the catalog/config default) · `listSessions`: `session.list({directory,
  order:desc, limit:100, cursor})` · config-option set failures reload the
  catalog and retry once (model/effort/mode switch race mitigation)
- turn admission gate: the pump ignores session events until
  `session.inbox.delivered` whose `inboxID` matches the prompt's inbox entry
  (guards against picking up earlier turns' events). Prompt carries a
  client-generated `id` + `delivery:"steer"`; permission asks, forms, and
  child tracking are handled even pre-admission. Compaction is a separate
  submit path (`session.compact` with a client minted message id).
- Child sessions: when the client declares the child-updates capability,
  `opencode/session/child_update` notifications (update or status
  created/running/completed/failed/interrupted); otherwise child events are
  projected into the parent stream (`_meta["opencode/child-session"]`,
  `toolCallId = "${child.id}:${toolCallId}"`). There is no native-subagent
  card pairing (`_meta.subagent_session_info` / `subagent_update`).
- Diffs on completed edits are rebuilt from result `metadata.files[]`
  (`FileDiff.Info`) for core `edit`/`patch`. Core `write` still publishes no
  result metadata, so a completed `write` gets no diff block, and plugin
  payloads (`metadata.filediff`/`diff`, e.g. aft) are not read (#52636
  partially addressed: edit/patch only). Our metadata-driven chain (files[] →
  filediff → combined diff) remains the superset.
- Plan updates: still never emitted — there is no `todowrite`/plan mapping in
  the official adapter (#40745 open). Our completed-`todowrite` → ACP `plan`
  projection has no official counterpart.
- Compaction/retry markers: `session.compaction.*` → session_info_update
  `_meta["opencode/compaction"] {status,messageId,reason,error?}`;
  `session.retry.scheduled` → `_meta["opencode/retry"]
  {attempt,nextRetryAt,error}` (cleared on next step.started; pending retry
  folds into PromptResponse `_meta`). A client advertising
  `session.compaction` instead gets the NATIVE updates —
  `compaction_update` (started→in_progress, ended→completed with the ended
  event's `text` as the `summary` replacement, failed→failed with
  `error.message`), `compaction.delta`→`compaction_summary_chunk` (same id,
  using the inbox ID when available), replay of `type:"compaction"` records
  (completed/failed only, `compactionId` = the record id) for advertised
  clients / markers for the rest; child sessions always keep the marker
  (official parity).

  On a live server (capture recorded on a 2.0.x server), a manual compaction emitted `session.compaction.started`
  with `inputID`, `session.compaction.delta` with `text` fragments, and
  `session.compaction.ended` with the full `text` and no `inputID`. The
  completed message record used the original `inputID` as its `id`, and its
  `summary` matched the ended event's `text`.
- Cancel drain: cancel → interrupt → forward wind-down ≤5 s → fail every
  still-open tool with error "Cancelled" (abandonTools). Permission/form
  replies are uninterruptible server-side.
- Config-option pushes: `config_option_update` /
  `available_commands_update` on catalog reload (`model.updated` /
  `agent.updated` / `command.updated`, scoped by directory) and on selection
  changes from other clients (`session.model.selected` /
  `session.agent.selected`). Set failures reload the catalog once and retry;
  selection is updated before `switchModel` so the echo diffs to no change.
- Replay: `message.list` asc `limit:200` cursor-paginated; per-message
  translation failures are logged and skipped; any attach error detaches
  cleanly. Output ordering: post-response updates are buffered until the
  session/load|new|resume response has been written.
- `_session/steering` submits with `resume: false` while OpenCode is active.
  A matching `session.inbox.delivered` confirms `injected`. If execution ends
  first, the bridge withdraws that inbox item and waits for its
  `session.inbox.cancelled` event before allowing a fallback. With
  `idleBehavior: "promptRequired"` the client owns the fallback; otherwise,
  the bridge starts and runs the next turn. Completion is reported as a
  `session_info_update` with `_meta["opencode/steering"]` containing `result`
  or `error`.
- initialize declares: `protocolVersion: 1`, loadSession, mcp http not sse,
  prompt embeddedContext+image, sessionCapabilities
  close/delete/fork/list/resume/additionalDirectories, `_meta`
  child-session-updates, `_meta.steering.supported`; authMethods
  `opencode-login` (terminal-auth `_meta` only for declaring clients). No
  fs.writeTextFile capability. `session/close` interrupts the turn and
  detaches; a session closed without ever being prompted is also deleted
  server-side (`discard_unprompted`).

## Persisted message records (`GET …/message`)

Heterogeneous array, discriminated by `type`, **newest first**:

- `{"type":"user", "id":"msg_…", "text":…, "time":{…}}`
- `{"type":"assistant", "id":"msg_…", "agent":"build", "model":ModelRef,
   "content":[Part…], "time":{created,streamed,completed}, "snapshot":{start,end,files},
   "finish":"tool-calls"|"stop"|…, "rawFinish", "cost", "tokens":Usage}`
- `{"type": "<execution outcome>", "id", "outcome", "time"}` — outcome records
- `{"type": "<model switch>", "id", "model", "previous"?, "time"}`

**Decode tolerance**: the bridge decodes records ONE BY ONE —
a record it cannot map (dialect drift) is skipped with a warning carrying its
`id`/`type` and the serde error, and the rest of the history still replays.
Before this a single unmappable record aborted the whole response, so
`session/load` failed outright with e.g. `missing field \`filePath\``.

### Parts (assistant `content[]`)

- `{"type":"text", "text":…, "time":{…}}`
- `{"type":"reasoning", "text":…, "state":{"reasoningField":…}, "time":{…}}`
- `{"type":"tool", "id":"call_…", "name":…, "executed":bool, "state":ToolState, "time":{created,ran?,completed?}}`

### ToolState (tag = `status`)

- `streaming`: `{status, input: <raw JSON string>}`
- `running`: `{status, input: <object>, metadata}`
- `completed`: `{status, input, content:[ToolContent…], metadata?}`
- `error`: `{status, input, error:{…StructuredError}, content?, metadata?}`

`ToolContent`: `{"type":"text","text":…}` (+other kinds, model as open map).

### ToolMetadata — **the #52636 diff-fix data source**

```json
{
  "diff": "Index: /abs/path\n===…\n--- /abs/path\n+++ /abs/path\n@@ -1,1 +1,1 @@\n+bridge test line\n-\n",
  "filediff": {"file": "/abs/path", "patch": "<same format>", "additions": 1, "deletions": 0},
  "diagnostics": {},
  "title": "hello-acp-test.txt",
  "truncated": false
}
```

- `filediff.file` is an **absolute** path. `patch` is an SVN-style `Index:` header +
  unified diff (note: trailing `-\n` quirk observed for new files).
- `title` is a display title for the tool call (use for ACP tool_call title).
- apply_patch: **no `filediff`**; emits `metadata.diff` (combined `Index:`-format
  string) + `metadata.files[]`, one entry per file. TWO entry dialects exist and
  the bridge accepts both:
  - **aft hoist**: `{filePath (absolute), relativePath, type, patch,
    additions, deletions}` — live-verified against an aft-active server.
  - **core `FileDiff.Info`** (`packages/schema/src/file-diff.ts`; in the
    2.5.1 spec: `{file, patch, additions, deletions, status, more?}` with
    `status` ∈ added/deleted/modified) — what core `edit`/`patch`
    publish as `metadata: { files: [fileDiff(...)] }` (checked against
    core 2.5.1 `edit.ts` / `patch.ts`; core `write` publishes no result
    metadata). Core's `file` is
    **location-relative**, so the bridge resolves it against the session
    directory (official parity: `absolutePath(file.file, cwd)`).
  The bridge's diff priority chain is **`files[]` (structured) → combined
  `diff` string fallback**; `files[]` present ⇒ authoritative, the string is
  never consulted (per-entry failures skip only that entry — an entry with
  neither path nor patch is skipped too, never fatal).
  The combined string parses per file: sections split on `Index:` or
  `diff --git` headers, and a patch with neither parses whole (path from
  `filediff.file` or the `+++`/`---` headers).

## Turn flow for the bridge (prompt)

1. `POST …/prompt` returns immediately with the inbox user message — do NOT block on it.
2. Stream `/api/event`; forward text/reasoning deltas and tool lifecycle as ACP
   session updates.
3. session.execution.succeeded records one foreground run; keep the ACP prompt open until root idle and descendant jobs are empty.
   session.execution.failed returns the ACP error immediately.
4. `POST …/interrupt` maps to ACP `session/cancel` → stop reason cancelled.

### ACP prompt block → prompt body mapping (official-adapter semantics)

The prompt body is `{text, files, agents, skills, metadata}`; `files[]` entries
are `{type: "file", url, filename, name, mime}` — `name` is the openapi
`PromptInput.FileAttachment` display-name key (the server echoes it into the
inbox payload and the persisted record; `filename` is official-adapter parity
and is ignored by the server). `skills[]` entries are `{id}` (the openapi
`PromptInput.SkillAttachment`; `name`/`text`/`mention` are optional echo
metadata) — **the server loads the skill from the structured attachment and
does NOT parse `@skill` mentions out of `text`** (verified against the server
source `packages/core/src/session/prompt.ts`: text passes through verbatim;
the `@skill-id` syntax is TUI-side parsing). The server resolves each id,
injects the SKILL.md body into the turn, and rejects unknown ids with a 400
(`Skill not found`, field `skills`). Mapping per ACP `ContentBlock` (a
block that cannot be mapped is DROPPED with a `warn` — it never kills the
turn; only a prompt that ends up with BOTH empty text and no files is
rejected):

| ACP block | wire surface |
|---|---|
| `Text` | appended to `text` (multiple blocks concatenated) |
| `Image` with base64 `data` | files entry `url: "data:{mime_type};base64,{data}"`, `filename: basename(uri) or "image"`, `mime: mime_type` |
| `Image` uri-only (`data:`/`http(s)://`) | files entry `url: uri`, filename = basename(uri) or "image" |
| `Image` with any other uri scheme | dropped |
| `ResourceLink` (mention when the client did not get `embeddedContext`) | files entry `url: link.uri` **verbatim** (the opencode server resolves `file://` locally), `filename: link.name or basename(uri) or "file"`, `mime: link.mime_type or "text/plain"` |
| `Resource` text + `file://` uri (Zed @-mentions) | appended to `text` as `[<pathname>[:<line>]] <text>`; the line comes from the START of the fragment (`?column=5#L10:20` → `10`, official `/^#L(\d+)/` parity) |
| `Resource` text + `data:` uri | files entry (`url: uri`, mime `text/plain` default) |
| `Resource` blob + `file://`/`data:` uri | files entry (mime `application/octet-stream` default) |
| `Resource` other uri schemes | dropped |
| `Audio` and any future variant | dropped (no official mapping either) |

`filename` derives from the uri basename (query/fragment stripped, `file://`
scheme removed); `data:` uris have no basename → the fallback name. The
attachment echo in inbox payloads / persisted records is `{data(base64),
mime, source:{type,uri|inline}, name?}` — `name` is optional on the wire
(openapi `Prompt.FileAttachment`: required are only `data`/`mime`/`source`):
a server may omit it for inline `data:` entries, and a server that
derives the name from a `file://` path echoes it. The bridge DTO therefore
treats `name` as optional and falls back to the uri basename when
projecting chip labels.

`initialize` advertises `promptCapabilities {embeddedContext, image}`
(official-adapter parity). Zed then sends a mention as a `Resource`
carrying the selected lines (or the whole file) and sends pasted images at all;
without the capability every mention degrades to a content-less
`ResourceLink`, so the line/range Zed encodes in the URI fragment never
reaches the model.

## aft dialect (tool-call hoist, wire-verified)

The cortexkit/aft plugin replaces the registered tool implementations
(read/edit/write/apply_patch/bash/grep/glob) with its own — the SSE event
stream is unchanged, but successful tool calls may carry aft-shaped payloads.
Verified against a live aft-enabled server (fixtures:
`tests/fixtures/aft-tool-turn.sse` — read/edit/apply_patch turn;
`tests/fixtures/aft-image-read.sse` — image read).

**Provenance caveat**: the "core" column below is NOT backed by a core-only
live capture. Every capture so far ran with the aft plugin active
(`sse-tool-turn.sse` carries `rpc.aft.statusInvalidated` /
`rpc.aft.indexProgress` frames — proof the plugin was live); the core-side
facts are source-level only (core 2.5.1 `write.ts` / `edit.ts` / `patch.ts` /
`read.ts`, `packages/schema/src/file-diff.ts`). See `tests/fixtures/README.md`.

| shape | aft | core (2.5.1, source-verified) | bridge handling |
|---|---|---|---|
| `tool.success.metadata.filediff` `{file, patch, additions, deletions}` | present for edit/write (`tools/hoisted.ts:623-640`) | **absent** — `filediff`/`diff` are NOT core products (aft dialect, or the v1 line); core `write` publishes NO result metadata at all | primary diff source (unchanged) |
| `tool.success.metadata.files[]` `FileDiff.Info{file, patch, additions, deletions, status}` | `apply_patch` only — `{filePath, relativePath, type, patch, additions, deletions, movePath?}` | **core `edit`/`patch` results** (`edit.ts`, `patch.ts` in 2.5.1 publish `metadata: { files: […] }`); `file` is a resource — project-relative, absolute for external paths | level ② structured source; the core `files[]` dialect is accepted; relative `file` resolves against the session cwd |
| `tool.success.metadata.diff` (Index:-style string) | present for apply_patch (no `filediff`) | **absent** (aft-only) | level ③ fallback |
| `tool.success.content[]` file part `{"type":"file","uri":"data:…;base64,…","mime":"image/png"}` | image reads (hoisted read) | **core `read` emits it for images AND PDFs** (`read.ts` in 2.5.1; mime `image/*` or `application/pdf`) | mapped to ACP `ImageContent` (`data` = payload after the data-URI prefix, `mime_type` = `mime`, `uri` preserved). Only `image/*` mimes are mapped — the only verified scenario; non-image / non-data-URI file parts are skipped (logged), never guessed |
| `tool.called.input` | model's raw args (canonicalization happens on a copy) | same | unchanged |

The `mime` (not `mimeType`) field and the aft metadata fingerprint (`preview`,
`filepath`, `isImage`, `isPdf`, `truncated`) are the hoist's wire markers.

`--no-aft` disables the File/image content passthrough (back to plain
text+diff behavior); the diff extraction chain is NOT gated — `filediff`/`diff`
are dialect-neutral and keep working under both.

## Version drift: v1 (legacy) vs v2.5.1

The bridge targets the v2 dialect only. The v1 line differs in mount point
and event taxonomy:

| v1 (legacy) | v2.5.1 (target) |
|---|---|
| root paths `/session/…` | `/api/session/…` |
| `GET /global/event` | `GET /api/event` |
| `POST …/abort` | `POST …/interrupt` |
| `GET /config/providers` | `GET /api/provider` |
| `POST /mcp` | `PUT /api/experimental/mcp/{server}` |
| `POST …/message` (sync prompt) | `POST …/prompt` (async inbox) |
| events `message.part.updated/delta` | `session.text.*` / `session.tool.*` / `session.reasoning.*` |
| `metadata.filediff`/`diff` (aft dialect, or the v1 line) | `metadata.files[]` (FileDiff.Info array — core `edit`/`patch` results) |
| `GET /doc` / `GET /openapi.json` at root in older builds | OpenAPI at `GET /openapi.json`; `GET /doc` serves the web UI |

## Scratch server recipe (for tests)

Start a throwaway server on any free port (the integration tests in
`tests/bridge_integration.rs` expect `127.0.0.1:47779` with password
`test123` and a model with working credentials configured):

```sh
mkdir -p /tmp/opencode/acp-fixture-project   # any empty temp dir
cd /tmp/opencode/acp-fixture-project
OPENCODE_PASSWORD=test123 opencode serve --hostname 127.0.0.1 --port 47779
# auth: opencode:test123 — curl -u opencode:test123 http://127.0.0.1:47779/api/…
```

Do not touch production servers. Integration tests must be opt-in via env
(`BRIDGE_IT=1`) so plain `cargo test` stays hermetic (fixtures only).

## Modes (agent ↔ ACP mode mapping)

1. **Agent catalog**: `GET /api/agent?location[directory]=<cwd>` — the
   `location[directory]` deepObject query scopes the catalog to the session
   directory. Omitted, the endpoint defaults to the SERVER PROCESS's
   location (verified on 2.5.1: unfiltered returned the server-cwd agents,
   while filtering to an unrelated empty directory returned `[]`), so the
   filter is mandatory whenever the server's cwd differs from the session's.
   `{location, data: Agent.Info[]}`, fields `id, name, mode, hidden,
   description, color, model, request, system, steps, permissions`;
   `mode ∈ {subagent, primary, all}`.
2. **Mode filtering**: an agent is a mode iff `mode ∈ {primary, all}` AND
   `hidden == false`. Stock 2.5.1 agents — `build` (primary), `general` /
   `explore` (subagent), `plan` (primary), and hidden internals
   (`compaction` / `title` / `summary`) — leave `build` + `plan` as modes.
3. **Switch**: `POST /api/session/{id}/agent` body `{"agent": "<id>"}` → 204
   no body (the ACP `session/set_mode` wire).
4. **Switch event**: SSE `session.agent.selected` `{sessionID, agent}` — sent
   for BOTH own and remote switches. The bridge tracks the mode and emits
   `current_mode_update` only on an actual tracked-value change: a remote
   switch updates, the own-switch echo diffs to zero and stays suppressed.
5. **Default agent**: DERIVED, never hardcoded — the first visible
   `primary` agent in wire order (stock 2.5.1 = `build`), falling
   back to the first mode-eligible agent (`mode ∈ {primary, all}` &&
   `!hidden`) when the catalog has no primary. A catalog that yields no modes
   at all omits the `modes` payload from newSession/load/resume (an empty or
   failed agents fetch degrades the same way) so Zed renders no picker instead
   of an unmatched "Unknown" current mode. The payload is also omitted when the
   restored current agent drifted out of the visible catalog, so
   `currentModeId` never names a mode the client cannot select.
6. **Message records carry the agent**: assistant messages
   `{"type":"assistant", ..., "agent":"build", "model":{...}}` —
   the load/resume `currentModeId` source (the LAST assistant message's
   agent; no assistant message → the derived default).
7. **Schema**: `SessionModeState.current_mode_id` is REQUIRED (not Option);
   `SessionMode{id, name, description?}`.

Self-heal: a `step.started.agent` differing from the tracked value (e.g. the
server config changed the default agent) updates the tracked mode and emits
`current_mode_update` once.

## Config options (model + agent + reasoning-effort pickers)

Zed renders the model picker ONLY via ACP `configOptions`, and config options
are UI-mutually-exclusive with the modes dropdown, so the bridge exposes BOTH
pickers as session config options (`session/set_config_option`):

1. **Capability gate**: `config_options` is sent ONLY when the client
   declared `clientCapabilities.session.configOptions` (non-null) in
   initialize. Zed declares it. The `modes` payload keeps flowing in ALL
   cases (other clients use it; Zed ignores it when config options exist).
2. **Agent option**: id `"agent"`, name `"Agent"`, category `mode`,
   ungrouped select over the SAME visible-agent filter as the modes payload
   (`mode ∈ {primary, all}` && `!hidden`); current value = the tracked agent
   id. Omitted when the agents catalog is empty/failed **or** the current
   agent drifted out of the visible list (never an unmatched current value).
3. **Model option**: id `"model"`, name `"Model"`, category `model`, select
   GROUPED by providerID (group id + name = providerID, first-seen order);
   option value scheme `<providerID>/<id>` (CLI notation, split on the FIRST
   `/` when resolving), display name = `name` falling back to `modelID` then
   `id` (`GET /api/model` → `{data: [{id, modelID, providerID, name}…]}`).
   Omitted when the model catalog is empty/failed.
4. **Initial values on session setup**: the bridge advertises
   `sessionCapabilities.options` and implements `session/options`. Clients
   (e.g. Zed's `default_config_options`) may send `configOptions` on
   `session/new` / `load` / `resume` / `fork`; `agent`, `model`, and
   `reasoning_effort` are applied in that fixed order, and the setup response
   carries the resulting current options. Unknown or stale values are
   ignored with a warning so session setup still succeeds and falls back to
   the catalog default.
5. **Location readiness before catalog reads**: a cold or evicted opencode
   Location publishes its provider/model catalog asynchronously (plugins load
   after `location services booted`; `/api/model` may return a partial
   snapshot first). Before reading models/defaults, the bridge probes
   `/api/plugin?location[directory]=<cwd>`: a 404 triggers
   `GET /api/location` and waits for plugin activation (or, when a concrete
   client-selected model is expected, polls `/api/model` until that model
   appears, bounded at 5s). A warm Location (200 from `/api/plugin`) skips
   the wait.
6. **UNKNOWN current model → `__default__`**: when no initial model was
   supplied and the create response has none (the fresh
   `GET /api/session/{id}` carries no model; `/api/config` documents carry no
   default-model field; primary agents have `model: null`), the tracked model
   is the location default from `GET /api/model/default`. If that is also
   unavailable and the value is unknown, the synthetic `"__default__"` is
   used, and a synthetic `SessionConfigSelectOption{value:"__default__",
   name:"Default"}` is PREPENDED to the first group. There is no server API
   to unset a model, so once the model is concrete the Default option is no
   longer listed.
7. **Reasoning-effort option**: id `"reasoning_effort"`, name
   `"Reasoning effort"`, category `thought_level`, ungrouped select built
   STRICTLY from the CURRENT model's `variants[]` — objects
   `{id, settings}` in the 2.5.1 catalog (`low` / `medium` / `high` /
   `xhigh` / `max` / …; catalog order is kept, the bridge reads `id`). A model with no
   variants and no selected variant omits the option. The synthetic
   `"__default__"` / `Default` entry clears the variant (provider default), so
   it is always listed first. The wire spells the provider default as the
   literal `"default"` (captured `step.started` and message fixtures);
   `ModelRef` deserialization normalizes both forms to `None`. A current
   variant missing from the catalog is still listed so the picker never shows
   an unknown value.
8. **Current values for load/resume**: `GET /api/session/{id}` — its `agent`
   and `model` fields are authoritative (includes post-switch state).
   Fallbacks when absent/failed: agent = last assistant message's agent, then
   the derived default; model = last assistant message's `model`, then
   `__default__` (with Default listed).
9. **`session/set_config_option` dispatch**:
   - `config_id "model"` + `"<provider>/<model>"` → catalog lookup (the value
     is a verbatim echo of what was pushed) → `POST /api/session/{id}/model`
     body `{model: {id, providerID, variant?}}` → 204 → tracked model
     updated → response + push carry the full state. `"__default__"` → no-op
     success (echoes the current state; NO set-model call). Value not in the
     catalog (e.g. a stale Zed-persisted default like
     `codebuddy/gpt-6-sol`) or a failed switch → invalid-params error followed
     by a current-state push — the client self-corrects. The selected effort
     variant is preserved when the target model offers the same id, else it
     resets to the provider default.
   - `config_id "reasoning_effort"`: `"__default__"` sends the same model with
     no `variant`; any other value must be one of the current model's catalog
     variants (or its already-tracked catalog-dropped variant) and is sent as
     `variant`. Failure or an unsupported value follows the same
     invalid-params + current-state-push path.
   - `config_id "agent"` → the exact `session/set_mode` wire (set_agent +
     tracked mode + remote-echo suppression), kept alongside `set_mode` for
     protocol compat.
   - unknown config id → invalid-params error.
10. **Push triggers** — `config_option_update` with the FULL state (all
   options, current values) fires on: catalog reload (`model.updated` /
   `provider.updated`, both `{}`, catalogs re-fetched), a remote
   `session.model.selected {sessionID, model}` / `session.agent.selected`
   switch (including a variant-only change on the same model), and
   `step.started` self-heals (the event carries `model` and `agent` every
   step; a tracked-value mismatch updates + pushes). Echo suppression: the
   bridge tracks the value BEFORE responding to set_config_option/set_mode, so
   the server's own-switch echo diffs to zero.
11. **Degrade**: agents fetch failed → agent option omitted; models fetch
   failed → model + reasoning-effort options omitted; both failed or
   capability absent → no `config_options` field at all. A config option is
   NEVER emitted with an empty/blank current value that is not a listed
   option value.

## Session lifecycle close + fork

1. **`session/close` is bridge-local — opencode has NO close concept.** The
   2.5.1 OpenAPI (`/openapi.json`) contains no close-like
   endpoint; sessions live in the server store until deleted. The ACP
   contract (cancel ongoing work as if `session/cancel` was called, then free
   resources) therefore maps to: flag the in-flight turn loop + best-effort
   `POST /api/session/{id}/interrupt`, then drop the bridge's tracked entry.
   The opencode session itself is left intact (a later `session/load`/
   `session/resume` still works). Unknown sessions → no-op `{}` success.
   Advertised via `sessionCapabilities.close` (stable schema 1.5.0).
2. **`session/fork` is native opencode**: `POST /api/session/{id}/fork` with
   body `{"before": "msg_…"}` or `{"before": null}` → `{data: Session.Info}`
   of the NEW session. The ACP request has no boundary field, so the bridge
   always sends `before: null` — the fork copies the full transcript up to
   now.
3. **Fork inheritance (live-verified on a real fork)**: the new session's
   `Session.Info` carries `agent` and `model` inherited from the parent
   (these are the authoritative current values for the ACP modes payload and
   config options — NOT the synthetic `__default__` that newSession must
   use), `location.directory` inherited from the parent, `title` suffixed
   `" (fork #N)"`, and a `fork: {sessionID, boundary: {type: "before",
   messageID}}` lineage field. When the parent is a registered session, the
   bridge compares the fork's `agent` with the parent's tracked mode: a
   different agent rejects the fork (invalid params) and deletes the returned
   session. For an unregistered parent, the source agent comes from
   `GET /api/session/{id}`; a failed lookup rejects the fork before it is
   requested (not found -> session not found, other errors -> internal error).
   A response reusing the parent or another session
   this bridge has registered is rejected without deleting anything. When the
   fork response omits `agent`, the source agent is kept and applied to the
   new backend session with `POST /api/session/{id}/agent`; a failed restore
   deletes the fork and surfaces an error.
4. **Bridge-side only fields**: `ForkSessionRequest.cwd` is used for the
   agent-catalog fetch / mode derivation and the tracked entry — opencode
   has no fork-into-directory support, the server session keeps the parent's
   location. `additional_directories` is not modeled on the wire and is
   ignored; `mcp_servers` is forwarded through the client MCP WebSocket
   (`GET /api/experimental/client-mcp`) instead of the fork request.
5. **Error path**: an empty parent (no messages) → the 400
   `empty_session` above, surfaced by the bridge as an internal error (the
   request itself was valid — the parent just has no history to fork).
   Advertised via `sessionCapabilities.fork` (unstable, enabled by the
   `unstable_session_fork` umbrella feature the bridge pins).

## Background listener: live sync of remote turns

The per-turn SSE subscription (`event_stream(sessionID)`, opened inside the
turn loop before each prompt POST) only covers turns the bridge itself
started. Turns started in OTHER frontends on the same opencode server (the
TUI, the web UI, a second ACP client) were invisible to the connected ACP
client until a `session/load` replay. The bridge therefore keeps a persistent
background listener: **one long-lived server-wide SSE subscription per ACP
connection** (`event_stream_global` — the wire is `GET /api/event`, the same
server broadcast the per-turn streams consume; a dual-subscriber probe
confirmed the server fans every event out to all subscribers).

### Lifecycle

- Spawned when the connection's message loop starts (the `connect_with`
  main closure), torn down with the connection — task-tracking drop, or a
  notification send failure (client gone) ends it quietly. It never panics
  and never blocks the serve loop.
- First connect is eager and retried with the SSE module's backoff (1 s → 2 s
  → 4 s → 5 s cap); after the first connect the stream reconnects internally.

### Routing rules (per event)

1. Catalog reloads (`model.updated` / `provider.updated`, no session):
   push the full config-options state to every registered session WITHOUT a
   local turn in flight (the per-turn loop pushes for its own in-turn
   session).
2. Session NOT in the bridge's registry (`self.sessions`, populated by
   `session/new`, `session/load`, `session/resume`, `session/fork`) →
   ignored. CHILD (subagent) sessions are not registered but route via
   their PARENT's entry — see the [native subagent section](#native-subagent-sessions-release-060) below.
3. Session HAS an in-flight LOCAL turn (`in_turn` flag, set by the turn loop
   around its full lifecycle including the cancel drain) → the background
   listener retains inbox events for correlation; the turn loop projects
   events from its own subscription.
4. Otherwise → projected (below).

### Projection surface (byte-compatible with the turn loop's push)

- `session.inbox.enqueued` with a `user` item supplies the text and attachments.
  The matching `session.inbox.delivered` makes them visible as
  `user_message_chunk` updates sharing the inbox ID as `messageId`. This
  applies both during a local turn and while idle.
- Text/reasoning deltas → `agent_message_chunk` / `agent_thought_chunk`.
- Tool events → declaration-before-update via the same `MappingState`
  machinery (introduce-on-first-sight: a tool first seen after a frozen
  window gets a synthesized declaration from its own fields).
- `usage.updated` → `usage_update`; retry/compaction/rename → the same
  info-update mapping as the turn loop.
- `session.agent.selected` / `session.model.selected` / `step.started`
  agent/model → tracked mode/model (echo suppression via tracked-first
  comparison) + `current_mode_update` and the full `config_option_update`
  push (capability-gated).
- The projector state is SESSION-scoped: created on demand when a remote
  turn's activity starts, cleared at the terminal event
  (`execution.succeeded` / `execution.failed` / `execution.interrupted`) —
  each remote turn starts with fresh declarations.
- Terminal events themselves push nothing (the client has no open prompt).
- `permission.asked` during a remote turn is NOT forwarded: the frontend
  that started the turn owns the ask and answers it there (the server
  accepts the first reply); the bridge would only double-prompt or hang the
  turn.

### Suppression of the local user message

The turn loop records the inbox ID returned by the local POST before
projecting inbox events. Both subscribers use it to suppress the local
prompt echo, including events processed after the local turn ends.

### Known degraded edge (documented, not fixed)

If an SSE disconnect leaves either inbox event unobserved, the bridge
does not backfill the prompt from history. When an enqueue was seen only by
the background stream, the turn stream waits up to 250 ms before forwarding
later output. If the enqueue takes longer to arrive, the prompt can appear
after the first response chunk. Tools first seen after an in-flight turn
still get synthesized declarations (introduce-on-first-sight).

## Governance for lanes

- `src/dto.rs` is the shared contract. Lanes may **add** fields (with serde defaults)
  but must not rename/remove without updating this doc + dto together.
- Fixtures are read-only evidence; if a live probe contradicts a fixture, trust the
  live probe and update both.

## Native subagent sessions

Zed's native subagent mechanism replaces the namespaced child-tool projection
(the `#48232` fallback) with Zed's own subagent cards: the bridge attaches
`_meta.subagent_session_info` to the PARENT's task tool call, Zed renders the
card in subagent mode and routes child-session `session/update` notifications
into the embedded transcript. Contract verified against Zed main and the
live wire (captures below were recorded on a 2.0.21 server; the event types
they rely on are unchanged in the 2.5.1 spec).

### Empirical capture (live server)

Full capture: `tests/fixtures/subagent-native.sse.jsonl` (fresh spawn +
continuation). Wire facts the pairing relies on:

- **The spawner tool is named `subagent`** in stock 2.5.1
  (`packages/core/src/tool/plugin/subagent.ts`); the aft plugin registers it
  as `task` — matched by BOTH names (`updates::is_spawner_name`).
- **Event order on a fresh spawn**: parent `tool.input.started` → `input.ended`
  → `called` (input `{agent, description, prompt}` — NO session id) →
  `session.created {parentID, title, agent}` (~17 ms later) → `tool.progress`
  with `metadata: {"sessionID": "<child>", "status": "running"}` → child
  inbox/step/tool events (child's own session id).
- **The direct child linkage rides `tool.progress.metadata.sessionID`** (and is
  echoed on the spawner's `tool.success.metadata` as `status: "completed"`) —
  an authoritative call→child map that needs no ordering assumptions.
- **Continuation calls carry `sessionID` inside the tool input** (`called` /
  `input.ended`) and fire NO `session.created` — the input field only
  nominates a CANDIDATE pairing: the bridge pairs it once the child is
  verified (an earlier `session.created` for this parent, the replay-time
  server child list, or the running tool's `tool.progress`). Input alone
  never enables child routing or permission forwarding, because the input
  event is published before the server validates the continuation (a
  rejected continuation must leave no pairing behind).
- **The spawner card's title is the dispatch `description`** (Zed's own
  `spawn_agent` cards label with it). The declaration is
  DEFERRED from `input.started` to `input.ended` — the description only
  exists in the input — so the card's first sight carries it (no "subagent"
  flash, no retitle update). Fallback chain: the trimmed `description`
  (truncated to 80 chars + "…", char-boundary safe on non-ASCII) → the tool
  name. A pairing that lands before the input stream ends (synthetic
  orderings; the real wire delivers the input ~17 ms before `session.created`)
  declares the card at announce time with the fallback name instead.
- **The persisted task tool part carries NO child id in `state.metadata`** —
  the child id appears inside the result content
  (`<subagent sessionID="..." state="completed">`) and in the success
  metadata. Replay-time pairing therefore uses `GET /api/session?parentID=`
  (verified: returns the children array) + order-matching, not the part shape.
- **The child's task prompt arrives as `session.inbox.enqueued`** with
  `item.type == "user"` and `payload.text` (prefixed
  `You are a subagent spawned by another session.\n`) — projected as the
  child's `user_message_chunk` (messageId = the inbox id).

### Pairing (turn loop AND background listener, shared `SubagentTracker`)

The tracker lives on the parent's `SessionEntry` (shared, mutex-serialized):

1. Spawner-call `input.started` (`subagent`/`task`) → joins an unpaired FIFO.
2. `session.created {parentID == parent}` → pairs with the unpaired call
   whose input nominated this child, else the oldest candidate-free unpaired
   call (a call still nominating a different child is never consumed);
   `_meta.subagent_session_info {session_id, message_start_index:
   <accumulated entry count>, message_end_index: null}` is announced on the
   parent's task call BEFORE any child traffic.
3. The input `sessionID` (continuation) is recorded as a candidate on its
   observed spawner call only. It pairs immediately when the child is
   already verified (tracked child / replay-proven child list); otherwise
   the running tool's `tool.progress.metadata.sessionID` promotes the
   candidate (and is the fallback pairing when no spawner call was
   observed). Re-announce suppressed when the values are unchanged.
4. A spawner call that terminates unpaired is retired (a later child creation
   never pairs with a dead call).
5. Children with no observed spawner call buffer their events (cap 256,
   drop-oldest with a warn); the announce → flush happens in order.

### Live child streaming

A spawner call is announced in two layers, both on the PARENT session and
both BEFORE any child traffic: (1) ACP v1 `subagent_update` naming the child
session, its title and running/idle state — the update Zed uses to create the
child thread behind the card; it is sent only when the client advertised
`clientCapabilities.subagents`; (2) `tool_call_update` carrying
`_meta.subagent_session_info` with the open slice, which turns the parent's
task call into the card. A client without the `subagents` capability gets
only (2), the legacy behavior.

Child events then map through the SAME `MappingState` machinery but are
addressed to the CHILD's session id with PLAIN tool ids (no `${child}:`
namespace): inbox user item → `user_message_chunk`; text/reasoning deltas →
chunks (per assistant message id); tool events → declaration-before-update;
usage → `usage_update`. `permission.asked` from a child is forwarded as an
ACP request addressed to the CHILD session (Zed loaded it via the card),
plain ids/titles, reply routed to the ask's own session id.

Transcript slice indices (Zed's `message_start_index` / `message_end_index`):
entries = 1 per user message, 1 per distinct assistant message id, 1 per
distinct tool call id, counted persistently across turns. The announce opens
the slice at the current count (0 fresh / accumulated for a continuation).
The card SETTLES on the CHILD's own observed work end — its
`session.execution.succeeded/failed/interrupted` or its `subagent` job's
terminal `experimental.job.updated` status, whichever is seen first — by
sending the idle `subagent_update` (end_turn / error / cancelled) followed
by a settled `tool_call_update` (Completed/Failed + the closed
`message_end_index = entry_count.saturating_sub(1)`, Zed's inclusive
last-entry convention). Issue #18: the spawner's own tool terminal
must NOT settle the card — the spawner completes at
DISPATCH while the child keeps working as a background job, so a premature
settle painted the card green (completed) the moment it spawned; the
dispatch-time terminal is instead held at `in_progress` until the child's
end. In the classic foreground order (child terminal first, spawner terminal
last) the settle lands at the child's end and the spawner's mapped terminal
update still carries the final output — Zed's sticky `_meta` keeps the card
linked. Tool boundaries (`input.started` name, `called` name+first-string-arg)
aggregate as title-prefixed content lines on the parent card, kept to the
trailing 6, throttled at call boundaries only.

### Background listener routing

`session.created {parentID, title}` is learned globally; a child's events
resolve to its parent and gate on the PARENT's in-turn flag: a local parent
turn → drop (the turn loop owns the child); otherwise → project to the
child's own id (live child streaming after Zed loaded the child; background
subagents outliving the parent turn stay visible) +
drive the parent's task card while the spawner call is still declared. Remote
(TUI) turns announce/pair/close exactly like local ones, including the
capability-gated `subagent_update` announcement and the idle state on the
spawner's terminal.

### User-message attachments (`@`-files)

The server's user message records (`GET …/message`) and the remote
`session.inbox.enqueued` payloads carry a `files[]` array — the `@`-mention
chip entries (live-verified: a `POST /api/session/{id}/prompt`
with a `files` body echoes them into the inbox event, same shape as the
persisted records): `{data(base64), mime, source:{type,uri}, name}`. The
bridge decodes ONLY the link fields (`name`, `source.uri`, `mime`) — `data`
is deliberately left undeclared so serde skips the base64 payload — and
re-emits each file as an ACP `ResourceLink` user chunk right after the text
chunk, with the SAME message id (Zed merges adjacent chunks by messageId
into one user message, restoring the chips after a reload). This applies to
the replay path (`session/load` — the reload bug fix) and to the background
listener's remote-prompt projection (the server DOES forward files there).
Files without a usable uri are skipped.

### Replay (`session/load` of a parent)

The parent's replay keeps parent content in the parent stream (task call +
its result); child content is NOT inlined. Children are discovered via
`GET /api/session?parentID=<parent>` and ordered by creation time.

Pairing: a spawner call whose persisted input carries `sessionID` is a
continuation and pairs directly with that existing child (an unresolvable
target is skipped, not counted as a creating call). The non-continuation
(creating) calls pair, in chronological order, with the NEWEST children in
creation order when continuation evidence proves older creating calls were
dropped by compaction; all children when the counts already match. A count
mismatch without continuation evidence stays ambiguous and attaches no meta
rather than a wrong one. Every paired call's replayed declaration and
terminal update carries `_meta.subagent_session_info`.

When the client advertised `subagents`, each paired child is announced with
`subagent_update` on the parent BEFORE any child traffic, and the child's
history is replayed as child-id notifications after the parent transcript.
Each child history is fetched once on load and serves both
`message_end_index` (= `entry_count.saturating_sub(1)`, Zed's inclusive
last-entry convention) and the replay. A child-history fetch failure leaves
the announced child empty rather than failing the load. Loading a CHILD id
uses the existing generic load path.

## Turn-scoped staging (--zed-git-add)

The bridge-native port of the `opencode-git-add` plugin's v2 staging lane —
gated behind the `--zed-git-add` CLI flag (default OFF; with the flag off NO
tracking happens and NO git subprocess is ever spawned — every staging entry
point returns before touching state).

The data source is the server's NATIVE snapshot diff (not tool-call
results) —
each finished `session.step.ended`'s `files` lane — so `write` / `edit` /
`apply_patch` AND `bash` (any on-disk change within the session dir) are
covered by construction, with zero tool-name bookkeeping.

### Semantics

- Collect RAW `files` strings (worktree-TOP-relative — the server emits
  `git diff --name-only` paths) into the ROOT session's pending set at four
  hook sites mirroring the old tool-success hooks: the local turn loop, the
  local child route, the background listener's registered-session path, and
  the background child route (a subagent's steps accumulate under its
  PARENT's pending set, exactly like before).
- Staging at the next USER-INITIATED prompt: `git -C <cwd> add -- <resolved>`
  (the `--` stops option parsing — no shell, no globs). Paths stay raw until
  staging, then resolve against the LOCAL worktree top:
  `git -C <cwd> rev-parse --show-toplevel` (one invocation replaces
  `--is-inside-work-tree` — the top IS the guard). `..` segments normalize
  in both relative and absolute forms; anything escaping the worktree top or
  the session cwd is never staged. Missing files are staged as deletions
  only when `git ls-files` confirms an exact match in the local index.
- Staging triggers: the LOCAL
  `session/prompt` handler BEFORE the POST, and the background listener's
  first `session.inbox.delivered` of a remote execution when it belongs to an
  external user prompt.
- **User-initiated guard:** a prompt that is NOT user-
  initiated never stages. A CHILD session's own prompt never stages — its
  steps already accumulated under the ROOT's set — detected via EITHER the
  registry entry's `parent_id` (`session/load` of a child card captures
  `GET /api/session/{id}`'s `parentID`) OR the listener's `child_parents`
  map. The `parent_id` half matters for the continuation-dispatch hole: a
  child loaded from its card is registered, and its later agent-initiated
  continuation (input `sessionID`, no `session.created`) arrives as an
  inbox user item — without the guard its own snapshot diff would be staged
  as if a user had prompted it.
- Failure policy: any pre-check failure (worktree top unresolvable,
  a missing path not confirmed in the index, containment) or `git add` failure
  (after 3 retries, 500 ms apart — the plugin's budget) logs a warning and
  RETAINS the whole pending set; the next prompt retries. Never a partial
  batch, never a killed message. Log at info on success: session, path
  count, first path.

### Accepted premises (user-decided)

- The snapshot diff has NO tool attribution: anything the agent changed on
  disk inside the session dir lands in `files` — `bash` included (the old
  tool-based source missed it; this is the headline fix). Consequence,
  accepted: a concurrent manual or other-session edit inside the same
  directory within the turn window is staged too — the bridge assumes one
  session edits the same directory at a time.
- An interrupted step (no finish/failure) carries no `files` — its changes
  are not chased; they appear when a later step's diff includes them (or
  not at all if the work was discarded).
- Ignored files, paths outside the session dir, and non-git projects are
  outside the server's snapshot scope, hence never staged.


### Wires & state

- `session.step.ended` `files` — `dto::StepEnded.files: Option<Vec<String>>`,
  decoded DEFENSIVELY (a non-string-array shape degrades to `None` with one
  warn — a future dialect change never breaks the whole event decode).
- `GET /api/session/{id}` `parentID` — `dto::SessionInfo.parentID` (serde
  default; governance lane-add), the loaded-child staging gate.
- `git_add.rs` owns the pure logic (worktree-top resolution, containment,
  staging with retries) — unit-tested against real temp git repos;
  `SessionEntry` carries `git_add: Mutex<GitAddState>` (raw-string pending
  set) plus `parent_id`.

Coverage: `git_add.rs` unit tests (top-relative resolution, `..` escape
rejection, dedup, exact-path staging, pre-check retains, retry under
`.git/index.lock`) and agent-level tests (previous-turn staging, interrupted
step, child-under-parent, registered child never stages, flag OFF never
stages, failure retains, remote prompt).

## Synthetic inbox messages (--show-synthetic)

### The four inbox kinds

opencode's inbox admits four item kinds, discriminated by `item.type` on the
`session.inbox.enqueued` frame (the four payload schemas are enumerated in
the 2.5.1 spec):

- `user` — a real prompt: `payload {text, files?}` (the `POST
  /api/session/{id}/prompt` / frontend prompt).
- `synthetic` — system/plugin-injected, via the official
  `POST /api/session/{sessionID}/synthetic` endpoint (OpenAPI fixture:
  `{text, description?, metadata?, delivery?, resume?}`; any `type:"synthetic"`
  wire payload fits `{text}` only — e.g. the plan hook): background bash
  completions (`session/tool/plugin/shell.ts` →
  `sessions.synthetic({description: <command>, text: <shell …> block,
  metadata: {source: "shell", …}})`) and subagent-completion notifications.
- `compaction` / `move` — control plane, never messages.

NOTE: `description` cannot discriminate synthetic from user (the plan hook's
synthetic payload is `{text}` only, identical to a bare user prompt) — the
`item.type` lane is the ONLY reliable discriminator.

### Semantics

- `--show-synthetic` (default OFF): renders synthetic items as
  `user_message_chunk` — the payload `text` (the notification body) on the
  item's inbox id — in the LIVE background listener AND on REPLAY
  (`kind: "synthetic"` message records; same flag, same semantics). OFF:
  synthetic items are never rendered anywhere.
- **Staging guard (UNCONDITIONAL — deliberately NOT gated behind the flag):**
  synthetic / compaction / move items NEVER trigger `stage_pending`. Staging
  is user-initiated-only by definition; a synthetic completion notification
  is not a prompt. The listener's inbox branch checks the item kind before
  the local-inbox suppression / staging code, so no flag combination can
  weaken this.
- compaction / move items are always skipped entirely (never rendered, never
  staged) — control plane, out of scope for message projection.

### Replay

`kind:"synthetic"` message records decode with the existing dto (kind is a
free string); the replay mapping adds an explicit `"synthetic"` arm — flag on
→ user-chunk projection (text + any usable `files[]` links, same shape as
user records via the shared `user_message_chunks` helper), flag off → skip
.

## Shell terminal cards (--shell-terminal)

bash/shell tool calls CAN mount a display-only terminal card: the first
declaration carries `_meta.terminal_info` (snake_case, `{terminal_id, cwd}`)
AND a `{type:"terminal", terminalId}` content part on the same message, the
running/failed title is the command (`input.command ?? input.cmd`), and a
~1s output poller (`GET /api/shell/{id}/output`, cursor-incremental) streams
`_meta.terminal_output` ToolCallUpdates until the call ends — the completed
update then carries `_meta.terminal_exit` from `metadata.exit`. Behind
`--shell-terminal`: OFF by default — the card takes vertical
space, so no terminal_info/terminal content is emitted and no poller starts
without the flag.

## ACP plan updates from `todowrite` (source-verified against upstream v2.5.1)

The built-in `todowrite` tool was removed in early 2.x and restored in
2.1.0 (anomalyco/opencode#56947) behind `"experimental": { "todo": true }`
/ `OPENCODE_FLAGS=todo` — an opt-in-only flag, off by default in every
build. Its input/output shape is
`{todos: [{content, status: pending|in_progress|completed|cancelled}]}`;
`priority` is dropped (ignored if a model still sends it), and nothing
new is stored — the latest completed `todowrite` tool part *is* the
list. There is no separate todo event/store in the restored
implementation.

Bridge mapping (issue #15): a *completed* tool call named `todowrite`
(built-in or plugin-registered) projects its full input list as an ACP
plan update immediately after the tool-call completion update — live
(root, child, and background states), on `session/load`/`_session/read`
replay, and in fork-boundary projection. Plan state is never inferred
from assistant prose. `pending`/`in_progress`/`completed` map 1:1;
`cancelled` entries drop out of the replacement checklist (ACP has no
equivalent status), entries with an unknown status or no content are
skipped, `high`/`low` priorities are preserved when present and
everything else defaults to `medium`. An empty list emits empty entries
(clears the plan). Clients that advertised the `plan` capability at
`initialize` receive an identified `plan_update` (items, id
`opencode-todo`); all others receive the plain `plan` checklist.

When the flag is on, the tool registration carries the proactive-use
guidance (`packages/core/src/tool/todowrite.txt`, passed as the tool
description in 2.5.1). The bridge only projects calls that actually happen;
with the flag off (or pre-2.1 servers without a todo plugin) the server
never calls the tool and no plan update is emitted.

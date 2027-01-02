# Remote protocol, version 1

How a phone operates pi-rs on its owner's Mac. The phone and the Mac each
connect out to Tachyon Realtime. Everything between them is sealed end to end;
the server sees the size and time of frames, never a conversation, a command,
a folder or a file name. The one exception is what the owner asks their own Bot
about the sessions here, once they shared them (see Questions of a Bot).

`pi-remote` is a separate pi-rs extension. Upstream Pi has no counterpart.

## Accounts and tickets

`https://api.n1.tachy.one/v1/ai/remote-hosts`, with the signed-in user's
`Authorization: Bearer` and `x-operator-id` headers.

- `GET` answers `{"enabled": bool, "jobs_enabled": bool, "hosts": [{"id", "label", "public_key",
  "recent_jobs": [job],
  "last_connected_at", "clients": [{"id", "label", "public_key",
  "created_at"}]}]}`. `enabled: false` means the tenant cannot use this yet.
- `POST` takes one of:
  - `{"action":"register","label","public_key"}` (Mac)
  - `{"action":"unregister","host_id"}`
  - `{"action":"pair","host_id","label","public_key"}` (Mac, after the owner agreed)
  - `{"action":"unpair","host_id","client_id"}`
  - `{"action":"subscribe","host_id","public_key","push_token":text|null,"sandbox":bool}`
    (phone; see Notices)
  - `{"action":"notify","host_id","public_key","notice":"waiting"|"finished","session_ref","except":[client id]}` (Mac)
  - `{"action":"report_jobs","host_id","public_key","jobs":[job]}` (Mac, opt-in)
  - `{"action":"take_questions","host_id","public_key"}` (Mac; see Questions of a Bot)
  - `{"action":"answer_question","host_id","public_key","question_id","answer"}` (Mac)
  - `{"action":"ticket","host_id","role":"host"|"client"|"pairing","public_key"}`;
    `public_key` is omitted for `pairing`.

  and answers `{"host": {...}|null, "ticket": {"ticket","expires_at"}|null}`,
  and `"questions": [{"id","session"?}]` to `take_questions`.

Keys are X25519 public keys as 64 lowercase hexadecimal digits. A ticket works
once, for 60 seconds.

## Coding Jobs

Each report starts with a fresh authenticated GET. The Mac checks `enabled`,
`jobs_enabled`, the Mac's registered ID and public key, and the IDs and keys
of locally paired phones. The POST uses the same bearer and tenant. A probe
with no pending jobs ends after the GET. This optional report is separate
from the encrypted phone channel. Each batch contains at most 20 jobs with
exactly these fields.

- `job_ref` is a new random UUID v4 in 32 lowercase hexadecimal digits.
- `environment` is `mac` or `workspace_vm`.
- `state` is `running`, `finished`, `failed`, `cancelled` or `interrupted`.
- `started_at` and `updated_at` are RFC 3339 UTC timestamps.

The reference stays the same across retries and completion. A Mac receipt
begins when a phone's idle prompt is accepted. The Mac keeps the association
with its session in memory. After a daemon restart, unfinished jobs are
marked interrupted.

With a matching registration and `enabled: true`, a missing `jobs_enabled`
field pauses uploads and retains the queue. POST 400 and 422 also pause
uploads when a write might have reached an older node. The Mac checks again
after 60, 120, 240 and then 300 seconds. A GET with `jobs_enabled: false`
or a POST 403 keeps the local history and opt-in, makes prior entries
permanently local, and stops recording new jobs. Even completion of a
previously running job stays local. Only a fresh positive GET resumes
collection. A missing field cannot override an earlier explicit denial.
Lost authority, a registration mismatch, unpairing or local opt-out
invalidates outstanding requests and removes the local journal.

For a confirmed update on `https://api.n1.tachy.one`, the CLI can construct
`https://platform-ui.txcloud.app/coding-jobs/mac-<job_ref>?tenant=<tenant_id>`.
The CLI validates both IDs and uses a fixed origin. The link carries no
credentials and the web app checks account access on every visit.

Garden can launch `pi-remote jobs track-vm --tenant <id>` with a stdin pipe
while a VM job runs. This helper uses the existing local hub only. Garden
writes exactly one of `finished\n`, `failed\n`, or `cancelled\n` to the pipe.
EOF without a result or a 24-hour timeout interrupts the receipt. If sharing
is disabled or the paired tenant differs, the helper exits immediately.
Garden can ignore the helper's exit status.

## Questions of a Bot

A person can ask their own Tachyon Bot about the sessions on this Mac. While
they wait, the relay sends the Mac the text message `{"type":"asked"}`. It
carries nothing else, and anyone who knows the host's ID can cause it. The Mac
then posts `take_questions` with its owner's bearer. The server gives the
questions of this owner to this registration only. A question without `session`
asks for the list, and one with it for that session. The Mac answers each with
`answer_question`:

- `{"status":"not_shared"}` unless the owner ran `pi-remote bots on` for this
  registration. Nothing of a session leaves the Mac then.
- `{"status":"sessions","sessions":[{"id","title","folder","state","agent"?,"updated_at"?}]}`,
  the newest sessions that are not archived, at most 100 and 64 KiB.
- `{"status":"transcript","session":{...},"messages":[{"from":"person"|"agent","text"}],"cut":bool}`,
  the last messages, at most 24 KiB and 4 KiB each. Commands, their output and
  diffs are never sent.
- `{"status":"missing"}` for a session it cannot read.

The server keeps an answer encrypted and deletes it once the Bot has read it. A
question expires after 30 seconds; one left behind by a turn that broke off is
deleted with the next question of anyone. What the Bot says stays in its chat.

## Socket

`wss://tachyon-realtime.txcloud.app/v1/realtime/channels/connect` with the
header `x-realtime-ticket: <ticket>`. Never put the ticket in the URL.
Refusals: 401 ticket, 409 the Mac is offline, 429 too many phones.

Text messages come from the relay. The first is `{"type":"ready","expires":ms}`.
Send the text `ping` every 25 seconds; the relay answers `pong`. No answer for
60 seconds means the connection is gone. Binary messages are frames of the
other device. A phone's frame is one Noise message of at most 65,535 bytes. The
Mac's side carries a 4 byte big-endian peer number before it, and also receives
`{"type":"joined","peer","role","key"}` and `{"type":"left","peer"}`, and may
send `{"type":"drop","peer"}`.

Close codes: 4001 the Mac went offline, 4002 replaced by a newer process on the
Mac, 4003 renew with a new ticket, 4004 no longer allowed.

## Encryption

[Noise](https://noiseprotocol.org/noise.html) revision 34. The phone is the
initiator. The prologue is the ASCII text `pi-remote-v1`.

- Pairing: `Noise_XXpsk3_25519_ChaChaPoly_SHA256`. The 32 byte pre-shared key
  comes from the QR code. The payload of the third message is
  `{"label":"<phone name>"}`. Other payloads are empty.
- Every later connection: `Noise_KK_25519_ChaChaPoly_SHA256` with the two
  registered keys. Payloads are empty.

After the handshake, one JSON message is cut into chunks of at most 65,000
bytes. Each chunk is sealed on its own as `flag || chunk`; flag `1` means more
follows, `0` ends the message. A message is at most 8 MiB. A frame that does not
open ends the connection.

## Pairing

`pi-remote pair` shows a QR code that is good for 5 minutes and one phone:

```
tachyon-ai://pi-remote?v=1&host=<host id>&key=<Mac public key>&secret=<base64url, 32 bytes>
```

1. The phone gets a `pairing` ticket for `host` and opens the socket.
2. After the handshake it checks that the Mac's static key equals `key`.
3. Both sides show the same 6 digits: the first 4 bytes of the handshake hash,
   big-endian, modulo 1,000,000, padded with zeros.
4. The owner confirms on the Mac. The Mac registers the phone and sends
   `{"type":"paired","label":"<Mac name>"}` or `{"type":"refused"}`.
5. The phone stores the Mac's id, key and label with its private key, and
   connects again as a `client`.

## Joining without a QR code

A phone of the same owner can also be let in by one that is already paired, so
a new phone needs neither the QR code nor the computer.

1. The new phone gets a `pairing` ticket for a `host` that the server lists for
   this person, and opens the socket. Its first handshake message carries
   `{"join":1}`, and its `psk` is 32 zero bytes. The Mac's handshake message
   carries `{"join":1}` too. If it is empty, this Mac's pi-remote is too old.
2. The phone's last handshake message carries `{"label","commit"}`. `commit` is
   the hex of `SHA256("pi-remote-join-v1" || P)` for 32 new random bytes `P`.
3. The Mac sends `{"type":"join","number":"<hex of 32 random bytes M>"}`, or
   `{"type":"refused","reason":"busy"}` if another phone is asking or too many
   requests failed. Only then the phone sends `{"number":"<hex of P>"}`.
4. The new phone and every paired phone show the same 6 digits: the first 4
   bytes of `SHA256("pi-remote-join-v1" || h || P || M)`, as above, where `h` is
   the handshake hash. For `h`, `P` and `M` of 32 bytes `01`, `02` and `03` each,
   they are `895252`.
5. Paired phones get the event `{"type":"join","join":{"id","label","code"}}`,
   also after `hello`. `"join":null` says that the request is over. The owner
   compares the digits and answers with `join.answer`.
6. The Mac registers the phone and answers it as after a QR code. A request
   waits for 3 minutes.

No secret vouches for the phone here, so the digits carry all of the trust.
Someone between the two devices, such as the relay, has to fix both handshakes
and a commitment before it sees the number of the other side. It then gets one
guess in a million for each request that the owner would have to accept. The
phone must not show its number before it has the Mac's.

## Messages

The phone sends `{"id":"<uuid>","method":"...","params":{...}}`. The Mac answers
`{"id","result":{...}}` or `{"id","error":{"code","message"}}`. After a lost
connection the phone repeats an unanswered request with the same `id`; the Mac
runs an `id` once and repeats its answer. It remembers the last 512 ids of each
phone while the background process lives. Error codes: `invalid`, `not_found`,
`busy`, `restarted`, `failed`, `chatgpt_login`, `model_unavailable`.

Host ids match `rh_[0-9a-z]{26}`. The phone refuses a QR code with an unknown,
missing or repeated name.

`hello` tells `instance`, a string that changes when the background process
restarts. If it changed, the phone must not repeat a mutating action, including
either form of create or prompt, model changes, archiving, deleting, adding
folders and answers to approvals.
It reads the session again and asks the
person to check.

| Method | Params | Result |
| --- | --- | --- |
| `hello` | `{"protocol":1}` | `{"protocol":1,"instance","label","version","aiReview":true,"folders":[{"path","name","new_worktree"?}],"model_selection":true,"mode_selection":true,"session_archive":true,"join":true,"allow_always":true,"folder_add":true,"folder_browse":true,"workspace_vm":bool}` |
| `folders.add` | `{"folder"}` | `{"folders":[...]}`; adds an absolute folder of this Mac to `hello`'s folders and keeps it after a restart. `not_found` when it does not exist, `invalid` for a relative path or the root folder. Only with `"folder_add":true` in `hello` |
| `folders.browse` | `{"path"?}` | `{"path","parent","home","folders":[{"path","name","new_worktree"?}],"truncated":bool}`; lists the folders directly below `path`, or the home folder without one. Hidden folders are left out, at most 300 are returned, and `parent` is null at the root. `not_found` when it does not exist, `invalid` for a relative path. Only with `"folder_browse":true` in `hello` |
| `sessions.list` | `{"archived"?:bool}` | `{"sessions":[Session]}`, newest first, at most 100; only archived ones with `archived: true`, only the others without |
| `session.open` | `{"session","epoch"?,"after"?}` | see below |
| `session.close` | `{"session"}` | `{}` |
| `session.create` | `{"folder","text","aiReview":true,"mode"?,"verified"?,"worktree"?}` | `{"session":"<session id>"}`; `folder` is a `path` from `hello` |
| `session.createWithModel` | `{"folder","text","provider","id","aiReview":true,"mode"?,"verified"?,"worktree"?}` | As above, after the child confirms the model |
| `session.prompt` | `{"session","text","aiReview":true,"fork"?}` | `{"session","queued":bool}`; while a turn runs the text steers it |
| `session.promptWithModel` | `{"session","text","provider","id","aiReview":true}` | As above, requiring the current model to match |
| `session.abort` | `{"session"}` | `{}` |
| `models.list` | `{"session"}` | `{"models":[{"provider","id","name"}],"current":{"provider","id"},"signed_in":bool}` |
| `models.forFolder` | `{"folder"}` | As above, without a current model or a saved conversation |
| `session.model` | `{"session","provider","id"}` | `{}`; `busy` while a turn runs |
| `session.mode` | `{"session","mode":"ai"\|"auto"\|"confirm","verified":bool}` | `{}`; `ai` and `auto` need `verified: true` |
| `session.archive` | `{"session","archived":bool}` | `{}`; `busy` while a turn runs |
| `session.delete` | `{"session"}` | `{}`; `busy` while a turn runs or a terminal has it open |
| `approval.answer` | `{"session","approval","decision":"allow_once"\|"allow_session"\|"allow_always"\|"deny","verified":bool}` | `{}`; `not_found` when it was already answered |
| `rules.list` | `{}` | `{"rules":[{"id","folder","command","created_at":ms}]}`, newest first. Only with `"allow_always":true` in `hello` |
| `rules.remove` | `{"rule"}` | `{}`; `not_found` when it was already removed |
| `join.answer` | `{"join","decision":"allow"\|"deny","code","verified":bool}` | `{}` once the new phone is registered; `not_found` when the request is over, `failed` when the server refuses it. `allow` needs the digits that were shown and `verified: true`. Only with `"join":true` in `hello` |
| `session.diff` | `{"session"}` | `{"diff":"<unified diff>","truncated":bool}` of the working folder |
| `session.app` | `{"session","item","action":"open"}`, or `"call","tool_name","arguments"?,"confirmed"?`, or `"read","uri"` | see MCP Apps |
| `workspace.models` | `{}` | `{"signed_in":bool,"models":[{"provider","id","name"}]}` from Garden |
| `workspace.start` | `{"verified":true,"mode","text","prompt","model"?}` | `{"run":"<32 lowercase hex>"}` |
| `workspace.list` | `{}` | `{"runs":[Summary]}` for the requesting phone |
| `workspace.read` | `{"run"}` | Summary with available result fields |
| `workspace.cancel` | `{"verified":true,"run"}` | `{}` when cancellation has been requested |

The optional `model_selection` flag enables `models.forFolder` and the two
`WithModel` actions. Never retry those actions as a plain create or prompt.
The selected model is a (provider, id) pair. The request id is outside
`params`. A Mac without the flag can still change ordinary models through
`models.list` and `session.model`.
Amazon Bedrock is listed only when pi has AWS credentials for it, or while the
conversation uses it.

The optional `mode_selection` flag allows `mode` (`ai`, `auto` or `confirm`)
in both ways to create. The Mac applies it before the first message. `auto`
needs `verified: true`. Without `mode` the session starts in AI review. A Mac
without the flag ignores `mode`, so the phone must not offer the choice there.

A folder with `"new_worktree":true`, since 0.9.10, takes `"worktree":true` in both
ways to create. The Mac then makes a worktree of its repository in
`.claude/worktrees/task-<8 hex>`, on a new branch of that name, and the session
works there. It starts from the newest commit of the remote's default branch,
fetched at that moment, or from `HEAD` without a remote. Changes that are not
committed in the chosen folder are not in it, nor are files that Git ignores.
If the remote does not answer, the session starts from what was fetched before
and says so in a `notice`. The answer can take two minutes. If the session does
not start, the worktree and its branch are removed again. Otherwise they stay,
also when the session is deleted. A Mac without the flag ignores `worktree`, so
the phone must not offer it there.

The optional `session_archive` flag allows `session.archive`, `session.delete`
and the `archived` parameter of `sessions.list`. Archiving only changes the
list. A session that is continued after that, on the phone or the Mac, returns
to it by itself. Deleting removes the conversation from the Mac for good and
leaves its folder alone, so the phone asks the person first. Work of a Bot can
be archived but not deleted. The Mac ends its own idle worker before either.

`signed_in` describes ChatGPT plan access only. It is null if the separate
lookup failed. Only models from the checked `openai-chatgpt` account appear
in that group. `other_unavailable: true` indicates a failed general listing.
The Mac checks login again before selecting a plan model or sending a turn.
Browsing a sleeping plan session does not start a worker. The next turn
resumes with the verified provider and model and checks the worker's state.
It does not send the prompt if the account is missing or the selected
provider or model changed. Keep the draft on the phone for the user to retry.

`Session` is `{"id","title","folder","folder_name","updated_at":ms,"state":"idle"|"running"|"waiting","in_terminal":bool,"repository"?,"worktree"?,"bot"?,"agent"?}`.

`repository` lets a phone put the work on one repository together, whichever
folder or computer it runs in. It is `owner/name` on GitHub and `host/path`
elsewhere, from the remote `origin` or else the first one. It is empty when the
folder has none, and absent when it cannot be told, as when the folder is gone,
or the computer runs a version before 0.6.7.

`worktree` is `true` for work in a worktree of the repository and missing
otherwise, and before 0.9.5. Such folders have random names, so `folder_name`
is then the repository's name where it is known. A worktree that Claude Code
made keeps its repository after it is removed.

`bot` is there for work that a Tachyon Bot asked this Mac to do with
`tachyon worker own`. It is
`{"job":"...","pull_request":"https://github.com/..."|null}`. `job` is the
Coding Job it started with. A phone continues the work with
`POST /v1/ai/bot-work/{job}/messages` of Tachyon Cloud, which hands it to the
worker. A Mac before 0.6.5 sends no `job`.
Here phones only read such a session: `session.open`, `session.close` and
`session.diff` work, as does `session.archive`, and everything that would
continue, stop, change or delete it is refused with `invalid`. Only the worker continues it, in its sandbox. The Mac
reads its file once a second while a phone has it open, so replies arrive
whole. `folder_name` is the repository's name. `hello` does not offer its
folder for a new session.

`agent` is `"claude-code"` for a conversation of Claude Code, `"codex"` for one
of Codex, `"antigravity"` for one of Antigravity and missing for one of pi-rs. Every method works alike. Its models have
the same word as provider: `models.forFolder` offers them beside the others
while that agent is signed in, and `models.list` of such a session offers only
them. Changing between agents within a session is refused with `invalid`.
`in_terminal` says that the agent has it open on the computer. Then a phone
reads along, a message is refused with `failed`, and deleting with `busy`.
Since 0.9.1 the Codex that has a conversation open takes messages for it, with
its own model and permissions: `session.prompt` answers once it accepted one,
which takes up to half a minute, or with `failed` after the message was
withdrawn. While it works, `session.prompt` is refused with `busy`.
`session.model` is refused with `failed`.

Since 0.9.9 `session.prompt` and `session.promptWithModel` take `"fork":true`
from a phone that can change to another session. If Claude Code has the
conversation open, the message then starts a copy with the same model and mode,
and the answer's `session` is the copy. The phone opens it. In all other cases
`session` is the one it asked for. While Claude Code works there or waits for an
answer, this is refused with `busy`. Without `fork` the message is refused with
`failed` as before.

Codex can change several files in one step. The approval and the item then have
the tool `apply_patch`, with all paths and the whole diff. Access to a host asks
with the tool `network`.

`session.open` subscribes to one session and answers
`{"session":Session,"epoch","seq","reset":bool,"items":[Item],"events":[Event],"approvals":[Approval],"model":{"provider","id"}|null,"mode":"auto"|"confirm","aiReview":bool}`.
An older Mac sends no `mode`; it always confirms.
With `reset: true`, replace everything with `items`. With `reset: false`, `items`
is empty and `events` continues after `after`. These events come bare, without
the envelope below: they are in order, have no gap and end at the answer's `seq`. Only the opened session sends
events. Opening another session closes the first. `epoch` is a string.

Events are `{"event":{...},"session","epoch","seq"}`. `seq` grows by one per
session. A gap, or another `epoch`, means: open again.

- `{"type":"item","item":Item}` adds the item, or replaces the one with its `id`.
- `{"type":"append","id","text"}` adds text to the end of an item's `text`, or of
  a tool's `output`.
- `{"type":"state","state"}`
- `{"type":"approval","approval":Approval}`
- `{"type":"approval_done","id","decision":"allowed"|"denied"|"expired","by":"phone"|"terminal"|"system"}`
- `{"type":"model","provider","id"}`
- `{"type":"mode","mode","aiReview":bool}`

`{"event":{"type":"sessions"}}` without a session says that the list changed.
`{"event":{"type":"power","power":Power|null}}` without a session tells the
battery, soon after `hello` and when it changed. `Power` is
`{"percent":0-100,"plugged":bool}`, or null for a Mac without a battery. The Mac
looks every 30 seconds while a phone is connected.

`Item` has `id`, `kind`, and by kind:

- `user`: `text`
- `assistant`: `text` (Markdown), `done`
- `tool`: `name`, `title` (one line), `status` (`running`, `done`, `failed`,
  `denied`), `output` (text, may be cut), `diff` (unified diff or null), and
  `app` (`{"server"}`) when the result has a page
- `notice`: `text`, `level` (`info`, `error`)

`Approval` is `{"id","tool","title","detail","diff":text|null,"folder","complete":bool,"can_allow_session":bool,"can_allow_always":bool,"reason":text|null,"expires_at":ms}`.
`detail` is the full command or arguments. When `complete` is false the Mac
could not send all of it and refuses `allow_*`; only `deny` works.
`reason` is why the agent wants it, in the agent's own words. It is not checked:
show it as the agent's words, and never in place of `detail`.
`can_allow_session` is true for an `edit` or `write` inside the session's
folder. Links are followed, and Git's own `.git` directory does not count as
inside. `allow_session` then covers later changes of that kind and nothing else.
It is also true for a command of Codex that asks for nothing beyond the command
itself. `allow_session` then covers exactly the same command in the same folder,
until the Codex process of this conversation ends.
`can_allow_always` is true for a command that asks for nothing beyond the
command itself. `allow_always` then covers exactly the same command in the same
folder, in every session and after a restart, until `rules.remove`. It also
covers it in AI review, except for what AI review blocks. The Mac keeps the
rules in `allowed.json` beside its key, and asks when it cannot read them. A
Codex that is open at the computer asks each time.

A message that starts with a `/` command is refused with `invalid`: an
extension's command runs its own code, which no approval covers. Paths and
`/skill:` are ordinary messages.

## MCP Apps

An MCP server can offer a page for the result of a tool
([MCP Apps](https://modelcontextprotocol.io/extensions/apps/overview)). pi names
it, and the `tool` item then has `app`. The phone names the item; the server and
the page come from the Mac. `session.app` answers by `status`:

- `page`, to `open`: `html`, `csp` (`connect_domains`, `resource_domains`,
  `frame_domains`, `base_uri_domains`), `prefers_border`, and the `arguments`
  and `tool_result` that the page is given.
- `result`: `result` is the server's own answer, at most 512 KiB.
- `confirmation_required`: the server did not say that the tool only reads.
  The phone asks the person and sends the call again with `confirmed: true`
  and a new `id`.

The phone shows the page without access to the app, its storage or the network
beyond `csp`. The Mac keeps the newest 32 pages of a session, and runs
`pi mcp app <server>` in the session's folder, so the folder's MCP settings of
that moment and its trust decide. It refuses tools that the server keeps from
pages. Only pi conversations have pages: Claude Code does not name them. Work of
a Bot is refused like every other change. A call is run once for its `id`.

## Workspace VM

`workspace_vm: true` advertises the optional Garden installation on Apple
Silicon. The phone uses its existing Mac unlock gate. Only `workspace.start`
and `workspace.cancel` are mutations. They require `verified: true` and use
the same per-phone replay cache as session creation. Never replay them after
an instance change. Reads do not populate the cache. All parameters are
exact. No paths, commands or credentials are accepted.

For `read` and `edit`, `text` and `prompt` must be nonblank UTF-8 strings
without NUL, limited to 16,384 and 16,000 bytes respectively. For `verify`,
both must be empty. Garden generates the challenge. The optional model ID
matches `[A-Za-z0-9][A-Za-z0-9._-]{0,127}`. Garden checks the selected model
against its own ChatGPT account. Omit the field to use the account default.
The model list contains only `openai-chatgpt` entries, or an empty list and
`signed_in: false` when signed out.

The Mac acknowledges a valid start with a new random reference. Poll list
or read for progress. The Mac allows one VM run at a time, including during
disposal. Summary is `{"run","mode","state","started_at","updated_at"}`.
Times are RFC 3339 UTC. States match Coding Jobs. List returns at most 20
entries in reverse start order. Only the originating pairing can read or
cancel a run. A finished read can include `answer` (65,536 UTF-8 bytes) and,
for edit only, `edited` (16,384 UTF-8 bytes, possibly empty). These fields
expire 30 minutes after completion. A failed run may include `failure` as
`chatgpt_login`, `model_unavailable`, `busy`, `unavailable` or `failed`.
Unpairing or replacing the Mac registration clears the affected in-memory
history. Losing the relay alone does not cancel work.

The Mac runs `/usr/bin/python3 -I` with the resolved owner-installed
`vm_phone.py`. One JSON request goes to stdin followed by EOF. The helper
receives only `{"action":"models"}` or
`{"action":"run","mode","text","prompt","model"?}`. The Mac bounds input
at 262,144 bytes, stdout at 524,288 bytes and discards stderr. Model lookup
has a 100-second limit and a run has 20 minutes. On cancellation the Mac
sends TERM to Python and allows 60 seconds for cleanup. Garden owns the VM
lifecycle. Only the daemon reports a phone-triggered VM run to Coding Jobs
when opted in, using the same reference and no content.

## Approval

The `hello` result advertises support with `aiReview: true`. The updated phone
does not start a session on a hub missing this capability, because the first
prompt may run immediately. The hub applies the default before the first prompt.

| Policy | session.mode request | Open result and mode event |
| --- | --- | --- |
| AI review (default) | `ai` | `mode: "confirm", aiReview: true` |
| Manual confirmation | `confirm` | `mode: "confirm", aiReview: false` |
| Full auto | `auto` | `mode: "auto", aiReview: false` |

A phone indicates it understands AI review on each create or prompt request
with `aiReview: true`. Without that flag a turn in AI mode requires manual
approval, even if a supporting phone is also connected.
An older phone can decode both guarded modes as `confirm`. Selecting either
`ai` or `auto` requires fresh owner verification. The Mac persists the mode
and invalidates pending reviews and session grants when it changes. The first
phone prompt is the review context. An intervening steer, an unknown context
or a failed local inference defers to the person. A pending review is bound
to one live dialog and discarded on cancellation or settlement. AI review
never offers or honors `allow_session`. The [decision table](docs/src/ai-review-rules.md)
describes how the Mac combines policy and model output.

The phone may enable an allow button only after the person could see all of
`detail` and `diff`, and sends `verified: true` only after Face ID, Touch ID or
the passcode succeeded within the last 5 minutes. The Mac refuses `allow_*`
without it. The Mac trusts a paired phone to tell the truth here.

Words from the phone make tools ask from the moment they arrive. Only a turn
typed on the Mac ends that, and only once nothing the phone said can still be
waiting to run, also after a failed run or a restart.

The terminal shows the same question with "No" selected, and the first answer
counts. When a call is too long to show there, the other choice says so; the
phone shows all of it.

## Notices

`GET` also answers `"notices": bool`, whether the server can send them, and
`"notices": bool` for each client, whether it takes them. An older server has
neither.

The Mac asks the server to notify when a tool has waited for permission for 3
seconds, once for each question and phone, and 3 seconds after a run ended that
a phone took part in. It leaves out phones that show the session. The server
words the text and adds only the Mac's label, so nothing of the conversation
reaches it or Apple. A Mac may send 20 a minute.

`session_ref` is the first 32 hexadecimal digits of the SHA-256 of
`pi-remote-notice`, the host id and the session id, separated by line feeds.
The phone compares it with the sessions the Mac lists. The notification carries
`pi_host` and `pi_session` with the two values, and no button: a tool is allowed
only after the person saw what it does.

## On the Mac

- The background process (`pi-remote serve`) holds the keys and the connection.
  It listens on `remote/hub.sock` in the agent directory, for this user only.
- Beside each open terminal session, pi-rs runs this extension as a session
  service. It reports events to the background process and carries out what the
  phone asks. The terminal's worker stays the only writer of the session file.
- For a session that no terminal has open, the background process runs
  `pi --mode rpc --acp-permissions`. It ends 10 seconds after its last use, or
  at once when a terminal wants the session. While it works, the session file
  is locked and the terminal cannot open it.
- For a conversation of Claude Code it runs the installed `claude -p` with
  streaming JSON in both directions. A hook makes every tool that is not known
  to only read ask for permission, whatever the settings allow, and the answer
  comes from the same approval as for pi-rs. Claude Code signs in by itself;
  this process handles no credential.
- For a conversation of Codex it runs the installed `codex app-server` over
  standard input and output, with the read-only sandbox, approvals on request
  and a person as the reviewer. It refuses to work if Codex reports other
  settings. Command rules that the owner saved in Codex still apply. Codex signs
  in by itself; this process handles no credential.
- For a conversation of Antigravity it runs the installed `agy acp`, which
  speaks the Agent Client Protocol over standard input and output. Each
  conversation gets the additional folder `remote/antigravity-gate`, whose
  `PreToolUse` hook runs `pi-remote antigravity-hook`. That hands the call to
  this process through a Unix socket in a private temporary directory, named by
  `PI_REMOTE_GATE`, and waits for the decision. A yes is `auto_approve`, so
  Antigravity's own deny rules still apply; any failure is a no. Without the
  variable, in a terminal, the hook decides nothing. A tool that runs before any
  hook reported ends the process. Antigravity signs in by itself; this process
  handles no credential.
- `remote/asks/` contains a per-session `.confirm` policy (empty for manual,
  `ai` for AI review, `auto` for full auto). Unknown contents fail to manual.
  The default is AI review when the file does not exist. The hub writes
  the marker before forwarding a phone prompt so older hooks still consult
  the hub. A separate `.json` records outstanding phone input. An input hook
  clears it once the person at the Mac starts a local turn with nothing
  outstanding from the phone.
- Hooks run in the order in which extensions are loaded. An extension that
  rewrites tool calls belongs before this one, or it changes what was allowed.
- The hook that asks belongs to this extension. Opening a session with
  `--no-extensions`, or after removing the extension, opens it without asking.

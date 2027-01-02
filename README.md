# pi-rs-tachyon

`pi-remote` is a [pi-rs](https://github.com/quantum-box/pi-rs) extension. With
the Tachyon AI app for iPhone or Android, read this computer's sessions, send messages, approve
tools, see changes, choose the model and stop a turn.
Upstream Pi has no counterpart. macOS and Linux only.

## Set up

1. Install pi-rs in a version that has the `--acp-permissions` option, and the
   `tachyon` CLI. Run `tachyon auth login`.
2. Install the extension:

   ```sh
   cargo install --locked --git https://github.com/quantum-box/pi-rs-tachyon.git
   pi install ~/.cargo/bin/pi-remote
   ```

3. Run `pi-remote pair` and scan the code with the app, signed in to the same
   account and tenant. Compare the six digits and answer `y`. `--tenant` selects
   a tenant other than the CLI's active one.

   Without a camera, paste the link that is printed below the code.

   The Tachyon AI app for Mac finds this computer by itself: open Workspace
   while a phone is paired or the code is shown, signed in to the same account
   and tenant. It reads `~/.pi-rs/remote/app/link.json`, which only your user
   can read and which works once. After `pi-remote remove` of that app, it
   needs the link again.

   On Linux, such as your own server, the steps are the same. The phone shows
   the host name; `--name` chooses another one.

From then on, just use `pi`. A small background process connects while at least
one phone is paired. The conversation, commands and files are sealed between
the Mac and the phone. Sharing run states with Coding Jobs is optional.

## Choose a model

For ChatGPT plan usage, run `pi login openai-chatgpt` on the paired Mac.
Approve plan usage in the browser, then refresh the model list on the phone.
The account and workspace determine which models are available. The Mac checks
the OAuth login with pi and sends the phone only model identifiers and names.
An OpenAI API key or a Codex login does not enable this section.

After updating the extension, run `pi-remote start` to switch an idle paired
Mac to the installed version. If a turn is running, finish it first. Pairing
and the account stay in place.

- On a new conversation, choose the model before sending the first message.
  Leaving the choice at the Mac's default continues to use its usual settings.
- In an idle conversation, tap the current model or open the conversation menu.
  Older phones use the menu and list the plan under `openai-chatgpt`.
- If a terminal was already open before login and cannot use the new account,
  open that session again on the Mac. Check the selected provider before sending.
- Run `pi logout openai-chatgpt` on the Mac to sign out. To remove the phone's
  access to this Mac, see **Manage** below.

## Pages of MCP servers

Some MCP servers offer a page for the result of a tool (MCP Apps). In a pi
conversation, the phone can open it below the tool. The page runs on the phone
without its data or your sign-in; what it asks for goes through the MCP
settings of the conversation's folder on this computer. A tool that is not
marked as read-only asks you first. This needs a pi with `pi mcp app`.
Claude Code conversations have no pages.

## Claude Code

If Claude Code is installed on this computer, the phone also lists its
conversations and offers its models under `claude-code`. Sign in once on the
computer with `claude auth login`. `pi-remote` starts your own, unmodified
`claude` and never reads or stores its login. Use counts toward your Claude
plan, or toward whatever you set up in Claude Code. An `ANTHROPIC_API_KEY` in
pi's environment is not passed on.

- Choose a `claude-code` model before the first message of a new conversation.
  A conversation stays with Claude Code or with pi; within Claude Code you can
  change the model.
- The modes below apply as they do to pi. Everything but reading and
  Claude's own task list asks, also what your Claude Code settings allow.
- A conversation that is open in Claude Code on the computer can be read while
  it runs. Claude Code takes no message of yours from another program, so a
  message from the phone goes on in a copy named `…（続き）`. The open
  conversation stays as it is and does not learn of the copy. While it works or
  waits for your answer there, no copy is made. An app that cannot follow into
  the copy asks you to close the conversation first.
- In a folder where you never answered Claude Code's trust question, the
  folder's own settings, hooks and MCP servers stay off.
- Claude Code's questions with choices, plan mode and background commands are
  not available from the phone.
- The list shows the 50 newest conversations, without those that other
  programs started.

## Codex

If Codex is installed on this computer, the phone also lists its conversations
and offers its models under `codex`. Sign in once on the computer with
`codex login`. `pi-remote` starts your own, unmodified `codex app-server` and
never reads or stores its login. Use counts toward your ChatGPT plan, or toward
whatever you set up in Codex. API keys of OpenAI in pi's environment are not
passed on.

This is for your own computer and your own account. OpenAI does not permit
app-server sign-in [for commercial or hosted services](https://learn.chatgpt.com/docs/app-server).

- Choose a `codex` model before the first message of a new conversation. A
  conversation stays with Codex; within it you can change the model.
- The modes below apply as they do to pi. Codex runs in its read-only sandbox.
  A command that only reads runs directly. File changes, commands that need
  more, and the tools of MCP servers and apps ask. The model itself requests
  that approval. A small one may instead report that it could not write; tell it
  to request approval then.
- A question shows Codex's reason. "Allow for this session" on a command covers
  exactly that command in that folder, until Codex ends, which it does after
  some idle time. **Always allow** below does not depend on that process.
- **Commands that you always allowed in Codex** (`~/.codex/rules`) run outside
  the sandbox without asking on the phone too. Codex offers no way to turn
  these rules off for one conversation. Remove the ones that are too broad.
  The same holds for a single MCP tool that you set to run without asking.
- You can send to a conversation that is open in Codex on the computer, such as
  in the ChatGPT app, while Codex is not working on it. That Codex takes the
  message from its queue, usually within ten seconds, and runs it **with the
  model and the permissions that are set there**. The modes of the phone do not
  apply, and questions appear on the computer only, unless you turn on the
  following. A message that is not taken within 20 seconds is withdrawn. While
  Codex works, the phone reads along.
- `pi-remote codex-approvals on` adds a `PermissionRequest` hook to
  `~/.codex/hooks.json`. Codex runs it only after you trust it: start `codex`,
  enter `/hooks`, and trust the one of pi-remote. Then the phone gets the
  questions of a run that a phone started, and the computer does not show them.
  After 30 minutes without an answer, or when `pi-remote` does not run, Codex
  asks at the computer. Runs that you start there ask there as before. Nothing
  is allowed unasked, whatever the phone's mode is. `off` removes the hook.
- Codex's questions with choices, forms of MCP servers and interactive commands
  are not available from the phone.
- The list shows the 50 newest conversations, without those that other
  programs started.

## Antigravity

If the Antigravity CLI is installed on this computer, the phone also lists its
conversations and offers its models under `antigravity`. Sign in once on the
computer with `agy login`. `pi-remote` starts your own, unmodified `agy acp`,
its documented server for editors, and never reads or stores its login. Use
counts toward your Google plan. API keys of Gemini in pi's environment are not
passed on. Google permits this
[through the interfaces of the unmodified program](https://antigravity.google/terms),
not with its login in another one.

- Choose an `antigravity` model before the first message of a new conversation.
  A conversation stays with Antigravity; within it you can change the model.
- The modes below apply as they do to pi. Commands, file changes, MCP tools and
  workflows ask, also those that you allowed in Antigravity or that one of its
  subagents wants. Reading inside the folder, its own notes and web searches
  follow Antigravity's settings. What you forbid there stays forbidden.
- For that, `pi-remote` adds a folder with a hook, `remote/antigravity-gate` in
  the agent directory, to conversations that the phone uses. Your own settings
  are not changed. The conversation keeps the folder when you continue it in a
  terminal; there the hook decides nothing. If Antigravity does not run the
  hook, `pi-remote` stops the conversation.
- A conversation that is open in Antigravity on the computer can be read while
  it runs. Close it there before you continue it on the phone.
- Antigravity's questions with choices are not available from the phone; it is
  told to ask in its reply.
- Deleting uses `agy conversations clean`. Antigravity leaves its notes and a
  log of the conversation under `~/.gemini/antigravity-cli/brain`.
- The list shows the 50 newest conversations of the CLI. Those of the
  Antigravity app and IDE are kept elsewhere and do not appear.

## Start in a new worktree

When the chosen folder belongs to a Git repository, the app can start the
conversation in a new worktree, so it does not mix with what you have open. The
Mac fetches the newest commit of the default branch and makes the worktree in
`.claude/worktrees/task-…` of the repository, on a branch of the same name. Your
own folder and branch stay as they are. Uncommitted changes and files that Git
ignores, such as `.env`, are not copied. Worktrees stay until you remove them:
`git worktree remove .claude/worktrees/task-…`.

## Archive or delete a conversation

Press and hold a conversation in the app's Workspace list. Archiving hides it
until you take it back or continue it. Deleting removes the conversation from
this Mac for good. Neither touches the folder it worked in. A conversation that
is running cannot be archived or deleted, and one that is open in a terminal
cannot be deleted. Work of a Bot can only be archived.

## Workspace VM on your Mac

On an Apple Silicon Mac, install the VM-enabled edition of Garden first.
It includes `vm_phone.py` and `bin/workspace-executor-linux-arm64` in the
current Garden release. Sign in to ChatGPT separately in Garden. Run
`pi-remote start` with the new extension while the Mac is idle, then
reconnect from the paired iPhone. The app offers Workspace VM only when
the Mac can use both installed components. The extension installs nothing.

Choose a Garden model or leave the default. You can ask about text, request
an edited copy or verify the setup with a generated challenge. You supply
text and instructions. No Mac path, command or shell option is available in
the VM request. One phone-initiated VM run can be active at a time. Cancelling
asks Garden to dispose of it before another can start.

The phone that started the run can review its last 20 summaries while the
background process lives. Answers and edited text expire 30 minutes after
completion. Unpairing removes that phone's history and stops its active work.
The VM works with Coding Jobs sharing off. With sharing on, Coding Jobs
receives the same random reference, environment, state and timestamps.

## Modes

Update the Mac and the phone together. Choose a mode in the session's input bar,
also before the first message of a new conversation:

- **AI review (AI確認)** is the default. On Apple silicon with macOS 26 or
  later, build with an SDK that includes Foundation Models and enable Apple
  Intelligence. A separate, tool-free model on this Mac compares the phone
  request with the exact tool and arguments. The reviewer has no network client.
  Only a limited set of local commands (such as `cargo test`), new source
  files and small, in-project edits are eligible. Other operations, including
  pushes, deployments, deletion and whole-file overwrites, require a person.
  Recognized private-key references are blocked. A check that times out,
  lacks context, or cannot use the model always asks for one-time approval.
- **Confirm (承認制)** asks before commands and edits. You can also grant
  subsequent file changes inside the project, excluding `.git`, for this session.
  Switching modes clears that grant.
- **Full auto (全自動)** skips both reviews. Only choose it for trusted work.

Read-only tools (`read`, `read_text`, `grep`, `find`, `ls`) run directly.
**Always allow (常に許可)** on a command covers exactly that command, in exactly
that folder, in every conversation and mode from then on. Changes to files are
never covered. What the command runs can change: `make test` runs whatever the
folder says then. The app lists these commands and removes them. They are in
`~/.pi-rs/remote/allowed.json` on this Mac.

The phone verifies its owner before entering a Mac or selecting AI review
or full auto. Explicit Confirm settings survive the update. Older versions
had no saved setting for automatic execution, so those sessions start in AI
review too. Previously opened permission requests still need an answer.

On Linux there is no on-device reviewer, so AI review asks you every time.

AI review can be wrong. It does not isolate a project: builds and tests can
execute project code and use the network. Use Confirm for unfamiliar projects.
A terminal-only turn is unchanged. Slash commands run only on the Mac.

## Notices

Turn on notices in the app's Mac list. The phone then hears when a tool waits
for permission, and when work it asked for is done, unless it shows that session
already. A notice names only this Mac, never anything of the conversation.

## Work for a Bot

When `tachyon worker own` runs on this Mac, the phone also lists what Tachyon
Bots asked it to do. Such a session can be read and its changes seen, also
while it works. Only the worker writes to it: continue it in the Bot's chat, or
in the app, which hands the message to Tachyon Cloud.

## Ask your Bot about this Mac

Your Tachyon Bots can tell you what is running here and what happened in a
session of pi, Claude Code, Codex or Antigravity. This is off by default. After
pairing, run `pi-remote bots on`.

Nothing is sent until you ask a Bot. Then the titles, folders and states of the
sessions, and the last messages of a session you ask about, go to Tachyon and
to the model of that Bot. Commands, their output and diffs stay on the Mac.
Bots only read: they cannot write to a session.

`pi-remote bots off` stops it, and so does removing the last phone. What a Bot
already told you stays in its chat.

## Coding Jobs

Sharing is off by default. After pairing and running `pi-remote start`, run
`pi-remote jobs on` on the Mac to share future phone-started turns and
supported Garden VM runs with your Tachyon account in the paired tenant.
Each job consists of a fresh random reference, its environment, start and
update times, and its state. No prompts, output, paths, models, commands or
session identifiers are included. Normal terminal sessions, steering an existing
turn and rejected messages create no new job.

To ask a single text question directly on this Mac, choose an exact model ID
from the ChatGPT account. Enter the question on stdin. This command disables
tools and does not save a pi conversation. Omit the tenant option to keep the
run off Coding Jobs. If you opt in, pass the paired tenant explicitly.

    pi-remote ask --list-models
    pi-remote ask --model "$MODEL_ID" --report-tenant "$TACHYON_TENANT_ID"

The second command requires a matching local tracking receipt before it starts.
The Mac can finish while the server is offline. Check the receipt with
the command below to confirm delivery.

`pi-remote jobs` shows up to 20 recent entries, the number waiting to sync
and the reason for any pause. A link opens the corresponding entry in
Coding Jobs once the default Tachyon API confirms that exact update. Other
deployments, paused entries and pending updates have no link.

An older server may omit the Coding Jobs capability. In that case the Mac
keeps the queue and checks again after one to five minutes. If the server
explicitly disables sharing, the Mac keeps your local history and opt-in,
discards pending uploads and stops collecting new jobs. When sharing becomes
available, only jobs started after the next successful check are eligible.
The latest reported status may be out of date while the Mac is asleep or
offline. Replacing the registration, removing a paired phone or losing
access clears the local queue and turns sharing off.

`pi-remote jobs off` stops sending updates and clears the local history and
pending queue. It does not delete entries already received by Tachyon.

## Manage

- `pi-remote status` lists the phones.
- `pi-remote remove <id>` cuts one off.
- `pi remove ~/.cargo/bin/pi-remote` turns the extension off. Remove the phones
  first if they should not reach this Mac any more.

The phone continues a session that no terminal has open, and starts new ones in
folders where you have used pi-rs, or in folders added from the app. The Mac must be awake. On a server that no
one opens `pi` on, run `pi-remote start` after each restart; it fails while no
phone is paired. While the phone's turn
runs in such a session, the terminal cannot open it.

See [the protocol](PROTOCOL.md).

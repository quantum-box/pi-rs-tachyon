# pi-rs-tachyon

`pi-remote` is a [pi-rs](https://github.com/quantum-box/pi-rs) extension. With
the Tachyon AI app for iPhone or Android, read this Mac's sessions, send messages, approve
tools, see changes, choose the model and stop a turn.
Upstream Pi has no counterpart. macOS and Linux only.

## Set up

1. Install the `tachyon` CLI and run `tachyon auth login`.
2. Install the extension:

   ```sh
   cargo install --locked --git https://github.com/quantum-box/pi-rs-tachyon.git
   pi install ~/.cargo/bin/pi-remote
   ```

3. Run `pi-remote pair` and scan the code with the app, signed in to the same
   account and tenant. Compare the six digits and answer `y`. `--tenant` selects
   a tenant other than the CLI's active one.

From then on, just use `pi`. A small background process connects while at least
one phone is paired; without one, nothing is contacted. Everything is sealed
between the Mac and the phone, so Tachyon's servers cannot read it.

## Modes

Update the Mac and the phone together. Choose a mode in the input bar, also
before a new session starts:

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
The phone verifies its owner before entering a Mac or selecting AI review
or full auto. Explicit Confirm settings survive the update. Older versions
had no saved setting for automatic execution, so those sessions start in AI
review too. Previously opened permission requests still need an answer.

AI review can be wrong. It does not isolate a project: builds and tests can
execute project code and use the network. Use Confirm for unfamiliar projects.
A terminal-only turn is unchanged. Slash commands run only on the Mac.

## Notices

Turn on notices in the app's Mac list. The phone then hears when a tool waits
for permission, and when work it asked for is done, unless it shows that session
already. A notice names only this Mac, never anything of the conversation.

## Manage

- `pi-remote status` lists the phones.
- `pi-remote remove <id>` cuts one off.
- `pi remove ~/.cargo/bin/pi-remote` turns the extension off. Remove the phones
  first if they should not reach this Mac any more.

The phone continues a session that no terminal has open, and starts new ones in
folders where you have used pi-rs. The Mac must be awake. While the phone's turn
runs in such a session, the terminal cannot open it.

See [the protocol](PROTOCOL.md).

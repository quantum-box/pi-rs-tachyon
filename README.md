# pi-rs-tachyon

`pi-remote` is a [pi-rs](https://github.com/quantum-box/pi-rs) extension. With
the Tachyon AI app for iPhone, read this Mac's sessions, send messages, approve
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

Each session has a mode, which you choose in the app:

- **Auto**, the default: tools run without asking, as in the terminal. Whoever
  can open the app on your phone can run commands on this Mac; the app asks for
  Face ID, Touch ID or the passcode before it shows a Mac. Update the app before
  this extension: older apps do not ask, and cannot switch to Confirm.
- **Confirm**: a turn that starts on the phone, or that the phone steers, asks
  before every tool except `read`, `grep`, `find` and `ls`. The question appears
  on the phone and in the terminal, and the first answer counts. Turns you type
  in the terminal run as before.

While you confirm, you can allow file changes for the rest of a session. That
covers the session's folder, without `.git`. Commands always ask.

Commands that start with `/` run on the Mac only, in either mode.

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

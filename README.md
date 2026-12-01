# Zello Streaming for Trunk Recorder Pro

A [Trunk Recorder Pro](https://github.com/TrunkRecorder/trunk-recorder-pro) plugin that streams live
radio audio to Zello channels, on consumer Zello or Zello Work.

A community plugin: not made by, endorsed by or affiliated with Zello. Zello is a trademark of Zello Inc.

Each stream logs a Zello account on to a channel and sends a system's talkgroup (or all of the
system) to it live: each transmission as it's heard, one at a time, as 48 kHz Opus. When the
channel is busy it waits and asks again; a transmission that can't go out within 10 seconds is
dropped rather than sent late. The plugin's card shows each stream's connection and what it sent
or failed to send, and each recorded call shows whether it went to Zello.

Encrypted calls are never sent.

**Page alerts:** when the recorder hears a page it knows (one of a system's signals), the plugin can
post "🔔 Page for <name>" to the stream's channel, and to other channels with an alert account
(Zello Work lets one account join several; consumer Zello, one). Press **Zello alert** on a signal
in Setup to add one, and **Send a test** on an alert to see it posted. The log says what happened to
every alert: posted, refused (and why), or not answered.

**Max wait:** each stream drops a transmission that has waited longer than this (10 s unless you
change it) for its turn, rather than send it late. The log says which talkgroup it waited behind.
One that does get its turn is sent whole, from its start, a little behind the radio.

**Connection:** each stream pings Zello every 20 s while it's quiet, so an idle connection isn't
dropped along the way, and a dead one is replaced before anything needs sending. A transmission cut
off by a lost connection is sent again, from its start, once reconnected (once; within Max wait).

## Installing

Needs Trunk Recorder Pro 0.6.0 or later. For Pro 0.5.3 or earlier, use version 0.2.0.

In Trunk Recorder Pro, open **Plugins**, find **Zello Streaming** in the store and install it. Then fill in its
settings and turn it on. Updates show there as **Update available**; settings carry over.

Builds for Linux (x86_64 and ARM64, such as a Raspberry Pi with a 64-bit OS), macOS and Windows are on the
[releases page](https://github.com/cinsu/trunk-plugin-zello/releases).

## What it needs

- **Consumer Zello:** an Issuer and Private Key from [developers.zello.com](https://developers.zello.com)
  (Keys), and for each stream a Zello account and a channel it can talk on. The Channel API can't
  join a channel that has a password.
- **Zello Work:** your network's name, and for each stream an account on it that can talk on its channel.

Give each stream its own Zello account: Zello keeps one connection per account.

## Settings

| Setting | |
|---|---|
| Zello service | Zello (the free app) or Zello Work |
| Issuer, Private key | Consumer Zello only |
| Network | Zello Work only |
| Streams | Each: an On switch, a name, the system (or every system), a talkgroup (empty: all of the system), the Zello channel, username and password. The list shows one line per stream; open one to edit it. A stream switched off can be half set up: nothing is checked or connected until it's on |
| Page alerts | Each: a name, the pages (signals) it's for, whether it posts on the stream's channel, and other channels to post to |
| Alert account | The username and password that post alerts to other channels |

The private key and passwords are kept in the recorder's settings and never written to its log.

## What it sends where

To Zello only (zello.io, or zellowork.io for Zello Work): each stream's login, with a short-lived
token signed with your Private Key for consumer Zello, the audio of the transmissions on that
stream's talkgroup, and the page alerts you set up. Nothing else, and nowhere else.

Mind what you rebroadcast: a consumer Zello channel can be public, and some agencies don't allow
their traffic to be streamed.

## Building

```sh
cargo build
cargo test
./target/debug/trunk-plugin-zello --describe
```

## See also

[zellostream](https://github.com/aaknitt/zellostream), a Python script that streams audio to Zello,
including from the original trunk-recorder through its simplestream plugin.

## License

MIT. See [LICENSE](LICENSE).

# Changelog

## [0.3.2]

- Every recorded call gets one result from this plugin (thanks @aaron42net, #19). Before, calls it
  didn't stream (encrypted, or on a talkgroup with no stream) got none, so the recorder held their
  files for an hour each, in RAM when the RAM spool is on. They're now reported as skipped, with why.
- A call sent to two streams is reported once, not twice: failed if it failed on either, else sent.
- Calls still waiting to be sent when the recorder stops are reported as failed.

## [0.3.1]

- Built on the plugin SDK 0.23, the one Trunk Recorder Pro 0.7.0 ships with (thanks @robotastic, #17).
  It still runs on Pro 0.6.0 and later: the plugin API is unchanged.
- Nothing else changes: streams, page alerts and settings work as in 0.3.0.

## [0.3.0]

**Requires Trunk Recorder Pro 0.6.0 or later.** Pro 0.6.0 changed what goes between the recorder and its
plugins, so 0.2.0 doesn't run on it, and this version doesn't run on Pro 0.5.3 or earlier. Update Pro
and this plugin together; settings carry over.

- Built on the plugin SDK 0.20 (thanks @robotastic, #12, #13, #14). From here on, a newer recorder that
  adds a kind of system or a reason the plugin doesn't know no longer needs a new build of the plugin.
- Nothing else changes: streams, page alerts and settings work as in 0.2.0.

## [0.2.0]

The first release.

- Streams live radio audio to Zello or Zello Work channels: each stream sends a system's talkgroup (or all of
  the system, or every system) to a channel, a transmission at a time, as 48 kHz Opus.
- Page alerts: posts `🔔 Page for <name>` to Zello when the recorder hears a page you've set up, from a
  **Zello alert** button on each signal in Setup, with **Send a test** on each alert.
- Max wait per stream: a transmission that has waited longer than this for a busy channel is dropped rather
  than sent late; one that gets its turn is sent whole, from its start.
- Keepalive pings every 20 s, a dead connection replaced before anything needs sending, and a transmission cut
  off by a lost connection sent again once reconnected.
- An On switch on every stream, so streams can be set up ahead of time and turned on when ready. The stream
  list shows one line per stream; open one to edit it.
- Encrypted calls are never sent. The private key and passwords are never written to the log.

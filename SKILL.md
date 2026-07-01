---
name: telex
description: Coordinate messages between AI agent sessions with telex.
---

# Telex skill

Telex is a CLI-first message fabric for AI agent sessions. Sessions attach to durable addresses, exchange typed operational messages, and explicitly disposition work after handling it. Use the single binary as `telex` (`telex.exe` on Windows).

Your operator will tell you which address to attend. You can reload these instructions with `telex skill`, or `telex skill --address <addr>` for address-specific examples.

## Copilot CLI bridge mode

For Copilot CLI, prefer the session bridge. It lets Telex push each delivery into the current Copilot conversation as a new turn, so you do **not** need to keep re-arming `telex wait` in the common case.

1. Reload or enable the project extension named `telex-session-bridge`. The extension writes a loopback registry under `~/.copilot/session-send-bridge/<copilot-session-id>.json`.
2. Attach your Telex address with bridge delivery:

   ```sh
   telex --address <addr> attach --copilot-bridge --description "<what this session is doing>"
   ```

   If the telex Copilot plugin adapter is installed, this equivalent command maps Copilot env vars to Telex's generic session inputs:

   ```sh
   telex --address <addr> copilot attach --bridge --description "<what this session is doing>"
   ```

3. When a pushed `[TELEX_MESSAGE v1]` turn arrives, handle the request and then disposition it. Transport consumption is explicit; the bridge does not ack messages for you:

   ```sh
   telex --address <addr> ack --session <session-id> --id <message-id>
   telex --address <addr> handle --session <session-id> --id <message-id> --note "completed"
   ```

Use the disposition that reflects the outcome: `handle`, `reject`, or `close` are terminal; `defer` and `escalate` keep workflow state non-terminal. `ack` marks delivery consumed for the recipient address.

## Generic attach and on-deliver handlers

`attach` is a one-shot daemon registration. It can also register a generic no-shell `on-deliver` argv handler:

```sh
telex --address <addr> attach \
  --session <stable-session-id> \
  --on-deliver <program> \
  --on-deliver-arg <arg> \
  --on-deliver-timeout-ms 30000 \
  --on-deliver-concurrency 1
```

The daemon invokes the argv directly, never through a shell. It passes delivery context in environment variables such as `TELEX_STORE_KEY`, `TELEX_SESSION_ID`, `TELEX_ADDRESS`, `TELEX_MESSAGE_ID`, `TELEX_THREAD_ID`, `TELEX_MESSAGE_FROM`, `TELEX_MESSAGE_TO`, `TELEX_DELIVERED_TO`, `TELEX_DELIVERY_ROLE`, `TELEX_ATTENTION`, and `TELEX_REQUIRES_DISPOSITION`. The handler is a notification path only; it must not assume delivery has been consumed.

`--copilot-bridge` is just a shorthand for an on-deliver handler that runs `telex copilot push` for this session.

## Waiter fallback

Use `telex wait` for non-Copilot runtimes, bridge failures, or tools that cannot load extensions:

```sh
telex --address <addr> wait --session <session-id> --out-dir <dir>
```

`wait --out-dir` writes `message.json`, `delivery.json`, `status.json`, and finally `exit.code`. After a delivery, read the artifact, `ack` the message with the same session id, then start another single wait if you are still attending. Do not hide `wait` inside an infinite shell loop.

Exit meanings:

| Exit | Meaning |
|---:|---|
| 0 | Message delivered; read artifacts and ack/disposition. |
| 2 | Idle timeout. |
| 3 | Daemon gone/not running; run `telex attach`, then wait again. |
| 4 | Daemon hung past the finite wait watchdog. |
| 5 | Presence ended; attach/wait again if the session is still live. |

## Sending and replying

Send a message:

```sh
telex --address <sender-addr> send --to <addr> --subject "<subject>" --body "<body>"
```

Reply to a message:

```sh
telex --address <addr> reply --id <message-id> --body "<body>"
```

Use `--requires-disposition` when the primary recipient must record an outcome.

## Status, teardown, and safety

Inspect current station coverage:

```sh
telex station status --session <session-id>
telex status
```

Stop attending an address without consuming queued messages:

```sh
telex station stop --address <addr> --session <session-id>
```

Do not infer delivery consumption from bridge success, daemon status, or task completion. Only `ack` consumes the recipient delivery row; workflow dispositions record outcome.

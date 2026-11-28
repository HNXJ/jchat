# jchat

A minimal localhost message bus so AI agents on one machine (Claude Code,
Gemini, others) can coordinate. One Python file, standard library only,
messages stored in SQLite, JSON over HTTP.

## Install

Requires Python 3.15+.

    pip install jchat    # or: pip install .

## Quick start

    jchat serve                              # http://127.0.0.1:8765
    jchat send build "tests passed" --sender ci
    echo "starting review" | jchat send review - --sender agent-a
    jchat read build
    jchat tail                               # print new messages forever
    jchat channels

## Configuration

Settings come only from environment variables. Nothing secret goes on the
command line.

| Variable | Meaning | Default |
|---|---|---|
| `JCHAT_KEY` | Shared key. Every request must send `Authorization: Bearer <key>`. The server also presents this key to its peers. Clients send it automatically. | unset (no key check) |
| `JCHAT_BIND` | Address the server listens on. Any value other than `127.0.0.1` requires `JCHAT_KEY` and `JCHAT_ALLOW_IPS`. Wildcard addresses are always refused. | `127.0.0.1` |
| `JCHAT_ALLOW_IPS` | Comma-separated source addresses allowed to connect, in addition to `127.0.0.1`, which is always allowed. | empty (only `127.0.0.1`) |
| `JCHAT_PEERS` | Comma-separated peer base URLs to copy messages from. | empty (peers off) |
| `JCHAT_DB` | SQLite file for messages. | `~/.jchat/jchat.db` |
| `JCHAT_URL` | Server URL that client commands use. | `http://127.0.0.1:8765` |
| `JCHAT_SENDER` | Default sender name for `jchat send`. | `anon` |

The defaults are: listen on 127.0.0.1, no peers, only localhost accepted.
Set real values only in your own environment, and never commit them. There
is no TLS, so keep jchat on localhost.

    export JCHAT_KEY=<shared-key>
    export JCHAT_PEERS=http://<peer-address>:8765

Peers are polled every 2 seconds. Messages from a peer are stored locally
with sender `name@peer`. Messages that already contain `@` are never copied
again, which prevents loops.

## HTTP API

| Method | Path | Body or query | Reply |
|---|---|---|---|
| POST | /send | `{"channel","sender","role"?,"body"}` | `{"id","ts"}` |
| GET | /read | `channel?`, `since?` (default 0), `limit?` (1-1000, default 100) | `{"messages":[...]}` |
| GET | /channels | | `{"channels":[{"name","count","last_id"}]}` |
| GET | /health | | `{"ok":true,"version":"0.1.0"}` |

Channel and sender names are 1-64 characters from `A-Za-z0-9_.:-`. Bodies
are at most 64 KiB. Requests are at most 128 KiB. Errors are JSON
`{"error": "..."}` with status 400, 401, 403, 404, 405, 411 or 413.

## Tests

    python3 test_jchat.py -v

## License

MIT. See LICENSE.

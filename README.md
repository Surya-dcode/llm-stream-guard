# llm-stream-guard

[![CI](https://github.com/Surya-dcode/llm-stream-guard/actions/workflows/ci.yml/badge.svg)](https://github.com/Surya-dcode/llm-stream-guard/actions/workflows/ci.yml)

Once a streaming endpoint has sent its 200 and some text, an upstream failure can only show up in the body, so a naive browser client can end up saving an error message or a cut-off answer as if it were the real result.

llm-stream-guard streams text from an LLM provider through your own backend to a browser and makes sure the browser can always tell a finished answer from a failed one. The server is a small FastAPI app that sends typed Server-Sent Events and ends every stream with exactly one `done` or `error` event. The client is a dependency-free JavaScript module that shows the text while it arrives and only lets you save it after a verified `done`. A fake provider with switchable failures (rate limits, TLS resets, timeouts, truncation, bad chunks) lets everything run without an API key.

## The problem

A streaming endpoint sends its HTTP status and headers before the first token. Once the 200 and some text have gone out, the status can no longer change. If the upstream then fails (a 429 in the middle of the stream, an overloaded provider, a TLS error such as "bad record MAC", a timeout, a dropped connection), a typical plain-text endpoint has only one place left to report it, which is the body:

```
to decide about the new delivery schedule, the team needs to look

ERROR: upstream returned 429 (rate limit exceeded)
```

The browser sees `resp.ok === true`, appends every chunk, reaches the end of the body and treats that as success. The app then saves `ERROR: upstream returned 429` into the user's document as the rewritten paragraph. A stream that stops early with no error at all is worse, because a cut-off answer looks exactly like a short complete one.

## The design

1. **Framed stream.** The response is `text/event-stream` with typed events. `start` carries a request id, `delta` carries text, `error` carries a stable code, and `done` carries the finish reason, token counts and the byte length and checksum of all the text sent. A stream that ends without `done` is incomplete by definition, whatever the transport said.
2. **Server.** The server retries the upstream only when no text has been forwarded yet and the failure is at the connection level. After the first token it never retries, since a second answer would be glued onto the first, and sends `error` with `partial: true` instead. It sends heartbeat comments while the upstream is quiet, gives up after an idle timeout, and maps every failure to a fixed code.
3. **Client.** The client parses the stream incrementally, shows the text so far, and treats only `done` as success. `final()` resolves on `done` and rejects on `error`, on a network failure and on end of body without `done`. `commitOnDone` keeps the previous saved value, puts it back on failure, and calls `save` only on success.

```
 browser (stream-guard.js)          server (guarded_stream)               LLM provider
        |                                   |                                   |
        | POST /v1/rewrite/stream           |                                   |
        |---------------------------------->|                                   |
        | 200 text/event-stream             |                                   |
        | event: start {request_id}         |                                   |
        |<----------------------------------| attempt 1                         |
        |                                   |---------------------------------->|
        |                                   |       TLS reset, no text sent yet |
        |                                   |<----------------------------------|
        |                                   | attempt 2 (safe: nothing sent)    |
        |                                   |---------------------------------->|
        | event: delta {"text": "to"}       |                             token |
        |<----------------------------------|<----------------------------------|
        | ... more deltas ...               |                                   |
        | : ping   (upstream quiet)         |                                   |
        |<----------------------------------|                                   |
        |                                   |                    429 mid-stream |
        |                                   |<----------------------------------|
        | event: error {"code":             | no retry: text was already sent   |
        |   "rate_limited", "partial": true}|                                   |
        |<----------------------------------|                                   |
        |                                   |                                   |
  final() rejects with StreamError("rate_limited").
  commitOnDone shows the previous value again and never calls save().

  On the success path the last event is instead
        | event: done {"text_bytes": 272, "text_fnv1a": "50d0fb8a", ...}
  final() checks the length and checksum against the text it received, then resolves,
  and commitOnDone calls save(text) once.
```

## Quick start

Requires Python 3.11 or newer. Node 20 is only needed for the JS tests and the comparison script.

```bash
git clone https://github.com/Surya-dcode/llm-stream-guard.git
cd llm-stream-guard
python -m venv .venv
source .venv/bin/activate
pip install -e .
llm-stream-guard serve --heartbeat-interval 1
```

Open http://127.0.0.1:8000. Pick a failure from the dropdown and press "Rewrite this paragraph". The text streams into the box, the "Saved value" panel only changes when the stream ends with `done`, and the event log lists every event the server sent. `--heartbeat-interval 1` is there so you can see heartbeats during the "Slow" scenario; the default is 15 seconds.

To compare with the naive approach, run the example server instead. It serves the same page plus a plain-text endpoint, and the page's "Client" dropdown then lets you switch to the naive client:

```bash
python examples/naive_server.py
```

With that server running, this script sends every scenario through both clients and prints what each one would have saved:

```bash
node examples/compare_clients.mjs http://127.0.0.1:8000
```

Here is its output with the default settings:

| Scenario | Naive client saved | Guarded client saved | Guarded error code |
|---|---|---|---|
| `none` | the full rewrite | the full rewrite |  |
| `error_before_first_token` | the error message | kept the original | `upstream_overloaded` |
| `rate_limit_mid_stream` | part of the rewrite plus the error message | kept the original | `rate_limited` |
| `overloaded_mid_stream` | part of the rewrite plus the error message | kept the original | `upstream_overloaded` |
| `reset_before_first_token` | the error message | the full rewrite |  |
| `reset_mid_stream` | part of the rewrite plus the error message | kept the original | `connection_reset` |
| `slow_tokens` | the full rewrite | the full rewrite |  |
| `timeout_mid_stream` | part of the rewrite plus the error message | kept the original | `upstream_timeout` |
| `truncated` | a cut-off rewrite (57 of 268 characters) | kept the original | `upstream_truncated` |
| `malformed_chunk` | part of the rewrite plus the error message | kept the original | `upstream_malformed` |

In `reset_before_first_token` the guarded server retried the upstream once and finished normally. The naive server has no retry, so its client saved the error.

## Wire format

Here is what `curl -N` shows for the `rate_limit_mid_stream` scenario, with most deltas removed:

```
HTTP/1.1 200 OK
cache-control: no-cache
x-accel-buffering: no
content-type: text/event-stream; charset=utf-8

event: start
data: {"request_id":"8789bdd071ba41fca93c6b69fe2ee009"}

event: delta
data: {"text":"to"}

event: delta
data: {"text":" decide"}

event: delta
data: {"text":" look"}

event: error
data: {"code":"rate_limited","message":"upstream returned 429 (rate limit exceeded)","retryable":true,"partial":true,"attempts":1}
```

And here is the end of a stream that finished after a quiet period:

```
event: delta
data: {"text":" delivery"}

: ping

: ping

event: delta
data: {"text":" schedule,"}

event: done
data: {"finish_reason":"stop","usage":{"input_tokens":32,"output_tokens":9},"text_bytes":51,"text_fnv1a":"63e2014c","attempts":1}
```

| Event | Fields | Notes |
|---|---|---|
| `start` | `request_id` | Always first. Sent before the upstream is contacted, so the 200 goes out right away. |
| `delta` | `text` | Zero or more. JSON-encoded, so text with newlines stays on one `data:` line. |
| `: ping` | none | An SSE comment, sent after `heartbeat_interval` seconds without any other event. |
| `error` | `code`, `message`, `retryable`, `partial`, `attempts` | Terminal. `partial` says whether any `delta` was sent before the failure. |
| `done` | `finish_reason`, `usage`, `text_bytes`, `text_fnv1a`, `attempts` | Terminal. `text_bytes` and `text_fnv1a` describe the UTF-8 bytes of all deltas joined. |

`text_fnv1a` is a 32-bit FNV-1a hash. It takes a few lines in both Python and JavaScript and needs no async crypto API in the browser. It catches lost or reordered deltas and is not meant to resist tampering. Each `delta` costs 32 bytes of framing on top of its text.

`retryable` answers "could sending the same request again work?", which is what a "Try again" button needs to know. It does not mean the server retried.

### Error codes

| Code | Cause | `retryable` | Retried by the server before the first token (default) |
|---|---|---|---|
| `rate_limited` | Provider returned 429, before or during the stream | yes | no |
| `upstream_overloaded` | Provider returned 503 or 529 | yes | no |
| `upstream_error` | Other 5xx, or an error object inside the provider's own stream | yes | no |
| `upstream_rejected` | Other 4xx (bad key, bad request) | no | no |
| `upstream_unreachable` | Connection could not be opened | yes | yes |
| `connection_reset` | Reset by peer, TLS error such as bad record MAC, connection closed early | yes | yes |
| `upstream_timeout` | Nothing from the provider for `idle_timeout` seconds | yes | yes |
| `upstream_truncated` | Provider's stream ended without its end marker and without an error | yes | no |
| `upstream_malformed` | Provider sent a chunk that could not be parsed | no | no |
| `internal_error` | Any other exception in the adapter. The message is generic and the details go to the server log | no | no |

The client adds its own codes for problems it detects: `incomplete` (body ended without `done`), `checksum_mismatch`, `bad_frame` (unparseable event data), `bad_response` (a 200 that is not `text/event-stream`, such as a proxy's HTML error page), `http_error` (non-2xx status, with `status` set), `network_error` and `aborted`.

## Server

`guarded_stream(provider, request, config)` in `src/llm_stream_guard/guard.py` is an async generator of response bytes, so it works with any ASGI framework. The FastAPI app in `app.py` wraps it in a `StreamingResponse` at `POST /v1/rewrite/stream`.

```python
from fastapi.responses import StreamingResponse
from llm_stream_guard import CompletionRequest, GuardConfig, guarded_stream

config = GuardConfig(max_retries=1, heartbeat_interval=15, idle_timeout=30)


@app.post("/summarize/stream")
async def summarize(body: SummarizeBody):
    request = CompletionRequest(system="Summarize the text.", user=body.text)
    return StreamingResponse(
        guarded_stream(my_provider, request, config),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
```

| `GuardConfig` field | Default | Meaning |
|---|---|---|
| `max_retries` | `1` | Extra upstream attempts allowed before the first token. `0` turns retries off. |
| `retry_on` | connection-level codes | Codes that may be retried. Add `rate_limited` if a quick second try makes sense for your provider. |
| `retry_delay` | `0.25` | Seconds to wait before a retry. |
| `heartbeat_interval` | `15.0` | Seconds of silence before a `: ping` comment. |
| `idle_timeout` | `30.0` | Seconds of silence from the upstream, before or between tokens, before giving up with `upstream_timeout`. |

**Why retry only before the first token.** Before any text has gone out, a retry is invisible to the client: it gets one `start` and then the text of the attempt that worked. After text has gone out, the second attempt would generate a new answer from the beginning, and the client would see the first half of one answer followed by all of another. The guard counts the bytes it has sent and refuses to retry once that count is above zero, whatever `max_retries` says.

**Why only connection-level errors by default.** A reset or a failed connect usually comes from one bad connection, and a new one tends to work. A 429 or a 529 means the provider wants you to slow down, and an immediate retry from every user at once makes that worse. Those go to the client with `retryable: true` so the person can try again when they choose.

**Heartbeats and the idle timeout.** Proxies and load balancers close connections that carry no data for a while, and a provider can go quiet for a long time before the first token. While it waits for the next upstream item, the guard wakes every `heartbeat_interval` seconds and sends an SSE comment, which `EventSource` and this client both skip. If the upstream stays silent for `idle_timeout`, the guard cancels the pending read, closes the upstream and reports `upstream_timeout`.

**Closing the upstream.** The upstream iterator is closed when the stream ends for any reason, including the browser going away mid-stream, so an abandoned request does not hold a provider connection open. `test_client_disconnect_closes_the_upstream` checks this.

### Providers

A provider is any object with an async `stream(request)` method that yields `TextDelta` items and then one `Finish`. If the upstream ends without its own end marker, the provider just stops, and the guard reports `upstream_truncated`. Other failures are raised as the exception classes in `llm_stream_guard.errors`, which carry the codes above. An adapter can subclass `UpstreamError` to add its own code.

```python
from llm_stream_guard import Finish, TextDelta
from llm_stream_guard.errors import UpstreamConnectionReset


class MyProvider:
    async def stream(self, request):
        try:
            async for piece in my_client.stream(request.system, request.user):
                yield TextDelta(piece.text)
        except MyClientDisconnected as exc:
            raise UpstreamConnectionReset(str(exc)) from exc
        yield Finish("stop", input_tokens=..., output_tokens=...)
```

`FakeProvider` in `fake.py` is the default. It rewrites the paragraph with a few fixed edits and streams it a word at a time. Its `FailurePlan` can fail with an HTTP status, a TLS-style reset, a stall, a truncation, a malformed chunk or a long pause, at any token, on every attempt or only the first N. The demo's `simulate` field picks one of the named scenarios in `SCENARIOS`. With a real provider configured, the server refuses `simulate`.

An optional adapter for servers that speak the OpenAI-compatible chat completions API is in `adapters/openai_compatible.py`. It maps HTTP statuses, transport and TLS errors, error objects inside the stream, unparseable chunks and a missing `[DONE]` marker onto the codes above. It needs `pip install -e ".[http]"`:

```bash
export LLM_STREAM_GUARD_API_KEY=...
llm-stream-guard serve --base-url https://your-model-server/v1 --model your-model
```

Its tests run against a mocked HTTP transport. It has not been tested here against a live server.

## Client

`src/llm_stream_guard/static/js/stream-guard.js` has no dependencies and no build step. It runs in browsers and in Node 20.

```js
import { commitOnDone, guardStream } from './stream-guard.js';

const previous = editor.value;
const stream = guardStream(
  fetch('/v1/rewrite/stream', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ text: previous }),
  }),
);
const out = await commitOnDone(stream, {
  previous,
  show: (text) => { editor.value = text; },
  save: (text) => api.saveParagraph(text),
});
if (!out.ok) showToast(`Rewrite failed (${out.error.code}). Your paragraph was not changed.`);
```

| Export | What it does |
|---|---|
| `guardStream(source)` | Takes a `fetch` promise, a `Response`, a `ReadableStream` or an async iterable of byte chunks, and starts reading at once. |
| `stream.text` | The text received so far, for live display only. |
| `for await (const ev of stream)` | Yields events as they arrive: `start`, `delta`, `heartbeat`, `error`, `done`. Never throws because of stream content. Several loops can read the same stream. |
| `stream.final()` | Resolves with `{ text, requestId, finishReason, usage, attempts }` after a `done` whose length and checksum match. Rejects with a `StreamError` in every other case. |
| `commitOnDone(stream, { previous, show, save })` | Calls `show(textSoFar)` on each delta, then `save(text)` and `show(text)` after `done`. On any failure, including `save` throwing, calls `show(previous)` and does not save. Returns `{ ok: true, value, result }` or `{ ok: false, value: previous, error }`. |
| `StreamError` | Has `code`, `message`, `retryable`, `partial`, `requestId` and, for `http_error`, `status`. |
| `SSEParser`, `readEvents` | The lower layers, if you want the events without the success rules. |

The browser's `EventSource` only sends GET requests with no body, so the module parses SSE itself from a `fetch` body. The parser keeps a streaming `TextDecoder`, so a chunk boundary can fall anywhere: inside a line, between the CR and LF of a CRLF, or between the bytes of one UTF-8 character. A message without its closing blank line at the end of input is dropped, as the SSE spec says, so a cut-off final event can never count as `done`.

## Running the tests

```bash
pip install -e ".[dev]"
ruff check .
ruff format --check .
pytest
node --test tests/js/
```

`pytest` runs 53 tests in under 30 seconds and makes no network calls outside localhost:

- `tests/test_guard.py`: the event sequence for each failure (status codes, reset, timeout, truncation, malformed chunk, before and after the first token), retries only before the first token and only for the configured codes, `max_retries`, heartbeats during a pause and none when tokens keep coming, the `done` byte count and checksum with multi-byte text, closing the upstream when the client disconnects, and 30 streams at once.
- `tests/test_app.py`: the HTTP endpoint, including every demo scenario run at the same time against the app.
- `tests/test_adapter.py`: the OpenAI-compatible adapter against `httpx.MockTransport`.
- `tests/test_naive_contrast.py`: the naive endpoint saves `ERROR:` text for 6 failure scenarios and a cut-off answer for the truncation one, while the guarded client keeps the original. Its last test starts `examples/naive_server.py` with uvicorn and runs `examples/compare_clients.mjs` with Node against it, so the real JS clients talk to the real server. It is skipped if `node` is not installed.

`node --test tests/js/` runs 24 tests in under a second:

- `parser.test.js`: one byte at a time, a CRLF split across chunks, LF, CR and CRLF line endings, comments, multi-line data, and 2,000 random splits of a 285-byte stream from a seeded RNG (`rng(20261207)`). Those runs make 39,284 cuts, and 2,023 of them fall between the bytes of one character. Every split has to parse to exactly the same messages as the whole stream. It also checks the JS checksum against values printed by the Python code.
- `stream.test.js`: `final()` on `done`, on `error` after partial text, on end of body without `done`, on a checksum mismatch, on a dropped connection, on a non-2xx status, on a 200 HTML page and on bad event data, plus 500 seeded random network chunkings of a full stream.
- `commit.test.js`: `commitOnDone` saves once on success. For an error event, an incomplete stream, a dropped connection or a failing `save`, it shows the previous value again and saves nothing.

CI (`.github/workflows/ci.yml`) runs ruff and pytest on Python 3.11 and 3.12, with Node 20 installed for the end-to-end test, and `node --test` on Node 20.

## Limitations

- There is no resume. A failed stream starts again from the beginning. SSE has `Last-Event-ID` for resuming, but that needs the server to keep generated text per request, and the provider cannot continue a generation it already dropped.
- Errors before the first token still arrive with a 200. The server sends `start` before calling the provider so heartbeats can flow during a slow first token. The alternative is to wait for the first token before sending headers, which lets early failures use real status codes but sends no heartbeats until then.
- Proxies can still buffer. The response sets `Cache-Control: no-cache` and `X-Accel-Buffering: no`, but a proxy or compression middleware that buffers responses will still hold events back, so test the stream through your own infrastructure.
- The retry policy is simple. There is one fixed `retry_delay` and no backoff schedule, and nothing is retried after the first token.
- The checksum is not a security feature. FNV-1a detects lost or reordered text, but anyone who can change the text in transit can also recompute the hash.
- The client keeps every event in memory until the stream object is dropped, so several loops can replay them. Memory grows with the length of the output.
- The fake provider is not a language model. Its "rewrite" is a handful of regex edits, so tests can compare output exactly.
- The endpoints have no authentication or rate limiting. Put the app behind your own before exposing it.

## License

MIT. See [LICENSE](LICENSE).

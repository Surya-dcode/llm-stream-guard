// Client for llm-stream-guard streams. No dependencies; runs in browsers and Node 20.
//
//   const stream = guardStream(fetch('/v1/rewrite/stream', { method: 'POST', ... }));
//   for await (const ev of stream) if (ev.type === 'delta') preview(stream.text);
//   const { text } = await stream.final();   // resolves only on a verified `done`
//
// The iterator yields what the server sent (start, delta, heartbeat, error, done)
// and never throws because of stream content. final() is the verdict: it
// resolves on `done` and rejects with a StreamError on `error`, on a network
// failure, or when the body ends without `done`.

const FNV_OFFSET = 0x811c9dc5;
const FNV_PRIME = 0x01000193;

/** Feed bytes into a running 32-bit FNV-1a hash (same as the server's). */
export function fnv1aUpdate(state, bytes) {
  let h = state;
  for (let i = 0; i < bytes.length; i++) h = Math.imul(h ^ bytes[i], FNV_PRIME) >>> 0;
  return h;
}

export function fnv1aHex(text) {
  return fnv1aUpdate(FNV_OFFSET, new TextEncoder().encode(text)).toString(16).padStart(8, '0');
}

export class StreamError extends Error {
  /**
   * @param {string} code  stable code: a server code such as `rate_limited`, or one of
   *   the client codes `incomplete`, `checksum_mismatch`, `bad_frame`, `bad_response`,
   *   `http_error`, `network_error`, `aborted`
   */
  constructor(code, message, { retryable = false, partial = false, requestId = null, status = null } = {}) {
    super(message || code);
    this.name = 'StreamError';
    this.code = code;
    this.retryable = retryable;
    this.partial = partial;
    this.requestId = requestId;
    this.status = status;
  }
}

/**
 * Incremental Server-Sent Events parser. push() takes bytes split anywhere,
 * including inside a line or inside a multi-byte UTF-8 character, and returns
 * the messages completed so far: `{ event, data, id }` or `{ comment }`.
 * Handles LF, CRLF and CR line endings, also when a CRLF pair is split.
 */
export class SSEParser {
  constructor() {
    this.decoder = new TextDecoder('utf-8');
    this.buffer = '';
    this.skipLF = false;
    this.eventType = '';
    this.dataLines = [];
    this.lastId = null;
  }

  push(bytes) {
    return this._feed(this.decoder.decode(bytes, { stream: true }));
  }

  /** Call at end of input. A message without its closing blank line is dropped, as the SSE spec says. */
  end() {
    const out = this._feed(this.decoder.decode());
    this.buffer = '';
    this.eventType = '';
    this.dataLines = [];
    return out;
  }

  _feed(text) {
    const out = [];
    let buf = this.buffer + text;
    let pos = 0;
    if (this.skipLF && buf.length > 0) {
      if (buf[0] === '\n') pos = 1;
      this.skipLF = false;
    }
    for (;;) {
      let j = pos;
      while (j < buf.length && buf[j] !== '\n' && buf[j] !== '\r') j++;
      if (j >= buf.length) break;
      const line = buf.slice(pos, j);
      if (buf[j] === '\r') {
        if (j + 1 < buf.length) {
          pos = buf[j + 1] === '\n' ? j + 2 : j + 1;
        } else {
          pos = j + 1;
          this.skipLF = true; // a CRLF pair may be split across chunks
        }
      } else {
        pos = j + 1;
      }
      const msg = this._line(line);
      if (msg) out.push(msg);
    }
    this.buffer = buf.slice(pos);
    return out;
  }

  _line(line) {
    if (line === '') {
      if (this.dataLines.length === 0) {
        this.eventType = '';
        return null;
      }
      const msg = { event: this.eventType || 'message', data: this.dataLines.join('\n'), id: this.lastId };
      this.eventType = '';
      this.dataLines = [];
      return msg;
    }
    if (line[0] === ':') return { comment: line.slice(1).trimStart() };
    const colon = line.indexOf(':');
    const field = colon === -1 ? line : line.slice(0, colon);
    let value = colon === -1 ? '' : line.slice(colon + 1);
    if (value[0] === ' ') value = value.slice(1);
    if (field === 'event') this.eventType = value;
    else if (field === 'data') this.dataLines.push(value);
    else if (field === 'id' && !value.includes('\0')) this.lastId = value;
    return null;
  }
}

async function* byteChunks(source) {
  if (source && typeof source.getReader === 'function') {
    const reader = source.getReader();
    let finished = false;
    try {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) {
          finished = true;
          return;
        }
        yield value;
      }
    } finally {
      if (!finished) reader.cancel().catch(() => {});
      reader.releaseLock?.();
    }
  }
  const encoder = new TextEncoder();
  for await (const chunk of source) yield typeof chunk === 'string' ? encoder.encode(chunk) : chunk;
}

function toEvent(msg) {
  if ('comment' in msg) return { type: 'heartbeat', comment: msg.comment };
  let data;
  try {
    data = msg.data === '' ? {} : JSON.parse(msg.data);
  } catch {
    throw new StreamError('bad_frame', `could not parse the data of a "${msg.event}" event`);
  }
  if (data === null || typeof data !== 'object' || Array.isArray(data)) {
    throw new StreamError('bad_frame', `"${msg.event}" event data is not an object`);
  }
  return { ...data, type: msg.event };
}

/** Typed events from a ReadableStream or an async iterable of Uint8Array (or string) chunks. */
export async function* readEvents(source) {
  const parser = new SSEParser();
  for await (const chunk of byteChunks(source)) {
    for (const msg of parser.push(chunk)) yield toEvent(msg);
  }
  for (const msg of parser.end()) yield toEvent(msg);
}

function isResponse(x) {
  return x && typeof x === 'object' && 'ok' in x && 'status' in x && 'headers' in x;
}

async function responseError(response) {
  let message = `HTTP ${response.status}`;
  try {
    const body = await response.text();
    try {
      const detail = JSON.parse(body).detail;
      if (detail) message += `: ${typeof detail === 'string' ? detail : JSON.stringify(detail)}`;
    } catch {
      if (body) message += `: ${body.slice(0, 200)}`;
    }
  } catch {
    // ignore: the status is enough
  }
  const retryable = response.status === 429 || response.status >= 500;
  return new StreamError('http_error', message, { status: response.status, retryable });
}

/**
 * One guarded stream. `source` is a fetch Response, a promise of one (pass the
 * fetch() call directly), a ReadableStream, or an async iterable of byte chunks.
 */
export class GuardedStream {
  constructor(source) {
    this.text = '';
    this.requestId = null;
    this.events = [];
    this.status = 'streaming'; // then 'done' or 'failed'
    this.result = null;
    this.error = null;
    this._ended = false;
    this._waiters = [];
    this._bytes = 0;
    this._hash = FNV_OFFSET;
    this._encoder = new TextEncoder();
    this._final = new Promise((resolve, reject) => {
      this._resolve = resolve;
      this._reject = reject;
    });
    this._final.catch(() => {}); // callers who only iterate must not cause an unhandled rejection
    this._pump(source);
  }

  /** Resolves with `{ text, requestId, finishReason, usage, attempts }` on `done`; rejects with a StreamError otherwise. */
  final() {
    return this._final;
  }

  async *[Symbol.asyncIterator]() {
    let i = 0;
    for (;;) {
      if (i < this.events.length) {
        yield this.events[i++];
        continue;
      }
      if (this._ended) return;
      await new Promise((resolve) => this._waiters.push(resolve));
    }
  }

  _notify() {
    const waiters = this._waiters;
    this._waiters = [];
    for (const wake of waiters) wake();
  }

  _succeed(result) {
    this.status = 'done';
    this.result = result;
    this._resolve(result);
  }

  _fail(error) {
    this.status = 'failed';
    this.error = error;
    this._reject(error);
  }

  _handle(ev) {
    this.events.push(ev);
    switch (ev.type) {
      case 'start':
        this.requestId = ev.request_id ?? null;
        break;
      case 'delta': {
        if (typeof ev.text !== 'string') throw new StreamError('bad_frame', 'delta event without text');
        this.text += ev.text;
        const bytes = this._encoder.encode(ev.text);
        this._bytes += bytes.length;
        this._hash = fnv1aUpdate(this._hash, bytes);
        break;
      }
      case 'error':
        this._fail(
          new StreamError(ev.code || 'upstream_error', ev.message, {
            retryable: Boolean(ev.retryable),
            partial: Boolean(ev.partial),
            requestId: this.requestId,
          }),
        );
        break;
      case 'done': {
        const hash = this._hash.toString(16).padStart(8, '0');
        const badLength = typeof ev.text_bytes === 'number' && ev.text_bytes !== this._bytes;
        const badHash = typeof ev.text_fnv1a === 'string' && ev.text_fnv1a !== hash;
        if (badLength || badHash) {
          this._fail(
            new StreamError(
              'checksum_mismatch',
              `received ${this._bytes} bytes (fnv1a ${hash}), server sent ${ev.text_bytes} bytes (fnv1a ${ev.text_fnv1a})`,
              { partial: this.text.length > 0, requestId: this.requestId },
            ),
          );
        } else {
          this._succeed({
            text: this.text,
            requestId: this.requestId,
            finishReason: ev.finish_reason ?? null,
            usage: ev.usage ?? null,
            attempts: ev.attempts ?? null,
          });
        }
        break;
      }
      default:
        break; // heartbeats and unknown event types carry no text
    }
    this._notify();
  }

  async _pump(source) {
    try {
      const resolved = await source;
      let body = resolved;
      if (isResponse(resolved)) {
        if (!resolved.ok) throw await responseError(resolved);
        const type = resolved.headers.get('content-type') || '';
        if (!type.includes('text/event-stream')) {
          throw new StreamError('bad_response', `expected text/event-stream, got "${type}"`, {
            status: resolved.status,
          });
        }
        body = resolved.body;
      }
      for await (const ev of readEvents(body)) {
        this._handle(ev);
        if (this.status !== 'streaming') break; // terminal event: stop reading
      }
      if (this.status === 'streaming') {
        throw new StreamError('incomplete', 'the stream ended without a done event', { retryable: true });
      }
    } catch (err) {
      if (this.status === 'streaming') this._fail(toStreamError(err, this));
    } finally {
      this._ended = true;
      this._notify();
    }
  }
}

function toStreamError(err, stream) {
  const partial = stream.text.length > 0;
  if (err instanceof StreamError) {
    err.partial = err.partial || partial;
    err.requestId = err.requestId ?? stream.requestId;
    return err;
  }
  if (err && err.name === 'AbortError') {
    return new StreamError('aborted', 'the request was aborted', { partial, requestId: stream.requestId });
  }
  return new StreamError('network_error', String(err && err.message ? err.message : err), {
    retryable: true,
    partial,
    requestId: stream.requestId,
  });
}

export function guardStream(source) {
  return new GuardedStream(source);
}

/**
 * Show text while it streams, save it only when the stream finished cleanly,
 * and put the previous value back on any failure.
 *
 * - show(text) is called with the text so far on each delta, with the final
 *   text on success, and with `previous` on failure.
 * - save(text) is called once, only after a verified `done`. If it throws,
 *   that counts as a failure too.
 *
 * Returns `{ ok: true, value, result }` or `{ ok: false, value: previous, error }`.
 */
export async function commitOnDone(stream, { previous, show = () => {}, save }) {
  try {
    for await (const ev of stream) {
      if (ev.type === 'delta') show(stream.text);
    }
    const result = await stream.final();
    await save(result.text);
    show(result.text);
    return { ok: true, value: result.text, result };
  } catch (error) {
    show(previous);
    return { ok: false, value: previous, error };
  }
}

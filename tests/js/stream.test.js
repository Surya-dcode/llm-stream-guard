import assert from 'node:assert/strict';
import { test } from 'node:test';

import { StreamError, guardStream } from '../../src/llm_stream_guard/static/js/stream-guard.js';
import { doneFrame, frame, randomSplit, rng, sseResponse } from './helpers.mjs';

const START = frame('start', { request_id: 'req-1' });

async function collect(stream) {
  const types = [];
  for await (const ev of stream) types.push(ev.type);
  return types;
}

test('final() resolves with the full text on done', async () => {
  const stream = guardStream(
    sseResponse([START, frame('delta', { text: 'Hello, ' }), ': ping\n\n', frame('delta', { text: 'wörld' }), doneFrame('Hello, wörld')]),
  );
  assert.deepEqual(await collect(stream), ['start', 'delta', 'heartbeat', 'delta', 'done']);
  const result = await stream.final();
  assert.equal(result.text, 'Hello, wörld');
  assert.equal(result.requestId, 'req-1');
  assert.equal(result.finishReason, 'stop');
  assert.equal(stream.status, 'done');
});

test('final() works without iterating, and accepts a promise of a response', async () => {
  const stream = guardStream(Promise.resolve(sseResponse([START, frame('delta', { text: 'ok' }), doneFrame('ok')])));
  assert.equal((await stream.final()).text, 'ok');
});

test('an error event after partial text rejects final(), but the text so far stays readable', async () => {
  const stream = guardStream(
    sseResponse([
      START,
      frame('delta', { text: 'The first half' }),
      frame('error', { code: 'rate_limited', message: 'upstream returned 429', retryable: true, partial: true }),
    ]),
  );
  assert.deepEqual(await collect(stream), ['start', 'delta', 'error']);
  await assert.rejects(stream.final(), (err) => {
    assert.ok(err instanceof StreamError);
    assert.equal(err.code, 'rate_limited');
    assert.equal(err.partial, true);
    assert.equal(err.retryable, true);
    assert.equal(err.requestId, 'req-1');
    return true;
  });
  assert.equal(stream.text, 'The first half');
  assert.equal(stream.status, 'failed');
});

test('EOF without done rejects with incomplete, even though the HTTP status was 200', async () => {
  const stream = guardStream(sseResponse([START, frame('delta', { text: 'Looks like a short answer.' })]));
  await assert.rejects(stream.final(), { code: 'incomplete', partial: true });
});

test('a done event whose checksum does not match the text rejects', async () => {
  const stream = guardStream(
    sseResponse([START, frame('delta', { text: 'abc' }), doneFrame('abd')]),
  );
  await assert.rejects(stream.final(), { code: 'checksum_mismatch' });
});

test('a dropped connection rejects with network_error', async () => {
  const stream = guardStream(sseResponse([START, frame('delta', { text: 'abc' }), doneFrame('abc')], { failAfter: 2 }));
  await assert.rejects(stream.final(), { code: 'network_error', partial: true });
});

test('a non-2xx response rejects with http_error and the server detail', async () => {
  const resp = new Response(JSON.stringify({ detail: "unknown scenario 'x'" }), {
    status: 422,
    headers: { 'content-type': 'application/json' },
  });
  await assert.rejects(guardStream(resp).final(), (err) => {
    assert.equal(err.code, 'http_error');
    assert.equal(err.status, 422);
    assert.match(err.message, /unknown scenario/);
    return true;
  });
});

test('a 200 that is not an event stream (a proxy error page) rejects with bad_response', async () => {
  const resp = sseResponse(['<html>502 Bad Gateway</html>'], { contentType: 'text/html' });
  await assert.rejects(guardStream(resp).final(), { code: 'bad_response' });
});

test('unparseable event data rejects with bad_frame', async () => {
  const stream = guardStream(sseResponse([START, 'event: delta\ndata: {"text": "unterminat\n\n']));
  await assert.rejects(stream.final(), { code: 'bad_frame' });
});

test('events after done are not read', async () => {
  const stream = guardStream(
    sseResponse([START, frame('delta', { text: 'a' }), doneFrame('a'), frame('delta', { text: 'zzz' })]),
  );
  assert.equal((await stream.final()).text, 'a');
  assert.deepEqual(await collect(stream), ['start', 'delta', 'done']);
});

test('two iterators see the same events', async () => {
  const stream = guardStream(sseResponse([START, frame('delta', { text: 'a' }), doneFrame('a')]));
  const [a, b] = await Promise.all([collect(stream), collect(stream)]);
  assert.deepEqual(a, b);
});

test('random network chunking never changes the result (500 seeded runs)', async () => {
  const text = 'Café 日本語 🥞 and a "quoted"\nnew line';
  const parts = ['Café ', '日本語 ', '🥞 and a ', '"quoted"\nnew line'];
  const body = new TextEncoder().encode(
    START + parts.map((t) => frame('delta', { text: t }) + ': ping\n\n').join('') + doneFrame(text),
  );
  const random = rng(7);
  for (let run = 0; run < 500; run++) {
    const { pieces } = randomSplit(body, random, 60);
    const result = await guardStream(sseResponse(pieces)).final();
    assert.equal(result.text, text, `run ${run}`);
  }
});

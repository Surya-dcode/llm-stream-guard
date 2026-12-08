import assert from 'node:assert/strict';
import { test } from 'node:test';

import { commitOnDone, guardStream } from '../../src/llm_stream_guard/static/js/stream-guard.js';
import { doneFrame, frame, sseResponse } from './helpers.mjs';

const PREVIOUS = 'The paragraph the user already had.';
const START = frame('start', { request_id: 'r' });

function harness() {
  const shown = [];
  const saved = [];
  return {
    shown,
    saved,
    show: (v) => shown.push(v),
    save: (v) => {
      saved.push(v);
    },
  };
}

test('on done: shows the text as it streams, then saves it once', async () => {
  const h = harness();
  const stream = guardStream(
    sseResponse([START, frame('delta', { text: 'New ' }), frame('delta', { text: 'text.' }), doneFrame('New text.')]),
  );
  const out = await commitOnDone(stream, { previous: PREVIOUS, show: h.show, save: h.save });
  assert.equal(out.ok, true);
  assert.equal(out.value, 'New text.');
  assert.deepEqual(h.shown, ['New ', 'New text.', 'New text.']);
  assert.deepEqual(h.saved, ['New text.']);
});

test('on a mid-stream error: nothing is saved and the previous value is shown again', async () => {
  const h = harness();
  const stream = guardStream(
    sseResponse([
      START,
      frame('delta', { text: 'Half an ans' }),
      frame('error', { code: 'upstream_overloaded', message: 'upstream returned 529', retryable: true, partial: true }),
    ]),
  );
  const out = await commitOnDone(stream, { previous: PREVIOUS, show: h.show, save: h.save });
  assert.equal(out.ok, false);
  assert.equal(out.error.code, 'upstream_overloaded');
  assert.equal(out.value, PREVIOUS);
  assert.deepEqual(h.saved, []);
  assert.equal(h.shown.at(-1), PREVIOUS);
  assert.ok(h.shown.includes('Half an ans')); // it was visible while streaming
});

test('on EOF without done: nothing is saved, previous value restored', async () => {
  const h = harness();
  const stream = guardStream(sseResponse([START, frame('delta', { text: 'A short answer.' })]));
  const out = await commitOnDone(stream, { previous: PREVIOUS, show: h.show, save: h.save });
  assert.equal(out.error.code, 'incomplete');
  assert.deepEqual(h.saved, []);
  assert.equal(h.shown.at(-1), PREVIOUS);
});

test('on a dropped connection: nothing is saved, previous value restored', async () => {
  const h = harness();
  const stream = guardStream(sseResponse([START, frame('delta', { text: 'abc' })], { failAfter: 2 }));
  const out = await commitOnDone(stream, { previous: PREVIOUS, show: h.show, save: h.save });
  assert.equal(out.error.code, 'network_error');
  assert.deepEqual(h.saved, []);
  assert.equal(h.shown.at(-1), PREVIOUS);
});

test('if save itself fails, the previous value is shown and the error returned', async () => {
  const shown = [];
  const stream = guardStream(sseResponse([START, frame('delta', { text: 'ok' }), doneFrame('ok')]));
  const out = await commitOnDone(stream, {
    previous: PREVIOUS,
    show: (v) => shown.push(v),
    save: async () => {
      throw new Error('disk full');
    },
  });
  assert.equal(out.ok, false);
  assert.equal(out.error.message, 'disk full');
  assert.equal(shown.at(-1), PREVIOUS);
});

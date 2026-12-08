import assert from 'node:assert/strict';
import { test } from 'node:test';

import { SSEParser, fnv1aHex, readEvents } from '../../src/llm_stream_guard/static/js/stream-guard.js';
import { randomSplit, rng } from './helpers.mjs';

const encoder = new TextEncoder();

function parseAll(pieces) {
  const parser = new SSEParser();
  const out = [];
  for (const p of pieces) out.push(...parser.push(p));
  out.push(...parser.end());
  return out;
}

// A stream that mixes 2-, 3- and 4-byte UTF-8 characters, all three line endings,
// comments, multi-line data and an event without a type.
const SAMPLE = [
  'event: start\ndata: {"request_id":"r-1"}\n\n',
  'event: delta\r\ndata: {"text":"Café crêpes "}\r\n\r\n',
  ': ping\n\n',
  'event: delta\rdata: {"text":"日本語 "}\r\r',
  'event: delta\ndata: {"text":"🥞😀 naïve"}\n\n',
  'data: line one\ndata: line two\n\n',
  ':heartbeat without a space\r\n\r\n',
  'event: done\ndata: {"text_bytes":42}\n\n',
].join('');

const EXPECTED = parseAll([encoder.encode(SAMPLE)]);

test('parses a whole stream in one chunk', () => {
  assert.deepEqual(EXPECTED, [
    { event: 'start', data: '{"request_id":"r-1"}', id: null },
    { event: 'delta', data: '{"text":"Café crêpes "}', id: null },
    { comment: 'ping' },
    { event: 'delta', data: '{"text":"日本語 "}', id: null },
    { event: 'delta', data: '{"text":"🥞😀 naïve"}', id: null },
    { event: 'message', data: 'line one\nline two', id: null },
    { comment: 'heartbeat without a space' },
    { event: 'done', data: '{"text_bytes":42}', id: null },
  ]);
});

test('one byte at a time gives the same messages', () => {
  const bytes = encoder.encode(SAMPLE);
  const pieces = [];
  for (let i = 0; i < bytes.length; i++) pieces.push(bytes.slice(i, i + 1));
  assert.deepEqual(parseAll(pieces), EXPECTED);
});

test('a CRLF pair split across chunks is one line ending', () => {
  const pieces = ['event: delta\r', '\ndata: {"text":"x"}\r', '\n\r', '\n'].map((s) => encoder.encode(s));
  assert.deepEqual(parseAll(pieces), [{ event: 'delta', data: '{"text":"x"}', id: null }]);
});

test('a message without its closing blank line is dropped at the end', () => {
  const pieces = [encoder.encode('event: delta\ndata: {"text":"a"}\n\nevent: done\ndata: {}\n')];
  assert.deepEqual(parseAll(pieces), [{ event: 'delta', data: '{"text":"a"}', id: null }]);
});

const FUZZ_RUNS = 2000;

test(`${FUZZ_RUNS} random splits, many inside multi-byte characters, all parse the same`, () => {
  const bytes = encoder.encode(SAMPLE);
  // Offsets that fall between the bytes of one character (continuation bytes start 0b10).
  const insideChar = new Set();
  for (let i = 1; i < bytes.length; i++) if ((bytes[i] & 0xc0) === 0x80) insideChar.add(i);
  assert.ok(insideChar.size > 10);

  const random = rng(20261207);
  let cutsInsideChars = 0;
  for (let run = 0; run < FUZZ_RUNS; run++) {
    const { pieces, cuts } = randomSplit(bytes, random);
    cutsInsideChars += cuts.filter((c) => insideChar.has(c)).length;
    assert.deepEqual(parseAll(pieces), EXPECTED, `run ${run}, cuts ${cuts.join(',')}`);
  }
  assert.ok(cutsInsideChars > 1000, `only ${cutsInsideChars} cuts landed inside a character`);
});

test('readEvents turns messages into typed events and heartbeats', async () => {
  async function* chunks() {
    yield 'event: start\ndata: {"request_id":"abc"}\n\n: ping\n\nevent: delta\ndata: {"text":"hi"}\n\n';
  }
  const events = [];
  for await (const ev of readEvents(chunks())) events.push(ev);
  assert.deepEqual(events, [
    { type: 'start', request_id: 'abc' },
    { type: 'heartbeat', comment: 'ping' },
    { type: 'delta', text: 'hi' },
  ]);
});

test('checksum matches the Python implementation', () => {
  // Values printed by llm_stream_guard.protocol.fnv1a_hex.
  assert.equal(fnv1aHex(''), '811c9dc5');
  assert.equal(fnv1aHex('a'), 'e40c292c');
  assert.equal(fnv1aHex('héllo wörld 😀'), '585944f7');
  assert.equal(fnv1aHex('Rewrite: café 日本語'), '0766a5ed');
});

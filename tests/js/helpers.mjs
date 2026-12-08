// Shared helpers for the JS tests.

import { fnv1aHex } from '../../src/llm_stream_guard/static/js/stream-guard.js';

/** Small seeded PRNG (mulberry32), so a failing fuzz case can be replayed. */
export function rng(seed) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/** Cut `bytes` into pieces at random positions; returns the pieces and the cut offsets. */
export function randomSplit(bytes, random, maxPieces = 40) {
  const count = 1 + Math.floor(random() * maxPieces);
  const cuts = new Set();
  for (let i = 0; i < count; i++) cuts.add(1 + Math.floor(random() * Math.max(1, bytes.length - 1)));
  const sorted = [...cuts].filter((c) => c > 0 && c < bytes.length).sort((x, y) => x - y);
  const pieces = [];
  let prev = 0;
  for (const c of sorted) {
    pieces.push(bytes.slice(prev, c));
    prev = c;
  }
  pieces.push(bytes.slice(prev));
  return { pieces, cuts: sorted };
}

/** A fetch-style Response whose body delivers `pieces` one read at a time. */
export function sseResponse(pieces, { status = 200, contentType = 'text/event-stream', failAfter = null } = {}) {
  const encoder = new TextEncoder();
  let i = 0;
  const body = new ReadableStream({
    pull(controller) {
      if (failAfter !== null && i === failAfter) {
        controller.error(new TypeError('terminated'));
        return;
      }
      if (i >= pieces.length) {
        controller.close();
        return;
      }
      const p = pieces[i++];
      controller.enqueue(typeof p === 'string' ? encoder.encode(p) : p);
    },
  });
  return new Response(body, { status, headers: { 'content-type': contentType } });
}

/** Encode one SSE event the way the server does. */
export function frame(event, data) {
  return `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
}

export function doneFrame(text, extra = {}) {
  return frame('done', {
    finish_reason: 'stop',
    usage: { input_tokens: 5, output_tokens: 3 },
    text_bytes: new TextEncoder().encode(text).length,
    text_fnv1a: fnv1aHex(text),
    attempts: 1,
    ...extra,
  });
}

// Run every fake-provider failure scenario through the naive client and the
// guarded client, and report what each one would have saved.
//
//   python examples/naive_server.py            # in one terminal
//   node examples/compare_clients.mjs http://127.0.0.1:8000
//
// Add --json for machine-readable output (the end-to-end test uses it).

import { commitOnDone, guardStream } from '../src/llm_stream_guard/static/js/stream-guard.js';
import { naiveRewrite } from './naive_client.js';

export const PARAGRAPH =
  'In order to make a decision about the new delivery schedule, the team basically needs to ' +
  'look at a large number of customer complaints. At this point in time the warehouse is able ' +
  'to ship about 400 orders a day, which is really not enough due to the fact that the holiday ' +
  'rush starts next week. The café orders and the crêpe stand orders 🥞 go out first.';

async function guardedSave(base, simulate) {
  let saved = PARAGRAPH;
  const stream = guardStream(
    fetch(`${base}/v1/rewrite/stream`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ text: PARAGRAPH, simulate }),
    }),
  );
  const out = await commitOnDone(stream, {
    previous: PARAGRAPH,
    save: (text) => {
      saved = text;
    },
  });
  const heartbeats = stream.events.filter((e) => e.type === 'heartbeat').length;
  return { saved, ok: out.ok, code: out.ok ? null : out.error.code, heartbeats };
}

async function naiveSave(base, simulate) {
  let saved = PARAGRAPH;
  try {
    saved = await naiveRewrite(`${base}/naive/rewrite`, PARAGRAPH, { simulate });
  } catch {
    // a non-2xx status: keep the old value
  }
  return { saved };
}

function describe(saved, reference) {
  if (saved === PARAGRAPH) return 'kept the original';
  if (saved === reference) return 'the full rewrite';
  if (saved.includes('ERROR')) {
    return saved.trim().startsWith('ERROR') ? 'the error message' : 'part of the rewrite plus the error message';
  }
  if (reference.startsWith(saved)) return `a cut-off rewrite (${saved.length} of ${reference.length} characters)`;
  return 'something else';
}

export async function compare(base) {
  const config = await (await fetch(`${base}/api/demo-config`)).json();
  const scenarios = config.scenarios.map((s) => s.id);
  const runs = await Promise.all(
    scenarios.map(async (id) => {
      const [naive, guarded] = await Promise.all([naiveSave(base, id), guardedSave(base, id)]);
      return { scenario: id, naive, guarded };
    }),
  );
  const reference = runs.find((r) => r.scenario === 'none').guarded.saved;
  for (const r of runs) {
    r.naive.outcome = describe(r.naive.saved, reference);
    r.guarded.outcome = describe(r.guarded.saved, reference);
  }
  return { paragraph: PARAGRAPH, reference, runs };
}

const isMain = process.argv[1] && import.meta.url === new URL(`file://${process.argv[1]}`).href;
if (isMain) {
  const base = (process.argv[2] || 'http://127.0.0.1:8000').replace(/\/$/, '');
  const result = await compare(base);
  if (process.argv.includes('--json')) {
    console.log(JSON.stringify(result, null, 2));
  } else {
    console.log('| Scenario | Naive client saved | Guarded client saved | Guarded error code |');
    console.log('|---|---|---|---|');
    for (const r of result.runs) {
      console.log(`| \`${r.scenario}\` | ${r.naive.outcome} | ${r.guarded.outcome} | ${r.guarded.code ? `\`${r.guarded.code}\`` : ''} |`);
    }
    const example = result.runs.find((r) => r.scenario === 'rate_limit_mid_stream');
    if (example) {
      console.log('\nWhat the naive client saved for `rate_limit_mid_stream`:\n');
      console.log(example.naive.saved);
    }
  }
}

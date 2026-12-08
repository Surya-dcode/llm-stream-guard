import { commitOnDone, guardStream } from './stream-guard.js';

const SAMPLE =
  'In order to make a decision about the new delivery schedule, the team basically needs to ' +
  'look at a large number of customer complaints. At this point in time the warehouse is able ' +
  'to ship about 400 orders a day, which is really not enough due to the fact that the holiday ' +
  'rush starts next week. The café orders and the crêpe stand orders 🥞 go out first.';

const $ = (id) => document.getElementById(id);
const doc = $('doc');
const scenario = $('scenario');
const client = $('client');
const button = $('rewrite');
const status = $('status');
const savedBox = $('saved');
const saveCount = $('save-count');
const log = $('log');

let saved = SAMPLE;
let saves = 0;

function render() {
  savedBox.textContent = saved;
  saveCount.textContent = `(${saves} ${saves === 1 ? 'save' : 'saves'})`;
}

function save(text) {
  saved = text;
  saves += 1;
  render();
}

function setStatus(text, kind = '') {
  status.textContent = text;
  status.className = `status ${kind}`;
}

function logLine(text, kind = '') {
  const li = document.createElement('li');
  li.textContent = text;
  if (kind) li.className = kind;
  log.append(li);
  li.scrollIntoView({ block: 'nearest' });
}

function describe(ev) {
  switch (ev.type) {
    case 'start':
      return [`start  request_id=${ev.request_id}`, ''];
    case 'delta':
      return [`delta  ${JSON.stringify(ev.text)}`, 'delta'];
    case 'heartbeat':
      return [': ping (heartbeat)', 'muted'];
    case 'error':
      return [`error  ${ev.code}  partial=${ev.partial}  retryable=${ev.retryable}  "${ev.message}"`, 'bad'];
    case 'done':
      return [`done   ${ev.finish_reason}  ${ev.text_bytes} bytes  fnv1a=${ev.text_fnv1a}  attempts=${ev.attempts}`, 'good'];
    default:
      return [`${ev.type}`, 'muted'];
  }
}

async function runGuarded(previous) {
  const stream = guardStream(
    fetch('/v1/rewrite/stream', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ text: previous, simulate: scenario.value || null }),
    }),
  );
  const logging = (async () => {
    for await (const ev of stream) logLine(...describe(ev));
  })();
  const out = await commitOnDone(stream, {
    previous,
    show: (text) => {
      doc.value = text;
    },
    save,
  });
  await logging;
  if (out.ok) {
    setStatus(`Saved. Request ${out.result.requestId}, ${out.result.attempts} upstream attempt(s).`, 'good');
  } else {
    const e = out.error;
    const what = e.partial ? 'The partial text was thrown away. ' : '';
    setStatus(`Failed with ${e.code}: ${e.message}. ${what}Your paragraph was put back and nothing was saved.`, 'bad');
    logLine(`client verdict: rejected (${e.code})`, 'bad');
  }
}

async function runNaive(previous) {
  const { naiveRewrite } = await import('/examples/naive_client.js');
  try {
    const text = await naiveRewrite('/naive/rewrite', previous, {
      simulate: scenario.value || null,
      onText: (t) => {
        doc.value = t;
      },
    });
    save(text);
    doc.value = text;
    logLine('naive client: body ended and resp.ok was true, so it saved the body', 'muted');
    if (text.includes('ERROR')) setStatus('Saved, but what was saved is an error message.', 'bad');
    else setStatus('Saved.', 'good');
  } catch (err) {
    doc.value = previous;
    setStatus(`Failed: ${err.message}`, 'bad');
  }
}

button.addEventListener('click', async () => {
  const previous = doc.value;
  log.replaceChildren();
  button.disabled = true;
  doc.readOnly = true;
  doc.classList.add('streaming');
  setStatus('Streaming...');
  try {
    if (client.value === 'naive') await runNaive(previous);
    else await runGuarded(previous);
  } finally {
    button.disabled = false;
    doc.readOnly = false;
    doc.classList.remove('streaming');
  }
});

async function init() {
  doc.value = SAMPLE;
  render();
  const config = await (await fetch('/api/demo-config')).json();
  for (const s of config.scenarios) {
    const opt = document.createElement('option');
    opt.value = s.id;
    opt.textContent = s.label;
    scenario.append(opt);
  }
  if (!config.simulate) {
    scenario.disabled = true;
    scenario.replaceChildren(new Option('Real provider: no simulated failures', ''));
  }
  if (config.naive) client.querySelector('option[value="naive"]').disabled = false;
  else $('naive-hint').hidden = false;
}

init();

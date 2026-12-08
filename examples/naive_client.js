// The naive client, for contrast. This is the common pattern: check resp.ok,
// append every chunk to the output, and treat the end of the body as success.
//
// Once the server has sent a 200, resp.ok is true no matter what happens next,
// so an error the server writes into the body, or a stream that just stops,
// comes back from this function as if it were the answer.

export async function naiveRewrite(url, text, { simulate = null, onText = () => {} } = {}) {
  const resp = await fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ text, simulate }),
  });
  if (!resp.ok) throw new Error(`request failed with HTTP ${resp.status}`);
  const reader = resp.body.getReader();
  const decoder = new TextDecoder();
  let out = '';
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    out += decoder.decode(value, { stream: true });
    onText(out);
  }
  return out + decoder.decode();
}

// Typical caller:
//
//   try {
//     const rewritten = await naiveRewrite('/naive/rewrite', paragraph);
//     await save(rewritten);          // may save "...\n\nERROR: upstream returned 529"
//   } catch (err) {
//     showError(err);                 // only reached when the status was not 2xx
//   }

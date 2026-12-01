# Save Takes (audio + raw transcript) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every take sent with the access code is saved to an R2 bucket as a pair — the audio exactly as uploaded and a JSON file with the service's raw answer and the settings that produced it — unless the device's off switch is off.

**Architecture:** The Worker already holds both halves on both transcription routes. After `sttRace` returns, it hands an `archiveTake` promise to `ctx.waitUntil` (never awaited before the response). Files are keyed by the SHA-256 of the audio, so re-uploads of one recording replace its pair. The client adds a per-device Diagnostics checkbox and a few capture-setting fields to the fields it already sends (`sttClientFields`).

**Tech Stack:** Cloudflare Workers + R2 binding, vanilla JS client inside the `INDEX_HTML` template literal, jsdom harness `tests/flow.test.mjs`.

**Spec:** `docs/superpowers/specs/2026-12-01-save-takes-design.md`

## Global Constraints

- Inside `INDEX_HTML`: no backticks, no `${`, double-escaped backslashes, string concatenation (CLAUDE.md, Constraints & style).
- No build step, no new dependencies.
- Saving never awaited before the response; every R2 call try/caught; a failure is swallowed and never logged with a URL, header or body.
- Saved only when: `env.TAKES` exists, the request passed the shared access code (`sharedKey === true`), and the client did not send `save_take=0`.
- Never stored: the access code, any API key, any request header.
- Bucket `eleven-takes`, binding `TAKES`. Keys `takes/<sha256hex>.<ext>` and `takes/<sha256hex>.json`.
- New settings field `saveTakes` (additive `_v9`, per-device, default `true`). No suffix bump.
- The new client fields (`save_take`, `noise_suppression`, `echo_cancel`, `mic_gain`, `surface`) never reach any transcription service.

## Review Focus

1. **R2 slow or down** — the dictation's response, status and body are exactly what they would be with no bucket. (Task 1: 64b, 64e.)
2. **One recording uploaded many times** (the background rescue tries up to 40 times; a hedged second copy) — still exactly one audio object and one JSON, and a success is never replaced by a later failure. (Task 1: 64f, 64g.)
3. **Secrets in the stored JSON** — neither the access code nor any key appears anywhere in the bucket. (Task 1: 64l.)
4. **Off switch on the streamed route** — a device that unchecked the box saves nothing even when it streams. (Task 2: 64q.)
5. **An old cached client** (sends no `save_take` and no capture fields) — saved, with the capture fields `null`. (Task 1: 64n.)

---

### Task 1: Worker saves batch-route takes to R2

**Files:**
- Modify: `worker.js` (new block after `sttResponse`, ~line 1070; call site in `handleTranscribeBatch`, ~line 520)
- Modify: `wrangler.toml` (R2 binding)
- Modify: `CLAUDE.md`, `README.md`
- Test: `tests/flow.test.mjs` (new scenario 64, before the final summary line)

**Interfaces:**
- Produces (Task 2 uses all three):
  - `shouldArchive(env, sharedKey, get) -> boolean`
  - `archiveTake(env, t) -> Promise<void>` (never rejects). `t = { audio: Blob, route: "batch"|"stream", plan, out, get, recMs }` where `plan` is `sttPlan`'s result and `out` is `sttRace`'s result (`{status, body: string, ...}`).
  - `archiveInBackground(ctx, env, t) -> void` — `ctx.waitUntil(archiveTake(env, t))` when `ctx.waitUntil` exists, else fire and forget.

- [ ] **Step 1: Create the R2 bucket before anything is pushed**

A Workers Builds build (branch or main) fails if the binding names a missing bucket. Create `eleven-takes` with the Cloudflare MCP tool `mcp__Cloudflare_Developer_Platform__r2_bucket_create` (name `eleven-takes`, default location). Verify with `r2_buckets_list`: `eleven-takes` is listed.

- [ ] **Step 2: Write the failing tests (scenario 64, Worker, batch route)**

Add after scenario 63. Reuse scenario 54's patterns (a `globalThis.fetch` mock for ElevenLabs/Soniox, `ctx` collecting `waitUntil` promises, `settle()`), restoring `globalThis.fetch` in `finally`. A fake bucket:

```js
const mkBucket = () => {
  const objs = new Map();
  const b = { objs, gate: null, failPut: false, puts: 0,
    async put(k, v, o) {
      b.puts++;
      if (b.gate) await b.gate;
      if (b.failPut) throw new Error('r2 down');
      const buf = typeof v === 'string' ? Buffer.from(v) : Buffer.from(v instanceof Blob ? await v.arrayBuffer() : v);
      objs.set(k, { buf, opts: o });
      return {};
    },
    async get(k) { const o = objs.get(k); return o ? { text: async () => o.buf.toString(), json: async () => JSON.parse(o.buf.toString()) } : null; },
  };
  return b;
};
const sha = (u8) => createHash('sha256').update(u8).digest('hex'); // import { createHash } from 'crypto'
```

Upload helper: like `mkUpload54` plus `save_take`, `noise_suppression: 'true'`, `echo_cancel: 'false'`, `mic_gain: '3'`, `surface: 'phone'`, `rec_ms: '2500'`, `stt_backup: 'none'` unless the case says otherwise; an `o.audio` override so cases can use distinct audio.

Checks (name prefix `s64`):
- **64a** ElevenLabs answers `{text:'ElevenLabs text.', words:[{text:'ElevenLabs',start:0.1,end:0.4,type:'word',speaker_id:'speaker_0'}]}`. After `settle()`: `objs` has exactly `takes/<sha>.webm` and `takes/<sha>.json`; the audio buffer equals the uploaded bytes; audio `opts.httpMetadata.contentType === 'audio/webm'`. JSON: `v===1`, `ok===true`, `status===200`, `route==='batch'`, `text==='ElevenLabs text.'`, `answer.words[0].speaker_id==='speaker_0'`, `primary==='elevenlabs'`, `provider==='elevenlabs'`, `fallback===false`, `model==='scribe_v2_medical'`, `audio_sha256===sha`, `audio_bytes===4096`, `audio_file===sha+'.webm'`, `rec_ms===2500`, `keyterms` deep-equals `['metoprolol','hematochezia']`, `diarize===false`, `noise_suppression===true`, `echo_cancel===false`, `mic_gain===3`, `surface==='phone'`, `first_error===null`, `saved_at` parses as a date.
- **64a2** the ElevenLabs upstream request carries none of `save_take`, `noise_suppression`, `echo_cancel`, `mic_gain`, `surface` (capture the upstream `FormData` keys in the mock).
- **64b** with `bucket.gate` an unresolved promise: the response resolves, status 200, body text equals 64a's, while `objs.size === 0`; then resolve the gate, `settle()`, `objs.size === 2`.
- **64c** `save_take: '0'` → after `settle()`, `objs.size === 0`.
- **64d** BYO key (`api_key` field, no passphrase) → nothing saved.
- **64d2** env without `TAKES` → 200, same body, no exception.
- **64e** `failPut = true` → 200, same body; `settle()` resolves (no rejection).
- **64f** ElevenLabs 503 (`stt_backup:'none'`), same audio uploaded three times failing, then once succeeding: at the end `objs.size === 2`; the JSON has `ok===true` and `first_error` matching `/HTTP 503/`. After the first failure alone (checked mid-sequence): `ok===false`, `status===503`, `error` matching `/HTTP 503/`, `text===null`, `provider===null`.
- **64g** success then a failing upload of the same audio → JSON still `ok===true`, `text` unchanged.
- **64h** ElevenLabs hangs, Soniox (`stt_backup:'soniox'`, `SONIOX_FALLBACK_AFTER_MS:'150'`) answers → `provider==='soniox'`, `fallback===true`, `fallback_reason` matching `/^ElevenLabs had not answered/`, `model==='stt-async-v5'`, `primary==='elevenlabs'`, and `answer` has no `stt_provider`/`stt_fallback` keys.
- **64i** ElevenLabs 400 `{detail:{message:'Audio file too short'}}` → nothing saved.
- **64l** concatenating every stored object's text contains neither `sesame` nor `srv-key` nor `sx-key`.
- **64m** upload typed `audio/mp4` → keys end `.mp4`, contentType `audio/mp4`, `audio_type==='audio/mp4'`.
- **64n** an old client (no `save_take`, no capture fields) → saved; `noise_suppression`, `echo_cancel`, `mic_gain`, `surface` are all `null`.

- [ ] **Step 3: Run to verify they fail**

Run: `node tests/flow.test.mjs 2>&1 | grep -E "s64|PASSED|FAILURES"`
Expected: s64 checks FAIL (nothing written to the bucket).

- [ ] **Step 4: Implement in `worker.js`**

A block `// ───── Saved takes (2026-12-01) ─────` after `sttResponse`, with a comment stating the rules in Global Constraints and that the data is PHI kept until deleted.

- `const STT_MODELS = { elevenlabs: STT_MODEL_ID, soniox: SONIOX_MODEL, openai: OPENAI_STT_MODEL, mistral: MISTRAL_STT_MODEL };`
- `shouldArchive(env, sharedKey, get)`: `Boolean(env && env.TAKES && typeof env.TAKES.put === "function" && sharedKey && get("save_take") !== "0")`.
- `audioExtOf(type)`: `openAiFileName(type, "recording.webm").slice("recording.".length)`.
- `archiveTake(env, t)` (whole body in try/catch, returns nothing):
  1. `ok = out.status >= 200 && out.status < 300`. If `!ok && !worthFallingBack({ ok: false, status: out.status, raw: out.body })` return (unusable audio is not saved).
  2. `buf = await t.audio.arrayBuffer()`; `hex` = SHA-256 of `buf` (`crypto.subtle.digest`), lower-case hex.
  3. `prev` = parsed `takes/<hex>.json` from `env.TAKES.get` (null when absent or unreadable).
  4. If `!ok && prev && prev.ok` return (never replace a success with a failure).
  5. If `!prev`, put the audio at `takes/<hex>.<ext>` with `httpMetadata.contentType = t.audio.type || "audio/webm"`. (Audio before JSON, so a JSON's presence means its audio exists.)
  6. Put the record (below) at `takes/<hex>.json`, contentType `application/json`.
- Record fields, exactly: `v` (1), `saved_at` (ISO), `audio_file`, `audio_sha256`, `audio_bytes`, `audio_type`, `rec_ms` (finite positive number or null), `route`, `ok`, `status`, `primary` (`plan.primary`), `provider` (ok: `body.stt_provider || plan.primary`; else null), `fallback` (`Boolean(body.stt_fallback)`), `fallback_reason` (`body.stt_fallback || null`), `model` (`STT_MODELS[provider] || null`), `text` (ok: `String(body.text || "")`; else null), `answer` (ok: the parsed body without its `stt_provider`, `stt_fallback`, `stt_note` keys; else null), `error` (failed: `upstreamMessage(out.status, out.body)`; else null), `first_error` (`prev ? (prev.first_error || (prev.ok ? null : prev.error)) : null`), `keyterms` (`sanitizeKeyterms(JSON.parse(get("keyterms_json")||"[]"), { maxChars: 49, maxWords: 5, maxTerms: 1000 })`, `[]` on a parse failure), `diarize` (`get("diarize") === "true"`), `noise_suppression` / `echo_cancel` (`"true"`→true, `"false"`→false, else null), `mic_gain` (finite number or null), `surface` (`"phone"`/`"desktop"`, else null).
- `archiveInBackground(ctx, env, t)`: as in Interfaces; attaches a no-op `.catch` in the fire-and-forget case.
- In `handleTranscribeBatch`, between `const out = await sttRace(...)` and `return sttResponse(...)`: `if (shouldArchive(env, sharedKey, get)) archiveInBackground(ctx, env, { audio: file, route: "batch", plan, out, get, recMs: incoming.get("rec_ms") });`

- [ ] **Step 5: Add the binding to `wrangler.toml`**

After the D1 block, with a comment in the D1 block's style (what is stored, PHI, kept until deleted, the off switch, how to read it):

```toml
[[r2_buckets]]
binding = "TAKES"
bucket_name = "eleven-takes"
```

- [ ] **Step 6: Run the tests**

Run: `node --check worker.js && node tests/flow.test.mjs 2>&1 | tail -3`
Expected: `ALL SCENARIOS PASSED`.

- [ ] **Step 7: Document**

- `CLAUDE.md`, "What this is": one bullet "**Saved takes → R2** (2026-12-01)" — what is saved, the key scheme, shared mode only, the off switch (Task 3), kept until deleted, PHI, how to list (`npx -y wrangler@4 r2 object get eleven-takes/takes/<file> --remote`) and bulk download (rclone with an R2 API token, `rclone copy r2:eleven-takes/takes ./takes`).
- `CLAUDE.md`, Hard invariants: "**Saving a take can never slow, change or fail it**" — waitUntil after the response, try/caught, keyed by fingerprint (a failure never replaces a success), never secrets, never a BYO key, never with `save_take=0`.
- `CLAUDE.md`, Deployment: the `TAKES` R2 binding and that the bucket must exist before a deploy.
- `CLAUDE.md`, Validation: add scenario 64 to the numbered list and its summary; update the check count.
- `README.md`: a short "Saved recordings" section with the rclone setup (create an R2 API token in the dashboard, `rclone config` an S3 remote with provider Cloudflare) and the copy command; a Roadmap line for the replay script (non-goal now).

- [ ] **Step 8: Commit**

```bash
git add worker.js wrangler.toml tests/flow.test.mjs CLAUDE.md README.md
git commit -m "Save every take's audio and raw transcript to R2 (batch route)"
```

---

### Task 2: Worker saves streamed-route takes

**Files:**
- Modify: `worker.js` (`handleTranscribeStream`, ~lines 650 and 745)
- Test: `tests/flow.test.mjs` (scenario 64, continued)

**Interfaces:**
- Consumes: `shouldArchive`, `archiveInBackground` from Task 1.

- [ ] **Step 1: Write the failing tests**

Drive `/api/transcribe-stream` the way scenario 50 does (frames `O`, `A`×n, `E`), with `ctx` and an env holding `TAKES` and no backup key. Options carry scenario 50's fields plus `save_take`, `rec_ms` in the end frame.
- **64p** three audio chunks, ElevenLabs answers → `takes/<sha of the concatenated chunks>.webm` exists byte-exact; JSON `route==='stream'`, `audio_type==='audio/webm;codecs=opus'` (the stream's `mime`), `rec_ms` from the end frame, `ok===true`.
- **64q** options with `save_take: '0'` → nothing saved.
- **64r** an integrity mismatch (end frame bytes off by one) → 400 as before, nothing saved.

- [ ] **Step 2: Run to verify they fail**

Run: `node tests/flow.test.mjs 2>&1 | grep -E "s64[pqr]"`
Expected: 64p FAIL.

- [ ] **Step 3: Implement**

In `handleTranscribeStream`: `const archiving = shouldArchive(env, sharedKey, get);` and keep the chunk copy when `plan.backup || archiving` (the `kept` array; `startBackup` still only when `plan.backup`). After `sttRace`, before `return sttResponse(...)`: `if (archiving) archiveInBackground(ctx, env, { audio: new Blob(kept, { type: mime }), route: "stream", plan, out, get, recMs: end.rec_ms });`. Update the comment above `kept` to say why it is kept.

- [ ] **Step 4: Run the tests**

Run: `node tests/flow.test.mjs 2>&1 | tail -3`
Expected: `ALL SCENARIOS PASSED`.

- [ ] **Step 5: Commit**

```bash
git add worker.js tests/flow.test.mjs
git commit -m "Save streamed takes too"
```

---

### Task 3: Client off switch and capture fields

**Files:**
- Modify: `worker.js` client: Diagnostics HTML (~line 2278), element refs (~2498), `saveSettingsNow` (~3468), `loadSettings` (~3552), the change-listener list (~10051), `sttClientFields` (~4711)
- Modify: `CLAUDE.md`
- Test: `tests/flow.test.mjs` (scenario 64, client part)

**Interfaces:**
- Produces the fields Task 1 reads: `save_take` (`"1"`/`"0"`), `noise_suppression` / `echo_cancel` (`"true"`/`"false"`), `mic_gain` (the slider's value string), `surface` (`"phone"` when `bigButtonActive()`, else `"desktop"`).

- [ ] **Step 1: Write the failing tests**

Build a DOM with scenario 56's `mk56` pattern (shared `store`, a `fetch` mock recording each upload's `FormData`).
- **64s** `#saveTakes` exists, is checked by default; its label text includes "Save my dictations to the cloud for analysis".
- **64t** a take's upload carries `save_take==='1'`, `noise_suppression==='true'`, `echo_cancel==='true'`, `mic_gain==='1'`, `surface==='desktop'`.
- **64u** uncheck it (dispatch `change`): the next take carries `save_take==='0'`; the saved settings have `saveTakes === false`; a new DOM from the same `store` has the box unchecked and its take carries `save_take==='0'`.

- [ ] **Step 2: Run to verify they fail**

Run: `node tests/flow.test.mjs 2>&1 | grep -E "s64[stu]"`
Expected: FAIL (`#saveTakes` missing).

- [ ] **Step 3: Implement**

- Diagnostics, first row above "Upload while you dictate", exact copy:
  `<label class="checkbox"><input type="checkbox" id="saveTakes" checked /><span>Save my dictations to the cloud for analysis<small class="hint">On by default. The recording and the service's raw text, kept on the server (access code only).</small></span></label>`
- `const saveTakesEl = document.getElementById("saveTakes");`
- `saveSettingsNow`: `saveTakes: saveTakesEl ? saveTakesEl.checked : true,` with a comment: per-device; off on a device someone else dictates on.
- `loadSettings`: `if (typeof s.saveTakes === "boolean" && saveTakesEl) saveTakesEl.checked = s.saveTakes;`
- Add `saveTakesEl` to the change-listener list.
- `sttClientFields`: append the five fields from Interfaces, with a comment that the Worker uses them only for the saved take and never sends them to a service.

- [ ] **Step 4: Run the full validation**

Run (all three must succeed):
```bash
node --check worker.js
node --input-type=module -e "import { writeFileSync } from 'fs'; const m = await import('./worker.js'); const r = await m.default.fetch(new Request('https://x/'), {}); const h = await r.text(); writeFileSync('/tmp/served.js', h.slice(h.indexOf('<script>')+8, h.indexOf('</'+'script>')));" && node --check /tmp/served.js
node tests/flow.test.mjs 2>&1 | tail -3
```
Expected: no syntax errors; `ALL SCENARIOS PASSED`.

- [ ] **Step 5: Document**

`CLAUDE.md`: the `saveTakes` field in the Constraints & style settings list (additive, per-device); the Diagnostics contents under the compactness contract; the scenario 64 summary includes the client checks.

- [ ] **Step 6: Commit**

```bash
git add worker.js tests/flow.test.mjs CLAUDE.md
git commit -m "Diagnostics off switch for saved takes; send the capture settings"
```

---

## Known limits (not tasks)

- A retried or rescued take records the device's settings and keyterms at the time of the retry, not of the recording (the same as what the retry sends to the service).
- Two copies of one recording finishing at the same moment can race on the JSON; the loser's `first_error` may be lost. Harmless for the dataset.

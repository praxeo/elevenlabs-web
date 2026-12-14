// Session-flow simulation for the embedded client app.
//
// Run from the repo root:
//   npm install --no-save jsdom jsqr fake-indexeddb
//   node tests/flow.test.mjs
// (install all three in ONE command — npm --no-save prunes other --no-save pkgs)
//
// Renders the page through the real Worker fetch handler, boots it in jsdom
// with mocked WebSocket / fetch / audio graph / clipboard, and drives:
//   1. happy path: buffer-while-connecting, tail streaming, commit, await-final
//   2. unexpected mid-dictation disconnect (must fail loudly, keep partial text)
//   3. dead-mic flatline alarm + empty-session sentinel
//   4. append mode appends consecutive recordings (no time window)
//   5. connect timeout fails loudly with sentinel
//   6. PTT pressed during finalization queues a new session
//   7. configurable hotkey: tap toggles, hold is push-to-talk
//   8. engine selector: per-mode controls + persistence
//   9. batch engine happy path (no socket; upload -> clipboard)
//  10. batch upload failure -> sentinel, loud status
//  11. PTT queued during a slow batch upload
//  12. hybrid happy path: live feedback, refined text on the clipboard
//  13. hybrid refine failure: live text delivered with a warn
//  14. hybrid recovery: WS dies mid-dictation, batch refine still delivers
//  15. hybrid append parity: previous_text on the first frame, refined splice
//  16. hybrid with zero live text: refine still delivers
//  17. click-to-append: clicking the transcript box arms a one-shot append
//  18. keyterm presets: injected lists render as checkboxes, merge into both
//      APIs (custom > checked presets > always-on), dedupe, persist
//  19. phone mic session: desktop listener mirrors transcripts + delivers
//      phone_delivery to the clipboard; phone rides the session code on its
//      WS and POSTs the final text to the room
//  20. phone link resilience: session survives phone_session_end, dropped
//      listener socket reconnects loudly, replayed deliveries dedupe by id,
//      unfocused clipboard copy retries on refocus, session_end grace window
//      falls back to live text (cancelled by the real delivery), and the
//      phone treats a zero-listener deliver ack as a loud failure
//  20q. phone-side durable delivery queue: a failed/zero-listener /deliver
//      enqueues the text (persisted + CODE-BOUND), an online/boot heal re-POSTs
//      it with the SAME id until a listener acks (then the queue clears), the
//      desktop ring-dedupe drops a stale re-POST arriving after a newer
//      delivery, Leave KEEPS the queue (rejoining the same code auto-delivers —
//      the stranded-note incident self-heals), a different-code join keeps the
//      item but never POSTs it there, and a legacy no-code item is stamped with
//      the persisted join at boot
//  34. manual "Send to desktop" (box / history rows / expanded big-peek, joined
//      + idle only) pushes existing text through the normal queue+cue path with
//      a fresh delivery_id; the queue chip surfaces undelivered notes and a tap
//      retries; everything hides when unjoined
//  35. desktop /latest poll fallback: a foreground sweep (and a timer while the
//      WS is down) lands the room's fresh deliveries through the normal handler
//      exactly once (ring-deduped); the old-worker single-delivery shape still
//      lands; ending the session stops the polls
//  36. desktop-presence pill: the joined phone polls /status — listeners>0
//      shows "Desktop ✓" (and flushes queued notes immediately), zero shows
//      "not listening" BEFORE dictating, a 404 (old worker) hides the pill,
//      Leave tears it down
//  21. SessionRoom DO contract (direct): ping/pong, listener-count ack,
//      persisted delivery RING (cap 5, oldest dropped) replayed inside the
//      retention window only, transcripts not buffered, GET /latest for native
//      pollers (back-compat delivery + additive deliveries[]), GET /status
//      (listeners + buffered cue), eviction survival via DO storage, and the
//      cleanup alarm pruning expired text from storage
//  22. phone link persistence: desktop session + phone join survive reloads
//      (resume room at boot, replay deduped by the persisted delivery id,
//      Leave/End forget the stored codes)
//  23. iOS mic resilience: screen wake lock held per dictation, muted-track
//      rebuild (iOS interruptions leave tracks "live" but muted), and the
//      visibility re-warm working without the Permissions API (iOS Safari)
//  24. QR join: desktop renders a locally-encoded QR of /?join=<code> that a
//      real decoder (jsqr) reads back; opening that URL on the phone joins,
//      persists, and cleans the address bar
//  25. big-button dictation layout: joining flips it on and Leave reverts,
//      a persisted join and the /?join= boot path land straight in it, the
//      button drives the normal session paths with hotkey tap/hold semantics
//      (slide-away via the document backstop, sub-threshold pointercancel
//      stops, multi-touch ignored, a queued press cancelled/F14'd/released-
//      after-delivery never auto-starts an unheld mic), the whole-screen
//      state mirrors status/pill transitions (zero-listener relay ack and
//      relay failures redden it — even with a queued tap pending; the
//      finalize gap renders WORKING, never a stale success; the no-speech
//      sentinel outcome reads FAILED), haptics mirror the beep patterns,
//      the peek strip expands + click-to-append works, the normal settings
//      stay reachable, the per-device override persists ("never" wins over
//      a join), and a joined phone whose local clipboard is denied (iOS: no
//      write outside a gesture) defers the outcome to the relay ack instead
//      of a false copy-FAILED — while zero-listener/relay-failure/unjoined
//      outcomes stay loud failures
// (scenario 0, asserted right after boot: legacy access-code migration shim,
//  batch default engine, append-mode off by default, latest transcript
//  restored from history, and the auth section's open/collapse behavior)
//  29. batch-only product: saved Hybrid->Batch migration, no engine selector,
//      live capture feedback shows/hides, batch text reaches the clipboard
//  30. diarization keep-primary-speaker: default-on toggle sends diarize=true on
//      the phone surface (and on a desktop that opted in), the clearly LOUDER
//      voice is kept however few words it said (a small confirmed cut is a clean
//      Done!; a long cut, or a pick loudness could not make, warns), every cut
//      keeps the unfiltered text and History / phone notes show it, a retried
//      take is delivered whole, a single speaker is a no-op, and toggling off
//      sends diarize=false + skips client filtering + persists per-device
//  25w. joined + degraded outcome: a large speaker-filter cut delivered over the
//      relay gets warnBeep + VERIFY on the delivered ack — never doneBeep
//  23p. phone corpse-mic probe (every press): a dead analyser read forces ONE
//      pre-capture rebuild and a still-dead mic fails LOUD before capture (no
//      REC, no upload, sentinel); a healthy mic exits on frame 0 (no rebuild)
//  37. fresh-graph silent capture (the VPIO wall): a FRESH getUserMedia stream
//      that delivers silence gets one rebuild then a loud pre-capture failure
//  38. idle mic-health sampler: two consecutive dead idle frames proactively
//      rebuild the retained graph (never mid-recording) + the Mic ✓/⚠ pill
//  39. transcript-coverage guard: a result whose last word ends far short of the
//      speech the gate observed (or whose decoded audio is far shorter than the
//      recording) is a degraded WARN (text still delivered + diag ring entry),
//      a full-coverage take stays a clean Done!, words without timestamps and
//      absent duration are clean no-ops, and the gate-open baseline kills the
//      held-but-silent false warn
//  40. duration-aware upload deadline: a long take's transcription outlives the
//      old flat 15 s deadline and still succeeds
//  41. journal cap honesty: a recovery capped at JOURNAL_MAX_CHUNKS says only
//      the first ~N minutes were saved; an uncapped one doesn't
//  42. session-route protection: with APP_PASSPHRASE set, /deliver, /latest,
//      /status and the WS upgrade all 401 without the access code (header
//      x-phone-auth or ?auth=), never touching the DO; failed auth from one IP
//      escalates to 429; oversized /deliver bodies 413; a no-passphrase deploy
//      stays open (BYO back-compat). Client side (shared-mode page): the WS
//      URL carries ?auth=, delivery/status/latest fetches carry the header, a
//      401'd delivery fails LOUD naming the access code and stays queued, and
//      starting/joining the link without a saved code warns immediately
//  60. a click is not a failed dictation: a take under a second with no text
//      ends quietly (sentinel still copied, "Too short", no beep), a failed
//      upload of one stays loud
//  61. a long take survives a dead connection: the server checked while
//      recording and while the upload waits (OFFLINE in the title), the same
//      recording re-sent when the server answers or an upload is stuck, an
//      early loud failure when every upload failed offline, the background
//      rescue into a NOTE after a relaunch, and the automatic cloud report
//
// Exits non-zero on any failure. Extend these scenarios whenever the session
// flow, beeps, clipboard behavior, or watchdog change.

import { JSDOM } from 'jsdom';
import jsQR from 'jsqr';
import { IDBFactory } from 'fake-indexeddb';
import { createHash } from 'crypto';
import { dirname, join } from 'path';
import { fileURLToPath, pathToFileURL } from 'url';

const here = dirname(fileURLToPath(import.meta.url));
const worker = await import(pathToFileURL(join(here, '..', 'worker.js')).href);
const res = await worker.default.fetch(new Request('https://dictation.test/'), {});
const html = await res.text();

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
let failures = 0;
function check(name, cond, extra) {
  console.log((cond ? 'PASS' : 'FAIL') + ' - ' + name + (extra !== undefined ? '  [' + extra + ']' : ''));
  if (!cond) failures++;
}

// ---- mocks ----
const sockets = [];
class MockWS {
  constructor(url) {
    this.url = url;
    this.readyState = 0; // CONNECTING
    this.sent = [];
    this.closed = false;
    sockets.push(this);
  }
  send(d) { if (this.readyState !== 1) throw new Error('not open'); this.sent.push(d); }
  close() { if (this.closed) return; this.closed = true; this.readyState = 3; if (this.onclose) this.onclose({}); }
  // test helpers
  open() { this.readyState = 1; if (this.onopen) this.onopen({}); }
  msg(obj) { if (this.onmessage) this.onmessage({ data: JSON.stringify(obj) }); }
  serverClose() { this.readyState = 3; const wasClosed = this.closed; this.closed = true; if (!wasClosed && this.onclose) this.onclose({}); }
}
MockWS.CONNECTING = 0; MockWS.OPEN = 1; MockWS.CLOSING = 2; MockWS.CLOSED = 3;

let micRms = 0.05; // pretend speech level; the gate-meter watchdog reads it

// Audio-graph wiring capture. Nodes are tagged and record what they connect
// to, so scenario 45 can prove the look-ahead delay sits in the RECORDED branch
// only and the analyser stays on the undelayed signal (the property every
// existing loud-failure guarantee depends on).
const audioWiring = { biquads: [], analysers: [], delays: [], gains: [] };
function resetAudioWiring() { audioWiring.biquads = []; audioWiring.analysers = []; audioWiring.delays = []; audioWiring.gains = []; }

class MockAudioCtx {
  constructor() { this.state = 'running'; this.currentTime = 0; this.sampleRate = 48000; this.destination = {}; }
  resume() { return Promise.resolve(); }
  close() { return Promise.resolve(); }
  createMediaStreamSource() { const n = { _kind: 'source', out: [], connect(t) { n.out.push(t); } }; return n; }
  createBiquadFilter() {
    const n = { _kind: 'biquad', type: '', frequency: { value: 0 }, Q: { value: 0 }, out: [], connect(t) { n.out.push(t); } };
    audioWiring.biquads.push(n); return n;
  }
  createAnalyser() {
    const n = {
      _kind: 'analyser', fftSize: 1024, out: [],
      connect(t) { n.out.push(t); },
      getFloatTimeDomainData(buf) { buf.fill(micRms); },
    };
    audioWiring.analysers.push(n); return n;
  }
  createDelay(max) {
    const n = { _kind: 'delay', maxDelay: max, delayTime: { value: 0 }, out: [], connect(t) { n.out.push(t); } };
    audioWiring.delays.push(n); return n;
  }
  createGain() {
    const n = { _kind: 'gain', gain: { value: 0, setTargetAtTime() {} }, out: [], connect(t) { n.out.push(t); } };
    audioWiring.gains.push(n); return n;
  }
  createMediaStreamDestination() { return { _kind: 'dest', stream: { tag: 'dest' }, connect() {} }; }
  createOscillator() { return { frequency: { value: 0 }, connect() {}, start() {}, stop() {} }; }
}

const micTrack = { readyState: 'live', muted: false, listeners: {}, addEventListener(ev, fn) { this.listeners[ev] = fn; }, stop() { this.readyState = 'ended'; } };
const mockStream = { getAudioTracks: () => [micTrack], getTracks: () => [micTrack] };

let clipboard = '';
let gumCalls = 0;        // getUserMedia acquisitions (mic re-engagement paths)
let lastGumConstraints = null; // the constraints object of the most recent getUserMedia
let wakeLockCalls = 0;   // wake lock acquisitions
let activeWakeLock = null;

// Queue-driven fetch mock for the batch upload path. Each entry:
// { delayMs?, status, body }. An empty queue answers 500 so an unexpected
// upload fails the scenario loudly instead of hanging.
const fetchQueue = [];
const fetchCalls = [];
let pingMode = 'up';
let pingCalls = 0;
const mainCtxInstances = []; // only the MAIN DOM's AudioContexts (the app's live one is last)

const dom = new JSDOM(html, {
  runScripts: 'dangerously',
  url: 'https://dictation.test/',
  beforeParse(window) {
    window.AudioContext = class extends MockAudioCtx { constructor() { super(); mainCtxInstances.push(this); } };
    window.WebSocket = MockWS;
    window.MediaRecorder = class {
      constructor(stream, opts) { this.state = 'inactive'; this.stream = stream; this.opts = opts; }
      static isTypeSupported() { return false; }
      start() { this.state = 'recording'; }
      stop() {
        if (this.state === 'inactive') return;
        this.state = 'inactive';
        // Deliver a plausible recording so size gates and the preview path run.
        if (this.ondataavailable) {
          this.ondataavailable({ data: new window.Blob([new Uint8Array(2048)], { type: 'audio/webm' }) });
        }
        if (this.onstop) this.onstop();
      }
    };
    window.URL.createObjectURL = () => 'blob:mock';
    window.URL.revokeObjectURL = () => {};
    window.fetch = (url, opts) => {
      // The reachability check (/api/ping, 2026-11-22) never touches the
      // upload queue: pingMode 'up' answers at once, 'down' fails like a dead
      // network, 'hang' never answers (only the caller's abort ends it).
      if (String(url).includes('/api/ping')) {
        pingCalls++;
        if (pingMode === 'down') return Promise.reject(new TypeError('Failed to fetch'));
        if (pingMode === 'hang') return new Promise((resolve, reject) => {
          if (opts && opts.signal) opts.signal.addEventListener('abort', () => { const e = new Error('aborted'); e.name = 'AbortError'; reject(e); });
        });
        return Promise.resolve({ ok: true, status: 204, headers: { get: () => null }, text: () => Promise.resolve('') });
      }
      fetchCalls.push({ url: String(url), opts: opts || {}, form: opts && opts.body });
      const next = fetchQueue.shift() || { status: 500, body: { error: 'unexpected fetch (queue empty)' } };
      return new Promise((resolve, reject) => {
        const t = setTimeout(() => {
          resolve({
            ok: next.status >= 200 && next.status < 300,
            status: next.status,
            // Server-Timing carries the Worker's own stage split; the client
            // folds it into the timing ring (scenario 43).
            headers: { get: (k) => (next.headers ? (next.headers[String(k).toLowerCase()] || null) : null) },
            text: () => Promise.resolve(JSON.stringify(next.body)),
          });
        }, next.delayMs || 5);
        if (opts && opts.signal) {
          opts.signal.addEventListener('abort', () => {
            clearTimeout(t);
            const err = new Error('aborted');
            err.name = 'AbortError';
            reject(err);
          });
        }
      });
    };
    Object.defineProperty(window.navigator, 'mediaDevices', {
      // A fresh getUserMedia always yields a LIVE track (the real API does), so a
      // re-acquisition after releaseAudio (e.g. the big-button corpse-mic guard)
      // revives the singleton track instead of handing back a stale "ended" one.
      // The constraints are captured so a rebuild's echoCancellation/autoGainControl
      // can be asserted (scenario 31m).
      value: { getUserMedia: (c) => { gumCalls++; lastGumConstraints = c; micTrack.readyState = 'live'; return Promise.resolve(mockStream); }, addEventListener() {} },
      configurable: true,
    });
    Object.defineProperty(window.navigator, 'wakeLock', {
      value: { request: () => { wakeLockCalls++; activeWakeLock = { release() { activeWakeLock = null; return Promise.resolve(); } }; return Promise.resolve(activeWakeLock); } },
      configurable: true,
    });
    Object.defineProperty(window.navigator, 'permissions', {
      value: { query: () => Promise.resolve({ state: 'granted' }) }, // warm mic on load
      configurable: true,
    });
    Object.defineProperty(window.navigator, 'clipboard', {
      value: { writeText(t) { clipboard = t; return Promise.resolve(); } },
      configurable: true,
    });
    Object.defineProperty(window, 'isSecureContext', { value: true, configurable: true });
    // Scenario 0 seed: a pre-merge batch-app user with a remembered access
    // code under the legacy key. The page must surface it as the passphrase.
    window.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ saveApiKey: true }));
    window.localStorage.setItem('scribe_v2_access_code_v9', 'legacy-code');
    // Scenario 0 seed: a saved transcript — the boot must restore it into the
    // latest-transcript box (most recent note visible after a reload).
    window.localStorage.setItem('scribe_v2_transcripts_v9', JSON.stringify([
      { text: 'Restored note. ', createdAt: new Date().toISOString(), engine: 'batch' },
    ]));
    window.addEventListener('error', (e) => { console.log('PAGE ERROR:', e.message); failures++; });
  },
});

const w = dom.window;
const doc = w.document;
const status = () => doc.getElementById('status').textContent.trim();
const statusCls = () => doc.getElementById('status').className;
// The newest note on the desktop notes list (2026-11-22: the list replaced the box).
const newestNoteText = (d) => { const t = d.querySelector('#deskNotes .bnote-text'); return t ? t.textContent : ''; };
const latest = () => newestNoteText(doc);

await sleep(200);

// ===== Scenario 0: boot state — migration shim + defaults + restore =====
console.log('--- scenario 0: boot migration + defaults + restore ---');
check('legacy access code surfaced as passphrase', doc.getElementById('passphrase').value === 'legacy-code', JSON.stringify(doc.getElementById('passphrase').value));
check('append mode unchecked by default', !doc.getElementById('appendMode').checked);
check('legacy clean-up options removed from the DOM (now permanently on)',
  !doc.getElementById('noVerbatim') && !doc.getElementById('stripNewlines') && !doc.getElementById('stripEllipses') && !doc.getElementById('trailingSpace'),
  [doc.getElementById('noVerbatim'), doc.getElementById('stripNewlines'), doc.getElementById('stripEllipses'), doc.getElementById('trailingSpace')].map(Boolean).join(','));
check('the newest note is listed on boot', latest().includes('Restored note.'), latest());
check('auth section open while credentials are missing', doc.getElementById('authSection').open === true);
check('auth summary prompts for the key', doc.getElementById('authSummary').textContent.includes('paste your ElevenLabs API key'), doc.getElementById('authSummary').textContent);

doc.getElementById('apiKey').value = 'test-key';
doc.getElementById('sonioxKey').value = 'test-skey';
doc.getElementById('apiKey').dispatchEvent(new w.Event('change', { bubbles: true }));
check('auth section collapses once a key is entered', doc.getElementById('authSection').open === false);
check('auth summary shows the key is set', doc.getElementById('authSummary').textContent.includes('✓'), doc.getElementById('authSummary').textContent);

// Turn append mode on for the append scenario (scenario 4); scenario 17
// covers the append-off default.
doc.getElementById('appendMode').click();
check('append mode toggled on for the append scenario', doc.getElementById('appendMode').checked);

// ===== Scenario 3 (batch): dead mic flatline alarm =====
// The mic watchdog runs in batch mode too (no WS dependency): a flatline signal
// fires the alarm, and a no-text finalize copies the sentinel.
console.log('--- scenario 3: batch dead mic alarm ---');
micRms = 0.0; // flatline
doc.getElementById('recordBtn').click();
await sleep(2900); // > 2.5s flatline detection
check('mic alarm fired in batch mode', status().includes('MIC NOT CAPTURING'), status());
check('mic pill FAIL', doc.getElementById('micPill').textContent === 'MIC FAIL');
// A flatline recording still uploads; the empty transcript + the fired mic alarm
// drive the no-speech sentinel path.
fetchQueue.push({ status: 200, body: { text: '' } });
doc.getElementById('recordBtn').click(); // stop -> upload empty -> sentinel
await sleep(300);
check('dead-mic finalize -> sentinel', clipboard === '##DICTATION_FAILED##', JSON.stringify(clipboard));
check('no-speech status mentions mic', status().includes('microphone never produced a signal'), status());
micRms = 0.05;

// ===== Scenario 3b (batch): LOW MIC LEVEL fails LOUD (not silently) =====
// A real-but-quiet voice whose peak sits in the dead-band ABOVE the flatline
// floor (0.0008) but BELOW the gate (0.030) records near-empty WITHOUT tripping
// the dead-mic alarm. Pass 1 reclassifies that empty outcome as a specific
// "VERY LOW MIC LEVEL" failure (still sentinel + fail beep, exactly one
// delivery) so low gain can never masquerade as a silent capture bug. Strictly
// disjoint from the flatline alarm (which owns maxRmsSeen < FLATLINE_RMS).
console.log('--- scenario 3b: low-mic-level loud failure ---');
micRms = 0.015; // dead-band: > FLATLINE_RMS 0.0008, < gateOpen 0.030
doc.getElementById('recordBtn').click();
// Over QUIET_TAP_MS (1 s): a take this long is a dictation, so its empty
// outcome is named and loud (a shorter one is a quiet click — scenario 60).
await sleep(1200); // let the gate-meter loop record the dead-band peak (no flatline: peak > 0.0008)
check('s3b: no flatline alarm fires in the dead-band', !status().includes('MIC NOT CAPTURING'), status());
clipboard = ''; // isolate this take's clipboard outcome from scenario 3's sentinel
fetchQueue.push({ status: 200, body: { text: '' } });
doc.getElementById('recordBtn').click(); // stop -> upload empty -> low-level classification
await sleep(300);
check('s3b: low level fails LOUD naming the cause + lever', status().includes('VERY LOW MIC LEVEL'), status());
check('s3b: low level still copies the sentinel', clipboard === '##DICTATION_FAILED##', JSON.stringify(clipboard));
check('s3b: not misreported as a dead mic', !status().includes('microphone never produced a signal'), status());
micRms = 0.05;

// ===== Scenario 3c (batch): a TRUE-ZERO capture fails as "MIC PRODUCED NO SIGNAL" =====
// A dead / iOS-corpse mic delivers literal silence (peak 0). On a HELD take the
// 2.5s watchdog names it; on a SHORT press it slips past the watchdog and used to
// read as the mild generic "No speech detected" — blaming the clinician for not
// speaking. It now fails LOUD naming the mic (peak < FLATLINE_RMS), distinct from
// the dead-band "VERY LOW MIC LEVEL" (peak in [FLATLINE_RMS, gateOpen)).
console.log('--- scenario 3c: true-zero capture loud failure ---');
micRms = 0.0; // true zero — the mic delivers nothing
doc.getElementById('recordBtn').click();
await sleep(1200); // under the 2.5s flatline watchdog (so it must classify at finalize), but over QUIET_TAP_MS
check('s3c: no flatline alarm on a short zero take', !status().includes('MIC NOT CAPTURING'), status());
clipboard = ''; // isolate this take's clipboard outcome
fetchQueue.push({ status: 200, body: { text: '' } });
doc.getElementById('recordBtn').click(); // stop -> upload empty -> zero-capture classification
await sleep(300);
check('s3c: a true-zero capture fails LOUD naming the mic', status().includes('MIC PRODUCED NO SIGNAL'), status());
check('s3c: true-zero capture copies the sentinel', clipboard === '##DICTATION_FAILED##', JSON.stringify(clipboard));
check('s3c: not blamed on the clinician ("no speech")', !status().includes('No speech detected'), status());
micRms = 0.05;

// ===== Scenario 60: a click is not a failed dictation (2026-11-22) =====
// The owner: "If I just click the button, I don't need to see a message that
// dictation failed after a half second click." A take under QUIET_TAP_MS (1 s)
// that produced no text ends quietly: the sentinel is still copied (nothing
// stale can be pasted), but the status is neutral, there is no fail beep, and
// the window title says "Too short" so the AutoHotkey bar shows a grey line
// instead of FAILED. A short take whose upload FAILED stays loud, and a take
// over a second keeps the named loud failures (scenarios 3b/3c).
console.log('--- scenario 60: a short take that heard nothing ends quietly ---');
{
  const vibes60 = [];
  w.navigator.vibrate = (p) => { vibes60.push(JSON.stringify(p)); return true; };
  const failBeep60 = () => vibes60.includes('[220,90,220]');
  const ring60 = () => { try { return JSON.parse(w.localStorage.getItem('scribe_v2_timing_v9') || '[]'); } catch (e) { return []; } };

  // 60a: a half-second click on a desktop mic that delivered silence.
  micRms = 0.0;
  clipboard = '';
  const uploads60 = fetchCalls.length;
  doc.getElementById('recordBtn').click();
  await sleep(450);
  doc.getElementById('recordBtn').click();
  await sleep(300);
  check('s60a: the clipboard still gets the sentinel (nothing stale can be pasted)', clipboard === '##DICTATION_FAILED##', JSON.stringify(clipboard));
  check('s60a: a click that held only silence uploads nothing', fetchCalls.length === uploads60, fetchCalls.length - uploads60);
  check('s60a: the status says "Too short", not a failure', /Too short/.test(status()) && !/FAILED|LOW MIC|NO SIGNAL/.test(status()) && !statusCls().includes('err'), status() + ' / ' + statusCls());
  check('s60a: no fail beep', !failBeep60(), vibes60.join(' '));
  check('s60a: the window title says "Too short" (the AutoHotkey bar reads it)', doc.title.includes('Too short'), doc.title);
  check('s60a: the window is not painted as a failure', doc.body.getAttribute('data-state') === 'idle', doc.body.getAttribute('data-state'));
  const r60 = ring60()[0] || {};
  check('s60a: the timing log keeps it as a tap, not a failed take', r60.outcome === 'tap' && !r60.errKind, JSON.stringify(r60).slice(0, 120));

  // 60a2: the room's level (below the speech light) IS sent: a quiet word can
  // sit below the light and still be a word. No words back: quiet.
  micRms = 0.004;
  fetchQueue.push({ status: 200, body: { text: '' } });
  doc.getElementById('recordBtn').click();
  await sleep(450);
  doc.getElementById('recordBtn').click();
  await sleep(300);
  check('s60a2: a short take at the room\'s level is still sent (a quiet word may be in it)', fetchCalls.length === uploads60 + 1, fetchCalls.length - uploads60);
  check('s60a2: ...and with no words back it ends quietly', /Too short/.test(status()) && !statusCls().includes('err') && !failBeep60(), status());

  // 60b: a short take that DID hear speech, but no words came back: sent once, still quiet.
  micRms = 0.05;
  fetchQueue.push({ status: 200, body: { text: '' } });
  doc.getElementById('recordBtn').click();
  await sleep(450);
  doc.getElementById('recordBtn').click();
  await sleep(300);
  check('s60b: a short take that heard speech is still sent', fetchCalls.length === uploads60 + 2, fetchCalls.length - uploads60);
  check('s60b: ...and with no words back it ends quietly too', /Too short/.test(status()) && !statusCls().includes('err') && !failBeep60(), status());
  check('s60b: ...the sentinel is copied', clipboard === '##DICTATION_FAILED##', JSON.stringify(clipboard));

  // 60c: a short take whose upload FAILED is a real failure: loud as ever.
  fetchQueue.push({ status: 500, body: { error: 'service exploded' } });
  doc.getElementById('recordBtn').click();
  await sleep(450);
  doc.getElementById('recordBtn').click();
  await sleep(400);
  check('s60c: a short take whose upload failed is LOUD', statusCls().includes('err') && /FAILED/.test(status()), status());
  check('s60c: ...with the fail beep', failBeep60(), vibes60.join(' '));
  check('s60c: ...and FAILED in the title', doc.title.includes('FAILED') && !doc.title.includes('Too short'), doc.title);

  // 60d (2026-12-06): the capture tail is 150 ms, so a 0.9 s click RECORDS
  // just over a second. It is still a click: the recording is judged without
  // the tail, and the press (under a second) decides.
  fetchQueue.push({ status: 200, body: { text: '' } });
  doc.getElementById('recordBtn').click();
  await sleep(900);
  doc.getElementById('recordBtn').click();
  await sleep(600);
  check('s60d: a 0.9 s click (recording just over a second with the 150 ms tail) still ends quietly',
    /Too short/.test(status()) && !statusCls().includes('err'), status() + ' / ' + statusCls());
  delete w.navigator.vibrate;
  micRms = 0.05;
}

// ===== Scenario 4 (batch): append mode appends consecutive recordings =====
// No time window anymore: with append mode on, the second dictation always
// extends the first regardless of how much time passed between them.
console.log('--- scenario 4: batch append mode (no time window) ---');
fetchQueue.push({ status: 200, body: { text: 'First note.' } });
doc.getElementById('recordBtn').click();
await sleep(80);
doc.getElementById('recordBtn').click();
await sleep(300);
check('first note saved', latest().includes('First note.'), latest());
await sleep(1300); // a long pause must NOT change the outcome (no window)
fetchQueue.push({ status: 200, body: { text: 'Second note.' } });
doc.getElementById('recordBtn').click();
await sleep(80);
doc.getElementById('recordBtn').click();
await sleep(300);
check('append mode keeps both notes after a long pause', latest().includes('First note.') && latest().includes('Second note.'), latest());
check('append mode adds to the newest note in place (no second note)', JSON.parse(w.localStorage.getItem('scribe_v2_transcripts_v9') || '[]').filter((it) => /First note\./.test(it.text)).length === 1, w.localStorage.getItem('scribe_v2_transcripts_v9'));
doc.getElementById('appendMode').click(); // back to default (off) for the remaining scenarios

// ===== Scenario 7 (batch): configurable hotkey (default Ctrl+Space) + F13/F14 =====
console.log('--- scenario 7: batch hotkey tap + hold ---');
check('idle before hotkey tests', doc.getElementById('recordBtn').textContent.includes('Start'));
const kd = (init) => doc.dispatchEvent(new w.KeyboardEvent('keydown', init));
const ku = (init) => doc.dispatchEvent(new w.KeyboardEvent('keyup', init));

// tap = toggle on
kd({ code: 'Space', ctrlKey: true });
await sleep(80);
ku({ code: 'Space', ctrlKey: true }); // released quickly -> tap
await sleep(80);
check('hotkey tap started recording', doc.getElementById('recordBtn').textContent.includes('Stop'));
fetchQueue.push({ status: 200, body: { text: 'Hotkey tap note.' } });
// tap again = toggle off
kd({ code: 'Space', ctrlKey: true });
ku({ code: 'Space', ctrlKey: true });
await sleep(300);
check('hotkey tap-off saved + copied', clipboard.includes('Hotkey tap note.'), JSON.stringify(clipboard));

// hold = push-to-talk
kd({ code: 'Space', ctrlKey: true });
await sleep(600); // > HOTKEY_TAP_MS
check('hotkey hold started recording', doc.getElementById('recordBtn').textContent.includes('Stop'));
fetchQueue.push({ status: 200, body: { text: 'Hotkey held note.' } });
ku({ code: 'Space', ctrlKey: true }); // release after holding -> stop
await sleep(300);
check('hotkey hold note saved + copied', clipboard.includes('Hotkey held note.'), JSON.stringify(clipboard));
check('plain Space does nothing', (() => { kd({ code: 'Space' }); return doc.getElementById('recordBtn').textContent.includes('Start'); })());

// F13/F14 contract: F13 keydown starts, F14 keydown stops.
fetchQueue.push({ status: 200, body: { text: 'F13 note.' } });
doc.dispatchEvent(new w.KeyboardEvent('keydown', { code: 'F13' }));
await sleep(80);
check('F13 keydown starts recording', doc.getElementById('recordBtn').textContent.includes('Stop'));
doc.dispatchEvent(new w.KeyboardEvent('keydown', { code: 'F14' }));
await sleep(300);
check('F14 keydown stops + delivers', clipboard.includes('F13 note.'), JSON.stringify(clipboard));

// ===== Scenario 9: batch engine happy path =====
console.log('--- scenario 9: batch happy path ---');
const sCountBatch = sockets.length;
const fCountBatch = fetchCalls.length;
fetchQueue.push({ status: 200, body: { text: 'Batch note dictated.' } });
doc.getElementById('recordBtn').click();
await sleep(120);
check('batch recording started', doc.getElementById('recordBtn').textContent.includes('Stop'));
check('batch status says recording and that stopping transcribes (works for tap and hold)', status().includes('Recording') && status().includes('transcribed'), status());
doc.getElementById('recordBtn').click(); // stop -> recorder flush -> upload
await sleep(300);
check('no WebSocket opened in batch mode', sockets.length === sCountBatch, sockets.length - sCountBatch);
check('exactly one upload', fetchCalls.length === fCountBatch + 1, fetchCalls.length - fCountBatch);
const upload = fetchCalls[fetchCalls.length - 1];
check('upload went to /api/transcribe via POST', upload.url.includes('/api/transcribe') && upload.opts.method === 'POST');
check('upload form carries api key + keyterms + tag_audio_events + file',
  upload.form && upload.form.get('api_key') === 'test-key' &&
  typeof upload.form.get('keyterms_json') === 'string' &&
  upload.form.get('tag_audio_events') === 'false' &&
  upload.form.get('file') !== null);
check('no_verbatim is always sent true (the filler-words toggle was removed)', upload.form.get('no_verbatim') === 'true', upload.form.get('no_verbatim'));
check('batch text displayed', latest().includes('Batch note dictated.'), latest());
check('batch text on clipboard', clipboard.includes('Batch note dictated.'), JSON.stringify(clipboard));
check('batch success status', status().includes('Done!'), status());
const hist9 = JSON.parse(w.localStorage.getItem('scribe_v2_transcripts_v9'));
check('history entry tagged engine batch', hist9[0] && hist9[0].engine === 'batch', hist9[0] && hist9[0].engine);
check('record button reset after batch', doc.getElementById('recordBtn').textContent.includes('Start'));
// The link pill is gone (2026-11-21); the derived window state carries it.
check('window state reads ok after batch', doc.body.getAttribute('data-state') === 'ok', doc.body.getAttribute('data-state'));
check('the pared page has no link/gate pills or level meter', !doc.getElementById('linkPill') && !doc.getElementById('gateState') && !doc.getElementById('meterBar'));

// ===== Scenario 10: batch upload failure -> sentinel =====
console.log('--- scenario 10: batch upload failure ---');
fetchQueue.push({ status: 500, body: { error: 'service exploded' } });
doc.getElementById('recordBtn').click();
await sleep(120);
doc.getElementById('recordBtn').click();
await sleep(300);
check('upload failure -> sentinel on clipboard', clipboard === '##DICTATION_FAILED##', JSON.stringify(clipboard));
check('upload failure -> loud err status', statusCls().includes('err') && status().includes('FAILED'), status());
check('upload failure surfaces the server error', status().includes('service exploded'), status());
check('window state reads fail after a failed upload', doc.body.getAttribute('data-state') === 'fail', doc.body.getAttribute('data-state'));
check('record button reset after failure', doc.getElementById('recordBtn').textContent.includes('Start'));

// ===== Scenario 11: PTT queued during a slow batch upload =====
console.log('--- scenario 11: batch queued PTT ---');
fetchQueue.push({ delayMs: 800, status: 200, body: { text: 'Slow upload note.' } });
doc.getElementById('recordBtn').click();
await sleep(120);
doc.getElementById('recordBtn').click(); // stop -> capture tail drains, then the slow upload starts
// Wait past the capture tail (the 150 ms release tail, s45) before asserting
// the upload is in flight.
await sleep(340);
doc.dispatchEvent(new w.KeyboardEvent('keydown', { code: 'F13' })); // PTT during upload
check('still uploading when PTT queued', doc.body.getAttribute('data-state') === 'busy', doc.body.getAttribute('data-state'));
await sleep(1100); // upload resolves, queued session starts (~60ms later)
check('slow upload delivered', clipboard.includes('Slow upload note.'), JSON.stringify(clipboard));
check('queued PTT started the next batch session', doc.getElementById('recordBtn').textContent.includes('Stop'));
fetchQueue.push({ status: 200, body: { text: 'Second.' } });
doc.getElementById('recordBtn').click(); // wrap up the queued session
await sleep(300);
check('queued session delivered too', clipboard.includes('Second.'), JSON.stringify(clipboard));

// ===== Scenario 17: "Add to this" on any note (2026-11-22) =====
// The desktop has the phone's notes list: every dictation is a card, and
// "➕ Add to this" (one-shot) makes the next take add onto THAT note in place —
// the newest or any older one — and copies the whole note. Focusing a card's
// text only edits it (it never arms anything).
console.log('--- scenario 17: add to any note ---');
{
  const cards = () => [...doc.querySelectorAll('#deskNotes .bnote')];
  const hist17 = () => JSON.parse(w.localStorage.getItem('scribe_v2_transcripts_v9') || '[]');
  check('append mode off (the shipped default)', !doc.getElementById('appendMode').checked);
  check('the old box, its buttons and the slot are gone', !doc.getElementById('latest') && !doc.getElementById('appendToggleBtn') && !doc.getElementById('copyBtn') && !doc.getElementById('freshBtn') && !doc.getElementById('lastDictation'));
  fetchQueue.push({ status: 200, body: { text: 'Alpha.' } });
  doc.getElementById('recordBtn').click(); await sleep(120);
  doc.getElementById('recordBtn').click(); await sleep(300);
  check('a take is a new note at the top', latest().includes('Alpha.') && clipboard.includes('Alpha.'), latest());
  check('chip hidden with nothing armed', doc.getElementById('appendChip').style.display === 'none');

  cards()[0].querySelector('.bnote-add').click();
  check('"Add to this" arms the note and says so', cards()[0].classList.contains('target') && cards()[0].querySelector('.bnote-add').textContent.includes('Adding next take') &&
    /next take adds to the .* note/.test(doc.getElementById('appendChip').textContent), doc.getElementById('appendChip').textContent);
  cards()[0].querySelector('.bnote-add').click();
  check('a second click cancels', !cards()[0].classList.contains('target') && doc.getElementById('appendChip').style.display === 'none');
  cards()[0].querySelector('.bnote-text').dispatchEvent(new w.Event('focus', { bubbles: false }));
  check('focusing a note only edits it (never arms)', doc.getElementById('appendChip').style.display === 'none' && !cards()[0].classList.contains('target'));
  cards()[0].querySelector('.bnote-text').dispatchEvent(new w.Event('blur', { bubbles: false }));

  const n0 = hist17().length;
  cards()[0].querySelector('.bnote-add').click();
  fetchQueue.push({ status: 200, body: { text: 'Beta.' } });
  doc.getElementById('recordBtn').click(); await sleep(120);
  doc.getElementById('recordBtn').click(); await sleep(300);
  check('the take is added onto that note and the whole note is copied', clipboard.includes('Alpha.') && clipboard.includes('Beta.'), JSON.stringify(clipboard));
  check('...in place: no new note', hist17().length === n0 && latest().includes('Alpha.') && latest().includes('Beta.'), hist17().length + ' vs ' + n0 + ' | ' + latest());

  fetchQueue.push({ status: 200, body: { text: 'Gamma.' } });
  doc.getElementById('recordBtn').click(); await sleep(120);
  doc.getElementById('recordBtn').click(); await sleep(300);
  check('the arm is one-shot: the next take is a new note', clipboard.includes('Gamma.') && !clipboard.includes('Beta.') && latest() === 'Gamma. ', JSON.stringify(clipboard) + ' | ' + latest());

  // Add to an OLDER note: it grows where it is; the newest note is untouched.
  cards()[1].querySelector('.bnote-add').click();
  fetchQueue.push({ status: 200, body: { text: 'Delta.' } });
  doc.getElementById('recordBtn').click(); await sleep(120);
  doc.getElementById('recordBtn').click(); await sleep(300);
  check('a take can be added to an OLDER note', /Alpha\. Beta\. Delta\./.test(cards()[1].querySelector('.bnote-text').textContent), cards()[1].querySelector('.bnote-text').textContent);
  check('...the whole older note is copied, and the newest note is untouched', /Alpha\. Beta\. Delta\./.test(clipboard) && latest() === 'Gamma. ', JSON.stringify(clipboard) + ' | ' + latest());
}

// ===== Scenario 31: every note is editable in place =====
console.log('--- scenario 31: editing notes ---');
{
  const cards = () => [...doc.querySelectorAll('#deskNotes .bnote')];
  fetchQueue.push({ status: 200, body: { text: 'Patinet stbl.' } });
  doc.getElementById('recordBtn').click(); await sleep(120);
  doc.getElementById('recordBtn').click(); await sleep(300);
  const txt = () => cards()[0].querySelector('.bnote-text');
  check('s31: a note is editable while idle', txt().getAttribute('contenteditable') === 'true', txt().getAttribute('contenteditable'));
  txt().dispatchEvent(new w.Event('focus', { bubbles: false }));
  txt().textContent = 'Patient stable today.';
  txt().dispatchEvent(new w.Event('blur', { bubbles: false }));
  await sleep(30);
  const saved31 = JSON.parse(w.localStorage.getItem('scribe_v2_transcripts_v9') || '[]');
  check('s31: the edit is saved to the note', saved31[0] && saved31[0].text === 'Patient stable today.' && !!saved31[0].editedAt, JSON.stringify(saved31[0]));
  check('s31: the card says "edited"', cards()[0].querySelector('.bnote-time').textContent.includes('edited'), cards()[0].querySelector('.bnote-time').textContent);
  clipboard = '';
  cards()[0].querySelector('.bnote-copy').click();
  await sleep(30);
  check('s31: the note\'s Copy copies the edited text', clipboard.includes('Patient stable today.'), JSON.stringify(clipboard));
  // An emptied note is refused (delete is the way to remove one).
  txt().dispatchEvent(new w.Event('focus', { bubbles: false }));
  txt().textContent = '   ';
  txt().dispatchEvent(new w.Event('blur', { bubbles: false }));
  await sleep(30);
  check('s31: an emptied note is refused, the text kept', JSON.parse(w.localStorage.getItem('scribe_v2_transcripts_v9') || '[]')[0].text === 'Patient stable today.' && /can't be empty/.test(status()), status());

  // Adding to the edited note builds on the EDITED text, not the typo.
  cards()[0].querySelector('.bnote-add').click();
  fetchQueue.push({ status: 200, body: { text: 'Plan unchanged.' } });
  doc.getElementById('recordBtn').click(); await sleep(60);
  check('s31: notes are locked while a take runs', txt().getAttribute('contenteditable') === 'false', txt().getAttribute('contenteditable'));
  doc.getElementById('recordBtn').click(); await sleep(300);
  check('s31: adding builds on the edited text', clipboard.includes('Patient stable today.') && clipboard.includes('Plan unchanged.') && !clipboard.includes('Patinet stbl.'), JSON.stringify(clipboard));
  check('s31: notes are editable again after the take', txt().getAttribute('contenteditable') === 'true', txt().getAttribute('contenteditable'));

  // Pagination: the newest 10, then "Show N older notes". (Adding to a note
  // no longer makes an extra entry, so land a few more notes first.)
  for (const t31 of ['Extra one.', 'Extra two.', 'Extra three.']) {
    fetchQueue.push({ status: 200, body: { text: t31 } });
    doc.getElementById('recordBtn').click(); await sleep(120);
    doc.getElementById('recordBtn').click(); await sleep(300);
  }
  const total31 = JSON.parse(w.localStorage.getItem('scribe_v2_transcripts_v9') || '[]').length;
  check('s31: enough notes to exercise pagination (>10)', total31 > 10, String(total31));
  check('s31: only the newest 10 notes render by default', cards().length === 10, String(cards().length));
  const more31 = doc.getElementById('deskMoreBtn');
  check('s31: a "Show N older notes" control is present', !!more31 && more31.textContent === 'Show ' + (total31 - 10) + ' older notes', more31 ? more31.textContent : 'none');
  more31.click();
  check('s31: "Show older" reveals every note', cards().length === total31, String(cards().length));
  doc.getElementById('deskMoreBtn').click();
  check('s31: "Show fewer" collapses back to 10', cards().length === 10, String(cards().length));
}

// ===== Scenario 32: the notes list (delete, delete all) =====
console.log('--- scenario 32: the notes list ---');
{
  const cards = () => [...doc.querySelectorAll('#deskNotes .bnote')];
  const hist32 = () => JSON.parse(w.localStorage.getItem('scribe_v2_transcripts_v9') || '[]');
  fetchQueue.push({ status: 200, body: { text: 'Note one.' } });
  doc.getElementById('recordBtn').click(); await sleep(120);
  doc.getElementById('recordBtn').click(); await sleep(300);
  fetchQueue.push({ status: 200, body: { text: 'Note two.' } });
  doc.getElementById('recordBtn').click(); await sleep(120);
  doc.getElementById('recordBtn').click(); await sleep(300);
  check('s32: takes stack as separate notes, newest first', cards()[0].querySelector('.bnote-text').textContent === 'Note two. ' && cards()[1].querySelector('.bnote-text').textContent === 'Note one. ',
    cards().slice(0, 2).map((c) => c.querySelector('.bnote-text').textContent).join(' | '));
  const n32 = hist32().length;
  cards()[0].querySelector('.bnote-del').click();
  check('s32: one click on delete only arms it', hist32().length === n32 && cards()[0].querySelector('.bnote-del').textContent.includes('Delete?'));
  cards()[0].querySelector('.bnote-del').click();
  await sleep(20);
  check('s32: a second click deletes that note only', hist32().length === n32 - 1 && cards()[0].querySelector('.bnote-text').textContent === 'Note one. ', hist32().length + ' | ' + cards()[0].querySelector('.bnote-text').textContent);
  const clear32 = doc.getElementById('clearBtn');
  clear32.click();
  check('s32: "Delete all notes" asks first', hist32().length === n32 - 1 && /again to delete all/.test(clear32.textContent), clear32.textContent);
  clear32.click();
  await sleep(20);
  check('s32: the second click deletes every note', hist32().length === 0 && !!doc.getElementById('deskNotesEmpty'), String(hist32().length));
}

// ===== Scenario 18: keyterm presets — injected lists, merge, dedupe, persistence =====
console.log('--- scenario 18: keyterm presets ---');
// Recover the injected preset definitions from the served page so these
// assertions track whatever lists the deployer curates (no hardcoded terms).
const presetSrc = html.match(/const KEYTERM_PRESETS\s*=\s*\((.*)\);/);
check('preset definitions injected into the page', !!presetSrc);
const PRESETS = JSON.parse(presetSrc[1]);
const alwaysTerms = PRESETS.filter((p) => p.always).flatMap((p) => p.terms);
const optional = PRESETS.filter((p) => !p.always);
// The always-on tier: since 2026-12-06 one list ships, "core" — 17 terms a
// replay of the owner's saved takes showed being missed and the list fixing.
// The always-on checks below hold for any always-on list.
const core = PRESETS.find((p) => p.id === 'core');
check('s18: the core list ships always-on with 17 terms', !!core && core.always === true && core.terms.length === 17,
  core && (core.always + ' ' + core.terms.length));
check('s18: core carries the phrase that fixed "not on any coagulation", and the word',
  !!core && core.terms.includes('any anticoagulation') && core.terms.includes('anticoagulation'));
check('s18: core leaves out the terms that pulled a near-twin the wrong way',
  !!core && !core.terms.some((t) => /neurovascularly intact|parovarian cyst/i.test(t)), core && JSON.stringify(core.terms));
check('s18: every core term is one ElevenLabs accepts (< 50 chars, <= 5 words)',
  !!core && core.terms.every((t) => t.length < 50 && t.split(' ').length <= 5));
const erList = PRESETS.find((p) => p.id === 'er');
check('s18: core + the ER shift list stay under the 100-term billing floor (room for a few custom terms)',
  !!erList && new Set(alwaysTerms.concat(erList.terms).map((t) => t.toLowerCase())).size <= 90,
  erList && new Set(alwaysTerms.concat(erList.terms).map((t) => t.toLowerCase())).size);
check('ships at least one optional preset', optional.length > 0, optional.length);
const preset1 = optional[0];
const p1Term = preset1.terms.find((t) => !alwaysTerms.includes(t));
check('optional preset has a distinct term', typeof p1Term === 'string', p1Term);
check('one checkbox per optional preset, none for always-on lists',
  doc.querySelectorAll('#presetRow input[data-preset]').length === optional.length,
  doc.querySelectorAll('#presetRow input[data-preset]').length);

// Leg A (batch, unchecked): always-on terms ride, preset terms do not,
// custom terms lead the merged list (carried on the upload form).
doc.getElementById('keyterms').value = 'zebraterm';
fetchQueue.push({ status: 200, body: { text: 'Preset leg A.' } });
doc.getElementById('recordBtn').click();
await sleep(120);
doc.getElementById('recordBtn').click();
await sleep(300);
const ktA = JSON.parse(fetchCalls[fetchCalls.length - 1].form.get('keyterms_json'));
check('custom term leads the merged list', ktA[0] === 'zebraterm', JSON.stringify(ktA[0]));
check('always-on terms ride with presets unchecked', alwaysTerms.every((t) => ktA.includes(t)), ktA.length + ' terms');
check('unchecked preset terms are not sent', !ktA.includes(p1Term));
check('leg A delivered normally', clipboard.includes('Preset leg A.'), JSON.stringify(clipboard));

// Check the first optional preset; the choice must persist in settings.
const p1Box = doc.querySelector('input[data-preset="' + preset1.id + '"]');
p1Box.click();
await sleep(400); // debounced settings save
const s18Settings = JSON.parse(w.localStorage.getItem('scribe_v2_settings_v9'));
check('checked preset id persisted in settings (additive v9 field)',
  Array.isArray(s18Settings.presetIds) && s18Settings.presetIds.includes(preset1.id),
  JSON.stringify(s18Settings.presetIds));

// Leg B (batch, checked): preset terms ride; a custom dupe of a preset term
// is sent exactly once.
doc.getElementById('keyterms').value = 'zebraterm\n' + p1Term;
fetchQueue.push({ status: 200, body: { text: 'Preset leg B.' } });
doc.getElementById('recordBtn').click();
await sleep(120);
doc.getElementById('recordBtn').click();
await sleep(300);
const ktB = JSON.parse(fetchCalls[fetchCalls.length - 1].form.get('keyterms_json'));
check('checked preset terms ride the call',
  preset1.terms.slice(0, 5).every((t) => ktB.includes(t)), ktB.length + ' terms');
check('term duplicated between custom box and preset sent once',
  ktB.filter((t) => t.toLowerCase() === p1Term.toLowerCase()).length === 1);
check('batch keyterm cap respected (<=1000)', ktB.length <= 1000, ktB.length);
check('leg B delivered normally', clipboard.includes('Preset leg B.'), JSON.stringify(clipboard));

// Leg C (batch, checked): the upload form carries the full preset list plus
// the always-on list.
fetchQueue.push({ status: 200, body: { text: 'Preset leg C.' } });
doc.getElementById('recordBtn').click();
await sleep(120);
doc.getElementById('recordBtn').click();
await sleep(300);
const ktC = JSON.parse(fetchCalls[fetchCalls.length - 1].form.get('keyterms_json'));
check('batch call carries the full checked preset list', preset1.terms.every((t) => ktC.includes(t)), ktC.length + ' terms');
check('batch call carries the always-on list', alwaysTerms.every((t) => ktC.includes(t)));

// Leg D (batch, unchecked again): preset terms vanish, always-on terms remain
// even with the custom box empty.
p1Box.click();
doc.getElementById('keyterms').value = '';
fetchQueue.push({ status: 200, body: { text: 'Preset leg D.' } });
doc.getElementById('recordBtn').click();
await sleep(120);
doc.getElementById('recordBtn').click();
await sleep(300);
const ktD = JSON.parse(fetchCalls[fetchCalls.length - 1].form.get('keyterms_json'));
check('unchecking removes preset terms from the next call', !ktD.includes(p1Term));
check('always-on terms survive with box empty and nothing checked', alwaysTerms.every((t) => ktD.includes(t)), ktD.length + ' terms');
check('box empty + nothing checked sends ONLY the always-on terms',
  ktD.length === new Set(alwaysTerms.map((t) => t.toLowerCase())).size, ktD.length + ' terms');

// The Vocabulary hint counts toward the 100-term billing floor (over 100
// keyterms, ElevenLabs bills every request as at least 20 s) and warns past it.
const ktBox = doc.getElementById('keyterms');
const ktHint = doc.getElementById('keytermHint');
ktBox.dispatchEvent(new w.Event('input'));
const alwaysN = new Set(alwaysTerms.map((t) => t.toLowerCase())).size;
check('s18: the hint counts the terms sent toward 100',
  ktHint.textContent.includes('Sends ' + alwaysN + ' of 100 terms') && /at least 20 s/.test(ktHint.textContent) &&
  !doc.getElementById('keytermOver') && !ktHint.classList.contains('over'), ktHint.textContent);
const bigList = optional.slice().sort((a, b) => b.terms.length - a.terms.length)[0];
const bigBox = doc.querySelector('input[data-preset="' + bigList.id + '"]');
bigBox.click();
const bigN = new Set(alwaysTerms.concat(bigList.terms).map((t) => t.toLowerCase())).size;
const ktOver = doc.getElementById('keytermOver');
check('s18: checking a list that crosses 100 warns: the count, the 20 s billing, what to do',
  bigN > 100 && !!ktOver && ktHint.classList.contains('over') && ktOver.textContent.includes('Sends ' + bigN + ' terms') &&
  /bills every take as at least 20 s/.test(ktOver.textContent) && /Uncheck a list or remove terms/.test(ktOver.textContent),
  bigN + ' | ' + ktHint.textContent);
bigBox.click();
check('s18: unchecking it takes the warning away',
  !doc.getElementById('keytermOver') && !ktHint.classList.contains('over') && ktHint.textContent.includes('Sends ' + alwaysN + ' of 100'), ktHint.textContent);
ktBox.value = Array.from({ length: 101 - alwaysN }, (_, i) => 'customterm' + i).join('\n');
ktBox.dispatchEvent(new w.Event('input'));
check('s18: typed terms count too: one past 100 warns',
  !!doc.getElementById('keytermOver') && doc.getElementById('keytermOver').textContent.includes('Sends 101 terms'), ktHint.textContent);
ktBox.value = Array.from({ length: 100 - alwaysN }, (_, i) => 'customterm' + i).join('\n');
ktBox.dispatchEvent(new w.Event('input'));
check('s18: exactly 100 does not warn', !doc.getElementById('keytermOver') && ktHint.textContent.includes('Sends 100 of 100'), ktHint.textContent);
ktBox.value = '';
ktBox.dispatchEvent(new w.Event('input'));
await sleep(400); // let the debounced settings save settle before the next scenario

// ===== Scenario 19: phone mic session =====
console.log('--- scenario 19: phone mic session ---');
{
  // Fresh boot so session state is clean
  const socks19 = [];
  const fetchCalls19 = [];
  let w19;
  const dom19 = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      w19 = win;
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve({ getTracks: () => [{ readyState: 'live', stop() {}, addEventListener() {} }], getAudioTracks: () => [{ readyState: 'live', enabled: true, stop() {}, addEventListener() {} }] }), addEventListener: () => {} };
      win.fetch = (url, opts) => { fetchCalls19.push({ url: String(url), opts }); return Promise.resolve({ ok: true, status: 200, json: () => Promise.resolve({ text: 'Phone hello.' }) }); };
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() { this.state = 'recording'; } stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.onstop) this.onstop(); } };
      const SockClass = class extends MockWS { constructor(url) { super(url); socks19.push(this); } };
      SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
      win.WebSocket = SockClass;
    },
  });
  await sleep(80);
  const doc19 = dom19.window.document;

  // ---- Part A: desktop starts a phone session ----
  const startBtn = doc19.getElementById('phoneStartBtn');
  check('phoneStartBtn exists', !!startBtn);
  if (startBtn) startBtn.click();
  await sleep(20);
  // A WebSocket should have been opened to /api/session/...
  const sessionSock = socks19.find((s) => s.url.includes('/api/session/'));
  check('desktop opens session listener WebSocket', !!sessionSock);

  if (sessionSock) {
    // Simulate phone sending a partial then committed transcript then phone_delivery
    sessionSock.open();
    sessionSock.msg({ message_type: 'partial_transcript', transcript: 'Hello' });
    await sleep(10);
    sessionSock.msg({ message_type: 'committed_transcript', transcript: 'Hello world.' });
    await sleep(10);

    sessionSock.msg({ message_type: 'phone_delivery', text: 'Hello world.' });
    await sleep(30);
    check('desktop clipboard gets phone delivery', (w19._clip || '').includes('Hello world'));
  }

  // ---- Part B: phone side — joinedSessionCode appended to WS URL ----
  const socks19b = [];
  const fetchCalls19b = [];
  const dom19b = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve({ getTracks: () => [{ readyState: 'live', stop() {}, addEventListener() {} }], getAudioTracks: () => [{ readyState: 'live', enabled: true, stop() {}, addEventListener() {} }] }), addEventListener: () => {} };
      win.fetch = (url, opts) => {
        fetchCalls19b.push({ url: String(url), opts });
        // The /deliver relay answers with a listener ack; the batch upload answers
        // with a transcription.
        if (String(url).includes('/deliver')) {
          return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') });
        }
        return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"text":"Phone batch."}') });
      };
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() { this.state = 'recording'; } stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new win.Uint8Array(2048)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); } };
      const SockClass = class extends MockWS { constructor(url) { super(url); socks19b.push(this); } };
      SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
      win.WebSocket = SockClass;
    },
  });
  await sleep(80);
  const doc19b = dom19b.window.document;

  // Enter a session code and join
  const joinInput = doc19b.getElementById('phoneJoinInput');
  const joinBtn = doc19b.getElementById('phoneJoinBtn');
  check('phoneJoinInput exists', !!joinInput);
  if (joinInput && joinBtn) {
    joinInput.value = 'ABC123';
    joinBtn.click();
    await sleep(10);

    // The joined phone dictates in BATCH: record -> upload -> deliverFinalText
    // POSTs the authoritative final text to /api/session/ABC123/deliver.
    doc19b.getElementById('apiKey').value = 'test-key';
    doc19b.getElementById('recordBtn').click();
    await sleep(80);
    // No realtime WS opens in batch mode (only the desktop-room sockets, if any).
    check('joined phone opens no realtime transcribe WS', !socks19b.some((s) => s.url.includes('/api/transcribe')));
    doc19b.getElementById('recordBtn').click(); // stop -> upload -> deliver
    await sleep(300);

    // The authoritative final text is POSTed to the room's /deliver endpoint with
    // the joined session code (this is how the desktop clipboard gets written).
    const deliverCall = fetchCalls19b.find((c) => c.url.includes('/api/session/ABC123/deliver') && c.opts && c.opts.method === 'POST' && String(c.opts.body).includes('phone_delivery'));
    check('joined phone POSTs final text to /api/session/ABC123/deliver', !!deliverCall, fetchCalls19b.map((c) => c.url.replace('https://dictation.test', '')).join(','));
    if (deliverCall) {
      let body = {};
      try { body = JSON.parse(deliverCall.opts.body); } catch (e) {}
      check('the /deliver body carries the batch transcript', String(body.text || '').includes('Phone batch.'), JSON.stringify(body.text));
    }
  }
}

// ===== Scenario 20: phone link resilience =====
console.log('--- scenario 20: phone link resilience ---');
{
  // ---- Desktop side: reconnect, replay dedupe, focus-retry, grace fallback ----
  const socks20 = [];
  let w20;
  let clipFail = false; // simulates an unfocused tab: both clipboard paths fail
  const dom20 = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      w20 = win;
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { if (clipFail) return Promise.reject(new Error('Document is not focused')); win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve({ getTracks: () => [{ readyState: 'live', stop() {}, addEventListener() {} }], getAudioTracks: () => [{ readyState: 'live', enabled: true, stop() {}, addEventListener() {} }] }), addEventListener: () => {} };
      win.fetch = () => Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') });
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() { this.state = 'recording'; } stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.onstop) this.onstop(); } };
      const SockClass = class extends MockWS { constructor(url) { super(url); socks20.push(this); } };
      SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
      win.WebSocket = SockClass;
    },
  });
  await sleep(80);
  const doc20 = dom20.window.document;
  const status20 = () => doc20.getElementById('status').textContent;
  const badge20 = () => doc20.getElementById('phoneCodeBadge');

  doc20.getElementById('phoneStartBtn').click();
  await sleep(20);
  const sockA = socks20.find((s) => s.url.includes('/api/session/'));
  check('s20: listener socket opened', !!sockA);
  const code20 = sockA ? sockA.url.split('/api/session/')[1] : '';
  sockA.open();
  await sleep(10);

  // pong frames are heartbeat plumbing, not deliveries
  sockA.msg({ message_type: 'pong' });
  await sleep(10);

  // delivery with an id, then a replay of the same id must be ignored
  sockA.msg({ message_type: 'phone_delivery', text: 'First note.', delivery_id: 'd1' });
  await sleep(30);
  check('s20: delivery copied to the clipboard', (w20._clip || '').includes('First note.'), JSON.stringify(w20._clip));
  check('s20: delivery success status', status20().includes('Done!'), status20());
  w20._clip = 'UNTOUCHED';
  sockA.msg({ message_type: 'phone_delivery', text: 'First note.', delivery_id: 'd1' });
  await sleep(30);
  check('s20: replayed delivery_id deduped', w20._clip === 'UNTOUCHED', JSON.stringify(w20._clip));

  // phone_session_end no longer tears the session down (multi-dictation sessions)
  sockA.msg({ message_type: 'phone_session_end' });
  await sleep(30);
  check('s20: session_end keeps the listener socket open', !sockA.closed);
  check('s20: badge still shows the code after session_end', badge20().style.display !== 'none' && badge20().textContent.includes(code20), badge20().textContent);

  // dropped socket -> loud status, warn badge, auto-reconnect to the same room
  sockA.serverClose();
  await sleep(30);
  check('s20: drop is loud', status20().includes('reconnecting'), status20());
  check('s20: badge flags the dead link', badge20().textContent.includes('⚠'), badge20().textContent);
  // Returning the desktop to the foreground reconnects the listener IMMEDIATELY
  // (the room then replays the buffered delivery) instead of waiting out the
  // throttled backoff timer — the fix for "deliveries don't land after the
  // desktop was backgrounded". No 1s wait needed.
  w20.dispatchEvent(new w20.Event('focus'));
  await sleep(40);
  const sessSocks20 = socks20.filter((s) => s.url.includes('/api/session/'));
  const sockB = sessSocks20[1];
  check('s20: foreground reconnects the listener at once (no backoff wait)', !!sockB && sockB.url.includes(code20), sessSocks20.length + ' session sockets');
  sockB.open();
  await sleep(10);
  check('s20: badge recovers once reconnected', !badge20().textContent.includes('⚠'), badge20().textContent);

  // the room replays the held delivery on reconnect; a new id must deliver
  sockB.msg({ message_type: 'phone_delivery', text: 'Held note.', delivery_id: 'd2' });
  await sleep(30);
  check('s20: held delivery lands after reconnect', (w20._clip || '').includes('Held note.'), JSON.stringify(w20._clip));

  // focus-retry: copy fails while "unfocused", retries on the focus event
  clipFail = true;
  sockB.msg({ message_type: 'phone_delivery', text: 'Blocked note.', delivery_id: 'd3' });
  await sleep(30);
  check('s20: failed copy is loud and warns against pasting', status20().includes('FAILED'), status20());
  check('s20: clipboard untouched by the failed copy', !(w20._clip || '').includes('Blocked note.'), JSON.stringify(w20._clip));
  clipFail = false;
  w20.dispatchEvent(new w20.Event('focus'));
  await sleep(400); // the retry waits 300 ms (a focus can be the start of an AutoHotkey press)
  check('s20: refocus retries the copy', (w20._clip || '').includes('Blocked note.'), JSON.stringify(w20._clip));
  check('s20: refocus success status', status20().includes('Done!'), status20());

  // session_end grace window: live committed text is delivered only after the
  // authoritative delivery had its chance
  sockB.msg({ message_type: 'committed_transcript', transcript: 'Live only words.' });
  sockB.msg({ message_type: 'phone_session_end' });
  await sleep(30);
  check('s20: fallback waits for the real delivery first', !(w20._clip || '').includes('Live only words.'), JSON.stringify(w20._clip));
  check('s20: waiting status during the grace window', status20().includes('waiting'), status20());
  await sleep(10500); // > PHONE_FALLBACK_GRACE_MS
  check('s20: grace fallback delivers the live text', (w20._clip || '').includes('Live only words.'), JSON.stringify(w20._clip));
  check('s20: fallback framed as degraded', status20().includes('Verify'), status20());

  // a real delivery cancels a pending fallback (no stale overwrite later)
  sockB.msg({ message_type: 'committed_transcript', transcript: 'Stale live.' });
  sockB.msg({ message_type: 'phone_session_end' });
  await sleep(30);
  sockB.msg({ message_type: 'phone_delivery', text: 'Authoritative note.', delivery_id: 'd4' });
  await sleep(10500);
  check('s20: delivery cancels the grace fallback', (w20._clip || '').includes('Authoritative note.') && !(w20._clip || '').includes('Stale live.'), JSON.stringify(w20._clip));

  // Desktop OWNS append in the phone-link flow: with THIS device's append mode
  // on, an incoming phone delivery EXTENDS the current note instead of replacing
  // it (mirrors single-desktop append) — this is the fix for "append works on
  // the desktop but the phone mic doesn't respect it". The dedupe ring still
  // guards replays so a retried delivery can never double-append onto a chart.
  doc20.getElementById('appendMode').click();
  check('s20: append mode on for the desktop-append check', doc20.getElementById('appendMode').checked);
  w20._clip = '';
  sockB.msg({ message_type: 'phone_delivery', text: 'Plus one.', delivery_id: 'd5' });
  await sleep(40);
  check('s20: phone delivery appends onto the desktop note (append mode on)', (w20._clip || '').includes('Authoritative note.') && (w20._clip || '').includes('Plus one.'), JSON.stringify(w20._clip));
  check('s20: the append outcome is announced', status20().includes('appended'), status20());
  // A replay of an already-seen id must NOT append again (no double-paste).
  w20._clip = 'UNTOUCHED2';
  sockB.msg({ message_type: 'phone_delivery', text: 'Plus one.', delivery_id: 'd5' });
  await sleep(40);
  check('s20: replayed append delivery deduped (no double-append)', w20._clip === 'UNTOUCHED2', JSON.stringify(w20._clip));
  // Append mode back off => the next delivery replaces again (single segment).
  doc20.getElementById('appendMode').click();
  w20._clip = '';
  sockB.msg({ message_type: 'phone_delivery', text: 'Fresh replace.', delivery_id: 'd6' });
  await sleep(40);
  check('s20: append mode off => delivery replaces', (w20._clip || '').includes('Fresh replace.') && !(w20._clip || '').includes('Plus one.'), JSON.stringify(w20._clip));
  // ...as a NEW note, and the note before it is still listed (2026-11-21:
  // "it deletes my old text"; since 2026-11-22 every delivery is a note).
  const notes20 = [...doc20.querySelectorAll('#deskNotes .bnote-text')].map((t) => t.textContent);
  check('s20: a phone delivery without append lands as a new note; the earlier note stays',
    /Fresh replace\./.test(notes20[0] || '') && notes20.some((t) => /Plus one\./.test(t)), notes20.slice(0, 3).join(' | '));

  // End session: everything closes and stays closed (no reconnect loop)
  doc20.getElementById('phoneStopBtn').click();
  await sleep(1500);
  const sessSocksEnd = socks20.filter((s) => s.url.includes('/api/session/'));
  check('s20: stop closes the listener for good', sessSocksEnd.every((s) => s.closed) && sessSocksEnd.length === 2, sessSocksEnd.length + ' session sockets');

  // ---- Phone side: a deliver ack with zero listeners must be loud ----
  const socks20p = [];
  const fetch20p = [];
  const dom20p = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve({ getTracks: () => [{ readyState: 'live', stop() {}, addEventListener() {} }], getAudioTracks: () => [{ readyState: 'live', enabled: true, stop() {}, addEventListener() {} }] }), addEventListener: () => {} };
      win.fetch = (url, opts) => {
        fetch20p.push({ url: String(url), opts });
        if (String(url).includes('/deliver')) {
          return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":0}') });
        }
        return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"text":"Phone note."}') });
      };
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() { this.state = 'recording'; } stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new win.Uint8Array(2048)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); } };
      const SockClass = class extends MockWS { constructor(url) { super(url); socks20p.push(this); } };
      SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
      win.WebSocket = SockClass;
    },
  });
  await sleep(80);
  const doc20p = dom20p.window.document;
  const status20p = () => doc20p.getElementById('status').textContent;

  // The joined phone dictates in BATCH and relays the authoritative final text.
  doc20p.getElementById('phoneJoinInput').value = 'ABC123';
  doc20p.getElementById('phoneJoinBtn').click();
  doc20p.getElementById('apiKey').value = 'test-key';
  doc20p.getElementById('recordBtn').click();
  await sleep(80);
  check('s20p: joined phone opens no realtime transcribe WS', !socks20p.some((s) => s.url.includes('/api/transcribe')));
  doc20p.getElementById('recordBtn').click(); // stop -> upload -> deliver
  await sleep(600); // upload -> finalize -> deliver -> relay ack
  const dCall = fetch20p.find((c) => c.url.includes('/deliver') && c.opts && String(c.opts.body).includes('phone_delivery'));
  check('s20p: deliver POST sent', !!dCall);
  const dBody = dCall ? JSON.parse(dCall.opts.body) : {};
  check('s20p: deliver carries text + delivery_id', dBody.text && dBody.text.includes('Phone note.') && typeof dBody.delivery_id === 'string' && dBody.delivery_id.length > 0, JSON.stringify(dBody.delivery_id));
  check('s20p: zero-listener ack is loud on the phone', status20p().includes('Desktop link is DOWN'), status20p());
}

// ===== Scenario 20q: phone-side durable delivery queue (durability) =====
// A joined phone whose /deliver POST fails (or acks zero listeners) must not
// drop the text: it is persisted and retried on link heal / at boot until a
// desktop listener acks it. The desktop dedupes retries by a ring of ids so a
// re-POST can never re-copy stale text onto a chart.
console.log('--- scenario 20q: phone delivery queue ---');
{
  // ---- Phone side: a failed POST enqueues; an online heal re-delivers ----
  const socks20q = [];
  const fetch20q = [];
  let deliverMode = 'fail'; // 'fail' | 'zero' | 'ok'
  const dom20q = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve({ getTracks: () => [{ readyState: 'live', stop() {}, addEventListener() {} }], getAudioTracks: () => [{ readyState: 'live', enabled: true, stop() {}, addEventListener() {} }] }), addEventListener: () => {} };
      win.fetch = (url, opts) => {
        fetch20q.push({ url: String(url), opts });
        if (String(url).includes('/deliver')) {
          if (deliverMode === 'fail') return Promise.resolve({ ok: false, status: 500, text: () => Promise.resolve('boom') });
          const listeners = deliverMode === 'ok' ? 1 : 0;
          return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":' + listeners + '}') });
        }
        return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"text":"Queue note."}') });
      };
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() { this.state = 'recording'; } stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new win.Uint8Array(2048)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); } };
      const SockClass = class extends MockWS { constructor(url) { super(url); socks20q.push(this); } };
      SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
      win.WebSocket = SockClass;
    },
  });
  await sleep(80);
  const doc20q = dom20q.window.document;
  const win20q = dom20q.window;
  const status20q = () => doc20q.getElementById('status').textContent;
  const queue20q = () => { try { return JSON.parse(win20q.localStorage.getItem('scribe_v2_settings_v9')).pendingDeliveries || []; } catch (e) { return []; } };

  doc20q.getElementById('phoneJoinInput').value = 'QUE111';
  doc20q.getElementById('phoneJoinBtn').click();
  doc20q.getElementById('apiKey').value = 'test-key';
  doc20q.getElementById('recordBtn').click();
  await sleep(80);
  doc20q.getElementById('recordBtn').click(); // stop -> upload -> deliver (fails)
  await sleep(600);

  // Only the transcript deliveries — not the phone_join ping that joining fires.
  const deliveries20q = () => fetch20q.filter((c) => c.url.includes('/deliver') && c.opts && String(c.opts.body).includes('phone_delivery'));
  const firstDeliver = deliveries20q()[0];
  check('s20q: a /deliver POST was attempted', !!firstDeliver);
  const firstId = firstDeliver ? JSON.parse(firstDeliver.opts.body).delivery_id : '';
  check('s20q: a failed relay is loud', status20q().includes('FAILED') && status20q().includes('NOT'), status20q());
  check('s20q: the undelivered text is queued (durable in localStorage)', queue20q().length === 1 && queue20q()[0].text.includes('Queue note.'), JSON.stringify(queue20q()));

  // Heal the link: an online event drains the queue, re-POSTing the held item.
  const deliverCount0 = deliveries20q().length;
  deliverMode = 'ok';
  win20q.dispatchEvent(new win20q.Event('online'));
  await sleep(200);
  const retries = deliveries20q().slice(deliverCount0);
  check('s20q: the heal triggers a retry POST', retries.length >= 1, retries.length + ' retries');
  check('s20q: the retry reuses the SAME delivery_id (so the desktop ring dedupes a double)', retries.length > 0 && JSON.parse(retries[0].opts.body).delivery_id === firstId, firstId);
  check('s20q: a delivered item clears the queue', queue20q().length === 0, JSON.stringify(queue20q()));
  check('s20q: a drained queue gives quiet positive closure', status20q().includes('delivered to the desktop'), status20q());

  // Leave KEEPS the queued deliveries (code-bound) — the old wipe here
  // destroyed the undelivered note a clinician was trying to recover, because
  // re-linking passes through Leave. The user's field incident.
  deliverMode = 'fail';
  doc20q.getElementById('recordBtn').click();
  await sleep(80);
  doc20q.getElementById('recordBtn').click();
  await sleep(600);
  check('s20q: a second failure re-queues', queue20q().length === 1, JSON.stringify(queue20q()));
  check('s20q: the queued item is code-bound', queue20q()[0] && queue20q()[0].code === 'QUE111', JSON.stringify(queue20q()[0]));
  doc20q.getElementById('phoneLeaveBtn').click();
  await sleep(30);
  check('s20q: Leave KEEPS the code-bound queue (text no longer destroyed)', queue20q().length === 1, JSON.stringify(queue20q()));
  check('s20q: Leave says the undelivered note is kept', status20q().includes('undelivered note') && status20q().includes('kept'), status20q());
  check('s20q: the queue chip shows the stranded note while unjoined', doc20q.getElementById('queueChip').style.display !== 'none' && doc20q.getElementById('queueChip').textContent.includes('another desktop'), doc20q.getElementById('queueChip').textContent);

  // Joining a DIFFERENT desktop: the item is kept but NEVER auto-POSTed to the
  // wrong code (stale text must not land on the wrong chart).
  deliverMode = 'ok';
  const deliverCount1 = deliveries20q().length;
  doc20q.getElementById('phoneJoinInput').value = 'OTHER9';
  doc20q.getElementById('phoneJoinBtn').click();
  await sleep(300);
  const wrongCodePosts = deliveries20q().slice(deliverCount1).filter((c) => c.url.includes('/api/session/OTHER9/'));
  check('s20q: a different-code join never POSTs the old-code item', wrongCodePosts.length === 0, wrongCodePosts.map((c) => c.url).join(','));
  check('s20q: the item survives the different-code join', queue20q().length === 1 && queue20q()[0].code === 'QUE111', JSON.stringify(queue20q()));

  // REJOINING the original code auto-flushes it — the incident self-heals.
  doc20q.getElementById('phoneLeaveBtn').click();
  await sleep(30);
  doc20q.getElementById('phoneJoinInput').value = 'QUE111';
  doc20q.getElementById('phoneJoinBtn').click();
  await sleep(300);
  const rejoinPosts = deliveries20q().filter((c) => c.url.includes('/api/session/QUE111/'));
  check('s20q: rejoining the SAME code auto-delivers the stranded note', queue20q().length === 0 && rejoinPosts.length > deliverCount1 - 1, JSON.stringify(queue20q()));
  check('s20q: the queue chip clears once delivered', doc20q.getElementById('queueChip').style.display === 'none', doc20q.getElementById('queueChip').style.display);
}

{
  // ---- Boot recovery: a persisted queue flushes at startup (phone crash) ----
  const fetch20q2 = [];
  const dom20q2 = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve({ getTracks: () => [{ readyState: 'live', stop() {}, addEventListener() {} }], getAudioTracks: () => [{ readyState: 'live', enabled: true, stop() {}, addEventListener() {} }] }), addEventListener: () => {} };
      win.fetch = (url, opts) => {
        fetch20q2.push({ url: String(url), opts });
        if (String(url).includes('/deliver')) return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') });
        return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"text":"x"}') });
      };
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() {} stop() {} };
      const SockClass = class extends MockWS { constructor(url) { super(url); } };
      SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
      win.WebSocket = SockClass;
      // Seed a persisted join + an undelivered queued delivery: a phone that
      // died after transcribing but before its relay landed. The item has NO
      // code field (a legacy pre-code-binding queue) — loadSettings must stamp
      // it with the persisted join so it still flushes after the update.
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({
        saveApiKey: true,
        joinedSessionCode: 'BOOT22',
        pendingDeliveries: [{ id: 'boot-1', text: 'Recovered note.', ts: Date.now() }],
      }));
    },
  });
  await sleep(150);
  const win20q2 = dom20q2.window;
  const bootDeliver = fetch20q2.find((c) => c.url.includes('/api/session/BOOT22/deliver') && c.opts && c.opts.method === 'POST');
  check('s20q2: a persisted queue re-POSTs its delivery at boot (crash recovery)', !!bootDeliver, fetch20q2.map((c) => c.url.replace('https://dictation.test', '')).join(','));
  check('s20q2: the boot retry carries the persisted id + text', !!bootDeliver && JSON.parse(bootDeliver.opts.body).delivery_id === 'boot-1' && JSON.parse(bootDeliver.opts.body).text.includes('Recovered note.'), bootDeliver && bootDeliver.opts.body);
  const queue20q2 = () => { try { return JSON.parse(win20q2.localStorage.getItem('scribe_v2_settings_v9')).pendingDeliveries || []; } catch (e) { return []; } };
  check('s20q2: the recovered delivery clears the queue once acked', queue20q2().length === 0, JSON.stringify(queue20q2()));
}

{
  // ---- Desktop ring-dedupe: a retried/out-of-order re-POST can't re-copy ----
  const socks20q3 = [];
  let w20q3;
  const dom20q3 = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      w20q3 = win;
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve({ getTracks: () => [{ readyState: 'live', stop() {}, addEventListener() {} }], getAudioTracks: () => [{ readyState: 'live', enabled: true, stop() {}, addEventListener() {} }] }), addEventListener: () => {} };
      win.fetch = () => Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') });
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() {} stop() {} };
      const SockClass = class extends MockWS { constructor(url) { super(url); socks20q3.push(this); } };
      SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
      win.WebSocket = SockClass;
    },
  });
  await sleep(80);
  const doc20q3 = dom20q3.window.document;
  doc20q3.getElementById('phoneStartBtn').click();
  await sleep(20);
  const sock = socks20q3.find((s) => s.url.includes('/api/session/'));
  check('s20q3: desktop listener socket opened', !!sock);
  sock.open();
  await sleep(10);

  sock.msg({ message_type: 'phone_delivery', text: 'Note one.', delivery_id: 'q1' });
  await sleep(20);
  check('s20q3: first delivery copied', (w20q3._clip || '').includes('Note one.'), JSON.stringify(w20q3._clip));
  sock.msg({ message_type: 'phone_delivery', text: 'Note two.', delivery_id: 'q2' });
  await sleep(20);
  check('s20q3: newer delivery copied', (w20q3._clip || '').includes('Note two.'), JSON.stringify(w20q3._clip));
  // A late retry of q1 arrives AFTER q2 — with the OLD single-id dedupe it would
  // overwrite the clipboard with stale text. The ring must drop it.
  w20q3._clip = 'KEEP';
  sock.msg({ message_type: 'phone_delivery', text: 'Note one.', delivery_id: 'q1' });
  await sleep(20);
  check('s20q3: a stale re-POST after a newer one is deduped by the ring', w20q3._clip === 'KEEP', JSON.stringify(w20q3._clip));
  // A genuinely new id still lands.
  sock.msg({ message_type: 'phone_delivery', text: 'Note three.', delivery_id: 'q3' });
  await sleep(20);
  check('s20q3: a fresh id still lands after the dedupes', (w20q3._clip || '').includes('Note three.'), JSON.stringify(w20q3._clip));
}

// ===== Scenario 21: SessionRoom Durable Object contract (direct, no jsdom) =====
console.log('--- scenario 21: session room DO contract ---');
{
  class FakeSock {
    constructor() { this.sent = []; this.handlers = {}; }
    accept() {}
    send(d) { this.sent.push(d); }
    addEventListener(ev, fn) { this.handlers[ev] = fn; }
  }
  let lastPair = null;
  globalThis.WebSocketPair = function () {
    lastPair = { client: new FakeSock(), server: new FakeSock() };
    return { 0: lastPair.client, 1: lastPair.server };
  };
  const RealResponse = globalThis.Response;
  globalThis.Response = class {
    constructor(body, init) { this.body = body; const i = init || {}; this.status = i.status || 200; this.webSocket = i.webSocket; }
    async text() { return this.body; }
  };

  // Fake DO storage over a shared Map: a SECOND SessionRoom instance over the
  // same map simulates room eviction + rehydration, and the alarm prune can be
  // asserted. put() deep-copies so in-memory ts pokes can't alias the "disk".
  const mem = new Map();
  let alarmAt = null;
  const fakeState = () => ({ storage: {
    get: async (k) => mem.get(k),
    put: async (k, v) => { mem.set(k, JSON.parse(JSON.stringify(v))); },
    delete: async (k) => { mem.delete(k); },
    setAlarm: async (t) => { alarmAt = t; },
    deleteAlarm: async () => { alarmAt = null; },
  } });

  const room = new worker.SessionRoom(fakeState(), {});
  const wsReq = () => ({ headers: { get: (h) => (h === 'Upgrade' ? 'websocket' : null) }, method: 'GET', url: 'https://room/api/session/ABC123' });
  const postReq = (body) => ({ headers: { get: () => null }, method: 'POST', url: 'https://room/broadcast', text: async () => body });
  const isDeliveryFrame = (d) => { try { return JSON.parse(d).message_type === 'phone_delivery'; } catch (e) { return false; } };

  await room.fetch(wsReq());
  const listenerA = lastPair.server;
  listenerA.handlers.message({ data: JSON.stringify({ message_type: 'ping' }) });
  check('s21: room answers ping with pong', listenerA.sent.some((d) => JSON.parse(d).message_type === 'pong'));

  const delivery = JSON.stringify({ message_type: 'phone_delivery', text: 'DO note.', delivery_id: 'do1' });
  const ack1 = JSON.parse(await (await room.fetch(postReq(delivery))).text());
  check('s21: broadcast acks the listener count', ack1.listeners === 1, JSON.stringify(ack1));
  check('s21: listener received the delivery', listenerA.sent.includes(delivery));

  listenerA.handlers.close();
  const ack0 = JSON.parse(await (await room.fetch(postReq(delivery))).text());
  check('s21: zero listeners reported after the socket closes', ack0.listeners === 0, JSON.stringify(ack0));

  await room.fetch(wsReq());
  const listenerB = lastPair.server;
  check('s21: reconnecting listener gets the held delivery replayed', listenerB.sent.includes(delivery), listenerB.sent.length + ' frames');

  room.deliveries.forEach((d) => { d.ts -= 31 * 60 * 1000; }); // age past the retention window (in memory)
  await room.fetch(wsReq());
  const listenerC = lastPair.server;
  check('s21: stale deliveries are not replayed', !listenerC.sent.includes(delivery), listenerC.sent.length + ' frames');

  const ackNonDelivery = JSON.parse(await (await room.fetch(postReq(JSON.stringify({ message_type: 'partial_transcript', text: 'x' })))).text());
  check('s21: transcript frames are not buffered as deliveries', room.deliveries.length && room.deliveries[room.deliveries.length - 1].body === delivery && typeof ackNonDelivery.listeners === 'number');

  // GET /latest: native pollers (AHK) read the held delivery without joining
  const latestReq = () => ({ headers: { get: () => null }, method: 'GET', url: 'https://room/api/session/ABC123/latest' });
  const staleLatest = JSON.parse(await (await room.fetch(latestReq())).text());
  check('s21: /latest returns null for a stale delivery', staleLatest.ok === true && staleLatest.delivery === null && Array.isArray(staleLatest.deliveries) && staleLatest.deliveries.length === 0, JSON.stringify(staleLatest));
  const delivery2 = JSON.stringify({ message_type: 'phone_delivery', text: 'DO note 2.', delivery_id: 'do2' });
  await room.fetch(postReq(delivery2));
  const freshLatest = JSON.parse(await (await room.fetch(latestReq())).text());
  check('s21: /latest returns the held delivery with its id (AHK back-compat)', freshLatest.delivery && freshLatest.delivery.delivery_id === 'do2' && freshLatest.delivery.text === 'DO note 2.' && typeof freshLatest.age_ms === 'number', JSON.stringify(freshLatest));
  check('s21: /latest gains the additive deliveries array', Array.isArray(freshLatest.deliveries) && freshLatest.deliveries.length === 1 && freshLatest.deliveries[0].delivery_id === 'do2', JSON.stringify(freshLatest.deliveries));
  check('s21: a new delivery prunes the aged one from the ring', room.deliveries.length === 1, room.deliveries.length + ' entries');

  // Ring semantics: the ring caps at DELIVERY_RETAIN_MAX (5), oldest dropped,
  // order oldest->newest — so a reconnect replays a bounded, ordered set the
  // desktop's 12-id dedupe ring fully covers.
  for (let i = 3; i <= 7; i++) {
    await room.fetch(postReq(JSON.stringify({ message_type: 'phone_delivery', text: 'DO note ' + i + '.', delivery_id: 'do' + i })));
  }
  const ringLatest = JSON.parse(await (await room.fetch(latestReq())).text());
  check('s21: the ring caps at 5 (oldest dropped)', ringLatest.deliveries.length === 5 && ringLatest.deliveries[0].delivery_id === 'do3', JSON.stringify(ringLatest.deliveries.map((d) => d.delivery_id)));
  check('s21: /latest delivery stays the newest', ringLatest.delivery.delivery_id === 'do7', ringLatest.delivery.delivery_id);

  // /status: presence cue for the phone's pill (listeners + buffered count).
  const statusReq = () => ({ headers: { get: () => null }, method: 'GET', url: 'https://room/api/session/ABC123/status' });
  const status21 = JSON.parse(await (await room.fetch(statusReq())).text());
  check('s21: /status reports listeners + buffered', status21.ok === true && status21.listeners === 2 && status21.buffered === 5, JSON.stringify(status21));

  // Eviction survival: a NEW instance over the same storage rehydrates the ring
  // and replays it to a connecting listener (the old in-memory slot lost
  // everything here — the silent stranded-note path).
  const room2 = new worker.SessionRoom(fakeState(), {});
  await room2.fetch(wsReq());
  const listenerE = lastPair.server;
  const replayed = listenerE.sent.filter(isDeliveryFrame).map((d) => JSON.parse(d).delivery_id);
  check('s21: deliveries survive room eviction (storage rehydrates + replays)', replayed.length === 5 && replayed[0] === 'do3' && replayed[4] === 'do7', JSON.stringify(replayed));

  // Alarm prune: expired entries are dropped and the storage key deleted —
  // medical text never lingers server-side past the retention window.
  check('s21: the cleanup alarm was armed on write', typeof alarmAt === 'number' && alarmAt > Date.now(), String(alarmAt));
  room2.deliveries.forEach((d) => { d.ts -= 31 * 60 * 1000; });
  await room2.alarm();
  check('s21: the alarm prunes expired deliveries from storage', room2.deliveries.length === 0 && mem.get('deliveries') === undefined, JSON.stringify(mem.get('deliveries') || null));

  globalThis.Response = RealResponse;
  delete globalThis.WebSocketPair;
}

// ===== Scenario 22: phone link persistence — resume + rejoin across reloads =====
console.log('--- scenario 22: phone link persistence ---');
{
  // ---- Desktop: a persisted session resumes at boot; persisted delivery id dedupes the replay ----
  const socks22 = [];
  let w22;
  const dom22 = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      w22 = win;
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve({ getTracks: () => [{ readyState: 'live', stop() {}, addEventListener() {} }], getAudioTracks: () => [{ readyState: 'live', enabled: true, stop() {}, addEventListener() {} }] }), addEventListener: () => {} };
      win.fetch = () => Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') });
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() { this.state = 'recording'; } stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.onstop) this.onstop(); } };
      const SockClass = class extends MockWS { constructor(url) { super(url); socks22.push(this); } };
      SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
      win.WebSocket = SockClass;
      // A desktop session was active before this "reload"
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ phoneSessionCode: 'ROOMZZ', lastDeliveryId: 'old1' }));
    },
  });
  await sleep(100);
  const doc22 = dom22.window.document;
  const settings22 = () => JSON.parse(w22.localStorage.getItem('scribe_v2_settings_v9'));

  const resumeSock = socks22.find((s) => s.url.includes('/api/session/ROOMZZ'));
  check('s22: persisted session reconnects at boot', !!resumeSock);
  check('s22: session UI restored (badge + stop button)', doc22.getElementById('phoneCodeBadge').style.display !== 'none' && doc22.getElementById('phoneStopBtn').style.display !== 'none');
  resumeSock.open();
  await sleep(10);

  w22._clip = 'PRISTINE';
  resumeSock.msg({ message_type: 'phone_delivery', text: 'Old note.', delivery_id: 'old1' }); // room replay of a pre-reload delivery
  await sleep(30);
  check('s22: persisted delivery id dedupes the replay across the reload', w22._clip === 'PRISTINE', JSON.stringify(w22._clip));
  resumeSock.msg({ message_type: 'phone_delivery', text: 'Post-reload note.', delivery_id: 'new1' });
  await sleep(30);
  check('s22: new delivery lands after the resume', (w22._clip || '').includes('Post-reload note.'), JSON.stringify(w22._clip));
  check('s22: new delivery id persisted immediately', settings22().lastDeliveryId === 'new1', JSON.stringify(settings22().lastDeliveryId));

  doc22.getElementById('phoneStopBtn').click();
  await sleep(20);
  check('s22: ending the session forgets the persisted code', settings22().phoneSessionCode === '', JSON.stringify(settings22().phoneSessionCode));
  doc22.getElementById('phoneStartBtn').click();
  await sleep(20);
  check('s22: starting a session persists its code', /^[A-Z2-9]{6}$/.test(settings22().phoneSessionCode), JSON.stringify(settings22().phoneSessionCode));
  doc22.getElementById('phoneStopBtn').click();

  // ---- Phone: a persisted join rides the next dictation after a "reload"; Leave forgets it ----
  const socks22p = [];
  const fetch22p = [];
  let w22p;
  const dom22p = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      w22p = win;
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve({ getTracks: () => [{ readyState: 'live', stop() {}, addEventListener() {} }], getAudioTracks: () => [{ readyState: 'live', enabled: true, stop() {}, addEventListener() {} }] }), addEventListener: () => {} };
      win.fetch = (url, opts) => {
        fetch22p.push({ url: String(url), opts: opts || {} });
        if (String(url).includes('/deliver')) {
          return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') });
        }
        return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"text":"Rejoin batch."}') });
      };
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() { this.state = 'recording'; } stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new win.Uint8Array(2048)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); } };
      const SockClass = class extends MockWS { constructor(url) { super(url); socks22p.push(this); } };
      SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
      win.WebSocket = SockClass;
      // The phone joined a desktop session before this "reload" (iOS PWA kill)
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ joinedSessionCode: 'ABC123', engine: 'batch' }));
    },
  });
  await sleep(100);
  const doc22p = dom22p.window.document;
  const settings22p = () => JSON.parse(w22p.localStorage.getItem('scribe_v2_settings_v9'));

  check('s22p: join badge restored at boot', doc22p.getElementById('phoneJoinBadge').style.display !== 'none');
  check('s22p: leave button shown for the restored join', doc22p.getElementById('phoneLeaveBtn').style.display !== 'none');
  doc22p.getElementById('apiKey').value = 'test-key';
  // The restored join rides the next BATCH dictation: the authoritative final
  // text is relayed to the desktop via the /deliver POST carrying the code.
  doc22p.getElementById('recordBtn').click();
  await sleep(80);
  check('s22p: joined phone opens no realtime transcribe WS', !socks22p.some((s) => s.url.includes('/api/transcribe')));
  doc22p.getElementById('recordBtn').click(); // stop -> upload -> deliver
  await sleep(400);
  const rejoinDeliver = fetch22p.find((c) => c.url.includes('/api/session/ABC123/deliver') && c.opts && c.opts.method === 'POST' && String(c.opts.body).includes('phone_delivery'));
  check('s22p: restored join rides the next dictation (relays to /deliver with the code)', !!rejoinDeliver, fetch22p.map((c) => c.url.replace('https://dictation.test', '')).join(','));

  doc22p.getElementById('phoneLeaveBtn').click();
  await sleep(20);
  check('s22p: leave forgets the persisted join', settings22p().joinedSessionCode === '', JSON.stringify(settings22p().joinedSessionCode));
  check('s22p: leave hides the badge', doc22p.getElementById('phoneJoinBadge').style.display === 'none');
}

// ===== Scenario 23: iOS mic resilience — wake lock, muted-track rebuild, re-warm fallback =====
console.log('--- scenario 23: iOS mic resilience ---');

// Leg A (main DOM): a dictation holds a screen wake lock until delivery
fetchQueue.push({ status: 200, body: { text: 'Wake lock note.' } });
const wlBefore = wakeLockCalls;
doc.getElementById('recordBtn').click();
await sleep(120);
check('s23: wake lock acquired for the dictation', wakeLockCalls === wlBefore + 1 && activeWakeLock !== null, wakeLockCalls - wlBefore);
doc.getElementById('recordBtn').click();
await sleep(300);
check('s23: dictation delivered', clipboard.includes('Wake lock note.'), JSON.stringify(clipboard));
check('s23: wake lock released after delivery', activeWakeLock === null);

// Leg B (main DOM): an iOS-interrupted track ("live" but muted) forces a mic rebuild
fetchQueue.push({ status: 200, body: { text: 'Rebuilt mic note.' } });
micTrack.muted = true;
const gumBefore = gumCalls;
doc.getElementById('recordBtn').click();
micTrack.readyState = 'live'; micTrack.muted = false; // the fresh acquisition hands back a working track
await sleep(120);
check('s23: muted track triggers a mic re-acquisition', gumCalls === gumBefore + 1, gumCalls - gumBefore);
doc.getElementById('recordBtn').click();
await sleep(300);
check('s23: dictation works on the rebuilt mic', clipboard.includes('Rebuilt mic note.'), JSON.stringify(clipboard));

// Leg C (fresh DOM, no Permissions API — the iOS Safari situation): the
// re-warm on visibilitychange must still re-engage a dead mic.
{
  const track23 = { readyState: 'live', muted: false, addEventListener() {}, stop() { this.readyState = 'ended'; } };
  const stream23 = { getAudioTracks: () => [track23], getTracks: () => [track23] };
  let gum23 = 0;
  let gumFail23 = 0; // make the next N acquisitions fail (iOS hands the audio session back late)
  let w23;
  const dom23 = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      w23 = win;
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      // NOTE: no win.navigator.permissions — like iOS Safari for the mic
      // jsdom reports visibilityState 'prerender'; the re-warm only runs when visible
      Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true });
      win.navigator.mediaDevices = { getUserMedia: () => { gum23++; if (gumFail23 > 0) { gumFail23--; return Promise.reject(new Error('NotReadableError')); } track23.readyState = 'live'; track23.muted = false; return Promise.resolve(stream23); }, addEventListener: () => {} };
      win.fetch = () => Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"text":"Warm note."}') });
      win.MediaRecorder = class {
        constructor(s) { this.state = 'inactive'; }
        static isTypeSupported() { return false; }
        start() { this.state = 'recording'; }
        stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(2048)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); }
      };
      win.WebSocket = MockWS;
    },
  });
  await sleep(100);
  const doc23 = dom23.window.document;
  check('s23c: no warm-up without a prior grant (no prompt ambush)', gum23 === 0, gum23);
  doc23.getElementById('apiKey').value = 'test-key';
  doc23.getElementById('sonioxKey').value = 'test-skey';
  doc23.getElementById('recordBtn').click();
  await sleep(120);
  check('s23c: first dictation acquires the mic', gum23 === 1, gum23);
  doc23.getElementById('recordBtn').click();
  await sleep(300);
  check('s23c: batch note delivered', (w23._clip || '').includes('Warm note.'), JSON.stringify(w23._clip));
  track23.readyState = 'ended'; // iOS killed the stream while the page was hidden
  doc23.dispatchEvent(new dom23.window.Event('visibilitychange'));
  await sleep(80);
  check('s23c: visibility re-warm re-engages the mic without the Permissions API', gum23 === 2, gum23);

  // iOS hands the audio session back late: the first re-acquire fails, the
  // backoff retry must recover without any user action.
  gumFail23 = 1;
  track23.readyState = 'ended';
  doc23.dispatchEvent(new dom23.window.Event('visibilitychange'));
  await sleep(80);
  check('s23c: flaky first re-acquire attempted', gum23 === 3, gum23);
  await sleep(900); // > 700ms retry backoff
  check('s23c: re-warm retries and recovers on its own', gum23 === 4, gum23);

  // Standalone PWAs can fire only focus (no visibilitychange) on app switch
  track23.readyState = 'ended';
  dom23.window.dispatchEvent(new dom23.window.Event('focus'));
  await sleep(80);
  check('s23c: window focus re-engages a dead mic', gum23 === 5, gum23);
}

// Leg D (fresh DOM): the grant persists, so a killed-and-relaunched iOS PWA
// re-warms the mic at boot instead of staying cold until the first press.
{
  const track23d = { readyState: 'live', muted: false, addEventListener() {}, stop() { this.readyState = 'ended'; } };
  const stream23d = { getAudioTracks: () => [track23d], getTracks: () => [track23d] };
  let gum23d = 0;
  const dom23d = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => Promise.resolve() };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      // no Permissions API (iOS Safari); the persisted grant is the only signal
      Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true });
      win.navigator.mediaDevices = { getUserMedia: () => { gum23d++; return Promise.resolve(stream23d); }, addEventListener: () => {} };
      win.fetch = () => Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{}') });
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() { this.state = 'recording'; } stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.onstop) this.onstop(); } };
      win.WebSocket = MockWS;
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ micGranted: true }));
    },
  });
  await sleep(150);
  check('s23d: persisted grant re-warms the mic at boot after a PWA relaunch', gum23d === 1, gum23d);
}

// ===== Scenario 23r: resume silent-capture bug =====
// The critical real-world failure: joined PWA, resume the session, press the big
// button, the mic LOOKS engaged but records nothing. Root cause: iOS leaves a
// track that died while backgrounded reporting readyState "live"/unmuted, so
// audioGraphHealthy() trusts a corpse and ensureAudio() reuses a dead graph.
// Fix: any backgrounding marks the graph suspect -> ensureAudio rebuilds.
console.log('--- scenario 23r: resume forces a mic rebuild + interruption alarm ---');

// Baseline: with NO backgrounding, a healthy graph is reused (no re-acquire).
fetchQueue.push({ status: 200, body: { text: 'Reuse note.' } });
micTrack.readyState = 'live'; micTrack.muted = false;
const gumReuseBefore = gumCalls;
doc.getElementById('recordBtn').click();
await sleep(60);
check('s23r: a healthy graph (no backgrounding) is reused — no re-acquire', gumCalls === gumReuseBefore, gumCalls - gumReuseBefore);
doc.getElementById('recordBtn').click();
await sleep(300);
check('s23r: the reused-graph dictation delivers', clipboard.includes('Reuse note.'), JSON.stringify(clipboard));

// Background the page (pagehide). On an iPhone the track still reports
// "live"/unmuted while dead (the iOS corpse), so the next press there MUST
// rebuild — scenario 63f covers that on an iPhone page. THIS page is a desktop
// (2026-11-24): a hidden window is its normal state behind Cerner, and
// re-opening the mic at every press lost the first words, so a desktop
// backgrounding keeps the warm mic.
w.dispatchEvent(new w.Event('pagehide'));
fetchQueue.push({ status: 200, body: { text: 'Resumed note.' } });
micTrack.readyState = 'live'; micTrack.muted = false;
const gumResumeBefore = gumCalls;
doc.getElementById('recordBtn').click();
await sleep(60);
check('s23r: on the desktop a backgrounded graph that is still live is KEPT (no re-open at the press)', gumCalls === gumResumeBefore, gumCalls - gumResumeBefore);
doc.getElementById('recordBtn').click();
await sleep(300);
check('s23r: dictation works on the kept graph', clipboard.includes('Resumed note.'), JSON.stringify(clipboard));

// visibilitychange -> hidden: the same on the desktop. A track that really
// died says so (readyState "ended") and IS rebuilt at the next press.
Object.defineProperty(doc, 'visibilityState', { value: 'hidden', configurable: true });
doc.dispatchEvent(new w.Event('visibilitychange'));
micTrack.readyState = 'ended';
Object.defineProperty(doc, 'visibilityState', { value: 'visible', configurable: true });
fetchQueue.push({ status: 200, body: { text: 'Hidden note.' } });
const gumHiddenBefore = gumCalls;
doc.getElementById('recordBtn').click();
await sleep(60);
check('s23r: a track that died while hidden is rebuilt at the next press', gumCalls === gumHiddenBefore + 1, gumCalls - gumHiddenBefore);
doc.getElementById('recordBtn').click();
await sleep(300);

// A mid-dictation AudioContext interruption (Siri/call/another app) must fire
// the alarm even though the frozen analyser keeps reading "speech" (micRms high,
// so the RMS-flatline check can never fire — only the state check catches it).
// BUT it must DEBOUNCE: iOS emits spurious interrupted->running blips that drop
// no audio, and the old instant-fire turned those into failed dictations (the
// mic-stability regression). Only a SUSTAINED interruption (> the grace) alarms.
fetchQueue.push({ status: 200, body: { text: 'Interrupted note.' } });
micRms = 0.05; // real "speech" level so only the AudioContext-state check can alarm
doc.getElementById('recordBtn').click();
micTrack.readyState = 'live'; micTrack.muted = false; // a healthy live track (rebuild hands one back)
await sleep(250); // past the 200ms start-up grace; no alarm yet (track live, rms high)
const ctxR = mainCtxInstances[mainCtxInstances.length - 1];
// A transient blip shorter than the grace must NOT fail a healthy take.
ctxR.state = 'interrupted';
await sleep(150); // < CTX_INTERRUPT_GRACE_MS (400ms)
ctxR.state = 'running'; // snaps back before the grace elapses
await sleep(120);
check('s23r: a transient AudioContext blip does NOT alarm (regression fix)', !/AUDIO INTERRUPTED/i.test(status()), status());
// A sustained interruption (audio actually lost, analyser frozen) still alarms.
ctxR.state = 'interrupted'; // the audio session is taken over mid-dictation
await sleep(500); // > the grace; several 30ms watchdog ticks
check('s23r: a sustained AudioContext interruption fires the mic alarm', /AUDIO INTERRUPTED/i.test(status()) && statusCls().includes('err'), status());
ctxR.state = 'running'; // release; finish the session so later state is clean
doc.getElementById('recordBtn').click();
await sleep(300);

// ===== Scenario 24: QR join =====
console.log('--- scenario 24: QR join ---');
{
  // ---- Desktop: the rendered QR must decode (with a real decoder) to the join URL ----
  const socks23 = [];
  const dom23 = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => Promise.resolve() };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => { micTrack.readyState = 'live'; micTrack.muted = false; return Promise.resolve(mockStream); }, addEventListener: () => {} };
      win.fetch = () => Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') });
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() { this.state = 'recording'; } stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.onstop) this.onstop(); } };
      const SockClass = class extends MockWS { constructor(url) { super(url); socks23.push(this); } };
      SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
      win.WebSocket = SockClass;
    },
  });
  await sleep(100);
  const doc23 = dom23.window.document;

  doc23.getElementById('phoneStartBtn').click();
  await sleep(20);
  const qrEl = doc23.getElementById('phoneQr');
  const code23 = doc23.getElementById('phoneCodeBadge').textContent.trim();
  check('s24: QR rendered when the session starts', qrEl.style.display !== 'none' && qrEl.innerHTML.includes('<svg'));
  const joinUrl = qrEl.getAttribute('data-join-url');
  check('s24: QR advertises the join URL for this session', joinUrl === 'https://dictation.test/?join=' + code23, joinUrl);

  // Rasterize the SVG modules and decode with jsqr — proves the hand-rolled
  // encoder produces a genuinely scannable code, not just plausible pixels.
  const svg = qrEl.innerHTML;
  const dim = Number((svg.match(/viewBox="0 0 (\d+)/) || [])[1] || 0);
  check('s24: QR has a sane module count', dim >= 29 && dim <= 49, dim); // v1..v6 + quiet zones
  const grid = Array.from({ length: dim }, () => new Array(dim).fill(0));
  for (const mod of svg.matchAll(/M(\d+) (\d+)h1v1h-1z/g)) grid[Number(mod[2])][Number(mod[1])] = 1;
  const scale = 4, W = dim * scale;
  const px = new Uint8ClampedArray(W * W * 4);
  for (let y = 0; y < W; y++) for (let x = 0; x < W; x++) {
    const v = grid[Math.floor(y / scale)][Math.floor(x / scale)] ? 0 : 255;
    const o = (y * W + x) * 4;
    px[o] = px[o + 1] = px[o + 2] = v; px[o + 3] = 255;
  }
  const decoded = jsQR(px, W, W);
  check('s24: QR decodes to the join URL', !!decoded && decoded.data === joinUrl, decoded && decoded.data);

  doc23.getElementById('phoneStopBtn').click();
  check('s24: QR hidden when the session ends', qrEl.style.display === 'none' && qrEl.innerHTML === '');

  // ---- Phone: opening the scanned URL joins, persists, and cleans the address bar ----
  const socks23p = [];
  const fetch23p = [];
  let w23p;
  const dom23p = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/?join=xyz234',
    beforeParse(win) {
      w23p = win;
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => Promise.resolve() };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => { micTrack.readyState = 'live'; micTrack.muted = false; return Promise.resolve(mockStream); }, addEventListener: () => {} };
      win.fetch = (url, opts) => {
        fetch23p.push({ url: String(url), opts: opts || {} });
        if (String(url).includes('/deliver')) {
          return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') });
        }
        return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"text":"Scan batch."}') });
      };
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() { this.state = 'recording'; } stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new win.Uint8Array(2048)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); } };
      const SockClass = class extends MockWS { constructor(url) { super(url); socks23p.push(this); } };
      SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
      win.WebSocket = SockClass;
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ engine: 'batch' }));
    },
  });
  await sleep(100);
  const doc23p = dom23p.window.document;
  const settings23p = () => JSON.parse(w23p.localStorage.getItem('scribe_v2_settings_v9'));

  check('s24p: scanned URL joins the session (code uppercased)', settings23p().joinedSessionCode === 'XYZ234', JSON.stringify(settings23p().joinedSessionCode));
  check('s24p: join badge + leave shown after scan', doc23p.getElementById('phoneJoinBadge').style.display !== 'none' && doc23p.getElementById('phoneLeaveBtn').style.display !== 'none');
  check('s24p: join param cleaned from the address bar', !w23p.location.search.includes('join'), w23p.location.href);
  doc23p.getElementById('apiKey').value = 'test-key';
  // The scanned join rides the next BATCH dictation: relayed via the /deliver POST.
  doc23p.getElementById('recordBtn').click();
  await sleep(80);
  check('s24p: joined phone opens no realtime transcribe WS', !socks23p.some((s) => s.url.includes('/api/transcribe')));
  doc23p.getElementById('recordBtn').click(); // stop -> upload -> deliver
  await sleep(400);
  const scanDeliver = fetch23p.find((c) => c.url.includes('/api/session/XYZ234/deliver') && c.opts && c.opts.method === 'POST' && String(c.opts.body).includes('phone_delivery'));
  check('s24p: scanned join rides the next dictation (relays to /deliver with the code)', !!scanDeliver, fetch23p.map((c) => c.url.replace('https://dictation.test', '')).join(','));
}

// ===== Scenario 25: big-button dictation layout =====
console.log('--- scenario 25: big-button layout ---');
{
  // Fresh phone-like DOM factory: batch engine (the default — no WS to drive),
  // controllable upload/deliver latency + deliver failure, and a vibration
  // spy for the haptic mirror.
  const mkBigDom = (opts) => {
    const state = {
      socks: [], fetches: [], vibes: [], win: null,
      deliverListeners: 1, deliverFail: false, deliverDelayMs: 0,
      batchText: 'Big note.', batchDelayMs: 0, batchFail: false,
      clipFail: false, // simulate iOS denying clipboard writes outside a user gesture
    };
    state.dom = new JSDOM(html, {
      runScripts: 'dangerously', url: (opts && opts.url) || 'https://dictation.test/',
      beforeParse(win) {
        state.win = win;
        win.isSecureContext = true;
        win.navigator.clipboard = { writeText: (t) => { if (state.clipFail) return Promise.reject(new Error('NotAllowedError')); win._clip = t; return Promise.resolve(); } };
        win.URL.createObjectURL = () => 'blob:mock';
        win.URL.revokeObjectURL = () => {};
        win.AudioContext = MockAudioCtx;
        win.navigator.vibrate = (p) => { state.vibes.push(p); return true; };
        // Wake lock spy: track held state so the persistent keep-awake on the
        // big-button surface (iOS mic-reclaim mitigation) can be asserted.
        state.wakeAcquires = 0; state.wakeHeld = false; state.lastWake = null;
        win.navigator.wakeLock = { request: () => { state.wakeAcquires++; state.wakeHeld = true; const s = { released: false, release() { this.released = true; state.wakeHeld = false; return Promise.resolve(); } }; state.lastWake = s; return Promise.resolve(s); } };
        // The phone surface is visible; the visibilitychange re-warm/re-lock only runs when so.
        Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true });
        const track = { readyState: 'live', muted: false, addEventListener() {}, stop() { this.readyState = 'ended'; } };
        const stream = { getAudioTracks: () => [track], getTracks: () => [track] };
        state.gum = 0;
        win.navigator.mediaDevices = { getUserMedia: () => { state.gum++; track.readyState = 'live'; return Promise.resolve(stream); }, addEventListener: () => {} };
        win.fetch = (url, fOpts) => {
          state.fetches.push({ url: String(url), opts: fOpts || {} });
          if (String(url).includes('/deliver')) {
            return new Promise((resolve) => setTimeout(() => resolve({
              ok: !state.deliverFail, status: state.deliverFail ? 500 : 200,
              text: () => Promise.resolve('{"ok":true,"listeners":' + state.deliverListeners + '}'),
            }), state.deliverDelayMs || 0));
          }
          return new Promise((resolve) => setTimeout(() => resolve({
            ok: !state.batchFail, status: state.batchFail ? 500 : 200,
            text: () => Promise.resolve(JSON.stringify(state.batchFail ? { error: 'upload exploded' } : { text: state.batchText })),
          }), state.batchDelayMs || 0));
        };
        win.MediaRecorder = class {
          constructor(s) { this.state = 'inactive'; }
          static isTypeSupported() { return false; }
          start() { this.state = 'recording'; }
          stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(2048)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); }
        };
        const SockClass = class extends MockWS { constructor(url) { super(url); state.socks.push(this); } };
        SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
        win.WebSocket = SockClass;
        if (opts && opts.settings) win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify(opts.settings));
      },
    });
    return state;
  };
  // jsdom has no PointerEvent; a generic Event with a pointerId rides the
  // same listeners. setPointerCapture is absent (the code try/catches it),
  // so every leg runs in the same no-capture regime as capture-less
  // browsers; the slide-away leg below releases on <body>, so the
  // document-level backstop is what catches it there.
  const pev = (win, el, type, id) => {
    const ev = new win.Event(type, { bubbles: true, cancelable: true });
    ev.pointerId = id;
    el.dispatchEvent(ev);
  };

  // ---- Leg A: joining flips the layout on; Leave reverts ----
  const A = mkBigDom();
  await sleep(100);
  const dA = A.dom.window.document;
  check('s25a: normal layout before joining', !dA.body.classList.contains('bigbtn'), dA.body.className);
  dA.getElementById('phoneJoinInput').value = 'BIG123';
  dA.getElementById('phoneJoinBtn').click();
  await sleep(20);
  check('s25a: joining activates the big-button layout', dA.body.classList.contains('bigbtn'), dA.body.className);
  check('s25a: joined badge shows the code', dA.getElementById('bigJoinedBadge').textContent.includes('BIG123'), dA.getElementById('bigJoinedBadge').textContent);
  check('s25a: big Leave visible while joined', dA.getElementById('bigLeaveBtn').style.display !== 'none');
  dA.getElementById('bigLeaveBtn').click();
  await sleep(20);
  check('s25a: Leave reverts to the normal layout', !dA.body.classList.contains('bigbtn'), dA.body.className);
  check('s25a: Leave forgot the persisted join', JSON.parse(A.win.localStorage.getItem('scribe_v2_settings_v9')).joinedSessionCode === '');

  // ---- Leg B: persisted join boots into the big button + button semantics ----
  const B = mkBigDom({ settings: { joinedSessionCode: 'BIGBOOT', saveApiKey: false } });
  await sleep(100);
  const dB = B.dom.window.document;
  const bigBtnB = dB.getElementById('bigBtn');
  const screenB = () => dB.getElementById('bigUi').getAttribute('data-screen');
  const statusB = () => dB.getElementById('status').textContent;
  check('s25b: persisted join boots straight into the big button', dB.body.classList.contains('bigbtn'), dB.body.className);
  check('s25b: boot badge shows the restored code', dB.getElementById('bigJoinedBadge').textContent.includes('BIGBOOT'));
  check('s25b: screen idle at boot', screenB() === 'idle', screenB());
  dB.getElementById('apiKey').value = 'test-key';
  dB.getElementById('sonioxKey').value = 'test-skey';

  // hold = push-to-talk: pointerdown starts, pointerup past the threshold stops
  const vibesAtStart = B.vibes.length;
  pev(B.win, bigBtnB, 'pointerdown', 1);
  await sleep(150);
  check('s25b: pointerdown started the normal session path', dB.getElementById('recordBtn').textContent.includes('Stop'));
  check('s25b: no parallel session machinery (no WS in batch mode)', B.socks.length === 0, B.socks.length);
  check('s25b: whole screen shows REC', screenB() === 'rec', screenB());
  check('s25b: start haptic mirrored the start beep', JSON.stringify(B.vibes[vibesAtStart]) === '30', JSON.stringify(B.vibes.slice(vibesAtStart)));
  await sleep(450); // total hold > HOTKEY_TAP_MS
  pev(B.win, bigBtnB, 'pointerup', 1);
  await sleep(400);
  check('s25b: hold release stopped + delivered', (B.win._clip || '').includes('Big note.'), JSON.stringify(B.win._clip));
  check('s25b: success turns the screen green', screenB() === 'ok', screenB());
  check('s25b: done haptic fired (the done pattern, not just any vibe)', JSON.stringify(B.vibes[B.vibes.length - 1]) === '[40,60,40]', JSON.stringify(B.vibes.slice(vibesAtStart)));

  // Corpse-mic guard: on the big-button surface the audio graph is retained
  // between takes, but iOS can silently kill the mic track in the idle gap (it
  // still reports "live"), so the next take would record pure silence (the field
  // MIC FAIL). Finalize marks the graph suspect, so the NEXT take rebuilds from a
  // fresh getUserMedia instead of reusing the (possibly dead) track.
  const gumBeforeNextTake = B.gum;
  B.batchText = 'Tap note.';
  pev(B.win, bigBtnB, 'pointerdown', 2);
  await sleep(20);
  check('s25b: a take after a finalize rebuilds the mic graph (corpse-mic guard)', B.gum === gumBeforeNextTake + 1, (B.gum - gumBeforeNextTake) + ' getUserMedia calls');
  await sleep(80);
  pev(B.win, bigBtnB, 'pointerup', 2); // released under the tap threshold
  await sleep(200);
  check('s25b: tap keeps the recording running', dB.getElementById('recordBtn').textContent.includes('Stop'));
  pev(B.win, bigBtnB, 'pointerdown', 3); // second tap stops on press
  pev(B.win, bigBtnB, 'pointerup', 3);
  await sleep(400);
  check('s25b: second tap stopped + delivered', (B.win._clip || '').includes('Tap note.'), JSON.stringify(B.win._clip));

  // pointercancel (browser stole the pointer mid-hold) must behave as release
  B.batchText = 'Cancel note.';
  pev(B.win, bigBtnB, 'pointerdown', 4);
  await sleep(550);
  pev(B.win, bigBtnB, 'pointercancel', 4);
  await sleep(400);
  check('s25b: pointercancel never wedges the recording', (B.win._clip || '').includes('Cancel note.'), JSON.stringify(B.win._clip));

  // multi-touch: a second finger neither steals nor releases the press
  B.batchText = 'Multi note.';
  pev(B.win, bigBtnB, 'pointerdown', 5);
  await sleep(100);
  pev(B.win, bigBtnB, 'pointerdown', 6); // second finger lands
  pev(B.win, bigBtnB, 'pointerup', 6);   // and lifts
  await sleep(100);
  check('s25b: other fingers do not release the press', dB.getElementById('recordBtn').textContent.includes('Stop'));
  await sleep(350); // owning finger now past the tap threshold
  pev(B.win, bigBtnB, 'pointerup', 5);
  await sleep(400);
  check('s25b: owning finger release stops + delivers', (B.win._clip || '').includes('Multi note.'), JSON.stringify(B.win._clip));

  // The notes list replaced the peek strip: the newest note is the first card.
  // Append stays the DESKTOP's job for a plain paired take (this device is only
  // a mic), so a dictation delivers a SINGLE segment — never a locally-
  // accumulated note, which would double-append on the desktop. (Adding to a
  // note on the phone is a separate path that stays on the phone — s52.)
  const firstNoteB = () => (dB.querySelector('#bigNotes .bnote .bnote-text') || {}).textContent || '';
  check('s25b: the newest note heads the phone notes list', firstNoteB().includes('Multi note.'), firstNoteB());
  check('s25b: the old peek strip is gone', !dB.getElementById('bigPeek'));
  check('s25b: the record control is the floating button', !!dB.getElementById('bigBtn') && html.includes('#bigBtn {\n      position: fixed;'));
  B.batchText = 'Single seg.';
  pev(B.win, bigBtnB, 'pointerdown', 7);
  await sleep(550);
  pev(B.win, bigBtnB, 'pointerup', 7);
  await sleep(400);
  check('s25b: a joined dictation delivers a single segment (no local accumulation)', (B.win._clip || '').includes('Single seg.') && !(B.win._clip || '').includes('Multi note.'), JSON.stringify(B.win._clip));
  check('s25b: and it is its own note, not merged into the previous one', firstNoteB().trim() === 'Single seg.', firstNoteB());

  // relay outcome is part of the screen: a zero-listener ack reddens it even
  // though the local delivery already succeeded (and beeped done)
  B.deliverListeners = 0;
  B.batchText = 'Down note.';
  const vibesBeforeDown = B.vibes.length;
  pev(B.win, bigBtnB, 'pointerdown', 8);
  await sleep(550);
  pev(B.win, bigBtnB, 'pointerup', 8);
  await sleep(400);
  check('s25b: local delivery still landed', (B.win._clip || '').includes('Down note.'), JSON.stringify(B.win._clip));
  check('s25b: zero-listener ack is loud', statusB().includes('Desktop link is DOWN'), statusB());
  check('s25b: zero-listener ack reddens the screen', screenB() === 'fail', screenB());
  check('s25b: warn haptic accompanied the relay warning (warn pattern, not done/fail)', JSON.stringify(B.vibes[B.vibes.length - 1]) === '[90,90,90]', JSON.stringify(B.vibes.slice(vibesBeforeDown)));
  B.deliverListeners = 1;

  // no-capture slide-away: the finger slides off the button before lifting.
  // The release lands on <body>, so the button's own listeners never see it —
  // only the document-level backstop routes it to bigBtnRelease.
  B.batchText = 'Slide note.';
  pev(B.win, bigBtnB, 'pointerdown', 9);
  await sleep(550); // past HOTKEY_TAP_MS
  pev(B.win, dB.body, 'pointerup', 9); // release off the button
  await sleep(400);
  check('s25b: slide-off release caught by the document backstop', (B.win._clip || '').includes('Slide note.'), JSON.stringify(B.win._clip));
  check('s25b: slide-off release does not wedge the screen in REC', screenB() !== 'rec', screenB());
  B.batchText = 'After slide.';
  pev(B.win, bigBtnB, 'pointerdown', 10); // the cleared pointer id must not eat the next press
  await sleep(550);
  pev(B.win, bigBtnB, 'pointerup', 10);
  await sleep(400);
  check('s25b: next press after a slide-off works normally', (B.win._clip || '').includes('After slide.'), JSON.stringify(B.win._clip));

  // pointercancel UNDER the tap threshold: the release will never arrive
  // (gesture takeover) — it must stop the dictation, not convert it to a
  // toggle that leaves the mic open.
  B.batchText = 'Cancelled tap note.';
  pev(B.win, bigBtnB, 'pointerdown', 11);
  await sleep(150); // < HOTKEY_TAP_MS
  pev(B.win, bigBtnB, 'pointercancel', 11);
  await sleep(400);
  check('s25b: sub-threshold pointercancel stops the recording', dB.getElementById('recordBtn').textContent.includes('Start'));
  check('s25b: the cancelled dictation still delivered', (B.win._clip || '').includes('Cancelled tap note.'), JSON.stringify(B.win._clip));

  // a press queued during a finalize, then cancelled, must not auto-start a
  // session nobody is holding
  B.batchDelayMs = 400;
  B.batchText = 'CDF note.';
  pev(B.win, bigBtnB, 'pointerdown', 12);
  await sleep(450);
  pev(B.win, bigBtnB, 'pointerup', 12); // hold release -> slow upload (finishing)
  await sleep(100);
  pev(B.win, bigBtnB, 'pointerdown', 13); // queued during the finalize
  await sleep(100);
  pev(B.win, bigBtnB, 'pointercancel', 13); // and cancelled before it started
  B.batchDelayMs = 0;
  await sleep(600); // delivery + would-be queued start window
  check('s25b: cancelled queued press never auto-starts', dB.getElementById('recordBtn').textContent.includes('Start'));
  check('s25b: the slow note still delivered', (B.win._clip || '').includes('CDF note.'), JSON.stringify(B.win._clip));

  // F14 (CapsLock up) while a queued start is pending cancels it — a session
  // must never start after the last F14
  B.batchDelayMs = 400;
  B.batchText = 'F14 note.';
  pev(B.win, bigBtnB, 'pointerdown', 14);
  await sleep(450);
  pev(B.win, bigBtnB, 'pointerup', 14); // slow upload (finishing)
  await sleep(100);
  // NOTE: at this point the release is only 100 ms old, so the take is still in
  // its CAPTURE TAIL (recording is true, stopping is true — see s45). F14 must
  // still cancel the queued start there: a session starting after the last F14
  // would open a mic nobody is holding.
  dB.dispatchEvent(new B.win.KeyboardEvent('keydown', { code: 'F13' })); // queue
  dB.dispatchEvent(new B.win.KeyboardEvent('keydown', { code: 'F14' })); // CapsLock released
  B.batchDelayMs = 0;
  await sleep(900);
  check('s25b: F14 cancels a queued start (even during the capture tail)', dB.getElementById('recordBtn').textContent.includes('Start'));
  check('s25b: F14-cancelled flow still delivered the note', (B.win._clip || '').includes('F14 note.'), JSON.stringify(B.win._clip));

  // hold-through-delivery ghost: press queued during a finalize, the delivery
  // lands while the finger is STILL down, the release arrives in the queued-
  // start window — it must cancel the deferred start, not be erased by it
  B.batchDelayMs = 400;
  B.deliverFail = true; // relay failure -> err outcome -> long queued-start window
  B.batchText = 'Ghost note.';
  pev(B.win, bigBtnB, 'pointerdown', 15);
  await sleep(450);
  pev(B.win, bigBtnB, 'pointerup', 15); // slow upload starts
  await sleep(100);
  pev(B.win, bigBtnB, 'pointerdown', 16); // queued; finger stays down through the delivery
  await sleep(800); // delivery + relay failure land while holding
  pev(B.win, bigBtnB, 'pointerup', 16); // held release inside the queued-start window
  await sleep(1800); // past the deferred-start delay
  check('s25b: hold released after delivery cancels the queued start (no ghost mic)', dB.getElementById('recordBtn').textContent.includes('Start'));
  check('s25b: ghost-window note still delivered locally', (B.win._clip || '').includes('Ghost note.'), JSON.stringify(B.win._clip));
  check('s25b: relay failure stayed on screen', screenB() === 'fail', screenB());

  // queued TAP + relay failure: the failure gets screen time BEFORE the
  // queued session's REC paints over it, and the queued dictation still runs
  B.batchText = 'Redden note.';
  pev(B.win, bigBtnB, 'pointerdown', 17);
  await sleep(450);
  pev(B.win, bigBtnB, 'pointerup', 17); // slow upload (batchDelayMs still 400)
  await sleep(100);
  pev(B.win, bigBtnB, 'pointerdown', 18); // quick tap during the finalize: queue survives release
  pev(B.win, bigBtnB, 'pointerup', 18);
  await sleep(700); // delivery + relay failure done; queued start still pending (err delay)
  check('s25b: relay failure shown before the queued REC repaints', screenB() === 'fail' && dB.getElementById('recordBtn').textContent.includes('Start'), screenB());
  await sleep(1600); // err-delayed queued start fires
  check('s25b: queued dictation still starts after the failure beat', dB.getElementById('recordBtn').textContent.includes('Stop'));
  B.deliverFail = false;
  B.batchDelayMs = 0;
  B.batchText = 'After redden.';
  pev(B.win, bigBtnB, 'pointerdown', 19); // tap stops the queued session
  pev(B.win, bigBtnB, 'pointerup', 19);
  await sleep(400);
  check('s25b: queued session delivered cleanly', (B.win._clip || '').includes('After redden.'), JSON.stringify(B.win._clip));

  // no-speech outcome: the sentinel lands on the clipboard — the big screen
  // must read as a FAILURE, never as a success-family DONE. (A take over a
  // second: a shorter one that heard nothing is a quiet click, below.)
  B.batchText = '';
  pev(B.win, bigBtnB, 'pointerdown', 20);
  await sleep(1200);
  pev(B.win, bigBtnB, 'pointerup', 20);
  await sleep(400);
  check('s25b: no-speech outcome copies the sentinel', B.win._clip === '##DICTATION_FAILED##', JSON.stringify(B.win._clip));
  check('s25b: sentinel outcome reddens the screen', screenB() === 'fail', screenB());
  check('s25b: headline never claims DONE on a sentinel outcome', dB.getElementById('bigState').textContent === 'FAILED', dB.getElementById('bigState').textContent);
  // A half-second hold that brought no words back is a click (2026-11-22):
  // the sentinel is still copied, but the screen is not painted FAILED.
  B.win._clip = '';
  pev(B.win, bigBtnB, 'pointerdown', 120);
  await sleep(550);
  pev(B.win, bigBtnB, 'pointerup', 120);
  await sleep(400);
  check('s25b: a half-second hold with no words still copies the sentinel', B.win._clip === '##DICTATION_FAILED##', JSON.stringify(B.win._clip));
  check('s25b: ...but the screen is not painted as a failure', screenB() !== 'fail' && screenB() !== 'alarm', screenB());
  check('s25b: ...and the headline claims neither DONE nor FAILED', !/DONE|FAILED/.test(dB.getElementById('bigState').textContent), dB.getElementById('bigState').textContent);
  B.batchText = 'Big note.';

  // settings stay reachable behind the existing sections
  dB.getElementById('bigSettingsBtn').click();
  check('s25b: Settings reveals the normal layout', dB.body.classList.contains('bigbtn-settings'));
  check('s25b: settings view CSS reveals the normal grid', html.includes('body.bigbtn.bigbtn-settings main > .grid { display: grid; }'));
  dB.getElementById('bigReturnBtn').click();
  check('s25b: Back returns to the button', !dB.body.classList.contains('bigbtn-settings'));

  // per-device override: "never" wins over an active join, and persists
  dB.getElementById('bigButtonMode').value = 'never';
  dB.getElementById('bigButtonMode').dispatchEvent(new B.win.Event('change', { bubbles: true }));
  check('s25b: override "never" wins over the join', !dB.body.classList.contains('bigbtn'), dB.body.className);
  await sleep(400); // debounced settings save
  check('s25b: override persisted as an additive v9 field', JSON.parse(B.win.localStorage.getItem('scribe_v2_settings_v9')).bigButtonMode === 'never');
  dB.getElementById('bigButtonMode').value = 'joined';
  dB.getElementById('bigButtonMode').dispatchEvent(new B.win.Event('change', { bubbles: true }));
  check('s25b: back to "joined" restores the layout', dB.body.classList.contains('bigbtn'));

  // batch upload failure on the big screen: the upload window must render
  // WORKING…, never a stale green DONE flash, before the red failure lands.
  B.batchFail = true;
  B.batchDelayMs = 250; // hold the upload open so the busy window is observable
  pev(B.win, bigBtnB, 'pointerdown', 21); // quick tap toggles on
  pev(B.win, bigBtnB, 'pointerup', 21);
  await sleep(120);
  pev(B.win, bigBtnB, 'pointerdown', 22); // tap off -> stop -> upload
  pev(B.win, bigBtnB, 'pointerup', 22);
  await sleep(100); // upload in flight (batchDelayMs not yet elapsed)
  check('s25b: upload window renders WORKING, not a stale success', screenB() === 'busy', screenB());
  await sleep(650); // the 150 ms capture tail, then the 250 ms upload: the failure lands
  check('s25b: failed upload lands on the red screen', screenB() === 'fail', screenB());
  check('s25b: no-text upload failure copies the sentinel', B.win._clip === '##DICTATION_FAILED##', JSON.stringify(B.win._clip));
  B.batchFail = false;
  B.batchDelayMs = 0;

  // ---- Leg C: the QR /?join= boot path lands in the big button ----
  const C = mkBigDom({ url: 'https://dictation.test/?join=btn789' });
  await sleep(100);
  const dC = C.dom.window.document;
  check('s25c: /?join= boot lands in the big-button layout', dC.body.classList.contains('bigbtn'), dC.body.className);
  check('s25c: scanned code joined + shown', dC.getElementById('bigJoinedBadge').textContent.includes('BTN789'), dC.getElementById('bigJoinedBadge').textContent);

  // ---- Leg D: override boots — "always" without a join, "never" despite one ----
  const D1 = mkBigDom({ settings: { bigButtonMode: 'always' } });
  await sleep(100);
  const dD1 = D1.dom.window.document;
  check('s25d: "always" boots into the big button with no join (solo phone)', dD1.body.classList.contains('bigbtn'), dD1.body.className);
  check('s25d: no Leave button without a join', dD1.getElementById('bigLeaveBtn').style.display === 'none');
  const D2 = mkBigDom({ settings: { bigButtonMode: 'never', joinedSessionCode: 'XYZ111' } });
  await sleep(100);
  check('s25d: persisted "never" beats a persisted join at boot', !D2.dom.window.document.body.classList.contains('bigbtn'), D2.dom.window.document.body.className);

  // ---- Leg E: joined phone whose LOCAL clipboard is denied (iOS refuses
  // writes outside a user gesture). The deliverable is the DESKTOP clipboard
  // via the relay — a denied local copy on an otherwise-clean outcome must
  // defer to the relay ack, not brand the dictation a false FAILED. ----
  const E = mkBigDom({ settings: { joinedSessionCode: 'IOSPHN' } });
  await sleep(100);
  const dE = E.dom.window.document;
  const bigBtnE = dE.getElementById('bigBtn');
  const screenE = () => dE.getElementById('bigUi').getAttribute('data-screen');
  const statusE = () => dE.getElementById('status').textContent;
  E.clipFail = true;
  dE.getElementById('apiKey').value = 'test-key';
  dE.getElementById('sonioxKey').value = 'test-skey';

  // clean dictation, desktop listening: the relay ack announces the outcome
  E.batchText = 'Relay note.';
  const vibesE1 = E.vibes.length;
  pev(E.win, bigBtnE, 'pointerdown', 1);
  await sleep(550);
  pev(E.win, bigBtnE, 'pointerup', 1);
  await sleep(400);
  check('s25e: local-copy denial with a live desktop is NOT a failure', !statusE().includes('FAILED'), statusE());
  check('s25e: relay ack announces the desktop delivery', statusE().includes('Delivered to the desktop'), statusE());
  check('s25e: screen lands green', screenE() === 'ok', screenE());
  check('s25e: done haptic closes the dictation', JSON.stringify(E.vibes[E.vibes.length - 1]) === '[40,60,40]', JSON.stringify(E.vibes.slice(vibesE1)));
  check('s25e: no fail haptic anywhere in the clean flow', !E.vibes.slice(vibesE1).some((v) => JSON.stringify(v) === '[220,90,220]'), JSON.stringify(E.vibes.slice(vibesE1)));
  check('s25e: phone clipboard genuinely untouched', E.win._clip === undefined, JSON.stringify(E.win._clip));

  // desktop gone: the zero-listener ack stays a loud red failure (no done cue)
  E.deliverListeners = 0;
  E.batchText = 'Down note.';
  const vibesE2 = E.vibes.length;
  pev(E.win, bigBtnE, 'pointerdown', 2);
  await sleep(550);
  pev(E.win, bigBtnE, 'pointerup', 2);
  await sleep(400);
  check('s25e: zero-listener ack still fails loudly', statusE().includes('Desktop link is DOWN') && screenE() === 'fail', statusE() + ' / ' + screenE());
  check('s25e: warn haptic, and never a done cue', JSON.stringify(E.vibes[E.vibes.length - 1]) === '[90,90,90]' && !E.vibes.slice(vibesE2).some((v) => JSON.stringify(v) === '[40,60,40]'), JSON.stringify(E.vibes.slice(vibesE2)));
  E.deliverListeners = 1;

  // relay hard failure: red + fail cue
  E.deliverFail = true;
  E.batchText = 'Failed relay note.';
  pev(E.win, bigBtnE, 'pointerdown', 3);
  await sleep(550);
  pev(E.win, bigBtnE, 'pointerup', 3);
  await sleep(400);
  check('s25e: relay failure stays a loud red failure', statusE().includes('Desktop relay FAILED') && screenE() === 'fail', statusE() + ' / ' + screenE());
  check('s25e: fail haptic closes the relay failure', JSON.stringify(E.vibes[E.vibes.length - 1]) === '[220,90,220]', JSON.stringify(E.vibes.slice(vibesE2)));
  E.deliverFail = false;

  // NOT joined: the local clipboard IS the deliverable again — a denied copy
  // stays the loud failure it always was
  dE.getElementById('phoneLeaveBtn').click();
  await sleep(20);
  E.batchText = 'Solo note.';
  dE.getElementById('recordBtn').click();
  await sleep(120);
  dE.getElementById('recordBtn').click();
  await sleep(400);
  check('s25e: unjoined denied copy is still a loud failure', statusE().includes('clipboard copy FAILED') && dE.getElementById('status').className.includes('err'), statusE());
  check('s25e: unjoined denied copy fail-beeps', JSON.stringify(E.vibes[E.vibes.length - 1]) === '[220,90,220]', JSON.stringify(E.vibes[E.vibes.length - 1]));

  // ---- Leg E2 (one-beep regression): a joined device whose LOCAL copy
  // SUCCEEDS (an Android phone, or a desktop joined to another desktop) must
  // STILL defer the outcome cue to the relay. A local doneBeep fired before the
  // relay would be a SECOND beep — and a doneBeep on a relay that then fails
  // would sound like success on a degraded outcome. Exactly ONE outcome cue per
  // dictation regardless of the relay result. (Outcome haptics: done=[40,60,40],
  // warn=[90,90,90], fail=[220,90,220]; the start=30 cue is filtered out.) ----
  const E2 = mkBigDom({ settings: { joinedSessionCode: 'ANDPHN' } });
  await sleep(100);
  const dE2 = E2.dom.window.document;
  const bigBtnE2 = dE2.getElementById('bigBtn');
  const screenE2 = () => dE2.getElementById('bigUi').getAttribute('data-screen');
  const statusE2 = () => dE2.getElementById('status').textContent;
  dE2.getElementById('apiKey').value = 'test-key';
  dE2.getElementById('sonioxKey').value = 'test-skey';
  const outcomes = (vibes) => vibes.filter((v) => { const s = JSON.stringify(v); return s === '[40,60,40]' || s === '[90,90,90]' || s === '[220,90,220]'; });
  // local copy SUCCEEDS here (E2.clipFail stays false) — the bug only shows when
  // the local copy did NOT already get short-circuited by an iOS denial.

  // zero-listener relay + a working local copy: ONE cue (warn), never a done
  E2.deliverListeners = 0;
  E2.batchText = 'Android down note.';
  const vE2a = E2.vibes.length;
  pev(E2.win, bigBtnE2, 'pointerdown', 1);
  await sleep(550);
  pev(E2.win, bigBtnE2, 'pointerup', 1);
  await sleep(400);
  check('s25e2: the local copy genuinely succeeded', (E2.win._clip || '').includes('Android down note.'), JSON.stringify(E2.win._clip));
  check('s25e2: zero-listener still fails loudly (relay owns the cue)', statusE2().includes('Desktop link is DOWN') && screenE2() === 'fail', statusE2() + ' / ' + screenE2());
  check('s25e2: EXACTLY ONE outcome cue and it is the warn (no local doneBeep double)', outcomes(E2.vibes.slice(vE2a)).length === 1 && JSON.stringify(outcomes(E2.vibes.slice(vE2a))[0]) === '[90,90,90]', JSON.stringify(E2.vibes.slice(vE2a)));

  // hard relay POST failure + a working local copy: ONE cue (fail), never a done
  E2.deliverListeners = 1;
  E2.deliverFail = true;
  E2.batchText = 'Android fail note.';
  const vE2b = E2.vibes.length;
  pev(E2.win, bigBtnE2, 'pointerdown', 2);
  await sleep(550);
  pev(E2.win, bigBtnE2, 'pointerup', 2);
  await sleep(400);
  check('s25e2: relay POST failure is EXACTLY ONE fail cue (no local doneBeep double)', outcomes(E2.vibes.slice(vE2b)).length === 1 && JSON.stringify(outcomes(E2.vibes.slice(vE2b))[0]) === '[220,90,220]', JSON.stringify(E2.vibes.slice(vE2b)));
  E2.deliverFail = false;

  // happy path + a working local copy: still ONE cue (done from the relay ack)
  E2.batchText = 'Android ok note.';
  const vE2c = E2.vibes.length;
  pev(E2.win, bigBtnE2, 'pointerdown', 3);
  await sleep(550);
  pev(E2.win, bigBtnE2, 'pointerup', 3);
  await sleep(400);
  check('s25e2: a delivered relay is EXACTLY ONE done cue', outcomes(E2.vibes.slice(vE2c)).length === 1 && JSON.stringify(outcomes(E2.vibes.slice(vE2c))[0]) === '[40,60,40]', JSON.stringify(E2.vibes.slice(vE2c)));
  check('s25e2: the relay ack announced the desktop delivery', statusE2().includes('Delivered to the desktop'), statusE2());

  // ---- Leg F: persistent keep-awake on the phone surface. iOS reclaims the
  // mic on screen auto-lock, so the big-button surface holds a screen wake lock
  // the WHOLE time it is up — acquired on entry, NOT released after a delivery
  // (unlike a plain desktop), re-acquired when the page returns from hidden
  // (the OS drops it on hide), and released only on Leave. This is the fix for
  // "iOS keeps killing the mic between takes". ----
  const F = mkBigDom({ settings: { joinedSessionCode: 'AWAKE1' } });
  await sleep(100);
  const dF = F.dom.window.document;
  const bigBtnF = dF.getElementById('bigBtn');
  check('s25f: wake lock acquired on entering the phone surface', F.wakeHeld === true && F.wakeAcquires >= 1, F.wakeHeld + '/' + F.wakeAcquires);
  dF.getElementById('apiKey').value = 'test-key';
  dF.getElementById('sonioxKey').value = 'test-skey';
  F.batchText = 'Awake note.';
  pev(F.win, bigBtnF, 'pointerdown', 1);
  await sleep(550);
  pev(F.win, bigBtnF, 'pointerup', 1);
  await sleep(400);
  check('s25f: dictation delivered to the desktop', F.fetches.some((f) => f.url.includes('/deliver')), JSON.stringify(F.fetches.map((f) => f.url)));
  check('s25f: wake lock STILL held after delivery (no cold mic between takes)', F.wakeHeld === true, F.wakeHeld);
  // Simulate the OS auto-releasing the lock while the page was hidden, then
  // returning to the foreground: the visibilitychange handler must re-acquire it.
  F.lastWake.released = true; F.wakeHeld = false;
  dF.dispatchEvent(new F.win.Event('visibilitychange'));
  await sleep(40);
  check('s25f: returning to the surface re-acquires the dropped lock', F.wakeHeld === true && F.lastWake.released === false, F.wakeHeld);
  // Leave reverts the layout and drops the keep-awake.
  dF.getElementById('bigLeaveBtn').click();
  await sleep(40);
  check('s25f: Leave releases the wake lock', F.wakeHeld === false && !dF.body.classList.contains('bigbtn'), F.wakeHeld + '/' + dF.body.className);
}

// ===== Scenario 26: front-and-center phone pairing (QR overlay + join handshake) =====
// The desktop's prominent "Pair a phone" button opens a big-QR overlay that
// auto-closes when a phone joins (the phone_join ping relayed through the room),
// with the first delivery as a fallback. The phone notifies the desktop on join.
console.log('--- scenario 26: phone pairing overlay ---');
{
  // ---- Desktop: "Pair a phone" opens the overlay; phone_join closes it ----
  const socks26 = [];
  const dom26 = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve({ getTracks: () => [{ readyState: 'live', stop() {}, addEventListener() {} }], getAudioTracks: () => [{ readyState: 'live', enabled: true, stop() {}, addEventListener() {} }] }), addEventListener: () => {} };
      win.fetch = () => Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') });
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() {} stop() {} };
      const SockClass = class extends MockWS { constructor(url) { super(url); socks26.push(this); } };
      SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
      win.WebSocket = SockClass;
    },
  });
  await sleep(80);
  const doc26 = dom26.window.document;
  const pairBtn = doc26.getElementById('pairPhoneBtn');
  const overlay26 = doc26.getElementById('pairOverlay');
  check('s26: a prominent "Pair a phone" button lives on the primary card (not buried in Options)', !!pairBtn && doc26.querySelector('section.card').contains(pairBtn), pairBtn ? pairBtn.textContent : 'missing');

  pairBtn.click(); // start a session + open the overlay
  await sleep(20);
  const sock26 = socks26.find((s) => s.url.includes('/api/session/'));
  check('s26: opening the overlay starts a phone session (listener socket)', !!sock26);
  const code26 = sock26 ? sock26.url.split('/api/session/')[1] : '';
  check('s26: the overlay is shown front-and-center', overlay26.classList.contains('show'));
  check('s26: the overlay renders a QR svg', !!doc26.getElementById('pairQr').querySelector('svg'));
  check('s26: the overlay shows the 6-char session code', doc26.getElementById('pairCode').textContent === code26 && code26.length === 6, doc26.getElementById('pairCode').textContent);
  sock26.open();
  await sleep(10);

  // a phone_join handshake closes the overlay and flips the button to paired
  sock26.msg({ message_type: 'phone_join' });
  await sleep(20);
  check('s26: a phone_join closes the overlay', !overlay26.classList.contains('show'));
  check('s26: the button reflects the paired state', pairBtn.textContent.toLowerCase().includes('paired'), pairBtn.textContent);
  check('s26: a join announces the pairing', doc26.getElementById('status').textContent.includes('paired'), doc26.getElementById('status').textContent);

  // re-open then End session tears it all down
  pairBtn.click();
  await sleep(10);
  check('s26: re-opening shows the overlay again', overlay26.classList.contains('show'));
  doc26.getElementById('pairEndBtn').click();
  await sleep(10);
  check('s26: End session hides the overlay', !overlay26.classList.contains('show'));
  check('s26: End session closes the room socket', sock26.closed);

  // ---- Fallback: with no phone_join, the first delivery closes the overlay ----
  const socks26b = [];
  const dom26b = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve({ getTracks: () => [{ readyState: 'live', stop() {}, addEventListener() {} }], getAudioTracks: () => [{ readyState: 'live', enabled: true, stop() {}, addEventListener() {} }] }), addEventListener: () => {} };
      win.fetch = () => Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') });
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() {} stop() {} };
      const SockClass = class extends MockWS { constructor(url) { super(url); socks26b.push(this); } };
      SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
      win.WebSocket = SockClass;
    },
  });
  await sleep(80);
  const doc26b = dom26b.window.document;
  const overlay26b = doc26b.getElementById('pairOverlay');
  doc26b.getElementById('pairPhoneBtn').click();
  await sleep(20);
  const sock26b = socks26b.find((s) => s.url.includes('/api/session/'));
  sock26b.open();
  await sleep(10);
  check('s26b: overlay open, no join ping yet', overlay26b.classList.contains('show'));
  sock26b.msg({ message_type: 'phone_delivery', text: 'First note.', delivery_id: 'pj1' });
  await sleep(20);
  check('s26b: the first delivery closes the overlay (join-ping fallback)', !overlay26b.classList.contains('show'));

  // ---- Phone: joining POSTs a phone_join ping so the desktop overlay closes ----
  const fetch26p = [];
  const dom26p = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve({ getTracks: () => [{ readyState: 'live', stop() {}, addEventListener() {} }], getAudioTracks: () => [{ readyState: 'live', enabled: true, stop() {}, addEventListener() {} }] }), addEventListener: () => {} };
      win.fetch = (url, opts) => { fetch26p.push({ url: String(url), opts: opts || {} }); return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') }); };
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() {} stop() {} };
      const SockClass = class extends MockWS { constructor(url) { super(url); } };
      SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
      win.WebSocket = SockClass;
    },
  });
  await sleep(80);
  const doc26p = dom26p.window.document;
  doc26p.getElementById('phoneJoinInput').value = 'PAIR99';
  doc26p.getElementById('phoneJoinBtn').click();
  await sleep(20);
  const joinPing = fetch26p.find((c) => c.url.includes('/api/session/PAIR99/deliver') && c.opts && c.opts.method === 'POST' && String(c.opts.body).includes('phone_join'));
  check('s26p: joining POSTs a phone_join ping so the desktop overlay can close', !!joinPing, fetch26p.map((c) => c.url.replace('https://dictation.test', '')).join(','));

  // ---- 26d: the PHONE side is named too. The same page serves both ends of
  // the link, so a user on the phone used to see only "Pair a phone" and read
  // it backwards. A "Pair to a desktop" twin on the primary card opens a code
  // card that joins through the SAME path as the Options row; the big-button
  // top row carries it too (a solo phone on the "always" override has no other
  // way to reach a desktop — the overlay covers the card). ----
  const mk26d = (settings) => new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve({ getTracks: () => [{ readyState: 'live', stop() {}, addEventListener() {} }], getAudioTracks: () => [{ readyState: 'live', enabled: true, stop() {}, addEventListener() {} }] }), addEventListener: () => {} };
      win._fetches = [];
      win.fetch = (url, opts) => { win._fetches.push({ url: String(url), opts: opts || {} }); return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') }); };
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() {} stop() {} };
      const SockClass = class extends MockWS { constructor(url) { super(url); } };
      SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
      win.WebSocket = SockClass;
      if (settings) win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify(settings));
    },
  });
  const dom26d = mk26d(null);
  await sleep(80);
  const doc26d = dom26d.window.document;
  const pairDesk = doc26d.getElementById('pairDesktopBtn');
  const joinOv = doc26d.getElementById('joinOverlay');
  check('s26d: a "Pair to a desktop" button sits beside "Pair a phone" on the primary card', !!pairDesk && doc26d.querySelector('section.card').contains(pairDesk) && pairDesk.textContent.includes('Pair to a desktop'), pairDesk ? pairDesk.textContent : 'missing');
  check('s26d: the join card is hidden until asked for', !!joinOv && !joinOv.classList.contains('show'));
  pairDesk.click();
  check('s26d: "Pair to a desktop" opens the join card', joinOv.classList.contains('show'));
  check('s26d: the join card tells the phone user to look for "Pair a phone" on the desktop', doc26d.getElementById('joinInstr').textContent.includes('Pair a phone'), doc26d.getElementById('joinInstr').textContent);
  // A bad code is refused in the card (loud, inline) and nothing joins.
  // Codes are exactly 6 characters: a 5-character typo used to "pair" the
  // phone to a room nobody listens to (the old check accepted >= 4).
  doc26d.getElementById('joinCodeInput').value = 'ABC12';
  doc26d.getElementById('joinGoBtn').click();
  await sleep(10);
  check('s26d: a 5-character typo is refused inline and does not join', joinOv.classList.contains('show') && doc26d.getElementById('joinStatus').className === 'err' && !doc26d.body.classList.contains('bigbtn') && !JSON.parse(dom26d.window.localStorage.getItem('scribe_v2_settings_v9') || '{}').joinedSessionCode, doc26d.getElementById('joinStatus').textContent);
  doc26d.getElementById('joinCodeInput').value = 'desk42'; // lower-case: normalised like the Options row
  doc26d.getElementById('joinGoBtn').click();
  await sleep(30);
  check('s26d: a good code joins through the normal path (big-button layout + persisted join)', doc26d.body.classList.contains('bigbtn') && JSON.parse(dom26d.window.localStorage.getItem('scribe_v2_settings_v9')).joinedSessionCode === 'DESK42', doc26d.body.className);
  check('s26d: the join card closes on a successful join', !joinOv.classList.contains('show'));
  check('s26d: pairing does NOT paint the big screen DONE (DONE means a delivered dictation)', doc26d.getElementById('bigUi').getAttribute('data-screen') === 'idle', doc26d.getElementById('bigUi').getAttribute('data-screen'));
  check('s26d: the Options "Join desktop" row mirrors the join made from the card', doc26d.getElementById('phoneJoinInput').value === 'DESK42' && doc26d.getElementById('phoneJoinBadge').style.display !== 'none', doc26d.getElementById('phoneJoinInput').value);
  const joinPing26d = dom26d.window._fetches.find((c) => c.url.includes('/api/session/DESK42/deliver') && String(c.opts.body).includes('phone_join'));
  check('s26d: the card join POSTs the phone_join ping like the Options row', !!joinPing26d);
  check('s26d: the card button reads as paired, naming the desktop code', pairDesk.textContent.includes('Paired to desktop') && pairDesk.textContent.includes('DESK42'), pairDesk.textContent);
  check('s26d: the big-button badge says "Paired to desktop <code>"', doc26d.getElementById('bigJoinedBadge').textContent.includes('Paired · DESK42'), doc26d.getElementById('bigJoinedBadge').textContent);
  check('s26d: while joined the big-button top row hides "Pair to a desktop" and shows Leave', doc26d.getElementById('bigPairBtn').style.display === 'none' && doc26d.getElementById('bigLeaveBtn').style.display !== 'none');
  // Reopening the card while joined offers Leave; leaving there is the normal leave.
  pairDesk.click();
  check('s26d: reopened while joined, the card offers "Leave this desktop"', joinOv.classList.contains('show') && doc26d.getElementById('joinLeaveBtn').style.display !== 'none' && doc26d.getElementById('joinStatus').textContent.includes('DESK42'), doc26d.getElementById('joinStatus').textContent);
  doc26d.getElementById('joinLeaveBtn').click();
  await sleep(10);
  check('s26d: "Leave this desktop" leaves (normal layout, join cleared, card closed, button back to "Pair to a desktop")',
    !doc26d.body.classList.contains('bigbtn') && !JSON.parse(dom26d.window.localStorage.getItem('scribe_v2_settings_v9')).joinedSessionCode && !joinOv.classList.contains('show') && pairDesk.textContent === '🖥 Pair to a desktop',
    doc26d.body.className + ' | ' + pairDesk.textContent);

  // Solo big-button phone (override "always", not joined): the top row must
  // carry the way to a desktop, and it must open the SAME card ABOVE the overlay.
  const dom26s = mk26d({ bigButtonMode: 'always' });
  await sleep(80);
  const doc26s = dom26s.window.document;
  const bigPair = doc26s.getElementById('bigPairBtn');
  check('s26s: a solo big-button phone shows "Pair to a desktop" in the top row (and no Leave)', doc26s.body.classList.contains('bigbtn') && bigPair.style.display !== 'none' && bigPair.textContent.includes('Pair to a desktop') && doc26s.getElementById('bigLeaveBtn').style.display === 'none', bigPair.textContent);
  check('s26s: the solo badge says notes stay on this device', doc26s.getElementById('bigJoinedBadge').textContent.includes('Not paired'), doc26s.getElementById('bigJoinedBadge').textContent);
  bigPair.click();
  const joinOvS = doc26s.getElementById('joinOverlay');
  check('s26s: the top-row button opens the join card over the big-button surface', joinOvS.classList.contains('show') && dom26s.window.getComputedStyle(joinOvS).display !== 'none', dom26s.window.getComputedStyle(joinOvS).display);
  doc26s.getElementById('joinCodeInput').value = 'SOLO77';
  doc26s.getElementById('joinGoBtn').click();
  await sleep(30);
  check('s26s: joining from the top row pairs the solo phone (Leave shown, Pair hidden, badge names the code)', JSON.parse(dom26s.window.localStorage.getItem('scribe_v2_settings_v9')).joinedSessionCode === 'SOLO77' && bigPair.style.display === 'none' && doc26s.getElementById('bigLeaveBtn').style.display !== 'none' && doc26s.getElementById('bigJoinedBadge').textContent.includes('SOLO77'), doc26s.getElementById('bigJoinedBadge').textContent);
  doc26s.getElementById('bigLeaveBtn').click();
  await sleep(10);
  check('s26s: Leave on the solo phone stays on the big button (override) and brings "Pair to a desktop" back', doc26s.body.classList.contains('bigbtn') && bigPair.style.display !== 'none' && doc26s.getElementById('bigLeaveBtn').style.display === 'none');

  // ---- 26L: the link's state is TOLD, both ways. (1) A phone that leaves
  // POSTs phone_leave, and the desktop drops "Phone paired ✓" (it used to stay
  // lit over a phone that was gone). (2) A listener socket that drops and
  // reconnects CLEARS the red "link dropped" alarm (it used to stay FAILED
  // until an unrelated status overwrote it). (3) A running-but-unpaired
  // session is visible on the card as "Waiting for phone · CODE". ----
  const domL = mk26d(null);
  await sleep(80);
  const docL = domL.window.document;
  // Phone side: Leave POSTs phone_leave with the code it is leaving.
  docL.getElementById('pairDesktopBtn').click(); // opening the card resets the field — type after
  docL.getElementById('joinCodeInput').value = 'LEAVE1';
  docL.getElementById('joinGoBtn').click();
  await sleep(20);
  docL.getElementById('bigLeaveBtn').click();
  await sleep(20);
  const leavePing = domL.window._fetches.find((c) => c.url.includes('/api/session/LEAVE1/deliver') && String(c.opts.body).includes('phone_leave'));
  check('s26L: leaving POSTs a phone_leave ping to the code it is leaving', !!leavePing, domL.window._fetches.map((c) => c.url.replace('https://dictation.test', '') + ':' + String(c.opts.body)).join(' | ').slice(0, 300));
  check('s26L: Leave does not paint the phone screen DONE', docL.getElementById('bigUi').getAttribute('data-screen') !== 'ok', docL.getElementById('bigUi').getAttribute('data-screen'));

  // Desktop side.
  const socksLD = [];
  const domLD = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve({ getTracks: () => [{ readyState: 'live', stop() {}, addEventListener() {} }], getAudioTracks: () => [{ readyState: 'live', enabled: true, stop() {}, addEventListener() {} }] }), addEventListener: () => {} };
      win.fetch = () => Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1,"deliveries":[]}') });
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() {} stop() {} };
      const SockClass = class extends MockWS { constructor(url) { super(url); socksLD.push(this); } };
      SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
      win.WebSocket = SockClass;
    },
  });
  await sleep(80);
  const docLD = domLD.window.document;
  const pairBtnLD = docLD.getElementById('pairPhoneBtn');
  const statusLD = () => docLD.getElementById('status').textContent;
  const clsLD = () => docLD.getElementById('status').className;
  pairBtnLD.click();
  await sleep(20);
  const sockLD = socksLD[0];
  sockLD.open();
  await sleep(10);
  check('s26L: a running-but-unpaired session shows "Waiting for phone · CODE" on the card', /Waiting for phone · [A-Z0-9]{6}/.test(pairBtnLD.textContent), pairBtnLD.textContent);
  check('s26L: the overlay\'s hide button says the session keeps waiting (not "Done")', /keep waiting/i.test(docLD.getElementById('pairDoneBtn').textContent), docLD.getElementById('pairDoneBtn').textContent);
  sockLD.msg({ message_type: 'phone_join' });
  await sleep(20);
  check('s26L: phone_join pairs', pairBtnLD.textContent.includes('paired'), pairBtnLD.textContent);
  sockLD.msg({ message_type: 'phone_leave' });
  await sleep(20);
  check('s26L: phone_leave drops the paired cue on the desktop', !pairBtnLD.textContent.includes('paired') && pairBtnLD.textContent.includes('Waiting for phone'), pairBtnLD.textContent);
  check('s26L: and says so (warn, names the code as still open)', clsLD().includes('warn') && /phone left/i.test(statusLD()) && /stays open/.test(statusLD()), clsLD() + ' / ' + statusLD());
  check('s26L: a repeat phone_leave with nothing paired is a silent no-op', (() => { const before = statusLD(); sockLD.msg({ message_type: 'phone_leave' }); return statusLD() === before; })());
  // Link drop -> red + LINK DOWN title; reconnect -> cleared.
  sockLD.serverClose();
  await sleep(20);
  check('s26L: a dropped listener socket is loud', clsLD().includes('err') && /link dropped/i.test(statusLD()), clsLD() + ' / ' + statusLD());
  check('s26L: the tab title names the LINK, not a failed dictation', docLD.title.includes('LINK DOWN'), docLD.title);
  await sleep(1100); // reconnect backoff floor is 1 s
  const sockLD2 = socksLD[socksLD.length - 1];
  check('s26L: a reconnect socket opened', socksLD.length >= 2 && sockLD2 !== sockLD, String(socksLD.length));
  sockLD2.open();
  await sleep(20);
  check('s26L: reconnecting CLEARS the red (no stale FAILED over a working link)', !clsLD().includes('err') && /link restored/i.test(statusLD()), clsLD() + ' / ' + statusLD());
  check('s26L: and the title is back to normal', !docLD.title.includes('LINK DOWN') && !docLD.title.includes('FAILED'), docLD.title);
  check('s26L: a healed link is not reported as a DONE dictation', !clsLD().includes('ok'), clsLD());
}

// ===== Scenario 26r: desktop "phone is recording" indicator =====
// A paired phone fires a relayed-but-unbuffered phone_recording ping on capture
// start/stop; the desktop reflects it as a live indicator (recording ->
// transcribing -> cleared on delivery). The phone POSTs the ping only when
// joined.
console.log('--- scenario 26r: phone-recording indicator ---');
{
  // ---- Desktop: phone_recording start/stop drives the badge; delivery clears it ----
  const socks26r = [];
  const dom26r = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve({ getTracks: () => [{ readyState: 'live', stop() {}, addEventListener() {} }], getAudioTracks: () => [{ readyState: 'live', enabled: true, stop() {}, addEventListener() {} }] }), addEventListener: () => {} };
      win.fetch = () => Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') });
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() {} stop() {} };
      const SockClass = class extends MockWS { constructor(url) { super(url); socks26r.push(this); } };
      SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
      win.WebSocket = SockClass;
    },
  });
  await sleep(80);
  const doc26r = dom26r.window.document;
  const badge26r = doc26r.getElementById('phoneRecBadge');
  const status26r = () => doc26r.getElementById('status').textContent;
  check('s26r: the indicator lives on the primary card and starts hidden', !!badge26r && doc26r.querySelector('section.card').contains(badge26r) && badge26r.style.display === 'none', badge26r ? badge26r.style.display : 'missing');

  doc26r.getElementById('pairPhoneBtn').click(); // start a session + listener socket
  await sleep(20);
  const sock26r = socks26r.find((s) => s.url.includes('/api/session/'));
  sock26r.open();
  await sleep(10);

  sock26r.msg({ message_type: 'phone_recording', state: 'start' });
  await sleep(10);
  check('s26r: a phone_recording start shows the recording indicator', badge26r.style.display !== 'none' && badge26r.className === 'rec' && badge26r.textContent.toLowerCase().includes('recording'), badge26r.textContent + ' / ' + badge26r.className);
  check('s26r: a recording start is announced on the status line', status26r().toLowerCase().includes('recording'), status26r());

  sock26r.msg({ message_type: 'phone_recording', state: 'stop' });
  await sleep(10);
  check('s26r: a phone_recording stop flips to the transcribing state', badge26r.style.display !== 'none' && badge26r.className === 'xcribe' && badge26r.textContent.toLowerCase().includes('transcrib'), badge26r.textContent + ' / ' + badge26r.className);

  sock26r.msg({ message_type: 'phone_delivery', text: 'Indicator note.', delivery_id: 'ri1' });
  await sleep(20);
  check('s26r: the delivery clears the indicator', badge26r.style.display === 'none', badge26r.style.display);
  check('s26r: the delivered text reaches the clipboard', (dom26r.window._clip || '').includes('Indicator note.'), dom26r.window._clip);

  // A recording start that arrives before any join still pairs (acts like phone_join).
  sock26r.msg({ message_type: 'phone_recording', state: 'start' });
  await sleep(10);
  check('s26r: a recording ping proves a phone is on the link (pairs the button)', doc26r.getElementById('pairPhoneBtn').textContent.toLowerCase().includes('paired'), doc26r.getElementById('pairPhoneBtn').textContent);

  // Ending the session tears the indicator down.
  doc26r.getElementById('phoneStopBtn') && doc26r.getElementById('phoneStopBtn').click();
  await sleep(10);
  check('s26r: ending the session hides the indicator', badge26r.style.display === 'none', badge26r.style.display);

  // ---- Phone: recording POSTs phone_recording start (only when joined) ----
  const fetch26rp = [];
  const dom26rp = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve({ getTracks: () => [{ readyState: 'live', stop() {}, addEventListener() {} }], getAudioTracks: () => [{ readyState: 'live', enabled: true, stop() {}, addEventListener() {} }] }), addEventListener: () => {} };
      win.fetch = (url, opts) => {
        fetch26rp.push({ url: String(url), opts: opts || {} });
        if (String(url).includes('/deliver')) return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') });
        return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"text":"Phone note."}') });
      };
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() { this.state = 'recording'; } stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new win.Uint8Array(2048)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); } };
      const SockClass = class extends MockWS { constructor(url) { super(url); } };
      SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
      win.WebSocket = SockClass;
    },
  });
  await sleep(80);
  const doc26rp = dom26rp.window.document;
  doc26rp.getElementById('phoneJoinInput').value = 'RECIND';
  doc26rp.getElementById('phoneJoinBtn').click();
  doc26rp.getElementById('apiKey').value = 'test-key';
  doc26rp.getElementById('recordBtn').click(); // start recording
  await sleep(80);
  const recStartPing = fetch26rp.find((c) => c.url.includes('/api/session/RECIND/deliver') && c.opts && String(c.opts.body).includes('phone_recording') && String(c.opts.body).includes('"start"'));
  check('s26rp: a joined phone POSTs a phone_recording start ping on capture', !!recStartPing, fetch26rp.map((c) => c.url.replace('https://dictation.test', '')).join(','));
  doc26rp.getElementById('recordBtn').click(); // stop -> upload
  await sleep(600);
  const recStopPing = fetch26rp.find((c) => c.url.includes('/api/session/RECIND/deliver') && c.opts && String(c.opts.body).includes('phone_recording') && String(c.opts.body).includes('"stop"'));
  check('s26rp: the joined phone POSTs a phone_recording stop ping when capture ends', !!recStopPing);
}

// ===== Scenario 27: mic-tips onboarding (keep other voices out) =====
// A one-time, phone-first nudge: iOS Voice Isolation steps + close-mic / push-
// to-talk discipline. Auto-shows once on the big-button surface, dismissal
// persists (no re-nag), reopenable, and the iOS-vs-Android sections switch on UA.
console.log('--- scenario 27: mic-tips onboarding ---');
{
  const mkTipsDom = (opts) => new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      if (opts && opts.ua) { try { Object.defineProperty(win.navigator, 'userAgent', { value: opts.ua, configurable: true }); } catch (e) {} }
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve({ getTracks: () => [{ readyState: 'live', stop() {}, addEventListener() {} }], getAudioTracks: () => [{ readyState: 'live', enabled: true, stop() {}, addEventListener() {} }] }), addEventListener: () => {} };
      win.fetch = () => Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') });
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() {} stop() {} };
      const SockClass = class extends MockWS { constructor(url) { super(url); } };
      SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
      win.WebSocket = SockClass;
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify((opts && opts.settings) || {}));
    },
  });
  const IPHONE_UA = 'Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1';

  // iPhone, joined -> big-button -> the nudge auto-shows with the iOS steps
  const dom27 = mkTipsDom({ ua: IPHONE_UA, settings: { joinedSessionCode: 'TIPS01' } });
  await sleep(120);
  const doc27 = dom27.window.document;
  const tips27 = doc27.getElementById('micTips');
  check('s27: big-button layout active for a joined phone', doc27.body.classList.contains('bigbtn'));
  check('s27: mic-tips auto-shows on the phone surface', tips27.classList.contains('show'));
  check('s27: iOS Voice Isolation steps shown on iPhone', doc27.getElementById('micTipsIos').style.display !== 'none');
  check('s27: Android note hidden on iPhone', doc27.getElementById('micTipsAndroid').style.display === 'none');

  doc27.getElementById('micTipsDoneBtn').click();
  check('s27: "Got it" hides the nudge', !tips27.classList.contains('show'));
  const settings27 = JSON.parse(dom27.window.localStorage.getItem('scribe_v2_settings_v9'));
  check('s27: dismissal persists micTipsSeen (per-device)', settings27.micTipsSeen === true, JSON.stringify(settings27.micTipsSeen));

  doc27.getElementById('bigTipsBtn').click();
  check('s27: the "Mic tips" button reopens the nudge', tips27.classList.contains('show'));
  // backdrop tap dismisses
  tips27.dispatchEvent(new dom27.window.MouseEvent('click', { bubbles: true }));
  check('s27: tapping the backdrop dismisses it', !tips27.classList.contains('show'));

  // A dismissed nudge must NOT auto-show again on the next load
  const dom27b = mkTipsDom({ ua: IPHONE_UA, settings: { joinedSessionCode: 'TIPS01', micTipsSeen: true } });
  await sleep(120);
  check('s27: a dismissed nudge does not auto-show again', !dom27b.window.document.getElementById('micTips').classList.contains('show'));

  // A plain desktop (not joined, not big-button) must NOT auto-show the nudge
  const dom27c = mkTipsDom({ settings: {} });
  await sleep(120);
  check('s27: no auto-show on a plain desktop', !dom27c.window.document.getElementById('micTips').classList.contains('show'));

  // Non-iOS device: reopening shows the Android note, hides the iOS steps
  const dom27d = mkTipsDom({ settings: { bigButtonMode: 'always', micTipsSeen: true } }); // big-button active, but seen -> no auto-show
  await sleep(120);
  const doc27d = dom27d.window.document;
  doc27d.getElementById('bigTipsBtn').click();
  check('s27: non-iOS hides the iOS steps', doc27d.getElementById('micTipsIos').style.display === 'none');
  check('s27: non-iOS shows the Android note', doc27d.getElementById('micTipsAndroid').style.display !== 'none');
}

// ===== Scenario 29: batch-only product (engine migration + capture feedback) =====
console.log('--- scenario 29: batch-only product ---');
{
  const socks29 = [];
  let w29;
  const dom29 = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      w29 = win;
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve({ getTracks: () => [{ readyState: 'live', stop() {}, addEventListener() {} }], getAudioTracks: () => [{ readyState: 'live', enabled: true, muted: false, stop() {}, addEventListener() {} }] }), addEventListener: () => {} };
      win.fetch = () => Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"text":"Batch note."}') });
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() { this.state = 'recording'; } stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new win.Uint8Array(2048)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); } };
      const SockClass = class extends MockWS { constructor(url) { super(url); socks29.push(this); } };
      SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
      win.WebSocket = SockClass;
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ engine: 'hybrid' })); // a pre-existing hybrid user
    },
  });
  await sleep(100);
  const doc29 = dom29.window.document;
  const settings29 = () => JSON.parse(w29.localStorage.getItem('scribe_v2_settings_v9'));

  // The engine selector is gone (batch-only); the dictation below proves the
  // product behaves as batch regardless of the saved Hybrid engine.
  check('s29: no engine selector in the DOM (batch-only)', !doc29.getElementById('engineSeg') && !doc29.getElementById('engRealtime'));

  doc29.getElementById('apiKey').value = 'test-key';
  doc29.getElementById('recordBtn').click();
  await sleep(140); // let the gate-meter loop tick and reveal the capture feedback
  check('s29: recording shows the live capture feedback (waveform + timer)', doc29.getElementById('recFeedback').style.display !== 'none');
  check('s29: no realtime WebSocket opens in batch mode', !socks29.some((s) => s.url.includes('/api/transcribe')));
  doc29.getElementById('recordBtn').click(); // stop -> capture tail -> upload -> deliver
  await sleep(420); // past the capture tail (the 150 ms release tail, s45)
  check('s29: capture feedback hides once recording ends', doc29.getElementById('recFeedback').style.display === 'none');
  check('s29: batch text reaches the clipboard', (w29._clip || '').includes('Batch note'), w29._clip);
  // The saved Hybrid engine migrated to Batch: the history entry is tagged batch
  // and the persisted engine is batch.
  const hist29 = JSON.parse(w29.localStorage.getItem('scribe_v2_transcripts_v9') || '[]');
  check('s29: a saved Hybrid engine migrates to Batch (history tagged batch)', hist29[0] && hist29[0].engine === 'batch', hist29[0] && hist29[0].engine);
  check('s29: the migrated engine persists as batch', settings29().engine === 'batch', JSON.stringify(settings29().engine));
}

// ===== Scenario 30: diarization — keep-primary-speaker filters bystander voices =====
// Background voices the mic catches land as a SECOND Scribe speaker. The
// (default-on, per-device) "Filter out other speakers" toggle keeps one speaker
// — on the phone / big-button surface, and on a plain desktop only when
// "…also on this desktop" is checked. The kept speaker is the one clearly
// LOUDEST at the mic (the take's level trace against the word timings); when
// loudness can't tell, the most-words speaker IF they clearly dominate (the
// minority guard), and that unconfirmed pick warns on any cut. A LARGE removal
// is a degraded warn too, and every cut keeps the unfiltered text in history.
console.log('--- scenario 30: diarization keep-primary-speaker ---');
doc.getElementById('apiKey').value = 'test-key';
check('s30: diarize toggle defaults ON (per-device)', doc.getElementById('diarize').checked === true);
const mkWords = (spec) => spec.flatMap(([sid, ...ws]) => ws.map((t) => ({ text: t, type: 'word', speaker_id: sid })));
const hist0 = () => JSON.parse(w.localStorage.getItem('scribe_v2_transcripts_v9') || '[]')[0] || {};

// Leg 0: DESKTOP surface (default, not joined). Since 2026-11-21 the filter is
// on for EVERY device (there is no desktop opt-in any more): a plain desktop
// sends diarize=true. This take is an even split (4 vs 3 words, no timings),
// so the minority guard keeps EVERYTHING.
const wordsTwo = mkWords([['speaker_0', 'Patient', 'is', 'stable'], ['speaker_1', 'hey', 'grab', 'lunch'], ['speaker_0', 'today']]);
fetchQueue.push({ status: 200, body: { text: 'Patient is stable hey grab lunch today', words: wordsTwo } });
doc.getElementById('recordBtn').click();
await sleep(120);
doc.getElementById('recordBtn').click();
await sleep(300);
const up0 = fetchCalls[fetchCalls.length - 1];
check('s30: a plain desktop sends diarize=true by default (no opt-in since 2026-11-21)', up0.form.get('diarize') === 'true', up0.form.get('diarize'));
check('s30: there is no "…also on this desktop" box any more', !doc.getElementById('diarizeDesktop'));
check('s30: an even split on the desktop keeps the full text', clipboard.includes('lunch'), JSON.stringify(clipboard));

// Switch to the phone / big-button surface so diarization actually applies.
doc.getElementById('bigButtonMode').value = 'always';
doc.getElementById('bigButtonMode').dispatchEvent(new w.Event('change', { bubbles: true }));

// Words with timings (seconds of RECORDING time) spread evenly over [start, end].
const mkTimed = (sid, start, end, ws) => ws.map((t, i) => {
  const step = (end - start) / ws.length;
  return { text: t, type: 'word', speaker_id: sid, start: +(start + i * step).toFixed(3), end: +(start + (i + 1) * step - 0.005).toFixed(3) };
});
const ring30 = () => { try { return JSON.parse(w.localStorage.getItem('scribe_v2_timing_v9') || '[]'); } catch (e) { return []; } };
// One take whose first ~400 ms are at level `first` and the rest at `second`.
// The level trace runs in recording time, which is the analyser's time plus the
// 120 ms look-ahead, so `first` covers ~0.12-0.52 s and `second` ~0.52-1.12 s
// (400 ms + the 200 ms capture tail). Words are placed well inside each window.
async function twoLevelTake(first, second) {
  micRms = first;
  doc.getElementById('recordBtn').click();
  for (let i = 0; i < 200 && !doc.getElementById('recordBtn').textContent.includes('Stop'); i++) await sleep(5);
  await sleep(400);
  micRms = second;
  await sleep(400);
  doc.getElementById('recordBtn').click();
  await sleep(500);
  micRms = 0.05;
}

// Leg A: a quieter bystander (1 of 9 words) that LOUDNESS confirms — small
// removal, clean Done!, and the unfiltered text is still kept (every cut).
const wordsA = mkTimed('speaker_0', 0.20, 0.45, ['Patient', 'is', 'stable', 'and', 'resting', 'comfortably', 'this', 'morning'])
  .concat(mkTimed('speaker_1', 0.72, 0.95, ['okay']));
fetchQueue.push({ status: 200, body: { text: 'Patient is stable and resting comfortably this morning okay', words: wordsA } });
await twoLevelTake(0.2, 0.01);
const upA = fetchCalls[fetchCalls.length - 1];
check('s30: phone surface sends diarize=true', upA.form.get('diarize') === 'true', upA.form.get('diarize'));
check('s30: primary speaker kept on the clipboard', clipboard.includes('Patient is stable and resting comfortably this morning'), JSON.stringify(clipboard));
check('s30: clear-minority bystander dropped', !clipboard.includes('okay'), JSON.stringify(clipboard));
check('s30: a small cut loudness confirmed stays a clean success (Done!)', status().includes('Done!') && statusCls().includes('ok'), status());
check('s30: small removal reports the count + that the voice was quieter', status().includes('Filtered out 1 word from quieter voices'), status());
check('s30: even a small clean cut keeps the unfiltered text in history', (hist0().unfiltered || '').includes('okay'), JSON.stringify(hist0()));
check('s30: the timing log records the pick by loudness', ring30()[0] && ring30()[0].spk === 2 && ring30()[0].spkBy === 'level' && ring30()[0].spkRatio >= 2 && ring30()[0].spkCut === 1, JSON.stringify(ring30()[0]));
check('s30: the phone note shows the removed voices, collapsed', (doc.querySelector('#bigNotes .bnote .unfiltered .unfiltered-text') || {}).textContent === 'Patient is stable and resting comfortably this morning okay' && doc.querySelector('#bigNotes .bnote .unfiltered').open === false,
  (doc.getElementById('bigNotes').innerHTML || '').slice(0, 300));

// Leg edge: the bystander's word starts right where the loud stretch ends, so
// its (padded) span overlaps a few of the clinician's samples — trace and word
// timings never line up to the millisecond. A word's level is the MEDIAN of its
// samples, so the overlap cannot lend it the clinician's level.
const wordsEdge = mkTimed('speaker_0', 0.15, 0.45, ['Abdomen', 'soft', 'nontender', 'and', 'not', 'distended', 'on', 'exam'])
  .concat(mkTimed('speaker_1', 0.50, 0.85, ['okay']));
fetchQueue.push({ status: 200, body: { text: 'Abdomen soft nontender and not distended on exam okay', words: wordsEdge } });
await twoLevelTake(0.2, 0.01);
check('s30: an edge-overlapping bystander word is still read as quieter (clean cut)', clipboard.includes('not distended on exam') && !clipboard.includes('okay') && status().includes('Done!'), status() + ' / ' + JSON.stringify(clipboard));
check('s30: (edge) picked by loudness', ring30()[0] && ring30()[0].spkBy === 'level', JSON.stringify(ring30()[0]));

// Leg gap: a SHORT dictation beside a long nearby conversation. By word count
// the bystander (28 words) wins and the clinician's 4 words are 12.5% — under
// DIARIZE_WARN_SHARE, so a clean "Done!" with the WRONG text before this change. Loudness keeps the
// clinician; cutting 88% of the words is still a warn (a long cut).
const chatter = 'so anyway i told her that we would have to wait until the results came back before we could decide anything about the discharge plan for him today'.split(' ');
const wordsGap = mkTimed('speaker_0', 0.20, 0.45, ['Negative', 'for', 'chest', 'pain'])
  .concat(mkTimed('speaker_1', 0.70, 1.00, chatter));
check('s30: (gap setup) the clinician is under the 15% warn line by word count', 4 / (4 + chatter.length) < 0.15, chatter.length);
fetchQueue.push({ status: 200, body: { text: 'Negative for chest pain ' + chatter.join(' '), words: wordsGap } });
await twoLevelTake(0.2, 0.01);
check('s30: loudness keeps the clinician who said FEWER words', clipboard.includes('Negative for chest pain'), JSON.stringify(clipboard));
check('s30: the louder-voice pick drops the long conversation', !clipboard.includes('discharge'), JSON.stringify(clipboard));
check('s30: a long cut is still a degraded WARN with VERIFY', statusCls().includes('warn') && status().includes('VERIFY') && !status().includes('Done!'), status());
check('s30: the long cut keeps the conversation in history', (hist0().unfiltered || '').includes('discharge plan'), JSON.stringify(hist0()));

// Leg level-tie: both voices at the SAME level (constant mic). Loudness cannot
// tell them apart, so the word-count rule picks — and any cut it makes is a
// warn, however small, because nothing confirmed the pick.
const wordsTie = mkTimed('speaker_0', 0.20, 0.45, ['Patient', 'is', 'stable', 'and', 'resting', 'comfortably', 'this', 'morning'])
  .concat(mkTimed('speaker_1', 0.72, 0.95, ['okay']));
fetchQueue.push({ status: 200, body: { text: 'Patient is stable and resting comfortably this morning okay', words: wordsTie } });
await twoLevelTake(0.05, 0.05);
check('s30: same level => the word-count pick still drops the minority', clipboard.includes('this morning') && !clipboard.includes('okay'), JSON.stringify(clipboard));
check('s30: same level => even a 1-word cut is a degraded WARN', statusCls().includes('warn') && status().includes('VERIFY') && !status().includes('Done!'), status());
check('s30: same level => the status says loudness could not tell them apart', status().includes('could not tell the voices apart by loudness'), status());
check('s30: the timing log records a word-count pick with the near-1 ratio', ring30()[0] && ring30()[0].spkBy === 'words' && ring30()[0].spkRatio > 0 && ring30()[0].spkRatio < 2, JSON.stringify(ring30()[0]));

// Leg A-untimed: words with NO timings (no loudness reading at all) — the old
// word-count behaviour, but a small cut is no longer a clean Done!.
const wordsA0 = mkWords([['speaker_0', 'Patient', 'is', 'stable', 'and', 'resting', 'comfortably', 'this', 'morning'], ['speaker_1', 'okay']]);
fetchQueue.push({ status: 200, body: { text: 'Patient is stable and resting comfortably this morning okay', words: wordsA0 } });
doc.getElementById('recordBtn').click();
await sleep(120);
doc.getElementById('recordBtn').click();
await sleep(300);
check('s30: no loudness reading => minority still dropped by word count', !clipboard.includes('okay') && clipboard.includes('this morning'), JSON.stringify(clipboard));
check('s30: no loudness reading => a small cut is a degraded WARN, not Done!', statusCls().includes('warn') && !status().includes('Done!'), status());
check('s30: the timing log records no reading (ratio 0)', ring30()[0] && ring30()[0].spkBy === 'words' && ring30()[0].spkRatio === 0, JSON.stringify(ring30()[0]));

// Leg R: a RETRIED upload has no loudness trace of its own, so it is delivered
// WHOLE (never filtered blind) and the status says other voices are still in it.
fetchQueue.push({ status: 500, body: { error: 'upstream exploded' } });
doc.getElementById('recordBtn').click();
await sleep(120);
doc.getElementById('recordBtn').click();
await sleep(300);
check('s30: (retry setup) the failed upload offers a retry', doc.getElementById('journalRecover').style.display !== 'none', doc.getElementById('journalRecover').style.display);
await sleep(1600); // let the failure outcome's queued-start window pass
fetchQueue.push({ status: 200, body: { text: 'Patient is stable and resting comfortably this morning okay', words: wordsA0 } });
doc.getElementById('journalRecoverBtn').click();
await sleep(300);
check('s30: a retried take keeps every voice (no blind filter)', clipboard.includes('this morning okay'), JSON.stringify(clipboard));
check('s30: the retry says other speakers were NOT removed', status().includes('other speakers were NOT removed'), status());

// Leg A2: a LARGE removal (3 of 9 words) — degraded WARN, not Done!, and the
// unfiltered transcript is stashed in history for recovery.
const wordsBig = mkWords([['speaker_0', 'Assessment', 'and', 'plan', 'continue', 'current', 'medications'], ['speaker_1', 'did', 'you', 'eat']]);
fetchQueue.push({ status: 200, body: { text: 'Assessment and plan continue current medications did you eat', words: wordsBig } });
doc.getElementById('recordBtn').click();
await sleep(120);
doc.getElementById('recordBtn').click();
await sleep(300);
check('s30: large removal kept the dominant speaker', clipboard.includes('Assessment and plan continue current medications'), JSON.stringify(clipboard));
check('s30: large removal dropped the minority speaker', !clipboard.includes('did you eat'), JSON.stringify(clipboard));
check('s30: large removal is a degraded WARN (not Done!)', statusCls().includes('warn') && !status().includes('Done!'), status() + ' / ' + statusCls());
check('s30: large removal status says VERIFY', status().includes('VERIFY'), status());
check('s30: unfiltered transcript stashed in history for recovery', (hist0().unfiltered || '').includes('did you eat'), JSON.stringify(hist0()));

// Leg guard: NO clear majority (4 vs 3 = 57%, below the 60% min share) — the
// filter keeps EVERYTHING rather than risk dropping the clinician (or acting on
// Scribe over-diarizing one continuous voice).
const wordsEven = mkWords([['speaker_0', 'the', 'patient', 'reports', 'mild'], ['speaker_1', 'pain', 'since', 'yesterday']]);
fetchQueue.push({ status: 200, body: { text: 'the patient reports mild pain since yesterday', words: wordsEven } });
doc.getElementById('recordBtn').click();
await sleep(120);
doc.getElementById('recordBtn').click();
await sleep(300);
check('s30: minority guard keeps BOTH speakers when none dominates', clipboard.includes('patient reports mild') && clipboard.includes('pain since yesterday'), JSON.stringify(clipboard));
check('s30: minority guard => no removal note, clean Done!', !status().includes('Filtered out') && status().includes('Done!'), status());

// Leg inverted: a talkative BYSTANDER out-talks the clinician (6 vs 2). The
// most-words heuristic keeps the wrong speaker — but the safety net makes it
// LOUD (degraded warn) and recoverable (unfiltered in history), never a silent
// confident Done!.
const wordsInv = mkWords([['speaker_1', 'so', 'anyway', 'i', 'told', 'her', 'that'], ['speaker_0', 'chest', 'pain']]);
fetchQueue.push({ status: 200, body: { text: 'so anyway i told her that chest pain', words: wordsInv } });
doc.getElementById('recordBtn').click();
await sleep(120);
doc.getElementById('recordBtn').click();
await sleep(300);
check('s30: inverted dominance is a degraded WARN, never a confident Done!', statusCls().includes('warn') && !status().includes('Done!'), status() + ' / ' + statusCls());
check('s30: inverted dominance keeps the clinician words recoverable in history', (hist0().unfiltered || '').includes('chest pain'), JSON.stringify(hist0()));

// Leg B: a single speaker is a no-op — the full text survives, no note.
const wordsOne = mkWords([['speaker_0', 'Solo', 'note', 'here']]);
fetchQueue.push({ status: 200, body: { text: 'Solo note here', words: wordsOne } });
doc.getElementById('recordBtn').click();
await sleep(120);
doc.getElementById('recordBtn').click();
await sleep(300);
check('s30: single-speaker note delivered intact', clipboard.includes('Solo note here'), JSON.stringify(clipboard));
check('s30: single speaker => no removal note', !status().includes('Filtered out'), status());

// Leg C: toggle OFF — diarize=false sent, and the client never filters even if
// the server were to return a multi-speaker words[] (the guard is client-side).
doc.getElementById('diarize').checked = false;
doc.getElementById('diarize').dispatchEvent(new w.Event('change'));
fetchQueue.push({ status: 200, body: { text: 'Patient is stable hey grab lunch today', words: wordsTwo } });
doc.getElementById('recordBtn').click();
await sleep(120);
doc.getElementById('recordBtn').click();
await sleep(300);
const upC = fetchCalls[fetchCalls.length - 1];
check('s30: upload carries diarize=false when the toggle is off', upC.form.get('diarize') === 'false', upC.form.get('diarize'));
check('s30: toggle off => no client-side filtering (full text delivered)', clipboard.includes('lunch'), JSON.stringify(clipboard));
check('s30: toggle off => no removal note', !status().includes('Filtered out'), status());
check('s30: diarize=false persisted (per-device)', JSON.parse(w.localStorage.getItem('scribe_v2_settings_v9')).diarize === false, w.localStorage.getItem('scribe_v2_settings_v9'));
doc.getElementById('diarize').checked = true; // restore default for any later reuse
doc.getElementById('diarize').dispatchEvent(new w.Event('change'));
doc.getElementById('bigButtonMode').value = 'joined'; // leave the surface as it was
doc.getElementById('bigButtonMode').dispatchEvent(new w.Event('change', { bubbles: true }));

// Leg D: a plain DESKTOP with the default filter keeps the louder voice, and
// History shows what was removed.
const wordsD = mkTimed('speaker_0', 0.20, 0.45, ['Lungs', 'clear', 'bilaterally'])
  .concat(mkTimed('speaker_1', 0.72, 0.95, ['bed', 'four']));
fetchQueue.push({ status: 200, body: { text: 'Lungs clear bilaterally bed four', words: wordsD } });
await twoLevelTake(0.2, 0.01);
const upD = fetchCalls[fetchCalls.length - 1];
check('s30: the desktop sends diarize=true by default', upD.form.get('diarize') === 'true', upD.form.get('diarize'));
check('s30: the desktop keeps the louder voice', clipboard.includes('Lungs clear bilaterally') && !clipboard.includes('bed four'), JSON.stringify(clipboard));
const unfD = doc.querySelector('#deskNotes .bnote .unfiltered');
check('s30: the note shows "Other voices were removed" on the cut take', !!unfD && unfD.querySelector('summary').textContent.includes('Other voices were removed'), (doc.getElementById('deskNotes').innerHTML || '').slice(0, 300));
check('s30: History holds the unfiltered text for that take', !!unfD && unfD.querySelector('.unfiltered-text').textContent === 'Lungs clear bilaterally bed four', unfD && unfD.textContent);
clipboard = '';
if (unfD) unfD.querySelector('button').click();
await sleep(20);
check('s30: "Copy unfiltered" copies what was heard before the cut', clipboard === 'Lungs clear bilaterally bed four', JSON.stringify(clipboard));
const rowsNoUnf = [...doc.querySelectorAll('#deskNotes .bnote')].filter((r) => !r.querySelector('.unfiltered')).length;
check('s30: notes with nothing removed show no unfiltered block', rowsNoUnf > 0, rowsNoUnf);

// The record bar's speaker-filter pill (2026-11-21, "That's a key feature"):
// it shows the filter's state on every take and a tap turns it on or off —
// the same switch as Options, saved per device — but never mid-take.
{
  const fp = doc.getElementById('filterPill');
  const saved30 = () => JSON.parse(w.localStorage.getItem('scribe_v2_settings_v9') || '{}').diarize;
  check('s30p: the record bar shows the speaker filter as on', !!fp && fp.textContent.includes('Speaker filter') && fp.className.includes('on') && doc.getElementById('diarize').checked, fp && fp.textContent);
  fp.click();
  await sleep(300); // the settings save is debounced (250 ms)
  check('s30p: a tap turns it off (Options checkbox too) and is saved', !doc.getElementById('diarize').checked && fp.className.includes('off') && /off/.test(fp.textContent) && saved30() === false, fp.textContent + ' saved=' + saved30());
  check('s30p: turning it off is said in words', /Speaker filter off/.test(status()), status());
  fp.click();
  await sleep(300);
  check('s30p: a second tap turns it back on and is saved', doc.getElementById('diarize').checked && fp.className.includes('on') && saved30() === true, fp.textContent + ' saved=' + saved30());
  doc.getElementById('diarize').checked = false;
  doc.getElementById('diarize').dispatchEvent(new w.Event('change'));
  check('s30p: the pill follows the Options checkbox', fp.className.includes('off'), fp.className);
  doc.getElementById('diarize').checked = true;
  doc.getElementById('diarize').dispatchEvent(new w.Event('change'));
  fetchQueue.push({ status: 200, body: { text: 'Pill take.' } });
  doc.getElementById('recordBtn').click();
  await sleep(120);
  check('s30p: the pill is locked during a take', fp.disabled === true);
  fp.click();
  check('s30p: a tap mid-take changes nothing', doc.getElementById('diarize').checked === true);
  doc.getElementById('recordBtn').click();
  await sleep(300);
  check('s30p: the pill unlocks when the take is done', fp.disabled === false && clipboard.includes('Pill take.'), String(fp.disabled) + ' ' + JSON.stringify(clipboard));
  await sleep(300);
}

// ===== Scenario 31m: mic capture levers + silent-capture telemetry =====
// The per-device echo-cancellation / makeup-gain / auto-gain levers that the
// silent-capture commits added (#39/#42) had no coverage. Assert their defaults,
// that toggling the capture constraints rebuilds the graph (and rides into
// getUserMedia), that makeup gain updates live without a rebuild, that the
// levers persist + reload, the failure log is captured — and the CENTRAL #42
// safety invariant: makeup gain (pre-analyser) can NEVER mask a dead mic.
console.log('--- scenario 31m: mic levers + silent-capture telemetry ---');
{
  const ec = doc.getElementById('echoCancel');
  const mg = doc.getElementById('micGain');

  check('s31m: echo cancellation defaults ON', ec.checked === true);
  check('s31m: makeup gain defaults to 1x', mg.value === '1', mg.value);
  check('s31m: the auto-gain switch is gone (fixed off, 2026-11-21)', !doc.getElementById('autoGain'));
  check('s31m: every note card has its own Copy', [...doc.querySelectorAll('#deskNotes .bnote')].every((c) => !!c.querySelector('.bnote-copy')));

  // Echo cancellation is a capture constraint -> toggling it rebuilds the graph.
  let g0 = gumCalls;
  ec.checked = false; ec.dispatchEvent(new w.Event('change'));
  await sleep(200);
  check('s31m: toggling echo cancellation rebuilds the audio graph', gumCalls > g0, gumCalls + ' vs ' + g0);
  check('s31m: rebuild carries echoCancellation:false into getUserMedia', !!(lastGumConstraints && lastGumConstraints.audio && lastGumConstraints.audio.echoCancellation === false), JSON.stringify(lastGumConstraints && lastGumConstraints.audio));
  ec.checked = true; ec.dispatchEvent(new w.Event('change')); await sleep(200);

  // Auto gain control is fixed OFF in every getUserMedia.
  check('s31m: getUserMedia always asks for autoGainControl:false', !!(lastGumConstraints && lastGumConstraints.audio.autoGainControl === false), JSON.stringify(lastGumConstraints && lastGumConstraints.audio));

  // Makeup gain is a live node, NOT a capture constraint -> no rebuild.
  g0 = gumCalls;
  mg.value = '8'; mg.dispatchEvent(new w.Event('input'));
  await sleep(60);
  check('s31m: makeup gain updates live without a graph rebuild', gumCalls === g0, gumCalls + ' vs ' + g0);
  await sleep(300); // let the debounced save flush
  const saved = JSON.parse(w.localStorage.getItem('scribe_v2_settings_v9'));
  check('s31m: levers persist (echoCancel on, micGain 8)', saved.echoCancel === true && saved.micGain === '8', JSON.stringify({ ec: saved.echoCancel, mg: saved.micGain }));
  check('s31m: retired fields are no longer written (gate, look-ahead, tail, high-pass, auto gain, tag events, auto-copy)',
    ['gateOpen', 'gateClose', 'gateLookahead', 'releaseTail', 'highpass', 'autoGain', 'tagEvents', 'autoCopy', 'diarizeDesktop', 'timestamps'].every((k) => !(k in saved)),
    Object.keys(saved).join(','));

  // CRITICAL invariant (#42): makeup gain sits BEFORE the analyser, so gain × 0
  // = 0 — a high gain must NEVER lift a dead mic's silence above the flatline
  // watchdog. A 15x flatline still alarms and copies the sentinel.
  mg.value = '15'; mg.dispatchEvent(new w.Event('input'));
  micRms = 0.0; // dead mic
  doc.getElementById('recordBtn').click();
  await sleep(2900);
  check('s31m: high makeup gain does NOT mask a dead mic (alarm still fires)', status().includes('MIC NOT CAPTURING'), status());
  check('s31m: dead-mic diagnostic shows the gain that was set', status().includes('gain:15.0x'), status());
  fetchQueue.push({ status: 200, body: { text: '' } });
  doc.getElementById('recordBtn').click();
  await sleep(300);
  check('s31m: dead mic at high gain still copies the sentinel', clipboard === '##DICTATION_FAILED##', JSON.stringify(clipboard));
  const flog = JSON.parse(w.localStorage.getItem('scribe_v2_micfail_v9') || '[]');
  check('s31m: the silent-capture failure was logged with the audio-graph state',
    flog.some((e) => /no-capture-flatline|no-speech-mic-alarm/.test(e.reason) && (e.diag || '').includes('gain:15.0x')),
    JSON.stringify(flog.slice(0, 2)));
  micRms = 0.05; mg.value = '1'; mg.dispatchEvent(new w.Event('input'));

  // micDiag on the QUICK-RELEASE no-speech path (#41): a short take that never
  // trips the 2.5s flatline watchdog still surfaces + logs the audio-graph
  // state. (Over QUIET_TAP_MS: a click under a second ends quietly, s60.)
  fetchQueue.push({ status: 200, body: { text: '' } });
  doc.getElementById('recordBtn').click();
  await sleep(1200);
  doc.getElementById('recordBtn').click();
  await sleep(300);
  check('s31m: quick-release no-speech copies the sentinel', clipboard === '##DICTATION_FAILED##', JSON.stringify(clipboard));
  check('s31m: quick-release no-speech surfaces the audio-graph diagnostic', status().includes('ec:') && status().includes('gain:') && status().includes('peak:'), status());
  const flog2 = JSON.parse(w.localStorage.getItem('scribe_v2_micfail_v9') || '[]');
  // The mic read speech level here (micRms 0.05) and the service sent back no
  // words: since 2026-11-24 the recording is KEPT for Retry (scenario 63g), and
  // the diagnostic says the words were lost at the service.
  check('s31m: quick-release no-speech logged with its reason', !!(flog2[0] && flog2[0].reason === 'no-words-from-service'), JSON.stringify(flog2[0]));
  check('s31m: ...and, since the mic heard speech, the recording is offered for Retry', doc.getElementById('journalRecover').style.display !== 'none', doc.getElementById('journalRecover').style.display);
  doc.getElementById('journalDiscardBtn').click(); // leave no saved recording behind for the scenarios that follow
  await sleep(50);

  // Reload round-trip: a fresh boot reads the persisted levers via loadSettings.
  const rDom = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.AudioContext = MockAudioCtx; win.WebSocket = MockWS;
      win.MediaRecorder = class { constructor() { this.state = 'inactive'; } static isTypeSupported() { return false; } start() { this.state = 'recording'; } stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(2048)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); } };
      win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
      win.fetch = () => Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{}') });
      const t = { readyState: 'live', muted: false, addEventListener() {}, stop() { this.readyState = 'ended'; } };
      const st = { getAudioTracks: () => [t], getTracks: () => [t] };
      Object.defineProperty(win.navigator, 'mediaDevices', { value: { getUserMedia: () => Promise.resolve(st), addEventListener() {} }, configurable: true });
      Object.defineProperty(win.navigator, 'permissions', { value: { query: () => Promise.resolve({ state: 'granted' }) }, configurable: true });
      Object.defineProperty(win.navigator, 'clipboard', { value: { writeText() { return Promise.resolve(); } }, configurable: true });
      Object.defineProperty(win, 'isSecureContext', { value: true, configurable: true });
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ saveApiKey: true, echoCancel: false, micGain: '9', autoGain: true }));
      win.addEventListener('error', (e) => { console.log('PAGE ERROR (reload):', e.message); failures++; });
    },
  });
  await sleep(150);
  const rd = rDom.window.document;
  check('s31m: reload restores echoCancel=false via loadSettings', rd.getElementById('echoCancel').checked === false);
  check('s31m: reload restores micGain=9 via loadSettings', rd.getElementById('micGain').value === '9', rd.getElementById('micGain').value);
  check('s31m: a saved autoGain=true is ignored after the reload (fixed off)', !rd.getElementById('autoGain'));
}

// ===== Scenario 32j: dictation journal (crash-safe audio recovery) =====
// The roadmap's #1 reliability gap: a device that captures audio but dies before
// upload+delivery used to silently lose that take. The journal mirrors each
// chunk to IndexedDB during recording; the next boot finds an un-finalized take
// and offers a loud recovery (re-upload + deliver). A normal finish clears it.
console.log('--- scenario 32j: dictation journal crash recovery ---');
{
  // One device's persistent IndexedDB, SHARED across the "crash" and the "reboot"
  // so the journal survives the simulated process death.
  const sharedIDB = new IDBFactory();
  const mkJDom = (opts) => {
    const st = { fetches: [], batchText: 'Recovered words.', batchFail: false, win: null };
    st.dom = new JSDOM(html, {
      runScripts: 'dangerously', url: 'https://dictation.test/',
      beforeParse(win) {
        st.win = win;
        win.AudioContext = MockAudioCtx; win.WebSocket = MockWS;
        win.indexedDB = sharedIDB;
        // MediaRecorder that mirrors start(1000): emit chunks on a short interval
        // so chunks actually land in the journal during "recording".
        win.MediaRecorder = class {
          constructor() { this.state = 'inactive'; this._iv = null; }
          static isTypeSupported() { return false; }
          start() { this.state = 'recording'; this._iv = win.setInterval(() => { if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(2048)], { type: 'audio/webm' }) }); }, 40); }
          stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this._iv) { win.clearInterval(this._iv); this._iv = null; } if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(2048)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); }
        };
        win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
        win.fetch = (url) => { st.fetches.push(String(url)); return new Promise((resolve) => setTimeout(() => resolve({ ok: !st.batchFail, status: st.batchFail ? 500 : 200, text: () => Promise.resolve(JSON.stringify(st.batchFail ? { error: 'x' } : { text: st.batchText })) }), 5)); };
        const t = { readyState: 'live', muted: false, addEventListener() {}, stop() { this.readyState = 'ended'; } };
        const stream = { getAudioTracks: () => [t], getTracks: () => [t] };
        Object.defineProperty(win.navigator, 'mediaDevices', { value: { getUserMedia: () => Promise.resolve(stream), addEventListener() {} }, configurable: true });
        Object.defineProperty(win.navigator, 'permissions', { value: { query: () => Promise.resolve({ state: 'granted' }) }, configurable: true });
        Object.defineProperty(win.navigator, 'clipboard', { value: { writeText: (x) => { win._clip = x; return Promise.resolve(); } }, configurable: true });
        Object.defineProperty(win, 'isSecureContext', { value: true, configurable: true });
        if (opts && opts.settings) win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify(opts.settings));
        win.addEventListener('error', (e) => { console.log('PAGE ERROR (32j):', e.message); failures++; });
      },
    });
    return st;
  };
  const orphanRecordingCount = () => new Promise((resolve) => {
    const req = sharedIDB.open('scribe_v2_journal', 1);
    req.onsuccess = () => { const db = req.result; const g = db.transaction('sessions', 'readonly').objectStore('sessions').getAll(); g.onsuccess = () => { db.close(); resolve((g.result || []).filter((s) => s.state === 'recording').length); }; g.onerror = () => { db.close(); resolve(-1); }; };
    req.onerror = () => resolve(-1);
  });

  // ---- crash: capture audio, never finalize ----
  const crash = mkJDom({ settings: { saveApiKey: true } });
  await sleep(150);
  const cd = crash.dom.window.document;
  cd.getElementById('apiKey').value = 'k';
  cd.getElementById('recordBtn').click(); // start -> chunks mirror to the journal on the interval
  await sleep(220);                        // ~5 chunks journaled
  crash.dom.window.close();                // simulate the page dying before stop/finalize
  check('s32j: an interrupted take left an orphan in the journal', (await orphanRecordingCount()) >= 1, await orphanRecordingCount());

  // ---- reboot: same device IndexedDB, boot finds + offers recovery ----
  const reboot = mkJDom({ settings: { saveApiKey: true } });
  reboot.batchText = 'Recovered dictation text.';
  await sleep(300); // boot + restoreJournal (async)
  const rd = reboot.dom.window.document;
  check('s32j: reboot surfaces the recovery banner', rd.getElementById('journalRecover').style.display !== 'none', rd.getElementById('journalRecover').style.display);
  check('s32j: recovery banner names it as interrupted', rd.getElementById('journalRecoverMsg').textContent.includes('interrupted'), rd.getElementById('journalRecoverMsg').textContent);
  rd.getElementById('apiKey').value = 'k';
  rd.getElementById('journalRecoverBtn').click(); // recover -> re-upload -> deliver locally
  await sleep(350);
  check('s32j: recovered audio is re-uploaded for transcription', reboot.fetches.some((u) => u.includes('/api/transcribe')), reboot.fetches.join(','));
  check('s32j: recovered text lands on the clipboard', (reboot.win._clip || '').includes('Recovered dictation text.'), JSON.stringify(reboot.win._clip));
  check('s32j: the recovered note is listed', newestNoteText(rd).includes('Recovered dictation text.'), newestNoteText(rd));
  check('s32j: recovery banner hidden after success', rd.getElementById('journalRecover').style.display === 'none');
  check('s32j: journal cleared after successful recovery', (await orphanRecordingCount()) === 0, await orphanRecordingCount());
  reboot.dom.window.close();

  // ---- happy path: a normally finished take leaves NO orphan ----
  const clean = mkJDom({ settings: { saveApiKey: true } });
  clean.batchText = 'Clean take.';
  await sleep(250);
  const cld = clean.dom.window.document;
  cld.getElementById('apiKey').value = 'k';
  cld.getElementById('recordBtn').click();
  await sleep(150);
  cld.getElementById('recordBtn').click(); // stop -> upload -> deliver -> journalFinish clears it
  await sleep(350);
  check('s32j: a normally finished take leaves no orphan', (await orphanRecordingCount()) === 0, await orphanRecordingCount());

  // ---- discard path: a fresh boot with the clean DB shows no banner ----
  const reboot2 = mkJDom({ settings: { saveApiKey: true } });
  await sleep(300);
  check('s32j: no banner when there is nothing to recover', reboot2.dom.window.document.getElementById('journalRecover').style.display === 'none');
  clean.dom.window.close();
  reboot2.dom.window.close();
}

// ===== Scenario 33: iOS quiet-mic level seed (foolproof out-of-the-box gain) =====
// A quiet iPhone mic reads close to the flatline. An additive, iOS-gated,
// ONE-SHOT seed raises a MODEST makeup gain (it also lowered the noise gate
// until the gate was removed, 2026-11-21) without anyone opening Advanced — never on a
// hand-tuned device, never on desktop, versioned (no _v9 bump), and the gain cap
// stays at/below the dead-mic-mask boundary so a dead mic still reads 0.
console.log('--- scenario 33: iOS quiet-mic level seed ---');
{
  const IPHONE_UA = 'Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1';
  const DESKTOP_UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36';
  const mkSeedDom = (opts) => new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      if (opts && opts.ua) { try { Object.defineProperty(win.navigator, 'userAgent', { value: opts.ua, configurable: true }); } catch (e) {} }
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve({ getTracks: () => [{ readyState: 'live', stop() {}, addEventListener() {} }], getAudioTracks: () => [{ readyState: 'live', enabled: true, stop() {}, addEventListener() {} }] }), addEventListener: () => {} };
      win.fetch = () => Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') });
      win.MediaRecorder = class { constructor(s) { this.state = 'inactive'; } static isTypeSupported() { return false; } start() {} stop() {} };
      const SockClass = class extends MockWS { constructor(url) { super(url); } };
      SockClass.CONNECTING = 0; SockClass.OPEN = 1; SockClass.CLOSING = 2; SockClass.CLOSED = 3;
      win.WebSocket = SockClass;
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify((opts && opts.settings) || {}));
    },
  });

  // (a) fresh iPhone, no saved audio fields -> seeded exactly once
  const d33a = mkSeedDom({ ua: IPHONE_UA, settings: {} });
  await sleep(120);
  const doc33a = d33a.window.document;
  check('s33: fresh iPhone seeds a modest makeup gain (3x)', doc33a.getElementById('micGain').value === '3', doc33a.getElementById('micGain').value);
  check('s33: seeded gain stays at/below the dead-mic-mask boundary (<=4x)', Number(doc33a.getElementById('micGain').value) <= 4, doc33a.getElementById('micGain').value);
  check('s33: there is no gate to seed any more', !doc33a.getElementById('gateOpen'));
  const s33a = JSON.parse(d33a.window.localStorage.getItem('scribe_v2_settings_v9'));
  check('s33: the seed version is stamped (one-shot)', s33a.audioSeedVersion === 1, JSON.stringify(s33a.audioSeedVersion));

  // (b) already seeded at the current version -> NOT re-seeded (the saved value wins)
  const d33b = mkSeedDom({ ua: IPHONE_UA, settings: { audioSeedVersion: 1, micGain: '2' } });
  await sleep(120);
  check('s33: an already-seeded phone is not re-seeded', d33b.window.document.getElementById('micGain').value === '2', d33b.window.document.getElementById('micGain').value);

  // (c) hand-tuned device -> the seed must never overwrite it
  const d33c = mkSeedDom({ ua: IPHONE_UA, settings: { audioUserTuned: true } });
  await sleep(120);
  check('s33: a hand-tuned iPhone is left alone (gain unchanged)', d33c.window.document.getElementById('micGain').value === '1', d33c.window.document.getElementById('micGain').value);

  // (d) desktop UA -> never seeded (the iOS gate excludes it)
  const d33d = mkSeedDom({ ua: DESKTOP_UA, settings: {} });
  await sleep(120);
  check('s33: desktop is never seeded (gain unchanged)', d33d.window.document.getElementById('micGain').value === '1', d33d.window.document.getElementById('micGain').value);
}

// ===== Scenario 23p: phone corpse-mic probe (press-path mic health check) =====
// On the big-button surface the mic can be an iOS corpse (track reports
// "live"/unmuted but delivers pure silence after a no-event reclaim) — a REUSED
// graph or even a FRESH one (the VPIO wall). EVERY press probes the analyser
// with a short settle window: a dead read forces one fresh getUserMedia, and a
// mic that is STILL dead fails LOUD **before capture** — REC never starts on a
// provably silent mic, so the clinician cannot dictate a take into it. A
// healthy mic shows a floor on frame 0, so a normal press pays nothing.
// micGranted -> the graph warms at boot (audioSuspect false), so the FIRST
// press REUSES it (the classic corpse-risk path).
console.log('--- scenario 23p: phone corpse-mic probe ---');
const mkProbeDom = (onGum, settings) => new JSDOM(html, {
  runScripts: 'dangerously', url: 'https://dictation.test/',
  beforeParse(win) {
    win.isSecureContext = true;
    Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true });
    win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
    win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
    win.AudioContext = MockAudioCtx;
    win.navigator.mediaDevices = { getUserMedia: () => { onGum(); return Promise.resolve({ getAudioTracks: () => [{ readyState: 'live', muted: false, enabled: true, stop() {}, addEventListener() {} }], getTracks: () => [{ readyState: 'live', stop() {}, addEventListener() {} }] }); }, addEventListener: () => {} };
    win._fetches = 0;
    win.fetch = () => { win._fetches++; return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"text":""}') }); }; // empty transcript -> the loud no-signal finalize
    win._recStarts = 0;
    win.MediaRecorder = class { constructor() { this.state = 'inactive'; } static isTypeSupported() { return false; } start() { win._recStarts++; this.state = 'recording'; } stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(2048)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); } };
    const Sock = class extends MockWS {}; Sock.CONNECTING = 0; Sock.OPEN = 1; Sock.CLOSING = 2; Sock.CLOSED = 3; win.WebSocket = Sock;
    win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify(settings || { micGranted: true, bigButtonMode: 'always' }));
  },
});
{
  // (a) corpse mic (analyser flat zero) on a REUSED graph -> the probe settles
  //     (~400 ms), forces ONE pre-capture rebuild, re-probes, and a still-dead
  //     mic fails LOUD **before capture**: no REC, no upload, sentinel copied.
  let gumA = 0;
  const domA = mkProbeDom(() => { gumA++; });
  await sleep(140); // boot: micGranted warms the graph once (audioSuspect cleared)
  const docA = domA.window.document;
  docA.getElementById('apiKey').value = 'test-key';
  micRms = 0.0; // corpse: the analyser reads exact zeros
  const gumA0 = gumA;
  const fetchesA0 = domA.window._fetches;
  docA.getElementById('recordBtn').click(); // press -> probe settles -> rebuild -> re-probe -> loud pre-capture fail
  await sleep(2300); // first settle (400 ms) + the longer post-rebuild settle (1500 ms) + slack
  check('s23p: a corpse mic forces exactly one pre-capture rebuild', gumA === gumA0 + 1, 'gum delta ' + (gumA - gumA0));
  check('s23p: a still-dead mic fails LOUD before capture (MIC NOT CAPTURING, no REC)', docA.getElementById('status').textContent.includes('MIC NOT CAPTURING') && docA.getElementById('status').textContent.includes('did NOT start'), docA.getElementById('status').textContent);
  check('s23p: the recorder never started on the dead mic', domA.window._recStarts === 0, 'recStarts ' + domA.window._recStarts);
  check('s23p: nothing was uploaded for the dead press', domA.window._fetches === fetchesA0, 'fetches delta ' + (domA.window._fetches - fetchesA0));
  check('s23p: the dead press copies the sentinel', domA.window._clip === '##DICTATION_FAILED##', JSON.stringify(domA.window._clip));
  check('s23p: the dead press is a fail status', docA.getElementById('status').className.includes('err'), docA.getElementById('status').className);

  // (b) a healthy mic always shows a floor -> the probe exits on frame 0 (NO
  //     extra getUserMedia, no settle wait), so a normal press pays nothing.
  let gumB = 0;
  const domB = mkProbeDom(() => { gumB++; });
  await sleep(140);
  const docB = domB.window.document;
  docB.getElementById('apiKey').value = 'test-key';
  micRms = 0.05; // a live floor is present
  const gumB0 = gumB;
  docB.getElementById('recordBtn').click(); // start -> reuse -> probe reads a floor -> NO rebuild
  await sleep(120);
  check('s23p: a healthy phone mic does NOT trigger a probe rebuild', gumB === gumB0, 'gum delta ' + (gumB - gumB0));
  check('s23p: a healthy press starts recording promptly', domB.window._recStarts === 1, 'recStarts ' + domB.window._recStarts);
  docB.getElementById('recordBtn').click(); // clean up the take
  await sleep(200);
  micRms = 0.05;
}

// ===== Scenario 37: FRESH-graph silent capture (the VPIO wall) =====
// The reused-only probe missed this: after an iOS interruption even a FRESH
// getUserMedia stream can deliver pure silence while looking live — and on the
// phone surface most presses ARE fresh graphs (the between-takes corpse guard
// sets audioSuspect). The press must probe the fresh graph too and fail LOUD
// pre-capture when it is silent.
console.log('--- scenario 37: fresh-graph silent capture fails loud BEFORE capture ---');
{
  let gum37 = 0;
  // No micGranted seed: the graph is NOT warmed at boot, so the press builds a
  // FRESH graph (gum #1), probes it, rebuilds once (gum #2), then fails loud.
  const dom37 = mkProbeDom(() => { gum37++; }, { bigButtonMode: 'always' });
  await sleep(140);
  const doc37 = dom37.window.document;
  doc37.getElementById('apiKey').value = 'test-key';
  micRms = 0.0; // the fresh stream is silent (VPIO wall)
  doc37.getElementById('recordBtn').click();
  await sleep(2400); // fresh build + first settle (400 ms) + post-rebuild settle (1500 ms)
  check('s37: a silent FRESH graph gets one rebuild then fails pre-capture', gum37 === 2, 'gum ' + gum37);
  check('s37: the fresh-graph silent press is loud (MIC NOT CAPTURING)', doc37.getElementById('status').textContent.includes('MIC NOT CAPTURING'), doc37.getElementById('status').textContent);
  check('s37: REC never started on the silent fresh graph', dom37.window._recStarts === 0, 'recStarts ' + dom37.window._recStarts);
  check('s37: sentinel copied for the silent fresh press', dom37.window._clip === '##DICTATION_FAILED##', JSON.stringify(dom37.window._clip));
  micRms = 0.05;
}

// ===== Scenario 38: idle mic-health sampler (big-button surface) =====
// Between takes iOS can kill the retained mic with NO event. The idle sampler
// reads one analyser frame every MIC_IDLE_PROBE_MS (4 s): two consecutive dead
// frames -> proactive rebuild while idle (free) + the "Mic ⚠ rebuilding" pill;
// a live mic shows "Mic ✓". It never runs mid-recording (sessions own the mic;
// the watchdog covers them).
console.log('--- scenario 38: idle mic-health sampler (proactive corpse rebuild) ---');
{
  let gum38 = 0;
  const dom38 = mkProbeDom(() => { gum38++; });
  await sleep(140); // boot warm (gum #1)
  const doc38 = dom38.window.document;
  doc38.getElementById('apiKey').value = 'test-key';
  micRms = 0.05;
  doc38.getElementById('recordBtn').click(); // healthy press -> recording
  await sleep(150);
  check('s38: recording started for the mid-take leg', dom38.window._recStarts === 1, 'recStarts ' + dom38.window._recStarts);
  micRms = 0.0; // the mic dies mid-take: the sampler must NOT rebuild during a session
  const gumMid = gum38;
  await sleep(4400); // one sampler tick while recording
  check('s38: the sampler never rebuilds mid-recording', gum38 === gumMid, 'gum delta ' + (gum38 - gumMid));
  doc38.getElementById('recordBtn').click(); // stop (empty take fails loud; not the point here)
  await sleep(400);
  const gumIdle = gum38;
  await sleep(8800); // two idle sampler ticks with a dead mic -> proactive rebuild
  check('s38: two dead idle frames trigger a proactive rebuild', gum38 === gumIdle + 1, 'gum delta ' + (gum38 - gumIdle));
  micRms = 0.05; // the rebuilt mic is live again
  await sleep(4400); // next idle tick sees the floor
  check('s38: the pill reads Mic ✓ once a live floor is back', doc38.getElementById('bigMicPill').textContent.includes('Mic ✓'), doc38.getElementById('bigMicPill').textContent);
  micRms = 0.05;
}

// ===== Scenario 34: manual "Send to desktop" + the queue chip =====
// The universal recovery for a stranded note: on a joined device, the box, the
// history rows, and the expanded big-peek can push their text to the desktop
// through the normal queue+flush+cue path (fresh delivery_id, cleaned text,
// idle-only). The queue chip makes undelivered notes visible and tap-flushable.
console.log('--- scenario 34: manual send-to-desktop + queue chip ---');
{
  const fetch34 = [];
  let deliver34 = 'ok'; // 'ok' | 'fail'
  const dom34 = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true });
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => { micTrack.readyState = 'live'; micTrack.muted = false; return Promise.resolve(mockStream); }, addEventListener: () => {} };
      win.fetch = (url, opts) => {
        fetch34.push({ url: String(url), opts: opts || {} });
        if (String(url).includes('/deliver')) {
          if (deliver34 === 'fail') return Promise.resolve({ ok: false, status: 500, text: () => Promise.resolve('boom') });
          return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') });
        }
        return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"text":"Fresh take."}') });
      };
      win.MediaRecorder = class { constructor() { this.state = 'inactive'; } static isTypeSupported() { return false; } start() { this.state = 'recording'; } stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(2048)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); } };
      const Sock = class extends MockWS {}; Sock.CONNECTING = 0; Sock.OPEN = 1; Sock.CLOSING = 2; Sock.CLOSED = 3; win.WebSocket = Sock;
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ joinedSessionCode: 'SEND01', micGranted: true }));
      win.localStorage.setItem('scribe_v2_transcripts_v9', JSON.stringify([
        { text: 'History note from earlier. ', createdAt: new Date().toISOString(), engine: 'batch' },
      ]));
    },
  });
  await sleep(180);
  const doc34 = dom34.window.document;
  const st34 = () => doc34.getElementById('status').textContent;
  const deliveries34 = () => fetch34.filter((c) => c.url.includes('/deliver') && c.opts && String(c.opts.body).includes('phone_delivery'));
  doc34.getElementById('apiKey').value = 'test-key';

  // (a) A note card's Send (the paired phone layout): POSTs the note as a
  //     fresh phone_delivery to the joined code. (The box's own send button
  //     and the old saved-list rows went with the box, 2026-11-22.)
  const cardSendBtn = () => doc34.querySelector('#bigNotes .bnote .bnote-send');
  check('s34a: a note card offers Send on a joined device', !!cardSendBtn());
  const n0 = deliveries34().length;
  cardSendBtn().click();
  await sleep(250);
  const sent = deliveries34().slice(n0);
  check('s34a: the send POSTs a fresh phone_delivery to the joined code', sent.length === 1 && sent[0].url.includes('/api/session/SEND01/deliver'), JSON.stringify(sent.map((c) => c.url)));
  check('s34a: the sent text is the cleaned note', sent.length && JSON.parse(sent[0].opts.body).text.includes('History note from earlier.'), sent.length && sent[0].opts.body);
  check('s34a: a fresh delivery_id rides the manual send', sent.length && !!JSON.parse(sent[0].opts.body).delivery_id, sent.length && sent[0].opts.body);
  check('s34a: the delivered manual send announces Done', st34().includes('Done!'), st34());

  // (b) Mid-session the card's Send is inert (idle-only guard).
  micRms = 0.05;
  doc34.getElementById('recordBtn').click();
  await sleep(120);
  const n1 = deliveries34().length;
  cardSendBtn().click();
  await sleep(120);
  check('s34b: a mid-session send click POSTs nothing', deliveries34().length === n1, deliveries34().length - n1 + ' extra');
  doc34.getElementById('recordBtn').click(); // stop; the take relays normally (+1 delivery)
  await sleep(500);

  // (d) On the phone layout (the overlay covers the box) every note card
  //     offers its own Send while joined.
  const cardSend34 = doc34.querySelector('#bigNotes .bnote .bnote-send');
  check('s34d: phone note cards offer Send while joined', !!cardSend34, doc34.getElementById('bigNotes').innerHTML.slice(0, 200));

  // (e) A failed delivery queues + the chip shows; a tap retries and clears it.
  deliver34 = 'fail';
  doc34.getElementById('recordBtn').click();
  await sleep(120);
  doc34.getElementById('recordBtn').click();
  await sleep(600);
  const chip = doc34.getElementById('bigQueueChip');
  check('s34e: an undelivered note lights the queue chip', chip.style.display !== 'none' && chip.textContent.includes('waiting to send'), chip.textContent);
  deliver34 = 'ok';
  chip.click();
  await sleep(300);
  check('s34e: tapping the chip flushes the queue', chip.style.display === 'none', chip.style.display + ' / ' + chip.textContent);

  // (f) Unjoined devices never show the send affordances.
  doc34.getElementById('phoneLeaveBtn').click();
  await sleep(30);
  // The visible list is the desktop one now (the phone overlay is hidden and
  // is rebuilt when it next opens).
  check('s34f: no visible note offers Send when not joined', !doc34.body.classList.contains('bigbtn') && !!doc34.querySelector('#deskNotes .bnote') && !doc34.querySelector('#deskNotes .bnote-send'));
}

// ===== Scenario 35: desktop /latest poll fallback =====
// The WS is the primary path, but it dies silently behind Cerner/Citrix
// (frozen tabs, NAT kills without onclose). The desktop now sweeps the room's
// fresh deliveries over GET /latest — through the NORMAL message handler, so
// the dedupe ring and append ownership apply — on foreground and on a timer
// while the socket is not OPEN. An old worker's single-delivery shape still
// lands via the fallback.
console.log('--- scenario 35: desktop /latest poll fallback ---');
{
  const fetch35 = [];
  let latestBody35 = null; // what GET /latest answers
  let w35;
  const dom35 = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      w35 = win;
      win.isSecureContext = true;
      Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true });
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => { micTrack.readyState = 'live'; micTrack.muted = false; return Promise.resolve(mockStream); }, addEventListener: () => {} };
      win.fetch = (url) => {
        fetch35.push(String(url));
        if (String(url).includes('/latest')) {
          return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve(JSON.stringify(latestBody35 || { ok: true, delivery: null, deliveries: [] })) });
        }
        return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') });
      };
      win.MediaRecorder = class { constructor() { this.state = 'inactive'; } static isTypeSupported() { return false; } start() {} stop() {} };
      const Sock = class extends MockWS {}; Sock.CONNECTING = 0; Sock.OPEN = 1; Sock.CLOSING = 2; Sock.CLOSED = 3; win.WebSocket = Sock;
      // A persisted desktop session: boot resumes the room (WS stays CONNECTING
      // in the mock — exactly the dead-link regime the poll fallback covers).
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ phoneSessionCode: 'POLL01' }));
    },
  });
  await sleep(150);
  const doc35 = dom35.window.document;
  const vis35 = () => { dom35.window.document.dispatchEvent(new dom35.window.Event('visibilitychange')); };

  // (a) Two deliveries wait at the room; the foreground sweep lands BOTH in
  //     order through the normal handler (newest ends up on the clipboard).
  latestBody35 = {
    ok: true,
    age_ms: 5,
    delivery: { message_type: 'phone_delivery', text: 'Poll two.', delivery_id: 'p2' },
    deliveries: [
      { message_type: 'phone_delivery', text: 'Poll one.', delivery_id: 'p1' },
      { message_type: 'phone_delivery', text: 'Poll two.', delivery_id: 'p2' },
    ],
  };
  vis35();
  await sleep(120);
  check('s35a: the foreground sweep GETs /latest', fetch35.some((u) => u.includes('/api/session/POLL01/latest')), fetch35.join(','));
  check('s35a: the newest swept delivery reaches the clipboard', (w35._clip || '').includes('Poll two.'), JSON.stringify(w35._clip));

  // (b) Re-sweeping the same ring is deduped by the persisted id ring.
  w35._clip = 'SWEPT';
  vis35();
  await sleep(120);
  check('s35b: a repeat sweep is deduped (no re-copy)', w35._clip === 'SWEPT', JSON.stringify(w35._clip));

  // (c) Old-worker shape: no deliveries[] — the single delivery still lands.
  latestBody35 = { ok: true, age_ms: 5, delivery: { message_type: 'phone_delivery', text: 'Old worker note.', delivery_id: 'p3' } };
  vis35();
  await sleep(120);
  check('s35c: an old worker single-delivery shape still lands', (w35._clip || '').includes('Old worker note.'), JSON.stringify(w35._clip));

  // (d) End session: the poll timer is torn down with the rest of the link.
  doc35.getElementById('phoneStopBtn').click();
  await sleep(30);
  const polls0 = fetch35.filter((u) => u.includes('/latest')).length;
  vis35();
  await sleep(120);
  check('s35d: no sweeps after the session ends', fetch35.filter((u) => u.includes('/latest')).length === polls0, fetch35.filter((u) => u.includes('/latest')).length - polls0 + ' extra');
}

// ===== Scenario 36: desktop-presence pill (phone) =====
// The phone used to learn the desktop was gone only AFTER a dictation's
// zero-listener ack. The big screen now polls GET /status and shows
// "Desktop ✓ / not listening" BEFORE the clinician speaks — a cue, never a
// gate; hidden on any failure/404 (old worker) so it can never mislead. A
// positive poll with queued notes flushes them immediately.
console.log('--- scenario 36: desktop-presence pill (phone /status poll) ---');
{
  const fetch36 = [];
  let status36 = { ok: true, listeners: 1, buffered: 0 }; // /status answer (null => 404)
  let deliver36 = 'fail';
  const dom36 = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true });
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => { micTrack.readyState = 'live'; micTrack.muted = false; return Promise.resolve(mockStream); }, addEventListener: () => {} };
      win.fetch = (url) => {
        fetch36.push(String(url));
        if (String(url).includes('/status')) {
          if (!status36) return Promise.resolve({ ok: false, status: 404, text: () => Promise.resolve('Not found') });
          return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve(JSON.stringify(status36)) });
        }
        if (String(url).includes('/deliver')) {
          if (deliver36 === 'fail') return Promise.resolve({ ok: false, status: 500, text: () => Promise.resolve('boom') });
          return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') });
        }
        return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"text":"x"}') });
      };
      win.MediaRecorder = class { constructor() { this.state = 'inactive'; } static isTypeSupported() { return false; } start() {} stop() {} };
      const Sock = class extends MockWS {}; Sock.CONNECTING = 0; Sock.OPEN = 1; Sock.CLOSING = 2; Sock.CLOSED = 3; win.WebSocket = Sock;
      // A joined phone with one stranded note bound to this code: the flush-on-
      // presence leg proves a positive /status delivers it immediately.
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({
        joinedSessionCode: 'STAT01', micGranted: true,
        pendingDeliveries: [{ id: 'stat-1', text: 'Stranded note.', ts: Date.now(), code: 'STAT01' }],
      }));
    },
  });
  await sleep(200); // boot: join restores -> big surface -> immediate /status poll (+ the boot flush fails, keeping the note queued)
  const doc36 = dom36.window.document;
  const pill36 = doc36.getElementById('bigDesktopPill');
  check('s36: the boot poll hits /status', fetch36.some((u) => u.includes('/api/session/STAT01/status')), fetch36.join(',').slice(0, 200));
  check('s36: listeners>0 shows Desktop ✓', pill36.style.display !== 'none' && pill36.textContent.includes('Desktop ✓'), pill36.textContent);

  // Presence + queued note => immediate flush (no backoff wait).
  deliver36 = 'ok';
  dom36.window.dispatchEvent(new dom36.window.Event('focus')); // focus re-polls status (and flushes on presence)
  await sleep(250);
  const q36 = JSON.parse(dom36.window.localStorage.getItem('scribe_v2_settings_v9')).pendingDeliveries || [];
  check('s36: presence + queued note flushes immediately', q36.length === 0, JSON.stringify(q36));

  // Zero listeners => the pill warns BEFORE dictating.
  status36 = { ok: true, listeners: 0, buffered: 0 };
  dom36.window.dispatchEvent(new dom36.window.Event('focus'));
  await sleep(120);
  check('s36: zero listeners shows "not listening"', pill36.textContent.includes('not listening') && pill36.className.includes('bad'), pill36.textContent + '/' + pill36.className);
  // The CHANGE is also said in words with a next step (the pill alone left the
  // status contradicting it), as a warn — and only once per transition.
  const st36 = doc36.getElementById('status');
  check('s36: the desktop going away is explained in the status (warn, names the code, offers Leave)', st36.className.includes('warn') && /No desktop is listening for code STAT01/.test(st36.textContent) && /Leave/.test(st36.textContent), st36.className + ' / ' + st36.textContent);
  const bigStatus36 = doc36.getElementById('bigStatus').textContent;
  check('s36: the phone screen shows that explanation', /No desktop is listening/.test(bigStatus36), bigStatus36);
  dom36.window.dispatchEvent(new dom36.window.Event('focus'));
  await sleep(120);
  check('s36: a steady "not listening" does not re-announce', st36.className.includes('warn') && /No desktop is listening/.test(st36.textContent), st36.className);
  status36 = { ok: true, listeners: 1, buffered: 0 };
  dom36.window.dispatchEvent(new dom36.window.Event('focus'));
  await sleep(120);
  check('s36: the desktop coming back clears the warn (neutral, not DONE)', !st36.className.includes('warn') && !st36.className.includes('ok') && /listening again/.test(st36.textContent), st36.className + ' / ' + st36.textContent);
  status36 = { ok: true, listeners: 0, buffered: 0 };
  dom36.window.dispatchEvent(new dom36.window.Event('focus'));
  await sleep(120);

  // Old worker (404) => the pill hides rather than mislead.
  status36 = null;
  dom36.window.dispatchEvent(new dom36.window.Event('focus'));
  await sleep(120);
  check('s36: a 404 /status hides the pill (old worker)', pill36.style.display === 'none', pill36.style.display);

  // Leave tears the pill down with the join.
  status36 = { ok: true, listeners: 1, buffered: 0 };
  doc36.getElementById('phoneLeaveBtn').click();
  await sleep(30);
  check('s36: Leave hides the presence pill', pill36.style.display === 'none', pill36.style.display);
}

// ===== Scenario 25w: joined + degraded outcome — the relay ack must WARN, never doneBeep =====
// A large speaker-filter cut is a degraded outcome. On a joined phone the relay
// ack owns the outcome cue — and before this fix a "delivered" ack played the
// clean doneBeep over degraded content. Now: delivered + degraded ⇒ VERIFY
// status + warnBeep.
console.log('--- scenario 25w: joined degraded outcome gets warnBeep on the delivered ack ---');
{
  const vibes25w = [];
  const dom25w = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true });
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.vibrate = (p) => { vibes25w.push(p); return true; };
      win.navigator.mediaDevices = { getUserMedia: () => { micTrack.readyState = 'live'; micTrack.muted = false; return Promise.resolve(mockStream); }, addEventListener: () => {} };
      win.MediaRecorder = class {
        constructor() { this.state = 'inactive'; }
        static isTypeSupported() { return false; }
        start() { this.state = 'recording'; }
        stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(2048)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); }
      };
      const Sock = class extends MockWS {}; Sock.CONNECTING = 0; Sock.OPEN = 1; Sock.CLOSING = 2; Sock.CLOSED = 3; win.WebSocket = Sock;
      // Two speakers, 3 of 9 words from a bystander: a LARGE (>=15%) removal ⇒ degraded.
      const words = ['Assessment', 'and', 'plan', 'continue', 'current', 'medications'].map((t) => ({ text: t, type: 'word', speaker_id: 'speaker_0' }))
        .concat(['did', 'you', 'eat'].map((t) => ({ text: t, type: 'word', speaker_id: 'speaker_1' })));
      win.fetch = (url) => {
        if (String(url).includes('/deliver')) {
          return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') });
        }
        return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve(JSON.stringify({ text: 'Assessment and plan continue current medications did you eat', words: words })) });
      };
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ joinedSessionCode: 'JOINW1', micGranted: true }));
    },
  });
  await sleep(180); // boot: persisted join restores -> big-button surface (diarize applies)
  const doc25w = dom25w.window.document;
  doc25w.getElementById('apiKey').value = 'test-key';
  micRms = 0.05;
  doc25w.getElementById('recordBtn').click();
  await sleep(140);
  doc25w.getElementById('recordBtn').click();
  await sleep(450); // upload -> degraded filter -> relay ack (listeners:1)
  const st25w = doc25w.getElementById('status');
  check('s25w: delivered ack on a degraded outcome says VERIFY (not Done!)',
    st25w.textContent.includes('VERIFY') && !st25w.textContent.includes('Done!'), st25w.textContent);
  check('s25w: degraded relay status is warn class', st25w.className.includes('warn'), st25w.className);
  check('s25w: the outcome haptic is the WARN pattern, not done',
    JSON.stringify(vibes25w[vibes25w.length - 1]) === JSON.stringify([90, 90, 90]), JSON.stringify(vibes25w));
  check('s25w: the filtered primary text still reached the local clipboard',
    (dom25w.window._clip || '').includes('Assessment and plan continue current medications') && !(dom25w.window._clip || '').includes('did you eat'),
    JSON.stringify(dom25w.window._clip));
}

// ===== Scenario 39: transcript-coverage guard =====
// The reported failure: a multi-minute dictation came back half-transcribed with
// a clean "Done!". The guard compares the transcript's last word end-time (and
// the service's decoded duration) against the speech the gate observed; a big
// shortfall is a degraded WARN — text still delivered — with a diag ring entry.
console.log('--- scenario 39: transcript-coverage guard ---');
{
  const mk39Dom = (state) => new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true });
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
      // Skewable clock: the page's Date.now reads real time + skewMs, so a
      // "5-minute take" runs in milliseconds of wall time. The AudioContext
      // clock follows the same skewed time so the gate's hold/close advances.
      const realNow = Date.now.bind(Date);
      win.Date.now = () => realNow() + state.skewMs;
      const t0 = realNow();
      win.AudioContext = class extends MockAudioCtx {
        constructor() {
          super();
          Object.defineProperty(this, 'currentTime', { get: () => (realNow() + state.skewMs - t0) / 1000, configurable: true });
        }
      };
      win.navigator.mediaDevices = { getUserMedia: () => { micTrack.readyState = 'live'; micTrack.muted = false; return Promise.resolve(mockStream); }, addEventListener: () => {} };
      win.MediaRecorder = class {
        constructor() { this.state = 'inactive'; }
        static isTypeSupported() { return false; }
        start() { this.state = 'recording'; }
        stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(2048)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); }
      };
      const Sock = class extends MockWS {}; Sock.CONNECTING = 0; Sock.OPEN = 1; Sock.CLOSING = 2; Sock.CLOSED = 3; win.WebSocket = Sock;
      win.fetch = (url, fOpts) => new Promise((resolve, reject) => {
        const t = setTimeout(() => resolve({ ok: true, status: 200, text: () => Promise.resolve(JSON.stringify(state.body)) }), state.delayMs || 5);
        if (fOpts && fOpts.signal) fOpts.signal.addEventListener('abort', () => { clearTimeout(t); const e = new Error('aborted'); e.name = 'AbortError'; reject(e); });
      });
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ micGranted: true }));
    },
  });

  // One simulated take: speak (gate open), optionally go silent, then jump the
  // clock ~290 s so the take reads as multi-minute, tick once more, and stop.
  const run39 = async (body, opts) => {
    const state = { skewMs: 0, body: body, delayMs: (opts && opts.delayMs) || 0 };
    const dom = mk39Dom(state);
    await sleep(160); // boot (micGranted warms the graph)
    const doc39 = dom.window.document;
    doc39.getElementById('apiKey').value = 'test-key';
    micRms = 0.05;
    doc39.getElementById('recordBtn').click();
    await sleep(150); // gate opens; speech observed
    if (opts && opts.silenceTail) { micRms = 0.0001; await sleep(100); } // true silence (below FLATLINE_RMS)
    state.skewMs = 290000;
    await sleep(150); // ticks under the skewed clock (speech continues, or the gate closes)
    doc39.getElementById('recordBtn').click(); // stop -> upload
    await sleep(400 + ((opts && opts.delayMs) || 0));
    micRms = 0.05;
    return dom.window;
  };
  const w39 = (win, sel) => win.document.getElementById(sel);
  const wordsUntil = (endSec) => [
    { text: 'First', type: 'word', start: 0.5, end: 1.2 },
    { text: 'half', type: 'word', start: 1.3, end: 2.0 },
    { text: 'only', type: 'word', start: endSec - 1, end: endSec },
  ];

  // (a) transcript stops at ~60 s of a ~290 s spoken take -> degraded WARN,
  //     text delivered, coverage-shortfall in the diag ring.
  const winA = await run39({ text: 'First half only.', words: wordsUntil(60), audio_duration_secs: 290 });
  const stA = w39(winA, 'status');
  check('s39a: a half-covered transcript is a WARN, never Done!', stA.className.includes('warn') && !stA.textContent.includes('Done!'), stA.textContent + ' / ' + stA.className);
  check('s39a: the warn says INCOMPLETE + VERIFY', stA.textContent.includes('INCOMPLETE') && stA.textContent.includes('VERIFY'), stA.textContent);
  check('s39a: the (possibly partial) text is still delivered', (winA._clip || '').includes('First half only.'), JSON.stringify(winA._clip));
  const ring39 = JSON.parse(winA.localStorage.getItem('scribe_v2_micfail_v9') || '[]');
  check('s39a: coverage-shortfall recorded in the diag ring', ring39.length && ring39[0].reason === 'coverage-shortfall', JSON.stringify(ring39[0] || null));
  check('s39a: the diag carries the coverage numbers', ring39.length && ring39[0].diag.includes('lastWordEnd:60s') && ring39[0].diag.includes('deadBand:'), ring39.length ? ring39[0].diag : 'no entry');

  // (b) full coverage (last word ends near the take end) -> clean Done!.
  const winB = await run39({ text: 'Full note to the end.', words: wordsUntil(285), audio_duration_secs: 290 });
  const stB = w39(winB, 'status');
  check('s39b: full coverage stays a clean Done!', stB.textContent.includes('Done!') && stB.className.includes('ok'), stB.textContent + ' / ' + stB.className);

  // (c) words without timestamps + no duration (older shape / API drift) ->
  //     the guard no-ops; clean Done!.
  const winC = await run39({ text: 'No timestamps here.', words: [{ text: 'No', type: 'word' }, { text: 'timestamps', type: 'word' }] });
  const stC = w39(winC, 'status');
  check('s39c: missing timestamps/duration is a clean no-op', stC.textContent.includes('Done!') && stC.className.includes('ok'), stC.textContent);

  // (d) no words[] but the service decoded far less audio than recorded ->
  //     degraded WARN via the duration check.
  const winD = await run39({ text: 'Decoded a fraction.', audio_duration_secs: 120 });
  const stD = w39(winD, 'status');
  check('s39d: a short decoded duration is a WARN', stD.className.includes('warn') && stD.textContent.includes('INCOMPLETE'), stD.textContent + ' / ' + stD.className);

  // (e) the gate-open baseline: speech only in the first moments, then TRUE
  //     silence while the button stays held ~290 s -> the transcript "ends
  //     early" against wall-clock but NOT against observed speech -> clean.
  const winE = await run39({ text: 'Short remark.', words: [{ text: 'Short', type: 'word', start: 0.1, end: 0.4 }, { text: 'remark', type: 'word', start: 0.5, end: 0.9 }], audio_duration_secs: 290 }, { silenceTail: true });
  const stE = w39(winE, 'status');
  check('s39e: held-but-silent tail does NOT false-warn (gate baseline)', stE.textContent.includes('Done!') && stE.className.includes('ok'), stE.textContent + ' / ' + stE.className);
}

// ===== Scenario 40: duration-aware upload deadline =====
// A ~290 s take extends the transcription deadline to ~75 s; a response that
// arrives after 16 s (past the old flat 15 s abort) must still succeed.
console.log('--- scenario 40: duration-aware upload deadline (16 s response on a long take succeeds) ---');
{
  const state40 = { skewMs: 0, body: { text: 'Long take transcribed late but fine.', words: [{ text: 'fine', type: 'word', start: 288, end: 289 }], audio_duration_secs: 290 }, delayMs: 16000 };
  const dom40 = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true });
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
      const realNow = Date.now.bind(Date);
      win.Date.now = () => realNow() + state40.skewMs;
      const t0 = realNow();
      win.AudioContext = class extends MockAudioCtx {
        constructor() {
          super();
          Object.defineProperty(this, 'currentTime', { get: () => (realNow() + state40.skewMs - t0) / 1000, configurable: true });
        }
      };
      win.navigator.mediaDevices = { getUserMedia: () => { micTrack.readyState = 'live'; micTrack.muted = false; return Promise.resolve(mockStream); }, addEventListener: () => {} };
      win.MediaRecorder = class {
        constructor() { this.state = 'inactive'; }
        static isTypeSupported() { return false; }
        start() { this.state = 'recording'; }
        stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(2048)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); }
      };
      const Sock = class extends MockWS {}; Sock.CONNECTING = 0; Sock.OPEN = 1; Sock.CLOSING = 2; Sock.CLOSED = 3; win.WebSocket = Sock;
      win.fetch = (url, fOpts) => new Promise((resolve, reject) => {
        const t = setTimeout(() => resolve({ ok: true, status: 200, text: () => Promise.resolve(JSON.stringify(state40.body)) }), state40.delayMs);
        if (fOpts && fOpts.signal) fOpts.signal.addEventListener('abort', () => { clearTimeout(t); const e = new Error('aborted'); e.name = 'AbortError'; reject(e); });
      });
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ micGranted: true }));
    },
  });
  await sleep(160);
  const doc40 = dom40.window.document;
  doc40.getElementById('apiKey').value = 'test-key';
  micRms = 0.05;
  doc40.getElementById('recordBtn').click();
  await sleep(150);
  state40.skewMs = 290000; // the take "lasted" ~290 s -> deadline 15 s + min(60 s, 25%) = 75 s
  await sleep(150);
  doc40.getElementById('recordBtn').click(); // stop -> upload; response lands after 16 s REAL time
  await sleep(17000);
  const st40 = doc40.getElementById('status');
  check('s40: a 16 s transcription on a long take succeeds (old flat 15 s would abort)',
    st40.textContent.includes('Done!') && st40.className.includes('ok'), st40.textContent + ' / ' + st40.className);
  check('s40: the late text reached the clipboard', (dom40.window._clip || '').includes('Long take transcribed late'), JSON.stringify(dom40.window._clip));
}

// ===== Scenario 41: journal cap honesty =====
// A crash-recovery capped at JOURNAL_MAX_CHUNKS is REAL but PARTIAL — the
// banner must say only the first ~N minutes were saved. An uncapped one must not.
console.log('--- scenario 41: journal cap honesty ---');
{
  const JOURNAL_CAP = 1800; // mirrors JOURNAL_MAX_CHUNKS in worker.js
  const seedJournal = (idb, chunkCount) => new Promise((resolve, reject) => {
    const req = idb.open('scribe_v2_journal', 1);
    req.onupgradeneeded = () => {
      const db = req.result;
      db.createObjectStore('sessions', { keyPath: 'id' });
      const cs = db.createObjectStore('chunks', { keyPath: 'k', autoIncrement: true });
      cs.createIndex('sid', 'sid', { unique: false });
    };
    req.onsuccess = () => {
      const db = req.result;
      const tx = db.transaction(['sessions', 'chunks'], 'readwrite');
      tx.objectStore('sessions').put({ id: 'jSEED', createdAt: new Date().toISOString(), mimeType: 'audio/webm', joined: false, base: '', state: 'recording' });
      for (let i = 0; i < chunkCount; i++) tx.objectStore('chunks').put({ sid: 'jSEED', buf: new ArrayBuffer(1024) });
      tx.oncomplete = () => { db.close(); resolve(); };
      tx.onerror = () => reject(tx.error);
    };
    req.onerror = () => reject(req.error);
  });
  const mk41Dom = (idb) => new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true });
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.indexedDB = idb;
      win.navigator.mediaDevices = { getUserMedia: () => { micTrack.readyState = 'live'; micTrack.muted = false; return Promise.resolve(mockStream); }, addEventListener: () => {} };
      win.MediaRecorder = class { constructor() { this.state = 'inactive'; } static isTypeSupported() { return false; } start() { this.state = 'recording'; } stop() { this.state = 'inactive'; if (this.onstop) this.onstop(); } };
      const Sock = class extends MockWS {}; Sock.CONNECTING = 0; Sock.OPEN = 1; Sock.CLOSING = 2; Sock.CLOSED = 3; win.WebSocket = Sock;
      win.fetch = () => Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"text":"recovered"}') });
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({}));
    },
  });

  // (a) a capped orphan (exactly the cap) -> the banner admits the partial save.
  const idbCap = new IDBFactory();
  await seedJournal(idbCap, JOURNAL_CAP);
  const domCap = mk41Dom(idbCap);
  await sleep(400); // boot -> restoreJournal
  const msgCap = domCap.window.document.getElementById('journalRecoverMsg').textContent;
  const shownCap = domCap.window.document.getElementById('journalRecover').style.display !== 'none';
  check('s41a: a capped recovery banner shows', shownCap, 'display=' + domCap.window.document.getElementById('journalRecover').style.display);
  check('s41a: a capped recovery says only the first ~30 minutes were saved', msgCap.includes('first 30 minutes') && msgCap.includes('incomplete'), msgCap);

  // (b) an uncapped orphan -> no partial-save note.
  const idbOk = new IDBFactory();
  await seedJournal(idbOk, 3);
  const domOk = mk41Dom(idbOk);
  await sleep(400);
  const msgOk = domOk.window.document.getElementById('journalRecoverMsg').textContent;
  const shownOk = domOk.window.document.getElementById('journalRecover').style.display !== 'none';
  check('s41b: an uncapped recovery banner shows', shownOk, 'display=' + domOk.window.document.getElementById('journalRecover').style.display);
  check('s41b: an uncapped recovery has no partial-save note', !msgOk.includes('first 30 minutes'), msgOk);
}

// ===== Scenario 42: session-route protection (Worker router) =====
// The 6-char code routes; the access code GUARDS. With APP_PASSPHRASE set,
// every /api/session route requires it — checked before any DO exists, so a
// code scan can't read notes, forge deliveries, oracle /status, or run up DO
// instantiation costs. A deploy without APP_PASSPHRASE keeps code-only access.
console.log('--- scenario 42: session-route auth + rate limit + size cap ---');
{
  const roomCalls = [];
  const fakeNs = {
    idFromName: (n) => n,
    get: () => ({
      fetch: async (req) => {
        roomCalls.push(typeof req === 'string' ? req : String(req.url));
        return new Response(JSON.stringify({ ok: true, listeners: 1 }), { headers: { 'content-type': 'application/json' } });
      },
    }),
  };
  // Duck-typed requests (like scenario 21's) so the WS-upgrade path can be
  // exercised without WebSocketPair, and headers/IP are fully controlled.
  const mkReq = (path, o) => {
    o = o || {};
    const hdrs = {};
    for (const k of Object.keys(o.headers || {})) hdrs[k.toLowerCase()] = o.headers[k];
    if (!hdrs['cf-connecting-ip']) hdrs['cf-connecting-ip'] = o.ip || '9.9.9.1';
    return {
      url: 'https://dictation.test' + path,
      method: o.method || 'GET',
      headers: { get: (h) => hdrs[String(h).toLowerCase()] || null },
      text: async () => o.body || '',
    };
  };
  const env42 = { SESSION_ROOM: fakeNs, APP_PASSPHRASE: 'sesame', ELEVENLABS_API_KEY: 'srv-key' };
  const deliverBody = '{"message_type":"phone_delivery","text":"x","delivery_id":"d1"}';

  // (a) no auth -> 401 on every route, and the DO is never instantiated
  let r = await worker.default.fetch(mkReq('/api/session/AUTH01/latest'), env42);
  check('s42a: /latest without auth is 401', r.status === 401, r.status);
  r = await worker.default.fetch(mkReq('/api/session/AUTH01/deliver', { method: 'POST', body: deliverBody }), env42);
  check('s42a: /deliver without auth is 401', r.status === 401, r.status);
  r = await worker.default.fetch(mkReq('/api/session/AUTH01/status'), env42);
  check('s42a: /status without auth is 401 (no live-code oracle)', r.status === 401, r.status);
  r = await worker.default.fetch(mkReq('/api/session/AUTH01', { headers: { Upgrade: 'websocket' } }), env42);
  check('s42a: WS upgrade without auth is 401', r.status === 401, r.status);
  r = await worker.default.fetch(mkReq('/api/session/AUTH01/latest', { headers: { 'x-phone-auth': 'wrong' } }), env42);
  check('s42a: wrong auth is 401', r.status === 401, r.status);
  check('s42a: unauthenticated requests never reach the room', roomCalls.length === 0, roomCalls.length);

  // (b) right auth passes — header (fetches) and ?auth= (the WS path)
  r = await worker.default.fetch(mkReq('/api/session/AUTH01/latest', { headers: { 'x-phone-auth': 'sesame' } }), env42);
  check('s42b: header auth reaches the room', r.status === 200 && roomCalls.length === 1, r.status + '/' + roomCalls.length);
  r = await worker.default.fetch(mkReq('/api/session/AUTH01/latest?auth=sesame'), env42);
  check('s42b: query-param auth reaches the room (WS cannot set headers)', r.status === 200 && roomCalls.length === 2, r.status + '/' + roomCalls.length);
  r = await worker.default.fetch(mkReq('/api/session/AUTH01/deliver', { method: 'POST', headers: { 'x-phone-auth': 'sesame' }, body: deliverBody }), env42);
  check('s42b: authed /deliver flows through', r.status === 200 && roomCalls.length === 3, r.status + '/' + roomCalls.length);

  // (c) oversized /deliver is rejected before the room (persisted ring + broadcast abuse lever)
  const bigBody = '{"message_type":"phone_delivery","text":"' + 'A'.repeat(120 * 1024) + '","delivery_id":"d2"}';
  r = await worker.default.fetch(mkReq('/api/session/AUTH01/deliver', { method: 'POST', headers: { 'x-phone-auth': 'sesame' }, body: bigBody }), env42);
  check('s42c: an oversized /deliver is 413 and never reaches the room', r.status === 413 && roomCalls.length === 3, r.status + '/' + roomCalls.length);

  // (d) a deploy with no APP_PASSPHRASE keeps the code-only behavior (BYO self-host)
  const before = roomCalls.length;
  r = await worker.default.fetch(mkReq('/api/session/AUTH01/latest', { ip: '9.9.9.2' }), { SESSION_ROOM: fakeNs });
  check('s42d: without APP_PASSPHRASE the routes stay open', r.status === 200 && roomCalls.length === before + 1, r.status);

  // (e) failed auth from one IP escalates to 429; a VALID request from the
  // same IP is unaffected (the fails budget is only consulted on failed auth)
  let last = 0;
  for (let i = 0; i < 30; i++) {
    r = await worker.default.fetch(mkReq('/api/session/AUTH01/latest', { ip: '9.9.9.3' }), env42);
    last = r.status;
  }
  check('s42e: repeated failed auth escalates to 429', last === 429, last);
  r = await worker.default.fetch(mkReq('/api/session/AUTH01/latest', { headers: { 'x-phone-auth': 'sesame' }, ip: '9.9.9.3' }), env42);
  check('s42e: valid auth still passes from that IP', r.status === 200, r.status);

  // (f) the per-IP total-volume cap answers 429 (bounds DO-instantiation cost)
  let sawTotal429 = false;
  for (let i = 0; i < 650 && !sawTotal429; i++) {
    r = await worker.default.fetch(mkReq('/api/session/AUTH01/status', { headers: { 'x-phone-auth': 'sesame' }, ip: '9.9.9.4' }), env42);
    if (r.status === 429) sawTotal429 = true;
  }
  check('s42f: per-IP total volume caps at 429', sawTotal429);

  // (g) the GLOBAL Cloudflare rate-limit binding (env.SESSION_RL / SESSION_FAIL_RL).
  // A stub limiter reports {success} and records its keys; the router must
  // consult it BEFORE the DO, key it by client IP, spend the FAIL budget only
  // on failed auth, and FAIL OPEN if the binding errors (a limiter hiccup must
  // never 500 a real delivery).
  const rlCalls = { total: [], fail: [] };
  const mkLimiter = (sink, ok) => ({ limit: async ({ key }) => { sink.push(key); return { success: ok }; } });

  // total-volume limiter says "over": even a correctly-authed request is 429'd,
  // before the room, keyed by the caller's IP.
  const roomBefore = roomCalls.length;
  const envBlock = { ...env42, SESSION_RL: mkLimiter(rlCalls.total, false) };
  r = await worker.default.fetch(mkReq('/api/session/AUTH01/latest', { headers: { 'x-phone-auth': 'sesame' }, ip: '7.7.7.1' }), envBlock);
  check('s42g: the global total limiter 429s before the room', r.status === 429 && roomCalls.length === roomBefore, r.status + '/' + (roomCalls.length - roomBefore));
  check('s42g: the global limiter is keyed by client IP', rlCalls.total[rlCalls.total.length - 1] === '7.7.7.1', rlCalls.total.join(','));

  // total-volume limiter says "ok" -> the request flows through to the room.
  const envOk = { ...env42, SESSION_RL: mkLimiter([], true), SESSION_FAIL_RL: mkLimiter(rlCalls.fail, true) };
  r = await worker.default.fetch(mkReq('/api/session/AUTH01/latest', { headers: { 'x-phone-auth': 'sesame' }, ip: '7.7.7.2' }), envOk);
  check('s42g: a permitted global check flows through to the room', r.status === 200, r.status);
  check('s42g: the fail limiter is NOT spent on a SUCCESSFUL auth', rlCalls.fail.length === 0, rlCalls.fail.length);

  // failed auth with the global fail limiter over-limit -> 429 (not 401).
  const envFail = { ...env42, SESSION_RL: mkLimiter([], true), SESSION_FAIL_RL: mkLimiter(rlCalls.fail, false) };
  r = await worker.default.fetch(mkReq('/api/session/AUTH01/latest', { headers: { 'x-phone-auth': 'wrong' }, ip: '7.7.7.3' }), envFail);
  check('s42g: the global fail limiter escalates a bad-auth to 429', r.status === 429, r.status);
  check('s42g: the fail limiter IS spent on a FAILED auth', rlCalls.fail.length === 1 && rlCalls.fail[0] === '7.7.7.3', rlCalls.fail.join(','));

  // a THROWING limiter must fail open: a correctly-authed delivery still lands.
  const roomBefore2 = roomCalls.length;
  const envThrow = { ...env42, SESSION_RL: { limit: async () => { throw new Error('limiter down'); } } };
  r = await worker.default.fetch(mkReq('/api/session/AUTH01/deliver', { method: 'POST', headers: { 'x-phone-auth': 'sesame' }, body: deliverBody, ip: '7.7.7.4' }), envThrow);
  check('s42g: a throwing limiter FAILS OPEN (delivery still reaches the room)', r.status === 200 && roomCalls.length === roomBefore2 + 1, r.status + '/' + (roomCalls.length - roomBefore2));
}

// ===== Scenario 42c: the client sends link auth; a 401 is LOUD =====
console.log('--- scenario 42c: client link auth + loud 401 ---');
{
  const resShared = await worker.default.fetch(new Request('https://dictation.test/'), { ELEVENLABS_API_KEY: 'srv-key', APP_PASSPHRASE: 'sesame' });
  const htmlShared = await resShared.text();

  // (a) desktop, shared mode, NO saved access code: starting the phone session
  // warns loudly at setup time (not after the first refused delivery), and the
  // WS URL carries no auth (nothing to send).
  const socks42 = [];
  const dom42 = new JSDOM(htmlShared, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve(mockStream), addEventListener: () => {} };
      win.MediaRecorder = class { constructor() { this.state = 'inactive'; } static isTypeSupported() { return false; } start() { this.state = 'recording'; } stop() { this.state = 'inactive'; if (this.onstop) this.onstop(); } };
      win.fetch = () => Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true}') });
      const Sock = class extends MockWS { constructor(url) { super(url); socks42.push(this); } };
      Sock.CONNECTING = 0; Sock.OPEN = 1; Sock.CLOSING = 2; Sock.CLOSED = 3;
      win.WebSocket = Sock;
    },
  });
  await sleep(180);
  const doc42 = dom42.window.document;
  const st42 = () => doc42.getElementById('status').textContent;
  doc42.getElementById('phoneStartBtn').click();
  await sleep(30);
  check('s42c-a: starting the link without the access code warns loudly',
    st42().includes('requires the access code') && doc42.getElementById('status').className.includes('err'), st42());
  const bareSock = socks42.find((s) => s.url.includes('/api/session/'));
  check('s42c-a: no auth query rides the WS when no code is saved', bareSock && bareSock.url.indexOf('auth=') === -1, bareSock && bareSock.url);

  // (b) with the code saved, a fresh session's WS upgrade carries ?auth=
  doc42.getElementById('phoneStopBtn').click();
  doc42.getElementById('passphrase').value = 'sesame';
  doc42.getElementById('phoneStartBtn').click();
  await sleep(30);
  const authedSock = socks42.filter((s) => s.url.includes('/api/session/')).pop();
  check('s42c-b: the listener WS carries ?auth=', authedSock && authedSock.url.includes('?auth=sesame'), authedSock && authedSock.url);
  check('s42c-b: with the code saved the start status is clean', !st42().includes('requires the access code'), st42());

  // (c) joined phone: the /status poll and the delivery POST carry the header;
  // a 401'd delivery fails LOUD (naming the access code) and stays queued.
  const fetch42p = [];
  let deliver42p = 'ok'; // 'ok' | '401'
  const dom42p = new JSDOM(htmlShared, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true });
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => { micTrack.readyState = 'live'; micTrack.muted = false; return Promise.resolve(mockStream); }, addEventListener: () => {} };
      win.MediaRecorder = class { constructor() { this.state = 'inactive'; } static isTypeSupported() { return false; } start() { this.state = 'recording'; } stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(2048)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); } };
      const Sock = class extends MockWS {}; Sock.CONNECTING = 0; Sock.OPEN = 1; Sock.CLOSING = 2; Sock.CLOSED = 3; win.WebSocket = Sock;
      win.fetch = (url, opts) => {
        const u = String(url);
        fetch42p.push({ url: u, opts: opts || {} });
        if (u.includes('/deliver')) {
          if (deliver42p === '401') return Promise.resolve({ ok: false, status: 401, text: () => Promise.resolve('{"error":"auth"}') });
          return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') });
        }
        if (u.includes('/status')) return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1,"buffered":0}') });
        return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"text":"Auth take."}') });
      };
      // saveApiKey:true — credentials only restore from localStorage when the
      // user opted to remember them (same gate the real app applies).
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ joinedSessionCode: 'AUTH42', micGranted: true, saveApiKey: true }));
      win.localStorage.setItem('scribe_v2_passphrase_v9', 'sesame');
    },
  });
  await sleep(200);
  const doc42p = dom42p.window.document;
  const st42p = () => doc42p.getElementById('status').textContent;
  const hdr = (c) => (c.opts && c.opts.headers && c.opts.headers['x-phone-auth']) || '';
  const statusPoll = fetch42p.find((c) => c.url.includes('/api/session/AUTH42/status'));
  check('s42c-c: the boot /status poll carries the auth header', statusPoll && hdr(statusPoll) === 'sesame', statusPoll && JSON.stringify(statusPoll.opts.headers));

  micRms = 0.05;
  doc42p.getElementById('recordBtn').click();
  await sleep(120);
  doc42p.getElementById('recordBtn').click();
  await sleep(500);
  const deliverCall = fetch42p.find((c) => c.url.includes('/api/session/AUTH42/deliver') && String(c.opts.body || '').includes('phone_delivery'));
  check('s42c-c: the delivery POST carries the auth header', deliverCall && hdr(deliverCall) === 'sesame', deliverCall && JSON.stringify(deliverCall.opts.headers));
  check('s42c-c: the authed delivery lands (Done!)', st42p().includes('Done!'), st42p());

  // the 401 leg: refused delivery -> loud, names the fix, text stays queued
  deliver42p = '401';
  doc42p.getElementById('recordBtn').click();
  await sleep(120);
  doc42p.getElementById('recordBtn').click();
  await sleep(600);
  check('s42c-c: a 401 delivery fails LOUD naming the access code',
    st42p().includes('ACCESS CODE') && doc42p.getElementById('status').className.includes('err'), st42p());
  const chip42 = doc42p.getElementById('bigQueueChip');
  check('s42c-c: the refused note stays queued (chip visible)', chip42.style.display !== 'none' && chip42.textContent.includes('waiting to send'), chip42.textContent);

  // heal: auth accepted again -> the queue chip tap delivers and clears
  deliver42p = 'ok';
  chip42.click();
  await sleep(300);
  check('s42c-c: after auth heals, the queued note delivers and the chip clears', chip42.style.display === 'none', chip42.style.display);
}


// ─────────────────────────────────────────────────────────────────────────────
// 43. [PERF] Per-take latency instrumentation: every finalized take lands one
//     entry in the timing ring (success AND loud failure), the Worker's
//     Server-Timing split is folded in, the ring is bounded, and the Advanced
//     readout reflects the newest take.
// ─────────────────────────────────────────────────────────────────────────────
{
  console.log('--- scenario 43: per-take timing instrumentation ---');
  const fetch43 = [];
  let body43 = { status: 200, body: { text: 'Timed note.' } };
  let w43;
  const dom43 = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      w43 = win;
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve(mockStream), addEventListener() {} };
      win.MediaRecorder = class {
        constructor() { this.state = 'inactive'; }
        static isTypeSupported() { return false; }
        start() { this.state = 'recording'; }
        stop() {
          if (this.state === 'inactive') return;
          this.state = 'inactive';
          if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(4096)], { type: 'audio/webm' }) });
          if (this.onstop) this.onstop();
        }
      };
      win.fetch = (url, opts) => {
        fetch43.push({ url: String(url), opts });
        return new Promise((r) => setTimeout(() => r({
          ok: body43.status < 300, status: body43.status,
          headers: { get: (k) => (String(k).toLowerCase() === 'server-timing' ? 'parse;dur=12, el;dur=640, worker;dur=655' : null) },
          text: () => Promise.resolve(JSON.stringify(body43.body)),
        }), 30));
      };
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ saveApiKey: true, micGranted: true }));
      win.localStorage.setItem('elevenlabs_api_key_browser_v9', 'k-43');
    },
  });
  await sleep(150);
  const doc43 = dom43.window.document;
  const ring43 = () => { try { return JSON.parse(w43.localStorage.getItem('scribe_v2_timing_v9') || '[]'); } catch (e) { return []; } };

  check('s43: the timing ring starts empty', ring43().length === 0, ring43().length);
  check('s43: Advanced exposes the readout + copy/clear controls',
    !!doc43.getElementById('timingReadout') && !!doc43.getElementById('copyTimingBtn') && !!doc43.getElementById('clearTimingBtn'));

  micRms = 0.05;
  doc43.getElementById('recordBtn').click();
  await sleep(140);
  doc43.getElementById('recordBtn').click();
  await sleep(700);

  const log43 = ring43();
  check('s43: a finished take records exactly one entry', log43.length === 1, log43.length);
  const e43 = log43[0] || {};
  check('s43: the outcome is recorded as ok', e43.outcome === 'ok', e43.outcome);
  check('s43: release->clipboard total is measured', typeof e43.total === 'number' && e43.total >= 0, e43.total);
  check('s43: the service leg is measured', typeof e43.service === 'number' && e43.service > 0, e43.service);
  check('s43: the Worker Server-Timing split is folded in (el/parse/worker)',
    e43.elMs === 640 && e43.parseMs === 12 && e43.workerMs === 655, JSON.stringify([e43.elMs, e43.parseMs, e43.workerMs]));
  check('s43: net = service minus the Worker-reported time (our own network cost)',
    e43.net === Math.max(0, e43.service - 655), JSON.stringify([e43.net, e43.service]));
  check('s43: the upload size and take length ride along', e43.kb > 0 && e43.recMs > 0, JSON.stringify([e43.kb, e43.recMs]));
  check('s43: the tail added by the look-ahead is recorded', typeof e43.tailMs === 'number' && e43.tailMs > 0, e43.tailMs);
  check('s43: the readout shows the newest take',
    (doc43.getElementById('timingReadout').textContent || '').includes('Last take:'),
    doc43.getElementById('timingReadout').textContent);

  // A LOUD FAILURE must be measured too — those timings are the interesting ones.
  body43 = { status: 500, body: { error: 'service exploded' } };
  doc43.getElementById('recordBtn').click();
  await sleep(140);
  doc43.getElementById('recordBtn').click();
  await sleep(900);
  const log43b = ring43();
  check('s43: a FAILED take is also recorded', log43b.length === 2, log43b.length);
  check('s43: the failed take is tagged as a failure outcome',
    log43b[0].outcome === 'empty' || log43b[0].outcome === 'unexpected', log43b[0].outcome);

  // Bounded ring: seed past the cap, take once, confirm it is trimmed.
  const seed = [];
  for (let i = 0; i < 70; i++) seed.push({ at: 'x' + i, outcome: 'ok', total: i });
  w43.localStorage.setItem('scribe_v2_timing_v9', JSON.stringify(seed));
  body43 = { status: 200, body: { text: 'Capped note.' } };
  doc43.getElementById('recordBtn').click();
  await sleep(140);
  doc43.getElementById('recordBtn').click();
  await sleep(700);
  check('s43: the ring is bounded to TIMING_LOG_MAX (50)', ring43().length === 50, ring43().length);

  doc43.getElementById('clearTimingBtn').click();
  await sleep(20);
  check('s43: clearing empties the ring', ring43().length === 0, ring43().length);
}

// ─────────────────────────────────────────────────────────────────────────────
// 44. [UI] Window-wide recording cue: body[data-state] mirrors the SAME derived
//     state the big screen uses, the title/favicon follow, the per-device tint
//     mode persists, and the CSS never applies the wash under the phone overlay.
// ─────────────────────────────────────────────────────────────────────────────
{
  console.log('--- scenario 44: window-wide recording cue ---');
  let w44;
  const dom44 = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      w44 = win;
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve(mockStream), addEventListener() {} };
      win.MediaRecorder = class {
        constructor() { this.state = 'inactive'; }
        static isTypeSupported() { return false; }
        start() { this.state = 'recording'; }
        stop() {
          if (this.state === 'inactive') return;
          this.state = 'inactive';
          if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(4096)], { type: 'audio/webm' }) });
          if (this.onstop) this.onstop();
        }
      };
      win.fetch = () => Promise.resolve({
        ok: true, status: 200, headers: { get: () => null },
        text: () => Promise.resolve(JSON.stringify({ text: 'Cue note.' })),
      });
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ saveApiKey: true, micGranted: true }));
      win.localStorage.setItem('elevenlabs_api_key_browser_v9', 'k-44');
    },
  });
  await sleep(150);
  const doc44 = dom44.window.document;
  const body44 = doc44.body;
  const baseTitle = doc44.title;

  check('s44: the state edge overlay exists', !!doc44.getElementById('stateEdge'));
  check('s44: the tint mode defaults to the full-window wash', body44.classList.contains('tint-full'), body44.className);
  check('s44: idle is the resting state', body44.getAttribute('data-state') === 'idle', body44.getAttribute('data-state'));

  micRms = 0.05;
  doc44.getElementById('recordBtn').click();
  await sleep(140);
  check('s44: recording paints the window red', body44.getAttribute('data-state') === 'rec', body44.getAttribute('data-state'));
  check('s44: the tab title announces REC', doc44.title.includes('REC'), doc44.title);
  check('s44: the favicon swaps to a state disc',
    (doc44.getElementById('faviconLink').getAttribute('href') || '').startsWith('data:image/svg+xml'),
    doc44.getElementById('faviconLink').getAttribute('href'));

  doc44.getElementById('recordBtn').click();
  await sleep(900);
  check('s44: a delivered take lands on the ok state', body44.getAttribute('data-state') === 'ok', body44.getAttribute('data-state'));
  check('s44: the title returns to a non-REC state', !doc44.title.includes('REC'), doc44.title);

  // Per-device mode switch: "off" drops both wash classes and persists.
  const tint44 = doc44.getElementById('windowTint');
  tint44.value = 'off';
  tint44.dispatchEvent(new dom44.window.Event('change'));
  await sleep(320);
  check('s44: turning the cue off removes both wash classes',
    !body44.classList.contains('tint-full') && !body44.classList.contains('tint-border'), body44.className);
  const saved44 = JSON.parse(w44.localStorage.getItem('scribe_v2_settings_v9') || '{}');
  check('s44: the tint mode persists per device', saved44.windowTint === 'off', saved44.windowTint);

  tint44.value = 'border';
  tint44.dispatchEvent(new dom44.window.Event('change'));
  await sleep(320);
  check('s44: border mode applies its own class', body44.classList.contains('tint-border'), body44.className);

  // The phone overlay owns its own screen state — the wash must never apply there.
  check('s44: the CSS excludes the wash under body.bigbtn',
    html.includes('body.tint-full[data-state="rec"]:not(.bigbtn)') &&
    html.includes('body.tint-border[data-state="rec"]:not(.bigbtn)'));
  check('s44: base title is restorable (kept for the idle state)', typeof baseTitle === 'string' && baseTitle.length > 0, baseTitle);
}

// ─────────────────────────────────────────────────────────────────────────────
// 45. [ACCURACY] Gate look-ahead + release tail. The delay sits in the RECORDED
//     branch only (the analyser stays undelayed, so the watchdog/probe/meter and
//     the coverage baseline are untouched), the recorder stop is DEFERRED by the
//     tail so the delay line drains, the recorder still stops exactly once, and
//     setting both sliders to 0 restores the immediate stop.
// ─────────────────────────────────────────────────────────────────────────────
{
  console.log('--- scenario 45: no gate, fixed release tail ---');
  resetAudioWiring();
  let w45;
  let recorder45 = null;
  let stopCount45 = 0;
  const mkDom45 = (settings) => new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      w45 = win;
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve(mockStream), addEventListener() {} };
      win.MediaRecorder = class {
        constructor() { this.state = 'inactive'; recorder45 = this; }
        static isTypeSupported() { return false; }
        start() { this.state = 'recording'; }
        stop() {
          if (this.state === 'inactive') return;
          this.state = 'inactive';
          stopCount45++;
          if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(4096)], { type: 'audio/webm' }) });
          if (this.onstop) this.onstop();
        }
      };
      win.fetch = () => Promise.resolve({
        ok: true, status: 200, headers: { get: () => null },
        text: () => Promise.resolve(JSON.stringify({ text: 'Tail note.' })),
      });
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify(Object.assign({ saveApiKey: true, micGranted: true }, settings)));
      win.localStorage.setItem('elevenlabs_api_key_browser_v9', 'k-45');
    },
  });

  const dom45 = mkDom45({});
  await sleep(150);
  const doc45 = dom45.window.document;

  // 2026-11-21: no noise gate and no look-ahead. The graph is
  //   mic -> makeup gain -> high-pass -> destination (recorded)
  //                                 \-> analyser (read-only leaf)
  // and the only capture shaping left is the fixed release tail (150 ms since
  // 2026-12-14; 80 until 2026-12-06, then 250).
  check('s45: the look-ahead and release-tail sliders are gone', !doc45.getElementById('gateLookahead') && !doc45.getElementById('releaseTail'));

  micRms = 0.05;
  doc45.getElementById('recordBtn').click();
  await sleep(150);

  check('s45: no DelayNode is created (no look-ahead)', audioWiring.delays.length === 0, audioWiring.delays.length);
  const hp45 = audioWiring.biquads[audioWiring.biquads.length - 1];
  check('s45: the high-pass is fixed at 85 Hz', hp45 && hp45.frequency.value === 85, hp45 && hp45.frequency.value);
  check('s45: the high-pass feeds the analyser directly', !!(hp45 && hp45.out.some((n) => n && n._kind === 'analyser')));
  check('s45: the high-pass feeds the RECORDED destination directly (no gate in between)',
    !!(hp45 && hp45.out.some((n) => n && n._kind === 'dest')), hp45 && hp45.out.map((n) => n && n._kind).join(','));
  const gainsInto = audioWiring.gains.filter((g) => g.out.some((n) => n && n._kind === 'dest'));
  check('s45: no gain node (gate) sits in front of the destination', gainsInto.length === 0, gainsInto.length);
  const analyser45 = audioWiring.analysers[audioWiring.analysers.length - 1];
  check('s45: the analyser is a read-only leaf', analyser45 && analyser45.out.length === 0, analyser45 && analyser45.out.length);

  // The stop is DEFERRED by the 150 ms release tail.
  stopCount45 = 0;
  doc45.getElementById('recordBtn').click(); // release
  await sleep(40);
  check('s45: the recorder is still capturing 40 ms after release (tail draining)',
    recorder45 && recorder45.state === 'recording', recorder45 && recorder45.state);
  check('s45: the status already shows the busy state during the tail',
    doc45.getElementById('status').textContent.includes('Stopping'), doc45.getElementById('status').textContent);
  await sleep(70);
  check('s45: ...and still capturing 110 ms after release (the tail is 150 ms, no longer 80)',
    recorder45 && recorder45.state === 'recording', recorder45 && recorder45.state);
  check('s45: not stopped yet at 110 ms', stopCount45 === 0, stopCount45);
  await sleep(260);
  check('s45: the recorder has stopped once the tail elapsed',
    recorder45 && recorder45.state === 'inactive', recorder45 && recorder45.state);
  check('s45: the recorder was stopped EXACTLY once (no double-stop)', stopCount45 === 1, stopCount45);
  await sleep(400);
  check('s45: the take still delivers normally after the tail',
    (w45._clip || '').includes('Tail note'), w45._clip);

  // Old saved slider values are ignored: the tail stays 150 ms, no delay appears.
  resetAudioWiring();
  const dom45b = mkDom45({ gateLookahead: '300', releaseTail: '0', gateOpen: '0.1', highpass: '0' });
  await sleep(150);
  const doc45b = dom45b.window.document;
  stopCount45 = 0;
  micRms = 0.05;
  doc45b.getElementById('recordBtn').click();
  await sleep(150);
  const hp45b = audioWiring.biquads[audioWiring.biquads.length - 1];
  check('s45: a saved high-pass of 0 is ignored (fixed 85 Hz)', hp45b && hp45b.frequency.value === 85, hp45b && hp45b.frequency.value);
  check('s45: a saved look-ahead is ignored (no delay node)', audioWiring.delays.length === 0, audioWiring.delays.length);
  doc45b.getElementById('recordBtn').click();
  await sleep(30);
  check('s45: a saved release tail of 0 is ignored (still capturing at 30 ms)',
    recorder45 && recorder45.state === 'recording', recorder45 && recorder45.state);
  await sleep(400);
  check('s45: ...and it stops exactly once after the fixed tail', stopCount45 === 1 && recorder45.state === 'inactive', stopCount45 + ' ' + recorder45.state);
  await sleep(600);
  check('s45: that take delivers too', (w45._clip || '').includes('Tail note'), w45._clip);
}

// ─────────────────────────────────────────────────────────────────────────────
// 46. [RELIABILITY] A failed/timed-out upload must NEVER cost the dictation.
//     The field failure: phone-link takes timed out, and because the finalize
//     path cleared the crash journal on its way out, the audio went with the
//     text — the only option left was to redictate from memory. (The ElevenLabs
//     request log showed ZERO failures and a 0.58 s median, i.e. the service
//     never even saw the aborted takes: the deadline was killing the UPLOAD.)
//     So: a retryable failure keeps the recording and offers a retry (banner on
//     the desktop card, chip on the phone overlay that covers it), the retry
//     delivers the note, the kept record survives a reload, the failed take's
//     timing row names the stage + error class instead of logging blanks, and
//     the deadline scales with the upload size. A PERMANENT rejection (413)
//     offers no retry, because no retry could ever help.
// ─────────────────────────────────────────────────────────────────────────────
{
  console.log('--- scenario 46: a failed upload keeps the recording ---');
  const idb46 = new IDBFactory();
  let w46;
  let mode46 = { kind: 'hang' };  // 'hang' = never answers (forces our own deadline)
  let chunkBytes46 = 2048;
  const fetch46 = [];
  const mkDom46 = (settings) => new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      w46 = win;
      win.isSecureContext = true;
      win.AudioContext = MockAudioCtx;
      win.WebSocket = MockWS;
      win.indexedDB = idb46;
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      Object.defineProperty(win.navigator, 'clipboard', {
        value: { writeText: (t) => { win._clip = t; return Promise.resolve(); } }, configurable: true,
      });
      // start(1000)-alike: chunks land DURING the take so the journal mirrors them.
      win.MediaRecorder = class {
        constructor() { this.state = 'inactive'; this._iv = null; }
        static isTypeSupported() { return false; }
        _emit() { if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(chunkBytes46)], { type: 'audio/webm' }) }); }
        start() { this.state = 'recording'; this._iv = win.setInterval(() => this._emit(), 40); }
        stop() {
          if (this.state === 'inactive') return;
          this.state = 'inactive';
          if (this._iv) { win.clearInterval(this._iv); this._iv = null; }
          this._emit();
          if (this.onstop) this.onstop();
        }
      };
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve(mockStream), addEventListener() {} };
      win.fetch = (url, opts) => {
        fetch46.push(String(url));
        const m = mode46;
        return new Promise((resolve, reject) => {
          let t = null;
          if (m.kind !== 'hang') {
            t = setTimeout(() => resolve({
              ok: m.status >= 200 && m.status < 300, status: m.status,
              headers: { get: () => null },
              text: () => Promise.resolve(JSON.stringify(m.body)),
            }), 20);
          }
          // A hung POST is only ever ended by OUR AbortController — exactly the
          // path that used to lose the dictation.
          if (opts && opts.signal) {
            opts.signal.addEventListener('abort', () => {
              if (t) clearTimeout(t);
              const e = new Error('aborted'); e.name = 'AbortError'; reject(e);
            });
          }
        });
      };
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify(
        Object.assign({ saveApiKey: true, micGranted: true }, settings || {})));
      win.localStorage.setItem('elevenlabs_api_key_browser_v9', 'k-46');
      win.addEventListener('error', (e) => { console.log('PAGE ERROR (46):', e.message); failures++; });
    },
  });

  const dom46 = mkDom46();
  await sleep(200);
  const doc46 = dom46.window.document;
  // Pin this DOM's window: mkDom46 assigns the shared w46 in beforeParse, so
  // building the second DOM below would otherwise repoint every later assertion
  // at the wrong window (and at a window that is then closed).
  const win46 = dom46.window;
  const ring46 = () => { try { return JSON.parse(win46.localStorage.getItem('scribe_v2_timing_v9') || '[]'); } catch (e) { return []; } };
  const banner46 = () => doc46.getElementById('journalRecover');
  const st46 = () => doc46.getElementById('status').textContent.trim();

  check('s46: the phone-overlay retry chip exists', !!doc46.getElementById('bigRecoverChip'));
  check('s46: no retry offered before anything fails', banner46().style.display === 'none', banner46().style.display);

  // --- 46a: a take whose upload never answers hits OUR deadline -------------
  micRms = 0.05;
  doc46.getElementById('recordBtn').click();
  await sleep(220);
  doc46.getElementById('recordBtn').click();
  // The deadline is now the 15 s floor + take-scaled + byte-scaled allowance;
  // on a ~10 KB take that is a shade over 15 s. Wait it out.
  await sleep(17000);

  check('s46a: the timed-out take is still LOUD (sentinel copied)',
    win46._clip === '##DICTATION_FAILED##', JSON.stringify(win46._clip));
  check('s46a: the status reads as a failure', doc46.getElementById('status').className.includes('err'), doc46.getElementById('status').className);
  check('s46a: the status says the RECORDING was saved (do not redictate)',
    st46().includes('RECORDING was saved'), st46());
  check('s46a: the retry affordance is shown', banner46().style.display !== 'none', banner46().style.display);
  check('s46a: it is worded as a failed upload, not a crash',
    doc46.getElementById('journalRecoverMsg').textContent.includes('upload FAILED'),
    doc46.getElementById('journalRecoverMsg').textContent);
  check('s46a: the button offers a retry', doc46.getElementById('journalRecoverBtn').textContent.includes('Retry'),
    doc46.getElementById('journalRecoverBtn').textContent);
  check('s46a: the chip stays hidden off the phone overlay',
    doc46.getElementById('bigRecoverChip').style.display === 'none', doc46.getElementById('bigRecoverChip').style.display);

  const e46a = ring46()[0] || {};
  check('s46a: the failed take is recorded (not a blank row)', ring46().length === 1, ring46().length);
  check('s46a: the failure is classified as a timeout', e46a.errKind === 'timeout', e46a.errKind);
  check('s46a: the stage shows the response never came back',
    e46a.stage === 'uploadStart', e46a.stage);
  check('s46a: the deadline it blew is recorded', typeof e46a.deadline === 'number' && e46a.deadline >= 15000, e46a.deadline);
  check('s46a: ElevenLabs never answered, so there is no service timing', e46a.elMs === null || e46a.elMs === undefined, e46a.elMs);
  check('s46a: the readout leads with the failure, not blanks',
    (doc46.getElementById('timingReadout').textContent || '').includes('FAILED'),
    doc46.getElementById('timingReadout').textContent);

  // --- 46b: the retry lands the note that used to be lost -------------------
  mode46 = { kind: 'ok', status: 200, body: { text: 'Rescued note.' } };
  doc46.getElementById('journalRecoverBtn').click();
  await sleep(500);
  check('s46b: retrying the saved audio delivers the note',
    (win46._clip || '').includes('Rescued note.'), JSON.stringify(win46._clip));
  check('s46b: the retry affordance clears once it lands', banner46().style.display === 'none', banner46().style.display);
  check('s46b: the retry reports success', doc46.getElementById('status').className.includes('ok'), st46());

  // --- 46c: a 5xx is retryable too, and its record must SURVIVE a reload ----
  mode46 = { kind: 'ok', status: 500, body: { error: 'service exploded' } };
  doc46.getElementById('recordBtn').click();
  await sleep(220);
  doc46.getElementById('recordBtn').click();
  await sleep(900);
  check('s46c: a 5xx failure also keeps the recording', banner46().style.display !== 'none', banner46().style.display);
  check('s46c: the 5xx is classified by status', (ring46()[0] || {}).errKind === 'http-500', (ring46()[0] || {}).errKind);
  check('s46c: a service that DID answer reaches the body stage (not uploadStart)',
    (ring46()[0] || {}).stage === 'body', (ring46()[0] || {}).stage);
  const deadlineSmall46 = (ring46()[0] || {}).deadline;

  // --- 46d: the kept journal record is offered again after a relaunch -------
  // (left un-retried on purpose: the whole point is that a clinician who walks
  //  away still finds the dictation waiting.) Booted as a PHONE surface, where
  //  the overlay covers the banner and the chip is the only way to reach it.
  const dom46b = mkDom46({ bigButtonMode: 'always' });
  await sleep(400);
  const doc46b = dom46b.window.document;
  check('s46d: a relaunch still offers the un-retried recording',
    doc46b.getElementById('journalRecover').style.display !== 'none',
    doc46b.getElementById('journalRecover').style.display);
  check('s46d: the phone overlay surfaces it as a tappable chip',
    doc46b.getElementById('bigRecoverChip').style.display !== 'none',
    doc46b.getElementById('bigRecoverChip').style.display);
  dom46b.window.close();

  // --- 46e: a PERMANENT rejection offers no retry ---------------------------
  // 413 means this audio can never transcribe; pretending a retry might help
  // would be a false promise, and the take must stay plainly failed.
  doc46.getElementById('journalDiscardBtn').click();
  await sleep(50);
  mode46 = { kind: 'ok', status: 413, body: { error: 'Recording too large.' } };
  chunkBytes46 = 40000; // also makes this take much bigger than 46c's
  doc46.getElementById('recordBtn').click();
  await sleep(220);
  doc46.getElementById('recordBtn').click();
  await sleep(900);
  check('s46e: an over-size rejection is still loud', win46._clip === '##DICTATION_FAILED##', JSON.stringify(win46._clip));
  check('s46e: no retry is offered for a permanently rejected recording',
    banner46().style.display === 'none', banner46().style.display);
  check('s46e: the status does not promise a saved recording',
    !st46().includes('RECORDING was saved'), st46());

  // --- 46f: the deadline scales with the upload size -----------------------
  const deadlineBig46 = (ring46()[0] || {}).deadline;
  check('s46f: a bigger upload gets a longer deadline (the byte-scaled allowance)',
    typeof deadlineBig46 === 'number' && typeof deadlineSmall46 === 'number' && deadlineBig46 > deadlineSmall46,
    JSON.stringify([deadlineSmall46, deadlineBig46]));
  check('s46f: the deadline stays bounded by UPLOAD_DEADLINE_MAX_MS',
    deadlineBig46 <= 150000, deadlineBig46);
  chunkBytes46 = 2048;
  dom46.window.close();
}

// ─────────────────────────────────────────────────────────────────────────────
// 47. [RELIABILITY] The stuck mic rebuild after a mobile resume.
//     ensureAudio was re-entrant, and an iOS resume fires pageshow +
//     visibilitychange + focus in quick succession, each calling tryWarmOnLoad
//     -> ensureAudio. Three builds ran concurrently; releaseAudio() can only
//     stop the stream already ASSIGNED to the module variable, so the in-flight
//     ones leaked. Two live getUserMedia streams on one iOS input is exactly the
//     state where iOS feeds ONE and starves the others, so the surviving
//     analyser read exact zeros while the track still reported live/unmuted --
//     the corpse probe then rebuilt, leaked again, and "Mic (warn) rebuilding"
//     stuck until the app was relaunched.
//     Covered here: the storm opens ONE stream and leaks none; the idle heal is
//     bounded instead of grinding forever; a mic that wakes shortly after the
//     rebuild now records rather than being refused at 400 ms; and a pre-capture
//     failure reports the PROBE's reading instead of the previous take's peak.
// ─────────────────────────────────────────────────────────────────────────────
{
  console.log('--- scenario 47: resume rebuild storm + bounded idle heal ---');
  let gum47 = 0;
  let gumDelay47 = 0;
  const streams47 = [];   // one entry per getUserMedia, so leaks are countable
  const mk47 = () => new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true });
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      const Sock = class extends MockWS {}; Sock.CONNECTING = 0; Sock.OPEN = 1; Sock.CLOSING = 2; Sock.CLOSED = 3;
      win.WebSocket = Sock;
      win._recStarts = 0;
      win.MediaRecorder = class {
        constructor() { this.state = 'inactive'; }
        static isTypeSupported() { return false; }
        start() { win._recStarts++; this.state = 'recording'; }
        stop() {
          if (this.state === 'inactive') return;
          this.state = 'inactive';
          if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(2048)], { type: 'audio/webm' }) });
          if (this.onstop) this.onstop();
        }
      };
      win.fetch = () => Promise.resolve({ ok: true, status: 200, headers: { get: () => null }, text: () => Promise.resolve('{"text":"Storm note."}') });
      // Each acquisition is its OWN stream, and stopping any of its tracks marks
      // it stopped -- so an orphaned (never-stopped) stream is detectable, which
      // is the whole bug.
      win.navigator.mediaDevices = {
        getUserMedia: () => {
          gum47++;
          const rec = { stopped: false };
          streams47.push(rec);
          const track = { readyState: 'live', muted: false, enabled: true, addEventListener() {}, stop() { rec.stopped = true; track.readyState = 'ended'; } };
          const stream = { getAudioTracks: () => [track], getTracks: () => [track] };
          return gumDelay47
            ? new Promise((r) => setTimeout(() => r(stream), gumDelay47))
            : Promise.resolve(stream);
        },
        addEventListener: () => {},
      };
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ micGranted: true, bigButtonMode: 'always', saveApiKey: true }));
      win.localStorage.setItem('elevenlabs_api_key_browser_v9', 'k-47');
      win.addEventListener('error', (e) => { console.log('PAGE ERROR (47):', e.message); failures++; });
    },
  });

  const dom47 = mk47();
  await sleep(200);
  const w47 = dom47.window;
  const doc47 = dom47.window.document;
  const st47 = () => doc47.getElementById('status').textContent;
  const liveStreams47 = () => streams47.filter((r) => !r.stopped).length;

  micRms = 0.05;
  await sleep(60);
  const gumBoot = gum47;
  check('s47: the graph warms once at boot', gumBoot >= 1, 'gum ' + gumBoot);

  // --- 47a: the resume event storm must open exactly ONE stream -------------
  gumDelay47 = 300; // iOS hands the mic back slowly, so naive builds would overlap
  w47.dispatchEvent(new w47.Event('pagehide'));            // marks the graph suspect
  w47.dispatchEvent(new w47.Event('pageshow'));            // three resume handlers,
  doc47.dispatchEvent(new w47.Event('visibilitychange'));  // each of which used to
  w47.dispatchEvent(new w47.Event('focus'));               // start its own rebuild
  await sleep(1200);
  check('s47a: the resume storm rebuilds the graph exactly ONCE (coalesced)',
    gum47 === gumBoot + 1, 'gum delta ' + (gum47 - gumBoot));
  check('s47a: no getUserMedia stream is left unstopped (the silent-corpse leak)',
    liveStreams47() === 1, 'live streams ' + liveStreams47() + ' of ' + streams47.length);

  // The storm must leave a WORKING mic, not just a tidy one.
  gumDelay47 = 0;
  doc47.getElementById('recordBtn').click();
  await sleep(200);
  check('s47a: a press right after the storm records normally', w47._recStarts === 1, 'recStarts ' + w47._recStarts);
  doc47.getElementById('recordBtn').click();
  await sleep(700);
  check('s47a: that take delivers', (w47._clip || '').includes('Storm note.'), JSON.stringify(w47._clip));

  // --- 47d: a pre-capture failure must not report the last take's peak ------
  // The take above ran at micRms 0.05, so the OLD code printed peak:0.05000 next
  // to a "the mic is delivering silence" headline and sent the diagnosis astray.
  micRms = 0.0;
  doc47.getElementById('recordBtn').click();
  await sleep(2400); // first settle + the longer post-rebuild settle
  check('s47d: the dead press is loud pre-capture', st47().includes('MIC NOT CAPTURING'), st47());
  check('s47d: the diagnostic reports what the PROBE measured', st47().includes('probe:0.00000'), st47());
  check('s47d: the peak is not the previous take’s level', st47().includes('peak:0.00000'), st47());

  // --- 47c: a mic that wakes just after the rebuild should RECORD -----------
  // A fresh iOS stream can need far longer than 400 ms to deliver its first
  // buffer; refusing at 400 ms made a working mic undictatable, which is worse
  // than the corpse the probe guards against.
  w47._recStarts = 0;
  micRms = 0.0;
  doc47.getElementById('recordBtn').click();
  setTimeout(() => { micRms = 0.05; }, 700); // comes alive during the post-rebuild settle
  await sleep(1600);
  check('s47c: a mic that wakes inside the longer settle window records',
    w47._recStarts === 1, 'recStarts ' + w47._recStarts);
  check('s47c: and it is not reported as a capture failure',
    !st47().includes('MIC NOT CAPTURING'), st47());
  doc47.getElementById('recordBtn').click();
  await sleep(700);
  dom47.window.close();

  // --- 47b: the idle heal is BOUNDED (this is the "stuck" report) -----------
  // Costs ~36 s of wall clock because MIC_IDLE_PROBE_MS is 4 s and the cap is 3
  // heals at 2 dead frames each; worth it, since an unbounded loop is the bug.
  let gumB47 = 0;
  const domB47 = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true });
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      const Sock = class extends MockWS {}; Sock.CONNECTING = 0; Sock.OPEN = 1; Sock.CLOSING = 2; Sock.CLOSED = 3;
      win.WebSocket = Sock;
      win.MediaRecorder = class { constructor() { this.state = 'inactive'; } static isTypeSupported() { return false; } start() { this.state = 'recording'; } stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.onstop) this.onstop(); } };
      win.fetch = () => Promise.resolve({ ok: true, status: 200, headers: { get: () => null }, text: () => Promise.resolve('{"text":""}') });
      win.navigator.mediaDevices = {
        getUserMedia: () => {
          gumB47++;
          const track = { readyState: 'live', muted: false, enabled: true, addEventListener() {}, stop() { track.readyState = 'ended'; } };
          return Promise.resolve({ getAudioTracks: () => [track], getTracks: () => [track] });
        },
        addEventListener: () => {},
      };
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ micGranted: true, bigButtonMode: 'always' }));
      win.addEventListener('error', (e) => { console.log('PAGE ERROR (47b):', e.message); failures++; });
    },
  });
  await sleep(200);
  const docB47 = domB47.window.document;
  micRms = 0.0; // a mic iOS will not give back, however often we rebuild
  const gumB0 = gumB47;
  await sleep(36000); // 8 sampler ticks = 4 heals' worth of dead frames
  check('s47b: the idle heal stops at the cap instead of rebuilding forever',
    gumB47 - gumB0 === 3, 'rebuilds ' + (gumB47 - gumB0) + ' (cap 3)');
  check('s47b: the pill stops saying "rebuilding" and asks for a press',
    (docB47.getElementById('bigMicPill').textContent || '').includes('press to reconnect'),
    docB47.getElementById('bigMicPill').textContent);
  check('s47b: and it says so without claiming anything was lost',
    (docB47.getElementById('status').textContent || '').includes('Nothing has been lost'),
    docB47.getElementById('status').textContent);
  micRms = 0.05;
  domB47.window.close();
}

// ─────────────────────────────────────────────────────────────────────────────
// 48. [UX/RELIABILITY] The phone is a COMPLETE dictation device on its own.
//     A joined phone whose desktop is not listening used to paint the whole
//     screen FAILED with a warn beep on EVERY take -- even though the take was
//     transcribed, put in the box, saved to history, and sitting in a durable
//     code-bound queue that sends itself when the desktop returns. Nothing was
//     lost, so nothing failed; and an alarm that fires on every normal take is
//     how a loud-failure product teaches its user to ignore red.
//     Now the cue splits on whether a desktop was EXPECTED:
//       - none listening before the take  => success (done beep), stated plainly
//         as queued and NOT as delivered;
//       - one was listening and has gone  => still loud, because that is a
//         genuine surprise -- and only ONCE, since the situation is then known.
// ─────────────────────────────────────────────────────────────────────────────
{
  console.log('--- scenario 48: phone-only dictation is a success, not a failure ---');
  const st48 = { statusListeners: 0, deliverListeners: 0, vibes: [], fetches: [] };
  let w48;
  const dom48 = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      w48 = win;
      win.isSecureContext = true;
      Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true });
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.vibrate = (pat) => { st48.vibes.push(pat); return true; };
      const track = { readyState: 'live', muted: false, addEventListener() {}, stop() {} };
      const stream = { getAudioTracks: () => [track], getTracks: () => [track] };
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve(stream), addEventListener() {} };
      const Sock = class extends MockWS {}; Sock.CONNECTING = 0; Sock.OPEN = 1; Sock.CLOSING = 2; Sock.CLOSED = 3;
      win.WebSocket = Sock;
      win.MediaRecorder = class {
        constructor() { this.state = 'inactive'; }
        static isTypeSupported() { return false; }
        start() { this.state = 'recording'; }
        stop() {
          if (this.state === 'inactive') return;
          this.state = 'inactive';
          if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(2048)], { type: 'audio/webm' }) });
          if (this.onstop) this.onstop();
        }
      };
      win.fetch = (url) => {
        const u = String(url);
        st48.fetches.push(u);
        // /status is what tells the phone whether a desktop is even there -- the
        // signal the outcome cue now turns on.
        if (u.includes('/status')) return Promise.resolve({ ok: true, status: 200, headers: { get: () => null }, text: () => Promise.resolve('{"listeners":' + st48.statusListeners + ',"buffered":0}') });
        if (u.includes('/deliver')) return Promise.resolve({ ok: true, status: 200, headers: { get: () => null }, text: () => Promise.resolve('{"ok":true,"listeners":' + st48.deliverListeners + '}') });
        return Promise.resolve({ ok: true, status: 200, headers: { get: () => null }, text: () => Promise.resolve('{"text":"Phone only note."}') });
      };
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ joinedSessionCode: 'PHONLY', micGranted: true, saveApiKey: true }));
      win.localStorage.setItem('elevenlabs_api_key_browser_v9', 'k-48');
      win.addEventListener('error', (e) => { console.log('PAGE ERROR (48):', e.message); failures++; });
    },
  });
  await sleep(300); // boot: restorePhoneLink -> applyBigButtonUI -> first /status poll
  const doc48 = dom48.window.document;
  const s48 = () => doc48.getElementById('status').textContent.trim();
  const cls48 = () => doc48.getElementById('status').className;
  const lastVibe = () => JSON.stringify(st48.vibes[st48.vibes.length - 1]);
  const DONE = '[40,60,40]', WARN = '[90,90,90]';

  check('s48: the phone is on the big-button surface via its join', doc48.body.classList.contains('bigbtn'));
  check('s48: the presence pill says no desktop is listening BEFORE dictating',
    (doc48.getElementById('bigDesktopPill').textContent || '').includes('not listening'),
    doc48.getElementById('bigDesktopPill').textContent);

  // --- 48a: no desktop expected => a queued note is a SUCCESS ---------------
  micRms = 0.05;
  doc48.getElementById('recordBtn').click();
  await sleep(160);
  doc48.getElementById('recordBtn').click();
  await sleep(900);
  check('s48a: the take still transcribed and is a note',
    newestNoteText(doc48).includes('Phone only note.'),
    newestNoteText(doc48));
  check('s48a: a phone-only dictation is NOT reported as a failure', !cls48().includes('err'), cls48() + ' / ' + s48());
  check('s48a: it reads as a success', cls48().includes('ok'), cls48() + ' / ' + s48());
  check('s48a: it gets the DONE cue, not a warn', lastVibe() === DONE, lastVibe());
  check('s48a: but it never claims the desktop has it', s48().includes('QUEUED') && !s48().includes('Delivered to the desktop'), s48());
  check('s48a: the queue chip shows the note waiting',
    doc48.getElementById('bigQueueChip').style.display !== 'none' && (doc48.getElementById('bigQueueChip').textContent || '').includes('1 note'),
    doc48.getElementById('bigQueueChip').style.display + ' / ' + doc48.getElementById('bigQueueChip').textContent);
  check('s48a: the phone screen does not read FAILED',
    !(doc48.getElementById('bigState').textContent || '').includes('FAILED'),
    doc48.getElementById('bigState').textContent);
  check('s48a: the note is saved in history so it can be sent later',
    JSON.parse(w48.localStorage.getItem('scribe_v2_transcripts_v9') || '[]').length === 1);

  // --- 48b: a desktop that WAS there and vanished is still loud -------------
  st48.statusListeners = 1;   // the desktop comes back...
  doc48.getElementById('bigSettingsBtn'); // (no-op; keeps the next line readable)
  await sleep(50);
  st48.deliverListeners = 1;
  doc48.getElementById('recordBtn').click(); // a delivered take re-establishes presence
  await sleep(160);
  doc48.getElementById('recordBtn').click();
  await sleep(900);
  check('s48b: a delivered take reports delivery', s48().includes('Delivered to the desktop'), s48());
  check('s48b: and gets the done cue', lastVibe() === DONE, lastVibe());

  st48.deliverListeners = 0;  // ...then disappears mid-take: a real surprise
  doc48.getElementById('recordBtn').click();
  await sleep(160);
  doc48.getElementById('recordBtn').click();
  await sleep(900);
  check('s48b: a desktop that VANISHES is still loud', cls48().includes('err'), cls48() + ' / ' + s48());
  check('s48b: and warns rather than claiming success', lastVibe() === WARN, lastVibe());

  // --- 48c: the alarm fires on the CHANGE, then stops crying wolf -----------
  doc48.getElementById('recordBtn').click();
  await sleep(160);
  doc48.getElementById('recordBtn').click();
  await sleep(900);
  check('s48c: the NEXT take, now that the absence is known, is quiet', !cls48().includes('err'), cls48() + ' / ' + s48());
  check('s48c: and gets the done cue', lastVibe() === DONE, lastVibe());
  check('s48c: every undelivered note is still queued and visible',
    (doc48.getElementById('bigQueueChip').textContent || '').includes('waiting to send'),
    doc48.getElementById('bigQueueChip').textContent);
  dom48.window.close();
}

// ===== Scenario 49: the upstream STT request (Worker -> ElevenLabs) =====
// Pins what the Worker actually sends ElevenLabs: the model is Scribe v2
// Medical, and the rest of the proven request shape is unchanged — English,
// temperature 0, the single-speaker config on a plain desktop, the diarize
// shape (no forced num_speakers) when the phone surface asks for it, word
// timestamps, no_verbatim, the keyterms passthrough, and the master key in the
// header (the access code never rides upstream). A silent drift in any of
// these changes the transcript, so it is asserted field by field.
console.log('--- scenario 49: upstream request = scribe_v2_medical, shape unchanged ---');
{
  const realFetch = globalThis.fetch;
  const sent = [];
  globalThis.fetch = async (url, init) => {
    sent.push({ url: String(url), headers: (init && init.headers) || {}, form: init && init.body });
    return new Response(JSON.stringify({ text: 'ok' }), { status: 200, headers: { 'content-type': 'application/json' } });
  };
  try {
    const env49 = { ELEVENLABS_API_KEY: 'srv-key', APP_PASSPHRASE: 'sesame' };
    // The same fields the client's batchTranscribe posts in shared mode.
    const mkUpload = (diarize) => {
      const fd = new FormData();
      fd.append('passphrase', 'sesame');
      fd.append('file', new Blob([new Uint8Array(4096)], { type: 'audio/webm' }), 'recording.webm');
      fd.append('file_format', 'other');
      fd.append('timestamps_granularity', 'word');
      fd.append('no_verbatim', 'true');
      fd.append('tag_audio_events', 'false');
      fd.append('diarize', String(diarize));
      fd.append('keyterms_json', JSON.stringify(['metoprolol', 'right lower quadrant']));
      return new Request('https://dictation.test/api/transcribe', { method: 'POST', body: fd });
    };

    // (a) plain desktop: diarize=false -> the proven single-speaker config
    let r = await worker.default.fetch(mkUpload(false), env49);
    check('s49a: the transcribe proxy answers 200', r.status === 200, r.status);
    check('s49a: exactly one upstream call, to the ElevenLabs STT endpoint',
      sent.length === 1 && sent[0].url === 'https://api.elevenlabs.io/v1/speech-to-text',
      sent.map((s) => s.url).join(','));
    const f = sent[0].form;
    check('s49a: model_id is scribe_v2_medical', f.get('model_id') === 'scribe_v2_medical', f.get('model_id'));
    check('s49a: exactly one model_id field', f.getAll('model_id').length === 1, f.getAll('model_id').length);
    check('s49a: language_code stays en', f.get('language_code') === 'en', f.get('language_code'));
    check('s49a: temperature stays 0', f.get('temperature') === '0', f.get('temperature'));
    check('s49a: a fixed sampling seed (1), exactly once', f.get('seed') === '1' && f.getAll('seed').length === 1, f.getAll('seed').join(','));
    check('s49a: desktop keeps diarize=false + num_speakers=1',
      f.get('diarize') === 'false' && f.get('num_speakers') === '1', f.get('diarize') + '/' + f.get('num_speakers'));
    check('s49a: word timestamps pass through', f.get('timestamps_granularity') === 'word', f.get('timestamps_granularity'));
    check('s49a: no_verbatim stays on', f.get('no_verbatim') === 'true', f.get('no_verbatim'));
    check('s49a: tag_audio_events stays off', f.get('tag_audio_events') === 'false', f.get('tag_audio_events'));
    check('s49a: file_format stays other', f.get('file_format') === 'other', f.get('file_format'));
    check('s49a: the audio file rides along', f.get('file') && f.get('file').size === 4096, f.get('file') && f.get('file').size);
    check('s49a: keyterms pass through', f.getAll('keyterms').join('|') === 'metoprolol|right lower quadrant', f.getAll('keyterms').join('|'));
    check('s49a: the master key rides the header; the access code never goes upstream',
      sent[0].headers['xi-api-key'] === 'srv-key' && !f.has('passphrase') && !f.has('api_key'),
      sent[0].headers['xi-api-key'] + '/' + f.has('passphrase') + '/' + f.has('api_key'));

    // (b) phone surface: diarize=true -> same model, no forced num_speakers
    r = await worker.default.fetch(mkUpload(true), env49);
    check('s49b: the diarize take answers 200 upstream-once', r.status === 200 && sent.length === 2, r.status + '/' + sent.length);
    const g = sent[1].form;
    check('s49b: the diarize take uses the same model', g.get('model_id') === 'scribe_v2_medical', g.get('model_id'));
    check('s49b: diarize=true with no forced num_speakers',
      g.get('diarize') === 'true' && !g.has('num_speakers'), g.get('diarize') + '/' + g.get('num_speakers'));
    check('s49b: diarize keeps word timestamps (speaker_id per word)', g.get('timestamps_granularity') === 'word', g.get('timestamps_granularity'));
    check('s49b: the diarize take carries the same seed', g.get('seed') === '1', g.get('seed'));
  } finally {
    globalThis.fetch = realFetch;
  }
}

// ---- helpers for the streamed-upload scenarios (50, 51) ----
const STREAM_O = 0x4f, STREAM_A = 0x41, STREAM_E = 0x45;
const streamFrame = (type, payload) => {
  const out = new Uint8Array(5 + payload.length);
  out[0] = type;
  new DataView(out.buffer).setUint32(1, payload.length);
  out.set(payload, 5);
  return out;
};
const streamJson = (type, obj) => streamFrame(type, new TextEncoder().encode(JSON.stringify(obj)));
// Binary-safe multipart parse: [{name, filename, ctype, data}], plus .closed
// when the closing boundary arrived and .truncated when a part never ended.
const parseMultipart = (buf, boundary) => {
  const delim = Buffer.from('--' + boundary);
  const parts = [];
  let pos = buf.indexOf(delim);
  while (pos !== -1) {
    const after = pos + delim.length;
    if (buf.subarray(after, after + 2).toString() === '--') { parts.closed = true; break; }
    const headEnd = buf.indexOf('\r\n\r\n', after + 2);
    if (headEnd === -1) { parts.truncated = true; break; }
    const head = buf.subarray(after + 2, headEnd).toString('utf8');
    const next = buf.indexOf(delim, headEnd + 4);
    if (next === -1) { parts.truncated = true; break; }
    const m = (re) => { const r = re.exec(head); return r ? r[1] : null; };
    parts.push({ name: m(/name="([^"]*)"/), filename: m(/filename="([^"]*)"/), ctype: m(/Content-Type: ([^\r\n]*)/i), data: buf.subarray(headEnd + 4, next - 2) });
    pos = next;
  }
  return parts;
};

// ===== Scenario 50: the streamed upload route (Worker) =====
// Ported from WhisperInk: the Worker opens the ElevenLabs request as soon as
// the take starts and relays each audio chunk into it, so the release waits
// only for the transcript. The properties that make it safe are asserted
// here: credentials are checked before ElevenLabs is contacted; the request is
// the ORDINARY one field for field (file part last); the audio arrives byte
// for byte; and the upstream body is ended ONLY after the client's end frame
// matches what was relayed — a mismatch, a truncated body or a too-short take
// aborts it instead, so ElevenLabs never gets a complete request to bill.
console.log('--- scenario 50: /api/transcribe-stream (Worker) ---');
{
  const realFetch = globalThis.fetch;
  const upstream50 = [];
  let upstreamMode50 = 'ok'; // 'ok' | 'early401' (answers at once without reading the body)
  globalThis.fetch = async (url, init) => {
    const rec = { url: String(url), headers: (init && init.headers) || {}, openedAt: Date.now(), aborted: false, buf: null, form: null };
    upstream50.push(rec);
    if (init && init.body instanceof FormData) {
      rec.form = [...init.body.entries()].map(([k, v]) => [k, typeof v === 'string' ? v : '<file>']);
      return new Response(JSON.stringify({ text: 'Batch ok.' }), { status: 200, headers: { 'content-type': 'application/json' } });
    }
    if (upstreamMode50 === 'early401') {
      return new Response(JSON.stringify({ detail: { message: 'invalid api key' } }), { status: 401, headers: { 'content-type': 'application/json' } });
    }
    const reader = init.body.getReader();
    const parts = [];
    rec.done = (async () => {
      try {
        for (;;) { const { value, done } = await reader.read(); if (done) break; parts.push(Buffer.from(value)); }
      } catch (e) {
        rec.aborted = true;
        throw e;
      } finally {
        rec.buf = Buffer.concat(parts);
      }
    })();
    rec.done.catch(() => {});
    await rec.done; // a real server needs the whole body: an aborted body fails the request
    return new Response(JSON.stringify({ text: 'Streamed ok.' }), { status: 200, headers: { 'content-type': 'application/json' } });
  };
  const boundaryOf = (rec) => /boundary=(.+)$/.exec(rec.headers['content-type'] || '')[1];
  const env50 = { ELEVENLABS_API_KEY: 'srv-key', APP_PASSPHRASE: 'sesame' };
  const opts50 = (diarize) => ({
    file_format: 'other', timestamps_granularity: 'word', no_verbatim: 'true', tag_audio_events: 'false',
    diarize: String(diarize), keyterms_json: JSON.stringify(['metoprolol', 'right lower quadrant']),
    file_name: 'recording.webm', mime: 'audio/webm;codecs=opus',
  });
  const openStream50 = (headers) => {
    let ctl;
    const body = new ReadableStream({ start(c) { ctl = c; } });
    const resP = worker.default.fetch(new Request('https://dictation.test/api/transcribe-stream', {
      method: 'POST', body, duplex: 'half', headers: headers || { 'x-app-auth': 'sesame' },
    }), env50);
    return { ctl, resP };
  };
  const within = (p, ms) => Promise.race([p, new Promise((r) => setTimeout(() => r('TIMEOUT'), ms))]);
  const audio50 = [new Uint8Array(3000).fill(7), new Uint8Array(1500).fill(9), new Uint8Array(700).fill(3)];
  const audioTotal50 = 5200;

  try {
    // (a) credentials first: no access code -> 401, ElevenLabs never contacted
    {
      const { ctl, resP } = openStream50({});
      ctl.enqueue(streamJson(STREAM_O, opts50(false)));
      ctl.close();
      const r = await resP;
      check('s50a: a stream without the access code is 401', r.status === 401, r.status);
      check('s50a: ...and never contacts ElevenLabs', upstream50.length === 0, upstream50.length);
    }

    // (b) the happy path
    {
      const { ctl, resP } = openStream50();
      ctl.enqueue(streamJson(STREAM_O, opts50(false)));
      ctl.enqueue(streamFrame(STREAM_A, audio50[0]));
      await sleep(60);
      check('s50b: the ElevenLabs request opens while the take is still being spoken',
        upstream50.length === 1 && upstream50[0].url === 'https://api.elevenlabs.io/v1/speech-to-text', upstream50.length);
      ctl.enqueue(streamFrame(STREAM_A, audio50[1]));
      ctl.enqueue(streamFrame(STREAM_A, audio50[2]));
      ctl.enqueue(streamJson(STREAM_E, { bytes: audioTotal50, chunks: 3 }));
      ctl.close();
      const r = await resP;
      const body = await r.text();
      check('s50b: the transcript comes back', r.status === 200 && body.includes('Streamed ok.'), r.status + ' ' + body);
      const st = r.headers.get('server-timing') || '';
      check('s50b: Server-Timing carries el/worker (from the end frame) and how long the stream ran',
        /el;dur=\d+/.test(st) && /worker;dur=\d+/.test(st) && /open;dur=\d+/.test(st), st);
      const rec = upstream50[0];
      await rec.done.catch(() => {});
      check('s50b: the master key rides the upstream header', rec.headers['xi-api-key'] === 'srv-key', rec.headers['xi-api-key']);
      const parts = parseMultipart(rec.buf, boundaryOf(rec));
      check('s50b: the upstream body ends with the closing boundary', parts.closed === true && !parts.truncated);
      const file = parts.find((p) => p.name === 'file');
      check('s50b: the audio is the LAST part', parts[parts.length - 1] === file, parts.map((p) => p.name).join(','));
      check('s50b: the audio arrives byte for byte',
        !!file && Buffer.compare(file.data, Buffer.concat(audio50.map((a) => Buffer.from(a)))) === 0, file && file.data.length);
      check('s50b: the file part keeps the recording name and type',
        !!file && file.filename === 'recording.webm' && file.ctype === 'audio/webm;codecs=opus', file && (file.filename + ' ' + file.ctype));
      check('s50b: the access code never goes upstream', !rec.buf.includes(Buffer.from('sesame')));

      // The same options through the ordinary batch route: the fields must be
      // IDENTICAL, in the same order (only the file part's position differs).
      const fd = new FormData();
      fd.append('passphrase', 'sesame');
      fd.append('file', new Blob([new Uint8Array(4096)], { type: 'audio/webm' }), 'recording.webm');
      for (const [k, v] of Object.entries(opts50(false))) if (k !== 'file_name' && k !== 'mime') fd.append(k, v);
      await worker.default.fetch(new Request('https://dictation.test/api/transcribe', { method: 'POST', body: fd }), env50);
      const batchFields = upstream50[1].form.filter(([k]) => k !== 'file');
      const streamFields = parts.filter((p) => p.name !== 'file').map((p) => [p.name, p.data.toString('utf8')]);
      check('s50b: the streamed request is the ordinary one, field for field',
        JSON.stringify(streamFields) === JSON.stringify(batchFields), JSON.stringify(streamFields));
      check('s50b: ...on Scribe v2 Medical', streamFields[0] && streamFields[0][0] === 'model_id' && streamFields[0][1] === 'scribe_v2_medical',
        JSON.stringify(streamFields[0]));
      check('s50b: ...with the same seed as the batch route',
        streamFields.filter(([k]) => k === 'seed').map(([, v]) => v).join(',') === '1', JSON.stringify(streamFields.filter(([k]) => k === 'seed')));
    }

    // (c) the phone surface's diarize shape rides the stream too
    {
      const before = upstream50.length;
      const { ctl, resP } = openStream50();
      ctl.enqueue(streamJson(STREAM_O, opts50(true)));
      ctl.enqueue(streamFrame(STREAM_A, new Uint8Array(2048)));
      ctl.enqueue(streamJson(STREAM_E, { bytes: 2048, chunks: 1 }));
      ctl.close();
      await resP;
      const rec = upstream50[before];
      await rec.done.catch(() => {});
      const parts = parseMultipart(rec.buf, boundaryOf(rec));
      const val = (n) => { const p = parts.find((x) => x.name === n); return p ? p.data.toString('utf8') : null; };
      check('s50c: diarize=true with no forced num_speakers and word timestamps',
        val('diarize') === 'true' && val('num_speakers') === null && val('timestamps_granularity') === 'word',
        [val('diarize'), val('num_speakers'), val('timestamps_granularity')].join('/'));
    }

    // (d) an end frame that does not match what was relayed: 400, and the
    //     upstream body is ABORTED — ElevenLabs never gets a complete request
    {
      const before = upstream50.length;
      const { ctl, resP } = openStream50();
      ctl.enqueue(streamJson(STREAM_O, opts50(false)));
      ctl.enqueue(streamFrame(STREAM_A, new Uint8Array(3000)));
      ctl.enqueue(streamJson(STREAM_E, { bytes: 9999, chunks: 2 }));
      ctl.close();
      const r = await resP;
      const rec = upstream50[before];
      await rec.done.catch(() => {});
      check('s50d: a byte/chunk mismatch is refused', r.status === 400 && (await r.text()).includes('integrity'), r.status);
      check('s50d: ...and the upstream body is aborted, never completed', rec.aborted === true, rec.aborted);
      check('s50d: ...so no closing boundary ever reaches ElevenLabs',
        !parseMultipart(rec.buf, boundaryOf(rec)).closed);
    }

    // (e) a body that ends without an end frame (the client went away)
    {
      const before = upstream50.length;
      const { ctl, resP } = openStream50();
      ctl.enqueue(streamJson(STREAM_O, opts50(false)));
      ctl.enqueue(streamFrame(STREAM_A, new Uint8Array(3000)));
      ctl.close();
      const r = await resP;
      const rec = upstream50[before];
      await rec.done.catch(() => {});
      check('s50e: a take that never ended is refused', r.status === 400, r.status);
      check('s50e: ...and its upstream body is aborted', rec.aborted === true, rec.aborted);
    }

    // (f) a verified but too-short take: the same 1 KB gate as the batch path
    {
      const before = upstream50.length;
      const { ctl, resP } = openStream50();
      ctl.enqueue(streamJson(STREAM_O, opts50(false)));
      ctl.enqueue(streamFrame(STREAM_A, new Uint8Array(500)));
      ctl.enqueue(streamJson(STREAM_E, { bytes: 500, chunks: 1 }));
      ctl.close();
      const r = await resP;
      const rec = upstream50[before];
      await rec.done.catch(() => {});
      check('s50f: a sub-1 KB take is refused like the batch path', r.status === 400 && (await r.text()).includes('too short'), r.status);
      check('s50f: ...and nothing complete reaches ElevenLabs', rec.aborted === true, rec.aborted);
    }

    // (g) the stream must start with its options: nothing is sent upstream otherwise
    {
      const before = upstream50.length;
      const { ctl, resP } = openStream50();
      ctl.enqueue(streamFrame(STREAM_A, new Uint8Array(2048)));
      ctl.close();
      const r = await resP;
      check('s50g: a stream that does not open with its options is refused', r.status === 400, r.status);
      check('s50g: ...before ElevenLabs is contacted', upstream50.length === before, upstream50.length - before);
    }

    // (h) ElevenLabs answers early (an error: it cannot transcribe a partial
    //     body). The Worker must not stall on writes nobody reads: it keeps
    //     reading the client's frames and hands the answer back at the end.
    {
      upstreamMode50 = 'early401';
      const { ctl, resP } = openStream50();
      ctl.enqueue(streamJson(STREAM_O, opts50(false)));
      for (let i = 0; i < 20; i++) ctl.enqueue(streamFrame(STREAM_A, new Uint8Array(4096)));
      ctl.enqueue(streamJson(STREAM_E, { bytes: 20 * 4096, chunks: 20 }));
      ctl.close();
      const r = await within(resP, 3000);
      check('s50h: an early ElevenLabs refusal comes back instead of stalling the stream',
        r !== 'TIMEOUT' && r.status === 401, r === 'TIMEOUT' ? r : r.status);
      upstreamMode50 = 'ok';
    }
  } finally {
    globalThis.fetch = realFetch;
  }
}

// ===== Scenario 51: the client streams the take while it is spoken =====
// The page opens the stream when recording starts (Chrome/Edge only: the
// feature probe needs ReadableStream + Request, which this jsdom build lacks,
// so every OTHER scenario runs the unchanged ordinary upload). The streamed
// transcript is used only when the stream carried exactly the recording; any
// failure but the deadline falls back to the ordinary upload of the same
// audio; two failures in a row switch streaming off until reload; a take with
// nothing to upload cancels the stream; the deadline stays final (loud, the
// recording kept, no second upload); and the timing log names the path.
console.log('--- scenario 51: the client streams the take while it is spoken ---');
{
  let mode51 = 'ok';          // stream behaviour: 'ok' | 'reject' | 'http500' | 'hang'
  let chunkBytes51 = 2048;
  let calls51 = [];            // every fetch: stream records + batch posts
  const batch51 = [];          // queued answers for /api/transcribe
  const streamFetch51 = (url, init) => {
    const rec = { url, kind: 'stream', headers: init.headers || {}, frames: [], closed: false, aborted: false, mode: mode51 };
    calls51.push(rec);
    if (rec.mode === 'reject') return Promise.reject(new TypeError('Failed to fetch'));
    const reader = init.body.getReader();
    let buf = Buffer.alloc(0);
    const bodyDone = (async () => {
      try {
        for (;;) {
          const { value, done } = await reader.read();
          if (done) { rec.closed = true; break; }
          buf = Buffer.concat([buf, Buffer.from(value)]);
          while (buf.length >= 5) {
            const len = buf.readUInt32BE(1);
            if (buf.length < 5 + len) break;
            const type = String.fromCharCode(buf[0]);
            const payload = Buffer.from(buf.subarray(5, 5 + len));
            rec.frames.push({ type, len, at: Date.now(), json: type === 'A' ? null : JSON.parse(payload.toString('utf8')), payload });
            buf = buf.subarray(5 + len);
          }
        }
      } catch (e) { rec.aborted = true; }
    })();
    return new Promise((resolve, reject) => {
      let t = null;
      if (init.signal) {
        init.signal.addEventListener('abort', () => {
          rec.aborted = true;
          if (t) clearTimeout(t);
          const e = new Error('aborted'); e.name = 'AbortError'; reject(e);
        });
      }
      if (rec.mode === 'hang') return;
      // Half duplex: the answer comes only after the body is complete.
      bodyDone.then(() => {
        if (rec.aborted || !rec.closed) return;
        t = setTimeout(() => resolve(rec.mode === 'http500'
          ? { ok: false, status: 500, headers: { get: () => null }, text: () => Promise.resolve(JSON.stringify({ error: 'boom' })) }
          : { ok: true, status: 200,
              headers: { get: (k) => (String(k).toLowerCase() === 'server-timing' ? 'parse;dur=0, el;dur=210, worker;dur=215, open;dur=900' : null) },
              text: () => Promise.resolve(JSON.stringify({ text: 'Streamed note.' })) }), 10);
      });
    });
  };
  const mkDom51 = (o) => new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      o = o || {};
      if (!o.noStreams) { win.ReadableStream = ReadableStream; win.Request = Request; } // a Chrome/Edge-capable page
      win.isSecureContext = true;
      win.AudioContext = MockAudioCtx;
      win.WebSocket = MockWS;
      win.URL.createObjectURL = () => 'blob:mock';
      win.URL.revokeObjectURL = () => {};
      Object.defineProperty(win.navigator, 'clipboard', {
        value: { writeText: (t) => { win._clip = t; return Promise.resolve(); } }, configurable: true,
      });
      // start(1000)-alike: chunks land DURING the take, so they can stream.
      win.MediaRecorder = class {
        constructor() { this.state = 'inactive'; this._iv = null; }
        static isTypeSupported() { return false; }
        _emit() { if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(chunkBytes51).fill(5)], { type: 'audio/webm' }) }); }
        start() { this.state = 'recording'; this._iv = win.setInterval(() => this._emit(), 40); }
        stop() {
          if (this.state === 'inactive') return;
          this.state = 'inactive';
          if (this._iv) { win.clearInterval(this._iv); this._iv = null; }
          this._emit();
          if (this.onstop) this.onstop();
        }
      };
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve(mockStream), addEventListener() {} };
      win.fetch = (url, init) => {
        const u = String(url);
        if (u.includes('/api/transcribe-stream')) return streamFetch51(u, init || {});
        calls51.push({ url: u, kind: 'batch' });
        const next = batch51.shift() || { status: 500, body: { error: 'unexpected batch upload' } };
        return new Promise((resolve) => setTimeout(() => resolve({
          ok: next.status >= 200 && next.status < 300, status: next.status,
          headers: { get: () => null }, text: () => Promise.resolve(JSON.stringify(next.body)),
        }), 10));
      };
      // Upload-while-dictating is OFF by default since 2026-11-22: these
      // streaming tests turn it on by hand (streamUploadSet), as a clinician would.
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify(
        Object.assign({ saveApiKey: true, micGranted: true, streamUpload: true, streamUploadSet: true }, o.settings || {})));
      win.localStorage.setItem('elevenlabs_api_key_browser_v9', 'k-51');
      win.addEventListener('error', (e) => { console.log('PAGE ERROR (51):', e.message); failures++; });
    },
  });
  const streams51 = () => calls51.filter((c) => c.kind === 'stream');
  const batches51 = () => calls51.filter((c) => c.kind === 'batch');
  const take51 = async (doc, holdMs) => {
    doc.getElementById('recordBtn').click();
    await sleep(holdMs || 220);
    doc.getElementById('recordBtn').click();
  };
  micRms = 0.05;

  // --- 51a: the happy path --------------------------------------------------
  const dom51 = mkDom51();
  await sleep(200);
  const win51 = dom51.window;
  const doc51 = win51.document;
  const ring51 = () => { try { return JSON.parse(win51.localStorage.getItem('scribe_v2_timing_v9') || '[]'); } catch (e) { return []; } };
  check('s51: the toggle exists and stays on once turned on by hand',
    !!doc51.getElementById('streamUpload') && doc51.getElementById('streamUpload').checked === true);

  doc51.getElementById('recordBtn').click();
  await sleep(60);
  check('s51a: the upload opens when recording STARTS', streams51().length === 1, streams51().length);
  const rec51 = streams51()[0] || { frames: [], headers: {} };
  await sleep(180);
  const audioBeforeRelease = rec51.frames.filter((f) => f.type === 'A').length;
  check('s51a: audio goes up WHILE the take is spoken', audioBeforeRelease >= 2, audioBeforeRelease);
  doc51.getElementById('recordBtn').click();
  await sleep(600);
  const o51 = (rec51.frames[0] && rec51.frames[0].json) || {};
  check('s51a: the options frame comes first and asks for the same transcript as the upload',
    rec51.frames[0] && rec51.frames[0].type === 'O' && o51.file_format === 'other' && o51.timestamps_granularity === 'word' &&
    o51.no_verbatim === 'true' && o51.diarize === 'true' && typeof o51.keyterms_json === 'string', // the filter is on by default on a desktop too (2026-11-21)
    JSON.stringify(o51).slice(0, 160));
  const aFrames = rec51.frames.filter((f) => f.type === 'A');
  const endFrame = rec51.frames.find((f) => f.type === 'E');
  const aBytes = aFrames.reduce((n, f) => n + f.len, 0);
  check('s51a: the end frame vouches for exactly what was streamed',
    !!endFrame && endFrame.json.bytes === aBytes && endFrame.json.chunks === aFrames.length,
    JSON.stringify(endFrame && endFrame.json) + ' vs ' + aBytes + '/' + aFrames.length);
  check('s51a: the streamed audio is the recording, chunk for chunk',
    aFrames.every((f) => f.payload.length === 2048 && f.payload.every((b) => b === 5)), aFrames.length);
  check('s51a: the body was completed (not aborted)', rec51.closed === true && rec51.aborted === false);
  check('s51a: the streamed transcript lands on the clipboard', (win51._clip || '').includes('Streamed note.'), win51._clip);
  check('s51a: and there is NO second upload', batches51().length === 0, batches51().length);
  check('s51a: credentials ride a header, never the URL',
    rec51.headers['x-el-key'] === 'k-51' && !rec51.url.includes('k-51'), rec51.url);
  const e51a = ring51()[0] || {};
  check('s51a: the timing log names the stream path', e51a.path === 'stream' && !e51a.pathNote, e51a.path + ' ' + e51a.pathNote);
  check('s51a: and folds in the stream\'s Server-Timing', e51a.elMs === 210 && e51a.workerMs === 215, JSON.stringify([e51a.elMs, e51a.workerMs]));
  check('s51a: the readout says the take uploaded while dictating',
    (doc51.getElementById('timingReadout').textContent || '').includes('uploaded while dictating'),
    doc51.getElementById('timingReadout').textContent);

  // --- 51b: a network that cannot stream falls back to the ordinary upload ---
  mode51 = 'reject';
  batch51.push({ status: 200, body: { text: 'Fallback note.' } });
  await take51(doc51);
  await sleep(600);
  check('s51b: a refused stream falls back to ONE ordinary upload', batches51().length === 1, batches51().length);
  check('s51b: and still delivers the take', (win51._clip || '').includes('Fallback note.'), win51._clip);
  const e51b = ring51()[0] || {};
  check('s51b: the timing log shows the fallback and why',
    e51b.path === 'stream>batch' && /network/.test(e51b.pathNote), e51b.path + ' ' + e51b.pathNote);

  // --- 51c: a stream the server refuses (HTTP 500) falls back too ----------
  mode51 = 'http500';
  batch51.push({ status: 200, body: { text: 'Second fallback.' } });
  await take51(doc51);
  await sleep(700);
  check('s51c: an HTTP error on the stream falls back to the ordinary upload', batches51().length === 2, batches51().length);
  check('s51c: and delivers the take', (win51._clip || '').includes('Second fallback.'), win51._clip);
  check('s51c: the fallback reason is the HTTP status', /HTTP 500/.test((ring51()[0] || {}).pathNote || ''), (ring51()[0] || {}).pathNote);

  // --- 51d: two failures in a row switch streaming off until reload --------
  mode51 = 'ok';
  const streamsBefore = streams51().length;
  batch51.push({ status: 200, body: { text: 'Plain upload.' } });
  await take51(doc51);
  await sleep(600);
  check('s51d: after two consecutive failures no stream is opened', streams51().length === streamsBefore, streams51().length - streamsBefore);
  check('s51d: the take uploads the ordinary way', (win51._clip || '').includes('Plain upload.'), win51._clip);
  const e51d = ring51()[0] || {};
  check('s51d: the timing log says streaming is off and why',
    e51d.path === 'batch' && /streaming off until reload/.test(e51d.pathNote), e51d.path + ' ' + e51d.pathNote);
  dom51.window.close();

  // --- 51e: a take with nothing to upload cancels the stream ---------------
  calls51 = [];
  chunkBytes51 = 100; // a tap: well under the 1 KB upload floor
  const dom51e = mkDom51();
  await sleep(200);
  await take51(dom51e.window.document, 120);
  await sleep(500);
  const rec51e = streams51()[0] || {};
  check('s51e: the stream was opened for the tap', streams51().length === 1, streams51().length);
  check('s51e: and CANCELLED mid-body (ElevenLabs never gets a request to bill)', rec51e.aborted === true, rec51e.aborted);
  check('s51e: nothing is uploaded the ordinary way either', batches51().length === 0, batches51().length);
  check('s51e: the outcome is the same loud no-speech sentinel as ever',
    dom51e.window._clip === '##DICTATION_FAILED##', JSON.stringify(dom51e.window._clip));
  dom51e.window.close();
  chunkBytes51 = 2048;

  // --- 51f: the per-device toggle turns it off ------------------------------
  calls51 = [];
  const dom51f = mkDom51({ settings: { streamUpload: false } });
  await sleep(200);
  check('s51f: a saved "off" is restored', dom51f.window.document.getElementById('streamUpload').checked === false);
  batch51.push({ status: 200, body: { text: 'Toggle off note.' } });
  await take51(dom51f.window.document);
  await sleep(600);
  check('s51f: with the toggle off no stream is opened', streams51().length === 0, streams51().length);
  check('s51f: the take uploads the ordinary way', (dom51f.window._clip || '').includes('Toggle off note.'), dom51f.window._clip);
  dom51f.window.close();

  // --- 51g: a browser that cannot stream (Safari, Firefox) is untouched -----
  calls51 = [];
  const dom51g = mkDom51({ noStreams: true });
  await sleep(200);
  batch51.push({ status: 200, body: { text: 'Safari note.' } });
  await take51(dom51g.window.document);
  await sleep(600);
  check('s51g: no stream on a browser without upload streaming', streams51().length === 0, streams51().length);
  check('s51g: it uploads the ordinary way', (dom51g.window._clip || '').includes('Safari note.'), dom51g.window._clip);
  dom51g.window.close();

  // --- 51h: the deadline stays FINAL on the stream path ---------------------
  // A stream whose transcript never comes back fails loudly at the take's own
  // deadline with the recording kept for a retry — exactly like the ordinary
  // upload — and does NOT start a second upload (that would double the wait).
  calls51 = [];
  mode51 = 'hang';
  const dom51h = mkDom51();
  await sleep(200);
  const doc51h = dom51h.window.document;
  await take51(doc51h);
  await sleep(17000); // the 15 s floor + the take- and size-scaled allowance
  check('s51h: a stream past its deadline is LOUD (sentinel copied)',
    dom51h.window._clip === '##DICTATION_FAILED##', JSON.stringify(dom51h.window._clip));
  check('s51h: the recording is KEPT for a retry',
    doc51h.getElementById('status').textContent.includes('RECORDING was saved'), doc51h.getElementById('status').textContent.trim());
  check('s51h: and no second upload was started', batches51().length === 0, batches51().length);
  check('s51h: the hung stream was cancelled', (streams51()[0] || {}).aborted === true);
  const e51h = (() => { try { return JSON.parse(dom51h.window.localStorage.getItem('scribe_v2_timing_v9') || '[]')[0] || {}; } catch (e) { return {}; } })();
  check('s51h: the timing log records a stream timeout', e51h.path === 'stream' && e51h.errKind === 'timeout', e51h.path + ' ' + e51h.errKind);
  dom51h.window.close();
  mode51 = 'ok';

  // --- 51i: OFF by default (2026-11-22) -----------------------------------
  // The owner found it no faster and less stable, and a hung streamed take is
  // never sent a second time. A fresh device has it off, and so does every
  // device that saved the OLD default "on" without ever choosing it.
  calls51 = [];
  const dom51i = mkDom51({ settings: { streamUpload: undefined, streamUploadSet: undefined } });
  await sleep(200);
  check('s51i: a fresh device has upload-while-dictating OFF', dom51i.window.document.getElementById('streamUpload').checked === false);
  batch51.push({ status: 200, body: { text: 'Default off note.' } });
  await take51(dom51i.window.document);
  await sleep(600);
  check('s51i: ...so its take opens no stream and uploads the ordinary way',
    streams51().length === 0 && (dom51i.window._clip || '').includes('Default off note.'), streams51().length + ' ' + dom51i.window._clip);
  dom51i.window.close();
  const dom51j = mkDom51({ settings: { streamUpload: true, streamUploadSet: undefined } });
  await sleep(200);
  check('s51i: a saved "on" from the old default (never chosen by hand) is now off',
    dom51j.window.document.getElementById('streamUpload').checked === false);
  dom51j.window.close();
}

// ─────────────────────────────────────────────────────────────────────────────
// 52. [UX] The phone notes layout. The full-screen big button took the whole
//     phone; the phone now shows its dictations as a notes list with a small
//     floating record button, so the clinician can:
//       - see earlier notes and ADD a take to one ("Add to this", one-shot) —
//         that note is rewritten in place and stays on the phone (held), so the
//         desktop's own append can never double it;
//       - keep takes on the phone ("Keep on phone" mode) and send them later,
//         one at a time or several as ONE note (oldest first);
//       - see which notes the desktop has ("✓ Sent" only on a listener ack);
//       - copy, edit and (two-tap) delete notes;
//       - on a SOLO phone, get a note (SAVED) instead of a red FAILED on every
//         take just because iOS refused the post-upload clipboard write.
//     A plain paired take in send mode is unchanged: relayed, desktop owns append.
// ─────────────────────────────────────────────────────────────────────────────
{
  console.log('--- scenario 52: phone notes layout ---');
  const mk52 = (opts) => {
    opts = opts || {};
    const st = {
      fetches: [], vibes: [], win: null,
      deliverListeners: 1, batchText: 'Note.', batchFail: false, clipFail: false, batchDelayMs: 0,
    };
    st.dom = new JSDOM(html, {
      runScripts: 'dangerously', url: 'https://dictation.test/',
      beforeParse(win) {
        st.win = win;
        win.isSecureContext = true;
        Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true });
        win.navigator.clipboard = { writeText: (t) => { if (st.clipFail) return Promise.reject(new Error('NotAllowedError')); win._clip = t; return Promise.resolve(); } };
        win.URL.createObjectURL = () => 'blob:mock';
        win.URL.revokeObjectURL = () => {};
        win.AudioContext = MockAudioCtx;
        win.navigator.vibrate = (p) => { st.vibes.push(p); return true; };
        const track = { readyState: 'live', muted: false, addEventListener() {}, stop() { this.readyState = 'ended'; } };
        const stream = { getAudioTracks: () => [track], getTracks: () => [track] };
        win.navigator.mediaDevices = { getUserMedia: () => { track.readyState = 'live'; return Promise.resolve(stream); }, addEventListener: () => {} };
        win.fetch = (url, fOpts) => {
          const u = String(url);
          st.fetches.push({ url: u, body: fOpts && fOpts.body });
          if (u.includes('/status')) return Promise.resolve({ ok: true, status: 200, headers: { get: () => null }, text: () => Promise.resolve('{"listeners":' + st.deliverListeners + ',"buffered":0}') });
          if (u.includes('/deliver')) return Promise.resolve({ ok: true, status: 200, headers: { get: () => null }, text: () => Promise.resolve('{"ok":true,"listeners":' + st.deliverListeners + '}') });
          const fail = st.batchFail, text = st.batchText;
          return new Promise((resolve) => setTimeout(() => resolve({
            ok: !fail, status: fail ? 500 : 200, headers: { get: () => null },
            text: () => Promise.resolve(JSON.stringify(fail ? { error: 'upload exploded' } : { text: text })),
          }), st.batchDelayMs || 0));
        };
        win.MediaRecorder = class {
          constructor() { this.state = 'inactive'; }
          static isTypeSupported() { return false; }
          start() { this.state = 'recording'; }
          stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(2048)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); }
        };
        const Sock = class extends MockWS {}; Sock.CONNECTING = 0; Sock.OPEN = 1; Sock.CLOSING = 2; Sock.CLOSED = 3;
        win.WebSocket = Sock;
        win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify(Object.assign({ micGranted: true, saveApiKey: true, micTipsSeen: true }, opts.settings || {})));
        win.localStorage.setItem('elevenlabs_api_key_browser_v9', 'k-52');
        if (opts.history) win.localStorage.setItem('scribe_v2_transcripts_v9', JSON.stringify(opts.history));
        win.addEventListener('error', (e) => { console.log('PAGE ERROR (52):', e.message); failures++; });
      },
    });
    st.doc = st.dom.window.document;
    return st;
  };
  const pev52 = (st, el, type, id) => { const ev = new st.win.Event(type, { bubbles: true, cancelable: true }); ev.pointerId = id; el.dispatchEvent(ev); };
  let pid52 = 100;
  const take52 = async (st, text) => {
    st.batchText = text;
    const id = ++pid52;
    pev52(st, st.doc.getElementById('bigBtn'), 'pointerdown', id);
    await sleep(550); // a hold past HOTKEY_TAP_MS
    pev52(st, st.doc.getElementById('bigBtn'), 'pointerup', id);
    await sleep(450);
  };
  const cards = (st) => Array.from(st.doc.querySelectorAll('#bigNotes .bnote'));
  const cardText = (c) => c ? c.querySelector('.bnote-text').textContent : '';
  const cardTag = (c) => (c && c.querySelector('.bnote-tag')) ? c.querySelector('.bnote-tag').textContent : '';
  const hist52 = (st) => JSON.parse(st.win.localStorage.getItem('scribe_v2_transcripts_v9') || '[]');
  const posts = (st, kind) => st.fetches.filter((f) => f.url.includes('/deliver') && String(f.body || '').includes(kind));
  const deliveries52 = (st) => posts(st, 'phone_delivery').map((f) => JSON.parse(f.body));
  const status52 = (st) => st.doc.getElementById('status').textContent;
  const outcomes52 = (vibes) => vibes.filter((v) => { const s = JSON.stringify(v); return s === '[40,60,40]' || s === '[90,90,90]' || s === '[220,90,220]'; });
  const DONE52 = '[40,60,40]';

  // --- 52a: the layout, and a plain paired take (unchanged: relayed) --------
  const A = mk52({ settings: { joinedSessionCode: 'NOTE01' } });
  await sleep(250);
  check('s52a: a paired phone boots into the notes layout', A.doc.body.classList.contains('bigbtn'), A.doc.body.className);
  check('s52a: no notes yet -> an empty-list hint, not a blank screen', !!A.doc.getElementById('bigNotesEmpty'));
  // The button is an icon since 2026-11-21 ("it says HOLD. The button is
  // weird"): its mode is data-mode, its words are aria-label.
  check('s52a: the floating button is a record icon (no word on it)', A.doc.getElementById('bigBtn').getAttribute('data-mode') === 'record' && A.doc.getElementById('bigBtn').textContent === '' && /tap to start and stop/.test(A.doc.getElementById('bigBtn').getAttribute('aria-label')), A.doc.getElementById('bigBtn').getAttribute('data-mode') + ' | ' + A.doc.getElementById('bigBtn').textContent);
  check('s52a: paired -> the "Each take" mode row shows, Send is on', A.doc.getElementById('bigModeRow').style.display !== 'none' && A.doc.getElementById('bigModeSendBtn').classList.contains('on'));
  await take52(A, 'First note.');
  check('s52a: the take became the first note card', cards(A).length === 1 && cardText(cards(A)[0]) === 'First note. ', JSON.stringify(cardText(cards(A)[0])));
  check('s52a: a plain paired take is still relayed (one phone_delivery)', deliveries52(A).length === 1 && deliveries52(A)[0].text === 'First note. ', JSON.stringify(deliveries52(A)));
  check('s52a: and the desktop still gets the recording pings', posts(A, 'phone_recording').length === 2, posts(A, 'phone_recording').length);
  check('s52a: the listener ack marks the note Sent', cardTag(cards(A)[0]).includes('Sent') && !!hist52(A)[0].sentAt, cardTag(cards(A)[0]));
  check('s52a: a paired phone note is tracked for sending', hist52(A)[0].sendable === true);

  // --- 52b: "Add to this" — the next take extends THAT note, on the phone ---
  cards(A)[0].querySelector('.bnote-add').click();
  check('s52b: arming shows the target bar', A.doc.getElementById('bigTargetBar').style.display !== 'none' && A.doc.getElementById('bigTargetText').textContent.includes('First note.'), A.doc.getElementById('bigTargetText').textContent);
  check('s52b: the floating button shows the add badge', A.doc.getElementById('bigBtn').getAttribute('data-mode') === 'add', A.doc.getElementById('bigBtn').getAttribute('data-mode'));
  check('s52b: the targeted card is highlighted', cards(A)[0].classList.contains('target'));
  const delivB = deliveries52(A).length, pingB = posts(A, 'phone_recording').length, vibB = A.vibes.length;
  await take52(A, 'Added words.');
  check('s52b: the take was ADDED to the same note (no new note)', hist52(A).length === 1 && cardText(cards(A)[0]) === 'First note. Added words. ', JSON.stringify(hist52(A).map((h) => h.text)));
  check('s52b: an added-to note is NOT auto-sent (the desktop would double it)', deliveries52(A).length === delivB, deliveries52(A).length - delivB);
  check('s52b: nor does the desktop get recording pings for it', posts(A, 'phone_recording').length === pingB, posts(A, 'phone_recording').length - pingB);
  check('s52b: the outcome says added + not sent', status52(A).includes('Added to the note') && status52(A).includes('NOT sent'), status52(A));
  check('s52b: it is a success that reads SAVED, not DONE', A.doc.getElementById('status').className.includes('ok') && A.doc.getElementById('bigState').textContent === 'SAVED', A.doc.getElementById('bigState').textContent);
  check('s52b: exactly one outcome cue, the done cue', outcomes52(A.vibes.slice(vibB)).length === 1 && JSON.stringify(outcomes52(A.vibes.slice(vibB))[0]) === DONE52, JSON.stringify(A.vibes.slice(vibB)));
  check('s52b: the grown note reads "New words not sent"', cardTag(cards(A)[0]).includes('New words not sent'), cardTag(cards(A)[0]));
  check('s52b: the arm is one-shot (button back to record, bar gone)', A.doc.getElementById('bigBtn').getAttribute('data-mode') === 'record' && A.doc.getElementById('bigTargetBar').style.display === 'none');
  check('s52b: the not-sent reminder counts it', A.doc.getElementById('bigSelBar').style.display !== 'none' && A.doc.getElementById('bigSelInfo').textContent.includes('1 note not sent'), A.doc.getElementById('bigSelInfo').textContent);

  // --- 52c: Send on a GROWN note sends only its new words -------------------
  // The desktop already has "First note." — the whole note would repeat it
  // (appended onto what the desktop holds). Only the added words go.
  cards(A)[0].querySelector('.bnote-send').click();
  await sleep(250);
  const sentC = deliveries52(A);
  const lastC = sentC[sentC.length - 1];
  check('s52c: Send posts ONLY the new words (the desktop has the rest)', sentC.length === delivB + 1 && lastC.text === 'Added words. ' && !lastC.replace, JSON.stringify(lastC));
  check('s52c: as a fresh delivery', lastC.delivery_id !== sentC[0].delivery_id);
  check('s52c: the ack marks it Sent again', cardTag(cards(A)[0]).includes('✓ Sent'), cardTag(cards(A)[0]));
  check('s52c: the ack records the whole note as what the desktop has', hist52(A)[0].sentText === 'First note. Added words. ', JSON.stringify(hist52(A)[0].sentText));
  check('s52c: the delivery says only the new words went', status52(A).includes('new words reached the desktop'), status52(A));
  check('s52c: nothing left unsent -> the reminder hides', A.doc.getElementById('bigSelBar').style.display === 'none');

  // --- 52i: editing a sent note flags it as changed -------------------------
  const txtI = cards(A)[0].querySelector('.bnote-text');
  txtI.dispatchEvent(new A.win.Event('focus', { bubbles: true }));
  txtI.textContent = 'First note, corrected.';
  txtI.dispatchEvent(new A.win.Event('blur', { bubbles: true }));
  await sleep(30);
  check('s52i: the edit is saved to the note', hist52(A)[0].text === 'First note, corrected.' && !!hist52(A)[0].editedAt, JSON.stringify(hist52(A)[0]));
  check('s52i: an edited sent note reads "Edited since sent"', cardTag(cards(A)[0]).includes('Edited since sent'), cardTag(cards(A)[0]));
  const txtI2 = cards(A)[0].querySelector('.bnote-text');
  txtI2.dispatchEvent(new A.win.Event('focus', { bubbles: true }));
  txtI2.textContent = '   ';
  txtI2.dispatchEvent(new A.win.Event('blur', { bubbles: true }));
  await sleep(30);
  check('s52i: emptying a note is refused (Delete is the way)', hist52(A)[0].text === 'First note, corrected.', JSON.stringify(hist52(A)[0].text));
  // Sending an edited note sends the WHOLE note as a replace: the desktop swaps
  // it in instead of appending (appending would repeat the old version).
  const nI = deliveries52(A).length;
  cards(A)[0].querySelector('.bnote-send').click();
  await sleep(250);
  const lastI = deliveries52(A)[deliveries52(A).length - 1];
  check('s52i: an edited note goes whole, marked replace', deliveries52(A).length === nI + 1 && lastI.text === 'First note, corrected. ' && lastI.replace === true, JSON.stringify(lastI));
  check('s52i: the phone says the desktop got the edited note as a new note', /new note/i.test(status52(A)), status52(A));
  check('s52i: and the note is Sent again', cardTag(cards(A)[0]).includes('✓ Sent'), cardTag(cards(A)[0]));
  // Edit it once more so the next legs still have an edited note to count.
  const txtI3 = cards(A)[0].querySelector('.bnote-text');
  txtI3.dispatchEvent(new A.win.Event('focus', { bubbles: true }));
  txtI3.textContent = 'First note, corrected twice.';
  txtI3.dispatchEvent(new A.win.Event('blur', { bubbles: true }));
  await sleep(30);

  // --- 52d: Keep on phone, then send the set as ONE note --------------------
  A.doc.getElementById('bigModeKeepBtn').click();
  check('s52d: Keep on phone is persisted per device', JSON.parse(A.win.localStorage.getItem('scribe_v2_settings_v9')).phoneKeepMode === true);
  const delivD = deliveries52(A).length, pingD = posts(A, 'phone_recording').length;
  await take52(A, 'Kept one.');
  await take52(A, 'Kept two.');
  check('s52d: kept takes become new notes, newest first', cardText(cards(A)[0]) === 'Kept two. ' && cardText(cards(A)[1]) === 'Kept one. ', cards(A).map(cardText).join(' | '));
  check('s52d: nothing was sent to the desktop', deliveries52(A).length === delivD && posts(A, 'phone_recording').length === pingD, (deliveries52(A).length - delivD) + ' deliveries');
  check('s52d: the outcome says kept on the phone', status52(A).includes('Saved on this phone') && status52(A).includes('NOT sent'), status52(A));
  check('s52d: headline SAVED', A.doc.getElementById('bigState').textContent === 'SAVED', A.doc.getElementById('bigState').textContent);
  check('s52d: both read "Not sent"', cardTag(cards(A)[0]) === 'Not sent' && cardTag(cards(A)[1]) === 'Not sent', cardTag(cards(A)[0]) + '/' + cardTag(cards(A)[1]));
  check('s52d: the reminder counts all three unsent notes', A.doc.getElementById('bigSelInfo').textContent.includes('3 notes not sent'), A.doc.getElementById('bigSelInfo').textContent);
  // Select just the two kept notes (the checkboxes), send them as one.
  cards(A)[0].querySelector('.bnote-sel').click();
  cards(A)[1].querySelector('.bnote-sel').click();
  check('s52d: the bar switches to the selection', A.doc.getElementById('bigSelInfo').textContent === '2 selected' && A.doc.getElementById('bigSelSendBtn').style.display !== 'none', A.doc.getElementById('bigSelInfo').textContent);
  A.doc.getElementById('bigSelSendBtn').click();
  await sleep(250);
  const setD = deliveries52(A).slice(delivD);
  check('s52d: the set goes as ONE delivery', setD.length === 1, setD.length);
  check('s52d: oldest first, joined like an append', setD[0] && setD[0].text === 'Kept one. Kept two. ', JSON.stringify(setD[0] && setD[0].text));
  check('s52d: the ack marks both notes Sent', cardTag(cards(A)[0]).includes('✓ Sent') && cardTag(cards(A)[1]).includes('✓ Sent'), cardTag(cards(A)[0]) + '/' + cardTag(cards(A)[1]));
  check('s52d: the selection is cleared', !cards(A).some((c) => c.classList.contains('selected')));

  // --- 52e: Copy as one, and the two-tap delete ------------------------------
  cards(A)[0].querySelector('.bnote-sel').click();
  cards(A)[1].querySelector('.bnote-sel').click();
  A.doc.getElementById('bigSelCopyBtn').click();
  await sleep(30);
  check('s52e: Copy as one puts the set on the clipboard, oldest first', A.win._clip === 'Kept one. Kept two. ', JSON.stringify(A.win._clip));
  A.doc.getElementById('bigSelClearBtn').click();
  check('s52e: clearing the selection', !cards(A).some((c) => c.classList.contains('selected')));
  const nE = hist52(A).length;
  cards(A)[0].querySelector('.bnote-del').click();
  check('s52e: the first Delete tap only arms it', hist52(A).length === nE && cards(A)[0].querySelector('.bnote-del').textContent === 'Delete?', cards(A)[0].querySelector('.bnote-del').textContent);
  cards(A)[0].querySelector('.bnote-del').click();
  check('s52e: the second tap deletes the note', hist52(A).length === nE - 1 && cardText(cards(A)[0]) === 'Kept one. ', cards(A).map(cardText).join(' | '));

  // --- 52f: nothing on a note moves while a take is in flight ----------------
  const idF = ++pid52;
  A.batchText = 'Mid note.';
  pev52(A, A.doc.getElementById('bigBtn'), 'pointerdown', idF);
  await sleep(200);
  check('s52f: the layout knows a take is in flight', A.doc.getElementById('bigUi').classList.contains('in-session'));
  check('s52f: note text is locked mid-take', cards(A)[0].querySelector('.bnote-text').getAttribute('contenteditable') === 'false');
  const nF = hist52(A).length;
  cards(A)[0].querySelector('.bnote-del').click();
  cards(A)[0].querySelector('.bnote-del').click();
  cards(A)[0].querySelector('.bnote-add').click();
  check('s52f: Delete / Add are ignored mid-take', hist52(A).length === nF && A.doc.getElementById('bigBtn').getAttribute('data-mode') === 'stop', hist52(A).length + ' / ' + A.doc.getElementById('bigBtn').getAttribute('data-mode'));
  await sleep(400);
  pev52(A, A.doc.getElementById('bigBtn'), 'pointerup', idF);
  await sleep(450);
  check('s52f: the take landed as its own note (keep mode)', cardText(cards(A)[0]) === 'Mid note. ', cardText(cards(A)[0]));
  check('s52f: notes are editable again afterwards', cards(A)[0].querySelector('.bnote-text').getAttribute('contenteditable') === 'true');
  A.dom.window.close();

  // --- 52g: a SOLO phone: a denied copy is a SAVED note, not a red FAILED ---
  const G = mk52({ settings: { bigButtonMode: 'always' } });
  await sleep(250);
  G.clipFail = true;
  check('s52g: a solo phone gets the notes layout without the mode row', G.doc.body.classList.contains('bigbtn') && G.doc.getElementById('bigModeRow').style.display === 'none');
  const vibG = G.vibes.length;
  await take52(G, 'Solo note.');
  check('s52g: the note is saved', cardText(cards(G)[0]) === 'Solo note. ', cardText(cards(G)[0]));
  check('s52g: a denied copy is stated, not a failure', status52(G).includes('Saved as a note') && status52(G).includes('NOT copied') && G.doc.getElementById('status').className.includes('ok'), status52(G));
  check('s52g: headline SAVED, done cue, no fail cue', G.doc.getElementById('bigState').textContent === 'SAVED' && JSON.stringify(outcomes52(G.vibes.slice(vibG))) === '[[40,60,40]]', G.doc.getElementById('bigState').textContent + ' ' + JSON.stringify(G.vibes.slice(vibG)));
  check('s52g: solo notes have no Send button', !G.doc.querySelector('#bigNotes .bnote-send'));
  G.clipFail = false;
  cards(G)[0].querySelector('.bnote-copy').click();
  await sleep(30);
  check('s52g: the note\'s own Copy copies it (a tap iOS allows)', G.win._clip === 'Solo note. ', JSON.stringify(G.win._clip));
  await take52(G, 'Copied solo.');
  check('s52g: when the copy works it is a plain Done!', status52(G).includes('Saved as a note and copied. Done!') && G.doc.getElementById('bigState').textContent === 'DONE', status52(G) + ' / ' + G.doc.getElementById('bigState').textContent);
  check('s52g: every solo take is its own note (no local accumulation)', cardText(cards(G)[0]) === 'Copied solo. ' && hist52(G).length === 2, cards(G).map(cardText).join(' | '));
  G.dom.window.close();

  // --- 52h: a failed upload while adding to a note: the retry lands ON the note, held
  const baseAt = new Date(Date.now() - 60000).toISOString();
  const H = mk52({ settings: { joinedSessionCode: 'NOTE02' }, history: [{ text: 'Base note. ', createdAt: baseAt, sendable: true, sentAt: new Date(Date.now() - 50000).toISOString() }] });
  await sleep(250);
  cards(H)[0].querySelector('.bnote-add').click();
  H.batchFail = true;
  await take52(H, 'Rescued words.');
  check('s52h: the failed take is loud (sentinel)', H.win._clip === '##DICTATION_FAILED##', JSON.stringify(H.win._clip));
  check('s52h: the note is untouched by the failure', hist52(H).length === 1 && hist52(H)[0].text === 'Base note. ', JSON.stringify(hist52(H)));
  check('s52h: the retry chip is on the phone screen', H.doc.getElementById('bigRecoverChip').style.display !== 'none');
  H.batchFail = false;
  const delivH = deliveries52(H).length;
  H.doc.getElementById('bigRecoverChip').click();
  await sleep(300);
  check('s52h: the retry is added to the SAME note', hist52(H).length === 1 && hist52(H)[0].text === 'Base note. Rescued words. ', JSON.stringify(hist52(H).map((h) => h.text)));
  check('s52h: and stays on the phone (never auto-sent)', deliveries52(H).length === delivH, deliveries52(H).length - delivH);
  check('s52h: the retry says so', status52(H).includes('Recovered and added to the note') && status52(H).includes('NOT sent'), status52(H));
  H.dom.window.close();

  // --- 52j: "Sent" means the desktop has THIS text ---------------------------
  // A note waiting in the queue reads "Waiting to send"; if it is edited while
  // it waits, the later ack must not call the edited text "Sent" (the desktop
  // got the version that was queued).
  const J = mk52({ settings: { joinedSessionCode: 'NOTE03', phoneKeepMode: true } });
  await sleep(250);
  await take52(J, 'Queued note.');
  J.deliverListeners = 0; // no desktop listening: the send stays queued
  cards(J)[0].querySelector('.bnote-send').click();
  await sleep(250);
  check('s52j: a queued note reads "Waiting to send"', cardTag(cards(J)[0]).includes('Waiting to send'), cardTag(cards(J)[0]));
  const txtJ = cards(J)[0].querySelector('.bnote-text');
  txtJ.dispatchEvent(new J.win.Event('focus', { bubbles: true }));
  txtJ.textContent = 'Queued note, edited after sending.';
  txtJ.dispatchEvent(new J.win.Event('blur', { bubbles: true }));
  await sleep(30);
  J.deliverListeners = 1; // the desktop comes back; the queue chip retries now
  J.doc.getElementById('bigQueueChip').click();
  await sleep(300);
  check('s52j: the queued text was delivered', deliveries52(J).some((d) => d.text === 'Queued note. '), JSON.stringify(deliveries52(J).map((d) => d.text)));
  check('s52j: an edit made while it waited still reads "Edited since sent"', cardTag(cards(J)[0]).includes('Edited since sent'), cardTag(cards(J)[0]));

  // --- 52k: "Select" sweeps only the set just dictated -----------------------
  // An older unsent note behind a sent one (say, another patient's) is counted
  // and tagged, but one tap never folds it into a combined send.
  await take52(J, 'Sent between.');
  cards(J)[0].querySelector('.bnote-send').click();
  await sleep(250);
  await take52(J, 'Newest.');
  check('s52k: the reminder counts every unsent note', J.doc.getElementById('bigSelInfo').textContent.includes('2 notes not sent'), J.doc.getElementById('bigSelInfo').textContent);
  check('s52k: but the one-tap select offers only the latest run', J.doc.getElementById('bigSelPickBtn').textContent === 'Select the latest', J.doc.getElementById('bigSelPickBtn').textContent);
  J.doc.getElementById('bigSelPickBtn').click();
  const selK = cards(J).filter((c) => c.classList.contains('selected')).map(cardText);
  check('s52k: it selected only the newest note', selK.length === 1 && selK[0] === 'Newest. ', JSON.stringify(selK));
  J.dom.window.close();

  // --- 52l: the DESKTOP honors a replace -------------------------------------
  {
    const socksL = [];
    let wL;
    const domL = new JSDOM(html, {
      runScripts: 'dangerously', url: 'https://dictation.test/',
      beforeParse(win) {
        wL = win;
        win.isSecureContext = true;
        win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
        win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
        win.AudioContext = MockAudioCtx;
        win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve(mockStream), addEventListener: () => {} };
        win.fetch = () => Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{"ok":true,"listeners":1}') });
        win.MediaRecorder = class { constructor() { this.state = 'inactive'; } static isTypeSupported() { return false; } start() {} stop() {} };
        const Sock = class extends MockWS { constructor(url) { super(url); socksL.push(this); } };
        Sock.CONNECTING = 0; Sock.OPEN = 1; Sock.CLOSING = 2; Sock.CLOSED = 3;
        win.WebSocket = Sock;
      },
    });
    await sleep(80);
    const docL = domL.window.document;
    docL.getElementById('appendMode').checked = true; // the desktop appends phone takes
    docL.getElementById('phoneStartBtn').click();
    await sleep(20);
    const sockL = socksL.find((x) => x.url.includes('/api/session/'));
    sockL.open();
    await sleep(10);
    sockL.msg({ message_type: 'phone_delivery', text: 'First part.', delivery_id: 'L1' });
    await sleep(30);
    sockL.msg({ message_type: 'phone_delivery', text: 'New words.', delivery_id: 'L2' });
    await sleep(30);
    check('s52l: a plain delivery still appends on an append-mode desktop', newestNoteText(docL) === 'First part. New words. ', JSON.stringify(newestNoteText(docL)));
    sockL.msg({ message_type: 'phone_delivery', text: 'First part, corrected. New words.', delivery_id: 'L3', replace: true });
    await sleep(30);
    check('s52l: a replace delivery is a NEW note (never appended, never overwriting a desktop note)', newestNoteText(docL) === 'First part, corrected. New words.' && wL._clip === 'First part, corrected. New words.' &&
      [...docL.querySelectorAll('#deskNotes .bnote-text')].some((t) => t.textContent === 'First part. New words. '), JSON.stringify(newestNoteText(docL)));
    check('s52l: and says so', /new note/i.test(docL.getElementById('status').textContent), docL.getElementById('status').textContent);
    domL.window.close();
  }

  // --- 52m: a note already waiting to send is never sent twice ---------------
  const M = mk52({ settings: { joinedSessionCode: 'NOTE04', phoneKeepMode: true } });
  await sleep(250);
  await take52(M, 'Waiting note.');
  M.deliverListeners = 0;
  cards(M)[0].querySelector('.bnote-send').click();
  await sleep(250);
  cards(M)[0].querySelector('.bnote-send').click(); // tapped again while it waits
  await sleep(250);
  const idsM = new Set(deliveries52(M).filter((d) => d.text === 'Waiting note. ').map((d) => d.delivery_id));
  check('s52m: a second Send on a waiting note retries it, never a second copy', idsM.size === 1, JSON.stringify([...idsM]));
  check('s52m: and says it is retrying', status52(M).includes('already waiting'), status52(M));
  M.dom.window.close();

  // --- 52n: "Send as one" sends only what the desktop does not have ----------
  const N = mk52({ settings: { joinedSessionCode: 'NOTE05', phoneKeepMode: true } });
  await sleep(250);
  await take52(N, 'Note one.');
  await take52(N, 'Note two.');
  cards(N)[1].querySelector('.bnote-send').click(); // "Note one." goes on its own
  await sleep(250);
  cards(N)[0].querySelector('.bnote-sel').click();
  cards(N)[1].querySelector('.bnote-sel').click();
  const nN = deliveries52(N).length;
  N.doc.getElementById('bigSelSendBtn').click();
  await sleep(250);
  const setN = deliveries52(N).slice(nN);
  check('s52n: a note the desktop already has is left out of the set', setN.length === 1 && setN[0].text === 'Note two. ', JSON.stringify(setN.map((d) => d.text)));
  check('s52n: the set was delivered', status52(N).includes('Delivered to the desktop'), status52(N));
  // An edited sent note cannot join a set (only a whole-note replace fixes it).
  const txtN = cards(N)[1].querySelector('.bnote-text');
  txtN.dispatchEvent(new N.win.Event('focus', { bubbles: true }));
  txtN.textContent = 'Note one, corrected.';
  txtN.dispatchEvent(new N.win.Event('blur', { bubbles: true }));
  await sleep(30);
  await take52(N, 'Note three.');
  cards(N)[0].querySelector('.bnote-sel').click();  // Note three
  cards(N)[2].querySelector('.bnote-sel').click();  // Note one, corrected
  const nN2 = deliveries52(N).length;
  N.doc.getElementById('bigSelSendBtn').click();
  await sleep(250);
  check('s52n: a set with an edited sent note is refused — nothing sent', deliveries52(N).length === nN2 && status52(N).includes('edited after it was sent'), status52(N));
  N.dom.window.close();

  // --- 52o: a retry owns its note while it uploads ---------------------------
  const O = mk52({ settings: { joinedSessionCode: 'NOTE06' }, history: [{ text: 'Base note. ', createdAt: new Date(Date.now() - 60000).toISOString(), sendable: true, sentAt: new Date(Date.now() - 50000).toISOString(), sentText: 'Base note. ' }] });
  await sleep(250);
  cards(O)[0].querySelector('.bnote-add').click();
  O.batchFail = true;
  await take52(O, 'Rescued words.');
  O.batchFail = false;
  O.batchDelayMs = 500; // a slow retry
  const transcribes = () => O.fetches.filter((f) => f.url.includes('/api/transcribe')).length;
  const nO = transcribes();
  O.doc.getElementById('bigRecoverChip').click();
  await sleep(50);
  O.doc.getElementById('bigRecoverChip').click(); // double tap
  await sleep(50);
  check('s52o: the notes are locked while the retry uploads', cards(O)[0].querySelector('.bnote-text').getAttribute('contenteditable') === 'false');
  check('s52o: the chip says the retry is running', O.doc.getElementById('bigRecoverChip').textContent.includes('Retrying'), O.doc.getElementById('bigRecoverChip').textContent);
  O.win._clip = 'UNTOUCHED';
  const idO = ++pid52;
  pev52(O, O.doc.getElementById('bigBtn'), 'pointerdown', idO);
  await sleep(100);
  check('s52o: a take cannot start during the retry — refused LOUDLY', O.win._clip === '##DICTATION_FAILED##' && status52(O).includes('did NOT start') && O.doc.getElementById('recordBtn').textContent.includes('Start'), status52(O));
  pev52(O, O.doc.getElementById('bigBtn'), 'pointerup', idO);
  await sleep(700); // the retry lands
  check('s52o: a double tap never starts a second upload', transcribes() === nO + 1, (transcribes() - nO) + ' uploads');
  check('s52o: the rescued words land on the note', hist52(O).length === 1 && hist52(O)[0].text === 'Base note. Rescued words. ', JSON.stringify(hist52(O).map((h) => h.text)));
  check('s52o: the notes unlock afterwards', cards(O)[0].querySelector('.bnote-text').getAttribute('contenteditable') === 'true');
  O.dom.window.close();

  // --- 52p: a note that could not be saved is a FAILURE, never SAVED --------
  const P = mk52({ settings: { bigButtonMode: 'always' } });
  await sleep(250);
  P.clipFail = true;
  const origSetP = P.win.Storage.prototype.setItem;
  P.win.Storage.prototype.setItem = function (k, v) {
    if (k === 'scribe_v2_transcripts_v9') throw new Error('QuotaExceededError');
    return origSetP.call(this, k, v);
  };
  const vibP = P.vibes.length;
  await take52(P, 'Unsaved note.');
  check('s52p: a failed save is loud', status52(P).includes('could NOT be saved') && P.doc.getElementById('status').className.includes('err'), status52(P));
  check('s52p: FAILED, with the fail cue — never SAVED + done', P.doc.getElementById('bigState').textContent === 'FAILED' && JSON.stringify(outcomes52(P.vibes.slice(vibP))) === '[[220,90,220]]', P.doc.getElementById('bigState').textContent + ' ' + JSON.stringify(P.vibes.slice(vibP)));
  P.win.Storage.prototype.setItem = origSetP;
  P.dom.window.close();

  // --- 52q: the 100-entry cap never trims a note the desktop does not have ---
  const histQ = [];
  for (let i = 0; i < 99; i++) histQ.push({ text: 'Old untracked ' + i + '. ', createdAt: new Date(Date.now() - (i + 2) * 60000).toISOString() });
  histQ.push({ text: 'Oldest unsent. ', createdAt: new Date(Date.now() - 500 * 60000).toISOString(), sendable: true });
  const Q = mk52({ settings: { joinedSessionCode: 'NOTE07', phoneKeepMode: true }, history: histQ });
  await sleep(250);
  await take52(Q, 'Newest kept.');
  const hq = hist52(Q);
  check('s52q: the history stays capped at 100', hq.length === 100, hq.length);
  check('s52q: the oldest UNSENT note survived the trim', hq.some((h) => h.text === 'Oldest unsent. '), hq.slice(-2).map((h) => h.text).join(' | '));
  check('s52q: an untracked old entry went instead', !hq.some((h) => h.text === 'Old untracked 98. '), hq.slice(-3).map((h) => h.text).join(' | '));
  Q.dom.window.close();

  // --- 52r: a note added to while paired is tracked for sending --------------
  const R = mk52({ settings: { joinedSessionCode: 'NOTE08' }, history: [{ text: 'Solo-era note. ', createdAt: new Date(Date.now() - 60000).toISOString() }] });
  await sleep(250);
  check('s52r: an old untracked note has no send tag', cardTag(cards(R)[0]) === '', cardTag(cards(R)[0]));
  cards(R)[0].querySelector('.bnote-add').click();
  await take52(R, 'More words.');
  check('s52r: once added to while paired it reads "Not sent"', cardText(cards(R)[0]) === 'Solo-era note. More words. ' && cardTag(cards(R)[0]) === 'Not sent', cardText(cards(R)[0]) + ' / ' + cardTag(cards(R)[0]));
  R.dom.window.close();
}

// ─────────────────────────────────────────────────────────────────────────────
// 53. [RELIABILITY] While ElevenLabs is slow, wait longer. The field log of
//     2026-09-29 had 3-4 s takes waiting 3.3 s and 16.8 s at ElevenLabs (normally
//     0.3-0.8 s), then timeouts at the ~19 s deadline. When this device's timing
//     ring shows a recent timeout or a long ElevenLabs wait, the deadline floor
//     rises from 15 s to 45 s; healthy (or long ago), it stays 15 s.
// ─────────────────────────────────────────────────────────────────────────────
{
  console.log('--- scenario 53: longer deadline while the service is slow ---');
  const mk53 = (ring, delayMs) => {
    let w;
    const dom = new JSDOM(html, {
      runScripts: 'dangerously', url: 'https://dictation.test/',
      beforeParse(win) {
        w = win;
        win.isSecureContext = true;
        win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
        win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
        win.AudioContext = MockAudioCtx;
        win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve(mockStream), addEventListener() {} };
        win.MediaRecorder = class {
          constructor() { this.state = 'inactive'; }
          static isTypeSupported() { return false; }
          start() { this.state = 'recording'; }
          stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(4096)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); }
        };
        win.fetch = () => new Promise((r) => setTimeout(() => r({
          ok: true, status: 200, headers: { get: () => null },
          text: () => Promise.resolve(JSON.stringify({ text: 'Deadline note.' })),
        }), delayMs || 20));
        win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ saveApiKey: true, micGranted: true }));
        win.localStorage.setItem('elevenlabs_api_key_browser_v9', 'k-53');
        if (ring) win.localStorage.setItem('scribe_v2_timing_v9', JSON.stringify(ring));
      },
    });
    return { dom, win: () => w, doc: dom.window.document };
  };
  const ago = (ms) => new Date(Date.now() - ms).toISOString();
  const take53 = async (d, waitMs) => {
    micRms = 0.05;
    d.doc.getElementById('recordBtn').click();
    await sleep(140);
    d.doc.getElementById('recordBtn').click();
    await sleep(waitMs || 600);
  };
  const newestDeadline = (d) => { try { return JSON.parse(d.win().localStorage.getItem('scribe_v2_timing_v9') || '[]')[0].deadline; } catch (e) { return null; } };

  const A = mk53(null);
  await sleep(150);
  await take53(A);
  check('s53a: healthy, the floor stays 15 s', newestDeadline(A) >= 15000 && newestDeadline(A) < 20000, newestDeadline(A));
  A.dom.window.close();

  const B = mk53([{ at: ago(60000), outcome: 'ok', elMs: 16757 }], 2600);
  await sleep(150);
  micRms = 0.05;
  B.doc.getElementById('recordBtn').click();
  await sleep(140);
  B.doc.getElementById('recordBtn').click();
  await sleep(2300); // mid-upload: the countdown is showing
  const midB = B.doc.getElementById('status').textContent;
  check('s53b: the countdown says ElevenLabs has been slow', midB.includes('ElevenLabs has been slow') && midB.includes('allowing up to 4'), midB);
  await sleep(900);
  check('s53b: after a 16.8 s ElevenLabs wait a minute ago, the floor is 45 s', newestDeadline(B) >= 45000 && newestDeadline(B) < 50000, newestDeadline(B));
  check('s53b: and the slow take still delivers', (B.win()._clip || '').includes('Deadline note.'), JSON.stringify(B.win()._clip));
  B.dom.window.close();

  const C = mk53([{ at: ago(120000), outcome: 'empty', errKind: 'timeout', stage: 'uploadStart' }, { at: ago(180000), outcome: 'ok', elMs: 500 }]);
  await sleep(150);
  await take53(C);
  check('s53c: a recent timeout raises the floor too (so the Retry gets the longer wait)', newestDeadline(C) >= 45000, newestDeadline(C));
  C.dom.window.close();

  const D = mk53([{ at: ago(2 * 3600000), outcome: 'ok', elMs: 16757 }]);
  await sleep(150);
  await take53(D);
  check('s53d: a slow take hours ago does not', newestDeadline(D) < 20000, newestDeadline(D));
  D.dom.window.close();
}

// ─────────────────────────────────────────────────────────────────────────────
// 54. [RELIABILITY] The main service and its backup (Worker). When the main
//     service (ElevenLabs unless the client chose another) returns an error, or
//     has not answered a few seconds after it has the whole take, the Worker
//     sends the SAME audio to the backup (Soniox unless the client chose
//     another) and the first good transcript wins. Soniox's tokens are reshaped
//     into ElevenLabs' shape (text, per-word timings in seconds, speakers,
//     decoded duration); OpenAI gpt-transcribe returns text only. Answers are
//     labelled. Soniox's file and job are always deleted afterwards. A backup
//     never runs for a recording no service can use, without its key, or on a
//     BYO key.
// ─────────────────────────────────────────────────────────────────────────────
console.log('--- scenario 54: the main service and its backup (Worker) ---');
{
  const realFetch = globalThis.fetch;
  const EL_URL = 'https://api.elevenlabs.io/v1/speech-to-text';
  const SX = 'https://api.soniox.com/v1';
  const defaultTokens = [
    { text: 'Patient', start_ms: 120, end_ms: 480, confidence: 0.99 },
    { text: ' has', start_ms: 520, end_ms: 700 },
    { text: ' hema', start_ms: 760, end_ms: 900 },
    { text: 'to', start_ms: 900, end_ms: 960 },
    { text: 'che', start_ms: 960, end_ms: 1080 },
    { text: 'zia', start_ms: 1080, end_ms: 1300 },
    { text: '.', start_ms: 1300, end_ms: 1320 },
  ];
  let el = { mode: 'ok' }; // ok | status | late | hang
  let sx = {};
  let oa = { mode: 'ok' }; // ok | status | hang
  let mi = { mode: 'ok' }; // ok | status | hang (Mistral)
  let calls = [];
  const jsonRes = (obj, status = 200) => new Response(JSON.stringify(obj), { status, headers: { 'content-type': 'application/json' } });
  globalThis.fetch = async (url, init = {}) => {
    url = String(url);
    const method = String(init.method || 'GET').toUpperCase();
    const rec = { url, method, headers: init.headers || {}, at: Date.now() };
    calls.push(rec);
    if (url === EL_URL) {
      if (el.mode === 'status' && el.early) return jsonRes(el.body, el.status);
      if (el.mode === 'noread') {
        // A stalled intake: the connection is open but ElevenLabs neither
        // reads the body nor answers (the 2026-11-10 field failure).
        return new Promise((resolve, reject) => {
          if (init.signal) init.signal.addEventListener('abort', () => { rec.aborted = true; reject(new DOMException('aborted', 'AbortError')); });
        });
      }
      if (init.body && typeof init.body.getReader === 'function') {
        const reader = init.body.getReader();
        const parts = [];
        for (;;) { const { value, done } = await reader.read(); if (done) break; parts.push(Buffer.from(value)); }
        rec.buf = Buffer.concat(parts);
      }
      if (el.mode === 'status') return jsonRes(el.body, el.status);
      if (el.mode === 'ok') return jsonRes({ text: 'ElevenLabs text.', words: [] });
      return new Promise((resolve, reject) => {
        const t = el.mode === 'late' ? setTimeout(() => resolve(jsonRes({ text: 'Late ElevenLabs text.' })), el.delayMs) : null;
        if (init.signal) init.signal.addEventListener('abort', () => { rec.aborted = true; clearTimeout(t); reject(new DOMException('aborted', 'AbortError')); });
      });
    }
    if (url === 'https://api.openai.com/v1/audio/transcriptions') {
      const fd = init.body;
      const f = fd.get('file');
      rec.oa = {
        model: fd.get('model'), languages: fd.getAll('languages[]'), language: fd.get('language'), prompt: fd.get('prompt'),
        keywords: fd.getAll('keywords[]'), fileName: f.name, fileType: f.type, fileBytes: Buffer.from(await f.arrayBuffer()),
        fields: [...fd.keys()],
      };
      if (oa.mode === 'status') return jsonRes({ error: { message: 'server had an error', type: 'server_error' } }, oa.status);
      if (oa.mode === 'hang') {
        return new Promise((resolve, reject) => {
          if (init.signal) init.signal.addEventListener('abort', () => { rec.aborted = true; reject(new DOMException('aborted', 'AbortError')); });
        });
      }
      return jsonRes({ text: ' OpenAI note about hematochezia. ', languages: [{ code: 'en' }], usage: { type: 'duration', seconds: 3 } });
    }
    if (url === 'https://api.mistral.ai/v1/audio/transcriptions') {
      const fd = init.body;
      const f = fd.get('file');
      rec.mi = {
        model: fd.get('model'), language: fd.get('language'), temperature: fd.get('temperature'),
        bias: fd.getAll('context_bias'), fileName: f.name, fileBytes: Buffer.from(await f.arrayBuffer()), fields: [...fd.keys()],
      };
      if (mi.mode === 'status') return jsonRes(mi.body || { object: 'error', message: 'Service unavailable', type: 'server_error' }, mi.status);
      if (mi.mode === 'hang') {
        return new Promise((resolve, reject) => {
          if (init.signal) init.signal.addEventListener('abort', () => { rec.aborted = true; reject(new DOMException('aborted', 'AbortError')); });
        });
      }
      return jsonRes({ model: 'voxtral-small-transcribe-3-0', text: mi.text || ' Patient on metoprolol, start negative_pressure_wound_therapy. ', language: null, segments: [],
        usage: { prompt_audio_seconds: 3, prompt_tokens: 4, total_tokens: 40, completion_tokens: 12 } });
    }
    if (url.startsWith(SX)) {
      const path = url.slice(SX.length);
      if (method === 'POST' && path === '/files') {
        const f = init.body.get('file');
        rec.fileBytes = Buffer.from(await f.arrayBuffer());
        rec.fileName = f.name;
        rec.fileType = f.type;
        if (sx.upload) return jsonRes({ status_code: sx.upload, error_type: 'organization_balance_exhausted', message: 'Organization balance exhausted.' }, sx.upload);
        return jsonRes({ id: 'file-1', filename: f.name, size: f.size }, 201);
      }
      if (method === 'POST' && path === '/transcriptions') {
        rec.config = JSON.parse(init.body);
        return jsonRes({ id: 'tx-1', status: 'queued', model: rec.config.model }, 201);
      }
      if (method === 'GET' && path === '/transcriptions/tx-1') {
        sx.pollCount = (sx.pollCount || 0) + 1;
        const seq = sx.polls || ['completed'];
        const st = seq[Math.min(sx.pollCount - 1, seq.length - 1)];
        return jsonRes({ id: 'tx-1', status: st, audio_duration_ms: st === 'completed' ? (sx.audioMs === undefined ? 3500 : sx.audioMs) : 0,
          error_message: st === 'error' ? 'audio could not be decoded' : null });
      }
      if (method === 'GET' && path === '/transcriptions/tx-1/transcript') {
        return jsonRes({ id: 'tx-1', text: 'ignored', tokens: sx.tokens || defaultTokens });
      }
      if (method === 'DELETE') {
        if (path === '/transcriptions/tx-1' && sx.txDeleteFails > 0) { sx.txDeleteFails--; return jsonRes({ error_type: 'transcription_invalid_state' }, 409); }
        return new Response(null, { status: 204 });
      }
    }
    return new Response('unexpected ' + url, { status: 599 });
  };
  const pending = [];
  const ctx = { waitUntil: (p) => { pending.push(p); } };
  const settle = async () => { while (pending.length) await Promise.all(pending.splice(0)); };
  const env54 = { ELEVENLABS_API_KEY: 'srv-key', APP_PASSPHRASE: 'sesame', SONIOX_API_KEY: 'sx-key', OPENAI_API_KEY: 'oa-key', MISTRAL_API_KEY: 'mi-key', SONIOX_FALLBACK_AFTER_MS: '150' };
  const audio54 = new Uint8Array(4096); for (let i = 0; i < audio54.length; i++) audio54[i] = i % 251;
  const mkUpload54 = (o = {}) => {
    const fd = new FormData();
    if (o.byo) fd.append('api_key', 'byo-key'); else fd.append('passphrase', 'sesame');
    fd.append('file', new Blob([audio54], { type: o.type || 'audio/webm' }), 'recording.webm');
    fd.append('file_format', 'other');
    fd.append('timestamps_granularity', 'word');
    fd.append('no_verbatim', 'true');
    fd.append('tag_audio_events', 'false');
    fd.append('diarize', String(Boolean(o.diarize)));
    fd.append('keyterms_json', JSON.stringify(o.keyterms || ['metoprolol', 'hematochezia']));
    if (o.recMs) fd.append('rec_ms', String(o.recMs));
    if (o.primary) fd.append('stt_primary', o.primary);
    const backup = o.backup === undefined ? 'soniox' : o.backup; // null = an old client that names no backup
    if (backup) fd.append('stt_backup', backup);
    return new Request('https://dictation.test/api/transcribe', { method: 'POST', body: fd });
  };
  const reset = (elMode, sxMode, oaMode, miMode) => { el = elMode; sx = sxMode || {}; oa = oaMode || { mode: 'ok' }; mi = miMode || { mode: 'ok' }; calls = []; };
  const sxCalls = () => calls.filter((c) => c.url.startsWith(SX));
  const oaCalls = () => calls.filter((c) => c.url.startsWith('https://api.openai.com/'));
  const elCalls = () => calls.filter((c) => c.url === EL_URL);
  const miCalls = () => calls.filter((c) => c.url.startsWith('https://api.mistral.ai/'));
  const timingOf = (r) => r.headers.get('server-timing') || '';
  const durOf = (st, name) => { const m = new RegExp('(^|[ ,])' + name + ';dur=(\\d+)').exec(st); return m ? Number(m[2]) : null; };

  try {
    // (a) ElevenLabs answers normally: Soniox is never touched
    reset({ mode: 'ok' });
    let r = await worker.default.fetch(mkUpload54(), env54, ctx);
    let body = await r.json();
    check('s54a: a normal ElevenLabs answer passes straight through', r.status === 200 && body.text === 'ElevenLabs text.' && !body.stt_provider, JSON.stringify(body));
    check('s54a: ...and Soniox is never contacted', sxCalls().length === 0, sxCalls().length);
    check('s54a: ...and no fallback timing is reported', durOf(timingOf(r), 'hedge') === null, timingOf(r));

    // (b) ElevenLabs does not answer: Soniox transcribes the same audio
    reset({ mode: 'hang' });
    let t0 = Date.now();
    r = await worker.default.fetch(mkUpload54(), env54, ctx);
    body = await r.json();
    check('s54b: a silent ElevenLabs is backed up by Soniox (200)', r.status === 200 && body.stt_provider === 'soniox', r.status + ' ' + JSON.stringify(body).slice(0, 200));
    check('s54b: the reason says ElevenLabs had not answered', /^ElevenLabs had not answered after [0-9.]+ s$/.test(body.stt_fallback || ''), body.stt_fallback);
    check('s54b: Soniox tokens are rebuilt into words ("hema"+"to"+"che"+"zia" + ".")', body.text === 'Patient has hematochezia.', body.text);
    check('s54b: words carry ElevenLabs-shaped timings in seconds',
      Array.isArray(body.words) && body.words.length === 3 && body.words[2].text === 'hematochezia.' &&
      body.words[2].type === 'word' && body.words[2].start === 0.76 && body.words[2].end === 1.32 && body.words[0].start === 0.12,
      JSON.stringify(body.words));
    check('s54b: the decoded duration is reported for the coverage guard', body.audio_duration_secs === 3.5, body.audio_duration_secs);
    check('s54b: no speaker labels without diarization', body.words.every((w) => w.speaker_id === undefined), JSON.stringify(body.words));
    const up = sxCalls().find((c) => c.method === 'POST' && c.url.endsWith('/files'));
    check('s54b: Soniox gets the SAME audio, byte for byte', !!up && Buffer.compare(up.fileBytes, Buffer.from(audio54)) === 0, up && up.fileBytes.length);
    const cfg = (sxCalls().find((c) => c.config) || {}).config || {};
    check('s54b: the job is stt-async-v6, English (strict), on that file',
      cfg.model === 'stt-async-v6' && cfg.file_id === 'file-1' && JSON.stringify(cfg.language_hints) === '["en"]' && cfg.language_hints_strict === true,
      JSON.stringify(cfg));
    check('s54b: the keyterms become Soniox context terms, with the clinical domain first',
      JSON.stringify(cfg.context && cfg.context.terms) === '["metoprolol","hematochezia"]' &&
      (cfg.context.general || [])[0] && cfg.context.general[0].key === 'domain' && cfg.context.general[0].value === 'clinical medicine', JSON.stringify(cfg.context));
    const gen54 = (cfg.context && cfg.context.general) || [];
    check("s54b: the context follows Soniox's guide: 2 to 8 short general facts (a few-word key, a label for a value, no sentence)",
      gen54.length >= 2 && gen54.length <= 8 &&
      gen54.every((g) => typeof g.key === 'string' && g.key.split(' ').length <= 3 && typeof g.value === 'string' && g.value.length > 0 && g.value.length <= 100 && !/[.!?]$/.test(g.value)) &&
      gen54.some((g) => g.key === 'speaker' && /clinician/.test(g.value)) && gen54.some((g) => g.key === 'setting' && /health record/.test(g.value)),
      JSON.stringify(gen54));
    check('s54b: ...plus medical background text naming the kinds of words a chart note uses',
      typeof cfg.context.text === 'string' && /Medications with doses, routes and frequencies/.test(cfg.context.text) &&
      /status post/.test(cfg.context.text) && /assessment and plan/.test(cfg.context.text) && cfg.context.text.length < 2000,
      JSON.stringify(cfg.context.text));
    check('s54b: no diarization unless the take asked for it', cfg.enable_speaker_diarization === false, cfg.enable_speaker_diarization);
    check('s54b: every Soniox call carries the Soniox key, never the ElevenLabs key or the access code',
      sxCalls().every((c) => c.headers.authorization === 'Bearer sx-key') &&
      !JSON.stringify(sxCalls().map((c) => [c.headers, c.config])).includes('sesame') &&
      !JSON.stringify(sxCalls().map((c) => [c.headers, c.config])).includes('srv-key'),
      JSON.stringify(sxCalls().map((c) => c.headers.authorization)));
    check('s54b: the ElevenLabs request is abandoned once Soniox answered', calls.find((c) => c.url === EL_URL).aborted === true);
    const st54b = timingOf(r);
    check('s54b: Server-Timing says when the fallback started and how long Soniox took',
      durOf(st54b, 'hedge') >= 140 && durOf(st54b, 'hedge') < 330 && durOf(st54b, 'backup') !== null && durOf(st54b, 'el') >= 140, st54b);
    check('s54b: the answer came soon after the fallback started', Date.now() - t0 < 2500, Date.now() - t0);
    await settle();
    const dels = sxCalls().filter((c) => c.method === 'DELETE').map((c) => c.url.slice(SX.length));
    check('s54b: Soniox\'s file AND job are deleted afterwards', dels.includes('/files/file-1') && dels.includes('/transcriptions/tx-1'), JSON.stringify(dels));

    // (c) ElevenLabs errors: Soniox at once, without waiting out the timer
    reset({ mode: 'status', status: 503, body: { detail: { message: 'service overloaded' } } });
    t0 = Date.now();
    r = await worker.default.fetch(mkUpload54(), { ...env54, SONIOX_FALLBACK_AFTER_MS: '5000' }, ctx);
    body = await r.json();
    check('s54c: an ElevenLabs 503 goes to Soniox immediately', r.status === 200 && body.stt_provider === 'soniox' && Date.now() - t0 < 2000, r.status + ' ' + (Date.now() - t0) + 'ms');
    check('s54c: ...and the reason names the error', body.stt_fallback === 'ElevenLabs returned an error (HTTP 503)', body.stt_fallback);
    await settle();

    // (c2) a 400 that is not about the audio (a rejected field) is worth the fallback too
    reset({ mode: 'status', status: 400, body: { detail: { message: 'invalid keyterms' } } });
    r = await worker.default.fetch(mkUpload54(), env54, ctx);
    body = await r.json();
    check('s54c2: a 400 about the request (not the audio) falls back', r.status === 200 && body.stt_provider === 'soniox', r.status);
    await settle();

    // (d) a recording no service can use is NOT sent to Soniox
    reset({ mode: 'status', status: 413, body: { detail: { message: 'File too large' } } });
    r = await worker.default.fetch(mkUpload54(), env54, ctx);
    check('s54d: an ElevenLabs 413 passes through unchanged', r.status === 413, r.status);
    check('s54d: ...without a Soniox call', sxCalls().length === 0, sxCalls().length);
    reset({ mode: 'status', status: 400, body: { detail: { message: 'Audio file is too short' } } });
    r = await worker.default.fetch(mkUpload54(), env54, ctx);
    check('s54d: a 400 naming the audio too short passes through, no Soniox', r.status === 400 && sxCalls().length === 0, r.status + '/' + sxCalls().length);

    // (e) ElevenLabs answers late but before Soniox finishes: ElevenLabs wins,
    //     and the Soniox job it overtook is stopped and deleted
    reset({ mode: 'late', delayMs: 700 }, { polls: ['processing'], txDeleteFails: 1 });
    r = await worker.default.fetch(mkUpload54(), env54, ctx);
    body = await r.json();
    check('s54e: a late ElevenLabs answer still wins over an unfinished Soniox job',
      r.status === 200 && body.text === 'Late ElevenLabs text.' && !body.stt_provider, JSON.stringify(body));
    check('s54e: Server-Timing still shows the fallback was started', durOf(timingOf(r), 'hedge') !== null, timingOf(r));
    const polls = sx.pollCount;
    await sleep(1300);
    check('s54e: the overtaken job stops polling (at most the check already in flight)', sx.pollCount <= polls + 1, polls + ' -> ' + sx.pollCount);
    await settle();
    check('s54e: its transcript is never fetched', !sxCalls().some((c) => c.url.endsWith('/transcript')));
    const dels54e = sxCalls().filter((c) => c.method === 'DELETE').map((c) => c.url.slice(SX.length));
    check('s54e: its file is deleted, and the job once it can be (retried after a 409)',
      dels54e.includes('/files/file-1') && dels54e.filter((d) => d === '/transcriptions/tx-1').length === 2 &&
      dels54e.indexOf('/files/file-1') < dels54e.indexOf('/transcriptions/tx-1'), JSON.stringify(dels54e));

    // (f) both fail: ONE loud failure naming both, with ElevenLabs' status
    reset({ mode: 'status', status: 500, body: { detail: { message: 'internal error' } } }, { polls: ['error'] });
    r = await worker.default.fetch(mkUpload54(), env54, ctx);
    body = await r.json();
    check('s54f: both failing is a failure with ElevenLabs\' status', r.status === 500, r.status);
    check('s54f: ...whose message names both services',
      /ElevenLabs HTTP 500: internal error/.test(body.error) && /Soniox fallback failed too \(job failed: audio could not be decoded\)/.test(body.error), body.error);
    await settle();

    // (f2) both fail and ElevenLabs said 400: never read by the client as unusable audio
    reset({ mode: 'status', status: 400, body: { detail: { message: 'invalid keyterms' } } }, { polls: ['error'] });
    r = await worker.default.fetch(mkUpload54(), env54, ctx);
    check('s54f2: a 400 + Soniox failure is answered 502 (the recording stays retryable)', r.status === 502, r.status);
    await settle();

    // (g) Soniox fails while ElevenLabs is still working: wait for ElevenLabs
    reset({ mode: 'late', delayMs: 600 }, { upload: 402 });
    r = await worker.default.fetch(mkUpload54(), env54, ctx);
    body = await r.json();
    check('s54g: a failed fallback leaves ElevenLabs to finish, and its answer is used', r.status === 200 && body.text === 'Late ElevenLabs text.', r.status + ' ' + JSON.stringify(body));
    check('s54g: no Soniox job was started after the upload failed', !sxCalls().some((c) => c.config), sxCalls().length);
    await settle();

    // (h) no SONIOX_API_KEY: exactly the old behaviour
    reset({ mode: 'status', status: 503, body: { detail: { message: 'service overloaded' } } });
    const envNoSx = { ELEVENLABS_API_KEY: 'srv-key', APP_PASSPHRASE: 'sesame' };
    r = await worker.default.fetch(mkUpload54(), envNoSx, ctx);
    check('s54h: without SONIOX_API_KEY an ElevenLabs 503 passes through', r.status === 503 && sxCalls().length === 0, r.status + '/' + sxCalls().length);

    // (i) a BYO ElevenLabs key never spends the owner's Soniox account
    reset({ mode: 'status', status: 503, body: { detail: { message: 'service overloaded' } } });
    r = await worker.default.fetch(mkUpload54({ byo: true }), env54, ctx);
    check('s54i: a BYO key gets no Soniox fallback', r.status === 503 && sxCalls().length === 0, r.status + '/' + sxCalls().length);

    // (j) the phone surface's diarize take: Soniox speakers become speaker_id
    reset({ mode: 'hang' }, { tokens: [
      { text: 'Take', start_ms: 0, end_ms: 200, speaker: '1' }, { text: ' a', start_ms: 210, end_ms: 260, speaker: '1' },
      { text: ' deep', start_ms: 270, end_ms: 500, speaker: '1' }, { text: ' breath', start_ms: 510, end_ms: 800, speaker: '1' },
      { text: '.', start_ms: 800, end_ms: 810, speaker: '1' },
      { text: 'Okay', start_ms: 1500, end_ms: 1800, speaker: '2' }, { text: '.', start_ms: 1800, end_ms: 1810, speaker: '2' },
    ] });
    r = await worker.default.fetch(mkUpload54({ diarize: true }), env54, ctx);
    body = await r.json();
    const cfgJ = (sxCalls().find((c) => c.config) || {}).config || {};
    check('s54j: a diarize take asks Soniox for speakers', cfgJ.enable_speaker_diarization === true, cfgJ.enable_speaker_diarization);
    check('s54j: a change of speaker starts a new word (and a space)', body.text === 'Take a deep breath. Okay.', body.text);
    check('s54j: each word carries its speaker as speaker_id',
      body.words.length === 5 && body.words.slice(0, 4).every((w) => w.speaker_id === 'speaker_1') && body.words[4].speaker_id === 'speaker_2' && body.words[4].text === 'Okay.',
      JSON.stringify(body.words));
    await settle();

    // (k) a zero duration from Soniox is left out (never "decoded nothing")
    reset({ mode: 'hang' }, { audioMs: 0 });
    r = await worker.default.fetch(mkUpload54(), env54, ctx);
    body = await r.json();
    check('s54k: an unreported duration is omitted, not 0', body.stt_provider === 'soniox' && !('audio_duration_secs' in body), JSON.stringify(body).slice(0, 160));
    await settle();

    // (l) the take's length stretches the wait: a long take takes ElevenLabs longer
    reset({ mode: 'hang' });
    r = await worker.default.fetch(mkUpload54({ recMs: 5000 }), env54, ctx);
    const hedgeL = durOf(timingOf(r), 'hedge');
    check('s54l: a 5 s take waits 150 + 40 ms per second before the fallback', hedgeL >= 340 && hedgeL < 700, timingOf(r));
    await settle();

    // (p) OpenAI gpt-transcribe as the MAIN service: text only, no keyword list
    reset({ mode: 'ok' });
    r = await worker.default.fetch(mkUpload54({ primary: 'openai', backup: 'soniox' }), env54, ctx);
    body = await r.json();
    check('s54p: OpenAI as the main service answers, labelled', r.status === 200 && body.stt_provider === 'openai' && body.text === 'OpenAI note about hematochezia.' && !body.stt_fallback,
      r.status + ' ' + JSON.stringify(body));
    check('s54p: ...in ElevenLabs\' shape with no word timings (the guards no-op)', Array.isArray(body.words) && body.words.length === 0 && !('audio_duration_secs' in body), JSON.stringify(body));
    check('s54p: ...and neither ElevenLabs nor Soniox is contacted', elCalls().length === 0 && sxCalls().length === 0, elCalls().length + '/' + sxCalls().length);
    const oaReq = (oaCalls()[0] || {}).oa || {};
    check('s54p: the request is gpt-transcribe, English via languages[] (never language), with a context prompt',
      oaReq.model === 'gpt-transcribe' && JSON.stringify(oaReq.languages) === '["en"]' && oaReq.language === null && /clinician/.test(oaReq.prompt || ''),
      JSON.stringify({ model: oaReq.model, languages: oaReq.languages, language: oaReq.language, prompt: oaReq.prompt }));
    check('s54p: no keyword list goes to OpenAI (it can make unspoken terms appear)', (oaReq.keywords || []).length === 0 && !(oaReq.fields || []).some((f) => /keyword/.test(f)), JSON.stringify(oaReq.fields));
    check('s54p: OpenAI gets the same audio under a name matching its type, with the OpenAI key only',
      Buffer.compare(oaReq.fileBytes || Buffer.alloc(0), Buffer.from(audio54)) === 0 && oaReq.fileName === 'recording.webm' &&
      oaCalls()[0].headers.authorization === 'Bearer oa-key' && !JSON.stringify(oaCalls()[0].headers).includes('sesame'),
      oaReq.fileName + ' ' + JSON.stringify(oaCalls()[0] && oaCalls()[0].headers));
    reset({ mode: 'ok' });
    r = await worker.default.fetch(mkUpload54({ primary: 'openai', backup: 'none', type: 'audio/mp4' }), env54, ctx);
    check('s54p: an iPhone mp4 recording is named .mp4 for OpenAI', ((oaCalls()[0] || {}).oa || {}).fileName === 'recording.mp4', ((oaCalls()[0] || {}).oa || {}).fileName);

    // (q) OpenAI as the main service fails: its backup (Soniox) carries the take
    reset({ mode: 'ok' }, {}, { mode: 'status', status: 500 });
    r = await worker.default.fetch(mkUpload54({ primary: 'openai', backup: 'soniox' }), env54, ctx);
    body = await r.json();
    check('s54q: a failing OpenAI main service falls back to Soniox',
      r.status === 200 && body.stt_provider === 'soniox' && body.stt_fallback === 'OpenAI returned an error (HTTP 500)' && body.text === 'Patient has hematochezia.',
      r.status + ' ' + JSON.stringify(body).slice(0, 200));
    await settle();

    // (r) Soniox as the main service, ElevenLabs as its backup
    reset({ mode: 'ok' }, { polls: ['error'] });
    r = await worker.default.fetch(mkUpload54({ primary: 'soniox', backup: 'elevenlabs' }), env54, ctx);
    body = await r.json();
    check('s54r: a failed Soniox job falls back to ElevenLabs, labelled',
      r.status === 200 && body.text === 'ElevenLabs text.' && body.stt_provider === 'elevenlabs' && /^Soniox returned an error \(job failed\)$/.test(body.stt_fallback || ''),
      r.status + ' ' + JSON.stringify(body));
    const elReqR = elCalls()[0];
    check('s54r: ElevenLabs is asked only after Soniox failed', !!elReqR && elReqR.at >= sxCalls().find((c) => c.config).at, elCalls().length);
    await settle();
    reset({ mode: 'ok' });
    r = await worker.default.fetch(mkUpload54({ primary: 'soniox', backup: 'elevenlabs' }), env54, ctx);
    body = await r.json();
    check('s54r: Soniox as the main service answers, labelled, and ElevenLabs is never asked',
      r.status === 200 && body.stt_provider === 'soniox' && !body.stt_fallback && elCalls().length === 0, r.status + ' ' + JSON.stringify(body).slice(0, 120) + ' el=' + elCalls().length);
    await settle();
    // A very long keyterm list: the keyterms take only what fits, so the whole
    // context stays under Soniox's limit (over it, Soniox refuses the job).
    const longTerms54 = [];
    for (let i = 0; i < 1000; i++) longTerms54.push('Clinical term ' + i + ' ' + 'abcdefghij'.repeat(3));
    reset({ mode: 'ok' });
    r = await worker.default.fetch(mkUpload54({ primary: 'soniox', backup: 'elevenlabs', keyterms: longTerms54 }), env54, ctx);
    body = await r.json();
    const cfgLong = (sxCalls().find((c) => c.config) || {}).config || {};
    const ctxLong = cfgLong.context || {};
    const termsLong = ctxLong.terms || [];
    check('s54r: a 1000-term list keeps the whole Soniox context under 9,000 characters (the limit is ~10,000)',
      r.status === 200 && body.stt_provider === 'soniox' && JSON.stringify(ctxLong).length <= 9000 && JSON.stringify(termsLong).length <= 6000 + 2,
      r.status + ' ctx=' + JSON.stringify(ctxLong).length + ' terms=' + JSON.stringify(termsLong).length);
    check('s54r: ...the terms sent are the first ones, in order, and the clinical background is still there',
      termsLong.length > 50 && termsLong.length < 1000 && termsLong.every((t, i) => t === longTerms54[i]) &&
      Array.isArray(ctxLong.general) && ctxLong.general.length >= 2 && typeof ctxLong.text === 'string' && ctxLong.text.length > 0,
      termsLong.length + ' terms');
    await settle();

    // (s) OpenAI as the BACKUP of a silent ElevenLabs
    reset({ mode: 'hang' });
    r = await worker.default.fetch(mkUpload54({ backup: 'openai' }), env54, ctx);
    body = await r.json();
    check('s54s: OpenAI can be the backup', r.status === 200 && body.stt_provider === 'openai' && /^ElevenLabs had not answered/.test(body.stt_fallback || '') && sxCalls().length === 0,
      r.status + ' ' + JSON.stringify(body).slice(0, 160));

    // (t) no backup chosen, or the backup equal to the main service: no backup
    for (const [label, o] of [['none', { backup: 'none' }], ['the same service', { primary: 'elevenlabs', backup: 'elevenlabs' }]]) {
      reset({ mode: 'status', status: 503, body: { detail: { message: 'service overloaded' } } });
      r = await worker.default.fetch(mkUpload54(o), env54, ctx);
      check('s54t: backup ' + label + ' = no backup (the 503 passes through)', r.status === 503 && sxCalls().length === 0 && oaCalls().length === 0 && elCalls().length === 1,
        r.status + ' sx=' + sxCalls().length + ' oa=' + oaCalls().length + ' el=' + elCalls().length);
    }

    // (u) a main service with no key here: ElevenLabs transcribes, and says so
    reset({ mode: 'ok' });
    r = await worker.default.fetch(mkUpload54({ primary: 'openai', backup: 'soniox' }), { ...env54, OPENAI_API_KEY: '' }, ctx);
    body = await r.json();
    check('s54u: an unconfigured main service falls back to ElevenLabs WITH a note',
      r.status === 200 && body.text === 'ElevenLabs text.' && /OpenAI is not set up on the server/.test(body.stt_note || '') && oaCalls().length === 0,
      r.status + ' ' + JSON.stringify(body));

    // (x) Mistral Voxtral Small Transcribe 3 as the MAIN service: English, the
    //     keyterms as context_bias (one field per term, phrases with their
    //     spaces), text only
    reset({ mode: 'ok' });
    r = await worker.default.fetch(mkUpload54({ primary: 'mistral', backup: 'soniox', keyterms: ['metoprolol', 'negative pressure wound therapy', 'hematochezia'] }), env54, ctx);
    body = await r.json();
    check('s54x: Mistral as the main service answers, labelled', r.status === 200 && body.stt_provider === 'mistral' && !body.stt_fallback,
      r.status + ' ' + JSON.stringify(body));
    check('s54x: an underscore in the answer still becomes a space (Voxtral 2 echoed underscored phrases)',
      body.text === 'Patient on metoprolol, start negative pressure wound therapy.', body.text);
    check('s54x: ...in ElevenLabs\' shape with no word timings (the guards no-op)', Array.isArray(body.words) && body.words.length === 0 && !('audio_duration_secs' in body), JSON.stringify(body));
    check('s54x: ...and neither ElevenLabs nor Soniox is contacted', elCalls().length === 0 && sxCalls().length === 0, elCalls().length + '/' + sxCalls().length);
    const miReq = (miCalls()[0] || {}).mi || {};
    check('s54x: the request is the pinned voxtral-small-transcribe-3-0, English, temperature 0, no timestamps (Voxtral 3 has no word timestamps)',
      miReq.model === 'voxtral-small-transcribe-3-0' && miReq.language === 'en' && miReq.temperature === '0' &&
      !(miReq.fields || []).some((f) => /timestamp|diarize/.test(f)), JSON.stringify({ model: miReq.model, language: miReq.language, t: miReq.temperature, fields: miReq.fields }));
    check('s54x: the keyterms go as context_bias, one field per term, in order, a phrase with its spaces (no Voxtral 2 underscores)',
      JSON.stringify(miReq.bias) === '["metoprolol","negative pressure wound therapy","hematochezia"]', JSON.stringify(miReq.bias));
    check('s54x: Mistral gets the same audio under a name matching its type, with the Mistral key only',
      Buffer.compare(miReq.fileBytes || Buffer.alloc(0), Buffer.from(audio54)) === 0 && miReq.fileName === 'recording.webm' &&
      miCalls()[0].headers.authorization === 'Bearer mi-key' && !/sesame|srv-key|oa-key|sx-key/.test(JSON.stringify(miCalls()[0].headers)),
      miReq.fileName + ' ' + JSON.stringify(miCalls()[0] && miCalls()[0].headers));
    // 150 terms: we send Mistral 100, so the first 100 in the client's order
    // (custom terms, then the checked lists) go
    const many = Array.from({ length: 150 }, (_, i) => 'term' + i);
    reset({ mode: 'ok' });
    r = await worker.default.fetch(mkUpload54({ primary: 'mistral', backup: 'none', keyterms: many }), env54, ctx);
    const biasMany = ((miCalls()[0] || {}).mi || {}).bias || [];
    check('s54x: more than 100 keyterms: the FIRST 100 go (our cap)', biasMany.length === 100 && biasMany[0] === 'term0' && biasMany[99] === 'term99', biasMany.length + ' ' + biasMany[99]);
    reset({ mode: 'ok' });
    r = await worker.default.fetch(mkUpload54({ primary: 'mistral', backup: 'none', keyterms: [] }), env54, ctx);
    check('s54x: no keyterms = no context_bias field', r.status === 200 && !(((miCalls()[0] || {}).mi || {}).fields || []).includes('context_bias'), JSON.stringify(((miCalls()[0] || {}).mi || {}).fields));
    reset({ mode: 'ok' });
    r = await worker.default.fetch(mkUpload54({ primary: 'mistral', backup: 'none', type: 'audio/mp4' }), env54, ctx);
    check('s54x: an iPhone mp4 recording is named .mp4 for Mistral', ((miCalls()[0] || {}).mi || {}).fileName === 'recording.mp4', ((miCalls()[0] || {}).mi || {}).fileName);

    // (d) an old client that names no backup: Mistral is the default backup,
    //     Soniox when this deployment has no Mistral key
    reset({ mode: 'hang' });
    r = await worker.default.fetch(mkUpload54({ backup: null }), env54, ctx);
    body = await r.json();
    check('s54d: with no backup named, a silent ElevenLabs is backed up by Mistral (the default)',
      r.status === 200 && body.stt_provider === 'mistral' && /^ElevenLabs had not answered/.test(body.stt_fallback || '') && sxCalls().length === 0 && miCalls().length === 1,
      r.status + ' ' + JSON.stringify(body).slice(0, 160) + ' sx=' + sxCalls().length + ' mi=' + miCalls().length);
    reset({ mode: 'hang' });
    r = await worker.default.fetch(mkUpload54({ backup: null }), { ...env54, MISTRAL_API_KEY: '' }, ctx);
    body = await r.json();
    check('s54d: ...and by Soniox when there is no Mistral key', r.status === 200 && body.stt_provider === 'soniox' && miCalls().length === 0,
      r.status + ' ' + JSON.stringify(body).slice(0, 160));
    await settle();
    reset({ mode: 'ok' }, {}, {}, { mode: 'status', status: 500 });
    r = await worker.default.fetch(mkUpload54({ primary: 'mistral', backup: null }), env54, ctx);
    body = await r.json();
    check('s54d: Mistral as the main service with no backup named falls back to Soniox, never to itself',
      r.status === 200 && body.stt_provider === 'soniox' && miCalls().length === 1, r.status + ' ' + JSON.stringify(body).slice(0, 160) + ' mi=' + miCalls().length);
    await settle();

    // (y) Mistral refuses the request (a validation error): the backup carries
    //     the take and the reason names Mistral's own message
    reset({ mode: 'ok' }, {}, {}, { mode: 'status', status: 422, body: { detail: [{ loc: ['body', 'context_bias'], msg: 'Invalid context bias term', type: 'value_error' }] } });
    r = await worker.default.fetch(mkUpload54({ primary: 'mistral', backup: 'soniox' }), env54, ctx);
    body = await r.json();
    check('s54y: a refused Mistral request falls back to Soniox', r.status === 200 && body.stt_provider === 'soniox' && body.stt_fallback === 'Mistral returned an error (HTTP 422)' && body.text === 'Patient has hematochezia.',
      r.status + ' ' + JSON.stringify(body).slice(0, 200));
    await settle();
    reset({ mode: 'ok' }, { polls: ['error'] }, {}, { mode: 'status', status: 422, body: { detail: [{ loc: ['body', 'context_bias'], msg: 'Invalid context bias term', type: 'value_error' }] } });
    r = await worker.default.fetch(mkUpload54({ primary: 'mistral', backup: 'soniox' }), env54, ctx);
    body = await r.json();
    check('s54y: both failing names Mistral\'s validation message (loud, retryable)', r.status === 422 && /^Mistral HTTP 422: Invalid context bias term; the Soniox fallback failed too/.test(body.error || ''),
      r.status + ' ' + JSON.stringify(body));
    await settle();

    // (z) Mistral as the BACKUP of a silent ElevenLabs; no key = not used
    reset({ mode: 'hang' });
    r = await worker.default.fetch(mkUpload54({ backup: 'mistral' }), env54, ctx);
    body = await r.json();
    check('s54z: Mistral can be the backup', r.status === 200 && body.stt_provider === 'mistral' && /^ElevenLabs had not answered/.test(body.stt_fallback || '') &&
      body.text === 'Patient on metoprolol, start negative pressure wound therapy.' && sxCalls().length === 0,
      r.status + ' ' + JSON.stringify(body).slice(0, 160));
    check('s54z: ...and it gets the take\'s keyterms too', JSON.stringify(((miCalls()[0] || {}).mi || {}).bias) === '["metoprolol","hematochezia"]', JSON.stringify(((miCalls()[0] || {}).mi || {}).bias));
    reset({ mode: 'ok' });
    r = await worker.default.fetch(mkUpload54({ primary: 'mistral', backup: 'soniox' }), { ...env54, MISTRAL_API_KEY: '' }, ctx);
    body = await r.json();
    check('s54z: no MISTRAL_API_KEY: ElevenLabs transcribes, WITH a note', r.status === 200 && body.text === 'ElevenLabs text.' && /Mistral is not set up on the server/.test(body.stt_note || '') && miCalls().length === 0,
      r.status + ' ' + JSON.stringify(body));
    reset({ mode: 'ok' });
    r = await worker.default.fetch(mkUpload54({ primary: 'mistral', backup: 'soniox', byo: true }), env54, ctx);
    body = await r.json();
    check('s54z: a BYO ElevenLabs key never spends the Mistral account', r.status === 200 && miCalls().length === 0 && body.text === 'ElevenLabs text.', r.status + ' mi=' + miCalls().length);

    // (m) the streamed route: the Worker keeps the audio it relayed and sends
    //     Soniox exactly that when ElevenLabs stalls after the release
    const openStream54 = (env) => {
      let ctl;
      const bodyS = new ReadableStream({ start(c) { ctl = c; } });
      const resP = worker.default.fetch(new Request('https://dictation.test/api/transcribe-stream', {
        method: 'POST', body: bodyS, duplex: 'half', headers: { 'x-app-auth': 'sesame' },
      }), env || env54, ctx);
      return { ctl, resP };
    };
    const opts54 = { file_format: 'other', timestamps_granularity: 'word', no_verbatim: 'true', tag_audio_events: 'false',
      diarize: 'false', keyterms_json: JSON.stringify(['metoprolol']), file_name: 'recording.webm', mime: 'audio/webm;codecs=opus', stt_backup: 'soniox' };
    const chunksS = [new Uint8Array(3000).fill(5), new Uint8Array(1200).fill(6)];
    reset({ mode: 'hang' });
    {
      const { ctl, resP } = openStream54();
      ctl.enqueue(streamJson(STREAM_O, opts54));
      ctl.enqueue(streamFrame(STREAM_A, chunksS[0]));
      ctl.enqueue(streamFrame(STREAM_A, chunksS[1]));
      ctl.enqueue(streamJson(STREAM_E, { bytes: 4200, chunks: 2, rec_ms: 3000 }));
      ctl.close();
      r = await Promise.race([resP, sleep(5000).then(() => null)]);
      check('s54m: a stalled streamed take is answered (never left hanging)', r !== null);
      if (!r) r = new Response('{}', { status: 599 });
      body = await r.json();
      check('s54m: a stalled streamed take is transcribed by Soniox', r.status === 200 && body.stt_provider === 'soniox' && body.text === 'Patient has hematochezia.', r.status + ' ' + JSON.stringify(body).slice(0, 160));
      const upS = sxCalls().find((c) => c.method === 'POST' && c.url.endsWith('/files'));
      check('s54m: Soniox gets exactly the audio that was streamed',
        !!upS && Buffer.compare(upS.fileBytes, Buffer.concat(chunksS.map((c) => Buffer.from(c)))) === 0, upS && upS.fileBytes.length);
      check('s54m: ...under the recording\'s name and type', !!upS && upS.fileName === 'recording.webm' && upS.fileType === 'audio/webm;codecs=opus', upS && (upS.fileName + ' ' + upS.fileType));
      const stS = timingOf(r);
      check('s54m: the streamed take\'s Server-Timing keeps open and adds hedge (from the end frame, rec_ms honoured)',
        /open;dur=\d+/.test(stS) && durOf(stS, 'hedge') >= 250 && durOf(stS, 'hedge') < 600, stS);
      await settle();
    }

    // (m2) the same stall with Mistral as the backup: Mistral gets the streamed
    //      audio and the keyterms from the stream's options frame
    reset({ mode: 'hang' });
    {
      const { ctl, resP } = openStream54();
      ctl.enqueue(streamJson(STREAM_O, { ...opts54, stt_backup: 'mistral' }));
      ctl.enqueue(streamFrame(STREAM_A, chunksS[0]));
      ctl.enqueue(streamFrame(STREAM_A, chunksS[1]));
      ctl.enqueue(streamJson(STREAM_E, { bytes: 4200, chunks: 2, rec_ms: 3000 }));
      ctl.close();
      r = (await Promise.race([resP, sleep(5000).then(() => null)])) || new Response('{}', { status: 599 });
      body = await r.json();
      const miS = (miCalls()[0] || {}).mi || {};
      check('s54m2: a stalled streamed take can be backed up by Mistral, with the streamed audio and the keyterms',
        r.status === 200 && body.stt_provider === 'mistral' && JSON.stringify(miS.bias) === '["metoprolol"]' &&
        Buffer.compare(miS.fileBytes || Buffer.alloc(0), Buffer.concat(chunksS.map((c) => Buffer.from(c)))) === 0 && sxCalls().length === 0,
        r.status + ' ' + JSON.stringify(body).slice(0, 160) + ' ' + JSON.stringify(miS.bias));
      await settle();
    }

    // (m3) [RELIABILITY] ElevenLabs stalls while the take is still streaming
    //      IN: the connection is open but it never reads the body. The Worker
    //      used to wait on every relayed write, so it stopped reading the
    //      client, never reached the end frame and never asked the backup: the
    //      take sat until the client's deadline and failed (2026-11-10). The
    //      client's frames must be read at the client's pace, the backup asked
    //      on time with the streamed audio, and the stalled request reset.
    reset({ mode: 'noread' });
    {
      const { ctl, resP } = openStream54();
      ctl.enqueue(streamJson(STREAM_O, { ...opts54, stt_backup: 'mistral' }));
      for (let i = 0; i < 6; i++) ctl.enqueue(streamFrame(STREAM_A, new Uint8Array(4096).fill(i + 1)));
      ctl.enqueue(streamJson(STREAM_E, { bytes: 6 * 4096, chunks: 6, rec_ms: 3000 }));
      ctl.close();
      const t0 = Date.now();
      r = await Promise.race([resP, sleep(5000).then(() => null)]);
      check('s54m3: a take whose ElevenLabs upload STALLED mid-stream is still answered (it used to hang until the client gave up)', r !== null, 'no answer after 5 s');
      if (!r) r = new Response('{}', { status: 599 });
      body = await r.json();
      const miS = (miCalls()[0] || {}).mi || {};
      const sent = Buffer.concat([...Array(6)].map((_, i) => Buffer.alloc(4096, i + 1)));
      check('s54m3: ...transcribed by the backup, on the normal schedule',
        r.status === 200 && body.stt_provider === 'mistral' && /^ElevenLabs had not answered/.test(body.stt_fallback || '') && Date.now() - t0 < 2000,
        r.status + ' ' + (Date.now() - t0) + 'ms ' + JSON.stringify(body).slice(0, 160));
      check('s54m3: ...with exactly the audio that was streamed', Buffer.compare(miS.fileBytes || Buffer.alloc(0), sent) === 0, miS.fileBytes && miS.fileBytes.length);
      check('s54m3: ...and the stalled ElevenLabs request is reset, not left open', elCalls().length === 1 && elCalls()[0].aborted === true, JSON.stringify(elCalls().map((c) => c.aborted)));
      await settle();
    }
    // (m4) the same stall with an integrity mismatch: refused, and the stalled
    //      request is reset (its body never got the closing boundary)
    reset({ mode: 'noread' });
    {
      const { ctl, resP } = openStream54();
      ctl.enqueue(streamJson(STREAM_O, { ...opts54, stt_backup: 'mistral' }));
      ctl.enqueue(streamFrame(STREAM_A, new Uint8Array(4096).fill(1)));
      ctl.enqueue(streamJson(STREAM_E, { bytes: 9999, chunks: 1 }));
      ctl.close();
      r = (await Promise.race([resP, sleep(3000).then(() => null)])) || new Response('{}', { status: 599 });
      check('s54m4: a stalled take that fails its integrity check is refused at once, nothing sent to the backup',
        r.status === 400 && miCalls().length === 0, r.status + ' mi=' + miCalls().length);
      check('s54m4: ...and the stalled ElevenLabs request is reset', elCalls().length === 1 && elCalls()[0].aborted === true, JSON.stringify(elCalls().map((c) => c.aborted)));
    }

    // (eb) [RELIABILITY] a backup that answers with NO TEXT has rescued nothing.
    //     It used to win the race: the main service was stopped and a real
    //     dictation became "No speech detected" with the recording discarded.
    reset({ mode: 'late', delayMs: 600 }, null, null, { mode: 'ok', text: '   ' });
    r = await worker.default.fetch(mkUpload54({ backup: 'mistral' }), env54, ctx);
    body = await r.json();
    check('s54eb: an EMPTY backup answer does not win: the slow main service still delivers',
      r.status === 200 && body.text === 'Late ElevenLabs text.' && !body.stt_provider && miCalls().length === 1,
      r.status + ' ' + JSON.stringify(body).slice(0, 160));
    check('s54eb: ...and ElevenLabs was not stopped', elCalls().length === 1 && !elCalls()[0].aborted, JSON.stringify(elCalls().map((c) => c.aborted)));
    reset({ mode: 'status', status: 500, body: { detail: { message: 'internal error' } } }, null, null, { mode: 'ok', text: '   ' });
    r = await worker.default.fetch(mkUpload54({ backup: 'mistral' }), env54, ctx);
    body = await r.json();
    check('s54eb: a failed main service + an EMPTY backup is ONE loud failure naming both (never an empty "success")',
      r.status === 500 && /^ElevenLabs HTTP 500/.test(body.error || '') && /Mistral fallback failed too \(it returned no text\)/.test(body.error || '') && body.text === undefined,
      r.status + ' ' + JSON.stringify(body).slice(0, 200));
    reset({ mode: 'status', status: 500, body: { detail: { message: 'internal error' } } }, null, null, { mode: 'ok', text: '   ' });
    {
      const { ctl, resP } = openStream54();
      ctl.enqueue(streamJson(STREAM_O, { ...opts54, stt_backup: 'mistral' }));
      ctl.enqueue(streamFrame(STREAM_A, new Uint8Array(4096).fill(2)));
      ctl.enqueue(streamJson(STREAM_E, { bytes: 4096, chunks: 1 }));
      ctl.close();
      r = (await Promise.race([resP, sleep(5000).then(() => null)])) || new Response('{}', { status: 599 });
      body = await r.json();
      check('s54eb: ...the same on the streamed route (a retryable failure, not an empty transcript)',
        r.status === 500 && /it returned no text/.test(body.error || ''), r.status + ' ' + JSON.stringify(body).slice(0, 200));
    }

    // (n) ElevenLabs refuses a streamed take early (401 on our master key): Soniox carries it
    reset({ mode: 'status', early: true, status: 401, body: { detail: { message: 'invalid api key' } } });
    {
      const { ctl, resP } = openStream54();
      ctl.enqueue(streamJson(STREAM_O, opts54));
      for (let i = 0; i < 4; i++) ctl.enqueue(streamFrame(STREAM_A, new Uint8Array(2048).fill(i)));
      ctl.enqueue(streamJson(STREAM_E, { bytes: 4 * 2048, chunks: 4 }));
      ctl.close();
      r = (await Promise.race([resP, sleep(5000).then(() => null)])) || new Response('{}', { status: 599 });
      body = await r.json();
      check('s54n: an early ElevenLabs refusal of a streamed take falls back to Soniox', r.status === 200 && body.stt_provider === 'soniox' && body.stt_fallback === 'ElevenLabs returned an error (HTTP 401)', r.status + ' ' + JSON.stringify(body).slice(0, 160));
      await settle();
    }

    // (w) a streamed take always has ElevenLabs as its main service
    reset({ mode: 'ok' });
    {
      const { ctl, resP } = openStream54();
      ctl.enqueue(streamJson(STREAM_O, { ...opts54, stt_primary: 'soniox', stt_backup: 'openai' }));
      ctl.enqueue(streamFrame(STREAM_A, new Uint8Array(2048).fill(1)));
      ctl.enqueue(streamJson(STREAM_E, { bytes: 2048, chunks: 1 }));
      ctl.close();
      r = (await Promise.race([resP, sleep(5000).then(() => null)])) || new Response('{}', { status: 599 });
      body = await r.json();
      check('s54w: a streamed take goes to ElevenLabs whatever the options say', r.status === 200 && body.text === 'ElevenLabs text.' && elCalls().length === 1 && sxCalls().length === 0 && oaCalls().length === 0,
        r.status + ' ' + JSON.stringify(body).slice(0, 120));
    }

    // (o) a streamed take that fails its integrity check never reaches Soniox
    reset({ mode: 'hang' });
    {
      const { ctl, resP } = openStream54();
      ctl.enqueue(streamJson(STREAM_O, opts54));
      ctl.enqueue(streamFrame(STREAM_A, new Uint8Array(3000)));
      ctl.enqueue(streamJson(STREAM_E, { bytes: 9999, chunks: 1 }));
      ctl.close();
      r = await resP;
      check('s54o: an integrity mismatch is still refused', r.status === 400, r.status);
      check('s54o: ...and nothing goes to Soniox', sxCalls().length === 0, sxCalls().length);
    }
  } finally {
    globalThis.fetch = realFetch;
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// 55. [RELIABILITY] A take the Soniox fallback transcribed (client). It is a
//     clean success (done cue, text on the clipboard) whose status says which
//     engine wrote it and why; the timing log and history record it; the take's
//     length rides the upload so the Worker can size its wait; and the device
//     treats ElevenLabs as slow afterwards (the longer deadline floor).
// ─────────────────────────────────────────────────────────────────────────────
{
  console.log('--- scenario 55: a take transcribed by the Soniox fallback (client) ---');
  let w;
  const sent = [];
  const vibes = [];
  let answer = 'soniox';
  const dom = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      w = win;
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.navigator.vibrate = (p) => { vibes.push(p); return true; };
      win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve(mockStream), addEventListener() {} };
      win.MediaRecorder = class {
        constructor() { this.state = 'inactive'; }
        static isTypeSupported() { return false; }
        start() { this.state = 'recording'; }
        stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(4096)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); }
      };
      win.fetch = (url, init) => {
        sent.push({ url: String(url), recMs: init && init.body && init.body.get ? init.body.get('rec_ms') : null });
        const soniox = answer === 'soniox';
        const bodyObj = soniox
          ? { language_code: 'en', text: 'Fallback note about hematochezia.', words: [{ text: 'Fallback', start: 0.1, end: 0.5, type: 'word' }],
              audio_duration_secs: 0.9, stt_provider: 'soniox', stt_fallback: 'ElevenLabs had not answered after 4 s' }
          : { text: 'Normal note.' };
        const timing = soniox ? 'parse;dur=1, el;dur=4100, worker;dur=5230, hedge;dur=4000, backup;dur=1130' : 'parse;dur=1, el;dur=400, worker;dur=420';
        return new Promise((r) => setTimeout(() => r({
          ok: true, status: 200, headers: { get: (h) => (String(h).toLowerCase() === 'server-timing' ? timing : null) },
          text: () => Promise.resolve(JSON.stringify(bodyObj)),
        }), 30));
      };
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ saveApiKey: true, micGranted: true }));
      win.localStorage.setItem('elevenlabs_api_key_browser_v9', 'k-55');
    },
  });
  const doc = dom.window.document;
  const take55 = async () => {
    micRms = 0.05;
    doc.getElementById('recordBtn').click();
    await sleep(160);
    doc.getElementById('recordBtn').click();
    await sleep(700);
  };
  const ring = () => { try { return JSON.parse(w.localStorage.getItem('scribe_v2_timing_v9') || '[]'); } catch (e) { return []; } };
  await sleep(150);
  const vibesBefore = vibes.length;
  await take55();
  const st = doc.getElementById('status');
  check('s55: the Soniox transcript lands on the clipboard', (w._clip || '').includes('Fallback note about hematochezia.'), JSON.stringify(w._clip));
  check('s55: the status says Soniox wrote it and why', st.textContent.includes('Transcribed by Soniox — ElevenLabs had not answered after 4 s.'), st.textContent);
  check('s55: ...as a clean success (ok, Done!)', st.className.includes('ok') && st.textContent.includes('Done!'), st.className + ' | ' + st.textContent);
  const outcome = vibes.slice(vibesBefore).filter((v) => ['[40,60,40]', '[90,90,90]', '[220,90,220]'].includes(JSON.stringify(v)));
  check('s55: exactly one outcome cue, and it is the done cue', outcome.length === 1 && JSON.stringify(outcome[0]) === '[40,60,40]', JSON.stringify(vibes.slice(vibesBefore)));
  check('s55: the take\'s length rides the upload (rec_ms)', sent.length === 1 && Number(sent[0].recMs) > 0, JSON.stringify(sent));
  const e0 = ring()[0] || {};
  check('s55: the timing log records the provider and the fallback timings',
    e0.provider === 'soniox' && e0.fallback === true && e0.primary === 'elevenlabs' && e0.hedgeMs === 4000 && e0.backupMs === 1130 && e0.elMs === 4100, JSON.stringify(e0));
  const readout = (doc.getElementById('timingReadout') || { textContent: '' }).textContent;
  check('s55: the Advanced readout says the backup (Soniox) transcribed the take', readout.includes('TRANSCRIBED BY SONIOX (the backup)') && readout.includes('1 transcribed by the backup service'), readout);
  const hist = JSON.parse(w.localStorage.getItem('scribe_v2_transcripts_v9') || '[]');
  check('s55: the saved note is tagged as transcribed by Soniox', hist[0] && hist[0].stt === 'soniox', JSON.stringify(hist[0]));
  const metaText = [...doc.querySelectorAll('#deskNotes .bnote-time')].map((m) => m.textContent).join(' | ');
  check('s55: the note card shows "via Soniox"', metaText.includes('via Soniox'), metaText);

  // The next take (ElevenLabs back to normal) gets the longer floor: the
  // fallback running is itself evidence that ElevenLabs was slow.
  answer = 'eleven';
  await take55();
  const e1 = ring()[0] || {};
  check('s55: after a Soniox take the deadline floor is the slow-service 45 s', e1.deadline >= 45000, e1.deadline);
  check('s55: an ordinary ElevenLabs take has no Soniox note and no provider tag',
    !st.textContent.includes('Soniox') && e1.provider === 'elevenlabs', st.textContent + ' / ' + e1.provider);
  dom.window.close();
}

// ─────────────────────────────────────────────────────────────────────────────
// 56. [RELIABILITY] Swapping the transcription service by hand (client). Options
//     has a main-service picker and a backup picker; a service the server has
//     no key for is greyed out and never sent; the backup can never equal the
//     main service; the choice rides every upload, persists per device, and a
//     take written by another service says so.
// ─────────────────────────────────────────────────────────────────────────────
{
  console.log('--- scenario 56: choosing the transcription service (client) ---');
  const r56 = await worker.default.fetch(new Request('https://dictation.test/'),
    { ELEVENLABS_API_KEY: 'k', APP_PASSPHRASE: 'sesame', SONIOX_API_KEY: 'sx' }); // no OPENAI_API_KEY
  const html56 = await r56.text();
  const store = {};
  const mk56 = (answer, html = html56) => {
    let w;
    const sent = [];
    const dom = new JSDOM(html, {
      runScripts: 'dangerously', url: 'https://dictation.test/',
      beforeParse(win) {
        w = win;
        win.isSecureContext = true;
        win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
        win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
        win.AudioContext = MockAudioCtx;
        win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve(mockStream), addEventListener() {} };
        win.MediaRecorder = class {
          constructor() { this.state = 'inactive'; }
          static isTypeSupported() { return false; }
          start() { this.state = 'recording'; }
          stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(4096)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); }
        };
        win.fetch = (url, init) => {
          const fd = init && init.body && init.body.get ? init.body : null;
          sent.push({ url: String(url), primary: fd ? fd.get('stt_primary') : null, backup: fd ? fd.get('stt_backup') : null });
          return new Promise((r) => setTimeout(() => r({
            ok: true, status: 200, headers: { get: () => null },
            text: () => Promise.resolve(JSON.stringify(answer())),
          }), 20));
        };
        for (const k of Object.keys(store)) win.localStorage.setItem(k, store[k]);
        if (!store.scribe_v2_settings_v9) win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ saveApiKey: true, micGranted: true }));
        win.localStorage.setItem('scribe_v2_passphrase_v9', 'sesame');
      },
    });
    return { dom, win: () => w, doc: dom.window.document, sent };
  };
  const take56 = async (d) => {
    micRms = 0.05;
    d.doc.getElementById('recordBtn').click();
    await sleep(160);
    d.doc.getElementById('recordBtn').click();
    await sleep(600);
  };
  const opt = (d, sel, v) => [...d.doc.getElementById(sel).options].find((o) => o.value === v);

  let reply = () => ({ text: 'ElevenLabs note.' });
  const A = mk56(() => reply());
  await sleep(200);
  check('s56: the backup list leads with Mistral Voxtral', A.doc.getElementById('sttBackup').options[0].value === 'mistral', A.doc.getElementById('sttBackup').options[0].value);
  check('s56: without a Mistral key the default backup falls to Soniox',
    A.doc.getElementById('sttPrimary').value === 'elevenlabs' && A.doc.getElementById('sttBackup').value === 'soniox', A.doc.getElementById('sttPrimary').value + '/' + A.doc.getElementById('sttBackup').value);
  check('s56: a service with no key on the server is greyed out and says why',
    opt(A, 'sttPrimary', 'openai').disabled && /not set up on the server/.test(opt(A, 'sttPrimary', 'openai').textContent) &&
    !opt(A, 'sttPrimary', 'soniox').disabled && opt(A, 'sttBackup', 'openai').disabled, opt(A, 'sttPrimary', 'openai').textContent);
  check('s56: Mistral Voxtral is offered as main and backup, greyed out with no MISTRAL_API_KEY',
    opt(A, 'sttPrimary', 'mistral') && opt(A, 'sttBackup', 'mistral') && opt(A, 'sttPrimary', 'mistral').disabled && opt(A, 'sttBackup', 'mistral').disabled &&
    /^Mistral Voxtral Small Transcribe 3 — not set up on the server$/.test(opt(A, 'sttPrimary', 'mistral').textContent),
    opt(A, 'sttPrimary', 'mistral') && opt(A, 'sttPrimary', 'mistral').textContent);
  check('s56: the hint names the current setup', /Now: ElevenLabs Scribe v2 Medical, backed up by Soniox/.test(A.doc.getElementById('sttHint').textContent), A.doc.getElementById('sttHint').textContent);
  await take56(A);
  check('s56: a take sends the main service and its backup', A.sent.length === 1 && A.sent[0].primary === 'elevenlabs' && A.sent[0].backup === 'soniox', JSON.stringify(A.sent));

  // Swap to Soniox: the backup moves off it (to ElevenLabs)
  const selP = A.doc.getElementById('sttPrimary');
  selP.value = 'soniox';
  selP.dispatchEvent(new (A.win().Event)('change'));
  check('s56: choosing Soniox moves the backup to ElevenLabs', A.doc.getElementById('sttBackup').value === 'elevenlabs', A.doc.getElementById('sttBackup').value);
  check('s56: ...and says so in the status', /Transcription service: Soniox \(stt-async-v6\), backed up by ElevenLabs\./.test(A.doc.getElementById('status').textContent), A.doc.getElementById('status').textContent);
  check('s56: ...and the hint says Soniox starts at the release (only ElevenLabs streams)', /only ElevenLabs uploads while you dictate/i.test(A.doc.getElementById('sttHint').textContent), A.doc.getElementById('sttHint').textContent);
  reply = () => ({ text: 'Soniox note.', words: [], stt_provider: 'soniox' });
  await take56(A);
  check('s56: the next take asks for Soniox, backed up by ElevenLabs', A.sent[1] && A.sent[1].primary === 'soniox' && A.sent[1].backup === 'elevenlabs', JSON.stringify(A.sent[1]));
  const stA = A.doc.getElementById('status');
  check('s56: a Soniox take says so, as a clean success', /Transcribed by Soniox \(stt-async-v6\)\./.test(stA.textContent) && stA.className.includes('ok') && stA.textContent.includes('Done!'), stA.className + ' | ' + stA.textContent);
  const ringA = JSON.parse(A.win().localStorage.getItem('scribe_v2_timing_v9') || '[]');
  check('s56: the timing log names the main service and why it did not stream',
    ringA[0] && ringA[0].primary === 'soniox' && ringA[0].provider === 'soniox' && ringA[0].fallback === false && /main service Soniox/.test(ringA[0].pathNote || ''), JSON.stringify(ringA[0]));
  const histA = JSON.parse(A.win().localStorage.getItem('scribe_v2_transcripts_v9') || '[]');
  check('s56: the note is tagged with the service that wrote it', histA[0] && histA[0].stt === 'soniox', JSON.stringify(histA[0]));

  // A backup answer from ElevenLabs while Soniox is the main service
  reply = () => ({ text: 'Rescued note.', stt_provider: 'elevenlabs', stt_fallback: 'Soniox had not answered after 8 s' });
  await take56(A);
  check('s56: a backup answer names the backup and why', /Transcribed by ElevenLabs — Soniox had not answered after 8 s\./.test(stA.textContent) && stA.className.includes('ok'), stA.textContent);
  const ringA2 = JSON.parse(A.win().localStorage.getItem('scribe_v2_timing_v9') || '[]');
  check('s56: ...and the timing log marks it a fallback', ringA2[0] && ringA2[0].fallback === true && ringA2[0].provider === 'elevenlabs', JSON.stringify(ringA2[0]));

  // Persisted per device; an unavailable saved choice is never sent
  Object.assign(store, { scribe_v2_settings_v9: A.win().localStorage.getItem('scribe_v2_settings_v9') });
  A.dom.window.close();
  reply = () => ({ text: 'Reloaded note.' });
  const B = mk56(() => reply());
  await sleep(200);
  check('s56: the choice survives a reload', B.doc.getElementById('sttPrimary').value === 'soniox' && B.doc.getElementById('sttBackup').value === 'elevenlabs',
    B.doc.getElementById('sttPrimary').value + '/' + B.doc.getElementById('sttBackup').value);
  B.dom.window.close();
  const saved = JSON.parse(store.scribe_v2_settings_v9);
  store.scribe_v2_settings_v9 = JSON.stringify({ ...saved, sttPrimary: 'openai', sttBackup: 'soniox' });
  const C = mk56(() => reply());
  await sleep(200);
  await take56(C);
  check('s56: a saved service with no key here is not sent (ElevenLabs is used)', C.sent[0] && C.sent[0].primary === 'elevenlabs' && C.sent[0].backup === 'soniox', JSON.stringify(C.sent));
  C.dom.window.close();

  // Mistral Voxtral on a deployment that has its key
  const htmlM = await (await worker.default.fetch(new Request('https://dictation.test/'),
    { ELEVENLABS_API_KEY: 'k', APP_PASSPHRASE: 'sesame', SONIOX_API_KEY: 'sx', MISTRAL_API_KEY: 'mi' })).text();
  store.scribe_v2_settings_v9 = JSON.stringify({ saveApiKey: true, micGranted: true });
  reply = () => ({ text: 'ElevenLabs note.' });
  const D = mk56(() => reply(), htmlM);
  await sleep(200);
  check('s56m: with its key, Mistral can be chosen', !opt(D, 'sttPrimary', 'mistral').disabled && !opt(D, 'sttBackup', 'mistral').disabled &&
    opt(D, 'sttBackup', 'mistral').textContent === 'Mistral Voxtral', opt(D, 'sttBackup', 'mistral').textContent);
  check('s56m: with its key, Mistral is the default backup behind ElevenLabs',
    D.doc.getElementById('sttPrimary').value === 'elevenlabs' && D.doc.getElementById('sttBackup').value === 'mistral' &&
    /Now: ElevenLabs Scribe v2 Medical, backed up by Mistral\./.test(D.doc.getElementById('sttHint').textContent),
    D.doc.getElementById('sttBackup').value + ' | ' + D.doc.getElementById('sttHint').textContent);
  await take56(D);
  check('s56m: ...and a take sends it', D.sent[0] && D.sent[0].primary === 'elevenlabs' && D.sent[0].backup === 'mistral', JSON.stringify(D.sent));
  const selD = D.doc.getElementById('sttPrimary');
  selD.value = 'mistral';
  selD.dispatchEvent(new (D.win().Event)('change'));
  check('s56m: choosing Mistral as the main service moves the backup off it (to ElevenLabs) and says so',
    D.doc.getElementById('sttBackup').value === 'elevenlabs' &&
    /Transcription service: Mistral Voxtral Small Transcribe 3, backed up by ElevenLabs\./.test(D.doc.getElementById('status').textContent), D.doc.getElementById('status').textContent);
  check('s56m: the hint says Mistral gets the first 100 keyterms and returns text only',
    /Mistral gets your keyterms \(the first 100/.test(D.doc.getElementById('sttHint').textContent) && /no speaker filter and no incomplete-transcript check/.test(D.doc.getElementById('sttHint').textContent),
    D.doc.getElementById('sttHint').textContent);
  reply = () => ({ text: 'Voxtral note.', words: [], stt_provider: 'mistral' });
  await take56(D);
  check('s56m: the take asks for Mistral, backed up by ElevenLabs', D.sent[1] && D.sent[1].primary === 'mistral' && D.sent[1].backup === 'elevenlabs', JSON.stringify(D.sent));
  const stD = D.doc.getElementById('status');
  check('s56m: a Mistral take says so, as a clean success', /Transcribed by Mistral Voxtral Small Transcribe 3\./.test(stD.textContent) && stD.className.includes('ok') && stD.textContent.includes('Done!'),
    stD.className + ' | ' + stD.textContent);
  const histD = JSON.parse(D.win().localStorage.getItem('scribe_v2_transcripts_v9') || '[]');
  check('s56m: the note is tagged mistral', histD[0] && histD[0].stt === 'mistral', JSON.stringify(histD[0]));
  const ringD = JSON.parse(D.win().localStorage.getItem('scribe_v2_timing_v9') || '[]');
  check('s56m: the timing log names Mistral', ringD[0] && ringD[0].primary === 'mistral' && ringD[0].provider === 'mistral' && ringD[0].fallback === false, JSON.stringify(ringD[0]));
  Object.assign(store, { scribe_v2_settings_v9: D.win().localStorage.getItem('scribe_v2_settings_v9') });
  D.dom.window.close();
  const E = mk56(() => reply(), htmlM);
  await sleep(200);
  check('s56m: the Mistral choice survives a reload', E.doc.getElementById('sttPrimary').value === 'mistral', E.doc.getElementById('sttPrimary').value);
  E.dom.window.close();

  // A device that saved Soniox as the backup when it was the default moves to
  // Mistral; one where it was picked by hand keeps it
  store.scribe_v2_settings_v9 = JSON.stringify({ saveApiKey: true, micGranted: true, sttPrimary: 'elevenlabs', sttBackup: 'soniox' });
  const F = mk56(() => reply(), htmlM);
  await sleep(200);
  check('s56b: a saved Soniox backup nobody picked (the old default) becomes Mistral', F.doc.getElementById('sttBackup').value === 'mistral', F.doc.getElementById('sttBackup').value);
  const selF = F.doc.getElementById('sttBackup');
  selF.value = 'soniox';
  selF.dispatchEvent(new (F.win().Event)('change'));
  await sleep(400); // saveSettings is debounced (250 ms)
  const savedF = JSON.parse(F.win().localStorage.getItem('scribe_v2_settings_v9') || '{}');
  check('s56b: picking Soniox by hand is remembered as a choice', savedF.sttBackup === 'soniox' && savedF.sttBackupSet === true, JSON.stringify({ b: savedF.sttBackup, set: savedF.sttBackupSet }));
  Object.assign(store, { scribe_v2_settings_v9: F.win().localStorage.getItem('scribe_v2_settings_v9') });
  F.dom.window.close();
  const G = mk56(() => reply(), htmlM);
  await sleep(200);
  check('s56b: ...and a hand-picked Soniox backup survives a reload', G.doc.getElementById('sttBackup').value === 'soniox', G.doc.getElementById('sttBackup').value);
  G.dom.window.close();
  store.scribe_v2_settings_v9 = JSON.stringify({ saveApiKey: true, micGranted: true, sttPrimary: 'mistral', sttBackup: 'soniox' });
  const H = mk56(() => reply(), htmlM);
  await sleep(200);
  check('s56b: behind a Mistral main service a saved Soniox backup is left alone', H.doc.getElementById('sttPrimary').value === 'mistral' && H.doc.getElementById('sttBackup').value === 'soniox',
    H.doc.getElementById('sttPrimary').value + '/' + H.doc.getElementById('sttBackup').value);
  H.dom.window.close();
}

// ─────────────────────────────────────────────────────────────────────────────
// 57. [RELIABILITY] Every take ENDS with one loud outcome. The finalize chain
//     is a long run of awaits that the recorder's onstop calls bare, so one
//     exception anywhere in it used to end the take with NO outcome: no
//     sentinel, no fail beep, no timing row, a status frozen on the last
//     "Transcribing…" line — and finishing stuck true, so every later press
//     queued behind it in silence until a reload. Now the safety net makes it
//     the loud failure it is, keeps the recording for a retry, and frees the
//     app for the next take.
// ─────────────────────────────────────────────────────────────────────────────
{
  console.log('--- scenario 57: a crash in the finalize chain still ends the take loudly ---');
  let throwOnce = false;
  let posts57 = 0;
  const dom57 = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      // The crash: the preview URL, built in the middle of the finalize chain.
      win.URL.createObjectURL = () => { if (throwOnce) { throwOnce = false; throw new Error('simulated finalize crash'); } return 'blob:mock'; };
      win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve(mockStream), addEventListener() {} };
      win.MediaRecorder = class {
        constructor() { this.state = 'inactive'; }
        static isTypeSupported() { return false; }
        start() { this.state = 'recording'; }
        stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(4096)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); }
      };
      win.fetch = () => { posts57++; return new Promise((r) => setTimeout(() => r({
        ok: true, status: 200, headers: { get: () => null },
        text: () => Promise.resolve(JSON.stringify({ text: 'Rescued note.' })),
      }), 20)); };
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ saveApiKey: true, micGranted: true }));
      win.localStorage.setItem('elevenlabs_api_key_browser_v9', 'k-57');
    },
  });
  const win57 = dom57.window;
  const doc57 = win57.document;
  const st57 = () => doc57.getElementById('status');
  await sleep(150);
  micRms = 0.05;
  throwOnce = true;
  doc57.getElementById('recordBtn').click();
  await sleep(140);
  doc57.getElementById('recordBtn').click();
  await sleep(600);
  check('s57: the crashed take still ENDS loud: the sentinel is on the clipboard', win57._clip === '##DICTATION_FAILED##', JSON.stringify(win57._clip));
  check('s57: ...the status is a red failure that names the internal error', st57().className.includes('err') && /Dictation FAILED/.test(st57().textContent) && /internal error/.test(st57().textContent),
    st57().className + ' | ' + st57().textContent);
  check('s57: ...it says the RECORDING was kept, and offers the retry', /RECORDING was saved/.test(st57().textContent) && doc57.getElementById('journalRecover').style.display !== 'none',
    doc57.getElementById('journalRecover').style.display);
  check('s57: ...nothing was uploaded by the crashed take', posts57 === 0, posts57);
  let ring57 = [];
  try { ring57 = JSON.parse(win57.localStorage.getItem('scribe_v2_timing_v9') || '[]'); } catch (e) {}
  check('s57: ...and the timing log has a row for it (errKind internal)', ring57.length === 1 && ring57[0].errKind === 'internal', JSON.stringify(ring57[0] || null).slice(0, 160));
  doc57.getElementById('journalRecoverBtn').click();
  await sleep(400);
  check('s57: the retry delivers the note the crash would have lost', (win57._clip || '').includes('Rescued note.') && posts57 === 1, JSON.stringify(win57._clip) + ' posts=' + posts57);
  doc57.getElementById('recordBtn').click();
  await sleep(140);
  doc57.getElementById('recordBtn').click();
  await sleep(500);
  check('s57: the app is free afterwards: the next take records and delivers normally', posts57 === 2 && st57().className.includes('ok') && /Done!/.test(st57().textContent),
    'posts=' + posts57 + ' ' + st57().className + ' | ' + st57().textContent);
  dom57.window.close();
}

// ─────────────────────────────────────────────────────────────────────────────
// 58. [RELIABILITY] EVERY failed take keeps its recording — not just the last.
//     There used to be ONE saved-recording slot: a second failed take replaced
//     the first one's recording, and a reload deleted every saved recording but
//     the newest. On 2026-11-10 ElevenLabs stalled, each failed take said "Your
//     RECORDING was saved", the clinician (in Cerner, seeing only a FAILED
//     flash) redictated, and every recording but the last was destroyed. Now
//     each one waits its turn in the banner, survives a reload, and is retried
//     or discarded on its own.
// ─────────────────────────────────────────────────────────────────────────────
{
  console.log('--- scenario 58: every failed take keeps its recording ---');
  const idb58 = new IDBFactory();
  let reply58 = { status: 500, body: { error: 'ElevenLabs HTTP 500: overloaded' } };
  let chunk58 = 2048;
  const uploads58 = [];
  const mk58 = () => {
    let win58;
    const d = new JSDOM(html, {
      runScripts: 'dangerously', url: 'https://dictation.test/',
      beforeParse(win) {
        win58 = win;
        win.isSecureContext = true;
        win.AudioContext = MockAudioCtx;
        win.WebSocket = MockWS;
        win.indexedDB = idb58;
        win.URL.createObjectURL = () => 'blob:mock';
        win.URL.revokeObjectURL = () => {};
        Object.defineProperty(win.navigator, 'clipboard', {
          value: { writeText: (t) => { win._clip = t; return Promise.resolve(); } }, configurable: true,
        });
        win.MediaRecorder = class {
          constructor() { this.state = 'inactive'; this._iv = null; }
          static isTypeSupported() { return false; }
          _emit() { if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(chunk58)], { type: 'audio/webm' }) }); }
          start() { this.state = 'recording'; this._iv = win.setInterval(() => this._emit(), 40); }
          stop() {
            if (this.state === 'inactive') return;
            this.state = 'inactive';
            if (this._iv) { win.clearInterval(this._iv); this._iv = null; }
            this._emit();
            if (this.onstop) this.onstop();
          }
        };
        win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve(mockStream), addEventListener() {} };
        win.fetch = (url, opts) => {
          const f = opts && opts.body && opts.body.get ? opts.body.get('file') : null;
          uploads58.push(f ? f.size : -1);
          const m = reply58;
          return new Promise((resolve) => setTimeout(() => resolve({
            ok: m.status >= 200 && m.status < 300, status: m.status, headers: { get: () => null },
            text: () => Promise.resolve(JSON.stringify(m.body)),
          }), 20));
        };
        win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ saveApiKey: true, micGranted: true }));
        win.localStorage.setItem('elevenlabs_api_key_browser_v9', 'k-58');
        win.addEventListener('error', (e) => { console.log('PAGE ERROR (58):', e.message); failures++; });
      },
    });
    return { dom: d, win: () => win58, doc: d.window.document };
  };
  const take58 = async (d) => {
    micRms = 0.05;
    d.doc.getElementById('recordBtn').click();
    await sleep(220);
    d.doc.getElementById('recordBtn').click();
    await sleep(700);
  };
  const msg58 = (d) => d.doc.getElementById('journalRecoverMsg').textContent;
  const shown58 = (d) => d.doc.getElementById('journalRecover').style.display !== 'none';

  // Two takes in a row fail (the service is down), as on 2026-11-10.
  const A = mk58();
  await sleep(250);
  chunk58 = 2048;
  await take58(A);
  const size1 = uploads58[uploads58.length - 1];
  check('s58: the first failed take is loud and keeps its recording', A.win()._clip === '##DICTATION_FAILED##' && shown58(A) && !/more saved recording/.test(msg58(A)), msg58(A));
  chunk58 = 3001;
  await take58(A);
  const size2 = uploads58[uploads58.length - 1];
  check('s58: the two takes uploaded different recordings', size1 > 1024 && size2 > 1024 && size1 !== size2, size1 + ' / ' + size2);
  check('s58: after a SECOND failure the first recording is still there ("1 more saved recording")',
    shown58(A) && /1 more saved recording/.test(msg58(A)), msg58(A));
  A.dom.window.close();

  // Relaunch: BOTH recordings come back (the old boot kept only the newest).
  const B = mk58();
  await sleep(600);
  check('s58: after a relaunch both saved recordings are offered', shown58(B) && /1 more saved recording/.test(msg58(B)), msg58(B));
  reply58 = { status: 200, body: { text: 'Second note.' } };
  B.doc.getElementById('journalRecoverBtn').click();
  await sleep(500);
  check('s58: the first retry delivers the NEWEST take (its own recording)', (B.win()._clip || '').includes('Second note.') && uploads58[uploads58.length - 1] === size2,
    JSON.stringify(B.win()._clip) + ' uploaded ' + uploads58[uploads58.length - 1]);
  check('s58: ...and the banner moves on to the older one, not away', shown58(B) && !/more saved recording/.test(msg58(B)), msg58(B));
  reply58 = { status: 200, body: { text: 'First note.' } };
  B.doc.getElementById('journalRecoverBtn').click();
  await sleep(500);
  check('s58: the second retry delivers the FIRST take — nothing was lost', (B.win()._clip || '').includes('First note.') && uploads58[uploads58.length - 1] === size1,
    JSON.stringify(B.win()._clip) + ' uploaded ' + uploads58[uploads58.length - 1]);
  check('s58: with both delivered the banner is gone', !shown58(B), msg58(B));
  B.dom.window.close();

  // Another relaunch: nothing left over (both records were cleared).
  const C = mk58();
  await sleep(600);
  check('s58: a relaunch after both retries offers nothing', !shown58(C), msg58(C));

  // Discard takes only the recording on the banner.
  reply58 = { status: 500, body: { error: 'ElevenLabs HTTP 500: overloaded' } };
  chunk58 = 2048; await take58(C);
  chunk58 = 3001; await take58(C);
  C.doc.getElementById('journalDiscardBtn').click();
  await sleep(200);
  check('s58: Discard drops only the recording on the banner; the other one stays offered', shown58(C) && !/more saved recording/.test(msg58(C)), msg58(C));
  C.doc.getElementById('journalDiscardBtn').click();
  await sleep(200);
  check('s58: ...and the second Discard empties it', !shown58(C), msg58(C));
  C.dom.window.close();
}

// ─────────────────────────────────────────────────────────────────────────────
// 61. [RELIABILITY] A long take must never die on a dead connection (2026-11-22).
//     A long dictation on a work remote desktop never reached the server — not
//     the warm-up its start sends, not its upload — so the app waited out its
//     whole deadline, failed, and the saved recording died with the desktop.
//     Covered: (a) a recording that cannot reach the server says so while it
//     is spoken (status + OFFLINE in the title, which the AutoHotkey bar
//     reads); (b) its upload, sent into the dead connection, goes up AGAIN
//     once the server answers and is delivered like any take; (c) an upload
//     stuck on a healthy path gets a second one beside it at its fair time,
//     not before; (d) every upload failing with the server unreachable fails
//     loud BEFORE the deadline, says the recording will transcribe itself
//     ("will retry" in the title), and after a relaunch it does — into a NOTE,
//     never the clipboard, with a warn cue and "Recovered" in the title; (e) a
//     failed take reports itself to the cloud log in shared mode (timings
//     only, never text), and (f) a report from Diagnostics carries the newest
//     takes' timing rows.
// ─────────────────────────────────────────────────────────────────────────────
{
  console.log('--- scenario 61: long takes survive a dead connection ---');
  const resShared61 = await worker.default.fetch(new Request('https://dictation.test/'), { ELEVENLABS_API_KEY: 'srv-key', APP_PASSPHRASE: 'sesame' });
  const htmlShared61 = await resShared61.text();
  const mk61 = (o) => {
    o = o || {};
    const st = { ping: 'up', posts: [], pings: 0, reports: [], uploads: o.uploads || [], skewMs: 0, vibes: [] };
    const dom = new JSDOM(o.shared ? htmlShared61 : html, {
      runScripts: 'dangerously', url: 'https://dictation.test/',
      beforeParse(win) {
        win.isSecureContext = true;
        Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true });
        if (o.idb) win.indexedDB = o.idb;
        win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
        const realNow = Date.now.bind(Date);
        win.Date.now = () => realNow() + st.skewMs; // a take "lasts" as long as the test says
        const t0 = realNow();
        win.AudioContext = class extends MockAudioCtx {
          constructor() { super(); Object.defineProperty(this, 'currentTime', { get: () => (realNow() + st.skewMs - t0) / 1000, configurable: true }); }
        };
        win.WebSocket = MockWS;
        win.navigator.vibrate = (p) => { st.vibes.push(JSON.stringify(p)); return true; };
        Object.defineProperty(win.navigator, 'clipboard', { value: { writeText: (t) => { win._clip = t; return Promise.resolve(); } }, configurable: true });
        win.navigator.mediaDevices = { getUserMedia: () => { micTrack.readyState = 'live'; micTrack.muted = false; return Promise.resolve(mockStream); }, addEventListener() {} };
        // start(1000)-alike: chunks land during the take (and in the journal).
        win.MediaRecorder = class {
          constructor() { this.state = 'inactive'; this._iv = null; }
          static isTypeSupported() { return false; }
          _emit() { if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(4096)], { type: 'audio/webm' }) }); }
          start() { this.state = 'recording'; this._iv = win.setInterval(() => this._emit(), 200); }
          stop() {
            if (this.state === 'inactive') return;
            this.state = 'inactive';
            if (this._iv) { win.clearInterval(this._iv); this._iv = null; }
            this._emit();
            if (this.onstop) this.onstop();
          }
        };
        win.fetch = (url, opts) => {
          const u = String(url);
          if (u.includes('/api/ping')) {
            st.pings++;
            if (st.ping === 'down') return Promise.reject(new TypeError('Failed to fetch'));
            return Promise.resolve({ ok: true, status: 204, headers: { get: () => null }, text: () => Promise.resolve('') });
          }
          if (u.includes('/api/report')) {
            st.reports.push({ url: u, opts: opts || {}, body: JSON.parse(String((opts && opts.body) || '{}')) });
            return Promise.resolve({ ok: true, status: 200, headers: { get: () => null }, text: () => Promise.resolve('{"ok":true,"id":"x"}') });
          }
          st.posts.push({ url: u, at: realNow() });
          const next = st.uploads.shift() || { kind: 'hang' };
          if (next.kind === 'reject') return Promise.reject(new TypeError('Failed to fetch'));
          return new Promise((resolve, reject) => {
            if (opts && opts.signal) opts.signal.addEventListener('abort', () => { const e = new Error('aborted'); e.name = 'AbortError'; reject(e); });
            if (next.kind === 'hang') return; // only OUR abort ends it
            setTimeout(() => resolve({ ok: next.status >= 200 && next.status < 300, status: next.status, headers: { get: () => null },
              text: () => Promise.resolve(JSON.stringify(next.body)) }), next.delayMs || 10);
          });
        };
        win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ saveApiKey: true, micGranted: true }));
        if (o.shared) win.localStorage.setItem('scribe_v2_passphrase_v9', 'sesame');
        else win.localStorage.setItem('elevenlabs_api_key_browser_v9', 'k-61');
        win.addEventListener('error', (e) => { console.log('PAGE ERROR (61):', e.message); failures++; });
      },
    });
    return { dom, st, win: dom.window, doc: dom.window.document };
  };
  const status61 = (D) => D.doc.getElementById('status').textContent.trim();
  const cls61 = (D) => D.doc.getElementById('status').className;
  const ring61 = (D) => { try { return JSON.parse(D.win.localStorage.getItem('scribe_v2_timing_v9') || '[]'); } catch (e) { return []; } };
  const warnBeeps61 = (D) => D.st.vibes.filter((v) => v === '[90,90,90]').length;
  micRms = 0.05;

  // --- 61a/b: dictating into a dead connection -------------------------------
  {
    const A = mk61({ uploads: [{ kind: 'hang' }, { kind: 'ok', status: 200, body: { text: 'Back online note.' } }] });
    await sleep(250);
    A.st.ping = 'down';
    A.doc.getElementById('recordBtn').click();
    await sleep(5000);
    check('s61a: one failed check is not yet an outage (a busy link can miss one)', !/can't reach the server/.test(status61(A)) && !A.doc.title.includes('OFFLINE'), status61(A));
    await sleep(4000); // checks at 4 s and 8 s: two in a row
    check('s61a: a recording that cannot reach the server SAYS so while it is spoken',
      /can't reach the server/.test(status61(A)) && /Keep going/.test(status61(A)), status61(A));
    check('s61a: ...and OFFLINE is in the title (the AutoHotkey bar reads it)', A.doc.title.includes('OFFLINE') && A.doc.title.includes('REC'), A.doc.title);
    check('s61a: it is a cue, never a stop: still recording', A.doc.getElementById('recordBtn').textContent.includes('Stop'));
    A.doc.getElementById('recordBtn').click(); // the first upload goes into the dead connection and hangs
    await sleep(2500);
    check('s61b: while it waits it says the server cannot be reached and the recording is kept',
      /can't reach the server/.test(status61(A)) && /recording is kept/.test(status61(A)), status61(A));
    check('s61b: ...with OFFLINE in the working title', A.doc.title.includes('OFFLINE') && A.doc.title.includes('Working'), A.doc.title);
    check('s61b: one upload so far', A.st.posts.length === 1, A.st.posts.length);
    A.st.ping = 'up'; // the connection comes back
    await sleep(4000);
    check('s61b: once the server answers, OFFLINE leaves the title', !A.doc.title.includes('OFFLINE'), A.doc.title);
    check('s61b: ...but an upload still in flight gets no copy before its fair time', A.st.posts.length === 1, A.st.posts.length);
    await sleep(11500);
    check('s61b: past its fair time, with the server answering, the SAME recording goes up again', A.st.posts.length === 2, A.st.posts.length);
    check('s61b: ...and is delivered like any take (clipboard, Done!)',
      (A.win._clip || '').includes('Back online note.') && /Done!/.test(status61(A)) && cls61(A).includes('ok'), status61(A));
    check('s61b: OFFLINE is gone from the title', !A.doc.title.includes('OFFLINE'), A.doc.title);
    const e = ring61(A)[0] || {};
    check('s61b: the timing log: uploaded twice, server unreachable during the take, not a failure',
      e.attempts === 2 && e.reach === 'down' && !e.errKind, JSON.stringify(e).slice(0, 200));
    A.win.close();
  }

  // --- 61c: an upload stuck on a healthy path ---------------------------------
  {
    const C = mk61({ uploads: [{ kind: 'hang' }, { kind: 'ok', status: 200, body: { text: 'Hedged long note.' } }] });
    await sleep(250);
    C.doc.getElementById('recordBtn').click();
    await sleep(300);
    C.st.skewMs = 60000; // the take "lasted" a minute: a long deadline, and ~16 s of fair time for its upload
    await sleep(200);
    C.doc.getElementById('recordBtn').click();
    await sleep(13500);
    check('s61c: fast, healthy server checks alone do not double an upload before its fair time', C.st.posts.length === 1, C.st.posts.length);
    await sleep(5500);
    check('s61c: an upload still unanswered past its fair time gets a second one beside it', C.st.posts.length === 2, C.st.posts.length);
    check('s61c: ...and the take is delivered', (C.win._clip || '').includes('Hedged long note.') && /Done!/.test(status61(C)), status61(C));
    const e = ring61(C)[0] || {};
    check('s61c: the timing log says it went up twice, the server always reachable', e.attempts === 2 && !e.reach, JSON.stringify(e).slice(0, 200));
    C.win.close();
  }

  // --- 61d: every upload failing, the server unreachable: loud early, then rescued after a relaunch ---
  {
    const idb61 = new IDBFactory();
    const D = mk61({ idb: idb61, uploads: [{ kind: 'reject' }, { kind: 'reject' }, { kind: 'reject' }] });
    await sleep(300);
    D.doc.getElementById('recordBtn').click();
    await sleep(500);
    D.st.skewMs = 120000; // a two-minute dictation: its deadline is well past a minute
    D.st.ping = 'down';
    await sleep(200);
    D.doc.getElementById('recordBtn').click(); // the upload fails at once, and the server stays unreachable
    await sleep(26000);
    const eD = ring61(D)[0] || {};
    check('s61d: with every upload failed and the server unreachable it fails LOUD, well before its deadline',
      D.win._clip === '##DICTATION_FAILED##' && cls61(D).includes('err') && eD.errKind === 'network' && eD.deadline > 40000,
      status61(D) + ' / ' + JSON.stringify(eD).slice(0, 160));
    check('s61d: ...with the fail beep', D.st.vibes.includes('[220,90,220]'), D.st.vibes.join(' '));
    check('s61d: the status says the recording will be transcribed into the notes by itself',
      /RECORDING was saved/.test(status61(D)) && /by itself/.test(status61(D)) && /Do NOT redictate/.test(status61(D)), status61(D));
    check('s61d: "will retry" is in the title (the AutoHotkey bar says FAILED — WILL RETRY)', D.doc.title.includes('will retry'), D.doc.title);
    check('s61d: the banner says so too', /by itself/.test(D.doc.getElementById('journalRecoverMsg').textContent), D.doc.getElementById('journalRecoverMsg').textContent);
    check('s61d: the timing log says the server was unreachable', eD.reach === 'down', JSON.stringify(eD).slice(0, 160));
    D.win.close(); // the page is reloaded (or the desktop restarted) before the server is back

    const E = mk61({ idb: idb61, uploads: [{ kind: 'ok', status: 200, body: { text: 'Recovered long note.' } }] });
    await sleep(700);
    check('s61d: after a relaunch it is offered as a failed upload that will transcribe itself',
      E.doc.getElementById('journalRecover').style.display !== 'none' && /upload FAILED/.test(E.doc.getElementById('journalRecoverMsg').textContent) &&
      /by itself/.test(E.doc.getElementById('journalRecoverMsg').textContent), E.doc.getElementById('journalRecoverMsg').textContent);
    const warnsAtBoot = warnBeeps61(E);
    check('s61d: nothing is uploaded before the first background try', E.st.posts.length === 0, E.st.posts.length);
    await sleep(16000); // the first background try comes 15 s later, and the server answers
    const newest = E.doc.querySelector('#deskNotes .bnote-text');
    check('s61d: the recording became the newest NOTE', !!newest && newest.textContent.includes('Recovered long note.'), newest && newest.textContent);
    check('s61d: ...NOT the clipboard (by then the clinician may be in another chart)', !(E.win._clip || '').includes('Recovered long note.'), JSON.stringify(E.win._clip));
    check('s61d: a warn cue says where it is', cls61(E).includes('warn') && /Recovered your/.test(status61(E)) && /newest note/.test(status61(E)) &&
      warnBeeps61(E) === warnsAtBoot + 1, status61(E));
    check('s61d: "Recovered" is in the title (the AutoHotkey bar shows it over Cerner)', E.doc.title.includes('Recovered'), E.doc.title);
    check('s61d: the banner is gone, after exactly one upload', E.doc.getElementById('journalRecover').style.display === 'none' && E.st.posts.length === 1, E.st.posts.length);
    // Append mode must not add the next take onto the rescued note: that would
    // put its (maybe another patient's) words on the clipboard with the new take.
    E.doc.getElementById('appendMode').click();
    check('s61g: append mode on, but the chip does not offer the rescued note', E.doc.getElementById('appendMode').checked &&
      !/adds to the newest/.test(E.doc.getElementById('appendChip') ? E.doc.getElementById('appendChip').textContent : ''),
      E.doc.getElementById('appendChip') && E.doc.getElementById('appendChip').textContent);
    E.st.uploads.push({ kind: 'ok', status: 200, body: { text: 'Next patient.' } });
    E.doc.getElementById('recordBtn').click();
    await sleep(1300);
    E.doc.getElementById('recordBtn').click();
    await sleep(500);
    check('s61g: the next take is its OWN note, and only its words are on the clipboard',
      (E.win._clip || '') === 'Next patient. ' && E.doc.querySelector('#deskNotes .bnote-text').textContent.trim() === 'Next patient.',
      JSON.stringify(E.win._clip));
    const texts = [...E.doc.querySelectorAll('#deskNotes .bnote-text')].map((n) => n.textContent.trim());
    check('s61g: the rescued note is left as it was', texts.includes('Recovered long note.'), texts.join(' | '));
    E.win.close();
    const F = mk61({ idb: idb61 });
    await sleep(700);
    check('s61d: a later relaunch offers nothing: the saved audio was deleted', F.doc.getElementById('journalRecover').style.display === 'none');
    F.win.close();
  }

  // --- 61h/i: a rescue that gives up says so; it never hides a newer failure ---
  {
    // H: a long take the service failed (5xx, waitable) -> "will retry"; the
    //    rescue's answer has no words -> it says it could not, loud.
    // I: the same, then a NEWER short take fails; the rescue lands -> the newer
    //    failure stays on screen (red, FAILED title), the recovery is added.
    const H = mk61({ uploads: [{ kind: 'ok', status: 500, body: { error: 'both services down' } }, { kind: 'ok', status: 200, body: { text: '' } }] });
    const I = mk61({ uploads: [{ kind: 'ok', status: 500, body: { error: 'both services down' } }, { kind: 'ok', status: 500, body: { error: 'still down' } },
      { kind: 'ok', status: 200, body: { text: 'Rescued after a newer failure.' } }] });
    await sleep(300);
    for (const X of [H, I]) X.doc.getElementById('recordBtn').click();
    await sleep(400);
    for (const X of [H, I]) X.st.skewMs = 30000; // half-minute dictations
    await sleep(200);
    for (const X of [H, I]) X.doc.getElementById('recordBtn').click();
    await sleep(800);
    check('s61h: a long take the service failed says it will be transcribed by itself', /by itself/.test(status61(H)) && H.doc.title.includes('will retry'), status61(H) + ' / ' + H.doc.title);
    I.doc.getElementById('recordBtn').click(); // the clock offset is constant, so this take is ~1.3 s
    await sleep(1300);
    I.doc.getElementById('recordBtn').click();
    await sleep(700);
    check('s61i: a newer, short take fails loud (no "by itself")', cls61(I).includes('err') && !/by itself/.test(status61(I)) && I.doc.title.includes('FAILED'), status61(I));
    const warnsI = warnBeeps61(I);
    await sleep(15500); // the background tries
    check('s61h: a rescue that cannot get words out of it SAYS so, loud', cls61(H).includes('err') && /could NOT be transcribed by itself/.test(status61(H)) && /no words/.test(status61(H)),
      status61(H));
    check('s61h: ...with "not recovered" in the title (the AutoHotkey bar turns red)', H.doc.title.includes('not recovered'), H.doc.title);
    check('s61h: ...the recording stays on the banner for a hand Retry', H.doc.getElementById('journalRecover').style.display !== 'none' &&
      /Retry the upload instead/.test(H.doc.getElementById('journalRecoverMsg').textContent), H.doc.getElementById('journalRecoverMsg').textContent);
    check('s61h: ...and no note was made', !H.doc.querySelector('#deskNotes .bnote-text') || !/Rescued/.test(H.doc.querySelector('#deskNotes').textContent));
    const newestI = I.doc.querySelector('#deskNotes .bnote-text');
    check('s61i: the rescue still lands its note', !!newestI && newestI.textContent.includes('Rescued after a newer failure.'), newestI && newestI.textContent);
    check('s61i: ...but the newer failure stays on screen: red, with the recovery added', cls61(I).includes('err') && /still down/.test(status61(I)) && /Also: ↺ Recovered/.test(status61(I)),
      status61(I));
    check('s61i: ...and FAILED stays in the title (the AutoHotkey bar keeps the newer failure)', I.doc.title.includes('FAILED') && !I.doc.title.includes('Recovered'), I.doc.title);
    check('s61i: the recovery still has its warn cue', warnBeeps61(I) === warnsI + 1, warnBeeps61(I) + ' vs ' + warnsI);
    check('s61i: the clipboard keeps the sentinel, not the rescued words', I.win._clip === '##DICTATION_FAILED##', JSON.stringify(I.win._clip));
    H.win.close();
    I.win.close();
  }

  // --- 61e/f: the cloud log, in shared mode ----------------------------------
  {
    const G = mk61({ shared: true, uploads: [{ kind: 'ok', status: 500, body: { error: 'service exploded' } }] });
    await sleep(300);
    G.doc.getElementById('recordBtn').click();
    await sleep(1300);
    G.doc.getElementById('recordBtn').click();
    await sleep(3200);
    const rep = G.st.reports[0];
    check('s61e: a failed take reports itself to the cloud log',
      !!rep && rep.body.kind === 'auto' && /FAILED/.test(rep.body.details) && /http-500/.test(rep.body.details), rep && JSON.stringify(rep.body).slice(0, 220));
    check('s61e: ...with its timing row, and the access code in a header (never the URL)',
      !!rep && rep.body.timing && rep.body.timing.errKind === 'http-500' && rep.opts.headers['x-app-auth'] === 'sesame' && !rep.url.includes('sesame'),
      rep && JSON.stringify(rep.body.timing));
    check('s61e: ...and never the note or any text', !!rep && !rep.body.noteText && !rep.body.expected, rep && JSON.stringify(rep.body).slice(0, 220));
    check('s61e: exactly one report for one failed take', G.st.reports.length === 1, G.st.reports.length);
    G.doc.getElementById('reportProblemBtn').click();
    G.doc.getElementById('reportDetails').value = 'long dictation failed';
    G.doc.getElementById('reportSendBtn').click();
    await sleep(150);
    const rep2 = G.st.reports[1];
    check('s61f: a report from Diagnostics carries the newest takes\' timing rows',
      !!rep2 && Array.isArray(rep2.body.timing) && rep2.body.timing[0] && rep2.body.timing[0].errKind === 'http-500' && rep2.body.kind === 'problem',
      rep2 && JSON.stringify(rep2.body.timing).slice(0, 200));
    G.win.close();
  }
}

// ===== Scenario 59: report a mistake (cloud log, 2026-11-21) =====
// A missed word or other problem goes to /api/report -> D1 (eleven-reports).
// Server: shared mode only, the access code gates every verb, nothing is
// written without it, empty / oversized reports are refused, the list is
// newest first, delete works, and a deploy without the D1 binding says so.
// Client: the note's Report opens the box with the note, an empty report is
// refused locally, a missed word is added to the vocabulary before the upload,
// the POST carries the access code + the note + which service wrote it, a
// failed send keeps the text and says so, a report never touches the take's
// status line, history rows open it too, the sent list loads, and a BYO-key
// device is told reports need the shared access code.
console.log('--- scenario 59: report a mistake ---');
{
  const mkD1 = () => {
    const db = { rows: [], calls: [] };
    db.prepare = (sql) => {
      const st = { sql, args: [] };
      st.bind = (...a) => { st.args = a; return st; };
      st.run = async () => {
        db.calls.push(sql);
        if (/^INSERT INTO reports/.test(sql)) {
          const [id, created_at, kind, details, expected, note_text, note_created_at, service, device, user_agent, timing] = st.args;
          db.rows.push({ id, created_at, kind, details, expected, note_text, note_created_at, service, device, user_agent, timing });
        } else if (/^DELETE FROM reports WHERE id/.test(sql)) {
          db.rows = db.rows.filter((r) => r.id !== st.args[0]);
        } else if (/^DELETE FROM reports WHERE created_at/.test(sql)) {
          db.rows = db.rows.filter((r) => r.created_at >= st.args[0]);
        }
        return { success: true };
      };
      st.all = async () => ({ results: [...db.rows].sort((a, b) => b.created_at - a.created_at).slice(0, st.args[0] || 200) });
      return st;
    };
    return db;
  };
  const db59 = mkD1();
  const env59 = { ELEVENLABS_API_KEY: 'srv-key', APP_PASSPHRASE: 'sesame', REPORTS_DB: db59 };
  const post59 = (body, auth) => worker.default.fetch(new Request('https://dictation.test/api/report', {
    method: 'POST', headers: Object.assign({ 'content-type': 'application/json' }, auth ? { 'x-app-auth': auth } : {}), body: typeof body === 'string' ? body : JSON.stringify(body),
  }), env59);

  let r = await post59({ details: 'x' }, '');
  check('s59: no access code -> 401, nothing written', r.status === 401 && db59.rows.length === 0, r.status);
  r = await post59({ details: 'x' }, 'wrong');
  check('s59: a wrong access code -> 401', r.status === 401 && db59.rows.length === 0, r.status);
  r = await post59({ details: '  ', expected: '' }, 'sesame');
  check('s59: an empty report is refused (400)', r.status === 400 && db59.rows.length === 0, r.status);
  r = await post59('x'.repeat(70 * 1024), 'sesame');
  check('s59: an oversized report is refused (413)', r.status === 413, r.status);
  r = await post59({ kind: 'word', expected: 'metoprolol', details: 'wrote metro pole', noteText: 'Start metro pole 25 mg.', noteCreatedAt: 1700000000000, service: 'elevenlabs', device: 'desktop', timing: { elMs: 400 } }, 'sesame');
  const j59 = await r.json();
  check('s59: a good report is stored', r.status === 200 && j59.ok && db59.rows.length === 1, r.status + ' ' + JSON.stringify(j59));
  const row59 = db59.rows[0] || {};
  check('s59: the row keeps the word, the details, the note and who wrote it',
    row59.kind === 'word' && row59.expected === 'metoprolol' && row59.details === 'wrote metro pole' && row59.note_text === 'Start metro pole 25 mg.' &&
    row59.service === 'elevenlabs' && row59.note_created_at === 1700000000000 && row59.timing === '{"elMs":400}', JSON.stringify(row59));
  check('s59: the table is created if missing and old rows are pruned', db59.calls.some((c) => /CREATE TABLE IF NOT EXISTS reports/.test(c)) && db59.calls.some((c) => /DELETE FROM reports WHERE created_at/.test(c)));
  await post59({ details: 'the second one' }, 'sesame');
  r = await worker.default.fetch(new Request('https://dictation.test/api/reports', { headers: { 'x-app-auth': 'sesame' } }), env59);
  const list59 = (await r.json()).reports || [];
  check('s59: the list comes back newest first', r.status === 200 && list59.length === 2 && list59[0].created_at >= list59[1].created_at, JSON.stringify(list59.map((x) => x.details)));
  r = await worker.default.fetch(new Request('https://dictation.test/api/reports'), env59);
  check('s59: listing without the access code -> 401', r.status === 401, r.status);
  r = await worker.default.fetch(new Request('https://dictation.test/api/reports/' + row59.id, { method: 'DELETE', headers: { 'x-app-auth': 'sesame' } }), env59);
  check('s59: delete removes that report', r.status === 200 && db59.rows.length === 1 && !db59.rows.some((x) => x.id === row59.id), db59.rows.length);
  r = await worker.default.fetch(new Request('https://dictation.test/api/report', { method: 'POST', headers: { 'x-app-auth': 'sesame' }, body: '{"details":"x"}' }), { ELEVENLABS_API_KEY: 'k', APP_PASSPHRASE: 'sesame' });
  check('s59: no D1 binding -> 503 that says storage is not set up', r.status === 503 && /not set up/.test((await r.json()).error), r.status);
  r = await worker.default.fetch(new Request('https://dictation.test/api/report', { method: 'POST', body: '{"details":"x"}' }), { REPORTS_DB: mkD1() });
  check('s59: a deploy with no access code refuses reports (403)', r.status === 403, r.status);

  // ── the client ──
  const html59 = await (await worker.default.fetch(new Request('https://dictation.test/'), { ELEVENLABS_API_KEY: 'srv-key', APP_PASSPHRASE: 'sesame' })).text();
  const fetch59 = [];
  let reply59 = { status: 200, body: { ok: true, id: 'r1' } };
  const dom59 = new JSDOM(html59, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
      win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx; win.WebSocket = MockWS;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve(mockStream), addEventListener: () => {} };
      win.MediaRecorder = class { constructor() { this.state = 'inactive'; } static isTypeSupported() { return false; } start() { this.state = 'recording'; } stop() { this.state = 'inactive'; if (this.onstop) this.onstop(); } };
      win.fetch = (url, opts) => {
        fetch59.push({ url: String(url), opts: opts || {} });
        if (String(url).includes('/api/reports') && !(opts && opts.method === 'DELETE')) {
          return Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve(JSON.stringify({ reports: [
            { id: 'a', created_at: Date.now(), kind: 'word', expected: 'metoprolol', details: 'wrote metro pole', note_text: 'Start metro pole.', service: 'elevenlabs', device: 'desktop' }] })) });
        }
        const rep = reply59;
        return Promise.resolve({ ok: rep.status >= 200 && rep.status < 300, status: rep.status, text: () => Promise.resolve(JSON.stringify(rep.body)) });
      };
      win.localStorage.setItem('scribe_v2_passphrase_v9', 'sesame');
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ saveApiKey: true, historyVisible: true }));
      win.localStorage.setItem('scribe_v2_transcripts_v9', JSON.stringify([
        { text: 'Start metro pole 25 mg twice daily. ', createdAt: new Date(Date.now() - 30000).toISOString(), engine: 'batch' },
        { text: 'Older note about the knee. ', createdAt: new Date(Date.now() - 900000).toISOString(), engine: 'batch', stt: 'soniox' }]));
    },
  });
  await sleep(200);
  const d59 = dom59.window.document;
  const ov59 = () => d59.getElementById('reportOverlay').classList.contains('show');
  const rs59 = () => d59.getElementById('reportStatus').textContent;
  const statusBefore = d59.getElementById('status').textContent;

  const card59 = (i) => [...d59.querySelectorAll('#deskNotes .bnote')][i];
  card59(0).querySelector('.bnote-report').click();
  check('s59: the note\'s Report opens the box', ov59());
  check('s59: the box shows the note it is about', d59.getElementById('reportNote').textContent.includes('metro pole'), d59.getElementById('reportNote').textContent);
  check('s59: the box is enabled in shared mode', !d59.getElementById('reportSendBtn').disabled);

  const n0 = fetch59.length;
  d59.getElementById('reportSendBtn').click();
  await sleep(30);
  check('s59: an empty report is refused before any upload', fetch59.length === n0 && /Say what went wrong/.test(rs59()), rs59());

  d59.getElementById('reportExpected').value = 'metoprolol';
  d59.getElementById('reportDetails').value = 'I said metoprolol';
  d59.getElementById('reportSendBtn').click();
  await sleep(60);
  const call59 = fetch59.filter((c) => c.url.endsWith('/api/report')).pop();
  const sent59 = call59 ? JSON.parse(call59.opts.body) : {};
  check('s59: the report is POSTed to /api/report with the access code in a header',
    !!call59 && call59.opts.method === 'POST' && call59.opts.headers['x-app-auth'] === 'sesame' && !call59.url.includes('sesame'), call59 && JSON.stringify(call59.opts.headers));
  check('s59: it carries the word, the details, the note, the device and who wrote it',
    sent59.kind === 'word' && sent59.expected === 'metoprolol' && sent59.details === 'I said metoprolol' &&
    /metro pole/.test(sent59.noteText) && sent59.device === 'desktop' && sent59.service === 'elevenlabs' && typeof sent59.noteCreatedAt === 'number', JSON.stringify(sent59).slice(0, 200));
  check('s59: the missed word is added to the vocabulary', d59.getElementById('keyterms').value.split('\n').includes('metoprolol'), d59.getElementById('keyterms').value);
  check('s59: success is said in the box', /Report sent/.test(rs59()) && /vocabulary/.test(rs59()), rs59());
  check('s59: a report never touches the take\'s status line', d59.getElementById('status').textContent === statusBefore, d59.getElementById('status').textContent);
  await sleep(1700);
  check('s59: the box closes itself after a sent report', !ov59());

  // A failed send keeps the text and says so; the vocabulary is not doubled.
  reply59 = { status: 500, body: { error: 'Report storage failed: D1 down' } };
  card59(0).querySelector('.bnote-report').click();
  d59.getElementById('reportExpected').value = 'Metoprolol';
  d59.getElementById('reportDetails').value = 'again';
  d59.getElementById('reportSendBtn').click();
  await sleep(60);
  check('s59: a failed send is said in red, naming the reason', /Not sent/.test(rs59()) && /D1 down/.test(rs59()) && d59.getElementById('reportStatus').className === 'err', rs59());
  check('s59: ...the box stays open with the text kept', ov59() && d59.getElementById('reportDetails').value === 'again');
  check('s59: the same word is not added to the vocabulary twice', d59.getElementById('keyterms').value.split('\n').filter((l) => l.toLowerCase() === 'metoprolol').length === 1, d59.getElementById('keyterms').value);
  d59.getElementById('reportCancelBtn').click();
  check('s59: Cancel closes the box', !ov59());

  // An older note opens it with that note and its service.
  const repBtn = card59(1) && card59(1).querySelector('.bnote-report');
  check('s59: each note has a Report button', !!repBtn);
  if (repBtn) repBtn.click();
  check('s59: an older note reports ITS note', ov59() && d59.getElementById('reportNote').textContent.includes('knee'), d59.getElementById('reportNote').textContent);
  reply59 = { status: 200, body: { ok: true, id: 'r2' } };
  d59.getElementById('reportDetails').value = 'missed a word';
  d59.getElementById('reportSendBtn').click();
  await sleep(60);
  const sent59b = JSON.parse((fetch59.filter((c) => c.url.endsWith('/api/report')).pop() || { opts: { body: '{}' } }).opts.body);
  check('s59: that report names the service that wrote it (Soniox) and is a "problem" without a word', sent59b.service === 'soniox' && sent59b.kind === 'problem', JSON.stringify(sent59b).slice(0, 160));
  await sleep(1700);

  // The sent list.
  d59.getElementById('showReportsBtn').click();
  await sleep(60);
  check('s59: Show sent reports loads the list with the access code', fetch59.some((c) => c.url.endsWith('/api/reports') && c.opts.headers && c.opts.headers['x-app-auth'] === 'sesame'));
  check('s59: the list shows each report', d59.querySelectorAll('#reportsList .report-item').length === 1 && d59.getElementById('reportsList').textContent.includes('metoprolol'), d59.getElementById('reportsList').textContent.slice(0, 120));
  dom59.window.close();

  // A BYO-key device (no shared mode) is told reports need the access code.
  const dom59b = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      win.AudioContext = MockAudioCtx; win.WebSocket = MockWS;
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve(mockStream), addEventListener: () => {} };
      win.fetch = () => Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve('{}') });
    },
  });
  await sleep(150);
  const d59b = dom59b.window.document;
  d59b.getElementById('reportProblemBtn').click();
  check('s59: on a BYO-key device the box opens as a general problem report', d59b.getElementById('reportOverlay').classList.contains('show') && d59b.getElementById('reportTitle').textContent === 'Report a problem');
  check('s59: ...with Send disabled and the reason said', d59b.getElementById('reportSendBtn').disabled && /shared access code/.test(d59b.getElementById('reportStatus').textContent), d59b.getElementById('reportStatus').textContent);
  dom59b.window.close();
}

// ===== Scenario 62: a release that beats the mic's start (2026-11-23) =====
// The owner: a quick click "doesn't need such a crazy loud and persistent
// failure". Tracing it found a worse case behind it: when the page has to
// start the mic afresh (the window was hidden behind Cerner), an AutoHotkey
// click's F14 could arrive while startRecording was still awaiting the mic.
// The F14 branch saw "not recording" and treated it as idle, so the release
// was LOST and the take began after the last F14 — a mic nobody was holding,
// whose words would reach the clipboard on the next press. Now the release
// latches a stop and the take ends the moment the recorder starts; it is
// timed from the press to the RELEASE (not to the end of a slow mic start), so
// a click stays a quiet "Too short", and a held press stays loud.
console.log('--- scenario 62: a release that arrives while the mic is still starting ---');
{
  const st62 = { auto: true, pending: [], recorders: 0, posts: 0, vibes: [] };
  const dom62 = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true });
      win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx; win.WebSocket = MockWS;
      win.navigator.vibrate = (p) => { st62.vibes.push(JSON.stringify(p)); return true; };
      Object.defineProperty(win.navigator, 'clipboard', { value: { writeText: (t) => { win._clip = t; return Promise.resolve(); } }, configurable: true });
      // A fresh getUserMedia that the test releases by hand: the slow mic start.
      win.navigator.mediaDevices = { getUserMedia: () => {
        micTrack.readyState = 'live'; micTrack.muted = false;
        if (st62.auto) return Promise.resolve(mockStream);
        return new Promise((res) => st62.pending.push(() => res(mockStream)));
      }, addEventListener() {} };
      win.MediaRecorder = class {
        constructor() { this.state = 'inactive'; st62.recorders++; }
        static isTypeSupported() { return false; }
        start() { this.state = 'recording'; }
        stop() {
          if (this.state === 'inactive') return;
          this.state = 'inactive';
          if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(2048)], { type: 'audio/webm' }) });
          if (this.onstop) this.onstop();
        }
      };
      win.fetch = (url) => {
        if (String(url).includes('/api/ping')) return Promise.resolve({ ok: true, status: 204, headers: { get: () => null }, text: () => Promise.resolve('') });
        st62.posts++;
        return Promise.resolve({ ok: true, status: 200, headers: { get: () => null }, text: () => Promise.resolve('{"text":""}') });
      };
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ saveApiKey: true, micGranted: true }));
      win.localStorage.setItem('elevenlabs_api_key_browser_v9', 'k-62');
      win.addEventListener('error', (e) => { console.log('PAGE ERROR (62):', e.message); failures++; });
    },
  });
  const W62 = dom62.window, D62 = W62.document;
  const key62 = (code) => D62.dispatchEvent(new W62.KeyboardEvent('keydown', { code: code }));
  const recording62 = () => D62.getElementById('recordBtn').textContent.includes('Stop');
  const status62 = () => D62.getElementById('status').textContent.trim();
  const failBeeps62 = () => st62.vibes.filter((v) => v === '[220,90,220]').length;
  // The next press has to open the mic afresh: its track ended (on the desktop
  // a mere backgrounding no longer re-opens it — scenario 63).
  const slowStart62 = () => { micTrack.readyState = 'ended'; st62.auto = false; };
  const micReady62 = () => { st62.auto = true; const p = st62.pending.splice(0); p.forEach((f) => f()); };
  await sleep(250);
  micRms = 0.0; // nothing said

  // 62a: a click whose F14 arrives while the mic is still starting.
  slowStart62();
  W62._clip = '';
  key62('F13');
  await sleep(40);
  check('s62a: the mic is still starting when the release arrives', st62.pending.length === 1 && !recording62(), st62.pending.length);
  key62('F13'); // a stray second press during the start must not start a second take
  key62('F14');
  await sleep(20);
  key62('F14'); // hotkey.ahk sends F14 twice
  await sleep(30);
  micReady62();
  await sleep(450);
  check('s62a: the mic is NOT left recording after the last F14 (the release used to be lost)', !recording62(), D62.getElementById('recordBtn').textContent);
  check('s62a: exactly one take was started', st62.recorders === 1, st62.recorders);
  check('s62a: the clipboard gets the sentinel (nothing stale can be pasted)', W62._clip === '##DICTATION_FAILED##', JSON.stringify(W62._clip));
  check('s62a: it ends as a quiet "Too short", not a failure', /Too short/.test(status62()) && !D62.getElementById('status').className.includes('err'), status62());
  check('s62a: ...with "Too short" in the title for the AutoHotkey bar', D62.title.includes('Too short'), D62.title);
  check('s62a: ...and no fail beep', failBeeps62() === 0, st62.vibes.join(' '));

  // 62b: a click whose mic took over a second to start: still a click.
  slowStart62();
  key62('F13');
  await sleep(300);
  check('s62b: a new press takes the last click\'s "Too short" out of the title at once (the AutoHotkey bar must not read it as this press)', !D62.title.includes('Too short'), D62.title);
  key62('F14');
  await sleep(1000);
  check('s62b: still waiting on the mic a second later', st62.pending.length === 1 && !recording62(), st62.pending.length);
  micReady62();
  await sleep(450);
  check('s62b: a click on a slow mic start is timed to its RELEASE: quiet "Too short"', /Too short/.test(status62()) && failBeeps62() === 0, status62());
  check('s62b: not recording afterwards', !recording62());

  // 62c: a HELD press (1.2 s) released before the mic started: words may have
  // been lost, so it stays loud.
  slowStart62();
  key62('F13');
  await sleep(1200);
  key62('F14');
  await sleep(30);
  micReady62();
  await sleep(450);
  check('s62c: a held press the mic missed is LOUD', D62.getElementById('status').className.includes('err') && !/Too short/.test(status62()), status62());
  check('s62c: ...with FAILED in the title and a fail beep', D62.title.includes('FAILED') && failBeeps62() === 1, D62.title + ' / ' + failBeeps62());
  check('s62c: not recording afterwards', !recording62());

  // 62e: the record button toggles: a second click while the mic is still
  // starting means stop (it latches), never a second take.
  slowStart62();
  const rec62e = st62.recorders;
  D62.getElementById('recordBtn').click();
  await sleep(40);
  D62.getElementById('recordBtn').click();
  await sleep(30);
  micReady62();
  await sleep(450);
  check('s62e: a second click during the mic start stops the take (no second take, nothing left recording)', st62.recorders === rec62e + 1 && !recording62() && /Too short/.test(status62()), (st62.recorders - rec62e) + ' / ' + status62());

  // 62f: a click, then a REAL press while the mic is still starting: the
  // second press continues the take that is starting (the latched stop is
  // undone) — it used to be ignored, and the dictation was lost.
  micRms = 0.05;
  slowStart62();
  const rec62f = st62.recorders, posts62f = st62.posts;
  key62('F13');
  await sleep(40);
  key62('F14');          // the click's release, before the mic is ready
  await sleep(40);
  key62('F13');          // the real press, still before the mic is ready
  await sleep(40);
  micReady62();
  await sleep(300);
  check('s62f: the second press records once the mic is ready (it is not dropped)', recording62(), D62.getElementById('recordBtn').textContent + ' / ' + status62());
  await sleep(900);
  key62('F14');
  await sleep(450);
  check('s62f: ...one take, stopped by the second release, and sent', st62.recorders === rec62f + 1 && !recording62() && st62.posts === posts62f + 1, (st62.recorders - rec62f) + ' takes / ' + (st62.posts - posts62f) + ' uploads');

  // 62g: the record button the same way: start, stop (before the mic), start
  // again (before the mic) = recording.
  slowStart62();
  D62.getElementById('recordBtn').click();
  await sleep(30);
  D62.getElementById('recordBtn').click();
  await sleep(30);
  D62.getElementById('recordBtn').click();
  await sleep(30);
  micReady62();
  await sleep(300);
  check('s62g: start / stop / start before the mic is ready leaves it recording', recording62(), status62());
  D62.getElementById('recordBtn').click();
  await sleep(450);
  check('s62g: ...and the next click stops it', !recording62());

  // 62d: an ordinary held take afterwards still records and stops normally.
  micRms = 0.05;
  key62('F13');
  await sleep(150);
  check('s62d: the next press records', recording62());
  key62('F14');
  await sleep(450);
  check('s62d: ...and its F14 stops it', !recording62());
  dom62.window.close();
  micRms = 0.05;

  // 62i: after a reload with no click yet, the browser leaves the page's
  // AudioContext suspended and the boot warm-up's resume() PENDING (Chrome
  // does not reject it). A press must wake it with its own activation —
  // otherwise every press joins the stuck warm-up and nothing records.
  const st62i = { allowed: false, recorders: 0 };
  const dom62i = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true });
      win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
      win.AudioContext = class extends MockAudioCtx {
        constructor() { super(); this.state = 'suspended'; this._pending = []; }
        resume() {
          if (!st62i.allowed) return new Promise((res) => this._pending.push(res)); // no activation yet: pending
          this.state = 'running';
          this._pending.splice(0).forEach((f) => f());
          return Promise.resolve();
        }
      };
      win.WebSocket = MockWS;
      Object.defineProperty(win.navigator, 'clipboard', { value: { writeText: (t) => { win._clip = t; return Promise.resolve(); } }, configurable: true });
      win.navigator.mediaDevices = { getUserMedia: () => { micTrack.readyState = 'live'; micTrack.muted = false; return Promise.resolve(mockStream); }, addEventListener() {} };
      win.MediaRecorder = class {
        constructor() { this.state = 'inactive'; st62i.recorders++; }
        static isTypeSupported() { return false; }
        start() { this.state = 'recording'; }
        stop() {
          if (this.state === 'inactive') return;
          this.state = 'inactive';
          if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(2048)], { type: 'audio/webm' }) });
          if (this.onstop) this.onstop();
        }
      };
      win.fetch = () => Promise.resolve({ ok: true, status: 200, headers: { get: () => null }, text: () => Promise.resolve('{"text":"Woke up."}') });
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ saveApiKey: true, micGranted: true }));
      win.localStorage.setItem('elevenlabs_api_key_browser_v9', 'k-62i');
      win.addEventListener('error', (e) => { console.log('PAGE ERROR (62i):', e.message); failures++; });
    },
  });
  await sleep(300); // the boot warm-up builds the graph and sits on the pending resume()
  const D62i = dom62i.window.document;
  st62i.allowed = true; // the press carries a user activation
  D62i.dispatchEvent(new dom62i.window.KeyboardEvent('keydown', { code: 'F13' }));
  await sleep(200);
  check('s62i: a press wakes the audio a reload left asleep and records (it used to wait forever)', D62i.getElementById('recordBtn').textContent.includes('Stop') && st62i.recorders === 1, D62i.getElementById('recordBtn').textContent + ' / ' + D62i.getElementById('status').textContent.trim().slice(0, 80));
  D62i.dispatchEvent(new dom62i.window.KeyboardEvent('keydown', { code: 'F14' }));
  await sleep(400);
  check('s62i: ...and its F14 stops it', !D62i.getElementById('recordBtn').textContent.includes('Stop'));
  dom62i.window.close();
}

// ===== Scenario 63: the desktop mic stays warm; a mic start is bounded (2026-11-24) =====
// The owner: "Freezes, has issues with dropping mic permission, still losing
// dictations." Two causes reproduced here. (1) The iOS corpse guard — any
// backgrounding marks the graph suspect — also ran on the Windows desktop, so
// every press after Cerner covered the window RE-OPENED the mic: the recorder
// started only when getUserMedia answered, the words said before it were not
// recorded, and the take still ended as a clean "Done!". (2) getUserMedia had
// no deadline: one that never answers (a permission prompt nobody sees after
// Chrome's one-time grant expired, a hung redirected device) left the start
// in flight forever — no sentinel, every later press a no-op (the AutoHotkey
// bar sat on TRANSCRIBING for 165 s per press) until a reload.
console.log('--- scenario 63: desktop mic stays warm; a mic start that hangs or lags is loud ---');
{
  const st63 = { mode: 'auto', gum: 0, recorders: 0, posts: 0, vibes: [], startAt: 0, text: 'Plan discussed with the patient.' };
  const perm63 = { state: 'granted', onchange: null, _ls: [], addEventListener(ev, fn) { if (ev === 'change') this._ls.push(fn); }, removeEventListener() {} };
  const setPerm63 = (s) => { perm63.state = s; if (perm63.onchange) perm63.onchange({}); perm63._ls.forEach((f) => f({})); };
  const mk63 = (ua) => new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      if (ua) Object.defineProperty(win.navigator, 'userAgent', { value: ua, configurable: true });
      Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true, writable: true });
      win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx; win.WebSocket = MockWS;
      win.navigator.vibrate = (p) => { st63.vibes.push(JSON.stringify(p)); return true; };
      Object.defineProperty(win.navigator, 'clipboard', { value: { writeText: (t) => { win._clip = t; return Promise.resolve(); } }, configurable: true });
      Object.defineProperty(win.navigator, 'permissions', { value: { query: () => Promise.resolve(perm63) }, configurable: true });
      win.navigator.mediaDevices = { getUserMedia: () => {
        st63.gum++;
        if (st63.mode === 'hang') return new Promise(() => {});
        const ready = () => { micTrack.readyState = 'live'; micTrack.muted = false; return mockStream; };
        if (st63.mode === 'auto') return Promise.resolve(ready());
        return new Promise((res) => setTimeout(() => res(ready()), st63.mode));
      }, addEventListener() {} };
      win.MediaRecorder = class {
        constructor() { this.state = 'inactive'; st63.recorders++; }
        static isTypeSupported() { return false; }
        start() { this.state = 'recording'; st63.startAt = Date.now(); }
        stop() {
          if (this.state === 'inactive') return;
          this.state = 'inactive';
          if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(4096)], { type: 'audio/webm' }) });
          if (this.onstop) this.onstop();
        }
      };
      win.fetch = (url) => {
        if (String(url).includes('/api/ping')) return Promise.resolve({ ok: true, status: 204, headers: { get: () => null }, text: () => Promise.resolve('') });
        st63.posts++;
        return Promise.resolve({ ok: true, status: 200, headers: { get: () => null }, text: () => Promise.resolve(JSON.stringify({ text: st63.text })) });
      };
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ saveApiKey: true, micGranted: true }));
      win.localStorage.setItem('elevenlabs_api_key_browser_v9', 'k-63');
      win.addEventListener('error', (e) => { console.log('PAGE ERROR (63):', e.message); failures++; });
    },
  });
  micTrack.readyState = 'live'; micTrack.muted = false; micRms = 0.05;
  const dom63 = mk63();
  const W63 = dom63.window, D63 = W63.document;
  const key63 = (code) => D63.dispatchEvent(new W63.KeyboardEvent('keydown', { code: code }));
  const status63 = () => D63.getElementById('status').textContent.trim();
  const cls63 = () => D63.getElementById('status').className;
  const recording63 = () => D63.getElementById('recordBtn').textContent.includes('Stop');
  const beeps63 = (pat) => st63.vibes.filter((v) => v === pat).length;
  const lastRow63 = () => { try { return JSON.parse(W63.localStorage.getItem('scribe_v2_timing_v9') || '[]')[0] || {}; } catch (e) { return {}; } };
  // What the AutoHotkey press does to the window: Cerner covered it (hidden),
  // then WinActivate brings it back (visible + focus) right before F13.
  const coverAndActivate63 = () => {
    D63.visibilityState = 'hidden'; D63.dispatchEvent(new W63.Event('visibilitychange'));
    W63.dispatchEvent(new W63.Event('blur'));
    D63.visibilityState = 'visible'; D63.dispatchEvent(new W63.Event('visibilitychange'));
    W63.dispatchEvent(new W63.Event('focus'));
  };
  const take63 = async (holdMs) => { key63('F13'); await sleep(holdMs); key63('F14'); await sleep(20); key63('F14'); };
  await sleep(300);
  check('s63: the desktop warms the mic once at boot', st63.gum === 1, st63.gum);

  // 63a: covered by Cerner, then pressed: the warm mic is used as it is.
  const gum63a = st63.gum;
  coverAndActivate63();
  await sleep(5);
  const t63a = Date.now();
  key63('F13');
  await sleep(120);
  check('s63a: a press after the window was covered does NOT re-open the mic (it stays warm on the desktop)', st63.gum === gum63a, (st63.gum - gum63a) + ' getUserMedia');
  check('s63a: ...so the recorder starts at the press', recording63() && st63.startAt && st63.startAt - t63a < 100, st63.startAt ? (st63.startAt - t63a) + ' ms' : 'not started');
  await sleep(900); key63('F14'); await sleep(20); key63('F14');
  await sleep(500);
  check('s63a: ...and the take is a clean Done!', W63._clip === st63.text + ' ' && cls63().includes('ok') && !/first words/i.test(status63()), status63());
  check('s63a: the timing row records the press-to-recorder time and that the mic was already open', typeof lastRow63().startMs === 'number' && lastRow63().startMs < 100 && lastRow63().micFresh === false, JSON.stringify({ s: lastRow63().startMs, f: lastRow63().micFresh }));

  // 63b: the mic has to be opened afresh (its track ended) and takes 1.5 s:
  // the words said in that gap are not in the recording, so the take is
  // delivered but DEGRADED — never a clean Done!.
  micTrack.readyState = 'ended';
  st63.mode = 1500;
  const warn63b = beeps63('[90,90,90]'), done63b = beeps63('[40,60,40]');
  W63._clip = '';
  await take63(2600);
  await sleep(600);
  check('s63b: a slow mic start still records and delivers the text', W63._clip === st63.text + ' ', JSON.stringify(W63._clip));
  check('s63b: ...but says the FIRST words may be missing (warn + VERIFY), not Done!', cls63().includes('warn') && /first words/i.test(status63()) && /VERIFY/.test(status63()), status63());
  check('s63b: ...with a warn beep and no done beep', beeps63('[90,90,90]') === warn63b + 1 && beeps63('[40,60,40]') === done63b, st63.vibes.slice(-3).join(' '));
  check('s63b: ...and "Check" in the title for the AutoHotkey bar', D63.title.includes('Check'), D63.title);
  check('s63b: the timing row says the mic was opened afresh and how late it started', lastRow63().micFresh === true && lastRow63().startMs >= 1400, JSON.stringify({ s: lastRow63().startMs, f: lastRow63().micFresh }));

  // 63c: getUserMedia never answers (a permission prompt nobody sees). The take
  // must end LOUD within the mic-start deadline — sentinel, red, fail beep —
  // and the app must be free for the next press.
  micTrack.readyState = 'ended';
  st63.mode = 'hang';
  W63._clip = 'STALE';
  const fail63c = beeps63('[220,90,220]');
  const t63c = Date.now();
  await take63(1200);
  for (let i = 0; i < 80 && W63._clip === 'STALE'; i++) await sleep(100);
  const waited63c = Date.now() - t63c;
  check('s63c: a mic that never starts ends the take with the sentinel (nothing stale can be pasted)', W63._clip === '##DICTATION_FAILED##', JSON.stringify(W63._clip));
  check('s63c: ...within the mic-start deadline (not the 165 s the AutoHotkey bar would wait)', waited63c < 7000, waited63c + ' ms');
  check('s63c: ...LOUD: red status saying the mic did not start, with what to do about a permission prompt', cls63().includes('err') && /microphone did not start/i.test(status63()) && /Allow/.test(status63()), status63());
  check('s63c: ...a fail beep and FAILED in the title', beeps63('[220,90,220]') === fail63c + 1 && D63.title.includes('FAILED'), D63.title);
  check('s63c: ...not recording', !recording63());

  // 63d: the mic works again: the very next press records and delivers.
  st63.mode = 'auto';
  const rec63d = st63.recorders, posts63d = st63.posts;
  W63._clip = '';
  await take63(1100);
  await sleep(600);
  check('s63d: after a hung mic start the next press records (the app is not wedged)', st63.recorders === rec63d + 1 && st63.posts === posts63d + 1, (st63.recorders - rec63d) + ' takes / ' + (st63.posts - posts63d) + ' uploads');
  check('s63d: ...and delivers its text', W63._clip === st63.text + ' ', JSON.stringify(W63._clip) + ' / ' + status63());

  // 63e: Chrome's mic permission drops back to "ask" (a one-time grant
  // expired) while idle: said at once, in words, with the fix.
  setPerm63('prompt');
  await sleep(50);
  check('s63e: a permission that drops to "ask" is said while idle', cls63().includes('warn') && /microphone permission/i.test(status63()) && /Allow/.test(status63()), status63());
  setPerm63('granted');
  await sleep(300);
  check('s63e: ...and granting it again clears the warning (and re-warms the mic)', !cls63().includes('warn') && !cls63().includes('err') && /microphone/i.test(status63()), status63());
  setPerm63('denied');
  await sleep(50);
  check('s63e: a BLOCKED microphone is said in red', cls63().includes('err') && /blocked/i.test(status63()), status63());
  setPerm63('granted');
  await sleep(300);

  // 63g: the service answers with NO words, but the mic heard speech: the
  // recording is KEPT for Retry (it used to be deleted with the "No speech"
  // failure), the take counts as a failure, and the Retry delivers it.
  micTrack.readyState = 'live'; micTrack.muted = false; micRms = 0.05;
  st63.mode = 'auto';
  st63.text = '';
  W63._clip = '';
  await take63(1500);
  await sleep(600);
  check('s63g: an empty answer on a take that heard speech is still the loud failure (sentinel, red)', W63._clip === '##DICTATION_FAILED##' && cls63().includes('err'), status63());
  check('s63g: ...but says the RECORDING was saved', /RECORDING was saved/.test(status63()), status63());
  check('s63g: ...and offers Retry on the banner', D63.getElementById('journalRecover').style.display !== 'none' && /Retry/.test(D63.getElementById('journalRecoverBtn').textContent), D63.getElementById('journalRecover').style.display);
  check('s63g: ...logged as a failure (no-words), so it reports itself', lastRow63().errKind === 'no-words', JSON.stringify(lastRow63().errKind));
  st63.text = 'Recovered words.';
  D63.getElementById('journalRecoverBtn').click();
  await sleep(600);
  check('s63g: the Retry delivers the kept recording', W63._clip === 'Recovered words. ', JSON.stringify(W63._clip) + ' / ' + status63());
  st63.text = 'Plan discussed with the patient.';

  // 63h: the clipboard write fails because the window lost focus during the
  // upload (the clinician clicked back into Cerner). Clicking back into the
  // window copies it — the AutoHotkey bar says "REFOCUS DICTATION" and is still
  // waiting for exactly that — instead of the bar sitting out its 165 s.
  let clipDown63 = true;
  Object.defineProperty(W63.navigator, 'clipboard', { value: { writeText: (t) => { if (clipDown63) return Promise.reject(new Error('Document is not focused.')); W63._clip = t; return Promise.resolve(); } }, configurable: true });
  W63._clip = '';
  await take63(1200);
  await sleep(600);
  check('s63h: a copy that fails is LOUD and names the fix that exists (no "Copy & clear" button any more)', cls63().includes('err') && /Click this window/.test(status63()) && !/Copy & clear/.test(status63()), status63());
  clipDown63 = false;
  W63.dispatchEvent(new W63.Event('focus'));
  await sleep(450);
  check('s63h: focusing the window copies it', W63._clip === st63.text + ' ' && cls63().includes('ok'), JSON.stringify(W63._clip) + ' / ' + status63());
  // A failed copy held past the AutoHotkey wait must NOT land on a later focus
  // (that focus may be the next press, and the text would become its result).
  clipDown63 = true;
  await take63(1200);
  await sleep(600);
  clipDown63 = false;
  W63._clip = 'NEXT';
  const realNow63 = W63.Date.now;
  W63.Date.now = () => realNow63() + 200000;
  W63.dispatchEvent(new W63.Event('focus'));
  await sleep(450);
  W63.Date.now = realNow63;
  check('s63h: a held copy expires before the AutoHotkey wait can have ended (a later focus does not paste it)', W63._clip === 'NEXT', JSON.stringify(W63._clip));
  // The AutoHotkey press: WinActivate (focus) then F13 a moment later. The
  // held text must never land as the NEW take's result.
  clipDown63 = true;
  await take63(1200);
  await sleep(600);
  clipDown63 = false;
  W63._clip = '';
  W63.dispatchEvent(new W63.Event('focus'));
  await sleep(20);
  st63.text = 'Next patient note.';
  key63('F13');
  await sleep(450);
  check('s63h: a focus that is the start of the next press does not paste the held text', W63._clip === '', JSON.stringify(W63._clip));
  key63('F14'); await sleep(20); key63('F14');
  await sleep(600);
  check('s63h: ...and that press delivers its OWN text', W63._clip === 'Next patient note. ', JSON.stringify(W63._clip));
  st63.text = 'Plan discussed with the patient.';

  // A copy the clinician makes themselves (a note's Copy) beats a held one:
  // the click that focuses the window must not have its copy overwritten.
  clipDown63 = true;
  await take63(1200);
  await sleep(600);
  clipDown63 = false;
  W63._clip = '';
  W63.dispatchEvent(new W63.Event('focus'));
  const olderCard63 = D63.querySelectorAll('#deskNotes .bnote')[1];
  const olderText63 = olderCard63 ? olderCard63.querySelector('.bnote-text').textContent : '';
  if (olderCard63) olderCard63.querySelector('.bnote-copy').click();
  await sleep(450);
  check('s63h: a note\'s own Copy, clicked as the window is focused, is not overwritten by the held text', olderText63 && W63._clip === olderText63, JSON.stringify(W63._clip) + ' vs ' + JSON.stringify(olderText63));

  // A DEGRADED take whose copy failed stays degraded when it lands on focus
  // (the review-found bug: it used to become a clean "Done!" with a done beep).
  micTrack.readyState = 'ended';
  st63.mode = 1500;
  clipDown63 = true;
  await take63(2600);
  await sleep(600);
  clipDown63 = false;
  st63.mode = 'auto';
  const warnH63 = beeps63('[90,90,90]'), doneH63 = beeps63('[40,60,40]');
  W63.dispatchEvent(new W63.Event('focus'));
  await sleep(450);
  check('s63h: a degraded take copied on focus is still degraded (warn, "first words", Check title) — never Done!', W63._clip === st63.text + ' ' && cls63().includes('warn') && /first words/i.test(status63()) && !/Done!/.test(status63()) && D63.title.includes('Check'), status63() + ' / ' + D63.title);
  check('s63h: ...with a warn beep, not a done beep', beeps63('[90,90,90]') === warnH63 + 1 && beeps63('[40,60,40]') === doneH63, st63.vibes.slice(-2).join(' '));
  dom63.window.close();

  // 63i: a recorder that never reports its stop (an interrupted stream) still
  // ends the take, from the chunks it already delivered, as degraded.
  {
    const st = { stopFires: false, startThrows: false, clipOk: true };
    const d = new JSDOM(html, {
      runScripts: 'dangerously', url: 'https://dictation.test/',
      beforeParse(win) {
        win.isSecureContext = true;
        Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true, writable: true });
        win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
        win.AudioContext = MockAudioCtx; win.WebSocket = MockWS;
        win.navigator.vibrate = () => true;
        Object.defineProperty(win.navigator, 'clipboard', { value: { writeText: (t) => { win._clip = t; return Promise.resolve(); } }, configurable: true });
        win.navigator.mediaDevices = { getUserMedia: () => { micTrack.readyState = 'live'; micTrack.muted = false; return Promise.resolve(mockStream); }, addEventListener() {} };
        win.MediaRecorder = class {
          constructor() { this.state = 'inactive'; }
          static isTypeSupported() { return false; }
          start() { if (st.startThrows) throw new Error('recorder start refused'); this.state = 'recording'; const self = this; this._t = setInterval(() => { if (self.ondataavailable) self.ondataavailable({ data: new win.Blob([new Uint8Array(2048)], { type: 'audio/webm' }) }); }, 300); }
          stop() { if (this.state === 'inactive') return; this.state = 'inactive'; clearInterval(this._t); if (st.stopFires && this.onstop) this.onstop(); }
        };
        win.fetch = (url) => {
          if (String(url).includes('/api/ping')) return Promise.resolve({ ok: true, status: 204, headers: { get: () => null }, text: () => Promise.resolve('') });
          return Promise.resolve({ ok: true, status: 200, headers: { get: () => null }, text: () => Promise.resolve('{"text":"Wound is healing well."}') });
        };
        win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ saveApiKey: true, micGranted: true }));
        win.localStorage.setItem('elevenlabs_api_key_browser_v9', 'k-63i');
        win.addEventListener('error', (e) => { console.log('PAGE ERROR (63i):', e.message); failures++; });
      },
    });
    const Wi = d.window, Di = d.window.document;
    const keyi = (code) => Di.dispatchEvent(new Wi.KeyboardEvent('keydown', { code: code }));
    const sti = () => Di.getElementById('status').textContent.trim();
    await sleep(300);
    keyi('F13'); await sleep(1500); keyi('F14'); await sleep(20); keyi('F14');
    await sleep(1500);
    check('s63i: while the recorder has not reported its stop, the take is still ending', /Stopping/.test(sti()), sti());
    await sleep(3500);
    check('s63i: a recorder that never reports its stop still ends the take (backstop) and delivers', Wi._clip === 'Wound is healing well. ', JSON.stringify(Wi._clip) + ' / ' + sti());
    check('s63i: ...degraded: the LAST second may be missing (never a clean Done!)', Di.getElementById('status').className.includes('warn') && /LAST second/.test(sti()), sti());
    st.stopFires = true;
    keyi('F13'); await sleep(1200); keyi('F14'); await sleep(20); keyi('F14');
    await sleep(700);
    check('s63i: the next take works normally (nothing stuck)', /Done!/.test(sti()) && !/LAST second/.test(sti()), sti());

    // 63j: an exception while the take is starting (here the recorder refuses
    // to start) used to end the press with NO outcome. Now it is loud.
    st.startThrows = true;
    Wi._clip = 'STALE';
    keyi('F13'); await sleep(300); keyi('F14'); await sleep(20); keyi('F14');
    await sleep(400);
    check('s63j: a start that throws is a loud failure with the sentinel (not a silent press)', Wi._clip === '##DICTATION_FAILED##' && Di.getElementById('status').className.includes('err') && /did NOT start/.test(sti()), JSON.stringify(Wi._clip) + ' / ' + sti());
    st.startThrows = false;
    keyi('F13'); await sleep(1200); keyi('F14'); await sleep(20); keyi('F14');
    await sleep(700);
    check('s63j: ...and the next press records', /Done!/.test(sti()), sti());
    d.window.close();
  }

  // 63f: on an iPhone the corpse guard is unchanged — a backgrounding still
  // forces a fresh getUserMedia on the next press.
  st63.gum = 0; st63.mode = 'auto';
  micTrack.readyState = 'live'; micTrack.muted = false;
  const domI = mk63('Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.0 Mobile/15E148 Safari/604.1');
  const WI = domI.window, DI = WI.document;
  await sleep(300);
  const gumI = st63.gum;
  WI.dispatchEvent(new WI.Event('pagehide'));
  DI.getElementById('recordBtn').click();
  await sleep(150);
  check('s63f: on iOS a backgrounded graph is still rebuilt on the next press (corpse guard kept)', st63.gum === gumI + 1, (st63.gum - gumI) + ' getUserMedia');
  DI.getElementById('recordBtn').click();
  await sleep(500);
  domI.window.close();

  // 63k: the phone layout: the button shows "busy" while the mic is starting
  // (not the idle record dot), and a hold abandoned by leaving the app frees
  // the button (it used to stay owned by a finger whose release never came).
  {
    st63.mode = 400; st63.gum = 0;
    const domP = mk63('Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.0 Mobile/15E148 Safari/604.1');
    const WP = domP.window, DP = WP.document;
    DP.getElementById('bigButtonMode') && (DP.getElementById('bigButtonMode').value = 'always');
    DP.getElementById('bigButtonMode') && DP.getElementById('bigButtonMode').dispatchEvent(new WP.Event('change'));
    await sleep(800);
    const btn = DP.getElementById('bigBtn');
    const ptr = (type, id) => { const e = new WP.Event(type, { bubbles: true }); e.pointerId = id; btn.dispatchEvent(e); };
    micTrack.readyState = 'ended'; // the press must open the mic (400 ms)
    ptr('pointerdown', 7);
    await sleep(120);
    check('s63k: while the phone mic is starting the button is busy, not the idle record dot', btn.getAttribute('data-mode') === 'busy', btn.getAttribute('data-mode'));
    await sleep(900);
    check('s63k: ...and it is recording once the mic is up', btn.getAttribute('data-mode') === 'stop', btn.getAttribute('data-mode'));
    // The app is left mid-hold: no pointerup ever comes.
    DP.visibilityState = 'hidden'; DP.dispatchEvent(new WP.Event('visibilitychange'));
    await sleep(600);
    DP.visibilityState = 'visible'; DP.dispatchEvent(new WP.Event('visibilitychange'));
    await sleep(900);
    check('s63k: leaving the app mid-hold stops that take (its release never comes)', btn.getAttribute('data-mode') !== 'stop', btn.getAttribute('data-mode'));
    st63.mode = 'auto';
    const recK = st63.recorders;
    ptr('pointerdown', 8);
    await sleep(400);
    check('s63k: ...and the next tap starts a NEW take (the button is not owned by the lost finger)', btn.getAttribute('data-mode') === 'stop' && st63.recorders === recK + 1, btn.getAttribute('data-mode') + ' / ' + (st63.recorders - recK) + ' new takes');
    ptr('pointerup', 8);
    ptr('pointerdown', 8); ptr('pointerup', 8);
    await sleep(600);
    domP.window.close();
  }
  micTrack.readyState = 'live'; micTrack.muted = false; micRms = 0.05;
}

// ─────────────────────────────────────────────────────────────────────────────
// 64. [DATA] Every take is SAVED to R2 for analysis: the audio exactly as
//     uploaded + a JSON with the service's RAW answer and the settings that
//     produced it, keyed by the audio's SHA-256 (a re-upload of the same
//     recording replaces its pair). Saving starts after the answer
//     (waitUntil) and can never slow, change or fail a take. Only with the
//     access code, never a BYO key, never when the device's switch is off.
// ─────────────────────────────────────────────────────────────────────────────
console.log('--- scenario 64: saved takes (R2) ---');
{
  const realFetch = globalThis.fetch;
  const EL_URL = 'https://api.elevenlabs.io/v1/speech-to-text';
  const SX = 'https://api.soniox.com/v1';
  const sha64 = (u8) => createHash('sha256').update(u8).digest('hex');
  const mkBucket = () => {
    const objs = new Map();
    const b = {
      objs, gate: null, failPut: false, failGet: 0, puts: 0,
      async put(k, v, o) {
        b.puts++;
        if (b.gate) await b.gate;
        if (b.failPut) throw new Error('r2 down');
        const buf = typeof v === 'string' ? Buffer.from(v) : Buffer.from(v instanceof Blob ? await v.arrayBuffer() : v);
        objs.set(k, { buf, opts: o });
        return {};
      },
      async get(k) {
        if (b.failPut) throw new Error('r2 down');
        if (b.failGet > 0) { b.failGet--; throw new Error('r2 read failed'); }
        const o = objs.get(k);
        return o ? { text: async () => o.buf.toString(), json: async () => JSON.parse(o.buf.toString()) } : null;
      },
    };
    return b;
  };
  const buckets = [];
  const bucket64 = () => { const b = mkBucket(); buckets.push(b); return b; };
  let el = { mode: 'ok' };
  const elAnswer = { language_code: 'eng', text: 'ElevenLabs text.', words: [{ text: 'ElevenLabs', start: 0.1, end: 0.4, type: 'word', speaker_id: 'speaker_0', logprob: -0.01 }] };
  let elForms = [];
  const jsonRes = (obj, status = 200) => new Response(JSON.stringify(obj), { status, headers: { 'content-type': 'application/json' } });
  globalThis.fetch = async (url, init = {}) => {
    url = String(url);
    const method = String(init.method || 'GET').toUpperCase();
    if (url === EL_URL) {
      if (init.body && typeof init.body.keys === 'function') elForms.push([...init.body.keys()]);
      if (init.body && typeof init.body.getReader === 'function') {
        const rd = init.body.getReader(); // a streamed take: the whole body first, as a real server needs
        for (;;) { const { done } = await rd.read(); if (done) break; }
      }
      if (el.mode === 'status') return jsonRes(el.body, el.status);
      if (el.mode === 'ok') return jsonRes(elAnswer);
      return new Promise((resolve, reject) => {
        if (init.signal) init.signal.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')));
      });
    }
    if (url === 'https://api.openai.com/v1/audio/transcriptions') return jsonRes({ text: ' OpenAI text. ' });
    if (url === 'https://api.mistral.ai/v1/audio/transcriptions') return jsonRes({ model: 'voxtral-small-transcribe-3-0', text: ' Mistral text. ', segments: [] });
    if (url.startsWith(SX)) {
      const path = url.slice(SX.length);
      if (method === 'POST' && path === '/files') return jsonRes({ id: 'file-1' }, 201);
      if (method === 'POST' && path === '/transcriptions') return jsonRes({ id: 'tx-1', status: 'queued' }, 201);
      if (method === 'GET' && path === '/transcriptions/tx-1') return jsonRes({ id: 'tx-1', status: 'completed', audio_duration_ms: 2500 });
      if (method === 'GET' && path === '/transcriptions/tx-1/transcript') {
        return jsonRes({ id: 'tx-1', tokens: [{ text: 'Soniox', start_ms: 100, end_ms: 400 }, { text: ' text.', start_ms: 420, end_ms: 700 }] });
      }
      if (method === 'DELETE') return new Response(null, { status: 204 });
    }
    return new Response('unexpected ' + url, { status: 599 });
  };
  const pending = [];
  const ctx = { waitUntil: (p) => { pending.push(p); } };
  const settle = async () => { while (pending.length) await Promise.all(pending.splice(0)); };
  const envOf = (b) => ({ ELEVENLABS_API_KEY: 'srv-key', APP_PASSPHRASE: 'sesame', SONIOX_API_KEY: 'sx-key', OPENAI_API_KEY: 'oa-key', MISTRAL_API_KEY: 'mi-key', SONIOX_FALLBACK_AFTER_MS: '150', TAKES: b });
  const audioOf = (seed) => { const a = new Uint8Array(4096); for (let i = 0; i < a.length; i++) a[i] = (i * seed + 11) % 253; return a; };
  const audioA = audioOf(7);
  const mkUp = (o = {}) => {
    const fd = new FormData();
    if (o.byo) fd.append('api_key', 'byo-key'); else fd.append('passphrase', 'sesame');
    fd.append('file', new Blob([o.audio || audioA], { type: o.type || 'audio/webm' }), 'recording.webm');
    fd.append('file_format', 'other');
    fd.append('timestamps_granularity', 'word');
    fd.append('no_verbatim', 'true');
    fd.append('tag_audio_events', 'false');
    fd.append('diarize', 'false');
    fd.append('stt_primary', o.primary || 'elevenlabs');
    fd.append('stt_backup', o.backup || 'none');
    fd.append('keyterms_json', JSON.stringify(o.keyterms || ['metoprolol', 'hematochezia']));
    if (!o.old) {
      fd.append('save_take', o.save === undefined ? '1' : o.save);
      fd.append('noise_suppression', 'true');
      fd.append('echo_cancel', 'false');
      fd.append('mic_gain', '3');
      fd.append('surface', 'phone');
    }
    fd.append('rec_ms', '2500');
    return new Request('https://dictation.test/api/transcribe', { method: 'POST', body: fd });
  };
  const take64 = async (b, o, env) => worker.default.fetch(mkUp(o), env || envOf(b), ctx);
  const recOf = (b, hash) => { const o = b.objs.get('takes/' + hash + '.json'); return o ? JSON.parse(o.buf.toString()) : null; };
  const shaA = sha64(audioA);

  try {
    // (a) an ordinary ElevenLabs take is saved as a pair
    let b = bucket64();
    el = { mode: 'ok' };
    elForms = [];
    let r = await take64(b);
    const bodyA = await r.text();
    await settle();
    check('s64a: the take answers as before', r.status === 200 && bodyA === JSON.stringify(elAnswer), r.status + ' ' + bodyA.slice(0, 80));
    check('s64a: exactly two objects are saved: the audio and its JSON, named by the audio fingerprint',
      b.objs.size === 2 && b.objs.has('takes/' + shaA + '.webm') && b.objs.has('takes/' + shaA + '.json'), [...b.objs.keys()].join(','));
    const aud = b.objs.get('takes/' + shaA + '.webm');
    check('s64a: the saved audio is the upload, byte for byte', !!aud && Buffer.compare(aud.buf, Buffer.from(audioA)) === 0, aud && aud.buf.length);
    check('s64a: ...typed audio/webm', !!aud && aud.opts && aud.opts.httpMetadata && aud.opts.httpMetadata.contentType === 'audio/webm', aud && JSON.stringify(aud.opts));
    let j = recOf(b, shaA) || {};
    check('s64a: the JSON says what was saved', j.v === 1 && j.audio_sha256 === shaA && j.audio_bytes === 4096 && j.audio_file === shaA + '.webm' &&
      j.audio_type === 'audio/webm' && j.rec_ms === 2500 && j.route === 'batch' && !isNaN(Date.parse(j.saved_at)), JSON.stringify(j).slice(0, 300));
    check('s64a: ...the RAW answer: text, and words with speakers and timings', j.ok === true && j.status === 200 && j.text === 'ElevenLabs text.' &&
      j.answer && j.answer.words && j.answer.words[0].speaker_id === 'speaker_0' && j.answer.words[0].logprob === -0.01 && j.answer.language_code === 'eng' &&
      j.error === null && j.first_error === null, JSON.stringify(j.answer));
    check('s64a: ...which service and model wrote it', j.primary === 'elevenlabs' && j.provider === 'elevenlabs' && j.fallback === false &&
      j.fallback_reason === null && j.model === 'scribe_v2_medical', [j.primary, j.provider, j.fallback, j.model].join('/'));
    check('s64a: ...and the settings that produced it', JSON.stringify(j.keyterms) === '["metoprolol","hematochezia"]' && j.diarize === false &&
      j.noise_suppression === true && j.echo_cancel === false && j.mic_gain === 3 && j.surface === 'phone',
      JSON.stringify([j.keyterms, j.diarize, j.noise_suppression, j.echo_cancel, j.mic_gain, j.surface]));
    check('s64a: ...and the sampling seed ElevenLabs was sent', j.seed === 1, JSON.stringify(j.seed));
    const elKeys = elForms[0] || [];
    check('s64a2: the device fields never reach ElevenLabs',
      elKeys.length > 0 && !['save_take', 'noise_suppression', 'echo_cancel', 'mic_gain', 'surface', 'rec_ms', 'passphrase'].some((k) => elKeys.includes(k)), elKeys.join(','));

    // (b) saving never holds up the answer
    b = bucket64();
    let release;
    b.gate = new Promise((res) => { release = res; });
    r = await take64(b);
    const bodyB = await r.text();
    check('s64b: the answer comes back while the save is still waiting on R2', r.status === 200 && bodyB === bodyA && b.objs.size === 0, r.status + ' / ' + b.objs.size);
    release();
    await settle();
    check('s64b: ...and the save completes afterwards', b.objs.size === 2, b.objs.size);

    // (c) the device's switch is off
    b = bucket64();
    r = await take64(b, { save: '0' });
    await settle();
    check('s64c: save_take=0 saves nothing', r.status === 200 && b.objs.size === 0 && b.puts === 0, b.objs.size);

    // (d) a BYO key never spends the owner's storage
    b = bucket64();
    r = await take64(b, { byo: true });
    await settle();
    check('s64d: a take on its own ElevenLabs key is never saved', r.status === 200 && b.objs.size === 0 && b.puts === 0, b.objs.size);

    // (d2) no bucket bound: exactly as before
    r = await take64(null, {}, { ELEVENLABS_API_KEY: 'srv-key', APP_PASSPHRASE: 'sesame' });
    const bodyD2 = await r.text();
    let settleErr = null;
    try { await settle(); } catch (e) { settleErr = e; }
    check('s64d2: with no TAKES binding the take is unchanged', r.status === 200 && bodyD2 === bodyA && !settleErr, r.status + ' ' + settleErr);

    // (e) R2 down: the take is unaffected and nothing throws
    b = bucket64();
    b.failPut = true;
    r = await take64(b);
    const bodyE = await r.text();
    settleErr = null;
    try { await settle(); } catch (e) { settleErr = e; }
    check('s64e: R2 failing changes nothing about the take', r.status === 200 && bodyE === bodyA, r.status);
    check('s64e: ...and the save fails quietly (no rejection)', settleErr === null, settleErr && settleErr.message);

    // (f) a failed take is saved with its error; three failures and a success
    //     of the SAME recording leave ONE pair, the success, noting the failure
    b = bucket64();
    el = { mode: 'status', status: 503, body: { detail: { message: 'service overloaded' } } };
    r = await take64(b);
    await settle();
    j = recOf(b, shaA) || {};
    check('s64f: a failed take is saved too, with its error', r.status === 503 && j.ok === false && j.status === 503 && /HTTP 503/.test(j.error || '') &&
      j.text === null && j.answer === null && j.provider === null && j.model === null, JSON.stringify(j).slice(0, 300));
    check('s64f: ...with its audio', b.objs.has('takes/' + shaA + '.webm'), [...b.objs.keys()].join(','));
    await take64(b); await take64(b);
    await settle();
    el = { mode: 'ok' };
    r = await take64(b);
    await settle();
    j = recOf(b, shaA) || {};
    check('s64f: four uploads of one recording leave ONE pair', b.objs.size === 2, [...b.objs.keys()].join(','));
    check('s64f: ...the success, noting the first try failed', j.ok === true && j.text === 'ElevenLabs text.' && /HTTP 503/.test(j.first_error || '') && j.error === null,
      JSON.stringify([j.ok, j.first_error, j.error]));

    // (g) a later failure never replaces a success
    b = bucket64();
    el = { mode: 'ok' };
    await take64(b);
    await settle();
    el = { mode: 'status', status: 503, body: { detail: { message: 'service overloaded' } } };
    await take64(b);
    await settle();
    j = recOf(b, shaA) || {};
    check('s64g: a failing copy of a transcribed recording leaves the success', j.ok === true && j.text === 'ElevenLabs text.' && j.first_error === null,
      JSON.stringify([j.ok, j.text, j.first_error]));

    // (h) a take the backup wrote says so
    b = bucket64();
    el = { mode: 'hang' };
    r = await take64(b, { backup: 'soniox' });
    await r.text();
    await settle();
    j = recOf(b, shaA) || {};
    check('s64h: a backup take names the backup, its model and why', j.ok === true && j.primary === 'elevenlabs' && j.provider === 'soniox' &&
      j.fallback === true && /^ElevenLabs had not answered/.test(j.fallback_reason || '') && j.model === 'stt-async-v6' && j.text === 'Soniox text.',
      JSON.stringify([j.provider, j.fallback, j.fallback_reason, j.model, j.text]));
    check('s64h: ...with no seed (Soniox was not sent one)', j.seed === null, JSON.stringify(j.seed));
    check('s64h: ...and the raw answer carries no labels of ours', j.answer && !('stt_provider' in j.answer) && !('stt_fallback' in j.answer) && !('stt_note' in j.answer),
      String(JSON.stringify(j.answer)).slice(0, 200));

    // (i) audio no service can use is not saved
    b = bucket64();
    el = { mode: 'status', status: 400, body: { detail: { message: 'Audio file too short' } } };
    r = await take64(b);
    await settle();
    check('s64i: a recording refused as too short is not saved', r.status === 400 && b.objs.size === 0, r.status + ' / ' + b.objs.size);

    // (m) an iPhone's mp4
    b = bucket64();
    el = { mode: 'ok' };
    await take64(b, { type: 'audio/mp4' });
    await settle();
    const mp4 = b.objs.get('takes/' + shaA + '.mp4');
    j = recOf(b, shaA) || {};
    check('s64m: an mp4 take is saved as .mp4, typed audio/mp4', !!mp4 && mp4.opts.httpMetadata.contentType === 'audio/mp4' &&
      j.audio_type === 'audio/mp4' && j.audio_file === shaA + '.mp4', [...b.objs.keys()].join(',') + ' ' + j.audio_type);

    // (n) an old client sends no switch and no device fields: saved, fields null
    b = bucket64();
    await take64(b, { old: true });
    await settle();
    j = recOf(b, shaA) || {};
    check('s64n: an old client\'s take is saved with the device fields null', j.ok === true &&
      j.noise_suppression === null && j.echo_cancel === null && j.mic_gain === null && j.surface === null,
      JSON.stringify([j.noise_suppression, j.echo_cancel, j.mic_gain, j.surface]));

    // (p) the streamed route ("Upload while you dictate") saves the take too
    const streamTake64 = async (bk, opts, chunks, endOverride) => {
      let ctl;
      const body = new ReadableStream({ start(c) { ctl = c; } });
      const resP = worker.default.fetch(new Request('https://dictation.test/api/transcribe-stream', {
        method: 'POST', body, duplex: 'half', headers: { 'x-app-auth': 'sesame' },
      }), envOf(bk), ctx);
      ctl.enqueue(streamJson(STREAM_O, opts));
      let bytes = 0;
      for (const c of chunks) { ctl.enqueue(streamFrame(STREAM_A, c)); bytes += c.length; }
      ctl.enqueue(streamJson(STREAM_E, Object.assign({ bytes, chunks: chunks.length, rec_ms: 3100 }, endOverride || {})));
      ctl.close();
      const res = await resP;
      await res.text();
      await settle();
      return res;
    };
    const sOpts = (o = {}) => Object.assign({
      file_format: 'other', timestamps_granularity: 'word', no_verbatim: 'true', tag_audio_events: 'false', diarize: 'false',
      keyterms_json: JSON.stringify(['metoprolol']), file_name: 'recording.webm', mime: 'audio/webm;codecs=opus', stt_backup: 'none',
      save_take: '1', noise_suppression: 'false', echo_cancel: 'true', mic_gain: '1', surface: 'desktop',
    }, o);
    const chunksP = [audioOf(3).slice(0, 3000), audioOf(5).slice(0, 1500), audioOf(9).slice(0, 700)];
    const joinedP = Buffer.concat(chunksP.map((c) => Buffer.from(c)));
    const shaP = sha64(joinedP);
    b = bucket64();
    el = { mode: 'ok' };
    r = await streamTake64(b, sOpts(), chunksP);
    j = recOf(b, shaP) || {};
    const audP = b.objs.get('takes/' + shaP + '.webm');
    check('s64p: a streamed take is saved: the streamed audio, byte for byte', r.status === 200 && !!audP && Buffer.compare(audP.buf, joinedP) === 0,
      r.status + ' ' + [...b.objs.keys()].join(','));
    check('s64p: ...with its JSON (route stream, the stream\'s type and length, the device fields)', j.ok === true && j.route === 'stream' &&
      j.audio_type === 'audio/webm;codecs=opus' && j.rec_ms === 3100 && j.text === 'ElevenLabs text.' && j.surface === 'desktop' &&
      j.echo_cancel === true && j.noise_suppression === false && j.mic_gain === 1, JSON.stringify([j.route, j.audio_type, j.rec_ms, j.text, j.surface]));

    // (q) the switch is off: a streamed take saves nothing either
    b = bucket64();
    r = await streamTake64(b, sOpts({ save_take: '0' }), chunksP);
    check('s64q: a streamed take from a device with the switch off is not saved', r.status === 200 && b.objs.size === 0 && b.puts === 0, b.objs.size);

    // (r) a stream that fails its integrity check is refused and not saved
    b = bucket64();
    r = await streamTake64(b, sOpts(), chunksP, { bytes: 5199 });
    check('s64r: a streamed take that fails its integrity check is not saved', r.status === 400 && b.objs.size === 0, r.status + ' / ' + b.objs.size);

    // (v) the keyterms recorded are the ones the answering service received
    b = bucket64();
    el = { mode: 'ok' };
    await take64(b, { primary: 'openai' });
    await settle();
    j = recOf(b, shaA) || {};
    check('s64v: an OpenAI take records no keyterms (OpenAI is sent none)', j.ok === true && j.provider === 'openai' && j.model === 'gpt-transcribe' &&
      Array.isArray(j.keyterms) && j.keyterms.length === 0, JSON.stringify([j.provider, j.keyterms]));
    b = bucket64();
    const many64 = Array.from({ length: 120 }, (_, i) => 'term number ' + i);
    await take64(b, { primary: 'mistral', keyterms: many64 });
    await settle();
    j = recOf(b, shaA) || {};
    check('s64v: a Mistral take records the first 100 keyterms it was sent', j.ok === true && j.provider === 'mistral' &&
      Array.isArray(j.keyterms) && j.keyterms.length === 100 && j.keyterms[0] === 'term number 0' && j.keyterms[99] === 'term number 99',
      JSON.stringify([j.provider, j.keyterms && j.keyterms.length]));

    // (w) the container comes from the audio's own bytes, and the JSON always
    //     names an audio file that exists
    const mp4Bytes = new Uint8Array(4096);
    mp4Bytes.set([0, 0, 0, 0x20, 0x66, 0x74, 0x79, 0x70, 0x69, 0x73, 0x6f, 0x6d]); // ....ftypisom
    for (let i = 12; i < mp4Bytes.length; i++) mp4Bytes[i] = (i * 13) % 251;
    const shaMp4 = sha64(mp4Bytes);
    b = bucket64();
    await take64(b, { audio: mp4Bytes, type: 'audio/webm' }); // an iPhone recording the client labelled webm (the journal's default)
    await settle();
    j = recOf(b, shaMp4) || {};
    const mp4Obj = b.objs.get('takes/' + shaMp4 + '.mp4');
    check('s64w: mp4 bytes labelled webm are saved as .mp4, typed audio/mp4', !!mp4Obj && mp4Obj.opts.httpMetadata.contentType === 'audio/mp4' &&
      j.audio_file === shaMp4 + '.mp4' && j.audio_type === 'audio/mp4', [...b.objs.keys()].join(',') + ' ' + j.audio_type);
    b = bucket64();
    el = { mode: 'status', status: 503, body: { detail: { message: 'service overloaded' } } };
    await take64(b, { type: 'audio/mp4' });
    await settle();
    el = { mode: 'ok' };
    await take64(b, { type: 'audio/webm' }); // the same recording, retried with another label
    await settle();
    j = recOf(b, shaA) || {};
    check('s64w: a retry with another label still names the audio file that was saved', j.ok === true && b.objs.has('takes/' + j.audio_file) &&
      b.objs.size === 2, j.audio_file + ' in ' + [...b.objs.keys()].join(','));

    // (x) a record that cannot be read is never overwritten by a failure
    b = bucket64();
    el = { mode: 'ok' };
    await take64(b);
    await settle();
    b.failGet = 1;
    el = { mode: 'status', status: 503, body: { detail: { message: 'service overloaded' } } };
    await take64(b);
    await settle();
    j = recOf(b, shaA) || {};
    check('s64x: when the saved record cannot be read, a failure does not overwrite it', j.ok === true && j.text === 'ElevenLabs text.',
      JSON.stringify([j.ok, j.text]));
    el = { mode: 'ok' };

    // (l) no secret is ever stored
    const everything = buckets.map((bk) => [...bk.objs.values()].map((o) => o.buf.toString('latin1')).join('\n')).join('\n');
    check('s64l: no access code or key anywhere in the bucket', everything.length > 0 && !/sesame|srv-key|sx-key|oa-key|mi-key|byo-key/.test(everything), everything.length);
  } finally {
    globalThis.fetch = realFetch;
  }
}

// 64s-u: the client's per-device off switch, and the device's mic settings
// riding every upload (the Worker saves them with the take).
{
  const r64 = await worker.default.fetch(new Request('https://dictation.test/'), { ELEVENLABS_API_KEY: 'k', APP_PASSPHRASE: 'sesame' });
  const html64 = await r64.text();
  const store = {};
  const mk64 = () => {
    let w;
    const sent = [];
    const dom = new JSDOM(html64, {
      runScripts: 'dangerously', url: 'https://dictation.test/',
      beforeParse(win) {
        w = win;
        win.isSecureContext = true;
        win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
        win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
        win.AudioContext = MockAudioCtx;
        win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve(mockStream), addEventListener() {} };
        win.MediaRecorder = class {
          constructor() { this.state = 'inactive'; }
          static isTypeSupported() { return false; }
          start() { this.state = 'recording'; }
          stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(4096)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); }
        };
        win.fetch = (url, init) => {
          const fd = init && init.body && init.body.get ? init.body : null;
          if (fd && fd.get('file')) sent.push(fd);
          return new Promise((r) => setTimeout(() => r({
            ok: true, status: 200, headers: { get: () => null },
            text: () => Promise.resolve(JSON.stringify({ text: 'Saved take.', words: [] })),
          }), 20));
        };
        for (const k of Object.keys(store)) win.localStorage.setItem(k, store[k]);
        if (!store.scribe_v2_settings_v9) win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ saveApiKey: true, micGranted: true }));
        win.localStorage.setItem('scribe_v2_passphrase_v9', 'sesame');
      },
    });
    return { dom, win: () => w, doc: dom.window.document, sent };
  };
  const take64c = async (d) => {
    micRms = 0.05;
    d.doc.getElementById('recordBtn').click();
    await sleep(160);
    d.doc.getElementById('recordBtn').click();
    await sleep(600);
  };

  const A = mk64();
  await sleep(300);
  const boxA = A.doc.getElementById('saveTakes');
  const labelA = boxA && boxA.closest('label');
  check('s64s: Diagnostics has the switch, on by default', !!boxA && boxA.checked === true &&
    !!labelA && labelA.textContent.includes('Save my dictations to the cloud for analysis') && !!boxA.closest('#diagnosticsSection'),
    boxA ? String(boxA.checked) + ' ' + (labelA && labelA.textContent) : 'missing');
  await take64c(A);
  const f1 = A.sent[0];
  check('s64t: a take sends the switch and the device\'s mic settings', !!f1 && f1.get('save_take') === '1' &&
    f1.get('noise_suppression') === 'true' && f1.get('echo_cancel') === 'true' && f1.get('mic_gain') === '1' && f1.get('surface') === 'desktop',
    f1 ? JSON.stringify(['save_take', 'noise_suppression', 'echo_cancel', 'mic_gain', 'surface'].map((k) => f1.get(k))) : 'no upload');

  if (boxA) {
    boxA.checked = false;
    boxA.dispatchEvent(new (A.win().Event)('change'));
  }
  await sleep(400);
  await take64c(A);
  const f2 = A.sent[1];
  check('s64u: with the switch off the next take says so (save_take=0)', !!f2 && f2.get('save_take') === '0', f2 ? f2.get('save_take') : 'no upload');
  const savedA = JSON.parse(A.win().localStorage.getItem('scribe_v2_settings_v9') || '{}');
  check('s64u: ...and the choice is saved on this device', savedA.saveTakes === false, JSON.stringify(savedA.saveTakes));
  for (let i = 0; i < A.win().localStorage.length; i++) { const k = A.win().localStorage.key(i); store[k] = A.win().localStorage.getItem(k); }
  A.dom.window.close();

  const B = mk64();
  await sleep(300);
  const boxB = B.doc.getElementById('saveTakes');
  check('s64u: ...it survives a reload', !!boxB && boxB.checked === false, boxB ? String(boxB.checked) : 'missing');
  await take64c(B);
  const f3 = B.sent[0];
  check('s64u: ...and the reloaded page still sends save_take=0', !!f3 && f3.get('save_take') === '0', f3 ? f3.get('save_take') : 'no upload');
  B.dom.window.close();
}

// ===== Scenario 65: the recording indicator is pinned to the top (2026-12-05) =====
// The owner: "The recording status indicator should be essentially pinned to
// the top of the window … I need to be able to see if we're actually
// recording or not." The record band + the capture trace live in #recDock, a
// sticky direct child of <main> (so it stays pinned through the notes AND the
// settings), and a press still waiting for the mic says so on the band
// ("Mic starting — wait", amber) instead of looking idle. jsdom has no layout,
// so the stickiness itself is pinned by the CSS here (and was checked in a
// real Chromium when it landed).
console.log('--- scenario 65: the record band is pinned to the top and shows a slow mic start ---');
{
  const dock = doc.getElementById('recDock');
  const mainEl = doc.querySelector('main');
  const gridEl = doc.querySelector('main > .grid');
  check('s65a: #recDock exists as a direct child of <main>', !!dock && dock.parentElement === mainEl, dock ? dock.parentElement && dock.parentElement.tagName : 'missing');
  check('s65a: ...ahead of the notes and settings grid', !!dock && !!gridEl && !!(dock.compareDocumentPosition(gridEl) & 4));
  check('s65a: ...holding the record band, its pills and the capture trace',
    !!dock && ['recordBtn', 'bandPills', 'micPill', 'filterPill', 'recFeedback', 'waveCanvas', 'recTimer'].every((id) => dock.contains(doc.getElementById(id))));
  check('s65a: the band is no longer inside the primary card (sticky there would stop at the settings)', !doc.getElementById('primaryCard').contains(doc.getElementById('recordBtn')));
  check('s65b: the dock is sticky at the top of the window', /#recDock \{[^}]*position: sticky; top: 0;/.test(html));
  check('s65b: ...with a background that follows the window wash (body -> main -> dock)', /main \{ background-color: inherit; \}/.test(html) && /#recDock \{[^}]*background-color: inherit;/.test(html));
  check('s65b: the phone layout hides it (its overlay owns the screen)', html.includes('body.bigbtn main > #recDock { display: none; }') || /body\.bigbtn main > h1, body\.bigbtn main > \.grid, body\.bigbtn main > #recDock \{ display: none; \}/.test(html));

  const st65 = { auto: true, pending: [], recorders: 0, classes: [] };
  const dom65 = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true });
      win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx; win.WebSocket = MockWS;
      win.navigator.vibrate = () => true;
      Object.defineProperty(win.navigator, 'clipboard', { value: { writeText: (t) => { win._clip = t; return Promise.resolve(); } }, configurable: true });
      win.navigator.mediaDevices = { getUserMedia: () => {
        micTrack.readyState = 'live'; micTrack.muted = false;
        if (st65.auto) return Promise.resolve(mockStream);
        return new Promise((res) => st65.pending.push(() => res(mockStream)));
      }, addEventListener() {} };
      win.MediaRecorder = class {
        constructor() { this.state = 'inactive'; st65.recorders++; }
        static isTypeSupported() { return false; }
        start() { this.state = 'recording'; }
        stop() {
          if (this.state === 'inactive') return;
          this.state = 'inactive';
          if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(2048)], { type: 'audio/webm' }) });
          if (this.onstop) this.onstop();
        }
      };
      win.fetch = (url) => {
        if (String(url).includes('/api/ping')) return Promise.resolve({ ok: true, status: 204, headers: { get: () => null }, text: () => Promise.resolve('') });
        return Promise.resolve({ ok: true, status: 200, headers: { get: () => null }, text: () => Promise.resolve('{"text":"Pinned take."}') });
      };
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ saveApiKey: true, micGranted: true }));
      win.localStorage.setItem('elevenlabs_api_key_browser_v9', 'k-65');
      win.addEventListener('error', (e) => { console.log('PAGE ERROR (65):', e.message); failures++; });
    },
  });
  const W65 = dom65.window, D65 = W65.document;
  const btn65 = () => D65.getElementById('recordBtn');
  const key65 = (code) => D65.dispatchEvent(new W65.KeyboardEvent('keydown', { code: code }));
  const slowStart65 = () => { micTrack.readyState = 'ended'; st65.auto = false; };
  const micReady65 = () => { st65.auto = true; const p = st65.pending.splice(0); p.forEach((f) => f()); };
  await sleep(250);
  micRms = 0.05;
  new W65.MutationObserver(() => st65.classes.push(btn65().className)).observe(btn65(), { attributes: true, attributeFilter: ['class'] });

  // 65c: a warm mic starts in a few ms: the band goes straight to recording, no amber flicker.
  st65.classes.length = 0;
  key65('F13');
  await sleep(300);
  check('s65c: a warm press records at once', btn65().textContent.includes('Stop') && btn65().classList.contains('danger'), btn65().textContent);
  check('s65c: ...and never flashes the "starting" face', !st65.classes.some((c) => c.includes('starting')), st65.classes.join(' | '));
  key65('F14');
  await sleep(600);
  check('s65c: back to idle after the take', btn65().textContent === 'Start recording' && !btn65().classList.contains('starting'), btn65().textContent);

  // 65d: a slow mic start: the band says it is NOT recording yet.
  slowStart65();
  key65('F13');
  await sleep(400);
  check('s65d: a press waiting on the mic shows "Mic starting — wait" on the band', btn65().textContent === 'Mic starting — wait' && btn65().classList.contains('starting'), btn65().textContent + ' / ' + btn65().className);
  check('s65d: ...not the recording face, and no REC in the title (the AutoHotkey bar reads REC only once recording)', !btn65().classList.contains('danger') && !D65.title.includes('REC'), D65.title);
  micReady65();
  await sleep(300);
  check('s65d: once the recorder runs it turns red "Stop recording", the starting face gone', btn65().textContent.includes('Stop') && btn65().classList.contains('danger') && !btn65().classList.contains('starting'), btn65().textContent + ' / ' + btn65().className);
  key65('F14');
  await sleep(600);
  check('s65d: idle again after the take', btn65().textContent === 'Start recording' && btn65().className.trim() === 'primary', btn65().textContent + ' / ' + btn65().className);

  // 65e: a click released before the slow mic started: the band does not stay amber.
  slowStart65();
  key65('F13');
  await sleep(300);
  key65('F14');
  await sleep(30);
  check('s65e: the band still says the mic is starting after the release (nothing recorded yet)', btn65().classList.contains('starting'), btn65().className);
  micReady65();
  await sleep(500);
  check('s65e: the take ends at once and the band returns to idle (no amber left behind)', btn65().textContent === 'Start recording' && !btn65().classList.contains('starting') && !btn65().classList.contains('danger'), btn65().textContent + ' / ' + btn65().className);
  dom65.window.close();
}

// ─────────────────────────────────────────────────────────────────────────────
// 66. ElevenLabs Scribe v3 as its own service (2026-12-06). The owner's A/B on
//     232 saved takes: better on short isolated terms, worse on some long-take
//     medical terms, so it is a CHOICE in Options, never the default. Worker:
//     the same ElevenLabs request with model_id scribe_v3 + numbers_format
//     digits (v2 Medical's request unchanged), the ElevenLabs key (shared or
//     BYO), v2 Medical as a backup for it and it as a backup for v2 Medical,
//     the saved take naming scribe_v3. Client: offered in both lists, the
//     choice rides the upload and persists, a v3 take says so, and the one
//     full stop v3 ends a take with is dropped (never an abbreviation's, a
//     question mark, or a v2 Medical take's).
// ─────────────────────────────────────────────────────────────────────────────
console.log('--- scenario 66: ElevenLabs Scribe v3 as its own service ---');
{
  const realFetch = globalThis.fetch;
  const EL_URL = 'https://api.elevenlabs.io/v1/speech-to-text';
  let modes = {};   // model_id -> 'ok' | 'hang' | 'status'
  let calls = [];
  const jsonRes = (obj, status = 200) => new Response(JSON.stringify(obj), { status, headers: { 'content-type': 'application/json' } });
  globalThis.fetch = async (url, init = {}) => {
    url = String(url);
    const rec = { url, headers: init.headers || {}, form: init.body && typeof init.body.get === 'function' ? init.body : null };
    calls.push(rec);
    if (url === EL_URL) {
      const model = rec.form ? rec.form.get('model_id') : null;
      const mode = modes[model] || 'ok';
      if (mode === 'status') return jsonRes({ detail: { message: 'internal error' } }, 500);
      if (mode === 'hang') {
        return new Promise((resolve, reject) => {
          if (init.signal) init.signal.addEventListener('abort', () => { rec.aborted = true; reject(new DOMException('aborted', 'AbortError')); });
        });
      }
      return jsonRes({ language_code: 'eng', text: model === 'scribe_v3' ? 'Urinary tract infection.' : 'Urinary tract infection',
        words: [{ text: 'Urinary', start: 0.1, end: 0.4, type: 'word', speaker_id: 'speaker_0' }] });
    }
    if (url === 'https://api.mistral.ai/v1/audio/transcriptions') return jsonRes({ model: 'voxtral-small-transcribe-3-0', text: ' Mistral text. ', segments: [] });
    return new Response('unexpected ' + url, { status: 599 });
  };
  const objs = new Map();
  const bucket = {
    async put(k, v) { objs.set(k, typeof v === 'string' ? v : Buffer.from(v instanceof Blob ? await v.arrayBuffer() : v)); return {}; },
    async get(k) { const o = objs.get(k); return o ? { text: async () => String(o) } : null; },
  };
  const pending = [];
  const ctx = { waitUntil: (pr) => { pending.push(pr); } };
  const settle = async () => { while (pending.length) await Promise.all(pending.splice(0)); };
  const env66 = { ELEVENLABS_API_KEY: 'srv-key', APP_PASSPHRASE: 'sesame', MISTRAL_API_KEY: 'mi-key', SONIOX_FALLBACK_AFTER_MS: '150', TAKES: bucket };
  let seed = 3;
  const mkUp = (o = {}) => {
    const a = new Uint8Array(4096); seed++; for (let i = 0; i < a.length; i++) a[i] = (i * seed + 5) % 251;
    const fd = new FormData();
    if (o.byo) fd.append('api_key', 'byo-key'); else fd.append('passphrase', 'sesame');
    fd.append('file', new Blob([a], { type: 'audio/webm' }), 'recording.webm');
    fd.append('file_format', 'other');
    fd.append('timestamps_granularity', 'word');
    fd.append('no_verbatim', 'true');
    fd.append('tag_audio_events', 'false');
    fd.append('diarize', String(Boolean(o.diarize)));
    fd.append('keyterms_json', JSON.stringify(['melena', 'spondylodiscitis']));
    if (o.primary) fd.append('stt_primary', o.primary);
    if (o.backup) fd.append('stt_backup', o.backup);
    return new Request('https://dictation.test/api/transcribe', { method: 'POST', body: fd });
  };
  const elCalls = () => calls.filter((c) => c.url === EL_URL);
  const savedJson = () => [...objs.entries()].filter(([k]) => k.endsWith('.json')).map(([, v]) => JSON.parse(String(v)));

  try {
    // (a) Scribe v3 as the main service: the ordinary request with model_id scribe_v3 + digits
    modes = {}; calls = []; objs.clear();
    let r = await worker.default.fetch(mkUp({ primary: 'scribe_v3', backup: 'none' }), env66, ctx);
    let body = await r.json();
    await settle();
    check('s66a: a Scribe v3 take answers 200 from ONE ElevenLabs call', r.status === 200 && elCalls().length === 1 && calls.length === 1, r.status + '/' + calls.length);
    let f = elCalls()[0].form;
    check('s66a: model_id is scribe_v3 (exactly one)', f.get('model_id') === 'scribe_v3' && f.getAll('model_id').length === 1, f.getAll('model_id').join(','));
    check('s66a: English, temperature 0, single speaker, word timestamps, no_verbatim, no audio events',
      f.get('language_code') === 'en' && f.get('temperature') === '0' && f.get('diarize') === 'false' && f.get('num_speakers') === '1' &&
      f.get('timestamps_granularity') === 'word' && f.get('no_verbatim') === 'true' && f.get('tag_audio_events') === 'false' && f.get('file_format') === 'other',
      [...f.keys()].join(','));
    check('s66a: numbers_format=digits (v3 only)', f.get('numbers_format') === 'digits' && f.getAll('numbers_format').length === 1, f.get('numbers_format'));
    check('s66a: the same fixed seed as v2 Medical', f.get('seed') === '1' && f.getAll('seed').length === 1, f.getAll('seed').join(','));
    check('s66a: no secondary languages, no transcript edit, no entity detection',
      !f.has('secondary_language_codes') && !f.has('transcript_edit') && !f.has('entity_detection') && !f.has('additional_formats'), [...f.keys()].join(','));
    check('s66a: the keyterms ride along', f.getAll('keyterms').join('|') === 'melena|spondylodiscitis', f.getAll('keyterms').join('|'));
    check('s66a: the master key in the header, the access code never upstream',
      elCalls()[0].headers['xi-api-key'] === 'srv-key' && !f.has('passphrase'), elCalls()[0].headers['xi-api-key']);
    check('s66a: the answer says Scribe v3 wrote it (the raw text, period and all)', body.stt_provider === 'scribe_v3' && body.text === 'Urinary tract infection.' && !body.stt_fallback, JSON.stringify(body));
    let saved = savedJson();
    check('s66a: the saved take names the model scribe_v3 and the keyterms it got',
      saved.length === 1 && saved[0].model === 'scribe_v3' && saved[0].provider === 'scribe_v3' && saved[0].primary === 'scribe_v3' &&
      saved[0].keyterms.join('|') === 'melena|spondylodiscitis' && saved[0].text === 'Urinary tract infection.' && !('stt_provider' in saved[0].answer),
      JSON.stringify(saved[0] && { model: saved[0].model, provider: saved[0].provider, keyterms: saved[0].keyterms, text: saved[0].text }));

    // (b) v2 Medical's request is unchanged: its own model, no numbers_format
    modes = {}; calls = []; objs.clear();
    r = await worker.default.fetch(mkUp({ backup: 'none' }), env66, ctx);
    body = await r.json();
    await settle();
    f = elCalls()[0].form;
    check('s66b: a v2 Medical take keeps scribe_v2_medical and sends NO numbers_format',
      f.get('model_id') === 'scribe_v2_medical' && !f.has('numbers_format') && !body.stt_provider, f.get('model_id') + '/' + f.get('numbers_format'));
    check('s66b: ...and is saved under scribe_v2_medical', savedJson()[0] && savedJson()[0].model === 'scribe_v2_medical', JSON.stringify(savedJson()[0] && savedJson()[0].model));

    // (c) v3 stalls: Scribe v2 Medical (the backup) gets the same audio and wins
    modes = { scribe_v3: 'hang' }; calls = []; objs.clear();
    r = await worker.default.fetch(mkUp({ primary: 'scribe_v3', backup: 'elevenlabs', diarize: true }), env66, ctx);
    body = await r.json();
    await settle();
    const [c1, c2] = elCalls();
    check('s66c: a stalled v3 is backed up by v2 Medical (two ElevenLabs calls, v3 first)',
      elCalls().length === 2 && c1.form.get('model_id') === 'scribe_v3' && c2.form.get('model_id') === 'scribe_v2_medical', elCalls().map((c) => c.form.get('model_id')).join(','));
    check('s66c: ...with the same audio, byte for byte',
      Buffer.from(await c1.form.get('file').arrayBuffer()).equals(Buffer.from(await c2.form.get('file').arrayBuffer())), '');
    check('s66c: ...the backup asks v2 Medical in its own shape (no numbers_format, diarize kept)',
      !c2.form.has('numbers_format') && c2.form.get('diarize') === 'true' && !c2.form.has('num_speakers'), [...c2.form.keys()].join(','));
    check('s66c: the answer names v2 Medical as the backup and why', body.stt_provider === 'elevenlabs' && /^Scribe v3 had not answered after/.test(body.stt_fallback || '') && body.text === 'Urinary tract infection', JSON.stringify(body));
    check('s66c: the stalled v3 request is abandoned', c1.aborted === true, c1.aborted);
    saved = savedJson();
    check('s66c: the saved take names the backup model', saved[0] && saved[0].primary === 'scribe_v3' && saved[0].provider === 'elevenlabs' && saved[0].model === 'scribe_v2_medical' && saved[0].fallback === true,
      JSON.stringify(saved[0] && { primary: saved[0].primary, provider: saved[0].provider, model: saved[0].model }));

    // (d) v2 Medical fails: Scribe v3 as ITS backup carries the take
    modes = { scribe_v2_medical: 'status' }; calls = []; objs.clear();
    r = await worker.default.fetch(mkUp({ backup: 'scribe_v3' }), env66, ctx);
    body = await r.json();
    await settle();
    check('s66d: Scribe v3 can back up v2 Medical', r.status === 200 && body.stt_provider === 'scribe_v3' && /^ElevenLabs returned an error/.test(body.stt_fallback || '') &&
      elCalls().map((c) => c.form.get('model_id')).join(',') === 'scribe_v2_medical,scribe_v3', JSON.stringify(body));

    // (e) Both fail: one loud failure naming both
    modes = { scribe_v3: 'status', scribe_v2_medical: 'status' }; calls = []; objs.clear();
    r = await worker.default.fetch(mkUp({ primary: 'scribe_v3', backup: 'elevenlabs' }), env66, ctx);
    body = await r.json();
    await settle();
    check('s66e: both ElevenLabs models failing is one failure naming both', r.status === 500 && /^Scribe v3 HTTP 500.*the ElevenLabs fallback failed too/.test(body.error || ''), r.status + ' ' + JSON.stringify(body));

    // (f) A BYO ElevenLabs key can use Scribe v3 (its own key), never the owner's backup accounts, never saved
    modes = {}; calls = []; objs.clear();
    r = await worker.default.fetch(mkUp({ byo: true, primary: 'scribe_v3' }), env66, ctx);
    body = await r.json();
    await settle();
    check('s66f: a BYO key gets Scribe v3 on its own key',
      r.status === 200 && body.stt_provider === 'scribe_v3' && !body.stt_note && elCalls().length === 1 &&
      elCalls()[0].form.get('model_id') === 'scribe_v3' && elCalls()[0].headers['xi-api-key'] === 'byo-key', JSON.stringify(body));
    check('s66f: ...with no backup on the owner\'s accounts, and nothing saved', calls.length === 1 && objs.size === 0, calls.length + '/' + objs.size);

    // (g) An unknown model name is never sent: v2 Medical
    modes = {}; calls = []; objs.clear();
    r = await worker.default.fetch(mkUp({ primary: 'scribe_v9', backup: 'none' }), env66, ctx);
    await r.json();
    await settle();
    check('s66g: an unknown service falls back to v2 Medical', elCalls()[0] && elCalls()[0].form.get('model_id') === 'scribe_v2_medical' && !elCalls()[0].form.has('numbers_format'),
      elCalls()[0] && elCalls()[0].form.get('model_id'));
  } finally {
    globalThis.fetch = realFetch;
  }

  // ── the client ──
  const html66 = await (await worker.default.fetch(new Request('https://dictation.test/'),
    { ELEVENLABS_API_KEY: 'k', APP_PASSPHRASE: 'sesame', MISTRAL_API_KEY: 'mi' })).text();
  const store = {};
  const mk66 = (answer) => {
    let w;
    const sent = [];
    const dom = new JSDOM(html66, {
      runScripts: 'dangerously', url: 'https://dictation.test/',
      beforeParse(win) {
        w = win;
        win.isSecureContext = true;
        win.navigator.clipboard = { writeText: (t) => { win._clip = t; return Promise.resolve(); } };
        win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
        win.AudioContext = MockAudioCtx;
        win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve(mockStream), addEventListener() {} };
        win.MediaRecorder = class {
          constructor() { this.state = 'inactive'; }
          static isTypeSupported() { return false; }
          start() { this.state = 'recording'; }
          stop() { if (this.state === 'inactive') return; this.state = 'inactive'; if (this.ondataavailable) this.ondataavailable({ data: new win.Blob([new Uint8Array(4096)], { type: 'audio/webm' }) }); if (this.onstop) this.onstop(); }
        };
        win.fetch = (url, init) => {
          const fd = init && init.body && init.body.get ? init.body : null;
          if (fd) sent.push({ url: String(url), primary: fd.get('stt_primary'), backup: fd.get('stt_backup') });
          return new Promise((res) => setTimeout(() => res({
            ok: true, status: 200, headers: { get: () => null },
            text: () => Promise.resolve(JSON.stringify(answer())),
          }), 20));
        };
        for (const k of Object.keys(store)) win.localStorage.setItem(k, store[k]);
        if (!store.scribe_v2_settings_v9) win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify({ saveApiKey: true, micGranted: true }));
        win.localStorage.setItem('scribe_v2_passphrase_v9', 'sesame');
      },
    });
    return { dom, win: () => w, doc: dom.window.document, sent };
  };
  const take66 = async (d) => {
    micRms = 0.05;
    d.doc.getElementById('recordBtn').click();
    await sleep(160);
    d.doc.getElementById('recordBtn').click();
    await sleep(600);
  };
  const opt = (d, sel, v) => [...d.doc.getElementById(sel).options].find((o) => o.value === v);

  let reply = () => ({ text: 'Ordinary note' });
  const A = mk66(() => reply());
  await sleep(200);
  check('s66h: Scribe v3 is offered as the main service and as a backup, never greyed out',
    opt(A, 'sttPrimary', 'scribe_v3') && opt(A, 'sttBackup', 'scribe_v3') && !opt(A, 'sttPrimary', 'scribe_v3').disabled && !opt(A, 'sttBackup', 'scribe_v3').disabled &&
    opt(A, 'sttPrimary', 'scribe_v3').textContent === 'ElevenLabs Scribe v3' && opt(A, 'sttBackup', 'scribe_v3').textContent === 'ElevenLabs Scribe v3',
    opt(A, 'sttPrimary', 'scribe_v3') && opt(A, 'sttPrimary', 'scribe_v3').textContent);
  check('s66h: the backup list names v2 Medical in full beside it', opt(A, 'sttBackup', 'elevenlabs').textContent === 'ElevenLabs Scribe v2 Medical', opt(A, 'sttBackup', 'elevenlabs').textContent);
  check('s66h: v2 Medical stays the default', A.doc.getElementById('sttPrimary').value === 'elevenlabs' && A.doc.getElementById('sttBackup').value === 'mistral',
    A.doc.getElementById('sttPrimary').value + '/' + A.doc.getElementById('sttBackup').value);

  const selP = A.doc.getElementById('sttPrimary');
  selP.value = 'scribe_v3';
  selP.dispatchEvent(new (A.win().Event)('change'));
  check('s66i: choosing Scribe v3 keeps the Mistral backup and says so',
    A.doc.getElementById('sttBackup').value === 'mistral' &&
    /Transcription service: ElevenLabs Scribe v3, backed up by Mistral\./.test(A.doc.getElementById('status').textContent), A.doc.getElementById('status').textContent);
  const hint = A.doc.getElementById('sttHint').textContent;
  check('s66i: the hint says v3 starts at the release, writes digits and loses its final full stop',
    /Only Scribe v2 Medical uploads while you dictate, so Scribe v3 starts when you let go/.test(hint) && /digits/.test(hint) && /full stop/.test(hint), hint);

  reply = () => ({ text: 'Urinary tract infection.', words: [], stt_provider: 'scribe_v3' });
  await take66(A);
  check('s66j: the take asks for Scribe v3, backed up by Mistral', A.sent.length === 1 && A.sent[0].primary === 'scribe_v3' && A.sent[0].backup === 'mistral', JSON.stringify(A.sent));
  const st = A.doc.getElementById('status');
  check('s66j: a v3 take says so, as a clean success', /Transcribed by ElevenLabs Scribe v3\./.test(st.textContent) && st.className.includes('ok') && st.textContent.includes('Done!'), st.className + ' | ' + st.textContent);
  check('s66j: the final full stop is dropped from what is copied', A.win()._clip === 'Urinary tract infection ', JSON.stringify(A.win()._clip));
  const hist = JSON.parse(A.win().localStorage.getItem('scribe_v2_transcripts_v9') || '[]');
  check('s66j: the note is saved without it, tagged scribe_v3', hist[0] && hist[0].text.trim() === 'Urinary tract infection' && hist[0].stt === 'scribe_v3', JSON.stringify(hist[0]));
  const metaText = [...A.doc.querySelectorAll('#deskNotes .bnote-time')].map((m) => m.textContent).join(' | ');
  check('s66j: the note card shows "via Scribe v3"', metaText.includes('via Scribe v3'), metaText);
  const ring = JSON.parse(A.win().localStorage.getItem('scribe_v2_timing_v9') || '[]');
  check('s66j: the timing log names Scribe v3 and why it did not stream',
    ring[0] && ring[0].primary === 'scribe_v3' && ring[0].provider === 'scribe_v3' && ring[0].fallback === false && /streams only to Scribe v2 Medical/.test(ring[0].pathNote || ''), JSON.stringify(ring[0]));

  // What the trim leaves alone
  const clipAfter = async (text, provider, extra) => {
    reply = () => Object.assign({ text, words: [] }, provider ? { stt_provider: provider } : {}, extra || {});
    await take66(A);
    return A.win()._clip;
  };
  check('s66k: an abbreviation keeps its period', await clipAfter('Pain began at 3:00 a.m.', 'scribe_v3') === 'Pain began at 3:00 a.m. ', JSON.stringify(A.win()._clip));
  check('s66k: a question mark stays', await clipAfter('Any chest pain?', 'scribe_v3') === 'Any chest pain? ', JSON.stringify(A.win()._clip));
  check('s66k: only the LAST full stop goes', await clipAfter('Cough for 2 weeks. No fever.', 'scribe_v3') === 'Cough for 2 weeks. No fever ', JSON.stringify(A.win()._clip));
  check('s66k: a v2 Medical take (the backup) keeps its period',
    await clipAfter('Ends with a period.', 'elevenlabs', { stt_fallback: 'Scribe v3 had not answered after 4 s' }) === 'Ends with a period. ' &&
    /Transcribed by ElevenLabs — Scribe v3 had not answered after 4 s\./.test(st.textContent), JSON.stringify(A.win()._clip) + ' | ' + st.textContent);

  // The speaker filter's rebuilt text loses the final full stop too
  reply = () => ({
    text: 'Patient has urinary infection. Hello.', stt_provider: 'scribe_v3',
    words: [
      { text: 'Patient', start: 0.0, end: 0.3, type: 'word', speaker_id: 'speaker_0' },
      { text: 'has', start: 0.3, end: 0.5, type: 'word', speaker_id: 'speaker_0' },
      { text: 'urinary', start: 0.5, end: 0.8, type: 'word', speaker_id: 'speaker_0' },
      { text: 'infection.', start: 0.8, end: 1.1, type: 'word', speaker_id: 'speaker_0' },
      { text: 'Hello.', start: 1.2, end: 1.4, type: 'word', speaker_id: 'speaker_1' },
    ],
  });
  await take66(A);
  check('s66l: a filtered v3 take is copied without the other voice and without the final full stop', A.win()._clip === 'Patient has urinary infection ', JSON.stringify(A.win()._clip));

  // Persisted per device
  check('s66m: the choice is saved', JSON.parse(A.win().localStorage.getItem('scribe_v2_settings_v9')).sttPrimary === 'scribe_v3', A.win().localStorage.getItem('scribe_v2_settings_v9'));
  Object.assign(store, { scribe_v2_settings_v9: A.win().localStorage.getItem('scribe_v2_settings_v9') });
  A.dom.window.close();
  reply = () => ({ text: 'Reloaded.', words: [], stt_provider: 'scribe_v3' });
  const B = mk66(() => reply());
  await sleep(200);
  check('s66m: ...and survives a reload', B.doc.getElementById('sttPrimary').value === 'scribe_v3', B.doc.getElementById('sttPrimary').value);
  await take66(B);
  check('s66m: ...and rides the next take', B.sent[0] && B.sent[0].primary === 'scribe_v3', JSON.stringify(B.sent));
  B.dom.window.close();
}

// ─────────────────────────────────────────────────────────────────────────────
// 67. [DATA] Proofreading the saved takes (/review). The owner listens to each
//     saved take and confirms or fixes its transcript; the corrected text is
//     the reference a dataset is built on. Behind the access code; the review
//     is its own object (reviews/<sha>.json) so it never touches the saved
//     take, and a re-save of the take can never erase it.
// ─────────────────────────────────────────────────────────────────────────────
console.log('--- scenario 67: proofreading the saved takes ---');
{
  const hex67 = (s) => createHash('sha256').update(s).digest('hex');
  const mkBucket67 = () => {
    const objs = new Map();
    let clock = Date.parse('2026-12-05T10:00:00Z');
    const b = {
      objs, pageMax: 2, lists: 0,
      async put(k, v, o = {}) {
        let buf;
        if (typeof v === 'string') buf = Buffer.from(v);
        else if (v instanceof ArrayBuffer) buf = Buffer.from(new Uint8Array(v));
        else if (ArrayBuffer.isView(v)) buf = Buffer.from(v.buffer, v.byteOffset, v.byteLength);
        else buf = Buffer.from(await v.arrayBuffer());
        objs.set(k, { buf, httpMetadata: o.httpMetadata || {}, customMetadata: o.customMetadata || {}, uploaded: new Date(clock += 60000) });
        return {};
      },
      async get(k) {
        const o = objs.get(k);
        if (!o) return null;
        return {
          key: k, size: o.buf.length, uploaded: o.uploaded, httpMetadata: o.httpMetadata, customMetadata: o.customMetadata,
          text: async () => o.buf.toString(),
          json: async () => JSON.parse(o.buf.toString()),
          arrayBuffer: async () => o.buf.buffer.slice(o.buf.byteOffset, o.buf.byteOffset + o.buf.length),
          get body() { return new Blob([o.buf]).stream(); },
        };
      },
      async head(k) {
        const o = objs.get(k);
        return o ? { key: k, size: o.buf.length, uploaded: o.uploaded, httpMetadata: o.httpMetadata, customMetadata: o.customMetadata } : null;
      },
      // Real R2 pages at 1000; this one pages at pageMax so a handler that
      // ignores `truncated` misses takes.
      async list(opts = {}) {
        b.lists++;
        const prefix = opts.prefix || '';
        const keys = [...objs.keys()].filter((k) => k.startsWith(prefix)).sort();
        const start = opts.cursor ? Number(opts.cursor) : 0;
        const n = Math.min(opts.limit || 1000, b.pageMax);
        const page = keys.slice(start, start + n);
        const withMeta = (opts.include || []).includes('customMetadata');
        return {
          objects: page.map((k) => { const o = objs.get(k); return Object.assign({ key: k, size: o.buf.length, uploaded: o.uploaded }, withMeta ? { customMetadata: o.customMetadata } : {}); }),
          truncated: start + n < keys.length,
          cursor: start + n < keys.length ? String(start + n) : undefined,
        };
      },
    };
    return b;
  };
  const w67 = (t, s, e, spk) => ({ text: t, start: s, end: e, type: 'word', speaker_id: spk || 'speaker_0', logprob: -0.01 });
  const sp67 = (s, e) => ({ text: ' ', start: s, end: e, type: 'spacing', speaker_id: 'speaker_0' });
  const seedTake = async (b, id, o) => {
    const ext = o.ext || 'webm';
    const audio = Buffer.from(o.audio || ('AUDIO-' + id));
    await b.put('takes/' + id + '.' + ext, audio, { httpMetadata: { contentType: o.type || 'audio/webm;codecs=opus' } });
    const rec = {
      v: 1, saved_at: o.saved_at, audio_file: id + '.' + ext, audio_sha256: id, audio_bytes: audio.length,
      audio_type: o.type || 'audio/webm;codecs=opus', rec_ms: o.rec_ms, route: 'batch', ok: true, status: 200,
      primary: o.provider, provider: o.provider, fallback: false, fallback_reason: null, model: o.model,
      text: o.text, answer: { language_code: 'eng', text: o.text, words: o.words || [], audio_duration_secs: o.rec_ms / 1000 },
      error: null, first_error: null, keyterms: ['hematochezia'], seed: 1, diarize: true,
      noise_suppression: false, echo_cancel: false, mic_gain: 2, surface: 'desktop',
    };
    await b.put('takes/' + id + '.json', JSON.stringify(rec), { httpMetadata: { contentType: 'application/json' } });
    return { audio, rec };
  };
  const T1 = hex67('take-1'), T2 = hex67('take-2'), T3 = hex67('take-3');
  const bucket = mkBucket67();
  const t1 = await seedTake(bucket, T1, {
    saved_at: '2026-12-05T10:01:00.000Z', rec_ms: 2300, provider: 'elevenlabs', model: 'scribe_v2_medical',
    text: 'Chest pain for 2 days.', words: [w67('Chest', 0.1, 0.4), sp67(0.4, 0.45), w67('pain', 0.45, 0.7), sp67(0.7, 0.75), w67('for', 0.75, 0.9), w67('2', 0.9, 1.0), w67('days.', 1.0, 1.4)],
  });
  await seedTake(bucket, T2, {
    saved_at: '2026-12-05T10:03:00.000Z', rec_ms: 3100, provider: 'elevenlabs', model: 'scribe_v2_medical',
    text: 'No fever or chills. Hello there.',
    words: [w67('No', 0.1, 0.3), w67('fever', 0.3, 0.6), w67('or', 0.6, 0.7), w67('chills.', 0.7, 1.1), w67('Hello', 1.5, 1.8, 'speaker_1'), w67('there.', 1.8, 2.1, 'speaker_1')],
  });
  const t3 = await seedTake(bucket, T3, {
    saved_at: '2026-12-05T10:05:00.000Z', rec_ms: 1200, provider: 'scribe_v3', model: 'scribe_v3', ext: 'mp4', type: 'audio/mp4',
    text: 'Ankle swelling.', words: [w67('Ankle', 0.1, 0.5), w67('swelling.', 0.5, 1.0)],
  });
  const ctx = { waitUntil() {} };
  const env67 = { ELEVENLABS_API_KEY: 'srv-key', APP_PASSPHRASE: 'sesame', TAKES: bucket };
  const call = (path, o = {}, env = env67) => worker.default.fetch(new Request('https://dictation.test' + path, {
    method: o.method || 'GET',
    headers: Object.assign({}, o.code === undefined ? { 'x-app-auth': 'sesame' } : (o.code === null ? {} : { 'x-app-auth': o.code }), o.body !== undefined ? { 'content-type': 'application/json' } : {}),
    body: o.body !== undefined ? (typeof o.body === 'string' ? o.body : JSON.stringify(o.body)) : undefined,
  }), env, ctx);

  // (a) the page, and who may use it
  const page = await call('/review', { code: null });
  const pageHtml = await page.text();
  check('s67a: /review serves a page, never cached', page.status === 200 && /text\/html/.test(page.headers.get('content-type') || '') && page.headers.get('cache-control') === 'no-store', page.status + ' ' + page.headers.get('content-type'));
  const pageJs = pageHtml.slice(pageHtml.indexOf('<script>') + 8, pageHtml.indexOf('</' + 'script>'));
  let parses = true;
  try { new Function(pageJs); } catch (e) { parses = String(e); }
  check('s67a: ...whose script parses', pageJs.length > 200 && parses === true, parses);
  check('s67a: ...and another site cannot frame it', /frame-ancestors 'none'/.test(page.headers.get('content-security-policy') || '') && page.headers.get('x-frame-options') === 'DENY', page.headers.get('content-security-policy') + ' ' + page.headers.get('x-frame-options'));
  check('s67a: no access code -> 401, nothing listed', (await call('/api/review/takes', { code: null })).status === 401);
  check('s67a: a wrong access code -> 401', (await call('/api/review/takes', { code: 'nope' })).status === 401);
  check('s67a: a server with no access code (BYO) -> 403', (await call('/api/review/takes', {}, { ELEVENLABS_API_KEY: 'k', TAKES: bucket })).status === 403);
  check('s67a: no TAKES bucket -> 503', (await call('/api/review/takes', {}, { ELEVENLABS_API_KEY: 'k', APP_PASSPHRASE: 'sesame' })).status === 503);

  // (b) the list: every take, newest first, audio files not counted
  let r = await call('/api/review/takes');
  let body = await r.json();
  const ids = (body.takes || []).map((t) => t.id);
  check('s67b: the list holds every take, newest first, across R2 pages', r.status === 200 && JSON.stringify(ids) === JSON.stringify([T3, T2, T1]), JSON.stringify(ids));
  check('s67b: ...none reviewed yet', (body.takes || []).every((t) => t.review === null), JSON.stringify(body.takes));

  // (c) one take: what the page shows
  r = await call('/api/review/takes/' + T2);
  body = await r.json();
  check('s67c: a take comes with its raw text, service and length', r.status === 200 && body.text === 'No fever or chills. Hello there.' && body.model === 'scribe_v2_medical' && body.provider === 'elevenlabs' && body.rec_ms === 3100, JSON.stringify(body).slice(0, 300));
  check('s67c: ...its words with their speakers (spacing dropped)', Array.isArray(body.words) && body.words.length === 6 && body.words[4].speaker_id === 'speaker_1' && body.words[4].text === 'Hello', JSON.stringify(body.words));
  check('s67c: ...and no review yet', body.review === null, JSON.stringify(body.review));
  check('s67c: an unknown take -> 404', (await call('/api/review/takes/' + hex67('nope'))).status === 404);
  check('s67c: a malformed id -> 400', (await call('/api/review/takes/..%2Fsecrets')).status === 400);

  // (d) the audio, exactly as saved, typed from the take
  r = await call('/api/review/takes/' + T1 + '/audio');
  let bytes = Buffer.from(await r.arrayBuffer());
  check('s67d: the audio comes back byte for byte, typed webm', r.status === 200 && bytes.equals(t1.audio) && /^audio\/webm/.test(r.headers.get('content-type') || ''), r.status + ' ' + r.headers.get('content-type'));
  r = await call('/api/review/takes/' + T3 + '/audio');
  bytes = Buffer.from(await r.arrayBuffer());
  check('s67d: an iPhone take is served from its .mp4 as audio/mp4', r.status === 200 && bytes.equals(t3.audio) && r.headers.get('content-type') === 'audio/mp4', r.status + ' ' + r.headers.get('content-type'));
  check('s67d: no access code, no audio', (await call('/api/review/takes/' + T1 + '/audio', { code: null })).status === 401);
  // The type comes from the file's own name, never the label the client sent
  // when it saved the take (a label like text/html must not be served as a page)
  const T4 = hex67('take-4');
  const t4 = await seedTake(bucket, T4, { saved_at: '2026-12-05T10:07:00.000Z', rec_ms: 900, provider: 'elevenlabs', model: 'scribe_v2_medical', type: 'text/html; webm', text: 'x' });
  r = await call('/api/review/takes/' + T4 + '/audio');
  bytes = Buffer.from(await r.arrayBuffer());
  check('s67d: a take saved with a strange label is still served as audio/webm, not sniffed', r.status === 200 && bytes.equals(t4.audio) && r.headers.get('content-type') === 'audio/webm' && r.headers.get('x-content-type-options') === 'nosniff', r.status + ' ' + r.headers.get('content-type') + ' ' + r.headers.get('x-content-type-options'));
  bucket.objs.delete('takes/' + T4 + '.json'); bucket.objs.delete('takes/' + T4 + '.webm');

  // (e) saving a review
  const takeJsonBefore = Buffer.from(bucket.objs.get('takes/' + T1 + '.json').buf);
  r = await call('/api/review/takes/' + T1, { method: 'PUT', body: { text: '  Chest pain for 2 days.  ', unusable: false, noisy: false } });
  body = await r.json();
  const rev1 = bucket.objs.get('reviews/' + T1 + '.json');
  const rev1j = rev1 ? JSON.parse(rev1.buf.toString()) : {};
  check('s67e: the text as the service wrote it is saved as CORRECT', r.status === 200 && body.review && body.review.verdict === 'ok' && rev1j.verdict === 'ok' && rev1j.text === 'Chest pain for 2 days.', r.status + ' ' + JSON.stringify(body));
  check('s67e: ...in its own object, with the raw text and the service beside it', rev1j.raw_text === 'Chest pain for 2 days.' && rev1j.model === 'scribe_v2_medical' && rev1j.id === T1 && typeof rev1j.reviewed_at === 'string' && rev1.customMetadata.verdict === 'ok', JSON.stringify(rev1j) + ' ' + JSON.stringify(rev1 && rev1.customMetadata));
  check('s67e: ...and the saved take is untouched', bucket.objs.get('takes/' + T1 + '.json').buf.equals(takeJsonBefore));
  r = await call('/api/review/takes/' + T2, { method: 'PUT', body: { text: 'No fever or chills.', unusable: false, noisy: true } });
  body = await r.json();
  check('s67e: a changed text is saved as FIXED, noisy kept', r.status === 200 && body.review.verdict === 'fixed' && body.review.text === 'No fever or chills.' && body.review.noisy === true && body.review.raw_text === 'No fever or chills. Hello there.', JSON.stringify(body));
  r = await call('/api/review/takes/' + T3, { method: 'PUT', body: { text: 'whatever', unusable: true, noisy: false } });
  body = await r.json();
  check('s67e: UNUSABLE keeps no reference text', r.status === 200 && body.review.verdict === 'unusable' && body.review.text === null, JSON.stringify(body));
  r = await call('/api/review/takes');
  body = await r.json();
  const verdicts = Object.fromEntries((body.takes || []).map((t) => [t.id, t.review]));
  check('s67e: the list shows each verdict', verdicts[T1] === 'ok' && verdicts[T2] === 'fixed' && verdicts[T3] === 'unusable', JSON.stringify(verdicts));
  r = await call('/api/review/takes/' + T2);
  body = await r.json();
  check('s67e: the take comes back with its review', body.review && body.review.verdict === 'fixed' && body.review.text === 'No fever or chills.' && body.review.noisy === true, JSON.stringify(body.review));
  r = await call('/api/review/takes/' + T2, { method: 'PUT', body: { text: 'No fever or chills. Hello there.', unusable: false, noisy: true } });
  body = await r.json();
  check('s67e: re-reviewing replaces the review', body.review && body.review.verdict === 'ok' && JSON.parse(bucket.objs.get('reviews/' + T2 + '.json').buf.toString()).verdict === 'ok', JSON.stringify(body));

  // (e2) what is refused
  const nObjs = bucket.objs.size;
  check('s67e2: a review of a take that does not exist -> 404', (await call('/api/review/takes/' + hex67('ghost'), { method: 'PUT', body: { text: 'x' } })).status === 404);
  check('s67e2: a body that is not JSON -> 400', (await call('/api/review/takes/' + T1, { method: 'PUT', body: '{nope' })).status === 400);
  check('s67e2: a text that is not a string -> 400', (await call('/api/review/takes/' + T1, { method: 'PUT', body: { text: 42 } })).status === 400);
  check('s67e2: an EMPTY text is not a reference -> 400 (mark it unusable instead)', (await call('/api/review/takes/' + T1, { method: 'PUT', body: { text: '' } })).status === 400);
  check('s67e2: ...nor one of only spaces', (await call('/api/review/takes/' + T1, { method: 'PUT', body: { text: '  \n ' } })).status === 400);
  check('s67e2: an oversized review -> 413', (await call('/api/review/takes/' + T1, { method: 'PUT', body: { text: 'x'.repeat(70000) } })).status === 413);
  check('s67e2: no access code, no write', (await call('/api/review/takes/' + T1, { method: 'PUT', code: null, body: { text: 'hacked' } })).status === 401);
  check('s67e2: ...and nothing refused wrote anything', bucket.objs.size === nObjs && JSON.parse(bucket.objs.get('reviews/' + T1 + '.json').buf.toString()).text === 'Chest pain for 2 days.');

  // (f) the page itself, wired to the real handler
  const bucketF = mkBucket67();
  await seedTake(bucketF, T1, { saved_at: '2026-12-05T10:01:00.000Z', rec_ms: 2300, provider: 'elevenlabs', model: 'scribe_v2_medical', text: 'Chest pain for 2 days.', words: [w67('Chest', 0.1, 0.4), w67('pain', 0.45, 0.7)] });
  await seedTake(bucketF, T2, {
    saved_at: '2026-12-05T10:03:00.000Z', rec_ms: 3100, provider: 'elevenlabs', model: 'scribe_v2_medical', text: 'No fever or chills. Hello there.',
    words: [w67('No', 0.1, 0.3), w67('fever', 0.3, 0.6), w67('or', 0.6, 0.7), w67('chills.', 0.7, 1.1), w67('Hello', 1.5, 1.8, 'speaker_1'), w67('there.', 1.8, 2.1, 'speaker_1')],
  });
  await seedTake(bucketF, T3, { saved_at: '2026-12-05T10:05:00.000Z', rec_ms: 1200, provider: 'scribe_v3', model: 'scribe_v3', ext: 'mp4', type: 'audio/mp4', text: 'Ankle swelling.', words: [w67('Ankle', 0.1, 0.5)] });
  const envF = { ELEVENLABS_API_KEY: 'srv-key', APP_PASSPHRASE: 'sesame', TAKES: bucketF };
  const reviewOf = (id) => { const o = bucketF.objs.get('reviews/' + id + '.json'); return o ? JSON.parse(o.buf.toString()) : null; };
  const mkPage = (stored, envX, hook) => {
    const calls = [];
    const dom = new JSDOM(pageHtml, {
      runScripts: 'dangerously', url: 'https://dictation.test/review',
      beforeParse(win) {
        if (stored !== undefined) win.localStorage.setItem('scribe_v2_passphrase_v9', stored);
        win.URL.createObjectURL = () => 'blob:take-' + calls.length; win.URL.revokeObjectURL = () => {};
        win.HTMLMediaElement.prototype.play = function () { this._played = (this._played || 0) + 1; return Promise.resolve(); };
        win.HTMLMediaElement.prototype.pause = function () {};
        win.HTMLMediaElement.prototype.load = function () {};
        win.fetch = (url, init = {}) => {
          calls.push({ url: String(url), method: init.method || 'GET', auth: init.headers && (init.headers['x-app-auth'] || (init.headers.get && init.headers.get('x-app-auth'))) });
          const go = () => worker.default.fetch(new Request(new URL(String(url), 'https://dictation.test/').href, { method: init.method || 'GET', headers: init.headers, body: init.body }), envX || envF, ctx);
          return hook ? hook(String(url), init.method || 'GET', go) : go();
        };
      },
    });
    return { dom, doc: dom.window.document, win: dom.window, calls };
  };
  const waitFor = async (fn, ms = 2000) => { const t0 = Date.now(); while (Date.now() - t0 < ms) { if (fn()) return true; await sleep(10); } return fn(); };
  const P = mkPage('sesame');
  const tx = () => P.doc.getElementById('text');
  await waitFor(() => tx() && tx().value === 'Ankle swelling.');
  check('s67f: the page opens on the NEWEST take to review, with its text', tx() && tx().value === 'Ankle swelling.', tx() && JSON.stringify(tx().value));
  check('s67f: ...says how many are left', /3 to review/.test(P.doc.getElementById('progress').textContent), P.doc.getElementById('progress').textContent);
  check('s67f: ...plays its audio', await waitFor(() => /^blob:/.test(P.doc.getElementById('player').src) && P.doc.getElementById('player')._played >= 1), P.doc.getElementById('player').src);
  check('s67f: ...and sends the saved access code in a header, never the URL', P.calls.length > 0 && P.calls.every((c) => c.auth === 'sesame' && !/sesame/.test(c.url)), JSON.stringify(P.calls));
  tx().dispatchEvent(new P.win.KeyboardEvent('keydown', { key: 'Enter', bubbles: true, cancelable: true }));
  await waitFor(() => reviewOf(T3) && tx().value === 'No fever or chills. Hello there.');
  check('s67f: Enter on an unchanged text saves it as CORRECT', reviewOf(T3) && reviewOf(T3).verdict === 'ok' && reviewOf(T3).text === 'Ankle swelling.', JSON.stringify(reviewOf(T3)));
  check('s67f: ...and moves to the next take', tx().value === 'No fever or chills. Hello there.', JSON.stringify(tx().value));
  check('s67f: a take with two voices names the other one', /Hello there/.test(P.doc.getElementById('voices').textContent) && !P.doc.getElementById('voices').hidden, P.doc.getElementById('voices').textContent);
  tx().value = 'No fever or chills.';
  tx().dispatchEvent(new P.win.Event('input', { bubbles: true }));
  P.doc.getElementById('noisy').click();
  tx().dispatchEvent(new P.win.KeyboardEvent('keydown', { key: 'Enter', bubbles: true, cancelable: true }));
  await waitFor(() => reviewOf(T2) && tx().value === 'Chest pain for 2 days.');
  check('s67f: an edited text is saved as FIXED, with Noisy', reviewOf(T2) && reviewOf(T2).verdict === 'fixed' && reviewOf(T2).text === 'No fever or chills.' && reviewOf(T2).noisy === true, JSON.stringify(reviewOf(T2)));
  check('s67f: Noisy does not carry over to the next take', P.doc.getElementById('noisy').checked === false);
  check('s67f: one take with one voice shows no voices line', P.doc.getElementById('voices').hidden === true, P.doc.getElementById('voices').textContent);
  P.doc.getElementById('unusableBtn').click();
  await waitFor(() => reviewOf(T1) && /caught up/i.test(P.doc.getElementById('progress').textContent));
  check('s67f: Unusable saves no reference', reviewOf(T1) && reviewOf(T1).verdict === 'unusable' && reviewOf(T1).text === null, JSON.stringify(reviewOf(T1)));
  check('s67f: after the last take it says so', /caught up/i.test(P.doc.getElementById('progress').textContent), P.doc.getElementById('progress').textContent);
  const filter = P.doc.getElementById('filter');
  filter.value = 'all';
  filter.dispatchEvent(new P.win.Event('change', { bubbles: true }));
  await waitFor(() => tx().value === 'Ankle swelling.' && /correct/i.test(P.doc.getElementById('reviewed').textContent));
  check('s67f: "All" brings reviewed takes back, newest first, with their verdict', tx().value === 'Ankle swelling.' && /correct/i.test(P.doc.getElementById('reviewed').textContent), tx().value + ' | ' + P.doc.getElementById('reviewed').textContent);
  P.doc.getElementById('skipBtn').click();
  await waitFor(() => tx().value === 'No fever or chills.');
  check('s67f: ...a fixed take shows YOUR text, not the service\'s', tx().value === 'No fever or chills.' && /fixed/i.test(P.doc.getElementById('reviewed').textContent), tx().value + ' | ' + P.doc.getElementById('reviewed').textContent);
  P.doc.getElementById('prevBtn').click();
  await waitFor(() => tx().value === 'Ankle swelling.');
  check('s67f: Back returns to the previous take', tx().value === 'Ankle swelling.', tx().value);
  P.dom.window.close();

  // (g) no saved code: the page asks, says a wrong one, loads with the right one
  const Q = mkPage(undefined);
  await sleep(100);
  const codeBox = Q.doc.getElementById('codeBox');
  check('s67g: with no saved access code the page asks for it', codeBox && !codeBox.hidden, codeBox && codeBox.outerHTML.slice(0, 120));
  check('s67g: ...and asks the server for nothing first', Q.calls.length === 0, JSON.stringify(Q.calls));
  Q.doc.getElementById('code').value = 'wrong';
  Q.doc.getElementById('codeBtn').click();
  await waitFor(() => /access code/i.test(Q.doc.getElementById('codeErr').textContent));
  check('s67g: a wrong code is said', /access code/i.test(Q.doc.getElementById('codeErr').textContent) && !codeBox.hidden, Q.doc.getElementById('codeErr').textContent);
  Q.doc.getElementById('code').value = 'sesame';
  Q.doc.getElementById('codeBtn').click();
  await waitFor(() => codeBox.hidden && /caught up/i.test(Q.doc.getElementById('progress').textContent));
  check('s67g: the right code loads the takes (all reviewed here)', codeBox.hidden && /caught up/i.test(Q.doc.getElementById('progress').textContent), Q.doc.getElementById('progress').textContent);
  check('s67g: ...and the page never writes the app\'s saved code', Q.win.localStorage.getItem('scribe_v2_passphrase_v9') === null);
  Q.dom.window.close();

  // (h) a second Enter while the next take is still loading saves nothing
  // and skips nothing (it used to re-save the last take and drop the next one
  // from the queue unseen)
  for (const k of [...bucketF.objs.keys()]) if (k.startsWith('reviews/')) bucketF.objs.delete(k);
  const puts = [];
  const H = mkPage('sesame');
  const slowFetch = H.win.fetch;
  H.win.fetch = (url, init = {}) => {
    if ((init.method || 'GET') === 'PUT') puts.push(String(url));
    const detail = /\/api\/review\/takes\/[0-9a-f]{64}$/.test(String(url)) && (init.method || 'GET') === 'GET';
    return detail ? sleep(150).then(() => slowFetch(url, init)) : slowFetch(url, init);
  };
  const hx = () => H.doc.getElementById('text');
  await waitFor(() => hx() && hx().value === 'Ankle swelling.');
  await sleep(20);
  hx().dispatchEvent(new H.win.KeyboardEvent('keydown', { key: 'Enter', bubbles: true, cancelable: true }));
  await waitFor(() => reviewOf(T3));
  hx().dispatchEvent(new H.win.KeyboardEvent('keydown', { key: 'Enter', bubbles: true, cancelable: true }));
  await waitFor(() => hx().value === 'No fever or chills. Hello there.', 3000);
  await sleep(300);
  check('s67h: Enter pressed again while the next take loads saves nothing more', puts.length === 1 && reviewOf(T2) === null, JSON.stringify(puts.map((u) => u.slice(-8))) + ' ' + JSON.stringify(reviewOf(T2)));
  check('s67h: ...and the next take is on screen, not skipped', hx().value === 'No fever or chills. Hello there.' && /2 to review/.test(H.doc.getElementById('progress').textContent), JSON.stringify(hx().value) + ' | ' + H.doc.getElementById('progress').textContent);
  H.dom.window.close();

  // (i) the page never pairs a text with the wrong audio, never saves an
  // empty label, and a filter change mid-save drops nothing
  const TF = hex67('take-failed'), TA = hex67('take-no-audio'), TB = hex67('take-b');
  const bucketI = mkBucket67();
  await seedTake(bucketI, TB, { saved_at: '2026-12-05T09:00:00.000Z', rec_ms: 1500, provider: 'elevenlabs', model: 'scribe_v2_medical', text: 'Wound is clean.' });
  await seedTake(bucketI, TA, { saved_at: '2026-12-05T09:10:00.000Z', rec_ms: 1800, provider: 'elevenlabs', model: 'scribe_v2_medical', text: 'No drainage.' });
  await seedTake(bucketI, TF, { saved_at: '2026-12-05T09:20:00.000Z', rec_ms: 2500, provider: 'elevenlabs', model: 'scribe_v2_medical', text: null });
  { const f = JSON.parse(bucketI.objs.get('takes/' + TF + '.json').buf.toString()); f.ok = false; f.status = 504; f.error = 'timed out'; await bucketI.put('takes/' + TF + '.json', JSON.stringify(f)); }
  const reviewI = (id) => { const o = bucketI.objs.get('reviews/' + id + '.json'); return o ? JSON.parse(o.buf.toString()) : null; };
  const envI = Object.assign({}, envF, { TAKES: bucketI });
  const putsI = [];
  let audioGate = null; // when set, TA's audio waits for it, then 404s
  let putGate = null;   // when set, a PUT waits for it
  const I = mkPage('sesame', envI, async (u, m, go) => {
    if (m === 'PUT') { putsI.push(u.slice(-64)); if (putGate) await putGate; }
    if (u.endsWith('/' + TA + '/audio')) { if (audioGate) await audioGate; return new Response(JSON.stringify({ error: 'missing' }), { status: 404 }); }
    return go();
  });
  const ix = () => I.doc.getElementById('text');
  const iSave = () => I.doc.getElementById('saveBtn');
  const iPlayer = () => I.doc.getElementById('player');
  const enterI = () => ix().dispatchEvent(new I.win.KeyboardEvent('keydown', { key: 'Enter', bubbles: true, cancelable: true }));
  await waitFor(() => /^blob:/.test(iPlayer().src) && I.doc.getElementById('meta').textContent.length > 0);
  check('s67i: a take that failed to transcribe opens with an empty box and NO "Correct" button', ix().value === '' && iSave().disabled === true && !/correct/i.test(iSave().textContent), JSON.stringify(ix().value) + ' | ' + iSave().disabled + ' ' + iSave().textContent);
  enterI();
  await sleep(150);
  check('s67i: ...Enter on the empty box saves nothing', putsI.length === 0 && reviewI(TF) === null, JSON.stringify(putsI));
  const blobF = iPlayer().src;
  let openAudio;
  audioGate = new Promise((res) => { openAudio = res; });
  ix().value = 'Left knee pain.';
  ix().dispatchEvent(new I.win.Event('input', { bubbles: true }));
  check('s67i: ...typing what was said makes it savable', iSave().disabled === false, iSave().textContent);
  enterI();
  await waitFor(() => reviewI(TF) && ix().value === 'No drainage.');
  check('s67i: ...and it is saved as FIXED with your words', reviewI(TF) && reviewI(TF).verdict === 'fixed' && reviewI(TF).text === 'Left knee pain.', JSON.stringify(reviewI(TF)));
  await sleep(60);
  check('s67i: while the next take\'s audio loads, the player does not hold the LAST take\'s recording', iPlayer().src !== blobF && !/^blob:/.test(iPlayer().src || ''), JSON.stringify(iPlayer().src) + ' vs ' + blobF);
  check('s67i: ...and its text cannot be confirmed yet', iSave().disabled === true, iSave().disabled);
  enterI();
  await sleep(100);
  check('s67i: ...an Enter then saves nothing', putsI.length === 1 && reviewI(TA) === null, JSON.stringify(putsI));
  openAudio();
  await waitFor(() => /audio/i.test(I.doc.getElementById('status').textContent));
  check('s67i: audio that cannot be loaded is said', /audio/i.test(I.doc.getElementById('status').textContent) && I.doc.getElementById('status').className === 'err', I.doc.getElementById('status').textContent);
  check('s67i: ...the text still cannot be confirmed without its audio', iSave().disabled === true && !/^blob:/.test(iPlayer().src || ''), iSave().disabled + ' ' + iPlayer().src);
  enterI();
  await sleep(100);
  check('s67i: ...Enter saves nothing', putsI.length === 1 && reviewI(TA) === null, JSON.stringify(putsI));
  check('s67i: ...but it can be marked unusable', I.doc.getElementById('unusableBtn').disabled === false);
  I.doc.getElementById('unusableBtn').click();
  await waitFor(() => reviewI(TA) && ix().value === 'Wound is clean.' && /^blob:/.test(iPlayer().src));
  check('s67i: ...which saves no reference and moves on', reviewI(TA) && reviewI(TA).verdict === 'unusable' && ix().value === 'Wound is clean.', JSON.stringify(reviewI(TA)));
  await waitFor(() => iSave().disabled === false);
  let openPut;
  putGate = new Promise((res) => { openPut = res; });
  enterI();
  await waitFor(() => putsI.length === 3);
  const filterI = I.doc.getElementById('filter');
  filterI.value = 'all';
  filterI.dispatchEvent(new I.win.Event('change', { bubbles: true }));
  await sleep(50);
  openPut();
  putGate = null;
  await waitFor(() => reviewI(TB) && /caught up/i.test(I.doc.getElementById('progress').textContent));
  await sleep(100);
  check('s67i: a filter change while a save is in flight is not taken (nothing skipped, nothing dropped)', reviewI(TB) && reviewI(TB).verdict === 'ok' && filterI.value === 'todo' && /caught up/i.test(I.doc.getElementById('progress').textContent) && putsI.length === 3,
    filterI.value + ' | ' + I.doc.getElementById('progress').textContent + ' | ' + JSON.stringify(putsI.map((x) => x.slice(0, 6))));
  I.dom.window.close();

  // (j) guessing the access code: past the fail budget an address is refused
  // outright for the rest of the window, the right code included (a 429 for a
  // wrong guess and a 200 for the right one would let guessing go on forever)
  const callIp = (ip, code, env = env67) => worker.default.fetch(new Request('https://dictation.test/api/review/takes', { headers: Object.assign({ 'cf-connecting-ip': ip }, code ? { 'x-app-auth': code } : {}) }), env, ctx);
  check('s67j: the right code from a fresh address works', (await callIp('10.67.0.1', 'sesame')).status === 200);
  const st = [];
  for (let k = 0; k < 22; k++) st.push((await callIp('10.67.0.2', 'guess' + k)).status);
  check('s67j: wrong guesses: 401, then 429 past the budget', st[0] === 401 && st[st.length - 1] === 429, st.join(','));
  check('s67j: ...and then even the RIGHT code is refused from that address', (await callIp('10.67.0.2', 'sesame')).status === 429);
  check('s67j: ...the reports route shares the gate', (await worker.default.fetch(new Request('https://dictation.test/api/report', { headers: { 'cf-connecting-ip': '10.67.0.2', 'x-app-auth': 'sesame' } }), env67, ctx)).status === 429);
  check('s67j: ...another address is not affected', (await callIp('10.67.0.3', 'sesame')).status === 200);
  const tripped = { limit: async () => ({ success: false }) };
  check('s67j: the global volume limiter is consulted before the code is checked', (await callIp('10.67.0.4', 'sesame', Object.assign({}, env67, { SESSION_RL: tripped }))).status === 429);
  check('s67j: the global fail limiter tripping locks the address out here too', (await callIp('10.67.0.5', 'nope', Object.assign({}, env67, { SESSION_FAIL_RL: tripped }))).status === 429 && (await callIp('10.67.0.5', 'sesame')).status === 429);
  const broken = { limit: async () => { throw new Error('limiter down'); } };
  check('s67j: a broken limiter fails open', (await callIp('10.67.0.6', 'sesame', Object.assign({}, env67, { SESSION_RL: broken, SESSION_FAIL_RL: broken }))).status === 200);
}

// ─────────────────────────────────────────────────────────────────────────────
// 68. [DATA] tools/export-dataset.mjs turns the bucket (a local copy: takes/ +
//     reviews/) into a training folder: only proofread, usable takes go into
//     data/ with YOUR text as the label; every take is listed with its status;
//     the summary scores each service's raw text against your text.
// ─────────────────────────────────────────────────────────────────────────────
console.log('--- scenario 68: exporting the dataset ---');
{
  const { mkdtempSync, mkdirSync, writeFileSync, readFileSync, existsSync, readdirSync, rmSync } = await import('fs');
  const { tmpdir } = await import('os');
  const { spawnSync } = await import('child_process');
  const script = join(here, '..', 'tools', 'export-dataset.mjs');
  const root = mkdtempSync(join(tmpdir(), 'eleven-export-'));
  const src = join(root, 'bucket');
  mkdirSync(join(src, 'takes'), { recursive: true });
  mkdirSync(join(src, 'reviews'), { recursive: true });
  const id = (s) => createHash('sha256').update(s).digest('hex');
  const A = id('a'), B = id('b'), C = id('c'), D = id('d');
  const take = (h, o) => {
    writeFileSync(join(src, 'takes', h + '.webm'), 'AUDIO-' + h);
    writeFileSync(join(src, 'takes', h + '.json'), JSON.stringify({
      v: 1, saved_at: o.at, audio_file: h + '.webm', audio_sha256: h, audio_type: 'audio/webm;codecs=opus', rec_ms: o.rec_ms, ok: true,
      provider: o.provider, model: o.model, text: o.text, surface: 'desktop',
      answer: { text: o.text, words: (o.speakers || ['speaker_0']).map((s, i) => ({ text: 'w' + i, start: i, end: i + 0.5, type: 'word', speaker_id: s })) },
    }));
  };
  const review = (h, o) => writeFileSync(join(src, 'reviews', h + '.json'), JSON.stringify(Object.assign({ v: 1, id: h, reviewed_at: '2026-12-07T12:00:00.000Z' }, o)));
  take(A, { at: '2026-12-05T10:00:00.000Z', rec_ms: 2000, provider: 'elevenlabs', model: 'scribe_v2_medical', text: 'Chest pain for two days.' });
  take(B, { at: '2026-12-05T11:00:00.000Z', rec_ms: 3000, provider: 'elevenlabs', model: 'scribe_v2_medical', text: 'Patient has hematuria.', speakers: ['speaker_0', 'speaker_1'] });
  take(C, { at: '2026-12-05T12:00:00.000Z', rec_ms: 1500, provider: 'scribe_v3', model: 'scribe_v3', text: 'Hmm.' });
  take(D, { at: '2026-12-05T13:00:00.000Z', rec_ms: 4000, provider: 'scribe_v3', model: 'scribe_v3', text: 'Not reviewed yet.' });
  review(A, { verdict: 'ok', text: 'Chest pain for two days.', raw_text: 'Chest pain for two days.', noisy: false });
  review(B, { verdict: 'fixed', text: 'Patient has hematochezia.', raw_text: 'Patient has hematuria.', noisy: true });
  review(C, { verdict: 'unusable', text: null, raw_text: 'Hmm.', noisy: false });
  const out = join(root, 'out');
  const run = spawnSync(process.execPath, [script, '--from', src, '--out', out, '--no-convert'], { encoding: 'utf8' });
  check('s68a: the export runs from a local copy of the bucket', run.status === 0, (run.stderr || run.error || '').toString().slice(0, 400));
  const lines = (f) => existsSync(f) ? readFileSync(f, 'utf8').trim().split('\n').filter(Boolean).map((l) => JSON.parse(l)) : [];
  const meta = lines(join(out, 'data', 'metadata.jsonl'));
  check('s68a: data/ holds only the proofread, usable takes (oldest first)', meta.length === 2 && meta[0].id === A && meta[1].id === B, JSON.stringify(meta.map((m) => m.id)));
  check('s68a: ...labelled with YOUR text, the raw guess beside it',
    meta[1] && meta[1].text === 'Patient has hematochezia.' && meta[1].raw_text === 'Patient has hematuria.' && meta[1].verdict === 'fixed' && meta[1].noisy === true &&
    meta[1].model === 'scribe_v2_medical' && meta[1].duration_s === 3 && meta[1].speakers === 2, JSON.stringify(meta[1]));
  check('s68a: ...each pointing at its audio inside data/', meta.every((m) => existsSync(join(out, 'data', m.file_name)) && m.file_name === 'audio/' + m.id + '.webm' && readFileSync(join(out, 'data', m.file_name), 'utf8') === 'AUDIO-' + m.id), JSON.stringify(meta.map((m) => m.file_name)));
  const all = lines(join(out, 'all_takes.jsonl'));
  const status = Object.fromEntries(all.map((t) => [t.id, t.status]));
  check('s68b: every take is listed with its status', all.length === 4 && status[A] === 'ok' && status[B] === 'fixed' && status[C] === 'unusable' && status[D] === 'to_review', JSON.stringify(status));
  check('s68b: ...and every recording is copied as recorded', readdirSync(join(out, 'original')).sort().join(',') === [A, B, C, D].map((h) => h + '.webm').sort().join(','), readdirSync(join(out, 'original')).join(','));
  const summary = existsSync(join(out, 'summary.txt')) ? readFileSync(join(out, 'summary.txt'), 'utf8') : '';
  // v2 Medical: "chest pain for two days" (5 words, 0 errors) + "patient has hematochezia" (3 words, 1 substitution) = 1/8
  check('s68c: the summary scores Scribe v2 Medical against your text (1 error in 8 words)', /Scribe v2 Medical[^\n]*2 takes[^\n]*12\.5%/.test(summary), summary);
  check('s68c: ...and counts what is left to proofread', /1 to review/.test(summary) && /1 unusable/.test(summary), summary);
  const again = spawnSync(process.execPath, [script, '--from', src, '--out', out, '--no-convert'], { encoding: 'utf8' });
  check('s68d: a second export over the same folder gives the same dataset', again.status === 0 && lines(join(out, 'data', 'metadata.jsonl')).length === 2 && lines(join(out, 'all_takes.jsonl')).length === 4, (again.stderr || '').slice(0, 300));
  // A review changed to unusable takes the take out of data/; an empty
  // "correct" label is never a reference; a take deleted from the bucket
  // leaves original/; a take naming an audio file outside takes/ is skipped
  review(A, { verdict: 'unusable', text: null, raw_text: 'Chest pain for two days.', noisy: false });
  review(D, { verdict: 'ok', text: '', raw_text: 'Not reviewed yet.', noisy: false });
  for (const f of [C + '.json', C + '.webm']) rmSync(join(src, 'takes', f));
  rmSync(join(src, 'reviews', C + '.json'));
  const F = id('f');
  writeFileSync(join(src, 'secret.webm'), 'NOT-A-TAKE');
  writeFileSync(join(src, 'takes', F + '.json'), JSON.stringify({ v: 1, saved_at: '2026-12-05T14:00:00.000Z', audio_file: '../secret.webm', rec_ms: 1000, ok: true, provider: 'elevenlabs', model: 'scribe_v2_medical', text: 'x', answer: { text: 'x', words: [] } }));
  review(F, { verdict: 'ok', text: 'x', raw_text: 'x', noisy: false });
  const third = spawnSync(process.execPath, [script, '--from', src, '--out', out, '--no-convert'], { encoding: 'utf8' });
  const meta3 = lines(join(out, 'data', 'metadata.jsonl'));
  const all3 = lines(join(out, 'all_takes.jsonl'));
  const status3 = Object.fromEntries(all3.map((t) => [t.id, t.status]));
  check('s68d: a take later marked unusable leaves data/ (its audio too)', third.status === 0 && meta3.length === 1 && meta3[0].id === B && readdirSync(join(out, 'data', 'audio')).join(',') === B + '.webm', JSON.stringify(meta3.map((m) => m.id)) + ' ' + readdirSync(join(out, 'data', 'audio')).join(','));
  check('s68d: an EMPTY "correct" label is no reference: the take still needs review', status3[D] === 'to_review' && !meta3.some((m) => m.id === D), JSON.stringify(status3));
  check('s68d: a take deleted from the bucket leaves original/ and the lists', !(C in status3) && !existsSync(join(out, 'original', C + '.webm')), readdirSync(join(out, 'original')).join(','));
  check('s68d: a take naming audio outside takes/ is skipped, nothing copied out of place', !(F in status3) && !existsSync(join(out, 'secret.webm')) && !existsSync(join(out, 'data', 'secret.webm')) && /1 skipped/.test(readFileSync(join(out, 'summary.txt'), 'utf8')), JSON.stringify(status3) + ' ' + readdirSync(out).join(','));

  // The download (Cloudflare's R2 REST API), against a local stand-in: it
  // follows the listing's pages, sends the token, fetches only what is new or
  // CHANGED (by etag: a re-saved take can keep its size), and mirrors
  // deletions, so a take or review removed from the bucket leaves the copy.
  {
    const { createServer } = await import('http');
    const { spawn } = await import('child_process');
    const store = new Map();
    const putObj = (k, v) => store.set(k, { buf: Buffer.from(v), etag: createHash('md5').update(v).digest('hex'), at: new Date().toISOString() });
    const takeJson = (h, text, at) => JSON.stringify({ v: 1, saved_at: at, audio_file: h + '.webm', audio_sha256: h, rec_ms: 1000, ok: true, provider: 'elevenlabs', model: 'scribe_v2_medical', text, answer: { text, words: [] } });
    const reviewJson = (h, verdict, text) => JSON.stringify({ v: 1, id: h, verdict, text, raw_text: '', noisy: false });
    const R1 = id('r1'), R2 = id('r2'), R3 = id('r3');
    putObj('takes/' + R1 + '.json', takeJson(R1, 'Fever x2.', '2026-12-05T10:00:00.000Z')); putObj('takes/' + R1 + '.webm', 'AUDIO-R1');
    putObj('takes/' + R2 + '.json', takeJson(R2, 'Cough.', '2026-12-05T11:00:00.000Z')); putObj('takes/' + R2 + '.webm', 'AUDIO-R2');
    putObj('takes/' + R3 + '.json', takeJson(R3, 'Rash.', '2026-12-05T12:00:00.000Z')); putObj('takes/' + R3 + '.webm', 'AUDIO-R3');
    putObj('reviews/' + R2 + '.json', reviewJson(R2, 'ok', 'Cough.'));
    putObj('reviews/' + R3 + '.json', reviewJson(R3, 'ok', 'Rash.'));
    putObj('other/notes.txt', 'not ours');
    const log = [];
    let listFails = false;
    const prefix = '/accounts/acct/r2/buckets/eleven-takes/objects';
    const srv = createServer((req, res) => {
      const u = new URL(req.url, 'http://x');
      log.push({ path: u.pathname, auth: req.headers.authorization });
      const send = (code, body, type = 'application/json') => { res.writeHead(code, { 'content-type': type }); res.end(body); };
      if (req.headers.authorization !== 'Bearer tok') return send(403, JSON.stringify({ success: false, errors: [{ message: 'no' }] }));
      if (u.pathname === prefix) {
        if (listFails) return send(500, JSON.stringify({ success: false, errors: [{ message: 'boom' }] }));
        const keys = [...store.keys()].sort();
        const start = Number(u.searchParams.get('cursor') || 0), n = 3;
        const page = keys.slice(start, start + n).map((k) => ({ key: k, size: store.get(k).buf.length, etag: store.get(k).etag, last_modified: store.get(k).at }));
        const more = start + n < keys.length;
        return send(200, JSON.stringify({ success: true, result: page, result_info: { is_truncated: more, cursor: more ? String(start + n) : '', per_page: n } }));
      }
      if (u.pathname.startsWith(prefix + '/')) {
        const k = decodeURIComponent(u.pathname.slice(prefix.length + 1));
        const o = store.get(k);
        return o ? send(200, o.buf, 'application/octet-stream') : send(404, '{}');
      }
      send(404, '{}');
    });
    await new Promise((r) => srv.listen(0, '127.0.0.1', r));
    const base = 'http://127.0.0.1:' + srv.address().port;
    const cache = join(root, 'cache'), outR = join(root, 'out-rest');
    const runRest = () => new Promise((resolve) => {
      const p = spawn(process.execPath, [script, '--cache', cache, '--out', outR, '--no-convert'], { env: Object.assign({}, process.env, { CLOUDFLARE_ACCOUNT_ID: 'acct', CLOUDFLARE_API_TOKEN: 'tok', CLOUDFLARE_API_BASE: base }) });
      let err = '';
      p.stderr.on('data', (d) => { err += d; });
      p.on('close', (code) => resolve({ code, err }));
    });
    const gets = () => log.filter((l) => l.path.startsWith(prefix + '/')).length;
    const lists = () => log.filter((l) => l.path === prefix).length;
    const cached = (k) => existsSync(join(cache, k)) ? readFileSync(join(cache, k), 'utf8') : null;
    let res = await runRest();
    check('s68f: the download follows every page of the listing, with the token', res.code === 0 && lists() === 3 && log.every((l) => l.auth === 'Bearer tok'), res.code + ' ' + res.err.slice(0, 300) + ' lists=' + lists());
    check('s68f: ...fetches each take and review byte for byte, nothing that is not ours', gets() === 8 && cached('takes/' + R1 + '.webm') === 'AUDIO-R1' && cached('reviews/' + R3 + '.json') === reviewJson(R3, 'ok', 'Rash.') && !existsSync(join(cache, 'other')), 'gets=' + gets());
    check('s68f: ...and builds the dataset from it', lines(join(outR, 'data', 'metadata.jsonl')).map((m) => m.id).join(',') === [R2, R3].join(','));
    let before = gets();
    res = await runRest();
    check('s68f: a second run downloads nothing that has not changed', res.code === 0 && gets() === before, 'gets ' + before + ' -> ' + gets());
    putObj('takes/' + R1 + '.json', takeJson(R1, 'Fever x3.', '2026-12-05T10:00:00.000Z'));
    putObj('reviews/' + R1 + '.json', reviewJson(R1, 'fixed', 'Fever times three.'));
    for (const k of ['takes/' + R3 + '.json', 'takes/' + R3 + '.webm', 'reviews/' + R3 + '.json']) store.delete(k);
    before = gets();
    res = await runRest();
    check('s68f: a take re-saved at the SAME size is fetched again (by etag)', res.code === 0 && cached('takes/' + R1 + '.json') === takeJson(R1, 'Fever x3.', '2026-12-05T10:00:00.000Z') && gets() - before === 2, 'gets +' + (gets() - before) + ' ' + cached('takes/' + R1 + '.json'));
    const allR = lines(join(outR, 'all_takes.jsonl'));
    check('s68f: ...and its new text is what the dataset uses', (allR.find((t) => t.id === R1) || {}).raw_text === 'Fever x3.', JSON.stringify(allR.find((t) => t.id === R1)));
    check('s68f: a take deleted from the bucket is deleted from the copy and the dataset', !existsSync(join(cache, 'takes', R3 + '.json')) && !existsSync(join(cache, 'takes', R3 + '.webm')) && !existsSync(join(cache, 'reviews', R3 + '.json')) &&
      !allR.some((t) => t.id === R3) && !existsSync(join(outR, 'original', R3 + '.webm')), readdirSync(join(cache, 'takes')).length + ' ' + allR.map((t) => t.id.slice(0, 4)).join(','));
    listFails = true;
    res = await runRest();
    check('s68f: a listing that fails is loud and deletes nothing', res.code !== 0 && /listing/.test(res.err) && existsSync(join(cache, 'takes', R1 + '.json')) && existsSync(join(cache, 'takes', R2 + '.webm')), res.code + ' ' + res.err.slice(0, 200));
    srv.close();
  }
  const bad = spawnSync(process.execPath, [script, '--from', join(root, 'nowhere'), '--out', join(root, 'out2'), '--no-convert'], { encoding: 'utf8' });
  check('s68d: a folder with no takes/ fails loud', bad.status !== 0 && /takes/.test(bad.stderr), bad.status + ' ' + bad.stderr);

  // With ffmpeg, the labelled audio is converted to 16 kHz mono WAV
  const ff = spawnSync('ffmpeg', ['-version'], { encoding: 'utf8' });
  if (ff.status === 0) {
    const src2 = join(root, 'bucket2');
    mkdirSync(join(src2, 'takes'), { recursive: true });
    mkdirSync(join(src2, 'reviews'), { recursive: true });
    const E = id('e');
    const gen = spawnSync('ffmpeg', ['-v', 'error', '-f', 'lavfi', '-i', 'sine=frequency=440:duration=1:sample_rate=48000', '-ac', '2', '-c:a', 'libopus', join(src2, 'takes', E + '.webm')], { encoding: 'utf8' });
    writeFileSync(join(src2, 'takes', E + '.json'), JSON.stringify({ v: 1, saved_at: '2026-12-05T10:00:00.000Z', audio_file: E + '.webm', audio_sha256: E, rec_ms: 1000, ok: true, provider: 'elevenlabs', model: 'scribe_v2_medical', text: 'Tone.', answer: { text: 'Tone.', words: [] } }));
    writeFileSync(join(src2, 'reviews', E + '.json'), JSON.stringify({ v: 1, id: E, verdict: 'ok', text: 'Tone.', raw_text: 'Tone.', noisy: false }));
    const out2 = join(root, 'out-wav');
    const conv = spawnSync(process.execPath, [script, '--from', src2, '--out', out2], { encoding: 'utf8' });
    const m2 = lines(join(out2, 'data', 'metadata.jsonl'));
    const wav = m2[0] && existsSync(join(out2, 'data', m2[0].file_name)) ? readFileSync(join(out2, 'data', m2[0].file_name)) : null;
    check('s68e: with ffmpeg the labelled audio is 16 kHz mono WAV',
      gen.status === 0 && conv.status === 0 && m2[0] && m2[0].file_name === 'audio/' + E + '.wav' && wav && wav.toString('ascii', 0, 4) === 'RIFF' && wav.readUInt16LE(22) === 1 && wav.readUInt32LE(24) === 16000,
      (gen.stderr || '') + ' | ' + (conv.stderr || '').slice(0, 300) + ' | ' + JSON.stringify(m2[0]));
  } else {
    console.log('SKIP - s68e: ffmpeg is not installed here');
  }
}

// ===== Scenario 69: a note's buttons work while a note has the focus (2026-12-14) =====
// The owner: "Copy button doesn't work." A browser fires "click" only when the
// press and the release land on the SAME element. Pressing a note's button
// takes the focus off a note (one being edited, or the one the window put the
// focus back on when it came back from Cerner), and that blur rebuilt the
// whole list at once (after an edit) or a tick later — so the button pressed
// was gone by the release and nothing happened, silently. Reproduced in a real
// Chromium: Copy after clicking into a note copied nothing. jsdom does not
// drop such a click, so this pins what a real browser needs: the button
// pressed is still the one on screen when it is let go, and its click does
// what it says. Mouse order: press, blur, release, click. Touch order: press,
// release, then blur and click.
console.log('--- scenario 69: a note button pressed while a note has the focus ---');
{
  const notes69 = [
    { text: 'Second note about chest pain. ', createdAt: '2026-12-14T10:01:00.000Z', engine: 'batch' },
    { text: 'First note about abdominal pain. ', createdAt: '2026-12-14T10:00:00.000Z', engine: 'batch' },
  ];
  const mk69 = (settings) => new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://dictation.test/',
    beforeParse(win) {
      win.isSecureContext = true;
      Object.defineProperty(win.document, 'visibilityState', { value: 'visible', configurable: true });
      win.URL.createObjectURL = () => 'blob:mock'; win.URL.revokeObjectURL = () => {};
      win.AudioContext = MockAudioCtx; win.WebSocket = MockWS;
      win.navigator.vibrate = () => true;
      Object.defineProperty(win.navigator, 'clipboard', { value: { writeText: (t) => { win._clip = t; return Promise.resolve(); } }, configurable: true });
      win.navigator.mediaDevices = { getUserMedia: () => Promise.resolve(mockStream), addEventListener() {} };
      win.fetch = () => Promise.resolve({ ok: true, status: 204, headers: { get: () => null }, text: () => Promise.resolve('') });
      win.localStorage.setItem('scribe_v2_settings_v9', JSON.stringify(Object.assign({ saveApiKey: true }, settings)));
      win.localStorage.setItem('elevenlabs_api_key_browser_v9', 'k-69');
      win.localStorage.setItem('scribe_v2_transcripts_v9', JSON.stringify(notes69));
      win.addEventListener('error', (e) => { console.log('PAGE ERROR (69):', e.message); failures++; });
    },
  });
  const ev69 = (W, el, type) => el.dispatchEvent(new W.Event(type, { bubbles: true }));
  const stored69 = (W) => JSON.parse(W.localStorage.getItem('scribe_v2_transcripts_v9') || '[]');

  // Desktop list, mouse order.
  {
    const dom = mk69({});
    const W = dom.window, D = W.document;
    await sleep(250);
    const card = (i) => D.querySelectorAll('#deskNotes .bnote')[i];
    check('s69: the desktop list shows the two notes', D.querySelectorAll('#deskNotes .bnote').length === 2);

    // 69a: the note was clicked into (or the window put the focus back on it), unchanged.
    let txt = card(0).querySelector('.bnote-text');
    let copy = card(0).querySelector('.bnote-copy');
    W._clip = 'BEFORE';
    ev69(W, txt, 'focus');
    ev69(W, copy, 'pointerdown');
    txt.dispatchEvent(new W.Event('blur'));
    await sleep(40); // a real click holds the button down for tens of ms
    check('s69a: the Copy pressed after focusing a note is still on screen when it is let go', copy.isConnected);
    ev69(W, copy, 'pointerup');
    copy.click();
    await sleep(20);
    check('s69a: ...and its click copies the note', W._clip === 'Second note about chest pain. ', JSON.stringify(W._clip));

    // 69b: the note was EDITED, then Copy: the blur saves the edit (that one re-rendered at once).
    // Its status line ("Saved your edit") sits ABOVE the notes: in a real browser
    // a change in its height (a three-line status becoming one line) moved the
    // pressed button 40 px from under the pointer, losing the click the same way.
    const status69 = () => D.getElementById('status').textContent.trim();
    txt = card(0).querySelector('.bnote-text');
    copy = card(0).querySelector('.bnote-copy');
    W._clip = 'BEFORE';
    ev69(W, txt, 'focus');
    const statusBefore69 = status69();
    ev69(W, copy, 'pointerdown');
    txt.textContent = 'Second note about chest pain, resolved.';
    txt.dispatchEvent(new W.Event('blur'));
    check('s69b: the Copy pressed after an edit is still on screen when it is let go', copy.isConnected);
    check('s69b: ...and the status line above the notes does not change under the press', status69() === statusBefore69, status69());
    await sleep(40);
    check('s69b: ...still, a moment later', copy.isConnected && status69() === statusBefore69, status69());
    ev69(W, copy, 'pointerup');
    copy.click();
    await sleep(20);
    check('s69b: ...its click copies the EDITED note', W._clip === 'Second note about chest pain, resolved.', JSON.stringify(W._clip));
    check('s69b: ...and the status says it was copied (the click spoke last)', status69() === 'Copied to clipboard.', status69());
    check('s69b: ...the edit is saved', stored69(W)[0].text === 'Second note about chest pain, resolved.' && !!stored69(W)[0].editedAt, JSON.stringify(stored69(W)[0]));
    check('s69b: ...and once the click is over the list catches up ("edited")', card(0) !== copy.closest('.bnote') && card(0).querySelector('.bnote-time').textContent.includes('edited'), card(0).querySelector('.bnote-time').textContent);

    // 69c: "Add to this" on the OTHER note after an edit: the arm takes.
    txt = card(0).querySelector('.bnote-text');
    let add = card(1).querySelector('.bnote-add');
    ev69(W, txt, 'focus');
    ev69(W, add, 'pointerdown');
    txt.textContent = 'Second note about chest pain, resolved. Discharged.';
    txt.dispatchEvent(new W.Event('blur'));
    await sleep(40);
    check('s69c: an "Add to this" pressed after an edit is still on screen when let go', add.isConnected);
    ev69(W, add, 'pointerup');
    add.click();
    await sleep(20);
    check('s69c: ...and its click arms that note', card(1).classList.contains('target') && /Adding next take/.test(card(1).querySelector('.bnote-add').textContent), card(1).className);
    card(1).querySelector('.bnote-add').click(); // disarm
    await sleep(20);

    // 69d: a press that ends with no click (dragged off) still lets the list catch up.
    txt = card(0).querySelector('.bnote-text');
    copy = card(0).querySelector('.bnote-copy');
    ev69(W, txt, 'focus');
    ev69(W, copy, 'pointerdown');
    txt.textContent = 'Edited once more.';
    txt.dispatchEvent(new W.Event('blur'));
    ev69(W, D.body, 'pointerup');
    await sleep(900);
    check('s69d: a press with no click: the list is re-rendered shortly after the release', !copy.isConnected && card(0).querySelector('.bnote-text').textContent === 'Edited once more.', String(copy.isConnected));
    check('s69d: ...and the edit\'s own status is said then', status69() === 'Saved your edit to the note.', status69());

    // 69e: a cancelled press (a touch that became a scroll) releases at once.
    txt = card(0).querySelector('.bnote-text');
    copy = card(0).querySelector('.bnote-copy');
    ev69(W, txt, 'focus');
    ev69(W, copy, 'pointerdown');
    txt.textContent = 'Edited a third time.';
    txt.dispatchEvent(new W.Event('blur'));
    ev69(W, copy, 'pointercancel');
    await sleep(20);
    check('s69e: a cancelled press releases the list at once', !copy.isConnected && card(0).querySelector('.bnote-time').textContent.includes('edited'), String(copy.isConnected));

    // 69f: a press that never ends (the release went to another window) is not held forever.
    txt = card(0).querySelector('.bnote-text');
    copy = card(0).querySelector('.bnote-copy');
    ev69(W, txt, 'focus');
    ev69(W, copy, 'pointerdown');
    txt.textContent = 'Edited a fourth time.';
    txt.dispatchEvent(new W.Event('blur'));
    await sleep(2300);
    check('s69f: a press that never ends holds the list for at most ~2 s', !copy.isConnected, String(copy.isConnected));

    // 69i: a WARNING from the blur is never dropped: an emptied note is refused,
    // and a click that said something itself does not hide that.
    txt = card(0).querySelector('.bnote-text');
    add = card(1).querySelector('.bnote-add');
    ev69(W, txt, 'focus');
    ev69(W, add, 'pointerdown');
    txt.textContent = '   ';
    txt.dispatchEvent(new W.Event('blur'));
    ev69(W, add, 'pointerup');
    add.click();
    await sleep(20);
    check('s69i: an emptied note under a press: the click still arms its note', card(1).classList.contains('target'), card(1).className);
    check('s69i: ...and the refusal (a warning) is shown after it, the text kept', /can't be empty/.test(status69()) && stored69(W)[0].text === 'Edited a fourth time.' && card(0).querySelector('.bnote-text').textContent === 'Edited a fourth time.', status69() + ' | ' + stored69(W)[0].text);
    card(1).querySelector('.bnote-add').click(); // disarm
    await sleep(20);

    // 69g: a press OUTSIDE the notes never holds them (the record band, the settings).
    txt = card(0).querySelector('.bnote-text');
    copy = card(0).querySelector('.bnote-copy');
    ev69(W, txt, 'focus');
    ev69(W, D.getElementById('status'), 'pointerdown');
    txt.textContent = 'Edited a fifth time.';
    txt.dispatchEvent(new W.Event('blur'));
    check('s69g: a press elsewhere does not hold the notes (re-rendered on the blur, as before)', !copy.isConnected);
    ev69(W, D.body, 'pointerup');
    dom.window.close();
  }

  // Phone list, touch order: press, release, THEN the blur and the click.
  {
    const dom = mk69({ bigButtonMode: 'always', micTipsSeen: true });
    const W = dom.window, D = W.document;
    await sleep(250);
    const card = (i) => D.querySelectorAll('#bigNotes .bnote')[i];
    check('s69h: the phone layout shows the notes', D.body.classList.contains('bigbtn') && D.querySelectorAll('#bigNotes .bnote').length === 2);
    const txt = card(0).querySelector('.bnote-text');
    const copy = card(0).querySelector('.bnote-copy');
    W._clip = 'BEFORE';
    ev69(W, txt, 'focus');
    ev69(W, copy, 'pointerdown');
    ev69(W, copy, 'pointerup');
    txt.textContent = 'Phone edit.';
    txt.dispatchEvent(new W.Event('blur'));
    await sleep(10);
    check('s69h: a tapped Copy (touch order) is still on screen when its click comes', copy.isConnected);
    copy.click();
    await sleep(20);
    check('s69h: ...and copies the edited note', W._clip === 'Phone edit.', JSON.stringify(W._clip));
    check('s69h: ...and the list catches up after the tap', card(0) !== copy.closest('.bnote') && card(0).querySelector('.bnote-time').textContent.includes('edited'));
    // The selection checkbox: its change fires AFTER the click, so the list must
    // not be rebuilt under it before then either.
    const txt2 = card(0).querySelector('.bnote-text');
    const sel = card(1).querySelector('.bnote-sel');
    ev69(W, txt2, 'focus');
    ev69(W, sel, 'pointerdown');
    ev69(W, sel, 'pointerup');
    txt2.textContent = 'Phone edit, again.';
    txt2.dispatchEvent(new W.Event('blur'));
    await sleep(10);
    check('s69h: a tapped note checkbox is still on screen when its click comes', sel.isConnected);
    sel.click();
    await sleep(20);
    check('s69h: ...and selecting it takes', card(1).classList.contains('selected') && card(1).querySelector('.bnote-sel').checked, card(1).className);
    dom.window.close();
  }
}

console.log(failures === 0 ? 'ALL SCENARIOS PASSED' : failures + ' FAILURES');
process.exit(failures ? 1 : 0);

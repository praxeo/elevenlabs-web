import { KEYTERM_PRESETS } from './keyterms.js';
import { REVIEW_HTML } from './review.js';

// Durable Object: one room per session code. The Worker posts transcript events
// here (fire-and-forget); desktop listeners receive them over a WebSocket.
// Resilience contract with the client:
//   - answers {"message_type":"ping"} with a pong (zombie-socket detection);
//   - retains recent phone_deliveries in a small ring PERSISTED to DO storage
//     (survives room eviction — the old single in-memory slot silently lost
//     undelivered notes whenever the idle room was reclaimed) and replays every
//     fresh entry to (re)connecting listeners within the retention window
//     (clients dedupe by delivery_id, so over-replay can never double-copy);
//   - acks /broadcast with the listener count, so the phone can fail loudly
//     when nobody was listening instead of assuming success;
//   - GET /status reports listener presence + buffered count — a cue for the
//     phone's "desktop connected" pill, never load-bearing;
//   - a storage alarm prunes the ring, so medical text never lingers
//     server-side past the retention window (in-memory eviction used to
//     guarantee that for free; persistence must do it explicitly).
// Retention matches the phone queue's DELIVERY_QUEUE_TTL_MS judgment of "still
// safe to auto-land on the desktop" (the phone auto-re-POSTs a note this old
// anyway — the room path now just matches it; was a 2-min in-memory window).
const DELIVERY_RETAIN_MS  = 30 * 60 * 1000;
// Ring size stays UNDER the desktop's 12-id dedupe ring, so replaying the whole
// ring to a reconnecting listener can never re-copy a note it already saw. A
// single slot could not replay multi-note losses (a dead-but-open socket "acks"
// several sends before its pong timeout unmasks it — each overwrote the slot).
const DELIVERY_RETAIN_MAX = 5;

// ── Session-route protection ────────────────────────────────────────────────
// The 6-char session code ROUTES messages to a room; it must not also be the
// only thing GUARDING them: an unauthenticated /deliver could plant attacker
// text on a clinician's clipboard (silent wrong text on a chart — the exact
// failure this app exists to prevent), and /latest would hand the held note to
// anyone who guessed a live code. So when the deployment has APP_PASSPHRASE
// set (shared mode), every /api/session route requires it — as the
// x-phone-auth header on fetches, or ?auth= on the WebSocket upgrade (browsers
// cannot set headers on a WS; see the sharp edge about never logging request
// URLs). A deployment without APP_PASSPHRASE (BYO-key self-host) has no shared
// secret to check and keeps the code-only behavior.
//
// Rate limiting is TWO layers, both keyed per-IP and sized for clinic NATs
// (many clinicians share one hospital egress IP), both consulted BEFORE the DO
// stub is created so a scan can't run up Durable Object instantiation costs:
//
//   1. The GLOBAL layer — Cloudflare's native Workers Rate Limiting binding
//      (env.SESSION_RL / env.SESSION_FAIL_RL, provisioned in wrangler.toml).
//      Its counters aggregate across every isolate in a Cloudflare location
//      (eventually consistent), so it is the layer that actually bounds a
//      distributed scan — the per-isolate Map below cannot, since a scan
//      spread over many isolates gets a fresh Map each. This replaces the
//      "configure a dashboard WAF rule" advice: a classic WAF Rate Limiting
//      Rule needs a zone (this Worker is on *.workers.dev), whereas the
//      binding ships in the repo and deploys with the code. It is best-effort
//      + FAIL-OPEN: an unprovisioned binding or a limiter error must never
//      500 a real delivery — the per-isolate cap + the auth gate remain.
//   2. The PER-ISOLATE Map — a zero-dependency local backstop that still
//      works when the binding is absent (e.g. a BYO self-host that never
//      provisioned it) and blunts a single-isolate hammer instantly.
//
// The TOTAL cap only bounds abuse; the FAILS cap is only ever consulted for
// requests that FAILED auth, so a stale/misconfigured client can never
// rate-limit a correctly-authed neighbor on the same NAT.
const LINK_RL_WINDOW_MS    = 60 * 1000;
const LINK_RL_MAX_PER_IP   = 600; // all session-route hits per IP per window (matches SESSION_RL)
const LINK_RL_FAILS_PER_IP = 20;  // failed-auth attempts per IP per window (matches SESSION_FAIL_RL)
const DELIVER_MAX_BYTES    = 100 * 1024; // /deliver body cap (a note is KBs; the ring persists to a single DO storage value)
const linkRateBuckets = new Map(); // ip -> { resetAt, total, fails }

function linkRateBucket(ip) {
  const now = Date.now();
  // Opportunistic prune so a wide scan can't grow the map unbounded.
  if (linkRateBuckets.size > 5000) {
    for (const [k, b] of linkRateBuckets) if (now >= b.resetAt) linkRateBuckets.delete(k);
  }
  let bucket = linkRateBuckets.get(ip);
  if (!bucket || now >= bucket.resetAt) {
    bucket = { resetAt: now + LINK_RL_WINDOW_MS, total: 0, fails: 0 };
    linkRateBuckets.set(ip, bucket);
  }
  return bucket;
}

// Global limiter probe. Returns true only when a PRESENT limiter says "over
// limit"; an absent binding or ANY error returns false (fail-open) so the
// route falls through to the per-isolate backstop + auth gate — a limiter
// hiccup can never turn a real dictation delivery into a 500.
async function overGlobalRateLimit(limiter, key) {
  if (!limiter || typeof limiter.limit !== "function") return false;
  try {
    const { success } = await limiter.limit({ key });
    return success === false;
  } catch {
    return false;
  }
}

function rateLimited429() {
  return new Response(JSON.stringify({ error: "Rate limited — try again shortly." }), {
    status: 429,
    headers: { "content-type": "application/json", "retry-after": "30" },
  });
}

export class SessionRoom {
  constructor(state, env) {
    this.state = state || {};
    this.listeners = new Map(); // id -> WebSocket
    this.deliveries = null;     // [{ body, ts }] oldest→newest — lazily loaded from storage
    this.loading = null;
  }

  // Load the persisted ring once per instance life. Fully best-effort: absent/
  // failing storage (tests pass a bare state; a platform storage error) just
  // degrades to the pre-persistence in-memory behavior — the delivery path
  // must never 500 because durability was unavailable.
  async ensureLoaded() {
    if (this.deliveries) return;
    if (!this.loading) {
      this.loading = (async () => {
        let arr = null;
        try {
          if (this.state.storage) arr = await this.state.storage.get("deliveries");
        } catch {}
        this.deliveries = Array.isArray(arr) ? arr : [];
      })();
    }
    await this.loading;
  }

  freshDeliveries(now) {
    return this.deliveries.filter((d) => d && typeof d.ts === "number" && now - d.ts < DELIVERY_RETAIN_MS);
  }

  // Prune + cap the ring, write it through (best-effort), and arm the cleanup
  // alarm so stored text expires even if the room then sits idle.
  async persistDeliveries(now) {
    this.deliveries = this.freshDeliveries(now).slice(-DELIVERY_RETAIN_MAX);
    try {
      if (this.state.storage) {
        if (this.deliveries.length) {
          await this.state.storage.put("deliveries", this.deliveries);
          if (this.state.storage.setAlarm) await this.state.storage.setAlarm(now + DELIVERY_RETAIN_MS + 1000);
        } else {
          await this.state.storage.delete("deliveries");
        }
      }
    } catch {}
  }

  async alarm() {
    await this.ensureLoaded();
    await this.persistDeliveries(Date.now()); // drops everything expired; deletes the key when empty
  }

  async fetch(request) {
    await this.ensureLoaded();
    const url = new URL(request.url);

    if (request.headers.get("Upgrade") === "websocket") {
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();

      const id = crypto.randomUUID();
      this.listeners.set(id, server);
      server.addEventListener("close", () => this.listeners.delete(id));
      server.addEventListener("error", () => this.listeners.delete(id));
      server.addEventListener("message", (event) => {
        try {
          const msg = JSON.parse(event.data);
          if (msg && msg.message_type === "ping") {
            server.send(JSON.stringify({ message_type: "pong" }));
          }
        } catch {}
      });
      // Deliveries that raced a listener drop must still reach the desktop —
      // replay every fresh entry oldest→newest (the desktop's persisted
      // delivery_id ring makes an already-seen replay a no-op).
      for (const d of this.freshDeliveries(Date.now())) {
        try { server.send(d.body); } catch {}
      }
      return new Response(null, { status: 101, webSocket: client });
    }

    if (request.method === "GET" && url.pathname.endsWith("/latest")) {
      const now = Date.now();
      const fresh = this.freshDeliveries(now);
      const newest = fresh.length ? fresh[fresh.length - 1] : null;
      // Back-compat: "delivery" stays the single newest entry (the AHK poller
      // reads exactly that); "deliveries" (oldest→newest) is additive, for the
      // desktop's poll fallback to sweep everything it may have missed.
      const body = newest
        ? '{"ok":true,"age_ms":' + (now - newest.ts) + ',"delivery":' + newest.body +
          ',"deliveries":[' + fresh.map((d) => d.body).join(",") + ']}'
        : '{"ok":true,"delivery":null,"deliveries":[]}';
      return new Response(body, { headers: { "content-type": "application/json" } });
    }

    if (request.method === "GET" && url.pathname.endsWith("/status")) {
      // Presence CUE for the phone's pill. listeners.size can briefly include a
      // zombie socket (until its close event / the desktop's pong timeout), so
      // this must never gate anything — it only informs.
      const body = '{"ok":true,"listeners":' + this.listeners.size +
                   ',"buffered":' + this.freshDeliveries(Date.now()).length + '}';
      return new Response(body, { headers: { "content-type": "application/json" } });
    }

    if (request.method === "POST" && url.pathname.endsWith("/broadcast")) {
      const message = await request.text();
      let isDelivery = false;
      try { isDelivery = JSON.parse(message).message_type === "phone_delivery"; } catch {}
      if (isDelivery) {
        const now = Date.now();
        this.deliveries.push({ body: message, ts: now });
        await this.persistDeliveries(now); // prune + cap + write-through + alarm
      }
      let delivered = 0;
      for (const [id, ws] of this.listeners) {
        try { ws.send(message); delivered++; } catch { this.listeners.delete(id); }
      }
      return new Response(JSON.stringify({ ok: true, listeners: delivered }), {
        headers: { "content-type": "application/json" },
      });
    }

    return new Response("Not found", { status: 404 });
  }
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);

    if (url.pathname === "/api/transcribe") {
      // Batch-only: the recorded audio blob is POSTed for transcription.
      if (request.method === "POST") {
        return handleTranscribeBatch(request, env, ctx);
      }
      return new Response("Expected POST", { status: 400 });
    }

    if (url.pathname === "/api/transcribe-stream") {
      // The same transcription, uploaded while the take is being spoken.
      if (request.method === "POST") {
        return handleTranscribeStream(request, env, ctx);
      }
      return new Response("Expected POST", { status: 400 });
    }

    // Mistake / missed-word reports (stored in D1, read from any device).
    if (url.pathname === "/api/report" || url.pathname === "/api/reports" || url.pathname.startsWith("/api/reports/")) {
      return handleReports(request, env, url);
    }

    // Proofreading the saved takes (2026-12-07): the page, and its API.
    if (url.pathname === "/review") {
      // Another site must not frame it (a hidden frame could click Unusable).
      return new Response(REVIEW_HTML, {
        headers: {
          "content-type": "text/html; charset=utf-8", "cache-control": "no-store",
          "content-security-policy": "frame-ancestors 'none'", "x-frame-options": "DENY", "x-content-type-options": "nosniff",
        },
      });
    }
    if (url.pathname === "/api/review/takes" || url.pathname.startsWith("/api/review/takes/")) {
      return handleReview(request, env, url);
    }

    if (url.pathname === "/" || url.pathname === "/index.html") {
      // Shared mode is on when both the master API key and a passphrase are set
      const sharedMode = Boolean(env && env.ELEVENLABS_API_KEY && env.APP_PASSPHRASE);
      return new Response(
        INDEX_HTML
          .replace("__SHARED_MODE__", sharedMode ? "true" : "false")
          // Which transcription services have a key here (Options greys out
          // the rest). Booleans only — never a key.
          .replace("__STT_AVAILABLE__", () => JSON.stringify(sttServicesAvailable(env, sharedMode)))
          // Function replacer: a plain string replacement would interpret
          // $-sequences inside the JSON as replacement patterns.
          .replace("__KEYTERM_PRESETS__", () => KEYTERM_PRESETS_CLIENT_JSON),
        {
          headers: {
            "content-type": "text/html; charset=utf-8",
            "cache-control": "no-store",
          },
        }
      );
    }

    if (url.pathname === "/manifest.webmanifest") {
      return new Response(JSON.stringify(MANIFEST), {
        headers: {
          "content-type": "application/manifest+json",
          "cache-control": "public, max-age=3600",
          // Some clinical/proxy middleboxes and extensions 302-redirect static
          // assets (adding params like ?_sm_byp=…); a redirected fetch is held
          // to CORS, so advertise it openly to keep the manifest loadable.
          "access-control-allow-origin": "*",
        },
      });
    }

    if (url.pathname === "/icon-192.png" || url.pathname === "/icon-512.png") {
      const b64 = url.pathname === "/icon-192.png" ? ICON_192_B64 : ICON_512_B64;
      const bin = atob(b64);
      const bytes = new Uint8Array(bin.length);
      for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
      return new Response(bytes, {
        headers: {
          "content-type": "image/png",
          "cache-control": "public, max-age=86400",
          "access-control-allow-origin": "*",
        },
      });
    }

    if (url.pathname === "/favicon.ico") {
      return new Response(null, { status: 204 });
    }

    // Reachability check (2026-11-22). The client asks it while a long take is
    // recording and while an upload is unanswered, to tell "this computer
    // cannot reach the server" from "the server is slow". It says only that
    // this Worker answered: no auth, no body, never cached.
    if (url.pathname === "/api/ping") {
      return new Response(null, { status: 204, headers: { "cache-control": "no-store" } });
    }

    // Phone mic session relay via Durable Object
    if (url.pathname.startsWith("/api/session/")) {
      const parts = url.pathname.split("/"); // ["","api","session",code,?action]
      const code = (parts[3] || "").toUpperCase().replace(/[^A-Z0-9]/g, "");
      if (!code || code.length < 4 || code.length > 8) {
        return new Response("Invalid session code", { status: 400 });
      }

      // Rate cap + shared-secret gate — all BEFORE any DO is instantiated,
      // so a code scan can't run up Durable Object costs (and /status can't
      // serve as a free which-codes-are-live oracle). See the constants block
      // at the top of the file: layer 1 is the global (Cloudflare-backed)
      // limiter, layer 2 the per-isolate Map backstop.
      const ip = request.headers.get("cf-connecting-ip") || "?";
      // Layer 1 (global): the total-volume limiter aggregates across isolates,
      // so it bounds a DISTRIBUTED scan the per-isolate Map can't. Fail-open.
      if (await overGlobalRateLimit(env && env.SESSION_RL, ip)) {
        return rateLimited429();
      }
      const bucket = linkRateBucket(ip);
      bucket.total++;
      if (bucket.total > LINK_RL_MAX_PER_IP) {
        return rateLimited429();
      }
      const linkPass = ((env && env.APP_PASSPHRASE) || "").trim();
      if (linkPass) {
        const given = (request.headers.get("x-phone-auth") || url.searchParams.get("auth") || "").trim();
        if (!given || !safeEqual(given, linkPass)) {
          // Only FAILED auth touches the fails budgets: a stale client spamming
          // bad credentials degrades to 429 without evaluating further, and a
          // correctly-authed device on the same NAT is never affected. The
          // global fail limiter (layer 1) is the distributed brute-force bound;
          // the per-isolate fails counter (layer 2) is the local backstop.
          bucket.fails++;
          if (await overGlobalRateLimit(env && env.SESSION_FAIL_RL, ip) ||
              bucket.fails > LINK_RL_FAILS_PER_IP) {
            return rateLimited429();
          }
          return new Response(JSON.stringify({ error: "The phone link requires the access code on this server." }), {
            status: 401,
            headers: { "content-type": "application/json" },
          });
        }
      }

      if (!env || !env.SESSION_ROOM) {
        return new Response("Session rooms not available", { status: 503 });
      }
      const stub = env.SESSION_ROOM.get(env.SESSION_ROOM.idFromName(code));
      // Desktop listener: WebSocket upgrade. (Forwarded as-is — the upgrade
      // must ride the original request; the room ignores the query string.)
      if (request.headers.get("Upgrade") === "websocket") {
        return stub.fetch(request);
      }
      // Phone delivery: relay final authoritative text to desktop listeners.
      // Cap the body BEFORE it reaches the room: the ring persists to a single
      // DO storage value (128 KiB limit) and every byte is broadcast to every
      // listener — an unbounded body is an abuse lever, never a real note.
      if (request.method === "POST" && parts[4] === "deliver") {
        const declared = parseInt(request.headers.get("content-length") || "0", 10);
        if (declared > DELIVER_MAX_BYTES) {
          return new Response(JSON.stringify({ error: "Delivery too large." }), {
            status: 413,
            headers: { "content-type": "application/json" },
          });
        }
        const body = await request.text();
        if (body.length > DELIVER_MAX_BYTES) {
          return new Response(JSON.stringify({ error: "Delivery too large." }), {
            status: 413,
            headers: { "content-type": "application/json" },
          });
        }
        return stub.fetch("https://session-room/broadcast", {
          method: "POST",
          body: body,
        });
      }
      // Native pollers (e.g. the AHK script): read the held delivery without
      // joining the room — lets a native app write the clipboard with no
      // browser-focus requirement. (The desktop's poll fallback reads the
      // additive "deliveries" array from the same route.)
      if (request.method === "GET" && parts[4] === "latest") {
        return stub.fetch("https://session-room/latest");
      }
      // Desktop-presence cue for the phone's pill ({listeners, buffered}) —
      // informational only, never gates recording or delivery.
      if (request.method === "GET" && parts[4] === "status") {
        return stub.fetch("https://session-room/status");
      }
      return new Response("Not found", { status: 404 });
    }

    return new Response("Not found", { status: 404 });
  },
};

// The transcription model and endpoint, shared by the batch proxy and the
// streamed upload so the two can never send ElevenLabs different requests.
// Scribe v2 Medical: ElevenLabs' clinical fine-tune of Scribe v2 (drug names,
// anatomy, pathology). Same endpoint, same request shape (keyterms, diarize,
// no_verbatim, timestamps) and same price as scribe_v2. (The OpenAPI
// no_verbatim note still says "only scribe_v2"; the 2026-09-11 changelog
// confirms Medical supports it.)
const STT_MODEL_ID = "scribe_v2_medical";
// Scribe v3 (2026-12-06): ElevenLabs' newer general model, offered as its own
// service ("scribe_v3") beside Scribe v2 Medical, never the default. Same
// endpoint, request and price; v3 adds numbers_format, and it is asked for
// digits ("2 weeks", "9-year-old"), as a chart writes them. On the owner's 232
// saved takes it was better on short isolated terms (melena, bronchiolitis,
// MVC) and worse on some long-take medical terms (spondylodiscitis, pleuritic,
// "status post"), so it is a choice for the clinician to try.
const STT_V3_MODEL_ID = "scribe_v3";
// A fixed sampling seed on every ElevenLabs request (both models, both routes),
// so a take and its re-runs ask for the same sampling. ElevenLabs calls it best
// effort: v2 Medical still re-transcribes some takes differently at temperature
// 0 (21 of the owner's 232 saved takes on a second pass; a 13 s test clip run 5
// times came back in 2 versions with this seed, 3 without). It changes no
// accuracy and costs nothing. Changing the number makes old saved takes'
// re-runs non-comparable, so leave it.
const STT_SEED = 1;
const ELEVENLABS_STT_URL = "https://api.elevenlabs.io/v1/speech-to-text";
const STT_MIN_AUDIO_BYTES = 1024;
const STT_MAX_AUDIO_BYTES = 25 * 1024 * 1024;

// Every ElevenLabs field except model_id and the audio itself, in the order
// the batch proxy has always sent them (there they follow the file part; in a
// streamed upload they precede it, because the audio has to be the last part).
// get(name) returns the client's value for a field, or null.
function sttUpstreamFields(get, model) {
  const fields = [
    ["file_format", String(get("file_format") || "other")],
    ["language_code", "en"],
  ];

  // Diarization (keep-primary-speaker) is the lever against bystander voices
  // the mic picks up: noise suppression / iOS Voice Isolation strip *noise*,
  // but another person's speech is speech and survives both. When the client
  // asks for it, let Scribe label speakers (don't force num_speakers=1) and
  // return word-level data so the client can keep only the primary speaker.
  // The client does the filtering (the Worker stays a thin proxy); we just
  // shape the request so the per-word speaker_id is present.
  const diarize = get("diarize") === "true";
  if (diarize) {
    fields.push(["diarize", "true"]);
  } else {
    fields.push(["diarize", "false"], ["num_speakers", "1"]);
  }
  fields.push(["temperature", "0"]);
  fields.push(["seed", String(STT_SEED)]);

  // Word-granular timestamps guarantee the words[] array (with speaker_id)
  // the client needs to drop other speakers; otherwise honor the client's ask.
  fields.push(["timestamps_granularity", diarize ? "word" : String(get("timestamps_granularity") || "none")]);

  fields.push(["no_verbatim", String(get("no_verbatim") !== "false")]);
  fields.push(["tag_audio_events", String(get("tag_audio_events") === "true")]);
  // Scribe v3 only (v2 Medical has no such field): numbers as numerals.
  if (model === STT_V3_MODEL_ID) fields.push(["numbers_format", "digits"]);

  let keyterms = [];
  try {
    keyterms = JSON.parse(String(get("keyterms_json") || "[]"));
  } catch {
    keyterms = [];
  }

  // Batch API caps: 1000 terms, each < 50 chars and <= 5 words.
  for (const term of sanitizeKeyterms(keyterms, { maxChars: 49, maxWords: 5, maxTerms: 1000 })) {
    fields.push(["keyterms", term]);
  }
  return fields;
}

// Batch proxy: receives the recorded audio blob as multipart form data and
// forwards it to ElevenLabs batch Scribe v2 Medical. The fallback for every
// streamed take, and the only path on browsers that cannot stream an upload.
// The client picks the main service and its backup (sttPlan / sttRace).
async function handleTranscribeBatch(request, env, ctx) {
  // [PERF] Stage stamps behind the Server-Timing response header the client
  // folds into its timing ring. This is what splits OUR transport + proxy cost
  // from ElevenLabs inference — the measurement the whole latency plan turns
  // on. Durations ONLY: never log the request URL or the body, both of which
  // carry the shared passphrase (see CLAUDE.md, Known sharp edges).
  const tStart = Date.now();
  let tParsed = tStart;
  try {
    const incoming = await request.formData();
    tParsed = Date.now();

    const clientKey  = String(incoming.get("api_key") || "").trim();
    const serverKey  = (env && env.ELEVENLABS_API_KEY) || "";
    const serverPass = ((env && env.APP_PASSPHRASE) || "").trim();

    let apiKey = clientKey;
    let sharedKey = false;
    if (!apiKey && serverKey && serverPass) {
      const given = String(incoming.get("passphrase") || "").trim();
      if (!safeEqual(given, serverPass)) {
        return json({ error: "Invalid or missing access code." }, 401);
      }
      apiKey = serverKey;
      sharedKey = true;
    }

    const file = incoming.get("file");

    if (!apiKey) {
      return json({ error: "No ElevenLabs API key available (none provided, and no shared key/access code configured)." }, 400);
    }
    if (!file || typeof file === "string") return json({ error: "No audio file uploaded." }, 400);
    if (file.size < STT_MIN_AUDIO_BYTES) return json({ error: "Recording too short or empty." }, 400);
    if (file.size > STT_MAX_AUDIO_BYTES) return json({ error: "Recording too large." }, 413);

    // The main service the client chose (ElevenLabs unless swapped in
    // Options), backed up by another when it errors or stalls (sttRace).
    const get = (k) => incoming.get(k);
    const plan = sttPlan(get, env, sharedKey, false);
    const job = { env, ctx, apiKey, file, fileName: file.name || "recording.webm", get, netStatus: 500 };
    const tJob = Date.now();
    const out = await sttRace({
      env, plan, tStart: tJob,
      primary: startSttJob(plan.primary, job),
      startBackup: plan.backup ? () => startSttJob(plan.backup, job) : null,
      audioSecs: audioSecondsOf(incoming.get("rec_ms"), file.size),
    });
    // Saved for analysis AFTER the answer is decided, never awaited here.
    if (shouldArchive(env, sharedKey, get)) {
      archiveInBackground(ctx, env, { audio: file, route: "batch", plan, out, get, recMs: incoming.get("rec_ms") });
    }
    // parse = buffering/re-serializing the upload in the Worker;
    // el = the main service's round trip (upload + inference + response).
    return sttResponse(out, "parse;dur=" + (tParsed - tStart), tStart, "");
  } catch (err) {
    return json(
      { error: "Worker transcription proxy failed.", message: err?.message || String(err) },
      500
    );
  }
}

// ───── Streamed upload: the audio goes up WHILE the clinician is talking ─────
// Ported from WhisperInk's StreamedTranscription, which measured it on
// scribe_v2_medical at 240 vs 323 ms for a 4 s take and 307 vs 402 ms for an
// 11 s take. The browser opens this request when recording starts and feeds
// it each recorder chunk as it is produced; the Worker opens the ElevenLabs
// request at the same moment and relays the audio into it as the file part of
// the ordinary multipart request. At the release only the last chunk is left
// to send, so the wait is for the transcript alone.
//
// The request body is a sequence of frames: 1 type byte, a 4-byte big-endian
// length, then the payload.
//   "O" options: JSON, the same fields the batch form carries (always first)
//   "A" audio:   the next recorder chunk, byte for byte
//   "E" end:     JSON {bytes, chunks}, what the client recorded
// The upstream body is ended ONLY once the end frame has arrived and matches
// what was relayed, byte for byte and chunk for chunk. Anything else (a
// dropped connection, a short or garbled body, a mismatch, an oversize take)
// aborts the upstream request instead, so ElevenLabs never receives a
// complete request for audio that is not the whole take, and bills nothing.
// Credentials ride headers (x-app-auth / x-el-key), never the URL, and are
// checked before anything is read or sent. The client falls back to
// /api/transcribe on any failure except its own deadline.
const STREAM_FRAME_OPTIONS = 0x4f; // "O"
const STREAM_FRAME_AUDIO   = 0x41; // "A"
const STREAM_FRAME_END     = 0x45; // "E"
const STREAM_OPTIONS_MAX_BYTES = 256 * 1024;      // 1000 keyterms of 49 chars fit with room to spare
const STREAM_FRAME_MAX_BYTES   = 4 * 1024 * 1024; // one recorder chunk is ~8 KB per second of audio

async function handleTranscribeStream(request, env, ctx) {
  // Durations only, as in the batch proxy: never log the URL, headers or body.
  const tStart = Date.now();
  const clientKey  = String(request.headers.get("x-el-key") || "").trim();
  const serverKey  = (env && env.ELEVENLABS_API_KEY) || "";
  const serverPass = ((env && env.APP_PASSPHRASE) || "").trim();

  let apiKey = clientKey;
  let sharedKey = false;
  if (!apiKey && serverKey && serverPass) {
    const given = String(request.headers.get("x-app-auth") || "").trim();
    if (!safeEqual(given, serverPass)) {
      return json({ error: "Invalid or missing access code." }, 401);
    }
    apiKey = serverKey;
    sharedKey = true;
  }
  if (!apiKey) {
    return json({ error: "No ElevenLabs API key available (none provided, and no shared key/access code configured)." }, 400);
  }
  if (!request.body) return json({ error: "No audio stream." }, 400);

  const frames = streamFrameReader(request.body);
  let writer = null;
  let elCtrl = null;
  // Abort BOTH the body and the request itself: a writer whose last write is
  // stuck behind an upstream that stopped reading may never finish aborting,
  // and resetting the request is what guarantees ElevenLabs never gets a
  // complete one.
  const abortUpstream = (why) => {
    if (writer) writer.abort(new Error(why)).catch(() => {});
    writer = null;
    if (elCtrl) { try { elCtrl.abort(); } catch {} }
  };

  try {
    const first = await frames.next(STREAM_OPTIONS_MAX_BYTES);
    if (!first || first.type !== STREAM_FRAME_OPTIONS) {
      frames.cancel();
      return json({ error: "The audio stream must start with its options." }, 400);
    }
    let opts = null;
    try {
      opts = JSON.parse(new TextDecoder().decode(first.payload));
    } catch {
      opts = null;
    }
    if (!opts || typeof opts !== "object") {
      frames.cancel();
      return json({ error: "Unreadable audio stream options." }, 400);
    }
    const get = (k) => (opts[k] === undefined || opts[k] === null ? null : String(opts[k]));
    // Only fixed shapes reach a multipart header, so nothing the client sends
    // can add a header line or fake a boundary.
    const fileName = /^recording\.(webm|ogg)$/.test(get("file_name") || "") ? get("file_name") : "recording.webm";
    const mime = /^audio\/(webm|ogg)(;codecs=opus)?$/.test(get("mime") || "") ? get("mime") : "audio/webm";

    const boundary = "----ScribeStream" + crypto.randomUUID().replace(/-/g, "");
    let head = "";
    for (const [name, value] of [["model_id", STT_MODEL_ID], ...sttUpstreamFields(get)]) {
      head += "--" + boundary + "\r\n" +
        'Content-Disposition: form-data; name="' + name + '"\r\n\r\n' +
        value + "\r\n";
    }
    head += "--" + boundary + "\r\n" +
      'Content-Disposition: form-data; name="file"; filename="' + fileName + '"\r\n' +
      "Content-Type: " + mime + "\r\n\r\n";

    // ElevenLabs is the main service on a streamed take. With a backup set,
    // the Worker keeps its own copy of the audio it relays, so the backup can
    // be sent the same take if ElevenLabs errors or stalls. The same copy is
    // what a saved take keeps (archiveTake), so it is kept for that too.
    const plan = sttPlan(get, env, sharedKey, true);
    const archiving = shouldArchive(env, sharedKey, get);
    const kept = plan.backup || archiving ? [] : null;
    elCtrl = new AbortController();

    const pipe = new TransformStream();
    writer = pipe.writable.getWriter();
    const upstream = fetch(ELEVENLABS_STT_URL, {
      method: "POST",
      headers: { "xi-api-key": apiKey, "content-type": "multipart/form-data; boundary=" + boundary },
      body: pipe.readable,
      signal: elCtrl.signal,
    });
    // ElevenLabs can only answer before the end with an error: it needs the
    // whole body to transcribe. Once it has answered, stop relaying (a write it
    // will never read must not stall the stream) but keep reading the client's
    // frames, so the client can finish its body and receive the answer.
    let answered = false;
    upstream.then(() => { answered = true; }, () => { answered = true; });
    // Relay WITHOUT waiting for ElevenLabs to take the bytes. The writer queues
    // them in order; the client's frames are read at the client's own pace.
    // Waiting here (as this used to) handed ElevenLabs the stream's clock: when
    // its intake stalled — connection open, body not being read — the Worker
    // stopped reading the client, never reached the end frame, and so never
    // started the backup either. The take then sat until the client's deadline
    // and failed, although the backup was ready and the ordinary upload would
    // have been rescued in about 4 s (2026-11-10 field failure). The queued
    // bytes are bounded by the take's own size cap, and they are the same
    // buffers the backup copy holds.
    const relay = (bytes) => {
      if (answered || !writer) return;
      writer.write(bytes).catch(() => {});
    };

    const enc = new TextEncoder();
    relay(enc.encode(head));
    let bytes = 0;
    let count = 0;
    let end = null;
    for (;;) {
      const frame = await frames.next(STREAM_FRAME_MAX_BYTES);
      if (!frame) break; // the body ended without an end frame
      if (frame.type === STREAM_FRAME_AUDIO) {
        bytes += frame.payload.length;
        count += 1;
        if (bytes > STT_MAX_AUDIO_BYTES) {
          abortUpstream("too large");
          frames.cancel();
          return json({ error: "Recording too large." }, 413);
        }
        if (kept) kept.push(frame.payload);
        relay(frame.payload);
      } else if (frame.type === STREAM_FRAME_END) {
        try {
          end = JSON.parse(new TextDecoder().decode(frame.payload));
        } catch {
          end = {};
        }
        break;
      } else {
        abortUpstream("unknown frame");
        frames.cancel();
        return json({ error: "Unknown audio stream frame." }, 400);
      }
    }
    const tEnd = Date.now();

    if (!end) {
      abortUpstream("no end frame");
      return json({ error: "The audio stream ended before the take did." }, 400);
    }
    if (end.bytes !== bytes || end.chunks !== count) {
      abortUpstream("integrity");
      return json({
        error: "Stream integrity check failed: relayed " + bytes + " bytes in " + count +
               " chunks, but the take has " + end.bytes + " in " + end.chunks + ".",
      }, 400);
    }
    if (bytes < STT_MIN_AUDIO_BYTES) {
      abortUpstream("too short");
      return json({ error: "Recording too short or empty." }, 400);
    }

    // Verified: now, and only now, end the upstream body. Not awaited: the
    // race below starts NOW, so a backlog ElevenLabs is slow to take counts
    // against its wait and the backup is asked on time.
    relay(enc.encode("\r\n--" + boundary + "--\r\n"));
    if (!answered && writer) writer.close().catch(() => {});

    const out = await sttRace({
      env, plan,
      tStart: tEnd, // the release: ElevenLabs' wait starts here whether or not it has taken every byte yet
      primary: jobFromFetch(upstream, elCtrl, 502),
      startBackup: plan.backup
        ? () => startSttJob(plan.backup, { env, ctx, file: new Blob(kept, { type: mime }), fileName, get })
        : null,
      audioSecs: audioSecondsOf(end.rec_ms, bytes),
    });
    // Saved for analysis AFTER the answer is decided, never awaited here.
    if (archiving) {
      archiveInBackground(ctx, env, { audio: new Blob(kept, { type: mime }), route: "stream", plan, out, get, recMs: end.rec_ms });
    }
    // Measured from the end frame, so the numbers are the wait AFTER the
    // release and compare directly with the batch path's: el = end frame
    // to ElevenLabs' answer. open = how long the stream ran (the take).
    return sttResponse(out, "parse;dur=0", tEnd, ", open;dur=" + (tEnd - tStart));
  } catch (err) {
    abortUpstream("stream failed");
    frames.cancel();
    return json({ error: "Audio stream failed.", message: err?.message || String(err) }, 400);
  }
}

// Reads the framed request body incrementally, as the client sends it.
function streamFrameReader(body) {
  const reader = body.getReader();
  let buf = new Uint8Array(0);
  const fill = async (n) => {
    while (buf.length < n) {
      const { value, done } = await reader.read();
      if (done) return false;
      if (value && value.length) {
        const joined = new Uint8Array(buf.length + value.length);
        joined.set(buf, 0);
        joined.set(value, buf.length);
        buf = joined;
      }
    }
    return true;
  };
  return {
    // The next frame, or null when the body ends cleanly between frames.
    async next(maxLen) {
      if (!(await fill(5))) {
        if (buf.length) throw new Error("the audio stream ended mid-frame");
        return null;
      }
      const len = buf[1] * 16777216 + buf[2] * 65536 + buf[3] * 256 + buf[4];
      if (len > maxLen) throw new Error("an audio stream frame was too large");
      if (!(await fill(5 + len))) throw new Error("the audio stream ended mid-frame");
      const frame = { type: buf[0], payload: buf.slice(5, 5 + len) };
      buf = buf.slice(5 + len);
      return frame;
    },
    cancel() {
      reader.cancel().catch(() => {});
    },
  };
}

// ───── Choosing the service, and backing it up when it is slow or failing ─────
// Four services can transcribe a take: ElevenLabs Scribe v2 Medical (the
// default), Soniox (stt-async-v6), OpenAI gpt-transcribe and Mistral Voxtral
// Small Transcribe 3 (voxtral-small-transcribe-3-0). The client picks
// the MAIN service and a BACKUP (Options, per device, sent as stt_primary /
// stt_backup; an old client that sends neither gets ElevenLabs backed up by
// Mistral, else Soniox). The main service is asked first; the backup is sent the SAME audio
// when the main one returns an error, or has not answered after
// sttFallbackAfterMs (ElevenLabs normally answers in 0.3–0.8 s; on 2026-09-29
// it took 16.8 s and then stopped answering). The first good transcript wins;
// the main service keeps running while the backup works, so its late answer
// still wins if it comes first. Every answer is in ElevenLabs' shape (text,
// per-word timings and speakers when the service has them, decoded duration),
// so the client's speaker filter and coverage guard judge it exactly like an
// ElevenLabs transcript, and it says which service wrote it.
// Rules:
//   - Soniox, OpenAI and Mistral only on the shared key (the owner's
//     deployment) with their key set; a BYO ElevenLabs key never spends the owner's accounts.
//     A main service with no key here falls back to ElevenLabs, SAYING so.
//   - The streamed upload feeds ElevenLabs, so it is always the main service
//     there (the client streams only when ElevenLabs is its main service).
//   - A take the main service refused as unusable audio (413, or a 400 naming
//     it too short, too large or empty) is not sent to the backup.
//   - Soniox has no one-shot endpoint: upload the file, start a job, poll it,
//     fetch the transcript. Its file and job are always DELETED afterwards
//     (waitUntil), including a job abandoned because the other service won.
//   - Both failing is still one loud failure, naming both.
// scribe_v3 is ElevenLabs too (same key, same request; see STT_V3_MODEL_ID),
// but a service of its own, so it can be the main service with Scribe v2
// Medical as its backup, and every label names the model that wrote a note.
const STT_SERVICES = ["elevenlabs", "scribe_v3", "soniox", "openai", "mistral"];
const STT_SERVICE_NAMES = { elevenlabs: "ElevenLabs", scribe_v3: "Scribe v3", soniox: "Soniox", openai: "OpenAI", mistral: "Mistral" };
// The backup when the client names none: the first of these this deployment
// has a key for (Mistral replaced Soniox as the default on 2026-09-29).
const STT_DEFAULT_BACKUPS = ["mistral", "soniox", "openai"];
const SONIOX_API_URL = "https://api.soniox.com/v1";
// Pinned, never an alias, like Mistral's: stt-async-v6 (2026-11-03) replaced
// stt-async-v5, which Soniox retires on 2026-12-15 by routing it to v6 without
// notice. v6 writes spoken commands ("period", "new line") as words and money
// as spoken ("15 dollars"); nothing here rewrites either.
const SONIOX_MODEL = "stt-async-v6";
const OPENAI_STT_URL = "https://api.openai.com/v1/audio/transcriptions";
const OPENAI_STT_MODEL = "gpt-transcribe";
// Context only, never a vocabulary list: OpenAI warns its keywords can make
// unspoken terms appear, and a speech model reciting a term list into a chart
// is the failure WhisperInk measured on Qwen3. Keyterms stay ElevenLabs/Soniox/Mistral.
const OPENAI_STT_PROMPT = "A clinician dictating a medical note for a patient chart.";
const MISTRAL_STT_URL = "https://api.mistral.ai/v1/audio/transcriptions";
// Voxtral Small Transcribe 3 (2026-10-20), Mistral's most accurate
// transcription model (Mini Transcribe 3 is the cheaper 4B one; same request).
// Pinned rather than an alias: an alias that moves to a new model can change
// the request it accepts (Voxtral 3 dropped word timestamps), and a note must
// not change model unannounced.
const MISTRAL_STT_MODEL = "voxtral-small-transcribe-3-0";
// Voxtral 3 sets no count on context_bias, but the entries share the model's
// context window with the audio (over it is a 400, nothing cut), so we keep the
// list short ourselves.
const MISTRAL_BIAS_MAX_TERMS = 100;
// The wait for the main service before the backup is asked too. ElevenLabs is
// measured (0.3–0.8 s, worst seen ~2 s); Soniox's async jobs, OpenAI and
// Mistral are not measured here yet, so they get more room.
const FALLBACK_AFTER_MS = { elevenlabs: 4000, scribe_v3: 4000, openai: 6000, mistral: 6000, soniox: 8000 };
const FALLBACK_AFTER_PER_AUDIO_S_MS = 40;   // ...longer for a long take (ElevenLabs needs ~1.1 s per minute)
const FALLBACK_AFTER_MAX_MS = 20000;
const SONIOX_POLL_MS = [150, 250, 350, 500, 700, 900, 1000]; // then every 1000 ms
const SONIOX_POLL_MAX = 30;                 // with the other calls, well under a Worker's subrequest limit
const SONIOX_TERMS_MAX_CHARS = 6000;        // the keyterms' share of Soniox's context (see SONIOX_CONTEXT_MAX_CHARS)
// What Soniox is told about every take besides its keyterms, laid out as
// Soniox's context guide asks (2026-12): `general` = 2 to 8 short facts, the
// domain first (names alone do not say what the audio is about); `text` =
// background that mentions the kinds of words the audio will use; `terms` =
// the take's keyterms, spelled our way. Generic clinical background, because
// the client does not say which specialty a take is from. It names KINDS of
// words and standard chart phrases, never a sentence to expect: the model
// leans toward what the context names, and a note must hold only what was said.
const SONIOX_CONTEXT_GENERAL = [
  { key: "domain", value: "clinical medicine" },
  { key: "topic", value: "patient chart documentation" },
  { key: "setting", value: "dictation into an electronic health record" },
  { key: "speaker", value: "physician or other clinician" },
  { key: "note types", value: "H&P, ED note, progress note, consult, procedure note, discharge summary" },
];
const SONIOX_CONTEXT_TEXT = [
  "A clinician dictates part of a patient's chart note, from a few words to several minutes at a time, to be pasted into the medical record.",
  "",
  "## Vocabulary to expect",
  "- Diagnoses, symptoms and anatomy",
  "- Medications with doses, routes and frequencies",
  "- Vital signs, lab values and imaging findings",
  "- Procedures, devices, wounds and their measurements",
  "- Standard chart phrases: history of, status post, denies, positive for, negative for, no acute distress, within normal limits, unremarkable, follow up",
  "- Common abbreviations: CBC, BMP, CMP, CT, MRI, EKG, IV, PO, PRN",
  "",
  "## Note sections",
  "Chief complaint; history of present illness; past medical, surgical, social and family history; medications; allergies; review of systems; physical exam; labs and imaging; medical decision making; assessment and plan; disposition",
].join("\n");
// The whole context as JSON. Soniox refuses a context over 8,000 tokens
// (about 10,000 characters) with invalid_request, which would fail the take
// at Soniox, so the keyterms get what is left under this after the rest.
const SONIOX_CONTEXT_MAX_CHARS = 9000;
const SONIOX_CLEANUP_TRIES = 5;
const JSON_CT = "application/json; charset=utf-8";

// Which services this deployment can use for a request (the page is told the
// same thing, so the client greys out a service with no key).
function sttServicesAvailable(env, sharedKey) {
  return {
    elevenlabs: true,
    scribe_v3: true, // the ElevenLabs key (shared or BYO), like Scribe v2 Medical
    soniox: Boolean(sharedKey && env && env.SONIOX_API_KEY),
    openai: Boolean(sharedKey && env && env.OPENAI_API_KEY),
    mistral: Boolean(sharedKey && env && env.MISTRAL_API_KEY),
  };
}

// The main service and its backup for one take, from the client's choice and
// what this deployment has keys for. note: said to the client when the main
// service it asked for could not be used.
function sttPlan(get, env, sharedKey, streamed) {
  const avail = sttServicesAvailable(env, sharedKey);
  let primary = String(get("stt_primary") || "elevenlabs");
  if (!STT_SERVICES.includes(primary) || streamed) primary = "elevenlabs";
  let note = "";
  if (!avail[primary]) {
    note = STT_SERVICE_NAMES[primary] + " is not set up on the server (no API key), so ElevenLabs transcribed this.";
    primary = "elevenlabs";
  }
  const asked = get("stt_backup");
  let backup = asked === null || asked === undefined || asked === ""
    ? (STT_DEFAULT_BACKUPS.find((b) => b !== primary && avail[b]) || "")
    : String(asked);
  if (!STT_SERVICES.includes(backup) || backup === primary || !avail[backup]) backup = "";
  return { primary, backup, note };
}

// The take's length: the client's own measure when it sent one, else the
// size at the recorder's 64 kbps (an underestimate when the gate zeroed long
// pauses, which only moves the fallback earlier).
function audioSecondsOf(recMs, bytes) {
  const ms = Number(recMs);
  if (isFinite(ms) && ms > 0 && ms < 4 * 3600 * 1000) return ms / 1000;
  return Math.max(0, Number(bytes) || 0) / 8000;
}

// env.SONIOX_FALLBACK_AFTER_MS (an optional plain variable) overrides the base
// for every service.
function sttFallbackAfterMs(env, primary, audioSecs) {
  const set = Number(env && env.SONIOX_FALLBACK_AFTER_MS);
  const base = isFinite(set) && set > 0 ? set : (FALLBACK_AFTER_MS[primary] || FALLBACK_AFTER_MS.elevenlabs);
  return Math.round(Math.min(FALLBACK_AFTER_MAX_MS, base + FALLBACK_AFTER_PER_AUDIO_S_MS * Math.max(0, audioSecs || 0)));
}

// A job: { result, abandon }. result resolves (never rejects) to
//   { ok: true, status, body (ElevenLabs-shaped object), raw?, ctype? } or
//   { ok: false, status, error, brief?, raw?, ctype?, network? }
// raw/ctype carry ElevenLabs' own response, passed through byte for byte when
// ElevenLabs answers as the main service.
function jobFromFetch(fetchPromise, ctrl, netStatus) {
  const result = fetchPromise.then(async (r) => {
    const raw = await r.text();
    const ctype = r.headers.get("content-type") || "";
    if (r.ok) {
      let body = null;
      try { body = JSON.parse(raw); } catch { body = null; }
      return { ok: true, status: r.status, raw, ctype, body };
    }
    return { ok: false, status: r.status, raw, ctype, error: upstreamMessage(r.status, raw) };
  }).catch((err) => {
    const message = err?.message || String(err);
    return {
      ok: false, status: netStatus, network: true, error: "could not be reached (" + message + ")",
      raw: JSON.stringify({ error: "Worker transcription proxy failed.", message }), ctype: JSON_CT,
    };
  });
  return { result, abandon() { try { ctrl.abort(); } catch {} } };
}

function upstreamMessage(status, raw) {
  let msg = "";
  try {
    const d = JSON.parse(raw || "");
    msg = (d && Array.isArray(d.detail) && d.detail[0] && d.detail[0].msg ? String(d.detail[0].msg) : "") || // a validation error (Mistral)
          (d && d.detail && (d.detail.message || (typeof d.detail === "string" ? d.detail : ""))) ||
          (d && d.error && typeof d.error === "object" ? d.error.message : "") ||
          (d && (d.message || (typeof d.error === "string" ? d.error : ""))) || "";
  } catch {
    msg = "";
  }
  return "HTTP " + status + (msg ? ": " + String(msg).slice(0, 200) : "");
}

// Start one service on the take. o: { env, ctx, apiKey, file, fileName, get, netStatus }.
function startSttJob(name, o) {
  if (name === "soniox") return startSonioxJob(o.env, o.ctx, o.file, o.fileName, o.get);
  if (name === "openai") return startOpenAiJob(o.env, o.file, o.fileName);
  if (name === "mistral") return startMistralJob(o.env, o.file, o.fileName, o.get);
  // ElevenLabs (Scribe v2 Medical, or Scribe v3): the ordinary request, fields
  // in the order it has always had.
  const model = name === "scribe_v3" ? STT_V3_MODEL_ID : STT_MODEL_ID;
  const form = new FormData();
  form.append("model_id", model);
  form.append("file", o.file, o.fileName);
  for (const [n, v] of sttUpstreamFields(o.get, model)) form.append(n, v);
  const ctrl = new AbortController();
  return jobFromFetch(fetch(ELEVENLABS_STT_URL, {
    method: "POST",
    headers: { "xi-api-key": o.apiKey },
    body: form,
    signal: ctrl.signal,
  }), ctrl, o.netStatus || 500);
}

// Whether a failed answer is worth sending to the backup: everything except a
// recording no service can use (mirrors the client's "permanent").
function worthFallingBack(p) {
  if (p.ok) return false;
  if (p.status === 413) return false;
  if (p.status === 400 && /too short|too large|empty|no audio/i.test((p.raw || "") + " " + (p.error || ""))) return false;
  return true;
}

function decorateJson(raw, extra) {
  if (!Object.keys(extra).length) return raw;
  try {
    return JSON.stringify(Object.assign(JSON.parse(raw), extra));
  } catch {
    return raw;
  }
}

function primaryResponse(p, plan, tStart) {
  const waitMs = p.at - tStart;
  const extra = {};
  if (plan.primary !== "elevenlabs") extra.stt_provider = plan.primary;
  if (plan.note) extra.stt_note = plan.note;
  if (p.ok) {
    const body = p.raw !== undefined ? decorateJson(p.raw, extra) : JSON.stringify(Object.assign({}, p.body, extra));
    return { status: p.status || 200, body, ctype: p.raw !== undefined ? (p.ctype || JSON_CT) : JSON_CT, waitMs };
  }
  if (p.raw !== undefined) return { status: p.status, body: p.raw, ctype: p.ctype || JSON_CT, waitMs };
  return {
    status: p.status || 502, ctype: JSON_CT, waitMs,
    body: JSON.stringify(Object.assign({ error: STT_SERVICE_NAMES[plan.primary] + " " + p.error }, extra)),
  };
}

// The race. o: { env, plan, tStart, primary (job), startBackup (() => job, or
// null), audioSecs }. Returns { status, body, ctype, waitMs, hedgeMs?,
// backupMs? } for sttResponse.
async function sttRace(o) {
  const plan = o.plan;
  let p = null;
  const pDone = o.primary.result.then((r) => { p = Object.assign(r, { at: Date.now() }); return "p"; });
  if (!o.startBackup) {
    await pDone;
    return primaryResponse(p, plan, o.tStart);
  }

  const waitMs = sttFallbackAfterMs(o.env, plan.primary, o.audioSecs);
  let timer = null;
  const first = await Promise.race([
    pDone,
    new Promise((resolve) => { timer = setTimeout(() => resolve("timer"), waitMs); }),
  ]);
  clearTimeout(timer);
  if (first === "p" && !worthFallingBack(p)) return primaryResponse(p, plan, o.tStart);

  const tB = Date.now();
  const why = p
    ? "returned an error (" + (p.network ? "could not be reached" : (p.brief || "HTTP " + p.status)) + ")"
    : "had not answered after " + (waitMs % 1000 === 0 ? waitMs / 1000 : (waitMs / 1000).toFixed(1)) + " s";
  const reason = STT_SERVICE_NAMES[plan.primary] + " " + why;
  const job = o.startBackup();
  let b = null;
  const bDone = job.result.then((r) => { b = r; return "b"; });
  // A backup that answered with NO TEXT has not rescued anything: the take
  // was sent to it because the main service was slow or failing, not because
  // the clinician said nothing. Letting "" win stopped the main service and
  // turned a real dictation into "No speech detected" with the recording
  // thrown away. So it never wins: the main service keeps going, and if that
  // fails too the take is one loud, RETRYABLE failure naming both.
  const bGood = () => Boolean(b && b.ok && b.body && String(b.body.text || "").trim());
  const hedge = () => ({ hedgeMs: tB - o.tStart, backupMs: Date.now() - tB });
  const fromBackup = () => ({
    status: 200,
    ctype: JSON_CT,
    body: JSON.stringify(Object.assign({}, b.body, { stt_provider: plan.backup, stt_fallback: reason },
      plan.note ? { stt_note: plan.note } : {})),
    waitMs: (p ? p.at : Date.now()) - o.tStart, // how long the main service was waited on
    ...hedge(),
  });

  const next = p ? await bDone : await Promise.race([pDone, bDone]);
  if (next === "b" && bGood()) {
    o.primary.abandon(); // stop waiting on the main service
    return fromBackup();
  }
  if (next === "p" && !worthFallingBack(p)) {
    job.abandon(); // the main service answered first after all
    return { ...primaryResponse(p, plan, o.tStart), ...hedge() };
  }
  // One of the two failed (or the backup heard nothing): the other is the
  // last chance.
  if (!b) await bDone;
  if (bGood()) return fromBackup();
  if (!p) await pDone;
  if (!worthFallingBack(p)) return { ...primaryResponse(p, plan, o.tStart), ...hedge() };
  return {
    // A 400 would read to the client as a recording no service can use; keep
    // the audio retryable instead.
    status: p.status === 400 ? 502 : (p.status || 502),
    ctype: JSON_CT,
    body: JSON.stringify({
      error: STT_SERVICE_NAMES[plan.primary] + " " + p.error + "; the " +
             STT_SERVICE_NAMES[plan.backup] + " fallback failed too (" + (b.ok ? "it returned no text" : b.error) + ").",
    }),
    waitMs: p.at - o.tStart,
    ...hedge(),
  };
}

// el = how long the main service was waited on (the name predates the other
// services; the client's slow-service detection reads it), hedge = when the
// backup was asked, backup = how long the backup worked.
function sttResponse(out, before, tBase, after) {
  let timing = before + ", el;dur=" + Math.max(0, out.waitMs || 0) + ", worker;dur=" + (Date.now() - tBase);
  if (typeof out.hedgeMs === "number") timing += ", hedge;dur=" + out.hedgeMs;
  if (typeof out.backupMs === "number") timing += ", backup;dur=" + out.backupMs;
  return new Response(out.body, {
    status: out.status,
    headers: {
      "content-type": out.ctype || JSON_CT,
      "cache-control": "no-store",
      "server-timing": timing + (after || ""),
    },
  });
}

// ───── Saved takes (2026-12-01) ─────
// The owner keeps every take for analysis, A/B tests of services and
// settings, and training: "I want to save all recordings and transcript
// pairs". R2 bucket eleven-takes, binding TAKES (wrangler.toml). Each take is
// a pair named by the SHA-256 of its audio:
//   takes/<sha256>.<webm|mp4|ogg>  the audio exactly as uploaded
//   takes/<sha256>.json            the service's RAW answer (before the
//                                  client's speaker filter) + what produced it
// A re-upload of the same recording (a retry, the second copy of a stuck
// upload, the background rescue) writes the same name, so it replaces the
// pair instead of adding one, and a failure never replaces a success.
// Rules, do not weaken any:
//   - Saving starts after the answer is decided and is never awaited before
//     the response (waitUntil): it can never slow, change or fail a take.
//     Every R2 call is caught; a failure is dropped without a log line.
//   - Only takes sent with the access code (the owner's key); never a BYO key;
//     never when the device's switch is off (save_take=0).
//   - Never the access code, a key or a request header: only the fields below.
// This is PHI (patients' voices and note text), kept until deleted.
const STT_MODELS = { elevenlabs: STT_MODEL_ID, scribe_v3: STT_V3_MODEL_ID, soniox: SONIOX_MODEL, openai: OPENAI_STT_MODEL, mistral: MISTRAL_STT_MODEL };

function shouldArchive(env, sharedKey, get) {
  return Boolean(env && env.TAKES && typeof env.TAKES.put === "function" && sharedKey && get("save_take") !== "0");
}

function audioExtOf(type) {
  return openAiFileName(type, "recording.webm").slice("recording.".length);
}

// The container from the audio's own first bytes, so the saved name and type
// are right even when the label is not (a relaunched recording is rebuilt
// labelled audio/webm whatever the recorder made, e.g. an iPhone's mp4).
// Unrecognised bytes fall back to the label.
function audioContainerOf(bytes, declared) {
  const d = String(declared || "");
  const at = (i, s) => [...s].every((c, k) => bytes[i + k] === c.charCodeAt(0));
  if (bytes[0] === 0x1a && bytes[1] === 0x45 && bytes[2] === 0xdf && bytes[3] === 0xa3) {
    return { ext: "webm", type: /webm/i.test(d) ? d : "audio/webm" };
  }
  if (at(4, "ftyp")) return { ext: "mp4", type: /mp4|m4a/i.test(d) ? d : "audio/mp4" };
  if (at(0, "OggS")) return { ext: "ogg", type: /ogg/i.test(d) ? d : "audio/ogg" };
  return { ext: audioExtOf(d), type: d || "audio/webm" };
}

// The keyterms a service was actually sent for this take: ElevenLabs (either
// model) gets the whole list, Soniox what fits its context, Mistral the first 100, OpenAI none.
function keytermsSentTo(service, get) {
  try {
    if (service === "openai") return [];
    if (service === "mistral") return mistralBiasTerms(get);
    if (service === "soniox") return (sonioxRequest("", get).context || {}).terms || [];
    return sanitizeKeyterms(JSON.parse(String(get("keyterms_json") || "[]")), { maxChars: 49, maxWords: 5, maxTerms: 1000 });
  } catch {
    return [];
  }
}

// "true" / "false" from the client, else null (an old client sends neither).
function archiveBool(v) {
  return v === "true" ? true : (v === "false" ? false : null);
}

// t: { audio (Blob), route ("batch" | "stream"), plan (sttPlan), out (sttRace),
// get (the client's fields), recMs }. Never rejects.
async function archiveTake(env, t) {
  try {
    const out = t.out;
    const ok = out.status >= 200 && out.status < 300;
    // A recording no service can use is not a take worth keeping.
    if (!ok && !worthFallingBack({ ok: false, status: out.status, raw: out.body })) return;
    const buf = await t.audio.arrayBuffer();
    const hex = [...new Uint8Array(await crypto.subtle.digest("SHA-256", buf))]
      .map((x) => x.toString(16).padStart(2, "0")).join("");
    const jsonKey = "takes/" + hex + ".json";
    let prev = null;
    let prevUnread = false;
    try {
      const o = await env.TAKES.get(jsonKey);
      if (o) prev = JSON.parse(await o.text());
    } catch {
      prevUnread = true; // a saved success may be there: a failure must not overwrite it
    }
    if (!ok && (prevUnread || (prev && prev.ok))) return;

    // A replace keeps the name the audio was first saved under (it is not
    // written again), so the JSON always names a file that exists.
    const box = audioContainerOf(new Uint8Array(buf, 0, Math.min(16, buf.byteLength)), t.audio.type);
    const audioFile = prev && prev.audio_file ? prev.audio_file : hex + "." + box.ext;
    const audioType = prev && prev.audio_file && prev.audio_type ? prev.audio_type : box.type;
    // The audio first, so a JSON's presence means its audio is there.
    if (!prev) await env.TAKES.put("takes/" + audioFile, buf, { httpMetadata: { contentType: audioType } });

    let body = null;
    try { body = JSON.parse(out.body); } catch { body = null; }
    if (!body || typeof body !== "object") body = {};
    const provider = ok ? (body.stt_provider || t.plan.primary) : null;
    let answer = null;
    if (ok) {
      answer = Object.assign({}, body);
      delete answer.stt_provider;
      delete answer.stt_fallback;
      delete answer.stt_note;
    }
    const recMs = Number(t.recMs);
    const gain = Number(t.get("mic_gain"));
    const surface = t.get("surface");
    const record = {
      v: 1,
      saved_at: new Date().toISOString(),
      audio_file: audioFile,
      audio_sha256: hex,
      audio_bytes: buf.byteLength,
      audio_type: audioType,
      rec_ms: isFinite(recMs) && recMs > 0 ? Math.round(recMs) : null,
      route: t.route,
      ok,
      status: out.status,
      primary: t.plan.primary,
      provider,
      fallback: Boolean(body.stt_fallback),
      fallback_reason: body.stt_fallback || null,
      model: (provider && STT_MODELS[provider]) || null,
      text: ok ? String(body.text || "") : null,
      answer,
      error: ok ? null : upstreamMessage(out.status, out.body),
      first_error: prev ? (prev.first_error || (prev.ok ? null : prev.error)) || null : null,
      // what the service that answered (else the main service) was sent
      keyterms: keytermsSentTo(provider || t.plan.primary, t.get),
      // the sampling seed it was sent (ElevenLabs only), for a like-for-like re-run
      seed: ["elevenlabs", "scribe_v3"].includes(provider || t.plan.primary) ? STT_SEED : null,
      diarize: t.get("diarize") === "true",
      noise_suppression: archiveBool(t.get("noise_suppression")),
      echo_cancel: archiveBool(t.get("echo_cancel")),
      mic_gain: t.get("mic_gain") !== null && isFinite(gain) ? gain : null,
      surface: surface === "phone" || surface === "desktop" ? surface : null,
    };
    await env.TAKES.put(jsonKey, JSON.stringify(record), { httpMetadata: { contentType: "application/json" } });
  } catch {
    // Never a take's problem.
  }
}

function archiveInBackground(ctx, env, t) {
  const p = archiveTake(env, t);
  if (ctx && typeof ctx.waitUntil === "function") ctx.waitUntil(p);
  else p.catch(() => {});
}

// OpenAI names the container by the file name, so the name follows the
// recording's type (iOS Safari records mp4 even where the client says webm).
function openAiFileName(type, fallback) {
  const t = String(type || "").toLowerCase();
  if (t.includes("mp4") || t.includes("m4a") || t.includes("aac")) return "recording.mp4";
  if (t.includes("ogg")) return "recording.ogg";
  if (t.includes("wav")) return "recording.wav";
  if (t.includes("mpeg") || t.includes("mp3")) return "recording.mp3";
  if (t.includes("webm")) return "recording.webm";
  return fallback || "recording.webm";
}

// One take through OpenAI gpt-transcribe: English, a one-line context prompt,
// no keyword list (see OPENAI_STT_PROMPT). It returns text only (no word
// timings, no speakers, no duration), so the speaker filter and the coverage
// guard have nothing to act on for an OpenAI take.
function startOpenAiJob(env, file, fileName) {
  const ctrl = new AbortController();
  const fd = new FormData();
  fd.append("model", OPENAI_STT_MODEL);
  fd.append("file", file, openAiFileName(file.type, fileName));
  fd.append("languages[]", "en");
  fd.append("prompt", OPENAI_STT_PROMPT);
  const result = fetch(OPENAI_STT_URL, {
    method: "POST",
    headers: { authorization: "Bearer " + env.OPENAI_API_KEY },
    body: fd,
    signal: ctrl.signal,
  }).then(async (r) => {
    const raw = await r.text();
    if (!r.ok) return { ok: false, status: r.status, error: upstreamMessage(r.status, raw), brief: "HTTP " + r.status };
    let d = null;
    try { d = JSON.parse(raw); } catch { d = null; }
    if (!d || typeof d.text !== "string") return { ok: false, status: 502, error: "an unreadable answer", brief: "unreadable answer" };
    return { ok: true, status: 200, body: { language_code: "en", text: d.text.trim(), words: [] } };
  }).catch((err) => ({ ok: false, status: 502, network: true, error: "could not be reached (" + (err?.message || String(err)) + ")" }));
  return { result, abandon() { try { ctrl.abort(); } catch {} } };
}

// The take's keyterms as Mistral context_bias terms: the client's order
// (custom, then checked lists) decides which fit under our 100-term cap.
// Voxtral 3 takes a phrase with its spaces ("negative pressure wound
// therapy"); Voxtral 2 wanted underscores, which Voxtral 3 does not ask for.
function mistralBiasTerms(get) {
  let keyterms = [];
  try {
    keyterms = JSON.parse(String(get("keyterms_json") || "[]"));
  } catch {
    keyterms = [];
  }
  return sanitizeKeyterms(keyterms, { maxChars: 49, maxWords: 5, maxTerms: MISTRAL_BIAS_MAX_TERMS });
}

// Voxtral 2 echoed an underscored bias phrase into its answer (its docs showed
// "the security of affordable_health_care"). We no longer send underscores,
// but a dictated note never contains one, so any that appear become spaces.
function mistralText(text) {
  return String(text || "").replace(/_+/g, " ").replace(/ {2,}/g, " ").trim();
}

// One take through Mistral Voxtral Small Transcribe 3: English, temperature 0,
// the take's keyterms as context_bias (one field per term, as Mistral's docs
// send them). Voxtral 3 has no word timestamps at all (segment only; asking for
// words is a 400), and none are asked for, so it returns text only (no word
// timings, no speakers, no duration): the speaker filter and the coverage guard
// have nothing to act on for a Mistral take, as for an OpenAI one.
function startMistralJob(env, file, fileName, get) {
  const ctrl = new AbortController();
  const fd = new FormData();
  fd.append("model", MISTRAL_STT_MODEL);
  fd.append("file", file, openAiFileName(file.type, fileName));
  fd.append("language", "en");
  fd.append("temperature", "0");
  for (const term of mistralBiasTerms(get)) fd.append("context_bias", term);
  const result = fetch(MISTRAL_STT_URL, {
    method: "POST",
    headers: { authorization: "Bearer " + env.MISTRAL_API_KEY },
    body: fd,
    signal: ctrl.signal,
  }).then(async (r) => {
    const raw = await r.text();
    if (!r.ok) return { ok: false, status: r.status, error: upstreamMessage(r.status, raw), brief: "HTTP " + r.status };
    let d = null;
    try { d = JSON.parse(raw); } catch { d = null; }
    if (!d || typeof d.text !== "string") return { ok: false, status: 502, error: "an unreadable answer", brief: "unreadable answer" };
    return { ok: true, status: 200, body: { language_code: "en", text: mistralText(d.text), words: [] } };
  }).catch((err) => ({ ok: false, status: 502, network: true, error: "could not be reached (" + (err?.message || String(err)) + ")" }));
  return { result, abandon() { try { ctrl.abort(); } catch {} } };
}

function keepAlive(ctx, promise) {
  const p = promise.catch(() => {});
  try {
    if (ctx && typeof ctx.waitUntil === "function") ctx.waitUntil(p);
  } catch {}
}

async function readJsonSafe(r) {
  try {
    return JSON.parse(await r.text());
  } catch {
    return null;
  }
}

function sleepMs(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function sonioxRequest(fileId, get) {
  let keyterms = [];
  try {
    keyterms = JSON.parse(String(get("keyterms_json") || "[]"));
  } catch {
    keyterms = [];
  }
  const context = {
    general: SONIOX_CONTEXT_GENERAL.map((g) => ({ key: g.key, value: g.value })),
    text: SONIOX_CONTEXT_TEXT,
  };
  // The keyterms in the client's order (custom, then the checked lists, then
  // the always-on ones), as many as fit; ',"terms":[]' is 11 characters and
  // each term costs its JSON length plus a comma.
  const room = Math.min(SONIOX_TERMS_MAX_CHARS, SONIOX_CONTEXT_MAX_CHARS - JSON.stringify(context).length - 11);
  const terms = [];
  let chars = 0;
  for (const term of sanitizeKeyterms(keyterms, { maxChars: 49, maxWords: 5, maxTerms: 1000 })) {
    const cost = JSON.stringify(term).length + 1;
    if (chars + cost > room) break;
    terms.push(term);
    chars += cost;
  }
  if (terms.length) context.terms = terms;
  return {
    model: SONIOX_MODEL,
    file_id: fileId,
    language_hints: ["en"],
    language_hints_strict: true,
    enable_speaker_diarization: get("diarize") === "true",
    context,
  };
}

// One take through Soniox's async API. Returns { result, abandon }: result
// resolves to { ok: true, body } (ElevenLabs-shaped) or { ok: false, error },
// never rejects. Requests already sent are never cut off (an upload aborted
// halfway could leave a file we hold no id for); abandon() stops the job
// between steps, and the cleanup deletes whatever was created.
function startSonioxJob(env, ctx, audio, fileName, get) {
  const auth = { authorization: "Bearer " + env.SONIOX_API_KEY };
  const ids = { file: null, tx: null };
  let abandoned = false;
  const failed = (step, status, data) => {
    const msg = data && (data.message || data.error_message || data.error_type);
    return {
      ok: false, status: 502, brief: step + (status ? " HTTP " + status : ""),
      error: step + (status ? " HTTP " + status : "") + (msg ? ": " + String(msg).slice(0, 200) : ""),
    };
  };
  const result = (async () => {
    try {
      const fd = new FormData();
      fd.append("file", audio, fileName || "recording.webm");
      let r = await fetch(SONIOX_API_URL + "/files", { method: "POST", headers: auth, body: fd });
      let data = await readJsonSafe(r);
      if (!r.ok || !data || !data.id) return failed("upload", r.status, data);
      ids.file = data.id;
      if (abandoned) return { ok: false, status: 499, error: "abandoned" };

      r = await fetch(SONIOX_API_URL + "/transcriptions", {
        method: "POST",
        headers: { ...auth, "content-type": "application/json" },
        body: JSON.stringify(sonioxRequest(ids.file, get)),
      });
      data = await readJsonSafe(r);
      if (!r.ok || !data || !data.id) return failed("start", r.status, data);
      ids.tx = data.id;

      let job = data;
      for (let i = 0; job.status !== "completed"; i++) {
        if (job.status === "error") {
          return { ok: false, status: 502, brief: "job failed", error: "job failed: " + String(job.error_message || job.error_type || "no reason given").slice(0, 200) };
        }
        if (i >= SONIOX_POLL_MAX) return { ok: false, status: 504, brief: "not finished", error: "not finished after " + i + " checks" };
        await sleepMs(SONIOX_POLL_MS[Math.min(i, SONIOX_POLL_MS.length - 1)]);
        if (abandoned) return { ok: false, status: 499, error: "abandoned" };
        r = await fetch(SONIOX_API_URL + "/transcriptions/" + ids.tx, { headers: auth });
        data = await readJsonSafe(r);
        if (!r.ok || !data) return failed("status", r.status, data);
        job = data;
      }
      if (abandoned) return { ok: false, status: 499, error: "abandoned" };

      r = await fetch(SONIOX_API_URL + "/transcriptions/" + ids.tx + "/transcript", { headers: auth });
      data = await readJsonSafe(r);
      if (!r.ok || !data) return failed("transcript", r.status, data);
      return { ok: true, status: 200, body: sonioxToElevenShape(data, job.audio_duration_ms) };
    } catch (err) {
      return { ok: false, status: 502, network: true, error: "network: " + (err?.message || String(err)) };
    }
  })();
  keepAlive(ctx, result.then(() => sonioxCleanup(auth, ids)));
  return { result, abandon() { abandoned = true; } };
}

// Delete the take's file and job from Soniox. The file goes first: a job that
// is still running (abandoned because ElevenLabs answered) fails once its
// file is gone, and only a finished job can be deleted, hence the retries.
async function sonioxCleanup(auth, ids) {
  if (ids.file) {
    try {
      await fetch(SONIOX_API_URL + "/files/" + ids.file, { method: "DELETE", headers: auth });
    } catch {}
  }
  if (!ids.tx) return;
  for (let i = 0; i < SONIOX_CLEANUP_TRIES; i++) {
    try {
      const r = await fetch(SONIOX_API_URL + "/transcriptions/" + ids.tx, { method: "DELETE", headers: auth });
      if (r.ok || r.status === 404) return;
    } catch {}
    await sleepMs(500 * (i + 1));
  }
}

// Soniox's transcript in ElevenLabs' shape. Soniox tokens are pieces of words
// that carry their own leading space ("hem", "ato", "che", "zia"); a token
// with a leading space starts a new word, punctuation joins the word before
// it, and a change of speaker always starts a new word. Timings are ms; the
// client reads seconds. A duration of 0 (not reported) is left out, so the
// coverage guard can never read it as "decoded nothing".
function sonioxToElevenShape(t, audioMs) {
  const tokens = Array.isArray(t && t.tokens) ? t.tokens : [];
  const sec = (v) => (typeof v === "number" && isFinite(v) ? v / 1000 : undefined);
  const words = [];
  let text = "";
  let cur = null;
  let curSpeaker = null;
  let brk = false;
  for (const tok of tokens) {
    if (!tok || typeof tok.text !== "string" || !tok.text) continue;
    if (tok.translation_status === "translation") continue;
    if (/^<[a-z]+>$/i.test(tok.text.trim())) continue; // control markers, never speech
    const speaker = tok.speaker === undefined || tok.speaker === null ? null : String(tok.speaker);
    let piece = tok.text;
    if (!piece.trim()) { text += piece; brk = true; continue; }
    const lead = /^\s/.test(piece);
    const turn = cur !== null && speaker !== curSpeaker;
    if (turn && !lead && text && !/\s$/.test(text)) piece = " " + piece;
    text += piece;
    const start = sec(tok.start_ms);
    const end = sec(tok.end_ms);
    if (!cur || lead || turn || brk) {
      cur = { text: piece.trim(), type: "word" };
      if (start !== undefined) cur.start = start;
      if (end !== undefined) cur.end = end;
      if (speaker !== null) cur.speaker_id = "speaker_" + speaker;
      curSpeaker = speaker;
      words.push(cur);
    } else {
      cur.text += piece;
      if (end !== undefined && (cur.end === undefined || end > cur.end)) cur.end = end;
    }
    brk = false;
  }
  if (!tokens.length && t && typeof t.text === "string") text = t.text;
  const out = { language_code: "en", text: text.trim(), words };
  if (typeof audioMs === "number" && isFinite(audioMs) && audioMs > 0) out.audio_duration_secs = audioMs / 1000;
  return out;
}

// ───── Mistake / missed-word reports (2026-11-21) ─────
// A clinician flags a take ("it wrote X, I said Y", or any other problem). The
// owner chose cloud storage ("reports to cloud") so reports from every device
// land in one place and a maintainer can query them directly:
//   wrangler d1 execute eleven-reports --remote --command "SELECT ..."
// D1 database eleven-reports, binding REPORTS_DB (wrangler.toml). A report
// carries the note's text, so: shared mode only, the access code (x-app-auth
// header, constant-time) gates every verb, failed auth spends the same fail
// budget as the phone link, rows older than REPORTS_RETAIN_MS are pruned on
// every insert, and the Worker never logs a URL, header or body.
const REPORT_MAX_BYTES  = 64 * 1024;
const REPORTS_RETAIN_MS = 90 * 24 * 3600 * 1000; // 90 days
const REPORTS_LIST_MAX  = 200;
let reportsTableReady = false;

async function ensureReportsTable(db) {
  if (reportsTableReady) return;
  await db.prepare(
    "CREATE TABLE IF NOT EXISTS reports (id TEXT PRIMARY KEY, created_at INTEGER NOT NULL, kind TEXT NOT NULL, " +
    "details TEXT, expected TEXT, note_text TEXT, note_created_at INTEGER, service TEXT, device TEXT, user_agent TEXT, timing TEXT)"
  ).run();
  await db.prepare("CREATE INDEX IF NOT EXISTS reports_created ON reports(created_at)").run();
  reportsTableReady = true;
}

function reportStr(v, max) {
  if (typeof v !== "string") return null;
  const t = v.trim();
  return t ? t.slice(0, max) : null;
}

// The access code in the x-app-auth header (constant-time), for the owner's
// own data routes (reports, proofreading — every saved recording and its
// text). Returns the refusal, or null to go on. The same per-IP budgets as the
// phone link, with one difference: an address that has spent its fail budget
// is refused OUTRIGHT for the rest of the window, the right code included. A
// 429 for a wrong guess beside a 200 for the right one would only tell a
// guesser when to stop. The owner never fails the check, so never meets it.
async function accessCodeRefusal(request, env, noCodeMsg) {
  const pass = ((env && env.APP_PASSPHRASE) || "").trim();
  if (!pass) return json({ error: noCodeMsg }, 403);
  const ip = request.headers.get("cf-connecting-ip") || "?";
  if (await overGlobalRateLimit(env && env.SESSION_RL, ip)) return rateLimited429();
  const bucket = linkRateBucket(ip);
  bucket.total++;
  if (bucket.total > LINK_RL_MAX_PER_IP || bucket.fails > LINK_RL_FAILS_PER_IP) return rateLimited429();
  const given = String(request.headers.get("x-app-auth") || "").trim();
  if (!given || !safeEqual(given, pass)) {
    bucket.fails++;
    if (await overGlobalRateLimit(env && env.SESSION_FAIL_RL, ip)) {
      // The global count is over (guesses spread across isolates): lock this
      // isolate's door too, since the global limiter cannot be asked again
      // without spending another try.
      bucket.fails = Math.max(bucket.fails, LINK_RL_FAILS_PER_IP + 1);
      return rateLimited429();
    }
    if (bucket.fails > LINK_RL_FAILS_PER_IP) return rateLimited429();
    return json({ error: "Invalid or missing access code." }, 401);
  }
  return null;
}

async function handleReports(request, env, url) {
  const refused = await accessCodeRefusal(request, env, "Reports need the shared access code, and this server has none.");
  if (refused) return refused;
  const db = env && env.REPORTS_DB;
  if (!db || typeof db.prepare !== "function") {
    return json({ error: "Report storage is not set up on the server." }, 503);
  }
  try {
    await ensureReportsTable(db);
    if (url.pathname === "/api/report" && request.method === "POST") {
      const raw = await request.text();
      if (raw.length > REPORT_MAX_BYTES) return json({ error: "Report too large." }, 413);
      let r;
      try { r = JSON.parse(raw); } catch { return json({ error: "Report is not valid JSON." }, 400); }
      const details  = reportStr(r && r.details, 4000);
      const expected = reportStr(r && r.expected, 200);
      if (!details && !expected) return json({ error: "Say what went wrong (or the word it missed)." }, 400);
      const now = Date.now();
      const id = now.toString(36) + "-" + Math.random().toString(36).slice(2, 8);
      // "auto": a failed take reported by the app itself (timings and error
      // type only, no note text), so a desktop that disappears still leaves
      // the evidence.
      const kind = r.kind === "word" ? "word" : (r.kind === "auto" ? "auto" : "problem");
      const noteAt = Number(r.noteCreatedAt);
      let timing = null;
      try { if (r.timing && typeof r.timing === "object") timing = JSON.stringify(r.timing).slice(0, 4000); } catch {}
      await db.prepare(
        "INSERT INTO reports (id, created_at, kind, details, expected, note_text, note_created_at, service, device, user_agent, timing) " +
        "VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)"
      ).bind(
        id, now, kind, details, expected,
        reportStr(r.noteText, 20000),
        isFinite(noteAt) && noteAt > 0 ? Math.round(noteAt) : null,
        reportStr(r.service, 40), reportStr(r.device, 40), reportStr(r.userAgent, 300), timing
      ).run();
      try { await db.prepare("DELETE FROM reports WHERE created_at < ?1").bind(now - REPORTS_RETAIN_MS).run(); } catch {}
      return json({ ok: true, id });
    }
    if (url.pathname === "/api/reports" && request.method === "GET") {
      const res = await db.prepare(
        "SELECT id, created_at, kind, details, expected, note_text, note_created_at, service, device FROM reports " +
        "ORDER BY created_at DESC LIMIT ?1"
      ).bind(REPORTS_LIST_MAX).all();
      return json({ reports: (res && res.results) || [] });
    }
    if (url.pathname.startsWith("/api/reports/") && request.method === "DELETE") {
      const id = decodeURIComponent(url.pathname.slice("/api/reports/".length)).replace(/[^a-z0-9-]/gi, "");
      if (!id) return json({ error: "Which report?" }, 400);
      await db.prepare("DELETE FROM reports WHERE id = ?1").bind(id).run();
      return json({ ok: true });
    }
    return json({ error: "Not found" }, 404);
  } catch (e) {
    return json({ error: "Report storage failed: " + String((e && e.message) || e).slice(0, 200) }, 500);
  }
}

// ───── Proofreading the saved takes (2026-12-07) ─────
// The owner listens to each saved take (/review) and confirms or fixes its
// transcript; the corrected text is the reference a training or A/B dataset is
// built on (tools/export-dataset.mjs). Rules, do not weaken any:
//   - The access code gates every verb (accessCodeRefusal); a BYO deploy has
//     none, so it has no review either.
//   - A review is its own object, reviews/<sha>.json, written ONLY here. The
//     saved take (takes/<sha>.*) is read, never written, so a re-save of the
//     same recording can never erase a review, and a review can never change
//     what the service wrote.
//   - The verdict is decided here, not by the page: the text as the service
//     wrote it (whitespace aside) is "ok", anything else "fixed"; "unusable"
//     keeps no reference text.
//   - The Worker never logs a URL, header or body (PHI).
const REVIEW_MAX_BYTES = 64 * 1024;
const REVIEW_ID_RE = /^[0-9a-f]{64}$/;
const REVIEW_AUDIO_FILE_RE = /^[0-9a-f]{64}\.(webm|mp4|ogg)$/;

async function r2ListAll(bucket, prefix, include) {
  const out = [];
  let cursor;
  for (let page = 0; page < 500; page++) {
    const res = await bucket.list(Object.assign({ prefix, limit: 1000 }, cursor ? { cursor } : {}, include ? { include } : {}));
    out.push(...((res && res.objects) || []));
    if (!res || !res.truncated || !res.cursor) break;
    cursor = res.cursor;
  }
  return out;
}

function reviewTidy(t) {
  return String(t || "").replace(/\s+/g, " ").trim();
}

async function readJsonObject(bucket, key) {
  const o = await bucket.get(key);
  if (!o) return null;
  return JSON.parse(await o.text());
}

async function handleReview(request, env, url) {
  const refused = await accessCodeRefusal(request, env, "Proofreading needs the shared access code, and this server has none.");
  if (refused) return refused;
  const bucket = env && env.TAKES;
  if (!bucket || typeof bucket.list !== "function" || typeof bucket.get !== "function") {
    return json({ error: "Saved takes are not set up on the server." }, 503);
  }
  try {
    const rest = url.pathname.slice("/api/review/takes".length);
    if (rest === "" || rest === "/") {
      if (request.method !== "GET") return json({ error: "Expected GET" }, 405);
      const takes = (await r2ListAll(bucket, "takes/")).filter((o) => /\.json$/.test(o.key));
      const reviews = await r2ListAll(bucket, "reviews/", ["customMetadata"]);
      const verdictOf = new Map();
      for (const o of reviews) {
        const id = o.key.slice("reviews/".length).replace(/\.json$/, "");
        let v = o.customMetadata && o.customMetadata.verdict;
        if (!v) { try { v = ((await readJsonObject(bucket, o.key)) || {}).verdict; } catch {} }
        if (v === "ok" || v === "fixed" || v === "unusable") verdictOf.set(id, v);
      }
      const at = (o) => (o.uploaded instanceof Date ? o.uploaded.getTime() : Date.parse(o.uploaded)) || 0;
      takes.sort((a, b) => at(b) - at(a) || (a.key < b.key ? 1 : -1));
      return json({
        takes: takes.map((o) => {
          const id = o.key.slice("takes/".length).replace(/\.json$/, "");
          return { id, saved_at: at(o) ? new Date(at(o)).toISOString() : null, review: verdictOf.get(id) || null };
        }),
      });
    }
    const m = /^\/([^/]+)(\/audio)?$/.exec(rest);
    if (!m) return json({ error: "Not found" }, 404);
    let id = "";
    try { id = decodeURIComponent(m[1]); } catch { id = ""; }
    if (!REVIEW_ID_RE.test(id)) return json({ error: "That is not a saved take's id." }, 400);
    const wantAudio = Boolean(m[2]);

    if (request.method === "PUT" && !wantAudio) {
      const raw = await request.text();
      if (raw.length > REVIEW_MAX_BYTES) return json({ error: "Review too large." }, 413);
      let r;
      try { r = JSON.parse(raw); } catch { return json({ error: "Review is not valid JSON." }, 400); }
      if (!r || typeof r !== "object") return json({ error: "Review is not valid JSON." }, 400);
      const unusable = r.unusable === true;
      // An empty reference would teach a model that speech is silence: a take
      // with nothing usable to say is unusable, never an empty "correct".
      if (!unusable && (typeof r.text !== "string" || !reviewTidy(r.text))) return json({ error: "Say what was said (text), or mark it unusable." }, 400);
      const take = await readJsonObject(bucket, "takes/" + id + ".json");
      if (!take) return json({ error: "No saved take with that id." }, 404);
      const rawText = reviewTidy(take.text);
      const text = unusable ? null : reviewTidy(r.text);
      const review = {
        v: 1,
        id,
        verdict: unusable ? "unusable" : (text === rawText ? "ok" : "fixed"),
        text,
        raw_text: rawText,
        provider: take.provider || null,
        model: take.model || null,
        noisy: r.noisy === true,
        reviewed_at: new Date().toISOString(),
      };
      await bucket.put("reviews/" + id + ".json", JSON.stringify(review), {
        httpMetadata: { contentType: "application/json" },
        customMetadata: { verdict: review.verdict },
      });
      return json({ ok: true, review });
    }
    if (request.method !== "GET") return json({ error: "Expected GET or PUT" }, 405);

    const take = await readJsonObject(bucket, "takes/" + id + ".json");
    if (!take) return json({ error: "No saved take with that id." }, 404);
    if (wantAudio) {
      const file = String(take.audio_file || "");
      if (!REVIEW_AUDIO_FILE_RE.test(file) || file.slice(0, 64) !== id) return json({ error: "The take names no audio file." }, 404);
      const a = await bucket.get("takes/" + file);
      if (!a) return json({ error: "The take's audio is missing." }, 404);
      // Typed from the file's own name (the container archiveTake read from the
      // bytes), never the label the client sent, and never sniffed.
      const type = "audio/" + file.slice(65);
      return new Response(a.body, { headers: { "content-type": type, "cache-control": "no-store", "x-content-type-options": "nosniff" } });
    }
    let review = null;
    try { review = await readJsonObject(bucket, "reviews/" + id + ".json"); } catch { review = null; }
    const words = ((take.answer && Array.isArray(take.answer.words)) ? take.answer.words : [])
      .filter((w) => w && w.type !== "spacing" && w.type !== "audio_event" && typeof w.text === "string")
      .map((w) => ({ text: w.text, start: w.start, end: w.end, speaker_id: w.speaker_id || null }));
    return json({
      id,
      saved_at: take.saved_at || null,
      rec_ms: take.rec_ms || null,
      ok: take.ok !== false,
      error: take.error || null,
      provider: take.provider || null,
      model: take.model || null,
      text: take.text == null ? "" : String(take.text),
      words,
      audio_type: take.audio_type || null,
      review,
    });
  } catch (e) {
    return json({ error: "Saved takes could not be read: " + String((e && e.message) || e).slice(0, 200) }, 500);
  }
}

function safeEqual(a, b) {
  if (typeof a !== "string" || typeof b !== "string" || a.length !== b.length) return false;
  let out = 0;
  for (let i = 0; i < a.length; i++) out |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return out === 0;
}

function json(obj, status = 200) {
  return new Response(JSON.stringify(obj, null, 2), {
    status,
    headers: {
      "content-type": "application/json; charset=utf-8",
      "cache-control": "no-store",
    },
  });
}

// Shared keyterm scrubber. The realtime and batch APIs accept different
// volumes/lengths, so the limits are parameters; the cleaning pipeline
// (strip risky chars, collapse whitespace, dedupe case-insensitively)
// is identical for both.
function sanitizeKeyterms(list, { maxChars, maxWords, maxTerms }) {
  const seen = new Set();
  return (Array.isArray(list) ? list : [])
    .filter((t) => typeof t === "string")
    .map((t) => t.trim().replace(/[<>{}\[\]\\]/g, "").replace(/\s+/g, " "))
    .filter(Boolean)
    .filter((t) => t.length <= maxChars && t.split(" ").length <= maxWords)
    .filter((t) => {
      const k = t.toLowerCase();
      if (seen.has(k)) return false;
      seen.add(k);
      return true;
    })
    .slice(0, maxTerms);
}


// Scrubbed once at module init through the same pipeline the proxies use, so
// the JSON injected into the inline <script> can never carry <> { } [ ] \
// characters that could break out of the page.
const KEYTERM_PRESETS_CLIENT_JSON = JSON.stringify(
  KEYTERM_PRESETS.map((p) => ({
    id: String(p.id),
    label: String(p.label),
    always: Boolean(p.always),
    terms: sanitizeKeyterms(p.terms, { maxChars: 49, maxWords: 5, maxTerms: 1000 }),
  }))
);

// Web app manifest so the page is installable as a standalone app
// (Chrome/Edge: address-bar install icon, or menu -> "Install app").
const MANIFEST = {
  name: "Scribe Dictation",
  short_name: "Dictation",
  description: "Push-to-talk medical dictation via ElevenLabs Scribe v2 Medical (batch)",
  start_url: "/",
  display: "standalone",
  background_color: "#1a1f24",
  theme_color: "#1a1f24",
  icons: [
    { src: "/icon-192.png", sizes: "192x192", type: "image/png" },
    { src: "/icon-512.png", sizes: "512x512", type: "image/png", purpose: "any" },
  ],
};

const ICON_192_B64 =
  "iVBORw0KGgoAAAANSUhEUgAAAMAAAADACAYAAABS3GwHAAAEb0lEQVR42u3dPVIbURRE4ZlXLME5iSMiSB2xJhbiNRGRQkREQs4ecILKKkpiZjT/r78T2VUGiVGf1/dKMmqbFbm5u/9sEM/r82O71m23wo5kKdo1Q//+9uKRRnP9+3Y1Gdqlgi/sGCvFHCK0go9kEdo5gi/0WEKGKURopwy/4GNpEcZKUIQfe+M4a2OfXWwFH8ltUIQfyW1QhB/JEhThR7IERfiRLEERfiRLUC75xsBeJBglwMEg4cdeJehqgSL8SJagdM39QA2cy3Qx9yN5HyhGHySPQsXlQTLF6Y/kFtAA0AA/bclAbRxnvQzdmoG9j0FGIOBYAMsvUpdhDQANABAAIACQRWsBRiKHX6eiAWAEAggAEADI4solWJaHp4/Of/P3zy8XigA5ge/6GkIQICL4Xd+LCASICj4RLMHCv+LtEACbDSUJjECRwTcSaQDh1wYEAAjg1NUCBBA2EhBAyEhAAIAATlctQACAANGnqhYgAEAAgAAAAfLmaXsAAQACAAQACAAQACAAQAAQwCUAAQACAAQACAAQACAAQACAAAABAAIABAAIABAAIABAAIAAAAEAAgAEqIK9fg6vzw8mAEAAgAAAAXLmafM/AQACJJ6qTn8CAARIPF2d/gSIDZnwEyA2bMJPAIAAiaeu0/9yrlyCacK3xmfyCr4GiG0D4SdArATCbwSKHIkEnwCRIgg+AaoZi/oIIfAEsCfAEgwQACAAQADAEjwVx8/GpC6mrkGYAOeegnx4+ogLwPdrcfh72nW4Sg09tELEDtD3QUwSxaFgCQZyBNACw3/GlF1AA0ADaIGMFnD6a4BYCSy+BBh0stUUmCE/S9rrABqgcgmc/ASIPuFcGwKMHoX2eIoOvd+pB0PsCDT0Ad+TBEPva3Ir2gEqk8DMT4BZT74tB+yS+5a+E8U3wKUSbEmES++PJwQIMCoIa4sw5vaFnwCTBWJpEcbenvD/x+8F+haMMcGa8z+TTCWY8BNgVgnOBXYLT7sKPwEGBWXKEK65Kwi+HSA2OMKvATbXBoKvAZyk7qsG0AaCTwAiCD4B9j8WLS2D0BMgTgahJ8Bul1Dv0d8mngVaUIq+oRZ+AgAEAAgAEAAgAEAAgAAAAQACAAQACAAQABiGd4N+sbVfdbgE3nSnAUAAgAAAAQACAAQACAAQAKgZL4R94UUhDQAQAIgS4PX5sW2aprn+fetqIIJD1l+fH1sNACMQQACAAECgABZhJC7AGgAa4JwhQK2n/0kBDpUA1M5x1o1AMAJ9N8MYhNqXXw0AnBJACyDl9O9sABKglvD3boBzpgB75lymS9cXaAHUOPr0GoFIgJrD3ymAfQA1zv2DBDg2iATYU/j77LK9GoAEqDH8g0YgEqC28A8SgASoLfyDBSABagp/0zTNqBe8bu7uPw9/fn978WhgN8G/uAG0AWoJ/+gGONUE2gBLBH+K8E8mwDkRyICpQz9V8GcRgAjYS/BnFeAnEUiBPmGfO/iLCDBEBmCp0K8iACmwdthP8Q9NZS5TPi79vAAAAABJRU5ErkJggg==";

const ICON_512_B64 =
  "iVBORw0KGgoAAAANSUhEUgAAAgAAAAIACAYAAAD0eNT6AAAOYklEQVR42u3dPVYcWRKA0aIOS8DHwZKFXCytiYWwJixcsLDkyGcPaqvPkRBVlT8vX76IuNec6emBzFLF9yILdHVgM9++//jtKgAs9/76fOUqbMOFNeQBxIEAwLAHEAUCwMA38AEEgQAw8AEQBALA0AdADAgAg/+zXz/f/AkDWOH27l4ICIAxh74hD5AnDirFQIlvtNXgN+wBakRBhRBI/Q22GPyGPkDdGMgcAim/sTWD38AHEAQVQiDVN7R08Bv6AGKgWgik+EYMfgCEQKEAWDL4DX0AWsVA5BAI+4XPHf4GPwBbhEDUCAj3RRv8AAiBYgEwZ/gb/AD0DoFIERDiCzX4ARACxQJg6vA3+AEYKQRGj4Cj4Q8A002dOaP/bbND1onBD4BtQLENgOEPgG1AsQ3AlAtk8AMQdRsw0iZgmA2A4Q9A9m3ASJuA3UvEyh+AapuAEbYBu/6fO/UDUDkE9oyA3R4BGP4AZDb6I4FdAsDwB0AE7BsB3QPA8AdABOwfAV2fPVz6Bg1+ADK79LmAnp8J6LYBMPwBsA14G2YT0CUADH8AGCsCNg8Awx8AxouA48gXAACqRkDoADhXMIY/ACLgbbctwGYBYPgDwLgRsEkAjPjXHgJARFvN1GPvL9TpHwDmzcYtIuA40jcIACKgj6YB4Lk/AGwTAa23AM0CwPAHgDgR0CQAfOgPAPpoNXM3/wyA0z8AjDc7VweA1T8A9I2AFluAVQFg+ANAzAg4urwAUM/iAHD6B4C4W4BFAWD4A0DsCPAIAAAKmh0ATv8AEH8LcOzxhQEAY83aWQHgN/4BwJjmzugmGwCnfwCItQWYHABO/wCQZwuwegPg9A8A8bYAkwLA6R8Acm0BVm0AnP4BIOYW4GIAOP0DQL4twOINgNM/AMTdAhyd/gGg3hZg0QbA6R8AYm8B/GVAAFDQyQCw/geA2M7N8tkbAOt/ABjLktl8dPoHgHpbgFkbAKd/AMixBfAhQAAo6J8AsP4HgFy+mu2TNwDW/wAwtjmz2iMAAChIAABA9QDw/B8Acvo84ydtADz/B4AYps5sjwAAoCABAACVA+DU83/rfwCI5dTs/nPW2wAAQOUNAAAgAAAAAQAApAsAHwAEgFwufRDQBgAAqm4AAAABAAAIAABAAAAAAgAAiOfKjwACQF63d/c2AACAAAAAAQAACAAAQAAAAAIAABAAAIAAAAAGd+0SQG6PLx+L/7dPDzcuIAgAIOugn/vvFAYgAIBEA3/p/7cgAAEAJB36U78uMQACAEg89MUACADA4D/7PQgBEABAgcEvBEAAAIUHvxAAAQAUHvxCAMbjNwGC4e/7BxsAwOCzDQAbAMDwd13ABgAw4GwDwAYAMPxdLxAAgGHmukEUHgGAATb8NfRIAGwAwPB3PQEBAIaV6woIADCkXF9AAIDh5DoDAgAMJdcbEABgGLnuIAAAAAEAOIW6/iAAAMPHfQABAIaOoeN+gAAAAAQAOG3ivoAAAEMG9wcEAAAgAMDpEvcJBAAYKrhfIAAAAAEATpO4byAAAAABAE6RuH8gAAAAAQBOj+4jIAAAQAAATo3uJwgAAEAAAAACAJKzLnZfQQAAAAIAABAAkI41sfsLAgAAEAAAgAAAAAQAxOf5sPsMAgAAEAAAgAAAAAQAACAAAAABABH4ZLj7DQIAABAAAIAAAAAEAAAgAAAAAQAACAAAQAAAAAIAABAAAIAAAAAEAAAgAAAAAQAACAAAQAAAAAIAAAQAACAAAAABAAAIAABAAAAAAgAAEAAAgAAAAAQAACAAAAABAAAIAABAAAAAAgAAEAAAgAAAAAQAAFR17RIQ2ePLh4vguu/q6eHGRcAGAAAQAACAAAAABAAAIAAAAAEAAAgAAEAAAAACAAAQAACAAAAABAAAIAAAQAAAAAIAABAAAIAAAAAEAAAgAAAAAQAACAAAQAAAAAIAABAAAIAAAADWunYJiOzp4cZFAFiyAXh/fb766r+4vbt3dQAgsFOz/P31+cojAACouAFwCQBAAAAAAgAAEAAAgAAAAAIHgB8FBIBczv0IoA0AAFTeAAAAAgAAEAAAQNoA8EFAAMjh0gcAbQAAoPoGAAAQAH/xGAAAYpg6s/8KgFOfAwAAYvs84z0CAICCBAAACIDTfA4AAMY2Z1b/EwA+BwAAuXw12z0CAICCZgWAxwAAMKa5M/rLAPAYAAByODXTZz8CsAUAgNin/7MBYAsAADlP/4s2AABAfIsCwGMAABjD0pl8NgA8BgCAmC7N8MWPAGwBACDm6X9SANgCAECu0/+qDYAtAADEPP1PDgBbAADIc/pfvQGwBQCAeKf/WQFgCwAAOU7/TTYAtgAAEOv0PzsAbAEAIP7pv9kGwBYAAOKc/hcFwLnCEAEA0H/4L9nQ+8uAAKCgRQFgCwAAcU//qzYAIgAAYg7/VQEAAMS1KgBsAQAg3um/yQZABABArOHfJADWfAMAwD6zs0kA+A2BANBHq5l77PEF2QIAwPrTf8sDd9NHACIAAMYf/s0DYM03BgCGfz/NA+BSoYgAAJg3G7f4rN0mGwAfCgSAsWfqcY8v2BYAAC7PxC0P1Jt+BkAEAMB4w3/zAFjzjQNA1eHfw+YB4EOBADBv9vX4LF2XDYAIAIBxhn+3ABABADDO8D8cDofuP6737fuP35f+mV8/37xKACgz+HsP/64bgDnfoG0AAIZ/sgAQAQAY/vsO/90CQAQAYPjv+5tzd/+VvVM+E3A4+FwAAHkG/97Df4gAmBMCIgAAp/42jqNcNI8EADD8C24A5mwCbAMAiDT4Rxv+Q20A5l4g2wAADP9EGwDbAAAM/oIbANsAAAz/4huAuZsA2wAA9h78EYZ/mAAQAgAY/IUDYG4ECAEAegz+aMM/ZAAIAQAM/sIBsCQChAAArQZ/5OEfPgDWhIAYAGDpT5FFHvypAkAIAGDwFw6AtSEgBgAM/eyDP3UAtAgBQQBQd+BnHvwlAqBlCIgBgBpDP/vgLxUArUNAFADkGfbVBn/JANg6BsQBwPhDvvLQFwCdQwCA8VQd/AJADAAY+gIAQQBg4AsABAGAgS8AEAUAhr0AQBwAGPLB/QfwL65wpcJThQAAAABJRU5ErkJggg==";

const INDEX_HTML = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <meta id="themeColorMeta" name="theme-color" content="#1a1f24" />
  <link rel="manifest" href="/manifest.webmanifest" />
  <link id="faviconLink" rel="icon" type="image/png" href="/icon-192.png" />
  <link rel="apple-touch-icon" href="/icon-192.png" />
  <title>ElevenLabs Scribe v2 Dictation</title>
  <style>
    /* Visual system (2026-11-21): a bedside monitor. A graphite bezel, a
       recessed "glass" for text and the trace, and parameter colours that each
       MEAN something — green = live signal / done, amber = working, red =
       recording / failure, cyan = anything you can act on. Readouts (the
       record band, the timer, section names) use the instrument face every
       target already has installed (Bahnschrift on Windows, DIN Alternate on
       Apple); prose uses the system UI face. Nothing is downloaded. */
    :root {
      color-scheme: dark;  /* native controls (audio player, scrollbars) match */
      --bg: #1a1f24;       /* bezel */
      --panel: #232a31;    /* raised surface: overlay cards, phone notes */
      --panel2: #12161a;   /* recessed glass: the note, inputs, the trace */
      --raised: #262e35;   /* buttons */
      --text: #e8edef;
      --muted: #8e99a1;
      --line: #2e373f;
      --accent: #5cc6e6;   /* cyan: interactive */
      --danger: #ff5b52;   /* red: recording, failure */
      --ok: #5fe08f;       /* green: live trace, done */
      --warn: #f2b640;     /* amber: working, check */
      --font-readout: "Bahnschrift", "DIN Alternate", "DIN 2014", "D-DIN", "Segoe UI", system-ui, sans-serif;
      --font-text: "Segoe UI Variable Text", "Segoe UI", system-ui, -apple-system, Roboto, sans-serif;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: var(--font-text); font-size: 15px;
      background: var(--bg); color: var(--text); line-height: 1.45;
    }
    main { max-width: 980px; margin: 0 auto; padding: 16px 18px 28px; }
    h1 {
      font-family: var(--font-readout); font-size: 15px; font-weight: 600;
      color: var(--muted); margin: 0 0 12px; letter-spacing: 0.02em;
    }
    .grid { display: grid; grid-template-columns: minmax(0, 1fr); gap: 22px; }
    /* Narrow (the real use, a sliver beside Cerner): one column, the settings
       below a rule. Wide: settings in a quiet side column behind a rule. */
    #settingsCard { border-top: 1px solid var(--line); padding-top: 14px; }
    @media (min-width: 860px) {
      .grid { grid-template-columns: minmax(0, 1fr) 360px; gap: 0 28px; align-items: start; }
      #settingsCard { border-top: 0; padding-top: 0; border-left: 1px solid var(--line); padding-left: 24px; }
    }
    .card { background: none; border: 0; padding: 0; }
    label { display: block; font-size: 13px; color: var(--muted); margin: 16px 0 6px; }
    textarea, input, select {
      width: 100%; background: var(--panel2); color: var(--text);
      border: 1px solid var(--line); border-radius: 8px; padding: 9px 10px;
      font: inherit; font-size: 14px; outline: none;
    }
    textarea:focus-visible, input:focus-visible, select:focus-visible {
      border-color: var(--accent); box-shadow: 0 0 0 2px rgba(92, 198, 230, 0.25);
    }
    select {
      appearance: none; -webkit-appearance: none; padding-right: 32px; cursor: pointer;
      background-image: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='12' height='8' viewBox='0 0 12 8'%3E%3Cpath d='M1 1.5l5 5 5-5' fill='none' stroke='%238e99a1' stroke-width='1.6'/%3E%3C/svg%3E");
      background-repeat: no-repeat; background-position: right 12px center;
    }
    input[type="range"] { padding: 0; border: 0; background: none; accent-color: var(--accent); }
    input[type="checkbox"] { accent-color: var(--accent); }
    textarea { min-height: 120px; resize: vertical; }
    button {
      font: inherit; font-size: 14px; color: var(--text);
      background: var(--raised); border: 1px solid transparent;
      padding: 8px 12px; border-radius: 8px; cursor: pointer;
      transition: background-color 0.12s, border-color 0.12s, color 0.12s;
    }
    button:hover { background: #2e373f; }
    button:focus-visible, summary:focus-visible, [contenteditable]:focus-visible {
      outline: 2px solid var(--accent); outline-offset: 2px;
    }
    button.primary { background: #16495a; color: #fff; }
    button.primary:hover { background: #1c5a6e; }
    button.danger { background: #6b1a16; border-color: #a3261f; }
    button:disabled { opacity: 0.45; cursor: not-allowed; }
    button.active { color: var(--accent); box-shadow: inset 0 0 0 1px var(--accent); }
    .row { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; }
    .row > * { flex: 1; }
    .row button { flex: 0 0 auto; }

    /* ── The record dock: the band + the capture trace, pinned to the top of
       the window (2026-12-05) so whether a take is recording is always in
       view, however far the notes or the settings are scrolled. Sticky inside
       main (which spans the whole page), so it never scrolls away. Its
       background follows the window wash (body -> main -> dock), so notes
       scroll under it cleanly. The negative margins keep the resting layout
       exactly where it was; the padding is the breathing room once pinned. ── */
    main { background-color: inherit; }
    #recDock {
      position: sticky; top: 0; z-index: 5;
      margin: -8px 0 -6px; padding: 8px 0 6px;
      background-color: inherit;
    }
    /* Wide window: the dock stays over the notes column (the 360px settings
       column + its 28px gap sit beside it). */
    @media (min-width: 860px) { #recDock { margin-right: 388px; } }

    /* ── The record band: the one bold element. Its colour is the state. ── */
    #recBand { position: relative; }
    #recordBtn {
      display: flex; align-items: center; gap: 14px; width: 100%; min-height: 64px;
      padding: 0 150px 0 18px; border-radius: 14px; text-align: left;
      background: var(--panel); border: 1px solid #36404a;
      font-family: var(--font-readout); font-size: 21px; font-weight: 600; letter-spacing: 0.01em;
    }
    #recordBtn::before {
      content: ""; flex: none; width: 18px; height: 18px; border-radius: 50%;
      background: var(--danger); box-shadow: 0 0 0 5px rgba(255, 91, 82, 0.16);
    }
    #recordBtn:hover { background: #29323a; border-color: #46525d; }
    #recordBtn.danger { background: #b3261e; border-color: #e0463c; color: #fff; }
    #recordBtn.danger::before { width: 16px; height: 16px; border-radius: 3px; background: #fff; box-shadow: none; animation: none; }
    body[data-state="busy"] #recordBtn:not(.danger)  { border-color: var(--warn); color: var(--warn); }
    body[data-state="busy"] #recordBtn:not(.danger)::before { background: var(--warn); box-shadow: 0 0 0 5px rgba(242, 182, 64, 0.16); }
    body[data-state="ok"] #recordBtn:not(.danger)    { border-color: rgba(95, 224, 143, 0.6); }
    body[data-state="warn"] #recordBtn:not(.danger)  { border-color: var(--warn); }
    body[data-state="fail"] #recordBtn:not(.danger),
    body[data-state="alarm"] #recordBtn:not(.danger) { border-color: var(--danger); }
    /* Pressed, but the mic has not started yet: NOT recording — say so, so the
       pinned band never leaves "am I recording?" open. After the state rules
       and as specific, so a leftover state colour (the last take's red) never
       shows instead; never on at the same time as .danger. */
    #recordBtn.starting, body[data-state] #recordBtn.starting { border-color: var(--warn); color: var(--warn); }
    #recordBtn.starting::before, body[data-state] #recordBtn.starting::before {
      background: transparent; box-shadow: inset 0 0 0 3px var(--warn);
      animation: recpulse 1s ease-in-out infinite;
    }
    #bandPills {
      position: absolute; right: 12px; top: 50%; transform: translateY(-50%);
      display: flex; flex-direction: column; align-items: flex-end; gap: 4px; pointer-events: none;
    }
    #bandPills .pill { margin: 0; white-space: nowrap; }
    #filterPill {
      pointer-events: auto; cursor: pointer; background: transparent; padding: 2px 8px; border-radius: 999px;
      font-family: var(--font-readout); font-size: 11.5px; letter-spacing: 0.02em; line-height: 1.45;
    }
    #filterPill.on  { color: var(--ok); border: 1px solid rgba(95, 224, 143, 0.5); }
    #filterPill.off { color: var(--warn); border: 1px solid rgba(242, 182, 64, 0.6); }
    #filterPill:hover { background: rgba(255, 255, 255, 0.06); }
    #filterPill:disabled { opacity: 0.6; cursor: default; }
    #recordBtn.danger ~ #bandPills .pill { color: #fff; border-color: rgba(255, 255, 255, 0.55); background: transparent; }

    /* ── The capture trace: a monitor lead, docked under the band. ── */
    #recFeedback {
      margin-top: 8px; padding: 10px 12px 8px;
      background: var(--panel2); border: 1px solid #262e35; border-radius: 12px;
    }
    .recfb-row { display: flex; align-items: baseline; gap: 8px; font-size: 13px; }
    #recDot { width: 9px; height: 9px; border-radius: 50%; background: var(--danger); flex: none; align-self: center; animation: recpulse 1.3s ease-in-out infinite; }
    @keyframes recpulse { 0%,100% { opacity: 1; } 50% { opacity: .25; } }
    #recState { color: var(--muted); }
    #recState.live { color: var(--ok); }
    #recTimer {
      margin-left: auto; font-family: var(--font-readout); font-size: 26px; font-weight: 600;
      line-height: 1; font-variant-numeric: tabular-nums; color: var(--ok);
    }
    #waveCanvas {
      width: 100%; height: 56px; margin-top: 6px; display: block; border-radius: 6px;
      background-image:
        repeating-linear-gradient(90deg, rgba(95, 224, 143, 0.08) 0 1px, transparent 1px 20px),
        repeating-linear-gradient(0deg, rgba(95, 224, 143, 0.08) 0 1px, transparent 1px 14px);
    }

    .status {
      font-size: 14px; color: var(--muted); margin-top: 10px;
      min-height: 20px; white-space: pre-wrap;
    }
    .status.ok { color: var(--ok); }
    .status.warn { color: var(--warn); }
    .status.err { color: var(--danger); }
    /* The recovery banner borrows .status colours but holds markup: its source
       indentation must not render as blank lines. */
    #journalRecover { white-space: normal; }
    #journalRecoverMsg { white-space: pre-wrap; }

    /* ── The note ── */
    .notelabel { margin-top: 18px; }
    .big {
      font-size: 17px; line-height: 1.5; white-space: pre-wrap; min-height: 140px;
      background: var(--panel2); border: 1px solid var(--line);
      border-radius: 12px; padding: 14px 16px; overflow-wrap: anywhere;
    }
    .big[contenteditable="true"] { cursor: text; }
    .big[contenteditable="true"]:focus { outline: none; border-color: var(--accent); box-shadow: inset 0 0 0 1px var(--accent); }
    .big.armed { border-color: var(--accent); box-shadow: inset 0 0 0 1px var(--accent); }
    .noteactions { margin-top: 10px; }
    /* The filed note: a left rule marks it as set aside, not active. */
    .lastdict { margin-top: 18px; border-left: 3px solid var(--line); padding: 2px 0 2px 12px; }
    .lastdict-label { color: var(--muted); font-size: 12.5px; margin-bottom: 4px; }
    .lastdict-text { white-space: pre-wrap; font-size: 14px; max-height: 96px; overflow: auto; caret-color: var(--accent); }
    /* While editing the slot, lift the height cap so the caret is never clipped
       by the overflow container (the "invisible caret on a new line" bug) and
       show the same accent edit ring as the active box (inset shadow = no reflow). */
    .lastdict-text[contenteditable="true"]:focus {
      outline: none; max-height: none; overflow: visible;
      box-shadow: inset 0 0 0 1px var(--accent); border-radius: 8px;
    }
    /* The desktop notes list: the phone's note cards, in the primary card. */
    #deskNotes { display: flex; flex-direction: column; gap: 8px; }
    #deskNotesEmpty { color: var(--muted); font-size: 14px; padding: 10px 2px; }
    #deskMoreBtn { align-self: flex-start; }
    .bnote.target { border-color: var(--accent); box-shadow: inset 0 0 0 1px var(--accent); }
    #primaryCard .bnote-text { font-size: 16px; line-height: 1.5; }
    .bnote-locked .bnote-actions button { opacity: 0.45; pointer-events: none; }
    /* Pairing: quiet until it matters. */
    .pairrow { margin-top: 18px; }
    .pairrow button, .historyrow button {
      background: transparent; border-color: var(--line); color: var(--muted);
    }
    .pairrow button:hover, .historyrow button:hover { color: var(--text); background: transparent; border-color: #46525d; }
    #pairPhoneBtn.linkdown { color: var(--danger); border-color: var(--danger); }

    .hint { color: var(--muted); font-size: 12.5px; margin-top: 6px; }
    .hint a { color: var(--accent); }
    .history-item { border-top: 1px solid var(--line); padding: 12px 0; }
    .history-meta { color: var(--muted); font-size: 12px; margin-bottom: 6px; }
    .history-text { white-space: pre-wrap; font-size: 14px; }
    .history-text[contenteditable="true"] { outline: none; border: 1px solid var(--accent); border-radius: 8px; padding: 6px; background: var(--panel2); }
    .unfiltered { margin-top: 6px; font-size: 12px; color: var(--muted); }
    .unfiltered > summary { cursor: pointer; color: var(--warn); }
    .unfiltered-text { white-space: pre-wrap; margin: 6px 0; padding: 6px; border: 1px dashed var(--line); border-radius: 8px; color: var(--text); }
    .checkbox {
      display: flex; gap: 10px; align-items: flex-start; cursor: pointer;
      color: var(--text); font-size: 14px; margin: 14px 0 0;
    }
    .checkbox input { width: 16px; height: 16px; margin: 2px 0 0; padding: 0; flex: none; }
    .checkbox small.hint { display: block; margin-top: 2px; }
    #keytermOver { color: var(--warn); font-weight: 600; }
    .pill {
      display: inline-block; margin-left: 8px; padding: 2px 8px; border-radius: 999px;
      font-family: var(--font-readout); font-size: 11.5px; letter-spacing: 0.02em;
      border: 1px solid var(--line); color: var(--muted); vertical-align: 1px;
    }
    .pill.open { color: var(--bg); background: var(--ok); border-color: var(--ok); }
    .pill.ok   { color: var(--ok); border-color: rgba(95, 224, 143, 0.5); }
    .pill.live { color: var(--bg); background: var(--accent); border-color: var(--accent); }
    .pill.rec  { color: #fff; background: #b3261e; border-color: #b3261e; }
    .pill.fail { color: #fff; background: var(--danger); border-color: var(--danger); }
    .pill.warn { color: var(--bg); background: var(--warn); border-color: var(--warn); }

    /* ── Settings: plain rows behind hairlines, a chevron that turns. ── */
    details.help { border-top: 1px solid var(--line); }
    #diagnosticsSection { border-bottom: 1px solid var(--line); }
    #history + details.help, .historyrow + #history[style*="none"] + details.help { margin-top: 14px; }
    details.help > summary {
      display: flex; align-items: center; justify-content: space-between; gap: 10px;
      padding: 13px 2px; cursor: pointer; list-style: none; user-select: none;
      font-family: var(--font-readout); font-size: 16px; font-weight: 600; color: var(--text);
    }
    details.help > summary::-webkit-details-marker { display: none; }
    details.help > summary::after {
      content: ""; flex: none; width: 7px; height: 7px; margin-right: 6px;
      border-right: 2px solid var(--muted); border-bottom: 2px solid var(--muted);
      transform: rotate(45deg); transition: transform 0.15s;
    }
    details.help[open] > summary::after { transform: rotate(-135deg); }
    details.help > summary:hover { color: var(--accent); }
    details.help .body { padding: 0 2px 18px; font-size: 14px; color: var(--text); }
    details.help .body > label:first-child, details.help .body > .checkbox:first-child { margin-top: 2px; }
    details.help h3 { font-size: 13px; margin: 12px 0 4px; color: var(--accent); }
    details.help p { margin: 4px 0; color: var(--muted); }
    .sliderval { color: var(--accent); font-family: var(--font-readout); font-size: 12.5px; margin-left: 4px; }
    #audioPreview { width: 100%; }
    kbd {
      background: var(--panel2); border: 1px solid var(--line); border-radius: 6px;
      padding: 2px 6px; font-size: 12px; color: var(--text);
    }

    /* Phone-pairing overlay: the desktop's front-and-center QR, shown on demand
       from the compact "Pair a phone" button. Additive fixed overlay — the QR is
       big only WHILE pairing, then closes the moment a phone joins, so the
       primary card's tiny-window compactness rules are untouched. */
    #pairOverlay { display: none; position: fixed; inset: 0; z-index: 50;
      background: rgba(10, 13, 16, 0.85); align-items: center; justify-content: center; padding: 16px; }
    #pairOverlay.show { display: flex; }
    body.bigbtn #pairOverlay { display: none !important; } /* a joined phone never hosts pairing */
    #pairCard { background: var(--panel); border: 1px solid var(--line); border-radius: 16px;
      padding: 22px; max-width: 360px; width: 100%; text-align: center; }
    #pairTitle { font-family: var(--font-readout); font-size: 19px; font-weight: 600; margin-bottom: 14px; }
    #pairQr { display: inline-block; line-height: 0; background: #fff; padding: 10px; border-radius: 12px; }
    #pairQr svg { width: min(64vmin, 280px); height: auto; display: block; }
    #pairCode { font-family: ui-monospace, Consolas, monospace; font-size: 34px; letter-spacing: 8px; color: var(--accent); margin: 16px 0 4px; }
    #pairInstr { font-size: 13px; color: var(--muted); line-height: 1.5; }
    #pairStatus { font-size: 13px; min-height: 18px; margin-top: 10px; color: var(--muted); }
    #pairStatus.ok { color: var(--ok); }
    #pairStatus.err { color: var(--danger); }
    #pairPhoneBtn, #pairDesktopBtn { flex: 0 0 auto; }
    /* "Pair to a desktop" overlay — the PHONE side of pairing (type the code the
       desktop shows). Unlike #pairOverlay it is NOT hidden under body.bigbtn:
       a solo big-button phone (override "always") needs it to reach a desktop.
       Sits above #bigUi (40) and beside #pairOverlay (50). */
    #joinOverlay { display: none; position: fixed; inset: 0; z-index: 52;
      background: rgba(10, 13, 16, 0.85); align-items: center; justify-content: center; padding: 16px; }
    #joinOverlay.show { display: flex; }
    #joinCard { background: var(--panel); border: 1px solid var(--line); border-radius: 16px;
      padding: 22px; max-width: 360px; width: 100%; text-align: center; }
    #joinTitle { font-family: var(--font-readout); font-size: 19px; font-weight: 600; margin-bottom: 10px; }
    #joinInstr { font-size: 13px; color: var(--muted); line-height: 1.5; text-align: left; }
    #joinCodeInput { font-family: ui-monospace, Consolas, monospace; font-size: 26px; letter-spacing: 6px; text-transform: uppercase;
      text-align: center; width: 100%; max-width: 200px; padding: 8px 6px; }
    #joinStatus { font-size: 13px; min-height: 18px; margin-top: 10px; color: var(--muted); }
    #joinStatus.ok { color: var(--ok); }
    #joinStatus.err { color: var(--danger); }
    /* Report a mistake: same shape as the pairing cards, above the phone layout. */
    #reportOverlay { display: none; position: fixed; inset: 0; z-index: 53;
      background: rgba(10, 13, 16, 0.85); align-items: center; justify-content: center; padding: 16px; }
    #reportOverlay.show { display: flex; }
    #reportCard { background: var(--panel); border: 1px solid var(--line); border-radius: 16px;
      padding: 20px 22px; max-width: 440px; width: 100%; max-height: 92vh; overflow-y: auto; }
    #reportTitle { font-family: var(--font-readout); font-size: 19px; font-weight: 600; margin-bottom: 10px; }
    #reportNote { font-size: 14px; color: var(--muted); border-left: 3px solid var(--line); padding: 2px 0 2px 10px;
      max-height: 5.6em; overflow: auto; white-space: pre-wrap; }
    #reportNote:empty { display: none; }
    #reportDetails { min-height: 84px; }
    #reportStatus { font-size: 13px; min-height: 18px; margin-top: 10px; color: var(--muted); }
    #reportStatus.ok { color: var(--ok); }
    #reportStatus.err { color: var(--danger); }
    .report-actions { margin-top: 10px; }
    /* The note's header: label left, a quiet text action right. */
    .notehead { display: flex; align-items: baseline; justify-content: space-between; gap: 10px; }
    .notehead .notelabel { margin-bottom: 6px; }
    button.quietbtn { background: none; border: 0; padding: 2px 0; color: var(--muted); font-size: 12.5px; text-decoration: underline; text-underline-offset: 3px; }
    button.quietbtn:hover { background: none; color: var(--accent); }
    .report-item { border-top: 1px solid var(--line); padding: 10px 0; font-size: 13px; }
    .report-meta { color: var(--muted); font-size: 12px; margin-bottom: 4px; }
    .report-note { color: var(--muted); white-space: pre-wrap; margin-top: 4px; max-height: 4.4em; overflow: hidden; }
    #reportsList > .row { margin-top: 8px; }
    /* Desktop indicator that the paired phone is actively dictating. */
    #phoneRecBadge.rec { color: var(--danger); }
    #phoneRecBadge.xcribe { color: var(--muted); }
    #phoneRecBadge .recdot {
      display: inline-block; width: 10px; height: 10px; border-radius: 50%;
      background: var(--danger); animation: phoneRecPulse 1s ease-in-out infinite;
    }
    #phoneRecBadge.xcribe .recdot { background: var(--muted); animation: none; }
    @keyframes phoneRecPulse { 0%, 100% { opacity: 1; } 50% { opacity: 0.25; } }
    /* Mic tips: a one-time, phone-first onboarding nudge for keeping OTHER
       people's voices out of the notes (iOS Voice Isolation + close-mic +
       push-to-talk discipline). Auto-shown once on the big-button surface,
       reopenable from the phone layout's top row. */
    #micTips { display: none; position: fixed; inset: 0; z-index: 60;
      background: rgba(10, 13, 16, 0.85); align-items: center; justify-content: center; padding: 16px; }
    #micTips.show { display: flex; }
    #micTipsCard { position: relative; background: var(--panel); border: 1px solid var(--line); border-radius: 16px;
      padding: 22px; max-width: 380px; width: 100%; max-height: 86vh; overflow-y: auto; }
    #micTipsCloseBtn { position: absolute; top: 10px; right: 10px; width: 36px; height: 36px; padding: 0;
      border-radius: 50%; background: transparent; color: var(--muted); font-size: 18px; line-height: 1; }
    #micTipsCloseBtn:hover { color: var(--text); background: var(--raised); }
    #micTipsTitle { font-family: var(--font-readout); font-size: 19px; font-weight: 600; margin: 0 40px 10px 0; }
    #micTipsCard ol, #micTipsCard ul { margin: 0; padding-left: 20px; font-size: 14px; line-height: 1.55; }
    #micTipsCard li { margin: 5px 0; }
    #micTipsCard .mt-key { color: var(--text); font-weight: 600; }
    /* [UI] Window-wide state cue for a shrunk PWA window on a machine with no
       speakers. "full" repaints the whole window so any visible sliver of it
       reads at a glance; "border" draws an edge frame only; "off" disables it.
       Never applied under .bigbtn — the phone overlay has its own screen state. */
    body { transition: background-color .18s ease; }
    body.tint-full[data-state="rec"]:not(.bigbtn)     { background: #3c1513; }
    body.tint-full[data-state="busy"]:not(.bigbtn)    { background: #352a10; }
    body.tint-full[data-state="ok"]:not(.bigbtn)      { background: #11301f; }
    body.tint-full[data-state="warn"]:not(.bigbtn)    { background: #352a10; }
    body.tint-full[data-state="fail"]:not(.bigbtn),
    body.tint-full[data-state="alarm"]:not(.bigbtn)   { background: #45110f; }
    #stateEdge {
      position: fixed; inset: 0; pointer-events: none; z-index: 60;
      border: 0 solid transparent; transition: border-color .18s, border-width .18s;
    }
    body.tint-border[data-state="rec"]:not(.bigbtn)   #stateEdge { border-width: 7px; border-color: var(--danger); }
    body.tint-border[data-state="busy"]:not(.bigbtn)  #stateEdge { border-width: 7px; border-color: var(--warn); }
    body.tint-border[data-state="warn"]:not(.bigbtn)  #stateEdge { border-width: 7px; border-color: var(--warn); }
    body.tint-border[data-state="ok"]:not(.bigbtn)    #stateEdge { border-width: 7px; border-color: var(--ok); }
    body.tint-border[data-state="fail"]:not(.bigbtn),
    body.tint-border[data-state="alarm"]:not(.bigbtn) #stateEdge { border-width: 7px; border-color: var(--danger); }
    /* Recording is the one state worth a moving cue: a static red can be mistaken
       for a theme. Respects prefers-reduced-motion. */
    @keyframes stateEdgePulse { 0%,100% { opacity: 1; } 50% { opacity: .45; } }
    body.tint-full[data-state="rec"]:not(.bigbtn)   #stateEdge,
    body.tint-border[data-state="rec"]:not(.bigbtn) #stateEdge {
      border-width: 7px; border-color: var(--danger); animation: stateEdgePulse 1.4s ease-in-out infinite;
    }
    @media (prefers-reduced-motion: reduce) {
      #stateEdge, #recDot, #phoneRecBadge .recdot, #recordBtn.starting::before { animation: none !important; }
      details.help > summary::after, button, body { transition: none !important; }
    }
    #timingReadout {
      font: 12px/1.5 ui-monospace, SFMono-Regular, Consolas, Menlo, monospace;
      color: var(--muted); white-space: pre-wrap; word-break: break-word; margin-top: 6px;
    }
    /* Tiny/minimized app window: shed chrome so record + status + transcript
       stay usable; everything else lives in the collapsible sections. */
    @media (max-width: 600px), (max-height: 600px) {
      main { padding: 8px 10px 16px; }
      h1 { display: none; }
      .grid { gap: 14px; }
      #recordBtn { min-height: 56px; font-size: 18px; padding-left: 14px; padding-right: 130px; gap: 12px; }
      #recTimer { font-size: 22px; }
      #waveCanvas { height: 44px; }
      .big { min-height: 72px; font-size: 16px; padding: 10px 12px; }
      textarea { min-height: 80px; }
      label { margin: 10px 0 4px; }
      .notelabel { margin-top: 12px; }
      .checkbox { margin-top: 10px; }
      .status { margin-top: 6px; }
      .pairrow { margin-top: 12px; }
      details.help > summary { padding: 11px 2px; font-size: 15px; }
    }
    /* Phone notes layout (the "big-button" surface; the code keeps the bigbtn
       names). Active only while body carries .bigbtn (joined to a desktop
       session, or forced by the per-device override) — NEVER keyed on screen
       size. Additive: a fixed overlay above the normal page, so the desktop
       layout and its tiny-window compactness rules above are untouched. The
       phone's dictations are a scrolling notes list, and the record control is
       a floating button, so earlier notes stay in view and can be added to. */
    #bigUi, #bigReturnBtn { display: none; }
    body.bigbtn main > h1, body.bigbtn main > .grid, body.bigbtn main > #recDock { display: none; }
    body.bigbtn #bigUi {
      display: flex; flex-direction: column; position: fixed; inset: 0;
      z-index: 40; padding: 10px 12px 0; gap: 8px;
      background: var(--bg); transition: background-color 0.25s;
    }
    body.bigbtn.bigbtn-settings #bigUi { display: none; }
    body.bigbtn.bigbtn-settings main > .grid { display: grid; }
    /* Inside the phone layout's Settings view the floating button is the record
       control; the card's "Start recording" only invites a second, confusing way in. */
    body.bigbtn.bigbtn-settings #recordBtn { display: none; }
    body.bigbtn.bigbtn-settings #bigReturnBtn {
      display: block; position: fixed; right: 12px; bottom: 12px; z-index: 41;
      background: #0c4a6e; border-color: #0369a1; font-weight: 600;
    }
    /* Wraps: at 375px the badge + pills + three buttons overflowed off-screen
       (Settings unreachable) once the Pair/Leave button joined the row. */
    #bigTopRow { width: 100%; display: flex; flex-wrap: wrap; gap: 6px 8px; align-items: center; flex: 0 0 auto; }
    #bigJoinedBadge { font-family: var(--font-readout); color: var(--accent); font-size: 14px; flex: 1 1 auto; min-width: 0; }
    #bigTopRow button { flex: 0 0 auto; white-space: nowrap; padding: 7px 10px; font-size: 13px; }
    #bigMicPill, #bigDesktopPill { font-size: 12px; white-space: nowrap; flex: 0 0 auto; }
    #bigMicPill.ok, #bigDesktopPill.ok { color: var(--muted); }
    #bigMicPill.bad, #bigDesktopPill.bad { color: var(--danger); font-weight: 600; }
    /* Undelivered-notes chips (phone delivery queue) — tappable, warn-toned. */
    #queueChip, #bigQueueChip {
      color: var(--warn); border: 1px solid var(--warn); border-radius: 10px;
      padding: 2px 10px; font-size: 12.5px; cursor: pointer; user-select: none;
    }
    #bigQueueChip { flex: 0 0 auto; text-align: center; }
    /* Saved-recording retry: the crash/upload recovery banner lives in the primary
       card, which this overlay COVERS — on the phone (where the timeouts actually
       happen) the rescue has to be reachable here or it may as well not exist. */
    #bigRecoverChip {
      color: var(--danger); border: 1px solid var(--danger); border-radius: 10px;
      padding: 4px 10px; font-size: 12.5px; cursor: pointer; user-select: none;
      flex: 0 0 auto; text-align: center; font-weight: 600;
    }
    /* The state headline + status line: compact, but the headline is still
       readable at arm's length, and the whole overlay (plus the frame below)
       carries the colour. */
    #bigHead { flex: 0 0 auto; display: flex; flex-direction: column; gap: 2px; }
    #bigStateRow { display: flex; align-items: baseline; gap: 10px; min-height: 28px; }
    #bigState { font-family: var(--font-readout); font-size: 24px; font-weight: 700; letter-spacing: 1px; }
    #bigRecInfo { font-size: 14px; font-variant-numeric: tabular-nums; color: var(--text); }
    #bigStatus {
      font-size: 13px; color: var(--text); min-height: 18px;
      max-height: 4.4em; overflow: auto; white-space: pre-wrap;
    }
    /* What happens to each take while paired: straight to the desktop (the phone
       as a microphone), or kept here to review and send later. */
    #bigModeRow { flex: 0 0 auto; display: flex; align-items: center; gap: 6px; flex-wrap: wrap; font-size: 12.5px; color: var(--muted); }
    #bigModeRow button { padding: 6px 12px; font-size: 13px; border-radius: 999px; }
    #bigModeRow button.on { background: #0c4a6e; border-color: #0369a1; color: #fff; font-weight: 600; }
    /* Selection / not-sent bar: sits above the list, never under the button. */
    #bigSelBar {
      flex: 0 0 auto; display: flex; align-items: center; gap: 6px; flex-wrap: wrap;
      background: var(--panel); border: 1px solid var(--line); border-radius: 12px; padding: 6px 8px;
    }
    #bigSelBar.selecting { border-color: #0369a1; }
    #bigSelInfo { flex: 1 1 auto; font-size: 13px; min-width: 0; }
    #bigSelBar button { padding: 6px 9px; font-size: 13px; white-space: nowrap; }
    #bigNotes {
      flex: 1 1 auto; min-height: 0; overflow-y: auto; -webkit-overflow-scrolling: touch;
      display: flex; flex-direction: column; gap: 8px;
      /* Room to scroll the last note clear of the floating button + target bar. */
      padding-bottom: calc(env(safe-area-inset-bottom, 0px) + 170px);
    }
    .bnote { flex: 0 0 auto; background: var(--panel); border: 1px solid var(--line); border-radius: 12px; padding: 8px 10px; }
    .bnote.selected { border-color: #0369a1; background: #0f1d2b; }
    .bnote.target { border-color: var(--accent); box-shadow: inset 0 0 0 1px var(--accent); }
    .bnote-head { display: flex; align-items: center; gap: 8px; font-size: 12px; color: var(--muted); }
    .bnote-head input[type="checkbox"] { width: 20px; height: 20px; margin: 0; flex: 0 0 auto; padding: 0; accent-color: #0369a1; }
    .bnote-time { flex: 1 1 auto; min-width: 0; }
    .bnote-tag { white-space: nowrap; }
    .bnote-tag.sent { color: var(--ok); }
    .bnote-tag.queued { color: var(--warn); }
    .bnote-tag.unsent { color: var(--warn); font-weight: 700; }
    .bnote-text {
      white-space: pre-wrap; font-size: 15px; margin: 6px 0; padding: 4px 6px;
      border-radius: 8px; min-height: 1.4em; caret-color: var(--accent); overflow-wrap: anywhere;
    }
    .bnote-text[contenteditable="true"]:focus { outline: none; box-shadow: inset 0 0 0 1px var(--accent); background: var(--panel2); }
    .bnote-actions { display: flex; gap: 6px; flex-wrap: wrap; }
    .bnote-actions button { padding: 6px 10px; font-size: 13px; }
    .bnote-actions button.on { border-color: var(--accent); box-shadow: inset 0 0 0 1px var(--accent); color: var(--accent); }
    .bnote-actions button.confirm { background: #5f1717; border-color: #991b1b; }
    /* A take is in flight: note actions wait (the handlers guard too). */
    #bigUi.in-session .bnote-actions button,
    #bigUi.in-session #bigSelBar button,
    #bigUi.in-session #bigModeRow button { opacity: 0.45; pointer-events: none; }
    #bigNotesEmpty { color: var(--muted); font-size: 14px; text-align: center; padding: 28px 12px; }
    #bigMoreBtn { align-self: center; flex: 0 0 auto; }
    /* "Next take adds to …" — just above the floating button. */
    #bigTargetBar {
      position: fixed; left: 12px; right: 12px; z-index: 42;
      bottom: calc(env(safe-area-inset-bottom, 0px) + 114px);
      display: flex; align-items: center; gap: 8px;
      background: #0c2536; border: 1px solid var(--accent); border-radius: 12px;
      padding: 6px 8px 6px 12px; font-size: 13px;
    }
    #bigTargetText { flex: 1 1 auto; min-width: 0; overflow: hidden; white-space: nowrap; text-overflow: ellipsis; }
    #bigTargetBar button { flex: 0 0 auto; padding: 6px 10px; font-size: 13px; }
    /* The floating record button: hold = push-to-talk, tap = start/stop. */
    #bigBtn {
      position: fixed; left: 50%; transform: translateX(-50%); z-index: 42;
      bottom: calc(env(safe-area-inset-bottom, 0px) + 18px);
      width: 84px; height: 84px; border-radius: 50%; padding: 0;
      border: 4px solid #46525d; background: var(--panel); color: var(--text);
      box-shadow: 0 6px 18px rgba(0, 0, 0, 0.6);
      touch-action: none; user-select: none; -webkit-user-select: none;
      -webkit-touch-callout: none; -webkit-tap-highlight-color: transparent;
    }
    /* The button is an icon, like a voice recorder's (2026-11-21: "it says
       HOLD. The button is weird"): a red dot to record, a white square to
       stop, an amber ring while working, a "+" badge when the take will be
       added to a note. The mode is data-mode; aria-label says it in words. */
    #bigBtn::before {
      content: ""; position: absolute; inset: 0; margin: auto;
      width: 34px; height: 34px; border-radius: 50%; background: var(--danger);
    }
    #bigBtn[data-mode="stop"]::before { width: 26px; height: 26px; border-radius: 5px; background: #fff; }
    #bigBtn[data-mode="busy"]::before {
      width: 30px; height: 30px; background: transparent; box-sizing: border-box;
      border: 4px solid var(--warn); border-top-color: transparent; animation: bigSpin 0.8s linear infinite;
    }
    #bigBtn[data-mode="add"]::after {
      content: "+"; position: absolute; top: -4px; right: -4px; width: 28px; height: 28px; border-radius: 50%;
      background: var(--accent); color: var(--bg); font: 700 22px/27px var(--font-readout); text-align: center;
    }
    @keyframes bigSpin { to { transform: rotate(360deg); } }
    @media (prefers-reduced-motion: reduce) {
      #bigBtn::before { animation: none !important; }
      #bigUi[data-screen="ok"]::after { animation: none !important; opacity: 0; } /* the headline + beep carry success */
    }
    #bigUi.targeting #bigBtn { border-color: var(--accent); }
    /* Whole-screen status: the overlay background IS the at-arm's-length
       indicator, derived from the same transitions that drive the pills. The
       notes cover most of it now, so a frame at the screen edge carries the
       colour too (pointer-events: none — it never eats a tap). */
    #bigUi::after {
      content: ""; position: fixed; inset: 0; z-index: 43; pointer-events: none;
      border: 0 solid transparent;
    }
    body.bigbtn #bigUi[data-screen="connecting"] { background: #3d3008; }
    body.bigbtn #bigUi[data-screen="rec"]        { background: #420d0d; }
    body.bigbtn #bigUi[data-screen="busy"]       { background: #3d3008; }
    /* Success flashes green and settles back (2026-11-21: "this weird persistent
       green box"); the DONE/SAVED headline stays. Failures stay red. */
    body.bigbtn #bigUi[data-screen="ok"]         { animation: bigFlash 1.6s ease-out; }
    body.bigbtn #bigUi[data-screen="warn"]       { background: #78350f; }
    body.bigbtn #bigUi[data-screen="fail"]       { background: #7f1d1d; }
    body.bigbtn #bigUi[data-screen="alarm"]      { background: #7f1d1d; animation: bigAlarm 0.5s linear infinite alternate; }
    #bigUi[data-screen="rec"]::after        { border: 5px solid #ef4444; }
    #bigUi[data-screen="connecting"]::after,
    #bigUi[data-screen="busy"]::after,
    #bigUi[data-screen="warn"]::after       { border: 5px solid #f59e0b; }
    #bigUi[data-screen="ok"]::after         { border: 5px solid #22c55e; animation: bigOkFade 2.2s ease-out forwards; }
    #bigUi[data-screen="fail"]::after,
    #bigUi[data-screen="alarm"]::after      { border: 5px solid #ef4444; }
    #bigUi[data-screen="rec"] #bigBtn        { border-color: #ef4444; background: #b91c1c; color: #fff; animation: bigPulse 1.2s ease-in-out infinite; }
    #bigUi[data-screen="connecting"] #bigBtn { border-color: var(--warn); }
    #bigUi[data-screen="busy"] #bigBtn       { border-color: var(--warn); }
    #bigUi[data-screen="ok"] #bigBtn         { border-color: var(--ok); }
    #bigUi[data-screen="warn"] #bigBtn       { border-color: var(--warn); }
    #bigUi[data-screen="fail"] #bigBtn       { border-color: var(--danger); }
    #bigUi[data-screen="alarm"] #bigBtn      { border-color: var(--danger); }
    @keyframes bigPulse { 0%, 100% { box-shadow: 0 0 0 0 rgba(239,68,68,0.55); } 50% { box-shadow: 0 0 0 18px rgba(239,68,68,0); } }
    @keyframes bigFlash { from { background: #1f7a45; } }
    @keyframes bigOkFade { 0%, 45% { opacity: 1; } 100% { opacity: 0; } }
    @keyframes bigAlarm { from { background: #7f1d1d; } to { background: #450a0a; } }
  </style>
</head>

<body>
<main>
  <h1>Dictation</h1>

  <!-- The record dock (2026-12-05, the owner: "pinned to the top of the window
       … I need to be able to see if we're actually recording or not"): the
       record band and the capture trace stay at the top of the window however
       far the notes or the settings are scrolled. A direct child of main, not
       of the primary card, so it stays pinned through the settings too. -->
  <div id="recDock">
    <!-- The record band: the one control that matters, coloured by state
         (#recordBtn.danger while recording, .starting while the press waits for
         the mic, body[data-state] otherwise — the same derived state the window
         wash uses). The capture trace docks directly under it while a take is
         running. -->
    <div id="recBand">
      <button id="recordBtn" class="primary">Start recording</button>
      <!-- The band's readouts: the mic, and the speaker filter (2026-11-21,
           the owner: "That's a key feature") — a tap turns the filter on or
           off between takes, so its state is visible on every take. -->
      <div id="bandPills">
        <span id="micPill" class="pill">mic off</span>
        <button id="filterPill" class="pill on" type="button" aria-pressed="true">Speaker filter ✓</button>
      </div>
    </div>
    <div id="recFeedback" style="display:none">
      <div class="recfb-row">
        <span id="recDot"></span>
        <span id="recState">Listening…</span>
        <span id="recTimer">0:00</span>
      </div>
      <canvas id="waveCanvas"></canvas>
    </div>
  </div>

  <div class="grid">
    <section class="card" id="primaryCard">
      <!-- One line on purpose: .status is pre-wrap, so source indentation
           rendered as ragged indents + hard breaks in a tiny window. -->
      <div class="status" id="status">Hold Ctrl+Space to talk, or tap it to start and stop. Keep this window in front until the beep, then paste.</div>

      <!-- Crash-recovery banner: shown only when the dictation journal finds a
           take that captured audio but never finished (the app died mid-dictation
           before upload). Hidden otherwise, so the compact card stays compact. -->
      <div id="journalRecover" class="status err" style="display:none; margin-top:8px;">
        <div id="journalRecoverMsg"></div>
        <div class="row" style="margin-top: 8px;">
          <button id="journalRecoverBtn" class="primary" title="Transcribe the interrupted recording and copy it">Recover the interrupted dictation</button>
          <button id="journalDiscardBtn" title="Discard the interrupted recording (it cannot be recovered later)">Discard</button>
        </div>
      </div>

      <!-- The notes list (2026-11-22, the owner: "I should be able to add in to
           any prior dictation and edit them … each one should be easily
           editable"). Every dictation is a card — the same card the phone
           layout uses (buildNoteCard): edit in place, ➕ Add to this, Copy,
           Report, delete. The notes ARE the history entries. -->
      <div class="notehead">
        <label class="notelabel">Notes <span id="appendChip" class="pill" style="display:none;"></span></label>
      </div>
      <div id="deskNotes"></div>

      <div class="row pairrow">
        <!-- Pairing is two-sided and the same page serves both ends, so BOTH
             directions are named: "Pair a phone" is what the DESKTOP clicks
             (show a QR/code); "Pair to a desktop" is what the PHONE taps
             (type the desktop's code). These two buttons and their overlays
             are the only visible pairing controls (2026-11-21). -->
        <button id="pairPhoneBtn" title="On the DESKTOP: show a QR + code so your phone becomes the microphone — dictated text lands on this computer's clipboard">📱 Pair a phone</button>
        <button id="pairDesktopBtn" title="On the PHONE: enter the code the desktop shows — what you dictate here lands on that desktop's clipboard">🖥 Pair to a desktop</button>
        <!-- Live indicator: lights up when the paired phone starts dictating, so
             the desktop user knows audio is being captured before the text lands.
             Hidden until a phone_recording ping arrives (relayed, not buffered). -->
        <span id="phoneRecBadge" style="display:none; align-items: center; gap: 6px; font-size: 13px; font-weight: 600;"></span>
        <!-- Undelivered-notes chip: visible only while the phone-side delivery
             queue holds something (compactness contract) — tap retries now. -->
        <span id="queueChip" style="display:none" role="button"></span>
      </div>
    </section>

    <section class="card" id="settingsCard">
      <details class="help" id="authSection">
        <summary id="authSummary">Access</summary>
        <div class="body">
          <div id="passphraseRow" style="display:none">
            <label for="passphrase">Passphrase</label>
            <input id="passphrase" type="password" placeholder="passphrase" autocomplete="off" />
          </div>

          <label for="apiKey" id="apiKeyLabel">ElevenLabs API key</label>
          <input id="apiKey" type="password" placeholder="Paste your ElevenLabs API key" autocomplete="off" />

          <!-- Legacy realtime key: hidden, kept so saved settings/clear paths
               still resolve (the product is batch-only). -->
          <label for="sonioxKey" id="sonioxKeyLabel" style="display:none">Legacy realtime key (unused — the product is batch-only)</label>
          <input id="sonioxKey" type="password" placeholder="unused" autocomplete="off" style="display:none" />

          <label class="checkbox">
            <input type="checkbox" id="saveApiKey" />
            <span>Remember on this browser</span>
          </label>

          <div class="row" style="margin-top: 10px;">
            <button id="forgetKeyBtn">Forget key</button>
          </div>
        </div>
      </details>

      <!-- Options: the five choices a clinician actually makes (2026-11-21).
           Machine-level tuning lives in Advanced, measurement in Diagnostics. -->
      <details class="help" id="optionsSection">
        <summary>Options</summary>
        <div class="body">
          <label class="checkbox">
            <input type="checkbox" id="appendMode" />
            <span>Add each dictation to the newest note<small class="hint">Off: every dictation is a new note. “➕ Add to this” on a note adds just once.</small></span>
          </label>

          <label class="checkbox">
            <input type="checkbox" id="startBeep" checked />
            <span>Start and done beeps<small class="hint">Failure alarms always sound.</small></span>
          </label>

          <label class="checkbox">
            <input type="checkbox" id="diarize" checked />
            <span>Filter out other speakers<small class="hint">Keeps the voice loudest at your mic and warns when it removes much. Whatever it removes stays in History.</small></span>
          </label>

          <label for="hotkeyBtn">Push-to-talk key</label>
          <div class="row">
            <button id="hotkeyBtn" title="Click, then press the key combo you want">Ctrl + Space</button>
            <button id="hotkeyResetBtn" title="Reset to Ctrl + Space">Reset</button>
          </div>
          <div class="hint">Tap to start and stop, hold to talk. F13/F14 from AutoHotkey always work.</div>

          <label for="sttPrimary">Transcription service</label>
          <select id="sttPrimary">
            <option value="elevenlabs" selected>ElevenLabs Scribe v2 Medical</option>
            <option value="scribe_v3">ElevenLabs Scribe v3</option>
            <option value="soniox">Soniox (stt-async-v6)</option>
            <option value="openai">OpenAI gpt-transcribe</option>
            <option value="mistral">Mistral Voxtral Small Transcribe 3</option>
          </select>
          <div class="hint">Switch here if ElevenLabs is having problems.</div>
        </div>
      </details>

      <details class="help" id="keytermsSection">
        <summary>Vocabulary</summary>
        <div class="body">
          <div id="presetRow"></div>

          <textarea id="keyterms" placeholder="One term per line. Examples:
tachycardia
ascites
right lower quadrant"></textarea>

          <div class="hint" id="keytermHint">
            Scribe v2 biases toward these terms. One per line.
            <strong>Keyterms add ~20 % to cost.</strong>
          </div>
        </div>
      </details>

      <details class="help" id="advanced">
        <summary>Advanced</summary>
        <div class="body">
          <label for="micGain">Mic boost <span class="sliderval" id="micGainVal"></span></label>
          <input id="micGain" type="range" min="1" max="20" step="0.5" value="1" />
          <div class="hint">Raise it if a MIC FAIL shows peak:0.000… while you are talking. A dead mic still reads zero.</div>

          <label class="checkbox">
            <input type="checkbox" id="noiseSuppress" checked />
            <span>Browser noise suppression<small class="hint">Try it off with a close, quiet mic.</small></span>
          </label>

          <label class="checkbox">
            <input type="checkbox" id="echoCancel" checked />
            <span>Echo cancellation<small class="hint">Turn off if an iPhone records silence after a call, Siri or the lock screen.</small></span>
          </label>

          <label for="sttBackup">Backup when the service is slow or failing</label>
          <select id="sttBackup">
            <option value="mistral" selected>Mistral Voxtral</option>
            <option value="soniox">Soniox</option>
            <option value="openai">OpenAI gpt-transcribe</option>
            <option value="elevenlabs">ElevenLabs Scribe v2 Medical</option>
            <option value="scribe_v3">ElevenLabs Scribe v3</option>
            <option value="none">None</option>
          </select>
          <div class="hint" id="sttHint"></div>

          <label for="windowTint">Recording colour for a small window</label>
          <select id="windowTint">
            <option value="full" selected>Colour the whole window</option>
            <option value="border">Edge frame only</option>
            <option value="off">Off</option>
          </select>

          <label for="bigButtonMode">Phone layout</label>
          <select id="bigButtonMode">
            <option value="joined" selected>Automatic — when this device is paired to a desktop</option>
            <option value="always">Always — this is the phone I dictate on</option>
            <option value="never">Never — keep the full page even when paired</option>
          </select>
        </div>
      </details>

      <details class="help" id="diagnosticsSection">
        <summary>Diagnostics</summary>
        <div class="body">
          <label class="checkbox">
            <input type="checkbox" id="saveTakes" checked />
            <span>Save my dictations to the cloud for analysis<small class="hint">On by default. The recording and the service's raw text, kept on the server (access code only).</small></span>
          </label>
          <div class="hint"><a href="/review" target="_blank" rel="noopener">Proofread the saved takes</a> &mdash; confirm or fix each one's text, for a dataset.</div>
          <label class="checkbox">
            <input type="checkbox" id="streamUpload" />
            <span>Upload while you dictate<small class="hint">Off by default. Chrome and Edge only; a streamed take that hangs is not sent again.</small></span>
          </label>

          <label>Last take timing</label>
          <div id="timingReadout">No takes recorded yet.</div>
          <div class="row" style="margin-top: 8px;">
            <button id="copyTimingBtn" title="Copy the recent per-take timing log as TSV (paste into a spreadsheet)">Copy timing log</button>
            <button id="clearTimingBtn" title="Clear the stored timing log for this device">Clear timing log</button>
          </div>

          <label>Notes on this device</label>
          <div class="row">
            <button id="clearBtn" title="Delete every note on this device (asks first)">Delete all notes</button>
          </div>

          <label>Reports</label>
          <div class="row">
            <button id="reportProblemBtn" title="Report a problem that is not about one note">Report a problem</button>
            <button id="showReportsBtn" title="Reports from every device, newest first">Show sent reports</button>
          </div>
          <div id="reportsList" style="display:none"></div>

          <label>Last recording</label>
          <audio id="audioPreview" controls></audio>
          <div class="row" style="margin-top: 8px;">
            <button id="downloadAudioBtn">Download audio</button>
            <button id="downloadBtn">Download transcripts .txt</button>
          </div>
        </div>
      </details>

      <!-- Phone-link internals. Hidden since 2026-11-21: the two Pair buttons
           on the main card and their overlays are the visible way to start,
           join, end and leave a session (they duplicated this block). The
           elements stay because the session code drives them (the big-button
           Leave clicks phoneLeaveBtn) and the harness exercises them. -->
      <div id="phoneLinkInternals" hidden>
        <button id="phoneStartBtn">Start phone session</button>
        <span id="phoneCodeBadge" style="display:none;"></span>
        <button id="phoneStopBtn" style="display:none;">End session</button>
        <div id="phoneCodeHint" style="display:none;"></div>
        <div id="phoneQr" style="display:none;"></div>
        <input id="phoneJoinInput" type="text" maxlength="6" />
        <button id="phoneJoinBtn">Join</button>
        <span id="phoneJoinBadge" style="display:none;">Joined</span>
        <button id="phoneLeaveBtn" style="display:none;">Leave</button>
      </div>
    </section>
  </div>

  <div id="stateEdge" aria-hidden="true"></div>

  <!-- Phone notes layout (the "big-button" surface): hidden unless
       body.bigbtn (see CSS). A fixed overlay — the normal page above stays
       untouched for desktops. The phone's dictations are a notes list; the
       record control floats at the bottom so earlier notes stay in view. -->
  <div id="bigUi" data-screen="idle">
    <div id="bigTopRow">
      <span id="bigJoinedBadge"></span>
      <span id="bigMicPill" style="display:none"></span>
      <span id="bigDesktopPill" style="display:none"></span>
      <button id="bigTipsBtn" title="Tips for keeping other people's voices out of your notes">Mic tips</button>
      <!-- Solo phone (override "always", not joined): the way to a desktop
           must be on THIS surface — the overlay covers the card. -->
      <button id="bigPairBtn" title="Enter the code the desktop shows — what you dictate here lands on that desktop's clipboard" style="display:none">🖥 Pair to a desktop</button>
      <button id="bigLeaveBtn" title="Stop sending to the desktop — notes stay on this phone; anything undelivered is kept and sends when you pair again with the same code">Leave desktop</button>
      <button id="bigSettingsBtn" title="Credentials, keyterms, mic tuning and all other settings">Settings</button>
    </div>
    <div id="bigHead">
      <div id="bigStateRow"><span id="bigState">READY</span><span id="bigRecInfo"></span></div>
      <div id="bigStatus"></div>
    </div>
    <!-- Paired only: what each take does. -->
    <div id="bigModeRow" style="display:none">
      <span>Each take:</span>
      <button id="bigModeSendBtn" title="Each dictation goes straight to the desktop clipboard — the phone as a microphone">📤 Send to desktop</button>
      <button id="bigModeKeepBtn" title="Each dictation stays here as a note until you send it — review, add to or combine notes first">📥 Keep on phone</button>
    </div>
    <div id="bigQueueChip" style="display:none" role="button"></div>
    <div id="bigRecoverChip" style="display:none" role="button"></div>
    <!-- Selection bar: "N selected" (send/copy them as ONE note) or, with
         nothing selected, "N not sent" (tap to select them). -->
    <div id="bigSelBar" style="display:none">
      <span id="bigSelInfo"></span>
      <button id="bigSelPickBtn" title="Select every note that has not been sent">Select them</button>
      <button id="bigSelSendBtn" class="primary" title="Send the selected notes to the desktop as ONE note, oldest first">📤 Send as one note</button>
      <button id="bigSelCopyBtn" title="Copy the selected notes as ONE note, oldest first">Copy as one</button>
      <button id="bigSelClearBtn" title="Clear the selection">✕</button>
    </div>
    <div id="bigNotes"></div>
    <!-- Shown while the next take will ADD to an existing note. -->
    <div id="bigTargetBar" style="display:none">
      <span id="bigTargetText"></span>
      <button id="bigTargetCancelBtn" title="Start a new note instead">Cancel</button>
    </div>
    <button id="bigBtn" data-mode="record" aria-label="Record: tap to start and stop, or hold while you talk" title="Record: tap to start and stop, or hold while you talk"></button>
  </div>
  <button id="bigReturnBtn">&#8592; Back to notes</button>

  <!-- Phone-pairing overlay: the desktop's front-and-center QR. Shown on demand
       from the compact "Pair a phone" button; auto-closes when a phone joins
       (the phone_join handshake) or on the first delivery. -->
  <div id="pairOverlay">
    <div id="pairCard">
      <div id="pairTitle">Scan to pair your phone</div>
      <div id="pairQr"></div>
      <div id="pairCode"></div>
      <div id="pairInstr">Point your phone camera at the code — or open this page on your phone and type the code under <b>🖥 Pair to a desktop</b>. Your phone becomes the microphone; dictated text lands on THIS computer's clipboard.<br><span style="opacity:0.8">Reading this on the phone? Close this and tap 🖥 Pair to a desktop instead.</span></div>
      <div id="pairStatus"></div>
      <div class="row" style="justify-content: center; margin-top: 16px;">
        <!-- "Hide" only hides the code; the session keeps listening (the old
             "Done" read as if pairing were finished, or ended). -->
        <button id="pairDoneBtn" class="primary" title="Hide this card — the session keeps listening for the phone">Hide (keep waiting)</button>
        <button id="pairEndBtn" title="Stop listening for a phone and forget the code">End session</button>
      </div>
    </div>
  </div>

  <!-- "Pair to a desktop" overlay: the PHONE side of pairing. Opened from the
       primary card's "Pair to a desktop" button and from the big-button top
       row (a solo phone). Joins through the SAME joinDesktopSession() path as
       the Options "Join desktop" row — no parallel session logic. -->
  <div id="joinOverlay">
    <div id="joinCard">
      <div id="joinTitle">Pair this device to a desktop</div>
      <div id="joinInstr">On the <b>desktop</b>, click <b>📱 Pair a phone</b> — it shows a 6‑character code and a QR. Scan the QR with this phone's camera, or type the code here. Everything you dictate on this device then lands on that desktop's clipboard.</div>
      <div class="row" style="justify-content: center; margin-top: 14px; gap: 8px; flex-wrap: wrap;">
        <input id="joinCodeInput" type="text" maxlength="6" placeholder="ABC123" autocomplete="off" autocapitalize="characters" spellcheck="false" inputmode="text" />
        <button id="joinGoBtn" class="primary">Join</button>
      </div>
      <div id="joinStatus"></div>
      <div class="row" style="justify-content: center; margin-top: 12px;">
        <button id="joinLeaveBtn" style="display:none;">Leave this desktop</button>
        <button id="joinCloseBtn">Close</button>
      </div>
    </div>
  </div>

  <!-- Report a mistake (2026-11-21): a missed word or any other problem,
       sent to the cloud log (D1 via /api/report) so reports from every device
       are in one place. Not hidden under body.bigbtn (phone notes open it). -->
  <div id="reportOverlay" role="dialog" aria-modal="true" aria-labelledby="reportTitle">
    <div id="reportCard">
      <div id="reportTitle">Report a mistake</div>
      <div id="reportNote"></div>
      <label for="reportExpected">The word it missed or got wrong <span class="hint">(optional)</span></label>
      <input id="reportExpected" type="text" maxlength="60" autocomplete="off" spellcheck="false" placeholder="e.g. metoprolol" />
      <label class="checkbox" id="reportVocabRow">
        <input type="checkbox" id="reportAddVocab" checked />
        <span>Add it to my vocabulary<small class="hint">So the next take gets it right. Vocabulary adds about 20% to the transcription cost.</small></span>
      </label>
      <label for="reportDetails">What went wrong?</label>
      <textarea id="reportDetails" placeholder="e.g. I said “metoprolol”, it wrote “metro pole”."></textarea>
      <div class="hint" id="reportPrivacy">The report and the note's text go to the app's cloud log for review, kept 90 days.</div>
      <div id="reportStatus"></div>
      <div class="row report-actions">
        <button id="reportSendBtn" class="primary">Send report</button>
        <button id="reportCancelBtn">Cancel</button>
      </div>
    </div>
  </div>

  <!-- Mic tips: a one-time onboarding nudge for keeping other people's voices
       out of the notes. Auto-shows once on the phone (big-button) surface;
       reopenable from the top row / Options. -->
  <div id="micTips" role="dialog" aria-modal="true" aria-labelledby="micTipsTitle">
    <div id="micTipsCard">
      <button id="micTipsCloseBtn" aria-label="Close" title="Close">✕</button>
      <div id="micTipsTitle">Keep other voices out</div>
      <ul>
        <li><span class="mt-key">Hold the phone close to your mouth.</span> It's the biggest fix.</li>
        <li id="micTipsIos">On iPhone, turn on <span class="mt-key">Voice Isolation</span>: start a recording, open Control Center, tap Mic Mode.</li>
        <li id="micTipsAndroid" style="display:none">On Android, turn on your phone's voice focus or noise reduction if it has one.</li>
        <li>The app also drops quieter voices on its own (Options → Filter out other speakers).</li>
      </ul>
      <div class="row" style="justify-content: center; margin-top: 16px;">
        <button id="micTipsDoneBtn" class="primary">Got it</button>
      </div>
    </div>
  </div>
</main>

<script>
(() => {
  const SHARED_MODE      = (__SHARED_MODE__);
  // Which transcription services this server has a key for (injected at serve
  // time; ElevenLabs is always there). Booleans only.
  const STT_AVAILABLE    = (__STT_AVAILABLE__);
  const STT_NAMES        = { elevenlabs: "ElevenLabs", scribe_v3: "Scribe v3", soniox: "Soniox", openai: "OpenAI", mistral: "Mistral" };
  const STT_LONG_NAMES   = { elevenlabs: "ElevenLabs Scribe v2 Medical", scribe_v3: "ElevenLabs Scribe v3", soniox: "Soniox (stt-async-v6)", openai: "OpenAI gpt-transcribe", mistral: "Mistral Voxtral Small Transcribe 3" };
  // Deployer-curated keyterm lists (pre-sanitized), injected at serve time.
  const KEYTERM_PRESETS  = (__KEYTERM_PRESETS__);

  const apiKeyEl         = document.getElementById("apiKey");
  const apiKeyLabelEl    = document.getElementById("apiKeyLabel");
  const sonioxKeyEl     = document.getElementById("sonioxKey");
  const sonioxKeyLabelEl = document.getElementById("sonioxKeyLabel");
  const passphraseEl     = document.getElementById("passphrase");
  const passphraseRow    = document.getElementById("passphraseRow");
  const saveApiKeyEl     = document.getElementById("saveApiKey");
  const forgetKeyBtn     = document.getElementById("forgetKeyBtn");

  const recordBtn        = document.getElementById("recordBtn");
  const clearBtn         = document.getElementById("clearBtn");
  const queueChipEl      = document.getElementById("queueChip");
  const bigQueueChipEl   = document.getElementById("bigQueueChip");
  const bigRecoverChipEl = document.getElementById("bigRecoverChip");
  const downloadBtn      = document.getElementById("downloadBtn");
  const downloadAudioBtn = document.getElementById("downloadAudioBtn");
  const deskNotesEl      = document.getElementById("deskNotes");

  const statusEl         = document.getElementById("status");
  const audioPreviewEl   = document.getElementById("audioPreview");

  const keytermsEl       = document.getElementById("keyterms");
  const keytermHintEl    = document.getElementById("keytermHint");
  const appendModeEl     = document.getElementById("appendMode");
  const noiseSuppressEl  = document.getElementById("noiseSuppress");
  const streamUploadEl   = document.getElementById("streamUpload");
  const saveTakesEl      = document.getElementById("saveTakes");
  const echoCancelEl     = document.getElementById("echoCancel");
  const diarizeEl        = document.getElementById("diarize");
  const filterPillEl     = document.getElementById("filterPill");
  const startBeepEl      = document.getElementById("startBeep");

  const micGainEl        = document.getElementById("micGain");
  const micGainValEl     = document.getElementById("micGainVal");
  const windowTintEl       = document.getElementById("windowTint");
  const sttPrimaryEl       = document.getElementById("sttPrimary");
  const sttBackupEl        = document.getElementById("sttBackup");
  const sttHintEl          = document.getElementById("sttHint");
  const timingReadoutEl    = document.getElementById("timingReadout");
  const copyTimingBtn      = document.getElementById("copyTimingBtn");
  const clearTimingBtn     = document.getElementById("clearTimingBtn");
  const faviconEl          = document.getElementById("faviconLink");
  const themeColorEl       = document.getElementById("themeColorMeta");
  const BASE_TITLE         = (typeof document !== "undefined" && document.title) ? document.title : "Dictation";

  const recFeedbackEl    = document.getElementById("recFeedback");
  const waveCanvasEl     = document.getElementById("waveCanvas");
  const recTimerEl       = document.getElementById("recTimer");
  const recStateEl       = document.getElementById("recState");

  const appendChipEl     = document.getElementById("appendChip");
  const micPillEl        = document.getElementById("micPill");
  const advancedEl       = document.getElementById("advanced");
  const authSectionEl    = document.getElementById("authSection");
  const authSummaryEl    = document.getElementById("authSummary");
  const optionsSectionEl = document.getElementById("optionsSection");
  const keytermsSectionEl = document.getElementById("keytermsSection");
  const presetRowEl       = document.getElementById("presetRow");
  const hotkeyBtn        = document.getElementById("hotkeyBtn");
  const hotkeyResetBtn   = document.getElementById("hotkeyResetBtn");

  // Phone mic session elements
  const phoneStartBtnEl  = document.getElementById("phoneStartBtn");
  const phoneStopBtnEl   = document.getElementById("phoneStopBtn");
  const phoneCodeBadgeEl = document.getElementById("phoneCodeBadge");
  const phoneCodeHintEl  = document.getElementById("phoneCodeHint");
  const phoneQrEl        = document.getElementById("phoneQr");
  const phoneJoinInputEl = document.getElementById("phoneJoinInput");
  const phoneJoinBtnEl   = document.getElementById("phoneJoinBtn");
  const phoneJoinBadgeEl = document.getElementById("phoneJoinBadge");
  const phoneLeaveBtnEl  = document.getElementById("phoneLeaveBtn");
  const phoneRecBadgeEl  = document.getElementById("phoneRecBadge");

  // Front-and-center phone-pairing overlay elements
  const pairPhoneBtnEl   = document.getElementById("pairPhoneBtn");
  const pairOverlayEl    = document.getElementById("pairOverlay");
  const pairQrEl         = document.getElementById("pairQr");
  const pairCodeEl       = document.getElementById("pairCode");
  const pairStatusEl     = document.getElementById("pairStatus");
  const pairDoneBtnEl    = document.getElementById("pairDoneBtn");
  const pairEndBtnEl     = document.getElementById("pairEndBtn");
  // "Pair to a desktop" (phone side) overlay elements
  const pairDesktopBtnEl = document.getElementById("pairDesktopBtn");
  const bigPairBtnEl     = document.getElementById("bigPairBtn");
  const joinOverlayEl    = document.getElementById("joinOverlay");
  const joinCodeInputEl  = document.getElementById("joinCodeInput");
  const joinGoBtnEl      = document.getElementById("joinGoBtn");
  const joinStatusEl     = document.getElementById("joinStatus");
  const joinLeaveBtnEl   = document.getElementById("joinLeaveBtn");
  const joinCloseBtnEl   = document.getElementById("joinCloseBtn");
  // Report a mistake (cloud log)
  const reportOverlayEl   = document.getElementById("reportOverlay");
  const reportTitleEl     = document.getElementById("reportTitle");
  const reportNoteEl      = document.getElementById("reportNote");
  const reportExpectedEl  = document.getElementById("reportExpected");
  const reportAddVocabEl  = document.getElementById("reportAddVocab");
  const reportVocabRowEl  = document.getElementById("reportVocabRow");
  const reportDetailsEl   = document.getElementById("reportDetails");
  const reportStatusEl    = document.getElementById("reportStatus");
  const reportSendBtnEl   = document.getElementById("reportSendBtn");
  const reportCancelBtnEl = document.getElementById("reportCancelBtn");
  const reportProblemBtnEl = document.getElementById("reportProblemBtn");
  const showReportsBtnEl  = document.getElementById("showReportsBtn");
  const reportsListEl     = document.getElementById("reportsList");

  // Mic-tips onboarding (keep other voices out)
  const micTipsEl        = document.getElementById("micTips");
  const micTipsIosEl     = document.getElementById("micTipsIos");
  const micTipsAndroidEl = document.getElementById("micTipsAndroid");
  const micTipsDoneBtnEl = document.getElementById("micTipsDoneBtn");
  const micTipsCloseBtnEl = document.getElementById("micTipsCloseBtn");
  const bigTipsBtnEl     = document.getElementById("bigTipsBtn");

  // Big-button dictation layout elements
  const bigUiEl          = document.getElementById("bigUi");
  const bigBtnEl         = document.getElementById("bigBtn");
  const bigStateEl       = document.getElementById("bigState");
  const bigStatusEl      = document.getElementById("bigStatus");
  const bigJoinedBadgeEl = document.getElementById("bigJoinedBadge");
  const bigMicPillEl     = document.getElementById("bigMicPill");
  const bigDesktopPillEl = document.getElementById("bigDesktopPill");
  const bigLeaveBtnEl    = document.getElementById("bigLeaveBtn");
  const bigSettingsBtnEl = document.getElementById("bigSettingsBtn");
  const bigReturnBtnEl   = document.getElementById("bigReturnBtn");
  const bigRecInfoEl     = document.getElementById("bigRecInfo");
  const bigModeRowEl     = document.getElementById("bigModeRow");
  const bigModeSendBtnEl = document.getElementById("bigModeSendBtn");
  const bigModeKeepBtnEl = document.getElementById("bigModeKeepBtn");
  const bigSelBarEl      = document.getElementById("bigSelBar");
  const bigSelInfoEl     = document.getElementById("bigSelInfo");
  const bigSelPickBtnEl  = document.getElementById("bigSelPickBtn");
  const bigSelSendBtnEl  = document.getElementById("bigSelSendBtn");
  const bigSelCopyBtnEl  = document.getElementById("bigSelCopyBtn");
  const bigSelClearBtnEl = document.getElementById("bigSelClearBtn");
  const bigNotesEl       = document.getElementById("bigNotes");
  const bigTargetBarEl   = document.getElementById("bigTargetBar");
  const bigTargetTextEl  = document.getElementById("bigTargetText");
  const bigTargetCancelBtnEl = document.getElementById("bigTargetCancelBtn");
  const bigButtonModeEl  = document.getElementById("bigButtonMode");

  // Crash-recovery (dictation journal) banner
  const journalRecoverEl    = document.getElementById("journalRecover");
  const journalRecoverMsgEl = document.getElementById("journalRecoverMsg");
  const journalRecoverBtn   = document.getElementById("journalRecoverBtn");
  const journalDiscardBtn   = document.getElementById("journalDiscardBtn");

  let mediaRecorder = null;
  let chunks = [];
  let recording = false;
  let stopping = false;
  let stopRequested = false;
  let latestText = "";
  let lastAudioBlob = null;
  let lastAudioUrl = null;

  let finalizedSegments = [];
  let currentPartial = "";
  let archivedText = ""; // retired with the "Last dictation" slot (2026-11-22); kept so stale reads stay harmless
  // The createdAt of the history entry the slot mirrors, so a slot edit persists
  // back to THAT row by id — never by text (identical-text rows would collide and
  // the wrong stored dictation could be overwritten). null = no stable link
  // (e.g. the box was hand-edited before filing), in which case a slot edit is
  // slot-only and never touches history.
  let archivedCreatedAt = null;
  // Diagnostic: ?debug=1 logs phone-link listener frames to the console AND an
  // on-screen overlay (foolproof when DevTools is filtered or unavailable). Off
  // by default; purely additive.
  var RT_DEBUG = (window.location.search.indexOf("debug=1") >= 0);
  // [PERF] ?perf=1 also console.logs each take's stage breakdown; the ring is
  // written either way, so a shift can be reviewed after the fact.
  var PERF_DEBUG = (window.location.search.indexOf("perf=1") >= 0);
  let takeTimings = null; // stage stamps for the take in flight (see resetTakeTimings)
  function rtDebugLog(line) {
    if (!RT_DEBUG) return;
    try { console.log(line); } catch (e) {}
    try {
      var box = document.getElementById("rtdbg");
      if (!box) {
        box = document.createElement("pre");
        box.id = "rtdbg";
        box.style.cssText = "position:fixed;left:0;right:0;bottom:0;max-height:42vh;overflow:auto;margin:0;padding:6px;background:rgba(0,0,0,0.88);color:#3f6;font:11px/1.35 monospace;z-index:2147483647;white-space:pre-wrap;border-top:2px solid #3f6";
        (document.body || document.documentElement).appendChild(box);
      }
      box.textContent += line + "\\n";
      var dbgLines = box.textContent.split("\\n");
      if (dbgLines.length > 160) box.textContent = dbgLines.slice(dbgLines.length - 160).join("\\n");
      box.scrollTop = box.scrollHeight;
    } catch (e) {}
  }

  // Per-session flow state
  let sessionSeq = 0;          // bumps each recording; stale callbacks bail out
  let sessionFinalized = true;
  let userStopped = false;     // distinguishes clean PTT-release from unexpected disconnect
  let stopPhase = null;        // null while batch-only
  let pendingStart = false;    // F13 pressed while previous session was finalizing
  let pendingStartTimer = null; // armed deferred start from maybePendingStart; cancellable until it fires
  let lastWsError = "";
  let recStartedAt = 0;
  let recEndedAt = 0;        // stamped at finalize entry; recEndedAt - recStartedAt = take length
  let speechDetected = false;
  let maxRmsSeen = 0;
  let lastProbeRms = -1; // most recent corpse-probe reading (-1 = the probe has not run)
  // Coverage bookkeeping (30 ms gate-loop granularity). The truncation guard
  // baselines on the LAST gate-open moment — never wall-clock hold time — so a
  // clinician who keeps the button pressed after finishing a sentence is not
  // told the transcript is incomplete. deadBandMs is diagnostics-only: a tail of
  // gate-closed-but-nonsilent audio is the signature of mic-level drift (the
  // gate silencing real speech), but warning on it would false-positive on
  // ordinary ambient noise floors.
  let gateOpenMs = 0;        // ms the gate spent open this take
  let lastGateOpenAtMs = 0;  // wall-clock ms when the gate was last open
  let deadBandMs = 0;        // ms gate-closed with RMS in [FLATLINE_RMS, gateOpen)
  // The speaker filter's loudness evidence: the pre-gate level each gate-loop
  // tick read during a diarized take, stamped in RECORDING time (ms from the
  // recorder's start, plus the look-ahead delay — the recorded audio runs that
  // far behind the analyser), so it lines up with the service's word timings.
  // null when the take is not diarized. Bound to its take: never reused.
  let takeLevels = null;     // { t0, offsetMs, t: [ms], v: [rms] }
  let micAlarmFired = false;
  let mutedSince = 0;
  let ctxNotRunningSince = 0; // ms the AudioContext has been non-"running" mid-dictation; debounces the interruption alarm so a transient iOS blip doesn't fail a healthy take
  let connectTimer = null;
  let tailTimer = null;
  let finalDeadlineTimer = null;
  let quietTimer = null;

  // Phone mic session state
  let phoneSessionCode  = "";   // desktop: generated code for the active session
  let phoneSessionWs    = null; // desktop: WebSocket listening for phone transcripts
  let phonePingTimer    = null; // desktop: heartbeat interval while a session is active
  let phoneLastPongAt   = 0;    // desktop: last time the room socket proved it is alive
  let phoneReconnectTimer = null; // desktop: pending reconnect attempt
  let phoneReconnectDelayMs = 0;  // desktop: current reconnect backoff
  let phoneFallbackTimer = null;  // desktop: grace timer before live-text fallback delivery
  let phonePollTimer    = null; // desktop: /latest poll-fallback interval (fires only while the WS is not OPEN)
  let statusPollTimer   = null; // phone: /status presence-poll interval (big-button surface only)
  let linkAuthDenied    = false; // last session-route response was a 401 — names the cause in the loud failure paths
  let linkAuthWarned    = false; // one-shot: the poll paths surface the 401 guidance once, not once per tick
  let lastDeliveryId    = "";   // desktop: most recent phone_delivery id (migrated into recentDeliveryIds)
  let recentDeliveryIds = [];   // desktop: ring of recent ids — dedupes BOTH room replays and retried/out-of-order re-POSTs
  let pendingCopyText   = "";   // desktop: delivery whose clipboard write failed; retried on focus
  let pendingCopyUntil  = 0;    // a held desktop take's copy expires before hotkey.ahk's wait can end (0 = no expiry)
  let pendingCopyMsg    = "";   // the status that replaces the red one once the held copy lands
  let joinedSessionCode = "";   // phone: code entered to join a desktop session
  let remoteCommitted   = "";   // desktop: accumulated committed text from phone
  let remoteHasDelivery = false; // desktop: phone_delivery received; suppress fallback
  let phoneJoined       = false; // desktop: a phone has joined this session (phone_join ping / first delivery) — drives the pairing overlay/button
  let phoneLinkConnected = true; // desktop: the listener socket is up (false while reconnecting) — drives the pair button's "Link down" cue
  let phoneLinkDropped  = false; // desktop: a "link dropped" alarm is showing — the reconnect must CLEAR it (a healed link left FAILED on screen)
  let phoneRecTimer     = null;  // desktop: safety auto-clear for the "phone is recording/transcribing" indicator (in case a stop/delivery ping is missed)
  let micTipsSeen       = false; // per-device: the "keep other voices out" onboarding nudge has been dismissed
  let micTipsAutoShown  = false; // session: the nudge has auto-shown once this load (re-show is guarded by micTipsSeen across loads)

  // Phone-side durable delivery queue (joined device): an undelivered relay is
  // persisted (pendingDeliveries) and retried — on link heal and at boot —
  // until a desktop listener acks it, so a phone that dies after transcribing
  // but before delivering still lands the text. See the queue functions below.
  let deliveryQueue       = [];   // [{id,text,ts}] awaiting a desktop listener ack
  let flushChain          = Promise.resolve(); // serializes flushes so re-POSTs never interleave (FIFO room ordering)
  let deliveryRetryTimer  = null; // scheduled re-flush while the queue is non-empty
  let deliveryRetryDelayMs = 0;   // current retry backoff

  // Big-button layout state. The screen indicator is DERIVED from the same
  // transitions that drive the status line and pills (recorded below) — the
  // layout adds no session machinery of its own.
  let lastStatusCls     = "";    // class of the most recent setStatus
  let lastMicPillState  = "off"; // most recent setMicPill state
  let lastLinkPillState = "idle"; // most recent setLinkPill state
  let bigBtnEngaged   = false;  // current button press started/queued a dictation
  let bigBtnDownAt    = 0;
  let bigBtnPointerId = null;   // owning pointer; other touches are ignored

  // Phone notes layout state (the notes themselves ARE the history entries —
  // the list adds no second store). Everything here is per-device and, apart
  // from phoneKeepMode, in-memory only.
  let phoneKeepMode       = false; // per-device: keep each paired take on the phone instead of sending it
  let noteTargetId        = null;  // createdAt of the note the NEXT take adds to (one-shot, like appendArmed)
  let sessionNoteTargetId = null;  // the target this take was started with (snapshot at startRecording)
  let sessionHold         = false; // this take stays on the phone (add-to-note / keep mode): never auto-relayed
  let selectedNoteIds     = [];    // notes checked for "send / copy as one" (createdAt ids)
  let phoneNotesExpanded  = false; // show every note, not just the newest PHONE_NOTES_PAGE
  let phoneNotesDirty     = false; // a re-render was deferred because a note is being edited
  let phoneNewestRendered = "";    // createdAt of the newest note last rendered (scroll to it when a new one lands)
  let pendingDeleteId     = null;  // two-tap delete: the note whose Delete was tapped once
  let pendingDeleteTimer  = null;
  let lastStatusHeadline  = "";    // optional headline for an ok status ("SAVED" when a note stayed on the phone)
  // A word the window title carries for the AutoHotkey bar, which can read
  // the dictation window's title without focus: "tap" (a too-short take ended
  // quietly), "retry" (a failed take will be transcribed by itself later),
  // "recovered" (it was). Set only through setStatus's fourth argument and
  // dropped by the next status, like the headline.
  let lastStatusMark      = "";
  let serverUnreachable   = false; // the last server check failed: the title says OFFLINE while a take runs
  let reachTimer          = null;  // the server checks while a take records
  let rescueTimer         = null;  // the background transcription of failed long takes
  let rescueBusy          = null;  // the saved recording being transcribed in the background right now
  let rescueDelay         = 15000; // its current back-off
  let autoReportQueue     = [];    // failed takes' automatic reports waiting to reach the cloud log
  let outcomeSeq          = 0;     // counts take outcomes: a rescue may replace only its OWN failure's status
  let pressStartedAt      = 0;     // when the press that started this take arrived (before the mic start)
  let pressEndedAt        = 0;     // when its release arrived (may be BEFORE the recorder started)
  let startInFlight       = false; // startRecording is still acquiring the mic: no recorder yet
  let rescueCancel        = null;  // stops the background rescue's upload when a live take starts
  let reachDownStreak     = 0;     // consecutive failed server checks while recording
  let autoReportTimer     = null;
  let streamUploadSetByHand = false; // upload-while-dictating was turned ON by hand (it is off by default)
  let lastQueuedSig       = "";    // which notes the delivery queue carries (re-render the tags when it changes)
  let recovering          = false; // a saved recording is being re-uploaded (recoverPendingDictation): no take may start, notes are locked
  let lastChromeBusy      = null;  // session busy state last mirrored into the notes (editable or not)

  // In-app push-to-talk hotkey (F13/F14 via AHK always work in addition)
  const DEFAULT_HOTKEY = { ctrl: true, alt: false, shift: false, meta: false, code: "Space" };
  let hotkey = Object.assign({}, DEFAULT_HOTKEY);
  let capturingHotkey = false;
  let hotkeyEngaged = false; // current press-cycle started/queued a dictation
  let hotkeyDownAt = 0;

  // Persistent audio nodes
  let stream = null;
  let audioCtx = null;
  let micGainNode = null;
  let hpFilter = null;
  let analyserNode = null;
  let destNode = null;
  let stopTailTimer = null; // deferred mediaRecorder.stop() while the tail drains
  let gateTimer = null;
  let gateBuf = null;
  let micEverGranted = false; // getUserMedia has succeeded this session (iOS has no Permissions API for the mic)
  // iOS leaves a track that died while the PWA was backgrounded looking alive
  // (readyState "live", muted false, no "ended" event), so audioGraphHealthy()
  // trusts a corpse and ensureAudio() reuses a dead graph on resume — the mic
  // looks engaged but records silence. A backgrounding sets this ON AN iPHONE OR
  // THE PHONE SURFACE (backgroundingMakesMicSuspect); ensureAudio then forces a
  // full rebuild (a fresh getUserMedia track is genuinely live).
  let audioSuspect = false;
  // [RELIABILITY] Mic-start bookkeeping (2026-11-24). micOpenCount counts fresh
  // getUserMedia streams assigned to the graph, so a take can tell whether its
  // press had to open the mic (the slow, word-losing case) or found it warm.
  let micOpenCount = 0;
  let takeMicOpenAtPress = 0;  // micOpenCount when this take's press arrived
  let takeStartLagMs = 0;      // press -> recorder start, this take
  let micPermState = "";       // the Permissions API's last word on the mic ("" = unknown)
  let micPermWatched = false;
  let recorderStopLost = false; // this take was finalized by the backstop, not the recorder's onstop
  // ensureAudio() took the healthy-reuse fast path (vs a fresh rebuild).
  // Bookkeeping only since the press-path probe went unconditional on the phone
  // surface (probeMicAlive covers reused AND fresh graphs — a fresh iOS stream
  // can itself be silent after an interruption).
  let audioReused = false;
  let wakeLock = null;        // screen wake lock: iOS auto-lock reclaims the mic (held per dictation, and across the phone's big-button surface — see wakeLockDesired)
  // "Speech is reaching the mic right now" — a READ-ONLY detector on the
  // analyser with hysteresis (SPEECH_OPEN_RMS / SPEECH_CLOSE_RMS + a hold).
  // Until 2026-11-21 this was the noise gate and it also muted the recording;
  // now nothing is cut, it only drives the "Hearing you" light, the coverage
  // guard's lastGateOpenAtMs baseline and the empty-take naming.
  let gateIsOpen = false;
  let gateLastOpen = 0;

  // iOS quiet-mic level seed bookkeeping (additive _v9, per-device — see
  // seedIosAudioDefaults). audioSeedVersion = the seed already applied (one-shot
  // per version); audioUserTuned = the user moved a mic-level slider, so the
  // seed must never overwrite a hand-tuned device.
  let audioSeedVersion = 0;
  let audioUserTuned   = false;
  let sttBackupSet     = false; // additive, per device: the backup was picked by hand (a default never overrides it)

  let historyVisible = false;
  let historyExpanded = false; // session-only: false = show the last HISTORY_PAGE, true = show all
  const HISTORY_PAGE = 10;     // newest-N shown by default so the list stays compact
  const PHONE_NOTES_PAGE = 20; // phone notes layout: newest-N notes rendered ("Show N more" reveals the rest)
  let appendArmed = false; // one-shot: clicking the transcript box arms "append the next dictation"

  // Engine: batch-only. sessionEngine is snapshotted at session start.
  const DEFAULT_ENGINE = "batch";
  let engine = DEFAULT_ENGINE;
  let sessionEngine = DEFAULT_ENGINE;
  let sessionBaseText = "";  // note text this session appends onto (batch splices into it)
  let finishing = false;     // a finalize is still uploading; serializes sessions
  let takeDeliveryStarted = false; // this take reached deliverFinalText (the finalize safety net reads it)
  let precomputedBatchKeyterms = null; // [LATENCY] batch keyterms JSON snapshotted at session start, off the stop-to-upload critical path

  const METER_MAX    = 0.12;  // full scale for the capture trace
  const HOLD_SECONDS = 0.9;   // speech detector hold before it reads "silence"
  // Speech-detection thresholds (read-only — they decide what the UI SAYS,
  // never what is recorded). The open level is the old iOS-seeded gate value,
  // low enough for a quiet iPhone, well above the close level.
  const SPEECH_OPEN_RMS  = 0.018;
  const SPEECH_CLOSE_RMS = 0.008;
  const HIGHPASS_HZ      = 85;    // fixed rumble filter on the recording (the slider was retired)
  const DICTATION_SENTINEL = "##DICTATION_FAILED##";

  const FLATLINE_RMS       = 0.0008; // below this for the whole session = mic is almost certainly dead
  // One-shot iOS quiet-mic level seed (see seedIosAudioDefaults): a MODEST
  // makeup gain so a quiet iPhone mic reads well above the flatline without
  // anyone opening Advanced. The cap stays well under the ~4x dead-mic-mask
  // boundary. (It also lowered the noise gate until the gate was removed.)
  const IOS_AUDIO_SEED_VERSION = 1;     // bump to re-push a corrected seed to un-tuned installs (additive, no _v9 bump)
  const IOS_SEED_MIC_GAIN      = 3;     // makeup gain x — deterministic + observable (gain:Nx in micDiag), unlike AGC
  // Press-path corpse-mic probe (phone surface): an analyser frame below this RMS
  // means no audio is flowing (a live mic always has a tiny floor; an iOS corpse
  // delivers exact zeros). EVERY big-button press probes — reused graphs exit on
  // frame 0 (the analyser continuously reflects the live mic), a FRESH graph gets
  // a short settle window for its first buffers (silence there isn't capturable
  // anyway, so the wait can never swallow speech); only a dead mic pays the full
  // bound, and a mic still dead after one forced rebuild fails LOUD before
  // capture. See probeMicAlive + the startRecording press path.
  const MIC_PROBE_DEAD_RMS  = 0.00001;
  const MIC_PROBE_SETTLE_MS = 400; // max wait for a first nonzero frame (fresh live graphs show one within ~1-3 frames)
  const MIC_PROBE_FRAME_MS  = 30;  // probe poll cadence — matches the gate loop
  // The RE-probe, after we have just forced a fresh getUserMedia, gets a larger
  // budget: a brand-new iOS stream taken moments after a resume can legitimately
  // need much longer than 400 ms to deliver its first non-silent buffer, and
  // failing at 400 ms turned working mics into "MIC NOT CAPTURING" refusals —
  // strictly worse than the corpse it guards against, since the clinician could
  // not dictate at all. A truly dead mic still fails loud, just ~a second later.
  const MIC_PROBE_REBUILD_SETTLE_MS = 1500;
  // Idle mic-health sampler (big-button surface): iOS can kill the retained mic
  // between takes with NO event while it keeps reporting "live". Sampling one
  // analyser frame every few seconds catches the corpse while idle — rebuild
  // then is free (nobody is speaking) and the next press lands on a live mic.
  const MIC_IDLE_PROBE_MS   = 4000; // sampling cadence while idle + visible
  const MIC_IDLE_DEAD_COUNT = 2;    // consecutive dead frames before rebuilding (one frame can race a teardown)
  // Cap the idle self-heal: rebuilding the audio graph over and over does not
  // revive a mic iOS is not giving back, and tearing the graph down every few
  // seconds actively makes the audio session worse. After this many consecutive
  // heals with no live frame, STOP and say so — the press path (a real user
  // gesture, which iOS treats far more favourably) becomes the way back.
  const MIC_IDLE_HEAL_MAX   = 3;
  // [ACCURACY] Capture tail: keep recording this long past the PTT release so
  // a fast let-go cannot truncate the last syllable. (Until 2026-11-21 a
  // 120 ms gate look-ahead added to it; with no gate there is nothing to look
  // ahead of.) 150 ms since 2026-12-14 (80 until 2026-12-06, then briefly
  // 250): the owner's saved takes showed short dictations whose last word
  // came back wrong or missing, about 1 in 15 with speech-level sound still
  // running into the end of the recording, and a let-go on the last syllable
  // is the common way to clip one. The owner chose 150 over 250 (each take
  // lands ~0.07 s later than with 80 ms, not ~0.17 s).
  const RELEASE_TAIL_MS = 150;
  const HOTKEY_TAP_MS      = 400;   // press shorter than this = tap (toggle); longer = hold (PTT)
  const CTX_INTERRUPT_GRACE_MS = 400; // an AudioContext must stay non-"running" THIS long mid-dictation before alarming — iOS fires spurious interrupted->running blips that drop no audio; only a sustained interruption (which freezes the analyser + loses speech) is real

  // Diarization keep-primary-speaker safety. The filter can DELETE real words, so
  // it must fail toward keeping the clinician's speech in (missing text in a chart
  // is the worst outcome). It only drops a speaker when ONE clearly dominates
  // (≥ MIN_SHARE of labeled words) — a roughly-even split (two real speakers, or
  // Scribe over-diarizing one continuous voice) keeps EVERYTHING. A removal above
  // WARN_SHARE is treated as degraded: warn beep + "verify" status + the
  // unfiltered transcript stashed in history for recovery.
  const DIARIZE_PRIMARY_MIN_SHARE = 0.6;  // dominant speaker must hold ≥60% of words to filter at all
  const DIARIZE_WARN_SHARE        = 0.15; // dropping ≥15% of words is degraded, not a clean "Done!"
  // Who is "you": the speaker whose words came in clearly LOUDEST at the mic
  // (the clinician is the one closest to it), read from the pre-gate level the
  // gate loop measures every 30 ms. Word count alone kept the wrong voice when
  // a few words of dictation sat beside a long nearby conversation — and with
  // the clinician's words under WARN_SHARE that was a clean "Done!". Loudness
  // decides only when it is clear; otherwise the word-count rule above decides
  // and ANY cut it makes is degraded (nothing confirmed the pick).
  const DIARIZE_LEVEL_CLEAR     = 2.0;  // kept speaker ≥ 2× (~6 dB) louder than every other speaker
  const DIARIZE_LEVEL_PAD_S     = 0.04; // widen each word's span by this when reading levels (alignment slack)
  const DIARIZE_LEVEL_MIN_COVER = 0.5;  // a speaker needs a level reading for at least half its words
  const LEVEL_TRACE_MAX         = 40000; // ~20 min of 30 ms samples; later words get no reading ⇒ word-count fallback

  const BATCH_UPLOAD_TIMEOUT_MS = 15000; // [LATENCY] pure batch: 15s deadline FLOOR fails fast on a hung request (was 30s); long takes extend it via batchUploadTimeoutMs
  // The transcription deadline scales with the take length: a flat 15 s starves
  // a multi-minute upload+transcription that is SUCCEEDING (a real failure mode
  // in the field), while a hung request still dies loudly — just later. Capped
  // so a black-holed POST can never stall a session past UPLOAD_DEADLINE_MAX_MS.
  const UPLOAD_TIMEOUT_REC_FRAC     = 0.25;  // extra deadline per recorded second
  const UPLOAD_TIMEOUT_EXTRA_MAX_MS = 60000; // cap on that extra
  // The deadline above budgets TRANSCRIPTION time, but on the phone link most of
  // the wall clock is the UPLOAD — pushing a multi-hundred-KB webm up a cellular
  // uplink. A take-length-only deadline therefore killed dictations that were
  // succeeding: the ElevenLabs request log showed ZERO failures and a 0.58 s
  // median, i.e. the service never even saw the aborted takes. So the deadline
  // also carries a byte-scaled upload allowance sized for a poor-but-working
  // uplink (~17 KB/s ≈ 133 kbps). A genuinely black-holed POST still dies
  // loudly — just later — and a timeout no longer costs the dictation at all
  // (armUploadRecovery keeps the audio), so erring long is the safe direction.
  const UPLOAD_MS_PER_KB         = 60;     // upload allowance per KB of audio
  const UPLOAD_BUDGET_MAX_MS     = 90000;  // cap on that byte-scaled part alone
  const UPLOAD_DEADLINE_MAX_MS   = 150000; // hard cap on the WHOLE deadline (hotkey.ahk CLIP_TIMEOUT must cover it)
  // While ElevenLabs itself is slow, a 15 s floor fails takes that WOULD have
  // come back: the field log of 2026-09-29 had 3-4 s takes waiting 3.3 s and
  // 16.8 s at ElevenLabs (normally 0.3-0.8 s) with our own network at 0.1-0.3 s,
  // and the next takes timed out. So when this device's timing ring shows a
  // recent take that timed out or waited long at ElevenLabs, the floor rises,
  // and stays up until that take is out of the last few / the last 30 minutes
  // (a slowdown comes in bursts; the longer wait costs nothing on a fast take).
  // Healthy, a hung request still fails in 15 s.
  const SLOW_SERVICE_FLOOR_MS   = 45000;   // the floor while ElevenLabs is being slow
  const SLOW_SERVICE_EL_MS      = 8000;    // an ElevenLabs wait this long counts as slow
  const SLOW_SERVICE_LOOKBACK   = 5;       // how many recent takes to look at
  const SLOW_SERVICE_WINDOW_MS  = 30 * 60 * 1000; // and only takes this recent
  // [RELIABILITY] A long take must never die on a dead connection (2026-11-22).
  // On a work remote desktop a long dictation never reached the server: not
  // the warm-up its start sends, not its upload. The app waited out the whole
  // deadline on a request that went nowhere, failed, and the saved recording
  // died with the remote desktop. Now: the app checks the server while a take
  // records (an early warning, said on the AutoHotkey bar too), sends the SAME
  // recording again when an upload is stuck but the server answers, and a long
  // take that still fails is transcribed into a note by itself once the server
  // is back (never onto the clipboard: by then the clinician may be in another
  // chart). The owner: "I cannot have long form dictations timing out."
  const REACH_FIRST_CHECK_MS  = 4000;   // first server check this far into a recording
  const REACH_RECHECK_MS      = 20000;  // ...then this often while it records (4 s while it fails)
  const REACH_DOWN_STREAK     = 2;      // checks failed in a row before the server counts as unreachable
                                        // (one slow answer on a busy link is not an outage)
  const REACH_TIMEOUT_MS      = 4000;   // a check with no answer by then = the server is unreachable
  const UPLOAD_PROBE_AFTER_MS = 6000;   // an upload still unanswered this long starts server checks
  const UPLOAD_PROBE_EVERY_MS = 4000;   // ...one at a time, this often
  const UPLOAD_PROBE_FAST_MS  = 1500;   // a check answered this fast proves the path is healthy NOW
  const UPLOAD_MAX_ATTEMPTS   = 3;      // the first upload + at most two more of the same recording
  // When a healthy path but no answer means the newest upload is stuck: base +
  // its bytes at ~83 KB/s + the service's own time on that much audio.
  const HEDGE_BASE_MS         = 12000;
  const HEDGE_MS_PER_KB       = 12;
  const HEDGE_MS_PER_AUDIO_S  = 60;
  const OFFLINE_GIVE_UP_MS    = 20000;  // every upload failed AND the server unreachable this long: fail now, not at the deadline
  // A take this short that produced no text is a click, not a dictation: it
  // ends quietly (the sentinel is still copied, so nothing stale can be
  // pasted). The owner: "If I just click the button, I don't need to see a
  // message that dictation failed after a half second click."
  const QUIET_TAP_MS          = 1000;
  // [RELIABILITY] (2026-11-24) A press whose microphone has not started after
  // this long ends LOUD (sentinel + fail beep), and the next press tries the
  // mic afresh. getUserMedia has no deadline of its own: a permission prompt
  // nobody sees (Chrome's one-time grant expired) or a hung redirected device
  // used to leave the start in flight forever — no outcome, and every later
  // press a no-op until a reload.
  const MIC_START_TIMEOUT_MS  = 5000;
  // A desktop take whose recorder started this long after the press is
  // delivered as degraded ("the first words may be missing — VERIFY"): the
  // AutoHotkey bar said RECORDING at the press, and speech before the recorder
  // starts is not in the recording. A warm mic starts in a few ms.
  const LATE_START_WARN_MS    = 700;
  // A press still waiting for the mic this long turns the record band amber
  // ("Mic starting — wait") until the recorder runs: the band is pinned to the
  // top of the window, and pressed-but-not-recording must never look idle.
  const BAND_STARTING_AFTER_MS = 150;
  // The recorder must report its stop within this long; past it the take is
  // finalized anyway from the chunks it already delivered (degraded: the
  // last second may be missing).
  const RECORDER_STOP_BACKSTOP_MS = 4000;
  // A failed take at least this long is transcribed into a note automatically
  // once the server answers; a shorter one is quicker to redictate than to
  // find later (and a late duplicate of a redictated note would confuse).
  const RESCUE_MIN_REC_MS     = 20000;
  const RESCUE_RETRY_MS       = 15000;  // first background try after the failure, then backing off...
  const RESCUE_RETRY_MAX_MS   = 120000; // ...to at most this
  const RESCUE_MAX_TRIES      = 40;     // past this the recording waits for a hand Retry
  // [LATENCY] Streamed upload (see openTakeStream): the audio goes up while the
  // clinician is still talking. Past the length cap the stream is given up and
  // the take uploads the ordinary way at release; after this many consecutive
  // stream failures streaming is switched off until the page reloads, so a
  // network that cannot stream costs at most that many slower takes.
  const STREAM_MAX_REC_MS        = 5 * 60 * 1000;
  const STREAM_FAIL_DISABLE      = 2;
  const STREAM_FRAME_OPTIONS     = 0x4f; // "O" — must match the Worker's frame types
  const STREAM_FRAME_AUDIO       = 0x41; // "A"
  const STREAM_FRAME_END         = 0x45; // "E"
  // NOTE: Cloudflare's edge may terminate a very long request before this cap is
  // reached, in which case the client sees a network error rather than its own
  // timeout. Both are classified retryable and both keep the recording, so the
  // cap being generous costs nothing — it only changes how long we wait before
  // failing loudly, never whether the dictation survives.

  // Transcript-coverage guard: a batch result whose last word ends well short of
  // the speech the gate observed (or whose decoded audio is far shorter than the
  // recording) is DEGRADED — warn + verify, never a clean "Done!". The slack
  // absorbs trailing-silence PTT habits and normal pauses; the fraction
  // dominates on long takes so proportionally small tails never false-warn.
  const COVERAGE_MIN_SLACK_S = 20;   // absolute slack floor (seconds)
  const COVERAGE_SLACK_FRAC  = 0.25; // fractional slack (of the recorded length)

  // Phone link (desktop listener <-> session room)
  const PHONE_PING_INTERVAL_MS  = 25000; // heartbeat cadence on the listener socket
  const PHONE_PONG_TIMEOUT_MS   = 90000; // no room traffic for this long = zombie socket; force a reconnect (sized for background-tab timer throttling, ~1 tick/min)
  const PHONE_RECONNECT_MAX_MS  = 15000; // reconnect backoff cap
  const PHONE_FALLBACK_GRACE_MS = 10000; // after phone_session_end, wait this long for the authoritative phone_delivery (hybrid refine worst case) before falling back to live text
  const RELAY_TIMEOUT_MS        = 10000; // phone->room delivery ack deadline; a hung relay must fail loudly, and the queued next session waits on the ack
  const POLL_LATEST_MS          = 10000; // desktop /latest poll-fallback cadence while the listener WS is not OPEN (hidden tabs are browser-throttled to ~1/min — still lands a note within a minute instead of never)
  const STATUS_POLL_MS          = 25000; // phone: desktop-presence /status poll cadence for the big-screen pill (a cue, never a gate)

  // Phone-side durable delivery queue: an undelivered relay (POST failed, or a
  // zero-listener ack means the desktop was down past the room's 2-min replay
  // buffer) is persisted and retried until a desktop listener acks it.
  const DELIVERY_QUEUE_RETRY_MS     = 5000;   // backoff floor for re-POSTing a queued delivery while the link is down
  const DELIVERY_QUEUE_RETRY_MAX_MS = 30000;  // retry backoff cap
  const DELIVERY_QUEUE_MAX          = 20;     // cap the queue (drop oldest, still in history) so it can never grow unbounded
  const DELIVERY_QUEUE_TTL_MS       = 30 * 60 * 1000; // drop a delivery too stale to safely auto-land on a chart hours later (still in history)
  const DELIVERY_DEDUPE_RING        = 12;     // desktop: remember this many recent ids so a retried/out-of-order re-POST can never re-copy stale text

  // Batch keyterm caps (the Worker re-enforces these server-side too)
  const BATCH_KEYTERM_MAX_CHARS    = 49;
  const BATCH_KEYTERM_MAX_TERMS    = 1000;
  // Over this many keyterms ElevenLabs bills every request as at least 20 s of
  // audio (on top of the 20 % keyterm surcharge): with takes of a few seconds,
  // several times the cost. The Vocabulary hint counts toward it and warns past it.
  const KEYTERM_BILLING_FLOOR      = 100;

  const STORE_KEY              = "scribe_v2_transcripts_v9";
  const SETTINGS_KEY           = "scribe_v2_settings_v9";
  const API_KEY_STORAGE_KEY    = "elevenlabs_api_key_browser_v9";
  const SONIOX_KEY_STORAGE_KEY = "soniox_api_key_browser_v9";
  const PASSPHRASE_STORAGE_KEY = "scribe_v2_passphrase_v9";
  // The pre-merge batch app stored the shared access code under this key;
  // read it as a fallback so those users keep their saved code.
  const LEGACY_ACCESS_CODE_KEY = "scribe_v2_access_code_v9";
  // Per-device capturable failure log: the micDiag() audio-graph state at each
  // silent-capture failure, so the affected device's root cause (HFP route /
  // sample-rate / voice-processing unit) can be pinned down instead of guessed
  // lever-by-lever. Additive, never wiped by a settings change. Bounded ring.
  const MICFAIL_LOG_KEY        = "scribe_v2_micfail_v9";
  const MICFAIL_LOG_MAX        = 10;
  // [PERF] Per-device release-to-clipboard timing ring. Its own key (same
  // precedent as the micfail ring): additive, never wiped by a settings change,
  // bounded. Every finalized take lands one entry so the latency budget can be
  // read off REAL shifts instead of estimated. Best-effort throughout — a
  // storage failure must never touch the delivery path.
  const TIMING_LOG_KEY         = "scribe_v2_timing_v9";
  const TIMING_LOG_MAX         = 50;

  /* ───── Audio cues ─────
     Beeps prefer the persistent (already running) AudioContext: a fresh
     AudioContext created while the tab is in the background often starts
     suspended and never sounds — exactly when you most need the cue. */
  // The desktop listener in a phone session never records, so audioCtx may not
  // exist when its cues must sound — beepCtx is warmed from the session-start
  // click (a user gesture) so those beeps stay audible in a background tab.
  let beepCtx = null;
  function warmBeepCtx() {
    try {
      if (!beepCtx) beepCtx = new (window.AudioContext || window.webkitAudioContext)();
      if (beepCtx.state !== "running") beepCtx.resume();
    } catch (e) {}
  }

  function beep(freq, ms, when) {
    try {
      const reuse = (audioCtx && audioCtx.state === "running") ? audioCtx
                  : (beepCtx && beepCtx.state === "running") ? beepCtx : null;
      const ctx = reuse || new (window.AudioContext || window.webkitAudioContext)();
      const osc = ctx.createOscillator();
      const gain = ctx.createGain();
      osc.frequency.value = freq;
      gain.gain.value = 0.06;
      osc.connect(gain);
      gain.connect(ctx.destination);
      const t0 = ctx.currentTime + (when || 0);
      osc.start(t0);
      osc.stop(t0 + ms / 1000);
      if (!reuse) setTimeout(() => ctx.close(), ((when || 0) + ms / 1000) * 1000 + 60);
    } catch (e) {}
  }

  // Haptics mirror the beep vocabulary where the device supports it. They
  // ride inside the beep functions so every call site gets both for free —
  // a vibration never replaces a sound, it accompanies it.
  function haptic(pattern) {
    try { if (navigator.vibrate) navigator.vibrate(pattern); } catch (e) {}
  }

  // Start/done cues respect the checkbox; failure sounds always play.
  function startBeep() { if (startBeepEl.checked) { beep(760, 130); haptic(30); } }
  function doneBeep()  { if (startBeepEl.checked) { beep(1046, 90, 0); beep(1568, 130, 0.10); haptic([40, 60, 40]); } }
  function failBeep()  { beep(300, 280); haptic([220, 90, 220]); }
  function micAlarmBeep() { beep(330, 170, 0); beep(280, 170, 0.22); beep(240, 260, 0.44); haptic([250, 100, 250, 100, 250]); }
  // Two-tone warn: degraded-but-usable outcomes (e.g. hybrid refine failed,
  // live text delivered instead). Always audible, like failBeep.
  function warnBeep()  { beep(520, 140, 0); beep(520, 140, 0.20); haptic([90, 90, 90]); }

  /* ───── Text processing ───── */
  // Scribe v3 ends nearly every take with a full stop (220 of the owner's 227
  // saved takes; Scribe v2 Medical 5), so a dictated diagnosis would paste into
  // Cerner as "Urinary tract infection." and an added take would break the
  // sentence it joins. Drop that ONE final period, so a v3 note pastes in the
  // shape v2 Medical's do. Never a "?" or "!", and never the period of an
  // abbreviation ("3:00 a.m.", "e.g."): there the last word holds another one.
  function trimFinalPeriod(text) {
    var t = String(text || "");
    var m = /\\.(\\s*)$/.exec(t);
    if (!m) return t;
    var body = t.slice(0, m.index);
    var lastWord = body.split(/\\s+/).pop() || "";
    if (lastWord.indexOf(".") >= 0) return t;
    return body + m[1];
  }

  function cleanTranscript(raw) {
    // Newline-strip, ellipsis-strip, and trailing-space were once toggles but
    // are now always on (the only sane defaults for paste-into-Cerner) — the
    // checkboxes were removed. Downstream paste workflows depend on this shape.
    let t = raw;
    // Scribe renders dictation pauses as ellipses; strip both forms.
    t = t.replace(/\\u2026/g, " ").replace(/\\.{3,}/g, " ");
    t = t.replace(/[\\r\\n]+/g, " ");
    t = t.replace(/ +/g, " ").trim();
    t = t.replace(/ ([,.;:!?])/g, "$1");
    if (t.length > 0) t += " ";
    return t;
  }

  // latestText is the working text of the take in flight (the note it adds
  // onto + the new words); the list shows the saved notes themselves.
  function updateLiveDisplay() {
    const combined = finalizedSegments.join(" ") + (currentPartial ? " " + currentPartial : "");
    latestText = cleanTranscript(combined);
    updatePhoneChrome();
  }

  // Notes lock while a take runs (the take may be about to rewrite one) and
  // unlock after: re-render the desktop list on every session edge.
  function refreshNoteLocks() { renderDeskNotes(); }

  // contenteditable accepts rich HTML on paste; force plain text so a pasted
  // snippet can't smuggle markup into a note that gets copied into a chart.
  function plainTextPaste(e) {
    e.preventDefault();
    let t = "";
    try { t = (e.clipboardData || window.clipboardData).getData("text/plain"); } catch (_) {}
    try { document.execCommand("insertText", false, t); }
    catch (_) {
      // Fallback for environments without execCommand: append at the end.
      const el = e.target;
      if (el && typeof el.textContent === "string") {
        el.textContent += t;
        el.dispatchEvent(new Event("input", { bubbles: true }));
      }
    }
  }

  let statusIsBootHint = true; // the HTML boot hint is still showing (no setStatus yet)
  let statusSeq = 0;           // bumped by every setStatus (a held note status checks it)
  // headline (optional): what the phone layout's headline says for an "ok"
  // status instead of DONE — "SAVED" when the note stayed on the phone, which
  // is a success but not a delivery. Tied to THIS status: any later setStatus
  // without one drops it.
  function setStatus(msg, cls, headline, mark) {
    statusIsBootHint = false;
    statusSeq++;
    statusEl.className = "status " + (cls || "");
    statusEl.textContent = msg;
    lastStatusCls = cls || "";
    lastStatusHeadline = headline || "";
    lastStatusMark = mark || "";
    updateBigScreen();
  }

  function setMicPill(state) {
    // state: "off" | "ready" | "rec" | "fail"
    lastMicPillState = state;
    if (state === "rec")        { micPillEl.textContent = "REC";       micPillEl.className = "pill rec"; }
    else if (state === "ready") { micPillEl.textContent = "mic ready"; micPillEl.className = "pill ok"; }
    else if (state === "fail")  { micPillEl.textContent = "MIC FAIL";  micPillEl.className = "pill fail"; }
    else                        { micPillEl.textContent = "mic off";   micPillEl.className = "pill"; }
    updateBigScreen();
  }

  // The upload leg's state. No pill shows it any more (2026-11-21: the status
  // line, the record band and the window wash already say uploading/failed),
  // but currentUiState() still reads it, so every path keeps setting it.
  // state: "idle" | "connecting" | "live" | "fail" | "uploading" | "refining"
  function setLinkPill(state) {
    lastLinkPillState = state;
    updateBigScreen();
  }

  // The chip beside "Notes" says where the next take goes when it is NOT a
  // new note: onto the note armed with "➕ Add to this", or onto the newest
  // note in append mode. (Desktop list; the phone has its own target bar.)
  function updateAppendChip() {
    updatePhoneChrome(); // the phone layout mirrors session state (1s interval keeps it honest)
    if (!appendChipEl) return;
    var busy = recording || stopping || finishing;
    var text = "";
    if (!busy && !bigButtonActive()) {
      var target = noteTargetId ? noteById(noteTargetId) : null;
      if (target) text = "next take adds to the " + noteClock(target) + " note";
      else if (appendModeEl.checked && !joinedSessionCode && appendTargetNote()) text = "next take adds to the newest note";
    }
    appendChipEl.style.display = text ? "" : "none";
    if (text) { appendChipEl.textContent = text; appendChipEl.className = "pill ok"; }
  }

  /* ───── Access section (API key / passphrase) ─────
     Collapses once credentials exist so the working UI stays compact;
     reopens whenever credentials are missing or forgotten. */
  function hasAuth() {
    if (apiKeyEl.value.trim()) return true;
    if (sonioxKeyEl && sonioxKeyEl.value.trim()) return true;
    return Boolean(SHARED_MODE && passphraseEl.value.trim());
  }

  function updateAuthUI() {
    if (!authSummaryEl) return;
    if (apiKeyEl.value.trim() || (sonioxKeyEl && sonioxKeyEl.value.trim())) {
      authSummaryEl.textContent = "Access — API key set ✓";
    } else if (SHARED_MODE && passphraseEl.value.trim()) {
      authSummaryEl.textContent = "Access — passphrase set ✓";
    } else {
      authSummaryEl.textContent = SHARED_MODE
        ? "Access — enter the passphrase"
        : "Access — paste your ElevenLabs API key";
    }
  }

  /* ───── Configurable push-to-talk hotkey ───── */
  function hotkeyLabel(hk) {
    if (!hk || !hk.code) return "none";
    const parts = [];
    if (hk.ctrl)  parts.push("Ctrl");
    if (hk.alt)   parts.push("Alt");
    if (hk.shift) parts.push("Shift");
    if (hk.meta)  parts.push("Win");
    let k = hk.code;
    if (k.indexOf("Key") === 0) k = k.slice(3);
    else if (k.indexOf("Digit") === 0) k = k.slice(5);
    parts.push(k);
    return parts.join(" + ");
  }

  function hotkeyMatches(e) {
    if (!hotkey || !hotkey.code) return false;
    return e.code === hotkey.code &&
           e.ctrlKey  === !!hotkey.ctrl &&
           e.altKey   === !!hotkey.alt &&
           e.shiftKey === !!hotkey.shift &&
           e.metaKey  === !!hotkey.meta;
  }

  function updateHotkeyUI() {
    hotkeyBtn.textContent = capturingHotkey ? "press a key combo… (Esc cancels)" : hotkeyLabel(hotkey);
  }

  // Parses the custom-terms textarea; each call site filters to what its API
  // accepts (realtime: 50 terms <= 20 chars; batch: 1000 terms < 50 chars).
  // Call sites send effectiveKeyterms(), which merges the presets in.
  function parseKeyterms(raw, maxChars, maxTerms) {
    return raw
      .split(/[\\r\\n]+/)
      .map((s) => s.trim().replace(/\\s+/g, " ").replace(/[<>{}\\[\\]\\\\]/g, ""))
      .filter(Boolean)
      .filter((s) => s.length <= maxChars && s.split(" ").length <= 5)
      .slice(0, maxTerms);
  }

  // Preset checkboxes, rendered from the injected KEYTERM_PRESETS at boot —
  // before loadSettings, which re-checks the persisted ones.
  const presetInputs = {}; // preset id -> its checkbox input

  function renderPresetRow() {
    if (!presetRowEl || !Array.isArray(KEYTERM_PRESETS)) return;
    for (const p of KEYTERM_PRESETS) {
      if (p.always) continue; // always-on lists never render — they just apply
      const lab = document.createElement("label");
      lab.className = "checkbox";
      lab.title = p.terms.join(", "); // hover shows what the list biases toward
      const cb = document.createElement("input");
      cb.type = "checkbox";
      cb.setAttribute("data-preset", p.id);
      cb.addEventListener("change", () => { updateKeytermHint(); saveSettings(); });
      lab.appendChild(cb);
      lab.appendChild(document.createTextNode(p.label + " (" + p.terms.length + " terms)"));
      presetRowEl.appendChild(lab);
      presetInputs[p.id] = cb;
    }
  }

  // Effective keyterms for one API call: custom terms, then checked presets,
  // then the always-on lists — deduped case-insensitively, capped per API.
  // The order IS the trim priority when the realtime 50-term cap overflows;
  // batch (1000) effectively never trims, so in batch/hybrid the clipboard
  // text benefits from every list even when the live feed had to drop some.
  function effectiveKeyterms(maxChars, maxTerms) {
    const out = [];
    const seen = {};
    const push = (t) => {
      if (typeof t !== "string" || !t) return;
      if (t.length > maxChars || t.split(" ").length > 5) return;
      const k = t.toLowerCase();
      if (seen[k]) return;
      seen[k] = true;
      out.push(t);
    };
    for (const t of parseKeyterms(keytermsEl.value, maxChars, Infinity)) push(t);
    for (const p of KEYTERM_PRESETS) {
      if (!p.always && presetInputs[p.id] && presetInputs[p.id].checked) {
        for (const t of p.terms) push(t);
      }
    }
    for (const p of KEYTERM_PRESETS) {
      if (p.always) { for (const t of p.terms) push(t); }
    }
    return out.slice(0, maxTerms);
  }

  function updateKeytermHint() {
    let alwaysCount = 0;
    for (const p of KEYTERM_PRESETS) { if (p.always) alwaysCount += p.terms.length; }
    const bt = effectiveKeyterms(BATCH_KEYTERM_MAX_CHARS, BATCH_KEYTERM_MAX_TERMS).length;
    const over = bt > KEYTERM_BILLING_FLOOR;
    keytermHintEl.innerHTML =
      "Scribe biases toward these terms (one per line) plus the checked lists" +
      (alwaysCount ? " and " + alwaysCount + " built-in clinical terms that every device sends" : "") + ". " +
      "<strong>Keyterms add ~20 % to cost.</strong> " +
      (over
        ? "<span id='keytermOver'>&#9888; Sends " + bt + " terms. Over " + KEYTERM_BILLING_FLOOR +
          ", ElevenLabs bills every take as at least 20 s, so a 3 s take costs about 7 times as much." +
          " Uncheck a list or remove terms to get back to " + KEYTERM_BILLING_FLOOR + ".</span>"
        : "Sends " + bt + " of " + KEYTERM_BILLING_FLOOR + " terms (past " + KEYTERM_BILLING_FLOOR +
          ", every take is billed as at least 20 s).");
    keytermHintEl.classList.toggle("over", over);
  }

  /* ───── Mic gain label ───── */
  function updateGainLabel() {
    if (micGainValEl) micGainValEl.textContent = Number(micGainEl.value).toFixed(1) + "×";
  }

  // ───── Live recording feedback (waveform + timer + speech state) ─────
  // Driven by the existing analyser (no STT). Proves a batch dictation is
  // capturing your voice: a scrolling level history + a "Hearing you" state when
  // the gate is open + an elapsed timer. Canvas is optional (jsdom has none) — it
  // degrades to just the timer/state when getContext is unavailable.
  let waveCtx = null;
  let waveLevels = [];
  let waveX = 0;       // sweep cursor (canvas px): the trace is drawn in place, like a monitor lead
  let waveScale = 1;   // devicePixelRatio, for a crisp trace
  let waveColor = "#5fe08f";
  let waveColorDim = "#3b4650";
  let recTimerLastSec = -1;
  let recFeedbackOn = false;

  function showRecFeedback(on) {
    if (!recFeedbackEl) return;
    if (on === recFeedbackOn) return;
    recFeedbackOn = on;
    recFeedbackEl.style.display = on ? "" : "none";
    if (bigRecInfoEl) bigRecInfoEl.textContent = "";
    if (!on) return;
    waveLevels = [];
    waveX = 0;
    recTimerLastSec = -1;
    if (recTimerEl) recTimerEl.textContent = "0:00";
    if (recStateEl) { recStateEl.textContent = "Listening…"; recStateEl.className = ""; }
    try {
      var cs = getComputedStyle(document.documentElement);
      waveColor = (cs.getPropertyValue("--ok") || "").trim() || waveColor;
    } catch (e) {}
    try {
      waveScale = Math.max(1, Math.min(3, window.devicePixelRatio || 1));
      waveCanvasEl.width = Math.round((waveCanvasEl.clientWidth || 320) * waveScale);
      waveCanvasEl.height = Math.round((waveCanvasEl.clientHeight || 56) * waveScale);
      waveCtx = waveCanvasEl.getContext ? waveCanvasEl.getContext("2d") : null;
    } catch (e) { waveCtx = null; }
  }

  // Called each gate-meter tick while recording: advance the timer, reflect the
  // speech state, push the level, and redraw.
  function updateRecFeedback(rms) {
    if (!recFeedbackOn) return;
    var elapsed = recStartedAt ? Math.floor((Date.now() - recStartedAt) / 1000) : 0;
    if (elapsed !== recTimerLastSec) {
      recTimerLastSec = elapsed;
      var mm = Math.floor(elapsed / 60), ss = elapsed % 60;
      if (recTimerEl) recTimerEl.textContent = mm + ":" + (ss < 10 ? "0" : "") + ss;
    }
    if (recStateEl) {
      if (gateIsOpen) { recStateEl.textContent = "Hearing you"; recStateEl.className = "live"; }
      else { recStateEl.textContent = "Listening…"; recStateEl.className = ""; }
    }
    // The phone layout covers the card: mirror the timer + speech state beside
    // its ● REC headline so the take visibly proves it is capturing there too.
    if (bigRecInfoEl) {
      var info = (recTimerEl ? recTimerEl.textContent : "") + " · " + (gateIsOpen ? "Hearing you" : "Listening…");
      if (bigRecInfoEl.textContent !== info) bigRecInfoEl.textContent = info;
    }
    waveLevels.push(Math.min(1, rms / METER_MAX));
    drawWave();
  }

  // A monitor-style sweep: each 30 ms tick draws one column at the cursor and
  // erases a short gap ahead of it, so the newest signal is always at the
  // cursor and the previous pass stays visible beyond the gap. The level is a
  // square-root curve so quiet speech still shows.
  function drawWave() {
    if (!waveCtx || !waveLevels.length) return;
    var W = waveCanvasEl.width, H = waveCanvasEl.height;
    var step = 3 * waveScale, bar = 2 * waveScale, gap = 14 * waveScale;
    var lv = waveLevels[waveLevels.length - 1];
    if (waveLevels.length > 4) waveLevels.splice(0, waveLevels.length - 4); // only the newest is drawn
    if (waveX + step > W) waveX = 0;
    waveCtx.clearRect(waveX, 0, Math.min(step + gap, W - waveX), H);
    if (waveX + step + gap > W) waveCtx.clearRect(0, 0, waveX + step + gap - W, H);
    var mid = H / 2;
    var h = Math.max(1.5 * waveScale, Math.sqrt(lv) * (H - 8 * waveScale));
    waveCtx.fillStyle = gateIsOpen ? waveColor : waveColorDim;
    waveCtx.fillRect(waveX, mid - h / 2, bar, h);
    waveX += step;
  }

  /* ───── Storage / Persistence ───── */
  let saveTimer = null;
  function saveSettings() {
    if (saveTimer) clearTimeout(saveTimer);
    saveTimer = setTimeout(saveSettingsNow, 250);
  }

  function saveSettingsNow() {
    const s = {
      engine:         engine,
      keyterms:       keytermsEl.value,
      presetIds:      Object.keys(presetInputs).filter((id) => presetInputs[id].checked),
      appendMode:     appendModeEl.checked,
      saveApiKey:     saveApiKeyEl.checked,
      noiseSuppress:  noiseSuppressEl.checked,
      echoCancel:     echoCancelEl.checked,
      diarize:        diarizeEl.checked, // per-device: keep-primary-speaker filter (on by default, every device since 2026-11-21)
      startBeep:      startBeepEl.checked,
      // Per-device (mic-specific + a window cue for THIS screen). The gate,
      // look-ahead, release-tail, high-pass, auto-gain, tag-events, auto-copy
      // and timestamps fields were retired 2026-11-21: no longer written, and
      // an old saved value is ignored (no _v9 bump).
      micGain:        micGainEl.value,
      windowTint:     windowTintEl ? windowTintEl.value : "full",
      // Which service transcribes, and which backs it up (per device for now;
      // a portable-settings candidate once settings sync).
      sttPrimary:     sttPrimaryEl ? sttPrimaryEl.value : "elevenlabs",
      sttBackup:      sttBackupEl ? sttBackupEl.value : "mistral",
      sttBackupSet:   sttBackupSet,
      // per-device: this network may not stream. OFF by default since
      // 2026-11-22; streamUploadSet says it was turned ON by hand, so a saved
      // "on" from the old default is not mistaken for a choice.
      streamUpload:   streamUploadEl ? streamUploadEl.checked : false,
      streamUploadSet: Boolean(streamUploadEl && streamUploadEl.checked) || streamUploadSetByHand,
      // per-device: whether the server saves this device's takes (recording +
      // raw text, for analysis). Off on a device someone else dictates on.
      saveTakes:      saveTakesEl ? saveTakesEl.checked : true,
      audioSeedVersion: audioSeedVersion, // additive: which iOS level seed has been applied (one-shot per version)
      audioUserTuned:   audioUserTuned,   // additive: user hand-tuned a mic-level slider — never auto-seed over it
      advancedOpen:   Boolean(advancedEl && advancedEl.open),
      optionsOpen:    Boolean(optionsSectionEl && optionsSectionEl.open),
      keytermsOpen:   Boolean(keytermsSectionEl && keytermsSectionEl.open),
      hotkey:         hotkey,
      historyVisible: historyVisible,
      // Phone link: survive reloads/PWA kills — the desktop resumes its room,
      // the phone rejoins automatically, and replay dedupe survives the reload.
      phoneSessionCode:  phoneSessionCode,
      joinedSessionCode: joinedSessionCode,
      lastDeliveryId:    lastDeliveryId,
      recentDeliveryIds: recentDeliveryIds, // desktop dedupe ring (per-device)
      pendingDeliveries: deliveryQueue,     // phone outbound queue, durable across reloads/PWA kills (per-device)
      // iOS has no Permissions API for the mic; persisting the grant is what
      // lets a relaunched PWA re-warm the mic at boot instead of staying cold.
      micGranted:        micEverGranted,
      // Big-button layout override — a PER-DEVICE setting by design (the
      // portable/per-device settings split planned in the roadmap): a phone
      // forced to "always" must not drag a desktop sharing its profile along.
      bigButtonMode:     bigButtonModeEl ? bigButtonModeEl.value : "joined",
      // Per-device: the "keep other voices out" onboarding nudge was dismissed.
      micTipsSeen:       micTipsSeen,
      // Per-device: a paired phone keeps each take as a note (sent later, on
      // demand) instead of sending it straight to the desktop.
      phoneKeepMode:     phoneKeepMode,
    };
    localStorage.setItem(SETTINGS_KEY, JSON.stringify(s));

    if (saveApiKeyEl.checked) {
      localStorage.setItem(API_KEY_STORAGE_KEY, apiKeyEl.value.trim());
      if (sonioxKeyEl) localStorage.setItem(SONIOX_KEY_STORAGE_KEY, sonioxKeyEl.value.trim());
      if (passphraseEl) localStorage.setItem(PASSPHRASE_STORAGE_KEY, passphraseEl.value.trim());
    } else {
      localStorage.removeItem(API_KEY_STORAGE_KEY);
      localStorage.removeItem(SONIOX_KEY_STORAGE_KEY);
      localStorage.removeItem(PASSPHRASE_STORAGE_KEY);
      localStorage.removeItem(LEGACY_ACCESS_CODE_KEY);
    }
  }

  function loadSettings() {
    try {
      const raw = localStorage.getItem(SETTINGS_KEY);
      if (!raw) return;
      const s = JSON.parse(raw);
      // Batch-only product: migrate a saved Realtime/Hybrid engine to Batch (the
      // selector is hidden). Only Batch is restored.
      engine = (s.engine === "batch") ? "batch" : DEFAULT_ENGINE;
      if (s.keyterms) keytermsEl.value = s.keyterms;
      if (Array.isArray(s.presetIds)) {
        // Unknown ids (a preset later renamed/removed) are ignored harmlessly.
        for (const id of s.presetIds) {
          if (presetInputs[id]) presetInputs[id].checked = true;
        }
      }
      if (typeof s.appendMode    === "boolean") appendModeEl.checked    = s.appendMode;
      if (typeof s.saveApiKey    === "boolean") saveApiKeyEl.checked    = s.saveApiKey;
      if (typeof s.noiseSuppress === "boolean") noiseSuppressEl.checked = s.noiseSuppress;
      if (typeof s.echoCancel === "boolean") echoCancelEl.checked = s.echoCancel;
      if (typeof s.diarize       === "boolean") diarizeEl.checked       = s.diarize; // default stays ON (checked in HTML) when unset
      if (typeof s.startBeep     === "boolean") startBeepEl.checked     = s.startBeep;
      if (s.micGain   !== undefined) micGainEl.value   = s.micGain;
      if (sttPrimaryEl && (s.sttPrimary === "elevenlabs" || s.sttPrimary === "scribe_v3" || s.sttPrimary === "soniox" || s.sttPrimary === "openai" || s.sttPrimary === "mistral")) {
        sttPrimaryEl.value = s.sttPrimary;
      }
      if (s.sttBackupSet === true) sttBackupSet = true;
      if (sttBackupEl && (s.sttBackup === "elevenlabs" || s.sttBackup === "scribe_v3" || s.sttBackup === "soniox" || s.sttBackup === "openai" || s.sttBackup === "mistral" || s.sttBackup === "none")) {
        // Soniox was the default backup behind ElevenLabs until Mistral took
        // over (2026-09-29): a saved "soniox" nobody picked by hand is that old
        // default, so it gives way to the new one. A hand-picked backup stays.
        var oldDefaultBackup = s.sttBackup === "soniox" && !sttBackupSet && sttPrimaryEl && sttPrimaryEl.value === "elevenlabs";
        if (!oldDefaultBackup) sttBackupEl.value = s.sttBackup;
      }
      if (windowTintEl && (s.windowTint === "full" || s.windowTint === "border" || s.windowTint === "off")) {
        windowTintEl.value = s.windowTint;
      }
      // Upload-while-dictating is OFF by default (2026-11-22): the owner found it
      // no faster and less stable, and a streamed take that hangs is never sent
      // a second time. Every device that saved the old default "on" goes off;
      // only one turned on by hand since (streamUploadSet) keeps it.
      streamUploadSetByHand = s.streamUploadSet === true;
      if (typeof s.streamUpload === "boolean" && streamUploadEl) streamUploadEl.checked = streamUploadSetByHand ? s.streamUpload : false;
      if (typeof s.saveTakes === "boolean" && saveTakesEl) saveTakesEl.checked = s.saveTakes;
      if (typeof s.audioSeedVersion === "number")  audioSeedVersion = s.audioSeedVersion;
      if (typeof s.audioUserTuned   === "boolean") audioUserTuned   = s.audioUserTuned;
      if (typeof s.advancedOpen === "boolean" && advancedEl) advancedEl.open = s.advancedOpen;
      if (typeof s.optionsOpen === "boolean" && optionsSectionEl) optionsSectionEl.open = s.optionsOpen;
      if (typeof s.keytermsOpen === "boolean" && keytermsSectionEl) keytermsSectionEl.open = s.keytermsOpen;
      if (s.hotkey && typeof s.hotkey.code === "string" && s.hotkey.code) {
        hotkey = {
          ctrl:  !!s.hotkey.ctrl,
          alt:   !!s.hotkey.alt,
          shift: !!s.hotkey.shift,
          meta:  !!s.hotkey.meta,
          code:  s.hotkey.code,
        };
      }
      if (typeof s.historyVisible === "boolean") historyVisible = s.historyVisible;
      if (typeof s.phoneSessionCode  === "string") phoneSessionCode  = s.phoneSessionCode;
      if (typeof s.joinedSessionCode === "string") joinedSessionCode = s.joinedSessionCode;
      if (typeof s.lastDeliveryId    === "string") lastDeliveryId    = s.lastDeliveryId;
      if (Array.isArray(s.recentDeliveryIds)) {
        recentDeliveryIds = s.recentDeliveryIds.filter(function (x) { return typeof x === "string"; }).slice(-DELIVERY_DEDUPE_RING);
      }
      // Migrate a pre-ring single id into the ring so a reload still dedupes it.
      if (lastDeliveryId && recentDeliveryIds.indexOf(lastDeliveryId) === -1) recentDeliveryIds.push(lastDeliveryId);
      if (Array.isArray(s.pendingDeliveries)) {
        deliveryQueue = s.pendingDeliveries.filter(function (it) {
          return it && typeof it.id === "string" && typeof it.text === "string" && typeof it.ts === "number";
        });
        // Migrate legacy (pre code-binding) items: they can only have been
        // enqueued under the join persisted alongside them (the old code wiped
        // the queue on every code switch), so stamping that code is faithful —
        // and keeps a stranded note flushable after this update lands.
        deliveryQueue.forEach(function (it) {
          if (typeof it.code !== "string") it.code = joinedSessionCode || "";
          // Additive: the phone-note ids a delivery carries (marks them sent),
          // their texts as sent, and the replace flag.
          if (it.notes !== undefined) {
            it.notes = Array.isArray(it.notes) ? it.notes.filter(function (x) { return typeof x === "string"; }) : [];
          }
          if (it.noteTexts !== undefined) {
            var okTexts = Array.isArray(it.noteTexts) && Array.isArray(it.notes) && it.noteTexts.length === it.notes.length &&
              it.noteTexts.every(function (x) { return typeof x === "string"; });
            if (!okTexts) delete it.noteTexts;
          }
          if (it.replace !== undefined && it.replace !== true) delete it.replace;
        });
      }
      if (s.micGranted === true) micEverGranted = true;
      if (s.micTipsSeen === true) micTipsSeen = true;
      if (typeof s.phoneKeepMode === "boolean") phoneKeepMode = s.phoneKeepMode;
      if (bigButtonModeEl && (s.bigButtonMode === "joined" || s.bigButtonMode === "always" || s.bigButtonMode === "never")) {
        bigButtonModeEl.value = s.bigButtonMode;
      }

      if (saveApiKeyEl.checked) {
        const k = localStorage.getItem(API_KEY_STORAGE_KEY);
        if (k) apiKeyEl.value = k;
        const mk = localStorage.getItem(SONIOX_KEY_STORAGE_KEY);
        if (mk && sonioxKeyEl) sonioxKeyEl.value = mk;
        const p = localStorage.getItem(PASSPHRASE_STORAGE_KEY) ||
                  localStorage.getItem(LEGACY_ACCESS_CODE_KEY);
        if (p && passphraseEl) passphraseEl.value = p;
      }
    } catch (e) {}
  }

  function getHistory() {
    try { return JSON.parse(localStorage.getItem(STORE_KEY) || "[]"); }
    catch (e) { return []; }
  }

  // History keeps the newest HISTORY_MAX entries — except that a phone note
  // the desktop does not have yet is never the one trimmed: in keep-on-phone
  // mode the history IS the only copy of it. Up to HISTORY_HARD_MAX entries.
  const HISTORY_MAX = 100;
  const HISTORY_HARD_MAX = 200;
  function trimHistory(items) {
    if (items.length <= HISTORY_MAX) return items;
    const keep = items.slice();
    for (let i = keep.length - 1; i >= 0 && keep.length > HISTORY_MAX; i--) {
      if (!noteNeedsSending(keep[i])) keep.splice(i, 1);
    }
    return keep.slice(0, HISTORY_HARD_MAX);
  }
  // The one way history is written (the list re-renders are the callers' choice).
  function saveHistoryItems(items) {
    localStorage.setItem(STORE_KEY, JSON.stringify(trimHistory(items)));
  }

  function setHistory(items) {
    saveHistoryItems(items);
    renderHistory();
    renderPhoneNotes(); // the phone layout's notes ARE these entries
  }

  // Returns the saved entry (its createdAt is the note's id on the phone layout).
  function addHistory(text, meta) {
    const items = getHistory();
    // createdAt is the note's id (edits, sends and add-to-note all key off it),
    // so two notes must never share one — two saves in the same millisecond
    // would otherwise alias.
    let created = new Date();
    if (items[0] && items[0].createdAt && Date.parse(items[0].createdAt) >= created.getTime()) {
      created = new Date(Date.parse(items[0].createdAt) + 1);
    }
    const entry = { text: text, createdAt: created.toISOString() };
    if (meta) {
      if (meta.language_code !== undefined) entry.language_code = meta.language_code;
      if (meta.engine) entry.engine = meta.engine;
      if (meta.liveText) entry.liveText = meta.liveText; // hybrid: the realtime rendering, kept for comparison
      if (meta.unfiltered) entry.unfiltered = meta.unfiltered; // diarization: the pre-filter text, for recovering wrongly dropped speech
      if (meta.recovered) entry.recovered = true; // came back via the crash-recovery journal
      if (meta.autoRescued) entry.autoRescued = true; // transcribed in the background, late: never an append target
      // Phone notes layout: dictated while paired, so it is meant for the
      // desktop — the list tracks whether it got there ("Not sent" until a
      // listener acks a delivery that carried it, which stamps sentAt).
      if (meta.sendable) entry.sendable = true;
      if (meta.stt === "soniox" || meta.stt === "openai" || meta.stt === "mistral" || meta.stt === "scribe_v3") entry.stt = meta.stt; // transcribed by another service, not ElevenLabs
    }
    items.unshift(entry);
    setHistory(items);
    return entry;
  }

  // ---- Phone notes (history entries seen as notes, keyed by createdAt) ----
  // The note append mode adds the next take to: the newest — unless the newest
  // is a recording the background rescue transcribed late. That one may belong
  // to an earlier patient, and appending onto it would put its words on the
  // clipboard with the new take's: the wrong-chart paste the rescue keeps off
  // the clipboard. "Add to this" on it still works (an explicit choice).
  function appendTargetNote() {
    var newest = getHistory()[0] || null;
    return newest && !newest.autoRescued ? newest : null;
  }

  function noteById(id) {
    if (!id) return null;
    const items = getHistory();
    for (let i = 0; i < items.length; i++) if (items[i].createdAt === id) return items[i];
    return null;
  }

  // Replace a note's text in place (a take added to it). Returns false when the
  // note is gone (deleted, or aged out of the 100-entry history), so the caller
  // can save the text as a new note instead of losing it.
  function updateNoteText(id, text, fields) {
    const items = getHistory();
    const i = items.findIndex((it) => it.createdAt === id);
    if (i < 0) return false;
    items[i].text = text;
    if (fields) for (const k in fields) items[i][k] = fields[k];
    setHistory(items);
    return true;
  }

  // A desktop listener acked a delivery that carried these notes. sentAt is
  // when that delivery was QUEUED (atMs), and sentText is each note's full
  // text as it was then (texts, parallel to ids) — what the desktop now has
  // of it. An edit made while it waited therefore still reads as unsent, and
  // a note that only GREW since can later send just its new words.
  function markNotesSent(ids, atMs, texts) {
    if (!ids || !ids.length) return;
    const items = getHistory();
    const at = new Date(atMs || Date.now()).toISOString();
    let changed = false;
    for (const it of items) {
      const k = ids.indexOf(it.createdAt);
      if (k !== -1 && isoMs(at) > isoMs(it.sentAt)) {
        it.sentAt = at;
        if (texts && typeof texts[k] === "string") it.sentText = texts[k];
        else delete it.sentText; // unknown: fall back to the timestamps (noteSendState)
        changed = true;
      }
    }
    if (!changed) return;
    // Direct write + the phone list only: the full-page History rows do not
    // show sent state, and re-rendering them here (an ack can land any time)
    // could tear down a row someone is editing.
    saveHistoryItems(items);
    renderPhoneNotes();
  }

  // Several notes as ONE note, oldest first (the order they were dictated),
  // each cleaned and joined with a space — the same shape an append produces.
  function combinedNotesText(ids) {
    const picked = getHistory().filter((it) => ids.indexOf(it.createdAt) !== -1);
    picked.sort((a, b) => Date.parse(a.createdAt) - Date.parse(b.createdAt));
    return cleanTranscript(picked.map((it) => it.text || "").join(" "));
  }

  /* ───── Dictation journal (crash-safe audio recovery) ─────
     The one remaining SILENT loss window: a device that captures audio but dies
     (crash / OS kill / OOM) BEFORE upload+delivery finishes loses that take — its
     audio lives only in MediaRecorder's in-memory chunks[]. The journal mirrors
     each chunk to IndexedDB DURING recording and recovers an un-finalized take on
     the next boot. PURELY ADDITIVE and best-effort: every op is try/caught and
     no-ops if IndexedDB is missing or fails, so a journal problem never touches
     the live capture/upload path — it can only ever NARROW the loss window. */
  const JOURNAL_DB_NAME   = "scribe_v2_journal";
  const RECOVERY_KEEP_MS = 24 * 3600 * 1000; // saved recordings older than a shift are dropped at boot (a recovery is always by hand, labelled with its time)
  const RECOVERY_KEEP_MAX = 20;               // ...and at most this many are kept (oldest dropped first)
  const JOURNAL_MAX_CHUNKS = 1800; // soft cap (~30 min @ 1s timeslice ≈ 14 MB IDB) — bound the write cost; the in-memory path is unaffected past this; a capped recovery SAYS so (showJournalRecover)
  let journalDb = null;
  let uploadTicker = null;       // interval id for the "uploading… Ns" status counter
  let takeStream = null;         // the streamed upload of the take being recorded (openTakeStream)
  let streamFailStreak = 0;      // consecutive streamed takes that fell back or timed out
  let streamOffReason = "";      // set once STREAM_FAIL_DISABLE is reached: streaming is off until reload
  let journalDisabled = (typeof indexedDB === "undefined");
  let journalSessionId = null;   // id of the in-flight take's journal record (null = not journaling)
  let journalChunkCount = 0;
  let pendingRecovery = null;    // { session, blob } awaiting the user's Recover/Discard (the one the banner offers)
  // Every OTHER saved recording, newest first, each waiting its turn in the
  // banner. There used to be one slot: a second failed take replaced the
  // first one's recording, and a reload deleted all but the newest — so a run
  // of failures (2026-11-10: ElevenLabs stalling, the clinician redictating
  // each time) destroyed every recording but the last while each failure
  // promised "Your RECORDING was saved".
  let recoveryBacklog = [];

  function journalOpen() {
    if (journalDisabled) return Promise.resolve(null);
    if (journalDb) return Promise.resolve(journalDb);
    return new Promise(function (resolve) {
      let req;
      try { req = indexedDB.open(JOURNAL_DB_NAME, 1); }
      catch (e) { journalDisabled = true; return resolve(null); }
      req.onupgradeneeded = function () {
        const db = req.result;
        if (!db.objectStoreNames.contains("sessions")) db.createObjectStore("sessions", { keyPath: "id" });
        if (!db.objectStoreNames.contains("chunks")) {
          const cs = db.createObjectStore("chunks", { keyPath: "k", autoIncrement: true });
          cs.createIndex("sid", "sid", { unique: false });
        }
      };
      req.onsuccess = function () { journalDb = req.result; resolve(journalDb); };
      req.onerror = function () { journalDisabled = true; resolve(null); };
    });
  }
  function jTxDone(tx) { return new Promise(function (res) { tx.oncomplete = function () { res(true); }; tx.onerror = function () { res(false); }; tx.onabort = function () { res(false); }; }); }
  function jReq(r) { return new Promise(function (res) { r.onsuccess = function () { res(r.result); }; r.onerror = function () { res(undefined); }; }); }

  // Begin journaling a take (fire-and-forget from the record path so it never
  // adds latency). journalSessionId arms journalAppend once the metadata lands.
  async function journalStart(mimeType) {
    journalSessionId = null;
    journalChunkCount = 0;
    if (journalDisabled) return;
    try {
      const db = await journalOpen();
      if (!db) return;
      const id = "j" + Date.now() + "-" + sessionSeq;
      const tx = db.transaction("sessions", "readwrite");
      tx.objectStore("sessions").put({
        id: id, createdAt: new Date().toISOString(),
        mimeType: mimeType || "audio/webm",
        joined: Boolean(joinedSessionCode),
        base: sessionBaseText || "",
        // Phone notes layout: the note this take adds to, and whether it stays
        // on the phone — so a recovered take lands where the live one would have.
        noteId: sessionNoteTargetId || null,
        hold: Boolean(sessionHold),
        state: "recording",
      });
      if (await jTxDone(tx)) journalSessionId = id;
    } catch (e) { journalSessionId = null; }
  }

  // Mirror one recorded chunk (best-effort, non-blocking). Stored as an
  // ArrayBuffer, not a Blob: ArrayBuffers persist reliably across browsers
  // (iOS Safari has a history of Blob-in-IndexedDB bugs — and iOS is the target).
  async function journalAppend(blob) {
    if (journalDisabled || !journalSessionId || !blob || !blob.arrayBuffer) return;
    if (journalChunkCount >= JOURNAL_MAX_CHUNKS) return;
    const sid = journalSessionId;
    try {
      const buf = await blob.arrayBuffer();
      const db = await journalOpen();
      if (!db || journalSessionId !== sid) return; // session ended while we awaited
      const tx = db.transaction("chunks", "readwrite");
      tx.objectStore("chunks").add({ sid: sid, buf: buf });
      if (await jTxDone(tx)) journalChunkCount++;
    } catch (e) {}
  }

  // The take finished (delivered OR failed loudly) — clear its journal record so
  // boot never offers to recover a take the user already saw resolve.
  async function journalFinish() {
    const sid = journalSessionId;
    journalSessionId = null;
    if (journalDisabled || !sid) return;
    try { await journalClear(sid); } catch (e) {}
  }

  // Stop journaling this take but KEEP its saved audio on disk. Used when the
  // take reached a loud FAILURE that the audio could still be rescued from (a
  // timed-out / failed upload): the record must survive both the rest of this
  // session AND a reload, so boot can re-offer it if the clinician never got
  // round to retrying. Clearing it here would be the data loss we are fixing.
  function journalDetach() {
    journalSessionId = null;
  }

  async function journalClear(sid) {
    if (!sid) return; // in-memory-only recovery (no IDB): nothing persisted to clear
    const db = await journalOpen();
    if (!db) return;
    const tx = db.transaction(["sessions", "chunks"], "readwrite");
    tx.objectStore("sessions").delete(sid);
    const cur = tx.objectStore("chunks").index("sid").openKeyCursor(sid);
    cur.onsuccess = function () {
      const c = cur.result;
      if (c) { tx.objectStore("chunks").delete(c.primaryKey); c.continue(); }
    };
    await jTxDone(tx);
  }

  // Boot: find a take that captured audio but never finished and surface a loud
  // recovery affordance. Only the NEWEST orphan is offered; older ones are
  // cleared (a stale multi-hour recovery must never auto-land on a chart).
  async function restoreJournal() {
    if (journalDisabled) return;
    try {
      const db = await journalOpen();
      if (!db) return;
      const sessions = await jReq(db.transaction("sessions", "readonly").objectStore("sessions").getAll());
      if (!Array.isArray(sessions) || !sessions.length) return;
      sessions.sort(function (a, b) { return (b.createdAt || "").localeCompare(a.createdAt || ""); });
      // EVERY recent saved recording comes back, newest first — not just the
      // newest one (that deleted the earlier takes of a run of failures).
      // Only one older than a shift, or past the count cap, is dropped.
      const now = Date.now();
      const found = [];
      for (let i = 0; i < sessions.length; i++) {
        const sess = sessions[i];
        const at = Date.parse((sess && sess.createdAt) || "");
        const keep = sess && sess.state === "recording" && isFinite(at) && now - at < RECOVERY_KEEP_MS && found.length < RECOVERY_KEEP_MAX;
        if (keep) {
          const rows = await jReq(db.transaction("chunks", "readonly").objectStore("chunks").index("sid").getAll(sess.id));
          const bufs = (Array.isArray(rows) ? rows : []).map(function (r) { return r && r.buf; }).filter(Boolean);
          const blob = bufs.length ? new Blob(bufs, { type: sess.mimeType || "audio/webm" }) : null;
          // At the cap the journal stopped mirroring mid-take: the recovery is
          // real but PARTIAL — the banner must say so (a silently half-recovered
          // note is the same wrong-text failure the journal exists to prevent).
          if (blob && blob.size >= 1024) {
            // A take whose UPLOAD failed was marked so (journalMarkFailed): it
            // comes back worded as one, and a long one keeps transcribing
            // itself in the background.
            const failed = Boolean(sess.uploadFailed);
            found.push({ session: sess, blob: blob, capped: bufs.length >= JOURNAL_MAX_CHUNKS,
              fromUpload: failed, reason: failed ? (sess.failReason || "") : "",
              recMs: Math.round(sess.recMs || 0),
              autoRescue: failed && (sess.recMs || 0) >= RESCUE_MIN_REC_MS && rescuableKind(sess.failKind) });
            continue;
          }
        }
        try { await journalClear(sess && sess.id); } catch (e) {}
      }
      if (!found.length) return;
      pendingRecovery = found[0];
      recoveryBacklog = found.slice(1);
      if (found[0].fromUpload) { showUploadRecover(found[0].reason, true, found[0]); warnBeep(); }
      else showJournalRecover(found[0].session, found[0].capped);
      scheduleRescue();
    } catch (e) {}
  }

  // How many more saved recordings wait behind the one the banner offers.
  function recoveryMoreNote() {
    var n = recoveryBacklog.length;
    return n ? " " + n + " more saved recording" + (n === 1 ? "" : "s") + " after this one (newest first) — each one is a separate dictation." : "";
  }

  function recoveryWhen(rec) {
    try { return rec && rec.session && rec.session.createdAt ? new Date(rec.session.createdAt).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" }) : ""; } catch (e) { return ""; }
  }

  // The banner's recording was retried or discarded: offer the next one, if
  // any (silently — the outcome that got us here already had its cue).
  function advanceRecovery() {
    pendingRecovery = recoveryBacklog.length ? recoveryBacklog.shift() : null;
    updateRecoverBanner();
  }

  // Re-draw the banner for the recording it offers (silently).
  function updateRecoverBanner() {
    if (!pendingRecovery) { hideJournalRecover(); return; }
    if (pendingRecovery.fromUpload) showUploadRecover(pendingRecovery.reason || "", Boolean(pendingRecovery.session && pendingRecovery.session.id), pendingRecovery);
    else showJournalRecover(pendingRecovery.session, pendingRecovery.capped, true);
  }

  function isSavedRecording(rec) {
    return Boolean(rec) && (rec === pendingRecovery || recoveryBacklog.indexOf(rec) !== -1);
  }

  // A saved recording is done: it leaves the banner (or the line behind it)
  // and its saved audio is deleted.
  function settleRecovery(rec) {
    try { if (rec && rec.session && rec.session.id) journalClear(rec.session.id).catch(function () {}); } catch (e) {}
    if (rec === pendingRecovery) { advanceRecovery(); return; }
    var i = recoveryBacklog.indexOf(rec);
    if (i !== -1) recoveryBacklog.splice(i, 1);
    updateRecoverBanner();
  }

  // Mark a failed take's saved recording as a failed UPLOAD (with its length),
  // so a relaunch offers it as one — and keeps transcribing it by itself when
  // it was long. Best-effort, like every journal write.
  async function journalMarkFailed(sid, recMs, reason, errKind) {
    if (journalDisabled || !sid) return;
    try {
      const db = await journalOpen();
      if (!db) return;
      const tx = db.transaction("sessions", "readwrite");
      const store = tx.objectStore("sessions");
      const req = store.get(sid);
      req.onsuccess = function () {
        const s = req.result;
        if (!s) return;
        s.uploadFailed = true;
        s.recMs = Math.round(recMs || 0);
        s.failReason = String(reason || "").slice(0, 200);
        s.failKind = String(errKind || "").slice(0, 20);
        store.put(s);
      };
      await jTxDone(tx);
    } catch (e) {}
  }

  /* ───── [RELIABILITY] Rescue: a failed long take transcribes itself ─────
     A long dictation that failed because the server could not be reached is
     transcribed in the background as soon as the server answers again, and
     lands as a NOTE with a warn cue: never on the clipboard, because by then
     the clinician may be in another patient's chart. It runs only while the
     app is idle (a take and a hand Retry come first), oldest first, and it
     backs off while the server stays unreachable. The banner's Retry and
     Discard keep working throughout; whichever comes first settles it. */
  function rescueCandidates() {
    var out = [];
    if (pendingRecovery && pendingRecovery.autoRescue && pendingRecovery.blob) out.push(pendingRecovery);
    for (var i = 0; i < recoveryBacklog.length; i++) {
      var r = recoveryBacklog[i];
      if (r && r.autoRescue && r.blob) out.push(r);
    }
    return out; // newest first
  }

  function scheduleRescue(delay) {
    if (rescueTimer || !rescueCandidates().length) return;
    rescueTimer = setTimeout(rescueTick, typeof delay === "number" ? delay : rescueDelay);
  }

  function backOffRescue() {
    rescueDelay = Math.min(RESCUE_RETRY_MAX_MS, Math.round(rescueDelay * 1.6));
    scheduleRescue();
  }

  async function rescueTick() {
    rescueTimer = null;
    var list = rescueCandidates();
    if (!list.length) { rescueDelay = RESCUE_RETRY_MS; return; }
    if (recording || stopping || finishing || recovering || rescueBusy || startInFlight) { scheduleRescue(3000); return; }
    // A transcript that came back while a take was running lands now.
    for (var i = list.length - 1; i >= 0; i--) {
      if (list[i].rescued) { landRescue(list[i]); scheduleRescue(1000); return; }
    }
    var rec = list[list.length - 1]; // the oldest first, so the notes land in the order they were spoken
    var p = await pingServer(REACH_TIMEOUT_MS);
    if (!p.ok) { backOffRescue(); return; }
    if (recording || stopping || finishing || recovering || startInFlight || !isSavedRecording(rec)) { scheduleRescue(3000); return; }
    rescueBusy = rec;
    rec.tries = (rec.tries || 0) + 1;
    var fileName = (rec.blob.type || "").includes("ogg") ? "recording.ogg" : "recording.webm";
    var recMs = rec.recMs || Math.round(rec.blob.size / 8); // 64 kbps = 8 bytes a ms
    var r;
    try {
      r = await batchTranscribe(rec.blob, fileName, batchUploadTimeoutMs(recMs, rec.blob.size), "", recMs, true);
    } catch (e) {
      r = { ok: false, retryable: true, error: (e && e.message) || "upload failed" };
    }
    rescueBusy = null;
    if (!isSavedRecording(rec)) { scheduleRescue(1000); return; } // retried or discarded by hand meanwhile
    if (r.errKind === "cancelled") { rec.tries--; scheduleRescue(3000); return; } // a live take came first
    if (r.ok && r.text && r.text.trim()) {
      rec.rescued = r;
      rescueDelay = RESCUE_RETRY_MS;
      scheduleRescue(0); // lands at once when idle
      return;
    }
    // It will not come by itself: no words, a refusal a retry cannot fix, or
    // too many tries. The failure said "it will be transcribed by itself", so
    // this must be said just as plainly — it waits on the banner for a hand
    // Retry or Discard.
    var why = r.ok ? "the service found no words in it"
            : (!rescuableKind(r.errKind) || r.retryable === false) ? "the server refused it: " + (r.error || r.errKind || "error")
            : (rec.tries >= RESCUE_MAX_TRIES ? "it failed " + rec.tries + " times" : "");
    if (why) {
      rec.autoRescue = false;
      updateRecoverBanner();
      announceRescueGaveUp(rec, why);
      scheduleRescue(1000);
      return;
    }
    backOffRescue();
  }

  // A failure the background rescue can outlast: the server or the service
  // could not be reached, or answered with a passing fault. A refused access
  // code or a malformed request will not fix itself.
  function rescuableKind(errKind) {
    var k = String(errKind || "");
    return k === "timeout" || k === "network" || k === "http-429" || k === "http-408" || /^http-5[0-9][0-9]$/.test(k);
  }

  // A rescue must never hide a NEWER take's failure: a status may be replaced
  // only when it is not red, or when it is this recording's own "will retry"
  // failure. Otherwise the news is added to the red status, which stays.
  function rescueMayTakeStatus(rec) {
    return lastStatusCls !== "err" || (lastStatusMark === "retry" && rec.outcomeSeq === outcomeSeq);
  }

  function announceRescueGaveUp(rec, why) {
    var when = recoveryWhen(rec);
    var msg = "⚠ Your " + (when ? when + " " : "") + "dictation could NOT be transcribed by itself (" + why +
      "). Its recording is still saved: use 'Retry the upload', or redictate it.";
    if (rescueMayTakeStatus(rec)) setStatus(msg, "err", "", "unrescued");
    else setStatus(statusEl.textContent + " — Also: " + msg, lastStatusCls, lastStatusHeadline, lastStatusMark);
    failBeep();
  }

  // The rescued text becomes the newest note, with a warn cue that says where
  // it is. A recovered take has no loudness trace, so it is never filtered.
  function landRescue(rec) {
    var r = rec.rescued;
    rec.rescued = null;
    var text = cleanTranscript(r.text);
    var viaService = r.provider && r.provider !== "elevenlabs" ? r.provider : "";
    var entry = null;
    try {
      entry = addHistory(text, { language_code: "en", engine: "batch", recovered: true, autoRescued: true,
        sendable: Boolean(joinedSessionCode && bigButtonActive()), stt: viaService });
    } catch (e) { entry = null; }
    if (!entry) {
      rec.autoRescue = false;
      updateRecoverBanner();
      setStatus("⚠ A saved recording was transcribed but could NOT be saved as a note (storage full?). It is still saved — use 'Retry the upload'.", "err");
      failBeep();
      return;
    }
    settleRecovery(rec);
    var when = recoveryWhen(rec);
    var len = rec.recMs ? " (" + fmtMinSec(rec.recMs / 1000) + ")" : "";
    var viaNote = sttOutcomeNote(r);
    var otherVoices = diarizeActive() && speakerCount(r.words) > 1
      ? " It has more than one voice — other speakers were NOT removed from a recovered take." : "";
    var news = "↺ Recovered your " + (when ? when + " " : "") + "dictation" + len +
      ": it was transcribed once the server answered. It is the newest note — copy it from there (nothing was pasted)." +
      (joinedSessionCode ? " It is NOT sent to the desktop: tap 📤 Send on it." : "") +
      (viaNote ? " " + viaNote : "") + otherVoices;
    // A newer take's failure on screen stays (red, and FAILED in the title the
    // AutoHotkey bar reads); the recovery is added to it.
    if (rescueMayTakeStatus(rec)) setStatus(news, "warn", "", "recovered");
    else setStatus(statusEl.textContent + " — Also: " + news, lastStatusCls, lastStatusHeadline, lastStatusMark);
    warnBeep();
    updateAppendChip();
  }

  function showJournalRecover(session, capped, silent) {
    if (!journalRecoverEl) return;
    let when = "";
    try { when = new Date(session.createdAt).toLocaleString(); } catch (e) {}
    if (journalRecoverMsgEl) journalRecoverMsgEl.textContent =
      "⚠ A dictation" + (when ? " from " + when : "") + " was interrupted before it finished — its audio was saved. Recover it to transcribe + copy, or discard it." +
      (capped ? " NOTE: only about the first " + Math.round(JOURNAL_MAX_CHUNKS / 60) + " minutes of audio were saved — the recovered text will be incomplete." : "") +
      recoveryMoreNote();
    if (journalRecoverBtn) journalRecoverBtn.textContent = "Recover the interrupted dictation";
    journalRecoverEl.style.display = "";
    updateRecoverChip();
    if (!silent) warnBeep(); // loud: an un-recovered dictation is a potentially lost note
  }

  function hideJournalRecover() {
    pendingRecovery = null;
    if (journalRecoverEl) journalRecoverEl.style.display = "none";
    updateRecoverChip();
  }

  // Mirror the recovery offer onto the big-button screen. The #bigUi overlay
  // covers the primary card that holds the banner, so on the phone — where the
  // timed-out uploads actually happen — this chip IS the rescue affordance.
  // A cue AND an action: tapping it runs the same recoverPendingDictation().
  function updateRecoverChip() {
    if (!bigRecoverChipEl) return;
    if (!pendingRecovery || !bigButtonActive()) {
      bigRecoverChipEl.style.display = "none";
      return;
    }
    bigRecoverChipEl.style.display = "";
    bigRecoverChipEl.textContent = recovering
      ? "⏳ Retrying the saved recording…"
      : (pendingRecovery.fromUpload
        ? "⚠ Upload failed — recording SAVED. Tap to retry"
        : "⚠ Interrupted dictation saved. Tap to recover") +
        (recoveryBacklog.length ? " (+" + recoveryBacklog.length + " more)" : "");
  }

  // RELIABILITY: a failed/timed-out UPLOAD used to cost the whole dictation —
  // the text never arrived and deliverFinalText cleared the journal on its way
  // out, so the audio went too and the only option was to redictate from
  // memory. The recording is still right here, so arm the SAME recovery
  // affordance the crash journal uses, pointing at the in-memory blob, and keep
  // the journal record so a reload can still offer it. Returns whether the
  // audio was actually held (a too-small blob is not worth offering).
  //
  // Deliberately SILENT: the caller (deliverFinalText) owns the single outcome
  // beep for this take, and a warn beep here would be a second cue.
  function armUploadRecovery(blob, reason, recMs, errKind) {
    try {
      if (!blob || blob.size < 1024) return false;
      // A recording already waiting for its retry is NEVER dropped to make room:
      // it moves behind this one (it is a different dictation, and the only copy).
      if (pendingRecovery) {
        recoveryBacklog.unshift(pendingRecovery);
        while (recoveryBacklog.length > RECOVERY_KEEP_MAX - 1) {
          const dropped = recoveryBacklog.pop();
          try { if (dropped && dropped.session) journalClear(dropped.session.id).catch(function () {}); } catch (e) {}
        }
      }
      pendingRecovery = {
        session: {
          id: journalSessionId, // may be null (no IndexedDB) => this session only
          base: sessionBaseText || "",
          noteId: sessionNoteTargetId || null, // phone layout: the note this take was adding to
          hold: Boolean(sessionHold),          // phone layout: it stays on the phone (never auto-sent)
          createdAt: new Date().toISOString(),
          mimeType: blob.type || "audio/webm",
        },
        blob: blob,
        fromUpload: true,
        reason: reason || "",
        recMs: Math.round(recMs || 0),
        // A long take transcribes itself once the server answers (rescueTick),
        // when its failure is one waiting can fix.
        autoRescue: (recMs || 0) >= RESCUE_MIN_REC_MS && rescuableKind(errKind),
      };
      journalMarkFailed(journalSessionId, recMs, reason, errKind);
      showUploadRecover(reason, Boolean(journalSessionId), pendingRecovery);
      if (pendingRecovery.autoRescue) { rescueDelay = RESCUE_RETRY_MS; scheduleRescue(); }
      return true;
    } catch (e) { return false; }
  }

  function showUploadRecover(reason, persisted, rec) {
    if (!journalRecoverEl) return;
    var when = recoveryWhen(rec);
    if (journalRecoverMsgEl) journalRecoverMsgEl.textContent =
      "⚠ The transcription upload FAILED" + (when ? " for your " + when + " dictation" : "") + " (" + (reason || "upload failed") + ") — but your RECORDING was saved. " +
      (rec && rec.autoRescue
        ? "It will be transcribed into your notes by itself as soon as the server can do it — or retry it now. Do not redictate."
        : "Retry the upload instead of redictating.") +
      (persisted ? " It also survives a reload, so you can retry after relaunching the app." : "") +
      (joinedSessionCode ? " A successful retry is sent to the desktop like any other dictation." : "") +
      recoveryMoreNote();
    if (journalRecoverBtn) journalRecoverBtn.textContent = "Retry the upload";
    journalRecoverEl.style.display = "";
    updateRecoverChip();
  }

  // Recover / retry: re-upload the saved audio and deliver it. The click is a
  // user gesture, so the clipboard write is allowed (which is why a phone can
  // land its own copy here but not at finalize time). A CURRENTLY JOINED device
  // also relays to the desktop through the normal queue+ack path — the desktop
  // clipboard is the deliverable there, and for a failed-upload retry the link
  // is live, not the long-gone one a boot-time crash recovery faces.
  async function recoverPendingDictation() {
    if (!pendingRecovery) return;
    // A retry cannot share the session machinery with a live take. Say so rather
    // than swallowing the tap: a clinician who taps "Retry" on a saved note and
    // sees NOTHING happen has no way to tell it from a broken button.
    if (recording || stopping || finishing) {
      setStatus("Finish the dictation in progress first, then retry the saved recording.", "warn");
      return;
    }
    if (recovering) return; // a second tap while the first retry is uploading must not start another
    // The background rescue already has it: one upload of a recording at a time.
    if (pendingRecovery.rescued) { landRescue(pendingRecovery); return; }
    if (rescueBusy === pendingRecovery) {
      setStatus("That recording is being transcribed right now, in the background — it will appear in your notes in a moment.", "warn");
      return;
    }
    const rec = pendingRecovery;
    // While the re-upload runs the retry owns the note it will write: no take
    // may start (startRecording refuses) and the notes are locked — a note
    // being edited is saved first. Otherwise a take or an edit could land on
    // the same note from a stale copy and overwrite the rescued words.
    recovering = true;
    blurEditingNote();
    updateRecoverChip();
    if (journalRecoverBtn) journalRecoverBtn.disabled = true;
    const retryLabel = rec.fromUpload ? "Retrying the upload" : "Recovering the interrupted dictation";
    setStatus(retryLabel + " — uploading its audio…", "warn");
    const fileName = (rec.blob.type || "").includes("ogg") ? "recording.ogg" : "recording.webm";
    // Duration estimated from size (64 kbps ⇒ 8 bytes/ms): a long recovered take
    // needs the same extended transcription deadline as a live one.
    let r;
    try {
      r = await batchTranscribe(rec.blob, fileName, batchUploadTimeoutMs(rec.blob.size / 8, rec.blob.size), retryLabel);
    } catch (e) {
      r = { ok: false, error: (e && e.message) || "upload failed" };
    }
    // Everything below up to the first await is synchronous, so the note is
    // written before anything else can run.
    recovering = false;
    serverUnreachable = false; // a hand Retry's verdict must not leak OFFLINE into the next take's title
    updateRecoverChip();
    if (journalRecoverBtn) journalRecoverBtn.disabled = false;
    if (!r.ok || !r.text || !r.text.trim()) {
      setStatus(r.ok
        ? "The retry came back with NO words again — this recording may hold no speech. It is KEPT: try again, listen to it in Diagnostics, or Discard it."
        : "Recovery FAILED — the saved audio could not be transcribed (" + (r.error || "no speech") + "). It is KEPT; try again.", "err");
      failBeep();
      return; // keep pendingRecovery + the journal record for another attempt
    }
    const text = cleanTranscript(r.text);
    const base = rec.session.base || "";
    const viaNote = sttOutcomeNote(r);
    // A recovered take has no loudness trace to pick the clinician by, so it is
    // delivered WHOLE (never filtered blind) — and says so when it holds more
    // than one voice, so the "verify it" below knows what to look for.
    const otherVoices = diarizeActive() && speakerCount(r.words) > 1
      ? " It has more than one voice — other speakers were NOT removed from a recovered take." : "";
    const viaText = (viaNote ? " " + viaNote : "") + otherVoices;
    const viaService = r.provider && r.provider !== "elevenlabs" ? r.provider : "";
    // Phone notes layout: a take that was ADDING to a note goes back onto that
    // note — onto its CURRENT text, which may have been edited since — and a
    // take meant to stay on the phone stays there. If the note is gone, the
    // old base+text shape is saved as a new note instead, so nothing is lost.
    const target = rec.session.noteId ? noteById(rec.session.noteId) : null;
    const hold = Boolean(rec.session.hold);
    let savedId = null;
    if (target) {
      const current = (target.text || "").trim();
      finalizedSegments = [cleanTranscript((current ? current + " " : "") + text).trim()];
    } else {
      finalizedSegments = base ? [base, text] : [text];
    }
    currentPartial = "";
    latestText = finalizedSegments.join(" ");
    updateLiveDisplay();
    try {
      const addFields = { appendedAt: new Date().toISOString() };
      if (joinedSessionCode && bigButtonActive()) addFields.sendable = true; // built while paired: meant for the desktop
      if (viaService) addFields.stt = viaService;
      if (target && updateNoteText(target.createdAt, cleanTranscript(latestText), addFields)) {
        savedId = target.createdAt;
      } else {
        savedId = addHistory(latestText, { language_code: "en", engine: "batch", recovered: true,
          sendable: Boolean(joinedSessionCode && bigButtonActive()), stt: viaService }).createdAt;
      }
    } catch (e) {}
    const copied = await copyText(latestText);
    try { await journalClear(rec.session.id); } catch (e) {}
    advanceRecovery(); // the next saved recording, if any, takes the banner
    // On a JOINED phone the desktop clipboard is the deliverable, so a rescued
    // note has to travel the same road as any dictation: the normal queue + ack
    // path owns the cue (done on a listener ack, loud on zero listeners / a dead
    // relay), exactly as in sendTextToDesktop. Without this a retry succeeded
    // "locally" on a phone that cannot even write its own clipboard.
    if (joinedSessionCode && !hold) {
      setStatus("Recovered dictation transcribed — sending to the desktop…", "warn");
      updateAppendChip();
      relayDeliveryToDesktop(latestText, true, "", savedId ? [savedId] : null);
      return;
    }
    // On the phone layout (a take that was staying on the phone, or any take
    // on a solo phone) the note in the list is the deliverable — the copy is a
    // convenience, one tap on the note's Copy away. A save that failed is not
    // a SAVED outcome: that stays loud.
    if (bigButtonActive() && savedId) {
      setStatus((target ? "Recovered and added to the note" : "Recovered dictation saved as a note") +
        (joinedSessionCode ? " — NOT sent to the desktop yet." : ".") +
        (copied ? " Copied here too." : (joinedSessionCode ? "" : " NOT copied — tap Copy on the note.")) + " Verify it." + viaText, "ok", "SAVED");
      doneBeep();
      updateAppendChip();
      return;
    }
    if (copied) { setStatus("Recovered dictation transcribed & copied. Verify it before pasting!" + viaText, "ok"); doneBeep(); }
    else { setStatus("Recovered dictation saved but the clipboard copy FAILED — use Copy on the note.", "err"); failBeep(); }
    updateAppendChip();
  }

  async function discardPendingDictation() {
    const rec = pendingRecovery;
    advanceRecovery(); // only THIS recording goes; the next saved one takes the banner
    if (rec) { try { await journalClear(rec.session.id); } catch (e) {} }
    setStatus((rec && rec.fromUpload) ? "Saved recording discarded." : "Interrupted recording discarded.", "");
  }

  // Boot restore: show the most recent saved transcript instead of an empty
  // box across reloads. The restored note clears like any other when the next
  // session starts fresh, and click-to-append can extend it.
  // Boot: the list is the history, so there is nothing to restore into a box.
  // latestText starts as the newest note (Report's default, nothing else).
  function restoreLatestFromHistory() {
    const items = getHistory();
    latestText = items[0] && items[0].text ? items[0].text.trim() : "";
    renderDeskNotes();
  }

  // A take the speaker filter cut keeps what the service heard BEFORE the cut
  // (the entry's "unfiltered"), so a word of the clinician's that was wrongly
  // dropped is one click away. Collapsed by default: a note, not a second copy.
  function unfilteredBlock(unfiltered) {
    const box = document.createElement("details");
    box.className = "unfiltered";
    const sum = document.createElement("summary");
    sum.textContent = "Other voices were removed — show what was heard before the cut";
    const body = document.createElement("div");
    body.className = "unfiltered-text";
    body.textContent = unfiltered;
    const copy = document.createElement("button");
    copy.textContent = "Copy unfiltered";
    copy.onclick = () => copyText(unfiltered);
    box.append(sum, body, copy);
    return box;
  }

  // The old desktop "saved transcripts" list is now the notes list itself.
  function renderHistory() { renderDeskNotes(); }

  // ───── The desktop notes list (2026-11-22) ─────
  // The phone's note cards (buildNoteCard) on the desktop page, newest first,
  // DESK_NOTES_PAGE at a time. Same rules as the phone list: never rebuilt
  // under a caret (the blur re-renders), locked while a take runs.
  const DESK_NOTES_PAGE = 10;
  let deskNotesExpanded = false;

  // A click on a note's button is lost if the list is rebuilt between the
  // press and the release: a browser fires "click" only when both land on the
  // SAME element. Pressing a button takes the focus off a note (one being
  // edited, or the one the window put the focus back on when it came back
  // from Cerner), and that blur rebuilds the list — so Copy, Add to this,
  // Report, Send and Delete did nothing, silently, whenever a note had the
  // focus (2026-12-14, the owner: "Copy button doesn't work"). So neither
  // list is rebuilt while a press on it is in progress: the rebuild waits
  // until the click is over (the next tick, after a checkbox's change too),
  // shortly after a release that made no click (a touch's click follows its
  // release), at once on a cancelled press, and never past
  // NOTES_PRESS_MAX_MS from the press (a release that went to another window).
  const NOTES_PRESS_AFTER_UP_MS = 600;
  const NOTES_PRESS_MAX_MS = 2000;
  let notesPressed = false;
  let notesRenderHeld = false;
  let notesPressTimer = null;
  function notesPressHolds() {
    if (!notesPressed) return false;
    notesRenderHeld = true;
    return true;
  }
  function notesPressRelease() {
    if (notesPressTimer) { clearTimeout(notesPressTimer); notesPressTimer = null; }
    if (!notesPressed) return;
    notesPressed = false;
    if (notesRenderHeld) { notesRenderHeld = false; renderPhoneNotes(); }
    var held = notesHeldStatus;
    notesHeldStatus = null;
    // Never over a take that started meanwhile (its status owns the line).
    if (held && !sessionBusy() && (held.cls === "warn" || held.seq === statusSeq)) setStatus(held.msg, held.cls);
  }
  // The status line a note's blur writes (its edit saved, or refused) waits
  // for the press too: the line sits above the notes, and a change in its
  // height moves the pressed button from under the pointer, which loses the
  // click just as a rebuild does. Said once the press is over — unless the
  // click said something itself ("Copied", "ADDED to…"); a warning always.
  let notesHeldStatus = null;
  function setNoteEditStatus(msg, cls) {
    if (!notesPressed) { setStatus(msg, cls); return; }
    notesHeldStatus = { msg: msg, cls: cls, seq: statusSeq };
  }
  function notesPressReleaseIn(ms) {
    if (notesPressTimer) clearTimeout(notesPressTimer);
    notesPressTimer = setTimeout(notesPressRelease, ms);
  }
  document.addEventListener("pointerdown", function (e) {
    var t = e.target;
    if (!t || !t.closest || !t.closest("#deskNotes, #bigNotes")) return;
    notesPressed = true;
    notesPressReleaseIn(NOTES_PRESS_MAX_MS);
  }, true);
  document.addEventListener("pointerup", function () { if (notesPressed) notesPressReleaseIn(NOTES_PRESS_AFTER_UP_MS); }, true);
  document.addEventListener("pointercancel", function () { notesPressRelease(); }, true);
  document.addEventListener("click", function () { if (notesPressed) notesPressReleaseIn(0); }, true);

  function renderDeskNotes() {
    if (!deskNotesEl) return;
    if (notesPressHolds()) return;
    var ae = document.activeElement;
    if (ae && ae.classList && ae.classList.contains("bnote-text") && deskNotesEl.contains(ae)) return;
    var items = getHistory();
    if (noteTargetId && !items.some(function (it) { return it.createdAt === noteTargetId; })) noteTargetId = null;
    var busy = sessionBusy();
    var queued = queuedNoteIds();
    deskNotesEl.innerHTML = "";
    deskNotesEl.classList.toggle("bnote-locked", busy);
    if (!items.length) {
      var empty = document.createElement("div");
      empty.id = "deskNotesEmpty";
      empty.textContent = "No notes yet. Each dictation lands here, ready to edit or add to.";
      deskNotesEl.appendChild(empty);
    }
    var limit = deskNotesExpanded ? items.length : DESK_NOTES_PAGE;
    for (var i = 0; i < items.length && i < limit; i++) deskNotesEl.appendChild(buildNoteCard(items[i], queued, busy, { desk: true }));
    if (items.length > DESK_NOTES_PAGE) {
      var more = document.createElement("button");
      more.id = "deskMoreBtn";
      more.textContent = deskNotesExpanded ? "Show fewer" : "Show " + (items.length - DESK_NOTES_PAGE) + " older notes";
      more.onclick = function () { deskNotesExpanded = !deskNotesExpanded; renderDeskNotes(); };
      deskNotesEl.appendChild(more);
    }
    updateAppendChip();
  }

  /* ───── Clipboard ───── */
  async function clipboardWrite(text) {
    try {
      if (navigator.clipboard && window.isSecureContext) {
        await navigator.clipboard.writeText(text);
        return true;
      }
    } catch (e) { }
    try {
      const ta = document.createElement("textarea");
      ta.value = text;
      ta.setAttribute("readonly", "");
      ta.style.position = "fixed";
      ta.style.top = "-1000px";
      ta.style.opacity = "0";
      document.body.appendChild(ta);
      ta.focus(); ta.select(); ta.setSelectionRange(0, text.length);
      const ok = document.execCommand("copy");
      document.body.removeChild(ta);
      return ok;
    } catch (e) { return false; }
  }

  async function copyText(text) {
    // Any other copy (a note's Copy, a newer delivery) supersedes a held one:
    // the held text is in its note, and the clipboard now holds what was chosen.
    if (pendingCopyText && text !== pendingCopyText) { pendingCopyText = ""; pendingCopyUntil = 0; pendingCopyMsg = ""; }
    const ok = await clipboardWrite(text);
    setStatus(ok ? "Copied to clipboard."
                 : (bigButtonActive() ? "Clipboard copy failed — tap Copy again."
                                      : "Clipboard copy failed — click this window, then use Copy on the note."),
              ok ? "ok" : "err");
    return ok;
  }

  async function writeSentinel() {
    await clipboardWrite(DICTATION_SENTINEL);
  }

  function speakerCount(words) {
    var seen = {};
    var n = 0;
    if (!Array.isArray(words)) return 0;
    for (var i = 0; i < words.length; i++) {
      var w = words[i];
      if (w && w.type === "word" && w.speaker_id != null && !seen[w.speaker_id]) { seen[w.speaker_id] = true; n++; }
    }
    return n;
  }

  function medianLevel(a) {
    var s = a.slice().sort(function (x, y) { return x - y; });
    var m = s.length >> 1;
    return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
  }

  // The level a word was spoken at: the MEDIAN reading the level trace holds
  // inside the word's time span (widened by DIARIZE_LEVEL_PAD_S), or -1 when
  // there is no reading there (no trace, no timings, or a throttled gate loop).
  // The median, not the peak: the trace and the word timings can sit tens of
  // ms apart (the recorder starts a moment after it is asked to), and a peak
  // would let a bystander's word that follows the clinician borrow the
  // clinician's level from the overlapping edge.
  function wordLevel(levels, w) {
    if (!levels || !levels.t.length || typeof w.start !== "number" || typeof w.end !== "number") return -1;
    var a = (w.start - DIARIZE_LEVEL_PAD_S) * 1000;
    var b = (w.end + DIARIZE_LEVEL_PAD_S) * 1000;
    var lo = 0, hi = levels.t.length;
    while (lo < hi) { var mid = (lo + hi) >> 1; if (levels.t[mid] < a) lo = mid + 1; else hi = mid; }
    var got = [];
    for (var i = lo; i < levels.t.length && levels.t[i] <= b; i++) got.push(levels.v[i]);
    return got.length ? medianLevel(got) : -1;
  }

  // Keep-primary-speaker: when diarization is on, the service returns a words[]
  // array with a speaker_id per token, and background voices the mic picked up
  // land as another speaker. Which one is the clinician:
  //   1. LOUDNESS, when it is clear: the speaker whose words came in at least
  //      DIARIZE_LEVEL_CLEAR× louder (median word level) than every other is
  //      the one at the mic — kept however few words they said. This is what
  //      stops a long nearby conversation out-voting a short dictation.
  //   2. Otherwise WORD COUNT, as before: the most-words speaker, and only when
  //      they hold ≥ DIARIZE_PRIMARY_MIN_SHARE of the words (a roughly-even
  //      split — two real speakers, or one voice the service split in two —
  //      keeps EVERYTHING). Nothing confirmed this pick, so the caller treats
  //      any cut it makes as degraded.
  // Returns null with fewer than two labeled speakers (nothing to filter), so
  // the caller keeps the unfiltered text — it never silently empties a note.
  // Otherwise: by "level" / "words" / "" (kept everything), the kept text, how
  // many words went, and the loudness ratio (0 when it could not be read).
  function keepPrimarySpeaker(words, levels) {
    if (!Array.isArray(words) || !words.length) return null;
    var counts = {};
    var heard = {}; // speaker -> word levels that had a reading
    for (var i = 0; i < words.length; i++) {
      var w = words[i];
      if (w && w.type === "word" && w.speaker_id != null) {
        counts[w.speaker_id] = (counts[w.speaker_id] || 0) + 1;
        var lv = wordLevel(levels, w);
        if (lv >= 0) (heard[w.speaker_id] = heard[w.speaker_id] || []).push(lv);
      }
    }
    var ids = Object.keys(counts);
    if (ids.length <= 1) return null; // single (or unlabeled) speaker: nothing to drop
    var totalLabeled = 0;
    for (var c = 0; c < ids.length; c++) totalLabeled += counts[ids[c]];

    // 1. Loudness — only when EVERY speaker has a reading for enough words.
    var keep = "";
    var by = "";
    var ratio = 0;
    var level = {};
    var readable = true;
    for (var r = 0; r < ids.length; r++) {
      var got = heard[ids[r]] || [];
      if (!got.length || got.length < counts[ids[r]] * DIARIZE_LEVEL_MIN_COVER) { readable = false; break; }
      level[ids[r]] = medianLevel(got);
    }
    if (readable) {
      var loud = ids[0];
      for (var j = 1; j < ids.length; j++) if (level[ids[j]] > level[loud]) loud = ids[j];
      var next = 0;
      for (var n = 0; n < ids.length; n++) if (ids[n] !== loud && level[ids[n]] > next) next = level[ids[n]];
      ratio = next > 0 ? level[loud] / next : 99;
      if (ratio >= DIARIZE_LEVEL_CLEAR) { keep = loud; by = "level"; }
    }

    // 2. Word count — the clear-majority guard still applies.
    if (!keep) {
      var dominant = ids[0];
      for (var d = 1; d < ids.length; d++) if (counts[ids[d]] > counts[dominant]) dominant = ids[d];
      if (counts[dominant] / totalLabeled >= DIARIZE_PRIMARY_MIN_SHARE) { keep = dominant; by = "words"; }
    }

    var out = { text: "", removedWords: 0, totalWords: totalLabeled, speakers: ids.length, by: by,
                ratio: Math.round(Math.min(ratio, 99) * 10) / 10 };
    // No clear pick ⇒ we cannot safely tell the clinician from a bystander, so
    // keep EVERYTHING — dropping the wrong speaker would delete clinical content.
    if (!keep) return out;
    var kept = [];
    for (var k = 0; k < words.length; k++) {
      var t = words[k];
      if (!t) continue;
      var sid = t.speaker_id;
      // Keep the chosen speaker's tokens plus any unlabeled spacing; drop the
      // other speakers. cleanTranscript collapses the join spacing downstream.
      if (sid == null || String(sid) === String(keep)) {
        if (t.text) kept.push(t.text);
      } else if (t.type === "word") {
        out.removedWords++;
      }
    }
    out.text = kept.join(" ");
    return out;
  }

  // Apply the speaker filter to a live take's result. levels is THIS take's
  // trace (null for none). Sets text (filtered), unfilteredText (the service's
  // whole text — kept on EVERY cut, so a wrongly dropped word is recoverable
  // from History), removedWords/removedShare, and spk (the decision, for the
  // status and the timing log). A cut is degraded — warn beep + VERIFY — when
  // it is LONG (≥ DIARIZE_WARN_SHARE of the words) or when loudness did not
  // pick the speaker (a dropped voice as loud as the kept one, or no reading).
  function applySpeakerFilter(r, levels) {
    r.removedWords = 0; r.removedShare = 0; r.unfilteredText = ""; r.spk = null; r.spkDegraded = false;
    if (!diarizeActive() || !r.words) return r;
    var prim = keepPrimarySpeaker(r.words, levels);
    if (!prim) return r;
    r.spk = prim;
    if (prim.removedWords > 0 && prim.text.trim()) {
      r.unfilteredText = r.text;
      r.text = r.provider === "scribe_v3" ? trimFinalPeriod(prim.text) : prim.text;
      r.removedWords = prim.removedWords;
      r.removedShare = prim.totalWords ? prim.removedWords / prim.totalWords : 0;
      r.spkDegraded = r.removedShare >= DIARIZE_WARN_SHARE || prim.by !== "level";
    }
    return r;
  }

  // Diarization (keep-primary-speaker) applies wherever the toggle is on — on
  // by default on EVERY device since 2026-11-21 (the owner always dictates
  // among other people, and the noise gate that used to drop quiet background
  // voices is gone). Before that a plain desktop needed a separate opt-in and
  // sent num_speakers=1 / diarize=false. The filter is a no-op on one voice and
  // keeps everything (with a warning) when it cannot tell voices apart.
  function diarizeActive() {
    return Boolean(diarizeEl.checked);
  }

  // Which service transcribes this device's takes, and which backs it up when
  // the main one errors or stalls (Options). A service the server has no key
  // for is greyed out and never sent; the Worker enforces the same rules.
  // Scribe v3 runs on the ElevenLabs key, so it is always usable, like v2 Medical.
  function sttUsable(p) { return p === "elevenlabs" || p === "scribe_v3" || Boolean(STT_AVAILABLE && STT_AVAILABLE[p]); }
  function sttPrimary() {
    var p = sttPrimaryEl ? sttPrimaryEl.value : "elevenlabs";
    return sttUsable(p) ? p : "elevenlabs";
  }
  // The backup a device gets until someone picks one: Mistral, else Soniox,
  // else OpenAI (whichever the server has a key for), never the main service.
  function defaultBackupFor(p) {
    var order = ["mistral", "soniox", "openai"];
    for (var i = 0; i < order.length; i++) {
      if (order[i] !== p && sttUsable(order[i])) return order[i];
    }
    return "none";
  }
  function sttBackup() {
    var b = sttBackupEl ? sttBackupEl.value : "mistral";
    if (b === "none" || b === sttPrimary() || !sttUsable(b)) return "none";
    return b;
  }
  function sttName(p) { return STT_NAMES[p] || String(p || "ElevenLabs"); }
  // What the status line says about which service wrote a take: nothing for
  // an ordinary ElevenLabs take, the service when another one is the main
  // service, and the backup plus why when the Worker had to fall back.
  function sttOutcomeNote(r) {
    var n = "";
    if (r && r.fallbackReason) n = "Transcribed by " + sttName(r.provider) + " — " + r.fallbackReason + ".";
    else if (r && r.provider && r.provider !== "elevenlabs") n = "Transcribed by " + STT_LONG_NAMES[r.provider] + ".";
    if (r && r.sttNote) n = (n ? n + " " : "") + r.sttNote;
    return n;
  }
  function refreshSttUi() {
    try {
      // A default backup the server has no key for gives way to the next one
      // (a hand-picked choice is left alone and shows as not set up).
      // Never swapped to "none": with no key for any backup there is nothing
      // to move to, and "none" saved here would outlast a key added later.
      if (sttBackupEl && !sttBackupSet && sttBackupEl.value !== "none" && !sttUsable(sttBackupEl.value)) {
        var nextBackup = defaultBackupFor(sttPrimary());
        if (nextBackup !== "none") sttBackupEl.value = nextBackup;
      }
      [sttPrimaryEl, sttBackupEl].forEach(function (sel) {
        if (!sel) return;
        for (var i = 0; i < sel.options.length; i++) {
          var o = sel.options[i];
          if (o.value === "none" || o.value === "elevenlabs" || o.value === "scribe_v3") continue;
          var ok = sttUsable(o.value);
          o.disabled = !ok;
          var label = (sel === sttPrimaryEl || o.value === "openai") ? STT_LONG_NAMES[o.value]
            : (o.value === "mistral" ? "Mistral Voxtral" : STT_NAMES[o.value]);
          o.textContent = label + (ok ? "" : " — not set up on the server");
        }
      });
      if (sttHintEl) {
        var p = sttPrimary(), b = sttBackup();
        var msg = SHARED_MODE
          ? "Now: " + STT_LONG_NAMES[p] + (b === "none" ? ", with no backup." : ", backed up by " + sttName(b) + ".") +
            " The backup gets the same recording when the main service errors or stalls."
          : "With your own ElevenLabs key only ElevenLabs (Scribe v2 Medical or Scribe v3) is available; the other services need the shared access code.";
        if (p !== "elevenlabs") msg += " Only " + (p === "scribe_v3" ? "Scribe v2 Medical" : "ElevenLabs") + " uploads while you dictate, so " + sttName(p) + " starts when you let go.";
        if (p === "scribe_v3" || b === "scribe_v3") msg += " Scribe v3 writes numbers as digits (2 weeks, 9-year-old) and spells out units (40 milligrams); the full stop it puts at the end of a take is dropped.";
        if (p === "openai" || b === "openai") msg += " OpenAI returns text only: its takes get no speaker filter, no incomplete-transcript check and no keyterms.";
        if (p === "mistral" || b === "mistral") msg += " Mistral gets your keyterms (the first 100: your own terms, then the checked lists) but returns text only: its takes get no speaker filter and no incomplete-transcript check.";
        sttHintEl.textContent = msg;
      }
    } catch (e) {}
  }

  /* ───── Batch transcription call (pure batch mode + hybrid refine) ───── */
  // A long upload must never read as a hang. The deadline is now duration- AND
  // size-aware (up to UPLOAD_DEADLINE_MAX_MS on a big take over a slow uplink),
  // so the status line counts the wait out loud instead of sitting on one frozen
  // line for a minute. Purely cosmetic: it only ever rewrites the SAME warn
  // status the upload already set, and it is cleared in batchTranscribe's
  // finally, so it can never outlive the request or mask a real outcome.
  function startUploadTicker(label, deadlineMs) {
    stopUploadTicker();
    try {
      const t0 = Date.now();
      const cap = Math.round((deadlineMs || 0) / 1000);
      const slow = serviceSlowRecently(); // say WHY the wait may run long
      uploadTicker = setInterval(function () {
        try {
          const secs = Math.round((Date.now() - t0) / 1000);
          if (secs < 2) return; // don't clutter a fast take
          // A server check failed during this wait: say what is wrong, and that
          // the recording is safe, instead of a count that reads like a slow service.
          if (serverUnreachable) {
            setStatus("⚠ This computer can't reach the server — still trying… " + secs + "s" +
              (cap ? " (allowing up to " + cap + "s)" : "") + ". The recording is kept; nothing is lost.", "warn");
            return;
          }
          setStatus(label + "… " + secs + "s" + (cap ? " (allowing up to " + cap + "s" +
            (slow ? " — " + sttName(sttPrimary()) + " has been slow" : "") + ")" : ""), "warn");
        } catch (e) {}
      }, 1000);
    } catch (e) { uploadTicker = null; }
  }

  function stopUploadTicker() {
    try { if (uploadTicker) clearInterval(uploadTicker); } catch (e) {}
    uploadTicker = null;
  }

  // The client's fields of every transcription request, uploaded or streamed:
  // one list, so the two paths can never ask for different transcripts.
  function sttClientFields() {
    return [
      ["file_format", "other"],
      // Always request word timestamps: the transcript-coverage guard needs per-
      // word end times on EVERY dictation to catch a silently truncated result
      // (the old Advanced select defaulted to "none", which left the client blind
      // to a half-length transcript — it is retired/hidden, not removed).
      ["timestamps_granularity", "word"],
      ["no_verbatim", "true"], // always on — the "remove filler/false starts" toggle was removed
      ["tag_audio_events", "false"], // fixed off: "(cough)" never belongs in a chart (the toggle was retired 2026-11-21)
      ["diarize", String(diarizeActive())], // keep-primary-speaker: drop bystander voices (every device, on by default)
      ["stt_primary", sttPrimary()], // which service transcribes (Options)
      ["stt_backup", sttBackup()],   // ...and which one the Worker asks when it errors or stalls
      ["keyterms_json", precomputedBatchKeyterms || JSON.stringify(
        effectiveKeyterms(BATCH_KEYTERM_MAX_CHARS, BATCH_KEYTERM_MAX_TERMS)
      )], // [LATENCY] reuse the snapshot taken at session start; fall back if absent
      // For the saved take only (Diagnostics switch + this device's mic
      // settings, so an A/B can tell takes apart). The Worker stores them with
      // the take and never sends them to a transcription service.
      ["save_take", saveTakesEl && !saveTakesEl.checked ? "0" : "1"],
      ["noise_suppression", String(noiseSuppressEl.checked)],
      ["echo_cancel", String(echoCancelEl.checked)],
      ["mic_gain", String(micGainEl.value)],
      ["surface", bigButtonActive() ? "phone" : "desktop"],
    ];
  }

  // Turn a transcription response into the result finishBatchSession consumes.
  // Shared by the ordinary upload and the streamed one, so a streamed take is
  // judged exactly like an uploaded one: the same errors, the same speaker
  // filter, the same coverage-guard inputs.
  // bg: a background transcription (a failed long take's rescue): it belongs
  // to no take, so it must never stamp or fill the timing row of the take that
  // may be recording while it runs.
  async function readTranscribeResponse(res, bg) {
    if (!bg) stampTake("headers"); // [PERF] response headers back = upload + service done
    // Fold the Worker's own Server-Timing in: "el" is the ElevenLabs round
    // trip, so (service - worker) is OUR network overhead — the only part any
    // transport work could ever recover. Character classes only, no
    // backslashes: this source lives inside a template literal.
    try {
      var stHeader = (res.headers && res.headers.get) ? res.headers.get("server-timing") : "";
      if (stHeader && takeTimings && !bg) {
        var mParse = /parse;dur=([0-9.]+)/.exec(stHeader);
        var mEl    = /(^|[ ,])el;dur=([0-9.]+)/.exec(stHeader);
        var mWk    = /worker;dur=([0-9.]+)/.exec(stHeader);
        var mHedge = /hedge;dur=([0-9.]+)/.exec(stHeader); // when the Soniox fallback was started
        var mSx    = /backup;dur=([0-9.]+)/.exec(stHeader); // how long the backup service worked
        if (mParse) takeTimings.serverParseMs = Math.round(Number(mParse[1]));
        if (mEl)    takeTimings.serverElMs    = Math.round(Number(mEl[2]));
        if (mWk)    takeTimings.serverTotalMs = Math.round(Number(mWk[1]));
        if (mHedge) takeTimings.serverHedgeMs = Math.round(Number(mHedge[1]));
        if (mSx)    takeTimings.serverBackupMs = Math.round(Number(mSx[1]));
      }
    } catch (e) {}
    const raw = await res.text();
    if (!bg) stampTake("body"); // [PERF] full response in hand
    let data;
    try { data = JSON.parse(raw); } catch (e) { data = { raw: raw }; }

    if (!res.ok) {
      const msg = (data && data.detail && data.detail.message) ||
                  (data && data.message) ||
                  (data && data.error) ||
                  raw || "transcription request failed";
      // retryable says whether KEEPING the audio for a retry could ever help.
      // Only a recording the service will always refuse (too large, or too
      // short/empty to be audio at all) is permanent; everything else —
      // 5xx, 429, even a wrong access code — transcribes fine on a retry, so
      // the audio must be kept (see armUploadRecovery).
      const permanent = res.status === 413 ||
        (res.status === 400 && /too short|too large|empty|no audio file/i.test(String(msg)));
      return {
        ok: false, text: "", error: String(msg),
        errKind: "http-" + res.status, retryable: !permanent,
      };
    }
    var text = String(data.text || data.transcript || "");
    // Which service wrote it: the main one, or the backup the Worker asked
    // because the main one errored or stalled (stt_fallback says why). Every
    // service answers in ElevenLabs' shape.
    var provider = (data.stt_provider === "soniox" || data.stt_provider === "openai" || data.stt_provider === "mistral" ||
                    data.stt_provider === "scribe_v3" || data.stt_provider === "elevenlabs")
      ? data.stt_provider : "elevenlabs";
    if (provider === "scribe_v3") text = trimFinalPeriod(text);
    var fallbackReason = data.stt_fallback ? String(data.stt_fallback).slice(0, 160) : "";
    var sttNote = data.stt_note ? String(data.stt_note).slice(0, 200) : "";
    try { if (takeTimings && !bg) { takeTimings.provider = provider; takeTimings.fallback = Boolean(fallbackReason); } } catch (e) {}
    // Coverage-guard inputs: the FULL words[] (pre-speaker-filter — coverage
    // measures what the service transcribed, not what the filter kept) and the
    // decoded audio duration. Both null when absent so the guard can only ever
    // no-op on missing data, never false-warn. The speaker filter itself runs in
    // finishBatchSession (applySpeakerFilter), which holds the take's own level
    // trace; a recovered take is delivered whole, never filtered blind.
    var words = (Array.isArray(data.words) && data.words.length) ? data.words : null;
    var audioDurationSecs = (typeof data.audio_duration_secs === "number" && isFinite(data.audio_duration_secs))
      ? data.audio_duration_secs : null;
    return { ok: true, text: text, error: "", words: words, audioDurationSecs: audioDurationSecs,
             provider: provider, fallbackReason: fallbackReason, sttNote: sttNote };
  }

  // A tiny, uncached GET the Worker answers at once (/api/ping). ok: the
  // server could be reached within timeoutMs; ms: how long it took. Never
  // throws, never takes longer than timeoutMs.
  function pingServer(timeoutMs) {
    var t0 = Date.now();
    return new Promise(function (resolve) {
      var settled = false;
      var ctrl = null;
      try { ctrl = (typeof AbortController !== "undefined") ? new AbortController() : null; } catch (e) { ctrl = null; }
      var timer = setTimeout(function () {
        try { if (ctrl) ctrl.abort(); } catch (e) {}
        settle(false);
      }, timeoutMs || REACH_TIMEOUT_MS);
      function settle(ok) {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolve({ ok: ok, ms: Date.now() - t0 });
      }
      try {
        fetch("/api/ping?t=" + Date.now(), { method: "GET", cache: "no-store", signal: ctrl ? ctrl.signal : undefined })
          .then(function (res) { settle(Boolean(res && res.ok)); }, function () { settle(false); });
      } catch (e) { settle(false); }
    });
  }

  // How long an upload may go unanswered, on a path a server check just
  // proved healthy, before it is taken to be stuck: base + its bytes at
  // ~83 KB/s + the service's own time on that much audio.
  function hedgeAfterMs(bytes, recMs) {
    return HEDGE_BASE_MS + Math.round((bytes || 0) / 1024 * HEDGE_MS_PER_KB) +
           Math.round(Math.max(0, recMs || 0) / 1000 * HEDGE_MS_PER_AUDIO_S);
  }

  // The server check's verdict while a take runs. The title carries it
  // (OFFLINE, which the AutoHotkey bar reads); while recording the status
  // says it in words, and during an upload the upload ticker does.
  function setServerReach(ok) {
    var was = serverUnreachable;
    serverUnreachable = !ok;
    if (!ok) { try { if (takeTimings) takeTimings.reach = "down"; } catch (e) {} }
    if (was === serverUnreachable) return;
    if (recording && !stopping) {
      // A mic alarm (or any red status) outranks the connection cue: it tells
      // the clinician to stop and redictate. Only the title follows.
      if (micAlarmFired || lastStatusCls === "err") { applyWindowState(); return; }
      if (!ok) setStatus("⚠ This computer can't reach the server right now. Keep going — the recording is kept here, and it is sent as soon as the connection is back.", "warn");
      else setStatus("The connection is back. Recording… stop when you are done and it will be transcribed.", "ok");
    } else {
      applyWindowState();
    }
  }

  // Server checks while a take records: a long dictation into a dead
  // connection must be known while it is being spoken, not at the end.
  function startReachWatch() {
    if (reachTimer) { clearTimeout(reachTimer); reachTimer = null; }
    var mine = sessionSeq;
    var tick = function () {
      reachTimer = null;
      if (!recording || stopping || sessionSeq !== mine) return;
      pingServer(REACH_TIMEOUT_MS).then(function (p) {
        if (!recording || stopping || sessionSeq !== mine) return;
        reachDownStreak = p.ok ? 0 : reachDownStreak + 1;
        if (p.ok) setServerReach(true);
        else if (reachDownStreak >= REACH_DOWN_STREAK) setServerReach(false);
        reachTimer = setTimeout(tick, p.ok ? REACH_RECHECK_MS : 4000);
      });
    };
    reachTimer = setTimeout(tick, REACH_FIRST_CHECK_MS);
  }

  // The ordinary upload. bg: a background transcription (a failed long take's
  // rescue) — no status ticker, no timing stamps, no OFFLINE title.
  async function batchTranscribe(blob, fileName, timeoutMs, label, recMs, bg) {
    const form = new FormData();
    const apiKey = apiKeyEl.value.trim();
    if (apiKey) form.append("api_key", apiKey);
    if (SHARED_MODE) form.append("passphrase", passphraseEl.value.trim());
    form.append("file", blob, fileName);
    sttClientFields().forEach(function (f) { form.append(f[0], f[1]); });
    // The take's length: the Worker scales its wait for ElevenLabs by it
    // before asking the Soniox fallback (a long take takes longer to transcribe).
    if (recMs > 0) form.append("rec_ms", String(Math.round(recMs)));

    const t0 = Date.now();
    const deadlineAt = t0 + timeoutMs;
    const hedgeMs = hedgeAfterMs(blob.size || 0, recMs);
    if (!bg) {
      stampTake("uploadStart"); // [PERF] bytes start moving here
      startUploadTicker(label || "Uploading audio for transcription", timeoutMs);
    }

    // [RELIABILITY] One upload normally answers in about a second. When it has
    // not, the server is checked. Unreachable (two failed checks in a row) is
    // said out loud: the recording is safe. An upload that failed outright
    // goes up again once a check passes. An upload still in flight gets ONE
    // more copy beside it only when a fast, healthy check proves the path
    // works and that upload is past its fair time (hedgeAfterMs) — never
    // sooner: on a slow phone uplink a busy link can fail a check while the
    // upload is progressing, and a second copy would only slow both. The
    // first good answer wins and the rest are abandoned. The deadline is
    // unchanged, so a take that cannot get through still ends loud at the same
    // moment — or sooner, when every upload has failed outright and the server
    // stays unreachable. Both are retryable by definition: the audio never
    // reached a verdict. A background rescue (bg) never sends a copy beside a
    // running upload, and a live take stops it (rescueCancel).
    return await new Promise(function (resolve) {
      var attempts = [];
      var finished = false;
      var probeTimer = null;
      var probing = false;
      var unreachableSince = 0;
      var everDown = !bg && serverUnreachable; // the recording already saw it down
      var downStreak = everDown ? REACH_DOWN_STREAK : 0;
      var lastLaunchAt = 0;
      var lastErrAnswer = null;
      var lastNetErr = null;
      var killer = setTimeout(function () {
        // An upload that DID answer with an error says more than the timeout
        // of the one still stuck beside it.
        finish(lastErrAnswer || { ok: false, text: "", errKind: "timeout", retryable: true,
          error: "timed out after " + Math.round(timeoutMs / 1000) + "s" +
                 (everDown ? " (this computer could not reach the server)" : "") });
      }, timeoutMs);
      if (bg) {
        rescueCancel = function () {
          finish({ ok: false, text: "", errKind: "cancelled", retryable: true, error: "stopped for a live take" });
        };
      }

      function finish(result) {
        if (finished) return;
        finished = true;
        clearTimeout(killer);
        if (bg) rescueCancel = null;
        if (probeTimer) { clearTimeout(probeTimer); probeTimer = null; }
        attempts.forEach(function (a) { if (!a.over) { try { if (a.ctrl) a.ctrl.abort(); } catch (e) {} } });
        if (!bg) {
          stopUploadTicker();
          try {
            if (takeTimings) {
              takeTimings.attempts = attempts.length;
              if (everDown) takeTimings.reach = "down";
            }
          } catch (e) {}
        }
        resolve(result);
      }
      function inFlight() {
        var n = 0;
        for (var i = 0; i < attempts.length; i++) if (!attempts[i].over) n++;
        return n;
      }
      function netResult() {
        return { ok: false, text: "", errKind: "network", retryable: true,
          error: (lastNetErr && lastNetErr.message ? lastNetErr.message : String(lastNetErr || "the upload failed")) +
                 (everDown ? " (this computer could not reach the server)" : "") };
      }
      function launch() {
        var a = { ctrl: null, over: false };
        try { a.ctrl = (typeof AbortController !== "undefined") ? new AbortController() : null; } catch (e) { a.ctrl = null; }
        attempts.push(a);
        lastLaunchAt = Date.now();
        var p;
        try {
          p = fetch("/api/transcribe", { method: "POST", body: form, signal: a.ctrl ? a.ctrl.signal : undefined });
        } catch (err) {
          p = Promise.reject(err);
        }
        p.then(function (res) {
          if (finished) { a.over = true; return; }
          return readTranscribeResponse(res, bg).then(function (r) {
            a.over = true;
            if (finished) return;
            // A good answer wins at once. An error answer wins only when no
            // other upload of this recording could still bring a good one.
            if (r.ok || inFlight() === 0) finish(r);
            else lastErrAnswer = r;
          });
        }).catch(function (err) {
          a.over = true;
          if (finished) return;
          if (err && err.name === "AbortError") return; // ours: the deadline, or another upload won
          lastNetErr = err;
          if (inFlight() > 0) return;                    // another upload may still answer
          if (lastErrAnswer) { finish(lastErrAnswer); return; }
          if (attempts.length >= UPLOAD_MAX_ATTEMPTS) { finish(netResult()); return; }
          scheduleProbe(0);                              // send it again once the server answers
        });
      }
      function scheduleProbe(delay) {
        if (finished || probing) return;
        if (probeTimer) {
          if (delay > 0) return;
          clearTimeout(probeTimer);
        }
        probeTimer = setTimeout(runProbe, delay);
      }
      function runProbe() {
        probeTimer = null;
        if (finished) return;
        probing = true;
        pingServer(REACH_TIMEOUT_MS).then(function (p) {
          probing = false;
          if (finished) return;
          var now = Date.now();
          if (p.ok) {
            unreachableSince = 0;
            downStreak = 0;
            if (!bg && serverUnreachable) setServerReach(true);
            var room = deadlineAt - now > 3000;
            // Send it (again) when nothing is in flight; beside a running
            // upload only once, only on a fast check, only past its fair time.
            var stuck = inFlight() === 0 ||
                        (!bg && inFlight() < 2 && p.ms <= UPLOAD_PROBE_FAST_MS && now - lastLaunchAt >= hedgeMs);
            if (room && stuck && attempts.length < UPLOAD_MAX_ATTEMPTS) launch();
            else if (inFlight() === 0) { finish(lastErrAnswer || netResult()); return; }
          } else {
            if (!unreachableSince) unreachableSince = now;
            downStreak++;
            if (downStreak >= REACH_DOWN_STREAK) {
              everDown = true;
              if (!bg) setServerReach(false);
            }
            if (inFlight() === 0 && now - unreachableSince >= OFFLINE_GIVE_UP_MS) { finish(netResult()); return; }
          }
          scheduleProbe(UPLOAD_PROBE_EVERY_MS);
        });
      }

      launch();
      // A recording that already saw the server unreachable checks at once.
      scheduleProbe(everDown ? 1000 : UPLOAD_PROBE_AFTER_MS);
    });
  }

  /* ───── [LATENCY] Streamed upload (ported from WhisperInk) ─────
     The take's upload starts when recording starts: each recorder chunk goes
     up as it is produced, and the Worker relays it straight into the
     ElevenLabs request it opened at the same moment (handleTranscribeStream).
     At the release only the last chunk is left to send, so the wait is for the
     transcript alone. It can only make a take faster, never lose or change it:
       - chunks[] and the crash journal are fed exactly as before; the stream
         is a copy of the same chunks, in the same order.
       - The streamed transcript is used only if the stream carried exactly the
         recording's bytes and chunks. That is checked here BEFORE the body is
         ended, and again by the Worker before it ends the upstream body.
       - Any failure except the take's deadline falls back to the ordinary
         upload of the in-memory recording (batchTranscribe), which owns the
         error semantics. The deadline stays final, exactly as for the
         ordinary upload: loud, with the recording kept for a retry.
       - A take that ends without an upload (empty, too short) cancels the
         stream mid-body, so ElevenLabs never receives a request to bill.
     Chrome/Edge only (fetch upload streaming needs HTTP/2); every other
     browser keeps the ordinary upload, untouched. */
  var streamSupport = null;
  function uploadStreamingSupported() {
    if (streamSupport !== null) return streamSupport;
    streamSupport = false;
    try {
      if (typeof ReadableStream !== "function" || typeof Request !== "function") return streamSupport;
      // The standard probe: a browser that can stream a request body reads the
      // duplex option and does NOT turn the stream into a text body.
      var duplexAccessed = false;
      var hasContentType = new Request(location.href, {
        body: new ReadableStream(),
        method: "POST",
        get duplex() { duplexAccessed = true; return "half"; },
      }).headers.has("Content-Type");
      streamSupport = duplexAccessed && !hasContentType;
    } catch (e) { streamSupport = false; }
    return streamSupport;
  }

  function streamFrameBytes(type, payload) {
    var n = payload.length;
    var out = new Uint8Array(5 + n);
    out[0] = type;
    out[1] = (n >>> 24) & 255;
    out[2] = (n >>> 16) & 255;
    out[3] = (n >>> 8) & 255;
    out[4] = n & 255;
    out.set(payload, 5);
    return out;
  }

  function streamJsonFrame(type, obj) {
    return streamFrameBytes(type, new TextEncoder().encode(JSON.stringify(obj)));
  }

  // Open the take's stream right after the recorder starts. Best-effort: when
  // streaming is off, unsupported, or fails to open, the take simply uploads
  // the ordinary way at release.
  function openTakeStream(mimeType) {
    abortTakeStream("superseded"); // never two streams: a leftover belongs to no take
    if (!streamUploadEl || !streamUploadEl.checked || streamOffReason || !uploadStreamingSupported()) return;
    if (sttPrimary() !== "elevenlabs") return; // the stream feeds ElevenLabs; another main service gets the whole take at release
    var st = {
      seq: sessionSeq, bytes: 0, chunks: 0, chain: Promise.resolve(),
      failed: "", aborted: false, controller: null, response: null,
      ctrl: (typeof AbortController !== "undefined") ? new AbortController() : null,
    };
    try {
      var body = new ReadableStream({ start: function (c) { st.controller = c; } });
      var opts = {};
      sttClientFields().forEach(function (f) { opts[f[0]] = f[1]; });
      var mime = String(mimeType || "audio/webm").replace(/ /g, "");
      opts.mime = mime;
      opts.file_name = mime.indexOf("ogg") >= 0 ? "recording.ogg" : "recording.webm";
      st.controller.enqueue(streamJsonFrame(STREAM_FRAME_OPTIONS, opts));
      // Credentials ride headers, never the URL (see CLAUDE.md, Known sharp edges).
      var headers = { "content-type": "application/octet-stream" };
      var apiKey = apiKeyEl.value.trim();
      if (apiKey) headers["x-el-key"] = apiKey;
      if (SHARED_MODE) headers["x-app-auth"] = passphraseEl.value.trim();
      st.response = fetch("/api/transcribe-stream", {
        method: "POST",
        body: body,
        duplex: "half",
        headers: headers,
        signal: st.ctrl ? st.ctrl.signal : undefined,
      });
      // A network that cannot stream (an HTTP/1.1 proxy, a dropped link)
      // rejects here, often at once: note it, and the release falls back.
      st.response.catch(function (err) {
        if (!st.failed) st.failed = "network: " + ((err && err.message) || String(err));
      });
      takeStream = st;
    } catch (e) {
      noteStreamFailure("open: " + ((e && e.message) || String(e)));
    }
  }

  // Called with each recorder chunk, right after it is pushed to chunks[].
  function takeStreamAppend(blob) {
    var st = takeStream;
    if (!st || st.failed) return;
    if (recStartedAt && Date.now() - recStartedAt > STREAM_MAX_REC_MS) {
      abandonTakeStream(st, "the take passed " + Math.round(STREAM_MAX_REC_MS / 60000) + " min");
      return;
    }
    // Chained, so the chunks go up in recorder order whatever the reads cost.
    st.chain = st.chain.then(function () {
      if (st.failed) return;
      return blob.arrayBuffer().then(function (buf) {
        if (st.failed) return;
        st.controller.enqueue(streamFrameBytes(STREAM_FRAME_AUDIO, new Uint8Array(buf)));
        st.bytes += buf.byteLength;
        st.chunks += 1;
      });
    }).catch(function (e) {
      abandonTakeStream(st, "chunk: " + ((e && e.message) || String(e)));
    });
  }

  // Cancel the body mid-stream: the Worker then aborts the ElevenLabs request
  // before it is complete, so nothing is transcribed or billed.
  function abandonTakeStream(st, reason) {
    if (!st) return;
    if (!st.failed) st.failed = reason || "abandoned";
    if (st.aborted) return;
    st.aborted = true;
    try { if (st.controller) st.controller.error(new Error(st.failed)); } catch (e) {}
    try { if (st.ctrl) st.ctrl.abort(); } catch (e) {}
  }

  function abortTakeStream(reason) {
    var st = takeStream;
    takeStream = null;
    if (st) abandonTakeStream(st, reason);
  }

  // Hand the take's stream to its finalize, sealed: a chunk arriving after the
  // recording was assembled can no longer reach the stream either.
  function claimTakeStream() {
    var st = takeStream;
    takeStream = null;
    if (!st) return null;
    if (st.seq !== sessionSeq) { abandonTakeStream(st, "stale take"); return null; }
    return st;
  }

  function noteStreamFailure(reason) {
    streamFailStreak++;
    if (streamFailStreak >= STREAM_FAIL_DISABLE && !streamOffReason) {
      streamOffReason = reason || "repeated failures";
      try { if (typeof console !== "undefined" && console.warn) console.warn("[stream] upload streaming is off until reload: " + streamOffReason); } catch (e) {}
    }
  }

  // Finish a streamed take: verify, end the body, wait for the transcript.
  // Returns a batchTranscribe-shaped result, or { fallback: reason } when the
  // ordinary upload should carry the take instead.
  async function transcribeViaStream(st, blob, blobChunks, deadlineMs, recMs) {
    try { await st.chain; } catch (e) {} // chunks queued before the seal still land
    if (st.failed) {
      abandonTakeStream(st, st.failed);
      return { fallback: st.failed };
    }
    if (st.bytes !== blob.size || st.chunks !== blobChunks) {
      abandonTakeStream(st, "the stream carried " + st.bytes + " bytes in " + st.chunks +
        " chunks, but the recording has " + blob.size + " in " + blobChunks);
      return { fallback: st.failed };
    }
    try {
      st.controller.enqueue(streamJsonFrame(STREAM_FRAME_END, { bytes: st.bytes, chunks: st.chunks, rec_ms: Math.round(recMs || 0) }));
      st.controller.close();
    } catch (e) {
      abandonTakeStream(st, "end: " + ((e && e.message) || String(e)));
      return { fallback: st.failed };
    }
    stampTake("uploadStart"); // [PERF] the audio is all up; from here it is the wait for the transcript
    startUploadTicker("Transcribing", deadlineMs);
    var timedOut = false;
    var killer = null;
    var deadline = new Promise(function (resolve, reject) {
      killer = setTimeout(function () {
        timedOut = true;
        try { if (st.ctrl) st.ctrl.abort(); } catch (e) {}
        reject(new Error("deadline"));
      }, deadlineMs);
    });
    try {
      var res = await Promise.race([st.response, deadline]);
      if (!res.ok) {
        // Any refusal is retried the ordinary way, which owns the error
        // semantics (what is retryable, what is permanent): the stream may
        // change how fast a take lands, never how it ends.
        abandonTakeStream(st, "HTTP " + res.status);
        return { fallback: st.failed };
      }
      return await Promise.race([readTranscribeResponse(res), deadline]);
    } catch (err) {
      if (timedOut) {
        abandonTakeStream(st, "deadline");
        return {
          ok: false, text: "", errKind: "timeout", retryable: true,
          error: "timed out after " + Math.round(deadlineMs / 1000) + "s",
        };
      }
      abandonTakeStream(st, "network: " + ((err && err.message) || String(err)));
      return { fallback: st.failed };
    } finally {
      if (killer) clearTimeout(killer);
      deadline.catch(function () {});
      stopUploadTicker();
    }
  }

  // One take's transcription: the streamed result when the stream held, the
  // ordinary upload of the in-memory recording otherwise. The fallback runs
  // under what is left of the SAME deadline, so a take never waits longer than
  // an ordinary upload may (hotkey.ahk's CLIP_TIMEOUT covers that cap).
  async function transcribeTake(st, blob, blobChunks, fileName, deadlineMs, recMs) {
    if (!st) {
      noteTakePath("batch", sttPrimary() !== "elevenlabs" ? "main service " + sttName(sttPrimary()) + (sttPrimary() === "scribe_v3" ? " (streams only to Scribe v2 Medical)" : " (streams only to ElevenLabs)")
        : (streamOffReason ? "streaming off until reload: " + streamOffReason : ""));
      return batchTranscribe(blob, fileName, deadlineMs, undefined, recMs);
    }
    var t0 = Date.now();
    var r = await transcribeViaStream(st, blob, blobChunks, deadlineMs, recMs);
    if (!r.fallback) {
      if (r.ok) streamFailStreak = 0;
      else if (r.errKind === "timeout") noteStreamFailure("the transcript missed the deadline");
      noteTakePath("stream", r.ok ? "" : (r.errKind || "failed"));
      return r;
    }
    noteStreamFailure(r.fallback);
    noteTakePath("stream>batch", r.fallback);
    resetTransportStamps();
    var left = Math.max(1000, deadlineMs - (Date.now() - t0));
    return batchTranscribe(blob, fileName, left, undefined, recMs);
  }

  /* ───── Real-time Audio Graph (mic → highpass → gate → script processor) ───── */
  // Screen wake lock: held from session start to delivery so iOS auto-lock
  // cannot reclaim the mic mid-dictation or suspend the page mid-upload/refine.
  // Unsupported/denied is fine — everything else still works.
  async function acquireWakeLock() {
    try {
      if (wakeLock && !wakeLock.released) return; // already held — don't stack sentinels
      if (navigator.wakeLock && navigator.wakeLock.request) {
        wakeLock = await navigator.wakeLock.request("screen");
        // iOS drops the lock on its own (not only on hide — low-power mode, system
        // events), and nothing else re-arms it until the next focus/visibility
        // event, so the screen sleeps and reclaims the mic BETWEEN takes on the
        // big-button surface. Re-acquire on release while the surface is still up
        // and visible. Gated on bigButtonActive (not wakeLockDesired) so an
        // intentional desktop release at deliverFinalText — fired while finishing
        // is still true — is not immediately undone.
        if (wakeLock && wakeLock.addEventListener) {
          wakeLock.addEventListener("release", function () {
            if (bigButtonActive() && document.visibilityState === "visible") {
              setTimeout(function () {
                if (bigButtonActive() && document.visibilityState === "visible") acquireWakeLock();
              }, 400);
            }
          });
        }
      }
    } catch (e) {}
  }
  function releaseWakeLock() {
    try { if (wakeLock) wakeLock.release(); } catch (e) {}
    wakeLock = null;
  }
  // The screen wake lock is wanted whenever letting the screen sleep would cost
  // us the mic: during a dictation, AND the whole time the phone sits on the
  // big-button surface (between push-to-talk presses). Keeping the screen awake
  // there is the load-bearing fix for "iOS keeps killing the mic" — iOS reclaims
  // the audio session on auto-lock, so preventing the lock prevents the
  // interruption, instead of only re-acquiring after the fact.
  function wakeLockDesired() {
    return recording || stopping || finishing || bigButtonActive();
  }

  // Compact audio-graph state for a silent-capture failure — turns a MIC FAIL /
  // no-speech outcome into a precise bug report (Bluetooth/HFP route, sample-rate
  // mismatch, or the iOS voice-processing / session-silence wall) instead of a
  // generic message. Reads off the (possibly retained) graph; try/catch since
  // getSettings/label may be absent.
  /* ───── [PERF] Per-take latency instrumentation ─────
     Stage stamps for one dictation, from PTT release to the clipboard. The
     point is to replace the ESTIMATED latency budget with measured numbers off
     the real work machine and network, because the later (speculative) phases
     of PERF_PLAN.md invert depending on how much of the wall clock is actually
     ElevenLabs inference versus our own transport. Wholly additive: every
     function here is try/caught and no-ops on failure, so instrumentation can
     never affect a delivery. */
  function perfNow() {
    try {
      if (typeof performance !== "undefined" && performance && performance.now) return performance.now();
    } catch (e) {}
    return Date.now();
  }

  function resetTakeTimings() {
    takeTimings = {
      start: perfNow(), release: 0, onstop: 0, uploadStart: 0,
      headers: 0, body: 0, delivered: 0,
      serverParseMs: null, serverElMs: null, serverTotalMs: null,
      bytes: 0, chunks: 0, recMs: 0, keyterms: 0,
      diarize: false, fileFormat: "", tailMs: 0,
      // [PERF] A timed-out take used to log a row of blanks — exactly the takes
      // worth diagnosing. errKind classifies the failure and deadlineMs says what
      // budget it blew, while "stage" (derived below) says how far it actually
      // got: no "headers" stamp means the response never came back, which — read
      // against an ElevenLabs request log that shows no such request — pins the
      // loss on the UPLOAD leg rather than on inference.
      errKind: "", deadlineMs: null,
      path: "", pathNote: "", // [LATENCY] stream / batch / stream>batch, and why (noteTakePath)
    };
  }

  // Stamp a stage once. First write wins: a retried/duplicated call (a second
  // F14, a finalize reached by two paths) must not move a stage backwards.
  function stampTake(key) {
    try { if (takeTimings && !takeTimings[key]) takeTimings[key] = perfNow(); } catch (e) {}
  }

  // Which path carried the take (stream / batch / stream>batch) and why, so the
  // timing log shows whether the streamed upload is actually working here.
  function noteTakePath(path, note) {
    try { if (takeTimings) { takeTimings.path = path; takeTimings.pathNote = note || ""; } } catch (e) {}
  }

  // A fallback upload is a fresh transport leg: clear the stream's stamps so
  // the timing row describes the upload that actually delivered the take.
  function resetTransportStamps() {
    try {
      if (!takeTimings) return;
      takeTimings.uploadStart = 0;
      takeTimings.headers = 0;
      takeTimings.body = 0;
      takeTimings.serverParseMs = null;
      takeTimings.serverElMs = null;
      takeTimings.serverTotalMs = null;
      takeTimings.serverHedgeMs = null;
      takeTimings.serverBackupMs = null;
      takeTimings.fallback = false;
      takeTimings.provider = "";
    } catch (e) {}
  }

  function msBetween(a, b) {
    return (a && b && b >= a) ? Math.round(b - a) : null;
  }

  // The last TRANSPORT stage stamp that actually fired. On a failure this is the
  // whole diagnosis in one word: "uploadStart" = we were still pushing bytes (or
  // waiting on a response that never came back), "headers" = the service
  // answered and the body read died, "body" = the failure is downstream of
  // transport. "delivered" is deliberately NOT in this list: the delivery exit
  // stamps it before it writes the ring, so including it would make every take
  // report "delivered" and say nothing.
  const TAKE_STAGES = ["release", "onstop", "uploadStart", "headers", "body"];
  function furthestStage(t) {
    var stage = "";
    try {
      for (var i = 0; i < TAKE_STAGES.length; i++) if (t[TAKE_STAGES[i]]) stage = TAKE_STAGES[i];
    } catch (e) {}
    return stage;
  }

  // Fold the finished take into the ring + the Advanced readout. Called from
  // the single delivery exit, so exactly one entry per take — success or loud
  // failure alike (a failure's timings are the interesting ones).
  function recordTakeTiming(outcome) {
    try {
      if (!takeTimings) return;
      var t = takeTimings;
      var entry = {
        at:       new Date().toISOString(),
        outcome:  outcome || "",
        recMs:    Math.round(t.recMs || 0),
        tailMs:   Math.round(t.tailMs || 0),
        flush:    msBetween(t.release, t.onstop),
        upload:   msBetween(t.onstop, t.uploadStart),
        service:  msBetween(t.uploadStart, t.headers),
        download: msBetween(t.headers, t.body),
        deliver:  msBetween(t.body, t.delivered),
        total:    msBetween(t.release, t.delivered),
        elMs:     t.serverElMs,
        parseMs:  t.serverParseMs,
        workerMs: t.serverTotalMs,
        kb:       Math.round((t.bytes || 0) / 1024),
        chunks:   t.chunks || 0,
        fmt:      t.fileFormat || "",
        keyterms: t.keyterms || 0,
        diarize:  Boolean(t.diarize),
        stage:    furthestStage(t),
        errKind:  t.errKind || "",
        deadline: (typeof t.deadlineMs === "number") ? t.deadlineMs : null,
        path:     t.path || "",     // [LATENCY] stream / batch / stream>batch
        // [RELIABILITY] Who transcribed it. primary = the main service this
        // device asked for (elMs is ITS wait, whatever the column is called);
        // provider = the one that answered; fallback = the Worker had to ask
        // the backup because the main one errored or stalled. hedgeMs = when
        // the backup was asked (also set when the main one then won the race),
        // backupMs = how long the backup worked.
        primary:  t.primary || "",
        provider: t.provider || "",
        fallback: Boolean(t.fallback),
        hedgeMs:  (typeof t.serverHedgeMs === "number") ? t.serverHedgeMs : null,
        backupMs: (typeof t.serverBackupMs === "number") ? t.serverBackupMs : null,
        // The speaker filter's decision on a take with 2+ voices: how many,
        // how the kept one was picked (level / words / kept-all), the loudness
        // ratio it read (0 = no reading), and how many words it cut — the field
        // data DIARIZE_LEVEL_CLEAR gets tuned on.
        spk:      (typeof t.spk === "number") ? t.spk : null,
        spkBy:    t.spkBy || "",
        spkRatio: (typeof t.spkRatio === "number") ? t.spkRatio : null,
        spkCut:   (typeof t.spkCut === "number") ? t.spkCut : null,
        // Why a stream fell back: a class of error, never a URL or body. One
        // line, bounded, so it can never break a TSV row.
        pathNote: String(t.pathNote || "").replace(/\\s+/g, " ").slice(0, 160),
        // [RELIABILITY] How many times the recording was uploaded (more than
        // once = an upload was stuck or failed and the same audio went up
        // again), and "down" when a server check failed during this take.
        attempts: (typeof t.attempts === "number") ? t.attempts : null,
        reach:    t.reach || "",
        // [RELIABILITY] (2026-11-24) press -> recorder start, and whether the
        // press had to open the mic (a fresh getUserMedia): speech before the
        // start is not in the recording. A warm mic starts in a few ms.
        startMs:  (typeof t.startMs === "number") ? Math.round(t.startMs) : null,
        micFresh: (typeof t.micFresh === "boolean") ? t.micFresh : null,
      };
      // net = what the service round trip cost us MINUS what the Worker says it
      // spent: our own network + Cloudflare overhead, the part transport work
      // could ever address.
      entry.net = (entry.service !== null && typeof entry.workerMs === "number")
        ? Math.max(0, entry.service - entry.workerMs) : null;
      try {
        var log = JSON.parse(localStorage.getItem(TIMING_LOG_KEY) || "[]");
        if (!Array.isArray(log)) log = [];
        log.unshift(entry);
        localStorage.setItem(TIMING_LOG_KEY, JSON.stringify(log.slice(0, TIMING_LOG_MAX)));
      } catch (e) {}
      // A failed take reports itself to the cloud log (no-op off shared mode).
      if (entry.errKind) queueAutoReport(entry);
      renderTimingReadout(entry);
      try {
        if (PERF_DEBUG && typeof console !== "undefined" && console.log) console.log("[perf]", entry);
      } catch (e) {}
      takeTimings = null;
    } catch (e) {}
  }

  function fmtMs(v) { return (v === null || v === undefined) ? "?" : (v + " ms"); }

  function renderTimingReadout(entry) {
    try {
      if (!timingReadoutEl) return;
      if (!entry) {
        var log = JSON.parse(localStorage.getItem(TIMING_LOG_KEY) || "[]");
        entry = (Array.isArray(log) && log.length) ? log[0] : null;
      }
      if (!entry) { timingReadoutEl.textContent = "No takes recorded yet."; return; }
      // A FAILED take's row is mostly blanks, so lead with the two fields that
      // actually diagnose it: what went wrong and how far the take got. "reached
      // uploadStart" + a timeout means the response never came back, i.e. the
      // upload leg — not ElevenLabs inference — ate the deadline.
      var head;
      if (entry.errKind) {
        head =
          "Last take FAILED: " + entry.errKind +
          " · reached " + (entry.stage || "?") +
          " · deadline " + fmtMs(entry.deadline) +
          " · uploaded " + entry.kb + " KB of a " + (entry.recMs / 1000).toFixed(1) + "s take" +
          (entry.path ? " · path " + entry.path + (entry.pathNote ? " (" + entry.pathNote + ")" : "") : "") +
          " · service " + fmtMs(entry.service) +
          (typeof entry.elMs === "number" ? " (ElevenLabs " + entry.elMs + " ms)" : " (ElevenLabs never answered)");
        var sumF = timingSummaryLine();
        timingReadoutEl.textContent = head + (sumF ? "\\n" + sumF : "");
        return;
      }
      head =
        "Last take: flush " + fmtMs(entry.flush) +
        " · upload " + fmtMs(entry.upload) +
        " · service " + fmtMs(entry.service) +
        (typeof entry.elMs === "number" ? " (" + sttName(entry.primary || "elevenlabs") + " " + entry.elMs + " ms, net " + fmtMs(entry.net) + ")" : "") +
        " · deliver " + fmtMs(entry.deliver) +
        " = " + fmtMs(entry.total) +
        "  [" + (entry.recMs / 1000).toFixed(1) + "s take, " + entry.kb + " KB, " +
        (entry.fmt || "?") + ", " + entry.keyterms + " keyterms" +
        (entry.tailMs ? ", +" + entry.tailMs + " ms tail" : "") +
        (entry.path === "stream" ? ", uploaded while dictating" : "") +
        (entry.path === "stream>batch" ? ", stream fell back (" + (entry.pathNote || "?") + ")" : "") +
        (entry.path === "batch" && entry.pathNote ? ", " + entry.pathNote : "") + "]" +
        (entry.spk
          ? "  " + entry.spk + " voices: " +
            (entry.spkBy === "level" ? "kept the loudest (" + entry.spkRatio + "× the next)"
              : entry.spkBy === "words" ? "kept the one who said the most" + (entry.spkRatio ? " (loudness " + entry.spkRatio + "×, too close to call)" : " (no loudness reading)")
              : "kept everyone (no clear pick)") +
            (entry.spkCut ? ", cut " + entry.spkCut + " word" + (entry.spkCut === 1 ? "" : "s") : "") + "."
          : "") +
        (entry.fallback
          ? "  TRANSCRIBED BY " + sttName(entry.provider).toUpperCase() + " (the backup): " + sttName(entry.primary || "elevenlabs") +
            " was given " + fmtMs(entry.hedgeMs) + ", " + sttName(entry.provider) + " took " + fmtMs(entry.backupMs) + "."
          : (entry.provider && entry.provider !== "elevenlabs" ? "  Transcribed by " + sttName(entry.provider) + "." : "") +
            (typeof entry.hedgeMs === "number" ? "  (The backup was asked at " + entry.hedgeMs + " ms; " + sttName(entry.primary || "elevenlabs") + " answered first.)" : ""));
      var sum = timingSummaryLine();
      timingReadoutEl.textContent = head + (sum ? "\\n" + sum : "");
    } catch (e) {}
  }

  // The verdict line: one glance that answers "is the lag ElevenLabs or us?"
  // without exporting the TSV. A failure whose stage never reached "headers"
  // got NO reply from the service, which — cross-checked against an ElevenLabs
  // request log that shows no such request — puts the loss on the upload leg.
  function timingSummaryLine() {
    try {
      var log = JSON.parse(localStorage.getItem(TIMING_LOG_KEY) || "[]");
      if (!Array.isArray(log) || !log.length) return "";
      var fails = 0, noReply = 0, els = [], nets = [], viaBackup = 0;
      for (var i = 0; i < log.length; i++) {
        var e = log[i] || {};
        if (e.fallback) viaBackup++;
        if (e.errKind) {
          fails++;
          if (e.stage !== "headers" && e.stage !== "body") noReply++;
        }
        if (typeof e.elMs === "number" && (!e.primary || e.primary === "elevenlabs") && !e.fallback) els.push(e.elMs);
        if (typeof e.net === "number") nets.push(e.net);
      }
      var mEl = medianOf(els), mNet = medianOf(nets);
      var out = "Last " + log.length + " take" + (log.length === 1 ? "" : "s") + ": " +
                fails + " failed" + (fails ? " (" + noReply + " with NO reply from the service)" : "");
      if (mEl !== null)  out += " · median ElevenLabs " + mEl + " ms";
      if (mNet !== null) out += " · median our network " + mNet + " ms";
      if (viaBackup) out += " · " + viaBackup + " transcribed by the backup service (main one slow or failing)";
      if (fails > 0 && noReply === fails) out += " — the failures are the UPLOAD leg, not transcription";
      return out;
    } catch (e) { return ""; }
  }

  function medianOf(a) {
    if (!a || !a.length) return null;
    var b = a.slice().sort(function (x, y) { return x - y; });
    return Math.round(b[Math.floor(b.length / 2)]);
  }

  // TSV so a shift's worth pastes straight into a spreadsheet.
  function timingLogTsv() {
    var cols = ["at","outcome","stage","errKind","deadline","total","flush","upload","service","net","elMs","parseMs","workerMs",
                "download","deliver","recMs","tailMs","kb","chunks","fmt","keyterms","diarize","path","pathNote",
                "primary","provider","fallback","hedgeMs","backupMs","spk","spkBy","spkRatio","spkCut","attempts","reach","startMs","micFresh"];
    var out = [cols.join("\\t")];
    try {
      var log = JSON.parse(localStorage.getItem(TIMING_LOG_KEY) || "[]");
      if (!Array.isArray(log)) log = [];
      for (var i = 0; i < log.length; i++) {
        var row = [];
        for (var c = 0; c < cols.length; c++) {
          var v = log[i][cols[c]];
          row.push(v === null || v === undefined ? "" : String(v));
        }
        out.push(row.join("\\t"));
      }
    } catch (e) {}
    return out.join("\\r\\n");
  }

  function micDiag() {
    try {
      var track = stream && stream.getAudioTracks ? stream.getAudioTracks()[0] : null;
      var ts = (track && track.getSettings) ? track.getSettings() : {};
      return "  [ctx:" + (audioCtx ? audioCtx.state : "none") +
             " ctxSR:" + (audioCtx ? audioCtx.sampleRate : "?") +
             " micSR:" + (ts.sampleRate || "?") +
             " rs:" + (track ? track.readyState : "none") +
             " mute:" + (track ? track.muted : "?") +
             " dev:" + ((track && track.label) ? track.label.slice(0, 30) : "?") +
             " ec:" + (echoCancelEl.checked ? "on" : "off") +
             " agc:off" +
             " gain:" + Number(micGainEl.value).toFixed(1) + "x" +
             " peak:" + maxRmsSeen.toFixed(5) +
             // The pre-capture probe fails BEFORE the per-take reset of
             // maxRmsSeen, so "peak" above is the PREVIOUS take there. Report
             // what the probe itself just measured, or the report contradicts
             // its own headline (a "delivering silence" failure that shows a
             // healthy peak sent this bug in the wrong direction for a while).
             (lastProbeRms >= 0 ? " probe:" + lastProbeRms.toFixed(5) : "") + "]";
    } catch (e) { return ""; }
  }

  // Record a silent-capture failure: compute the diag ONCE, stash it in a bounded
  // per-device ring (so the root cause can be inspected later, not just glimpsed
  // on a red screen) and console.warn it. Returns the diag string so the caller
  // can also append it to the visible status — one micDiag() call, two sinks.
  function recordMicFailure(reason, extraDiag) {
    var diag = micDiag() + (extraDiag || "");
    try {
      var log = JSON.parse(localStorage.getItem(MICFAIL_LOG_KEY) || "[]");
      if (!Array.isArray(log)) log = [];
      log.unshift({ at: new Date().toISOString(), reason: reason, diag: diag });
      localStorage.setItem(MICFAIL_LOG_KEY, JSON.stringify(log.slice(0, MICFAIL_LOG_MAX)));
    } catch (e) {}
    try { if (typeof console !== "undefined" && console.warn) console.warn("[micfail] " + reason + diag); } catch (e) {}
    return diag;
  }

  // [RELIABILITY] Does a backgrounding make the retained mic graph suspect?
  // Only where a track dies with NO event: iOS (the corpse that keeps reading
  // "live"/unmuted) and the phone surface. On the desktop (2026-11-24) a hidden
  // window is the normal state — Cerner covers it, or it is minimized — and
  // treating that as suspect re-opened the mic at EVERY press: the AutoHotkey
  // bar says RECORDING at once, the clinician talks, and the recorder started
  // only when getUserMedia answered (a second or more on a remote desktop), so
  // the first words were never recorded while the take read "Done!". A desktop
  // track that really dies says so (readyState "ended" / muted, which
  // audioGraphHealthy reads), and a silent one still trips the 2.5 s watchdog.
  function backgroundingMakesMicSuspect() {
    return isLikelyIOS() || bigButtonActive();
  }

  function audioGraphHealthy() {
    // A stale graph (e.g. restored from bfcache, device unplugged, tab slept)
    // can leave all variables set while the track is silently dead. Validate
    // the actual track so reopening the app reliably re-engages the mic.
    if (!stream || !audioCtx || audioCtx.state === "closed" || !destNode) return false;
    const track = stream.getAudioTracks()[0];
    if (!track || track.readyState !== "live") return false;
    // iOS interruptions (screen lock, Siri, calls) leave the track "live" but
    // permanently muted — that is a dead mic, rebuild from scratch.
    if (track.muted) return false;
    return true;
  }

  // Press-path corpse-mic catch (phone surface). After a NO-EVENT iOS session
  // reclaim (Low Power Mode, an idle gap, the VPIO wall after an interruption)
  // the mic — a REUSED graph or even a FRESH getUserMedia stream — can report
  // "live"/unmuted while delivering pure silence (peak:0.00000), so the take
  // would record nothing. Read analyser frames until a live floor shows: a warm
  // graph exits on frame 0 (the analyser continuously reflects the live mic —
  // NO delay to the press), a fresh live graph within a frame or two while its
  // first buffers fill (that audio isn't capturable yet anyway, so the wait can
  // never swallow speech). Only a dead mic pays the full MIC_PROBE_SETTLE_MS
  // bound. Returns true = live floor seen; false = flat silence throughout.
  // Best-effort: any internal failure returns true so the probe can never block
  // a press the rest of the pipeline vetted (the watchdog stays the backstop).
  async function probeMicAlive(settleMs) {
    try {
      if (!analyserNode || !gateBuf) return true;
      var deadline = Date.now() + (settleMs || MIC_PROBE_SETTLE_MS);
      var best = 0;
      for (;;) {
        analyserNode.getFloatTimeDomainData(gateBuf);
        var sum = 0;
        for (var i = 0; i < gateBuf.length; i++) sum += gateBuf[i] * gateBuf[i];
        var rms = Math.sqrt(sum / gateBuf.length);
        if (rms > best) best = rms;
        lastProbeRms = best; // what the DIAGNOSTIC must report, not a stale take peak
        if (rms >= MIC_PROBE_DEAD_RMS) return true;
        if (Date.now() >= deadline) return false;
        await new Promise(function (r) { setTimeout(r, MIC_PROBE_FRAME_MS); });
      }
    } catch (e) { return true; }
  }

  // Tiny mic-health pill on the big-button top row: "Mic ✓" (idle sampler saw a
  // live floor) / "Mic ⚠ rebuilding" (a corpse was detected and is being
  // rebuilt). A cue, never load-bearing — hidden whenever there is no verdict.
  function setBigMicPill(state) {
    if (!bigMicPillEl) return;
    if (!state || !bigButtonActive()) { bigMicPillEl.style.display = "none"; return; }
    bigMicPillEl.style.display = "";
    if (state === "ok") { bigMicPillEl.textContent = "Mic ✓"; bigMicPillEl.className = "ok"; }
    else if (state === "stuck") { bigMicPillEl.textContent = "Mic ⚠ press to reconnect"; bigMicPillEl.className = "bad"; }
    else { bigMicPillEl.textContent = "Mic ⚠ rebuilding"; bigMicPillEl.className = "bad"; }
  }

  // Idle mic-health sampler (big-button surface). Between takes iOS can kill the
  // retained mic with NO event while it keeps reporting "live"; the wake lock
  // reduces but does not eliminate it. One analyser frame every few seconds
  // while idle + visible catches the corpse BEFORE the next press: rebuild is
  // free while nobody is speaking, and the pill shows the verdict. Cue +
  // proactive heal only — the press-path probe and the watchdog stay the
  // load-bearing guards. Fully try/caught; must never break anything.
  let micIdleTimer = null;
  let micIdleDeadFrames = 0;
  let micIdleHeals = 0;        // consecutive idle rebuilds with no live frame since
  let micIdleGaveUp = false;   // the "press to reconnect" state was already announced
  // Returning to the app, or a press that proved the mic alive, earns a fresh
  // heal budget: the give-up state is about not grinding in the background, and
  // it must never persist once there is reason to think the mic is back.
  function resetMicIdleHeal() {
    micIdleDeadFrames = 0;
    micIdleHeals = 0;
    micIdleGaveUp = false;
  }
  function micIdleSample() {
    try {
      if (!bigButtonActive() || document.visibilityState !== "visible") return;
      if (recording || stopping || finishing || startInFlight) { micIdleDeadFrames = 0; return; } // sessions own the mic (a starting one too); the watchdog covers them
      if (!analyserNode || !gateBuf || !audioGraphHealthy()) { micIdleDeadFrames = 0; setBigMicPill(""); return; } // cold or mid-rebuild: no verdict
      analyserNode.getFloatTimeDomainData(gateBuf);
      var sum = 0;
      for (var i = 0; i < gateBuf.length; i++) sum += gateBuf[i] * gateBuf[i];
      if (Math.sqrt(sum / gateBuf.length) >= MIC_PROBE_DEAD_RMS) {
        micIdleDeadFrames = 0;
        micIdleHeals = 0;    // a live frame means the graph is good again
        micIdleGaveUp = false;
        setBigMicPill("ok");
        return;
      }
      micIdleDeadFrames++;
      if (micIdleDeadFrames >= MIC_IDLE_DEAD_COUNT) {
        micIdleDeadFrames = 0;
        // Bounded: repeated teardowns do not get the mic back from iOS, and they
        // degrade the audio session further. Past the cap, stop healing and say
        // plainly that a press is the way back (a user gesture is treated far
        // more favourably by iOS than our background re-acquire).
        if (micIdleHeals >= MIC_IDLE_HEAL_MAX) {
          setBigMicPill("stuck");
          if (!micIdleGaveUp) {
            micIdleGaveUp = true;
            setStatus("Microphone is not responding between takes — press the button to reconnect it. Nothing has been lost.", "warn");
          }
          return;
        }
        micIdleHeals++;
        setBigMicPill("dead");
        audioSuspect = true; // the retained graph is a corpse — force a true rebuild
        // No external releaseAudio(): audioSuspect makes ensureAudio tear down and
        // rebuild internally, and an extra teardown here would supersede a build
        // another resume handler may already have in flight.
        tryWarmOnLoad(); // warmWithRetry path: visible warn status if it keeps failing
      }
    } catch (e) {}
  }

  // Fire the mid-dictation interruption alarm IFF the AudioContext is still
  // non-running and has been for longer than the grace — the deferred re-check
  // armed by onstatechange. Loud and never auto-cleared (a real interruption
  // dropped audio); a blip that already recovered to "running" is a no-op.
  function maybeAlarmCtxInterrupted() {
    if (!recording || stopping || micAlarmFired) return;
    if (!audioCtx || audioCtx.state === "running") return;
    if (!ctxNotRunningSince || Date.now() - ctxNotRunningSince <= CTX_INTERRUPT_GRACE_MS) return;
    micAlarmFired = true;
    setMicPill("fail");
    micAlarmBeep();
    setStatus("⚠ AUDIO INTERRUPTED — the mic was taken over (call/Siri/another app). Stop and redictate.", "err");
  }

  // THE STUCK-REBUILD BUG (2026-09). ensureAudio was re-entrant, and an iOS
  // resume fires pageshow + visibilitychange + focus in quick succession, each
  // calling tryWarmOnLoad -> warmWithRetry -> ensureAudio. Three builds then ran
  // CONCURRENTLY: each called releaseAudio() and awaited its own getUserMedia,
  // and because releaseAudio() can only stop the stream already ASSIGNED to the
  // module variable, the streams still in flight were never stopped. Two (or
  // three) live getUserMedia streams on one iOS input is precisely the state
  // where iOS hands the audio session to ONE of them and the others deliver
  // digital silence forever — so the surviving analyser read exact zeros while
  // the track still reported live/unmuted and the context still read running.
  // The corpse probe then declared the mic dead, forced ANOTHER rebuild, leaked
  // ANOTHER stream, and the "Mic ⚠ rebuilding" pill stuck permanently (only an
  // app relaunch, which drops every leaked stream, cleared it).
  //
  // Fix, two parts:
  //   (1) COALESCE — concurrent callers share one in-flight build instead of
  //       starting their own, so a resume can never open two streams.
  //   (2) INVALIDATE — releaseAudio() bumps audioBuildSeq, so a build whose
  //       getUserMedia resolves after it was superseded stops the stream it just
  //       acquired rather than assigning it and leaking the old one.
  // Together these make "rebuild the graph" idempotent under any event storm.
  let audioBuildPromise = null;
  let audioBuildSeq = 0;
  function ensureAudio() {
    if (audioBuildPromise) return audioBuildPromise; // join the build already running
    var token = { abandoned: false };
    var p = buildAudioGraph().catch(function (err) {
      // "Superseded" is not a failure the CALLER should see: whatever tore the
      // graph down wants one too, and a caller that swallows this rejection
      // would go on to record with no audio graph at all. Try once more, now
      // that the superseding teardown has settled — unless ensureAudioWithin
      // gave up on this build: its retry would tear down the newer build that
      // superseded it.
      if (!token.abandoned && err && /superseded/.test(String((err && err.message) || err))) return buildAudioGraph();
      throw err;
    });
    p.micBuildToken = token;
    audioBuildPromise = p;
    // Clear the latch on BOTH outcomes, and swallow nothing: callers still see
    // the rejection (startRecording's retry loop and warmWithRetry depend on it).
    // Only THIS build's latch: a build abandoned by ensureAudioWithin may settle
    // long after a newer one took the latch, and must not clear that one.
    p.then(
      function () { if (audioBuildPromise === p) audioBuildPromise = null; },
      function () { if (audioBuildPromise === p) audioBuildPromise = null; }
    );
    return p;
  }

  // [RELIABILITY] ensureAudio with a deadline, for the press path (2026-11-24).
  // On timeout it rejects with a MicStartTimeout error and LETS GO of the build
  // (the latch is cleared), so the next press asks the mic afresh instead of
  // joining a getUserMedia that may never answer. The abandoned call is not
  // stopped: if it does answer (the clinician clicked Allow), its stream becomes
  // the warm graph — unless a newer build has started, whose release() bumps
  // audioBuildSeq, and then the late stream is stopped (the leak guard).
  function ensureAudioWithin(ms) {
    var p = ensureAudio();
    return new Promise(function (resolve, reject) {
      var done = false;
      var timer = setTimeout(function () {
        if (done) return;
        done = true;
        if (p.micBuildToken) p.micBuildToken.abandoned = true;
        if (audioBuildPromise === p) audioBuildPromise = null;
        var err = new Error("the microphone did not answer within " + Math.round(ms / 1000) + " s");
        err.name = "MicStartTimeout";
        reject(err);
      }, ms);
      p.then(function (v) { if (done) return; done = true; clearTimeout(timer); resolve(v); },
             function (e) { if (done) return; done = true; clearTimeout(timer); reject(e); });
    });
  }

  async function buildAudioGraph() {
    // After ANY backgrounding the existing graph is suspect on iOS: the track can
    // be dead while still reporting readyState "live"/unmuted, so the reuse fast
    // path below would hand back a corpse that records silence. Skip it and force
    // a full rebuild — a fresh getUserMedia track is genuinely live.
    if (!audioSuspect && audioGraphHealthy()) {
      if (audioCtx.state === "suspended") {
        try { await audioCtx.resume(); } catch (e) {}
      }
      if (audioCtx.state === "running") {
        setMicPill(recording ? "rec" : "ready");
        audioReused = true; // healthy-reuse fast path — the press-path probe verifies the mic isn't a corpse
        return true;
      }
      // Context exists but will not run — fall through and rebuild from scratch.
    }

    releaseAudio();
    // Stamp AFTER our own release (which bumps the seq) so we don't invalidate
    // ourselves; any LATER release/rebuild bumps it again and supersedes us.
    const myBuild = ++audioBuildSeq;
    audioSuspect = false; // cleared by the rebuild we are about to do
    audioReused = false;  // a fresh getUserMedia below is genuinely live — no probe needed

    const freshStream = await navigator.mediaDevices.getUserMedia({
      audio: {
        channelCount: 1,
        echoCancellation: echoCancelEl.checked,
        noiseSuppression: noiseSuppressEl.checked,
        autoGainControl: false, // fixed off (the toggle was retired 2026-11-21): browser AGC can pump and mask a dying mic
        sampleRate: 48000,
      },
    });
    // Superseded while iOS was handing the mic back: STOP what we just acquired.
    // Assigning it would leave two live streams on one input — the silent-corpse
    // state this whole guard exists to prevent.
    if (myBuild !== audioBuildSeq) {
      try { freshStream.getTracks().forEach(function (t) { t.stop(); }); } catch (e) {}
      throw new Error("audio graph rebuild superseded");
    }
    stream = freshStream;
    micOpenCount++; // a take whose press saw this count change had to open the mic
    if (!micEverGranted) {
      micEverGranted = true; // enables the iOS re-warm fallback in tryWarmOnLoad
      saveSettingsNow();     // persisted (micGranted): a relaunched iOS PWA re-warms at boot
    }

    const micTrack = stream.getAudioTracks()[0];
    if (micTrack) {
      micTrack.addEventListener("mute", () => {
        // iOS interruptions (Siri, calls, app switches) mute the track without
        // ending it. Mid-dictation the watchdog handles it loudly; while idle,
        // self-heal so the next dictation does not start on a dead mic. The
        // delay lets transient mutes (iOS often unmutes on its own) pass.
        if (recording || stopping || startInFlight) return;
        setTimeout(() => {
          if (!recording && !stopping && !startInFlight && !audioGraphHealthy() &&
              document.visibilityState === "visible") {
            releaseAudio();
            tryWarmOnLoad();
          }
        }, 1200);
      });
      micTrack.addEventListener("ended", () => {
        // OS/device revoked the mic (sleep, unplug, Citrix audio drop).
        if (recording && !sessionFinalized) {
          micAlarmFired = true;
          setMicPill("fail");
          micAlarmBeep();
          setStatus("⚠ Microphone was disconnected mid-dictation — check the device before trusting this text.", "err");
        } else {
          setMicPill("off");
        }
      });
    }

    audioCtx = new (window.AudioContext || window.webkitAudioContext)();
    if (audioCtx.state === "suspended") {
      try { await audioCtx.resume(); } catch (e) {}
    }
    // Detect a mid-dictation interruption: iOS fires statechange when Siri / a
    // call / another app takes the audio session ("suspended" or "interrupted").
    // The 30ms watchdog catches it too, but the event fires even when the gate
    // timer is being throttled. DON'T alarm on the first transition — iOS emits
    // spurious interrupted->running blips that drop no audio, and instant-firing
    // turned those into failed dictations (the mic-stability regression). Stamp
    // the start of the non-running window and only alarm if it persists past the
    // grace (re-checked here AND by the watchdog); never auto-clear a real one.
    audioCtx.onstatechange = () => {
      if (!audioCtx) return;
      if (audioCtx.state === "running") { ctxNotRunningSince = 0; return; }
      if (!recording || stopping || micAlarmFired || Date.now() - recStartedAt <= 200) return;
      if (!ctxNotRunningSince) ctxNotRunningSince = Date.now();
      setTimeout(maybeAlarmCtxInterrupted, CTX_INTERRUPT_GRACE_MS + 30);
    };
    // Diagnostic (one-time): surface the true hardware sample rate so a stealth
    // hardware-rate surprise is never invisible.
    if (!window.__srLogged) {
      window.__srLogged = true;
      try {
        var msg = "[audio] AudioContext sampleRate = " + audioCtx.sampleRate + " Hz";
        if (audioCtx.sampleRate !== 48000) console.warn(msg + " — not 48000; verify capture"); else console.log(msg);
      } catch (e) {}
    }

    const source = audioCtx.createMediaStreamSource(stream);

    // Makeup gain right at the head of the graph, BEFORE the analyser, so a
    // quiet mic is boosted for the recording AND for the trace/watchdog alike.
    // Placed pre-analyser deliberately: it lifts a low-but-real signal above
    // the flatline threshold, while a truly DEAD mic (zero samples) stays zero
    // (gain × 0 = 0) — so it never masks a dead mic.
    micGainNode = audioCtx.createGain();
    micGainNode.gain.value = Number(micGainEl.value) || 1;

    hpFilter = audioCtx.createBiquadFilter();
    hpFilter.type = "highpass";
    hpFilter.frequency.value = HIGHPASS_HZ;
    hpFilter.Q.value = 0.707;

    analyserNode = audioCtx.createAnalyser();
    analyserNode.fftSize = 1024;

    destNode = audioCtx.createMediaStreamDestination();

    // The graph (2026-11-21 — no noise gate, no look-ahead delay):
    //
    //   mic -> makeup gain -> high-pass -> destNode   (what MediaRecorder records)
    //                                  \-> analyserNode (read-only: trace, speech
    //                                                    light, watchdog, probe)
    //
    // Everything the mic hears is recorded; nothing is cut by level. The
    // analyser is a read-only leaf, exactly as before, so the flatline
    // watchdog, the corpse probe, maxRmsSeen and the coverage baseline keep
    // their meaning.
    source.connect(micGainNode);
    micGainNode.connect(hpFilter);
    hpFilter.connect(analyserNode);
    hpFilter.connect(destNode);

    gateBuf = new Float32Array(analyserNode.fftSize);
    gateIsOpen = false;
    gateLastOpen = 0;

    if (gateTimer) clearInterval(gateTimer);
    gateTimer = setInterval(() => {
      if (!analyserNode || !audioCtx) return;

      analyserNode.getFloatTimeDomainData(gateBuf);
      let sum = 0;
      for (let i = 0; i < gateBuf.length; i++) sum += gateBuf[i] * gateBuf[i];
      const rms = Math.sqrt(sum / gateBuf.length);

      // Live recording feedback: visible only while capturing (gateIsOpen is
      // updated just below, so the displayed state lags one tick — imperceptible).
      if (recording && !stopping) {
        showRecFeedback(true);
        updateRecFeedback(rms);
      } else if (recFeedbackOn && !recording) {
        showRecFeedback(false);
      }

      // Speech detector (read-only: it mutes nothing).
      const openT  = SPEECH_OPEN_RMS;
      const closeT = SPEECH_CLOSE_RMS;
      const now    = audioCtx.currentTime;

      if (!gateIsOpen) {
        if (rms > openT) {
          gateIsOpen = true;
          gateLastOpen = now;
        }
      } else {
        if (rms > closeT) {
          gateLastOpen = now;
        } else if (now - gateLastOpen > HOLD_SECONDS) {
          gateIsOpen = false;
        }
      }

      // Speaker-filter loudness evidence (diarized takes only). Kept through the
      // capture tail too (stopping), since the recorder is still writing then.
      if (recording && takeLevels && takeLevels.t.length < LEVEL_TRACE_MAX) {
        takeLevels.t.push(Date.now() - takeLevels.t0 + takeLevels.offsetMs);
        takeLevels.v.push(rms);
      }

      // Recording health watchdog: catch the "dictated into a dead mic"
      // disaster while it is happening, not after.
      if (recording && !stopping) {
        const nowMs = Date.now();
        if (rms > maxRmsSeen) maxRmsSeen = rms;
        if (rms > openT) speechDetected = true;

        // Coverage bookkeeping for the truncation guard (gateIsOpen was updated
        // just above, so this tick's state is current). Dead-band time — signal
        // present but below the speech level — is logged for diagnosis (a very
        // quiet mic), never used to warn.
        if (gateIsOpen) { gateOpenMs += 30; lastGateOpenAtMs = nowMs; }
        else if (rms >= FLATLINE_RMS && rms < openT) deadBandMs += 30;

        const track = stream && stream.getAudioTracks ? stream.getAudioTracks()[0] : null;
        const trackDead = !track || track.readyState !== "live";
        if (track && track.muted) {
          if (!mutedSince) mutedSince = nowMs;
        } else {
          mutedSince = 0;
        }

        // A suspended/interrupted AudioContext mid-dictation freezes the
        // analyser at its last buffer (the spec says it returns the same data),
        // so the flatline check below goes blind on stale non-zero peaks. Track
        // how long the context has been non-running so a SUSTAINED interruption
        // still alarms, while a transient iOS blip that snaps back to "running"
        // within the grace does not kill a healthy take.
        if (audioCtx && audioCtx.state !== "running") {
          if (!ctxNotRunningSince) ctxNotRunningSince = nowMs;
        } else {
          ctxNotRunningSince = 0;
        }

        if (!micAlarmFired) {
          const flatline = nowMs - recStartedAt > 2500 && maxRmsSeen < FLATLINE_RMS;
          const mutedLong = mutedSince && nowMs - mutedSince > 1500;
          const ctxDead = ctxNotRunningSince && nowMs - ctxNotRunningSince > CTX_INTERRUPT_GRACE_MS &&
                          nowMs - recStartedAt > 200;
          if (trackDead || mutedLong || flatline || ctxDead) {
            micAlarmFired = true;
            setMicPill("fail");
            micAlarmBeep();
            setStatus((ctxDead
              ? "⚠ AUDIO INTERRUPTED — the mic was taken over (call/Siri/another app). Stop and redictate."
              : "⚠ MIC NOT CAPTURING — no audio signal detected. Stop, check the microphone, then redictate.") + recordMicFailure(ctxDead ? "ctx-interrupted" : "no-capture-flatline"), "err");
          }
        }
      }
    }, 30);

    return true;
  }

  function releaseAudio() {
    // Invalidate any build still awaiting getUserMedia: it must stop the stream
    // it acquires instead of assigning it over the teardown we are doing here.
    audioBuildSeq++;
    if (gateTimer) { clearInterval(gateTimer); gateTimer = null; }
    if (audioCtx) { audioCtx.close().catch(() => {}); }
    if (stream) { for (const track of stream.getTracks()) track.stop(); }
    stream = null; audioCtx = null; micGainNode = null; hpFilter = null; analyserNode = null;
    destNode = null; gateBuf = null; gateIsOpen = false;
    setMicPill("off");
  }

  async function tryWarmOnLoad() {
    try {
      if (navigator.permissions && navigator.permissions.query) {
        const st = await navigator.permissions.query({ name: "microphone" });
        if (st && st.state) onMicPermission(st.state, false);
        if (st.state === "granted") warmWithRetry(0);
        return;
      }
    } catch (e) {}
    // iOS Safari has no Permissions API entry for the microphone — the query
    // above throws, which used to make every re-warm path a silent no-op on
    // iOS. If this device held the mic before (micEverGranted persists as the
    // micGranted settings field, so PWA relaunches count), re-acquiring is
    // prompt-free — re-warm anyway: iOS interruptions routinely kill the
    // track while the page is hidden, and this is what re-engages it.
    if (micEverGranted) warmWithRetry(0);
  }

  // [RELIABILITY] The browser's microphone permission, watched and SAID
  // (2026-11-24; the owner: "issues with dropping mic permission"). Chrome's
  // "Allow this time" grant expires after 16 h, on a reload or a discarded tab,
  // and after 5 min hidden while the mic is not in use; a wiped remote-desktop
  // profile starts over at every login. The warm path used to do nothing at all
  // when the permission was not "granted", so the first sign was a press that
  // hung on a prompt nobody saw. Now a change is said while idle, with the fix.
  async function watchMicPermission() {
    if (micPermWatched) return;
    micPermWatched = true;
    try {
      if (!navigator.permissions || !navigator.permissions.query) return;
      var st = await navigator.permissions.query({ name: "microphone" });
      if (!st) return;
      var changed = function () { onMicPermission(st.state, false); };
      if (st.addEventListener) st.addEventListener("change", changed); else st.onchange = changed;
      onMicPermission(st.state, true);
    } catch (e) {}
  }

  function onMicPermission(state, atBoot) {
    var prev = micPermState;
    micPermState = String(state || "");
    if (prev === micPermState) return;
    // Never over a take's own status: the press path says what happened to it.
    if (recording || stopping || finishing || startInFlight || recovering) return;
    if (micPermState === "denied") {
      setMicPill("off");
      setStatus("The microphone is BLOCKED for this site — dictation cannot record. " +
        (isLikelyIOS()
          ? "Allow it in Settings → Safari → Microphone (or the aA menu → Website Settings), then reload."
          : "Open the site settings (the icon at the left of the address/title bar), set Microphone to Allow, then press again."), "err");
    } else if (micPermState === "prompt") {
      if (isLikelyIOS()) {
        // Safari's default "Ask" reads "prompt" at every launch: not news, and
        // a warning on every launch would teach the warning away.
      } else if (!micEverGranted) {
        if (statusIsBootHint) setStatus("Press record once and allow the microphone when the browser asks.", "");
      } else {
        setStatus("The microphone permission has lapsed — the next press will ASK for it. Answer the browser's prompt with Allow" +
          (isLikelyIOS() ? "" : " (choose Allow on every visit, not just this time)") + ".", "warn");
      }
    } else if (micPermState === "granted" && (prev === "prompt" || prev === "denied")) {
      setStatus("Microphone allowed — ready to dictate.", "");
      tryWarmOnLoad();
    }
  }

  // iOS hands the audio session back late after foregrounding: a getUserMedia
  // issued immediately on return can fail and then succeed moments later. A
  // single silent attempt leaves a cold mic until the next manual press, so
  // retry on a short backoff before giving up (loudly).
  let warmRetryTimer = null;
  function warmWithRetry(attempt) {
    // Never while a take is starting: a rebuild then would tear down the graph
    // the take is about to record from (the start owns the mic until it records).
    if (recording || stopping || startInFlight) return;
    if (warmRetryTimer) { clearTimeout(warmRetryTimer); warmRetryTimer = null; }
    ensureAudio().catch(() => {
      if (attempt >= 4) {
        if (micEverGranted) setStatus("Microphone did not re-engage after returning — tap Start and it will reconnect.", "warn");
        return;
      }
      // iOS hand-back timing is variable (longer after a call/Siri/a long lock),
      // so keep retrying on a widening backoff (~700ms..5s, ~14s total) before
      // giving up — a single quick attempt left the mic cold until a manual press.
      warmRetryTimer = setTimeout(() => {
        warmRetryTimer = null;
        if (document.visibilityState === "visible") warmWithRetry(attempt + 1);
      }, attempt === 0 ? 700 : Math.min(1500 * attempt, 5000));
    });
  }

  /* ───── Stream Audio & Run WebSocket Session ───── */
  function clearSessionTimers() {
    if (connectTimer)       { clearTimeout(connectTimer);       connectTimer = null; }
    if (tailTimer)          { clearTimeout(tailTimer);          tailTimer = null; }
    if (finalDeadlineTimer) { clearTimeout(finalDeadlineTimer); finalDeadlineTimer = null; }
    if (quietTimer)         { clearTimeout(quietTimer);         quietTimer = null; }
    if (stopTailTimer)      { clearTimeout(stopTailTimer);      stopTailTimer = null; }
    if (reachTimer)         { clearTimeout(reachTimer);         reachTimer = null; }
  }

  // [RELIABILITY] One start at a time, and the start is visible to the release
  // paths (2026-11-23). Acquiring the mic can take a moment (a fresh
  // getUserMedia after the window was hidden), and during it there is no
  // recorder yet: an F14 arriving then used to read as "idle" and be dropped,
  // so the take began after the last F14 — a mic nobody was holding — and a
  // second press could start a second, overlapping take.
  //
  // Each press first asks the browser to wake a suspended AudioContext with
  // the press's OWN user activation (2026-11-23, "now mic isn't working" right
  // after a reload). A page that has had no click yet gets its boot warm-up's
  // context suspended, and Chrome leaves that resume() PENDING, not rejected:
  // without this every press joined the stuck warm-up and the mic start ran
  // out its deadline. The call is unawaited; the bounded waits below decide.
  async function startRecording() {
    if (recording || stopping || finishing || startInFlight) return;
    try { if (audioCtx && audioCtx.state === "suspended") audioCtx.resume().catch(function () {}); } catch (e) {}
    startInFlight = true;
    updatePhoneChrome(); // the phone's button shows the start (busy), not the idle record dot
    // The pinned band says when a press is still waiting for the mic (not
    // recording yet). A warm mic starts in a few ms: the short delay keeps
    // that from flickering the band amber on every press.
    const bandStartTimer = setTimeout(function () {
      if (startInFlight && !recording) setBandStarting(true);
    }, BAND_STARTING_AFTER_MS);
    try {
      await startRecordingWork();
    } catch (err) {
      // [RELIABILITY] (2026-11-24) Every press ENDS: an exception before the
      // recorder ran used to end the press with no outcome at all — no
      // sentinel, no beep, nothing — while the AutoHotkey bar waited 165 s.
      // Nothing was recorded, so this is the loud pre-capture failure.
      try { if (mediaRecorder && mediaRecorder.state !== "inactive" && !recording) mediaRecorder.stop(); } catch (e) {}
      if (recording && stopRequested) { stopRequested = false; try { stopRecording(); } catch (e) {} } // the release already came
      if (!recording) {
        try { if (!bigButtonActive()) releaseWakeLock(); } catch (e) {}
        try { sessionFinalized = true; } catch (e) {}
        try { await writeSentinel(); } catch (e) {}
        setStatus("Recording did NOT start — internal error (" + String((err && err.message) || err).slice(0, 120) +
          "). Nothing was recorded; press again, and reload the page if it repeats." + recordMicFailure("start-crashed"), "err");
        failBeep();
      }
    } finally {
      clearTimeout(bandStartTimer);
      startInFlight = false;
      setBandStarting(false);
      updatePhoneChrome();
    }
  }

  // The record band's "the mic is starting" face (2026-12-05): amber, and its
  // words say it is NOT recording yet. Purely presentational — recording,
  // the title and the window wash are untouched (the AutoHotkey bar reads REC
  // from the title only once the recorder runs).
  function setBandStarting(on) {
    try {
      if (on) {
        recordBtn.classList.add("starting");
        recordBtn.textContent = "Mic starting — wait";
      } else if (recordBtn.classList.contains("starting")) {
        recordBtn.classList.remove("starting");
        if (!recording) recordBtn.textContent = "Start recording";
      }
    } catch (e) {}
  }

  // A press that arrives while the mic is still starting AND after that take's
  // release was latched: the person is holding again before anything was
  // recorded, so the take that is starting becomes this press's take (the
  // latched stop is undone). Ignoring it lost the dictation (2026-11-23).
  // Returns true when it took the take over.
  function resumeStartingTake() {
    if (!startInFlight || !stopRequested) return false;
    stopRequested = false;
    pressStartedAt = Date.now();
    pressEndedAt = 0;
    return true;
  }

  async function startRecordingWork() {
    if (recording || stopping || finishing) return;
    // A new press: the last click's "Too short" leaves the title NOW — the
    // title must never show an earlier take's outcome as this press's.
    if (lastStatusMark === "tap") { lastStatusMark = ""; applyWindowState(); }
    if (recovering) {
      // A saved recording is being re-uploaded and is about to write its note
      // and the clipboard: a take started now would race both. Refuse LOUDLY
      // (like every pre-capture refusal) — nothing is recorded, nothing lost.
      await writeSentinel();
      setStatus("Recording did NOT start — the saved recording is still being retried (nothing was lost). Dictate again when it finishes.", "err");
      failBeep();
      return;
    }
    blurEditingNote(); // a note mid-edit is saved before the take (it may add to it) — desktop cards too
    // [RELIABILITY] This take starts with a clean connection verdict (a failed
    // hand Retry can leave "unreachable" behind, which would put OFFLINE in the
    // title of a healthy take), its press time (a slow mic start must not make
    // a held press read as a click), and the background rescue's upload stops
    // so the live take has the connection to itself.
    serverUnreachable = false;
    reachDownStreak = 0;
    pressStartedAt = Date.now();
    pressEndedAt = 0;
    takeStartLagMs = 0;
    recorderStopLost = false;
    pendingCopyText = ""; pendingCopyUntil = 0; // a held failed copy never lands over a newer take
    if (rescueCancel) { try { rescueCancel(); } catch (e) {} }
    stopRequested = false;
    pendingStart = false;
    // Zero the capture peak + probe reading UP FRONT, not just in the per-take
    // reset further down: every pre-capture failure path (mic unavailable, the
    // corpse probe, no graph) reports micDiag and returns BEFORE that reset, so
    // leaving them stale made a "the mic is delivering silence" failure print
    // the PREVIOUS take's healthy peak right next to it.
    maxRmsSeen = 0;
    lastProbeRms = -1;
    // Snapshot the desktop's presence NOW: the delivery cue at the end needs to
    // know whether a missing desktop is the expected situation or a surprise.
    desktopKnownAtStart = joinedSessionCode ? desktopPresent : null;
    // A direct start supersedes any armed queued start (the timer would no-op
    // against recording=true anyway, but a dead handle must not linger where
    // the release guards read it).
    if (pendingStartTimer) { clearTimeout(pendingStartTimer); pendingStartTimer = null; }

    // Credential check. Batch uploads to ElevenLabs Scribe v2 and needs an
    // ElevenLabs key; in shared mode the passphrase covers it.
    const apiKey      = apiKeyEl.value.trim();        // ElevenLabs (batch)
    const shared      = SHARED_MODE && passphraseEl.value.trim();
    const needEleven  = true;
    let missing = null;
    if (!shared) {
      if (needEleven && !apiKey) missing = SHARED_MODE ? "pass" : "eleven";
    }
    if (missing) {
      await writeSentinel();
      if (authSectionEl) authSectionEl.open = true; // surface the collapsed credentials box
      setBigSettingsVisible(true); // the big-button layout hides it otherwise
      if (missing === "pass") {
        setStatus("Enter the shared passphrase first.", "err");
        passphraseEl.focus();
      } else {
        setStatus("Enter your ElevenLabs API key first.", "err");
        apiKeyEl.focus();
      }
      failBeep();
      return;
    }

    try { saveSettingsNow(); } catch (e) {} // storage full must never be what stops a dictation

    // The press path must survive iOS's late audio-session hand-back. After a
    // backgrounding, audioSuspect forces a fresh getUserMedia, and on the FIRST
    // press back in the app that getUserMedia can fail and then succeed moments
    // later — without a retry here that press died with "Microphone unavailable"
    // (the "mic won't engage after returning" regression). Retry briefly; a real
    // permission denial fails fast (retrying won't change it).
    // [RELIABILITY] The whole mic start has ONE deadline (MIC_START_TIMEOUT_MS,
    // 2026-11-24): a getUserMedia that never answers ends this press loud
    // instead of wedging every press after it.
    takeMicOpenAtPress = micOpenCount;
    const micStartDeadline = Date.now() + MIC_START_TIMEOUT_MS;
    const slowMicTimer = setTimeout(function () {
      if (startInFlight && !recording) setStatus("Starting the microphone…", "");
    }, 400);
    let audioErr = null;
    try {
      for (let attempt = 0; attempt < 3; attempt++) {
        try {
          await ensureAudioWithin(Math.max(250, micStartDeadline - Date.now()));
          audioErr = null;
          break;
        } catch (e) {
          audioErr = e;
          if (e && (e.name === "NotAllowedError" || e.name === "SecurityError" || e.name === "MicStartTimeout")) break;
          if (Date.now() >= micStartDeadline - 250) break;
          if (attempt < 2) await new Promise(function (r) { setTimeout(r, 350); });
        }
      }
    } finally {
      clearTimeout(slowMicTimer);
    }
    if (audioErr) {
      await writeSentinel();
      setMicPill("fail");
      // Name the fix, not just the error: "Permission denied" on its own left
      // the clinician with nothing to do.
      var micErrName = audioErr && audioErr.name ? String(audioErr.name) : "";
      var onIos = isLikelyIOS();
      if (micErrName === "MicStartTimeout") {
        setStatus("The microphone did NOT start — nothing was recorded (no answer from the mic after " +
          Math.round(MIC_START_TIMEOUT_MS / 1000) + " s). " +
          (micPermState === "prompt"
            ? "The browser is ASKING for microphone permission: answer its prompt in this window with Allow" + (onIos ? "" : " (choose Allow on every visit, not just this time)") + ", then press again."
            : "If the browser is showing a microphone prompt in this window, choose Allow; otherwise check the mic or headset. Then press again.") +
          recordMicFailure("mic-start-timeout"), "err");
        failBeep();
        return;
      }
      var micFix = (micErrName === "NotAllowedError" || micErrName === "SecurityError")
        ? (onIos
          ? " Allow the microphone for this site — on iPhone: Settings → Safari → Microphone (or the aA menu → Website Settings), then reload this page."
          : " The microphone is BLOCKED for this site — open the site settings (the icon at the left of the address/title bar), set Microphone to Allow, then press again.")
        : (micErrName === "NotFoundError" ? " No microphone was found — check the device/Bluetooth headset, then press again."
        : " Close any other app using the mic, then press again.");
      setStatus("Microphone unavailable: " + (audioErr && audioErr.message ? audioErr.message : audioErr) + "." + micFix, "err");
      failBeep();
      return;
    }
    // Phone corpse-mic catch — EVERY press on the big-button surface (not just
    // reused graphs: between takes the corpse guard sets audioSuspect, so most
    // phone presses are FRESH graphs — and a fresh post-interruption iOS stream
    // can itself be silent, the VPIO wall the echo-cancellation toggle did not
    // fix). A live mic costs ~0 ms (frame-0 exit); a dead one gets ONE forced
    // rebuild + re-probe, and if it is STILL dead the press fails LOUD **before
    // capture** — never show REC on a mic that is provably delivering silence
    // (the clinician would dictate the whole take into a corpse and lose it to
    // the watchdog after the fact).
    if (bigButtonActive()) {
      let micAlive = await probeMicAlive();
      if (!micAlive) {
        audioSuspect = true; // skip the healthy-reuse fast path — force a true rebuild
        // No explicit releaseAudio() here: audioSuspect already makes ensureAudio
        // tear down and rebuild internally, and an extra external teardown only
        // supersedes builds that other resume handlers may have in flight.
        try { await ensureAudioWithin(Math.max(1000, micStartDeadline - Date.now())); } catch (e) {}
        // A rebuild that could not produce a graph must fail LOUD rather than
        // fall through — probeMicAlive treats a missing analyser as "alive"
        // (fail-safe for a cold graph), which would otherwise start a take with
        // no capture path at all.
        if (!analyserNode || !audioCtx) {
          await writeSentinel();
          setMicPill("fail");
          setBigMicPill("dead");
          setStatus("MIC NOT AVAILABLE — the audio graph could not be rebuilt, so recording did NOT start (nothing was lost). Press again; if it repeats, relaunch the app." + recordMicFailure("precapture-no-graph"), "err");
          failBeep();
          return;
        }
        micAlive = await probeMicAlive(MIC_PROBE_REBUILD_SETTLE_MS);
      }
      if (!micAlive) {
        await writeSentinel();
        setMicPill("fail");
        setBigMicPill("dead");
        setStatus("MIC NOT CAPTURING — the mic is delivering silence, so recording did NOT start (nothing was lost). Press again; if it repeats, relaunch the app." + recordMicFailure("precapture-dead-mic"), "err");
        failBeep();
        return;
      }
      resetMicIdleHeal(); // the mic answered a press — the idle sampler starts over
      setBigMicPill("ok");
    }
    if (audioCtx && audioCtx.state === "suspended") {
      // Bounded: a resume that never settles must not wedge the press.
      try { await Promise.race([audioCtx.resume(), new Promise(function (r) { setTimeout(r, 1500); })]); } catch (e) {}
    }
    if (!audioCtx || audioCtx.state !== "running") {
      await writeSentinel();
      setStatus("Audio not running. Click page once, then try again.", "err");
      failBeep();
      return;
    }

    // Hold a screen wake lock for the dictation: iOS auto-lock reclaims the
    // microphone and suspends the page mid-upload/refine. Released by
    // deliverFinalText — except on the phone's big-button surface, where it is
    // kept across takes (wakeLockDesired) so the mic never goes cold mid-visit.
    acquireWakeLock();

    // New session bookkeeping; stale callbacks from a previous socket bail out
    const mySession = ++sessionSeq;
   sessionEngine = engine; // snapshot: selector changes only affect the NEXT session
    // [LATENCY] Snapshot the batch keyterms JSON now, while recording is starting,
    // so the stop->upload path doesn't pay the effectiveKeyterms merge/dedup
    // (which walks the full preset list) on the critical path.
    precomputedBatchKeyterms = JSON.stringify(
      effectiveKeyterms(BATCH_KEYTERM_MAX_CHARS, BATCH_KEYTERM_MAX_TERMS)
    );
    // [LATENCY] Pre-warm the TLS connection to the Worker for the upcoming batch
    // upload. An Image to /favicon.ico (204) opens TCP/TLS without going through
    // fetch() — so it never consumes a batch-upload queue slot or trips the test
    // harness's queue-driven fetch mock.
    try { new Image().src = "/favicon.ico?warm=" + Date.now(); } catch (e) {}
    sessionFinalized = false;
    takeDeliveryStarted = false;
    userStopped = false;
    stopPhase = null;
    lastWsError = "";
    recStartedAt = Date.now();
    recEndedAt = 0;
    resetTakeTimings(); // [PERF] fresh stage stamps for this take
    if (takeTimings) {
      takeTimings.keyterms = (function () {
        try { return JSON.parse(precomputedBatchKeyterms || "[]").length; } catch (e) { return 0; }
      })();
      takeTimings.diarize = diarizeActive();
    }
    speechDetected = false;
    maxRmsSeen = 0;
    gateOpenMs = 0;
    lastGateOpenAtMs = 0;
    deadBandMs = 0;
    micAlarmFired = false;
    mutedSince = 0;
    ctxNotRunningSince = 0;
    clearSessionTimers();

    // Every take is a NOTE (2026-11-22: the desktop has the phone's notes list
    // too). It adds onto the note armed with "➕ Add to this" (one-shot), or —
    // on the desktop, with append mode on — onto the newest note; otherwise it
    // becomes a new note. The decision is explicit, never clock-dependent.
    // Either way it is a single segment on its own: a take that adds to a note,
    // or any take in keep-on-phone mode, stays on the phone (sessionHold) —
    // never auto-sent — so the desktop's own append can never double it. A
    // plain paired take in send mode still goes to the desktop as one segment
    // and the desktop owns append (below), exactly as before.
    const phoneLayout = bigButtonActive();
    let targetNote = noteById(noteTargetId);
    // Append mode (desktop, not joined): each take adds to the newest note. A
    // joined device is only a mic — the desktop owns append (deliverRemoteText).
    if (!targetNote && !phoneLayout && !joinedSessionCode && appendModeEl.checked) targetNote = appendTargetNote();
    noteTargetId = null; // one-shot: consumed by this take (a missing note just starts a new one)
    sessionNoteTargetId = targetNote ? targetNote.createdAt : null;
    sessionHold = Boolean(targetNote) || Boolean(phoneLayout && joinedSessionCode && phoneKeepMode);
    appendArmed = false;
    // Joined to a desktop with no note armed: THIS device is only the
    // microphone and delivers a single dictation (the desktop owns append —
    // accumulating here too would double-append on the desktop).
    finalizedSegments = (targetNote && (targetNote.text || "").trim()) ? [(targetNote.text || "").trim()] : [];
    currentPartial = "";
    updateLiveDisplay();

    // The note text this session extends. Batch delivery splices the freshly
    // transcribed text onto this base instead of live segments.
    sessionBaseText = finalizedSegments.join(" ");

    // Pure batch: no WebSocket, no pre-roll (the gate-in-path recording cannot
    // splice in pre-gate frames). The post-gate MediaRecorder IS the capture
    // path; upload happens on stop.
    startBatchRecording();
  }

  // Batch-mode recording: the same post-gate MediaRecorder the other engines
  // use for the preview, made load-bearing. Finalize is driven from onstop so
  // the final dataavailable flush is always in chunks[] before upload.
  function startBatchRecording() {
    setLinkPill("idle");
    chunks = [];

    const preferred = [
      "audio/webm;codecs=opus",
      "audio/webm",
      "audio/ogg;codecs=opus",
    ].find((type) => MediaRecorder.isTypeSupported(type));

    const opts = { audioBitsPerSecond: 64000 };
    if (preferred) opts.mimeType = preferred;

    try {
      mediaRecorder = new MediaRecorder(destNode.stream, opts);
    } catch (e) {
      // In batch mode the recorder IS the capture path — failing it is fatal.
      sessionFinalized = true;
      writeSentinel();
      setStatus("MediaRecorder failed in this browser — batch mode cannot record. Try realtime mode.", "err");
      failBeep();
      return;
    }

    // Bound to THIS recorder: one finalized by the stop backstop may still fire
    // late events while the next take records, and they must not touch it.
    const thisRecorder = mediaRecorder;
    mediaRecorder.ondataavailable = (e) => {
      if (thisRecorder !== mediaRecorder) return;
      if (e.data && e.data.size > 0) {
        chunks.push(e.data);
        journalAppend(e.data); // crash-safe mirror to IndexedDB (best-effort, non-blocking)
        takeStreamAppend(e.data); // [LATENCY] the same chunk, uploaded now (no-op when not streaming)
      }
    };
    mediaRecorder.onstop = () => {
      if (thisRecorder !== mediaRecorder || sessionFinalized) return;
      finalizeSession(false);
    };
    // Loudness evidence for the speaker filter, in the recording's own time
    // (the recorder and the analyser hear the same, undelayed signal).
    takeLevels = diarizeActive()
      ? { t0: Date.now(), offsetMs: 0, t: [], v: [] }
      : null;
    mediaRecorder.start(1000); // [LATENCY] timeslice: chunks land during recording, so onstop only flushes the last <1s
    // [RELIABILITY] How long after the press the recording really began, and
    // whether the press had to open the mic (2026-11-24): speech before this
    // moment is not in the recording (finishBatchSession warns past
    // LATE_START_WARN_MS on the desktop).
    takeStartLagMs = pressStartedAt ? Math.max(0, Date.now() - pressStartedAt) : 0;
    if (takeTimings) {
      takeTimings.startMs = takeStartLagMs;
      takeTimings.micFresh = micOpenCount !== takeMicOpenAtPress;
    }
    journalStart(preferred || "audio/webm"); // begin the crash-recovery journal for this take (fire-and-forget)
    openTakeStream(mediaRecorder.mimeType || preferred || "audio/webm"); // [LATENCY] upload while the take is spoken (best-effort)

    recording = true;
    stopping = false;
    refreshNoteLocks(); // lock the box: the live/finalize path owns its text now
    recordBtn.textContent = "Stop recording";
    recordBtn.classList.remove("starting");
    recordBtn.classList.add("danger");
    setMicPill("rec");
    updateAppendChip();
    setStatus("Recording… stop when you are done and it will be transcribed.", "ok");
    startReachWatch(); // [RELIABILITY] a dead connection is said while the take is spoken, not at its end
    startBeep();
    // Joined phone: light the desktop's "recording" indicator (no-op if unpaired).
    // Not for a take that stays on the phone — the desktop would sit on
    // "transcribing…" for a note that is never coming.
    if (!sessionHold) notifyDesktopRecording("start");

    if (stopRequested) {
      stopRequested = false;
      stopRecording();
    }
  }

  // How long to keep capturing past the release, so a fast let-go cannot
  // truncate the final syllable. Fixed since 2026-11-21 (the slider and the
  // gate look-ahead that used to add to it were retired).
  function captureTailMs() {
    return RELEASE_TAIL_MS;
  }

  function stopRecording() {
    // The release time decides whether the press was a click (finishBatchSession);
    // the first release counts, even one that arrived before the recorder started.
    if (!pressEndedAt && (recording || startInFlight)) pressEndedAt = Date.now();
    if (!recording || stopping) {
      stopRequested = true;
      return;
    }
    stampTake("release"); // [PERF] t0 of the release-to-clipboard budget
    userStopped = true;
    stopping = true;
    if (reachTimer) { clearTimeout(reachTimer); reachTimer = null; } // the upload's own checks take over
    refreshNoteLocks(); // keep the box locked through the upload phase
    updateAppendChip();      // disable Copy & clear / Clear box through the upload

    // No tail/commit phases: stopping the recorder flushes the last chunk,
    // and its onstop handler drives the finalize/upload.
    stopPhase = null;
    setStatus("Stopping — preparing upload…", "warn");

    // [ACCURACY] Keep capturing for the release tail before stopping the
    // recorder. stopping=true and the status above are already set,
    // so the UI shows the busy state immediately — the wait is not a visible
    // hang. A second F14 during the window hits the stopping guard above and is
    // a no-op; any unexpected failure still routes straight to finalizeSession
    // and cancels this timer there.
    var tail = captureTailMs();
    if (takeTimings) takeTimings.tailMs = tail;
    if (stopTailTimer) { clearTimeout(stopTailTimer); stopTailTimer = null; }
    if (tail > 0) {
      stopTailTimer = setTimeout(finishStopNow, tail);
    } else {
      finishStopNow();
    }
  }

  // The actual recorder stop, reached either immediately or after the tail.
  function finishStopNow() {
    stopTailTimer = null;
    if (sessionFinalized) return; // an unexpected failure already finalized this take
    if (mediaRecorder && mediaRecorder.state !== "inactive") {
      try { mediaRecorder.stop(); } catch (e) { finalizeSession(true); return; }
      // [RELIABILITY] (2026-11-24) Backstop: the take normally ends in the
      // recorder's onstop. One that never fires it (an interrupted iOS stream)
      // used to leave the page on "Stopping…" forever with every press queued
      // behind it. Finalize with the chunks already delivered (the timeslice
      // hands one over every second) and say the end may be missing.
      var mySeq = sessionSeq, myRecorder = mediaRecorder;
      setTimeout(function () {
        if (sessionFinalized || mySeq !== sessionSeq) return;
        recorderStopLost = true;
        try { myRecorder.ondataavailable = null; myRecorder.onstop = null; } catch (e) {} // it may still fire, late
        finalizeSession(false);
      }, RECORDER_STOP_BACKSTOP_MS);
    } else {
      finalizeSession(false);
    }
  }

  // Every take must END: one loud outcome, never a status frozen on
  // "Transcribing…" with nothing on the clipboard. The finalize chain is a
  // long run of awaits with no catch of its own, and the recorder's onstop
  // calls it bare, so a single exception anywhere in it used to end the take
  // with NO outcome at all — no sentinel, no fail beep, no timing row — and
  // left finishing=true, so every later press queued behind it in silence
  // until a reload. The safety net turns any such exception into the loud
  // failure it is, keeping the recording for a retry.
  async function finalizeSession(unexpected) {
    if (sessionFinalized) return;
    try {
      await finalizeSessionWork(unexpected);
    } catch (err) {
      await finalizeCrashed(err);
    }
  }

  async function finalizeCrashed(err) {
    var why = "an internal error (" + String((err && err.message) || err || "unknown").slice(0, 120) + ")";
    try { if (typeof console !== "undefined" && console.error) console.error("[finalize]", err); } catch (e) {}
    // Whatever point the take had reached, it is over: no recording, no stream,
    // no timers left running for it.
    recording = false;
    stopping = false;
    stopRequested = false;
    try { clearSessionTimers(); } catch (e) {}
    try { stopUploadTicker(); } catch (e) {}
    try { abortTakeStream("internal error"); } catch (e) {}
    try { if (mediaRecorder && mediaRecorder.state !== "inactive") mediaRecorder.stop(); } catch (e) {}
    try { showRecFeedback(false); } catch (e) {}
    try { recordBtn.textContent = "Start recording"; recordBtn.classList.remove("danger"); } catch (e) {}
    if (!takeDeliveryStarted) {
      // Nothing reached the clipboard yet: deliver the loud failure, keeping
      // the audio (it is still in memory, and in the journal).
      try {
        lastWsError = why;
        if (takeTimings) takeTimings.errKind = "internal";
        var blob = chunks.length ? new Blob(chunks, { type: (chunks[0] && chunks[0].type) || "audio/webm" }) : null;
        var kept = armUploadRecovery(blob, why);
        await deliverFinalText("", { unexpected: true, keepJournal: kept, recoverable: kept });
        return;
      } catch (e2) { /* fall through to the last resort below */ }
    }
    // The delivery itself broke partway, so the clipboard may or may not hold
    // this take's text: never overwrite it, but say so loudly and free the app.
    if (finishing || !takeDeliveryStarted) {
      try { setStatus("⚠ Dictation may NOT have been delivered — " + why + ". VERIFY the clipboard before pasting; redictate if it is wrong.", "err"); } catch (e) {}
      try { failBeep(); } catch (e) {}
      finishing = false;
      try { updateBigScreen(); updateAppendChip(); refreshNoteLocks(); } catch (e) {}
      try { maybePendingStart(); } catch (e) {}
    }
  }

  async function finalizeSessionWork(unexpected) {
    sessionFinalized = true;
    recEndedAt = Date.now(); // take length for the coverage guard + the duration-aware upload deadline
    stampTake("onstop"); // [PERF] recorder flushed; the upload leg starts next
    if (takeTimings) takeTimings.recMs = (recStartedAt ? Math.max(0, recEndedAt - recStartedAt) : 0);
    clearSessionTimers();
    showRecFeedback(false); // recording is over; the status line carries the upload state

    // Set BEFORE the button/pill updates below: those trigger the big-screen
    // recalc, and with finishing already true it renders WORKING… through the
    // delivery awaits instead of a stale (possibly green) status — an error
    // path must never flash the success screen.
    finishing = true; // cleared in deliverFinalText — the single delivery exit

    recording = false;
    stopping = false;
    stopPhase = null;
    stopRequested = false;
    recordBtn.textContent = "Start recording";
    recordBtn.classList.remove("danger");
    if (micAlarmFired) setMicPill("fail");
    else setMicPill(audioGraphHealthy() ? "ready" : "off");
    updateAppendChip(); // keep Copy & clear / Clear box disabled through the upload
    // Phone big-button surface: the audio graph is RETAINED between takes (for a
    // fast next push-to-talk), but iOS can silently kill the mic track in the idle
    // gap while it keeps reporting readyState "live"/unmuted — audioGraphHealthy()
    // trusts the corpse and the NEXT take records pure silence (the MIC FAIL / "no
    // audio signal detected" flatline in the field). The wake lock tries to prevent
    // the reclaim, but is not sufficient on its own (iOS reclaims the session even
    // with the screen awake), so mark the retained graph suspect here: the next
    // ensureAudio() then rebuilds from a fresh getUserMedia (genuinely live), and
    // the press-path retry covers iOS's late audio-session hand-back. Desktop reuse
    // is left fast — it does not suffer the iOS corpse-mic gap between takes.
    if (bigButtonActive()) audioSuspect = true;
    if (!unexpected) setLinkPill("idle");
    if (!sessionHold) notifyDesktopRecording("stop"); // joined phone: flip the desktop indicator to "transcribing" while the upload runs (no-op if unpaired or held)

    if (mediaRecorder && mediaRecorder.state !== "inactive") {
      try { mediaRecorder.stop(); } catch (e) {}
    }

    if (chunks.length) {
      const blob = new Blob(chunks, { type: (chunks[0] && chunks[0].type) || "audio/webm" });
      lastAudioBlob = blob;
      if (lastAudioUrl) URL.revokeObjectURL(lastAudioUrl);
      lastAudioUrl = URL.createObjectURL(blob);
      audioPreviewEl.src = lastAudioUrl;
    }

    await finishBatchSession(unexpected);
  }

  // Upload deadline for a take of recMs: floor + a duration-proportional extra,
  // capped. Also used for the journal recovery re-upload (duration estimated
  // from the blob size at 64 kbps = 8 bytes/ms).
  // The deadline floor: BATCH_UPLOAD_TIMEOUT_MS normally, SLOW_SERVICE_FLOOR_MS
  // while the service has been slow — one of the last few takes (within the
  // window) timed out or waited more than SLOW_SERVICE_EL_MS at ElevenLabs. A
  // timed-out take's own "Retry the upload" therefore gets the longer wait.
  function serviceSlowRecently() {
    try {
      var log = JSON.parse(localStorage.getItem(TIMING_LOG_KEY) || "[]");
      if (!Array.isArray(log)) return false;
      var now = Date.now();
      for (var i = 0; i < log.length && i < SLOW_SERVICE_LOOKBACK; i++) {
        var e = log[i] || {};
        var at = Date.parse(e.at || "");
        if (!isFinite(at) || now - at > SLOW_SERVICE_WINDOW_MS) break; // newest first: the rest are older
        if (e.errKind === "timeout") return true;
        if (typeof e.elMs === "number" && e.elMs > SLOW_SERVICE_EL_MS) return true;
        if (e.fallback === true) return true; // the Worker had to ask the backup: the main service was slow or failing
      }
    } catch (e) {}
    return false;
  }
  function deadlineFloorMs() {
    return serviceSlowRecently() ? SLOW_SERVICE_FLOOR_MS : BATCH_UPLOAD_TIMEOUT_MS;
  }

  function batchUploadTimeoutMs(recMs, bytes) {
    var extra = Math.min(UPLOAD_TIMEOUT_EXTRA_MAX_MS, Math.round(Math.max(0, recMs || 0) * UPLOAD_TIMEOUT_REC_FRAC));
    // Byte-scaled upload allowance: the phone-link failures were the UPLOAD leg,
    // not transcription (see the constants above). Zero/unknown bytes keeps the
    // old take-only deadline, so no caller is worse off than before.
    var up = Math.min(UPLOAD_BUDGET_MAX_MS, Math.round(Math.max(0, bytes || 0) / 1024 * UPLOAD_MS_PER_KB));
    return Math.min(UPLOAD_DEADLINE_MAX_MS, deadlineFloorMs() + extra + up);
  }

  function fmtMinSec(sec) {
    var s = Math.max(0, Math.round(Number(sec) || 0));
    var r = s % 60;
    return Math.floor(s / 60) + ":" + (r < 10 ? "0" : "") + r;
  }

  // Transcript-coverage guard. Returns null (no concern) or { message,
  // expectedSec, lastEnd } when the result stops well short of the speech the
  // gate observed: the transcript's last word ends much earlier than the last
  // gate-open moment (service dropped a tail the audio contains), or the
  // service decoded far less audio than was recorded (upload/decode
  // truncation). Baselined on the LAST GATE-OPEN moment — never the wall-clock
  // hold — so a clinician who keeps the button pressed after finishing must
  // not be told the transcript is incomplete. Null-safe on missing
  // words[]/timestamps/duration: absent data can only mean "no warning",
  // never a false one.
  function coverageShortfall(r, recMs) {
    try {
      if (!recMs || recMs <= 0) return null;
      var recSec = recMs / 1000;
      var expectedSec = recSec;
      if (lastGateOpenAtMs > recStartedAt) {
        expectedSec = Math.min(recSec, (lastGateOpenAtMs - recStartedAt) / 1000);
      }
      var slack = Math.max(COVERAGE_MIN_SLACK_S, COVERAGE_SLACK_FRAC * recSec);
      var lastEnd = 0;
      if (Array.isArray(r.words)) {
        for (var i = 0; i < r.words.length; i++) {
          var w = r.words[i];
          if (w && typeof w.end === "number" && isFinite(w.end) && w.end > lastEnd) lastEnd = w.end;
        }
      }
      var transcriptShort = lastEnd > 0 && expectedSec - lastEnd > slack;
      var decodedShort = typeof r.audioDurationSecs === "number" && recSec - r.audioDurationSecs > slack;
      if (!transcriptShort && !decodedShort) return null;
      var coveredSec = transcriptShort ? lastEnd : r.audioDurationSecs;
      return {
        message: "⚠ Transcript may be INCOMPLETE — covered " + fmtMinSec(coveredSec) +
                 " of " + fmtMinSec(expectedSec) + " of speech recorded. VERIFY the end of the note!",
        expectedSec: expectedSec,
        lastEnd: lastEnd,
      };
    } catch (e) { return null; }
  }

  // Pure batch delivery: upload the post-gate recording, splice the result
  // onto the note base, and hand off to the shared delivery exit.
  async function finishBatchSession(unexpected) {
    // Rebuild from this session's chunks — lastAudioBlob can be stale from a
    // previous session when nothing was captured in this one.
    const blob = chunks.length
      ? new Blob(chunks, { type: (chunks[0] && chunks[0].type) || "audio/webm" })
      : null;
    // [LATENCY] The take's stream (if any) must carry exactly these chunks:
    // claim it in the same synchronous step, so no later chunk can reach it.
    const blobChunks = chunks.length;
    const streamed = claimTakeStream();
    // This take's loudness trace for the speaker filter — taken now, so nothing
    // a later take records can ever be read against these words.
    const levels = takeLevels;
    takeLevels = null;

    // Classify the empty outcomes by the captured peak so the loud failure names
    // the real cause instead of a generic "no speech":
    //   noSignal — peak essentially ZERO (< FLATLINE_RMS): the mic delivered
    //     silence. On a held take the 2.5 s watchdog already alarmed; on a SHORT
    //     press it slips past the watchdog, so name it here ("MIC PRODUCED NO
    //     SIGNAL") rather than blaming the clinician for not speaking — this is
    //     the iOS corpse-mic capture (peak:0.00000 in the field).
    //   lowLevel — peak in the dead-band [FLATLINE_RMS, SPEECH_OPEN_RMS): real
    //     but never reached speech level ("VERY LOW MIC LEVEL").
    // Both gated on !micAlarmFired so a fired watchdog keeps its own message.
    var noSignal = !unexpected && !micAlarmFired && maxRmsSeen < FLATLINE_RMS;
    var lowLevel = !unexpected && !micAlarmFired &&
                   maxRmsSeen >= FLATLINE_RMS &&
                   maxRmsSeen < SPEECH_OPEN_RMS;

    const recMs = (recEndedAt && recStartedAt) ? Math.max(0, recEndedAt - recStartedAt) : 0;
    // A take under QUIET_TAP_MS that produces no text is a click, not a lost
    // dictation (2026-11-22): it ends quietly — the sentinel is still copied,
    // so nothing stale can be pasted, but no red status, no fail beep, and the
    // title says "Too short" so the AutoHotkey bar shows a grey line instead of
    // FAILED. The exceptions stay loud: a mic alarm, an unexpected failure, a
    // failed upload (below), and on the phone a capture of pure zeros (the
    // iOS dead-mic capture that a short press slips past the watchdog with).
    // Both the recording AND the press must be short: a press held for two
    // seconds whose mic took a second to start is not a click. The press runs
    // to its RELEASE: a click whose mic took a second to start is still a click.
    const pressEnd = pressEndedAt || recEndedAt;
    const pressMs = (pressEnd && pressStartedAt) ? Math.max(0, pressEnd - pressStartedAt) : recMs;
    // The recording runs the capture tail past the release, so it is judged
    // without it: a 0.8 s click must not turn into a failed dictation because
    // the recorder kept listening for the capture tail after the let-go.
    const quietTap = !unexpected && !micAlarmFired && recMs > 0 && recMs < QUIET_TAP_MS + captureTailMs() &&
                     pressMs < QUIET_TAP_MS && !(noSignal && bigButtonActive());

    // A take that short which held only silence (the desktop mic delivered
    // essentially nothing) has nothing to send. Anything louder is sent: a
    // quiet word can sit below the speech light and still be a word.
    const tapUnheard = quietTap && noSignal && !bigButtonActive();
    // The release arrived before the recorder started (the mic was still
    // starting through the whole press): nothing of the press was recorded.
    const missedStart = Boolean(pressEndedAt && recStartedAt && pressEndedAt <= recStartedAt + 30);
    if (!blob || blob.size < 1024 || tapUnheard) {
      // Gate never opened / instant tap: nothing worth uploading. Cancel the
      // stream mid-body so ElevenLabs never gets a request to transcribe or bill.
      if (streamed) abandonTakeStream(streamed, "nothing to transcribe");
      await deliverFinalText("", { unexpected: unexpected, lowLevel: lowLevel, noSignal: noSignal, quietTap: quietTap, missedStart: missedStart });
      return;
    }

    const fileName = (blob.type || "").includes("ogg") ? "recording.ogg" : "recording.webm";
    if (takeTimings) {
      takeTimings.bytes = blob.size || 0;
      takeTimings.chunks = chunks.length;
      takeTimings.fileFormat = (blob.type || "").includes("ogg") ? "ogg" : "webm";
    }
    setLinkPill("uploading");
    setStatus(streamed ? "Transcribing…" : "Uploading audio for transcription…", "warn");

    const deadlineMs = batchUploadTimeoutMs(recMs, blob.size || 0);
    if (takeTimings) { takeTimings.deadlineMs = deadlineMs; takeTimings.primary = sttPrimary(); }
    const r = await transcribeTake(streamed, blob, blobChunks, fileName, deadlineMs, recMs);

    if (!r.ok) {
      lastWsError = r.error || "upload failed"; // surfaces in the failure status line
      setLinkPill("fail");
      if (takeTimings) takeTimings.errKind = r.errKind || "fail";
      // RELIABILITY: a transport failure must never be the thing that loses a
      // dictation. The recorded audio is still in memory (and mirrored in the
      // journal), so hand it to the SAME recovery affordance the crash journal
      // uses and KEEP the journal record instead of clearing it — the clinician
      // retries the upload rather than redictating from memory. The outcome is
      // still LOUD (sentinel + fail beep + red status); recovery is additive.
      const kept = (r.retryable !== false) && armUploadRecovery(blob, r.error || "", recMs, r.errKind);
      await deliverFinalText("", { unexpected: true, keepJournal: kept, recoverable: kept,
        autoRescue: Boolean(kept && pendingRecovery && pendingRecovery.autoRescue) });
      return;
    }

    setLinkPill("idle");
    applySpeakerFilter(r, levels);
    if (takeTimings && r.spk) {
      takeTimings.spk = r.spk.speakers;
      takeTimings.spkBy = r.spk.by || "kept-all";
      takeTimings.spkRatio = r.spk.ratio;
      takeTimings.spkCut = r.removedWords;
    }

    if (r.text && r.text.trim()) {
      finalizedSegments = sessionBaseText ? [sessionBaseText, r.text] : [r.text];
    } else {
      finalizedSegments = sessionBaseText ? [sessionBaseText] : [];
    }
    currentPartial = "";
    updateLiveDisplay();

    if (!r.text || !r.text.trim()) {
      // [RELIABILITY] (2026-11-24) The service answered with NO words, but the
      // mic heard speech on this take: keep the recording for Retry instead of
      // deleting it (an empty result, or a body that was not JSON — a proxy or
      // block page — used to discard the only copy). Still the loud failure.
      var keptEmpty = !quietTap && speechDetected && gateOpenMs >= 800 && armUploadRecovery(blob, "the service returned no words", recMs, "no-words");
      if (keptEmpty && takeTimings) takeTimings.errKind = "no-words";
      await deliverFinalText("", { unexpected: unexpected, lowLevel: lowLevel, noSignal: noSignal, quietTap: quietTap, missedStart: missedStart,
        keepJournal: keptEmpty, recoverable: keptEmpty });
      return;
    }

    // Surface diarization removals. A small cut that loudness confirmed (the
    // dropped voices were clearly quieter than the kept one) is a clean success
    // with a quiet note. A cut that is LONG, or that loudness did not confirm,
    // is degraded — warn beep + VERIFY. Every cut keeps the unfiltered text in
    // History ("Show the removed voices"), so a wrongly dropped word of the
    // clinician's is one click away either way.
    var degraded = r.removedWords > 0 && r.spkDegraded;
    var note = "";
    if (r.removedWords) {
      var nw = r.removedWords + " word" + (r.removedWords === 1 ? "" : "s");
      note = r.spk && r.spk.by === "level"
        ? "Filtered out " + nw + " from quieter voices."
        : "Filtered out " + nw + " from other speakers (could not tell the voices apart by loudness — kept whoever said the most).";
      note += degraded
        ? " VERIFY nothing of yours was dropped — the unfiltered version is in History."
        : " The unfiltered version is in History.";
    }
    // Another service wrote this take: the one chosen in Options, or the
    // backup the Worker asked because the main one was slow or failing. A real
    // transcript, so a clean success (during an outage every take would
    // otherwise warn, and a warning on every take teaches the user to ignore
    // warnings), but the status says which service wrote it and why.
    var sttN = sttOutcomeNote(r);
    if (sttN) note = sttN + (note ? " " + note : "");

    // Coverage guard: a partial result must never read as a clean "Done!". The
    // text is still delivered (it is real, just possibly incomplete); the diag
    // ring gets the full picture so the next field report can tell a service
    // truncation (gate open to the end, deadBand≈0) from a gate-drift tail
    // (large deadBand — the level sagged and the recording itself lacks the
    // audio; tune the gate/gain, not the service).
    var cov = coverageShortfall(r, recMs);
    if (cov) {
      degraded = true;
      note = (note ? note + " " : "") + cov.message;
      recordMicFailure("coverage-shortfall",
        " [rec:" + Math.round(recMs / 1000) + "s" +
        " speechUntil:" + Math.round(cov.expectedSec) + "s" +
        " lastWordEnd:" + Math.round(cov.lastEnd) + "s" +
        " audioDur:" + (typeof r.audioDurationSecs === "number" ? Math.round(r.audioDurationSecs) + "s" : "?") +
        " gateOpen:" + Math.round(gateOpenMs / 1000) + "s" +
        " deadBand:" + Math.round(deadBandMs / 1000) + "s" +
        " blob:" + Math.round(blob.size / 1024) + "KB chunks:" + chunks.length + "]");
    }

    if (recorderStopLost) {
      degraded = true;
      note = (note ? note + " " : "") + "⚠ The recorder did not finish cleanly — the LAST second may be missing. VERIFY the end of this note.";
    }
    // A desktop take whose recorder started late: the AutoHotkey bar said
    // RECORDING at the press, so the first words may be missing from the
    // recording itself. The text is real, but never a clean "Done!".
    if (!bigButtonActive() && takeStartLagMs > LATE_START_WARN_MS) {
      degraded = true;
      note = (note ? note + " " : "") + "⚠ The microphone took " + (takeStartLagMs / 1000).toFixed(1) +
        " s to start after the press — the FIRST words may be missing. VERIFY the start of this note.";
    }

    await deliverFinalText(cleanTranscript(latestText), {
      unexpected: unexpected, label: "Transcript", note: note,
      degraded: degraded, unfilteredText: r.unfilteredText || "",
      takeText: r.text, // this take's own words: an add-to-note lands them on the note's CURRENT text
      provider: r.provider,
    });
  }

  // The single delivery exit: exactly one clipboard outcome and one beep per
  // session ends up here. opts:
  //   unexpected    — the session ended on a failure we did not request
  //   label         — what to call the text in the success status ("Transcript", …)
  //   unexpectedMsg — override for the unexpected status line
  async function deliverFinalText(cleaned, opts) {
    opts = opts || {};
    takeDeliveryStarted = true; // past here the clipboard may hold this take's outcome (see finalizeCrashed)
    outcomeSeq++; // a rescue landing later may replace only its own failure's status (rescueMayTakeStatus)
    // The take reached its single, cued outcome (success or loud failure), so
    // the crash-recovery journal for it is no longer needed — clear it (best-
    // effort). A crash BEFORE this point still leaves the journal for boot to
    // recover; once we're here the user has (or is about to get) a loud cue.
    // EXCEPTION (opts.keepJournal): the outcome is a failed/timed-out upload,
    // where the saved audio is the only copy of the dictation and a retry can
    // still land it. Clearing it there was the data-loss bug — detach instead.
    if (opts.keepJournal) journalDetach(); else journalFinish();
    // On a plain desktop the screen may sleep again once the outcome is
    // delivered; on the phone's big-button surface we deliberately KEEP the lock
    // so iOS doesn't auto-lock between takes and reclaim the mic (wakeLockDesired).
    if (!bigButtonActive()) releaseWakeLock();
    const label = opts.label || "Transcript";
    // The take's outcome replaces any "can't reach the server" it showed.
    serverUnreachable = false;
    if (reachTimer) { clearTimeout(reachTimer); reachTimer = null; }

    if (!cleaned.trim()) {
      await writeSentinel();
      if (opts.quietTap) {
        // A click, not a dictation: nothing was recorded, and the clipboard
        // holds the sentinel so nothing stale can be pasted. Neutral, no beep.
        setStatus("Too short — no words heard. Hold the key (or keep recording) while you talk.", "", "", "tap");
        stampTake("delivered");
        recordTakeTiming("tap"); // not a failure: the ring keeps it out of the failure counts
        finishing = false;
        updateBigScreen();
        updateAppendChip();
        maybePendingStart();
        return;
      }
      if (opts.unexpected) {
        // Still LOUD (sentinel on the clipboard + fail beep below) — but when the
        // audio survived, say so in the same breath, because "redictate it" is
        // the wrong and expensive instinct here.
        setStatus("Dictation FAILED — " + (lastWsError || "connection lost") + ". Nothing was transcribed; sentinel copied." +
          (opts.autoRescue
            ? " Your RECORDING was saved — it will be transcribed into your notes by itself as soon as the server can do it (or use 'Retry the upload' above). Do NOT redictate."
            : (opts.recoverable ? " Your RECORDING was saved — use 'Retry the upload' above; do NOT redictate." : "")),
          "err", "", opts.autoRescue ? "retry" : "");
        if (opts.autoRescue && pendingRecovery) pendingRecovery.outcomeSeq = outcomeSeq; // this status is that recording's own
      } else if (micAlarmFired) {
        setStatus("No speech detected — the microphone never produced a signal. Check the mic." + recordMicFailure("no-speech-mic-alarm"), "err");
      } else if (opts.missedStart) {
        // The release came before the recorder existed: the mic was still
        // starting for the whole press, so nothing at all was recorded. Say
        // THAT — "the mic produced no signal" blamed a working mic for a late
        // start (2026-11-24).
        setStatus("Nothing was recorded — the microphone started only after you let go (" +
          (takeStartLagMs / 1000).toFixed(1) + " s after the press). Redictate: press, and talk once it shows RECORDING." +
          recordMicFailure("missed-start"), "err");
      } else if (opts.noSignal) {
        // The mic delivered essentially ZERO signal (peak < FLATLINE_RMS) but the
        // press was too short to trip the 2.5 s flatline watchdog — the iOS
        // silent-capture / corpse-mic failure on a quick tap. That is a DEAD
        // CAPTURE, not "no speech": name the mic so a clinician who DID speak
        // isn't told they didn't. (On the big-button surface finalizeSession
        // marked the graph suspect, so the next take rebuilds from a fresh
        // getUserMedia; the press-path probe catches it before capture too.)
        setStatus("MIC PRODUCED NO SIGNAL — the mic delivered silence, not your voice. Redictate; if it repeats, relaunch the app or toggle Echo cancellation in Options." + recordMicFailure("no-speech-zero-capture"), "err");
      } else if (opts.lowLevel) {
        // The voice was real but too quiet to clear the load-bearing gate: it
        // sat in the dead-band ABOVE the flatline floor (so the dead-mic alarm
        // did not and cannot fire) but BELOW the gate, so it recorded near-empty.
        // Name the cause and the lever instead of the generic "no speech" below
        // (which reads as a capture failure and sent us chasing the mic
        // lifecycle, not the gain). Same sentinel + fail beep as any empty take;
        // logged to the micfail ring under its own tag for field root-causing.
        setStatus("VERY LOW MIC LEVEL — your voice was too quiet to record. Move the mic closer, or raise Mic gain in Options." + recordMicFailure("no-speech-low-level"), "err");
      } else {
        // The sentinel is on the clipboard and the fail beep plays — this IS
        // a failure outcome and must read as one everywhere (incl. the
        // big-button screen), even when the cause is just an accidental tap.
        // The diagnostic carries the audio-graph state (incl. ec:on|off + peak)
        // so a silent take that finalizes via the quick-release no-speech path
        // — never tripping the held-take watchdog — still reports why.
        setStatus("No speech detected — nothing transcribed; sentinel copied." +
          (opts.recoverable ? " The mic DID hear speech, so your RECORDING was saved — use 'Retry the upload' above." : "") +
          recordMicFailure(opts.recoverable ? "no-words-from-service" : "no-speech-quick-release"), "err");
      }
      failBeep();
      stampTake("delivered");
      recordTakeTiming("empty"); // [PERF] a failed take's timings are the interesting ones
      finishing = false;
      updateBigScreen(); // the outcome status above was computed under finishing=true (busy)
      updateAppendChip();
      maybePendingStart();
      return;
    }

    // Save final clean output to browser storage. A storage failure (quota)
    // must not block the actual deliverable — the clipboard write and beep.
    // Phone notes layout: a take that ADDS to a note rewrites that note in
    // place (it keeps its id and its place in the list); any other take is a
    // new note. A note gone missing mid-take falls back to a new note, so the
    // text is never dropped.
    const phoneLayout = bigButtonActive();
    const held = sessionHold; // this take stays on the phone (add-to-note / keep mode)
    let noteId = null;
    let addedToNote = false;
    try {
      const target = sessionNoteTargetId ? noteById(sessionNoteTargetId) : null;
      if (target) {
        // Land the take's words on the note's CURRENT saved text, not on the
        // copy taken when the take started: anything that wrote the note in
        // between (a retried recording) must never be overwritten.
        if (typeof opts.takeText === "string" && opts.takeText.trim()) {
          const cur = (target.text || "").trim();
          cleaned = cleanTranscript((cur ? cur + " " : "") + opts.takeText);
          finalizedSegments = [cleaned.trim()];
          currentPartial = "";
          updateLiveDisplay();
        }
        const addFields = { appendedAt: new Date().toISOString() };
        if (opts.unfilteredText) addFields.unfiltered = opts.unfilteredText;
        if (joinedSessionCode && phoneLayout) addFields.sendable = true; // built while paired: meant for the desktop
        if (opts.provider && opts.provider !== "elevenlabs") addFields.stt = opts.provider; // some of this note came from another service
        if (updateNoteText(target.createdAt, cleaned, addFields)) {
          noteId = target.createdAt;
          addedToNote = true;
        }
      }
      if (!noteId) {
        const meta = { language_code: "en", engine: sessionEngine, unfiltered: opts.unfilteredText || "",
          sendable: Boolean(joinedSessionCode && phoneLayout) };
        if (opts.provider && opts.provider !== "elevenlabs") meta.stt = opts.provider; // transcribed by another service, not ElevenLabs
        noteId = addHistory(cleaned, meta).createdAt;
      }
    } catch (e) {}

    // Joined + clean: the DESKTOP clipboard is the deliverable, so the relay
    // ack owns the SINGLE outcome cue (done on a listener ack, red warn/fail on
    // zero-listeners/relay failure — see relayDeliveryToDesktop). Suppress any
    // local beep on THIS device in that case: a local doneBeep before the relay
    // would be a second cue, and a doneBeep on a relay that then fails would
    // sound like success on a degraded outcome (CLAUDE.md: a joined degraded
    // outcome gets warnBeep, never doneBeep). The local copy is still attempted
    // (best-effort, so the text is on this device too) — it just never beeps
    // here. iOS denies that copy outright; an Android/desktop join may succeed —
    // both defer to the relay. Unexpected/mic-alarm joined dictations are NOT
    // clean, so they keep the loud local fail cue and the relay stays silent.
    //
    // A take that STAYS ON THE PHONE (added to a note, keep-on-phone mode, or
    // any take on a solo phone layout) is different again: the note in the list
    // is the deliverable, so the local copy is a convenience — iOS denies it
    // after the upload anyway, and the note's own Copy is one tap (a gesture
    // iOS allows). A denied copy is stated in words, never a red failure on
    // every take (the scenario-48 lesson: an alarm on every normal take teaches
    // the user to ignore red). Degraded / partial / mic-alarm outcomes stay loud.
    const relayCarries = Boolean(joinedSessionCode && cleaned.trim()) && !held;
    const cleanOutcome = !opts.unexpected && !micAlarmFired;
    let announceRelayOutcome = relayCarries && cleanOutcome;
    const keptOnPhone = phoneLayout && (held || !joinedSessionCode);
    const noteSuffix = opts.note ? " " + opts.note : ""; // diarization "removed N words" note (no beep)

    // Auto-copy is unconditional (the toggle was retired 2026-11-21: the
    // clipboard IS the deliverable on the AHK path).
    {
      const copied = await copyText(cleaned);
      if (keptOnPhone) {
        announceKeptNote(copied, addedToNote, cleanOutcome, opts, noteSuffix, Boolean(noteId));
      } else if (announceRelayOutcome) {
        // Don't claim it went to the desktop when we already know none is there:
        // this line is what the phone's big screen shows while the relay runs.
        var queueing = desktopKnownAtStart === false;
        setStatus((queueing
          ? (copied ? "Transcript copied here — queueing for the desktop…"
                    : "Transcript saved — queueing for the desktop…")
          : (copied ? "Transcript copied here and sent to the desktop — confirming delivery…"
                    : "Transcript sent to the desktop — confirming delivery… (no local phone copy; " +
                      "tap Copy on the note if you need it here)")) + noteSuffix, "warn");
      } else if (!copied) {
        // The window was not focused when the text landed (the clinician
        // clicked back into Cerner during the upload). Hold it and copy it the
        // moment this window is focused again — the AutoHotkey bar says
        // "REFOCUS DICTATION" and is still waiting for it — but only while that
        // wait can still be running (a later press must never get THIS text).
        if (!joinedSessionCode) holdCopyForFocus(cleaned,
          (opts.unexpected || micAlarmFired)
            ? { msg: "⚠ Copied (after you clicked back into this window) — but this take had a problem: " +
                (opts.unexpected ? "the text may be PARTIAL" : "the mic signal dropped") + ". Verify it before pasting!" + noteSuffix, cls: "err", beep: "fail" }
            : opts.degraded
              ? { msg: label + " copied (after you clicked back into this window)." + noteSuffix, cls: "warn", beep: "warn" }
              : { msg: label + " copied (after you clicked back into this window). Done!" + noteSuffix, cls: "ok", beep: "done" });
        setStatus("Transcript saved but clipboard copy FAILED — do NOT paste yet. Click this window and it will copy itself (or use Copy on the note).", "err");
        failBeep();
      } else if (opts.unexpected) {
        setStatus(opts.unexpectedMsg || "⚠ Connection lost mid-dictation — PARTIAL transcript copied. Verify it before pasting!", "err");
        failBeep();
      } else if (micAlarmFired) {
        setStatus("⚠ Mic signal dropped during this dictation — verify the text before pasting!", "err");
        failBeep();
      } else if (opts.degraded) {
        // A large diarization removal: delivered + copied, but verify (warn, not Done!).
        setStatus(label + " saved & copied." + noteSuffix, "warn");
        warnBeep();
      } else {
        setStatus(label + " saved & copied. Done!" + noteSuffix, "ok");
        doneBeep();
      }
    }

    stampTake("delivered");
    recordTakeTiming(opts.degraded ? "degraded" : (opts.unexpected ? "unexpected" : "ok"));
    finishing = false;
    refreshNoteLocks(); // back to idle: the box is hand-editable again
    updateBigScreen(); // the outcome status above was computed under finishing=true (busy)
    updateAppendChip();

    // If this device is acting as a phone mic for a desktop session, relay the
    // authoritative final text so the desktop can deliver it to the clipboard.
    // The room acks with its listener count — a relay nobody received must be
    // loud here, never a false success. A queued next session waits for the
    // ack: its REC screen must not paint over a relay failure before the
    // failure was ever shown.
    if (relayCarries) {
      relayDeliveryToDesktop(cleaned, announceRelayOutcome, opts.degraded ? (opts.note || "Verify the transcript.") : "",
        noteId ? [noteId] : null, noteId ? { texts: [cleaned] } : null).finally(maybePendingStart);
    } else {
      maybePendingStart();
    }
  }

  // The single outcome cue for a take whose note STAYS on the phone (see
  // deliverFinalText). copied: true / false / null (auto-copy off). saved:
  // the note really was written — when it was not (storage full), the list
  // does not have the text, so this is a loud failure, never SAVED.
  function announceKeptNote(copied, added, clean, opts, noteSuffix, saved) {
    if (!saved) {
      setStatus("⚠ The note could NOT be saved on this phone (storage full?). " +
        (copied === true ? "It IS on this phone's clipboard — paste it somewhere safe now."
                         : "Open Settings: the text is in the transcript box there — copy it now."), "err");
      failBeep();
      return;
    }
    const what = added ? "Added to the note" : (joinedSessionCode ? "Saved on this phone" : "Saved as a note");
    if (!clean) {
      // Partial text (connection lost) or a mic that dropped out: loud, as ever.
      setStatus("⚠ " + (opts.unexpected ? "Connection lost mid-dictation — PARTIAL transcript. " : "Mic signal dropped during this dictation. ") +
        what + ". VERIFY it before using it!", "err");
      failBeep();
      return;
    }
    let msg = what;
    // Solo + copied is a full delivery (the text IS on this phone's clipboard):
    // it reads DONE like any copied dictation. Otherwise the headline is SAVED —
    // a success, but one that has not reached a clipboard.
    let headline = "SAVED";
    let done = "";
    if (joinedSessionCode) {
      msg += " — NOT sent to the desktop yet. Tap 📤 Send on the note" + (added ? "" : ", or select several and send them as one,") + " when it's ready.";
    } else if (copied === true) {
      msg += " and copied.";
      headline = "";
      done = " Done!";
    } else if (copied === false) {
      msg += " — NOT copied (this phone blocks copying after the upload): tap Copy on the note.";
    } else {
      msg += ".";
    }
    if (opts.degraded) {
      setStatus(msg + noteSuffix, "warn"); // verify first: never a Done!
      warnBeep();
      return;
    }
    setStatus(msg + done + noteSuffix, "ok", headline);
    doneBeep();
  }

  function maybePendingStart() {
    // PTT pressed again while the previous dictation was finalizing —
    // honor it so rapid consecutive dictations are never swallowed.
    if (pendingStart) {
      pendingStart = false;
      if (pendingStartTimer) clearTimeout(pendingStartTimer);
      // A failure outcome gets a beat of screen time before the queued
      // session's REC paints over it — only the failure path pays the delay.
      const delay = lastStatusCls === "err" ? 1500 : 60;
      pendingStartTimer = setTimeout(() => {
        pendingStartTimer = null;
        if (!recording && !stopping && !finishing) startRecording();
      }, delay);
    }
  }

  // A queued start must die when the press that queued it ends without a tap:
  // a hold released during the finalize/queued window, a cancelled pointer,
  // or F14 (CapsLock up). Otherwise the deferred startRecording opens a mic
  // nobody is holding — a silent open mic in a clinical room.
  function cancelQueuedStart() {
    pendingStart = false;
    if (pendingStartTimer) { clearTimeout(pendingStartTimer); pendingStartTimer = null; }
  }

  /* ───── Phone mic session ───── */

  /* Minimal QR encoder (byte mode, EC level M, versions 1-6 auto-selected) so
     the join link can be rendered locally — no external QR service ever sees
     the session code (it is the link's only credential). */
  var QR_EC_BLOCKS = { // version: [ecCodewordsPerBlock, [dataCodewordsPerBlock, ...]]
    1: [10, [16]],
    2: [16, [28]],
    3: [26, [44]],
    4: [18, [32, 32]],
    5: [24, [43, 43]],
    6: [16, [27, 27, 27, 27]],
  };
  var QR_ALIGN = { 2: 18, 3: 22, 4: 26, 5: 30, 6: 34 }; // single alignment pattern center (v2-6)

  function qrGf() { // GF(256) log/antilog tables, poly 0x11d
    var exp = new Array(512), log = new Array(256), x = 1;
    for (var i = 0; i < 255; i++) {
      exp[i] = x; log[x] = i;
      x <<= 1; if (x & 0x100) x ^= 0x11d;
    }
    for (var j = 255; j < 512; j++) exp[j] = exp[j - 255];
    return { exp: exp, log: log };
  }

  function qrEcc(data, ecLen, gf) {
    var gen = [1];
    for (var i = 0; i < ecLen; i++) {
      var next = [];
      for (var j = 0; j <= gen.length; j++) next.push(0);
      for (var j = 0; j < gen.length; j++) {
        if (!gen[j]) continue;
        next[j] ^= gen[j];
        next[j + 1] ^= gf.exp[(gf.log[gen[j]] + i) % 255];
      }
      gen = next;
    }
    var res = data.slice();
    for (var i = 0; i < ecLen; i++) res.push(0);
    for (var i = 0; i < data.length; i++) {
      var f = res[i];
      if (!f) continue;
      for (var j = 0; j < gen.length; j++) {
        if (gen[j]) res[i + j] ^= gf.exp[(gf.log[gen[j]] + gf.log[f]) % 255];
      }
    }
    return res.slice(data.length);
  }

  function qrCodewords(text, version) {
    var spec = QR_EC_BLOCKS[version];
    var dataCw = 0;
    for (var i = 0; i < spec[1].length; i++) dataCw += spec[1][i];
    var bits = [];
    var put = function (val, len) { for (var i = len - 1; i >= 0; i--) bits.push((val >> i) & 1); };
    put(4, 4);                 // byte mode
    put(text.length, 8);       // char count (8 bits for versions 1-9)
    for (var i = 0; i < text.length; i++) put(text.charCodeAt(i) & 0xff, 8);
    put(0, Math.min(4, dataCw * 8 - bits.length)); // terminator
    while (bits.length % 8) bits.push(0);
    var bytes = [];
    for (var i = 0; i < bits.length; i += 8) {
      var v = 0;
      for (var j = 0; j < 8; j++) v = (v << 1) | bits[i + j];
      bytes.push(v);
    }
    var pad = [0xec, 0x11], p = 0;
    while (bytes.length < dataCw) bytes.push(pad[(p++) % 2]);
    var gf = qrGf();
    var blocks = [], eccs = [], off = 0;
    for (var i = 0; i < spec[1].length; i++) {
      var blk = bytes.slice(off, off + spec[1][i]);
      off += spec[1][i];
      blocks.push(blk);
      eccs.push(qrEcc(blk, spec[0], gf));
    }
    var out = [], maxLen = 0;
    for (var i = 0; i < blocks.length; i++) maxLen = Math.max(maxLen, blocks[i].length);
    for (var c = 0; c < maxLen; c++) for (var i = 0; i < blocks.length; i++) {
      if (c < blocks[i].length) out.push(blocks[i][c]);
    }
    for (var c = 0; c < spec[0]; c++) for (var i = 0; i < eccs.length; i++) out.push(eccs[i][c]);
    return out;
  }

  function qrMatrix(text) {
    var version = 0;
    for (var v = 1; v <= 6; v++) {
      var spec = QR_EC_BLOCKS[v], cap = 0;
      for (var i = 0; i < spec[1].length; i++) cap += spec[1][i];
      if (text.length <= cap - 2) { version = v; break; } // 12-bit header overhead
    }
    if (!version) return null; // longer than v6-M holds (106 bytes) — caller hides the QR
    var size = 17 + 4 * version;
    var m = [], fn = [];
    for (var r = 0; r < size; r++) { m.push(new Array(size).fill(0)); fn.push(new Array(size).fill(false)); }
    var setFn = function (r, c, val) { m[r][c] = val ? 1 : 0; fn[r][c] = true; };

    var finder = function (r0, c0) {
      for (var dr = -1; dr <= 7; dr++) for (var dc = -1; dc <= 7; dc++) {
        var rr = r0 + dr, cc = c0 + dc;
        if (rr < 0 || rr >= size || cc < 0 || cc >= size) continue;
        var dark = dr >= 0 && dr <= 6 && dc >= 0 && dc <= 6 &&
                   (dr === 0 || dr === 6 || dc === 0 || dc === 6 || (dr >= 2 && dr <= 4 && dc >= 2 && dc <= 4));
        setFn(rr, cc, dark);
      }
    };
    finder(0, 0); finder(0, size - 7); finder(size - 7, 0);

    for (var i = 8; i < size - 8; i++) { // timing
      if (!fn[6][i]) setFn(6, i, i % 2 === 0);
      if (!fn[i][6]) setFn(i, 6, i % 2 === 0);
    }

    if (QR_ALIGN[version]) { // single alignment pattern for v2-6
      var ap = QR_ALIGN[version];
      for (var dr = -2; dr <= 2; dr++) for (var dc = -2; dc <= 2; dc++) {
        setFn(ap + dr, ap + dc, Math.max(Math.abs(dr), Math.abs(dc)) !== 1);
      }
    }

    setFn(size - 8, 8, 1); // dark module
    for (var i = 0; i <= 8; i++) { // reserve format areas (filled per-mask below)
      if (i !== 6) {
        if (!fn[8][i]) setFn(8, i, 0);
        if (!fn[i][8]) setFn(i, 8, 0);
      }
    }
    for (var i = 0; i < 8; i++) {
      if (!fn[8][size - 1 - i]) setFn(8, size - 1 - i, 0);
      if (!fn[size - 1 - i][8]) setFn(size - 1 - i, 8, 0);
    }

    var cw = qrCodewords(text, version);
    var dataBits = [];
    for (var i = 0; i < cw.length; i++) for (var j = 7; j >= 0; j--) dataBits.push((cw[i] >> j) & 1);
    var k = 0, upward = true;
    for (var col = size - 1; col > 0; col -= 2) { // zigzag placement
      if (col === 6) col--;
      for (var i = 0; i < size; i++) {
        var r = upward ? size - 1 - i : i;
        for (var dc = 0; dc < 2; dc++) {
          var c = col - dc;
          if (!fn[r][c]) m[r][c] = dataBits[k++] || 0; // missing = remainder bits (0)
        }
      }
      upward = !upward;
    }

    var maskBit = function (mask, r, c) {
      switch (mask) {
        case 0: return (r + c) % 2 === 0;
        case 1: return r % 2 === 0;
        case 2: return c % 3 === 0;
        case 3: return (r + c) % 3 === 0;
        case 4: return (Math.floor(r / 2) + Math.floor(c / 3)) % 2 === 0;
        case 5: return (r * c) % 2 + (r * c) % 3 === 0;
        case 6: return ((r * c) % 2 + (r * c) % 3) % 2 === 0;
        default: return ((r + c) % 2 + (r * c) % 3) % 2 === 0;
      }
    };
    var formatBits = function (mask) { // BCH(15,5) of EC level M (00) + mask, XOR 0x5412
      var d = mask, rem = d << 10, g = 0x537;
      for (var i = 14; i >= 10; i--) if ((rem >> i) & 1) rem ^= g << (i - 10);
      return ((d << 10) | (rem & 0x3ff)) ^ 0x5412;
    };
    var penalty = function (mm) { // adjacency runs + dark ratio: enough to pick a sane mask
      var p = 0, dark = 0;
      for (var r = 0; r < size; r++) {
        var runR = 1, runC = 1;
        for (var c = 0; c < size; c++) {
          if (mm[r][c]) dark++;
          if (c > 0) {
            if (mm[r][c] === mm[r][c - 1]) { runR++; if (runR === 5) p += 3; else if (runR > 5) p++; } else runR = 1;
            if (mm[c][r] === mm[c - 1][r]) { runC++; if (runC === 5) p += 3; else if (runC > 5) p++; } else runC = 1;
          }
        }
      }
      p += Math.floor(Math.abs(dark * 100 / (size * size) - 50) / 5) * 10;
      return p;
    };

    var best = null, bestScore = Infinity;
    for (var mask = 0; mask < 8; mask++) {
      var mm = [];
      for (var r = 0; r < size; r++) mm.push(m[r].slice());
      for (var r = 0; r < size; r++) for (var c = 0; c < size; c++) {
        if (!fn[r][c] && maskBit(mask, r, c)) mm[r][c] ^= 1;
      }
      var f = formatBits(mask);
      for (var i = 0; i < 15; i++) {
        var on = ((f >> i) & 1) === 1 ? 1 : 0;
        if (i < 6) mm[i][8] = on;
        else if (i < 8) mm[i + 1][8] = on;
        else mm[size - 15 + i][8] = on;
        if (i < 8) mm[8][size - 1 - i] = on;
        else if (i < 9) mm[8][7] = on;
        else mm[8][14 - i] = on;
      }
      var score = penalty(mm);
      if (score < bestScore) { bestScore = score; best = mm; }
    }
    return best;
  }

  function renderQrSvg(text, el) {
    var mtx = qrMatrix(text);
    if (!mtx) { el.style.display = "none"; el.innerHTML = ""; return false; }
    var n = mtx.length, q = 4; // spec quiet zone
    var d = "";
    for (var r = 0; r < n; r++) for (var c = 0; c < n; c++) {
      if (mtx[r][c]) d += "M" + (c + q) + " " + (r + q) + "h1v1h-1z";
    }
    var dim = n + q * 2;
    el.innerHTML = '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ' + dim + ' ' + dim + '" width="148" height="148" shape-rendering="crispEdges"><rect width="' + dim + '" height="' + dim + '" fill="#fff"/><path d="' + d + '" fill="#000"/></svg>';
    el.style.display = "";
    return true;
  }

  function generateSessionCode() {
    var chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"; // no 0/O/1/I/l ambiguity
    var arr = new Uint8Array(6);
    crypto.getRandomValues(arr);
    var code = "";
    for (var i = 0; i < 6; i++) code += chars[arr[i] % chars.length];
    return code;
  }

  /* ───── Front-and-center pairing overlay (desktop) ─────
     A compact "Pair a phone" button on the primary card opens a big, centered
     QR overlay — the desktop's prominent pairing surface. It auto-closes the
     moment a phone joins (a phone_join ping relayed through the room, with the
     first delivery as a fallback). */
  function updatePairButton() {
    // Three states, so a running-but-unpaired session is visible on the card
    // (a phone user who tapped this by mistake could not see it was running —
    // "End session" was a thousand pixels down in Options).
    if (pairPhoneBtnEl) {
      pairPhoneBtnEl.textContent = (phoneSessionCode && !phoneLinkConnected) ? "📱 Link down · " + phoneSessionCode + " — reconnecting"
        : phoneJoined ? "📱 Phone paired ✓"
        : phoneSessionCode ? "📱 Waiting for phone · " + phoneSessionCode
        : "📱 Pair a phone";
      pairPhoneBtnEl.classList.toggle("linkdown", Boolean(phoneSessionCode && !phoneLinkConnected));
    }
    // The phone-side twin: reflects THIS device's join (the desktop side above
    // reflects a phone having joined this desktop). Both live on the primary
    // card because the same page serves both ends of the link.
    if (pairDesktopBtnEl) pairDesktopBtnEl.textContent = joinedSessionCode ? "🖥 Paired to desktop " + joinedSessionCode + " ✓" : "🖥 Pair to a desktop";
    if (bigPairBtnEl) bigPairBtnEl.style.display = joinedSessionCode ? "none" : "";
  }

  /* ───── "Pair to a desktop" overlay (phone side) ─────
     The mirror of the desktop's QR overlay: type the code the desktop shows.
     Reachable from the primary card AND the big-button top row (a solo phone
     on the "always" override has no other way to a desktop — the overlay
     covers the card). Joining goes through joinDesktopSession(), the same
     path as the Options "Join desktop" row. */
  function openJoinOverlay() {
    if (!joinOverlayEl) return;
    if (joinCodeInputEl) joinCodeInputEl.value = joinedSessionCode || "";
    if (joinStatusEl) {
      joinStatusEl.textContent = joinedSessionCode
        ? "Paired to desktop " + joinedSessionCode + " — what you dictate here lands on that desktop's clipboard."
        : "";
      joinStatusEl.className = joinedSessionCode ? "ok" : "";
    }
    if (joinLeaveBtnEl) joinLeaveBtnEl.style.display = joinedSessionCode ? "" : "none";
    if (joinGoBtnEl) joinGoBtnEl.textContent = joinedSessionCode ? "Switch" : "Join";
    joinOverlayEl.classList.add("show");
    if (joinCodeInputEl && !joinedSessionCode) { try { joinCodeInputEl.focus(); } catch (_) {} }
  }

  /* ───── Report a mistake (2026-11-21, "reports to cloud") ─────
     A missed word or any other problem goes to the Worker's /api/report, which
     stores it in D1 (eleven-reports) so reports from every device are in one
     place and can be queried directly. A report is NOT a dictation: it never
     touches the status line, the clipboard or a beep, so the one-outcome rule
     for takes is untouched. A missed word can also be added to this device's
     vocabulary in the same step — that happens locally, before the upload, so
     the fix does not depend on the network. Shared mode only (the access code
     authorizes the write; a BYO-key device is told so). */
  let reportCtx = null;   // { noteText, noteCreatedAt, service } or null for a general problem
  let reportClosing = null;

  function openReport(ctx) {
    if (!reportOverlayEl) return;
    if (reportClosing) { clearTimeout(reportClosing); reportClosing = null; }
    reportCtx = ctx || null;
    var hasNote = Boolean(reportCtx && reportCtx.noteText && reportCtx.noteText.trim());
    if (reportTitleEl) reportTitleEl.textContent = hasNote ? "Report a mistake" : "Report a problem";
    if (reportNoteEl) reportNoteEl.textContent = hasNote ? reportCtx.noteText.trim() : "";
    if (reportExpectedEl) reportExpectedEl.value = "";
    if (reportDetailsEl) reportDetailsEl.value = "";
    if (reportAddVocabEl) reportAddVocabEl.checked = true;
    if (reportStatusEl) { reportStatusEl.textContent = ""; reportStatusEl.className = ""; }
    if (reportSendBtnEl) reportSendBtnEl.disabled = !SHARED_MODE;
    if (!SHARED_MODE && reportStatusEl) {
      reportStatusEl.textContent = "Reports need the shared access code; this device uses its own ElevenLabs key. A missed word can still be added to the vocabulary in Vocabulary.";
      reportStatusEl.className = "err";
    }
    reportOverlayEl.classList.add("show");
    try { (hasNote ? reportExpectedEl : reportDetailsEl).focus(); } catch (e) {}
  }

  function closeReport() {
    if (reportClosing) { clearTimeout(reportClosing); reportClosing = null; }
    if (reportOverlayEl) reportOverlayEl.classList.remove("show");
    reportCtx = null;
  }

  // The timing row of the take that wrote the note (the nearest within two
  // minutes), trimmed to what helps a diagnosis. Durations and classes only.
  function timingRowFor(createdAt) {
    try {
      var at = new Date(createdAt).getTime();
      if (!isFinite(at)) return null;
      var log = JSON.parse(localStorage.getItem(TIMING_LOG_KEY) || "[]");
      var best = null, bestGap = 120000;
      for (var i = 0; i < log.length; i++) {
        var gap = Math.abs(new Date(log[i].at).getTime() - at);
        if (isFinite(gap) && gap <= bestGap) { best = log[i]; bestGap = gap; }
      }
      if (!best) return null;
      return trimTimingRow(best);
    } catch (e) { return null; }
  }

  // A timing row cut to what helps a diagnosis. Durations, sizes and error
  // classes only — never a URL, a header or any text.
  var TIMING_REPORT_KEYS = ["at", "outcome", "stage", "errKind", "deadline", "recMs", "total", "upload", "service",
    "elMs", "kb", "keyterms", "diarize", "path", "pathNote", "primary", "provider", "fallback", "attempts", "reach",
    "spk", "spkBy", "spkCut", "startMs", "micFresh"];
  function trimTimingRow(row) {
    var out = {};
    TIMING_REPORT_KEYS.forEach(function (k) { if (row && row[k] !== undefined) out[k] = row[k]; });
    return out;
  }

  // The newest few takes' rows, for a report that is not about one note: a
  // failed take leaves no note, and its row is the evidence.
  function recentTimingRows(n) {
    try {
      var log = JSON.parse(localStorage.getItem(TIMING_LOG_KEY) || "[]");
      if (!Array.isArray(log) || !log.length) return null;
      return log.slice(0, n).map(trimTimingRow);
    } catch (e) { return null; }
  }

  // [RELIABILITY] A failed take reports itself to the cloud log: its timing
  // row and error type only, never the note. A work desktop that is wiped at
  // logoff then still leaves the evidence (2026-11-22: a long take failed on a
  // remote desktop that no longer exists, and its timing log went with it).
  // Shared mode only; sent while no take runs; retried while the page is open.
  function queueAutoReport(entry) {
    try {
      if (!SHARED_MODE || !entry || !entry.errKind) return;
      autoReportQueue.push({
        kind: "auto",
        details: "Automatic report: a take FAILED (" + entry.errKind + (entry.stage ? " at " + entry.stage : "") +
          (typeof entry.total === "number" ? " after " + Math.round(entry.total / 1000) + " s" : "") + "; " +
          fmtMinSec((entry.recMs || 0) / 1000) + " recorded, " + (entry.kb || 0) + " KB" +
          (entry.attempts > 1 ? ", uploaded " + entry.attempts + " times" : "") +
          (entry.reach === "down" ? "; this computer could not reach the server" : "") + ").",
        service: entry.primary || "",
        device: bigButtonActive() ? "phone" : "desktop",
        userAgent: (navigator.userAgent || "").slice(0, 300),
        timing: trimTimingRow(entry),
      });
      while (autoReportQueue.length > 10) autoReportQueue.shift();
      flushAutoReports(2000);
    } catch (e) {}
  }

  function flushAutoReports(delay) {
    if (autoReportTimer || !autoReportQueue.length) return;
    autoReportTimer = setTimeout(sendAutoReport, delay || 0);
  }

  async function sendAutoReport() {
    autoReportTimer = null;
    if (!autoReportQueue.length) return;
    if (recording || stopping || finishing || recovering || rescueBusy || startInFlight) { flushAutoReports(10000); return; }
    var item = autoReportQueue[0];
    var sent = false;
    try {
      var ctrl = (typeof AbortController !== "undefined") ? new AbortController() : null;
      var timer = setTimeout(function () { try { if (ctrl) ctrl.abort(); } catch (e) {} }, 10000);
      var res = await fetch("/api/report", {
        method: "POST",
        headers: { "content-type": "application/json", "x-app-auth": passphraseEl.value.trim() },
        body: JSON.stringify(item),
        signal: ctrl ? ctrl.signal : undefined,
      });
      clearTimeout(timer);
      // A refusal that can never succeed (no access code, no report storage) is dropped.
      sent = Boolean(res && (res.ok || (res.status >= 400 && res.status < 500) || res.status === 503));
    } catch (e) {}
    if (sent) autoReportQueue.shift();
    flushAutoReports(sent ? 500 : 60000);
  }

  // Add one term to this device's custom vocabulary (once, case-insensitively).
  function addVocabularyTerm(term) {
    var t = String(term || "").replace(/\\s+/g, " ").trim().slice(0, 49);
    if (!t || !keytermsEl) return false;
    var lines = keytermsEl.value.split("\\n").map(function (l) { return l.trim(); }).filter(Boolean);
    if (lines.some(function (l) { return l.toLowerCase() === t.toLowerCase(); })) return false;
    lines.push(t);
    keytermsEl.value = lines.join("\\n");
    saveSettings();
    try { updateKeytermHint(); } catch (e) {}
    return true;
  }

  async function sendReport() {
    if (!reportSendBtnEl || reportSendBtnEl.disabled) return;
    var expected = (reportExpectedEl ? reportExpectedEl.value : "").trim();
    var details = (reportDetailsEl ? reportDetailsEl.value : "").trim();
    if (!expected && !details) {
      reportStatusEl.textContent = "Say what went wrong, or type the word it missed.";
      reportStatusEl.className = "err";
      return;
    }
    var added = false;
    if (expected && reportAddVocabEl && reportAddVocabEl.checked) added = addVocabularyTerm(expected);
    var ctx = reportCtx || {};
    var body = {
      kind: expected ? "word" : "problem",
      expected: expected,
      details: details,
      noteText: ctx.noteText || "",
      noteCreatedAt: ctx.noteCreatedAt ? new Date(ctx.noteCreatedAt).getTime() : null,
      service: ctx.service || "",
      device: bigButtonActive() ? "phone" : "desktop",
      userAgent: (navigator.userAgent || "").slice(0, 300),
      // A note's report carries that take's row; any other report the newest
      // few (a failed take has no note, and its row is the evidence).
      timing: ctx.noteCreatedAt ? timingRowFor(ctx.noteCreatedAt) : recentTimingRows(5),
    };
    reportSendBtnEl.disabled = true;
    reportStatusEl.textContent = "Sending…";
    reportStatusEl.className = "";
    var ctrl = new AbortController();
    var timer = setTimeout(function () { ctrl.abort(); }, 15000);
    try {
      var r = await fetch("/api/report", {
        method: "POST",
        headers: { "content-type": "application/json", "x-app-auth": passphraseEl.value.trim() },
        body: JSON.stringify(body),
        signal: ctrl.signal,
      });
      var j = {};
      try { j = JSON.parse(await r.text()); } catch (e) {}
      if (!r.ok) throw new Error((j && j.error) || ("HTTP " + r.status));
      reportStatusEl.textContent = "Report sent." + (added ? " “" + expected + "” is now in your vocabulary." : "");
      reportStatusEl.className = "ok";
      reportClosing = setTimeout(closeReport, 1600);
    } catch (e) {
      var why = (e && e.name === "AbortError") ? "no answer in 15 s" : String((e && e.message) || e);
      reportStatusEl.textContent = "Not sent (" + why + "). Your text is still here, so try again." +
        (added ? " “" + expected + "” was added to your vocabulary." : "");
      reportStatusEl.className = "err";
    } finally {
      clearTimeout(timer);
      reportSendBtnEl.disabled = !SHARED_MODE;
    }
  }

  function reportKindLabel(kind) {
    return kind === "word" ? "missed word" : (kind === "auto" ? "failed take (automatic)" : "problem");
  }

  function reportAsText(r) {
    return new Date(r.created_at).toLocaleString() + " · " + reportKindLabel(r.kind) +
      (r.service ? " · " + r.service : "") + (r.device ? " · " + r.device : "") + "\\n" +
      (r.expected ? "Word: " + r.expected + "\\n" : "") +
      (r.details ? "What went wrong: " + r.details + "\\n" : "") +
      (r.note_text ? "Note: " + r.note_text + "\\n" : "");
  }

  async function showReports() {
    if (!reportsListEl) return;
    if (reportsListEl.style.display !== "none") {
      reportsListEl.style.display = "none";
      if (showReportsBtnEl) showReportsBtnEl.textContent = "Show sent reports";
      return;
    }
    reportsListEl.style.display = "";
    if (showReportsBtnEl) showReportsBtnEl.textContent = "Hide reports";
    if (!SHARED_MODE) { reportsListEl.innerHTML = '<div class="hint">Reports need the shared access code.</div>'; return; }
    reportsListEl.innerHTML = '<div class="hint">Loading…</div>';
    try {
      var r = await fetch("/api/reports", { headers: { "x-app-auth": passphraseEl.value.trim() } });
      var j = {};
      try { j = JSON.parse(await r.text()); } catch (e) {}
      if (!r.ok) throw new Error((j && j.error) || ("HTTP " + r.status));
      renderReports(j.reports || []);
    } catch (e) {
      reportsListEl.innerHTML = "";
      var err = document.createElement("div");
      err.className = "status err";
      err.textContent = "Could not load reports (" + String((e && e.message) || e) + ").";
      reportsListEl.append(err);
    }
  }

  function renderReports(list) {
    reportsListEl.innerHTML = "";
    if (!list.length) { reportsListEl.innerHTML = '<div class="hint">No reports yet.</div>'; return; }
    var top = document.createElement("div");
    top.className = "row";
    var all = document.createElement("button");
    all.textContent = "Copy all " + list.length;
    all.title = "Copy every report as text, to paste where it will be fixed";
    all.onclick = function () { copyText(list.map(reportAsText).join("\\n")); };
    top.append(all);
    reportsListEl.append(top);
    list.forEach(function (rep) {
      var item = document.createElement("div");
      item.className = "report-item";
      var meta = document.createElement("div");
      meta.className = "report-meta";
      meta.textContent = new Date(rep.created_at).toLocaleString() + " · " + reportKindLabel(rep.kind) +
        (rep.service ? " · " + rep.service : "") + (rep.device ? " · " + rep.device : "");
      var body = document.createElement("div");
      body.textContent = (rep.expected ? "“" + rep.expected + "”" + (rep.details ? ": " : "") : "") + (rep.details || "");
      item.append(meta, body);
      if (rep.note_text) {
        var note = document.createElement("div");
        note.className = "report-note";
        note.textContent = rep.note_text;
        item.append(note);
      }
      var row = document.createElement("div");
      row.className = "row";
      row.style.marginTop = "6px";
      var del = document.createElement("button");
      del.textContent = "Delete";
      del.onclick = async function () {
        del.disabled = true;
        try {
          var r = await fetch("/api/reports/" + encodeURIComponent(rep.id), { method: "DELETE", headers: { "x-app-auth": passphraseEl.value.trim() } });
          if (!r.ok) throw new Error("HTTP " + r.status);
          item.remove();
        } catch (e) { del.disabled = false; del.textContent = "Delete failed, retry"; }
      };
      row.append(del);
      item.append(row);
      reportsListEl.append(item);
    });
  }

  function closeJoinOverlay() {
    if (joinOverlayEl) joinOverlayEl.classList.remove("show");
  }

  function openPairOverlay() {
    if (!phoneSessionCode) startPhoneSession();
    if (!phoneSessionCode) return; // session start failed (no room support)
    var joinUrl = window.location.origin + "/?join=" + phoneSessionCode;
    if (pairQrEl) renderQrSvg(joinUrl, pairQrEl);
    if (pairCodeEl) pairCodeEl.textContent = phoneSessionCode;
    var pairTitleEl = document.getElementById("pairTitle");
    if (pairTitleEl) pairTitleEl.textContent = phoneJoined ? "Phone paired ✓ — code " + phoneSessionCode : "Scan to pair your phone";
    if (pairStatusEl) {
      pairStatusEl.textContent = phoneJoined ? "Phone paired — dictate away." : "Waiting for your phone to scan…";
      pairStatusEl.className = phoneJoined ? "ok" : "";
    }
    if (pairOverlayEl) pairOverlayEl.classList.add("show");
    updatePairButton();
  }

  function closePairOverlay() {
    if (pairOverlayEl) pairOverlayEl.classList.remove("show");
  }

  // The desktop learns a phone joined (phone_join ping, or the first delivery as
  // a fallback): close the QR overlay and reflect the paired state.
  function onPhoneJoined() {
    var wasJoined = phoneJoined;
    phoneJoined = true;
    closePairOverlay();
    updatePairButton();
    return wasJoined;
  }

  // Phone side: tell the desktop a phone has joined so its pairing QR overlay
  // can close immediately (instead of waiting for the first dictation). Best-
  // effort and fire-and-forget — relayed through the room to listeners, NOT
  // buffered (only phone_delivery is). If no desktop is listening yet, the
  // overlay simply closes on the first delivery instead.
  function notifyDesktopOfJoin(code) {
    if (!code) return;
    try {
      fetch("/api/session/" + code + "/deliver", {
        method: "POST",
        headers: linkAuthHeaders({ "Content-Type": "application/json" }),
        body: JSON.stringify({ message_type: "phone_join" }),
      }).catch(function () {});
    } catch (e) {}
  }

  // Phone side: tell the desktop this phone LEFT, so its "Phone paired ✓" does
  // not stay lit over a phone that is gone (a clinician would dictate into a
  // link with no mic on it). Same relay as phone_join: best-effort, unbuffered
  // — a missed ping leaves the desktop's cue stale until the next join, never
  // costs text. Fired BEFORE the join is cleared (needs the code).
  function notifyDesktopOfLeave(code) {
    if (!code) return;
    try {
      fetch("/api/session/" + code + "/deliver", {
        method: "POST",
        headers: linkAuthHeaders({ "Content-Type": "application/json" }),
        body: JSON.stringify({ message_type: "phone_leave" }),
      }).catch(function () {});
    } catch (e) {}
  }

  // Phone side: tell the desktop the phone has started/stopped capturing, so the
  // desktop can show a live "phone is recording" indicator before any text
  // lands. Like phone_join, this is best-effort, fire-and-forget, and relayed to
  // listeners but NOT buffered (only phone_delivery is) — a missed ping just
  // means the desktop misses the cue, never a lost dictation. Gated on a join so
  // an unpaired device never POSTs. state: "start" | "stop".
  function notifyDesktopRecording(state) {
    if (!joinedSessionCode) return;
    try {
      fetch("/api/session/" + joinedSessionCode + "/deliver", {
        method: "POST",
        headers: linkAuthHeaders({ "Content-Type": "application/json" }),
        body: JSON.stringify({ message_type: "phone_recording", state: state }),
      }).catch(function () {});
    } catch (e) {}
  }

  // Desktop side: reflect the paired phone's capture state. "recording" while
  // the phone holds the button, "transcribing" after release (upload in flight),
  // "off" once the delivery lands. A safety timer auto-clears it if a stop/
  // delivery ping is missed (the indicator is a cue, never load-bearing). Only
  // the desktop (a paired-but-not-joined device) shows it.
  function setPhoneRecIndicator(state) {
    if (phoneRecTimer) { clearTimeout(phoneRecTimer); phoneRecTimer = null; }
    if (!phoneRecBadgeEl) return;
    if (joinedSessionCode || state === "off" || !state) {
      phoneRecBadgeEl.style.display = "none";
      phoneRecBadgeEl.textContent = "";
      phoneRecBadgeEl.className = "";
      return;
    }
    var label = state === "transcribing" ? "Phone finished — transcribing…" : "Phone is recording…";
    phoneRecBadgeEl.className = state === "transcribing" ? "xcribe" : "rec";
    phoneRecBadgeEl.innerHTML = "";
    var dot = document.createElement("span");
    dot.className = "recdot";
    phoneRecBadgeEl.appendChild(dot);
    phoneRecBadgeEl.appendChild(document.createTextNode(" " + label));
    phoneRecBadgeEl.style.display = "inline-flex";
    // Auto-clear: a long-but-bounded window for recording (a missed "stop" must
    // not leave the dot pulsing forever); a tight one for transcribing (the
    // batch upload deadline plus margin) so a missed delivery clears it too.
    var ttl = state === "transcribing" ? (SLOW_SERVICE_FLOOR_MS + UPLOAD_TIMEOUT_EXTRA_MAX_MS + 8000) : 600000; // the phone may be allowing the slow-service floor
    phoneRecTimer = setTimeout(function () { setPhoneRecIndicator("off"); }, ttl);
  }

  /* ───── Mic tips: keep other voices out (onboarding nudge) ─────
     iOS Voice Isolation is the single most effective lever against bystander
     speech (it filters at the OS level), but it is manual and undetectable from
     the web — so we surface it as a one-time tip, plus the universal close-mic
     and push-to-talk-discipline habits. Shown once on the phone surface. */
  function isLikelyIOS() {
    try {
      var ua = navigator.userAgent || "";
      if (/iPad|iPhone|iPod/.test(ua)) return true;
      // iPadOS 13+ reports as Mac — distinguish by touch support.
      if (navigator.platform === "MacIntel" && (navigator.maxTouchPoints || 0) > 1) return true;
    } catch (e) {}
    return false;
  }

  // One-shot iOS level seed (the foolproof piece): a quiet iPhone mic reads
  // close to the flatline, so a colleague who never opens Advanced gets a weak
  // recording. Seed a MODEST makeup gain so a normal voice reads well out of
  // the box. (Until 2026-11-21 it also lowered the noise gate.) Deterministic + observable (gain:Nx in
  // micDiag) and a dead mic still reads 0 (gain x 0 = 0) — unlike browser AGC,
  // which is opaque and can mask a dying mic / pump the gate open / boost a
  // bystander into the kept speaker. Strictly additive + versioned (NO _v9
  // bump): runs once per IOS_AUDIO_SEED_VERSION, never on a hand-tuned device,
  // and (gated on isLikelyIOS) never touches desktop. Pass 1 stays the loud
  // backstop for any residual under-gain.
  function seedIosAudioDefaults() {
    if (!isLikelyIOS()) return;                          // iOS-only: the root cause + VPIO story are iPhone-specific
    if (audioUserTuned) return;                          // respect a deliberately tuned device
    if (audioSeedVersion >= IOS_AUDIO_SEED_VERSION) return; // one-shot per version
    micGainEl.value = String(IOS_SEED_MIC_GAIN);
    audioSeedVersion = IOS_AUDIO_SEED_VERSION;
    saveSettingsNow();
  }

  function showMicTips() {
    if (!micTipsEl) return;
    var ios = isLikelyIOS();
    if (micTipsIosEl)     micTipsIosEl.style.display     = ios ? "" : "none";
    if (micTipsAndroidEl) micTipsAndroidEl.style.display = ios ? "none" : "";
    micTipsEl.classList.add("show");
  }

  function closeMicTips() {
    if (micTipsEl) micTipsEl.classList.remove("show");
    if (!micTipsSeen) { micTipsSeen = true; saveSettingsNow(); } // a dismissal counts as seen — don't auto-nag again
  }

  // Auto-show once on the phone (big-button) surface, until dismissed.
  function maybeAutoShowMicTips() {
    if (micTipsSeen || micTipsAutoShown) return;
    if (!bigButtonActive()) return; // the nudge is for the phone surface, not a plain desktop
    micTipsAutoShown = true;
    showMicTips();
  }

  function setPhoneLinkUI(connected) {
    phoneLinkConnected = connected;
    updatePairButton(); // the visible cue: the Options code badge is hidden since 2026-11-21
    if (!phoneCodeBadgeEl || !phoneSessionCode) return;
    phoneCodeBadgeEl.textContent = connected ? phoneSessionCode : phoneSessionCode + " ⚠";
    phoneCodeBadgeEl.style.color = connected ? "var(--accent)" : "var(--danger)";
    phoneCodeBadgeEl.title = connected ? "" : "Link to the session room dropped — reconnecting";
  }

  function startPhoneSession() {
    if (phoneSessionCode) return; // already active (possibly mid-reconnect)
    phoneSessionCode   = generateSessionCode();
    remoteCommitted    = "";
    remoteHasDelivery  = false;
    phoneJoined        = false;
    lastDeliveryId     = "";
    recentDeliveryIds  = [];
    pendingCopyText    = "";
    phoneReconnectDelayMs = 0;

    // This click is a user gesture: warm the beep context now so this tab's
    // success/failure cues stay audible later, when it is behind Citrix/Cerner.
    warmBeepCtx();

    beginPhoneSession("Phone session ready. Code: " + phoneSessionCode);
    updatePairButton();
    saveSettingsNow(); // session survives a reload — see restorePhoneLink
  }

  // Shared by startPhoneSession and the boot-time resume: shows the session UI,
  // opens the listener socket, and arms the heartbeat.
  function beginPhoneSession(statusMsg) {
    phoneCodeBadgeEl.style.display = "";
    setPhoneLinkUI(true);
    phoneStopBtnEl.style.display = "";
    phoneStartBtnEl.style.display = "none";
    if (phoneCodeHintEl) {
      phoneCodeHintEl.textContent = "Scan the QR with the phone camera, or open this page on the phone and enter the code above.";
      phoneCodeHintEl.style.display = "";
    }
    if (phoneQrEl) {
      var joinUrl = window.location.origin + "/?join=" + phoneSessionCode;
      phoneQrEl.setAttribute("data-join-url", joinUrl);
      renderQrSvg(joinUrl, phoneQrEl);
    }
    connectPhoneSessionWs();
    phoneLastPongAt = Date.now();
    if (!phonePingTimer) phonePingTimer = setInterval(phoneHeartbeat, PHONE_PING_INTERVAL_MS);
    // Poll fallback: a no-op every tick the WS is OPEN; the safety net when it
    // is not (see pollLatestDeliveries).
    if (!phonePollTimer) phonePollTimer = setInterval(function () { pollLatestDeliveries(false); }, POLL_LATEST_MS);
    var authWarn = linkAuthSetupWarning();
    setStatus(statusMsg + authWarn, authWarn ? "err" : "ok");
  }

  // Boot restore: the codes persist in settings so an iOS PWA kill or a tab
  // reload cannot break the pairing. The desktop reconnects to the same room
  // (the room replays a delivery it missed; lastDeliveryId also persists, so
  // the replay cannot double-copy); the phone simply keeps relaying to the
  // code it had.
  function restorePhoneLink() {
    // QR join: the desktop's QR encodes /?join=<code> — joining by scan is the
    // same one-tap action as entering the code, and it persists the same way.
    var joinParam = "";
    try {
      joinParam = (new URLSearchParams(window.location.search).get("join") || "").toUpperCase().replace(/[^A-Z0-9]/g, "");
    } catch (e) {}
    if (joinParam && joinParam.length >= 4 && joinParam.length <= 8) {
      joinedSessionCode = joinParam;
      saveSettingsNow();
      try { history.replaceState(null, "", window.location.pathname); } catch (e) {}
      notifyDesktopOfJoin(joinParam); // a fresh QR scan: close the desktop's pairing overlay
      var scanAuthWarn = linkAuthSetupWarning();
      setStatus("Joined session " + joinParam + " (scanned). Start recording to send audio to the desktop." + scanAuthWarn, scanAuthWarn ? "err" : "ok");
    }
    if (phoneSessionCode) {
      beginPhoneSession("Phone session resumed (code " + phoneSessionCode + ").");
      // No user gesture at boot, so beepCtx cannot be warmed yet — arm it on
      // the first interaction instead, or the listener's cues stay silent.
      var warm = function() { warmBeepCtx(); };
      document.addEventListener("pointerdown", warm, { once: true });
      document.addEventListener("keydown", warm, { once: true });
    }
    if (joinedSessionCode) {
      if (phoneJoinInputEl) phoneJoinInputEl.value = joinedSessionCode;
      if (phoneJoinBadgeEl) phoneJoinBadgeEl.style.display = "";
      if (phoneLeaveBtnEl)  phoneLeaveBtnEl.style.display = "";
      updatePairButton(); // the "Paired to desktop ✓" twin reflects the restored join
      // Crash recovery: a phone that died after transcribing but before its
      // delivery landed boots with the text still queued — flush it now.
      if (deliveryQueue.length) backgroundFlush();
    }
    updateQueueChip(); // undelivered notes surface immediately at boot, joined or not
  }

  /* ── Phone-link auth ──
     When this deployment runs in shared mode, the Worker requires the access
     code on every /api/session route (see the server's session-route
     protection block): fetches carry it as the x-phone-auth header; the
     WebSocket cannot set headers, so it rides ?auth= on the upgrade URL (the
     documented sharp edge: never log request URLs in the Worker). When the
     user has no code saved these return empty and the server answers 401 —
     the poll/delivery paths below turn that into a LOUD, named failure
     (never a silent dead link). */
  function linkAuthValue() {
    return (passphraseEl && passphraseEl.value ? passphraseEl.value : "").trim();
  }
  function linkAuthHeaders(h) {
    h = h || {};
    var p = linkAuthValue();
    if (p) h["x-phone-auth"] = p;
    return h;
  }
  function linkAuthQuery() {
    var p = linkAuthValue();
    return p ? "?auth=" + encodeURIComponent(p) : "";
  }
  // Missing-code warning for the join/pair statuses: catching it at link setup
  // beats diagnosing 401s after the first dictation already needed delivering.
  function linkAuthSetupWarning() {
    return (SHARED_MODE && !linkAuthValue())
      ? " ⚠ This server requires the access code for the phone link — enter it under Access, or deliveries will be refused."
      : "";
  }
  // A 401 from a background poll: surface the fix once, loudly, without
  // stomping a live dictation's status line (the delivery path carries its
  // own named failure).
  function noteLinkAuthDenied(where) {
    linkAuthDenied = true;
    if (linkAuthWarned || recording || stopping || finishing) return;
    linkAuthWarned = true;
    setStatus("⚠ " + where + " was REFUSED: this server requires the access code for the phone link. Enter it under Access — nothing delivers until then.", "err");
  }

  function connectPhoneSessionWs() {
    var code = phoneSessionCode;
    if (!code) return;
    var proto = window.location.protocol === "https:" ? "wss:" : "ws:";
    var ws = new WebSocket(proto + "//" + window.location.host + "/api/session/" + code + linkAuthQuery());
    phoneSessionWs = ws;

    ws.onopen = function() {
      if (phoneSessionWs !== ws || phoneSessionCode !== code) return;
      phoneReconnectDelayMs = 0;
      phoneLastPongAt = Date.now();
      setPhoneLinkUI(true);
      // A reconnect after a drop must clear the red: the badge lost its ⚠ but
      // the status, the window wash and the "⚠ LINK DOWN" title stayed put
      // until some unrelated status overwrote them — a false FAILED beside a
      // working link is exactly how users learn to ignore red. Neutral class:
      // a healed link is not a delivered dictation.
      if (phoneLinkDropped) {
        phoneLinkDropped = false;
        setStatus("Phone link restored — code " + code + " is live again.", "");
      }
    };
    ws.onmessage = function(evt) {
      if (phoneSessionWs !== ws) return;
      phoneLastPongAt = Date.now(); // any room frame proves the link is alive
      try { handlePhoneSessionMessage(JSON.parse(evt.data)); } catch(e) {}
    };
    ws.onclose = function() {
      if (phoneSessionWs !== ws) return;
      phoneSessionWs = null;
      if (phoneSessionCode) schedulePhoneReconnect();
    };
    ws.onerror = function() { /* onclose always follows and reconnects */ };
  }

  function phoneHeartbeat() {
    if (!phoneSessionCode) return;
    var ws = phoneSessionWs;
    if (!ws || ws.readyState !== 1) return;
    try { ws.send(JSON.stringify({ message_type: "ping" })); } catch (e) {}
    if (Date.now() - phoneLastPongAt > PHONE_PONG_TIMEOUT_MS) {
      // NAT/idle timeouts can kill the socket without ever firing onclose —
      // the link looks open but is deaf. Force the close; onclose reconnects.
      try { ws.close(); } catch (e) {}
    }
  }

  function schedulePhoneReconnect() {
    setPhoneLinkUI(false);
    phoneLinkDropped = true; // before setStatus: applyWindowState titles this "LINK DOWN", not "FAILED"
    setStatus("⚠ Phone link dropped — reconnecting… (code " + phoneSessionCode + " stays valid)", "err");
    warnBeep();
    phoneReconnectDelayMs = Math.min(phoneReconnectDelayMs ? phoneReconnectDelayMs * 2 : 1000, PHONE_RECONNECT_MAX_MS);
    phoneReconnectTimer = setTimeout(function() {
      phoneReconnectTimer = null;
      if (phoneSessionCode && !phoneSessionWs) connectPhoneSessionWs();
    }, phoneReconnectDelayMs);
  }

  // Desktop-presence pill (phone, big-button surface). The phone holds no
  // socket, so before this it learned the desktop was gone only AFTER a
  // dictation came back with a zero-listener ack — the note already queued.
  // Poll the room's /status while visible on the big screen so the clinician
  // can SEE "desktop not listening" BEFORE speaking. A cue only — it never
  // gates recording (the queue + manual send catch an offline desktop), and it
  // hides on any fetch failure or an old worker's 404 so it cannot mislead.
  async function pollDesktopStatus() {
    if (!joinedSessionCode || !bigButtonActive()) { setDesktopPill(null); return; }
    if (document.visibilityState !== "visible") return;
    try {
      var res = await fetch("/api/session/" + joinedSessionCode + "/status", { headers: linkAuthHeaders() });
      if (!res.ok) {
        // A 401 means every delivery would be refused too — name the fix now,
        // BEFORE the clinician dictates into a link that cannot deliver.
        if (res.status === 401) noteLinkAuthDenied("Desktop presence check");
        setDesktopPill(null);
        return;
      }
      linkAuthDenied = false; linkAuthWarned = false; // an accepted request clears the guidance latch
      var data = JSON.parse(await res.text());
      if (!data || typeof data.listeners !== "number") { setDesktopPill(null); return; }
      setDesktopPill(data.listeners > 0);
      // Presence detected while notes wait: deliver NOW instead of riding out
      // the retry backoff — the "desktop just came back" heal.
      if (data.listeners > 0 && deliveryQueue.length) backgroundFlush();
    } catch (e) { setDesktopPill(null); }
  }

  // Last KNOWN desktop presence (true / false / null = unknown). The phone used
  // to hold no such memory, so it could not tell "no desktop was ever there"
  // (a phone-only dictation, which is a perfectly good outcome) from "the
  // desktop was listening and has gone" (a real regression worth an alarm).
  // Both landed on the same red screen + warn beep, so someone deliberately
  // dictating on the phone saw EVERY take reported as a failure — which is how
  // a loud-failure product teaches its user to ignore red.
  let desktopPresent = null;
  let desktopKnownAtStart = null; // desktopPresent as of this take's start

  function setDesktopPill(state) {
    var prev = desktopPresent;
    desktopPresent = state; // null when unknown (poll failed / not joined)
    // Say it in words when the answer CHANGES — the pill alone left the status
    // line reading "Paired … hold the button to dictate" under a red "not
    // listening", with no next step. Idle only (a mid-take status belongs to
    // the take), and only on a real transition so a steady state never nags.
    // The pill is still a cue, never a gate: recording proceeds regardless.
    if (joinedSessionCode && bigButtonActive() && !recording && !stopping && !finishing && state !== prev) {
      if (state === false) {
        setStatus("🖥 No desktop is listening for code " + joinedSessionCode + " — it may have ended the session. You can still dictate: notes queue here and send when it pairs again. Or tap Leave desktop to keep notes on this phone.", "warn");
      } else if (state === true && prev === false) {
        setStatus("🖥 Desktop is listening again — hold the button to dictate.", "");
      }
    }
    if (!bigDesktopPillEl) return;
    if (state === null || !joinedSessionCode || !bigButtonActive()) { bigDesktopPillEl.style.display = "none"; return; }
    bigDesktopPillEl.style.display = "";
    if (state) { bigDesktopPillEl.textContent = "🖥 Desktop ✓"; bigDesktopPillEl.className = "ok"; }
    else { bigDesktopPillEl.textContent = "🖥 Desktop not listening"; bigDesktopPillEl.className = "bad"; }
  }

  // Desktop returning to the foreground: the listener socket commonly dies while
  // the tab is backgrounded (browsers freeze background tabs and throttle the
  // heartbeat timer; NAT idle-timeouts kill the socket without firing onclose),
  // so a phone delivery sent meanwhile never arrived and the reconnect backoff
  // timer was itself frozen. Reconnect/verify the link the instant the clinician
  // looks at the desktop instead of waiting up to a throttled heartbeat tick —
  // the room replays the buffered delivery on reconnect, so the note lands. This
  // only NARROWS the loss window (it never force-closes a healthy socket: an open
  // one is just pinged; phoneHeartbeat's own pong-timeout decides if it's a
  // zombie). No-op on the phone (it has joinedSessionCode, not phoneSessionCode).
  function reconnectPhoneLinkIfNeeded() {
    if (!phoneSessionCode) return;
    var ws = phoneSessionWs;
    if (ws && ws.readyState === 1) { phoneHeartbeat(); return; } // open — verify, don't churn
    if (ws && ws.readyState === 0) return;                       // already connecting
    if (phoneReconnectTimer) { clearTimeout(phoneReconnectTimer); phoneReconnectTimer = null; }
    phoneReconnectDelayMs = 0;
    if (!phoneSessionWs) connectPhoneSessionWs();
  }

  // /latest poll fallback (desktop). The WS is the primary delivery path, but
  // it can be dead while a note waits at the room: background tabs are frozen
  // (heartbeat + backoff timers throttled) and NAT idle-timeouts kill sockets
  // without firing onclose. While the socket is not OPEN, sweep the room's
  // fresh deliveries through the NORMAL message handler — the persisted
  // delivery_id ring dedupes and this desktop's append ownership applies, so a
  // poll delivery is indistinguishable from a WS one. Even hidden-tab timer
  // throttling (~1 tick/min) lands the note within a minute instead of never.
  // force=true (the foreground sweep) also checks past an OPEN-looking socket:
  // a zombie can read OPEN for up to PHONE_PONG_TIMEOUT_MS — the sweep is
  // dedupe-safe, so checking is free. Fully best-effort: the WS reconnect
  // machinery stays the loud path.
  async function pollLatestDeliveries(force) {
    if (!phoneSessionCode) return;
    if (!force && phoneSessionWs && phoneSessionWs.readyState === 1) return;
    try {
      var res = await fetch("/api/session/" + phoneSessionCode + "/latest", { headers: linkAuthHeaders() });
      if (!res.ok) {
        // The WS never surfaces WHY an upgrade failed (a 401 closes like any
        // drop) — this poll runs exactly while the WS is down, so it is the
        // desktop's one place to name an auth refusal instead of red-badging
        // forever as a mystery "reconnecting".
        if (res.status === 401) noteLinkAuthDenied("Phone-link listener");
        return;
      }
      linkAuthDenied = false; linkAuthWarned = false;
      var data = JSON.parse(await res.text());
      // New workers return the full fresh ring; an old worker only the newest.
      var list = Array.isArray(data.deliveries) ? data.deliveries : (data.delivery ? [data.delivery] : []);
      for (var i = 0; i < list.length; i++) {
        var d = list[i];
        if (d && d.message_type === "phone_delivery") handlePhoneSessionMessage(d);
      }
    } catch (e) {}
  }

  function stopPhoneSession() {
    phoneSessionCode = ""; // cleared first so the onclose below does not reconnect
    phoneLinkConnected = true;
    if (phonePingTimer)      { clearInterval(phonePingTimer); phonePingTimer = null; }
    if (phonePollTimer)      { clearInterval(phonePollTimer); phonePollTimer = null; }
    if (phoneReconnectTimer) { clearTimeout(phoneReconnectTimer); phoneReconnectTimer = null; }
    if (phoneFallbackTimer)  { clearTimeout(phoneFallbackTimer); phoneFallbackTimer = null; }
    if (phoneSessionWs) {
      var ws = phoneSessionWs;
      phoneSessionWs = null;
      try { ws.close(); } catch (e) {}
    }
    remoteCommitted   = "";
    remoteHasDelivery = false;
    phoneJoined       = false;
    phoneLinkDropped  = false;
    pendingCopyText   = "";
    lastDeliveryId    = "";
    recentDeliveryIds = [];
    setPhoneRecIndicator("off"); // tear down the live "phone is recording" cue
    phoneCodeBadgeEl.style.display = "none";
    phoneStopBtnEl.style.display = "none";
    phoneStartBtnEl.style.display = "";
    if (phoneCodeHintEl) phoneCodeHintEl.style.display = "none";
    if (phoneQrEl) { phoneQrEl.style.display = "none"; phoneQrEl.innerHTML = ""; }
    closePairOverlay();
    updatePairButton();
    saveSettingsNow(); // forget the persisted session
    setStatus("Phone session ended.", "");
  }

  // Deliver text that arrived from the phone to this desktop's clipboard.
  // degraded = live-text fallback (the authoritative delivery never came).
  function deliverRemoteText(text, degraded, replace) {
    // The desktop OWNS the note when a phone is the mic, so it honors THIS
    // device's append mode / one-shot box-click arm: a phone dictation extends
    // the current note instead of replacing it — mirroring single-desktop
    // append, which the user expects to apply no matter which mic dictated. The
    // joined phone delivers single segments (see startRecording) and the caller
    // dedupes by delivery_id BEFORE us, so a replayed/retried delivery can never
    // double-append. A one-shot arm is consumed here.
    // replace: the phone re-sent a WHOLE note the desktop already had (a
    // correction, or a deliberate re-send) — appending it would repeat that
    // text, so it takes the note's place instead.
    // The desktop's notes list (2026-11-22): a delivery adds onto the note
    // armed with "➕ Add to this", or (append mode) onto the newest note, in
    // place; otherwise it is a new note. A whole-note re-send (replace) is
    // always a NEW note — the desktop cannot tell which of its notes the phone
    // meant, and overwriting the wrong one would be wrong text on a chart.
    var target = replace ? null : (noteById(noteTargetId) || (appendModeEl.checked ? appendTargetNote() : null));
    if (target) noteTargetId = null; // a one-shot arm is consumed here
    var wantAppend = Boolean(target && (target.text || "").trim());
    var combined = wantAppend ? cleanTranscript(target.text.trim() + " " + text) : text;
    latestText = combined;
    finalizedSegments = [];
    if (!(wantAppend && updateNoteText(target.createdAt, combined, { appendedAt: new Date().toISOString() }))) {
      addHistory(combined, { language_code: "en", engine: "remote" });
    }
    updateAppendChip();
    copyText(combined).then(function(ok) {
      if (ok) {
        pendingCopyText = "";
        if (degraded) { setStatus("⚠ Phone delivery never arrived — LIVE transcript copied instead (less accurate). Verify it!", "warn"); warnBeep(); }
        else          { setStatus(replace ? "The phone re-sent an edited note — it is a new note here (the earlier version is kept) and is copied. Done!" : (wantAppend ? "Phone transcript appended & copied. Done!" : "Phone transcript copied. Done!"), "ok"); doneBeep(); }
      } else {
        // Clipboard writes need document focus, and this tab is usually behind
        // Citrix/Cerner when a delivery lands. Hold the text; retry on refocus.
        pendingCopyText = combined; pendingCopyUntil = 0; pendingCopyMsg = "";
        setStatus("⚠ Phone transcript received but clipboard copy FAILED — click this window and it will copy itself. Do NOT paste before that!", "err");
        failBeep();
      }
    });
  }

  // A desktop take whose copy failed: held for the focus retry below, but
  // only until just before hotkey.ahk's own wait (CLIP_TIMEOUT, 165 s from the
  // release) can have ended — after that, the focus that brings the window
  // back may be the NEXT press, and this text must never become its result.
  // outcome: { msg, cls, beep } — what the take would have said had its copy
  // worked (a degraded take stays degraded, a partial one stays red).
  function holdCopyForFocus(text, outcome) {
    pendingCopyText = text;
    pendingCopyMsg = outcome || "";
    pendingCopyUntil = (pressEndedAt || Date.now()) + 150000;
  }

  // Retry a held delivery the moment this tab can write the clipboard again.
  // After a short pause: hotkey.ahk activates this window right BEFORE it
  // sends F13, so a focus can be the start of the next press — whose
  // startRecordingWork drops the held text — and that text must never land as
  // the new take's result.
  window.addEventListener("focus", function() {
    if (!pendingCopyText) return;
    var held = pendingCopyText;
    setTimeout(function () { retryHeldCopy(held); }, 300);
  });
  function retryHeldCopy(held) {
    if (!pendingCopyText || pendingCopyText !== held) return;
    if (pendingCopyUntil && Date.now() > pendingCopyUntil) { pendingCopyText = ""; pendingCopyUntil = 0; return; }
    if (recording || stopping || finishing || startInFlight) return;
    var text = pendingCopyText;
    var out = (pendingCopyMsg && typeof pendingCopyMsg === "object") ? pendingCopyMsg
      : { msg: "Phone transcript copied. Done!", cls: "ok", beep: "done" };
    // The outcome's status (and so the window title) goes up BEFORE the
    // clipboard changes: hotkey.ahk reads the title the moment the clipboard
    // lands, and the red "copy FAILED" one must not be what it reads.
    var redMsg = statusEl.textContent, redCls = lastStatusCls;
    setStatus(out.msg, out.cls);
    clipboardWrite(text).then(function (ok) {
      if (pendingCopyText !== text) return;
      if (!ok) { setStatus(redMsg, redCls || "err"); return; } // still not focused: the red status (and the hold) stay
      pendingCopyText = "";
      pendingCopyMsg = "";
      pendingCopyUntil = 0;
      if (out.beep === "fail") failBeep(); else if (out.beep === "warn") warnBeep(); else doneBeep();
    });
  }

  function handlePhoneSessionMessage(msg) {
    if (!msg || !msg.message_type) return;

    if (msg.message_type === "pong") return; // heartbeat reply; onmessage already timestamped it

    if (msg.message_type === "phone_join") {
      // The phone announced it joined — close the pairing QR overlay and show
      // the paired state (don't re-announce on a repeat ping).
      if (!onPhoneJoined()) {
        setStatus("Phone paired ✓ — dictate on the phone; the text lands on this clipboard.", "ok");
      }
      return;
    }

    if (msg.message_type === "phone_leave") {
      // The phone left: drop the paired cue so the desktop does not keep
      // promising a mic that is gone. The session (code) stays open — the
      // same phone can pair again with it. Warn, not fail: no text is at risk.
      if (phoneJoined) {
        phoneJoined = false;
        setPhoneRecIndicator("off");
        updatePairButton();
        setStatus("📱 The phone left the session. Code " + phoneSessionCode + " stays open — pair the phone again with the same code (📱 Pair a phone).", "warn");
      }
      return;
    }

    if (msg.message_type === "phone_recording") {
      // The paired phone started/stopped capturing — surface a live indicator so
      // the desktop user knows audio is flowing before the text arrives. A
      // delivery proves a phone is on the link, same as phone_join.
      onPhoneJoined();
      if (msg.state === "stop") {
        setPhoneRecIndicator("transcribing");
        setStatus("📱 Phone finished — transcribing… (Code: " + phoneSessionCode + ")", "warn");
      } else {
        setPhoneRecIndicator("recording");
        setStatus("📱 Phone is recording — the text lands here on release. (Code: " + phoneSessionCode + ")", "ok");
      }
      return;
    }

    if (msg.message_type === "session_started") {
      setStatus("Phone connected. Listening... (Code: " + phoneSessionCode + ")", "ok");
      return;
    }

    if (msg.message_type === "partial_transcript") {
      var partial = (msg.transcript || msg.text || "").trim();
      rtDebugLog("[rt-listener " + Math.round(performance.now()) + "] partial(" + partial.length + "): " + JSON.stringify(partial));
      var combined = remoteCommitted + (remoteCommitted && partial ? " " : "") + partial;
      latestText = cleanTranscript(combined);
      return;
    }

    if (msg.message_type === "committed_transcript" ||
        msg.message_type === "committed_transcript_with_timestamps") {
      var seg = (msg.transcript || msg.text || "").trim();
      rtDebugLog("[rt-listener " + Math.round(performance.now()) + "] COMMIT(" + seg.length + ") remoteCommitted.len=" + remoteCommitted.length + ": " + JSON.stringify(seg));
      if (seg) remoteCommitted += (remoteCommitted ? " " : "") + seg;
      latestText = cleanTranscript(remoteCommitted);
      return;
    }

    if (msg.message_type === "phone_delivery") {
      // A delivery proves a phone is on the link — close the pairing overlay if
      // the phone_join ping was missed (it is not buffered/replayed).
      onPhoneJoined();
      setPhoneRecIndicator("off"); // the dictation landed — drop the recording/transcribing cue
      // The room replays the last delivery to (re)connecting listeners so a
      // link drop cannot lose it; the phone's delivery queue can also re-POST a
      // held delivery. Dedupe against a RING of recent ids, not just the last
      // one: a single-id check would let a retried delivery re-arriving AFTER a
      // newer one re-copy stale text onto a chart — the exact silent-wrong-text
      // failure this app exists to prevent.
      if (msg.delivery_id && recentDeliveryIds.indexOf(msg.delivery_id) !== -1) return;
      if (msg.delivery_id) {
        recentDeliveryIds.push(msg.delivery_id);
        while (recentDeliveryIds.length > DELIVERY_DEDUPE_RING) recentDeliveryIds.shift();
        lastDeliveryId = msg.delivery_id; // retained for back-compat persistence/migration
        saveSettingsNow();
      }
      if (phoneFallbackTimer) { clearTimeout(phoneFallbackTimer); phoneFallbackTimer = null; }
      remoteHasDelivery = true;
      var final = (msg.text || "").trim();
      if (final) deliverRemoteText(final, false, msg.replace === true);
      remoteCommitted   = "";
      remoteHasDelivery = false;
      return;
    }

    if (msg.message_type === "phone_session_end") {
      // The phone's dictation socket closed, but the authoritative
      // phone_delivery may still be seconds away (hybrid refine). Keep the
      // session alive for the next dictation and give the delivery a grace
      // window before falling back to the accumulated live text.
      if (remoteCommitted.trim() && !phoneFallbackTimer) {
        setStatus("Phone dictation ended — waiting for the final transcript…", "warn");
        phoneFallbackTimer = setTimeout(function() {
          phoneFallbackTimer = null;
          if (!remoteCommitted.trim()) return; // the delivery arrived meanwhile
          var fallback = cleanTranscript(remoteCommitted);
          remoteCommitted = "";
          deliverRemoteText(fallback, true);
        }, PHONE_FALLBACK_GRACE_MS);
      }
      return;
    }

    if (msg.error) {
      setStatus("Phone session error: " + msg.error, "err");
      warnBeep();
    }
  }

  /* ───── Phone-side durable delivery queue ─────
     A joined phone POSTs its final text to the room's /deliver. If that POST
     fails (phone network blip) or acks zero listeners (desktop down past the
     room's 2-min replay buffer), the text would survive only in this device's
     box/history — a desktop that reconnects later would get nothing. The queue
     makes an undelivered relay durable: persisted to localStorage, retried on
     link heal (online/visibility/focus/timer) and at boot, until a listener
     acks it. The desktop dedupes by a ring of recent ids, so a retried re-POST
     can never re-copy stale text. This narrows the never-lose-a-dictation gap;
     it never widens it. */

  // extra (optional): texts — each note's full text now (parallel to noteIds),
  // recorded as what the desktop has once a listener acks; replace — the
  // desktop swaps this in for its current note instead of appending (a
  // re-sent or corrected phone note); deliveredMsg — the success wording.
  function enqueueDelivery(text, noteIds, extra) {
    var item = {
      id: Date.now().toString(36) + "-" + Math.floor(Math.random() * 0xffffffff).toString(36),
      text: text,
      ts: Date.now(),
      // Code-bound: the item may only ever auto-deliver to the desktop it was
      // dictated FOR. Leave/rejoin no longer wipe the queue (that destroyed
      // undelivered patient text — the field incident this fixes); instead the
      // flush skips items whose code differs, so a note can never auto-paste
      // onto a different clinic's desktop.
      code: joinedSessionCode,
    };
    // The phone notes this delivery carries (createdAt ids): a listener ack
    // marks them sent, and while queued they read "waiting to send".
    if (noteIds && noteIds.length) {
      item.notes = noteIds.slice(0, 100);
      if (extra && Array.isArray(extra.texts) && extra.texts.length === noteIds.length) item.noteTexts = extra.texts.slice(0, 100);
    }
    if (extra && extra.replace) item.replace = true;
    deliveryQueue.push(item);
    // An unbounded retry buffer is its own failure mode: drop the OLDEST
    // undelivered item (it stays in this device's history). The just-enqueued
    // item is at the tail, so it is never the one dropped.
    while (deliveryQueue.length > DELIVERY_QUEUE_MAX) deliveryQueue.shift();
    saveSettingsNow();
    updateQueueChip();
    return item;
  }

  function pruneStaleDeliveries() {
    if (!deliveryQueue.length) return;
    var now = Date.now();
    var before = deliveryQueue.length;
    // A delivery too old to land safely (the user has moved on) must NOT auto-
    // paste onto a chart hours later — drop it from the retry queue. It remains
    // in history, and the original failure was already announced loud. Applies
    // to items bound to another code too (they age out the same way).
    deliveryQueue = deliveryQueue.filter(function (it) { return now - it.ts < DELIVERY_QUEUE_TTL_MS; });
    if (deliveryQueue.length !== before) { saveSettingsNow(); updateQueueChip(); }
  }

  function scheduleDeliveryRetry() {
    if (deliveryRetryTimer || !deliveryQueue.length) return;
    deliveryRetryDelayMs = Math.min(deliveryRetryDelayMs ? deliveryRetryDelayMs * 2 : DELIVERY_QUEUE_RETRY_MS, DELIVERY_QUEUE_RETRY_MAX_MS);
    deliveryRetryTimer = setTimeout(function () {
      deliveryRetryTimer = null;
      flushDeliveryQueue();
    }, deliveryRetryDelayMs);
  }

  // POST one queued item to the room. Resolves to one of:
  //   "delivered" — a listener received it (drop it from the queue)
  //   "buffered"  — POST ok but zero listeners (room holds it; keep + retry)
  //   "failed"    — POST error/timeout (link down; keep + stop this round)
  async function postDelivery(item) {
    // POST to the code the item was BOUND to at enqueue (doFlush only posts
    // items matching the current join, so these agree; the fallback covers a
    // legacy item that somehow lost its stamp).
    var code = item.code || joinedSessionCode;
    if (!code) return "failed";
    var msg = { message_type: "phone_delivery", text: item.text, delivery_id: item.id };
    if (item.replace) msg.replace = true; // the desktop swaps it in instead of appending (deliverRemoteText)
    var payload = JSON.stringify(msg);
    // A black-holed POST must still produce an outcome: without a deadline a
    // hung relay reports nothing at all (and would stall a queued session).
    var ctrl = (typeof AbortController !== "undefined") ? new AbortController() : null;
    var killer = ctrl ? setTimeout(function () { try { ctrl.abort(); } catch (e) {} }, RELAY_TIMEOUT_MS) : null;
    try {
      var res = await fetch("/api/session/" + code + "/deliver", {
        method: "POST",
        body: payload,
        headers: linkAuthHeaders({ "Content-Type": "application/json" }),
        signal: ctrl ? ctrl.signal : undefined,
      });
      if (!res.ok) {
        // Remember an auth refusal so the outcome cue can NAME the fix (enter
        // the access code) instead of a generic "relay failed". The item stays
        // queued either way — a 401 never costs the text.
        if (res.status === 401) linkAuthDenied = true;
        throw new Error("HTTP " + res.status);
      }
      linkAuthDenied = false; linkAuthWarned = false;
      var listeners = -1;
      try { listeners = JSON.parse(await res.text()).listeners; } catch (e) { listeners = -1; }
      return listeners > 0 ? "delivered" : "buffered";
    } catch (e) {
      return "failed";
    } finally {
      if (killer) clearTimeout(killer);
    }
  }

  // Flush the queue FIFO. Serialized through flushChain so concurrent triggers
  // (a fresh delivery racing a background retry) never interleave POSTs — room
  // ordering stays FIFO and every caller learns its own item's outcome.
  function flushDeliveryQueue(opts) {
    var run = flushChain.then(function () { return doFlush(opts); });
    flushChain = run.catch(function () {}); // one failure must not poison the chain
    return run;
  }

  async function doFlush(opts) {
    opts = opts || {};
    if (!joinedSessionCode) return "";
    pruneStaleDeliveries();
    // Process only items present when THIS flush began. An item enqueued mid-
    // flush (a new dictation racing a background retry) is left for its own
    // chained flush, so the dictation that enqueued it always learns its own
    // outcome — and FIFO order is preserved.
    // Items bound to a DIFFERENT code are SKIPPED, never auto-POSTed (stale
    // text must not land on the wrong desktop's chart — the safety the old
    // Leave/switch wipes provided, without destroying the text). They stay
    // queued for a same-code rejoin, the TTL prune, or a manual send.
    var snapshot = deliveryQueue.map(function (it) { return it.id; });
    var blocked = "";          // the result that stopped the round (buffered/failed)
    var reachedCurrent = false;
    var i = 0;
    while (i < deliveryQueue.length) {
      var item = deliveryQueue[i];
      if (snapshot.indexOf(item.id) === -1) break; // enqueued after this flush began
      if (item.code !== joinedSessionCode) { i++; continue; } // another desktop's item: keep, skip
      var isCurrent = Boolean(opts.currentId && item.id === opts.currentId);
      var result = await postDelivery(item);
      if (result === "delivered") {
        if (isCurrent) reachedCurrent = true;
        try { markNotesSent(item.notes, item.ts, item.noteTexts); } catch (e) {} // the phone list shows these notes as sent
        // Remove by identity — the splice keeps foreign-code items ahead of us
        // intact (flushChain serializes mutation, so the index is still valid).
        var idx = deliveryQueue.indexOf(item);
        if (idx !== -1) deliveryQueue.splice(idx, 1);
        saveSettingsNow();
        deliveryRetryDelayMs = 0;
      } else {
        blocked = result;            // buffered or failed
        if (isCurrent) reachedCurrent = true;
        break;                       // head-of-line among this code's items: nothing behind can land either
      }
    }
    updateQueueChip();
    // Re-arm the backoff only when something here can actually be retried —
    // a queue holding only another desktop's items would spin a no-op timer.
    var hasCurrentCode = deliveryQueue.some(function (it) { return it.code === joinedSessionCode; });
    if (hasCurrentCode) scheduleDeliveryRetry();
    if (!opts.currentId) return "";
    // current delivered ⇒ "delivered"; current itself blocked ⇒ that result;
    // an EARLIER item blocked (current never reached) ⇒ current is behind a
    // down desktop, so mirror the blocker (it did not land).
    if (reachedCurrent) return blocked || "delivered";
    return blocked || "buffered";
  }

  // Drive queued deliveries silently when the link may have healed (no current
  // dictation to announce). The original failure already played its one outcome
  // cue; a successful drain gives quiet positive closure without a second beep.
  async function backgroundFlush() {
    if (!joinedSessionCode || !deliveryQueue.length) return;
    var had = deliveryQueue.length;
    await flushDeliveryQueue();
    // Quiet closure only when idle: a heal event firing mid-dictation must not
    // overwrite the live REC/upload status line with a stale "delivered".
    if (had && deliveryQueue.length === 0 && !recording && !stopping && !finishing) {
      setStatus("Queued transcript" + (had > 1 ? "s" : "") + " delivered to the desktop. Done!", "ok");
    }
  }

  // Manual "Send to desktop": push EXISTING text (the box, a history row, the
  // big-peek note) to the joined desktop through the SAME queue→flush→cue path
  // as a live dictation — the universal recovery for a note stranded by a link
  // outage, including one that outlived the queue TTL or is bound to an old
  // code (history keeps the text; this enqueues a fresh delivery under the
  // CURRENT code). Idle-only so its cue can never collide with a live
  // session's single outcome beep. A fresh delivery_id is deliberate: an
  // explicit re-send SHOULD deliver again — the desktop dedupe ring only
  // blocks unintentional replays (and the desktop's append mode applies, as
  // with any delivery).
  // extra (optional): { texts, replace, deliveredMsg } — see enqueueDelivery
  // and relayDeliveryToDesktop.
  function sendTextToDesktop(text, noteIds, sendingMsg, extra) {
    if (!joinedSessionCode) return;
    if (recording || stopping || finishing) return;
    var t = cleanTranscript(String(text || ""));
    if (!t.trim()) return;
    setStatus(sendingMsg || "Sending to the desktop…", "warn");
    relayDeliveryToDesktop(t, true, "", noteIds, extra);
  }

  // Undelivered notes must be VISIBLE, never just silently retried: a tappable
  // chip on both layouts shows the queue depth, split by whether items target
  // the CURRENT desktop (auto-retrying) or a different one (inert until a
  // same-code rejoin / manual send / TTL).
  function updateQueueChip() {
    var mine = 0, foreign = 0;
    for (var i = 0; i < deliveryQueue.length; i++) {
      if (joinedSessionCode && deliveryQueue[i].code === joinedSessionCode) mine++;
      else foreign++;
    }
    var label = "";
    if (mine) {
      label = "⏳ " + mine + " note" + (mine === 1 ? "" : "s") + " waiting to send — tap to retry now";
      if (foreign) label += " (+" + foreign + " for another desktop)";
    } else if (foreign) {
      label = "⏳ " + foreign + " undelivered note" + (foreign === 1 ? "" : "s") + " for another desktop — rejoin that code, or send from History";
    }
    var els = [queueChipEl, bigQueueChipEl];
    for (var j = 0; j < els.length; j++) {
      var el = els[j];
      if (!el) continue;
      if (!label) { el.style.display = "none"; continue; }
      el.style.display = "";
      el.textContent = label;
    }
    refreshQueuedNoteTags(); // the phone notes a queued delivery carries read "waiting to send"
  }

  function queueChipTapped() {
    if (!deliveryQueue.length) return;
    if (!joinedSessionCode) {
      setStatus("Join the desktop's code first — queued notes deliver once joined (or use 'Send to desktop' in History).", "warn");
      return;
    }
    setStatus("Retrying queued deliveries…", "warn");
    backgroundFlush();
  }

  // Phone side: relay the final text to the desktop via the durable queue.
  // Exactly one outcome cue for THIS dictation (one beep per session preserved):
  // the queue flush returns this item's fate and we translate it here.
  // announceOutcome: the local phone copy was denied (iOS, no gesture) on an
  // otherwise-clean outcome, so this ack carries the dictation's outcome cue.
  async function relayDeliveryToDesktop(text, announceOutcome, degradedNote, noteIds, extra) {
    var item = enqueueDelivery(text, noteIds, extra); // durable BEFORE the network call: a phone that dies now recovers at boot
    var outcome = await flushDeliveryQueue({ currentId: item.id });
    // announceOutcome FALSE ⇒ an unexpected/mic-alarm joined dictation:
    // deliverFinalText already played the loud local cue (fail beep + red
    // status). The queue still retries the text — we just never add a SECOND
    // cue (the one-outcome-beep-per-session invariant).
    // Keep the presence memory fresh even when nothing is polling: an ack IS a
    // presence check.
    if (outcome === "delivered") desktopPresent = true;
    else if (outcome === "buffered") desktopPresent = false;
    if (!announceOutcome) return;
    if (outcome === "delivered") {
      if (degradedNote) {
        // Degraded content (large speaker-filter cut / coverage shortfall): the
        // relay landed, but the text needs verification — a degraded outcome
        // gets warnBeep, never doneBeep, even when the delivery leg succeeded.
        setStatus("Delivered to the desktop clipboard — VERIFY it there. " + degradedNote, "warn");
        warnBeep();
        return;
      }
      // The deferred outcome cue: the desktop received it — the success moment.
      setStatus((extra && extra.deliveredMsg) || "Delivered to the desktop clipboard. Done!", "ok");
      doneBeep();
    } else if (outcome === "buffered") {
      // POST ok but nobody is listening: the desktop does not have it yet.
      //
      // Whether that is a FAILURE depends entirely on whether a desktop was
      // expected. The phone is a complete dictation device on its own: the take
      // is transcribed, in the box, saved to history, and sitting in a durable
      // code-bound queue that survives a relaunch and sends itself the moment
      // the desktop reappears (the chip shows the count, and Send to desktop
      // pushes it on demand). Nothing was lost, so nothing failed.
      if (desktopKnownAtStart === false) {
        // We already knew there was no desktop when the take started — this is
        // the phone-only workflow working exactly as intended. Say plainly that
        // it has NOT reached the desktop, then treat it as the success it is.
        var waiting = deliveryQueue.length;
        setStatus("Saved on the phone. No desktop is listening, so it is QUEUED" +
          (waiting ? " (" + waiting + " waiting)" : "") +
          " — it sends itself when the desktop is back, or tap 'Send to desktop'.", "ok");
        doneBeep();
      } else {
        // The desktop WAS listening (or we never knew), and the note did not
        // land: that is a genuine surprise and stays loud.
        setStatus("⚠ Desktop link is DOWN — transcript queued; it delivers when the desktop reconnects. VERIFY it lands before pasting!", "err");
        warnBeep();
      }
    } else {
      // POST failed/timed out: link down. Loud, and queued for retry. When the
      // failure was an auth refusal, say exactly what unblocks it.
      var authNote = linkAuthDenied
        ? " This server requires the ACCESS CODE for the phone link — enter it under Access, then tap the queue chip to retry."
        : "";
      setStatus("⚠ Desktop relay FAILED — transcript queued; it retries when the link is back. It has NOT reached the desktop yet!" + authNote, "err");
      failBeep();
    }
  }

  /* ───── Big-button dictation layout ─────
     Active while this device is JOINED to a desktop session (or forced by the
     per-device override) — activation is the joined state, never the screen
     size. The button drives the exact same startRecording()/stopRecording()
     session paths as the record button, with the hotkey's tap/hold semantics;
     the whole-screen indicator is derived from the existing status/pill
     transitions. Everything here is additive: the normal layout (and the
     desktop tiny-window compactness contract) is untouched. */
  function bigButtonActive() {
    const mode = bigButtonModeEl ? bigButtonModeEl.value : "joined";
    if (mode === "never") return false;
    if (mode === "always") return true;
    return Boolean(joinedSessionCode);
  }

  function applyBigButtonUI() {
    const active = bigButtonActive();
    document.body.classList.toggle("bigbtn", active);
    // Keep the screen awake the whole time the phone sits on this surface so iOS
    // auto-lock can't reclaim the mic between push-to-talk presses; drop it on
    // leave unless a dictation is still mid-flight and wants it (wakeLockDesired).
    if (active) acquireWakeLock();
    else if (!wakeLockDesired()) releaseWakeLock();
    // Idle mic-health sampling runs only while this surface is up (it exists for
    // the between-takes iOS corpse); off it, clear the timer + pill.
    if (active && !micIdleTimer) micIdleTimer = setInterval(micIdleSample, MIC_IDLE_PROBE_MS);
    if (!active && micIdleTimer) { clearInterval(micIdleTimer); micIdleTimer = null; micIdleDeadFrames = 0; setBigMicPill(""); }
    // Desktop-presence polling: joined big-button surface only; immediate first
    // poll so the pill is honest the moment the layout appears.
    if (active && joinedSessionCode && !statusPollTimer) {
      statusPollTimer = setInterval(pollDesktopStatus, STATUS_POLL_MS);
      pollDesktopStatus();
    }
    if ((!active || !joinedSessionCode) && statusPollTimer) {
      clearInterval(statusPollTimer); statusPollTimer = null; setDesktopPill(null);
    }
    if (!active) {
      document.body.classList.remove("bigbtn-settings");
      // Leaving the phone layout drops its in-memory note choices.
      noteTargetId = null;
      selectedNoteIds = [];
      pendingDeleteId = null;
    }
    if (bigJoinedBadgeEl) {
      // Short on purpose: the top row has to hold this plus two pills and up to
      // three buttons at 375px. The Desktop pill beside it says whether that
      // desktop is listening; the Pair/Leave button says which state we are in.
      bigJoinedBadgeEl.textContent = joinedSessionCode
        ? "Paired · " + joinedSessionCode
        : "Not paired — notes stay on this phone";
    }
    if (bigLeaveBtnEl) bigLeaveBtnEl.style.display = joinedSessionCode ? "" : "none";
    if (bigPairBtnEl) bigPairBtnEl.style.display = joinedSessionCode ? "none" : ""; // solo phone: the way to a desktop lives here
    updateQueueChip(); // the big-layout chip needs a paint when the surface flips
    updateRecoverChip(); // ditto the saved-recording retry chip
    renderPhoneNotes(); // tags + Send buttons depend on the link state
    updateBigScreen();
    maybeAutoShowMicTips(); // first time on the phone surface: nudge about other-voice rejection
  }

  function setBigSettingsVisible(show) {
    var on = Boolean(show) && bigButtonActive();
    document.body.classList.toggle("bigbtn-settings", on);
    // Land ON the settings, not on the desktop page top: Options opens and
    // scrolls into view (the record button is hidden here by CSS — the big
    // button is this device's record control).
    if (on && optionsSectionEl) {
      optionsSectionEl.open = true;
      try { if (typeof optionsSectionEl.scrollIntoView === "function") optionsSectionEl.scrollIntoView({ block: "start" }); } catch (_) {}
    }
    if (!on) renderPhoneNotes(); // History may have been edited in the settings view
  }

  // Whole-screen state, derived from the SAME transitions that drive the
  // status line and the mic/link pills — no new state machinery. Because the
  // deliverable goes to the DESKTOP in joined mode, relay outcomes are part of
  // the picture automatically: a zero-listener ack or relay failure lands as
  // an "err" status after the local delivery, turning the screen red even
  // though the local done beep already played.
  // The single source of truth for "what is this app doing right now", derived
  // from the status class and the mic/link pills that every path already sets.
  // Both the phone big screen and the desktop window-wide cue read it, so
  // neither invents state of its own (CLAUDE.md: the screen state is DERIVED).
  function currentUiState() {
    if (lastMicPillState === "fail") return "alarm";
    if (recording && !stopping) return lastLinkPillState === "connecting" ? "connecting" : "rec";
    if (stopping || finishing || lastLinkPillState === "uploading" || lastLinkPillState === "refining") return "busy";
    if (lastStatusCls === "err") return "fail";
    if (lastStatusCls === "warn") return "warn";
    if (lastStatusCls === "ok") return "ok";
    return "idle";
  }

  // [UI] Window-wide recording cue. The app is used in a PWA window shrunk to a
  // sliver beside Cerner, on machines with no speakers, so the in-card pill and
  // waveform are invisible exactly when they matter. This paints the WHOLE
  // window by state (readable from any visible edge, no text to read, no sound
  // needed) and mirrors the state into the tab title, the favicon, and — best
  // effort, feature-detected — the app badge and theme colour.
  //
  // Purely presentational and additive: no new state, driven off
  // currentUiState(), and suppressed under body.bigbtn where the phone overlay
  // already owns the screen.
  let lastWindowState = "";
  function applyWindowState() {
    try {
      var st = currentUiState();
      // The title is also the AutoHotkey bar's window into this page (it can
      // read a window's title without focus): OFFLINE while a take runs and
      // the server cannot be reached, and the status's mark otherwise. The
      // script looks for these exact words; change them in both places.
      var mark = (serverUnreachable && (st === "rec" || st === "busy")) ? "offline" : (lastStatusMark || "");
      var key = st + "|" + mark;
      if (key === lastWindowState) return;
      lastWindowState = key;
      if (document.body) document.body.setAttribute("data-state", st);
      document.title =
        st === "rec"   ? (mark === "offline" ? "\u25CF REC \u00B7 OFFLINE \u2014 Dictation" : "\u25CF REC \u2014 Dictation") :
        st === "busy"  ? (mark === "offline" ? "\u2026 Working \u00B7 OFFLINE \u2014 Dictation" : "\u2026 Working \u2014 Dictation") :
        // A dropped phone link is its own word: "FAILED" in the tab title reads
        // as "my dictation failed" from across the room.
        (st === "fail" && phoneLinkDropped && !recording && !finishing) ? "\u26A0 LINK DOWN \u2014 Dictation" :
        (st === "fail" || st === "alarm") ? (mark === "retry" ? "\u26A0 FAILED \u00B7 will retry \u2014 Dictation" :
                                             mark === "unrescued" ? "\u26A0 FAILED \u00B7 not recovered \u2014 Dictation" : "\u26A0 FAILED \u2014 Dictation") :
        st === "warn"  ? (mark === "recovered" ? "\u21BA Recovered \u2014 Dictation" : "\u26A0 Check \u2014 Dictation") :
        st === "ok"    ? "\u2713 Done \u2014 Dictation" :
        mark === "tap" ? "\u00B7 Too short \u2014 Dictation" : BASE_TITLE;
      setStateFavicon(st);
      // App badge: installed-PWA taskbar/dock dot. "Limited availability" per
      // MDN and unverified on every target, so it is a bonus on top of the
      // wash, never the only cue.
      try {
        if (navigator.setAppBadge && navigator.clearAppBadge) {
          if (st === "rec") navigator.setAppBadge(1); else navigator.clearAppBadge();
        }
      } catch (e) {}
      // Some desktop PWA title bars follow theme-color. Also unverified — same
      // status as the badge.
      try {
        if (themeColorEl) {
          themeColorEl.setAttribute("content",
            st === "rec" ? "#7f1d1d" :
            st === "busy" ? "#78350f" :
            (st === "fail" || st === "alarm") ? "#7f1d1d" : "#1a1f24");
        }
      } catch (e) {}
    } catch (e) {}
  }

  // A flat colour disc as an inline SVG data URI — no network fetch, no extra
  // route, and legible at 16px in a tab strip or taskbar.
  // The tint mode is a body class so the CSS above can select on it; changing
  // it re-stamps the state attribute so the new mode paints immediately.
  function applyWindowTintMode() {
    try {
      var mode = windowTintEl ? windowTintEl.value : "full";
      if (!document.body) return;
      document.body.classList.toggle("tint-full", mode === "full");
      document.body.classList.toggle("tint-border", mode === "border");
      lastWindowState = ""; // force the next applyWindowState to repaint
      applyWindowState();
    } catch (e) {}
  }

  function setStateFavicon(st) {
    try {
      if (!faviconEl) return;
      var color =
        st === "rec" ? "%23dc2626" :
        st === "busy" ? "%23f59e0b" :
        (st === "fail" || st === "alarm") ? "%23dc2626" :
        st === "ok" ? "%2322c55e" : "";
      if (!color) { faviconEl.setAttribute("href", "/icon-192.png"); return; }
      faviconEl.setAttribute("href",
        "data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'%3E" +
        "%3Ccircle cx='16' cy='16' r='13' fill='" + color + "'/%3E%3C/svg%3E");
    } catch (e) {}
  }

  // The record bar's speaker-filter pill mirrors Options → "Filter out other
  // speakers" and is locked while a take runs (that take's request was built
  // with the choice it started with).
  function updateFilterPill() {
    if (!filterPillEl) return;
    var on = Boolean(diarizeEl && diarizeEl.checked);
    var text = on ? "Speaker filter ✓" : "Speaker filter off";
    if (filterPillEl.textContent !== text) filterPillEl.textContent = text;
    filterPillEl.className = "pill " + (on ? "on" : "off");
    filterPillEl.setAttribute("aria-pressed", on ? "true" : "false");
    filterPillEl.title = on
      ? "Speaker filter on: keeps the voice loudest at your mic and removes the others (they stay in History). Click to turn it off."
      : "Speaker filter off: every voice the mic hears goes into the note. Click to turn it on.";
    filterPillEl.disabled = Boolean(recording || stopping || finishing);
  }

  function updateBigScreen() {
    updateFilterPill();
    applyWindowState(); // desktop window cue — must run even without the overlay
    if (!bigUiEl) return;
    const state = currentUiState();
    bigUiEl.setAttribute("data-screen", state);
    if (bigStateEl) {
      // The warn headline must never claim DONE: warn covers both degraded
      // deliveries AND idle advisories (mic re-warm failed, …) — "CHECK"
      // points at the status line below without asserting a delivery.
      bigStateEl.textContent =
        state === "alarm" ? "⚠ MIC FAIL" :
        state === "rec" ? "● REC" :
        state === "connecting" ? "CONNECTING…" :
        state === "busy" ? "WORKING…" :
        // "SAVED" when the take stayed on the phone as a note: a success, but
        // DONE would read as "it reached a clipboard".
        state === "ok" ? (lastStatusHeadline || "DONE") :
        state === "warn" ? "⚠ CHECK" :
        state === "fail" ? "FAILED" : "READY";
    }
    if (bigStatusEl) {
      // The boot hint is desktop copy (Ctrl+Space, Ctrl+V, "keep this tab
      // focused"); on the phone screen it is noise. Until any real status
      // replaces it, say what THIS surface does.
      bigStatusEl.textContent = statusIsBootHint
        ? (joinedSessionCode
            ? (phoneKeepMode
                ? "Tap the red button to record, tap again to stop (or hold it while you talk). Each take stays here until you send it."
                : "Tap the red button to record, tap again to stop (or hold it while you talk). The text lands on the desktop.")
            : "Tap the red button to record, tap again to stop (or hold it while you talk). Each take is saved here as a note.")
        : statusEl.textContent;
    }
    updatePhoneChrome();
  }

  /* ───── Phone notes list ─────
     The phone layout's main content: this device's dictations (the history
     entries — no second store) as editable notes, newest first. A note can be
     added to by the next take ("Add to this"), copied, sent to the desktop,
     deleted (two taps), or checked with others to send / copy them as ONE
     note. Paired, each note says whether the desktop has it. */
  function isoMs(x) { var t = x ? Date.parse(x) : 0; return isFinite(t) ? t : 0; }

  // How this note compares with what the desktop has of it (sentText):
  //   never  — no delivery carrying it was ever acked
  //   sent   — the desktop has exactly this text
  //   grown  — only words ADDED since ("Add to this"): tail = the new words
  //   edited — changed some other way: only the whole note can bring the
  //            desktop up to date (sent as a replace)
  function noteSendState(it) {
    if (!it.sentAt) return { kind: "never" };
    var t = cleanTranscript(it.text || "").trim();
    if (typeof it.sentText !== "string") {
      // No record of the sent text: all the timestamps can say is changed or not.
      return Math.max(isoMs(it.editedAt), isoMs(it.appendedAt)) > isoMs(it.sentAt) ? { kind: "edited" } : { kind: "sent" };
    }
    var sent = cleanTranscript(it.sentText).trim();
    if (t === sent) return { kind: "sent" };
    // Grown only when the sent text is a whole-word prefix ("The patient" is
    // not a prefix of "The patients…").
    if (sent && t.indexOf(sent) === 0 && t.charAt(sent.length) === " ") return { kind: "grown", tail: t.slice(sent.length).trim() };
    return { kind: "edited" };
  }

  // A note that must not be lost before the desktop has it (see trimHistory).
  function noteNeedsSending(it) {
    if (!it) return false;
    var kind = noteSendState(it).kind;
    return kind === "never" ? Boolean(it.sendable) : kind !== "sent";
  }

  // What the desktop has of this note (paired only). null = nothing to say
  // (a solo note, or one from before the phone layout tracked sending).
  function noteTag(item, queued) {
    var st = noteSendState(item);
    if (!joinedSessionCode) return st.kind === "sent" ? { text: "✓ Sent", cls: "sent" } : null;
    if (queued[item.createdAt]) return { text: "⏳ Waiting to send", cls: "queued" };
    if (st.kind === "sent") return { text: "✓ Sent", cls: "sent" };
    if (st.kind === "grown") return { text: "New words not sent", cls: "unsent" };
    if (st.kind === "edited") return { text: "Edited since sent", cls: "unsent" };
    if (item.sendable) return { text: "Not sent", cls: "unsent" };
    return null;
  }

  // Notes carried by a queued (not yet acked) delivery: they read "waiting".
  function queuedNoteIds() {
    var out = {};
    for (var i = 0; i < deliveryQueue.length; i++) {
      var ids = deliveryQueue[i].notes || [];
      for (var j = 0; j < ids.length; j++) out[ids[j]] = true;
    }
    return out;
  }

  function unsentNoteIds() {
    if (!joinedSessionCode) return [];
    var queued = queuedNoteIds();
    return getHistory().filter(function (it) {
      var tag = noteTag(it, queued);
      return tag && tag.cls === "unsent";
    }).map(function (it) { return it.createdAt; });
  }

  // The notes "Select them" picks: the newest unbroken run of unsent notes —
  // the set just dictated. An older unsent note behind a sent one (another
  // patient, earlier in the day) is still counted and tagged, but never swept
  // into a combined send by one tap; tick it by hand if it belongs.
  function latestUnsentRun() {
    if (!joinedSessionCode) return [];
    var queued = queuedNoteIds();
    var items = getHistory();
    var run = [];
    for (var i = 0; i < items.length; i++) {
      var tag = noteTag(items[i], queued);
      if (!tag || tag.cls !== "unsent") break;
      // An edited sent note can only go on its own (as a replace), so it ends
      // the run rather than making "Send as one" refuse.
      if (noteSendState(items[i]).kind === "edited") break;
      run.push(items[i].createdAt);
    }
    return run;
  }

  function formatNoteTime(item) {
    var d = new Date(item.createdAt);
    if (isNaN(d.getTime())) return "";
    var time = "";
    try { time = d.toLocaleTimeString([], { hour: "numeric", minute: "2-digit" }); } catch (e) { time = d.toTimeString().slice(0, 5); }
    var sameDay = d.toDateString() === new Date().toDateString();
    var day = "";
    if (!sameDay) {
      try { day = d.toLocaleDateString([], { month: "short", day: "numeric" }) + ", "; } catch (e) { day = d.toDateString() + ", "; }
    }
    return day + time + (item.recovered ? " · recovered" : "") + (item.stt ? " · via " + sttName(item.stt) : "");
  }

  function notePreview(text) {
    var t = String(text || "").replace(/\\s+/g, " ").trim();
    return t.length > 60 ? t.slice(0, 60) + "…" : t;
  }

  // A take in flight, or a saved recording being retried (it writes a note too).
  function sessionBusy() { return recording || stopping || finishing || recovering; }

  // A note being edited must be saved before anything else touches it — the
  // blur handler persists it. The floating button's pointerdown is
  // preventDefault-ed (so it never moves focus), hence the explicit blur.
  function blurEditingNote() {
    var ae = document.activeElement;
    if (ae && ae.classList && ae.classList.contains("bnote-text")) { try { ae.blur(); } catch (e) {} }
  }

  function renderPhoneNotes() {
    renderDeskNotes(); // the desktop list shows the same notes; every caller refreshes both
    if (!bigNotesEl || !bigButtonActive()) return;
    // A press on a note's button is in progress: rebuilding now would lose its
    // click. The release re-renders (notesPressRelease).
    if (notesPressHolds()) { updatePhoneChrome(); return; }
    // Never rebuild under a caret: that would drop the keyboard mid-word. The
    // blur handler re-renders once the edit is saved.
    var ae = document.activeElement;
    if (ae && ae.classList && ae.classList.contains("bnote-text") && bigNotesEl.contains(ae)) {
      phoneNotesDirty = true;
      updatePhoneChrome();
      return;
    }
    phoneNotesDirty = false;
    var items = getHistory();
    var alive = {};
    for (var k = 0; k < items.length; k++) alive[items[k].createdAt] = true;
    selectedNoteIds = selectedNoteIds.filter(function (id) { return alive[id]; });
    if (noteTargetId && !alive[noteTargetId]) noteTargetId = null;
    var scroll = bigNotesEl.scrollTop;
    var newest = items[0] ? items[0].createdAt : "";
    bigNotesEl.innerHTML = "";
    if (!items.length) {
      var empty = document.createElement("div");
      empty.id = "bigNotesEmpty";
      empty.textContent = "No notes yet. Tap the red button to record, tap again to stop.";
      bigNotesEl.appendChild(empty);
    }
    var queued = queuedNoteIds();
    var busy = sessionBusy();
    var limit = phoneNotesExpanded ? items.length : PHONE_NOTES_PAGE;
    for (var i = 0; i < items.length && i < limit; i++) bigNotesEl.appendChild(buildNoteCard(items[i], queued, busy));
    if (items.length > PHONE_NOTES_PAGE) {
      var more = document.createElement("button");
      more.id = "bigMoreBtn";
      more.textContent = phoneNotesExpanded ? "Show fewer" : "Show " + (items.length - PHONE_NOTES_PAGE) + " older notes";
      more.onclick = function () { phoneNotesExpanded = !phoneNotesExpanded; renderPhoneNotes(); };
      bigNotesEl.appendChild(more);
    }
    // A new note landed: bring it into view. Otherwise keep the reader's place.
    bigNotesEl.scrollTop = (newest && newest !== phoneNewestRendered) ? 0 : scroll;
    phoneNewestRendered = newest;
    lastChromeBusy = busy;
    updatePhoneChrome();
  }

  // opts.desk: the desktop list — no selection checkbox (selecting several
  // notes to send or copy as one is the phone layout's).
  function buildNoteCard(item, queued, busy, opts) {
    opts = opts || {};
    var id = item.createdAt;
    var card = document.createElement("div");
    card.className = "bnote";
    card.setAttribute("data-id", id);
    var selected = selectedNoteIds.indexOf(id) !== -1;
    if (selected) card.classList.add("selected");
    if (id === noteTargetId || (busy && id === sessionNoteTargetId)) card.classList.add("target");

    var head = document.createElement("div");
    head.className = "bnote-head";
    var sel = document.createElement("input");
    sel.type = "checkbox";
    sel.className = "bnote-sel";
    sel.checked = selected;
    sel.title = "Select — to send or copy several notes as one";
    sel.addEventListener("change", function () { toggleNoteSelected(id, sel.checked); });
    var time = document.createElement("span");
    time.className = "bnote-time";
    time.textContent = formatNoteTime(item) + (item.editedAt ? " · edited" : "");
    if (opts.desk) head.append(time); else head.append(sel, time);
    var tag = noteTag(item, queued);
    if (tag) {
      var tagEl = document.createElement("span");
      tagEl.className = "bnote-tag " + tag.cls;
      tagEl.textContent = tag.text;
      head.append(tagEl);
    }

    // Hand-editable in place, like every other transcript surface: tap to
    // place the caret, saved on blur, Escape reverts. Locked while a take is in
    // flight (the take may be about to rewrite this very note).
    var text = document.createElement("div");
    text.className = "bnote-text";
    text.setAttribute("contenteditable", busy ? "false" : "true");
    text.textContent = item.text || "";
    text.addEventListener("paste", plainTextPaste);
    var original = item.text || "";
    text.addEventListener("focus", function () { original = text.textContent; });
    text.addEventListener("keydown", function (e) {
      if (e.key === "Escape") { text.textContent = original; text.blur(); }
    });
    text.addEventListener("blur", function () { savePhoneNoteEdit(id, text, original); });

    var actions = document.createElement("div");
    actions.className = "bnote-actions";
    var add = document.createElement("button");
    add.className = "bnote-add" + (id === noteTargetId ? " on" : "");
    add.textContent = id === noteTargetId ? "➕ Adding next take" : "➕ Add to this";
    add.title = "Your next take is added to the end of this note (tap again to cancel)";
    add.onclick = function () { toggleNoteTarget(id); };
    var copy = document.createElement("button");
    copy.className = "bnote-copy";
    copy.textContent = "Copy";
    copy.onclick = function () { if (!sessionBusy()) copyText(text.textContent); };
    actions.append(add, copy);
    if (joinedSessionCode) {
      var send = document.createElement("button");
      send.className = "bnote-send";
      send.textContent = "📤 Send";
      send.title = "Send this note to the desktop clipboard (only its new words, when the desktop already has the rest)";
      send.onclick = function () { sendPhoneNote(id); };
      actions.append(send);
    }
    var rep = document.createElement("button");
    rep.className = "bnote-report";
    rep.textContent = "Report";
    rep.title = "Report a missed word or other mistake in this note";
    rep.onclick = function () { if (!sessionBusy()) openReport({ noteText: text.textContent, noteCreatedAt: item.createdAt, service: item.stt || "elevenlabs" }); };
    actions.append(rep);
    var del = document.createElement("button");
    del.className = "bnote-del" + (pendingDeleteId === id ? " confirm" : "");
    del.textContent = pendingDeleteId === id ? "Delete?" : "🗑";
    del.title = "Delete this note (tap twice)";
    del.onclick = function () { deleteNoteTap(id); };
    actions.append(del);

    card.append(head, text);
    if (item.unfiltered) card.append(unfilteredBlock(item.unfiltered));
    card.append(actions);
    return card;
  }

  function savePhoneNoteEdit(id, el, original) {
    var newText = el.textContent;
    if (newText !== original) {
      if (!newText.trim()) {
        // An emptied note is not saved (a blank card helps nobody); Delete is
        // the way to remove one.
        el.textContent = original;
        setNoteEditStatus("A note can't be empty — use 🗑 to delete it.", "warn");
      } else {
        var items = getHistory();
        var i = items.findIndex(function (it) { return it.createdAt === id; });
        if (i >= 0) {
          var stored = items[i].text || "";
          var note = "";
          if (stored !== original) {
            // Something else wrote this note while it was being edited (every
            // writer locks the notes, so this is a backstop). Never overwrite
            // it blind: a pure addition is carried over onto the edit; anything
            // else keeps the stored text and saves the edit as a note of its own.
            var so = cleanTranscript(original).trim(), ss = cleanTranscript(stored).trim();
            if (so && ss.indexOf(so) === 0 && ss.charAt(so.length) === " ") {
              newText = cleanTranscript(newText.trim() + " " + ss.slice(so.length).trim());
              note = " (Words added meanwhile were kept at the end.)";
            } else {
              items.unshift({ text: newText, createdAt: new Date(Math.max(Date.now(), isoMs(items[0] && items[0].createdAt) + 1)).toISOString(),
                              engine: items[i].engine, sendable: items[i].sendable, editedAt: new Date().toISOString() });
              saveHistoryItems(items);
              setNoteEditStatus("That note changed while you were editing it — your edit was saved as a NEW note; check both.", "warn");
              renderHistory();
              setTimeout(function () { renderPhoneNotes(); }, 0);
              return;
            }
          }
          items[i].text = newText;
          items[i].editedAt = new Date().toISOString();
          // Direct write, then one re-render below (not setHistory: the blur
          // may be followed straight away by a tap on another note).
          saveHistoryItems(items);
          // Neutral, not "ok": the green DONE is for text reaching a clipboard.
          setNoteEditStatus("Saved your edit to the note." + note +
            (items[i].sentAt && joinedSessionCode ? " It changed after it was sent — tap 📤 Send to update the desktop (the whole note replaces its copy)." : ""), "");
          renderHistory();
        }
      }
    }
    // Re-render once the caret is really gone (activeElement settles after blur).
    setTimeout(function () { renderPhoneNotes(); }, 0);
  }

  function toggleNoteSelected(id, on) {
    var i = selectedNoteIds.indexOf(id);
    if (on && i === -1) selectedNoteIds.push(id);
    if (!on && i !== -1) selectedNoteIds.splice(i, 1);
    renderPhoneNotes();
  }

  function selectUnsentNotes() {
    selectedNoteIds = latestUnsentRun();
    // Every selected note must be on screen to be checked by eye before it goes.
    if (selectedNoteIds.length > PHONE_NOTES_PAGE) phoneNotesExpanded = true;
    renderPhoneNotes();
  }

  // "Add to this": the NEXT take is added to the end of this note — one-shot,
  // like the desktop note card. The result stays on the phone (never
  // auto-sent), so the desktop's own append can never double it.
  function toggleNoteTarget(id) {
    if (sessionBusy()) return;
    noteTargetId = (noteTargetId === id) ? null : id;
    renderPhoneNotes();
    var t = noteTargetId ? noteById(noteTargetId) : null;
    setStatus(noteTargetId
      ? "Your next take will be ADDED to " + (t ? "the " + noteClock(t) + " note" : "this note") + (joinedSessionCode && bigButtonActive() ? ". It stays on the phone until you tap Send." : ".")
      : "Your next take starts a new note.", "");
  }

  // A note's clock time for sentences ("the 4:43 PM note").
  function noteClock(item) {
    var d = new Date(item && item.createdAt);
    if (isNaN(d.getTime())) return "earlier";
    try { return d.toLocaleTimeString([], { hour: "numeric", minute: "2-digit" }); } catch (e) { return d.toTimeString().slice(0, 5); }
  }

  function deleteNoteTap(id) {
    if (sessionBusy()) return;
    if (pendingDeleteTimer) { clearTimeout(pendingDeleteTimer); pendingDeleteTimer = null; }
    if (pendingDeleteId !== id) {
      // First tap only arms it: one stray tap must never delete a note.
      pendingDeleteId = id;
      pendingDeleteTimer = setTimeout(function () { pendingDeleteTimer = null; pendingDeleteId = null; renderPhoneNotes(); }, 4000);
      renderPhoneNotes();
      return;
    }
    pendingDeleteId = null;
    if (noteTargetId === id) noteTargetId = null;
    selectedNoteIds = selectedNoteIds.filter(function (x) { return x !== id; });
    setHistory(getHistory().filter(function (it) { return it.createdAt !== id; }));
    setStatus("Note deleted.", "");
  }

  // One tap on a note's 📤: send what the desktop does not have yet.
  //   never  → the whole note (the desktop's append mode applies, as for any take)
  //   grown  → ONLY the new words — the desktop already has the rest, so the
  //            whole note would repeat it (appended onto what it holds)
  //   sent / edited → the whole note as a REPLACE: the desktop swaps it in
  //            instead of appending (a re-send or a correction, never a repeat)
  //   queued → it is already on its way: retry the queue now, never a 2nd copy
  function sendPhoneNote(id) {
    if (!joinedSessionCode || sessionBusy()) return;
    var note = noteById(id);
    if (!note) return;
    if (queuedNoteIds()[id]) {
      setStatus("That note is already waiting to send — retrying now.", "warn");
      backgroundFlush();
      return;
    }
    var full = cleanTranscript(note.text || "");
    if (!full.trim()) return;
    var st = noteSendState(note);
    if (st.kind === "grown") {
      sendTextToDesktop(st.tail, [id], "Sending the new words to the desktop (it already has the rest)…",
        { texts: [full], deliveredMsg: "The new words reached the desktop clipboard (it already had the rest). Done!" });
    } else if (st.kind === "sent" || st.kind === "edited") {
      sendTextToDesktop(full, [id], "Sending the whole edited note — the desktop keeps it as a new note…",
        { texts: [full], replace: true, deliveredMsg: "The edited note reached the desktop as a new note (its earlier version is kept there). Done!" });
    } else {
      sendTextToDesktop(full, [id], null, { texts: [full] });
    }
  }

  // "Send as one": the checked notes, oldest first, as ONE delivery of what
  // the desktop does not have yet — a note's new words if it grew, nothing if
  // the desktop already has it (left out), and a refusal for a note edited
  // after it was sent (only a whole-note replace can fix that; send it alone).
  function sendSelectedNotes() {
    if (!joinedSessionCode || sessionBusy()) return;
    var picked = getHistory().filter(function (it) { return selectedNoteIds.indexOf(it.createdAt) !== -1; });
    if (!picked.length) return;
    picked.sort(function (a, b) { return isoMs(a.createdAt) - isoMs(b.createdAt); });
    var queued = queuedNoteIds();
    var parts = [], ids = [], texts = [], left = 0;
    for (var i = 0; i < picked.length; i++) {
      var it = picked[i];
      var st = noteSendState(it);
      if (st.kind === "edited") {
        setStatus("“" + notePreview(it.text) + "” was edited after it was sent — send it on its own with its 📤 (it replaces the desktop's copy). Nothing was sent.", "warn");
        return;
      }
      if (st.kind === "sent" || queued[it.createdAt]) { left++; continue; } // already there / already on its way
      var full = cleanTranscript(it.text || "");
      parts.push(st.kind === "grown" ? st.tail : full.trim());
      ids.push(it.createdAt);
      texts.push(full);
    }
    if (!parts.length) {
      setStatus("The desktop already has " + (picked.length === 1 ? "that note" : "those notes") + " (or they are waiting to send) — nothing new to send.", "");
      return;
    }
    selectedNoteIds = [];
    renderPhoneNotes();
    sendTextToDesktop(cleanTranscript(parts.join(" ")), ids,
      (ids.length > 1 ? "Sending " + ids.length + " notes to the desktop as one note…" : "Sending to the desktop…") +
      (left ? " (" + left + " left out — the desktop already has " + (left === 1 ? "it" : "them") + ")" : ""),
      { texts: texts });
  }

  async function copySelectedNotes() {
    if (sessionBusy()) return;
    var ids = selectedNoteIds.filter(function (id) { return noteById(id); });
    if (!ids.length) return;
    var ok = await copyText(combinedNotesText(ids));
    if (ok && ids.length > 1) setStatus("Copied " + ids.length + " notes as one note.", "ok");
  }

  function setPhoneKeepMode(on) {
    if (sessionBusy()) return;
    on = Boolean(on);
    if (phoneKeepMode === on) return;
    phoneKeepMode = on;
    saveSettingsNow();
    renderPhoneNotes();
    setStatus(on
      ? "Keeping each take on this phone. Send notes when they're ready — one at a time, or select several and send them as one."
      : "Each take goes straight to the desktop again.", "");
  }

  // The queue's contents changed: re-tag the notes it carries (cheap check first).
  function refreshQueuedNoteTags() {
    var sig = deliveryQueue.map(function (it) { return (it.notes || []).join(","); }).join("|");
    if (sig === lastQueuedSig) return;
    lastQueuedSig = sig;
    renderPhoneNotes();
  }

  // Everything around the list that follows session state — cheap, so it runs
  // from updateBigScreen and the 1 s tick without rebuilding the notes.
  function updatePhoneChrome() {
    if (!bigUiEl) return;
    var busy = sessionBusy();
    bigUiEl.classList.toggle("in-session", busy);
    if (busy !== lastChromeBusy && bigNotesEl) {
      lastChromeBusy = busy;
      var texts = bigNotesEl.querySelectorAll(".bnote-text");
      for (var i = 0; i < texts.length; i++) texts[i].setAttribute("contenteditable", busy ? "false" : "true");
    }
    var active = bigButtonActive();
    if (bigModeRowEl) bigModeRowEl.style.display = (active && joinedSessionCode) ? "" : "none";
    if (bigModeSendBtnEl) bigModeSendBtnEl.classList.toggle("on", !phoneKeepMode);
    if (bigModeKeepBtnEl) bigModeKeepBtnEl.classList.toggle("on", phoneKeepMode);

    // The note the current / next take adds to.
    var tid = busy ? sessionNoteTargetId : noteTargetId;
    var tnote = (active && tid) ? noteById(tid) : null;
    bigUiEl.classList.toggle("targeting", Boolean(tnote));
    if (bigTargetBarEl) {
      if (tnote) {
        bigTargetBarEl.style.display = "";
        bigTargetTextEl.textContent = (busy ? "➕ Adding to: “" : "➕ Next take adds to: “") + notePreview(tnote.text) + "”";
        if (bigTargetCancelBtnEl) bigTargetCancelBtnEl.style.display = busy ? "none" : "";
      } else {
        bigTargetBarEl.style.display = "none";
      }
    }

    // Selection bar, or — with nothing selected — the not-sent reminder.
    if (bigSelBarEl) {
      var nSel = selectedNoteIds.length;
      var nUnsent = (active && !nSel) ? unsentNoteIds().length : 0;
      if (active && nSel) {
        bigSelBarEl.style.display = "";
        bigSelBarEl.classList.add("selecting");
        bigSelInfoEl.textContent = nSel + " selected";
        bigSelPickBtnEl.style.display = "none";
        bigSelSendBtnEl.style.display = joinedSessionCode ? "" : "none";
        bigSelSendBtnEl.textContent = nSel > 1 ? "📤 Send as one" : "📤 Send";
        bigSelCopyBtnEl.style.display = "";
        bigSelCopyBtnEl.textContent = nSel > 1 ? "Copy as one" : "Copy";
        bigSelClearBtnEl.style.display = "";
      } else if (nUnsent) {
        var nRun = latestUnsentRun().length;
        bigSelBarEl.style.display = "";
        bigSelBarEl.classList.remove("selecting");
        bigSelInfoEl.textContent = nUnsent + (nUnsent === 1 ? " note" : " notes") + " not sent yet";
        // Only the newest unbroken run is one tap away (see latestUnsentRun).
        bigSelPickBtnEl.style.display = nRun ? "" : "none";
        bigSelPickBtnEl.textContent = nRun === nUnsent
          ? (nUnsent === 1 ? "Select it" : "Select them")
          : (nRun === 1 ? "Select the latest" : "Select the latest " + nRun);
        bigSelSendBtnEl.style.display = "none";
        bigSelCopyBtnEl.style.display = "none";
        bigSelClearBtnEl.style.display = "none";
      } else {
        bigSelBarEl.style.display = "none";
      }
    }

    if (bigBtnEl) {
      // An icon, not a word (the CSS draws it from data-mode); the words ride
      // aria-label / title for screen readers and a long-press hint.
      // While the mic is still starting (startInFlight) the button is "busy",
      // not the idle record dot: words said then are not recorded yet.
      var mode = (recording && !stopping) ? "stop" : (stopping || finishing || startInFlight) ? "busy" : (tnote ? "add" : "record");
      if (bigBtnEl.getAttribute("data-mode") !== mode) {
        var words = mode === "stop" ? "Stop recording"
          : mode === "busy" ? (startInFlight ? "Starting the microphone…" : "Working…")
          : mode === "add" ? "Record a take to add to the note"
          : "Record: tap to start and stop, or hold while you talk";
        bigBtnEl.textContent = "";
        bigBtnEl.setAttribute("data-mode", mode);
        bigBtnEl.setAttribute("aria-label", words);
        bigBtnEl.title = words;
      }
    }
  }

  // Press/release handling. Pointer capture plus the cancel/lost/document
  // backstops guarantee that EVERY way a press can end routes through
  // bigBtnRelease — long-press-and-slide-away or multi-touch must never wedge
  // the recording state (never-lose-a-dictation, applied to input handling).
  function bigBtnPress(e) {
    if (e.preventDefault) e.preventDefault();
    if (bigBtnPointerId !== null) return; // a second finger never steals the press
    blurEditingNote(); // save a note mid-edit first (the take may add to it); drops the keyboard too
    bigBtnPointerId = e.pointerId !== undefined ? e.pointerId : -1;
    try { bigBtnEl.setPointerCapture(e.pointerId); } catch (err) {}
    if (startInFlight && resumeStartingTake()) {
      bigBtnEngaged = true; // pressed again before the mic was ready: this press owns the take
      bigBtnDownAt = Date.now();
    } else if (!recording && !stopping && !finishing && !startInFlight) {
      bigBtnEngaged = true;
      bigBtnDownAt = Date.now();
      startRecording();
    } else if (stopping || finishing) {
      bigBtnEngaged = true;
      bigBtnDownAt = Date.now();
      pendingStart = true; // press while finalizing queues the next dictation
    } else {
      bigBtnEngaged = false; // second tap: toggle off
      bigBtnDownAt = 0;
      stopRecording();
    }
  }

  function bigBtnRelease(e) {
    if (bigBtnPointerId === null) return;
    if (e && e.pointerId !== undefined && e.pointerId !== bigBtnPointerId) return; // not the owning finger
    bigBtnPointerId = null;
    if (!bigBtnEngaged) return;
    bigBtnEngaged = false;
    // pointercancel / lostpointercapture mean the real release will NEVER
    // arrive (gesture takeover, capture loss). Unlike a quick tap, that is a
    // stop regardless of hold duration — an open mic nobody can release is
    // never the right interpretation. (If this press toggled an existing
    // recording off, bigBtnPress already cleared bigBtnEngaged — no re-stop.)
    const cancelled = Boolean(e && (e.type === "pointercancel" || e.type === "lostpointercapture"));
    const held = bigBtnDownAt && Date.now() - bigBtnDownAt > HOTKEY_TAP_MS;
    bigBtnDownAt = 0;
    if (!held && !cancelled) return; // quick tap: keep recording, next tap stops
    if (stopping || finishing || pendingStartTimer) { cancelQueuedStart(); return; } // press ended during a finalize/queued window: don't auto-start an unheld mic
    stopRecording();
  }

  if (bigBtnEl) {
    bigBtnEl.addEventListener("pointerdown", bigBtnPress);
    bigBtnEl.addEventListener("pointerup", bigBtnRelease);
    bigBtnEl.addEventListener("pointercancel", bigBtnRelease);
    bigBtnEl.addEventListener("lostpointercapture", bigBtnRelease);
    // Long-press context menus would swallow the release.
    bigBtnEl.addEventListener("contextmenu", (e) => e.preventDefault());
    // Backstop for environments where pointer capture is unavailable: the
    // release is caught at the document even if the finger slid off the button.
    document.addEventListener("pointerup", bigBtnRelease);
    document.addEventListener("pointercancel", bigBtnRelease);
    // Leaving the app mid-press: its release will never arrive, and the button
    // used to stay owned by that finger — every later tap ignored until a
    // relaunch (2026-11-24). Treat it as the cancel it is.
    var releaseOnLeave = function () { if (bigBtnPointerId !== null) bigBtnRelease({ type: "pointercancel" }); };
    window.addEventListener("pagehide", releaseOnLeave);
    document.addEventListener("visibilitychange", function () { if (document.visibilityState !== "visible") releaseOnLeave(); });
  }

  // Phone notes layout controls (the per-note buttons are wired in buildNoteCard).
  if (bigModeSendBtnEl) bigModeSendBtnEl.onclick = () => setPhoneKeepMode(false);
  if (bigModeKeepBtnEl) bigModeKeepBtnEl.onclick = () => setPhoneKeepMode(true);
  if (bigSelPickBtnEl) bigSelPickBtnEl.onclick = () => selectUnsentNotes();
  if (bigSelSendBtnEl) bigSelSendBtnEl.onclick = () => sendSelectedNotes();
  if (bigSelCopyBtnEl) bigSelCopyBtnEl.onclick = () => copySelectedNotes();
  if (bigSelClearBtnEl) bigSelClearBtnEl.onclick = () => { selectedNoteIds = []; renderPhoneNotes(); };
  if (bigTargetCancelBtnEl) bigTargetCancelBtnEl.onclick = () => { if (noteTargetId) toggleNoteTarget(noteTargetId); };
  if (queueChipEl) queueChipEl.onclick = () => queueChipTapped();
  if (bigQueueChipEl) bigQueueChipEl.onclick = () => queueChipTapped();

  if (bigLeaveBtnEl) bigLeaveBtnEl.onclick = () => { if (phoneLeaveBtnEl) phoneLeaveBtnEl.click(); };
  if (bigSettingsBtnEl) bigSettingsBtnEl.onclick = () => setBigSettingsVisible(true);
  if (bigReturnBtnEl) bigReturnBtnEl.onclick = () => setBigSettingsVisible(false);
  if (bigButtonModeEl) bigButtonModeEl.addEventListener("change", () => {
    saveSettings();
    applyBigButtonUI();
  });

  /* ───── Controls & Event Listeners ───── */
  recordBtn.onclick = () => {
    // A second click while the mic is still starting means stop: it latches,
    // and the take ends the moment it begins.
    if (recording) stopRecording();
    else if (startInFlight) { if (!resumeStartingTake()) stopRecording(); }
    else startRecording();
  };

  forgetKeyBtn.onclick = () => {
    apiKeyEl.value = "";
    if (sonioxKeyEl) sonioxKeyEl.value = "";
    if (passphraseEl) passphraseEl.value = "";
    saveApiKeyEl.checked = false;
    localStorage.removeItem(API_KEY_STORAGE_KEY);
    localStorage.removeItem(SONIOX_KEY_STORAGE_KEY);
    localStorage.removeItem(PASSPHRASE_STORAGE_KEY);
    localStorage.removeItem(LEGACY_ACCESS_CODE_KEY);
    saveSettingsNow();
    updateAuthUI();
    if (authSectionEl) authSectionEl.open = true;
    setStatus(SHARED_MODE ? "Shared passphrase / key removed." : "API key removed.", "ok");
  };

  // Diagnostics → "Delete all notes": the first click only arms it (4 s), the
  // second deletes — one stray click must never wipe a shift's notes.
  let clearAllArmed = null;
  if (clearBtn) clearBtn.onclick = () => {
    if (sessionBusy()) return;
    if (!clearAllArmed) {
      var n = getHistory().length;
      clearBtn.textContent = "Click again to delete all " + n + (n === 1 ? " note" : " notes");
      clearAllArmed = setTimeout(function () { clearAllArmed = null; clearBtn.textContent = "Delete all notes"; }, 4000);
      return;
    }
    clearTimeout(clearAllArmed);
    clearAllArmed = null;
    clearBtn.textContent = "Delete all notes";
    localStorage.removeItem(STORE_KEY);
    latestText = "";
    finalizedSegments = [];
    currentPartial = "";
    noteTargetId = null;
    selectedNoteIds = [];
    renderHistory();
    renderPhoneNotes();
    setStatus("All notes deleted from this device.");
  };

  if (journalRecoverBtn) journalRecoverBtn.onclick = () => recoverPendingDictation();
  if (journalDiscardBtn) journalDiscardBtn.onclick = () => discardPendingDictation();
  if (bigRecoverChipEl) bigRecoverChipEl.onclick = () => recoverPendingDictation();

  if (phoneStartBtnEl) phoneStartBtnEl.onclick = () => startPhoneSession();
  if (phoneStopBtnEl)  phoneStopBtnEl.onclick  = () => stopPhoneSession();
  // Join a desktop session by code — the ONE join path, shared by the Options
  // "Join desktop" row, the primary card's "Pair to a desktop" overlay and the
  // big-button top row. Returns true on a join (false on a bad code).
  function joinDesktopSession(rawCode) {
    var code = String(rawCode || "").toUpperCase().replace(/[^A-Z0-9]/g, "");
    // Codes are always exactly 6 characters (makeSessionCode). The old "≥ 4"
    // check let a 5-character typo "pair" the phone to a room nobody listens
    // to — every take then queued against a desktop that never existed.
    if (code.length !== 6) { setStatus("Enter the 6-character code shown on the desktop (under 📱 Pair a phone).", "err"); return false; }
    if (code !== joinedSessionCode) {
      // Switching to a different desktop: queued deliveries stay CODE-BOUND
      // (doFlush never auto-POSTs them to this new code — stale text must not
      // land on the wrong chart) but are KEPT: wiping them here destroyed
      // undelivered patient text when a clinician re-linked (the field
      // incident). They flush on a same-code rejoin, age out via the TTL, or
      // go manually via "Send to desktop". Only the backoff restarts.
      if (deliveryRetryTimer) { clearTimeout(deliveryRetryTimer); deliveryRetryTimer = null; }
      deliveryRetryDelayMs = 0;
    }
    joinedSessionCode = code;
    if (phoneJoinInputEl) phoneJoinInputEl.value = code; // the Options row mirrors a join made elsewhere
    if (phoneJoinBadgeEl) phoneJoinBadgeEl.style.display = "";
    if (phoneLeaveBtnEl)  phoneLeaveBtnEl.style.display = "";
    saveSettingsNow(); // join survives reloads/PWA kills — see restorePhoneLink
    notifyDesktopOfJoin(code); // close the desktop's pairing QR overlay right away
    closeJoinOverlay(); // the phone-side pairing card is done
    updatePairButton(); // "Paired to desktop CODE ✓"
    applyBigButtonUI(); // joining flips this device into the big-button layout
    updateQueueChip();
    updateAppendChip(); // the manual "Send to desktop" button appears when joined
    renderHistory();    // history rows gain their per-row send buttons
    var joinAuthWarn = linkAuthSetupWarning();
    // Neutral class on purpose: "ok" paints the big screen DONE/green, and
    // DONE must mean a dictation reached the clipboard — not that a link was set up.
    setStatus("Paired to desktop " + code + ". Hold the button to dictate — the text lands on that desktop's clipboard." + joinAuthWarn, joinAuthWarn ? "err" : "");
    // The self-heal moment for a stranded note: (re)joining the code its items
    // are bound to flushes them right away — no waiting on the backoff timer.
    if (deliveryQueue.length) backgroundFlush();
    return true;
  }
  if (phoneJoinBtnEl) phoneJoinBtnEl.onclick = () => { joinDesktopSession(phoneJoinInputEl ? phoneJoinInputEl.value : ""); };
  if (pairPhoneBtnEl) pairPhoneBtnEl.onclick = () => openPairOverlay();
  if (pairDoneBtnEl)  pairDoneBtnEl.onclick  = () => closePairOverlay();
  if (pairEndBtnEl)   pairEndBtnEl.onclick   = () => { stopPhoneSession(); closePairOverlay(); };
  // Phone side: "Pair to a desktop" (primary card + big-button top row).
  if (pairDesktopBtnEl) pairDesktopBtnEl.onclick = () => openJoinOverlay();
  if (bigPairBtnEl)     bigPairBtnEl.onclick     = () => openJoinOverlay();
  if (joinGoBtnEl) joinGoBtnEl.onclick = () => {
    var typed = joinCodeInputEl ? joinCodeInputEl.value : "";
    if (!joinDesktopSession(typed) && joinStatusEl) {
      joinStatusEl.textContent = "Enter the 6-character code shown on the desktop (under 📱 Pair a phone).";
      joinStatusEl.className = "err";
    }
  };
  if (joinCodeInputEl) joinCodeInputEl.addEventListener("keydown", (e) => { if (e.key === "Enter" && joinGoBtnEl) { e.preventDefault(); joinGoBtnEl.click(); } });
  if (joinCloseBtnEl) joinCloseBtnEl.onclick = () => closeJoinOverlay();
  if (filterPillEl) filterPillEl.onclick = () => {
    if (recording || stopping || finishing) return; // a running take keeps the choice it started with
    diarizeEl.checked = !diarizeEl.checked;
    diarizeEl.dispatchEvent(new Event("change")); // saves the setting (per device)
    setStatus(diarizeEl.checked
      ? "Speaker filter on: the voice loudest at your mic is kept, other voices are removed (and kept in History)."
      : "Speaker filter off: every voice the mic hears goes into the note.", "");
  };
  if (diarizeEl) diarizeEl.addEventListener("change", updateFilterPill);
  if (reportProblemBtnEl) reportProblemBtnEl.onclick = () => openReport(null);
  if (showReportsBtnEl) showReportsBtnEl.onclick = () => { showReports(); };
  if (reportSendBtnEl) reportSendBtnEl.onclick = () => { sendReport(); };
  if (reportCancelBtnEl) reportCancelBtnEl.onclick = () => closeReport();
  if (reportOverlayEl) reportOverlayEl.addEventListener("keydown", (e) => { if (e.key === "Escape") closeReport(); });
  if (reportExpectedEl) reportExpectedEl.addEventListener("input", () => {
    // The vocabulary choice only means something once a word is typed.
    if (reportVocabRowEl) reportVocabRowEl.style.opacity = reportExpectedEl.value.trim() ? "1" : "0.55";
  });
  if (joinLeaveBtnEl) joinLeaveBtnEl.onclick = () => { leaveDesktopSession(); closeJoinOverlay(); };
  // Tapping the dark backdrop closes the card (nothing is lost — a join persists).
  if (joinOverlayEl) joinOverlayEl.addEventListener("click", (e) => { if (e.target === joinOverlayEl) closeJoinOverlay(); });

  if (micTipsDoneBtnEl)    micTipsDoneBtnEl.onclick    = () => closeMicTips();
  if (micTipsCloseBtnEl)   micTipsCloseBtnEl.onclick   = () => closeMicTips();
  if (micTipsEl) micTipsEl.addEventListener("keydown", (e) => { if (e.key === "Escape") closeMicTips(); });
  if (bigTipsBtnEl)        bigTipsBtnEl.onclick        = () => showMicTips();
  // Tapping the dark backdrop dismisses the tips (counts as seen).
  if (micTipsEl) micTipsEl.addEventListener("click", (e) => { if (e.target === micTipsEl) closeMicTips(); });

  // Leave the desktop session — the ONE leave path (Options row, the join
  // overlay's "Leave this desktop", and the big-button "Leave").
  function leaveDesktopSession() {
    notifyDesktopOfLeave(joinedSessionCode); // so the desktop's "Phone paired ✓" does not outlive the phone
    joinedSessionCode = "";
    // Queued deliveries are KEPT (code-bound, so they can never misdeliver):
    // re-linking passes through Leave, and the old wipe here destroyed the
    // undelivered note the clinician was trying to recover. They flush on a
    // same-code rejoin, age out via the TTL prune, or go via "Send to desktop"
    // from History. Only the retry timer/backoff stop (nothing to POST to).
    if (deliveryRetryTimer) { clearTimeout(deliveryRetryTimer); deliveryRetryTimer = null; }
    deliveryRetryDelayMs = 0; // a fresh join must start the retry backoff over (cf. phoneReconnectDelayMs)
    if (phoneJoinBadgeEl) phoneJoinBadgeEl.style.display = "none";
    if (phoneLeaveBtnEl)  phoneLeaveBtnEl.style.display = "none";
    saveSettingsNow();
    updatePairButton(); // back to "Pair to a desktop"
    applyBigButtonUI(); // leaving reverts to the normal layout (unless the override is "always")
    updateQueueChip();
    updateAppendChip(); // hide the manual "Send to desktop" button
    renderHistory();    // drop the per-row send buttons
    setStatus("Left the desktop session — dictations stay on this device now." +
      (deliveryQueue.length ? " " + deliveryQueue.length + " undelivered note" + (deliveryQueue.length === 1 ? " is" : "s are") + " kept — rejoin that code to deliver, or send from History." : ""),
      deliveryQueue.length ? "warn" : ""); // neutral (not "ok"/DONE) — a link change is not a delivered dictation; kept notes are worth a warn
  }
  if (phoneLeaveBtnEl) phoneLeaveBtnEl.onclick = () => leaveDesktopSession();

  refreshNoteLocks();

  hotkeyBtn.onclick = () => {
    capturingHotkey = !capturingHotkey;
    updateHotkeyUI();
  };

  hotkeyResetBtn.onclick = () => {
    hotkey = Object.assign({}, DEFAULT_HOTKEY);
    capturingHotkey = false;
    updateHotkeyUI();
    saveSettingsNow();
    setStatus("Hotkey reset to " + hotkeyLabel(hotkey) + ".", "ok");
  };

  downloadBtn.onclick = () => {
    const items = getHistory();
    const body = items.map((i) => {
      return "=== " + new Date(i.createdAt).toLocaleString() + " ===\\n" + i.text;
    }).join("\\n\\n");

    const a = document.createElement("a");
    a.href = URL.createObjectURL(new Blob([body], { type: "text/plain" }));
    a.download = "scribe-v2-transcripts.txt";
    a.click();
    URL.revokeObjectURL(a.href);
  };

  downloadAudioBtn.onclick = () => {
    if (!lastAudioBlob) {
      setStatus("No audio recorded yet.", "warn");
      return;
    }
    const a = document.createElement("a");
    const url = URL.createObjectURL(lastAudioBlob);
    a.href = url;
    a.download = "last-recording.webm";
    a.click();
    URL.revokeObjectURL(url);
  };

  // Makeup gain updates the live node immediately (no rebuild).
  micGainEl.addEventListener("input", () => {
    audioUserTuned = true; // hand-tuned: the iOS level seed must never overwrite this
    if (micGainNode) micGainNode.gain.value = Number(micGainEl.value) || 1;
    updateGainLabel();
    saveSettings();
  });
  if (windowTintEl) windowTintEl.addEventListener("change", () => {
    applyWindowTintMode();
    saveSettings();
  });
  if (sttPrimaryEl) sttPrimaryEl.addEventListener("change", () => {
    // The backup can never be the main service: move it off the new choice.
    if (sttBackupEl && sttBackupEl.value === sttPrimaryEl.value) {
      sttBackupEl.value = sttPrimaryEl.value !== "elevenlabs" ? "elevenlabs" : defaultBackupFor("elevenlabs");
    }
    refreshSttUi();
    saveSettings();
    setStatus("Transcription service: " + STT_LONG_NAMES[sttPrimary()] +
      (sttBackup() === "none" ? ", no backup." : ", backed up by " + sttName(sttBackup()) + "."), "");
  });
  if (sttBackupEl) sttBackupEl.addEventListener("change", () => {
    sttBackupSet = true; // picked by hand: no later default replaces it
    refreshSttUi();
    saveSettings();
  });
  if (copyTimingBtn) copyTimingBtn.addEventListener("click", async () => {
    var ok = await copyText(timingLogTsv());
    setStatus(ok ? "Timing log copied (TSV)." : "Could not copy the timing log — click the page, then retry.", ok ? "ok" : "err");
  });
  if (clearTimingBtn) clearTimingBtn.addEventListener("click", () => {
    try { localStorage.removeItem(TIMING_LOG_KEY); } catch (e) {}
    renderTimingReadout(null);
    setStatus("Timing log cleared.", "ok");
  });

  // Dynamic Scribe event listeners

  keytermsEl.addEventListener("input", updateKeytermHint);

  // A capture constraint changed: rebuild the graph for it — but never under a
  // take that is starting or recording (releaseAudio would silently end its
  // capture, and the watchdog with it). Then the next press rebuilds instead.
  function rebuildAudioForConstraints() {
    if (recording || stopping || startInFlight) { audioSuspect = true; return; }
    releaseAudio();
    tryWarmOnLoad();
  }
  noiseSuppressEl.addEventListener("change", rebuildAudioForConstraints);

  // Echo cancellation flips the iOS capture path (voice-processing unit vs plain
  // mic), so the graph must be rebuilt for the new constraint to take effect.
  echoCancelEl.addEventListener("change", () => {
    saveSettings();
    rebuildAudioForConstraints();
  });

  appendModeEl.addEventListener("change", updateAppendChip);
  if (advancedEl) advancedEl.addEventListener("toggle", saveSettings);
  if (optionsSectionEl) optionsSectionEl.addEventListener("toggle", saveSettings);
  if (keytermsSectionEl) keytermsSectionEl.addEventListener("toggle", saveSettings);

  // Credentials box: live summary while typing; collapse once credentials are
  // entered (change fires on blur). Reopen any time via the summary.
  for (const el of [apiKeyEl, sonioxKeyEl, passphraseEl]) {
    el.addEventListener("input", () => {
      updateAuthUI();
      // The "enter your key first" failure stayed FAILED/red after the key was
      // typed — a stale alarm over a fixed problem. Clear it the moment the
      // field gets content (only that specific status; a real failure stays).
      if (lastStatusCls === "err" && /(API key|passphrase) first/.test(statusEl.textContent) && el.value.trim()) {
        setStatus("Credentials entered — press the button to dictate.", "");
      }
    });
    el.addEventListener("change", () => {
      updateAuthUI();
      if (hasAuth() && authSectionEl) authSectionEl.open = false;
    });
  }

  // Keep the "appending vs fresh" countdown honest
  setInterval(updateAppendChip, 1000);

  for (const el of [
    apiKeyEl, sonioxKeyEl, passphraseEl, saveApiKeyEl, keytermsEl,
    appendModeEl, startBeepEl, diarizeEl, streamUploadEl, saveTakesEl,
  ]) {
    el.addEventListener("change", saveSettings);
    el.addEventListener("input", saveSettings);
  }

  document.addEventListener("keydown", (e) => {
    // Hotkey capture mode: the next non-modifier keypress becomes the hotkey
    if (capturingHotkey) {
      e.preventDefault();
      if (e.code === "Escape") {
        capturingHotkey = false;
        updateHotkeyUI();
        return;
      }
      if (/^(Control|Shift|Alt|Meta)(Left|Right)$/.test(e.code)) return; // wait for the main key
      hotkey = { ctrl: e.ctrlKey, alt: e.altKey, shift: e.shiftKey, meta: e.metaKey, code: e.code };
      capturingHotkey = false;
      updateHotkeyUI();
      hotkeyBtn.blur();
      saveSettingsNow();
      setStatus("Push-to-talk hotkey set to " + hotkeyLabel(hotkey) + ".", "ok");
      return;
    }

    if (e.repeat) return;

    // F13/F14 are the AutoHotkey contract (CapsLock relay) — always active.
    if (e.code === "F13") {
      e.preventDefault();
      if (startInFlight) resumeStartingTake(); // pressed again before the mic was ready; a repeat of a held press is a no-op
      else if (!recording && !stopping && !finishing) startRecording();
      else if (stopping || finishing) pendingStart = true; // PTT again while finalizing: queue it
      return;
    }
    if (e.code === "F14") {
      e.preventDefault();
      // "Already ending" = the take is winding down but has not finalized yet:
      // the capture tail (recording is STILL true while the look-ahead delay
      // line drains) or the finalize/upload. The pointer and hotkey release
      // paths already special-case this; F14 must too, because during the tail
      // "recording" is true and the old (recording || stopRequested) test sent
      // this branch to stopRecording() — which only re-latches stopRequested and
      // NEVER reached cancelQueuedStart(), so a start queued by an F13 during
      // the tail would begin after the last F14 and open a mic nobody is
      // holding. That is the F13/F14 contract, so it is checked FIRST.
      const alreadyEnding = stopping || finishing;
      if (recording && !alreadyEnding) {
        stopRecording();                 // the live capture ends here
      } else if ((stopRequested || startInFlight) && !alreadyEnding) {
        stopRecording();                 // latch: F14 beat the recorder's start (the take stops the moment it begins)
      } else {
        // Idle, or the press that queued a start just ended: a session starting
        // AFTER the last F14 would violate the contract.
        cancelQueuedStart();
      }
      return;
    }

    // In-app hotkey (default Ctrl+Space): tap toggles, hold is push-to-talk.
    if (hotkeyMatches(e)) {
      const t = e.target;
      const inField = t && (t.tagName === "INPUT" || t.tagName === "TEXTAREA" || t.isContentEditable);
      // An unmodified key (e.g. plain Space) must stay typable in form fields
      if (inField && !(hotkey.ctrl || hotkey.alt || hotkey.meta)) return;
      e.preventDefault();
      if (startInFlight && resumeStartingTake()) {
        hotkeyEngaged = true; // pressed again before the mic was ready: this press owns the take
        hotkeyDownAt = Date.now();
      } else if (!recording && !stopping && !finishing && !startInFlight) {
        hotkeyEngaged = true;
        hotkeyDownAt = Date.now();
        startRecording();
      } else if (stopping || finishing) {
        hotkeyEngaged = true;
        hotkeyDownAt = Date.now();
        pendingStart = true; // tap while finalizing queues the next dictation
      } else {
        hotkeyEngaged = false; // second tap: toggle off
        hotkeyDownAt = 0;
        stopRecording();
      }
      return;
    }
  });

  document.addEventListener("keyup", (e) => {
    if (capturingHotkey || !hotkey || !hotkey.code || e.code !== hotkey.code) return;
    if (!hotkeyEngaged) return;
    hotkeyEngaged = false;
    const held = hotkeyDownAt && Date.now() - hotkeyDownAt > HOTKEY_TAP_MS;
    hotkeyDownAt = 0;
    if (!held) return; // quick tap: keep recording, next tap stops
    if (stopping || finishing || pendingStartTimer) { cancelQueuedStart(); return; } // held through a finalize/queued window: don't auto-start an unheld mic
    stopRecording();
  });

  window.addEventListener("beforeunload", () => {
    try { releaseAudio(); } catch (e) {}
  });

  // pagehide fires on iOS PWA suspend/app-switch even when visibilitychange and
  // beforeunload don't — it is also a backgrounding, so the audio graph must be
  // treated as suspect (and rebuilt) on return. See ensureAudio / audioSuspect.
  window.addEventListener("pagehide", () => { if (backgroundingMakesMicSuspect()) audioSuspect = true; });

  // Re-engage the mic when the app comes back: bfcache restores and slept
  // tabs can leave a dead MediaStream behind that looks alive.
  window.addEventListener("pageshow", (e) => {
    if (e.persisted) releaseAudio();
    if (!recording && !stopping) tryWarmOnLoad();
    if (wakeLockDesired()) acquireWakeLock(); // re-arm keep-awake on the phone surface after a bfcache restore
  });

  document.addEventListener("visibilitychange", () => {
    if (document.visibilityState !== "visible") {
      // Backgrounding: iOS can silently kill the mic track while it keeps
      // reporting "live"/unmuted. Mark the graph suspect so the next
      // ensureAudio() rebuilds from a fresh getUserMedia instead of reusing a
      // corpse that records silence (the resume silent-capture bug). iPhone /
      // phone surface only: on the desktop it re-opened the mic at every press
      // after Cerner covered the window, losing the first words (2026-11-24).
      if (backgroundingMakesMicSuspect()) audioSuspect = true;
      return;
    }
    backgroundFlush(); // a queued phone delivery may now reach a reconnected desktop
    reconnectPhoneLinkIfNeeded(); // desktop: revive a listener socket that died while hidden, so deliveries land
    pollLatestDeliveries(true); // desktop: sweep the room NOW — a zombie socket can look OPEN for up to the pong timeout; the sweep is dedupe-safe
    pollDesktopStatus(); // phone: refresh the desktop-presence pill the moment the surface is looked at
    if (wakeLockDesired()) acquireWakeLock(); // the OS auto-releases wake locks whenever the page hides — reclaim it
    resetMicIdleHeal(); // a fresh visit gets a fresh heal budget
    // Reopened/focused while idle: re-engage a mic iOS reclaimed while hidden
    // (audioSuspect forces a real rebuild inside ensureAudio). Mid-session we
    // leave the live graph alone (the lock above is enough).
    if (!recording && !stopping && !finishing && !startInFlight) tryWarmOnLoad();
  });

  // Standalone PWAs (iOS home-screen installs) sometimes fire only focus —
  // not visibilitychange — when switching back from another app.
  window.addEventListener("focus", () => {
    backgroundFlush(); // retry any queued phone deliveries on app-switch return
    reconnectPhoneLinkIfNeeded(); // desktop: revive a listener socket that died while hidden
    pollLatestDeliveries(true); // desktop: dedupe-safe sweep past a possibly-zombie socket
    pollDesktopStatus(); // phone: refresh the presence pill on app-switch return
    if (wakeLockDesired()) acquireWakeLock(); // keep the phone surface awake on app-switch return
    resetMicIdleHeal(); // a fresh visit gets a fresh heal budget
    if (!recording && !stopping && !finishing && !startInFlight && (audioSuspect || !audioGraphHealthy())) tryWarmOnLoad();
  });

  // The link healing is the cue to retry: drain the phone delivery queue the
  // moment connectivity returns.
  window.addEventListener("online", () => { backgroundFlush(); });

  if (navigator.mediaDevices && navigator.mediaDevices.addEventListener) {
    navigator.mediaDevices.addEventListener("devicechange", () => {
      if (!recording && !stopping && !startInFlight && !audioGraphHealthy()) {
        releaseAudio();
        tryWarmOnLoad();
      }
    });
  }

  if (SHARED_MODE) {
    passphraseRow.style.display = "";
    if (apiKeyLabelEl) apiKeyLabelEl.textContent = "ElevenLabs API key (optional — shared passphrase access in use)";
    apiKeyEl.placeholder = "optional — leave blank to use the shared passphrase";
    if (sonioxKeyLabelEl) sonioxKeyLabelEl.textContent = "Soniox API key (optional — shared passphrase access in use)";
    sonioxKeyEl.placeholder = "optional — leave blank to use the shared passphrase";
  }

  renderPresetRow(); // must precede loadSettings, which re-checks persisted presets
  loadSettings();
  seedIosAudioDefaults(); // after loadSettings (respect a hand-tuned device), before updateGainLabel/tryWarmOnLoad so the seeded gain is reflected and built
  applyWindowTintMode();   // window-wide recording cue: paint the persisted mode at boot
  refreshSttUi();          // the chosen transcription service + backup (greys out services with no key)
  renderTimingReadout(null); // show the most recent stored take, if any
  updateGainLabel();
  updateFilterPill();
  updateKeytermHint();
  updateHotkeyUI();
  restoreLatestFromHistory();
  restoreJournal(); // surface a crash-interrupted dictation for recovery (best-effort, async)
  restorePhoneLink(); // resume/rejoin a persisted phone-link pairing
  applyBigButtonUI(); // after restorePhoneLink: a persisted/QR join boots straight into the big button
  updatePairButton(); // reflect any resumed phone session on the "Pair a phone" button
  updateAuthUI();
  if (authSectionEl) authSectionEl.open = !hasAuth(); // collapsed once credentials exist
  renderHistory();
  updateAppendChip();
  tryWarmOnLoad();
  watchMicPermission(); // say a lapsed or blocked mic permission while idle, not at the next press
})();
</script>
</body>
</html>`;

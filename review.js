// The proofreading page (/review, 2026-12-07). The owner listens to each saved
// take and confirms or fixes its transcript; the Worker's /api/review/takes
// routes (handleReview in worker.js) serve the takes and store each review as
// reviews/<sha>.json in the TAKES bucket. tools/export-dataset.mjs turns the
// reviewed takes into a training / A/B dataset.
//
// The page reads the access code the dictation app saved on this browser
// (same origin) and never writes it; without one it asks, and keeps the
// answer in memory only. The code rides the x-app-auth header, never a URL.
//
// Same rules as INDEX_HTML: this is a template literal, so no backticks and
// no dollar-brace anywhere inside it (comments included), regex backslashes
// are doubled, and the client JS uses string concatenation.
export const REVIEW_HTML = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <meta name="robots" content="noindex" />
  <title>Proofread saved takes</title>
  <style>
    :root {
      color-scheme: dark;
      --bg: #1a1f24; --panel: #232a31; --panel2: #12161a; --raised: #262e35;
      --text: #e8edef; --muted: #8e99a1; --line: #2e373f;
      --accent: #5cc6e6; --danger: #ff5b52; --ok: #5fe08f; --warn: #f2b640;
      --font-readout: "Bahnschrift", "DIN Alternate", "DIN 2014", "D-DIN", "Segoe UI", system-ui, sans-serif;
      --font-text: "Segoe UI Variable Text", "Segoe UI", system-ui, -apple-system, Roboto, sans-serif;
    }
    * { box-sizing: border-box; }
    [hidden] { display: none !important; }
    body { margin: 0; background: var(--bg); color: var(--text); font-family: var(--font-text); font-size: 15px; line-height: 1.45; }
    main { max-width: 760px; margin: 0 auto; padding: 16px; }
    header { display: flex; flex-wrap: wrap; align-items: baseline; gap: 8px 16px; margin-bottom: 14px; }
    h1 { margin: 0; font-family: var(--font-readout); font-size: 21px; font-weight: 600; }
    header a { margin-left: auto; color: var(--accent); text-decoration: none; }
    #progress, #meta { font-family: var(--font-readout); font-size: 13px; color: var(--muted); letter-spacing: 0.01em; }
    #progress { flex-basis: 100%; }
    select, input, textarea, button { font: inherit; color: var(--text); }
    select, input[type="password"] { background: var(--panel2); border: 1px solid var(--line); border-radius: 8px; padding: 7px 9px; }
    #meta { margin-bottom: 6px; }
    audio { display: block; width: 100%; margin: 4px 0 10px; }
    textarea {
      display: block; width: 100%; min-height: 7.5em; resize: vertical;
      background: var(--panel2); border: 1px solid var(--line); border-radius: 8px;
      padding: 10px 12px; font-size: 18px; line-height: 1.5;
    }
    textarea:focus { outline: 2px solid var(--accent); outline-offset: 1px; }
    #voices { margin: 8px 0 0; color: var(--warn); }
    #reviewed { margin: 6px 0 0; font-size: 13.5px; color: var(--muted); }
    .check { display: flex; align-items: center; gap: 8px; margin-top: 10px; }
    .row { display: flex; flex-wrap: wrap; gap: 8px; margin-top: 12px; }
    button { background: var(--raised); border: 1px solid var(--line); border-radius: 8px; padding: 9px 14px; cursor: pointer; }
    button.primary { background: var(--ok); border-color: var(--ok); color: #0d1a12; font-weight: 600; }
    button.bad { color: var(--danger); }
    button:disabled { opacity: 0.5; cursor: default; }
    button.primary:disabled { background: var(--raised); border-color: var(--line); color: var(--muted); font-weight: 400; }
    .hint { margin-top: 12px; font-size: 13px; color: var(--muted); }
    #status { min-height: 1.4em; margin-top: 8px; }
    #status.err { color: var(--danger); }
    #status.ok { color: var(--ok); }
    #codeBox { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; }
    #codeErr { flex-basis: 100%; color: var(--danger); min-height: 1.2em; }
    #empty { color: var(--muted); }
  </style>
</head>
<body>
<main>
  <header>
    <h1>Proofread saved takes</h1>
    <select id="filter" aria-label="Which takes">
      <option value="todo">To review</option>
      <option value="all">All</option>
      <option value="fixed">Fixed</option>
      <option value="ok">Correct</option>
      <option value="unusable">Unusable</option>
    </select>
    <a href="/">&larr; Dictation</a>
    <div id="progress"></div>
  </header>

  <div id="codeBox" hidden>
    <label for="code">Access code</label>
    <input id="code" type="password" autocomplete="current-password" />
    <button id="codeBtn">Open</button>
    <div id="codeErr"></div>
  </div>

  <div id="empty" hidden></div>

  <section id="card" hidden>
    <div id="meta"></div>
    <audio id="player" controls preload="auto"></audio>
    <textarea id="text" spellcheck="true" aria-label="What was said"></textarea>
    <div id="voices" hidden></div>
    <div id="reviewed"></div>
    <label class="check"><input type="checkbox" id="noisy" /> Noisy &mdash; room noise or other voices</label>
    <div class="row">
      <button id="saveBtn" class="primary">Correct &mdash; next</button>
      <button id="unusableBtn" class="bad">Unusable</button>
      <button id="skipBtn">Skip</button>
      <button id="prevBtn">&larr; Back</button>
      <button id="replayBtn">Play again</button>
    </div>
    <div class="hint">Enter saves and moves on. Esc puts the service's text back. Fix only what was misheard &mdash; don't reword it. Leave out other people's words.</div>
  </section>

  <div id="status"></div>
</main>
<script>
(function () {
  "use strict";
  var PASS_KEY = "scribe_v2_passphrase_v9";
  var LEGACY_KEY = "scribe_v2_access_code_v9";
  var SERVICE = { elevenlabs: "Scribe v2 Medical", scribe_v3: "Scribe v3", soniox: "Soniox", openai: "OpenAI", mistral: "Mistral Voxtral" };
  var VERDICT = { ok: "correct as written", fixed: "fixed", unusable: "unusable" };
  function $(id) { return document.getElementById(id); }

  var code = "";
  try { code = localStorage.getItem(PASS_KEY) || localStorage.getItem(LEGACY_KEY) || ""; } catch (e) { code = ""; }
  var takes = [];      // [{ id, saved_at, review }] newest first, from the server
  var queue = [];      // ids in the current filter
  var pos = 0;
  var filter = "todo";
  var cur = null;      // the take on screen
  var showSeq = 0;     // a later show() wins over an earlier one still loading
  var busy = false;
  var audioFor = null; // the id whose recording is in the player
  var note = "";       // shown once after a save
  var details = {};
  var audioUrls = {};

  function api(path, opts) {
    opts = opts || {};
    var headers = { "x-app-auth": code };
    if (opts.body !== undefined) headers["content-type"] = "application/json";
    return fetch(path, {
      method: opts.method || "GET", headers: headers, cache: "no-store",
      body: opts.body !== undefined ? JSON.stringify(opts.body) : undefined,
    });
  }
  function setStatus(msg, cls) { var el = $("status"); el.textContent = msg || ""; el.className = cls || ""; }
  function tidy(t) { return String(t || "").replace(/\\s+/g, " ").trim(); }

  function counts() {
    var c = { todo: 0, ok: 0, fixed: 0, unusable: 0 };
    takes.forEach(function (t) { c[t.review || "todo"] = (c[t.review || "todo"] || 0) + 1; });
    return c;
  }
  function renderProgress() {
    var c = counts();
    var done = c.ok + c.fixed + c.unusable;
    if (filter === "todo" && !queue.length) {
      $("progress").textContent = "All caught up \\u2014 " + done + " reviewed (" + c.ok + " correct, " + c.fixed + " fixed, " + c.unusable + " unusable)";
      return;
    }
    $("progress").textContent = c.todo + " to review \\u00b7 " + c.ok + " correct \\u00b7 " + c.fixed + " fixed \\u00b7 " + c.unusable + " unusable";
  }
  function buildQueue() {
    queue = takes.filter(function (t) {
      if (filter === "all") return true;
      if (filter === "todo") return !t.review;
      return t.review === filter;
    }).map(function (t) { return t.id; });
  }

  function showCode(msg) {
    $("codeBox").hidden = false;
    $("card").hidden = true;
    $("empty").hidden = true;
    $("codeErr").textContent = msg || "";
    try { $("code").focus(); } catch (e) {}
  }

  async function load() {
    setStatus("Loading\\u2026");
    var r;
    try { r = await api("/api/review/takes"); }
    catch (e) { setStatus("Could not reach the server \\u2014 " + (e && e.message), "err"); return; }
    if (r.status === 401) { setStatus(""); showCode("That access code was not accepted."); return; }
    var body = {};
    try { body = await r.json(); } catch (e) { body = {}; }
    if (!r.ok) { setStatus(body.error || ("The server answered HTTP " + r.status), "err"); return; }
    $("codeBox").hidden = true;
    takes = body.takes || [];
    buildQueue();
    setStatus("");
    show(0);
  }

  async function getDetail(id) {
    if (details[id]) return details[id];
    var r = await api("/api/review/takes/" + id);
    var b = {};
    try { b = await r.json(); } catch (e) { b = {}; }
    if (!r.ok) throw new Error(b.error || ("HTTP " + r.status));
    details[id] = b;
    return b;
  }
  async function getAudio(id) {
    if (audioUrls[id]) return audioUrls[id];
    var r = await api("/api/review/takes/" + id + "/audio");
    if (!r.ok) throw new Error("HTTP " + r.status);
    var url = URL.createObjectURL(await r.blob());
    audioUrls[id] = url;
    return url;
  }
  function prefetch(i) {
    var id = queue[i];
    if (!id) return;
    getDetail(id).then(function () { return getAudio(id); }).catch(function () {});
  }

  // Another speaker's words, when the service heard more than one voice: the
  // voice with the most words is taken as the clinician's.
  function otherVoices(words) {
    var by = {}, order = [];
    (words || []).forEach(function (w) {
      var s = w.speaker_id || "?";
      if (!by[s]) { by[s] = []; order.push(s); }
      by[s].push(w.text);
    });
    if (order.length < 2) return "";
    order.sort(function (a, b) { return by[b].length - by[a].length; });
    return order.slice(1).map(function (s) { return "\\u201c" + by[s].join(" ") + "\\u201d"; }).join(" and ");
  }
  function when(iso) {
    try { return new Date(iso).toLocaleString([], { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" }); }
    catch (e) { return iso || ""; }
  }
  // A text is confirmed only beside its own recording, and never empty (a
  // take with nothing usable to say is Unusable). Unusable needs no audio: a
  // recording that cannot be loaded is one way a take is unusable.
  function syncButtons() {
    var empty = !tidy($("text").value);
    var edited = cur && tidy($("text").value) !== tidy(cur.text);
    $("saveBtn").textContent = empty ? "Type what was said" : (edited ? "Save my fix \\u2014 next" : "Correct \\u2014 next");
    $("saveBtn").disabled = busy || !cur || audioFor !== cur.id || empty;
    $("unusableBtn").disabled = busy || !cur;
    $("skipBtn").disabled = busy;
    $("filter").disabled = busy;
  }
  function clearPlayer() {
    var p = $("player");
    audioFor = null;
    findingLength = false;
    try { p.pause(); } catch (e) {}
    p.removeAttribute("src");
    try { p.load(); } catch (e) {}
  }
  // The box grows with the text, so a long take is never cut off (the phone).
  function fitText() {
    var t = $("text");
    t.style.height = "auto";
    if (t.scrollHeight) t.style.height = (t.scrollHeight + 2) + "px";
  }

  // A MediaRecorder webm carries no length, so the player shows no scrubber
  // until it has read to the end. Asking for a far-off time makes the browser
  // find the length; then back to the start.
  var findingLength = false;
  $("player").addEventListener("loadedmetadata", function () {
    var p = $("player");
    if (p.duration === Infinity) { findingLength = true; p.currentTime = 1e9; }
  });
  $("player").addEventListener("durationchange", function () {
    var p = $("player");
    if (findingLength && isFinite(p.duration)) { findingLength = false; p.currentTime = 0; }
  });

  async function show(i) {
    var seq = ++showSeq;
    // Nothing can be saved until this take is on screen: an Enter pressed
    // while it loads must not save the previous take again, and the previous
    // take's recording must not play beside this take's text.
    cur = null;
    clearPlayer();
    syncButtons();
    if (i < 0) i = 0;
    pos = i;
    renderProgress();
    var id = queue[i];
    if (!id) {
      cur = null;
      $("card").hidden = true;
      $("empty").hidden = false;
      $("empty").textContent = filter === "todo" ? "Nothing left to review. New takes show up here as they are saved." : "No takes here.";
      setStatus(note, note ? "ok" : "");
      note = "";
      return;
    }
    $("empty").hidden = true;
    var d;
    try { d = await getDetail(id); }
    catch (e) { if (seq === showSeq) setStatus("Could not load this take \\u2014 " + (e && e.message), "err"); return; }
    if (seq !== showSeq) return;
    cur = d;
    $("card").hidden = false;
    var svc = SERVICE[d.provider] || d.model || d.provider || "unknown service";
    $("meta").textContent = when(d.saved_at) + " \\u00b7 " + (d.rec_ms ? (d.rec_ms / 1000).toFixed(1) + " s" : "length unknown") +
      " \\u00b7 " + svc + " \\u00b7 " + (i + 1) + " of " + queue.length;
    var rv = d.review;
    $("text").value = rv && rv.verdict !== "unusable" && typeof rv.text === "string" ? rv.text : d.text;
    fitText();
    $("noisy").checked = Boolean(rv && rv.noisy);
    var said = rv ? "Reviewed: " + (VERDICT[rv.verdict] || rv.verdict) + (rv.verdict === "fixed" ? " (the service wrote: " + rv.raw_text + ")" : "") : "";
    if (!d.ok) said = (said ? said + " \\u00b7 " : "") + "This take failed to transcribe" + (d.error ? ": " + d.error : "") + ". Type what was said.";
    $("reviewed").textContent = said;
    var v = otherVoices(d.words);
    $("voices").hidden = !v;
    $("voices").textContent = v ? "Another voice was heard: " + v + ". Keep only your own words." : "";
    syncButtons();
    $("prevBtn").disabled = i === 0;
    setStatus(note, note ? "ok" : "");
    note = "";
    if (!("ontouchstart" in window)) { try { $("text").focus(); } catch (e) {} }
    try {
      var url = await getAudio(id);
      if (seq !== showSeq) return;
      var p = $("player");
      findingLength = false;
      p.src = url;
      audioFor = id;
      syncButtons();
      var played = p.play();
      if (played && played.catch) played.catch(function () {});
    } catch (e) {
      if (seq === showSeq) setStatus("Could not load the audio (" + (e && e.message) + "), so this text cannot be confirmed. Skip it, or mark it Unusable if the recording is lost.", "err");
    }
    prefetch(i + 1);
  }

  async function save(unusable) {
    if (!cur || busy) return;
    if (!unusable) {
      if (audioFor !== cur.id) return; // still loading its recording, or it would not load
      if (!tidy($("text").value)) { setStatus("Type what was said, or mark it Unusable.", "err"); return; }
    }
    var id = cur.id;
    busy = true;
    syncButtons();
    setStatus("Saving\\u2026");
    var r, b = {};
    try {
      r = await api("/api/review/takes/" + id, {
        method: "PUT",
        body: { text: $("text").value, unusable: unusable === true, noisy: $("noisy").checked },
      });
      try { b = await r.json(); } catch (e) { b = {}; }
    } catch (e) {
      busy = false; syncButtons();
      setStatus("NOT saved \\u2014 could not reach the server (" + (e && e.message) + "). Your text is still in the box.", "err");
      return;
    }
    busy = false;
    syncButtons();
    if (r.status === 401) { showCode("That access code was not accepted."); return; }
    if (!r.ok || !b.review) { setStatus("NOT saved \\u2014 " + (b.error || ("HTTP " + r.status)), "err"); return; }
    if (details[id]) details[id].review = b.review;
    takes.forEach(function (t) { if (t.id === id) t.review = b.review.verdict; });
    note = "Saved as " + (VERDICT[b.review.verdict] || b.review.verdict) + ".";
    // Found by its id: where the take saved was, whatever moved meanwhile.
    var at = queue.indexOf(id);
    if (at < 0) at = pos;
    else if (filter === "todo") { queue.splice(at, 1); show(at); return; }
    show(at + 1);
  }

  $("text").addEventListener("keydown", function (e) {
    if (e.key === "Enter" && !e.shiftKey && !e.isComposing) { e.preventDefault(); save(false); }
    else if (e.key === "Escape" && cur) { e.preventDefault(); $("text").value = cur.text; syncButtons(); fitText(); }
  });
  $("text").addEventListener("input", function () { syncButtons(); fitText(); });
  $("saveBtn").addEventListener("click", function () { save(false); });
  $("unusableBtn").addEventListener("click", function () { save(true); });
  $("skipBtn").addEventListener("click", function () { if (!busy) show(pos + 1); });
  $("prevBtn").addEventListener("click", function () { if (!busy && pos > 0) show(pos - 1); });
  $("replayBtn").addEventListener("click", function () {
    var p = $("player");
    try { p.currentTime = 0; } catch (e) {}
    var played = p.play();
    if (played && played.catch) played.catch(function () {});
  });
  $("filter").addEventListener("change", function () {
    // Not while a save is in flight: its answer moves on within this list.
    if (busy) { $("filter").value = filter; return; }
    filter = $("filter").value;
    buildQueue();
    show(0);
  });
  function submitCode() {
    var c = $("code").value.trim();
    if (!c) { $("codeErr").textContent = "Type the access code."; return; }
    code = c;
    $("codeErr").textContent = "";
    load();
  }
  $("codeBtn").addEventListener("click", submitCode);
  $("code").addEventListener("keydown", function (e) { if (e.key === "Enter") { e.preventDefault(); submitCode(); } });

  if (code) load(); else showCode("");
})();
</script>
</body>
</html>
`;

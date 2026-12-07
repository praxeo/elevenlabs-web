#!/usr/bin/env node
// Build a dataset from the saved takes (R2 bucket eleven-takes) and your
// proofreading (/review). No dependencies: Node 18+, and ffmpeg on the PATH to
// convert the audio (optional).
//
//   node tools/export-dataset.mjs --out ./dataset
//       downloads the bucket into ./eleven-takes first (needs the environment
//       variables CLOUDFLARE_ACCOUNT_ID and CLOUDFLARE_API_TOKEN, a token that
//       can read R2), then builds ./dataset
//   node tools/export-dataset.mjs --from ./eleven-takes --out ./dataset
//       builds from a copy you already have (rclone sync r2:eleven-takes ./eleven-takes)
//
// Options: --cache DIR   where the download goes (default ./eleven-takes)
//          --no-convert  keep the recorded webm/mp4 in data/ instead of 16 kHz mono WAV
//
// What it writes (PHI: patients' voices and note text — never commit it):
//   data/metadata.jsonl   one line per proofread, usable take: file_name, text
//                         (YOUR text), raw_text (the service's), verdict, noisy, ...
//                         Hugging Face's "audiofolder" loader reads data/ as is.
//   data/audio/           the audio of those takes (16 kHz mono WAV with ffmpeg)
//   original/             every recording exactly as saved
//   all_takes.jsonl       every take with its status (ok / fixed / unusable / to_review)
//   summary.txt           counts, and how often each service was wrong on the takes you proofread
//
// Run it again after more proofreading: the download fetches only what is new
// or changed (by etag), and deletes from the copy what was deleted from the
// bucket; data/ and original/ are rebuilt to match the takes and reviews.
import fs from "node:fs";
import path from "node:path";
import { spawnSync } from "node:child_process";

const BUCKET = "eleven-takes";
const KEY_RE = /^(takes|reviews)\/[0-9a-f]{64}\.(json|webm|mp4|ogg)$/;
const NAME_RE = /^[0-9a-f]{64}\.(json|webm|mp4|ogg)$/;
const AUDIO_RE = /^[0-9a-f]{64}\.(webm|mp4|ogg)$/;
const MANIFEST = ".r2-etags.json"; // key -> etag of what this copy holds
// CLOUDFLARE_API_BASE exists for the tests (a local stand-in for the API).
const API_BASE = process.env.CLOUDFLARE_API_BASE || "https://api.cloudflare.com/client/v4";
const SERVICES = [
  [/^scribe_v2_medical$/, "Scribe v2 Medical"],
  [/^scribe_v3$/, "Scribe v3"],
  [/^stt-async/, "Soniox"],
  [/^gpt-/, "OpenAI gpt-transcribe"],
  [/^voxtral/, "Mistral Voxtral"],
];

function fail(msg) {
  process.stderr.write("export-dataset: " + msg + "\n");
  process.exit(1);
}

function parseArgs(argv) {
  const a = { from: null, out: null, cache: "eleven-takes", convert: true };
  for (let i = 0; i < argv.length; i++) {
    const k = argv[i];
    if (k === "--from") a.from = argv[++i];
    else if (k === "--out") a.out = argv[++i];
    else if (k === "--cache") a.cache = argv[++i];
    else if (k === "--no-convert") a.convert = false;
    else if (k === "--help" || k === "-h") { process.stdout.write(fs.readFileSync(new URL(import.meta.url)).toString().split("\nimport ")[0] + "\n"); process.exit(0); }
    else fail("unknown option " + k + " (try --help)");
  }
  if (!a.out) fail("say where the dataset goes: --out DIR");
  return a;
}

// ── Download (Cloudflare's R2 REST API, the same token wrangler uses) ──
async function download(dir) {
  const account = process.env.CLOUDFLARE_ACCOUNT_ID;
  const token = process.env.CLOUDFLARE_API_TOKEN;
  if (!account || !token) {
    fail("set CLOUDFLARE_ACCOUNT_ID and CLOUDFLARE_API_TOKEN (a token that can read R2), or pass --from a folder copied with rclone");
  }
  const base = API_BASE + "/accounts/" + account + "/r2/buckets/" + BUCKET + "/objects";
  const auth = { Authorization: "Bearer " + token };
  const objects = [];
  let cursor = null;
  for (;;) {
    const q = new URLSearchParams({ per_page: "1000" });
    if (cursor) q.set("cursor", cursor);
    const r = await fetch(base + "?" + q, { headers: auth });
    const body = await r.json().catch(() => ({}));
    if (!r.ok || !body.success) fail("listing the bucket failed: HTTP " + r.status + " " + JSON.stringify(body.errors || "").slice(0, 200));
    objects.push(...(body.result || []));
    const info = body.result_info || {};
    if (!info.is_truncated || !info.cursor) break;
    cursor = info.cursor;
  }
  const ours = objects.filter((o) => KEY_RE.test(o.key)); // only names we write; never a path we did not expect
  let had = {};
  try { had = JSON.parse(fs.readFileSync(path.join(dir, MANIFEST), "utf8")) || {}; } catch { had = {}; }
  // A take's JSON is rewritten whenever the same recording is uploaded again
  // (a retry, a rescue) and can keep its size, and a review is rewritten in
  // place: so the etag decides, not the size.
  const todo = ours.filter((o) => {
    const dest = path.join(dir, o.key);
    return !fs.existsSync(dest) || fs.statSync(dest).size !== o.size || !o.etag || had[o.key] !== o.etag;
  });
  fs.mkdirSync(path.join(dir, "takes"), { recursive: true });
  fs.mkdirSync(path.join(dir, "reviews"), { recursive: true });
  let next = 0, done = 0;
  const worker = async () => {
    while (next < todo.length) {
      const o = todo[next++];
      const r = await fetch(base + "/" + encodeURIComponent(o.key), { headers: auth });
      if (!r.ok) fail("downloading " + o.key + " failed: HTTP " + r.status);
      const buf = Buffer.from(await r.arrayBuffer());
      if (buf.length !== o.size) fail("downloading " + o.key + " came back " + buf.length + " bytes, expected " + o.size);
      const dest = path.join(dir, o.key);
      fs.writeFileSync(dest + ".part", buf);
      fs.renameSync(dest + ".part", dest);
      done++;
    }
  };
  await Promise.all(Array.from({ length: 8 }, worker));
  // The copy mirrors the bucket: what was deleted there (a take the owner
  // removed, PHI included) is deleted here. Only after the WHOLE listing came
  // back, and only our own file names.
  const listed = new Set(ours.map((o) => o.key));
  let removed = 0;
  for (const sub of ["takes", "reviews"]) {
    for (const f of fs.readdirSync(path.join(dir, sub))) {
      if (NAME_RE.test(f) && !listed.has(sub + "/" + f)) { fs.unlinkSync(path.join(dir, sub, f)); removed++; }
    }
  }
  const manifest = {};
  for (const o of ours) if (o.etag) manifest[o.key] = o.etag;
  fs.writeFileSync(path.join(dir, MANIFEST), JSON.stringify(manifest));
  process.stdout.write("Downloaded " + done + " new or changed files (" + objects.length + " in the bucket) into " + dir +
    (removed ? "; deleted " + removed + " no longer in the bucket" : "") + "\n");
}

// ── Scoring: word error rate of the service's text against yours ──
function words(t) {
  return String(t || "")
    .toLowerCase()
    .replace(/[‘’]/g, "'")
    .replace(/[-–—/]/g, " ")
    .replace(/[^\p{L}\p{N}'\s]/gu, " ")
    .split(/\s+/)
    .filter(Boolean);
}
function editDistance(a, b) {
  let prev = Array.from({ length: b.length + 1 }, (_, j) => j);
  for (let i = 1; i <= a.length; i++) {
    const cur = [i];
    for (let j = 1; j <= b.length; j++) {
      cur[j] = Math.min(prev[j] + 1, cur[j - 1] + 1, prev[j - 1] + (a[i - 1] === b[j - 1] ? 0 : 1));
    }
    prev = cur;
  }
  return prev[b.length];
}

function serviceName(rec) {
  const model = String(rec.model || "");
  for (const [re, name] of SERVICES) if (re.test(model)) return name;
  return model || rec.provider || "unknown";
}
function speakerCount(rec) {
  const ws = (rec.answer && Array.isArray(rec.answer.words)) ? rec.answer.words : [];
  return new Set(ws.filter((w) => w && w.type !== "spacing" && w.type !== "audio_event").map((w) => w.speaker_id || "?")).size;
}
function readJson(file) {
  try { return JSON.parse(fs.readFileSync(file, "utf8")); } catch { return null; }
}
function copyIfChanged(src, dest) {
  if (fs.existsSync(dest) && fs.statSync(dest).size === fs.statSync(src).size) return;
  fs.copyFileSync(src, dest);
}
const plural = (n, one, many) => n + " " + (n === 1 ? one : (many || one + "s"));
const minutes = (ms) => (ms / 60000).toFixed(1) + " min";

function build(from, out, convertWanted) {
  const takesDir = path.join(from, "takes");
  if (!fs.existsSync(takesDir)) fail("no takes/ folder in " + from + " (expected a copy of the bucket: takes/ and reviews/)");
  let convert = convertWanted;
  if (convert && spawnSync("ffmpeg", ["-version"], { encoding: "utf8" }).status !== 0) {
    process.stderr.write("export-dataset: ffmpeg not found, so data/ keeps the recorded webm/mp4 (install ffmpeg for 16 kHz WAV, or pass --no-convert)\n");
    convert = false;
  }
  const takes = [];
  let unreadable = 0;
  for (const f of fs.readdirSync(takesDir).filter((n) => /^[0-9a-f]{64}\.json$/.test(n)).sort()) {
    const rec = readJson(path.join(takesDir, f));
    const id = f.slice(0, 64);
    // The audio file must be the one this take's name says (its own id), so
    // no path in a JSON can point a copy outside takes/.
    const audio = rec && String(rec.audio_file || "");
    if (!rec || !AUDIO_RE.test(audio) || audio.slice(0, 64) !== id || !fs.existsSync(path.join(takesDir, audio))) { unreadable++; continue; }
    takes.push({ id, rec, review: readJson(path.join(from, "reviews", id + ".json")) });
  }
  takes.sort((a, b) => String(a.rec.saved_at || "").localeCompare(String(b.rec.saved_at || "")) || a.id.localeCompare(b.id));

  for (const d of ["original", "data/audio"]) fs.mkdirSync(path.join(out, d), { recursive: true });
  const all = [];
  const meta = [];
  const keep = new Set();
  const failedConversions = [];
  for (const t of takes) {
    const { id, rec, review } = t;
    const verdict = review && ["ok", "fixed", "unusable"].includes(review.verdict) ? review.verdict : null;
    const src = path.join(takesDir, rec.audio_file);
    copyIfChanged(src, path.join(out, "original", rec.audio_file));
    const base = {
      id,
      saved_at: rec.saved_at || null,
      duration_s: rec.rec_ms ? rec.rec_ms / 1000 : null,
      service: serviceName(rec),
      model: rec.model || null,
      raw_text: rec.ok === false ? null : String(rec.text || ""),
      noisy: Boolean(review && review.noisy),
      speakers: speakerCount(rec),
      surface: rec.surface || null,
    };
    // An empty label is no reference (the review page refuses one; an old or
    // hand-written review could still hold one): the take needs another look.
    const text = verdict === "ok" || verdict === "fixed" ? String(review.text || "").trim() : "";
    const reference = text ? text : null;
    const status = verdict === "unusable" || reference !== null ? verdict : "to_review";
    all.push(Object.assign({}, base, { status, text: reference, audio_file: "original/" + rec.audio_file }));
    if (reference === null) continue;
    let fileName = "audio/" + (convert ? id + ".wav" : rec.audio_file);
    const dest = path.join(out, "data", fileName);
    if (convert) {
      if (!fs.existsSync(dest)) {
        const tmp = dest + ".part.wav";
        const r = spawnSync("ffmpeg", ["-v", "error", "-y", "-i", src, "-vn", "-ac", "1", "-ar", "16000", "-c:a", "pcm_s16le", "-bitexact", tmp], { encoding: "utf8" });
        if (r.status !== 0) { failedConversions.push(id); try { fs.unlinkSync(tmp); } catch {} continue; }
        fs.renameSync(tmp, dest);
      }
    } else {
      copyIfChanged(src, dest);
    }
    keep.add(path.basename(fileName));
    meta.push(Object.assign({ file_name: fileName, text: reference }, base, { verdict }));
  }
  // original/ holds the takes that exist: one deleted from the bucket leaves it.
  const audioNames = new Set(takes.map((t) => t.rec.audio_file));
  for (const f of fs.readdirSync(path.join(out, "original"))) {
    if (!audioNames.has(f)) fs.unlinkSync(path.join(out, "original", f));
  }
  // data/ matches the reviews exactly: a take later marked unusable leaves it.
  for (const f of fs.readdirSync(path.join(out, "data", "audio"))) {
    if (!keep.has(f)) fs.unlinkSync(path.join(out, "data", "audio", f));
  }
  const jsonl = (rows) => rows.map((r) => JSON.stringify(r)).join("\n") + (rows.length ? "\n" : "");
  fs.writeFileSync(path.join(out, "data", "metadata.jsonl"), jsonl(meta));
  fs.writeFileSync(path.join(out, "all_takes.jsonl"), jsonl(all));

  // The summary
  const count = (s) => all.filter((t) => t.status === s).length;
  const ms = (rows) => rows.reduce((n, t) => n + (t.duration_s || 0) * 1000, 0);
  const lines = [];
  lines.push("Saved takes: " + all.length + " (" + minutes(ms(all)) + " of audio)" + (unreadable ? "; " + unreadable + " skipped (unreadable or missing audio)" : ""));
  lines.push("Proofread: " + (all.length - count("to_review")) + " of " + all.length + " — " + count("ok") + " correct, " + count("fixed") + " fixed, " + count("unusable") + " unusable; " + count("to_review") + " to review");
  lines.push("In data/: " + plural(meta.length, "take") + ", " + minutes(ms(meta)) + ", " + meta.filter((m) => m.noisy).length + " marked noisy, " + meta.filter((m) => m.speakers > 1).length + " with more than one voice heard" + (convert ? " (16 kHz mono WAV)" : " (audio as recorded)"));
  if (failedConversions.length) lines.push("NOT in data/: " + plural(failedConversions.length, "take") + " ffmpeg could not convert: " + failedConversions.join(", "));
  lines.push("");
  lines.push("How often each service was wrong, on the takes you proofread");
  lines.push("(word error rate of its raw text against yours; punctuation and capitals ignored):");
  const by = new Map();
  for (const m of meta) {
    const s = by.get(m.service) || { takes: 0, words: 0, errors: 0, fixed: 0 };
    const ref = words(m.text);
    s.takes++;
    s.words += ref.length;
    s.errors += editDistance(ref, words(m.raw_text));
    if (m.verdict === "fixed") s.fixed++;
    by.set(m.service, s);
  }
  const row = (name, s) => "  " + name.padEnd(22) + plural(s.takes, "take").padEnd(11) + plural(s.words, "word").padEnd(12) +
    plural(s.errors, "error").padEnd(11) + (s.words ? (100 * s.errors / s.words).toFixed(1) + "%" : "-").padStart(6) + "   " + s.fixed + " fixed";
  if (!by.size) lines.push("  nothing proofread yet — open /review on the dictation app");
  for (const [name, s] of [...by.entries()].sort((a, b) => b[1].takes - a[1].takes)) lines.push(row(name, s));
  if (by.size > 1) {
    const tot = [...by.values()].reduce((a, s) => ({ takes: a.takes + s.takes, words: a.words + s.words, errors: a.errors + s.errors, fixed: a.fixed + s.fixed }), { takes: 0, words: 0, errors: 0, fixed: 0 });
    lines.push(row("All services", tot));
    lines.push("Each take was written by one service, so the services are scored on different takes.");
  }
  lines.push("A number written differently (\"2\" vs \"two\") counts as an error.");
  const summary = lines.join("\n") + "\n";
  fs.writeFileSync(path.join(out, "summary.txt"), summary);
  process.stdout.write(summary);
}

const args = parseArgs(process.argv.slice(2));
let from = args.from;
if (!from) {
  from = args.cache;
  await download(from);
}
build(path.resolve(from), path.resolve(args.out), args.convert);

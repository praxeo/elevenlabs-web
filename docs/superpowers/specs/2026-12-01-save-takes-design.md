# Save every take's audio with its transcript (R2)

2026-12-01. Short design (one PR).

## Why

John: "I want to save all recordings and transcript pairs somehow for further analysis and training", "Can we save them on Cloudflare", "This will allow me to AB test". The transcript he wants is the service's **raw** output — "I want the incorrect text and I edit it in another software" — so the corrected text lives outside this app and he pairs it himself. The point is comparison: the same recordings through different services or settings, scored against his corrected text.

## Goals

- Every take sent with the access code is saved as a pair: the audio exactly as uploaded, and a JSON file with the service's raw answer and everything that might be the "B" of an A/B test.
- One place for every device, downloadable as a dataset folder.
- A per-device off switch (John: "Yeah add an off switch"), because others may dictate with the same access code.

## Non-goals

- The clinician's corrected text (it is edited in other software).
- A script that replays saved audio through the other services (an easy follow-up).
- A query index in D1 (can be built later from the JSON files).
- Live A/B assignment (e.g. alternating services per take).

## Anti-goals (a failure even if it works)

- A take that gets slower, or whose outcome changes, because of saving. Saving starts after the answer is on its way back and can never fail a dictation.
- A take saved from a device whose switch is off.
- A device on its own ElevenLabs key saved to the owner's bucket.
- The access code, an API key or any request header stored.
- One recording saved many times over by retries.

## Approaches

1. **Each take as a pair of files in R2 (picked).** `takes/<fingerprint>.<ext>` + `takes/<fingerprint>.json`. The files are the dataset: one place, nothing to join, rclone downloads it as a folder.
2. Audio in R2, text in D1 (like the reports). SQL queries directly, but a training export needs a script to match rows to audio.
3. The app uploads the pair itself after each take. Rejected: a second upload from every device (worst on the phone), more failure modes, and the Worker already holds both halves.

John: "A" (raw output), and the A/B purpose fits 1; he did not object to 1.

## The design

**Storage.** New R2 bucket `eleven-takes`, binding `TAKES` in `wrangler.toml`. The bucket is created on the account before the merge (a deploy with a binding to a missing bucket fails). Kept until deleted; an expiry is an R2 lifecycle rule in the dashboard.

**Key.** The SHA-256 of the audio bytes (hex). A retry, a hedged second copy, or the background rescue of the same recording writes the same key, so it replaces the pair instead of duplicating it. Extension from the upload's type (`webm`, `mp4`, `ogg`).

**Where it happens (Worker).** Both routes, after `sttRace` has an outcome, in `ctx.waitUntil` — never awaited before the response. Every R2 call is try/caught; a failure is swallowed (and never logged with a URL, header or body).
- Batch route: the `File` it already holds.
- Streamed route: the relayed chunks. Today a copy is kept only when a backup is set; when saving applies it is kept always.
- Only in shared mode (the access code checked); never on a BYO key. Never when the client sends `save_take=0`.

**Failed takes.** Saved too, with the error. When a later upload of the same recording succeeds it replaces the failed pair, and the JSON keeps `first_error` (one read of the old JSON before the write). An outcome no service can use (too short/too large, refused before any service) is not saved.

**The JSON (my call on field names):** `saved_at`, `audio_sha256`, `audio_bytes`, `audio_type`, `rec_ms`; `route` (`batch`/`stream`); `primary`, `provider` (the service that answered), `fallback` (bool), `model`; the raw answer — `text`, `words` (with `speaker_id` and timings, before the client's speaker filter), `audio_duration_secs` — or `error`/`status`; `keyterms`, `diarize`; the device's capture settings `noise_suppression`, `echo_cancel`, `mic_gain`; `surface` (`phone`/`desktop`); `first_error` when a failed try came first.

**Client.** `sttClientFields()` (shared by both routes) adds `save_take` (`1`/`0`), `noise_suppression`, `echo_cancel`, `mic_gain`, `surface`. No extra request.

**Off switch.** Diagnostics: a checkbox "Save my dictations to the cloud for analysis", on by default, per device (additive `_v9` field `saveTakes`, per-device side of the portability split). Its hint says what is saved and where. My call: Diagnostics, not Options, because it is about measurement, and Options is held to the choices a clinician makes every day.

**Getting them out.** README + CLAUDE.md: the rclone command (needs an R2 API token John creates once) and a `wrangler r2 object` example.

## Left to the builder

The JSON's exact layout, the fingerprint code, how the stream route's chunk copy is reused, and the tests (Worker: pair written with the right content, off switch, BYO key, retry replaces, failure recorded, R2 failure harmless; client: fields sent, switch persists).

## Privacy

Every patient's voice and note text, kept with no end date. Cloudflare signs a BAA only for Enterprise customers. John chose cloud storage of note text for the reports already; this extends it to audio.

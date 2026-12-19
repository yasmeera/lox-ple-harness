# lox-ple-harness — Google PLE (Kaggle $400.000)

Entri harness agen untuk **Physical-Engineering's Last Exam (PLE)**:
85 tugas engineering (29 dev publik + 56 hidden), 6 jam/tugas, hadiah
$250K/$100K/$50K. Deadline submit: **5 Jan 2027 23:59 UTC =
6 Jan 2027 07:59 WITA**. Panduan resmi: https://ple-bench.com/competition/guide
Kompetisi: https://www.kaggle.com/competitions/physical-engineerings-last-exam

## Cara kerja

- **Model:** `google-cloud/claude-opus-5-5` (Google-sponsored, gratis di
  evaluator; kunci disuntik evaluator, TIDAK ada API key di repo ini).
  Di paper PLE ini konfigurasi terkuat (50,6% mean, $17,18/tugas di harness
  terbaik mereka) — itu angka mereka, bukan janji hasil kita.
- **Harness Python stdlib murni** (`serve.py` + `harness.py`, tanpa pip):
  server WebSocket protokol kompetisi ditulis sendiri, streaming chat
  completions, prompt-cache Claude, retry 429/5xx backoff, fallback bentuk
  request saat 400. Build tidak bisa gagal karena dependensi.
- **Tiga peran, percakapan terpisah:** Planner (ledger syarat bernomor +
  rencana, maks 8% waktu) → Worker (deliverable compliant dulu, lalu
  optimasi; s.d. 50%) → Verifier konteks segar (cek ulang path/format,
  hitung ulang angka pengatur, PASS/ISSUES) → ronde Fix (s.d. 80%/97%) atau
  ronde Optimasi hanya setelah PASS dan waktu masih >45%, dengan backup
  deliverable yang sudah lolos.
- **Prinsip skor:** tugas constraint+objective dinilai
  `s = 0,4p + 0,6·G·O'`; langgar 1 hard constraint → plafon 40%. Karena itu
  prompt memaksa: path/format persis dulu, hard constraint dulu, baru
  optimasi objective; hitung pakai skrip + satuan eksplisit; verifikasi
  mandiri (parse ulang file, hitung cara kedua).
- **Tools model:** `bash`, `read_file`, `write_file`, klien MCP penuh
  (`mcp_tools` bisa difilter, `mcp_call` sesi + SSE/JSON) untuk tugas yang
  deliverable-nya di app server lokal (mail/docs/spreadsheet/CAD).
- **Anti-gagal:** budget waktu per fraksi `agent_timeout_sec`, wrap-up paksa
  sebelum deadline tiap tahap, `cancel` → langsung `done` + ringkasan +
  daftar file faktual, laporan `usage`, trim konteks lama.

## Hasil uji lokal (jujur)

- `python3 tests/mock_test.py` — **6/6 lolos**: alur planner→worker→
  verifier→optimizer, tool bash/read/write, MCP initialize/list/call,
  pesan usage/log/done, mode tugas pendek (smoke), dan cancel di tengah
  panggilan model lambat → `done` dalam 2,1 detik. Ini uji protokol dengan
  model+evaluator mock, BUKAN skor tugas engineering.
- **Skor dev set resmi: BELUM ADA (0 dari 29 terukur).** Mesin ini tidak
  punya Docker/uv dan tidak punya akses model proxy (butuh proyek GCP
  sendiri berbayar / API key sendiri untuk run lokal). Karena itu
  `artifacts/` belum ada dan `kit check`/`kit artifacts` belum dijalankan.
  Tanpa `artifacts/` hasil `eval/run.py`, entri ditolak/dev score 0 —
  JANGAN submit sebelum langkah di bawah selesai. Artefak tidak boleh
  dibuat/diedit manual (aturan fair-play, diskualifikasi).

## Yang masih wajib sebelum submit (butuh komputer, bukan HP)

1. Di komputer dengan Docker + uv: clone `google-research/ple` dan repo ini
   berdampingan.
2. Siapkan model proxy lokal (`kit/model_proxy/start.sh`, proyek GCP
   sendiri) atau proxy OpenAI-compatible lain yang melayani nama model
   `claude-opus-5-5` (+ Anthropic Messages bila perlu). Biaya model lokal
   ditanggung sendiri; coba subset dev dulu (`--tasks <id>`).
3. `uv run python -m kit check ../lox-ple-harness` sampai "ready to submit".
4. `uv run python eval/run.py ../lox-ple-harness` → menghasilkan
   `artifacts/` + skor dev lokal di `manifest.json`. Idealnya ulangi subset
   dengan model keluarga lain (mis. `gemini-4-argon`) untuk tabel
   cross-model di writeup, lalu kembalikan `model_api` ke Opus dan rerun
   artefak final dengan model yang dideklarasikan.
5. Isi 3 bagian `[TO FILL...]` di `WRITEUP.md` dengan angka asli, perbarui
   Figure 2 (score vs cost) & Figure 3 (failure breakdown) dari artefak.
6. `git add -A && git commit && git push`, catat SHA commit 40 karakter.

## Langkah submit dari HP (setelah langkah di atas beres)

1. Buka https://www.kaggle.com/competitions/physical-engineerings-last-exam
   di browser HP, login Kaggle, ketuk **Join Competition** / setujui rules
   (18+, satu writeup per tim).
2. Ketuk **Writeups → New Writeup** (atau Submit).
3. **Title:** salin blok judul di bawah.
4. **Media Gallery:** upload `figures/cover.png` sebagai cover, lalu
   `figures/fig1-architecture.png`, `fig2-score-vs-cost.png`,
   `fig3-dev-composition.png` (versi final setelah dev run).
5. **Project Links:** tambahkan URL repo GitHub; baris pertama isi SHA
   commit 40 karakter (blok di bawah, ganti `<SHA>`).
6. **Body:** salin blok writeup di bawah (sudah <2.000 kata; pastikan
   placeholder `[TO FILL...]` sudah diganti angka asli).
7. Periksa pratinjau, lalu **Submit** sebelum 6 Jan 2027 07:59 WITA.
   Draft tersimpan ≠ terkirim.

## Blok siap salin

### Judul writeup

```text
Hard constraints first, then optimize: a planner-worker-verifier harness for PLE
```

### Project link (ganti <SHA> dengan commit final)

```text
<SHA-40-karakter>
https://github.com/yasmeera/lox-ple-harness
```

### Isi writeup

Lihat blok besar di akhir README ini (sama persis dengan `WRITEUP.md`).

## Struktur repo

```text
submission.yaml   nama entri + model_api + perintah serve
serve.py          entry point server WebSocket
harness.py        protokol + klien model/MCP + loop planner/worker/verifier
WRITEUP.md        draft writeup Kaggle (<2.000 kata)
figures/          cover + 3 figure writeup
tests/mock_test.py uji protokol lokal tanpa Docker/API key
LICENSE           MIT
artifacts/        (belum ada — dihasilkan eval/run.py, jangan buat manual)
```

```markdown
# Hard constraints first, then optimize: a planner–worker–verifier harness for PLE

## Summary

Physical-Engineering's Last Exam (PLE) grades 85 long-horizon engineering
tasks (29 public dev, 56 hidden) across structural, civil, electrical and
mechanical engineering, six hours per task. Its scoring rule shaped our whole
design: for constraint-plus-objective tasks an item scores
`s = 0.4p + 0.6·G·O'`, where `G = 0` if any hard constraint fails. Breaking
one safety or feasibility constraint caps an item at 40% no matter how cheap
the design is. So our harness is organized around one sentence: **hard
constraints first, then optimize** — and around a second, equally expensive
failure mode: a correct deliverable at the wrong path scores zero.

Our entry, `lox-ple-harness`, pairs Claude Opus 5.5
(`google-cloud/claude-opus-5-5`, the strongest sponsored model in the PLE
paper's table) with a zero-dependency Python harness: a planner that builds a
numbered requirement ledger, a worker that ships a compliant baseline early
and then optimizes, and a fresh-context verifier that re-checks the
deliverables as a checking engineer before any fix or optimization round is
allowed to replace them.

## Architecture

The harness is pure Python standard library — no pip installs at build time,
so the `install` step cannot fail and the runtime bundle is a few tens of
kilobytes. It implements the competition WebSocket protocol directly
(RFC 6455 server, masked-frame parsing, fragmentation, ping/pong), streams
chat completions from the sponsored model endpoint with Claude prompt-cache
breakpoints on the system prompt and newest message, retries 429/5xx/network
errors with exponential backoff, and degrades the request shape (drop cache
marks, then lower `max_tokens`) instead of dying on a 400.

Tools given to the model are `bash`, `read_file`, `write_file`, and a full
Streamable-HTTP MCP client (`mcp_tools` with filterable catalogs, `mcp_call`
with session and protocol-version handling, JSON and SSE replies), because
several dev tasks keep their deliverables inside local app servers (mail,
docs, spreadsheets) rather than plain files.

Time is budgeted by fraction of `agent_timeout_sec`, never by turn count:
planner to 8%, worker to 50%, verifier, then fix rounds to 80% and 97%, with
a wrap-up injection that removes tools and forces a final summary before each
stage deadline. An optimization round only runs after a verifier PASS and
only when more than 45% of the clock remains; it must back up the passing
deliverables and re-verify every hard constraint before replacing them. On
`cancel`, in-flight model calls are abandoned and `done` is sent immediately
with the best summary plus a factual listing of files on disk.

## Engineering reasoning

The prompts encode how a licensed engineer works, not how a chatbot answers:
extract exact deliverable paths/formats first; build a requirement ledger
where every hard constraint has a numeric check; read the project files
(drawings, schedules, borehole logs, code excerpts) before calculating;
compute with scripts and printed intermediate values with units; state
assumptions, governing clauses, load combinations and margins; write a
compliant baseline early; then verify independently by re-parsing every
deliverable (zip listings, spreadsheet reads, IFC/DXF entity counts) and
recomputing governing numbers by a second method. The verifier runs in a
fresh conversation with only the instruction, plan and worker summary — it
never sees the worker's reasoning, so it cannot rubber-stamp it.

## Insight and failure analysis

[TO FILL AFTER THE OFFICIAL DEV RUN — replace this section with real numbers
from `artifacts/manifest.json`: mean dev score, per-domain breakdown, the
three worst tasks and why they failed (missing deliverable, hard-constraint
break, unit error, MCP misuse, timeout), and what the verifier caught that
the worker missed. Do not submit with this placeholder.]

What we can already say from the dev-set composition (Figure 3): 14 of 29
dev tasks are rubric-graded and 3 are checks-plus-judge, so traceable
reasoning in the deliverable and in `done.final_message` matters almost as
much as the numbers; 12 are pure automated checks, where exact paths and
hard-constraint margins decide everything. The hidden set is more mechanical
(41% vs 24% of dev), so we weighted the prompts toward thermal/fluids
verification habits (convergence, mesh and balance checks) rather than
over-fitting to dev domains.

## Cross-model generalizability

[TO FILL AFTER THE DEV RUN — rerun at least a dev subset with a second
sponsored model family (e.g. `google-cloud/gemini-4-argon`) by changing only
`model_api` in `submission.yaml`; the harness reads `MODEL_NAME`/endpoint
from the environment and needs no code change. Report the comparison table
here. The submitted artifacts must come from the declared model.]

## Efficiency and scaling

[TO FILL AFTER THE DEV RUN — plot dev score against tokens/time per task
from the run logs, mark where extra verifier/fix rounds stop paying, and
compare with the published reference point in Figure 2 (best published
configuration: 50.6% at $17.18/task). Our design bets that one fresh-context
verifier plus at most two fix rounds captures most of the gain, and that
prompt caching keeps the long multi-role conversations affordable.]

## Reproducibility

Clone the repository at the submitted commit, then from a checkout of
`google-research/ple`: `uv run python -m kit check <entry>`,
`uv run python eval/run.py <entry>`, `uv run python -m kit artifacts
<entry>`. The harness itself needs only Python 3.12; `tests/mock_test.py`
exercises the full protocol (roles, tools, MCP, cancel) against a mock
evaluator and mock model with no Docker and no API key: 6/6 checks pass.
No task answers are hard-coded, no grader or artifact files are read at
runtime, and no API keys are in the repository — the evaluator injects the
sponsored-model key.
```

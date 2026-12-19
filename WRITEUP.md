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

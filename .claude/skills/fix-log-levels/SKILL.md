---
name: fix-log-levels
description: Claim one tracing target from issue #16988 and adjust its event/span levels to match the style guide. Use when the user wants to fix logging levels, audit tracing calls under a specific target, or pick work from the master log-level issue.
allowed-tools: Read, Grep, Glob, Edit, Bash, AskUserQuestion, Skill
---

Pick one tracing `target` from
[issue #16988](https://github.com/near/nearcore/issues/16988), adjust every
event and span under it to the levels defined in the style guide
(`docs/practices/style.md`, section "Event and span levels"), and produce a
PR scoped **strictly** to level changes.

**User instructions:** $ARGUMENTS

The unit of work is one tracing target (e.g. `chain`, `sync`, `doomslug`).
A single invocation claims one target, audits its calls, and opens one PR.
Moving the target from "Targets WIP" to "Targets done" happens post-merge —
the skill does not do it; it prints a one-line reminder at the end.

## Hard rules

- **PR scope by default**: only level changes. Do not rename targets,
  edit messages, reorder/rename fields, restructure spans, add/remove
  events, convert `tracing::instrument` to manual spans or vice versa,
  or touch unrelated code. The issue explicitly asks for follow-up PRs
  for anything else. The one exception is **user-requested scope
  expansions** during interactive review (see Step 5.4) — apply those
  and list them as a separate PR-body bullet so reviewers see what
  landed beyond pure level changes.
- **Memory preferences** (loaded automatically): PR descriptions use flat
  bullets with no section headers; do not commit/push/branch/amend without
  the user asking. The `pr` skill handles branch + PR creation.
- **Rust-analyzer warnings** about unlinked files or proc-macro-not-built
  are IDE-side only; ignore them. Verification is `cargo check --workspace`.

## 1. Pick the target

Parse `$ARGUMENTS` first. If the first token looks like a tracing target
name (short lowercase identifier, no spaces), use it as the target and skip
to Step 2. Otherwise:

1. Fetch issue state:
   ```bash
   gh issue view 16988 --repo near/nearcore --json body -q .body
   ```
2. Parse the "Targets done" and "Targets WIP" sections. Each non-empty
   bullet matches ``* `<name>` [@<handle>]``. Collect the two sets of names.
3. Enumerate every tracing target string in the workspace. **Match both
   spellings** — event/span macros use `target: "..."` (colon), but
   `#[tracing::instrument]` uses `target = "..."` (equals). One regex,
   both forms:
   ```bash
   rg -oIN 'target\s*[:=]\s*"[^"]+"' --type rust \
     | sed -E 's/.*"([^"]+)".*/\1/' \
     | sort | uniq -c | sort -rn
   ```
   `rg` is available in this repo; `grep -rh` is the fallback. Missing the
   `=` form is an easy bug — it hid 11 `#[instrument]` call sites on the
   first `chain`-target run.
4. Exclude targets already in "Targets done" or "Targets WIP". Present the
   top ~10 remaining targets by occurrence count via `AskUserQuestion`,
   with the count in each option's description. User picks one (or passes
   "Other" to type a name).
5. Validate the chosen target has at least one call site; if zero, surface
   that to the user and stop.

## 2. Claim the target on the issue

Claiming is a shared action (visible on GitHub), so confirm before editing.

1. Get the user's GitHub handle:
   ```bash
   gh api user --jq .login
   ```
2. Re-fetch the issue body (step 1.1) so the edit applies to the current
   state, not a stale copy. Someone else may have just claimed a target.
3. Recheck that the chosen target is still absent from both lists. If it
   now appears in WIP (someone else claimed it) or Done (it was finished),
   surface this and stop.
4. Construct the new body: append ``* `<target>` @<handle>`` as the last
   bullet under "### Targets WIP". Preserve everything else byte-for-byte,
   including the placeholder `*` bullets under empty sections. Write the
   new body to a tempfile.
5. Show the user the single-line addition and ask for confirmation via
   `AskUserQuestion` (options: "Claim and continue" / "Skip — proceed to
   code without claiming"). The skip option is for cases where the user
   has already claimed the target manually or wants to iterate locally
   first.
6. On "Claim and continue":
   ```bash
   gh issue edit 16988 --repo near/nearcore --body-file <tmpfile>
   ```
   Check the exit status; if non-zero, surface the error and stop.

Do not add the user to the issue's assignees list — they're already an
assignee if they reached this skill, and adding assignees is noisy.

## 3. Enumerate every tracing call under the target

Find every event, span, and `#[tracing::instrument]` using the chosen
target. Same rationale as Step 1.3 — match both `target:` (macros) and
`target =` (instrument attrs):

```bash
rg -nI --type rust 'target\s*[:=]\s*"<target>"' | sort
```

Report the hit count to the user so they know the session length, but
**do not offer a batched or sampled alternative**. Every call site gets
its own present/propose/confirm/apply loop in Step 5, no exceptions —
batching is the single most common regression (misclassifying a call
because it looked like its neighbors). If a target is so large that the
session is impractical, the user can abort and resume later; the
granularity stays one-per-prompt.

Classify each hit by kind — levels are encoded differently in each form:

- **Event macros**: `tracing::trace!`, `tracing::debug!`, `tracing::info!`,
  `tracing::warn!`, `tracing::error!` (and bare-import aliases without the
  `tracing::` prefix — rare in this repo, per the style guide, but handle
  them if present).
- **Span macros**: `tracing::trace_span!`, `tracing::debug_span!`,
  `tracing::info_span!`, `tracing::warn_span!`, `tracing::error_span!`.
- **Generic `event!` / `span!`**: level is a positional arg like
  `Level::DEBUG` or `tracing::Level::DEBUG`.
- **`#[tracing::instrument(...)]`**: level is the `level = "debug"` named
  argument (string literal, lower-case). Missing `level =` means default `INFO`,
  but the style guide requires it be explicit — flag such cases but only
  fix level if clearly wrong; leaving `level =` absent is out of scope for
  this skill (that's a separate hygiene PR).

For each call, record: file:line, kind, current level, span-or-event flag,
the target's semantic area (what action does it log?).

Also look for calls that use the target but spell the level unusually
(e.g. `event!(target: "<t>", Level::DEBUG, ...)`); the pattern above
catches the target line, but the macro and level may be on adjacent lines.
Read a few lines of context around each hit.

## 4. Style-guide levels (reference)

Read `docs/practices/style.md`, section "Event and span levels" (currently
around L638). Reproduced here so Step 5 can reason from it directly:

- **TRACE** — method execution, fine-grained debug output, routine
  steady-state operations, housekeeping, keeping up with chain head.
  Not expected to be enabled globally.
- **DEBUG** — significant protocol events: producing a block or chunk,
  validating a state witness, receiving an invalid or irrelevant state
  witness, rejecting a block as invalid. Not validator-facing.
- **INFO** — significant state changes useful to validators. Examples:
  node started state sync, node fell out of sync. Default for validator
  nodes.
- **WARN** — only conditions actionable by the validator (deprecated
  config keys, suboptimal OS network settings, GC falling behind block
  production). The message should suggest how to address it.
- **ERROR** — something unexpected happened but not severe enough to
  panic. Expected to be reported upstream for investigation.

Common misalignments to keep in mind while classifying:

- `INFO` on steady-state per-block or per-chunk work → should be `TRACE`
  (or `DEBUG` if it's a significant action like producing a block).
- `DEBUG` on method entry / "received X" / "processing Y" → should be
  `TRACE`.
- `WARN` on expected transient conditions with no validator action →
  should be `DEBUG` (or `TRACE` if truly routine).
- `ERROR` on expected validation failures (invalid block, invalid
  witness) → should be `DEBUG`. Reserve `ERROR` for unexpected failures.
- `INFO` span wrapping a per-block routine → downgrade to `TRACE`.

For spans specifically: the span level sets the floor for all events
emitted inside it (lower-level events in a higher-level span still fire,
but the span itself is only recorded at its own level). Prefer `DEBUG` or
`TRACE` for spans unless the span bounds a user-visible state change.

## 5. Walk every call site interactively

Process the Step-3 list **one call site at a time**, in file+line order.
Do not pre-apply edits or batch them. One call = one `AskUserQuestion`.

**Never** ask about multiple call sites in a single prompt, even if they
look like obvious copy-pastes of each other, live in the same function,
or share the same current→proposed transition. Never ask "apply the same
level to all remaining calls in this file" or "accept this group". Each
call gets its own present-propose-confirm-apply round. The user's
"walk them all" choice in the pacing question is implicit — the skill
has no faster mode.

Loop:

### 5.1 Present the call in context

For the current call site, show the user:

- Location: `file:line`.
- **The call itself, quoted verbatim as a fenced code block** — macro
  name, `target:`, every field, the message string. Multi-line macros
  stay multi-line. **Do not** paraphrase, summarize, or substitute the
  surrounding Read snippet for this: the user needs to see exactly what
  text is being logged in order to confirm the level, and prose
  summaries have repeatedly caused "which line are we even talking
  about?" confusion.
- 3–5 lines of surrounding context above and below (read with `Read`),
  so the user can see which function, loop, or error branch it sits in.
  This is in addition to, not instead of, the verbatim quote.
- A one-line summary of the enclosing function or span (e.g. "inside
  `Chain::process_block_header`, after header validity check fails").
- Current level.

### 5.2 Propose a classification

Judge the call against Step 4. Write out, in one short paragraph:

- What the event/span represents in protocol terms (routine step vs.
  significant action vs. validator-facing state change vs. actionable
  warning vs. unexpected failure).
- Which style-guide bullet it maps to, named explicitly.
- Proposed level, or "keep as-is" if the current level already matches.

Keep this to 2–4 sentences. The point is that the user can verify the
reasoning in one read, not re-derive it.

### 5.3 Ask the user to confirm or override

Use `AskUserQuestion` with the proposal as the default-first option.
Offer the plausible alternatives as the other options; do not list levels
that would clearly be wrong. Shape examples:

- Proposal is `DEBUG → TRACE`:
  options = ["Apply TRACE (proposed)", "Keep DEBUG", "Change to INFO"].
- Proposal is "keep as-is":
  options = ["Keep <current> (proposed)", "Change to TRACE",
  "Change to DEBUG"].
- If the user picks "Other", accept a free-form level name (one of
  TRACE/DEBUG/INFO/WARN/ERROR) or the string "skip".

Also accept the user typing extra context in their answer — e.g. "this is
actually only hit on cold-start, keep INFO". Incorporate it: if the new
context changes the right answer, re-propose rather than blindly applying.

### 5.4 Apply the chosen level immediately

Once the user has chosen, apply the mechanical edit **right away** —
before moving to the next call site — using `Edit`:

- Event macros: rename the macro.
  `tracing::debug!(target: "<t>", ...)` → `tracing::trace!(target: "<t>", ...)`.
  Preserve everything after the macro name byte-for-byte: target, fields,
  message, formatting.
- Span macros: rename the macro.
  `tracing::debug_span!(target: "<t>", "name")` → `tracing::trace_span!(target: "<t>", "name")`.
- `event!` / `span!` with explicit `Level::X`: swap the variant.
  `Level::DEBUG` → `Level::TRACE`.
- `#[tracing::instrument(..., level = "debug", ...)]`: swap the string.
  `level = "debug"` → `level = "trace"`.

Do not, as part of this edit:
- rename the target;
- adjust the message string;
- reorder/rename fields;
- add or remove fields;
- change `skip_all` / `skip` / `fields = ...` on instrument attrs;
- convert between `debug_span!().entered()` and
  `#[tracing::instrument]`;
- remove a `_span` binding;
- fix unrelated style-guide nits (lowercase messages, trailing periods,
  the `tracing::` qualifier) — those are separate follow-up PRs per the
  issue's step 3.

If a call site needs a non-mechanical edit (e.g. the level change would
leave a now-pointless event), note it to surface in the PR body as a
follow-up and leave it alone — do not expand the PR's scope.

**User-requested scope expansions are different.** If the user's answer
asks for a non-level edit alongside the level change (e.g. "combine
these two logs", "move `block_hash` into the instrument fields",
"convert this span to `#[instrument]`"), apply it — their explicit
instruction overrides the default scope guard. Keep a running list of
such expansions and surface them as a final bullet in the PR body so
reviewers see what landed on top of the pure level changes. If the
expansion crosses into something large (new helper function, signature
change, cross-crate ripple), stop and confirm before continuing.

If the user picked "keep as-is" or "skip", make no edit and move on.

Record the decision (location, old level, new level or "kept") in an
in-memory list so Step 7 can summarize it in the PR body.

### 5.5 Advance

Move to the next call site in the list and repeat 5.1–5.4. **Do not
batch** across multiple call sites, even if the next one looks obviously
similar, lives in the same `match` arm, or just moved DEBUG→TRACE five
times in a row. The whole point of the interactive review is that the
user sees and signs off on each change individually; batching defeats
it, and the model's judgment on "they're all the same" is exactly the
case where context gets missed. One call per prompt, always.

If the previous call-site's edit shifted line numbers (insertion,
deletion, or a line-count change from a multi-line replacement), the
pre-collected `file:line` list for this file is stale. Re-grep the file
before presenting the next call in it to avoid reading the wrong lines:

```bash
rg -n --type rust 'target\s*[:=]\s*"<target>"' <file>
```

If every call site has been processed and nothing was changed, surface
that and stop — don't open an empty PR.

## 6. Verify

- `cargo check --workspace` — must pass. Level macro swaps rarely break
  compilation, but macro-name typos and `Level::` variant typos do.
- `cargo fmt` is unnecessary — level swaps do not change line length or
  layout beyond identifier substitution. If a change did somehow alter
  formatting, let `cargo fmt` run; don't reformat unrelated regions.
- Do **not** run clippy here — unrelated warnings from a dirty workspace
  are noise and not actionable for this PR.

If `cargo check` fails:
- Most common cause: misspelled macro (e.g. `tracing::trac!` instead of
  `tracing::trace!`) or stale reference to a removed `_span` binding.
  Fix and re-check.
- If a failure looks unrelated to this PR's edits, surface it and stop —
  do not attempt to repair upstream breakage.

## 7. Open the PR via the `pr` skill

Stage the edits (`git add -- <files>`) and invoke the `pr` skill with:

- `type: chore`
- `project: <crate area>` (e.g. `chain`, `sync` — leave to `pr` skill's
  auto-detection unless the target maps cleanly to a project)
- `title: adjust log levels for \`<target>\` target`
- Extra context for the body:
  - one flat bullet per current→proposed transition group, naming the
    style-guide level that justifies it
  - a final bullet: `Part of #16988.`

Memory note: PR descriptions in this repo use flat bullets, no section
headers.

## 8. After the PR is open

Print a single reminder line to the user:

> After the PR merges, edit issue #16988 to move `<target>` from
> "Targets WIP" to "Targets done".

Do not try to do this automatically — the PR hasn't merged yet, and the
timing is the user's call. The skill ends here.

## Notes

- One target per invocation. If the user names several targets, pick one
  and surface the rest for future runs.
- If the chosen target appears in only a couple of call sites, this PR is
  small and that's fine — the issue tracks targets, not line counts.
- If a target is actually several conceptually distinct groups of calls
  (e.g. `target: "chain"` covers both block-processing and header-sync),
  still ship one PR per target. The follow-up work on finer grouping
  belongs to a different issue.
- If the style-guide section has moved or been rewritten since this skill
  was written, trust the current contents of `docs/practices/style.md`,
  not the reproduction in Step 4.
- **tracing-attributes v0.1.31 `#[instrument]` bug**: when writing a new
  instrument attribute that uses `parent = <expr>`, the `parent =` named
  argument must appear **before** `target = "..."` in the argument list.
  Otherwise the compiler emits a misleading `expected only a single
  'parent' argument` error. Root cause: the 0.1.31 parser's `parent`
  branch checks `args.target.is_some()` instead of
  `args.parent.is_some()` (see `attr.rs:103-106` in the crate source).
  This ordering constraint only applies to `parent`; other named
  arguments are order-insensitive.
- `parent_span: &tracing::Span` arguments usually need `parent =
  parent_span.clone()` in the instrument attribute, since the `parent`
  named argument wants an owned Span-ish expression; a bare `&`
  reference doesn't always compile. Clone is cheap.
- When converting a `let _span = debug_span!(...).entered()` at the top
  of a function into `#[tracing::instrument]`, prefer fully-qualifying
  the attribute (`#[tracing::instrument(...)]`) rather than relying on
  a `use tracing::instrument` import — some files in this repo have
  neither import nor convention, and the fully-qualified form always
  works.

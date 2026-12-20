# AI Coding Agent Instructions

## Scope and shared work

PipelineWise is a Python 3.12 Singer ELT framework. Give senior engineers
precise operational guidance, edge cases and rationale. Explicit user
instructions win. Scoped guides supplement these repo-wide rules:

- `pipelinewise/AGENTS.md`: orchestration, FastSync, backend and data-diff.
- `singer-connectors/AGENTS.md`: vendored taps and targets.
- `tests/AGENTS.md`: test boundaries and evidence.
- `tests/end_to_end/AGENTS.md`: databases, E2E, CI and `dev-project/`.
- `docs/AGENTS.md`: documentation.

Edit `AGENTS.md`. Preserve uncommitted work and adjacent `CLAUDE.md` symlinks.
While other sessions work here, never switch branches, reset files or fixtures,
rebuild environments or restart shared services. Coordinate or isolate
disruptive work. Read-only reviews skip implementation gates. If told to
run nothing, only read files and search text.

## Model selection and delegation

- Default to GPT-6.1 Sol (`gpt-6.1-sol`) for subagents and most work:
  implementation, codebase exploration, routine debugging, refactoring, tests,
  documentation and ordinary code review.
- Delegate focused tasks to GPT-6 Astra (`gpt-6-astra`) for:
  - Architecture decisions with competing constraints or cross-component impact.
  - Difficult failures unexplained after substantive investigation, or evidence
    supporting conflicting explanations.
  - Changes needing careful reasoning about concurrency, transactions,
    replication, recovery, security boundaries or possible data loss.
  - Research reconciling conflicting sources or substantial uncertainty for
    consequential recommendations.
- Task length or file count alone never justifies Astra. Bound the task.
  Briefly state the hard question, evidence, constraints and prior attempts.
  Request concrete conclusions, supporting references and remaining uncertainty.
  Use Sol to implement, integrate and validate the changes.
- You may delegate when useful. Explicit user choices win. Select models
  explicitly where supported. If a requested model is unavailable, say so;
  never claim you used it.
- Delegate other bounded tasks with context, file ownership and acceptance
  criteria. Coordinate shared edits. Keep small tasks with one agent.
  Keep reviewer and implementer separate. For independent judgment, give
  reviewers fresh context (`fork_turns: "none"` where available), requirements,
  the proposal or diff and relevant references, not the author's transcript.

## Architecture and environment

- For consequential architecture or behavior changes, keep a short design
  record beside the relevant code or docs: intended behavior, decisions,
  rationale, source references, affected components and failure-case acceptance
  tests. Link durable records from scoped guides. Small fixes need none.
- Singer JSON: `tap | [transform-field] | [mbuffer] | target`. YAML generates
  config, state and catalogs. `pipelinewise/cli/__init__.py` dispatches to
  `PipelineWise`. Use `fast_sync` and `import_config`. Keep deprecated aliases
  `sync_tables` and `import` out of new docs, tests and comments.
- FastSync optimizes full/filtered bulk loads. It is not a replication method.
  Singer handles INCREMENTAL, LOG_BASED and non-FastSync FULL_TABLE streams.
- Normalize timestamps and windows to UTC using source timezones, never the
  host or container timezone.
- Prefer dev-project Docker for production compatibility. Use the host to
  manage Docker or run checks the container cannot. Report fallback gaps.
  `pipelinewise` mounts the repo at `/opt/pipelinewise`; environments under
  `dev-project/.virtualenvs/` are on `PIPELINEWISE_HOME`'s PATH.
- `make pipelinewise` installs the editable root and test extras. Connector
  runtimes use `.virtualenvs/<name>/`; connector Makefiles may use `venv/`.
  Never mix host/container, root, connector-runtime or connector-test
  interpreters. Never use the repo's `.venv/`.

## Validation

For implementation changes, run these root gates verbatim and in order in the
ready container. On the host, activate `.virtualenvs/pipelinewise/` first:

```bash
ruff check .
pytest --cov=pipelinewise --cov-fail-under=77 -v tests/units
```

Ruff (root `pyproject.toml`) covers source, data-diff, root E2E and CI unit tests
for tap-mysql, tap-postgres, tap-yugabyte, target-postgres and target-snowflake.
It excludes connector tests outside GitHub CI (integration, legacy and spikes).
Apply this scope to changed Python. Never bypass it with exclusions or broad
ignores. Never run bare `pytest tests/`: it collects credentialed E2E. Collect
nested data-diff/backend units from `tests/units` with `-k` to avoid import errors.

After implementation, schema, example-config or connector-config changes:

```bash
pipelinewise validate --dir dev-project/pipelinewise-config
```

Compose loads `dev-project/.env`. On the host, source it; never overwrite it:

```bash
set -a
. dev-project/.env
set +a
.virtualenvs/pipelinewise/bin/pipelinewise validate --dir dev-project/pipelinewise-config
```

Follow scoped connector and docs checks. Prefer PR CI for E2E and follow
`tests/end_to_end/AGENTS.md`. Run local E2E only on explicit request.
Keep review checks bounded, non-disruptive and in scope. For guidance-only
edits, check text, links, symlinks and diffs without running the project.
Rerun passed checks only for changed inputs, new failures or unresolved concerns.

## Style and diagnostics

- Python: 120 columns, complexity 15, four spaces, Google docstrings, single
  quotes, `snake_case` names/JSON keys and `PascalCase` classes. Declare imports
  in the owning `setup.py`; do not rely on transitive installs.
- When truthiness masks valid `0`, `False`, empty strings or empty collections,
  check presence by key membership and nulls with `is None`.
- Prefer simple control flow, named intermediates and early returns when clearer.
  Extract helpers by responsibility, not just for brevity or complexity gates.
- State mutation and I/O (input changes, file writes, database access) in
  function contracts. Prefer pure validation, conversion and planning helpers.
- Type new interfaces precisely with Python 3.12 syntax (`dict[str, str]`,
  `X | None`). Use structured types for substantial shared payloads. Avoid
  unrelated annotation rewrites.
- Catch expected exceptions near the source. Keep useful, sanitized context.
  Reserve broad catches for deliberate orchestration boundaries. Use context
  managers or `finally` for explicit resource cleanup.
- Use only the repo's Ruff tooling; add no other linter or formatter. Keep the
  error, warning, quote, line-length, complexity and `PLE` gates. Preview rules
  need explicit selection. `E301`–`E306` cover spacing. Enabling `PLC`, `PLR` or
  `PLW` wholesale on legacy code requires scoped cleanup and a regression plan.
- Limit new ignores to the narrowest line/function and rule. Never add
  connector/directory exemptions, broaden unrelated suppressions, reformat
  unrelated files or run `pre-commit run --all-files`.
- Prefer brief comments explaining why. Allow detail for subtle correctness
  invariants. Keep long procedures in linked docs. Omit code restatements,
  edit narratives, arguments and walkthroughs.
- Use shared helpers to log source hostnames consistently at INFO once per
  run/session, never per row, array or hstore value. Reuse shared redaction.
  Never log usernames, passwords, keys, tokens or raw source values, even in
  exceptions. Metadata and aggregates can aid diagnosis.
- Log column versioning at INFO in one format across Singer and native/Iceberg
  PartialSync. Uppercase and quote Snowflake FastSync identifiers.
- Never commit secrets, `.tfvars`, private keys or populated environment files.

## Reviews

Keep reviews read-only unless asked for fixes. First summarize current behavior
and the proposed change. Flag unclear assumptions before critique.
Verify the revision and base; recheck before reusing findings. Number findings
by descending severity, each with a concrete trigger, impact and code reference.
Distinguish introduced defects, inherited limitations and operational risks. Separate
unverified concerns and validation gaps from confirmed defects. Missing tests
alone do not justify Medium severity. Say if there are no findings.

## Git, releases and completion

- Branch from `master`. Keep scope narrow. Sign every commit (`git commit -S`).
  Never create or push unsigned commits.
- Omit internal Jira names/keys (e.g. `AP-...`) from commit messages, PR titles
  and bodies regardless of branch name, except bot-required links in `Context`.
  Add no AI/model `Co-authored-by` or "Generated with" attribution.
- Open new pull requests as drafts (`gh pr create --draft`).
- Follow [.github/PULL_REQUEST_TEMPLATE.md](.github/PULL_REQUEST_TEMPLATE.md) and
  [Wise's description rules](https://github.com/transferwise/wise-github-bot/wiki/good-description).
  Under the exact level-two heading `## Context`, always explain the problem
  and operational consequence in more than 70 characters, even if a link
  satisfies the bot. Keep Changes, Type of change, Compatibility and operations,
  Validation, and Checklist. Check only verified items; explain anything inapplicable.
- Before publishing, check PR labels and `.github/tw-rules.yaml`.
  In Context, `change:impactful` requires a non-empty Jira ticket or
  Confluence link.
  `alwaysRequiresJiraTicket: true` requires a Jira ticket, not just Confluence.
  Use `https://transferwise.atlassian.net/browse/...` or `/wiki/...` URLs.
  Tickets count only if the bot can fetch their descriptions. Recheck the
  rendered description after PR creation or updates.
- Docs/CHANGELOG: plain language, one idea per short sentence, behaviour,
  defaults or operator action first. Use compact, verb-led CHANGELOG bullets
  with one user-visible topic each and no blank lines between them. Combine
  related minor doc changes. Give upgrade/recovery instructions a separate
  bullet. Link detailed rules. Preserve exact limits, boundaries and recovery
  requirements when shortening.
- Before opening a PR or pushing, reconcile the CHANGELOG entry with the full
  branch diff. Stop on omissions, misstatements or claims of absent behaviour.
  Date the release today (never `TBD` or earlier) and link its entry in the PR.
- Stay below `1.0.0`: patches for compatible fixes, the next `0.x` minor for
  features or intentional compatibility changes. Align `setup.py` with the top
  CHANGELOG release and document material operator impact.
- Complete applicable authorised lint, unit, config, connector, docs and CI
  checks. Update user-facing docs and release-visible connector CHANGELOG entries.
  Report actual pass/skip/fail counts by group and unavailable checks. Skips
  and partial matrices are not passes. Require a clean scoped `git diff --check`.
  Inspect `git status` to distinguish your changes from pre-existing work.

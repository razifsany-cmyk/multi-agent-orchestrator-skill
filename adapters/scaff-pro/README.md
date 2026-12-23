# Scaff Pro adaptation overlay

This branch (`scaff-pro-adaptation`) contains the Scaff Pro-specific adaptation of
`hyw007726/multi-agent-orchestrator-skill` (MIT), developed in the fork
`razifsany-cmyk/multi-agent-orchestrator-skill`.

The overlay is intended to be applied inside the `Scaff-Pro-Agent-Optimization`
package:

- `skills/orchestrator/SKILL.md` — hierarchical orchestration skill. The
  planner supports four task levels; OpenCode subagent nesting is capped at two.
- `tools/orchestrate.mjs` — deterministic DAG planner/validator (dedup, file
  ownership conflicts, cycles, depth, waves, route-aware batches). It depends on
  the matching Scaff Pro package, including its route policy, canonical job
  identity, write reservation coordinator, model client, and receipt validator.
- `skills/orchestrator/NOTICE.md` and `LICENSE.upstream` — attribution and MIT
  license.

Changes from upstream:

- no autonomous permission-bypass CLI launchers or worktree mutation of
  read-only reference repositories;
- bounded recursive planning from `--instruction`; the caller supplies file
  ownership and launches admitted workers. Managed claims reserve canonical
  write paths across runs and can pair with the matching harness job;
- FREE-only model routes, with two provider-wide XemaruX slots and no
  FreeLLMAPI cap imposed by provider policy; one writer per file;
- fail-closed file conflict, duplicate task, depth, and frozen-path rejection.

The upstream runtime remains available on `main`; this branch only adds the
adapted overlay.

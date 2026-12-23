# Scaff Pro adaptation overlay

This branch (`scaff-pro-adaptation`) contains the Scaff Pro-specific adaptation of
`hyw007726/multi-agent-orchestrator-skill` (MIT), developed in the fork
`razifsany-cmyk/multi-agent-orchestrator-skill`.

The overlay is intended to be applied inside the `Scaff-Pro-Agent-Optimization`
package:

- `skills/orchestrator/SKILL.md` — hierarchical orchestration skill
  (orchestrator -> lead -> worker -> sub-worker, default depth 3).
- `tools/orchestrate.mjs` — deterministic DAG planner/validator (dedup, file
  ownership conflicts, cycles, depth, waves, route-aware batches). It depends on
  the package's `tools/lib/common.mjs`.
- `skills/orchestrator/NOTICE.md` and `LICENSE.upstream` — attribution and MIT
  license.

Changes from upstream:

- no autonomous permission-bypass CLI launchers or worktree mutation of
  read-only reference repositories;
- FREE-only model routes, one writer per file, lock/dedup/anti-loop integration
  with the wrapper package's deterministic harness;
- fail-closed file conflict, duplicate task, depth, and frozen-path rejection.

The upstream runtime remains available on `main`; this branch only adds the
adapted overlay.

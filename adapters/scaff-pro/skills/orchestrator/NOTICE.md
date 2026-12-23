# Attribution — Orchestrator Skill Adaptation

This skill is adapted from:

- Repository: `https://github.com/hyw007726/multi-agent-orchestrator-skill`
- Fork: `https://github.com/razifsany-cmyk/multi-agent-orchestrator-skill`
- Upstream license: MIT (see `LICENSE.upstream`)
- Copyright: Copyright (c) 2026 hyw007726

Adaptation for Scaff Pro 3D Agent Optimization:
- replaced autonomous permission-bypass CLI/worktree launch with the package's deterministic `tools/orchestrate.mjs` planner and `tools/harness.mjs` job/lock/dedup/anti-loop primitives;
- added Scaff Pro hard boundaries: read-only reference repos, no active-config writes, FREE-only routes, one writer per file, depth limit, and engineering-basis / no-false-PASS rules;
- retained the upstream concepts of topology selection, non-overlapping file ownership, phased foundation-first work, durable coordination state, validation, and final caller-owned integration review.

The upstream repository was forked on GitHub to `razifsany-cmyk/multi-agent-orchestrator-skill`; this package contains the adapted Scaff Pro skill, not a copy of the upstream runtime.

## Provenance record (adoption provenance — A12)

### Pinned revisions
- Upstream: `hyw007726/multi-agent-orchestrator-skill` @ commit `9ba99f3faa28197946bde378eab713666191a386`
  (`refactor(install-codex.sh): streamline installation process and improve messaging`)
- Prior adaptation baseline on fork branch `scaff-pro-adaptation`: `https://github.com/razifsany-cmyk/multi-agent-orchestrator-skill` @ commit `b0bd889926f24f0de6ddfa48de3b222867ada891`
  (`Keep orchestrator dry-run strictly write-free`)

### Imported / adapted files (local Scaff Pro package)
- `skills/orchestrator/SKILL.md` — skill definition; topology selection, constraints, planner protocol
- `skills/orchestrator/NOTICE.md` — this attribution file
- `skills/orchestrator/LICENSE.upstream` — MIT license text (Copyright (c) 2026 hyw007726)
- `skills/orchestrator/references/tasks.example.json` — example task-file schema
- `tools/orchestrate.mjs` — deterministic hierarchical planner (adapted from the fork's `adapters/scaff-pro/tools/orchestrate.mjs`)

### Concepts adopted (from upstream / fork)
- Topology selection (`direct`, `single_worker`, `parallel`, `hierarchical`)
- Non-overlapping file ownership with dependency-ordered serialization
- Phased foundation-first work (foundation files edited before fan-out)
- Durable coordination state (plan.json, runs, locks, receipts on disk)
- DAG validation: duplicate IDs, dependency cycles, depth caps, lead/worker/reviewer rules
- Deterministic dedup keys and route-aware parallel batches

### License
- MIT (see `LICENSE.upstream`); Copyright (c) 2026 hyw007726

### Local SHA-256 hashes
These hashes describe the local adaptation, separately from the pinned upstream and fork revisions. `NOTICE.md` is excluded because it contains this table.

| File | SHA-256 | Size | Encoding |
| --- | --- | --- | --- |
| `skills/orchestrator/SKILL.md` | `17a02a805f4a61dce5888cfdf7f7af60eec537d99fa7509c7d1b700a72681c28` | 9504 | UTF-8 no BOM |
| `skills/orchestrator/LICENSE.upstream` | `8193526cc545d1ef35e5a8048ab9293a7c8b9e6fc9e4173bcc08745a41b31eaf` | 1066 | UTF-8 no BOM |
| `skills/orchestrator/references/tasks.example.json` | `00894225955c1d8e4080fe3f0c11ebd38b0c70a2e8c0ed877453204499ff14ab` | 1312 | UTF-8 no BOM |
| `tools/orchestrate.mjs` | `c550417c4642ecbd02dd1fe7e696d71c93a3e3fcc15510d26dbd292bfe19c7d2` | 45583 | UTF-8 no BOM |

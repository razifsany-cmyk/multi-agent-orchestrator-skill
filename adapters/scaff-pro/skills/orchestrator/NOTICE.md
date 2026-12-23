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

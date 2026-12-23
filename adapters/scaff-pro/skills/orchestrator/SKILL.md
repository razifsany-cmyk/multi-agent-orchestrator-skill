---
name: scaff-orchestrator
description: Scaff Pro hierarchical multi-agent orchestration for parallel, collision-free, deduplicated, convergent work. Load when coordinating multiple subagents or sub-subagents, splitting a large task into parallel workstreams, or preventing overlapping writes, duplicate jobs, and runaway delegation.
---

# Scaff Pro Hierarchical Multi-Agent Orchestrator

Use this skill when the main orchestrator must run **subagents that can lead further subagents** (default depth 3: orchestrator → lead → worker → sub-worker) without file collisions, duplicate work, or unbounded recursion.

Adapted from the MIT-licensed `hyw007726/multi-agent-orchestrator-skill` fork. See `NOTICE.md`. Unlike the upstream autonomous CLI launcher, this Scaff Pro adaptation:

- never uses permission-bypass CLI flags;
- never modifies the read-only reference repos or active OpenCode config;
- uses only the three allowlisted FREE routes (no paid fallback);
- delegates through OpenCode's `subagent` tool or the existing deterministic `tools/` harness.

## 1. Decide topology first

| Topology | Use when |
| --- | --- |
| `direct` | Small, sequential, or tightly coupled edit. Do not orchestrate; do it in the main session. |
| `single_worker` | One substantial task that benefits from one delegated worker. |
| `parallel` | Independent tasks with disjoint write files and separate verification. |
| `hierarchical` | Large task needing leads that further split work into sub-workers (max depth 3 unless the user explicitly approves more). |

Skip orchestration when tasks share the same files and cannot be ordered. **Shared foundation files are edited first by the parent (or one foundation task) before fan-out.**

## 2. Hard constraints (fail closed)

- **Reference read-only:** `D:/AI-Workspace/Scaff-Pro-Master-Isolated` and `D:/AI-Workspace/Master-QA` are never modified. Work in an isolated copy/workspace; use `node tools/harness.mjs isolate --job <id> --files <ref-relative,...>` when reading reference files.
- **No active-config writes:** never edit `~/.config/opencode/opencode.json`, frozen evidence (`evidence/`), or `release/`.
- **FREE only:** use only `xemarux/deepseek-v4.1-flash-free`, `xemarux/nemotron-3.5-super-free`, `freellmapi/nemotron-3.5-super-vl`. Stop on free-route failure; never escalate to paid.
- **One writer per file:** every task owns explicit `files`; overlapping paths require an explicit dependency ordering. Acquire `harness.mjs lock acquire <file> --owner <taskId> --pid $PID` before editing and release with the returned token.
- **Concurrency:** respect `maxParallel` (default 2) and `profiles/routing.json` `concurrencyCap` (max 2 per model). For benchmark runs use 1 in-flight request per route to avoid HTTP 429. Check RAM `>= 3 GB` via `harness.mjs status`.
- **No invented engineering:** never invent limits, loads, qualifications, or PASS. Missing basis stays `INCOMPLETE` / `HOLD` / `NOT VERIFIED`.
- **Anti-loop:** stop after 2 identical failed attempts (or the configured budget), change method, or escalate to a human/free route. Never repeat the same job.
- **Durable state:** all plans, logs, receipts, and job records stay on disk; return only compact receipts to the main context.

## 3. Plan and validate (deterministic, zero inference)

Write a task file (see `references/tasks.example.json`), then run:

```powershell
node tools/orchestrate.mjs plan --run <runId> --tasks <tasks.json>
```

The planner validates and fails closed on:

- duplicate task IDs or duplicate dedup keys (`title + class + AC + files`);
- unknown parents/dependencies, dependency cycles, or parent cycles;
- hierarchy deeper than `--maxDepth` (default 3);
- non-`lead` parents, leads that write files, or leads without children;
- reviewers that write files;
- unsafe/frozen file paths;
- overlapping write files between tasks that are not ordered by a dependency (`FILE_CONFLICT`).

It writes `harness/runs/orchestrator/<runId>/plan.json` with:
- `tasks[]` (id, parent, children, role, class, route, AC, skill, files, effective dependencies, depth, wave, status);
- `waves[]` and route-aware `batches[]` (respects `maxParallel` and per-route concurrency cap);
- `summary` and deterministic `dedupKey` per task.

Useful commands:

```powershell
node tools/orchestrate.mjs next   --run <runId>   # ready / blocked / active tasks
node tools/orchestrate.mjs status --run <runId>   # counts + readiness
node tools/orchestrate.mjs update --run <runId> --task <id> --status running --job <jobId>
node tools/orchestrate.mjs update --run <runId> --task <id> --status done --verdict PASS --receipt harness/receipts/<file>.json
```

## 4. Execute wave by wave

For each ready task in the current batch:

1. **Deduplicate before spawning:**
   ```powershell
   node tools/harness.mjs job submit --task "<title>" --class <class> --ac <ac1,ac2> --files <file1,file2>
   ```
   If `dedup: true`, reuse the existing job ID instead of spawning another worker.
2. **Retrieve context before inference:**
   ```powershell
   node tools/context-pack.mjs --id <packId> --module <module> --skill <skill> --ac <ac1>
   ```
   Load exactly one relevant domain skill; include only the bounded context pack and the task's `files`, `ac`, `verify`, and done criteria.
3. **Lock owned files:** acquire each owned file with `harness.mjs lock acquire`. Never edit outside the task's `files`.
4. **Spawn a subagent** with the compact prompt below. Mark the task `running` with the returned `jobId`.
5. **For a lead task:** the lead may spawn its own children (if the subagent tool is permitted) using the same protocol and depth limit; otherwise it returns a child-task proposal and the parent spawns them. A lead never edits files itself.
6. **Sub-worker depth:** at `depth == maxDepth` a worker must not spawn further subagents; it returns a receipt or a `BLOCKED`/`INCOMPLETE` summary with what remains.

### Compact subagent prompt template

```text
Run: <runId> | Task: <taskId> | Parent: <parentId or none> | Depth: <n>/<maxDepth>
Role: <lead|worker|reviewer|integrator>
Allowed write files (only these): <files or "none">
Read-only: reference repos, evidence/, release/, active config, other tasks' files.
AC: <ac ids> | Skill to load: <skill or none> | Class/route: <class> / <route>
Objective: <title>
Context pack: <harness/context/... path>
Done means: implement/verify, run <verify>, emit compact receipt via tools/receipt.mjs.
Rules: no paid fallback; no invented limits/PASS; one writer per file; acquire locks; if blocked or needing deeper subagents, return a structured proposal instead of expanding scope.
Return: compact receipt JSON + changed files + test/oracle result; detailed logs stay on disk.
```

## 5. Converge, review, integrate

- Each worker returns a **compact receipt** (`tools/receipt.mjs`), not raw logs. Validate with `receipt.mjs validate`; `ite-guard` must pass before any scoped `PASS`.
- Reviewer/verifier tasks read the actual diff, tests, and AC; they never edit files.
- On failure: increment the anti-loop counter (`harness.mjs loop check`), change method or stop after 2 identical attempts. Never duplicate a job.
- Integration is owned by the parent/lead, one task at a time: re-run affected tests/oracle, confirm AC trace with `ac-trace`, check no unauthorized writes, then mark `done` with verdict and receipt path.
- Final handoff to the main context: plan status summary + compact receipts + unresolved blockers. Keep full logs under `harness/`.

## 6. Stop conditions

Stop immediately and report `BLOCKED`/`INCOMPLETE` when:

- a task needs more than `maxDepth` levels, or a child needs scope/files not in the plan;
- a file conflict or duplicate task cannot be resolved by ordering/merging;
- a free route fails, RAM `< 3 GB`, or a paid route would be required;
- two identical attempts stagnate, or verification fails without a new hypothesis;
- a write would touch reference repos, frozen evidence, or active config.

## Attribution

Adapted from `hyw007726/multi-agent-orchestrator-skill` (MIT), forked to `razifsany-cmyk/multi-agent-orchestrator-skill` and reworked for Scaff Pro's deterministic harness, free-only routing, and read-only reference boundaries. See `NOTICE.md` and `LICENSE.upstream`.

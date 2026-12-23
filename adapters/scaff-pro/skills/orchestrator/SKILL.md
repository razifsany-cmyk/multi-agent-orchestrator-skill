---
name: scaff-orchestrator
description: Scaff Pro hierarchical multi-agent orchestration for parallel, collision-free, deduplicated, convergent work. Load when coordinating multiple subagents or sub-subagents, splitting a large task into parallel workstreams, or preventing overlapping writes, duplicate jobs, and runaway delegation.
---

# Scaff Pro Hierarchical Multi-Agent Orchestrator

Use this skill to plan and coordinate hierarchical work without file collisions or duplicate jobs. The deterministic planner supports `maxDepth` up to 4 (default 4, root task counted as 1). OpenCode's runtime harness caps subagent nesting at depth 2: L3/L4 subagents cannot spawn (`Subagent depth limit reached (2)`). A deeper plan can describe work without establishing that the runtime can delegate it at that depth.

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
| `hierarchical` | Large task needing leads that split work into smaller tasks. Keep runtime dispatch within the OpenCode nesting limit. |

Skip orchestration when tasks share the same files and cannot be ordered. Assign shared foundation files to one writer before fan-out; lead tasks are read-only.

## 2. Hard constraints (fail closed)

- **Reference read-only:** `D:/AI-Workspace/Scaff-Pro-Master-Isolated` and `D:/AI-Workspace/Master-QA` are never modified. Work in an isolated copy/workspace; use `node tools/harness.mjs isolate --job <id> --files <ref-relative,...>` when reading reference files.
- **No active-config writes:** never edit `~/.config/opencode/opencode.json`, frozen evidence (`evidence/`), or `release/`.
- **FREE only:** use only `xemarux/deepseek-v4.1-flash-free`, `xemarux/nemotron-3.5-super-free`, `freellmapi/nemotron-3.5-super-vl`. Stop on free-route failure; never escalate to paid.
- **One writer per file:** every task owns explicit `files`; overlapping paths require an explicit dependency ordering. For direct/manual editing outside orchestration, acquire `harness.mjs lock acquire <file> --owner <taskId> --pid $PID` before editing and release with the returned token. Under managed admission, do NOT use manual locks on the task's paths (see "Admit the task" above); admission reserves them.
- **Concurrency:** `maxParallel` defaults to 4 per plan. The only confirmed provider cap is 2 for XemaruX, shared across both XemaruX routes. There is no global provider cap or FreeLLMAPI provider cap in policy. The benchmark runner uses 1 in-flight request per route.
- **No invented engineering:** never invent limits, loads, qualifications, or PASS. Missing basis stays `INCOMPLETE` / `HOLD` / `NOT VERIFIED`.
- **Anti-loop:** stop after 2 identical failed attempts (or the configured budget), change method, or escalate to a human/free route. Never repeat the same job.
- **Durable state:** all plans, logs, receipts, and job records stay on disk; return only compact receipts to the main context.

## 3. Plan and validate (deterministic, zero inference)

Use deterministic natural-language decomposition or an explicit task file (see `references/tasks.example.json`):

```powershell
node tools/orchestrate.mjs plan --run <runId> --instruction "Review geometry; check DXF; run tests" --dryRun
node tools/orchestrate.mjs plan --run <runId> --tasks <tasks.json>
```

The planner validates and fails closed on:

- duplicate task IDs or duplicate canonical job identities (`DUPLICATE_TASK`), even when task IDs differ; the identity uses normalized task scope and verification fields as well as title, class, AC and files;
- unknown parents/dependencies, dependency cycles, or parent cycles;
- hierarchy deeper than `--maxDepth` or task count above `--maxTasks` (default 24);
- non-`lead` parents, leads that write files, or leads without children;
- reviewers that write files;
- unsafe/frozen file paths;
- overlapping write files between tasks that are not ordered by a dependency (`FILE_CONFLICT`).

`--dryRun` produces the plan summary and waves without writing. Local decomposition uses clauses and nested lists; it does not infer semantic dependencies or assign write files. Review the generated plan and provide explicit dependencies and file ownership before dispatching edits. The caller launches workers and reviews convergence. A persisted plan is written to `harness/runs/orchestrator/<runId>/plan.json` with:
- `tasks[]` (id, parent, children, role, class, route, AC, skill, files, effective dependencies, depth, wave, status);
- `waves[]` and provider-aware `batches[]` (respect `maxParallel` and the shared XemaruX cap);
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
   Load one relevant domain skill through the pack. Provide only `contextText` and task metadata not already present there; retrieve omitted symbols if needed before editing.
3. **Admit the task** before dispatch (`claim --job <jobId>` or `update --status running --job <jobId>`). Admission reserves its write paths; do not acquire manual locks on the same paths.
4. **Start the matching harness job** with `harness.mjs job update <jobId> --status running --run <runId> --task <taskId>` to share the claim's reservation. The write scopes must match; dispatch only after both commands succeed.
5. **For a lead task:** delegate only when the tool is permitted and both planner and runtime depth limits allow it. Otherwise return a child-task proposal to the coordinator for scheduling within the runtime limit. A lead never edits files itself.
6. **At the runtime limit:** return a receipt or a `BLOCKED`/`INCOMPLETE` summary with what remains.

### Compact subagent prompt template

```text
Run: <runId> | Task: <taskId> | Parent: <parentId or none> | Depth: <n>/<maxDepth>
Role: <lead|worker|reviewer|integrator>
Allowed write files (only these): <files or "none">
Read-only: reference repos, evidence/, release/, active config, other tasks' files.
AC: <ac ids> | Skill to load: <skill or none> | Class/route: <class> / <route>
Objective: <title>
Context pack: <harness/context/... path>
Done means: implement/verify, run <verify>, save the full receipt on disk.
Rules: no paid fallback; no invented limits/PASS; stay within admitted write paths; if blocked or needing deeper subagents, return a structured proposal instead of expanding scope.
Return: output from `receipt.mjs validate --file <receipt.json> --summary`; keep diffs and logs on disk.
```

## 5. Converge, review, integrate

- Each worker returns a validated handoff from `receipt.mjs validate --file <receipt.json> --summary`; `ite-guard` must pass before any scoped `PASS`.
- Reviewer/verifier tasks read the actual diff, tests, and AC; they never edit files.
- On failure: increment the anti-loop counter (`harness.mjs loop check`), change method or stop after 2 identical attempts. Never duplicate a job.
- Integration is owned by the caller, one task at a time: re-run affected tests/oracle, confirm AC trace with `ac-trace`, and check write scope. A lead can finish planning with `--status done` and no verdict. Planning completion cannot satisfy a dependency on a verified result. A result needs `--status done --verdict PASS --receipt <path>`; a failed verification uses `--status failed --verdict FAIL`.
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

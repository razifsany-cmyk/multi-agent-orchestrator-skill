#!/usr/bin/env node
// WBS 09/13 — Deterministic hierarchical multi-agent orchestration planner.
// Zero inference. Validates task DAGs, depth, dedup keys, file ownership, and route-aware
// parallel batches; stores durable state under harness/runs/orchestrator/<runId>/plan.json.
// Never writes outside this workspace and never calls a model.
import { existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import {
  WORKSPACE, HARNESS_DIR, readJson, nowIso, sha256, parseArgs, ensureDir, safeId,
  assertSafeRelativePath, resolveAuthorizedRead, resolveAuthorizedWrite,
  acquireLock, releaseLock, atomicWrite, rel,
} from './lib/common.mjs';

const args = parseArgs();
const cmd = args._[0] || '';
const ROUTING = readJson(join(WORKSPACE, 'profiles', 'routing.json')) || {};
const ORCH_DIR = join(HARNESS_DIR, 'runs', 'orchestrator');
const AC_RE = /^\d{2}\.\d{2}\.\d{2}\.\d{2}\.\d{3}$/;
const TASK_ID_RE = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$/;
const ROLES = new Set(['lead', 'worker', 'reviewer', 'integrator']);
const STATUSES = new Set(['pending', 'running', 'done', 'failed', 'blocked', 'cancelled']);
const VERDICTS = new Set(['PASS', 'FAIL', 'BLOCKED', 'INCOMPLETE', 'HOLD']);
const FROZEN_PREFIXES = ['evidence/', 'release/', 'integration/opencode/backups/'];

function fail(code, detail, exit = 2) {
  console.error(JSON.stringify({ ok: false, code, detail }, null, 2));
  process.exit(exit);
}
function invalid(code, detail) {
  const e = new Error(detail);
  e.code = code;
  throw e;
}
function runIdArg() {
  const id = args.run || args.runId;
  if (!id || typeof id !== 'string') fail('RUN_ID_REQUIRED', '--run <runId> is required');
  try { safeId(id, 'runId'); } catch (e) { fail('UNSAFE_RUN_ID', e.message); }
  return id;
}
function runPaths(runId) {
  ensureDir(ORCH_DIR);
  const dir = resolveAuthorizedWrite(ORCH_DIR, runId, { label: 'orchestrator-run', allowAbsolute: false });
  return {
    dir,
    planFile: join(dir, 'plan.json'),
    lock: join(dir, '.plan.lock'),
  };
}
function loadPlan(runId) {
  const p = runPaths(runId);
  let file;
  try { file = resolveAuthorizedRead(p.dir, 'plan.json', { label: 'orchestrator-plan', allowAbsolute: false, mustExist: true }); }
  catch (e) { fail('PLAN_NOT_FOUND', e.message); }
  const plan = readJson(file);
  if (!plan || plan.schema !== 'scaff-pro-orchestration-plan/v1' || plan.runId !== runId) {
    fail('PLAN_INVALID', 'plan.json schema/runId mismatch');
  }
  return { ...p, plan };
}
function readTasks(fileArg) {
  if (!fileArg || fileArg === true) fail('TASKS_FILE_REQUIRED', '--tasks <json-file> is required');
  let abs;
  try { abs = resolveAuthorizedRead(WORKSPACE, String(fileArg), { label: 'tasks-input', allowAbsolute: true, mustExist: true }); }
  catch (e) { fail('TASKS_FILE_INVALID', e.message); }
  let parsed;
  try { parsed = JSON.parse(readFileSync(abs, 'utf8').replace(/^\uFEFF/, '')); }
  catch (e) { fail('TASKS_JSON_INVALID', String(e.message || e)); }
  const tasks = Array.isArray(parsed) ? parsed : parsed && Array.isArray(parsed.tasks) ? parsed.tasks : null;
  if (!tasks) fail('TASKS_ARRAY_REQUIRED', 'tasks file must be an array or { tasks: [...] }');
  return { parsed, tasks };
}
function normalizeTask(raw, i) {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) invalid('INVALID_TASK', `task[${i}] must be an object`);
  const id = String(raw.id ?? '');
  if (!TASK_ID_RE.test(id)) invalid('INVALID_TASK_ID', id || `task[${i}]`);
  try { safeId(id, 'task'); } catch (e) { invalid('INVALID_TASK_ID', e.message); }
  const title = String(raw.title ?? raw.task ?? '').trim();
  if (!title || title.length > 300) invalid('INVALID_TASK_TITLE', id);
  const role = raw.role === undefined ? 'worker' : String(raw.role);
  if (!ROLES.has(role)) invalid('INVALID_ROLE', `${id}:${role}`);
  const cls = raw.class === undefined ? 'code-fix' : String(raw.class);
  const routeEntry = (ROUTING.classes || []).find((c) => c.class === cls);
  if (!routeEntry) invalid('UNKNOWN_CLASS', `${id}:${cls}`);
  if (raw.ac !== undefined && !Array.isArray(raw.ac)) invalid('INVALID_AC_LIST', id);
  const ac = [...new Set((raw.ac || []).map((x) => String(x).trim()).filter(Boolean))].sort();
  for (const a of ac) if (!AC_RE.test(a)) invalid('INVALID_AC_ID', `${id}:${a}`);
  if (raw.files !== undefined && !Array.isArray(raw.files)) invalid('INVALID_FILES_LIST', id);
  const files = [];
  for (const f of raw.files || []) {
    let p;
    try { p = assertSafeRelativePath(String(f), `task-files:${id}`); }
    catch (e) { invalid('UNSAFE_TASK_FILE', e.message); }
    if (FROZEN_PREFIXES.some((pre) => p === pre.slice(0, -1) || p.startsWith(pre))) {
      invalid('FROZEN_FILE_NOT_WRITABLE', `${id}:${p}`);
    }
    files.push(p);
  }
  files.sort();
  if (new Set(files).size !== files.length) invalid('DUPLICATE_TASK_FILE', id);
  if (raw.dependsOn !== undefined && !Array.isArray(raw.dependsOn)) invalid('INVALID_DEPENDS_ON', id);
  const dependsOn = [...new Set((raw.dependsOn || []).map((x) => String(x)))].sort();
  for (const d of dependsOn) {
    if (d === id) invalid('SELF_DEPENDENCY', id);
    if (!TASK_ID_RE.test(d)) invalid('INVALID_DEPENDENCY_ID', `${id}:${d}`);
  }
  const parent = raw.parent === undefined || raw.parent === null ? null : String(raw.parent);
  if (parent === id) invalid('SELF_PARENT', id);
  if (parent !== null && !TASK_ID_RE.test(parent)) invalid('INVALID_PARENT_ID', `${id}:${parent}`);
  let skill = raw.skill === undefined || raw.skill === null ? null : String(raw.skill);
  if (skill !== null) {
    if (!/^[A-Za-z0-9][A-Za-z0-9_-]*$/.test(skill)) invalid('INVALID_SKILL_ID', `${id}:${skill}`);
    if (!existsSync(join(WORKSPACE, 'skills', skill, 'SKILL.md'))) invalid('UNKNOWN_SKILL', `${id}:${skill}`);
  }
  const verify = raw.verify === undefined || raw.verify === null ? null : String(raw.verify);
  if (verify !== null && verify.length > 1000) invalid('INVALID_VERIFY', id);
  const prompt = raw.prompt === undefined || raw.prompt === null ? '' : String(raw.prompt);
  if (prompt.length > 4000) invalid('INVALID_PROMPT', id);
  const owner = raw.owner === undefined || raw.owner === null ? id : String(raw.owner);
  if (!owner || owner.length > 80) invalid('INVALID_OWNER', id);
  if (raw.reads !== undefined && !Array.isArray(raw.reads)) invalid('INVALID_READS', id);
  const reads = (raw.reads || []).map(String).filter(Boolean).slice(0, 50);
  const dedupKey = sha256(JSON.stringify({
    title: title.replace(/\s+/g, ' ').toLowerCase(), class: cls, ac, files,
  }));
  return {
    id, title, role, class: cls, route: routeEntry.primary, fallback: routeEntry.fallback,
    skills: routeEntry.skills, ac, files, reads, dependsOn, parent, skill, verify, prompt, owner,
    dedupKey, status: 'pending', verdict: null, jobId: null, receipt: null, note: null, updatedAt: null,
  };
}
function buildPlan(input, tasksRaw, { runId, maxDepth, maxParallel }) {
  if (!Number.isInteger(maxDepth) || maxDepth < 1 || maxDepth > 4) invalid('INVALID_MAX_DEPTH', String(maxDepth));
  if (!Number.isInteger(maxParallel) || maxParallel < 1 || maxParallel > 8) invalid('INVALID_MAX_PARALLEL', String(maxParallel));
  if (!tasksRaw.length) invalid('EMPTY_TASK_LIST', 'at least one task is required');
  if (tasksRaw.length > 100) invalid('TOO_MANY_TASKS', String(tasksRaw.length));
  const tasks = tasksRaw.map((raw, i) => normalizeTask(raw, i));
  const byId = new Map();
  for (const t of tasks) {
    if (byId.has(t.id)) invalid('DUPLICATE_TASK_ID', t.id);
    byId.set(t.id, t);
  }
  // Dedup keys must be unique across the whole run; merge duplicates instead of launching twice.
  const seenKeys = new Map();
  for (const t of tasks) {
    const prev = seenKeys.get(t.dedupKey);
    if (prev) invalid('DUPLICATE_TASK', `${t.id} duplicates ${prev} (${t.dedupKey.slice(0, 12)})`);
    seenKeys.set(t.dedupKey, t.id);
  }
  // Parent links + depth.
  const children = new Map(tasks.map((t) => [t.id, []]));
  for (const t of tasks) {
    if (t.parent !== null) {
      if (!byId.has(t.parent)) invalid('UNKNOWN_PARENT', `${t.id}->${t.parent}`);
      children.get(t.parent).push(t.id);
    }
  }
  const depthMemo = new Map();
  const depthStack = new Set();
  function depthOf(t) {
    if (depthMemo.has(t.id)) return depthMemo.get(t.id);
    if (depthStack.has(t.id)) invalid('PARENT_CYCLE', t.id);
    depthStack.add(t.id);
    let d = 1;
    if (t.parent !== null) d = depthOf(byId.get(t.parent)) + 1;
    depthStack.delete(t.id);
    if (d > maxDepth) invalid('MAX_DEPTH_EXCEEDED', `${t.id} depth ${d} > ${maxDepth}`);
    depthMemo.set(t.id, d);
    return d;
  }
  for (const t of tasks) {
    t.depth = depthOf(t);
    t.children = children.get(t.id).slice().sort();
    if (t.children.length) {
      if (t.role !== 'lead') invalid('PARENT_ROLE_MUST_BE_LEAD', `${t.id}:${t.role}`);
      if (t.files.length) invalid('LEAD_FILES_FORBIDDEN', t.id);
    } else if (t.role === 'lead') {
      invalid('LEAD_WITHOUT_CHILDREN', t.id);
    }
    if (t.role === 'reviewer' && t.files.length) invalid('REVIEWER_MUST_BE_READ_ONLY', t.id);
  }
  // Effective dependencies include the parent lead (hierarchy order) plus explicit dependsOn.
  for (const t of tasks) {
    for (const d of t.dependsOn) if (!byId.has(d)) invalid('UNKNOWN_DEPENDENCY', `${t.id}->${d}`);
    const eff = new Set(t.dependsOn);
    if (t.parent !== null) eff.add(t.parent);
    t.effectiveDependsOn = [...eff].sort();
  }
  // Dependency cycle detection + reachability.
  const state = new Map();
  function visit(t) {
    if (state.get(t.id) === 2) return;
    if (state.get(t.id) === 1) invalid('DEPENDENCY_CYCLE', t.id);
    state.set(t.id, 1);
    for (const d of t.effectiveDependsOn) visit(byId.get(d));
    state.set(t.id, 2);
  }
  for (const t of tasks) visit(t);
  const reachMemo = new Map();
  function dependsOn(a, b, seen = new Set()) {
    if (a === b) return true;
    const key = a + '>' + b;
    if (reachMemo.has(key)) return reachMemo.get(key);
    if (seen.has(a)) return false;
    seen.add(a);
    const t = byId.get(a);
    let hit = false;
    for (const d of t.effectiveDependsOn) if (dependsOn(d, b, seen)) { hit = true; break; }
    reachMemo.set(key, hit);
    return hit;
  }
  // File ownership: overlapping paths are only allowed when dependency ordering serializes them.
  const overlaps = (a, b) => a === b || a.startsWith(b + '/') || b.startsWith(a + '/');
  const ordered = (a, b) => dependsOn(a.id, b.id) || dependsOn(b.id, a.id);
  for (let i = 0; i < tasks.length; i++) {
    for (let j = i + 1; j < tasks.length; j++) {
      const a = tasks[i], b = tasks[j];
      if (!a.files.length || !b.files.length) continue;
      const shared = [];
      for (const fa of a.files) for (const fb of b.files) {
        if (overlaps(fa.toLowerCase(), fb.toLowerCase())) shared.push(fa === fb ? fa : `${fa}~${fb}`);
      }
      if (shared.length && !ordered(a, b)) {
        invalid('FILE_CONFLICT', `${a.id} and ${b.id} share ${[...new Set(shared)].join(', ')} without dependency ordering`);
      }
    }
  }
  // Dependency waves (longest path); parent leads always precede children.
  const waveMemo = new Map();
  function waveOf(t) {
    if (waveMemo.has(t.id)) return waveMemo.get(t.id);
    let w = 1;
    for (const d of t.effectiveDependsOn) w = Math.max(w, waveOf(byId.get(d)) + 1);
    waveMemo.set(t.id, w);
    return w;
  }
  for (const t of tasks) t.wave = waveOf(t);
  const concurrencyCap = Number(ROUTING?.defaults?.concurrencyCap) > 0 ? Number(ROUTING.defaults.concurrencyCap) : 2;
  const waveNumbers = [...new Set(tasks.map((t) => t.wave))].sort((a, b) => a - b);
  const waves = waveNumbers.map((wave) => {
    const list = tasks.filter((t) => t.wave === wave).sort((a, b) => a.id.localeCompare(b.id));
    const batches = [];
    for (const t of list) {
      let placed = false;
      for (const batch of batches) {
        if (batch.tasks.length >= maxParallel) continue;
        const sameRoute = batch.tasks.filter((x) => x.route === t.route).length;
        if (sameRoute >= concurrencyCap) continue;
        batch.tasks.push(t);
        placed = true;
        break;
      }
      if (!placed) batches.push({ tasks: [t] });
    }
    return {
      wave,
      batches: batches.map((b, idx) => ({
        batch: idx + 1,
        tasks: b.tasks.map((t) => ({
          id: t.id, role: t.role, route: t.route, files: t.files, parent: t.parent, depth: t.depth,
        })),
        routes: [...new Set(b.tasks.map((t) => t.route))],
      })),
    };
  });
  return {
    schema: 'scaff-pro-orchestration-plan/v1',
    runId,
    objective: String(input?.objective || '').slice(0, 500),
    createdAt: nowIso(),
    maxDepth,
    maxParallel,
    concurrencyCap,
    routingAllowlist: ROUTING.allowlist || [],
    tasks,
    waves,
    summary: {
      tasks: tasks.length,
      roots: tasks.filter((t) => t.parent === null).length,
      leads: tasks.filter((t) => t.role === 'lead').length,
      leaves: tasks.filter((t) => !t.children.length).length,
      maxDepthActual: Math.max(...tasks.map((t) => t.depth)),
      waves: waves.length,
    },
  };
}
function statusView(plan) {
  const counts = { pending: 0, running: 0, done: 0, failed: 0, blocked: 0, cancelled: 0 };
  for (const t of plan.tasks) counts[t.status] = (counts[t.status] || 0) + 1;
  const byId = new Map(plan.tasks.map((t) => [t.id, t]));
  const ready = [], blocked = [];
  for (const t of plan.tasks) {
    if (t.status !== 'pending') continue;
    const blockers = [];
    if (t.parent !== null) {
      const p = byId.get(t.parent);
      if (!p || !['running', 'done'].includes(p.status)) blockers.push(`PARENT_NOT_STARTED:${t.parent}`);
    }
    for (const d of t.effectiveDependsOn) {
      if (d === t.parent) continue; // parent readiness is handled above (running or done)
      const dep = byId.get(d);
      if (!dep || dep.status !== 'done') blockers.push(`DEPENDENCY_NOT_DONE:${d}`);
    }
    if (blockers.length) blocked.push({ id: t.id, wave: t.wave, blockers });
    else ready.push({ id: t.id, role: t.role, route: t.route, wave: t.wave, files: t.files });
  }
  ready.sort((a, b) => a.wave - b.wave || a.id.localeCompare(b.id));
  const active = plan.tasks.filter((t) => t.status === 'running').map((t) => ({ id: t.id, role: t.role, route: t.route, jobId: t.jobId }));
  return { counts, ready, blocked, active };
}

try {
  if (cmd === 'plan') {
    const runId = runIdArg();
    const { parsed, tasks } = readTasks(args.tasks);
    const maxDepth = args.maxDepth !== undefined ? Number(args.maxDepth) : Number(parsed?.maxDepth ?? 3);
    const maxParallel = args.maxParallel !== undefined ? Number(args.maxParallel) : Number(parsed?.maxParallel ?? 2);
    const plan = buildPlan(parsed, tasks, { runId, maxDepth, maxParallel });
    const paths = runPaths(runId);
    if (existsSync(paths.planFile) && !args.force) fail('RUN_EXISTS', `plan already exists: ${rel(paths.planFile)} (use --force to replace)`);
    ensureDir(paths.dir);
    if (args.dryRun) {
      console.log(JSON.stringify({ ok: true, dryRun: true, runId, summary: plan.summary, waves: plan.waves, next: statusView(plan).ready }, null, 2));
    } else {
      atomicWrite(paths.planFile, JSON.stringify(plan, null, 2) + '\n');
      const view = statusView(plan);
      console.log(JSON.stringify({
        ok: true, runId, planPath: rel(paths.planFile), summary: plan.summary,
        waves: plan.waves, next: view.ready,
      }, null, 2));
    }
  } else if (cmd === 'status') {
    const runId = runIdArg();
    const { plan, planFile } = loadPlan(runId);
    const view = statusView(plan);
    console.log(JSON.stringify({
      ok: true, runId, planPath: rel(planFile), summary: plan.summary, counts: view.counts,
      active: view.active, ready: view.ready, blocked: view.blocked,
    }, null, 2));
  } else if (cmd === 'next') {
    const runId = runIdArg();
    const { plan } = loadPlan(runId);
    const view = statusView(plan);
    console.log(JSON.stringify({
      ok: true, runId, maxParallel: plan.maxParallel, concurrencyCap: plan.concurrencyCap,
      active: view.active, ready: view.ready, blocked: view.blocked,
    }, null, 2));
  } else if (cmd === 'update') {
    const runId = runIdArg();
    const taskId = args.task || args._[1];
    if (!taskId || !TASK_ID_RE.test(String(taskId))) fail('TASK_ID_REQUIRED', '--task <taskId> is required');
    if (!args.status || !STATUSES.has(String(args.status))) fail('INVALID_STATUS', String(args.status || ''));
    if (args.verdict !== undefined && !VERDICTS.has(String(args.verdict))) fail('INVALID_VERDICT', String(args.verdict));
    const paths = loadPlan(runId);
    const plan = paths.plan;
    const target = plan.tasks.find((t) => t.id === String(taskId));
    if (!target) fail('TASK_NOT_FOUND', String(taskId));
    let receipt = null;
    if (args.receipt !== undefined) {
      try { receipt = assertSafeRelativePath(String(args.receipt), 'receipt'); }
      catch (e) { fail('UNSAFE_RECEIPT_PATH', e.message); }
      if (FROZEN_PREFIXES.some((pre) => receipt === pre.slice(0, -1) || receipt.startsWith(pre))) fail('UNSAFE_RECEIPT_PATH', receipt);
      if (!receipt.startsWith('harness/receipts/')) fail('UNSAFE_RECEIPT_PATH', 'receipt must be under harness/receipts/');
    }
    let jobId = null;
    if (args.job !== undefined || args.jobId !== undefined) {
      jobId = String(args.job ?? args.jobId);
      try { safeId(jobId, 'jobId'); } catch (e) { fail('UNSAFE_JOB_ID', e.message); }
    }
    ensureDir(paths.dir);
    const lock = acquireLock(paths.lock, { owner: `orchestrate:${process.pid}`, pid: process.pid }, 60000);
    if (!lock.ok) fail('PLAN_LOCKED', lock.reason || 'lock busy');
    try {
      const fresh = readJson(paths.planFile);
      if (!fresh || fresh.schema !== 'scaff-pro-orchestration-plan/v1' || fresh.runId !== runId) fail('PLAN_INVALID', 'plan.json invalid');
      const t = fresh.tasks.find((x) => x.id === String(taskId));
      if (!t) fail('TASK_NOT_FOUND', String(taskId));
      t.status = String(args.status);
      if (args.verdict !== undefined) t.verdict = String(args.verdict);
      if (jobId !== null) t.jobId = jobId;
      if (receipt !== null) t.receipt = receipt;
      if (args.note !== undefined) t.note = String(args.note).slice(0, 500);
      t.updatedAt = nowIso();
      atomicWrite(paths.planFile, JSON.stringify(fresh, null, 2) + '\n');
      console.log(JSON.stringify({ ok: true, runId, task: { id: t.id, status: t.status, verdict: t.verdict, jobId: t.jobId, receipt: t.receipt, updatedAt: t.updatedAt } }, null, 2));
    } finally {
      releaseLock(paths.lock, { owner: lock.owner, token: lock.token });
    }
  } else {
    console.log(JSON.stringify({
      usage: 'node tools/orchestrate.mjs <command>',
      commands: [
        'plan --run <runId> --tasks <tasks.json> [--maxDepth 3] [--maxParallel 2] [--force] [--dryRun]',
        'status --run <runId>',
        'next --run <runId>',
        'update --run <runId> --task <id> --status <pending|running|done|failed|blocked|cancelled> [--verdict <v>] [--job <jobId>] [--receipt <path>] [--note <text>]',
      ],
      schema: 'scaff-pro-orchestration-plan/v1',
      defaultMaxDepth: 3,
      defaultMaxParallel: 2,
    }, null, 2));
  }
} catch (e) {
  if (e && e.code) fail(e.code, String(e.message || e));
  fail('ORCHESTRATE_FAILED', String(e && e.message || e));
}

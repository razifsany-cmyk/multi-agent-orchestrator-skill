#!/usr/bin/env node
// WBS 09/13 — Deterministic hierarchical multi-agent orchestration planner and coordinator.
// Zero inference by default. Validates recursive task DAGs, depth, canonical dedup identity,
// file ownership, route-aware parallel batches (XemaruX-only confirmed cap; no global cap),
// atomic admission under lock, validated state transitions, receipt binding, and restart-safe
// durable state under harness/runs/orchestrator/<runId>/plan.json.
// Optional --plannerRoute uses only an allowlisted FREE route for proposals; coordinator owns
// validation, expansion and admission. The caller dispatches admitted tasks.
import { existsSync, readFileSync, statSync } from 'node:fs';
import { join } from 'node:path';
import {
  WORKSPACE, HARNESS_DIR, readJson, nowIso, sha256, parseArgs, ensureDir, safeId, sleepSync,
  assertSafeRelativePath, resolveAuthorizedRead, resolveAuthorizedWrite,
  acquireLock, releaseLock, atomicWrite, canonicalPathIdentity, ramOk, rel,
} from './lib/common.mjs';
import { canonicalJobIdentity } from './lib/job-identity.mjs';
import {
  reservationState, sameJob, sameWritePaths, withWriteReservations, writeConflict, writePaths,
} from './lib/write-reservation.mjs';
import { concurrencyLimitFor, providerForRoute, routeHasCapacity, routePolicySummary, validatePolicyProfiles } from './lib/route-policy.mjs';
import { validateReceipt } from './receipt.mjs';
import { chat, isAllowlisted } from './lib/model-client.mjs';

const args = parseArgs();
const cmd = args._[0] || '';
const ROUTING = readJson(join(WORKSPACE, 'profiles', 'routing.json')) || {};
const AC_RE = /^\d{2}\.\d{2}\.\d{2}\.\d{2}\.\d{3}$/;
const TASK_ID_RE = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$/;
const ROLES = new Set(['lead', 'worker', 'reviewer', 'integrator']);
const STATUSES = new Set(['pending', 'running', 'done', 'failed', 'blocked', 'cancelled']);
const VERDICTS = new Set(['PASS', 'FAIL', 'BLOCKED', 'INCOMPLETE', 'HOLD']);
const TERMINAL_VERDICTS = {
  done: ['PASS'], failed: ['FAIL', 'INCOMPLETE'], blocked: ['BLOCKED', 'HOLD'], cancelled: ['INCOMPLETE'],
};
const FROZEN_PREFIXES = ['evidence/', 'release/', 'integration/opencode/backups/'];
const PLAN_SCHEMA = 'scaff-pro-orchestration-plan/v2';
const DEFAULT_MAX_DEPTH = 4;
const DEFAULT_MAX_PARALLEL = 4;
const DEFAULT_MAX_TASKS = 24;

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
  const dir = resolveAuthorizedWrite(HARNESS_DIR, `runs/orchestrator/${runId}`, { label: 'orchestrator-run', allowAbsolute: false });
  return { dir, planFile: join(dir, 'plan.json'), lock: join(dir, '.plan.lock') };
}
function loadPlan(runId) {
  const p = runPaths(runId);
  let file;
  try { file = resolveAuthorizedRead(p.dir, 'plan.json', { label: 'orchestrator-plan', allowAbsolute: false, mustExist: true }); }
  catch (e) { fail('PLAN_NOT_FOUND', e.message); }
  const plan = readJson(file);
  if (!plan || plan.schema !== PLAN_SCHEMA || plan.runId !== runId) fail('PLAN_INVALID', 'plan.json schema/runId mismatch');
  return { ...p, plan };
}
function withPlanLock(paths, fn, waitMs = 10000) {
  ensureDir(paths.dir);
  const owner = `orchestrate:${process.pid}`;
  const t0 = Date.now();
  while (Date.now() - t0 < waitMs) {
    const lock = acquireLock(paths.lock, { owner, pid: process.pid }, 60000);
    if (lock.ok) {
      try { return fn(); }
      finally { releaseLock(paths.lock, { owner: lock.owner, token: lock.token }); }
    }
    sleepSync(50);
  }
  fail('PLAN_LOCKED', 'plan lock busy');
}
function readTasksFile(fileArg) {
  if (!fileArg || fileArg === true) fail('TASKS_FILE_REQUIRED', '--tasks <json-file> is required (or --instruction <text>)');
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

// Validate an externally supplied task object without assigning an ID/status/identity.
// Used by validated expansion (recursive instruction / FREE planner proposals).
function validateExternalTask(raw, i) {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) invalid('INVALID_TASK', `task[${i}] must be an object`);
  const id = String(raw.id ?? '');
  if (!TASK_ID_RE.test(id) || (() => { try { safeId(id, 'task'); return false; } catch { return true; } })()) invalid('INVALID_TASK_ID', id || `task[${i}]`);
  const title = String(raw.title ?? raw.task ?? '').trim();
  if (!title || title.length > 300) invalid('INVALID_TASK_TITLE', id);
  const role = raw.role === undefined ? 'worker' : String(raw.role);
  if (!ROLES.has(role)) invalid('INVALID_ROLE', `${id}:${role}`);
  const cls = raw.class === undefined ? 'code-fix' : String(raw.cls ?? raw.class);
  const routeEntry = (ROUTING.classes || []).find((c) => c.class === cls);
  if (!routeEntry) invalid('UNKNOWN_CLASS', `${id}:${cls}`);
  if (!isAllowlisted(routeEntry.primary)) invalid('NON_ALLOWLISTED_ROUTE', `${id}:${routeEntry.primary}`);
  if (raw.ac !== undefined && !Array.isArray(raw.ac)) invalid('INVALID_AC_LIST', id);
  const ac = [...new Set((raw.ac || []).map((x) => String(x).trim()).filter(Boolean))].sort();
  for (const a of ac) if (!AC_RE.test(a)) invalid('INVALID_AC_ID', `${id}:${a}`);
  const files = normFileList(raw.files, 'files', id);
  const reads = normFileList(raw.reads, 'reads', id).slice(0, 50);
  if (raw.dependsOn !== undefined && !Array.isArray(raw.dependsOn)) invalid('INVALID_DEPENDS_ON', id);
  const dependsOn = [...new Set((raw.dependsOn || []).map(String))].sort();
  for (const d of dependsOn) {
    if (d === id) invalid('SELF_DEPENDENCY', id);
    if (!TASK_ID_RE.test(d)) invalid('INVALID_DEPENDENCY_ID', `${id}:${d}`);
  }
  const parent = raw.parent === undefined || raw.parent === null ? null : String(raw.parent);
  if (parent === id || (parent !== null && !TASK_ID_RE.test(parent))) invalid('INVALID_PARENT_ID', `${id}:${parent}`);
  const skill = raw.skill === undefined || raw.skill === null ? null : String(raw.skill);
  if (skill !== null) {
    if (!/^[A-Za-z0-9][A-Za-z0-9_-]*$/.test(skill) || !existsSync(join(WORKSPACE, 'skills', skill, 'SKILL.md'))) invalid('UNKNOWN_SKILL', `${id}:${skill}`);
  }
  const prompt = String(raw.prompt ?? '').slice(0, 4000);
  return { ...raw, id, title, role, class: cls, ac, files, reads, dependsOn, parent, skill, prompt };
}

// Coordinator-owned validated recursive expansion. Sub-part proposals are never admitted
// directly: each is re-validated, ID-collision-checked, cycle-checked and budget-capped here.
function expandValidatedTasks(baseTasks, expansions, { maxTasks }) {
  if (!Array.isArray(expansions) || !expansions.length) return baseTasks.slice();
  const out = baseTasks.slice();
  const ids = new Set(out.map((t) => t.id));
  for (const ex of expansions) {
    if (out.length >= maxTasks) invalid('BUDGET_EXCEEDED', `expansion exceeds task budget ${maxTasks}`);
    if (!ex || !Array.isArray(ex.children)) invalid('INVALID_EXPANSION', 'children array required');
    const parent = String(ex.parent || ex.taskId || ex.parentId || '');
    if (!parent || !TASK_ID_RE.test(parent)) invalid('INVALID_EXPANSION_PARENT', parent);
    if (!ids.has(parent)) invalid('UNKNOWN_EXPANSION_PARENT', parent);
    const parentTask = out.find((t) => t.id === parent);
    if (!parentTask || parentTask.role !== 'lead') invalid('EXPANSION_PARENT_NOT_LEAD', parent);
    for (const child of ex.children) {
      if (out.length >= maxTasks) invalid('BUDGET_EXCEEDED', `expansion exceeds task budget ${maxTasks}`);
      const validated = validateExternalTask(child, out.length);
      if (ids.has(validated.id)) invalid('DUPLICATE_TASK_ID', validated.id);
      // A proposed child may only attach to the parent that proposed it; it may not create
      // dependency cycles through tasks already in the plan.
      const proposedDeps = new Set(validated.dependsOn || []);
      if (proposedDeps.has(parent) || validated.parent === parent) {
        // allowed; parent is already effective dependency of child later
      }
      if (validated.parent !== null && validated.parent !== parent) invalid('EXPANSION_PARENT_MISMATCH', `${validated.id}:${validated.parent}`);
      const childOut = { ...validated, parent };
      out.push(childOut);
      ids.add(validated.id);
    }
  }
  return out;
}

function normFileList(raw, field, id) {
  if (raw !== undefined && !Array.isArray(raw)) invalid(`INVALID_${field.toUpperCase()}_LIST`, id);
  const out = [];
  for (const f of raw || []) {
    let p;
    try { p = assertSafeRelativePath(String(f), `task-${field}:${id}`); }
    catch (e) { invalid(`UNSAFE_TASK_${field.toUpperCase()}`, e.message); }
    const norm = p.replace(/\\/g, '/').replace(/^\.\//, '').replace(/\/+$/, '');
    if (!norm) invalid(`EMPTY_TASK_${field.toUpperCase()}`, id);
    const key = norm.toLowerCase();
    if (field === 'files' && FROZEN_PREFIXES.some((pre) => key === pre.slice(0, -1) || key.startsWith(pre))) {
      invalid('FROZEN_FILE_NOT_WRITABLE', `${id}:${norm}`);
    }
    if (field === 'files' && /[\\/]$/.test(String(f))) invalid('DIRECTORY_WRITE_FORBIDDEN', `${id}:${norm}`);
    try { resolveAuthorizedRead(WORKSPACE, norm, { label: `task-${field}:${id}`, allowAbsolute: false, mustExist: false }); }
    catch (e) { invalid(`UNSAFE_TASK_${field.toUpperCase()}`, e.message); }
    if (!out.includes(norm)) out.push(norm);
  }
  out.sort();
  return out;
}
function normalizeTask(raw, i, runId, planSourceSha) {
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
  if (!isAllowlisted(routeEntry.primary)) invalid('NON_ALLOWLISTED_ROUTE', `${id}:${routeEntry.primary}`);
  if (raw.ac !== undefined && !Array.isArray(raw.ac)) invalid('INVALID_AC_LIST', id);
  const ac = [...new Set((raw.ac || []).map((x) => String(x).trim()).filter(Boolean))].sort();
  for (const a of ac) if (!AC_RE.test(a)) invalid('INVALID_AC_ID', `${id}:${a}`);
  const files = normFileList(raw.files, 'files', id);
  const reads = normFileList(raw.reads, 'reads', id).slice(0, 50);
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
  const scope = raw.scope === undefined ? null : raw.scope;
  const verificationContract = raw.verificationContract === undefined ? null : raw.verificationContract;
  let ident;
  try {
    ident = canonicalJobIdentity({
      task: title, cls, ac, files, reads, role, verify, scope, verificationContract,
      skills: routeEntry.skills || [],
    });
  } catch (e) { invalid('INVALID_JOB_IDENTITY', e.message); }
  if (!ident || !/^[0-9a-f]{64}$/.test(String(ident.dedupKey))) invalid('INVALID_JOB_IDENTITY', 'dedupKey missing');
  return {
    id, title, role, class: cls, route: routeEntry.primary, fallback: routeEntry.fallback,
    skills: routeEntry.skills, ac, files, reads, dependsOn, parent, skill, verify, prompt, owner,
    scope, verificationContract, dedupKey: ident.dedupKey, sourceSha256: ident.sourceSha256,
    planSourceSha256: planSourceSha || null,
    status: 'pending', verdict: null, jobId: null, receipt: null, note: null, updatedAt: null,
    admittedAt: null,
  };
}

function splitClauses(text) {
  return [...new Set(text.split(/\r?\n+|;/)
    .map((part) => part.replace(/^\s*(?:[-*]|\d+[.)])\s*/, '').trim())
    .filter(Boolean))];
}
function splitBranch(clause) {
  // Keep lower-level delimiters intact until the parent branch has been created.
  const colon = clause.match(/^(.+?):\s+(.+)$/);
  if (colon) return [...new Set(colon[2].split(/,\s+(?:and\s+)?/i).map((part) => part.trim()).filter(Boolean))];
  return [...new Set(clause.split(/,\s+(?:and\s+)?|\s+and\s+|\s+dan\s+juga\s+/i).map((part) => part.trim()).filter(Boolean))];
}
function inferClass(text) {
  const t = String(text || '').toLowerCase();
  const classes = (ROUTING.classes || []).map((c) => c.class);
  const sig = t.includes('dxf') ? 'dxf' : t.includes('fem') || t.includes('mesh') ? 'fem' : t.includes('geom') || t.includes('ladder') ? 'geometry' : t.includes('test') ? 'test' : 'code-fix';
  return classes.includes(sig) ? sig : 'code-fix';
}
// Deterministic coordinator-owned bounded recursive decomposition of a natural-language command.
// No pre-authored task JSON is required. Optional FREE planner route is validated separately.
function decomposeInstruction(instruction, { maxDepth, maxTasks }) {
  const text = String(instruction || '').trim();
  if (!text) invalid('INSTRUCTION_REQUIRED', 'instruction must be non-empty');
  if (text.length > 8000) invalid('INSTRUCTION_TOO_LONG', String(text.length));
  const clauses = splitClauses(text);
  if (!clauses.length) invalid('INSTRUCTION_UNSPLITTABLE', 'no task clauses found');
  const tasks = [];
  const add = (task) => {
    if (tasks.length >= maxTasks) invalid('BUDGET_EXCEEDED', `instruction needs more than ${maxTasks} tasks`);
    tasks.push(task);
  };
  if (maxDepth === 1) {
    add({ id: 'task-1', title: text.slice(0, 160), role: 'worker', class: inferClass(text), prompt: text });
    return { tasks, decomposition: { mode: 'deterministic-local', clauses: clauses.length, budget: maxTasks, expansionBounded: true } };
  }
  const summary = clauses[0].slice(0, 70);
  add({ id: 'root-lead', title: `Coordinate: ${summary}`, role: 'lead', parent: null, class: inferClass(text) });
  const addBranch = (clause, parent, depth) => {
    const id = `task-${tasks.length}`;
    const children = depth < maxDepth ? splitBranch(clause) : [];
    const lead = children.length > 1;
    if (!lead && clause.length > 4000) invalid('INVALID_PROMPT', `instruction branch ${id} exceeds 4000 characters`);
    add({ id, title: lead ? `Plan: ${clause.slice(0, 80)}` : clause.slice(0, 160), role: lead ? 'lead' : 'worker',
      parent, class: inferClass(clause), prompt: clause.slice(0, 4000) });
    if (lead) children.forEach((child) => addBranch(child, id, depth + 1));
  };
  clauses.forEach((clause) => addBranch(clause, 'root-lead', 2));
  return { tasks, decomposition: { mode: 'deterministic-local', clauses: clauses.length, budget: maxTasks, expansionBounded: true } };
}
async function proposeWithFreePlanner(instruction, plannerRoute, { maxTasks }) {
  if (!plannerRoute || !isAllowlisted(plannerRoute)) invalid('PLANNER_ROUTE_NOT_ALLOWLISTED', String(plannerRoute));
  const sys = 'You are a FREE-only planning assistant. Return strict JSON: {"tasks":[{"id":"t1","title":"...","role":"worker","class":"code-fix","parent":null,"files":[],"dependsOn":[]}]}. Tasks must be bounded, no secrets, no paid models.';
  let resp;
  try {
    resp = await chat({ route: plannerRoute, messages: [{ role: 'system', content: sys }, { role: 'user', content: String(instruction).slice(0, 4000) }], maxTokens: 1200, temperature: 0, timeoutMs: 60000 });
  } catch (e) { fail('PLANNER_CALL_FAILED', String(e && e.message || e)); }
  if (resp.verifiedFree !== true) fail('PLANNER_NOT_VERIFIED_FREE', 'planner response not verified free');
  let parsed;
  try { parsed = JSON.parse(String(resp.content || '').replace(/^```(?:json)?\s*/i, '').replace(/```\s*$/, '')); }
  catch { fail('PLANNER_JSON_INVALID', 'planner did not return valid JSON'); }
  if (!parsed || !Array.isArray(parsed.tasks) || !parsed.tasks.length) fail('PLANNER_TASKS_MISSING', 'planner returned no tasks');
  if (parsed.tasks.length > maxTasks) fail('BUDGET_EXCEEDED', `planner proposed ${parsed.tasks.length} > ${maxTasks}`);
  return { tasks: parsed.tasks, decomposition: { mode: 'free-planner-proposal', plannerRoute, validatedByCoordinator: true, proposalSha256: sha256(JSON.stringify(parsed.tasks)) } };
}

function buildPlan(input, tasksRaw, { runId, maxDepth, maxParallel, maxTasks, source, decomposition, instruction }) {
  if (!Number.isInteger(maxDepth) || maxDepth < 1 || maxDepth > 4) invalid('INVALID_MAX_DEPTH', String(maxDepth));
  if (!Number.isInteger(maxParallel) || maxParallel < 1 || maxParallel > 8) invalid('INVALID_MAX_PARALLEL', String(maxParallel));
  if (!Number.isInteger(maxTasks) || maxTasks < 1 || maxTasks > 100) invalid('INVALID_MAX_TASKS', String(maxTasks));
  if (!tasksRaw.length) invalid('EMPTY_TASK_LIST', 'at least one task is required');
  if (tasksRaw.length > maxTasks) invalid('BUDGET_EXCEEDED', `tasks ${tasksRaw.length} > budget ${maxTasks}`);
  const policyCheck = validatePolicyProfiles();
  if (!policyCheck.ok) invalid('CONCURRENCY_POLICY_INVALID', policyCheck.violations.join(','));
  const planSourceSha = sha256(JSON.stringify(tasksRaw));
  const tasks = tasksRaw.map((raw, i) => normalizeTask(raw, i, runId, planSourceSha));
  const byId = new Map();
  for (const t of tasks) {
    if (byId.has(t.id)) invalid('DUPLICATE_TASK_ID', t.id);
    byId.set(t.id, t);
  }
  const seenKeys = new Map();
  for (const t of tasks) {
    const prev = seenKeys.get(t.dedupKey);
    if (prev) invalid('DUPLICATE_TASK', `${t.id} duplicates ${prev} (${t.dedupKey.slice(0, 12)})`);
    seenKeys.set(t.dedupKey, t.id);
  }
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
  for (const t of tasks) {
    for (const d of t.dependsOn) if (!byId.has(d)) invalid('UNKNOWN_DEPENDENCY', `${t.id}->${d}`);
    const eff = new Set(t.dependsOn);
    if (t.parent !== null) eff.add(t.parent);
    t.effectiveDependsOn = [...eff].sort();
  }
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
  const overlapPath = (a, b) => { const x = a.toLowerCase(), y = b.toLowerCase(); return x === y || x.startsWith(y + '/') || y.startsWith(x + '/'); };
  const ordered = (a, b) => dependsOn(a.id, b.id) || dependsOn(b.id, a.id);
  for (let i = 0; i < tasks.length; i++) {
    for (let j = i + 1; j < tasks.length; j++) {
      const a = tasks[i], b = tasks[j];
      if (!a.files.length || !b.files.length) continue;
      const shared = [];
      for (const fa of a.files) for (const fb of b.files) if (overlapPath(fa, fb)) shared.push(fa.toLowerCase() === fb.toLowerCase() ? fa : `${fa}~${fb}`);
      if (shared.length && !ordered(a, b)) {
        invalid('FILE_CONFLICT', `${a.id} and ${b.id} share ${[...new Set(shared)].join(', ')} without dependency ordering`);
      }
    }
  }
  const waveMemo = new Map();
  function waveOf(t) {
    if (waveMemo.has(t.id)) return waveMemo.get(t.id);
    let w = 1;
    for (const d of t.effectiveDependsOn) w = Math.max(w, waveOf(byId.get(d)) + 1);
    waveMemo.set(t.id, w);
    return w;
  }
  for (const t of tasks) t.wave = waveOf(t);
  const routePolicy = routePolicySummary();
  const waveNumbers = [...new Set(tasks.map((t) => t.wave))].sort((a, b) => a - b);
  const waves = waveNumbers.map((wave) => {
    const list = tasks.filter((t) => t.wave === wave).sort((a, b) => a.id.localeCompare(b.id));
    const batches = [];
    for (const t of list) {
      let placed = false;
      for (const batch of batches) {
        if (batch.tasks.length >= maxParallel) continue;
        const providerActive = batch.tasks.filter((x) => providerForRoute(x.route) === providerForRoute(t.route)).length;
        if (!routeHasCapacity(t.route, providerActive)) continue;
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
        tasks: b.tasks.map((t) => ({ id: t.id, role: t.role, route: t.route, files: t.files, parent: t.parent, depth: t.depth })),
        routes: [...new Set(b.tasks.map((t) => t.route))],
      })),
    };
  });
  return {
    schema: PLAN_SCHEMA, runId,
    objective: String(input?.objective || instruction || '').slice(0, 500),
    instruction: instruction ? String(instruction).slice(0, 8000) : null,
    decomposition: decomposition || { mode: 'tasks-file', validatedByCoordinator: true },
    source: source || null,
    createdAt: nowIso(),
    maxDepth, maxParallel, maxTasks,
    budget: { maxTasks, maxDepth, maxParallel },
    routePolicy,
    routingAllowlist: ROUTING.allowlist || [],
    planSourceSha256: planSourceSha,
    tasks, waves,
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

function isAccepted(t, plan, replay) {
  if (t?.status !== 'done' || t.verdict !== 'PASS' || !t.receipt || !/^[0-9a-f]{64}$/.test(t.receiptSha256)) {
    return false;
  }
  try {
    const receipt = readReceipt(t.receipt);
    if (receipt.sha256 !== t.receiptSha256) return false;
    if (replay) bindReceipt(receipt.obj, plan, t);
    return true;
  } catch { return false; }
}
function parentReady(t, accepted) {
  return t?.role === 'lead' && (t.status === 'running' || isPlanningComplete(t) || accepted(t));
}
function isPlanningComplete(t) {
  // Old plans recorded receiptless lead planning as PASS. This still opens
  // the parent edge but never satisfies an explicit result dependency.
  return t.status === 'done' && (t.planningComplete === true ||
    (t.role === 'lead' && t.verdict === 'PASS' && !t.receipt));
}
function routeCounts(plan) {
  // Capacity is provider-wide: all confirmed XemaruX routes share the confirmed provider limit.
  const c = {};
  for (const t of plan.tasks) {
    if (t.status !== 'running') continue;
    const p = providerForRoute(t.route);
    c[p] = (c[p] || 0) + 1;
    c[t.route] = (c[t.route] || 0) + 1;
  }
  return c;
}
function activeCount(plan) { return plan.tasks.filter((t) => t.status === 'running').length; }
function statusView(plan, admissionTask) {
  const counts = { pending: 0, running: 0, done: 0, failed: 0, blocked: 0, cancelled: 0 };
  for (const t of plan.tasks) counts[t.status] = (counts[t.status] || 0) + 1;
  const byId = new Map(plan.tasks.map((t) => [t.id, t]));
  const replay = new Set(admissionTask ? [...admissionTask.dependsOn, admissionTask.parent] : []);
  const acceptance = new Map();
  const accepted = (task) => {
    if (!acceptance.has(task.id)) acceptance.set(task.id, isAccepted(task, plan, replay.has(task.id)));
    return acceptance.get(task.id);
  };
  const ready = [], blocked = [], failedDeps = [];
  for (const t of plan.tasks) {
    if (t.status !== 'pending') continue;
    const blockers = [];
    if (t.parent !== null) {
      const p = byId.get(t.parent);
      if (!parentReady(p, accepted)) blockers.push(`PARENT_NOT_READY:${t.parent}`);
    }
    for (const d of t.dependsOn) {
      const dep = byId.get(d);
      if (!dep || dep.status !== 'done') {
        if (dep && ['failed', 'blocked', 'cancelled'].includes(dep.status)) {
          blockers.push(`DEPENDENCY_TERMINAL_FAILED:${d}`);
          failedDeps.push({ id: t.id, dependency: d, status: dep.status });
        } else blockers.push(`DEPENDENCY_NOT_DONE:${d}`);
      } else if (!accepted(dep)) blockers.push(`DEPENDENCY_NOT_ACCEPTED:${d}`);
    }
    if (blockers.length) blocked.push({ id: t.id, wave: t.wave, blockers });
    else ready.push({ id: t.id, role: t.role, route: t.route, wave: t.wave, files: t.files, depth: t.depth });
  }
  ready.sort((a, b) => a.wave - b.wave || a.id.localeCompare(b.id));
  const active = plan.tasks.filter((t) => t.status === 'running').map((t) => ({ id: t.id, role: t.role, route: t.route, jobId: t.jobId }));
  const rc = routeCounts(plan);
  const limits = {};
  for (const r of new Set(plan.tasks.map((t) => t.route))) limits[r] = concurrencyLimitFor(r);
  const capacity = {
    active: activeCount(plan), maxParallel: plan.maxParallel, slotsRemaining: Math.max(0, plan.maxParallel - activeCount(plan)),
    routeActive: rc, routeLimits: limits, xemaruxOnlyConfirmedCap: true, globalCap: null,
  };
  const planningComplete = plan.tasks.filter(isPlanningComplete).map((t) => t.id);
  return { counts, ready, blocked, active, planningComplete, accepted: plan.tasks.filter(accepted).map((t) => t.id),
    capacity, failedDependencies: failedDeps };
}

function sameAc(a, b) {
  return Array.isArray(a) && Array.isArray(b) && new Set(a).size === new Set(b).size &&
    b.every((id) => a.includes(id));
}
function matchesScope(actual, expected) {
  return expected && typeof expected === 'object' && !Array.isArray(expected) &&
    Object.keys(expected).length > 0 && Object.keys(expected).every((key) => (
      (key === 'caseId' && typeof expected.caseId === 'string' && actual.caseId === expected.caseId) ||
      (key === 'ac' && sameAc(actual.ac, expected.ac))
    ));
}
function bindReceipt(receipt, plan, t) {
  const v = validateReceipt(receipt);
  if (!v.ok) invalid('RECEIPT_INVALID', v.violations.map((x) => x.code).join(','));
  if (receipt.model !== t.route) invalid('RECEIPT_ROUTE_MISMATCH', `${receipt.model} != ${t.route}`);
  if (!t.jobId || receipt.jobId !== t.jobId) invalid('RECEIPT_JOB_MISMATCH', `${receipt.jobId} != ${t.jobId}`);
  const prov = receipt.provenance;
  if (!prov || prov.runId !== plan.runId || prov.taskId !== t.id || prov.sourceSha256 !== t.sourceSha256) {
    invalid('RECEIPT_BINDING_MISMATCH', 'provenance must bind runId, taskId, sourceSha256');
  }
  if (receipt.verdict !== 'PASS') invalid('RECEIPT_VERDICT_NOT_PASS', receipt.verdict);
  const expectedTask = t.scope?.caseId ?? t.verificationContract?.scope?.caseId ?? t.title;
  if (receipt.task !== expectedTask) invalid('RECEIPT_TASK_MISMATCH', t.id);
  if (t.ac.length && !sameAc(receipt.scope.ac, t.ac)) invalid('RECEIPT_AC_MISMATCH', t.id);
  if (t.scope != null && !matchesScope(receipt.scope, t.scope)) invalid('RECEIPT_SCOPE_MISMATCH', t.id);
  const files = new Set(t.files.map((file) => canonicalPathIdentity(file)));
  const writes = new Set(receipt.writes.map((file) => canonicalPathIdentity(file)));
  if ([...writes].some((write) => !files.has(write))) invalid('RECEIPT_WRITE_OUT_OF_SCOPE', t.id);
  if (files.size && !files.has(canonicalPathIdentity(receipt.candidate.path))) {
    invalid('RECEIPT_CANDIDATE_OUT_OF_SCOPE', t.id);
  }
  const contract = t.verificationContract;
  if (contract == null) return;
  const keys = Object.keys(contract);
  if (typeof contract !== 'object' || Array.isArray(contract) || !keys.length ||
      !keys.every((key) => ['scope', 'candidate', 'writes'].includes(key))) {
    invalid('UNSUPPORTED_VERIFICATION_CONTRACT', t.id);
  }
  if ('scope' in contract && !matchesScope(receipt.scope, contract.scope)) {
    invalid('RECEIPT_CONTRACT_SCOPE_MISMATCH', t.id);
  }
  if ('candidate' in contract) {
    const candidate = contract.candidate;
    if (!candidate || typeof candidate !== 'object' || Array.isArray(candidate) ||
        !Object.keys(candidate).length || !Object.keys(candidate).every((key) => (
          (key === 'path' && typeof candidate.path === 'string' &&
            canonicalPathIdentity(candidate.path) === canonicalPathIdentity(receipt.candidate.path)) ||
          (key === 'sha256' && candidate.sha256 === receipt.candidate.sha256)
        ))) invalid('RECEIPT_CONTRACT_CANDIDATE_MISMATCH', t.id);
  }
  if ('writes' in contract) {
    if (!Array.isArray(contract.writes) || contract.writes.some((file) => typeof file !== 'string')) {
      invalid('RECEIPT_CONTRACT_WRITES_MISMATCH', t.id);
    }
    const expected = new Set(contract.writes.map((file) => canonicalPathIdentity(file)));
    if (expected.size !== writes.size || [...expected].some((file) => !writes.has(file))) {
      invalid('RECEIPT_CONTRACT_WRITES_MISMATCH', t.id);
    }
  }
}

function checkAdmission(plan, t, jobId) {
  if (t.status !== 'pending') invalid('INVALID_TRANSITION', `${t.id}: ${t.status} -> running`);
  const view = statusView(plan, t);
  const ready = view.ready.some((r) => r.id === t.id);
  if (!ready) {
    const b = view.blocked.find((x) => x.id === t.id);
    invalid('TASK_NOT_READY', `${t.id}: ${(b?.blockers || []).join(',')}`);
  }
  if (!ramOk()) invalid('HOLD_RAM_BELOW_3GB', 'task admission requires at least 3 GB free RAM');
  normFileList(t.files, 'files', t.id);
  normFileList(t.reads, 'reads', t.id);
  if (activeCount(plan) >= plan.maxParallel) invalid('PARALLEL_CAPACITY_FULL', `${activeCount(plan)} >= ${plan.maxParallel}`);
  const rc = routeCounts(plan);
  const provider = providerForRoute(t.route);
  const providerActive = rc[provider] || 0;
  if (!routeHasCapacity(t.route, providerActive)) invalid('ROUTE_CAPACITY_FULL', `${provider} active ${providerActive} at confirmed provider limit`);
  const paths = writePaths(t.files);
  const { active, jobs } = reservationState();
  const owner = active.find((entry) => entry.kind === 'plan' && sameJob(entry.jobId, jobId));
  if (owner) invalid('JOB_ALREADY_CLAIMED', `${jobId} is claimed by ${owner.id}`);
  const job = jobs.find((entry) => sameJob(entry.id, jobId));
  if (job && (job.status !== 'queued' || !sameWritePaths(paths, writePaths(job.files)))) {
    invalid('JOB_NOT_CLAIMABLE', `${jobId} must be queued with the same write scope`);
  }
  const conflict = writeConflict(paths, active);
  if (conflict) {
    const code = conflict.kind === 'plan' ? 'FILE_LOCKED_BY_RUNNING_TASK' : 'WRITE_RESERVATION_CONFLICT';
    invalid(code, `${t.id} shares write paths with ${conflict.kind} ${conflict.id}`);
  }
  t.writePaths = paths;
}
function applyTransition(plan, t, { status, verdict, jobId, receipt, note }) {
  const from = t.status;
  if (TERMINAL_VERDICTS[from]) invalid('TASK_TERMINAL_LOCKED', t.id);
  if (jobId && t.jobId && jobId !== t.jobId) invalid('JOB_ID_MISMATCH', t.id);
  if (status !== undefined) {
    if (!STATUSES.has(status)) invalid('INVALID_STATUS', String(status));
    if (status !== from) {
      const allowed =
        (from === 'pending' && ['running', 'blocked', 'cancelled'].includes(status)) ||
        (from === 'running' && ['done', 'failed', 'blocked', 'cancelled'].includes(status));
      if (!allowed) invalid('INVALID_TRANSITION', `${t.id}: ${from} -> ${status}`);
    }
  }
  if (verdict !== undefined && !VERDICTS.has(verdict)) invalid('INVALID_VERDICT', String(verdict));
  const targetStatus = status || from;
  const planningComplete = targetStatus === 'done' && t.role === 'lead' && verdict === undefined && !receipt;
  const allowedVerdicts = TERMINAL_VERDICTS[targetStatus];
  if (!allowedVerdicts && verdict !== undefined) invalid('VERDICT_ONLY_ON_TERMINAL', t.id);
  if (allowedVerdicts && !planningComplete && !allowedVerdicts.includes(verdict)) {
    invalid('STATUS_VERDICT_MISMATCH', `${targetStatus} requires ${allowedVerdicts.join(' or ')}`);
  }
  if (verdict === 'PASS') {
    if (!receipt) invalid('PASS_REQUIRES_RECEIPT', t.id);
    bindReceipt(receipt.obj, plan, t);
  } else if (receipt) {
    invalid('RECEIPT_ONLY_ON_PASS', t.id);
  }
  if (targetStatus === 'running' && from === 'pending') {
    if (!jobId) invalid('JOB_ID_REQUIRED', 'running task requires --job <jobId>');
    try { safeId(jobId, 'jobId'); } catch (e) { invalid('UNSAFE_JOB_ID', e.message); }
    checkAdmission(plan, t, jobId);
    t.admittedAt = nowIso();
  }
  t.status = targetStatus;
  t.verdict = verdict ?? null;
  if (planningComplete) t.planningComplete = true;
  if (jobId !== null && jobId !== undefined) t.jobId = jobId;
  t.receipt = receipt?.path ?? null;
  t.receiptSha256 = receipt?.sha256 ?? null;
  if (note !== undefined) t.note = String(note).slice(0, 500);
  t.updatedAt = nowIso();
}
function resolveReceiptArg() {
  return args.receipt === undefined ? null : readReceipt(args.receipt);
}
function readReceipt(receiptPath) {
  let rp;
  try { rp = assertSafeRelativePath(String(receiptPath), 'receipt'); }
  catch (e) { invalid('UNSAFE_RECEIPT_PATH', e.message); }
  rp = rp.replace(/\\/g, '/');
  if (!rp.startsWith('harness/receipts/')) invalid('UNSAFE_RECEIPT_PATH', 'receipt must be under harness/receipts/');
  let abs;
  try {
    const candidate = resolveAuthorizedRead(WORKSPACE, rp,
      { label: 'receipt', allowAbsolute: false, mustExist: false });
    abs = resolveAuthorizedRead(join(HARNESS_DIR, 'receipts'), candidate, { label: 'receipt-dir' });
    if (!statSync(abs).isFile()) throw new Error(`${rp} is not a regular file`);
  } catch (e) { invalid('RECEIPT_NOT_FOUND', e.message); }
  try {
    const bytes = readFileSync(abs);
    return { path: rp, obj: JSON.parse(bytes.toString('utf8').replace(/^\uFEFF/, '')), sha256: sha256(bytes) };
  } catch (e) { invalid('RECEIPT_INVALID_JSON', `${rp}: ${e.message}`); }
}

try {
  if (cmd === 'plan') {
    const runId = runIdArg();
    let source, tasksRaw, instruction = null, decomposition = null, parsed = {};
    const maxTasks = args.maxTasks !== undefined ? Number(args.maxTasks) : DEFAULT_MAX_TASKS;
    if (args.instruction !== undefined) {
      instruction = String(args.instruction);
      const maxDepth = args.maxDepth !== undefined ? Number(args.maxDepth) : DEFAULT_MAX_DEPTH;
      source = 'instruction';
      if (args.plannerRoute !== undefined) {
        const res = await proposeWithFreePlanner(instruction, String(args.plannerRoute), { maxTasks });
        tasksRaw = expandValidatedTasks(res.tasks, Array.isArray(res.expansions) ? res.expansions : [], { maxTasks });
        decomposition = res.decomposition;
      } else {
        const res = decomposeInstruction(instruction, { maxDepth, maxParallel: args.maxParallel !== undefined ? Number(args.maxParallel) : DEFAULT_MAX_PARALLEL, maxTasks });
        tasksRaw = expandValidatedTasks(res.tasks, Array.isArray(res.expansions) ? res.expansions : [], { maxTasks });
        decomposition = res.decomposition;
      }
    } else {
      const r = readTasksFile(args.tasks);
      parsed = r.parsed; tasksRaw = r.tasks; source = 'tasks-file';
      if (parsed && Array.isArray(parsed.expansions)) {
        tasksRaw = expandValidatedTasks(tasksRaw, parsed.expansions, { maxTasks });
      }
    }
  const maxDepth = args.maxDepth !== undefined ? Number(args.maxDepth) : Number(parsed?.maxDepth ?? DEFAULT_MAX_DEPTH);
  const maxParallel = args.maxParallel !== undefined ? Number(args.maxParallel) : Number(parsed?.maxParallel ?? DEFAULT_MAX_PARALLEL);
  const plan = buildPlan(parsed, tasksRaw, { runId, maxDepth, maxParallel, maxTasks, source, decomposition, instruction });
  const paths = runPaths(runId);
  if (existsSync(paths.planFile) && !args.force) fail('RUN_EXISTS', `plan already exists: ${rel(paths.planFile)} (use --force to replace)`);
  if (args.dryRun) {
    console.log(JSON.stringify({ ok: true, dryRun: true, runId, summary: plan.summary, waves: plan.waves, decomposition: plan.decomposition, next: statusView(plan).ready }, null, 2));
  } else {
    ensureDir(paths.dir);
    withPlanLock(paths, () => withWriteReservations(() => {
      if (existsSync(paths.planFile)) {
        if (!args.force) invalid('RUN_EXISTS', `plan already exists: ${rel(paths.planFile)} (use --force to replace)`);
        const prior = readJson(paths.planFile);
        if (prior?.schema !== PLAN_SCHEMA || prior.runId !== runId || !Array.isArray(prior.tasks) ||
            prior.tasks.some((task) => task.status !== 'pending' || task.jobId)) {
          invalid('RUN_ALREADY_STARTED', 'only a pristine plan can be replaced');
        }
      }
      atomicWrite(paths.planFile, JSON.stringify(plan, null, 2) + '\n');
    }));
    const view = statusView(plan);
    console.log(JSON.stringify({ ok: true, runId, planPath: rel(paths.planFile), summary: plan.summary, waves: plan.waves, decomposition: plan.decomposition, next: view.ready }, null, 2));
  }
  } else if (cmd === 'status') {
    const runId = runIdArg();
    const { plan, planFile } = loadPlan(runId);
    const view = statusView(plan);
    console.log(JSON.stringify({
      ok: true, runId, planPath: rel(planFile), summary: plan.summary, counts: view.counts,
      active: view.active, ready: view.ready, blocked: view.blocked, capacity: view.capacity,
      planningComplete: view.planningComplete, accepted: view.accepted,
      failedDependencies: view.failedDependencies,
    }, null, 2));
  } else if (cmd === 'next') {
    const runId = runIdArg();
    const { plan } = loadPlan(runId);
    const view = statusView(plan);
    console.log(JSON.stringify({
      ok: true, runId, maxParallel: plan.maxParallel, globalCap: null, routePolicy: plan.routePolicy,
      active: view.active, ready: view.ready, blocked: view.blocked, capacity: view.capacity,
      planningComplete: view.planningComplete, accepted: view.accepted,
      failedDependencies: view.failedDependencies,
    }, null, 2));
  } else if (cmd === 'claim') {
    const runId = runIdArg();
    const taskId = String(args.task || args._[1] || '');
    if (!taskId || !TASK_ID_RE.test(taskId)) fail('TASK_ID_REQUIRED', '--task <taskId> is required');
    const jobArg = args.job !== undefined ? String(args.job) : null;
    if (jobArg !== null) { try { safeId(jobArg, 'jobId'); } catch (e) { fail('UNSAFE_JOB_ID', e.message); } }
    const paths = loadPlan(runId);
    withPlanLock(paths, () => withWriteReservations(() => {
      const fresh = readJson(paths.planFile);
      if (!fresh || fresh.schema !== PLAN_SCHEMA || fresh.runId !== runId) invalid('PLAN_INVALID', 'plan.json invalid');
      const t = fresh.tasks.find((x) => x.id === taskId);
      if (!t) invalid('TASK_NOT_FOUND', taskId);
      if (t.status === 'running') invalid('INVALID_TRANSITION', `${t.id}: already claimed`);
      applyTransition(fresh, t, { status: 'running', jobId: jobArg || `job-${runId}-${taskId}`.slice(0, 64) });
      atomicWrite(paths.planFile, JSON.stringify(fresh, null, 2) + '\n');
      console.log(JSON.stringify({ ok: true, runId, task: t.id, status: t.status, jobId: t.jobId, admittedAt: t.admittedAt, capacity: statusView(fresh).capacity }, null, 2));
    }));
  } else if (cmd === 'update') {
    const runId = runIdArg();
    const taskId = args.task || args._[1];
    if (!taskId || !TASK_ID_RE.test(String(taskId))) fail('TASK_ID_REQUIRED', '--task <taskId> is required');
    const status = args.status !== undefined ? String(args.status) : undefined;
    if (status === undefined) fail('STATUS_REQUIRED', '--status is required');
    if (!STATUSES.has(status)) fail('INVALID_STATUS', status);
    if (args.verdict !== undefined && !VERDICTS.has(String(args.verdict))) fail('INVALID_VERDICT', String(args.verdict));
    let jobId = null;
    if (args.job !== undefined || args.jobId !== undefined) {
      jobId = String(args.job ?? args.jobId);
      try { safeId(jobId, 'jobId'); } catch (e) { fail('UNSAFE_JOB_ID', e.message); }
    }
    const paths = loadPlan(runId);
    withPlanLock(paths, () => withWriteReservations(() => {
      const fresh = readJson(paths.planFile);
      if (!fresh || fresh.schema !== PLAN_SCHEMA || fresh.runId !== runId) invalid('PLAN_INVALID', 'plan.json invalid');
      const t = fresh.tasks.find((x) => x.id === String(taskId));
      if (!t) invalid('TASK_NOT_FOUND', String(taskId));
      if (TERMINAL_VERDICTS[t.status]) invalid('TASK_TERMINAL_LOCKED', t.id);
      const receiptArg = resolveReceiptArg();
      if (receiptArg && fresh.tasks.some((x) => x.id !== t.id && x.receipt &&
          canonicalPathIdentity(x.receipt) === canonicalPathIdentity(receiptArg.path))) {
        invalid('RECEIPT_ALREADY_BOUND', receiptArg.path);
      }
      applyTransition(fresh, t, {
        status, verdict: args.verdict !== undefined ? String(args.verdict) : undefined,
        jobId, receipt: receiptArg, note: args.note !== undefined ? String(args.note) : undefined,
      });
      atomicWrite(paths.planFile, JSON.stringify(fresh, null, 2) + '\n');
      console.log(JSON.stringify({ ok: true, runId, task: { id: t.id, status: t.status, verdict: t.verdict, planningComplete: t.planningComplete === true, jobId: t.jobId, receipt: t.receipt, updatedAt: t.updatedAt } }, null, 2));
    }));
  } else {
    console.log(JSON.stringify({
      usage: 'node tools/orchestrate.mjs <command>',
      commands: [
        'plan --run <runId> --tasks <tasks.json> [--maxDepth 4] [--maxParallel 4] [--maxTasks 24] [--force] [--dryRun]',
        'plan --run <runId> --instruction "<natural language command>" [--maxDepth 4] [--maxParallel 4] [--maxTasks 24] [--plannerRoute <allowlisted-free-route>] [--force] [--dryRun]',
        'status --run <runId>',
        'next --run <runId>',
        'claim --run <runId> --task <id> [--job <jobId>]',
        'update --run <runId> --task <id> --status <pending|running|done|failed|blocked|cancelled> [--verdict <v>] [--job <jobId>] [--receipt <path>] [--note <text>]',
      ],
      planningCompletion: 'A running lead may transition to done without a verdict for planning completion only.',
      schema: PLAN_SCHEMA,
      defaultMaxDepth: DEFAULT_MAX_DEPTH,
      defaultMaxParallel: DEFAULT_MAX_PARALLEL,
      concurrency: 'XemaruX routes max 2 confirmed; FreeLLMAPI/other routes no invented cap; no global max-2 cap',
    }, null, 2));
  }
} catch (e) {
  if (e && e.code) fail(e.code, String(e.message || e));
  fail('ORCHESTRATE_FAILED', String(e && e.message || e));
}

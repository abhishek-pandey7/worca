import { test, after, before, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import { useTempHome } from './helpers/temp-home.mjs';
import { getDb } from '../src/core/db.mjs';
import { claimEvent, createRule, issueEvent, pendingWork, updateEvent, updateRule } from '../src/core/automations.mjs';

useTempHome(after, 'automations-pending-');

const REPO = 'example-org/example-repo';
const MIN = 60_000;
const HOUR = 60 * MIN;
const NOW = Date.parse('2026-10-22T10:00:00Z');
const MIDNIGHT = Date.parse('2026-10-23T00:00:00Z');
const iso = (ms) => new Date(ms).toISOString();
const IDLE = { busy: 0, nextAt: null };

let server;
before(async () => {
  process.env.WORCA_MOCK = '1';
  server = await import('../ui/server.mjs');
});
after(() => { delete process.env.WORCA_MOCK; });
beforeEach(() => { getDb().exec('DELETE FROM automation_rules; DELETE FROM automation_events; DELETE FROM pipelines'); });

const rule = (over = {}) => createRule({ projectKey: 'proj-1', projectDir: '/repo', repo: REPO, event: 'issue.opened', action: 'run',
  workflowId: 'wf_default', now: NOW - 48 * HOUR, ...over });
const event = (r, number, status, { at = NOW, dueAt = null, reason = null, ...patch } = {}) => {
  const ev = issueEvent(REPO, { number, html_url: `https://github.com/${REPO}/issues/${number}`, title: `Crash ${number}`, state: 'open', user: { login: 'alice' }, labels: [], created_at: iso(at), updated_at: iso(at) });
  const { event: e } = claimEvent(r, ev, { via: 'poll', status, reason, dueAt, now: at });
  return Object.keys(patch).length ? updateEvent(e.id, patch, { now: at }) : e;
};
const pipeline = (id, status, at = NOW) => getDb().prepare("INSERT INTO pipelines (id, project_key, status, started_at, updated_at) VALUES (?, 'proj-1', ?, ?, ?)")
  .run(id, status, iso(at), iso(at));

test('nothing waits: not busy, no next start', () => {
  assert.deepEqual(pendingWork({ now: NOW }), IDLE);
  event(rule(), 1, 'done');
  assert.deepEqual(pendingWork({ now: NOW }), IDLE);
});

test('an issue in its quiet time is busy, until it is overdue by an hour or its rule is off', () => {
  const r = rule();
  event(r, 1, 'debouncing', { dueAt: iso(NOW + 3 * MIN) });
  assert.equal(pendingWork({ now: NOW }).busy, 1);
  assert.equal(pendingWork({ now: NOW + 10 * MIN }).busy, 1);
  assert.equal(pendingWork({ now: NOW + 2 * HOUR }).busy, 0);
  updateRule(r.id, { enabled: false });
  assert.equal(pendingWork({ now: NOW }).busy, 0);
});

test('a queued event that can start is busy, but not for ever when it never starts', () => {
  event(rule(), 1, 'queued', { reason: 'concurrency' });
  assert.deepEqual(pendingWork({ now: NOW }), { busy: 1, nextAt: null });
  assert.deepEqual(pendingWork({ now: NOW + 2 * HOUR }), IDLE);
});

test('a queued event behind a paused run does not keep the instance up', () => {
  const r = rule();
  pipeline('p1', 'paused');
  event(r, 1, 'running', { runId: 'r1', pipelineId: 'p1' });
  event(r, 2, 'queued', { reason: 'concurrency' });
  assert.deepEqual(pendingWork({ now: NOW }), IDLE);
});

test('the daily limit gives a next start at UTC midnight, and is busy once the day has turned', () => {
  const r = rule({ limits: { dailyRuns: 1 } });
  event(r, 1, 'done', { runId: 'r1', startedAt: iso(NOW) });
  event(r, 2, 'queued', { reason: 'daily-cap' });
  assert.deepEqual(pendingWork({ now: NOW }), { busy: 0, nextAt: MIDNIGHT / 1000 });
  assert.deepEqual(pendingWork({ now: MIDNIGHT + MIN }), { busy: 1, nextAt: null });
});

test('a finished run is busy until its result is handled; a live or paused one is left to the run itself', () => {
  const r = rule();
  pipeline('p1', 'done');
  const e = event(r, 1, 'running', { runId: 'r1', pipelineId: 'p1' });
  assert.equal(pendingWork({ now: NOW }).busy, 1);
  assert.equal(pendingWork({ now: NOW + 2 * HOUR }).busy, 0);
  for (const status of ['running', 'paused']) {
    getDb().prepare('UPDATE pipelines SET status = ?').run(status);
    assert.equal(pendingWork({ now: NOW }).busy, 0, status);
  }
  getDb().prepare("UPDATE pipelines SET status = 'interrupted'").run();
  assert.equal(pendingWork({ now: NOW }).busy, 1);
  updateEvent(e.id, { status: 'done' }, { now: NOW });
  assert.equal(pendingWork({ now: NOW }).busy, 0);
});

test('an owed follow-up round and a triage comment to post again are busy', () => {
  event(rule(), 1, 'done', { followUp: true });
  assert.equal(pendingWork({ now: NOW }).busy, 1);
  const propose = rule({ action: 'propose', workflowId: null });
  const e = event(propose, 2, 'skipped', { reason: 'question', commentAttempts: 1, commentRetryAt: iso(NOW + 5 * MIN) });
  assert.equal(pendingWork({ now: NOW }).busy, 2);
  updateEvent(e.id, { commentStopped: '403' }, { now: NOW });
  assert.equal(pendingWork({ now: NOW }).busy, 1);
});

test('the heartbeat: a waiting issue is not suspendable, and the daily limit sets nextScheduledAt', async () => {
  const beat = () => server._testing.collectPlatformHeartbeat({ now: NOW });
  const r = rule({ limits: { dailyRuns: 1 } });
  const e = event(r, 1, 'debouncing', { dueAt: iso(NOW + 3 * MIN) });
  assert.equal((await beat()).suspendable, false);
  process.env.WORCA_AUTOMATIONS_POLL = '0';
  try { assert.equal((await beat()).suspendable, true, 'nothing starts it while polling is off'); } finally { delete process.env.WORCA_AUTOMATIONS_POLL; }
  updateEvent(e.id, { status: 'done', runId: 'r1', startedAt: iso(NOW) }, { now: NOW });
  event(r, 2, 'queued', { reason: 'daily-cap' });
  const b = await beat();
  assert.equal(b.suspendable, true);
  assert.equal(b.nextScheduledAt, MIDNIGHT / 1000);
  getDb().prepare("INSERT INTO scheduled_runs (id, run_at, request, status, created_at, updated_at) VALUES ('s1', ?, '{}', 'scheduled', ?, ?)").run(iso(NOW + HOUR), iso(NOW), iso(NOW));
  assert.equal((await beat()).nextScheduledAt, (NOW + HOUR) / 1000, 'the earlier of the two');
});

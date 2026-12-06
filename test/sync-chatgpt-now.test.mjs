#!/usr/bin/env node
// Sanitized synthetic test suite for chatgpt-sync.
// Runs 100% offline by default (`npm test`) using an in-memory Nowledge Mem mock.
// Pass `--live` (`npm run test:live`) to also run live round-trip tests against
// a local Nowledge Mem server using temporary synthetic UUIDs (auto-deleted).

import assert from 'node:assert/strict';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  acquireArchiveLock,
  cleanConversation,
  regenerateArchiveIndex,
  renderMd,
  writeConversationToArchive,
} from '../src/archive.mjs';
import {
  alignStoredToLive,
  computeNextCursorState,
  createNmemClient,
  evaluateSyncPlan,
  extractFinalizedMessages,
  listChangedConversations,
  loadCursorFile,
  loadRuntimeConfig,
  parseArgs,
  readNmemMessages,
  resolveBootstrapCutoff,
  saveCursorFile,
  syncOneConversation,
} from '../src/sync-chatgpt-now.mjs';

const LIVE_MODE = process.argv.includes('--live');
const NMEM_ORIGIN = process.env.NMEM_API_URL || 'http://127.0.0.1:14242';

function buildRaw(id, title, msgSpecs) {
  const mapping = { root: { id: 'root', parent: null, children: [], message: null } };
  let parent = 'root';
  for (let i = 0; i < msgSpecs.length; i++) {
    const s = msgSpecs[i];
    const nid = s.id || `m-${i}`;
    mapping[parent].children.push(nid);
    mapping[nid] = {
      id: nid,
      parent,
      children: [],
      message: {
        id: nid,
        author: { role: s.role },
        create_time: s.create_time ?? 1796540000 + i,
        status: s.status ?? 'finished_successfully',
        end_turn: s.end_turn ?? (s.role === 'assistant'),
        metadata: s.metadata || {},
        content:
          s.content_type === 'code'
            ? { content_type: 'code', text: s.text }
            : { content_type: s.content_type || 'text', parts: [s.text] },
      },
    };
    parent = nid;
  }
  return { conversation_id: id, title, current_node: parent, mapping };
}

function createMockNmem({ memoryLinkedThreads = new Set() } = {}) {
  const store = new Map();
  let nextId = 1;
  const reqNmem = async (route, body) => {
    if (!body && route.startsWith('/threads/')) {
      const m = /^\/threads\/([^?]+)\?/.exec(route);
      const tid = m[1];
      const th = store.get(tid);
      if (!th) return null;
      const url = new URL(`http://mock${route}`);
      const limit = Number(url.searchParams.get('limit') || '200');
      const offset = Number(url.searchParams.get('offset') || '0');
      return {
        identity_is_unique: true,
        thread: { thread_id: tid, space_id: 'default', source: 'ChatGPT', title: th.title },
        total_messages: th.messages.length,
        messages: th.messages.slice(offset, offset + limit),
      };
    }
    if (body && route === '/threads/import') {
      const tid = body.thread_id;
      const existing = store.get(tid);
      if (existing && body.expected_message_count != null && existing.messages.length !== body.expected_message_count) {
        const err = new Error(`Nowledge Mem HTTP 409 on ${route}`);
        err.status = 409;
        throw err;
      }
      const msgs = (body.messages || []).map((m) => ({
        id: `mock_msg_${nextId++}`,
        role: m.role,
        content: m.content,
        timestamp: m.timestamp || null,
        metadata: m.metadata || {},
      }));
      if (!existing) {
        store.set(tid, { title: body.title, messages: msgs });
      } else {
        existing.messages.push(...msgs);
      }
      return { success: true, failed_count: 0, results: [{ success: true, thread_id: tid }] };
    }
    if (body && route.endsWith('/reconcile-tail')) {
      const m = /^\/threads\/([^/]+)\/reconcile-tail$/.exec(route);
      const tid = m[1];
      const th = store.get(tid);
      if (!th) {
        const err = new Error(`Nowledge Mem HTTP 404 on ${route}`);
        err.status = 404;
        throw err;
      }
      if (memoryLinkedThreads.has(tid)) {
        const err = new Error(
          `Nowledge Mem HTTP 400 on ${route}: {"detail":"Cannot reconcile tail for thread ${tid}: one or more tail messages are already linked to memories"}`
        );
        err.status = 400;
        throw err;
      }
      const currentTail = th.messages.slice(body.matched_count).map((x) => x.id);
      if (JSON.stringify(currentTail) !== JSON.stringify(body.expected_tail_ids)) {
        const err = new Error(`Nowledge Mem HTTP 400 on ${route}: {"detail":"Thread tail changed"}`);
        err.status = 400;
        throw err;
      }
      const added = (body.messages || []).map((x) => ({
        id: `mock_msg_${nextId++}`,
        role: x.role,
        content: x.content,
        timestamp: x.timestamp || null,
        metadata: x.metadata || {},
      }));
      th.messages = [...th.messages.slice(0, body.matched_count), ...added];
      return {
        success: true,
        thread_id: tid,
        messages_replaced: currentTail.length,
        messages_added: added.length,
        total_messages: th.messages.length,
      };
    }
    throw new Error(`Unhandled mock route: ${route}`);
  };
  return { store, reqNmem };
}

async function runTests() {
  let passed = 0;
  const check = (name, fn) => {
    const r = fn();
    if (r instanceof Promise) return r.then(() => { passed++; console.log(`  PASS: ${name}`); });
    passed++;
    console.log(`  PASS: ${name}`);
  };

  console.log('=== 1. Finalized-prefix & ephemeral hidden-node extraction tests ===');
  await check('holds back trailing in_progress assistant message', () => {
    const raw = buildRaw('conv-1', 'Sample Chat', [
      { id: 'u1', role: 'user', text: 'hello' },
      { id: 'a1', role: 'assistant', text: 'partial stream...', status: 'in_progress' },
    ]);
    const ex = extractFinalizedMessages(raw);
    assert.equal(ex.messages.length, 1);
    assert.equal(ex.hasUnfinalizedTail, true);
    assert.equal(ex.heldBackMessages, 1);
  });

  await check('never skips unfinished middle message in active turn to append later message', () => {
    const raw = buildRaw('conv-2', 'Sample Chat', [
      { id: 'u1', role: 'user', text: 'run analysis' },
      { id: 'a1', role: 'assistant', text: 'step 1 done', status: 'finished_successfully' },
      { id: 'a2', role: 'assistant', text: 'step 2 still running', status: 'in_progress' },
      { id: 'a3', role: 'assistant', text: 'step 3 after unfinished', status: 'finished_successfully' },
    ]);
    const ex = extractFinalizedMessages(raw);
    assert.deepEqual(ex.messages.map((m) => m.content), ['run analysis', 'step 1 done']);
    assert.equal(ex.hasUnfinalizedTail, true);
    assert.equal(ex.heldBackMessages, 2);
  });

  await check('skips is_visually_hidden_from_conversation ONLY when exact suffix of previous assistant', () => {
    const raw = buildRaw('conv-hidden', 'Widget Chat', [
      { id: 'u1', role: 'user', text: 'check status' },
      { id: 'a1', role: 'assistant', text: 'Intro line\n<card>status widget</card>' },
      {
        id: 'a1-dup',
        role: 'assistant',
        text: '<card>status widget</card>',
        metadata: { is_visually_hidden_from_conversation: true },
      },
    ]);
    const ex = extractFinalizedMessages(raw);
    assert.equal(ex.messages.length, 2);
    assert.equal(ex.skippedHiddenDuplicateNodes, 1);

    const rawUnique = buildRaw('conv-hidden-unique', 'Widget Chat', [
      { id: 'u1', role: 'user', text: 'check status' },
      { id: 'a1', role: 'assistant', text: 'Intro line' },
      {
        id: 'a1-unique',
        role: 'assistant',
        text: 'Unique text NOT in previous message',
        metadata: { is_visually_hidden_from_conversation: true },
      },
    ]);
    const exU = extractFinalizedMessages(rawUnique);
    assert.equal(exU.messages.length, 3);
    assert.equal(exU.skippedHiddenDuplicateNodes, 0);
  });

  await check('keeps historically frozen in_progress node before a later user turn', () => {
    const raw = buildRaw('conv-3', 'Sample Chat', [
      { id: 'u1', role: 'user', text: 'turn 1' },
      { id: 'a1', role: 'assistant', text: 'interrupted earlier reply', status: 'in_progress' },
      { id: 'u2', role: 'user', text: 'turn 2' },
      { id: 'a2', role: 'assistant', text: 'finalized reply 2', status: 'finished_successfully' },
    ]);
    const ex = extractFinalizedMessages(raw);
    assert.equal(ex.messages.length, 4);
    assert.equal(ex.hasUnfinalizedTail, false);
    assert.equal(ex.frozenHistoricalNonTerminal, 1);
  });

  console.log('=== 2. Safe reconciliation (Case A, Case B, Case C & pinned-memory alignment) tests ===');
  const ts1 = '2026-01-15T10:00:00.000Z';
  const ts2 = '2026-01-15T10:00:10.000Z';
  const ts2Dup = '2026-01-15T10:00:30.000Z';

  await check('Case A: reconciles truncated tail with verified chatgpt_message_id + strict prefix', () => {
    const stored = [
      { id: 'r0', role: 'user', content: 'hi', timestamp: ts1, metadata: { chatgpt_message_id: 'u1' } },
      { id: 'r1', role: 'assistant', content: 'partial', timestamp: ts2, metadata: { chatgpt_message_id: 'a1' } },
    ];
    const live = [
      { role: 'user', content: 'hi', timestamp: ts1, _meta: { chatgptMessageId: 'u1', isFinalized: true } },
      { role: 'assistant', content: 'partial completed full text', timestamp: ts2, _meta: { chatgptMessageId: 'a1', isFinalized: true } },
    ];
    const plan = evaluateSyncPlan(stored, live, { convId: 'c1' });
    assert.equal(plan.action, 'reconcile_tail');
    assert.deepEqual(plan.expectedTailIds, ['r1']);
    assert.equal(plan.reconcileEvidence.evidence, 'chatgpt_message_id+strict_prefix');
  });

  await check('Case B: detects zero-loss duplicate-suffix tail and plans drop + append', () => {
    const stored = [
      { id: 'r0', role: 'user', content: 'hi', timestamp: ts1 },
      { id: 'r1', role: 'assistant', content: 'Intro.\n<card>status</card>', timestamp: ts2 },
      { id: 'r2', role: 'assistant', content: '<card>status</card>', timestamp: ts2Dup },
    ];
    const live = [
      { role: 'user', content: 'hi', timestamp: ts1, _meta: { chatgptMessageId: 'u1', isFinalized: true } },
      { role: 'assistant', content: 'Intro.\n<card>status</card>', timestamp: ts2, _meta: { chatgptMessageId: 'a1', isFinalized: true } },
      { role: 'user', content: 'next turn', timestamp: '2026-01-15T10:02:00.000Z', _meta: { chatgptMessageId: 'u2', isFinalized: true } },
    ];
    const plan = evaluateSyncPlan(stored, live, { convId: 'c2' });
    assert.equal(plan.action, 'reconcile_drop_duplicate_and_append');
    assert.deepEqual(plan.expectedTailIds, ['r2']);
    assert.equal(plan.replacementHead.content, 'next turn');
  });

  await check('Case B aligned: embedded memory-pinned duplicate suffix aligns cleanly for future appends', () => {
    const stored = [
      { id: 'r0', role: 'user', content: 'hi', timestamp: ts1 },
      { id: 'r1', role: 'assistant', content: 'Intro.\n<card>status</card>', timestamp: ts2 },
      { id: 'r2', role: 'assistant', content: '<card>status</card>', timestamp: ts2Dup },
      { id: 'r3', role: 'user', content: 'next turn', timestamp: '2026-01-15T10:02:00.000Z' },
    ];
    const liveSame = [
      { role: 'user', content: 'hi', timestamp: ts1, _meta: { chatgptMessageId: 'u1', isFinalized: true } },
      { role: 'assistant', content: 'Intro.\n<card>status</card>', timestamp: ts2, _meta: { chatgptMessageId: 'a1', isFinalized: true } },
      { role: 'user', content: 'next turn', timestamp: '2026-01-15T10:02:00.000Z', _meta: { chatgptMessageId: 'u2', isFinalized: true } },
    ];
    const a = alignStoredToLive(stored, liveSame);
    assert.equal(a.alignedAllStored, true);
    assert.deepEqual(a.pinnedDuplicateIndices, [2]);
    assert.equal(evaluateSyncPlan(stored, liveSame, { convId: 'c2' }).action, 'unchanged');

    const liveMore = [...liveSame, { role: 'assistant', content: 'reply 2', timestamp: '2026-01-15T10:02:10.000Z', _meta: { chatgptMessageId: 'a2', isFinalized: true } }];
    const planMore = evaluateSyncPlan(stored, liveMore, { convId: 'c2' });
    assert.equal(planMore.action, 'append');
    assert.equal(planMore.suffix[0].content, 'reply 2');
  });

  await check('Case C: regenerated reply or edited earlier prompt archives historical branch first', () => {
    const stored = [
      { id: 'r0', role: 'user', content: 'hi', timestamp: ts1, metadata: { chatgpt_message_id: 'u1' } },
      { id: 'r1', role: 'assistant', content: 'Original response over twenty characters', timestamp: ts2, metadata: { chatgpt_message_id: 'a1-old' } },
    ];
    const liveRegen = [
      { role: 'user', content: 'hi', timestamp: ts1, _meta: { chatgptMessageId: 'u1', isFinalized: true } },
      { role: 'assistant', content: 'Original response over twenty characters regenerated!', timestamp: ts2, _meta: { chatgptMessageId: 'a1-regen', isFinalized: true } },
    ];
    const plan = evaluateSyncPlan(stored, liveRegen, { convId: 'c4' });
    assert.equal(plan.action, 'archive_branch_and_reconcile');
    assert.equal(plan.divergenceReason, 'chatgpt_message_id_mismatch');
    assert.deepEqual(plan.expectedTailIds, ['r1']);
  });

  console.log('=== 3. Offline mock end-to-end sync (Cases A, B, B-memory-pinned, C, C-memory-pinned) ===');
  await check('mock Case B memory-linked tail falls back to append_past_pinned_duplicate and repeats as unchanged', async () => {
    const id = '11111111-1111-4111-8111-111111111111';
    const tid = `chatgpt-${id}`;
    const { reqNmem, store } = createMockNmem({ memoryLinkedThreads: new Set([tid]) });
    await reqNmem('/threads/import', {
      thread_id: tid,
      space_id: 'default',
      source: 'chatgpt',
      title: 'Mock Pinned Dup',
      messages: [
        { role: 'user', content: 'q1', timestamp: ts1 },
        { role: 'assistant', content: 'Full answer.\n<card>status</card>', timestamp: ts2 },
        { role: 'assistant', content: '<card>status</card>', timestamp: ts2Dup },
      ],
    });
    const liveRaw = buildRaw(id, 'Mock Pinned Dup', [
      { id: 'u1', role: 'user', text: 'q1', create_time: Date.parse(ts1) / 1000 },
      { id: 'a1', role: 'assistant', text: 'Full answer.\n<card>status</card>', create_time: Date.parse(ts2) / 1000 },
      { id: 'u2', role: 'user', text: 'q2', create_time: Date.parse('2026-01-15T10:02:00.000Z') / 1000 },
      { id: 'a2', role: 'assistant', text: 'a2', create_time: Date.parse('2026-01-15T10:02:05.000Z') / 1000 },
    ]);
    const r1 = await syncOneConversation({ id, fetchDetail: async () => ({ data: liveRaw, bytes: 300 }), reqNmem });
    assert.equal(r1.action, 'append_past_pinned_duplicate');
    assert.equal(r1.written, 2);
    assert.equal(store.get(tid).messages.length, 5);

    const r2 = await syncOneConversation({ id, fetchDetail: async () => ({ data: liveRaw, bytes: 300 }), reqNmem });
    assert.equal(r2.action, 'unchanged');
    assert.equal(r2.written, 0);
  });

  await check('mock Case C archives full branch BEFORE reconciling canonical; memory-linked falls back to active thread', async () => {
    const id = '22222222-2222-4222-8222-222222222222';
    const tid = `chatgpt-${id}`;
    const { reqNmem, store } = createMockNmem();
    await reqNmem('/threads/import', {
      thread_id: tid,
      space_id: 'default',
      source: 'chatgpt',
      title: 'Mock Branch',
      messages: [
        { role: 'user', content: 'original q', timestamp: ts1 },
        { role: 'assistant', content: 'original a', timestamp: ts2 },
      ],
    });
    const editedRaw = buildRaw(id, 'Mock Branch', [
      { id: 'u1-ed', role: 'user', text: 'edited q', create_time: Date.parse(ts1) / 1000 },
      { id: 'a1-ed', role: 'assistant', text: 'edited a', create_time: Date.parse(ts2) / 1000 },
    ]);
    const r = await syncOneConversation({ id, fetchDetail: async () => ({ data: editedRaw, bytes: 250 }), reqNmem });
    assert.equal(r.action, 'archive_branch_and_reconcile');
    assert.equal(store.get(r.branchArchive.archiveThreadId).messages[0].content, 'original q');
    assert.equal(store.get(tid).messages[0].content, 'edited q');

    // Now simulate memory-linked canonical thread on another edit
    const id2 = '33333333-3333-4333-8333-333333333333';
    const tid2 = `chatgpt-${id2}`;
    const mock2 = createMockNmem({ memoryLinkedThreads: new Set([tid2]) });
    await mock2.reqNmem('/threads/import', {
      thread_id: tid2,
      space_id: 'default',
      source: 'chatgpt',
      title: 'Mock Memory Linked',
      messages: [
        { role: 'user', content: 'q', timestamp: ts1 },
        { role: 'assistant', content: 'truncated streaming prefix over 20 chars', timestamp: ts2 },
      ],
    });
    const finalRaw = buildRaw(id2, 'Mock Memory Linked', [
      { id: 'u1', role: 'user', text: 'q', create_time: Date.parse(ts1) / 1000 },
      { id: 'a1', role: 'assistant', text: 'truncated streaming prefix over 20 chars finalized!', create_time: Date.parse(ts2) / 1000 },
    ]);
    const r2 = await syncOneConversation({ id: id2, fetchDetail: async () => ({ data: finalRaw, bytes: 250 }), reqNmem: mock2.reqNmem });
    assert.equal(r2.action, 'sync_active_branch_thread');
    assert.equal(r2.activeBranchThreadId, `${tid2}-active`);
    assert.equal(mock2.store.get(tid2).messages[1].content, 'truncated streaming prefix over 20 chars');
    assert.equal(mock2.store.get(r2.activeBranchThreadId).messages[1].content, 'truncated streaming prefix over 20 chars finalized!');

    // Subsequent turn on the same memory-linked chat appends cleanly to the SAME -active thread
    const nextRaw = buildRaw(id2, 'Mock Memory Linked', [
      { id: 'u1', role: 'user', text: 'q', create_time: Date.parse(ts1) / 1000 },
      { id: 'a1', role: 'assistant', text: 'truncated streaming prefix over 20 chars finalized!', create_time: Date.parse(ts2) / 1000 },
      { id: 'u2', role: 'user', text: 'follow-up', create_time: Date.parse('2026-01-15T10:03:00.000Z') / 1000 },
    ]);
    const r3 = await syncOneConversation({ id: id2, fetchDetail: async () => ({ data: nextRaw, bytes: 280 }), reqNmem: mock2.reqNmem });
    assert.equal(r3.action, 'sync_active_branch_thread');
    assert.equal(r3.activeBranchThreadId, `${tid2}-active`);
    assert.equal(r3.written, 1);
    assert.equal(mock2.store.get(`${tid2}-active`).messages.length, 3);
  });

  console.log('=== 3b. Local archive sink, atomic writes, lockfile, and dual-destination partial failure retry ===');
  await check('archive sink writes lossless raw + cleaned JSON + LaTeX MD + INDEX.md and dedups repeats', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'cg-arch-test-'));
    try {
      const id = '44444444-4444-4444-8444-444444444444';
      const raw = buildRaw(id, 'Math & Code Test', [
        { id: 'u1', role: 'user', text: 'Show formula', create_time: Date.parse('2026-01-15T10:00:00Z') / 1000 },
        { id: 'a1', role: 'assistant', text: 'Inline \\(x^2\\) and block:\n\\[a + b = c\\]', create_time: Date.parse('2026-01-15T10:00:05Z') / 1000 },
      ]);
      raw.create_time = Date.parse('2026-01-15T10:00:00Z') / 1000;
      raw.update_time = Date.parse('2026-01-15T10:00:05Z') / 1000;
      const rawText = JSON.stringify(raw);

      const w1 = await writeConversationToArchive({ archiveDir: dir, raw, rawText });
      assert.equal(w1.action, 'created');
      assert.equal(w1.indexDirty, true);
      assert.equal(w1.date, '2026-01-15');
      const md = await readFile(w1.mdPath, 'utf8');
      assert.ok(md.includes('$x^2$'));
      assert.ok(md.includes('$$\na + b = c\n$$'));
      const rawSaved = await readFile(w1.rawPath, 'utf8');
      assert.equal(rawSaved, rawText);

      const idx = await regenerateArchiveIndex(dir);
      assert.equal(idx.files, 1);
      assert.equal(idx.uniqueConversations, 1);
      assert.equal(idx.totalMessages, 2);

      // Exact repeat -> skipped_no_change
      const w2 = await writeConversationToArchive({ archiveDir: dir, raw, rawText });
      assert.equal(w2.action, 'skipped_no_change');
      assert.equal(w2.indexDirty, false);
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });

  await check('advisory archive lock blocks concurrent writer and recovers stale dead-PID lock', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'cg-lock-test-'));
    try {
      const l1 = await acquireArchiveLock(dir);
      await assert.rejects(() => acquireArchiveLock(dir), /holds archive lock/);
      await l1.release();

      // Simulate stale lock from non-existent PID
      await writeFile(join(dir, '.chatgpt-sync.lock'), JSON.stringify({ pid: 999999999, started_at: '2020-01-01T00:00:00Z' }));
      const l2 = await acquireArchiveLock(dir);
      await l2.release();
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });

  await check('dual-destination single fetch: partial Nowledge failure holds cursor, retry is idempotent', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'cg-dual-test-'));
    try {
      const id = '55555555-5555-4555-8555-555555555555';
      const raw = buildRaw(id, 'Dual Sink Retry Test', [
        { id: 'u1', role: 'user', text: 'hello dual', create_time: Date.parse('2026-01-15T10:00:00Z') / 1000 },
        { id: 'a1', role: 'assistant', text: 'world dual', create_time: Date.parse('2026-01-15T10:00:05Z') / 1000 },
      ]);
      raw.create_time = Date.parse('2026-01-15T10:00:00Z') / 1000;
      raw.update_time = Date.parse('2026-01-15T10:00:05Z') / 1000;
      const rawText = JSON.stringify(raw);

      let fetches = 0;
      const fetchDetail = async () => {
        fetches++;
        return { data: raw, text: rawText, bytes: rawText.length };
      };

      // Attempt 1: Archive succeeds, Nowledge fails -> overall error, cursor NOT advanced
      const failNmem = async () => { throw new Error('ECONNREFUSED'); };
      const r1 = await syncOneConversation({
        id,
        listUpdateTime: '2026-01-15T10:00:05.000Z',
        archiveDir: dir,
        fetchDetail,
        reqNmem: failNmem,
      });
      assert.equal(fetches, 1);
      assert.equal(r1.archive.action, 'created');
      assert.equal(r1.action, 'error');
      const c1 = computeNextCursorState({
        existingCursor: { version: 1, cursor_utc: '2026-01-15T09:00:00.000Z', synced_update_times: {}, pending_retry_ids: {} },
        runSnapshotUtc: '2026-01-15T10:05:00.000Z',
        results: [r1],
        dryRun: false,
      });
      assert.equal(c1.cursorAdvanced, false);
      assert.equal(c1.state.pending_retry_ids[id].reason, 'error');

      // Attempt 2: Nowledge recovers -> Archive dedups (skipped_no_change), Nowledge creates, cursor advances!
      const { reqNmem } = createMockNmem();
      const r2 = await syncOneConversation({
        id,
        listUpdateTime: '2026-01-15T10:00:05.000Z',
        archiveDir: dir,
        fetchDetail,
        reqNmem,
      });
      assert.equal(fetches, 2);
      assert.equal(r2.archive.action, 'skipped_no_change');
      assert.equal(r2.action, 'create');
      assert.equal(r2.written, 2);
      const c2 = computeNextCursorState({
        existingCursor: c1.state,
        runSnapshotUtc: '2026-01-15T10:06:00.000Z',
        results: [r2],
        dryRun: false,
      });
      assert.equal(c2.cursorAdvanced, true);
      assert.equal(c2.pendingRetryCount, 0);
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });

  console.log('=== 4. Pagination, synthetic bootstrap, config & durable cursor tests ===');
  await check('paginates past bogus total until oldestOnPage < cutoff', async () => {
    const pages = {
      0: { total: 1, items: [{ id: 'c3', title: '3', update_time: '2026-01-15T10:03:00Z' }, { id: 'c2', title: '2', update_time: '2026-01-15T10:02:00Z' }] },
      100: { total: 1, items: [{ id: 'c1', title: '1', update_time: '2026-01-15T10:01:00Z' }, { id: 'c0', title: '0', update_time: '2026-01-15T09:00:00Z' }] },
    };
    const res = await listChangedConversations(async (offset) => pages[offset] || { items: [] }, Date.parse('2026-01-15T10:00:30Z'));
    assert.equal(res.pagesFetched, 2);
    assert.deepEqual(res.items.map((x) => x.id), ['c1', 'c2', 'c3']);
  });

  await check('bootstraps safely from synthetic routine MEMORY.md + archive/checkpoint files (min watermark)', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'cg-sync-test-'));
    try {
      const memPath = join(dir, 'MEMORY.md');
      const cpPath = join(dir, 'checkpoint.json');
      const archDir = join(dir, 'archive');
      const dayJson = join(archDir, '2026-01-15', 'json');
      await mkdir(dayJson, { recursive: true });
      await writeFile(memPath, '# Routine\n\n## last_run_utc\n\n2026-01-15T10:00:00Z\n');
      await writeFile(cpPath, JSON.stringify({ version: 1, verified: { 'conv-a': 'hash1' } }));
      await writeFile(join(dayJson, 'sample.json'), JSON.stringify({ conversation_id: 'conv-a', update_time: Date.parse('2026-01-15T10:05:00Z') / 1000 }));

      const boot = await resolveBootstrapCutoff({
        existingCursor: null,
        nowMs: Date.parse('2026-01-15T12:00:00Z'),
        routineMemoryPath: memPath,
        archiveDir: archDir,
        scheduledCheckpointPath: cpPath,
      });
      assert.equal(boot.cutoffUtc, '2026-01-15T10:00:00Z');
      assert.ok(boot.source.includes('min('));

      const fallback = await resolveBootstrapCutoff({
        existingCursor: null,
        nowMs: Date.parse('2026-01-15T12:00:00Z'),
      });
      assert.equal(fallback.source, 'bootstrap:24h-fallback');
      assert.equal(fallback.cutoffUtc, '2026-01-14T12:00:00.000Z');
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });

  await check('loads local config file & saves/reloads durable cursor atomically without advancing on errors', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'cg-sync-cfg-'));
    try {
      const cfgPath = join(dir, 'config.json');
      const cursorPath = join(dir, 'cursor.json');
      await writeFile(cfgPath, JSON.stringify({ cursorPath, nmemApiUrl: 'http://127.0.0.1:14242' }));
      const cfg = await loadRuntimeConfig(cfgPath);
      assert.equal(cfg.cursorPath, cursorPath);

      const errNext = computeNextCursorState({
        existingCursor: { version: 1, cursor_utc: '2026-01-15T10:00:00.000Z', synced_update_times: {}, pending_retry_ids: {} },
        runSnapshotUtc: '2026-01-15T11:00:00.000Z',
        results: [{ id: 'bad1', listUpdateTime: '2026-01-15T10:30:00.000Z', action: 'error', error: 'HTTP 502' }],
        dryRun: false,
      });
      assert.equal(errNext.cursorAdvanced, false);
      await saveCursorFile(cursorPath, errNext.state);
      const loaded = await loadCursorFile(cursorPath);
      assert.equal(loaded.cursor_utc, '2026-01-15T10:00:00.000Z');
      assert.equal(loaded.pending_retry_ids.bad1.reason, 'error');
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });

  await check('parses --version/-V flags and defaults tokenCachePath outside world-readable /tmp', async () => {
    assert.equal(parseArgs(['--version']).version, true);
    assert.equal(parseArgs(['-V']).version, true);
    const prev = process.env.CHATGPT_TOKEN_CACHE;
    delete process.env.CHATGPT_TOKEN_CACHE;
    try {
      const cfg = await loadRuntimeConfig(join(tmpdir(), 'nonexistent-chatgpt-sync-config.json'));
      assert.ok(!cfg.tokenCachePath.startsWith('/tmp/'), `Expected non-/tmp default, got ${cfg.tokenCachePath}`);
    } finally {
      if (prev !== undefined) process.env.CHATGPT_TOKEN_CACHE = prev;
    }
  });

  if (LIVE_MODE) {
    console.log('=== 5. Live Nowledge Mem integration tests (temporary synthetic threads, auto-cleaned) ===');
    const reqNmem = createNmemClient(NMEM_ORIGIN);
    const synUuid = '00000000-0000-4000-8000-000000000005';
    const synTid = `chatgpt-${synUuid}`;
    const createdArchiveTids = [];
    try {
      await fetch(`${NMEM_ORIGIN}/threads/${synTid}?space_id=default`, { method: 'DELETE' });
      await check('live: duplicate-suffix drop + append + archive-first branch reconcile + stale optimistic lock 400', async () => {
        await reqNmem('/threads/import', {
          thread_id: synTid,
          space_id: 'default',
          source: 'chatgpt',
          title: 'Synthetic Live Test',
          messages: [
            { role: 'user', content: 'run job', timestamp: ts1 },
            { role: 'assistant', content: 'Dispatched.\n<card>status</card>', timestamp: ts2 },
            { role: 'assistant', content: '<card>status</card>', timestamp: ts2Dup },
          ],
        });
        const liveRaw = buildRaw(synUuid, 'Synthetic Live Test', [
          { id: 'u1', role: 'user', text: 'run job', create_time: Date.parse(ts1) / 1000 },
          { id: 'a1', role: 'assistant', text: 'Dispatched.\n<card>status</card>', create_time: Date.parse(ts2) / 1000 },
          { id: 'u2', role: 'user', text: 'done?', create_time: Date.parse('2026-01-15T10:02:00.000Z') / 1000 },
          { id: 'a2', role: 'assistant', text: 'Done.', create_time: Date.parse('2026-01-15T10:02:05.000Z') / 1000 },
        ]);
        const r1 = await syncOneConversation({ id: synUuid, fetchDetail: async () => ({ data: liveRaw, bytes: 300 }), reqNmem });
        assert.equal(r1.action, 'reconcile_drop_duplicate_and_append');
        assert.equal(r1.totalMessages, 4);

        const editedRaw = buildRaw(synUuid, 'Synthetic Live Test', [
          { id: 'u1', role: 'user', text: 'run job', create_time: Date.parse(ts1) / 1000 },
          { id: 'a1', role: 'assistant', text: 'Dispatched.\n<card>status</card>', create_time: Date.parse(ts2) / 1000 },
          { id: 'u2-ed', role: 'user', text: 'edited follow-up', create_time: Date.parse('2026-01-15T10:03:00.000Z') / 1000 },
          { id: 'a2-ed', role: 'assistant', text: 'new reply', create_time: Date.parse('2026-01-15T10:03:05.000Z') / 1000 },
        ]);
        const r2 = await syncOneConversation({ id: synUuid, fetchDetail: async () => ({ data: editedRaw, bytes: 320 }), reqNmem });
        assert.equal(r2.action, 'archive_branch_and_reconcile');
        createdArchiveTids.push(r2.branchArchive.archiveThreadId);
        const archived = await readNmemMessages(r2.branchArchive.archiveThreadId, reqNmem);
        assert.equal(archived[2].content, 'done?');

        const staleRes = await fetch(`${NMEM_ORIGIN}/threads/${synTid}/reconcile-tail`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ matched_count: 3, messages: [{ role: 'assistant', content: 'x' }], expected_tail_ids: ['stale_id'] }),
        });
        assert.equal(staleRes.status, 400);
      });
    } finally {
      await fetch(`${NMEM_ORIGIN}/threads/${synTid}?space_id=default`, { method: 'DELETE' });
      for (const atid of createdArchiveTids) {
        await fetch(`${NMEM_ORIGIN}/threads/${atid}?space_id=default`, { method: 'DELETE' });
      }
    }
  }

  console.log(`\nALL ${passed} TESTS PASSED.`);
}

runTests().catch((e) => {
  console.error('TEST FAILED:', e);
  process.exitCode = 1;
});

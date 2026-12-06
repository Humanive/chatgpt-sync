#!/usr/bin/env node
// On-demand incremental ChatGPT -> Nowledge Mem sync (zero external deps, Node 24+).
// Default no-argument invocation syncs ALL new/updated conversations since the last
// successful sync (bootstrapping safely from optional scheduled archive/checkpoint
// evidence or 24h fallback; never performs a full historical import).
//
// Safety & zero-loss conflict resolution invariants:
// 1. Finalized-prefix extraction:
//    - Stops before any unfinalized assistant message in the active turn so an
//      unfinished message is never skipped while appending later ones.
//    - Skips ChatGPT's ephemeral `is_visually_hidden_from_conversation` leaf nodes
//      ONLY when proven to be an exact byte-suffix of the immediately preceding
//      exported assistant message (zero information loss).
// 2. Evidence-based tail reconciliation (all use `expected_tail_ids` optimistic lock):
//    - Case A (truncated streaming tail): verified same-message identity
//      (`chatgpt_message_id` or legacy >=20 chars + timestamp <=2s) + strict prefix
//      growth -> `reconcile_tail` / `reconcile_and_append`.
//    - Case B (dropped ephemeral duplicate-suffix leaf): stored[tailIdx] is an
//      assistant message whose entire content is verbatim an exact suffix of
//      stored[tailIdx-1] (also assistant, within 0..120s) -> zero-loss drop via
//      `reconcile_drop_duplicate_tail` / `reconcile_drop_duplicate_and_append`, or
//      `append_past_pinned_duplicate` if Nowledge Mem protects memory-linked tails.
//    - Case C (genuine branch divergence — edited prompt/turn or regenerated reply):
//      NEVER blindly overwrites. Deterministically archives the full stored branch
//      to `chatgpt-<uuid>-branch-<hash12>` and verifies readback FIRST, then
//      reconciles canonical `chatgpt-<uuid>` from `firstDiff` with optimistic lock,
//      or syncs a companion `chatgpt-<uuid>-active-<hash12>` if the canonical tail
//      is immutable due to linked memories.
// 3. Durable cursor with 5s overlap + `pending_retry_ids`; never advances `cursor_utc`
//    past errors or unfinalized streaming tails.

import { createDecipheriv, createHash, pbkdf2Sync } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { copyFile, mkdir, mkdtemp, readdir, readFile, rename, rm, stat, writeFile } from 'node:fs/promises';
import { homedir, tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { fileURLToPath } from 'node:url';
import {
  acquireArchiveLock,
  regenerateArchiveIndex,
  writeConversationToArchive,
} from './archive.mjs';

const DEFAULT_CONFIG_PATH = join(homedir(), '.config', 'chatgpt-sync', 'config.json');
const DEFAULT_CURSOR_PATH = join(homedir(), '.cache', 'chatgpt-to-nmem', 'cursor.json');
const DEFAULT_TOKEN_CACHE_PATH = join(homedir(), '.cache', 'chatgpt-sync', 'token');
const DEFAULT_NMEM_ORIGIN = 'http://127.0.0.1:14242';
const UA =
  'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36';
const EXCLUDED_TYPES = new Set(['thoughts', 'reasoning_recap', 'tether_browsing_display', 'execution_output']);
const TERMINAL_STATUSES = new Set(['finished_successfully', 'finished_partial_completion']);
const LEGACY_PREFIX_MIN_CHARS = 20;
const TIMESTAMP_MATCH_TOLERANCE_MS = 2_000;
const DUPLICATE_SUFFIX_MAX_DELTA_MS = 120_000;
const CURSOR_OVERLAP_MS = 5_000;
const COLD_START_FALLBACK_MS = 24 * 60 * 60 * 1000;
const BOOTSTRAP_MAX_AGE_MS = 30 * 24 * 60 * 60 * 1000;
const MAX_LIST_PAGES = 200;
const IMPORT_CHUNK_SIZE = 200;

const sha256 = (v) => createHash('sha256').update(JSON.stringify(v)).digest('hex');

function expandHome(p) {
  if (typeof p !== 'string' || !p) return null;
  if (p === '~') return homedir();
  if (p.startsWith('~/')) return join(homedir(), p.slice(2));
  return p;
}

export async function loadRuntimeConfig(configPath = process.env.CHATGPT_SYNC_CONFIG || DEFAULT_CONFIG_PATH) {
  let fileCfg = {};
  try {
    const raw = await readFile(expandHome(configPath), 'utf8');
    const parsed = JSON.parse(raw);
    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) fileCfg = parsed;
  } catch (e) {
    if (e.code !== 'ENOENT') throw new Error(`Invalid local config at ${configPath}: ${e.message}`);
  }
  return {
    configPath: expandHome(configPath),
    nmemOrigin: process.env.NMEM_API_URL || fileCfg.nmemApiUrl || DEFAULT_NMEM_ORIGIN,
    tokenCachePath: expandHome(process.env.CHATGPT_TOKEN_CACHE || fileCfg.tokenCachePath || DEFAULT_TOKEN_CACHE_PATH),
    cursorPath: expandHome(process.env.CHATGPT_SYNC_CURSOR || fileCfg.cursorPath || DEFAULT_CURSOR_PATH),
    routineMemoryPath: expandHome(process.env.CHATGPT_SYNC_ROUTINE_MEMORY || fileCfg.routineMemoryPath || null),
    archiveDir: expandHome(process.env.CHATGPT_SYNC_ARCHIVE_DIR || fileCfg.archiveDir || null),
    scheduledCheckpointPath: expandHome(
      process.env.CHATGPT_SYNC_SCHEDULED_CHECKPOINT || fileCfg.scheduledCheckpointPath || null
    ),
  };
}

export function isTerminalStatus(status) {
  return !status || TERMINAL_STATUSES.has(status);
}

function extractTextFromContent(c) {
  const ct = c?.content_type || 'unknown';
  if (EXCLUDED_TYPES.has(ct)) return { ct, text: null, excluded: true };
  let text;
  if (ct === 'text') {
    text = (c.parts || []).filter((p) => typeof p === 'string').join('');
  } else if (ct === 'multimodal_text') {
    text = (c.parts || []).map((p) => (typeof p === 'string' ? p : '[附件/图片]')).join('');
  } else if (ct === 'code') {
    text = c.text != null ? String(c.text) : '';
  } else if (typeof c.text === 'string') {
    text = c.text;
  } else if (Array.isArray(c.parts)) {
    const ts = c.parts.filter((p) => typeof p === 'string');
    if (ts.length > 0) text = ts.join('');
  }
  return { ct, text: typeof text === 'string' ? text : '', excluded: false };
}

/**
 * Extract finalized user/assistant messages from raw ChatGPT conversation JSON.
 *
 * - Walks current_node -> parent -> root, reverses to chronological order.
 * - Historically frozen non-terminal assistant nodes before a later `user` turn
 *   are kept for archive parity.
 * - In the active/trailing turn (at or after the last `user` message), stops the
 *   finalized prefix BEFORE the first non-terminal assistant node so an unfinished
 *   message is NEVER skipped while appending later messages after it.
 * - Skips ChatGPT's ephemeral `is_visually_hidden_from_conversation` assistant
 *   node ONLY when its text is verbatim an exact suffix of the immediately
 *   preceding exported assistant message (verified zero information loss).
 */
export function extractFinalizedMessages(raw) {
  const mapping = raw.mapping || {};
  const current = raw.current_node;
  if (!current || !mapping[current]) {
    throw new Error(`Missing current_node for ${raw.conversation_id || 'unknown'}`);
  }

  const chain = [];
  let cursor = current;
  const seen = new Set();
  while (cursor && !seen.has(cursor)) {
    seen.add(cursor);
    const node = mapping[cursor];
    if (!node) break;
    if (node.message) chain.push(node.message);
    cursor = node.parent;
  }
  chain.reverse();

  let lastUserChainIdx = -1;
  for (let i = 0; i < chain.length; i++) {
    if (chain[i].author?.role === 'user') lastUserChainIdx = i;
  }

  const messages = [];
  let hasUnfinalizedTail = false;
  let unfinalizedTailStatus = null;
  let heldBackMessages = 0;
  let frozenHistoricalNonTerminal = 0;
  let skippedHiddenDuplicateNodes = 0;

  for (let i = 0; i < chain.length; i++) {
    const m = chain[i];
    const role = m.author?.role;
    const status = m.status || null;
    const inActiveTurn = i >= lastUserChainIdx;

    if (role === 'assistant' && !isTerminalStatus(status)) {
      if (inActiveTurn) {
        hasUnfinalizedTail = true;
        unfinalizedTailStatus = status;
        for (let j = i; j < chain.length; j++) {
          const mj = chain[j];
          const rj = mj.author?.role;
          if (rj !== 'user' && rj !== 'assistant') continue;
          const { text, excluded } = extractTextFromContent(mj.content || {});
          if (!excluded && text && text.trim()) heldBackMessages++;
        }
        break;
      } else {
        frozenHistoricalNonTerminal++;
      }
    }

    if (role !== 'user' && role !== 'assistant') continue;
    const { text, excluded } = extractTextFromContent(m.content || {});
    if (excluded || !text || !text.trim()) continue;

    if (
      role === 'assistant' &&
      m.metadata?.is_visually_hidden_from_conversation === true &&
      messages.length > 0 &&
      messages[messages.length - 1].role === 'assistant' &&
      messages[messages.length - 1].content.endsWith(text)
    ) {
      skippedHiddenDuplicateNodes++;
      continue;
    }

    messages.push({
      role,
      content: text,
      ...(Number.isFinite(m.create_time) ? { timestamp: new Date(m.create_time * 1000).toISOString() } : {}),
      ...(typeof m.id === 'string' && m.id ? { metadata: { chatgpt_message_id: m.id } } : {}),
      _meta: {
        chatgptMessageId: typeof m.id === 'string' && m.id ? m.id : null,
        status: status || 'finished_successfully',
        isFinalized: isTerminalStatus(status) || !inActiveTurn,
      },
    });
  }

  return {
    messages,
    hasUnfinalizedTail,
    unfinalizedTailStatus,
    heldBackMessages,
    frozenHistoricalNonTerminal,
    skippedHiddenDuplicateNodes,
  };
}

export function stripInternalMeta(msg) {
  const { _meta, ...payload } = msg;
  return payload;
}

export const isStrictPrefix = (a, b) =>
  a.length <= b.length && a.every((m, i) => m.role === b[i].role && m.content === b[i].content);

function parseIsoMs(v) {
  if (typeof v !== 'string' || !v) return null;
  const ms = Date.parse(v);
  return Number.isFinite(ms) ? ms : null;
}

function isVerifiedDuplicateSuffixAt(stored, idx) {
  if (!stored || idx < 1 || idx >= stored.length) return null;
  const prev = stored[idx - 1];
  const curr = stored[idx];
  if (prev.role !== 'assistant' || curr.role !== 'assistant') return null;
  if (!curr.content || !prev.content || curr.content.length >= prev.content.length) return null;
  if (!prev.content.endsWith(curr.content)) return null;

  const prevTsMs = parseIsoMs(prev.timestamp);
  const currTsMs = parseIsoMs(curr.timestamp);
  const dtMs = prevTsMs != null && currTsMs != null ? currTsMs - prevTsMs : null;
  if (dtMs != null && (dtMs < -TIMESTAMP_MATCH_TOLERANCE_MS || dtMs > DUPLICATE_SUFFIX_MAX_DELTA_MS)) {
    return null;
  }

  return {
    index: idx,
    remoteId: curr.id || curr.message_id || null,
    evidence: {
      evidence: 'exact_verbatim_suffix_of_prev_assistant',
      index: idx,
      prevChars: prev.content.length,
      duplicateTailChars: curr.content.length,
      dtMs,
    },
  };
}

function isVerifiedDuplicateSuffixTail(stored) {
  if (!stored || stored.length < 2) return null;
  const res = isVerifiedDuplicateSuffixAt(stored, stored.length - 1);
  if (!res || !res.remoteId) return null;
  return {
    tailIdx: res.index,
    remoteTailId: res.remoteId,
    evidence: res.evidence,
  };
}

/**
 * Align stored Nowledge Mem messages against live finalized messages, allowing
 * verified verbatim duplicate-suffix assistant messages (pinned in place when
 * linked to distilled Memories) to be transparently skipped without losing sync.
 */
export function alignStoredToLive(stored, live) {
  let si = 0;
  let li = 0;
  const pinnedDuplicateIndices = [];
  while (si < stored.length && li < live.length) {
    if (stored[si].role === live[li].role && stored[si].content === live[li].content) {
      si++;
      li++;
      continue;
    }
    const dup = isVerifiedDuplicateSuffixAt(stored, si);
    if (dup) {
      pinnedDuplicateIndices.push(si);
      si++;
      continue;
    }
    break;
  }
  if (si === stored.length - 1 && li === live.length && isVerifiedDuplicateSuffixAt(stored, si)) {
    pinnedDuplicateIndices.push(si);
    si++;
  }
  return {
    alignedAllStored: si === stored.length,
    matchedStoredCount: si,
    matchedLiveCount: li,
    pinnedDuplicateIndices,
  };
}

function isMemoryLinkedReconcileError(err) {
  return err?.status === 400 && /already linked to memories/i.test(err?.message || '');
}

/**
 * Plan safe sync action comparing stored Nowledge Mem messages vs live finalized
 * messages.
 */
export function evaluateSyncPlan(stored, live, { convId = null, allowBranchArchive = true } = {}) {
  if (!live.length) return { action: 'empty', conflictReason: null };
  if (!stored || stored.length === 0) {
    return { action: 'create', suffix: live, conflictReason: null };
  }
  if (isStrictPrefix(stored, live)) {
    if (stored.length === live.length) {
      return { action: 'unchanged', conflictReason: null };
    }
    return { action: 'append', suffix: live.slice(stored.length), conflictReason: null };
  }

  const aligned = alignStoredToLive(stored, live);
  if (
    aligned.alignedAllStored &&
    aligned.pinnedDuplicateIndices.length > 0 &&
    !aligned.pinnedDuplicateIndices.includes(stored.length - 1)
  ) {
    if (aligned.matchedLiveCount === live.length) {
      return {
        action: 'unchanged',
        pinnedDuplicateIndices: aligned.pinnedDuplicateIndices,
        conflictReason: null,
      };
    }
    return {
      action: 'append',
      suffix: live.slice(aligned.matchedLiveCount),
      pinnedDuplicateIndices: aligned.pinnedDuplicateIndices,
      conflictReason: null,
    };
  }

  let firstDiff = 0;
  const minLen = Math.min(stored.length, live.length);
  while (
    firstDiff < minLen &&
    stored[firstDiff].role === live[firstDiff].role &&
    stored[firstDiff].content === live[firstDiff].content
  ) {
    firstDiff++;
  }

  // Case B: single trailing stored message is a verbatim duplicate suffix of stored[tailIdx - 1].
  if (firstDiff === stored.length - 1) {
    const dup = isVerifiedDuplicateSuffixTail(stored);
    if (dup && live.length >= dup.tailIdx) {
      const replacementMessages = live.slice(dup.tailIdx);
      return {
        action:
          replacementMessages.length > 0
            ? 'reconcile_drop_duplicate_and_append'
            : 'reconcile_drop_duplicate_tail',
        tailIdx: dup.tailIdx,
        expectedTailIds: [dup.remoteTailId],
        replacementHead: replacementMessages.length > 0 ? replacementMessages[0] : null,
        suffix: replacementMessages.length > 1 ? replacementMessages.slice(1) : [],
        reconcileEvidence: dup.evidence,
        conflictReason: null,
      };
    }
  }

  if (isStrictPrefix(live, stored)) {
    return { action: 'unchanged', conflictReason: null };
  }

  // Case A: single trailing stored message is a verified truncated streaming prefix of live[tailIdx].
  let conflictReason = `earlier_message_mismatch_at_${firstDiff}`;
  if (stored.length <= live.length && firstDiff === stored.length - 1) {
    const tailIdx = stored.length - 1;
    const sTail = stored[tailIdx];
    const lTail = live[tailIdx];
    if (sTail.role !== 'assistant' || lTail.role !== 'assistant') {
      conflictReason = 'tail_not_assistant';
    } else if (lTail._meta && !lTail._meta.isFinalized) {
      conflictReason = 'live_tail_not_finalized';
    } else if (
      !sTail.content ||
      lTail.content.length <= sTail.content.length ||
      !lTail.content.startsWith(sTail.content)
    ) {
      conflictReason = 'tail_not_strict_prefix_growth';
    } else {
      const storedMsgId = sTail.metadata?.chatgpt_message_id || null;
      const liveMsgId = lTail._meta?.chatgptMessageId || lTail.metadata?.chatgpt_message_id || null;
      const storedTsMs = parseIsoMs(sTail.timestamp);
      const liveTsMs = parseIsoMs(lTail.timestamp);
      const tsDiffMs = storedTsMs != null && liveTsMs != null ? Math.abs(storedTsMs - liveTsMs) : null;

      let evidence = null;
      if (storedMsgId) {
        if (!liveMsgId || storedMsgId !== liveMsgId) {
          conflictReason = 'chatgpt_message_id_mismatch';
        } else if (tsDiffMs != null && tsDiffMs > TIMESTAMP_MATCH_TOLERANCE_MS) {
          conflictReason = 'timestamp_mismatch_despite_id';
        } else {
          evidence = 'chatgpt_message_id+strict_prefix';
        }
      } else {
        if (tsDiffMs == null) {
          conflictReason = 'missing_timestamp_for_legacy_tail';
        } else if (tsDiffMs > TIMESTAMP_MATCH_TOLERANCE_MS) {
          conflictReason = 'timestamp_mismatch_regenerated';
        } else if (sTail.content.length < LEGACY_PREFIX_MIN_CHARS) {
          conflictReason = 'legacy_prefix_too_short';
        } else {
          evidence = 'timestamp_match+strict_prefix_ge20';
        }
      }

      if (evidence) {
        const remoteTailId = sTail.id || sTail.message_id || null;
        if (!remoteTailId) {
          return { action: 'conflict', conflictReason: 'missing_remote_tail_id_for_optimistic_lock' };
        }
        const suffix = live.slice(stored.length);
        return {
          action: suffix.length > 0 ? 'reconcile_and_append' : 'reconcile_tail',
          tailIdx,
          expectedTailIds: [remoteTailId],
          replacementHead: lTail,
          suffix,
          reconcileEvidence: {
            evidence,
            index: tailIdx,
            previousChars: sTail.content.length,
            finalChars: lTail.content.length,
            tsDiffMs,
          },
          conflictReason: null,
        };
      }
    }
  } else if (stored.length > live.length && firstDiff === live.length) {
    conflictReason = 'live_shorter_and_diverged';
  }

  // Case C: Genuine branch divergence -> archive full stored branch first, then reconcile canonical.
  if (!allowBranchArchive) {
    return { action: 'conflict', conflictReason };
  }

  const tailToReplace = stored.slice(firstDiff);
  const expectedTailIds = tailToReplace.map((m) => m.id || m.message_id || null);
  if (!tailToReplace.length || expectedTailIds.some((x) => !x)) {
    return { action: 'conflict', conflictReason: 'missing_remote_tail_id_for_optimistic_lock' };
  }

  const branchHash = sha256(stored.map((m) => [m.role, m.content])).slice(0, 12);
  const archiveThreadId = convId ? `chatgpt-${convId}-branch-${branchHash}` : `branch-${branchHash}`;
  const replacementMessages = live.slice(firstDiff);

  return {
    action: 'archive_branch_and_reconcile',
    firstDiff,
    branchHash,
    archiveThreadId,
    expectedTailIds,
    replacementHead: replacementMessages.length > 0 ? replacementMessages[0] : null,
    suffix: replacementMessages.length > 1 ? replacementMessages.slice(1) : [],
    divergenceReason: conflictReason,
    archivedMessageCount: stored.length,
    replacedTailCount: tailToReplace.length,
    conflictReason: null,
  };
}

function parseJwtExp(token) {
  try {
    const part = token.split('.')[1];
    if (!part) return 0;
    const claims = JSON.parse(Buffer.from(part, 'base64url').toString('utf8'));
    return Number(claims.exp) || 0;
  } catch {
    return 0;
  }
}

async function readCachedToken(tokenCachePath) {
  try {
    const tok = (await readFile(tokenCachePath, 'utf8')).trim();
    if (!tok) return null;
    const exp = parseJwtExp(tok);
    if (exp && exp > Math.floor(Date.now() / 1000) + 300) return tok;
  } catch {}
  return null;
}

async function decryptChromiumCookies(dbSourcePath, keychainService) {
  const dir = await mkdtemp(join(tmpdir(), 'cg-ck-'));
  try {
    const dbCopy = join(dir, 'Cookies');
    await copyFile(dbSourcePath, dbCopy);
    const pw = execFileSync('security', ['find-generic-password', '-w', '-s', keychainService], {
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'ignore'],
    }).trim();
    const key = pbkdf2Sync(Buffer.from(pw, 'utf8'), Buffer.from('saltysalt', 'utf8'), 1003, 16, 'sha1');
    const iv = Buffer.alloc(16, 0x20);

    const db = new DatabaseSync(dbCopy, { readOnly: true });
    const rows = db
      .prepare("SELECT host_key, name, encrypted_value FROM cookies WHERE host_key IN ('chatgpt.com', '.chatgpt.com')")
      .all();
    db.close();

    const jar = new Map();
    for (const row of rows) {
      const enc = row.encrypted_value;
      if (!enc || enc.length <= 3) continue;
      const buf = Buffer.from(enc);
      const body = buf.subarray(0, 3).toString('ascii') === 'v10' ? buf.subarray(3) : buf;
      let pt;
      try {
        const decipher = createDecipheriv('aes-128-cbc', key, iv);
        pt = Buffer.concat([decipher.update(body), decipher.final()]);
      } catch {
        continue;
      }
      if (pt.subarray(0, 3).toString('ascii') === 'v10') pt = pt.subarray(3);
      if (pt.length <= 32) continue;
      const val = pt.subarray(32).toString('utf8');
      if (!val) continue;

      const m = row.name.match(/^(.*)\.(\d+)$/);
      if (m) {
        const base = m[1];
        const idx = Number(m[2]);
        if (!jar.has(base) || !(jar.get(base) instanceof Map)) jar.set(base, new Map());
        jar.get(base).set(idx, val);
      } else {
        jar.set(row.name, val);
      }
    }

    const parts = [];
    for (const [name, v] of jar.entries()) {
      if (v instanceof Map) {
        const joined = [...v.entries()]
          .sort((a, b) => a[0] - b[0])
          .map((e) => e[1])
          .join('');
        parts.push(`${name}=${joined}`);
      } else {
        parts.push(`${name}=${v}`);
      }
    }
    return parts.join('; ');
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

async function fetchFreshToken() {
  const candidates = [
    {
      name: 'Aside',
      db: join(homedir(), 'Library/Application Support/Aside/Default/Cookies'),
      service: 'Aside Safe Storage',
    },
    {
      name: 'Chrome',
      db: join(homedir(), 'Library/Application Support/Google/Chrome/Default/Cookies'),
      service: 'Chrome Safe Storage',
    },
  ];
  let lastErr;
  for (const src of candidates) {
    try {
      const cookieHeader = await decryptChromiumCookies(src.db, src.service);
      if (!cookieHeader) continue;
      const res = await fetch('https://chatgpt.com/api/auth/session', {
        headers: { 'User-Agent': UA, Cookie: cookieHeader, Accept: 'application/json' },
        signal: AbortSignal.timeout(20_000),
      });
      if (!res.ok) throw new Error(`/api/auth/session HTTP ${res.status}`);
      const data = await res.json();
      if (!data.accessToken) throw new Error('no accessToken in session response');
      return { token: data.accessToken, source: `${src.name} cookie -> /api/auth/session` };
    } catch (e) {
      lastErr = e;
    }
  }
  throw lastErr || new Error('Unable to acquire ChatGPT access token');
}

async function getToken(forceRefresh, tokenCachePath) {
  const t0 = performance.now();
  if (!forceRefresh) {
    const envTok = (process.env.CHATGPT_ACCESS_TOKEN || '').trim();
    if (envTok) return { token: envTok, source: 'env:CHATGPT_ACCESS_TOKEN', ms: Math.round(performance.now() - t0) };
    const cached = await readCachedToken(tokenCachePath);
    if (cached) return { token: cached, source: 'cached-jwt', ms: Math.round(performance.now() - t0) };
  }
  const fresh = await fetchFreshToken();
  return { token: fresh.token, source: fresh.source, ms: Math.round(performance.now() - t0) };
}

async function cgFetchJson(url, token) {
  const res = await fetch(url, {
    headers: {
      Authorization: `Bearer ${token}`,
      'User-Agent': UA,
      Accept: 'application/json',
    },
    signal: AbortSignal.timeout(45_000),
  });
  if (!res.ok) {
    const err = new Error(`ChatGPT HTTP ${res.status} for ${url}`);
    err.status = res.status;
    throw err;
  }
  const text = await res.text();
  return { data: JSON.parse(text), text, bytes: Buffer.byteLength(text, 'utf8') };
}

async function cgFetchWithRetry(url, authRef, tokenCachePath) {
  try {
    return await cgFetchJson(url, authRef.current.token);
  } catch (e) {
    if (e.status === 401 && authRef.current.source === 'cached-jwt') {
      authRef.current = await getToken(true, tokenCachePath);
      return await cgFetchJson(url, authRef.current.token);
    }
    throw e;
  }
}

export function createNmemClient(origin = DEFAULT_NMEM_ORIGIN) {
  return async function nmemRequest(route, body) {
    const res = await fetch(origin + route, {
      redirect: 'error',
      signal: AbortSignal.timeout(body ? 120_000 : 15_000),
      ...(body ? { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) } : {}),
    });
    if (res.status === 404 && !body) return null;
    if (!res.ok) {
      let detail = '';
      try {
        const txt = await res.text();
        detail = txt ? `: ${txt.slice(0, 200)}` : '';
      } catch {}
      const err = new Error(`Nowledge Mem HTTP ${res.status} on ${route}${detail}`);
      err.status = res.status;
      throw err;
    }
    return res.json();
  };
}

export async function readNmemMessages(threadId, reqFn = createNmemClient()) {
  const messages = [];
  const limit = 200;
  for (let offset = 0; ; offset += limit) {
    const body = await reqFn(
      `/threads/${threadId}?space_id=default&identity_namespace=public&require_unique_identity=true&limit=${limit}&offset=${offset}`
    );
    if (!body && offset === 0) return null;
    if (
      body?.identity_is_unique !== true ||
      body.thread?.thread_id !== threadId ||
      body.thread?.space_id !== 'default' ||
      body.thread?.source?.toLowerCase() !== 'chatgpt' ||
      !Array.isArray(body.messages) ||
      !Number.isInteger(body.total_messages)
    ) {
      throw new Error(`Thread identity check failed for ${threadId}`);
    }
    messages.push(...body.messages);
    if (messages.length === body.total_messages) return messages;
    if (body.messages.length !== limit || messages.length > body.total_messages) {
      throw new Error(`Inconsistent pagination for ${threadId}`);
    }
  }
}

async function importInChunks({ threadId, title, messages, startExpectedCount, metadata = null, reqNmem }) {
  let expected = startExpectedCount;
  let totalWritten = 0;
  for (let offset = 0; offset < messages.length; offset += IMPORT_CHUNK_SIZE) {
    const chunk = messages.slice(offset, offset + IMPORT_CHUNK_SIZE);
    const chunkHash = sha256(chunk.map(({ role, content }) => [role, content]));
    const body = {
      thread_id: threadId,
      space_id: 'default',
      source: 'chatgpt',
      title,
      messages: chunk,
      ...(metadata && expected === 0 ? { metadata } : {}),
      ...(expected > 0
        ? {
            expected_message_count: expected,
            idempotency_key: sha256([threadId, expected, chunkHash]),
          }
        : {}),
    };
    const imp = await reqNmem('/threads/import', body);
    if (!imp.success || imp.failed_count !== 0 || imp.results?.[0]?.thread_id !== threadId) {
      throw new Error(`Import chunk failed for ${threadId} at offset ${offset}`);
    }
    expected += chunk.length;
    totalWritten += chunk.length;
  }
  return totalWritten;
}

async function ensureBranchArchive({
  archiveThreadId,
  canonicalThreadId,
  title,
  stored,
  firstDiff,
  divergenceReason,
  branchHash,
  reqNmem,
}) {
  const existing = await readNmemMessages(archiveThreadId, reqNmem);
  const archivePayload = stored.map((m) => ({
    role: m.role,
    content: m.content,
    ...(m.timestamp ? { timestamp: m.timestamp } : {}),
    ...(m.metadata?.chatgpt_message_id ? { metadata: { chatgpt_message_id: m.metadata.chatgpt_message_id } } : {}),
  }));

  if (existing && existing.length === archivePayload.length && isStrictPrefix(existing, archivePayload)) {
    return { alreadyExisted: true, archivedMessages: existing.length };
  }
  if (existing) {
    throw new Error(`Archive thread ${archiveThreadId} already exists with unexpected content`);
  }

  const archiveTitle = `${title} [Archived Branch ${branchHash.slice(0, 8)}]`;
  await importInChunks({
    threadId: archiveThreadId,
    title: archiveTitle,
    messages: archivePayload,
    startExpectedCount: 0,
    metadata: {
      canonical_thread_id: canonicalThreadId,
      diverged_at_index: firstDiff,
      divergence_reason: divergenceReason,
      branch_hash: branchHash,
      archived_at: new Date().toISOString(),
    },
    reqNmem,
  });

  const verify = await readNmemMessages(archiveThreadId, reqNmem);
  if (!verify || verify.length !== archivePayload.length || !isStrictPrefix(verify, archivePayload)) {
    throw new Error(`Archive readback verification failed for ${archiveThreadId}`);
  }
  return { alreadyExisted: false, archivedMessages: verify.length };
}

export async function loadCursorFile(cursorPath) {
  try {
    const raw = await readFile(cursorPath, 'utf8');
    const state = JSON.parse(raw);
    if (
      state.version !== 1 ||
      typeof state.synced_update_times !== 'object' ||
      Array.isArray(state.synced_update_times)
    ) {
      throw new Error(`Invalid cursor schema in ${cursorPath}`);
    }
    if (
      !state.pending_retry_ids ||
      typeof state.pending_retry_ids !== 'object' ||
      Array.isArray(state.pending_retry_ids)
    ) {
      state.pending_retry_ids = {};
    }
    return state;
  } catch (e) {
    if (e.code === 'ENOENT') return null;
    throw e;
  }
}

export async function saveCursorFile(cursorPath, state) {
  await mkdir(dirname(cursorPath), { recursive: true, mode: 0o700 });
  const tmp = `${cursorPath}.${process.pid}.tmp`;
  await writeFile(tmp, JSON.stringify(state, null, 2) + '\n', { mode: 0o600 });
  await rename(tmp, cursorPath);
}

async function readRoutineLastRunUtc(memoryPath) {
  if (!memoryPath) return null;
  try {
    const txt = await readFile(memoryPath, 'utf8');
    const m = txt.match(/##\s+last_run_utc\s+([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z)/);
    if (m && Number.isFinite(Date.parse(m[1]))) return m[1];
  } catch {}
  return null;
}

async function readLatestVerifiedArchiveUtc(archiveDir, checkpointPath) {
  if (!archiveDir || !checkpointPath) return null;
  try {
    const cp = JSON.parse(await readFile(checkpointPath, 'utf8'));
    const verified = cp?.verified;
    if (!verified || typeof verified !== 'object') return null;

    const entries = await readdir(archiveDir, { withFileTypes: true });
    const dayDirs = entries
      .filter((e) => e.isDirectory() && /^\d{4}-\d{2}-\d{2}$/.test(e.name))
      .map((e) => e.name)
      .sort()
      .reverse()
      .slice(0, 3);

    let maxVerifiedSec = 0;
    for (const day of dayDirs) {
      const jsonDir = join(archiveDir, day, 'json');
      let files;
      try {
        files = await readdir(jsonDir, { withFileTypes: true });
      } catch {
        continue;
      }
      for (const f of files) {
        if (!f.isFile() || !f.name.endsWith('.json')) continue;
        try {
          const snap = JSON.parse(await readFile(join(jsonDir, f.name), 'utf8'));
          if (snap?.conversation_id && verified[snap.conversation_id] && Number.isFinite(snap.update_time)) {
            if (snap.update_time > maxVerifiedSec) maxVerifiedSec = snap.update_time;
          }
        } catch {}
      }
      if (maxVerifiedSec > 0) break;
    }
    if (maxVerifiedSec > 0) return new Date(maxVerifiedSec * 1000).toISOString();
  } catch {}
  return null;
}

export async function resolveBootstrapCutoff({
  existingCursor,
  nowMs = Date.now(),
  routineMemoryPath = null,
  archiveDir = null,
  scheduledCheckpointPath = null,
} = {}) {
  if (existingCursor?.cursor_utc && Number.isFinite(Date.parse(existingCursor.cursor_utc))) {
    return { cutoffUtc: existingCursor.cursor_utc, source: 'cursor-file' };
  }

  const candidates = [];
  const routineUtc = await readRoutineLastRunUtc(routineMemoryPath);
  if (routineUtc) {
    const ms = Date.parse(routineUtc);
    if (ms <= nowMs && nowMs - ms <= BOOTSTRAP_MAX_AGE_MS) {
      candidates.push({ ms, utc: routineUtc, source: 'bootstrap:routine-last_run_utc' });
    }
  }
  const verifiedUtc = await readLatestVerifiedArchiveUtc(archiveDir, scheduledCheckpointPath);
  if (verifiedUtc) {
    const ms = Date.parse(verifiedUtc);
    if (ms <= nowMs && nowMs - ms <= BOOTSTRAP_MAX_AGE_MS) {
      candidates.push({ ms, utc: verifiedUtc, source: 'bootstrap:scheduled-checkpoint-archive' });
    }
  }

  if (candidates.length > 0) {
    candidates.sort((a, b) => a.ms - b.ms);
    return {
      cutoffUtc: candidates[0].utc,
      source:
        candidates.length > 1
          ? `bootstrap:min(${candidates.map((c) => c.source.replace('bootstrap:', '')).join(',')})`
          : candidates[0].source,
      evidence: candidates.map((c) => ({ source: c.source, utc: c.utc })),
    };
  }

  return {
    cutoffUtc: new Date(nowMs - COLD_START_FALLBACK_MS).toISOString(),
    source: 'bootstrap:24h-fallback',
  };
}

export async function listChangedConversations(fetchPage, cutoffMs) {
  const collected = [];
  const seenIds = new Set();
  let pagesFetched = 0;
  const pageSize = 100;

  for (let offset = 0; pagesFetched < MAX_LIST_PAGES; offset += pageSize) {
    const page = await fetchPage(offset, pageSize);
    pagesFetched++;
    const items = page.items || [];
    if (offset === 0 && items.length === 0) {
      throw new Error('Empty conversation list on page 0 (likely auth issue)');
    }
    if (items.length === 0) break;

    let oldestOnPageMs = Infinity;
    for (const it of items) {
      const utMs = Date.parse(it.update_time);
      if (Number.isFinite(utMs) && utMs < oldestOnPageMs) oldestOnPageMs = utMs;
      if (seenIds.has(it.id)) continue;
      seenIds.add(it.id);
      if (Number.isFinite(utMs) && utMs >= cutoffMs) {
        collected.push({ id: it.id, title: it.title || '', update_time: it.update_time, update_ms: utMs });
      }
    }

    if (oldestOnPageMs < cutoffMs) break;
  }

  collected.sort((a, b) => a.update_ms - b.update_ms);
  return { items: collected, pagesFetched };
}

const CLEAN_SYNC_ACTIONS = new Set([
  'create',
  'append',
  'reconcile_tail',
  'reconcile_and_append',
  'reconcile_drop_duplicate_tail',
  'reconcile_drop_duplicate_and_append',
  'append_past_pinned_duplicate',
  'archive_branch_and_reconcile',
  'sync_active_branch_thread',
  'unchanged',
  'empty',
]);

export function computeNextCursorState({
  existingCursor,
  runSnapshotUtc,
  results,
  dryRun,
  indexFailed = false,
}) {
  const nowIso = new Date().toISOString();
  const prevSynced = { ...(existingCursor?.synced_update_times || {}) };
  const pendingRetry = { ...(existingCursor?.pending_retry_ids || {}) };

  let errorCount = 0;
  let earliestUnfinalizedMs = Infinity;

  for (const r of results) {
    if (r.action === 'error') {
      errorCount++;
      pendingRetry[r.id] = {
        reason: 'error',
        error: r.error || 'unknown',
        update_time: r.listUpdateTime || pendingRetry[r.id]?.update_time || null,
        first_seen_at: pendingRetry[r.id]?.first_seen_at || nowIso,
        last_attempt_at: nowIso,
      };
      delete prevSynced[r.id];
      continue;
    }

    if (r.action === 'conflict') {
      pendingRetry[r.id] = {
        reason: 'conflict',
        conflictReason: r.conflictReason || 'branch_conflict',
        update_time: r.listUpdateTime || pendingRetry[r.id]?.update_time || null,
        first_seen_at: pendingRetry[r.id]?.first_seen_at || nowIso,
        last_attempt_at: nowIso,
      };
      delete prevSynced[r.id];
      continue;
    }

    if (r.hasUnfinalizedTail) {
      const utMs = r.listUpdateTime ? Date.parse(r.listUpdateTime) : Date.now();
      if (Number.isFinite(utMs) && utMs < earliestUnfinalizedMs) earliestUnfinalizedMs = utMs;
      pendingRetry[r.id] = {
        reason: 'unfinalized_tail',
        status: r.unfinalizedTailStatus || 'in_progress',
        update_time: r.listUpdateTime || pendingRetry[r.id]?.update_time || null,
        first_seen_at: pendingRetry[r.id]?.first_seen_at || nowIso,
        last_attempt_at: nowIso,
      };
      delete prevSynced[r.id];
      continue;
    }

    delete pendingRetry[r.id];
    if (!dryRun && r.listUpdateTime && CLEAN_SYNC_ACTIONS.has(r.action)) {
      prevSynced[r.id] = r.listUpdateTime;
    }
  }

  const entries = Object.entries(prevSynced);
  if (entries.length > 500) {
    entries.sort((a, b) => Date.parse(b[1]) - Date.parse(a[1]));
  }
  const trimmedSynced = Object.fromEntries(entries.slice(0, 500));

  const prevCursorUtc = existingCursor?.cursor_utc || null;
  let nextCursorUtc = prevCursorUtc;
  let cursorAdvanced = false;
  let cursorHoldReason = null;

  if (dryRun) {
    cursorHoldReason = 'dry_run';
  } else if (errorCount > 0 || indexFailed) {
    cursorHoldReason = indexFailed ? 'archive_index_error' : `errors:${errorCount}`;
  } else if (Number.isFinite(earliestUnfinalizedMs)) {
    const clampedUtc = new Date(earliestUnfinalizedMs - 1_000).toISOString();
    if (!prevCursorUtc || Date.parse(clampedUtc) > Date.parse(prevCursorUtc)) {
      nextCursorUtc = clampedUtc;
      cursorAdvanced = true;
    }
    cursorHoldReason = 'clamped_before_unfinalized_tail';
  } else {
    nextCursorUtc = runSnapshotUtc;
    cursorAdvanced = true;
  }

  return {
    state: {
      version: 1,
      cursor_utc: nextCursorUtc,
      updated_at: nowIso,
      synced_update_times: trimmedSynced,
      pending_retry_ids: pendingRetry,
    },
    cursorAdvanced,
    cursorHoldReason,
    errorCount,
    pendingRetryCount: Object.keys(pendingRetry).length,
  };
}

export async function syncOneConversation({
  id,
  listUpdateTime = null,
  fromPendingRetry = false,
  dryRun = false,
  archiveDir = null,
  fetchDetail,
  reqNmem = createNmemClient(),
}) {
  const threadId = `chatgpt-${id}`;
  const tDetail = performance.now();
  const detailRes = await fetchDetail(id);
  const detailMs = Math.round(performance.now() - tDetail);

  const raw = detailRes.data;
  const title = raw.title || '(Untitled)';

  // --- Destination 1: Local archive (raw JSON + cleaned JSON + rendered Markdown) ---
  let archiveResult = { action: 'disabled', indexDirty: false };
  let archiveError = null;
  let archiveMs = 0;
  if (archiveDir) {
    const tArchWrite = performance.now();
    try {
      archiveResult = await writeConversationToArchive({
        archiveDir,
        raw,
        rawText: detailRes.text,
        dryRun,
      });
    } catch (e) {
      archiveError = e.message;
      archiveResult = { action: 'error', error: e.message, indexDirty: false };
    }
    archiveMs = Math.round(performance.now() - tArchWrite);
  }

  // --- Destination 2: Local Nowledge Mem ---
  let nmemError = null;
  let extracted = null;
  let stored = null;
  let plan = null;
  let finalAction = 'error';
  let written = 0;
  let replaced = 0;
  let archiveInfo = null;
  let pinnedDuplicateFallback = null;
  let activeBranchThreadId = null;
  let extractMs = 0;
  let nmemReadMs = 0;
  let nmemArchiveMs = 0;
  let nmemReconcileMs = 0;
  let nmemImportMs = 0;
  let nmemVerifyMs = 0;

  try {
    const tExtract = performance.now();
    extracted = extractFinalizedMessages(raw);
    const messages = extracted.messages;
    extractMs = Math.round(performance.now() - tExtract);

    const tRead = performance.now();
    stored = await readNmemMessages(threadId, reqNmem);
    nmemReadMs = Math.round(performance.now() - tRead);

    plan = evaluateSyncPlan(stored, messages, { convId: id, allowBranchArchive: true });
    finalAction = plan.action;

    if (!dryRun) {
      if (plan.action === 'create' || plan.action === 'append') {
        const payloadMsgs = plan.suffix.map(stripInternalMeta);
        const tImp = performance.now();
        written = await importInChunks({
          threadId,
          title,
          messages: payloadMsgs,
          startExpectedCount: stored?.length ?? 0,
          reqNmem,
        });
        nmemImportMs = Math.round(performance.now() - tImp);
      } else if (
        plan.action === 'reconcile_tail' ||
        plan.action === 'reconcile_and_append' ||
        plan.action === 'reconcile_drop_duplicate_tail' ||
        plan.action === 'reconcile_drop_duplicate_and_append' ||
        plan.action === 'archive_branch_and_reconcile'
      ) {
        if (plan.action === 'archive_branch_and_reconcile') {
          const tArch = performance.now();
          archiveInfo = await ensureBranchArchive({
            archiveThreadId: plan.archiveThreadId,
            canonicalThreadId: threadId,
            title,
            stored,
            firstDiff: plan.firstDiff,
            divergenceReason: plan.divergenceReason,
            branchHash: plan.branchHash,
            reqNmem,
          });
          nmemArchiveMs = Math.round(performance.now() - tArch);
        }

        const matchedCount = plan.action === 'archive_branch_and_reconcile' ? plan.firstDiff : plan.tailIdx;
        const headPayload = plan.replacementHead ? [stripInternalMeta(plan.replacementHead)] : [];

        let reconcileBlockedByMemory = false;
        const tRec = performance.now();
        let rec = null;
        try {
          rec = await reqNmem(`/threads/${threadId}/reconcile-tail`, {
            matched_count: matchedCount,
            messages: headPayload,
            expected_tail_ids: plan.expectedTailIds,
          });
        } catch (e) {
          if (isMemoryLinkedReconcileError(e)) {
            reconcileBlockedByMemory = true;
          } else {
            throw e;
          }
        }
        nmemReconcileMs = Math.round(performance.now() - tRec);

        if (reconcileBlockedByMemory) {
          if (
            plan.action === 'reconcile_drop_duplicate_tail' ||
            plan.action === 'reconcile_drop_duplicate_and_append'
          ) {
            const toAppend = [
              ...(plan.replacementHead ? [stripInternalMeta(plan.replacementHead)] : []),
              ...plan.suffix.map(stripInternalMeta),
            ];
            if (toAppend.length > 0) {
              const tImp = performance.now();
              written = await importInChunks({
                threadId,
                title,
                messages: toAppend,
                startExpectedCount: stored.length,
                reqNmem,
              });
              nmemImportMs = Math.round(performance.now() - tImp);
            }
            finalAction = toAppend.length > 0 ? 'append_past_pinned_duplicate' : 'unchanged';
            pinnedDuplicateFallback = {
              reason: 'tail_linked_to_memories_preserved_in_place',
              pinnedIndex: plan.tailIdx,
            };
          } else {
            // Stable single companion thread per memory-linked canonical conversation so
            // subsequent turns append cleanly instead of creating new threads per turn.
            activeBranchThreadId = `chatgpt-${id}-active`;
            const existingActive = await readNmemMessages(activeBranchThreadId, reqNmem);
            const fullPayload = messages.map(stripInternalMeta);
            if (!existingActive) {
              const tImp = performance.now();
              written = await importInChunks({
                threadId: activeBranchThreadId,
                title: `${title} [Active Branch]`,
                messages: fullPayload,
                startExpectedCount: 0,
                metadata: {
                  canonical_thread_id: threadId,
                  reason: 'canonical_tail_linked_to_memories',
                },
                reqNmem,
              });
              nmemImportMs = Math.round(performance.now() - tImp);
            } else if (isStrictPrefix(existingActive, messages)) {
              if (existingActive.length < messages.length) {
                const tImp = performance.now();
                written = await importInChunks({
                  threadId: activeBranchThreadId,
                  title: `${title} [Active Branch]`,
                  messages: fullPayload.slice(existingActive.length),
                  startExpectedCount: existingActive.length,
                  reqNmem,
                });
                nmemImportMs = Math.round(performance.now() - tImp);
              }
            } else {
              const activePlan = evaluateSyncPlan(existingActive, messages, {
                convId: `${id}-active`,
                allowBranchArchive: true,
              });
              if (activePlan.action === 'reconcile_tail' || activePlan.action === 'reconcile_and_append') {
                const recAct = await reqNmem(`/threads/${activeBranchThreadId}/reconcile-tail`, {
                  matched_count: activePlan.tailIdx,
                  messages: [stripInternalMeta(activePlan.replacementHead)],
                  expected_tail_ids: activePlan.expectedTailIds,
                });
                if (!recAct.success) throw new Error(`Active branch reconcile failed for ${activeBranchThreadId}`);
                replaced = recAct.messages_replaced;
                written = 1;
                if (activePlan.suffix.length > 0) {
                  written += await importInChunks({
                    threadId: activeBranchThreadId,
                    title: `${title} [Active Branch]`,
                    messages: activePlan.suffix.map(stripInternalMeta),
                    startExpectedCount: existingActive.length,
                    reqNmem,
                  });
                }
              }
            }
            finalAction = 'sync_active_branch_thread';
          }
        } else {
          const expectedAfterRec = matchedCount + headPayload.length;
          if (
            !rec.success ||
            rec.messages_replaced !== plan.expectedTailIds.length ||
            rec.total_messages !== expectedAfterRec
          ) {
            throw new Error(
              `Tail reconciliation mismatch for ${threadId}: replaced=${rec.messages_replaced}, total=${rec.total_messages}, expected=${expectedAfterRec}`
            );
          }
          replaced = rec.messages_replaced;
          written += headPayload.length;

          if (plan.suffix.length > 0) {
            const suffixPayload = plan.suffix.map(stripInternalMeta);
            const tImp = performance.now();
            written += await importInChunks({
              threadId,
              title,
              messages: suffixPayload,
              startExpectedCount: expectedAfterRec,
              reqNmem,
            });
            nmemImportMs = Math.round(performance.now() - tImp);
          }
        }
      }

      if (
        [
          'create',
          'append',
          'reconcile_tail',
          'reconcile_and_append',
          'reconcile_drop_duplicate_tail',
          'reconcile_drop_duplicate_and_append',
          'append_past_pinned_duplicate',
          'archive_branch_and_reconcile',
          'sync_active_branch_thread',
        ].includes(finalAction)
      ) {
        const verifyTid = activeBranchThreadId || threadId;
        const tVer = performance.now();
        const readback = await readNmemMessages(verifyTid, reqNmem);
        nmemVerifyMs = Math.round(performance.now() - tVer);
        if (!readback) throw new Error(`Readback missing for ${verifyTid}`);
        const alignVerify = alignStoredToLive(readback, messages);
        if (!alignVerify.alignedAllStored || alignVerify.matchedLiveCount !== messages.length) {
          throw new Error(
            `Readback verification failed for ${verifyTid}: stored=${readback.length}, matchedStored=${alignVerify.matchedStoredCount}, matchedLive=${alignVerify.matchedLiveCount}, expectedLive=${messages.length}`
          );
        }
      }
    }
  } catch (e) {
    nmemError = e.message;
    finalAction = 'error';
  }

  const combinedErrors = [];
  if (archiveError) combinedErrors.push(`archive: ${archiveError}`);
  if (nmemError) combinedErrors.push(`nowledge: ${nmemError}`);
  const overallAction = combinedErrors.length > 0 ? 'error' : finalAction;

  return {
    id,
    threadId,
    title,
    listUpdateTime,
    ...(fromPendingRetry ? { fromPendingRetry: true } : {}),
    rawBytes: detailRes.bytes,
    totalMessages: extracted?.messages.length ?? 0,
    storedMessages: stored?.length ?? 0,
    action: overallAction,
    ...(combinedErrors.length > 0
      ? {
          error: combinedErrors.join(' | '),
          nowledgeAction: nmemError ? 'error' : finalAction,
        }
      : {}),
    archive: archiveResult,
    ...(plan?.conflictReason ? { conflictReason: plan.conflictReason } : {}),
    ...(plan?.reconcileEvidence ? { reconcileEvidence: plan.reconcileEvidence } : {}),
    ...(pinnedDuplicateFallback ? { pinnedDuplicateFallback } : {}),
    ...(plan?.pinnedDuplicateIndices?.length ? { pinnedDuplicateIndices: plan.pinnedDuplicateIndices } : {}),
    ...(activeBranchThreadId ? { activeBranchThreadId } : {}),
    ...(plan?.action === 'archive_branch_and_reconcile'
      ? {
          branchArchive: {
            archiveThreadId: plan.archiveThreadId,
            firstDiff: plan.firstDiff,
            divergenceReason: plan.divergenceReason,
            archivedMessages: plan.archivedMessageCount,
            replacedTailCount: plan.replacedTailCount,
            ...(archiveInfo ? { alreadyExisted: archiveInfo.alreadyExisted } : {}),
          },
        }
      : {}),
    hasUnfinalizedTail: extracted?.hasUnfinalizedTail ?? false,
    ...(extracted?.hasUnfinalizedTail
      ? {
          unfinalizedTailStatus: extracted.unfinalizedTailStatus,
          heldBackMessages: extracted.heldBackMessages,
        }
      : {}),
    ...(extracted?.skippedHiddenDuplicateNodes > 0
      ? { skippedHiddenDuplicateNodes: extracted.skippedHiddenDuplicateNodes }
      : {}),
    ...(extracted?.frozenHistoricalNonTerminal > 0
      ? { frozenHistoricalNonTerminal: extracted.frozenHistoricalNonTerminal }
      : {}),
    replaced: dryRun ? 0 : replaced,
    written: dryRun ? 0 : written,
    pending: (plan?.suffix?.length ?? 0) + (plan?.replacementHead ? 1 : 0),
    dryRun,
    timingsMs: { detailMs, archiveMs, extractMs, nmemReadMs, nmemArchiveMs, nmemReconcileMs, nmemImportMs, nmemVerifyMs },
  };
}

async function readCliVersion() {
  try {
    const pkgPath = fileURLToPath(new URL('../package.json', import.meta.url));
    const parsed = JSON.parse(await readFile(pkgPath, 'utf8'));
    return typeof parsed.version === 'string' && parsed.version ? parsed.version : '0.0.0';
  } catch {
    return '0.0.0';
  }
}

function printHelp() {
  console.log(`Usage: chatgpt-sync [options]

Default (no arguments):
  Incrementally sync ALL new/updated ChatGPT conversations since the last
  successful sync into local Nowledge Mem. On first run, bootstraps safely
  from optional scheduled archive/checkpoint evidence (or 24h fallback).
  Pending unfinished/conflicted/failed items are retried automatically.

Options:
  --dry-run             Inspect & plan without writing or advancing cursor
  --cursor <path>       Override cursor file path (default: ~/.cache/chatgpt-to-nmem/cursor.json)
  --config <path>       Override local JSON config path (default: ~/.config/chatgpt-sync/config.json)
  --refresh-auth        Force fresh local macOS Chromium session refresh via /api/auth/session
  -V, --version         Show CLI version
  -h, --help            Show this help`);
}

export function parseArgs(argv) {
  const opts = {
    cursorPath: null,
    configPath: null,
    dryRun: false,
    refreshAuth: false,
    version: false,
    help: false,
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === '-h' || a === '--help') {
      opts.help = true;
    } else if (a === '-V' || a === '--version') {
      opts.version = true;
    } else if (a === '--cursor') {
      opts.cursorPath = argv[++i] || '';
      if (!opts.cursorPath) throw new Error('Missing value for --cursor');
    } else if (a === '--config') {
      opts.configPath = argv[++i] || '';
      if (!opts.configPath) throw new Error('Missing value for --config');
    } else if (a === '--dry-run') {
      opts.dryRun = true;
    } else if (a === '--refresh-auth') {
      opts.refreshAuth = true;
    } else {
      throw new Error(`Unknown arg: ${a} (run with --help for usage)`);
    }
  }
  return opts;
}

async function main() {
  const tStart = performance.now();
  const opts = parseArgs(process.argv.slice(2));
  if (opts.version) {
    console.log(await readCliVersion());
    return;
  }
  if (opts.help) {
    printHelp();
    return;
  }

  const cfg = await loadRuntimeConfig(opts.configPath || undefined);
  const cursorPath = expandHome(opts.cursorPath) || cfg.cursorPath;
  const reqNmem = createNmemClient(cfg.nmemOrigin);

  const authRef = { current: await getToken(opts.refreshAuth, cfg.tokenCachePath) };
  const existingCursor = await loadCursorFile(cursorPath);
  const cutoffInfo = await resolveBootstrapCutoff({
    existingCursor,
    routineMemoryPath: cfg.routineMemoryPath,
    archiveDir: cfg.archiveDir,
    scheduledCheckpointPath: cfg.scheduledCheckpointPath,
  });
  const effectiveCutoffMs = Date.parse(cutoffInfo.cutoffUtc) - CURSOR_OVERLAP_MS;
  const runSnapshotUtc = new Date().toISOString();

  const tList = performance.now();
  const listed = await listChangedConversations(
    async (offset, limit) => {
      const r = await cgFetchWithRetry(
        `https://chatgpt.com/backend-api/conversations?offset=${offset}&limit=${limit}&order=updated`,
        authRef,
        cfg.tokenCachePath
      );
      return r.data;
    },
    effectiveCutoffMs
  );
  const listMs = Math.round(performance.now() - tList);

  const syncedMap = existingCursor?.synced_update_times || {};
  const pendingMap = existingCursor?.pending_retry_ids || {};
  const candidateMap = new Map();
  let skippedByCursorCache = 0;

  for (const it of listed.items) {
    const isPending = Boolean(pendingMap[it.id]);
    if (!isPending && syncedMap[it.id] === it.update_time) {
      skippedByCursorCache++;
      continue;
    }
    candidateMap.set(it.id, {
      id: it.id,
      update_time: it.update_time,
      update_ms: it.update_ms,
      fromPendingRetry: isPending,
    });
  }

  for (const [id, info] of Object.entries(pendingMap)) {
    if (!candidateMap.has(id)) {
      const ut = info?.update_time || null;
      candidateMap.set(id, {
        id,
        update_time: ut,
        update_ms: ut && Number.isFinite(Date.parse(ut)) ? Date.parse(ut) : 0,
        fromPendingRetry: true,
      });
    }
  }

  const targetItems = [...candidateMap.values()].sort((a, b) => a.update_ms - b.update_ms);

  const results = [];
  let hadFailure = false;
  let archiveIndexResult = null;
  let indexFailed = false;
  let lock = null;

  try {
    if (cfg.archiveDir && !opts.dryRun) {
      lock = await acquireArchiveLock(cfg.archiveDir);
    }

    for (const item of targetItems) {
      try {
        const res = await syncOneConversation({
          id: item.id,
          listUpdateTime: item.update_time,
          fromPendingRetry: item.fromPendingRetry,
          dryRun: opts.dryRun,
          archiveDir: cfg.archiveDir,
          fetchDetail: (id) =>
            cgFetchWithRetry(`https://chatgpt.com/backend-api/conversation/${id}`, authRef, cfg.tokenCachePath),
          reqNmem,
        });
        if (res.action === 'error') hadFailure = true;
        results.push(res);
      } catch (e) {
        hadFailure = true;
        results.push({
          id: item.id,
          threadId: `chatgpt-${item.id}`,
          listUpdateTime: item.update_time,
          ...(item.fromPendingRetry ? { fromPendingRetry: true } : {}),
          action: 'error',
          error: e.message,
        });
      }
    }

    if (cfg.archiveDir && !opts.dryRun) {
      let indexMissing = false;
      try {
        await stat(join(cfg.archiveDir, 'INDEX.md'));
      } catch {
        indexMissing = true;
      }
      const anyIndexDirty = results.some((r) => r.archive?.indexDirty);
      if (anyIndexDirty || indexMissing) {
        const tIdx = performance.now();
        try {
          const idx = await regenerateArchiveIndex(cfg.archiveDir);
          archiveIndexResult = { ...idx, regenerated: true, ms: Math.round(performance.now() - tIdx) };
        } catch (e) {
          indexFailed = true;
          hadFailure = true;
          archiveIndexResult = { regenerated: false, error: e.message };
        }
      } else {
        archiveIndexResult = { regenerated: false, reason: 'no_archive_changes' };
      }
    }

    const next = computeNextCursorState({
      existingCursor,
      runSnapshotUtc,
      results,
      dryRun: opts.dryRun,
      indexFailed,
    });
    if (!opts.dryRun) {
      await saveCursorFile(cursorPath, next.state);
    }

    const summary = {
      mode: 'incremental',
      auth: { source: authRef.current.source, ms: authRef.current.ms },
      listMs,
      pagesFetched: listed.pagesFetched,
      totalMs: Math.round(performance.now() - tStart),
      archive: cfg.archiveDir
        ? {
            enabled: true,
            dir: cfg.archiveDir,
            created: results.filter((r) => r.archive?.action === 'created').length,
            overwritten: results.filter((r) => r.archive?.action === 'overwritten').length,
            rawOnlyUpdated: results.filter((r) => r.archive?.action === 'raw_only_updated').length,
            skippedNoChange: results.filter((r) => r.archive?.action === 'skipped_no_change').length,
            errors: results.filter((r) => r.archive?.action === 'error').length,
            ...(archiveIndexResult ? { index: archiveIndexResult } : {}),
          }
        : { enabled: false },
      cursor: {
        path: cursorPath,
        previousCursorUtc: existingCursor?.cursor_utc || null,
        cutoffUsedUtc: cutoffInfo.cutoffUtc,
        cutoffSource: cutoffInfo.source,
        overlapMs: CURSOR_OVERLAP_MS,
        runSnapshotUtc,
        nextCursorUtc: next.state.cursor_utc,
        cursorAdvanced: next.cursorAdvanced,
        cursorHoldReason: next.cursorHoldReason,
        skippedByCursorCache,
        pendingRetryCount: next.pendingRetryCount,
        pendingRetryIds: Object.keys(next.state.pending_retry_ids),
      },
      counts: {
        processed: results.length,
        created: results.filter((r) => r.action === 'create').length,
        appended: results.filter((r) => r.action === 'append').length,
        reconciledStreamingTail: results.filter((r) => r.action === 'reconcile_tail' || r.action === 'reconcile_and_append').length,
        reconciledDuplicateTail: results.filter((r) => r.action === 'reconcile_drop_duplicate_tail' || r.action === 'reconcile_drop_duplicate_and_append').length,
        appendedPastPinnedDuplicate: results.filter((r) => r.action === 'append_past_pinned_duplicate').length,
        archivedAndReconciled: results.filter((r) => r.action === 'archive_branch_and_reconcile').length,
        syncedActiveBranch: results.filter((r) => r.action === 'sync_active_branch_thread').length,
        unchanged: results.filter((r) => r.action === 'unchanged').length,
        conflicts: results.filter((r) => r.action === 'conflict').length,
        errors: results.filter((r) => r.action === 'error').length,
        unfinalizedTails: results.filter((r) => r.hasUnfinalizedTail).length,
      },
      results,
    };

    console.log(JSON.stringify(summary, null, 2));
    if (hadFailure) {
      process.exitCode = 1;
    }
  } finally {
    if (lock) await lock.release();
  }
}

const isEntrypoint = process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1];
if (isEntrypoint) {
  main().catch((e) => {
    console.error(JSON.stringify({ error: e.message }));
    process.exitCode = 1;
  });
}

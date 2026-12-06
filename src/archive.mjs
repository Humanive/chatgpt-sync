// Local archive sink compatible with existing <YYYY-MM-DD>/{raw,json,md}/ + INDEX.md conventions.
// Preserves exact cleaned JSON schema, content_hash dedup, Markdown/LaTeX rendering,
// lossless raw source JSON, atomic temp+rename writes, advisory lockfile coordination,
// and post-write readback verification.

import { createHash, randomBytes } from 'node:crypto';
import { mkdir, open, readdir, readFile, rename, rm, stat, unlink, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

const KEEP_ROLES = new Set(['user', 'assistant', 'tool']);
const ROLE_LABEL = { user: '用户', assistant: 'ChatGPT', tool: '工具' };
const SPACING_RE = /^\\?\s*-?\d+(\.\d+)?\s*(pt|mm|cm|in|ex|em|mu)\s*$/;
const STALE_LOCK_MS = 10 * 60 * 1000;

function canonical(obj) {
  if (Array.isArray(obj)) return obj.map(canonical);
  if (obj && typeof obj === 'object') {
    const out = {};
    for (const k of Object.keys(obj).sort()) out[k] = canonical(obj[k]);
    return out;
  }
  return obj;
}

export function computeContentHash(title, messages) {
  return createHash('sha256').update(JSON.stringify(canonical({ title, messages }))).digest('hex');
}

function sha256Text(text) {
  return createHash('sha256').update(text, 'utf8').digest('hex');
}

function extractArchiveMessage(m) {
  const role = m.author?.role;
  if (!KEEP_ROLES.has(role)) return null;

  const c = m.content || {};
  const ct = c.content_type;
  const meta = m.metadata || {};
  const status = m.status && m.status !== 'finished_successfully' ? m.status : undefined;
  const finishDetails = m.finish_details && Object.keys(m.finish_details).length > 0 ? m.finish_details : undefined;

  const content_type = ct || 'unknown';
  let text, thoughts, attachments, citations, reasoning_title, tool_icons, language;

  if (ct === 'text') {
    text = (c.parts || []).filter((p) => typeof p === 'string').join('');
    if (meta.citations) citations = meta.citations;
  } else if (ct === 'multimodal_text') {
    const textParts = [];
    for (const p of c.parts || []) {
      textParts.push(typeof p === 'string' ? p : '[附件/图片]');
    }
    text = textParts.join('');
    if (meta.attachments && Array.isArray(meta.attachments)) {
      attachments = meta.attachments
        .map((a) => ({ name: a.name, size: a.size, mime_type: a.mime_type }))
        .filter((a) => a.name);
    }
    if (meta.citations) citations = meta.citations;
  } else if (ct === 'code') {
    text = c.text != null ? String(c.text) : '';
    if (c.language) language = c.language;
  } else if (ct === 'thoughts') {
    thoughts = (c.thoughts || [])
      .map((t) => ({ summary: t.summary || '', content: t.content || '' }))
      .filter((t) => t.summary || t.content);
  } else if (ct === 'reasoning_recap') {
    text = c.content || c.text || '';
  } else if (ct === 'tether_browsing_display') {
    text = c.result || c.summary || '';
  } else if (ct === 'execution_output') {
    text = c.text || c.aggregate_result?.final_expression_output || '';
  } else {
    if (typeof c.text === 'string') text = c.text;
    else if (Array.isArray(c.parts)) {
      const ts = c.parts.filter((p) => typeof p === 'string');
      if (ts.length > 0) text = ts.join('');
    }
  }

  if (Array.isArray(meta.tool_icons) && meta.tool_icons.length > 0) tool_icons = meta.tool_icons;
  if (typeof meta.reasoning_title === 'string' && meta.reasoning_title) reasoning_title = meta.reasoning_title;

  const hasText = typeof text === 'string' && text.length > 0;
  const hasThoughts = Array.isArray(thoughts) && thoughts.length > 0;
  if (!hasText && !hasThoughts) return null;

  const out = { id: m.id, role, create_time: m.create_time, content_type };
  if (text != null) out.text = text;
  if (thoughts) out.thoughts = thoughts;
  if (attachments && attachments.length > 0) out.attachments = attachments;
  if (citations && citations.length > 0) out.citations = citations;
  if (reasoning_title) out.reasoning_title = reasoning_title;
  if (tool_icons && tool_icons.length > 0) out.tool_icons = tool_icons;
  if (language) out.language = language;
  if (status) out.status = status;
  if (finishDetails) out.finish_details = finishDetails;
  return out;
}

export function cleanConversation(raw) {
  const id = raw.conversation_id;
  const title = raw.title || '(无标题)';
  const ct = raw.create_time;
  const ut = raw.update_time;
  const model_slug = raw.default_model_slug || null;
  const is_archived = !!raw.is_archived;
  const is_starred = raw.is_starred == null ? null : !!raw.is_starred;

  const mapping = raw.mapping || {};
  const current_node = raw.current_node;
  if (!current_node || !mapping[current_node]) {
    throw new Error(`conversation ${id}: no current_node ${current_node}`);
  }

  const chain = [];
  let cursor = current_node;
  const seen = new Set();
  while (cursor && !seen.has(cursor)) {
    seen.add(cursor);
    const node = mapping[cursor];
    if (!node) break;
    if (node.message) chain.push(node.message);
    cursor = node.parent;
  }
  chain.reverse();

  const messages = [];
  for (const m of chain) {
    const cleaned = extractArchiveMessage(m);
    if (cleaned) messages.push(cleaned);
  }

  const earliest = messages.length > 0 ? messages[0].create_time : ct;
  const latest = messages.length > 0 ? messages[messages.length - 1].create_time : ut;

  return {
    conversation_id: id,
    title,
    create_time: ct,
    update_time: ut,
    model_slug,
    is_archived,
    is_starred,
    message_count: messages.length,
    earliest_message_time: earliest,
    latest_message_time: latest,
    content_hash: computeContentHash(title, messages),
    messages,
  };
}

export function normalizeMath(text) {
  if (!text) return text;
  text = text.replace(/(?<!\\)\\\[([\s\S]+?)\\\]/g, (m, body) => {
    if (SPACING_RE.test(body)) return m;
    return `$$\n${body.trim()}\n$$`;
  });
  text = text.replace(/(?<![\]\\])\\\(([\s\S]+?)\\\)/g, (m, body) => {
    if (body.includes('://')) return m;
    return `$${body.trim()}$`;
  });
  text = text.replace(/\\\\\[([\s\S]+?)\\\\\]/g, (m, body) => {
    if (SPACING_RE.test(body)) return m;
    if (body.includes('://')) return m;
    if (!/\\[a-zA-Z]/.test(body)) return m;
    if (/^\s*\.\.\.\s*$/.test(body)) return m;
    return `$$\n${body.trim()}\n$$`;
  });
  text = text.replace(/(?<!\\)\\\$\$/g, '$$');
  return text;
}

function fmtBeijingDateTime(ts) {
  if (!ts) return '?';
  const d = new Date(ts * 1000);
  const mm = String(d.getUTCMinutes()).padStart(2, '0');
  const ss = String(d.getUTCSeconds()).padStart(2, '0');
  let dayShift = 0;
  let actualHH = d.getUTCHours() + 8;
  if (actualHH >= 24) {
    actualHH -= 24;
    dayShift = 1;
  }
  const dday = new Date(d);
  dday.setUTCDate(dday.getUTCDate() + dayShift);
  return `${dday.getUTCFullYear()}/${String(dday.getUTCMonth() + 1).padStart(2, '0')}/${String(dday.getUTCDate()).padStart(2, '0')} ${String(actualHH).padStart(2, '0')}:${mm}:${ss}`;
}

export function renderMd(cleaned) {
  const lines = [];
  lines.push(`# ${cleaned.title}`);
  lines.push('');
  lines.push(`> 对话导出 · 共 ${cleaned.message_count} 条消息 · ${cleaned.conversation_id}`);
  lines.push(`> 时间跨度：${fmtBeijingDateTime(cleaned.earliest_message_time)} 至 ${fmtBeijingDateTime(cleaned.latest_message_time)}（北京时间）`);
  lines.push('');
  lines.push('---');
  lines.push('');

  for (let i = 0; i < cleaned.messages.length; i++) {
    const m = cleaned.messages[i];
    const time = fmtBeijingDateTime(m.create_time);
    const label = ROLE_LABEL[m.role] || m.role;
    let block = '';

    if (m.content_type === 'thoughts') {
      block = `[未文本内容类型: thoughts]\n\n`;
      for (const t of m.thoughts || []) {
        const summary = normalizeMath(t.summary || '');
        const content = normalizeMath(t.content || '');
        if (summary) block += `**${summary}**\n\n`;
        if (content) block += `${content}\n\n`;
      }
    } else if (m.content_type === 'reasoning_recap') {
      block = `[未文本内容类型: reasoning_recap]\n\n${normalizeMath(m.text || '')}\n\n`;
    } else if (m.content_type === 'tether_browsing_display') {
      block = `[未文本内容类型: tether_browsing_display]\n\n${normalizeMath(m.text || '')}\n\n`;
    } else if (m.content_type === 'execution_output') {
      block = `[未文本内容类型: execution_output]\n\n${normalizeMath(m.text || '')}\n\n`;
    } else if (m.content_type === 'code') {
      block = '```' + (m.language || '') + '\n' + (m.text || '') + '\n```\n\n';
    } else {
      block = normalizeMath(m.text || '') + '\n\n';
      if (m.attachments && m.attachments.length > 0) {
        for (const a of m.attachments) {
          const ext = (a.name || '').split('.').pop() || '';
          block += `[附件: ${a.name}.${ext}]\n`;
        }
        block += '\n';
      }
    }

    lines.push(`## [${i + 1}] ${label} · ${time}`);
    lines.push('');
    lines.push(block.trimEnd());
    lines.push('');
  }

  return lines.join('\n');
}

export function cleanTitleForFilename(t) {
  let s = String(t || '').replace(/[^\u0000-\uFFFF]/g, '');
  s = s.replace(/[^\p{L}\p{N}\p{M}\p{P}\p{Zs}]/gu, '');
  s = s.replace(/[\\/:*?"<>|]/g, '');
  if (s.length > 80) s = s.slice(0, 80);
  return s;
}

export function beijingDateStr(unixSeconds) {
  const d = new Date(unixSeconds * 1000);
  const d2 = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate(), d.getUTCHours() + 8, d.getUTCMinutes(), d.getUTCSeconds()));
  return `${d2.getUTCFullYear()}-${String(d2.getUTCMonth() + 1).padStart(2, '0')}-${String(d2.getUTCDate()).padStart(2, '0')}`;
}

function fmtBeijingNow() {
  const d = new Date();
  let hh = d.getUTCHours() + 8;
  let dayShift = 0;
  if (hh >= 24) {
    hh -= 24;
    dayShift = 1;
  }
  const d2 = new Date(d);
  d2.setUTCDate(d2.getUTCDate() + dayShift);
  return `${d2.getUTCFullYear()}-${String(d2.getUTCMonth() + 1).padStart(2, '0')}-${String(d2.getUTCDate()).padStart(2, '0')} ${String(hh).padStart(2, '0')}:${String(d.getUTCMinutes()).padStart(2, '0')}:${String(d.getUTCSeconds()).padStart(2, '0')}`;
}

/**
 * Atomic file write using a hidden temp filename that never ends in `.json` or `.md`
 * so concurrent scanners/indexers never mistake an in-flight temp file for archive data.
 */
export async function atomicWriteText(targetPath, content) {
  const dir = targetPath.slice(0, targetPath.lastIndexOf('/'));
  const tmpName = `.chatgpt-sync-tmp.${process.pid}.${randomBytes(6).toString('hex')}`;
  const tmpPath = join(dir, tmpName);
  try {
    await writeFile(tmpPath, content, 'utf8');
    await rename(tmpPath, targetPath);
  } catch (e) {
    try {
      await unlink(tmpPath);
    } catch {}
    throw e;
  }
}

function isPidAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (e) {
    return e.code === 'EPERM';
  }
}

/**
 * Acquire an exclusive advisory lockfile in `archiveDir` to serialize concurrent
 * `chatgpt-sync` writers, with safe stale-lock cleanup when owner PID is dead.
 */
export async function acquireArchiveLock(archiveDir) {
  await mkdir(archiveDir, { recursive: true });
  const lockPath = join(archiveDir, '.chatgpt-sync.lock');
  for (let attempt = 0; attempt < 2; attempt++) {
    try {
      const fh = await open(lockPath, 'wx', 0o600);
      await fh.writeFile(JSON.stringify({ pid: process.pid, started_at: new Date().toISOString() }) + '\n');
      await fh.close();
      return {
        lockPath,
        release: async () => {
          try {
            await rm(lockPath, { force: true });
          } catch {}
        },
      };
    } catch (e) {
      if (e.code !== 'EEXIST') throw e;
      let stale = false;
      try {
        const info = JSON.parse(await readFile(lockPath, 'utf8'));
        const st = await stat(lockPath);
        if (!isPidAlive(info.pid) || Date.now() - st.mtimeMs > STALE_LOCK_MS) stale = true;
      } catch {
        stale = true;
      }
      if (stale && attempt === 0) {
        await rm(lockPath, { force: true });
        continue;
      }
      throw new Error(`Another chatgpt-sync process holds archive lock ${lockPath}`);
    }
  }
  throw new Error(`Failed to acquire archive lock ${lockPath}`);
}

/**
 * Write raw source JSON, cleaned JSON, and rendered Markdown for one conversation
 * into `<archiveDir>/<YYYY-MM-DD>/{raw,json,md}/` with dedup and readback verification.
 */
export async function writeConversationToArchive({ archiveDir, raw, rawText, dryRun = false }) {
  const cleaned = cleanConversation(raw);
  const idShort = String(cleaned.conversation_id).slice(0, 8);
  const dateStr = beijingDateStr(cleaned.update_time);
  const baseName = `${cleanTitleForFilename(cleaned.title)}_${idShort}_对话`;

  const dateDir = join(archiveDir, dateStr);
  const jsonDir = join(dateDir, 'json');
  const mdDir = join(dateDir, 'md');
  const rawDir = join(dateDir, 'raw');

  const jsonPath = join(jsonDir, `${baseName}.json`);
  const mdPath = join(mdDir, `${baseName}.md`);
  const rawPath = join(rawDir, `${baseName}.raw.json`);

  let existingJson = null;
  try {
    existingJson = JSON.parse(await readFile(jsonPath, 'utf8'));
  } catch {}

  let existingMdExists = false;
  try {
    await stat(mdPath);
    existingMdExists = true;
  } catch {}

  const rawBody = typeof rawText === 'string' && rawText.length > 0 ? rawText : JSON.stringify(raw);
  const rawHash = sha256Text(rawBody);
  let rawMatches = false;
  try {
    const existingRaw = await readFile(rawPath, 'utf8');
    rawMatches = sha256Text(existingRaw) === rawHash;
  } catch {}

  const cleanedChanged = !existingJson || existingJson.content_hash !== cleaned.content_hash || !existingMdExists;
  const rawChanged = !rawMatches;

  if (!cleanedChanged && !rawChanged) {
    return {
      action: 'skipped_no_change',
      date: dateStr,
      baseName,
      jsonPath,
      mdPath,
      rawPath,
      messageCount: cleaned.message_count,
      contentHash: cleaned.content_hash.slice(0, 16),
      indexDirty: false,
      dryRun,
    };
  }

  const action = !cleanedChanged ? 'raw_only_updated' : existingJson ? 'overwritten' : 'created';
  const indexDirty = cleanedChanged;

  if (!dryRun) {
    await mkdir(jsonDir, { recursive: true });
    await mkdir(mdDir, { recursive: true });
    await mkdir(rawDir, { recursive: true });

    if (rawChanged) {
      await atomicWriteText(rawPath, rawBody);
    }
    if (cleanedChanged) {
      await atomicWriteText(jsonPath, JSON.stringify(cleaned, null, 2));
      await atomicWriteText(mdPath, renderMd(cleaned));
    }

    // Readback verification for all written/expected artifacts
    const readJson = JSON.parse(await readFile(jsonPath, 'utf8'));
    if (readJson.content_hash !== cleaned.content_hash || readJson.messages?.length !== cleaned.message_count) {
      throw new Error(`Archive JSON readback verification failed for ${jsonPath}`);
    }
    const readMd = await readFile(mdPath, 'utf8');
    const headings = (readMd.match(/^## \[\d+\] /gm) || []).length;
    if (headings !== cleaned.messages.length) {
      throw new Error(`Archive MD heading mismatch for ${mdPath}: md=${headings} json=${cleaned.messages.length}`);
    }
    const readRaw = JSON.parse(await readFile(rawPath, 'utf8'));
    if (!readRaw.current_node || !readRaw.mapping?.[readRaw.current_node]) {
      throw new Error(`Archive raw JSON readback verification failed for ${rawPath}`);
    }
  }

  return {
    action,
    date: dateStr,
    baseName,
    jsonPath,
    mdPath,
    rawPath,
    messageCount: cleaned.message_count,
    contentHash: cleaned.content_hash.slice(0, 16),
    indexDirty,
    dryRun,
  };
}

/**
 * Atomically regenerate `<archiveDir>/INDEX.md` from all `<YYYY-MM-DD>/json/*.json`
 * files on disk, matching existing index format and readback-verifying row counts.
 */
export async function regenerateArchiveIndex(archiveDir) {
  const entries = await readdir(archiveDir, { withFileTypes: true });
  const dateDirs = entries
    .filter((e) => e.isDirectory() && /^\d{4}-\d{2}-\d{2}$/.test(e.name))
    .map((e) => e.name)
    .sort();

  const rows = [];
  let totalConversations = 0;
  const totalUnique = new Set();
  let totalMessages = 0;

  for (const date of dateDirs) {
    const jsonDir = join(archiveDir, date, 'json');
    let files;
    try {
      files = await readdir(jsonDir);
    } catch {
      continue;
    }
    const dayRows = [];
    for (const f of files) {
      if (!f.endsWith('.json')) continue;
      let data;
      try {
        data = JSON.parse(await readFile(join(jsonDir, f), 'utf8'));
      } catch {
        continue;
      }
      dayRows.push({
        date,
        title: data.title || '(无标题)',
        messageCount: data.message_count || 0,
        jsonPath: `${date}/json/${f}`,
        mdPath: `${date}/md/${f.replace(/\.json$/, '.md')}`,
        conversation_id: data.conversation_id,
      });
      totalMessages += data.message_count || 0;
      if (data.conversation_id) totalUnique.add(data.conversation_id);
    }
    dayRows.sort((a, b) => a.jsonPath.localeCompare(b.jsonPath));
    for (const r of dayRows) {
      rows.push(r);
      totalConversations++;
    }
  }

  const monthStr = dateDirs.length > 0 ? dateDirs[dateDirs.length - 1].slice(0, 7) : '';
  const now = fmtBeijingNow();

  let md = '';
  md += `# ChatGPT 对话导出索引（${monthStr}）\n\n`;
  md += `> 共 ${totalConversations} 个对话文件 · ${totalUnique.size} 个唯一对话 · ${totalMessages} 条消息 · 导出时间 ${now}\n`;
  md += `> 目录结构：\`<YYYY-MM-DD>/{json,md}/\`，json 为清洗后的活跃分支数据，md 为可读版本\n\n`;
  md += `| 日期 | 标题 | 消息数 | 链接 |\n`;
  md += `|---|---|---|---|\n`;
  for (const r of rows) {
    const j = r.jsonPath.split('/').map(encodeURIComponent).join('/');
    const m = r.mdPath.split('/').map(encodeURIComponent).join('/');
    md += `| ${r.date} | ${r.title} | ${r.messageCount} | [json](${j}) · [md](${m}) |\n`;
  }

  const indexPath = join(archiveDir, 'INDEX.md');
  await atomicWriteText(indexPath, md);

  const readIdx = await readFile(indexPath, 'utf8');
  const rowCount = readIdx
    .split('\n')
    .filter((l) => l.startsWith('| ') && !l.startsWith('| 日期') && !l.startsWith('|---')).length;
  if (rowCount !== totalConversations) {
    throw new Error(`INDEX.md readback mismatch: rows=${rowCount} expected=${totalConversations}`);
  }

  return {
    indexPath,
    dateDirs: dateDirs.length,
    files: totalConversations,
    uniqueConversations: totalUnique.size,
    totalMessages,
  };
}

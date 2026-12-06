import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { copyFile, mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../', import.meta.url));
const pkg = JSON.parse(await readFile(path.join(root, 'package.json'), 'utf8'));

const keepIdx = process.argv.indexOf('--keep-tarball');
const keepDir = keepIdx >= 0 ? process.argv[keepIdx + 1] : null;
if (keepIdx >= 0 && !keepDir) {
  throw new Error('Usage: node scripts/pack-smoke.mjs [--keep-tarball <dir>]');
}

const tmp = await mkdtemp(path.join(os.tmpdir(), 'chatgpt-sync-pack-smoke-'));

try {
  const cleanEnv = { ...process.env };
  delete cleanEnv.npm_config_dry_run;

  const packJson = execFileSync('npm', ['pack', '--pack-destination', tmp, '--json'], {
    cwd: root,
    encoding: 'utf8',
    env: cleanEnv,
  });
  const [packMeta] = JSON.parse(packJson);
  const tarball = path.join(tmp, packMeta.filename);

  // 1. Strict whitelist audit of published tarball contents (no tests, configs, or private files)
  const entries = execFileSync('tar', ['-tzf', tarball], { encoding: 'utf8' })
    .trim()
    .split('\n')
    .filter(Boolean);
  assert(entries.includes('package/bin/chatgpt-sync'), 'Missing CLI launcher in tarball');
  assert(entries.includes('package/src/sync-chatgpt-now.mjs'), 'Missing main script in tarball');
  for (const entry of entries) {
    assert(
      entry.startsWith('package/bin/') ||
        entry.startsWith('package/src/') ||
        ['package/package.json', 'package/README.md', 'package/LICENSE'].includes(entry),
      `Unexpected file in published tarball: ${entry}`
    );
  }

  // 2. Install packed tarball into isolated prefix with --ignore-scripts
  const installDir = path.join(tmp, 'install');
  const isolatedHome = path.join(tmp, 'home');
  await mkdir(installDir, { recursive: true });
  await mkdir(isolatedHome, { recursive: true });
  await writeFile(path.join(tmp, 'package.json'), '{"private":true}\n');

  execFileSync(
    'npm',
    ['install', '--prefix', installDir, '--ignore-scripts', '--no-audit', '--no-fund', tarball],
    { cwd: tmp, stdio: 'pipe', env: cleanEnv }
  );

  // 3. Invoke installed `chatgpt-sync` binary under isolated HOME (no local config/cookies touched)
  const binPath = path.join(installDir, 'node_modules', '.bin', 'chatgpt-sync');
  const isoEnv = {
    ...cleanEnv,
    HOME: isolatedHome,
    USERPROFILE: isolatedHome,
    CHATGPT_SYNC_CONFIG: path.join(isolatedHome, '.config', 'chatgpt-sync', 'config.json'),
    FORCE_COLOR: '0',
  };
  delete isoEnv.CHATGPT_ACCESS_TOKEN;

  const run = (args) => execFileSync(binPath, args, { cwd: tmp, encoding: 'utf8', env: isoEnv });

  assert.equal(run(['--version']).trim(), pkg.version);
  assert.equal(run(['-V']).trim(), pkg.version);
  assert.match(run(['--help']), /Usage: chatgpt-sync/);

  if (keepDir) {
    const outDir = path.resolve(root, keepDir);
    await mkdir(outDir, { recursive: true });
    const dest = path.join(outDir, packMeta.filename);
    await copyFile(tarball, dest);
    console.log(`TARBALL=${dest}`);
  }

  console.log(`Verified packed npm install for ${pkg.name}@${pkg.version} (${entries.length} files)`);
} finally {
  await rm(tmp, { recursive: true, force: true });
}

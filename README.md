# chatgpt-sync

Fast, zero-dependency, on-demand incremental sync from ChatGPT (`chatgpt.com/backend-api`) into **both** a local file archive (`<YYYY-MM-DD>/{raw,json,md}/` + `INDEX.md`) and local [Nowledge Mem](https://nowledge.co/) (`127.0.0.1:14242`) from a **single fetch per changed conversation**.

## Features

- **No-argument incremental sync:** Running `chatgpt-sync` fetches only conversations created or updated since the last successful durable cursor (5 s overlap buffer + automatic retry queue for unfinished/failed items).
- **Single fetch → dual destination:**
  1. **Local Archive** (when `archiveDir` / `CHATGPT_SYNC_ARCHIVE_DIR` is configured):
     - Writes lossless raw ChatGPT JSON (`<YYYY-MM-DD>/raw/<title>_<id8>_对话.raw.json`), cleaned JSON (`json/`), and LaTeX-normalized Markdown (`md/`) with `content_hash` deduplication.
     - Atomically regenerates `INDEX.md` only when archive files changed.
     - Uses POSIX atomic temp+rename writes (hidden non-`.json`/non-`.md` temp names) + advisory `.chatgpt-sync.lock` for safe concurrent coordination.
  2. **Local Nowledge Mem** (`127.0.0.1:14242`):
     - Finalized-prefix import (holds back active `in_progress` assistant turns; skips ChatGPT's ephemeral `is_visually_hidden_from_conversation` exact-suffix leaves).
     - Evidence-based tail reconciliation (`POST /threads/{id}/reconcile-tail` with `expected_tail_ids` optimistic concurrency), preserving memory-linked tail provenance (`append_past_pinned_duplicate` or stable `chatgpt-<uuid>-active` companion thread).
     - Never blindly overwrites genuine edited/regenerated branches—archives the full stored branch (`chatgpt-<uuid>-branch-<hash12>`) and verifies readback before reconciling.
- **Verified dual-destination cursor:** Advances `cursor_utc` and marks a conversation synced only after **both** configured destinations succeed and verify readback. Partial failures retry idempotently on the next run.
- **Zero external npm dependencies:** Pure Node.js 24+ ESM (`fetch`, `node:crypto`, `node:sqlite`).

## Requirements

- Node.js `>= 24.0.0`
- Local Nowledge Mem server running on `http://127.0.0.1:14242` (configurable via `NMEM_API_URL`)
- An authorized ChatGPT Bearer access token via one of:
  1. `CHATGPT_ACCESS_TOKEN` environment variable (recommended cross-platform path), or
  2. Cached local token file (`~/.cache/chatgpt-sync/token` by default, mode `0600`, overridable via `CHATGPT_TOKEN_CACHE` / `tokenCachePath`), or
  3. Optional macOS local browser session refresh (`--refresh-auth`) from your own signed-in Chrome/Aside profile

## Installation

Install globally from npm (once published):

```bash
npm install -g @humanive/chatgpt-sync
chatgpt-sync --version
```

Or run from a local source checkout:

```bash
chmod +x ./bin/chatgpt-sync
ln -sf "$(pwd)/bin/chatgpt-sync" "$HOME/.local/bin/chatgpt-sync"
```

See [docs/npm-publishing.md](docs/npm-publishing.md) for OIDC release automation.

## Usage

```bash
# Default: incrementally sync all new/updated conversations to local archive + Nowledge Mem
chatgpt-sync

# Preview planned actions without writing files, Nowledge threads, or advancing cursor
chatgpt-sync --dry-run

# Force refresh of cached ChatGPT JWT from local browser session cookies
chatgpt-sync --refresh-auth

# Override cursor or local config path
chatgpt-sync --cursor /path/to/cursor.json --config /path/to/config.json
```

## Configuration (Environment or Local File)

All machine-specific paths and proxy settings live outside the repository in environment variables or an optional untracked local JSON file at `~/.config/chatgpt-sync/config.json` (mode `0600`):

```json
{
  "nmemApiUrl": "http://127.0.0.1:14242",
  "cursorPath": "~/.cache/chatgpt-to-nmem/cursor.json",
  "tokenCachePath": "~/.cache/chatgpt-sync/token",
  "httpsProxy": "http://127.0.0.1:7890",
  "archiveDir": "/optional/path/to/archive",
  "routineMemoryPath": "/optional/path/to/routine/MEMORY.md",
  "scheduledCheckpointPath": "/optional/path/to/checkpoint.json"
}
```

| Environment Variable | Config Key | Default | Purpose |
|---|---|---|---|
| `CHATGPT_SYNC_CONFIG` | — | `~/.config/chatgpt-sync/config.json` | Local untracked config path |
| `NMEM_API_URL` | `nmemApiUrl` | `http://127.0.0.1:14242` | Local Nowledge Mem REST base URL |
| `CHATGPT_SYNC_CURSOR` | `cursorPath` | `~/.cache/chatgpt-to-nmem/cursor.json` | Durable incremental sync cursor |
| `CHATGPT_ACCESS_TOKEN` | — | *(unset)* | Explicit authorized ChatGPT Bearer access token (checked first) |
| `CHATGPT_TOKEN_CACHE` | `tokenCachePath` | `~/.cache/chatgpt-sync/token` | Cached ChatGPT Bearer JWT path (override if using a custom path) |
| `HTTPS_PROXY` | `httpsProxy` | *(unset)* | Optional HTTP/HTTPS proxy for ChatGPT API |
| `CHATGPT_SYNC_ARCHIVE_DIR` | `archiveDir` | *(unset)* | Optional local archive root (`<YYYY-MM-DD>/{raw,json,md}/` + `INDEX.md`) |
| `CHATGPT_SYNC_ROUTINE_MEMORY` | `routineMemoryPath` | *(unset)* | Optional cold-start bootstrap watermark (`last_run_utc`) |
| `CHATGPT_SYNC_SCHEDULED_CHECKPOINT` | `scheduledCheckpointPath` | *(unset)* | Optional cold-start verified checkpoint JSON |

## Tests

```bash
# Offline unit & mock integration suite (100% synthetic fixtures)
npm test

# Include live round-trip tests against local Nowledge Mem (temporary synthetic threads, auto-deleted)
npm run test:live
```

# chatgpt-sync

Fast, zero-dependency, on-demand incremental sync from ChatGPT (`chatgpt.com/backend-api`) into local [Nowledge Mem](https://nowledge.co/) (`127.0.0.1:14242`).

## Features

- **No-argument incremental sync:** Running `chatgpt-sync` fetches only conversations created or updated since the last successful durable cursor (with a 5 s overlap buffer and automatic retry queue for unfinished/failed items).
- **Zero-loss branch & streaming safety:**
  - Stops before unfinalized (`in_progress`) assistant messages in the active turn—never skips an unfinished middle message to append later turns.
  - Filters ChatGPT's ephemeral `is_visually_hidden_from_conversation` widget duplicate-suffix leaves only when verbatim contained at the end of the preceding assistant message.
  - Safely reconciles previously stored truncated streaming tails or dropped duplicate-suffix leaves via `POST /threads/{id}/reconcile-tail` with `expected_tail_ids` optimistic concurrency.
  - Preserves Nowledge Mem memory-linked tail provenance (`append_past_pinned_duplicate` for zero-loss duplicate leaves; companion `chatgpt-<uuid>-active-<hash12>` thread if a diverged canonical tail is linked to memories).
  - Never blindly overwrites genuine edited/regenerated branches—archives the full stored branch to `chatgpt-<uuid>-branch-<hash12>` and verifies readback before reconciling the canonical thread.
- **No browser automation, agents, or external npm dependencies:** Pure Node.js 24+ ESM using built-in `fetch`, `node:crypto`, and `node:sqlite`.

## Requirements

- macOS with Node.js `>= 24.0.0`
- Local Nowledge Mem server running on `http://127.0.0.1:14242` (configurable via `NMEM_API_URL`)
- Existing authorized ChatGPT session (cached JWT or signed-in local Aside/Chrome Chromium profile)

## Installation

```bash
chmod +x ./bin/chatgpt-sync
ln -sf "$(pwd)/bin/chatgpt-sync" "$HOME/.local/bin/chatgpt-sync"
```

Verify `$HOME/.local/bin` is on your `PATH`, then run:

```bash
chatgpt-sync --help
```

## Usage

```bash
# Default: incrementally sync all new/updated conversations since last successful run
chatgpt-sync

# Preview planned actions without writing to Nowledge Mem or advancing cursor
chatgpt-sync --dry-run

# Force refresh of cached ChatGPT JWT from local browser session cookies
chatgpt-sync --refresh-auth

# Use a custom cursor or config path
chatgpt-sync --cursor /path/to/cursor.json --config /path/to/config.json
```

## Configuration (Environment or Local File)

All machine-specific paths and proxy settings live outside the repository, either as environment variables or in an optional untracked local JSON file at `~/.config/chatgpt-sync/config.json` (mode `0600`):

```json
{
  "nmemApiUrl": "http://127.0.0.1:14242",
  "cursorPath": "~/.cache/chatgpt-to-nmem/cursor.json",
  "tokenCachePath": "/tmp/cg_token.txt",
  "httpsProxy": "http://127.0.0.1:7890",
  "routineMemoryPath": "/optional/path/to/routine/MEMORY.md",
  "archiveDir": "/optional/path/to/archive",
  "scheduledCheckpointPath": "/optional/path/to/checkpoint.json"
}
```

| Environment Variable | Config Key | Default | Purpose |
|---|---|---|---|
| `CHATGPT_SYNC_CONFIG` | — | `~/.config/chatgpt-sync/config.json` | Local untracked config path |
| `NMEM_API_URL` | `nmemApiUrl` | `http://127.0.0.1:14242` | Local Nowledge Mem REST base URL |
| `CHATGPT_SYNC_CURSOR` | `cursorPath` | `~/.cache/chatgpt-to-nmem/cursor.json` | Durable incremental sync cursor |
| `CHATGPT_TOKEN_CACHE` | `tokenCachePath` | `/tmp/cg_token.txt` | Cached ChatGPT Bearer JWT path |
| `HTTPS_PROXY` | `httpsProxy` | *(unset)* | Optional HTTP/HTTPS proxy for ChatGPT API |
| `CHATGPT_SYNC_ROUTINE_MEMORY` | `routineMemoryPath` | *(unset)* | Optional cold-start bootstrap watermark (`last_run_utc`) |
| `CHATGPT_SYNC_ARCHIVE_DIR` | `archiveDir` | *(unset)* | Optional cold-start archive directory |
| `CHATGPT_SYNC_SCHEDULED_CHECKPOINT` | `scheduledCheckpointPath` | *(unset)* | Optional cold-start verified checkpoint JSON |

> On cold start (when no cursor file exists yet), `chatgpt-sync` takes the earliest available configured bootstrap watermark, or falls back to a 24-hour lookback—it never performs a full historical import automatically.

## Tests

```bash
# Offline unit & mock integration suite (100% synthetic fixtures)
npm test

# Include live round-trip tests against local Nowledge Mem (temporary synthetic threads, auto-deleted)
npm run test:live
```

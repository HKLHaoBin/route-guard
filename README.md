# route-guard

A user plugin for [Hermes Agent](https://github.com/NousResearch/hermes-agent) that keeps a conversation's durable resume route on its configured primary after a request-scoped fallback.

## What it does

- Repairs fallback routes at `on_session_open`, before the next turn is claimed.
- Performs a best-effort repair at `on_session_end`, `on_session_finalize`, and `on_session_reset`.
- Schedules four short, daemon-only read/repair retries after turn/session hooks. This covers the race where Hermes' gateway writes `gateway_runtime` after the ordinary hook returns.
- Each retry re-reads the live compression tip, repairs only a fallback-shaped route, and verifies the effective row; it never sends a provider request.
- Writes the current compression/live tip through Hermes' public persistence APIs.
- Updates the effective session model and nested `gateway_runtime` route.
- Verifies the write with a read-back check.
- Preserves the actual provider attribution for a request while it is in progress.
- Can optionally refuse fallback for selected providers.
- Provides `hermes route-guard pin` for explicit repair of existing sessions.

## Important limitation

Hermes may perform a final gateway route synchronization after `on_session_end`. The plugin now schedules a bounded retry window (0.10s, 0.45s, 1.25s, and 3.0s) that re-reads and repairs the live tip after that likely write, and also repairs close/reset paths. The public plugin API still does not expose a synchronous post-persistence callback, so this is a race-resistant, fail-open repair rather than a core-level ordering guarantee. `on_session_open` and the CLI sweep remain authoritative safety nets.

This plugin does not modify Hermes core, monkey-patch private internals, initiate provider requests, or edit SQLite directly.

## Install

Copy this directory to the Hermes user plugin directory:

```text
$HERMES_HOME/plugins/route-guard/
```

On Windows, with the default Hermes home, the path is typically:

```text
C:\Hermes\home\plugins\route-guard\
```

The directory must contain `plugin.yaml` and `__init__.py`. Restart the relevant Hermes process after installing or updating the plugin so the plugin manager reloads it.

## Verify

Run:

```bash
hermes plugins validate "$HERMES_HOME/plugins/route-guard"
hermes plugins doctor route-guard
```

Expected result: the manifest parses, the plugin loads, security validation passes, and four hooks are registered.

## Repair an existing session

Preview a repair:

```bash
hermes route-guard pin --dry-run --session SESSION_ID --days 0
```

Apply it:

```bash
hermes route-guard pin --session SESSION_ID --days 0
```

For a bounded recent-session sweep:

```bash
hermes route-guard pin --dry-run --days 7 --limit 200
```

## Settings

The plugin reads settings through Hermes' plugin configuration facade:

- `pin_session_route` — repair durable fallback routes; default `true`.
- `no_fallback_providers` — optional provider list whose classified failures must not switch to a fallback.
- `dry_run` — report eligible repairs without writing; default `false`.

## Scope and safety

The plugin only owns the `route_guard` provenance marker and route repair fields. It uses Hermes' public `open_persistence`, `SessionRepository.patch_model_config_at_tip`, and `SessionRepository.update_model` interfaces. It fails open when configuration, plugin APIs, or session data are unavailable.

Do not put credentials, OAuth tokens, API keys, local state databases, logs, or Hermes configuration files in this repository.

## License

MIT. See [LICENSE](LICENSE).

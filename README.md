# route-guard

A user plugin for [Hermes Agent](https://github.com/NousResearch/hermes-agent) that keeps a conversation's durable resume route on its configured primary after a request-scoped fallback.

## What it does

- Repairs fallback routes at `on_session_open`, before the next turn is claimed.
- Performs a best-effort repair at `on_session_end` and `on_session_finalize`.
- Writes the current compression/live tip through Hermes' public persistence APIs.
- Updates the effective session model and nested `gateway_runtime` route.
- Verifies the write with a read-back check.
- Preserves the actual provider attribution for a request while it is in progress.
- Can optionally refuse fallback for selected providers.
- Provides `hermes route-guard pin` for explicit repair of existing sessions.

## Important limitation

Hermes may perform a final gateway route synchronization after `on_session_end`. The plugin API does not currently expose a synchronous hook guaranteed to run after every such write. Therefore `on_session_end` is best-effort; `on_session_open` is the authoritative repair before the next turn, and the CLI sweep repairs an already-open session without waiting for another attach.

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

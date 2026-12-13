"""route-guard — keep a chat on its configured route across model fallbacks.

Two independent guards, both built on documented hook + repository APIs so a Hermes update does
not take them away. The plugin is intentionally conservative: turn-end repair is best-effort,
while session-open repair is the authoritative pre-next-turn boundary exposed by Hermes.

``pin_session_route`` (default on)
    Hermes records a session's route in two places: the ``sessions.model`` column, which the first
    accounted API call rewrites to whatever actually served it — a turn-scoped fallback included —
    and the nested ``model_config.gateway_runtime`` route, which ``resume_route`` prefers over the
    column. With the backup route stored, every later resume treats the backup as the session's own
    route and never retries the configured one: the "fell back to X and now always uses X"
    behaviour.

    This hook runs on ``on_session_open`` — the documented point *before* a session's next turn is
    claimed, i.e. while the row is still what the next agent gets built from — and writes the
    configured primary as the stored route, using the repository method Hermes documents for the
    pairing (``SessionRepository.update_model``: the nested copy is "stamped with the model so
    ``resume_route`` pairs them after a fallback rewrites the model column").

    Only a route the fallback chain can produce is re-pinned: a stored provider/model that is not a
    ``fallback_providers`` entry (and not flagged ``fallback_active``) is treated as an intentional
    choice and left alone. The pin is marked in ``model_config.route_guard`` so a pin this plugin
    wrote is refreshed when the configured primary changes.

``no_fallback_providers`` (default empty = off)
    Lists providers whose failures must never switch the turn to a backup model. When such a
    provider fails, ``transform_api_error_classification`` answers with ``should_fallback: False``,
    so Hermes retries that route instead of silently continuing on another model.

Everything here is fail-open: any error, any unknown config shape, or any missing public API makes
the guard do nothing and leaves Hermes' own behaviour in place.
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Any, Mapping, Optional

logger = logging.getLogger(__name__)

#: ``model_config`` key this plugin owns (the pin's provenance marker).
PIN_KEY = "route_guard"
#: Keys of the nested route object Hermes' ``resume_route`` reads first.
ROUTE_KEY = "gateway_runtime"
#: Durable sidecar written by Hermes for the route that served the last API call.
CONTEXT_ROUTE_KEY = "_context_route"
#: The plugin version of the durable repair protocol. This is not the manifest version: it lets
#: read-back and future migrations distinguish the stronger live-tip repair from the old pin.
_REPAIR_VERSION = 2

#: Never skip a lifecycle repair: the running agent may write a fallback route between two hooks.
#: The old TTL caused an on_session_finalize repair to be silently skipped after on_session_end.
_STATE_TTL_S = 0.0
#: One log line per session per this many seconds, so a chatty session cannot flood agent.log.
_LOG_TTL_S = 300.0

DEFAULTS: dict[str, Any] = {
    "pin_session_route": True,
    "no_fallback_providers": (),
    "dry_run": False,
}

_state_lock = threading.Lock()
_recent: dict[str, float] = {}
_logged: dict[str, float] = {}
# Core gateway route synchronization happens after the ordinary turn hook.  Keep a
# short, daemon-only retry window so the plugin can repair the route after that
# write without modifying Hermes internals or issuing a provider request.
_REPAIR_DELAYS_S = (0.10, 0.45, 1.25, 3.0)
_pending_repairs: dict[tuple[str, str], list[threading.Timer]] = {}



# ------------------------------------------------------------------------------------- settings


def _setting(ctx: Any, key: str, default: Any) -> Any:
    """This plugin's setting, falling back to ``default``; never raises."""
    try:
        value = ctx.get_config(key, default)
    except Exception:  # settings facade unavailable mid-load, malformed entry, ...
        return default
    return default if value is None else value


def _string_list(value: Any) -> tuple[str, ...]:
    """Coerce a setting that should be a list of provider ids (tolerates a bare string)."""
    if isinstance(value, str):
        value = [part for part in value.replace(",", " ").split() if part]
    if not isinstance(value, (list, tuple, set, frozenset)):
        return ()
    return tuple(str(item).strip().lower() for item in value if str(item).strip())


def _log_once(message: str, key: str) -> None:
    now = time.monotonic()
    with _state_lock:
        last = _logged.get(key)
        if last is not None and now - last < _LOG_TTL_S:
            return
        _logged[key] = now
    logger.info("route-guard: %s", message)


def _schedule_post_turn_repairs(ctx: Any, session_id: str) -> None:
    """Retry repair after core's asynchronous post-turn route sync.

    Hooks are fail-open and do not block the turn.  Each timer reopens the
    profile-local store, re-evaluates the current row, and only repairs a route
    that is still a fallback route (or carries the fallback marker).  The
    generation is cancelled/replaced on a later schedule so a stale callback
    cannot keep writing after a newer turn or profile teardown.
    """
    if not session_id or not _setting(ctx, "pin_session_route", True):
        return
    try:
        from hermes_constants import get_hermes_home
        home = str(get_hermes_home())
    except Exception:
        return
    repair_key = (home, session_id)
    with _state_lock:
        for timer in _pending_repairs.pop(repair_key, []):
            timer.cancel()
        timers: list[threading.Timer] = []
        for delay in _REPAIR_DELAYS_S:
            timer = threading.Timer(
                delay,
                _run_scheduled_repair,
                args=(ctx, session_id, home),
            )
            timer.daemon = True
            timers.append(timer)
        _pending_repairs[repair_key] = timers
    for timer in timers:
        timer.start()


def _run_scheduled_repair(ctx: Any, session_id: str, home: str) -> None:
    """One bounded, idempotent post-turn repair attempt."""
    token = None
    try:
        from hermes_constants import reset_hermes_home_override, set_hermes_home_override
        token = set_hermes_home_override(home)
        _pin_session(ctx, session_id, "post_turn_retry", include_context_route=True)
    except Exception:
        logger.debug("route-guard: scheduled repair failed", exc_info=True)
    finally:
        if token is not None:
            try:
                from hermes_constants import reset_hermes_home_override
                reset_hermes_home_override(token)
            except Exception:
                logger.debug("route-guard: scheduled repair scope cleanup failed", exc_info=True)


def _load_config() -> Optional[Mapping[str, Any]]:
    try:
        from hermes_cli.config import load_config_readonly
    except Exception:
        return None
    try:
        config = load_config_readonly() or {}
    except Exception:
        return None
    return config if isinstance(config, Mapping) else None


def _primary_route(config: Optional[Mapping[str, Any]] = None) -> Optional[dict[str, str]]:
    """The route ``config.yaml`` names as primary: ``{"model","provider","base_url","api_mode"}``.

    ``None`` when the config cannot be read or names no model — the guard then stays out of the way
    rather than pinning something invented.
    """
    config = config if config is not None else _load_config()
    if not isinstance(config, Mapping):
        return None
    model_block = config.get("model")
    if not isinstance(model_block, Mapping):
        return None
    model = str(model_block.get("default") or model_block.get("model") or "").strip()
    provider = str(model_block.get("provider") or "").strip()
    base_url = str(model_block.get("base_url") or "").strip()
    api_mode = str(model_block.get("api_mode") or "").strip()
    declared = config.get("providers")
    entry = declared.get(provider) if isinstance(declared, Mapping) and provider else None
    if isinstance(entry, Mapping):
        base_url = base_url or str(entry.get("base_url") or entry.get("url") or "").strip()
        api_mode = api_mode or str(entry.get("api_mode") or entry.get("transport") or "").strip()
    if not model or not provider:
        return None
    return {"model": model, "provider": provider, "base_url": base_url, "api_mode": api_mode}


def _fallback_routes(config: Optional[Mapping[str, Any]]) -> set[tuple[str, str]]:
    """``{(provider, model)}`` a fallback switch can land on, per ``fallback_providers``."""
    if not isinstance(config, Mapping):
        return set()
    entries = config.get("fallback_providers")
    routes: set[tuple[str, str]] = set()
    if isinstance(entries, (list, tuple)):
        for entry in entries:
            if not isinstance(entry, Mapping):
                continue
            provider = str(entry.get("provider") or "").strip().lower()
            model = str(entry.get("model") or "").strip()
            if provider and model:
                routes.add((provider, model))
    return routes


# ------------------------------------------------------------------------------------- session store


def _open_store() -> Any:
    """A handle on the profile's own store (the same writer the running agent uses)."""
    try:
        from persistence_assembly import open_persistence, profile_scope
    except Exception:
        return None
    try:
        return open_persistence(profile_scope())
    except Exception:
        logger.debug("route-guard: cannot open the session store", exc_info=True)
        return None


def _close_store(store: Any) -> None:
    try:
        store.close()
    except Exception:
        pass


def _model_config(raw: Any) -> dict[str, Any]:
    """``model_config`` as a mapping, through the repository's own parser when available."""
    try:
        from persistence.conversation.sessions import parse_model_config

        parsed = parse_model_config(raw)
        if isinstance(parsed, Mapping):
            return dict(parsed)
    except Exception:
        pass
    return dict(raw) if isinstance(raw, Mapping) else {}


def _stored_route(model_config: Mapping[str, Any]) -> tuple[str, str, bool]:
    """``(provider, model, fallback_active)`` as resume would read it.

    A nested ``gateway_runtime`` with a provider wins (``resume_route``'s own rule); otherwise the
    truthy top-level ``provider``/``model`` pair. The sidecar is not used here because it records the
    provider that actually served the last request, not the next resume route.
    """
    nested = model_config.get(ROUTE_KEY)
    nested = nested if isinstance(nested, Mapping) else {}
    fallback_active = bool(nested.get("fallback_active"))
    provider = str(nested.get("provider") or "").strip()
    model = str(nested.get("model") or "").strip()
    if provider:
        return provider, model, fallback_active
    top_provider = str(model_config.get("provider") or "").strip()
    top_model = str(model_config.get("model") or "").strip()
    return top_provider, top_model, fallback_active


def _route_snapshot(model_config: Mapping[str, Any]) -> dict[str, Any]:
    """Return the durable route fields that must agree after a repair."""
    nested = model_config.get(ROUTE_KEY)
    nested = dict(nested) if isinstance(nested, Mapping) else {}
    context = model_config.get(CONTEXT_ROUTE_KEY)
    context = dict(context) if isinstance(context, Mapping) else {}
    return {
        "model": str(model_config.get("model") or "").strip(),
        "provider": str(model_config.get("provider") or "").strip(),
        "gateway_runtime": nested,
        "context_route": context,
        "fallback_active": nested.get("fallback_active"),
    }


def _is_primary_snapshot(
    snapshot: Mapping[str, Any], primary: Mapping[str, str], *, require_context: bool = True
) -> bool:
    nested = snapshot.get(ROUTE_KEY)
    nested = nested if isinstance(nested, Mapping) else {}
    context = snapshot.get("context_route")
    context = context if isinstance(context, Mapping) else {}
    return (
        snapshot.get("model") == primary.get("model")
        and snapshot.get("provider") == primary.get("provider")
        and nested.get("model") == primary.get("model")
        and nested.get("provider") == primary.get("provider")
        and snapshot.get("fallback_active") is not True
        and (
            not require_context
            or (
                context.get("model") == primary.get("model")
                and context.get("provider") == primary.get("provider")
            )
        )
    )


def pin_decision(
    model_config: Mapping[str, Any],
    primary: Mapping[str, str],
    fallback_routes: set[tuple[str, str]],
    column_model: str = "",
) -> Optional[str]:
    """Why this session should be re-pinned, or ``None`` when it should be left alone.

    ``"column_only"`` — nothing is stored as a route and the bare model column disagrees with the
    primary (the fallback rewrite with no route written); ``"fallback_route"`` — the stored route is
    one the fallback chain produces, or is flagged ``fallback_active``; ``"stale_runtime"`` — the
    primary route is selected but a stale runtime/context sidecar remains; ``"stale_pin"`` — a pin
    this plugin wrote no longer matches the configured primary.
    """
    provider, model, fallback_active = _stored_route(model_config)
    marker = model_config.get(PIN_KEY)
    marker = marker if isinstance(marker, Mapping) else {}
    marker_provider = str(marker.get("provider") or "").strip()
    marker_model = str(marker.get("model") or "").strip()
    own_pin = bool(marker_model) and (provider, model) == (marker_provider, marker_model)

    if not provider:
        if column_model and column_model != primary["model"]:
            return "column_only"
        return None
    if provider == primary["provider"] and model == primary["model"]:
        context = model_config.get(CONTEXT_ROUTE_KEY)
        context = context if isinstance(context, Mapping) else {}
        if (
            bool(fallback_active)
            or context.get("provider") not in (None, "", primary["provider"])
            or context.get("model") not in (None, "", primary["model"])
        ):
            return "stale_runtime"
        return None
    if own_pin:
        return "stale_pin"
    if fallback_active or (provider.lower(), model) in fallback_routes:
        return "fallback_route"
    return None


def _repair_patch(primary: Mapping[str, str], *, include_context_route: bool = True) -> dict[str, Any]:
    """Build the complete route cleanup patch.

    The nested runtime flag is explicitly false because that is the documented runtime schema.
    ``_context_route`` is updated to the primary only after the fallback turn has ended; it is not a
    fabricated attribution for an API call that actually used a backup.
    """
    route = {"provider": primary["provider"]}
    if primary.get("base_url"):
        route["base_url"] = primary["base_url"]
    if primary.get("api_mode"):
        route["api_mode"] = primary["api_mode"]
    patch = {
        **route,
        "gateway_runtime": {**route, "model": primary["model"], "fallback_active": None},
        PIN_KEY: {
            "model": primary["model"],
            "provider": primary["provider"],
            "pinned_at": time.time(),
            "version": _REPAIR_VERSION,
        },
    }
    if include_context_route:
        patch[CONTEXT_ROUTE_KEY] = {
            "model": primary["model"],
            "provider": primary["provider"],
        }
    return patch


def _readback_tip(store: Any, tip: str, session_id: str) -> tuple[Any, dict[str, Any]]:
    """Read the actual tip row when the tip-aware writer returned a continuation id."""
    record = store.sessions.get(tip) if tip and tip != session_id else None
    if record is None:
        record = store.sessions.get(session_id)
    if record is None:
        return None, {}
    return record, _route_snapshot(_model_config(getattr(record, "model_config", None)))


def _apply_pin(
    store: Any, session_id: str, primary: Mapping[str, str], *, include_context_route: bool = True
) -> dict[str, Any]:
    """Repair the live tip route through public APIs, then verify every route copy.

    The tip-aware patch carries the sidecar and marker to the current compression tip, so a
    continuation published between the read and this call is not left with the old fallback.
    ``update_model`` then writes the canonical model column and route pair.
    """
    patch = _repair_patch(primary, include_context_route=include_context_route)
    tip = store.sessions.patch_model_config_at_tip(session_id, patch)
    # The tip-aware patch may return a compression continuation child. The model column
    # must be updated on that same effective row, not only on the original/root id.
    store.sessions.update_model(
        tip,
        primary["model"],
        primary["provider"],
        base_url=primary.get("base_url") or None,
        api_mode=primary.get("api_mode") or None,
    )
    record, snapshot = _readback_tip(store, str(tip), session_id)
    ok = record is not None and _is_primary_snapshot(snapshot, primary, require_context=include_context_route)
    if not ok:
        logger.error(
            "route-guard: repair read-back mismatch session=%s tip=%s snapshot=%s",
            session_id[:12], str(tip)[:24], snapshot,
        )
    return {"tip": str(tip), "ok": ok, "snapshot": snapshot}


def _pin_session(ctx: Any, session_id: str, source: str = "", *, include_context_route: bool = True) -> None:
    """Re-pin a session's stored route to the configured primary, when it is safe to do so."""
    if not session_id:
        return
    if not _setting(ctx, "pin_session_route", True):
        return

    now = time.monotonic()
    with _state_lock:
        last = _recent.get(session_id)
        if last is not None and now - last < _STATE_TTL_S:
            return
        _recent[session_id] = now

    config = _load_config()
    primary = _primary_route(config)
    if primary is None:
        return
    fallback_routes = _fallback_routes(config)

    store = _open_store()
    if store is None:
        return
    try:
        record = store.sessions.get(session_id)
        if record is None:
            return
        model_config = _model_config(getattr(record, "model_config", None))
        reason = pin_decision(
            model_config, primary, fallback_routes, str(getattr(record, "model", "") or "")
        )
        if reason is None:
            return
        stored_provider, stored_model, _ = _stored_route(model_config)
        if _setting(ctx, "dry_run", False):
            _log_once(
                f"[dry-run] would pin {session_id[:12]} to {primary['model']} ({primary['provider']})"
                f" [{reason}]; stored route was {stored_model} ({stored_provider})",
                f"dry:{session_id}",
            )
            return
        result = _apply_pin(
            store, session_id, primary,
            include_context_route=include_context_route,
        )
        if not result["ok"]:
            logger.warning(
                "route-guard: pin did not verify session=%s source=%s tip=%s",
                session_id[:12], source or "unknown", result.get("tip", "?"),
            )
        _log_once(
            f"pinned {session_id[:12]} to {primary['model']} ({primary['provider']}) [{reason}]"
            f" from {stored_model} ({stored_provider}){f' on {source}' if source else ''}",
            f"pin:{session_id}",
        )
    finally:
        _close_store(store)


# ----------------------------------------------------------------------------------------- hooks


def on_session_open(ctx: Any, **payload: Any) -> None:
    """Before a session's next turn is claimed: correct a route the fallback chain left behind."""
    try:
        _pin_session(
            ctx,
            str(payload.get("session_id") or ""),
            str(payload.get("platform") or ""),
        )
    except Exception:
        logger.debug("route-guard: session-open guard failed", exc_info=True)


def on_session_end(ctx: Any, **payload: Any) -> None:
    """After every user turn, restore the configured primary route for the next turn.

    This is the important non-sticky boundary: Hermes may persist the route that actually served a
    fallback turn before this hook runs. Re-pinning at turn end means the next request starts at the
    primary again, while the current failed request was still allowed to fall through the configured
    chain. It deliberately leaves ``_context_route`` alone here: that key is the actual provider
    attribution for the just-finished request and is repaired by the next ``on_session_open`` or
    explicit sweep, never fabricated at turn end.
    """
    try:
        _pin_session(
            ctx,
            str(payload.get("session_id") or ""),
            str(payload.get("platform") or "") or "session_end",
            include_context_route=False,
        )
        _schedule_post_turn_repairs(ctx, str(payload.get("session_id") or ""))
    except Exception:
        logger.debug("route-guard: session-end guard failed", exc_info=True)


def on_session_finalize(ctx: Any, **payload: Any) -> None:
    """Last-chance route repair when a client closes without a normal turn-end callback."""
    try:
        _pin_session(
            ctx,
            str(payload.get("session_id") or ""),
            "session_finalize",
            include_context_route=False,
        )
        _schedule_post_turn_repairs(ctx, str(payload.get("session_id") or ""))
    except Exception:
        logger.debug("route-guard: session-finalize guard failed", exc_info=True)


#: Status codes and the classification they get when a listed provider must not fall back.
_NO_FALLBACK_STATUS: dict[int, tuple[str, bool]] = {
    429: ("rate_limit", True),
    500: ("server_error", True),
    502: ("server_error", True),
    503: ("overloaded", True),
    529: ("overloaded", True),
    504: ("timeout", True),
}


def classify_api_error(ctx: Any, **payload: Any) -> Optional[dict[str, Any]]:
    """Refuse fallback for a listed provider: retry its route instead of quietly switching model."""
    try:
        guarded = _string_list(_setting(ctx, "no_fallback_providers", ()))
        if not guarded:
            return None
        provider = str(payload.get("provider") or "").strip().lower()
        if not provider or provider not in guarded:
            return None
        status = payload.get("status_code")
        if not isinstance(status, int):
            return None
        reason, retryable = _NO_FALLBACK_STATUS.get(status, (None, False))
        if reason is None:
            return None
        _log_once(
            f"keeping {provider} on its own route after HTTP {status}"
            f" ({payload.get('model') or '?'}); fallback refused",
            f"nofb:{provider}:{status}",
        )
        return {"reason": reason, "retryable": retryable, "should_fallback": False}
    except Exception:
        logger.debug("route-guard: classification guard failed", exc_info=True)
        return None


def sweep(
    *, days: float = 7.0, limit: int = 200, dry_run: bool = False, only_session: str = ""
) -> dict[str, Any]:
    """Repair recent sessions whose stored route a fallback switch could have left behind.

    The deterministic path for chats that are already open: ``on_session_open`` only fires when a
    client attaches, so a restart plus this sweep is what fixes an existing session without waiting
    for its next open.
    """
    config = _load_config()
    primary = _primary_route(config)
    if primary is None:
        return {"error": "config.yaml names no usable primary route"}
    fallback_routes = _fallback_routes(config)

    store = _open_store()
    if store is None:
        return {"error": "session store unavailable"}
    checked = 0
    changed: list[dict[str, str]] = []
    try:
        records: list[Any] = []
        if only_session:
            record = store.sessions.get(only_session)
            records = [record] if record is not None else []
        else:
            from persistence.conversation.sessions import SessionOrder, SessionQuery, SessionWindow

            cutoff = time.time() - max(0.0, float(days)) * 86400.0
            entries = store.sessions.list_sessions(
                SessionQuery(
                    order=SessionOrder.LAST_ACTIVE, include_children=True, include_subagents=True,
                    include_hidden=True, include_archived=True,
                ),
                SessionWindow(limit=max(1, int(limit))),
                compact_rows=True,
                include_preview=False,
            )
            records = [
                entry.session
                for entry in entries
                if (getattr(entry.session, "started_at", 0) or 0) >= cutoff
                or (entry.last_active is not None and entry.last_active >= cutoff)
            ]
        for record in records:
            checked += 1
            model_config = _model_config(getattr(record, "model_config", None))
            reason = pin_decision(
                model_config, primary, fallback_routes, str(getattr(record, "model", "") or "")
            )
            if reason is None:
                continue
            session_id = str(getattr(record, "session_id", "") or "")
            if not session_id:
                continue
            provider, model, _ = _stored_route(model_config)
            changed.append(
                {"session": session_id, "short": session_id[:12], "reason": reason,
                 "from": f"{model} ({provider})"}
            )
            if not dry_run:
                result = _apply_pin(store, session_id, primary)
                if not result["ok"]:
                    logger.warning(
                        "route-guard: sweep repair did not verify session=%s tip=%s",
                        session_id[:12], result.get("tip", "?"),
                    )
    finally:
        _close_store(store)
    return {
        "primary": primary,
        "checked": checked,
        "changed": 0 if dry_run else len(changed),
        "would_change": len(changed),
        "dry_run": dry_run,
        "sessions": changed,
    }


def _setup_cli(parser: Any) -> None:
    """``hermes route-guard pin`` — repair sessions still parked on a fallback route."""
    subs = parser.add_subparsers(dest="route_guard_command")
    pin = subs.add_parser("pin", help="Pin sessions stuck on a fallback route back to the primary")
    pin.add_argument("--days", type=float, default=7.0,
                     help="Only sessions active in the last N days (default 7; 0 = no age filter)")
    pin.add_argument("--limit", type=int, default=200, help="Inspect at most N sessions (default 200)")
    pin.add_argument("--session", default="", help="Only this session id")
    pin.add_argument("--dry-run", action="store_true", help="Report what would change, write nothing")
    pin.set_defaults(func=_cmd_pin)


def _cmd_pin(args: Any) -> int:
    """Handler for ``hermes route-guard pin``."""
    result = sweep(
        days=getattr(args, "days", 7.0),
        limit=getattr(args, "limit", 200),
        dry_run=bool(getattr(args, "dry_run", False)),
        only_session=str(getattr(args, "session", "") or ""),
    )
    if "error" in result:
        print(f"route-guard: {result['error']}")
        return 1
    primary = result["primary"]
    verb = "would pin" if result["dry_run"] else "pinned"
    print(f"route-guard: primary {primary['model']} ({primary['provider']});"
          f" inspected {result['checked']} session(s)")
    for row in result["sessions"]:
        print(f"  {verb} {row['short']} [{row['reason']}] from {row['from']}")
    print(f"route-guard: {verb} {result['would_change'] if result['dry_run'] else result['changed']}"
          f" session(s){' (dry run)' if result['dry_run'] else ''}")
    return 0


def register(ctx: Any) -> None:
    """Subscribe the route guards (Hermes calls this once per plugin load)."""
    ctx.register_hook("on_session_open", lambda **payload: on_session_open(ctx, **payload))
    ctx.register_hook("on_session_end", lambda **payload: on_session_end(ctx, **payload))
    ctx.register_hook("on_session_finalize", lambda **payload: on_session_finalize(ctx, **payload))
    ctx.register_hook("on_session_reset", lambda **payload: on_session_finalize(ctx, **payload))
    ctx.register_hook(
        "transform_api_error_classification",
        lambda **payload: classify_api_error(ctx, **payload),
    )
    try:
        ctx.register_cli_command(
            name="route-guard",
            help="Repair chats stuck on a fallback route (hermes route-guard pin)",
            setup_fn=_setup_cli,
            description="Pins sessions whose stored route is one the fallback chain produces back "
                        "to the configured primary, so the next resume retries it.",
        )
    except Exception:
        logger.debug("route-guard: CLI command registration failed", exc_info=True)
    logger.info("route-guard: registered (pin_session_route=%s)", _setting(ctx, "pin_session_route", True))

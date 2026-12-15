"""Response memoization and single-flight coalescing helpers for repositories."""

from __future__ import annotations

import hashlib
import itertools
import json
import logging
import threading
import time
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Literal

from backend.repositories.utils.filters import filter_spec_attr, iter_filter_specs
from backend.utils.bounded_cache import BoundedTTLCache, CacheRegistry
from backend.utils.telemetry import get_queries, get_tracked_calls

if TYPE_CHECKING:
    from backend.models.common import FiltersDict

_CLIENT_TOKEN_COUNTER = itertools.count(1)
_MEMO_COUNTER = itertools.count(1)
_registry_lock = threading.Lock()
_registry: dict[str, _InFlight] = {}


class _InFlight[T]:
    __slots__ = ("event", "result", "error")

    def __init__(self) -> None:
        self.event = threading.Event()
        self.result: T | None = None
        self.error: BaseException | None = None


def coalesce[T](key: str, build: Callable[[], T]) -> tuple[T, bool]:
    with _registry_lock:
        existing = _registry.get(key)
        if existing is not None:
            slot, is_leader = existing, False
        else:
            slot = _registry[key] = _InFlight()
            is_leader = True
    if not is_leader:
        slot.event.wait()
        if slot.error is not None:
            if type(slot.error).__name__ == "InterruptException":
                return coalesce(key, build)
            raise slot.error
        return slot.result, False  # type: ignore[return-value]
    try:
        slot.result = result = build()
        return result, True
    except BaseException as e:
        slot.error = e
        raise
    finally:
        with _registry_lock:
            if _registry.get(key) is slot:
                del _registry[key]
        slot.event.set()


def client_cache_token(client: Any) -> int:
    if client is None:
        return 0
    tok = getattr(client, "_hs_cache_token", None)
    if tok is None:
        tok = next(_CLIENT_TOKEN_COUNTER)
        try:
            object.__setattr__(client, "_hs_cache_token", tok)
        except Exception:
            tok = id(client)
    return int(tok)


_NEVER_CACHE = ("debug_queries", "debug_calls", "is_cached", "_is_cached", "response_cache", "_response_cache")


def cache_result(
    payload: dict,
    *,
    state: Literal["hit", "miss", "bypass", "unknown"],
    ttl_seconds: float | None = None,
    prewarmer: bool | None = None,
    single_flight_role: Literal["leader", "follower"] | None = None,
    wait_ms: float | None = None,
) -> dict:
    observation: dict[str, Any] = {"state": state}
    if ttl_seconds is not None:
        observation["ttl_seconds"] = float(ttl_seconds)
    observation["prewarmer"] = prewarmer
    if single_flight_role is not None:
        observation["single_flight"] = single_flight_role
    if wait_ms is not None:
        observation["wait_ms"] = float(wait_ms)
    result = {key: value for key, value in payload.items() if key not in {"response_cache", "_is_cached"}}
    return {**result, "is_cached": state == "hit", "_response_cache": observation}


def coalesced_cache_result(
    key: str, build: Callable[[], dict], *, ttl_seconds: float, prewarmer: bool | None = None
) -> dict:
    started = time.perf_counter()
    payload, leader = coalesce(key, build)
    if not leader:
        return cache_result(
            payload,
            state="unknown",
            ttl_seconds=ttl_seconds,
            prewarmer=prewarmer,
            single_flight_role="follower",
            wait_ms=(time.perf_counter() - started) * 1000,
        )
    state: Literal["hit", "miss"] = (
        "hit" if payload.get("is_cached") is True or payload.get("_is_cached") is True else "miss"
    )
    return cache_result(payload, state=state, ttl_seconds=ttl_seconds, prewarmer=prewarmer, single_flight_role="leader")


def serialize_filters_for_key(
    filters: FiltersDict | None,
) -> dict[str, tuple[Any, list[str]] | list[tuple[Any, list[str]]]]:
    out: dict[str, tuple[Any, list[str]] | list[tuple[Any, list[str]]]] = {}
    for k, v in sorted((filters or {}).items()):
        if isinstance(v, (list, tuple)):
            out[k] = [
                (filter_spec_attr(s, "mode"), sorted(str(x) for x in (filter_spec_attr(s, "values") or [])))
                for s in iter_filter_specs(v)
            ]
        else:
            out[k] = (filter_spec_attr(v, "mode"), sorted(str(x) for x in (filter_spec_attr(v, "values") or [])))
    return out


def digest_cache_key(payload: dict, src: dict) -> str:
    body = json.dumps(payload, separators=(",", ":"), default=str)
    svc = src.get("name") or src.get("service_id") or ""
    return hashlib.sha256(f"{body}:{svc}".encode()).hexdigest()


def service_digest_key(service_id: str, payload: dict) -> str:
    return f"{service_id}:{digest_cache_key(payload, {'service_id': service_id})}"


def bucket_time_to_minute(ts: str | None) -> str | None:
    return ts if not ts or len(ts) < 16 else ts[:16]


def cache_get(cache: BoundedTTLCache, key: str, *, prewarmer: bool | None = None) -> dict | None:
    cached = cache.get(key)
    return None if cached is None else cache_result(cached, state="hit", ttl_seconds=cache.ttl, prewarmer=prewarmer)


def cache_put(cache: BoundedTTLCache, key: str, value: dict, *, strip: tuple[str, ...] = ()) -> None:
    drop = set(_NEVER_CACHE) | set(strip)
    cache[key] = {k: v for k, v in value.items() if k not in drop}


_RESPONSE_MEMOS: list[ResponseMemo] = []
_SERVICE_CACHE_INVALIDATORS: list[tuple[Callable[[str], int], bool]] = []


def register_service_cache_invalidator(fn: Callable[[str], int], *, on_ingest: bool = True) -> None:
    """Register a callback invoked by ``invalidate_service_cache(service_id)``.

    Pass ``on_ingest=False`` for long-horizon rolling SWR caches (e.g. 30-day storage billing)
    that should only be cleared on explicit mutations/manual triggers, not routine ingest ticks.
    """
    for idx, (existing, _) in enumerate(_SERVICE_CACHE_INVALIDATORS):
        if existing is fn:
            _SERVICE_CACHE_INVALIDATORS[idx] = (fn, on_ingest)
            return
    _SERVICE_CACHE_INVALIDATORS.append((fn, on_ingest))


class ResponseMemo:
    def __init__(
        self,
        *,
        ttl: float = 30.0,
        maxsize: int = 256,
        prewarmer: bool | None = None,
        invalidate_on_ingest: bool = True,
    ) -> None:
        self.cache: BoundedTTLCache = BoundedTTLCache(maxsize=maxsize, ttl_seconds=ttl)
        self._telemetry_cache: BoundedTTLCache = BoundedTTLCache(maxsize=maxsize, ttl_seconds=ttl)
        memo_id = next(_MEMO_COUNTER)
        CacheRegistry.register(f"response_memo.cache.{memo_id}", self.cache)
        CacheRegistry.register(f"response_memo.telemetry.{memo_id}", self._telemetry_cache)
        _RESPONSE_MEMOS.append(self)
        self.prewarmer = prewarmer
        self.invalidate_on_ingest = invalidate_on_ingest

    def get(self, key: str) -> dict | None:
        return cache_get(self.cache, key, prewarmer=self.prewarmer)

    def coalesce(self, key: str, build: Callable[[], dict]) -> dict:
        return coalesced_cache_result(key, build, ttl_seconds=self.cache.ttl, prewarmer=self.prewarmer)

    def get_or_build(self, key: str, flight: str, build: Callable[[], dict], *, strip: tuple[str, ...] = ()) -> dict:
        if (hit := self.get_with_telemetry(key)) is not None:
            return hit

        def _leader() -> dict:
            if (inner := self.get_with_telemetry(key)) is not None:
                return inner
            payload = build()
            self.put(key, payload, strip=strip)
            return payload

        return self.coalesce(f"{flight}:{key}", _leader)

    def result(self, payload: dict, *, state: Literal["miss", "bypass"]) -> dict:
        return cache_result(
            payload, state=state, ttl_seconds=self.cache.ttl if state == "miss" else None, prewarmer=self.prewarmer
        )

    def get_with_telemetry(self, key: str) -> dict | None:
        cached = self.get(key)
        if cached is None:
            return None
        if telem := self._telemetry_cache.get(key):
            cached["debug_queries"] = [q.copy() if isinstance(q, dict) else q for q in telem.get("debug_queries", [])]
            cached["debug_calls"] = [c.copy() if isinstance(c, dict) else c for c in telem.get("debug_calls", [])]
        return cached

    def put(self, key: str, value: dict, *, strip: tuple[str, ...] = ()) -> None:
        cache_put(self.cache, key, value, strip=strip)
        dq, dc = value.get("debug_queries"), value.get("debug_calls")
        if dq is None and dc is None:
            dq, dc = get_queries(), get_tracked_calls()
        if dq or dc:
            cached_queries = [{**q, "is_cached": True} if isinstance(q, dict) else q for q in (dq or [])]
            self._telemetry_cache[key] = {"debug_queries": cached_queries, "debug_calls": list(dc or [])}
        else:
            self._telemetry_cache.pop(key, None)


def invalidate_service_cache(service_id: str | dict = "", *, scope: Literal["all", "ingest"] = "all") -> int:
    """Invalidate cached analytical responses across registered ResponseMemos.

    ``scope="all"`` (default) clears every memo and registered invalidator (used by explicit
    delete/config mutations and manual sync triggers). ``scope="ingest"`` is used by routine
    periodic discovery ticks and skips long-horizon caches opted out via
    ``invalidate_on_ingest=False`` / ``on_ingest=False``.
    """
    svc = (
        str(service_id.get("name") or service_id.get("service_id") or "")
        if isinstance(service_id, dict)
        else str(service_id or "")
    )
    is_ingest = scope == "ingest"
    cleared = 0
    for memo in _RESPONSE_MEMOS:
        if is_ingest and not memo.invalidate_on_ingest:
            continue
        if not svc:
            cleared += len(memo.cache)
            memo.cache.clear()
            memo._telemetry_cache.clear()
        else:
            keys = [k for k in list(memo.cache.keys()) if svc in str(k)]
            for k in keys:
                memo.cache.pop(k, None)
                memo._telemetry_cache.pop(k, None)
            cleared += len(keys)
    for invalidator, run_on_ingest in list(_SERVICE_CACHE_INVALIDATORS):
        if is_ingest and not run_on_ingest:
            continue
        try:
            cleared += int(invalidator(svc) or 0)
        except Exception:
            logging.getLogger(__name__).debug("response_cache: service invalidator failed", exc_info=True)
    return cleared

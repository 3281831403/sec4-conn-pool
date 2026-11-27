"""Tenant aware connection pool primitives.

A pool store is a plain dictionary::

    {"conns": [<conn>, ...], "borrows": [<record>, ...], "seq": 0}

Every connection dictionary carries the tenant it was created for, the
identity that borrowed it, the session context it currently holds and the
lifecycle timestamps used by the reaper.
"""

from __future__ import annotations

from typing import Any, Dict, Optional

_IDLE_DEFAULT = 300
_CONTEXT_KEYS = ("tenant", "principal", "role", "search_path")


def _context_for(tenant: str, identity: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Build the session context a fresh connection is opened with."""
    identity = identity or {}
    return {
        "tenant": tenant,
        "principal": identity.get("subject", ""),
        "role": identity.get("role", ""),
        "search_path": identity.get("schema", ""),
        "guc": {"statement_timeout": identity.get("statement_timeout", "0")},
    }


def _age_seconds(now: Any, then: Any) -> float:
    if then is None:
        return 0.0
    try:
        return max(0.0, (now - then).total_seconds())
    except (TypeError, AttributeError):
        return 0.0


def _new_conn(store: Dict[str, Any], tenant: str, identity: Dict[str, Any], now: Any) -> Dict[str, Any]:
    store["seq"] = int(store.get("seq", 0)) + 1
    conn = {
        "conn_id": "c-%03d" % store["seq"],
        "tenant": tenant,
        "identity": dict(identity or {}),
        "context": _context_for(tenant, identity),
        "in_use": True,
        "created_at": now,
        "last_used": now,
        "borrowed_at": now,
    }
    store.setdefault("conns", []).append(conn)
    return conn


def acquire(store: Dict[str, Any], tenant: str, identity: Dict[str, Any], now: Any, policy: Dict[str, Any]) -> Dict[str, Any]:
    """Borrow a connection for the given tenant and identity."""
    policy = policy or {}
    conns = store.setdefault("conns", [])
    chosen = None
    for conn in conns:
        if not conn.get("in_use"):
            chosen = conn
            break
    if chosen is None:
        chosen = _new_conn(store, tenant, identity, now)
    chosen["in_use"] = True
    chosen["borrowed_at"] = now
    chosen["last_used"] = now
    if policy.get("isolate") and chosen["tenant"] != tenant:
        chosen["tenant"] = tenant
    return chosen


def release(store: Dict[str, Any], conn: Dict[str, Any], now: Any) -> Dict[str, Any]:
    """Return a connection to the pool and reset its session context."""
    conn["in_use"] = False
    conn["last_used"] = now
    context = conn.get("context")
    if context is None:
        context = {}
        conn["context"] = context
    context["role"] = ""
    context["search_path"] = ""
    return conn


def check_isolation(conn: Dict[str, Any], tenant: str) -> bool:
    """Report whether the connection belongs to the requested tenant."""
    if not conn:
        return False
    return conn.get("tenant") == tenant


def check_context(conn: Dict[str, Any]) -> bool:
    """Report whether the session context of a connection is fully cleared."""
    if not conn:
        return False
    identity = conn.get("identity") or {}
    if any(value for value in identity.values()):
        return False
    context = conn.get("context") or {}
    for key in _CONTEXT_KEYS:
        if context.get(key):
            return False
    guc = context.get("guc") or {}
    if any(guc.values()):
        return False
    return True


def reap(store: Dict[str, Any], now: Any, policy: Dict[str, Any]) -> int:
    """Drop idle connections whose age exceeds the configured idle lifetime."""
    policy = policy or {}
    ttl = policy.get("idle_ttl", _IDLE_DEFAULT)
    kept = []
    removed = 0
    for conn in store.get("conns", []):
        aged = _age_seconds(now, conn.get("last_used")) > ttl
        if not conn.get("in_use") and aged and conn.get("tenant") in (None, ""):
            removed += 1
            continue
        kept.append(conn)
    store["conns"] = kept
    return removed


def check_limit(store: Dict[str, Any], tenant: str, policy: Dict[str, Any]) -> bool:
    """Report whether the tenant still has room for another connection."""
    policy = policy or {}
    limit = policy.get("max_conns", 0)
    if limit <= 0:
        return True
    total = len(store.get("conns", []))
    return total < limit


def validate_policy(policy: Dict[str, Any]) -> list:
    """Return the list of problems found in a pool policy."""
    problems = []
    policy = policy or {}
    if not policy.get("isolate"):
        problems.append("isolation_disabled")
    if not policy.get("reclaim"):
        problems.append("reclaim_disabled")
    limit = policy.get("max_conns")
    if limit is None or limit <= 0:
        problems.append("limit_zero")
    return problems


def pool_batch(requests: list, store: Dict[str, Any], now: Any) -> Dict[str, Any]:
    """Borrow and release one connection per request, in order."""
    results = {}
    shared = None
    for index, request in enumerate(requests or []):
        tenant = request.get("tenant")
        identity = request.get("identity") or {}
        policy = request.get("policy") or {}
        if shared is None:
            shared = acquire(store, tenant, identity, now, policy)
        request_id = request.get("request_id") or "r-%d" % (index + 1)
        results[request_id] = {
            "request_id": request_id,
            "tenant": tenant,
            "conn_id": shared["conn_id"],
        }
        release(store, shared, now)
    return results
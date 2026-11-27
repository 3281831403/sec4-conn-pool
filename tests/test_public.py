from datetime import datetime

import pytest

from connpool.pool import (
    acquire,
    check_context,
    check_isolation,
    pool_batch,
    release,
)

NOW = datetime(2026, 11, 19, 9, 0)


def make_store():
    return {"conns": [], "borrows": [], "seq": 0}


def make_policy(**overrides):
    policy = {
        "isolate": True,
        "reclaim": True,
        "max_conns": 4,
        "idle_ttl": 60,
        "clear_context": True,
    }
    policy.update(overrides)
    return policy


def alice():
    return {"subject": "alice", "role": "analyst", "schema": "tenant_a"}


def bob():
    return {"subject": "bob", "role": "clerk", "schema": "tenant_b"}


def test_acquire_returns_borrowed_connection_for_tenant():
    store = make_store()
    conn = acquire(store, "tenant-a", alice(), NOW, make_policy())

    assert conn["tenant"] == "tenant-a"
    assert conn["in_use"] is True
    assert check_isolation(conn, "tenant-a") is True
    assert len(store["borrows"]) == 1
    assert store["borrows"][0]["conn_id"] == conn["conn_id"]
    assert store["borrows"][0]["tenant"] == "tenant-a"


def test_release_clears_context():
    store = make_store()
    conn = acquire(store, "tenant-a", alice(), NOW, make_policy())
    returned = release(store, conn, NOW)

    assert returned["in_use"] is False
    assert check_context(conn) is True


def test_connection_not_reused_across_tenants():
    store = make_store()
    first = acquire(store, "tenant-a", alice(), NOW, make_policy())
    release(store, first, NOW)

    second = acquire(store, "tenant-b", bob(), NOW, make_policy())

    assert second["conn_id"] != first["conn_id"]
    assert check_isolation(second, "tenant-b") is True
    assert second["identity"]["subject"] == "bob"


def test_check_context_rejects_dirty_connection():
    store = make_store()
    borrowed = acquire(store, "tenant-a", alice(), NOW, make_policy())
    assert check_context(borrowed) is False

    release(store, borrowed, NOW)
    assert check_context(borrowed) is True


def test_batch_keeps_two_tenants_independent():
    store = make_store()
    requests = [
        {"request_id": "r1", "tenant": "tenant-a", "identity": alice()},
        {"request_id": "r2", "tenant": "tenant-b", "identity": bob()},
    ]

    results = pool_batch(requests, store, NOW)

    assert results["r1"]["conn_id"] != results["r2"]["conn_id"]
    assert results["r1"]["tenant"] == "tenant-a"
    assert results["r2"]["tenant"] == "tenant-b"
    assert len(store["borrows"]) == 2
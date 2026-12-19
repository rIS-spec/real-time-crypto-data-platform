"""Unit tests for v4 reliability, DLQ, idempotency, and latency benchmark helpers."""

from scripts.dlq_test import run_simulated as run_dlq_simulated
from scripts.idempotency_test import run_simulated as run_idempotency_simulated
from scripts.load_test_kafka import make_synthetic_event, percentile


def test_percentile_empty_and_single():
    assert percentile([], 95) == 0.0
    assert percentile([42.5], 50) == 42.5
    assert percentile([42.5], 99) == 42.5


def test_percentile_interpolated():
    vals = [10.0, 20.0, 30.0, 40.0, 50.0]
    assert percentile(vals, 50) == 30.0
    assert percentile(vals, 95) == 48.0
    assert percentile(vals, 0) == 10.0
    assert percentile(vals, 100) == 50.0


def test_synthetic_event_deterministic_id():
    e1 = make_synthetic_event("run1", 0)
    e2 = make_synthetic_event("run1", 0)
    e3 = make_synthetic_event("run1", 1)
    assert e1["event_id"] == e2["event_id"]
    assert e1["event_id"] != e3["event_id"]
    assert e1["price_usd"] > 0


def test_dlq_routing_simulated():
    res = run_dlq_simulated()
    assert res["passed"] is True
    assert res["valid_passed"] == 2
    assert res["routed_to_dlq"] == 3


def test_idempotency_simulated():
    res = run_idempotency_simulated()
    assert res["passed"] is True
    assert res["inserted_run1"] == 2
    assert res["inserted_run2"] == 0
    assert res["delta_rows"] == 0

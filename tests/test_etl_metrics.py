from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

from src.cleartick.consumers.etl_postgres import (
    is_late_trade_event,
    persist_operational_metrics,
    report_and_persist_metrics,
)


class FakeCursor:
    def __init__(self, should_fail=False):
        self.should_fail = should_fail
        self.executed = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def execute(self, sql, params=()):
        if self.should_fail:
            raise RuntimeError("DB write failed")
        self.executed.append((sql, params))


class FakeConn:
    def __init__(self, should_fail=False):
        self.should_fail = should_fail
        self.cursors = []
        self.commits = 0
        self.rollbacks = 0

    def cursor(self):
        cur = FakeCursor(should_fail=self.should_fail)
        self.cursors.append(cur)
        return cur

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


def test_report_and_persist_metrics_writes_all_four_required_metrics():
    conn = FakeConn()
    run_ts = datetime(2026, 12, 8, 12, 1, 0, tzinfo=timezone.utc)

    ok = report_and_persist_metrics(
        conn,
        elapsed_seconds=60.0,
        events_processed=120,
        duplicates_dropped=7,
        late_events=3,
        lag_samples=[100.0, 200.0, 300.0, 400.0],
        run_ts=run_ts,
        consumer_group="cg_postgres_etl",
    )

    assert ok is True
    assert conn.commits == 1
    assert conn.rollbacks == 0
    assert len(conn.cursors) == 1
    sql, params = conn.cursors[0].executed[0]
    assert "INSERT INTO etl_operational_metrics" in sql
    assert "events_per_sec" in sql
    assert "avg_lag_ms" in sql
    assert "duplicates_dropped" in sql
    assert "late_event" in sql

    (
        stored_run_ts,
        stored_group,
        stored_processed,
        stored_eps,
        stored_dups,
        stored_p95,
        stored_avg_lag,
        stored_late,
    ) = params

    assert stored_run_ts == run_ts
    assert stored_group == "cg_postgres_etl"
    assert stored_processed == 120
    assert stored_eps == Decimal("2.00000000")
    assert stored_dups == 7
    assert stored_avg_lag == Decimal("250.00000000")
    assert stored_p95 == Decimal("385.00000000")
    assert stored_late == 3


def test_persist_operational_metrics_rolls_back_safely_on_error():
    conn = FakeConn(should_fail=True)
    run_ts = datetime(2026, 12, 8, 12, 1, 0, tzinfo=timezone.utc)

    ok = persist_operational_metrics(
        conn,
        run_ts=run_ts,
        consumer_group="cg_postgres_etl",
        events_processed=10,
        events_per_sec=0.5,
        duplicates_dropped=1,
        avg_lag_ms=125.0,
        p95_ingestion_lag_ms=150.0,
        late_event=2,
    )

    assert ok is False
    assert conn.commits == 0
    assert conn.rollbacks == 1


def test_is_late_trade_event_respects_finalized_buckets_and_duplicates():
    finalized = {
        ("coinbase", "BTC-USD", datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)),
    }
    prev_watermark = datetime(2026, 12, 8, 12, 1, 30, tzinfo=timezone.utc)

    # New trade landing in already-finalized 12:00 bucket -> late_event=True
    assert (
        is_late_trade_event(
            "coinbase",
            "BTC-USD",
            datetime(2026, 12, 8, 12, 0, 45, tzinfo=timezone.utc),
            inserted=1,
            finalized_buckets=finalized,
            prev_watermark=prev_watermark,
        )
        is True
    )

    # Duplicate trade (inserted == 0) must not count as late_event
    assert (
        is_late_trade_event(
            "coinbase",
            "BTC-USD",
            datetime(2026, 12, 8, 12, 0, 45, tzinfo=timezone.utc),
            inserted=0,
            finalized_buckets=finalized,
            prev_watermark=prev_watermark,
        )
        is False
    )

    # On-time trade for 12:01 (bucket end 12:02 > prev_watermark 12:01:30) -> False
    assert (
        is_late_trade_event(
            "coinbase",
            "BTC-USD",
            datetime(2026, 12, 8, 12, 1, 20, tzinfo=timezone.utc),
            inserted=1,
            finalized_buckets=finalized,
            prev_watermark=prev_watermark,
        )
        is False
    )


def test_requirements_txt_includes_aiokafka_and_confluent_kafka():
    reqs = Path("requirements.txt").read_text(encoding="utf-8").splitlines()
    normalized = [line.strip() for line in reqs if line.strip() and not line.strip().startswith("#")]
    assert any(pkg == "aiokafka" or pkg.startswith("aiokafka==") for pkg in normalized)
    assert "confluent-kafka" in normalized

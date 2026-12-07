from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from src.cleartick.reconciler.spread_alerter import (
    calculate_spread_bps,
    check_spread_rule,
    evaluate_and_alert,
)


class FakeSNSClient:
    def __init__(self, should_fail=False):
        self.published = []
        self.should_fail = should_fail

    def publish(self, TopicArn, Subject, Message):
        if self.should_fail:
            raise RuntimeError("SNS unavailable")
        self.published.append(
            {
                "TopicArn": TopicArn,
                "Subject": Subject,
                "Message": Message,
            }
        )
        return {"MessageId": f"msg-{len(self.published)}"}


class FakeCursor:
    def __init__(self, db_state):
        self.db_state = db_state
        self._rows = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def execute(self, sql, params=()):
        if "FROM fact_ohlcv_1m cb" in sql:
            self._rows = list(self.db_state["joined_ohlcv"])
        elif "INSERT INTO fact_cross_exchange_spreads_1m" in sql:
            self.db_state["upserted_spreads"].append(params)
        elif "SELECT exchange, MAX(bucket_ts)" in sql:
            self._rows = list(self.db_state["exchange_latest"])
        elif "FROM ingestion_gaps" in sql:
            self._rows = list(self.db_state["open_timeouts"])
        elif "SELECT dlq_count" in sql:
            dlq = self.db_state["dlq_count"]
            self._rows = [(dlq,)] if dlq is not None else []
        elif "SELECT MAX(alert_last_sent_at)" in sql:
            alert_key = params[0]
            last_sent = self.db_state["cooldowns"].get(alert_key)
            self._rows = [(last_sent,)]
        elif "INSERT INTO etl_operational_metrics" in sql:
            alert_key=params[1]
            sent_ts = params[2]
            self.db_state["cooldowns"][alert_key] = sent_ts
            self.db_state["metric_inserts"].append(params)

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None


class FakeConn:
    def __init__(self, db_state):
        self.db_state = db_state
        self.commits = 0
        self.rollbacks = 0

    def cursor(self):
        return FakeCursor(self.db_state)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


def test_spread_calculation_matches_guide_example():
    # Phase 3 Guide Exercise 6: (3015 - 3000) / 3007.50 * 10000 = 49.87531172 bps
    spread_bps = calculate_spread_bps(Decimal("3015.00"), Decimal("3000.00"))
    assert spread_bps == Decimal("49.87531172")
    assert spread_bps <= Decimal("50")


def test_spread_calculation_rejects_non_positive_vwap():
    with pytest.raises(ValueError):
        calculate_spread_bps(Decimal("0"), Decimal("3000.00"))


def test_fresh_vs_stale_spread_threshold_behavior():
    now = datetime(2026, 12, 7, 21, 0, tzinfo=timezone.utc)
    rows = [
        # Stale divergence (45 minutes old) should be ignored by live alert check
        {
            "symbol": "BTC-USD",
            "bucket_ts": now - timedelta(minutes=45),
            "coinbase_vwap": Decimal("91000.00"),
            "kraken_vwap": Decimal("90000.00"),
            "spread_bps": Decimal("110.49723757"),
            "status": "ALERT",
        },
        # Fresh divergence (2 minutes old) should trigger alert
        {
            "symbol": "ETH-USD",
            "bucket_ts": now - timedelta(minutes=2),
            "coinbase_vwap": Decimal("3030.00"),
            "kraken_vwap": Decimal("3000.00"),
            "spread_bps": Decimal("99.50248756"),
            "status": "ALERT",
        },
    ]

    breaches = check_spread_rule(rows, now)
    assert [row["symbol"] for row in breaches] == ["ETH-USD"]


def test_evaluate_and_alert_enforces_15_minute_cooldown():
    now = datetime(2026, 12, 7, 21, 0, tzinfo=timezone.utc)
    db_state = {
        "joined_ohlcv": [
            (
                "ETH-USD",
                now - timedelta(minutes=1),
                Decimal("3030.00"),
                Decimal("3000.00"),
            ),
        ],
        "upserted_spreads": [],
        "exchange_latest": [
            ("coinbase", now - timedelta(minutes=1)),
            ("kraken", now - timedelta(minutes=1)),
        ],
        "open_timeouts": [],
        "dlq_count": 0,
        "cooldowns": {},
        "metric_inserts": [],
    }
    conn = FakeConn(db_state)
    sns = FakeSNSClient()

    # First run sends SNS email and records cooldown timestamp
    first = evaluate_and_alert(conn, sns, "arn:aws:sns:test:topic", now_utc=now)
    assert first["spreads_upserted"] == 1
    assert first["alerts"] == {"SPREAD_DIVERGENCE": "SENT"}
    assert len(sns.published) == 1
    assert "ETH-USD" in sns.published[0]["Message"]
    assert db_state["upserted_spreads"][0][5] == "ALERT"

    # Second run 5 minutes later (feeds still healthy) is blocked by 15-minute cooldown
    db_state["exchange_latest"] = [
        ("coinbase", now + timedelta(minutes=4)),
        ("kraken", now + timedelta(minutes=4)),
    ]
    second = evaluate_and_alert(
        conn,
        sns,
        "arn:aws:sns:test:topic",
        now_utc=now + timedelta(minutes=5),
    )
    assert second["alerts"] == {"SPREAD_DIVERGENCE": "COOLDOWN"}
    assert len(sns.published) == 1

    # Third run 16 minutes later (with fresh candle) sends again
    db_state["joined_ohlcv"] = [
        (
            "ETH-USD",
            now + timedelta(minutes=15),
            Decimal("3030.00"),
            Decimal("3000.00"),
        ),
    ]
    db_state["exchange_latest"] = [
        ("coinbase", now + timedelta(minutes=15)),
        ("kraken", now + timedelta(minutes=15)),
    ]
    third = evaluate_and_alert(
        conn,
        sns,
        "arn:aws:sns:test:topic",
        now_utc=now + timedelta(minutes=16),
    )
    assert third["alerts"] == {"SPREAD_DIVERGENCE": "SENT"}
    assert len(sns.published) == 2


def test_silence_dlq_and_sns_error_handling():
    now = datetime(2026, 12, 7, 21, 0, tzinfo=timezone.utc)
    db_state = {
        "joined_ohlcv": [],
        "upserted_spreads": [],
        "exchange_latest": [
            ("coinbase", now - timedelta(minutes=5)),  # 4 min since bucket end > 3m
            ("kraken", now - timedelta(minutes=1)),
        ],
        "open_timeouts": [],
        "dlq_count": 25,  # > default 10
        "cooldowns": {},
        "metric_inserts": [],
    }
    conn = FakeConn(db_state)
    failing_sns = FakeSNSClient(should_fail=True)

    # SNS failure must roll back and NOT record a cooldown timestamp
    failed = evaluate_and_alert(
        conn,
        failing_sns,
        "arn:aws:sns:test:topic",
        now_utc=now,
    )
    assert failed["alerts"] == {
        "FEED_SILENCE": "ERROR",
        "DLQ_THRESHOLD": "ERROR",
    }
    assert db_state["cooldowns"] == {}
    assert conn.rollbacks == 2

    # Subsequent run with working SNS succeeds because cooldown was not poisoned
    working_sns = FakeSNSClient(should_fail=False)
    recovered = evaluate_and_alert(
        conn,
        working_sns,
        "arn:aws:sns:test:topic",
        now_utc=now,
    )
    assert recovered["alerts"] == {
        "FEED_SILENCE": "SENT",
        "DLQ_THRESHOLD": "SENT",
    }
    assert len(working_sns.published) == 2


def test_old_ended_heartbeat_timeout_does_not_alert_when_feed_is_live():
    now = datetime(2026, 12, 7, 21, 0, tzinfo=timezone.utc)
    db_state = {
        "joined_ohlcv": [],
        "upserted_spreads": [],
        "exchange_latest": [
            ("coinbase", now - timedelta(minutes=1)),
            ("kraken", now - timedelta(minutes=1)),
        ],
        # Historical 5-minute outage ended 2 hours ago and is still OPEN awaiting healing
        "open_timeouts": [
            (
                "coinbase",
                now - timedelta(hours=2, minutes=5),
                now - timedelta(hours=2),
            ),
        ],
        "dlq_count": 0,
        "cooldowns": {},
        "metric_inserts": [],
    }
    conn = FakeConn(db_state)
    sns = FakeSNSClient()

    result = evaluate_and_alert(conn, sns, "arn:aws:sns:test:topic", now_utc=now)
    assert result["alerts"] == {}
    assert len(sns.published) == 0

"""Unit tests for the card transaction pipeline. Run with: pytest -q
They use Beam's DirectRunner and TestStream, so no GCP account is needed."""

import json
import os
import sys

import apache_beam as beam
import pytest
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.test_stream import TestStream
from apache_beam.testing.util import assert_that, equal_to
from apache_beam.transforms.window import TimestampedValue

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from card_txn_pipeline import (  # noqa: E402
    DEAD_LETTER,
    VALID,
    AddEventTimestamp,
    CategoryWindowTotals,
    ParseAndValidate,
    parse_event_ts,
)


def txn(txn_id, category="grocery", amount=10.0, status="APPROVED", event_ts="2026-03-15T10:00:30Z"):
    return json.dumps({
        "txn_id": txn_id, "card_id": "C0000001", "merchant_id": "M000001",
        "merchant_category": category, "state": "TX", "amount_usd": amount,
        "status": status, "event_ts": event_ts,
    })


def test_parse_event_ts_accepts_z_and_offset():
    assert parse_event_ts("2026-03-15T10:00:00Z") == parse_event_ts("2026-03-15T05:00:00-05:00")


def test_valid_and_dead_letter_split():
    inputs = [
        txn("T1"),
        txn("T2", category="  FUEL "),
        "not json at all",
        json.dumps({"txn_id": "T3"}),                    # missing fields
        txn("T4", amount=-5),                            # bad amount
        txn("T5", status="PENDING"),                     # bad status
        txn("T6", event_ts="yesterday"),                 # bad timestamp
    ]
    with TestPipeline() as p:
        out = p | beam.Create(inputs) | beam.ParDo(ParseAndValidate()).with_outputs(DEAD_LETTER, main=VALID)
        assert_that(
            out[VALID] | "ValidKeys" >> beam.Map(lambda r: (r["txn_id"], r["merchant_category"])),
            equal_to([("T1", "grocery"), ("T2", "fuel")]),
            label="valid",
        )
        assert_that(
            out[DEAD_LETTER] | "DeadCount" >> beam.combiners.Count.Globally(),
            equal_to([5]),
            label="dead",
        )


def test_batch_window_totals():
    inputs = [
        txn("T1", "grocery", 10.0, event_ts="2026-03-15T10:00:30Z"),
        txn("T2", "grocery", 15.5, "DECLINED", event_ts="2026-03-15T10:04:59Z"),
        txn("T3", "grocery", 7.0, event_ts="2026-03-15T10:05:00Z"),   # next window
        txn("T4", "travel", 300.0, event_ts="2026-03-15T10:01:00Z"),
    ]
    with TestPipeline() as p:
        rows = (
            p
            | beam.Create(inputs)
            | beam.ParDo(ParseAndValidate()).with_outputs(DEAD_LETTER, main=VALID)
        )[VALID] | beam.ParDo(AddEventTimestamp()) | CategoryWindowTotals(300, 600, streaming=False)
        assert_that(
            rows | beam.Map(lambda r: (r["window_start"][11:16], r["merchant_category"], r["txns"],
                                       r["total_usd"], r["declined_txns"])),
            equal_to([
                ("10:00", "grocery", 2, 25.5, 1),
                ("10:05", "grocery", 1, 7.0, 0),
                ("10:00", "travel", 1, 300.0, 0),
            ]),
        )


def _rec(txn_id, category="grocery", amount=10.0):
    return {"txn_id": txn_id, "card_id": "C1", "merchant_category": category,
            "amount_usd": amount, "status": "APPROVED", "event_ts": "unused"}


def test_late_data_updates_then_gets_dropped():
    """The key streaming lesson:
    - an element inside the window fires ON_TIME when the watermark passes 300s
    - a late element within allowed lateness (600s) fires a LATE pane with the
      ACCUMULATED total (2 txns)
    - an element arriving after the watermark passes window end + lateness is dropped
    """
    stream = (
        TestStream()
        .advance_watermark_to(0)
        .add_elements([TimestampedValue(_rec("A", amount=10.0), 10)])
        .advance_watermark_to(310)                                     # window [0, 300) closes -> ON_TIME
        .add_elements([TimestampedValue(_rec("B", amount=5.0), 20)])   # late but within lateness -> LATE
        .advance_watermark_to(1000)                                     # past 300 + 600
        .add_elements([TimestampedValue(_rec("C", amount=99.0), 30)])  # too late -> dropped
        .advance_watermark_to_infinity()
    )
    options = PipelineOptions()
    options.view_as(StandardOptions).streaming = True
    with TestPipeline(options=options) as p:
        rows = p | stream | CategoryWindowTotals(window_seconds=300, allowed_lateness_seconds=600)
        assert_that(
            rows | beam.Map(lambda r: (r["pane_timing"], r["txns"], r["total_usd"])),
            equal_to([("ON_TIME", 1, 10.0), ("LATE", 2, 15.0)]),
        )


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q"]))

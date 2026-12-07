"""Card transaction pipeline for Apache Beam / Dataflow.

Two modes share the same parsing, validation and windowing code:

  streaming:  Pub/Sub subscription -> parse/validate -> BigQuery (raw rows)
                                                     -> 5-minute window totals -> BigQuery
                                                     -> dead letters -> BigQuery
  batch:      JSON-lines files in GCS -> the same steps, loaded with BigQuery load jobs

Run locally (batch, DirectRunner, no GCP needed except the output step):
  python card_txn_pipeline.py --mode batch --input_files sample.jsonl --dry_run

Run on Dataflow (streaming):
  python card_txn_pipeline.py --mode streaming \
    --input_subscription projects/$PROJECT/subscriptions/card-txn-dataflow \
    --output_table $PROJECT:dev_raw.card_txn_stream \
    --agg_table $PROJECT:dev_curated.card_txn_5min \
    --dead_letter_table $PROJECT:dev_raw.card_txn_dead_letter \
    --runner DataflowRunner --project $PROJECT --region us-central1 \
    --temp_location gs://$BUCKET/tmp --service_account_email pipeline-dev@$PROJECT.iam.gserviceaccount.com
"""

from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timezone

import apache_beam as beam
from apache_beam import window
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.transforms.trigger import AccumulationMode, AfterCount, AfterWatermark

VALID_STATUSES = {"APPROVED", "DECLINED", "REVERSED"}
REQUIRED_FIELDS = ("txn_id", "card_id", "merchant_category", "amount_usd", "event_ts")
DEAD_LETTER = "dead_letter"
VALID = "valid"

# Pane timing codes from apache_beam.utils.windowed_value.PaneInfoTiming
PANE_TIMING = {0: "EARLY", 1: "ON_TIME", 2: "LATE", 3: "UNKNOWN"}

TXN_SCHEMA = (
    "txn_id:STRING,card_id:STRING,merchant_id:STRING,merchant_category:STRING,"
    "state:STRING,amount_usd:FLOAT,status:STRING,event_ts:TIMESTAMP,ingest_ts:TIMESTAMP"
)
AGG_SCHEMA = (
    "window_start:TIMESTAMP,window_end:TIMESTAMP,merchant_category:STRING,txns:INTEGER,"
    "total_usd:FLOAT,declined_txns:INTEGER,pane_timing:STRING,pane_index:INTEGER,"
    "is_last_pane:BOOLEAN,emitted_at:TIMESTAMP"
)
DEAD_LETTER_SCHEMA = "raw:STRING,error:STRING,received_at:TIMESTAMP"


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def parse_event_ts(value: str) -> float:
    """ISO-8601 string ('2026-03-15T10:00:00Z' or with an offset) -> epoch seconds."""
    text = value.strip().replace("Z", "+00:00")
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


class ParseAndValidate(beam.DoFn):
    """JSON text -> clean dict on the main output, or a dead-letter record."""

    def process(self, element):
        raw = element.decode("utf-8") if isinstance(element, (bytes, bytearray)) else str(element)
        try:
            rec = json.loads(raw)
            if not isinstance(rec, dict):
                raise ValueError("message is not a JSON object")
            missing = [f for f in REQUIRED_FIELDS if rec.get(f) in (None, "")]
            if missing:
                raise ValueError(f"missing fields: {missing}")
            amount = float(rec["amount_usd"])
            if amount <= 0:
                raise ValueError(f"amount_usd must be > 0, got {amount}")
            status = str(rec.get("status") or "APPROVED").upper()
            if status not in VALID_STATUSES:
                raise ValueError(f"unknown status {status!r}")
            event_seconds = parse_event_ts(str(rec["event_ts"]))
            yield {
                "txn_id": str(rec["txn_id"]),
                "card_id": str(rec["card_id"]),
                "merchant_id": rec.get("merchant_id"),
                "merchant_category": str(rec["merchant_category"]).strip().lower(),
                "state": (rec.get("state") or None),
                "amount_usd": round(amount, 2),
                "status": status,
                "event_ts": datetime.fromtimestamp(event_seconds, tz=timezone.utc).isoformat(),
                "ingest_ts": utc_now_iso(),
            }
        except Exception as err:  # noqa: BLE001 — every bad record goes to the dead-letter output
            yield beam.pvalue.TaggedOutput(
                DEAD_LETTER,
                {"raw": raw[:10000], "error": f"{type(err).__name__}: {err}", "received_at": utc_now_iso()},
            )


class AddEventTimestamp(beam.DoFn):
    """Batch mode: stamp each element with its event time so windows use event time.
    (Streaming mode gets event time from the Pub/Sub 'event_ts_ms' attribute instead.)"""

    def process(self, rec):
        yield window.TimestampedValue(rec, parse_event_ts(rec["event_ts"]))


class TxnTotalsFn(beam.CombineFn):
    """(count, amount, declined) summed per key. A full CombineFn, so Beam can
    pre-combine on each worker before the shuffle (like a map-side combiner)."""

    def create_accumulator(self):
        return (0, 0.0, 0)

    def add_input(self, acc, value):
        return (acc[0] + value[0], acc[1] + value[1], acc[2] + value[2])

    def merge_accumulators(self, accumulators):
        count, amount, declined = 0, 0.0, 0
        for c, a, d in accumulators:
            count, amount, declined = count + c, amount + a, declined + d
        return (count, amount, declined)

    def extract_output(self, acc):
        return acc


class FormatWindowRow(beam.DoFn):
    def process(self, element, win=beam.DoFn.WindowParam, pane=beam.DoFn.PaneInfoParam):
        category, (count, amount, declined) = element
        yield {
            "window_start": win.start.to_utc_datetime().replace(tzinfo=timezone.utc).isoformat(),
            "window_end": win.end.to_utc_datetime().replace(tzinfo=timezone.utc).isoformat(),
            "merchant_category": category,
            "txns": count,
            "total_usd": round(amount, 2),
            "declined_txns": declined,
            "pane_timing": PANE_TIMING.get(pane.timing, "UNKNOWN"),
            "pane_index": pane.index,
            "is_last_pane": pane.is_last,
            "emitted_at": utc_now_iso(),
        }


class CategoryWindowTotals(beam.PTransform):
    """Fixed event-time windows per merchant category.

    - Fires ON_TIME when the watermark passes the end of the window.
    - Late data (up to allowed_lateness) fires a LATE pane with the UPDATED total
      (ACCUMULATING mode), so downstream keeps the row with the highest pane_index.
    - Data later than allowed_lateness is dropped.

    With streaming=False (bounded input) all data is present before the window
    closes, so the late-data trigger is not used and each window fires once.
    """

    def __init__(self, window_seconds: int = 300, allowed_lateness_seconds: int = 600, streaming: bool = True):
        super().__init__()
        self.window_seconds = window_seconds
        self.allowed_lateness_seconds = allowed_lateness_seconds
        self.streaming = streaming

    def expand(self, pcoll):
        if self.streaming:
            windowing = beam.WindowInto(
                window.FixedWindows(self.window_seconds),
                trigger=AfterWatermark(late=AfterCount(1)),
                allowed_lateness=self.allowed_lateness_seconds,
                accumulation_mode=AccumulationMode.ACCUMULATING,
            )
        else:
            windowing = beam.WindowInto(window.FixedWindows(self.window_seconds))
        return (
            pcoll
            | "FixedWindows" >> windowing
            | "KeyByCategory" >> beam.Map(
                lambda r: (r["merchant_category"], (1, r["amount_usd"], 1 if r["status"] == "DECLINED" else 0))
            )
            | "SumPerCategory" >> beam.CombinePerKey(TxnTotalsFn())
            | "FormatRow" >> beam.ParDo(FormatWindowRow())
        )


def build_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", choices=["streaming", "batch"], required=True)
    parser.add_argument("--input_subscription", help="projects/P/subscriptions/S (streaming)")
    parser.add_argument("--input_files", help="gs://bucket/path/*.jsonl or a local glob (batch)")
    parser.add_argument("--output_table", help="PROJECT:DATASET.TABLE for clean rows")
    parser.add_argument("--agg_table", help="PROJECT:DATASET.TABLE for window totals")
    parser.add_argument("--dead_letter_table", help="PROJECT:DATASET.TABLE for rejected records")
    parser.add_argument("--window_seconds", type=int, default=300)
    parser.add_argument("--allowed_lateness_seconds", type=int, default=600)
    parser.add_argument("--dry_run", action="store_true", help="print results instead of writing to BigQuery")
    return parser.parse_known_args(argv)


def write_bq(pcoll, label, table, schema, streaming, partition_field=None, cluster_fields=None):
    extra = {}
    if partition_field:
        extra["timePartitioning"] = {"type": "DAY", "field": partition_field}
    if cluster_fields:
        extra["clustering"] = {"fields": cluster_fields}
    method = (
        beam.io.WriteToBigQuery.Method.STREAMING_INSERTS
        if streaming
        else beam.io.WriteToBigQuery.Method.FILE_LOADS
    )
    return pcoll | label >> beam.io.WriteToBigQuery(
        table=table,
        schema=schema,
        create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
        write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
        method=method,
        additional_bq_parameters=extra or None,
    )


def run(argv=None):
    args, beam_args = build_args(argv)
    streaming = args.mode == "streaming"
    options = PipelineOptions(beam_args, save_main_session=True)
    options.view_as(StandardOptions).streaming = streaming

    if streaming and not args.input_subscription:
        raise SystemExit("--input_subscription is required in streaming mode")
    if not streaming and not args.input_files:
        raise SystemExit("--input_files is required in batch mode")
    if not args.dry_run and not all([args.output_table, args.agg_table, args.dead_letter_table]):
        raise SystemExit("--output_table, --agg_table and --dead_letter_table are required unless --dry_run")

    with beam.Pipeline(options=options) as p:
        if streaming:
            messages = p | "ReadPubSub" >> beam.io.ReadFromPubSub(
                subscription=args.input_subscription,
                timestamp_attribute="event_ts_ms",  # event time drives the watermark
            )
        else:
            messages = p | "ReadFiles" >> beam.io.ReadFromText(args.input_files)

        parsed = messages | "ParseAndValidate" >> beam.ParDo(ParseAndValidate()).with_outputs(
            DEAD_LETTER, main=VALID
        )
        valid = parsed[VALID]
        dead = parsed[DEAD_LETTER]
        if not streaming:
            valid = valid | "EventTime" >> beam.ParDo(AddEventTimestamp())

        totals = valid | "CategoryTotals" >> CategoryWindowTotals(
            args.window_seconds, args.allowed_lateness_seconds, streaming=streaming
        )

        if args.dry_run:
            valid | "PrintValid" >> beam.Map(lambda r: logging.info("VALID %s", r))
            totals | "PrintTotals" >> beam.Map(lambda r: logging.info("TOTAL %s", r))
            dead | "PrintDead" >> beam.Map(lambda r: logging.info("DEAD %s", r))
        else:
            write_bq(valid, "WriteTxns", args.output_table, TXN_SCHEMA, streaming,
                     partition_field="event_ts", cluster_fields=["merchant_category", "card_id"])
            write_bq(totals, "WriteTotals", args.agg_table, AGG_SCHEMA, streaming,
                     partition_field="window_start", cluster_fields=["merchant_category"])
            write_bq(dead, "WriteDeadLetters", args.dead_letter_table, DEAD_LETTER_SCHEMA, streaming,
                     partition_field="received_at")


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run()

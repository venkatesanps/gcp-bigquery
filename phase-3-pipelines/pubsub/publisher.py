"""Synthetic card transaction generator.

Publishes JSON events to Pub/Sub, or writes them to a JSON-lines file for batch runs.
A share of events are LATE (event time several minutes in the past) and a share
are MALFORMED, so the pipeline's late-data and dead-letter paths get exercised.

Publish for 5 minutes at 20 events/second:
  pip install google-cloud-pubsub
  python publisher.py pubsub --project $PROJECT --topic card-txn --rate 20 --duration 300

Write a batch file (no GCP needed):
  python publisher.py file --out sample.jsonl --count 5000 --date 2026-03-15
"""

from __future__ import annotations

import argparse
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

CATEGORIES = ["grocery", "fuel", "travel", "dining", "online", "utilities", "healthcare", "entertainment"]
STATES = ["TX", "NC", "CA", "NY", "FL", "AZ", "IL", "GA"]


def make_event(event_time: datetime, late_pct: float, bad_pct: float, rng: random.Random) -> tuple[str, datetime]:
    """Return (json_text, event_time_used)."""
    if rng.random() < late_pct:
        event_time = event_time - timedelta(minutes=rng.randint(6, 20))  # some within, some past lateness
    record = {
        "txn_id": f"S{uuid.uuid4().hex[:16]}",
        "card_id": f"C{rng.randrange(200000):07d}",
        "merchant_id": f"M{rng.randrange(20000):06d}",
        "merchant_category": rng.choice(CATEGORIES),
        "state": rng.choice(STATES),
        "amount_usd": round(2.718281828 ** (rng.random() * 6), 2),
        "status": "DECLINED" if rng.random() < 0.02 else "APPROVED",
        "event_ts": event_time.isoformat().replace("+00:00", "Z"),
    }
    if rng.random() < bad_pct:
        corruption = rng.choice(["drop_field", "negative", "bad_status", "not_json"])
        if corruption == "drop_field":
            record.pop("card_id")
        elif corruption == "negative":
            record["amount_usd"] = -record["amount_usd"]
        elif corruption == "bad_status":
            record["status"] = "PENDING"
        else:
            return "{broken json " + record["txn_id"], event_time
    return json.dumps(record), event_time


def publish(args: argparse.Namespace) -> None:
    from google.cloud import pubsub_v1  # imported here so file mode needs no GCP libraries

    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(args.project, args.topic)
    rng = random.Random(args.seed)
    interval = 1.0 / args.rate
    end = time.time() + args.duration
    sent = 0
    futures = []
    while time.time() < end:
        payload, event_time = make_event(datetime.now(timezone.utc), args.late_pct, args.bad_pct, rng)
        # The pipeline reads event time from this attribute (milliseconds since epoch).
        futures.append(
            publisher.publish(
                topic_path,
                payload.encode("utf-8"),
                event_ts_ms=str(int(event_time.timestamp() * 1000)),
            )
        )
        sent += 1
        if sent % 500 == 0:
            for f in futures:
                f.result(timeout=60)
            futures.clear()
            print(f"published {sent} events")
        time.sleep(interval)
    for f in futures:
        f.result(timeout=60)
    print(f"done: published {sent} events to {topic_path}")


def write_file(args: argparse.Namespace) -> None:
    rng = random.Random(args.seed)
    day = datetime.fromisoformat(args.date).replace(tzinfo=timezone.utc)
    with open(args.out, "w", encoding="utf-8") as fh:
        for _ in range(args.count):
            event_time = day + timedelta(seconds=rng.randrange(86400))
            payload, _ = make_event(event_time, 0.0, args.bad_pct, rng)
            fh.write(payload + "\n")
    print(f"wrote {args.count} events for {args.date} to {args.out}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="target", required=True)

    p = sub.add_parser("pubsub", help="publish to a Pub/Sub topic")
    p.add_argument("--project", required=True)
    p.add_argument("--topic", default="card-txn")
    p.add_argument("--rate", type=float, default=20.0, help="events per second")
    p.add_argument("--duration", type=int, default=300, help="seconds to run")
    p.add_argument("--late-pct", type=float, default=0.05)
    p.add_argument("--bad-pct", type=float, default=0.01)
    p.add_argument("--seed", type=int, default=None)
    p.set_defaults(func=publish)

    f = sub.add_parser("file", help="write a JSON-lines file for batch mode")
    f.add_argument("--out", required=True)
    f.add_argument("--count", type=int, default=5000)
    f.add_argument("--date", default="2026-03-15", help="YYYY-MM-DD; events spread over this day")
    f.add_argument("--bad-pct", type=float, default=0.01)
    f.add_argument("--seed", type=int, default=42)
    f.set_defaults(func=write_file)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()

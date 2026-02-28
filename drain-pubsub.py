#!/usr/bin/env python3
"""Drain (pull + ack) ALL messages from every Pub/Sub subscription in the project.

Usage:
    python scripts/drain-pubsub.py                           # default project
    python scripts/drain-pubsub.py --project banking-ekyc-487718
    python scripts/drain-pubsub.py --dry-run                 # print messages without acking
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from concurrent.futures import TimeoutError as FuturesTimeout

from google.cloud import pubsub_v1


def drain_subscription(
    project_id: str,
    subscription_id: str,
    *,
    dry_run: bool = False,
    timeout: float = 10.0,
) -> int:
    """Pull and ack all pending messages on *subscription_id*.

    Uses a streaming-pull subscriber with a short timeout so it stops
    automatically when no more messages arrive.

    Returns the number of messages acknowledged.
    """
    subscriber = pubsub_v1.SubscriberClient()
    sub_path = subscriber.subscription_path(project_id, subscription_id)

    acked = 0

    def callback(message: pubsub_v1.subscriber.message.Message) -> None:
        nonlocal acked
        try:
            data = json.loads(message.data.decode("utf-8"))
        except Exception:
            data = message.data.decode("utf-8", errors="replace")

        print(
            f"  [{subscription_id}] msg_id={message.message_id}  "
            f"publish_time={message.publish_time}  data={data}"
        )

        if not dry_run:
            message.ack()
        acked += 1

    streaming_pull = subscriber.subscribe(sub_path, callback=callback)
    print(f"\n>>> Draining {sub_path}  (timeout={timeout}s, dry_run={dry_run})")

    try:
        streaming_pull.result(timeout=timeout)
    except FuturesTimeout:
        streaming_pull.cancel()
        streaming_pull.result()  # block until clean shutdown
    except Exception as exc:
        streaming_pull.cancel()
        print(f"  ERROR: {exc}", file=sys.stderr)

    print(f"  ✓ {acked} message(s) {'printed' if dry_run else 'acked'}")
    return acked


def main() -> None:
    parser = argparse.ArgumentParser(description="Drain all Pub/Sub subscriptions")
    parser.add_argument(
        "--project", default="banking-ekyc-487718", help="GCP project ID"
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=10.0,
        help="Seconds to wait per subscription before moving on (default: 10)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print messages but do NOT ack them",
    )
    args = parser.parse_args()

    subscriber = pubsub_v1.SubscriberClient()
    project_path = f"projects/{args.project}"

    # Discover all subscriptions
    subs = list(subscriber.list_subscriptions(request={"project": project_path}))
    print(f"Found {len(subs)} subscription(s) in project {args.project}:\n")
    for s in subs:
        print(f"  • {s.name}  →  {s.topic}")

    total = 0
    for s in subs:
        # subscription name is fully qualified, extract short id
        sub_id = s.name.split("/")[-1]
        total += drain_subscription(
            args.project, sub_id, dry_run=args.dry_run, timeout=args.timeout
        )

    print(f"\n{'='*60}")
    print(f"Done. Total messages {'printed' if args.dry_run else 'acked'}: {total}")


if __name__ == "__main__":
    main()

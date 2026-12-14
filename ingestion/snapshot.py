"""Complete snapshot comparison. Run with ``python -m ingestion.snapshot``."""

import argparse
import json
from pathlib import Path

from .contracts import (change_envelope, digest, product_hash, timestamp,
                        validate_snapshot)


def compare(current, previous=None, run_id=None):
    now = validate_snapshot(current)
    old = validate_snapshot(previous) if previous is not None else {}
    if previous is not None:
        if (current["source"], current["scope"]) != (previous["source"], previous["scope"]):
            raise ValueError("cannot compare different sources/scopes")
        if timestamp(current["observed_at"]) < timestamp(previous["observed_at"]):
            raise ValueError("current snapshot precedes baseline")
        if current["snapshot_id"] == previous["snapshot_id"] and digest(current) != digest(previous):
            raise ValueError("conflicting snapshot identity")
    events = []
    for sku in sorted(now.keys() | old.keys()):
        before, after = old.get(sku), now.get(sku)
        if before is not None and after is not None and product_hash(before) == product_hash(after):
            continue
        operation = "INSERT" if before is None else "DELETE" if after is None else "UPDATE"
        events.append(change_envelope(
            source=current["source"], scope=current["scope"],
            run_id=run_id or current["snapshot_id"],
            event_id=digest([current["source"], current["scope"], current["snapshot_id"], sku]),
            sku=sku, operation=operation, payload_mode="full",
            observed_at=current["observed_at"],
            source_effective_at=after["updated_at"] if after else None,
            before=before, after=after))
    return events


def main():
    from .archive import write_run

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--current", required=True, type=Path)
    parser.add_argument("--previous", type=Path)
    parser.add_argument("--output", type=Path, default=Path("output"))
    parser.add_argument("--run-id")
    parser.add_argument("--max-records", type=int, default=1000)
    parser.add_argument("--max-bytes", type=int, default=1_000_000)
    args = parser.parse_args()
    try:
        current = json.loads(args.current.read_text(encoding="utf-8"))
        previous = json.loads(args.previous.read_text(encoding="utf-8")) if args.previous else None
        manifest = write_run(current, previous, args.output, run_id=args.run_id,
                             max_records=args.max_records, max_bytes=args.max_bytes)
    except (ValueError, OSError) as exc:
        parser.exit(1, f"snapshot rejected: {exc}\n")
    print(manifest)


if __name__ == "__main__":
    main()

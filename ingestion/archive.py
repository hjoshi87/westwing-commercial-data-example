"""Local stand-in for an immutable S3 archive; no AWS calls."""

import gzip
import hashlib
import json
import os
import re
import tempfile
from pathlib import Path
from collections import Counter

from .contracts import canonical
from .snapshot import compare


def file_metadata(path, kind, records):
    with path.open('rb') as stream:
        checksum = hashlib.file_digest(stream, 'sha256').hexdigest()
    return dict(name=path.name, kind=kind, records=records,
                bytes=path.stat().st_size, sha256=checksum)


def batches(records, max_records, max_bytes):
    """Limits refer to records and uncompressed UTF-8 bytes per JSONL file."""
    if max_records < 1 or max_bytes < 1:
        raise ValueError("batch limits must be positive")
    batch, size = [], 0
    for record in records:
        line = canonical(record) + b"\n"
        if len(line) > max_bytes:
            raise ValueError("single event exceeds max_bytes")
        if batch and (len(batch) == max_records or size + len(line) > max_bytes):
            yield b"".join(batch), len(batch)
            batch, size = [], 0
        batch.append(line)
        size += len(line)
    if batch:
        yield b"".join(batch), len(batch)


def check_existing(path, expected):
    if path.exists() and file_metadata(path, expected['kind'], expected['records']) != expected:
        raise ValueError(f'immutable content conflict: {path.name}')


def write_run(current, previous, root, *, run_id=None, max_records=1000, max_bytes=1_000_000):
    # Full snapshot comparison is intentionally in-memory for this tiny example.
    events = compare(current, previous, run_id)
    run_id = current["snapshot_id"] if run_id is None else run_id
    identity = (current["source"], current["scope"], run_id)
    if any(not isinstance(s, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", s)
           for s in identity):
        raise ValueError("source, scope and run_id must be safe path components")
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    folder = root.joinpath(*identity)
    # Spool to disk instead of retaining every compressed file in memory. Same
    # filesystem permits atomic hard-link publication; this is not an S3 client.
    with tempfile.TemporaryDirectory(dir=root) as temporary:
        staging = Path(temporary)
        planned = []
        encoder = json.JSONEncoder(sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False)
        for label, snapshot in (("current", current), ("previous", previous)):
            if snapshot is None:
                continue
            path = staging / f'raw-{label}.json.gz'
            with path.open('wb') as target:
                with gzip.GzipFile(filename='', fileobj=target, mode='wb', mtime=0) as stream:
                    for chunk in encoder.iterencode(snapshot):
                        stream.write(chunk.encode('utf-8'))
            planned.append(file_metadata(path, 'raw', 1))
        for number, (data, count) in enumerate(batches(events, max_records, max_bytes), 1):
            path = staging / f'changes-{number:04d}.jsonl.gz'
            with path.open('wb') as target:
                with gzip.GzipFile(filename='', fileobj=target, mode='wb', mtime=0) as stream:
                    stream.write(data)
            planned.append(file_metadata(path, 'changes', count))
        counts = Counter(e['operation'] for e in events)
        manifest = dict(format_version=1, complete=True, source=current['source'],
                        scope=current['scope'], run_id=run_id, snapshot_id=current['snapshot_id'],
                        previous_snapshot_id=previous['snapshot_id'] if previous else None,
                        observed_at=current['observed_at'],
                        counts={op: counts[op] for op in ('INSERT','UPDATE','DELETE')}, files=planned)
        (staging / 'manifest.json').write_bytes(canonical(manifest) + b'\n')
        # Validate all existing paths before publishing any conflicting content.
        all_files = planned + [file_metadata(staging / 'manifest.json', 'manifest', 1)]
        for item in all_files:
            check_existing(folder / item['name'], item)
        folder.mkdir(parents=True, exist_ok=True)
        for item in all_files:  # Manifest is LAST. Orphan files are never loadable.
            path = folder / item['name']
            try:
                os.link(staging / item['name'], path)
            except FileExistsError:
                check_existing(path, item)  # Identical replay or concurrent conflict.
    return folder / 'manifest.json'


def verify_manifest(path):
    """Consumers must call this gate before considering files eligible for load."""
    path = Path(path)
    try:
        manifest = json.loads(path.read_bytes())
        if (manifest.get("format_version") != 1 or manifest.get("complete") is not True
                or not isinstance(manifest.get("files"), list)):
            raise ValueError("uncommitted/invalid manifest")
        counts = {op: 0 for op in ("INSERT", "UPDATE", "DELETE")}
        names, event_ids = set(), set()
        raw = {}
        derived_events = []
        for item in manifest["files"]:
            name = item["name"]
            if (not re.fullmatch(r"(raw-(current|previous)\.json|changes-[0-9]+\.jsonl)\.gz", name)
                    or name in names):
                raise ValueError("unsafe/duplicate manifest file")
            names.add(name)
            data = (path.parent / name).read_bytes()
            if len(data) != item["bytes"] or hashlib.sha256(data).hexdigest() != item["sha256"]:
                raise ValueError("file checksum/size mismatch")
            unpacked = gzip.decompress(data)
            if item["kind"] == "raw" and name.startswith("raw-"):
                raw[name] = json.loads(unpacked)
                actual_count = 1
            elif item["kind"] == "changes" and name.startswith("changes-"):
                records = [json.loads(line) for line in unpacked.splitlines()]
                derived_events.extend(records)
                actual_count = len(records)
                for event in records:
                    if (event["event_id"] in event_ids or any(
                            event[k] != manifest[k] for k in ("source", "scope", "run_id"))):
                        raise ValueError("duplicate or wrong-scope event")
                    event_ids.add(event["event_id"])
                    counts[event["operation"]] += 1
            else:
                raise ValueError("invalid file kind")
            if type(item["records"]) is not int or actual_count != item["records"]:
                raise ValueError("file record count mismatch")
        current = raw["raw-current.json.gz"]
        previous = raw.get("raw-previous.json.gz")
        expected = compare(current, previous, manifest["run_id"])
        if (counts != manifest["counts"] or event_ids != {e["event_id"] for e in expected}
                or canonical(sorted(derived_events, key=lambda e: e["sku"])) != canonical(expected)
                or current["snapshot_id"] != manifest["snapshot_id"]
                or (previous["snapshot_id"] if previous else None) != manifest["previous_snapshot_id"]
                or any(current[k] != manifest[k] for k in ("source", "scope", "observed_at"))):
            raise ValueError("manifest metadata/count mismatch")
        return manifest
    except (OSError, EOFError, KeyError, TypeError, AttributeError) as exc:
        raise ValueError("incomplete/invalid archive") from exc


def main():
    import argparse

    parser = argparse.ArgumentParser(description="Verify a local immutable run")
    parser.add_argument("manifest", type=Path)
    args = parser.parse_args()
    try:
        result = verify_manifest(args.manifest)
    except ValueError as exc:
        parser.exit(1, f"manifest rejected: {exc}\n")
    print(json.dumps({"run_id": result["run_id"], "counts": result["counts"],
                      "files": len(result["files"])}, sort_keys=True))


if __name__ == "__main__":
    main()

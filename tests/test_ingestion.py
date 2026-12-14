"""Focused offline checks; every temporary file stays inside this example."""

import copy
import csv
import gzip
import json
from pathlib import Path
import tempfile
import unittest

from ingestion.archive import batches, verify_manifest, write_run
from ingestion.contracts import product_hash
from ingestion.http_adapter import Response, RestAdapter
from ingestion.snapshot import compare

ROOT = Path(__file__).resolve().parents[1]
LOCAL = ROOT / '.local'


def fixture(number):
    return json.loads((ROOT / 'fixtures' / f'snapshot_{number}.json').read_text(encoding='utf-8'))


class IngestionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        LOCAL.mkdir(exist_ok=True)

    def test_hash_changes_and_deleted_before_values(self):
        old, new = fixture(1), fixture(2)
        changes = {e['sku']: e for e in compare(new, old)}
        self.assertEqual({k: v['operation'] for k, v in changes.items()},
                         {'S101': 'UPDATE', 'S102': 'UPDATE', 'N301': 'INSERT', 'X001': 'DELETE'})
        self.assertEqual(changes['S101']['before']['attributes']['color'], 'blue')
        self.assertNotIn('color', changes['S101']['after']['attributes'])
        self.assertIsNone(changes['X001']['source_effective_at'])  # Observation, not exact delete time.
        self.assertEqual(compare(old, old), [])
        reordered = dict(reversed(list(old['products'][0].items())))
        reordered['_loaded_at'] = 'ignored warehouse metadata'
        self.assertEqual(product_hash(reordered), product_hash(old['products'][0]))
        product = copy.deepcopy(old['products'][1])
        del product['attributes']['color']
        self.assertNotEqual(product_hash(product), product_hash(old['products'][1]))  # Missing != null.

    def test_incomplete_or_ambiguous_snapshot_cannot_publish_deletes(self):
        for field, value in [('complete', False), ('expected_count', 99), ('scope', 'other'),
                             ('snapshot_id', ''), ('pagination', {})]:
            invalid = fixture(2)
            invalid[field] = value
            with self.subTest(field=field), tempfile.TemporaryDirectory(dir=LOCAL) as directory:
                with self.assertRaises(ValueError):
                    write_run(invalid, fixture(1), directory)
                self.assertEqual(list(Path(directory).iterdir()), [])
        duplicate = fixture(2)
        duplicate['products'][1] = duplicate['products'][0]
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            compare(duplicate, fixture(1))

    def test_archive_replay_conflict_and_recovery(self):
        with tempfile.TemporaryDirectory(dir=LOCAL) as directory:
            path = write_run(fixture(2), fixture(1), directory, max_records=1)
            manifest = verify_manifest(path)
            self.assertEqual(manifest['counts'], {'INSERT': 1, 'UPDATE': 2, 'DELETE': 1})
            before = {p.name: p.read_bytes() for p in path.parent.iterdir()}
            write_run(fixture(2), fixture(1), directory, max_records=1)
            self.assertEqual(before, {p.name: p.read_bytes() for p in path.parent.iterdir()})
            raw = json.loads(gzip.decompress((path.parent / 'raw-previous.json.gz').read_bytes()))
            self.assertEqual(raw, fixture(1))  # Includes unknown nested fields and removed values.
            changed = fixture(2)
            changed['products'][0]['price'] = 999
            with self.assertRaisesRegex(ValueError, 'conflict'):
                write_run(changed, fixture(1), directory)
            self.assertEqual(before, {p.name: p.read_bytes() for p in path.parent.iterdir()})
            data_file = path.parent / manifest['files'][0]['name']
            data_file.write_bytes(data_file.read_bytes() + b'corrupt')
            with self.assertRaisesRegex(ValueError, 'checksum'):
                verify_manifest(path)

    def test_bounded_batches_and_stable_event_identity(self):
        self.assertEqual(len(list(batches(({'x': 1} for _ in range(3)), 2, 100))), 2)
        self.assertEqual(len(list(batches([{'x': 1}] * 3, 10, 16))), 2)
        with self.assertRaises(ValueError):
            list(batches([{'x': 'too large'}], 1, 2))
        first = compare(fixture(2), fixture(1), 'first-run')
        retry = compare(fixture(2), fixture(1), 'retry-run')
        self.assertEqual([e['event_id'] for e in first], [e['event_id'] for e in retry])

    def test_http_streams_pages_with_timeout_and_bounded_retries(self):
        products, calls, sleeps = fixture(1)['products'], [], []
        responses = iter([TimeoutError(), Response(429, headers={'Retry-After': '2'}),
                          Response(200, {'items': products[:2], 'next_cursor': 'p2', 'complete': True, 'expected_count': 4}),
                          Response(503),
                          Response(200, {'items': products[2:], 'next_cursor': None, 'complete': True, 'expected_count': 4})])

        def transport(**kwargs):
            calls.append(kwargs)
            result = next(responses)
            if isinstance(result, Exception):
                raise result
            return result

        adapter = RestAdapter(transport, timeout=7, sleep=sleeps.append, jitter=lambda: 0)
        stream = adapter.iter_products()
        self.assertIs(iter(stream), stream)
        self.assertEqual(next(stream), products[0])
        self.assertEqual(len(calls), 3)  # Page two has not been fetched yet.
        self.assertEqual(list(stream), products[1:])
        self.assertEqual(sleeps, [1, 2, 1])
        self.assertTrue(all(call['timeout'] == 7 for call in calls))
        self.assertEqual(calls[-1]['cursor'], 'p2')

    def test_http_failure_never_represents_complete_delivery(self):
        scenarios = [
            [Response(401)],
            [Response(503), Response(503)],
            [Response(200, {'items': [], 'next_cursor': 'loop', 'complete': True})] * 2,
            [Response(200, {'items': [], 'next_cursor': None, 'complete': True, 'expected_count': 1})],
            [Response(429, headers={'Retry-After': '999'})],
        ]
        for responses in scenarios:
            with self.subTest(responses=responses):
                pages = iter(responses)
                adapter = RestAdapter(lambda **_: next(pages), max_retries=1, sleep=lambda _: None)
                with self.assertRaises((ValueError, RuntimeError)):
                    list(adapter.iter_products())
        # A late-page failure may follow yielded records: exhaustion is the commit gate.
        pages = iter([Response(200, {'items': fixture(1)['products'][:1], 'next_cursor': 'p2', 'complete': True}), Response(403)])
        stream = RestAdapter(lambda **_: next(pages)).iter_products()
        self.assertEqual(next(stream)['sku'], 'S101')
        with self.assertRaises(RuntimeError):
            next(stream)

    def test_selected_dbt_pim_fields_match_archived_observations(self):
        def rows(name):
            with (ROOT / 'dbt' / 'seeds' / f'{name}.csv').open(newline='', encoding='utf-8') as stream:
                return list(csv.DictReader(stream))

        history, attributes = rows('demo_product_history'), rows('demo_attributes')
        with tempfile.TemporaryDirectory(dir=LOCAL) as directory:
            for number in [1, 2]:
                observation = fixture(number)
                path = write_run(observation, fixture(1) if number == 2 else None, directory)
                verify_manifest(path)
                captured = json.loads(gzip.decompress((path.parent / 'raw-current.json.gz').read_bytes()))
                date = captured['observed_at'][:10]
                products = {p['sku']: p for p in captured['products']}
                observed_history = {r['sku']: r for r in history if r['valid_from'] <= date < r['valid_to']}
                self.assertEqual(products.keys(), observed_history.keys())
                for sku, product in products.items():
                    for field in ['name', 'category', 'status']:
                        self.assertEqual(product[field], observed_history[sku][field])
                for row in attributes:
                    if row['country'] == 'DE' and row['report_date'] == date:
                        self.assertEqual(row['attribute_value'] or None,
                                         products[row['sku']]['attributes'][row['attribute_name']])
                if number == 2:
                    self.assertFalse(any(r['sku'] == 'S101' and r['report_date'] == date and r['attribute_name'] == 'color' for r in attributes))


if __name__ == '__main__':
    unittest.main()

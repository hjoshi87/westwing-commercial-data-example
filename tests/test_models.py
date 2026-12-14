"""One end-to-end business scenario using actual dbt, not a SQL string harness."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import duckdb

ROOT = Path(__file__).resolve().parents[1]
DBT = Path(sys.executable).with_name('dbt.exe' if os.name == 'nt' else 'dbt')


class ModelTests(unittest.TestCase):
    def test_standalone_build_quality_and_late_correction(self):
        local = ROOT / '.local'
        local.mkdir(exist_ok=True)
        # Copy to a disposable, deeper directory: no parent-project refs/profiles.
        # All runtime output stays inside this submission and is removed on exit.
        with tempfile.TemporaryDirectory(dir=local) as temporary:
            project = Path(temporary) / 'dbt'
            shutil.copytree(ROOT / 'dbt', project,
                            ignore=shutil.ignore_patterns('target', 'logs', '.local', 'profiles.yml', '.user.yml'))
            shutil.copyfile(project / 'profiles.example.yml', project / 'profiles.yml')
            (project / '.local').mkdir()
            database = project / '.local' / 'example.duckdb'

            def dbt(*args, rejected=False):
                result = subprocess.run([str(DBT), '--quiet', *args, '--profiles-dir', '.', '--no-version-check'],
                                        cwd=project, text=True, capture_output=True, encoding='utf-8', errors='replace',
                                        env={**os.environ, 'PYTHONDONTWRITEBYTECODE': '1', 'DBT_SEND_ANONYMOUS_USAGE_STATS': 'false'})
                if rejected:
                    self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
                    results = json.loads((project / 'target/run_results.json').read_text())['results']
                    self.assertTrue(any(r['status'] == 'fail' for r in results), result.stdout)
                else:
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

            def query(sql):
                with duckdb.connect(str(database)) as connection:
                    return connection.execute(sql).fetchall()

            public = ['dim_product', 'fct_sales', 'pub_shared_stock_daily', 'pub_product_performance_daily']

            def snapshot():
                return {name: query(f'select * from demo.{name} order by all') for name in public}

            dbt('debug')
            dbt('build', '--full-refresh')
            results = json.loads((project / 'target/run_results.json').read_text())['results']
            print(f"\nLocal dbt: {sum(r['unique_id'].startswith('test.') for r in results)} data tests passed", flush=True)
            self.assertFalse(any(r['status'] in ['fail', 'error', 'skipped', 'warn'] for r in results))
            baseline = snapshot()
            weighted, average = query("""select sum(filled_attributes)*1.0/sum(required_attributes),
                avg(content_completeness) from demo.int_content_completeness
                where country='FR' and report_date=date '2026-12-12'""")[0]
            self.assertAlmostEqual(weighted, 3/5)
            self.assertGreater(abs(weighted-average), .01)
            self.assertEqual(query("""select units_available from demo.pub_product_performance_daily
                where country='DE' and category='Sofas' and report_date=date '2026-12-13'""")[0][0], 18)

            query('create table demo.saved_mapping as select * from demo.int_product_market_daily')
            for damage, selector in [
                ("insert into demo.int_product_market_daily select * from demo.saved_mapping where sku='S101' limit 1", 'unique_grain_int_product_market_daily*'),
                ("delete from demo.int_product_market_daily where sku='S101'", 'business_rules'),
            ]:
                with self.subTest(damage=damage):
                    query(damage)
                    dbt('test', '--select', selector, rejected=True)
                    query('create or replace table demo.int_product_market_daily as select * from demo.saved_mapping')
            query("update demo.fct_sales set currency='USD' where order_line_id='l1'")
            dbt('test', '--select', 'business_rules', rejected=True)
            query("update demo.fct_sales set currency='EUR' where order_line_id='l1'")

            query("update demo.demo_market_days set orders_complete=false,stock_complete=false,content_complete=false where country='DE'")
            dbt('run', '--select', 'pub_product_performance_daily')
            self.assertTrue(all(row == (None, None, None) for row in query("""select net_sales,units_available,content_completeness
                from demo.pub_product_performance_daily where country='DE'""")))
            query("delete from demo.demo_required_attributes where category='Lighting' and country='DE'")
            dbt('run', '--select', 'int_content_completeness+')
            undefined = query("""select required_attributes,has_defined_rules,content_completeness
                from demo.int_content_completeness where sku='L201' and country='DE'""")
            self.assertEqual(len(undefined), 2)
            self.assertTrue(all(row == (0, False, None) for row in undefined))
            dbt('build', '--vars', '{demo_batch: 2}')  # Reseeds coverage, corrects the old order date.
            self.assertEqual(query("""select net_sales,units_sold from demo.pub_product_performance_daily
                where country='DE' and category='Sofas' and report_date=date '2026-12-12'""")[0], (100, 1))
            corrected = snapshot()
            self.assertNotEqual(corrected['fct_sales'], baseline['fct_sales'])
            dbt('run', '--select', 'fct_sales', '--vars', '{demo_batch: 2}')
            self.assertEqual(snapshot(), corrected)  # Replay is idempotent.
            dbt('run', '--select', 'stg_orders_lines', 'fct_sales', '--vars', '{demo_batch: 1}')
            self.assertEqual(query("select source_version from demo.stg_orders_lines where order_line_id='l1'")[0][0], 1)
            self.assertEqual(snapshot(), corrected)  # Older versions cannot resurrect deleted sales.
            dbt('build', '--full-refresh', '--vars', '{demo_batch: 2}')
            self.assertEqual(snapshot(), corrected)  # All public outputs equal a full rebuild.
            dbt('build', '--full-refresh')
            self.assertEqual(snapshot(), baseline)


if __name__ == '__main__':
    unittest.main()

# /// script
# requires-python = ">=3.10"
# dependencies = ["google-cloud-bigquery-storage>=2,<3", "pyarrow>=20,<21"]
# ///
"""Check which datasets a dataset-pinned attachment exposes to a catalog scan.

`ATTACH ... dataset=guard_test` answers an unfiltered scan (`SHOW ALL TABLES`)
with that dataset only -- deliberate, because enumerating a whole project's
tables is what pinning exists to avoid. A scan that *names* a schema must still
find the project's other datasets: that is the form dbt-duckdb's
`list_relations_without_caching` issues to decide whether an incremental model's
target table already exists, and answering it with nothing made dbt create over
an existing table ("Already Exists").

All credentials are synthetic; metadata endpoints run on loopback.
"""

import json
import unittest

from mock_bigquery import LocalBigQuery

PINNED = "guard_test"
OTHER = "summary"
OTHER_TABLE = "daily"


class PinnedDatasetScanTests(unittest.TestCase):
    def scan(self, service, sql):
        result = service.run_sql(service.attach_sql() + "\n" + sql)
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout.strip().splitlines()[-1])

    def test_pinned_dataset_tables_are_listed(self):
        with LocalBigQuery(extra_datasets={OTHER: [OTHER_TABLE]}) as service:
            rows = self.scan(
                service,
                "SELECT table_schema, table_name FROM information_schema.tables "
                f"WHERE table_catalog = 'guarded' AND table_schema = '{PINNED}';",
            )
            self.assertEqual(rows, [{"table_schema": PINNED, "table_name": "target"}])

    def test_scan_naming_another_dataset_finds_its_tables(self):
        with LocalBigQuery(extra_datasets={OTHER: [OTHER_TABLE]}) as service:
            rows = self.scan(
                service,
                "SELECT table_schema, table_name FROM information_schema.tables "
                f"WHERE table_catalog = 'guarded' AND lower(table_schema) = '{OTHER}';",
            )
            self.assertEqual(rows, [{"table_schema": OTHER, "table_name": OTHER_TABLE}])

    def test_columns_of_another_dataset_are_visible(self):
        # dbt builds the INSERT column list from information_schema.columns for
        # the same relation; a table it cannot see there has no columns.
        with LocalBigQuery(extra_datasets={OTHER: [OTHER_TABLE]}) as service:
            rows = self.scan(
                service,
                "SELECT table_schema, table_name, column_name FROM information_schema.columns "
                f"WHERE table_catalog = 'guarded' AND table_schema = '{OTHER}';",
            )
            self.assertEqual(
                rows,
                [
                    {
                        "table_schema": OTHER,
                        "table_name": OTHER_TABLE,
                        "column_name": "answer",
                    }
                ],
            )

    def test_scan_without_a_schema_filter_stays_pinned(self):
        # The project's other datasets stay invisible to an unfiltered scan: that
        # listing is the one pinning must not widen. See docs/user-guide/attach.md.
        with LocalBigQuery(extra_datasets={OTHER: [OTHER_TABLE]}) as service:
            rows = self.scan(
                service,
                "SELECT table_schema FROM information_schema.tables WHERE table_catalog = 'guarded';",
            )
            self.assertEqual(rows, [{"table_schema": PINNED}])


if __name__ == "__main__":
    unittest.main()

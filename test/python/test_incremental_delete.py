# /// script
# requires-python = ">=3.10"
# dependencies = ["google-cloud-bigquery-storage>=2,<3", "pyarrow>=20,<21"]
# ///
"""dbt's delete+insert incremental strategy against an attached BigQuery catalog.

dbt stages an incremental model in a local temporary table and then removes the
keys it is about to re-insert:

    DELETE FROM target AS DBT_INTERNAL_DEST
     WHERE (key) IN (SELECT DISTINCT key FROM staging AS DBT_INTERNAL_SOURCE)

BigQuery cannot read the local staging table, so the connector collects the keys
locally and issues bounded `DELETE FROM target WHERE key IN (...)` statements.
Before that, the plan failed while rendering the statement ("Unsupported logical
operator type COMPARISON_JOIN"), which is what made every ga4_summary model fail
once the relation was finally found.

All credentials are synthetic; metadata endpoints run on loopback.
"""

import json
import unittest

from mock_bigquery import LocalBigQuery


def is_delete(query):
    return query.lstrip().upper().startswith("DELETE")


class IncrementalDeleteTests(unittest.TestCase):
    def statements(self, service):
        """Every SQL statement the service received.

        Synchronous DML is posted to /queries, everything else to /jobs, and the
        statement sits in a different place in the two bodies.
        """
        statements = []
        for request in service.execution_requests():
            body = request[2]
            query = body.get("query")
            if not isinstance(query, str):
                query = body.get("configuration", {}).get("query", {}).get("query")
            if isinstance(query, str):
                statements.append(query)
        return statements

    def deletes(self, service):
        return [statement for statement in self.statements(service) if is_delete(statement)]

    def run_delete(self, service, rows):
        staging = ""
        if rows:
            staging = f"INSERT INTO dbt_staging VALUES {rows};\n"
        sql = (
            service.attach_sql()
            + """
CREATE TEMPORARY TABLE dbt_staging (answer INTEGER);
"""
            + staging
            + """
DELETE FROM guarded.guard_test.target AS DBT_INTERNAL_DEST
 WHERE (answer) IN (SELECT DISTINCT answer FROM dbt_staging AS DBT_INTERNAL_SOURCE);
SELECT 42 AS answer;
"""
        )
        result = service.run_sql(sql)
        self.assertEqual(result.returncode, 0, result.stderr)
        return result

    def test_local_staging_keys_become_inline_delete_literals(self):
        with LocalBigQuery(
            statement_type=lambda query: "DELETE" if is_delete(query) else "SELECT",
            dml_affected_rows=3,
        ) as service:
            result = self.run_delete(service, "(7), (42)")
            deletes = self.deletes(service)
            self.assertEqual(len(deletes), 1, deletes)
            self.assertIn("DELETE FROM `duckdb-access-test.guard_test.target`", deletes[0])
            # The staging relation is a DISTINCT over a hash group, so the key order
            # is not defined; the set of keys is.
            keys = deletes[0].split("`answer` IN (", 1)[1].rstrip(")")
            self.assertEqual(sorted(keys.split(", ")), ["42", "7"], deletes[0])
            # The delete is a DML statement, so the run ends with the probe query.
            self.assertEqual(json.loads(result.stdout.strip().splitlines()[-1]), [{"answer": 42}])

    def test_null_keys_select_nothing_and_are_dropped(self):
        with LocalBigQuery(
            statement_type=lambda query: "DELETE" if is_delete(query) else "SELECT",
            dml_affected_rows=1,
        ) as service:
            self.run_delete(service, "(5), (NULL)")
            deletes = self.deletes(service)
            self.assertEqual(len(deletes), 1, deletes)
            self.assertIn("`answer` IN (5)", deletes[0])
            self.assertNotIn("NULL", deletes[0])

    def test_same_project_keys_rewrite_as_exists(self):
        with LocalBigQuery(
            statement_type=lambda query: "DELETE" if is_delete(query) else "SELECT",
            dml_affected_rows=2,
            extra_datasets={"guard_test": ["target", "staging_bq"]},
        ) as service:
            sql = (
                service.attach_sql()
                + """
DELETE FROM guarded.guard_test.target AS DBT_INTERNAL_DEST
 WHERE (answer) IN (SELECT DISTINCT answer FROM guarded.guard_test.staging_bq AS DBT_INTERNAL_SOURCE);
SELECT 42 AS answer;
"""
            )
            result = service.run_sql(sql)
            self.assertEqual(result.returncode, 0, result.stderr)
            deletes = self.deletes(service)
            self.assertEqual(len(deletes), 1, deletes)
            # A key set in the same project is still a subquery for BigQuery, so the
            # semi join becomes an EXISTS instead of local key literals.
            self.assertEqual(
                deletes[0],
                "DELETE FROM `duckdb-access-test.guard_test.target` AS TD_DELETE_TARGET"
                " WHERE EXISTS (SELECT 1 FROM `duckdb-access-test.guard_test.staging_bq` AS TD_DELETE_SOURCE"
                " WHERE TD_DELETE_TARGET.`answer` = TD_DELETE_SOURCE.`answer`)",
            )

    def test_plain_delete_stays_a_single_statement(self):
        with LocalBigQuery(
            statement_type=lambda query: "DELETE" if is_delete(query) else "SELECT",
            dml_affected_rows=1,
        ) as service:
            sql = (
                service.attach_sql()
                + """
DELETE FROM guarded.guard_test.target WHERE answer = 7;
SELECT 42 AS answer;
"""
            )
            result = service.run_sql(sql)
            self.assertEqual(result.returncode, 0, result.stderr)
            # A delete without a semi join is still rendered from the plan's filters,
            # which only works while the delete's child is unplanned.
            self.assertEqual(
                self.deletes(service),
                ["DELETE FROM `duckdb-access-test.guard_test.target` WHERE (`answer` = 7)"],
            )

    def test_keys_above_one_batch_are_split(self):
        rows = ", ".join(f"({value})" for value in range(1500))
        with LocalBigQuery(
            statement_type=lambda query: "DELETE" if is_delete(query) else "SELECT",
            dml_affected_rows=1,
        ) as service:
            sql = (
                service.attach_sql()
                + f"""
CREATE TEMPORARY TABLE dbt_staging (answer INTEGER);
INSERT INTO dbt_staging VALUES {rows};
DELETE FROM guarded.guard_test.target AS DBT_INTERNAL_DEST
 WHERE (answer) IN (SELECT DISTINCT answer FROM dbt_staging AS DBT_INTERNAL_SOURCE);
SELECT 42 AS answer;
"""
            )
            result = service.run_sql(sql)
            self.assertEqual(result.returncode, 0, result.stderr)
            deletes = self.deletes(service)
            # One statement may carry at most DELETE_BATCH_ROWS keys, so a large key
            # set has to arrive in more than one statement, and every key exactly once.
            self.assertEqual(len(deletes), 2, [len(statement) for statement in deletes])
            keys = []
            for statement in deletes:
                self.assertTrue(statement.endswith(")"), statement[:120])
                keys.extend(statement.split("`answer` IN (", 1)[1].rstrip(")").split(", "))
            self.assertEqual(sorted(keys, key=int), [str(value) for value in range(1500)])

    def test_empty_staging_table_deletes_nothing(self):
        with LocalBigQuery(
            statement_type=lambda query: "DELETE" if is_delete(query) else "SELECT",
            dml_affected_rows=0,
        ) as service:
            self.run_delete(service, "")
            self.assertEqual(self.deletes(service), [])


if __name__ == "__main__":
    unittest.main()

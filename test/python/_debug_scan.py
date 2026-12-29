import sys
from pathlib import Path

sys.path.insert(0, "/work/test/python")
import mock_bigquery as m

m.BINARIES.build_dir = Path("/work/build/debug")

queries = {
    "pinned_tables": "SELECT table_schema, table_name FROM information_schema.tables WHERE table_catalog = 'guarded' AND table_schema = 'guard_test';",
    "other_tables": "SELECT table_schema, table_name FROM information_schema.tables WHERE table_catalog = 'guarded' AND lower(table_schema) = 'summary';",
    "other_columns": "SELECT table_schema, table_name, column_name FROM information_schema.columns WHERE table_catalog = 'guarded' AND table_schema = 'summary';",
    "unfiltered": "SELECT table_schema FROM information_schema.tables WHERE table_catalog = 'guarded';",
}

with m.LocalBigQuery(extra_datasets={"summary": ["daily"]}) as service:
    for name, query in queries.items():
        result = service.run_sql(service.attach_sql() + "\n" + query)
        print("==", name, "rc", result.returncode)
        print("OUT", result.stdout.strip()[-1500:])
        print("ERR", result.stderr.strip()[-2500:])
        print("REQS", [(meth, path.replace("/bigquery/v2/projects/duckdb-access-test", "")) for meth, path, _ in service.requests])
        service.requests.clear()

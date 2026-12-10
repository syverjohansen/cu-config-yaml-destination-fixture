# Config YAML Destination Fixture

A tiny, synthetic Airflow project for testing configuration-dependent analysis with a
**YAML** configuration file. It is the YAML counterpart of
[cu-config-destination-fixture](https://github.com/syverjohansen/cu-config-destination-fixture):
one DAG whose SQL reads its source and destination table names from a YAML file in the
repository. Uploading a different version of that file changes only the destination.

Everything here is illustrative. The table names are not catalog bindings, nothing has
been run against a database, and nothing in this repository proves runtime behaviour.
There are no real credentials, connections or data.

## Files

| Path | What it is |
| --- | --- |
| `dags/orders_destination_pipeline.py` | The DAG `orders_destination_pipeline` |
| `dags/config/destination.yaml` | The configuration the DAG loads (repository default) |
| `examples/staging/destination.yaml` | Example content for a "staging" configuration upload |
| `examples/prod/destination.yaml` | Example content for a "prod" configuration upload |
| `negative_samples/` | Files for optional negative checks (not used by the DAG) |
| `tests/test_fixture_offline.py` | Offline checks (no Airflow install needed) |
| `requirements-test.txt` | PyYAML, only for running the offline tests |

The DAG loads `dags/config/destination.yaml` (relative to the DAG file) with
`yaml.safe_load`, requires a mapping, takes `source_table` and `destination_table`, and
builds the SQL of three `SQLExecuteQueryOperator` tasks (Airflow common SQL provider,
connection id `warehouse`):

```
check_source  >>  load_orders_clean  >>  verify_destination
```

| Task | SQL (repository default) |
| --- | --- |
| `check_source` | `SELECT COUNT(*) FROM raw.orders` |
| `load_orders_clean` | `INSERT INTO dev.orders_clean (order_id, customer_id, amount) SELECT order_id, customer_id, amount FROM raw.orders WHERE amount IS NOT NULL` |
| `verify_destination` | `SELECT COUNT(*) FROM dev.orders_clean` |

## Configurations

Repository default (`dags/config/destination.yaml`):

```yaml
source_table: raw.orders
destination_table: dev.orders_clean
```

To analyse another configuration, upload the example content **at the logical path
`dags/config/destination.yaml`**: the path the DAG reads, not the example file's path.

| Configuration name | Content to upload (from) | Expected effect |
| --- | --- | --- |
| `staging` | `examples/staging/destination.yaml` | `load_orders_clean` writes `staging.orders_clean`; `verify_destination` counts `staging.orders_clean` |
| `prod` | `examples/prod/destination.yaml` | `load_orders_clean` writes `prod.orders_clean`; `verify_destination` counts `prod.orders_clean` |

In every configuration the DAG has the same three tasks and two dependencies, and the
source stays `raw.orders`. Only the destination table changes. These are expected
readings of the source code, not observed runs.

## Optional negative checks (do not use as real configurations)

Each check exercises a different kind of outcome. Keep them apart when reading results:

1. **Formatting failure:** `negative_samples/malformed_destination.yaml` is not valid
   YAML. It should be refused when it is saved, so no analysis runs with it.
   `negative_samples/not_a_mapping_destination.yaml` is valid YAML but a list, not a
   mapping, and should be refused for the same reason. The DAG would also reject both.
2. **Accepted file, path not traced:** upload `examples/staging/destination.yaml` at a
   path the DAG does not read, for example `examples/staging/destination.yaml` or
   `config/destination.yaml`. The file is valid, but the DAG still reads the
   repository's `dags/config/destination.yaml`. A correct analysis should not report a
   `staging.orders_clean` destination; it should say the uploaded value was not shown
   to be used.
3. **Redacted value unknown:** upload `negative_samples/secret_canary_destination.yaml`
   at `dags/config/destination.yaml`. It adds a key `warehouse_password` holding the
   obviously synthetic string `CF-SYNTHETIC-CANARY-NOT-A-REAL-SECRET-0001` (not a real
   key). A secret-shaped key should be redacted when saved, so that string should never
   appear in stored results, logs or answers; anything depending on it is unknown. The
   two table names in that file are ordinary values.

What the application actually does in each case has not been verified by this
repository; record what you observe.

## Offline checks

PyYAML is needed for the tests (`pip install -r requirements-test.txt`; Airflow
installations already include PyYAML). No Airflow installation or database is needed:

```sh
python -m compileall -q dags tests
python -m unittest discover -s tests
```

The tests load the real DAG file against minimal stand-ins for the two Airflow imports.
They check both example files, the rendered SQL for the default, staging and prod
content, that the task graph is identical across them, that malformed and non-mapping
YAML fail to load, and that the canary value never reaches any SQL.

## Running it (optional)

Running the DAG needs an Airflow environment with `apache-airflow-providers-common-sql`
(PyYAML is part of Airflow) and a `warehouse` connection configured by the operator.
Running it would write to a real database, so this repository does not do it.

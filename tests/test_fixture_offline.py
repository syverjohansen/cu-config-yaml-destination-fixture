"""Offline checks: YAML configs, rendered SQL, the fixed task graph and loader failures.

The DAG file is executed against minimal stand-ins for the two Airflow imports, so
Airflow does not need to be installed. PyYAML is required (requirements-test.txt).
Nothing connects to a database.
Run: python -m unittest discover -s tests
"""

import pathlib
import sys
import types
import unittest
from unittest import mock

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[1]
DAG_FILE = ROOT / "dags" / "orders_destination_pipeline.py"
DEFAULT_CONFIG = ROOT / "dags" / "config" / "destination.yaml"
EXAMPLES = {
    "staging": ROOT / "examples" / "staging" / "destination.yaml",
    "prod": ROOT / "examples" / "prod" / "destination.yaml",
}
NEGATIVE = ROOT / "negative_samples"
CANARY = "CF-SYNTHETIC-CANARY-NOT-A-REAL-SECRET-0001"


class _Task:
    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.downstream = []
        _Dag.current.tasks.append(self)

    def __rshift__(self, other):
        self.downstream.append(other.kwargs["task_id"])
        return other


class _Dag:
    current = None

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.tasks = []

    def __enter__(self):
        _Dag.current = self
        return self

    def __exit__(self, *exc):
        _Dag.current = None


def _stub_airflow():
    airflow = types.ModuleType("airflow")
    airflow.DAG = _Dag
    sql = types.ModuleType("airflow.providers.common.sql.operators.sql")
    sql.SQLExecuteQueryOperator = _Task
    names = [
        "airflow.providers",
        "airflow.providers.common",
        "airflow.providers.common.sql",
        "airflow.providers.common.sql.operators",
    ]
    modules = {name: types.ModuleType(name) for name in names}
    modules["airflow"] = airflow
    modules["airflow.providers.common.sql.operators.sql"] = sql
    return modules


def _load_dag(config_text=None):
    """Execute the real DAG file; optionally serve other content for its config file."""
    real_read_text = pathlib.Path.read_text

    def read_text(path, *args, **kwargs):
        if config_text is not None and path == DEFAULT_CONFIG:
            return config_text
        return real_read_text(path, *args, **kwargs)

    namespace = {"__file__": str(DAG_FILE), "__name__": "orders_destination_pipeline"}
    with mock.patch.dict(sys.modules, _stub_airflow()), mock.patch.object(
        pathlib.Path, "read_text", read_text
    ):
        exec(compile(DAG_FILE.read_text(), str(DAG_FILE), "exec"), namespace)
    dag = namespace["orders_destination_pipeline"]
    return dag, {task.kwargs["task_id"]: task for task in dag.tasks}


class ConfigTests(unittest.TestCase):
    def test_default_and_examples_differ_only_in_destination(self):
        default = yaml.safe_load(DEFAULT_CONFIG.read_text())
        self.assertEqual(
            default, {"source_table": "raw.orders", "destination_table": "dev.orders_clean"}
        )
        for name, path in EXAMPLES.items():
            example = yaml.safe_load(path.read_text())
            self.assertEqual(set(example), set(default))
            self.assertEqual(example["source_table"], default["source_table"])
            self.assertEqual(example["destination_table"], f"{name}.orders_clean")


class DagTests(unittest.TestCase):
    def test_fixed_graph(self):
        dag, tasks = _load_dag()
        self.assertEqual(dag.kwargs["dag_id"], "orders_destination_pipeline")
        self.assertEqual(list(tasks), ["check_source", "load_orders_clean", "verify_destination"])
        self.assertEqual(tasks["check_source"].downstream, ["load_orders_clean"])
        self.assertEqual(tasks["load_orders_clean"].downstream, ["verify_destination"])
        self.assertEqual(tasks["verify_destination"].downstream, [])
        self.assertEqual({t.kwargs["conn_id"] for t in tasks.values()}, {"warehouse"})

    def test_default_sql(self):
        _, tasks = _load_dag()
        self.assertEqual(tasks["check_source"].kwargs["sql"], "SELECT COUNT(*) FROM raw.orders")
        self.assertEqual(
            tasks["load_orders_clean"].kwargs["sql"],
            "INSERT INTO dev.orders_clean (order_id, customer_id, amount) "
            "SELECT order_id, customer_id, amount FROM raw.orders WHERE amount IS NOT NULL",
        )
        self.assertEqual(
            tasks["verify_destination"].kwargs["sql"], "SELECT COUNT(*) FROM dev.orders_clean"
        )

    def test_examples_change_only_the_destination(self):
        _, default_tasks = _load_dag()
        for name, path in EXAMPLES.items():
            _, tasks = _load_dag(path.read_text())
            self.assertEqual(list(tasks), list(default_tasks))
            self.assertEqual(
                [t.downstream for t in tasks.values()],
                [t.downstream for t in default_tasks.values()],
            )
            self.assertEqual(
                tasks["check_source"].kwargs["sql"], default_tasks["check_source"].kwargs["sql"]
            )
            self.assertEqual(
                tasks["load_orders_clean"].kwargs["sql"],
                default_tasks["load_orders_clean"].kwargs["sql"].replace(
                    "dev.orders_clean", f"{name}.orders_clean"
                ),
            )
            self.assertEqual(
                tasks["verify_destination"].kwargs["sql"],
                f"SELECT COUNT(*) FROM {name}.orders_clean",
            )


class LoaderFailureTests(unittest.TestCase):
    def test_malformed_yaml_fails_to_load(self):
        with self.assertRaises(yaml.YAMLError):
            _load_dag((NEGATIVE / "malformed_destination.yaml").read_text())

    def test_non_mapping_yaml_is_rejected(self):
        with self.assertRaises(ValueError):
            _load_dag((NEGATIVE / "not_a_mapping_destination.yaml").read_text())

    def test_canary_sample_is_a_mapping_and_never_reaches_sql(self):
        content = (NEGATIVE / "secret_canary_destination.yaml").read_text()
        self.assertIn(CANARY, yaml.safe_load(content).values())
        _, tasks = _load_dag(content)
        self.assertTrue(all(CANARY not in t.kwargs["sql"] for t in tasks.values()))
        self.assertEqual(
            tasks["verify_destination"].kwargs["sql"], "SELECT COUNT(*) FROM staging.orders_clean"
        )


if __name__ == "__main__":
    unittest.main()

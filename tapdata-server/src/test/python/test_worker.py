import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "main/resources"))
import worker


class BatchTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        env = patch.dict(os.environ, TAP_FILE_ROOTS=str(self.root))
        env.start()
        self.addCleanup(env.stop)
        self.connection = dict(id="local", kind="local", rootDirectory=str(self.root))
        self.root.joinpath("source.csv").write_text("id,price\n1,2\n2,12\n2,12\n")
        self.source = dict(category="数据源", label="来源", connectionId="local", kind="local",
                           filePath="source.csv", fileFormat="CSV")
        self.rules = dict(category="数据处理", label="处理", kind="filter", rules=[
            dict(operation="keep", expression="CAST(price AS INTEGER)>5"),
            dict(operation="deduplicate", expression="id")])
        self.sink = dict(self.source, category="数据目标", label="目标", filePath="result.jsonl", fileFormat="JSONL")
        self.graph = dict(nodes=[dict(id=i, data=data) for i, data in
                                 zip("abc", [self.source, self.rules, self.sink])],
                          edges=[dict(source="a", target="b"), dict(source="b", target="c")])

    def execute(self, action):
        report = {"metrics": {}}
        worker.process(dict(action=action, graph=self.graph, connections=[self.connection]), report)
        return report

    def test_preview_has_no_side_effects(self):
        report = self.execute("preview")
        self.assertEqual(report["after"], [{"id": "2", "price": "12"}])
        self.assertFalse(self.root.joinpath("result.jsonl").exists())
        self.assertEqual(self.execute("run")["metrics"]["c"]["written"], 1)
        self.assertEqual(worker.read_file(self.connection, self.sink, 20), report["after"])

    def test_reject_incomplete_branch_before_any_write(self):
        self.graph["nodes"].append(dict(id="d", data=dict(self.sink, filePath="")))
        self.graph["edges"].append(dict(source="a", target="d"))
        with self.assertRaises(ValueError):
            self.execute("run")
        self.assertFalse(self.root.joinpath("result.jsonl").exists())

    def test_disabled_node_breaks_path(self):
        self.rules["enabled"] = False
        with self.assertRaises(ValueError):
            self.execute("validate")

    def test_file_scope_and_input_protection(self):
        with self.assertRaises(ValueError):
            worker.local_path(self.connection, "../orders.csv")
        self.sink["filePath"] = "source.csv"
        with self.assertRaises(ValueError):
            self.execute("run")

    def test_mapping_uses_original_fields_in_parallel(self):
        self.rules.update(kind="transform", concurrency=2, rules=[
            dict(operation="map", expression="price", field="id"),
            dict(operation="map", expression="id", field="original")])
        rows = self.execute("preview")["after"]
        self.assertEqual(rows[0], dict(id="2", original="1"))
        self.assertEqual(len(rows), 3)

    def test_incremental_cursor_advances_after_batch(self):
        self.source.update(kind="postgres", table="orders", batch=2, increment="id")
        self.connection.update(kind="postgres")
        self.graph["nodes"] = [self.graph["nodes"][0], dict(id="c", data=dict(
            self.source, category="数据目标", table="target", increment=None))]
        self.graph["edges"] = [dict(source="a", target="c")]
        with patch.object(worker, "query", return_value=[{"id": n} for n in (1, 2, 3)]):
            self.assertEqual(self.execute("preview")["cursors"], {"a": 2})

    def test_parquet_roundtrip(self):
        try:
            import pyarrow
        except ImportError:
            self.skipTest("requires pyarrow")
        self.sink.update(filePath="result.parquet", fileFormat="Parquet")
        self.execute("run")
        self.assertEqual(worker.read_file(self.connection, self.sink, 5), [{"id": "2", "price": "12"}])

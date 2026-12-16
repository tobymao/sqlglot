from __future__ import annotations

import unittest

import sqlglot
from sqlglot.lineage import lineage
from sqlglot.schema import MappingSchema


class TestLineage(unittest.TestCase):
    maxDiff = None

    @classmethod
    def setUpClass(cls):
        sqlglot.schema = MappingSchema()

    def test_lineage(self) -> None:
        node = lineage(
            "a",
            "SELECT a FROM z",
            schema={"x": {"a": "int"}},
            sources={"y": "SELECT * FROM x", "z": "SELECT a FROM y"},
        )
        self.assertEqual(
            node.source.sql(),
            "SELECT z.a AS a FROM (SELECT y.a AS a FROM (SELECT x.a AS a FROM x AS x) AS y /* source: y */) AS z /* source: z */",
        )
        self.assertEqual(node.source_name, "")

        downstream = node.downstream[0]
        self.assertEqual(
            downstream.source.sql(),
            "SELECT y.a AS a FROM (SELECT x.a AS a FROM x AS x) AS y /* source: y */",
        )
        self.assertEqual(downstream.source_name, "z")

        downstream = downstream.downstream[0]
        self.assertEqual(
            downstream.source.sql(),
            "SELECT x.a AS a FROM x AS x",
        )
        self.assertEqual(downstream.source_name, "y")

        graph_html = node.to_html()
        self.assertGreater(len(graph_html._repr_html_()), 1000)

        for edge in graph_html.edges:
            self.assertIn("from", edge)
            self.assertIn("to", edge)

        # test that sql is not modified
        sql = "SELECT a FROM x"
        ast = sqlglot.parse_one(sql)
        node = lineage("a", ast, schema={"x": {"a": "INT"}})
        self.assertEqual(ast.sql(), sql)

        # test that sources are not modified
        ast = sqlglot.parse_one(sql)

        source_sql = "SELECT a FROM y"
        source = sqlglot.parse_one(source_sql)

        node = lineage("a", ast, schema={"y": {"a": "INT"}}, sources={"x": source})

        self.assertEqual(source.sql(), source_sql)

    def test_clickhouse_forward_alias(self) -> None:
        node = lineage(
            "val",
            "SELECT if(visible, val, 'CENSORED') AS val, id = 1 AS visible FROM src",
            schema={"src": {"val": "String", "id": "UInt8"}},
            dialect="clickhouse",
        )
        self.assertCountEqual([child.name for child in node.downstream], ["src.val", "src.id"])

    def test_lineage_sql_with_cte(self) -> None:
        node = lineage(
            "a",
            "WITH z AS (SELECT a FROM y) SELECT a FROM z",
            schema={"x": {"a": "int"}},
            sources={"y": "SELECT * FROM x"},
        )
        self.assertEqual(
            node.source.sql(),
            "WITH z AS (SELECT y.a AS a FROM (SELECT x.a AS a FROM x AS x) AS y /* source: y */) SELECT z.a AS a FROM z AS z",
        )
        self.assertEqual(node.source_name, "")
        self.assertEqual(node.reference_node_name, "")

        # Node containing expanded CTE expression
        downstream = node.downstream[0]
        self.assertEqual(
            downstream.source.sql(),
            "SELECT y.a AS a FROM (SELECT x.a AS a FROM x AS x) AS y /* source: y */",
        )
        self.assertEqual(downstream.source_name, "")
        self.assertEqual(downstream.reference_node_name, "z")

        downstream = downstream.downstream[0]
        self.assertEqual(
            downstream.source.sql(),
            "SELECT x.a AS a FROM x AS x",
        )
        self.assertEqual(downstream.source_name, "y")
        self.assertEqual(downstream.reference_node_name, "")

    def test_lineage_source_with_cte(self) -> None:
        node = lineage(
            "a",
            "SELECT a FROM z",
            schema={"x": {"a": "int"}},
            sources={"z": "WITH y AS (SELECT * FROM x) SELECT a FROM y"},
        )
        self.assertEqual(
            node.source.sql(),
            "SELECT z.a AS a FROM (WITH y AS (SELECT x.a AS a FROM x AS x) SELECT y.a AS a FROM y AS y) AS z /* source: z */",
        )
        self.assertEqual(node.source_name, "")
        self.assertEqual(node.reference_node_name, "")

        downstream = node.downstream[0]
        self.assertEqual(
            downstream.source.sql(),
            "WITH y AS (SELECT x.a AS a FROM x AS x) SELECT y.a AS a FROM y AS y",
        )
        self.assertEqual(downstream.source_name, "z")
        self.assertEqual(downstream.reference_node_name, "")

        downstream = downstream.downstream[0]
        self.assertEqual(
            downstream.source.sql(),
            "SELECT x.a AS a FROM x AS x",
        )
        self.assertEqual(downstream.source_name, "z")
        self.assertEqual(downstream.reference_node_name, "y")

    def test_lineage_source_with_star(self) -> None:
        node = lineage(
            "a",
            "WITH y AS (SELECT * FROM x) SELECT a FROM y",
            schema={"x": {"a": "INT"}},
        )
        self.assertEqual(
            node.source.sql(),
            "WITH y AS (SELECT x.a AS a FROM x AS x) SELECT y.a AS a FROM y AS y",
        )
        self.assertEqual(node.source_name, "")
        self.assertEqual(node.reference_node_name, "")

        downstream = node.downstream[0]
        self.assertEqual(
            downstream.source.sql(),
            "SELECT x.a AS a FROM x AS x",
        )
        self.assertEqual(downstream.source_name, "")
        self.assertEqual(downstream.reference_node_name, "y")

    def test_lineage_join_with_star(self) -> None:
        node = lineage(
            "*",
            "SELECT * from x JOIN y USING (uid)",
            schema={"x": {"uid": "INT"}, "y": {"uid": "INT"}},
            expand_stars=False,
        )
        self.assertEqual(
            node.source.sql(),
            "SELECT * FROM x AS x JOIN y AS y ON x.uid = y.uid",
        )
        self.assertEqual(node.source_name, "")
        self.assertEqual(node.reference_node_name, "")
        self.assertEqual(len(node.downstream), 2)

        downstream = node.downstream[0]
        self.assertEqual(downstream.expression.sql(), "x AS x")
        self.assertEqual(downstream.name, "*")

        downstream = node.downstream[1]
        self.assertEqual(downstream.expression.sql(), "y AS y")
        self.assertEqual(downstream.name, "*")

    def test_lineage_join_with_qualified_star(self) -> None:
        node = lineage(
            "*",
            "SELECT x.* from x JOIN y USING (uid)",
            schema={"x": {"uid": "INT"}, "y": {"uid": "INT"}},
            expand_stars=False,
        )
        self.assertEqual(
            node.source.sql(),
            "SELECT x.* FROM x AS x JOIN y AS y ON x.uid = y.uid",
        )
        self.assertEqual(node.source_name, "")
        self.assertEqual(node.reference_node_name, "")
        self.assertEqual(len(node.downstream), 1)

        downstream = node.downstream[0]
        self.assertEqual(downstream.expression.sql(), "x AS x")
        self.assertEqual(downstream.name, "x.*")

    def test_lineage_external_col(self) -> None:
        node = lineage(
            "a",
            "WITH y AS (SELECT * FROM x) SELECT a FROM y JOIN z USING (uid)",
            schema={"x": {"a": "INT", "uid": "INT"}, "z": {"uid": "INT"}},
            expand_stars=False,
        )
        self.assertEqual(
            node.source.sql(),
            "WITH y AS (SELECT * FROM x AS x) SELECT a AS a FROM y AS y JOIN z AS z ON y.uid = z.uid",
        )
        self.assertEqual(node.source_name, "")
        self.assertEqual(node.reference_node_name, "")

        downstream = node.downstream[0]
        self.assertEqual(
            downstream.source.sql(),
            "?",
        )
        self.assertEqual(downstream.source_name, "")
        self.assertEqual(downstream.reference_node_name, "")

    def test_lineage_values(self) -> None:
        node = lineage(
            "a",
            "SELECT a FROM y",
            schema={},
            sources={"y": "SELECT a FROM (VALUES (1), (2)) AS t (a)"},
        )
        self.assertEqual(
            node.source.sql(),
            "SELECT y.a AS a FROM (SELECT t.a AS a FROM (VALUES (1), (2)) AS t(a)) AS y /* source: y */",
        )
        self.assertEqual(node.source_name, "")

        downstream = node.downstream[0]
        self.assertEqual(downstream.source.sql(), "SELECT t.a AS a FROM (VALUES (1), (2)) AS t(a)")
        self.assertEqual(downstream.expression.sql(), "t.a AS a")
        self.assertEqual(downstream.source_name, "y")

        downstream = downstream.downstream[0]
        self.assertEqual(downstream.source.sql(), "(VALUES (1), (2)) AS t(a)")
        self.assertEqual(downstream.expression.sql(), "a")
        self.assertEqual(downstream.source_name, "y")

    def test_lineage_cte_name_appears_in_schema(self) -> None:
        schema = {"a": {"b": {"t1": {"c1": "int"}, "t2": {"c2": "int"}}}}

        node = lineage(
            "c2",
            "WITH t1 AS (SELECT * FROM a.b.t2), inter AS (SELECT * FROM t1) SELECT * FROM inter",
            schema=schema,
        )

        self.assertEqual(
            node.source.sql(),
            "WITH t1 AS (SELECT t2.c2 AS c2 FROM a.b.t2 AS t2), inter AS (SELECT t1.c2 AS c2 FROM t1 AS t1) SELECT inter.c2 AS c2 FROM inter AS inter",
        )
        self.assertEqual(node.source_name, "")

        downstream = node.downstream[0]
        self.assertEqual(downstream.source.sql(), "SELECT t1.c2 AS c2 FROM t1 AS t1")
        self.assertEqual(downstream.expression.sql(), "t1.c2 AS c2")
        self.assertEqual(downstream.source_name, "")

        downstream = downstream.downstream[0]
        self.assertEqual(downstream.source.sql(), "SELECT t2.c2 AS c2 FROM a.b.t2 AS t2")
        self.assertEqual(downstream.expression.sql(), "t2.c2 AS c2")
        self.assertEqual(downstream.source_name, "")

        downstream = downstream.downstream[0]
        self.assertEqual(downstream.source.sql(), "a.b.t2 AS t2")
        self.assertEqual(downstream.expression.sql(), "a.b.t2 AS t2")
        self.assertEqual(downstream.source_name, "")

        self.assertEqual(downstream.downstream, [])

    def test_lineage_union(self) -> None:
        schema = {"a": {"ax": "INT"}, "b": {"bx": "INT"}, "c": {"cx": "INT"}}
        node = lineage(
            "x",
            "SELECT ax AS x FROM a UNION SELECT bx FROM b UNION SELECT cx FROM c",
            schema=schema,
        )
        assert len(node.downstream) == 3

        node = lineage(
            "x",
            "SELECT x FROM (SELECT ax AS x FROM a UNION SELECT bx FROM b UNION SELECT cx FROM c)",
            schema=schema,
        )
        assert len(node.downstream) == 3

    def test_lineage_union_by_name_aligned(self) -> None:
        schema = {table: {"a": "INT", "b": "INT"} for table in ("t1", "t2")}
        for sql in (
            "SELECT a, b FROM t1 UNION ALL BY NAME SELECT a, B FROM t2",
            "SELECT (b) FROM t1 UNION ALL BY NAME SELECT (t2.b) FROM t2",
            "SELECT ((b)) AS b FROM t1 UNION ALL BY NAME SELECT ((b)) AS b FROM t2",
            "SELECT * FROM (SELECT b FROM t1 UNION ALL BY NAME SELECT b FROM t2) AS u",
            "SELECT COUNT(*) AS n, b FROM t1 GROUP BY b UNION ALL BY NAME "
            "SELECT COUNT(*) AS n, b FROM t2 GROUP BY b",
            "SELECT (SELECT MAX(x) FROM UNNEST([1, 2]) AS u(x)) AS a, b FROM t1 "
            "UNION ALL BY NAME SELECT a, b FROM t2",
            "WITH u(x, y) AS (SELECT a, b FROM t1 UNION ALL BY NAME SELECT a, b FROM t2) "
            "SELECT y AS b FROM u",
        ):
            for column in ("b", None):
                with self.subTest(sql=sql, column=column):
                    result = lineage(column, sql, schema=schema, dialect="duckdb")
                    node = result["b"] if isinstance(result, dict) else result
                    self.assertEqual(
                        sorted(leaf.name for leaf in node.walk() if not leaf.downstream),
                        ["t1.b", "t2.b"],
                    )

    def test_lineage_union_by_name_unsupported_alignment(self) -> None:
        schema = {table: {"a": "INT", "b": "INT", "c": "INT"} for table in ("t1", "t2")}
        for sql in (
            "SELECT a, b FROM t1 UNION ALL BY NAME SELECT b, a FROM t2",
            "SELECT ((b)) FROM t1 UNION ALL BY NAME SELECT ((b)) FROM t2",
            "SELECT a FROM t1 UNION ALL BY NAME SELECT a, b FROM t2",
            "SELECT a, b FROM t1 UNION ALL BY NAME SELECT a FROM t2",
            "SELECT a, b, c FROM t1 UNION ALL BY NAME SELECT c, b, a FROM t2",
            "SELECT b, b FROM t1 UNION ALL BY NAME SELECT b, b FROM t2",
            "SELECT * FROM t1 UNION ALL BY NAME SELECT a, b, c FROM t2",
            "SELECT a, b, c FROM t1 UNION ALL BY NAME SELECT t2.* FROM t2",
            "SELECT s.* AS b FROM (SELECT a FROM t1) AS s UNION ALL BY NAME SELECT b FROM t2",
            "SELECT UNNEST({'a': 1, 'b': 2}) AS b UNION ALL BY NAME "
            "SELECT UNNEST({'c': 3, 'd': 4}) AS b",
            "WITH u(b, c) AS (SELECT a, b FROM t1 UNION ALL BY NAME SELECT b, c FROM t2) "
            "SELECT b FROM u",
        ):
            for column in ("b", None):
                with self.subTest(sql=sql, column=column):
                    with self.assertRaisesRegex(sqlglot.errors.SqlglotError, "BY NAME"):
                        lineage(column, sql, schema=schema, dialect="duckdb")

    def test_lineage_union_by_name_unused_cte(self) -> None:
        schema = {
            "t1": {"a": "INT", "b": "INT"},
            "t2": {"a": "INT", "b": "INT"},
            "t3": {"a": "INT"},
        }
        cte = "WITH u AS (SELECT a, b FROM t1 UNION ALL BY NAME SELECT b, a FROM t2)"
        chain = cte + ", v AS (SELECT b FROM u UNION ALL SELECT b FROM t1)"
        nested = f"WITH v AS ({cte} SELECT b FROM u)"
        for with_clause in (cte, chain, nested):
            for column in ("a", None):
                with self.subTest(with_clause=with_clause, column=column):
                    result = lineage(
                        column, f"{with_clause} SELECT a FROM t3", schema=schema, dialect="duckdb"
                    )
                    node = result["a"] if isinstance(result, dict) else result
                    self.assertEqual(
                        [leaf.name for leaf in node.walk() if not leaf.downstream], ["t3.a"]
                    )

        for sql in (
            f"{chain} SELECT t3.a, v.b AS extra FROM t3 CROSS JOIN v",
            f"{cte} SELECT t3.a, (SELECT MAX(b) FROM u) AS extra FROM t3",
        ):
            with self.subTest(sql=sql):
                node = lineage("a", sql, schema=schema, dialect="duckdb")
                self.assertEqual(
                    [leaf.name for leaf in node.walk() if not leaf.downstream], ["t3.a"]
                )
                for column in ("extra", None):
                    with self.assertRaisesRegex(sqlglot.errors.SqlglotError, "BY NAME"):
                        lineage(column, sql, schema=schema, dialect="duckdb")

    def test_lineage_union_by_name_in_join_construct(self) -> None:
        schema = {"t1": {"a": "INT"}, "t2": {"a": "INT"}, "t3": {"b": "INT"}}
        sql = (
            "SELECT j.a FROM ((SELECT {cols} FROM t1 UNION ALL BY NAME SELECT {cols} FROM t2) "
            "AS u CROSS JOIN t3) AS j"
        )
        node = lineage("a", sql.format(cols="a"), schema=schema, dialect="duckdb")
        self.assertEqual(
            sorted(leaf.name for leaf in node.walk() if not leaf.downstream), ["t1.a", "t2.a"]
        )

        query = sqlglot.parse_one(sql.format(cols="*"), dialect="duckdb")
        original = query.find(sqlglot.exp.Union)
        assert original is not None
        original.meta["source"] = "caller"
        with self.assertRaisesRegex(sqlglot.errors.SqlglotError, "BY NAME"):
            lineage("a", query, schema=schema, dialect="duckdb", copy=False)

        for union in (original, query.find(sqlglot.exp.Union)):
            assert union is not None
            self.assertEqual(union.meta, {"source": "caller"})

    def test_lineage_union_by_name_masked_alignment(self) -> None:
        sql = (
            "WITH U(b, x) AS (SELECT a, b FROM t1 UNION ALL BY NAME SELECT a, x FROM t2), "
            "v AS (SELECT a FROM t1 UNION ALL BY NAME SELECT a FROM t2) "
            "SELECT v.a, u.x FROM v CROSS JOIN u"
        )
        schema = {"t1": {"a": "INT", "b": "INT"}, "t2": {"a": "INT", "x": "INT"}}
        node = lineage("a", sql, schema=schema, dialect="duckdb")
        self.assertEqual(
            sorted(leaf.name for leaf in node.walk() if not leaf.downstream), ["t1.a", "t2.a"]
        )
        with self.assertRaisesRegex(sqlglot.errors.SqlglotError, "BY NAME"):
            lineage("x", sql, schema=schema, dialect="duckdb")

    def test_lineage_union_by_name_with_prebuilt_scope(self) -> None:
        from sqlglot.optimizer import build_scope, qualify

        sql = "SELECT * FROM t1 UNION ALL BY NAME SELECT * FROM t2"
        schema = {table: {"a": "INT", "b": "INT"} for table in ("t1", "t2")}
        qualified = qualify.qualify(
            sqlglot.parse_one(sql, dialect="duckdb"),
            dialect="duckdb",
            schema=schema,
            identify=False,
        )
        node = lineage("b", sql, schema=schema, dialect="duckdb", scope=build_scope(qualified))
        self.assertEqual(
            sorted(leaf.name for leaf in node.walk() if not leaf.downstream), ["t1.b", "t2.b"]
        )
        with self.assertRaisesRegex(sqlglot.errors.SqlglotError, "BY NAME"):
            lineage("b", sql, schema=schema, dialect="duckdb")

        union = sqlglot.parse_one(
            "SELECT a, b FROM t1 UNION ALL BY NAME SELECT b, a FROM t2", dialect="duckdb"
        )
        with self.assertRaisesRegex(sqlglot.errors.SqlglotError, "BY NAME"):
            lineage("a", union, schema={}, dialect="duckdb", scope=build_scope(union), copy=False)

    def test_lineage_union_by_name_sibling_cte_scope(self) -> None:
        from sqlglot.optimizer import build_scope, qualify

        schema = {table: {"a": "INT", "b": "INT"} for table in ("t1", "t2")}

        def sources(columns: str) -> list[str]:
            sql = (
                f"WITH u AS (SELECT a, b FROM t1 UNION ALL BY NAME SELECT {columns} FROM t2), "
                "v AS (SELECT b FROM u) SELECT b FROM v"
            )
            query = sqlglot.parse_one(sql, dialect="duckdb")
            root = build_scope(
                qualify.qualify(query, dialect="duckdb", schema=schema, identify=False)
            )
            assert root is not None
            v = root.cte_scopes[1]
            node = lineage("b", v.expression, schema=schema, dialect="duckdb", scope=v)
            return sorted(leaf.name for leaf in node.walk() if not leaf.downstream)

        with self.assertRaisesRegex(sqlglot.errors.SqlglotError, "BY NAME"):
            sources("b, a")
        self.assertEqual(sources("a, b"), ["t1.b", "t2.b"])

    def test_lineage_lateral_flatten(self) -> None:
        node = lineage(
            "VALUE",
            "SELECT FLATTENED.VALUE FROM TEST_TABLE, LATERAL FLATTEN(INPUT => RESULT, OUTER => TRUE) FLATTENED",
            schema={"TEST_TABLE": {"RESULT": "ARRAY"}},
            dialect="snowflake",
        )
        self.assertEqual(node.name, "VALUE")

        downstream = node.downstream[0]
        self.assertEqual(downstream.name, "FLATTENED.VALUE")
        self.assertEqual(
            downstream.source.sql(dialect="snowflake"),
            "LATERAL FLATTEN(INPUT => TEST_TABLE.RESULT, OUTER => TRUE) AS FLATTENED(SEQ, KEY, PATH, INDEX, VALUE, THIS)",
        )
        self.assertEqual(downstream.expression.sql(dialect="snowflake"), "VALUE")
        self.assertEqual(len(downstream.downstream), 1)

        downstream = downstream.downstream[0]
        self.assertEqual(downstream.name, "TEST_TABLE.RESULT")
        self.assertEqual(downstream.source.sql(dialect="snowflake"), "TEST_TABLE AS TEST_TABLE")

        node = lineage(
            "FIELD",
            "SELECT FLATTENED.VALUE:field::text AS FIELD FROM SNOWFLAKE.SCHEMA.MODEL AS MODEL_ALIAS, LATERAL FLATTEN(INPUT => MODEL_ALIAS.A) AS FLATTENED",
            schema={"SNOWFLAKE": {"SCHEMA": {"TABLE": {"A": "integer"}}}},
            sources={"SNOWFLAKE.SCHEMA.MODEL": "SELECT A FROM SNOWFLAKE.SCHEMA.TABLE"},
            dialect="snowflake",
        )
        self.assertEqual(node.name, "FIELD")

        downstream = node.downstream[0]
        self.assertEqual(downstream.name, "FLATTENED.VALUE")
        self.assertEqual(
            downstream.source.sql(dialect="snowflake"),
            "LATERAL FLATTEN(INPUT => MODEL_ALIAS.A) AS FLATTENED(SEQ, KEY, PATH, INDEX, VALUE, THIS)",
        )
        self.assertEqual(downstream.expression.sql(dialect="snowflake"), "VALUE")
        self.assertEqual(len(downstream.downstream), 1)

        downstream = downstream.downstream[0]
        self.assertEqual(downstream.name, "MODEL_ALIAS.A")
        self.assertEqual(downstream.source_name, "SNOWFLAKE.SCHEMA.MODEL")
        self.assertEqual(
            downstream.source.sql(dialect="snowflake"),
            "SELECT TABLE.A AS A FROM SNOWFLAKE.SCHEMA.TABLE AS TABLE",
        )
        self.assertEqual(downstream.expression.sql(dialect="snowflake"), "TABLE.A AS A")
        self.assertEqual(len(downstream.downstream), 1)

        downstream = downstream.downstream[0]
        self.assertEqual(downstream.name, "TABLE.A")
        self.assertEqual(
            downstream.source.sql(dialect="snowflake"),
            "SNOWFLAKE.SCHEMA.TABLE AS TABLE",
        )
        self.assertEqual(
            downstream.expression.sql(dialect="snowflake"),
            "SNOWFLAKE.SCHEMA.TABLE AS TABLE",
        )

    def test_subquery(self) -> None:
        node = lineage(
            "output",
            "SELECT (SELECT max(t3.my_column) my_column FROM foo t3) AS output FROM table3",
            schema={"foo": {"my_column": "INT"}},
        )
        self.assertEqual(node.name, "output")
        node = node.downstream[0]
        self.assertEqual(node.name, "my_column")
        node = node.downstream[0]
        self.assertEqual(node.name, "t3.my_column")
        self.assertEqual(node.source.sql(), "foo AS t3")

        node = lineage(
            "y",
            "SELECT SUM((SELECT max(a) a from x) + (SELECT min(b) b from x) + c) AS y FROM x",
            schema={"x": {"a": "INT", "b": "INT", "c": "INT"}},
        )
        self.assertEqual(node.name, "y")
        self.assertEqual(len(node.downstream), 3)
        self.assertEqual(node.downstream[0].name, "a")
        self.assertEqual(node.downstream[1].name, "b")
        self.assertEqual(node.downstream[2].name, "x.c")

        node = lineage(
            "x",
            "WITH cte AS (SELECT a, b FROM z) SELECT sum(SELECT a FROM cte) AS x, (SELECT b FROM cte) as y FROM cte",
            schema={"z": {"a": "INT", "b": "INT"}},
        )
        self.assertEqual(node.name, "x")
        self.assertEqual(len(node.downstream), 1)
        node = node.downstream[0]
        self.assertEqual(node.name, "a")
        node = node.downstream[0]
        self.assertEqual(node.name, "cte.a")
        self.assertEqual(node.reference_node_name, "cte")
        node = node.downstream[0]
        self.assertEqual(node.name, "z.a")

        node = lineage(
            "a",
            """
            WITH foo AS (
              SELECT
                1 AS a
            ), bar AS (
              (
                SELECT
                  a + 1 AS a
                FROM foo
              )
            )
            (
              SELECT
                a + b AS a
              FROM bar
              CROSS JOIN (
                SELECT
                  2 AS b
              ) AS baz
            )
            """,
            schema={},
        )
        self.assertEqual(node.name, "a")
        self.assertEqual(len(node.downstream), 2)
        a, b = sorted(node.downstream, key=lambda n: n.name)
        self.assertEqual(a.name, "bar.a")
        self.assertEqual(len(a.downstream), 1)
        self.assertEqual(b.name, "baz.b")
        self.assertEqual(b.downstream, [])

        node = a.downstream[0]
        self.assertEqual(node.name, "foo.a")

        # Select from derived table
        node = lineage(
            "a",
            "SELECT a FROM (SELECT a FROM x) subquery",
            schema={"x": {"a": "INT"}},
        )
        self.assertEqual(node.name, "a")
        self.assertEqual(len(node.downstream), 1)
        node = node.downstream[0]
        self.assertEqual(node.name, "subquery.a")
        self.assertEqual(node.reference_node_name, "subquery")

        node = lineage(
            "a",
            "SELECT a FROM (SELECT a FROM x)",
            schema={"x": {"a": "INT"}},
        )
        self.assertEqual(node.name, "a")
        self.assertEqual(len(node.downstream), 1)
        node = node.downstream[0]
        self.assertEqual(node.name, "_0.a")
        self.assertEqual(node.reference_node_name, "_0")

    def test_parenthesized_query(self) -> None:
        schema = {"t": {"a": "INT"}, "u": {"b": "INT"}}
        for sql, expected in (
            ("(SELECT a FROM t)", ["t.a"]),
            ("((SELECT a FROM t)) ORDER BY (SELECT MAX(b) FROM u)", ["t.a"]),
            ("CREATE VIEW v AS (WITH c AS (SELECT a FROM t) SELECT a FROM c)", ["t.a"]),
            ("CREATE VIEW v AS ((SELECT a FROM t) UNION ALL (SELECT b FROM u))", ["t.a", "u.b"]),
        ):
            with self.subTest(sql=sql):
                node = lineage("a", sql, schema=schema)
                leaves = [n for n in node.walk() if not n.downstream]
                self.assertEqual([leaf.name for leaf in leaves], expected)
                for leaf in leaves:
                    self.assertIsInstance(leaf.expression, sqlglot.exp.Table)

    def test_lineage_cte_union(self) -> None:
        query = """
        WITH dataset AS (
            SELECT *
            FROM catalog.db.table_a

            UNION

            SELECT *
            FROM catalog.db.table_b
        )

        SELECT x, created_at FROM dataset;
        """
        schema = {
            "catalog": {
                "db": {
                    "table_a": {"x": "INT", "created_at": "DATETIME"},
                    "table_b": {"x": "INT", "created_at": "DATETIME"},
                }
            }
        }
        node = lineage("x", query, schema=schema)

        self.assertEqual(node.name, "x")

        downstream_a = node.downstream[0]
        self.assertEqual(downstream_a.name, "0")
        self.assertEqual(
            downstream_a.source.sql(),
            "SELECT table_a.x AS x FROM catalog.db.table_a AS table_a",
        )
        self.assertEqual(downstream_a.reference_node_name, "dataset")
        downstream_b = node.downstream[1]
        self.assertEqual(downstream_b.name, "0")
        self.assertEqual(
            downstream_b.source.sql(),
            "SELECT table_b.x AS x FROM catalog.db.table_b AS table_b",
        )
        self.assertEqual(downstream_b.reference_node_name, "dataset")

    def test_lineage_no_self_loops_with_multi_aliased_union_cte(self) -> None:
        # A 3+ branch UNION CTE parses to nested SetOps. Referencing it twice
        # via different aliases used to leave the upstream node cached at the
        # inner SetOp's key, so the second alias's traversal would find that
        # node on a cache hit and append it to its own downstream.
        query = """
        WITH three_way AS (
            SELECT a FROM t1
            UNION ALL
            SELECT a FROM t2
            UNION ALL
            SELECT a FROM t3
        ),
        attached AS (
            SELECT COALESCE(r1.a, r2.a) AS a
            FROM three_way AS r1
            LEFT JOIN three_way AS r2 ON r1.a = r2.a
        )
        SELECT a FROM attached
        """

        node = lineage(
            "a", query, schema={"t1": {"a": "INT"}, "t2": {"a": "INT"}, "t3": {"a": "INT"}}
        )

        visited: set[int] = set()
        stack = [(node, frozenset([id(node)]))]
        while stack:
            current, path = stack.pop()
            if id(current) in visited:
                continue
            visited.add(id(current))
            for child in current.downstream:
                self.assertNotIn(
                    id(child),
                    path,
                    f"cycle detected at node '{child.name}'",
                )
                stack.append((child, path | {id(child)}))

    def test_lineage_source_union(self) -> None:
        query = "SELECT x, created_at FROM dataset;"
        schema = {
            "catalog": {
                "db": {
                    "table_a": {"x": "INT", "created_at": "DATETIME"},
                    "table_b": {"x": "INT", "created_at": "DATETIME"},
                }
            }
        }
        node = lineage(
            "x",
            query,
            schema=schema,
            sources={
                "dataset": """
                SELECT *
                FROM catalog.db.table_a

                UNION

                SELECT *
                FROM catalog.db.table_b
                """
            },
        )

        self.assertEqual(node.name, "x")

        downstream_a = node.downstream[0]
        self.assertEqual(downstream_a.name, "0")
        self.assertEqual(downstream_a.source_name, "dataset")
        self.assertEqual(
            downstream_a.source.sql(),
            "SELECT table_a.x AS x FROM catalog.db.table_a AS table_a",
        )
        self.assertEqual(downstream_a.reference_node_name, "")
        downstream_b = node.downstream[1]
        self.assertEqual(downstream_b.name, "0")
        self.assertEqual(downstream_b.source_name, "dataset")
        self.assertEqual(
            downstream_b.source.sql(),
            "SELECT table_b.x AS x FROM catalog.db.table_b AS table_b",
        )
        self.assertEqual(downstream_b.reference_node_name, "")

    def test_select_star(self) -> None:
        node = lineage(
            "x", "SELECT x from (SELECT * from table_a)", schema={"table_a": {"x": "INT"}}
        )

        self.assertEqual(node.name, "x")

        downstream = node.downstream[0]
        self.assertEqual(downstream.name, "_0.x")
        self.assertEqual(downstream.source.sql(), "SELECT table_a.x AS x FROM table_a AS table_a")

        downstream = downstream.downstream[0]
        self.assertEqual(downstream.name, "table_a.x")
        self.assertEqual(downstream.source.sql(), "table_a AS table_a")

    def test_unnest(self) -> None:
        node = lineage(
            "b",
            "with _data as (select [struct(1 as a, 2 as b)] as col) select b from _data cross join unnest(col)",
            schema={},
        )
        self.assertEqual(node.name, "b")

    def test_lineage_normalize(self) -> None:
        node = lineage(
            "a", "WITH x AS (SELECT 1 a) SELECT a FROM x", schema={}, dialect="snowflake"
        )
        self.assertEqual(node.name, "A")

        with self.assertRaises(sqlglot.errors.SqlglotError):
            lineage('"a"', "WITH x AS (SELECT 1 a) SELECT a FROM x", schema={}, dialect="snowflake")

        node = lineage(
            "LN_NO",
            'SELECT LN_NO FROM (SELECT "LN_NO" FROM LOAN_TABLE) T',
            schema={"LOAN_TABLE": {"LN_NO": "INT"}},
            dialect="teradata",
        )
        self.assertEqual(node.name, "ln_no")
        self.assertEqual(node.downstream[0].name, "t.ln_no")
        self.assertEqual(node.downstream[0].downstream[0].name, 'loan_table."ln_no"')

    def test_ddl_lineage(self) -> None:
        sql = """
        INSERT /*+ HINT1 */
        INTO target (x, y)
        SELECT subq.x, subq.y
        FROM (
          SELECT /*+ HINT2 */
            t.x AS x,
            TO_DATE('2023-12-19', 'YYYY-MM-DD') AS y
          FROM s.t t
          WHERE 1 = 1 AND y = TO_DATE('2023-12-19', 'YYYY-MM-DD')
        ) subq
        """

        node = lineage("y", sql, schema={"s": {"t": {"x": "INT", "y": "INT"}}}, dialect="oracle")

        self.assertEqual(node.name, "Y")
        self.assertEqual(node.expression.sql(dialect="oracle"), "SUBQ.Y AS Y")

        downstream = node.downstream[0]
        self.assertEqual(downstream.name, "SUBQ.Y")
        self.assertEqual(
            downstream.expression.sql(dialect="oracle"),
            "TO_DATE('2023-12-19', 'YYYY-MM-DD') AS Y",
        )

    def test_trim(self) -> None:
        sql = """
            SELECT a, b, c
            FROM (select a, b, c from y) z
        """

        node = lineage(
            "a", sql, schema={"y": {"a": "INT", "b": "INT", "c": "INT"}}, trim_selects=False
        )

        self.assertEqual(node.name, "a")
        self.assertEqual(
            node.source.sql(),
            "SELECT z.a AS a, z.b AS b, z.c AS c FROM (SELECT y.a AS a, y.b AS b, y.c AS c FROM y AS y) AS z",
        )

        downstream = node.downstream[0]
        self.assertEqual(downstream.name, "z.a")
        self.assertEqual(downstream.source.sql(), "SELECT y.a AS a, y.b AS b, y.c AS c FROM y AS y")

    def test_node_name_doesnt_contain_comment(self) -> None:
        sql = "SELECT * FROM (SELECT x /* c */ FROM t1) AS t2"
        node = lineage("x", sql, schema={"t1": {"x": "INT"}})

        self.assertEqual(len(node.downstream), 1)
        self.assertEqual(len(node.downstream[0].downstream), 1)
        self.assertEqual(node.downstream[0].downstream[0].name, "t1.x")

    def test_pivot_without_alias(self) -> None:
        sql = """
        SELECT
            a as other_a
        FROM (select value,category from sample_data)
        PIVOT (
            sum(value)
            FOR category IN ('a', 'b')
        );
        """
        node = lineage("other_a", sql, schema={"sample_data": {"value": "INT", "category": "TEXT"}})

        self.assertEqual(node.downstream[0].name, "_0.value")
        self.assertEqual(node.downstream[0].downstream[0].name, "sample_data.value")

    def test_pivot_with_alias(self) -> None:
        sql = """
            SELECT
                cat_a_s as other_as
            FROM sample_data
            PIVOT (
                sum(value) as s, max(price)
                FOR category IN ('a' as cat_a, 'b')
            )
        """
        node = lineage(
            "other_as",
            sql,
            schema={"sample_data": {"value": "INT", "category": "TEXT", "price": "DOUBLE"}},
        )

        self.assertEqual(len(node.downstream), 1)
        self.assertEqual(node.downstream[0].name, "sample_data.value")

    def test_pivot_with_cte(self) -> None:
        sql = """
        WITH t as (
            SELECT
                a as other_a
            FROM sample_data
            PIVOT (
                sum(value)
                FOR category IN ('a', 'b')
            )
        )
        select other_a from t
        """
        node = lineage("other_a", sql, schema={"sample_data": {"value": "INT", "category": "TEXT"}})

        self.assertEqual(node.downstream[0].name, "t.other_a")
        self.assertEqual(node.downstream[0].reference_node_name, "t")
        self.assertEqual(node.downstream[0].downstream[0].name, "sample_data.value")

    def test_pivot_with_implicit_column_of_pivoted_source(self) -> None:
        sql = """
        SELECT empid
        FROM quarterly_sales
            PIVOT(SUM(amount) FOR quarter IN (
            '2023_Q1',
            '2023_Q2',
            '2023_Q3'))
        ORDER BY empid;
        """
        node = lineage(
            "empid",
            sql,
            schema={"quarterly_sales": {"empid": "INT", "amount": "INT", "quarter": "VARCHAR"}},
        )

        self.assertEqual(node.downstream[0].name, "quarterly_sales.empid")

    def test_pivot_with_implicit_column_of_pivoted_source_and_cte(self) -> None:
        sql = """
        WITH t as (
            SELECT empid
            FROM quarterly_sales
            PIVOT(SUM(amount) FOR quarter IN (
                '2023_Q1',
                '2023_Q2',
                '2023_Q3'))
        )
        select empid from t
        """
        node = lineage(
            "empid",
            sql,
            schema={"quarterly_sales": {"empid": "INT", "amount": "INT", "quarter": "VARCHAR"}},
        )

        self.assertEqual(node.downstream[0].name, "t.empid")
        self.assertEqual(node.downstream[0].reference_node_name, "t")
        self.assertEqual(node.downstream[0].downstream[0].name, "quarterly_sales.empid")

    def test_unpivot(self) -> None:
        sql = """
        SELECT id, metric_name, score
        FROM sales UNPIVOT (score FOR metric_name IN (jan, feb))
        """
        schema = {"sales": {"id": "int", "jan": "int", "feb": "int"}}

        node = lineage("score", sql, schema=schema, dialect="snowflake")
        self.assertEqual([d.name for d in node.downstream], ["SALES.JAN", "SALES.FEB"])

        node = lineage("metric_name", sql, schema=schema, dialect="snowflake")
        self.assertEqual([d.name for d in node.downstream], ["SALES.JAN", "SALES.FEB"])

        node = lineage("id", sql, schema=schema, dialect="snowflake")
        self.assertEqual([d.name for d in node.downstream], ["SALES.ID"])

    def test_unpivot_with_cte(self) -> None:
        sql = """
        WITH src AS (
          SELECT id, jan, feb FROM sales
        )
        SELECT id, metric_name, score
        FROM src UNPIVOT (score FOR metric_name IN (jan, feb))
        """
        schema = {"sales": {"id": "int", "jan": "int", "feb": "int"}}

        node = lineage("score", sql, schema=schema, dialect="snowflake")
        self.assertEqual([d.name for d in node.downstream], ["SRC.JAN", "SRC.FEB"])
        self.assertEqual(node.downstream[0].downstream[0].name, "SALES.JAN")
        self.assertEqual(node.downstream[1].downstream[0].name, "SALES.FEB")

        node = lineage("id", sql, schema=schema, dialect="snowflake")
        self.assertEqual(node.downstream[0].name, "SRC.ID")
        self.assertEqual(node.downstream[0].downstream[0].name, "SALES.ID")

    def test_unpivot_multi_column(self) -> None:
        sql = """
        SELECT product, semesters, first_half_sales, second_half_sales
        FROM produce
        UNPIVOT((first_half_sales, second_half_sales) FOR semesters IN ((q1, q2) AS 'semester_1', (q3, q4) AS 'semester_2'))
        """
        schema = {
            "produce": {
                "product": "string",
                "q1": "int64",
                "q2": "int64",
                "q3": "int64",
                "q4": "int64",
            }
        }

        node = lineage("first_half_sales", sql, schema=schema, dialect="bigquery")
        self.assertEqual([d.name for d in node.downstream], ["produce.q1", "produce.q3"])

        node = lineage("second_half_sales", sql, schema=schema, dialect="bigquery")
        self.assertEqual([d.name for d in node.downstream], ["produce.q2", "produce.q4"])

        node = lineage("semesters", sql, schema=schema, dialect="bigquery")
        self.assertEqual(
            [d.name for d in node.downstream],
            ["produce.q1", "produce.q2", "produce.q3", "produce.q4"],
        )

        node = lineage("product", sql, schema=schema, dialect="bigquery")
        self.assertEqual([d.name for d in node.downstream], ["produce.product"])

    def test_unpivot_with_alias_columns(self) -> None:
        sql = """
        WITH src AS (
          SELECT empid, dept, jan, feb FROM monthly_sales
        )
        SELECT m, s, e FROM src UNPIVOT(sales FOR month IN (jan, feb)) AS t(e, d, m, s)
        """
        schema = {"monthly_sales": {"empid": "int", "dept": "text", "jan": "int", "feb": "int"}}

        for renamed in ("s", "m"):
            node = lineage(renamed, sql, schema=schema, dialect="snowflake")
            self.assertEqual([d.name for d in node.downstream], ["SRC.JAN", "SRC.FEB"])
            self.assertEqual(node.downstream[0].downstream[0].name, "MONTHLY_SALES.JAN")
            self.assertEqual(node.downstream[1].downstream[0].name, "MONTHLY_SALES.FEB")

        node = lineage("e", sql, schema=schema, dialect="snowflake")
        self.assertEqual(node.downstream[0].name, "SRC.EMPID")
        self.assertEqual(node.downstream[0].downstream[0].name, "MONTHLY_SALES.EMPID")

        # Physical table source: the pre-pivot columns come from the schema
        sql = "SELECT m, s, e FROM monthly_sales UNPIVOT(sales FOR month IN (jan, feb)) AS t(e, d, m, s)"

        for renamed in ("s", "m"):
            node = lineage(renamed, sql, schema=schema, dialect="snowflake")
            self.assertEqual(
                [d.name for d in node.downstream], ["MONTHLY_SALES.JAN", "MONTHLY_SALES.FEB"]
            )

        node = lineage("e", sql, schema=schema, dialect="snowflake")
        self.assertEqual([d.name for d in node.downstream], ["MONTHLY_SALES.EMPID"])

        # Without a schema the star can't be expanded, so the positional renames are
        # unknowable and must not be applied (else `d` would misalign to jan/feb)
        sql = """
        WITH src AS (SELECT * FROM monthly_sales)
        SELECT d FROM src UNPIVOT(sales FOR month IN (jan, feb)) AS t(e, d, m, s)
        """
        node = lineage("d", sql, schema={}, dialect="snowflake")
        self.assertEqual([d.name for d in node.downstream], ["SRC.D"])

    def test_chained_pivots(self) -> None:
        """Each operator in a chain consumes the previous one's output, so the mappings
        have to be folded rather than read off a single operator."""
        schema = {
            "sales": {"id": "int", "jan": "int", "feb": "int", "north": "int", "south": "int"}
        }
        sql = """
        SELECT id, score, headcount
        FROM sales UNPIVOT(score FOR month IN (jan, feb)) UNPIVOT(headcount FOR region IN (north, south))
        """

        node = lineage("score", sql, schema=schema, dialect="snowflake")
        self.assertEqual([d.name for d in node.downstream], ["SALES.JAN", "SALES.FEB"])

        node = lineage("headcount", sql, schema=schema, dialect="snowflake")
        self.assertEqual([d.name for d in node.downstream], ["SALES.NORTH", "SALES.SOUTH"])

        # A column that survives every operator still traces back to the source
        node = lineage("id", sql, schema=schema, dialect="snowflake")
        self.assertEqual([d.name for d in node.downstream], ["SALES.ID"])

    def test_chained_pivots_through_cte(self) -> None:
        schema = {
            "sales": {"id": "int", "jan": "int", "feb": "int", "north": "int", "south": "int"}
        }
        sql = """
        WITH src AS (SELECT id, jan, feb, north, south FROM sales)
        SELECT score FROM src
        UNPIVOT(score FOR month IN (jan, feb)) UNPIVOT(headcount FOR region IN (north, south))
        """
        node = lineage("score", sql, schema=schema, dialect="snowflake")

        self.assertEqual([d.name for d in node.downstream], ["SRC.JAN", "SRC.FEB"])
        self.assertEqual(node.downstream[0].downstream[0].name, "SALES.JAN")
        self.assertEqual(node.downstream[1].downstream[0].name, "SALES.FEB")

    def test_chained_pivots_mixed(self) -> None:
        # The UNPIVOT consumes columns the PIVOT produced, so they resolve through it
        schema = {"t": {"id": "int", "cat": "text", "val": "int"}}
        sql = """
        SELECT id, c, v FROM t
        PIVOT(SUM(val) FOR cat IN ('a' AS a, 'b' AS b)) UNPIVOT(v FOR c IN (a, b))
        """

        node = lineage("v", sql, schema=schema, dialect="snowflake")
        self.assertEqual([d.name for d in node.downstream], ["T.VAL", "T.VAL"])

        node = lineage("id", sql, schema=schema, dialect="snowflake")
        self.assertEqual([d.name for d in node.downstream], ["T.ID"])

    def test_chained_pivots_with_alias_columns(self) -> None:
        # The alias column list renames the chain's *final* output positionally, so a
        # column an earlier operator produced is reached under its renamed name
        schema = {
            "m": {
                "empid": "int",
                "dept": "text",
                "jan": "int",
                "feb": "int",
                "n": "int",
                "s": "int",
            }
        }
        sql = """
        SELECT a, b, c, d, e, f FROM m
        UNPIVOT(sales FOR mon IN (jan, feb)) UNPIVOT(hc FOR reg IN (n, s)) AS t(a, b, c, d, e, f)
        """
        expected = {
            "a": ["M.EMPID"],
            "b": ["M.DEPT"],
            "c": ["M.JAN", "M.FEB"],
            "d": ["M.JAN", "M.FEB"],
            "e": ["M.N", "M.S"],
            "f": ["M.N", "M.S"],
        }
        for column, downstream in expected.items():
            with self.subTest(column):
                node = lineage(column, sql, schema=schema, dialect="snowflake")
                self.assertEqual([d.name for d in node.downstream], downstream)

    def test_chained_pivots_consuming_alias_columns(self) -> None:
        # An earlier operator's alias column list renames passthroughs (b -> north,
        # c -> south), and a later operator consumes them under the new names
        schema = {
            "sales": {"id": "int", "jan": "int", "feb": "int", "north": "int", "south": "int"}
        }
        sql = """
        SELECT hc, region FROM sales
        UNPIVOT(score FOR month IN (jan, feb)) AS u1(a, b, c, d)
        UNPIVOT(hc FOR region IN (b, c))
        """
        for column in ("hc", "region"):
            with self.subTest(column):
                node = lineage(column, sql, schema=schema, dialect="duckdb")
                self.assertEqual([d.name for d in node.downstream], ["sales.north", "sales.south"])

        # Multi-value form: the value columns are derived positionally from the entries
        sql = """
        SELECT hi, lo FROM sales
        UNPIVOT(score FOR month IN (jan, feb)) AS u1(a, b, c, d)
        UNPIVOT((hi, lo) FOR region IN ((b, c)))
        """
        node = lineage("hi", sql, schema=schema, dialect="duckdb")
        self.assertEqual([d.name for d in node.downstream], ["sales.north"])

        node = lineage("lo", sql, schema=schema, dialect="duckdb")
        self.assertEqual([d.name for d in node.downstream], ["sales.south"])

    def test_multiple_pivoted_sources(self) -> None:
        # Pivots over different sources don't form a chain, so folding them would trace
        # `hc` through the other source's `val` output; degrade to leaves instead
        schema = {
            "t1": {"id": "int", "jan": "int", "feb": "int"},
            "t2": {"id": "int", "val": "int", "other": "int"},
        }
        sql = """
        SELECT s1.val, s2.hc
        FROM t1 UNPIVOT(val FOR m IN (jan, feb)) AS s1
        JOIN t2 UNPIVOT(hc FOR r IN (val, other)) AS s2 ON s1.id = s2.id
        """
        node = lineage("hc", sql, schema=schema, dialect="snowflake")
        self.assertEqual([d.name for d in node.downstream], ["S2.HC"])

        node = lineage("val", sql, schema=schema, dialect="snowflake")
        self.assertEqual([d.name for d in node.downstream], ["S1.VAL"])

    def test_pivot_with_alias_columns(self) -> None:
        sql = """
        SELECT x FROM (SELECT value, category FROM sample_data) AS sd
        PIVOT (SUM(value) FOR category IN ('a', 'b')) AS p(x, y)
        """
        node = lineage("x", sql, schema={"sample_data": {"value": "INT", "category": "TEXT"}})

        self.assertEqual(node.downstream[0].name, "sd.value")
        self.assertEqual(node.downstream[0].downstream[0].name, "sample_data.value")

    def test_table_udtf_snowflake(self) -> None:
        lateral_flatten = """
        SELECT f.value:external_id::string AS external_id
        FROM database_name.schema_name.table_name AS raw,
        LATERAL FLATTEN(events) AS f
        """
        table_flatten = """
        SELECT f.value:external_id::string AS external_id
        FROM database_name.schema_name.table_name AS raw
        JOIN TABLE(FLATTEN(events)) AS f
        """

        schema = {"database_name": {"schema_name": {"table_name": {"events": "ARRAY"}}}}
        lateral_node = lineage("external_id", lateral_flatten, schema=schema, dialect="snowflake")
        table_node = lineage("external_id", table_flatten, schema=schema, dialect="snowflake")

        self.assertEqual(lateral_node.name, "EXTERNAL_ID")
        self.assertEqual(table_node.name, "EXTERNAL_ID")

        lateral_node = lateral_node.downstream[0]
        table_node = table_node.downstream[0]

        self.assertEqual(lateral_node.name, "F.VALUE")
        self.assertEqual(
            lateral_node.source.sql("snowflake"),
            "LATERAL FLATTEN(RAW.EVENTS) AS F(SEQ, KEY, PATH, INDEX, VALUE, THIS)",
        )

        self.assertEqual(table_node.name, "F.VALUE")
        self.assertEqual(table_node.source.sql("snowflake"), "TABLE(FLATTEN(RAW.EVENTS)) AS F")

        lateral_node = lateral_node.downstream[0]
        table_node = table_node.downstream[0]

        self.assertEqual(lateral_node.name, "RAW.EVENTS")
        self.assertEqual(
            lateral_node.source.sql("snowflake"),
            "DATABASE_NAME.SCHEMA_NAME.TABLE_NAME AS RAW",
        )

        self.assertEqual(table_node.name, "RAW.EVENTS")
        self.assertEqual(
            table_node.source.sql("snowflake"),
            "DATABASE_NAME.SCHEMA_NAME.TABLE_NAME AS RAW",
        )

    def test_table_udtfs(self) -> None:
        sql = """
        WITH t AS (
          SELECT p.user_id, gs.n AS to_deposit_days
          FROM tbl1 AS p
          CROSS JOIN (
            SELECT generate_series AS n FROM TABLE(generate_series(0, 8000))
          ) AS gs
        ),
        t2 AS (
          SELECT t.* FROM t
        )
        SELECT user_id, to_deposit_days FROM t2
        """
        schema = {"tbl1": {"user_id": "BIGINT"}}

        node = lineage(
            "to_deposit_days",
            sql,
            schema=schema,
            dialect="starrocks",
            expand_stars=True,
            validate_qualify_columns=True,
        )

        node = node.downstream[0].downstream[0].downstream[0].downstream[0]
        self.assertEqual(node.name, "_0.generate_series")
        self.assertEqual(
            node.source.sql("starrocks"),
            "TABLE(GENERATE_SERIES(0, 8000)) AS _0(generate_series)",
        )

    def test_pivot_with_subquery(self) -> None:
        schema = {
            "loan_ledger": {
                "product_type": "varchar",
                "month": "date",
                "loan_id": "int",
            }
        }

        sql = """
        WITH cte AS (
            SELECT * FROM (
                SELECT product_type, month, loan_id
                FROM loan_ledger
            ) PIVOT (
                COUNT(loan_id) FOR month IN ('2024-10', '2024-11')
            )
        )
        SELECT
            cte.product_type AS product_type,
            cte."2024-10" AS "2024-10"
        FROM cte
        """

        node = lineage("product_type", sql, dialect="duckdb", schema=schema)
        self.assertEqual(node.downstream[0].name, "cte.product_type")
        self.assertEqual(node.downstream[0].downstream[0].name, "_0.product_type")
        self.assertEqual(
            node.downstream[0].downstream[0].downstream[0].name,
            "loan_ledger.product_type",
        )

        node = lineage('"2024-10"', sql, dialect="duckdb", schema=schema)
        self.assertEqual(node.downstream[0].name, "cte.2024-10")
        self.assertEqual(node.downstream[0].downstream[0].name, "_0.loan_id")
        self.assertEqual(node.downstream[0].downstream[0].downstream[0].name, "loan_ledger.loan_id")

    def test_copy_flag(self) -> None:
        schema = {
            "x": {
                "a": "int",
            },
        }

        query = sqlglot.parse_one("SELECT a FROM z")
        sources = {
            "y": sqlglot.parse_one("SELECT * FROM x"),
            "z": sqlglot.parse_one("SELECT * FROM y"),
        }

        lineage("a", query, schema=schema, sources=sources, copy=False)

        self.assertEqual(sources["y"].sql(), "SELECT * FROM x")
        self.assertEqual(sources["z"].sql(), "SELECT * FROM y")
        self.assertEqual(
            query.sql(),
            "SELECT z.a AS a FROM (SELECT y.a AS a FROM (SELECT x.a AS a FROM x AS x) AS y /* source: y */) AS z /* source: z */",
        )

        query = sqlglot.parse_one("SELECT a FROM z")
        sources = {
            "y": sqlglot.parse_one("SELECT * FROM x"),
            "z": sqlglot.parse_one("SELECT * FROM y"),
        }

        lineage("a", query, schema=schema, sources=sources, copy=True)

        self.assertEqual(sources["y"].sql(), "SELECT * FROM x")
        self.assertEqual(sources["z"].sql(), "SELECT * FROM y")
        self.assertEqual(query.sql(), "SELECT a FROM z")

        query = sqlglot.parse_one("SELECT a FROM z")
        sources = {
            "y": sqlglot.parse_one("SELECT * FROM x"),
            "z": sqlglot.parse_one("SELECT * FROM y"),
        }

        query = sqlglot.parse_one("SELECT a FROM x")
        lineage("a", query, schema=schema, copy=False)

        self.assertEqual(query.sql(), "SELECT x.a AS a FROM x AS x")

        query = sqlglot.parse_one("SELECT a FROM x")
        lineage("a", query, schema=schema, copy=True)

        self.assertEqual(query.sql(), "SELECT a FROM x")

    def test_lineage_shared_cte_performance(self) -> None:
        """Shared CTEs referenced from multiple places should not cause exponential expansion.

        Each cte_k joins cte_{k-1} with itself and references both sides
        (t1.a + t2.a), so without memoization to_node() is called 2^N times.
        With N=12 that's 4096 expansions.
        """
        n_levels = 12
        ctes = ["cte_0 AS (SELECT a FROM base_table)"]
        for k in range(1, n_levels):
            prev = f"cte_{k - 1}"
            ctes.append(
                f"cte_{k} AS (SELECT t1.a + t2.a AS a FROM {prev} t1 JOIN {prev} t2 ON t1.a = t2.a)"
            )
        sql = "WITH " + ",\n     ".join(ctes) + f"\nSELECT a FROM cte_{n_levels - 1}"

        node = lineage("a", sql, schema={"base_table": {"a": "int"}})

        # Walk the DAG and verify structure.
        all_nodes = list(node.walk())

        # shared references keep node count small (O(N), not O(2^N)).
        self.assertLess(
            len(all_nodes),
            200,
            f"got {len(all_nodes)} nodes -- DAG walk may be broken",
        )

        # walk() should yield each node exactly once.
        all_ids = [id(n) for n in all_nodes]
        self.assertEqual(len(all_ids), len(set(all_ids)))

        # Leaf nodes should reference base_table.
        leaves = [n for n in all_nodes if not n.downstream]
        self.assertGreater(len(leaves), 0)
        self.assertTrue(all("base_table" in n.source.sql() for n in leaves))

    def test_lineage_cte_self_join_distinct_aliases(self) -> None:
        node = lineage(
            "combined",
            "WITH shared AS (SELECT a FROM x) SELECT s1.a + s2.a AS combined FROM shared s1, shared s2",
            schema={"x": {"a": "int"}},
        )
        downstream_names = sorted(d.name for d in node.downstream)
        self.assertEqual(downstream_names, ["s1.a", "s2.a"])

    def test_lineage_all_columns(self) -> None:
        # column=None returns dict[name, Node] for every top-level output column.
        result = lineage(
            None,
            "SELECT a, b + 1 AS bp FROM x",
            schema={"x": {"a": "int", "b": "int"}},
        )
        self.assertIsInstance(result, dict)
        self.assertEqual(set(result), {"a", "bp"})

        # Each entry is a Node; same shape as single-column lineage().
        single = lineage(
            "a", "SELECT a, b + 1 AS bp FROM x", schema={"x": {"a": "int", "b": "int"}}
        )
        self.assertEqual(result["a"].name, single.name)
        self.assertEqual(
            [d.name for d in result["a"].downstream], [d.name for d in single.downstream]
        )

    def test_lineage_on_node_hook(self) -> None:
        nodes_visited: list[str] = []

        def hook(node):
            nodes_visited.append(node.name)
            node.payload["seen"] = True

        result = lineage(
            None,
            "WITH t AS (SELECT a + 1 AS v FROM x) SELECT v FROM t",
            schema={"x": {"a": "int"}},
            on_node=hook,
        )
        # Top-level v + CTE-internal t.v + base leaf x.a => 3 fires minimum.
        self.assertGreaterEqual(len(nodes_visited), 3)
        self.assertTrue(result["v"].payload.get("seen"))

        # Walk the chain: every node in the DAG has the payload set.
        self.assertTrue(all(n.payload.get("seen") for n in result["v"].walk()))

    def test_lineage_all_columns_shares_nodes_across_outputs(self) -> None:
        # Different output columns referencing the same upstream column should
        # share the same downstream Node — the per-call cache deduplicates
        # repeated traversals of the same (scope, column, parent context).
        result = lineage(
            None,
            "WITH t AS (SELECT a, b FROM x) SELECT a, a + b AS ab FROM t",
            schema={"x": {"a": "int", "b": "int"}},
        )
        self.assertEqual(set(result), {"a", "ab"})

        # `a` flows directly through t.a; `ab` references t.a too. The Node
        # representing t.a should be the same Python object in both chains.
        a_via_a = result["a"].downstream[0]
        a_via_ab = next(d for d in result["ab"].downstream if d.name == "t.a")
        self.assertIs(a_via_a, a_via_ab)

        # And the deeper x.a leaf is shared as well.
        self.assertIs(a_via_a.downstream[0], a_via_ab.downstream[0])

    def test_lineage_all_columns_set_operation(self) -> None:
        # UNION CTE referenced from a top-level select. Each output column
        # should fan out to one downstream per branch of the UNION.
        result = lineage(
            None,
            """
            WITH u AS (SELECT a, b FROM x UNION ALL SELECT a, b FROM y)
            SELECT a, b FROM u
            """,
            schema={"x": {"a": "int", "b": "int"}, "y": {"a": "int", "b": "int"}},
        )
        self.assertEqual(set(result), {"a", "b"})

        for col in ("a", "b"):
            branches = result[col].downstream
            self.assertEqual(len(branches), 2)
            sources = sorted(
                leaf.expression.sql()
                for branch in branches
                for leaf in branch.walk()
                if leaf.expression.sql().endswith("AS x") or leaf.expression.sql().endswith("AS y")
            )
            self.assertEqual(sources, ["x AS x", "y AS y"])

    def test_lineage_all_columns_with_prebuilt_scope(self) -> None:
        # When a pre-qualified scope is passed, lineage must not re-qualify;
        # results should match the no-scope path.
        from sqlglot.optimizer import qualify
        from sqlglot.optimizer.scope import build_scope

        sql = "SELECT a, b + 1 AS bp FROM x"
        schema = {"x": {"a": "int", "b": "int"}}

        # Mirror lineage()'s internal qualify defaults so the two paths
        # produce structurally identical Node trees.
        qualified = qualify.qualify(
            sqlglot.parse_one(sql),
            schema=schema,
            validate_qualify_columns=False,
            identify=False,
        )
        scope = build_scope(qualified)

        from_scope = lineage(None, qualified, schema=schema, scope=scope)
        from_sql = lineage(None, sql, schema=schema)

        self.assertEqual(set(from_scope), set(from_sql))
        for name in from_scope:
            self.assertEqual(from_scope[name].name, from_sql[name].name)
            self.assertEqual(
                [d.name for d in from_scope[name].downstream],
                [d.name for d in from_sql[name].downstream],
            )

    def test_lineage_on_node_orders_children_before_parents(self) -> None:
        # The on_node callback must fire on a Node only after its downstream
        # has been fully populated — i.e. all of its children have already
        # received their on_node call. This is the invariant that lets
        # callers populate payload bottom-up from already-finalized children.
        order: list[int] = []

        def hook(node):
            order.append(id(node))

        result = lineage(
            None,
            "WITH t AS (SELECT a + 1 AS v FROM x) SELECT v FROM t",
            schema={"x": {"a": "int"}},
            on_node=hook,
        )

        position = {nid: i for i, nid in enumerate(order)}
        for node in result["v"].walk():
            for child in node.downstream:
                self.assertLess(
                    position[id(child)],
                    position[id(node)],
                    f"{child.name!r} fired after parent {node.name!r}",
                )

    def test_lineage_on_node_fires_once_per_node(self) -> None:
        # Caching means each Node is created exactly once even if reached
        # from multiple parents; the on_node callback must reflect that.
        counts: dict[int, int] = {}

        def hook(node):
            counts[id(node)] = counts.get(id(node), 0) + 1

        result = lineage(
            None,
            "WITH t AS (SELECT a, b FROM x) SELECT a, a + b AS ab FROM t",
            schema={"x": {"a": "int", "b": "int"}},
            on_node=hook,
        )

        # Walk every reachable Node from both output columns; each should
        # have been emitted to the hook exactly once.
        seen: set[int] = set()
        for top in result.values():
            for node in top.walk():
                seen.add(id(node))
        for nid in seen:
            self.assertEqual(counts.get(nid, 0), 1)

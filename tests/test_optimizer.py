import json
import sqlite3
import sys
import tempfile
import unittest
from concurrent.futures import ProcessPoolExecutor, as_completed, wait
from decimal import MAX_EMAX
from functools import partial
from multiprocessing import get_context
from unittest.mock import patch

import duckdb
from pandas.testing import assert_frame_equal

import sqlglot
from sqlglot import exp, optimizer, parse_one
from sqlglot.errors import ANSI_RESET, ANSI_UNDERLINE, OptimizeError, SchemaError
from sqlglot.optimizer.annotate_types import TypeAnnotator, annotate_types
from sqlglot.optimizer.canonicalize_internal_names import canonicalize_internal_names
from sqlglot.optimizer.journal import record, revert
from sqlglot.optimizer.normalize import normalization_distance
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.resolver import Resolver
from sqlglot.optimizer.scope import build_scope, traverse_scope, walk_in_scope
from sqlglot.schema import MappingSchema
from tests.helpers import (
    TPCDS_SCHEMA,
    TPCH_SCHEMA,
    _extract_meta,
    assert_logger_contains,
    load_sql_fixture_pairs,
    load_sql_fixtures,
    string_to_bool,
)


def parse_and_optimize(func, sql, read_dialect, **kwargs):
    optimized = func(parse_one(sql, read=read_dialect), **kwargs)

    for expression in optimized.walk():
        for arg_key, arg in expression.args.items():
            for child in arg if isinstance(arg, list) else [arg]:
                if isinstance(child, exp.Expr):
                    assert child.arg_key == arg_key, f"{child.sql()} isn't {arg_key}"
                    assert child.parent is expression, f"{child.sql()} isn't a child of its parent"

    return optimized


def qualify_then_canonicalize(expression, **qualify_kwargs):
    return canonicalize_internal_names(qualify(expression, **qualify_kwargs))


def qualify_columns(expression, validate_qualify_columns=True, **kwargs):
    expression = optimizer.qualify.qualify(
        expression,
        validate_qualify_columns=validate_qualify_columns,
        identify=False,
        **kwargs,
    )
    return expression


def pushdown_projections(expression, **kwargs):
    expression = optimizer.qualify_tables.qualify_tables(expression)
    expression = optimizer.normalize_identifiers.normalize_identifiers(
        expression, dialect=kwargs.get("dialect")
    )
    expression = optimizer.qualify_columns.qualify_columns(expression, **kwargs)
    expression = optimizer.pushdown_projections.pushdown_projections(expression)
    return expression


def normalize(expression, **kwargs):
    schema = kwargs.get("schema")

    expression = optimizer.normalize.normalize(expression, dnf=False)
    expression = annotate_types(expression, schema=schema)
    return optimizer.simplify.simplify(expression)


def simplify(expression, **kwargs):
    dialect = kwargs.get("dialect")
    schema = kwargs.get("schema")

    expression = annotate_types(expression, schema=schema, dialect=dialect)
    return optimizer.simplify.simplify(
        expression, constant_propagation=True, coalesce_simplification=True, dialect=dialect
    )


def pushdown_ctes(expression, **kwargs):
    optimizer.qualify_columns.pushdown_cte_alias_columns(build_scope(expression))
    return expression


def annotate_functions(expression, **kwargs):
    dialect = kwargs.get("dialect")
    schema = kwargs.get("schema")

    annotated = annotate_types(expression, dialect=dialect, schema=schema)

    return annotated.expressions[0]


class TestMatchRecognizeScope(unittest.TestCase):
    def test_join_ownership(self):
        match = (
            "t MATCH_RECOGNIZE (PARTITION BY k ORDER BY v MEASURES MATCH_NUMBER() AS n "
            "PATTERN (p) DEFINE p AS p.v > (SELECT MIN(b) FROM bounds)) AS m"
        )
        for wrapped in (False, True):
            with self.subTest(wrapped=wrapped):
                source = f"{match} CROSS JOIN d"
                if wrapped:
                    source = f"({source})"
                query = parse_one(f"SELECT m.n FROM {source}", read="trino")
                outer = build_scope(query)
                inner = outer.sources["m"]
                self.assertEqual(list(inner.selected_sources), ["t"])
                self.assertTrue(inner.scans_all_subscope_columns)
                self.assertEqual(inner.joins, [])
                self.assertEqual([j.alias_or_name for j in outer.joins], ["d"])
                self.assertEqual(len(outer.direct_joins), int(not wrapped))
                self.assertIs(inner.subquery_scopes[0].parent, inner)

    def test_prune_independent_inputs(self):
        for predicate in ("v > 0", "p.v > 0"):
            with self.subTest(predicate=predicate):
                query = parse_one(
                    "WITH events AS (SELECT 1 AS k, 2 AS v), "
                    "other AS (SELECT 3 AS id, 4 AS unused) "
                    "SELECT n, o.id FROM events MATCH_RECOGNIZE "
                    "(PARTITION BY k ORDER BY v MEASURES MATCH_NUMBER() AS n "
                    f"PATTERN (p) DEFINE p AS {predicate}) AS m CROSS JOIN other AS o",
                    read="trino",
                )
                qualified = qualify(query, dialect="trino")
                result = optimizer.pushdown_projections.pushdown_projections(qualified)
                self.assertEqual(result.ctes[0].this.named_selects, ["k", "v"])
                self.assertEqual(result.ctes[1].this.named_selects, ["id"])
                self.assertEqual(result.selects[0].this.table, "m")

    def test_order_and_aliases_on_a_retained_star(self):
        match = (
            "t MATCH_RECOGNIZE (PARTITION BY k ORDER BY v MEASURES SUM(v) AS n "
            "ALL ROWS PER MATCH PATTERN (p) DEFINE p AS TRUE) AS m(a,b,c,d)"
        )
        query = optimizer.optimize(
            f"SELECT * FROM (SELECT *, -m.b AS h FROM {match} ORDER BY 2 LIMIT 1) AS s(w,x,y,z,h)",
            dialect="duckdb",
        )
        self.assertEqual(query.find(exp.Ordered).this, exp.Literal.number(2))
        self.assertTrue(
            any(
                alias.columns and [c.name for c in alias.columns] == ["w", "x", "y", "z", "h"]
                for alias in query.find_all(exp.TableAlias)
            )
        )

    def test_pattern_partition_labels_survive_scalar_rules(self):
        for key in (
            "k + (1 + 1)",
            "CAST(CAST(k AS BIGINT) AS BIGINT)",
            "(k = 7 AND v = 2) OR k = 8",
        ):
            with self.subTest(key=key):
                query = parse_one(
                    "SELECT * FROM (VALUES (7,2)) AS t(k,v) MATCH_RECOGNIZE "
                    f"(PARTITION BY {key} ORDER BY v MEASURES MATCH_NUMBER() AS n "
                    "PATTERN (p) DEFINE p AS TRUE) AS m",
                    read="duckdb",
                )
                before = query.find(exp.MatchRecognize).args["partition_by"][0]
                after = optimizer.optimize(query, dialect="duckdb").find(exp.MatchRecognize)
                self.assertEqual(after.args["partition_by"][0].sql("duckdb"), before.sql("duckdb"))

    def test_inherited_qualifier_and_generated_name(self):
        prefix = (
            "WITH t(k, v) AS (VALUES (7, 2)), q AS (SELECT t.*, t.k + 1 "
            "FROM t MATCH_RECOGNIZE (PARTITION BY k ORDER BY v MEASURES MATCH_NUMBER() AS n "
            "PATTERN (p) DEFINE p AS TRUE)) "
        )
        result = optimizer.optimize(prefix + "SELECT `(k + 1)` FROM q", dialect="databricks")
        self.assertEqual(result.selects[0].this.name, "(k + 1)")
        self.assertTrue(
            any(isinstance(s, exp.Add) for q in result.find_all(exp.Select) for s in q.selects)
        )

        invalid = (
            "WITH t(k,v) AS (VALUES (1,2)), d(a) AS (VALUES (3)) "
            "SELECT t.k, d.missing FROM t MATCH_RECOGNIZE (PARTITION BY k ORDER BY v "
            "MEASURES MATCH_NUMBER() AS n PATTERN (p) DEFINE p AS TRUE) CROSS JOIN d"
        )
        with self.assertRaises(OptimizeError):
            qualify(parse_one(invalid, read="databricks"), dialect="databricks")

    def test_positional_union_preserves_first_operand_names(self):
        match = (
            "SELECT t.*, t.k + 1 FROM t MATCH_RECOGNIZE (PARTITION BY k ORDER BY v "
            "MEASURES MATCH_NUMBER() AS n PATTERN (p) DEFINE p AS TRUE)"
        )
        named = "SELECT 0 AS k, 0 AS extra"
        for union, names in (
            (f"{match} UNION ALL {named}", ["*"]),
            (f"{named} UNION ALL {match}", ["k", "extra"]),
            (f"({match} UNION ALL {named}) UNION ALL {named}", ["*"]),
        ):
            with self.subTest(union=union):
                sql = f"WITH t(k,v) AS (VALUES (7,2)), q AS ({union}) SELECT * FROM q"
                for rewrite in (qualify, optimizer.optimize):
                    result = rewrite(parse_one(sql, read="databricks"), dialect="databricks")
                    self.assertEqual(result.named_selects, names)

    def test_inherited_star_and_individual_columns(self):
        def query(projections, mode):
            return parse_one(
                f"WITH t(k,v,z) AS (VALUES (7,2,13)), q AS (SELECT {projections} "
                "FROM t MATCH_RECOGNIZE (PARTITION BY k ORDER BY v MEASURES MATCH_NUMBER() AS n "
                f"{mode} PER MATCH PATTERN (p) DEFINE p AS TRUE)) SELECT * FROM q",
                read="databricks",
            )

        for mode, keys in (("ONE ROW", ["k"]), ("ALL ROWS", ["k", "v"])):
            with self.subTest(mode=mode):
                result = qualify(query("t.*, n", mode), dialect="databricks")
                self.assertEqual(result.named_selects, [*keys, "n"])
        self.assertEqual(
            qualify(query("t.z, n", "ALL ROWS"), dialect="databricks").named_selects, ["z", "n"]
        )
        with self.assertRaises(OptimizeError):
            qualify(query("t.z", "ONE ROW"), dialect="databricks")
        with self.assertRaises(OptimizeError):
            qualify(query("t.n", "ALL ROWS"), dialect="databricks")

    def test_unnesting_preserves_struct_star(self):
        result = optimizer.optimize(
            "WITH t(k,v) AS (VALUES (7,2),(8,3)) SELECT STRUCT(*) AS r "
            "FROM t MATCH_RECOGNIZE (PARTITION BY k ORDER BY v MEASURES MATCH_NUMBER() AS n "
            "PATTERN (p) DEFINE p AS TRUE) AS m WHERE m.k IN (SELECT id FROM VALUES (7), (9) AS keep(id))",
            dialect="databricks",
        )
        self.assertIsNotNone(result.find(exp.In))
        self.assertFalse(result.args.get("joins"))

    def test_duckdb_comma_join_preserves_match_input(self):
        result = optimizer.optimize(
            "WITH x(a,b) AS (VALUES (1,2)), y(c) AS (VALUES (3)) "
            "SELECT * FROM y, x MATCH_RECOGNIZE (PARTITION BY a ORDER BY b MEASURES SUM(b) AS n "
            "PATTERN (p) DEFINE p AS TRUE) AS m",
            dialect="duckdb",
        )
        reparsed = parse_one(result.sql("duckdb"), read="duckdb")
        right = reparsed.args["joins"][0].this
        self.assertIsInstance(right, exp.Subquery)
        self.assertIsInstance(right.this, exp.MatchRecognize)

    def test_canonical_names_do_not_shadow_a_match_source(self):
        query = parse_one(
            "WITH _t0 AS (SELECT m.k FROM (VALUES (7,2)) AS t(k,v) "
            "MATCH_RECOGNIZE (PARTITION BY k ORDER BY v MEASURES MATCH_NUMBER() AS n "
            "PATTERN (p) DEFINE p AS TRUE) AS m), other AS (SELECT 3 AS v) "
            "SELECT _t0.k, other.v FROM _t0 CROSS JOIN other",
            read="trino",
        )
        result = canonicalize_internal_names(qualify(query, dialect="trino"))
        self.assertEqual([cte.alias for cte in result.ctes], ["_t0", "_t1"])
        self.assertEqual([s.this.table for s in result.selects], ["_t0", "_t1"])

    def test_trino_match_recognize_values_and_joined_star(self):
        match = "MEASURES MATCH_NUMBER() AS n ALL ROWS PER MATCH PATTERN (p) DEFINE p AS TRUE) AS m"
        values = parse_one(
            "SELECT * FROM (VALUES (7, 1, 13)) AS t(k, v, z) "
            f"MATCH_RECOGNIZE (PARTITION BY k ORDER BY v {match}",
            dialect="trino",
        )
        self.assertEqual(qualify(values, dialect="trino").named_selects, ["k", "v", "n", "z"])

        joined = optimizer.optimize(
            "WITH t(k, v) AS (VALUES (1, 10)) "
            f"SELECT * FROM t MATCH_RECOGNIZE (PARTITION BY k ORDER BY k {match} "
            "CROSS JOIN (SELECT 42 AS answer) d",
            dialect="trino",
        )
        self.assertTrue(joined.is_star)
        self.assertEqual([join.alias_or_name for join in joined.args.get("joins", [])], ["d"])

    def test_match_recognize_using_chains(self):
        prefix = (
            "WITH t(k,v) AS (VALUES (7,2)), d(n,answer) AS (VALUES (1,42),(2,43)), "
            "e(n,other) AS (VALUES (2,72),(3,73)), f(answer,flag) AS (VALUES (42,91)) "
        )
        match = (
            "t MATCH_RECOGNIZE (PARTITION BY k ORDER BY k MEASURES MATCH_NUMBER() AS n "
            "ALL ROWS PER MATCH PATTERN (p) DEFINE p AS TRUE) AS m"
        )
        for projection, joins, keys in (
            ("*, n AS merged", "FULL JOIN d USING(n) FULL JOIN e USING(n)", ["n", "n"]),
            ("*", "LEFT JOIN d USING(n) JOIN f USING(answer)", ["n", "answer"]),
            ("m.*, n AS merged", "LEFT JOIN d USING(n)", ["n"]),
            ("n, f.flag", "JOIN (d JOIN f USING(answer)) USING(n)", ["n", "answer"]),
            ("*", "JOIN f ON n = f.answer - 41 JOIN d USING(n)", ["n"]),
        ):
            for rewrite in (qualify, optimizer.optimize):
                with self.subTest(projection=projection, joins=joins, rewrite=rewrite.__name__):
                    query = parse_one(
                        f"{prefix}SELECT {projection} FROM {match} {joins}", read="trino"
                    )
                    result = rewrite(query, dialect="trino")
                    self.assertEqual(
                        [
                            k.name
                            for j in build_scope(result).joins
                            for k in j.args.get("using") or []
                        ],
                        keys,
                    )
                    self.assertEqual(result.is_star, "*" in projection)
                    if projection == "n, f.flag":
                        sources = {c.alias: c.this.named_selects for c in result.ctes}
                        self.assertEqual(sources["d"], ["n", "answer"])
                        self.assertEqual(sources["f"], ["answer", "flag"])

        known = match.replace("ORDER BY k", "ORDER BY v")
        query = parse_one(
            f"{prefix}SELECT * FROM {known} JOIN d USING(n) JOIN f USING(answer)", read="trino"
        )
        self.assertEqual(
            qualify(query, dialect="trino").named_selects, ["answer", "n", "k", "v", "flag"]
        )

        ambiguous = f"{prefix}SELECT *, n FROM {match} JOIN d USING(n) CROSS JOIN e"
        with self.assertRaisesRegex(OptimizeError, "Ambiguous column 'n'"):
            qualify(parse_one(ambiguous, read="trino"), dialect="trino")

        other = known.replace("AS m", "AS m2")
        two_matches = optimizer.optimize(
            f"{prefix}SELECT * FROM {match} JOIN ({other}) USING(n) CROSS JOIN f",
            dialect="trino",
        )
        outer = build_scope(two_matches)
        self.assertEqual(list(outer.sources["m"].selected_sources), ["t"])
        self.assertEqual(list(outer.sources["m2"].selected_sources), ["t"])
        self.assertEqual([k.name for k in outer.joins[0].args["using"]], ["n"])

        joined = optimizer.optimize(
            f"{prefix}SELECT m.v FROM {match} CROSS JOIN (SELECT 42 AS answer) c "
            "CROSS JOIN (SELECT 9 AS unused) spare JOIN (f JOIN d USING(answer)) USING(answer)",
            dialect="trino",
        )
        self.assertIn("c", build_scope(joined).selected_sources)
        self.assertNotIn("spare", build_scope(joined).selected_sources)

    def test_match_recognize_natural_join(self):
        query = (
            "WITH t(k,v) AS (VALUES (7,2)), d(n,answer) AS (VALUES (1,42)) "
            "SELECT *, n AS merged FROM t MATCH_RECOGNIZE (PARTITION BY k + 1 ORDER BY k "
            "MEASURES MATCH_NUMBER() AS n ALL ROWS PER MATCH PATTERN(p) DEFINE p AS TRUE) m "
            "NATURAL JOIN d WHERE m.v < d.answer"
        )
        for rewrite in (qualify, optimizer.optimize):
            result = rewrite(parse_one(query, read="duckdb"), dialect="duckdb")
            join = result.args["joins"][0]
            self.assertEqual(join.method, "NATURAL")
            self.assertIsNone(join.args.get("on"))
            self.assertEqual(result.named_selects, ["*", "merged"])

    def test_match_recognize_join_filters(self):
        prefix = (
            "WITH t(k,v) AS (VALUES (7,2)), d(n,answer) AS (VALUES (1,42)), "
            "f(flag) AS (VALUES (9)) SELECT * FROM f CROSS JOIN t MATCH_RECOGNIZE "
            "(PARTITION BY k ORDER BY k MEASURES MATCH_NUMBER() AS n ALL ROWS PER MATCH "
            "PATTERN(p) DEFINE p AS TRUE) m JOIN d USING(n) WHERE "
        )
        for predicate in ("m.v < d.answer", "f.flag > n", "f.flag > n OR d.answer = 42"):
            with self.subTest(predicate=predicate):
                result = optimizer.optimize(prefix + predicate, dialect="trino")
                join = result.args["joins"][-1]
                self.assertEqual([key.name for key in join.args["using"]], ["n"])
                self.assertIsNone(join.args.get("on"))
                self.assertIsNotNone(result.args.get("where"))

    def test_match_recognize_guards_are_local(self):
        query = parse_one(
            "WITH m AS (SELECT * FROM (VALUES (7,2)) t(k,v) MATCH_RECOGNIZE "
            "(PARTITION BY k ORDER BY k MEASURES MATCH_NUMBER() AS n ALL ROWS PER MATCH "
            "PATTERN(p) DEFINE p AS TRUE) r CROSS JOIN (SELECT 42 AS answer) d), "
            "q AS (SELECT t.* FROM (VALUES (1)) t(k) CROSS JOIN (SELECT 9 AS unused) d) "
            "SELECT * FROM m CROSS JOIN q",
            read="trino",
        )
        result = optimizer.eliminate_joins.eliminate_joins(query)
        self.assertEqual(len(result.ctes[0].this.args["joins"]), 1)
        self.assertFalse(result.ctes[1].this.args.get("joins"))

    def test_match_recognize_joined_input_aliases(self):
        query = (
            "WITH d(n,answer) AS (VALUES (1,42)), f(answer,flag) AS (VALUES (42,91)) "
            "SELECT * FROM (d JOIN f USING(answer)) MATCH_RECOGNIZE "
            "(PARTITION BY flag ORDER BY answer MEASURES MATCH_NUMBER() AS num "
            "ALL ROWS PER MATCH PATTERN(p) DEFINE p AS TRUE) m(a,b,c)"
        )
        for rewrite in (qualify, optimizer.optimize):
            result = rewrite(parse_one(query, read="duckdb"), dialect="duckdb")
            self.assertTrue(result.is_star)
            self.assertEqual(result.find(exp.MatchRecognize).alias_column_names, ["a", "b", "c"])


class TestOptimizer(unittest.TestCase):
    maxDiff = None

    @classmethod
    def setUpClass(cls):
        cls.pool = ProcessPoolExecutor(mp_context=get_context("spawn"))
        cls.addClassCleanup(cls.pool.shutdown)
        sqlglot.schema = MappingSchema()
        cls.conn = duckdb.connect()
        cls.conn.execute(
            """
        CREATE TABLE x (a INT, b INT);
        CREATE TABLE y (b INT, c INT);
        CREATE TABLE z (b INT, c INT);
        CREATE TABLE w (d TEXT, e TEXT);

        INSERT INTO x VALUES (1, 1);
        INSERT INTO x VALUES (2, 2);
        INSERT INTO x VALUES (2, 2);
        INSERT INTO x VALUES (3, 3);
        INSERT INTO x VALUES (null, null);

        INSERT INTO y VALUES (2, 2);
        INSERT INTO y VALUES (2, 2);
        INSERT INTO y VALUES (3, 3);
        INSERT INTO y VALUES (4, 4);
        INSERT INTO y VALUES (null, null);

        INSERT INTO y VALUES (3, 3);
        INSERT INTO y VALUES (3, 3);
        INSERT INTO y VALUES (4, 4);
        INSERT INTO y VALUES (5, 5);
        INSERT INTO y VALUES (null, null);

        INSERT INTO w VALUES ('a', 'b');

        CREATE TABLE unpivotable (id INT, jan INT, feb INT, north INT, south INT);
        INSERT INTO unpivotable VALUES (1, 100, 200, 7, 8);
        INSERT INTO unpivotable VALUES (2, 300, 400, 9, 10);

        CREATE TABLE pivotable (id INT, cat TEXT, val INT, kind TEXT, amt INT);
        INSERT INTO pivotable VALUES (1, 'a', 10, 'x', 5);
        INSERT INTO pivotable VALUES (1, 'b', 20, 'x', 5);

        CREATE TABLE comparisons AS
        SELECT * FROM (VALUES (1), (2), (NULL)) AS x(a)
        CROSS JOIN (VALUES (1), (2), (NULL)) AS y(b)
        CROSS JOIN (VALUES (TRUE), (FALSE), (NULL)) AS z(c);
        """
        )

    def setUp(self):
        self.schema = {
            "x": {
                "a": "INT",
                "b": "INT",
            },
            # non-nullable columns, for rewrites that are only valid when a value can't be NULL
            "nn": {
                "a": exp.DataType.build("INT", nullable=False),
                "b": exp.DataType.build("INT", nullable=False),
            },
            "y": {
                "b": "INT",
                "c": "INT",
            },
            "z": {
                "b": "INT",
                "c": "INT",
            },
            "w": {
                "d": "TEXT",
                "e": "TEXT",
            },
            "temporal": {
                "d": "DATE",
                "t": "DATETIME",
            },
            "structs": {
                "one": "STRUCT<a_1 INT, b_1 VARCHAR>",
                "nested_0": "STRUCT<a_1 INT, nested_1 STRUCT<a_2 INT, nested_2 STRUCT<a_3 INT>>>",
                "quoted": 'STRUCT<"foo bar" INT>',
            },
            "t_bool": {
                "a": "BOOLEAN",
                "b": "BOOLEAN",
            },
            "comparisons": {
                "a": "INT",
                "b": "INT",
                "c": "BOOLEAN",
            },
            "unpivotable": {
                "id": "INT",
                "jan": "INT",
                "feb": "INT",
                "north": "INT",
                "south": "INT",
            },
            "pivotable": {
                "id": "INT",
                "cat": "TEXT",
                "val": "INT",
                "kind": "TEXT",
                "amt": "INT",
            },
        }

    def check_file(
        self,
        file,
        func,
        pretty=False,
        execute=None,
        only=None,
        **kwargs,
    ):
        results = {}

        for i, (meta, sql, expected) in enumerate(
            load_sql_fixture_pairs(f"optimizer/{file}.sql"), start=1
        ):
            title = meta.get("title") or f"{i}, {sql}"
            if only and title != only:
                continue

            dialect = meta.get("dialect")
            leave_tables_isolated = meta.get("leave_tables_isolated")
            validate_qualify_columns = meta.get("validate_qualify_columns")
            canonicalize_table_aliases = meta.get("canonicalize_table_aliases")
            func_kwargs = kwargs.copy()

            if schema := meta.get("schema"):
                func_kwargs["schema"] = json.loads(schema)

            if leave_tables_isolated is not None:
                func_kwargs["leave_tables_isolated"] = string_to_bool(leave_tables_isolated)

            if validate_qualify_columns is not None:
                func_kwargs["validate_qualify_columns"] = string_to_bool(validate_qualify_columns)
            if dialect:
                func_kwargs["dialect"] = dialect
            if canonicalize_table_aliases is not None:
                func_kwargs["canonicalize_table_aliases"] = string_to_bool(
                    canonicalize_table_aliases
                )

            fixture_execute = False if execute is False else meta.get("execute", execute)
            if min_python := meta.get("execute_min_python"):
                fixture_execute = string_to_bool(fixture_execute) and sys.version_info >= tuple(
                    map(int, min_python.split("."))
                )

            future = self.pool.submit(parse_and_optimize, func, sql, dialect, **func_kwargs)
            results[future] = (
                sql,
                title,
                expected,
                dialect,
                fixture_execute,
            )

        wait(results)

        for future in as_completed(results):
            sql, title, expected, dialect, execute = results[future]

            with self.subTest(title):
                optimized = future.result()
                actual = optimized.sql(pretty=pretty, dialect=dialect)
                self.assertEqual(
                    expected,
                    actual,
                )
                if string_to_bool(execute):
                    with self.subTest(f"(execute) {title}"):
                        dfs = []
                        for expression in (parse_one(sql, read=dialect), optimized):
                            if not isinstance(expression, (exp.Query, exp.Values)):
                                expression = exp.select(exp.alias_(expression, "_col_0"))
                            dfs.append(self.conn.execute(expression.sql(dialect="duckdb")).df())
                        assert_frame_equal(*dfs)

    @patch("sqlglot.generator.logger")
    def test_optimize(self, logger):
        self.assertEqual(optimizer.optimize("x = 1 + 1", identify=False).sql(), "x = 2")

        schema = {
            "x": {"a": "INT", "b": "INT"},
            "y": {"b": "INT", "c": "INT"},
            "z": {"a": "INT", "c": "INT"},
            "u": {"f": "INT", "g": "INT", "h": "TEXT"},
        }

        self.check_file(
            "optimizer",
            optimizer.optimize,
            pretty=True,
            execute=True,
            schema=schema,
        )

    def test_optimize_built_is_not(self):
        query = exp.select("x").from_("(VALUES (TRUE), (FALSE), (NULL)) AS t(x)")
        for operand, expected in (
            (exp.null(), [(True,), (False,)]),
            (exp.true(), [(False,), (None,)]),
            (exp.false(), [(True,), (None,)]),
        ):
            with self.subTest(operand=operand):
                filtered = query.where(exp.column("x").is_(exp.not_(operand)))
                optimized = optimizer.optimize(filtered, dialect="duckdb").sql("duckdb")
                self.assertCountEqual(self.conn.execute(optimized).fetchall(), expected)

    def test_optimize_copy(self):
        sql = "SELECT a + 1 + 1 AS b FROM x"
        expression = parse_one(sql)
        optimized = optimizer.optimize(expression, schema=self.schema)

        self.assertIsNot(optimized, expression)
        self.assertEqual(expression.sql(), sql)
        self.assertNotEqual(optimized, expression)

        for copy in (True, False):
            with self.subTest(copy=copy):
                expression = parse_one(sql)
                result = optimizer.optimize(expression, schema=self.schema, copy=copy)
                self.assertEqual(result, optimized)
                if copy:
                    self.assertIsNot(result, expression)
                    self.assertEqual(expression.sql(), sql)
                else:
                    self.assertIs(result, expression)
                    self.assertNotEqual(expression.sql(), sql)

                self.assertEqual(optimizer.optimize(sql, schema=self.schema, copy=copy), optimized)

    def test_optimize_copy_root_replacement(self):
        expression = parse_one("1 + 1")
        optimized = optimizer.optimize(expression, copy=False)
        self.assertIsNot(optimized, expression)
        self.assertEqual(optimized.sql(), "2")

    def test_isolate_table_selects(self):
        self.check_file(
            "isolate_table_selects",
            optimizer.isolate_table_selects.isolate_table_selects,
            schema=self.schema,
        )

    def test_qualify_tables(self):
        tables = set()
        optimizer.qualify.qualify(
            parse_one("with foo AS (select * from bar) select * from foo join baz"),
            qualify_columns=False,
            on_qualify=lambda t: tables.add(t.name),
        )
        self.assertEqual(tables, {"bar", "baz"})

        # Tables referenced by lateral sources (e.g. UNNEST) must only be qualified once
        qualified = []
        optimizer.qualify_tables.qualify_tables(
            parse_one("SELECT a, x FROM t, UNNEST(arr) AS x"),
            db="db",
            catalog="c",
            on_qualify=lambda t: qualified.append(t.sql()),
        )
        self.assertEqual(qualified, ["c.db.t AS t"])

        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one("WITH tesT AS (SELECT * FROM t1) SELECT * FROM test", "bigquery"),
                db="db",
                catalog="catalog",
                dialect="bigquery",
                quote_identifiers=False,
            ).sql("bigquery"),
            "WITH test AS (SELECT * FROM catalog.db.t1 AS t1) SELECT * FROM test AS test",
        )

        self.assertEqual(
            optimizer.qualify_tables.qualify_tables(
                parse_one(
                    "WITH cte AS (SELECT * FROM t) SELECT * FROM cte PIVOT(SUM(c) FOR v IN ('x', 'y'))"
                ),
                db="db",
                catalog="catalog",
            ).sql(),
            "WITH cte AS (SELECT * FROM catalog.db.t AS t) SELECT * FROM cte AS cte PIVOT(SUM(c) FOR v IN ('x', 'y')) AS _0",
        )

        self.assertEqual(
            optimizer.qualify_tables.qualify_tables(
                parse_one(
                    "WITH cte AS (SELECT * FROM t) SELECT * FROM cte PIVOT(SUM(c) FOR v IN ('x', 'y')) AS pivot_alias"
                ),
                db="db",
                catalog="catalog",
            ).sql(),
            "WITH cte AS (SELECT * FROM catalog.db.t AS t) SELECT * FROM cte AS cte PIVOT(SUM(c) FOR v IN ('x', 'y')) AS pivot_alias",
        )

        self.assertEqual(
            optimizer.qualify_tables.qualify_tables(
                parse_one("select a from b"), catalog="catalog"
            ).sql(),
            "SELECT a FROM b AS b",
        )

        self.assertEqual(
            optimizer.qualify_tables.qualify_tables(parse_one("select a from b"), db='"DB"').sql(),
            'SELECT a FROM "DB".b AS b',
        )

        self.check_file(
            "qualify_tables",
            optimizer.qualify_tables.qualify_tables,
            db="db",
            catalog="c",
        )

    def test_qualify_tables_copies_typed_alias_columns(self):
        expression = parse_one('SELECT * FROM JSON_TO_RECORDSET(z) AS y("rank" INT)')

        original = expression.find(exp.Table).args["alias"].columns[0]
        self.assertIsInstance(original, exp.ColumnDef)

        optimizer.qualify_tables.qualify_tables(expression, canonicalize_table_aliases=True)

        new = expression.find(exp.Table).args["alias"].columns[0]
        self.assertIsInstance(new, exp.ColumnDef)
        self.assertIsNot(original, new)
        self.assertEqual(original.sql(), new.sql())

    def test_normalize(self):
        self.assertEqual(
            optimizer.normalize.normalize(
                parse_one("x AND (y OR z)"),
                dnf=True,
            ).sql(),
            "(x AND y) OR (x AND z)",
        )

        self.assertEqual(
            optimizer.normalize.normalize(
                parse_one("x AND (y OR z)"),
            ).sql(),
            "x AND (y OR z)",
        )

        # Snowflake's BOOLXOR builds a Xor connector carrying a `round_input` arg, so unpacking
        # via args.values() yields 3 values. The enclosing predicate isn't normalized, which forces
        # _predicate_lengths to recurse into the Xor node.
        self.assertEqual(
            optimizer.normalize.normalize(
                parse_one("(a AND b) OR BOOLXOR(x, y)", read="snowflake"),
            ).sql(dialect="snowflake"),
            "((BOOLXOR(x, y)) OR a) AND ((BOOLXOR(x, y)) OR b)",
        )

        self.check_file("normalize", normalize, schema=self.schema)

    def test_qualify_columns_struct_field_and_source_alias(self):
        schema = {
            "customer": {
                "id": "INT",
                "address": "STRUCT<state TEXT, location STRUCT<state TEXT>>",
            },
            "addresses": {"id": "INT", "state": "TEXT"},
            "other": {"id": "INT"},
        }
        qualified = qualify(
            parse_one(
                "SELECT c.address.state FROM customer AS c "
                "JOIN addresses AS address ON c.id = address.id"
            ),
            schema=schema,
            identify=False,
        )
        struct_field = exp.Dot.build([exp.column("address", table="c"), exp.to_identifier("state")])
        self.assertEqual(qualified.find(exp.Dot), struct_field)

        nested = qualify(
            parse_one(
                "SELECT c.address.location.state FROM customer AS c "
                "CROSS JOIN addresses AS location"
            ),
            schema=schema,
            identify=False,
        )
        self.assertEqual(
            nested.find(exp.Dot),
            exp.Dot.build(
                [
                    exp.column("address", table="c"),
                    exp.to_identifier("location"),
                    exp.to_identifier("state"),
                ]
            ),
        )

        correlated = qualify(
            parse_one(
                "SELECT (SELECT c.address.state FROM addresses AS address "
                "WHERE address.id = c.id) FROM customer AS c"
            ),
            schema=schema,
            identify=False,
        )
        self.assertEqual(correlated.find(exp.Dot), struct_field)

        physical = qualify(
            parse_one(
                "SELECT db.address.state FROM db.address AS address "
                "JOIN db.other AS db ON address.id = db.id"
            ),
            schema={
                "db": {
                    "address": {"id": "INT", "state": "TEXT"},
                    "other": {"id": "INT"},
                }
            },
            identify=False,
        )
        self.assertEqual(physical.find(exp.Column), exp.column("state", table="address"))

    def test_qualify_semi_anti_join_alias_shadowing_column(self):
        for column_type, values in (
            ("STRUCT(k INT)", "(1, 10, {'k': 10}), (2, 20, {'k': 99}), (3, 30, {'k': 30})"),
            ("VARCHAR", "(1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c')"),
        ):
            schema = {
                "t1": {"id": "INT", "k": "INT", "s": column_type},
                "t2": {"k": "INT", "payload": "STRUCT(k INT, nested STRUCT(k INT))"},
            }
            with duckdb.connect() as connection:
                connection.execute(f"CREATE TABLE t1 (id INT, k INT, s {column_type})")
                connection.execute(f"INSERT INTO t1 VALUES {values}")
                connection.execute(
                    "CREATE TABLE t2 (k INT, payload STRUCT(k INT, nested STRUCT(k INT)))"
                )
                connection.execute("INSERT INTO t2 VALUES (20, {'k': 20, 'nested': {'k': 20}})")

                for kind, expected in (("SEMI", [(2,)]), ("ANTI", [(1,), (3,)])):
                    for prefix, source in (
                        ("", "t2 AS s"),
                        ("", "(SELECT DISTINCT * FROM t2) AS s"),
                        ("WITH s AS (SELECT * FROM t2) ", "s"),
                    ):
                        for column in ("s.k", "s.payload.k", "s.payload.nested.k"):
                            sql = (
                                f"{prefix}SELECT t1.id FROM t1 {kind} JOIN {source} "
                                f"ON t1.k = {column}"
                            )
                            with self.subTest(column_type=column_type, sql=sql):
                                self.assertCountEqual(connection.execute(sql).fetchall(), expected)
                                for transform in (qualify, optimizer.optimize):
                                    with self.subTest(transform=transform.__name__):
                                        transformed = transform(
                                            parse_one(sql, read="duckdb"),
                                            schema=schema,
                                            dialect="duckdb",
                                        )
                                        self.assertCountEqual(
                                            connection.execute(
                                                transformed.sql("duckdb")
                                            ).fetchall(),
                                            expected,
                                        )

    def test_qualify_semi_anti_join_column_aliases(self):
        schema = {
            "t1": {"id": "INT", "k": "INT", "s": "STRUCT(v INT)"},
            "t2": {"k": "INT"},
        }
        with duckdb.connect() as connection:
            connection.execute("CREATE TABLE t1 (id INT, k INT, s STRUCT(v INT))")
            connection.execute(
                "INSERT INTO t1 VALUES (1, 10, {'v': 10}), (2, 20, {'v': 99}), (3, 30, {'v': 30})"
            )
            connection.execute("CREATE TABLE t2 (k INT)")
            connection.execute("INSERT INTO t2 VALUES (20)")

            for kind, expected in (("SEMI", [(2,)]), ("ANTI", [(1,), (3,)])):
                for prefix, source in (
                    ("", "t2 AS s(v)"),
                    ("WITH cte AS (SELECT * FROM t2) ", "cte AS s(v)"),
                ):
                    sql = f"{prefix}SELECT t1.id FROM t1 {kind} JOIN {source} ON t1.k = s.v"
                    with self.subTest(sql=sql):
                        self.assertCountEqual(connection.execute(sql).fetchall(), expected)
                        for transform in (qualify, optimizer.optimize):
                            with self.subTest(transform=transform.__name__):
                                transformed = transform(
                                    parse_one(sql, read="duckdb"), schema=schema, dialect="duckdb"
                                )
                                self.assertCountEqual(
                                    connection.execute(transformed.sql("duckdb")).fetchall(),
                                    expected,
                                )

    def test_qualify_correlated_shadowed_struct_path(self):
        schema = {
            "customer": {"address": "STRUCT<state TEXT>"},
            "other": {"id": "INT"},
            "addresses": {"id": "INT", "state": "TEXT"},
        }
        query = (
            "SELECT (SELECT c.address.state FROM other AS c "
            "JOIN addresses AS address ON c.id = address.id) AS state "
            "FROM customer AS c"
        )
        qualified = qualify(parse_one(query), schema=schema, identify=False)

        with duckdb.connect() as connection:
            connection.execute("CREATE TABLE customer (address STRUCT(state TEXT))")
            connection.execute("CREATE TABLE other (id INT)")
            connection.execute("CREATE TABLE addresses (id INT, state TEXT)")
            connection.execute("INSERT INTO customer VALUES ({'state': 'CA'})")
            connection.execute("INSERT INTO other VALUES (1)")
            connection.execute("INSERT INTO addresses VALUES (1, 'NY')")
            self.assertEqual(
                connection.execute(qualified.sql(dialect="duckdb")).fetchall(),
                connection.execute(query).fetchall(),
            )

    @patch("sqlglot.generator.logger")
    def test_qualify_columns(self, logger):
        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    """
                    SELECT Teams.Name, count(*)
                    FROM raw.TeamMemberships as TeamMemberships
                    join raw.Teams
                        on Teams.Id = TeamMemberships.TeamId
                    GROUP BY 1
                    """,
                    read="bigquery",
                ),
                schema={
                    "raw": {
                        "TeamMemberships": {
                            "Id": "INTEGER",
                            "UserId": "INTEGER",
                            "TeamId": "INTEGER",
                        },
                        "Teams": {
                            "Id": "INTEGER",
                            "Name": "STRING",
                        },
                    }
                },
                dialect="bigquery",
            ).sql(dialect="bigquery"),
            "SELECT `teams`.`name` AS `name`, count(*) AS `_col_1` FROM `raw`.`TeamMemberships` AS `teammemberships` JOIN `raw`.`Teams` AS `teams` ON `teams`.`id` = `teammemberships`.`teamid` GROUP BY `teams`.`name`",
        )

        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    "SELECT `my_db.my_table`.`my_column` FROM `my_db.my_table`",
                    read="bigquery",
                ),
                dialect="bigquery",
            ).sql(dialect="bigquery"),
            "SELECT `my_table`.`my_column` AS `my_column` FROM `my_db.my_table` AS `my_table`",
        )

        # Alias pushdown reaches VALUES set operation operands, since the parser wraps them in
        # selects; the union's output names come from its left branch, so this is required for
        # the CTE's column list to propagate correctly
        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one("WITH t(a) AS (VALUES (1) UNION ALL SELECT 2) SELECT t.a FROM t")
            ).sql(),
            'WITH "t" AS (SELECT "_values"."_col_0" AS "a" FROM (VALUES (1)) AS "_values"("_col_0") UNION ALL SELECT 2 AS "a") SELECT "t"."a" AS "a" FROM "t" AS "t"',
        )

        # In the recursive branch of a recursive CTE, an unqualified column that matches one of
        # the CTE's columns must not be expanded to the projection alias it shadows, e.g. here
        # `n < 5` refers to t.n, not to `n + 1` (tested in Postgres and DuckDB)
        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    "WITH RECURSIVE t(n) AS (SELECT 1 AS n UNION ALL SELECT n + 1 AS n FROM t WHERE n < 5) SELECT * FROM t"
                )
            ).sql(),
            'WITH RECURSIVE "t"("n") AS (SELECT 1 AS "n" UNION ALL SELECT "t"."n" + 1 AS "n" FROM "t" AS "t" WHERE "t"."n" < 5) SELECT "t"."n" AS "n" FROM "t" AS "t"',
        )

        # Same, but with a parenthesized recursive part: its scope is the inner query, so the
        # union's right arm must be unnested for the check above to kick in
        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    "WITH RECURSIVE t(n) AS (SELECT 1 AS n UNION ALL (SELECT n + 1 AS n FROM t WHERE n < 5)) SELECT * FROM t"
                )
            ).sql(),
            'WITH RECURSIVE "t"("n") AS (SELECT 1 AS "n" UNION ALL (SELECT "t"."n" + 1 AS "n" FROM "t" AS "t" WHERE "t"."n" < 5)) SELECT "t"."n" AS "n" FROM "t" AS "t"',
        )

        # Programmatic set operations with VALUES operands must not crash the Query-typed
        # left/right accessors in compiled builds
        with self.assertRaises(OptimizeError):
            optimizer.qualify.qualify(
                exp.select("*").from_(
                    exp.Union(
                        this=exp.select("a").from_("x"),
                        expression=parse_one("VALUES (2)"),
                        distinct=False,
                        side="LEFT",
                    ).subquery("s")
                )
            )

        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    "SELECT pos, val FROM t CROSS JOIN LATERAL (SELECT pos - 1 AS pos, val FROM UNNEST(t.arr) WITH ORDINALITY AS _t0(val, pos))",
                    read="duckdb",
                ),
                schema={"t": {"arr": "ARRAY<VARCHAR>"}},
                dialect="duckdb",
            ).sql(dialect="duckdb"),
            'SELECT "_0"."pos" AS "pos", "_0"."val" AS "val" FROM "t" AS "t" CROSS JOIN LATERAL (SELECT "_t0"."pos" - 1 AS "pos", "_t0"."val" AS "val" FROM UNNEST("t"."arr") WITH ORDINALITY AS "_t0"("val", pos)) AS "_0"',
        )

        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    "SELECT * FROM t CROSS JOIN LATERAL (SELECT 1 AS x, 2 AS y) AS foo",
                    read="duckdb",
                ),
                schema={"t": {"k": "INT"}},
                dialect="duckdb",
            ).sql(dialect="duckdb"),
            'SELECT "t"."k" AS "k", "foo"."x" AS "x", "foo"."y" AS "y" FROM "t" AS "t" CROSS JOIN LATERAL (SELECT 1 AS "x", 2 AS "y") AS "foo"',
        )

        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    "SELECT c, d FROM t CROSS JOIN LATERAL (SELECT 1 AS a, 2 AS b) AS x(c, d)",
                    read="duckdb",
                ),
                schema={"t": {"k": "INT"}},
                dialect="duckdb",
            ).sql(dialect="duckdb"),
            'SELECT "x"."c" AS "c", "x"."d" AS "d" FROM "t" AS "t" CROSS JOIN LATERAL (SELECT 1 AS "a", 2 AS "b") AS "x"("c", "d")',
        )

        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    "SELECT * FROM t CROSS JOIN LATERAL (SELECT 1 AS a, 2 AS b) AS x(c)",
                    read="duckdb",
                ),
                schema={"t": {"k": "INT"}},
                dialect="duckdb",
            ).sql(dialect="duckdb"),
            'SELECT "t"."k" AS "k", "x"."c" AS "c", "x"."b" AS "b" FROM "t" AS "t" CROSS JOIN LATERAL (SELECT 1 AS "a", 2 AS "b") AS "x"("c")',
        )

        self.assertEqual(
            optimizer.qualify_columns.qualify_columns(
                parse_one(
                    "WITH RECURSIVE t AS (SELECT 1 AS x UNION ALL SELECT x + 1 FROM t AS child WHERE x < 10) SELECT * FROM t"
                ),
                schema={},
            ).sql(),
            "WITH RECURSIVE t AS (SELECT 1 AS x UNION ALL SELECT child.x + 1 AS _col_0 FROM t AS child WHERE child.x < 10) SELECT t.x AS x FROM t",
        )

        self.assertEqual(
            optimizer.qualify_columns.qualify_columns(
                parse_one("WITH x AS (SELECT a FROM db.y) SELECT * FROM db.x"),
                schema={"db": {"x": {"z": "int"}, "y": {"a": "int"}}},
                expand_stars=False,
            ).sql(),
            "WITH x AS (SELECT y.a AS a FROM db.y) SELECT * FROM db.x",
        )

        self.assertEqual(
            optimizer.qualify_columns.qualify_columns(
                parse_one("WITH x AS (SELECT a FROM db.y) SELECT z FROM db.x"),
                schema={"db": {"x": {"z": "int"}, "y": {"a": "int"}}},
            ).sql(),
            "WITH x AS (SELECT y.a AS a FROM db.y) SELECT x.z AS z FROM db.x",
        )

        self.assertEqual(
            optimizer.qualify_columns.qualify_columns(
                parse_one("select y from x"),
                schema={},
            ).sql(),
            "SELECT y AS y FROM x",
        )

        # Aliases derived from quoted projections keep their exact spelling, even for
        # dialects that fold quoted identifiers (e.g. Trino), so that running this rule
        # without `normalize_identifiers` doesn't desync the alias from its source
        self.assertEqual(
            optimizer.qualify_columns.qualify_columns(
                parse_one('SELECT "C1" FROM t', read="trino"),
                schema={},
                dialect="trino",
            ).sql(dialect="trino"),
            'SELECT "C1" AS "C1" FROM t',
        )

        self.assertEqual(
            optimizer.qualify_columns.qualify_columns(
                parse_one('SELECT ("C1") FROM t', read="trino"),
                schema={},
                dialect="trino",
            ).sql(dialect="trino"),
            'SELECT ("C1") AS "C1" FROM t',
        )

        self.assertEqual(
            optimizer.qualify_columns.qualify_columns(
                parse_one('SELECT t.s."Ff" FROM t', read="duckdb"),
                schema={"t": {"s": 'STRUCT("Ff" INT)'}},
                dialect="duckdb",
            ).sql(dialect="duckdb"),
            'SELECT t.s."Ff" AS "Ff" FROM t',
        )

        # Same for unquoted identifiers: folding only the derived alias would leave the
        # outer scope unable to resolve (and qualify) references to the inner output
        self.assertEqual(
            optimizer.qualify_columns.qualify_columns(
                parse_one("SELECT Cc FROM (SELECT Cc FROM t) AS s", read="snowflake"),
                schema={},
                dialect="snowflake",
            ).sql(dialect="snowflake"),
            "SELECT s.Cc AS Cc FROM (SELECT Cc AS Cc FROM t) AS s",
        )

        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    "WITH X AS (SELECT Y.A FROM DB.y CROSS JOIN a.b.INFORMATION_SCHEMA.COLUMNS) SELECT `A` FROM X",
                    read="bigquery",
                ),
                dialect="bigquery",
            ).sql(),
            'WITH "x" AS (SELECT "y"."a" AS "a" FROM "DB"."y" AS "y" CROSS JOIN "a"."b"."INFORMATION_SCHEMA.COLUMNS" AS "columns") SELECT "x"."a" AS "a" FROM "x" AS "x"',
        )

        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    "CREATE FUNCTION udfs.`myTest`(`x` FLOAT64) AS (1)",
                    read="bigquery",
                ),
                dialect="bigquery",
            ).sql(dialect="bigquery"),
            "CREATE FUNCTION `udfs`.`myTest`(`x` FLOAT64) AS (1)",
        )

        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one("SELECT `bar_bazfoo_$id` FROM test", read="spark"),
                schema={"test": {"bar_bazFoo_$id": "BIGINT"}},
                dialect="spark",
            ).sql(dialect="spark"),
            "SELECT `test`.`bar_bazfoo_$id` AS `bar_bazfoo_$id` FROM `test` AS `test`",
        )

        qualified = optimizer.qualify.qualify(
            parse_one("WITH t AS (SELECT 1 AS c) (SELECT c FROM t)")
        )
        self.assertIs(qualified.selects[0].parent, qualified)
        self.assertEqual(
            qualified.sql(),
            'WITH "t" AS (SELECT 1 AS "c") SELECT "t"."c" AS "c" FROM "t" AS "t"',
        )

        # can't coalesce USING columns because they don't exist in every already-joined table
        self.assertEqual(
            optimizer.qualify_columns.qualify_columns(
                parse_one(
                    "SELECT id, dt, v FROM (SELECT t1.id, t1.dt, sum(coalesce(t2.v, 0)) AS v FROM t1 AS t1 LEFT JOIN lkp AS lkp USING (id) LEFT JOIN t2 AS t2 USING (other_id, dt, common) WHERE t1.id > 10 GROUP BY 1, 2) AS `_0`",
                    dialect="bigquery",
                ),
                schema=MappingSchema(
                    schema={
                        "t1": {"id": "int64", "dt": "date", "common": "int64"},
                        "lkp": {"id": "int64", "other_id": "int64", "common": "int64"},
                        "t2": {"other_id": "int64", "dt": "date", "v": "int64", "common": "int64"},
                    },
                    dialect="bigquery",
                ),
            ).sql(dialect="bigquery"),
            "SELECT `_0`.id AS id, `_0`.dt AS dt, `_0`.v AS v FROM (SELECT t1.id AS id, t1.dt AS dt, sum(coalesce(t2.v, 0)) AS v FROM t1 AS t1 LEFT JOIN lkp AS lkp ON t1.id = lkp.id LEFT JOIN t2 AS t2 ON lkp.other_id = t2.other_id AND t1.dt = t2.dt AND COALESCE(t1.common, lkp.common) = t2.common WHERE t1.id > 10 GROUP BY t1.id, t1.dt) AS `_0`",
        )

        # Detection of correlation where columns are referenced in derived tables nested within subqueries
        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    "SELECT a.g FROM a WHERE a.e < (SELECT MAX(u) FROM (SELECT SUM(c.b) AS u FROM c WHERE  c.d = f GROUP BY c.e) w)"
                ),
                schema={
                    "a": {"g": "INT", "e": "INT", "f": "INT"},
                    "c": {"d": "INT", "e": "INT", "b": "INT"},
                },
                quote_identifiers=False,
            ).sql(),
            "SELECT a.g AS g FROM a AS a WHERE a.e < (SELECT MAX(w.u) AS _col_0 FROM (SELECT SUM(c.b) AS u FROM c AS c WHERE c.d = a.f GROUP BY c.e) AS w)",
        )

        # Detection of correlation where columns are referenced in derived tables nested within lateral joins
        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    "SELECT u.user_id, l.log_date FROM users AS u CROSS JOIN LATERAL (SELECT l1.log_date FROM (SELECT l.log_date FROM logs AS l WHERE l.user_id = u.user_id AND l.log_date <= 100 ORDER BY l.log_date LIMIT 1) AS l1) AS l",
                    dialect="postgres",
                ),
                schema={
                    "users": {"user_id": "text", "log_date": "date"},
                    "logs": {"user_id": "text", "log_date": "date"},
                },
                quote_identifiers=False,
            ).sql("postgres"),
            "SELECT u.user_id AS user_id, l.log_date AS log_date FROM users AS u CROSS JOIN LATERAL (SELECT l1.log_date AS log_date FROM (SELECT l.log_date AS log_date FROM logs AS l WHERE l.user_id = u.user_id AND l.log_date <= 100 ORDER BY l.log_date LIMIT 1) AS l1) AS l",
        )

        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    "SELECT A.b_id FROM A JOIN B ON A.b_id=B.b_id JOIN C USING(c_id)",
                    dialect="postgres",
                ),
                schema={
                    "A": {"b_id": "int"},
                    "B": {"b_id": "int", "c_id": "int"},
                    "C": {"c_id": "int"},
                },
                quote_identifiers=False,
            ).sql("postgres"),
            "SELECT a.b_id AS b_id FROM a AS a JOIN b AS b ON a.b_id = b.b_id JOIN c AS c ON b.c_id = c.c_id",
        )
        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    "SELECT A.b_id FROM A JOIN B ON A.b_id=B.b_id JOIN C ON B.b_id = C.b_id JOIN D USING(d_id)",
                    dialect="postgres",
                ),
                schema={
                    "A": {"b_id": "int"},
                    "B": {"b_id": "int", "d_id": "int"},
                    "C": {"b_id": "int"},
                    "D": {"d_id": "int"},
                },
                quote_identifiers=False,
            ).sql("postgres"),
            "SELECT a.b_id AS b_id FROM a AS a JOIN b AS b ON a.b_id = b.b_id JOIN c AS c ON b.b_id = c.b_id JOIN d AS d ON b.d_id = d.d_id",
        )

        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    """
                    SELECT
                      (SELECT SUM(c.amount)
                       FROM UNNEST(credits) AS c
                       WHERE type != 'promotion') as total
                    FROM billing
                    """,
                    read="bigquery",
                ),
                schema={"billing": {"credits": "ARRAY<STRUCT<amount FLOAT64, type STRING>>"}},
                dialect="bigquery",
            ).sql(dialect="bigquery"),
            "SELECT (SELECT SUM(`c`.`amount`) AS `_col_0` FROM UNNEST(`billing`.`credits`) AS `c` WHERE `type` <> 'promotion') AS `total` FROM `billing` AS `billing`",
        )

        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    """
                    WITH cte AS (SELECT * FROM base_table)
                    SELECT
                      (SELECT SUM(item.price)
                       FROM UNNEST(items) AS item
                       WHERE category = 'electronics') as electronics_total
                    FROM cte
                    """,
                    read="bigquery",
                ),
                schema={
                    "base_table": {
                        "id": "INT64",
                        "items": "ARRAY<STRUCT<price FLOAT64, category STRING>>",
                    }
                },
                dialect="bigquery",
            ).sql(dialect="bigquery"),
            "WITH `cte` AS (SELECT `base_table`.`id` AS `id`, `base_table`.`items` AS `items` FROM `base_table` AS `base_table`) SELECT (SELECT SUM(`item`.`price`) AS `_col_0` FROM UNNEST(`cte`.`items`) AS `item` WHERE `category` = 'electronics') AS `electronics_total` FROM `cte` AS `cte`",
        )

        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    'SELECT "MyAlias".* FROM x MATCH_RECOGNIZE (PARTITION BY a ORDER BY b MEASURES SUM(b) AS "MiXeD", COUNT(*) AS "A.B" PATTERN (p+) DEFINE p AS b > 0) AS "MyAlias"',
                    dialect="snowflake",
                ),
                schema=self.schema,
                dialect="snowflake",
                quote_identifiers=False,
            ).sql(dialect="snowflake"),
            'SELECT "MyAlias".A AS A, "MyAlias"."MiXeD" AS "MiXeD", "MyAlias"."A.B" AS "A.B" FROM X AS X MATCH_RECOGNIZE (PARTITION BY a ORDER BY b MEASURES SUM(b) AS "MiXeD", COUNT(*) AS "A.B" PATTERN (p+) DEFINE p AS b > 0) "MyAlias"',
        )

        self.check_file(
            "qualify_columns",
            qualify_columns,
            execute=True,
            schema=self.schema,
        )
        self.check_file("qualify_columns_ddl", qualify_columns, schema=self.schema)

        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    """
                    SELECT
                    (
                        SELECT
                        col_st.value
                        FROM UNNEST(col_st) AS col_st
                    ) AS vcol1
                    FROM t AS b
                    """,
                    read="bigquery",
                ),
                schema={
                    "t": {
                        "col_st": "ARRAY<STRUCT<key STRING, value INT>>",
                    }
                },
                dialect="bigquery",
            ).sql(dialect="bigquery"),
            "SELECT (SELECT `col_st`.`value` AS `value` FROM UNNEST(`b`.`col_st`) AS `col_st`) AS `vcol1` FROM `t` AS `b`",
        )

        # Schema-qualified table joined twice (once unaliased, once aliased) should resolve correctly
        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    "SELECT 1 FROM dbo.a JOIN dbo.b ON dbo.b.id = dbo.a.id JOIN dbo.b AS x ON x.id = dbo.a.id"
                ),
            ).sql(),
            'SELECT 1 AS "1" FROM "dbo"."a" AS "a" JOIN "dbo"."b" AS "b" ON "b"."id" = "a"."id" JOIN "dbo"."b" AS "x" ON "x"."id" = "a"."id"',
        )

        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one("SELECT * FROM t"),
                schema={"t": {"end": "text"}},
                quote_identifiers=False,
            ).sql(),
            "SELECT t.end AS end FROM t AS t",
        )

        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    "WITH produce AS (SELECT 'Kale' AS product, 51 AS q1, 23 AS q2) "
                    "SELECT * FROM produce UNPIVOT(sales FOR quarter IN (q1, q2))",
                    dialect="bigquery",
                ),
                dialect="bigquery",
            ).sql(dialect="bigquery"),
            "WITH `produce` AS (SELECT 'Kale' AS `product`, 51 AS `q1`, 23 AS `q2`) "
            "SELECT `produce`.`product` AS `product`, `produce`.`quarter` AS `quarter`, "
            "`produce`.`sales` AS `sales` FROM `produce` AS `produce` "
            "UNPIVOT(`sales` FOR `quarter` IN (`produce`.`q1`, `produce`.`q2`)) AS `produce`",
        )

        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    "WITH cte AS (SELECT 1 AS a, 2 AS b, 3 AS c) "
                    "SELECT u.val, u.name FROM cte UNPIVOT(val FOR name IN (a, b, c)) AS u"
                ),
            ).sql(),
            'WITH "cte" AS (SELECT 1 AS "a", 2 AS "b", 3 AS "c") '
            'SELECT "u"."val" AS "val", "u"."name" AS "name" FROM "cte" AS "cte" '
            'UNPIVOT("val" FOR "name" IN ("cte"."a", "cte"."b", "cte"."c")) AS "u"',
        )

        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    "WITH produce AS (SELECT 'Kale' AS product, 51 AS q1, 23 AS q2, 45 AS q3, 3 AS q4) "
                    "SELECT * FROM produce UNPIVOT((first_half, second_half) FOR semesters "
                    "IN ((q1, q2) AS 'h1', (q3, q4) AS 'h2'))",
                    dialect="bigquery",
                ),
                dialect="bigquery",
            ).sql(dialect="bigquery"),
            "WITH `produce` AS (SELECT 'Kale' AS `product`, 51 AS `q1`, 23 AS `q2`, 45 AS `q3`, 3 AS `q4`) "
            "SELECT `produce`.`product` AS `product`, `produce`.`semesters` AS `semesters`, "
            "`produce`.`first_half` AS `first_half`, `produce`.`second_half` AS `second_half` "
            "FROM `produce` AS `produce` UNPIVOT((`first_half`, `second_half`) FOR `semesters` "
            "IN ((`produce`.`q1`, `produce`.`q2`) AS 'h1', (`produce`.`q3`, `produce`.`q4`) AS 'h2')) AS `produce`",
        )

    def test_resolver_column_context(self):
        get_table = Resolver.get_table

        def check_context(resolver, column):
            self.assertIsInstance(column, (exp.Column, exp.Identifier))
            self.assertIs(column.root(), expression)
            node = column
            while node.parent:
                self.assertTrue(any(child is node for child in node.parent.iter_expressions()))
                node = node.parent
            return get_table(resolver, column)

        for dialect, sql in (
            ("duckdb", "SELECT payload.field AS payload FROM READ_PARQUET('f') AS r"),
            ("duckdb", "SELECT a FROM x GROUP BY a HAVING SUM(b) > 0"),
            ("duckdb", "SELECT SUM(a) AS a FROM x ORDER BY SUM(a)"),
            (
                "bigquery",
                "WITH t AS (SELECT [STRUCT('a' AS email)] AS items) "
                "SELECT (SELECT email FROM UNNEST(items)) FROM t",
            ),
            (
                "clickhouse",
                "WITH data AS (SELECT 1 AS id, 2 AS my_id, 'a' AS name, 'b' AS full_name) "
                "SELECT id AS my_id, CONCAT(my_id, name) AS full_name FROM data "
                "WHERE my_id = 1 GROUP BY my_id, full_name HAVING my_id = 1",
            ),
        ):
            with self.subTest(dialect=dialect, sql=sql):
                expression = parse_one(sql, dialect=dialect)
                with patch.object(Resolver, "get_table", check_context):
                    qualify(
                        expression,
                        dialect=dialect,
                        schema={"x": {"a": "INT", "b": "INT", "c": "TEXT"}},
                    )

        expression = parse_one(
            "SELECT * FROM (SELECT a, b, c FROM x) PIVOT(SUM(b) FOR c IN ('x', 'y'))"
        )
        with patch.object(Resolver, "get_table", check_context):
            optimizer.qualify_columns.qualify_columns(
                expression, schema={"x": {"a": "INT", "b": "INT", "c": "TEXT"}}
            )

    def test_group_by_all_having_with_unexpanded_star(self):
        for star in ("*", "x.* EXCLUDE (a)"):
            with self.subTest(star=star):
                sql = f"SELECT {star}, SUM(b) AS a FROM x GROUP BY ALL HAVING a = 2"
                qualified = qualify(
                    parse_one(sql, read="duckdb"),
                    dialect="duckdb",
                    schema=self.schema,
                    expand_stars=False,
                    identify=False,
                )
                self.assertEqual(
                    qualified.sql("duckdb"),
                    f"SELECT {star}, SUM(x.b) AS a FROM x AS x GROUP BY ALL HAVING a = 2",
                )

    def test_qualify_unknown_tvf_table_reference(self):
        for sql in (
            "SELECT r FROM range(3) AS r",
            "SELECT range + 1 FROM range(3) AS range",
            "SELECT r FROM (SELECT * FROM READ_PARQUET('f')) AS r",
        ):
            with self.subTest(sql=sql):
                expression = qualify(
                    parse_one(sql, dialect="duckdb"),
                    dialect="duckdb",
                    validate_qualify_columns=False,
                )
                self.assertIsNone(expression.find(exp.TableColumn))

    def test_qualify_parquet_alias_collision(self):
        with tempfile.TemporaryDirectory() as directory, duckdb.connect() as conn:
            for source, schema, expected in (
                ("SELECT * FROM (VALUES (0), (1)) AS t(x)", {"x": "INT"}, [(2,)]),
                (
                    "SELECT * FROM (VALUES (0, 100), (1, -100)) AS t(x, y)",
                    {"x": "INT", "y": "INT"},
                    [(1,)],
                ),
            ):
                with self.subTest(schema=schema):
                    path = f"{directory}/{len(schema)}.parquet"
                    conn.execute(f"COPY ({source}) TO ? (FORMAT PARQUET)", [path])
                    expression = exp.replace_placeholders(
                        parse_one(
                            "SELECT x + 1 AS y FROM READ_PARQUET(:path) AS r WHERE y > 1",
                            dialect="duckdb",
                        ),
                        path=exp.Literal.string(path),
                    )
                    self.assertEqual(conn.execute(expression.sql("duckdb")).fetchall(), expected)
                    with self.assertRaisesRegex(OptimizeError, "due to missing source schemas"):
                        qualify(expression.copy(), dialect="duckdb")

                    conn.execute(
                        "CREATE OR REPLACE TEMP TABLE t AS SELECT * FROM READ_PARQUET(?)", [path]
                    )
                    qualified = qualify(
                        parse_one("SELECT x + 1 AS y FROM t WHERE y > 1", dialect="duckdb"),
                        dialect="duckdb",
                        schema={"t": schema},
                    )
                    self.assertEqual(conn.execute(qualified.sql("duckdb")).fetchall(), expected)

    def test_starrocks_pivot_columns(self):
        for aggregation, expected in (
            ("SUM(price) AS total", ["'prop'", "'rudder'"]),
            ("SUM(price), MAX(price)", ["*"]),
            ("SUM(price) AS total, MAX(price)", ["*"]),
            (
                "SUM(price) AS total, MAX(price) AS maximum",
                ["'prop'_total", "'prop'_maximum", "'rudder'_total", "'rudder'_maximum"],
            ),
        ):
            with self.subTest(aggregation=aggregation):
                expression = parse_one(
                    "SELECT * FROM (SELECT 'prop' AS partname, 10 AS price) AS t "
                    f"PIVOT ({aggregation} FOR partname IN ('prop', 'rudder'))",
                    dialect="starrocks",
                )
                self.assertEqual(qualify(expression, dialect="starrocks").named_selects, expected)

    def test_unknown_pivot_columns(self):
        schema = {"quarterly_sales": {"empid": "INT", "amount": "INT", "quarter": "TEXT"}}
        expression = qualify(
            parse_one(
                "SELECT empid FROM quarterly_sales "
                "PIVOT(SUM(amount), MAX(amount) FOR quarter IN ('Q1', 'Q2'))",
                read="starrocks",
            ),
            dialect="starrocks",
            schema=schema,
        )
        self.assertTrue(
            annotate_types(expression, dialect="starrocks", schema=schema)
            .selects[0]
            .is_type(exp.DType.INT)
        )

        for source in ("a CROSS JOIN b", "(a CROSS JOIN b)"):
            with self.subTest(source=source):
                expression = parse_one(
                    "WITH a AS (SELECT 'prop' AS partname, 10 AS price), "
                    "b AS (SELECT 20 AS quality) "
                    f"SELECT * FROM {source} "
                    "PIVOT (AVG(price), MAX(quality) FOR partname IN ('prop'))",
                    dialect="starrocks",
                )
                self.assertEqual(qualify(expression, dialect="starrocks").named_selects, ["*"])

        expression = parse_one(
            "SELECT * FROM quarterly_sales PIVOT(SUM(amount) AS total FOR quarter IN (ANY))",
            dialect="snowflake",
        )
        passthrough = expression.select("empid", append=False)
        self.assertEqual(
            qualify(
                expression,
                dialect="snowflake",
                schema=schema,
            ).named_selects,
            ["*"],
        )
        self.assertTrue(
            annotate_types(
                qualify(passthrough, dialect="snowflake", schema=schema),
                dialect="snowflake",
                schema=schema,
            )
            .selects[0]
            .is_type(exp.DType.INT)
        )

    def test_multiple_pivots_annotate_types(self):
        # NOTE: the value column takes the type of the first IN-list entry, so the columns
        # folded by a single operator are kept uniformly typed here
        schema = {
            "t": {"id": "int", "jan": "int", "feb": "int", "north": "double", "south": "double"}
        }
        expression = annotate_types(
            optimizer.qualify.qualify(
                parse_one(
                    """
                    SELECT * FROM t
                    UNPIVOT(revenue FOR month IN (jan, feb))
                    UNPIVOT(headcount FOR region IN (north, south))
                    """,
                    dialect="snowflake",
                ),
                schema=schema,
                dialect="snowflake",
            ),
            schema=schema,
            dialect="snowflake",
        )

        # Types flow through every operator, not just the last one: the name columns are
        # text and each value column takes the type of the columns it was folded from
        self.assertEqual(
            [(s.alias_or_name, s.type.sql()) for s in expression.selects],
            [
                ("ID", "INT"),
                ("MONTH", "VARCHAR"),
                ("REVENUE", "INT"),
                ("REGION", "VARCHAR"),
                ("HEADCOUNT", "DOUBLE"),
            ],
        )

        pivot_schema = {
            "t": {"id": "int", "cat": "text", "val": "int", "kind": "text", "amt": "double"}
        }
        expression = annotate_types(
            optimizer.qualify.qualify(
                parse_one(
                    """
                    SELECT * FROM t
                    PIVOT(SUM(val) FOR cat IN ('a' AS a, 'b' AS b))
                    PIVOT(SUM(amt) FOR kind IN ('x' AS x, 'y' AS y))
                    """,
                    dialect="snowflake",
                ),
                schema=pivot_schema,
                dialect="snowflake",
            ),
            schema=pivot_schema,
            dialect="snowflake",
        )

        # Each PIVOT's outputs take the type of its own aggregate
        self.assertEqual(
            [(s.alias_or_name, s.type.sql()) for s in expression.selects],
            [("ID", "INT"), ("A", "BIGINT"), ("B", "BIGINT"), ("X", "DOUBLE"), ("Y", "DOUBLE")],
        )

    def test_unpivot_cte_annotate_types(self):
        # An unaliased operator takes the CTE's name, shadowing it in scope.sources, so
        # the source types must be resolved through the CTE's scope instead
        schema = {"t": {"id": "int", "jan": "int", "feb": "int"}}
        expression = annotate_types(
            optimizer.qualify.qualify(
                parse_one(
                    "WITH c AS (SELECT id, jan, feb FROM t) "
                    "SELECT * FROM c UNPIVOT(v FOR m IN (jan, feb))",
                    dialect="duckdb",
                ),
                schema=schema,
                dialect="duckdb",
            ),
            schema=schema,
            dialect="duckdb",
        )

        self.assertEqual(
            [(s.alias_or_name, s.type.sql()) for s in expression.selects],
            [("id", "INT"), ("m", "VARCHAR"), ("v", "INT")],
        )

    def test_correlated_unnest_projection_types(self):
        for sql, schema, expected in (
            (
                """
                WITH t AS (
                    SELECT [STRUCT('a' AS email, CAST(2 AS FLOAT64) AS magnitude)] AS items
                )
                SELECT
                    (SELECT email FROM UNNEST(items)) AS linked_email,
                    (SELECT MAX(magnitude) FROM UNNEST(items)) AS gallons
                FROM t
                """,
                {},
                ["STRING", "FLOAT64"],
            ),
            (
                """
                WITH t AS (
                    SELECT [STRUCT([STRUCT(CAST(2 AS FLOAT64) AS magnitude)] AS segments)] AS legs
                )
                SELECT (
                    SELECT MAX(segments[SAFE_OFFSET(0)].magnitude) FROM UNNEST(legs)
                ) AS gallons
                FROM t
                """,
                {},
                ["FLOAT64"],
            ),
            (
                """
                WITH t AS (SELECT [STRUCT(1 AS b)] AS a FROM tbl)
                SELECT (SELECT b FROM UNNEST(a)) AS x FROM t
                """,
                {"tbl": {"a": "INT64"}},
                ["INT64"],
            ),
        ):
            with self.subTest(sql=sql):
                expression = annotate_types(
                    optimizer.qualify.qualify(
                        parse_one(sql, dialect="bigquery"), dialect="bigquery", schema=schema
                    ),
                    schema=schema,
                    dialect="bigquery",
                )
                self.assertEqual([s.type.sql("bigquery") for s in expression.selects], expected)

        with self.assertRaisesRegex(OptimizeError, "Column 'missing' could not be resolved"):
            optimizer.qualify.qualify(
                parse_one(
                    "WITH t AS (SELECT [STRUCT('a' AS email)] AS items) "
                    "SELECT (SELECT missing FROM UNNEST(items)) FROM t",
                    dialect="bigquery",
                ),
                dialect="bigquery",
            )

    def test_unnest_type_trace_is_memoized(self):
        """Tracing an UNNEST's element type must not re-walk shared parts of the scope graph.

        qualify resolves an unnested column's type by walking it back to a base table
        (Resolver._get_column_type_from_scope). Each order_attrs_k joins order_attrs_{k-1}
        back to the shared `orders` CTE, which does not hold `attrs`, so the walk cannot
        short-circuit and revisits it through every path. Without memoization the trace is
        called ~93k times at 12 levels; with it, ~90.
        """
        from sqlglot.optimizer import resolver as resolver_module

        n_levels = 12
        ctes = [
            "order_attrs0 AS (SELECT id, [STRUCT('color' AS key, 'red' AS value)] AS attrs FROM orders)"
        ]
        for k in range(1, n_levels):
            prev = f"order_attrs{k - 1}"
            ctes.append(
                f"order_attrs{k} AS (SELECT a.id AS id, "
                f"array_concat(a.attrs, [STRUCT('size' AS key, 'large' AS value)]) AS attrs "
                f"FROM {prev} AS a JOIN orders AS o ON a.id = o.id)"
            )
        ctes.append(
            f"non_null_attrs AS (SELECT ARRAY(SELECT x FROM UNNEST(attrs) AS x "
            f"WHERE NOT x.value IS NULL) AS attrs FROM order_attrs{n_levels - 1})"
        )
        sql = "WITH " + ", ".join(ctes) + " SELECT * FROM non_null_attrs"

        original = resolver_module.Resolver._get_column_type_from_scope
        with patch.object(
            resolver_module.Resolver,
            "_get_column_type_from_scope",
            autospec=True,
            side_effect=original,
        ) as traced:
            optimizer.qualify.qualify(
                parse_one(sql, dialect="bigquery"),
                schema={"orders": {"id": "INT64"}},
                dialect="bigquery",
            )

        self.assertLess(
            traced.call_count,
            1000,
            f"got {traced.call_count} trace calls -- memoization may be broken",
        )

    def test_validate_columns(self):
        with self.assertRaisesRegex(
            OptimizeError, "Column 'foo' could not be resolved. Line: 1, Col: 10"
        ):
            optimizer.qualify.qualify(
                parse_one("select foo from x"),
                schema={"foo": {"y": "int"}},
            )

        # Test ambiguous columns error with PIVOT (which skips "could not be resolved" check)
        with self.assertRaisesRegex(OptimizeError, "Ambiguous column 'a'"):
            expression = parse_one(
                "SELECT * FROM (SELECT a, b, c FROM x) PIVOT (SUM(b) FOR c IN ('x', 'y'))"
            )
            qualified = optimizer.qualify_columns.qualify_columns(
                expression, schema={"x": {"a": "int", "b": "int", "c": "str"}}
            )
            optimizer.qualify_columns.validate_qualify_columns(qualified)

        schema = {"my_table": {"items": "ARRAY<STRUCT<name STRING, age INT>>"}}
        expression = annotate_types(
            optimizer.qualify.qualify(
                parse_one(
                    "SELECT ci.name, ci.age FROM my_table LATERAL VIEW EXPLODE(items) ci AS ci",
                    read="spark",
                ),
                schema=schema,
                dialect="spark",
            ),
            schema=schema,
            dialect="spark",
        )
        self.assertEqual(
            expression.sql(dialect="spark"),
            "SELECT `ci`.`name` AS `name`, `ci`.`age` AS `age` FROM `my_table` AS `my_table` LATERAL VIEW EXPLODE(`my_table`.`items`) ci AS `ci`",
        )
        self.assertEqual(expression.selects[0].type, exp.DataType.build("STRING", dialect="spark"))
        self.assertEqual(expression.selects[1].type, exp.DataType.build("INT", dialect="spark"))

        schema = {"my_table": {"items": "ARRAY<STRUCT<amount FLOAT, type STRING>>"}}
        expression = annotate_types(
            optimizer.qualify.qualify(
                parse_one(
                    "SELECT (SELECT SUM(ci.amount) FROM my_table LATERAL VIEW EXPLODE(items) ci AS ci WHERE ci.type = 'promotion') AS total FROM my_table",
                    read="spark",
                ),
                schema=schema,
                dialect="spark",
            ),
            schema=schema,
            dialect="spark",
        )
        self.assertEqual(
            expression.sql(dialect="spark"),
            "SELECT (SELECT SUM(`ci`.`amount`) AS `_col_0` FROM `my_table` AS `my_table` LATERAL VIEW EXPLODE(`my_table`.`items`) ci AS `ci` WHERE `ci`.`type` = 'promotion') AS `total` FROM `my_table` AS `my_table`",
        )
        self.assertEqual(expression.selects[0].type, exp.DataType.build("DOUBLE", dialect="spark"))

        # An unqualified struct field is disambiguated through the lateral's extended columns
        schema = {"my_table": {"items": "ARRAY<STRUCT<name STRING, age INT>>"}}
        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(
                    "SELECT name FROM my_table LATERAL VIEW EXPLODE(items) ci AS ci",
                    read="spark",
                ),
                schema=schema,
                dialect="spark",
            ).sql(dialect="spark"),
            "SELECT `ci`.`name` AS `name` FROM `my_table` AS `my_table` LATERAL VIEW EXPLODE(`my_table`.`items`) ci AS `ci`",
        )

        # Resolving an unqualified lateral column whose table is missing from the schema must
        # raise instead of recursing infinitely
        with self.assertRaisesRegex(
            OptimizeError, "Cannot resolve 'ITEMS' due to missing source schemas"
        ):
            optimizer.qualify.qualify(
                parse_one(
                    "SELECT f.value AS v FROM my_db.raw.events, LATERAL FLATTEN(items) AS f",
                    read="snowflake",
                ),
                schema={"my_db": {"other": {"some_view": {"v": "VARIANT"}}}},
                dialect="snowflake",
            )

    def test_qualify_columns_struct_star_expansion_types(self):
        # Struct star expansion annotates a scope and then replaces its projections; the
        # stale annotation caches must not prevent the new projections from being typed
        qualified = optimizer.qualify.qualify(
            parse_one(
                "WITH cte AS (SELECT t.s.* FROM t UNION ALL SELECT t.s.* FROM t) SELECT cte.x FROM cte",
                read="bigquery",
            ),
            schema={"t": {"s": "STRUCT<x INT64, y STRING>"}},
            dialect="bigquery",
        )

        union = qualified.find(exp.Union)
        assert union
        self.assertEqual(
            [s.type.sql("bigquery") if s.type else None for s in union.selects],
            ["INT64", "STRING"],
        )
        self.assertEqual(
            [s.type.sql("bigquery") if s.type else None for s in union.expression.selects],
            ["INT64", "STRING"],
        )
        self.assertEqual(qualified.selects[0].type.sql("bigquery"), "INT64")

    def test_qualify_order_by_alias_nodes(self):
        qualified = qualify(
            parse_one(
                "SELECT a + 1 AS v FROM t GROUP BY 1 ORDER BY a + 1, a + 1 DESC",
                dialect="duckdb",
            ),
            schema={"t": {"a": "INT"}},
            dialect="duckdb",
        )
        first, second = qualified.args["order"].expressions
        self.assertEqual(first.this, second.this)
        self.assertIsNot(first.this, second.this)
        self.assertIs(first.this.parent, first)
        self.assertIs(second.this.parent, second)
        first.this.set("this", exp.to_identifier("changed"))
        self.assertEqual(second.this.name, "v")

    def test_qualify_preserves_unsupported_struct_star_operands(self):
        for operand in ("IF(TRUE, s, NULL)", "STRUCT(s AS nested)", "(SELECT s FROM t LIMIT 1)"):
            with self.subTest(operand=operand):
                qualified = qualify(
                    parse_one(f"SELECT {operand}.* FROM t", dialect="bigquery"),
                    schema={"t": {"s": "STRUCT<x INT64>"}},
                    dialect="bigquery",
                )
                self.assertTrue(qualified.selects[0].is_star)
                self.assertEqual(
                    qualified.selects[0].this.sql("bigquery"),
                    qualify(
                        parse_one(f"SELECT {operand} AS value FROM t", dialect="bigquery"),
                        schema={"t": {"s": "STRUCT<x INT64>"}},
                        dialect="bigquery",
                    )
                    .selects[0]
                    .this.sql("bigquery"),
                )

    def test_clickhouse_order_by_positive_ordinal(self):
        def optimized(order_by):
            return optimizer.optimize(
                f"SELECT s.b FROM (SELECT a, b FROM t ORDER BY {order_by} LIMIT 1) AS s",
                schema={"t": {"a": "Int32", "b": "Int32"}},
                dialect="clickhouse",
            )

        expected = optimized("a")
        for ordinal in ("+1", "+(1)", "(+1)"):
            with self.subTest(ordinal=ordinal):
                self.assertEqual(optimized(ordinal), expected)

    def test_qualify_positional_references_types(self):
        schema = MappingSchema({"t": {"s": "STRUCT<x INT64>"}}, dialect="bigquery")

        for modifier in ("ORDER BY 1", "GROUP BY 1", "GROUP BY 1 ORDER BY 1"):
            with self.subTest(modifier=modifier):
                qualified = qualify(
                    parse_one(
                        f"WITH c AS (SELECT s.* FROM t {modifier}) SELECT _PARTITIONTIME FROM t, c",
                        dialect="bigquery",
                    ),
                    schema=schema,
                    dialect="bigquery",
                )

                cte = qualified.find(exp.CTE)
                assert cte is not None
                for key in ("group", "order"):
                    if modifier_node := cte.this.args.get(key):
                        for node in modifier_node.expressions:
                            node = node.this if isinstance(node, exp.Ordered) else node
                            self.assertTrue(node.is_type(exp.DType.BIGINT))

                pseudo = qualified.find(exp.Pseudocolumn)
                assert pseudo is not None
                self.assertTrue(pseudo.is_type(exp.DType.UNKNOWN))

    def test_qualify_struct_star_source_types(self):
        for sql, expected in (
            ("WITH c AS (SELECT s FROM t) SELECT (s).* FROM c", [(1,)]),
            ("SELECT (s).* FROM (SELECT s FROM t) AS c", [(1,)]),
            (
                "WITH c AS (SELECT CAST(NULL AS STRUCT<x INT>) AS s) SELECT (s).* FROM c",
                [(None,)],
            ),
            (
                "WITH c AS (SELECT s FROM t UNION ALL SELECT s FROM t) SELECT (s).* FROM c",
                [(1,), (1,)],
            ),
            ("WITH c AS (SELECT (s).*, s AS whole FROM t) SELECT (whole).* FROM c", [(1,)]),
            (
                "WITH RECURSIVE c AS (SELECT s FROM t UNION ALL SELECT s FROM c WHERE FALSE) SELECT (s).* FROM c",
                [(1,)],
            ),
        ):
            with self.subTest(sql=sql):
                qualified = qualify(
                    parse_one(sql, dialect="risingwave"),
                    schema={"t": {"s": "STRUCT<x INT>"}},
                    dialect="risingwave",
                )
                self.assertEqual(qualified.named_selects, ["x"])
                with duckdb.connect() as connection:
                    connection.execute("CREATE TABLE t AS SELECT STRUCT_PACK(x := 1) AS s")
                    self.assertEqual(
                        connection.execute(qualified.sql("duckdb")).fetchall(),
                        expected,
                    )

        qualified = qualify(
            parse_one(
                "SELECT r.nested.* FROM UNNEST([STRUCT(STRUCT(1 AS x) AS nested)]) AS r",
                dialect="bigquery",
            ),
            dialect="bigquery",
        )
        self.assertEqual(qualified.named_selects, ["x"])
        self.assertTrue(qualified.selects[0].is_type(exp.DType.INT))

    def test_qualify_struct_star_long_cte_chain(self):
        for join in ("", "JOIN", "SEMI JOIN", "CORRELATED"):
            with self.subTest(join=join):
                ctes = ["c0 AS (SELECT s FROM t)"]
                for i in range(1, 250):
                    source = "t AS l" if join == "SEMI JOIN" else f"c{i - 1} AS l"
                    if join == "CORRELATED":
                        projection = "(SELECT l.s) AS s"
                    else:
                        projection = "l.s"
                        if join:
                            source += f" {join} c{i - 1} AS r ON l.s = r.s"
                    ctes.append(f"c{i} AS (SELECT {projection} FROM {source})")
                qualified = qualify(
                    parse_one(
                        f"WITH {', '.join(ctes)} SELECT (s).* FROM c249", dialect="risingwave"
                    ),
                    schema={"t": {"s": "STRUCT<x INT>"}},
                    dialect="risingwave",
                )
                self.assertEqual(qualified.named_selects, ["x"])
                annotate_types(
                    qualified, schema={"t": {"s": "STRUCT<x INT>"}}, dialect="risingwave"
                )
                self.assertTrue(qualified.selects[0].is_type(exp.DType.INT))

    def test_qualify_skips_unneeded_annotation(self):
        schema = MappingSchema({"t": {"s": "STRUCT<x INT>"}}, dialect="risingwave")
        for sql in (
            "SELECT s FROM t",
            "SELECT * FROM t",
            "SELECT t.* FROM t",
            "WITH c AS (SELECT s FROM t) SELECT s FROM c",
        ):
            with self.subTest(sql=sql):
                annotator = TypeAnnotator(schema)
                with patch(
                    "sqlglot.optimizer.qualify_columns.TypeAnnotator", return_value=annotator
                ):
                    qualify(
                        parse_one(sql, dialect="risingwave"), schema=schema, dialect="risingwave"
                    )
                self.assertFalse(annotator._visited)

    def test_qualify_star_replace_types(self):
        schema = {"t": {"s": "STRUCT<x INT64>", "a": "INT64"}, "u": {"c": "FLOAT64"}}
        for sql, expected in (
            ("SELECT s.*, * REPLACE ((SELECT MAX(c) FROM u) AS a) FROM t", "FLOAT64"),
            ("SELECT s.* REPLACE (t AS x) FROM t", "STRUCT<s STRUCT<x INT64>, a INT64>"),
        ):
            with self.subTest(sql=sql):
                qualified = qualify(
                    parse_one(sql, dialect="bigquery"), schema=schema, dialect="bigquery"
                )
                self.assertEqual(qualified.selects[-1].type.sql("bigquery"), expected)

    def test_qualify_struct_star_json_ordering(self):
        schema = {"t": {"s": "STRUCT<x INT64>", "j": "JSON"}}
        for key in ("Foo", "foo"):
            with self.subTest(key=key):
                sql = (
                    "SELECT s.*, ANY_VALUE(JSON_VALUE(j.Foo)) AS v FROM t "
                    f"GROUP BY 1 ORDER BY ANY_VALUE(JSON_VALUE(j.{key}))"
                )
                original = parse_one(sql, dialect="bigquery")
                qualified = qualify(original.copy(), schema=schema, dialect="bigquery")
                with duckdb.connect() as connection:
                    connection.execute(
                        "CREATE TABLE t AS SELECT struct_pack(x := x) AS s, j FROM (VALUES "
                        '(1, JSON \'{"Foo":"z","foo":"a"}\'), '
                        '(2, JSON \'{"Foo":"a","foo":"z"}\')) AS d(x, j)'
                    )
                    expected = [(2, "a"), (1, "z")] if key == "Foo" else [(1, "z"), (2, "a")]
                    self.assertEqual(
                        connection.execute(original.sql("duckdb")).fetchall(), expected
                    )
                    self.assertEqual(
                        connection.execute(qualified.sql("duckdb")).fetchall(), expected
                    )

    def test_qualify_order_by_expression_types(self):
        schema = MappingSchema({"t": {"s": "STRUCT<x INT64>", "a": "INT64"}}, dialect="bigquery")

        for sql, dtype in (
            ("SELECT s.*, a + 1 AS v FROM t GROUP BY 1, 2 ORDER BY a + 1", exp.DType.BIGINT),
            ("SELECT s.*, FOO(a) AS v FROM t GROUP BY 1, 2 ORDER BY FOO(a)", exp.DType.UNKNOWN),
            ("SELECT s.*, FOO(a) AS v FROM t ORDER BY 2", exp.DType.UNKNOWN),
        ):
            with self.subTest(sql=sql):
                qualified = qualify(
                    parse_one(sql, dialect="bigquery"), schema=schema, dialect="bigquery"
                )
                order = qualified.args["order"].expressions[0].this
                self.assertEqual(order.name, "v")
                self.assertTrue(order.is_type(dtype))

    def test_qualify_order_by_source_columns(self):
        schema = {"t": {"id": "INT", "email": "VARCHAR"}}
        sql = "SELECT id AS email FROM t ORDER BY email LIKE 'a%' DESC, id"

        for dialect in ("duckdb", "postgres"):
            with self.subTest(dialect=dialect):
                qualified = qualify(parse_one(sql, dialect=dialect), schema=schema, dialect=dialect)
                self.assertEqual(
                    qualified.sql(dialect),
                    'SELECT "t"."id" AS "email" FROM "t" AS "t" ORDER BY "t"."email" LIKE \'a%\' DESC, "t"."id"',
                )
                scope = build_scope(qualified)
                assert scope is not None
                self.assertEqual(
                    [column.sql() for column in scope.columns],
                    ['"t"."id"', '"t"."email"', '"t"."id"'],
                )
                annotate_types(qualified, schema=schema)
                order = qualified.args["order"].expressions[0].this
                self.assertTrue(order.this.is_type(exp.DType.VARCHAR))
                self.assertEqual(exp.Expr.load(json.loads(json.dumps(qualified.dump()))), qualified)

                with duckdb.connect() as connection:
                    connection.execute("CREATE TABLE t (id INT, email VARCHAR)")
                    connection.execute("INSERT INTO t VALUES (1, 'b@x'), (2, 'a@x'), (3, 'c@x')")
                    self.assertEqual(connection.execute(sql).fetchall(), [(2,), (1,), (3,)])
                    self.assertEqual(
                        connection.execute(qualified.sql("duckdb")).fetchall(), [(2,), (1,), (3,)]
                    )

    def test_qualify_order_by_alias_fallback(self):
        qualified = qualify(parse_one("SELECT 1 AS x ORDER BY x + 1"), dialect="duckdb")
        annotate_types(qualified, dialect="duckdb")
        self.assertTrue(qualified.args["order"].expressions[0].this.is_type(exp.DType.INT))

    def test_qualify_duckdb_collated_alias(self):
        for order, expected in (
            ("email COLLATE NOCASE", [("x",), ("y",)]),
            ("(email) COLLATE NOCASE", [("x",), ("y",)]),
            ("(email COLLATE NOCASE)", [("x",), ("y",)]),
            ("email COLLATE NOCASE COLLATE NOCASE", [("y",), ("x",)]),
            ("(email || '') COLLATE NOCASE", [("y",), ("x",)]),
            ("(email COLLATE NOCASE) || ''", [("y",), ("x",)]),
            ("t.email COLLATE NOCASE", [("y",), ("x",)]),
        ):
            with self.subTest(order=order):
                sql = (
                    "SELECT id AS email FROM (VALUES ('x', 'z'), ('y', 'a')) t(id, email) "
                    f"ORDER BY {order}"
                )
                qualified = qualify(parse_one(sql, dialect="duckdb"), dialect="duckdb")
                with duckdb.connect() as connection:
                    self.assertEqual(connection.execute(sql).fetchall(), expected)
                    self.assertEqual(
                        connection.execute(qualified.sql("duckdb")).fetchall(), expected
                    )

        for distinct, expected in (
            ("email COLLATE NOCASE", [("x",), ("y",)]),
            ("(email || '') COLLATE NOCASE", [("x",)]),
        ):
            with self.subTest(distinct=distinct):
                sql = (
                    f"SELECT DISTINCT ON ({distinct}) id AS email "
                    "FROM (VALUES ('x', 'a'), ('y', 'a')) t(id, email) ORDER BY id"
                )
                qualified = qualify(parse_one(sql, dialect="duckdb"), dialect="duckdb")
                with duckdb.connect() as connection:
                    self.assertEqual(connection.execute(sql).fetchall(), expected)
                    self.assertEqual(
                        connection.execute(qualified.sql("duckdb")).fetchall(), expected
                    )

    def test_qualify_order_by_ambiguous_alias(self):
        for dialect in ("duckdb", "postgres"):
            with self.subTest(dialect=dialect):
                with self.assertRaisesRegex(OptimizeError, "Ambiguous column: email"):
                    qualify(
                        parse_one("SELECT t.id AS email FROM t CROSS JOIN u ORDER BY email || ''"),
                        schema={
                            "t": {"id": "INT", "email": "VARCHAR"},
                            "u": {"email": "VARCHAR"},
                        },
                        dialect=dialect,
                    )

    def test_qualify_order_by_using_column(self):
        sql = (
            "SELECT t.email AS id, 0 AS email FROM (VALUES ('a')) t(email) "
            "FULL JOIN (VALUES ('b')) u(email) USING (email) ORDER BY email || ''"
        )
        for dialect in ("duckdb", "postgres"):
            with self.subTest(dialect=dialect):
                qualified = qualify(parse_one(sql, dialect=dialect), dialect=dialect)
                self.assertIsInstance(
                    qualified.args["order"].expressions[0].this.this, exp.Coalesce
                )
                with duckdb.connect() as connection:
                    self.assertEqual(connection.execute(sql).fetchall(), [("a", 0), (None, 0)])
                    self.assertEqual(
                        connection.execute(qualified.sql("duckdb")).fetchall(),
                        [("a", 0), (None, 0)],
                    )

    def test_qualify_order_by_using_column_collision(self):
        sql = (
            "SELECT t.id AS email FROM (VALUES (1, 'b'), (2, 'a')) t(id, email) "
            "JOIN (VALUES ('a'), ('b')) u(email) USING (email) "
            "CROSS JOIN (VALUES ('z')) v(email) ORDER BY email || '', t.id"
        )
        with self.assertRaisesRegex(OptimizeError, "Ambiguous column: email"):
            qualify(parse_one(sql, dialect="postgres"), dialect="postgres")

        qualified = qualify(parse_one(sql, dialect="duckdb"), dialect="duckdb")
        with duckdb.connect() as connection:
            self.assertEqual(connection.execute(sql).fetchall(), [(2,), (1,)])
            self.assertEqual(connection.execute(qualified.sql("duckdb")).fetchall(), [(2,), (1,)])

    def test_qualify_order_by_alias_in_subquery(self):
        sql = (
            "SELECT id AS email FROM (VALUES (1, 'b'), (2, 'a')) t(id, email) "
            "ORDER BY id - (SELECT id AS email FROM (VALUES (1), (4)) u(id) "
            "ORDER BY email DESC LIMIT 1) * id, id"
        )
        for dialect in ("duckdb", "postgres"):
            with self.subTest(dialect=dialect):
                qualified = qualify(parse_one(sql, dialect=dialect), dialect=dialect)
                subquery = qualified.find(exp.Subquery)
                assert subquery is not None
                self.assertFalse(subquery.this.args["order"].expressions[0].this.table)
                with duckdb.connect() as connection:
                    self.assertEqual(connection.execute(sql).fetchall(), [(2,), (1,)])
                    self.assertEqual(
                        connection.execute(qualified.sql("duckdb")).fetchall(), [(2,), (1,)]
                    )

    def test_qualify_json_path_argument_order(self):
        expression = "ANY_VALUE(JSON_VALUE(j.Foo, '$') || JSON_VALUE(j.foo, '$'))"
        tree = parse_one(
            f"SELECT {expression} AS v FROM t GROUP BY k ORDER BY {expression}",
            dialect="duckdb",
        )
        # Equal ASTs can have different argument insertion orders.
        for node in tree.args["order"].walk():
            node.args = dict(reversed(node.args.items()))
        qualified = qualify(tree, schema={"t": {"k": "INT", "j": "JSON"}}, dialect="duckdb")
        self.assertEqual(qualified.args["order"].sql("duckdb"), 'ORDER BY "v"')

    def test_qualify_order_by_subquery_types(self):
        schema = {"t": {"x": "STRING", "s": "STRUCT<a INT64>"}, "u": {"x": "INT64"}}

        for table_alias in ("t", "u"):
            for projection, ordinal in (("x", ""), ("s.*", "1, ")):
                with self.subTest(table_alias=table_alias, projection=projection):
                    qualified = qualify(
                        parse_one(
                            f"SELECT {table_alias}.{projection} FROM t AS {table_alias} "
                            f"ORDER BY {ordinal}(SELECT MAX(u.x) FROM u)",
                            dialect="bigquery",
                        ),
                        schema=schema,
                        dialect="bigquery",
                    )
                    subquery = qualified.find(exp.Subquery)
                    assert subquery is not None
                    column = subquery.find(exp.Column)
                    assert column is not None
                    self.assertTrue(column.is_type(exp.DType.BIGINT))
                    self.assertTrue(subquery.this.selects[0].is_type(exp.DType.BIGINT))

    def test_qualify_snowflake_positional_column_with_visible_schema(self):
        visible_schema = MappingSchema(
            {"t": {"hidden": "INT", "HAS SPACE": "INT"}},
            visible={"T": {"HAS SPACE"}},
            dialect="snowflake",
        )
        self.assertEqual(
            qualify(
                parse_one("SELECT t.$1 FROM t", dialect="snowflake"),
                dialect="snowflake",
                quote_identifiers=False,
                schema=visible_schema,
            ).sql("snowflake"),
            'SELECT T."HAS SPACE" AS "HAS SPACE" FROM T AS T',
        )

    def test_qualify_positional_columns_is_snowflake_only(self):
        expression = parse_one(
            "WITH t AS (SELECT 1 AS a) SELECT t.$1 FROM t",
            dialect="postgres",
        )

        self.assertEqual(
            qualify(
                expression,
                dialect="postgres",
                allow_partial_qualification=True,
                quote_identifiers=False,
            ).sql("postgres"),
            "WITH t AS (SELECT 1 AS a) SELECT t.$1 AS _col_0 FROM t AS t",
        )

    def test_qualify_snowflake_positional_column_out_of_range(self):
        sql = "WITH t AS (SELECT 1 AS a) SELECT t.$2 FROM t"

        with self.assertRaisesRegex(
            OptimizeError, r"Positional reference \$2 is out of range for source 'T'"
        ):
            qualify(
                parse_one(sql, dialect="snowflake"),
                dialect="snowflake",
            )

        expression = qualify(
            parse_one(sql, dialect="snowflake"),
            dialect="snowflake",
            allow_partial_qualification=True,
            quote_identifiers=False,
        )

        self.assertEqual(
            expression.sql("snowflake"),
            "WITH T AS (SELECT 1 AS A) SELECT T.$2 AS _COL_0 FROM T AS T",
        )

    def test_qualify_star_rename_unexpanded(self):
        for sql, expand_stars in (
            ("SELECT * RENAME(b AS new_b) FROM x FULL JOIN y USING (b)", False),
            (
                "SELECT * RENAME(b AS new_b) FROM (SELECT a, a, b FROM x) AS x "
                "FULL JOIN y USING (b)",
                True,
            ),
        ):
            with self.subTest(sql=sql):
                qualified = qualify(
                    parse_one(sql),
                    schema=self.schema,
                    expand_stars=expand_stars,
                    quote_identifiers=False,
                )
                self.assertEqual(qualified.expressions[0].sql(), "* RENAME (b AS new_b)")

    def test_qualify_star_replace_rename_unexpanded(self):
        qualified = qualify(
            parse_one(
                "SELECT * REPLACE(b * 2 AS b) RENAME(b AS new_b) "
                "FROM x FULL JOIN y USING (b) CROSS JOIN (SELECT 1 AS c, 2 AS c) AS z",
                dialect="snowflake",
            ),
            schema=self.schema,
            dialect="snowflake",
            quote_identifiers=False,
        )
        self.assertEqual(
            qualified.expressions[0].sql("snowflake"),
            "* REPLACE (COALESCE(X.B, Y.B) * 2 AS B) RENAME (B AS NEW_B)",
        )

    def test_qualify_star_rename_quoted(self):
        schema = {"x": {"b": "INT"}, "y": {"b": "INT"}}
        for source, selection, qualified_source in (
            ("x", "X.B", "X AS X"),
            (
                "x FULL JOIN y USING (b)",
                "COALESCE(X.B, Y.B)",
                "X AS X FULL JOIN Y AS Y ON X.B = Y.B",
            ),
        ):
            for name in ("mixedCase", "B"):
                for replace in (False, True):
                    with self.subTest(source=source, name=name, replace=replace):
                        modifier = " REPLACE(b * 2 AS b)" if replace else ""
                        sql = f'SELECT *{modifier} RENAME(b AS "{name}") FROM {source}'
                        qualified = qualify(
                            parse_one(sql, dialect="snowflake"),
                            schema=schema,
                            dialect="snowflake",
                            quote_identifiers=False,
                        )
                        expected = selection + " * 2" if replace else selection
                        self.assertEqual(
                            qualified.sql("snowflake"),
                            f'SELECT {expected} AS "{name}" FROM {qualified_source}',
                        )

    def test_qualify_columns_using_after_outer_join(self):
        source = "(VALUES (1, 'c1'), (2, 'c2'), (2, 'c3'), (3, 'c4'), (NULL, 'cn')) AS c(k, vc)"
        for side in ("FULL", "RIGHT"):
            for join in (
                f"JOIN {source} USING (k)",
                f"LEFT JOIN {source} USING (k)",
                f"FULL JOIN {source} USING (k)",
                f"SEMI JOIN {source} USING (k)",
                f"ANTI JOIN {source} USING (k)",
                f"ANTI JOIN (VALUES (0)) AS d(k) USING (k) JOIN {source} USING (k)",
                f"NATURAL JOIN {source}",
            ):
                with self.subTest(side=side, join=join):
                    sql = (
                        "SELECT * FROM (VALUES (1, 'a1'), (NULL, 'an')) AS a(k, va) "
                        f"{side} JOIN (VALUES (1, 'b1'), (2, 'b2'), (NULL, 'bn')) AS b(k, vb) "
                        f"USING (k) {join}"
                    )
                    expected = self.conn.execute(sql).fetchall()
                    for transform in (qualify, optimizer.optimize):
                        with self.subTest(transform=transform.__name__):
                            transformed = transform(parse_one(sql, read="duckdb"), dialect="duckdb")
                            self.assertCountEqual(
                                self.conn.execute(transformed.sql("duckdb")).fetchall(), expected
                            )

    def test_qualify_columns__with_invisible(self):
        schema = MappingSchema(self.schema, {"x": {"a"}, "y": {"b"}, "z": {"b"}})
        self.check_file("qualify_columns__with_invisible", qualify_columns, schema=schema)

    def test_pushdown_cte_alias_columns(self):
        self.check_file(
            "pushdown_cte_alias_columns",
            pushdown_ctes,
        )

    def test_qualify_columns__invalid(self):
        for sql in load_sql_fixtures("optimizer/qualify_columns__invalid.sql"):
            sql, meta = _extract_meta(sql)
            dialect = meta.get("dialect")
            with self.subTest(sql=sql, dialect=dialect):
                with self.assertRaises((OptimizeError, SchemaError)):
                    expression = optimizer.qualify_columns.qualify_columns(
                        parse_one(sql, dialect=dialect), schema=self.schema, dialect=dialect
                    )
                    optimizer.qualify_columns.validate_qualify_columns(expression)

        # this makes sure the fallback scenario in get_table in resolver is covered
        # and the error message is column cannot be resolved instead of unknown table
        sql = """
            SELECT
            INLINE_VIEW.a AS ACCOUNT
            FROM (
            (
                SELECT
                a
                FROM table1
            ) inline_view
            LEFT JOIN table2
                ON a = table2.id
            )
            LEFT JOIN table3
            ON inline_view.a = table3.a
        """

        with self.assertRaises(OptimizeError) as ctx:
            schema = MappingSchema()
            schema.add_table("table3", ["a"])

            expression = optimizer.qualify_columns.qualify_columns(parse_one(sql), schema=schema)
            optimizer.qualify_columns.validate_qualify_columns(expression)

        error_msg = str(ctx.exception)
        self.assertIn("Column 'a' could not be resolved", error_msg)

    def test_optimize_error_highlighting(self):
        # highlighting works with sql parameter
        sql = "SELECT nonexistent FROM x"

        with self.assertRaises(OptimizeError) as ctx:
            optimizer.optimize(sql, schema=self.schema, sql=sql)

        error_msg = str(ctx.exception)
        self.assertIn("Column 'nonexistent' could not be resolved", error_msg)
        self.assertIn(f"{ANSI_UNDERLINE}nonexistent{ANSI_RESET}", error_msg)

        # no highlighting when sql is None
        sql = "SELECT nonexistent FROM x"

        with self.assertRaises(OptimizeError) as ctx:
            optimizer.optimize(sql, schema=self.schema, sql=None)

        error_msg = str(ctx.exception)
        self.assertIn("Column 'nonexistent' could not be resolved", error_msg)
        self.assertNotIn(f"{ANSI_UNDERLINE}nonexistent{ANSI_RESET}", error_msg)

    def test_extract_meta_schema_directive(self):
        sql, meta = _extract_meta('# schema: {"t": {"a": "INT", "b": "TEXT"}}\nSELECT a FROM t')
        self.assertEqual(sql, "SELECT a FROM t")
        self.assertEqual(json.loads(meta["schema"]), {"t": {"a": "INT", "b": "TEXT"}})

    def test_normalize_identifiers(self):
        self.check_file(
            "normalize_identifiers",
            optimizer.normalize_identifiers.normalize_identifiers,
        )

        self.assertEqual(optimizer.normalize_identifiers.normalize_identifiers("a%").sql(), '"a%"')

    def test_quote_identifiers(self):
        self.check_file(
            "quote_identifiers",
            optimizer.qualify_columns.quote_identifiers,
        )

    def test_pushdown_projection(self):
        self.check_file("pushdown_projections", pushdown_projections, schema=self.schema)

    def test_simplify(self):
        self.check_file("simplify", simplify, schema=self.schema)

        # Stress test with huge union query
        union_sql = "SELECT 1 UNION ALL " * 1000 + "SELECT 1"
        expression = parse_one(union_sql)
        self.assertEqual(optimizer.simplify.simplify(expression).sql(), union_sql)

        expression = parse_one(
            "CAST('2020-01-01' AS DATE) + INTERVAL '1' DAY = CAST('2020-01-02' AS DATE)"
        )
        expression.find(exp.Interval).set("this", exp.Literal.number("1e1000000000"))
        self.assertEqual(
            simplify(expression).sql(),
            "CAST('2020-01-01' AS DATE) + INTERVAL 1e1000000000 DAY = CAST('2020-01-02' AS DATE)",
        )

        # Ensure simplify mutates the AST properly
        expression = parse_one("SELECT 1 + 2")
        simplify(expression.selects[0])
        self.assertEqual(expression.sql(), "SELECT 3")

        expression = parse_one("SELECT a, c, b FROM table1 WHERE 1 = 1")
        self.assertEqual(simplify(simplify(expression.find(exp.Where))).sql(), "WHERE TRUE")

        expression = parse_one("TRUE AND TRUE AND TRUE")
        self.assertEqual(exp.true(), optimizer.simplify.simplify(expression))

        # CONCAT in (e.g.) Presto is parsed as Concat instead of SafeConcat which is the default type
        # This test checks that simplify_concat preserves the corresponding expression types.
        concat = parse_one("CONCAT('a', x, 'b', 'c')", read="presto")
        simplified_concat = optimizer.simplify.simplify(concat)

        safe_concat = parse_one("CONCAT('a', x, 'b', 'c')")
        simplified_safe_concat = optimizer.simplify.simplify(safe_concat)

        self.assertEqual(simplified_concat.args["safe"], False)
        self.assertEqual(simplified_safe_concat.args["safe"], True)

        self.assertEqual("CONCAT('a', x, 'bc')", simplified_concat.sql(dialect="presto"))
        self.assertEqual("CONCAT('a', x, 'bc')", simplified_safe_concat.sql())

        # Both Databricks' and DuckDB's CONCAT_WS skip NULL args, so no CASE wrapping is needed
        concat_ws = parse_one("CONCAT_WS(' ', a, NULL, 'b', 'c')", read="databricks")
        simplified_concat_ws = optimizer.simplify.simplify(concat_ws)

        self.assertEqual(simplified_concat_ws.args["coalesce"], True)
        self.assertEqual(
            "CONCAT_WS(' ', a, NULL, 'b c')", simplified_concat_ws.sql(dialect="duckdb")
        )

        # DuckDB's || coerces its args to strings, so the "safe" flag must survive simplification
        # for the transpiled CONCAT to keep coercing in stricter dialects like Presto
        dpipe = parse_one("x || 'a' || 'b'", read="duckdb")
        simplified_dpipe = optimizer.simplify.simplify(dpipe)

        self.assertEqual(simplified_dpipe.args["safe"], True)
        self.assertEqual("x || 'ab'", simplified_dpipe.sql(dialect="duckdb"))
        self.assertEqual(
            "CONCAT(CAST(x AS VARCHAR), CAST('ab' AS VARCHAR))",
            simplified_dpipe.sql(dialect="presto"),
        )

        anon_unquoted_str = parse_one("anonymous(x, y)")
        self.assertEqual(optimizer.simplify.gen(anon_unquoted_str), "ANONYMOUS(x,y)")

        query = parse_one("SELECT x FROM t")
        self.assertEqual(optimizer.simplify.gen(query), optimizer.simplify.gen(query.copy()))

        anon_unquoted_identifier = exp.Anonymous(
            this=exp.to_identifier("anonymous"),
            expressions=[exp.column("x"), exp.column("y")],
        )
        self.assertEqual(optimizer.simplify.gen(anon_unquoted_identifier), "ANONYMOUS(x,y)")

        anon_quoted = parse_one('"anonymous"(x, y)')
        self.assertEqual(optimizer.simplify.gen(anon_quoted), '"anonymous"(x,y)')

        # Literal and identifier content must be escaped so it can't forge structure,
        # e.g. the single literal 'x'',''y' vs the two literals 'x', 'y'
        self.assertNotEqual(
            optimizer.simplify.gen(parse_one("v IN ('x'',''y')")),
            optimizer.simplify.gen(parse_one("v IN ('x', 'y')")),
        )
        self.assertEqual(optimizer.simplify.gen(parse_one("'''a'''")), "'''a'''")
        self.assertEqual(optimizer.simplify.gen(parse_one('"a""b"')), '"a""b"')
        self.assertEqual(optimizer.simplify.gen(parse_one('"an""on"(x)')), '"an""on"(x)')

        raw_in = parse_one("v IN (r'a', r'b')", read="spark")
        forged = parse_one("v IN (r'x')", read="spark")
        forged.find(exp.RawString).set("this", "a,RAWSTRING :this,b")
        self.assertNotEqual(optimizer.simplify.gen(raw_in), optimizer.simplify.gen(forged))

        with self.assertRaises(ValueError) as e:
            anon_invalid = exp.Anonymous(this=5)
            optimizer.simplify.gen(anon_invalid)

        self.assertIn(
            "Anonymous.this expects a str or an Identifier, got 'int'.",
            str(e.exception),
        )

        sql = parse_one(
            """
        WITH cte AS (select 1 union select 2), cte2 AS (
            SELECT ROW() OVER (PARTITION BY y) FROM (
                (select 1) limit 10
            )
        )
        SELECT
          *,
          a + 1,
          a div 1,
          filter("B", (x, y) -> x + y)
          FROM (z AS z CROSS JOIN z) AS f(a) LEFT JOIN a.b.c.d.e.f.g USING(n) ORDER BY 1
        """
        )
        self.assertEqual(
            optimizer.simplify.gen(sql),
            """
SELECT :with_,WITH :expressions,CTE :this,UNION :this,SELECT :expressions,1,:expression,SELECT :expressions,2,:distinct,True,:alias, AS cte,CTE :this,SELECT :expressions,WINDOW :this,ROW(),:partition_by,y,:over,'OVER',:from_,FROM ((SELECT :expressions,1):limit,LIMIT :expression,10),:alias, AS cte2,:expressions,STAR,a + 1,a DIV 1,FILTER("B",LAMBDA :this,x + y,:expressions,x,y),:from_,FROM (z AS z:joins,JOIN :this,z,:kind,'CROSS') AS f(a),:joins,JOIN :this,a.b.c.d.e.f.g,:side,'LEFT',:using,n,:order,ORDER :expressions,ORDERED :this,1,:nulls_first,True
""".strip(),
        )
        self.assertEqual(
            optimizer.simplify.gen(parse_one("select item_id /* description */"), comments=True),
            "SELECT :expressions,item_id /* description */",
        )

    def test_simplify_conditional_result_type(self):
        for sql, folds in (
            ("IF(TRUE, 7, 2)", True),
            ("IF(TRUE, 7, 1.5)", False),
            ("IF(TRUE, 7::DECIMAL(5, 2), 2::DECIMAL(5, 2))", False),
            ("CASE WHEN FALSE THEN 0::BIGINT ELSE 2147483647::INT END", False),
        ):
            with self.subTest(sql=sql):
                expr = parse_one(sql, read="duckdb")
                self.assertEqual(optimizer.simplify.simplify(expr.copy(), dialect="duckdb"), expr)
                annotated = annotate_types(expr.copy(), dialect="duckdb")
                reduced = optimizer.simplify.simplify(annotated, dialect="duckdb")
                self.assertEqual(reduced != expr, folds)

        partial = annotate_types(parse_one("CASE WHEN p THEN 1 WHEN TRUE THEN 2 ELSE 3 END"))
        partial.args["ifs"][0].args["true"].type = None
        self.assertEqual(optimizer.simplify.simplify(partial.copy()), partial)

    def test_sqlite_date_datetime_comparison(self):
        sql = "SELECT DATE('2024-02-01') = CAST('2024-02-01 00:00:00' AS DATETIME)"
        optimized = optimizer.optimize(sql, dialect="sqlite").sql("sqlite")
        connection = sqlite3.connect(":memory:")
        self.addCleanup(connection.close)
        self.assertEqual(connection.execute(sql).fetchone(), (0,))
        self.assertEqual(connection.execute(optimized).fetchone(), (0,))

    def test_simplify_interval_addition_without_types(self):
        sql = "SELECT d + (i + i) FROM (VALUES (DATE '2024-01-31', INTERVAL 1 MONTH)) AS t(d, i)"
        simplified = optimizer.simplify.simplify(parse_one(sql, read="duckdb")).sql("duckdb")
        self.assertEqual(
            self.conn.execute(simplified).fetchall(), self.conn.execute(sql).fetchall()
        )

    def test_simplify_date_interval_without_types(self):
        for dialect, sql, expected in (
            (
                "duckdb",
                "DATE '2024-01-31' + INTERVAL 12 HOUR",
                "CAST('2024-01-31 12:00:00' AS TIMESTAMP)",
            ),
            (
                "duckdb",
                "INTERVAL 1 MINUTE + DATE '2024-01-31'",
                "CAST('2024-01-31 00:01:00' AS TIMESTAMP)",
            ),
            ("duckdb", "DATE '2024-01-31' - INTERVAL 24 HOUR", "CAST('2024-01-30' AS TIMESTAMP)"),
            (
                "mysql",
                "DATE_SUB(DATE '2024-01-31', INTERVAL 1 SECOND)",
                "CAST('2024-01-30 23:59:59' AS DATETIME)",
            ),
            (
                "mysql",
                "DATE_ADD(DATE '2024-01-31', INTERVAL 1 MICROSECOND)",
                "DATE_ADD(CAST('2024-01-31' AS DATE), INTERVAL '1' MICROSECOND)",
            ),
            (
                "snowflake",
                "DATEADD(HOUR, 12, TO_DATE('2024-01-31'))",
                "CAST('2024-01-31 12:00:00' AS TIMESTAMPNTZ)",
            ),
        ):
            with self.subTest(dialect=dialect, sql=sql):
                simplified = optimizer.simplify.simplify(
                    parse_one(sql, read=dialect), dialect=dialect
                )
                self.assertEqual(simplified.sql(dialect), expected)

        sql = (
            "SELECT ts FROM (VALUES (TIMESTAMP '2024-01-31 06:00:00'), "
            "(TIMESTAMP '2024-01-31 18:00:00')) AS t(ts) "
            "WHERE ts < DATE '2024-01-31' + INTERVAL 12 HOUR"
        )
        optimized = optimizer.optimize(sql, dialect="duckdb").sql("duckdb")
        self.assertEqual(self.conn.execute(optimized).fetchall(), self.conn.execute(sql).fetchall())

    def test_duckdb_timestamp_precision_in_interval_arithmetic(self):
        sql = """
            SELECT
                TIMESTAMP_MS '2024-01-31 00:00:00.123456' + INTERVAL '0' SECOND,
                TIMESTAMP_S '2024-01-31 00:00:00.123456' + INTERVAL '0' SECOND,
                TIMESTAMP_NS '2024-01-31 00:00:00.123456' + INTERVAL '0' SECOND,
                INTERVAL '1' MILLISECOND + TIMESTAMP_S '2024-01-31 00:00:00.123456'
        """
        expected = self.conn.sql(sql)
        for rewrite in (optimizer.simplify.simplify, optimizer.optimize):
            with self.subTest(rewrite=rewrite.__name__):
                result = rewrite(parse_one(sql, dialect="duckdb"), dialect="duckdb")
                actual = self.conn.sql(result.sql("duckdb"))
                self.assertEqual(actual.types, expected.types)
                self.assertEqual(actual.fetchall(), expected.fetchall())

    def test_date_interval_dialects(self):
        day = "DATE '2024-01-31'"
        local_date = "CAST(TIMESTAMPTZ '2024-01-31 23:00:00-05:00' AS DATE)"
        rounded_ts = "TIMESTAMP(0) '2024-01-31 23:59:59.9'"
        for dialect, sql, expected in (
            ("duckdb", f"{local_date} + INTERVAL '0' DAY", None),
            ("postgres", f"INTERVAL '1' DAY + {local_date}", None),
            ("postgres", f"CAST({rounded_ts} AS DATE) + INTERVAL '0' DAY", None),
            ("postgres", f"{rounded_ts} + INTERVAL '100 millisecond'", None),
            ("presto", f"{day} + INTERVAL '24' HOUR", "DATE '2024-02-01'"),
            ("trino", f"INTERVAL '-48' HOUR + {day}", "DATE '2024-01-29'"),
            ("presto", f"{day} - INTERVAL '1440' MINUTE", "DATE '2024-01-30'"),
            ("trino", f"{day} + INTERVAL '86400' SECOND", "DATE '2024-02-01'"),
            ("presto", f"{day} + INTERVAL '0' HOUR", day),
            ("presto", f"{day} + INTERVAL '25' HOUR", None),
            ("trino", f"{day} - INTERVAL '1439' MINUTE", None),
            ("presto", f"DATE_ADD('hour', 24, {day})", None),
            ("tsql", "DATEADD(HOUR, 24, CAST('2024-01-31' AS DATE))", None),
            ("spark2", f"{day} + INTERVAL 25 HOUR", None),
            ("dremio", f"{day} + INTERVAL '1' HOUR", None),
            ("spark", "DATE '2024-03-10' + INTERVAL 12 HOUR", None),
            ("databricks", "DATE '2024-03-10' + INTERVAL 12 HOUR", None),
            ("clickhouse", "DATE '2024-03-10' + INTERVAL 12 HOUR", None),
            ("bigquery", f"{day} + INTERVAL 1 DAY", "DATETIME '2024-02-01'"),
            ("bigquery", f"DATE_ADD({day}, INTERVAL 1 DAY)", "DATE '2024-02-01'"),
            ("bigquery", f"DATE_ADD({day}, INTERVAL 24 HOUR)", None),
            ("hive", f"{day} + INTERVAL '1' DAY", "TIMESTAMP '2024-02-01'"),
            ("drill", f"{day} + INTERVAL '1' DAY", "TIMESTAMP '2024-02-01'"),
            ("starrocks", f"{day} + INTERVAL 1 DAY", "CAST('2024-02-01' AS DATETIME)"),
            ("starrocks", f"DATE_SUB({day}, INTERVAL 1 DAY)", "CAST('2024-01-30' AS DATETIME)"),
            (
                "mysql",
                "DATE_ADD(CAST('2024-01-31 00:00:00.123' AS DATETIME(3)), INTERVAL 1 MICROSECOND)",
                None,
            ),
        ):
            with self.subTest(dialect=dialect, sql=sql):
                expr = parse_one(sql, read=dialect)
                want = parse_one(expected, read=dialect) if expected is not None else expr
                simplified = optimizer.simplify.simplify(expr.copy(), dialect=dialect)
                optimized = optimizer.optimize(exp.select(expr.copy()), dialect=dialect)
                self.assertEqual(simplified.sql(dialect), want.sql(dialect))
                self.assertEqual(optimized.selects[0].unalias().sql(dialect), want.sql(dialect))

    def test_date_interval_column(self):
        sql = "SELECT DATE '2024-01-31' + t.i FROM t"
        for dialect, expected in (
            ("spark", exp.DType.UNKNOWN),
            ("presto", exp.DType.DATE),
            ("bigquery", exp.DType.TIMESTAMP),
        ):
            with self.subTest(dialect=dialect):
                result = optimizer.optimize(sql, dialect=dialect, schema={"t": {"i": "INTERVAL"}})
                self.assertTrue(result.find(exp.Add).is_type(expected))

        sql = (
            "WITH t AS (SELECT INTERVAL 1 MONTH AS i) "
            "SELECT CAST(DATE '2024-01-31' + i AS TIMESTAMP) FROM t"
        )
        result = optimizer.optimize(sql, dialect="spark")
        self.assertIsInstance(result.selects[0].unalias(), exp.Cast)

    def test_presto_date_interval_predicate(self):
        sql = "SELECT d FROM t WHERE d + INTERVAL '1' HOUR = TIMESTAMP '2024-01-31 01:00:00'"
        optimized = optimizer.optimize(sql, schema={"t": {"d": "DATE"}}, dialect="presto")
        self.assertIsInstance(optimized.find(exp.Where).this.left, exp.Add)

        sql = "SELECT d FROM t WHERE d + INTERVAL '1440' MINUTE = DATE '2024-02-01'"
        optimized = optimizer.optimize(sql, schema={"t": {"d": "DATE"}}, dialect="presto")
        self.assertEqual(
            optimized.find(exp.Where).sql("presto"),
            """WHERE "t"."d" = CAST('2024-01-31' AS DATE)""",
        )

    def test_simplify_temporal_comparison_without_types(self):
        expr = parse_one("TO_DATE('2024-02-01') < TO_DATE('2024-02-02')", read="databricks")
        self.assertEqual(optimizer.simplify.simplify(expr.copy(), dialect="databricks"), expr)
        annotate_types(expr, dialect="databricks")
        self.assertEqual(optimizer.simplify.simplify(expr, dialect="databricks"), exp.true())

    def test_simplify_string_comparisons(self):
        with duckdb.connect() as conn:
            for dtype in (None, "UNKNOWN", "INT", "DECIMAL(10, 2)", "TEXT"):
                column_type = dtype if dtype not in (None, "UNKNOWN") else "INT"
                conn.execute(f"CREATE OR REPLACE TABLE x (a {column_type})")
                conn.execute("INSERT INTO x VALUES (9), (10), (11), (NULL)")
                schema = {"x": {"a": dtype}} if dtype else None

                for predicate, text_expected in (
                    ("x.a > '10' AND x.a > '9'", "x.a > '9'"),
                    ("x.a > '10' OR x.a > '9'", "x.a > '10'"),
                    ("x.a < '10' AND x.a < '9'", "x.a < '10'"),
                    ("x.a < '10' OR x.a < '9'", "x.a < '9'"),
                    ("x.a < '9' AND x.a = '10'", "x.a = '10'"),
                ):
                    with self.subTest(dtype=dtype, predicate=predicate):
                        sql = f"SELECT x.a, {predicate} AS p FROM x ORDER BY x.a"
                        expression = parse_one(sql, dialect="duckdb")
                        if dtype:
                            annotate_types(expression, schema=schema, dialect="duckdb")

                        simplified = optimizer.simplify.simplify(expression, dialect="duckdb")
                        self.assertEqual(
                            simplified.selects[1].this.sql(),
                            text_expected if dtype == "TEXT" else predicate,
                        )
                        expected = conn.execute(sql).fetchall()
                        self.assertEqual(
                            conn.execute(simplified.sql("duckdb")).fetchall(), expected
                        )

                        optimized = optimizer.optimize(sql, schema=schema, dialect="duckdb")
                        self.assertEqual(conn.execute(optimized.sql("duckdb")).fetchall(), expected)

    def test_simplify_nested(self):
        sql = """
        SELECT x, 1 + 1
        FROM foo
        WHERE x > (((select x + 1 + 1, sum(y + 1 + 1) FROM bar GROUP BY x + 1 + 1)))
        """

        self.assertEqual(
            parse_one("""
            SELECT x, 2
            FROM foo
            WHERE x > (((
                select x + 1 + 1, sum(y + 2)
                FROM bar
                GROUP BY x + 1 + 1
            )))
            """).sql(pretty=True),
            optimizer.simplify.simplify(parse_one(sql)).sql(pretty=True),
        )

    def test_unnest_subqueries(self):
        self.check_file("unnest_subqueries", optimizer.unnest_subqueries.unnest_subqueries)

    def test_unnest_trino_group_by_auto(self):
        for query in (
            "SELECT x.a, (SELECT COUNT(*) AS n FROM y WHERE y.b = x.a GROUP BY AUTO) FROM x",
            "SELECT x.a FROM x WHERE EXISTS (SELECT COUNT(*) FROM y WHERE y.b = x.a GROUP BY ALL y.b, AUTO)",
        ):
            with self.subTest(query):
                expression = parse_one(query, dialect="trino")
                self.assertEqual(
                    optimizer.unnest_subqueries.unnest_subqueries(expression.copy()), expression
                )

    def test_unnest_scalar_cardinality(self):
        sql = "SELECT (SELECT y.b FROM y) + 1 AS c, RANK() OVER (ORDER BY x.a) AS r FROM x ORDER BY x.a"
        rewritten = optimizer.optimize(sql, dialect="sqlite", schema=self.schema).sql("sqlite")
        conn = sqlite3.connect(":memory:")
        self.addCleanup(conn.close)
        conn.executescript(
            "CREATE TABLE x(a INT); INSERT INTO x VALUES (1), (2); CREATE TABLE y(b INT)"
        )
        for values, expected in (
            ([], [(None, 1), (None, 2)]),
            ([(None,)], [(None, 1), (None, 2)]),
            ([(4,), (4,)], [(5, 1), (5, 2)]),
        ):
            with self.subTest(values=values):
                conn.execute("DELETE FROM y")
                conn.executemany("INSERT INTO y VALUES (?)", values)
                self.assertEqual(conn.execute(sql).fetchall(), expected)
                self.assertEqual(conn.execute(rewritten).fetchall(), expected)

    def test_unnest_case_when_where(self):
        for condition in (
            "x.a IN (SELECT y.b FROM y)",
            "x.a IN (SELECT y.b FROM y WHERE FALSE)",
            "(x.a = ANY (SELECT y.b FROM y)) AND x.b > 1 OR x.b = 1",
        ):
            sql = f"SELECT x.a FROM x WHERE CASE WHEN {condition} THEN 1 ELSE 0 END = 1"
            with self.subTest(sql=sql):
                expression = qualify(parse_one(sql), schema=self.schema)
                rewritten = optimizer.unnest_subqueries.unnest_subqueries(expression)
                self.assertIsNone(rewritten.find(exp.In, exp.Any))
                self.assertCountEqual(
                    self.conn.execute(rewritten.sql("duckdb")).fetchall(),
                    self.conn.execute(sql).fetchall(),
                )

    def test_unnest_case_when_scope(self):
        predicate = "x.a IN (SELECT y.b FROM y)"
        case = f"CASE WHEN {predicate} THEN 1 ELSE 0 END"
        for sql in (
            f"SELECT x.a FROM x WHERE CASE FALSE WHEN ({predicate}) THEN TRUE ELSE FALSE END",
            f"SELECT x.a FROM x WHERE CASE WHEN TRUE THEN ({predicate}) ELSE FALSE END",
            f"SELECT x.a FROM x WHERE CASE WHEN FALSE THEN TRUE ELSE ({predicate}) END",
            f"SELECT x.a FROM x WHERE CASE WHEN NOT ({predicate}) THEN 1 ELSE 0 END = 1",
            f"SELECT x.a, {case} FROM x GROUP BY x.a",
            f"SELECT x.a FROM x JOIN x AS x2 ON {case} = 0",
        ):
            with self.subTest(sql=sql):
                expression = qualify(parse_one(sql), schema=self.schema)
                self.assertEqual(
                    optimizer.unnest_subqueries.unnest_subqueries(expression.copy()), expression
                )

    def test_optimize_scalar_subquery_predicates(self):
        schema = {"x": {"id": "INT", "ref": "INT"}, "y": {"id": "INT", "val": "INT"}}
        with duckdb.connect() as connection:
            connection.execute("CREATE TABLE x (id INT, ref INT)")
            connection.execute("INSERT INTO x VALUES (1, 10), (2, 20), (3, NULL), (4, 30)")
            connection.execute("CREATE TABLE y (id INT, val INT)")
            connection.execute("INSERT INTO y VALUES (10, NULL), (20, 5)")
            for value in ("y.val", "y.val + 1"):
                for predicate, expected in (
                    ("IS NULL", [(1,), (3,), (4,)]),
                    ("> 1", [(2,)]),
                    ("IN (5, 6)", [(2,)]),
                    ("= ANY (SELECT 5 UNION ALL SELECT 6)", [(2,)]),
                    ("< ANY (SELECT y2.id FROM y AS y2 WHERE y2.id = x.ref)", [(2,)]),
                    ("> ANY (SELECT y2.val - 1 FROM y AS y2 WHERE y2.id = x.ref)", [(2,)]),
                    (
                        "< ALL (SELECT y2.id FROM y AS y2 WHERE y2.id = x.ref)",
                        [(2,), (3,), (4,)],
                    ),
                    (
                        "< ALL (SELECT y2.val + 2 FROM y AS y2 WHERE y2.id = x.ref)",
                        [(2,), (3,), (4,)],
                    ),
                ):
                    for group in ("", " GROUP BY y.id, y.val"):
                        sql = (
                            "SELECT x.id FROM x WHERE "
                            f"(SELECT {value} FROM y WHERE y.id = x.ref{group}) {predicate}"
                        )
                        with self.subTest(sql=sql):
                            self.assertCountEqual(connection.execute(sql).fetchall(), expected)
                            optimized = optimizer.optimize(sql, schema=schema, dialect="duckdb")
                            self.assertCountEqual(
                                connection.execute(optimized.sql("duckdb")).fetchall(), expected
                            )

    def test_optimize_scalar_subquery_predicate_multiple_rows(self):
        schema = {"x": {"id": "INT"}, "y": {"id": "INT", "val": "INT"}}
        with duckdb.connect() as connection:
            connection.execute("CREATE TABLE x (id INT)")
            connection.execute("INSERT INTO x VALUES (1)")
            connection.execute("CREATE TABLE y (id INT, val INT)")
            connection.execute("INSERT INTO y VALUES (1, NULL), (1, 5)")
            for predicate in (
                "IS NULL",
                "> 1",
                "IN (5, 6)",
                "= ANY (SELECT 5)",
                "> ANY (SELECT y2.id FROM y AS y2 WHERE y2.id = x.id)",
                "< ALL (SELECT y2.id FROM y AS y2 WHERE y2.id = x.id)",
            ):
                sql = (
                    f"SELECT x.id FROM x WHERE (SELECT y.val FROM y WHERE y.id = x.id) {predicate}"
                )
                optimized = optimizer.optimize(sql, schema=schema, dialect="duckdb").sql("duckdb")
                for query in (sql, optimized):
                    with self.subTest(query=query):
                        with self.assertRaisesRegex(
                            duckdb.InvalidInputException, "More than one row"
                        ):
                            connection.execute(query).fetchall()

    def test_optimize_scalar_subquery_key_predicates(self):
        schema = {"x": {"id": "INT", "ref": "INT"}, "y": {"id": "INT"}}
        with duckdb.connect() as connection:
            connection.execute("CREATE TABLE x (id INT, ref INT)")
            connection.execute("INSERT INTO x VALUES (2, 10), (10, 10)")
            connection.execute("CREATE TABLE y (id INT)")
            connection.execute("INSERT INTO y VALUES (10)")

            for values in (
                "(SELECT y.id FROM y WHERE y.id = x.ref), 2",
                "(SELECT y.id FROM y WHERE y.id = x.ref), (SELECT 2)",
                "(SELECT 2), (SELECT y.id FROM y WHERE y.id = x.ref)",
                "(SELECT 10), (SELECT 2)",
            ):
                sql = f"SELECT x.id FROM x WHERE x.id IN ({values})"
                optimized = optimizer.optimize(sql, schema=schema, dialect="duckdb").sql("duckdb")
                for query in (sql, optimized):
                    with self.subTest(query=query):
                        self.assertCountEqual(connection.execute(query).fetchall(), [(2,), (10,)])

            connection.execute("INSERT INTO y VALUES (10)")
            sql = "SELECT x.id FROM x WHERE (SELECT y.id FROM y WHERE y.id = x.ref) > 1"
            optimized = optimizer.optimize(sql, schema=schema, dialect="duckdb").sql("duckdb")
            for query in (sql, optimized):
                with self.subTest(query=query):
                    with self.assertRaisesRegex(duckdb.InvalidInputException, "More than one row"):
                        connection.execute(query).fetchall()

    def test_unnest_positional_join_predicates(self):
        for dialect, kind in (("duckdb", "POSITIONAL"), ("clickhouse", "PASTE")):
            for predicate in (
                "y.b IN (SELECT z.b AS b FROM z)",
                "y.b = ANY (SELECT z.b AS b FROM z)",
            ):
                sql = f"SELECT x.a, w.d FROM x JOIN y ON x.a = y.b AND {predicate} {kind} JOIN w"
                with self.subTest(sql=sql, dialect=dialect):
                    expression = parse_one(sql, dialect=dialect)
                    self.assertEqual(
                        optimizer.unnest_subqueries.unnest_subqueries(expression.copy()), expression
                    )

            expression = parse_one(
                f"SELECT x.a, w.d FROM x {kind} JOIN w "
                "JOIN y ON x.a = y.b AND y.b IN (SELECT z.b AS b FROM z)",
                dialect=dialect,
            )
            self.assertIsNone(
                optimizer.unnest_subqueries.unnest_subqueries(expression).find(exp.In)
            )

    def test_optimize_in_nulls(self):
        for where in (
            "",
            " WHERE y.b IS NOT NULL",
            " WHERE y.b IS NULL",
            " WHERE FALSE",
            " WHERE y.c = x.a",
            " WHERE y.b = x.a",
        ):
            for predicate in (
                f"x.a IN (SELECT y.b FROM y{where})",
                f"x.a = ANY (SELECT y.b FROM y{where})",
            ):
                for sql in (
                    f"SELECT x.a, {predicate} AS r FROM x",
                    f"SELECT x.a, NOT ({predicate}) AS r FROM x",
                    f"SELECT x.a, ({predicate}) AND x.a > 1 AS r FROM x",
                    f"SELECT x.a, ({predicate}) OR x.a > 1 AS r FROM x",
                    f"SELECT x.a FROM x WHERE NOT ({predicate})",
                    f"SELECT x.a FROM x WHERE NOT (({predicate}) AND x.a > 1)",
                    f"SELECT x.a FROM x WHERE ({predicate}) IS NULL",
                    f"SELECT x.a FROM x WHERE COALESCE(({predicate}), TRUE)",
                    f"SELECT x.a FROM x WHERE ({predicate}) = FALSE",
                    f"SELECT x.a FROM x WHERE ({predicate}) AND x.a > 1",
                    f"SELECT x.a FROM x WHERE ({predicate}) OR x.a > 1",
                    f"SELECT x.a FROM x JOIN x AS x2 ON x.b = x2.b AND ({predicate}) = FALSE",
                    "SELECT x.a FROM x QUALIFY ROW_NUMBER() OVER (ORDER BY x.a) > 0 "
                    f"AND ({predicate}) = FALSE",
                    f"SELECT x.a FROM x GROUP BY x.a HAVING ({predicate}) IS NULL",
                    f"SELECT x.a FROM x ORDER BY ({predicate}), x.a",
                ):
                    with self.subTest(sql=sql):
                        optimized = optimizer.optimize(sql, schema=self.schema, dialect="duckdb")
                        expected = self.conn.execute(sql).fetchall()
                        actual = self.conn.execute(optimized.sql("duckdb")).fetchall()
                        if "ORDER BY" in sql:
                            self.assertEqual(actual, expected)
                        else:
                            self.assertCountEqual(actual, expected)

    def test_optimize_uncorrelated_exists(self):
        for subquery in (
            "SELECT y.b FROM y",
            "SELECT y.b FROM y WHERE y.b IS NULL",
            "SELECT y.b FROM y WHERE FALSE",
            "SELECT SUM(y.b) FROM y WHERE FALSE",
            "SELECT y.b FROM y LIMIT 0",
            "SELECT y.b FROM y LIMIT 1 OFFSET 1",
            "SELECT y.b FROM y UNION ALL SELECT z.b FROM z",
        ):
            for sql in (
                f"SELECT x.a, COUNT(*) AS n, EXISTS ({subquery}) AS e FROM x GROUP BY x.a",
                f"SELECT COUNT(*) AS n, EXISTS ({subquery}) AS e FROM x",
                f"SELECT COUNT(*) AS n, EXISTS ({subquery}) AS e FROM x WHERE FALSE",
                f"SELECT COUNT(*), SUM(CASE WHEN EXISTS ({subquery}) THEN 1 ELSE 0 END) FROM x",
                f"SELECT COUNT(*), SUM(CASE WHEN NOT EXISTS ({subquery}) THEN 1 ELSE 0 END) FROM x",
                f"SELECT x.a, COUNT(*) AS n FROM x GROUP BY x.a HAVING EXISTS ({subquery})",
            ):
                with self.subTest(sql=sql):
                    optimized = optimizer.optimize(sql, schema=self.schema, dialect="duckdb")
                    self.assertCountEqual(
                        self.conn.execute(sql).fetchall(),
                        self.conn.execute(optimized.sql("duckdb")).fetchall(),
                    )

    def test_optimize_correlated_all(self):
        with duckdb.connect() as connection:
            connection.execute("CREATE TABLE x (a INT, b INT)")
            connection.execute("CREATE TABLE y (b INT, c INT)")
            connection.execute(
                "INSERT INTO x VALUES (1, 1), (2, 2), (3, 3), (NULL, 4), "
                "(5, 5), (6, 6), (NULL, 7), (8, NULL)"
            )
            connection.execute(
                "INSERT INTO y VALUES (1, 1), (NULL, 2), (0, 4), "
                "(1, 5), (NULL, 5), (7, 6), (NULL, 6)"
            )
            for column in ("b", "c"):
                for op in ("=", "<>", ">", ">=", "<", "<="):
                    predicate = f"x.a {op} ALL (SELECT y.{column} FROM y WHERE y.c = x.b)"
                    for sql in (
                        f"SELECT x.a, x.b, {predicate} AS r FROM x",
                        f"SELECT x.a, x.b, {predicate} AND x.b = 1 AS r FROM x",
                        f"SELECT x.a, x.b FROM x WHERE {predicate}",
                        f"SELECT x.a, x.b FROM x WHERE NOT ({predicate})",
                        f"SELECT x.a, x.b FROM x WHERE NOT {predicate}",
                    ):
                        with self.subTest(sql=sql):
                            optimized = optimizer.optimize(
                                sql, schema=self.schema, dialect="duckdb"
                            )
                            self.assertIsNone(optimized.find(exp.All))
                            self.assertCountEqual(
                                connection.execute(sql).fetchall(),
                                connection.execute(optimized.sql("duckdb")).fetchall(),
                            )

    def test_optimize_subqueries_in_aggregates(self):
        for projection in (
            "SUM(CASE WHEN x.a = (SELECT LENGTH(w.d) FROM w WHERE w.e = 'b') THEN 1 ELSE 0 END)",
            "SUM((SELECT LENGTH(w.d) FROM w WHERE w.e = 'b'))",
        ):
            for group_by in ("", " GROUP BY x.b"):
                sql = f"SELECT {projection} FROM x{group_by}"
                with self.subTest(sql=sql):
                    optimized = optimizer.optimize(sql, schema=self.schema, dialect="duckdb")
                    self.assertCountEqual(
                        self.conn.execute(sql).fetchall(),
                        self.conn.execute(optimized.sql("duckdb")).fetchall(),
                    )

    def test_optimize_subqueries_in_join_on(self):
        for sql in (
            "SELECT x.a, y.b FROM x LEFT JOIN y ON x.a = y.b "
            "AND y.b IN (SELECT z.b FROM y AS z WHERE z.b = 2)",
            "SELECT x.a, y.b FROM x JOIN y ON x.a = y.b "
            "OR y.b IN (SELECT z.b FROM y AS z WHERE z.b > 100)",
            "SELECT x.a, y.b FROM x LEFT JOIN y "
            "ON y.b = (SELECT MAX(z.b) FROM y AS z WHERE z.b = x.a)",
            "SELECT x.a, y.b FROM x LEFT JOIN y ON y.b = (SELECT MAX(z.b) FROM y AS z)",
        ):
            with self.subTest(sql=sql):
                optimized = optimizer.optimize(sql, schema=self.schema, dialect="duckdb")
                self.assertCountEqual(
                    self.conn.execute(sql).fetchall(),
                    self.conn.execute(optimized.sql("duckdb")).fetchall(),
                )

    def test_pushdown_predicates(self):
        self.check_file("pushdown_predicates", optimizer.pushdown_predicates.pushdown_predicates)

    def test_optimize_distinct_on_predicates(self):
        subquery = (
            "SELECT DISTINCT ON (k) id, k, v FROM "
            "(VALUES (1, 1, 0), (2, 1, 1), (3, 2, 0), (4, 2, 3)) AS t(id, k, v) "
            "ORDER BY k, id"
        )
        for dialect in ("duckdb", "postgres"):
            for sql in (
                f"SELECT sub.id, sub.v FROM ({subquery}) AS sub WHERE sub.v > 0",
                f"WITH sub AS ({subquery}) SELECT sub.id, sub.v FROM sub WHERE sub.v > 0",
                f"SELECT sub.id, sub.v FROM ({subquery}) AS sub "
                "WHERE (sub.k = 1 AND sub.v > 0) OR (sub.k = 2 AND sub.v > 1)",
                f"SELECT x.k, sub.id FROM (VALUES (1), (2)) AS x(k) JOIN ({subquery}) AS sub "
                "ON x.k = sub.k AND sub.v > 0",
                f"SELECT x.k, sub.id FROM (VALUES (1), (2)) AS x(k) LEFT JOIN ({subquery}) AS sub "
                "ON x.k = sub.k AND sub.v > 0",
            ):
                with self.subTest(sql=sql, dialect=dialect):
                    optimized = optimizer.optimize(sql, dialect=dialect)
                    self.assertCountEqual(
                        self.conn.execute(sql).fetchall(),
                        self.conn.execute(optimized.sql("duckdb")).fetchall(),
                    )

    def test_optimize_special_joins(self):
        for sql in (
            "SELECT x.a, y.b FROM x ASOF JOIN y ON x.a >= y.b WHERE y.b = 2",
            "SELECT x.a, y.b FROM x ASOF JOIN (SELECT b FROM y) AS y ON x.a >= y.b WHERE y.b = 2",
            "SELECT x.a, y.b FROM x ASOF LEFT JOIN y ON x.a >= y.b "
            "WHERE (x.a = 2 AND y.b = 2) OR (x.a = 3 AND y.b = 2)",
            "SELECT x.a, y.b FROM x CROSS JOIN y AS z ASOF JOIN y ON x.a >= y.b AND z.c = y.c",
            "SELECT x.a, y.b FROM x POSITIONAL JOIN y WHERE y.b = 3",
            "SELECT x.a, y.b FROM x POSITIONAL JOIN (SELECT b FROM y) AS y WHERE y.b = 3",
            "SELECT x.a, y.b FROM (SELECT a FROM x) AS x POSITIONAL JOIN y WHERE x.a = 3",
            "SELECT x.a, y.b FROM x POSITIONAL JOIN y "
            "WHERE (x.a = 2 AND y.b = 2) OR (x.a = 3 AND y.b = 4)",
            "SELECT x.a, y.b FROM x POSITIONAL JOIN (SELECT b FROM y WHERE b = 3) AS y",
            "SELECT x.a, y.b FROM (SELECT a FROM x WHERE a = 2) AS x POSITIONAL JOIN y",
            "WITH s AS (SELECT b FROM y WHERE b = 3) SELECT x.a, s.b FROM x POSITIONAL JOIN s",
            "WITH s AS (SELECT a FROM x WHERE a = 2) SELECT s.a, y.b FROM s POSITIONAL JOIN y",
            "SELECT y.b, x.v FROM y POSITIONAL JOIN (SELECT COALESCE(a, 0) AS v FROM x) AS x",
            "SELECT x.v, y.b FROM (SELECT COALESCE(a, 0) AS v FROM x) AS x POSITIONAL JOIN y",
            "SELECT x.a, y.b FROM x POSITIONAL JOIN (SELECT b FROM y ORDER BY b DESC) AS y",
            "SELECT z.b FROM z POSITIONAL JOIN (SELECT 1 AS a) AS x",
            "SELECT x.a, y.b FROM ((SELECT a FROM x WHERE a = 2) AS x POSITIONAL JOIN y)",
            "SELECT x.a, y.b FROM (x POSITIONAL JOIN (SELECT b FROM y WHERE b = 3) AS y)",
            "WITH s AS (SELECT a FROM x WHERE a = 2) SELECT s.a, y.b FROM (s POSITIONAL JOIN y)",
            "SELECT x.a, y.b FROM (x POSITIONAL JOIN y) JOIN y AS z ON x.a = z.b WHERE y.b = 3",
            "SELECT x.a, y.b FROM (x POSITIONAL JOIN y) JOIN y AS z ON x.a = z.b "
            "WHERE (x.a = 2 AND y.b = 3) OR (x.a = 3 AND y.b = 4)",
            "SELECT x.a, y.b FROM (x ASOF JOIN y ON x.a >= y.b) "
            "JOIN y AS z ON x.a = z.b WHERE y.b = 2",
            "SELECT x.a, w.d FROM x JOIN y ON x.a = y.b "
            "AND y.b IN (SELECT z.b FROM y AS z WHERE z.b = 3) POSITIONAL JOIN w",
            "SELECT x.a, w.d FROM x JOIN y ON x.a = y.b "
            "AND y.b IN (SELECT z.b FROM y AS z WHERE z.b > 100) POSITIONAL JOIN w",
            "SELECT x.a, w.d FROM x JOIN y ON x.a = y.b "
            "AND y.b = ANY (SELECT z.b FROM y AS z WHERE z.b = 3) POSITIONAL JOIN w",
            "SELECT x.a, w.d FROM x JOIN y ON x.a = y.b "
            "AND y.b = ANY (SELECT z.b FROM y AS z WHERE z.b > 100) POSITIONAL JOIN w",
        ):
            with self.subTest(sql=sql):
                optimized = optimizer.optimize(sql, schema=self.schema, dialect="duckdb")
                self.assertCountEqual(
                    self.conn.execute(sql).fetchall(),
                    self.conn.execute(optimized.sql("duckdb")).fetchall(),
                )

    def test_pushdown_dnf_many_predicates(self):
        n = 50
        condition = " OR ".join(f"(x.a = {i:03d} AND x.b = {i:03d})" for i in range(n))
        sql = f"SELECT x.a FROM (SELECT * FROM x) AS x WHERE {condition}"
        with patch.object(exp, "column_table_names", wraps=exp.column_table_names) as table_names:
            optimized = optimizer.pushdown_predicates.pushdown_predicates(parse_one(sql))

        # Allow linear scans of both the outer and pushed-down predicates.
        self.assertLessEqual(table_names.call_count, 4 * n)
        self.assertEqual(
            optimized.sql(),
            f"SELECT x.a FROM (SELECT * FROM x WHERE {condition}) AS x WHERE {condition}",
        )

    def test_expand_alias_refs(self):
        # check negative integer literal as group by column
        self.assertEqual(
            optimizer.optimize("SELECT -99 AS e GROUP BY e").sql(),
            'SELECT -99 AS "e" GROUP BY 1',
        )

        self.assertEqual(
            optimizer.optimize(
                "SELECT a + 1 AS d, d + 1 AS e FROM x WHERE e > 1 GROUP BY e",
                schema={"x": {"a": "INT"}},
            ).sql(),
            'SELECT "x"."a" + 1 AS "d", "x"."a" + 1 + 1 AS "e" FROM "x" AS "x" WHERE ("x"."a" + 2) > 1 GROUP BY "x"."a" + 1 + 1',
        )

        unused_schema = {"l": {"c": "int"}}
        self.assertEqual(
            optimizer.qualify_columns.qualify_columns(
                parse_one("SELECT CAST(x AS INT) AS y FROM z AS z"),
                schema=unused_schema,
            ).sql(),
            "SELECT CAST(x AS INT) AS y FROM z AS z",
        )

        # BigQuery expands overlapping alias only for GROUP BY + HAVING
        sql = "WITH data AS (SELECT 1 AS id, 2 AS my_id, 'a' AS name, 'b' AS full_name) SELECT id AS my_id, CONCAT(id, name) AS full_name FROM data WHERE my_id = 1 GROUP BY my_id, full_name HAVING my_id = 1"
        self.assertEqual(
            optimizer.qualify_columns.qualify_columns(
                parse_one(sql, dialect="bigquery"),
                schema=MappingSchema(schema=unused_schema, dialect="bigquery"),
            ).sql(),
            "WITH data AS (SELECT 1 AS id, 2 AS my_id, 'a' AS name, 'b' AS full_name) SELECT data.id AS my_id, CONCAT(data.id, data.name) AS full_name FROM data WHERE data.my_id = 1 GROUP BY data.id, CONCAT(data.id, data.name) HAVING data.id = 1",
        )

        # Clickhouse expands overlapping alias across the entire query
        self.assertEqual(
            optimizer.qualify_columns.qualify_columns(
                parse_one(sql, dialect="clickhouse"),
                schema=MappingSchema(schema=unused_schema, dialect="clickhouse"),
            ).sql(),
            "WITH data AS (SELECT 1 AS id, 2 AS my_id, 'a' AS name, 'b' AS full_name) SELECT data.id AS my_id, CONCAT(data.id, data.name) AS full_name FROM data WHERE data.id = 1 GROUP BY data.id, CONCAT(data.id, data.name) HAVING data.id = 1",
        )

        # Edge case: BigQuery shouldn't expand aliases in complex expressions
        sql = "WITH data AS (SELECT 1 AS id) SELECT FUNC(id) AS id FROM data GROUP BY FUNC(id)"
        self.assertEqual(
            optimizer.qualify_columns.qualify_columns(
                parse_one(sql, dialect="bigquery"),
                schema=MappingSchema(schema=unused_schema, dialect="bigquery"),
            ).sql(),
            "WITH data AS (SELECT 1 AS id) SELECT FUNC(data.id) AS id FROM data GROUP BY FUNC(data.id)",
        )

        sql = "SELECT x.a, max(x.b) as x FROM x AS x GROUP BY 1 HAVING x > 1"
        self.assertEqual(
            optimizer.qualify_columns.qualify_columns(
                parse_one(sql, dialect="bigquery"),
                schema=MappingSchema(schema=unused_schema, dialect="bigquery"),
            ).sql(),
            "SELECT x.a AS a, MAX(x.b) AS x FROM x AS x GROUP BY 1 HAVING x > 1",
        )

    def test_projection_alias_flags(self):
        dialect = sqlglot.Dialect.get_or_raise("clickhouse")
        schema = {"t": {"x": "INT", "src": "INT", "s": "Tuple(f Int32)", "obj": "Tuple(f Int32)"}}
        sql = "SELECT src * 2 AS derived, t.x AS src, t.s AS obj FROM t WHERE obj.f > 0"
        for forward, dotted, src, obj in ((True, False, "x", "obj"), (False, True, "src", "s")):
            with (
                self.subTest(forward=forward, dotted=dotted),
                patch.multiple(
                    dialect,
                    SUPPORTS_FORWARD_ALIAS_REFS=forward,
                    PREFER_PROJECTION_ALIASES_IN_DOT_PATHS=dotted,
                ),
            ):
                qualified = qualify(
                    parse_one(sql, dialect), schema=schema, dialect=dialect, identify=False
                )
                self.assertEqual(
                    qualified.sql(dialect),
                    f"SELECT t.{src} * 2 AS derived, t.x AS src, t.s AS obj FROM t AS t WHERE t.{obj}.f > 0",
                )

    def test_optimize_joins(self):
        self.check_file(
            "optimize_joins",
            optimizer.optimize_joins.optimize_joins,
        )

    def test_optimize_positional_joins(self):
        for dialect, kind in (("clickhouse", "PASTE"), ("duckdb", "POSITIONAL")):
            for sql in (
                f"SELECT * FROM x {kind} JOIN y",
                f"SELECT * FROM x {kind} JOIN y JOIN z ON x.a = z.a AND y.a = z.a",
                f"SELECT * FROM x JOIN z ON x.a = z.a AND z.a = 2 {kind} JOIN y",
            ):
                for rule in (
                    optimizer.optimize_joins.optimize_joins,
                    optimizer.optimize_joins.reorder_joins,
                ):
                    with self.subTest(sql=sql, rule=rule.__name__):
                        expression = parse_one(sql, dialect=dialect)
                        self.assertEqual(rule(expression.copy()), expression)

    def test_optimize_match_selecting_joins(self):
        for dialect, kind, condition in (
            ("duckdb", "ASOF", "x.a >= y.b"),
            ("clickhouse", "ASOF", "x.a >= y.b AND x.b = y.c"),
            ("clickhouse", "ANY", "x.a = y.b"),
        ):
            for sql in (
                f"SELECT x.a, y.b FROM x CROSS JOIN z {kind} JOIN y ON {condition} AND z.c = y.c",
                f"SELECT x.a, y.b FROM x JOIN z ON x.a = z.b {kind} JOIN y ON {condition}",
            ):
                for rule in (
                    optimizer.optimize_joins.optimize_joins,
                    optimizer.optimize_joins.reorder_joins,
                ):
                    with self.subTest(sql=sql, dialect=dialect, rule=rule.__name__):
                        expression = parse_one(sql, dialect=dialect)
                        self.assertEqual(rule(expression.copy()), expression)

    def test_optimize_snowflake_asof_without_on(self):
        expression = parse_one(
            "SELECT x.a, y.b FROM x ASOF JOIN y MATCH_CONDITION (x.a >= y.b)",
            dialect="snowflake",
        )
        self.assertEqual(optimizer.optimize_joins.optimize_joins(expression.copy()), expression)
        optimized = optimizer.optimize(expression, schema=self.schema, dialect="snowflake")
        self.assertIsNone(optimized.find(exp.Join).args.get("on"))
        self.assertCountEqual(
            self.conn.execute(expression.sql("duckdb")).fetchall(),
            self.conn.execute(optimized.sql("duckdb")).fetchall(),
        )

    def test_nearest_joins(self):
        for sql in (
            "SELECT a.id, b.id FROM a JOIN b NEAREST 1 BY DISTANCE ABS(a.id - b.id)",
            "SELECT a.id, b.id FROM a LEFT JOIN b NEAREST 1 BY DISTANCE ABS(a.id - b.id)",
            "SELECT a.id, b.id FROM a JOIN b NEAREST 1 BY DISTANCE ABS(a.id - b.id) "
            "JOIN c ON a.id = c.id AND b.id = c.id WHERE b.id > 1",
            "SELECT a.id, b.id FROM a JOIN (SELECT id FROM b WHERE id > 1) AS b "
            "NEAREST 1 BY DISTANCE ABS(a.id - b.id)",
            "SELECT a.id FROM a JOIN (SELECT 1 AS id) AS b NEAREST 1 BY DISTANCE ABS(a.id)",
            "SELECT a.id, b.id FROM (SELECT id FROM a WHERE id > 1) AS a "
            "JOIN b APPROX NEAREST 2 BY SIMILARITY a.id * b.id WHERE b.id > 1",
        ):
            for rule in (
                optimizer.optimize_joins.optimize_joins,
                optimizer.pushdown_predicates.pushdown_predicates,
                optimizer.eliminate_joins.eliminate_joins,
                optimizer.merge_subqueries.merge_subqueries,
            ):
                with self.subTest(sql=sql, rule=rule.__name__):
                    expression = parse_one(sql, dialect="duckdb")
                    self.assertEqual(rule(expression.copy()), expression)

    def test_eliminate_joins(self):
        self.check_file(
            "eliminate_joins",
            optimizer.eliminate_joins.eliminate_joins,
            pretty=True,
        )

        positional_sql = "SELECT empty_x.a FROM (SELECT x.a FROM x WHERE FALSE) AS empty_x POSITIONAL JOIN (SELECT 1 AS b) AS y"
        optimized_positional = optimizer.eliminate_joins.eliminate_joins(
            parse_one(positional_sql, read="duckdb")
        ).sql("duckdb")
        self.assertEqual(optimized_positional, positional_sql)
        self.assertEqual(self.conn.execute(optimized_positional).fetchall(), [(None,)])

    def test_eliminate_positional_joins(self):
        for dialect, kind in (("duckdb", "POSITIONAL"), ("clickhouse", "PASTE")):
            for source in ("SELECT 1 AS b", "SELECT COUNT(*) AS b FROM y"):
                sql = f"SELECT x.a FROM x {kind} JOIN ({source}) AS y"
                with self.subTest(sql=sql):
                    expression = parse_one(sql, dialect=dialect)
                    self.assertEqual(
                        optimizer.eliminate_joins.eliminate_joins(expression.copy()), expression
                    )

    def test_eliminate_ctes(self):
        self.check_file(
            "eliminate_ctes",
            optimizer.eliminate_ctes.eliminate_ctes,
            pretty=True,
        )

    def test_table_argument_sources(self):
        call = "SELECT * FROM ML.VALIDATE_DATA_DRIFT(TABLE t, TABLE t) AS t"
        sql = f"WITH t AS (SELECT 1 AS x) {call}"
        query = parse_one(sql, dialect="bigquery")
        scope = build_scope(query)
        self.assertEqual(list(scope.selected_sources), ["t"])
        self.assertIsInstance(scope.selected_sources["t"][1], exp.Table)
        self.assertFalse(scope.subquery_scopes)
        self.assertEqual(scope.ref_count()[id(scope.cte_sources["t"])], 2)
        self.assertEqual(optimizer.eliminate_ctes.eliminate_ctes(query.copy()), query)

        query = parse_one(
            f"WITH t AS (SELECT 1 AS x), unused AS ({call}) SELECT 1", dialect="bigquery"
        )
        self.assertEqual(optimizer.eliminate_ctes.eliminate_ctes(query), exp.select("1"))

        query = parse_one(
            "WITH t AS (SELECT 1 AS x) SELECT * FROM ML.DESCRIBE_DATA(TABLE ds.t) AS t",
            dialect="bigquery",
        )
        self.assertFalse(optimizer.eliminate_ctes.eliminate_ctes(query).ctes)

        query = optimizer.optimize(
            "WITH t AS (SELECT x, y FROM src) "
            "SELECT t.x, f.name FROM t CROSS JOIN ML.DESCRIBE_DATA(TABLE t) AS f",
            schema={"src": {"x": "INT", "y": "INT"}},
            dialect="bigquery",
        )
        self.assertEqual(query.ctes[0].this.named_selects, ["x", "y"])

        query = parse_one(
            "SELECT * FROM (WITH t AS (SELECT 1 AS x), t_2 AS (SELECT 2 AS x) "
            "SELECT * FROM ML.VALIDATE_DATA_DRIFT(TABLE t, TABLE t_2)) AS a "
            "CROSS JOIN ML.DESCRIBE_DATA(TABLE t) AS b",
            dialect="bigquery",
        )
        self.assertEqual(
            optimizer.eliminate_subqueries.eliminate_subqueries(query).sql("bigquery"),
            "WITH t_2 AS (SELECT 1 AS x), t_2_2 AS (SELECT 2 AS x), "
            "a AS (SELECT * FROM ML.VALIDATE_DATA_DRIFT(TABLE t_2, TABLE t_2_2)) "
            "SELECT * FROM a AS a CROSS JOIN ML.DESCRIBE_DATA(TABLE t) AS b",
        )

    def test_journal(self):
        journal = []

        expression = parse_one("SELECT a, b FROM x")
        record(journal, expression, "expressions")
        expression.set("expressions", [expression.expressions[0]])
        self.assertEqual(expression.sql(), "SELECT a FROM x")

        revert(journal)
        self.assertEqual(expression.sql(), "SELECT a, b FROM x")
        self.assertEqual(journal, [])

        for i, selection in enumerate(expression.expressions):
            self.assertIs(selection.parent, expression)
            self.assertEqual(selection.arg_key, "expressions")
            self.assertEqual(selection.index, i)

        # Removing the last CTE pops the entire WITH clause
        sql = "WITH y AS (SELECT a FROM x) SELECT a FROM z"
        expression = parse_one(sql)
        optimizer.eliminate_ctes.eliminate_ctes(expression, journal=journal)
        self.assertEqual(expression.sql(), "SELECT a FROM z")

        revert(journal)
        self.assertEqual(expression.sql(), sql)

        # The WITH clause survives when other CTEs remain
        sql = "WITH y AS (SELECT a FROM x), z AS (SELECT b FROM x) SELECT b FROM z"
        expression = parse_one(sql)
        optimizer.eliminate_ctes.eliminate_ctes(expression, journal=journal)
        self.assertEqual(expression.sql(), "WITH z AS (SELECT b FROM x) SELECT b FROM z")

        revert(journal)
        self.assertEqual(expression.sql(), sql)

        # Chained removals record the same WITH clause multiple times
        sql = "WITH y AS (SELECT a FROM x), z AS (SELECT a FROM y) SELECT 1 AS c"
        expression = parse_one(sql)
        optimizer.eliminate_ctes.eliminate_ctes(expression, journal=journal)
        self.assertEqual(expression.sql(), "SELECT 1 AS c")

        revert(journal)
        self.assertEqual(expression.sql(), sql)

        expression = optimizer.qualify.qualify(
            parse_one("SELECT a FROM (SELECT a, b FROM x) AS t"),
            schema=self.schema,
            identify=False,
        )
        sql = expression.sql()
        optimizer.pushdown_projections.pushdown_projections(expression, journal=journal)
        self.assertEqual(
            expression.sql(), "SELECT t.a AS a FROM (SELECT x.a AS a FROM x AS x) AS t"
        )

        revert(journal)
        self.assertEqual(expression.sql(), sql)

        expression = optimizer.qualify.qualify(
            parse_one(
                """
                WITH x AS (
                  SELECT z, 0 AS c, SUM(d) AS s
                  FROM t
                  GROUP BY z, 2, 2
                )
                SELECT c, s FROM x
                """,
                dialect="duckdb",
            ),
            dialect="duckdb",
            identify=False,
            schema={"t": {"z": "INT", "d": "INT"}},
        )
        original = expression.copy()
        optimizer.pushdown_projections.pushdown_projections(expression, journal=journal)
        group = expression.find(exp.CTE).this.args["group"]
        self.assertEqual([e.sql() for e in group.expressions], ["t.z", "1", "1"])

        revert(journal)
        self.assertEqual(expression, original)

    @patch("sqlglot.generator.logger")
    def test_merge_subqueries(self, logger):
        optimize = partial(
            optimizer.optimize,
            rules=[
                optimizer.qualify_tables.qualify_tables,
                optimizer.qualify_columns.qualify_columns,
                optimizer.merge_subqueries.merge_subqueries,
            ],
        )

        self.check_file("merge_subqueries", optimize, execute=True, schema=self.schema)

    def test_merge_positional_join_inputs(self):
        for dialect, kind in (("duckdb", "POSITIONAL"), ("clickhouse", "PASTE")):
            for sql in (
                f"SELECT x.a, y.b FROM x {kind} JOIN (SELECT b FROM y WHERE b = 3) AS y",
                f"SELECT x.a, y.b FROM (SELECT a FROM x WHERE a = 2) AS x {kind} JOIN y",
                f"WITH s AS (SELECT b FROM y WHERE b = 3) SELECT x.a, s.b FROM x {kind} JOIN s",
                f"WITH s AS (SELECT a FROM x WHERE a = 2) SELECT s.a, y.b FROM s {kind} JOIN y",
                f"SELECT x.a, y.v FROM x {kind} JOIN (SELECT COALESCE(b, 0) AS v FROM y) AS y",
                f"SELECT x.v, y.b FROM (SELECT COALESCE(a, 0) AS v FROM x) AS x {kind} JOIN y",
                f"SELECT x.a, y.b FROM x {kind} JOIN (SELECT b FROM y ORDER BY b DESC) AS y",
            ):
                with self.subTest(sql=sql):
                    expression = parse_one(sql, dialect=dialect)
                    self.assertEqual(
                        optimizer.merge_subqueries.merge_subqueries(expression.copy()), expression
                    )

    def test_merge_any_join_inputs(self):
        schema = {"x": {"id": "INT", "val": "INT"}, "y": {"id": "INT", "val": "INT"}}
        for sql in (
            "SELECT x.id, s.v FROM x LEFT ANY JOIN (SELECT id, val + 1 AS v FROM y) AS s "
            "ON x.id = s.id",
            "WITH s AS (SELECT id, val + 1 AS v FROM y) "
            "SELECT x.id, s.v FROM x LEFT ANY JOIN s ON x.id = s.id",
            "SELECT s.v, y.id FROM (SELECT id, val + 1 AS v FROM x) AS s "
            "RIGHT ANY JOIN y ON s.id = y.id",
        ):
            with self.subTest(sql=sql):
                expression = qualify(
                    parse_one(sql, dialect="clickhouse"), schema=schema, dialect="clickhouse"
                )
                self.assertEqual(
                    optimizer.merge_subqueries.merge_subqueries(expression.copy()), expression
                )

    def test_merge_asof_join_inputs(self):
        schema = {"x": {"id": "INT", "ts": "INT"}, "y": {"id": "INT", "ts": "INT", "val": "INT"}}
        with duckdb.connect() as connection:
            connection.execute(
                "CREATE TABLE x (id INT, ts INT); INSERT INTO x VALUES (1, 20), (2, 20); "
                "CREATE TABLE y (id INT, ts INT, val INT); "
                "INSERT INTO y VALUES (1, 10, 100), (1, 15, 5)"
            )
            for dialect in ("duckdb", "clickhouse", "snowflake"):
                condition = (
                    "MATCH_CONDITION (x.ts >= s.ts) ON x.id = s.id"
                    if dialect == "snowflake"
                    else "ON x.id = s.id AND x.ts >= s.ts"
                )
                for subquery in (
                    "SELECT id, ts, val FROM y WHERE val > 10",
                    "SELECT id, ts, COALESCE(val, 0) AS val FROM y",
                ):
                    for sql in (
                        f"SELECT x.id, s.val FROM x ASOF JOIN ({subquery}) AS s {condition}",
                        f"WITH s AS ({subquery}) SELECT x.id, s.val FROM x ASOF JOIN s {condition}",
                    ):
                        with self.subTest(sql=sql, dialect=dialect):
                            expression = qualify(
                                parse_one(sql, dialect=dialect), schema=schema, dialect=dialect
                            )
                            self.assertEqual(
                                optimizer.merge_subqueries.merge_subqueries(expression.copy()),
                                expression,
                            )
                            optimized = optimizer.optimize(
                                expression, schema=schema, dialect=dialect
                            )
                            self.assertCountEqual(
                                connection.execute(expression.sql("duckdb")).fetchall(),
                                connection.execute(optimized.sql("duckdb")).fetchall(),
                            )

    def test_merge_subqueries_match(self):
        sql = (
            "SELECT x.a, q.c FROM x LEFT JOIN "
            "(SELECT y.b, y.c MATCH 'hit' AS c FROM y) AS q ON x.a = q.b ORDER BY x.a"
        )
        optimized = optimizer.optimize(
            sql, schema={"x": {"a": "INT"}, "y": {"b": "INT", "c": "TEXT"}}, dialect="sqlite"
        )

        connection = sqlite3.connect(":memory:")
        self.addCleanup(connection.close)
        connection.create_function("match", 2, lambda term, value: int(value == term))
        connection.executescript(
            "CREATE TABLE x(a INT); INSERT INTO x VALUES (1), (2); "
            "CREATE TABLE y(b INT, c TEXT); INSERT INTO y VALUES (1, 'hit');"
        )
        self.assertEqual(connection.execute(sql).fetchall(), [(1, 1), (2, None)])
        self.assertEqual(
            connection.execute(optimized.sql("sqlite")).fetchall(), [(1, 1), (2, None)]
        )

    def test_merge_subqueries_copy_budget(self):
        # Each CTE references its source's projection twice, so merging the whole chain would
        # double the expression at every step
        ctes = ["q0 AS (SELECT x.a AS a FROM x AS x)"] + [
            f"q{i} AS (SELECT q{i - 1}.a + q{i - 1}.a AS a FROM q{i - 1} AS q{i - 1})"
            for i in range(1, 17)
        ]
        expression = parse_one(f"WITH {', '.join(ctes)} SELECT q16.a AS a FROM q16 AS q16")
        input_size = sum(1 for _ in expression.walk())

        merged = optimizer.merge_subqueries.merge_subqueries(expression.copy())
        self.assertIsNotNone(merged.args.get("with_"))
        self.assertLess(sum(1 for _ in merged.walk()), 10 * input_size)

        # With no budget, only q16 is merged, since the outer query references it once
        merged = optimizer.merge_subqueries.merge_subqueries(
            expression.copy(), max_copy_factor=0, min_copy_budget=0
        )
        self.assertEqual(len(merged.args["with_"].expressions), 16)

        # A None factor disables the budget, so everything is merged despite the zero minimum
        short_chain = parse_one(f"WITH {', '.join(ctes[:5])} SELECT q4.a AS a FROM q4 AS q4")
        merged = optimizer.merge_subqueries.merge_subqueries(
            short_chain, max_copy_factor=None, min_copy_budget=0
        )
        self.assertIsNone(merged.args.get("with_"))

    def test_eliminate_subqueries(self):
        self.check_file("eliminate_subqueries", optimizer.eliminate_subqueries.eliminate_subqueries)

    def test_canonicalize_internal_names(self):
        schema = {
            **self.schema,
            "jtbl": {"j": "JSON"},
            "pvt": {"c": "TEXT", "v": "INT"},
        }

        self.check_file(
            "canonicalize_internal_names",
            qualify_then_canonicalize,
            schema=schema,
            catalog="c",
            db="db",
        )

        # Physical table identity is part of the data contract: reading the same columns
        # from a different table is a real change and must produce a different canonical form.
        # (Tables are assumed to be qualified with catalog.db.table; an unqualified table
        # name is treated as an internal handle and canonicalized, like a CTE reference.)
        canon_a = qualify_then_canonicalize(
            parse_one("SELECT id, name FROM cat.db.users WHERE id > 5"),
            schema={"cat": {"db": {"users": {"id": "INT", "name": "TEXT"}}}},
        )
        canon_diff_table = qualify_then_canonicalize(
            parse_one("SELECT id, name FROM cat.db.employees WHERE id > 5"),
            schema={"cat": {"db": {"employees": {"id": "INT", "name": "TEXT"}}}},
        )
        self.assertNotEqual(canon_a.sql(), canon_diff_table.sql())

        # Renaming a base-table column is likewise a data-contract change and must be
        # detected even when everything else about the query shape is identical.
        canon_rename = qualify_then_canonicalize(
            parse_one("SELECT emp_id, full_name FROM cat.db.users WHERE emp_id > 5"),
            schema={"cat": {"db": {"users": {"emp_id": "INT", "full_name": "TEXT"}}}},
        )
        self.assertNotEqual(canon_a.sql(), canon_rename.sql())

        # User-chosen table alias is an internal handle with no semantic effect — the same
        # query with a different alias produces the same canonical form.
        canon_alias_a = qualify_then_canonicalize(
            parse_one("SELECT foo.id FROM users AS foo"),
            schema={"users": {"id": "INT"}},
        )
        canon_alias_b = qualify_then_canonicalize(
            parse_one("SELECT bar.id FROM users AS bar"),
            schema={"users": {"id": "INT"}},
        )
        self.assertEqual(canon_alias_a.sql(), canon_alias_b.sql())

        # Aliases on sources whose columns are never referenced are still internal
        # handles and must be canonicalized — otherwise structurally identical queries
        # would diverge purely on user-chosen names.
        canon_unref_a = qualify_then_canonicalize(
            parse_one("SELECT 1 FROM users AS foo CROSS JOIN logs AS bar"),
            schema={"users": {"id": "INT"}, "logs": {"id": "INT"}},
        )
        canon_unref_b = qualify_then_canonicalize(
            parse_one("SELECT 1 FROM users AS baz CROSS JOIN logs AS qux"),
            schema={"users": {"id": "INT"}, "logs": {"id": "INT"}},
        )
        self.assertEqual(canon_unref_a.sql(), canon_unref_b.sql())

        canon_exists_a = qualify_then_canonicalize(
            parse_one("SELECT 1 FROM t WHERE EXISTS(SELECT 1 FROM s AS abc)"),
            schema={"t": {"id": "INT"}, "s": {"id": "INT"}},
        )
        canon_exists_b = qualify_then_canonicalize(
            parse_one("SELECT 1 FROM t WHERE EXISTS(SELECT 1 FROM s AS xyz)"),
            schema={"t": {"id": "INT"}, "s": {"id": "INT"}},
        )
        self.assertEqual(canon_exists_a.sql(), canon_exists_b.sql())

        # Physical table identity is preserved for real tables (only the alias is
        # canonicalized); base-table column names and top-level output aliases are
        # preserved because they're part of the query's outward data contract.
        canon = qualify_then_canonicalize(
            parse_one("SELECT a FROM x"),
            schema={"x": {"a": "INT"}},
            db="mydb",
            catalog="cat",
        )
        self.assertEqual(canon.sql(), 'SELECT "_t0"."a" AS "a" FROM "cat"."mydb"."x" AS "_t0"')

        # Top-level output alias is part of the contract — renaming it changes the
        # canonical form even though the underlying data is identical.
        canon_named = qualify_then_canonicalize(
            parse_one("SELECT a AS alpha FROM x"), schema={"x": {"a": "INT"}}
        )
        canon_renamed = qualify_then_canonicalize(
            parse_one("SELECT a AS beta FROM x"), schema={"x": {"a": "INT"}}
        )
        self.assertNotEqual(canon_named.sql(), canon_renamed.sql())

        # Internal alias inside a CTE is self-consistent (the outer query must use the
        # same name for the rename to be valid SQL), so renaming it with the top-level
        # contract name held constant must not change the canonical form.
        canon_inner_a = qualify_then_canonicalize(
            parse_one("WITH t AS (SELECT a AS foo FROM x) SELECT foo AS result FROM t"),
            schema={"x": {"a": "INT"}},
        )
        canon_inner_b = qualify_then_canonicalize(
            parse_one("WITH t AS (SELECT a AS bar FROM x) SELECT bar AS result FROM t"),
            schema={"x": {"a": "INT"}},
        )
        self.assertEqual(canon_inner_a.sql(), canon_inner_b.sql())

        # Changing which base-table column a CTE reads must be detected as a real
        # change even when the outer query is byte-for-byte identical (the CTE
        # internally aliases the column so the outer reference name doesn't move).
        canon_cte_col_a = qualify_then_canonicalize(
            parse_one("WITH t AS (SELECT a AS x FROM src) SELECT x FROM t"),
            schema={"src": {"a": "INT", "b": "INT"}},
        )
        canon_cte_col_b = qualify_then_canonicalize(
            parse_one("WITH t AS (SELECT b AS x FROM src) SELECT x FROM t"),
            schema={"src": {"a": "INT", "b": "INT"}},
        )
        self.assertNotEqual(canon_cte_col_a.sql(), canon_cte_col_b.sql())

        # VALUES as a set operation operand, e.g. in ASTs built programmatically; the compiled
        # left/right accessors raise a TypeError for such non-Query operands
        self.assertEqual(
            qualify_then_canonicalize(exp.select("1").union("VALUES (2)")).sql(),
            'SELECT 1 AS "1" UNION VALUES (2)',
        )
        by_name_union = exp.Union(
            this=exp.select(exp.alias_("1", "c")),
            expression=parse_one("VALUES (2)"),
            distinct=False,
            by_name=True,
        )
        self.assertEqual(
            qualify_then_canonicalize(by_name_union).sql(),
            'SELECT 1 AS "c" UNION ALL BY NAME VALUES (2)',
        )

        # For parsed SQL, VALUES operands are instead wrapped in selects and canonicalized
        self.assertEqual(
            qualify_then_canonicalize(parse_one("VALUES (1) UNION ALL SELECT 2")).sql(),
            'SELECT "_t0"."_c0" AS "_col_0" FROM (VALUES (1)) AS "_t0"("_c0") UNION ALL SELECT 2 AS "_c1"',
        )

        # UNION BY NAME: different column-name sets must produce different canonical forms
        # (two branches share no column name => NULL-padded) vs (both share "a" => unified)
        schema_ux = {"x": {"a": "INT"}, "y": {"a": "INT", "b": "INT"}}
        canon_match = qualify_then_canonicalize(
            parse_one("SELECT a FROM x UNION BY NAME SELECT a FROM y", dialect="duckdb"),
            schema=schema_ux,
            dialect="duckdb",
        ).sql(dialect="duckdb")
        canon_diff = qualify_then_canonicalize(
            parse_one("SELECT a FROM x UNION BY NAME SELECT b FROM y", dialect="duckdb"),
            schema=schema_ux,
            dialect="duckdb",
        ).sql(dialect="duckdb")
        self.assertNotEqual(canon_match, canon_diff)

        # UNION BY NAME with a nested rhs: swapping the source column inside the nested
        # branch must still be caught as a data-contract change.
        schema_nested = {
            "x": {"a": "INT"},
            "y": {"b": "INT"},
            "z": {"c": "INT", "d": "INT"},
        }
        canon_nested_a = qualify_then_canonicalize(
            parse_one(
                "SELECT a + 1 AS shared FROM x UNION BY NAME "
                "(SELECT b AS shared FROM y UNION BY NAME SELECT c AS shared FROM z)",
                dialect="duckdb",
            ),
            schema=schema_nested,
            dialect="duckdb",
        ).sql(dialect="duckdb")
        canon_nested_b = qualify_then_canonicalize(
            parse_one(
                "SELECT a + 1 AS shared FROM x UNION BY NAME "
                "(SELECT b AS shared FROM y UNION BY NAME SELECT d AS shared FROM z)",
                dialect="duckdb",
            ),
            schema=schema_nested,
            dialect="duckdb",
        ).sql(dialect="duckdb")
        self.assertNotEqual(canon_nested_a, canon_nested_b)

        # Case-folding semantics: in case-insensitive dialects (e.g. postgres, lowercase-folding)
        # unquoted `a` and quoted `"a"` refer to the same column and must match.
        pg_schema = {"x": {"a": "INT", "b": "INT"}}
        canon_pg_a = qualify_then_canonicalize(
            parse_one("SELECT a FROM x", dialect="postgres"), schema=pg_schema, dialect="postgres"
        ).sql(dialect="postgres")
        canon_pg_qa = qualify_then_canonicalize(
            parse_one('SELECT "a" FROM x', dialect="postgres"), schema=pg_schema, dialect="postgres"
        ).sql(dialect="postgres")
        self.assertEqual(canon_pg_a, canon_pg_qa)

        # In Snowflake (upper-folding), unquoted `a` becomes `A`, while quoted `"a"` stays
        # lowercase — they reference *different* columns. The generated alias for the quoted
        # column keeps its exact spelling, since folding it would re-case-fold `a` back to `A`.
        sf_schema = {"X": {"A": "INT", '"a"': "INT"}}
        canon_sf = qualify_then_canonicalize(
            parse_one('SELECT a, "a" FROM x', dialect="snowflake"),
            schema=sf_schema,
            dialect="snowflake",
        ).sql(dialect="snowflake")
        self.assertEqual(
            canon_sf,
            'SELECT "_t0"."A" AS "A", "_t0"."a" AS "a" FROM "_t0" AS "_t0"',
        )

        # But unquoted `A` and quoted `"A"` reference the same column — they must coalesce
        # to the same canonical form.
        sf_schema2 = {"X": {"A": "INT"}}
        canon_sf2 = qualify_then_canonicalize(
            parse_one('SELECT A, "A" FROM x', dialect="snowflake"),
            schema=sf_schema2,
            dialect="snowflake",
        ).sql(dialect="snowflake")
        self.assertEqual(canon_sf2, 'SELECT "_t0"."A" AS "A", "_t0"."A" AS "A" FROM "_t0" AS "_t0"')

        # Multiple references to the same source within a single scope (self-join on a
        # CTE) must produce distinct per-reference aliases. Forcing each Table.alias to
        # match the source's canonical name collapses both into `_tN AS _tN` and breaks
        # downstream consumers (lineage's Scope.selected_sources raises "Alias already
        # used"); column qualifiers like `x.foo` and `y.foo` also collapse to identical
        # AST nodes, losing the distinction between the two references.
        cte_self_join_schema = {"src": {"foo": "INT", "bar": "INT"}}
        canon_self_join = qualify_then_canonicalize(
            parse_one(
                "WITH t AS (SELECT * FROM src) "
                "SELECT x.foo AS l, y.bar AS r FROM t AS x JOIN t AS y ON x.foo = y.foo"
            ),
            schema=cte_self_join_schema,
        )
        self.assertEqual(
            canon_self_join.sql(),
            'WITH "_t1" AS (SELECT "_t0"."foo" AS "_c0", "_t0"."bar" AS "_c1" FROM "_t0" AS "_t0") '
            'SELECT "_t2"."_c0" AS "l", "_t3"."_c1" AS "r" '
            'FROM "_t1" AS "_t2" JOIN "_t1" AS "_t3" ON "_t2"."_c0" = "_t3"."_c0"',
        )

        # Three references to the same CTE: each gets its own alias from the global
        # `_tN` sequence, and column refs are correctly disambiguated per reference.
        canon_triple = qualify_then_canonicalize(
            parse_one(
                "WITH t AS (SELECT * FROM src) "
                "SELECT a.foo, b.foo, c.foo FROM t AS a "
                "JOIN t AS b ON a.foo = b.foo "
                "JOIN t AS c ON b.foo = c.foo"
            ),
            schema=cte_self_join_schema,
        )
        # Re-walking the canonicalized AST must succeed (this is exactly what lineage
        # does when computing Scope.selected_sources, and where the bug surfaced).
        # selected_sources on the outer scope must contain three distinct entries —
        # one per Table reference — even though they all back the same CTE source.
        canon_triple_scope = build_scope(canon_triple)
        assert canon_triple_scope is not None
        outer_table_aliases = [t.alias for t in canon_triple_scope.tables]
        self.assertEqual(len(set(outer_table_aliases)), 3, outer_table_aliases)
        self.assertEqual(len(canon_triple_scope.selected_sources), 3)

        # test UNNEST whose element type is unresolved after qualify must not crash:
        # the heuristic reads the element type and has to tolerate a missing one.
        canon_unnest = qualify_then_canonicalize(
            parse_one("SELECT v FROM t, UNNEST(t.arr) AS v(v)", dialect="duckdb"),
            schema={"t": {"arr": "ARRAY<INT>"}},
            dialect="duckdb",
        )
        self.assertEqual(
            canon_unnest.sql(dialect="duckdb"),
            'SELECT "_t1"."_c0" AS "v" FROM "_t0" AS "_t0" JOIN UNNEST("_t0"."arr") AS "_t1"("_c0") ON TRUE',
        )

    def test_canonicalize(self):
        optimize = partial(
            optimizer.optimize,
            rules=[
                optimizer.qualify.qualify,
                optimizer.qualify_columns.quote_identifiers,
                annotate_types,
                optimizer.canonicalize.canonicalize,
            ],
        )
        self.check_file("canonicalize", optimize, schema=self.schema)

        # In T-SQL and Redshift, SELECT a + b can produce a NULL, so we can't transpile it
        # into a CONCAT in Postgres, because that coalesces NULL values with empty strings
        ast = optimize(
            "SELECT CAST(a AS TEXT) + CAST(b AS TEXT) FROM t",
            dialect="tsql",
            schema={"t": {"a": "TEXT", "b": "TEXT"}},
        )
        self.assertEqual(
            ast.sql("postgres"),
            'SELECT ("t"."a") || ("t"."b") AS "_col_0" FROM "t" AS "t"',
        )

        # DateDiff args without inferred types should not crash _coerce_datediff_args.
        # Callers that run canonicalize without annotate_types (or whose args fall outside
        # the schema) used to hit AttributeError: 'NoneType' object has no attribute 'this'.
        self.assertEqual(
            optimizer.canonicalize.canonicalize(parse_one("SELECT DATEDIFF(a, b) FROM t")).sql(),
            "SELECT DATEDIFF(CAST(a AS DATETIME), CAST(b AS DATETIME)) FROM t",
        )

    def test_tpch(self):
        self.check_file("tpc-h/tpc-h", optimizer.optimize, schema=TPCH_SCHEMA, pretty=True)

    def test_tpcds(self):
        self.check_file(
            "tpc-ds/tpc-ds", optimizer.optimize, schema=TPCDS_SCHEMA, pretty=True, execute=False
        )

    def test_file_schema(self):
        self.assertEqual(
            optimizer.optimize(
                "SELECT * FROM foo",
                on_qualify=lambda table: table.replace(exp.to_table("bar")),
                schema={"bar": {"a": "INT"}},
            ).sql(),
            'SELECT "bar"."a" AS "a" FROM "bar"',
        )

    def test_scope_star_rename(self):
        for star in ("*", "x.*"):
            with self.subTest(star=star):
                scope = build_scope(
                    parse_one(
                        f"SELECT b AS plain_b, {star} REPLACE(b * 2 AS b) RENAME(b AS new_b) FROM x"
                    )
                )
                self.assertEqual(scope.columns, [exp.column("b"), exp.column("b")])

    def test_scope(self):
        ast = parse_one("SELECT IF(a IN UNNEST(b), 1, 0) AS c FROM t", dialect="bigquery")
        self.assertEqual(build_scope(ast).columns, [exp.column("a"), exp.column("b")])

        ast = parse_one(
            "SELECT a FROM x WHERE a IN UNNEST((SELECT ARRAY_AGG(b) FROM y))", dialect="bigquery"
        )
        self.assertEqual(
            [[table.name for table in scope.tables] for scope in traverse_scope(ast)],
            [["y"], ["x"]],
        )

        many_unions = parse_one(" UNION ALL ".join(["SELECT x FROM t"] * 10000))
        scopes_using_traverse = list(build_scope(many_unions).traverse())
        scopes_using_traverse_scope = traverse_scope(many_unions)
        self.assertEqual(len(scopes_using_traverse), len(scopes_using_traverse_scope))
        assert all(
            x.expression is y.expression
            for x, y in zip(scopes_using_traverse, scopes_using_traverse_scope)
        )

        # Left-to-right precedence nests one parenthesized left operand per INTERSECT
        chain = parse_one("SELECT 1" + " UNION SELECT 1 INTERSECT SELECT 1" * 1000, read="hive")
        self.assertEqual(len(list(build_scope(chain).traverse())), 4001)

        root = build_scope(parse_one("SELECT 1 UNION (SELECT 2 INTERSECT SELECT 3)"))
        self.assertEqual(
            [scope.expression.sql() for scope in root.set_operation_scopes],
            ["SELECT 1", "SELECT 2 INTERSECT SELECT 3"],
        )

        sql = """
        WITH q AS (
          SELECT x.b FROM x
        ), r AS (
          SELECT y.b FROM y
        ), z as (
          SELECT cola, colb FROM (VALUES(1, 'test')) AS tab(cola, colb)
        )
        SELECT
          r.b,
          s.b
        FROM r
        JOIN (
          SELECT y.c AS b FROM y
        ) s
        ON s.b = r.b
        WHERE s.b > (SELECT MAX(x.a) FROM x WHERE x.b = s.b)
        """
        expression = parse_one(sql)
        for scopes in traverse_scope(expression), list(build_scope(expression).traverse()):
            self.assertEqual(len(scopes), 7)
            self.assertEqual(scopes[0].expression.sql(), "SELECT x.b FROM x")
            self.assertEqual(scopes[1].expression.sql(), "SELECT y.b FROM y")
            self.assertEqual(scopes[2].expression.sql(), "(VALUES (1, 'test')) AS tab(cola, colb)")
            self.assertEqual(
                scopes[3].expression.sql(),
                "SELECT cola, colb FROM (VALUES (1, 'test')) AS tab(cola, colb)",
            )
            self.assertEqual(scopes[4].expression.sql(), "SELECT y.c AS b FROM y")
            self.assertEqual(scopes[5].expression.sql(), "SELECT MAX(x.a) FROM x WHERE x.b = s.b")
            self.assertEqual(scopes[6].expression.sql(), parse_one(sql).sql())

            self.assertEqual(set(scopes[6].sources), {"q", "z", "r", "s"})
            self.assertEqual(len(scopes[6].columns), 6)
            self.assertEqual({c.table for c in scopes[6].columns}, {"r", "s"})
            self.assertEqual(scopes[6].source_columns("q"), [])
            self.assertEqual(len(scopes[6].source_columns("r")), 2)
            self.assertEqual({c.table for c in scopes[6].source_columns("r")}, {"r"})

            self.assertEqual({c.sql() for c in scopes[-1].find_all(exp.Column)}, {"r.b", "s.b"})
            self.assertEqual(scopes[-1].find(exp.Column).sql(), "r.b")
            self.assertEqual({c.sql() for c in scopes[0].find_all(exp.Column)}, {"x.b"})

        # Check that we can walk in scope from an arbitrary node
        self.assertEqual(
            {
                node.sql()
                for node in walk_in_scope(expression.find(exp.Where))
                if isinstance(node, exp.Column)
            },
            {"s.b"},
        )

        # Check that parentheses don't introduce a new scope unless an alias is attached
        sql = "SELECT * FROM (((SELECT * FROM (t1 JOIN t2) AS t3) JOIN (SELECT * FROM t4)))"
        expression = parse_one(sql)
        for scopes in traverse_scope(expression), list(build_scope(expression).traverse()):
            self.assertEqual(len(scopes), 4)

            self.assertEqual(scopes[0].expression.sql(), "t1 CROSS JOIN t2")
            self.assertEqual(set(scopes[0].sources), {"t1", "t2"})

            self.assertEqual(scopes[1].expression.sql(), "SELECT * FROM (t1 CROSS JOIN t2) AS t3")
            self.assertEqual(set(scopes[1].sources), {"t3"})

            self.assertEqual(scopes[2].expression.sql(), "SELECT * FROM t4")
            self.assertEqual(set(scopes[2].sources), {"t4"})

            self.assertEqual(
                scopes[3].expression.sql(),
                "SELECT * FROM (((SELECT * FROM (t1 CROSS JOIN t2) AS t3) CROSS JOIN (SELECT * FROM t4)))",
            )
            self.assertEqual(set(scopes[3].sources), {""})

        inner_query = "SELECT bar FROM baz"
        for udtf in (f"UNNEST(({inner_query}))", f"LATERAL ({inner_query})"):
            sql = f"SELECT a FROM foo CROSS JOIN {udtf}"
            expression = parse_one(sql)

            for scopes in traverse_scope(expression), list(build_scope(expression).traverse()):
                self.assertEqual(len(scopes), 3)

                self.assertEqual(scopes[0].expression.sql(), inner_query)
                self.assertEqual(set(scopes[0].sources), {"baz"})

                self.assertEqual(scopes[1].expression.sql(), udtf)
                self.assertEqual(set(scopes[1].sources), {"", "foo"})  # foo is a lateral source

                self.assertEqual(scopes[2].expression.sql(), f"SELECT a FROM foo CROSS JOIN {udtf}")
                self.assertEqual(set(scopes[2].sources), {"", "foo"})

        # Check DML statement scopes
        sql = (
            "UPDATE customers SET total_spent = (SELECT 1 FROM t1) WHERE EXISTS (SELECT 1 FROM t2)"
        )
        scopes = traverse_scope(parse_one(sql))
        self.assertEqual(len(scopes), 2)
        self.assertTrue(all(scope.is_subquery for scope in scopes))

        sql = "UPDATE t1 SET x = s.x FROM (SELECT x FROM t2) AS s"
        scopes = traverse_scope(parse_one(sql))
        self.assertEqual(len(scopes), 2)
        self.assertEqual(scopes[0].expression.sql(), "SELECT x FROM t2")
        self.assertEqual(set(scopes[0].sources), {"t2"})
        self.assertTrue(scopes[0].is_derived_table)
        self.assertEqual(set(scopes[1].sources), {"s"})

        # Joins and column lists attached to the FROM-position subquery are not lost
        sql = "UPDATE t1 SET x = s.renamed FROM (SELECT y FROM t2) AS s(renamed) CROSS JOIN v WHERE v.id = t1.id"
        scopes = traverse_scope(parse_one(sql))
        self.assertEqual(len(scopes), 2)
        self.assertEqual(scopes[0].outer_columns, ["renamed"])
        self.assertEqual(set(scopes[1].sources), {"s", "v"})

        sql = "UPDATE t1 SET x = 1 FROM (t2 JOIN v ON t2.id = v.id) WHERE t1.id = t2.id"
        scopes = traverse_scope(parse_one(sql))
        self.assertEqual(len(scopes), 1)
        self.assertEqual(set(scopes[0].sources), {"t2", "v"})

        sql = "UPDATE tbl1 SET col = 1 WHERE EXISTS (SELECT 1 FROM tbl2 WHERE tbl1.id = tbl2.id)"
        self.assertEqual(len(traverse_scope(parse_one(sql))), 1)

        sql = "UPDATE tbl1 SET col = 0"
        self.assertEqual(len(traverse_scope(parse_one(sql))), 0)

        # Bare tables in relation position get their own scopes, including any attached joins
        sql = "UPDATE t1 SET x = u.x FROM c.db.u AS u"
        scopes = traverse_scope(parse_one(sql))
        self.assertEqual(len(scopes), 1)
        self.assertEqual(set(scopes[0].sources), {"u"})

        sql = "MERGE INTO t1 USING c.db.u AS u ON t1.id = u.id WHEN MATCHED THEN UPDATE SET x = u.x"
        scopes = traverse_scope(parse_one(sql))
        self.assertEqual(len(scopes), 1)
        self.assertEqual(set(scopes[0].sources), {"u"})

        sql = (
            "WITH source AS (SELECT * FROM c.db.real) DELETE FROM t1 "
            "USING source JOIN c.db.lookup AS l ON source.id = l.id"
        )
        scopes = traverse_scope(parse_one(sql, dialect="duckdb"))
        self.assertEqual(len(scopes), 2)
        self.assertEqual(set(scopes[0].sources), {"real"})
        self.assertEqual(set(scopes[1].sources), {"source", "l"})
        self.assertIs(scopes[1].sources["source"], scopes[0])

        # The subquery joined to a FROM-position table is scoped by that table, not twice
        sql = (
            "UPDATE t1 SET x = q.x FROM c.db.u AS u JOIN (SELECT * FROM c.db.v) AS q ON u.id = q.id"
        )
        scopes = traverse_scope(parse_one(sql))
        self.assertEqual(len(scopes), 2)
        self.assertEqual(set(scopes[0].sources), {"v"})
        self.assertEqual(set(scopes[1].sources), {"u", "q"})

        # Value-position subqueries can be correlated to the DML's target table
        sql = "UPDATE t SET x = (SELECT MAX(u.a) FROM u WHERE u.id = t.id)"
        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(sql),
                schema={"t": {"id": "int", "x": "int"}, "u": {"a": "int", "id": "int"}},
            ).sql(),
            'UPDATE "t" SET "x" = (SELECT MAX("u"."a") AS "_col_0" FROM "u" AS "u" WHERE "u"."id" = "t"."id")',
        )

        # The query of an INSERT / CTAS is scoped as a derived table
        for sql in ("INSERT INTO t (SELECT a FROM x)", "CREATE TABLE t AS (SELECT a FROM x)"):
            scopes = traverse_scope(parse_one(sql))
            self.assertEqual(len(scopes), 2)
            self.assertEqual(scopes[0].expression.sql(), "SELECT a FROM x")
            self.assertEqual(set(scopes[0].sources), {"x"})
            self.assertEqual(set(scopes[1].sources), {""})

        sql = "MERGE INTO t USING (SELECT id, a FROM u) AS s ON t.id = s.id WHEN MATCHED THEN UPDATE SET x = s.a"
        scopes = traverse_scope(parse_one(sql))
        self.assertEqual(len(scopes), 1)
        self.assertEqual(set(scopes[0].sources), {"u"})
        self.assertTrue(scopes[0].is_subquery)

        sql = "MERGE INTO t USING (SELECT * FROM u) AS s ON t.id = s.id WHEN MATCHED THEN UPDATE SET x = (SELECT MAX(w.a) FROM w WHERE w.id = t.id)"
        self.assertEqual(
            optimizer.qualify.qualify(
                parse_one(sql),
                schema={
                    "t": {"id": "int", "x": "int"},
                    "u": {"id": "int", "a": "int"},
                    "w": {"id": "int", "a": "int"},
                },
            ).sql(),
            'MERGE INTO "t" USING (SELECT "u"."id" AS "id", "u"."a" AS "a" FROM "u" AS "u") AS "s" '
            'ON "t"."id" = "s"."id" WHEN MATCHED THEN UPDATE SET "x" = '
            '(SELECT MAX("w"."a") AS "_col_0" FROM "w" AS "w" WHERE "w"."id" = "t"."id")',
        )

        # VALUES as a set operation operand, e.g. in ASTs built programmatically (the parser
        # wraps such operands in selects); the compiled left/right accessors raise a TypeError
        # for these non-Query operands
        expression = exp.select("1").union("VALUES (2)")
        for scopes in traverse_scope(expression), list(build_scope(expression).traverse()):
            self.assertEqual(len(scopes), 3)
            self.assertEqual(scopes[0].expression.sql(), "SELECT 1")
            self.assertEqual(scopes[1].expression.sql(), "VALUES (2)")
            self.assertEqual(scopes[2].expression.sql(), "SELECT 1 UNION VALUES (2)")

        self.assertEqual(
            optimizer.qualify.qualify(exp.select("1").union("VALUES (2)")).sql(),
            'SELECT 1 AS "1" UNION VALUES (2)',
        )

        sql = "SELECT * FROM t LEFT JOIN UNNEST(a) AS a1 LEFT JOIN UNNEST(a1.a) AS a2"
        scope = build_scope(parse_one(sql, read="bigquery"))
        self.assertEqual(set(scope.selected_sources), {"t", "a1", "a2"})

        # Correlated subquery must be detected even when the outer table name collides with a CTE name
        sql = "WITH x AS (SELECT 1 AS id) SELECT x.id, (SELECT MAX(x2.id) FROM x AS x2 WHERE x2.id = x.id) AS mx FROM x"
        scopes = traverse_scope(parse_one(sql))
        subquery_scope = next(s for s in scopes if s.is_subquery)
        self.assertTrue(subquery_scope.is_correlated_subquery)
        self.assertIn("x.id", [c.sql() for c in subquery_scope.external_columns])

        # Correlated subquery referencing a CTE defined in the same WITH clause as another CTE used in the outer query
        sql = "WITH x AS (SELECT 1 AS id), y AS (SELECT 2 AS id) SELECT (SELECT y.id FROM y WHERE y.id = x.id) FROM x"
        scopes = traverse_scope(parse_one(sql))
        subquery_scope = next(s for s in scopes if s.is_subquery)
        self.assertTrue(subquery_scope.is_correlated_subquery)
        self.assertIn("x.id", [c.sql() for c in subquery_scope.external_columns])

        # Correlated subquery referencing outer CTE through a derived table
        sql = "WITH x AS (SELECT 1 AS id) SELECT (SELECT x.id FROM (SELECT * FROM x) AS sub) FROM x"
        scopes = traverse_scope(parse_one(sql))
        subquery_scope = next(s for s in scopes if s.is_subquery)
        self.assertTrue(subquery_scope.is_correlated_subquery)
        self.assertIn("x.id", [c.sql() for c in subquery_scope.external_columns])

    @patch("sqlglot.optimizer.scope.logger")
    def test_scope_warning(self, logger):
        self.assertEqual(len(traverse_scope(parse_one("WITH q AS (@y) SELECT * FROM q"))), 1)
        assert_logger_contains(
            "Cannot traverse scope %s with type '%s'",
            logger,
            level="warning",
        )

    def test_traverse_set_operation_invalid_operand(self):
        for invalid_side, expression in (
            ("left", exp.Union(this=exp.column("a"), expression=exp.select("1"))),
            ("right", exp.Union(this=exp.select("1"), expression=exp.column("a"))),
        ):
            with self.subTest(invalid_side=invalid_side):
                with patch("sqlglot.optimizer.scope.logger"):
                    with self.assertRaisesRegex(
                        OptimizeError, "Cannot build a scope for set operation operand"
                    ):
                        qualify(expression)

    def test_annotate_types(self):
        for i, (meta, sql, expected) in enumerate(
            load_sql_fixture_pairs("optimizer/annotate_types.sql"), start=1
        ):
            title = meta.get("title") or f"{i}, {sql}"
            dialect = meta.get("dialect")
            result = parse_and_optimize(annotate_types, sql, dialect, dialect=dialect)

            with self.subTest(title):
                self.assertEqual(
                    result.type.sql(dialect),
                    exp.DataType.build(expected, dialect=dialect).sql(dialect),
                )

        # Programmatic set operations with VALUES operands must not crash the Query-typed
        # left/right accessors in compiled builds
        annotate_types(exp.select("*").from_(exp.select("1").union("VALUES (2)").subquery("s")))

        # Large numeric literal exponents exceeding decimal.MAX_EMAX must be typed as DOUBLE without error
        self.assertEqual(
            annotate_types(exp.Literal.number(f"1E{MAX_EMAX + 1}")).type,
            exp.DataType.build("DOUBLE"),
        )

    def test_mysql_family_integer_overflow(self):
        # Rejected literals have no result type. For DECIMAL results, only the base
        # type is inferred until parameterized decimal coercion is supported.
        for dialect, sql, expected in (
            ("mysql", str(2**64), exp.DType.DECIMAL),
            ("singlestore", str(2**64), exp.DType.DECIMAL),
            ("mysql", "-9223372036854775809", exp.DType.DECIMAL),
            ("singlestore", "-9223372036854775809", exp.DType.DECIMAL),
            ("mysql", "-(9223372036854775809)", exp.DType.DECIMAL),
            ("singlestore", "-(9223372036854775809)", exp.DType.BIGINT),
            ("mysql", "-(-2147483648)", exp.DType.DECIMAL),
            ("mysql", "-(-0)", exp.DType.BIGINT),
            ("doris", str(2**127), exp.DType.UNKNOWN),
            ("starrocks", str(2**127), exp.DType.UNKNOWN),
            ("starrocks", str(2**127 + 1), exp.DType.DECIMAL),
            ("starrocks", f"-(-{2**127})", exp.DType.UNKNOWN),
        ):
            with self.subTest(dialect=dialect, sql=sql):
                result = annotate_types(parse_one(sql, dialect=dialect), dialect=dialect)
                self.assertTrue(result.is_type(expected), result.type)

    def test_date_interval_custom_coercions(self):
        coercions = TypeAnnotator.BINARY_COERCIONS.copy()
        schema = MappingSchema(dialect="mysql")
        expr = parse_one("DATE '2024-01-31' + INTERVAL 1 HOUR", dialect="mysql")
        annotator = TypeAnnotator(schema, binary_coercions=coercions)
        self.assertTrue(annotator.annotate(expr.copy()).is_type(exp.DType.DATETIME))

        coercions[(exp.DType.DATE, exp.DType.INTERVAL)] = lambda l, r: exp.DType.TIMESTAMP
        annotator = TypeAnnotator(schema, binary_coercions=coercions)
        self.assertTrue(annotator.annotate(expr).is_type(exp.DType.TIMESTAMP))

    def test_annotate_types_reuse(self):
        annotator = TypeAnnotator(MappingSchema())
        # Discard each result while retaining the annotator to exercise address reuse.
        for _ in range(100):
            self.assertTrue(annotator.annotate(parse_one("1")).is_type(exp.DType.INT))

    def test_annotate_struct_subquery_values(self):
        for sql, expected in (
            ("SELECT (SELECT AS STRUCT 1 AS x) AS value", "STRUCT<x INT64>"),
            ("SELECT (SELECT AS STRUCT 1 AS x, 'a' AS y) AS value", "STRUCT<x INT64, y STRING>"),
            ("SELECT (SELECT 1 AS x) AS value", "INT64"),
            ("SELECT ARRAY(SELECT AS STRUCT 1 AS x) AS value", "ARRAY<STRUCT<x INT64>>"),
            ("SELECT ARRAY(SELECT 1 AS x) AS value", "ARRAY<INT64>"),
        ):
            with self.subTest(sql=sql):
                qualified = qualify(parse_one(sql, dialect="bigquery"), dialect="bigquery")
                self.assertEqual(qualified.selects[0].type.sql("bigquery"), expected)

        qualified = qualify(
            parse_one("SELECT r FROM (SELECT 1 AS x) AS r", dialect="duckdb"), dialect="duckdb"
        )
        annotate_types(qualified, dialect="duckdb")
        self.assertEqual(qualified.selects[0].type, exp.DataType.build("STRUCT<x INT>"))

    def test_reannotate_struct_subquery_values(self):
        tree = annotate_types(
            parse_one("SELECT (SELECT AS STRUCT 1 AS x) AS value", dialect="bigquery"),
            dialect="bigquery",
        )
        for expression in (tree, tree.copy()):
            with self.subTest(copied=expression is not tree):
                expression.find(exp.Literal).replace(exp.column("unknown"))
                annotate_types(expression, dialect="bigquery", overwrite_types=True)
                self.assertTrue(expression.selects[0].is_type(exp.DType.UNKNOWN))

    def test_annotate_row_types(self):
        for sql, expected in (
            ("SELECT r FROM (SELECT 1 AS x, 'a' AS y) AS r", "STRUCT<x INT, y VARCHAR>"),
            ("WITH r AS (SELECT 1 AS x) SELECT r FROM r", "STRUCT<x INT>"),
            (
                "SELECT r FROM (SELECT 1 AS x UNION ALL SELECT CAST(2 AS DOUBLE) AS x) AS r",
                "STRUCT<x DOUBLE>",
            ),
            (
                "SELECT r FROM (SELECT 1 AS x UNION ALL BY NAME SELECT 'a' AS y) AS r",
                "STRUCT<x INT, y VARCHAR>",
            ),
            (
                "SELECT r FROM (SELECT 1 AS x UNION ALL "
                "(SELECT 2 AS x UNION ALL SELECT CAST(3 AS DOUBLE) AS x)) AS r",
                "STRUCT<x DOUBLE>",
            ),
            ("SELECT (SELECT 1 AS x)", "INT"),
        ):
            with self.subTest(sql=sql):
                tree = qualify(parse_one(sql, dialect="duckdb"), dialect="duckdb")
                annotate_types(tree, dialect="duckdb")
                self.assertEqual(tree.selects[0].type, exp.DataType.build(expected))

        tree = qualify(
            parse_one(
                "SELECT r FROM (SELECT 1 AS x UNION ALL SELECT 2 AS x, 3 AS y) AS r",
                dialect="duckdb",
            ),
            dialect="duckdb",
            validate_qualify_columns=False,
        )
        annotate_types(tree, dialect="duckdb")
        self.assertTrue(tree.selects[0].is_type(exp.DType.UNKNOWN))

        for dialect in ("bigquery", "duckdb"):
            for kind in ("INT", "UNKNOWN"):
                for sql in (
                    "SELECT IF(TRUE, t, NULL) FROM t",
                    "SELECT r FROM (SELECT a, b FROM t) AS r",
                ):
                    with self.subTest(dialect=dialect, kind=kind, sql=sql):
                        schema = {"t": {"a": "INT", "b": kind}}
                        tree = qualify(
                            parse_one(sql, dialect=dialect), schema=schema, dialect=dialect
                        )
                        annotate_types(tree, schema=schema, dialect=dialect)
                        self.assertEqual(
                            tree.selects[0].type,
                            exp.DataType.build(
                                "STRUCT<a INT, b INT>" if kind == "INT" else "UNKNOWN"
                            ),
                        )

    def test_annotate_untyped_binary_operands(self):
        # Operands that escaped annotation have type None; treat them as UNKNOWN instead
        # of crashing on `.type.this`
        annotator = TypeAnnotator(MappingSchema())

        binary = parse_one("a + b")
        self.assertTrue(annotator._annotate_binary(binary).is_type(exp.DataType.Type.UNKNOWN))

        div = parse_one("a / b")
        self.assertTrue(annotator._annotate_div(div).is_type(exp.DataType.Type.UNKNOWN))

    def test_annotate_json_dot_parts_preserve_meta(self):
        # The case restoration of JSON dot parts must rename identifiers in place, so
        # that their meta (e.g. token positions) is preserved
        schema = {"cat": {"sch": {"t": {"id": "varchar", "payload": "json"}}}}
        sql = "SELECT payload.CaseSensitive FROM cat.sch.t"

        qualified = qualify(
            parse_one(sql, dialect="duckdb"),
            schema=schema,
            dialect="snowflake",
            quote_identifiers=False,
        )
        annotated = annotate_types(qualified, schema=schema, dialect="snowflake")

        identifier = annotated.selects[0].this.expression
        self.assertIsInstance(identifier, exp.Identifier)
        self.assertEqual(identifier.name, "CaseSensitive")
        self.assertTrue(identifier.quoted)
        self.assertEqual(
            sql[identifier.meta["start"] : identifier.meta["end"] + 1], "CaseSensitive"
        )

    def test_annotate_semi_structured_dot_parts(self):
        # Dot access into semi-structured values is a case sensitive data lookup, unlike
        # struct field access, which the engines resolve like any other identifier
        schema = {
            "t": {
                "m": "MAP(VARCHAR, INT)",
                "v": "VARIANT",
                "j": "JSON",
                "s": "STRUCT(Foo INT)",
                "nested": "STRUCT<child STRUCT<payload JSON>>",
            }
        }

        for sql, expected in (
            ("SELECT m.Foo FROM t", 'SELECT "t"."m"."Foo" AS "foo" FROM "t" AS "t"'),
            ("SELECT v.Foo FROM t", 'SELECT "t"."v"."Foo" AS "foo" FROM "t" AS "t"'),
            ("SELECT j.Foo.Bar FROM t", 'SELECT "t"."j"."Foo"."Bar" AS "bar" FROM "t" AS "t"'),
            ("SELECT s.Foo FROM t", 'SELECT "t"."s"."foo" AS "foo" FROM "t" AS "t"'),
            (
                "SELECT nested.child.payload.Foo FROM t",
                'SELECT "t"."nested"."child"."payload"."Foo" AS "foo" FROM "t" AS "t"',
            ),
            # Roots that are already qualified drop a different number of leading dot parts
            ("SELECT t.m.Foo FROM t", 'SELECT "t"."m"."Foo" AS "foo" FROM "t" AS "t"'),
            ("SELECT t.j.Foo.Bar FROM t", 'SELECT "t"."j"."Foo"."Bar" AS "bar" FROM "t" AS "t"'),
            ("SELECT x.j.Foo FROM t AS x", 'SELECT "x"."j"."Foo" AS "foo" FROM "t" AS "x"'),
        ):
            with self.subTest(sql):
                qualified = qualify(
                    parse_one(sql, dialect="duckdb"), schema=schema, dialect="duckdb"
                )
                # An initial pass without schema must retain the original path spellings.
                annotate_types(qualified, dialect="duckdb")
                annotated = annotate_types(qualified, schema=schema, dialect="duckdb")
                self.assertEqual(annotated.sql("duckdb"), expected)

    def test_annotate_dot_parts_of_non_column_roots(self):
        # Dot access is also restored when the chain is rooted at an arbitrary expression
        for sql, dialect, expected in (
            (
                "SELECT PARSE_JSON('{\"Foo\":1}').Foo",
                "bigquery",
                "SELECT PARSE_JSON('{\"Foo\":1}').`Foo` AS `foo`",
            ),
            (
                "SELECT ('{\"Foo\":1}'::JSON).Foo",
                "duckdb",
                'SELECT (CAST(\'{"Foo":1}\' AS JSON))."Foo" AS "foo"',
            ),
            # Every part of the chain is restored, not just the innermost one
            (
                'SELECT PARSE_JSON(\'{"Foo":{"Bar":1}}\').Foo.Bar',
                "bigquery",
                'SELECT PARSE_JSON(\'{"Foo":{"Bar":1}}\').`Foo`.`Bar` AS `bar`',
            ),
            (
                'SELECT (\'{"Foo":{"Bar":{"Baz":1}}}\'::JSON).Foo.Bar.Baz',
                "duckdb",
                'SELECT (CAST(\'{"Foo":{"Bar":{"Baz":1}}}\' AS JSON))."Foo"."Bar"."Baz" AS "baz"',
            ),
            # Dot access that doesn't name a key is left alone
            (
                "SELECT ('{\"Foo\":1}'::JSON).*",
                "duckdb",
                "SELECT (CAST('{\"Foo\":1}' AS JSON)).*",
            ),
        ):
            with self.subTest(sql):
                qualified = qualify(parse_one(sql, dialect=dialect), dialect=dialect)
                annotated = annotate_types(qualified, dialect=dialect)
                self.assertEqual(annotated.sql(dialect), expected)

    def test_annotate_types_caches_schema_lookups(self):
        schema = MappingSchema({"t": {"a": "INT"}})
        qualified = qualify(parse_one("SELECT a, a FROM t"), schema=schema)
        schema._find_cache.clear()
        annotate_types(qualified, schema=schema)
        self.assertEqual(len(schema._find_cache), 1)

    def test_annotate_types_caches_positional_aliases(self):
        for width in (4, 64):
            with self.subTest(width=width):
                aliases = [f"a{i}" for i in range(width)]
                schema = MappingSchema({"x": {f"c{i}": "INT" for i in range(width)}})
                query = parse_one(
                    f"SELECT {', '.join(f't.{name}' for name in aliases * 2)} "
                    f"FROM x AS t({', '.join(aliases)})"
                )
                with patch.object(
                    schema, "column_names", wraps=schema.column_names
                ) as column_names:
                    annotate_types(query, schema=schema)
                    column_names.assert_called_once()

                self.assertTrue(all(select.is_type(exp.DType.INT) for select in query.selects))

    def test_annotate_types_positional_alias_sources(self):
        schema = {"x": {"a": "INT", "b": "TEXT"}}
        query = parse_one(
            "SELECT t.p, t.q, u.p, u.q, (SELECT t.p) FROM x AS t(p, q) CROSS JOIN x AS u(q, p)"
        )
        annotate_types(query, schema=schema)
        self.assertEqual(
            [select.type.sql() for select in query.selects], ["INT", "TEXT", "TEXT", "INT", "INT"]
        )

    def test_annotate_types_positional_alias_invalidation(self):
        annotator = TypeAnnotator(MappingSchema({"x": {"a": "INT", "b": "TEXT"}}))
        query = parse_one("SELECT t.p, t.q FROM x AS t(p, q)")
        table = query.find(exp.Table)
        for columns, expected in (
            (["p", "q"], ["INT", "TEXT"]),
            (["q", "p"], ["TEXT", "INT"]),
            (["p", "q"], ["INT", "TEXT"]),
        ):
            annotator.clear()
            table.args["alias"].set("columns", [exp.to_identifier(name) for name in columns])
            annotator.annotate(query)
            self.assertEqual([select.type.sql() for select in query.selects], expected)

    def test_annotate_funcs(self):
        test_schema = {
            "tbl": {
                "bin_col": "BINARY",
                "str_col": "STRING",
                "bignum_col": "BIGNUMERIC",
                "date_col": "DATE",
                "decfloat_col": "DECFLOAT",
                "float_col": "FLOAT",
                "timestamp_col": "TIMESTAMP",
                "double_col": "DOUBLE",
                "bigint_col": "BIGINT",
                "smallint_col": "SMALLINT",
                "bit_col": "BIT",
                "obj_col": "OBJECT",
                "int_col": "INT",
                "bool_col": "BOOLEAN",
                "bytes_col": "BYTES",
                "interval_col": "INTERVAL",
                "array_col": "ARRAY<STRING>",
            }
        }

        for i, (meta, sql, expected) in enumerate(
            load_sql_fixture_pairs("optimizer/annotate_functions.sql"), start=1
        ):
            title = meta.get("title") or f"{i}, {sql}"
            dialect = meta.get("dialect") or ""
            sql = f"SELECT {sql} FROM tbl"

            for dialect in dialect.split(", "):
                with self.subTest(title):
                    result = parse_and_optimize(
                        annotate_functions, sql, dialect, schema=test_schema, dialect=dialect
                    )

                    self.assertEqual(
                        result.type.sql(dialect),
                        exp.DataType.build(expected, dialect=dialect).sql(dialect),
                    )

    def test_cast_type_annotation(self):
        expression = annotate_types(parse_one("CAST('2020-01-01' AS TIMESTAMPTZ(9))"))
        self.assertEqual(expression.type.this, exp.DataType.Type.TIMESTAMPTZ)
        self.assertEqual(expression.this.type.this, exp.DataType.Type.VARCHAR)
        self.assertEqual(expression.args["to"].type.this, exp.DataType.Type.TIMESTAMPTZ)
        self.assertEqual(expression.args["to"].expressions[0].this.type.this, exp.DataType.Type.INT)

        expression = annotate_types(parse_one("ARRAY(1)::ARRAY<INT>"))
        self.assertEqual(expression.type, parse_one("ARRAY<INT>", into=exp.DataType))

        expression = annotate_types(parse_one("CAST(x AS INTERVAL)"))
        self.assertEqual(expression.type.this, exp.DataType.Type.INTERVAL)
        self.assertEqual(expression.this.type.this, exp.DataType.Type.UNKNOWN)
        self.assertEqual(expression.args["to"].type.this, exp.DataType.Type.INTERVAL)

    def test_cache_annotation(self):
        expression = annotate_types(
            parse_one("CACHE LAZY TABLE x OPTIONS('storageLevel' = 'value') AS SELECT 1")
        )
        self.assertEqual(expression.expression.expressions[0].type.this, exp.DataType.Type.INT)

    def test_binary_annotation(self):
        expression = annotate_types(parse_one("SELECT 0.0 + (2 + 3)")).expressions[0]

        self.assertEqual(expression.type.this, exp.DataType.Type.DOUBLE)
        self.assertEqual(expression.left.type.this, exp.DataType.Type.DOUBLE)
        self.assertEqual(expression.right.type.this, exp.DataType.Type.INT)
        self.assertEqual(expression.right.this.type.this, exp.DataType.Type.INT)
        self.assertEqual(expression.right.this.left.type.this, exp.DataType.Type.INT)
        self.assertEqual(expression.right.this.right.type.this, exp.DataType.Type.INT)

        for numeric_type in ("BIGINT", "DOUBLE", "INT"):
            query = f"SELECT '1' + CAST(x AS {numeric_type})"
            expression = annotate_types(parse_one(query)).expressions[0]
            self.assertEqual(expression.type, exp.DataType.build(numeric_type))

    def test_typeddiv_annotation(self):
        sql = "SELECT 2147483647 / 2, 2147483648 / 2, 2 / 2147483648, 2 / 3.0"
        for dialect in ("presto", "trino", "athena"):
            with self.subTest(dialect=dialect):
                query = annotate_types(parse_one(sql, dialect=dialect), dialect=dialect)
                self.assertEqual(
                    [e.type.this for e in query.expressions],
                    [exp.DType.INT, exp.DType.BIGINT, exp.DType.BIGINT, exp.DType.DOUBLE],
                )

        expressions = annotate_types(
            parse_one("SELECT SUM(2 / 3), CAST(2 AS DECIMAL) / 3", dialect="mysql")
        ).expressions

        self.assertEqual(expressions[0].type.this, exp.DataType.Type.DOUBLE)
        self.assertEqual(expressions[0].this.type.this, exp.DataType.Type.DOUBLE)
        self.assertEqual(expressions[1].type.this, exp.DataType.Type.DECIMAL)

    def test_bracket_annotation(self):
        expression = annotate_types(parse_one("SELECT A[:]")).expressions[0]

        self.assertEqual(expression.type.this, exp.DataType.Type.UNKNOWN)
        self.assertEqual(expression.expressions[0].type.this, exp.DataType.Type.UNKNOWN)

        expression = annotate_types(parse_one("SELECT ARRAY[1, 2, 3][1]")).expressions[0]
        self.assertEqual(expression.this.type.sql(), "ARRAY<INT>")
        self.assertEqual(expression.type.this, exp.DataType.Type.INT)

        expression = annotate_types(parse_one("SELECT ARRAY[1, 2, 3][1 : 2]")).expressions[0]
        self.assertEqual(expression.this.type.sql(), "ARRAY<INT>")
        self.assertEqual(expression.type.sql(), "ARRAY<INT>")

        expression = annotate_types(
            parse_one("SELECT ARRAY[ARRAY[1], ARRAY[2], ARRAY[3]][1][2]")
        ).expressions[0]
        self.assertEqual(expression.this.this.type.sql(), "ARRAY<ARRAY<INT>>")
        self.assertEqual(expression.this.type.sql(), "ARRAY<INT>")
        self.assertEqual(expression.type.this, exp.DataType.Type.INT)

        expression = annotate_types(
            parse_one("SELECT ARRAY[ARRAY[1], ARRAY[2], ARRAY[3]][1:2]")
        ).expressions[0]
        self.assertEqual(expression.type.sql(), "ARRAY<ARRAY<INT>>")

        expression = annotate_types(parse_one("MAP(1.0, 2, '2', 3.0)['2']", read="spark"))
        self.assertEqual(expression.type.this, exp.DataType.Type.DOUBLE)

        expression = annotate_types(parse_one("MAP(1.0, 2, x, 3.0)[2]", read="spark"))
        self.assertEqual(expression.type.this, exp.DataType.Type.UNKNOWN)

        expression = annotate_types(parse_one("MAP(ARRAY(1.0, x), ARRAY(2, 3.0))[x]"))
        self.assertEqual(expression.type.this, exp.DataType.Type.DOUBLE)

        expression = annotate_types(
            parse_one("SELECT MAP(1.0, 2, 2, t.y)[2] FROM t", read="spark"),
            schema={"t": {"y": "int"}},
        ).expressions[0]
        self.assertEqual(expression.type.this, exp.DataType.Type.INT)

    def test_interval_math_annotation(self):
        schema = {
            "x": {
                "a": "DATE",
                "b": "DATETIME",
            }
        }
        for sql, expected_type in [
            (
                "SELECT '2023-01-01' + INTERVAL '1' DAY",
                exp.DataType.Type.DATE,
            ),
            (
                "SELECT '2023-01-01' + INTERVAL '1' HOUR",
                exp.DataType.Type.DATETIME,
            ),
            (
                "SELECT '2023-01-01 00:00:01' + INTERVAL '1' HOUR",
                exp.DataType.Type.DATETIME,
            ),
            ("SELECT 'nonsense' + INTERVAL '1' DAY", exp.DataType.Type.UNKNOWN),
            ("SELECT x.a + INTERVAL '1' DAY FROM x AS x", exp.DataType.Type.DATE),
            (
                "SELECT x.a + INTERVAL '1' HOUR FROM x AS x",
                exp.DataType.Type.DATETIME,
            ),
            ("SELECT x.b + INTERVAL '1' DAY FROM x AS x", exp.DataType.Type.DATETIME),
            ("SELECT x.b + INTERVAL '1' HOUR FROM x AS x", exp.DataType.Type.DATETIME),
            (
                "SELECT DATE_ADD('2023-01-01', 1, 'DAY')",
                exp.DataType.Type.DATE,
            ),
            (
                "SELECT DATE_ADD('2023-01-01 00:00:00', 1, 'DAY')",
                exp.DataType.Type.DATETIME,
            ),
            ("SELECT DATE_ADD(x.a, 1, 'DAY') FROM x AS x", exp.DataType.Type.DATE),
            (
                "SELECT DATE_ADD(x.a, 1, 'HOUR') FROM x AS x",
                exp.DataType.Type.DATETIME,
            ),
            ("SELECT DATE_ADD(x.b, 1, 'DAY') FROM x AS x", exp.DataType.Type.DATETIME),
            ("SELECT DATE_TRUNC('DAY', x.a) FROM x AS x", exp.DataType.Type.DATE),
            ("SELECT DATE_TRUNC('DAY', x.b) FROM x AS x", exp.DataType.Type.DATETIME),
            (
                "SELECT DATE_TRUNC('SECOND', x.a) FROM x AS x",
                exp.DataType.Type.DATETIME,
            ),
            (
                "SELECT DATE_TRUNC('DAY', '2023-01-01') FROM x AS x",
                exp.DataType.Type.DATE,
            ),
            (
                "SELECT DATEDIFF('2023-01-01', '2023-01-02', DAY) FROM x AS x",
                exp.DataType.Type.INT,
            ),
        ]:
            with self.subTest(sql):
                expression = annotate_types(parse_one(sql), schema=schema)
                self.assertEqual(expected_type, expression.expressions[0].type.this)
                self.assertEqual(sql, expression.sql())

    def test_lateral_annotation(self):
        expression = optimizer.optimize(
            parse_one("SELECT c FROM (select array(1) a) as x LATERAL VIEW EXPLODE (a) AS c")
        ).expressions[0]
        self.assertEqual(expression.type.this, exp.DataType.Type.INT)

    def test_derived_tables_column_annotation(self):
        schema = {"x": {"cola": "INT"}, "y": {"cola": "FLOAT"}}
        sql = """
            SELECT a.cola AS cola
            FROM (
                SELECT x.cola + y.cola AS cola
                FROM (
                    SELECT x.cola AS cola
                    FROM x AS x
                ) AS x
                JOIN (
                    SELECT y.cola AS cola
                    FROM y AS y
                ) AS y
            ) AS a
        """

        expression = annotate_types(parse_one(sql), schema=schema)
        self.assertEqual(
            expression.expressions[0].type.this, exp.DataType.Type.FLOAT
        )  # a.cola AS cola

        addition_alias = expression.args["from_"].this.this.expressions[0]
        self.assertEqual(
            addition_alias.type.this, exp.DataType.Type.FLOAT
        )  # x.cola + y.cola AS cola

        addition = addition_alias.this
        self.assertEqual(addition.type.this, exp.DataType.Type.FLOAT)
        self.assertEqual(addition.this.type.this, exp.DataType.Type.INT)
        self.assertEqual(addition.expression.type.this, exp.DataType.Type.FLOAT)

        expression = annotate_types(
            parse_one(
                "SELECT m.total AS total FROM (SELECT 'x' AS total, 1 AS v) AS s MATCH_RECOGNIZE (ORDER BY v MEASURES SUM(v) AS total PATTERN (p+) DEFINE p AS TRUE) AS m",
                dialect="trino",
            ),
            dialect="trino",
        )
        self.assertEqual(expression.expressions[0].type.this, exp.DataType.Type.UNKNOWN)

    def test_cte_column_annotation(self):
        schema = {"x": {"cola": "CHAR"}, "y": {"colb": "TEXT", "colc": "BOOLEAN"}}
        sql = """
            WITH tbl AS (
                SELECT x.cola + 'bla' AS cola, y.colb AS colb, y.colc AS colc
                FROM (
                    SELECT x.cola AS cola
                    FROM x AS x
                ) AS x
                JOIN (
                    SELECT y.colb AS colb, y.colc AS colc
                    FROM y AS y
                ) AS y
            )
            SELECT tbl.cola + tbl.colb + 'foo' AS col
            FROM tbl AS tbl
            WHERE tbl.colc = True
        """

        expression = annotate_types(parse_one(sql), schema=schema)
        self.assertEqual(
            expression.expressions[0].type.this, exp.DataType.Type.TEXT
        )  # tbl.cola + tbl.colb + 'foo' AS col

        outer_addition = expression.expressions[0].this  # (tbl.cola + tbl.colb) + 'foo'
        self.assertEqual(outer_addition.type.this, exp.DataType.Type.TEXT)
        self.assertEqual(outer_addition.left.type.this, exp.DataType.Type.TEXT)
        self.assertEqual(outer_addition.right.type.this, exp.DataType.Type.VARCHAR)

        inner_addition = expression.expressions[0].this.left  # tbl.cola + tbl.colb
        self.assertEqual(inner_addition.left.type.this, exp.DataType.Type.VARCHAR)
        self.assertEqual(inner_addition.right.type.this, exp.DataType.Type.TEXT)

        # WHERE tbl.colc = True
        self.assertEqual(expression.args["where"].this.type.this, exp.DataType.Type.BOOLEAN)

        cte_select = expression.args["with_"].expressions[0].this
        self.assertEqual(
            cte_select.expressions[0].type.this, exp.DataType.Type.VARCHAR
        )  # x.cola + 'bla' AS cola
        self.assertEqual(
            cte_select.expressions[1].type.this, exp.DataType.Type.TEXT
        )  # y.colb AS colb
        self.assertEqual(
            cte_select.expressions[2].type.this, exp.DataType.Type.BOOLEAN
        )  # y.colc AS colc

        cte_select_addition = cte_select.expressions[0].this  # x.cola + 'bla'
        self.assertEqual(cte_select_addition.type.this, exp.DataType.Type.VARCHAR)
        self.assertEqual(cte_select_addition.left.type.this, exp.DataType.Type.CHAR)
        self.assertEqual(cte_select_addition.right.type.this, exp.DataType.Type.VARCHAR)

        # Check that x.cola AS cola and y.colb AS colb have types CHAR and TEXT, respectively
        for d, t in zip(
            cte_select.find_all(exp.Subquery),
            [exp.DataType.Type.CHAR, exp.DataType.Type.TEXT],
        ):
            self.assertEqual(d.this.expressions[0].this.type.this, t)

    def test_function_annotation(self):
        schema = {"x": {"cola": "VARCHAR", "colb": "CHAR"}}
        sql = (
            "SELECT x.cola || TRIM(x.colb) AS col, DATE(x.colb), DATEFROMPARTS(y, m, d) FROM x AS x"
        )

        expression = annotate_types(parse_one(sql), schema=schema)
        concat_expr_alias = expression.expressions[0]
        self.assertEqual(concat_expr_alias.type.this, exp.DataType.Type.VARCHAR)

        concat_expr = concat_expr_alias.this
        self.assertEqual(concat_expr.type.this, exp.DataType.Type.VARCHAR)
        self.assertEqual(concat_expr.left.type.this, exp.DataType.Type.VARCHAR)  # x.cola
        self.assertEqual(concat_expr.right.type.this, exp.DataType.Type.VARCHAR)  # TRIM(x.colb)
        self.assertEqual(concat_expr.right.this.type.this, exp.DataType.Type.CHAR)  # x.colb

        date_expr = expression.expressions[1]
        self.assertEqual(date_expr.type.this, exp.DataType.Type.DATE)

        date_expr = expression.expressions[2]
        self.assertEqual(date_expr.type.this, exp.DataType.Type.DATE)

        sql = "SELECT CASE WHEN 1=1 THEN x.cola ELSE x.colb END AS col FROM x AS x"

        case_expr_alias = annotate_types(parse_one(sql), schema=schema).expressions[0]
        self.assertEqual(case_expr_alias.type.this, exp.DataType.Type.VARCHAR)

        case_expr = case_expr_alias.this
        self.assertEqual(case_expr.type.this, exp.DataType.Type.VARCHAR)
        self.assertEqual(case_expr.args["default"].type.this, exp.DataType.Type.CHAR)

        case_ifs_expr = case_expr.args["ifs"][0]
        self.assertEqual(case_ifs_expr.type.this, exp.DataType.Type.VARCHAR)
        self.assertEqual(case_ifs_expr.args["true"].type.this, exp.DataType.Type.VARCHAR)

        timestamp = annotate_types(parse_one("TIMESTAMP(x)"))
        self.assertEqual(timestamp.type.this, exp.DataType.Type.TIMESTAMP)

        timestamptz = annotate_types(parse_one("TIMESTAMP(x)", read="bigquery"))
        self.assertEqual(timestamptz.type.this, exp.DataType.Type.TIMESTAMPTZ)

    def test_unknown_annotation(self):
        schema = {"x": {"cola": "VARCHAR"}}
        sql = "SELECT x.cola + SOME_ANONYMOUS_FUNC(x.cola) AS col FROM x AS x"

        concat_expr_alias = annotate_types(parse_one(sql), schema=schema).expressions[0]
        self.assertEqual(concat_expr_alias.type.this, exp.DataType.Type.UNKNOWN)

        concat_expr = concat_expr_alias.this
        self.assertEqual(concat_expr.type.this, exp.DataType.Type.UNKNOWN)
        self.assertEqual(concat_expr.left.type.this, exp.DataType.Type.VARCHAR)  # x.cola
        self.assertEqual(
            concat_expr.right.type.this, exp.DataType.Type.UNKNOWN
        )  # SOME_ANONYMOUS_FUNC(x.cola)
        self.assertEqual(
            concat_expr.right.expressions[0].type.this, exp.DataType.Type.VARCHAR
        )  # x.cola (arg)

        # Ensures we don't raise if there are unqualified columns
        annotate_types(parse_one("select x from y lateral view explode(y) as x")).expressions[0]

        # NULL <op> UNKNOWN should yield UNKNOWN
        self.assertEqual(
            annotate_types(parse_one("SELECT NULL + ANONYMOUS_FUNC()")).expressions[0].type.this,
            exp.DataType.Type.UNKNOWN,
        )

    def test_udf_annotation(self):
        # Unqualified UDF
        schema = MappingSchema(
            schema={"t": {"col": "INT"}},
            udf_mapping={"my_func": "VARCHAR"},
        )
        expr = annotate_types(parse_one("SELECT my_func(col) FROM t"), schema=schema)
        self.assertEqual(expr.selects[0].type.this, exp.DataType.Type.VARCHAR)

        # Qualified UDF (2-level)
        schema = MappingSchema(
            schema={"db": {"t": {"col": "INT"}}},
            udf_mapping={"db": {"my_func": "DOUBLE"}},
        )
        expr = annotate_types(parse_one("SELECT db.my_func(col) FROM db.t"), schema=schema)
        anon = expr.selects[0].find(exp.Anonymous)
        self.assertEqual(anon.type.this, exp.DataType.Type.DOUBLE)
        # Dot parent should also have the type
        self.assertEqual(expr.selects[0].type.this, exp.DataType.Type.DOUBLE)

        # Qualified UDF (3-level)
        schema = MappingSchema(
            schema={"cat": {"db": {"t": {"col": "INT"}}}},
            udf_mapping={"cat": {"db": {"my_func": "BOOLEAN"}}},
        )
        expr = annotate_types(parse_one("SELECT cat.db.my_func(col) FROM cat.db.t"), schema=schema)
        anon = expr.selects[0].find(exp.Anonymous)
        self.assertEqual(anon.type.this, exp.DataType.Type.BOOLEAN)

        # Unknown UDF returns UNKNOWN
        schema = MappingSchema(
            schema={"t": {"col": "INT"}},
            udf_mapping={"known_func": "DATE"},
        )
        expr = annotate_types(parse_one("SELECT unknown_func(col) FROM t"), schema=schema)
        self.assertEqual(expr.selects[0].type.this, exp.DataType.Type.UNKNOWN)

        # Test get_udf_type with string input
        schema = MappingSchema(udf_mapping={"my_func": "INT"})
        self.assertEqual(schema.get_udf_type("my_func(x)").this, exp.DataType.Type.INT)

        schema = MappingSchema(udf_mapping={"db": {"my_func": "FLOAT"}})
        self.assertEqual(schema.get_udf_type("db.my_func(x, y)").this, exp.DataType.Type.FLOAT)

        schema = MappingSchema(udf_mapping={"cat": {"db": {"my_func": "DATE"}}})
        self.assertEqual(
            schema.get_udf_type("cat.db.my_func(a, b, c)").this, exp.DataType.Type.DATE
        )

        # Unknown UDF string returns UNKNOWN
        schema = MappingSchema(udf_mapping={"known": "INT"})
        self.assertEqual(schema.get_udf_type("unknown(x)").this, exp.DataType.Type.UNKNOWN)

    def test_predicate_annotation(self):
        expression = annotate_types(parse_one("x BETWEEN a AND b"))
        self.assertEqual(expression.type.this, exp.DataType.Type.BOOLEAN)

        expression = annotate_types(parse_one("x IN (a, b, c, d)"))
        self.assertEqual(expression.type.this, exp.DataType.Type.BOOLEAN)

    def test_aggfunc_annotation(self):
        schema = {"x": {"cola": "SMALLINT", "colb": "FLOAT", "colc": "TEXT", "cold": "DATE"}}

        tests = {
            ("AVG", "cola"): exp.DataType.Type.DOUBLE,
            ("SUM", "cola"): exp.DataType.Type.BIGINT,
            ("SUM", "colb"): exp.DataType.Type.DOUBLE,
            ("MIN", "cola"): exp.DataType.Type.SMALLINT,
            ("MIN", "colb"): exp.DataType.Type.FLOAT,
            ("MAX", "colc"): exp.DataType.Type.TEXT,
            ("MAX", "cold"): exp.DataType.Type.DATE,
            ("COUNT", "colb"): exp.DataType.Type.BIGINT,
            ("STDDEV", "cola"): exp.DataType.Type.DOUBLE,
            ("ABS", "cola"): exp.DataType.Type.SMALLINT,
            ("ABS", "colb"): exp.DataType.Type.FLOAT,
        }

        for (func, col), target_type in tests.items():
            expression = annotate_types(
                parse_one(f"SELECT {func}(x.{col}) AS _col_0 FROM x AS x"),
                schema=schema,
            )
            self.assertEqual(expression.expressions[0].type.this, target_type)

    def test_concat_annotation(self):
        expression = annotate_types(parse_one("CONCAT('A', 'B')"))
        self.assertEqual(expression.type.this, exp.DataType.Type.VARCHAR)

    def test_root_subquery_annotation(self):
        expression = annotate_types(parse_one("(SELECT 1, 2 FROM x) LIMIT 0"))
        self.assertIsInstance(expression, exp.Subquery)
        self.assertEqual(exp.DataType.Type.INT, expression.selects[0].type.this)
        self.assertEqual(exp.DataType.Type.INT, expression.selects[1].type.this)

    def test_nested_type_annotation(self):
        schema = {
            "order": {
                "customer_id": "bigint",
                "item_id": "bigint",
                "item_price": "numeric",
            }
        }
        sql = """
            SELECT ARRAY_AGG(DISTINCT order.item_id) FILTER (WHERE order.item_price > 10) AS items,
            FROM order AS order
            GROUP BY order.customer_id
        """
        expression = annotate_types(parse_one(sql), schema=schema)

        self.assertEqual(exp.DataType.Type.ARRAY, expression.selects[0].type.this)
        self.assertEqual(expression.selects[0].type.sql(), "ARRAY<BIGINT>")

        expression = annotate_types(
            parse_one("SELECT ARRAY_CAT(ARRAY[1,2,3], ARRAY[4,5])", read="postgres")
        )
        self.assertEqual(exp.DataType.Type.ARRAY, expression.selects[0].type.this)
        self.assertEqual(expression.selects[0].type.sql(), "ARRAY<INT>")

        schema = MappingSchema({"t": {"c": "STRUCT<`f` STRING>"}}, dialect="bigquery")
        expression = annotate_types(parse_one("SELECT t.c, [t.c] FROM t"), schema=schema)

        self.assertEqual(expression.selects[0].type.sql(dialect="bigquery"), "STRUCT<`f` STRING>")
        self.assertEqual(
            expression.selects[1].type.sql(dialect="bigquery"),
            "ARRAY<STRUCT<`f` STRING>>",
        )

        expression = annotate_types(
            parse_one("SELECT unnest(t.x) FROM t AS t", dialect="postgres"),
            schema={"t": {"x": "array<int>"}},
        )
        self.assertTrue(expression.selects[0].is_type("int"))

    def test_type_annotation_cache(self):
        sql = "SELECT 1 + 1"
        expression = annotate_types(parse_one(sql))

        self.assertEqual(exp.DataType.Type.INT, expression.selects[0].type.this)

        expression.selects[0].this.replace(parse_one("1.2"))
        expression = annotate_types(expression)

        self.assertEqual(exp.DataType.Type.DOUBLE, expression.selects[0].type.this)

    def test_user_defined_type_annotation(self):
        schema = MappingSchema({"t": {"x": "int"}}, dialect="postgres")
        expression = annotate_types(parse_one("SELECT CAST(x AS IPADDRESS) FROM t"), schema=schema)

        self.assertEqual(exp.DataType.Type.USERDEFINED, expression.selects[0].type.this)
        self.assertEqual(expression.selects[0].type.sql(dialect="postgres"), "IPADDRESS")

    def test_unnest_annotation(self):
        expression = annotate_types(
            optimizer.qualify.qualify(
                parse_one(
                    """
                SELECT a, a.b, a.b.c FROM x, UNNEST(x.a) AS a
                """,
                    read="bigquery",
                )
            ),
            schema={"x": {"a": "ARRAY<STRUCT<b STRUCT<c int>>>"}},
        )
        self.assertEqual(expression.selects[0].type, exp.DataType.build("STRUCT<b STRUCT<c int>>"))
        self.assertEqual(expression.selects[1].type, exp.DataType.build("STRUCT<c int>"))
        self.assertEqual(expression.selects[2].type, exp.DataType.build("int"))

        self.assertEqual(
            annotate_types(
                optimizer.qualify.qualify(
                    parse_one(
                        "SELECT x FROM UNNEST(GENERATE_DATE_ARRAY('2021-01-01', current_date(), interval 1 day)) AS x",
                        dialect="bigquery",
                    ),
                    validate_qualify_columns=False,
                    dialect="bigquery",
                )
            )
            .selects[0]
            .type,
            exp.DataType.build("date"),
        )

        self.assertEqual(
            annotate_types(
                optimizer.qualify.qualify(
                    parse_one(
                        "SELECT x FROM UNNEST(GENERATE_TIMESTAMP_ARRAY('2016-10-05 00:00:00', '2016-10-06 02:00:00', interval 1 day)) AS x",
                        dialect="bigquery",
                    ),
                    validate_qualify_columns=False,
                    dialect="bigquery",
                )
            )
            .selects[0]
            .type,
            exp.DataType.build("timestamp"),
        )

    def test_unnest_offset_annotation(self):
        for array, element in (
            ("[DATE '2020-01-01']", "d"),
            ("[STRUCT(DATE '2020-01-01' AS a)]", "d.a"),
        ):
            for clause, offset in (("WITH OFFSET", "offset"), ("WITH OFFSET AS pos", "pos")):
                sql = f"SELECT {element}, {offset}, {offset} + 1 FROM UNNEST({array}) AS d {clause}"
                with self.subTest(sql=sql):
                    expression = annotate_types(
                        optimizer.qualify.qualify(
                            parse_one(sql, dialect="bigquery"), dialect="bigquery"
                        ),
                        dialect="bigquery",
                    )
                    self.assertEqual(
                        [select.type for select in expression.selects],
                        [exp.DataType.build(kind) for kind in ("DATE", "BIGINT", "BIGINT")],
                    )

        expression = annotate_types(
            optimizer.qualify.qualify(
                parse_one(
                    'SELECT t."offset" FROM UNNEST([DATE \'2020-01-01\']) WITH ORDINALITY AS t("offset")',
                    dialect="duckdb",
                ),
                dialect="duckdb",
            ),
            dialect="duckdb",
        )
        self.assertEqual(expression.selects[0].type, exp.DataType.build("DATE"))

    def test_unnest_struct_field_annotation(self):
        """Test that UNNEST of struct array without column aliases exposes struct fields with proper types"""
        expression = annotate_types(
            optimizer.qualify.qualify(
                parse_one(
                    """
                    WITH data AS (
                      SELECT [STRUCT('Bob' AS first_name, 'Smith' AS last_name)] AS users
                    )
                    SELECT first_name, last_name
                    FROM data, UNNEST(users)
                    """,
                    dialect="bigquery",
                ),
                dialect="bigquery",
            ),
            dialect="bigquery",
        )
        self.assertEqual(
            expression.selects[0].type, exp.DataType.build("VARCHAR", dialect="bigquery")
        )
        self.assertEqual(
            expression.selects[1].type, exp.DataType.build("VARCHAR", dialect="bigquery")
        )

        expression = annotate_types(
            optimizer.qualify.qualify(
                parse_one(
                    """
                    SELECT person
                    FROM UNNEST([STRUCT('Charlie' AS name, 40 AS age)]) AS person
                    """,
                    dialect="bigquery",
                ),
                dialect="bigquery",
            ),
            dialect="bigquery",
        )
        select_type = expression.selects[0].type
        self.assertTrue(select_type.is_type(exp.DataType.Type.STRUCT))
        self.assertEqual(len(select_type.expressions), 2)
        fields = {col_def.name: col_def.kind for col_def in select_type.expressions}
        self.assertEqual(fields.get("name"), exp.DataType.build("VARCHAR", dialect="bigquery"))
        self.assertEqual(fields.get("age"), exp.DataType.build("INT", dialect="bigquery"))

        expression = annotate_types(
            optimizer.qualify.qualify(
                parse_one(
                    """
                    WITH data AS (
                      SELECT [STRUCT('Bob' AS first_name, 'Smith' AS last_name)] AS users
                    )
                    SELECT first_name, last_name
                    FROM data, UNNEST(users) AS p
                    """,
                    dialect="bigquery",
                ),
                dialect="bigquery",
            ),
            dialect="bigquery",
        )
        self.assertEqual(
            expression.selects[0].type, exp.DataType.build("VARCHAR", dialect="bigquery")
        )
        self.assertEqual(
            expression.selects[1].type, exp.DataType.build("VARCHAR", dialect="bigquery")
        )

        expression = annotate_types(
            optimizer.qualify.qualify(
                parse_one(
                    """
                    SELECT name
                    FROM UNNEST([STRUCT('Charlie' AS name, 40 AS age)]) AS person
                    """,
                    dialect="bigquery",
                ),
                dialect="bigquery",
            ),
            dialect="bigquery",
        )
        select_type = expression.selects[0].type
        self.assertTrue(select_type.is_type(exp.DataType.build("VARCHAR", dialect="bigquery")))

    def test_set_operation_annotation(self):
        for operator in ("UNION ALL", "INTERSECT", "EXCEPT"):
            for annotate_scopes in (True, False):
                with self.subTest(operator=operator, annotate_scopes=annotate_scopes):
                    expression = parse_one(
                        f"SELECT t.a FROM (SELECT 1 AS a {operator} "
                        f"(SELECT 2 AS b {operator} SELECT CAST(2.5 AS DOUBLE) AS c)) AS t"
                    )
                    annotator = TypeAnnotator(MappingSchema())
                    scopes = traverse_scope(expression)
                    if annotate_scopes:
                        for scope in scopes[:-1]:
                            annotator.annotate_scope(scope)
                    annotator.annotate_scope(scopes[-1])
                    self.assertTrue(expression.selects[0].is_type(exp.DType.DOUBLE))

        expression = parse_one(
            "ARRAY(SELECT 1 AS a UNION ALL "
            "(SELECT 2 AS b UNION ALL SELECT CAST(2.5 AS FLOAT64) AS c))",
            dialect="bigquery",
        )
        annotator = TypeAnnotator(MappingSchema(dialect="bigquery"))
        for annotate_scope in (True, False):
            with self.subTest(annotate_scope=annotate_scope):
                annotator.clear()
                annotator.annotate(expression, annotate_scope=annotate_scope)
                self.assertTrue(expression.is_type("ARRAY<DOUBLE>"))

        # A shared CTE's resolved output remains available to each source reference.
        expression = annotate_types(
            parse_one(
                "WITH t AS (SELECT 1 AS a UNION ALL "
                "(SELECT 2 AS b UNION ALL SELECT CAST(2.5 AS DOUBLE) AS c)) "
                "SELECT x.a, y.a FROM t AS x CROSS JOIN t AS y"
            )
        )
        self.assertTrue(all(s.is_type(exp.DType.DOUBLE) for s in expression.selects))

    def test_duplicate_set_operation_projections(self):
        for sql in (
            "SELECT t.a, t.b FROM (SELECT 1 AS a, 2 AS b UNION ALL "
            "SELECT 3 AS x, CAST(4.5 AS DOUBLE) AS x) AS t",
            "SELECT t.a, t.b FROM (SELECT 1 AS a, 2 AS b UNION ALL "
            "(SELECT 3 AS c, 4 AS c UNION ALL SELECT 5, CAST(6.5 AS DOUBLE))) AS t",
            "SELECT t.a, t.b FROM (SELECT 1 AS a, CAST(2.5 AS DOUBLE) AS b "
            "UNION ALL SELECT 0, 0) AS t",
        ):
            for qualified in (False, True):
                with self.subTest(sql=sql, qualified=qualified):
                    expression = parse_one(sql)
                    if qualified:
                        expression = qualify(expression)
                    annotate_types(expression)
                    self.assertEqual([s.type.sql() for s in expression.selects], ["INT", "DOUBLE"])

    def test_map_annotation(self):
        # ToMap annotation
        expression = annotate_types(parse_one("SELECT MAP {'x': 1}", read="duckdb"))
        self.assertEqual(expression.selects[0].type, exp.DataType.build("MAP(VARCHAR, INT)"))

        # Map annotation
        expression = annotate_types(
            parse_one("SELECT MAP(['key1', 'key2', 'key3'], [10, 20, 30])", read="duckdb")
        )
        self.assertEqual(expression.selects[0].type, exp.DataType.build("MAP(VARCHAR, INT)"))

        # VarMap annotation
        expression = annotate_types(parse_one("SELECT MAP('a', 'b')", read="spark"))
        self.assertEqual(expression.selects[0].type, exp.DataType.build("MAP(VARCHAR, VARCHAR)"))

    def test_union_annotation(self):
        for left, right, expected_type in (
            ("SELECT 1::INT AS c", "SELECT 2::BIGINT AS c", "BIGINT"),
            ("SELECT 1::INT AS c", "SELECT 2::BIGDECIMAL AS c", "BIGDECIMAL"),
            ("SELECT 1 AS c", "SELECT NULL AS c", "INT"),
            ("SELECT FOO() AS c", "SELECT 1 AS c", "UNKNOWN"),
            ("SELECT FOO() AS c", "SELECT BAR() AS c", "UNKNOWN"),
        ):
            with self.subTest(f"left: {left}, right: {right}, expected: {expected_type}"):
                lr = annotate_types(parse_one(f"SELECT t.c FROM ({left} UNION ALL {right}) t(c)"))
                rl = annotate_types(parse_one(f"SELECT t.c FROM ({right} UNION ALL {left}) t(c)"))
                assert lr.selects[0].type == rl.selects[0].type == exp.DataType.build(expected_type)

        union_by_name = annotate_types(
            parse_one(
                "SELECT t.a, t.d FROM (SELECT 1 a, 3 d, UNION ALL BY NAME SELECT 7.0 d, 8::BIGINT a) AS t(a, d)"
            )
        )
        self.assertEqual(union_by_name.selects[0].type.this, exp.DataType.Type.BIGINT)
        self.assertEqual(union_by_name.selects[1].type.this, exp.DataType.Type.DOUBLE)

        # BY NAME with differing column counts: columns missing from one side are
        # NULL-filled, so the other side's type is preserved
        union_by_name = annotate_types(
            parse_one(
                "SELECT t.a, t.b, t.c FROM (SELECT 1 AS a, 2 AS b UNION BY NAME SELECT 'x' AS c) AS t",
                read="duckdb",
            )
        )
        self.assertEqual(union_by_name.selects[0].type.this, exp.DataType.Type.INT)
        self.assertEqual(union_by_name.selects[1].type.this, exp.DataType.Type.INT)
        self.assertEqual(union_by_name.selects[2].type.this, exp.DataType.Type.VARCHAR)

        # Test chained UNIONs
        sql = """
            WITH t AS
            (
                SELECT NULL AS col
                UNION
                SELECT NULL AS col
                UNION
                SELECT 'a' AS col
                UNION
                SELECT NULL AS col
                UNION
                SELECT NULL AS col
            )
            SELECT col FROM t;
        """
        self.assertEqual(optimizer.optimize(sql).selects[0].type.this, exp.DataType.Type.VARCHAR)

        # Test UNIONs with nested subqueries
        sql = """
            WITH t AS
            (
                SELECT NULL AS col
                UNION
                (SELECT NULL AS col UNION ALL SELECT 'a' AS col)
            )
            SELECT col FROM t;
        """
        self.assertEqual(optimizer.optimize(sql).selects[0].type.this, exp.DataType.Type.VARCHAR)

        sql = """
            WITH t AS
            (
                (SELECT NULL AS col UNION ALL SELECT 'a' AS col)
                UNION
                SELECT NULL AS col
            )
            SELECT col FROM t;
        """
        self.assertEqual(optimizer.optimize(sql).selects[0].type.this, exp.DataType.Type.VARCHAR)

        # A parenthesized set operation is typed from all of its operands rather than just its
        # first query, and a BY NAME operand only outputs the columns its LEFT, INNER or ON
        # modifiers keep; a column-count mismatch anywhere makes the result unknown
        for sql, expected_types in (
            (
                "SELECT t.a FROM (SELECT 1 AS a UNION ALL (SELECT 2 AS b UNION ALL SELECT 2.5::DOUBLE AS c)) AS t",
                ["DOUBLE"],
            ),
            (
                "SELECT t.a, t.d FROM (SELECT 1 AS a, 2 AS d UNION ALL (SELECT 3 AS d, 4 AS a UNION ALL BY NAME SELECT 5::BIGINT AS a, 6.5 AS d)) AS t",
                ["DOUBLE", "BIGINT"],
            ),
            (
                "SELECT t.b FROM (SELECT 1 AS a, 2 AS b UNION ALL (SELECT 3 AS a UNION BY NAME SELECT 4.5 AS b)) AS t",
                ["DOUBLE"],
            ),
            (
                "SELECT t.a FROM ((SELECT 1 AS a LEFT UNION ALL BY NAME SELECT 2.5 AS a, 3 AS b) UNION ALL SELECT 4 AS a) AS t",
                ["DOUBLE"],
            ),
            (
                "SELECT t.a FROM ((SELECT 1 AS a, 2 AS c INNER UNION ALL BY NAME SELECT 2.5 AS a, 3 AS b) UNION ALL SELECT 4 AS a) AS t",
                ["DOUBLE"],
            ),
            (
                "SELECT t.a FROM ((SELECT 1 AS a, 2 AS c FULL UNION ALL BY NAME ON (a) SELECT 2.5 AS a, 3 AS b) UNION ALL SELECT 4 AS a) AS t",
                ["DOUBLE"],
            ),
            (
                "SELECT t.a FROM (SELECT 1 AS a UNION ALL (SELECT 2 AS b UNION ALL SELECT 3, 4)) AS t",
                ["UNKNOWN"],
            ),
        ):
            with self.subTest(sql=sql):
                expression = annotate_types(parse_one(sql))
                self.assertEqual([s.type.sql() for s in expression.selects], expected_types)

        # ON controls output order as well as which names are retained.
        expression = annotate_types(
            parse_one(
                "SELECT t.a, t.b FROM (SELECT 1 AS a, 's' AS b UNION ALL "
                "(SELECT 'x' AS b, 2.5 AS a UNION ALL BY NAME ON (a, b) "
                "SELECT 3.5 AS a, 'y' AS b)) AS t",
                dialect="bigquery",
            ),
            dialect="bigquery",
        )
        self.assertEqual([s.type.sql() for s in expression.selects], ["DOUBLE", "VARCHAR"])

        # BigQuery: STRING coerces to temporal types in UNION
        for left, right, expected_type in (
            ("SELECT '2010-01-01' AS c", "SELECT DATE '2020-02-02' AS c", "DATE"),
            (
                "SELECT '2010-01-01 00:00:00' AS c",
                "SELECT DATETIME '2020-02-02 00:00:00' AS c",
                "DATETIME",
            ),
            ("SELECT '00:00:00' AS c", "SELECT TIME '00:01:00' AS c", "TIME"),
            (
                "SELECT '2010-01-01 00:00:00' AS c",
                "SELECT TIMESTAMP '2020-02-02 00:00:00' AS c",
                "TIMESTAMP",
            ),
        ):
            with self.subTest(f"left: {left}, right: {right}, expected: {expected_type}"):
                lr = annotate_types(
                    parse_one(
                        f"SELECT t.c FROM ({left} UNION ALL {right}) t(c)", dialect="bigquery"
                    ),
                    dialect="bigquery",
                )
                rl = annotate_types(
                    parse_one(
                        f"SELECT t.c FROM ({right} UNION ALL {left}) t(c)", dialect="bigquery"
                    ),
                    dialect="bigquery",
                )
                assert (
                    lr.selects[0].type
                    == rl.selects[0].type
                    == exp.DataType.build(expected_type, dialect="bigquery")
                )

    def test_values_annotation(self):
        for first, second, expected_type in (
            ("1::INT", "2::BIGINT", "BIGINT"),
            ("1", "NULL", "INT"),
            ("1", "2.5", "DOUBLE"),
            ("FOO()", "1", "UNKNOWN"),
        ):
            with self.subTest(f"first: {first}, second: {second}, expected: {expected_type}"):
                fs = annotate_types(
                    parse_one(f"SELECT t.c FROM (VALUES ({first}), ({second})) t(c)")
                )
                sf = annotate_types(
                    parse_one(f"SELECT t.c FROM (VALUES ({second}), ({first})) t(c)")
                )
                assert fs.selects[0].type == sf.selects[0].type == exp.DataType.build(expected_type)

        values = annotate_types(
            parse_one("SELECT t.a, t.b FROM (VALUES (NULL, 1), (7, 2.5), (8, NULL)) AS t(a, b)")
        )
        self.assertEqual(values.selects[0].type.this, exp.DataType.Type.INT)
        self.assertEqual(values.selects[1].type.this, exp.DataType.Type.DOUBLE)

        # Typed division must not truncate when a later row makes the column fractional
        optimized = optimizer.optimize(
            parse_one(
                "WITH t(a, b) AS (VALUES (7, 2), (7.5, 2)) SELECT a / b AS q FROM t",
                read="postgres",
            ),
            dialect="postgres",
        )
        self.assertNotIn("TRUNC", optimized.sql("duckdb"))

        # Parenthesized VALUES set operation operands are typed from their rows
        expression = optimizer.optimize(
            "SELECT x.a FROM (SELECT 1 AS a UNION ALL (VALUES (2.5))) AS x", dialect="duckdb"
        )
        self.assertTrue(expression.selects[0].is_type(exp.DType.DOUBLE))

    def test_udtf_annotation(self):
        table_udtf = parse_one(
            "SELECT * FROM TABLE(GENERATOR(ROWCOUNT => 100000))",
            read="snowflake",
        )
        self.assertEqual(
            annotate_types(table_udtf, dialect="snowflake").sql("snowflake"),
            "SELECT * FROM TABLE(GENERATOR(ROWCOUNT => 100000))",
        )

    def test_recursive_cte(self):
        query = parse_one(
            """
            with recursive t(n) AS
            (
              select 1
              union all
              select n + 1
              FROM t
              where n < 3
            ), y AS (
              select n
              FROM t
              union all
              select n + 1
              FROM y
              where n < 2
            )
            select * from y
            """
        )

        scope_t, scope_y = build_scope(query).cte_scopes
        self.assertEqual(set(scope_t.cte_sources), {"t"})
        self.assertEqual(set(scope_y.cte_sources), {"t", "y"})

    def test_recursive_cte_annotation(self):
        for anchor, expected in (
            ("SELECT 1 AS n", exp.DType.INT),
            (
                "SELECT 1 AS n UNION ALL SELECT CAST(2.5 AS DOUBLE) AS n",
                exp.DType.DOUBLE,
            ),
            ("SELECT 1 AS n UNION ALL SELECT 2 AS n, 3 AS m", exp.DType.UNKNOWN),
        ):
            sql = (
                f"WITH RECURSIVE t AS ({anchor} "
                "UNION ALL SELECT t.n AS n FROM t WHERE FALSE "
                "UNION ALL SELECT t.n AS n FROM t WHERE FALSE) SELECT t.n FROM t"
            )
            for qualified in (True, False):
                with self.subTest(sql=sql, qualified=qualified):
                    expression = parse_one(sql)
                    if qualified:
                        expression = qualify(expression)
                    annotate_types(expression)
                    # Both recursive branches must see the resolved anchor's output.
                    for column in expression.find_all(exp.Column):
                        self.assertTrue(column.is_type(expected), column.sql())

        expression = annotate_types(
            qualify(
                parse_one(
                    "WITH RECURSIVE t(n) AS ("
                    "SELECT 1 AS seed UNION ALL SELECT CAST(2.5 AS DOUBLE) AS widened "
                    "UNION ALL SELECT t.n AS other FROM t WHERE FALSE "
                    "UNION ALL SELECT t.n AS other FROM t WHERE FALSE) SELECT t.n FROM t"
                )
            )
        )
        for column in expression.find_all(exp.Column):
            self.assertTrue(column.is_type(exp.DType.DOUBLE), column.sql())

    def test_pushdown_projections_keeps_positionally_aliased_columns(self):
        # A column list on a derived table, CTE or LATERAL names the source's columns by
        # position, so the projections it covers can't be pruned or the names would shift
        for sql, expected in (
            (
                "SELECT t.c FROM (SELECT a, b FROM x) AS t(c, d)",
                "SELECT t.c FROM (SELECT a, b FROM x) AS t(c, d)",
            ),
            (
                "SELECT t.c FROM ((SELECT a, b FROM x)) AS t(c, d)",
                "SELECT t.c FROM ((SELECT a, b FROM x)) AS t(c, d)",
            ),
            (
                "SELECT t.c FROM (SELECT a, b FROM x UNION ALL SELECT b, c FROM y) AS t(c, d)",
                "SELECT t.c FROM (SELECT a, b FROM x UNION ALL SELECT b, c FROM y) AS t(c, d)",
            ),
            (
                "WITH t(c, d) AS (SELECT a, b FROM x) SELECT c FROM t",
                "WITH t(c, d) AS (SELECT a, b FROM x) SELECT c FROM t",
            ),
            (
                "SELECT t.c FROM LATERAL (SELECT a, b FROM x) AS t(c, d)",
                "SELECT t.c FROM LATERAL (SELECT a, b FROM x) AS t(c, d)",
            ),
            # BY NAME merges the operands by column name, so positions don't map onto them
            (
                "WITH t(c) AS (SELECT a, b FROM x UNION ALL BY NAME SELECT b, a FROM x) SELECT c FROM t",
                "WITH t(c) AS (SELECT a, b FROM x UNION ALL BY NAME SELECT b, a FROM x) SELECT c FROM t",
            ),
            # Columns beyond the list keep their own names and are pruned as usual
            (
                "SELECT t.c FROM (SELECT a, b FROM x) AS t(c)",
                "SELECT t.c FROM (SELECT a FROM x) AS t(c)",
            ),
        ):
            with self.subTest(sql):
                expression = optimizer.pushdown_projections.pushdown_projections(parse_one(sql))
                self.assertEqual(expression.sql(), expected)

    def test_pushdown_projections_keeps_recursive_cte_self_referenced_columns(self):
        # The recursive term joins on t.link, which the outer query never
        # selects; pruning it used to corrupt the CTE and crash merge_subqueries
        optimized = optimizer.optimize(
            parse_one(
                """
                WITH RECURSIVE t AS (
                  SELECT id, link FROM graph WHERE id = 1
                  UNION ALL
                  SELECT g.id, g.link FROM graph AS g, t WHERE g.id = t.link
                )
                SELECT id FROM t
                """,
                read="postgres",
            ),
            schema={"graph": {"id": "INT", "link": "INT"}},
            dialect="postgres",
        )

        cte = optimized.find(exp.CTE)
        self.assertIn("link", {select.alias_or_name for select in cte.this.selects})

    def test_pushdown_projections_prunes_non_self_referencing_ctes(self):
        # WITH RECURSIVE flags every chained CTE as recursive, but CTEs that don't
        # actually reference themselves are still prunable
        optimized = optimizer.optimize(
            parse_one(
                """
                WITH RECURSIVE t AS (
                  SELECT id, link FROM graph WHERE id = 1
                  UNION ALL
                  SELECT g.id, g.link FROM graph AS g, t WHERE g.id = t.link
                ), helper AS (
                  SELECT id, link, junk FROM graph LIMIT 5
                )
                SELECT t.id FROM t JOIN helper ON t.id = helper.id
                """,
                read="postgres",
            ),
            schema={"graph": {"id": "INT", "link": "INT", "junk": "INT"}},
            dialect="postgres",
        )

        t_cte, helper_cte = optimized.find_all(exp.CTE)
        self.assertEqual({s.alias_or_name for s in t_cte.this.selects}, {"id", "link"})
        self.assertEqual({s.alias_or_name for s in helper_cte.this.selects}, {"id"})

        # A db-qualified table that shares the CTE's name is not a self-reference
        optimized = optimizer.optimize(
            parse_one(
                """
                WITH RECURSIVE t AS (
                  SELECT id, link FROM db.t
                  UNION ALL
                  SELECT id, link FROM db.t
                )
                SELECT id FROM t
                """,
                read="postgres",
            ),
            schema={"db": {"t": {"id": "INT", "link": "INT"}}},
            dialect="postgres",
        )

        union = optimized.find(exp.CTE).this
        for side in (union.this, union.expression):
            self.assertEqual({s.alias_or_name for s in side.selects}, {"id"})

    def test_schema_with_spaces(self):
        schema = {
            "a": {
                "b c": "text",
                '"d e"': "text",
            }
        }

        self.assertEqual(
            optimizer.optimize(parse_one("SELECT * FROM a"), schema=schema),
            parse_one('SELECT "a"."b c" AS "b c", "a"."d e" AS "d e" FROM "a" AS "a"'),
        )

    def test_quotes(self):
        schema = {
            "example": {
                '"source"': {
                    "id": "text",
                    '"name"': "text",
                    '"payload"': "text",
                }
            }
        }

        expected = parse_one(
            """
            SELECT
             "source"."ID" AS "ID",
             "source"."name" AS "name",
             "source"."payload" AS "payload"
            FROM "EXAMPLE"."source" AS "source"
            """,
            read="snowflake",
        ).sql(pretty=True, dialect="snowflake")

        for func in (optimizer.qualify.qualify, optimizer.optimize):
            source_query = parse_one('SELECT * FROM example."source" AS "source"', read="snowflake")
            transformed = func(source_query, dialect="snowflake", schema=schema)
            self.assertEqual(transformed.sql(pretty=True, dialect="snowflake"), expected)

    def test_no_pseudocolumn_expansion(self):
        schema = {
            "a": {
                "a": "text",
                "b": "text",
                "_PARTITIONDATE": "date",
                "_PARTITIONTIME": "timestamp",
            }
        }

        self.assertEqual(
            optimizer.optimize(
                parse_one("SELECT * FROM a"),
                schema=MappingSchema(schema, dialect="bigquery"),
            ),
            parse_one('SELECT "a"."a" AS "a", "a"."b" AS "b" FROM "a" AS "a"'),
        )

    def test_semistructured(self):
        query = parse_one("select a.b:c from d", read="snowflake")
        qualified = optimizer.qualify.qualify(query, validate_qualify_columns=False)
        self.assertEqual(qualified.expressions[0].alias, "c")

    def test_gen(self):
        for func in exp.ALL_FUNCTIONS:
            self.assertIsInstance(optimizer.simplify.gen(func()), str)

        self.assertEqual(
            optimizer.simplify.gen(parse_one("SELECT a.$1 FROM t AS a", dialect="snowflake")),
            "SELECT :expressions,a.PARAMETER :this,1,:from_,FROM t AS a",
        )

    def test_gen_bracket(self):
        for sql, expected in (
            ("a[i]", "a[i]"),
            ("a[OFFSET(i)]", "a[i]:offset,0,:safe,False"),
            ("a[ORDINAL(i)]", "a[i]:offset,1,:safe,False"),
            ("a[SAFE_OFFSET(i)]", "a[i]:offset,0,:safe,True"),
            ("a[SAFE_ORDINAL(i)]", "a[i]:offset,1,:safe,True"),
        ):
            with self.subTest(sql=sql):
                self.assertEqual(
                    optimizer.simplify.gen(parse_one(sql, dialect="bigquery")), expected
                )

        for flag in ("returns_list_for_maps", "json_access"):
            with self.subTest(flag=flag):
                bracket = parse_one("a[i]")
                bracket.set(flag, True)
                self.assertEqual(optimizer.simplify.gen(bracket), f"a[i]:{flag},True")

        predicates = {
            f"a[{access}(i)] = 1" for access in ("OFFSET", "ORDINAL", "SAFE_OFFSET", "SAFE_ORDINAL")
        }
        expression = parse_one(" AND ".join(sorted(predicates)), dialect="bigquery")
        simplified = optimizer.simplify.simplify(expression)
        self.assertEqual({e.sql("bigquery") for e in simplified.flatten()}, predicates)

    def test_normalization_distance(self):
        def gen_expr(depth: int) -> exp.Expr:
            return parse_one(" OR ".join("a AND b" for _ in range(depth)))

        self.assertEqual(4, normalization_distance(gen_expr(2), max_=100))
        self.assertEqual(18, normalization_distance(gen_expr(3), max_=100))
        self.assertEqual(110, normalization_distance(gen_expr(10), max_=100))

    def test_manually_annotate_snowflake(self):
        dialect = "snowflake"
        schema = {
            "SCHEMA": {
                "TBL": {"COL": "INT", "col2": "VARCHAR"},
            }
        }
        example_query = 'SELECT * FROM "SCHEMA"."TBL"'

        expression = parse_one(example_query, dialect=dialect)
        qual = optimizer.qualify.qualify(expression, schema=schema, dialect=dialect)
        annotated = optimizer.annotate_types.annotate_types(qual, schema=schema, dialect=dialect)

        self.assertTrue(annotated.selects[0].is_type("INT"))
        self.assertTrue(annotated.selects[1].is_type("VARCHAR"))

    def test_annotate_table_as_struct_bigquery(self):
        dialect = "bigquery"
        schema = {"d": {"s": {"t": {"c1": "int64", "c2": "struct<f1 int64, f2 string>"}}}}

        def _annotate(query: str) -> exp.Expr:
            expression = parse_one(query, dialect=dialect)
            qual = optimizer.qualify.qualify(expression, schema=schema, dialect=dialect)
            return optimizer.annotate_types.annotate_types(qual, schema=schema, dialect=dialect)

        example_query = "SELECT t FROM d.s.t"
        annotated = _annotate(example_query)

        self.assertIsInstance(annotated.selects[0].this, exp.TableColumn)
        self.assertEqual(annotated.sql("bigquery"), "SELECT `t` AS `t` FROM `d`.`s`.`t` AS `t`")
        self.assertTrue(
            annotated.selects[0].is_type("STRUCT<c1 BIGINT, c2 STRUCT<f1 BIGINT, f2 TEXT>>")
        )

        example_query = "SELECT subq FROM (SELECT * from d.s.t) subq"
        annotated = _annotate(example_query)

        self.assertTrue(
            annotated.selects[0].is_type("STRUCT<c1 BIGINT, c2 STRUCT<f1 BIGINT, f2 TEXT>>")
        )

        example_query = "WITH t AS (SELECT 1 AS c) SELECT t FROM t"
        annotated = _annotate(example_query)

        self.assertTrue(annotated.selects[0].is_type("STRUCT<c INT>"))

        example_query = "WITH t AS (SELECT FOO() AS c) SELECT t FROM t"
        annotated = _annotate(example_query)

        self.assertTrue(annotated.selects[0].is_type("UNKNOWN"))

        for query in ("SELECT 'foo'", "(SELECT 'foo')"):
            query = f"SELECT ARRAY({query})"
            with self.subTest(f"Annotating '{query}' in BigQuery"):
                self.assertTrue(_annotate(query).selects[0].is_type("ARRAY<VARCHAR>"))

    def test_semi_anti_join(self):
        # - Do not remove semi/anti join
        # - Do not remove CTEs/subqueries that participate in anti/semi joins, even though they do not count as selected sources
        for join_kind in ("LEFT ANTI", "ANTI", "SEMI"):
            query = f"WITH x AS (SELECT 1 AS b UNION ALL SELECT 2 AS b) SELECT x.b FROM x {join_kind} JOIN (SELECT 1 AS b) AS sub ON x.b = sub.b"

            self.assertEqual(
                optimizer.optimize(query).sql(),
                f'WITH "x" AS (SELECT 1 AS "b" UNION ALL SELECT 2 AS "b"), "sub" AS (SELECT 1 AS "b") SELECT "x"."b" AS "b" FROM "x" AS "x" {join_kind} JOIN "sub" AS "sub" ON "sub"."b" = "x"."b"',
            )

    def test_qualify_group_by_conflict_bigquery(self):
        dialect = "bigquery"
        schema = {"custom_fields": {"id": "int", "col": "struct<fld string>"}}

        query = "SELECT id, ARRAY_AGG(col) AS custom_fields FROM custom_fields AS custom_fields GROUP BY id HAVING id >= 1"
        qual = optimizer.qualify.qualify(
            parse_one(query, dialect=dialect),
            schema=schema,
            dialect=dialect,
        )

        sql = qual.sql(dialect=dialect)
        self.assertEqual(
            sql,
            "SELECT `custom_fields`.`id` AS `id`, ARRAY_AGG(`custom_fields`.`col`) AS `custom_fields` FROM `custom_fields` AS `custom_fields` GROUP BY `id` HAVING `id` >= 1",
        )

        # The shadowed references stay qualified in the AST and only render bare in
        # dialects where projection aliases shadow source names
        group_col = qual.args["group"].find(exp.Column)
        self.assertEqual(group_col.table, "custom_fields")
        self.assertTrue(group_col.args.get("shadow"))
        self.assertEqual(
            qual.sql(dialect="duckdb"),
            'SELECT "custom_fields"."id" AS "id", ARRAY_AGG("custom_fields"."col") AS "custom_fields" FROM "custom_fields" AS "custom_fields" GROUP BY "custom_fields"."id" HAVING "custom_fields"."id" >= 1',
        )

        # A clause ref whose name matches a projection alias takes the alias-expansion path
        # instead of the branch above; the final sweep must still mark its colliding qualifier
        query = "SELECT custom_fields.id AS id, ARRAY_AGG(custom_fields.col) AS custom_fields FROM custom_fields AS custom_fields GROUP BY id HAVING id >= 1"
        qual = optimizer.qualify.qualify(
            parse_one(query, dialect=dialect),
            schema=schema,
            dialect=dialect,
        )
        self.assertEqual(
            qual.sql(dialect=dialect),
            "SELECT `custom_fields`.`id` AS `id`, ARRAY_AGG(`custom_fields`.`col`) AS `custom_fields` FROM `custom_fields` AS `custom_fields` GROUP BY `id` HAVING `id` >= 1",
        )

    def test_struct_annotation_bigquery(self):
        sql = """
        WITH t1 AS (SELECT 'foo' AS c),
             t2 AS (SELECT ARRAY_AGG(STRUCT(c)) AS arr FROM t1)
        SELECT arr[0].c FROM t2
        """

        query = parse_one(sql, dialect="bigquery")
        qualified = optimizer.qualify.qualify(query, dialect="bigquery")
        annotated = optimizer.annotate_types.annotate_types(qualified, dialect="bigquery")

        assert annotated.selects[0].type == exp.DataType.build("VARCHAR")

    def test_bigquery_unnest_alias_shadowing(self):
        """Test that BigQuery UNNEST table alias shadows column names from other tables."""
        sql = """
            SELECT timeline_date
            FROM UNNEST(GENERATE_DATE_ARRAY('2020-01-01', '2020-01-03')) AS timeline_date
            LEFT JOIN production_tier ON production_tier.timeline_date = timeline_date
        """
        schema = {"production_tier": {"timeline_date": "DATE", "id": "INT"}}

        result = optimizer.qualify.qualify(
            parse_one(sql, dialect="bigquery"),
            schema=schema,
            dialect="bigquery",
        )

        result_sql = result.sql(dialect="bigquery")
        self.assertEqual(
            result_sql,
            "SELECT `timeline_date` AS `timeline_date` "
            "FROM UNNEST(GENERATE_DATE_ARRAY('2020-01-01', '2020-01-03', INTERVAL '1' DAY)) AS `timeline_date` "
            "LEFT JOIN `production_tier` AS `production_tier` "
            "ON `production_tier`.`timeline_date` = `timeline_date`",
        )

    def test_struct_field_case_sensitivity_annotation(self):
        schema = {"t": {"struct_col": "STRUCT<fooBar STRING>"}}

        def _assert_dot_annotation(query: str, dialect: str, expected: exp.DataType.Type):
            parsed = parse_one(query, dialect=dialect)
            qualified = optimizer.qualify.qualify(parsed, schema=schema, dialect=dialect)
            annotated = optimizer.annotate_types.annotate_types(
                qualified, schema=schema, dialect=dialect
            )
            self.assertEqual(annotated.selects[0].type.this, expected)

        # BigQuery is case-insensitive: exact field name match
        _assert_dot_annotation(
            "SELECT struct_col.fooBar FROM t", "bigquery", exp.DataType.Type.TEXT
        )

        # BigQuery: lower case
        _assert_dot_annotation(
            "SELECT struct_col.foobar FROM t", "bigquery", exp.DataType.Type.TEXT
        )

        # BigQuery: different case
        _assert_dot_annotation(
            "SELECT struct_col.Foobar FROM t", "bigquery", exp.DataType.Type.TEXT
        )

        # ClickHouse is case-sensitive: exact field name match
        _assert_dot_annotation(
            "SELECT struct_col.fooBar FROM t", "clickhouse", exp.DataType.Type.TEXT
        )

        # ClickHouse: lower case
        _assert_dot_annotation(
            "SELECT struct_col.foobar FROM t", "clickhouse", exp.DataType.Type.UNKNOWN
        )

    def test_annotate_object_construct(self):
        sql = "SELECT OBJECT_CONSTRUCT('foo', 'bar', 'a b', 'c d') AS c"

        query = parse_one(sql, dialect="snowflake")
        annotated = optimizer.annotate_types.annotate_types(query, dialect="snowflake")

        self.assertEqual(
            annotated.selects[0].type.sql("snowflake"), 'OBJECT("foo" VARCHAR, "a b" VARCHAR)'
        )

    def test_nonnull_annotation(self):
        for literal_sql in ("1", "'foo'", "2.5"):
            with self.subTest(f"Test NULL annotation for literal: {literal_sql}"):
                sql = f"SELECT {literal_sql}"
                query = parse_one(sql)
                annotated = annotate_types(query)
                assert annotated.selects[0].meta.get("nonnull") is True

        schema = {"foo": {"id": "INT"}}

        operand_pairs = (
            ("1", "1", True),
            ("foo.id", "foo.id", None),
            ("1", "foo.id", None),
            ("foo.id", "1", None),
        )

        for predicate in (">", "<", ">=", "<=", "=", "!=", "<>", "LIKE", "NOT LIKE"):
            for operand1, operand2, nonnull in operand_pairs:
                sql_predicate = f"{operand1} {predicate} {operand2}"
                with self.subTest(f"Test NULL propagation for predicate: {predicate}"):
                    sql = f"SELECT {sql_predicate} FROM foo"
                    query = parse_one(sql)
                    annotated = annotate_types(query, schema=schema)
                    assert annotated.selects[0].meta.get("nonnull") is nonnull

        for predicate in ("IS NULL", "IS NOT NULL"):
            sql_predicate = f"foo.id {predicate}"
            with self.subTest(f"Test NULL propagation for predicate: {predicate}"):
                sql = f"SELECT {sql_predicate} FROM foo"
                query = parse_one(sql)
                annotated = annotate_types(query, schema=schema)
                assert annotated.selects[0].meta.get("nonnull") is True

        for connector in ("AND", "OR"):
            for predicate in (">", "<", ">=", "<=", "=", "!=", "<>", "LIKE", "NOT LIKE"):
                for operand1, operand2, nonnull in operand_pairs:
                    sql_predicate = f"({operand1} {predicate} {operand2})"
                    sql_connector = f"{sql_predicate} {connector} {sql_predicate}"
                    with self.subTest(
                        f"Test NULL propagation for connector: {connector} with predicates: {predicate}"
                    ):
                        sql = f"SELECT {sql_connector} FROM foo"
                        query = parse_one(sql)
                        annotated = annotate_types(query, schema=schema)
                        assert annotated.selects[0].meta.get("nonnull") is nonnull

        for unary in ("NOT", "-"):
            for value, nonnull in (("1", True), ("foo.id", None)):
                with self.subTest(f"Test NULL propagation for unary: {unary} with value: {value}"):
                    sql = f"SELECT {unary} {value} FROM foo"
                    query = parse_one(sql)
                    annotated = annotate_types(query, schema=schema)
                    assert annotated.selects[0].meta.get("nonnull") is nonnull

        ch_query = parse_one("select c1, c2 from t")
        ch_schema = {"t": {"c1": "Int32", "c2": "Nullable(Int32)"}}
        qualified_query = qualify_columns(ch_query, schema=ch_schema, dialect="clickhouse")
        annotated = annotate_types(qualified_query, schema=ch_schema, dialect="clickhouse")
        assert annotated.selects[0].meta.get("nonnull") is True
        assert annotated.selects[1].meta.get("nonnull") is None

    def test_outer_join_column_nullability(self):
        nonnull = exp.DataType.build("INT", nullable=False)
        schema = {table: {"x": nonnull} for table in ("a", "b", "c")}
        for sql, expected in (
            ("SELECT a.x, b.x FROM a JOIN b ON TRUE", (True, True)),
            ("SELECT a.x, b.x FROM a CROSS JOIN b", (True, True)),
            ("SELECT a.x FROM a LEFT SEMI JOIN b ON a.x = b.x", (True,)),
            ("SELECT a.x, b.x FROM a LEFT JOIN a AS b ON TRUE", (True, None)),
            ("SELECT a.x, b.x FROM a RIGHT JOIN b ON TRUE", (None, True)),
            ("SELECT a.x, b.x FROM a FULL OUTER JOIN b ON TRUE", (None, None)),
            ("SELECT a.x, b.x FROM a POSITIONAL JOIN b", (None, None)),
            ("SELECT a.x, b.x, c.x FROM a RIGHT JOIN b ON TRUE JOIN c ON TRUE", (None, True, True)),
            (
                "SELECT a.x, b.x, c.x FROM a JOIN (b RIGHT JOIN c ON TRUE) ON TRUE",
                (True, None, True),
            ),
            (
                "SELECT a.x, b.x, c.x FROM a LEFT JOIN (b JOIN c ON TRUE) ON TRUE",
                (True, None, None),
            ),
            (
                "SELECT a.x, b.x, c.x FROM (a JOIN b ON TRUE) RIGHT JOIN c ON TRUE",
                (None, None, True),
            ),
            ("SELECT q.x FROM (SELECT b.x AS x FROM a LEFT JOIN b ON TRUE) AS q", (None,)),
            (
                "WITH q AS (SELECT b.x AS x FROM b) "
                "SELECT (SELECT q.x), (SELECT q.x FROM q) FROM a LEFT JOIN q ON TRUE",
                (None, True),
            ),
        ):
            with self.subTest(sql=sql):
                query = annotate_types(parse_one(sql, dialect="duckdb"), schema=schema)
                columns = [projection.find(exp.Column) for projection in query.selects]
                self.assertEqual(tuple(col.meta_get("nonnull") for col in columns), expected)
                for col, flag in zip(columns, expected):
                    self.assertTrue(col.is_type(exp.DType.INT))
                    self.assertIs(col.type.args.get("nullable"), False if flag else None)

        self.assertIs(nonnull.args.get("nullable"), False)

    def test_reannotate_outer_join(self):
        schema = {"t": {"x": exp.DataType.build("INT", nullable=False)}}
        query = parse_one("SELECT NOT b.x = 1 FROM t AS a JOIN t AS b ON TRUE")
        predicate = query.selects[0]
        annotate_types(query, schema=schema)
        self.assertIs(predicate.meta_get("nonnull"), True)
        query.args["joins"][0].set("side", "LEFT")
        annotate_types(query, schema=schema)
        self.assertIsNone(predicate.meta_get("nonnull"))
        self.assertIsNone(predicate.this.meta_get("nonnull"))
        self.assertIsNone(predicate.find(exp.Column).meta_get("nonnull"))

    def test_projected_nullability(self):
        nonnull = exp.DataType.build("DECIMAL(10, 0)", nullable=False)
        schema = {"t": {"a": nonnull}}
        for projection, expected in (
            ("SELECT t.a AS v FROM t", True),
            ("SELECT NULLIF(t.a, t.a) AS v FROM t", None),
            ("SELECT t.a AS v FROM t UNION ALL SELECT t.a AS v FROM t", None),
        ):
            with self.subTest(projection=projection):
                query = qualify(
                    parse_one(f"WITH q AS ({projection}) SELECT q.v, q FROM q", dialect="duckdb"),
                    schema=schema,
                    dialect="duckdb",
                )
                annotate_types(query, schema=schema, dialect="duckdb")
                col = query.selects[0].this
                self.assertEqual(col.type.sql("duckdb"), "DECIMAL(10, 0)")
                self.assertIs(col.meta_get("nonnull"), expected)
                self.assertIs(col.type.args.get("nullable"), False if expected else None)
                field_type = query.selects[1].type.expressions[0].kind
                self.assertIs(field_type.args.get("nullable"), False if expected else None)
        self.assertIs(nonnull.args.get("nullable"), False)

        query = annotate_types(
            parse_one("WITH q AS (SELECT 1 AS x) SELECT q.x FROM q", dialect="clickhouse"),
            dialect="clickhouse",
        )
        self.assertEqual(query.selects[0].type.sql("clickhouse"), "UInt8")
        self.assertIs(query.selects[0].meta_get("nonnull"), True)

    def test_simplify_outer_join(self):
        struct = exp.DataType.build("STRUCT<flag BOOLEAN>", nullable=False)
        struct.expressions[0].kind.set("nullable", False)
        schema = {
            t: {
                "k": exp.DataType.build("INT", nullable=False),
                "flag": exp.DataType.build("BOOLEAN", nullable=False),
                "v": exp.DataType.build("DECIMAL(10, 0)", nullable=False),
                "s": struct,
            }
            for t in ("l", "r")
        }
        with duckdb.connect() as conn:
            for table, rows in (("l", "(1, FALSE), (2, TRUE)"), ("r", "(1, TRUE), (3, FALSE)")):
                conn.execute(
                    f"CREATE TABLE {table} (k INT NOT NULL, flag BOOLEAN NOT NULL, "
                    "v DECIMAL(10, 0) NOT NULL DEFAULT 1, "
                    "s STRUCT(flag BOOLEAN) NOT NULL DEFAULT {'flag': TRUE})"
                )
                conn.execute(f"INSERT INTO {table} (k, flag) VALUES {rows}")

            for sql in (
                "SELECT l.k FROM l LEFT JOIN r USING (k) WHERE r.flag OR NOT r.flag",
                "SELECT q.flag FROM (SELECT * FROM l LEFT JOIN r USING (k)) AS q "
                "WHERE q.flag OR NOT q.flag",
                "SELECT r.k FROM l RIGHT JOIN r USING (k) WHERE l.flag OR NOT l.flag",
                "SELECT l.k FROM l FULL JOIN r USING (k) WHERE r.flag OR NOT r.flag",
                "SELECT l.k FROM l LEFT JOIN r USING (k) WHERE r.flag OR (NOT r.flag AND l.k = 2)",
                "SELECT r.k = 1 AND r.k <> 1, r.k = 1 AND r.k + 1 = 0 FROM l LEFT JOIN r USING (k)",
                "WITH q AS (SELECT r.flag FROM l LEFT JOIN r USING (k) LIMIT 10) "
                "SELECT q.flag FROM q WHERE q.flag OR NOT q.flag",
                "SELECT q.v = 2 AND q.v <> 2 FROM "
                "(SELECT l.v + r.v AS v FROM l LEFT JOIN r USING (k) LIMIT 10) AS q",
                "SELECT q.flag FROM (SELECT r.s.flag AS flag FROM l LEFT JOIN r USING (k) LIMIT 10) q "
                "WHERE q.flag OR NOT q.flag",
                "SELECT q.v = 1 AND q.v <> 1 FROM (SELECT ARRAY[l.k][2] AS v FROM l LIMIT 10) q",
                "SELECT q.v = 1 AND q.v <> 1 FROM (SELECT (SELECT l.k FROM l WHERE FALSE) AS v "
                "UNION ALL SELECT l.k AS v FROM l) q",
                "SELECT q.v = 1 AND q.v <> 1 FROM (SELECT l.v FROM l UNION ALL "
                "SELECT r.v FROM l LEFT JOIN r USING (k)) q",
            ):
                with self.subTest(sql=sql):
                    optimized = optimizer.optimize(
                        sql, schema=schema, dialect="duckdb", constant_propagation=True
                    )
                    self.assertCountEqual(
                        conn.execute(optimized.sql("duckdb")).fetchall(),
                        conn.execute(sql).fetchall(),
                    )

    def test_case_sensitive_json_dot_access(self):
        schema = {
            "t": {
                "col": "JSON",
                "struct_col": "STRUCT<STRUCT<STRUCT<VARCHAR>>>",
            }
        }

        def _parse_and_optimize(query: str, dialect: str) -> exp.Expr:
            query = parse_one(query, dialect=dialect)
            optimized = optimizer.optimize(query, schema=schema, dialect=dialect)
            return optimized.sql(dialect=dialect)

        # BigQuery
        for dot_access in ("col.fOo.BaR.BaZ", "t.col.fOo.BaR.BaZ"):
            with self.subTest(f"Test case sensitive JSON dot access for BigQuery: {dot_access}"):
                dot_access_normalized = "`t`.`col`.`fOo`.`BaR`.`BaZ`"

                sql = _parse_and_optimize(
                    f"SELECT JSON_VALUE({dot_access}, '$') AS col FROM t", dialect="bigquery"
                )
                assert (
                    sql
                    == f"SELECT JSON_VALUE({dot_access_normalized}, '$') AS `col` FROM `t` AS `t`"
                )

                sql = _parse_and_optimize(f"SELECT {dot_access} AS col FROM t", dialect="bigquery")
                assert sql == f"SELECT {dot_access_normalized} AS `col` FROM `t` AS `t`"

        # BigQuery: STRUCT field accesses are still normalized
        sql = _parse_and_optimize(
            "SELECT struct_col.FlD1.flD2.FLD3 AS col FROM t", dialect="bigquery"
        )
        assert sql == "SELECT `t`.`struct_col`.`fld1`.`fld2`.`fld3` AS `col` FROM `t` AS `t`"

        # Databricks
        sql = _parse_and_optimize("SELECT col:A.a, col:a.A FROM t", dialect="databricks")
        assert sql == "SELECT `t`.`col`:A.a AS `a`, `t`.`col`:a.A AS `a` FROM `t` AS `t`"

        # Clickhouse
        sql = _parse_and_optimize("SELECT col.A.a, col.a.A FROM t", dialect="clickhouse")
        assert sql == 'SELECT "t"."col"."A"."a" AS "a", "t"."col"."a"."A" AS "A" FROM "t" AS "t"'

        # DuckDB
        sql = _parse_and_optimize("SELECT col.A.a, col.a.A FROM t", dialect="duckdb")
        assert sql == 'SELECT "t"."col"."A"."a" AS "a", "t"."col"."a"."A" AS "a" FROM "t" AS "t"'

        # Snowflake
        sql = _parse_and_optimize("SELECT col:A.a, col:a.A FROM t", dialect="snowflake")
        assert (
            sql
            == '''SELECT GET_PATH("T"."COL", 'A.a') AS "A", GET_PATH("T"."COL", 'a.A') AS "A" FROM "T" AS "T"'''
        )

        query = parse_one(
            "SELECT JSON_VALUE(item.id) FROM UNNEST(JSON_QUERY_ARRAY(PARSE_JSON('[{\"id\": 1}]'))) AS item",
            dialect="bigquery",
        )
        optimized = optimizer.optimize(query, dialect="bigquery")
        for i in optimized.find_all(exp.Identifier):
            self.assertNotIsInstance(i.this, exp.Identifier)
        assert (
            optimized.sql("bigquery")
            == "SELECT JSON_VALUE(`item`.`id`, '$') AS `_col_0` FROM UNNEST(JSON_QUERY_ARRAY(PARSE_JSON('[{\"id\": 1}]'), '$')) AS `item`"
        )

    def test_deep_ast_type_annotation(self):
        union_sql = "SELECT 1 UNION ALL " * 2000 + "SELECT 1"
        annotated = annotate_types(parse_one(union_sql))
        self.assertEqual(annotated.sql(), union_sql)
        self.assertEqual(annotated.selects[0].type.this, exp.DataType.Type.INT)

        binary_sql = "SELECT " + "t.a + " * 2000 + "t.a FROM t"
        annotated = annotate_types(parse_one(binary_sql), schema={"t": {"a": "INT"}})
        self.assertEqual(annotated.sql(), binary_sql)
        self.assertEqual(annotated.selects[0].type.this, exp.DataType.Type.INT)

    def test_null_coerce_annotation(self):
        null_sql = "SELECT t.foo FROM (SELECT CAST(1 AS BIGDECIMAL) AS foo UNION ALL SELECT NULL AS foo) AS t"
        annotated = parse_and_optimize(annotate_types, null_sql, "bigquery", dialect="bigquery")

        self.assertEqual(annotated.sql(), null_sql)
        self.assertEqual(annotated.selects[0].type.this, exp.DataType.Type.BIGDECIMAL)

        null_sql = "SELECT t.foo FROM (SELECT NULL AS foo UNION ALL SELECT CAST(1 AS BIGDECIMAL) AS foo) AS t"
        annotated = parse_and_optimize(annotate_types, null_sql, "bigquery", dialect="bigquery")
        self.assertEqual(annotated.sql(), null_sql)
        self.assertEqual(annotated.selects[0].type.this, exp.DataType.Type.BIGDECIMAL)

    def test_correlated_subqueries_annotation(self):
        correlated_sql = "SELECT (SELECT col) FROM t"

        query = parse_one(correlated_sql, dialect="bigquery")
        qualified = optimizer.qualify.qualify(
            query, dialect="bigquery", schema={"t": {"col": "BIGNUMERIC"}}
        )
        annotated = optimizer.annotate_types.annotate_types(
            qualified, dialect="bigquery", schema={"t": {"col": "BIGNUMERIC"}}
        )

        self.assertEqual(
            annotated.sql("bigquery"),
            "SELECT (SELECT `t`.`col` AS `col`) AS `_col_0` FROM `t` AS `t`",
        )
        assert annotated.selects[0].type == exp.DataType.build("BIGNUMERIC", dialect="bigquery")

        correlated_sql = """
        SELECT
        (
            SELECT
            MAX(u_x)
            FROM UNNEST([1, d_x]) AS u_x
            WHERE
            u_x < d_z
        ) AS c_i
        FROM (
        SELECT
            CAST(20 AS BIGNUMERIC) AS d_x,
            30 AS d_z
        ) AS d_t
        """

        query = parse_one(correlated_sql, dialect="bigquery")
        qualified = optimizer.qualify.qualify(
            query, dialect="bigquery", schema={"d_t": {"d_x": "STRING"}}
        )
        annotated = optimizer.annotate_types.annotate_types(
            qualified, dialect="bigquery", schema={"d_t": {"d_x": "STRING"}}
        )

        self.assertEqual(
            annotated.sql("bigquery"),
            "SELECT (SELECT MAX(`u_x`) AS `_col_0` FROM UNNEST([1, `d_t`.`d_x`]) AS `u_x` WHERE `u_x` < `d_t`.`d_z`) AS `c_i` FROM (SELECT CAST(20 AS BIGNUMERIC) AS `d_x`, 30 AS `d_z`) AS `d_t`",
        )
        assert annotated.selects[0].type == exp.DataType.build("BIGNUMERIC", dialect="bigquery")

        correlated_sql = "SELECT (SELECT col FROM t) as u FROM (SELECT 1 AS col) AS t"
        query = parse_one(correlated_sql)
        qualified = optimizer.qualify.qualify(query, schema={"t": {"col": "TEXT"}})
        annotated = optimizer.annotate_types.annotate_types(
            qualified, schema={"t": {"col": "TEXT"}}
        )

        self.assertEqual(
            annotated.sql(),
            'SELECT (SELECT "t"."col" AS "col" FROM "t" AS "t") AS "u" FROM (SELECT 1 AS "col") AS "t"',
        )
        assert annotated.selects[0].type == exp.DataType.build("TEXT")

    def test_order_by_alias_annotation(self):
        schema = {
            "t": {"x": "INT", "z": "TEXT", "category": "TEXT", "col": "INT"},
            "u": {"a": "INT", "x": "INT"},
        }

        def _order_types(sql):
            query = optimizer.qualify.qualify(parse_one(sql), schema=schema)
            annotated = optimizer.annotate_types.annotate_types(query, schema=schema)
            order = annotated.find(exp.Order)
            assert order, f"No ORDER BY found in: {sql}"
            return [o.this.type for o in order.expressions]

        INT = exp.DataType.build("INT")
        TEXT = exp.DataType.build("TEXT")
        BIGINT = exp.DataType.build("BIGINT")
        VARCHAR = exp.DataType.build("VARCHAR")

        # Basic alias resolution
        self.assertEqual(_order_types("SELECT x + 1 AS y FROM t ORDER BY y"), [INT])
        self.assertEqual(_order_types("SELECT x, z FROM t ORDER BY x"), [INT])
        self.assertEqual(
            _order_types("SELECT category, COUNT(*) AS cnt FROM t GROUP BY category ORDER BY cnt"),
            [BIGINT],
        )
        self.assertEqual(
            _order_types(
                "SELECT CASE WHEN x > 0 THEN 'a' ELSE 'b' END AS label FROM t ORDER BY label"
            ),
            [VARCHAR],
        )
        self.assertEqual(_order_types("SELECT CAST(x AS TEXT) AS s FROM t ORDER BY s"), [TEXT])

        # Alias shadows column name
        self.assertEqual(_order_types("SELECT z AS x FROM t ORDER BY x"), [TEXT])

        # Alias shadows column from joined table (ambiguous column, alias wins)
        self.assertEqual(_order_types("SELECT t.x + u.a AS a FROM t, u ORDER BY a"), [INT])

        # Alias shadows column across cross-join (u also has x)
        self.assertEqual(_order_types("SELECT t.z AS x FROM t, u ORDER BY x"), [TEXT])

        # CTE name collides with alias
        self.assertEqual(
            _order_types("WITH y AS (SELECT 999 AS v) SELECT x + 1 AS y FROM t ORDER BY y"),
            [INT],
        )

        # Column name equals alias name (self-referential guard)
        self.assertEqual(_order_types("SELECT x FROM t ORDER BY x"), [INT])

        # Multiple ORDER BY columns
        self.assertEqual(
            _order_types("SELECT x + 1 AS y, z AS w FROM t ORDER BY y, w"), [INT, TEXT]
        )

        # Sort modifiers
        self.assertEqual(_order_types("SELECT x + 1 AS y FROM t ORDER BY y DESC"), [INT])
        self.assertEqual(_order_types("SELECT x + 1 AS y FROM t ORDER BY y NULLS FIRST"), [INT])
        self.assertEqual(_order_types("SELECT x + 1 AS y FROM t ORDER BY y DESC NULLS LAST"), [INT])

        # Three-column sort with mixed ASC/DESC
        self.assertEqual(
            _order_types(
                "SELECT x + 1 AS y, z AS w, category AS c FROM t ORDER BY y ASC, w DESC, c ASC"
            ),
            [INT, TEXT, TEXT],
        )

        # Compound expressions using aliases
        self.assertEqual(_order_types("SELECT x + 1 AS y FROM t ORDER BY y + 1"), [INT])
        self.assertEqual(_order_types("SELECT x + 1 AS y FROM t ORDER BY (y + 1) * 2"), [INT])
        self.assertEqual(_order_types("SELECT x + 1 AS y FROM t ORDER BY ((y + 1) * 2) + 3"), [INT])
        self.assertEqual(_order_types("SELECT x + 1 AS y FROM t ORDER BY ABS(y + 1)"), [INT])
        self.assertEqual(
            _order_types("SELECT x + 1 AS y FROM t ORDER BY COALESCE(y, 0) + 1"), [INT]
        )
        self.assertEqual(
            _order_types("SELECT x AS a, z AS b FROM t ORDER BY CONCAT(b, CAST(a AS TEXT))"),
            [VARCHAR],
        )

        # Non-projected column in ORDER BY
        self.assertEqual(_order_types("SELECT x FROM t ORDER BY z"), [TEXT])

        # Mixed alias + expression
        self.assertEqual(_order_types("SELECT x + 1 AS y FROM t ORDER BY y, x + 2"), [INT, INT])

        # GROUP BY + ORDER BY alias
        self.assertEqual(_order_types("SELECT x + 1 AS y FROM t GROUP BY y ORDER BY y"), [INT])

        # Set operations
        self.assertEqual(
            _order_types("SELECT x AS y FROM t UNION ALL SELECT a FROM u ORDER BY y"),
            [INT],
        )
        self.assertEqual(
            _order_types("SELECT x AS y FROM t UNION SELECT a FROM u ORDER BY y"),
            [INT],
        )
        self.assertEqual(
            _order_types("SELECT x AS y FROM t INTERSECT SELECT a FROM u ORDER BY y"),
            [INT],
        )
        self.assertEqual(
            _order_types("SELECT x AS y FROM t EXCEPT SELECT a FROM u ORDER BY y"),
            [INT],
        )
        self.assertEqual(
            _order_types("SELECT x AS y FROM t UNION ALL SELECT a FROM u ORDER BY y + 1"),
            [INT],
        )
        self.assertEqual(
            _order_types("SELECT x AS y FROM t UNION ALL SELECT a FROM u ORDER BY 1"),
            [INT],
        )

        # Subquery with ORDER BY
        self.assertEqual(
            _order_types("SELECT * FROM (SELECT x AS y FROM t ORDER BY y) AS sub"),
            [INT],
        )

        # Window function alias (SUM is typed, unlike ROW_NUMBER)
        self.assertEqual(_order_types("SELECT SUM(x) OVER () AS s FROM t ORDER BY s"), [BIGINT])

        # Subquery-as-projection alias
        self.assertEqual(
            _order_types("SELECT (SELECT MAX(a) FROM u) AS m FROM t ORDER BY m"), [INT]
        )

        # Alias name collides with table name
        self.assertEqual(
            _order_types("SELECT (SELECT MAX(a) FROM u) AS u FROM t ORDER BY u"), [INT]
        )

        # Type coercion through lazy annotation
        self.assertEqual(
            _order_types(
                "SELECT CASE WHEN x > 0 THEN x ELSE CAST(x AS BIGINT) END AS y FROM t ORDER BY y"
            ),
            [BIGINT],
        )

        # Subquery in ORDER BY with alias name clash (inner col is table-qualified)
        self.assertEqual(
            _order_types("SELECT x AS a FROM t ORDER BY (SELECT MAX(a) FROM u)"), [INT]
        )

        # CAST in ORDER BY using alias
        self.assertEqual(_order_types("SELECT x AS y FROM t ORDER BY CAST(y AS TEXT)"), [TEXT])

        # Duplicate alias (last wins, consistent with _expand_alias_refs)
        self.assertEqual(_order_types("SELECT x AS y, z AS y FROM t ORDER BY y"), [TEXT])

        # Compound ORDER BY with subquery (reannotation skips inner scope)
        self.assertEqual(
            _order_types("SELECT x AS y FROM t ORDER BY y + (SELECT MAX(a) FROM u)"),
            [INT],
        )

        # Regression: correlated subquery — no recursion error
        sql = "SELECT (SELECT col) FROM t"
        query = optimizer.qualify.qualify(parse_one(sql), schema=schema)
        optimizer.annotate_types.annotate_types(query, schema=schema)

        # Regression: self-referential alias (BigQuery pseudocolumn pattern)
        sql = "SELECT _col AS _col FROM t"
        schema_ext = {"t": {"_col": "INT"}}
        query = optimizer.qualify.qualify(parse_one(sql), schema=schema_ext)
        optimizer.annotate_types.annotate_types(query, schema=schema_ext)

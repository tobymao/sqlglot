from sqlglot import ErrorLevel, ParseError, TokenError, UnsupportedError, exp, parse_one, transpile
from sqlglot.generator import logger as generator_logger
from sqlglot.optimizer import optimize
from sqlglot.optimizer.annotate_types import annotate_types
from sqlglot.optimizer.qualify import qualify
from tests.dialects.test_dialect import Validator


class TestTrino(Validator):
    dialect = "trino"

    def test_typed_array_subscripts(self):
        schema = {
            "t": {
                "a": "ARRAY(INT)",
                "b": "ARRAY(BIGINT)",
                "m": "MAP(INT, VARCHAR)",
                "n": "ARRAY(ARRAY(INT))",
            }
        }
        for source, element_type, targets in (
            ("ARRAY_UNION(a, b)", "BIGINT", {"spark": "ARRAY_UNION(t.a, t.b)[0]"}),
            ("MAP_VALUES(m)", "VARCHAR", {"spark": "MAP_VALUES(t.m)[0]"}),
            (
                "CONCAT(a, a)",
                "INT",
                {
                    "bigquery": "ARRAY_CONCAT(t.a, t.a)[0]",
                    "duckdb": "(t.a || t.a)[1]",
                    "spark": "CONCAT(t.a, t.a)[0]",
                },
            ),
            ("CONCAT(a, 2)", "INT", {"trino": "CONCAT(t.a, 2)[1]"}),
            ("CONCAT(2, a)", "INT", {"trino": "CONCAT(2, t.a)[1]"}),
            ("CONCAT(n, a)", "ARRAY<INT>", {"trino": "CONCAT(t.n, t.a)[1]"}),
            ("REVERSE(a)", "INT", {"duckdb": "LIST_REVERSE(t.a)[1]"}),
        ):
            with self.subTest(source=source):
                query = qualify(
                    parse_one(f"SELECT {source}[1] FROM t", read="trino"),
                    dialect="trino",
                    schema=schema,
                    quote_identifiers=False,
                )
                annotate_types(query, schema=schema, dialect="trino", overwrite_types=False)
                bracket = query.find(exp.Bracket)
                self.assertEqual(bracket.this.type, exp.DataType.build(f"ARRAY<{element_type}>"))
                for target, expected in targets.items():
                    self.assertEqual(bracket.sql(target), expected)

        # A CONCAT whose element type isn't fully known, or is the NULL type of an empty array,
        # stays VARCHAR, so the COALESCE or CASE fallback supplies the full type
        for source, expected in (
            (
                "SELECT COALESCE(CONCAT(ARRAY[1], MAX_BY(ARRAY[2], 1), ARRAY[3]), ARRAY[0])[1]",
                "SELECT COALESCE(CONCAT(ARRAY(1), MAX_BY(ARRAY(2), 1), ARRAY(3)), ARRAY(0))[0]",
            ),
            (
                "SELECT COALESCE(CONCAT(ARRAY[MAP(ARRAY['a'], ARRAY[ARRAY[10, 20]])], MAX_BY(ARRAY[MAP(ARRAY['a'], ARRAY[ARRAY[30, 40]])], 1)), ARRAY[MAP(ARRAY['a'], ARRAY[ARRAY[0, 0]])])[1]['a'][1]",
                "SELECT COALESCE(CONCAT(ARRAY(MAP_FROM_ARRAYS(ARRAY('a'), ARRAY(ARRAY(10, 20)))), MAX_BY(ARRAY(MAP_FROM_ARRAYS(ARRAY('a'), ARRAY(ARRAY(30, 40)))), 1)), ARRAY(MAP_FROM_ARRAYS(ARRAY('a'), ARRAY(ARRAY(0, 0)))))[0]['a'][0]",
            ),
            (
                "SELECT COALESCE(CONCAT(ARRAY[CAST(ROW(ARRAY[10, 20]) AS ROW(a ARRAY(INT)))], MAX_BY(ARRAY[CAST(ROW(ARRAY[30, 40]) AS ROW(a ARRAY(INT)))], 1)), ARRAY[CAST(ROW(ARRAY[0, 0]) AS ROW(a ARRAY(INT)))])[1].a[1]",
                "SELECT COALESCE(CONCAT(ARRAY(CAST(STRUCT(ARRAY(10, 20)) AS STRUCT<a: ARRAY<INT>>)), MAX_BY(ARRAY(CAST(STRUCT(ARRAY(30, 40)) AS STRUCT<a: ARRAY<INT>>)), 1)), ARRAY(CAST(STRUCT(ARRAY(0, 0)) AS STRUCT<a: ARRAY<INT>>)))[0].a[0]",
            ),
            (
                "SELECT COALESCE(CONCAT(ARRAY[MAP(ARRAY['a'], ARRAY[ARRAY[10, 20]])], ARRAY[MAP(ARRAY['a'], ARRAY[ARRAY[CAST(30 AS BIGINT), CAST(40 AS BIGINT)]])]), ARRAY[MAP(ARRAY['a'], ARRAY[ARRAY[CAST(0 AS BIGINT)]])])[1]['a'][1]",
                "SELECT COALESCE(CONCAT(ARRAY(MAP_FROM_ARRAYS(ARRAY('a'), ARRAY(ARRAY(10, 20)))), ARRAY(MAP_FROM_ARRAYS(ARRAY('a'), ARRAY(ARRAY(CAST(30 AS BIGINT), CAST(40 AS BIGINT)))))), ARRAY(MAP_FROM_ARRAYS(ARRAY('a'), ARRAY(ARRAY(CAST(0 AS BIGINT))))))[0]['a'][0]",
            ),
            (
                "SELECT COALESCE(CONCAT(ARRAY[ARRAY[1, 2]], MAX_BY(ARRAY[ARRAY[3]], 1)), ARRAY[ARRAY[0]])[1][1]",
                "SELECT COALESCE(CONCAT(ARRAY(ARRAY(1, 2)), MAX_BY(ARRAY(ARRAY(3)), 1)), ARRAY(ARRAY(0)))[0][0]",
            ),
            (
                "SELECT COALESCE(CONCAT(ARRAY[ARRAY[MAP(ARRAY['a'], ARRAY[ARRAY[10, 20]])]], MAX_BY(ARRAY[ARRAY[MAP(ARRAY['a'], ARRAY[ARRAY[30, 40]])]], 1)), ARRAY[ARRAY[MAP(ARRAY['a'], ARRAY[ARRAY[0, 0]])]])[1][1]['a'][1]",
                "SELECT COALESCE(CONCAT(ARRAY(ARRAY(MAP_FROM_ARRAYS(ARRAY('a'), ARRAY(ARRAY(10, 20))))), MAX_BY(ARRAY(ARRAY(MAP_FROM_ARRAYS(ARRAY('a'), ARRAY(ARRAY(30, 40))))), 1)), ARRAY(ARRAY(MAP_FROM_ARRAYS(ARRAY('a'), ARRAY(ARRAY(0, 0))))))[0][0]['a'][0]",
            ),
            (
                "SELECT COALESCE(CONCAT(ARRAY[ARRAY[CAST(ROW(ARRAY[10, 20]) AS ROW(a ARRAY(INT)))]], MAX_BY(ARRAY[ARRAY[CAST(ROW(ARRAY[30, 40]) AS ROW(a ARRAY(INT)))]], 1)), ARRAY[ARRAY[CAST(ROW(ARRAY[0, 0]) AS ROW(a ARRAY(INT)))]])[1][1].a[1]",
                "SELECT COALESCE(CONCAT(ARRAY(ARRAY(CAST(STRUCT(ARRAY(10, 20)) AS STRUCT<a: ARRAY<INT>>))), MAX_BY(ARRAY(ARRAY(CAST(STRUCT(ARRAY(30, 40)) AS STRUCT<a: ARRAY<INT>>))), 1)), ARRAY(ARRAY(CAST(STRUCT(ARRAY(0, 0)) AS STRUCT<a: ARRAY<INT>>))))[0][0].a[0]",
            ),
            (
                "WITH t AS (SELECT ARRAY[ARRAY[MAP(ARRAY['a'], ARRAY[ARRAY[10, 20]])]] AS a) SELECT COALESCE(CONCAT(t.a, t.a || t.a), t.a)[1][1]['a'][1] FROM t",
                "WITH t AS (SELECT ARRAY(ARRAY(MAP_FROM_ARRAYS(ARRAY('a'), ARRAY(ARRAY(10, 20))))) AS a) SELECT COALESCE(CONCAT(t.a, t.a || t.a), t.a)[0][0]['a'][0] FROM t",
            ),
            (
                "SELECT COALESCE(CONCAT(ARRAY[ARRAY[MAP(ARRAY['a'], ARRAY[ARRAY[10, 20]])]], ARRAY[ARRAY[MAP(ARRAY['a'], ARRAY[ARRAY[CAST(30 AS BIGINT), CAST(40 AS BIGINT)]])]]), ARRAY[ARRAY[MAP(ARRAY['a'], ARRAY[ARRAY[CAST(0 AS BIGINT)]])]])[1][1]['a'][1]",
                "SELECT COALESCE(CONCAT(ARRAY(ARRAY(MAP_FROM_ARRAYS(ARRAY('a'), ARRAY(ARRAY(10, 20))))), ARRAY(ARRAY(MAP_FROM_ARRAYS(ARRAY('a'), ARRAY(ARRAY(CAST(30 AS BIGINT), CAST(40 AS BIGINT))))))), ARRAY(ARRAY(MAP_FROM_ARRAYS(ARRAY('a'), ARRAY(ARRAY(CAST(0 AS BIGINT)))))))[0][0]['a'][0]",
            ),
            (
                "WITH t AS (SELECT ARRAY[ARRAY[1, 2]] AS a) SELECT COALESCE(CONCAT(t.a, t.a || t.a), t.a)[1][1] FROM t",
                "WITH t AS (SELECT ARRAY(ARRAY(1, 2)) AS a) SELECT COALESCE(CONCAT(t.a, t.a || t.a), t.a)[0][0] FROM t",
            ),
            (
                "SELECT (CASE WHEN FALSE THEN CONCAT(ARRAY[ARRAY[]], ARRAY[ARRAY[]]) ELSE ARRAY[ARRAY[1, 2]] END)[1][1] / 2",
                "SELECT CAST((CASE WHEN FALSE THEN CONCAT(ARRAY(ARRAY()), ARRAY(ARRAY())) ELSE ARRAY(ARRAY(1, 2)) END)[0][0] / 2 AS BIGINT)",
            ),
            (
                "SELECT (CASE WHEN FALSE THEN CONCAT(ARRAY[ARRAY[NULL]], ARRAY[ARRAY[NULL]]) ELSE ARRAY[ARRAY[1, 2]] END)[1][1] / 2",
                "SELECT CAST((CASE WHEN FALSE THEN CONCAT(ARRAY(ARRAY(NULL)), ARRAY(ARRAY(NULL))) ELSE ARRAY(ARRAY(1, 2)) END)[0][0] / 2 AS BIGINT)",
            ),
            (
                "SELECT (CASE WHEN FALSE THEN CONCAT(ARRAY[ARRAY[]], ARRAY[ARRAY[]]) ELSE ARRAY[ARRAY[ARRAY[10, 20]]] END)[1][1][1]",
                "SELECT (CASE WHEN FALSE THEN CONCAT(ARRAY(ARRAY()), ARRAY(ARRAY())) ELSE ARRAY(ARRAY(ARRAY(10, 20))) END)[0][0][0]",
            ),
            (
                "SELECT (CASE WHEN FALSE THEN CONCAT(ARRAY[ARRAY[NULL]], ARRAY[ARRAY[NULL]]) ELSE ARRAY[ARRAY[ARRAY[10, 20]]] END)[1][1][1]",
                "SELECT (CASE WHEN FALSE THEN CONCAT(ARRAY(ARRAY(NULL)), ARRAY(ARRAY(NULL))) ELSE ARRAY(ARRAY(ARRAY(10, 20))) END)[0][0][0]",
            ),
            (
                "SELECT (CASE WHEN FALSE THEN CONCAT(ARRAY[MAP(ARRAY['a'], ARRAY[NULL])], ARRAY[MAP(ARRAY['a'], ARRAY[NULL])]) ELSE ARRAY[MAP(ARRAY['a'], ARRAY[ARRAY[10, 20]])] END)[1]['a'][1]",
                "SELECT (CASE WHEN FALSE THEN CONCAT(ARRAY(MAP_FROM_ARRAYS(ARRAY('a'), ARRAY(NULL))), ARRAY(MAP_FROM_ARRAYS(ARRAY('a'), ARRAY(NULL)))) ELSE ARRAY(MAP_FROM_ARRAYS(ARRAY('a'), ARRAY(ARRAY(10, 20)))) END)[0]['a'][0]",
            ),
        ):
            with self.subTest(source=source):
                query = annotate_types(parse_one(source, read="trino"), dialect="trino")
                self.assertEqual(query.sql("spark"), expected)

        # MAP_VALUES of an unknown map has unknown elements, which the fallback doesn't narrow
        query = annotate_types(
            parse_one(
                "WITH t AS (SELECT MAP(ARRAY['a'], ARRAY[DOUBLE '1.0']) AS m) SELECT COALESCE(MAP_VALUES(MAX_BY(m, 1)), ARRAY[1, 2])[1] / 2 FROM t",
                read="trino",
            ),
            dialect="trino",
        )
        self.assertEqual(
            query.sql("duckdb"),
            "WITH t AS (SELECT MAP(['a'], [CAST('1.0' AS DOUBLE)]) AS m) SELECT COALESCE(MAP_VALUES(ARG_MAX(m, 1)), [1, 2])[1] / 2 FROM t",
        )
        query = optimize(
            parse_one(
                "WITH t AS (SELECT MAP(ARRAY['a'], ARRAY[BIGINT '3000000000']) AS m) SELECT TRY_CAST(COALESCE(MAP_VALUES(MAX_BY(m, 1)), ARRAY[1, 2]) AS ARRAY(INT)) FROM t",
                read="trino",
            ),
            dialect="trino",
            validate_qualify_columns=False,
        )
        self.assertEqual(
            query.sql("trino"),
            'WITH "t" AS (SELECT MAP(ARRAY[\'a\'], ARRAY[CAST(\'3000000000\' AS BIGINT)]) AS "m") SELECT TRY_CAST(COALESCE(MAP_VALUES(MAX_BY("t"."m", 1)), ARRAY[1, 2]) AS ARRAY(INTEGER)) AS "_col_0" FROM "t" AS "t"',
        )

    def test_hash_inputs(self):
        self.validate_all(
            "SELECT LOWER(TO_HEX(MD5(CAST(name AS VARBINARY)))) FROM t",
            read={"postgres": "SELECT MD5(name) FROM t"},
        )
        self.validate_all(
            "SELECT SHA256(TO_UTF8('abc'))",
            read={"postgres": "SELECT SHA256('abc')"},
        )

        query = parse_one("SELECT MD5(t.s), MD5(t.b) FROM t", read="postgres")
        annotate_types(query, schema={"t": {"s": "TEXT", "b": "BYTEA"}}, dialect="postgres")
        self.assertEqual(
            query.sql("trino"),
            "SELECT LOWER(TO_HEX(MD5(CAST(t.s AS VARBINARY)))), LOWER(TO_HEX(MD5(t.b))) FROM t",
        )

        binary_hash = self.validate_identity("MD5(CONCAT(x'00', x'FF'))")
        annotate_types(binary_hash, dialect="trino")
        self.assertEqual(binary_hash.this.type, exp.DataType.build("VARBINARY"))
        self.assertEqual(binary_hash.sql("trino"), "MD5(CONCAT(x'00', x'FF'))")
        self.assertEqual(binary_hash.sql("duckdb"), "UNHEX(MD5(UNHEX('00') || UNHEX('FF')))")
        self.assertEqual(binary_hash.sql("spark"), "UNHEX(MD5(CONCAT(X'00', X'FF')))")

        char_cast = annotate_types(
            self.parse_one(
                "TRY_CAST(CONCAT(CAST('x' AS CHAR(1)), CAST('y' AS CHAR(1))) AS INTEGER)"
            ),
            dialect="trino",
        )
        self.assertEqual(char_cast.this.type, exp.DataType.build("CHAR(2)"))
        self.assertEqual(
            char_cast.sql("snowflake"),
            "TRY_CAST(CONCAT(CAST('x' AS CHAR(1)), CAST('y' AS CHAR(1))) AS INT)",
        )

        self.assertEqual(
            optimize(
                self.parse_one("SELECT CAST(CONCAT(CHAR 'a', CHAR 'b') AS CHAR)"), dialect="trino"
            ).sql("trino"),
            "SELECT CAST(CONCAT(CAST('a' AS CHAR), CAST('b' AS CHAR)) AS CHAR) AS \"_col_0\"",
        )

        untyped_cast = annotate_types(
            self.parse_one("TRY_CAST(CONCAT(s, 'y', 'z') AS INTEGER)"), dialect="trino"
        )
        self.assertEqual(untyped_cast.sql("snowflake"), "TRY_CAST(CONCAT(s, 'y', 'z') AS INT)")
        self.validate_all(
            "LOWER(TO_HEX(MD5(CAST(CAST((CAST('abc' AS CHAR(3))) AS VARCHAR) AS VARBINARY))))",
            read={"postgres": "MD5((CAST('abc' AS CHAR(3))))"},
        )

    def test_hex_literal_whitespace(self):
        self.validate_identity("X'0 0\tF\nF\u00a0'", "x'00FF'")
        self.validate_identity("X' '", "x''")
        for invalid in ("X'0 FF'", "X'F\x1cF'"):
            with self.subTest(invalid=invalid), self.assertRaises(TokenError):
                self.parse_one(invalid)

    def test_reserved_keyword_identifiers(self):
        for name in ("current_date", "CURRENT_USER", "unnest", "listagg", "json_serialize"):
            with self.subTest(name=name):
                query = exp.select(exp.column(name)).from_(
                    exp.select(exp.Literal.number(42).as_(name)).subquery("t")
                )
                self.assertEqual(
                    query.sql("trino"), f'SELECT "{name}" FROM (SELECT 42 AS "{name}") AS t'
                )

        self.validate_all(
            "SELECT 1 AS execute",
            write={
                "athena": 'SELECT 1 AS "execute"',
                "presto": 'SELECT 1 AS "execute"',
                "trino": "SELECT 1 AS execute",
            },
        )

    def test_current_path(self):
        query = self.validate_identity(
            'SELECT CURRENT_PATH AS p, "CURRENT_PATH" AS c FROM (VALUES (42)) AS t("CURRENT_PATH")'
        )
        query.expressions[0].this.assert_is(exp.CurrentPath)
        query.expressions[1].this.assert_is(exp.Column)

    def test_interval_signed_string_amount(self):
        self.validate_all(
            "SELECT ts + INTERVAL -'6' DAY FROM t",
            write={
                "bigquery": "SELECT ts + INTERVAL '-6' DAY FROM t",
                "duckdb": "SELECT ts + INTERVAL '-6' DAY FROM t",
                "postgres": "SELECT ts + INTERVAL '-6 DAY' FROM t",
                "snowflake": "SELECT ts + INTERVAL '-6 DAY' FROM t",
                "trino": "SELECT ts + INTERVAL '-6' DAY FROM t",
            },
        )
        self.validate_all(
            "INTERVAL -'-6' DAY",
            write={
                "bigquery": "INTERVAL '6' DAY",
                "postgres": "INTERVAL '6 DAY'",
                "trino": "INTERVAL '6' DAY",
            },
        )
        self.validate_all(
            "INTERVAL -'1.5' SECOND",
            write={"trino": "INTERVAL '-1.5' SECOND"},
        )
        self.validate_all(
            "INTERVAL -'+6' DAY",
            write={"trino": "INTERVAL '-6' DAY"},
        )
        interval = self.validate_identity(
            "INTERVAL -'6' /* sqlglot.meta interval_audited */ DAY",
            "INTERVAL '-6' /* sqlglot.meta interval_audited */ DAY",
        )
        self.assertIs(interval.this.meta.get("interval_audited"), True)

        # A sign before a non-decimal or padded amount is left as a negation
        for sql in (
            "INTERVAL -'NaN' DAY",
            "INTERVAL -'1_0' DAY",
            "INTERVAL -'1e3' DAY",
            "INTERVAL -'abc' DAY",
            "INTERVAL -' 6 ' DAY",
        ):
            with self.subTest(sql):
                self.validate_identity(sql)
        # A multi-part amount keeps its leading sign as a negation rather than folding it into the string
        self.validate_identity("SELECT ts + INTERVAL -'1 02:03:04' DAY TO SECOND FROM t")
        self.validate_identity("INTERVAL -'1-2' YEAR TO MONTH")
        self.validate_identity("INTERVAL '-6' DAY")
        self.validate_identity("INTERVAL '6' DAY")

    def test_group_by_auto(self):
        self.validate_identity(
            "SELECT x, SUM(y) FROM (VALUES (1, 2), (1, 3)) AS t(x, y) GROUP BY AUTO"
        )
        self.validate_identity(
            'SELECT "auto", COUNT(*) FROM (VALUES (1), (1)) AS t("auto") GROUP BY "auto"'
        )
        self.validate_identity(
            "SELECT x, COUNT(*) FROM (VALUES (1, 2)) AS t(x, y) GROUP BY DISTINCT y, AUTO"
        )
        self.validate_all(
            'SELECT COUNT(*) FROM (VALUES (1), (1)) AS t("auto") GROUP BY "auto"',
            read={"athena": "SELECT COUNT(*) FROM (VALUES (1), (1)) AS t(auto) GROUP BY auto"},
        )

    def test_current_schema(self):
        self.validate_all(
            'SELECT CURRENT_SCHEMA, "current_schema" FROM (VALUES (42)) AS t("current_schema")',
            read={
                "duckdb": "SELECT CURRENT_SCHEMA(), current_schema FROM (VALUES (42)) AS t(current_schema)"
            },
            write={
                "duckdb": 'SELECT CURRENT_SCHEMA(), "current_schema" FROM (VALUES (42)) AS t("current_schema")'
            },
        )

    def test_show(self):
        self.validate_identity('SHOW SCHEMAS FROM "prod"').assert_is(exp.Show)
        self.validate_identity('SHOW TABLES FROM "prod"."public"').assert_is(exp.Show)
        self.validate_identity("SHOW COLUMNS FROM t LIKE 'c%'").assert_is(exp.Show)
        self.validate_identity('SHOW STATS FOR "prod"."public"."t"').assert_is(exp.Show)

    def test_execute(self):
        statement = self.validate_identity("EXECUTE prepared_query").assert_is(exp.Execute)
        self.assertEqual(statement.this, exp.to_identifier("prepared_query"))
        self.assertEqual(statement.name, "prepared_query")
        self.assertEqual(statement.expressions, [])

        self.validate_all(
            "EXECUTE prepared_query USING 1, 'a'",
            write={
                "presto": "EXECUTE prepared_query USING 1, 'a'",
                "trino": "EXECUTE prepared_query USING 1, 'a'",
            },
        )

        statement = self.validate_identity("EXECUTE _trino_go USING '', '', 101").assert_is(
            exp.Execute
        )
        self.assertEqual(
            statement.expressions,
            [exp.Literal.string(""), exp.Literal.string(""), exp.Literal.number(101)],
        )

        for sql, name in (
            ('EXECUTE "my stmt" USING 1', "my stmt"),
            ('EXECUTE " p " USING 1', " p "),
            ('EXECUTE "a""b" USING 1', 'a"b'),
            ('EXECUTE "IMMEDIATE" USING 1', "IMMEDIATE"),
            ("EXECUTE immediate USING 1", "immediate"),
            ("EXECUTE immediate", "immediate"),
        ):
            with self.subTest(sql=sql):
                statement = self.validate_identity(sql).assert_is(exp.Execute)
                self.assertEqual(statement.name, name)

        statement = self.validate_identity(
            "EXECUTE p USING 1 + 2, 'O''Brien', CAST(NULL AS VARCHAR)"
        )
        self.assertEqual(
            statement.expressions,
            [
                self.parse_one("1 + 2"),
                exp.Literal.string("O'Brien"),
                exp.cast(exp.Null(), "VARCHAR"),
            ],
        )

        for sql in (
            "EXECUTE",
            "EXECUTE 123",
            "EXECUTE 'p'",
            "EXECUTE p USING",
            "EXECUTE p USING , 1",
            "EXECUTE p USING 1,",
            "EXECUTE p USING 1,, 2",
            "EXECUTE p USING 1 AS x",
            "EXECUTE p USING 1 x",
            "EXECUTE p USING 1 FROM t",
            "EXECUTE p USING 1 LIMIT 1",
            "EXECUTE p FOO BAR",
        ):
            with self.subTest(sql=sql), self.assertRaises(ParseError):
                self.parse_one(sql)

    def test_execute_return_status(self):
        statement = parse_one("EXECUTE @status = prepared_query", dialect="tsql")
        with self.assertRaisesRegex(UnsupportedError, "Argument 'return_status'"):
            statement.sql("trino", unsupported_level=ErrorLevel.RAISE)

    def test_execute_comments(self):
        statements = [
            "EXECUTE stmt USING 7 /* job; 42 */",
            "EXECUTE stmt USING 8 -- job\n",
            "SELECT 1",
            "EXECUTE stmt USING\n/* before */ 9 -- done",
        ]
        generated = transpile(";\n".join(statements), read="trino", write="trino")
        self.assertEqual(
            generated,
            [
                "EXECUTE stmt USING 7 /* job; 42 */",
                "EXECUTE stmt USING 8 /* job */",
                "SELECT 1",
                "EXECUTE stmt USING 9 /* before */ /* done */",
            ],
        )

    def test_execute_immediate(self):
        probe = self.validate_identity("EXECUTE IMMEDIATE 'SELECT 1'").assert_is(
            exp.ExecuteImmediate
        )
        self.assertEqual(probe.this, exp.Literal.string("SELECT 1"))
        self.assertEqual(probe.expressions, [])

        sql = "EXECUTE IMMEDIATE 'SELECT ? AS x' USING 42"
        self.validate_all(sql, write={"athena": UnsupportedError, "presto": UnsupportedError})
        wrapper = self.validate_identity(sql)
        self.assertEqual(wrapper.this, exp.Literal.string("SELECT ? AS x"))
        self.assertEqual(wrapper.expressions, [exp.Literal.number(42)])

        wrapper = self.validate_identity(
            "EXECUTE IMMEDIATE 'WITH t AS (SELECT ? AS a) SELECT a, ''?'' AS marker, ? AS b FROM t' "
            "USING 1 + 2, 'O''Brien'"
        )
        self.assertEqual(
            wrapper.this.to_py(), "WITH t AS (SELECT ? AS a) SELECT a, '?' AS marker, ? AS b FROM t"
        )
        self.assertEqual(
            wrapper.expressions, [self.parse_one("1 + 2"), exp.Literal.string("O'Brien")]
        )

        for arguments in ("", ", 1", "1,", "1,, 2"):
            with self.subTest(arguments=arguments), self.assertRaises(ParseError):
                self.parse_one(f"EXECUTE IMMEDIATE 'SELECT ?' USING {arguments}")

    def test_array_remove(self):
        self.validate_all(
            "ARRAY_REMOVE(ARRAY[1, 2, NULL, 2], 2)",
            write={"clickhouse": "arrayFilter(_u -> NOT has([2], _u), [1, 2, NULL, 2])"},
        )
        for target in ("-1", "((2))", "-(1)"):
            with self.subTest(target=target):
                expr = self.parse_one(f"ARRAY_REMOVE(ARRAY[-1, 2], {target})")
                self.assertEqual(
                    expr.sql("clickhouse", unsupported_level=ErrorLevel.RAISE),
                    f"arrayFilter(_u -> NOT has([{target}], _u), [-1, 2])",
                )
                self.assertEqual(
                    expr.sql("duckdb"),
                    f"LIST_FILTER([-1, 2], LAMBDA _u : _u IS DISTINCT FROM {target})",
                )
        self.validate_all(
            "SELECT ARRAY_REMOVE(ARRAY[1, 2, NULL, 2], -target) FROM (VALUES (2), (NULL)) AS t(target)",
            write={"clickhouse": UnsupportedError},
        )

        # Trino coerces the elements and the removed value to a common type
        for target, expected in (
            (
                "CAST(1.5 AS DOUBLE)",
                "CASE WHEN CAST(1.5 AS DOUBLE) IS NULL THEN NULL ELSE LIST_FILTER([3, 4], LAMBDA _u : _u IS DISTINCT FROM CAST(1.5 AS DOUBLE)) END[1] / 2",
            ),
            (
                "4",
                "CAST(TRUNC(LIST_FILTER([3, 4], LAMBDA _u : _u IS DISTINCT FROM 4)[1] / 2) AS BIGINT)",
            ),
        ):
            with self.subTest(target=target):
                expr = self.parse_one(f"ARRAY_REMOVE(ARRAY[3, 4], {target})[1] / 2")
                self.assertEqual(annotate_types(expr, dialect="trino").sql("duckdb"), expected)

        # Element types that can't be coerced with certainty stay unknown
        for sql, expected in (
            (
                "ARRAY_REMOVE(ARRAY[CAST(3 AS DECIMAL(8, 1))], CAST(1.5 AS DOUBLE))",
                "ARRAY<UNKNOWN>",
            ),
            ("ARRAY_REMOVE(ARRAY[CAST(3 AS DECIMAL(8, 1))], x)", "ARRAY<UNKNOWN>"),
            ("ARRAY_REMOVE(ARRAY[CAST(3 AS DECIMAL(8, 1))], 1)", "ARRAY<UNKNOWN>"),
            (
                "ARRAY_EXCEPT(ARRAY[ARRAY[3, 4]], ARRAY[ARRAY[CAST(1.5 AS DOUBLE)]])",
                "ARRAY<ARRAY<DOUBLE>>",
            ),
            (
                "ARRAY_EXCEPT(ARRAY[MAP(ARRAY[1], ARRAY[3])], ARRAY[MAP(ARRAY[1], ARRAY[CAST(1.5 AS DOUBLE)])])",
                "ARRAY<UNKNOWN>",
            ),
            ("FLATTEN(ARRAY[ARRAY[3, 4], ARRAY[CAST(1.5 AS DOUBLE)]])", "ARRAY<DOUBLE>"),
        ):
            with self.subTest(sql=sql):
                expr = annotate_types(self.parse_one(sql), dialect="trino")
                self.assertEqual(expr.type.sql("trino"), exp.DataType.build(expected).sql("trino"))

    def test_table_query_function(self):
        self.validate_identity(
            "SELECT * FROM TABLE(sequence(start => 1, stop => 2))",
            "SELECT * FROM TABLE(SEQUENCE(start => 1, stop => 2))",
        )
        self.validate_identity(
            "WITH t AS (SELECT * FROM TABLE(sequence(start => 1, stop => 2))) TABLE t",
            "WITH t AS (SELECT * FROM TABLE(SEQUENCE(start => 1, stop => 2))) SELECT * FROM t",
        )

    def test_bigquery_functions(self):
        for trino_fn, part in (
            ("YEAR", "YEAR"),
            ("MONTH", "MONTH"),
            ("QUARTER", "QUARTER"),
            ("HOUR", "HOUR"),
            ("DAY", "DAY"),
            ("DAY_OF_MONTH", "DAY"),
            ("DAY_OF_YEAR", "DAYOFYEAR"),
            ("WEEK_OF_YEAR", "ISOWEEK"),
        ):
            with self.subTest(trino_fn):
                self.validate_all(
                    f"{trino_fn}(x)",
                    write={"bigquery": f"EXTRACT({part} FROM x)"},
                )

        # Trino's day_of_week is Monday=1..Sunday=7, BigQuery's DAYOFWEEK is Sunday=1..Saturday=7
        self.validate_all(
            "DAY_OF_WEEK(x) * 2",
            write={"bigquery": "(MOD(EXTRACT(DAYOFWEEK FROM x) + 5, 7) + 1) * 2"},
        )
        self.validate_all(
            "CAST(FROM_BASE(SUBSTR(TO_HEX(MD5(CAST(CAST(col AS VARCHAR) AS VARBINARY))),1,14),16) AS DECIMAL(38, 0))",
            write={
                "bigquery": "CAST(CAST(REGEXP_REPLACE(SUBSTRING(UPPER(TO_HEX(MD5(CAST(CAST(col AS STRING) AS BYTES)))), 1, 14), '^([+-]?)', '\\\\10x') AS INT64) AS BIGNUMERIC)",
            },
        )
        self.validate_all(
            "FROM_BASE('-ff', 16)",
            write={"bigquery": "CAST(REGEXP_REPLACE('-ff', '^([+-]?)', '\\\\10x') AS INT64)"},
        )
        for sql, expected in (
            ("APPROX_PERCENTILE(col, 1, 0.5)", "APPROX_QUANTILES(col, 2)[1]"),
            ("APPROX_PERCENTILE(col, 1, 0.5, 0.001)", "APPROX_QUANTILES(col, 2)[1]"),
            # APPROX_QUANTILES takes at most 100,000 buckets
            ("APPROX_PERCENTILE(col, 0.00001)", "APPROX_QUANTILES(col, 100000)[1]"),
            ("APPROX_PERCENTILE(col, 0.95)", "APPROX_QUANTILES(col, 20)[19]"),
        ):
            with self.subTest(sql):
                self.assertEqual(
                    parse_one(sql, read="trino").sql(
                        "bigquery", unsupported_level=ErrorLevel.RAISE
                    ),
                    expected,
                )

        for sql, expected, warning in (
            ("FROM_BASE(s, 2)", "FROM_BASE(s, 2)", "FROM_BASE is only supported for base 16"),
            (
                "APPROX_PERCENTILE(col, 2, 0.5)",
                "APPROX_QUANTILE(col, 0.5, 2)",
                "APPROX_QUANTILE needs a literal quantile and no weight",
            ),
            (
                "APPROX_PERCENTILE(col, w, 0.5)",
                "APPROX_QUANTILE(col, 0.5, w)",
                "APPROX_QUANTILE needs a literal quantile and no weight",
            ),
            (
                'APPROX_PERCENTILE(col, "1", 0.5)',
                "APPROX_QUANTILE(col, 0.5, `1`)",
                "APPROX_QUANTILE needs a literal quantile and no weight",
            ),
            (
                "APPROX_PERCENTILE(col, 2, 0.5, 0.01)",
                "APPROX_QUANTILE(col, 0.5, 0.01, 2)",
                "APPROX_QUANTILE needs a literal quantile and no weight",
            ),
            *(
                (
                    f"APPROX_PERCENTILE(col, {args})",
                    f"APPROX_QUANTILE(col, {args})",
                    "APPROX_QUANTILE needs a literal quantile and no weight",
                )
                for args in (
                    "q",
                    "-0.5",
                    "1.5",
                    "0.000001",
                    "1e-1000000",
                    "1e1000000000",
                    "0.50000000000000000000000000001",
                )
            ),
        ):
            with self.subTest(sql), self.assertLogs(generator_logger, level="WARNING") as cm:
                self.assertEqual(parse_one(sql, read="trino").sql("bigquery"), expected)
            self.assertIn(warning, cm.output[0])
            with self.assertRaises(UnsupportedError):
                parse_one(sql, read="trino").sql("bigquery", unsupported_level=ErrorLevel.RAISE)

    def test_approx_percentile(self):
        for weight in ("1", "w", "w + 1"):
            for quantile in ("0.5", "ARRAY[0.25, 0.5]"):
                with self.subTest(weight=weight, quantile=quantile):
                    expression = self.validate_identity(
                        f"APPROX_PERCENTILE(x, {weight}, {quantile})"
                    )
                    self.assertEqual(expression.args["weight"], self.parse_one(weight))
                    self.assertEqual(expression.args["quantile"], self.parse_one(quantile))
                    self.assertIsNone(expression.args.get("accuracy"))

    def test_format_datetime(self):
        self.validate_all(
            "FORMAT_DATETIME(t, 'y-MM-dd HH:mm:ss.SSS Z')",
            write={
                "bigquery": "FORMAT_DATE('%-Y-%m-%d %H:%M:%E3S %z', t)",
                "trino": "FORMAT_DATETIME(t, 'y-MM-dd HH:mm:ss.SSS Z')",
            },
        )
        self.validate_all(
            "FORMAT_DATETIME(t, 'yyyy-MM-dd HH:mm:ss.SSS')",
            write={
                "bigquery": "FORMAT_DATE('%F %H:%M:%E3S', t)",
                "trino": "FORMAT_DATETIME(t, 'yyyy-MM-dd HH:mm:ss.SSS')",
            },
        )
        self.validate_all(
            "FORMAT_DATETIME(t, 'mm:ss.SSS')",
            write={
                "bigquery": "FORMAT_DATE('%M:%E3S', t)",
                "trino": "FORMAT_DATETIME(t, 'mm:ss.SSS')",
            },
        )
        self.validate_all(
            "FORMAT_DATETIME(t, 'EEEE, MMMM dd yyyy hh:mm a, DDD')",
            write={
                "bigquery": "FORMAT_DATE('%A, %B %d %Y %I:%M %p, %j', t)",
                "trino": "FORMAT_DATETIME(t, 'EEEE, MMMM dd yyyy hh:mm a, DDD')",
            },
        )
        self.validate_all(
            "FORMAT_DATETIME(CAST(t AS TIMESTAMP WITH TIME ZONE) AT TIME ZONE 'America/Los_Angeles', 'yyyy-MM-dd HH:mm:ss.SSS')",
            write={
                "bigquery": "FORMAT_DATE('%F %H:%M:%E3S', TIMESTAMP(DATETIME(CAST(t AS TIMESTAMP), 'America/Los_Angeles')))",
            },
        )

        # Joda's y is the year without padding, so it differs from yyyy before year 1000
        self.validate_all(
            "FORMAT_DATETIME(t, 'y-MM')",
            write={
                "bigquery": "FORMAT_DATE('%-Y-%m', t)",
                "trino": "FORMAT_DATETIME(t, 'y-MM')",
            },
        )
        self.validate_all(
            "FORMAT_DATETIME(t, 'y/yyyy/yy')",
            write={
                "bigquery": "FORMAT_DATE('%-Y/%Y/%y', t)",
                "trino": "FORMAT_DATETIME(t, 'y/yyyy/yy')",
            },
        )
        self.assertNotEqual(
            parse_one("FORMAT_DATETIME(t, 'y')", read="trino"),
            parse_one("FORMAT_DATETIME(t, 'yyyy')", read="trino"),
        )
        optimized = optimize(
            parse_one(
                "SELECT COUNT(*) FROM (VALUES (TIMESTAMP '0005-01-02 12:34:00')) AS a(t) "
                "WHERE FORMAT_DATETIME(t, 'y') = '0005' OR FORMAT_DATETIME(t, 'yyyy') = '0005'",
                read="trino",
            ),
            dialect="trino",
        )
        self.assertIn(
            """WHERE FORMAT_DATETIME("a"."t", 'y') = '0005' OR FORMAT_DATETIME("a"."t", 'yyyy') = '0005'""",
            optimized.sql("trino"),
        )

        # Empty formats, and formats with quoted text, a literal % or a field without a mapping,
        # are left as is
        for fmt in (
            "",
            "yyyy-MM-dd''T''HH",
            "%Y",
            "yyy",
            "DD",
            "yyyyy",
            "G",
            "d MMM yyyy",
            "SSS",
            "ss.SSSSSS",
            "HH:mm z",
            "HH:mm ZZ",
            "HH:mm ZZZ",
        ):
            with self.subTest(fmt=fmt):
                expression = self.validate_identity(f"FORMAT_DATETIME(t, '{fmt}')")
                self.assertIsInstance(expression, exp.Anonymous)

    def test_decimal_beyond_numeric_range(self):
        # BigQuery's NUMERIC holds at most 29 integer digits and 9 fractional digits
        self.validate_all(
            "CAST(x AS DECIMAL(30, 0))",
            write={"bigquery": "CAST(x AS BIGNUMERIC)"},
        )
        self.validate_all(
            "CAST(x AS DECIMAL(29, 0))",
            write={"bigquery": "CAST(x AS NUMERIC)"},
        )
        self.validate_all(
            "CAST(x AS DECIMAL(20, 10))",
            write={"bigquery": "CAST(x AS BIGNUMERIC)"},
        )
        for sql in ("CAST(x AS DECIMAL(p, 0))", "CAST(x AS DECIMAL(38, s))"):
            with self.subTest(sql):
                self.validate_all(sql, write={"bigquery": "CAST(x AS NUMERIC)"})
        self.validate_all(
            "CAST(x AS DECIMAL(38))",
            write={"bigquery": "CAST(x AS BIGNUMERIC)"},
        )

    def test_fetch(self):
        self.validate_identity(
            "SELECT * FROM t ORDER BY x FETCH FIRST 1 ROW ONLY",
            "SELECT * FROM t ORDER BY x FETCH FIRST 1 ROWS ONLY",
        )
        self.validate_identity(
            "SELECT * FROM t ORDER BY x FETCH NEXT 1 ROW WITH TIES",
            "SELECT * FROM t ORDER BY x FETCH NEXT 1 ROWS WITH TIES",
        )
        self.validate_identity(
            "SELECT * FROM t ORDER BY x OFFSET 1 ROW FETCH NEXT 1 ROW ONLY",
            "SELECT * FROM t ORDER BY x OFFSET 1 FETCH NEXT 1 ROWS ONLY",
        )
        self.validate_identity(
            "SELECT * FROM t ORDER BY x FETCH FIRST ROW ONLY",
            "SELECT * FROM t ORDER BY x FETCH FIRST ROWS ONLY",
        )

    def test_concat_ws(self):
        self.validate_identity("SELECT CONCAT_WS('-', ARRAY['a', NULL, 'b'])")
        self.validate_identity("SELECT CONCAT_WS('-', CAST(NULL AS ARRAY(VARCHAR)))")

        for source, target in (
            (
                "CONCAT_WS('', ARRAY('a', 'b'))",
                "CONCAT_WS('', COALESCE(CAST(ARRAY['a', 'b'] AS ARRAY(VARCHAR)), ARRAY[]))",
            ),
            (
                "CONCAT_WS('-', ARRAY('a', NULL, '', 'b'))",
                "CONCAT_WS('-', COALESCE(CAST(ARRAY['a', NULL, '', 'b'] AS ARRAY(VARCHAR)), ARRAY[]))",
            ),
            (
                "CONCAT_WS('-', ARRAY())",
                "CONCAT_WS('-', COALESCE(CAST(ARRAY[] AS ARRAY(VARCHAR)), ARRAY[]))",
            ),
            (
                "CONCAT_WS('-', CAST(NULL AS ARRAY<STRING>))",
                "CONCAT_WS('-', COALESCE(TRY_CAST(NULL AS ARRAY(VARCHAR)), ARRAY[]))",
            ),
            (
                "CONCAT_WS(NULL, CAST(NULL AS ARRAY<STRING>))",
                "CONCAT_WS(NULL, COALESCE(TRY_CAST(NULL AS ARRAY(VARCHAR)), ARRAY[]))",
            ),
            (
                "CONCAT_WS('-', ARRAY('abc', 'def'), 'ghi')",
                "CONCAT_WS('-', CONCAT(COALESCE(CAST(ARRAY['abc', 'def'] AS ARRAY(VARCHAR)), "
                "ARRAY[]), ARRAY[CAST('ghi' AS VARCHAR)]))",
            ),
            (
                "CONCAT_WS('-', ARRAY('abc', 'def'), ARRAY('bla', 'bob'))",
                "CONCAT_WS('-', CONCAT(COALESCE(CAST(ARRAY['abc', 'def'] AS ARRAY(VARCHAR)), "
                "ARRAY[]), COALESCE(CAST(ARRAY['bla', 'bob'] AS ARRAY(VARCHAR)), ARRAY[])))",
            ),
            (
                "CONCAT_WS('-', 'x', ARRAY(), ARRAY(NULL), CAST(NULL AS ARRAY<STRING>), NULL, 'y')",
                "CONCAT_WS('-', CONCAT(ARRAY[CAST('x' AS VARCHAR)], "
                "COALESCE(CAST(ARRAY[] AS ARRAY(VARCHAR)), ARRAY[]), "
                "COALESCE(CAST(ARRAY[NULL] AS ARRAY(VARCHAR)), ARRAY[]), "
                "COALESCE(TRY_CAST(NULL AS ARRAY(VARCHAR)), ARRAY[]), "
                "ARRAY[CAST(NULL AS VARCHAR)], ARRAY[CAST('y' AS VARCHAR)]))",
            ),
            (
                "CONCAT_WS('-', 1, NULL, 'a')",
                "CONCAT_WS('-', CAST(1 AS VARCHAR), CAST(NULL AS VARCHAR), CAST('a' AS VARCHAR))",
            ),
        ):
            with self.subTest(source=source):
                self.validate_all(f"SELECT {target}", read={"spark": f"SELECT {source}"})
                parse_one(source, read="spark").sql("trino", unsupported_level=ErrorLevel.RAISE)

    def test_concat_ws_typed(self):
        for a_type, b_type, expected in (
            (
                "ARRAY<STRING>",
                "STRING",
                "CONCAT_WS(t.sep, CONCAT(COALESCE(CAST(t.a AS ARRAY(VARCHAR)), ARRAY[]), "
                "ARRAY[CAST(t.b AS VARCHAR)]))",
            ),
            (
                "ARRAY<STRING>",
                "ARRAY<STRING>",
                "CONCAT_WS(t.sep, CONCAT(COALESCE(CAST(t.a AS ARRAY(VARCHAR)), ARRAY[]), "
                "COALESCE(CAST(t.b AS ARRAY(VARCHAR)), ARRAY[])))",
            ),
            (
                "ARRAY<INT>",
                "INT",
                "CONCAT_WS(t.sep, CONCAT(COALESCE(CAST(t.a AS ARRAY(VARCHAR)), ARRAY[]), "
                "ARRAY[CAST(t.b AS VARCHAR)]))",
            ),
        ):
            with self.subTest(a_type=a_type, b_type=b_type):
                expression = annotate_types(
                    parse_one("SELECT CONCAT_WS(t.sep, t.a, t.b) FROM t", read="spark"),
                    schema={"t": {"sep": "STRING", "a": a_type, "b": b_type}},
                    dialect="spark",
                )
                self.assertEqual(
                    expression.sql("trino", unsupported_level=ErrorLevel.RAISE),
                    f"SELECT {expected} FROM t",
                )

    def test_concat_ws_unknown_types(self):
        for sql in (
            "SELECT CONCAT_WS('-', t.a, t.b) FROM t",
            "SELECT CONCAT_WS('-', ARRAY('a'), t.b) FROM t",
        ):
            for annotated in (False, True):
                with self.subTest(sql=sql, annotated=annotated):
                    expression = parse_one(sql, read="spark")
                    if annotated:
                        expression = annotate_types(expression, dialect="spark")

                    with self.assertLogs(generator_logger) as logs:
                        expression.sql("trino")
                    self.assertIn("CONCAT_WS with unknown argument types", logs.output[0])

                    with self.assertRaisesRegex(UnsupportedError, "unknown argument types"):
                        expression.sql("trino", unsupported_level=ErrorLevel.RAISE)

    def test_temporal_literal_precision(self):
        for kind, value in (("TIMESTAMP", "2020-01-01 00:00:00"), ("TIME", "12:00:00")):
            for zone in ("", " +02:00"):
                suffix = " WITH TIME ZONE" if zone else ""
                for precision, fraction in enumerate(("", ".1", ".10", ".100")):
                    with self.subTest(kind=kind, zone=zone, precision=precision):
                        literal = f"'{value}{fraction}{zone}'"
                        self.validate_all(
                            f"SELECT {kind} {literal}",
                            write={
                                "presto": f"SELECT CAST({literal} AS {kind}{suffix})",
                                "trino": f"SELECT CAST({literal} AS {kind}({precision}){suffix})",
                            },
                        )

                for precision in ("", "(0)", "(2)", "(6)"):
                    self.validate_identity(
                        f"SELECT CAST('{value}.123{zone}' AS {kind}{precision}{suffix})"
                    )

        self.validate_identity(
            "SELECT TIMESTAMP '2020-01-01'",
            "SELECT CAST('2020-01-01' AS TIMESTAMP(0))",
        )
        self.validate_identity(
            "SELECT DATE_ADD('MILLISECOND', 1, TIMESTAMP '2020-01-01 00:00:00')",
            "SELECT DATE_ADD('MILLISECOND', 1, CAST('2020-01-01 00:00:00' AS TIMESTAMP(0)))",
        )

    def test_trino(self):
        self.validate_identity("REFRESH MATERIALIZED VIEW mynamespace.test_view")
        self.validate_identity("JSON_QUERY(m.properties, 'lax $.area' OMIT QUOTES NULL ON ERROR)")
        self.validate_identity("JSON_EXTRACT(content, json_path)")
        self.validate_identity("JSON_QUERY(content, 'lax $.HY.*')")
        self.validate_identity("JSON_QUERY(content, 'strict $.HY.*' WITH WRAPPER)")
        self.validate_identity("JSON_QUERY(content, 'strict $.HY.*' WITH ARRAY WRAPPER)")
        self.validate_identity("JSON_QUERY(content, 'strict $.HY.*' WITH UNCONDITIONAL WRAPPER)")
        self.validate_identity("JSON_QUERY(content, 'strict $.HY.*' WITHOUT CONDITIONAL WRAPPER)")
        self.validate_identity("JSON_QUERY(description, 'strict $.comment' KEEP QUOTES)")
        self.validate_identity(
            "JSON_QUERY(description, 'strict $.comment' OMIT QUOTES ON SCALAR STRING)"
        )
        self.validate_identity(
            "JSON_QUERY(content, 'strict $.HY.*' WITH UNCONDITIONAL WRAPPER KEEP QUOTES)"
        )
        self.validate_identity(
            "SELECT TIMESTAMP '2012-10-31 01:00 -2'",
            "SELECT CAST('2012-10-31 01:00 -2' AS TIMESTAMP(0) WITH TIME ZONE)",
        )
        self.validate_identity(
            "SELECT TIMESTAMP '2012-10-31 01:00 +2'",
            "SELECT CAST('2012-10-31 01:00 +2' AS TIMESTAMP(0) WITH TIME ZONE)",
        )
        self.validate_identity(
            "SELECT TIMESTAMP '2026-03-01 00:00:00.1234'",
            "SELECT CAST('2026-03-01 00:00:00.1234' AS TIMESTAMP(4))",
        )
        self.validate_identity(
            "SELECT TIMESTAMP '2026-03-01 00:00:00.123456789'",
            "SELECT CAST('2026-03-01 00:00:00.123456789' AS TIMESTAMP(9))",
        )
        self.validate_identity(
            "SELECT TIMESTAMP '2026-03-01 00:00:00.1234 +02:00'",
            "SELECT CAST('2026-03-01 00:00:00.1234 +02:00' AS TIMESTAMP(4) WITH TIME ZONE)",
        )
        self.validate_identity(
            "SELECT TIME '01:02:03.1234'",
            "SELECT CAST('01:02:03.1234' AS TIME(4))",
        )

        self.validate_identity(
            "SELECT TIME '01:02:03.456 -08:00'",
            "SELECT CAST('01:02:03.456 -08:00' AS TIME(3) WITH TIME ZONE)",
        )
        self.validate_identity(
            "SELECT TIME '01:02:03.456'",
            "SELECT CAST('01:02:03.456' AS TIME(3))",
        )

        self.validate_all(
            "SELECT TIME '01:02:03.456 -08:00'",
            write={
                "duckdb": "SELECT CAST('01:02:03.456 -08:00' AS TIMETZ)",
                "trino": "SELECT CAST('01:02:03.456 -08:00' AS TIME(3) WITH TIME ZONE)",
            },
        )

        self.validate_all(
            "SELECT FROM_ISO8601_TIMESTAMP_NANOS('2020-05-11T11:15:05.000000000')",
            write={
                "duckdb": "SELECT CAST('2020-05-11T11:15:05.000000000' AS TIMESTAMPTZ)",
                "trino": "SELECT FROM_ISO8601_TIMESTAMP_NANOS('2020-05-11T11:15:05.000000000')",
                "snowflake": "SELECT CAST('2020-05-11T11:15:05.000000000' AS TIMESTAMPTZ)",
                "spark": "SELECT CAST('2020-05-11T11:15:05.000000000' AS TIMESTAMP)",
                "databricks": "SELECT CAST('2020-05-11T11:15:05.000000000' AS TIMESTAMP)",
                "bigquery": "SELECT CAST('2020-05-11T11:15:05.000000000' AS TIMESTAMP)",
            },
        )
        self.validate_all(
            "SELECT TIMESTAMP '2012-10-31 01:00:00 +02:00'",
            write={
                "duckdb": "SELECT CAST('2012-10-31 01:00:00 +02:00' AS TIMESTAMPTZ)",
                "trino": "SELECT CAST('2012-10-31 01:00:00 +02:00' AS TIMESTAMP(0) WITH TIME ZONE)",
            },
        )
        self.validate_all(
            "SELECT FORMAT('%s', 123)",
            write={
                "duckdb": "SELECT FORMAT('{}', 123)",
                "snowflake": "SELECT TO_CHAR(123)",
                "trino": "SELECT FORMAT('%s', 123)",
            },
        )

        self.validate_identity(
            "SELECT * FROM tbl MATCH_RECOGNIZE (PARTITION BY id ORDER BY col MEASURES FIRST(col, 2) AS col1, LAST(col, 2) AS col2 PATTERN (B* A) DEFINE A AS col = 1)"
        )

        self.validate_identity("SELECT VERSION()")

    def test_match_recognize(self):
        clause = "MATCH_RECOGNIZE (PARTITION BY x ORDER BY y PATTERN (A+) DEFINE A AS y > 0)"

        self.validate_identity(f"SELECT * FROM a AS o {clause} m JOIN b ON m.x = b.x")
        self.validate_identity(f"SELECT * FROM a JOIN b {clause} m ON a.x = m.x")
        self.validate_identity(f"SELECT * FROM a {clause} m JOIN b {clause} n ON m.x = n.x")
        self.validate_identity(f"SELECT * FROM a {clause} m, b {clause} n")
        self.validate_identity(f"SELECT * FROM (a {clause} m)")
        self.validate_identity(f"SELECT * FROM (a {clause} m JOIN b ON m.x = b.x)")
        self.validate_identity(f"SELECT * FROM (a CROSS JOIN c) {clause} m")
        self.validate_identity(f"SELECT * FROM a CROSS JOIN b {clause} m")
        self.validate_identity(f"SELECT * FROM (a {clause} m TABLESAMPLE BERNOULLI (0))")
        self.validate_identity(
            f"SELECT * FROM a {clause} m TABLESAMPLE BERNOULLI (0) JOIN b ON TRUE"
        )

        self.validate_identity(f"SELECT * FROM (SELECT x, y FROM a WHERE y > 1) AS s {clause} m")
        self.validate_identity(f"SELECT * FROM (VALUES (1, 1), (1, 2)) AS v(x, y) {clause} m")
        self.validate_identity(
            "SELECT * FROM (VALUES (1), (2)) MATCH_RECOGNIZE (MEASURES COUNT(*) AS n PATTERN (P+) DEFINE P AS 1 = 1) m"
        )
        self.validate_identity(
            "SELECT * FROM UNNEST(ARRAY[1, 2]) AS u(y) MATCH_RECOGNIZE (ORDER BY y MEASURES COUNT(*) AS n PATTERN (A+) DEFINE A AS y > 0) m"
        )
        self.validate_identity(
            "SELECT * FROM TABLE(SEQUENCE(start => 1, stop => 3)) MATCH_RECOGNIZE (ORDER BY sequential_number MEASURES COUNT(*) AS n PATTERN (A+) DEFINE A AS sequential_number > 0) m"
        )

        self.validate_identity(
            "SELECT * FROM a MATCH_RECOGNIZE (ORDER BY y MEASURES CLASSIFIER(AB) AS c PATTERN (A B+) SUBSET AB = (A, B), BB = (B) DEFINE B AS AB.y > 0)"
        )

    def test_listagg(self):
        self.validate_identity(
            "SELECT LISTAGG(DISTINCT col, ',') WITHIN GROUP (ORDER BY col ASC) FROM tbl"
        )
        self.validate_identity(
            "SELECT LISTAGG(col, '; ' ON OVERFLOW ERROR) WITHIN GROUP (ORDER BY col ASC) FROM tbl"
        )
        self.validate_identity(
            "SELECT LISTAGG(col, '; ' ON OVERFLOW TRUNCATE WITH COUNT) WITHIN GROUP (ORDER BY col ASC) FROM tbl"
        )
        self.validate_identity(
            "SELECT LISTAGG(col, '; ' ON OVERFLOW TRUNCATE WITHOUT COUNT) WITHIN GROUP (ORDER BY col ASC) FROM tbl"
        )
        self.validate_identity(
            "SELECT LISTAGG(col, '; ' ON OVERFLOW TRUNCATE '...' WITH COUNT) WITHIN GROUP (ORDER BY col ASC) FROM tbl"
        )
        self.validate_identity(
            "SELECT LISTAGG(col, '; ' ON OVERFLOW TRUNCATE '...' WITHOUT COUNT) WITHIN GROUP (ORDER BY col ASC) FROM tbl"
        )
        self.validate_identity(
            "SELECT LISTAGG(col) WITHIN GROUP (ORDER BY col DESC) FROM tbl",
            "SELECT LISTAGG(col, '') WITHIN GROUP (ORDER BY col DESC) FROM tbl",
        )

    def test_trim(self):
        self.validate_identity("SELECT TRIM('!' FROM '!foo!')")
        self.validate_identity("SELECT TRIM(BOTH '$' FROM '$var$')")
        self.validate_identity("SELECT TRIM(TRAILING 'ER' FROM UPPER('worker'))")
        self.validate_identity(
            "SELECT TRIM(LEADING FROM '  abcd')",
            "SELECT LTRIM('  abcd')",
        )
        self.validate_identity(
            "SELECT TRIM('!foo!', '!')",
            "SELECT TRIM('!' FROM '!foo!')",
        )

    def test_ddl(self):
        self.validate_identity("ALTER TABLE users RENAME TO people")
        self.validate_identity("ALTER TABLE IF EXISTS users RENAME TO people")
        self.validate_identity("ALTER TABLE users ADD COLUMN zip VARCHAR")
        self.validate_identity("ALTER TABLE IF EXISTS users ADD COLUMN IF NOT EXISTS zip VARCHAR")
        self.validate_identity("ALTER TABLE users DROP COLUMN zip")
        self.validate_identity("ALTER TABLE IF EXISTS users DROP COLUMN IF EXISTS zip")
        self.validate_identity("ALTER TABLE users RENAME COLUMN id TO user_id")
        self.validate_identity("ALTER TABLE IF EXISTS users RENAME COLUMN IF EXISTS id TO user_id")
        self.validate_identity("ALTER TABLE users ALTER COLUMN id SET DATA TYPE BIGINT")
        self.validate_identity("ALTER TABLE users ALTER COLUMN id DROP NOT NULL")
        self.validate_identity(
            "ALTER TABLE people SET AUTHORIZATION alice", check_command_warning=True
        )
        self.validate_identity(
            "ALTER TABLE people SET AUTHORIZATION ROLE PUBLIC", check_command_warning=True
        )
        self.validate_identity(
            "ALTER TABLE people SET PROPERTIES x = 'y'", check_command_warning=True
        )
        self.validate_identity(
            "ALTER TABLE people SET PROPERTIES foo = 123, 'foo bar' = 456",
            check_command_warning=True,
        )
        self.validate_identity(
            "ALTER TABLE people SET PROPERTIES x = DEFAULT", check_command_warning=True
        )
        self.validate_identity("ALTER VIEW people RENAME TO users")
        self.validate_identity(
            "ALTER VIEW people SET AUTHORIZATION alice", check_command_warning=True
        )
        self.validate_identity("CREATE SCHEMA foo WITH (LOCATION='s3://bucket/foo')")
        self.validate_identity(
            "CREATE TABLE foo.bar WITH (LOCATION='s3://bucket/foo/bar') AS SELECT 1"
        )

        # Hive connector syntax (partitioned_by)
        self.validate_identity(
            "CREATE TABLE foo (a VARCHAR, b INTEGER, c DATE) WITH (PARTITIONED_BY=ARRAY['a', 'b'])"
        )
        self.validate_identity(
            'CREATE TABLE "foo" ("a" VARCHAR, "b" INTEGER, "c" DATE) WITH (PARTITIONED_BY=ARRAY[\'a\', \'b\'])',
            identify=True,
        )

        # Iceberg connector syntax (partitioning, can contain Iceberg transform expressions)
        self.validate_identity(
            "CREATE TABLE foo (a VARCHAR, b INTEGER, c DATE) WITH (PARTITIONING=ARRAY['a', 'bucket(4, b)', 'month(c)'])",
        )
        self.validate_identity(
            'CREATE TABLE "foo" ("a" VARCHAR, "b" INTEGER, "c" DATE) WITH (PARTITIONING=ARRAY[\'a\', \'bucket(4, b)\', \'month(c)\'])',
            identify=True,
        )

    def test_add_months(self):
        self.validate_all(
            "SELECT DATE_ADD('MONTH', 1, d)",
            read={"": "SELECT ADD_MONTHS(d, 1)"},
        )

        source = "FROM (SELECT '2019-02-28' AS d) AS t"
        for arg in ("'2019-02-28'", "t.d"):
            with self.subTest(arg=arg):
                expression = annotate_types(
                    parse_one(f"SELECT ADD_MONTHS({arg}, 1) {source}", read="snowflake"),
                    dialect="snowflake",
                )
                timestamp = f"CAST({arg} AS TIMESTAMP)"
                added = f"DATE_ADD('MONTH', 1, {timestamp})"
                self.assertEqual(
                    expression.sql(self.dialect),
                    f"SELECT CASE WHEN DAY({timestamp}) = DAY(LAST_DAY_OF_MONTH({timestamp})) "
                    f"THEN DATE_ADD('DAY', DATE_DIFF('DAY', CAST({timestamp} AS DATE), "
                    f"LAST_DAY_OF_MONTH({added})), {timestamp}) ELSE {added} END {source}",
                )

        for dialect, arg, expected in (
            ("spark", "DATE '2019-02-28'", "CAST('2019-02-28' AS DATE)"),
            (
                "spark",
                "TIMESTAMP '2019-02-15 12:34:56'",
                "CAST(CAST('2019-02-15 12:34:56' AS TIMESTAMP WITH TIME ZONE) AS DATE)",
            ),
            ("databricks", "'2019-02-28'", "CAST(CAST('2019-02-28' AS TIMESTAMP) AS DATE)"),
        ):
            with self.subTest(dialect=dialect, arg=arg):
                expression = annotate_types(
                    parse_one(f"ADD_MONTHS({arg}, 1)", read=dialect), dialect=dialect
                )
                self.assertEqual(expression.sql(self.dialect), f"DATE_ADD('MONTH', 1, {expected})")

    def test_analyze(self):
        self.validate_identity("ANALYZE tbl")
        self.validate_identity("ANALYZE tbl WITH (prop1=val1, prop2=val2)")

    def test_json_value(self):
        self.validate_identity(
            "JSON_VALUE(jl.extra_attributes, 'lax $.amount_source' RETURNING VARCHAR)"
        )

        json_doc = """'{"item": "shoes", "price": "49.95"}'"""
        self.validate_identity(f"""SELECT JSON_VALUE({json_doc}, 'strict $.price')""")
        self.validate_identity(
            f"""SELECT JSON_VALUE({json_doc}, 'lax $.price' RETURNING DECIMAL(4, 2))"""
        )

        for on_option in ("NULL", "ERROR", "DEFAULT 1"):
            self.validate_identity(
                f"""SELECT JSON_VALUE({json_doc}, 'lax $.price' RETURNING DECIMAL(4, 2) {on_option} ON EMPTY {on_option} ON ERROR) AS price"""
            )

    def test_array_first(self):
        self.validate_identity("SELECT ARRAY_FIRST(ARRAY['a', 'b']) FROM tbl")
        self.validate_identity("SELECT ARRAY_FIRST(ARRAY['a', 'b'], x -> x = 'b') FROM tbl")

    def test_inline_udf(self):
        self.validate_identity(
            "WITH FUNCTION f(num INTEGER) RETURNS INTEGER RETURN num SELECT F(1)"
        )
        self.validate_identity(
            "WITH FUNCTION hello(name VARCHAR) RETURNS VARCHAR RETURN FORMAT('Hello %s!', name), "
            "FUNCTION bye() RETURNS VARCHAR RETURN 'Bye!' "
            "SELECT HELLO('Finn') || BYE()"
        )
        self.validate_identity(
            "WITH FUNCTION doubled(x INTEGER) RETURNS INTEGER RETURN x * 2 "
            "WITH t AS (SELECT 3 AS v) SELECT DOUBLED(v) FROM t"
        )
        self.validate_identity(
            "WITH FUNCTION f(x INTEGER) RETURNS INTEGER RETURN x "
            "WITH RECURSIVE t(n) AS (SELECT 1 AS n) SELECT F(n) FROM t"
        )
        self.validate_identity(
            """WITH FUNCTION f(num int)
    RETURNS int
    RETURN num
SELECT f(1)""",
            "WITH FUNCTION f(num INTEGER) RETURNS INTEGER RETURN num SELECT F(1)",
        )
        self.validate_identity("WITH function AS (SELECT 1 AS x) SELECT x FROM function")
        self.validate_identity("WITH function(x) AS (SELECT 1) SELECT x FROM function")

        self.validate_identity("WITH FUNCTION f() RETURNS INTEGER LANGUAGE SQL RETURN 1 SELECT F()")
        self.validate_identity(
            "WITH FUNCTION f() RETURNS INTEGER DETERMINISTIC RETURN 1 SELECT F()"
        )
        self.validate_identity(
            "WITH FUNCTION f() RETURNS INTEGER NOT DETERMINISTIC RETURN 1 SELECT F()"
        )
        self.assertIsInstance(
            self.validate_identity("SELECT NOT deterministic FROM t").selects[0], exp.Not
        )
        self.validate_identity(
            "WITH FUNCTION f() RETURNS INTEGER CALLED ON NULL INPUT RETURN 1 SELECT F()"
        )
        self.validate_identity(
            "WITH FUNCTION f() RETURNS INTEGER RETURNS NULL ON NULL INPUT RETURN 1 SELECT F()"
        )
        self.validate_identity("WITH FUNCTION f() RETURNS INTEGER COMMENT 'hi' RETURN 1 SELECT F()")

        # SECURITY and WITH (...) are part of Trino's documented function-specification
        # grammar, but real Trino rejects both for LANGUAGE SQL inline functions
        # specifically ("Security mode not supported for inline functions", "Function
        # language 'SQL' does not support properties"). These assert round-trip
        # correctness for that shared grammar, not that this exact combination executes
        # on an inline SQL UDF.
        self.validate_identity(
            "WITH FUNCTION f() RETURNS INTEGER SECURITY DEFINER RETURN 1 SELECT F()"
        )
        self.validate_identity(
            "WITH FUNCTION f() RETURNS INTEGER SECURITY INVOKER RETURN 1 SELECT F()"
        )
        self.validate_identity(
            "WITH FUNCTION f() RETURNS INTEGER WITH (weight=42) RETURN 1 SELECT F()"
        )
        self.validate_identity(
            "WITH FUNCTION f() RETURNS INTEGER LANGUAGE SQL WITH (weight=42, cost='low') "
            "RETURN 1 SELECT F()"
        )
        self.validate_identity(
            "WITH FUNCTION custom_sqrt(a INTEGER) RETURNS DOUBLE COMMENT 'Custom sqrt function' "
            "RETURNS NULL ON NULL INPUT NOT DETERMINISTIC LANGUAGE SQL SECURITY DEFINER "
            "WITH (weight=42, cost='low') RETURN a SELECT CUSTOM_SQRT(4)"
        )

    def test_inline_udf_begin_end(self):
        # https://trino.io/docs/current/udf/sql/begin.html
        self.validate_identity(
            "WITH FUNCTION meaning_of_life() RETURNS INTEGER "
            "BEGIN DECLARE a INTEGER DEFAULT 6; DECLARE b INTEGER DEFAULT 7; RETURN a * b; END "
            "SELECT MEANING_OF_LIFE()"
        )

        # https://trino.io/docs/current/udf/sql/set.html
        self.validate_identity(
            "WITH FUNCTION one() RETURNS INTEGER "
            "BEGIN DECLARE counter INTEGER DEFAULT 1; SET counter = 0; "
            "SET counter = counter + 2; SET counter = counter / counter; RETURN counter; END "
            "SELECT ONE()"
        )

        # https://trino.io/docs/current/udf/sql/declare.html - multiple identifiers can
        # share one DECLARE and type
        self.validate_identity(
            "WITH FUNCTION f() RETURNS INTEGER "
            "BEGIN DECLARE first_name, last_name, middle_name VARCHAR(25); RETURN 1; END "
            "SELECT F()"
        )

        # BEGIN can nest; confirmed against a real Trino instance (returns 2)
        self.validate_identity(
            "WITH FUNCTION f() RETURNS INTEGER "
            "BEGIN DECLARE x INTEGER DEFAULT 1; BEGIN SET x = x + 1; END; RETURN x; END "
            "SELECT F()"
        )

        # DECLARE isn't reserved in Trino, so it must still work as a plain identifier
        self.validate_identity("SELECT declare FROM (VALUES (1), (2)) AS t(declare)")
        self.validate_identity("WITH FUNCTION declare() RETURNS INTEGER RETURN 1 SELECT DECLARE()")

        # A Block built without begin=True (i.e. not by _parse_routine_block) must
        # not get a synthesized BEGIN
        self.assertEqual(
            exp.Block(
                expressions=[parse_one("SELECT 1"), parse_one("SELECT 2"), exp.EndStatement()]
            ).sql(dialect="trino"),
            "SELECT 1; SELECT 2; END",
        )

    def test_inline_udf_if(self):
        # https://trino.io/docs/current/udf/sql/if.html - verbatim from the docs, but
        # real Trino rejects this exact body with "Function must end in a RETURN
        # statement": its function-body check requires a literal trailing RETURN and
        # doesn't credit an IF/ELSEIF/ELSE that already returns on every branch. This
        # asserts round-trip grammar only, confirmed against a real Trino instance.
        self.validate_identity(
            "WITH FUNCTION simple_if(a BIGINT) RETURNS VARCHAR "
            "BEGIN IF a = 0 THEN RETURN 'zero'; ELSEIF a = 1 THEN RETURN 'one'; "
            "ELSE RETURN 'more than one or negative'; END IF; END "
            "SELECT SIMPLE_IF(3)"
        )

        # IF with no ELSE/ELSEIF at all; confirmed against a real Trino instance
        self.validate_identity(
            "WITH FUNCTION f(a INTEGER) RETURNS VARCHAR "
            "BEGIN IF a = 0 THEN RETURN 'zero'; END IF; RETURN 'other'; END "
            "SELECT F(1)"
        )

        # An ELSEIF chain with no final ELSE; confirmed against a real Trino instance
        self.validate_identity(
            "WITH FUNCTION f(a INTEGER) RETURNS VARCHAR "
            "BEGIN IF a = 0 THEN RETURN 'zero'; ELSEIF a = 1 THEN RETURN 'one'; END IF; "
            "RETURN 'other'; END "
            "SELECT F(1)"
        )

        # IF can nest; the trailing RETURN is required by the same real-Trino
        # completeness check noted above, confirmed to actually run and return 'a zero'
        self.validate_identity(
            "WITH FUNCTION f(a INTEGER, b INTEGER) RETURNS VARCHAR "
            "BEGIN IF a = 0 THEN IF b = 0 THEN RETURN 'both zero'; ELSE RETURN 'a zero'; "
            "END IF; ELSE RETURN 'a nonzero'; END IF; RETURN 'unreachable'; END "
            "SELECT F(1, 2)"
        )

        # Combines with DECLARE/SET, and a CASE expression nested inside a RETURN
        # doesn't get confused with the surrounding IF's own ELSE/END IF
        self.validate_identity(
            "WITH FUNCTION f(a INTEGER) RETURNS INTEGER "
            "BEGIN DECLARE result INTEGER DEFAULT 0; "
            "IF a > 0 THEN RETURN CASE WHEN a > 10 THEN 1 ELSE 2 END; "
            "ELSE SET result = -1; END IF; RETURN result; END "
            "SELECT F(1)"
        )

        # Trino's own function-body analysis rejects a NOT DETERMINISTIC declaration
        # on a body it can tell is trivially deterministic (same class of issue as the
        # SECURITY/WITH (...) note above), so this asserts round-trip grammar only.
        self.validate_identity(
            "WITH FUNCTION f() RETURNS INTEGER LANGUAGE SQL NOT DETERMINISTIC "
            "BEGIN DECLARE x INTEGER DEFAULT 1; RETURN x; END "
            "SELECT F()"
        )
        self.validate_identity(
            "WITH FUNCTION doubled(x INTEGER) RETURNS INTEGER BEGIN RETURN x * 2; END "
            "WITH t AS (SELECT 3 AS v) SELECT DOUBLED(v) FROM t"
        )

    def test_inline_udf_case(self):
        # https://trino.io/docs/current/udf/sql/case.html - verbatim from the docs
        # (operand form). The docs label the operand form "Searched case" with a
        # synopsis ending in a bare END, but that contradicts this very example,
        # which uses the operand form and ends in END CASE; confirmed against a
        # real Trino instance that only END CASE is accepted for either form.
        self.validate_identity(
            "WITH FUNCTION simple_case(a BIGINT) RETURNS VARCHAR "
            "BEGIN CASE a WHEN 0 THEN RETURN 'zero'; WHEN 1 THEN RETURN 'one'; "
            "ELSE RETURN 'more than one or negative'; END CASE; RETURN NULL; END "
            "SELECT SIMPLE_CASE(0)"
        )

        # No-operand form ("Simple case" per the docs' own, inverted labeling);
        # confirmed against a real Trino instance
        self.validate_identity(
            "WITH FUNCTION searched_case(a BIGINT) RETURNS VARCHAR "
            "BEGIN CASE WHEN a = 0 THEN RETURN 'zero'; WHEN a = 1 THEN RETURN 'one'; "
            "ELSE RETURN 'other'; END CASE; RETURN NULL; END "
            "SELECT SEARCHED_CASE(0)"
        )

        # No ELSE at all, and only a single WHEN; confirmed against a real Trino
        # instance that this falls through to the following RETURN rather than
        # erroring
        self.validate_identity(
            "WITH FUNCTION no_else(a BIGINT) RETURNS VARCHAR "
            "BEGIN CASE a WHEN 0 THEN RETURN 'zero'; END CASE; RETURN 'fallthrough'; END "
            "SELECT NO_ELSE(0)"
        )

        # No-operand form, no ELSE; confirmed against a real Trino instance
        self.validate_identity(
            "WITH FUNCTION no_operand_no_else(a INTEGER) RETURNS VARCHAR "
            "BEGIN CASE WHEN a = 0 THEN RETURN 'zero'; END CASE; RETURN 'other'; END "
            "SELECT NO_OPERAND_NO_ELSE(1)"
        )

        # CASE can nest, in both the operand and no-operand forms; confirmed to
        # actually run and return 'a0b0'/'a0bN'/'aN' against a real Trino instance
        self.validate_identity(
            "WITH FUNCTION nested_case(a BIGINT, b BIGINT) RETURNS VARCHAR "
            "BEGIN DECLARE result VARCHAR; "
            "CASE WHEN a = 0 THEN CASE b WHEN 0 THEN SET result = 'a0b0'; "
            "ELSE SET result = 'a0bN'; END CASE; ELSE SET result = 'aN'; END CASE; "
            "RETURN result; END "
            "SELECT NESTED_CASE(0, 0)"
        )

        # Combines with IF, and a CASE expression nested inside a SET doesn't get
        # confused with the surrounding CASE statement's own ELSE/END CASE
        self.validate_identity(
            "WITH FUNCTION mix(a INTEGER) RETURNS INTEGER "
            "BEGIN DECLARE result INTEGER DEFAULT 0; "
            "CASE WHEN a > 0 THEN IF a > 10 THEN SET result = 1; ELSE SET result = 2; END IF; "
            "ELSE SET result = CASE WHEN a < -10 THEN -1 ELSE -2 END; END CASE; "
            "RETURN result; END "
            "SELECT MIX(1)"
        )

        # CASE as the literal last statement, with nothing after it before the
        # enclosing END; real Trino rejects this body with "Function must end in
        # a RETURN statement" - the same function-body completeness check noted
        # on the IF phase, which requires a literal trailing RETURN and doesn't
        # credit a CASE that already returns on every branch. This asserts
        # round-trip grammar only, confirmed against a real Trino instance.
        self.validate_identity(
            "WITH FUNCTION last_stmt(a INTEGER) RETURNS VARCHAR "
            "BEGIN CASE a WHEN 0 THEN RETURN 'zero'; ELSE RETURN 'other'; END CASE; END "
            "SELECT LAST_STMT(1)"
        )

    def test_inline_udf_while(self):
        # https://trino.io/docs/current/udf/sql/while.html - verbatim from the docs
        # (wrapped in a function since the docs show it as a body fragment);
        # confirmed against a real Trino instance (returns 625 = 5^4)
        # (renamed from the docs' own function name to avoid colliding with the
        # builtin two-argument POWER function)
        self.validate_identity(
            "WITH FUNCTION npow(n BIGINT) RETURNS BIGINT "
            "BEGIN DECLARE r BIGINT DEFAULT 1; DECLARE p BIGINT DEFAULT n; "
            "WHILE p > 1 DO SET r = r * n; SET p = p - 1; END WHILE; "
            "RETURN r; END "
            "SELECT NPOW(5)"
        )

        # The optional `label :` prefix names the block for ITERATE/LEAVE (not
        # yet supported); confirmed to still return 625 against a real Trino
        # instance, and that a repeated label after END WHILE is rejected
        self.validate_identity(
            "WITH FUNCTION npow_labeled(n BIGINT) RETURNS BIGINT "
            "BEGIN DECLARE r BIGINT DEFAULT 1; DECLARE p BIGINT DEFAULT n; "
            "abc: WHILE p > 1 DO SET r = r * n; SET p = p - 1; END WHILE; "
            "RETURN r; END "
            "SELECT NPOW_LABELED(5)"
        )

        # WHILE as the literal last statement, with nothing after it before the
        # enclosing END; real Trino rejects this body with "Function must end in
        # a RETURN statement", the same function-body completeness check noted
        # on the IF and CASE phases. This asserts round-trip grammar only,
        # confirmed against a real Trino instance.
        self.validate_identity(
            "WITH FUNCTION last_stmt(n BIGINT) RETURNS BIGINT "
            "BEGIN DECLARE r BIGINT DEFAULT 1; WHILE r < n DO SET r = r + 1; END WHILE; END "
            "SELECT LAST_STMT(5)"
        )

        # WHILE can nest, and combines with IF and CASE; confirmed against a real
        # Trino instance to actually run and return 4 for count_evens(3)
        self.validate_identity(
            "WITH FUNCTION count_evens(n BIGINT) RETURNS BIGINT "
            "BEGIN DECLARE total BIGINT DEFAULT 0; DECLARE i BIGINT DEFAULT 0; "
            "WHILE i < n DO SET total = total + 1; IF i = 0 THEN SET total = total + 1; END IF; "
            "SET i = i + 1; END WHILE; "
            "RETURN total; END "
            "SELECT COUNT_EVENS(3)"
        )
        self.validate_identity(
            "WITH FUNCTION while_case(n BIGINT) RETURNS BIGINT "
            "BEGIN DECLARE i BIGINT DEFAULT 0; "
            "WHILE i < n DO CASE WHEN i = 0 THEN SET i = 1; ELSE SET i = i + 1; END CASE; END WHILE; "
            "RETURN i; END "
            "SELECT WHILE_CASE(3)"
        )

    def test_inline_udf_loop_repeat(self):
        # https://trino.io/docs/current/udf/sql/loop.html - verbatim from the docs
        # (wrapped as a function invocation); confirmed against a real Trino
        # instance to return 10, 20, 30 for step values of 10, 20, 30
        loop_ast = self.validate_identity(
            "WITH FUNCTION to_one_hundred(start_value BIGINT, step BIGINT) RETURNS BIGINT "
            "BEGIN DECLARE count BIGINT DEFAULT 0; DECLARE current BIGINT DEFAULT 0; "
            "SET current = start_value; "
            "abc: LOOP IF current >= 100 THEN LEAVE abc; END IF; "
            "SET count = count + 1; SET current = current + step; END LOOP; "
            "RETURN count; END "
            "SELECT TO_ONE_HUNDRED(0, 10)"
        )

        # https://trino.io/docs/current/udf/sql/repeat.html - verbatim from the
        # docs; unlike WHILE/LOOP the body always runs at least once, confirmed
        # against a real Trino instance to return 10, 10, 11, 12, 13 for inputs
        # 5, 9, 10, 11, 12
        self.validate_identity(
            "WITH FUNCTION test_repeat(a BIGINT) RETURNS BIGINT "
            "BEGIN REPEAT SET a = a + 1; UNTIL a >= 10 END REPEAT; RETURN a; END "
            "SELECT TEST_REPEAT(5)"
        )

        # https://trino.io/docs/current/udf/sql/iterate.html - verbatim from the
        # docs (renamed from the docs' own function name to avoid colliding with
        # the builtin COUNT aggregate); confirmed against a real Trino instance
        # to return 7
        repeat_ast = self.validate_identity(
            "WITH FUNCTION iter_count() RETURNS BIGINT "
            "BEGIN DECLARE a BIGINT DEFAULT 0; DECLARE b BIGINT DEFAULT 0; "
            "top: REPEAT SET a = a + 1; IF a <= 3 THEN ITERATE top; END IF; SET b = b + 1; "
            "UNTIL a >= 10 END REPEAT; "
            "RETURN b; END "
            "SELECT ITER_COUNT()"
        )

        # LOOP can nest inside WHILE, and LEAVE targets the innermost matching
        # label; confirmed against a real Trino instance to return 6 (2 outer
        # iterations x 3 inner increments each)
        self.validate_identity(
            "WITH FUNCTION nested_test(n BIGINT) RETURNS BIGINT "
            "BEGIN DECLARE total BIGINT DEFAULT 0; DECLARE i BIGINT DEFAULT 0; DECLARE j BIGINT DEFAULT 0; "
            "outer_loop: WHILE i < n DO SET j = 0; "
            "inner_loop: LOOP IF j >= 3 THEN LEAVE inner_loop; END IF; "
            "SET total = total + 1; SET j = j + 1; END LOOP; "
            "SET i = i + 1; END WHILE; "
            "RETURN total; END "
            "SELECT NESTED_TEST(2)"
        )

        # LOOP/REPEAT as the literal last statement, with nothing after before
        # the enclosing END; real Trino rejects this body with "Function must
        # end in a RETURN statement", the same function-body completeness check
        # noted on the IF/CASE/WHILE phases. This asserts round-trip grammar
        # only, confirmed against a real Trino instance.
        self.validate_identity(
            "WITH FUNCTION last_stmt(n BIGINT) RETURNS BIGINT "
            "BEGIN DECLARE i BIGINT DEFAULT 0; "
            "top: LOOP IF i >= n THEN LEAVE top; END IF; SET i = i + 1; END LOOP; END "
            "SELECT LAST_STMT(5)"
        )

        # `ITERATE`/`LEAVE` are themselves valid label names, confirmed against
        # a real Trino instance to still return 5 for both; the label lookahead
        # has to be checked before ITERATE/LEAVE are matched as keywords, or
        # this misparses as a bare (invalid) ITERATE/LEAVE statement
        self.validate_identity(
            "WITH FUNCTION label_test(n BIGINT) RETURNS BIGINT "
            "BEGIN DECLARE i BIGINT DEFAULT 0; "
            "iterate: LOOP IF i >= n THEN LEAVE iterate; END IF; SET i = i + 1; END LOOP; "
            "RETURN i; END "
            "SELECT LABEL_TEST(5)"
        )
        self.validate_identity(
            "WITH FUNCTION label_test2(n BIGINT) RETURNS BIGINT "
            "BEGIN DECLARE i BIGINT DEFAULT 0; "
            "leave: LOOP IF i >= n THEN LEAVE leave; END IF; SET i = i + 1; END LOOP; "
            "RETURN i; END "
            "SELECT LABEL_TEST2(5)"
        )

        # Any non-reserved keyword is a valid label name, so the label lookahead
        # has to run before the statement keywords (e.g. SET) are matched;
        # confirmed against a real Trino instance to return 5
        self.validate_identity(
            "WITH FUNCTION label_test3(n BIGINT) RETURNS BIGINT "
            "BEGIN DECLARE i BIGINT DEFAULT 0; "
            "set: LOOP IF i >= n THEN LEAVE set; END IF; SET i = i + 1; END LOOP; "
            "RETURN i; END "
            "SELECT LABEL_TEST3(5)"
        )

        # The base generator warns on these Trino-specific routine statements
        # instead of crashing
        for node in (
            *loop_ast.find_all(exp.LoopBlock, exp.Leave),
            *repeat_ast.find_all(exp.RepeatBlock, exp.Iterate),
        ):
            with self.assertLogs(generator_logger, level="WARNING") as cm:
                self.assertEqual(node.sql(), "")

            self.assertIn("Unsupported", cm.output[0])

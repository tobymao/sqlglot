from unittest import mock

from sqlglot import ErrorLevel, ParseError, UnsupportedError, exp, parse_one
from sqlglot.generator import logger as generator_logger
from sqlglot.optimizer.annotate_types import annotate_types
from sqlglot.optimizer.qualify import qualify
from tests.dialects.test_dialect import Validator


class TestDuckDB(Validator):
    dialect = "duckdb"

    def test_list_append_types(self):
        # Scalar types neither of which coerces into the other have no certain common type
        for sql, expected in (
            ("LIST_APPEND([1::INTEGER], 2::BIGINT)", "BIGINT[]"),
            ("LIST_APPEND([1::INTEGER], 2::UINTEGER)", "UNKNOWN[]"),
            ("LIST_APPEND([1::BOOLEAN], 2::INTEGER)", "UNKNOWN[]"),
        ):
            with self.subTest(sql=sql):
                expr = annotate_types(self.parse_one(sql), dialect="duckdb")
                self.assertEqual(expr.type.sql("duckdb"), expected)

    def test_json_path_bare_keys(self):
        for key, path in (
            ("a.b", '$."a.b"'),
            ("[0]", '$."[0]"'),
            ("a[0]", '$."a[0]"'),
            ("a[#-1]", '$."a[#-1]"'),
            (".a", '$.".a"'),
            ('"a.b"', r'$."\"a.b\""'),
            ("*", '$."*"'),
        ):
            for template, operator in (
                ("j -> '{key}'", "->"),
                ("j ->> '{key}'", "->>"),
                ("JSON_EXTRACT(j, '{key}')", "->"),
                ("JSON_EXTRACT_PATH(j, '{key}')", "->"),
                ("JSON_EXTRACT_STRING(j, '{key}')", "->>"),
                ("JSON_EXTRACT_PATH_TEXT(j, '{key}')", "->>"),
            ):
                with self.subTest(key=key, template=template):
                    postgres_func = (
                        "JSON_EXTRACT_PATH_TEXT" if operator == "->>" else "JSON_EXTRACT_PATH"
                    )
                    self.validate_all(
                        f"SELECT {template.format(key=key)} FROM t",
                        write={
                            "duckdb": f"SELECT j {operator} '{path}' FROM t",
                            "postgres": f"SELECT {postgres_func}(j, '{key}') FROM t",
                        },
                    )

            self.validate_identity(
                f"SELECT JSON_KEYS(j, '{key}') FROM t",
                f"SELECT JSON_KEYS(j, '{path}') FROM t",
            )

        for path in ("$.a.b", "$[0]", "/a.b", "/a/b", "$[#-1]", ""):
            self.validate_identity(
                f"SELECT j ->> '{path}' FROM t",
                f"SELECT j ->> '{path or '$'}' FROM t",
            )

    def test_json_path_numeric_keys(self):
        for key in ("0", "-1", "01", "+0", " 0 "):
            for operator in ("->", "->>"):
                sql = f"SELECT j {operator} '{key}' FROM t"
                self.validate_all(sql, write={"duckdb": sql, "postgres": sql})

    def test_json_path_wildcard_version(self):
        for operator in ("->", "->>"):
            self.validate_all(
                f"SELECT j {operator} '$.*' FROM t",
                read={"duckdb, version=2.0.0": f"SELECT j {operator} '*' FROM t"},
            )
            self.validate_all(
                f"SELECT j {operator} '$.\"*\"' FROM t",
                read={"duckdb, version=2.0.1": f"SELECT j {operator} '*' FROM t"},
            )

    def test_order_by_all(self):
        self.validate_identity("SELECT ARRAY_AGG(x ORDER BY ALL) FROM t")
        self.validate_all(
            "SELECT x, y FROM t ORDER BY ALL DESC",
            read={
                "clickhouse": "SELECT x, y FROM t ORDER BY all DESC",
                "snowflake": "SELECT x, y FROM t ORDER BY all DESC NULLS LAST",
            },
        )
        for dialect, sort_key, expected in (
            ("snowflake", '"ALL"', '"ALL"'),
            ("clickhouse", "t.ALL", 't."ALL"'),
            ("clickhouse", "ALL DESC, x", '"ALL" DESC, x'),
            ("clickhouse", "x, ALL", 'x, "ALL"'),
        ):
            self.validate_all(
                f"SELECT * FROM t ORDER BY {expected}",
                read={dialect: f"SELECT * FROM t ORDER BY {sort_key}"},
            )
        self.validate_all(
            'SELECT ROW_NUMBER() OVER (ORDER BY "ALL") FROM t',
            read={"clickhouse": "SELECT ROW_NUMBER() OVER (ORDER BY ALL) FROM t"},
        )

    def test_format(self):
        for sql in (
            "FORMAT('{}-{}', 1, 2)",
            "FORMAT('{:02x}', 15)",
            "FORMAT('%s', 1)",
            "FORMAT('{{{}}}', 'a')",
            "SELECT FORMAT(fmt, 1) FROM (VALUES ('{}')) AS t(fmt)",
        ):
            with self.subTest(sql=sql):
                expression = self.validate_identity(sql)
                self.assertTrue(expression.find(exp.Format).args.get("is_fmt"))
                self.validate_all(
                    sql,
                    write=dict.fromkeys(
                        ("bigquery", "spark", "sqlite", "postgres", "snowflake"),
                        UnsupportedError,
                    ),
                )

        expression = self.validate_identity("PRINTF('%d-%s', 1, 'a')")
        self.assertIsInstance(expression, exp.Format)
        self.assertFalse(expression.args.get("is_fmt"))
        self.validate_all(
            "PRINTF('%d-%s', 1, 'a')",
            read={
                "bigquery": "FORMAT('%d-%s', 1, 'a')",
                "spark": "FORMAT_STRING('%d-%s', 1, 'a')",
                "sqlite": "FORMAT('%d-%s', 1, 'a')",
            },
            write={
                "bigquery": "FORMAT('%d-%s', 1, 'a')",
                "spark": "FORMAT_STRING('%d-%s', 1, 'a')",
                "sqlite": "FORMAT('%d-%s', 1, 'a')",
            },
        )
        self.validate_all(
            "PRINTF('%04d-%.2f-%%', 1, 1.25)",
            read={
                "bigquery": "FORMAT('%04d-%.2f-%%', 1, 1.25)",
                "sqlite": "FORMAT('%04d-%.2f-%%', 1, 1.25)",
            },
        )
        self.validate_identity("SELECT PRINTF(fmt, 1, 'a') FROM (VALUES ('%d-%s')) AS t(fmt)")

        for fmt, expected in (
            ("%s", "{}"),
            ("%s-%s", "{}-{}"),
            ("{%s}-%s-%%", "{{{}}}-{}-%"),
            ("%%s-%s", "%s-{}"),
            ("%%%s", "%{}"),
            ("%%d-%s", "%d-{}"),
        ):
            with self.subTest(fmt=fmt):
                self.validate_all(
                    f"FORMAT('{expected}', 1, 'a')",
                    read={"postgres": f"FORMAT('{fmt}', 1, 'a')"},
                )

    def test_format_uppercase(self):
        for arg in ("1", "'abc'", "TRUE"):
            with self.subTest(arg=arg):
                self.validate_all(
                    f"UPPER(FORMAT('{{}}', {arg}))",
                    read={"spark": f"FORMAT_STRING('%S', {arg})"},
                )

    def test_format_literal(self):
        for literal in ("'hello'", "''", "'100%'", "'%%s'", "'it''s %s'"):
            expression = self.validate_identity(f"FORMAT({literal})")
            for dialect in ("bigquery", "spark", "sqlite", "postgres", "snowflake"):
                with self.subTest(literal=literal, dialect=dialect):
                    self.assertEqual(
                        expression.sql(dialect, unsupported_level=ErrorLevel.RAISE),
                        parse_one(literal, read="duckdb").sql(dialect),
                    )

        self.validate_all(
            "FORMAT('hello', NULL)",
            write=dict.fromkeys(
                ("bigquery", "spark", "sqlite", "postgres", "snowflake"), UnsupportedError
            ),
        )

    def test_binary_strposition(self):
        for sql, schema, expected in (
            (
                "SELECT POSITION(X'BC', X'ABCD')",
                None,
                "SELECT (LENGTH(REGEXP_EXTRACT('xx' || HEX(UNHEX('ABCD')), '^(xx(?:..)*?)' || HEX(UNHEX('BC')), 1)) // 2)",
            ),
            (
                "SELECT POSITION(t.needle, t.haystack) FROM t",
                {"t": {"needle": "BINARY", "haystack": "BINARY"}},
                "SELECT (LENGTH(REGEXP_EXTRACT('xx' || HEX(t.haystack), '^(xx(?:..)*?)' || HEX(t.needle), 1)) // 2) FROM t",
            ),
            (
                "SELECT 2 * POSITION(X'BC', X'ABCD')",
                None,
                "SELECT 2 * (LENGTH(REGEXP_EXTRACT('xx' || HEX(UNHEX('ABCD')), '^(xx(?:..)*?)' || HEX(UNHEX('BC')), 1)) // 2)",
            ),
            (
                "SELECT 6 / POSITION(X'AB', X'ABCD')",
                None,
                "SELECT 6 / (LENGTH(REGEXP_EXTRACT('xx' || HEX(UNHEX('ABCD')), '^(xx(?:..)*?)' || HEX(UNHEX('AB')), 1)) // 2)",
            ),
        ):
            with self.subTest(sql=sql):
                expression = annotate_types(
                    parse_one(sql, read="snowflake"), schema=schema, dialect="snowflake"
                )
                self.assertEqual(expression.sql("duckdb"), expected)

    def test_binary_strposition_start(self):
        for name in ("POSITION", "CHARINDEX"):
            with self.subTest(name=name):
                expression = annotate_types(
                    parse_one(
                        f"SELECT {name}(t.needle, t.haystack, t.start_pos) FROM t",
                        read="snowflake",
                    ),
                    schema={"t": {"needle": "BINARY", "haystack": "BINARY", "start_pos": "BIGINT"}},
                    dialect="snowflake",
                )
                self.assertEqual(
                    expression.sql("duckdb"),
                    "SELECT CASE WHEN t.haystack IS NULL OR t.needle IS NULL OR "
                    "CASE WHEN t.start_pos <= 0 THEN 1 ELSE t.start_pos END IS NULL THEN NULL "
                    "WHEN CASE WHEN t.start_pos <= 0 THEN 1 ELSE t.start_pos END > "
                    "GREATEST(OCTET_LENGTH(t.haystack), 1) THEN 0 "
                    "ELSE COALESCE(NULLIF((LENGTH(REGEXP_EXTRACT('xx' || SUBSTRING(HEX(t.haystack), "
                    "((LEAST(CASE WHEN t.start_pos <= 0 THEN 1 ELSE t.start_pos END, "
                    "COALESCE(OCTET_LENGTH(t.haystack), 0) + 1) - 1) * 2) + 1), "
                    "'^(xx(?:..)*?)' || HEX(t.needle), 1)) // 2), 0) + "
                    "(LEAST(CASE WHEN t.start_pos <= 0 THEN 1 ELSE t.start_pos END, "
                    "COALESCE(OCTET_LENGTH(t.haystack), 0) + 1) - 1), 0) END FROM t",
                )

    def test_arg_min_max(self):
        for name in ("MIN", "MAX"):
            self.validate_identity(f"ARG_{name}_NULL(DISTINCT v, ts)")
            self.validate_identity(f"{name}_BY(v, ts)", f"ARG_{name}(v, ts)")

    def test_min_max(self):
        for name, func in (("MIN", exp.Min), ("MAX", exp.Max)):
            with self.subTest(name=name):
                self.validate_all(
                    f"SELECT {name}(x) FROM t",
                    write={
                        "duckdb": f"SELECT {name}(x) FROM t",
                        "postgres": f"SELECT {name}(x) FROM t",
                        "snowflake": f"SELECT {name}(x) FROM t",
                    },
                )
                sql = f"SELECT {name}(x, 2) FROM t"
                self.validate_all(
                    sql,
                    write={
                        "duckdb": sql,
                        "postgres": UnsupportedError,
                        "snowflake": UnsupportedError,
                        "sqlite": UnsupportedError,
                    },
                )
                expression = self.validate_identity(sql)
                aggregate = expression.find(func)
                self.assertEqual(aggregate.args["count"], exp.Literal.number(2))
                self.assertFalse(aggregate.expressions)
                for dialect in ("postgres", "snowflake", "sqlite"):
                    with self.assertLogs(generator_logger, level="WARNING") as logs:
                        self.assertEqual(expression.sql(dialect), sql)
                    self.assertIn("Argument 'count' is not supported", logs.output[0])

                for args, suffix in (
                    ("DISTINCT x", ""),
                    ("DISTINCT x, 2", ""),
                    ("x, 2 ORDER BY x", ""),
                    ("x, 2", " FILTER(WHERE x > 1)"),
                    ("x, 2", " OVER ()"),
                ):
                    expression = self.validate_identity(f"SELECT {name}({args}){suffix} FROM t")
                    self.assertEqual(self.parse_one(expression.sql("duckdb")), expression)

                for arg, dtype in (("1", "INT"), ("'a'", "VARCHAR")):
                    for count in ("", ", 2"):
                        expression = annotate_types(
                            self.parse_one(f"{name}({arg}{count})"), dialect="duckdb"
                        )
                        self.assertEqual(
                            expression.type,
                            exp.DataType.build(f"ARRAY<{dtype}>" if count else dtype),
                        )

    def test_date_trunc(self):
        for unit in ("MONTH", "HOUR"):
            self.validate_identity(f"DATE_TRUNC('{unit}', CAST('2024-05-09' AS DATE))")

        self.validate_all(
            "DATE_TRUNC('CENTURY', CAST('2024-05-15' AS DATE))",
            write={
                "duckdb": "DATE_TRUNC('CENTURY', CAST('2024-05-15' AS DATE))",
                "oracle": UnsupportedError,
                "teradata": UnsupportedError,
                "postgres": UnsupportedError,
                "exasol": UnsupportedError,
            },
        )

    def test_date_trunc_century(self):
        for unit in ("CENTURY", "CENTURIES", "C", "CENT"):
            for dtype in ("DATE", "TIMESTAMP"):
                with self.subTest(unit=unit, dtype=dtype):
                    sql = f"DATE_TRUNC('{unit}', CAST('2024-05-15' AS {dtype}))"
                    expression = self.validate_identity(sql)
                    self.assertEqual(
                        expression.sql("duckdb", unsupported_level=ErrorLevel.RAISE), sql
                    )
                    self.assertEqual(
                        self.parse_one(sql.replace("DATE_TRUNC", "DATETRUNC")), expression
                    )
                    for dialect in ("postgres", "exasol"):
                        with self.assertRaises(UnsupportedError):
                            expression.sql(dialect, unsupported_level=ErrorLevel.RAISE)

        for dtype in ("DATE", "TIMESTAMP"):
            sql = f"DATE_TRUNC('CENTURY', CAST('2024-05-15' AS {dtype}))"
            expression = parse_one(sql, read="postgres")
            self.assertEqual(expression.sql("postgres", unsupported_level=ErrorLevel.RAISE), sql)
            with self.assertRaisesRegex(UnsupportedError, "century boundaries"):
                expression.sql("duckdb", unsupported_level=ErrorLevel.RAISE)

    def test_join_by_type(self):
        for table in ("directed", "straight_join"):
            self.validate_identity(
                f"SELECT * FROM a JOIN BY (TYPE INNER) {table} AS b ON a.id = b.id",
                f"SELECT * FROM a INNER JOIN {table} AS b ON a.id = b.id",
            )

        for kind, side, normalized_kind in (
            ("inner", "", "INNER"),
            ("left", "LEFT", ""),
            ("right", "RIGHT", ""),
            ("full", "FULL", ""),
            ("semi", "", "SEMI"),
            ("anti", "", "ANTI"),
            ("right_semi", "RIGHT", "SEMI"),
            ("right_anti", "RIGHT", "ANTI"),
            ("mark", "", "MARK"),
            ("single", "", "SINGLE"),
        ):
            for suffix in ("", "_JOIN"):
                with self.subTest(kind=kind, suffix=suffix):
                    sql = f"SELECT * FROM a JOIN BY (TYPE {kind}{suffix}) b ON a.id = b.id"
                    op = (
                        f"JOIN BY (TYPE {kind.upper()})"
                        if kind in ("right_semi", "right_anti", "mark", "single")
                        else f"{kind.upper()} JOIN"
                    )
                    expression = self.validate_identity(
                        sql, f"SELECT * FROM a {op} b ON a.id = b.id"
                    )
                    join = expression.args["joins"][0]
                    self.assertEqual(join.side, side)
                    self.assertEqual(join.kind, normalized_kind)
                    self.assertEqual(self.parse_one(expression.sql("duckdb")), expression)

        self.validate_all(
            "SELECT * FROM a JOIN BY (TYPE left) b USING (id)",
            write={
                "duckdb": "SELECT * FROM a LEFT JOIN b USING (id)",
                "postgres": "SELECT * FROM a LEFT JOIN b USING (id)",
            },
        )
        self.validate_identity(
            "SELECT a.id, __mark_join_marker FROM a JOIN BY (TYPE MARK) b ON a.id = b.id"
        )
        self.validate_identity(
            "SELECT * FROM a JOIN BY (TYPE inner) b ON a.id = b.id JOIN c ON b.id = c.id",
            "SELECT * FROM a INNER JOIN b ON a.id = b.id JOIN c ON b.id = c.id",
        )

    def test_connect_disconnect(self):
        for sql in (
            "CONNECT qk",
            'CONNECT "remote db"',
            "CONNECT 'quack:localhost'",
            "CONNECT 'postgres:dbname=mydb host=localhost'",
            "CONNECT 'postgres:dbname=''my db'' host=localhost'",
        ):
            with self.subTest(sql=sql):
                expression = self.validate_identity(sql).assert_is(exp.ConnectTo)
                self.assertEqual(self.parse_one(expression.sql("duckdb")), expression)

        self.validate_identity("DISCONNECT").assert_is(exp.Disconnect)
        self.validate_identity(
            "SELECT connect, disconnect FROM t", "SELECT connect, disconnect FROM t"
        )
        statements = self.parse_one("CONNECT qk")
        self.assertIsInstance(statements.this, exp.Identifier)
        self.assertIsInstance(self.parse_one("CONNECT 'quack:localhost'").this, exp.Literal)

        for name in ("connect", "disconnect"):
            self.validate_identity(f"SELECT {name} FROM {name}")
            self.validate_identity(f"SELECT {name}.{name} AS {name} FROM t AS {name}")
            self.assertEqual(
                exp.maybe_parse(name, dialect="duckdb", into=exp.Column), exp.column(name)
            )
            self.assertEqual(
                exp.maybe_parse(f"{name} + 1", dialect="duckdb", into=exp.Expr),
                exp.column(name) + 1,
            )
            self.assertEqual(
                exp.maybe_parse(f"{name}.id", dialect="duckdb", into=exp.Expr),
                exp.column("id", name),
            )

    def test_quoted_variables(self):
        for name in ("my var", "1", 'my"var', "select", "MixedCase", "a.b"):
            quoted = exp.to_identifier(name, quoted=True).sql("duckdb")
            with self.subTest(name=name):
                expression = self.validate_identity(f"SELECT ${quoted} + 1")
                placeholder = expression.find(exp.Placeholder)
                self.assertEqual(placeholder.name, name)
                self.assertIsInstance(placeholder.this, exp.Identifier)
                self.assertTrue(placeholder.this.quoted)
                self.assertEqual(self.parse_one(expression.sql("duckdb")), expression)
                self.assertEqual(hash(expression.copy()), hash(expression))

        self.validate_identity('SELECT $"my var", $my')
        self.validate_identity("SELECT $1, ?")
        self.validate_identity('SELECT $"my var"[1]')
        expression = self.parse_one('SELECT $"my var"')
        self.assertEqual(
            exp.replace_placeholders(expression, **{"my var": 42}).sql("duckdb"), "SELECT 42"
        )

    def test_create_trigger(self):
        for sql, body_type in (
            (
                "CREATE TRIGGER audit_t AFTER UPDATE ON t REFERENCING OLD TABLE AS o "
                "NEW TABLE AS n FOR EACH STATEMENT INSERT INTO audit "
                "SELECT n.id, n.val - o.val FROM o JOIN n ON o.id = n.id",
                exp.Insert,
            ),
            (
                "CREATE TRIGGER audit_t AFTER INSERT ON t FOR EACH ROW "
                "INSERT INTO audit VALUES (NEW.id, NEW.val)",
                exp.Insert,
            ),
            (
                "CREATE OR REPLACE TRIGGER audit_t AFTER DELETE ON t FOR EACH ROW "
                "DELETE FROM audit WHERE id = OLD.id",
                exp.Delete,
            ),
            (
                'CREATE TRIGGER IF NOT EXISTS "audit t" BEFORE UPDATE OF val ON main.t '
                "FOR EACH STATEMENT UPDATE audit SET val = val + 1",
                exp.Update,
            ),
            (
                "CREATE TRIGGER audit_t AFTER INSERT ON t REFERENCING NEW TABLE AS n "
                "FOR EACH STATEMENT MERGE INTO audit USING n ON audit.id = n.id "
                "WHEN MATCHED THEN UPDATE SET val = n.val "
                "WHEN NOT MATCHED THEN INSERT VALUES (n.id, n.val)",
                exp.Merge,
            ),
        ):
            with self.subTest(sql=sql):
                expression = self.validate_identity(sql).assert_is(exp.Create)
                self.assertIsNone(expression.find(exp.Command))
                self.assertIsInstance(
                    expression.find(exp.TriggerProperties).args["execute"], body_type
                )
                self.assertEqual(self.parse_one(expression.sql("duckdb", pretty=True)), expression)

        for sql in (
            "DROP TRIGGER audit_t ON t",
            "DROP TRIGGER IF EXISTS audit_t ON main.t",
            'DROP TRIGGER "audit t" ON "main"."t"',
        ):
            self.validate_identity(sql).assert_is(exp.Drop)

    def test_create_trigger_command_fallback(self):
        for body in (
            "INSERT INTO audit SELECT trim(1, 2, 3)",
            "INSERT INTO audit SELECT abs(1, 2)",
        ):
            sql = f"CREATE TRIGGER tr AFTER INSERT ON t FOR EACH STATEMENT {body}"
            with self.subTest(sql=sql):
                self.validate_identity(sql, check_command_warning=True).assert_is(exp.Command)

    def test_nearest_join(self):
        for join in ("JOIN", "INNER JOIN", "LEFT JOIN", "LEFT OUTER JOIN"):
            for approximate in ("", "APPROX "):
                for metric, function in (
                    ("DISTANCE", "ARRAY_DISTANCE"),
                    ("SIMILARITY", "ARRAY_COSINE_SIMILARITY"),
                ):
                    sql = (
                        f"SELECT q.id, t.id FROM queries AS q {join} items AS t "
                        f"{approximate}NEAREST 2 BY {metric} {function}(q.embedding, t.embedding)"
                    )
                    with self.subTest(sql=sql):
                        expression = self.validate_identity(sql)
                        nearest = expression.find(exp.Nearest)
                        self.assertIsNotNone(nearest)
                        self.assertEqual(nearest.args["count"], exp.Literal.number(2))
                        self.assertEqual(nearest.args["approximate"], bool(approximate))
                        self.assertEqual(nearest.args["similarity"], metric == "SIMILARITY")

        self.validate_identity(
            "SELECT a.id, b.id FROM a JOIN b NEAREST 1 BY DISTANCE ABS(a.id - b.id)"
        )
        self.validate_identity(
            "SELECT a.id, b.id FROM a JOIN b APPROX NEAREST 1 BY DISTANCE ABS(a.id - b.id)"
        )
        self.validate_identity(
            "SELECT a.id, b.id FROM a JOIN b NEAREST 1 BY DISTANCE ABS(a.id - b.id) "
            "JOIN c ON b.id = c.id WHERE a.id > 0 ORDER BY a.id"
        )
        self.validate_identity(
            "SELECT * FROM a JOIN b NEAREST 1 BY DISTANCE ABS(a.id - b.id) "
            "JOIN c NEAREST 2 BY DISTANCE ABS(b.id - c.id)"
        )
        self.validate_identity(
            "SELECT * FROM a LEFT JOIN (SELECT * FROM b WHERE id > 0) AS b "
            "NEAREST 1 BY DISTANCE ABS(a.id - b.id)"
        )
        self.validate_identity(
            "SELECT * FROM a nearest JOIN b approx ON nearest.id = approx.id",
            "SELECT * FROM a AS nearest JOIN b AS approx ON nearest.id = approx.id",
        )
        self.validate_identity(
            'SELECT * FROM a JOIN b AS "nearest" NEAREST 1 BY DISTANCE ABS(a.id - "nearest".id)'
        )
        self.validate_identity(
            "SELECT a.id, b.id FROM a LEFT JOIN b NEAREST 1 BY DISTANCE ABS(a.id - b.id)",
            "SELECT\n  a.id,\n  b.id\nFROM a\nLEFT JOIN b NEAREST 1 BY DISTANCE ABS(a.id - b.id)",
            pretty=True,
        )
        self.validate_all(
            "SELECT * FROM a JOIN b NEAREST 1 BY DISTANCE ABS(a.id - b.id)",
            write={
                "duckdb": "SELECT * FROM a JOIN b NEAREST 1 BY DISTANCE ABS(a.id - b.id)",
                "postgres": UnsupportedError,
            },
        )
        for sql in (
            "SELECT * FROM a JOIN b NEAREST 1 DISTANCE ABS(a.id - b.id)",
            "SELECT * FROM a JOIN b NEAREST 1 BY ABS(a.id - b.id)",
            "SELECT * FROM a JOIN b NEAREST 1 BY DISTANCE",
        ):
            with self.subTest(sql=sql), self.assertRaises(ParseError):
                self.parse_one(sql)

    def test_lambda(self):
        for arrow, colon in (
            ("x -> x + 1", "LAMBDA x : x + 1"),
            ("(x, i) -> x + i", "LAMBDA x, i : x + i"),
        ):
            old_sql = f"SELECT LIST_TRANSFORM([1, 2, 3], {arrow})"
            new_sql = f"SELECT LIST_TRANSFORM([1, 2, 3], {colon})"
            with self.subTest(arrow=arrow):
                self.assertEqual(self.parse_one(old_sql), self.parse_one(new_sql))
                self.validate_all(
                    new_sql,
                    read={"duckdb": old_sql},
                    write={
                        "duckdb": new_sql,
                        "duckdb, version=1.2": old_sql,
                        "duckdb, version=1.3": new_sql,
                        "duckdb, version=2.0": new_sql,
                    },
                )

    def test_is_precedence(self):
        self.validate_identity(
            "SELECT NULL IS NOT NULL IS NULL", "SELECT (NOT NULL IS NULL) IS NULL"
        )

    def test_digit_separators(self):
        self.validate_identity("SELECT 1_000", "SELECT 1000")
        self.validate_identity("SELECT 1_000_000", "SELECT 1000000")
        self.validate_identity("SELECT 1_2_3 AS x", "SELECT 123 AS x")
        self.validate_identity("SELECT 1_0.2_5", "SELECT 10.25")
        self.validate_identity("SELECT 1.2e3_4", "SELECT 1.2e34")

        # An underscore only separates two digits; anywhere else the number ends and the
        # rest is the implicit alias (DuckDB test/sql/parser/digit_separators.test)
        self.validate_identity("SELECT 1__2", "SELECT 1 AS __2")
        self.validate_identity("SELECT 1_", "SELECT 1 AS _")
        self.validate_identity("SELECT 1e_5", "SELECT 1 AS e_5")
        self.validate_identity("SELECT 1_0e_5", "SELECT 10 AS e_5")
        self.validate_identity("SELECT 1._5", "SELECT 1. AS _5")

    def test_reserved_keyword_identifiers(self):
        # DuckDB keywords whose sqlglot entries used to carry the Postgres grammar's _p suffix,
        # plus DuckDB-specific reserved keywords (see duckdb_keywords())
        for keyword in (
            "anti",
            "asc",
            "asof",
            "at",
            "authorization",
            "binary",
            "by",
            "check",
            "collation",
            "columns",
            "concurrently",
            "create",
            "cross",
            "desc",
            "describe",
            "end",
            "false",
            "freeze",
            "full",
            "generated",
            "glob",
            "group",
            "ilike",
            "in",
            "inner",
            "is",
            "isnull",
            "join",
            "lambda",
            "lateral",
            "left",
            "like",
            "map",
            "natural",
            "notnull",
            "null",
            "outer",
            "overlaps",
            "pivot",
            "positional",
            "qualify",
            "right",
            "semi",
            "show",
            "similar",
            "struct",
            "summarize",
            "tablesample",
            "true",
            "try_cast",
            "tuple",
            "unpack",
            "unpivot",
            "verbose",
        ):
            with self.subTest(keyword=keyword):
                self.assertEqual(exp.column(keyword).sql("duckdb"), f'"{keyword}"')

    def test_duckdb(self):
        self.validate_identity("TRUNC(3.14)").assert_is(exp.Trunc)
        self.validate_all(
            "TRUNC(3.14159, 2)",
            read={
                "postgres": "TRUNC(3.14159, 2)",
                "duckdb": "TRUNC(3.14159, 2)",
            },
        )

        self.validate_identity("SELECT ([1,2,3])[:-:-1]", "SELECT ([1, 2, 3])[:-:-1]")
        self.validate_identity("SELECT ([1,2,3,4,5])[4:-:-2]", "SELECT ([1, 2, 3, 4, 5])[4:-:-2]")
        self.validate_identity("SELECT ([1,2,3,4,5])[2:-:1]", "SELECT ([1, 2, 3, 4, 5])[2:-:1]")
        self.validate_identity(
            "SELECT INTERVAL '1 hour'::VARCHAR", "SELECT CAST(INTERVAL '1' HOUR AS TEXT)"
        )
        self.validate_identity(
            "PIVOT duckdb_functions() ON schema_name USING AVG(LENGTH(function_name))::INTEGER GROUP BY schema_name",
            "PIVOT DUCKDB_FUNCTIONS() ON schema_name USING CAST(AVG(LENGTH(function_name)) AS INT) GROUP BY schema_name",
        )
        self.validate_identity("FROM_HEX('AA')", "UNHEX('AA')")
        self.validate_identity("SELECT str[0:1]")
        self.validate_identity("SELECT COSH(1.5)")
        self.validate_identity("SELECT MODE(category)")
        self.validate_identity("SELECT e'\\n'")
        self.validate_identity("SELECT e'\\t'")
        self.validate_identity(
            "SELECT e'update table_name set a = \\'foo\\' where 1 = 0' AS x FROM tab",
            "SELECT e'update table_name set a = ''foo'' where 1 = 0' AS x FROM tab",
        )
        with self.assertRaises(ParseError):
            parse_one("1 //", read="duckdb")

        expr = annotate_types(
            self.validate_identity(
                "WITH _data AS (SELECT [{'a': 1, 'b': 2}, {'a': 2, 'b': 3}] AS col) SELECT t.col['b'] FROM _data, UNNEST(_data.col) AS t(col) WHERE t.col['a'] = 1",
                "WITH _data AS (SELECT [{'a': 1, 'b': 2}, {'a': 2, 'b': 3}] AS col) SELECT t.col['b'] FROM _data JOIN UNNEST(_data.col) AS t(col) ON TRUE WHERE t.col['a'] = 1",
            )
        )
        self.assertEqual(
            expr.sql(dialect="bigquery"),
            "WITH _data AS (SELECT [STRUCT(1 AS a, 2 AS b), STRUCT(2 AS a, 3 AS b)] AS col) SELECT col.b FROM _data, UNNEST(_data.col) AS col WHERE col.a = 1",
        )

        struct_array_type = exp.maybe_parse(
            "STRUCT(k TEXT, v STRUCT(v_str TEXT, v_int INT, v_int_arr INT[]))[]",
            into=exp.DataType,
            dialect="duckdb",
        )
        self.assertEqual(
            struct_array_type.sql("duckdb"),
            "STRUCT(k TEXT, v STRUCT(v_str TEXT, v_int INT, v_int_arr INT[]))[]",
        )

        self.validate_all(
            "(c LIKE 'a' OR c LIKE 'b') AND other_cond",
            read={
                "databricks": "c LIKE ANY ('a', 'b') AND other_cond",
            },
        )
        self.validate_all(
            "SELECT FIRST_VALUE(c IGNORE NULLS) OVER (PARTITION BY gb ORDER BY ob) FROM t",
            write={
                "duckdb": "SELECT FIRST_VALUE(c IGNORE NULLS) OVER (PARTITION BY gb ORDER BY ob) FROM t",
                "sqlite": UnsupportedError,
                "mysql": UnsupportedError,
                "postgres": UnsupportedError,
            },
        )
        self.validate_all(
            "SELECT FIRST_VALUE(c RESPECT NULLS) OVER (PARTITION BY gb ORDER BY ob) FROM t",
            write={
                "duckdb": "SELECT FIRST_VALUE(c RESPECT NULLS) OVER (PARTITION BY gb ORDER BY ob) FROM t",
                "sqlite": "SELECT FIRST_VALUE(c) OVER (PARTITION BY gb ORDER BY ob NULLS LAST) FROM t",
                "mysql": "SELECT FIRST_VALUE(c) RESPECT NULLS OVER (PARTITION BY gb ORDER BY CASE WHEN ob IS NULL THEN 1 ELSE 0 END, ob) FROM t",
                "postgres": UnsupportedError,
            },
        )
        self.validate_all(
            "CAST(x AS UUID)",
            write={
                "bigquery": "CAST(x AS STRING)",
                "duckdb": "CAST(x AS UUID)",
            },
        )

        self.validate_all(
            "SELECT APPROX_TOP_K(category, 3) FROM t",
            write={
                "snowflake": "SELECT APPROX_TOP_K(category, 3) FROM t",
                "duckdb": UnsupportedError,
            },
        )

        self.validate_all(
            """SELECT CASE WHEN JSON_VALID('{"x: 1}') THEN CAST('{"x: 1}' AS JSON) ELSE NULL END""",
            read={
                "duckdb": """SELECT CASE WHEN JSON_VALID('{"x: 1}') THEN CAST('{"x: 1}' AS JSON) ELSE NULL END""",
                "snowflake": """SELECT TRY_PARSE_JSON('{"x: 1}')""",
            },
        )
        self.validate_all(
            "SELECT straight_join",
            write={
                "duckdb": "SELECT straight_join",
                "mysql": "SELECT `straight_join`",
            },
        )
        self.validate_all(
            'STRUCT_PACK("a b" := 1)',
            write={
                "duckdb": "{'a b': 1}",
                "spark": "STRUCT(1 AS `a b`)",
                "snowflake": "OBJECT_CONSTRUCT('a b', 1)",
            },
        )
        self.validate_all(
            "ARRAY_TO_STRING(arr, delim)",
            read={
                "bigquery": "ARRAY_TO_STRING(arr, delim)",
                "postgres": "ARRAY_TO_STRING(arr, delim)",
                "presto": "ARRAY_JOIN(arr, delim)",
                "spark": "ARRAY_JOIN(arr, delim)",
            },
            write={
                "bigquery": "ARRAY_TO_STRING(arr, delim)",
                "duckdb": "ARRAY_TO_STRING(arr, delim)",
                "postgres": "ARRAY_TO_STRING(arr, delim)",
                "presto": "ARRAY_JOIN(arr, delim)",
                "snowflake": "ARRAY_TO_STRING(arr, delim)",
                "spark": "ARRAY_JOIN(arr, delim)",
                "tsql": "STRING_AGG(arr, delim)",
            },
        )
        self.validate_all(
            "SELECT CASE WHEN delim IS NULL THEN NULL ELSE ARRAY_TO_STRING(LIST_TRANSFORM(arr, LAMBDA x : COALESCE(CAST(x AS TEXT), '')), delim) END",
            read={
                "snowflake": "SELECT ARRAY_TO_STRING(arr, delim)",
            },
        )
        self.validate_all(
            "SELECT ARRAY_TO_STRING(LIST_TRANSFORM([1, 2, 3, NULL, 5], LAMBDA x : COALESCE(CAST(x AS TEXT), '*')), ',')",
            read={
                "postgres": "SELECT ARRAY_TO_STRING(ARRAY[1, 2, 3, NULL, 5], ',', '*')",
                "presto": "SELECT ARRAY_JOIN(ARRAY[1, 2, 3, NULL, 5], ',', '*')",
            },
        )
        self.validate_all(
            "SELECT SUM(X) OVER (ORDER BY x)",
            write={
                "bigquery": "SELECT SUM(X) OVER (ORDER BY x) FROM (SELECT 1)",
                "duckdb": "SELECT SUM(X) OVER (ORDER BY x)",
                "mysql": "SELECT SUM(X) OVER (ORDER BY CASE WHEN x IS NULL THEN 1 ELSE 0 END, x)",
            },
        )
        self.validate_all(
            "SELECT SUM(X) OVER (ORDER BY x RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)",
            write={
                "bigquery": "SELECT SUM(X) OVER (ORDER BY x RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM (SELECT 1)",
                "duckdb": "SELECT SUM(X) OVER (ORDER BY x RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)",
                "mysql": "SELECT SUM(X) OVER (ORDER BY x RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)",
            },
        )
        self.validate_all(
            "SELECT * FROM x ORDER BY 1 NULLS LAST",
            write={
                "duckdb": "SELECT * FROM x ORDER BY 1",
                "mysql": "SELECT * FROM x ORDER BY 1",
            },
        )

        self.validate_all(
            "CREATE TEMPORARY FUNCTION f1(a BIGINT, b BIGINT) AS (a + b)",
            read={
                "bigquery": "CREATE TEMP FUNCTION f1(a INT64, b INT64) AS (a + b)",
            },
        )
        self.validate_identity("SELECT GET_BIT(CAST('0110010' AS BIT), 2)")
        self.validate_identity("SELECT 1 WHERE x > $1")
        self.validate_identity("SELECT 1 WHERE x > $name")
        self.validate_identity("SELECT 1 AS a$b")
        self.validate_identity("""SELECT '{"x": 1}' -> c FROM t""")

        self.assertEqual(
            parse_one("select * from t limit (select 5)").sql(dialect="duckdb"),
            exp.select("*").from_("t").limit(exp.select("5").subquery()).sql(dialect="duckdb"),
        )
        self.assertEqual(
            parse_one("select * from t offset (select 5)").sql(dialect="duckdb"),
            exp.select("*").from_("t").offset(exp.select("5").subquery()).sql(dialect="duckdb"),
        )

        self.validate_all(
            "{'a': 1, 'b': '2'}",
            write={
                "presto": "CAST(ROW(1, '2') AS ROW(a INTEGER, b VARCHAR))",
            },
        )
        self.validate_all(
            "struct_pack(a := 1, b := 2)",
            write={
                "presto": "CAST(ROW(1, 2) AS ROW(a INTEGER, b INTEGER))",
            },
        )
        self.validate_all(
            "struct_pack(a := 1, b := x)",
            write={
                "duckdb": "{'a': 1, 'b': x}",
                "presto": UnsupportedError,
            },
        )

        for join_type in ("SEMI", "ANTI"):
            exists = "EXISTS" if join_type == "SEMI" else "NOT EXISTS"

            self.validate_all(
                f"SELECT * FROM t1 {join_type} JOIN t2 ON t1.x = t2.x",
                write={
                    "bigquery": f"SELECT * FROM t1 WHERE {exists}(SELECT 1 FROM t2 WHERE t1.x = t2.x)",
                    "clickhouse": f"SELECT * FROM t1 {join_type} JOIN t2 ON t1.x = t2.x",
                    "databricks": f"SELECT * FROM t1 {join_type} JOIN t2 ON t1.x = t2.x",
                    "doris": f"SELECT * FROM t1 LEFT {join_type} JOIN t2 ON t1.x = t2.x",
                    "drill": f"SELECT * FROM t1 WHERE {exists}(SELECT 1 FROM t2 WHERE t1.x = t2.x)",
                    "duckdb": f"SELECT * FROM t1 {join_type} JOIN t2 ON t1.x = t2.x",
                    "hive": f"SELECT * FROM t1 {join_type} JOIN t2 ON t1.x = t2.x",
                    "mysql": f"SELECT * FROM t1 WHERE {exists}(SELECT 1 FROM t2 WHERE t1.x = t2.x)",
                    "oracle": f"SELECT * FROM t1 WHERE {exists}(SELECT 1 FROM t2 WHERE t1.x = t2.x)",
                    "postgres": f"SELECT * FROM t1 WHERE {exists}(SELECT 1 FROM t2 WHERE t1.x = t2.x)",
                    "presto": f"SELECT * FROM t1 WHERE {exists}(SELECT 1 FROM t2 WHERE t1.x = t2.x)",
                    "redshift": f"SELECT * FROM t1 WHERE {exists}(SELECT 1 FROM t2 WHERE t1.x = t2.x)",
                    "snowflake": f"SELECT * FROM t1 WHERE {exists}(SELECT 1 FROM t2 WHERE t1.x = t2.x)",
                    "spark": f"SELECT * FROM t1 {join_type} JOIN t2 ON t1.x = t2.x",
                    "sqlite": f"SELECT * FROM t1 WHERE {exists}(SELECT 1 FROM t2 WHERE t1.x = t2.x)",
                    "starrocks": f"SELECT * FROM t1 {join_type} JOIN t2 ON t1.x = t2.x",
                    "teradata": f"SELECT * FROM t1 WHERE {exists}(SELECT 1 FROM t2 WHERE t1.x = t2.x)",
                    "trino": f"SELECT * FROM t1 WHERE {exists}(SELECT 1 FROM t2 WHERE t1.x = t2.x)",
                    "tsql": f"SELECT * FROM t1 WHERE {exists}(SELECT 1 FROM t2 WHERE t1.x = t2.x)",
                },
            )
            self.validate_all(
                f"SELECT * FROM t1 {join_type} JOIN t2 ON t1.x = t2.x",
                read={
                    "duckdb": f"SELECT * FROM t1 {join_type} JOIN t2 ON t1.x = t2.x",
                    "spark": f"SELECT * FROM t1 LEFT {join_type} JOIN t2 ON t1.x = t2.x",
                },
            )

        self.validate_identity("SELECT EXP(1)")
        self.validate_identity("""SELECT '{"duck": [1, 2, 3]}' -> '$.duck[#-1]'""")

        self.validate_all(
            "SELECT RANGE(1, 5)",
            write={
                "duckdb": "SELECT RANGE(1, 5)",
                "spark": "SELECT IF(FALSE, ARRAY(), SEQUENCE(1, 4))",
                "snowflake": "SELECT ARRAY_GENERATE_RANGE(1, 5)",
            },
        )
        self.validate_all(
            "SELECT RANGE(1, 5, 2)",
            write={
                "duckdb": "SELECT RANGE(1, 5, 2)",
                "spark": "SELECT IF(FALSE, ARRAY(), SEQUENCE(1, 3, 2))",
            },
        )
        self.validate_all(
            "SELECT RANGE(1, 1)",
            write={
                "duckdb": "SELECT RANGE(1, 1)",
                "spark": "SELECT IF(TRUE, ARRAY(), SEQUENCE(1, 0))",
            },
        )
        self.validate_all(
            "SELECT RANGE(5, 1, -1)",
            write={
                "bigquery": "SELECT GENERATE_ARRAY(5, 1 + 1, -1)",
                "duckdb": "SELECT RANGE(5, 1, -1)",
                "postgres": "SELECT GENERATE_SERIES(5, 1 + 1, -1)",
                "spark": "SELECT IF(FALSE, ARRAY(), SEQUENCE(5, 2, -1))",
                "snowflake": "SELECT ARRAY_GENERATE_RANGE(5, 1, -1)",
            },
        )
        self.validate_all(
            "SELECT RANGE(5, 1, 0)",
            write={
                "duckdb": "SELECT RANGE(5, 1, 0)",
                "spark": "SELECT IF(TRUE, ARRAY(), SEQUENCE(5, 1, 0))",
            },
        )
        self.validate_all(
            "WITH t AS (SELECT 5 AS c) SELECT RANGE(1, c) FROM t",
            write={
                "duckdb": "WITH t AS (SELECT 5 AS c) SELECT RANGE(1, c) FROM t",
                "spark": "WITH t AS (SELECT 5 AS c) SELECT IF((c - 1) < 1, ARRAY(), SEQUENCE(1, (c - 1))) FROM t",
            },
        )
        # Test edge case: RANGE(1, 2) should return [1], not []
        self.validate_all(
            "WITH t AS (SELECT 2 AS c) SELECT RANGE(1, c) FROM t",
            write={
                "duckdb": "WITH t AS (SELECT 2 AS c) SELECT RANGE(1, c) FROM t",
                "spark": "WITH t AS (SELECT 2 AS c) SELECT IF((c - 1) < 1, ARRAY(), SEQUENCE(1, (c - 1))) FROM t",
            },
        )
        self.validate_all(
            "SELECT RANGE(1, 2)",
            write={
                "duckdb": "SELECT RANGE(1, 2)",
                "spark": "SELECT IF(FALSE, ARRAY(), SEQUENCE(1, 1))",
            },
        )
        self.validate_all(
            """SELECT JSON_EXTRACT('{"duck": [1, 2, 3]}', '/duck/0')""",
            write={
                "": """SELECT JSON_EXTRACT('{"duck": [1, 2, 3]}', '/duck/0')""",
                "duckdb": """SELECT '{"duck": [1, 2, 3]}' -> '/duck/0'""",
            },
        )
        self.validate_all(
            """SELECT JSON('{"fruit":"banana"}') -> 'fruit'""",
            write={
                "duckdb": """SELECT JSON('{"fruit":"banana"}') -> '$.fruit'""",
                "snowflake": """SELECT GET_PATH(PARSE_JSON('{"fruit":"banana"}'), 'fruit')""",
            },
        )
        self.validate_all(
            """SELECT JSON('{"fruit": {"foo": "banana"}}') -> 'fruit' -> 'foo'""",
            write={
                "duckdb": """SELECT JSON('{"fruit": {"foo": "banana"}}') -> '$.fruit' -> '$.foo'""",
                "snowflake": """SELECT GET_PATH(GET_PATH(PARSE_JSON('{"fruit": {"foo": "banana"}}'), 'fruit'), 'foo')""",
            },
        )
        self.validate_all(
            "CASE WHEN JSON_TYPE(x) = 'NULL' THEN NULL ELSE x END",
            read={
                "snowflake": "STRIP_NULL_VALUE(x)",
            },
        )
        self.validate_all(
            """SELECT CASE WHEN JSON_TYPE(JSON('{"a": null}') -> '$.a') = 'NULL' THEN NULL ELSE JSON('{"a": null}') -> '$.a' END""",
            read={
                "snowflake": """SELECT STRIP_NULL_VALUE(GET_PATH(PARSE_JSON('{"a": null}'), 'a'))""",
            },
        )
        self.validate_all(
            "SELECT {'bla': column1, 'foo': column2, 'bar': column3} AS data FROM source_table",
            read={
                "bigquery": "SELECT STRUCT(column1 AS bla, column2 AS foo, column3 AS bar) AS data FROM source_table",
                "duckdb": "SELECT {'bla': column1, 'foo': column2, 'bar': column3} AS data FROM source_table",
            },
            write={
                "bigquery": "SELECT STRUCT(column1 AS bla, column2 AS foo, column3 AS bar) AS data FROM source_table",
            },
        )
        self.validate_all(
            "WITH cte(x) AS (SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3) SELECT AVG(x) FILTER (WHERE x > 1) FROM cte",
            write={
                "duckdb": "WITH cte(x) AS (SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3) SELECT AVG(x) FILTER(WHERE x > 1) FROM cte",
                "snowflake": "WITH cte(x) AS (SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3) SELECT AVG(IFF(x > 1, x, NULL)) FROM cte",
            },
        )
        self.validate_all(
            "SELECT AVG(x) FILTER (WHERE TRUE) FROM t",
            write={
                "duckdb": "SELECT AVG(x) FILTER(WHERE TRUE) FROM t",
                "snowflake": "SELECT AVG(IFF(TRUE, x, NULL)) FROM t",
            },
        )
        self.validate_all(
            "SELECT COUNT(*) FILTER (WHERE b > 0) FROM t",
            write={
                "duckdb": "SELECT COUNT(*) FILTER(WHERE b > 0) FROM t",
                "snowflake": "SELECT COUNT_IF(b > 0) FROM t",
            },
        )
        self.validate_all(
            "SELECT c, COUNT(*) FILTER (WHERE b > 0) OVER (PARTITION BY c) FROM t",
            write={
                "duckdb": "SELECT c, COUNT(*) FILTER(WHERE b > 0) OVER (PARTITION BY c) FROM t",
                "snowflake": "SELECT c, COUNT_IF(b > 0) OVER (PARTITION BY c) FROM t",
            },
        )
        self.validate_all(
            "SELECT COUNT(t.*) FILTER (WHERE b > 0) FROM t",
            write={
                "duckdb": "SELECT COUNT(t.*) FILTER(WHERE b > 0) FROM t",
                "snowflake": "SELECT COUNT_IF(b > 0) FROM t",
            },
        )
        self.validate_all(
            "SELECT COUNT(DISTINCT a) FILTER (WHERE b > 0) FROM t",
            write={
                "duckdb": "SELECT COUNT(DISTINCT a) FILTER(WHERE b > 0) FROM t",
                "snowflake": "SELECT COUNT(DISTINCT IFF(b > 0, a, NULL)) FROM t",
            },
        )
        self.validate_all(
            "SELECT ARRAY_AGG(DISTINCT a) FILTER (WHERE a IS NOT NULL)",
            write={
                "duckdb": "SELECT ARRAY_AGG(DISTINCT a) FILTER(WHERE NOT a IS NULL)",
                "snowflake": "SELECT ARRAY_AGG(DISTINCT IFF(NOT a IS NULL, a, NULL))",
            },
        )
        self.validate_all(
            "SELECT ARRAY_AGG(col ORDER BY sort_col) FILTER (WHERE col IS NOT NULL)",
            write={
                "duckdb": "SELECT ARRAY_AGG(col ORDER BY sort_col) FILTER(WHERE NOT col IS NULL)",
                "snowflake": "SELECT ARRAY_AGG(IFF(NOT col IS NULL, col, NULL)) WITHIN GROUP (ORDER BY sort_col)",
            },
        )
        self.validate_all(
            "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY b) FILTER (WHERE a IS NOT NULL) FROM t",
            write={
                "snowflake": "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY IFF(NOT a IS NULL, b, NULL)) FROM t",
            },
        )
        self.validate_all(
            "SELECT PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY b DESC) FILTER (WHERE b > 0) FROM t",
            write={
                "snowflake": "SELECT PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY IFF(b > 0, b, NULL) DESC NULLS LAST) FROM t",
            },
        )
        self.validate_all(
            "SELECT MODE() WITHIN GROUP (ORDER BY col) FILTER (WHERE b < 3) FROM t",
            write={
                "snowflake": "SELECT MODE(IFF(b < 3, col, NULL)) FROM t",
            },
        )
        self.validate_all(
            "SELECT UNNEST(ARRAY[1, 2, 3]), UNNEST(ARRAY[4, 5]), UNNEST(ARRAY[6])",
            write={
                "bigquery": "SELECT IF(pos = pos_2, col, NULL) AS col, IF(pos = pos_3, col_2, NULL) AS col_2, IF(pos = pos_4, col_3, NULL) AS col_3 FROM UNNEST(GENERATE_ARRAY(0, GREATEST(ARRAY_LENGTH([1, 2, 3]), ARRAY_LENGTH([4, 5]), ARRAY_LENGTH([6])) - 1)) AS pos CROSS JOIN UNNEST([1, 2, 3]) AS col WITH OFFSET AS pos_2 CROSS JOIN UNNEST([4, 5]) AS col_2 WITH OFFSET AS pos_3 CROSS JOIN UNNEST([6]) AS col_3 WITH OFFSET AS pos_4 WHERE ((pos = pos_2 OR (pos > (ARRAY_LENGTH([1, 2, 3]) - 1) AND pos_2 = (ARRAY_LENGTH([1, 2, 3]) - 1))) AND (pos = pos_3 OR (pos > (ARRAY_LENGTH([4, 5]) - 1) AND pos_3 = (ARRAY_LENGTH([4, 5]) - 1)))) AND (pos = pos_4 OR (pos > (ARRAY_LENGTH([6]) - 1) AND pos_4 = (ARRAY_LENGTH([6]) - 1)))",
                "presto": "SELECT IF(_u.pos = _u_2.pos_2, _u_2.col) AS col, IF(_u.pos = _u_3.pos_3, _u_3.col_2) AS col_2, IF(_u.pos = _u_4.pos_4, _u_4.col_3) AS col_3 FROM UNNEST(SEQUENCE(1, GREATEST(CARDINALITY(ARRAY[1, 2, 3]), CARDINALITY(ARRAY[4, 5]), CARDINALITY(ARRAY[6])))) AS _u(pos) CROSS JOIN UNNEST(ARRAY[1, 2, 3]) WITH ORDINALITY AS _u_2(col, pos_2) CROSS JOIN UNNEST(ARRAY[4, 5]) WITH ORDINALITY AS _u_3(col_2, pos_3) CROSS JOIN UNNEST(ARRAY[6]) WITH ORDINALITY AS _u_4(col_3, pos_4) WHERE ((_u.pos = _u_2.pos_2 OR (_u.pos > CARDINALITY(ARRAY[1, 2, 3]) AND _u_2.pos_2 = CARDINALITY(ARRAY[1, 2, 3]))) AND (_u.pos = _u_3.pos_3 OR (_u.pos > CARDINALITY(ARRAY[4, 5]) AND _u_3.pos_3 = CARDINALITY(ARRAY[4, 5])))) AND (_u.pos = _u_4.pos_4 OR (_u.pos > CARDINALITY(ARRAY[6]) AND _u_4.pos_4 = CARDINALITY(ARRAY[6])))",
            },
        )

        self.validate_all(
            "SELECT UNNEST(ARRAY[1, 2, 3]), UNNEST(ARRAY[4, 5]), UNNEST(ARRAY[6]) FROM x",
            write={
                "bigquery": "SELECT IF(pos = pos_2, col, NULL) AS col, IF(pos = pos_3, col_2, NULL) AS col_2, IF(pos = pos_4, col_3, NULL) AS col_3 FROM x CROSS JOIN UNNEST(GENERATE_ARRAY(0, GREATEST(ARRAY_LENGTH([1, 2, 3]), ARRAY_LENGTH([4, 5]), ARRAY_LENGTH([6])) - 1)) AS pos CROSS JOIN UNNEST([1, 2, 3]) AS col WITH OFFSET AS pos_2 CROSS JOIN UNNEST([4, 5]) AS col_2 WITH OFFSET AS pos_3 CROSS JOIN UNNEST([6]) AS col_3 WITH OFFSET AS pos_4 WHERE ((pos = pos_2 OR (pos > (ARRAY_LENGTH([1, 2, 3]) - 1) AND pos_2 = (ARRAY_LENGTH([1, 2, 3]) - 1))) AND (pos = pos_3 OR (pos > (ARRAY_LENGTH([4, 5]) - 1) AND pos_3 = (ARRAY_LENGTH([4, 5]) - 1)))) AND (pos = pos_4 OR (pos > (ARRAY_LENGTH([6]) - 1) AND pos_4 = (ARRAY_LENGTH([6]) - 1)))",
                "presto": "SELECT IF(_u.pos = _u_2.pos_2, _u_2.col) AS col, IF(_u.pos = _u_3.pos_3, _u_3.col_2) AS col_2, IF(_u.pos = _u_4.pos_4, _u_4.col_3) AS col_3 FROM x CROSS JOIN UNNEST(SEQUENCE(1, GREATEST(CARDINALITY(ARRAY[1, 2, 3]), CARDINALITY(ARRAY[4, 5]), CARDINALITY(ARRAY[6])))) AS _u(pos) CROSS JOIN UNNEST(ARRAY[1, 2, 3]) WITH ORDINALITY AS _u_2(col, pos_2) CROSS JOIN UNNEST(ARRAY[4, 5]) WITH ORDINALITY AS _u_3(col_2, pos_3) CROSS JOIN UNNEST(ARRAY[6]) WITH ORDINALITY AS _u_4(col_3, pos_4) WHERE ((_u.pos = _u_2.pos_2 OR (_u.pos > CARDINALITY(ARRAY[1, 2, 3]) AND _u_2.pos_2 = CARDINALITY(ARRAY[1, 2, 3]))) AND (_u.pos = _u_3.pos_3 OR (_u.pos > CARDINALITY(ARRAY[4, 5]) AND _u_3.pos_3 = CARDINALITY(ARRAY[4, 5])))) AND (_u.pos = _u_4.pos_4 OR (_u.pos > CARDINALITY(ARRAY[6]) AND _u_4.pos_4 = CARDINALITY(ARRAY[6])))",
            },
        )
        self.validate_all(
            "SELECT UNNEST(x) + 1",
            write={
                "bigquery": "SELECT IF(pos = pos_2, col, NULL) + 1 AS col FROM UNNEST(GENERATE_ARRAY(0, GREATEST(ARRAY_LENGTH(x)) - 1)) AS pos CROSS JOIN UNNEST(x) AS col WITH OFFSET AS pos_2 WHERE pos = pos_2 OR (pos > (ARRAY_LENGTH(x) - 1) AND pos_2 = (ARRAY_LENGTH(x) - 1))",
            },
        )
        self.validate_all(
            "SELECT UNNEST(x) + 1 AS y",
            write={
                "bigquery": "SELECT IF(pos = pos_2, y, NULL) + 1 AS y FROM UNNEST(GENERATE_ARRAY(0, GREATEST(ARRAY_LENGTH(x)) - 1)) AS pos CROSS JOIN UNNEST(x) AS y WITH OFFSET AS pos_2 WHERE pos = pos_2 OR (pos > (ARRAY_LENGTH(x) - 1) AND pos_2 = (ARRAY_LENGTH(x) - 1))",
            },
        )
        self.validate_all(
            "SELECT DATE_DIFF('DAY', CAST('2020-01-01' AS DATE), CAST('2025-10-12' AS DATE))",
            read={
                "snowflake": "SELECT DATEDIFF('day', '2020-01-01', '2025-10-12')",
            },
        )
        self.validate_all(
            "SELECT DATE_DIFF('X'') ; SELECT 1; --', CAST('2020-01-01' AS TIMESTAMP), CAST('2025-10-12' AS TIMESTAMP))",
            read={
                "redshift": "SELECT DATEDIFF('x'') ; SELECT 1; --', '2020-01-01', '2025-10-12')",
            },
            write={
                "duckdb": "SELECT DATE_DIFF('X'') ; SELECT 1; --', CAST('2020-01-01' AS TIMESTAMP), CAST('2025-10-12' AS TIMESTAMP))",
            },
        )
        self.validate_all(
            "SELECT DATE_DIFF('SECOND', CAST('2020-01-01' AS DATE), CAST('2025-10-12 00:56:42.345' AS TIMESTAMP))",
            read={
                "duckdb": "SELECT DATE_DIFF('SECOND', CAST('2020-01-01' AS DATE), CAST('2025-10-12 00:56:42.345' AS TIMESTAMP))",
                "snowflake": "SELECT DATEDIFF('second', '2020-01-01', '2025-10-12 00:56:42.345')",
            },
        )
        self.validate_all(
            "SELECT DATE_DIFF('SECOND', CAST('2020-01-01' AS DATE), CAST('2025-10-12 00:56:42.345+07:00' AS TIMESTAMPTZ))",
            read={
                "duckdb": "SELECT DATE_DIFF('SECOND', CAST('2020-01-01' AS DATE), CAST('2025-10-12 00:56:42.345+07:00' AS TIMESTAMPTZ))",
                "snowflake": "SELECT DATEDIFF('second', '2020-01-01', '2025-10-12 00:56:42.345+07:00')",
            },
        )

        # https://github.com/duckdb/duckdb/releases/tag/v0.8.0
        self.assertEqual(
            parse_one("a / b", read="duckdb").assert_is(exp.Div).sql(dialect="duckdb"), "a / b"
        )
        self.assertEqual(
            parse_one("a // b", read="duckdb").assert_is(exp.IntDiv).sql(dialect="duckdb"), "a // b"
        )

        self.validate_identity(
            "SELECT tbl.x*1e4+tbl.y FROM tbl",
            "SELECT tbl.x * 1e4 + tbl.y FROM tbl",
        )
        self.validate_identity("DAYNAME(x)")
        self.validate_identity("MONTHNAME(x)")
        self.validate_identity(
            "SELECT LIST_TRANSFORM([5, NULL, 6], (x, y) -> COALESCE(x, y, 0) + 1)",
            "SELECT LIST_TRANSFORM([5, NULL, 6], LAMBDA x, y : COALESCE(x, y, 0) + 1)",
        )
        self.validate_identity(
            "SELECT LIST_TRANSFORM([5, NULL, 6], LAMBDA x, y : COALESCE(x, y, 0) + 1)"
        )
        self.validate_identity(
            "SELECT LIST_TRANSFORM(LIST_FILTER([0, 1, 2, 3, 4, 5], LAMBDA x : x % 2 = 0), LAMBDA y : y * y)"
        )
        self.validate_identity(
            """ARG_MIN({'d': "DATE", 'ts': "TIMESTAMP", 'i': "INT", 'b': "BIGINT", 's': "VARCHAR"}, "DOUBLE")"""
        )
        self.validate_identity(
            "ARG_MAX(keyword_name, keyword_category, 3 ORDER BY keyword_name DESC)"
        )
        self.validate_identity("INSERT INTO t DEFAULT VALUES RETURNING (c1)")
        self.validate_identity("CREATE TABLE notes (watermark TEXT)")
        self.validate_identity("SELECT LIST_TRANSFORM([5, NULL, 6], LAMBDA x : COALESCE(x, 0) + 1)")
        self.validate_identity("SELECT LIST_TRANSFORM(nbr, LAMBDA x : x + 1) FROM article AS a")
        self.validate_identity("SELECT * FROM my_ducklake.demo AT (VERSION => 2)")
        self.validate_identity(
            "SELECT * FROM t1 AS a AT (VERSION => 3) JOIN t2 AS b AT (TIMESTAMP => NOW() - INTERVAL '1' WEEK) ON a.id = b.id"
        )
        self.validate_all(
            "SELECT * FROM t1 AS a AT (TIMESTAMP => CAST('2024-01-01' AS TIMESTAMP))",
            read={
                "snowflake": "SELECT * FROM t1 AT (TIMESTAMP => '2024-01-01'::TIMESTAMP) AS a",
            },
        )
        self.validate_identity("SELECT TO_BINARY('test')")
        self.validate_identity("SELECT UUIDV7()")
        self.validate_identity("SELECT TRY(LOG(0))")
        self.validate_identity("x::timestamp", "CAST(x AS TIMESTAMP)")
        self.validate_identity("x::timestamp without time zone", "CAST(x AS TIMESTAMP)")
        self.validate_identity("x::timestamp with time zone", "CAST(x AS TIMESTAMPTZ)")
        self.validate_identity("CAST(x AS FOO)")
        self.validate_identity("SELECT UNNEST([1, 2])").selects[0].assert_is(exp.UDTF)
        self.validate_identity("'red' IN flags").args["field"].assert_is(exp.Column)
        self.validate_identity("'red' IN tbl.flags")
        self.validate_identity("CREATE TABLE tbl1 (u UNION(num INT, str TEXT))")
        self.validate_identity("INSERT INTO x BY NAME SELECT 1 AS y")
        self.validate_identity("INSERT INTO abc.s.sort BY NAME SELECT 1 AS n")
        self.validate_identity("SELECT 1 AS x UNION ALL BY NAME SELECT 2 AS x")
        self.validate_identity("SELECT SUM(x) FILTER (x = 1)", "SELECT SUM(x) FILTER(WHERE x = 1)")
        self.validate_identity("SELECT * FROM GLOB(x)")
        self.validate_identity("SELECT MAP(['key1', 'key2', 'key3'], [10, 20, 30])")
        self.validate_identity("SELECT MAP {'x': 1}")
        self.validate_identity("SELECT (MAP {'x': 1})['x']")
        self.validate_identity("SELECT df1.*, df2.* FROM df1 POSITIONAL JOIN df2")
        self.validate_identity("MAKE_TIMESTAMP(1992, 9, 20, 13, 34, 27.123456)")
        self.validate_identity("MAKE_TIMESTAMP(1667810584123456)")
        self.validate_identity("SELECT EPOCH_MS(10) AS t")
        self.validate_identity("SELECT MAKE_TIMESTAMP(10) AS t")
        self.validate_identity("SELECT TO_TIMESTAMP(10) AS t")
        self.validate_identity("SELECT UNNEST(col, recursive := TRUE) FROM t")
        self.validate_identity("VAR_POP(a)")
        self.validate_identity("SELECT * FROM foo ASOF LEFT JOIN bar ON a = b")
        self.validate_identity("SELECT {'a': 1} AS x")
        self.validate_identity("SELECT {'a': {'b': {'c': 1}}, 'd': {'e': 2}} AS x")
        self.validate_identity("SELECT {'x': 1, 'y': 2, 'z': 3}")
        self.validate_identity("SELECT {'key1': 'string', 'key2': 1, 'key3': 12.345}")
        self.validate_identity("SELECT ROW(x, x + 1, y) FROM (SELECT 1 AS x, 'a' AS y)")
        self.validate_identity("SELECT (x, x + 1, y) FROM (SELECT 1 AS x, 'a' AS y)")
        self.validate_identity("SELECT a.x FROM (SELECT {'x': 1, 'y': 2, 'z': 3} AS a)")
        self.validate_identity("FROM  x SELECT x UNION SELECT 1", "SELECT x FROM x UNION SELECT 1")
        self.validate_identity("FROM (FROM tbl)", "SELECT * FROM (SELECT * FROM tbl)")
        self.validate_identity("FROM tbl", "SELECT * FROM tbl")
        self.validate_identity(
            "FROM (FROM tbl_1) AS t1 POSITIONAL JOIN (FROM tbl_2) AS t2 SELECT t1.x AS x1, t2.x AS x2",
            "SELECT t1.x AS x1, t2.x AS x2 FROM (SELECT * FROM tbl_1) AS t1 POSITIONAL JOIN (SELECT * FROM tbl_2) AS t2",
        )
        self.validate_identity(
            "FROM (FROM a) AS t1 JOIN (FROM b) AS t2 ON t1.x = t2.x JOIN (FROM c) AS t3 ON t2.y = t3.y SELECT t1.x, t2.x, t3.y",
            "SELECT t1.x, t2.x, t3.y FROM (SELECT * FROM a) AS t1 JOIN (SELECT * FROM b) AS t2 ON t1.x = t2.x JOIN (SELECT * FROM c) AS t3 ON t2.y = t3.y",
        )
        self.validate_identity(
            "SELECT * FROM t1 WHERE NOT EXISTS(FROM t2 WHERE t2.id = t1.id)",
            "SELECT * FROM t1 WHERE NOT EXISTS(SELECT * FROM t2 WHERE t2.id = t1.id)",
        )
        self.validate_identity("x -> '$.family'")
        self.validate_identity("SELECT a -> 'it''s' FROM t", """SELECT a -> '$."it''s"' FROM t""")
        self.validate_identity("SELECT a ->> 'it''s' FROM t", """SELECT a ->> '$."it''s"' FROM t""")
        self.validate_identity("CREATE TABLE color (name ENUM('RED', 'GREEN', 'BLUE'))")
        self.validate_identity("SELECT * FROM foo WHERE bar > $baz AND bla = $bob")
        self.validate_identity("SUMMARIZE tbl").assert_is(exp.Summarize)
        self.validate_identity("SUMMARIZE SELECT * FROM tbl").assert_is(exp.Summarize)
        self.validate_identity("CREATE TABLE tbl_summary AS SELECT * FROM (SUMMARIZE tbl)")
        self.validate_identity("SELECT STAR(tbl, exclude := [foo])")
        self.validate_identity("UNION_VALUE(k1 := 1)").find(exp.PropertyEQ).this.assert_is(
            exp.Identifier
        )
        self.validate_identity(
            "MERGE INTO people USING (SELECT 1 AS id, 98000.0 AS salary) AS salary_updates USING (id) WHEN MATCHED THEN UPDATE SET salary = salary_updates.salary"
        )
        self.validate_identity(
            "MERGE INTO people USING (SELECT 1 AS id, 98000.0 AS salary) AS salary_updates USING (id) WHEN MATCHED THEN UPDATE"
        )
        self.validate_identity(
            "SELECT species, island, COUNT(*) FROM t GROUP BY GROUPING SETS (species), GROUPING SETS (island)"
        )
        self.validate_identity(
            "SELECT species, island, COUNT(*) FROM t GROUP BY CUBE (species), CUBE (island)"
        )
        self.validate_identity(
            "SELECT species, island, COUNT(*) FROM t GROUP BY ROLLUP (species), ROLLUP (island)"
        )
        self.validate_identity(
            "SUMMARIZE TABLE 'https://blobs.duckdb.org/data/Star_Trek-Season_1.csv'"
        ).assert_is(exp.Summarize)
        self.validate_identity(
            """COPY (SELECT * FROM "input.parquet" USING SAMPLE RESERVOIR (5000 ROWS)) TO 'output.parquet' WITH (FORMAT PARQUET, KV_METADATA {'origin': 'Dagster', 'dagster_run_id': '98c85a11-d05c-4935-bfa2-198214c2204'})"""
        )

        for join_type in ("LEFT", "LEFT OUTER", "INNER"):
            with self.subTest(f"Testing transpilation of join {join_type} with UNNEST"):
                self.validate_all(
                    f"SELECT * FROM x {join_type} JOIN UNNEST(y) ON TRUE",
                    read={
                        "bigquery": f"SELECT * FROM x {join_type} JOIN UNNEST(y)",
                    },
                    write={
                        "bigquery": f"SELECT * FROM x {join_type} JOIN UNNEST(y) ON TRUE",
                        "duckdb": f"SELECT * FROM x {join_type} JOIN UNNEST(y) ON TRUE",
                    },
                )

        self.validate_identity(
            """SELECT '{ "family": "anatidae", "species": [ "duck", "goose", "swan", null ] }' ->> ['$.family', '$.species']""",
        )
        self.validate_identity(
            "SELECT $🦆$foo$🦆$",
            "SELECT 'foo'",
        )
        self.validate_identity(
            "SELECT * FROM t PIVOT(FIRST(t) AS t, FOR quarter IN ('Q1', 'Q2'))",
            "SELECT * FROM t PIVOT(FIRST(t) AS t FOR quarter IN ('Q1', 'Q2'))",
        )
        self.validate_identity(
            """SELECT JSON_EXTRACT_STRING('{ "family": "anatidae", "species": [ "duck", "goose", "swan", null ] }', ['$.family', '$.species'])""",
            """SELECT '{ "family": "anatidae", "species": [ "duck", "goose", "swan", null ] }' ->> ['$.family', '$.species']""",
        )
        self.validate_all(
            "SELECT JSON_ARRAY('a', 'b', 'c')",
            write={
                "duckdb": "SELECT JSON_ARRAY('a', 'b', 'c')",
                "snowflake": "SELECT TO_VARIANT(ARRAY_CONSTRUCT('a', 'b', 'c'))",
            },
        )
        # DuckDB's JSON_ARRAY / JSON_OBJECT keep NULLs and take no SQL/JSON clauses
        self.validate_all(
            "SELECT JSON_ARRAY(1, NULL, 2)",
            read={"oracle": "SELECT JSON_ARRAY(1, NULL, 2 NULL ON NULL)"},
        )
        self.validate_all(
            "SELECT JSON_OBJECT('a', 1, 'b', NULL)",
            read={
                "oracle": "SELECT JSON_OBJECT('a' VALUE 1, 'b' VALUE NULL NULL ON NULL)",
                "postgres": "SELECT JSON_OBJECT('a': 1, 'b': NULL NULL ON NULL)",
            },
        )
        self.validate_all(
            "SELECT JSON_OBJECT('a', 1, 'a', 2)",
            read={"postgres": "SELECT JSON_OBJECT('a': 1, 'a': 2 WITHOUT UNIQUE KEYS)"},
        )
        self.assertEqual(
            parse_one(
                "SELECT JSON_OBJECT('a': 1, 'b': NULL NULL ON NULL WITHOUT UNIQUE KEYS)",
                read="postgres",
            ).sql("duckdb", unsupported_level=ErrorLevel.RAISE),
            "SELECT JSON_OBJECT('a', 1, 'b', NULL)",
        )
        for sql, read, unsupported in (
            ("SELECT JSON_ARRAY(1, NULL ABSENT ON NULL)", "oracle", "ABSENT ON NULL"),
            ("SELECT JSON_OBJECT('a': NULL ABSENT ON NULL)", "postgres", "ABSENT ON NULL"),
            ("SELECT JSON_ARRAY(1 RETURNING CLOB STRICT)", "oracle", "'return_type'"),
            ("SELECT JSON_OBJECT('a' VALUE 1 WITH UNIQUE KEYS)", "oracle", "'unique_keys'"),
        ):
            with self.subTest(sql=sql):
                with self.assertRaisesRegex(UnsupportedError, unsupported):
                    parse_one(sql, read=read).sql("duckdb", unsupported_level=ErrorLevel.RAISE)
        self.validate_all(
            "SELECT JSON_ARRAY(NULL, 'a', 1)",
            write={
                "duckdb": "SELECT JSON_ARRAY(NULL, 'a', 1)",
                "snowflake": "SELECT TO_VARIANT(ARRAY_CONSTRUCT(NULL, 'a', 1))",
            },
        )
        self.validate_all(
            "SELECT JSON_ARRAY(NULL)",
            write={
                "duckdb": "SELECT JSON_ARRAY(NULL)",
                "snowflake": "SELECT TO_VARIANT(ARRAY_CONSTRUCT(NULL))",
            },
        )
        self.validate_all(
            "SELECT JSON_ARRAY()",
            write={
                "duckdb": "SELECT JSON_ARRAY()",
                "snowflake": "SELECT TO_VARIANT(ARRAY_CONSTRUCT())",
            },
        )
        self.validate_all(
            "SELECT JSON_ARRAY('a', 'b', 'c', 'd', 'e')",
            write={
                "duckdb": "SELECT JSON_ARRAY('a', 'b', 'c', 'd', 'e')",
                "snowflake": "SELECT TO_VARIANT(ARRAY_CONSTRUCT('a', 'b', 'c', 'd', 'e'))",
            },
        )
        self.validate_identity(
            "SELECT col FROM t WHERE JSON_EXTRACT_STRING(col, '$.id') NOT IN ('b')",
            "SELECT col FROM t WHERE NOT (col ->> '$.id') IN ('b')",
        )
        self.validate_identity(
            "SELECT a, LOGICAL_OR(b) FROM foo GROUP BY a",
            "SELECT a, BOOL_OR(CAST(b AS BOOLEAN)) FROM foo GROUP BY a",
        )
        self.validate_identity(
            "SELECT JSON_EXTRACT_STRING(c, '$.k1') = 'v1'",
            "SELECT (c ->> '$.k1') = 'v1'",
        )
        self.validate_identity(
            "SELECT JSON_EXTRACT(c, '$.k1') = 'v1'",
            "SELECT (c -> '$.k1') = 'v1'",
        )
        self.validate_identity(
            "SELECT JSON_EXTRACT(c, '$[*].id')[0:2]",
            "SELECT (c -> '$[*].id')[0:2]",
        )
        self.validate_identity(
            "SELECT JSON_EXTRACT_STRING(c, '$[*].id')[0:2]",
            "SELECT (c ->> '$[*].id')[0:2]",
        )
        self.validate_identity(
            """SELECT '{"foo": [1, 2, 3]}' -> 'foo' -> 0""",
            """SELECT '{"foo": [1, 2, 3]}' -> '$.foo' -> '$[0]'""",
        )
        self.validate_all(
            "SELECT a -> ('x' || 'y')",
            read={"duckdb": "SELECT JSON_EXTRACT(a, 'x' || 'y')"},
        )
        self.validate_all(
            "SELECT a ->> ('$.' || f)",
            read={
                "databricks": "SELECT GET_JSON_OBJECT(a, CONCAT('$.', f))",
                "duckdb": "SELECT JSON_EXTRACT_STRING(a, '$.' || f)",
            },
        )
        self.validate_identity(
            "SELECT ($$hello)'world$$)",
            "SELECT ('hello)''world')",
        )
        self.validate_identity(
            "SELECT $$foo$$",
            "SELECT 'foo'",
        )
        self.validate_identity(
            "SELECT $tag$foo$tag$",
            "SELECT 'foo'",
        )
        self.validate_identity(
            "JSON_EXTRACT(x, '$.family')",
            "x -> '$.family'",
        )
        self.validate_identity(
            "JSON_EXTRACT_PATH(x, '$.family')",
            "x -> '$.family'",
        )
        self.validate_identity(
            "JSON_EXTRACT_STRING(x, '$.family')",
            "x ->> '$.family'",
        )
        self.validate_identity(
            "JSON_EXTRACT_PATH_TEXT(x, '$.family')",
            "x ->> '$.family'",
        )
        self.validate_all(
            "SELECT NOT (data -> '$.value')",
            read={
                "snowflake": "SELECT NOT data:value",
            },
        )
        self.validate_all(
            "SELECT NOT (data -> '$.value.nested')",
            read={
                "snowflake": "SELECT NOT data:value:nested",
            },
        )
        self.validate_all(
            "SELECT (data -> '$.value') = 1",
            read={
                "snowflake": "SELECT data:value = 1",
            },
        )
        self.validate_identity(
            "SELECT {'yes': 'duck', 'maybe': 'goose', 'huh': NULL, 'no': 'heron'}"
        )
        self.validate_identity(
            "SELECT a['x space'] FROM (SELECT {'x space': 1, 'y': 2, 'z': 3} AS a)"
        )
        self.validate_identity(
            "PIVOT Cities ON Year IN (2000, 2010) USING SUM(Population) GROUP BY Country"
        )
        self.validate_identity(
            "PIVOT Cities ON Year USING SUM(Population) AS total, MAX(Population) AS max GROUP BY Country"
        )
        self.validate_identity(
            "WITH pivot_alias AS (PIVOT Cities ON Year USING SUM(Population) GROUP BY Country) SELECT * FROM pivot_alias"
        )
        self.validate_identity(
            "SELECT * FROM (PIVOT Cities ON Year USING SUM(Population) GROUP BY Country) AS pivot_alias"
        )
        self.validate_identity(
            "SELECT * FROM cities PIVOT(SUM(population) FOR year IN (2000, 2010, 2020) GROUP BY country)"
        )
        self.validate_identity(
            # QUALIFY comes after WINDOW
            "SELECT schema_name, function_name, ROW_NUMBER() OVER my_window AS function_rank FROM DUCKDB_FUNCTIONS() WINDOW my_window AS (PARTITION BY schema_name ORDER BY function_name) QUALIFY ROW_NUMBER() OVER my_window < 3"
        )
        self.validate_identity("DATE_SUB('YEAR', col, '2020-01-01')").assert_is(exp.Anonymous)
        self.validate_identity("DATESUB('YEAR', col, '2020-01-01')").assert_is(exp.Anonymous)
        self.validate_identity("SELECT SHA256('abc')")

        self.validate_all("0b1010", write={"": "0 AS b1010"})
        self.validate_all("0x1010", write={"": "0 AS x1010"})
        self.validate_identity("x ~ y", "REGEXP_MATCHES(x, y)")
        self.validate_identity("x !~ y", "NOT REGEXP_MATCHES(x, y)")
        self.validate_all(
            "SELECT x ~ y, x !~ y",
            write={"postgres": "SELECT x ~ y, NOT x ~ y"},
        )
        # Before DuckDB 2.0, ~ and !~ matched the whole string
        self.validate_all(
            "SELECT REGEXP_FULL_MATCH(x, y), NOT REGEXP_FULL_MATCH(x, y)",
            read={
                "duckdb, version=1.0": "SELECT x ~ y, x !~ y",
                "duckdb, version=1.5": "SELECT x ~ y, x !~ y",
            },
        )
        self.validate_identity("REGEXP_FULL_MATCH(x, y, 'i')")

        self.validate_all("SELECT * FROM 'x.y'", write={"duckdb": 'SELECT * FROM "x.y"'})
        self.validate_all(
            "SELECT LIST(DISTINCT sample_col) FILTER(WHERE NOT sample_col IS NULL) FROM sample_table",
            read={"spark": "SELECT COLLECT_SET(sample_col) FROM sample_table"},
        )
        self.validate_all(
            "SELECT LIST(col) FROM t",
            write={
                "duckdb": "SELECT ARRAY_AGG(col) FROM t",
                "snowflake": "SELECT ARRAY_AGG(col) FROM t",
            },
        )
        self.validate_all(
            "SELECT LIST_DISTINCT(col)",
            write={
                "duckdb": "SELECT LIST_DISTINCT(col)",
                "snowflake": "SELECT ARRAY_DISTINCT(ARRAY_COMPACT(col))",
            },
        )
        self.validate_all(
            "SELECT LIST_TRANSFORM(STR_SPLIT_REGEX('abc , dfg ', ','), LAMBDA x : TRIM(x))",
            write={
                "duckdb": "SELECT LIST_TRANSFORM(STR_SPLIT_REGEX('abc , dfg ', ','), LAMBDA x : TRIM(x))",
                "spark": "SELECT TRANSFORM(SPLIT('abc , dfg ', ','), x -> TRIM(x))",
            },
        )
        self.validate_all(
            "SELECT LIST_FILTER([4, 5, 6], LAMBDA x : x > 4)",
            write={
                "duckdb": "SELECT LIST_FILTER([4, 5, 6], LAMBDA x : x > 4)",
                "spark": "SELECT FILTER(ARRAY(4, 5, 6), x -> x > 4)",
            },
        )
        self.validate_all(
            "ARRAY_COMPACT([1, NULL, 2, NULL, 3])",
            write={
                "duckdb": "LIST_FILTER([1, NULL, 2, NULL, 3], LAMBDA _u : NOT _u IS NULL)",
                "snowflake": "ARRAY_COMPACT([1, NULL, 2, NULL, 3])",
            },
        )
        self.validate_all(
            "ARRAY_COMPACT(NULL)",
            write={
                "duckdb": "LIST_FILTER(NULL, LAMBDA _u : NOT _u IS NULL)",
                "snowflake": "ARRAY_COMPACT(NULL)",
            },
        )
        self.validate_all(
            "ARRAY_COMPACT([])",
            write={
                "duckdb": "LIST_FILTER([], LAMBDA _u : NOT _u IS NULL)",
                "snowflake": "ARRAY_COMPACT([])",
            },
        )
        self.validate_all(
            "ARRAY_COMPACT(['a', NULL, 'b', NULL, 'c'])",
            write={
                "duckdb": "LIST_FILTER(['a', NULL, 'b', NULL, 'c'], LAMBDA _u : NOT _u IS NULL)",
                "snowflake": "ARRAY_COMPACT(['a', NULL, 'b', NULL, 'c'])",
            },
        )
        self.validate_all(
            "ARRAY_COMPACT([[1, 2], NULL, [3, 4]])",
            write={
                "duckdb": "LIST_FILTER([[1, 2], NULL, [3, 4]], LAMBDA _u : NOT _u IS NULL)",
                "snowflake": "ARRAY_COMPACT([[1, 2], NULL, [3, 4]])",
            },
        )
        self.validate_all(
            "ARRAY_CONSTRUCT_COMPACT(1, 2, 3, 4, 5)",
            write={
                "duckdb": "LIST_FILTER([1, 2, 3, 4, 5], LAMBDA _u : NOT _u IS NULL)",
                "snowflake": "ARRAY_CONSTRUCT_COMPACT(1, 2, 3, 4, 5)",
            },
        )
        self.validate_all(
            "ARRAY_CONSTRUCT_COMPACT()",
            write={
                "duckdb": "LIST_FILTER([], LAMBDA _u : NOT _u IS NULL)",
                "snowflake": "ARRAY_CONSTRUCT_COMPACT()",
            },
        )
        self.validate_all(
            "ARRAY_CONSTRUCT_COMPACT('a', NULL, 'b', NULL, 'c')",
            write={
                "duckdb": "LIST_FILTER(['a', NULL, 'b', NULL, 'c'], LAMBDA _u : NOT _u IS NULL)",
                "snowflake": "ARRAY_CONSTRUCT_COMPACT('a', NULL, 'b', NULL, 'c')",
            },
        )
        self.validate_all(
            "SELECT ANY_VALUE(sample_column) FROM sample_table",
            write={
                "duckdb": "SELECT ANY_VALUE(sample_column) FROM sample_table",
                "spark": "SELECT ANY_VALUE(sample_column) IGNORE NULLS FROM sample_table",
            },
        )
        self.validate_all(
            "COUNT_IF(x)",
            write={
                "duckdb": "COUNT_IF(x)",
                "duckdb, version=1.0": "SUM(CASE WHEN x THEN 1 ELSE 0 END)",
                "duckdb, version=1.2": "COUNT_IF(x)",
            },
        )
        self.validate_all(
            "SELECT STRFTIME(CAST('2020-01-01' AS TIMESTAMP), CONCAT('%Y', '%m'))",
            write={
                "duckdb": "SELECT STRFTIME(CAST('2020-01-01' AS TIMESTAMP), CONCAT('%Y', '%m'))",
                "spark": "SELECT DATE_FORMAT(CAST('2020-01-01' AS TIMESTAMP_NTZ), CONCAT('yyyy', 'MM'))",
                "tsql": "SELECT FORMAT(CAST('2020-01-01' AS DATETIME2), CONCAT('yyyy', 'MM'))",
            },
        )
        self.validate_all(
            """SELECT CAST('{"x": 1}' AS JSON)""",
            read={
                "duckdb": """SELECT '{"x": 1}'::JSON""",
                "postgres": """SELECT '{"x": 1}'::JSONB""",
            },
            write={
                "duckdb": """SELECT CAST('{"x": 1}' AS JSON)""",
                "snowflake": """SELECT CAST('{"x": 1}' AS VARIANT)""",
            },
        )
        self.validate_all(
            "SELECT * FROM produce PIVOT(SUM(sales) FOR quarter IN ('Q1', 'Q2'))",
            read={
                "duckdb": "SELECT * FROM produce PIVOT(SUM(sales) FOR quarter IN ('Q1', 'Q2'))",
            },
        )
        self.validate_all(
            "SELECT * FROM produce PIVOT(SUM(sales) FOR quarter IN ('Q1' AS \"'Q1'\", 'Q2' AS \"'Q2'\"))",
            read={
                "snowflake": "SELECT * FROM produce PIVOT(SUM(produce.sales) FOR produce.quarter IN ('Q1', 'Q2'))",
            },
        )
        self.validate_all(
            "SELECT UNNEST([1, 2, 3])",
            write={
                "duckdb": "SELECT UNNEST([1, 2, 3])",
                "snowflake": "SELECT IFF(_u.pos = _u_2.pos_2, _u_2.col, NULL) AS col FROM TABLE(FLATTEN(INPUT => ARRAY_GENERATE_RANGE(0, (GREATEST(ARRAY_SIZE([1, 2, 3])) - 1) + 1))) AS _u(seq, key, path, index, pos, this) CROSS JOIN TABLE(FLATTEN(INPUT => [1, 2, 3])) AS _u_2(seq, key, path, pos_2, col, this) WHERE _u.pos = _u_2.pos_2 OR (_u.pos > (ARRAY_SIZE([1, 2, 3]) - 1) AND _u_2.pos_2 = (ARRAY_SIZE([1, 2, 3]) - 1))",
            },
        )

        self.validate_all(
            "SELECT CAST('12.3456' AS DECIMAL(38, 0))",
            read={
                "snowflake": "SELECT TO_NUMBER('12.3456')",
            },
            write={
                "duckdb": "SELECT CAST('12.3456' AS DECIMAL(38, 0))",
            },
        )
        self.validate_all(
            "SELECT CAST('12.3456' AS DECIMAL(10, 0))",
            read={
                "snowflake": "SELECT TO_NUMBER('12.3456', 10)",
            },
            write={
                "duckdb": "SELECT CAST('12.3456' AS DECIMAL(10, 0))",
            },
        )
        self.validate_all(
            "SELECT CAST('12.3456' AS DECIMAL(10, 2))",
            read={
                "snowflake": "SELECT TO_NUMBER('12.3456', 10, 2)",
            },
            write={
                "duckdb": "SELECT CAST('12.3456' AS DECIMAL(10, 2))",
            },
        )
        self.validate_all(
            "SELECT TRY_CAST('12.3456' AS DECIMAL(38, 0))",
            read={
                "snowflake": "SELECT TRY_TO_NUMBER('12.3456')",
            },
        )
        self.validate_all(
            "SELECT TRY_CAST('12.3456' AS DECIMAL(10, 2))",
            read={
                "snowflake": "SELECT TRY_TO_DECIMAL('12.3456', 10, 2)",
            },
        )

        self.validate_all(
            "VAR_POP(x)",
            read={
                "": "VARIANCE_POP(x)",
            },
            write={
                "": "VARIANCE_POP(x)",
                "duckdb": "VAR_POP(x)",
                "mysql": "VAR_POP(x)",
                "starrocks": "VAR_POP(x)",
                "doris": "VAR_POP(x)",
                "singlestore": "VAR_POP(x)",
            },
        )
        self.validate_all(
            "DATE_DIFF('DAY', CAST(b AS DATE), CAST(a AS DATE))",
            read={
                "duckdb": "DATE_DIFF('day', CAST(b AS DATE), CAST(a AS DATE))",
                "hive": "DATEDIFF(a, b)",
                "spark": "DATEDIFF(a, b)",
                "spark2": "DATEDIFF(a, b)",
            },
        )
        self.validate_all(
            "XOR(a, b)",
            read={
                "": "a ^ b",
                "bigquery": "a ^ b",
                "presto": "BITWISE_XOR(a, b)",
                "postgres": "a # b",
            },
            write={
                "": "a ^ b",
                "bigquery": "a ^ b",
                "duckdb": "XOR(a, b)",
                "presto": "BITWISE_XOR(a, b)",
                "postgres": "a # b",
            },
        )
        self.validate_all(
            "PIVOT_WIDER Cities ON Year USING SUM(Population)",
            write={"duckdb": "PIVOT Cities ON Year USING SUM(Population)"},
        )
        self.validate_all(
            "WITH t AS (SELECT 1) FROM t", write={"duckdb": "WITH t AS (SELECT 1) SELECT * FROM t"}
        )
        self.validate_all(
            "WITH t AS (SELECT 1) SELECT * FROM (FROM t)",
            write={"duckdb": "WITH t AS (SELECT 1) SELECT * FROM (SELECT * FROM t)"},
        )
        self.validate_all(
            """SELECT DATEDIFF('day', t1."A", t1."B") FROM "table" AS t1""",
            write={
                "duckdb": """SELECT DATE_DIFF('DAY', t1."A", t1."B") FROM "table" AS t1""",
                "trino": """SELECT DATE_DIFF('DAY', DATE_TRUNC('DAY', t1."A"), DATE_TRUNC('DAY', t1."B")) FROM "table" AS t1""",
            },
        )
        self.validate_all(
            "SELECT DATE_DIFF('day', DATE '2020-01-01', DATE '2020-01-05')",
            write={
                "duckdb": "SELECT DATE_DIFF('DAY', CAST('2020-01-01' AS DATE), CAST('2020-01-05' AS DATE))",
                "trino": "SELECT DATE_DIFF('DAY', DATE_TRUNC('DAY', CAST('2020-01-01' AS DATE)), DATE_TRUNC('DAY', CAST('2020-01-05' AS DATE)))",
            },
        )
        # DATE_DIFF counts unit boundaries (one month from 2026-01-31 to 2026-03-01 is 2), except WEEK
        self.validate_all(
            "SELECT DATE_DIFF('MONTH', CAST('2026-01-31' AS DATE), CAST('2026-03-01' AS DATE))",
            write={
                "duckdb": "SELECT DATE_DIFF('MONTH', CAST('2026-01-31' AS DATE), CAST('2026-03-01' AS DATE))",
                "postgres": "SELECT CAST(EXTRACT(year FROM AGE(DATE_TRUNC('MONTH', CAST(CAST('2026-03-01' AS DATE) AS TIMESTAMP)), DATE_TRUNC('MONTH', CAST(CAST('2026-01-31' AS DATE) AS TIMESTAMP)))) * 12 + EXTRACT(month FROM AGE(DATE_TRUNC('MONTH', CAST(CAST('2026-03-01' AS DATE) AS TIMESTAMP)), DATE_TRUNC('MONTH', CAST(CAST('2026-01-31' AS DATE) AS TIMESTAMP)))) AS BIGINT)",
            },
        )
        self.assertIsNone(
            parse_one("SELECT DATE_DIFF('WEEK', a, b)", read="duckdb")
            .find(exp.DateDiff)
            .args.get("date_part_boundary")
        )
        self.validate_all(
            "WITH 'x' AS (SELECT 1) SELECT * FROM x",
            write={"duckdb": 'WITH "x" AS (SELECT 1) SELECT * FROM x'},
        )
        self.validate_all(
            "CREATE TABLE IF NOT EXISTS t (cola INT, colb STRING) USING ICEBERG PARTITIONED BY (colb)",
            write={
                "duckdb": "CREATE TABLE IF NOT EXISTS t (cola INT, colb TEXT)",
            },
        )
        self.validate_all(
            "CREATE TABLE IF NOT EXISTS t (cola INT COMMENT 'cola', colb STRING) USING ICEBERG PARTITIONED BY (colb)",
            write={
                "duckdb": "CREATE TABLE IF NOT EXISTS t (cola INT, colb TEXT)",
            },
        )
        self.validate_all(
            "[0, 1, 2]",
            read={
                "spark": "ARRAY(0, 1, 2)",
            },
            write={
                "bigquery": "[0, 1, 2]",
                "duckdb": "[0, 1, 2]",
                "presto": "ARRAY[0, 1, 2]",
                "spark": "ARRAY(0, 1, 2)",
            },
        )
        self.validate_all(
            "SELECT ARRAY_LENGTH([0], 1) AS x",
            write={"duckdb": "SELECT ARRAY_LENGTH([0], 1) AS x"},
        )
        self.validate_identity("REGEXP_REPLACE(this, pattern, replacement)")
        self.validate_identity("REGEXP_REPLACE(this, pattern, replacement, 'g')")
        self.validate_identity("REGEXP_REPLACE(this, pattern, replacement, 'gi')")
        self.validate_identity("REGEXP_REPLACE(this, pattern, replacement, 'ims')")
        self.validate_identity("SELECT SPLIT_PART('11.22.33', '.', 1)")
        self.validate_identity(
            "SELECT NTH_VALUE(is_deleted, 2) OVER (PARTITION BY id) AS nth_is_deleted FROM my_table"
        )
        self.validate_identity(
            "SELECT NTH_VALUE(is_deleted, 2 IGNORE NULLS) OVER (PARTITION BY id) AS nth_is_deleted FROM my_table"
        )

        self.validate_all(
            "REGEXP_MATCHES(x, y)",
            write={
                "duckdb": "REGEXP_MATCHES(x, y)",
                "presto": "REGEXP_LIKE(x, y)",
                "hive": "x RLIKE y",
                "spark": "x RLIKE y",
            },
        )
        self.validate_all(
            "STR_SPLIT(x, 'a')",
            write={
                "duckdb": "STR_SPLIT(x, 'a')",
                "presto": "SPLIT(x, 'a')",
                "hive": "SPLIT(x, CONCAT('\\\\Q', 'a', '\\\\E'))",
                "spark": "SPLIT(x, CONCAT('\\\\Q', 'a', '\\\\E'))",
            },
        )
        self.validate_all(
            "STRING_TO_ARRAY(x, 'a')",
            write={
                "duckdb": "STR_SPLIT(x, 'a')",
                "presto": "SPLIT(x, 'a')",
                "hive": "SPLIT(x, CONCAT('\\\\Q', 'a', '\\\\E'))",
                "spark": "SPLIT(x, CONCAT('\\\\Q', 'a', '\\\\E'))",
            },
        )
        self.validate_all(
            "STR_SPLIT_REGEX(x, 'a')",
            write={
                "duckdb": "STR_SPLIT_REGEX(x, 'a')",
                "presto": "REGEXP_SPLIT(x, 'a')",
                "hive": "SPLIT(x, 'a')",
                "spark": "SPLIT(x, 'a')",
            },
        )
        self.validate_all(
            "STRUCT_EXTRACT(x, 'abc')",
            write={
                "duckdb": "STRUCT_EXTRACT(x, 'abc')",
                "presto": "x.abc",
                "hive": "x.abc",
                "postgres": "x.abc",
                "redshift": "x.abc",
                "spark": "x.abc",
            },
        )
        self.validate_all(
            "STRUCT_EXTRACT(STRUCT_EXTRACT(x, 'y'), 'abc')",
            write={
                "duckdb": "STRUCT_EXTRACT(STRUCT_EXTRACT(x, 'y'), 'abc')",
                "presto": "x.y.abc",
                "hive": "x.y.abc",
                "spark": "x.y.abc",
            },
        )
        self.validate_all(
            "QUANTILE(x, 0.5)",
            write={
                "duckdb": "QUANTILE(x, 0.5)",
                "presto": "APPROX_PERCENTILE(x, 0.5)",
                "hive": "PERCENTILE(x, 0.5)",
                "spark": "PERCENTILE(x, 0.5)",
            },
        )
        self.validate_all(
            "UNNEST(x)",
            read={
                "spark": "EXPLODE(x)",
            },
            write={
                "duckdb": "UNNEST(x)",
                "spark": "EXPLODE(x)",
            },
        )
        self.validate_all(
            "1d",
            write={
                "duckdb": "1 AS d",
                "spark": "1 AS d",
            },
        )
        self.validate_all(
            "POWER(TRY_CAST(2 AS SMALLINT), 3)",
            read={
                "hive": "POW(2S, 3)",
                "spark": "POW(2S, 3)",
            },
        )
        self.validate_all(
            "LIST_SUM([1, 2])",
            read={
                "spark": "ARRAY_SUM(ARRAY(1, 2))",
            },
        )
        self.validate_identity("SELECT LIST_MAX(values) FROM table1")
        self.validate_identity("SELECT LIST_MIN(values) FROM table1")
        self.validate_all(
            "STRUCT_PACK(x := 1, y := '2')",
            write={
                "bigquery": "STRUCT(1 AS x, '2' AS y)",
                "duckdb": "{'x': 1, 'y': '2'}",
                "spark": "STRUCT(1 AS x, '2' AS y)",
            },
        )
        self.validate_all(
            "STRUCT_PACK(key1 := 'value1', key2 := 42)",
            write={
                "bigquery": "STRUCT('value1' AS key1, 42 AS key2)",
                "duckdb": "{'key1': 'value1', 'key2': 42}",
                "spark": "STRUCT('value1' AS key1, 42 AS key2)",
            },
        )
        self.validate_identity("SELECT LIST_SORT(x, 'ASC')", "SELECT LIST_SORT(x)")
        self.validate_identity("SELECT LIST_SORT(x, 'DESC')", "SELECT ARRAY_REVERSE_SORT(x)")
        self.validate_identity("SELECT LIST_SORT(x, 'ASC', 'NULLS FIRST')")
        self.validate_identity("SELECT LIST_SORT(x, 'ASC', 'NULLS LAST')", "SELECT LIST_SORT(x)")
        self.validate_identity("SELECT LIST_SORT(x, 'DESC', 'NULLS FIRST')")
        self.validate_identity(
            "SELECT LIST_SORT(x, 'DESC', 'NULLS LAST')", "SELECT ARRAY_REVERSE_SORT(x)"
        )
        self.validate_identity(
            "SELECT LIST_SORT(x, 'desc', 'nulls first')",
            "SELECT LIST_SORT(x, 'DESC', 'NULLS FIRST')",
        )
        self.validate_identity(
            "SELECT ARRAY_REVERSE_SORT(x, 'NULLS FIRST')",
            "SELECT LIST_SORT(x, 'DESC', 'NULLS FIRST')",
        )
        self.validate_identity("SELECT LIST_REVERSE_SORT(x)", "SELECT ARRAY_REVERSE_SORT(x)")
        self.validate_identity("SELECT LIST_SORT(x, 'DE' || 'SC')")
        self.validate_identity("SELECT LIST_SORT(x, 'foo')")
        self.validate_identity('SELECT LIST_SORT(x, "asc")')
        self.validate_identity("SELECT ARRAY_SORT(x, 'ASC', 'bad')")
        self.validate_all(
            "LIST_SORT(x, 'DE' || 'SC')", write={"snowflake": "LIST_SORT(x, 'DE' || 'SC')"}
        )
        self.validate_identity("SELECT LIST_SORT(x, 'DESC', 'NULLS' || ' FIRST')")
        self.validate_identity("SELECT LIST_SORT(x, 'DE' || 'SC', 'NULLS' || ' FIRST')")
        self.validate_all(
            "SELECT fname, lname, age FROM person ORDER BY age DESC NULLS FIRST, fname ASC NULLS LAST, lname",
            write={
                "": "SELECT fname, lname, age FROM person ORDER BY age DESC NULLS FIRST, fname ASC NULLS LAST, lname NULLS LAST",
                "duckdb": "SELECT fname, lname, age FROM person ORDER BY age DESC NULLS FIRST, fname ASC, lname",
            },
        )
        self.validate_all(
            "MONTH('2021-03-01')",
            write={
                "duckdb": "MONTH('2021-03-01')",
                "presto": "MONTH('2021-03-01')",
                "hive": "MONTH('2021-03-01')",
                "spark": "MONTH('2021-03-01')",
            },
        )
        self.validate_all(
            "LIST_CONCAT([1, 2], [3, 4])",
            read={
                "bigquery": "ARRAY_CONCAT([1, 2], [3, 4])",
                "postgres": "ARRAY_CAT(ARRAY[1, 2], ARRAY[3, 4])",
                "snowflake": "ARRAY_CAT([1, 2], [3, 4])",
            },
            write={
                "bigquery": "ARRAY_CONCAT([1, 2], [3, 4])",
                "duckdb": "LIST_CONCAT([1, 2], [3, 4])",
                "hive": "CONCAT(ARRAY(1, 2), ARRAY(3, 4))",
                "postgres": "ARRAY_CAT(ARRAY[1, 2], ARRAY[3, 4])",
                "presto": "CONCAT(ARRAY[1, 2], ARRAY[3, 4])",
                "snowflake": "ARRAY_CAT([1, 2], [3, 4])",
                "spark": "CONCAT(ARRAY(1, 2), ARRAY(3, 4))",
            },
        )
        self.validate_all(
            "SELECT CAST(TRY_CAST(x AS DATE) AS DATE) + INTERVAL 1 DAY",
            read={
                "hive": "SELECT DATE_ADD(TO_DATE(x), 1)",
            },
        )
        self.validate_all(
            "SELECT CAST('2018-01-01 00:00:00' AS DATE) + INTERVAL 3 DAY",
            read={
                "hive": "SELECT DATE_ADD('2018-01-01 00:00:00', 3)",
            },
            write={
                "duckdb": "SELECT CAST('2018-01-01 00:00:00' AS DATE) + INTERVAL '3' DAY",
                "hive": "SELECT CAST('2018-01-01 00:00:00' AS DATE) + INTERVAL '3' DAY",
            },
        )
        self.validate_all(
            "SELECT CAST('2020-05-06' AS DATE) - INTERVAL '5' DAY",
            read={"bigquery": "SELECT DATE_SUB(CAST('2020-05-06' AS DATE), INTERVAL 5 DAY)"},
        )
        self.validate_all(
            "SELECT CAST('2020-05-06' AS DATE) + INTERVAL '5' DAY",
            read={"bigquery": "SELECT DATE_ADD(CAST('2020-05-06' AS DATE), INTERVAL 5 DAY)"},
        )
        self.validate_identity(
            "SELECT PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY y DESC) FROM t",
            "SELECT QUANTILE_CONT(y, 0.25 ORDER BY y DESC) FROM t",
        )
        self.validate_identity(
            "SELECT PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY y DESC) FROM t",
            "SELECT QUANTILE_DISC(y, 0.25 ORDER BY y DESC) FROM t",
        )
        for suffix in ("CONT", "DISC"):
            self.validate_all(
                f"SELECT QUANTILE_{suffix}(x, CAST(0.9 AS DOUBLE) ORDER BY x ASC) FROM t",
                read={
                    "postgres": f"SELECT PERCENTILE_{suffix}(CAST(0.9 AS FLOAT)) "
                    "WITHIN GROUP (ORDER BY x ASC) FROM t",
                },
                write={"mysql": UnsupportedError},
            )
        self.validate_all(
            "SELECT QUANTILE_CONT(x, q) FROM t",
            write={
                "duckdb": "SELECT QUANTILE_CONT(x, q) FROM t",
                "postgres": "SELECT PERCENTILE_CONT(q) WITHIN GROUP (ORDER BY x) FROM t",
                "snowflake": "SELECT PERCENTILE_CONT(q) WITHIN GROUP (ORDER BY x) FROM t",
            },
        )
        self.validate_all(
            "SELECT QUANTILE_DISC(x, q) FROM t",
            write={
                "duckdb": "SELECT QUANTILE_DISC(x, q) FROM t",
                "postgres": "SELECT PERCENTILE_DISC(q) WITHIN GROUP (ORDER BY x) FROM t",
                "snowflake": "SELECT PERCENTILE_DISC(q) WITHIN GROUP (ORDER BY x) FROM t",
            },
        )

        self.validate_all(
            "SELECT REGEXP_EXTRACT(a, 'pattern') FROM t",
            read={
                "duckdb": "SELECT REGEXP_EXTRACT(a, 'pattern') FROM t",
            },
            write={
                "duckdb": "SELECT REGEXP_EXTRACT(a, 'pattern') FROM t",
                "bigquery": "SELECT REGEXP_EXTRACT(a, 'pattern') FROM t",
                "snowflake": "SELECT REGEXP_SUBSTR(a, 'pattern') FROM t",
            },
        )
        self.validate_all(
            "SELECT REGEXP_EXTRACT(a, 'pattern', 2, 'i') FROM t",
            write={
                "duckdb": "SELECT REGEXP_EXTRACT(a, 'pattern', 2, 'i') FROM t",
                "snowflake": "SELECT REGEXP_SUBSTR(a, 'pattern', 1, 1, 'i', 2) FROM t",
            },
        )
        # group=0 is the default and gets normalized away when no following params
        self.validate_identity(
            "SELECT REGEXP_EXTRACT(a, 'pattern', 0)",
            "SELECT REGEXP_EXTRACT(a, 'pattern')",
        )
        # group is kept when there are following params (flags)
        self.validate_identity("SELECT REGEXP_EXTRACT(a, 'pattern', 0, 'i')")
        self.validate_identity("SELECT REGEXP_EXTRACT(a, 'pattern', 1, 'i')")

        # REGEXP_EXTRACT_ALL round-trip tests (same normalization rules as REGEXP_EXTRACT)
        self.validate_identity(
            "SELECT REGEXP_EXTRACT_ALL(s, 'pattern', 0)",
            "SELECT REGEXP_EXTRACT_ALL(s, 'pattern')",
        )
        self.validate_identity("SELECT REGEXP_EXTRACT_ALL(s, 'pattern', 1)")
        self.validate_identity("SELECT REGEXP_EXTRACT_ALL(s, 'pattern', 0, 'i')")
        self.validate_identity("SELECT REGEXP_EXTRACT_ALL(s, 'pattern', 1, 'im')")
        # Array slicing for occurrence
        self.validate_identity(
            "SELECT REGEXP_EXTRACT_ALL(s, 'pattern', 0)[2:]",
            "SELECT REGEXP_EXTRACT_ALL(s, 'pattern')[2:]",
        )

        self.validate_identity("SELECT ISNAN(x)")

        self.validate_all(
            "SELECT COUNT_IF(x)",
            write={
                "duckdb": "SELECT COUNT_IF(x)",
                "bigquery": "SELECT COUNTIF(x) FROM (SELECT 1)",
            },
        )

        self.validate_identity("SELECT * FROM RANGE(1, 5, 10)")
        self.validate_identity("SELECT * FROM GENERATE_SERIES(2, 13, 4)")

        self.validate_all(
            "WITH t AS (SELECT i, i * i * i * i * i AS i5 FROM RANGE(1, 5) t(i)) SELECT * FROM t",
            write={
                "duckdb": "WITH t AS (SELECT i, i * i * i * i * i AS i5 FROM RANGE(1, 5) AS t(i)) SELECT * FROM t",
                "sqlite": "WITH t AS (SELECT i, i * i * i * i * i AS i5 FROM (SELECT value AS i FROM GENERATE_SERIES(1, 5 - 1)) AS t) SELECT * FROM t",
            },
        )

        self.validate_identity(
            """SELECT i FROM RANGE(5) AS _(i) ORDER BY i ASC""",
            """SELECT i FROM RANGE(0, 5) AS _(i) ORDER BY i ASC""",
        )

        self.validate_identity(
            """SELECT i FROM GENERATE_SERIES(12) AS _(i) ORDER BY i ASC""",
            """SELECT i FROM GENERATE_SERIES(0, 12) AS _(i) ORDER BY i ASC""",
        )

        self.validate_identity(
            "COPY lineitem FROM 'lineitem.ndjson' WITH (FORMAT JSON, DELIMITER ',', AUTO_DETECT TRUE, COMPRESSION SNAPPY, CODEC ZSTD, FORCE_NOT_NULL (col1, col2))"
        )
        self.validate_identity(
            "COPY (SELECT 42 AS a, 'hello' AS b) TO 'query.json' WITH (FORMAT JSON, ARRAY TRUE)"
        )
        self.validate_identity("COPY lineitem (l_orderkey) TO 'orderkey.tbl' WITH (DELIMITER '|')")

        self.validate_all(
            "VARIANCE(a)",
            write={
                "duckdb": "VARIANCE(a)",
                "mysql": "VAR_SAMP(a)",
                "starrocks": "VAR_SAMP(a)",
                "doris": "VAR_SAMP(a)",
                "singlestore": "VAR_SAMP(a)",
                "clickhouse": "varSamp(a)",
            },
        )
        self.validate_all(
            "STDDEV(a)",
            write={
                "duckdb": "STDDEV(a)",
                "mysql": "STDDEV_SAMP(a)",
                "starrocks": "STDDEV_SAMP(a)",
                "doris": "STDDEV_SAMP(a)",
                "singlestore": "STDDEV_SAMP(a)",
                "clickhouse": "stddevSamp(a)",
            },
        )
        self.validate_all(
            "DATE_TRUNC('DAY', x)",
            write={
                "duckdb": "DATE_TRUNC('DAY', x)",
                "clickhouse": "dateTrunc('DAY', x)",
            },
        )
        self.validate_identity("EDITDIST3(col1, col2)", "LEVENSHTEIN(col1, col2)")
        self.validate_identity("JARO_WINKLER_SIMILARITY('hello', 'world')")

        self.validate_identity("SELECT LENGTH(foo)")
        self.validate_identity("SELECT ARRAY[1, 2, 3]", "SELECT [1, 2, 3]")

        self.validate_identity("SELECT * FROM (DESCRIBE t)")

        self.validate_identity("SELECT UNNEST([*COLUMNS('alias_.*')]) AS column_name")
        self.validate_identity(
            "SELECT COALESCE(*COLUMNS(*)) FROM (SELECT NULL, 2, 3) AS t(a, b, c)"
        )
        self.validate_identity(
            "SELECT id, STRUCT_PACK(*COLUMNS('m\\d')) AS measurements FROM many_measurements",
            """SELECT id, {'_0': *COLUMNS('m\\d')} AS measurements FROM many_measurements""",
        )
        self.validate_identity("SELECT COLUMNS(LAMBDA c : c LIKE '%num%') FROM numbers")
        self.validate_identity(
            "SELECT MIN(COLUMNS(* REPLACE (number + id AS number))), COUNT(COLUMNS(* EXCLUDE (number))) FROM numbers"
        )
        self.validate_identity("SELECT COLUMNS(*) + COLUMNS(*) FROM numbers")
        self.validate_identity("SELECT COLUMNS('(id|numbers?)') FROM numbers")
        self.validate_identity(
            "SELECT COALESCE(COLUMNS(['a', 'b', 'c'])) AS result FROM (SELECT NULL AS a, 42 AS b, TRUE AS c)"
        )
        self.validate_identity(
            "SELECT COALESCE(*COLUMNS(['a', 'b', 'c'])) AS result FROM (SELECT NULL AS a, 42 AS b, TRUE AS c)"
        )
        self.validate_all(
            "SELECT UNNEST(foo) AS x",
            write={
                "redshift": UnsupportedError,
            },
        )
        self.validate_identity("a ^ b", "POWER(a, b)")
        self.validate_identity("a ** b", "POWER(a, b)")
        self.validate_identity("a ~~~ b", "a GLOB b")
        self.validate_identity("a ~~ b", "a LIKE b")
        self.validate_identity("a @> b").assert_is(exp.ArrayContainsAll)
        self.validate_identity("a <@ b").assert_is(exp.ArrayContainedBy)
        self.validate_identity("a && b").assert_is(exp.ArrayOverlaps)
        self.validate_identity("a ^@ b", "STARTS_WITH(a, b)")
        self.validate_identity(
            "a !~~ b",
            "a NOT LIKE b",
        )
        self.validate_identity(
            "a !~~* b",
            "a NOT ILIKE b",
        )

        self.validate_all(
            "SELECT e'Hello\nworld'",
            write={
                "duckdb": "SELECT e'Hello\\nworld'",
                "bigquery": "SELECT CAST(b'Hello\\nworld' AS STRING)",
            },
        )

        self.validate_all(
            "SELECT REGEXP_MATCHES('ThOmAs', 'thomas', 'i')",
            read={
                "postgres": "SELECT 'ThOmAs' ~* 'thomas'",
            },
            write={
                "postgres": "SELECT 'ThOmAs' ~* 'thomas'",
                "redshift": "SELECT 'ThOmAs' ~* 'thomas'",
            },
        )
        self.validate_all(
            "SELECT REGEXP_MATCHES(x, 'a', 'ic')",
            write={
                "postgres": "SELECT x ~ 'a'",
            },
        )
        self.validate_all(
            "SELECT REGEXP_MATCHES(x, 'a', '')",
            write={
                "postgres": "SELECT x ~ 'a'",
            },
        )
        self.validate_identity(
            "SELECT DATE_ADD(CAST('2020-01-01' AS DATE), INTERVAL 1 DAY)",
            "SELECT CAST('2020-01-01' AS DATE) + INTERVAL '1' DAY",
        )

        self.validate_identity("ARRAY_SLICE(x, 1, 3, 2)")
        self.validate_identity("LIST_INTERSECT(x, y)", "ARRAY_INTERSECT(x, y)")
        self.validate_identity("LIST_SLICE(x, 1, 3, 2)", "ARRAY_SLICE(x, 1, 3, 2)")
        self.validate_identity("SELECT #2, #1 FROM (VALUES (1, 'foo'))")
        self.validate_identity("SELECT #2 AS a, #1 AS b FROM (VALUES (1, 'foo'))")

        self.validate_all(
            "LIST_CONTAINS([1, 2, NULL], 1)",
            write={
                "duckdb": "ARRAY_CONTAINS([1, 2, NULL], 1)",
                "postgres": "CASE WHEN 1 IS NULL THEN NULL ELSE COALESCE(1 = ANY(ARRAY[1, 2, NULL]), FALSE) END",
            },
        )
        self.validate_all(
            "LIST_CONTAINS([1, 2, NULL], NULL)",
            write={
                "duckdb": "ARRAY_CONTAINS([1, 2, NULL], NULL)",
                "postgres": "CASE WHEN NULL IS NULL THEN NULL ELSE COALESCE(NULL = ANY(ARRAY[1, 2, NULL]), FALSE) END",
            },
        )
        self.validate_all(
            "LIST_HAS_ANY([1, 2, 3], [1,2])",
            write={
                "duckdb": "[1, 2, 3] && [1, 2]",
                "postgres": "ARRAY[1, 2, 3] && ARRAY[1, 2]",
            },
        )
        self.validate_identity("LISTAGG(x, ', ')")
        self.validate_identity("STRING_AGG(x, ', ')", "LISTAGG(x, ', ')")
        self.validate_all(
            "STRING_AGG(x, NULL)",
            write={
                "duckdb": "LISTAGG(x, NULL)",
                "spark, version=3.5": "ARRAY_JOIN(NULLIF(COLLECT_LIST(x), ARRAY()), NULL)",
            },
        )

        self.validate_all(
            "SELECT CONCAT(foo)",
            write={
                "duckdb": "SELECT CONCAT(foo)",
                "spark": "SELECT CONCAT(COALESCE(foo, ''))",
            },
        )
        self.validate_all(
            "SELECT CONCAT(COALESCE(['abc'], []), ['bcg'])",
            write={
                "duckdb": "SELECT CONCAT(COALESCE(['abc'], []), ['bcg'])",
                "spark": "SELECT CONCAT(COALESCE(ARRAY('abc'), ARRAY()), ARRAY('bcg'))",
            },
        )
        self.validate_identity(
            "SELECT CUME_DIST( ORDER BY foo) OVER (ORDER BY 1) FROM (SELECT 1 AS foo)"
        )
        self.validate_identity(
            "SELECT NTILE(1 ORDER BY foo) OVER (ORDER BY 1) FROM (SELECT 1 AS foo)"
        )
        self.validate_identity(
            "SELECT RANK( ORDER BY foo) OVER (ORDER BY 1) FROM (SELECT 1 AS foo)"
        )
        self.validate_identity(
            "SELECT PERCENT_RANK( ORDER BY foo) OVER (ORDER BY 1) FROM (SELECT 1 AS foo)"
        )
        self.validate_identity("LIST_COSINE_DISTANCE(x, y)")
        self.validate_identity(
            "SELECT [1, 0] <=> [0, 1] < 0.5", "SELECT LIST_COSINE_DISTANCE([1, 0], [0, 1]) < 0.5"
        )
        self.validate_identity("LIST_DISTANCE(x, y)")

        self.validate_identity("SELECT * FROM t LIMIT 10 PERCENT")
        self.validate_identity("SELECT * FROM t LIMIT 10%", "SELECT * FROM t LIMIT 10 PERCENT")

        self.validate_identity("SELECT * FROM t LIMIT 10 PERCENT OFFSET 1")
        self.validate_identity(
            "SELECT * FROM t LIMIT 10% OFFSET 1", "SELECT * FROM t LIMIT 10 PERCENT OFFSET 1"
        )

        self.validate_identity(
            "SELECT CAST(ROW(1, 2) AS ROW(a INTEGER, b INTEGER))",
            "SELECT CAST(ROW(1, 2) AS STRUCT(a INT, b INT))",
        )

        self.validate_identity("SELECT row")

        self.validate_identity(
            "SELECT TRY_STRPTIME('2013-04-28T20:57:01.123456789+07:00', '%Y-%m-%dT%H:%M:%S.%n%z')"
        )

        self.validate_identity(
            "DELETE FROM t USING (VALUES (1)) AS t1(c), (VALUES (1), (2)) AS t2(c) WHERE t.c = t1.c AND t.c = t2.c"
        )

        self.validate_identity(
            "FROM (FROM t1 UNION FROM t2)",
            "SELECT * FROM (SELECT * FROM t1 UNION SELECT * FROM t2)",
        )
        self.validate_identity(
            "FROM (FROM (SELECT 1) AS t2(c), (SELECT t2.c AS c0))",
            "SELECT * FROM (SELECT * FROM (SELECT 1) AS t2(c), (SELECT t2.c AS c0))",
        )
        self.validate_identity(
            "FROM (FROM (SELECT 2000 as amount) t GROUP BY amount HAVING SUM(amount) > 1000)",
            "SELECT * FROM (SELECT * FROM (SELECT 2000 AS amount) AS t GROUP BY amount HAVING SUM(amount) > 1000)",
        )
        self.validate_identity(
            "(FROM (SELECT 1) t1(c) EXCEPT FROM (SELECT 2) t2(c)) UNION ALL (FROM (SELECT 3) t3(c) EXCEPT FROM (SELECT 4) t4(c))",
            "(SELECT * FROM (SELECT 1) AS t1(c) EXCEPT SELECT * FROM (SELECT 2) AS t2(c)) UNION ALL (SELECT * FROM (SELECT 3) AS t3(c) EXCEPT SELECT * FROM (SELECT 4) AS t4(c))",
        )

        for option in (
            "ORDER BY 1",
            "LIMIT 1",
            "OFFSET 1",
            "ORDER BY 1 LIMIT 1",
            "ORDER BY 1 OFFSET 1",
            "ORDER BY 1 LIMIT 1 OFFSET 1",
            "LIMIT 1 OFFSET 1",
        ):
            with self.subTest(f"Testing DuckDB VALUES with modifier option: {option}"):
                self.validate_identity(
                    f"SELECT 1 FROM (SELECT 1) AS t(c) WHERE ((VALUES (1), (c) {option}) INTERSECT (SELECT 1))",
                    f"SELECT 1 FROM (SELECT 1) AS t(c) WHERE ((SELECT * FROM (VALUES (1), (c)) AS _values {option}) INTERSECT (SELECT 1))",
                )

        self.validate_identity("FORMAT('foo')")
        self.validate_identity("FORMAT('foo', 'foo2', 'foo3')")
        self.assertEqual(
            annotate_types(self.parse_one("LOWER('HELLO')")).sql("duckdb"), "LOWER('HELLO')"
        )
        self.assertEqual(
            annotate_types(self.parse_one("UPPER('hello')")).sql("duckdb"), "UPPER('hello')"
        )
        self.validate_all(
            "SELECT UUID()",
            write={
                "duckdb": "SELECT UUID()",
                "bigquery": "SELECT GENERATE_UUID()",
            },
        )
        self.assertEqual(
            annotate_types(
                self.parse_one("SELECT REPLACE('apple pie', 'pie', 'cobbler') AS result")
            ).sql("duckdb"),
            "SELECT REPLACE('apple pie', 'pie', 'cobbler') AS result",
        )
        self.validate_identity("SELECT REPLACE('apple pie', 'pie', 'cobbler') AS result")
        self.validate_identity(
            "SELECT REPLACE(CAST(CAST('apple pie' AS BLOB) AS TEXT), CAST(CAST('pie' AS BLOB) AS TEXT), CAST(CAST('cobbler' AS BLOB) AS TEXT)) AS result"
        )
        self.assertEqual(
            annotate_types(self.parse_one("SELECT TRIM('***apple***', '*') AS result")).sql(
                "duckdb"
            ),
            "SELECT TRIM('***apple***', '*') AS result",
        )
        self.validate_identity("SELECT TRIM('***apple***', '*') AS result")
        self.validate_identity(
            "SELECT CAST(TRIM(CAST(CAST('***apple***' AS BLOB) AS TEXT), CAST(CAST('*' AS BLOB) AS TEXT)) AS BLOB) AS result"
        )
        self.validate_identity("SELECT GREATEST(1.0, 2.5, NULL, 3.7)")
        self.validate_identity("FROM t1, t2 SELECT *", "SELECT * FROM t1, t2")
        self.validate_identity("ROUND(2.256, 1)")

        # TODO: This is incorrect AST, DATE_PART creates a STRUCT of values but it's stored in 'year' arg
        self.validate_identity(
            "SELECT MAKE_DATE(DATE_PART(['year', 'month', 'day'], CURRENT_DATE))"
        )

        self.validate_identity("SELECT * FROM t PIVOT(SUM(y) FOR foo IN y_enum)")
        self.validate_identity(
            "SELECT 20_000 AS literal",
            "SELECT 20000 AS literal",
        )
        self.validate_identity("SELECT 1_2E+1_0::FLOAT", "SELECT CAST(12E+10 AS REAL)")

        # Test BITMAP_BUCKET_NUMBER transpilation from Snowflake to DuckDB
        self.validate_all(
            "CASE WHEN 2500 > 0 THEN ((2500 - 1) // 32768) + 1 ELSE 2500 // 32768 END",
            read={
                "snowflake": "BITMAP_BUCKET_NUMBER(2500)",
            },
        )
        self.validate_all(
            "CASE WHEN 32768 > 0 THEN ((32768 - 1) // 32768) + 1 ELSE 32768 // 32768 END",
            read={
                "snowflake": "BITMAP_BUCKET_NUMBER(32768)",
            },
        )
        self.validate_all(
            "CASE WHEN 32769 > 0 THEN ((32769 - 1) // 32768) + 1 ELSE 32769 // 32768 END",
            read={
                "snowflake": "BITMAP_BUCKET_NUMBER(32769)",
            },
        )
        self.validate_all(
            "CASE WHEN -100 > 0 THEN ((-100 - 1) // 32768) + 1 ELSE -100 // 32768 END",
            read={
                "snowflake": "BITMAP_BUCKET_NUMBER(-100)",
            },
        )
        self.validate_all(
            "CASE WHEN NULL > 0 THEN ((NULL - 1) // 32768) + 1 ELSE NULL // 32768 END",
            read={
                "snowflake": "BITMAP_BUCKET_NUMBER(NULL)",
            },
        )

        self.validate_all(
            "ARRAY_CONTAINS(MAP_KEYS(CAST({'k1': 'v1', 'k2': 'v2', 'k3': 'v3'} AS MAP(TEXT, TEXT))), 'k1')",
            read={
                "snowflake": "MAP_CONTAINS_KEY('k1', {'k1': 'v1', 'k2': 'v2', 'k3': 'v3'}::MAP(VARCHAR, VARCHAR))",
            },
        )

        self.validate_identity("SELECT [1, 2, 3][1 + 1:LENGTH([1, 2, 3]) + -1]")
        self.validate_identity("VERSION()")
        self.validate_identity("SELECT TODAY()", "SELECT CURRENT_DATE")
        self.validate_identity("SELECT GET_CURRENT_TIME()", "SELECT CURRENT_TIME")
        self.validate_identity("CURRENT_LOCALTIMESTAMP()", "LOCALTIMESTAMP").assert_is(
            exp.Localtimestamp
        )

        self.validate_identity(
            "SELECT SUM(x) OVER (ORDER BY x GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t"
        )

        self.validate_identity("SELECT file[:256] FROM GLOB('*')").selects[0].this.assert_is(
            exp.Column
        )
        self.validate_identity("SELECT file[256] FROM GLOB('*')").selects[0].this.assert_is(
            exp.Column
        )

        self.validate_identity(
            "SELECT LAST_VALUE(x ORDER BY x IGNORE NULLS) OVER (ORDER BY x) FROM t"
        )
        self.validate_identity(
            "SELECT LAST_VALUE(x ORDER BY x RESPECT NULLS) OVER (ORDER BY x) FROM t"
        )

        self.validate_identity("UNICODE(foo)")
        self.validate_all(
            "CASE WHEN foo = '' THEN 0 ELSE UNICODE(foo) END",
            read={
                "snowflake": "UNICODE(foo)",
            },
        )

    def test_similar_to(self):
        self.validate_identity("x SIMILAR TO 'a_c%'", "REGEXP_FULL_MATCH(x, 'a_c%')")
        self.validate_identity("x NOT SIMILAR TO 'a.c'", "NOT REGEXP_FULL_MATCH(x, 'a.c')")
        self.validate_all(
            "x LIKE 'a_c%'",
            read={"postgres": "x SIMILAR TO 'a_c%'", "redshift": "x SIMILAR TO 'a_c%'"},
        )
        self.validate_all("x LIKE 'a.c^$'", read={"postgres": "x SIMILAR TO ('a.c^$')"})
        self.validate_all("NOT x LIKE '%b%'", read={"postgres": "x NOT SIMILAR TO '%b%'"})

        for sql in (
            "x SIMILAR TO '(a|b)%'",
            r"x SIMILAR TO '\d'",
            "x SIMILAR TO '[[:digit:]%]'",
            "x SIMILAR TO 'a!_c' ESCAPE '!'",
            "x SIMILAR TO y",
        ):
            with self.subTest(sql), self.assertRaises(UnsupportedError):
                parse_one(sql, read="postgres").sql("duckdb", unsupported_level=ErrorLevel.RAISE)

    def test_regexp_full_match_to_postgres(self):
        sql = "SELECT 'abc' SIMILAR TO 'abc', 'xabc' SIMILAR TO 'abc'"
        self.assertEqual(
            self.parse_one(sql).sql("postgres", unsupported_level=ErrorLevel.RAISE),
            "SELECT ('abc' SIMILAR TO 'abc'), ('xabc' SIMILAR TO 'abc')",
        )
        self.validate_all(
            "SELECT 'xabc' NOT SIMILAR TO 'abc'",
            write={"postgres": "SELECT NOT ('xabc' SIMILAR TO 'abc')"},
        )
        self.validate_all(
            "SELECT REGEXP_FULL_MATCH('abc', 'abc') || '!', '!' || REGEXP_FULL_MATCH('abc', 'abc')",
            write={
                "postgres": "SELECT ('abc' SIMILAR TO 'abc') || '!', '!' || ('abc' SIMILAR TO 'abc')"
            },
        )
        for sql in (
            "SELECT 'abc' SIMILAR TO 'a.c'",
            "SELECT 'a_c%' SIMILAR TO 'a_c%'",
            "SELECT 'abc' SIMILAR TO p FROM (VALUES ('abc')) AS t(p)",
            "SELECT REGEXP_FULL_MATCH('ABC', 'abc', 'i')",
        ):
            with self.subTest(sql):
                self.validate_all(sql, write={"postgres": UnsupportedError})

    def test_array_index(self):
        self.validate_all(
            "SELECT some_arr[1] AS first FROM blah",
            read={
                "bigquery": "SELECT some_arr[1] AS first FROM blah",
            },
            write={
                "bigquery": "SELECT some_arr[1] AS first FROM blah",
                "duckdb": "SELECT some_arr[1] AS first FROM blah",
                "presto": "SELECT some_arr[1] AS first FROM blah",
            },
        )
        self.validate_identity("[x.STRING_SPLIT(' ')[i] FOR x IN ['1', '2', 3] IF x.CONTAINS('1')]")
        self.validate_identity("SELECT [4, 5, 6] AS l, [x FOR x, i IN l IF i = 2] AS filtered")
        self.validate_identity(
            """SELECT LIST_VALUE(1)[i]""",
            """SELECT [1][i]""",
        )
        self.validate_identity(
            """{'x': LIST_VALUE(1)[i]}""",
            """{'x': [1][i]}""",
        )
        self.validate_identity(
            """SELECT LIST_APPLY(RANGE(1, 4), i -> {'f1': LIST_VALUE(1, 2, 3)[i], 'f2': LIST_VALUE(1, 2, 3)[i]})""",
            "SELECT LIST_APPLY(RANGE(1, 4), LAMBDA i : {'f1': [1, 2, 3][i], 'f2': [1, 2, 3][i]})",
        )

    def test_array_slice(self):
        for sql in (
            "SELECT arr[:n] FROM t",
            "SELECT arr[:n - 1] FROM t",
            'SELECT arr[:"n"] FROM t',
            "SELECT arr[:t.n] FROM t",
            "SELECT arr[:n:2] FROM t",
            "SELECT arr[$n], arr[:$n] FROM t",
            "SELECT arr[$1], arr[:$1] FROM t",
            "SELECT arr[?], arr[:?] FROM t",
        ):
            with self.subTest(sql=sql):
                self.validate_identity(sql)

        self.validate_identity(
            "SELECT arr[:len(arr) - 1] FROM t",
            "SELECT arr[:LENGTH(arr) - 1] FROM t",
        )
        self.validate_identity(
            "SELECT list_transform(arr, lambda v, i: arr[:i]) FROM t",
            "SELECT LIST_TRANSFORM(arr, LAMBDA v, i : arr[:i]) FROM t",
        )

    def test_array_slice_with_placeholders(self):
        expression = self.validate_identity(
            "SELECT COALESCE(:n, 0), arr[:n] FROM t",
            "SELECT COALESCE($n, 0), arr[:n] FROM t",
        )
        self.assertEqual(
            exp.replace_placeholders(expression, n=2).sql("duckdb"),
            "SELECT COALESCE(2, 0), arr[:n] FROM t",
        )

    def test_array_constructor_with_placeholders(self):
        for sql, expected in (
            ("SELECT [:n]", "SELECT [2]"),
            ("SELECT [1, :n]", "SELECT [1, 2]"),
            ("SELECT ARRAY[:n]", "SELECT [2]"),
            ("SELECT ARRAY[1, :n]", "SELECT [1, 2]"),
            ("SELECT [[1, :n], [:n]]", "SELECT [[1, 2], [2]]"),
            ("SELECT [:n][:n] FROM t", "SELECT [2][:n] FROM t"),
            ("SELECT [arr[:n], [:n]] FROM t", "SELECT [arr[:n], [2]] FROM t"),
            ("SELECT arr[:LENGTH([:n])] FROM t", "SELECT arr[:LENGTH([2])] FROM t"),
        ):
            with self.subTest(sql=sql):
                expression = self.parse_one(sql)
                self.assertEqual(exp.replace_placeholders(expression, n=2).sql("duckdb"), expected)

        expression = self.parse_one("SELECT * FROM READ_PARQUET([:path])")
        self.assertEqual(
            exp.replace_placeholders(expression, path="f.parquet").sql("duckdb"),
            "SELECT * FROM READ_PARQUET(['f.parquet'])",
        )

    def test_typed_subscripts(self):
        schema = {"t": {"j": "JSON", "v": "VARIANT", "xs": "INT[]", "i": "INT"}}
        for sql, dtype in (
            ("t.j[0]", "JSON"),
            ('t.j."Foo"', "JSON"),
            ("t.j['Foo'][0]", "JSON"),
            ('(t.j."Foo")[0]', "JSON"),
            ("""CAST('{"Foo":[10,20]}' AS JSON)."Foo"[0]""", "JSON"),
            ("t.v[1]", "VARIANT"),
            ('t.v."Foo"[1]', "VARIANT"),
            ("t.v['Foo']", "VARIANT"),
            ("t.xs[t.i]", "INT"),
        ):
            with self.subTest(sql=sql):
                query = self.parse_one(f"SELECT {sql} AS result FROM t")
                qualified = qualify(query, schema=schema, dialect=self.dialect, identify=False)
                annotated = annotate_types(qualified, schema=schema, dialect=self.dialect)
                result = annotated.selects[0].this
                self.assertTrue(result.is_type(dtype))
                self.assertEqual(result.sql(self.dialect), sql)

    def test_json_list_and_slice_subscripts(self):
        query = self.parse_one(
            """WITH t AS (SELECT JSON '{"a":10,"b":20}' AS j)
            SELECT j[['a','b']], j[['a','b']][1], j[1:2] FROM t"""
        )
        query = qualify(query, dialect=self.dialect, identify=False)
        paths, first, sliced = annotate_types(query, dialect=self.dialect).selects
        self.assertEqual(paths.type, exp.DataType.build("ARRAY<JSON>"))
        self.assertTrue(first.is_type(exp.DType.JSON))
        self.assertTrue(sliced.is_type(exp.DType.VARCHAR))
        self.assertEqual(first.this.sql("duckdb"), "t.j[['a', 'b']][1]")

    def test_versioned_map_subscripts(self):
        schema = {"t": {"m": "MAP(INTEGER, INTEGER)"}}
        for dialect, selects, expected in (
            ("duckdb", "m[1]", ["INT"]),
            ("duckdb, version=1.1.3", "m[1], m[1][1]", ["ARRAY<INT>", "INT"]),
        ):
            with self.subTest(dialect=dialect):
                query = parse_one(f"SELECT {selects} FROM t", read=dialect)
                query = qualify(query, schema=schema, dialect=dialect)
                values = annotate_types(query, schema=schema, dialect=dialect).selects
                self.assertEqual(
                    [v.type for v in values], [exp.DataType.build(t) for t in expected]
                )
                if len(values) == 2:
                    self.assertEqual(values[1].this.sql("spark"), "`t`.`m`[1][0]")

    def test_subscript_offset(self):
        query = self.parse_one("SELECT t.x[1] FROM t")
        bracket = query.find(exp.Bracket)
        for dtype, target, expected in (
            ("JSON", "bigquery", "t.x[1]"),
            ("INT[]", "bigquery", "t.x[0]"),
            ("VARIANT", "snowflake", "t.x[0]"),
            ("MAP(INT, INT)", "spark", "t.x[1]"),
        ):
            with self.subTest(dtype=dtype):
                annotated = annotate_types(
                    query.copy(), schema={"t": {"x": dtype}}, dialect=self.dialect
                )
                self.assertEqual(annotated.selects[0].sql(target), expected)

        bracket.set("safe", True)
        self.assertEqual(bracket.sql("presto"), "ELEMENT_AT(t.x, 1)")

    def test_spark_array_slice(self):
        source = "SELECT SLICE(SPLIT('abcdef', ''), 2, 4) AS chars"
        target = "SELECT ARRAY_SLICE(STR_SPLIT_REGEX('abcdef', ''), 2, 5) AS chars"
        self.validate_all(target, read={"spark": source})

        for dialect in ("spark2", "spark", "databricks"):
            with self.subTest(dialect=dialect):
                expression = parse_one(source, read=dialect)
                self.assertEqual(expression.sql(dialect), source)
                self.assertEqual(expression.sql("duckdb"), target)

    def test_spark_array_slice_bounds(self):
        for source, target in (
            ("SLICE(ARRAY(1, 2, 3), 1, 2)", "ARRAY_SLICE([1, 2, 3], 1, 2)"),
            ("SLICE(ARRAY(1, 2, 3), 2, 4)", "ARRAY_SLICE([1, 2, 3], 2, 5)"),
            ("SLICE(ARRAY(1, 2, 3), 3, 0)", "ARRAY_SLICE([1, 2, 3], 3, 2)"),
            ("SLICE(ARRAY(1, 2, 3), 2, 2147483647)", "ARRAY_SLICE([1, 2, 3], 2, 2147483648)"),
            (
                "SLICE(ARRAY(1, 2, 3), -2, 2)",
                "ARRAY_SLICE([1, 2, 3], CASE WHEN -2 < -ARRAY_LENGTH([1, 2, 3]) THEN ARRAY_LENGTH([1, 2, 3]) + 1 WHEN -2 < 0 THEN ARRAY_LENGTH([1, 2, 3]) + -2 + 1 ELSE -2 END, (CASE WHEN -2 < -ARRAY_LENGTH([1, 2, 3]) THEN ARRAY_LENGTH([1, 2, 3]) + 1 WHEN -2 < 0 THEN ARRAY_LENGTH([1, 2, 3]) + -2 + 1 ELSE -2 END + CAST(2 AS BIGINT)) - 1)",
            ),
            (
                "SLICE(ARRAY(1, 2, 3), -4, 2)",
                "ARRAY_SLICE([1, 2, 3], CASE WHEN -4 < -ARRAY_LENGTH([1, 2, 3]) THEN ARRAY_LENGTH([1, 2, 3]) + 1 WHEN -4 < 0 THEN ARRAY_LENGTH([1, 2, 3]) + -4 + 1 ELSE -4 END, (CASE WHEN -4 < -ARRAY_LENGTH([1, 2, 3]) THEN ARRAY_LENGTH([1, 2, 3]) + 1 WHEN -4 < 0 THEN ARRAY_LENGTH([1, 2, 3]) + -4 + 1 ELSE -4 END + CAST(2 AS BIGINT)) - 1)",
            ),
            (
                "SLICE(NULL, 2, 1)",
                "ARRAY_SLICE(NULL, 2, 2)",
            ),
            (
                "SLICE(a, s, n)",
                "ARRAY_SLICE(a, CASE WHEN s < -ARRAY_LENGTH(a) THEN ARRAY_LENGTH(a) + 1 WHEN s < 0 THEN ARRAY_LENGTH(a) + s + 1 ELSE s END, (CASE WHEN s < -ARRAY_LENGTH(a) THEN ARRAY_LENGTH(a) + 1 WHEN s < 0 THEN ARRAY_LENGTH(a) + s + 1 ELSE s END + CAST(n AS BIGINT)) - 1)",
            ),
            (
                "SLICE(a, 2, n)",
                "ARRAY_SLICE(a, 2, (2 + CAST(n AS BIGINT)) - 1)",
            ),
            (
                "SLICE(a, s, 2)",
                "ARRAY_SLICE(a, CASE WHEN s < -ARRAY_LENGTH(a) THEN ARRAY_LENGTH(a) + 1 WHEN s < 0 THEN ARRAY_LENGTH(a) + s + 1 ELSE s END, (CASE WHEN s < -ARRAY_LENGTH(a) THEN ARRAY_LENGTH(a) + 1 WHEN s < 0 THEN ARRAY_LENGTH(a) + s + 1 ELSE s END + CAST(2 AS BIGINT)) - 1)",
            ),
        ):
            with self.subTest(source=source):
                self.validate_all(
                    target,
                    read={"spark2": source, "spark": source, "databricks": source},
                )

    def test_presto_array_slice(self):
        self.validate_all(
            "SELECT ARRAY_SLICE([10, 20, 30, 40, 50], 3, 5)",
            read={
                "presto": "SELECT SLICE(ARRAY[10, 20, 30, 40, 50], 3, 3)",
                "trino": "SELECT SLICE(ARRAY[10, 20, 30, 40, 50], 3, 3)",
            },
        )

    def test_array_slice_to_length(self):
        self.validate_all(
            "SELECT ARRAY_SLICE([1, 2, 3, 4], 2, 3)",
            write={
                "duckdb": "SELECT ARRAY_SLICE([1, 2, 3, 4], 2, 3)",
                "spark2": "SELECT SLICE(ARRAY(1, 2, 3, 4), 2, 2)",
                "spark": "SELECT SLICE(ARRAY(1, 2, 3, 4), 2, 2)",
                "databricks": "SELECT SLICE(ARRAY(1, 2, 3, 4), 2, 2)",
                "presto": "SELECT SLICE(ARRAY[1, 2, 3, 4], 2, 2)",
                "trino": "SELECT SLICE(ARRAY[1, 2, 3, 4], 2, 2)",
            },
        )
        self.validate_all(
            "ARRAY_SLICE(x, 0, 2)",
            write={"spark": "SLICE(x, 1, 2)", "presto": "SLICE(x, 1, 2)"},
        )
        self.validate_all(
            "ARRAY_SLICE(x, 3, 2)",
            write={"spark": "SLICE(x, 3, 0)", "presto": "SLICE(x, 3, 0)"},
        )
        self.validate_all(
            "ARRAY_SLICE(CASE WHEN RANDOM() < 0.5 THEN [1] ELSE [1, 2] END, -1, 2)",
            write={
                "spark": "SLICE(CASE WHEN RAND() < 0.5 THEN ARRAY(1) ELSE ARRAY(1, 2) END, -1, 2)",
                "presto": "SLICE(CASE WHEN RAND() < 0.5 THEN ARRAY[1] ELSE ARRAY[1, 2] END, -1, 2)",
            },
        )

    def test_array_insert(self):
        # Test ARRAY_INSERT inserts at beginning
        self.validate_all(
            "CASE WHEN [1, 2, 3] IS NULL THEN NULL ELSE LIST_CONCAT([99], [1, 2, 3]) END",
            read={
                "": "ARRAY_INSERT([1, 2, 3], 0, 99)",
                "snowflake": "ARRAY_INSERT([1, 2, 3], 0, 99)",
                "spark": "ARRAY_INSERT(ARRAY(1, 2, 3), 1, 99)",
            },
        )

        # Test ARRAY_INSERT inserts after first element
        self.validate_all(
            "CASE WHEN [1, 2, 3] IS NULL THEN NULL ELSE LIST_CONCAT([1, 2, 3][1:1], [99], [1, 2, 3][2:]) END",
            read={
                "": "ARRAY_INSERT([1, 2, 3], 1, 99)",
                "snowflake": "ARRAY_INSERT([1, 2, 3], 1, 99)",
                "spark": "ARRAY_INSERT(ARRAY(1, 2, 3), 2, 99)",
            },
        )

        # Test ARRAY_INSERT inserts at end
        self.validate_all(
            "CASE WHEN [1, 2, 3] IS NULL THEN NULL ELSE LIST_CONCAT([1, 2, 3][1:3], [99], [1, 2, 3][4:]) END",
            read={
                "": "ARRAY_INSERT([1, 2, 3], 3, 99)",
                "snowflake": "ARRAY_INSERT([1, 2, 3], 3, 99)",
                "spark": "ARRAY_INSERT(ARRAY(1, 2, 3), 4, 99)",
            },
        )

        # Test ARRAY_INSERT inserts before last element using negative position
        self.validate_all(
            "CASE WHEN [1, 2, 3] IS NULL THEN NULL ELSE LIST_CONCAT([1, 2, 3][1:LENGTH([1, 2, 3]) + -1], [99], [1, 2, 3][LENGTH([1, 2, 3]) + -1 + 1:]) END",
            read={
                "": "ARRAY_INSERT([1, 2, 3], -1, 99)",
                "snowflake": "ARRAY_INSERT([1, 2, 3], -1, 99)",
                "spark": "ARRAY_INSERT(ARRAY(1, 2, 3), -2, 99)",
            },
        )

        # Test 1-based -1 appends (Spark/Databricks), it isn't the 0-based "before last"
        self.validate_all(
            "CASE WHEN [1, 2, 3] IS NULL THEN NULL ELSE LIST_CONCAT([1, 2, 3], [99]) END",
            read={
                "spark": "ARRAY_INSERT(ARRAY(1, 2, 3), -1, 99)",
                "databricks": "ARRAY_INSERT(ARRAY(1, 2, 3), -1, 99)",
            },
        )

    def test_array_remove(self):
        self.validate_all(
            "CASE WHEN target IS NULL THEN NULL ELSE LIST_FILTER(the_array, LAMBDA _u : _u IS DISTINCT FROM target) END",
            read={
                "hive": "ARRAY_REMOVE(the_array, target)",
                "presto": "ARRAY_REMOVE(the_array, target)",
                "snowflake": "ARRAY_REMOVE(the_array, target)",
                "spark": "ARRAY_REMOVE(the_array, target)",
                "trino": "ARRAY_REMOVE(the_array, target)",
            },
        )
        self.validate_all(
            "LIST_FILTER([1, 2, NULL, 2], LAMBDA _u : _u IS DISTINCT FROM 2)",
            read={
                "postgres": "ARRAY_REMOVE(ARRAY[1, 2, NULL, 2], 2)",
                "snowflake": "ARRAY_REMOVE([1, 2, NULL, 2], 2)",
                "spark": "ARRAY_REMOVE(ARRAY(1, 2, NULL, 2), 2)",
                "trino": "ARRAY_REMOVE(ARRAY[1, 2, NULL, 2], 2)",
            },
        )
        self.validate_all(
            "CASE WHEN NULL IS NULL THEN NULL ELSE LIST_FILTER([1, 2, NULL, 2], LAMBDA _u : _u IS DISTINCT FROM NULL) END",
            read={
                "snowflake": "ARRAY_REMOVE([1, 2, NULL, 2], NULL)",
                "trino": "ARRAY_REMOVE(ARRAY[1, 2, NULL, 2], NULL)",
            },
        )
        self.validate_all(
            "LIST_FILTER([1, 2, NULL, 2], LAMBDA _u : _u IS DISTINCT FROM NULL)",
            read={"postgres": "ARRAY_REMOVE(ARRAY[1, 2, NULL, 2], NULL)"},
        )
        self.validate_all(
            "SELECT LIST_FILTER([TRUE, FALSE, NULL], LAMBDA _u_2 : _u_2 IS DISTINCT FROM (_u OR FALSE)) FROM (VALUES (TRUE)) AS t(_u)",
            read={
                "postgres": "SELECT ARRAY_REMOVE(ARRAY[TRUE, FALSE, NULL], _u OR FALSE) FROM (VALUES (TRUE)) AS t(_u)",
            },
        )

    def test_array_remove_at(self):
        # Test remove first element (position 0)
        self.validate_all(
            "CASE WHEN [1, 2, 3] IS NULL THEN NULL ELSE [1, 2, 3][2:] END",
            read={
                "snowflake": "ARRAY_REMOVE_AT([1, 2, 3], 0)",
            },
        )

        # Test remove middle element (position 1)
        self.validate_all(
            "CASE WHEN [1, 2, 3] IS NULL THEN NULL ELSE LIST_CONCAT([1, 2, 3][1:1], [1, 2, 3][3:]) END",
            read={
                "snowflake": "ARRAY_REMOVE_AT([1, 2, 3], 1)",
            },
        )

        # Test remove last element with positive index (position 2 for 3-element array)
        self.validate_all(
            "CASE WHEN [1, 2, 3] IS NULL THEN NULL ELSE LIST_CONCAT([1, 2, 3][1:2], [1, 2, 3][4:]) END",
            read={
                "snowflake": "ARRAY_REMOVE_AT([1, 2, 3], 2)",
            },
        )

        # Test remove last element with negative index (position -1)
        self.validate_all(
            "CASE WHEN [1, 2, 3] IS NULL THEN NULL ELSE [1, 2, 3][1:LENGTH([1, 2, 3]) + -1] END",
            read={
                "snowflake": "ARRAY_REMOVE_AT([1, 2, 3], -1)",
            },
        )

        # Test remove second-to-last element (position -2)
        self.validate_all(
            "CASE WHEN [1, 2, 3] IS NULL THEN NULL ELSE LIST_CONCAT([1, 2, 3][1:LENGTH([1, 2, 3]) + -2], [1, 2, 3][LENGTH([1, 2, 3]) + -2 + 2:]) END",
            read={
                "snowflake": "ARRAY_REMOVE_AT([1, 2, 3], -2)",
            },
        )

        # Test single element array
        self.validate_all(
            "CASE WHEN [99] IS NULL THEN NULL ELSE [99][2:] END",
            read={
                "snowflake": "ARRAY_REMOVE_AT([99], 0)",
            },
        )

        # Test NULL array with column reference
        self.validate_all(
            "CASE WHEN arr IS NULL THEN NULL ELSE arr[2:] END",
            read={
                "snowflake": "ARRAY_REMOVE_AT(arr, 0)",
            },
        )

        # Test non-literal position (should remain untranspiled)
        self.validate_all(
            "ARRAY_REMOVE_AT([1, 2, 3], pos)",
            read={
                "snowflake": "ARRAY_REMOVE_AT([1, 2, 3], pos)",
            },
        )

    def test_current_datetime(self):
        for source in ("SELECT CURRENT_DATETIME", "SELECT CURRENT_DATETIME()"):
            self.validate_all(
                "SELECT CURRENT_TIMESTAMP AT TIME ZONE 'UTC'", read={"bigquery": source}
            )
        self.validate_all(
            "SELECT CURRENT_TIMESTAMP AT TIME ZONE 'America/Chicago'",
            read={"bigquery": "SELECT CURRENT_DATETIME('America/Chicago')"},
        )
        for zone in ("+05:30", "UTC+05:30"):
            self.validate_all(
                "SELECT CURRENT_TIMESTAMP AT TIME ZONE 'GMT+05:30'",
                read={"bigquery": f"SELECT CURRENT_DATETIME('{zone}')"},
            )
        self.validate_all(
            r"SELECT CURRENT_TIMESTAMP AT TIME ZONE REGEXP_REPLACE(tz, '^(?:UTC)?([+-])', 'GMT\1') "
            "FROM (SELECT 'UTC-03:30' AS tz)",
            read={"bigquery": "SELECT CURRENT_DATETIME(tz) FROM (SELECT 'UTC-03:30' AS tz)"},
        )

    def test_time(self):
        self.validate_identity(
            "SELECT DATE_ADD(TIMESTAMP '2024-01-01', INTERVAL 1 DAY) - DATE_ADD(TIMESTAMP '2024-01-01', INTERVAL 1 DAY)",
            "SELECT CAST('2024-01-01' AS TIMESTAMP) + INTERVAL '1' DAY - (CAST('2024-01-01' AS TIMESTAMP) + INTERVAL '1' DAY)",
        )
        self.validate_identity(
            "SELECT INTERVAL 1 DAY + DATE_ADD(TIMESTAMP '2024-01-30', INTERVAL 1 MONTH)",
            "SELECT INTERVAL '1' DAY + (CAST('2024-01-30' AS TIMESTAMP) + INTERVAL '1' MONTH)",
        )
        self.validate_identity(
            "SELECT DATE_ADD(TIMESTAMP '2024-01-01', INTERVAL 1 DAY) AT TIME ZONE 'UTC'",
            "SELECT (CAST('2024-01-01' AS TIMESTAMP) + INTERVAL '1' DAY) AT TIME ZONE 'UTC'",
        )
        self.validate_identity("SELECT CURRENT_DATE")
        self.validate_identity("SELECT CURRENT_TIMESTAMP")

        self.validate_all(
            "SELECT CAST(CURRENT_TIMESTAMP AT TIME ZONE 'UTC' AS DATE)",
            read={
                "bigquery": "SELECT CURRENT_DATE('UTC')",
                "duckdb": "SELECT CAST(CURRENT_TIMESTAMP AT TIME ZONE 'UTC' AS DATE)",
            },
        )
        self.validate_all(
            "SELECT MAKE_DATE(2016, 12, 25)",
            read={
                "bigquery": "SELECT DATE(2016, 12, 25)",
            },
            write={
                "bigquery": "SELECT DATE(2016, 12, 25)",
                "duckdb": "SELECT MAKE_DATE(2016, 12, 25)",
            },
        )
        self.validate_all(
            "SELECT CAST(CAST('2016-12-25 23:59:59' AS TIMESTAMP) AS DATE)",
            read={"bigquery": "SELECT DATE(DATETIME '2016-12-25 23:59:59')"},
        )
        self.validate_all(
            "SELECT CAST(CAST(CAST('2016-12-25' AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'America/Los_Angeles' AS DATE)",
            read={
                "bigquery": "SELECT DATE(TIMESTAMP '2016-12-25', 'America/Los_Angeles')",
            },
        )
        self.validate_all(
            "SELECT CAST(CAST('2024-01-15 23:30:00' AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Europe/Berlin' AS DATE)",
            read={
                "bigquery": "SELECT DATE('2024-01-15 23:30:00', 'Europe/Berlin')",
            },
        )
        self.validate_all(
            "SELECT CAST(CAST(STRPTIME('1970 ' || '05/06/2020', '%Y ' || '%m/%d/%Y') AS DATE) AS DATE)",
            read={
                "bigquery": "SELECT DATE(PARSE_DATE('%m/%d/%Y', '05/06/2020'))",
            },
        )
        self.validate_all(
            "SELECT CAST(STRPTIME('14:30', '%H:%M') AS TIME)",
            read={
                "bigquery": "SELECT PARSE_TIME('%H:%M', '14:30')",
            },
        )
        self.validate_all(
            "SELECT CAST(STRPTIME('15:30:00.123456', '%H:%M:%S.%f') AS TIME)",
            read={
                "bigquery": "SELECT PARSE_TIME('%H:%M:%E6S', '15:30:00.123456')",
            },
        )
        self.validate_all(
            "SELECT STRPTIME('1970 ' || '2023-01-15 14:30:00', '%Y ' || '%Y-%m-%d %H:%M:%S')",
            read={
                "bigquery": "SELECT PARSE_DATETIME('%Y-%m-%d %H:%M:%S', '2023-01-15 14:30:00')",
            },
        )
        self.validate_all(
            "SELECT STRPTIME('1970 ' || 'Thu Dec 25 07:30:00 2008', '%Y ' || '%a %b %-d %I:%M:%S %Y')",
            read={
                "bigquery": "SELECT PARSE_DATETIME('%a %b %e %I:%M:%S %Y', 'Thu Dec 25 07:30:00 2008')"
            },
        )
        self.validate_all(
            "SELECT STRPTIME('1970 ' || '15:30:00.123456', '%Y ' || '%H:%M:%S.%f')",
            read={"bigquery": "SELECT PARSE_DATETIME('%H:%M:%E6S', '15:30:00.123456')"},
        )
        self.validate_all(
            "SELECT CAST('2020-01-01' AS DATE) + INTERVAL '-1' DAY",
            read={"mysql": "SELECT DATE '2020-01-01' + INTERVAL -1 DAY"},
        )
        self.validate_all(
            "SELECT INTERVAL '1 quarter'",
            write={"duckdb": "SELECT INTERVAL '1' QUARTER"},
        )
        self.validate_identity("SELECT INTERVAL '1.5 DAY'")
        self.validate_identity("SELECT INTERVAL '1.5' DAY")
        self.validate_identity("SELECT INTERVAL '1.5' MONTH")
        self.validate_all(
            "SELECT CAST('2024-01-01' AS TIMESTAMP) + INTERVAL '-10.75 MINUTE'",
            read={"postgres": "SELECT CAST('2024-01-01' AS TIMESTAMP) + INTERVAL '-10.75 MINUTE'"},
        )
        self.validate_all(
            "SELECT INTERVAL '1.5 SECOND'",
            write={"trino": "SELECT INTERVAL '1.5' SECOND"},
        )
        self.validate_all(
            "SELECT INTERVAL '1.0 QUARTER'",
            write={"postgres": "SELECT INTERVAL '3 MONTH'"},
        )
        self.validate_all(
            "SELECT ((DATE_TRUNC('DAY', CAST(CAST(DATE_TRUNC('DAY', CURRENT_TIMESTAMP) AS DATE) AS TIMESTAMP) + INTERVAL (0 - ((ISODOW(CAST(CAST(DATE_TRUNC('DAY', CURRENT_TIMESTAMP) AS DATE) AS TIMESTAMP)) % 7) - 1 + 7) % 7) DAY) + INTERVAL (-5) WEEK)) AS t1",
            read={
                "presto": "SELECT ((DATE_ADD('week', -5, DATE_TRUNC('DAY', DATE_ADD('day', (0 - MOD((DAY_OF_WEEK(CAST(CAST(DATE_TRUNC('DAY', NOW()) AS DATE) AS TIMESTAMP)) % 7) - 1 + 7, 7)), CAST(CAST(DATE_TRUNC('DAY', NOW()) AS DATE) AS TIMESTAMP)))))) AS t1",
            },
        )
        self.validate_all(
            "EPOCH(x)",
            read={
                "presto": "TO_UNIXTIME(x)",
            },
            write={
                "bigquery": "TIME_TO_UNIX(x)",
                "duckdb": "EPOCH(x)",
                "presto": "TO_UNIXTIME(x)",
                "spark": "UNIX_TIMESTAMP(x)",
            },
        )
        self.validate_all(
            "EPOCH_MS(x)",
            write={
                "bigquery": "TIMESTAMP_MILLIS(x)",
                "clickhouse": "fromUnixTimestamp64Milli(CAST(x AS Nullable(Int64)))",
                "duckdb": "EPOCH_MS(x)",
                "mysql": "FROM_UNIXTIME(x / POWER(10, 3))",
                "postgres": "TO_TIMESTAMP(CAST(x AS DOUBLE PRECISION) / POWER(10, 3))",
                "presto": "FROM_UNIXTIME(CAST(x AS DOUBLE) / POW(10, 3))",
                "spark": "TIMESTAMP_MILLIS(x)",
            },
        )
        self.validate_all(
            "STRFTIME(x, '%y-%-m-%S')",
            write={
                "bigquery": "FORMAT_DATE('%y-%-m-%S', x)",
                "duckdb": "STRFTIME(x, '%y-%-m-%S')",
                "postgres": "TO_CHAR(x, 'YY-FMMM-SS')",
                "presto": "DATE_FORMAT(x, '%y-%c-%s')",
                "spark": "DATE_FORMAT(x, 'yy-M-ss')",
            },
        )

        self.validate_all(
            "SHA1(x)",
            write={
                "duckdb": "SHA1(x)",
                "": "SHA(x)",
            },
        )

        self.validate_all(
            "STRFTIME(x, '%Y-%m-%d %H:%M:%S')",
            write={
                "bigquery": "FORMAT_DATE('%F %T', x)",
                "duckdb": "STRFTIME(x, '%Y-%m-%d %H:%M:%S')",
                "presto": "DATE_FORMAT(x, '%Y-%m-%d %T')",
                "hive": "DATE_FORMAT(x, 'yyyy-MM-dd HH:mm:ss')",
            },
        )
        self.validate_all(
            "STRPTIME(x, '%y-%-m')",
            write={
                "bigquery": "PARSE_TIMESTAMP('%y-%-m', x)",
                "duckdb": "STRPTIME(x, '%y-%-m')",
                "presto": "DATE_PARSE(x, '%y-%c')",
                "hive": "CAST(FROM_UNIXTIME(UNIX_TIMESTAMP(x, 'yy-M')) AS TIMESTAMP)",
                "spark": "TO_TIMESTAMP(x, 'yy-M')",
            },
        )
        self.validate_all(
            "TO_TIMESTAMP(x)",
            write={
                "bigquery": "TIMESTAMP_SECONDS(x)",
                "duckdb": "TO_TIMESTAMP(x)",
                "presto": "FROM_UNIXTIME(x)",
                "hive": "FROM_UNIXTIME(x)",
            },
        )
        self.validate_all(
            "STRPTIME(x, '%-m/%-d/%y %-I:%M %p')",
            write={
                "bigquery": "PARSE_TIMESTAMP('%-m/%e/%y %-I:%M %p', x)",
                "duckdb": "STRPTIME(x, '%-m/%-d/%y %-I:%M %p')",
                "presto": "DATE_PARSE(x, '%c/%e/%y %l:%i %p')",
                "hive": "CAST(FROM_UNIXTIME(UNIX_TIMESTAMP(x, 'M/d/yy h:m a')) AS TIMESTAMP)",
                "spark": "TO_TIMESTAMP(x, 'M/d/yy h:m a')",
            },
        )
        self.validate_all(
            "CAST(start AS TIMESTAMPTZ) AT TIME ZONE 'America/New_York'",
            read={
                "snowflake": "CONVERT_TIMEZONE('America/New_York', CAST(start AS TIMESTAMPTZ))",
            },
            write={
                "bigquery": "TIMESTAMP(DATETIME(CAST(start AS TIMESTAMP), 'America/New_York'))",
                "duckdb": "CAST(start AS TIMESTAMPTZ) AT TIME ZONE 'America/New_York'",
                "snowflake": "CONVERT_TIMEZONE('America/New_York', CAST(start AS TIMESTAMPTZ))",
            },
        )

        self.validate_all(
            "SELECT TIMESTAMP 'foo'",
            write={
                "duckdb": "SELECT CAST('foo' AS TIMESTAMP)",
                "hive": "SELECT CAST('foo' AS TIMESTAMP)",
                "spark2": "SELECT CAST('foo' AS TIMESTAMP)",
                "spark": "SELECT CAST('foo' AS TIMESTAMP_NTZ)",
                "postgres": "SELECT CAST('foo' AS TIMESTAMP)",
                "mysql": "SELECT CAST('foo' AS DATETIME)",
                "clickhouse": "SELECT CAST('foo' AS Nullable(DateTime))",
                "databricks": "SELECT CAST('foo' AS TIMESTAMP_NTZ)",
                "snowflake": "SELECT CAST('foo' AS TIMESTAMPNTZ)",
                "redshift": "SELECT CAST('foo' AS TIMESTAMP)",
                "tsql": "SELECT CAST('foo' AS DATETIME2)",
                "presto": "SELECT CAST('foo' AS TIMESTAMP)",
                "trino": "SELECT CAST('foo' AS TIMESTAMP)",
                "oracle": "SELECT CAST('foo' AS TIMESTAMP)",
                "bigquery": "SELECT CAST('foo' AS DATETIME)",
                "starrocks": "SELECT CAST('foo' AS DATETIME)",
            },
        )

    def test_sample(self):
        self.validate_identity(
            "SELECT * FROM tbl USING SAMPLE 5",
            "SELECT * FROM tbl USING SAMPLE RESERVOIR (5 ROWS)",
        )
        self.validate_identity(
            "SELECT * FROM tbl USING SAMPLE 10%",
            "SELECT * FROM tbl USING SAMPLE SYSTEM (10 PERCENT)",
        )
        self.validate_identity(
            "SELECT * FROM tbl USING SAMPLE 10 PERCENT (bernoulli)",
            "SELECT * FROM tbl USING SAMPLE BERNOULLI (10 PERCENT)",
        )
        self.validate_identity(
            "SELECT * FROM tbl USING SAMPLE reservoir(50 ROWS) REPEATABLE (100)",
            "SELECT * FROM tbl USING SAMPLE RESERVOIR (50 ROWS) REPEATABLE (100)",
        )
        self.validate_identity(
            "SELECT * FROM tbl USING SAMPLE 10% (system, 377)",
            "SELECT * FROM tbl USING SAMPLE SYSTEM (10 PERCENT) REPEATABLE (377)",
        )
        self.validate_identity(
            "SELECT * FROM tbl TABLESAMPLE RESERVOIR(20%), tbl2 WHERE tbl.i=tbl2.i",
            "SELECT * FROM tbl TABLESAMPLE RESERVOIR (20 PERCENT), tbl2 WHERE tbl.i = tbl2.i",
        )
        self.validate_identity(
            "SELECT * FROM tbl, tbl2 WHERE tbl.i=tbl2.i USING SAMPLE RESERVOIR(20%)",
            "SELECT * FROM tbl, tbl2 WHERE tbl.i = tbl2.i USING SAMPLE RESERVOIR (20 PERCENT)",
        )
        self.validate_identity(
            "SELECT a, COUNT(*) OVER w AS c FROM tbl WHERE a > 0 GROUP BY a HAVING COUNT(*) > 0 WINDOW w AS (ORDER BY a) QUALIFY c > 0 USING SAMPLE SYSTEM (50 PERCENT) ORDER BY a LIMIT 3 OFFSET 1"
        )

        self.validate_all(
            "SELECT * FROM example TABLESAMPLE RESERVOIR (3 ROWS) REPEATABLE (82)",
            read={
                "duckdb": "SELECT * FROM example TABLESAMPLE (3) REPEATABLE (82)",
                "snowflake": "SELECT * FROM example SAMPLE (3 ROWS) SEED (82)",
            },
            write={
                "duckdb": "SELECT * FROM example TABLESAMPLE RESERVOIR (3 ROWS) REPEATABLE (82)",
            },
        )
        self.validate_all(
            "SELECT * FROM (SELECT * FROM t) AS t1 TABLESAMPLE (1 ROWS), (SELECT * FROM t) AS t2 TABLESAMPLE (2 ROWS)",
            write={
                "duckdb": "SELECT * FROM (SELECT * FROM t) AS t1 TABLESAMPLE RESERVOIR (1 ROWS), (SELECT * FROM t) AS t2 TABLESAMPLE RESERVOIR (2 ROWS)",
                "spark": "SELECT * FROM (SELECT * FROM t) TABLESAMPLE (1 ROWS) AS t1, (SELECT * FROM t) TABLESAMPLE (2 ROWS) AS t2",
            },
        )

    def test_array(self):
        self.validate_identity("ARRAY(SELECT id FROM t)")
        self.validate_identity("ARRAY((SELECT id FROM t))")
        self.validate_identity("[(SELECT id FROM t), 2]")
        for sql in (
            "SELECT [(SELECT 1)]",
            "SELECT [COALESCE((SELECT 1), 0)]",
            "SELECT ARRAY_LENGTH([(SELECT 1 FROM (SELECT 1) AS t WHERE FALSE)])",
            "SELECT ARRAY(SELECT 1 FROM (SELECT 1) AS t WHERE FALSE)",
            "SELECT ARRAY((SELECT 1 FROM (SELECT 1) AS t WHERE FALSE))",
        ):
            self.validate_all(sql, write={"bigquery": sql, "duckdb": sql})
        self.validate_identity("SELECT [{'a': (SELECT 1)}]")
        self.validate_identity("SELECT LIST_VALUE((SELECT 1))", "SELECT [(SELECT 1)]")

    def test_array_all(self):
        for array in ("[]", "[1, 2]", "[1, NULL]", "[0, NULL]", "[NULL]", "CAST(NULL AS INT[])"):
            with self.subTest(array=array):
                self.validate_all(
                    f"SELECT LIST_REDUCE(LIST_TRANSFORM({array}, LAMBDA x : x > 0), LAMBDA _a, _b : _a AND _b, TRUE)",
                    read={"": f"SELECT ARRAY_ALL({array}, x -> x > 0)"},
                )

    def test_cast(self):
        self.validate_identity("x::int[3]", "CAST(x AS INT[3])")
        self.validate_identity("CAST(x AS REAL)")
        self.validate_identity("CAST(x AS UINTEGER)")
        self.validate_identity("CAST(x AS UBIGINT)")
        self.validate_identity("CAST(x AS USMALLINT)")
        self.validate_identity("CAST(x AS UTINYINT)")
        self.validate_identity("CAST(x AS TEXT)")
        self.validate_identity("CAST(x AS INT128)")
        self.validate_identity("CAST(x AS DOUBLE)")
        self.validate_identity("CAST(x AS DECIMAL(15, 4))")
        self.validate_identity("CAST(x AS STRUCT(number BIGINT))")
        self.validate_identity("CAST(x AS INT64)", "CAST(x AS BIGINT)")
        self.validate_identity("CAST(x AS INT32)", "CAST(x AS INT)")
        self.validate_identity("CAST(x AS INT16)", "CAST(x AS SMALLINT)")
        self.validate_identity("CAST(x AS INT8)", "CAST(x AS BIGINT)")
        self.validate_identity("CAST(x AS NUMERIC(1, 2))", "CAST(x AS DECIMAL(1, 2))")
        self.validate_identity("CAST(x AS HUGEINT)", "CAST(x AS INT128)")
        self.validate_identity("CAST(x AS UHUGEINT)", "CAST(x AS UINT128)")
        self.validate_identity("CAST(x AS CHAR)", "CAST(x AS TEXT)")
        self.validate_identity("CAST(x AS BPCHAR)", "CAST(x AS TEXT)")
        self.validate_identity("CAST(x AS STRING)", "CAST(x AS TEXT)")
        self.validate_identity("CAST(x AS VARCHAR)", "CAST(x AS TEXT)")
        self.validate_identity("CAST(x AS INT1)", "CAST(x AS TINYINT)")
        self.validate_identity("CAST(x AS FLOAT4)", "CAST(x AS REAL)")
        self.validate_identity("CAST(x AS FLOAT)", "CAST(x AS REAL)")
        self.validate_identity("CAST(x AS INT4)", "CAST(x AS INT)")
        self.validate_identity("CAST(x AS INTEGER)", "CAST(x AS INT)")
        self.validate_identity("CAST(x AS SIGNED)", "CAST(x AS INT)")
        self.validate_identity("CAST(x AS BLOB)", "CAST(x AS BLOB)")
        self.validate_identity("CAST(x AS BYTEA)", "CAST(x AS BLOB)")
        self.validate_identity("CAST(x AS BINARY)", "CAST(x AS BLOB)")
        self.validate_identity("CAST(x AS VARBINARY)", "CAST(x AS BLOB)")
        self.validate_identity("CAST(x AS LOGICAL)", "CAST(x AS BOOLEAN)")
        self.validate_identity("""CAST({'i': 1, 's': 'foo'} AS STRUCT("s" TEXT, "i" INT))""")
        self.validate_identity(
            "CAST(ROW(1, ROW(1)) AS STRUCT(number BIGINT, row STRUCT(number BIGINT)))"
        )
        self.validate_identity(
            "123::CHARACTER VARYING",
            "CAST(123 AS TEXT)",
        )
        self.validate_identity(
            "CAST([[STRUCT_PACK(a := 1)]] AS STRUCT(a BIGINT)[][])",
            "CAST([[{'a': 1}]] AS STRUCT(a BIGINT)[][])",
        )
        self.validate_identity(
            "CAST([STRUCT_PACK(a := 1)] AS STRUCT(a BIGINT)[])",
            "CAST([{'a': 1}] AS STRUCT(a BIGINT)[])",
        )
        self.validate_identity(
            "STRUCT_PACK(a := 'b')::json",
            "CAST({'a': 'b'} AS JSON)",
        )
        self.validate_identity(
            "STRUCT_PACK(a := 'b')::STRUCT(a TEXT)",
            "CAST({'a': 'b'} AS STRUCT(a TEXT))",
        )

        self.validate_all(
            "SELECT CAST('a' AS TEXT), CAST('b' AS TEXT), CAST('c' AS BLOB)",
            read={
                "tsql": "SELECT CAST('a' AS VARCHAR(MAX)), CAST('b' AS NVARCHAR(max)), CAST('c' AS VARBINARY(MAX))",
            },
        )
        self.validate_all(
            "CAST(x AS TIME)",
            read={
                "duckdb": "CAST(x AS TIME)",
                "presto": "CAST(x AS TIME(6))",
            },
        )
        self.validate_all(
            "SELECT CAST('2020-01-01 12:05:01' AS TIMESTAMP)",
            read={
                "duckdb": "SELECT CAST('2020-01-01 12:05:01' AS TIMESTAMP)",
                "snowflake": "SELECT CAST('2020-01-01 12:05:01' AS TIMESTAMPNTZ)",
            },
        )
        self.validate_all(
            "SELECT CAST('2020-01-01' AS DATE) + INTERVAL (day_offset) DAY FROM t",
            read={
                "duckdb": "SELECT CAST('2020-01-01' AS DATE) + INTERVAL (day_offset) DAY FROM t",
                "mysql": "SELECT DATE '2020-01-01' + INTERVAL day_offset DAY FROM t",
            },
        )
        self.validate_all(
            "SELECT CAST('09:05:03' AS TIME) + INTERVAL 2 HOUR",
            read={
                "snowflake": "SELECT TIMEADD(HOUR, 2, TO_TIME('09:05:03'))",
            },
            write={
                "duckdb": "SELECT CAST('09:05:03' AS TIME) + INTERVAL '2' HOUR",
                "snowflake": "SELECT CAST('09:05:03' AS TIME) + INTERVAL '2 HOUR'",
            },
        )
        self.validate_all(
            "CAST(x AS VARCHAR(5))",
            write={
                "duckdb": "CAST(x AS TEXT)",
                "postgres": "CAST(x AS TEXT)",
            },
        )
        self.validate_all(
            "CAST(x AS DECIMAL(38, 0))",
            read={
                "snowflake": "CAST(x AS NUMBER)",
                "duckdb": "CAST(x AS DECIMAL(38, 0))",
            },
            write={
                "snowflake": "CAST(x AS DECIMAL(38, 0))",
            },
        )
        self.validate_all(
            "CAST(x AS NUMERIC)",
            write={
                "duckdb": "CAST(x AS DECIMAL(18, 3))",
                "postgres": "CAST(x AS DECIMAL(18, 3))",
            },
        )
        self.validate_all(
            "CAST(x AS DECIMAL)",
            write={
                "duckdb": "CAST(x AS DECIMAL(18, 3))",
                "postgres": "CAST(x AS DECIMAL(18, 3))",
            },
        )
        self.validate_all(
            "CAST(x AS BIT)",
            read={
                "duckdb": "CAST(x AS BITSTRING)",
            },
            write={
                "duckdb": "CAST(x AS BIT)",
                "tsql": "CAST(x AS BIT)",
            },
        )
        self.validate_all(
            "cast([[1]] as int[][])",
            write={
                "duckdb": "CAST([[1]] AS INT[][])",
                "spark": "CAST(ARRAY(ARRAY(1)) AS ARRAY<ARRAY<INT>>)",
            },
        )
        self.validate_all(
            "CAST(x AS DATE) + INTERVAL (7 * -1) DAY",
            read={
                "spark": "DATE_SUB(x, 7)",
            },
        )
        self.validate_all(
            "TRY_CAST(1 AS DOUBLE)",
            read={
                "hive": "1d",
                "spark": "1d",
            },
        )
        self.validate_all(
            "CAST(x AS DATE)",
            write={
                "duckdb": "CAST(x AS DATE)",
                "": "CAST(x AS DATE)",
            },
        )
        self.validate_all(
            "COL::BIGINT[]",
            write={
                "duckdb": "CAST(COL AS BIGINT[])",
                "presto": "CAST(COL AS ARRAY(BIGINT))",
                "hive": "CAST(COL AS ARRAY<BIGINT>)",
                "spark": "CAST(COL AS ARRAY<BIGINT>)",
                "postgres": "CAST(COL AS BIGINT[])",
                "snowflake": "CAST(COL AS ARRAY(BIGINT))",
            },
        )

        self.validate_identity("SELECT x::INT[3][3]", "SELECT CAST(x AS INT[3][3])")
        self.validate_identity(
            """SELECT ARRAY[[[1]]]::INT[1][1][1]""",
            """SELECT CAST([[[1]]] AS INT[1][1][1])""",
        )

    def test_encode_decode(self):
        self.validate_all(
            "ENCODE(x)",
            read={
                "spark": "ENCODE(x, 'utf-8')",
                "presto": "TO_UTF8(x)",
            },
            write={
                "duckdb": "ENCODE(x)",
                "spark": "ENCODE(x, 'utf-8')",
                "presto": "TO_UTF8(x)",
            },
        )
        self.validate_all(
            "DECODE(x)",
            read={
                "spark": "DECODE(x, 'utf-8')",
                "presto": "FROM_UTF8(x)",
            },
            write={
                "duckdb": "DECODE(x)",
                "spark": "DECODE(x, 'utf-8')",
                "presto": "FROM_UTF8(x)",
            },
        )
        self.validate_all(
            "DECODE(x)",
            read={
                "presto": "FROM_UTF8(x, y)",
            },
        )

    def test_sha(self):
        # Round-trip: DuckDB SHA1 should not add unnecessary casts
        self.validate_identity("SHA1('foo')")
        self.validate_identity("SHA1(x)")
        self.validate_identity("SHA256('foo')")
        self.validate_identity("SHA256(x)")

    def test_rename_table(self):
        self.validate_all(
            "ALTER TABLE db.t1 RENAME TO db.t2",
            write={
                "snowflake": "ALTER TABLE db.t1 RENAME TO db.t2",
                "duckdb": "ALTER TABLE db.t1 RENAME TO t2",
                "tsql": "EXEC sp_rename 'db.t1', 't2'",
            },
        )
        self.validate_all(
            'ALTER TABLE "db"."t1" RENAME TO "db"."t2"',
            write={
                "snowflake": 'ALTER TABLE "db"."t1" RENAME TO "db"."t2"',
                "duckdb": 'ALTER TABLE "db"."t1" RENAME TO "t2"',
                "tsql": "EXEC sp_rename '[db].[t1]', 't2'",
            },
        )

    def test_timestamp_from_parts(self):
        for source, target, dtype in (
            (
                "SELECT TIMESTAMP_FROM_PARTS(2019, 1, 10, 2, 3, 4, 0, 'America/Los_Angeles')",
                "SELECT MAKE_TIMESTAMP(2019, 1, 10, 2, 3, 4 + (0 / 1000000000.0)) AT TIME ZONE 'America/Los_Angeles'",
                exp.DType.TIMESTAMPTZ,
            ),
            (
                "SELECT TIMESTAMP_FROM_PARTS(2019, 7, 10, 2, 3, 4, 123456000, 'America/Los_Angeles')",
                "SELECT MAKE_TIMESTAMP(2019, 7, 10, 2, 3, 4 + (123456000 / 1000000000.0)) AT TIME ZONE 'America/Los_Angeles'",
                exp.DType.TIMESTAMPTZ,
            ),
            (
                "SELECT TIMESTAMP_FROM_PARTS(2019, 1, 10, 2, 3, 4, ns, tz) FROM (VALUES (123456000, 'America/Los_Angeles'), (NULL, 'UTC'), (0, NULL)) AS t(ns, tz)",
                "SELECT MAKE_TIMESTAMP(2019, 1, 10, 2, 3, 4 + (ns / 1000000000.0)) AT TIME ZONE tz FROM (VALUES (123456000, 'America/Los_Angeles'), (NULL, 'UTC'), (0, NULL)) AS t(ns, tz)",
                exp.DType.TIMESTAMPTZ,
            ),
            (
                "SELECT TIMESTAMP_FROM_PARTS(2019, 1, 10, 2, 3, 4, 123456000)",
                "SELECT MAKE_TIMESTAMP(2019, 1, 10, 2, 3, 4 + (123456000 / 1000000000.0))",
                exp.DType.TIMESTAMP,
            ),
        ):
            with self.subTest(source=source):
                self.validate_all(target, read={"snowflake": source}, write={"duckdb": target})
                for dialect, sql in (("snowflake", source), ("duckdb", target)):
                    expression = annotate_types(parse_one(sql, read=dialect), dialect=dialect)
                    self.assertEqual(expression.selects[0].type, exp.DataType.build(dtype))

    def test_timestamps_with_time_zone_precision(self):
        for timestamp_type in ("TIMESTAMP_TZ", "TIMESTAMP_LTZ"):
            for precision in ("", "(0)", "(3)", "(6)", "(9)"):
                self.validate_all(
                    "CREATE TABLE table1 (ts TIMESTAMPTZ)",
                    read={
                        "snowflake": f"CREATE TABLE table1 (ts {timestamp_type}{precision})",
                    },
                )
                self.validate_all(
                    "SELECT CAST(NULL AS TIMESTAMPTZ)",
                    read={
                        "snowflake": f"SELECT CAST(NULL AS {timestamp_type}{precision})",
                    },
                )

    def test_timestamps_with_units(self):
        self.validate_all(
            "SELECT w::TIMESTAMP_S, x::TIMESTAMP_MS, y::TIMESTAMP_US, z::TIMESTAMP_NS",
            write={
                "duckdb": "SELECT CAST(w AS TIMESTAMP_S), CAST(x AS TIMESTAMP_MS), CAST(y AS TIMESTAMP), CAST(z AS TIMESTAMP_NS)",
            },
        )

    def test_isnan(self):
        self.validate_all(
            "ISNAN(x)",
            read={"bigquery": "IS_NAN(x)"},
            write={"bigquery": "IS_NAN(x)", "duckdb": "ISNAN(x)"},
        )

    def test_isinf(self):
        self.validate_all(
            "ISINF(x)",
            read={"bigquery": "IS_INF(x)"},
            write={"bigquery": "IS_INF(x)", "duckdb": "ISINF(x)"},
        )

    def test_parameter_token(self):
        self.validate_identity("SELECT $foo,$bar", "SELECT $foo, $bar")
        self.validate_all(
            "SELECT $foo",
            read={"bigquery": "SELECT @foo"},
            write={"bigquery": "SELECT @foo", "duckdb": "SELECT $foo"},
        )

    def test_iceberg_property_no_warning(self):
        expression = parse_one("CREATE ICEBERG TABLE t (a INT)", dialect="snowflake")

        with mock.patch("sqlglot.generator.logger.warning") as warning:
            self.assertEqual(expression.sql(dialect="duckdb"), "CREATE TABLE t (a INT)")
            warning.assert_not_called()

    def test_non_iceberg_property_still_warns(self):
        expression = parse_one("CREATE TRANSIENT TABLE t (a INT)", dialect="snowflake")

        with self.assertLogs(generator_logger) as cm:
            self.assertEqual(expression.sql(dialect="duckdb"), "CREATE TABLE t (a INT)")

        self.assertEqual(
            str(cm.output[0]), "WARNING:sqlglot:Unsupported property transientproperty"
        )

    def test_ignore_nulls(self):
        # Note that DuckDB differentiates window functions (e.g. LEAD, LAG) from aggregate functions (e.g. SUM)
        from sqlglot.dialects.duckdb import DuckDB

        agg_funcs = (exp.Sum, exp.Max, exp.Min)

        for func_type in DuckDB.Generator.IGNORE_RESPECT_NULLS_WINDOW_FUNCTIONS + agg_funcs:
            func = func_type(this=exp.to_identifier("col"))
            ignore_null = exp.IgnoreNulls(this=func)
            windowed_ignore_null = exp.Window(this=ignore_null)

            if func_type in DuckDB.Generator.IGNORE_RESPECT_NULLS_WINDOW_FUNCTIONS:
                self.assertIn("IGNORE NULLS", windowed_ignore_null.sql("duckdb"))
            else:
                with self.assertLogs(generator_logger) as cm:
                    self.assertEqual(ignore_null.sql("duckdb"), func.sql("duckdb"))
                    self.assertNotIn("IGNORE NULLS", windowed_ignore_null.sql("duckdb"))

                self.assertEqual(
                    str(cm.output[0]),
                    "WARNING:sqlglot:IGNORE NULLS is not supported for non-window functions.",
                )

    def test_attach_detach(self):
        # ATTACH
        self.validate_identity("ATTACH 'file.db'")
        self.validate_identity("ATTACH ':memory:' AS db_alias")
        self.validate_identity("ATTACH IF NOT EXISTS 'file.db' AS db_alias")
        self.validate_identity("ATTACH 'file.db' AS db_alias (READ_ONLY)")
        self.validate_identity("ATTACH 'file.db' (READ_ONLY FALSE, TYPE sqlite)")
        self.validate_identity("ATTACH 'file.db' (TYPE POSTGRES, SCHEMA 'public')")

        self.validate_identity("ATTACH DATABASE 'file.db'", "ATTACH 'file.db'")

        # DETACH
        self.validate_identity("DETACH new_database")

        # when 'if exists' is set, the syntax is DETACH DATABASE, not DETACH
        # ref: https://duckdb.org/docs/stable/sql/statements/attach.html#detach-syntax
        self.validate_identity("DETACH IF EXISTS file", "DETACH DATABASE IF EXISTS file")
        self.validate_identity("DETACH DATABASE IF EXISTS file", "DETACH DATABASE IF EXISTS file")

        self.validate_identity("DETACH DATABASE db", "DETACH db")

    def test_pivot_source_qualifiers(self):
        source = (
            "SELECT s.region, s.amount FROM (VALUES ('east', 2), ('west', 5)) AS s(region, amount) "
            "JOIN (VALUES ('east')) AS r(region) ON s.region = r.region"
        )
        self.validate_identity(
            f"PIVOT ({source}) ON s.region USING SUM(s.amount)",
            f"PIVOT ({source}) ON region USING SUM(amount)",
        )
        self.validate_identity(f"WITH sales AS ({source}) PIVOT sales ON region USING SUM(amount)")

    def test_simplified_pivot_unpivot(self):
        self.validate_identity("PIVOT Cities ON Year USING SUM(Population)")
        self.validate_identity("PIVOT Cities ON Year USING FIRST(Population)")
        self.validate_identity("PIVOT Cities ON Year USING SUM(Population) GROUP BY Country")
        self.validate_identity("PIVOT Cities ON Country, Name USING SUM(Population)")
        self.validate_identity("PIVOT Cities ON Country || '_' || Name USING SUM(Population)")
        self.validate_identity("PIVOT Cities ON Year USING SUM(Population) GROUP BY Country, Name")

        self.validate_identity("UNPIVOT (SELECT 1 AS col1, 2 AS col2) ON foo, bar")
        self.validate_identity(
            "UNPIVOT monthly_sales ON jan, feb, mar, apr, may, jun INTO NAME month VALUE sales"
        )
        self.validate_identity(
            "UNPIVOT monthly_sales ON COLUMNS(* EXCLUDE (empid, dept)) INTO NAME month VALUE sales"
        )
        self.validate_identity(
            "UNPIVOT monthly_sales ON (jan, feb, mar) AS q1, (apr, may, jun) AS q2 INTO NAME quarter VALUE month_1_sales, month_2_sales, month_3_sales"
        )
        self.validate_identity(
            "WITH unpivot_alias AS (UNPIVOT monthly_sales ON COLUMNS(* EXCLUDE (empid, dept)) INTO NAME month VALUE sales) SELECT * FROM unpivot_alias"
        )
        self.validate_identity(
            "SELECT * FROM (UNPIVOT monthly_sales ON COLUMNS(* EXCLUDE (empid, dept)) INTO NAME month VALUE sales) AS unpivot_alias"
        )
        self.validate_identity(
            "WITH cities(country, name, year, population) AS (SELECT 'NL', 'Amsterdam', 2000, 1005 UNION ALL SELECT 'US', 'Seattle', 2020, 738) PIVOT cities ON year USING SUM(population)"
        )

    def test_from_first_with_parentheses(self):
        self.validate_identity(
            "CREATE TABLE t1 AS (FROM t2 SELECT foo1, foo2)",
            "CREATE TABLE t1 AS (SELECT foo1, foo2 FROM t2)",
        )
        self.validate_identity(
            "FROM (FROM t1 SELECT foo1, foo2)",
            "SELECT * FROM (SELECT foo1, foo2 FROM t1)",
        )
        self.validate_identity(
            "FROM (FROM t1 SELECT foo1 UNION ALL SELECT foo2 FROM t2)",
            "SELECT * FROM (SELECT foo1 FROM t1 UNION ALL SELECT foo2 FROM t2)",
        )
        self.validate_identity(
            "WITH t1 AS (FROM (FROM t2 SELECT foo1, foo2)) FROM t1",
            "WITH t1 AS (SELECT * FROM (SELECT foo1, foo2 FROM t2)) SELECT * FROM t1",
        )
        self.validate_identity(
            "FROM (FROM t1 LEFT JOIN t2 USING (id) SELECT *)",
            "SELECT * FROM (SELECT * FROM t1 LEFT JOIN t2 USING (id))",
        )
        self.validate_identity(
            "PIVOT (FROM tbl_1 LEFT JOIN tbl_2 USING (id) SELECT *) ON col_1 USING SUM(col_2)",
            "PIVOT (SELECT * FROM tbl_1 LEFT JOIN tbl_2 USING (id)) ON col_1 USING SUM(col_2)",
        )

    def test_analyze(self):
        self.validate_identity("ANALYZE")

    def test_prefix_aliases(self):
        # https://duckdb.org/2025/02/25/prefix-aliases-in-sql.html
        self.validate_identity(
            "SELECT foo: 1",
            "SELECT 1 AS foo",
        )
        self.validate_identity(
            "SELECT foo: bar",
            "SELECT bar AS foo",
        )
        self.validate_identity(
            "SELECT foo: t.col FROM t",
            "SELECT t.col AS foo FROM t",
        )
        self.validate_identity(
            'SELECT "foo" /* bla */: 1',
            'SELECT 1 AS "foo" /* bla */',
        )
        self.validate_identity(
            'SELECT "foo": 1 /* bla */',
            'SELECT 1 AS "foo" /* bla */',
        )
        self.validate_identity(
            'SELECT "foo": /* bla */ 1',
            'SELECT 1 AS "foo" /* bla */',
        )
        self.validate_identity(
            'SELECT "foo": /* bla */ 1 /* foo */',
            'SELECT 1 AS "foo" /* bla */ /* foo */',
        )
        self.validate_identity(
            'SELECT "foo": 1',
            'SELECT 1 AS "foo"',
        )
        self.validate_identity(
            "SELECT foo: 1, bar: 2, baz: 3",
            "SELECT 1 AS foo, 2 AS bar, 3 AS baz",
        )
        self.validate_identity(
            "SELECT e: 1 + 2, f: len('asdf'), s: (SELECT 42)",
            "SELECT 1 + 2 AS e, LENGTH('asdf') AS f, (SELECT 42) AS s",
        )
        self.validate_identity(
            "SELECT * FROM foo: bar",
            "SELECT * FROM bar AS foo",
        )
        self.validate_identity(
            "SELECT * FROM foo: c.db.tbl",
            "SELECT * FROM c.db.tbl AS foo",
        )
        self.validate_identity(
            "SELECT * FROM foo /* bla */: bar",
            "SELECT * FROM bar AS foo /* bla */",
        )
        self.validate_identity(
            "SELECT * FROM foo /* bla */: bar /* baz */",
            "SELECT * FROM bar AS foo /* bla */ /* baz */",
        )
        self.validate_identity(
            "SELECT * FROM foo /* bla */: /* baz */ bar /* boo */",
            "SELECT * FROM bar AS foo /* bla */ /* baz */ /* boo */",
        )
        self.validate_identity(
            "SELECT * FROM r: range(10), v: (VALUES (42)), s: (FROM range(10))",
            "SELECT * FROM RANGE(0, 10) AS r, (VALUES (42)) AS v, (SELECT * FROM RANGE(0, 10)) AS s",
        )
        self.validate_identity(
            """
            SELECT
                l_returnflag,
                l_linestatus,
                sum_qty:        sum(l_quantity),
                sum_base_price: sum(l_extendedprice),
                sum_disc_price: sum(l_extendedprice * (1-l_discount)),
                sum_charge:     sum(l_extendedprice * (1-l_discount) * (1+l_tax)),
                avg_qty:        avg(l_quantity),
                avg_price:      avg(l_extendedprice),
                avg_disc:       avg(l_discount),
                count_order:    count(*)
            """,
            "SELECT l_returnflag, l_linestatus, SUM(l_quantity) AS sum_qty, SUM(l_extendedprice) AS sum_base_price, SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price, SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge, AVG(l_quantity) AS avg_qty, AVG(l_extendedprice) AS avg_price, AVG(l_discount) AS avg_disc, COUNT(*) AS count_order",
        )

    def test_at_sign_to_abs(self):
        self.validate_identity(
            "SELECT @col FROM t",
            "SELECT ABS(col) FROM t",
        )
        self.validate_identity(
            "SELECT @col + 1 FROM t",
            "SELECT ABS(col + 1) FROM t",
        )
        self.validate_identity(
            "SELECT (@col) + 1 FROM t",
            "SELECT (ABS(col)) + 1 FROM t",
        )
        self.validate_identity(
            "SELECT @(-1)",
            "SELECT ABS((-1))",
        )
        self.validate_identity(
            "SELECT @(-1) + 1",
            "SELECT ABS((-1) + 1)",
        )
        self.validate_identity(
            "SELECT (@-1) + 1",
            "SELECT (ABS(-1)) + 1",
        )

    def test_show_tables(self):
        self.validate_identity("SHOW TABLES").assert_is(exp.Show)
        self.validate_identity("SHOW TABLES FROM my_schema").assert_is(exp.Show)
        self.validate_identity("SHOW TABLES FROM my_database").assert_is(exp.Show)
        self.validate_identity("SHOW TABLES FROM my_database.my_schema").assert_is(exp.Show)
        self.validate_identity("SHOW ALL TABLES").assert_is(exp.Show)

    def test_dayofweek(self):
        self.validate_all(
            "(DAYOFWEEK(CAST('2009-07-30' AS DATE)) + 1) * 2",
            read={
                "mysql": "DAYOFWEEK('2009-07-30') * 2",
                "spark": "DAYOFWEEK('2009-07-30') * 2",
                "databricks": "EXTRACT(DOW FROM '2009-07-30') * 2",
                "bigquery": "EXTRACT(DAYOFWEEK FROM DATE '2009-07-30') * 2",
            },
        )

        self.validate_all(
            "DAYOFWEEK(d) * 2",
            read={"snowflake": "DAYOFWEEK(d) * 2"},
            write={
                "duckdb": "DAYOFWEEK(d) * 2",
                "mysql": "(DAYOFWEEK(d) - 1) * 2",
                "spark": "(DAYOFWEEK(d) - 1) * 2",
                "databricks": "(DAYOFWEEK(d) - 1) * 2",
                "bigquery": "(EXTRACT(DAYOFWEEK FROM d) - 1) * 2",
                "postgres": "EXTRACT(DOW FROM d) * 2",
                "presto": "(DAY_OF_WEEK(d) % 7) * 2",
                "tsql": "(DATEPART(WEEKDAY, d) - 1) * 2",
                "snowflake": "DAYOFWEEK(d) * 2",
            },
        )

        for sql in (
            "WEEKDAY(d)",
            "EXTRACT(DAYOFWEEK FROM d)",
            "EXTRACT(DOW FROM d)",
            "EXTRACT('weekday' FROM d)",
        ):
            dayofweek = self.validate_identity(sql, "DAYOFWEEK(d)").assert_is(exp.DayOfWeek)
            self.assertTrue(dayofweek.args["zero_based"])

        self.validate_all(
            "SELECT\n  2 * (\n    DAYOFWEEK(d) + 1\n  ) /* part */ /* weekday */",
            read={"bigquery": "SELECT 2 * EXTRACT(DAYOFWEEK /* part */ FROM d) /* weekday */"},
            pretty=True,
        )
        self.validate_all(
            "SELECT 2 * DAYOFWEEK(d) /* weekday */",
            write={
                "bigquery": "SELECT\n  2 * (\n    EXTRACT(DAYOFWEEK FROM d) - 1\n  ) /* weekday */"
            },
            pretty=True,
        )

    def test_extract_date_parts(self):
        for part in ("WEEK", "WEEKOFYEAR"):
            # Both are synonyms for ISO week
            self.validate_identity(f"EXTRACT({part} FROM foo)", "EXTRACT(WEEK FROM foo)")

        for part in (
            "ISOYEAR",
            "ISODOW",
            "YEARWEEK",
            "TIMEZONE_HOUR",
            "TIMEZONE_MINUTE",
        ):
            with self.subTest(f"Testing DuckDB EXTRACT({part} FROM foo)"):
                # All of these should remain as is, they don't have synonyms
                self.validate_identity(f"EXTRACT({part} FROM foo)")

    def test_set_item(self):
        self.validate_identity("SET memory_limit = '10GB'")
        self.validate_identity("SET SESSION default_collation = 'nocase'")
        self.validate_identity("SET GLOBAL sort_order = 'desc'")
        self.validate_identity("SET VARIABLE my_var = 30")
        self.validate_identity("SET VARIABLE location_map = (SELECT foo FROM bar)")

        self.validate_identity("SET VARIABLE my_var TO 30", "SET VARIABLE my_var = 30")

        self.validate_all(
            "SET VARIABLE a = 1",
            write={
                "duckdb": "SET VARIABLE a = 1",
                "bigquery": "SET a = 1",
                "snowflake": "SET a = 1",
            },
        )

    def test_reset(self):
        self.validate_identity("RESET threads", check_command_warning=True)
        self.validate_identity("RESET memory_limit", check_command_warning=True)
        self.validate_identity("RESET default_collation", check_command_warning=True)

        # Test RESET with scope modifiers
        self.validate_identity("RESET SESSION threads", check_command_warning=True)
        self.validate_identity("RESET GLOBAL memory_limit", check_command_warning=True)
        self.validate_identity("RESET LOCAL threads", check_command_warning=True)
        self.validate_identity("RESET SESSION default_collation", check_command_warning=True)

    def test_map_struct(self):
        self.validate_identity("SELECT MAP {t.k: t.v} FROM (SELECT 'a' AS k, 10 AS v) AS t")
        self.validate_identity("MAP {1: 'a', 2: 'b'}")
        self.validate_identity("MAP {'1': 'a', '2': 'b'}")
        self.validate_identity("MAP {[1, 2]: 'a', [3, 4]: 'b'}")

    def test_defer_binding(self):
        self.validate_identity("CREATE VIEW v (a) WITH (DEFER_BINDING) AS SELECT * FROM t")
        self.validate_identity("CREATE VIEW v WITH (DEFER_BINDING = TRUE) AS SELECT * FROM t")
        self.validate_identity("CREATE VIEW v WITH (DEFER_BINDING = FALSE) AS SELECT * FROM t")
        self.validate_identity(
            'CREATE VIEW v WITH ("defer_binding") AS SELECT * FROM t',
            "CREATE VIEW v WITH (DEFER_BINDING) AS SELECT * FROM t",
        )
        self.validate_identity(
            'CREATE VIEW v WITH ("defer_binding" = TRUE) AS SELECT * FROM t',
            "CREATE VIEW v WITH (DEFER_BINDING = TRUE) AS SELECT * FROM t",
        )
        self.validate_identity(
            'CREATE VIEW v WITH ("defer_binding" = FALSE) AS SELECT * FROM t',
            "CREATE VIEW v WITH (DEFER_BINDING = FALSE) AS SELECT * FROM t",
        )

    def test_create_sequence(self):
        self.validate_identity(
            "CREATE SEQUENCE serial START 101", "CREATE SEQUENCE serial START WITH 101"
        )
        self.validate_identity("CREATE SEQUENCE serial START WITH 1 INCREMENT BY 2")
        self.validate_identity("CREATE SEQUENCE serial START WITH 99 INCREMENT BY -1 MAXVALUE 99")
        self.validate_identity("CREATE SEQUENCE serial START WITH 1 MAXVALUE 10 NO CYCLE")
        self.validate_identity("CREATE SEQUENCE serial START WITH 1 MAXVALUE 10 CYCLE")

    def test_ddl_on_conflict_unsupported(self):
        for columns, action in (
            ("x INT NOT NULL", "IGNORE"),
            ("x INT NULL", "IGNORE"),
            ("x INT PRIMARY KEY", "REPLACE"),
            ("x INT UNIQUE", "FAIL"),
            ("x INT, y INT, UNIQUE (x, y)", "FAIL"),
        ):
            with self.subTest(columns=columns):
                expression = parse_one(f"CREATE TABLE t ({columns} ON CONFLICT {action})", "sqlite")
                with self.assertRaisesRegex(UnsupportedError, "ON CONFLICT on table or column"):
                    expression.sql("duckdb", unsupported_level=ErrorLevel.RAISE)
                self.assertEqual(
                    expression.sql("duckdb", unsupported_level=ErrorLevel.IGNORE),
                    f"CREATE TABLE t ({columns})",
                )

        sql = "INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING"
        self.assertEqual(self.parse_one(sql).sql("duckdb", unsupported_level=ErrorLevel.RAISE), sql)

    def test_install(self):
        ast = self.validate_identity("INSTALL httpfs")
        ast.assert_is(exp.Install).name == "httpfs"
        assert isinstance(ast.this, exp.Identifier)

        self.validate_identity("INSTALL httpfs FROM community")
        self.validate_identity("INSTALL httpfs FROM 'https://extensions.duckdb.org'")
        self.validate_identity("FORCE INSTALL httpfs").assert_is(exp.Install).name == "httpfs"
        self.validate_identity("FORCE INSTALL httpfs FROM community")
        self.validate_identity("FORCE INSTALL httpfs FROM 'https://extensions.duckdb.org'")
        self.validate_identity("FORCE CHECKPOINT db", check_command_warning=True)

    def test_cte_using_key(self):
        self.validate_identity(
            "WITH RECURSIVE tbl(a, b) USING KEY (a) AS (SELECT a, b FROM (VALUES (1, 3), (2, 4)) AS t(a, b) UNION SELECT a + 1, b FROM tbl WHERE a < 3) SELECT * FROM tbl"
        )
        self.validate_identity(
            "WITH RECURSIVE tbl(a, b) USING KEY (a, b) AS (SELECT a, b FROM (VALUES (1, 3), (2, 4)) AS t(a, b) UNION SELECT a + 1, b FROM tbl WHERE a < 3) SELECT * FROM tbl"
        )

    def test_udf(self):
        for keyword in ("FUNCTION", "MACRO"):
            with self.subTest(f"Testing DuckDB's UDF for keyword: {keyword}"):
                self.validate_identity(f"SELECT {keyword}")

                self.validate_identity(f"CREATE {keyword} add(a, b) AS a + b")
                self.validate_identity(
                    f"CREATE {keyword} ifelse(a, b, c) AS CASE WHEN a THEN b ELSE c END"
                )

            with self.subTest(f"Testing DuckDB's table functions with keyword: {keyword}"):
                self.validate_identity(
                    f"CREATE {keyword} my_table_function(a, b) AS TABLE SELECT x, y FROM (VALUES (a, b)) AS tbl(x, y)"
                ).assert_is(exp.Create)

        self.validate_all(
            "CREATE OR REPLACE FUNCTION func(a INT, b FLOAT) AS TABLE SELECT a",
            write={
                "databricks": "CREATE OR REPLACE FUNCTION func(a INT, b FLOAT) RETURNS TABLE RETURN SELECT a",
                "duckdb": "CREATE OR REPLACE FUNCTION func(a INT, b REAL) AS TABLE SELECT a",
            },
        )

        overloaded = self.validate_identity(
            "CREATE MACRO add_x (a, b) AS a + b, (a, b, c) AS a + b + c"
        )
        overloads = overloaded.expression
        self.assertIsInstance(overloads, exp.MacroOverloads)
        self.assertEqual(len(overloads.expressions), 2)
        self.assertIsNone(overloaded.this.args.get("expressions"))

        self.validate_identity(
            "CREATE OR REPLACE MACRO foo (a) AS a, (a, b) AS a + b, (a, b, c) AS a + b + c"
        )
        self.validate_identity("CREATE MACRO foo (a TINYINT) AS a + 1, (a INT) AS a + 2")
        self.validate_identity("CREATE MACRO foo(a TINYINT) AS a = 127")
        self.validate_identity(
            "CREATE MACRO is_maximal (a TINYINT) AS a = 127, (a INT) AS a = 2147483647"
        )
        table_overloaded = self.validate_identity(
            "CREATE MACRO tbl (a) AS TABLE (SELECT a AS x), (a, b) AS TABLE (SELECT a AS x, b AS y)"
        )
        table_overloads = table_overloaded.expression
        self.assertIsInstance(table_overloads, exp.MacroOverloads)
        self.assertTrue(all(o.args.get("is_table") for o in table_overloads.expressions))

    def test_bitwise_agg(self):
        self.validate_all(
            "SELECT BIT_OR(int_value) FROM t",
            read={
                "snowflake": "SELECT BITOR_AGG(int_value) FROM t",
                "duckdb": "SELECT BIT_OR(int_value) FROM t",
            },
        )
        self.validate_all(
            "SELECT BIT_AND(int_value) FROM t",
            read={
                "snowflake": "SELECT BITAND_AGG(int_value) FROM t",
                "duckdb": "SELECT BIT_AND(int_value) FROM t",
            },
        )
        self.validate_all(
            "SELECT BIT_XOR(int_value) FROM t",
            read={
                "snowflake": "SELECT BITXOR_AGG(int_value) FROM t",
                "duckdb": "SELECT BIT_XOR(int_value) FROM t",
            },
        )
        self.validate_all(
            "SELECT BIT_OR(CAST(val AS FLOAT)) FROM t",
            write={
                "duckdb": "SELECT BIT_OR(CAST(ROUND(CAST(val AS REAL)) AS INT)) FROM t",
                "snowflake": "SELECT BITORAGG(CAST(val AS FLOAT)) FROM t",
            },
        )
        self.validate_all(
            "SELECT BIT_AND(CAST(val AS DOUBLE)) FROM t",
            write={
                "duckdb": "SELECT BIT_AND(CAST(ROUND(CAST(val AS DOUBLE)) AS INT)) FROM t",
                "snowflake": "SELECT BITANDAGG(CAST(val AS DOUBLE)) FROM t",
            },
        )
        self.validate_all(
            "SELECT BIT_OR(CAST(val AS DECIMAL(10, 2))) FROM t",
            write={
                "duckdb": "SELECT BIT_OR(CAST(CAST(val AS DECIMAL(10, 2)) AS INT)) FROM t",
                "snowflake": "SELECT BITORAGG(CAST(val AS DECIMAL(10, 2))) FROM t",
            },
        )
        self.validate_all(
            "SELECT BIT_XOR(CAST(val AS DECIMAL)) FROM t",
            write={
                "duckdb": "SELECT BIT_XOR(CAST(CAST(val AS DECIMAL(18, 3)) AS INT)) FROM t",
                "snowflake": "SELECT BITXORAGG(CAST(val AS DECIMAL(18, 3))) FROM t",
            },
        )

    def test_approx_percentile(self):
        self.validate_all(
            "SELECT APPROX_QUANTILE(a, 0.5) FROM t",
            read={
                "snowflake": "SELECT APPROX_PERCENTILE(a, 0.5) FROM t",
            },
            write={
                "duckdb": "SELECT APPROX_QUANTILE(a, 0.5) FROM t",
                "snowflake": "SELECT APPROX_PERCENTILE(a, 0.5) FROM t",
            },
        )
        for window in ("", " OVER ()", " OVER (PARTITION BY p)"):
            with self.subTest(window=window):
                expr = parse_one(
                    f"SELECT APPROX_PERCENTILE(a, 0.5){window} FROM t", read="snowflake", schema={}
                )
                self.assertEqual(
                    expr.sql("duckdb"),
                    f"SELECT CAST(APPROX_QUANTILE(a, 0.5){window} AS DOUBLE) FROM t",
                )

        for modifier in ("FILTER(WHERE a > 0)", "FILTER(WHERE a > 0) OVER (ORDER BY a)"):
            with self.subTest(modifier=modifier):
                sql = f"APPROX_QUANTILE(CAST(a AS DOUBLE), 0.5) {modifier}"
                expr = self.parse_one(f"SELECT {sql} FROM t", schema={})
                self.assertEqual(expr.sql("duckdb"), f"SELECT CAST({sql} AS DOUBLE) FROM t")

        for sql in (
            "SELECT APPROX_QUANTILE(CAST(a AS DECIMAL(10, 2)), 0.5) FROM t",
            "SELECT APPROX_QUANTILE(CAST(a AS DECIMAL(10, 2)), 0.5) OVER () FROM t",
            "SELECT APPROX_QUANTILE(a, 0.5) FROM t",
            "SELECT APPROX_QUANTILE(CAST(a AS DOUBLE), $1) FROM t",
        ):
            with self.subTest(sql):
                self.assertEqual(self.parse_one(sql, schema={}).sql("duckdb"), sql)

    def test_current_database(self):
        self.validate_all(
            "SELECT CURRENT_DATABASE()",
            read={
                "snowflake": "SELECT CURRENT_DATABASE()",
            },
            write={
                "duckdb": "SELECT CURRENT_DATABASE()",
                "snowflake": "SELECT CURRENT_DATABASE()",
            },
        )

    def test_current_schema(self):
        self.validate_all(
            "SELECT CURRENT_SCHEMA()",
            read={
                "snowflake": "SELECT CURRENT_SCHEMA()",
            },
            write={
                "duckdb": "SELECT CURRENT_SCHEMA()",
                "snowflake": "SELECT CURRENT_SCHEMA()",
            },
        )

    def test_current_schemas(self):
        self.validate_all(
            "SELECT CURRENT_SCHEMAS(TRUE)",
            read={
                "snowflake": "SELECT CURRENT_SCHEMAS()",
            },
            write={
                "duckdb": "SELECT CURRENT_SCHEMAS(TRUE)",
                "snowflake": "SELECT CURRENT_SCHEMAS()",
            },
        )

    def test_map_delete(self):
        self.validate_all(
            "SELECT MAP_FROM_ENTRIES(LIST_FILTER(MAP_ENTRIES(CAST({'a': 1, 'b': 2, 'c': 3} AS MAP(TEXT, DECIMAL(38, 0)))), LAMBDA x : NOT x.key IN ('a', 'b')))",
            read={
                "snowflake": "SELECT MAP_DELETE({'a':1,'b':2,'c':3}::MAP(VARCHAR,NUMBER),'a','b')",
            },
            write={
                "duckdb": "SELECT MAP_FROM_ENTRIES(LIST_FILTER(MAP_ENTRIES(CAST({'a': 1, 'b': 2, 'c': 3} AS MAP(TEXT, DECIMAL(38, 0)))), LAMBDA x : NOT x.key IN ('a', 'b')))",
            },
        )
        self.validate_all(
            "SELECT id, MAP_FROM_ENTRIES(LIST_FILTER(MAP_ENTRIES(attrs), LAMBDA x : NOT x.key IN (del_key1, del_key2))) AS attrs_after_delete FROM demo_maps",
            read={
                "snowflake": "SELECT id, MAP_DELETE(attrs, del_key1, del_key2) AS attrs_after_delete FROM demo_maps",
            },
            write={
                "duckdb": "SELECT id, MAP_FROM_ENTRIES(LIST_FILTER(MAP_ENTRIES(attrs), LAMBDA x : NOT x.key IN (del_key1, del_key2))) AS attrs_after_delete FROM demo_maps",
            },
        )

    def test_map_size(self):
        self.validate_all(
            "SELECT CARDINALITY(CAST({'a': 1, 'b': 2, 'c': 3} AS MAP(TEXT, DECIMAL(38, 0)))) AS map_size",
            read={
                "snowflake": "SELECT MAP_SIZE({'a':1,'b':2,'c':3}::MAP(VARCHAR,NUMBER)) AS map_size",
            },
            write={
                "duckdb": "SELECT CARDINALITY(CAST({'a': 1, 'b': 2, 'c': 3} AS MAP(TEXT, DECIMAL(38, 0)))) AS map_size",
            },
        )
        self.validate_all(
            "SELECT id, CARDINALITY(attrs) AS attr_count FROM demo_maps",
            read={
                "snowflake": "SELECT id, MAP_SIZE(attrs) AS attr_count FROM demo_maps",
            },
            write={
                "duckdb": "SELECT id, CARDINALITY(attrs) AS attr_count FROM demo_maps",
            },
        )

    def test_map_pick(self):
        sql = "SELECT MAP_PICK(t.t_map, t.t_key) FROM t"

        annotated = annotate_types(
            parse_one(sql, dialect="snowflake"),
            schema={"t": {"t_map": "MAP(VARCHAR, INT)", "t_key": "VARCHAR"}},
            dialect="snowflake",
        )
        self.assertEqual(
            annotated.sql(dialect="duckdb"),
            "SELECT MAP_FROM_ENTRIES(LIST_FILTER(MAP_ENTRIES(t.t_map), LAMBDA x : x.key IN (t.t_key))) FROM t",
        )

        annotated = annotate_types(
            parse_one(sql, dialect="snowflake"),
            schema={"t": {"t_map": "MAP(VARCHAR, INT)", "t_key": "ARRAY(VARCHAR)"}},
            dialect="snowflake",
        )
        self.assertEqual(
            annotated.sql(dialect="duckdb"),
            "SELECT MAP_FROM_ENTRIES(LIST_FILTER(MAP_ENTRIES(t.t_map), LAMBDA x : ARRAY_CONTAINS(t.t_key, x.key))) FROM t",
        )

        sql = "SELECT MAP_PICK(t.t_map, t.t_key1, t.t_key2) FROM t"

        annotated = annotate_types(
            parse_one(sql, dialect="snowflake"),
            schema={"t": {"t_map": "MAP(VARCHAR, INT)", "t_key1": "VARCHAR", "t_key2": "VARCHAR"}},
            dialect="snowflake",
        )
        self.assertEqual(
            annotated.sql(dialect="duckdb"),
            "SELECT MAP_FROM_ENTRIES(LIST_FILTER(MAP_ENTRIES(t.t_map), LAMBDA x : x.key IN (t.t_key1, t.t_key2))) FROM t",
        )

    def test_to_array(self):
        for sql in (
            "SELECT TO_ARRAY([]) AS result",
            "SELECT TO_ARRAY(ARRAY_CONSTRUCT()) AS result",
        ):
            self.validate_all("SELECT [] AS result", read={"snowflake": sql})

        self.validate_all(
            "SELECT CASE WHEN 'hello, snowman' IS NULL THEN NULL ELSE ['hello, snowman'] END AS result",
            read={
                "snowflake": "SELECT TO_ARRAY('hello, snowman') AS result",
            },
            write={
                "duckdb": "SELECT CASE WHEN 'hello, snowman' IS NULL THEN NULL ELSE ['hello, snowman'] END AS result",
            },
        )
        self.validate_all(
            "SELECT CASE WHEN 4.2 IS NULL THEN NULL ELSE [4.2] END AS result",
            read={
                "snowflake": "SELECT TO_ARRAY(4.2) AS result",
            },
            write={
                "duckdb": "SELECT CASE WHEN 4.2 IS NULL THEN NULL ELSE [4.2] END AS result",
            },
        )
        self.validate_all(
            "SELECT ['a', 'b'] AS result",
            read={
                "snowflake": "SELECT TO_ARRAY(ARRAY_CONSTRUCT('a', 'b')) AS result",
            },
            write={
                "duckdb": "SELECT ['a', 'b'] AS result",
            },
        )

    def test_safe_div(self):
        # DuckDB follows IEEE 754 for float division, so `a / 0` yields inf
        # and not NULL, and the divisor must not be wrapped to emulate
        # NULL-safe division when DuckDB is the source dialect.
        self.validate_all(
            "a / b",
            write={
                "duckdb": "a / b",
                "mysql": "a / b",
                "postgres": "CAST(a AS DOUBLE PRECISION) / b",
            },
        )

    def test_map_insert(self):
        self.validate_all(
            "SELECT MAP_CONCAT(CAST({'a': 1, 'b': 2} AS MAP(TEXT, DECIMAL(38, 0))), MAP {'c': CAST(3 AS DECIMAL(38, 0))})",
            read={
                "snowflake": "SELECT MAP_INSERT({'a':1,'b':2}::MAP(VARCHAR,NUMBER),'c',3)",
            },
            write={
                "duckdb": "SELECT MAP_CONCAT(CAST({'a': 1, 'b': 2} AS MAP(TEXT, DECIMAL(38, 0))), MAP {'c': CAST(3 AS DECIMAL(38, 0))})",
            },
        )
        self.validate_all(
            "SELECT MAP_CONCAT(CAST({'a': 1} AS MAP(TEXT, DECIMAL(38, 0))), MAP {'a': CAST(99 AS DECIMAL(38, 0))})",
            read={
                "snowflake": "SELECT MAP_INSERT({'a':1}::MAP(VARCHAR,NUMBER),'a',99,TRUE)",
            },
            write={
                "duckdb": "SELECT MAP_CONCAT(CAST({'a': 1} AS MAP(TEXT, DECIMAL(38, 0))), MAP {'a': CAST(99 AS DECIMAL(38, 0))})",
            },
        )
        self.validate_all(
            "SELECT id, MAP_CONCAT(attrs, MAP {'new_key': 'new_value'}) AS attrs_with_insert FROM demo_maps",
            read={
                "snowflake": "SELECT id, MAP_INSERT(attrs, 'new_key', 'new_value') AS attrs_with_insert FROM demo_maps",
            },
            write={
                "duckdb": "SELECT id, MAP_CONCAT(attrs, MAP {'new_key': 'new_value'}) AS attrs_with_insert FROM demo_maps",
            },
        )

        self.assertEqual(
            annotate_types(
                parse_one("SELECT MAP_INSERT(my_map, 'key', 42) FROM my_table", read="snowflake"),
                dialect="snowflake",
            ).sql("duckdb"),
            "SELECT MAP_CONCAT(my_map, MAP {'key': 42}) FROM my_table",
        )

        self.validate_all(
            "SELECT TO_VARIANT('1')",
            write={
                "duckdb": "SELECT CAST('1' AS VARIANT)",
                "snowflake": "SELECT TO_VARIANT('1')",
            },
        )

    def test_concat_ws(self):
        self.validate_identity("SELECT CONCAT_WS('-', 'a', 'b')")
        self.validate_identity("SELECT CONCAT_WS('-', ['a', NULL, 'b'])")

        for source, target in (
            (
                "CONCAT_WS('', ARRAY('a', 'b'))",
                "CONCAT_WS('', ARRAY_TO_STRING(CAST(['a', 'b'] AS TEXT[]), ''))",
            ),
            (
                "CONCAT_WS(',', ARRAY('b', 'c', 'd', 'e'))",
                "CONCAT_WS(',', ARRAY_TO_STRING(CAST(['b', 'c', 'd', 'e'] AS TEXT[]), ','))",
            ),
            (
                "CONCAT_WS('-', ARRAY('a', NULL, '', 'b'))",
                "CONCAT_WS('-', ARRAY_TO_STRING(CAST(['a', NULL, '', 'b'] AS TEXT[]), '-'))",
            ),
            (
                "CONCAT_WS('-', ARRAY())",
                "CONCAT_WS('-', ARRAY_TO_STRING(CAST([] AS TEXT[]), '-'))",
            ),
            (
                "CONCAT_WS('-', ARRAY(NULL))",
                "CONCAT_WS('-', ARRAY_TO_STRING(CAST([NULL] AS TEXT[]), '-'))",
            ),
            (
                "CONCAT_WS(NULL, ARRAY())",
                "CONCAT_WS(NULL, ARRAY_TO_STRING(CAST([] AS TEXT[]), NULL))",
            ),
            (
                "CONCAT_WS('-', ARRAY(1, 2), 'x')",
                "CONCAT_WS('-', ARRAY_TO_STRING(LIST_CONCAT(CAST([1, 2] AS TEXT[]), [CAST('x' AS TEXT)]), '-'))",
            ),
            (
                "CONCAT_WS('-', CAST(NULL AS ARRAY<STRING>))",
                "CONCAT_WS('-', ARRAY_TO_STRING(TRY_CAST(NULL AS TEXT[]), '-'))",
            ),
            (
                "CONCAT_WS(NULL, CAST(NULL AS ARRAY<STRING>))",
                "CONCAT_WS(NULL, ARRAY_TO_STRING(TRY_CAST(NULL AS TEXT[]), NULL))",
            ),
            (
                "CONCAT_WS('-', ARRAY('abc', 'def'), 'ghi')",
                "CONCAT_WS('-', ARRAY_TO_STRING(LIST_CONCAT(CAST(['abc', 'def'] AS TEXT[]), [CAST('ghi' AS TEXT)]), '-'))",
            ),
            (
                "CONCAT_WS('-', ARRAY('abc', 'def'), ARRAY('bla', 'bob'))",
                "CONCAT_WS('-', ARRAY_TO_STRING(LIST_CONCAT(CAST(['abc', 'def'] AS TEXT[]), CAST(['bla', 'bob'] AS TEXT[])), '-'))",
            ),
            (
                "CONCAT_WS('-', 'x', ARRAY(), ARRAY(NULL), CAST(NULL AS ARRAY<STRING>), NULL, 'y')",
                (
                    "CONCAT_WS('-', ARRAY_TO_STRING(LIST_CONCAT([CAST('x' AS TEXT)], CAST([] AS TEXT[]), "
                    "CAST([NULL] AS TEXT[]), TRY_CAST(NULL AS TEXT[]), [CAST(NULL AS TEXT)], [CAST('y' AS TEXT)]), '-'))"
                ),
            ),
            (
                "CONCAT_WS('-', 1, NULL, 'a')",
                "CONCAT_WS('-', 1, NULL, 'a')",
            ),
        ):
            with self.subTest(source=source):
                self.validate_all(f"SELECT {target}", read={"spark": f"SELECT {source}"})

    def test_concat_ws_typed(self):
        for a_type, b_type, expected in (
            (
                "ARRAY<STRING>",
                "STRING",
                (
                    "CONCAT_WS(t.sep, ARRAY_TO_STRING(LIST_CONCAT(CAST(t.a AS TEXT[]), "
                    "[CAST(t.b AS TEXT)]), t.sep))"
                ),
            ),
            (
                "ARRAY<STRING>",
                "ARRAY<STRING>",
                (
                    "CONCAT_WS(t.sep, ARRAY_TO_STRING(LIST_CONCAT(CAST(t.a AS TEXT[]), "
                    "CAST(t.b AS TEXT[])), t.sep))"
                ),
            ),
            (
                "ARRAY<INT>",
                "INT",
                (
                    "CONCAT_WS(t.sep, ARRAY_TO_STRING(LIST_CONCAT(CAST(t.a AS TEXT[]), "
                    "[CAST(t.b AS TEXT)]), t.sep))"
                ),
            ),
        ):
            with self.subTest(a_type=a_type, b_type=b_type):
                expression = annotate_types(
                    parse_one("SELECT CONCAT_WS(t.sep, t.a, t.b) FROM t", read="spark"),
                    schema={"t": {"sep": "STRING", "a": a_type, "b": b_type}},
                    dialect="spark",
                )
                self.assertEqual(
                    expression.sql("duckdb", unsupported_level=ErrorLevel.RAISE),
                    f"SELECT {expected} FROM t",
                )

    def test_concat_ws_unknown_types(self):
        for annotated in (False, True):
            with self.subTest(annotated=annotated):
                expression = parse_one(
                    "SELECT CONCAT_WS('-', ARRAY('a'), t.b) FROM t", read="spark"
                )
                if annotated:
                    expression = annotate_types(expression, dialect="spark")

                with self.assertLogs(generator_logger) as logs:
                    expression.sql("duckdb")
                self.assertIn("CONCAT_WS with unknown argument types", logs.output[0])

                with self.assertRaisesRegex(UnsupportedError, "unknown argument types"):
                    expression.sql("duckdb", unsupported_level=ErrorLevel.RAISE)

    def test_match_recognize(self):
        clause = "MATCH_RECOGNIZE (PARTITION BY x ORDER BY y MEASURES COUNT(*) AS n PATTERN (A+) DEFINE A AS y > 0)"

        self.validate_identity(f"SELECT * FROM a AS o {clause} m JOIN b ON m.x = b.z")
        self.validate_identity(f"SELECT * FROM (SELECT x, y FROM a WHERE y > 1) AS s {clause} m")
        self.validate_identity(f"SELECT * FROM a JOIN (b {clause} m) ON a.x = m.x")
        self.validate_identity(f"SELECT * FROM a {clause} m(k)")
        self.validate_identity(
            "SELECT * FROM a MATCH_RECOGNIZE (PARTITION BY x ORDER BY y MEASURES FINAL LAST(S.y) AS l, CLASSIFIER() AS c ALL ROWS PER MATCH SHOW EMPTY MATCHES AFTER MATCH SKIP TO LAST B PATTERN (A B+) SUBSET S = (A, B) DEFINE B AS y > PREV(y))"
        )

        expression = self.validate_identity(f"SELECT * FROM c JOIN a ON c.p = a.x {clause} m")
        match = expression.args["from_"].this
        self.assertIsInstance(match, exp.MatchRecognize)
        self.assertEqual(match.this.name, "c")
        self.assertEqual(match.this.args["joins"][0].this.name, "a")

        expression = self.validate_identity(f"SELECT * FROM b, c JOIN a ON c.p = a.x {clause} m")
        match = expression.args["joins"][0].this
        self.assertIsInstance(match, exp.MatchRecognize)
        self.assertEqual(match.this.name, "c")
        self.assertEqual(match.this.args["joins"][0].this.name, "a")

        expression = self.validate_identity(f"SELECT * FROM c, a {clause} m")
        match = expression.args["joins"][0].this
        self.assertIsInstance(match, exp.MatchRecognize)
        self.assertEqual(match.this.name, "a")

        self.validate_identity("SELECT match_recognize FROM t WHERE match_recognize > 0")
        self.validate_identity("SELECT 1 match_recognize", "SELECT 1 AS match_recognize")
        self.validate_identity(
            "WITH match_recognize AS (SELECT 1 AS a) SELECT a FROM match_recognize"
        )

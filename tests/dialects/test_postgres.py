from sqlglot import ErrorLevel, ParseError, TokenError, UnsupportedError, exp, parse_one, transpile
from sqlglot.generator import logger as generator_logger
from sqlglot.optimizer import optimize
from sqlglot.optimizer.annotate_types import annotate_types
from sqlglot.optimizer.simplify import simplify
from tests.dialects.test_dialect import Validator


class TestPostgres(Validator):
    maxDiff = None
    dialect = "postgres"

    def test_every(self):
        self.validate_all(
            "SELECT EVERY(TRUE)",
            write={"postgres": "SELECT BOOL_AND(TRUE)", "doris": "SELECT MIN(TRUE)"},
        )
        for dialect, kind in (
            ("materialize", exp.Anonymous),
            ("redshift", exp.LogicalAnd),
            ("risingwave", exp.Anonymous),
        ):
            with self.subTest(dialect=dialect):
                self.assertIsInstance(parse_one("EVERY(TRUE)", read=dialect), kind)

    def test_string_agg_spark_versions(self):
        for ordering, null_key, sort_direction in (
            ("ASC NULLS FIRST", "", ""),
            ("ASC NULLS LAST", "y IS NULL, ", ""),
            ("DESC NULLS FIRST", "y IS NULL, ", ", FALSE"),
            ("DESC NULLS LAST", "", ", FALSE"),
        ):
            ordered = (
                "ARRAY_JOIN(NULLIF(SORT_ARRAY(COLLECT_LIST(IF(x IS NULL, NULL, "
                f"STRUCT({null_key}y AS sort_key, x AS value))){sort_direction}).value, ARRAY()), ',')"
            )
            self.validate_all(
                f"STRING_AGG(x, ',' ORDER BY y {ordering})",
                write={"spark, version=3.5": ordered, "databricks, version=16.3": ordered},
            )

        native = "LISTAGG(x, ',') WITHIN GROUP (ORDER BY y DESC NULLS FIRST)"
        self.validate_all(
            "STRING_AGG(x, ',' ORDER BY y DESC)",
            write={"spark, version=4.0": native, "databricks, version=16.4": native},
        )
        self.validate_all(
            "STRING_AGG(x, ',')",
            write={"databricks, version=15.4": "ARRAY_JOIN(NULLIF(COLLECT_LIST(x), ARRAY()), ',')"},
        )
        nullable = (
            "SELECT ARRAY_JOIN(NULLIF(SORT_ARRAY(COLLECT_LIST(IF(x IS NULL, NULL, "
            "STRUCT(y IS NULL, y AS sort_key, x AS value)))).value, ARRAY()), COALESCE(sep, '')) "
            "FROM t GROUP BY sep"
        )
        self.validate_all(
            "SELECT STRING_AGG(x, sep ORDER BY y) FROM t GROUP BY sep",
            write={"spark, version=3.5": nullable, "databricks, version=16.3": nullable},
        )
        for sql in (
            "STRING_AGG(x, ',' ORDER BY y, z DESC)",
            "STRING_AGG(DISTINCT x, ',' ORDER BY x)",
            "STRING_AGG(x, ',') FILTER (WHERE ok)",
            "STRING_AGG(x, ',') OVER (PARTITION BY g)",
        ):
            self.validate_all(sql, write={"spark, version=3.5": UnsupportedError})

    def test_convert(self):
        self.validate_identity(
            "SELECT ENCODE(CONVERT(DECODE('6162', 'hex'), 'UTF8', 'UTF8'), 'hex')"
        )
        self.validate_identity(
            "SELECT CONVERT(bytes, src_encoding, dest_encoding) FROM (VALUES (DECODE('e9', 'hex'), 'LATIN1', 'UTF8')) AS t(bytes, src_encoding, dest_encoding)"
        )
        expression = self.validate_identity(
            "CONVERT(DECODE('e9', 'hex'), 'LATIN1', 'UTF8')"
        ).assert_is(exp.ConvertToCharset)
        self.assertEqual(expression.args["source"], exp.Literal.string("LATIN1"))
        self.assertEqual(expression.args["dest"], exp.Literal.string("UTF8"))
        self.assertEqual(
            annotate_types(expression, dialect="postgres").type, exp.DataType.build("VARBINARY")
        )

    def test_hex_md5_digest(self):
        self.validate_all(
            "SELECT UPPER(MD5(CONVERT_TO(x, 'utf-8'))) FROM t",
            read={"trino": "SELECT TO_HEX(MD5(TO_UTF8(x))) FROM t"},
        )
        self.validate_all(
            "SELECT UPPER(MD5(b)) FROM t",
            read={"trino": "SELECT TO_HEX(MD5(b)) FROM t"},
        )
        for trino, postgres in (
            ("LOWER(TO_HEX(MD5(TO_UTF8('abc'))))", "MD5(CONVERT_TO('abc', 'utf-8'))"),
            ("TO_HEX(MD5(X'00FF'))", "UPPER(MD5(DECODE('00FF', 'hex')))"),
            ("TO_HEX(MD5(X' FF'))", "UPPER(MD5(DECODE('FF', 'hex')))"),
            ("LOWER(TO_HEX(MD5(X'')))", "MD5(DECODE('', 'hex'))"),
        ):
            with self.subTest(trino=trino):
                self.validate_all(postgres, read={"trino": trino})
                typed = annotate_types(parse_one(trino, read="trino"), dialect="trino")
                self.assertEqual(typed.sql("postgres"), postgres)

    def test_hex_literals(self):
        bits = self.validate_identity("x'00F'")
        self.assertTrue(annotate_types(bits, dialect="postgres").is_type(exp.DType.BIT))
        binary = parse_one("X'00FF'", read="trino")
        self.assertTrue(annotate_types(binary, dialect="trino").is_type(exp.DType.BINARY))
        self.validate_all("DECODE('00FF', 'hex')", read={"trino": "X'00FF'"})
        self.validate_identity("0xFF", "255")
        self.validate_identity("0x_FF", "255")

    def test_generate_series_steps(self):
        for sql in (
            "SELECT COUNT(*) FROM GENERATE_SERIES(1, 3, '1')",
            "SELECT COUNT(*) FROM GENERATE_SERIES(1, 3, '+1')",
            "SELECT COUNT(*) FROM GENERATE_SERIES(1.0, 3.0, '0.5')",
            "SELECT COUNT(*) FROM GENERATE_SERIES(1.0, 3.0, '.5')",
            "SELECT COUNT(*) FROM GENERATE_SERIES(1.0, 3.0, '1.')",
            "SELECT COUNT(*) FROM GENERATE_SERIES(1.0, 3.0, '1e0')",
            "SELECT COUNT(*) FROM GENERATE_SERIES(3, 1, '-1')",
        ):
            with self.subTest(sql=sql):
                self.validate_identity(sql)

        for step in ("'1 month 2 days'", "'P1M2D'"):
            for prefix in ("", "INTERVAL "):
                with self.subTest(step=step, prefix=prefix):
                    self.validate_identity(
                        f"SELECT COUNT(*) FROM GENERATE_SERIES(DATE '2024-01-01', DATE '2024-03-05', {prefix}{step})",
                        f"SELECT COUNT(*) FROM GENERATE_SERIES(CAST('2024-01-01' AS DATE), CAST('2024-03-05' AS DATE), {prefix}{step})",
                    )

        for step in ("'1'", "'+1'", "'00:00:01'"):
            for prefix in ("", "INTERVAL "):
                with self.subTest(step=step, prefix=prefix):
                    self.validate_identity(
                        f"SELECT COUNT(*) FROM GENERATE_SERIES(CAST('2024-01-01 00:00:00' AS TIMESTAMP), CAST('2024-01-01 00:00:02' AS TIMESTAMP), {prefix}{step})"
                    )

        for step in ("+1 day", "  +1 day  ", "+ 1 day"):
            with self.subTest(step=step):
                self.validate_all(
                    f"SELECT * FROM GENERATE_SERIES(DATE '2024-01-01', DATE '2024-01-05', '{step}')",
                    write={
                        "postgres": "SELECT * FROM GENERATE_SERIES(CAST('2024-01-01' AS DATE), CAST('2024-01-05' AS DATE), INTERVAL '1 DAY')",
                        "duckdb": "SELECT * FROM GENERATE_SERIES(CAST('2024-01-01' AS DATE), CAST('2024-01-05' AS DATE), INTERVAL '1' DAY)",
                        "spark": "SELECT * FROM EXPLODE(SEQUENCE(CAST('2024-01-01' AS DATE), CAST('2024-01-05' AS DATE), INTERVAL '1' DAY))",
                        "databricks": "SELECT * FROM EXPLODE(SEQUENCE(CAST('2024-01-01' AS DATE), CAST('2024-01-05' AS DATE), INTERVAL '1' DAY))",
                        "trino": "SELECT * FROM UNNEST(SEQUENCE(CAST('2024-01-01' AS DATE), CAST('2024-01-05' AS DATE), INTERVAL '1' DAY))",
                    },
                )

        self.validate_all(
            "SELECT * FROM GENERATE_SERIES(TIMESTAMP '2024-01-01', TIMESTAMP '2024-01-03', '+12 hours')",
            write={
                "postgres": "SELECT * FROM GENERATE_SERIES(CAST('2024-01-01' AS TIMESTAMP), CAST('2024-01-03' AS TIMESTAMP), INTERVAL '12 HOURS')",
                "duckdb": "SELECT * FROM GENERATE_SERIES(CAST('2024-01-01' AS TIMESTAMP), CAST('2024-01-03' AS TIMESTAMP), INTERVAL '12' HOURS)",
                "spark": "SELECT * FROM EXPLODE(SEQUENCE(CAST('2024-01-01' AS TIMESTAMP), CAST('2024-01-03' AS TIMESTAMP), INTERVAL '12' HOURS))",
                "databricks": "SELECT * FROM EXPLODE(SEQUENCE(CAST('2024-01-01' AS TIMESTAMP), CAST('2024-01-03' AS TIMESTAMP), INTERVAL '12' HOURS))",
                "trino": "SELECT * FROM UNNEST(SEQUENCE(CAST('2024-01-01' AS TIMESTAMP), CAST('2024-01-03' AS TIMESTAMP), INTERVAL '12' HOUR))",
            },
        )

    def test_generate_series_decimal_steps(self):
        for step in (".5 seconds", "0.5 seconds", "+0.5 seconds"):
            with self.subTest(step=step):
                self.validate_all(
                    f"SELECT * FROM GENERATE_SERIES(TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-01-01 00:00:02', '{step}')",
                    write={
                        "postgres": "SELECT * FROM GENERATE_SERIES(CAST('2024-01-01 00:00:00' AS TIMESTAMP), CAST('2024-01-01 00:00:02' AS TIMESTAMP), INTERVAL '0.5 SECONDS')",
                        "duckdb": "SELECT * FROM GENERATE_SERIES(CAST('2024-01-01 00:00:00' AS TIMESTAMP), CAST('2024-01-01 00:00:02' AS TIMESTAMP), INTERVAL '0.5 SECONDS')",
                        "spark": "SELECT * FROM EXPLODE(SEQUENCE(CAST('2024-01-01 00:00:00' AS TIMESTAMP), CAST('2024-01-01 00:00:02' AS TIMESTAMP), INTERVAL '0.5' SECONDS))",
                        "databricks": "SELECT * FROM EXPLODE(SEQUENCE(CAST('2024-01-01 00:00:00' AS TIMESTAMP), CAST('2024-01-01 00:00:02' AS TIMESTAMP), INTERVAL '0.5' SECONDS))",
                        "trino": "SELECT * FROM UNNEST(SEQUENCE(CAST('2024-01-01 00:00:00' AS TIMESTAMP), CAST('2024-01-01 00:00:02' AS TIMESTAMP), INTERVAL '0.5' SECOND))",
                    },
                )

        for step in ("1. hours", "+1. hours"):
            with self.subTest(step=step):
                self.validate_all(
                    f"SELECT * FROM GENERATE_SERIES(TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-01-01 02:00:00', '{step}')",
                    write={
                        "postgres": "SELECT * FROM GENERATE_SERIES(CAST('2024-01-01 00:00:00' AS TIMESTAMP), CAST('2024-01-01 02:00:00' AS TIMESTAMP), INTERVAL '1 HOURS')",
                        "duckdb": "SELECT * FROM GENERATE_SERIES(CAST('2024-01-01 00:00:00' AS TIMESTAMP), CAST('2024-01-01 02:00:00' AS TIMESTAMP), INTERVAL '1' HOURS)",
                        "spark": "SELECT * FROM EXPLODE(SEQUENCE(CAST('2024-01-01 00:00:00' AS TIMESTAMP), CAST('2024-01-01 02:00:00' AS TIMESTAMP), INTERVAL '1' HOURS))",
                        "databricks": "SELECT * FROM EXPLODE(SEQUENCE(CAST('2024-01-01 00:00:00' AS TIMESTAMP), CAST('2024-01-01 02:00:00' AS TIMESTAMP), INTERVAL '1' HOURS))",
                        "trino": "SELECT * FROM UNNEST(SEQUENCE(CAST('2024-01-01 00:00:00' AS TIMESTAMP), CAST('2024-01-01 02:00:00' AS TIMESTAMP), INTERVAL '1' HOUR))",
                    },
                )

        for step in (".5 hours", "+0.5 hours", "-0.5 hours"):
            with self.subTest(step=step):
                value = "-0.5" if step.startswith("-") else "0.5"
                start, end = (
                    ("01:00:00", "00:00:00") if value.startswith("-") else ("00:00:00", "01:00:00")
                )
                self.validate_all(
                    f"SELECT * FROM GENERATE_SERIES(TIMESTAMP '2024-01-01 {start}', TIMESTAMP '2024-01-01 {end}', '{step}')",
                    write={
                        "duckdb": f"SELECT * FROM GENERATE_SERIES(CAST('2024-01-01 {start}' AS TIMESTAMP), CAST('2024-01-01 {end}' AS TIMESTAMP), INTERVAL '{value} HOURS')",
                    },
                )

    def test_single_unit_interval(self):
        for literal, value in (("@ 1 day", "1"), ("+ 1 day", "1"), ("- 1 day", "-1")):
            with self.subTest(literal=literal):
                self.validate_all(
                    f"SELECT DATE '2024-01-10' + INTERVAL '{literal}'",
                    write={"mysql": f"SELECT CAST('2024-01-10' AS DATE) + INTERVAL '{value}' DAY"},
                )

    def test_single_unit_iso_interval(self):
        for literal, unit in (
            ("P1Y", "YEAR"),
            ("P1M", "MONTH"),
            ("P1W", "WEEK"),
            ("P1D", "DAY"),
            ("PT1H", "HOUR"),
            ("PT1M", "MINUTE"),
            ("PT1S", "SECOND"),
        ):
            with self.subTest(literal=literal):
                self.validate_all(
                    f"SELECT DATE '2024-01-10' + INTERVAL '{literal}' AS delta",
                    write={
                        "mysql": f"SELECT CAST('2024-01-10' AS DATE) + INTERVAL '1' {unit} AS delta"
                    },
                )

        self.validate_identity("SELECT INTERVAL 'PT1.S'", "SELECT INTERVAL '1 SECOND'")
        self.validate_identity("SELECT INTERVAL 'PT-.5S'", "SELECT INTERVAL '-0.5 SECOND'")
        self.validate_identity("SELECT INTERVAL 'PT1.S' DAY TO HOUR")

    def test_interval_positive_fraction(self):
        self.validate_all(
            "SELECT TIMESTAMP '2024-01-01 00:00:00' - INTERVAL '+1.5 hours' AS r",
            write={
                "postgres": "SELECT CAST('2024-01-01 00:00:00' AS TIMESTAMP) - INTERVAL '1.5 HOURS' AS r",
                "duckdb": "SELECT CAST('2024-01-01 00:00:00' AS TIMESTAMP) - INTERVAL '1.5 HOURS' AS r",
            },
        )

    def test_regexp_replace_omitted_replacement(self):
        for sql, expected in (
            ("REGEXP_REPLACE('abcb', 'b')", "REGEXP_REPLACE('abcb', 'b', '', 'g')"),
            ("REGEXP_REPLACE(subject, pattern)", "REGEXP_REPLACE(subject, pattern, '', 'g')"),
            (
                "REGEXP_REPLACE(subject, pattern, NULL)",
                "REGEXP_REPLACE(subject, pattern, NULL, 'g')",
            ),
            (
                "REGEXP_REPLACE(subject, pattern, replacement)",
                "REGEXP_REPLACE(subject, pattern, replacement, 'g')",
            ),
        ):
            with self.subTest(sql=sql):
                self.validate_all(expected, read={"oracle": sql})

    def test_table_query(self):
        for sql in ("TABLE ONLY t", "TABLE ONLY (t)"):
            self.validate_all(
                "SELECT * FROM ONLY t",
                read={"postgres": sql, "duckdb": sql},
            )

        self.validate_all("SELECT * FROM t", read={"postgres": "TABLE t *", "duckdb": "TABLE t *"})
        self.validate_identity("TABLE t FOR UPDATE", "SELECT * FROM t FOR UPDATE")
        self.validate_identity(
            "TABLE t ORDER BY x OFFSET 1 FETCH FIRST 1 ROW ONLY",
            "SELECT * FROM t ORDER BY x OFFSET 1 FETCH FIRST 1 ROWS ONLY",
        )

    def test_star_except(self):
        expression = parse_one("SELECT * EXCEPT (a) FROM t", read="bigquery")

        self.assertEqual(expression.sql("duckdb"), "SELECT * EXCLUDE (a) FROM t")
        self.assertEqual(expression.sql("snowflake"), "SELECT * EXCLUDE (a) FROM t")

        with self.assertLogs(generator_logger, level="WARNING") as cm:
            self.assertEqual(expression.sql("postgres"), "SELECT * EXCEPT (a) FROM t")
        self.assertIn("PostgreSQL does not support EXCEPT", cm.output[0])

        for unsupported_level in (ErrorLevel.RAISE, ErrorLevel.IMMEDIATE):
            with self.assertRaises(UnsupportedError):
                expression.sql("postgres", unsupported_level=unsupported_level)

    def test_current_time_precision(self):
        self.validate_identity("SELECT CURRENT_TIME, CURRENT_TIME(0), CURRENT_TIME(3)")
        self.validate_identity(
            "SELECT CURRENT_TIMESTAMP, CURRENT_TIMESTAMP(0), CURRENT_TIMESTAMP(3)"
        )

    def test_datetime_arithmetic(self):
        self.validate_all(
            "SELECT CAST('2024-01-01 12:00:00' AS TIMESTAMP) + INTERVAL '30 SECOND' - (CAST('2024-01-01 12:00:00' AS TIMESTAMP) + INTERVAL '30 SECOND')",
            read={
                "duckdb": "SELECT DATE_ADD(TIMESTAMP '2024-01-01 12:00:00', INTERVAL 30 SECOND) - DATE_ADD(TIMESTAMP '2024-01-01 12:00:00', INTERVAL 30 SECOND)",
            },
        )

    def test_create_tablespace(self):
        for sql in (
            "CREATE TABLE t (a INT PRIMARY KEY) TABLESPACE pg_default",
            "CREATE TABLE t (a INT) WITH (fillfactor=70) TABLESPACE pg_default",
            "CREATE INDEX i ON t(a) TABLESPACE pg_default",
            "CREATE MATERIALIZED VIEW mv TABLESPACE pg_default AS SELECT 1 AS a",
            "CREATE TABLE t (a INT, CONSTRAINT pk PRIMARY KEY (a) USING INDEX TABLESPACE pg_default)",
            "CREATE TABLE t (a INT, UNIQUE (a) USING INDEX TABLESPACE pg_default)",
            "CREATE TABLE t (a INT PRIMARY KEY USING INDEX TABLESPACE pg_default)",
            'CREATE TABLE t (a INT) TABLESPACE "pg_default"',
            'CREATE INDEX i ON t(a) TABLESPACE "pg_default"',
            'CREATE MATERIALIZED VIEW mv TABLESPACE "pg_default" AS SELECT 1 AS a',
            'CREATE TABLE t (a INT PRIMARY KEY USING INDEX TABLESPACE "pg_default" DEFERRABLE INITIALLY DEFERRED)',
            "CREATE TABLE t (a INT PRIMARY KEY WITH (fillfactor=70) USING INDEX TABLESPACE pg_default)",
            'CREATE TABLE t (a INT UNIQUE USING INDEX TABLESPACE "pg_default" DEFERRABLE)',
            "CREATE TABLE t (a INT UNIQUE NULLS NOT DISTINCT WITH (fillfactor=70) USING INDEX TABLESPACE pg_default)",
            "CREATE TABLE t (a INT, b INT, PRIMARY KEY (a) INCLUDE (b) WITH (fillfactor=70) USING INDEX TABLESPACE pg_default DEFERRABLE)",
            "CREATE TABLE t (a INT, b INT, CONSTRAINT uq UNIQUE (a) INCLUDE (b) WITH (fillfactor=70) USING INDEX TABLESPACE pg_default DEFERRABLE)",
            'CREATE INDEX i ON t USING btree(a) INCLUDE (b) WITH (fillfactor=70) TABLESPACE "pg_default" WHERE a > 0',
            "CREATE TABLE t (a INT4RANGE, EXCLUDE USING gist(a WITH &&) USING INDEX TABLESPACE pg_default WHERE (NOT a IS NULL))",
            "CREATE TABLE t (a INT) USING heap TABLESPACE pg_default",
            "CREATE TABLE t USING heap WITH (fillfactor=70) TABLESPACE pg_default AS SELECT 1 AS a WITH NO DATA",
            "CREATE MATERIALIZED VIEW mv USING heap WITH (fillfactor=70) TABLESPACE pg_default AS SELECT 1 AS a",
            "CREATE TEMPORARY TABLE t (a INT) USING heap WITH (fillfactor=70) ON COMMIT DELETE ROWS TABLESPACE pg_default",
            "CREATE TEMPORARY TABLE t USING heap WITH (fillfactor=70) ON COMMIT PRESERVE ROWS TABLESPACE pg_default AS SELECT 1 AS a",
            "CREATE TEMPORARY TABLE t ON COMMIT DELETE ROWS AS SELECT 1 AS a",
        ):
            with self.subTest(sql=sql):
                create = self.validate_identity(sql).assert_is(exp.Create)
                self.validate_identity(create.sql("postgres", pretty=True), sql)

    def test_root_operator_precedence(self):
        self.validate_all(
            "SELECT |/ 16 + 9, ||/ 27 + 37, |/ 16 * 4",
            write=dict.fromkeys(
                ("postgres", "duckdb"), "SELECT SQRT(16 + 9), CBRT(27 + 37), SQRT(16 * 4)"
            ),
        )
        self.validate_identity(
            "SELECT 2 * |/ 16 + 9 < 11, (|/ 16) + 9, |/ 16 || 'x'",
            "SELECT 2 * SQRT(16 + 9) < 11, (SQRT(16)) + 9, SQRT(16) || 'x'",
        )

    def test_is_precedence(self):
        for predicate in (
            "NULL IN (0)",
            "NULL NOT IN (0)",
            "NULL BETWEEN 2 AND 3",
            "NULL NOT BETWEEN 2 AND 3",
            "NULL LIKE 'x'",
            "NULL NOT LIKE 'x'",
            "NULL LIKE '0' ESCAPE '!'",
            "NULL NOT LIKE '0' ESCAPE '!'",
        ):
            for operator in ("IS DISTINCT FROM", "IS NOT DISTINCT FROM"):
                rhs = self.parse_one(predicate).sql("postgres")
                self.validate_all(
                    f"SELECT NULL {operator} {predicate}",
                    write={
                        "sqlite": f"SELECT NULL {'IS NOT' if operator == 'IS DISTINCT FROM' else 'IS'} ({rhs})",
                        **{
                            dialect: f"SELECT NULL {operator} ({rhs})"
                            for dialect in ("postgres", "duckdb", "snowflake", "redshift")
                        },
                    },
                )
        self.validate_all(
            "SELECT a = b IS NULL FROM t",
            write={
                dialect: "SELECT (a = b) IS NULL FROM t"
                for dialect in (
                    "postgres",
                    "duckdb",
                    "mysql",
                    "sqlite",
                    "clickhouse",
                    "hive",
                    "spark",
                    "snowflake",
                    "redshift",
                    "bigquery",
                    "presto",
                    "trino",
                    "athena",
                )
            },
        )
        self.validate_all(
            "SELECT a = (b IS NULL) FROM t",
            read={
                "snowflake": "SELECT a = b IS NULL FROM t",
                "redshift": "SELECT a = b IS NULL FROM t",
            },
        )
        self.validate_all(
            "SELECT FALSE IS DISTINCT FROM NULL = NULL",
            write={
                "postgres": "SELECT FALSE IS DISTINCT FROM (NULL = NULL)",
                "sqlite": "SELECT FALSE IS NOT (NULL = NULL)",
                "snowflake": "SELECT FALSE IS DISTINCT FROM (NULL = NULL)",
            },
        )
        self.validate_identity("SELECT NULL IS NULL = FALSE", "SELECT (NULL IS NULL) = FALSE")
        self.validate_identity(
            "SELECT a = b IS NOT NULL FROM t", "SELECT (a = b) IS NOT NULL FROM t"
        )
        self.validate_identity("SELECT a = b NOTNULL FROM t", "SELECT (a = b) IS NOT NULL FROM t")
        self.validate_identity("SELECT a = (b IS NULL) FROM t")
        self.validate_identity("SELECT a IS NOT NULL IS NULL FROM t")
        self.validate_identity("SELECT a IS NULL IS NOT NULL FROM t")
        self.validate_identity("SELECT NULL IS NOT NULL IS FALSE")
        self.validate_identity(
            "CREATE TABLE t (a INT, b BOOLEAN GENERATED ALWAYS AS (a IS NULL) STORED)"
        )
        self.validate_identity(
            "CREATE TABLE t (a INT, b BOOLEAN GENERATED ALWAYS AS (a = 1 IS NULL) STORED)",
            "CREATE TABLE t (a INT, b BOOLEAN GENERATED ALWAYS AS ((a = 1) IS NULL) STORED)",
        )

    def test_json_value(self):
        self.validate_identity("SELECT JSON_VALUE(j, '$.a' RETURNING BIGINT) FROM t")
        self.validate_identity(
            """SELECT JSON_VALUE('"2020-01-01T01:02:03"', '$' RETURNING TIMESTAMP WITH TIME ZONE)""",
            """SELECT JSON_VALUE('"2020-01-01T01:02:03"', '$' RETURNING TIMESTAMPTZ)""",
        )
        self.validate_identity("SELECT JSON_VALUE('42', '$' RETURNING BIGINT)", identify=True)
        self.validate_identity(
            """SELECT JSON_VALUE(j, p) FROM (VALUES (CAST('{"a":42}' AS JSONB), CAST('$.a' AS JSONPATH))) AS t(j, p)"""
        )
        self.validate_identity("""SELECT JSON_VALUE('{"a":42}', '$' || '.a')""")
        self.validate_identity(
            """SELECT JSON_VALUE('{"a":42}', CASE WHEN TRUE THEN '$.a' ELSE '$.b' END)"""
        )
        for sql in (
            """SELECT JSON_VALUE('{"a":42}', '$.a')""",
            """SELECT JSON_VALUE('{"a":{"b":42}}', '$.a.b' RETURNING BIGINT)""",
            """SELECT JSON_VALUE('{"my key":42}', '$."my key"' RETURNING BIGINT)""",
            """SELECT JSON_VALUE('[1,2]', 'strict $[1]' RETURNING BIGINT)""",
            """SELECT JSON_VALUE('[1,2]', 'strict $[*]' DEFAULT 9 ON ERROR)""",
            """SELECT JSON_VALUE('{"a":[1,2,3]}', 'lax $.a[*] ? (@ > 2)' RETURNING BIGINT)""",
            """SELECT JSON_VALUE('{}', '$.a' RETURNING BIGINT DEFAULT 7 ON EMPTY DEFAULT 9 ON ERROR)""",
            """SELECT JSON_VALUE('{"a":"bad"}', '$.a' RETURNING BIGINT NULL ON EMPTY NULL ON ERROR)""",
            """SELECT JSON_VALUE('{"a":42}', '$.a' RETURNING BIGINT ERROR ON EMPTY ERROR ON ERROR)""",
            """SELECT JSON_VALUE('"123.45"', '$' RETURNING DECIMAL(5, 2))""",
        ):
            expression = self.validate_identity(sql).find(exp.JSONValue)
            self.assertIsNotNone(expression)
            self.assertIsInstance(expression.args["path"], exp.Literal)
            if expression.args.get("returning"):
                self.assertIsInstance(expression.args["returning"], exp.DataType)

    def test_absolute_value_operator(self):
        self.validate_identity("SELECT @ x", "SELECT ABS(x)")
        self.validate_identity("SELECT @ -5.0", "SELECT ABS(-5.0)")
        self.validate_identity("SELECT @ -3 + 1", "SELECT ABS(-3 + 1)")
        self.validate_identity("SELECT @ x > 1", "SELECT ABS(x) > 1")
        self.validate_identity("SELECT @ -3 & 3", "SELECT ABS(-3) & 3")
        self.validate_identity("SELECT 2 * @ -3", "SELECT 2 * ABS(-3)")
        self.validate_identity("SELECT @ DECIMAL '-1.25'", "SELECT ABS(CAST('-1.25' AS DECIMAL))")

        with self.assertRaises(ParseError):
            self.parse_one("SELECT @")

    def test_numeric_separators(self):
        self.validate_identity("SELECT SUM(2) > 1_000_000", "SELECT SUM(2) > 1000000")
        self.validate_identity("SELECT 1_000 AS x", "SELECT 1000 AS x")

    def test_postgres(self):
        self.validate_identity("-(+2147483648)")
        self.validate_identity("SELECT PG_TYPEOF(+'1')")
        self.validate_identity("SELECT + ~1")
        self.validate_identity("SELECT ~ +1")

        expr = self.parse_one("SELECT * FROM r CROSS JOIN LATERAL UNNEST(ARRAY[1]) AS s(location)")
        unnest = expr.args["joins"][0].this.this
        unnest.assert_is(exp.Unnest)

        alter_table_only = """ALTER TABLE ONLY "Album" ADD CONSTRAINT "FK_AlbumArtistId" FOREIGN KEY ("ArtistId") REFERENCES "Artist" ("ArtistId") ON DELETE NO ACTION ON UPDATE NO ACTION"""
        expr = self.parse_one(alter_table_only)

        self.assertIsInstance(expr, exp.Alter)
        self.assertEqual(expr.sql(dialect="postgres"), alter_table_only)

        sql = "ARRAY[x" + ",x" * 27 + "]"
        expected_sql = "ARRAY[\n  x" + (",\n  x" * 27) + "\n]"
        self.validate_identity(sql, expected_sql, pretty=True)

        self.validate_identity("UPDATE character SET x = 1")

        self.validate_identity('WITH t AS (SELECT 1 AS "null") SELECT t.null FROM t')
        self.validate_identity('WITH t AS (SELECT 1 AS "true") SELECT t.true FROM t')
        self.validate_identity("""CAST('a' AS TEXT COLLATE "de_DE")""")
        self.validate_identity("SELECT '%' SIMILAR TO '^%' ESCAPE '^'")
        self.validate_identity("SELECT GET_BIT(CAST(44 AS BIT(10)), 6)")
        self.validate_identity("SELECT * FROM t GROUP BY ROLLUP (a || '^' || b)")
        self.validate_identity("SELECT COSH(1.5)")
        self.validate_identity("SELECT EXP(1)")
        self.validate_identity(
            "SELECT MODE() WITHIN GROUP (ORDER BY status DESC) AS most_common FROM orders"
        )
        self.validate_identity("SELECT ST_DISTANCE(gg1, gg2, FALSE) AS sphere_dist")
        self.validate_identity("SHA384(x)")
        self.validate_all(
            "SELECT SHA256(x)",
            write={"duckdb": "SELECT UNHEX(SHA256(x))"},
        )
        for length in (256, 384, 512):
            self.validate_all(
                f"SELECT SHA{length}(x)",
                write={"snowflake": f"SELECT SHA2_BINARY(x, {length})"},
            )
        self.validate_all(
            "SELECT ENCODE(SHA256(x), 'hex')",
            read={
                "duckdb": "SELECT SHA256(x)",
                "snowflake": "SELECT SHA2(x, 256)",
                "spark": "SELECT SHA2(x, 256)",
            },
        )
        self.validate_identity("1.x", "1. AS x")
        self.validate_identity("|/ x", "SQRT(x)")
        self.validate_identity("||/ x", "CBRT(x)")
        self.validate_identity("SELECT EXTRACT(QUARTER FROM CAST('2025-04-26' AS DATE))")
        self.validate_identity("SELECT DATE_TRUNC('QUARTER', CAST('2025-04-26' AS DATE))")
        self.validate_identity("SELECT DATE_TRUNC('DAY', x, 'America/New_York')")
        self.validate_identity("STRING_TO_ARRAY('xx~^~yy~^~zz', '~^~', 'yy')")
        self.validate_identity("SELECT x FROM t WHERE CAST($1 AS TEXT) = 'ok'")
        self.validate_identity("SELECT 1 IN ($1,$2)", "SELECT 1 IN ($1, $2)")
        self.validate_identity("SELECT $1, ''")
        self.validate_identity("SELECT $1||$_Tag2$ok$_Tag2$", "SELECT $1 || 'ok'")
        self.validate_identity("SELECT * FROM t TABLESAMPLE SYSTEM (50) REPEATABLE (55)")
        self.validate_identity("x @@ y")
        self.validate_identity("doc @? '$.a[*] ? (@ > 2)'")
        self.validate_identity("SELECT * FROM events WHERE doc @? '$.a[*] ? (@ > 2)'")
        self.validate_identity("CAST(x AS MONEY)")
        self.validate_identity("CAST(x AS INT4RANGE)")
        self.validate_identity("CAST(x AS INT4MULTIRANGE)")
        self.validate_identity("CAST(x AS INT8RANGE)")
        self.validate_identity("CAST(x AS INT8MULTIRANGE)")
        self.validate_identity("CAST(x AS NUMRANGE)")
        self.validate_identity("CAST(x AS NUMMULTIRANGE)")
        self.validate_identity("CAST(x AS TSRANGE)")
        self.validate_identity("CAST(x AS TSMULTIRANGE)")
        self.validate_identity("CAST(x AS TSTZRANGE)")
        self.validate_identity("CAST(x AS TSTZMULTIRANGE)")
        self.validate_identity("CAST(x AS DATERANGE)")
        self.validate_identity("CAST(x AS DATEMULTIRANGE)")
        self.validate_identity("x$")
        self.validate_identity("LENGTH(x)")
        self.validate_identity("LENGTH(x, utf8)")
        self.validate_identity("CHAR_LENGTH(x)", "LENGTH(x)")
        self.validate_identity("CHARACTER_LENGTH(x)", "LENGTH(x)")
        self.validate_identity("SELECT ARRAY[1, 2, 3]")
        self.validate_identity("SELECT ARRAY(SELECT 1)")
        self.validate_identity("STRING_AGG(x, y)")
        self.validate_identity("STRING_AGG(x, ',' ORDER BY y)")
        self.validate_identity("STRING_AGG(x, ',' ORDER BY y DESC)")
        self.validate_identity("STRING_AGG(DISTINCT x, ',' ORDER BY y DESC)")
        self.validate_identity("SELECT CASE WHEN SUBSTRING('abcdefg') IN ('ab') THEN 1 ELSE 0 END")
        self.validate_identity("COMMENT ON TABLE mytable IS 'this'")
        self.validate_identity("COMMENT ON MATERIALIZED VIEW my_view IS 'this'")
        self.validate_identity("COMMENT ON TYPE mood IS 'x'")
        self.validate_identity("COMMENT ON TYPE foo.mood IS 'x'")
        self.validate_identity("COMMENT ON VIEW foo.bat IS 'x'")
        self.validate_identity("COMMENT ON MATERIALIZED VIEW foo.my_view IS 'x'")
        self.validate_identity("COMMENT ON SEQUENCE public.seq IS 'x'")
        self.validate_identity("COMMENT ON INDEX public.idx IS 'x'")
        self.validate_identity("SELECT e'\\x44EADBEEF'", "SELECT e'DEADBEEF'")
        self.validate_identity("SELECT CAST(e'\\176' AS BYTEA)", "SELECT CAST(e'~' AS BYTEA)")
        self.validate_identity("SELECT * FROM x WHERE SUBSTRING('Thomas' FROM '...$') IN ('mas')")
        self.validate_identity("SELECT TRIM(' X' FROM ' XXX ')")
        self.validate_all(
            "SELECT BTRIM(x, 'ab')",
            write={
                "postgres": "SELECT TRIM('ab' FROM x)",
                "duckdb": "SELECT TRIM(x, 'ab')",
            },
        )
        self.validate_identity("SELECT TRIM(LEADING 'bla' FROM ' XXX ' COLLATE utf8_bin)")
        self.validate_identity("""SELECT * FROM JSON_TO_RECORDSET(z) AS y("rank" INT)""")
        self.validate_identity("SELECT ~x")
        self.validate_identity("x ~ 'y'")
        self.validate_identity("x ~* 'y'")
        self.validate_identity("SELECT * FROM r CROSS JOIN LATERAL UNNEST(ARRAY[1]) AS s(location)")
        self.validate_identity("CAST(1 AS DECIMAL) / CAST(2 AS DECIMAL) * -100")
        self.validate_identity("EXEC AS myfunc @id = 123", check_command_warning=True)
        for sql in (
            "LISTEN c",
            "UNLISTEN *",
            "NOTIFY c, 'payload'",
            "DEALLOCATE PREPARE p",
            "DEALLOCATE ALL",
            "DISCARD ALL",
        ):
            with self.subTest(sql):
                self.validate_identity(sql, check_command_warning=True).assert_is(exp.Command)
        self.validate_identity("SELECT listen, notify, discard, deallocate, unlisten FROM t")
        self.validate_identity("SELECT CURRENT_SCHEMA")
        self.validate_identity("SELECT CURRENT_USER")
        self.validate_identity("SELECT CURRENT_ROLE")
        self.validate_identity("SELECT VERSION()")
        self.validate_identity("SELECT * FROM ONLY t1")
        self.validate_identity("SELECT INTERVAL '-1 MONTH'")
        self.validate_identity("SELECT INTERVAL '4.1 DAY'")
        self.validate_identity("SELECT INTERVAL '3.14159 HOUR'")
        self.validate_identity("SELECT INTERVAL '2.5 MONTH'")
        self.validate_identity("SELECT INTERVAL '-10.75 MINUTE'")
        self.validate_identity("SELECT INTERVAL '0.123456789 SECOND'")
        self.validate_identity("SELECT INTERVAL '1'' SECOND; SELECT 1; --'")
        self.validate_identity("SELECT INTERVAL '1''; SELECT 1; --' DAY TO SECOND")
        self.validate_identity("SELECT date_col - INTERVAL '30' FROM t")
        self.validate_identity("SELECT date_col - INTERVAL '1' AS one_second_later")
        self.validate_identity(
            "SELECT date_col - INTERVAL '30' DAY FROM t",
            "SELECT date_col - INTERVAL '30 DAY' FROM t",
        )
        self.validate_identity(
            "SELECT date_col - INTERVAL '1' HOUR AS one_hour_later",
            "SELECT date_col - INTERVAL '1 HOUR' AS one_hour_later",
        )
        self.validate_identity(
            "SELECT INTERVAL '1 day' + '2024-01-01'::date",
            "SELECT INTERVAL '1 DAY' + CAST('2024-01-01' AS DATE)",
        )
        self.validate_identity(
            "SELECT INTERVAL '1 day' + '2 hours'::interval",
            "SELECT INTERVAL '1 DAY' + CAST('2 hours' AS INTERVAL)",
        )
        self.validate_identity(
            "SELECT INTERVAL '1 day' + 2 * INTERVAL '1 hour'",
            "SELECT INTERVAL '1 DAY' + 2 * INTERVAL '1 HOUR'",
        )
        self.validate_identity(
            "SELECT INTERVAL '1 day' + '2' dt",
            "SELECT INTERVAL '1 DAY' + '2' AS dt",
        )
        self.validate_identity(
            "SELECT INTERVAL '1 day' + '2' days",
            "SELECT INTERVAL '1 DAY' + '2' AS days",
        )
        self.validate_identity(
            "SELECT INTERVAL '1 day' + '2' hours",
            "SELECT INTERVAL '1 DAY' + '2' AS hours",
        )
        self.validate_identity(
            "SELECT SUM(x) OVER (PARTITION BY y ORDER BY interval ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) - SUM(x) OVER (PARTITION BY y ORDER BY interval ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS total"
        )
        self.validate_identity(
            "SELECT * FROM test_data, LATERAL JSONB_ARRAY_ELEMENTS(data) WITH ORDINALITY AS elem(value, ordinality)"
        )
        self.validate_identity(
            "SELECT id, name FROM xml_data AS t, XMLTABLE('/root/user' PASSING t.xml COLUMNS id INT PATH '@id', name TEXT PATH 'name/text()') AS x"
        )
        self.validate_identity(
            "SELECT id, value FROM xml_content AS t, XMLTABLE(XMLNAMESPACES('http://example.com/ns1' AS ns1, 'http://example.com/ns2' AS ns2), '/root/data' PASSING t.xml COLUMNS id INT PATH '@ns1:id', value TEXT PATH 'ns2:value/text()') AS x"
        )
        self.validate_identity(
            "SELECT * FROM t WHERE some_column >= CURRENT_DATE + INTERVAL '1 day 1 hour' AND some_another_column IS TRUE"
        )
        self.validate_identity(
            """UPDATE "x" SET "y" = CAST('0 days 60.000000 seconds' AS INTERVAL) WHERE "x"."id" IN (2, 3)"""
        )
        self.validate_identity(
            "WITH t1 AS MATERIALIZED (SELECT 1), t2 AS NOT MATERIALIZED (SELECT 2) SELECT * FROM t1, t2"
        )
        self.validate_identity(
            """LAST_VALUE("col1") OVER (ORDER BY "col2" RANGE BETWEEN INTERVAL '1 DAY' PRECEDING AND '1 month' FOLLOWING)"""
        )
        self.validate_identity(
            """ALTER TABLE ONLY "Album" ADD CONSTRAINT "FK_AlbumArtistId" FOREIGN KEY ("ArtistId") REFERENCES "Artist" ("ArtistId") ON DELETE CASCADE"""
        )
        self.validate_identity(
            """ALTER TABLE ONLY "Album" ADD CONSTRAINT "FK_AlbumArtistId" FOREIGN KEY ("ArtistId") REFERENCES "Artist" ("ArtistId") ON DELETE RESTRICT"""
        )
        self.validate_identity(
            "SELECT * FROM JSON_ARRAY_ELEMENTS('[1,true, [2,false]]') WITH ORDINALITY"
        )
        self.validate_identity(
            "SELECT * FROM JSON_ARRAY_ELEMENTS('[1,true, [2,false]]') WITH ORDINALITY AS kv_json"
        )
        self.validate_identity(
            "SELECT * FROM JSON_ARRAY_ELEMENTS('[1,true, [2,false]]') WITH ORDINALITY AS kv_json(a, b)"
        )
        self.validate_identity(
            "SELECT SUM(x) OVER a, SUM(y) OVER b FROM c WINDOW a AS (PARTITION BY d), b AS (PARTITION BY e)"
        )
        self.validate_identity(
            "SELECT CASE WHEN SUBSTRING('abcdefg' FROM 1) IN ('ab') THEN 1 ELSE 0 END"
        )
        self.validate_identity(
            "SELECT CASE WHEN SUBSTRING('abcdefg' FROM 1 FOR 2) IN ('ab') THEN 1 ELSE 0 END"
        )
        self.validate_identity(
            'SELECT * FROM "x" WHERE SUBSTRING("x"."foo" FROM 1 FOR 2) IN (\'mas\')'
        )
        self.validate_identity(
            "SELECT * FROM x WHERE SUBSTRING('Thomas' FROM '%#\"o_a#\"_' FOR '#') IN ('mas')"
        )
        self.validate_identity(
            "SELECT SUBSTRING('bla' + 'foo' || 'bar' FROM 3 - 1 + 5 FOR 4 + SOME_FUNC(arg1, arg2))"
        )
        self.validate_identity(
            "SELECT TO_TIMESTAMP(1284352323.5), TO_TIMESTAMP('05 Dec 2000', 'DD Mon YYYY')"
        )
        self.validate_identity(
            "SELECT TO_TIMESTAMP('05 Dec 2000 10:00 AM', 'DD Mon YYYY HH:MI AM')"
        )
        self.validate_identity(
            "SELECT TO_TIMESTAMP('05 Dec 2000 10:00 PM', 'DD Mon YYYY HH:MI PM')"
        )
        self.validate_identity(
            "SELECT * FROM foo, LATERAL (SELECT * FROM bar WHERE bar.id = foo.bar_id) AS ss"
        )
        self.validate_identity(
            "SELECT c.oid, n.nspname, c.relname "
            "FROM pg_catalog.pg_class AS c "
            "LEFT JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace "
            "WHERE c.relname OPERATOR(pg_catalog.~) '^(courses)$' COLLATE pg_catalog.default AND "
            "pg_catalog.PG_TABLE_IS_VISIBLE(c.oid) "
            "ORDER BY 2, 3"
        )
        self.validate_identity(
            "SELECT date_add(current_date, interval '7' day)",
            "SELECT CURRENT_DATE + INTERVAL '7 DAY'",
        )
        self.validate_identity(
            "SELECT e'foo \\' bar'",
            "SELECT e'foo '' bar'",
        )
        self.validate_identity("SELECT e'\\n'")
        self.validate_identity("SELECT e'\\t'")
        self.validate_identity(
            "SELECT e'update table_name set a = \\'foo\\' where 1 = 0' AS x FROM tab",
            "SELECT e'update table_name set a = ''foo'' where 1 = 0' AS x FROM tab",
        )
        self.validate_identity(
            "select count() OVER(partition by a order by a range offset preceding exclude current row)",
            "SELECT COUNT() OVER (PARTITION BY a ORDER BY a range BETWEEN offset preceding AND CURRENT ROW EXCLUDE CURRENT ROW)",
        )
        self.validate_identity(
            "x::JSON -> 'duration' ->> -1",
            "CAST(x AS JSON) -> 'duration' ->> -1",
        ).assert_is(exp.JSONExtractScalar).this.assert_is(exp.JSONExtract)
        self.validate_identity(
            "SELECT SUBSTRING('Thomas' FOR 3 FROM 2)",
            "SELECT SUBSTRING('Thomas' FROM 2 FOR 3)",
        )
        self.validate_identity("SELECT ARRAY[1, 2, 3] <@ ARRAY[1, 2]").expressions[0].assert_is(
            exp.ArrayContainedBy
        )
        self.validate_identity(
            "SELECT DATE_PART('isodow'::varchar(6), current_date)",
            "SELECT DATE_PART(CAST('isodow' AS VARCHAR(6)), CURRENT_DATE)",
        )
        self.validate_identity("SELECT DATE_PART('isoyear', ts)")
        self.validate_identity("SELECT DATE_PART('iso' || 'dow', CURRENT_DATE)")
        self.validate_identity(
            "END WORK AND NO CHAIN",
            "COMMIT AND NO CHAIN",
        )
        self.validate_identity(
            "END AND CHAIN",
            "COMMIT AND CHAIN",
        )
        self.validate_identity(
            """x ? 'x'""",
            "x ? 'x'",
        )
        self.validate_identity(
            "SELECT $$a$$",
            "SELECT 'a'",
        )
        self.validate_identity(
            "SELECT $$Dianne's horse$$",
            "SELECT 'Dianne''s horse'",
        )
        self.validate_identity(
            "SELECT $$The price is $9.95$$ AS msg",
            "SELECT 'The price is $9.95' AS msg",
        )
        self.validate_identity(
            "COMMENT ON TABLE mytable IS $$doc this$$", "COMMENT ON TABLE mytable IS 'doc this'"
        )
        self.validate_identity(
            "UPDATE MYTABLE T1 SET T1.COL = 13",
            "UPDATE MYTABLE AS T1 SET T1.COL = 13",
        )
        self.validate_identity(
            "x !~ 'y'",
            "NOT x ~ 'y'",
        )
        self.validate_identity(
            "x !~* 'y'",
            "NOT x ~* 'y'",
        )
        self.validate_identity(
            "x ~~ 'y'",
            "x LIKE 'y'",
        )
        self.validate_all(
            "SELECT 'abc' LIKE 'a%'",
            read={dialect: "SELECT LIKE('abc', 'a%')" for dialect in ("postgres", "redshift")},
        )
        self.validate_identity(
            "x ~~* 'y'",
            "x ILIKE 'y'",
        )
        self.validate_identity(
            "x !~~ 'y'",
            "x NOT LIKE 'y'",
        )
        self.validate_identity(
            "x !~~* 'y'",
            "x NOT ILIKE 'y'",
        )
        self.validate_identity("SELECT 'testa 1' NOT LIKE ALL (ARRAY['testa%', 'testb%'])")
        self.validate_identity("SELECT 'testa 1' NOT LIKE ANY(ARRAY['testa%', 'testb%'])")
        self.validate_identity("SELECT 'testa 1' NOT ILIKE ALL (ARRAY['testa%', 'testb%'])")
        self.validate_identity("SELECT 'testa 1' NOT ILIKE ANY(ARRAY['testa%', 'testb%'])")
        self.validate_identity("SELECT NOT 'testa 1' LIKE ALL (ARRAY['testa%', 'testb%'])")
        self.validate_identity("SELECT NOT ('testa 1' LIKE ALL (ARRAY['testa%', 'testb%']))")
        infix_not_like = self.parse_one("SELECT a NOT LIKE ALL (b)").expressions[0]
        prefix_not_like = self.parse_one("SELECT NOT a LIKE ALL (b)").expressions[0]
        self.assertIsInstance(infix_not_like, exp.Like)
        self.assertTrue(infix_not_like.args.get("negate"))
        self.assertIsInstance(prefix_not_like, exp.Not)
        self.assertIsInstance(prefix_not_like.this, exp.Like)
        self.assertFalse(prefix_not_like.this.args.get("negate"))
        self.assertNotEqual(infix_not_like, prefix_not_like)
        self.validate_identity(
            "'45 days'::interval day",
            "CAST('45 days' AS INTERVAL DAY)",
        )
        self.validate_identity(
            "'x' 'y' 'z'",
            "CONCAT('x', 'y', 'z')",
        )
        self.validate_identity(
            "x::cstring",
            "CAST(x AS CSTRING)",
        )
        self.validate_identity(
            "x::oid",
            "CAST(x AS OID)",
        )
        self.validate_identity(
            "x::regclass",
            "CAST(x AS REGCLASS)",
        )
        self.validate_identity(
            "x::regcollation",
            "CAST(x AS REGCOLLATION)",
        )
        self.validate_identity(
            "x::regconfig",
            "CAST(x AS REGCONFIG)",
        )
        self.validate_identity(
            "x::regdictionary",
            "CAST(x AS REGDICTIONARY)",
        )
        self.validate_identity(
            "x::regnamespace",
            "CAST(x AS REGNAMESPACE)",
        )
        self.validate_identity(
            "x::regoper",
            "CAST(x AS REGOPER)",
        )
        self.validate_identity(
            "x::regoperator",
            "CAST(x AS REGOPERATOR)",
        )
        self.validate_identity(
            "x::regproc",
            "CAST(x AS REGPROC)",
        )
        self.validate_identity(
            "x::regprocedure",
            "CAST(x AS REGPROCEDURE)",
        )
        self.validate_identity(
            "x::regrole",
            "CAST(x AS REGROLE)",
        )
        self.validate_identity(
            "x::regtype",
            "CAST(x AS REGTYPE)",
        )
        self.validate_identity(
            "123::CHARACTER VARYING",
            "CAST(123 AS VARCHAR)",
        )
        self.validate_identity(
            "TO_TIMESTAMP(123::DOUBLE PRECISION)",
            "TO_TIMESTAMP(CAST(123 AS DOUBLE PRECISION))",
        )
        self.validate_identity(
            "SELECT to_timestamp(123)::time without time zone",
            "SELECT CAST(TO_TIMESTAMP(123) AS TIME)",
        )
        self.validate_identity(
            "SELECT SUM(x) OVER (PARTITION BY a ORDER BY d ROWS 1 PRECEDING)",
            "SELECT SUM(x) OVER (PARTITION BY a ORDER BY d ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
        )
        self.validate_identity(
            "SELECT SUBSTRING(2022::CHAR(4) || LPAD(3::CHAR(2), 2, '0') FROM 3 FOR 4)",
            "SELECT SUBSTRING(CAST(2022 AS CHAR(4)) || LPAD(CAST(3 AS CHAR(2)), 2, '0') FROM 3 FOR 4)",
        )
        self.validate_identity(
            "SELECT m.name FROM manufacturers AS m LEFT JOIN LATERAL GET_PRODUCT_NAMES(m.id) pname ON TRUE WHERE pname IS NULL",
            "SELECT m.name FROM manufacturers AS m LEFT JOIN LATERAL GET_PRODUCT_NAMES(m.id) AS pname ON TRUE WHERE pname IS NULL",
        )
        self.validate_identity(
            "SELECT p1.id, p2.id, v1, v2 FROM polygons AS p1, polygons AS p2, LATERAL VERTICES(p1.poly) v1, LATERAL VERTICES(p2.poly) v2 WHERE (v1 <-> v2) < 10 AND p1.id <> p2.id",
            "SELECT p1.id, p2.id, v1, v2 FROM polygons AS p1, polygons AS p2, LATERAL VERTICES(p1.poly) AS v1, LATERAL VERTICES(p2.poly) AS v2 WHERE (v1 <-> v2) < 10 AND p1.id <> p2.id",
        )
        self.validate_identity(
            "SELECT id, email, CAST(deleted AS TEXT) FROM users WHERE deleted NOTNULL",
            "SELECT id, email, CAST(deleted AS TEXT) FROM users WHERE deleted IS NOT NULL",
        )
        self.validate_identity(
            "SELECT id, email, CAST(deleted AS TEXT) FROM users WHERE NOT deleted ISNULL",
            "SELECT id, email, CAST(deleted AS TEXT) FROM users WHERE NOT deleted IS NULL",
        )
        self.validate_identity(
            """'{"x": {"y": 1}}'::json->'x'->'y'""",
            """CAST('{"x": {"y": 1}}' AS JSON) -> 'x' -> 'y'""",
        )
        self.validate_identity(
            """'[1,2,3]'::json->>2""",
            "CAST('[1,2,3]' AS JSON) ->> 2",
        )
        self.validate_identity(
            """'{"a":1,"b":2}'::json->>'b'""",
            """CAST('{"a":1,"b":2}' AS JSON) ->> 'b'""",
        )
        self.validate_identity(
            """'{"a":[1,2,3],"b":[4,5,6]}'::json#>'{a,2}'""",
            """CAST('{"a":[1,2,3],"b":[4,5,6]}' AS JSON) #> '{a,2}'""",
        )
        self.validate_identity(
            """'{"a":[1,2,3],"b":[4,5,6]}'::json#>>'{a,2}'""",
            """CAST('{"a":[1,2,3],"b":[4,5,6]}' AS JSON) #>> '{a,2}'""",
        )
        self.validate_identity(
            "'[1,2,3]'::json->2",
            "CAST('[1,2,3]' AS JSON) -> 2",
        )
        self.validate_identity(
            """SELECT JSON_ARRAY_ELEMENTS((foo->'sections')::JSON) AS sections""",
            """SELECT JSON_ARRAY_ELEMENTS(CAST((foo -> 'sections') AS JSON)) AS sections""",
        )
        self.validate_identity(
            "MERGE INTO x USING (SELECT id) AS y ON a = b WHEN MATCHED THEN UPDATE SET x.a = y.b WHEN NOT MATCHED THEN INSERT (a, b) VALUES (y.a, y.b)",
            "MERGE INTO x USING (SELECT id) AS y ON a = b WHEN MATCHED THEN UPDATE SET a = y.b WHEN NOT MATCHED THEN INSERT (a, b) VALUES (y.a, y.b)",
        )
        self.validate_identity(
            "SELECT * FROM t1*",
            "SELECT * FROM t1",
        )
        self.validate_identity(
            "SELECT SUBSTRING('afafa' for 1)",
            "SELECT SUBSTRING('afafa' FROM 1 FOR 1)",
        )
        self.validate_identity(
            "CAST(x AS INT8)",
            "CAST(x AS BIGINT)",
        )
        self.validate_identity(
            """
            WITH
              json_data AS (SELECT '{"field_id": [1, 2, 3]}'::JSON AS data),
              field_ids AS (SELECT 'field_id' AS field_id)

            SELECT
                JSON_ARRAY_ELEMENTS(json_data.data -> field_ids.field_id) AS element
            FROM json_data, field_ids
            """,
            """WITH json_data AS (
  SELECT
    CAST('{"field_id": [1, 2, 3]}' AS JSON) AS data
), field_ids AS (
  SELECT
    'field_id' AS field_id
)
SELECT
  JSON_ARRAY_ELEMENTS(json_data.data -> field_ids.field_id) AS element
FROM json_data, field_ids""",
            pretty=True,
        )

        self.validate_all(
            "x ? y",
            write={
                "": "x ? y",
                "postgres": "x ? y",
            },
        )
        self.validate_identity("JSONB_CONTAINS(x, y)").assert_is(exp.JSONBContains)
        self.validate_all(
            "SELECT E'a\\tb'",
            write={
                "postgres": "SELECT e'a\\tb'",
                "mysql": "SELECT 'a\\tb'",
                "sqlite": UnsupportedError,
            },
        )
        self.validate_all(
            "SELECT CAST('2025-02-01 00:00:00' AS TIMESTAMP) - MAKE_INTERVAL(years => 1)",
            write={
                "mysql": "SELECT CAST('2025-02-01 00:00:00' AS DATETIME) - INTERVAL 1 YEAR",
                "postgres": "SELECT CAST('2025-02-01 00:00:00' AS TIMESTAMP) - MAKE_INTERVAL(years => 1)",
            },
        )
        self.validate_all(
            "SELECT NOW() + MAKE_INTERVAL(years => 1, months => 2, days => 3)",
            write={
                "mysql": "SELECT CURRENT_TIMESTAMP() + INTERVAL 1 YEAR + INTERVAL 2 MONTH + INTERVAL 3 DAY",
                "postgres": "SELECT CURRENT_TIMESTAMP + MAKE_INTERVAL(years => 1, months => 2, days => 3)",
            },
        )
        self.validate_all(
            "SELECT NOW() - MAKE_INTERVAL(years => 1, months => 2, days => 3)",
            write={
                "mysql": "SELECT CURRENT_TIMESTAMP() - INTERVAL 1 YEAR - INTERVAL 2 MONTH - INTERVAL 3 DAY",
                "postgres": "SELECT CURRENT_TIMESTAMP - MAKE_INTERVAL(years => 1, months => 2, days => 3)",
            },
        )
        self.validate_all(
            "SELECT MAKE_INTERVAL(days => 3)",
            write={
                "duckdb": "SELECT INTERVAL '3 day'",
                "mysql": "SELECT INTERVAL 3 DAY",
                "postgres": "SELECT MAKE_INTERVAL(days => 3)",
                "snowflake": "SELECT INTERVAL '3 day'",
            },
        )
        self.validate_all(
            "SELECT MAKE_INTERVAL(1, hours => 2, mins => 30)",
            write={
                "duckdb": "SELECT INTERVAL '1 year 2 hour 30 minute'",
                "postgres": "SELECT MAKE_INTERVAL(1, hours => 2, mins => 30)",
            },
        )
        self.validate_all(
            "SELECT MAKE_INTERVAL(secs => 7.5, mins => 6, hours => 5, DAYS => 4, weeks => 3, months => 2, years => 1)",
            write={
                "duckdb": "SELECT INTERVAL '7.5 second 6 minute 5 hour 4 day 3 week 2 month 1 year'",
                "postgres": "SELECT MAKE_INTERVAL(years => 1, months => 2, weeks => 3, DAYS => 4, hours => 5, mins => 6, secs => 7.5)",
            },
        )
        self.validate_all(
            "SELECT MAKE_INTERVAL(1, 2, 3, 4, 5, 6, 7.5)",
            write={
                "duckdb": "SELECT INTERVAL '1 year 2 month 3 week 4 day 5 hour 6 minute 7.5 second'",
                "postgres": "SELECT MAKE_INTERVAL(1, 2, 3, 4, 5, 6, 7.5)",
            },
        )
        self.validate_all(
            "SELECT MAKE_INTERVAL(days => 3) /* sqlglot.anonymous */",
            write={
                "duckdb": "SELECT MAKE_INTERVAL(days => 3) /* sqlglot.anonymous */",
                "postgres": "SELECT MAKE_INTERVAL(days => 3) /* sqlglot.anonymous */",
            },
        )
        interval = parse_one("INTERVAL '1' QUARTER")
        interval.set("this", exp.Literal.number("1e1000000000"))
        with self.assertLogs(generator_logger, level="WARNING") as cm:
            self.assertEqual(interval.sql("postgres"), "INTERVAL '1e1000000000 QUARTER'")
        self.assertIn("Postgres intervals need a whole number of quarters", cm.output[0])
        self.validate_all(
            "SELECT CURRENT_TIMESTAMP + INTERVAL '-3 MONTH'",
            read={
                "mysql": "SELECT DATE_ADD(CURRENT_TIMESTAMP, INTERVAL -1 QUARTER)",
                "postgres": "SELECT CURRENT_TIMESTAMP + INTERVAL '-3 MONTH'",
                "tsql": "SELECT DATEADD(QUARTER, -1, GETDATE())",
            },
        )
        self.validate_all(
            "SELECT ARRAY[]::INT[] AS foo",
            write={
                "postgres": "SELECT CAST(ARRAY[] AS INT[]) AS foo",
                "duckdb": "SELECT CAST([] AS INT[]) AS foo",
            },
        )
        self.validate_all(
            "STRING_TO_ARRAY('xx~^~yy~^~zz', '~^~', 'yy')",
            read={
                "doris": "SPLIT_BY_STRING('xx~^~yy~^~zz', '~^~', 'yy')",
            },
            write={
                "doris": "SPLIT_BY_STRING('xx~^~yy~^~zz', '~^~', 'yy')",
                "postgres": "STRING_TO_ARRAY('xx~^~yy~^~zz', '~^~', 'yy')",
            },
        )
        self.validate_all(
            "SELECT ARRAY[1, 2, 3] @> ARRAY[1, 2]",
            read={
                "duckdb": "SELECT [1, 2, 3] @> [1, 2]",
            },
            write={
                "duckdb": "SELECT [1, 2, 3] @> [1, 2]",
                "mysql": UnsupportedError,
                "postgres": "SELECT ARRAY[1, 2, 3] @> ARRAY[1, 2]",
            },
        )
        self.validate_all(
            "SELECT a @> b, a <@ b",
            write={
                "doris": UnsupportedError,
                "mysql": UnsupportedError,
                "postgres": "SELECT a @> b, a <@ b",
                "singlestore": UnsupportedError,
                "starrocks": "SELECT ARRAY_CONTAINS_ALL(a, b), ARRAY_CONTAINS_ALL(b, a)",
            },
        )
        self.validate_all(
            "SELECT REGEXP_REPLACE('mr .', '[^a-zA-Z]', '', 'g')",
            write={
                "duckdb": "SELECT REGEXP_REPLACE('mr .', '[^a-zA-Z]', '', 'g')",
                "postgres": "SELECT REGEXP_REPLACE('mr .', '[^a-zA-Z]', '', 'g')",
            },
        )
        self.validate_all(
            "CREATE TABLE t (c INT)",
            read={
                "mysql": "CREATE TABLE t (c INT COMMENT 'comment 1') COMMENT = 'comment 2'",
            },
        )
        self.validate_all(
            'SELECT * FROM "test_table" ORDER BY RANDOM() LIMIT 5',
            write={
                "bigquery": "SELECT * FROM `test_table` ORDER BY RAND() NULLS LAST LIMIT 5",
                "duckdb": 'SELECT * FROM "test_table" ORDER BY RANDOM() LIMIT 5',
                "postgres": 'SELECT * FROM "test_table" ORDER BY RANDOM() LIMIT 5',
                "tsql": "SELECT TOP 5 * FROM [test_table] ORDER BY RAND()",
            },
        )
        self.validate_all(
            "SELECT (data -> 'en-US') AS acat FROM my_table",
            write={
                "duckdb": """SELECT (data -> '$."en-US"') AS acat FROM my_table""",
                "postgres": "SELECT (data -> 'en-US') AS acat FROM my_table",
            },
        )
        self.validate_all(
            "SELECT (data ->> 'en-US') AS acat FROM my_table",
            write={
                "duckdb": """SELECT (data ->> '$."en-US"') AS acat FROM my_table""",
                "postgres": "SELECT (data ->> 'en-US') AS acat FROM my_table",
            },
        )
        self.validate_all(
            "SELECT JSON_EXTRACT_PATH_TEXT(x, k1, k2, k3) FROM t",
            read={
                "clickhouse": "SELECT JSONExtractString(x, k1, k2, k3) FROM t",
                "redshift": "SELECT JSON_EXTRACT_PATH_TEXT(x, k1, k2, k3) FROM t",
            },
            write={
                "clickhouse": "SELECT JSONExtractString(x, k1, k2, k3) FROM t",
                "postgres": "SELECT JSON_EXTRACT_PATH_TEXT(x, k1, k2, k3) FROM t",
                "redshift": "SELECT JSON_EXTRACT_PATH_TEXT(x, k1, k2, k3) FROM t",
            },
        )

        self.validate_identity("SELECT JSON_EXTRACT_PATH(x, k1, 'k2') FROM t")
        self.validate_identity("SELECT JSON_EXTRACT_PATH(x, 'k1', k2) FROM t")
        self.validate_identity("SELECT JSON_EXTRACT_PATH_TEXT(x, k1, 'k2') FROM t")

        # A root-only JSON path ($) has no keys, so pass an empty variadic array.
        self.validate_all(
            "SELECT JSON_EXTRACT_PATH(a, VARIADIC '{}') FROM t",
            read={"mysql": "SELECT JSON_EXTRACT(a, '$') FROM t"},
        )
        self.validate_all(
            "SELECT JSON_EXTRACT_PATH_TEXT(a, VARIADIC '{}') FROM t",
            read={"mysql": "SELECT JSON_EXTRACT_SCALAR(a, '$') FROM t"},
        )
        self.validate_all(
            "SELECT 'prefix' || JSON_EXTRACT_PATH_TEXT(a, VARIADIC '{}') FROM t",
            read={"postgres": "SELECT 'prefix' || JSON_EXTRACT_SCALAR(a, '$') FROM t"},
        )

        self.validate_all(
            "x #> 'y'",
            read={
                "": "JSONB_EXTRACT(x, 'y')",
            },
            write={
                "": "JSONB_EXTRACT(x, 'y')",
                "postgres": "x #> 'y'",
            },
        )
        self.validate_all(
            "x #>> 'y'",
            read={
                "": "JSONB_EXTRACT_SCALAR(x, 'y')",
            },
            write={
                "": "JSONB_EXTRACT_SCALAR(x, 'y')",
                "postgres": "x #>> 'y'",
            },
        )
        self.validate_all(
            "x -> 'y' -> 0 -> 'z'",
            write={
                "": "JSON_EXTRACT(JSON_EXTRACT(JSON_EXTRACT(x, '$.y'), '$[0]'), '$.z')",
                "postgres": "x -> 'y' -> 0 -> 'z'",
            },
        )
        self.validate_all(
            """JSON_EXTRACT_PATH('{"f2":{"f3":1},"f4":{"f5":99,"f6":"foo"}}','f4')""",
            write={
                "": """JSON_EXTRACT('{"f2":{"f3":1},"f4":{"f5":99,"f6":"foo"}}', '$.f4')""",
                "bigquery": """JSON_EXTRACT('{"f2":{"f3":1},"f4":{"f5":99,"f6":"foo"}}', '$.f4')""",
                "duckdb": """'{"f2":{"f3":1},"f4":{"f5":99,"f6":"foo"}}' -> '$.f4'""",
                "mysql": """JSON_EXTRACT('{"f2":{"f3":1},"f4":{"f5":99,"f6":"foo"}}', '$.f4')""",
                "postgres": """JSON_EXTRACT_PATH('{"f2":{"f3":1},"f4":{"f5":99,"f6":"foo"}}', 'f4')""",
                "presto": """JSON_EXTRACT('{"f2":{"f3":1},"f4":{"f5":99,"f6":"foo"}}', '$.f4')""",
                "redshift": """JSON_EXTRACT_PATH_TEXT('{"f2":{"f3":1},"f4":{"f5":99,"f6":"foo"}}', 'f4')""",
                "spark": """GET_JSON_OBJECT('{"f2":{"f3":1},"f4":{"f5":99,"f6":"foo"}}', '$.f4')""",
                "sqlite": """'{"f2":{"f3":1},"f4":{"f5":99,"f6":"foo"}}' -> '$.f4'""",
                "tsql": """ISNULL(JSON_QUERY('{"f2":{"f3":1},"f4":{"f5":99,"f6":"foo"}}', '$.f4'), JSON_VALUE('{"f2":{"f3":1},"f4":{"f5":99,"f6":"foo"}}', '$.f4'))""",
            },
        )
        self.validate_all(
            """JSON_EXTRACT_PATH_TEXT('{"farm": ["a", "b", "c"]}', 'farm', '0')""",
            read={
                "duckdb": """'{"farm": ["a", "b", "c"]}' ->> '$.farm[0]'""",
                "redshift": """JSON_EXTRACT_PATH_TEXT('{"farm": ["a", "b", "c"]}', 'farm', '0')""",
            },
            write={
                "duckdb": """'{"farm": ["a", "b", "c"]}' ->> '$.farm[0]'""",
                "postgres": """JSON_EXTRACT_PATH_TEXT('{"farm": ["a", "b", "c"]}', 'farm', '0')""",
                "redshift": """JSON_EXTRACT_PATH_TEXT('{"farm": ["a", "b", "c"]}', 'farm', '0')""",
            },
        )
        self.validate_all(
            "JSON_EXTRACT_PATH(x, 'x', 'y', 'z')",
            read={
                "duckdb": "x -> '$.x.y.z'",
                "postgres": "JSON_EXTRACT_PATH(x, 'x', 'y', 'z')",
            },
            write={
                "duckdb": "x -> '$.x.y.z'",
                "redshift": "JSON_EXTRACT_PATH_TEXT(x, 'x', 'y', 'z')",
            },
        )
        self.validate_all(
            "SELECT * FROM t TABLESAMPLE SYSTEM (50)",
            write={
                "postgres": "SELECT * FROM t TABLESAMPLE SYSTEM (50)",
                "redshift": UnsupportedError,
            },
        )
        self.validate_all(
            "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY amount)",
            write={
                "databricks": "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY amount NULLS LAST)",
                "postgres": "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY amount)",
                "presto": "SELECT APPROX_PERCENTILE(amount, 0.5)",
                "spark": "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY amount NULLS LAST)",
                "trino": "SELECT APPROX_PERCENTILE(amount, 0.5)",
            },
        )
        self.validate_all(
            "e'x'",
            write={
                "postgres": "e'x'",
                "mysql": "'x'",
                "sqlite": UnsupportedError,
            },
        )
        self.validate_all(
            "SELECT DATE_PART('minute', timestamp '2023-01-04 04:05:06.789')",
            write={
                "postgres": "SELECT DATE_PART('minute', CAST('2023-01-04 04:05:06.789' AS TIMESTAMP))",
                "redshift": "SELECT DATE_PART('minute', CAST('2023-01-04 04:05:06.789' AS TIMESTAMP))",
                "snowflake": "SELECT DATE_PART(MINUTE, CAST('2023-01-04 04:05:06.789' AS TIMESTAMP))",
            },
        )
        self.validate_all(
            "SELECT DATE_PART('month', date '20220502')",
            write={
                "postgres": "SELECT DATE_PART('month', CAST('20220502' AS DATE))",
                "redshift": "SELECT DATE_PART('month', CAST('20220502' AS DATE))",
                "snowflake": "SELECT DATE_PART(MONTH, CAST('20220502' AS DATE))",
            },
        )
        self.validate_all(
            "SELECT (DATE '2016-01-10', DATE '2016-02-01') OVERLAPS (DATE '2016-01-20', DATE '2016-02-10')",
            write={
                "postgres": "SELECT (CAST('2016-01-10' AS DATE), CAST('2016-02-01' AS DATE)) OVERLAPS (CAST('2016-01-20' AS DATE), CAST('2016-02-10' AS DATE))",
                "tsql": "SELECT (CAST('2016-01-10' AS DATE), CAST('2016-02-01' AS DATE)) OVERLAPS (CAST('2016-01-20' AS DATE), CAST('2016-02-10' AS DATE))",
            },
        )
        self.validate_all(
            "SELECT DATE_PART('epoch', CAST('2023-01-04 04:05:06.789' AS TIMESTAMP))",
            read={
                "": "SELECT TIME_TO_UNIX(TIMESTAMP '2023-01-04 04:05:06.789')",
            },
        )
        self.validate_all(
            "x ^ y",
            write={
                "": "POWER(x, y)",
                "postgres": "POWER(x, y)",
            },
        )
        self.validate_all(
            "x # y",
            write={
                "": "x ^ y",
                "postgres": "x # y",
            },
        )
        self.validate_all(
            "SELECT GENERATE_SERIES(1, 5)",
            write={
                "bigquery": "SELECT _gen_series_value FROM UNNEST(GENERATE_ARRAY(1, 5)) AS _gen_series_value",
                "postgres": "SELECT GENERATE_SERIES(1, 5)",
            },
        )
        self.validate_all(
            "SELECT GENERATE_SERIES(1, 5) AS x",
            write={
                "bigquery": "SELECT x FROM UNNEST(GENERATE_ARRAY(1, 5)) AS x",
                "postgres": "SELECT GENERATE_SERIES(1, 5) AS x",
            },
        )
        self.validate_all(
            "SELECT GENERATE_SERIES(1, 5) AS x WHERE x > 2 ORDER BY x DESC LIMIT 3",
            write={
                "bigquery": "SELECT x FROM UNNEST(GENERATE_ARRAY(1, 5)) AS x WHERE x > 2 ORDER BY x DESC NULLS FIRST LIMIT 3",
                "postgres": "SELECT GENERATE_SERIES(1, 5) AS x WHERE x > 2 ORDER BY x DESC LIMIT 3",
            },
        )
        self.validate_all(
            "SELECT y, GENERATE_SERIES(1, 3) AS g FROM t",
            write={
                "bigquery": "SELECT y, g FROM t CROSS JOIN UNNEST(GENERATE_ARRAY(1, 3)) AS g",
                "postgres": "SELECT y, GENERATE_SERIES(1, 3) AS g FROM t",
            },
        )
        self.validate_all(
            "SELECT GENERATE_SERIES(1, 2) AS a, GENERATE_SERIES(11, 13) AS b",
            write={
                "bigquery": "SELECT a, b FROM UNNEST(GENERATE_ARRAY(1, 2)) AS a CROSS JOIN UNNEST(GENERATE_ARRAY(11, 13)) AS b",
                "postgres": "SELECT GENERATE_SERIES(1, 2) AS a, GENERATE_SERIES(11, 13) AS b",
            },
        )
        self.validate_all(
            "SELECT y, GENERATE_SERIES(1, 2) AS a, GENERATE_SERIES(11, 13) AS b FROM t",
            write={
                "bigquery": "SELECT y, a, b FROM t CROSS JOIN UNNEST(GENERATE_ARRAY(1, 2)) AS a CROSS JOIN UNNEST(GENERATE_ARRAY(11, 13)) AS b",
                "postgres": "SELECT y, GENERATE_SERIES(1, 2) AS a, GENERATE_SERIES(11, 13) AS b FROM t",
            },
        )
        self.validate_all(
            "WITH dates AS (SELECT GENERATE_SERIES('2020-01-01'::DATE, '2024-01-01'::DATE, '1 day'::INTERVAL) AS date), date_table AS (SELECT DISTINCT DATE_TRUNC('MONTH', date) AS date FROM dates) SELECT * FROM date_table",
            write={
                "duckdb": "WITH dates AS (SELECT UNNEST(GENERATE_SERIES(CAST('2020-01-01' AS DATE), CAST('2024-01-01' AS DATE), CAST('1 day' AS INTERVAL))) AS date), date_table AS (SELECT DISTINCT DATE_TRUNC('MONTH', date) AS date FROM dates) SELECT * FROM date_table",
                "postgres": "WITH dates AS (SELECT GENERATE_SERIES(CAST('2020-01-01' AS DATE), CAST('2024-01-01' AS DATE), CAST('1 day' AS INTERVAL)) AS date), date_table AS (SELECT DISTINCT DATE_TRUNC('MONTH', date) AS date FROM dates) SELECT * FROM date_table",
            },
        )
        self.validate_all(
            "GENERATE_SERIES(a, b, '  2   days  ')",
            write={
                "postgres": "GENERATE_SERIES(a, b, INTERVAL '2 DAYS')",
                "presto": "UNNEST(SEQUENCE(a, b, INTERVAL '2' DAY))",
                "trino": "UNNEST(SEQUENCE(a, b, INTERVAL '2' DAY))",
            },
        )
        self.validate_all(
            "GENERATE_SERIES('2019-01-01'::TIMESTAMP, NOW(), '1day')",
            write={
                "databricks": "EXPLODE(SEQUENCE(CAST('2019-01-01' AS TIMESTAMP), CAST(CURRENT_TIMESTAMP() AS TIMESTAMP), INTERVAL '1' DAY))",
                "hive": "EXPLODE(SEQUENCE(CAST('2019-01-01' AS TIMESTAMP), CAST(CURRENT_TIMESTAMP() AS TIMESTAMP), INTERVAL '1' DAY))",
                "postgres": "GENERATE_SERIES(CAST('2019-01-01' AS TIMESTAMP), CURRENT_TIMESTAMP, INTERVAL '1 DAY')",
                "presto": "UNNEST(SEQUENCE(CAST('2019-01-01' AS TIMESTAMP), CAST(CURRENT_TIMESTAMP AS TIMESTAMP), INTERVAL '1' DAY))",
                "spark": "EXPLODE(SEQUENCE(CAST('2019-01-01' AS TIMESTAMP), CAST(CURRENT_TIMESTAMP() AS TIMESTAMP), INTERVAL '1' DAY))",
                "spark2": "EXPLODE(SEQUENCE(CAST('2019-01-01' AS TIMESTAMP), CAST(CURRENT_TIMESTAMP() AS TIMESTAMP), INTERVAL '1' DAY))",
                "trino": "UNNEST(SEQUENCE(CAST('2019-01-01' AS TIMESTAMP), CAST(CURRENT_TIMESTAMP AS TIMESTAMP), INTERVAL '1' DAY))",
            },
        )
        self.validate_all(
            "SELECT * FROM GENERATE_SERIES(a, b)",
            read={
                "tsql": "SELECT * FROM GENERATE_SERIES(a, b)",
            },
            write={
                "databricks": "SELECT * FROM EXPLODE(SEQUENCE(a, b))",
                "hive": "SELECT * FROM EXPLODE(SEQUENCE(a, b))",
                "postgres": "SELECT * FROM GENERATE_SERIES(a, b)",
                "presto": "SELECT * FROM UNNEST(SEQUENCE(a, b))",
                "spark": "SELECT * FROM EXPLODE(SEQUENCE(a, b))",
                "spark2": "SELECT * FROM EXPLODE(SEQUENCE(a, b))",
                "trino": "SELECT * FROM UNNEST(SEQUENCE(a, b))",
                "tsql": "SELECT * FROM GENERATE_SERIES(a, b)",
            },
        )
        self.validate_all(
            "SELECT * FROM t CROSS JOIN GENERATE_SERIES(2, 4)",
            write={
                "postgres": "SELECT * FROM t CROSS JOIN GENERATE_SERIES(2, 4)",
                "presto": "SELECT * FROM t CROSS JOIN UNNEST(SEQUENCE(2, 4))",
                "trino": "SELECT * FROM t CROSS JOIN UNNEST(SEQUENCE(2, 4))",
                "tsql": "SELECT * FROM t CROSS JOIN GENERATE_SERIES(2, 4)",
            },
        )
        self.validate_all(
            "SELECT * FROM t CROSS JOIN GENERATE_SERIES(2, 4) AS s",
            write={
                "postgres": "SELECT * FROM t CROSS JOIN GENERATE_SERIES(2, 4) AS s",
                "presto": "SELECT * FROM t CROSS JOIN UNNEST(SEQUENCE(2, 4)) AS _u(s)",
                "trino": "SELECT * FROM t CROSS JOIN UNNEST(SEQUENCE(2, 4)) AS _u(s)",
                "tsql": "SELECT * FROM t CROSS JOIN GENERATE_SERIES(2, 4) AS s",
            },
        )
        self.validate_all(
            "SELECT * FROM x FETCH 1 ROW",
            write={
                "postgres": "SELECT * FROM x FETCH FIRST 1 ROWS ONLY",
                "presto": "SELECT * FROM x FETCH FIRST 1 ROWS ONLY",
                "hive": "SELECT * FROM x LIMIT 1",
                "spark": "SELECT * FROM x LIMIT 1",
                "sqlite": "SELECT * FROM x LIMIT 1",
            },
        )
        self.validate_all(
            "SELECT fname, lname, age FROM person ORDER BY age DESC NULLS FIRST, fname ASC NULLS LAST, lname",
            write={
                "postgres": "SELECT fname, lname, age FROM person ORDER BY age DESC, fname ASC, lname",
                "presto": "SELECT fname, lname, age FROM person ORDER BY age DESC NULLS FIRST, fname ASC, lname",
                "hive": "SELECT fname, lname, age FROM person ORDER BY age DESC NULLS FIRST, fname ASC NULLS LAST, lname NULLS LAST",
                "spark": "SELECT fname, lname, age FROM person ORDER BY age DESC NULLS FIRST, fname ASC NULLS LAST, lname NULLS LAST",
            },
        )
        self.validate_all(
            "SELECT CASE WHEN SUBSTRING('abcdefg' FROM 1 FOR 2) IN ('ab') THEN 1 ELSE 0 END",
            write={
                "hive": "SELECT CASE WHEN SUBSTRING('abcdefg', 1, 2) IN ('ab') THEN 1 ELSE 0 END",
                "spark": "SELECT CASE WHEN SUBSTRING('abcdefg', 1, 2) IN ('ab') THEN 1 ELSE 0 END",
            },
        )
        self.validate_all(
            "SELECT * FROM x WHERE SUBSTRING(col1 FROM 3 + LENGTH(col1) - 10 FOR 10) IN (col2)",
            write={
                "hive": "SELECT * FROM x WHERE SUBSTRING(col1, 3 + LENGTH(col1) - 10, 10) IN (col2)",
                "spark": "SELECT * FROM x WHERE SUBSTRING(col1, 3 + LENGTH(col1) - 10, 10) IN (col2)",
            },
        )
        self.validate_all(
            "SELECT TRIM(BOTH ' XXX ')",
            write={
                "mysql": "SELECT TRIM(' XXX ')",
                "postgres": "SELECT TRIM(' XXX ')",
                "hive": "SELECT TRIM(' XXX ')",
            },
        )
        self.validate_all(
            "TRIM(LEADING FROM ' XXX ')",
            write={
                "mysql": "LTRIM(' XXX ')",
                "postgres": "LTRIM(' XXX ')",
                "hive": "LTRIM(' XXX ')",
                "presto": "LTRIM(' XXX ')",
            },
        )
        self.validate_all(
            "TRIM(TRAILING FROM ' XXX ')",
            write={
                "mysql": "RTRIM(' XXX ')",
                "postgres": "RTRIM(' XXX ')",
                "hive": "RTRIM(' XXX ')",
                "presto": "RTRIM(' XXX ')",
            },
        )
        self.validate_all(
            "TRIM(BOTH 'as' FROM 'as string as')",
            write={
                "postgres": "TRIM(BOTH 'as' FROM 'as string as')",
                "spark": "TRIM(BOTH 'as' FROM 'as string as')",
            },
        )
        self.validate_identity(
            """SELECT TRIM(LEADING ' XXX ' COLLATE "de_DE")""",
            """SELECT LTRIM(' XXX ' COLLATE "de_DE")""",
        )
        self.validate_identity(
            """SELECT TRIM(TRAILING ' XXX ' COLLATE "de_DE")""",
            """SELECT RTRIM(' XXX ' COLLATE "de_DE")""",
        )
        self.validate_identity("LEVENSHTEIN(col1, col2)")
        self.validate_identity("LEVENSHTEIN_LESS_EQUAL(col1, col2, 1)")
        self.validate_identity("LEVENSHTEIN(col1, col2, 1, 2, 3)")
        self.validate_identity("LEVENSHTEIN_LESS_EQUAL(col1, col2, 1, 2, 3, 4)")

        self.validate_all(
            """'{"a":1,"b":2}'::json->'b'""",
            write={
                "postgres": """CAST('{"a":1,"b":2}' AS JSON) -> 'b'""",
                "redshift": """JSON_EXTRACT_PATH_TEXT('{"a":1,"b":2}', 'b')""",
            },
        )
        self.validate_all(
            """merge into x as x using (select id) as y on a = b WHEN matched then update set X."A" = y.b""",
            write={
                "postgres": """MERGE INTO x AS x USING (SELECT id) AS y ON a = b WHEN MATCHED THEN UPDATE SET "A" = y.b""",
                "trino": """MERGE INTO x AS x USING (SELECT id) AS y ON a = b WHEN MATCHED THEN UPDATE SET "A" = y.b""",
                "snowflake": """MERGE INTO x AS x USING (SELECT id) AS y ON a = b WHEN MATCHED THEN UPDATE SET X."A" = y.b""",
            },
        )
        self.validate_all(
            "merge into x as z using (select id) as y on a = b WHEN matched then update set X.a = y.b",
            write={
                "postgres": "MERGE INTO x AS z USING (SELECT id) AS y ON a = b WHEN MATCHED THEN UPDATE SET a = y.b",
                "snowflake": "MERGE INTO x AS z USING (SELECT id) AS y ON a = b WHEN MATCHED THEN UPDATE SET X.a = y.b",
            },
        )
        self.validate_all(
            "merge into x as z using (select id) as y on a = b WHEN matched then update set Z.a = y.b",
            write={
                "postgres": "MERGE INTO x AS z USING (SELECT id) AS y ON a = b WHEN MATCHED THEN UPDATE SET a = y.b",
                "snowflake": "MERGE INTO x AS z USING (SELECT id) AS y ON a = b WHEN MATCHED THEN UPDATE SET Z.a = y.b",
            },
        )
        self.validate_all(
            "merge into x using (select id) as y on a = b WHEN matched then update set x.a = y.b",
            write={
                "postgres": "MERGE INTO x USING (SELECT id) AS y ON a = b WHEN MATCHED THEN UPDATE SET a = y.b",
                "snowflake": "MERGE INTO x USING (SELECT id) AS y ON a = b WHEN MATCHED THEN UPDATE SET x.a = y.b",
            },
        )
        self.validate_all(
            "x / y ^ z",
            write={
                "": "x / POWER(y, z)",
                "postgres": "x / POWER(y, z)",
            },
        )
        self.validate_all(
            "CAST(x AS NAME)",
            read={
                "redshift": "CAST(x AS NAME)",
            },
            write={
                "postgres": "CAST(x AS NAME)",
                "redshift": "CAST(x AS NAME)",
            },
        )
        self.assertIsInstance(self.parse_one("id::UUID"), exp.Cast)

        self.validate_identity('1::"int"', "CAST(1 AS INT)").to.is_type(exp.DataType.Type.INT)
        self.validate_identity(
            '1::"udt"', 'CAST(1 AS "udt")'
        ).to.this == exp.DataType.Type.USERDEFINED

        # The one-byte "char" type is not CHAR, so its quotes have to be preserved
        self.validate_identity('CAST(65 AS "char")')
        self.validate_identity('65::"char"', 'CAST(65 AS "char")')
        self.validate_identity('CAST(x AS "char"[])')
        self.validate_identity('CAST(x AS "CHAR")', "CAST(x AS CHAR)")
        self.assertEqual(
            self.parse_one('CAST(65 AS "char")').to.this, exp.DataType.Type.USERDEFINED
        )

        self.validate_identity(
            "COPY tbl (col1, col2) FROM 'file' WITH (FORMAT format, HEADER MATCH, FREEZE TRUE)"
        )
        self.validate_identity(
            "COPY tbl (col1, col2) TO 'file' WITH (FORMAT format, HEADER MATCH, FREEZE TRUE)"
        )
        self.validate_identity(
            "COPY (SELECT * FROM t) TO 'file' WITH (FORMAT format, HEADER MATCH, FREEZE TRUE)"
        )
        self.validate_identity("cast(a as FLOAT)", "CAST(a AS DOUBLE PRECISION)")
        self.validate_identity("cast(a as FLOAT8)", "CAST(a AS DOUBLE PRECISION)")
        self.validate_identity("cast(a as FLOAT4)", "CAST(a AS REAL)")

        self.validate_all(
            "1 / DIV(4, 2)",
            read={
                "postgres": "1 / DIV(4, 2)",
            },
            write={
                "sqlite": "1 / CAST(CAST(CAST(4 AS REAL) / 2 AS INTEGER) AS REAL)",
                "duckdb": "1 / CAST(4 // 2 AS DECIMAL)",
                "bigquery": "1 / CAST(DIV(4, 2) AS NUMERIC)",
            },
        )
        self.validate_all(
            "CAST(DIV(4, 2) AS DECIMAL(5, 3))",
            read={
                "duckdb": "CAST(4 // 2 AS DECIMAL(5, 3))",
            },
            write={
                "duckdb": "CAST(CAST(4 // 2 AS DECIMAL) AS DECIMAL(5, 3))",
                "postgres": "CAST(DIV(4, 2) AS DECIMAL(5, 3))",
            },
        )

        self.validate_all(
            "SELECT TO_DATE('01/01/2000', 'MM/DD/YYYY')",
            write={
                "duckdb": "SELECT CAST(STRPTIME('01/01/2000', '%m/%d/%Y') AS DATE)",
                "postgres": "SELECT TO_DATE('01/01/2000', 'MM/DD/YYYY')",
            },
        )
        self.validate_all(
            "SELECT TO_CHAR(x, 'IYYY-IW')",
            read={
                "duckdb": "SELECT STRFTIME(x, '%G-%V')",
                "postgres": "SELECT TO_CHAR(x, 'iyyy-iw')",
            },
            write={
                "duckdb": "SELECT STRFTIME(x, '%G-%V')",
                "postgres": "SELECT TO_CHAR(x, 'IYYY-IW')",
            },
        )

        self.validate_identity(
            'SELECT js, js IS JSON AS "json?", js IS JSON VALUE AS "scalar?", js IS JSON SCALAR AS "scalar?", js IS JSON OBJECT AS "object?", js IS JSON ARRAY AS "array?" FROM t'
        )
        self.validate_identity(
            'SELECT js, js IS JSON ARRAY WITH UNIQUE KEYS AS "array w. UK?", js IS JSON ARRAY WITHOUT UNIQUE KEYS AS "array w/o UK?", js IS JSON ARRAY UNIQUE KEYS AS "array w UK 2?" FROM t'
        )
        self.validate_identity(
            "MERGE INTO target_table USING source_table AS source ON target.id = source.id WHEN MATCHED THEN DO NOTHING WHEN NOT MATCHED THEN DO NOTHING RETURNING MERGE_ACTION(), *"
        )
        self.validate_identity(
            "SELECT 1 FROM ((VALUES (1)) AS vals(id) LEFT OUTER JOIN tbl ON vals.id = tbl.id)"
        )
        self.validate_identity("SELECT OVERLAY(a PLACING b FROM 1)")
        self.validate_identity("SELECT OVERLAY(a PLACING b FROM 1 FOR 1)")
        self.validate_identity("ARRAY[1, 2, 3] && ARRAY[1, 2]").assert_is(exp.ArrayOverlaps)

        self.validate_all(
            """SELECT JSONB_EXISTS('{"a": [1,2,3]}', 'a')""",
            write={
                "postgres": """SELECT JSONB_EXISTS('{"a": [1,2,3]}', 'a')""",
                "duckdb": """SELECT JSON_EXISTS('{"a": [1,2,3]}', '$.a')""",
            },
        )
        self.validate_all(
            "WITH t AS (SELECT ARRAY[1, 2, 3] AS col) SELECT * FROM t WHERE 1 <= ANY(col) AND 2 = ANY(col)",
            write={
                "postgres": "WITH t AS (SELECT ARRAY[1, 2, 3] AS col) SELECT * FROM t WHERE 1 <= ANY(col) AND 2 = ANY(col)",
                "hive": "WITH t AS (SELECT ARRAY(1, 2, 3) AS col) SELECT * FROM t WHERE EXISTS(col, x -> 1 <= x) AND EXISTS(col, x -> 2 = x)",
                "spark2": "WITH t AS (SELECT ARRAY(1, 2, 3) AS col) SELECT * FROM t WHERE EXISTS(col, x -> 1 <= x) AND EXISTS(col, x -> 2 = x)",
                "spark": "WITH t AS (SELECT ARRAY(1, 2, 3) AS col) SELECT * FROM t WHERE EXISTS(col, x -> 1 <= x) AND EXISTS(col, x -> 2 = x)",
                "databricks": "WITH t AS (SELECT ARRAY(1, 2, 3) AS col) SELECT * FROM t WHERE EXISTS(col, x -> 1 <= x) AND EXISTS(col, x -> 2 = x)",
            },
        )

        self.validate_identity(
            "/*+ some comment*/ SELECT b.foo, b.bar FROM baz AS b",
            "/* + some comment */ SELECT b.foo, b.bar FROM baz AS b",
        )

        self.validate_identity(
            "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY a) FILTER(WHERE CAST(b AS BOOLEAN)) AS mean_value FROM (VALUES (0, 't')) AS fake_data(a, b)"
        )

        self.validate_all(
            "SELECT JSON_OBJECT_AGG(k, v) FROM t",
            read={
                "postgres": "SELECT JSON_OBJECTAGG(k VALUE v) FROM t",
                "mysql": "SELECT JSON_OBJECTAGG(k, v) FROM t",
                "oracle": "SELECT JSON_OBJECTAGG(KEY k VALUE v) FROM t",
            },
            write={
                "postgres": "SELECT JSON_OBJECT_AGG(k, v) FROM t",
                "duckdb": "SELECT JSON_GROUP_OBJECT(k, v) FROM t",
            },
        )
        self.validate_identity("SELECT JSON_OBJECTAGG(k: v ABSENT ON NULL) FROM t")
        self.validate_identity("SELECT JSON_OBJECTAGG(k: v WITHOUT UNIQUE KEYS) FROM t")
        self.validate_identity("SELECT JSON_OBJECTAGG(k: v FORMAT JSON) FROM t")
        self.validate_identity(
            "SELECT JSON_OBJECTAGG(k: v RETURNING BYTEA FORMAT JSON ENCODING UTF8) FROM t"
        )

        self.validate_all(
            "SELECT JSONB_OBJECT_AGG(k, v) FROM t",
            write={
                "postgres": "SELECT JSONB_OBJECT_AGG(k, v) FROM t",
                "duckdb": "SELECT JSON_GROUP_OBJECT(k, v) FROM t",
            },
        )

        self.validate_all(
            "SELECT DATE_BIN('30 days', timestamp_col, (SELECT MIN(TIMESTAMP) from table)) FROM table",
            write={
                "postgres": "SELECT DATE_BIN('30 days', timestamp_col, (SELECT MIN(TIMESTAMP) FROM table)) FROM table",
                "duckdb": 'SELECT TIME_BUCKET(\'30 days\', timestamp_col, (SELECT MIN(TIMESTAMP) FROM "table")) FROM "table"',
            },
        )

        # Postgres introduced ANY_VALUE in version 16
        self.validate_all(
            "SELECT ANY_VALUE(1) AS col",
            write={
                "postgres": "SELECT ANY_VALUE(1) AS col",
                "postgres, version=16": "SELECT ANY_VALUE(1) AS col",
                "postgres, version=17.5": "SELECT ANY_VALUE(1) AS col",
                "postgres, version=15": "SELECT MAX(1) AS col",
                "postgres, version=13.9": "SELECT MAX(1) AS col",
            },
        )

        self.validate_identity("SELECT * FROM foo WHERE id = %s")
        self.validate_identity("SELECT * FROM foo WHERE id = %(id_param)s")
        self.validate_identity("SELECT * FROM foo WHERE id = ?")

        self.validate_identity("a ? b").assert_is(exp.JSONBContainsTopKey)

        # `@>` is polymorphic in Postgres (arrays, ranges, jsonb), so it parses to ArrayContainsAll
        self.validate_identity("a @> b").assert_is(exp.ArrayContainsAll)

        self.validate_identity("a ^@ b", "STARTS_WITH(a, b)")

        self.validate_identity("a ?| b").assert_is(exp.JSONBContainsAnyTopKeys)
        self.validate_identity(
            """SELECT '{"a":1, "b":2, "c":3}'::jsonb ?| array['b', 'c']""",
            """SELECT CAST('{"a":1, "b":2, "c":3}' AS JSONB) ?| ARRAY['b', 'c']""",
        )

        self.validate_identity("a ?& b").assert_is(exp.JSONBContainsAllTopKeys)
        self.validate_identity(
            """SELECT '["a", "b"]'::jsonb ?& array['a', 'b']""",
            """SELECT CAST('["a", "b"]' AS JSONB) ?& ARRAY['a', 'b']""",
        )

        self.validate_identity("a #- b").assert_is(exp.JSONBDeleteAtPath)
        self.validate_identity(
            """SELECT '["a", {"b":1}]'::jsonb #- '{1,b}'""",
            """SELECT CAST('["a", {"b":1}]' AS JSONB) #- '{1,b}'""",
        )

        self.validate_identity("SELECT JSON_AGG(DISTINCT name) FROM users")
        self.validate_identity(
            "SELECT JSON_AGG(c1 ORDER BY c1) FROM (VALUES ('c'), ('b'), ('a')) AS t(c1)"
        )
        self.validate_identity(
            "SELECT JSON_AGG(DISTINCT c1 ORDER BY c1) FROM (VALUES ('c'), ('b'), ('a')) AS t(c1)"
        )
        self.validate_all(
            "SELECT REGEXP_REPLACE('aaa', 'a', 'b')",
            read={
                "postgres": "SELECT REGEXP_REPLACE('aaa', 'a', 'b')",
                "duckdb": "SELECT REGEXP_REPLACE('aaa', 'a', 'b')",
            },
            write={
                "duckdb": "SELECT REGEXP_REPLACE('aaa', 'a', 'b')",
            },
        )

        self.validate_all(
            "SELECT TO_CHAR(foo, bar)",
            read={
                "redshift": "SELECT TO_CHAR(foo, bar)",
            },
            write={
                "postgres": "SELECT TO_CHAR(foo, bar)",
                "redshift": "SELECT TO_CHAR(foo, bar)",
            },
        )
        self.validate_all(
            "CREATE TABLE table1 (a INT, b INT, PRIMARY KEY (a))",
            read={
                "sqlite": "CREATE TABLE table1 (a INT, b INT, PRIMARY KEY (a))",
                "postgres": "CREATE TABLE table1 (a INT, b INT, PRIMARY KEY (a))",
            },
        )
        self.validate_identity("SELECT NUMRANGE(1.1, 2.2) -|- NUMRANGE(2.2, 3.3)")
        self.validate_identity(
            "SELECT SLOPE(point '(4,4)', point '(0,0)')",
            "SELECT SLOPE(CAST('(4,4)' AS POINT), CAST('(0,0)' AS POINT))",
        )

        width_bucket = self.validate_identity("WIDTH_BUCKET(10, ARRAY[5, 15])")
        self.assertIsNotNone(width_bucket.args.get("threshold"))

        width_bucket = self.validate_identity("WIDTH_BUCKET(10, 5, 15, 25)")
        self.assertIsNone(width_bucket.args.get("threshold"))

        self.validate_all(
            "UPDATE foo SET a = bar.a, b = bar.b FROM bar WHERE foo.id = bar.id",
            write={
                "postgres": "UPDATE foo SET a = bar.a, b = bar.b FROM bar WHERE foo.id = bar.id",
                "doris": "UPDATE foo SET a = bar.a, b = bar.b FROM bar WHERE foo.id = bar.id",
                "starrocks": "UPDATE foo SET a = bar.a, b = bar.b FROM bar WHERE foo.id = bar.id",
                "mysql": "UPDATE foo JOIN bar ON TRUE SET foo.a = bar.a, foo.b = bar.b WHERE foo.id = bar.id",
                "singlestore": "UPDATE foo JOIN bar ON TRUE SET foo.a = bar.a, foo.b = bar.b WHERE foo.id = bar.id",
            },
        )

        self.validate_identity("SELECT MLEAST(VARIADIC ARRAY[10, -1, 5, 4.4])")
        self.validate_identity(
            "SELECT MLEAST(VARIADIC ARRAY[]::numeric[])",
            "SELECT MLEAST(VARIADIC CAST(ARRAY[] AS DECIMAL[]))",
        )
        self.validate_identity(
            "SELECT * FROM schema_name.table_name st WHERE JSON_EXTRACT_PATH_TEXT((st.data)::json, variadic array['test'::text]) = 'test'::text",
            "SELECT * FROM schema_name.table_name AS st WHERE JSON_EXTRACT_PATH_TEXT(CAST((st.data) AS JSON), VARIADIC ARRAY[CAST('test' AS TEXT)]) = CAST('test' AS TEXT)",
        )

    def test_ddl(self):
        # Checks that user-defined types are parsed into DataType instead of Identifier
        self.parse_one("CREATE TABLE t (a udt)").this.expressions[0].args["kind"].assert_is(
            exp.DataType
        )

        create_type = self.validate_identity(
            "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')"
        ).assert_is(exp.Create)
        self.assertTrue(create_type.expression.assert_is(exp.DataType).is_type(exp.DType.ENUM))

        self.validate_identity("CREATE TYPE mood AS ENUM ()").assert_is(exp.Create)

        self.validate_identity(
            "CREATE VIEW v AS SELECT * FROM start WITH CHECK OPTION", check_command_warning=True
        )
        self.validate_identity("CREATE VIEW start WITH (security_barrier=TRUE) AS SELECT 1")

        create_type = self.validate_identity(
            "CREATE TYPE inventory_item AS (name TEXT, supplier_id INT, price DECIMAL)"
        ).assert_is(exp.Create)
        create_type.expression.assert_is(exp.Schema)

        self.validate_identity("CREATE TYPE public.mood AS ENUM ('sad', 'ok')").assert_is(
            exp.Create
        )

        self.validate_identity("CREATE TYPE widget", check_command_warning=True)
        self.validate_identity(
            "CREATE TYPE float8range AS RANGE (subtype = float8, subtype_diff = float8mi)",
            check_command_warning=True,
        )

        # Checks that OID is parsed into a DataType (ObjectIdentifier)
        self.assertIsInstance(
            self.parse_one("CREATE TABLE p.t (c oid)").find(exp.DataType), exp.ObjectIdentifier
        )

        expr = self.parse_one("CREATE TABLE t (x INTERVAL day)")
        cdef = expr.find(exp.ColumnDef)
        cdef.args["kind"].assert_is(exp.DataType)
        self.assertEqual(expr.sql(dialect="postgres"), "CREATE TABLE t (x INTERVAL DAY)")

        self.validate_identity('ALTER INDEX "IX_Ratings_Column1" RENAME TO "IX_Ratings_Column2"')
        self.validate_identity('CREATE TABLE x (a TEXT COLLATE "de_DE")')
        self.validate_identity('CREATE TABLE x (a TEXT COLLATE pg_catalog."default")')
        self.validate_identity("CREATE TABLE t (col INT[3][5])")
        self.validate_identity("CREATE TABLE t (col INT[3])")
        self.validate_identity("CREATE INDEX IF NOT EXISTS ON t(c)")
        self.validate_identity("CREATE INDEX et_vid_idx ON et(vid) INCLUDE (fid)")
        self.validate_identity("CREATE INDEX idx_x ON x USING BTREE(x, y) WHERE (NOT y IS NULL)")
        self.validate_identity("CREATE TABLE test (elems JSONB[])")
        self.validate_identity("CREATE TABLE public.y (x TSTZRANGE NOT NULL)")
        self.validate_identity("CREATE TABLE test (foo HSTORE)")
        self.validate_identity("CREATE TABLE test (foo JSONB)")
        self.validate_identity("CREATE TABLE test (foo VARCHAR(64)[])")
        self.validate_identity("CREATE TABLE test (foo INT) PARTITION BY HASH(foo)")
        self.validate_identity("INSERT INTO x VALUES (1, 'a', 2.0) RETURNING a")
        self.validate_identity("INSERT INTO x VALUES (1, 'a', 2.0) RETURNING a, b")
        self.validate_identity("INSERT INTO x VALUES (1, 'a', 2.0) RETURNING *")
        self.validate_identity("UPDATE tbl_name SET foo = 123 RETURNING a")
        self.validate_identity("UPDATE t SET (b, c) = (3, 4), xs[1] = 7")
        self.validate_identity("CREATE TABLE cities_partdef PARTITION OF cities DEFAULT")
        self.validate_identity("CREATE TABLE t (c CHAR(2) UNIQUE NOT NULL) INHERITS (t1)")
        self.validate_identity("CREATE TABLE s.t (c CHAR(2) UNIQUE NOT NULL) INHERITS (s.t1, s.t2)")
        self.validate_identity("CREATE FUNCTION x(INT) RETURNS INT SET search_path = 'public'")
        self.validate_identity("TRUNCATE TABLE t1 CONTINUE IDENTITY")
        self.validate_identity("TRUNCATE TABLE t1 RESTART IDENTITY")
        self.validate_identity("TRUNCATE TABLE t1 CASCADE")
        self.validate_identity("TRUNCATE TABLE t1 RESTRICT")
        self.validate_identity("TRUNCATE TABLE t1 CONTINUE IDENTITY CASCADE")
        self.validate_identity("TRUNCATE TABLE t1 RESTART IDENTITY RESTRICT")
        self.validate_identity("ALTER TABLE t1 SET LOGGED")
        self.validate_identity("ALTER TABLE t1 SET UNLOGGED")
        self.validate_identity("ALTER TABLE t1 SET WITHOUT CLUSTER")
        self.validate_identity("ALTER TABLE t1 SET WITHOUT OIDS")
        self.validate_identity("ALTER TABLE t1 SET ACCESS METHOD method")
        self.validate_identity("ALTER TABLE t1 SET TABLESPACE tablespace")
        self.validate_identity("ALTER TABLE t1 SET (fillfactor = 5, autovacuum_enabled = TRUE)")
        self.validate_identity(
            "INSERT INTO book (isbn, title) VALUES ($1, $2) ON CONFLICT(isbn) WHERE deleted_at IS NULL DO UPDATE SET title = EXCLUDED.title RETURNING id, isbn"
        )
        self.validate_identity(
            "INSERT INTO newtable AS t(a, b, c) VALUES (1, 2, 3) ON CONFLICT(c) DO UPDATE SET a = t.a + 1 WHERE t.a < 1",
            "INSERT INTO newtable AS t (a, b, c) VALUES (1, 2, 3) ON CONFLICT(c) DO UPDATE SET a = t.a + 1 WHERE t.a < 1",
        )
        self.validate_identity(
            "INSERT INTO t (id, a) VALUES (1, FALSE) ON CONFLICT(id) DO UPDATE SET a = t.x OR t.y, b = t.x AND t.y WHERE t.id = 1 RETURNING a"
        )
        self.validate_identity(
            "INSERT INTO tbl (a, b) VALUES (1, 'x') ON CONFLICT(a, LOWER(b)) DO UPDATE SET b = excluded.b"
        )
        self.validate_identity(
            "ALTER TABLE tested_table ADD CONSTRAINT unique_example UNIQUE (column_name) NOT VALID"
        )
        self.validate_identity(
            "CREATE FUNCTION pymax(a INT, b INT) RETURNS INT LANGUAGE plpython3u AS $$\n  if a > b:\n    return a\n  return b\n$$",
        )
        self.validate_identity(
            "CREATE TABLE t (vid INT NOT NULL, CONSTRAINT ht_vid_nid_fid_idx EXCLUDE (INT4RANGE(vid, nid) WITH &&, INT4RANGE(fid, fid, '[]') WITH &&))"
        )
        self.validate_identity("CREATE TABLE t (i INT, a TEXT, PRIMARY KEY (i) INCLUDE (a))")
        self.validate_identity(
            "CREATE TABLE t (i INT, PRIMARY KEY (i), EXCLUDE USING gist(col varchar_pattern_ops DESC NULLS LAST WITH &&) WITH (sp1=1, sp2=2))"
        )
        self.validate_identity(
            "CREATE TABLE t (i INT, EXCLUDE USING btree(INT4RANGE(vid, nid, '[]') ASC NULLS FIRST WITH &&) INCLUDE (col1, col2))"
        )
        self.validate_identity(
            "CREATE TABLE t (i INT, EXCLUDE USING gin(col1 WITH &&, col2 WITH ||) USING INDEX TABLESPACE tablespace WHERE (id > 5))"
        )
        self.validate_identity(
            "CREATE TABLE A (LIKE B INCLUDING CONSTRAINT INCLUDING COMPRESSION EXCLUDING COMMENTS)"
        )
        self.validate_identity(
            "CREATE TABLE cust_part3 PARTITION OF customers FOR VALUES WITH (MODULUS 3, REMAINDER 2)"
        )
        self.validate_identity(
            "CREATE TABLE measurement_y2016m07 PARTITION OF measurement (unitsales DEFAULT 0) FOR VALUES FROM ('2016-07-01') TO ('2016-08-01')"
        )
        self.validate_identity(
            "CREATE TABLE measurement_ym_older PARTITION OF measurement_year_month FOR VALUES FROM (MINVALUE, MINVALUE) TO (2016, 11)"
        )
        self.validate_identity(
            "CREATE TABLE measurement_ym_y2016m11 PARTITION OF measurement_year_month FOR VALUES FROM (2016, 11) TO (2016, 12)"
        )
        self.validate_identity(
            "CREATE TABLE cities_ab PARTITION OF cities (CONSTRAINT city_id_nonzero CHECK (city_id <> 0)) FOR VALUES IN ('a', 'b')"
        )
        self.validate_identity(
            "CREATE TABLE cities_ab PARTITION OF cities (CONSTRAINT city_id_nonzero CHECK (city_id <> 0)) FOR VALUES IN ('a', 'b') PARTITION BY RANGE(population)"
        )
        self.validate_identity(
            "CREATE INDEX foo ON bar.baz USING btree(col1 varchar_pattern_ops ASC, col2)"
        )
        self.validate_identity(
            "CREATE INDEX index_issues_on_title_trigram ON public.issues USING gin(title public.gin_trgm_ops)"
        )
        self.validate_identity(
            "INSERT INTO x VALUES (1, 'a', 2.0) ON CONFLICT(id) DO NOTHING RETURNING *"
        )
        self.validate_identity(
            "INSERT INTO x VALUES (1, 'a', 2.0) ON CONFLICT(id) DO UPDATE SET x.id = 1 RETURNING *"
        )
        self.validate_identity(
            "INSERT INTO x VALUES (1, 'a', 2.0) ON CONFLICT(id) DO UPDATE SET x.id = excluded.id RETURNING *"
        )
        self.validate_identity(
            "INSERT INTO x VALUES (1, 'a', 2.0) ON CONFLICT ON CONSTRAINT pkey DO NOTHING RETURNING *"
        )
        self.validate_identity(
            "INSERT INTO x VALUES (1, 'a', 2.0) ON CONFLICT ON CONSTRAINT pkey DO UPDATE SET x.id = 1 RETURNING *"
        )
        self.validate_identity(
            "DELETE FROM event USING sales AS s WHERE event.eventid = s.eventid RETURNING a"
        )
        self.validate_identity(
            "WITH t(c) AS (SELECT 1) SELECT * INTO UNLOGGED foo FROM (SELECT c AS c FROM t) AS temp"
        )
        self.validate_identity(
            "CREATE TABLE test (x TIMESTAMP WITHOUT TIME ZONE[][])",
            "CREATE TABLE test (x TIMESTAMP[][])",
        )
        self.validate_identity(
            "CREATE FUNCTION add(integer, integer) RETURNS INT LANGUAGE SQL IMMUTABLE RETURNS NULL ON NULL INPUT AS 'select $1 + $2;'",
        )
        self.validate_identity(
            "CREATE FUNCTION add(integer, integer) RETURNS INT LANGUAGE SQL IMMUTABLE STRICT AS 'select $1 + $2;'"
        )
        self.validate_identity(
            "CREATE FUNCTION add(INT, INT) RETURNS INT SET search_path TO 'public' AS 'select $1 + $2;' LANGUAGE SQL IMMUTABLE",
            check_command_warning=True,
        )
        self.validate_identity(
            "CREATE FUNCTION x(INT) RETURNS INT SET foo FROM CURRENT",
            check_command_warning=True,
        )
        self.validate_identity(
            "CREATE FUNCTION add(integer, integer) RETURNS integer AS 'select $1 + $2;' LANGUAGE SQL IMMUTABLE CALLED ON NULL INPUT",
            "CREATE FUNCTION add(integer, integer) RETURNS INT LANGUAGE SQL IMMUTABLE CALLED ON NULL INPUT AS 'select $1 + $2;'",
        ).assert_is(exp.Create)
        self.validate_identity(
            "CREATE CONSTRAINT TRIGGER my_trigger AFTER INSERT OR DELETE OR UPDATE OF col_a, col_b ON public.my_table DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION DO_STH()"
        )
        self.validate_identity(
            "CREATE UNLOGGED TABLE foo AS WITH t(c) AS (SELECT 1) SELECT * FROM (SELECT c AS c FROM t) AS temp"
        )
        self.validate_identity(
            "ALTER TABLE foo ADD COLUMN id BIGINT NOT NULL PRIMARY KEY DEFAULT 1, ADD CONSTRAINT fk_orders_user FOREIGN KEY (id) REFERENCES foo (id)"
        )
        (column,) = (
            self.validate_identity("ALTER TABLE t ADD COLUMN if INT")
            .assert_is(exp.Alter)
            .args["actions"]
        )
        column.assert_is(exp.ColumnDef)
        self.assertEqual(column.name, "if")
        self.validate_identity("ALTER TABLE t ALTER COLUMN b RESTART", check_command_warning=True)
        self.validate_identity(
            "ALTER TABLE t ALTER COLUMN b SET STATISTICS 100", check_command_warning=True
        )
        self.validate_identity(
            "ALTER TABLE t ALTER COLUMN b OPTIONS (ADD x 'a')", check_command_warning=True
        )
        self.validate_identity(
            "CREATE TABLE t (col integer ARRAY[3])",
            "CREATE TABLE t (col INT[3])",
        )
        self.validate_identity(
            "CREATE TABLE t (col integer ARRAY)",
            "CREATE TABLE t (col INT[])",
        )
        self.validate_identity(
            "CREATE FUNCTION x(INT) RETURNS INT SET search_path TO 'public'",
            "CREATE FUNCTION x(INT) RETURNS INT SET search_path = 'public'",
        )
        self.validate_identity(
            "CREATE OR REPLACE FUNCTION function_name (input_a character varying DEFAULT NULL::character varying)",
            "CREATE OR REPLACE FUNCTION function_name(input_a VARCHAR DEFAULT CAST(NULL AS VARCHAR))",
        )

        # Function parameter modes
        self.validate_identity("CREATE FUNCTION foo(a INT)")
        self.validate_identity("CREATE FUNCTION foo(IN a INT)")
        self.validate_identity("CREATE FUNCTION foo(OUT a INT)")
        self.validate_identity("CREATE FUNCTION foo(INOUT a INT)")
        self.validate_identity("CREATE FUNCTION foo(VARIADIC a INT[])")
        self.validate_identity("CREATE FUNCTION foo(out INT)")  # "out" as identifier
        self.validate_identity("CREATE FUNCTION foo(inout VARCHAR)")  # "inout" as identifier
        self.validate_identity("CREATE FUNCTION foo(variadic INT[])")  # "variadic" as identifier
        self.validate_identity(
            "CREATE FUNCTION foo(a INT, OUT b INT, INOUT c VARCHAR, VARIADIC d INT[])"
        )
        self.validate_identity("CREATE OR REPLACE FUNCTION foo(INOUT id UUID)")
        self.validate_identity(
            "CREATE OR REPLACE FUNCTION foo(id UUID, OUT created_at TIMESTAMPTZ)"
        )
        self.validate_identity("CREATE FUNCTION foo(OUT x INT DEFAULT 5)")
        self.validate_identity("CREATE FUNCTION foo(INOUT y VARCHAR DEFAULT 'test')")
        self.validate_identity("CREATE FUNCTION foo(IN a INT DEFAULT 0, OUT b INT)")
        self.validate_all(
            "CREATE FUNCTION foo(VARIADIC args INT[] DEFAULT ARRAY[]::INT[])",
            write={
                "postgres": "CREATE FUNCTION foo(VARIADIC args INT[] DEFAULT CAST(ARRAY[] AS INT[]))",
            },
        )
        self.validate_identity("CREATE FUNCTION foo(OUT result INT, IN input INT DEFAULT 10)")

        self.validate_identity(
            "CREATE TABLE products (product_no INT UNIQUE, name TEXT, price DECIMAL)",
            "CREATE TABLE products (product_no INT UNIQUE, name TEXT, price DECIMAL)",
        )
        self.validate_identity(
            "CREATE TABLE products (product_no INT CONSTRAINT must_be_different UNIQUE, name TEXT CONSTRAINT present NOT NULL, price DECIMAL)",
            "CREATE TABLE products (product_no INT CONSTRAINT must_be_different UNIQUE, name TEXT CONSTRAINT present NOT NULL, price DECIMAL)",
        )
        self.validate_identity(
            "CREATE TABLE products (product_no INT, name TEXT, price DECIMAL, UNIQUE (product_no, name))",
            "CREATE TABLE products (product_no INT, name TEXT, price DECIMAL, UNIQUE (product_no, name))",
        )
        self.validate_identity(
            "CREATE TABLE products ("
            "product_no INT UNIQUE,"
            " name TEXT,"
            " price DECIMAL CHECK (price > 0),"
            " discounted_price DECIMAL CONSTRAINT positive_discount CHECK (discounted_price > 0),"
            " CHECK (product_no > 1),"
            " CONSTRAINT valid_discount CHECK (price > discounted_price))"
        )
        self.validate_identity(
            """
            CREATE INDEX index_ci_builds_on_commit_id_and_artifacts_expireatandidpartial
            ON public.ci_builds
            USING btree (commit_id, artifacts_expire_at, id)
            WHERE (
                ((type)::text = 'Ci::Build'::text)
                AND ((retried = false) OR (retried IS NULL))
                AND ((name)::text = ANY (ARRAY[
                    ('sast'::character varying)::text,
                    ('dependency_scanning'::character varying)::text,
                    ('sast:container'::character varying)::text,
                    ('container_scanning'::character varying)::text,
                    ('dast'::character varying)::text
                ]))
            )
            """,
            "CREATE INDEX index_ci_builds_on_commit_id_and_artifacts_expireatandidpartial ON public.ci_builds USING btree(commit_id, artifacts_expire_at, id) WHERE ((CAST((type) AS TEXT) = CAST('Ci::Build' AS TEXT)) AND ((retried = FALSE) OR (retried IS NULL)) AND (CAST((name) AS TEXT) = ANY(ARRAY[CAST((CAST('sast' AS VARCHAR)) AS TEXT), CAST((CAST('dependency_scanning' AS VARCHAR)) AS TEXT), CAST((CAST('sast:container' AS VARCHAR)) AS TEXT), CAST((CAST('container_scanning' AS VARCHAR)) AS TEXT), CAST((CAST('dast' AS VARCHAR)) AS TEXT)])))",
        )
        self.validate_identity(
            "CREATE INDEX index_ci_pipelines_on_project_idandrefandiddesc ON public.ci_pipelines USING btree(project_id, ref, id DESC)"
        )
        self.validate_identity(
            "TRUNCATE TABLE ONLY t1, t2*, ONLY t3, t4, t5* RESTART IDENTITY CASCADE",
            "TRUNCATE TABLE ONLY t1, t2, ONLY t3, t4, t5 RESTART IDENTITY CASCADE",
        )

        self.validate_all(
            "CREATE TABLE x (a UUID, b BYTEA)",
            write={
                "duckdb": "CREATE TABLE x (a UUID, b BLOB)",
                "presto": "CREATE TABLE x (a UUID, b VARBINARY)",
                "hive": "CREATE TABLE x (a UUID, b BINARY)",
                "spark": "CREATE TABLE x (a STRING, b BINARY)",
                "tsql": "CREATE TABLE x (a UNIQUEIDENTIFIER, b VARBINARY)",
            },
        )

        self.validate_identity("CREATE TABLE tbl (col INT UNIQUE NULLS NOT DISTINCT DEFAULT 9.99)")
        self.validate_identity("CREATE TABLE tbl (col UUID UNIQUE DEFAULT GEN_RANDOM_UUID())")
        self.validate_identity("CREATE TABLE tbl (col UUID, UNIQUE NULLS NOT DISTINCT (col))")
        self.validate_identity("CREATE TABLE tbl (col_a INT GENERATED ALWAYS AS (1 + 2) STORED)")
        self.validate_identity(
            "CREATE TABLE tbl (col_a INTERVAL GENERATED ALWAYS AS (a - b) STORED)"
        )

        self.validate_identity("CREATE INDEX CONCURRENTLY ix_table_id ON tbl USING btree(id)")
        self.validate_identity(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_table_id ON tbl USING btree(id)"
        )
        self.validate_identity("DROP INDEX ix_table_id")
        self.validate_identity("DROP INDEX IF EXISTS ix_table_id")
        self.validate_identity("DROP INDEX CONCURRENTLY ix_table_id")
        self.validate_identity("DROP INDEX CONCURRENTLY IF EXISTS ix_table_id")

        self.validate_identity(
            """
        CREATE TABLE IF NOT EXISTS public.rental
        (
            inventory_id INT NOT NULL,
            CONSTRAINT rental_customer_id_fkey FOREIGN KEY (customer_id)
                REFERENCES public.customer (customer_id) MATCH FULL
                ON UPDATE CASCADE
                ON DELETE RESTRICT,
            CONSTRAINT rental_inventory_id_fkey FOREIGN KEY (inventory_id)
                REFERENCES public.inventory (inventory_id) MATCH PARTIAL
                ON UPDATE CASCADE
                ON DELETE RESTRICT,
            CONSTRAINT rental_staff_id_fkey FOREIGN KEY (staff_id)
                REFERENCES public.staff (staff_id) MATCH SIMPLE
                ON UPDATE CASCADE
                ON DELETE RESTRICT,
            INITIALLY IMMEDIATE
        )
        """,
            "CREATE TABLE IF NOT EXISTS public.rental (inventory_id INT NOT NULL, CONSTRAINT rental_customer_id_fkey FOREIGN KEY (customer_id) REFERENCES public.customer (customer_id) MATCH FULL ON UPDATE CASCADE ON DELETE RESTRICT, CONSTRAINT rental_inventory_id_fkey FOREIGN KEY (inventory_id) REFERENCES public.inventory (inventory_id) MATCH PARTIAL ON UPDATE CASCADE ON DELETE RESTRICT, CONSTRAINT rental_staff_id_fkey FOREIGN KEY (staff_id) REFERENCES public.staff (staff_id) MATCH SIMPLE ON UPDATE CASCADE ON DELETE RESTRICT, INITIALLY IMMEDIATE)",
        )

        for op in ("=", ">=", "<=", "<", ">", "&&", "||", "@>", "<@"):
            with self.subTest(f"Testing EXCLUDE with operator {op}"):
                self.validate_identity(
                    f"CREATE TABLE circles (c circle, EXCLUDE USING gist(c WITH {op}))"
                )

        with self.assertRaises(ParseError):
            transpile("CREATE TABLE products (price DECIMAL CHECK price > 0)", read="postgres")
        with self.assertRaises(ParseError):
            transpile(
                "CREATE TABLE products (price DECIMAL, CHECK price > 1)",
                read="postgres",
            )

    def test_function_parameter_mode_without_copy(self):
        for sql in (
            "CREATE FUNCTION foo(IN a INT) RETURNS INT LANGUAGE SQL AS 'SELECT a'",
            "CREATE FUNCTION foo(OUT a INT) LANGUAGE SQL AS 'SELECT 7'",
            "CREATE FUNCTION foo(INOUT a INT) LANGUAGE SQL AS 'SELECT a'",
            "CREATE FUNCTION foo(VARIADIC a INT[]) RETURNS INT LANGUAGE SQL AS 'SELECT CARDINALITY(a)'",
            "CREATE FUNCTION foo(a INT, OUT b INT, INOUT c VARCHAR, VARIADIC d INT[]) LANGUAGE SQL AS 'SELECT a + CARDINALITY(d), c'",
            "CREATE FUNCTION foo(IN a INT DEFAULT 0, OUT b INT) LANGUAGE SQL AS 'SELECT a'",
            "CREATE OR REPLACE FUNCTION foo(INOUT y VARCHAR DEFAULT 'test') LANGUAGE SQL AS 'SELECT y'",
        ):
            with self.subTest(sql=sql):
                self.assertEqual(transpile(sql, read="postgres", write="postgres")[0], sql)

                expression = self.validate_identity(sql)
                for column in expression.find_all(exp.ColumnDef):
                    for i, constraint in enumerate(column.constraints):
                        self.assertIs(constraint.parent, column)
                        self.assertEqual(constraint.arg_key, "constraints")
                        self.assertEqual(constraint.index, i)
                self.assertEqual(expression.sql(dialect="postgres", copy=False), sql)

    def test_alter_mixed_actions(self):
        for sql in (
            "ALTER TABLE t ADD COLUMN a INT, DROP COLUMN b, ADD COLUMN c INT, DROP COLUMN d",
            "ALTER TABLE t ADD CONSTRAINT c UNIQUE (a), DROP CONSTRAINT d",
            "ALTER TABLE t ALTER COLUMN c SET DEFAULT 1, ADD COLUMN d INT",
            "ALTER TABLE t ADD COLUMN a INT, DROP COLUMN if",
            "ALTER TABLE t ADD COLUMN a INT, DROP COLUMN partitioned_by CASCADE",
        ):
            with self.subTest(sql):
                alter = self.validate_identity(sql).assert_is(exp.Alter)
                for action in alter.args["actions"]:
                    self.assertNotIsInstance(action, exp.Command)

        for sql in (
            "ALTER TABLE t DROP COLUMN b, ADD index INT",
            "ALTER TABLE t ADD COLUMN b INT, DROP partition",
            "ALTER TABLE t ADD COLUMN a INT, ALTER COLUMN b RESTART",
            "ALTER TABLE t ADD COLUMN a INT, ALTER COLUMN b SET STATISTICS 100",
        ):
            with self.subTest(sql):
                self.validate_identity(sql, check_command_warning=True).assert_is(exp.Command)

    def test_called_on_null_input_malformed(self):
        # Regression test for a zero-progress parse loop: a malformed property suffix used to
        # retreat the cursor back onto the property keyword, making the function-property loop
        # re-match it forever. It now terminates with a ParseError instead of hanging or
        # silently re-parsing the leftover keyword as the function body.
        for sql in (
            "CREATE FUNCTION f() RETURNS INT LANGUAGE SQL CALLED XYZ AS 'SELECT 1'",
            "CREATE FUNCTION f() RETURNS INT LANGUAGE SQL PARTITION XYZ AS 'SELECT 1'",
            "CREATE FUNCTION f() RETURNS INT LANGUAGE SQL COPY XYZ AS 'SELECT 1'",
        ):
            with self.assertRaises(ParseError):
                self.parse_one(sql)

    def test_alter_drop_column(self):
        self.validate_identity("ALTER TABLE t DROP b", "ALTER TABLE t DROP COLUMN b")
        self.validate_identity(
            "ALTER TABLE t DROP b, DROP c", "ALTER TABLE t DROP COLUMN b, DROP COLUMN c"
        )
        self.validate_identity(
            "ALTER TABLE t DROP b CASCADE", "ALTER TABLE t DROP COLUMN b CASCADE"
        )
        self.validate_identity(
            "ALTER TABLE t DROP IF EXISTS b CASCADE",
            "ALTER TABLE t DROP COLUMN IF EXISTS b CASCADE",
        )
        self.validate_identity("ALTER TABLE t DROP type", "ALTER TABLE t DROP COLUMN type")
        self.validate_identity("ALTER TABLE t DROP if", "ALTER TABLE t DROP COLUMN if")
        self.validate_identity(
            "ALTER TABLE t DROP IF EXISTS if CASCADE",
            "ALTER TABLE t DROP COLUMN IF EXISTS if CASCADE",
        )
        self.validate_identity(
            "ALTER TABLE t DROP b, DROP view CASCADE",
            "ALTER TABLE t DROP COLUMN b, DROP COLUMN view CASCADE",
        )
        self.validate_identity("ALTER TABLE t DROP COLUMN cascade").args["actions"][0].assert_is(
            exp.Drop
        )
        self.validate_identity("ALTER TABLE t DROP COLUMN restrict").args["actions"][0].assert_is(
            exp.Drop
        )
        self.validate_identity("ALTER TABLE t DROP CONSTRAINT restrict").args["actions"][
            0
        ].assert_is(exp.Drop)
        self.validate_identity("ALTER TABLE t DROP COLUMN partitioned_by").args["actions"][
            0
        ].assert_is(exp.Drop)
        self.validate_identity("ALTER TABLE t DROP COLUMN partitioned_by CASCADE")
        drop_if, drop_b = self.validate_identity(
            "ALTER TABLE t DROP COLUMN if CASCADE, DROP COLUMN b"
        ).args["actions"]
        drop_if.assert_is(exp.Drop)
        drop_b.assert_is(exp.Drop)

    def test_unnest(self):
        self.validate_identity(
            "SELECT * FROM UNNEST(ARRAY[1, 2], ARRAY['foo', 'bar', 'baz']) AS x(a, b)"
        )
        self.validate_identity(
            "SELECT TRIM(ARRAY_TO_STRING(ARRAY(SELECT val FROM UNNEST(ARRAY['a', 'b']) WITH ORDINALITY AS u(val, rn)), ' '))"
        )
        self.validate_identity(
            "SELECT r.v, r.idx FROM t CROSS JOIN LATERAL UNNEST(t.a) WITH ORDINALITY AS r(v, idx)"
        )
        self.validate_identity("SELECT * FROM t, LATERAL UNNEST(t.a) WITH ORDINALITY AS r")
        self.validate_identity(
            "SELECT * FROM t, LATERAL UNNEST(t.a, t.b) WITH ORDINALITY AS r(x, y, idx)"
        )
        self.validate_all(
            "SELECT r.v, r.idx FROM t, LATERAL UNNEST(t.a) WITH ORDINALITY AS r(v, idx)",
            write={
                "postgres": "SELECT r.v, r.idx FROM t, LATERAL UNNEST(t.a) WITH ORDINALITY AS r(v, idx)",
                "duckdb": "SELECT r.v, r.idx FROM t, LATERAL UNNEST(t.a) WITH ORDINALITY AS r(v, idx)",
                "spark": "SELECT r.v, r.idx FROM t LATERAL VIEW POSEXPLODE(t.a) r AS idx, v",
            },
        )

        self.validate_all(
            "SELECT UNNEST(c) FROM t",
            write={
                "hive": "SELECT EXPLODE(c) FROM t",
                "postgres": "SELECT UNNEST(c) FROM t",
                "presto": "SELECT IF(_u.pos = _u_2.pos_2, _u_2.col) AS col FROM t CROSS JOIN UNNEST(SEQUENCE(1, GREATEST(CARDINALITY(c)))) AS _u(pos) CROSS JOIN UNNEST(c) WITH ORDINALITY AS _u_2(col, pos_2) WHERE _u.pos = _u_2.pos_2 OR (_u.pos > CARDINALITY(c) AND _u_2.pos_2 = CARDINALITY(c))",
            },
        )
        self.validate_all(
            "SELECT UNNEST(ARRAY[1])",
            write={
                "hive": "SELECT EXPLODE(ARRAY(1))",
                "postgres": "SELECT UNNEST(ARRAY[1])",
                "presto": "SELECT IF(_u.pos = _u_2.pos_2, _u_2.col) AS col FROM UNNEST(SEQUENCE(1, GREATEST(CARDINALITY(ARRAY[1])))) AS _u(pos) CROSS JOIN UNNEST(ARRAY[1]) WITH ORDINALITY AS _u_2(col, pos_2) WHERE _u.pos = _u_2.pos_2 OR (_u.pos > CARDINALITY(ARRAY[1]) AND _u_2.pos_2 = CARDINALITY(ARRAY[1]))",
            },
        )

    def test_array_query_constructor(self):
        for sql in (
            "SELECT ARRAY(SELECT 1)",
            "SELECT ARRAY(SELECT 1 UNION ALL SELECT 2)",
            "SELECT ARRAY((SELECT 1))",
            "SELECT ARRAY(VALUES (1), (2))",
        ):
            self.validate_all(sql, write={"doris": UnsupportedError})

    def test_struct(self):
        self.validate_identity("WITH t AS (SELECT 7 AS struct) SELECT STRUCT(t) FROM t")

        self.validate_all(
            "SELECT ROW(1, 2)",
            read={
                "bigquery": "SELECT STRUCT(1 AS x, 2 AS y)",
                "clickhouse": "SELECT tuple(1 AS x, 2 AS y)",
                "trino": "SELECT ROW(1, 2)",
            },
        )

        for read, sql in (
            ("bigquery", "SELECT STRUCT(1 AS x, 2 AS y)"),
            ("clickhouse", "SELECT tuple(1 AS x, 2 AS y)"),
        ):
            with self.subTest(read=read), self.assertRaises(UnsupportedError):
                parse_one(sql, read=read).sql(self.dialect, unsupported_level=ErrorLevel.RAISE)

        self.assertEqual(
            parse_one("SELECT ROW(1, 2)", read="trino").sql(
                self.dialect, unsupported_level=ErrorLevel.RAISE
            ),
            "SELECT ROW(1, 2)",
        )

    def test_array_offset(self):
        self.validate_all(
            "SELECT col[1]",
            write={
                "bigquery": "SELECT col[1]",
                "duckdb": "SELECT col[1]",
                "hive": "SELECT col[1]",
                "postgres": "SELECT col[1]",
                "presto": "SELECT col[1]",
            },
        )

    def test_bool_or(self):
        self.validate_identity(
            "SELECT a, LOGICAL_OR(b) FROM table GROUP BY a",
            "SELECT a, BOOL_OR(b) FROM table GROUP BY a",
        )

    def test_string_concat(self):
        self.validate_identity("SELECT CONCAT('abcde', 2, NULL, 22)")

        self.validate_all(
            "CONCAT(a, b)",
            write={
                "": "CONCAT(COALESCE(a, ''), COALESCE(b, ''))",
                "clickhouse": "CONCAT(COALESCE(a, ''), COALESCE(b, ''))",
                "duckdb": "CONCAT(a, b)",
                "postgres": "CONCAT(a, b)",
                "presto": "CONCAT(COALESCE(CAST(a AS VARCHAR), ''), COALESCE(CAST(b AS VARCHAR), ''))",
            },
        )
        self.validate_all(
            "a || b",
            write={
                "": "a || b",
                "clickhouse": "a || b",
                "duckdb": "a || b",
                "postgres": "a || b",
                "presto": "CONCAT(CAST(a AS VARCHAR), CAST(b AS VARCHAR))",
            },
        )

    def test_unicode_identifier(self):
        self.validate_identity(
            r'SELECT U&"\0062ases" FROM (VALUES (42)) AS t(bases)',
            'SELECT "bases" FROM (VALUES (42)) AS t(bases)',
        )
        self.validate_identity(
            """WITH u&"T" AS (SELECT 1 AS U&"a""b!!c!+01F600" UESCAPE '!') """
            r'SELECT "T".U&"a""b!c\D83D\DE00" FROM "T"',
            'WITH "T" AS (SELECT 1 AS "a""b!c😀") SELECT "T"."a""b!c😀" FROM "T"',
        )
        self.validate_identity(
            r"""SELECT 1 AS U&"a\\b", 2 AS u&"Mixed.0043ase" /* escape */ uescape '.'""",
            r"""SELECT 1 AS "a\b", 2 AS "MixedCase" /* escape */""",
        )
        self.validate_identity(
            'SELECT u &"bits", u& "bits", mu&"bits" FROM (VALUES (3, 2, 1)) AS t(u, mu, bits)',
            'SELECT u & "bits", u & "bits", mu & "bits" FROM (VALUES (3, 2, 1)) AS t(u, mu, bits)',
        )
        for identifier in (
            r'U&"\123"',
            r'U&"\+110000"',
            r'U&"\D800"',
            r'U&"\0000"',
            """U&"x" UESCAPE '+'""",
            """U&"x" UESCAPE 'ab'""",
            'U&"x" UESCAPE',
        ):
            with self.subTest(identifier=identifier), self.assertRaises(TokenError):
                self.parse_one(f"SELECT 1 AS {identifier}")

    def test_unicode_identifier_continued_uescape(self):
        prefix = 'SELECT 1 AS U&"x!0061" UESCAPE '
        for literal in ("''\n'!'", "'!'\r\n''", "E''\n''\n'\\x21'"):
            with self.subTest(literal=literal):
                self.validate_identity(prefix + literal, 'SELECT 1 AS "xa"')

        sql = prefix + "'' -- first\n'!' -- last\n''"
        projection = self.parse_one(sql).selects[0]
        alias = projection.args["alias"]
        self.assertEqual(alias.name, "xa")
        self.assertEqual(projection.comments, [" first", " last"])
        self.assertEqual(
            sql[alias.meta["start"] : alias.meta["end"] + 1], sql[len("SELECT 1 AS ") :]
        )

        for literal in (
            "'!'\n'?'",
            "''\n''",
            "'' '!'",
            "'' /* gap */\n'!'",
            "$$$$\n'!'",
            "''\nE'!'",
        ):
            with self.subTest(literal=literal), self.assertRaises(TokenError):
                self.parse_one(prefix + literal)

    def test_unicode_string(self):
        self.validate_identity("SELECT u & 5 FROM t")
        self.validate_identity("SELECT (U&'\\FE01' || 'Test literal') AS label FROM data")
        self.validate_identity("SELECT U&'d!0061t!+000061' UESCAPE '!' AS label")
        self.validate_identity(
            "SELECT u&'\\0441\\043B\\043E\\043D'", "SELECT U&'\\0441\\043B\\043E\\043D'"
        )
        self.validate_identity("SELECT U&'can''t'")
        self.validate_identity("SELECT U&'a''b''c'")
        self.validate_identity("SELECT U&'can''t !0061' UESCAPE '!' AS label")
        self.validate_all(
            "SELECT U&'d\\0061t\\0061', U&'d!+000061ta' UESCAPE '!', U&'a\\\\b', U&'\\D83D\\DE00'",
            write={"duckdb": "SELECT 'data', 'data', 'a\\b', '\U0001f600'"},
        )

        self.validate_all(
            "SELECT U&'Hello winter \\2603 !'",
            read={
                "presto": "SELECT U&'Hello winter \\2603 !'",
            },
            write={
                "presto": "SELECT U&'Hello winter \\2603 !'",
            },
        )

        # A Unicode literal doubles its delimiter regardless of the dialect's string escapes,
        # since a backslash there introduces a code point rather than an escape sequence
        self.validate_all(
            "SELECT U&'can''t'",
            write={
                "athena": "SELECT U&'can''t'",
                "bigquery": "SELECT 'can\\'t'",
                "duckdb": "SELECT 'can''t'",
                "postgres": "SELECT U&'can''t'",
                "presto": "SELECT U&'can''t'",
            },
        )

        # A control character stays raw inside a Unicode literal, where \n would be read back
        # as an invalid code point escape; dialects without one fall back to their own escapes
        self.validate_all(
            "SELECT U&'a\nb'",
            write={
                "athena": "SELECT U&'a\nb'",
                "bigquery": "SELECT 'a\\nb'",
                "duckdb": "SELECT 'a\nb'",
                "postgres": "SELECT U&'a\nb'",
            },
        )

    def test_variance(self):
        self.validate_identity(
            "VAR_SAMP(x)",
            "VAR_SAMP(x)",
        )
        self.validate_identity(
            "VAR_POP(x)",
            "VAR_POP(x)",
        )
        self.validate_identity(
            "VARIANCE(x)",
            "VAR_SAMP(x)",
        )

        self.validate_all(
            "VAR_POP(x)",
            read={
                "": "VARIANCE_POP(x)",
            },
            write={
                "postgres": "VAR_POP(x)",
            },
        )

    def test_corr(self):
        self.validate_all(
            "SELECT CORR(a, b)",
            write={
                "duckdb": "SELECT CORR(a, b)",
                "postgres": "SELECT CORR(a, b)",
            },
        )
        self.validate_all(
            "SELECT CORR(a, b) OVER (PARTITION BY c)",
            write={
                "duckdb": "SELECT CORR(a, b) OVER (PARTITION BY c)",
                "postgres": "SELECT CORR(a, b) OVER (PARTITION BY c)",
            },
        )
        self.validate_all(
            "SELECT CORR(a, b) FILTER(WHERE c > 0)",
            write={
                "duckdb": "SELECT CORR(a, b) FILTER(WHERE c > 0)",
                "postgres": "SELECT CORR(a, b) FILTER(WHERE c > 0)",
            },
        )
        self.validate_all(
            "SELECT CORR(a, b) FILTER(WHERE c > 0) OVER (PARTITION BY d)",
            write={
                "duckdb": "SELECT CORR(a, b) FILTER(WHERE c > 0) OVER (PARTITION BY d)",
                "postgres": "SELECT CORR(a, b) FILTER(WHERE c > 0) OVER (PARTITION BY d)",
            },
        )

    def test_regexp_binary(self):
        """See https://github.com/tobymao/sqlglot/pull/2404 for details."""
        self.assertIsInstance(self.parse_one("'thomas' ~ '.*thomas.*'"), exp.Binary)
        self.assertIsInstance(self.parse_one("'thomas' ~* '.*thomas.*'"), exp.Binary)

    def test_unnest_json_array(self):
        trino_input = """
            WITH t(boxcrate) AS (
              SELECT JSON '[{"boxes": [{"name": "f1", "type": "plant", "color": "red"}]}]'
            )
            SELECT
              JSON_EXTRACT_SCALAR(boxes,'$.name')  AS name,
              JSON_EXTRACT_SCALAR(boxes,'$.type')  AS type,
              JSON_EXTRACT_SCALAR(boxes,'$.color') AS color
            FROM t
            CROSS JOIN UNNEST(CAST(boxcrate AS array(json))) AS x(tbox)
            CROSS JOIN UNNEST(CAST(json_extract(tbox, '$.boxes') AS array(json))) AS y(boxes)
        """

        expected_postgres = """WITH t(boxcrate) AS (
  SELECT
    CAST('[{"boxes": [{"name": "f1", "type": "plant", "color": "red"}]}]' AS JSON)
)
SELECT
  JSON_EXTRACT_PATH_TEXT(boxes, 'name') AS name,
  JSON_EXTRACT_PATH_TEXT(boxes, 'type') AS type,
  JSON_EXTRACT_PATH_TEXT(boxes, 'color') AS color
FROM t
CROSS JOIN JSON_ARRAY_ELEMENTS(CAST(boxcrate AS JSON)) AS x(tbox)
CROSS JOIN JSON_ARRAY_ELEMENTS(CAST(JSON_EXTRACT_PATH(tbox, 'boxes') AS JSON)) AS y(boxes)"""

        self.validate_all(expected_postgres, read={"trino": trino_input}, pretty=True)

    def test_rows_from(self):
        self.validate_identity("""SELECT * FROM ROWS FROM (FUNC1(col1, col2))""")
        self.validate_identity(
            """SELECT * FROM ROWS FROM (FUNC1(col1) AS alias1("col1" TEXT), FUNC2(col2) AS alias2("col2" INT)) WITH ORDINALITY"""
        )
        self.validate_identity(
            """SELECT * FROM table1, ROWS FROM (FUNC1(col1) AS alias1("col1" TEXT)) WITH ORDINALITY AS alias3("col3" INT, "col4" TEXT)"""
        )

    def test_array_length(self):
        self.validate_identity("SELECT ARRAY_LENGTH(ARRAY[1, 2, 3], 1)")

        # ARRAY_LENGTH(arr, 1) returns NULL for an empty array, whereas CARDINALITY returns 0
        self.validate_all(
            "CARDINALITY(arr)",
            read={
                "bigquery": "ARRAY_LENGTH(arr)",
                "duckdb": "ARRAY_LENGTH(arr)",
                "presto": "CARDINALITY(arr)",
                "drill": "REPEATED_COUNT(arr)",
                "teradata": "CARDINALITY(arr)",
                "hive": "SIZE(arr)",
                "spark2": "SIZE(arr)",
                "spark": "SIZE(arr)",
                "databricks": "SIZE(arr)",
            },
            write={
                "bigquery": "ARRAY_LENGTH(arr)",
                "duckdb": "ARRAY_LENGTH(arr)",
                "redshift": "GET_ARRAY_LENGTH(arr)",
                "spark": "SIZE(arr)",
            },
        )
        self.validate_all(
            "ARRAY_LENGTH(arr, 1)",
            write={
                "duckdb": "ARRAY_LENGTH(arr, 1)",
                "presto": "CARDINALITY(arr)",
                "teradata": "CARDINALITY(arr)",
                "bigquery": "ARRAY_LENGTH(arr)",
                "drill": "REPEATED_COUNT(arr)",
                "clickhouse": "LENGTH(arr)",
                "hive": "SIZE(arr)",
                "spark2": "SIZE(arr)",
                "spark": "SIZE(arr)",
                "databricks": "SIZE(arr)",
            },
        )

        self.validate_all(
            "ARRAY_LENGTH(arr, foo)",
            write={
                "duckdb": "ARRAY_LENGTH(arr, foo)",
                "hive": UnsupportedError,
                "spark2": UnsupportedError,
                "spark": UnsupportedError,
                "databricks": UnsupportedError,
                "presto": UnsupportedError,
                "teradata": UnsupportedError,
                "bigquery": UnsupportedError,
                "drill": UnsupportedError,
                "clickhouse": UnsupportedError,
            },
        )

    def test_xmlelement(self):
        self.validate_identity("SELECT XMLELEMENT(NAME foo)")
        self.validate_identity("SELECT XMLELEMENT(NAME foo, XMLATTRIBUTES('xyz' AS bar))")
        self.validate_identity("SELECT XMLELEMENT(NAME test, XMLATTRIBUTES(a, b)) FROM test")
        self.validate_identity(
            "SELECT XMLELEMENT(NAME foo, XMLATTRIBUTES(CURRENT_DATE AS bar), 'cont', 'ent')"
        )
        self.validate_identity(
            """SELECT XMLELEMENT(NAME "foo$bar", XMLATTRIBUTES('xyz' AS "a&b"))"""
        )
        self.validate_identity(
            "SELECT XMLELEMENT(NAME foo, XMLATTRIBUTES('xyz' AS bar), XMLELEMENT(NAME abc), XMLCOMMENT('test'), XMLELEMENT(NAME xyz))"
        )

    def test_analyze(self):
        self.validate_identity("ANALYZE TBL")
        self.validate_identity("ANALYZE t1, t2")
        self.validate_identity("ANALYZE VERBOSE t1, t2")
        self.validate_identity("ANALYZE TBL(col1, col2)")
        self.validate_identity("ANALYZE VERBOSE SKIP_LOCKED TBL(col1, col2)")
        self.validate_identity("ANALYZE BUFFER_USAGE_LIMIT 1337 TBL")

    def test_recursive_cte(self):
        for kind in ("BREADTH", "DEPTH"):
            self.validate_identity(
                f"WITH RECURSIVE search_tree(id, link, data) AS (SELECT t.id, t.link, t.data FROM tree AS t UNION ALL SELECT t.id, t.link, t.data FROM tree AS t, search_tree AS st WHERE t.id = st.link) SEARCH {kind} FIRST BY id SET ordercol SELECT * FROM search_tree ORDER BY ordercol"
            )

        self.validate_identity(
            "WITH RECURSIVE search_graph(id, link, data, depth) AS (SELECT g.id, g.link, g.data, 1 FROM graph AS g UNION ALL SELECT g.id, g.link, g.data, sg.depth + 1 FROM graph AS g, search_graph AS sg WHERE g.id = sg.link) CYCLE id SET is_cycle USING path SELECT * FROM search_graph"
        )
        self.validate_identity(
            "WITH RECURSIVE search_graph(id, link, data, depth) AS (SELECT g.id, g.link, g.data, 1 FROM graph AS g UNION ALL SELECT g.id, g.link, g.data, sg.depth + 1 FROM graph AS g, search_graph AS sg WHERE g.id = sg.link) CYCLE id SET is_cycle TO 'Y' DEFAULT 'N' USING path SELECT * FROM search_graph"
        )
        self.validate_identity(
            "WITH RECURSIVE search_graph(id, link, data, depth) AS (SELECT g.id, g.link, g.data, 1 FROM graph AS g UNION ALL SELECT g.id, g.link, g.data, sg.depth + 1 FROM graph AS g, search_graph AS sg WHERE g.id = sg.link) SEARCH DEPTH FIRST BY id SET ordercol CYCLE id SET is_cycle USING path SELECT * FROM search_graph ORDER BY ordercol"
        )

    def test_json_extract(self):
        self.validate_all(
            "SELECT a -> ('x' || 'y')",
            read={"postgres": "SELECT JSON_EXTRACT(a, 'x' || 'y')"},
        )
        self.validate_all(
            "SELECT a -> (1 + 2)",
            read={"postgres": "SELECT JSON_EXTRACT(a, 1 + 2)"},
        )
        self.validate_all(
            "SELECT a -> (NOT x)",
            read={"postgres": "SELECT JSON_EXTRACT(a, NOT x)"},
        )
        self.validate_all(
            "SELECT a #> (n IN (1, 2))",
            read={"postgres": "SELECT JSONB_EXTRACT(a, n IN (1, 2))"},
        )

        for arrow_op, clickhouse_func in (("->", "JSONExtractRaw"), ("->>", "JSONExtractString")):
            with self.subTest(f"Ensure {arrow_op} operator roundtrips int values as subscripts"):
                self.validate_all(
                    f"SELECT foo {arrow_op} 1",
                    write={
                        "postgres": f"SELECT foo {arrow_op} 1",
                        "duckdb": f"SELECT foo {arrow_op} '$[1]'",
                    },
                )

            with self.subTest(
                f"Ensure {arrow_op} operator roundtrips string values that represent integers as keys"
            ):
                self.validate_all(
                    f"SELECT foo {arrow_op} '12'",
                    write={
                        "postgres": f"SELECT foo {arrow_op} '12'",
                        "clickhouse": f"SELECT {clickhouse_func}(foo, '12')",
                    },
                )

    def test_udt(self):
        def _validate_udt(sql: str):
            self.validate_identity(sql).to.assert_is(exp.DataType)

        _validate_udt("CAST(5 AS MyType)")
        _validate_udt('CAST(5 AS "MyType")')
        _validate_udt("CAST(5 AS MySchema.MyType)")
        _validate_udt('CAST(5 AS "MySchema"."MyType")')
        _validate_udt('CAST(5 AS MySchema."MyType")')
        _validate_udt('CAST(5 AS "MyCatalog"."MySchema"."MyType")')

    def test_round(self):
        self.validate_identity("ROUND(x)")
        self.validate_identity("ROUND(x, y)")
        self.validate_identity("ROUND(CAST(x AS DOUBLE PRECISION))")
        self.validate_identity("ROUND(CAST(x AS DECIMAL), 4)")
        self.validate_identity("ROUND(CAST(x AS INT), 4)")
        self.validate_all(
            "ROUND(CAST(CAST(x AS DOUBLE PRECISION) AS DECIMAL), 4)",
            read={
                "postgres": "ROUND(x::DOUBLE, 4)",
                "hive": "ROUND(x::DOUBLE, 4)",
                "bigquery": "ROUND(x::DOUBLE, 4)",
            },
        )
        self.validate_all(
            "ROUND(CAST(x AS DECIMAL(18, 3)), 4)", read={"duckdb": "ROUND(x::DECIMAL, 4)"}
        )

    def test_make_date(self):
        self.validate_all(
            "SELECT MAKE_DATE(2024, 1, 31)",
            read={
                "bigquery": "SELECT DATE(2024, 1, 31)",
                "duckdb": "SELECT MAKE_DATE(2024, 1, 31)",
                "spark": "SELECT MAKE_DATE(2024, 1, 31)",
                "tsql": "SELECT DATEFROMPARTS(2024, 1, 31)",
            },
            write={
                "bigquery": "SELECT DATE(2024, 1, 31)",
                "duckdb": "SELECT MAKE_DATE(2024, 1, 31)",
                "snowflake": "SELECT DATE_FROM_PARTS(2024, 1, 31)",
                "spark": "SELECT MAKE_DATE(2024, 1, 31)",
                "tsql": "SELECT DATEFROMPARTS(2024, 1, 31)",
            },
        )

    def test_extract_string_date_parts(self):
        for part in ("$$day$$", "U&'day'"):
            self.validate_all(
                f"SELECT EXTRACT({part} FROM DATE '2021-01-03')",
                write={"spark": "SELECT EXTRACT(DAY FROM CAST('2021-01-03' AS DATE))"},
            )

        for part in ("$$dec$$", "U&'dec'"):
            sql = f"SELECT EXTRACT({part} FROM DATE '2021-01-03')"
            self.validate_all(sql, write={"spark": UnsupportedError})
            self.validate_all(
                sql,
                write={"spark": "SELECT EXTRACT('dec' FROM CAST('2021-01-03' AS DATE))"},
            )

    def test_date_part_national_string(self):
        self.validate_all(
            "SELECT DATE_PART(N'day', DATE '2021-01-03')",
            write={"spark": "SELECT EXTRACT(DAY FROM CAST('2021-01-03' AS DATE))"},
        )

        sql = "SELECT DATE_PART(N'dec', DATE '2021-01-03')"
        self.validate_all(sql, write={"spark": UnsupportedError})
        self.validate_all(
            sql,
            write={"spark": "SELECT EXTRACT('dec' FROM CAST('2021-01-03' AS DATE))"},
        )

    def test_extract_quoted_date_part(self):
        sql = """SELECT EXTRACT("dec" FROM CAST('2024-01-01' AS DATE))"""
        for identify in (False, True):
            with self.subTest(identify=identify):
                self.validate_identity(sql, identify=identify)

        self.validate_all(
            """SELECT EXTRACT("day" FROM CAST('2024-01-01' AS DATE))""",
            write={
                "clickhouse": "SELECT EXTRACT(DAY FROM CAST('2024-01-01' AS Nullable(DATE)))",
                **dict.fromkeys(
                    ("drill", "hive", "mysql", "presto", "spark2", "spark", "databricks", "trino"),
                    "SELECT EXTRACT(DAY FROM CAST('2024-01-01' AS DATE))",
                ),
                "snowflake": "SELECT DATE_PART('day', CAST('2024-01-01' AS DATE))",
            },
            identify=True,
        )
        self.validate_all(
            """SELECT EXTRACT("years" FROM CURRENT_DATE), EXTRACT("d" FROM CURRENT_DATE)""",
            write={
                "clickhouse": "SELECT EXTRACT(YEARS FROM CURRENT_DATE()), EXTRACT(D FROM CURRENT_DATE())",
            },
        )
        self.validate_all(
            """SELECT EXTRACT("doy" FROM CURRENT_DATE)""",
            write={
                "drill": "SELECT EXTRACT(DOY FROM CURRENT_DATE)",
                "hive": UnsupportedError,
                "spark2": UnsupportedError,
                "spark": "SELECT EXTRACT(DOY FROM CURRENT_DATE)",
                "databricks": "SELECT EXTRACT(DOY FROM CURRENT_DATE)",
            },
        )
        self.validate_all(
            "SELECT EXTRACT('years' FROM CURRENT_DATE)",
            write={
                "hive": "SELECT EXTRACT(YEARS FROM CURRENT_DATE)",
                "spark2": UnsupportedError,
                "spark": "SELECT EXTRACT(YEARS FROM CURRENT_DATE)",
            },
        )
        self.validate_all(
            """SELECT EXTRACT("DaY" /* audit */ FROM DATE '2024-01-01')""",
            write={
                "snowflake": "SELECT DATE_PART('DaY' /* audit */, CAST('2024-01-01' AS DATE))",
            },
        )
        self.validate_all(
            sql,
            write={
                "clickhouse": UnsupportedError,
                "databricks": UnsupportedError,
                "drill": UnsupportedError,
                "hive": UnsupportedError,
                "mysql": UnsupportedError,
                "presto": UnsupportedError,
                "spark2": UnsupportedError,
                "spark": UnsupportedError,
                "trino": UnsupportedError,
            },
        )
        self.validate_all(
            sql,
            write={
                "clickhouse": """SELECT EXTRACT("dec" FROM CAST('2024-01-01' AS Nullable(DATE)))""",
                **dict.fromkeys(
                    ("databricks", "drill", "hive", "mysql", "spark2", "spark"),
                    "SELECT EXTRACT(`dec` FROM CAST('2024-01-01' AS DATE))",
                ),
                "oracle": sql,
                "presto": sql,
                "trino": sql,
            },
        )

        sql = "SELECT EXTRACT(YEAR_OF_WEEK FROM CAST('2024-01-01' AS DATE))"
        for part in ('"isoyear"', "'isoyear'"):
            self.validate_all(
                f"SELECT EXTRACT({part} FROM DATE '2024-01-01')",
                write={"presto": sql, "trino": sql},
            )

    def test_extract_date_parts(self):
        self.validate_all(
            "SELECT EXTRACT(ISODOW FROM CURRENT_DATE)",
            read={"trino": "SELECT DAY_OF_WEEK(CURRENT_DATE)"},
        )

        spark_sql = "SELECT EXTRACT(DOW_ISO FROM CAST('2024-06-16' AS DATE))"
        for part in ("ISODOW", "'isodow'"):
            self.validate_all(
                f"SELECT EXTRACT({part} FROM DATE '2024-06-16')",
                write={"spark": spark_sql, "databricks": spark_sql},
            )

        self.validate_all(
            "SELECT EXTRACT(DAY FROM CAST(x AS DATE)), EXTRACT(MONTH FROM CAST(x AS DATE)), EXTRACT(YEAR FROM CAST(x AS DATE))",
            read={
                "tsql": "SELECT DAY(x), MONTH(x), YEAR(x)",
            },
        )

        for part in ("DAY", "MONTH", "YEAR"):
            with self.subTest(f"Testing {part} of date input"):
                self.assertEqual(
                    annotate_types(parse_one(f"SELECT {part}(CAST(x AS DATE))", read="tsql")).sql(
                        "postgres"
                    ),
                    f"SELECT EXTRACT({part} FROM CAST(x AS DATE))",
                )

            with self.subTest(f"Testing {part} of integer input"):
                self.assertEqual(
                    annotate_types(
                        parse_one(f"SELECT {part}(t.col) FROM t", read="tsql"),
                        schema={"t": {"col": "int"}},
                    ).sql("postgres"),
                    f"SELECT EXTRACT({part} FROM CAST('1900-01-01' AS DATE) + t.col) FROM t",
                )

        self.assertEqual(
            annotate_types(
                parse_one("WITH t AS (SELECT 1 AS col) SELECT YEAR(t.col) FROM t", read="tsql")
            ).sql("postgres"),
            "WITH t AS (SELECT 1 AS col) SELECT EXTRACT(YEAR FROM CAST('1900-01-01' AS DATE) + t.col) FROM t",
        )

    def test_datatype(self):
        self.assertEqual(exp.DataType.build("XML", dialect="postgres").sql("postgres"), "XML")
        self.validate_identity("CREATE TABLE foo (data XML)")

    def test_locks(self):
        for key_type in ("FOR SHARE", "FOR UPDATE", "FOR NO KEY UPDATE", "FOR KEY SHARE"):
            with self.subTest(f"Test lock type {key_type}"):
                self.validate_identity(f"SELECT 1 FROM foo AS x {key_type} OF x")
        self.validate_identity(
            "LOCK TABLE foo, bar IN SHARE ROW EXCLUSIVE MODE", check_command_warning=True
        )
        self.validate_identity(
            "LOCK foo IN ACCESS EXCLUSIVE MODE NOWAIT", check_command_warning=True
        )

    def test_grant(self):
        grant_cmds = [
            "GRANT SELECT ON TABLE users TO role1",
            "GRANT INSERT, DELETE ON TABLE orders TO user1",
            "GRANT SELECT ON employees TO manager WITH GRANT OPTION",
            "GRANT USAGE ON SCHEMA finance TO user2",
            "GRANT ALL PRIVILEGES ON DATABASE mydb TO PUBLIC",
            "GRANT CREATE ON SCHEMA public TO developer",
            "GRANT CONNECT ON DATABASE testdb TO readonly_user",
            "GRANT TEMPORARY ON DATABASE testdb TO temp_user",
            "GRANT TRIGGER ON orders TO audit_role",
            "GRANT REFERENCES ON products TO foreign_key_user",
            "GRANT TRUNCATE ON logs TO admin_role",
            "GRANT UPDATE(salary) ON employees TO hr_manager",
            "GRANT SELECT(id, name), UPDATE(email) ON customers TO customer_service",
        ]

        for sql in grant_cmds:
            with self.subTest(f"Testing PostgreSQL's GRANT statement: {sql}"):
                self.validate_identity(sql)

        self.validate_identity(
            "GRANT EXECUTE ON FUNCTION calculate_bonus(integer) TO analyst",
            "GRANT EXECUTE ON FUNCTION CALCULATE_BONUS(integer) TO analyst",
        )

        advanced_grants = [
            "GRANT INSERT, DELETE ON ALL TABLES IN SCHEMA myschema TO user1",
            "GRANT developer_role TO john",
            "GRANT admin_role TO mary WITH ADMIN OPTION",
        ]

        for sql in advanced_grants:
            with self.subTest(f"Testing PostgreSQL's advanced GRANT statement: {sql}"):
                self.validate_identity(sql, check_command_warning=True)

    def test_revoke(self):
        revoke_cmds = [
            "REVOKE SELECT ON TABLE users FROM role1",
            "REVOKE INSERT, DELETE ON TABLE orders FROM user1",
            "REVOKE USAGE ON SCHEMA finance FROM user2",
            "REVOKE ALL PRIVILEGES ON DATABASE mydb FROM PUBLIC",
            "REVOKE CREATE ON SCHEMA public FROM developer",
            "REVOKE CONNECT ON DATABASE testdb FROM readonly_user",
            "REVOKE TEMPORARY ON DATABASE testdb FROM temp_user",
            "REVOKE TRIGGER ON orders FROM audit_role",
            "REVOKE REFERENCES ON products FROM foreign_key_user",
            "REVOKE TRUNCATE ON logs FROM admin_role",
            "REVOKE USAGE ON SCHEMA finance FROM user2 CASCADE",
            "REVOKE SELECT ON TABLE orders FROM user1 RESTRICT",
            "REVOKE GRANT OPTION FOR SELECT ON employees FROM manager",
            "REVOKE GRANT OPTION FOR SELECT ON employees FROM manager RESTRICT",
            "REVOKE UPDATE(salary) ON employees FROM hr_manager",
            "REVOKE SELECT(id, name), UPDATE(email) ON customers FROM customer_service",
        ]

        for sql in revoke_cmds:
            with self.subTest(f"Testing PostgreSQL's REVOKE statement: {sql}"):
                self.validate_identity(sql)

        self.validate_identity(
            "REVOKE EXECUTE ON FUNCTION calculate_bonus(integer) FROM analyst",
            "REVOKE EXECUTE ON FUNCTION CALCULATE_BONUS(integer) FROM analyst",
        )

        advanced_revoke_cmds = [
            "REVOKE INSERT, DELETE ON ALL TABLES IN SCHEMA myschema FROM user1",
            "REVOKE developer_role FROM john",
            "REVOKE admin_role FROM mary",
        ]

        for sql in advanced_revoke_cmds:
            with self.subTest(f"Testing PostgreSQL's advanced REVOKE statement: {sql}"):
                self.validate_identity(sql, check_command_warning=True)

    def test_begin_transaction(self):
        self.validate_all(
            "BEGIN",
            write={
                "postgres": "BEGIN",
                "presto": "START TRANSACTION",
                "trino": "START TRANSACTION",
            },
        )

        for keyword in ("TRANSACTION", "WORK"):
            for level in (
                "ISOLATION LEVEL SERIALIZABLE",
                "ISOLATION LEVEL READ COMMITTED",
                "NOT DEFFERABLE",
                "READ WRITE",
                "DEFERRABLE",
            ):
                with self.subTest(f"Testing Postgres's BEGIN {keyword} {level}"):
                    self.validate_identity(
                        f"BEGIN {keyword} {level}, {level}", f"BEGIN {level}, {level}"
                    ).assert_is(exp.Transaction)

    def test_interval_span(self):
        for time_str in ["1 01:", "1 01:00", "1.5 01:", "-0.25 01:"]:
            with self.subTest(f"Postgres INTERVAL span, omitted DAY TO MINUTE unit: {time_str}"):
                self.validate_identity(f"INTERVAL '{time_str}'")

        for time_str in [
            "1 01:01:",
            "1 01:01:",
            "1 01:01:01",
            "1 01:01:01.01",
            "1.5 01:01:",
            "-0.25 01:01:",
        ]:
            with self.subTest(f"Postgres INTERVAL span, omitted DAY TO SECOND unit: {time_str}"):
                self.validate_identity(f"INTERVAL '{time_str}'")

        # Ensure AND is not consumed as a unit following an omitted-span interval
        with self.subTest("Postgres INTERVAL span, omitted unit with following AND"):
            day_time_str = "a > INTERVAL '1 00:00' AND TRUE"
            self.validate_identity(day_time_str, "a > INTERVAL '1 00:00' AND TRUE")
            self.assertIsInstance(self.parse_one(day_time_str), exp.And)

    def test_postgres_create_trigger(self):
        basic_triggers = [
            "CREATE TRIGGER check_update BEFORE UPDATE ON accounts FOR EACH ROW EXECUTE FUNCTION CHECK_ACCOUNT_UPDATE()",
            "CREATE TRIGGER log_insert AFTER INSERT ON users FOR EACH ROW EXECUTE FUNCTION LOG_CHANGES()",
            "CREATE TRIGGER audit_changes AFTER INSERT OR UPDATE OR DELETE ON products FOR EACH ROW EXECUTE FUNCTION AUDIT_LOG()",
            "CREATE TRIGGER check_balance BEFORE UPDATE OF balance, status ON accounts FOR EACH ROW EXECUTE FUNCTION VALIDATE_BALANCE()",
            "CREATE TRIGGER conditional_trigger BEFORE UPDATE ON users FOR EACH ROW WHEN (OLD.id <> NEW.id) EXECUTE FUNCTION CHECK_ID_CHANGE()",
            "CREATE TRIGGER statement_trigger AFTER INSERT ON orders FOR EACH STATEMENT EXECUTE FUNCTION UPDATE_SUMMARY()",
            "CREATE TRIGGER instead_trigger INSTEAD OF INSERT ON user_view FOR EACH ROW EXECUTE FUNCTION HANDLE_INSERT()",
            "CREATE OR REPLACE TRIGGER replace_trigger BEFORE INSERT ON users FOR EACH ROW EXECUTE FUNCTION LOG_INSERT()",
            "CREATE TRIGGER param_trigger BEFORE INSERT ON users FOR EACH ROW EXECUTE FUNCTION LOG_WITH_PARAMS('insert', 'users')",
            "CREATE TRIGGER my_trigger BEFORE INSERT ON myschema.users FOR EACH ROW EXECUTE FUNCTION LOG_CHANGES()",
            "CREATE TRIGGER trg_foo BEFORE UPDATE ON bar.bat FOR EACH ROW EXECUTE FUNCTION baz.asdf()",
            "CREATE TRIGGER trg_foo BEFORE UPDATE ON bar.bat FOR EACH ROW EXECUTE FUNCTION c.s.asdf('x', 1)",
            "CREATE TRIGGER truncate_trigger BEFORE TRUNCATE ON users FOR EACH STATEMENT EXECUTE FUNCTION LOG_TRUNCATE()",
            "CREATE TRIGGER complex_when BEFORE UPDATE ON accounts FOR EACH ROW WHEN (OLD.balance IS DISTINCT FROM NEW.balance AND NEW.balance > 0) EXECUTE FUNCTION CHECK_BALANCE()",
            "CREATE TRIGGER emp_stamp BEFORE INSERT OR UPDATE ON emp FOR EACH ROW EXECUTE FUNCTION EMP_STAMP()",
            "CREATE TRIGGER view_insert INSTEAD OF INSERT ON my_view FOR EACH ROW EXECUTE FUNCTION VIEW_INSERT_ROW()",
            "CREATE TRIGGER check_update BEFORE UPDATE OF balance ON accounts FOR EACH ROW EXECUTE FUNCTION CHECK_ACCOUNT_UPDATE()",
            "CREATE TRIGGER restock AFTER UPDATE ON products FOR EACH ROW WHEN (OLD.count <> NEW.count) EXECUTE FUNCTION RESTOCK_ITEM()",
            "CREATE TRIGGER multi_col_update BEFORE UPDATE OF col1, col2, col3, col4 ON accounts FOR EACH ROW EXECUTE FUNCTION CHECK_COLUMNS()",
            "CREATE TRIGGER all_events AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON audit_table FOR EACH STATEMENT EXECUTE FUNCTION LOG_ALL_CHANGES()",
        ]

        referencing_triggers = [
            "CREATE TRIGGER track_new_rows AFTER INSERT ON users REFERENCING NEW TABLE AS new_data FOR EACH STATEMENT EXECUTE FUNCTION PROCESS_NEW_USERS()",
            "CREATE TRIGGER track_changes AFTER UPDATE ON accounts REFERENCING OLD TABLE AS old_data NEW TABLE AS new_data FOR EACH STATEMENT EXECUTE FUNCTION COMPARE_CHANGES()",
            "CREATE TRIGGER statistics_update AFTER UPDATE ON sales REFERENCING OLD TABLE AS old_sales NEW TABLE AS new_sales FOR EACH STATEMENT EXECUTE FUNCTION UPDATE_STATISTICS()",
        ]

        constraint_triggers = [
            "CREATE CONSTRAINT TRIGGER check_integrity AFTER INSERT ON users FOR EACH ROW EXECUTE FUNCTION VALIDATE_USER()",
            "CREATE CONSTRAINT TRIGGER deferred_check AFTER INSERT ON orders DEFERRABLE FOR EACH ROW EXECUTE FUNCTION CHECK_ORDER()",
            "CREATE CONSTRAINT TRIGGER deferred_check AFTER INSERT ON orders DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION CHECK_ORDER()",
            "CREATE CONSTRAINT TRIGGER immediate_check AFTER INSERT ON orders NOT DEFERRABLE INITIALLY IMMEDIATE FOR EACH ROW EXECUTE FUNCTION CHECK_ORDER()",
            "CREATE CONSTRAINT TRIGGER fk_check AFTER UPDATE ON orders FROM users FOR EACH ROW EXECUTE FUNCTION CHECK_FOREIGN_KEY()",
            "CREATE CONSTRAINT TRIGGER fk_check AFTER UPDATE ON orders FROM public.users FOR EACH ROW EXECUTE FUNCTION CHECK_FOREIGN_KEY()",
            "CREATE CONSTRAINT TRIGGER if_dist_exists AFTER INSERT OR UPDATE ON films DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION CHECK_FOREIGN_KEY('distributors', 'did')",
            "CREATE CONSTRAINT TRIGGER check_fk AFTER INSERT ON orders FROM customers FOR EACH ROW EXECUTE FUNCTION CHECK_CUSTOMER_EXISTS()",
            "CREATE CONSTRAINT TRIGGER complex_trigger AFTER UPDATE OF col1, col2 ON mytable FROM reftable DEFERRABLE INITIALLY DEFERRED REFERENCING OLD TABLE AS old_data NEW TABLE AS new_data FOR EACH STATEMENT WHEN (OLD.status <> NEW.status) EXECUTE FUNCTION COMPLEX_CHECK('param1', 'param2')",
        ]

        for sql in basic_triggers + referencing_triggers + constraint_triggers:
            with self.subTest(sql):
                self.validate_identity(sql)

        self.validate_identity(
            "CREATE TRIGGER proc_trigger BEFORE INSERT ON users FOR EACH ROW EXECUTE PROCEDURE LOG_CHANGES()",
            "CREATE TRIGGER proc_trigger BEFORE INSERT ON users FOR EACH ROW EXECUTE FUNCTION LOG_CHANGES()",
        )
        self.validate_identity(
            'CREATE TRIGGER "MyTrigger" BEFORE INSERT ON "MyTable" FOR EACH ROW EXECUTE FUNCTION MYFUNCTION()'
        )

    def test_postgis_distance_3d(self):
        self.validate_identity("SELECT a <<->> b")

    def test_extension_distance_operator(self):
        self.validate_identity("SELECT id FROM items ORDER BY embedding <=> '[3,1,2]' LIMIT 5")
        comparison = self.validate_identity("a + b <=> c < 0.5").assert_is(exp.LT)
        operator = comparison.this.assert_is(exp.Operator)
        self.assertEqual(operator.args["operator"], "<=>")
        operator.this.assert_is(exp.Add)
        self.validate_identity("a OPERATOR(public.<=>) b")

    def test_preserve_is_not_null(self):
        self.validate_identity("SELECT r IS NOT NULL FROM t")
        self.validate_identity("SELECT NOT r IS NULL FROM t")
        self.validate_identity("SELECT NOT r IS NOT NULL FROM t")
        self.validate_identity("SELECT r NOTNULL FROM t", "SELECT r IS NOT NULL FROM t")
        self.validate_identity("SELECT r ISNULL FROM t", "SELECT r IS NULL FROM t")

        is_not_null = self.parse_one("r IS NOT NULL")
        is_not_null.assert_is(exp.Is)
        self.assertTrue(is_not_null.args.get("negate"))

    def test_date_interval_timestamp(self):
        for sql in (
            "DATE '2024-01-01' + INTERVAL '1 day'",
            "INTERVAL '1 day' + DATE '2024-01-01'",
            "DATE '2024-01-01' - INTERVAL '1 day'",
            "DATE '2024-01-01' + INTERVAL '1 hour'",
            "INTERVAL '1 hour' + (DATE '2024-01-01' + INTERVAL '1 day')",
        ):
            with self.subTest(sql):
                expression = annotate_types(self.parse_one(sql), dialect="postgres")
                self.assertEqual(expression.type, exp.DataType.build("TIMESTAMP"))

        for sql, expected in (
            (
                "SELECT DATE '2024-01-01' + INTERVAL '1 day' AS value",
                "SELECT CAST('2024-01-02' AS TIMESTAMP) AS \"value\"",
            ),
            (
                "SELECT INTERVAL '1 day' + DATE '2024-01-01' AS value",
                "SELECT CAST('2024-01-02' AS TIMESTAMP) AS \"value\"",
            ),
            (
                "SELECT DATE '2024-01-02' - INTERVAL '1 day' AS value",
                "SELECT CAST('2024-01-01' AS TIMESTAMP) AS \"value\"",
            ),
            (
                "SELECT DATE '2024-01-01' + INTERVAL '1 hour' AS value",
                "SELECT CAST('2024-01-01 01:00:00' AS TIMESTAMP) AS \"value\"",
            ),
            (
                "SELECT INTERVAL '1 hour' + (DATE '2024-01-01' + INTERVAL '1 day') AS value",
                "SELECT CAST('2024-01-02 01:00:00' AS TIMESTAMP) AS \"value\"",
            ),
        ):
            with self.subTest(sql):
                self.assertEqual(
                    optimize(self.parse_one(sql), dialect="postgres").sql("postgres"),
                    expected,
                )
                self.assertEqual(
                    simplify(
                        annotate_types(self.parse_one(sql), dialect="postgres"),
                        dialect="postgres",
                    ).sql("postgres", identify=True),
                    expected,
                )

        expression = annotate_types(
            self.parse_one("SELECT t.i + DATE '2024-01-30' + INTERVAL '1 day' FROM t AS t"),
            schema={"t": {"i": "INTERVAL"}},
            dialect="postgres",
        )
        self.assertEqual(
            simplify(expression, dialect="postgres").sql("postgres"),
            "SELECT t.i + CAST('2024-01-30' AS DATE) + INTERVAL '1 DAY' FROM t AS t",
        )

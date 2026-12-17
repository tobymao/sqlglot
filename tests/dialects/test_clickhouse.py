from datetime import date, datetime, timezone
from sqlglot import exp, parse_one
from sqlglot.dialects import ClickHouse
from sqlglot.expressions import convert
from sqlglot.optimizer import traverse_scope
from sqlglot.optimizer.annotate_types import annotate_types
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.qualify_columns import quote_identifiers
from tests.dialects.test_dialect import Validator
from sqlglot.errors import ErrorLevel, ParseError, UnsupportedError


class TestClickhouse(Validator):
    dialect = "clickhouse"

    def test_extract_quoted_date_parts(self):
        units = (
            "epoch",
            "dow",
            "doy",
            "isodow",
            "isoyear",
            "century",
            "decade",
            "millennium",
            "timezone_hour",
            "timezone_minute",
        )
        for unit in units:
            with self.subTest(unit=unit):
                expression = parse_one(f'EXTRACT("{unit}" FROM ts)', read="postgres")
                self.assertEqual(
                    expression.sql(self.dialect, unsupported_level=ErrorLevel.RAISE),
                    f"EXTRACT({unit.upper()} FROM ts)",
                )

    def test_signed_literals(self):
        self.validate_identity("SELECT -128, -(128), -(-128), - -128")
        self.validate_identity("SELECT +1, +-1, +(-1), -+1")
        self.validate_all(
            "SELECT +'a', +s FROM (SELECT 'a' AS s) AS t",
            write={"duckdb": "SELECT 'a', s FROM (SELECT 'a' AS s) AS t"},
        )

    def test_xor_missing_arguments(self):
        for sql in ("SELECT xor()", "SELECT xor(;)", "SELECT xor(,)", "SELECT xor(0, xor())"):
            for error_level in (ErrorLevel.RAISE, ErrorLevel.IMMEDIATE):
                with self.subTest(sql=sql, error_level=error_level), self.assertRaises(ParseError):
                    self.parse_one(sql, error_level=error_level)

    def test_nested_json_select(self):
        query = self.validate_identity(
            "SELECT col.^nested, t.col2.^nested, t.col3.^nested.twice FROM t"
        )
        nested = query.selects[0].assert_is(exp.NestedJSONSelect)
        self.assertEqual(str(nested), "col.^nested")
        with self.assertRaises(UnsupportedError):
            nested.sql("postgres", unsupported_level=ErrorLevel.RAISE)

    def test_clickhouse(self):
        self.validate_identity(
            "cast(notEmpty(report_task_id)?report_task_id:'-1' AS text)",
            "CAST(CASE WHEN notEmpty(report_task_id) THEN report_task_id ELSE '-1' END AS String)",
        )

        self.validate_identity(
            r"SELECT $$a\$b$$",
            r"SELECT 'a\\$b'",
        )

        expr = quote_identifiers(self.parse_one("{start_date:String}"), dialect="clickhouse")
        self.assertEqual(expr.sql("clickhouse"), "{start_date: String}")

        for string_type_enum in ClickHouse.Generator.STRING_TYPE_MAPPING:
            self.validate_identity(f"CAST(x AS {string_type_enum.value})", "CAST(x AS String)")

        # Arrays, maps and tuples can't be Nullable in ClickHouse
        for non_nullable_type in ("ARRAY<INT>", "MAP<INT, INT>", "STRUCT(a: INT)"):
            try_cast = parse_one(f"TRY_CAST(x AS {non_nullable_type})")
            target_type = try_cast.to.sql("clickhouse")
            self.assertEqual(try_cast.sql("clickhouse"), f"CAST(x AS {target_type})")

        for nullable_type in ("INT", "UINT", "BIGINT", "FLOAT", "DOUBLE", "TEXT", "DATE", "UUID"):
            try_cast = parse_one(f"TRY_CAST(x AS {nullable_type})")
            target_type = exp.DataType.build(nullable_type, dialect="clickhouse").sql("clickhouse")
            self.assertEqual(try_cast.sql("clickhouse"), f"CAST(x AS Nullable({target_type}))")

        expr = parse_one("count(x)")
        self.assertEqual(expr.sql(dialect="clickhouse"), "COUNT(x)")

        self.validate_identity("SELECT 1 SETTINGS log_comment = 'performance'")
        self.validate_identity('SELECT DISTINCT ON ("id") * FROM t')
        self.validate_identity("SELECT 1 OR (1 = 2)")
        self.validate_identity("SELECT 1 AND (1 = 2)")
        self.validate_identity("SELECT json.a.:Int64")
        self.validate_identity("SELECT json.a.:JSON.b.:Int64")
        self.validate_identity('SELECT json.a.b.:"Array(JSON)".c')
        self.validate_identity('SELECT json.a.b.:"Array(Array(JSON))".c')
        self.validate_identity("SELECT json.a.b[].c", 'SELECT json.a.b.:"Array(JSON)".c')
        self.validate_identity("SELECT json.a.b[][]", 'SELECT json.a.b.:"Array(Array(JSON))"')
        self.validate_identity("WITH arrayJoin([(1, [2, 3])]) AS arr SELECT arr")
        self.validate_identity("CAST(1 AS Bool)")
        self.validate_identity("SELECT toString(CHAR(104.1, 101, 108.9, 108.9, 111, 32))")
        self.validate_identity("@macro").assert_is(exp.Parameter).this.assert_is(exp.Var)
        self.validate_identity("SELECT toFloat(like)")
        self.validate_identity("SELECT like")
        self.validate_identity("SELECT STR_TO_DATE(str, fmt, tz)")
        self.validate_identity("SELECT STR_TO_DATE('05 12 2000', '%d %m %Y')")
        self.validate_identity("SELECT EXTRACT(YEAR FROM toDateTime('2023-02-01'))")
        self.validate_identity("extract(haystack, pattern)")
        self.validate_identity("SELECT * FROM x LIMIT 1 UNION ALL SELECT * FROM y")
        self.validate_identity(
            "SELECT 1 UNION ALL SELECT 2 INTERSECT SELECT 2 FORMAT JSON",
            "SELECT 1 UNION ALL (SELECT 2 INTERSECT SELECT 2) FORMAT JSON",
        )
        self.validate_identity(
            "SELECT 1 UNION ALL SELECT 1 INTERSECT SELECT 1 LIMIT 1 SETTINGS limit = 1",
            "SELECT 1 UNION ALL (SELECT 1 INTERSECT SELECT 1 LIMIT 1) SETTINGS limit = 1",
        )
        self.validate_identity("SELECT CAST(x AS Tuple(String, Array(Nullable(Float64))))")
        self.validate_identity("countIf(x, y)")
        self.validate_identity("x = y")
        self.validate_identity("x <> y")
        self.validate_identity("SELECT * FROM (SELECT a FROM b SAMPLE 0.01)")
        self.validate_identity("SELECT * FROM (SELECT a FROM b SAMPLE 1 / 10 OFFSET 1 / 2)")
        self.validate_identity("SELECT sum(foo * bar) FROM bla SAMPLE 10000000")
        self.validate_identity("CAST(x AS Nested(ID UInt32, Serial UInt32, EventTime DateTime))")
        self.validate_identity("CAST(x AS Enum('hello' = 1, 'world' = 2))")
        self.validate_identity("CAST(x AS Enum('hello', 'world'))")
        self.validate_identity("CAST(x AS Enum('hello' = 1, 'world'))")
        self.validate_identity("CAST(x AS Enum8('hello' = -123, 'world'))")
        self.validate_identity("CAST(x AS FixedString(1))")
        self.validate_identity("CAST(x AS LowCardinality(FixedString))")
        self.validate_identity("SELECT isNaN(1.0)")
        self.validate_identity("SELECT startsWith('Spider-Man', 'Spi')")
        self.validate_identity("SELECT xor(TRUE, FALSE)")
        self.validate_identity("CAST(['hello'], 'Array(Enum8(''hello'' = 1))')")
        self.validate_identity("SELECT x, COUNT() FROM y GROUP BY x WITH TOTALS")
        self.validate_identity("SELECT x, COUNT() FROM y GROUP BY x WITH TOTALS LIMIT 1")
        self.validate_identity("SELECT INTERVAL t.days DAY")
        self.validate_identity("SELECT match('abc', '([a-z]+)')")
        self.validate_identity("dictGet(x, 'y')")
        self.validate_identity("WITH final AS (SELECT 1) SELECT * FROM final")
        self.validate_identity("SELECT * FROM x FINAL")
        self.validate_identity("SELECT * FROM x AS y FINAL")
        self.validate_identity('SELECT event_id FROM "analytics"."events_view"(final = 1)')
        self.validate_identity(
            'SELECT event_id FROM "analytics"."uniqExactIf"(final = 1)',
            'SELECT event_id FROM "analytics".uniqExactIf(final = 1)',
        )
        self.validate_identity(
            'SELECT event_id FROM "analytics"."sum"(final = 1)',
            'SELECT event_id FROM "analytics".sum(final = 1)',
        )
        self.validate_identity("'a' IN mapKeys(map('a', 1, 'b', 2))")
        self.validate_identity("CAST((1, 2) AS Tuple(a Int8, b Int16))")
        self.validate_identity("SELECT * FROM foo LEFT ANY JOIN bla")
        self.validate_identity("SELECT * FROM foo LEFT ASOF JOIN bla")
        self.validate_identity("SELECT * FROM foo ASOF JOIN bla")
        self.validate_identity("SELECT * FROM foo ANY JOIN bla")
        self.validate_identity("SELECT * FROM foo PASTE JOIN bla")
        self.validate_identity("SELECT * FROM foo AS a PASTE JOIN bla AS b PASTE JOIN baz AS c")
        self.validate_identity("SELECT paste(paste) FROM paste AS paste")
        self.validate_identity("SELECT * FROM foo GLOBAL ANY JOIN bla")
        self.validate_identity("SELECT * FROM foo GLOBAL LEFT ANY JOIN bla")
        self.validate_identity("SELECT quantile(0.5)(a)")
        self.validate_identity("SELECT quantiles(0.5)(a) AS x FROM t")
        self.validate_identity("SELECT quantilesIf(0.5)(a, a > 1) AS x FROM t")
        self.validate_identity("SELECT quantileState(0.5)(a) AS x FROM t")
        self.validate_identity("SELECT deltaSumMerge(a) AS x FROM t")
        self.validate_identity("SELECT quantiles(0.1, 0.2, 0.3)(a)")
        self.validate_identity("SELECT quantileTiming(0.5)(RANGE(100))")
        self.validate_identity("SELECT histogram(5)(a)")
        self.validate_identity("SELECT groupUniqArray(2)(a)")
        self.validate_identity("SELECT exponentialTimeDecayedAvg(60)(a, b)")
        self.validate_identity("levenshteinDistance(col1, col2)", "editDistance(col1, col2)")
        self.validate_identity("jaroWinklerSimilarity('hello', 'world')")
        self.validate_all(
            "varPop(x)",
            read={
                "": "VAR_POP(x)",
                "clickhouse": "varPop(x)",
                "duckdb": "VAR_POP(x)",
                "postgres": "VAR_POP(x)",
            },
        )
        for ch_name, op in (("groupBitAnd", "AND"), ("groupBitOr", "OR"), ("groupBitXor", "XOR")):
            self.validate_all(
                f"{ch_name}(x)",
                read={
                    "": f"BITWISE_{op}_AGG(x)",
                    "clickhouse": f"{ch_name}(x)",
                    "duckdb": f"BIT_{op}(x)",
                    "postgres": f"BIT_{op}(x)",
                },
                write={"duckdb": f"BIT_{op}(x)", "postgres": f"BIT_{op}(x)"},
            )
        self.validate_identity("SELECT groupBitAndIf(x, y) FROM t").selects[0].assert_is(
            exp.CombinedAggFunc
        )
        window = self.validate_identity("SELECT groupBitAnd(x) OVER (PARTITION BY y) FROM t")
        window.selects[0].assert_is(exp.Window).this.assert_is(exp.BitwiseAndAgg)
        self.validate_all(
            "toDayOfMonth(x)",
            read={
                "": "DAY_OF_MONTH(x)",
                "snowflake": "DAYOFMONTH(x)",
            },
        )
        self.validate_all(
            "toDayOfYear(x)",
            read={
                "": "DAY_OF_YEAR(x)",
                "snowflake": "DAYOFYEAR(x)",
            },
        )
        self.validate_all(
            "toDayOfWeek(x)",
            read={
                "": "DAYOFWEEK_ISO(x)",
                "clickhouse": "DAYOFWEEK(x)",
                "duckdb": "ISODOW(x)",
                "snowflake": "DAYOFWEEKISO(x)",
            },
            write={"duckdb": "ISODOW(x)", "snowflake": "DAYOFWEEKISO(x)"},
        )
        self.validate_all(
            "toISOWeek(x)",
            read={
                "": "WEEK_OF_YEAR(x)",
                "presto": "WEEK(x)",
                "snowflake": "WEEKISO(x)",
            },
            write={"duckdb": "WEEKOFYEAR(x)", "snowflake": "WEEKISO(x)"},
        )
        self.validate_all(
            "toISOYear(x)",
            read={
                "": "YEAR_OF_WEEK_ISO(x)",
                "snowflake": "YEAROFWEEKISO(x)",
            },
            write={"duckdb": "EXTRACT(ISOYEAR FROM x)", "snowflake": "YEAROFWEEKISO(x)"},
        )
        self.validate_all(
            "toDayOfWeek(x, 2)",
            read={"duckdb": "EXTRACT(DOW FROM x)", "clickhouse": "DAYOFWEEK(x, 2)"},
        )
        self.validate_all(
            "toDayOfWeek(x, 3)",
            read={"bigquery": "EXTRACT(DAYOFWEEK FROM x)", "clickhouse": "DAYOFWEEK(x, 3)"},
        )
        self.validate_identity("DAYOFWEEK(x, 0)", "toDayOfWeek(x, 0)")
        self.validate_identity("DAYOFWEEK(x, 1, 'UTC')", "toDayOfWeek(x, 1, 'UTC')")
        self.validate_transpile("DAYOFWEEK(x)", "ISODOW(x)", "duckdb")
        self.validate_identity("DAY_OF_WEEK(x)", "toDayOfWeek(x)")
        self.validate_identity("DAY_OF_WEEK(x, 2)", "toDayOfWeek(x, 2)")
        self.validate_identity("DAY_OF_WEEK(x, 1, 'UTC')", "toDayOfWeek(x, 1, 'UTC')")
        self.validate_identity("toISOWeek(x, 'UTC')")
        self.validate_identity("toISOYear(x, 'UTC')")
        self.validate_identity("SELECT * FROM foo WHERE x GLOBAL IN (SELECT * FROM bar)")
        self.validate_identity("SELECT * FROM foo WHERE x GLOBAL NOT IN (SELECT * FROM bar)")
        self.validate_identity("POSITION(haystack, needle)")
        self.validate_identity("POSITION(haystack, needle, position)")
        self.validate_identity("CAST(x AS DATETIME)", "CAST(x AS DateTime)")
        self.validate_identity("CAST(x AS TIMESTAMPTZ)", "CAST(x AS DateTime)")
        self.validate_identity("CAST(x as MEDIUMINT)", "CAST(x AS Int32)")
        self.validate_identity("CAST(x AS DECIMAL(38, 2))", "CAST(x AS Decimal(38, 2))")
        self.validate_identity("SELECT arrayJoin([1, 2, 3] AS src) AS dst, 'Hello', src")
        self.validate_identity("""SELECT JSONExtractString('{"x": {"y": 1}}', 'x', 'y')""")
        self.validate_identity("""SELECT JSONExtractRaw('{"x": {"y": 1}}', 'x', 'y')""")
        self.validate_identity("SELECT * FROM table LIMIT 1 BY a, b")
        self.validate_identity("SELECT * FROM table LIMIT 2 OFFSET 1 BY a, b")
        self.validate_identity("TRUNCATE TABLE t1 ON CLUSTER test_cluster")
        self.validate_identity("TRUNCATE TABLE t1 ON CLUSTER '{cluster}'")
        self.validate_identity("TRUNCATE DATABASE db")
        self.validate_identity("TRUNCATE DATABASE db ON CLUSTER test_cluster")
        self.validate_identity("TRUNCATE DATABASE db ON CLUSTER '{cluster}'")

        # Numeric trunc
        self.validate_identity("trunc(3.14159, 2)").assert_is(exp.Trunc)
        self.validate_identity("trunc(3.14159)").assert_is(exp.Trunc)
        self.validate_all(
            "trunc(3.14159, 2)",
            read={"postgres": "TRUNC(3.14159, 2)"},
        )

        self.validate_identity("EXCHANGE TABLES x.a AND y.b", check_command_warning=True)
        self.validate_identity("CREATE TABLE test (id UInt8) ENGINE=Null()")
        self.validate_identity(
            "SELECT * FROM foo ORDER BY bar OFFSET 0 ROWS FETCH NEXT 10 ROWS WITH TIES"
        )
        self.validate_all(
            "SELECT 1 AS x LIMIT 1",
            read={"postgres": "SELECT 1 AS x FETCH FIRST ROW ONLY"},
        )
        self.validate_all(
            "SELECT 1 AS x LIMIT 2 OFFSET 1",
            read={"postgres": "SELECT 1 AS x OFFSET 1 ROW FETCH FIRST 2 ROWS ONLY"},
        )
        self.validate_all(
            "SELECT 1 AS x ORDER BY x NULLS FIRST FETCH FIRST 1 ROWS ONLY UNION ALL SELECT 2 AS x",
            write={
                "clickhouse": "SELECT 1 AS x ORDER BY x NULLS FIRST FETCH FIRST 1 ROWS ONLY UNION ALL SELECT 2 AS x",
                "duckdb": "(SELECT 1 AS x ORDER BY x NULLS FIRST LIMIT 1) UNION ALL SELECT 2 AS x",
                "postgres": "(SELECT 1 AS x ORDER BY x NULLS FIRST FETCH FIRST 1 ROWS ONLY) UNION ALL SELECT 2 AS x",
                "sqlite": "SELECT * FROM (SELECT 1 AS x ORDER BY x LIMIT 1) UNION ALL SELECT 2 AS x",
                "tsql": "SELECT * FROM (SELECT 1 AS x ORDER BY x OFFSET 0 ROWS FETCH FIRST 1 ROWS ONLY) AS _l_0 UNION ALL SELECT 2 AS x",
            },
        )
        self.validate_all(
            "SELECT 2 AS x UNION ALL SELECT 1 AS x ORDER BY x NULLS FIRST FETCH FIRST 1 ROWS ONLY",
            write={
                "clickhouse": "SELECT 2 AS x UNION ALL SELECT 1 AS x ORDER BY x NULLS FIRST FETCH FIRST 1 ROWS ONLY",
                "duckdb": "SELECT 2 AS x UNION ALL (SELECT 1 AS x ORDER BY x NULLS FIRST LIMIT 1)",
                "postgres": "SELECT 2 AS x UNION ALL (SELECT 1 AS x ORDER BY x NULLS FIRST FETCH FIRST 1 ROWS ONLY)",
                "sqlite": "SELECT 2 AS x UNION ALL SELECT * FROM (SELECT 1 AS x ORDER BY x LIMIT 1)",
                "tsql": "SELECT 2 AS x UNION ALL SELECT * FROM (SELECT 1 AS x ORDER BY x OFFSET 0 ROWS FETCH FIRST 1 ROWS ONLY) AS _l_0",
            },
        )

        self.validate_all(
            "SELECT 1 AS x ORDER BY x NULLS FIRST LIMIT 1 OFFSET 1 UNION ALL SELECT 2 AS x",
            write={
                "tsql": "SELECT * FROM (SELECT 1 AS x ORDER BY x OFFSET 1 ROWS FETCH FIRST 1 ROWS ONLY) AS _l_0 UNION ALL SELECT 2 AS x"
            },
        )
        self.validate_identity(
            "SELECT DATE_BIN(toDateTime('2023-01-01 14:45:00'), INTERVAL '1' MINUTE, toDateTime('2023-01-01 14:35:30'), 'UTC')",
        )
        self.validate_identity(
            "SELECT CAST(1730098800 AS DateTime64) AS DATETIME, 'test' AS interp ORDER BY DATETIME WITH FILL FROM toDateTime64(1730098800, 3) - INTERVAL '7' HOUR TO toDateTime64(1730185140, 3) - INTERVAL '7' HOUR STEP toIntervalSecond(900) INTERPOLATE (interp)"
        )
        self.validate_identity(
            "SELECT number, COUNT() OVER (PARTITION BY number % 3) AS partition_count FROM numbers(10) WINDOW window_name AS (PARTITION BY number) QUALIFY partition_count = 4 ORDER BY number"
        )
        self.validate_identity(
            "SELECT id, quantileGK(100, 0.95)(reading) OVER (PARTITION BY id ORDER BY id RANGE BETWEEN 30000 PRECEDING AND CURRENT ROW) AS window FROM table"
        )
        self.validate_identity(
            "SELECT * FROM table LIMIT 1 BY CONCAT(datalayerVariantNo, datalayerProductId, warehouse)"
        )
        self.validate_identity(
            """SELECT JSONExtractString('{"a": "hello", "b": [-100, 200.0, 300]}', 'a')"""
        )
        self.validate_all(
            "SELECT JSONExtractRaw(payload, 'amount'), JSONExtractString(payload, 'amount')",
            read={
                "postgres": "SELECT payload -> 'amount', payload ->> 'amount'",
            },
            write={
                "postgres": "SELECT payload -> 'amount', payload ->> 'amount'",
            },
        )
        self.validate_identity(
            "ATTACH DATABASE DEFAULT ENGINE = ORDINARY", check_command_warning=True
        )
        self.validate_identity(
            "SELECT n, source FROM (SELECT toFloat32(number % 10) AS n, 'original' AS source FROM numbers(10) WHERE number % 3 = 1) ORDER BY n WITH FILL"
        )
        self.validate_identity(
            "SELECT n, source FROM (SELECT toFloat32(number % 10) AS n, 'original' AS source FROM numbers(10) WHERE number % 3 = 1) ORDER BY n WITH FILL FROM 0 TO 5.51 STEP 0.5"
        )
        self.validate_identity(
            "SELECT toDate((number * 10) * 86400) AS d1, toDate(number * 86400) AS d2, 'original' AS source FROM numbers(10) WHERE (number % 3) = 1 ORDER BY d2 WITH FILL, d1 WITH FILL STEP 5"
        )
        self.validate_identity(
            "SELECT n, source, inter FROM (SELECT toFloat32(number % 10) AS n, 'original' AS source, number AS inter FROM numbers(10) WHERE number % 3 = 1) ORDER BY n WITH FILL FROM 0 TO 5.51 STEP 0.5 INTERPOLATE (inter AS inter + 1)"
        )
        self.validate_identity(
            "SELECT SUM(1) AS impressions, arrayJoin(cities) AS city, arrayJoin(browsers) AS browser FROM (SELECT ['Istanbul', 'Berlin', 'Bobruisk'] AS cities, ['Firefox', 'Chrome', 'Chrome'] AS browsers) GROUP BY 2, 3"
        )
        self.validate_identity(
            "SELECT sum(1) AS impressions, (arrayJoin(arrayZip(cities, browsers)) AS t).1 AS city, t.2 AS browser FROM (SELECT ['Istanbul', 'Berlin', 'Bobruisk'] AS cities, ['Firefox', 'Chrome', 'Chrome'] AS browsers) GROUP BY 2, 3"
        )
        self.validate_identity(
            'SELECT CAST(tuple(1 AS "a", 2 AS "b", 3.0 AS "c").2 AS Nullable(String))'
        )
        self.validate_identity(
            "CREATE TABLE test (id UInt8) ENGINE=AggregatingMergeTree() ORDER BY tuple()"
        )
        self.validate_identity(
            "CREATE TABLE test UUID '28f1c61c-2970-457a-bffe-454156ddcfef' (n UInt64) ENGINE=MergeTree"
        )
        self.validate_identity(
            "CREATE TABLE test ON CLUSTER default (id UInt8) ENGINE=AggregatingMergeTree() ORDER BY tuple()"
        )
        self.validate_identity(
            "CREATE TABLE test ON CLUSTER '{cluster}' (id UInt8) ENGINE=AggregatingMergeTree() ORDER BY tuple()"
        )
        self.validate_identity(
            "CREATE MATERIALIZED VIEW test_view ON CLUSTER cl1 (id UInt8) ENGINE=AggregatingMergeTree() ORDER BY tuple() AS SELECT * FROM test_data"
        )
        self.validate_identity(
            "CREATE MATERIALIZED VIEW test_view ON CLUSTER '{cluster}' (id UInt8) ENGINE=AggregatingMergeTree() ORDER BY tuple() AS SELECT * FROM test_data"
        )
        self.validate_identity(
            "CREATE MATERIALIZED VIEW test_view ON CLUSTER cl1 TO table1 AS SELECT * FROM test_data"
        )
        self.validate_identity(
            "CREATE MATERIALIZED VIEW test_view ON CLUSTER '{cluster}' TO table1 AS SELECT * FROM test_data"
        )
        self.validate_identity(
            "CREATE MATERIALIZED VIEW test_view TO db.table1 (id UInt8) AS SELECT * FROM test_data"
        )
        self.validate_identity(
            "CREATE TABLE t (foo String CODEC(LZ4HC(9), ZSTD, DELTA), size String ALIAS formatReadableSize(size_bytes), INDEX idx1 a TYPE bloom_filter(0.001) GRANULARITY 1, INDEX idx2 a TYPE set(100) GRANULARITY 2, INDEX idx3 a TYPE minmax GRANULARITY 3)"
        )
        self.validate_identity(
            "SELECT generate_series FROM generate_series(0, 10) AS g(x)",
        )
        self.validate_identity(
            "SELECT t.c FROM (SELECT arrayJoin([1,2,3,4,5]) AS c) AS t WHERE (t.c + 0) NOT IN (1,2)",
            "SELECT t.c FROM (SELECT arrayJoin([1, 2, 3, 4, 5]) AS c) AS t WHERE NOT ((t.c + 0) IN (1, 2))",
        )
        self.validate_identity(
            "SELECT * FROM t1, t2",
            "SELECT * FROM t1 CROSS JOIN t2",
        )
        self.validate_identity(
            "SELECT and(1, 2)",
            "SELECT (1 AND 2)",
        )
        self.validate_identity(
            "SELECT or(1, 2)",
            "SELECT (1 OR 2)",
        )
        self.validate_identity(
            "SELECT generate_series FROM generate_series(0, 10) AS g",
            "SELECT generate_series FROM generate_series(0, 10) AS g(generate_series)",
        )
        self.validate_identity(
            "INSERT INTO tab VALUES ({'key1': 1, 'key2': 10}), ({'key1': 2, 'key2': 20}), ({'key1': 3, 'key2': 30})",
            "INSERT INTO tab VALUES ((map('key1', 1, 'key2', 10))), ((map('key1', 2, 'key2', 20))), ((map('key1', 3, 'key2', 30)))",
        )
        self.validate_identity(
            "SELECT (toUInt8('1') + toUInt8('2')) IS NOT NULL",
            "SELECT NOT ((toUInt8('1') + toUInt8('2')) IS NULL)",
        )
        self.validate_identity(
            "SELECT $1$foo$1$",
            "SELECT 'foo'",
        )
        self.validate_identity(
            "SELECT * FROM table LIMIT 1, 2 BY a, b",
            "SELECT * FROM table LIMIT 2 OFFSET 1 BY a, b",
        )
        self.validate_identity(
            "SELECT SUM(1) AS impressions FROM (SELECT ['Istanbul', 'Berlin', 'Bobruisk'] AS cities) WHERE arrayJoin(cities) IN ['Istanbul', 'Berlin']",
            "SELECT SUM(1) AS impressions FROM (SELECT ['Istanbul', 'Berlin', 'Bobruisk'] AS cities) WHERE arrayJoin(cities) IN ('Istanbul', 'Berlin')",
        )

        self.validate_identity("SELECT SUBSTRING_INDEX(str, delim, count)")
        self.validate_identity("SELECT SUBSTRING_INDEX('a.b.c.d', '.', 2)")
        self.validate_identity("SELECT SUBSTRING_INDEX('a.b.c.d', '.', -2)")

        self.validate_all(
            "SELECT SUBSTRING_INDEX('a.b.c.d', '.', 2)",
            write={
                "databricks": "SELECT SUBSTRING_INDEX('a.b.c.d', '.', 2)",
                "spark": "SELECT SUBSTRING_INDEX('a.b.c.d', '.', 2)",
                "mysql": "SELECT SUBSTRING_INDEX('a.b.c.d', '.', 2)",
            },
        )

        self.validate_all(
            "SELECT substringIndex('a.b.c.d', '.', 2)",
            write={
                "databricks": "SELECT SUBSTRING_INDEX('a.b.c.d', '.', 2)",
                "spark": "SELECT SUBSTRING_INDEX('a.b.c.d', '.', 2)",
                "mysql": "SELECT SUBSTRING_INDEX('a.b.c.d', '.', 2)",
                "clickhouse": "SELECT substringIndex('a.b.c.d', '.', 2)",
            },
        )

        self.validate_all(
            "SELECT CAST(STR_TO_DATE(SUBSTRING(a.eta, 1, 10), '%Y-%m-%d') AS Nullable(DATE))",
            read={
                "clickhouse": "SELECT CAST(STR_TO_DATE(SUBSTRING(a.eta, 1, 10), '%Y-%m-%d') AS Nullable(DATE))",
                "oracle": "SELECT to_date(substr(a.eta, 1,10), 'YYYY-MM-DD')",
            },
        )

        self.validate_all(
            "CHAR(67) || CHAR(65) || CHAR(84)",
            read={
                "clickhouse": "CHAR(67) || CHAR(65) || CHAR(84)",
                "oracle": "CHR(67) || CHR(65) || CHR(84)",
            },
        )
        self.validate_all(
            "SELECT lag(salary, 1, 0) OVER (ORDER BY hire_date) AS prev_sal FROM employees",
            read={
                "oracle": "SELECT LAG(salary, 1, 0) OVER (ORDER BY hire_date) AS prev_sal FROM employees",
            },
            write={
                "duckdb": "SELECT LAG(salary, 1, 0) OVER (ORDER BY hire_date) AS prev_sal FROM employees",
            },
        )
        self.validate_all(
            "SELECT lead(salary, 1, 0) OVER (ORDER BY hire_date) AS prev_sal FROM employees",
            read={
                "oracle": "SELECT LEAD(salary, 1, 0) OVER (ORDER BY hire_date) AS prev_sal FROM employees",
            },
            write={
                "duckdb": "SELECT LEAD(salary, 1, 0) OVER (ORDER BY hire_date) AS prev_sal FROM employees",
            },
        )

        # lagInFrame / leadInFrame are relative to the window frame, not the partition, so
        # they're not equivalent to LAG / LEAD and are preserved as-is
        self.validate_identity(
            "SELECT lagInFrame(salary, 1, 0) OVER (ORDER BY hire_date) AS prev_sal FROM employees"
        )
        self.validate_identity(
            "SELECT leadInFrame(salary, 1, 0) OVER (ORDER BY hire_date) AS prev_sal FROM employees"
        )
        self.validate_all(
            "SELECT CAST(STR_TO_DATE('05 12 2000', '%d %m %Y') AS Nullable(DATE))",
            read={
                "clickhouse": "SELECT CAST(STR_TO_DATE('05 12 2000', '%d %m %Y') AS Nullable(DATE))",
                "postgres": "SELECT TO_DATE('05 12 2000', 'DD MM YYYY')",
            },
            write={
                "clickhouse": "SELECT CAST(STR_TO_DATE('05 12 2000', '%d %m %Y') AS Nullable(DATE))",
                "postgres": "SELECT CAST(CAST(TO_DATE('05 12 2000', 'DD MM YYYY') AS TIMESTAMP) AS DATE)",
            },
        )
        self.validate_all(
            "SELECT * FROM x PREWHERE y = 1 WHERE z = 2",
            write={
                "": "SELECT * FROM x WHERE z = 2",
                "clickhouse": "SELECT * FROM x PREWHERE y = 1 WHERE z = 2",
            },
        )
        self.validate_all(
            "SELECT * FROM x AS prewhere",
            read={
                "clickhouse": "SELECT * FROM x AS prewhere",
                "duckdb": "SELECT * FROM x prewhere",
            },
        )
        self.validate_all(
            "SELECT a, b FROM (SELECT * FROM x) AS t(a, b)",
            read={
                "clickhouse": "SELECT a, b FROM (SELECT * FROM x) AS t(a, b)",
                "duckdb": "SELECT a, b FROM (SELECT * FROM x) AS t(a, b)",
            },
        )
        self.validate_all(
            "SELECT arrayJoin([1,2,3])",
            write={
                "clickhouse": "SELECT arrayJoin([1, 2, 3])",
                "postgres": "SELECT UNNEST(ARRAY[1, 2, 3])",
            },
        )
        self.validate_identity("SELECT 2 = ANY(SELECT 2)")
        self.validate_identity("SELECT 2 <> ANY(SELECT 1)")
        self.validate_identity("SELECT 2 = ANY(SELECT 1 UNION ALL SELECT 2)")
        self.validate_all(
            "has([1], x)",
            read={
                "postgres": "x = any(array[1])",
            },
        )
        self.validate_all(
            "NOT has([1], x)",
            read={
                "postgres": "any(array[1]) <> x",
            },
        )
        self.validate_all(
            "has([1], x)",
            read={
                "clickhouse": "has([1], x)",
                "presto": "CONTAINS(ARRAY[1], x)",
                "spark": "ARRAY_CONTAINS(ARRAY(1), x)",
            },
            write={
                "presto": "CONTAINS(ARRAY[1], x)",
                "spark": "ARRAY_CONTAINS(ARRAY(1), x)",
            },
        )
        self.validate_all(
            "SELECT CAST('2020-01-01' AS Nullable(DateTime)) + INTERVAL '500' MICROSECOND",
            read={
                "duckdb": "SELECT TIMESTAMP '2020-01-01' + INTERVAL '500 us'",
                "postgres": "SELECT TIMESTAMP '2020-01-01' + INTERVAL '500 us'",
            },
            write={
                "clickhouse": "SELECT CAST('2020-01-01' AS Nullable(DateTime)) + INTERVAL '500' MICROSECOND",
                "duckdb": "SELECT CAST('2020-01-01' AS TIMESTAMP) + INTERVAL '500' MICROSECOND",
                "postgres": "SELECT CAST('2020-01-01' AS TIMESTAMP) + INTERVAL '500 MICROSECOND'",
            },
        )
        self.validate_all(
            "SELECT CURRENT_DATE()",
            read={
                "clickhouse": "SELECT CURRENT_DATE()",
                "postgres": "SELECT CURRENT_DATE",
            },
        )
        self.validate_all(
            "SELECT CURRENT_TIMESTAMP()",
            read={
                "clickhouse": "SELECT CURRENT_TIMESTAMP()",
                "postgres": "SELECT CURRENT_TIMESTAMP",
            },
        )
        self.validate_all(
            "SELECT match('ThOmAs', CONCAT('(?i)', 'thomas'))",
            read={
                "postgres": "SELECT 'ThOmAs' ~* 'thomas'",
            },
        )
        self.validate_all(
            "SELECT match('ThOmAs', CONCAT('(?i)', x)) FROM t",
            read={
                "postgres": "SELECT 'ThOmAs' ~* x FROM t",
            },
        )
        self.validate_all(
            "SELECT countMatches(s, 'a')",
            read={
                "clickhouse": "SELECT countMatches(s, 'a')",
                "snowflake": "SELECT REGEXP_COUNT(s, 'a')",
            },
            write={
                "snowflake": "SELECT REGEXP_COUNT(s, 'a')",
            },
        )
        self.validate_all(
            "SELECT countMatches(substringUTF8(s, 3), CONCAT('(?is)', 'a.b'))",
            read={
                "snowflake": "SELECT REGEXP_COUNT(s, 'a.b', 3, 'cis')",
            },
        )
        self.validate_all(
            "SELECT countMatches(substringUTF8(s, 1), 'a')",
            read={
                "snowflake": "SELECT REGEXP_COUNT(s, 'a', 1, 'ic')",
            },
        )
        self.validate_all(
            "SELECT '\\0'",
            read={
                "mysql": "SELECT '\0'",
            },
            write={
                "clickhouse": "SELECT '\\0'",
                "mysql": "SELECT '\\0'",
            },
        )
        self.validate_identity(r'SELECT "a\\"')
        self.validate_identity(r'SELECT "a\\""b"')
        self.validate_identity(r"SELECT `a\\b`", r'SELECT "a\\b"')
        self.validate_all(
            r'SELECT "a\\b"',
            read={
                "postgres": r'SELECT "a\b"',
            },
            write={
                "postgres": r'SELECT "a\b"',
            },
        )
        self.validate_all(
            "DATE_ADD(DAY, 1, x)",
            read={
                "clickhouse": "dateAdd(DAY, 1, x)",
                "presto": "DATE_ADD('DAY', 1, x)",
            },
            write={
                "clickhouse": "DATE_ADD(DAY, 1, x)",
                "presto": "DATE_ADD('DAY', 1, x)",
                "": "DATE_ADD(x, 1, 'DAY')",
            },
        )
        self.validate_all(
            "DATE_DIFF(DAY, a, b)",
            read={
                "clickhouse": "dateDiff(DAY, a, b)",
                "presto": "DATE_DIFF('DAY', a, b)",
            },
            write={
                "clickhouse": "DATE_DIFF(DAY, a, b)",
                "presto": "DATE_DIFF('DAY', DATE_TRUNC('DAY', a), DATE_TRUNC('DAY', b))",
                "": "DATEDIFF(b, a, DAY)",
            },
        )
        self.validate_all(
            "SELECT xor(1, 0)",
            read={
                "clickhouse": "SELECT xor(1, 0)",
                "mysql": "SELECT 1 XOR 0",
            },
            write={
                "mysql": "SELECT 1 XOR 0",
            },
        )
        self.validate_all(
            "SELECT xor(0, 1, xor(1, 0, 0))",
            write={
                "clickhouse": "SELECT xor(xor(0, 1), (xor(xor(1, 0), 0)))",
                "mysql": "SELECT 0 XOR 1 XOR (1 XOR 0 XOR 0)",
            },
        )
        self.validate_all(
            "SELECT xor(xor(1, 0), 1)",
            read={
                "mysql": "SELECT 1 XOR 0 XOR 1",
            },
            write={
                "clickhouse": "SELECT xor((xor(1, 0)), 1)",
                "mysql": "SELECT (1 XOR 0) XOR 1",
            },
        )
        self.validate_identity(
            "SELECT xor(0, 1, 1, 0)",
            "SELECT xor(xor(xor(0, 1), 1), 0)",
        )
        self.validate_all(
            "CONCAT(a, b)",
            read={
                "clickhouse": "CONCAT(a, b)",
                "mysql": "CONCAT(a, b)",
            },
            write={
                "mysql": "CONCAT(a, b)",
                "postgres": "a || b",
            },
        )
        self.validate_all(
            r"'Enum8(\'Sunday\' = 0)'", write={"clickhouse": "'Enum8(''Sunday'' = 0)'"}
        )
        self.validate_all(
            "SELECT uniq(x) FROM (SELECT any(y) AS x FROM (SELECT 1 AS y))",
            read={
                "bigquery": "SELECT APPROX_COUNT_DISTINCT(x) FROM (SELECT ANY_VALUE(y) x FROM (SELECT 1 y))",
            },
            write={
                "bigquery": "SELECT APPROX_COUNT_DISTINCT(x) FROM (SELECT ANY_VALUE(y) AS x FROM (SELECT 1 AS y))",
            },
        )
        self.validate_all(
            "SELECT fname, lname, age FROM person ORDER BY age DESC NULLS FIRST, fname ASC NULLS LAST, lname",
            write={
                "clickhouse": "SELECT fname, lname, age FROM person ORDER BY age DESC NULLS FIRST, fname ASC, lname",
                "spark": "SELECT fname, lname, age FROM person ORDER BY age DESC NULLS FIRST, fname ASC NULLS LAST, lname NULLS LAST",
            },
        )
        self.validate_all(
            "CAST(1 AS NULLABLE(Int64))",
            write={
                "clickhouse": "CAST(1 AS Nullable(Int64))",
            },
        )
        self.validate_all(
            "CAST(1 AS Nullable(DateTime64(6, 'UTC')))",
            write={"clickhouse": "CAST(1 AS Nullable(DateTime64(6, 'UTC')))"},
        )
        self.validate_all(
            "SELECT x #! comment",
            write={"": "SELECT x /* comment */"},
        )
        self.validate_all(
            "SELECT quantileIf(0.5)(a, true)",
            write={
                "clickhouse": "SELECT quantileIf(0.5)(a, TRUE)",
            },
        )
        self.validate_identity(
            "SELECT POSITION(needle IN haystack)", "SELECT POSITION(haystack, needle)"
        )
        self.validate_identity(
            "SELECT * FROM x LIMIT 10 SETTINGS max_results = 100, result = 'break'"
        )
        self.validate_identity("SELECT * FROM x LIMIT 10 SETTINGS max_results = 100, result_")
        self.validate_identity("SELECT * FROM x FORMAT PrettyCompact")
        self.validate_identity(
            "SELECT * FROM x LIMIT 10 SETTINGS max_results = 100, result_ FORMAT PrettyCompact"
        )
        self.validate_all(
            "SELECT * FROM foo JOIN bar USING id, name",
            write={"clickhouse": "SELECT * FROM foo JOIN bar USING (id, name)"},
        )
        self.validate_all(
            "SELECT * FROM foo ANY LEFT JOIN bla ON foo.c1 = bla.c2",
            write={"clickhouse": "SELECT * FROM foo LEFT ANY JOIN bla ON foo.c1 = bla.c2"},
        )
        self.validate_all(
            "SELECT * FROM foo GLOBAL ANY LEFT JOIN bla ON foo.c1 = bla.c2",
            write={"clickhouse": "SELECT * FROM foo GLOBAL LEFT ANY JOIN bla ON foo.c1 = bla.c2"},
        )
        self.validate_all(
            """
            SELECT
                loyalty,
                count()
            FROM hits SEMI LEFT JOIN users USING (UserID)
            GROUP BY loyalty
            ORDER BY loyalty ASC
            """,
            write={
                "clickhouse": "SELECT loyalty, count() FROM hits LEFT SEMI JOIN users USING (UserID)"
                " GROUP BY loyalty ORDER BY loyalty ASC"
            },
        )

        self.validate_all(
            "SELECT isNaN(x), arrayReverse(a)",
            write={
                "clickhouse": "SELECT isNaN(x), arrayReverse(a)",
                "bigquery": "SELECT IS_NAN(x), ARRAY_REVERSE(a)",
            },
        )
        self.validate_all(
            "SELECT IS_NAN(x), ISNAN(x)",
            write={"clickhouse": "SELECT isNaN(x), isNaN(x)"},
        )

        self.validate_identity("SELECT isInfinite(x)")
        self.validate_all(
            "SELECT isInfinite(x)",
            read={"bigquery": "SELECT IS_INF(x)", "duckdb": "SELECT ISINF(x)"},
            write={"bigquery": "SELECT IS_INF(x)", "duckdb": "SELECT ISINF(x)"},
        )

        self.validate_all(
            "SELECT POSITION(s, 'a') > 0",
            read={
                "snowflake": "SELECT CONTAINS(s, 'a')",
                "duckdb": "SELECT CONTAINS(s, 'a')",
            },
        )
        self.validate_all(
            "SELECT POSITION(LOWER(s), LOWER('a')) > 0",
            read={"bigquery": "SELECT CONTAINS_SUBSTR(s, 'a')"},
        )
        self.validate_all(
            "SELECT (POSITION(s, 'a') > 0) = (POSITION(t, 'b') > 0) FROM x WHERE NOT POSITION(s, 'a') > 0 AND y",
            read={
                "snowflake": "SELECT CONTAINS(s, 'a') = CONTAINS(t, 'b') FROM x WHERE NOT CONTAINS(s, 'a') AND y"
            },
        )
        self.validate_all(
            "SELECT (POSITION(s, 'a') > 0) IN (0)",
            read={"snowflake": "SELECT CONTAINS(s, 'a') IN (0)"},
        )
        self.assertEqual(
            exp.Neg(
                this=exp.Contains(this=exp.column("s"), expression=exp.Literal.string("a"))
            ).sql("clickhouse"),
            "-(POSITION(s, 'a') > 0)",
        )

        self.validate_identity("SELECT startsWith('a', 'b')")
        self.validate_all(
            "SELECT STARTS_WITH('a', 'b'), STARTSWITH('a', 'b')",
            write={"clickhouse": "SELECT startsWith('a', 'b'), startsWith('a', 'b')"},
        )
        self.validate_identity("SYSTEM STOP MERGES foo.bar", check_command_warning=True)

        self.validate_identity(
            "INSERT INTO FUNCTION s3('url', 'CSV', 'name String, value UInt32', 'gzip') SELECT name, value FROM existing_table"
        )
        self.validate_identity(
            "INSERT INTO FUNCTION remote('localhost', default.simple_table) VALUES (100, 'inserted via remote()')",
            "INSERT INTO FUNCTION remote('localhost', default.simple_table) VALUES ((100), ('inserted via remote()'))",
        )
        self.validate_identity(
            """INSERT INTO TABLE FUNCTION hdfs('hdfs://hdfs1:9000/test', 'TSV', 'name String, column2 UInt32, column3 UInt32') VALUES ('test', 1, 2)""",
            """INSERT INTO FUNCTION hdfs('hdfs://hdfs1:9000/test', 'TSV', 'name String, column2 UInt32, column3 UInt32') VALUES (('test'), (1), (2))""",
        )

        self.validate_identity(
            "INSERT INTO t (n.a, n.b) VALUES (1, [1, 2])",
            "INSERT INTO t (n.a, n.b) VALUES ((1), ([1, 2]))",
        )

        self.validate_identity("SELECT 1 FORMAT TabSeparated")
        self.validate_identity("SELECT * FROM t FORMAT TabSeparated")
        self.validate_identity("SELECT FORMAT")
        self.validate_identity("1 AS FORMAT").assert_is(exp.Alias)

        self.validate_identity("SELECT formatDateTime(NOW(), '%Y-%m-%d', '%T')")
        self.validate_all(
            "SELECT formatDateTime(NOW(), '%Y-%m-%d')",
            read={
                "clickhouse": "SELECT formatDateTime(NOW(), '%Y-%m-%d')",
                "mysql": "SELECT DATE_FORMAT(NOW(), '%Y-%m-%d')",
            },
            write={
                "clickhouse": "SELECT formatDateTime(NOW(), '%Y-%m-%d')",
                "mysql": "SELECT DATE_FORMAT(NOW(), '%Y-%m-%d')",
            },
        )
        self.validate_all(
            "SELECT formatDateTime(x, '%H:%i %M %W')",
            read={
                "duckdb": "SELECT STRFTIME(x, '%H:%M %B %A')",
                "mysql": "SELECT DATE_FORMAT(x, '%H:%i %M %W')",
            },
            write={
                "duckdb": "SELECT STRFTIME(x, '%H:%M %B %A')",
                "mysql": "SELECT DATE_FORMAT(x, '%H:%i %M %W')",
            },
        )

        self.validate_identity("SELECT SHA1(x), SHA256(x), SHA512(x)")
        self.validate_all(
            "SELECT SHA1(x), SHA256(x), SHA512(x)",
            read={
                "presto": "SELECT SHA1(x), SHA256(x), SHA512(x)",
                "trino": "SELECT SHA1(x), SHA256(x), SHA512(x)",
                "tsql": "SELECT HASHBYTES('SHA1', x), HASHBYTES('SHA2_256', x), HASHBYTES('SHA2_512', x)",
            },
        )
        self.validate_all(
            "SELECT LOWER(HEX(SHA256(x))), LOWER(HEX(SHA1(x)))",
            read={"duckdb": "SELECT SHA256(x), SHA1(x)"},
        )
        self.validate_all(
            "SELECT SHA256(x)",
            write={"duckdb": "SELECT UNHEX(SHA256(x))"},
        )

        self.validate_identity("ALTER TABLE visits DROP PARTITION 201901")
        self.validate_identity("ALTER TABLE visits DROP PARTITION ALL")
        self.validate_identity(
            "ALTER TABLE visits DROP PARTITION tuple(toYYYYMM(toDate('2019-01-25')))"
        )
        self.validate_identity("ALTER TABLE visits DROP PARTITION ID '201901'")

        self.validate_identity("ALTER TABLE visits REPLACE PARTITION 201901 FROM visits_tmp")
        self.validate_identity("ALTER TABLE visits REPLACE PARTITION ALL FROM visits_tmp")
        self.validate_identity(
            "ALTER TABLE visits REPLACE PARTITION tuple(toYYYYMM(toDate('2019-01-25'))) FROM visits_tmp"
        )
        self.validate_identity("ALTER TABLE visits REPLACE PARTITION ID '201901' FROM visits_tmp")
        self.validate_identity("ALTER TABLE visits ON CLUSTER test_cluster DROP COLUMN col1")
        self.validate_identity("ALTER TABLE visits ON CLUSTER '{cluster}' DROP COLUMN col1")
        self.validate_identity("DELETE FROM tbl ON CLUSTER test_cluster WHERE date = '2019-01-01'")
        self.validate_identity("DELETE FROM tbl ON CLUSTER '{cluster}' WHERE date = '2019-01-01'")

        # ClickHouse changes a column's type with ALTER COLUMN ... TYPE, not the
        # ANSI ALTER COLUMN ... SET DATA TYPE. MODIFY COLUMN is accepted on read and
        # canonicalized to ALTER COLUMN ... TYPE on write.
        self.validate_all(
            "ALTER TABLE t ALTER COLUMN c TYPE Nullable(Int64)",
            read={
                "clickhouse": "ALTER TABLE t ALTER COLUMN c TYPE Nullable(Int64)",
                "postgres": "ALTER TABLE t ALTER COLUMN c TYPE BIGINT",
            },
        )
        modify = self.validate_identity(
            "ALTER TABLE t MODIFY COLUMN c Int64",
            "ALTER TABLE t ALTER COLUMN c TYPE Int64",
        ).assert_is(exp.Alter)
        self.assertIsInstance(modify.args["actions"][0], exp.AlterColumn)
        self.validate_identity(
            "ALTER TABLE t MODIFY COLUMN IF EXISTS c Int64",
            "ALTER TABLE t ALTER COLUMN IF EXISTS c TYPE Int64",
        )
        self.validate_identity("ALTER TABLE t ALTER COLUMN IF EXISTS c TYPE Int64")
        self.validate_identity(
            "ALTER TABLE t MODIFY COLUMN c REMOVE DEFAULT",
            check_command_warning=True,
        )

        # Non-column MODIFY forms must not be routed to the ALTER COLUMN parser
        modify_order = parse_one("ALTER TABLE t MODIFY ORDER BY (a, b)", read="clickhouse")
        self.assertIsInstance(modify_order.args["actions"][0], exp.AlterModifySqlSecurity)
        self.validate_identity(
            "ALTER TABLE t MODIFY TTL d + INTERVAL 1 DAY",
            "ALTER TABLE t MODIFY TTL d + INTERVAL '1' DAY",
        )
        self.validate_identity("ALTER TABLE t MODIFY COMMENT 'hi'")

        self.assertIsInstance(
            parse_one("Tuple(select Int64)", into=exp.DataType, read="clickhouse"), exp.DataType
        )

        self.validate_all(
            "INSERT INTO t (col1, col2) VALUES ('abcd', 1234)",
            write={
                "clickhouse": "INSERT INTO t (col1, col2) VALUES (('abcd'), (1234))",
                "postgres": "INSERT INTO t (col1, col2) VALUES (('abcd'), (1234))",
            },
        )
        self.validate_identity("SELECT TRIM(TRAILING ')' FROM '(   Hello, world!   )')")
        self.validate_identity("SELECT TRIM(LEADING '(' FROM '(   Hello, world!   )')")
        self.validate_all(
            "SELECT trimLeft(s, 'xy'), trimRight(s, 'xy'), trimBoth(s, 'xy')",
            write={
                "clickhouse": "SELECT TRIM(LEADING 'xy' FROM s), TRIM(TRAILING 'xy' FROM s), TRIM(BOTH 'xy' FROM s)",
                "duckdb": "SELECT LTRIM(s, 'xy'), RTRIM(s, 'xy'), TRIM(s, 'xy')",
                "postgres": "SELECT TRIM(LEADING 'xy' FROM s), TRIM(TRAILING 'xy' FROM s), TRIM('xy' FROM s)",
            },
        )
        self.validate_all(
            "SELECT LTRIM(s), RTRIM(s), TRIM(s)",
            read={"clickhouse": "SELECT trimLeft(s), trimRight(s), trimBoth(s)"},
            write={"duckdb": "SELECT LTRIM(s), RTRIM(s), TRIM(s)"},
        )
        self.validate_identity("current_timestamp").assert_is(exp.Column)

        self.validate_identity("SELECT * APPLY(sum) FROM columns_transformers")
        self.validate_identity("SELECT COLUMNS('[jk]') APPLY(toString) FROM columns_transformers")
        self.validate_identity(
            "SELECT COLUMNS('[jk]') APPLY(toString) APPLY(length) APPLY(max) FROM columns_transformers"
        )
        self.validate_identity("SELECT * APPLY(sum), COLUMNS('col') APPLY(sum) APPLY(avg) FROM t")
        self.validate_identity(
            "SELECT * FROM ABC WHERE hasAny(COLUMNS('.*field') APPLY(toUInt64) APPLY(to), (SELECT groupUniqArray(toUInt64(field))))"
        )
        self.validate_identity("SELECT col apply", "SELECT col AS apply")
        self.validate_identity(
            "SELECT name FROM data WHERE (SELECT DISTINCT name FROM data) IS NOT NULL",
            "SELECT name FROM data WHERE NOT ((SELECT DISTINCT name FROM data) IS NULL)",
        )

        self.validate_identity("SELECT 1_2_3_4_5", "SELECT 12345")
        self.validate_identity("SELECT 1_b", "SELECT 1_b")
        self.validate_identity(
            "SELECT COUNT(1) FROM table SETTINGS additional_table_filters = {'a': 'b', 'c': 'd'}"
        )
        self.validate_identity("SELECT arrayConcat([1, 2], [3, 4])")

        self.validate_identity("SELECT parseDateTime('2021-01-04+23:00:00', '%Y-%m-%d+%H:%i:%s')")
        self.validate_identity(
            "SELECT parseDateTime('2021-01-04+23:00:00', '%Y-%m-%d+%H:%i:%s', 'Asia/Istanbul')"
        )

        self.validate_identity("farmFingerprint64(x1, x2, x3)")

        self.validate_identity("cityHash64()")
        self.validate_identity("cityHash64(x)")
        self.validate_identity("cityHash64(x, y, z)")

        self.validate_identity("cosineDistance(x, y)")
        self.validate_identity("L2Distance(x, y)")
        self.validate_identity("tuple(1 = 1, 'foo' = 'foo')")

        self.validate_identity("SELECT LIKE(a, b)", "SELECT a LIKE b")
        self.validate_identity("SELECT notLike(a, b)", "SELECT NOT a LIKE b")
        self.validate_identity("SELECT ilike(a, b)", "SELECT a ILIKE b")

        self.validate_identity("currentDatabase()", "CURRENT_DATABASE()")
        self.validate_identity("currentSchemas(TRUE)", "CURRENT_SCHEMAS(TRUE)")

        self.validate_identity("VERSION()")

        self.validate_identity(
            "SELECT quantilesExactExclusive(0.25, 0.5, 0.75)(x) AS y FROM (SELECT number AS x FROM num)"
        )

        self.validate_identity("SELECT or(0, 1, -2)", "SELECT (0 OR 1 OR -2)")
        self.validate_identity("SELECT and(1, 2, 3)", "SELECT (1 AND 2 AND 3)")
        self.validate_identity("SELECT or(and(3, 0), 5)", "SELECT ((3 AND 0) OR 5)")

        self.validate_identity("arrayCompact([1, 1, nan, nan, 2, 3, 3, 3])").assert_is(
            exp.ArrayCompact
        )
        self.validate_identity("arrayConcat([1, 2], [3, 4])").assert_is(exp.ArrayConcat)
        self.validate_identity("arrayDistinct([1, 2, 2, 3, 1])").assert_is(exp.ArrayDistinct)
        self.validate_identity("arrayExcept([1, 2, 3, 2, 4], [3, 5])").assert_is(exp.ArrayExcept)
        self.validate_identity("SELECT UTCTimestamp()", "SELECT CURRENT_TIMESTAMP('UTC')")

        for global_ in ["", "GLOBAL "]:
            for side in ["", "LEFT ", "RIGHT ", "FULL "]:
                for strictness in ["ANY ", "ALL "]:
                    sql = f"SELECT * FROM foo1 {global_}{side}{strictness}JOIN foo2 ON foo1.id = foo2.id"
                    with self.subTest(sql=sql):
                        self.validate_identity(sql)

        self.validate_identity("SELECT []")

    def test_time_format_escaped_percent(self):
        self.validate_all(
            "SELECT formatDateTime(x, '%%M %%B %%A %%i %%W %H:%i %M %W')",
            read={
                "duckdb": "SELECT STRFTIME(x, '%%M %%B %%A %%i %%W %H:%M %B %A')",
            },
            write={
                "clickhouse": "SELECT formatDateTime(x, '%%M %%B %%A %%i %%W %H:%i %M %W')",
                "duckdb": "SELECT STRFTIME(x, '%%M %%B %%A %%i %%W %H:%M %B %A')",
            },
        )
        self.validate_all(
            "SELECT parseDateTime('2024-03-04 %M %B %A', '%Y-%m-%d %%M %%B %%A')",
            write={
                "clickhouse": "SELECT parseDateTime('2024-03-04 %M %B %A', '%Y-%m-%d %%M %%B %%A')",
                "duckdb": "SELECT STRPTIME('2024-03-04 %M %B %A', '%Y-%m-%d %%M %%B %%A')",
            },
        )

    def test_json_extract(self):
        for name in ("JSONExtractRaw", "JSONExtractString"):
            for path in ("'1'", "'01'", "'0'", "'-1'", "1", "-1"):
                with self.subTest(name=name, path=path):
                    self.validate_identity(f"SELECT {name}(v, {path}) FROM data")

        for sql in (
            "SELECT v:a::STRING FROM data",
            "SELECT (v:a)::STRING FROM data",
            "SELECT GET_PATH(v, 'a')::STRING FROM data",
        ):
            with self.subTest(sql=sql):
                self.validate_all(
                    "SELECT JSONExtract(JSONExtractRaw(v, 'a'), 'Nullable(String)') FROM data",
                    read={"snowflake": sql},
                )

        self.validate_all(
            "SELECT CAST(JSONExtractRaw(v, 'a') AS Nullable(String)) FROM data",
            read={"postgres": "SELECT CAST(v -> 'a' AS TEXT) FROM data"},
        )
        self.validate_all(
            "SELECT JSONExtractRaw(v, 'a') FROM data",
            read={"snowflake": "SELECT v:a FROM data"},
        )

    def test_json_extract_qualified_roundtrip(self):
        for dialect, dtype, projections in (
            (
                "snowflake",
                "VARIANT",
                ("v:a::STRING", "(v:a)::STRING", "GET_PATH(v, 'a')::STRING", "v:a"),
            ),
            ("postgres", "JSON", ("v -> 'a'", "v ->> 'a'", "CAST(v -> 'a' AS TEXT)")),
            (
                "clickhouse",
                "String",
                tuple(
                    f"{name}(v, {path})"
                    for name in ("JSONExtractRaw", "JSONExtractString")
                    for path in ("'1'", "'01'", "'0'", "'-1'", "1", "-1", "'a', 1, 'b'")
                ),
            ),
        ):
            schema = {"data": {"v": dtype}}
            for projection in projections:
                with self.subTest(dialect=dialect, projection=projection):
                    expression = qualify(
                        parse_one(f"SELECT {projection} AS result FROM data", read=dialect),
                        dialect=dialect,
                        schema=schema,
                    )
                    expected = expression.sql("clickhouse")
                    annotate_types(expression, dialect=dialect, schema=schema)
                    self.assertEqual(expression.sql("clickhouse"), expected)
                    self.assertEqual(
                        parse_one(expression.sql(dialect), read=dialect).sql("clickhouse"),
                        expected,
                    )

                    target_schema = {"data": {"v": "String"}, "DATA": {"V": "String"}}
                    for _ in range(2):
                        expression = qualify(
                            parse_one(expected, read="clickhouse"),
                            dialect="clickhouse",
                            schema=target_schema,
                        )
                        annotate_types(expression, dialect="clickhouse", schema=target_schema)
                        self.assertEqual(expression.sql("clickhouse"), expected)

    def test_natural_join(self):
        for kind in (
            "",
            "INNER ",
            "LEFT ",
            "RIGHT ",
            "FULL ",
            "LEFT OUTER ",
            "RIGHT OUTER ",
            "FULL OUTER ",
        ):
            sql = f"SELECT * FROM (SELECT 1 AS id) AS a NATURAL {kind}JOIN (SELECT 1 AS id) AS b"
            with self.subTest(sql=sql):
                expression = self.validate_identity(sql)
                self.assertEqual(expression.args["joins"][0].method, "NATURAL")
                self.assertNotIn("global_", expression.args["joins"][0].args)
                self.validate_all(sql, read={"postgres": sql}, write={"postgres": sql})

    def test_global_join(self):
        for kind in ("", "LEFT ", "INNER ", "LEFT ANY ", "FULL OUTER "):
            for condition in (
                "a.id = b.id",
                "a.id = b.id AND b.id > 0",
                "a.id = b.id AND b.id GLOBAL IN (SELECT 1)",
                "a.id = b.id AND b.id GLOBAL NOT IN (SELECT 2)",
            ):
                sql = (
                    f"SELECT * FROM t AS a JOIN s AS b ON {condition} "
                    f"GLOBAL {kind}JOIN u AS c ON a.id = c.id"
                )
                with self.subTest(sql=sql):
                    self.validate_identity(sql)

        self.validate_identity(
            "SELECT * FROM t AS a JOIN s AS b ON a.id = b.id "
            "GLOBAL ANY LEFT JOIN u AS c ON a.id = c.id",
            "SELECT * FROM t AS a JOIN s AS b ON a.id = b.id "
            "GLOBAL LEFT ANY JOIN u AS c ON a.id = c.id",
        )

    def test_safe_div(self):
        # ClickHouse never returns NULL on division by zero: `/` follows IEEE 754
        # (`a / 0` yields inf/nan) and DECIMAL division raises, so the divisor must
        # not be wrapped to emulate NULL-safe division when ClickHouse is the source.
        self.validate_all(
            "a / b",
            write={
                "clickhouse": "a / b",
                "mysql": "a / b",
                "postgres": "CAST(a AS DOUBLE PRECISION) / b",
            },
        )

    def test_clickhouse_values(self):
        ast = self.parse_one("SELECT * FROM VALUES (1, 2, 3)")
        self.assertEqual(len(list(ast.find_all(exp.Tuple))), 4)

        values = exp.select("*").from_(
            exp.values([exp.tuple_(1, 2, 3)], alias="subq", columns=["a", "b", "c"])
        )
        self.assertEqual(
            values.sql("clickhouse"),
            "SELECT * FROM (SELECT 1 AS a, 2 AS b, 3 AS c) AS subq",
        )

        self.validate_identity("SELECT * FROM VALUES ((1, 1), (2, 1), (3, 1), (4, 1))")
        self.validate_identity(
            "SELECT type, id FROM VALUES ('id Int, type Int', (1, 1), (2, 1), (3, 1), (4, 1))"
        )

        self.validate_identity(
            "INSERT INTO t (col1, col2) VALUES ('abcd', 1234)",
            "INSERT INTO t (col1, col2) VALUES (('abcd'), (1234))",
        )
        self.validate_identity(
            "INSERT INTO t (col1, col2) FORMAT Values('abcd', 1234)",
            "INSERT INTO t (col1, col2) VALUES (('abcd'), (1234))",
        )

        # Wrapping the values in tuples must be idempotent, otherwise re-parsing
        # generated SQL keeps adding a layer of parentheses on every roundtrip
        self.validate_identity("INSERT INTO t (col1, col2) VALUES (('abcd'), (1234))")
        self.validate_identity("SELECT * FROM VALUES ((1), (2), (3))")

        # A multi-row VALUES relation must be parenthesized, otherwise ClickHouse parses it as
        # the values() table function with a single argument list
        self.validate_identity(
            "SELECT * FROM (VALUES (1, 'x'), (2, 'y')) AS t(a, b)",
            "SELECT * FROM (VALUES ((1), ('x')), ((2), ('y'))) AS t(a, b)",
        )
        self.validate_identity("SELECT * FROM (VALUES ((1), ('x')), ((2), ('y'))) AS t(a, b)")
        self.validate_identity(
            "SELECT * FROM numbers(1) AS n CROSS JOIN (VALUES (1), (2)) "
            "SETTINGS joined_subquery_requires_alias = 0",
            "SELECT * FROM numbers(1) AS n CROSS JOIN (VALUES ((1)), ((2))) "
            "SETTINGS joined_subquery_requires_alias = 0",
        )
        self.validate_identity(
            "WITH t(a, b) AS (VALUES (1, 'x'), (2, 'y')) SELECT * FROM t",
            "WITH t(a, b) AS (SELECT * FROM (VALUES ((1), ('x')), ((2), ('y'))) AS _values) SELECT * FROM t",
        )
        self.validate_all(
            "WITH t(a, b) AS (SELECT * FROM (VALUES (1, 'x'), (2, 'y')) AS _values) SELECT * FROM t",
            read={
                "duckdb": "WITH t(a, b) AS (VALUES (1, 'x'), (2, 'y')) SELECT * FROM t",
                "postgres": "WITH t(a, b) AS (VALUES (1, 'x'), (2, 'y')) SELECT * FROM t",
                "trino": "WITH t(a, b) AS (VALUES (1, 'x'), (2, 'y')) SELECT * FROM t",
            },
        )

        self.validate_all(
            "SELECT col FROM (SELECT 1 AS col) AS _t",
            read={
                "duckdb": "SELECT col FROM (VALUES (1)) AS _t(col)",
            },
        )
        self.validate_all(
            "SELECT col1, col2 FROM (SELECT 1 AS col1, 2 AS col2 UNION ALL SELECT 3, 4) AS _t",
            read={
                "duckdb": "SELECT col1, col2 FROM (VALUES (1, 2), (3, 4)) AS _t(col1, col2)",
            },
        )

    def test_cte(self):
        self.validate_identity("WITH 'x' AS foo SELECT foo")
        self.validate_identity("WITH ['c'] AS field_names SELECT field_names")
        self.validate_identity("WITH SUM(bytes) AS foo SELECT foo FROM system.parts")
        self.validate_identity("WITH (SELECT foo) AS bar SELECT bar + 5")
        self.validate_identity("WITH test1 AS (SELECT i + 1, j + 1 FROM test1) SELECT * FROM test1")

        query = parse_one("""WITH (SELECT 1) AS y SELECT * FROM y""", read="clickhouse")
        self.assertIsInstance(query.args["with_"].expressions[0].this, exp.Subquery)
        self.assertEqual(query.args["with_"].expressions[0].alias, "y")

        query = "WITH 1 AS var SELECT var"
        for error_level in [ErrorLevel.IGNORE, ErrorLevel.RAISE, ErrorLevel.IMMEDIATE]:
            self.assertEqual(
                self.parse_one(query, error_level=error_level).sql(dialect=self.dialect),
                query,
            )

        self.validate_identity("arraySlice(x, 1)")

    def test_ternary(self):
        self.validate_all("x ? 1 : 2", write={"clickhouse": "CASE WHEN x THEN 1 ELSE 2 END"})
        self.validate_all(
            "IF(BAR(col), sign > 0 ? FOO() : 0, 1)",
            write={
                "clickhouse": "CASE WHEN BAR(col) THEN CASE WHEN sign > 0 THEN FOO() ELSE 0 END ELSE 1 END"
            },
        )
        self.validate_all(
            "x AND FOO() > 3 + 2 ? 1 : 2",
            write={"clickhouse": "CASE WHEN x AND FOO() > 3 + 2 THEN 1 ELSE 2 END"},
        )
        self.validate_all(
            "x ? (y ? 1 : 2) : 3",
            write={"clickhouse": "CASE WHEN x THEN (CASE WHEN y THEN 1 ELSE 2 END) ELSE 3 END"},
        )
        self.validate_all(
            "x AND (foo() ? FALSE : TRUE) ? (y ? 1 : 2) : 3",
            write={
                "clickhouse": "CASE WHEN x AND (CASE WHEN foo() THEN FALSE ELSE TRUE END) THEN (CASE WHEN y THEN 1 ELSE 2 END) ELSE 3 END"
            },
        )

        ternary = parse_one("x ? (y ? 1 : 2) : 3", read="clickhouse")

        self.assertIsInstance(ternary, exp.If)
        self.assertIsInstance(ternary.this, exp.Column)
        self.assertIsInstance(ternary.args["true"], exp.Paren)
        self.assertIsInstance(ternary.args["false"], exp.Literal)

        nested_ternary = ternary.args["true"].this

        self.assertIsInstance(nested_ternary.this, exp.Column)
        self.assertIsInstance(nested_ternary.args["true"], exp.Literal)
        self.assertIsInstance(nested_ternary.args["false"], exp.Literal)

        parse_one("a and b ? 1 : 2", read="clickhouse").assert_is(exp.If).this.assert_is(exp.And)

    def test_parameterization(self):
        self.validate_all(
            "SELECT {abc: UInt32}, {b: String}, {c: DateTime},{d: Map(String, Array(UInt8))}, {e: Tuple(UInt8, String)}",
            write={
                "clickhouse": "SELECT {abc: UInt32}, {b: String}, {c: DateTime}, {d: Map(String, Array(UInt8))}, {e: Tuple(UInt8, String)}",
                "": "SELECT :abc, :b, :c, :d, :e",
            },
        )
        self.validate_all(
            "SELECT * FROM {table: Identifier}",
            write={"clickhouse": "SELECT * FROM {table: Identifier}"},
        )

    def test_signed_and_unsigned_types(self):
        data_types = [
            "UInt8",
            "UInt16",
            "UInt32",
            "UInt64",
            "UInt128",
            "UInt256",
            "Int8",
            "Int16",
            "Int32",
            "Int64",
            "Int128",
            "Int256",
        ]
        for data_type in data_types:
            self.validate_all(
                f"pow(2, 32)::{data_type}",
                write={"clickhouse": f"CAST(pow(2, 32) AS {data_type})"},
            )

    def test_geom_types(self):
        data_types = ["Point", "Ring", "LineString", "MultiLineString", "Polygon", "MultiPolygon"]
        for data_type in data_types:
            with self.subTest(f"Casting to ClickHouse {data_type}"):
                self.validate_identity(f"SELECT CAST(val AS {data_type})")

    def test_nothing_type(self):
        data_types = ["Nothing", "Nullable(Nothing)"]
        for data_type in data_types:
            with self.subTest(f"Casting to ClickHouse {data_type}"):
                self.validate_identity(f"SELECT CAST(val AS {data_type})")

    def test_json_type(self):
        data_types = [
            "JSON",
            "JSON(col1 String, SKIP col2)",
            "JSON(col1 String, SKIP REGEXP 'col[0-9]+')",
            "JSON(col1 String, max_dynamic_paths = 2)",
            "JSON(col1.nested String, SKIP col2.nested)",
        ]
        for i, data_type in enumerate(data_types):
            with self.subTest(f"Casting to ClickHouse JSON[{i}]"):
                self.validate_identity(f"SELECT CAST(val AS {data_type})")

        data_types_non_idempotent = [
            ("JSON()", "JSON"),
        ]
        for i, (dt_in, dt_out) in enumerate(data_types_non_idempotent):
            with self.subTest(f"Casting to ClickHouse JSON[{i}]"):
                self.validate_identity(
                    f"SELECT CAST(val as {dt_in})", write_sql=f"SELECT CAST(val AS {dt_out})"
                )

        # Multiline JSON type and non-case-sensitive SKIP
        self.validate_identity(
            """SELECT CAST(val AS JSON(
                col1 String,
                skip col2,
                max_dynamic_paths=2
            ))""",
            "SELECT CAST(val AS JSON(col1 String, SKIP col2, max_dynamic_paths = 2))",
        )

        self.validate_identity(
            "SELECT CAST(val AS JSON(col1 String, col2 JSON(colA String, SKIP colB)))"
        )

    def test_aggregate_function_column_with_any_keyword(self):
        # Regression test for https://github.com/tobymao/sqlglot/issues/4723
        self.validate_all(
            """
            CREATE TABLE my_db.my_table
            (
                someId UUID,
                aggregatedColumn AggregateFunction(any, String),
                aggregatedColumnWithParams AggregateFunction(any(somecolumn), String),
            )
            ENGINE = AggregatingMergeTree()
            ORDER BY (someId)
                    """,
            write={
                "clickhouse": """CREATE TABLE my_db.my_table (
  someId UUID,
  aggregatedColumn AggregateFunction(any, String),
  aggregatedColumnWithParams AggregateFunction(any(somecolumn), String)
)
ENGINE=AggregatingMergeTree()
ORDER BY (
  someId
)""",
            },
            pretty=True,
        )

    def test_create_table_as_alias(self):
        ctas_alias = "CREATE TABLE my_db.my_table AS another_db.another_table"

        expected = exp.Create(
            this=exp.to_table("my_db.my_table"),
            kind="TABLE",
            expression=exp.to_table("another_db.another_table"),
        )
        self.assertEqual(self.parse_one(ctas_alias), expected)
        self.validate_identity(ctas_alias)

    def test_ddl(self):
        self.validate_identity(
            "CREATE TABLE t (`projection` Int8)",
            'CREATE TABLE t ("projection" Int8)',
        )

        db_table_expr = exp.Table(this=None, db=exp.to_identifier("foo"), catalog=None)
        create_with_cluster = exp.Create(
            this=db_table_expr,
            kind="DATABASE",
            properties=exp.Properties(expressions=[exp.OnCluster(this=exp.to_identifier("c"))]),
        )
        self.assertEqual(create_with_cluster.sql("clickhouse"), "CREATE DATABASE foo ON CLUSTER c")

        # Transpiled CREATE SCHEMA may have OnCluster property set
        create_with_cluster = exp.Create(
            this=db_table_expr,
            kind="SCHEMA",
            properties=exp.Properties(expressions=[exp.OnCluster(this=exp.to_identifier("c"))]),
        )
        self.assertEqual(create_with_cluster.sql("clickhouse"), "CREATE DATABASE foo ON CLUSTER c")

        ctas_with_comment = exp.Create(
            this=exp.table_("foo"),
            kind="TABLE",
            expression=exp.select("*").from_("db.other_table"),
            properties=exp.Properties(
                expressions=[
                    exp.EngineProperty(this=exp.var("Memory")),
                    exp.SchemaCommentProperty(this=exp.Literal.string("foo")),
                ],
            ),
        )
        self.assertEqual(
            ctas_with_comment.sql("clickhouse"),
            "CREATE TABLE foo ENGINE=Memory AS (SELECT * FROM db.other_table) COMMENT 'foo'",
        )

        self.validate_identity("CREATE FUNCTION linear_equation AS (x, k, b) -> k * x + b")
        self.validate_identity("CREATE MATERIALIZED VIEW a.b TO a.c (c Int32) AS SELECT * FROM a.d")
        self.validate_identity("""CREATE TABLE ip_data (ip4 IPv4, ip6 IPv6) ENGINE=TinyLog()""")
        self.validate_identity("""CREATE TABLE dates (dt1 Date32) ENGINE=TinyLog()""")
        self.validate_identity("CREATE TABLE named_tuples (a Tuple(select String, i Int64))")
        self.validate_identity("""CREATE TABLE t (a String) EMPTY AS SELECT * FROM dummy""")
        self.validate_identity(
            "CREATE TABLE t1 (a String EPHEMERAL, b String EPHEMERAL func(), c String MATERIALIZED func(), d String ALIAS func()) ENGINE=TinyLog()"
        )
        self.validate_identity(
            "CREATE TABLE t (a String, b String, c UInt64, PROJECTION p1 (SELECT a, sum(c) GROUP BY a, b), PROJECTION p2 (SELECT b, sum(c) GROUP BY b)) ENGINE=MergeTree()"
        )
        self.validate_identity(
            """CREATE TABLE xyz (ts DateTime, data String) ENGINE=MergeTree() ORDER BY ts SETTINGS index_granularity = 8192 COMMENT '{"key": "value"}'"""
        )
        self.validate_identity(
            "INSERT INTO FUNCTION s3('a', 'b', 'c', 'd', 'e') PARTITION BY CONCAT(s1, s2, s3, s4) SETTINGS set1 = 1, set2 = '2' SELECT * FROM some_table SETTINGS foo = 3"
        )
        self.validate_identity(
            'CREATE TABLE data5 ("x" UInt32, "y" UInt32) ENGINE=MergeTree ORDER BY (round(y / 1000000000), cityHash64(x)) SAMPLE BY cityHash64(x)'
        )
        self.validate_identity(
            "CREATE TABLE foo (x UInt32) TTL time_column + INTERVAL '1' MONTH DELETE WHERE column = 'value'"
        )
        self.validate_identity(
            "CREATE FUNCTION parity_str AS (n) -> IF(n % 2, 'odd', 'even')",
            "CREATE FUNCTION parity_str AS n -> CASE WHEN n % 2 THEN 'odd' ELSE 'even' END",
        )
        self.validate_identity(
            "CREATE TABLE a ENGINE=Memory AS SELECT 1 AS c COMMENT 'foo'",
            "CREATE TABLE a ENGINE=Memory AS (SELECT 1 AS c) COMMENT 'foo'",
        )
        self.validate_identity("CREATE TABLE a ENGINE=Memory AS (SELECT 1 AS c) COMMENT 'foo'")
        self.validate_identity(
            'CREATE TABLE t1 ("x" UInt32, "y" Dynamic, "z" Dynamic(max_types = 10)) ENGINE=MergeTree ORDER BY x'
        )
        self.validate_identity(
            "CREATE TABLE test_table (id Int32, name String) ENGINE=MergeTree PRIMARY KEY id",
            "CREATE TABLE test_table (id Int32, name String) ENGINE=MergeTree PRIMARY KEY (id)",
        )
        self.validate_identity(
            "CREATE TABLE test_table (id Int32, name String) ENGINE=MergeTree PRIMARY KEY tuple()",
            "CREATE TABLE test_table (id Int32, name String) ENGINE=MergeTree PRIMARY KEY (tuple())",
        )

        self.validate_identity(
            "CREATE TABLE t (a UInt32, CONSTRAINT a_constraint CHECK (a < 10)) ENGINE=MergeTree ORDER BY a"
        )
        self.validate_identity(
            "CREATE TABLE t (a UInt32, CONSTRAINT c1 ASSUME (a > 5)) ENGINE=MergeTree ORDER BY a"
        )
        self.validate_identity(
            "CREATE TABLE t (a UInt32, CONSTRAINT a_constraint CHECK a < 10) ENGINE=MergeTree ORDER BY a",
            "CREATE TABLE t (a UInt32, CONSTRAINT a_constraint CHECK (a < 10)) ENGINE=MergeTree ORDER BY a",
        )
        self.validate_identity(
            "CREATE TABLE t (a UInt32, CONSTRAINT c1 ASSUME a > 5) ENGINE=MergeTree ORDER BY a",
            "CREATE TABLE t (a UInt32, CONSTRAINT c1 ASSUME (a > 5)) ENGINE=MergeTree ORDER BY a",
        )
        self.validate_identity(
            "CREATE TABLE t (a UInt32, CONSTRAINT t CHECK (SELECT 1)) ENGINE=MergeTree ORDER BY a"
        )
        self.validate_identity(
            "CREATE TABLE t (a UInt32, CONSTRAINT t ASSUME (SELECT 1)) ENGINE=MergeTree ORDER BY a"
        )
        self.validate_identity("CREATE TABLE t (check UInt32)")
        self.validate_identity("CREATE TABLE t (assume UInt32)")

        self.validate_all(
            "CREATE DATABASE x",
            read={
                "duckdb": "CREATE SCHEMA x",
            },
            write={
                "clickhouse": "CREATE DATABASE x",
                "duckdb": "CREATE SCHEMA x",
            },
        )
        self.validate_all(
            "DROP DATABASE x",
            read={
                "duckdb": "DROP SCHEMA x",
            },
            write={
                "clickhouse": "DROP DATABASE x",
                "duckdb": "DROP SCHEMA x",
            },
        )
        self.validate_all(
            """
            CREATE TABLE example1 (
               timestamp DateTime,
               x UInt32 TTL now() + INTERVAL 1 MONTH,
               y String TTL timestamp + INTERVAL 1 DAY,
               z String
            )
            ENGINE = MergeTree
            ORDER BY tuple()
            """,
            write={
                "clickhouse": """CREATE TABLE example1 (
  timestamp DateTime,
  x UInt32 TTL now() + INTERVAL '1' MONTH,
  y String TTL timestamp + INTERVAL '1' DAY,
  z String
)
ENGINE=MergeTree
ORDER BY tuple()""",
            },
            pretty=True,
        )
        self.validate_all(
            """
            CREATE TABLE test (id UInt64, timestamp DateTime64, data String, max_hits UInt64, sum_hits UInt64) ENGINE = MergeTree
            PRIMARY KEY (id, toStartOfDay(timestamp), timestamp)
            TTL timestamp + INTERVAL 1 DAY
            GROUP BY id, toStartOfDay(timestamp)
            SET
               max_hits = max(max_hits),
               sum_hits = sum(sum_hits)
            """,
            write={
                "clickhouse": """CREATE TABLE test (
  id UInt64,
  timestamp DateTime64,
  data String,
  max_hits UInt64,
  sum_hits UInt64
)
ENGINE=MergeTree
PRIMARY KEY (id, dateTrunc('DAY', timestamp), timestamp)
TTL
  timestamp + INTERVAL '1' DAY
GROUP BY
  id,
  dateTrunc('DAY', timestamp)
SET
  max_hits = max(max_hits),
  sum_hits = sum(sum_hits)""",
            },
            pretty=True,
        )
        self.validate_all(
            """
            CREATE TABLE test (id String, data String) ENGINE = AggregatingMergeTree()
                ORDER BY tuple()
            SETTINGS
                max_suspicious_broken_parts=500,
                parts_to_throw_insert=100
            """,
            write={
                "clickhouse": """CREATE TABLE test (
  id String,
  data String
)
ENGINE=AggregatingMergeTree()
ORDER BY tuple()
SETTINGS
  max_suspicious_broken_parts = 500,
  parts_to_throw_insert = 100""",
            },
            pretty=True,
        )
        self.validate_all(
            """
            CREATE TABLE example_table
            (
                d DateTime,
                a Int
            )
            ENGINE = MergeTree
            PARTITION BY toYYYYMM(d)
            ORDER BY d
            TTL d + INTERVAL 1 MONTH DELETE,
                d + INTERVAL 1 WEEK TO VOLUME 'aaa',
                d + INTERVAL 2 WEEK TO DISK 'bbb';
            """,
            write={
                "clickhouse": """CREATE TABLE example_table (
  d DateTime,
  a Int32
)
ENGINE=MergeTree
PARTITION BY toYYYYMM(d)
ORDER BY d
TTL
  d + INTERVAL '1' MONTH DELETE,
  d + INTERVAL '1' WEEK TO VOLUME 'aaa',
  d + INTERVAL '2' WEEK TO DISK 'bbb'""",
            },
            pretty=True,
        )
        self.validate_all(
            """
            CREATE TABLE table_with_where
            (
                d DateTime,
                a Int
            )
            ENGINE = MergeTree
            PARTITION BY toYYYYMM(d)
            ORDER BY d
            TTL d + INTERVAL 1 MONTH DELETE WHERE toDayOfWeek(d) = 1;
            """,
            write={
                "clickhouse": """CREATE TABLE table_with_where (
  d DateTime,
  a Int32
)
ENGINE=MergeTree
PARTITION BY toYYYYMM(d)
ORDER BY d
TTL
  d + INTERVAL '1' MONTH DELETE
WHERE
  toDayOfWeek(d) = 1""",
            },
            pretty=True,
        )
        self.validate_all(
            """
            CREATE TABLE table_for_recompression
            (
                d DateTime,
                key UInt64,
                value String
            ) ENGINE MergeTree()
            ORDER BY tuple()
            PARTITION BY key
            TTL d + INTERVAL 1 MONTH RECOMPRESS CODEC(ZSTD(17)), d + INTERVAL 1 YEAR RECOMPRESS CODEC(LZ4HC(10))
            SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
            """,
            write={
                "clickhouse": """CREATE TABLE table_for_recompression (
  d DateTime,
  key UInt64,
  value String
)
ENGINE=MergeTree()
ORDER BY tuple()
PARTITION BY key
TTL
  d + INTERVAL '1' MONTH RECOMPRESS CODEC(ZSTD(17)),
  d + INTERVAL '1' YEAR RECOMPRESS CODEC(LZ4HC(10))
SETTINGS
  min_rows_for_wide_part = 0,
  min_bytes_for_wide_part = 0""",
            },
            pretty=True,
        )
        self.validate_all(
            """
            CREATE TABLE table_for_aggregation
            (
                d DateTime,
                k1 Int,
                k2 Int,
                x Int,
                y Int
            )
            ENGINE = MergeTree
            ORDER BY (k1, k2)
            TTL d + INTERVAL 1 MONTH GROUP BY k1, k2 SET x = max(x), y = min(y);
            """,
            write={
                "clickhouse": """CREATE TABLE table_for_aggregation (
  d DateTime,
  k1 Int32,
  k2 Int32,
  x Int32,
  y Int32
)
ENGINE=MergeTree
ORDER BY (k1, k2)
TTL
  d + INTERVAL '1' MONTH
GROUP BY
  k1,
  k2
SET
  x = max(x),
  y = min(y)""",
            },
            pretty=True,
        )
        self.validate_all(
            """
            CREATE DICTIONARY discounts_dict (
                advertiser_id UInt64,
                discount_start_date Date,
                discount_end_date Date,
                amount Float64
            )
            PRIMARY KEY id
            SOURCE(CLICKHOUSE(TABLE 'discounts'))
            LIFETIME(MIN 1 MAX 1000)
            LAYOUT(RANGE_HASHED(range_lookup_strategy 'max'))
            RANGE(MIN discount_start_date MAX discount_end_date)
            """,
            write={
                "clickhouse": """CREATE DICTIONARY discounts_dict (
  advertiser_id UInt64,
  discount_start_date DATE,
  discount_end_date DATE,
  amount Float64
)
PRIMARY KEY (id)
SOURCE(CLICKHOUSE(
  TABLE 'discounts'
))
LIFETIME(MIN 1 MAX 1000)
LAYOUT(RANGE_HASHED(
  range_lookup_strategy 'max'
))
RANGE(MIN discount_start_date MAX discount_end_date)""",
            },
            pretty=True,
        )
        self.validate_all(
            """
            CREATE DICTIONARY my_ip_trie_dictionary (
                prefix String,
                asn UInt32,
                cca2 String DEFAULT '??'
            )
            PRIMARY KEY prefix
            SOURCE(CLICKHOUSE(TABLE 'my_ip_addresses'))
            LAYOUT(IP_TRIE)
            LIFETIME(3600);
            """,
            write={
                "clickhouse": """CREATE DICTIONARY my_ip_trie_dictionary (
  prefix String,
  asn UInt32,
  cca2 String DEFAULT '??'
)
PRIMARY KEY (prefix)
SOURCE(CLICKHOUSE(
  TABLE 'my_ip_addresses'
))
LAYOUT(IP_TRIE())
LIFETIME(MIN 0 MAX 3600)""",
            },
            pretty=True,
        )
        self.validate_all(
            """
            CREATE DICTIONARY polygons_test_dictionary
            (
                key Array(Array(Array(Tuple(Float64, Float64)))),
                name String
            )
            PRIMARY KEY key
            SOURCE(CLICKHOUSE(TABLE 'polygons_test_table'))
            LAYOUT(POLYGON(STORE_POLYGON_KEY_COLUMN 1))
            LIFETIME(0);
            """,
            write={
                "clickhouse": """CREATE DICTIONARY polygons_test_dictionary (
  key Array(Array(Array(Tuple(Float64, Float64)))),
  name String
)
PRIMARY KEY (key)
SOURCE(CLICKHOUSE(
  TABLE 'polygons_test_table'
))
LAYOUT(POLYGON(
  STORE_POLYGON_KEY_COLUMN 1
))
LIFETIME(MIN 0 MAX 0)""",
            },
            pretty=True,
        )
        self.validate_identity(
            "CREATE DICTIONARY dict1 (key UInt64) PRIMARY KEY (key) SOURCE(CLICKHOUSE(HOST 'localhost' PORT tcpPort() USER 'default' DB CURRENT_DATABASE())) LIFETIME(MIN 1 MAX 10) LAYOUT(FLAT())"
        )
        self.validate_identity(
            "CREATE DICTIONARY dict1 (key UInt64) PRIMARY KEY (key) SOURCE(FILE(PATH '/tmp/test.csv' FORMAT CSVWithNames)) LIFETIME(MIN 0 MAX 1) LAYOUT(FLAT())"
        )
        self.validate_identity(
            "CREATE DICTIONARY dict1 (key UInt64) PRIMARY KEY (key) SOURCE(NULL()) LAYOUT(CACHE(SIZE_IN_CELLS 1000)) LIFETIME(MIN 0 MAX 1)"
        )
        self.validate_identity(
            """CREATE DICTIONARY dict1 (key UInt64) PRIMARY KEY (key) SOURCE(EXECUTABLE(COMMAND 'echo "1"' FORMAT TabSeparated)) LIFETIME(MIN 0 MAX 1) LAYOUT(FLAT())"""
        )

        self.validate_all(
            """
            CREATE TABLE t (
                a AggregateFunction(quantiles(0.5, 0.9), UInt64),
                b AggregateFunction(quantiles, UInt64),
                c SimpleAggregateFunction(sum, Float64),
                d AggregateFunction(count)
            )""",
            write={
                "clickhouse": """CREATE TABLE t (
  a AggregateFunction(quantiles(0.5, 0.9), UInt64),
  b AggregateFunction(quantiles, UInt64),
  c SimpleAggregateFunction(sum, Float64),
  d AggregateFunction(count)
)"""
            },
            pretty=True,
        )

        self.assertIsNotNone(
            self.validate_identity("CREATE TABLE t1 (a String MATERIALIZED func())").find(
                exp.ColumnConstraint
            )
        )

        self.validate_all(
            """
            CREATE TABLE session_log
            (
                UserID UInt64,
                SessionID UUID
            )
            ENGINE = MergeTree
            PARTITION BY sipHash64(UserID) % 16
            ORDER BY tuple();
            """,
            pretty=True,
        )

        self.validate_all(
            """
            CREATE TABLE visits
            (
                VisitDate Date,
                Hour UInt8,
                ClientID UUID
            )
            ENGINE = MergeTree()
            PARTITION BY (toYYYYMM(VisitDate), Hour)
            ORDER BY Hour;
            """,
            pretty=True,
        )

        self.validate_identity("DROP TABLE t SYNC")
        self.validate_identity("DROP DATABASE IF EXISTS d SYNC")

    def test_quantile(self):
        for name, median, kind, duckdb in (
            ("quantile", "median", exp.ApproxQuantile, "APPROX_QUANTILE"),
            ("quantileExact", "medianExact", exp.Quantile, "QUANTILE"),
        ):
            with self.subTest(name=name):
                query = f"SELECT {name}(0.9)(1)"
                self.assertIs(type(self.validate_identity(query).selects[0]), kind)
                self.validate_all(
                    query,
                    read={"duckdb": f"SELECT {duckdb}(1, 0.9)"},
                    write={"duckdb": f"SELECT {duckdb}(1, 0.9)"},
                )
                for call in (f"{name}(1)", f"{name}()(1)", f"{median}(1)"):
                    self.validate_identity(f"SELECT {call}", f"SELECT {name}(0.5)(1)")

        for name, duckdb in (("quantiles", "APPROX_QUANTILE"), ("quantilesExact", "QUANTILE")):
            for levels in ("0.5", "0.5, 0.4"):
                query = f"SELECT {name}({levels})(1)"
                self.validate_all(
                    query,
                    read={"duckdb": f"SELECT {duckdb}(1, [{levels}])"},
                    write={"clickhouse": query},
                )

    def test_agg_functions(self):
        def extract_agg_func(query):
            return parse_one(query, read="clickhouse").selects[0].this

        self.validate_identity(
            "SELECT quantileExactInclusive(0.25)(number) AS x FROM numbers(5)"
        ).selects[0].this.assert_is(exp.ParameterizedAgg)

        self.assertIsInstance(
            extract_agg_func("select quantileGK(100, 0.95) OVER (PARTITION BY id) FROM table"),
            exp.AnonymousAggFunc,
        )
        self.assertIsInstance(
            extract_agg_func(
                "select quantileGK(100, 0.95)(reading) OVER (PARTITION BY id) FROM table"
            ),
            exp.ParameterizedAgg,
        )
        self.assertIsInstance(
            extract_agg_func("select quantileGKIf(100, 0.95) OVER (PARTITION BY id) FROM table"),
            exp.CombinedAggFunc,
        )
        self.assertIsInstance(
            extract_agg_func(
                "select quantileGKIf(100, 0.95)(reading) OVER (PARTITION BY id) FROM table"
            ),
            exp.CombinedParameterizedAgg,
        )

        parse_one("foobar(x)").assert_is(exp.Anonymous)

        self.validate_identity("SELECT approx_top_sum(column, weight) FROM t").selects[0].assert_is(
            exp.AnonymousAggFunc
        )
        self.validate_identity("SELECT approx_top_sum(N)(column, weight) FROM t").selects[
            0
        ].assert_is(exp.ParameterizedAgg)
        self.validate_identity("SELECT approx_top_sum(N, reserved)(column, weight) FROM t").selects[
            0
        ].assert_is(exp.ParameterizedAgg)

    def test_agg_functions_multiple_suffixes(self):
        # Regression test: single-suffix
        self.validate_identity("SELECT uniqExactIf(x, y) FROM t").selects[0].assert_is(
            exp.CombinedAggFunc
        )

        # Double suffix: If + Merge
        self.validate_identity("SELECT countIfMerge(state) FROM t").selects[0].assert_is(
            exp.CombinedAggFunc
        )
        self.validate_identity("SELECT uniqExactIfMerge(state) FROM t").selects[0].assert_is(
            exp.CombinedAggFunc
        )

        # Triple suffix: ArgMin + If + State (#4814)
        self.validate_identity("SELECT avgArgMinIfState(x, y) FROM t").selects[0].assert_is(
            exp.CombinedAggFunc
        )

        # Double suffix + parameters: If + State with quantile parameter
        self.validate_identity("SELECT quantileIfState(0.5)(col, cond) FROM t").selects[
            0
        ].assert_is(exp.CombinedParameterizedAgg)

        # Collision-prone bases: "Map" is both a valid suffix and part of the function name.
        # These must parse as the base function (AnonymousAggFunc), not as sum/min/max + Map suffix.
        self.validate_identity("SELECT sumMap(k, v) FROM t").selects[0].assert_is(
            exp.AnonymousAggFunc
        )
        self.validate_identity("SELECT minMap(k, v) FROM t").selects[0].assert_is(
            exp.AnonymousAggFunc
        )
        self.validate_identity("SELECT maxMap(k, v) FROM t").selects[0].assert_is(
            exp.AnonymousAggFunc
        )

        # Single-suffix chains on collision-prone bases
        self.validate_identity("SELECT sumMapIf(k, v, cond) FROM t").selects[0].assert_is(
            exp.CombinedAggFunc
        )
        self.validate_identity("SELECT minMapIf(k, v, cond) FROM t").selects[0].assert_is(
            exp.CombinedAggFunc
        )
        self.validate_identity("SELECT maxMapIf(k, v, cond) FROM t").selects[0].assert_is(
            exp.CombinedAggFunc
        )
        self.validate_identity("SELECT sumMapState(k, v) FROM t").selects[0].assert_is(
            exp.CombinedAggFunc
        )

        # Multi-suffix chain on a collision-prone base
        self.validate_identity("SELECT sumMapIfState(k, v, cond) FROM t").selects[0].assert_is(
            exp.CombinedAggFunc
        )

        # example of a nontrivial query:
        sum_merge_if_merge = (
            self.validate_identity(
                "SELECT sumMergeIfMerge(s) FROM (SELECT sumMergeIfState(agg, 1 = 1) AS s "
                "FROM (SELECT sumState(toFloat64(number)) AS agg FROM numbers(10)))"
            )
            .selects[0]
            .assert_is(exp.CombinedAggFunc)
        )
        assert sum_merge_if_merge.name == "sumMergeIfMerge"

    def test_detach(self):
        for kind in ("TABLE", "VIEW", "DICTIONARY", "DATABASE"):
            with self.subTest(f"Test DETACH with {kind}"):
                self.validate_identity(f"DETACH {kind} t")
                self.validate_identity(f"DETACH {kind} IF EXISTS t")
                self.validate_identity(f"DETACH {kind} IF EXISTS db.t")
                self.validate_identity(f"DETACH {kind} t ON CLUSTER c")
                self.validate_identity(f"DETACH {kind} t PERMANENTLY")
                self.validate_identity(f"DETACH {kind} t SYNC")
                self.validate_identity(
                    f"DETACH {kind} IF EXISTS db.t ON CLUSTER c PERMANENTLY SYNC"
                )

    def test_drop_on_cluster(self):
        for creatable in ("DATABASE", "TABLE", "VIEW", "DICTIONARY", "FUNCTION"):
            with self.subTest(f"Test DROP {creatable} ON CLUSTER"):
                self.validate_identity(f"DROP {creatable} test ON CLUSTER test_cluster")
                self.validate_identity(f"DROP {creatable} test ON CLUSTER '{{cluster}}'")

    def test_datetime_funcs(self):
        # Each datetime func has an alias that is roundtripped to the original name e.g. (DATE_SUB, DATESUB) -> DATE_SUB
        datetime_funcs = (("DATE_SUB", "DATESUB"), ("DATE_ADD", "DATEADD"))

        # 2-arg functions of type <func>(date, unit)
        for func in (*datetime_funcs, ("TIMESTAMP_ADD", "TIMESTAMPADD")):
            func_name = func[0]
            for func_alias in func:
                self.validate_identity(
                    f"""SELECT {func_alias}(date, INTERVAL '3' YEAR)""",
                    f"""SELECT {func_name}(date, INTERVAL '3' YEAR)""",
                )

        # 3-arg functions of type <func>(unit, value, date)
        for func in (*datetime_funcs, ("DATE_DIFF", "DATEDIFF"), ("TIMESTAMP_SUB", "TIMESTAMPSUB")):
            func_name = func[0]
            for func_alias in func:
                with self.subTest(f"Test 3-arg date-time function {func_alias}"):
                    self.validate_identity(
                        f"SELECT {func_alias}(SECOND, 1, bar)",
                        f"SELECT {func_name}(SECOND, 1, bar)",
                    )
        # 4-arg functions of type <func>(unit, value, date, timezone)
        for func in (("DATE_DIFF", "DATEDIFF"),):
            func_name = func[0]
            for func_alias in func:
                with self.subTest(f"Test 4-arg date-time function {func_alias}"):
                    self.validate_identity(
                        f"SELECT {func_alias}(SECOND, 1, bar, 'UTC')",
                        f"SELECT {func_name}(SECOND, 1, bar, 'UTC')",
                    )

    def test_date_diff_units(self):
        start = "CAST('2021-12-29' AS DATE)"
        end = "CAST('2022-01-01' AS DATE)"
        dates = f"{start}, {end}"
        for alias, unit in (
            ("ns", "NANOSECOND"),
            ("u", "MICROSECOND"),
            ("ms", "MILLISECOND"),
            ("ss", "SECOND"),
            ("n", "MINUTE"),
            ("hh", "HOUR"),
            ("dd", "DAY"),
            ("wk", "WEEK"),
            ("weeks", "WEEK"),
            ("m", "MONTH"),
            ("M", "MONTH"),
            ("mm", "MONTH"),
            ("q", "QUARTER"),
            ("yy", "YEAR"),
        ):
            with self.subTest(alias=alias):
                self.validate_identity(
                    f"SELECT dateDiff('{alias}', {dates})", f"SELECT DATE_DIFF({unit}, {dates})"
                )

        for name in ("dateDiff", "date_diff", "timestampDiff", "TIMESTAMP_DIFF"):
            self.validate_all(
                f"SELECT {name}(m, {dates})",
                write={
                    "clickhouse": f"SELECT DATE_DIFF(MONTH, {dates})",
                    "doris": f"SELECT TIMESTAMPDIFF(MONTH, DATE_TRUNC({start}, 'MONTH'), DATE_TRUNC({end}, 'MONTH'))",
                    "duckdb": f"SELECT DATE_DIFF('MONTH', {dates})",
                },
            )

        self.validate_identity(f"SELECT DATE_DIFF(CONCAT('m', 'm'), {dates}, 'UTC')")
        for column in ('"m"', "t.m", "us", "u"):
            self.validate_identity(
                f"SELECT DATE_DIFF({column}, {dates}) FROM (SELECT 'day' AS m, 'day' AS us, 'day' AS u) AS t"
            )

    def test_convert(self):
        self.assertEqual(
            convert(date(2020, 1, 1)).sql(dialect=self.dialect), "toDate('2020-01-01')"
        )

        # no fractional seconds
        self.assertEqual(
            convert(datetime(2020, 1, 1, 0, 0, 1)).sql(dialect=self.dialect),
            "CAST('2020-01-01 00:00:01' AS DateTime64(6))",
        )
        self.assertEqual(
            convert(datetime(2020, 1, 1, 0, 0, 1, tzinfo=timezone.utc)).sql(dialect=self.dialect),
            "CAST('2020-01-01 00:00:01' AS DateTime64(6, 'UTC'))",
        )

        # with fractional seconds
        self.assertEqual(
            convert(datetime(2020, 1, 1, 0, 0, 1, 1)).sql(dialect=self.dialect),
            "CAST('2020-01-01 00:00:01.000001' AS DateTime64(6))",
        )
        self.assertEqual(
            convert(datetime(2020, 1, 1, 0, 0, 1, 1, tzinfo=timezone.utc)).sql(
                dialect=self.dialect
            ),
            "CAST('2020-01-01 00:00:01.000001' AS DateTime64(6, 'UTC'))",
        )

    def test_timestr_to_time(self):
        # no fractional seconds
        time_strings = [
            "2020-01-01 00:00:01",
            "2020-01-01 00:00:01+01:00",
            " 2020-01-01 00:00:01-01:00 ",
            "2020-01-01T00:00:01+01:00",
        ]
        for time_string in time_strings:
            with self.subTest(f"'{time_string}'"):
                self.assertEqual(
                    exp.TimeStrToTime(this=exp.Literal.string(time_string)).sql(
                        dialect=self.dialect
                    ),
                    f"CAST('{time_string}' AS DateTime64(6))",
                )

        time_strings_no_utc = ["2020-01-01 00:00:01" for i in range(4)]
        for utc, no_utc in zip(time_strings, time_strings_no_utc):
            with self.subTest(f"'{time_string}' with UTC timezone"):
                self.assertEqual(
                    exp.TimeStrToTime(
                        this=exp.Literal.string(utc), zone=exp.Literal.string("UTC")
                    ).sql(dialect=self.dialect),
                    f"CAST('{no_utc}' AS DateTime64(6, 'UTC'))",
                )

        # with fractional seconds
        time_strings = [
            "2020-01-01 00:00:01.001",
            "2020-01-01 00:00:01.000001",
            "2020-01-01 00:00:01.001+00:00",
            "2020-01-01 00:00:01.000001-00:00",
            "2020-01-01 00:00:01.0001",
            "2020-01-01 00:00:01.1+00:00",
        ]

        for time_string in time_strings:
            with self.subTest(f"'{time_string}'"):
                self.assertEqual(
                    exp.TimeStrToTime(this=exp.Literal.string(time_string[0])).sql(
                        dialect=self.dialect
                    ),
                    f"CAST('{time_string[0]}' AS DateTime64(6))",
                )

        time_strings_no_utc = [
            "2020-01-01 00:00:01.001000",
            "2020-01-01 00:00:01.000001",
            "2020-01-01 00:00:01.001000",
            "2020-01-01 00:00:01.000001",
            "2020-01-01 00:00:01.000100",
            "2020-01-01 00:00:01.100000",
        ]

        for utc, no_utc in zip(time_strings, time_strings_no_utc):
            with self.subTest(f"'{time_string}' with UTC timezone"):
                self.assertEqual(
                    exp.TimeStrToTime(
                        this=exp.Literal.string(utc), zone=exp.Literal.string("UTC")
                    ).sql(dialect=self.dialect),
                    f"CAST('{no_utc}' AS DateTime64(6, 'UTC'))",
                )

    def test_grant(self):
        self.validate_identity("GRANT SELECT(x, y) ON db.table TO john WITH GRANT OPTION")
        self.validate_identity("GRANT INSERT(x, y) ON db.table TO john")

    def test_revoke(self):
        self.validate_identity("REVOKE SELECT(x, y) ON db.table FROM john")
        self.validate_identity("REVOKE INSERT(x, y) ON db.table FROM john")

    def test_array_join(self):
        expr = self.validate_identity(
            "SELECT * FROM arrays_test ARRAY JOIN arr1, arrays_test.arr2 AS foo, ['a', 'b', 'c'] AS elem"
        )
        joins = expr.args["joins"]
        self.assertEqual(len(joins), 1)

        join = joins[0]
        self.assertEqual(join.kind, "ARRAY")
        self.assertIsInstance(join.this, exp.Column)

        self.assertEqual(len(join.expressions), 2)
        self.assertIsInstance(join.expressions[0], exp.Alias)
        self.assertIsInstance(join.expressions[0].this, exp.Column)

        self.assertIsInstance(join.expressions[1], exp.Alias)
        self.assertIsInstance(join.expressions[1].this, exp.Array)

        self.validate_identity("SELECT s, arr FROM arrays_test ARRAY JOIN arr")
        self.validate_identity("SELECT s, arr, a FROM arrays_test LEFT ARRAY JOIN arr AS a")
        self.validate_identity(
            "SELECT s, arr_external FROM arrays_test ARRAY JOIN [1, 2, 3] AS arr_external"
        )
        self.validate_identity(
            "SELECT * FROM arrays_test ARRAY JOIN [1, 2, 3] AS arr_external1, ['a', 'b', 'c'] AS arr_external2, splitByString(',', 'asd,qwerty,zxc') AS arr_external3"
        )
        self.validate_identity(
            "CREATE MATERIALIZED VIEW mv TO dst AS SELECT x FROM t "
            "ARRAY JOIN (JSONExtractKeysAndValuesRaw(s)).2 AS x"
        ).assert_is(exp.Create)
        self.validate_identity("SELECT x FROM t ARRAY JOIN JSONExtractKeysAndValuesRaw(s).2 AS x")
        self.validate_identity("SELECT x, y FROM t LEFT ARRAY JOIN tup.2 AS x, arr[1] AS y")
        self.validate_identity(
            "SELECT x, y FROM t INNER ARRAY JOIN (identity(arr))[1] AS x, identity(tup).a AS y"
        )
        self.validate_identity("SELECT x FROM t ARRAY JOIN arr ARRAY JOIN arr AS x")

    def test_traverse_scope(self):
        sql = "SELECT * FROM t FINAL"
        scopes = traverse_scope(parse_one(sql, dialect=self.dialect))
        self.assertEqual(len(scopes), 1)
        self.assertEqual(set(scopes[0].sources), {"t"})

    def test_window_functions(self):
        self.validate_identity(
            "SELECT row_number(column1) OVER (PARTITION BY column2 ORDER BY column3) FROM table"
        )
        self.validate_identity(
            "SELECT row_number() OVER (PARTITION BY column2 ORDER BY column3) FROM table"
        )

    def test_groupconcat(self):
        # groupConcat(sep)(col) - parametric form with separator
        parsed = self.validate_identity("SELECT groupConcat(', ')(part_name) FROM system.parts")
        gc = parsed.selects[0]
        self.assertIsInstance(gc, exp.GroupConcat)
        self.assertEqual(gc.this.name, "part_name")
        self.assertEqual(gc.args["separator"].name, ", ")

        # groupConcat(col) - no separator
        parsed2 = self.validate_identity("SELECT groupConcat(part_name) FROM t")
        gc2 = parsed2.selects[0]
        self.assertIsInstance(gc2, exp.GroupConcat)
        self.assertEqual(gc2.this.name, "part_name")
        self.assertIsNone(gc2.args.get("separator"))

        # groupConcat(sep, limit)(col) - with limit
        parsed3 = self.validate_identity("SELECT groupConcat(', ', 2)(part_name) FROM t")
        gc3 = parsed3.selects[0]
        self.assertIsInstance(gc3, exp.GroupConcat)
        self.assertIsInstance(gc3.this, exp.Limit)
        self.assertEqual(gc3.this.this.name, "part_name")

        # Combinators are preserved as CombinedAggFunc / CombinedParameterizedAgg
        self.validate_identity("SELECT groupConcatIf(x, cond) FROM t").selects[0].assert_is(
            exp.CombinedAggFunc
        )
        self.validate_identity("SELECT groupConcatIf(', ')(x, cond) FROM t").selects[0].assert_is(
            exp.CombinedParameterizedAgg
        )

        # Cross-dialect transpilation
        self.validate_all(
            "SELECT groupConcat(', ')(part_name) FROM t",
            read={"mysql": "SELECT GROUP_CONCAT(part_name SEPARATOR ', ') FROM t"},
            write={
                "clickhouse": "SELECT groupConcat(', ')(part_name) FROM t",
                "mysql": "SELECT GROUP_CONCAT(part_name SEPARATOR ', ') FROM t",
                "duckdb": "SELECT LISTAGG(part_name, ', ') FROM t",
            },
        )

        self.validate_identity(
            "SELECT groupConcat(part_name, ', ') FROM t",
            "SELECT groupConcat(', ')(part_name) FROM t",
        )
        self.validate_identity(
            "SELECT GROUP_CONCAT(', ')(DISTINCT part_name) FROM t",
            "SELECT groupConcat(', ')(DISTINCT part_name) FROM t",
        )
        self.validate_all(
            "SELECT GROUP_CONCAT(DISTINCT part_name, ', ') FROM t",
            write={
                "clickhouse": "SELECT groupConcat(', ')(DISTINCT part_name) FROM t",
                "mysql": "SELECT GROUP_CONCAT(DISTINCT part_name SEPARATOR ', ') FROM t",
                "doris": "SELECT GROUP_CONCAT(DISTINCT part_name, ', ') FROM t",
            },
        )

    def test_functions(self):
        self.validate_identity("SELECT TRANSFORM(foo, [1, 2], ['first', 'second']) FROM table")
        self.validate_identity(
            "SELECT TRANSFORM(foo, [1, 2], ['first', 'second'], 'default') FROM table"
        )
        self.validate_identity("arrayMap(x -> x + 1, arr)").assert_is(exp.Transform)
        self.validate_identity("arrayFilter(x -> x > 0, arr)").assert_is(exp.ArrayFilter)
        self.validate_identity(
            "SELECT arrayMap((a, b) -> a * b, [1, 2, 3], [10, 20, 30]) AS products"
        ).expressions[0].this.assert_is(exp.Anonymous)
        self.validate_identity("arrayMap((x, y, z) -> x + y + z, [1, 2], [3, 4], [5, 6])")
        self.validate_identity("arrayFilter((x, y) -> y, [1, 2, 3], [1, 0, 1])").assert_is(
            exp.Anonymous
        )

    def test_array_offset(self):
        self.validate_all(
            "SELECT col[1]",
            write={
                "bigquery": "SELECT col[1]",
                "duckdb": "SELECT col[1]",
                "hive": "SELECT col[1]",
                "clickhouse": "SELECT col[1]",
                "presto": "SELECT col[1]",
            },
        )

    def test_to_start_of(self):
        for unit in ("SECOND", "DAY", "MONTH", "YEAR"):
            self.validate_all(
                f"toStartOf{unit}(x)",
                write={
                    "clickhouse, version=23.8": f"dateTrunc('{unit.lower()}', x)",
                    "clickhouse, version=24.1": f"dateTrunc('{unit}', x)",
                    "databricks": f"DATE_TRUNC('{unit}', x)",
                    "duckdb": f"DATE_TRUNC('{unit}', x)",
                    "doris": f"DATE_TRUNC(x, '{unit}')",
                    "presto": f"DATE_TRUNC('{unit}', x)",
                    "spark": f"DATE_TRUNC('{unit}', x)",
                },
            )

        self.validate_all(
            "toMonday(x)",
            write={
                "clickhouse, version=23.8": "dateTrunc('week', x)",
                "clickhouse, version=24.1": "dateTrunc('WEEK', x)",
                "databricks": "DATE_TRUNC('WEEK', x)",
                "duckdb": "DATE_TRUNC('WEEK', x)",
                "doris": "DATE_TRUNC(x, 'WEEK')",
                "presto": "DATE_TRUNC('WEEK', x)",
                "spark": "DATE_TRUNC('WEEK', x)",
            },
        )

        # camelCase dateTrunc is emitted by this dialect, so it must parse back
        self.validate_all(
            "dateTrunc('MONTH', x)",
            read={
                "clickhouse": "dateTrunc('MONTH', x)",
            },
            write={
                "clickhouse": "dateTrunc('MONTH', x)",
                "databricks": "TRUNC(x, 'MONTH')",
                "duckdb": "DATE_TRUNC('MONTH', x)",
                "presto": "DATE_TRUNC('MONTH', x)",
                "spark": "TRUNC(x, 'MONTH')",
            },
        )

        self.validate_all(
            "date_trunc('WEEK', today())",
            write={
                "clickhouse, version=23.8": "dateTrunc('week', today())",
                "clickhouse, version=24.1": "dateTrunc('WEEK', today())",
            },
        )

    def test_array_sort(self):
        self.validate_identity("SELECT arraySort(y -> -y, x), arrayReverseSort(y -> -y, x)")

    def test_array_min_max(self):
        for name in ("arrayMin", "arrayMax"):
            self.validate_identity(f"SELECT {name}(x -> x * 2, [1, 3, 2])")
            self.validate_identity(f"SELECT {name}((x, y) -> x - y, [1, 3, 2], [3, 1, 2])")
            with self.assertRaises(ParseError):
                self.parse_one(f"SELECT {name}()")

    def test_array_remove(self):
        self.validate_all(
            "arrayFilter(_u -> NOT has([NULL], _u), [[1], [2]])",
            read={"starrocks": "ARRAY_REMOVE([[1], [2]], NULL)"},
        )

    def test_logical_and_or(self):
        self.validate_all(
            "SELECT minOrNull(x <> 0), maxOrNull(x <> 0) FROM t",
            read={
                "duckdb": "SELECT BOOL_AND(x), BOOL_OR(x) FROM t",
                "postgres": "SELECT BOOL_AND(x), BOOL_OR(x) FROM t",
                "snowflake": "SELECT BOOLAND_AGG(x), BOOLOR_AGG(x) FROM t",
            },
        )

    def test_string_split(self):
        self.validate_all(
            "splitByString('s', x)",
            read={
                "bigquery": "SPLIT(x, 's')",
                "duckdb": "STRING_SPLIT(x, 's')",
            },
            write={
                "clickhouse": "splitByString('s', x)",
                "doris": "SPLIT_BY_STRING(x, 's')",
                "duckdb": "STR_SPLIT(x, 's')",
                "hive": r"SPLIT(x, CONCAT('\\Q', 's', '\\E'))",
            },
        )
        self.validate_all(
            r"splitByRegexp('\\d+', x)",
            read={
                "duckdb": r"STRING_SPLIT_REGEX(x, '\d+')",
                "hive": r"SPLIT(x, '\\d+')",
            },
            write={
                "clickhouse": r"splitByRegexp('\\d+', x)",
                "duckdb": r"STR_SPLIT_REGEX(x, '\d+')",
                "hive": r"SPLIT(x, '\\d+')",
            },
        )
        self.validate_identity("splitByChar('', x)")

    def test_table_functions(self):
        self.validate_identity(
            "CREATE VIEW myschema.myview (c1 String NOT NULL) AS SELECT c1 FROM file('base/dir/*.parquet', Parquet)"
        )
        self.validate_identity("SELECT * FROM file('path', Parquet) WHERE x > 1")
        self.validate_identity("SELECT * FROM file('path', Parquet)")
        self.validate_identity("SELECT x FROM view(SELECT 1 AS x)")
        self.validate_identity(
            "SELECT country, sum(installs) AS installs FROM cluster('default', view(SELECT 'US' AS country, count() AS installs FROM numbers(1) GROUP BY country)) GROUP BY country"
        )

    def test_sql_security(self):
        stmts = [
            "CREATE VIEW v (a Int32) DEFINER=default SQL SECURITY DEFINER AS SELECT 1 AS a",
            "CREATE VIEW v DEFINER=alice SQL SECURITY DEFINER AS SELECT 1",
            'CREATE VIEW v DEFINER="Alice-Smith" SQL SECURITY DEFINER AS SELECT 1',
            "CREATE VIEW v DEFINER='alice' SQL SECURITY DEFINER AS SELECT 1",
            "CREATE VIEW v SQL SECURITY DEFINER DEFINER='alice' AS SELECT 1",
            "CREATE VIEW v SQL SECURITY DEFINER DEFINER=CURRENT_USER AS SELECT 1",
            "CREATE VIEW v SQL SECURITY INVOKER AS SELECT 1",
            "CREATE VIEW v SQL SECURITY NONE AS SELECT 1",
            "CREATE MATERIALIZED VIEW v TO t SQL SECURITY DEFINER DEFINER='alice' AS SELECT 1",
            "CREATE MATERIALIZED VIEW v TO t SQL SECURITY INVOKER AS SELECT 1",
            "CREATE MATERIALIZED VIEW v TO t SQL SECURITY NONE AS SELECT 1",
            "ALTER TABLE v MODIFY SQL SECURITY DEFINER DEFINER='alice'",
            "ALTER TABLE v MODIFY SQL SECURITY DEFINER DEFINER=CURRENT_USER",
        ]
        for stmt in stmts:
            with self.subTest(stmt):
                self.assertIsInstance(self.validate_identity(stmt), (exp.Create, exp.Alter))

    def test_refreshable_materialized_view(self):
        statements = [
            "CREATE MATERIALIZED VIEW v REFRESH EVERY 30 SECOND AS SELECT 1",
            "CREATE MATERIALIZED VIEW v REFRESH AFTER 5 MINUTE AS SELECT 1",
            "CREATE MATERIALIZED VIEW v REFRESH DEPENDS ON db.x, db.y APPEND TO db.t AS SELECT 1",
            "CREATE MATERIALIZED VIEW v ON CLUSTER '{cluster}' REFRESH EVERY 1 MONTH OFFSET 5 DAY 2 HOUR RANDOMIZE FOR 1 HOUR DEPENDS ON db.x, db.y SETTINGS refresh_retries = 5 APPEND TO db.t AS SELECT 1",
            "CREATE MATERIALIZED VIEW v REFRESH EVERY 1 HOUR (id UInt64) AS SELECT 1 AS id",
            "CREATE MATERIALIZED VIEW v REFRESH DEPENDS ON dep (id UInt64) AS SELECT 1",
        ]

        for statement in statements:
            with self.subTest(statement):
                self.validate_identity(statement).assert_is(exp.Create)

        self.validate_identity("CREATE MATERIALIZED VIEW v TO db.t AS SELECT 1").assert_is(
            exp.Create
        )
        self.validate_identity(
            "CREATE MATERIALIZED VIEW v REFRESH AS SELECT 1", check_command_warning=True
        ).assert_is(exp.Command)

    def test_number_like_identifiers(self):
        # ClickHouse identifiers may start with a digit, so a token that begins with one
        # stays a single identifier even when it looks like a number with a separator
        self.validate_identity(
            "SELECT 1e_5foo FROM (SELECT 7 AS `1e_5foo`)",
            'SELECT 1e_5foo FROM (SELECT 7 AS "1e_5foo")',
        )
        self.validate_identity(
            "SELECT 1__2, 1_, 1e_5 FROM (SELECT 7 AS `1__2`, 8 AS `1_`, 9 AS `1e_5`)",
            'SELECT 1__2, 1_, 1e_5 FROM (SELECT 7 AS "1__2", 8 AS "1_", 9 AS "1e_5")',
        )

        # Digit separators still apply to actual numbers
        self.validate_identity("SELECT 1_000", "SELECT 1000")

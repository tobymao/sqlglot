from sqlglot import ErrorLevel, ParseError, UnsupportedError, exp, parse_one
from tests.dialects.test_dialect import Validator


class TestDoris(Validator):
    dialect = "doris"

    def test_joins(self):
        for kind in ("FULL OUTER", "LEFT SEMI", "RIGHT SEMI", "LEFT ANTI", "RIGHT ANTI"):
            with self.subTest(kind=kind):
                self.validate_identity(f"SELECT * FROM a {kind} JOIN b ON a.id = b.id")

    def test_array_agg(self):
        self.validate_all(
            "SELECT NULLIF(ARRAY_AGG(x), ARRAY()), NULLIF(ARRAY_AGG(DISTINCT x), ARRAY()) "
            "FROM (SELECT CAST(NULL AS INT) AS x UNION ALL SELECT CAST(NULL AS INT)) AS t",
            read={
                "postgres": "SELECT ARRAY_AGG(x), ARRAY_AGG(DISTINCT x) "
                "FROM (VALUES (NULL::INT), (NULL::INT)) AS t(x)"
            },
        )
        self.validate_all(
            "SELECT NULLIF(ARRAY_AGG(1), ARRAY()) WHERE FALSE",
            read={"postgres": "SELECT ARRAY_AGG(1) WHERE FALSE"},
        )
        self.validate_all(
            "SELECT NULLIF(ARRAY_AGG(x) OVER (ORDER BY x NULLS LAST ROWS BETWEEN 1 PRECEDING "
            "AND 1 PRECEDING), ARRAY()) FROM t",
            read={
                "postgres": "SELECT ARRAY_AGG(x) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING "
                "AND 1 PRECEDING) FROM t"
            },
        )
        self.validate_identity("SELECT ARRAY_AGG(1), COLLECT_LIST(1)")
        self.validate_all("SELECT COLLECT_LIST(1)", read={"spark": "SELECT COLLECT_LIST(1)"})

        for sql in ("SELECT ARRAY_AGG(1 ORDER BY 1)", "SELECT ARRAY_AGG(1) FILTER (WHERE TRUE)"):
            with self.subTest(sql=sql), self.assertRaises(UnsupportedError):
                parse_one(sql, read="postgres").sql("doris", unsupported_level=ErrorLevel.RAISE)

    def test_count_if(self):
        self.validate_all(
            "SELECT COUNT(IF(x > 0, 1, NULL)), COUNT(DISTINCT IF(x > 0, 1, NULL)) FROM t",
            read={"bigquery": "SELECT COUNTIF(x > 0), COUNTIF(DISTINCT x > 0) FROM t"},
        )

    def test_quantile(self):
        self.validate_all(
            "SELECT PERCENTILE(x, 0.25) FROM t",
            read={"spark": "SELECT PERCENTILE(x, 0.25) FROM t"},
            write={"": "SELECT QUANTILE(x, 0.25) FROM t"},
        )
        self.validate_all(
            "SELECT PERCENTILE_APPROX(x, 0.9), PERCENTILE_APPROX(x, 0.5) FROM t",
            read={"clickhouse": "SELECT quantile(0.9)(x), median(x) FROM t"},
        )
        self.validate_all(
            "SELECT PERCENTILE_APPROX_WEIGHTED(x, w, 0.9) FROM t",
            read={"trino": "SELECT APPROX_PERCENTILE(x, w, 0.9) FROM t"},
        )

    def test_aggregate_filter(self):
        for func in ("COUNT", "SUM", "AVG", "MIN", "MAX", "ANY_VALUE"):
            with self.subTest(func=func):
                self.validate_all(
                    f"SELECT {func}(IF(p, x, NULL)) FROM t",
                    read={"postgres": f"SELECT {func}(x) FILTER (WHERE p) FROM t"},
                )

        self.validate_all(
            "SELECT COUNT(IF(p, 1, NULL)) FROM t",
            read={"duckdb": "SELECT COUNT() FILTER (WHERE p) FROM t"},
        )

        for dialect, aggregate in (
            ("postgres", "ARRAY_AGG(x) FILTER (WHERE p)"),
            ("postgres", "COUNT(t.*) FILTER (WHERE p)"),
            ("postgres", "COUNT(DISTINCT t.*) FILTER (WHERE p)"),
            ("postgres", "COUNT(DISTINCT (x, y)) FILTER (WHERE p)"),
            ("postgres", "SUM(x ORDER BY x) FILTER (WHERE p)"),
            ("postgres", "SUM(x) FILTER (WHERE p) OVER ()"),
            ("spark", "COUNT(DISTINCT x, y) FILTER (WHERE p)"),
        ):
            with (
                self.subTest(aggregate=aggregate),
                self.assertRaisesRegex(UnsupportedError, "FILTER"),
            ):
                parse_one(f"SELECT {aggregate} FROM t", read=dialect).sql(
                    "doris", unsupported_level=ErrorLevel.RAISE
                )

    def test_array_constructor(self):
        for dialect, sql, expected in (
            ("postgres", "SELECT ARRAY[1, NULL, 2] AS xs", "SELECT ARRAY(1, NULL, 2) AS xs"),
            ("postgres", "SELECT ARRAY[]::INT[]", "SELECT CAST(ARRAY() AS ARRAY<INT>)"),
            ("postgres", "SELECT ARRAY[(SELECT 1)]", "SELECT ARRAY((SELECT 1))"),
            ("postgres", "SELECT ARRAY[(SELECT 1), 2]", "SELECT ARRAY((SELECT 1), 2)"),
            ("doris", "SELECT ARRAY((SELECT 1))", "SELECT ARRAY((SELECT 1))"),
            ("bigquery", "SELECT [1, 1]", "SELECT ARRAY(1, 1)"),
            ("doris", "SELECT ARRAY(ARRAY(1), ARRAY(2))", "SELECT ARRAY(ARRAY(1), ARRAY(2))"),
        ):
            with self.subTest(dialect=dialect, sql=sql):
                self.assertEqual(
                    parse_one(sql, read=dialect).sql("doris", unsupported_level=ErrorLevel.RAISE),
                    expected,
                )

        self.validate_all("SELECT ARRAY(1, NULL, 2)", write={"mysql": UnsupportedError})

    def test_map_constructor(self):
        self.validate_identity("SELECT MAP()")
        self.assertEqual(
            parse_one("MAP()", read="duckdb").sql("doris", unsupported_level=ErrorLevel.RAISE),
            "MAP()",
        )
        self.validate_identity("SELECT MAP('k1', 1)")
        doris_sql = "SELECT MAP('k1', 1, 'k2', 2)"
        duckdb_sql = "SELECT MAP(['k1', 'k2'], [1, 2])"
        self.validate_all(
            doris_sql,
            read={"duckdb": duckdb_sql},
            write={"doris": doris_sql, "duckdb": duckdb_sql},
        )
        with self.assertRaises(ParseError):
            self.parse_one("SELECT MAP('k1', 1, 'k2')")

    def test_struct(self):
        self.validate_identity("CREATE TABLE t (id INT, s STRUCT<a: INT, b: STRUCT<c: STRING>>)")
        self.validate_all(
            "SELECT CAST(STRUCT('a', 1) AS STRUCT<col1: STRING, col2: BIGINT>)",
            read={"clickhouse": "SELECT CAST(tuple('a', 1) AS Tuple(String, Int64))"},
        )
        self.validate_all(
            "CREATE TABLE t (id INT, s STRUCT<n: BIGINT, v: STRUCT<col1: STRING>>)",
            read={"clickhouse": "CREATE TABLE t (id Int32, s Tuple(n Int64, v Tuple(String)))"},
        )
        self.validate_identity("SELECT STRUCT(1, 'x')")
        self.validate_all(
            "SELECT NAMED_STRUCT('a', 1, 'spaced key', 'x')",
            read={"spark": "SELECT STRUCT(1 AS a, 'x' AS `spaced key`)"},
            write={"duckdb": "SELECT {'a': 1, 'spaced key': 'x'}"},
        )
        self.validate_all(
            "SELECT NAMED_STRUCT('a', 7)",
            read={"spark": "SELECT NAMED_STRUCT(CAST('a' AS STRING), 7)"},
        )
        self.validate_all(
            "SELECT NAMED_STRUCT('col1', 1, 'b', 'x')",
            read={"bigquery": "SELECT STRUCT(1, 'x' AS b)"},
        )

    def test_get_json_string(self):
        self.validate_all(
            """SELECT GET_JSON_STRING('{"k:v":1}', '$.k:v')""",
            write={
                "doris": """SELECT GET_JSON_STRING('{"k:v":1}', '$."k:v"')""",
                "duckdb": """SELECT '{"k:v":1}' ->> '$."k:v"'""",
            },
        )
        self.validate_identity(
            """SELECT GET_JSON_STRING('[{"1:2":3}]', '$[0].1:2')""",
            """SELECT GET_JSON_STRING('[{"1:2":3}]', '$[0]."1:2"')""",
        )
        with self.assertRaisesRegex(ParseError, "GET_JSON_STRING requires exactly two arguments"):
            self.parse_one("SELECT GET_JSON_STRING('{}', '$.a', 'x')")

    def test_doris(self):
        self.validate_identity("SELECT -+128, +-128")
        self.validate_all(
            "SELECT TO_DATE('2020-02-02 00:00:00')",
            write={
                "doris": "SELECT TO_DATE('2020-02-02 00:00:00')",
                "oracle": "SELECT CAST('2020-02-02 00:00:00' AS DATE)",
            },
        )
        self.validate_all(
            "SELECT MAX_BY(a, b), MIN_BY(c, d)",
            read={
                "clickhouse": "SELECT argMax(a, b), argMin(c, d)",
            },
        )
        self.validate_all(
            "SELECT ARRAY_SUM(x -> x * x, ARRAY(2, 3))",
            read={
                "clickhouse": "SELECT arraySum(x -> x*x, [2, 3])",
            },
            write={
                "clickhouse": "SELECT arraySum(x -> x * x, [2, 3])",
                "doris": "SELECT ARRAY_SUM(x -> x * x, ARRAY(2, 3))",
            },
        )
        self.validate_all(
            "MONTHS_ADD(d, n)",
            read={
                "oracle": "ADD_MONTHS(d, n)",
            },
            write={
                "doris": "MONTHS_ADD(d, n)",
                "oracle": "ADD_MONTHS(d, n)",
            },
        )
        self.validate_all(
            """SELECT GET_JSON_STRING(CAST('{"key": "value"}' AS JSONB), '$.key')""",
            read={
                "postgres": """SELECT '{"key": "value"}'::jsonb ->> 'key'""",
            },
            write={
                "postgres": """SELECT JSON_EXTRACT_PATH_TEXT(CAST('{"key": "value"}' AS JSONB), 'key')""",
            },
        )
        self.validate_all(
            "SELECT IF(JSON_TYPE(j, '$.a') IN ('array', 'object'), NULL, GET_JSON_STRING(j, '$.a')) FROM t",
            read={"bigquery": "SELECT JSON_VALUE(j, '$.a') FROM t"},
        )
        self.validate_all(
            "SELECT GROUP_CONCAT('aa', ',')",
            read={
                "doris": "SELECT GROUP_CONCAT('aa', ',')",
                "mysql": "SELECT GROUP_CONCAT('aa' SEPARATOR ',')",
                "postgres": "SELECT STRING_AGG('aa', ',')",
            },
        )
        self.validate_all(
            "SELECT LAG(1, 1, NULL) OVER (ORDER BY 1 NULLS LAST)",
            read={
                "doris": "SELECT LAG(1, 1, NULL) OVER (ORDER BY 1 NULLS LAST)",
                "postgres": "SELECT LAG(1) OVER (ORDER BY 1)",
            },
        )
        self.validate_all(
            "SELECT LAG(1, 2, NULL) OVER (ORDER BY 1 NULLS LAST)",
            read={
                "doris": "SELECT LAG(1, 2, NULL) OVER (ORDER BY 1 NULLS LAST)",
                "postgres": "SELECT LAG(1, 2) OVER (ORDER BY 1)",
            },
        )
        self.validate_all(
            "SELECT LEAD(1, 1, NULL) OVER (ORDER BY 1 NULLS LAST)",
            read={
                "doris": "SELECT LEAD(1, 1, NULL) OVER (ORDER BY 1 NULLS LAST)",
                "postgres": "SELECT LEAD(1) OVER (ORDER BY 1)",
            },
        )
        self.validate_all(
            "SELECT LEAD(1, 2, NULL) OVER (ORDER BY 1 NULLS LAST)",
            read={
                "doris": "SELECT LEAD(1, 2, NULL) OVER (ORDER BY 1 NULLS LAST)",
                "postgres": "SELECT LEAD(1, 2) OVER (ORDER BY 1)",
            },
        )
        self.validate_identity("""JSON_TYPE('{"foo": "1" }', '$.foo')""")

        self.validate_identity("L2_DISTANCE(x, y)")

    def test_group_concat(self):
        self.validate_identity("SELECT GROUP_CONCAT(DISTINCT x, '|') FROM t")
        self.validate_all(
            "SELECT GROUP_CONCAT(DISTINCT x, '|' ORDER BY x DESC) FROM t",
            write={
                "doris": "SELECT GROUP_CONCAT(DISTINCT x, '|' ORDER BY x DESC) FROM t",
                "mysql": "SELECT GROUP_CONCAT(DISTINCT x ORDER BY x DESC SEPARATOR '|') FROM t",
            },
        )
        self.validate_identity(
            "SELECT GROUP_CONCAT(DISTINCT x ORDER BY x) FROM t",
            "SELECT GROUP_CONCAT(DISTINCT x, ',' ORDER BY x) FROM t",
        )
        self.validate_identity("SELECT GROUP_CONCAT((SELECT 'x' ORDER BY 1 LIMIT 1), '|')")

    def test_array_filter(self):
        self.validate_all(
            "ARRAY_FILTER(x -> x > 1, arr)",
            read={"spark": "FILTER(arr, x -> x > 1)"},
            write={
                "doris": "ARRAY_FILTER(x -> x > 1, arr)",
                "spark": "FILTER(arr, x -> x > 1)",
            },
        )
        self.validate_identity("ARRAY_FILTER((a, b) -> a > b, arr1, arr2)")
        self.validate_identity("ARRAY_FILTER(arr, mask)")

    def test_array_first_last(self):
        for func in (exp.ArrayFirst, exp.ArrayLast):
            name = func.sql_name()
            with self.subTest(name=name):
                expr = self.validate_identity(f"{name}(x -> x > 1, ARRAY(1, 2, 3))")
                self.assertIsInstance(expr, func)
                self.assertIsInstance(expr.this, exp.Array)
                self.validate_identity(f"{name}((a, b) -> a > b, ARRAY(1, 5, 3), ARRAY(2, 2, 2))")

    def test_identity(self):
        self.validate_identity("SELECT CURRENT_CATALOG()")
        self.validate_identity("SELECT ARRAY_SIZE(ARRAY(1, 2, 3))")
        self.validate_identity("CREATE TABLE t (c INT) PROPERTIES ('x'='y')")
        self.validate_identity("CREATE TABLE t (c INT) COMMENT 'c'")
        self.validate_identity("COALECSE(a, b, c, d)")
        self.validate_identity("DROP TABLE my_table")
        self.validate_identity("DROP TABLE IF EXISTS example_db.my_table")
        self.validate_identity("DROP TABLE my_table FORCE")
        self.validate_identity("SELECT CAST(`a`.`b` AS INT) FROM foo")
        self.validate_identity("SELECT CAST('170141183460469231731687303715884105727' AS LARGEINT)")
        self.validate_identity("SELECT CAST('10.0.0.1' AS IPV4), CAST('::1' AS IPV6)")
        self.validate_identity("SELECT TRY_CAST('12' AS INT), TRY_CAST('x' AS INT)")
        self.validate_identity("SELECT x FROM t ORDER BY x ASC NULLS LAST")
        self.validate_identity("SELECT x FROM t ORDER BY x DESC NULLS FIRST")
        self.validate_identity(
            "SELECT a FROM (SELECT 1 AS a UNION ALL SELECT 2) AS t "
            "QUALIFY ROW_NUMBER() OVER (ORDER BY a) = 1"
        )

        # Doris 4.1 reserves these (grammar: DorisLexer.g4 keywords minus
        # DorisParser.g4 nonReserved; each verified against a live 4.1 FE —
        # bare use is a parse error) but they were missing from
        # RESERVED_KEYWORDS, so identifiers with these names rendered unquoted
        for keyword in (
            "analyzer",
            "asof",
            "both",
            "char_filter",
            "dump",
            "layout",
            "leading",
            "match_condition",
            "no_use_mv",
            "play",
            "token_filter",
            "tokenizer",
            "trailing",
            "try_cast",
            "use_mv",
        ):
            with self.subTest(f"Doris reserved keyword: {keyword}"):
                self.validate_identity(f"SELECT `{keyword}` FROM t")
                self.assertEqual(
                    exp.select(keyword).from_("t").sql(dialect="doris"),
                    f"SELECT `{keyword}` FROM t",
                )
        self.validate_identity("SELECT APPROX_COUNT_DISTINCT(a) FROM x")
        self.validate_identity(
            "CREATE TABLE IF NOT EXISTS example_tbl_unique (user_id BIGINT NOT NULL, user_name VARCHAR(50) NOT NULL, city VARCHAR(20), age SMALLINT, sex TINYINT) UNIQUE KEY (user_id, user_name) DISTRIBUTED BY HASH (user_id) BUCKETS 10 PROPERTIES ('enable_unique_key_merge_on_write'='true')"
        )
        self.validate_identity("INSERT OVERWRITE TABLE test PARTITION(p1, p2) VALUES (1, 2)")

    def test_collect_set(self):
        expression = self.validate_identity("SELECT COLLECT_SET(v, 2) FROM t")
        self.assertIsInstance(expression.expressions[0], exp.AggFunc)

        with self.assertRaises(ParseError):
            self.parse_one("SELECT COLLECT_SET(v, 2, 3) FROM t")

    def test_time(self):
        self.validate_identity("TIMESTAMP('2022-01-01')")
        for value in ("2022-01-01", "2022-01-01 01:02:03.123456"):
            with self.subTest(value=value):
                self.validate_all(
                    f"SELECT TIMESTAMP '{value}'",
                    write={
                        "doris": f"SELECT TIMESTAMP '{value}'",
                        "postgres": f"SELECT CAST('{value}' AS TIMESTAMP)",
                    },
                )
        self.validate_identity("SELECT CAST('2022-01-01 01:02:03.123456' AS DATETIME)")
        self.validate_identity("DATE_TRUNC(event_date, 'DAY')")
        self.validate_identity("DATE_TRUNC('2010-12-02 19:28:30', 'HOUR')")
        self.validate_identity("CURRENT_DATE()")

    def test_day_of_week_iso(self):
        self.validate_all(
            "SELECT 2 * (WEEKDAY(d) + 1) FROM t",
            read={"clickhouse": "SELECT 2 * toDayOfWeek(d) FROM t"},
        )

    def test_timestamptz(self):
        sql = "CREATE TABLE t (ts TIMESTAMPTZ, ts0 TIMESTAMPTZ(0), ts6 TIMESTAMPTZ(6))"
        self.validate_all(
            sql,
            write={
                "doris": sql,
                "doris, version=4.0.3": sql,
                "doris, version=4.0.2": "CREATE TABLE t (ts DATETIME, ts0 DATETIME(0), ts6 DATETIME(6))",
                "doris, version=3.1": UnsupportedError,
            },
        )

    def test_type_aliases(self):
        for value, alias, canonical in (
            ("'2022-01-01'", "DATEV2", "DATE"),
            ("'2022-01-01 01:02:03.123456'", "DATETIMEV2(6)", "DATETIME(6)"),
            ("2.567", "DECIMALV2(10, 2)", "DECIMAL(10, 2)"),
            ("2.567", "DECIMALV3(10, 2)", "DECIMAL(10, 2)"),
            ("2.567", "DECIMALV2", "DECIMAL(9, 0)"),
            ("2.567", "DECIMALV3", "DECIMAL(38, 9)"),
        ):
            with self.subTest(alias=alias):
                self.validate_identity(
                    f"SELECT CAST({value} AS {alias})", f"SELECT CAST({value} AS {canonical})"
                )

    def test_date_diff(self):
        self.validate_identity("SELECT DATEDIFF('2024-02-01 01:00:00', '2024-01-31 22:00:00')")
        for unit in ("MONTH", "DAY", "HOUR", "MICROSECOND"):
            with self.subTest(unit=unit):
                self.validate_all(
                    f"SELECT TIMESTAMPDIFF({unit}, a, b) FROM t",
                    read={"": f"SELECT DATEDIFF(b, a, {unit}) FROM t"},
                )
        self.validate_all(
            "SELECT TIMESTAMPDIFF(MONTH, DATE_TRUNC(a, 'MONTH'), DATE_TRUNC(b, 'MONTH')) FROM t",
            read={"duckdb": "SELECT DATE_DIFF('MONTH', a, b) FROM t"},
        )
        self.validate_all(
            "SELECT DATEDIFF(b, a) FROM t",
            read={"duckdb": "SELECT DATE_DIFF('DAY', a, b) FROM t"},
        )
        self.validate_all(
            "SELECT TIMESTAMPDIFF(WEEK, DATE_TRUNC(a + INTERVAL 1 DAY, 'WEEK'), "
            "DATE_TRUNC(b + INTERVAL 1 DAY, 'WEEK')) FROM t",
            read={"bigquery": "SELECT DATE_DIFF(b, a, WEEK) FROM t"},
        )
        self.validate_all(
            "SELECT MILLISECONDS_DIFF(b, a) FROM t",
            read={"presto": "SELECT DATE_DIFF('millisecond', a, b) FROM t"},
        )
        self.validate_all(
            "SELECT (MILLISECONDS_DIFF(b, '0000-01-01') - MILLISECONDS_DIFF(a, '0000-01-01')) FROM t",
            read={"duckdb": "SELECT DATE_DIFF('MILLISECOND', a, b) FROM t"},
        )
        with self.assertRaisesRegex(UnsupportedError, "NANOSECOND"):
            parse_one("DATEDIFF(b, a, NANOSECOND)").sql("doris", unsupported_level=ErrorLevel.RAISE)

    def test_date_add_sub(self):
        # Standard INTERVAL form
        self.validate_identity("SELECT DATE_ADD(x, INTERVAL '3' DAY)")
        self.validate_identity("SELECT DATE_SUB(x, INTERVAL '3' MONTH)")

        # Two-argument shorthand - default unit DAY
        self.validate_identity("SELECT DATE_SUB(x, 3)", "SELECT DATE_SUB(x, INTERVAL 3 DAY)")
        self.validate_identity("SELECT DATE_ADD(x, 7)", "SELECT DATE_ADD(x, INTERVAL 7 DAY)")

        # ADDDATE / SUBDATE aliases
        self.validate_identity("SELECT ADDDATE(x, 7)", "SELECT DATE_ADD(x, INTERVAL 7 DAY)")
        self.validate_identity("SELECT SUBDATE(x, 7)", "SELECT DATE_SUB(x, INTERVAL 7 DAY)")

    def test_regex(self):
        self.validate_all(
            "SELECT REGEXP_LIKE(abc, '%foo%')",
            write={
                "doris": "SELECT REGEXP(abc, '%foo%')",
            },
        )

    def test_match(self):
        for operator, kind in (
            ("MATCH", None),
            ("MATCH_ANY", "ANY"),
            ("MATCH_ALL", "ALL"),
            ("MATCH_PHRASE", "PHRASE"),
            ("MATCH_PHRASE_PREFIX", "PHRASE_PREFIX"),
            ("MATCH_PHRASE_EDGE", "PHRASE_EDGE"),
            ("MATCH_REGEXP", "REGEXP"),
        ):
            with self.subTest(operator):
                match = self.validate_identity(
                    f"SELECT * FROM t WHERE c {operator} 'word1 word2'"
                ).find(exp.Match)
                self.assertEqual(match.args.get("kind"), kind)
                self.validate_identity(f"SELECT * FROM t WHERE c {operator} ('word1 word2')")

        self.validate_identity("SELECT * FROM t WHERE c MATCH_PHRASE 'word1 word2 ~3'")
        self.validate_identity("SELECT * FROM t WHERE c MATCH_PHRASE 'word1 word2 ~3+'")
        self.validate_identity(
            "SELECT * FROM t WHERE c MATCH 'hello world' USING ANALYZER std_analyzer"
        )
        self.validate_identity("SELECT * FROM t WHERE c MATCH_ANY 'x' USING ANALYZER `kw_analyzer`")
        self.validate_identity("SELECT * FROM t WHERE c MATCH 'x' USING ANALYZER 'standard'")
        self.validate_identity(
            "SELECT * FROM t WHERE c NOT MATCH_ANY ('x') USING ANALYZER 'standard'",
            "SELECT * FROM t WHERE NOT c MATCH_ANY ('x') USING ANALYZER 'standard'",
        )
        self.validate_identity(
            "SELECT * FROM t WHERE c match_regexp '^key_word.*'",
            "SELECT * FROM t WHERE c MATCH_REGEXP '^key_word.*'",
        )
        self.validate_identity(
            "SELECT * FROM t WHERE NOT c MATCH_ANY 'x' AND d MATCH_ALL 'y' OR e = 1"
        )
        self.validate_identity(
            "SELECT * FROM t WHERE c NOT MATCH_ALL 'word1 word2'",
            "SELECT * FROM t WHERE NOT c MATCH_ALL 'word1 word2'",
        )
        self.validate_identity("SELECT * FROM t WHERE c NOT LIKE 'x%'")
        self.validate_identity("SELECT c AS match_any FROM t", "SELECT c AS `match_any` FROM t")
        self.validate_identity("SELECT c match_any FROM t", "SELECT c AS `match_any` FROM t")
        self.validate_identity("SELECT c match_any", "SELECT c AS `match_any`")

        self.validate_all(
            "SELECT * FROM t WHERE c MATCH 'x'",
            write={
                "doris": "SELECT * FROM t WHERE c MATCH 'x'",
                "sqlite": "SELECT * FROM t WHERE c MATCH 'x'",
            },
        )
        self.validate_all(
            "SELECT * FROM t WHERE c MATCH_ALL 'x'",
            write={
                "doris": "SELECT * FROM t WHERE c MATCH_ALL 'x'",
                "sqlite": UnsupportedError,
            },
        )

        with self.assertRaises(ParseError):
            self.parse_one("SELECT * FROM t WHERE c MATCH_ANY 'x' USING ANALYZER")

    def test_analyze(self):
        self.validate_identity("ANALYZE TABLE tbl")
        self.validate_identity("ANALYZE DATABASE db")
        self.validate_identity("ANALYZE TABLE TBL(c1, c2)")

    def test_modify_comment(self):
        table_comment = "ALTER TABLE db.t MODIFY COMMENT 'table desc'"
        mysql_comment = "ALTER TABLE db.t COMMENT='table desc'"
        self.validate_all(
            table_comment,
            read={"postgres": "COMMENT ON TABLE db.t IS 'table desc'", "mysql": mysql_comment},
            write={"doris": table_comment, "mysql": mysql_comment},
        )
        column_comment = 'ALTER TABLE db.`order` MODIFY COLUMN `select` COMMENT "owner\'s note"'
        self.validate_all(
            column_comment,
            read={"postgres": """comment on column db."order"."select" is 'owner''s note'"""},
            write={"doris": column_comment},
        )
        table = self.validate_identity("ALTER TABLE t MODIFY COMMENT 'owner''s note'")
        self.assertEqual(table.assert_is(exp.Alter).actions[0].this.this, "owner''s note")
        column = self.validate_identity("ALTER TABLE t MODIFY COLUMN c COMMENT 'owner''s note'")
        comment = column.find(exp.CommentColumnConstraint)
        comment.this.set("this", "new note")
        self.assertEqual(column.sql("doris"), "ALTER TABLE t MODIFY COLUMN c COMMENT 'new note'")

        for kind, target, text in (
            ("TABLE", exp.table_("t"), """It's marked "ready"."""),
            ("COLUMN", exp.column("c", "t"), r"path\to\file"),
        ):
            with self.subTest(kind=kind), self.assertRaises(UnsupportedError):
                exp.Comment(this=target, kind=kind, expression=exp.Literal.string(text)).sql(
                    "doris", unsupported_level=ErrorLevel.RAISE
                )

    def test_key(self):
        self.validate_identity("CREATE TABLE test_table (c1 INT, c2 INT) UNIQUE KEY (c1)")
        self.validate_identity("CREATE TABLE test_table (c1 INT, c2 INT) DUPLICATE KEY (c1)")
        self.validate_identity("CREATE MATERIALIZED VIEW test_table (c1 INT, c2 INT) KEY (c1)")

    def test_distributed(self):
        self.validate_identity(
            "CREATE TABLE test_table (c1 INT, c2 INT) UNIQUE KEY (c1) DISTRIBUTED BY HASH (c1)"
        )
        self.validate_identity("CREATE TABLE test_table (c1 INT, c2 INT) DISTRIBUTED BY RANDOM")
        self.validate_identity(
            "CREATE TABLE test_table (c1 INT, c2 INT) DISTRIBUTED BY RANDOM BUCKETS 1"
        )

    def test_partition(self):
        self.validate_identity(
            "CREATE TABLE test_table (c1 INT, c2 DATE) PARTITION BY RANGE (`c2`) (PARTITION `p201701` VALUES LESS THAN ('2017-02-01'), PARTITION `p201702` VALUES LESS THAN ('2017-03-01'))"
        )
        self.validate_identity(
            "CREATE TABLE test_table (c1 INT, c2 DATE) PARTITION BY RANGE (`c2`) (PARTITION `p201701` VALUES [('2017-01-01'), ('2017-02-01')), PARTITION `other` VALUES LESS THAN (MAXVALUE))"
        )
        self.validate_identity(
            "CREATE TABLE test_table (c1 INT, c2 DATE) PARTITION BY RANGE (`c2`) (FROM ('2000-11-14') TO ('2021-11-14') INTERVAL 2 YEAR)"
        )
        self.validate_identity("CREATE TABLE test_table (c1 INT, c2 DATE) PARTITION BY (c2)")
        self.validate_identity("CREATE TABLE test_table (c1 INT, c2 DATE) PARTITION BY (c1, c2)")
        self.validate_identity(
            "CREATE TABLE test_table (c1 INT, c2 DATE) PARTITION BY (DATE_TRUNC(c2, 'MONTH'))"
        )
        self.validate_identity(
            "CREATE TABLE test_table (c1 INT) PARTITION BY LIST (`c1`) (PARTITION p1 VALUES IN (1, 2), PARTITION p2 VALUES IN (3))"
        )

    def test_table_alias_conversion(self):
        """Test conversion from postgres to Doris for DELETE/UPDATE statements with table aliases."""

        # Test cases for DELETE statements with table aliases
        self.validate_all(
            "DELETE FROM sales s WHERE s.id = 1",
            read={
                "postgres": "DELETE FROM sales AS s WHERE s.id = 1",
            },
            write={
                "doris": "DELETE FROM sales s WHERE s.id = 1",
                "postgres": "DELETE FROM sales AS s WHERE s.id = 1",
            },
        )

        # DELETE with multiple table references
        self.validate_all(
            "DELETE FROM orders o WHERE o.customer_id IN (SELECT c.id FROM customers AS c WHERE c.status_code = 'inactive')",
            read={
                "postgres": "DELETE FROM orders AS o WHERE o.customer_id IN (SELECT c.id FROM customers AS c WHERE c.status_code = 'inactive')",
            },
            write={
                "doris": "DELETE FROM orders o WHERE o.customer_id IN (SELECT c.id FROM customers AS c WHERE c.status_code = 'inactive')",
                "postgres": "DELETE FROM orders AS o WHERE o.customer_id IN (SELECT c.id FROM customers AS c WHERE c.status_code = 'inactive')",
            },
        )

        # DELETE with EXISTS clause
        self.validate_all(
            "DELETE FROM temp_data t WHERE NOT EXISTS(SELECT 1 FROM main_data AS m WHERE m.id = t.id)",
            read={
                "postgres": "DELETE FROM temp_data AS t WHERE NOT EXISTS(SELECT 1 FROM main_data AS m WHERE m.id = t.id)",
            },
            write={
                "doris": "DELETE FROM temp_data t WHERE NOT EXISTS(SELECT 1 FROM main_data AS m WHERE m.id = t.id)",
                "postgres": "DELETE FROM temp_data AS t WHERE NOT EXISTS(SELECT 1 FROM main_data AS m WHERE m.id = t.id)",
            },
        )

        # UPDATE statements with table aliases
        self.validate_all(
            "UPDATE employees e SET e.salary = e.salary * 1.1 WHERE e.department = 'IT'",
            read={
                "postgres": "UPDATE employees AS e SET e.salary = e.salary * 1.1 WHERE e.department = 'IT'",
            },
            write={
                "doris": "UPDATE employees e SET e.salary = e.salary * 1.1 WHERE e.department = 'IT'",
                "postgres": "UPDATE employees AS e SET e.salary = e.salary * 1.1 WHERE e.department = 'IT'",
            },
        )

        # UPDATE with multiple columns
        self.validate_all(
            "UPDATE accounts a SET a.balance = a.balance + 100, a.status_code = 'active' WHERE a.account_type = 'savings'",
            read={
                "postgres": "UPDATE accounts AS a SET a.balance = a.balance + 100, a.status_code = 'active' WHERE a.account_type = 'savings'",
            },
            write={
                "doris": "UPDATE accounts a SET a.balance = a.balance + 100, a.status_code = 'active' WHERE a.account_type = 'savings'",
                "postgres": "UPDATE accounts AS a SET a.balance = a.balance + 100, a.status_code = 'active' WHERE a.account_type = 'savings'",
            },
        )

        # UPDATE with multiple table references in subquery
        self.validate_all(
            "UPDATE prices p SET p.amount = p.amount * 0.9 WHERE p.product_id IN (SELECT pr.id FROM products AS pr JOIN categories AS c ON pr.category_id = c.id WHERE c.foo = 'Electronics')",
            read={
                "postgres": "UPDATE prices AS p SET p.amount = p.amount * 0.9 WHERE p.product_id IN (SELECT pr.id FROM products AS pr JOIN categories AS c ON pr.category_id = c.id WHERE c.foo = 'Electronics')",
            },
            write={
                "doris": "UPDATE prices p SET p.amount = p.amount * 0.9 WHERE p.product_id IN (SELECT pr.id FROM products AS pr JOIN categories AS c ON pr.category_id = c.id WHERE c.foo = 'Electronics')",
                "postgres": "UPDATE prices AS p SET p.amount = p.amount * 0.9 WHERE p.product_id IN (SELECT pr.id FROM products AS pr JOIN categories AS c ON pr.category_id = c.id WHERE c.foo = 'Electronics')",
            },
        )

    def test_rename_table(self):
        self.validate_all(
            "ALTER TABLE db.t1 RENAME TO db.t2",
            write={
                "snowflake": "ALTER TABLE db.t1 RENAME TO db.t2",
                "duckdb": "ALTER TABLE db.t1 RENAME TO t2",
                "doris": "ALTER TABLE db.t1 RENAME t2",
            },
        )

    def test_materialized_view_properties(self):
        # BUILD modes
        self.validate_identity("CREATE MATERIALIZED VIEW mv BUILD IMMEDIATE AS SELECT 1")
        self.validate_identity("CREATE MATERIALIZED VIEW mv BUILD DEFERRED AS SELECT 1")

        # REFRESH methods with triggers
        self.validate_identity("CREATE MATERIALIZED VIEW mv REFRESH COMPLETE ON MANUAL AS SELECT 1")
        self.validate_identity("CREATE MATERIALIZED VIEW mv REFRESH AUTO ON COMMIT AS SELECT 1")
        self.validate_identity(
            "CREATE MATERIALIZED VIEW mv REFRESH AUTO ON SCHEDULE EVERY 5 MINUTE STARTS '2025-01-01 00:00:00' AS SELECT 1"
        )

        # Combined BUILD and REFRESH
        self.validate_identity(
            "CREATE MATERIALIZED VIEW mv BUILD DEFERRED REFRESH AUTO ON SCHEDULE EVERY 10 MINUTE AS SELECT 1"
        )

    def test_refresh_materialized_view(self):
        prefix = "REFRESH MATERIALIZED VIEW db.mv"
        for clause in ("AUTO", "COMPLETE", "PARTITIONS(p1, `p-2`)"):
            sql = f"{prefix} {clause}"
            with self.subTest(clause=clause):
                self.validate_all(
                    sql,
                    write={"doris": sql, "starrocks": UnsupportedError, "trino": UnsupportedError},
                )

        self.validate_identity(f"{prefix} PARTITION p1", f"{prefix} PARTITIONS(p1)")
        self.validate_identity(f"{prefix} PARTITION (p1, p2)", f"{prefix} PARTITIONS(p1, p2)")
        self.validate_all(f"{prefix} AUTO", read={"trino": prefix})
        self.validate_identity("REFRESH TABLE db.t")
        for clause in (
            "",
            "PARTITIONS()",
            "PARTITION",
            "PARTITIONS p1",
            "PARTITIONS(p1,)",
            "AUTO COMPLETE",
        ):
            with self.subTest(clause=clause), self.assertRaises(ParseError):
                self.parse_one(f"{prefix} {clause}")

        for sql in (prefix, f"{prefix} WITH SYNC MODE", f"{prefix} FORCE"):
            with self.subTest(sql=sql), self.assertRaises(UnsupportedError):
                parse_one(sql, read="starrocks").sql("doris", unsupported_level=ErrorLevel.RAISE)

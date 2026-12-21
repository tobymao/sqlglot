from unittest import mock

from sqlglot import exp, parse_one
from sqlglot.dialects.dialect import Dialects
from sqlglot.errors import ErrorLevel, ParseError, UnsupportedError
from tests.dialects.test_dialect import Validator


class TestSpark(Validator):
    dialect = "spark"

    def test_predicate_precedence(self):
        for sql, grouped in (
            ("FALSE = TRUE < FALSE", "(FALSE = TRUE) < FALSE"),
            ("1 <> 2 < TRUE", "(1 <> 2) < TRUE"),
            ("1 < 2 == TRUE", "(1 < 2) == TRUE"),
            ("FALSE <=> TRUE < FALSE", "(FALSE <=> TRUE) < FALSE"),
            ("1 = 2 IN (FALSE)", "(1 = 2) IN (FALSE)"),
            ("1 == 2 NOT IN (TRUE)", "(1 == 2) NOT IN (TRUE)"),
            ("1 = 1 BETWEEN FALSE AND TRUE", "(1 = 1) BETWEEN FALSE AND TRUE"),
            ("FALSE BETWEEN 1 = 2 AND 1 < 3", "FALSE BETWEEN (1 = 2) AND (1 < 3)"),
            ("'a' = 'b' LIKE 'false'", "('a' = 'b') LIKE 'false'"),
            ("'true' NOT LIKE 1 = 2", "'true' NOT LIKE (1 = 2)"),
            ("1 = 2 RLIKE '^false$'", "(1 = 2) RLIKE '^false$'"),
        ):
            expected = self.parse_one(f"SELECT {grouped}")
            for dialect in ("spark2", "spark", "databricks"):
                with self.subTest(sql=sql, dialect=dialect):
                    self.assertEqual(parse_one(f"SELECT {sql}", read=dialect), expected)

        self.validate_identity("SELECT FALSE = (TRUE < FALSE)")
        self.validate_identity("SELECT 1 = 2 ILIKE 'FALSE'", "SELECT (1 = 2) ILIKE 'FALSE'")
        self.validate_identity(
            "SELECT LIKE('1', '1') = TRUE < TRUE", "SELECT (('1' LIKE '1') = TRUE) < TRUE"
        )
        self.validate_identity(
            "SELECT TRUE = ILIKE('a', 'A', '!')", "SELECT TRUE = ('a' ILIKE 'A' ESCAPE '!')"
        )

    def test_merge_schema_evolution(self):
        sql = (
            "MERGE WITH SCHEMA EVOLUTION INTO target AS t USING source AS s ON t.id = s.id "
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
        )
        self.validate_all(
            sql,
            read={"databricks": sql},
            write={
                "spark, version=4.0": sql,
                "spark, version=3.5": UnsupportedError,
                "databricks, version=15.2": sql,
                "databricks, version=15.1": UnsupportedError,
                "postgres": UnsupportedError,
            },
        )

    def test_trunc_unknown_format(self):
        sql = "TRUNC(CAST('2024-05-15' AS DATE), 'WW')"
        self.assertEqual(self.parse_one(sql).sql("spark", unsupported_level=ErrorLevel.RAISE), sql)

    def test_trunc_aliases(self):
        for fmt, unit in (("MM", "MONTH"), ("MON", "MONTH"), ("YY", "YEAR"), ("YYYY", "YEAR")):
            for dialect in ("spark2", "spark", "databricks"):
                for alias in (fmt, fmt.lower()):
                    with self.subTest(dialect=dialect, alias=alias):
                        expression = parse_one(f"TRUNC(DATE '2024-05-15', '{alias}')", read=dialect)
                        self.assertEqual(
                            expression.sql(dialect, unsupported_level=ErrorLevel.RAISE),
                            f"TRUNC(CAST('2024-05-15' AS DATE), '{fmt}')",
                        )
                        for target in ("oracle", "teradata"):
                            self.assertEqual(
                                expression.sql(target, unsupported_level=ErrorLevel.RAISE),
                                f"TRUNC(CAST('2024-05-15' AS DATE), '{unit}')",
                            )

    def test_create_table_options(self):
        sql = "CREATE TABLE t (a INT) USING PARQUET OPTIONS ('path'='s3://b/t')"
        dialects = ("spark2", "spark", "databricks")
        for key in ("path", "'path'", "`path`"):
            for separator in ("=", ""):
                with self.subTest(key=key, separator=separator):
                    self.validate_all(
                        sql,
                        read=dict.fromkeys(
                            dialects,
                            f"CREATE TABLE t (a INT) USING parquet OPTIONS ({key} {separator} 's3://b/t')",
                        ),
                    )
        self.validate_all(sql, write={**dict.fromkeys(dialects, sql), "hive": UnsupportedError})
        expression = self.validate_identity(sql)
        self.assertIsInstance(expression, exp.Create)
        options = expression.find(exp.OptionsProperty)
        self.assertIsNotNone(options)
        self.assertEqual(
            options.expressions,
            [exp.Property(this=exp.Literal.string("path"), value=exp.Literal.string("s3://b/t"))],
        )

        self.validate_identity(
            "CREATE TABLE t (a INT) USING CSV "
            "OPTIONS (header = TRUE, maxColumns = 10, sep = '|') "
            "TBLPROPERTIES ('purpose' = 'test')",
            "CREATE TABLE t (a INT) USING CSV "
            "OPTIONS ('header'=TRUE, 'maxColumns'=10, 'sep'='|') "
            "TBLPROPERTIES ('purpose'='test')",
        )
        self.validate_identity(
            "CREATE TABLE t USING PARQUET "
            "OPTIONS ('parquet.bloom.filter.enabled'='true') AS SELECT 1 AS a"
        )
        self.validate_all(
            "CREATE TABLE t (a INT) USING CSV "
            "OPTIONS ('header'=TRUE, 'maxColumns'=10, 'sep'='|') "
            "TBLPROPERTIES ('options'='v')",
            read=dict.fromkeys(
                dialects,
                "CREATE TABLE t (a INT) USING CSV "
                "OPTIONS ('header' TRUE, maxColumns 10, 'sep' '|') "
                "TBLPROPERTIES (options='v')",
            ),
        )
        self.validate_all(
            "CREATE TABLE t (a INT) USING PARQUET TBLPROPERTIES ('options'='v')",
            read=dict.fromkeys(
                dialects,
                "CREATE TABLE t (a INT) USING PARQUET TBLPROPERTIES (options='v')",
            ),
        )

    def test_string_escapes(self):
        self.validate_identity(r"'\U0001F600'", "'\U0001f600'")
        self.validate_identity(r"r'\u0041\101\z'", r"'\\u0041\\101\\z'")
        self.validate_all("'U0001F600'", read={"spark2": r"'\U0001F600'"})

    def test_ddl(self):
        self.validate_identity("DAYOFWEEK(TO_DATE(x))")
        self.validate_identity("DAYOFMONTH(TO_DATE(x))")
        self.validate_identity("DAYOFYEAR(TO_DATE(x))")
        self.validate_identity("WEEKOFYEAR(TO_DATE(x))")
        self.validate_identity("SELECT MODE(category)")
        self.validate_identity("SELECT MODE(price, TRUE) AS deterministic_mode FROM products")
        self.validate_identity("SELECT MODE() WITHIN GROUP (ORDER BY status) FROM orders")
        self.validate_identity("DROP NAMESPACE my_catalog.my_namespace")
        self.validate_identity("CREATE NAMESPACE my_catalog.my_namespace")
        self.validate_identity("INSERT OVERWRITE TABLE db1.tb1 TABLE db2.tb2")
        self.validate_identity("CREATE TABLE foo AS WITH t AS (SELECT 1 AS col) SELECT col FROM t")
        self.validate_identity("CREATE TEMPORARY VIEW test AS SELECT 1")
        self.validate_identity("CREATE TABLE foo (col VARCHAR(50))")
        self.validate_identity("CREATE TABLE foo (col STRUCT<struct_col_a: VARCHAR((50))>)")
        self.validate_identity("CREATE TABLE foo (col STRING) CLUSTERED BY (col) INTO 10 BUCKETS")
        self.validate_identity(
            "CREATE TABLE foo (col STRING) CLUSTERED BY (col) SORTED BY (col) INTO 10 BUCKETS"
        )
        self.validate_identity("TRUNCATE TABLE t1 PARTITION(age = 10, name = 'test', address)")
        self.validate_identity(
            "CREATE FUNCTION f(col STRING) RETURNS STRING DETERMINISTIC RETURN col"
        )
        self.validate_identity(
            "CREATE FUNCTION f(col STRING) RETURNS STRING NOT DETERMINISTIC RETURN col"
        )

        self.validate_all(
            "CREATE TABLE t (a INT, b STRING, UNIQUE (a))",
            write={
                "databricks": "CREATE TABLE t (a INT, b STRING)",
                "hive": "CREATE TABLE t (a INT, b STRING)",
                "materialize": "CREATE TABLE t (a INT, b TEXT)",
                "spark": "CREATE TABLE t (a INT, b STRING)",
                "spark2": "CREATE TABLE t (a INT, b STRING)",
                "duckdb": "CREATE TABLE t (a INT, b TEXT, UNIQUE (a))",
            },
        )
        self.validate_all(
            "CREATE TABLE db.example_table (col_a struct<struct_col_a:int, struct_col_b:string>)",
            write={
                "duckdb": "CREATE TABLE db.example_table (col_a STRUCT(struct_col_a INT, struct_col_b TEXT))",
                "presto": "CREATE TABLE db.example_table (col_a ROW(struct_col_a INTEGER, struct_col_b VARCHAR))",
                "hive": "CREATE TABLE db.example_table (col_a STRUCT<struct_col_a: INT, struct_col_b: STRING>)",
                "spark": "CREATE TABLE db.example_table (col_a STRUCT<struct_col_a: INT, struct_col_b: STRING>)",
            },
        )
        self.validate_all(
            "CREATE TABLE db.example_table (col_a struct<struct_col_a:int, struct_col_b:struct<nested_col_a:string, nested_col_b:string>>)",
            write={
                "bigquery": "CREATE TABLE db.example_table (col_a STRUCT<struct_col_a INT64, struct_col_b STRUCT<nested_col_a STRING, nested_col_b STRING>>)",
                "duckdb": "CREATE TABLE db.example_table (col_a STRUCT(struct_col_a INT, struct_col_b STRUCT(nested_col_a TEXT, nested_col_b TEXT)))",
                "presto": "CREATE TABLE db.example_table (col_a ROW(struct_col_a INTEGER, struct_col_b ROW(nested_col_a VARCHAR, nested_col_b VARCHAR)))",
                "hive": "CREATE TABLE db.example_table (col_a STRUCT<struct_col_a: INT, struct_col_b: STRUCT<nested_col_a: STRING, nested_col_b: STRING>>)",
                "spark": "CREATE TABLE db.example_table (col_a STRUCT<struct_col_a: INT, struct_col_b: STRUCT<nested_col_a: STRING, nested_col_b: STRING>>)",
            },
        )
        self.validate_all(
            "CREATE TABLE db.example_table (col_a array<int>, col_b array<array<int>>)",
            write={
                "bigquery": "CREATE TABLE db.example_table (col_a ARRAY<INT64>, col_b ARRAY<ARRAY<INT64>>)",
                "duckdb": "CREATE TABLE db.example_table (col_a INT[], col_b INT[][])",
                "presto": "CREATE TABLE db.example_table (col_a ARRAY(INTEGER), col_b ARRAY(ARRAY(INTEGER)))",
                "hive": "CREATE TABLE db.example_table (col_a ARRAY<INT>, col_b ARRAY<ARRAY<INT>>)",
                "spark": "CREATE TABLE db.example_table (col_a ARRAY<INT>, col_b ARRAY<ARRAY<INT>>)",
                "snowflake": "CREATE TABLE db.example_table (col_a ARRAY(INT), col_b ARRAY(ARRAY(INT)))",
            },
        )
        self.validate_all(
            "CREATE TABLE x USING ICEBERG PARTITIONED BY (MONTHS(y)) LOCATION 's3://z'",
            write={
                "duckdb": "CREATE TABLE x",
                "presto": "CREATE TABLE x WITH (format='ICEBERG', PARTITIONED_BY=ARRAY['MONTHS(y)'])",
                "hive": "CREATE TABLE x STORED AS ICEBERG PARTITIONED BY (MONTHS(y)) LOCATION 's3://z'",
                "spark": "CREATE TABLE x USING ICEBERG PARTITIONED BY (MONTHS(y)) LOCATION 's3://z'",
            },
        )
        self.validate_all(
            "CREATE TABLE test STORED AS PARQUET AS SELECT 1",
            write={
                "duckdb": "CREATE TABLE test AS SELECT 1",
                "presto": "CREATE TABLE test WITH (format='PARQUET') AS SELECT 1",
                "trino": "CREATE TABLE test WITH (format='PARQUET') AS SELECT 1",
                "athena": "CREATE TABLE test WITH (format='PARQUET') AS SELECT 1",  # note: lowercase format property is important for Athena
                "hive": "CREATE TABLE test STORED AS PARQUET AS SELECT 1",
                "spark": "CREATE TABLE test STORED AS PARQUET AS SELECT 1",
            },
        )
        self.validate_all(
            """CREATE TABLE blah (col_a INT) COMMENT "Test comment: blah" PARTITIONED BY (date STRING) USING ICEBERG TBLPROPERTIES('x' = '1')""",
            write={
                "duckdb": """CREATE TABLE blah (
  col_a INT
)""",  # Partition columns should exist in table
                "presto": """CREATE TABLE blah (
  col_a INTEGER,
  date VARCHAR
)
COMMENT 'Test comment: blah'
WITH (
  PARTITIONED_BY=ARRAY['date'],
  format='ICEBERG',
  x='1'
)""",
                "hive": """CREATE TABLE blah (
  col_a INT
)
COMMENT 'Test comment: blah'
PARTITIONED BY (
  date STRING
)
STORED AS ICEBERG
TBLPROPERTIES (
  'x'='1'
)""",
                "spark": """CREATE TABLE blah (
  col_a INT,
  date STRING
)
COMMENT 'Test comment: blah'
PARTITIONED BY (
  date
)
USING ICEBERG
TBLPROPERTIES (
  'x'='1'
)""",
            },
            pretty=True,
        )

        self.validate_all(
            "CACHE TABLE testCache OPTIONS ('storageLevel' 'DISK_ONLY') SELECT * FROM testData",
            write={
                "spark": "CACHE TABLE testCache OPTIONS('storageLevel' = 'DISK_ONLY') AS SELECT * FROM testData"
            },
        )
        self.validate_all(
            "ALTER TABLE StudentInfo ADD COLUMNS (LastName STRING, DOB TIMESTAMP)",
            write={
                "spark": "ALTER TABLE StudentInfo ADD COLUMNS (LastName STRING, DOB TIMESTAMP)",
            },
        )
        self.validate_identity(
            "ALTER TABLE t ADD COLUMNS (a.b INT COMMENT 'x' AFTER c, d.e.f STRING)"
        )
        for sql, expected in (
            ("ALTER TABLE t DROP COLUMN a", None),
            ("ALTER TABLE t DROP COLUMN IF EXISTS a.b", None),
            ("ALTER TABLE t DROP COLUMNS (a, b.c)", None),
            ("ALTER TABLE t DROP COLUMNS (from)", None),
            ("ALTER TABLE t DROP COLUMNS IF EXISTS (a, b.c)", None),
            ("ALTER TABLE t DROP COLUMNS a, b", "ALTER TABLE t DROP COLUMNS (a, b)"),
        ):
            with self.subTest(sql):
                # A Command would round-trip too, so check that a real AST is built
                ast = self.validate_identity(sql, expected)
                self.assertIsInstance(ast, exp.Alter)
                self.assertIsInstance(ast.args["actions"][0], exp.Drop)

        for sql, expected in (
            ("ALTER TABLE t REPLACE COLUMNS (a INT COMMENT 'c', b STRING)", None),
            ("ALTER TABLE t REPLACE COLUMNS (from INT)", None),
            (
                "ALTER TABLE t REPLACE COLUMNS a INT, b STRING",
                "ALTER TABLE t REPLACE COLUMNS (a INT, b STRING)",
            ),
        ):
            with self.subTest(sql):
                ast = self.validate_identity(sql, expected)
                self.assertIsInstance(ast, exp.Alter)
                self.assertIsInstance(ast.args["actions"][0], exp.ReplaceColumns)

        # An empty column list is not valid, but it must not raise
        for sql in ("ALTER TABLE t REPLACE COLUMNS", "ALTER TABLE t REPLACE COLUMNS ()"):
            with self.subTest(sql):
                self.assertIsInstance(
                    self.validate_identity(sql, check_command_warning=True), exp.Command
                )
        self.validate_all(
            "ALTER TABLE db.example ALTER COLUMN col_a TYPE BIGINT",
            write={
                "spark": "ALTER TABLE db.example ALTER COLUMN col_a TYPE BIGINT",
                "hive": "ALTER TABLE db.example CHANGE COLUMN col_a col_a BIGINT",
            },
        )
        self.validate_all(
            "ALTER TABLE db.example CHANGE COLUMN col_a col_a BIGINT",
            write={
                "spark": "ALTER TABLE db.example ALTER COLUMN col_a TYPE BIGINT",
                "hive": "ALTER TABLE db.example CHANGE COLUMN col_a col_a BIGINT",
            },
        )
        self.validate_all(
            "ALTER TABLE db.example RENAME COLUMN col_a TO col_b",
            write={
                "spark": "ALTER TABLE db.example RENAME COLUMN col_a TO col_b",
                "hive": UnsupportedError,
            },
        )
        self.validate_all(
            "ALTER TABLE StudentInfo DROP COLUMNS (LastName, DOB)",
            write={
                "spark": "ALTER TABLE StudentInfo DROP COLUMNS (LastName, DOB)",
            },
        )
        self.validate_identity("ALTER VIEW StudentInfoView AS SELECT * FROM StudentInfo")
        self.validate_identity("ALTER VIEW StudentInfoView AS SELECT LastName FROM StudentInfo")
        self.validate_identity("ALTER VIEW StudentInfoView RENAME TO StudentInfoViewRenamed")
        self.validate_identity(
            "ALTER VIEW StudentInfoView SET TBLPROPERTIES ('key1'='val1', 'key2'='val2')"
        )
        self.validate_identity(
            "ALTER VIEW StudentInfoView UNSET TBLPROPERTIES ('key1', 'key2')",
            check_command_warning=True,
        )

    def test_to_date(self):
        self.validate_all(
            "TO_DATE(x, 'yyyy-MM-dd')",
            write={
                "duckdb": "TRY_CAST(x AS DATE)",
                "hive": "TO_DATE(x)",
                "presto": "CAST(CAST(x AS TIMESTAMP) AS DATE)",
                "spark": "TO_DATE(x)",
                "snowflake": "TRY_TO_DATE(x, 'yyyy-mm-DD')",
                "databricks": "TO_DATE(x)",
            },
        )
        self.validate_all(
            "TO_DATE(x, 'yyyy')",
            write={
                "duckdb": "CAST(CAST(TRY_STRPTIME(x, '%Y') AS TIMESTAMP) AS DATE)",
                "hive": "TO_DATE(x, 'yyyy')",
                "presto": "CAST(DATE_PARSE(x, '%Y') AS DATE)",
                "spark": "TO_DATE(x, 'yyyy')",
                "snowflake": "TRY_TO_DATE(x, 'yyyy')",
                "databricks": "TO_DATE(x, 'yyyy')",
            },
        )

    @mock.patch("sqlglot.generator.logger")
    def test_hint(self, logger):
        self.validate_all(
            "SELECT /*+ COALESCE(3) */ * FROM x",
            write={
                "spark": "SELECT /*+ COALESCE(3) */ * FROM x",
                "bigquery": "SELECT * FROM x",
            },
        )
        self.validate_all(
            "SELECT /*+ COALESCE(3), REPARTITION(1) */ * FROM x",
            write={
                "spark": "SELECT /*+ COALESCE(3), REPARTITION(1) */ * FROM x",
                "bigquery": "SELECT * FROM x",
            },
        )
        self.validate_all(
            "SELECT /*+ BROADCAST(table) */ cola FROM table",
            write={
                "spark": "SELECT /*+ BROADCAST(table) */ cola FROM table",
                "bigquery": "SELECT cola FROM table",
            },
        )
        self.validate_all(
            "SELECT /*+ BROADCASTJOIN(table) */ cola FROM table",
            write={
                "spark": "SELECT /*+ BROADCASTJOIN(table) */ cola FROM table",
                "bigquery": "SELECT cola FROM table",
            },
        )
        self.validate_all(
            "SELECT /*+ MAPJOIN(table) */ cola FROM table",
            write={
                "spark": "SELECT /*+ MAPJOIN(table) */ cola FROM table",
                "bigquery": "SELECT cola FROM table",
            },
        )
        self.validate_all(
            "SELECT /*+ MERGE(table) */ cola FROM table",
            write={
                "spark": "SELECT /*+ MERGE(table) */ cola FROM table",
                "bigquery": "SELECT cola FROM table",
            },
        )
        self.validate_all(
            "SELECT /*+ SHUFFLEMERGE(table) */ cola FROM table",
            write={
                "spark": "SELECT /*+ SHUFFLEMERGE(table) */ cola FROM table",
                "bigquery": "SELECT cola FROM table",
            },
        )
        self.validate_all(
            "SELECT /*+ MERGEJOIN(table) */ cola FROM table",
            write={
                "spark": "SELECT /*+ MERGEJOIN(table) */ cola FROM table",
                "bigquery": "SELECT cola FROM table",
            },
        )
        self.validate_all(
            "SELECT /*+ SHUFFLE_HASH(table) */ cola FROM table",
            write={
                "spark": "SELECT /*+ SHUFFLE_HASH(table) */ cola FROM table",
                "bigquery": "SELECT cola FROM table",
            },
        )
        self.validate_all(
            "SELECT /*+ SHUFFLE_REPLICATE_NL(table) */ cola FROM table",
            write={
                "spark": "SELECT /*+ SHUFFLE_REPLICATE_NL(table) */ cola FROM table",
                "bigquery": "SELECT cola FROM table",
            },
        )

    def test_spark(self):
        self.validate_identity("SELECT -+2147483648, -(+2147483648)")

        # COLLATE on CHAR/VARCHAR should be preserved when the type is rewritten to STRING
        self.validate_identity(
            "SELECT CAST('a' AS CHAR(10) COLLATE UTF8_BINARY)",
            "SELECT CAST('a' AS STRING COLLATE UTF8_BINARY)",
        )
        self.validate_identity(
            "SELECT CAST('a' AS VARCHAR(10) COLLATE UTF8_BINARY)",
            "SELECT CAST('a' AS STRING COLLATE UTF8_BINARY)",
        )
        self.validate_all(
            "SELECT CAST('a' AS STRING COLLATE foo)",
            read={"postgres": "SELECT CAST('a' AS VARCHAR COLLATE foo)"},
        )

        self.assertEqual(
            parse_one("REFRESH TABLE t", read="spark").assert_is(exp.Refresh).sql(dialect="spark"),
            "REFRESH TABLE t",
        )

        self.validate_all(
            "CONCAT_WS(' ', NULL, 'Smith')",
            write={
                "duckdb": "CONCAT_WS(' ', NULL, 'Smith')",
                "spark": "CONCAT_WS(' ', NULL, 'Smith')",
                "hive": "CONCAT_WS(' ', NULL, 'Smith')",
            },
        )

        # Spark TRUNC is date-only, should parse to DateTrunc (not numeric Trunc)
        self.validate_identity("TRUNC(date_col, 'MM')").assert_is(exp.DateTrunc)

        # Numeric TRUNC from other dialects - Spark has no native support, uses CAST to BIGINT
        self.validate_all(
            "CAST(3.14159 AS BIGINT)",
            read={"postgres": "TRUNC(3.14159, 2)"},
        )

        self.validate_identity("SELECT APPROX_TOP_K_ACCUMULATE(col, 10)")
        self.validate_identity("SELECT APPROX_TOP_K_ACCUMULATE(col)")
        self.validate_identity("SELECT BITMAP_BIT_POSITION(10)")
        self.validate_identity("SELECT BITMAP_CONSTRUCT_AGG(value)")
        self.validate_identity("ALTER TABLE foo ADD PARTITION(event = 'click')")
        self.validate_identity("ALTER TABLE foo ADD IF NOT EXISTS PARTITION(event = 'click')")
        self.validate_identity("IF(cond, foo AS bar, bla AS baz)")
        self.validate_identity("any_value(col, true)", "ANY_VALUE(col) IGNORE NULLS")
        self.validate_identity("first(col, true)", "FIRST(col) IGNORE NULLS")
        self.validate_identity("first_value(col, true)", "FIRST_VALUE(col) IGNORE NULLS")
        self.validate_identity("last(col, true)", "LAST(col) IGNORE NULLS")
        self.validate_identity("last_value(col, true)", "LAST_VALUE(col) IGNORE NULLS")
        # A window nested in another window's aggregate keeps its own IGNORE | RESPECT NULLS
        for null_treatment in ("IGNORE NULLS", "RESPECT NULLS"):
            self.validate_identity(
                f"SELECT SUM(LAST_VALUE(x) {null_treatment} OVER (ORDER BY d)) OVER () FROM t"
            )
            self.validate_identity(
                f"SELECT SUM(LAST_VALUE(x {null_treatment}) OVER (ORDER BY d)) OVER () FROM t",
                f"SELECT SUM(LAST_VALUE(x) {null_treatment} OVER (ORDER BY d)) OVER () FROM t",
            )
        self.validate_identity("DESCRIBE EXTENDED db.tbl")
        self.validate_identity("SELECT * FROM test TABLESAMPLE (50 PERCENT)")
        self.validate_identity("SELECT * FROM test TABLESAMPLE (5 ROWS)")
        self.validate_identity("SELECT * FROM test TABLESAMPLE (BUCKET 4 OUT OF 10)")
        self.validate_identity("REFRESH 'hdfs://path/to/table'")
        self.validate_identity("REFRESH TABLE tempDB.view1")
        self.validate_identity("SELECT CASE WHEN a = NULL THEN 1 ELSE 2 END")
        self.validate_identity("SELECT * FROM t1 SEMI JOIN t2 ON t1.x = t2.x")
        self.validate_identity("SELECT TRANSFORM(ARRAY(1, 2, 3), x -> x + 1)")
        self.validate_identity("SELECT TRANSFORM(ARRAY(1, 2, 3), (x, i) -> x + i)")
        self.validate_identity(
            "SELECT TRANSFORM(ARRAY(1), o -> o + outer) FROM (SELECT 3 AS outer)"
        )
        self.validate_identity("SELECT TRANSFORM(ARRAY(1), outer -> outer + 1)")
        self.validate_identity("SELECT TRANSFORM(ARRAY(1), inner -> inner + 1)")
        self.validate_identity("SELECT TRANSFORM(ARRAY(1), cross -> cross + 1)")
        self.validate_identity(
            "SELECT outer, inner, cross FROM (SELECT 1 AS outer, 2 AS inner, 3 AS cross) AS t CROSS JOIN u INNER JOIN v ON outer = inner LEFT OUTER JOIN w ON inner = cross"
        )
        self.validate_identity("REFRESH TABLE a.b.c")
        self.validate_identity("REFRESH FUNCTION db.func1", check_command_warning=True)
        self.validate_identity("INTERVAL '-86' DAYS")
        self.validate_identity("TRIM('    SparkSQL   ')")
        self.validate_identity("TRIM(BOTH 'SL' FROM 'SSparkSQLS')")
        self.validate_identity("TRIM(LEADING 'SL' FROM 'SSparkSQLS')")
        self.validate_identity("TRIM(TRAILING 'SL' FROM 'SSparkSQLS')")
        self.validate_identity("SPLIT(str, pattern, lim)")
        self.validate_identity(
            "SELECT * FROM t1, t2",
            "SELECT * FROM t1 CROSS JOIN t2",
        )
        self.validate_identity(
            "SELECT 1 limit",
            "SELECT 1 AS limit",
        )
        self.validate_identity(
            "SELECT 1 offset",
            "SELECT 1 AS offset",
        )
        self.validate_identity(
            "SELECT UNIX_TIMESTAMP()",
            "SELECT UNIX_TIMESTAMP(CURRENT_TIMESTAMP())",
        )
        self.validate_identity(
            "SELECT CAST('2023-01-01' AS TIMESTAMP) + INTERVAL 23 HOUR + 59 MINUTE + 59 SECONDS",
            "SELECT CAST('2023-01-01' AS TIMESTAMP) + INTERVAL '23' HOUR + INTERVAL '59' MINUTE + INTERVAL '59' SECONDS",
        )
        self.validate_identity(
            "SELECT CAST('2023-01-01' AS TIMESTAMP) + INTERVAL '23' HOUR + '59' MINUTE + '59' SECONDS",
            "SELECT CAST('2023-01-01' AS TIMESTAMP) + INTERVAL '23' HOUR + INTERVAL '59' MINUTE + INTERVAL '59' SECONDS",
        )
        self.validate_identity(
            "SELECT INTERVAL '5' HOURS '30' MINUTES '5' SECONDS '6' MILLISECONDS '7' MICROSECONDS",
            "SELECT INTERVAL '5' HOURS + INTERVAL '30' MINUTES + INTERVAL '5' SECONDS + INTERVAL '6' MILLISECONDS + INTERVAL '7' MICROSECONDS",
        )
        self.validate_identity(
            "SELECT INTERVAL 5 HOURS 30 MINUTES 5 SECONDS 6 MILLISECONDS 7 MICROSECONDS",
            "SELECT INTERVAL '5' HOURS + INTERVAL '30' MINUTES + INTERVAL '5' SECONDS + INTERVAL '6' MILLISECONDS + INTERVAL '7' MICROSECONDS",
        )
        self.validate_identity(
            "SELECT REGEXP_REPLACE('100-200', r'([^0-9])', '')",
            "SELECT REGEXP_REPLACE('100-200', '([^0-9])', '')",
        )
        self.validate_identity(
            "SELECT REGEXP_REPLACE('100-200', R'([^0-9])', '')",
            "SELECT REGEXP_REPLACE('100-200', '([^0-9])', '')",
        )
        self.validate_identity(
            "SELECT STR_TO_MAP('a:1,b:2,c:3')",
            "SELECT STR_TO_MAP('a:1,b:2,c:3', ',', ':')",
        )

        self.validate_all(
            "SELECT * FROM parquet.`name.parquet`",
            read={
                "duckdb": "SELECT * FROM READ_PARQUET('name.parquet')",
                "spark": "SELECT * FROM parquet.`name.parquet`",
            },
        )
        self.validate_all(
            "SELECT TO_JSON(STRUCT('blah' AS x)) AS y",
            write={
                "presto": "SELECT JSON_FORMAT(CAST(CAST(ROW('blah') AS ROW(x VARCHAR)) AS JSON)) AS y",
                "spark": "SELECT TO_JSON(STRUCT('blah' AS x)) AS y",
                "trino": "SELECT JSON_FORMAT(CAST(CAST(ROW('blah') AS ROW(x VARCHAR)) AS JSON)) AS y",
            },
        )
        self.validate_all(
            "SELECT TRY_ELEMENT_AT(ARRAY(1, 2, 3), 2)",
            read={
                "databricks": "SELECT TRY_ELEMENT_AT(ARRAY(1, 2, 3), 2)",
                "presto": "SELECT ELEMENT_AT(ARRAY[1, 2, 3], 2)",
            },
            write={
                "databricks": "SELECT TRY_ELEMENT_AT(ARRAY(1, 2, 3), 2)",
                "spark": "SELECT TRY_ELEMENT_AT(ARRAY(1, 2, 3), 2)",
                "duckdb": "SELECT [1, 2, 3][2]",
                "duckdb, version=1.1.0": "SELECT ([1, 2, 3])[2]",
                "presto": "SELECT ELEMENT_AT(ARRAY[1, 2, 3], 2)",
            },
        )

        self.validate_all(
            "SELECT ELEMENT_AT(ARRAY(1, 2, 3), 1)",
            read={
                "spark2": "SELECT ELEMENT_AT(ARRAY(1, 2, 3), 1)",
                "spark": "SELECT ELEMENT_AT(ARRAY(1, 2, 3), 1)",
                "databricks": "SELECT ELEMENT_AT(ARRAY(1, 2, 3), 1)",
            },
            write={
                "spark2": "SELECT ELEMENT_AT(ARRAY(1, 2, 3), 1)",
                "databricks": "SELECT ELEMENT_AT(ARRAY(1, 2, 3), 1)",
            },
        )

        self.validate_all(
            "SELECT h.id, amount FROM hourlycostagg h LATERAL VIEW inline(h.costs) c",
            write={
                "duckdb": "SELECT h.id, amount FROM hourlycostagg AS h CROSS JOIN LATERAL (SELECT UNNEST(h.costs, max_depth => 2)) AS c",
            },
        )
        self.validate_all(
            "SELECT h.id, amount FROM hourlycostagg h LATERAL VIEW inline(h.adjustments) as type, val, curr",
            write={
                "duckdb": "SELECT h.id, amount FROM hourlycostagg AS h CROSS JOIN LATERAL (SELECT UNNEST(h.adjustments, max_depth => 2)) AS _u_0(type, val, curr)",
            },
        )
        self.validate_all(
            """
            WITH hourlycostagg AS (
                SELECT
                    101 AS id,
                    ARRAY(
                        STRUCT(10.0 AS amount, 'USD' AS currency),
                        STRUCT(20.0 AS amount, 'EUR' AS currency)
                    ) AS costs,
                    ARRAY(
                        STRUCT('tax' AS type, 0.15 AS val, 'EUR' AS currency),
                        STRUCT('fee' AS type, 5.00 AS val, 'EUR' AS currency)
                    ) AS adjustments,
                    ARRAY(
                        STRUCT(
                            12.0 AS length,
                            STRUCT('A' AS tag, 98.5 AS score) AS details
                        ),
                        STRUCT(
                            23.0 AS length,
                            STRUCT('B' AS tag, 99.5 AS score) AS details
                        )
                    ) AS info
            )
            SELECT
                h.id,
                amount,
                currency,
                type,
                val,
                leng
            FROM hourlycostagg h
            LATERAL VIEW inline(h.costs) c
            LATERAL VIEW inline(h.adjustments) as type, val, curr
            LATERAL VIEW inline(h.info) exploded as leng, det
            """,
            write={
                "duckdb": "WITH hourlycostagg AS (SELECT 101 AS id, [{'amount': 10.0, 'currency': 'USD'}, {'amount': 20.0, 'currency': 'EUR'}] AS costs, [{'type': 'tax', 'val': 0.15, 'currency': 'EUR'}, {'type': 'fee', 'val': 5.00, 'currency': 'EUR'}] AS adjustments, [{'length': 12.0, 'details': {'tag': 'A', 'score': 98.5}}, {'length': 23.0, 'details': {'tag': 'B', 'score': 99.5}}] AS info) SELECT h.id, amount, currency, type, val, leng FROM hourlycostagg AS h CROSS JOIN LATERAL (SELECT UNNEST(h.costs, max_depth => 2)) AS c CROSS JOIN LATERAL (SELECT UNNEST(h.adjustments, max_depth => 2)) AS _u_1(type, val, curr) CROSS JOIN LATERAL (SELECT UNNEST(h.info, max_depth => 2)) AS exploded(leng, det)",
            },
        )
        self.validate_all(
            "SELECT id_column, name, age FROM test_table LATERAL VIEW INLINE(struc_column) explode_view AS name, age",
            write={
                "presto": "SELECT id_column, name, age FROM test_table CROSS JOIN UNNEST(struc_column) AS explode_view(name, age)",
                "spark": "SELECT id_column, name, age FROM test_table LATERAL VIEW INLINE(struc_column) explode_view AS name, age",
                "duckdb": "SELECT id_column, name, age FROM test_table CROSS JOIN LATERAL (SELECT UNNEST(struc_column, max_depth => 2)) AS explode_view(name, age)",
            },
        )
        self.validate_all(
            "SELECT ARRAY_AGG(x) FILTER (WHERE x = 5) FROM (SELECT 1 UNION ALL SELECT NULL) AS t(x)",
            write={
                "duckdb": "SELECT ARRAY_AGG(x) FILTER(WHERE x = 5 AND NOT x IS NULL) FROM (SELECT 1 UNION ALL SELECT NULL) AS t(x)",
                "spark": "SELECT COLLECT_LIST(x) FILTER(WHERE x = 5) FROM (SELECT 1 UNION ALL SELECT NULL) AS t(x)",
            },
        )
        self.validate_all(
            "SELECT ARRAY_AGG(1)",
            write={
                "duckdb": "SELECT ARRAY_AGG(1)",
                "spark": "SELECT COLLECT_LIST(1)",
            },
        )
        self.validate_all(
            "SELECT ARRAY_AGG(DISTINCT STRUCT('a'))",
            write={
                "duckdb": "SELECT ARRAY_AGG(DISTINCT {'col1': 'a'})",
                "spark": "SELECT COLLECT_LIST(DISTINCT STRUCT('a' AS col1))",
            },
        )
        self.validate_all(
            "SELECT DATE_FORMAT(DATE '2020-01-01', 'EEEE') AS weekday",
            write={
                "presto": "SELECT DATE_FORMAT(CAST(CAST('2020-01-01' AS DATE) AS TIMESTAMP), '%W') AS weekday",
                "spark": "SELECT DATE_FORMAT(CAST('2020-01-01' AS DATE), 'EEEE') AS weekday",
            },
        )
        self.validate_all(
            "SELECT TRY_ELEMENT_AT(MAP(1, 'a', 2, 'b'), 2)",
            read={
                "databricks": "SELECT TRY_ELEMENT_AT(MAP(1, 'a', 2, 'b'), 2)",
            },
            write={
                "databricks": "SELECT TRY_ELEMENT_AT(MAP(1, 'a', 2, 'b'), 2)",
                "duckdb": "SELECT MAP([1, 2], ['a', 'b'])[2]",
                "duckdb, version=1.1.0": "SELECT (MAP([1, 2], ['a', 'b'])[2])[1]",
                "spark": "SELECT TRY_ELEMENT_AT(MAP(1, 'a', 2, 'b'), 2)",
            },
        )
        self.validate_all(
            "SELECT SPLIT('123|789', '\\\\|')",
            read={
                "duckdb": "SELECT STR_SPLIT_REGEX('123|789', '\\|')",
                "presto": "SELECT REGEXP_SPLIT('123|789', '\\|')",
            },
            write={
                "duckdb": "SELECT STR_SPLIT_REGEX('123|789', '\\|')",
                "presto": "SELECT REGEXP_SPLIT('123|789', '\\|')",
                "spark": "SELECT SPLIT('123|789', '\\\\|')",
            },
        )
        self.validate_all(
            "WITH tbl AS (SELECT 1 AS id, 'eggy' AS name UNION ALL SELECT NULL AS id, 'jake' AS name) SELECT COUNT(DISTINCT id, name) AS cnt FROM tbl",
            write={
                "clickhouse": "WITH tbl AS (SELECT 1 AS id, 'eggy' AS name UNION ALL SELECT NULL AS id, 'jake' AS name) SELECT COUNT(DISTINCT id, name) AS cnt FROM tbl",
                "databricks": "WITH tbl AS (SELECT 1 AS id, 'eggy' AS name UNION ALL SELECT NULL AS id, 'jake' AS name) SELECT COUNT(DISTINCT id, name) AS cnt FROM tbl",
                "doris": "WITH tbl AS (SELECT 1 AS id, 'eggy' AS `name` UNION ALL SELECT NULL AS id, 'jake' AS `name`) SELECT COUNT(DISTINCT id, `name`) AS cnt FROM tbl",
                "duckdb": "WITH tbl AS (SELECT 1 AS id, 'eggy' AS name UNION ALL SELECT NULL AS id, 'jake' AS name) SELECT COUNT(DISTINCT CASE WHEN id IS NULL THEN NULL WHEN name IS NULL THEN NULL ELSE (id, name) END) AS cnt FROM tbl",
                "hive": "WITH tbl AS (SELECT 1 AS id, 'eggy' AS name UNION ALL SELECT NULL AS id, 'jake' AS name) SELECT COUNT(DISTINCT id, name) AS cnt FROM tbl",
                "mysql": "WITH tbl AS (SELECT 1 AS id, 'eggy' AS name UNION ALL SELECT NULL AS id, 'jake' AS name) SELECT COUNT(DISTINCT id, name) AS cnt FROM tbl",
                "postgres": "WITH tbl AS (SELECT 1 AS id, 'eggy' AS name UNION ALL SELECT NULL AS id, 'jake' AS name) SELECT COUNT(DISTINCT CASE WHEN id IS NULL THEN NULL WHEN name IS NULL THEN NULL ELSE (id, name) END) AS cnt FROM tbl",
                "presto": "WITH tbl AS (SELECT 1 AS id, 'eggy' AS name UNION ALL SELECT NULL AS id, 'jake' AS name) SELECT COUNT(DISTINCT CASE WHEN id IS NULL THEN NULL WHEN name IS NULL THEN NULL ELSE (id, name) END) AS cnt FROM tbl",
                "snowflake": "WITH tbl AS (SELECT 1 AS id, 'eggy' AS name UNION ALL SELECT NULL AS id, 'jake' AS name) SELECT COUNT(DISTINCT id, name) AS cnt FROM tbl",
                "spark": "WITH tbl AS (SELECT 1 AS id, 'eggy' AS name UNION ALL SELECT NULL AS id, 'jake' AS name) SELECT COUNT(DISTINCT id, name) AS cnt FROM tbl",
            },
        )
        self.validate_all(
            "SELECT TO_UTC_TIMESTAMP('2016-08-31', 'Asia/Seoul')",
            write={
                "bigquery": "SELECT DATETIME(TIMESTAMP(CAST('2016-08-31' AS DATETIME), 'Asia/Seoul'), 'UTC')",
                "duckdb": "SELECT CAST('2016-08-31' AS TIMESTAMP) AT TIME ZONE 'Asia/Seoul' AT TIME ZONE 'UTC'",
                "postgres": "SELECT CAST('2016-08-31' AS TIMESTAMP) AT TIME ZONE 'Asia/Seoul' AT TIME ZONE 'UTC'",
                "presto": "SELECT WITH_TIMEZONE(CAST('2016-08-31' AS TIMESTAMP), 'Asia/Seoul') AT TIME ZONE 'UTC'",
                "redshift": "SELECT CAST('2016-08-31' AS TIMESTAMP) AT TIME ZONE 'Asia/Seoul' AT TIME ZONE 'UTC'",
                "snowflake": "SELECT CONVERT_TIMEZONE('Asia/Seoul', 'UTC', CAST('2016-08-31' AS TIMESTAMP))",
                "spark": "SELECT TO_UTC_TIMESTAMP(CAST('2016-08-31' AS TIMESTAMP), 'Asia/Seoul')",
            },
        )
        self.validate_all(
            "SELECT FROM_UTC_TIMESTAMP('2016-08-31', 'Asia/Seoul')",
            write={
                "presto": "SELECT AT_TIMEZONE(CAST('2016-08-31' AS TIMESTAMP), 'Asia/Seoul')",
                "spark": "SELECT FROM_UTC_TIMESTAMP(CAST('2016-08-31' AS TIMESTAMP), 'Asia/Seoul')",
            },
        )
        self.validate_all(
            "foo.bar",
            read={
                "": "STRUCT_EXTRACT(foo, bar)",
            },
        )
        self.validate_all(
            "MAP(1, 2, 3, 4)",
            write={
                "spark": "MAP(1, 2, 3, 4)",
                "trino": "MAP(ARRAY[1, 3], ARRAY[2, 4])",
            },
        )
        self.validate_all(
            "MAP()",
            read={
                "spark": "MAP()",
                "trino": "MAP()",
            },
            write={
                "trino": "MAP(ARRAY[], ARRAY[])",
            },
        )
        self.validate_all(
            "SELECT STR_TO_MAP('a:1,b:2,c:3', ',', ':')",
            read={
                "presto": "SELECT SPLIT_TO_MAP('a:1,b:2,c:3', ',', ':')",
                "spark": "SELECT STR_TO_MAP('a:1,b:2,c:3', ',', ':')",
            },
            write={
                "presto": "SELECT SPLIT_TO_MAP('a:1,b:2,c:3', ',', ':')",
                "spark": "SELECT STR_TO_MAP('a:1,b:2,c:3', ',', ':')",
            },
        )
        self.validate_all(
            "SELECT DATEDIFF(MONTH, CAST('1996-10-30' AS TIMESTAMP), CAST('1997-02-28 10:30:00' AS TIMESTAMP))",
            read={
                "duckdb": "SELECT DATEDIFF('month', CAST('1996-10-30' AS TIMESTAMPTZ), CAST('1997-02-28 10:30:00' AS TIMESTAMPTZ))",
            },
            write={
                "spark": "SELECT DATEDIFF(MONTH, CAST('1996-10-30' AS TIMESTAMP), CAST('1997-02-28 10:30:00' AS TIMESTAMP))",
                "spark2": "SELECT CAST(MONTHS_BETWEEN(CAST('1997-02-28 10:30:00' AS TIMESTAMP), CAST('1996-10-30' AS TIMESTAMP)) AS INT)",
            },
        )
        self.validate_all(
            "SELECT DATEDIFF(week, '2020-01-01', '2020-12-31')",
            write={
                "bigquery": "SELECT DATE_DIFF(CAST('2020-12-31' AS DATE), CAST('2020-01-01' AS DATE), WEEK)",
                "duckdb": "SELECT DATE_DIFF('WEEK', CAST('2020-01-01' AS DATE), CAST('2020-12-31' AS DATE))",
                "hive": "SELECT CAST(DATEDIFF('2020-12-31', '2020-01-01') / 7 AS INT)",
                "postgres": "SELECT CAST(EXTRACT(days FROM (CAST(CAST('2020-12-31' AS DATE) AS TIMESTAMP) - CAST(CAST('2020-01-01' AS DATE) AS TIMESTAMP))) / 7 AS BIGINT)",
                "redshift": "SELECT DATEDIFF(WEEK, CAST('2020-01-01' AS DATE), CAST('2020-12-31' AS DATE))",
                "snowflake": "SELECT DATEDIFF(WEEK, TO_DATE('2020-01-01'), TO_DATE('2020-12-31'))",
                "spark": "SELECT DATEDIFF(WEEK, '2020-01-01', '2020-12-31')",
            },
        )
        self.validate_all(
            "SELECT MONTHS_BETWEEN('1997-02-28 10:30:00', '1996-10-30')",
            write={
                "duckdb": "SELECT DATE_DIFF('MONTH', CAST(CAST('1996-10-30' AS TIMESTAMPTZ) AS DATE), CAST(CAST('1997-02-28 10:30:00' AS TIMESTAMPTZ) AS DATE)) + CASE WHEN DAY(CAST(CAST('1997-02-28 10:30:00' AS TIMESTAMPTZ) AS DATE)) = DAY(CAST(CAST('1996-10-30' AS TIMESTAMPTZ) AS DATE)) OR (DAY(CAST(CAST('1997-02-28 10:30:00' AS TIMESTAMPTZ) AS DATE)) = DAY(LAST_DAY(CAST(CAST('1997-02-28 10:30:00' AS TIMESTAMPTZ) AS DATE))) AND DAY(CAST(CAST('1996-10-30' AS TIMESTAMPTZ) AS DATE)) = DAY(LAST_DAY(CAST(CAST('1996-10-30' AS TIMESTAMPTZ) AS DATE)))) THEN 0 ELSE (DAY(CAST(CAST('1997-02-28 10:30:00' AS TIMESTAMPTZ) AS DATE)) - DAY(CAST(CAST('1996-10-30' AS TIMESTAMPTZ) AS DATE))) / 31.0 + (DATE_DIFF('SECOND', CAST(CAST('1997-02-28 10:30:00' AS TIMESTAMPTZ) AS DATE), CAST(CAST('1997-02-28 10:30:00' AS TIMESTAMPTZ) AS TIMESTAMP)) - DATE_DIFF('SECOND', CAST(CAST('1996-10-30' AS TIMESTAMPTZ) AS DATE), CAST(CAST('1996-10-30' AS TIMESTAMPTZ) AS TIMESTAMP))) / 2678400.0 END",
                "hive": "SELECT MONTHS_BETWEEN('1997-02-28 10:30:00', '1996-10-30')",
                "spark": "SELECT MONTHS_BETWEEN('1997-02-28 10:30:00', '1996-10-30')",
            },
        )
        self.validate_all(
            "SELECT MONTHS_BETWEEN('1997-02-28 10:30:00', '1996-10-30', FALSE)",
            write={
                "duckdb": "SELECT DATE_DIFF('MONTH', CAST(CAST('1996-10-30' AS TIMESTAMPTZ) AS DATE), CAST(CAST('1997-02-28 10:30:00' AS TIMESTAMPTZ) AS DATE)) + CASE WHEN DAY(CAST(CAST('1997-02-28 10:30:00' AS TIMESTAMPTZ) AS DATE)) = DAY(CAST(CAST('1996-10-30' AS TIMESTAMPTZ) AS DATE)) OR (DAY(CAST(CAST('1997-02-28 10:30:00' AS TIMESTAMPTZ) AS DATE)) = DAY(LAST_DAY(CAST(CAST('1997-02-28 10:30:00' AS TIMESTAMPTZ) AS DATE))) AND DAY(CAST(CAST('1996-10-30' AS TIMESTAMPTZ) AS DATE)) = DAY(LAST_DAY(CAST(CAST('1996-10-30' AS TIMESTAMPTZ) AS DATE)))) THEN 0 ELSE (DAY(CAST(CAST('1997-02-28 10:30:00' AS TIMESTAMPTZ) AS DATE)) - DAY(CAST(CAST('1996-10-30' AS TIMESTAMPTZ) AS DATE))) / 31.0 + (DATE_DIFF('SECOND', CAST(CAST('1997-02-28 10:30:00' AS TIMESTAMPTZ) AS DATE), CAST(CAST('1997-02-28 10:30:00' AS TIMESTAMPTZ) AS TIMESTAMP)) - DATE_DIFF('SECOND', CAST(CAST('1996-10-30' AS TIMESTAMPTZ) AS DATE), CAST(CAST('1996-10-30' AS TIMESTAMPTZ) AS TIMESTAMP))) / 2678400.0 END",
                "hive": "SELECT MONTHS_BETWEEN('1997-02-28 10:30:00', '1996-10-30')",
                "spark": "SELECT MONTHS_BETWEEN('1997-02-28 10:30:00', '1996-10-30', FALSE)",
            },
        )
        self.validate_all(
            "SELECT MONTHS_BETWEEN('2024-01-02 01:00:00+01:00', '2024-01-01 00:00:00+00:00')",
            write={
                "duckdb": "SELECT DATE_DIFF('MONTH', CAST(CAST('2024-01-01 00:00:00+00:00' AS TIMESTAMPTZ) AS DATE), CAST(CAST('2024-01-02 01:00:00+01:00' AS TIMESTAMPTZ) AS DATE)) + CASE WHEN DAY(CAST(CAST('2024-01-02 01:00:00+01:00' AS TIMESTAMPTZ) AS DATE)) = DAY(CAST(CAST('2024-01-01 00:00:00+00:00' AS TIMESTAMPTZ) AS DATE)) OR (DAY(CAST(CAST('2024-01-02 01:00:00+01:00' AS TIMESTAMPTZ) AS DATE)) = DAY(LAST_DAY(CAST(CAST('2024-01-02 01:00:00+01:00' AS TIMESTAMPTZ) AS DATE))) AND DAY(CAST(CAST('2024-01-01 00:00:00+00:00' AS TIMESTAMPTZ) AS DATE)) = DAY(LAST_DAY(CAST(CAST('2024-01-01 00:00:00+00:00' AS TIMESTAMPTZ) AS DATE)))) THEN 0 ELSE (DAY(CAST(CAST('2024-01-02 01:00:00+01:00' AS TIMESTAMPTZ) AS DATE)) - DAY(CAST(CAST('2024-01-01 00:00:00+00:00' AS TIMESTAMPTZ) AS DATE))) / 31.0 + (DATE_DIFF('SECOND', CAST(CAST('2024-01-02 01:00:00+01:00' AS TIMESTAMPTZ) AS DATE), CAST(CAST('2024-01-02 01:00:00+01:00' AS TIMESTAMPTZ) AS TIMESTAMP)) - DATE_DIFF('SECOND', CAST(CAST('2024-01-01 00:00:00+00:00' AS TIMESTAMPTZ) AS DATE), CAST(CAST('2024-01-01 00:00:00+00:00' AS TIMESTAMPTZ) AS TIMESTAMP))) / 2678400.0 END",
                "spark": "SELECT MONTHS_BETWEEN('2024-01-02 01:00:00+01:00', '2024-01-01 00:00:00+00:00')",
            },
        )
        self.validate_all(
            "SELECT TO_TIMESTAMP('2016-12-31 00:12:00')",
            write={
                "": "SELECT CAST('2016-12-31 00:12:00' AS TIMESTAMP)",
                "duckdb": "SELECT CAST('2016-12-31 00:12:00' AS TIMESTAMP)",
                "spark": "SELECT CAST('2016-12-31 00:12:00' AS TIMESTAMP)",
            },
        )
        self.validate_all(
            "SELECT TO_TIMESTAMP(x, 'zZ')",
            write={
                "": "SELECT STR_TO_TIME(x, '%Z%z')",
                "duckdb": "SELECT STRPTIME(x, '%Z%z')",
            },
        )
        self.validate_all(
            "SELECT TO_TIMESTAMP('2016-1-1', 'yyyy-M-d')",
            read={
                "duckdb": "SELECT STRPTIME('2016-1-1', '%Y-%m-%d')",
            },
            write={
                "": "SELECT STR_TO_TIME('2016-1-1', '%Y-%-m-%-d')",
                "duckdb": "SELECT STRPTIME('2016-1-1', '%Y-%-m-%-d')",
                "spark": "SELECT TO_TIMESTAMP('2016-1-1', 'yyyy-M-d')",
            },
        )
        # An explicit non-padded format must not be simplified away as the CAST default
        self.validate_identity("SELECT TO_DATE(x, 'yyyy-M-d')")
        # The strict MM/dd roundtrips but widens to the lax %m/%d elsewhere
        self.validate_all(
            "SELECT TO_TIMESTAMP('2016-12-31', 'yyyy-MM-dd')",
            write={
                "": "SELECT STR_TO_TIME('2016-12-31', '%Y-%mstrict-%dstrict')",
                "duckdb": "SELECT STRPTIME('2016-12-31', '%Y-%m-%d')",
                "spark": "SELECT TO_TIMESTAMP('2016-12-31', 'yyyy-MM-dd')",
                "databricks": "SELECT TO_TIMESTAMP('2016-12-31', 'yyyy-MM-dd')",
            },
        )
        # A lax %m/%d adjacent to another field stays zero-padded ('yyyyMd' can't parse '20200101')
        self.validate_all(
            "SELECT TO_TIMESTAMP('20161231', 'yyyyMMdd')",
            read={
                "duckdb": "SELECT STRPTIME('20161231', '%Y%m%d')",
            },
            write={
                "duckdb": "SELECT STRPTIME('20161231', '%Y%m%d')",
                "spark": "SELECT TO_TIMESTAMP('20161231', 'yyyyMMdd')",
            },
        )
        # Formatting keeps zero-padded MM/dd, unlike the lenient parsing above.
        self.validate_identity("SELECT DATE_FORMAT(x, 'yyyy-MM-dd')")
        # The strict format must also degrade in BigQuery's FORMAT clause (leaked as 'MMstrict')
        self.validate_all(
            "SELECT TO_DATE(x, 'MM/dd/yyyy')",
            write={
                "": "SELECT CAST(STR_TO_TIME(x, '%mstrict/%dstrict/%Y') AS DATE)",
                "duckdb": "SELECT CAST(CAST(TRY_STRPTIME(x, '%m/%d/%Y') AS TIMESTAMP) AS DATE)",
                "bigquery": "SELECT CAST(SAFE_CAST(x AS TIMESTAMP FORMAT 'MM/DD/YYYY') AS DATE)",
                "spark": "SELECT TO_DATE(x, 'MM/dd/yyyy')",
                "databricks": "SELECT TO_DATE(x, 'MM/dd/yyyy')",
            },
        )
        # UNIX_TIMESTAMP also *parses* its input, so a lax foreign %m/%d becomes M/d
        self.validate_all(
            "SELECT UNIX_TIMESTAMP('2016-1-1', 'yyyy-M-d')",
            read={
                "": "SELECT STR_TO_UNIX('2016-1-1', '%Y-%m-%d')",
            },
            write={
                "duckdb": "SELECT EPOCH(STRPTIME('2016-1-1', '%Y-%-m-%-d'))",
                "spark": "SELECT UNIX_TIMESTAMP('2016-1-1', 'yyyy-M-d')",
            },
        )
        self.validate_all(
            "SELECT UNIX_TIMESTAMP('2016-12-31', 'yyyy-MM-dd')",
            write={
                "duckdb": "SELECT EPOCH(STRPTIME('2016-12-31', '%Y-%m-%d'))",
                "spark": "SELECT UNIX_TIMESTAMP('2016-12-31', 'yyyy-MM-dd')",
            },
        )
        # Spark 3+ also parses zero-padded HH/hh/mm/ss strictly, so a lax time from another
        # dialect widens to the non-padded H/h/m/s, exactly like the month/day handling above.
        self.validate_all(
            "SELECT TO_TIMESTAMP('2016-1-1 3:4:5', 'yyyy-M-d H:m:s')",
            read={
                "duckdb": "SELECT STRPTIME('2016-1-1 3:4:5', '%Y-%m-%d %H:%M:%S')",
            },
            write={
                "": "SELECT STR_TO_TIME('2016-1-1 3:4:5', '%Y-%-m-%-d %-H:%-M:%-S')",
                "duckdb": "SELECT STRPTIME('2016-1-1 3:4:5', '%Y-%-m-%-d %-H:%-M:%-S')",
                "spark": "SELECT TO_TIMESTAMP('2016-1-1 3:4:5', 'yyyy-M-d H:m:s')",
            },
        )
        # The strict HH:mm:ss roundtrips but widens to the lax %H:%M:%S for lenient dialects
        self.validate_all(
            "SELECT TO_TIMESTAMP('2016-12-31 03:04:05', 'yyyy-MM-dd HH:mm:ss')",
            write={
                "": "SELECT STR_TO_TIME('2016-12-31 03:04:05', '%Y-%mstrict-%dstrict %Hstrict:%Mstrict:%Sstrict')",
                "duckdb": "SELECT STRPTIME('2016-12-31 03:04:05', '%Y-%m-%d %H:%M:%S')",
                "spark": "SELECT TO_TIMESTAMP('2016-12-31 03:04:05', 'yyyy-MM-dd HH:mm:ss')",
                "databricks": "SELECT TO_TIMESTAMP('2016-12-31 03:04:05', 'yyyy-MM-dd HH:mm:ss')",
            },
        )
        # A lax time adjacent to another field stays zero-padded (a digit run can't be split)
        self.validate_all(
            "SELECT TO_TIMESTAMP('20161231030405', 'yyyyMMddHHmmss')",
            read={
                "duckdb": "SELECT STRPTIME('20161231030405', '%Y%m%d%H%M%S')",
            },
            write={
                "duckdb": "SELECT STRPTIME('20161231030405', '%Y%m%d%H%M%S')",
                "spark": "SELECT TO_TIMESTAMP('20161231030405', 'yyyyMMddHHmmss')",
            },
        )
        # The 12-hour hh widens too; formatting (below) still keeps zero-padded HH:mm:ss
        self.validate_all(
            "SELECT TO_TIMESTAMP('3:4:5 PM', 'h:m:s a')",
            read={
                "duckdb": "SELECT STRPTIME('3:4:5 PM', '%I:%M:%S %p')",
            },
            write={
                "spark": "SELECT TO_TIMESTAMP('3:4:5 PM', 'h:m:s a')",
            },
        )
        self.validate_identity("SELECT DATE_FORMAT(x, 'yyyy-MM-dd HH:mm:ss')")
        self.validate_all(
            "SELECT DATE_FORMAT(x, 'yyyy-MM-dd HH:mm:ss.SSS')",
            write={
                "duckdb": "SELECT STRFTIME(CAST(x AS TIMESTAMP), '%Y-%m-%d %H:%M:%S.%g')",
                "snowflake": "SELECT TO_CHAR(CAST(x AS TIMESTAMP), 'yyyy-mm-DD hh24:mi:ss.ff3')",
                "spark": "SELECT DATE_FORMAT(x, 'yyyy-MM-dd HH:mm:ss.SSS')",
            },
        )
        self.validate_all(
            "SELECT TO_TIMESTAMP(x, 'yyyy-MM-dd HH:mm:ss.SSS')",
            write={
                "duckdb": "SELECT STRPTIME(x, '%Y-%m-%d %H:%M:%S.%g')",
                "spark": "SELECT TO_TIMESTAMP(x, 'yyyy-MM-dd HH:mm:ss.SSS')",
            },
        )
        self.validate_all(
            "SELECT TO_TIMESTAMP(x, 'yyyy-M-d H:m:s.SSS')",
            read={
                "snowflake": "SELECT TO_TIMESTAMP(x, 'YYYY-MM-DD HH24:MI:SS.FF3')",
            },
        )
        self.validate_all(
            "SELECT DATE_FORMAT(x, 'yyyy-MM-dd HH:mm:ss.SSSSSS')",
            write={
                "duckdb": "SELECT STRFTIME(CAST(x AS TIMESTAMP), '%Y-%m-%d %H:%M:%S.%f')",
                "snowflake": "SELECT TO_CHAR(CAST(x AS TIMESTAMP), 'yyyy-mm-DD hh24:mi:ss.ff6')",
                "spark": "SELECT DATE_FORMAT(x, 'yyyy-MM-dd HH:mm:ss.SSSSSS')",
            },
        )
        self.validate_all(
            "SELECT TO_TIMESTAMP(x, 'yyyy-MM-dd HH:mm:ss.SSSSSS')",
            write={
                "duckdb": "SELECT STRPTIME(x, '%Y-%m-%d %H:%M:%S.%f')",
                "spark": "SELECT TO_TIMESTAMP(x, 'yyyy-MM-dd HH:mm:ss.SSSSSS')",
            },
        )
        self.validate_all(
            "SELECT RLIKE('John Doe', 'John.*')",
            write={
                "bigquery": "SELECT REGEXP_CONTAINS('John Doe', 'John.*')",
                "hive": "SELECT 'John Doe' RLIKE 'John.*'",
                "postgres": "SELECT 'John Doe' ~ 'John.*'",
                "snowflake": "SELECT REGEXP_LIKE('John Doe', 'John.*')",
                "spark": "SELECT 'John Doe' RLIKE 'John.*'",
            },
        )
        self.validate_all(
            "UNHEX(MD5(x))",
            write={
                "bigquery": "FROM_HEX(TO_HEX(MD5(x)))",
                "spark": "UNHEX(MD5(x))",
            },
        )
        self.validate_all(
            "SELECT * FROM ((VALUES 1))", write={"spark": "SELECT * FROM (VALUES (1))"}
        )
        self.validate_identity("SELECT * FROM (VALUES (1, 2) AS v(x, y) JOIN b ON v.x = b.x)")
        self.validate_all(
            "SELECT CAST(STRUCT('fooo') AS STRUCT<a: VARCHAR(2)>)",
            write={"spark": "SELECT CAST(STRUCT('fooo' AS col1) AS STRUCT<a: STRING>)"},
        )
        self.validate_all(
            "SELECT CAST(123456 AS VARCHAR(3))",
            write={
                "": "SELECT TRY_CAST(123456 AS TEXT)",
                "databricks": "SELECT TRY_CAST(123456 AS STRING)",
                "spark": "SELECT CAST(123456 AS STRING)",
                "spark2": "SELECT CAST(123456 AS STRING)",
            },
        )
        self.validate_all(
            "SELECT TRY_CAST('a' AS INT)",
            write={
                "": "SELECT TRY_CAST('a' AS INT)",
                "databricks": "SELECT TRY_CAST('a' AS INT)",
                "spark": "SELECT TRY_CAST('a' AS INT)",
                "spark2": "SELECT CAST('a' AS INT)",
            },
        )
        self.validate_all(
            "SELECT piv.Q1 FROM (SELECT * FROM produce PIVOT(SUM(sales) FOR quarter IN ('Q1' AS `'Q1'`, 'Q2' AS `'Q2'`))) AS piv",
            read={
                "snowflake": "SELECT piv.Q1 FROM produce PIVOT(SUM(sales) FOR quarter IN ('Q1', 'Q2')) piv",
            },
        )
        self.validate_all(
            "SELECT piv.Q1 FROM (SELECT * FROM (SELECT * FROM produce) PIVOT(SUM(sales) FOR quarter IN ('Q1' AS `'Q1'`, 'Q2' AS `'Q2'`))) AS piv",
            read={
                "snowflake": "SELECT piv.Q1 FROM (SELECT * FROM produce) PIVOT(SUM(sales) FOR quarter IN ('Q1', 'Q2')) piv",
            },
        )
        self.validate_all(
            "SELECT * FROM produce PIVOT(SUM(produce.sales) FOR quarter IN ('Q1' AS `'Q1'`, 'Q2' AS `'Q2'`))",
            read={
                "snowflake": "SELECT * FROM produce PIVOT (SUM(produce.sales) FOR produce.quarter IN ('Q1', 'Q2'))",
            },
        )
        self.validate_all(
            "SELECT * FROM produce AS p PIVOT(SUM(p.sales) AS sales FOR quarter IN ('Q1' AS Q1, 'Q2' AS Q1))",
            read={
                "bigquery": "SELECT * FROM produce AS p PIVOT(SUM(p.sales) AS sales FOR p.quarter IN ('Q1' AS Q1, 'Q2' AS Q1))",
            },
        )
        self.validate_all(
            "SELECT DATEDIFF(MONTH, '2020-01-01', '2020-03-05')",
            write={
                "databricks": "SELECT DATEDIFF(MONTH, '2020-01-01', '2020-03-05')",
                "hive": "SELECT CAST(MONTHS_BETWEEN('2020-03-05', '2020-01-01') AS INT)",
                "presto": "SELECT DATE_DIFF('MONTH', CAST(CAST('2020-01-01' AS TIMESTAMP) AS DATE), CAST(CAST('2020-03-05' AS TIMESTAMP) AS DATE))",
                "spark": "SELECT DATEDIFF(MONTH, '2020-01-01', '2020-03-05')",
                "spark2": "SELECT CAST(MONTHS_BETWEEN('2020-03-05', '2020-01-01') AS INT)",
                "trino": "SELECT DATE_DIFF('MONTH', CAST(CAST('2020-01-01' AS TIMESTAMP) AS DATE), CAST(CAST('2020-03-05' AS TIMESTAMP) AS DATE))",
            },
        )

        self.validate_all(
            "SELECT * FROM quarterly_sales PIVOT(SUM(amount) AS amount, 'dummy' AS bar FOR quarter IN ('2023_Q1'))",
            read={
                "spark": "SELECT * FROM quarterly_sales PIVOT(SUM(amount) amount, 'dummy' bar FOR quarter IN ('2023_Q1'))",
                "databricks": "SELECT * FROM quarterly_sales PIVOT(SUM(amount) amount, 'dummy' bar FOR quarter IN ('2023_Q1'))",
            },
            write={
                "databricks": "SELECT * FROM quarterly_sales PIVOT(SUM(amount) AS amount, 'dummy' AS bar FOR quarter IN ('2023_Q1'))",
            },
        )

        self.validate_identity("SELECT * FROM t PIVOT(FIRST(x).c FOR y IN (1))")
        self.validate_identity("SELECT * FROM t PIVOT(FIRST(x).c AS a FOR y IN (1))")
        self.validate_identity("SELECT * FROM t PIVOT(FIRST(x)[0] FOR y IN (1))")
        self.validate_identity("SELECT * FROM t PIVOT((FIRST(x).c) FOR y IN (1))")

        for data_type in (
            "BOOLEAN",
            "DATE",
            "DOUBLE",
            "FLOAT",
            "INT",
            "TIMESTAMP",
        ):
            self.validate_all(
                f"{data_type}(x)",
                write={
                    "": f"CAST(x AS {data_type})",
                    "spark": f"CAST(x AS {data_type})",
                },
            )

        for ts_suffix in ("NTZ", "LTZ"):
            self.validate_all(
                f"TIMESTAMP_{ts_suffix}(x)",
                write={
                    "": f"CAST(x AS TIMESTAMP{ts_suffix})",
                    "spark": f"CAST(x AS TIMESTAMP_{ts_suffix})",
                },
            )

        self.validate_all(
            "STRING(x)",
            write={
                "": "CAST(x AS TEXT)",
                "spark": "CAST(x AS STRING)",
            },
        )

        self.validate_all(
            "CAST(x AS TIMESTAMP)",
            read={
                "trino": "CAST(x AS TIMESTAMP(6) WITH TIME ZONE)",
            },
        )
        self.validate_all(
            "SELECT DATE_ADD(my_date_column, 1)",
            write={
                "spark": "SELECT DATE_ADD(my_date_column, 1)",
                "spark2": "SELECT DATE_ADD(my_date_column, 1)",
                "bigquery": "SELECT DATE_ADD(CAST(CAST(my_date_column AS DATETIME) AS DATE), INTERVAL 1 DAY)",
            },
        )
        self.validate_all(
            "AGGREGATE(my_arr, 0, (acc, x) -> acc + x, s -> s * 2)",
            write={
                "trino": "REDUCE(my_arr, 0, (acc, x) -> acc + x, s -> s * 2)",
                "hive": "REDUCE(my_arr, 0, (acc, x) -> acc + x, s -> s * 2)",
                "presto": "REDUCE(my_arr, 0, (acc, x) -> acc + x, s -> s * 2)",
                "spark": "AGGREGATE(my_arr, 0, (acc, x) -> acc + x, s -> s * 2)",
            },
        )
        self.validate_all(
            "TRIM('SL', 'SSparkSQLS')", write={"spark": "TRIM('SL' FROM 'SSparkSQLS')"}
        )
        self.validate_all(
            "ARRAY_SORT(x, (left, right) -> -1)",
            write={
                "presto": 'ARRAY_SORT(x, ("left", "right") -> -1)',
                "spark": "ARRAY_SORT(x, (left, right) -> -1)",
            },
        )
        self.validate_all(
            "ARRAY(0, 1, 2)",
            write={
                "bigquery": "[0, 1, 2]",
                "duckdb": "[0, 1, 2]",
                "presto": "ARRAY[0, 1, 2]",
                "hive": "ARRAY(0, 1, 2)",
                "spark": "ARRAY(0, 1, 2)",
            },
        )

        self.validate_all(
            "SELECT fname, lname, age FROM person ORDER BY age DESC NULLS FIRST, fname ASC NULLS LAST, lname",
            write={
                "clickhouse": "SELECT fname, lname, age FROM person ORDER BY age DESC NULLS FIRST, fname ASC, lname NULLS FIRST",
                "duckdb": "SELECT fname, lname, age FROM person ORDER BY age DESC NULLS FIRST, fname ASC, lname NULLS FIRST",
                "postgres": "SELECT fname, lname, age FROM person ORDER BY age DESC, fname ASC, lname NULLS FIRST",
                "presto": "SELECT fname, lname, age FROM person ORDER BY age DESC NULLS FIRST, fname ASC, lname NULLS FIRST",
                "hive": "SELECT fname, lname, age FROM person ORDER BY age DESC NULLS FIRST, fname ASC NULLS LAST, lname",
                "spark": "SELECT fname, lname, age FROM person ORDER BY age DESC NULLS FIRST, fname ASC NULLS LAST, lname",
                "snowflake": "SELECT fname, lname, age FROM person ORDER BY age DESC, fname ASC, lname NULLS FIRST",
            },
        )
        self.validate_all(
            "SELECT APPROX_COUNT_DISTINCT(a) FROM foo",
            write={
                "duckdb": "SELECT APPROX_COUNT_DISTINCT(a) FROM foo",
                "presto": "SELECT APPROX_DISTINCT(a) FROM foo",
                "hive": "SELECT APPROX_COUNT_DISTINCT(a) FROM foo",
                "spark": "SELECT APPROX_COUNT_DISTINCT(a) FROM foo",
            },
        )
        self.validate_all(
            "MONTH('2021-03-01')",
            write={
                "duckdb": "MONTH(CAST('2021-03-01' AS DATE))",
                "presto": "MONTH(CAST(CAST('2021-03-01' AS TIMESTAMP) AS DATE))",
                "hive": "MONTH('2021-03-01')",
                "spark": "MONTH('2021-03-01')",
            },
        )
        self.validate_all(
            "YEAR('2021-03-01')",
            write={
                "duckdb": "YEAR(CAST('2021-03-01' AS DATE))",
                "presto": "YEAR(CAST(CAST('2021-03-01' AS TIMESTAMP) AS DATE))",
                "hive": "YEAR('2021-03-01')",
                "spark": "YEAR('2021-03-01')",
            },
        )
        self.validate_all(
            "'\u6bdb'",
            write={
                "duckdb": "'毛'",
                "presto": "'毛'",
                "hive": "'毛'",
                "spark": "'毛'",
            },
        )
        self.validate_all(
            "SELECT LEFT(x, 2), RIGHT(x, 2)",
            write={
                "duckdb": "SELECT LEFT(x, CASE WHEN 2 < 0 THEN 0 ELSE 2 END), RIGHT(x, CASE WHEN 2 < 0 THEN 0 ELSE 2 END)",
                "presto": "SELECT SUBSTR(x, 1, 2), SUBSTR(x, LENGTH(x) - (2 - 1))",
                "hive": "SELECT SUBSTRING(x, 1, 2), SUBSTRING(x, LENGTH(x) - (2 - 1))",
                "spark": "SELECT LEFT(x, 2), RIGHT(x, 2)",
            },
        )
        self.validate_all(
            "SELECT LEFT(x, n), RIGHT(x, -1)",
            write={
                "duckdb": "SELECT LEFT(x, CASE WHEN n < 0 THEN 0 ELSE n END), RIGHT(x, CASE WHEN -1 < 0 THEN 0 ELSE -1 END)",
                "postgres": "SELECT LEFT(x, CASE WHEN n < 0 THEN 0 ELSE n END), RIGHT(x, CASE WHEN -1 < 0 THEN 0 ELSE -1 END)",
                "spark": "SELECT LEFT(x, n), RIGHT(x, -1)",
            },
        )
        self.validate_identity(
            "SELECT SUBSTR('Spark' FROM 5 FOR 1)", "SELECT SUBSTRING('Spark', 5, 1)"
        )
        self.validate_identity("SELECT SUBSTR('Spark SQL', 5)", "SELECT SUBSTRING('Spark SQL', 5)")
        self.validate_identity(
            "SELECT SUBSTR(ENCODE('Spark SQL', 'utf-8'), 5)",
            "SELECT SUBSTRING(ENCODE('Spark SQL', 'utf-8'), 5)",
        )
        self.validate_all(
            "SELECT SUBSTR(s, p, n) FROM t",
            write={
                "duckdb": "SELECT SUBSTRING(s, CASE WHEN p = 0 THEN 1 ELSE p END, CASE WHEN n < 0 THEN 0 ELSE n END) FROM t",
                "spark": "SELECT SUBSTRING(s, p, n) FROM t",
            },
        )
        self.validate_all(
            "MAP_FROM_ARRAYS(ARRAY(1), c)",
            write={
                "duckdb": "MAP([1], c)",
                "presto": "MAP(ARRAY[1], c)",
                "hive": "MAP(ARRAY(1), c)",
                "spark": "MAP_FROM_ARRAYS(ARRAY(1), c)",
                "snowflake": "OBJECT_CONSTRUCT([1], c)",
            },
        )
        self.validate_all(
            "SELECT DATE_ADD(MONTH, 20, col)",
            read={
                "spark": "SELECT TIMESTAMPADD(MONTH, 20, col)",
            },
            write={
                "spark": "SELECT DATE_ADD(MONTH, 20, col)",
                "databricks": "SELECT DATE_ADD(MONTH, 20, col)",
                "presto": "SELECT DATE_ADD('MONTH', 20, col)",
                "trino": "SELECT DATE_ADD('MONTH', 20, col)",
            },
        )
        self.validate_identity("DESCRIBE schema.test PARTITION(ds = '2024-01-01')")

        self.validate_all(
            "SELECT ANY_VALUE(col, true), FIRST(col, true), FIRST_VALUE(col, true) OVER ()",
            write={
                "duckdb": "SELECT ANY_VALUE(col), ANY_VALUE(col), FIRST_VALUE(col IGNORE NULLS) OVER ()"
            },
        )

        self.validate_all(
            "SELECT STRUCT(1, 2)",
            write={
                "spark": "SELECT STRUCT(1 AS col1, 2 AS col2)",
                "presto": "SELECT CAST(ROW(1, 2) AS ROW(col1 INTEGER, col2 INTEGER))",
                "duckdb": "SELECT {'col1': 1, 'col2': 2}",
            },
        )
        self.validate_all(
            "SELECT STRUCT(x, 1, y AS col3, STRUCT(5)) FROM t",
            write={
                "spark": "SELECT STRUCT(x AS x, 1 AS col2, y AS col3, STRUCT(5 AS col1) AS col4) FROM t",
                "duckdb": "SELECT {'x': x, 'col2': 1, 'col3': y, 'col4': {'col1': 5}} FROM t",
            },
        )

        self.validate_all(
            "SELECT TIMESTAMPDIFF(MONTH, foo, bar)",
            read={
                "databricks": "SELECT TIMESTAMPDIFF(MONTH, foo, bar)",
            },
            write={
                "spark": "SELECT TIMESTAMPDIFF(MONTH, foo, bar)",
                "databricks": "SELECT TIMESTAMPDIFF(MONTH, foo, bar)",
            },
        )

        self.validate_all(
            "SELECT CAST(col AS TIMESTAMP)",
            write={
                "spark2": "SELECT CAST(col AS TIMESTAMP)",
                "spark": "SELECT CAST(col AS TIMESTAMP)",
                "databricks": "SELECT TRY_CAST(col AS TIMESTAMP)",
                "duckdb": "SELECT TRY_CAST(col AS TIMESTAMPTZ)",
            },
        )
        self.validate_all(
            "SELECT * FROM {df}",
            read={
                "databricks": "SELECT * FROM {df}",
            },
            write={
                "spark": "SELECT * FROM {df}",
                "databricks": "SELECT * FROM {df}",
            },
        )
        self.validate_all(
            "SELECT * FROM {df} WHERE id > :foo",
            read={
                "databricks": "SELECT * FROM {df} WHERE id > :foo",
            },
            write={
                "spark": "SELECT * FROM {df} WHERE id > :foo",
                "databricks": "SELECT * FROM {df} WHERE id > :foo",
            },
        )
        self.validate_all(
            "STRING_AGG(x, ', ')",
            write={
                "spark, version=3.0.0": "ARRAY_JOIN(NULLIF(COLLECT_LIST(x), ARRAY()), ', ')",
                "spark, version=4.0.0": "LISTAGG(x, ', ')",
                "spark": "LISTAGG(x, ', ')",
            },
        )
        self.validate_all(
            "LISTAGG(x, ', ')",
            read={
                "spark": "LISTAGG(ALL x, ', ')",
                "databricks": "LISTAGG(ALL x, ', ')",
            },
            write={
                "spark, version=3.0.0": "ARRAY_JOIN(NULLIF(COLLECT_LIST(x), ARRAY()), ', ')",
                "spark, version=4.0.0": "LISTAGG(x, ', ')",
                "spark": "LISTAGG(x, ', ')",
            },
        )
        self.validate_all(
            "LISTAGG(x, '-') WITHIN GROUP (ORDER BY x DESC)",
            read={
                "spark": "LISTAGG(ALL x, '-') WITHIN GROUP (ORDER BY x DESC)",
                "databricks": "LISTAGG(ALL x, '-') WITHIN GROUP (ORDER BY x DESC)",
            },
        )
        self.validate_all(
            "LISTAGG(DISTINCT x, '-')",
            write={
                "spark": "LISTAGG(DISTINCT x, '-')",
                "databricks": "LISTAGG(DISTINCT x, '-')",
            },
        )
        self.validate_all(
            "LISTAGG(DISTINCT x, '-') WITHIN GROUP (ORDER BY x DESC)",
            write={
                "spark": "LISTAGG(DISTINCT x, '-') WITHIN GROUP (ORDER BY x DESC)",
                "databricks": "LISTAGG(DISTINCT x, '-') WITHIN GROUP (ORDER BY x DESC)",
            },
        )
        self.validate_all(
            "LIKE(foo, 'pattern')",
            write={
                "spark": "foo LIKE 'pattern'",
                "databricks": "foo LIKE 'pattern'",
            },
        )
        self.validate_all(
            "LIKE(foo, 'pattern', '!')",
            write={
                "spark": "foo LIKE 'pattern' ESCAPE '!'",
                "databricks": "foo LIKE 'pattern' ESCAPE '!'",
            },
        )
        self.validate_all(
            "ILIKE(foo, 'pattern')",
            write={
                "spark": "foo ILIKE 'pattern'",
                "databricks": "foo ILIKE 'pattern'",
            },
        )
        self.validate_all(
            "ILIKE(foo, 'pattern', '!')",
            write={
                "spark": "foo ILIKE 'pattern' ESCAPE '!'",
                "databricks": "foo ILIKE 'pattern' ESCAPE '!'",
            },
        )
        self.validate_identity("BIT_GET(11, 0)", "GETBIT(11, 0)")
        self.validate_identity("BITMAP_OR_AGG(x)")
        self.validate_identity("SELECT ELT(2, 'foo', 'bar', 'baz') AS Result")
        self.validate_identity("SELECT MAKE_INTERVAL(100, 11, 12, 13, 14, 14, 15)")
        self.validate_identity("SELECT name, GROUPING_ID() FROM customer GROUP BY ROLLUP (name)")
        self.validate_identity("SELECT MAKE_TIMESTAMP(2014, 12, 28, 6, 30, 45.887)")
        self.validate_identity("SELECT CURDATE()", "SELECT CURRENT_DATE")

        self.validate_all(
            "SELECT BIT_COUNT(0)",
            write={
                "spark": "SELECT BIT_COUNT(0)",
                "databricks": "SELECT BIT_COUNT(0)",
                "duckdb": "SELECT BIT_COUNT(0)",
            },
        )

        self.validate_all(
            "SELECT * FROM foo TIMESTAMP AS OF '2020-01-01 00:00:00' AS bar",
            read={
                "spark": "SELECT * FROM foo TIMESTAMP AS OF '2020-01-01 00:00:00' AS bar",
                "databricks": "SELECT * FROM foo TIMESTAMP AS OF '2020-01-01 00:00:00' AS bar",
            },
            write={
                "databricks": "SELECT * FROM foo TIMESTAMP AS OF '2020-01-01 00:00:00' AS bar",
            },
        )
        self.validate_identity("SELECT timestamp AS of FROM t")
        self.validate_identity("SELECT version AS of FROM t")

        self.validate_all(
            "WITH RECURSIVE t(n) AS (SELECT * FROM VALUES (1) AS _values) SELECT n FROM t",
            read={
                "spark": "WITH RECURSIVE t(n) AS (SELECT * FROM VALUES (1) AS _values) SELECT n FROM t",
                "databricks": "WITH RECURSIVE t(n) AS (SELECT * FROM VALUES (1) AS _values) SELECT n FROM t",
            },
            write={
                "databricks": "WITH RECURSIVE t(n) AS (SELECT * FROM VALUES (1) AS _values) SELECT n FROM t",
            },
        )
        self.validate_identity(
            "SELECT 1 AS a UNION ALL (VALUES (2), (3) AS v(a) ORDER BY 1 DESC LIMIT 1)",
            "SELECT 1 AS a UNION ALL (SELECT * FROM VALUES (2), (3) AS v(a) ORDER BY 1 DESC LIMIT 1)",
        )

    def test_named_struct(self):
        self.validate_all(
            "SELECT named_struct('a', 1, 'b', 'x')",
            write={
                "spark": "SELECT STRUCT(1 AS a, 'x' AS b)",
                "databricks": "SELECT STRUCT(1 AS a, 'x' AS b)",
            },
        )

    def test_bool_or(self):
        self.validate_all(
            "SELECT a, LOGICAL_OR(b) FROM table GROUP BY a",
            write={"spark": "SELECT a, BOOL_OR(b) FROM table GROUP BY a"},
        )

    def test_grouping_sets_as_group_by_element(self):
        suffix_sql = "SELECT COUNT(1), d, h FROM t GROUP BY d, h GROUPING SETS ((d, h), (d))"
        element_sql = "SELECT COUNT(1), d, h FROM t GROUP BY d, h, GROUPING SETS ((d, h), (d))"

        for sql, is_suffix in (
            (suffix_sql, True),
            (element_sql, False),
            ("SELECT a FROM t GROUP BY a, GROUPING SETS ((a)), GROUPING SETS ((a))", False),
            ("SELECT COUNT(1), d, h FROM t GROUP BY GROUPING SETS ((d, h), (d))", False),
        ):
            with self.subTest(sql=sql):
                group = self.validate_identity(sql).args["group"]
                self.assertIs(bool(group.args.get("grouping_sets")), is_suffix)
                self.assertIs(
                    any(isinstance(e, exp.GroupingSets) for e in group.expressions), not is_suffix
                )

        # The relative order of GROUP BY items must be preserved
        self.validate_identity("SELECT c1, c2, c3, c4 FROM t GROUP BY CUBE (c1, c2), c3, c4")
        self.validate_identity("SELECT c1, c2, c3, c4 FROM t GROUP BY c3, CUBE (c1, c2), c4")
        self.validate_identity("SELECT a, b, c FROM t GROUP BY ROLLUP (a), b, CUBE (c)")
        self.validate_identity("SELECT a, b, c FROM t GROUP BY a, GROUPING SETS ((a), (b)), c")

        with self.assertRaises(ParseError):
            self.parse_one("SELECT a FROM t GROUP BY a GROUPING SETS ((a)), GROUPING SETS ((a))")

        suffix_expression = self.parse_one(suffix_sql)
        for dialect in ("hive", "spark"):
            with self.subTest(dialect=dialect):
                self.assertEqual(
                    suffix_expression.sql(dialect, unsupported_level=ErrorLevel.RAISE),
                    suffix_sql,
                )

        self.assertEqual(
            suffix_expression.sql("trino", unsupported_level=ErrorLevel.IGNORE),
            element_sql,
        )
        with self.assertRaises(UnsupportedError):
            suffix_expression.sql("trino", unsupported_level=ErrorLevel.RAISE)

    def test_current_user(self):
        self.validate_all(
            "CURRENT_USER",
            write={"spark": "CURRENT_USER()"},
        )
        self.validate_all(
            "CURRENT_USER()",
            write={"spark": "CURRENT_USER()"},
        )

    def test_transform_query(self):
        self.validate_identity("SELECT TRANSFORM(x) USING 'x' AS (x INT) FROM t")
        self.validate_identity(
            "SELECT TRANSFORM(zip_code, name, age) USING 'cat' AS (a, b, c) FROM person WHERE zip_code > 94511"
        )
        self.validate_identity(
            "SELECT TRANSFORM(zip_code, name, age) USING 'cat' AS (a STRING, b STRING, c STRING) FROM person WHERE zip_code > 94511"
        )
        self.validate_identity(
            "SELECT TRANSFORM(name, age) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' LINES TERMINATED BY '\\n' NULL DEFINED AS 'NULL' USING 'cat' AS (name_age STRING) ROW FORMAT DELIMITED FIELDS TERMINATED BY '@' LINES TERMINATED BY '\\n' NULL DEFINED AS 'NULL' FROM person"
        )
        self.validate_identity(
            "SELECT TRANSFORM(zip_code, name, age) ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe' WITH SERDEPROPERTIES ('field.delim'='\\t') USING 'cat' AS (a STRING, b STRING, c STRING) ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe' WITH SERDEPROPERTIES ('field.delim'='\\t') FROM person WHERE zip_code > 94511"
        )
        self.validate_identity(
            "SELECT TRANSFORM(zip_code, name, age) USING 'cat' FROM person WHERE zip_code > 94500"
        )

    def test_multitable_inserts(self):
        self.validate_identity(
            "FROM x INSERT OVERWRITE TABLE a PARTITION(ds = '1') SELECT k WHERE v > 0 INSERT INTO b SELECT k, v"
        )
        self.validate_identity(
            "FROM (SELECT k, v FROM x QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) = 1) AS s INSERT INTO t SELECT s.v INSERT INTO u SELECT s.k",
            "FROM (SELECT k, v FROM (SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS _w FROM x) AS _t WHERE _w = 1) AS s INSERT INTO t SELECT s.v INSERT INTO u SELECT s.k",
        )

    def test_insert_cte(self):
        self.validate_all(
            "INSERT OVERWRITE TABLE table WITH cte AS (SELECT cola FROM other_table) SELECT cola FROM cte",
            write={
                "databricks": "WITH cte AS (SELECT cola FROM other_table) INSERT OVERWRITE TABLE table SELECT cola FROM cte",
                "hive": "WITH cte AS (SELECT cola FROM other_table) INSERT OVERWRITE TABLE table SELECT cola FROM cte",
                "spark": "WITH cte AS (SELECT cola FROM other_table) INSERT OVERWRITE TABLE table SELECT cola FROM cte",
                "spark2": "WITH cte AS (SELECT cola FROM other_table) INSERT OVERWRITE TABLE table SELECT cola FROM cte",
            },
        )

    def test_explode_projection_to_unnest(self):
        self.validate_all(
            "SELECT EXPLODE(x) FROM tbl",
            write={
                "bigquery": "SELECT IF(pos = pos_2, col, NULL) AS col FROM tbl CROSS JOIN UNNEST(GENERATE_ARRAY(0, GREATEST(ARRAY_LENGTH(x)) - 1)) AS pos CROSS JOIN UNNEST(x) AS col WITH OFFSET AS pos_2 WHERE pos = pos_2 OR (pos > (ARRAY_LENGTH(x) - 1) AND pos_2 = (ARRAY_LENGTH(x) - 1))",
                "presto": "SELECT IF(_u.pos = _u_2.pos_2, _u_2.col) AS col FROM tbl CROSS JOIN UNNEST(SEQUENCE(1, GREATEST(CARDINALITY(x)))) AS _u(pos) CROSS JOIN UNNEST(x) WITH ORDINALITY AS _u_2(col, pos_2) WHERE _u.pos = _u_2.pos_2 OR (_u.pos > CARDINALITY(x) AND _u_2.pos_2 = CARDINALITY(x))",
                "spark": "SELECT EXPLODE(x) FROM tbl",
            },
        )
        self.validate_all(
            "SELECT EXPLODE(col) FROM _u",
            write={
                "bigquery": "SELECT IF(pos = pos_2, col_2, NULL) AS col_2 FROM _u CROSS JOIN UNNEST(GENERATE_ARRAY(0, GREATEST(ARRAY_LENGTH(col)) - 1)) AS pos CROSS JOIN UNNEST(col) AS col_2 WITH OFFSET AS pos_2 WHERE pos = pos_2 OR (pos > (ARRAY_LENGTH(col) - 1) AND pos_2 = (ARRAY_LENGTH(col) - 1))",
                "presto": "SELECT IF(_u_2.pos = _u_3.pos_2, _u_3.col_2) AS col_2 FROM _u CROSS JOIN UNNEST(SEQUENCE(1, GREATEST(CARDINALITY(col)))) AS _u_2(pos) CROSS JOIN UNNEST(col) WITH ORDINALITY AS _u_3(col_2, pos_2) WHERE _u_2.pos = _u_3.pos_2 OR (_u_2.pos > CARDINALITY(col) AND _u_3.pos_2 = CARDINALITY(col))",
                "spark": "SELECT EXPLODE(col) FROM _u",
            },
        )
        self.validate_all(
            "SELECT EXPLODE(col) AS exploded FROM schema.tbl",
            write={
                "presto": "SELECT IF(_u.pos = _u_2.pos_2, _u_2.exploded) AS exploded FROM schema.tbl CROSS JOIN UNNEST(SEQUENCE(1, GREATEST(CARDINALITY(col)))) AS _u(pos) CROSS JOIN UNNEST(col) WITH ORDINALITY AS _u_2(exploded, pos_2) WHERE _u.pos = _u_2.pos_2 OR (_u.pos > CARDINALITY(col) AND _u_2.pos_2 = CARDINALITY(col))",
            },
        )
        self.validate_all(
            "SELECT EXPLODE(ARRAY(1, 2))",
            write={
                "bigquery": "SELECT IF(pos = pos_2, col, NULL) AS col FROM UNNEST(GENERATE_ARRAY(0, GREATEST(ARRAY_LENGTH([1, 2])) - 1)) AS pos CROSS JOIN UNNEST([1, 2]) AS col WITH OFFSET AS pos_2 WHERE pos = pos_2 OR (pos > (ARRAY_LENGTH([1, 2]) - 1) AND pos_2 = (ARRAY_LENGTH([1, 2]) - 1))",
                "presto": "SELECT IF(_u.pos = _u_2.pos_2, _u_2.col) AS col FROM UNNEST(SEQUENCE(1, GREATEST(CARDINALITY(ARRAY[1, 2])))) AS _u(pos) CROSS JOIN UNNEST(ARRAY[1, 2]) WITH ORDINALITY AS _u_2(col, pos_2) WHERE _u.pos = _u_2.pos_2 OR (_u.pos > CARDINALITY(ARRAY[1, 2]) AND _u_2.pos_2 = CARDINALITY(ARRAY[1, 2]))",
            },
        )
        self.validate_all(
            "SELECT POSEXPLODE(ARRAY(2, 3)) AS x",
            write={
                "bigquery": "SELECT IF(pos = pos_2, x, NULL) AS x, IF(pos = pos_2, pos_2, NULL) AS pos_2 FROM UNNEST(GENERATE_ARRAY(0, GREATEST(ARRAY_LENGTH([2, 3])) - 1)) AS pos CROSS JOIN UNNEST([2, 3]) AS x WITH OFFSET AS pos_2 WHERE pos = pos_2 OR (pos > (ARRAY_LENGTH([2, 3]) - 1) AND pos_2 = (ARRAY_LENGTH([2, 3]) - 1))",
                "presto": "SELECT IF(_u.pos = _u_2.pos_2, _u_2.x) AS x, IF(_u.pos = _u_2.pos_2, _u_2.pos_2) AS pos_2 FROM UNNEST(SEQUENCE(1, GREATEST(CARDINALITY(ARRAY[2, 3])))) AS _u(pos) CROSS JOIN UNNEST(ARRAY[2, 3]) WITH ORDINALITY AS _u_2(x, pos_2) WHERE _u.pos = _u_2.pos_2 OR (_u.pos > CARDINALITY(ARRAY[2, 3]) AND _u_2.pos_2 = CARDINALITY(ARRAY[2, 3]))",
            },
        )
        self.validate_all(
            "SELECT POSEXPLODE(ARRAY('a'))",
            write={
                "duckdb": "SELECT GENERATE_SUBSCRIPTS(['a'], 1) - 1 AS pos, UNNEST(['a']) AS col",
                "spark": "SELECT POSEXPLODE(ARRAY('a'))",
            },
        )
        self.validate_all(
            "SELECT POSEXPLODE(x) AS (a, b)",
            write={
                "presto": "SELECT IF(_u.pos = _u_2.a, _u_2.b) AS b, IF(_u.pos = _u_2.a, _u_2.a) AS a FROM UNNEST(SEQUENCE(1, GREATEST(CARDINALITY(x)))) AS _u(pos) CROSS JOIN UNNEST(x) WITH ORDINALITY AS _u_2(b, a) WHERE _u.pos = _u_2.a OR (_u.pos > CARDINALITY(x) AND _u_2.a = CARDINALITY(x))",
                "duckdb": "SELECT GENERATE_SUBSCRIPTS(x, 1) - 1 AS a, UNNEST(x) AS b",
                "spark": "SELECT POSEXPLODE(x) AS (a, b)",
            },
        )
        self.validate_all(
            "SELECT * FROM POSEXPLODE(ARRAY('a'))",
            write={
                "duckdb": "SELECT * FROM (SELECT GENERATE_SUBSCRIPTS(['a'], 1) - 1 AS pos, UNNEST(['a']) AS col)",
                "spark": "SELECT * FROM POSEXPLODE(ARRAY('a'))",
            },
        )
        self.validate_all(
            "SELECT * FROM POSEXPLODE(ARRAY('a')) AS (a, b)",
            write={
                "duckdb": "SELECT * FROM (SELECT GENERATE_SUBSCRIPTS(['a'], 1) - 1 AS a, UNNEST(['a']) AS b)",
                "spark": "SELECT * FROM POSEXPLODE(ARRAY('a')) AS _t0(a, b)",
            },
        )
        self.validate_all(
            "SELECT POSEXPLODE(ARRAY(2, 3)), EXPLODE(ARRAY(4, 5, 6)) FROM tbl",
            write={
                "bigquery": "SELECT IF(pos = pos_2, col, NULL) AS col, IF(pos = pos_2, pos_2, NULL) AS pos_2, IF(pos = pos_3, col_2, NULL) AS col_2 FROM tbl CROSS JOIN UNNEST(GENERATE_ARRAY(0, GREATEST(ARRAY_LENGTH([2, 3]), ARRAY_LENGTH([4, 5, 6])) - 1)) AS pos CROSS JOIN UNNEST([2, 3]) AS col WITH OFFSET AS pos_2 CROSS JOIN UNNEST([4, 5, 6]) AS col_2 WITH OFFSET AS pos_3 WHERE (pos = pos_2 OR (pos > (ARRAY_LENGTH([2, 3]) - 1) AND pos_2 = (ARRAY_LENGTH([2, 3]) - 1))) AND (pos = pos_3 OR (pos > (ARRAY_LENGTH([4, 5, 6]) - 1) AND pos_3 = (ARRAY_LENGTH([4, 5, 6]) - 1)))",
                "presto": "SELECT IF(_u.pos = _u_2.pos_2, _u_2.col) AS col, IF(_u.pos = _u_2.pos_2, _u_2.pos_2) AS pos_2, IF(_u.pos = _u_3.pos_3, _u_3.col_2) AS col_2 FROM tbl CROSS JOIN UNNEST(SEQUENCE(1, GREATEST(CARDINALITY(ARRAY[2, 3]), CARDINALITY(ARRAY[4, 5, 6])))) AS _u(pos) CROSS JOIN UNNEST(ARRAY[2, 3]) WITH ORDINALITY AS _u_2(col, pos_2) CROSS JOIN UNNEST(ARRAY[4, 5, 6]) WITH ORDINALITY AS _u_3(col_2, pos_3) WHERE (_u.pos = _u_2.pos_2 OR (_u.pos > CARDINALITY(ARRAY[2, 3]) AND _u_2.pos_2 = CARDINALITY(ARRAY[2, 3]))) AND (_u.pos = _u_3.pos_3 OR (_u.pos > CARDINALITY(ARRAY[4, 5, 6]) AND _u_3.pos_3 = CARDINALITY(ARRAY[4, 5, 6])))",
            },
        )
        self.validate_all(
            "SELECT col, pos, POSEXPLODE(ARRAY(2, 3)) FROM _u",
            write={
                "presto": "SELECT col, pos, IF(_u_2.pos_2 = _u_3.pos_3, _u_3.col_2) AS col_2, IF(_u_2.pos_2 = _u_3.pos_3, _u_3.pos_3) AS pos_3 FROM _u CROSS JOIN UNNEST(SEQUENCE(1, GREATEST(CARDINALITY(ARRAY[2, 3])))) AS _u_2(pos_2) CROSS JOIN UNNEST(ARRAY[2, 3]) WITH ORDINALITY AS _u_3(col_2, pos_3) WHERE _u_2.pos_2 = _u_3.pos_3 OR (_u_2.pos_2 > CARDINALITY(ARRAY[2, 3]) AND _u_3.pos_3 = CARDINALITY(ARRAY[2, 3]))",
            },
        )
        self.validate_all(
            "SELECT EXPLODE(x) AS a, (SELECT MAX(b) FROM (SELECT EXPLODE(ARRAY(1, 2)) AS b)) AS m FROM tbl",
            write={
                "bigquery": "SELECT IF(pos = pos_2, a, NULL) AS a, (SELECT MAX(b) FROM (SELECT IF(pos = pos_2, b, NULL) AS b FROM UNNEST(GENERATE_ARRAY(0, GREATEST(ARRAY_LENGTH([1, 2])) - 1)) AS pos CROSS JOIN UNNEST([1, 2]) AS b WITH OFFSET AS pos_2 WHERE pos = pos_2 OR (pos > (ARRAY_LENGTH([1, 2]) - 1) AND pos_2 = (ARRAY_LENGTH([1, 2]) - 1)))) AS m FROM tbl CROSS JOIN UNNEST(GENERATE_ARRAY(0, GREATEST(ARRAY_LENGTH(x)) - 1)) AS pos CROSS JOIN UNNEST(x) AS a WITH OFFSET AS pos_2 WHERE pos = pos_2 OR (pos > (ARRAY_LENGTH(x) - 1) AND pos_2 = (ARRAY_LENGTH(x) - 1))",
                "presto": "SELECT IF(_u.pos = _u_2.pos_2, _u_2.a) AS a, (SELECT MAX(b) FROM (SELECT IF(_u.pos = _u_2.pos_2, _u_2.b) AS b FROM UNNEST(SEQUENCE(1, GREATEST(CARDINALITY(ARRAY[1, 2])))) AS _u(pos) CROSS JOIN UNNEST(ARRAY[1, 2]) WITH ORDINALITY AS _u_2(b, pos_2) WHERE _u.pos = _u_2.pos_2 OR (_u.pos > CARDINALITY(ARRAY[1, 2]) AND _u_2.pos_2 = CARDINALITY(ARRAY[1, 2])))) AS m FROM tbl CROSS JOIN UNNEST(SEQUENCE(1, GREATEST(CARDINALITY(x)))) AS _u(pos) CROSS JOIN UNNEST(x) WITH ORDINALITY AS _u_2(a, pos_2) WHERE _u.pos = _u_2.pos_2 OR (_u.pos > CARDINALITY(x) AND _u_2.pos_2 = CARDINALITY(x))",
                "spark": "SELECT EXPLODE(x) AS a, (SELECT MAX(b) FROM (SELECT EXPLODE(ARRAY(1, 2)) AS b)) AS m FROM tbl",
            },
        )

    def test_lateral_view_outer(self):
        for sql in (
            "SELECT a FROM x LATERAL VIEW OUTER EXPLODE(y) t AS a",
            "SELECT a FROM x LATERAL VIEW EXPLODE_OUTER(y) t AS a",
        ):
            with self.subTest(sql):
                self.validate_all(
                    sql,
                    write={
                        "athena": "SELECT a FROM x LEFT JOIN UNNEST(y) AS t(a) ON TRUE",
                        "duckdb": "SELECT a FROM x LEFT JOIN UNNEST(y) AS t(a) ON TRUE",
                        "presto": "SELECT a FROM x CROSS JOIN UNNEST(y) AS t(a)",
                        "trino": "SELECT a FROM x LEFT JOIN UNNEST(y) AS t(a) ON TRUE",
                        "spark": sql,
                    },
                )
                with self.assertRaises(UnsupportedError):
                    self.parse_one(sql).sql("presto", unsupported_level=ErrorLevel.RAISE)

        for sql in (
            "SELECT a FROM x LATERAL VIEW OUTER POSEXPLODE(y) t AS pos, col",
            "SELECT a FROM x LATERAL VIEW POSEXPLODE_OUTER(y) t AS pos, col",
        ):
            with self.subTest(sql):
                self.validate_all(
                    sql,
                    write={
                        "duckdb": "SELECT a FROM x LEFT JOIN LATERAL (SELECT pos - 1 AS pos, col FROM UNNEST(y) WITH ORDINALITY AS t(col, pos)) ON TRUE",
                        "presto": "SELECT a FROM x CROSS JOIN LATERAL (SELECT pos - 1 AS pos, col FROM UNNEST(y) WITH ORDINALITY AS t(col, pos))",
                        "trino": "SELECT a FROM x LEFT JOIN LATERAL (SELECT pos - 1 AS pos, col FROM UNNEST(y) WITH ORDINALITY AS t(col, pos)) ON TRUE",
                        "spark": sql,
                    },
                )

        self.validate_all(
            "SELECT a, b FROM x LATERAL VIEW OUTER INLINE(y) t AS a, b",
            write={
                "duckdb": "SELECT a, b FROM x LEFT JOIN LATERAL (SELECT UNNEST(y, max_depth => 2)) AS t(a, b) ON TRUE",
                "presto": "SELECT a, b FROM x CROSS JOIN UNNEST(y) AS t(a, b)",
                "trino": "SELECT a, b FROM x LEFT JOIN UNNEST(y) AS t(a, b) ON TRUE",
                "spark": "SELECT a, b FROM x LATERAL VIEW OUTER INLINE(y) t AS a, b",
            },
        )

    def test_explode_map(self):
        from sqlglot.optimizer.annotate_types import annotate_types
        from sqlglot.optimizer.qualify import qualify

        expression = annotate_types(self.parse_one("SELECT EXPLODE(MAP(1, 'a')) AS (k, v)"))
        self.assertEqual(
            expression.sql("presto"),
            "SELECT _u_2.k AS k, _u_2.v AS v FROM UNNEST(MAP(ARRAY[1], ARRAY['a'])) AS _u_2(k, v)",
        )

        schema = {"tbl": {"cells": "MAP<INT, STRING>"}}
        expression = qualify(
            self.parse_one("SELECT EXPLODE(cells) AS (cell_id, cell_name) FROM tbl"),
            dialect="spark",
            schema=schema,
        )
        expression = annotate_types(expression, dialect="spark", schema=schema)
        self.assertEqual(
            expression.sql("trino"),
            'SELECT _u_2."cell_id" AS "cell_id", _u_2."cell_name" AS "cell_name" FROM "tbl" AS "tbl" CROSS JOIN UNNEST("tbl"."cells") AS _u_2("cell_id", "cell_name")',
        )

        expression = annotate_types(
            self.parse_one("SELECT EXPLODE(tbl.cells) FROM tbl"),
            dialect="spark",
            schema=schema,
        )
        self.assertEqual(
            expression.sql("trino"),
            "SELECT _u_2.key AS key, _u_2.value AS value FROM tbl CROSS JOIN UNNEST(tbl.cells) AS _u_2(key, value)",
        )

    def test_strip_modifiers(self):
        without_modifiers = "SELECT * FROM t"
        with_modifiers = f"{without_modifiers} CLUSTER BY y DISTRIBUTE BY x SORT BY z"
        query = self.parse_one(with_modifiers)

        for dialect in Dialects:
            with self.subTest(f"Transpiling query with CLUSTER/DISTRIBUTE/SORT BY to {dialect}"):
                name = dialect.value
                if name in ("", "databricks", "hive", "spark", "spark2"):
                    self.assertEqual(query.sql(name), with_modifiers)
                else:
                    self.assertEqual(query.sql(name), without_modifiers)

    def test_schema_binding_options(self):
        for schema_binding in (
            "BINDING",
            "COMPENSATION",
            "TYPE EVOLUTION",
            "EVOLUTION",
        ):
            with self.subTest(f"Test roundtrip of VIEW schema binding {schema_binding}"):
                self.validate_identity(
                    f"CREATE VIEW emp_v WITH SCHEMA {schema_binding} AS SELECT * FROM emp"
                )

    def test_minus(self):
        self.validate_all(
            "SELECT * FROM db.table1 MINUS SELECT * FROM db.table2",
            write={
                "spark": "SELECT * FROM db.table1 EXCEPT SELECT * FROM db.table2",
                "databricks": "SELECT * FROM db.table1 EXCEPT SELECT * FROM db.table2",
            },
        )

    def test_string(self):
        for dialect in ("hive", "spark2", "spark", "databricks"):
            with self.subTest(f"Testing STRING() for {dialect}"):
                query = parse_one("STRING(a)", dialect=dialect)
                self.assertEqual(query.sql(dialect), "CAST(a AS STRING)")

    def test_binary_string(self):
        for dialect in ("spark2", "spark", "databricks"):
            with self.subTest(f"Testing HEX strings for {dialect}"):
                query = parse_one("X'ab'", dialect=dialect)
                self.assertEqual(query.sql(dialect), "X'ab'")

            with self.subTest(f"Testing empty HEX strings for {dialect}"):
                query = parse_one("X''", dialect=dialect)
                self.assertEqual(query.sql(dialect), "X''")

    def test_analyze(self):
        self.validate_identity("ANALYZE TABLE tbl COMPUTE STATISTICS NOSCAN")
        self.validate_identity("ANALYZE TABLE tbl COMPUTE STATISTICS FOR ALL COLUMNS")
        self.validate_identity("ANALYZE TABLE tbl COMPUTE STATISTICS FOR COLUMNS foo, bar")
        self.validate_identity("ANALYZE TABLE ctlg.db.tbl COMPUTE STATISTICS NOSCAN")
        self.validate_identity("ANALYZE TABLES COMPUTE STATISTICS NOSCAN")
        self.validate_identity("ANALYZE TABLES FROM db COMPUTE STATISTICS")
        self.validate_identity("ANALYZE TABLES IN db COMPUTE STATISTICS")
        self.validate_identity(
            "ANALYZE TABLE ctlg.db.tbl PARTITION(foo = 'foo', bar = 'bar') COMPUTE STATISTICS NOSCAN"
        )

    def test_transpile_annotated_exploded_column(self):
        from sqlglot.optimizer.annotate_types import annotate_types
        from sqlglot.optimizer.qualify import qualify

        for db_prefix in ("", "explode_view."):
            with self.subTest(f"Annotated exploded column with prefix: {db_prefix}."):
                sql = f"""
                    WITH test_table AS (
                      SELECT
                        12345 AS id_column,
                        ARRAY(
                          STRUCT('John' AS name, 30 AS age),
                          STRUCT('Mary' AS name, 20 AS age),
                          STRUCT('Mike' AS name, 80 AS age),
                          STRUCT('Dan' AS name, 50 AS age)
                        ) AS struct_column
                    )

                    SELECT
                        id_column,
                        {db_prefix}new_column.name,
                        {db_prefix}new_column.age
                    FROM test_table
                    LATERAL VIEW EXPLODE(struct_column) explode_view AS new_column
                """

                expr = self.parse_one(sql)
                qualified = qualify(expr, dialect="spark")
                annotated = annotate_types(qualified, dialect="spark")

                self.assertEqual(
                    annotated.sql("spark"),
                    "WITH `test_table` AS (SELECT 12345 AS `id_column`, ARRAY(STRUCT('John' AS `name`, 30 AS `age`), STRUCT('Mary' AS `name`, 20 AS `age`), STRUCT('Mike' AS `name`, 80 AS `age`), STRUCT('Dan' AS `name`, 50 AS `age`)) AS `struct_column`) SELECT `test_table`.`id_column` AS `id_column`, `explode_view`.`new_column`.`name` AS `name`, `explode_view`.`new_column`.`age` AS `age` FROM `test_table` AS `test_table` LATERAL VIEW EXPLODE(`test_table`.`struct_column`) explode_view AS `new_column`",
                )
                self.assertEqual(
                    annotated.sql("presto"),
                    """WITH "test_table" AS (SELECT 12345 AS "id_column", ARRAY[CAST(ROW('John', 30) AS ROW("name" VARCHAR, "age" INTEGER)), CAST(ROW('Mary', 20) AS ROW("name" VARCHAR, "age" INTEGER)), CAST(ROW('Mike', 80) AS ROW("name" VARCHAR, "age" INTEGER)), CAST(ROW('Dan', 50) AS ROW("name" VARCHAR, "age" INTEGER))] AS "struct_column") SELECT "test_table"."id_column" AS "id_column", "explode_view"."name" AS "name", "explode_view"."age" AS "age" FROM "test_table" AS "test_table" CROSS JOIN UNNEST("test_table"."struct_column") AS "explode_view"("name", "age")""",
                )

        with self.subTest("Annotated exploded column of a previous exploded column"):
            expr = self.parse_one(
                "WITH t AS (SELECT ARRAY(STRUCT(ARRAY(1, 2) AS a)) AS arr) "
                "SELECT x FROM t LATERAL VIEW EXPLODE(arr) t1 AS s LATERAL VIEW EXPLODE(s.a) t2 AS x"
            )
            annotated = annotate_types(qualify(expr, dialect="spark"), dialect="spark")

            self.assertEqual(
                annotated.sql("presto"),
                """WITH "t" AS (SELECT ARRAY[CAST(ROW(ARRAY[1, 2]) AS ROW("a" ARRAY(INTEGER)))] AS "arr") SELECT "t2"."x" AS "x" FROM "t" AS "t" CROSS JOIN UNNEST("t"."arr") AS "t1"("a") CROSS JOIN UNNEST("t1"."a") AS "t2"("x")""",
            )

    def test_ordered_percentiles(self):
        cont = "PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY x DESC)"
        disc = "PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY x DESC)"
        approx = "PERCENTILE_APPROX(x, 0.25)"
        source = "FROM VALUES (0), (10) AS t(x)"
        sql = f"SELECT {cont}, {disc} {source}"
        fallback = f"SELECT {approx}, {approx} {source}"
        self.validate_all(
            sql,
            read={"databricks": sql},
            write={
                "spark2": fallback,
                "spark, version=3.2": fallback,
                "spark, version=3.3": sql,
                "databricks, version=10.3": fallback,
                "databricks, version=10.4": f"SELECT {cont}, {approx} {source}",
                "databricks, version=11.3": sql,
                "databricks": sql,
            },
        )

    def test_approx_percentile(self):
        self.validate_all(
            "PERCENTILE_APPROX(DISTINCT col, 0.3)",
            read={
                "spark": "APPROX_PERCENTILE(DISTINCT col, 0.3)",
                "databricks": "APPROX_PERCENTILE(DISTINCT col, 0.3)",
            },
        )
        self.validate_all(
            "PERCENTILE_APPROX(DISTINCT col, 0.3, 200)",
            read={
                "spark": "APPROX_PERCENTILE(DISTINCT col, 0.3, 200)",
                "databricks": "APPROX_PERCENTILE(DISTINCT col, 0.3, 200)",
            },
        )

        approx_quantile_expr = self.validate_identity("PERCENTILE_APPROX(DISTINCT col, 0.3)")
        approx_quantile_expr.assert_is(exp.ApproxQuantile)
        approx_quantile_expr.this.assert_is(exp.Distinct)
        approx_quantile_expr.args.get("quantile").assert_is(exp.Literal)

        approx_quantile_expr = self.validate_identity("PERCENTILE_APPROX(DISTINCT col, 0.3, 200)")
        approx_quantile_expr.assert_is(exp.ApproxQuantile)
        approx_quantile_expr.this.assert_is(exp.Distinct)
        approx_quantile_expr.args.get("quantile").assert_is(exp.Literal)
        approx_quantile_expr.args.get("accuracy").assert_is(exp.Literal)

    def test_array_insert(self):
        self.validate_all(
            "SELECT ARRAY_INSERT(ARRAY('a', 'b', 'c'), 1, 'z')",
            read={
                "databricks": "SELECT ARRAY_INSERT(ARRAY('a', 'b', 'c'), 1, 'z')",
            },
            write={
                "databricks": "SELECT ARRAY_INSERT(ARRAY('a', 'b', 'c'), 1, 'z')",
                "spark": "SELECT ARRAY_INSERT(ARRAY('a', 'b', 'c'), 1, 'z')",
                "snowflake": "SELECT ARRAY_INSERT(['a', 'b', 'c'], 0, 'z')",
            },
        )
        self.validate_all(
            "SELECT ARRAY_INSERT(ARRAY('a', 'b', 'c'), -2, 'z')",
            read={
                "snowflake": "SELECT ARRAY_INSERT(['a', 'b', 'c'], -1, 'z')",
            },
            write={
                "snowflake": "SELECT ARRAY_INSERT(['a', 'b', 'c'], -1, 'z')",
            },
        )
        self.validate_all(
            "SELECT ARRAY_INSERT(ARRAY('a', 'b', 'c'), -1, 'z')",
            write={
                "snowflake": "SELECT ARRAY_INSERT(['a', 'b', 'c'], ARRAY_SIZE(['a', 'b', 'c']), 'z')",
            },
        )
        self.validate_all(
            "SELECT ARRAY_INSERT(ARRAY('a', 'b', 'c'), 3, 'z')",
            read={
                "snowflake": "SELECT ARRAY_INSERT(['a', 'b', 'c'], 2, 'z')",
            },
        )

    def test_array_slice(self):
        self.validate_all(
            "SLICE(x, 2, 3)",
            read={
                "clickhouse": "arraySlice(x, 2, 3)",
                "presto": "SLICE(x, 2, 3)",
                "spark": "SLICE(x, 2, 3)",
            },
        )

    def test_declare(self):
        self.validate_identity("DECLARE VAR x INT", "DECLARE x INT")
        self.validate_identity("DECLARE x INT")
        self.validate_identity("DECLARE VARIABLE myvar INT DEFAULT 5", "DECLARE myvar INT = 5")
        self.validate_identity("DECLARE x, y, z INT DEFAULT 1", "DECLARE x, y, z INT = 1")
        self.validate_identity("DECLARE x INT = 5")
        self.validate_identity("DECLARE five = 5")
        self.validate_identity("DECLARE OR REPLACE five = 55")
        self.validate_identity("DECLARE VARIABLE size DEFAULT 6", "DECLARE size = 6")
        self.validate_identity("DECLARE some_var STRING")

    def test_set_variable(self):
        self.validate_all(
            "SET VAR v = 5",
            write={
                "spark": "SET VARIABLE v = 5",
                "databricks": "SET VARIABLE v = 5",
            },
        )
        self.validate_all(
            "SET VARIABLE v = 5",
            write={
                "spark": "SET VARIABLE v = 5",
                "databricks": "SET VARIABLE v = 5",
            },
        )

        self.validate_all(
            "SET VARIABLE v = (SELECT MAX(c1) FROM VALUES (1), (2) AS T(c1))",
            write={
                "spark": "SET VARIABLE v = (SELECT MAX(c1) FROM VALUES (1), (2) AS T(c1))",
                "databricks": "SET VARIABLE v = (SELECT MAX(c1) FROM VALUES (1), (2) AS T(c1))",
            },
        )

        self.validate_all(
            "SET VARIABLE v = DEFAULT",
            write={
                "spark": "SET VARIABLE v = DEFAULT",
                "databricks": "SET VARIABLE v = DEFAULT",
            },
        )

        self.validate_all(
            "SET VARIABLE v1 = 1, v2 = '2'",
            write={
                "spark": "SET VARIABLE v1 = 1, v2 = '2'",
                "databricks": "SET VARIABLE v1 = 1, v2 = '2'",
            },
        )

        self.validate_all(
            "SET VARIABLE (v1, v2) = (SELECT 1, 2)",
            write={
                "spark": "SET VARIABLE (v1, v2) = (SELECT 1, 2)",
                "databricks": "SET VARIABLE (v1, v2) = (SELECT 1, 2)",
            },
        )

    def test_try_divide(self):
        self.validate_all(
            "SELECT TRY_DIVIDE(a, b)",
            read={
                "spark": "SELECT TRY_DIVIDE(a, b)",
                "databricks": "SELECT TRY_DIVIDE(a, b)",
            },
            write={
                "spark": "SELECT TRY_DIVIDE(a, b)",
                "databricks": "SELECT TRY_DIVIDE(a, b)",
                "snowflake": "SELECT IFF(b <> 0, a / b, NULL)",
                "duckdb": "SELECT CASE WHEN b <> 0 THEN a / b ELSE NULL END",
            },
        )

    def test_keywords_as_identifiers(self):
        self.validate_identity("SELECT TRANSFORM(arr, values -> values + 1) AS x FROM t")
        self.validate_identity(
            "SELECT AGGREGATE(arr, 0, (acc, values) -> acc + values) AS x FROM t"
        )
        self.validate_identity("SELECT values, insert FROM t WHERE insert > 0 AND values > 0")
        self.validate_identity("SELECT COALESCE(values, 0), x IN (values + 1, 2) FROM t")
        self.validate_identity("SELECT 5 AS insert, 6 AS values")
        self.validate_identity(
            "SELECT x insert FROM t insert", "SELECT x AS insert FROM t AS insert"
        )
        self.validate_identity(
            "FROM x t INSERT OVERWRITE TABLE a SELECT k INSERT INTO b SELECT v",
            "FROM x AS t INSERT OVERWRITE TABLE a SELECT k INSERT INTO b SELECT v",
        )
        self.validate_identity("VALUES -1, -2 LIMIT 1", "VALUES (-1), (-2) LIMIT 1")
        self.validate_identity(
            "SELECT EXISTS(VALUES -1), EXISTS(VALUES ARRAY(1)), 2 IN (VALUES -1) FROM t",
            "SELECT EXISTS(VALUES (-1)), EXISTS(VALUES (ARRAY(1))), 2 IN (VALUES - 1) FROM t",
        )
        self.validate_identity(
            "SELECT FIRST(values IGNORE NULLS) FROM t", "SELECT FIRST(values) IGNORE NULLS FROM t"
        )
        self.validate_identity(
            "SELECT -1 IN (VALUES -1 UNION ALL SELECT 2), 2 IN (VALUES -1, 1 UNION ALL SELECT 2)",
            "SELECT -1 IN (SELECT * FROM VALUES (-1) AS _values UNION ALL SELECT 2), "
            "2 IN (SELECT * FROM VALUES (-1), (1) AS _values UNION ALL SELECT 2)",
        )
        self.validate_identity(
            "SELECT 1 IN (VALUES CASE WHEN TRUE THEN 1 ELSE 0 END UNION ALL SELECT 2), "
            "TRUE IN (VALUES NOT FALSE UNION ALL SELECT FALSE), "
            "CURRENT_DATE IN (VALUES CURRENT_DATE UNION ALL SELECT DATE '2020-01-01'), "
            "INTERVAL 1 DAY IN (VALUES INTERVAL 1 DAY UNION ALL SELECT INTERVAL 2 DAY), "
            "-2 IN (VALUES ~1 UNION ALL SELECT 2), "
            "1 IN (VALUES CAST(1 AS INT) UNION ALL SELECT 2), "
            "DATE '2020-01-01' IN (VALUES DATE '2020-01-01' UNION ALL SELECT DATE '2020-01-02')",
            "SELECT 1 IN (SELECT * FROM VALUES (CASE WHEN TRUE THEN 1 ELSE 0 END) AS _values UNION ALL SELECT 2), "
            "TRUE IN (SELECT * FROM VALUES (NOT FALSE) AS _values UNION ALL SELECT FALSE), "
            "CURRENT_DATE IN (SELECT * FROM VALUES (CURRENT_DATE) AS _values UNION ALL SELECT CAST('2020-01-01' AS DATE)), "
            "INTERVAL '1' DAY IN (SELECT * FROM VALUES (INTERVAL '1' DAY) AS _values UNION ALL SELECT INTERVAL '2' DAY), "
            "-2 IN (SELECT * FROM VALUES (~1) AS _values UNION ALL SELECT 2), "
            "1 IN (SELECT * FROM VALUES (CAST(1 AS INT)) AS _values UNION ALL SELECT 2), "
            "CAST('2020-01-01' AS DATE) IN (SELECT * FROM VALUES (CAST('2020-01-01' AS DATE)) AS _values UNION ALL SELECT CAST('2020-01-02' AS DATE))",
        )
        self.validate_identity(
            "WITH a AS (VALUES ARRAY(1)) SELECT * FROM a",
            "WITH a AS (SELECT * FROM VALUES (ARRAY(1)) AS _values) SELECT * FROM a",
        )
        self.validate_identity(
            "FROM x INSERT OVERWRITE TABLE a SELECT k GROUP BY k WITH ROLLUP INSERT INTO b SELECT v"
        )

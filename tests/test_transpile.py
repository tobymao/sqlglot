import os
import unittest
from unittest import mock

from sqlglot import Dialect, exp, parse_one, transpile
from sqlglot.errors import ErrorLevel, ParseError, UnsupportedError
from sqlglot.optimizer.annotate_types import annotate_types
from sqlglot.optimizer.qualify import qualify
from sqlglot.parser import logger as parser_logger
from tests.helpers import (
    assert_logger_contains,
    load_sql_fixture_pairs,
    load_sql_fixtures,
)


def _typed(sql, dialect, schema=None):
    query = qualify(parse_one(sql, read=dialect), schema=schema, dialect=dialect, identify=False)
    return annotate_types(query, schema=schema, dialect=dialect)


class TestTranspile(unittest.TestCase):
    file_dir = os.path.dirname(__file__)
    fixtures_dir = os.path.join(file_dir, "fixtures")
    maxDiff = None

    def validate(self, sql, target, **kwargs):
        self.assertEqual(transpile(sql, **kwargs)[0], target)

    def test_transpile_with_schema(self):
        sql = "SELECT MD5(s) AS digest FROM t"
        for dtype, arg in (("STRING", "CAST(s AS VARBINARY)"), ("BINARY", "s")):
            with self.subTest(dtype=dtype):
                self.assertEqual(
                    transpile(sql, read="spark", write="trino", schema={"t": {"s": dtype}}),
                    [f"SELECT LOWER(TO_HEX(MD5({arg}))) AS digest FROM t"],
                )
        self.assertEqual(
            transpile(sql, read="spark", write="trino"),
            ["SELECT LOWER(TO_HEX(MD5(CAST(s AS VARBINARY)))) AS digest FROM t"],
        )
        athena = Dialect.get_or_raise("athena").parse("SELECT n FROM t", schema={"t": {"n": "INT"}})
        self.assertTrue(athena[0].selects[0].is_type(exp.DType.INT))

        # Types reach columns that qualify rewrites, e.g. struct fields and lateral aliases
        self.assertEqual(
            transpile(
                "SELECT MD5(p.s) FROM (SELECT NAMED_STRUCT('s', 'abc') AS p) t",
                read="spark",
                write="trino",
                schema={},
            ),
            [
                "SELECT LOWER(TO_HEX(MD5(CAST(p.s AS VARBINARY)))) FROM (SELECT CAST(ROW('abc') AS ROW(s VARCHAR)) AS p) AS t"
            ],
        )
        for sql, expected in (
            ("SELECT [42, 17] AS a, a[1]", "SELECT ARRAY(42, 17) AS a, a[0]"),
            ("SELECT [42] AS a, COALESCE(a, a)[1]", "SELECT ARRAY(42) AS a, COALESCE(a, a)[0]"),
            ("SELECT [[42]] AS a, a[1][1]", "SELECT ARRAY(ARRAY(42)) AS a, a[0][0]"),
        ):
            with self.subTest(sql=sql):
                self.assertEqual(
                    transpile(sql, read="duckdb", write="spark", schema={}), [expected]
                )

        for sql in (
            "SELECT [42, 17] AS a, COALESCE(a, a) AS b",
            "SELECT [42, 17] AS a, [a, a] AS b",
        ):
            with self.subTest(sql=sql):
                columns = list(parse_one(sql, read="duckdb", schema={}).find_all(exp.Column))
                self.assertEqual(len(columns), 2)
                self.assertTrue(all(column.is_type("ARRAY<INT>") for column in columns))

        star = parse_one(
            "SELECT *, p.s FROM (SELECT NAMED_STRUCT('s', 'abc') AS p) t", read="spark", schema={}
        )
        self.assertTrue(star.selects[1].is_type(exp.DType.VARCHAR))

        # Stars on both sides of a struct field leave its position ambiguous, so it stays untyped
        stars = parse_one(
            "SELECT p.*, p.s, t.* FROM (SELECT STRUCT('abc' AS s, 9 AS n) AS p, 1 AS u, 2 AS v) t",
            read="bigquery",
            schema={},
        )
        self.assertIsNone(stars.selects[1].type)

        # A GROUP BY alias is replaced by its ordinal, which is not the aliased value
        grouped = parse_one(
            "SELECT 'abc' AS a, COUNT(*) FROM (VALUES (1)) t(u) GROUP BY a",
            read="duckdb",
            schema={},
        )
        self.assertIsNone(grouped.args["group"].expressions[0].type)

        # The schema only adds types, so unknown columns stay unqualified and untyped
        for sql in ("SELECT 1, ARRAY(1)[0] FROM t", "SELECT STRUCT(a, b) FROM t"):
            with self.subTest(sql=sql):
                self.assertEqual(
                    transpile(sql, read="spark", write="trino", schema={}),
                    transpile(sql, read="spark", write="trino"),
                )

    def test_weird_chars(self):
        self.assertEqual(transpile("0Êß")[0], "0 AS Êß")
        self.assertEqual(
            # Ideographic space after SELECT (\u3000)
            transpile("SELECT　* FROM t WHERE c = 1")[0],
            "SELECT * FROM t WHERE c = 1",
        )

    def test_alias(self):
        self.assertEqual(transpile("SELECT SUM(y) KEEP")[0], "SELECT SUM(y) AS KEEP")
        self.assertEqual(transpile("SELECT 1 overwrite")[0], "SELECT 1 AS overwrite")
        self.assertEqual(transpile("SELECT 1 is")[0], "SELECT 1 AS is")
        self.assertEqual(transpile("SELECT 1 current_time")[0], "SELECT 1 AS current_time")
        self.assertEqual(
            transpile("SELECT 1 current_timestamp")[0], "SELECT 1 AS current_timestamp"
        )
        self.assertEqual(transpile("SELECT 1 current_date")[0], "SELECT 1 AS current_date")
        self.assertEqual(transpile("SELECT 1 current_datetime")[0], "SELECT 1 AS current_datetime")
        self.assertEqual(transpile("SELECT 1 row")[0], "SELECT 1 AS row")

        self.assertEqual(
            transpile("SELECT 1 FROM a.b.table1 t UNPIVOT((c3) FOR c4 IN (a, b))")[0],
            "SELECT 1 FROM a.b.table1 AS t UNPIVOT((c3) FOR c4 IN (a, b))",
        )

        for key in ("union", "from", "join"):
            with self.subTest(f"alias {key}"):
                self.validate(f"SELECT x AS {key}", f"SELECT x AS {key}")
                self.validate(f'SELECT x "{key}"', f'SELECT x AS "{key}"')

                with self.assertRaises(ParseError):
                    self.validate(f"SELECT x {key}", "")

    def test_unary(self):
        self.validate("+++1", "1")
        self.validate("+-1", "-1")
        self.validate("+- - -1", "- - -1")

    def test_paren(self):
        with self.assertRaises(ParseError):
            transpile("1 + (2 + 3")
            transpile("select f(")

    def test_some(self):
        self.validate(
            "SELECT * FROM x WHERE a = SOME (SELECT 1)",
            "SELECT * FROM x WHERE a = ANY(SELECT 1)",
        )

    def test_leading_comma(self):
        self.validate(
            "SELECT a, b, c FROM (SELECT a, b, c FROM t)",
            "SELECT\n"
            "    a\n"
            "    , b\n"
            "    , c\n"
            "FROM (\n"
            "    SELECT\n"
            "        a\n"
            "        , b\n"
            "        , c\n"
            "    FROM t\n"
            ")",
            leading_comma=True,
            pretty=True,
            pad=4,
            indent=4,
        )
        self.validate(
            "SELECT FOO, BAR, BAZ",
            "SELECT\n  FOO\n  , BAR\n  , BAZ",
            leading_comma=True,
            pretty=True,
        )
        self.validate(
            "SELECT FOO, /*x*/\nBAR, /*y*/\nBAZ",
            "SELECT\n  FOO /* x */\n  , BAR /* y */\n  , BAZ",
            leading_comma=True,
            pretty=True,
        )
        # without pretty, this should be a no-op
        self.validate(
            "SELECT FOO, BAR, BAZ",
            "SELECT FOO, BAR, BAZ",
            leading_comma=True,
        )

    def test_space(self):
        self.validate("SELECT MIN(3)>MIN(2)", "SELECT MIN(3) > MIN(2)")
        self.validate("SELECT MIN(3)>=MIN(2)", "SELECT MIN(3) >= MIN(2)")
        self.validate("SELECT 1>0", "SELECT 1 > 0")
        self.validate("SELECT 3>=3", "SELECT 3 >= 3")
        self.validate("SELECT a\r\nFROM b", "SELECT a FROM b")

    def test_comments(self):
        self.validate(
            "select /* asfd /* asdf */ asdf */ 1",
            "/* asfd / * asdf * / asdf */ SELECT 1",
        )
        self.validate(
            "SELECT c /* foo */ AS alias",
            "SELECT c AS alias /* foo */",
        )
        self.validate(
            "SELECT c AS /* foo */ (a, b, c) FROM t",
            "SELECT c AS (a, b, c) /* foo */ FROM t",
        )
        self.validate(
            "SELECT a FROM t GROUP /* c */ BY a ORDER -- d\nBY a",
            "SELECT a FROM t /* c */ GROUP BY a /* d */ ORDER BY a",
        )
        self.validate(
            "SELECT ROW_NUMBER() OVER (PARTITION /* c */ BY a) FROM t",
            "SELECT ROW_NUMBER() OVER (PARTITION BY a /* c */) FROM t",
        )
        self.validate(
            "SELECT ROW_NUMBER() OVER (PARTITION BY /* c */ a) FROM t",
            "SELECT ROW_NUMBER() OVER (PARTITION BY a /* c */) FROM t",
        )
        self.validate(
            "SELECT CAST(x AS TIMESTAMP WITH /* c */ LOCAL TIME ZONE)",
            "SELECT CAST(x AS TIMESTAMPLTZ) /* c */",
        )
        self.validate(
            "SELECT CAST(x AS TIMESTAMP WITH /* a */ LOCAL /* b */ TIME ZONE)",
            "SELECT CAST(x AS TIMESTAMPLTZ) /* a */ /* b */",
        )
        self.validate(
            "SELECT CAST(x AS TIMESTAMP WITH TIME /* c */ ZONE)",
            "SELECT CAST(x AS TIMESTAMPTZ) /* c */",
        )
        self.validate(
            "SELECT CAST(x AS TIMESTAMP WITH TIME ZONE /* c */)",
            "SELECT CAST(x AS TIMESTAMPTZ) /* c */",
        )
        self.validate(
            "SELECT * FROM t ORDER BY a /* c */ NULLS LAST",
            "SELECT * FROM t ORDER BY a /* c */ NULLS LAST",
        )
        self.validate(
            "SELECT * FROM t1\n/*x*/\nUNION ALL SELECT * FROM t2",
            "SELECT * FROM t1 /* x */ UNION ALL SELECT * FROM t2",
        )
        self.validate(
            "/* comment */ SELECT * FROM a UNION SELECT * FROM b",
            "/* comment */ SELECT * FROM a UNION SELECT * FROM b",
        )
        self.validate(
            "SELECT * FROM t1\n/*x*/\nINTERSECT ALL SELECT * FROM t2",
            "SELECT * FROM t1 /* x */ INTERSECT ALL SELECT * FROM t2",
        )
        self.validate(
            "SELECT\n  foo\n/* comments */\n;",
            "SELECT foo /* comments */",
        )
        self.validate(
            "SELECT * FROM a INNER /* comments */ JOIN b",
            "SELECT * FROM a /* comments */ INNER JOIN b",
        )
        self.validate(
            "SELECT * FROM a LEFT /* comment 1 */ OUTER /* comment 2 */ JOIN b",
            "SELECT * FROM a /* comment 1 */ /* comment 2 */ LEFT OUTER JOIN b",
        )
        self.validate(
            "SELECT CASE /* test */ WHEN a THEN b ELSE c END",
            "SELECT CASE WHEN a THEN b ELSE c END /* test */",
        )
        self.validate("SELECT 1 /*/2 */", "SELECT 1 /* /2 */")
        self.validate("SELECT */*comment*/", "SELECT * /* comment */")
        self.validate(
            "SELECT * FROM table /*comment 1*/ /*comment 2*/",
            "SELECT * FROM table /* comment 1 */ /* comment 2 */",
        )
        self.validate("SELECT 1 FROM foo -- comment", "SELECT 1 FROM foo /* comment */")
        self.validate(
            "SELECT * FROM\n/* comment */\ndb.schema1.tbl PIVOT (SUM(a) FOR b IN ('x', 'y'))",
            "SELECT * FROM db.schema1.tbl PIVOT(SUM(a) FOR b IN ('x', 'y')) /* comment */",
        )
        self.validate("SELECT --+5\nx FROM foo", "/* +5 */ SELECT x FROM foo")
        self.validate("SELECT --!5\nx FROM foo", "/* !5 */ SELECT x FROM foo")
        self.validate(
            "SELECT 1 /* inline */ FROM foo -- comment",
            "SELECT 1 /* inline */ FROM foo /* comment */",
        )
        self.validate(
            "SELECT FUN(x) /*x*/, [1,2,3] /*y*/", "SELECT FUN(x) /* x */, ARRAY(1, 2, 3) /* y */"
        )
        self.validate(
            """
            SELECT 1 -- comment
            FROM foo -- comment
            """,
            "SELECT 1 /* comment */ FROM foo /* comment */",
        )
        self.validate(
            """
            SELECT 1 /* big comment
             like this */
            FROM foo -- comment
            """,
            """SELECT 1 /* big comment
             like this */ FROM foo /* comment */""",
        )
        self.validate(
            "select x from foo --       x",
            "SELECT x FROM foo /*       x */",
        )
        self.validate(
            """select x, --
            from foo""",
            "SELECT x FROM foo",
        )
        self.validate(
            """
-- comment 1
-- comment 2
-- comment 3
SELECT * FROM foo
            """,
            "/* comment 1 */ /* comment 2 */ /* comment 3 */ SELECT * FROM foo",
        )
        self.validate(
            """
-- comment 1
-- comment 2
-- comment 3
SELECT * FROM foo""",
            """/* comment 1 */
/* comment 2 */
/* comment 3 */
SELECT
  *
FROM foo""",
            pretty=True,
        )
        self.validate(
            """
SELECT * FROM tbl /*line1
line2
line3*/ /*another comment*/ where 1=1 -- comment at the end""",
            """SELECT * FROM tbl /* line1
line2
line3 */ /* another comment */ WHERE 1 = 1 /* comment at the end */""",
        )
        self.validate(
            """
SELECT * FROM tbl /*line1
line2
line3*/ /*another comment*/ where 1=1 -- comment at the end""",
            """SELECT
  *
FROM tbl /* line1
line2
line3 */ /* another comment */
WHERE
  1 = 1 /* comment at the end */""",
            pretty=True,
        )
        self.validate(
            """
            /* multi
               line
               comment
            */
            SELECT
              tbl.cola /* comment 1 */ + tbl.colb /* comment 2 */,
              CAST(x AS CHAR), # comment 3
              y               -- comment 4
            FROM
              bar /* comment 5 */,
              tbl #          comment 6
            """,
            """/* multi
               line
               comment
            */
SELECT
  tbl.cola /* comment 1 */ + tbl.colb /* comment 2 */,
  CAST(x AS CHAR), /* comment 3 */
  y /* comment 4 */
FROM bar /* comment 5 */, tbl /*          comment 6 */""",
            read="mysql",
            pretty=True,
        )
        self.validate(
            """
            SELECT a FROM b
            WHERE foo
            -- comment 1
            AND bar
            -- comment 2
            AND bla
            -- comment 3
            LIMIT 10
            ;
            """,
            "SELECT a FROM b WHERE foo AND /* comment 1 */ bar AND /* comment 2 */ bla LIMIT 10 /* comment 3 */",
        )
        self.validate(
            """
            SELECT a FROM b WHERE foo
            -- comment 1
            """,
            "SELECT a FROM b WHERE foo /* comment 1 */",
        )
        self.validate(
            """
            select a
            -- from
            from b
            -- where
            where foo
            -- comment 1
            and bar
            -- comment 2
            and bla
            """,
            """SELECT
  a
/* from */
FROM b
/* where */
WHERE
  foo AND /* comment 1 */ bar AND /* comment 2 */ bla""",
            pretty=True,
        )
        self.validate(
            """
            -- test
            WITH v AS (
              SELECT
                1 AS literal
            )
            SELECT
              *
            FROM v
            """,
            """/* test */
WITH v AS (
  SELECT
    1 AS literal
)
SELECT
  *
FROM v""",
            pretty=True,
        )
        self.validate(
            "(/* 1 */ 1 ) /* 2 */",
            "(1) /* 1 */ /* 2 */",
        )
        self.validate(
            "select * from t where not a in (23) /*test*/ and b in (14)",
            "SELECT * FROM t WHERE NOT a IN (23) /* test */ AND b IN (14)",
        )
        self.validate(
            "select * from t where a in (23) /*test*/ and b in (14)",
            "SELECT * FROM t WHERE a IN (23) /* test */ AND b IN (14)",
        )
        self.validate(
            "select * from t where ((condition = 1)/*test*/)",
            "SELECT * FROM t WHERE ((condition = 1) /* test */)",
        )
        self.validate(
            "SELECT 1 // hi this is a comment",
            "SELECT 1 /* hi this is a comment */",
            read="snowflake",
        )
        self.validate(
            "-- comment\nDROP TABLE IF EXISTS foo",
            "/* comment */ DROP TABLE IF EXISTS foo",
        )
        self.validate(
            """
            -- comment1
            -- comment2

            -- comment3
            DROP TABLE IF EXISTS db.tba
            """,
            """/* comment1 */
/* comment2 */
/* comment3 */
DROP TABLE IF EXISTS db.tba""",
            pretty=True,
        )
        self.validate(
            """
            -- comment4
            CREATE TABLE db.tba AS
            SELECT a, b, c
            FROM tb_01
            WHERE
            -- comment5
              a = 1 AND b = 2 --comment6
              -- and c = 1
            -- comment7
            ;
            """,
            """/* comment4 */
CREATE TABLE db.tba AS
SELECT
  a,
  b,
  c
FROM tb_01
WHERE
  a /* comment5 */ = 1 AND b = 2 /* comment6 */ /* and c = 1 */ /* comment7 */""",
            pretty=True,
        )
        self.validate(
            """
            SELECT
               -- This is testing comments
                col,
            -- 2nd testing comments
            CASE WHEN a THEN b ELSE c END as d
            FROM t
            """,
            """SELECT
  col, /* This is testing comments */
  CASE WHEN a THEN b ELSE c END AS d /* 2nd testing comments */
FROM t""",
            pretty=True,
        )
        self.validate(
            """
            SELECT * FROM a
            -- comments
            INNER JOIN b
            """,
            """SELECT
  *
FROM a
/* comments */
INNER JOIN b""",
            pretty=True,
        )
        self.validate(
            "SELECT * FROM a LEFT /* comment 1 */ OUTER /* comment 2 */ JOIN b",
            """SELECT
  *
FROM a
/* comment 1 */
/* comment 2 */
LEFT OUTER JOIN b""",
            pretty=True,
        )
        self.validate(
            "SELECT\n  a /* sqlglot.meta case_sensitive */ -- noqa\nFROM tbl",
            """SELECT
  a /* sqlglot.meta case_sensitive */ /* noqa */
FROM tbl""",
            pretty=True,
        )
        self.validate(
            """
SELECT
  'hotel1' AS hotel,
  *
FROM dw_1_dw_1_1.exactonline_1.transactionlines
/*
    UNION ALL
    SELECT
      'Thon Partner Hotel Jølster' AS hotel,
      name,
      date,
      CAST(identifier AS VARCHAR) AS identifier,
      value
    FROM d2o_889_oupjr_1348.public.accountvalues_forecast
*/
UNION ALL
SELECT
  'hotel2' AS hotel,
  *
FROM dw_1_dw_1_1.exactonline_2.transactionlines""",
            """SELECT
  'hotel1' AS hotel,
  *
FROM dw_1_dw_1_1.exactonline_1.transactionlines
/*
    UNION ALL
    SELECT
      'Thon Partner Hotel Jølster' AS hotel,
      name,
      date,
      CAST(identifier AS VARCHAR) AS identifier,
      value
    FROM d2o_889_oupjr_1348.public.accountvalues_forecast
*/
UNION ALL
SELECT
  'hotel2' AS hotel,
  *
FROM dw_1_dw_1_1.exactonline_2.transactionlines""",
            pretty=True,
        )
        self.validate(
            """/* The result of  some calculations
 */
with
    base as (
        select
            sum(sb.hep_amount) as hep_amount,
            -- I AM REMOVED
            sum(sb.hep_budget)
            /* Budget defined in sharepoint */
            as blub
            , 1 as bla
        from gold.data_budget sb
        group by all
    )
select
    *
from base
""",
            """/* The result of  some calculations
 */
WITH base AS (
  SELECT
    SUM(sb.hep_amount) AS hep_amount,
    SUM(sb.hep_budget) /* I AM REMOVED */ AS blub, /* Budget defined in sharepoint */
    1 AS bla
  FROM gold.data_budget AS sb
  GROUP BY ALL
)
SELECT
  *
FROM base""",
            pretty=True,
        )
        self.validate(
            """-- comment
SOME_FUNC(arg IGNORE NULLS)
  OVER (PARTITION BY foo ORDER BY bla) AS col""",
            "SOME_FUNC(arg IGNORE NULLS) OVER (PARTITION BY foo ORDER BY bla) AS col /* comment */",
            pretty=True,
        )
        self.validate(
            """
            SELECT *
            FROM x
            INNER JOIN y
            -- inner join z
            LEFT JOIN z using (id)
            using (id)
            """,
            """SELECT
  *
FROM x
INNER JOIN y
  /* inner join z */
  LEFT JOIN z
    USING (id)
  USING (id)""",
            pretty=True,
        )
        self.validate(
            """with x as (
  SELECT *
  /*
NOTE: LEFT JOIN because blah blah blah
  */
  FROM a
)
select * from x""",
            """WITH x AS (
  SELECT
    *
  /*
NOTE: LEFT JOIN because blah blah blah
  */
  FROM a
)
SELECT
  *
FROM x""",
            pretty=True,
        )

        self.validate(
            """SELECT X FROM  catalog.db.table WHERE Y
        --
        AND Z""",
            """SELECT X FROM catalog.db.table WHERE Y AND Z""",
        )
        self.validate(
            """with a as /* comment */ ( select * from b) select * from a""",
            """WITH a /* comment */ AS (SELECT * FROM b) SELECT * FROM a""",
        )
        self.validate(
            """
  -- comment at the top
WITH
-- comment for tbl1
tbl1 AS (SELECT 1)
-- comment for tbl2
, tbl2 AS (SELECT 2)
-- comment for tbl3
, tbl3 AS (SELECT 3)
-- comment for final select
SELECT * FROM tbl1""",
            """/* comment at the top */
WITH tbl1 /* comment for tbl1 */ AS (
  SELECT
    1
), tbl2 /* comment for tbl2 */ AS (
  SELECT
    2
), tbl3 /* comment for tbl3 */ AS (
  SELECT
    3
)
/* comment for final select */
SELECT
  *
FROM tbl1""",
            pretty=True,
        )

        self.validate(
            """
            WITH x /* a */ AS (
              SELECT 2 AS n /* b */
              FROM (/* c */ SELECT /* c2 */ a /* d */ FROM t) AS x
            )
            SELECT * FROM x /* e */
            WHERE n >= (/* f */ SELECT MAX(x) FROM t)
            ORDER BY n /* g */
            -- h
            """,
            """WITH x /* a */ AS (
  SELECT
    2 AS n /* b */
  FROM (
    /* c */
    /* c2 */
    SELECT
      a /* d */
    FROM t
  ) AS x
)
SELECT
  *
FROM x /* e */
WHERE
  n >= (
    SELECT
      MAX(x)
    FROM t
  ) /* f */
ORDER BY
  n /* g */ /* h */""",
            pretty=True,
        )

        # Round-trip stress: multiple trailing comments on the same expression must
        # stay space-separated (same line) in pretty mode. Re-parsing would otherwise
        # detach the later ones onto the next token.
        self.validate(
            "SELECT a /* foo */ /* bar */ FROM tbl",
            """SELECT
  a /* foo */ /* bar */
FROM tbl""",
            pretty=True,
        )
        self.validate(
            "SELECT x FROM t WHERE x = 1 /* a */ /* b */ /* c */",
            """SELECT
  x
FROM t
WHERE
  x = 1 /* a */ /* b */ /* c */""",
            pretty=True,
        )

        self.validate(
            """SELECT
  *
FROM x
WHERE
  a = 1 AND /*
  hello
  world
*/ 1 = 0""",
            """SELECT
  *
FROM x
WHERE
  a = 1 AND /*
  hello
  world
*/ 1 = 0""",
            pretty=True,
        )
        self.validate(
            """SELECT
  *
FROM x
WHERE
  a = 1
  AND /*
  line1

  line3
*/ b = 2""",
            """SELECT
  *
FROM x
WHERE
  a = 1
  AND /*
  line1

  line3
*/ b = 2""",
            pretty=True,
        )

    def test_comment_single_line_with_block_close(self):
        # Single-line comments containing */ must be escaped when converted to block comments,
        # otherwise the */ prematurely closes the block comment and turns comment text into SQL.
        self.validate(
            "-- aa */ SELECT * FROM secret_table --\nSELECT 1",
            "/* aa * / SELECT * FROM secret_table -- */ SELECT 1",
        )
        self.validate(
            "-- comment */ DROP TABLE users --\nSELECT 1",
            "/* comment * / DROP TABLE users -- */ SELECT 1",
        )
        # Nested block comments have their inner markers escaped to prevent misparse on re-emit
        self.validate(
            "SELECT c /* c1 /* c2 */ c3 */",
            "SELECT c /* c1 / * c2 * / c3 */",
        )
        self.validate(
            "SELECT c /* c1 /* c2 /* c3 */ */ */",
            "SELECT c /* c1 / * c2 / * c3 * / * / */",
        )

    def test_types(self):
        self.validate("INT 1", "CAST(1 AS INT)")
        self.validate("VARCHAR 'x' y", "CAST('x' AS VARCHAR) AS y")
        self.validate("STRING 'x' y", "CAST('x' AS TEXT) AS y")
        self.validate("x::INT", "CAST(x AS INT)")
        self.validate("x::INTEGER", "CAST(x AS INT)")
        self.validate("x::INT y", "CAST(x AS INT) AS y")
        self.validate("x::INT AS y", "CAST(x AS INT) AS y")
        self.validate("x::INT::BOOLEAN", "CAST(CAST(x AS INT) AS BOOLEAN)")
        self.validate("interval::int", "CAST(interval AS INT)")
        self.validate("x::user_defined_type", "CAST(x AS user_defined_type)")
        self.validate("CAST(x::INT AS BOOLEAN)", "CAST(CAST(x AS INT) AS BOOLEAN)")
        self.validate("CAST(x AS INT)::BOOLEAN", "CAST(CAST(x AS INT) AS BOOLEAN)")

        with self.assertRaises(ParseError):
            transpile("x::z", read="clickhouse")

    def test_not_range(self):
        self.validate("a NOT LIKE b", "a NOT LIKE b")
        self.validate("a NOT BETWEEN b AND c", "NOT a BETWEEN b AND c")
        self.validate("a NOT IN (1, 2)", "NOT a IN (1, 2)")
        self.validate("a IS NOT NULL", "NOT a IS NULL")
        self.validate("a LIKE TEXT 'y'", "a LIKE CAST('y' AS TEXT)")

    def test_extract(self):
        self.validate(
            "EXTRACT(day FROM '2020-01-01'::TIMESTAMP)",
            "EXTRACT(DAY FROM CAST('2020-01-01' AS TIMESTAMP))",
        )
        self.validate(
            "EXTRACT(timezone FROM '2020-01-01'::TIMESTAMP)",
            "EXTRACT(TIMEZONE FROM CAST('2020-01-01' AS TIMESTAMP))",
        )
        self.validate(
            "EXTRACT(year FROM '2020-01-01'::TIMESTAMP WITH TIME ZONE)",
            "EXTRACT(YEAR FROM CAST('2020-01-01' AS TIMESTAMPTZ))",
        )
        self.validate(
            "extract(month from '2021-01-31'::timestamp without time zone)",
            "EXTRACT(MONTH FROM CAST('2021-01-31' AS TIMESTAMP))",
        )
        self.validate("extract(week from current_date + 2)", "EXTRACT(WEEK FROM CURRENT_DATE + 2)")
        self.validate(
            "EXTRACT(minute FROM datetime1 - datetime2)",
            "EXTRACT(MINUTE FROM datetime1 - datetime2)",
        )

    def test_if(self):
        self.validate(
            "SELECT IF(a > 1, 1, 0) FROM foo",
            "SELECT CASE WHEN a > 1 THEN 1 ELSE 0 END FROM foo",
        )
        self.validate(
            "SELECT IF a > 1 THEN b END",
            "SELECT CASE WHEN a > 1 THEN b END",
        )
        self.validate(
            "SELECT IF a > 1 THEN b ELSE c END",
            "SELECT CASE WHEN a > 1 THEN b ELSE c END",
        )
        self.validate("SELECT IF(a > 1, 1) FROM foo", "SELECT CASE WHEN a > 1 THEN 1 END FROM foo")

    def test_with(self):
        self.validate(
            "WITH a AS (SELECT 1) WITH b AS (SELECT 2) SELECT *",
            "WITH a AS (SELECT 1), b AS (SELECT 2) SELECT *",
        )
        self.validate(
            "WITH a AS (SELECT 1), WITH b AS (SELECT 2) SELECT *",
            "WITH a AS (SELECT 1), b AS (SELECT 2) SELECT *",
        )
        self.validate(
            "WITH A(filter) AS (VALUES 1, 2, 3) SELECT * FROM A WHERE filter >= 2",
            "WITH A(filter) AS (SELECT * FROM (VALUES (1), (2), (3)) AS _values) SELECT * FROM A WHERE filter >= 2",
            read="presto",
        )
        self.validate(
            "SELECT 1 UNION ALL VALUES (2)",
            "SELECT 1 UNION ALL SELECT * FROM (VALUES (2)) AS _values",
        )
        self.validate(
            "VALUES (1) AS v(a) UNION ALL SELECT 2",
            "SELECT * FROM (VALUES (1)) AS v(a) UNION ALL SELECT 2",
        )
        self.validate(
            "VALUES (1) UNION SELECT * FROM x",
            "SELECT * FROM (VALUES (1)) AS _values UNION SELECT * FROM x",
        )
        self.validate(
            "WITH RECURSIVE T(n) AS (VALUES (1) UNION ALL SELECT n + 1 FROM t WHERE n < 100) SELECT SUM(n) FROM t",
            "WITH RECURSIVE T(n) AS (SELECT * FROM (VALUES (1)) AS _values UNION ALL SELECT n + 1 FROM t WHERE n < 100) SELECT SUM(n) FROM t",
        )
        self.validate(
            "WITH c AS (VALUES (2), (3) ORDER BY 1 DESC LIMIT 1) SELECT * FROM c",
            "WITH c AS (SELECT * FROM (VALUES (2), (3)) AS _values ORDER BY 1 DESC LIMIT 1) SELECT * FROM c",
        )
        self.validate(
            "SELECT BOOL_OR(a > 10) FROM (VALUES 1, 2, 15) AS T(a)",
            "SELECT BOOL_OR(a > 10) FROM (VALUES (1), (2), (15)) AS T(a)",
            read="presto",
        )

    def test_alter(self):
        self.validate(
            "ALTER TABLE integers ADD k INTEGER",
            "ALTER TABLE integers ADD COLUMN k INT",
        )
        self.validate(
            "ALTER TABLE integers ALTER i TYPE VARCHAR",
            "ALTER TABLE integers ALTER COLUMN i SET DATA TYPE VARCHAR",
        )
        self.validate(
            "ALTER TABLE integers ALTER i TYPE VARCHAR COLLATE foo USING bar",
            "ALTER TABLE integers ALTER COLUMN i SET DATA TYPE VARCHAR COLLATE foo USING bar",
        )

    def test_time(self):
        self.validate("INTERVAL '1 day'", "INTERVAL '1' DAY")
        self.validate("INTERVAL '1 days' * 5", "INTERVAL '1' DAYS * 5")
        self.validate("5 * INTERVAL '1 day'", "5 * INTERVAL '1' DAY")
        self.validate("INTERVAL 1 day", "INTERVAL '1' DAY")
        self.validate("INTERVAL 2 months", "INTERVAL '2' MONTHS")
        self.validate("TIMESTAMP '2020-01-01'", "CAST('2020-01-01' AS TIMESTAMP)")
        self.validate("TIMESTAMP WITH TIME ZONE '2020-01-01'", "CAST('2020-01-01' AS TIMESTAMPTZ)")
        self.validate(
            "TIMESTAMP(9) WITH TIME ZONE '2020-01-01'",
            "CAST('2020-01-01' AS TIMESTAMPTZ(9))",
        )
        self.validate(
            "TIMESTAMP WITHOUT TIME ZONE '2020-01-01'",
            "CAST('2020-01-01' AS TIMESTAMP)",
        )
        self.validate("'2020-01-01'::TIMESTAMP", "CAST('2020-01-01' AS TIMESTAMP)")
        self.validate(
            "'2020-01-01'::TIMESTAMP WITHOUT TIME ZONE",
            "CAST('2020-01-01' AS TIMESTAMP)",
        )
        self.validate(
            "'2020-01-01'::TIMESTAMP WITH TIME ZONE",
            "CAST('2020-01-01' AS TIMESTAMPTZ)",
        )
        self.validate(
            "timestamp with time zone '2025-11-20 00:00:00+00' AT TIME ZONE 'Africa/Cairo'",
            "CAST('2025-11-20 00:00:00+00' AS TIMESTAMPTZ) AT TIME ZONE 'Africa/Cairo'",
        )

        self.validate("DATE '2020-01-01'", "CAST('2020-01-01' AS DATE)")
        self.validate("'2020-01-01'::DATE", "CAST('2020-01-01' AS DATE)")
        self.validate("STR_TO_TIME('x', 'y')", "STRPTIME('x', 'y')", write="duckdb")
        self.validate("STR_TO_UNIX('x', 'y')", "EPOCH(STRPTIME('x', 'y'))", write="duckdb")
        self.validate("TIME_TO_STR(x, 'y')", "STRFTIME(x, 'y')", write="duckdb")
        self.validate("TIME_TO_UNIX(x)", "EPOCH(x)", write="duckdb")
        self.validate(
            "UNIX_TO_STR(123, 'y')",
            "STRFTIME(TO_TIMESTAMP(123), 'y')",
            write="duckdb",
        )
        self.validate(
            "UNIX_TO_TIME(123)",
            "TO_TIMESTAMP(123)",
            write="duckdb",
        )

        self.validate(
            "STR_TO_TIME(x, 'y')",
            "CAST(FROM_UNIXTIME(UNIX_TIMESTAMP(x, 'y')) AS TIMESTAMP)",
            write="hive",
        )
        self.validate(
            "STR_TO_TIME(x, 'yyyy-MM-dd HH:mm:ss')",
            "CAST(x AS TIMESTAMP)",
            write="hive",
        )
        self.validate(
            "STR_TO_TIME(x, 'yyyy-MM-dd')",
            "CAST(x AS TIMESTAMP)",
            write="hive",
        )

        self.validate(
            "STR_TO_UNIX('x', 'y')",
            "UNIX_TIMESTAMP('x', 'y')",
            write="hive",
        )
        self.validate("TIME_TO_STR(x, 'y')", "DATE_FORMAT(x, 'y')", write="hive")

        self.validate("TIME_STR_TO_TIME(x)", "TIME_STR_TO_TIME(x)", write=None)
        self.validate(
            "TIME_STR_TO_TIME(x, 'America/Los_Angeles')",
            "TIME_STR_TO_TIME(x, 'America/Los_Angeles')",
            write=None,
        )
        self.validate("TIME_STR_TO_UNIX(x)", "TIME_STR_TO_UNIX(x)", write=None)
        self.validate("TIME_TO_TIME_STR(x)", "CAST(x AS TEXT)", write=None)
        self.validate("TIME_TO_STR(x, 'y')", "TIME_TO_STR(x, 'y')", write=None)
        self.validate("TIME_TO_UNIX(x)", "TIME_TO_UNIX(x)", write=None)
        self.validate("UNIX_TO_STR(x, 'y')", "UNIX_TO_STR(x, 'y')", write=None)
        self.validate("UNIX_TO_TIME(x)", "UNIX_TO_TIME(x)", write=None)
        self.validate("UNIX_TO_TIME_STR(x)", "UNIX_TO_TIME_STR(x)", write=None)
        self.validate("TIME_STR_TO_DATE(x)", "TIME_STR_TO_DATE(x)", write=None)

        self.validate("TIME_STR_TO_DATE(x)", "TO_DATE(x)", write="hive")
        self.validate("UNIX_TO_STR(x, 'yyyy-MM-dd HH:mm:ss')", "FROM_UNIXTIME(x)", write="hive")
        self.validate("STR_TO_UNIX(x, 'yyyy-MM-dd HH:mm:ss')", "UNIX_TIMESTAMP(x)", write="hive")
        self.validate("IF(x > 1, x + 1)", "IF(x > 1, x + 1)", write="presto")
        self.validate("IF(x > 1, 1 + 1)", "IF(x > 1, 1 + 1)", write="hive")
        self.validate("IF(x > 1, 1, 0)", "IF(x > 1, 1, 0)", write="hive")

        self.validate(
            "TIME_TO_UNIX(x)",
            "UNIX_TIMESTAMP(x)",
            write="hive",
        )
        self.validate("UNIX_TO_STR(123, 'y')", "FROM_UNIXTIME(123, 'y')", write="hive")
        self.validate(
            "UNIX_TO_TIME(123)",
            "FROM_UNIXTIME(123)",
            write="hive",
        )

        self.validate("STR_TO_TIME('x', 'y')", "DATE_PARSE('x', 'y')", write="presto")
        self.validate(
            "STR_TO_UNIX('x', 'y')",
            "TO_UNIXTIME(COALESCE(TRY(DATE_PARSE(CAST('x' AS VARCHAR), 'y')), PARSE_DATETIME(DATE_FORMAT(CAST('x' AS TIMESTAMP), 'y'), 'y')))",
            write="presto",
        )
        self.validate("TIME_TO_STR(x, 'y')", "DATE_FORMAT(x, 'y')", write="presto")
        self.validate("TIME_TO_UNIX(x)", "TO_UNIXTIME(x)", write="presto")
        self.validate(
            "UNIX_TO_STR(123, 'y')",
            "DATE_FORMAT(FROM_UNIXTIME(123), 'y')",
            write="presto",
        )
        self.validate("UNIX_TO_TIME(123)", "FROM_UNIXTIME(123)", write="presto")

        self.validate("STR_TO_TIME('x', 'y')", "TO_TIMESTAMP('x', 'y')", write="spark")
        self.validate("STR_TO_UNIX('x', 'y')", "UNIX_TIMESTAMP('x', 'y')", write="spark")
        self.validate("TIME_TO_STR(x, 'y')", "DATE_FORMAT(x, 'y')", write="spark")

        self.validate(
            "TIME_TO_UNIX(x)",
            "UNIX_TIMESTAMP(x)",
            write="spark",
        )
        self.validate("UNIX_TO_STR(123, 'y')", "FROM_UNIXTIME(123, 'y')", write="spark")
        self.validate(
            "UNIX_TO_TIME(123)",
            "CAST(FROM_UNIXTIME(123) AS TIMESTAMP)",
            write="spark",
        )
        self.validate(
            "CREATE TEMPORARY TABLE test AS SELECT 1",
            "CREATE TEMPORARY VIEW test AS SELECT 1",
            write="spark2",
        )

    def test_index_offset(self):
        self.validate("x[0]", "x[0]", write="presto", identity=False)
        self.validate("x[1]", "x[1]", read="presto", identity=False)

        self.validate("x[x - 1]", "x[x - 1]", write="presto", identity=False)
        self.validate(
            "x[array_size(y) - 1]",
            "x[CARDINALITY(y) - 1]",
            write="presto",
            identity=False,
        )
        self.validate("x[3 - 1]", "x[3 - 1]", write="presto", identity=False)
        self.validate("MAP(a, b)[0]", "MAP(a, b)[0]", write="presto", identity=False)

    def test_generation_without_schema(self):
        for read, write, sql, expected in (
            (
                "spark",
                "duckdb",
                "SELECT a[size(a)-1] AS v FROM (SELECT array(10,20) AS a) t",
                "SELECT a[(ARRAY_LENGTH(a) - 1) + 1] AS v FROM (SELECT [10, 20] AS a) AS t",
            ),
            (
                "duckdb",
                "spark",
                "SELECT a[array_length(a)] AS v FROM (SELECT [10,20] AS a) t",
                "SELECT a[SIZE(a) - 1] AS v FROM (SELECT ARRAY(10, 20) AS a) AS t",
            ),
            (
                "spark",
                "duckdb",
                "SELECT SPLIT('a,b,c', ',')[0]",
                "SELECT STR_SPLIT_REGEX('a,b,c', ',')[1]",
            ),
            (
                "trino",
                "spark",
                "SELECT SPLIT('a,b,c', ',')[1]",
                "SELECT SPLIT('a,b,c', CONCAT('\\\\Q', ',', '\\\\E'))[0]",
            ),
            (
                "spark",
                "duckdb",
                "SELECT ARRAY(10, 20, 30)[1 + 1]",
                "SELECT [10, 20, 30][1 + 1 + 1]",
            ),
            (
                "duckdb",
                "spark",
                "SELECT [10, 20, 30][3 - 1]",
                "SELECT ARRAY(10, 20, 30)[3 - 1 - 1]",
            ),
            (
                "duckdb",
                "spark",
                "SELECT CONCAT(['abc'], ['bcg'])",
                "SELECT CONCAT(ARRAY('abc'), ARRAY('bcg'))",
            ),
            (
                "snowflake",
                "duckdb",
                "SELECT ADD_MONTHS('2023-01-31', 1)",
                "SELECT CASE WHEN LAST_DAY(CAST('2023-01-31' AS TIMESTAMP)) = CAST('2023-01-31' AS "
                "TIMESTAMP) THEN LAST_DAY(CAST('2023-01-31' AS TIMESTAMP) + INTERVAL 1 MONTH) ELSE "
                "CAST('2023-01-31' AS TIMESTAMP) + INTERVAL 1 MONTH END",
            ),
            (
                "snowflake",
                "duckdb",
                "SELECT ADD_MONTHS('2016-05-15'::DATE, 2.7)",
                "SELECT CAST(CASE WHEN LAST_DAY(CAST('2016-05-15' AS DATE)) = CAST('2016-05-15' AS DATE) "
                "THEN LAST_DAY(CAST('2016-05-15' AS DATE) + TO_MONTHS(CAST(ROUND(2.7) AS INT))) ELSE "
                "CAST('2016-05-15' AS DATE) + TO_MONTHS(CAST(ROUND(2.7) AS INT)) END AS DATE)",
            ),
            (
                "spark",
                "trino",
                "SELECT TIMESTAMPADD(MINUTE, FLOOR(EXTRACT(MINUTE FROM TIMESTAMP '2024-01-01 "
                "00:45:00')/30)*30, TIMESTAMP '2024-01-01 00:00:00')",
                "SELECT DATE_ADD('MINUTE', CAST(FLOOR(CAST(EXTRACT(MINUTE FROM CAST('2024-01-01 00:45:00' "
                "AS TIMESTAMP WITH TIME ZONE)) AS DOUBLE) / NULLIF(30, 0)) * 30 AS BIGINT), "
                "CAST('2024-01-01 00:00:00' AS TIMESTAMP WITH TIME ZONE))",
            ),
            (
                "duckdb",
                "trino",
                "SELECT struct_pack(a := 1, b := 'abc').a",
                "SELECT CAST(ROW(1, 'abc') AS ROW(a INTEGER, b VARCHAR)).a",
            ),
            (
                "snowflake",
                "duckdb",
                "SELECT BITAND_AGG(1.5)",
                "SELECT BIT_AND(CAST(ROUND(1.5) AS INT))",
            ),
            (
                "duckdb",
                "postgres",
                "SELECT ROUND(CAST(1.25 AS DOUBLE) + CAST(0.1 AS DOUBLE),1)",
                "SELECT ROUND(CAST(CAST(1.25 AS DOUBLE PRECISION) + CAST(0.1 AS DOUBLE PRECISION) AS "
                "DECIMAL), 1)",
            ),
        ):
            with self.subTest(sql=sql, read=read, write=write):
                self.assertEqual(transpile(sql, read=read, write=write)[0], expected)

    def test_generation_with_source_types(self):
        query = qualify(
            parse_one("SELECT ROUND(n, 1) FROM t", read="duckdb"),
            schema={"t": {"n": "DOUBLE"}},
            dialect="duckdb",
            identify=False,
        )
        annotate_types(
            query, schema={"t": {"n": "DOUBLE"}}, dialect="duckdb", overwrite_types=False
        )
        with mock.patch("sqlglot.optimizer.annotate_types.TypeAnnotator.annotate") as infer:
            self.assertEqual(
                query.sql("postgres"), "SELECT ROUND(CAST(t.n AS DECIMAL), 1) AS _col_0 FROM t AS t"
            )
            infer.assert_not_called()

    def test_index_offset_literal_list(self):
        indices: list[exp.Literal] = [exp.Literal(this="1", is_string=False)]
        self.assertIs(exp.apply_index_offset(exp.column("a"), indices, 0), indices)

    def test_index_offset_typed_child(self):
        this = exp.column("a")
        this.type = exp.DataType.build("ARRAY<INT>")
        i = exp.column("i")
        i.type = exp.DataType.build("INT")
        index = exp.apply_index_offset(this, [i + 1], 1)
        self.assertEqual(index[0].sql(), "i + 1 + 1")
        self.assertTrue(i.is_type(exp.DType.INT))

    def test_postgres_unnest_json_array(self):
        for sql, expected in (
            (
                "SELECT v FROM UNNEST(CAST(CAST(JSON_PARSE('[1]') AS ARRAY(JSON)) AS ARRAY(JSON))) AS u(v)",
                "SELECT u.v AS v FROM JSON_ARRAY_ELEMENTS(CAST(CAST('[1]' AS JSON) AS JSON)) AS u(v)",
            ),
            (
                "SELECT v FROM UNNEST(CAST(CAST(ARRAY[JSON '1'] AS ARRAY(JSON)) AS ARRAY(JSON))) AS u(v)",
                "SELECT u.v AS v FROM UNNEST(CAST(CAST(ARRAY[CAST('1' AS JSON)] AS JSON[]) AS JSON[])) AS u(v)",
            ),
            (
                "SELECT v FROM t CROSS JOIN UNNEST(CAST(CAST(t.a AS ARRAY(JSON)) AS ARRAY(JSON))) AS u(v)",
                "SELECT u.v AS v FROM t AS t CROSS JOIN UNNEST(CAST(CAST(t.a AS JSON[]) AS JSON[])) AS u(v)",
            ),
        ):
            with self.subTest(sql=sql):
                query = qualify(parse_one(sql, read="trino"), dialect="trino", identify=False)
                self.assertEqual(annotate_types(query, dialect="trino").sql("postgres"), expected)

    def test_postgres_array_index_arithmetic_in_clickhouse(self):
        for index, expected in (
            ("0.5", "1"),
            (
                "1.5 - (1e-20 * 1e-20)",
                "CAST(ROUND(toDecimal128(toString(CAST('1.5' AS Nullable(Decimal(38, 1))) - "
                "(CAST('1e-20' AS Nullable(Decimal(76, 20))) * "
                "CAST('1e-20' AS Nullable(Decimal(38, 20))))), 1)) AS Nullable(Int64))",
            ),
            (
                "CAST(2.5 AS DOUBLE PRECISION)",
                "CAST(ROUND(CAST(2.5 AS Nullable(Float64))) AS Nullable(Int64))",
            ),
            (
                "CAST(2.5 AS NUMERIC(2, 1))",
                "CAST(ROUND(toDecimal128(toString(CAST(2.5 AS Nullable(Decimal(2, 1)))), 1)) "
                "AS Nullable(Int64))",
            ),
        ):
            with self.subTest(index=index):
                self.validate(
                    f"SELECT (ARRAY[10, 20, 30])[{index}]",
                    f"SELECT ([10, 20, 30])[{expected}]",
                    read="postgres",
                    write="clickhouse",
                )

    def test_typed_postgres_cte_array_indexes_in_clickhouse(self):
        source = "SELECT ARRAY[10, 20] AS a, CAST(0.5 AS NUMERIC(4, 1)) AS i"
        for sql in (
            f"WITH t AS ({source}) SELECT t.a[t.i], t.a[t.i + 1] FROM t",
            f"WITH base AS ({source}), t AS (SELECT a, i FROM base) SELECT a[i], a[i + 1] FROM t",
            f"WITH base AS ({source}), t AS (SELECT * FROM base) SELECT a[i], a[i + 1] FROM t",
        ):
            with self.subTest(sql=sql):
                query = _typed(sql, "postgres")
                self.assertEqual(
                    [projection.unalias().sql("clickhouse") for projection in query.selects],
                    [
                        "t.a[CAST(ROUND(toDecimal128(toString(t.i), 1)) AS Nullable(Int64))]",
                        "t.a[CAST(ROUND(toDecimal128(toString(t.i + 1), 1)) AS Nullable(Int64))]",
                    ],
                )

    def test_typed_index_offset(self):
        schema = {"t": {"a": "ARRAY<INT>", "m": "MAP<INT, ARRAY<INT>>", "i": "INT"}}
        sql = "SELECT a[i], m[1][i], a[3 - 1] FROM t"
        typed = _typed(sql, "spark", schema)
        self.assertEqual(
            [projection.this.sql("presto") for projection in typed.selects],
            ["t.a[t.i + 1]", "t.m[1][t.i + 1]", "t.a[(3 - 1) + 1]"],
        )
        self.assertEqual(
            [projection.this.sql("spark") for projection in typed.selects],
            ["t.a[t.i]", "t.m[1][t.i]", "t.a[3 - 1]"],
        )

    def test_typed_subscript_inputs(self):
        for source, target, sql, expected, dtype in (
            (
                "postgres",
                "clickhouse",
                "SELECT (ARRAY[10, 20, 30])[1.5 - (t.n * 1e-20)] AS v "
                "FROM (SELECT CAST(1e-20 AS NUMERIC(30, 20)) AS n) AS t",
                "([10, 20, 30])[CAST(ROUND(toDecimal128(toString("
                "CAST('1.5' AS Nullable(Decimal(38, 1))) - "
                "(toDecimal256(t.n, 20) * CAST('1e-20' AS Nullable(Decimal(38, 20))))), 1)) "
                "AS Nullable(Int64))]",
                "INT",
            ),
            (
                "postgres",
                "clickhouse",
                "SELECT t.a[(t.i + 0.24999999999999999) + 0.2500000000000000] AS v "
                "FROM (SELECT ARRAY[11, 22, 33] AS a, CAST(1 AS DECIMAL(18, 0)) AS i) AS t",
                "t.a[CAST(ROUND(toDecimal128(toString("
                "(t.i + CAST('0.24999999999999999' AS Nullable(Decimal(38, 17)))) + "
                "CAST('0.2500000000000000' AS Nullable(Decimal(38, 16)))), 1)) AS Nullable(Int64))]",
                "INT",
            ),
            (
                "spark",
                "postgres",
                "SELECT ARRAY(10, 20)[0] AS v",
                "(ARRAY[10, 20])[1]",
                "INT",
            ),
            (
                "duckdb",
                "bigquery",
                "SELECT (SELECT [10,20])[1] AS v",
                "(SELECT [10, 20] AS _col_0)[0]",
                "INT",
            ),
            (
                "duckdb",
                "bigquery",
                "WITH t AS (SELECT {'xs':[10,20]} AS s) SELECT s['xs'][1] AS v FROM t",
                "t.s.xs[0]",
                "INT",
            ),
            (
                "duckdb",
                "bigquery",
                "SELECT ({'xs': [10, 20]})[CAST('xs' AS VARCHAR)][1] AS v",
                "(STRUCT([10, 20] AS xs)).xs[0]",
                "INT",
            ),
            (
                "duckdb",
                "bigquery",
                "SELECT ({'a.b': [10, 20]})[CAST('a.b' AS VARCHAR)][1] AS v",
                "(STRUCT([10, 20] AS `a.b`)).`a.b`[0]",
                "INT",
            ),
            (
                "snowflake",
                "duckdb",
                """WITH t AS (SELECT PARSE_JSON('{"xs":[10,20]}')::VARIANT AS v) SELECT v['xs'][1] AS n FROM t""",
                "T.V['xs'][2]",
                "VARIANT",
            ),
            (
                "duckdb",
                "bigquery",
                "SELECT STRING_SPLIT('10,20', ',')[1] AS v",
                "SPLIT('10,20', ',')[0]",
                "VARCHAR",
            ),
            (
                "duckdb",
                "bigquery",
                "SELECT LIST_FILTER([10,20], LAMBDA x: x > 0)[1] AS v",
                "ARRAY(SELECT x FROM UNNEST([10, 20]) AS x WHERE x > 0)[0]",
                "INT",
            ),
            (
                "duckdb",
                "duckdb",
                "SELECT LIST_TRANSFORM([10], LAMBDA x, i: i) AS v",
                "LIST_TRANSFORM([10], LAMBDA x, i : i)",
                "ARRAY<BIGINT>",
            ),
            (
                "spark",
                "spark",
                "SELECT TRANSFORM(ARRAY(10), (x, i) -> i) AS v",
                "TRANSFORM(ARRAY(10), (x, i) -> i)",
                "ARRAY<INT>",
            ),
            (
                "spark",
                "duckdb",
                "SELECT TRANSFORM(ARRAY(ARRAY(10,20)), x -> x[0]) AS v",
                "LIST_TRANSFORM([[10, 20]], LAMBDA x : x[1])",
                "ARRAY<INT>",
            ),
            (
                "spark",
                "duckdb",
                "SELECT TRANSFORM(ARRAY(ARRAY(10,20)), x -> TRANSFORM(ARRAY(0), i -> x[i])) AS v",
                "LIST_TRANSFORM([[10, 20]], LAMBDA x : LIST_TRANSFORM([0], LAMBDA i : x[i + 1]))",
                "ARRAY<ARRAY<INT>>",
            ),
            (
                "spark",
                "duckdb",
                "SELECT TRANSFORM(ARRAY(ARRAY(10,20)), x -> TRANSFORM(ARRAY(MAP(0,42)), x -> x[0])) AS v",
                "LIST_TRANSFORM([[10, 20]], LAMBDA x : LIST_TRANSFORM([MAP([0], [42])], LAMBDA x : x[0]))",
                "ARRAY<ARRAY<INT>>",
            ),
        ):
            with self.subTest(source=source, sql=sql):
                result = _typed(sql, source).selects[0].this
                self.assertEqual(result.type, exp.DataType.build(dtype))
                self.assertEqual(result.sql(target), expected)

    def test_typed_struct_key_with_nested_casts(self):
        sql = (
            "SELECT s[CAST(CAST('field' AS VARCHAR) AS VARCHAR)] AS v "
            "FROM (SELECT {'field': 42} AS s) AS t"
        )
        query = qualify(parse_one(sql, read="duckdb"), dialect="duckdb", identify=False)
        typed = annotate_types(query, dialect="duckdb")
        self.assertEqual(typed.selects[0].this.sql("bigquery"), "t.s.field")

    def test_nested_subscript_types(self):
        for source, target, sql, expected in (
            (
                "duckdb",
                "spark",
                "WITH t AS (SELECT MAP(['xs'], [[10,20]]) AS m) SELECT m.xs[1] AS v FROM t",
                ["t.m.`xs`[0]"],
            ),
            (
                "snowflake",
                "duckdb",
                "SELECT ARRAY_CONSTRUCT(ARRAY_CONSTRUCT(10,20))[0][1] AS v",
                ["[[10, 20]][1][2]"],
            ),
            (
                "trino",
                "spark",
                "SELECT TRANSFORM(ARRAY[10,20], x -> x+1)[1] AS v, ARRAY_DISTINCT(ARRAY[10,20])[1] AS d, REVERSE(ARRAY[10,20])[1] AS r",
                [
                    "TRANSFORM(ARRAY(10, 20), x -> x + 1)[0]",
                    "ARRAY_DISTINCT(ARRAY(10, 20))[0]",
                    "REVERSE(ARRAY(10, 20))[0]",
                ],
            ),
            (
                "snowflake",
                "duckdb",
                "SELECT ARRAY_CONSTRUCT(PARSE_JSON('[10,20]'))[0][0] AS v",
                ["[JSON('[10,20]')][1][0]"],
            ),
            (
                "trino",
                "spark",
                "SELECT ARRAY_REMOVE(ARRAY[0,10,20], 0)[1] AS v",
                ["ARRAY_REMOVE(ARRAY(0, 10, 20), 0)[0]"],
            ),
        ):
            with self.subTest(source=source, sql=sql):
                typed = _typed(sql, source)
                self.assertEqual([p.this.sql(target) for p in typed.selects], expected)

    def test_element_at_index_offset(self):
        schema = {"t": {"a": "ARRAY(INTEGER)", "m": "MAP(INTEGER, INTEGER)", "i": "INTEGER"}}
        typed = _typed("SELECT ELEMENT_AT(a, i), ELEMENT_AT(m, i) FROM t", "presto", schema)
        self.assertEqual([p.this.sql() for p in typed.selects], ["t.a[t.i - 1]", "t.m[t.i]"])

    def test_snowflake_array_position_subscript_to_postgres(self):
        self.validate(
            "WITH t AS (SELECT [10, 20, 30]::ARRAY(INT) AS a) "
            "SELECT a[ARRAY_POSITION(20, a)::NUMBER(4, 0)], a[1::NUMBER(4, 0)] FROM t",
            "WITH t AS (SELECT CAST(ARRAY[10, 20, 30] AS INT[]) AS a) "
            "SELECT a[CAST(ARRAY_POSITION(a, 20) AS DECIMAL(4, 0))], "
            "a[CAST(CAST(1 AS DECIMAL(4, 0)) AS BIGINT) + 1] FROM t",
            read="snowflake",
            write="postgres",
            schema={},
        )

    def test_snowflake_half_to_even_subscript_to_postgres(self):
        self.validate(
            "SELECT ARRAY_CONSTRUCT(10, 20, 30, 40)[CAST(ROUND(n, 0, 'HALF_TO_EVEN') AS NUMBER(4, 0))] "
            "FROM (VALUES (0.5), (1.5), (2.5)) AS t(n)",
            "SELECT (ARRAY[10, 20, 30, 40])[CAST(CAST(CASE WHEN ABS(CAST(n AS DECIMAL) % 2) = 0.5 "
            "THEN TRUNC(CAST(n AS DECIMAL)) ELSE ROUND(CAST(n AS DECIMAL)) END AS DECIMAL(4, 0)) "
            "AS BIGINT) + 1] FROM (VALUES (0.5), (1.5), (2.5)) AS t(n)",
            read="snowflake",
            write="postgres",
            schema={},
        )

    def test_schema_typed_subscripts(self):
        schema = {
            "t": {
                "m": "MAP(VARCHAR, INTEGER)",
                "mi": "MAP(INTEGER, INTEGER)",
                "a": "ARRAY(INTEGER)",
                "aa": "ARRAY(ARRAY(INTEGER))",
                "am": "ARRAY(MAP(INTEGER, INTEGER))",
                "r": "ROW(a ARRAY(INTEGER))",
                "k": "VARCHAR",
                "i": "INTEGER",
            }
        }
        for sql, expected in (
            ("REGEXP_EXTRACT_ALL(k, '[a-z]')[1]", "REGEXP_EXTRACT_ALL(t.k, '[a-z]')[0]"),
            ("REGEXP_SPLIT(k, ',')[1]", "REGEXP_SPLIT(t.k, ',')[0]"),
            ("m['k']", "t.m['k']"),
            ("mi[1]", "t.mi[1]"),
            ("mi[i]", "t.mi[t.i]"),
            ("a[1]", "t.a[0]"),
            ("a[i + 1]", "t.a[(t.i + 1) - 1]"),
            ("aa[1][2]", "t.aa[0][1]"),
            ("am[1][3]", "t.am[0][3]"),
            ("r[1][1]", "t.r[0][0]"),
            ("SPLIT(k, ',')[1]", "SPLIT(t.k, ',')[0]"),
            (
                "ARRAY_REMOVE(a, 0)[1]",
                "ARRAY(SELECT _u FROM UNNEST(t.a) AS _u WHERE _u <> 0)[0]",
            ),
            ("ARRAY_EXCEPT(a, a)[1]", "ARRAY_EXCEPT(t.a, t.a)[0]"),
            ("ARRAY_INTERSECT(a, a)[1]", "ARRAY_INTERSECT(t.a, t.a)[0]"),
            ("FLATTEN(aa)[1]", "FLATTEN(t.aa)[0]"),
            ("MAP_KEYS(m)[1]", "MAP_KEYS(t.m)[0]"),
        ):
            with self.subTest(sql=sql):
                typed = _typed(f"SELECT {sql} FROM t", "trino", schema)
                self.assertEqual(typed.selects[0].this.sql("bigquery"), expected)

    def test_annotated_array_calls_keep_positions(self):
        for read, write, sql, expected in (
            ("spark", "duckdb", "FLATTEN(ARRAY(ARRAY(10, 20)))[0]", "FLATTEN([[10, 20]])[1]"),
            ("spark", "duckdb", "MAP_VALUES(MAP(1, 10))[0]", "MAP_VALUES(MAP([1], [10]))[1]"),
            (
                "trino",
                "spark",
                "MAP_KEYS(MAP_FROM_ENTRIES(ARRAY[ROW(10, 20)]))[1]",
                "MAP_KEYS(MAP_FROM_ENTRIES(ARRAY(STRUCT(10, 20))))[0]",
            ),
            (
                "duckdb",
                "spark",
                "LIST_APPEND([10], 20)[1]",
                "ARRAY_APPEND(COALESCE(ARRAY(10), ARRAY()), 20)[0]",
            ),
            ("duckdb", "spark", "LIST_DISTINCT([10])[1]", "ARRAY_DISTINCT(ARRAY(10))[0]"),
            ("trino", "spark", "SHUFFLE(ARRAY[10])[1]", "SHUFFLE(ARRAY(10))[0]"),
            (
                "duckdb",
                "spark",
                "LIST_PREPEND(20, [10])[1]",
                "ARRAY_PREPEND(COALESCE(ARRAY(10), ARRAY()), 20)[0]",
            ),
            (
                "duckdb",
                "spark",
                "LIST_TRANSFORM([10, 20], x -> x + 1)[1]",
                "TRANSFORM(ARRAY(10, 20), x -> x + 1)[0]",
            ),
            (
                "snowflake",
                "duckdb",
                "ARRAY_ALL(CAST(a AS ARRAY(ARRAY(INT))), x -> x[0] = 10)",
                "LIST_REDUCE(LIST_TRANSFORM(CAST(a AS INT[][]), LAMBDA x : x[1] = 10), LAMBDA _a, _b : _a AND _b, TRUE)",
            ),
            (
                "snowflake",
                "duckdb",
                "ARRAY_ANY(CAST(a AS ARRAY(ARRAY(INT))), x -> x[0] = 10)",
                "(ARRAY_LENGTH(CAST(a AS INT[][])) = 0 OR ARRAY_LENGTH(LIST_FILTER(CAST(a AS INT[][]), LAMBDA x : x[1] = 10)) <> 0)",
            ),
            (
                "spark",
                "duckdb",
                "COLLECT_SET(BIT_COUNT(3))[0]",
                "LIST(DISTINCT BIT_COUNT(3)) FILTER(WHERE NOT BIT_COUNT(3) IS NULL)[1]",
            ),
            (
                "trino",
                "spark",
                "ARRAY_UNION(ARRAY[10], ARRAY[20])[1]",
                "ARRAY_UNION(ARRAY(10), ARRAY(20))[0]",
            ),
            (
                "spark",
                "duckdb",
                "TRANSFORM(ARRAY(10, 20), (x, i) -> x + i * 0)[0]",
                "LIST_TRANSFORM([10, 20], LAMBDA x, i : x + i * 0)[1]",
            ),
            (
                "trino",
                "spark",
                "ZIP_WITH(ARRAY[ARRAY[10]], ARRAY[ARRAY[1]], (a, b) -> a[1] + b[1])[1]",
                "ZIP_WITH(ARRAY(ARRAY(10)), ARRAY(ARRAY(1)), (a, b) -> a[0] + b[0])[0]",
            ),
            (
                "spark",
                "trino",
                "EXISTS(ARRAY(ARRAY(10, 20)), x -> x[0] = 10)",
                "ANY_MATCH(ARRAY[ARRAY[10, 20]], x -> x[1] = 10)",
            ),
            (
                "trino",
                "spark",
                "REDUCE(ARRAY[ARRAY[10]], ARRAY[0], (s, x) -> ARRAY[s[1] + x[1]], s -> s[1])",
                "AGGREGATE(ARRAY(ARRAY(10)), ARRAY(0), (s, x) -> ARRAY(s[0] + x[0]), s -> s[0])",
            ),
            (
                "trino",
                "spark",
                "ARRAY_SORT(ARRAY[ARRAY[2], ARRAY[1]], (a, b) -> a[1] - b[1])[1][1]",
                "ARRAY_SORT(ARRAY(ARRAY(2), ARRAY(1)), (a, b) -> a[0] - b[0])[0][0]",
            ),
        ):
            with self.subTest(sql=sql, write=write):
                typed = annotate_types(parse_one(sql, read=read), dialect=read)
                self.assertEqual(typed.sql(write), expected)

        typed = annotate_types(
            parse_one("CONCAT(ARRAY(10), ARRAY(20))[0]", read="spark"), dialect="spark"
        )
        self.assertEqual(typed.this.type.sql(), "ARRAY<INT>")
        self.assertTrue(typed.sql("duckdb").endswith("[1]"))

        # Other arities stay anonymous, e.g. for a UDF of the same name
        for sql in ("MAP_VALUES(1, 2)", "ARRAY_UNION(a, b, c)", "ZIP_WITH(a, b)"):
            with self.subTest(sql=sql):
                udf = parse_one(sql)
                self.assertIsInstance(udf, exp.Anonymous)
                self.assertEqual(udf.sql(), sql)

    def test_schemaless_array_calls_keep_positions(self):
        for read, write, sql, expected in (
            (
                "spark",
                "duckdb",
                "SELECT SPLIT('ab,cd', ',')[0]",
                "STR_SPLIT_REGEX('ab,cd', ',')[1]",
            ),
            ("spark", "duckdb", "SELECT ARRAY_SORT(ARRAY(10, 20))[0]", "LIST_SORT([10, 20])[1]"),
            ("spark", "duckdb", "SELECT (SELECT ARRAY(10, 20))[0]", "(SELECT [10, 20])[1]"),
            (
                "spark",
                "duckdb",
                "SELECT (SELECT ARRAY(10, 20) AS xs)[0]",
                "(SELECT [10, 20] AS xs)[1]",
            ),
            (
                "spark",
                "duckdb",
                "SELECT (SELECT ARRAY(10, 20) AS xs)[1]",
                "(SELECT [10, 20] AS xs)[2]",
            ),
            (
                "duckdb",
                "spark",
                "SELECT (SELECT [10, 20] AS xs)[1]",
                "(SELECT ARRAY(10, 20) AS xs)[0]",
            ),
            ("spark", "duckdb", "SELECT (ARRAY(10, 20))[0]", "([10, 20])[1]"),
            ("spark", "duckdb", "SELECT ARRAY(ARRAY(10, 20))[0][0]", "[[10, 20]][1][1]"),
            ("spark", "duckdb", "SELECT ARRAY(10, 20)[0 + 0]", "[10, 20][0 + 0 + 1]"),
            ("trino", "bigquery", "SELECT SPLIT('a,b', ',')[1]", "SPLIT('a,b', ',')[0]"),
            (
                "trino",
                "bigquery",
                "SELECT REGEXP_SPLIT('a,b', ',')[1]",
                "REGEXP_SPLIT('a,b', ',')[0]",
            ),
            (
                "trino",
                "spark",
                "SELECT REGEXP_EXTRACT_ALL('ab', '[a-z]')[1]",
                "REGEXP_EXTRACT_ALL('ab', '[a-z]', 0)[0]",
            ),
        ):
            with self.subTest(sql=sql, write=write):
                self.assertEqual(transpile(sql, read=read, write=write)[0], f"SELECT {expected}")

    def test_bigquery_struct_and_safe_subscripts(self):
        bracket = parse_one("s[('a')]", read="duckdb")
        bracket.this.type = exp.DataType.build("STRUCT<a INT>")
        self.assertEqual(bracket.sql("bigquery"), "s.a")

        bracket = parse_one("s[CAST(CAST('field' AS VARCHAR) AS VARCHAR)]", read="duckdb")
        bracket.this.type = exp.DataType.build("STRUCT<field INT>")
        self.assertEqual(bracket.sql("bigquery"), "s.field")

        bracket = parse_one("s[CONCAT('a', 'b')]", read="duckdb")
        bracket.this.type = exp.DataType.build("STRUCT<ab INT>")
        self.assertEqual(bracket.sql("bigquery"), "s[CONCAT('a', 'b')]")

        bracket = parse_one("a[0]", read="spark")
        bracket.set("safe", True)
        self.assertEqual(bracket.sql("bigquery"), "a[SAFE_OFFSET(0)]")

    def test_schema_typed_array_set_operations(self):
        schema = {"t": {"a": "ARRAY(INTEGER)", "ad": "ARRAY(DECIMAL(12, 2))"}}
        for func in ("ARRAY_INTERSECT", "ARRAY_EXCEPT"):
            for left, right in (("a", "ad"), ("ad", "a")):
                with self.subTest(func=func, left=left, right=right):
                    sql = f"SELECT {func}({left}, {right})[1] / 2 FROM t"
                    division = _typed(sql, "trino", schema).selects[0].this
                    # The common DECIMAL's precision isn't inferred
                    self.assertEqual(division.this.this.type.sql(), "ARRAY<UNKNOWN>")
                    self.assertEqual(division.sql("trino"), f"{func}(t.{left}, t.{right})[1] / 2")

        sql = "SELECT ARRAY_INTERSECT(a, a)[1] / 2 FROM t"
        division = _typed(sql, "trino", schema).selects[0].this
        self.assertTrue(division.this.is_type(exp.DType.INT))

    def test_identify_lambda(self):
        self.validate("x(y -> y)", 'X("y" -> "y")', identify=True)

    def test_identity(self):
        self.assertEqual(transpile("")[0], "")
        for sql in load_sql_fixtures("identity.sql"):
            with self.subTest(sql):
                self.assertEqual(transpile(sql)[0], sql.strip())

    def test_command_identity(self):
        for sql in (
            "ALTER AGGREGATE bla(foo) OWNER TO CURRENT_USER",
            "ALTER DOMAIN foo VALIDATE CONSTRAINT bla",
            "ALTER ROLE CURRENT_USER WITH REPLICATION",
            "ALTER RULE foo ON bla RENAME TO baz",
            "ALTER SEQUENCE IF EXISTS baz RESTART WITH boo",
            "ALTER TABLE integers DROP PRIMARY KEY",
            "ALTER TABLE table1 MODIFY COLUMN name1 SET TAG foo='bar'",
            "ALTER TABLE table1 RENAME COLUMN c1 AS c2",
            "ALTER TABLE table1 RENAME COLUMN c1 TO c2, c2 TO c3",
            "ALTER TABLE table1 RENAME COLUMN c1 c2",
            "ALTER TYPE electronic_mail RENAME TO email",
            "ALTER schema doo",
            "CALL catalog.system.iceberg_procedure_name(named_arg_1 => 'arg_1', named_arg_2 => 'arg_2')",
            "COMMENT ON ACCESS METHOD gin IS 'GIN index access method'",
            "CREATE OR REPLACE STAGE",
            "EXECUTE statement",
            "EXPLAIN SELECT * FROM x",
            "LOAD foo",
            "OPTIMIZE TABLE y",
            "PREPARE statement",
            "RELEASE SAVEPOINT foo",
            "RELEASE foo",
            "SAVEPOINT foo",
            "SET -v",
            "SET @user OFF",
            "SHOW TABLES",
            "VACUUM FREEZE my_table",
        ):
            with self.subTest(sql):
                with self.assertLogs(parser_logger) as cm:
                    self.assertEqual(transpile(sql)[0], sql)
                    assert f"'{sql[:100]}' contains unsupported syntax" in cm.output[0]

    def test_normalize_name(self):
        self.assertEqual(
            transpile("cardinality(x)", read="presto", write="presto", normalize_functions="lower")[
                0
            ],
            "cardinality(x)",
        )

    def test_partial(self):
        for sql in load_sql_fixtures("partial.sql"):
            with self.subTest(sql):
                self.assertEqual(transpile(sql, error_level=ErrorLevel.IGNORE)[0], sql.strip())

    def test_pretty(self):
        for _, sql, pretty in load_sql_fixture_pairs("pretty.sql"):
            with self.subTest(sql[:100]):
                generated = transpile(sql, pretty=True)[0]
                self.assertEqual(generated, pretty)
                self.assertEqual(parse_one(sql), parse_one(pretty))

    def test_pretty_line_breaks(self):
        self.assertEqual(transpile("SELECT '1\n2'", pretty=True)[0], "SELECT\n  '1\n2'")
        self.assertEqual(
            transpile("SELECT '1\n2'", pretty=True, unsupported_level=ErrorLevel.IGNORE)[0],
            "SELECT\n  '1\n2'",
        )
        self.assertEqual(transpile('SELECT "1\n2"', pretty=True)[0], 'SELECT\n  "1\n2"')
        self.assertEqual(
            transpile('SELECT "Product\n(Foo, Bar)" AS x FROM t', pretty=True)[0],
            'SELECT\n  "Product\n(Foo, Bar)" AS x\nFROM t',
        )

    def test_sql_security(self):
        sqlglot_sql = "CREATE VIEW v SQL SECURITY INVOKER AS SELECT 1"

        for dialect, sql in [
            ("clickhouse", "CREATE VIEW v SQL SECURITY INVOKER AS SELECT 1"),
            ("trino", "CREATE VIEW v SECURITY INVOKER AS SELECT 1"),
            ("presto", "CREATE VIEW v SECURITY INVOKER AS SELECT 1"),
            ("starrocks", "CREATE VIEW v SECURITY INVOKER AS SELECT 1"),
            ("mysql", "CREATE SQL SECURITY INVOKER VIEW v AS SELECT 1"),
        ]:
            with self.subTest(dialect):
                self.validate(sql, read=dialect, identity=False, target=sqlglot_sql)
                self.validate(sql, write=dialect, identity=False, target=sql)

    @mock.patch("sqlglot.parser.logger")
    def test_error_level(self, logger):
        invalid = "x + 1. ("
        expected_messages = [
            "Required keyword: 'expressions' missing for <class 'sqlglot.expressions.core.Aliases'>. Line 1, Col: 8.\n  x + 1. \033[4m(\033[0m",
            "Expecting ). Line 1, Col: 8.\n  x + 1. \033[4m(\033[0m",
        ]
        expected_errors = [
            {
                "description": "Required keyword: 'expressions' missing for <class 'sqlglot.expressions.core.Aliases'>",
                "line": 1,
                "col": 8,
                "start_context": "x + 1. ",
                "highlight": "(",
                "end_context": "",
                "into_expression": None,
            },
            {
                "description": "Expecting )",
                "line": 1,
                "col": 8,
                "start_context": "x + 1. ",
                "highlight": "(",
                "end_context": "",
                "into_expression": None,
            },
        ]

        transpile(invalid, error_level=ErrorLevel.WARN)
        for error in expected_messages:
            assert_logger_contains(error, logger)

        with self.assertRaises(ParseError) as ctx:
            transpile(invalid, error_level=ErrorLevel.IMMEDIATE)

        self.assertEqual(str(ctx.exception), expected_messages[0])
        self.assertEqual(ctx.exception.errors[0], expected_errors[0])

        with self.assertRaises(ParseError) as ctx:
            transpile(invalid, error_level=ErrorLevel.RAISE)

        self.assertEqual(str(ctx.exception), "\n\n".join(expected_messages))
        self.assertEqual(ctx.exception.errors, expected_errors)

        more_than_max_errors = "(((("
        expected_messages = (
            "Required keyword: 'this' missing for <class 'sqlglot.expressions.core.Paren'>. Line 1, Col: 4.\n  (((\033[4m(\033[0m\n\n"
            "Expecting ). Line 1, Col: 4.\n  (((\033[4m(\033[0m\n\n"
            "Expecting ). Line 1, Col: 4.\n  (((\033[4m(\033[0m\n\n"
            "... and 2 more"
        )
        expected_errors = [
            {
                "description": "Required keyword: 'this' missing for <class 'sqlglot.expressions.core.Paren'>",
                "line": 1,
                "col": 4,
                "start_context": "(((",
                "highlight": "(",
                "end_context": "",
                "into_expression": None,
            },
            {
                "description": "Expecting )",
                "line": 1,
                "col": 4,
                "start_context": "(((",
                "highlight": "(",
                "end_context": "",
                "into_expression": None,
            },
        ]
        # Also expect three trailing structured errors that match the first
        expected_errors += [expected_errors[1]] * 3

        with self.assertRaises(ParseError) as ctx:
            transpile(more_than_max_errors, error_level=ErrorLevel.RAISE)

        self.assertEqual(str(ctx.exception), expected_messages)
        self.assertEqual(ctx.exception.errors, expected_errors)

    @mock.patch("sqlglot.generator.logger")
    def test_unsupported_level(self, logger):
        def unsupported(level):
            transpile(
                "SELECT MAP(a, b), MAP(a, b), MAP(a, b), MAP(a, b)",
                read="presto",
                write="hive",
                unsupported_level=level,
            )

        error = "Cannot convert array columns into map."

        unsupported(ErrorLevel.WARN)
        assert_logger_contains("\n".join([error] * 4), logger, level="warning")

        with self.assertRaises(UnsupportedError) as ctx:
            unsupported(ErrorLevel.RAISE)
        self.assertEqual(str(ctx.exception).count(error), 3)

        with self.assertRaises(UnsupportedError) as ctx:
            unsupported(ErrorLevel.IMMEDIATE)
        self.assertEqual(str(ctx.exception).count(error), 1)

    def test_recursion(self):
        sql = "1 AND 2 OR 3 AND " * 1000
        sql += "4"
        self.assertEqual(len(parse_one(sql).sql()), 17001)

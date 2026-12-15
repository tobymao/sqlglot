from sqlglot import exp, ErrorLevel, UnsupportedError, ParseError, parse, parse_one
from tests.dialects.test_dialect import Validator
from sqlglot.errors import OptimizeError
from sqlglot.optimizer import optimize
from sqlglot.optimizer.qualify import qualify


class TestOracle(Validator):
    dialect = "oracle"

    def test_extract_quoted_date_part(self):
        sql = "SELECT EXTRACT(YEAR FROM CURRENT_DATE)"
        for part in ('"year"', "'year'"):
            with self.subTest(part=part):
                self.validate_all(
                    sql,
                    read={"postgres": f"SELECT EXTRACT({part} FROM CURRENT_DATE)"},
                    identify=True,
                )

        expression = parse_one('SELECT EXTRACT("dec" FROM CURRENT_DATE)', read="postgres")
        with self.assertRaisesRegex(UnsupportedError, "EXTRACT unit 'dec'"):
            expression.sql("oracle", unsupported_level=ErrorLevel.RAISE)

    def test_create_table_tablespace(self):
        sql = "CREATE TABLE t (id NUMBER) TABLESPACE ts"
        create = self.validate_identity(sql).assert_is(exp.Create)
        self.assertEqual(create.kind, "TABLE")
        self.assertIsInstance(create.this, exp.Schema)
        self.assertIsInstance(create.this.expressions[0], exp.ColumnDef)
        self.validate_identity('CREATE TABLE t (id NUMBER) TABLESPACE "Mixed Ts"')
        self.assertEqual(
            create.sql("postgres", unsupported_level=ErrorLevel.RAISE),
            "CREATE TABLE t (id DECIMAL) TABLESPACE ts",
        )

    def test_create_table_physical_properties(self):
        for clause in (
            "PCTFREE 10",
            "PCTUSED 40",
            "INITRANS 2",
            "MAXTRANS 255",
            "LOGGING",
            "NOLOGGING",
            "PCTFREE 10 PCTUSED 40 INITRANS 2 MAXTRANS 255 NOLOGGING",
            "LOGGING TABLESPACE users PCTFREE 10",
        ):
            with self.subTest(clause=clause):
                create = self.validate_identity(f"CREATE TABLE t (id NUMBER) {clause}").assert_is(
                    exp.Create
                )
                self.assertIsInstance(create.this, exp.Schema)
                self.assertIsInstance(create.this.expressions[0], exp.ColumnDef)
                self.assertIsInstance(
                    create.args["properties"].expressions[0], exp.PhysicalProperty
                )
                with self.assertRaisesRegex(UnsupportedError, "physicalproperty"):
                    create.sql("postgres", unsupported_level=ErrorLevel.RAISE)

        self.validate_identity(
            "create table t (id number) pctfree 10 nologging",
            "CREATE TABLE t (id NUMBER) PCTFREE 10 NOLOGGING",
        )
        self.validate_identity('CREATE TABLE "t" ("id" NUMBER) PCTFREE 10 NOLOGGING', identify=True)
        create = self.validate_identity(
            "CREATE TABLE t PCTFREE 10 NOLOGGING AS SELECT 1 AS id FROM dual"
        ).assert_is(exp.Create)
        self.assertIsInstance(create.expression, exp.Select)

    def test_create_table_storage(self):
        create = self.validate_identity(
            "CREATE TABLE t (id NUMBER) TABLESPACE ts PCTFREE 10 STORAGE (INITIAL 64K)"
        ).assert_is(exp.Create)
        self.assertEqual(create.kind, "TABLE")
        self.assertIsInstance(create.this, exp.Schema)
        self.assertIsInstance(create.this.expressions[0], exp.ColumnDef)
        tablespace, pctfree, storage = create.args["properties"].expressions
        self.assertIsInstance(tablespace, exp.TableSpaceProperty)
        self.assertEqual(pctfree.name, "PCTFREE")
        self.assertEqual(pctfree.args["value"], exp.Literal.number(10))
        self.assertIsInstance(storage, exp.StorageProperty)
        self.assertEqual(storage.expressions[0].name, "INITIAL")
        self.assertEqual(storage.expressions[0].args["value"], exp.var("64K"))

        for options in (
            "INITIAL 65536 NEXT 1048576",
            "INITIAL 64K NEXT 1M MINEXTENTS 1 MAXEXTENTS UNLIMITED MAXSIZE 2M "
            "PCTINCREASE 0 FREELISTS 1 FREELIST GROUPS 1 BUFFER_POOL DEFAULT "
            "FLASH_CACHE DEFAULT CELL_FLASH_CACHE DEFAULT",
            "MAXEXTENTS 100 MAXSIZE UNLIMITED BUFFER_POOL KEEP FLASH_CACHE NONE CELL_FLASH_CACHE KEEP",
            "BUFFER_POOL RECYCLE FLASH_CACHE KEEP CELL_FLASH_CACHE NONE",
        ):
            with self.subTest(options=options):
                create = self.validate_identity(
                    f"CREATE TABLE t (id NUMBER) STORAGE ({options}) TABLESPACE users LOGGING"
                ).assert_is(exp.Create)
                with self.assertRaisesRegex(UnsupportedError, "storageproperty"):
                    create.sql("postgres", unsupported_level=ErrorLevel.RAISE)

        self.validate_identity(
            "CREATE TABLE t (id NUMBER) storage (initial 64 k next 1 m) nologging",
            "CREATE TABLE t (id NUMBER) STORAGE (INITIAL 64K NEXT 1M) NOLOGGING",
        )
        create = self.validate_identity(
            "CREATE TABLE t STORAGE (INITIAL 64K) NOLOGGING AS SELECT 1 AS id FROM dual"
        ).assert_is(exp.Create)
        self.assertIsInstance(create.expression, exp.Select)
        self.validate_identity(
            "CREATE TABLE t (\n  id NUMBER\n)\nPCTFREE 10\nSTORAGE (INITIAL 64K NEXT 1M)\nLOGGING",
            pretty=True,
        )

        for clause in (
            "PCTFREE",
            "STORAGE ()",
            "STORAGE (INITIAL)",
            "STORAGE (FREELIST 1)",
            "STORAGE (INITIAL 64K",
            "STORAGE (INITIAL 64K UNKNOWN 1)",
        ):
            with self.subTest(clause=clause), self.assertRaises(ParseError):
                self.parse_one(f"CREATE TABLE t (id NUMBER) {clause}")

    def test_partition_selection(self):
        for keyword in ("PARTITION", "SUBPARTITION"):
            for name in ("p1", '"P1"'):
                for alias in ("", " s"):
                    with self.subTest(keyword=keyword, name=name, alias=alias):
                        sql = f'SELECT * FROM "SH"."SALES" {keyword}({name}){alias}'
                        table = self.validate_identity(sql).find(exp.Table)
                        partition = table.args["partition"]
                        self.assertIsInstance(partition, exp.Partition)
                        self.assertEqual(partition.args["subpartition"], keyword == "SUBPARTITION")
                        self.assertEqual(partition.expressions[0].sql("oracle"), name)
                        self.assertEqual(table.alias, alias.strip())

        self.validate_identity(
            'SELECT * FROM "SH"."SALES" PARTITION ("P1") s',
            'SELECT * FROM "SH"."SALES" PARTITION("P1") s',
        )
        self.validate_identity(
            "SELECT s.col1 FROM sales PARTITION(p1) s JOIN sales SUBPARTITION(sp1) t ON s.id = t.id"
        )

    def test_insert_partition(self):
        for keyword in ("PARTITION", "SUBPARTITION"):
            for alias in ("", " s"):
                for columns in ("", " (col1)"):
                    with self.subTest(keyword=keyword, alias=alias, columns=columns):
                        sql = f"INSERT INTO sales {keyword}(p1){alias}{columns} VALUES (1)"
                        insert = self.validate_identity(sql)
                        table = insert.find(exp.Table)
                        self.assertIsInstance(table.args["partition"], exp.Partition)
                        self.assertEqual(
                            table.args["partition"].args["subpartition"], keyword == "SUBPARTITION"
                        )
                        self.assertEqual(table.alias, alias.strip())
                        if columns:
                            self.assertIsInstance(insert.this, exp.Schema)
                            self.assertEqual(insert.this.expressions[0].name, "col1")

        self.validate_identity(
            "INSERT INTO sales PARTITION (p1) (col1) VALUES (1)",
            "INSERT INTO sales PARTITION(p1) (col1) VALUES (1)",
        )
        self.validate_identity('INSERT INTO "SH"."SALES" SUBPARTITION("P1") s (col1) VALUES (1)')
        self.validate_identity("INSERT INTO sales s (col1) VALUES (1)")
        self.validate_identity('INSERT INTO sales "PARTITION" (col1) VALUES (1)')
        self.validate_identity("INSERT INTO sales PARTITION(p1) (col1) SELECT col1 FROM source")

    def test_flashback(self):
        for kind, value in (
            ("SCN", "123456"),
            ("SCN", ":scn"),
            ("SCN", "(123456 + 1)"),
            ("SCN", "123456 + 1"),
            ("TIMESTAMP", "SYSTIMESTAMP"),
            ("TIMESTAMP", "SYSDATE - 1 / 24"),
            ("TIMESTAMP", "SYSTIMESTAMP - INTERVAL '1' HOUR"),
            (
                "TIMESTAMP",
                "TO_TIMESTAMP('2026-10-10 12:00:00', 'YYYY-MM-DD HH24:MI:SS')",
            ),
        ):
            for alias in ("", " s"):
                with self.subTest(kind=kind, value=value, alias=alias):
                    sql = f'SELECT * FROM "SH"."SALES" AS OF {kind} {value}{alias}'
                    table = self.validate_identity(sql).find(exp.Table)
                    version = table.args["version"]
                    self.assertIsInstance(version, exp.Version)
                    self.assertEqual(version.this, kind)
                    self.assertEqual(version.text("kind"), "AS OF")
                    self.assertEqual(version.expression.sql("oracle"), value)
                    self.assertEqual(table.alias, alias.strip())

        self.validate_identity("SELECT * FROM sales PARTITION(p1) AS OF SCN 123456 s")
        self.validate_identity("SELECT * FROM sales SAMPLE (10) AS OF SCN 123456 s")
        self.validate_identity(
            "SELECT * FROM sales SUBPARTITION(sp1) SAMPLE (10) AS OF TIMESTAMP SYSDATE - 1 s WHERE s.id = 1"
        )
        self.validate_all(
            "SELECT * FROM sales SAMPLE (10) AS OF TIMESTAMP TO_TIMESTAMP('2026-10-10 12:00:00', 'YYYY-MM-DD HH24:MI:SS.FF6') s",
            read={
                "spark": "SELECT * FROM sales TIMESTAMP AS OF '2026-10-10 12:00:00' TABLESAMPLE (10 PERCENT) AS s",
            },
        )
        self.validate_identity(
            "SELECT s.col1 FROM sales AS OF SCN 123456 s JOIN sales AS OF SCN 123457 t ON s.id = t.id"
        )
        self.validate_identity("SELECT * FROM sales AS s", "SELECT * FROM sales s")
        self.validate_all(
            "SELECT * FROM sales AS OF TIMESTAMP TO_TIMESTAMP('2026-10-10 12:00:00', 'YYYY-MM-DD HH24:MI:SS.FF6') s",
            read={
                "bigquery": "SELECT * FROM sales AS s FOR SYSTEM_TIME AS OF '2026-10-10 12:00:00'",
            },
            write={
                "bigquery": "SELECT * FROM sales AS s FOR SYSTEM_TIME AS OF PARSE_TIMESTAMP('%F %H:%M:%E6S', '2026-10-10 12:00:00')",
            },
        )
        self.validate_all(
            "SELECT * FROM sales AS OF TIMESTAMP TO_TIMESTAMP('2026-10-10 12:00:00.123456', 'YYYY-MM-DD HH24:MI:SS.FF6') s",
            read={
                "bigquery": "SELECT * FROM sales AS s FOR SYSTEM_TIME AS OF '2026-10-10 12:00:00.123456'",
                "spark": "SELECT * FROM sales TIMESTAMP AS OF '2026-10-10 12:00:00.123456' AS s",
            },
        )
        self.assertEqual(
            exp.Version(this="SCN", kind="AS OF", expression=exp.Literal.number(123456)).sql(
                "oracle"
            ),
            "AS OF SCN 123456",
        )

    def test_regexp_replace(self):
        for sql, expected in (
            ("REGEXP_REPLACE('abcb', 'b')", "REGEXP_REPLACE('abcb', 'b', '')"),
            ("REGEXP_REPLACE(subject, pattern)", "REGEXP_REPLACE(subject, pattern, '')"),
            ("REGEXP_REPLACE(subject, pattern, NULL)", "REGEXP_REPLACE(subject, pattern, NULL)"),
        ):
            self.validate_all(
                sql,
                write=dict.fromkeys(
                    ("bigquery", "hive", "spark2", "spark", "databricks"), expected
                ),
            )

    def test_timestamp_with_local_time_zone(self):
        self.validate_identity("CAST(NULL AS TIMESTAMP WITH LOCAL TIME ZONE)")
        with_precision = "CAST(NULL AS TIMESTAMP(3) WITH LOCAL TIME ZONE)"
        self.validate_all(
            with_precision,
            read={"snowflake": "CAST(NULL AS TIMESTAMP_LTZ(3))"},
            write={"oracle": with_precision},
        )

    def test_oracle(self):
        self.validate_identity("SELECT top, x FROM t")
        self.validate_identity("SELECT TOP(5), x FROM t")
        self.validate_identity("1 /* /* */", "1 /* / * */")
        self.validate_all(
            "SELECT CONNECT_BY_ROOT x y",
            write={
                "": "SELECT CONNECT_BY_ROOT x AS y",
                "oracle": "SELECT CONNECT_BY_ROOT x AS y",
            },
        )
        self.parse_one("ALTER TABLE tbl_name DROP FOREIGN KEY fk_symbol").assert_is(exp.Alter)

        self.validate_identity("SELECT NTH_VALUE(x, 2) FROM FIRST OVER (ORDER BY y) AS c FROM t")
        self.validate_identity(
            "SELECT NTH_VALUE(x, 2) FROM LAST IGNORE NULLS OVER (ORDER BY y) AS c FROM t"
        )
        self.validate_identity(
            "SELECT NTH_VALUE(x, 2) FROM FIRST RESPECT NULLS OVER (ORDER BY y) AS c FROM t"
        )
        self.validate_identity("XMLELEMENT(EVALNAME foo + bar)")
        self.validate_identity("SELECT BITMAP_BUCKET_NUMBER(32769)")
        self.validate_identity("SELECT BITMAP_CONSTRUCT_AGG(value)")
        self.validate_identity("DBMS_RANDOM.NORMAL")
        self.validate_identity("DBMS_RANDOM.VALUE(low, high)").assert_is(exp.Rand)
        self.validate_identity("DBMS_RANDOM.VALUE()").assert_is(exp.Rand)
        self.validate_identity("CAST(value AS NUMBER DEFAULT 0 ON CONVERSION ERROR)")
        self.validate_identity("SYSDATE")
        self.validate_identity("CREATE GLOBAL TEMPORARY TABLE t AS SELECT * FROM orders")
        self.validate_identity("CREATE PRIVATE TEMPORARY TABLE t AS SELECT * FROM orders")
        self.validate_identity("REGEXP_REPLACE('source', 'search')")
        self.validate_identity("TIMESTAMP(3) WITH TIME ZONE")
        self.validate_identity("SYSTIMESTAMP").assert_is(exp.Systimestamp)
        self.validate_identity("SELECT SYSTIMESTAMP AT TIME ZONE 'UTC'")
        self.validate_identity("CURRENT_TIMESTAMP(precision)")
        self.validate_identity("ALTER TABLE tbl_name DROP FOREIGN KEY fk_symbol")
        self.validate_identity("ALTER TABLE Payments ADD Stock NUMBER NOT NULL")
        self.validate_identity("SELECT x FROM t WHERE cond FOR UPDATE")
        self.validate_identity("SELECT JSON_OBJECT(k1: v1 FORMAT JSON, k2: v2 FORMAT JSON)")
        self.validate_identity("SELECT JSON_OBJECT('name': first_name || ' ' || last_name) FROM t")
        self.validate_identity("COALESCE(c1, c2, c3)")
        self.validate_identity("SELECT * FROM TABLE(foo)")
        self.validate_identity("SELECT a$x#b")
        self.validate_identity("SELECT :OBJECT")
        self.validate_identity("SELECT * FROM t FOR UPDATE")
        self.validate_identity("SELECT * FROM t FOR UPDATE WAIT 5")
        self.validate_identity("SELECT * FROM t FOR UPDATE NOWAIT")
        self.validate_identity("SELECT * FROM t FOR UPDATE SKIP LOCKED")
        self.validate_identity("SELECT * FROM t FOR UPDATE OF s.t.c, s.t.v")
        self.validate_identity("SELECT * FROM t FOR UPDATE OF s.t.c, s.t.v NOWAIT")
        self.validate_identity("SELECT * FROM t FOR UPDATE OF s.t.c, s.t.v SKIP LOCKED")
        self.validate_identity("SELECT STANDARD_HASH('hello')")
        self.validate_identity("SELECT STANDARD_HASH('hello', 'MD5')")
        self.validate_identity("SELECT * FROM table_name@dblink_name.database_link_domain")
        self.validate_identity("SELECT * FROM table_name SAMPLE (25) s")
        self.validate_identity("SELECT COUNT(*) * 10 FROM orders SAMPLE (10) SEED (1)")
        self.validate_identity("SELECT * FROM V$SESSION")
        self.validate_identity("SELECT TO_DATE('January 15, 1989, 11:00 A.M.')")
        self.validate_identity(
            "SELECT TO_DATE(c, 'DD-MON-YYYY', 'NLS_DATE_LANGUAGE = AMERICAN') FROM t"
        )
        self.validate_identity(
            "SELECT TO_TIMESTAMP(c, 'DD-MON-YYYY', 'NLS_DATE_LANGUAGE = AMERICAN') FROM t"
        )
        self.validate_identity("SELECT INSTR(haystack, needle)")
        self.validate_all(
            "SELECT fred FROM barney WHERE dino ^= 'wilma'",
            write={
                "oracle": "SELECT fred FROM barney WHERE dino <> 'wilma'",
                "postgres": "SELECT fred FROM barney WHERE dino <> 'wilma'",
            },
        )
        self.validate_identity(
            "SELECT (TIMESTAMP '2025-12-30 20:00:00' - TIMESTAMP '2025-12-29 14:30:00') DAY TO SECOND",
            "SELECT (TO_TIMESTAMP('2025-12-30 20:00:00', 'YYYY-MM-DD HH24:MI:SS.FF6') - TO_TIMESTAMP('2025-12-29 14:30:00', 'YYYY-MM-DD HH24:MI:SS.FF6')) DAY TO SECOND",
        )
        self.validate_identity("SELECT (SYSTIMESTAMP - order_date) DAY(9) TO SECOND FROM orders")
        self.validate_identity("SELECT (SYSTIMESTAMP - order_date) DAY(9) TO SECOND(3) FROM orders")
        self.validate_identity(
            "SELECT * FROM consumer LEFT JOIN groceries ON consumer.groceries_id = consumer.id PIVOT(MAX(type_id) FOR consumer_type IN (1, 2, 3, 4))"
        )
        self.validate_identity(
            "SELECT * FROM test UNPIVOT INCLUDE NULLS (value FOR Description IN (col AS 'PREFIX ' || CHR(38) || ' SUFFIX'))"
        )
        self.validate_identity(
            "SELECT * FROM sales UNPIVOT(q FOR p IN (q1 AS 'Prod1', q2 AS 'Prod2'))"
        )
        self.validate_identity("SELECT * FROM sales UNPIVOT(q FOR p IN (q1 AS 1, q2 AS 2))")
        self.validate_identity(
            "SELECT last_name, employee_id, manager_id, LEVEL FROM employees START WITH employee_id = 100 CONNECT BY PRIOR employee_id = manager_id ORDER SIBLINGS BY last_name"
        )
        self.validate_identity(
            "ALTER TABLE Payments ADD (Stock NUMBER NOT NULL, dropid VARCHAR2(500) NOT NULL)"
        )
        self.validate_identity(
            "SELECT JSON_ARRAYAGG(JSON_OBJECT('RNK': RNK, 'RATING_CODE': RATING_CODE, 'DATE_VALUE': DATE_VALUE, 'AGENT_ID': AGENT_ID RETURNING CLOB) RETURNING CLOB) AS JSON_DATA FROM tablename"
        )
        self.validate_identity(
            "SELECT JSON_ARRAY(FOO() FORMAT JSON, BAR() NULL ON NULL RETURNING CLOB STRICT)"
        )
        self.validate_identity(
            "SELECT JSON_ARRAYAGG(FOO() FORMAT JSON ORDER BY bar NULL ON NULL RETURNING CLOB STRICT)"
        )
        self.validate_identity(
            "SELECT COUNT(1) INTO V_Temp FROM TABLE(CAST(somelist AS data_list)) WHERE col LIKE '%contact'"
        )
        self.validate_identity(
            "SELECT * FROM t WHERE c LIKE (:v)",
        )
        self.validate_identity(
            "SELECT department_id INTO v_department_id FROM departments FETCH FIRST 1 ROWS ONLY"
        )
        self.validate_identity(
            "SELECT department_id BULK COLLECT INTO v_department_ids FROM departments"
        )
        self.validate_identity(
            "SELECT department_id, department_name BULK COLLECT INTO v_department_ids, v_department_names FROM departments"
        )
        self.validate_identity(
            "SELECT MIN(column_name) KEEP (DENSE_RANK FIRST ORDER BY column_name DESC) FROM table_name"
        )
        self.validate_identity(
            'XMLELEMENT("ImageID", image.id)',
            'XMLELEMENT(NAME "ImageID", image.id)',
        )
        self.validate_identity(
            "SELECT CAST('January 15, 1989, 11:00 A.M.' AS DATE DEFAULT NULL ON CONVERSION ERROR, 'Month dd, YYYY, HH:MI A.M.') FROM DUAL",
            "SELECT TO_DATE('January 15, 1989, 11:00 A.M.', 'Month dd, YYYY, HH12:MI A.M.') FROM DUAL",
        )
        self.validate_identity(
            "SELECT TRUNC(SYSDATE)",
            "SELECT TRUNC(SYSDATE, 'DD')",
        )
        self.validate_identity(
            """SELECT JSON_OBJECT(KEY 'key1' IS emp.column1, KEY 'key2' IS emp.column1) "emp_key" FROM emp""",
            """SELECT JSON_OBJECT('key1': emp.column1, 'key2': emp.column1) AS "emp_key" FROM emp""",
        )
        self.validate_identity(
            "SELECT JSON_OBJECTAGG(KEY department_name VALUE department_id) FROM dep WHERE id <= 30",
            "SELECT JSON_OBJECTAGG(department_name: department_id) FROM dep WHERE id <= 30",
        )
        self.validate_identity(
            "SELECT last_name, department_id, salary, MIN(salary) KEEP (DENSE_RANK FIRST ORDER BY commission_pct) "
            'OVER (PARTITION BY department_id) AS "Worst", MAX(salary) KEEP (DENSE_RANK LAST ORDER BY commission_pct) '
            'OVER (PARTITION BY department_id) AS "Best" FROM employees ORDER BY department_id, salary, last_name'
        )
        self.validate_identity(
            "SELECT UNIQUE col1, col2 FROM table",
            "SELECT DISTINCT col1, col2 FROM table",
        )
        self.validate_identity(
            "SELECT * FROM T ORDER BY I OFFSET NVL(:variable1, 10) ROWS FETCH NEXT NVL(:variable2, 10) ROWS ONLY",
        )
        self.validate_identity(
            "SELECT * FROM t SAMPLE (.25)",
            "SELECT * FROM t SAMPLE (0.25)",
        )
        self.validate_identity("SELECT TO_CHAR(-100, 'L99', 'NL_CURRENCY = '' AusDollars '' ')")
        self.validate_identity(
            "SELECT * FROM t START WITH col CONNECT BY NOCYCLE PRIOR col1 = col2"
        )
        self.validate_identity(
            "SELECT id FROM t START WITH (parent_id IS NULL) CONNECT BY PRIOR id = parent_id"
        )
        self.validate_identity("SELECT id FROM t START WITH (x) CONNECT BY PRIOR id = parent_id")

        self.validate_all(
            "SELECT NTH_VALUE(x, 2) FROM LAST OVER (ORDER BY y) AS c FROM t",
            write={
                "oracle": "SELECT NTH_VALUE(x, 2) FROM LAST OVER (ORDER BY y) AS c FROM t",
                "snowflake": "SELECT NTH_VALUE(x, 2) FROM LAST OVER (ORDER BY y) AS c FROM t",
                # FROM LAST is lossy in dialects that don't support it
                "duckdb": "SELECT NTH_VALUE(x, 2) OVER (ORDER BY y) AS c FROM t",
                "postgres": UnsupportedError,
            },
        )
        self.validate_all(
            "SELECT DBMS_RANDOM.VALUE()",
            read={
                "oracle": "SELECT DBMS_RANDOM.VALUE",
                "postgres": "SELECT RANDOM()",
            },
            write={
                "oracle": "SELECT DBMS_RANDOM.VALUE()",
                "postgres": "SELECT RANDOM()",
            },
        )
        self.validate_all(
            "SELECT TRIM('|' FROM '||Hello ||| world||')",
            write={
                "clickhouse": "SELECT TRIM(BOTH '|' FROM '||Hello ||| world||')",
                "oracle": "SELECT TRIM('|' FROM '||Hello ||| world||')",
            },
        )
        self.validate_all(
            "SELECT department_id, department_name INTO v_department_id, v_department_name FROM departments FETCH FIRST 1 ROWS ONLY",
            write={
                "oracle": "SELECT department_id, department_name INTO v_department_id, v_department_name FROM departments FETCH FIRST 1 ROWS ONLY",
                "postgres": UnsupportedError,
                "tsql": UnsupportedError,
            },
        )
        self.validate_all(
            "SELECT * FROM test WHERE MOD(col1, 4) = 3",
            read={
                "duckdb": "SELECT * FROM test WHERE col1 % 4 = 3",
            },
            write={
                "duckdb": "SELECT * FROM test WHERE col1 % 4 = 3",
                "oracle": "SELECT * FROM test WHERE MOD(col1, 4) = 3",
            },
        )
        self.validate_all(
            "CURRENT_TIMESTAMP BETWEEN TO_DATE(f.C_SDATE, 'YYYY/MM/DD') AND TO_DATE(f.C_EDATE, 'YYYY/MM/DD')",
            read={
                "postgres": "CURRENT_TIMESTAMP BETWEEN TO_DATE(f.C_SDATE, 'yyyy/mm/dd') AND TO_DATE(f.C_EDATE, 'yyyy/mm/dd')",
            },
            write={
                "oracle": "CURRENT_TIMESTAMP BETWEEN TO_DATE(f.C_SDATE, 'YYYY/MM/DD') AND TO_DATE(f.C_EDATE, 'YYYY/MM/DD')",
                "postgres": "CURRENT_TIMESTAMP BETWEEN TO_DATE(f.C_SDATE, 'YYYY/MM/DD') AND TO_DATE(f.C_EDATE, 'YYYY/MM/DD')",
            },
        )
        self.validate_all(
            "TO_CHAR(x)",
            write={
                "doris": "CAST(x AS STRING)",
                "oracle": "TO_CHAR(x)",
            },
        )
        self.validate_all(
            "TO_NUMBER(expr, fmt, nlsparam)",
            read={
                "teradata": "TO_NUMBER(expr, fmt, nlsparam)",
            },
            write={
                "oracle": "TO_NUMBER(expr, fmt, nlsparam)",
                "teradata": "TO_NUMBER(expr, fmt, nlsparam)",
            },
        )
        self.validate_all(
            "TO_NUMBER(x)",
            write={
                "bigquery": "CAST(x AS FLOAT64)",
                "doris": "CAST(x AS DOUBLE)",
                "drill": "CAST(x AS DOUBLE)",
                "duckdb": "CAST(x AS DOUBLE)",
                "hive": "CAST(x AS DOUBLE)",
                "mysql": "CAST(x AS DOUBLE)",
                "oracle": "TO_NUMBER(x)",
                "postgres": "CAST(x AS DOUBLE PRECISION)",
                "presto": "CAST(x AS DOUBLE)",
                "redshift": "CAST(x AS DOUBLE PRECISION)",
                "snowflake": "TO_NUMBER(x)",
                "spark": "CAST(x AS DOUBLE)",
                "spark2": "CAST(x AS DOUBLE)",
                "starrocks": "CAST(x AS DOUBLE)",
                "tableau": "CAST(x AS DOUBLE)",
                "teradata": "TO_NUMBER(x)",
            },
        )
        self.validate_all(
            "TO_NUMBER(x, fmt)",
            read={
                "databricks": "TO_NUMBER(x, fmt)",
                "drill": "TO_NUMBER(x, fmt)",
                "postgres": "TO_NUMBER(x, fmt)",
                "snowflake": "TO_NUMBER(x, fmt)",
                "spark": "TO_NUMBER(x, fmt)",
                "redshift": "TO_NUMBER(x, fmt)",
                "teradata": "TO_NUMBER(x, fmt)",
            },
            write={
                "databricks": "TO_NUMBER(x, fmt)",
                "drill": "TO_NUMBER(x, fmt)",
                "oracle": "TO_NUMBER(x, fmt)",
                "postgres": "TO_NUMBER(x, fmt)",
                "snowflake": "TO_NUMBER(x, fmt)",
                "spark": "TO_NUMBER(x, fmt)",
                "redshift": "TO_NUMBER(x, fmt)",
                "teradata": "TO_NUMBER(x, fmt)",
            },
        )
        # https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/TO_NUMBER.html
        self.validate_identity("TO_NUMBER('dino' DEFAULT 0 ON CONVERSION ERROR)")
        self.validate_identity("TO_NUMBER('dino' DEFAULT 0 ON CONVERSION ERROR, '9999')")
        self.validate_identity(
            "TO_NUMBER('dino' DEFAULT 0 ON CONVERSION ERROR, '9999', 'NLS_NUMERIC_CHARACTERS = ''.,''')"
        )
        self.validate_all(
            "SELECT CAST(NULL AS VARCHAR2(2328 CHAR)) AS COL1",
            write={
                "oracle": "SELECT CAST(NULL AS VARCHAR2(2328 CHAR)) AS COL1",
                "spark": "SELECT CAST(NULL AS VARCHAR(2328)) AS COL1",
            },
        )
        self.validate_all(
            "SELECT CAST(NULL AS VARCHAR2(2328 BYTE)) AS COL1",
            write={
                "oracle": "SELECT CAST(NULL AS VARCHAR2(2328 BYTE)) AS COL1",
                "spark": "SELECT CAST(NULL AS VARCHAR(2328)) AS COL1",
            },
        )
        self.validate_all(
            "DATE '2022-01-01'",
            write={
                "": "DATE_STR_TO_DATE('2022-01-01')",
                "mysql": "CAST('2022-01-01' AS DATE)",
                "oracle": "TO_DATE('2022-01-01', 'YYYY-MM-DD')",
                "postgres": "CAST('2022-01-01' AS DATE)",
            },
        )
        self.validate_all(
            "SELECT TO_CHAR(x, 'IYYY-IW')",
            read={
                "duckdb": "SELECT STRFTIME(x, '%G-%V')",
            },
        )
        self.validate_all(
            "SELECT TO_CHAR(CAST(x AS DATE), 'IYYY-IW')",
            read={
                "bigquery": "SELECT FORMAT_DATE('%G-%V', x)",
            },
        )

        self.validate_all(
            "x::binary_double",
            write={
                "oracle": "CAST(x AS DOUBLE PRECISION)",
                "": "CAST(x AS DOUBLE)",
            },
        )
        self.validate_all(
            "x::binary_float",
            write={
                "oracle": "CAST(x AS FLOAT)",
                "": "CAST(x AS FLOAT)",
            },
        )
        self.validate_all(
            "CAST(x AS sch.udt)",
            read={
                "postgres": "CAST(x AS sch.udt)",
            },
            write={
                "oracle": "CAST(x AS sch.udt)",
                "postgres": "CAST(x AS sch.udt)",
            },
        )
        self.validate_all(
            "SELECT TO_TIMESTAMP('2024-12-12 12:12:12.000000', 'YYYY-MM-DD HH24:MI:SS.FF6')",
            write={
                "oracle": "SELECT TO_TIMESTAMP('2024-12-12 12:12:12.000000', 'YYYY-MM-DD HH24:MI:SS.FF6')",
                "duckdb": "SELECT STRPTIME('2024-12-12 12:12:12.000000', '%Y-%m-%d %H:%M:%S.%f')",
            },
        )
        self.validate_all(
            "SELECT TO_DATE('2024-12-12', 'YYYY-MM-DD')",
            write={
                "oracle": "SELECT TO_DATE('2024-12-12', 'YYYY-MM-DD')",
                "duckdb": "SELECT CAST(STRPTIME('2024-12-12', '%Y-%m-%d') AS DATE)",
            },
        )
        self.validate_identity(
            """SELECT * FROM t ORDER BY a ASC NULLS LAST, b ASC NULLS FIRST, c DESC NULLS LAST, d DESC NULLS FIRST""",
            """SELECT * FROM t ORDER BY a ASC, b ASC NULLS FIRST, c DESC NULLS LAST, d DESC""",
        )
        self.validate_all(
            "NVL(NULL, 1)",
            write={
                "oracle": "NVL(NULL, 1)",
                "": "COALESCE(NULL, 1)",
                "clickhouse": "COALESCE(NULL, 1)",
            },
        )
        self.validate_all(
            "TRIM(BOTH 'h' FROM 'Hello World')",
            write={
                "oracle": "TRIM(BOTH 'h' FROM 'Hello World')",
                "clickhouse": "TRIM(BOTH 'h' FROM 'Hello World')",
            },
        )
        self.validate_identity(
            "SELECT /*+ ORDERED */* FROM tbl", "SELECT /*+ ORDERED */ * FROM tbl"
        )
        self.validate_identity(
            "SELECT /* test */ /*+ ORDERED */* FROM tbl",
            "/* test */ SELECT /*+ ORDERED */ * FROM tbl",
        )
        self.validate_identity(
            "SELECT /*+ ORDERED */*/* test */ FROM tbl",
            "SELECT /*+ ORDERED */ * /* test */ FROM tbl",
        )

        self.validate_all(
            "SELECT * FROM t FETCH FIRST 10 ROWS ONLY",
            write={
                "oracle": "SELECT * FROM t FETCH FIRST 10 ROWS ONLY",
                "tsql": "SELECT * FROM t ORDER BY (SELECT NULL) OFFSET 0 ROWS FETCH FIRST 10 ROWS ONLY",
            },
        )
        self.validate_identity("CREATE OR REPLACE FORCE VIEW foo1.foo2")
        self.validate_identity("TO_TIMESTAMP('foo')")
        self.validate_identity(
            "SELECT TO_TIMESTAMP('05 Dec 2000 10:00 AM', 'DD Mon YYYY HH12:MI AM')"
        )
        self.validate_identity(
            "SELECT TO_TIMESTAMP('05 Dec 2000 10:00 PM', 'DD Mon YYYY HH12:MI PM')"
        )
        self.validate_identity(
            "SELECT TO_TIMESTAMP('05 Dec 2000 10:00 A.M.', 'DD Mon YYYY HH12:MI A.M.')"
        )
        self.validate_identity(
            "SELECT TO_TIMESTAMP('05 Dec 2000 10:00 P.M.', 'DD Mon YYYY HH12:MI P.M.')"
        )
        self.validate_identity(
            "SELECT CUME_DIST(15, 0.05) WITHIN GROUP (ORDER BY col1, col2) FROM t"
        )
        self.validate_identity(
            "SELECT DENSE_RANK(15, 0.05) WITHIN GROUP (ORDER BY col1, col2) FROM t"
        )
        self.validate_identity("SELECT RANK(15, 0.05) WITHIN GROUP (ORDER BY col1, col2) FROM t")
        self.validate_identity(
            "SELECT PERCENT_RANK(15, 0.05) WITHIN GROUP (ORDER BY col1, col2) FROM t"
        )
        self.validate_identity("L2_DISTANCE(x, y)")
        self.validate_identity("BITMAP_OR_AGG(x)")
        self.validate_identity("SELECT VAR_POP(a) FROM t")
        self.validate_identity("SELECT APPROX_COUNT_DISTINCT(a) FROM t")

    def test_pivot_syntax_restrictions(self):
        """Oracle only accepts simple column names in a (UN)PIVOT's FOR clause and IN-list
        (ORA-01748), and rejects AS before the operator's alias (ORA-03048). The aggregate
        itself may stay qualified. All of these were executed against Oracle Free.
        """
        self.validate_all(
            "SELECT * FROM t UNPIVOT(revenue FOR month IN (t.jan, t.feb)) AS u",
            write={"oracle": "SELECT * FROM t UNPIVOT(revenue FOR month IN (jan, feb)) u"},
        )
        self.validate_all(
            "SELECT * FROM t PIVOT(SUM(t.val) FOR t.cat IN ('a' AS a)) AS p",
            write={"oracle": "SELECT * FROM t PIVOT(SUM(t.val) FOR cat IN ('a' AS a)) p"},
        )

        # qualify qualifies the IN-list in the AST, which must not reach the generated SQL
        self.assertEqual(
            qualify(
                parse_one(
                    "SELECT * FROM t UNPIVOT(revenue FOR month IN (jan, feb))", dialect="oracle"
                ),
                schema={"t": {"id": "int", "jan": "int", "feb": "int"}},
                dialect="oracle",
            ).sql(dialect="oracle"),
            'SELECT "T"."ID" AS "ID", "T"."MONTH" AS "MONTH", "T"."REVENUE" AS "REVENUE" '
            'FROM "T" "T" UNPIVOT("REVENUE" FOR "MONTH" IN ("JAN", "FEB")) "T"',
        )

    def test_join_marker(self):
        self.validate_identity("SELECT e1.x, e2.x FROM e e1, e e2 WHERE e1.y (+) = e2.y")

        self.validate_all(
            "SELECT e1.x, e2.x FROM e e1, e e2 WHERE e1.y = e2.y (+)",
            write={"": UnsupportedError},
        )
        self.validate_all(
            "SELECT e1.x, e2.x FROM e e1, e e2 WHERE e1.y = e2.y (+)",
            write={
                "": "SELECT e1.x, e2.x FROM e AS e1, e AS e2 WHERE e1.y = e2.y",
                "oracle": "SELECT e1.x, e2.x FROM e e1, e e2 WHERE e1.y = e2.y (+)",
            },
        )

    def test_hints(self):
        self.validate_identity("SELECT /*+ USE_NL(A B) */ A.COL_TEST FROM TABLE_A A, TABLE_B B")
        self.validate_identity(
            "SELECT /*+ INDEX(v.j jhist_employee_ix (employee_id start_date)) */ * FROM v"
        )
        self.validate_identity(
            "SELECT /*+ USE_NL(A B C) */ A.COL_TEST FROM TABLE_A A, TABLE_B B, TABLE_C C"
        )
        self.validate_identity(
            "SELECT /*+ NO_INDEX(employees emp_empid) */ employee_id FROM employees WHERE employee_id > 200"
        )
        self.validate_identity(
            "SELECT /*+ NO_INDEX_FFS(items item_order_ix) */ order_id FROM order_items items"
        )
        self.validate_identity(
            "SELECT /*+ LEADING(e j) */ * FROM employees e, departments d, job_history j WHERE e.department_id = d.department_id AND e.hire_date = j.start_date"
        )
        self.validate_identity("INSERT /*+ APPEND */ INTO IAP_TBL (id, col1) VALUES (2, 'test2')")
        self.validate_identity("INSERT /*+ APPEND_VALUES */ INTO dest_table VALUES (i, 'Value')")
        self.validate_identity("INSERT /*+ APPEND(d) */ INTO dest d VALUES (i, 'Value')")
        self.validate_identity(
            "INSERT /*+ APPEND(d) */ INTO dest d (i, value) SELECT 1, 'value' FROM dual"
        )
        self.validate_identity(
            "SELECT /*+ LEADING(departments employees) USE_NL(employees) */ * FROM employees JOIN departments ON employees.department_id = departments.department_id",
            """SELECT /*+ LEADING(departments employees)
  USE_NL(employees) */
  *
FROM employees
JOIN departments
  ON employees.department_id = departments.department_id""",
            pretty=True,
        )
        self.validate_identity(
            "SELECT /*+ USE_NL(bbbbbbbbbbbbbbbbbbbbbbbb) LEADING(aaaaaaaaaaaaaaaaaaaaaaaa bbbbbbbbbbbbbbbbbbbbbbbb cccccccccccccccccccccccc dddddddddddddddddddddddd) INDEX(cccccccccccccccccccccccc) */ * FROM aaaaaaaaaaaaaaaaaaaaaaaa JOIN bbbbbbbbbbbbbbbbbbbbbbbb ON aaaaaaaaaaaaaaaaaaaaaaaa.id = bbbbbbbbbbbbbbbbbbbbbbbb.a_id JOIN cccccccccccccccccccccccc ON bbbbbbbbbbbbbbbbbbbbbbbb.id = cccccccccccccccccccccccc.b_id JOIN dddddddddddddddddddddddd ON cccccccccccccccccccccccc.id = dddddddddddddddddddddddd.c_id",
        )
        self.validate_identity(
            "SELECT /*+ USE_NL(bbbbbbbbbbbbbbbbbbbbbbbb) LEADING(aaaaaaaaaaaaaaaaaaaaaaaa bbbbbbbbbbbbbbbbbbbbbbbb cccccccccccccccccccccccc dddddddddddddddddddddddd) INDEX(cccccccccccccccccccccccc) */ * FROM aaaaaaaaaaaaaaaaaaaaaaaa JOIN bbbbbbbbbbbbbbbbbbbbbbbb ON aaaaaaaaaaaaaaaaaaaaaaaa.id = bbbbbbbbbbbbbbbbbbbbbbbb.a_id JOIN cccccccccccccccccccccccc ON bbbbbbbbbbbbbbbbbbbbbbbb.id = cccccccccccccccccccccccc.b_id JOIN dddddddddddddddddddddddd ON cccccccccccccccccccccccc.id = dddddddddddddddddddddddd.c_id",
            """SELECT /*+ USE_NL(bbbbbbbbbbbbbbbbbbbbbbbb)
  LEADING(
    aaaaaaaaaaaaaaaaaaaaaaaa
    bbbbbbbbbbbbbbbbbbbbbbbb
    cccccccccccccccccccccccc
    dddddddddddddddddddddddd
  )
  INDEX(cccccccccccccccccccccccc) */
  *
FROM aaaaaaaaaaaaaaaaaaaaaaaa
JOIN bbbbbbbbbbbbbbbbbbbbbbbb
  ON aaaaaaaaaaaaaaaaaaaaaaaa.id = bbbbbbbbbbbbbbbbbbbbbbbb.a_id
JOIN cccccccccccccccccccccccc
  ON bbbbbbbbbbbbbbbbbbbbbbbb.id = cccccccccccccccccccccccc.b_id
JOIN dddddddddddddddddddddddd
  ON cccccccccccccccccccccccc.id = dddddddddddddddddddddddd.c_id""",
            pretty=True,
        )
        # Test that parsing error with keywords like select where etc falls back
        self.validate_identity(
            "SELECT /*+ LEADING(departments employees) USE_NL(employees) select where group by is order by */ * FROM employees JOIN departments ON employees.department_id = departments.department_id",
            """SELECT /*+ LEADING(departments employees) USE_NL(employees) select where group by is order by */
  *
FROM employees
JOIN departments
  ON employees.department_id = departments.department_id""",
            pretty=True,
        )
        # Test that parsing error with , inside hint function falls back
        self.validate_identity(
            "SELECT /*+ LEADING(departments, employees) */ * FROM employees JOIN departments ON employees.department_id = departments.department_id"
        )
        # Test that parsing error with keyword inside hint function falls back
        self.validate_identity(
            "SELECT /*+ LEADING(departments select) */ * FROM employees JOIN departments ON employees.department_id = departments.department_id"
        )

    def test_xml_table(self):
        self.validate_identity("XMLTABLE('x')")
        self.validate_identity("XMLTABLE('x' RETURNING SEQUENCE BY REF)")
        self.validate_identity("XMLTABLE('x' PASSING y)")
        self.validate_identity("XMLTABLE('x' PASSING y RETURNING SEQUENCE BY REF)")
        self.validate_identity(
            "XMLTABLE('x' RETURNING SEQUENCE BY REF COLUMNS a VARCHAR2, b FLOAT)"
        )
        self.validate_identity(
            "SELECT x.* FROM example t, XMLTABLE(XMLNAMESPACES(DEFAULT 'http://example.com/default', 'http://example.com/ns1' AS \"ns1\"), '/root/data' PASSING t.xml COLUMNS id NUMBER PATH '@id', value VARCHAR2(100) PATH 'ns1:value/text()') x"
        )

        self.validate_all(
            """SELECT warehouse_name warehouse,
   warehouse2."Water", warehouse2."Rail"
   FROM warehouses,
   XMLTABLE('/Warehouse'
      PASSING warehouses.warehouse_spec
      COLUMNS
         "Water" varchar2(6) PATH 'WaterAccess',
         "Rail" varchar2(6) PATH 'RailAccess')
      warehouse2""",
            write={
                "oracle": """SELECT
  warehouse_name AS warehouse,
  warehouse2."Water",
  warehouse2."Rail"
FROM warehouses, XMLTABLE(
  '/Warehouse'
  PASSING
    warehouses.warehouse_spec
  COLUMNS
    "Water" VARCHAR2(6) PATH 'WaterAccess',
    "Rail" VARCHAR2(6) PATH 'RailAccess'
) warehouse2""",
            },
            pretty=True,
        )

        self.validate_all(
            """SELECT table_name, column_name, data_default FROM xmltable('ROWSET/ROW'
    passing dbms_xmlgen.getxmltype('SELECT table_name, column_name, data_default FROM user_tab_columns')
    columns table_name      VARCHAR2(128)   PATH '*[1]'
            , column_name   VARCHAR2(128)   PATH '*[2]'
            , data_default  VARCHAR2(2000)  PATH '*[3]'
            );""",
            write={
                "oracle": """SELECT
  table_name,
  column_name,
  data_default
FROM XMLTABLE(
  'ROWSET/ROW'
  PASSING
    dbms_xmlgen.getxmltype('SELECT table_name, column_name, data_default FROM user_tab_columns')
  COLUMNS
    table_name VARCHAR2(128) PATH '*[1]',
    column_name VARCHAR2(128) PATH '*[2]',
    data_default VARCHAR2(2000) PATH '*[3]'
)""",
            },
            pretty=True,
        )

    def test_match_recognize(self):
        clause = "MATCH_RECOGNIZE (PARTITION BY x ORDER BY y PATTERN (A+) DEFINE A AS y > 0)"

        self.validate_identity(f"SELECT * FROM a o {clause} m JOIN b ON m.x = b.x")
        self.validate_identity(f"SELECT * FROM (a {clause} m)")
        self.validate_identity(f"SELECT * FROM (a {clause} m JOIN b ON m.x = b.x)")
        self.validate_identity(f"SELECT * FROM (SELECT x, y FROM a WHERE y > 1) s {clause} m")
        self.validate_identity(
            f"SELECT * FROM LATERAL (SELECT 1 AS x FROM dual) v CROSS JOIN b {clause}"
        )

        self.validate_identity(f"SELECT * FROM c CROSS JOIN a {clause} m")
        self.validate_identity(f"SELECT * FROM (c CROSS JOIN a) {clause} m")

        values = "(VALUES (1, 1), (1, 2)) v(g, h)"
        match = "MATCH_RECOGNIZE (PARTITION BY g ORDER BY h MEASURES COUNT(*) AS n PATTERN (A+) DEFINE A AS h > 0 AND k = 1)"
        query = self.validate_identity(
            f"WITH c AS (SELECT 1 AS k FROM dual) SELECT * FROM {values} CROSS JOIN c {match}"
        )
        self.assertEqual(query.args["from_"].this.this.args["joins"][0].this.name, "c")

        query = self.validate_identity(
            f"WITH c AS (SELECT 1 AS k FROM dual) SELECT * FROM dual d, {values} CROSS JOIN c {match}"
        )
        self.assertEqual(query.args["joins"][0].this.this.args["joins"][0].this.name, "c")

        self.validate_identity(f"SELECT * FROM a JOIN b {clause} m ON a.x = m.x")
        self.validate_identity(f"SELECT * FROM a JOIN b {clause} m USING (x)")
        self.validate_identity(
            "WITH c AS (SELECT 1 AS k FROM dual) SELECT * FROM c JOIN (VALUES (1, 1), (1, 2)) AS v(g, h) "
            "MATCH_RECOGNIZE (PARTITION BY g ORDER BY h MEASURES COUNT(*) AS n PATTERN (A+) DEFINE A AS h > 0) m ON c.k = m.g"
        )
        self.validate_identity(f"SELECT * FROM a {clause} m, b {clause} n")
        self.validate_identity(f"SELECT * FROM c CROSS JOIN (a {clause} m)")

        self.validate_identity(
            """SELECT
  *
FROM sales_history
MATCH_RECOGNIZE (
  PARTITION BY product
  ORDER BY
    tstamp
  MEASURES
    STRT.tstamp AS start_tstamp,
    LAST(UP.tstamp) AS peak_tstamp,
    LAST(DOWN.tstamp) AS end_tstamp,
    MATCH_NUMBER() AS mno
  ONE ROW PER MATCH
  AFTER MATCH SKIP TO LAST DOWN
  PATTERN (STRT UP+ FLAT* DOWN+)
  DEFINE
    UP AS UP.units_sold > PREV(UP.units_sold),
    FLAT AS FLAT.units_sold = PREV(FLAT.units_sold),
    DOWN AS DOWN.units_sold < PREV(DOWN.units_sold)
) MR""",
            pretty=True,
        )

    def test_nonreserved_keywords_as_identifiers(self):
        for keyword in ("SAMPLE", "TABLESAMPLE", "MATCH_RECOGNIZE"):
            with self.subTest(keyword):
                self.validate_identity(
                    f"SELECT 1 {keyword} FROM DUAL", f"SELECT 1 AS {keyword} FROM DUAL"
                )
                self.validate_identity(f"SELECT {keyword} FROM t WHERE {keyword} > 0")
                self.validate_identity(
                    f"SELECT {keyword}, COUNT(*) FROM t GROUP BY {keyword} ORDER BY {keyword}"
                )
                self.validate_identity(
                    f"WITH {keyword} AS (SELECT 1 FROM DUAL) SELECT * FROM {keyword}"
                )

        self.validate_identity(
            "SELECT SUBSTR(MIN(SQL_ID || SQL_TEXT), 14, 120) SAMPLE FROM V$SQLAREA",
            "SELECT SUBSTR(MIN(SQL_ID || SQL_TEXT), 14, 120) AS SAMPLE FROM V$SQLAREA",
        )
        self.validate_identity("SELECT 1 FETCH FIRST 1 ROWS ONLY")

    def test_json_table(self):
        self.validate_identity(
            "SELECT * FROM JSON_TABLE(foo FORMAT JSON, 'bla' ERROR ON ERROR NULL ON EMPTY COLUMNS(foo PATH 'bar'))"
        )
        self.validate_identity(
            "SELECT * FROM JSON_TABLE(foo FORMAT JSON, 'bla' ERROR ON ERROR NULL ON EMPTY COLUMNS foo PATH 'bar')",
            "SELECT * FROM JSON_TABLE(foo FORMAT JSON, 'bla' ERROR ON ERROR NULL ON EMPTY COLUMNS(foo PATH 'bar'))",
        )
        self.validate_identity(
            """SELECT
  CASE WHEN DBMS_LOB.GETLENGTH(info) < 32000 THEN DBMS_LOB.SUBSTR(info) END AS info_txt,
  info AS info_clob
FROM schemaname.tablename ar
INNER JOIN JSON_TABLE(:emps, '$[*]' COLUMNS(empno NUMBER PATH '$')) jt
  ON ar.empno = jt.empno""",
            pretty=True,
        )
        self.validate_identity(
            """SELECT
  *
FROM JSON_TABLE(res, '$.info[*]' COLUMNS(
  tempid NUMBER PATH '$.tempid',
  NESTED PATH '$.calid[*]' COLUMNS(last_dt PATH '$.last_dt ')
)) src""",
            pretty=True,
        )
        self.validate_identity(
            "SELECT * FROM JSON_TABLE(my_doc, '$.data[*]' COLUMNS(NAME VARCHAR2(200) PATH '$.name', DATA CLOB FORMAT JSON PATH '$.data')) j"
        )
        self.validate_identity("CONVERT('foo', 'dst')")
        self.validate_identity("CONVERT('foo', 'dst', 'src')")

    def test_connect_by(self):
        start = "START WITH last_name = 'King'"
        connect = "CONNECT BY PRIOR employee_id = manager_id AND LEVEL <= 4"
        body = """
            SELECT last_name "Employee",
            LEVEL, SYS_CONNECT_BY_PATH(last_name, '/') "Path"
            FROM employees
            WHERE level <= 3 AND department_id = 80
        """
        pretty = """SELECT
  last_name AS "Employee",
  LEVEL,
  SYS_CONNECT_BY_PATH(last_name, '/') AS "Path"
FROM employees
WHERE
  level <= 3 AND department_id = 80
START WITH last_name = 'King'
CONNECT BY PRIOR employee_id = manager_id AND LEVEL <= 4"""

        for query in (f"{body}{start}{connect}", f"{body}{connect}{start}"):
            self.validate_identity(query, pretty, pretty=True)

    def test_recursive_cte(self):
        cte = "WITH dup_hiredate(eid, emp_last, mgr_id, reportLevel, hire_date, job_id) AS (SELECT employee_id, last_name, manager_id, 0 AS reportLevel, hire_date, job_id FROM employees WHERE manager_id IS NULL UNION ALL SELECT e.employee_id, e.last_name, e.manager_id, r.reportLevel + 1 AS reportLevel, e.hire_date, e.job_id FROM dup_hiredate r, employees e WHERE r.eid = e.manager_id)"
        select = "SELECT LPAD(' ', 2 * reportLevel) || emp_last AS emp_name, eid, mgr_id, hire_date, job_id"
        search = "SEARCH DEPTH FIRST BY hire_date SET order1"
        cycle = "CYCLE hire_date SET is_cycle TO 'Y' DEFAULT 'N'"

        self.validate_identity(f"{cte} {search} {select} FROM dup_hiredate ORDER BY order1")
        self.validate_identity(f"{cte} {cycle} {select}, is_cycle FROM dup_hiredate")

        with_ = self.validate_identity(
            f"{cte} {search} {cycle} {select}, is_cycle FROM dup_hiredate ORDER BY order1"
        ).args["with_"]
        self.assertEqual(with_.args["search"].args["kind"], "DEPTH")
        self.assertEqual(with_.args["cycle"].args["kind"], "CYCLE")
        self.assertEqual(with_.args["cycle"].args["to"], exp.Literal.string("Y"))
        self.assertEqual(with_.args["cycle"].args["default"], exp.Literal.string("N"))

    def test_query_restrictions(self):
        for restriction in ("READ ONLY", "CHECK OPTION"):
            for constraint_name in (" CONSTRAINT name", ""):
                with self.subTest(f"Restriction: {restriction}"):
                    self.validate_identity(f"SELECT * FROM tbl WITH {restriction}{constraint_name}")
                    self.validate_identity(
                        f"CREATE VIEW view AS SELECT * FROM tbl WITH {restriction}{constraint_name}"
                    )

    def test_unrecognized_query_restriction(self):
        """An unrecognized WITH must error, not spin in _parse_query_modifiers.

        _parse_query_restrictions returns None when WITH isn't followed by a
        recognized restriction. Wrapping that in a list literal made it the
        truthy [None], which passed the modifier loop's `if expression:` guard
        without ever consuming the WITH token.
        """
        for sql in (
            "SELECT * FROM tbl WITH",
            "SELECT * FROM tbl WITH READ",
            "SELECT * FROM tbl WITH GRANT OPTION",
            "SELECT * FROM t WITH x AS (SELECT 1) SELECT * FROM x",
        ):
            with self.subTest(sql):
                with self.assertRaises(ParseError):
                    parse_one(sql, read="oracle", error_level=ErrorLevel.RAISE)

    def test_multitable_inserts(self):
        self.maxDiff = None
        self.validate_identity(
            "INSERT ALL "
            "INTO dest_tab1 (id, description) VALUES (id, description) "
            "INTO dest_tab2 (id, description) VALUES (id, description) "
            "INTO dest_tab3 (id, description) VALUES (id, description) "
            "SELECT id, description FROM source_tab"
        )

        self.validate_identity(
            "INSERT ALL "
            "INTO pivot_dest (id, day, val) VALUES (id, 'mon', mon_val) "
            "INTO pivot_dest (id, day, val) VALUES (id, 'tue', tue_val) "
            "INTO pivot_dest (id, day, val) VALUES (id, 'wed', wed_val) "
            "INTO pivot_dest (id, day, val) VALUES (id, 'thu', thu_val) "
            "INTO pivot_dest (id, day, val) VALUES (id, 'fri', fri_val) "
            "SELECT * "
            "FROM pivot_source"
        )

        self.validate_identity(
            "INSERT ALL "
            "WHEN id <= 3 THEN "
            "INTO dest_tab1 (id, description) VALUES (id, description) "
            "WHEN id BETWEEN 4 AND 7 THEN "
            "INTO dest_tab2 (id, description) VALUES (id, description) "
            "WHEN id >= 8 THEN "
            "INTO dest_tab3 (id, description) VALUES (id, description) "
            "SELECT id, description "
            "FROM source_tab"
        )

        self.validate_identity(
            "INSERT ALL "
            "WHEN id <= 3 THEN "
            "INTO dest_tab1 (id, description) VALUES (id, description) "
            "WHEN id BETWEEN 4 AND 7 THEN "
            "INTO dest_tab2 (id, description) VALUES (id, description) "
            "WHEN 1 = 1 THEN "
            "INTO dest_tab3 (id, description) VALUES (id, description) "
            "SELECT id, description "
            "FROM source_tab"
        )

        self.validate_identity(
            "INSERT FIRST "
            "WHEN id <= 3 THEN "
            "INTO dest_tab1 (id, description) VALUES (id, description) "
            "WHEN id <= 5 THEN "
            "INTO dest_tab2 (id, description) VALUES (id, description) "
            "ELSE "
            "INTO dest_tab3 (id, description) VALUES (id, description) "
            "SELECT id, description "
            "FROM source_tab"
        )

        self.validate_identity(
            "INSERT FIRST "
            "WHEN id <= 3 THEN "
            "INTO dest_tab1 (id, description) VALUES (id, description) "
            "ELSE "
            "INTO dest_tab2 (id, description) VALUES (id, description) "
            "INTO dest_tab3 (id, description) VALUES (id, description) "
            "SELECT id, description "
            "FROM source_tab"
        )

        self.validate_identity(
            "/* COMMENT */ INSERT FIRST "
            "WHEN salary > 4000 THEN INTO emp2 "
            "WHEN salary > 5000 THEN INTO emp3 "
            "WHEN salary > 6000 THEN INTO emp4 "
            "SELECT salary FROM employees"
        )

        self.validate_all(
            "INSERT WHEN k > 1 THEN INTO t VALUES (k) ELSE INTO u VALUES (k) SELECT k FROM x",
            write={
                "oracle": "INSERT ALL WHEN k > 1 THEN INTO t VALUES (k) ELSE INTO u VALUES (k) SELECT k FROM x",
                "snowflake": "INSERT ALL WHEN k > 1 THEN INTO t VALUES (k) ELSE INTO u VALUES (k) SELECT k FROM x",
            },
        )

    def test_json_functions(self):
        for format_json in ("", " FORMAT JSON"):
            for on_cond in (
                "",
                " TRUE ON ERROR",
                " NULL ON EMPTY",
                " DEFAULT 1 ON ERROR TRUE ON EMPTY",
            ):
                for passing in ("", " PASSING 'name1' AS \"var1\", 'name2' AS \"var2\""):
                    with self.subTest("Testing JSON_EXISTS()"):
                        self.validate_identity(
                            f"SELECT * FROM t WHERE JSON_EXISTS(name{format_json}, '$[1].middle'{passing}{on_cond})"
                        )

        self.validate_identity("SELECT JSON_VALUE(doc, '$.a') FROM t")
        self.validate_identity("SELECT JSON_VALUE(doc, '$.a' RETURNING NUMBER) FROM t")
        self.validate_identity("SELECT JSON_VALUE(doc, '$.a' RETURNING VARCHAR2(10)) FROM t")
        self.validate_identity(
            "SELECT JSON_VALUE(doc, '$.a' RETURNING NUMBER NULL ON ERROR) FROM t"
        )
        self.validate_identity(
            "SELECT JSON_VALUE(doc, '$.a' RETURNING NUMBER DEFAULT 0 ON ERROR NULL ON EMPTY) FROM t"
        )

    def test_grant(self):
        grant_cmds = [
            "GRANT purchases_reader_role TO george, maria",
            "GRANT USAGE ON TYPE price TO finance_role",
            "GRANT USAGE ON DERBY AGGREGATE types.maxPrice TO sales_role",
        ]

        for sql in grant_cmds:
            with self.subTest(f"Testing Oracles's GRANT command statement: {sql}"):
                self.validate_identity(sql, check_command_warning=True)

        self.validate_identity("GRANT SELECT ON TABLE t TO maria, harry")
        self.validate_identity("GRANT SELECT ON TABLE s.v TO PUBLIC")
        self.validate_identity("GRANT SELECT ON TABLE t TO purchases_reader_role")
        self.validate_identity("GRANT UPDATE, TRIGGER ON TABLE t TO anita, zhi")
        self.validate_identity("GRANT EXECUTE ON PROCEDURE p TO george")
        self.validate_identity("GRANT USAGE ON SEQUENCE order_id TO sales_role")

    def test_revoke(self):
        revoke_cmds = [
            "REVOKE purchases_reader_role FROM george, maria",
            "REVOKE USAGE ON TYPE price FROM finance_role",
            "REVOKE USAGE ON DERBY AGGREGATE types.maxPrice FROM sales_role",
        ]

        for sql in revoke_cmds:
            with self.subTest(f"Testing Oracle's REVOKE command statement: {sql}"):
                self.validate_identity(sql, check_command_warning=True)

        self.validate_identity("REVOKE SELECT ON TABLE t FROM maria, harry")
        self.validate_identity("REVOKE SELECT ON TABLE s.v FROM PUBLIC")
        self.validate_identity("REVOKE SELECT ON TABLE t FROM purchases_reader_role")
        self.validate_identity("REVOKE UPDATE, TRIGGER ON TABLE t FROM anita, zhi")
        self.validate_identity("REVOKE EXECUTE ON PROCEDURE p FROM george")
        self.validate_identity("REVOKE USAGE ON SEQUENCE order_id FROM sales_role")

    def test_add_months(self):
        self.validate_all(
            "SELECT ADD_MONTHS(DATE '2024-02-29', 1)",
            write={
                "duckdb": "SELECT CAST(CASE WHEN LAST_DAY(CAST('2024-02-29' AS DATE)) = CAST('2024-02-29' AS DATE) THEN LAST_DAY(CAST('2024-02-29' AS DATE) + INTERVAL 1 MONTH) ELSE CAST('2024-02-29' AS DATE) + INTERVAL 1 MONTH END AS DATE)",
                "oracle": "SELECT ADD_MONTHS(TO_DATE('2024-02-29', 'YYYY-MM-DD'), 1)",
                "snowflake": "SELECT ADD_MONTHS(CAST('2024-02-29' AS DATE), 1)",
            },
        )

    def test_datetrunc(self):
        self.validate_all(
            "TRUNC(SYSDATE, 'YEAR')",
            write={
                "clickhouse": "dateTrunc('YEAR', CURRENT_TIMESTAMP())",
                "oracle": "TRUNC(SYSDATE, 'YEAR')",
            },
        )

        # Preserve Oracle format models when generating normalized units.
        # https://docs.oracle.com/en/database/oracle/oracle-database/21/sqlrf/ROUND-and-TRUNC-Date-Functions.html
        for unit in (
            "'Q'",
            "'W'",
        ):
            self.validate_identity(f"TRUNC(x, {unit})")

    def test_trunc_century(self):
        for fmt in ("CC", "SCC"):
            self.validate_all(
                f"TRUNC(CAST('2024-05-15' AS DATE), '{fmt}')",
                write={
                    "oracle": "TRUNC(CAST('2024-05-15' AS DATE), 'CC')",
                    "teradata": "TRUNC(CAST('2024-05-15' AS DATE), 'CC')",
                    "exasol": "TRUNC(CAST('2024-05-15' AS DATE), 'CC')",
                    "postgres": "DATE_TRUNC('CENTURY', CAST('2024-05-15' AS DATE))",
                    "duckdb": UnsupportedError,
                },
            )

    def test_trunc_type_inference(self):
        # Tests for build_trunc discrimination logic (shared across Oracle, Exasol, Snowflake)
        # 5 cases: temporal+?, ?+string, numeric+?, ?+int, ?+?

        # temporal + string: first arg typed as temporal
        self.parse_one("TRUNC(CAST(x AS DATE), 'MONTH')").assert_is(exp.DateTrunc)
        self.parse_one("TRUNC(SYSDATE, 'MONTH')").assert_is(exp.DateTrunc)

        # ? + string: untyped first arg, string second arg infers DateTrunc
        self.parse_one("TRUNC(col, 'MONTH')").assert_is(exp.DateTrunc)

        # numeric + int: first arg typed as numeric (literal infers type)
        self.validate_identity("TRUNC(3.14159, 2)").assert_is(exp.Trunc)

        # ? + int: untyped first arg, int second arg infers Trunc
        self.validate_identity("TRUNC(price, 0)").assert_is(exp.Trunc)

        # ? + ?: neither arg typed, fallback to Anonymous
        self.validate_identity("TRUNC(foo, bar)").assert_is(exp.Anonymous)

    def test_trunc(self):
        # Numeric truncation identity and transpilation
        self.validate_identity("TRUNC(3.14159)").assert_is(exp.Trunc)
        self.validate_all(
            "TRUNC(3.14159)",
            write={
                "oracle": "TRUNC(3.14159)",
                "postgres": "TRUNC(3.14159)",
                "mysql": "TRUNCATE(3.14159, 0)",
                "tsql": "ROUND(3.14159, 0, 1)",
            },
        )

        # Cross-dialect numeric truncation transpilation
        self.validate_all(
            "TRUNC(3.14159, 2)",
            read={
                "mysql": "TRUNCATE(3.14159, 2)",
                "postgres": "TRUNC(3.14159, 2)",
                "snowflake": "TRUNC(3.14159, 2)",
            },
            write={
                "oracle": "TRUNC(3.14159, 2)",
                "postgres": "TRUNC(3.14159, 2)",
                "mysql": "TRUNCATE(3.14159, 2)",
                "tsql": "ROUND(3.14159, 2, 1)",
                "snowflake": "TRUNC(3.14159, 2)",
                "bigquery": "TRUNC(3.14159, 2)",
                "duckdb": "TRUNC(3.14159, 2)",
                "presto": "TRUNCATE(3.14159, 2)",
                "clickhouse": "trunc(3.14159, 2)",
                "spark": "CAST(3.14159 AS BIGINT)",
            },
        )

        for fmt, unit in (("DD", "DAY"), ("MONTH", "MONTH"), ("Q", "QUARTER"), ("YEAR", "YEAR")):
            with self.subTest(fmt=fmt):
                self.validate_all(
                    f"TRUNC(CAST(x AS DATE), '{fmt}')",
                    write={
                        "oracle": f"TRUNC(CAST(x AS DATE), '{fmt}')",
                        "teradata": f"TRUNC(CAST(x AS DATE), '{fmt}')",
                        "snowflake": f"DATE_TRUNC('{unit}', CAST(x AS DATE))",
                        "postgres": f"DATE_TRUNC('{unit}', CAST(x AS DATE))",
                        "bigquery": f"DATE_TRUNC(CAST(x AS DATE), {unit})",
                        "duckdb": f"DATE_TRUNC('{unit}', CAST(x AS DATE))",
                        "tsql": f"DATETRUNC({unit}, CAST(x AS DATE))",
                    },
                )

        for fmt, unit in (("HH", "HOUR"), ("MI", "MINUTE"), ("DD", "DAY")):
            with self.subTest(fmt=fmt):
                self.validate_all(
                    f"TRUNC(CAST(x AS TIMESTAMP), '{fmt}')",
                    write={
                        "oracle": f"TRUNC(CAST(x AS TIMESTAMP), '{fmt}')",
                        "duckdb": f"DATE_TRUNC('{unit}', CAST(x AS TIMESTAMP))",
                        "tsql": f"DATETRUNC({unit}, CAST(x AS DATETIME2))",
                    },
                )

        self.validate_all(
            "TRUNC(CAST('2024-05-15' AS DATE), 'IW')",
            write={
                "oracle": "TRUNC(CAST('2024-05-15' AS DATE), 'IW')",
                "teradata": "TRUNC(CAST('2024-05-15' AS DATE), 'IW')",
                "bigquery": "DATE_TRUNC(CAST('2024-05-15' AS DATE), WEEK(MONDAY))",
                "tsql": "DATETRUNC(ISO_WEEK, CAST('2024-05-15' AS DATE))",
            },
        )
        for fmt in ("W", "WW"):
            self.validate_all(
                f"TRUNC(CAST(x AS DATE), '{fmt}')",
                write={
                    "oracle": f"TRUNC(CAST(x AS DATE), '{fmt}')",
                    "teradata": f"TRUNC(CAST(x AS DATE), '{fmt}')",
                    "duckdb": UnsupportedError,
                    "spark": UnsupportedError,
                    "exasol": f"TRUNC(CAST(x AS DATE), '{fmt}')",
                },
            )

    def test_analyze(self):
        self.validate_identity("ANALYZE TABLE tbl")
        self.validate_identity("ANALYZE INDEX ndx")
        self.validate_identity("ANALYZE TABLE db.tbl PARTITION(foo = 'foo', bar = 'bar')")
        self.validate_identity("ANALYZE TABLE db.tbl SUBPARTITION(foo = 'foo', bar = 'bar')")
        self.validate_identity("ANALYZE INDEX db.ndx PARTITION(foo = 'foo', bar = 'bar')")
        self.validate_identity("ANALYZE INDEX db.ndx PARTITION(part1)")
        self.validate_identity("ANALYZE CLUSTER db.cluster")
        self.validate_identity("ANALYZE TABLE tbl VALIDATE REF UPDATE")
        self.validate_identity("ANALYZE LIST CHAINED ROWS")
        self.validate_identity("ANALYZE LIST CHAINED ROWS INTO tbl")
        self.validate_identity("ANALYZE DELETE STATISTICS")
        self.validate_identity("ANALYZE DELETE SYSTEM STATISTICS")
        self.validate_identity("ANALYZE VALIDATE REF UPDATE")
        self.validate_identity("ANALYZE VALIDATE REF UPDATE SET DANGLING TO NULL")
        self.validate_identity("ANALYZE VALIDATE STRUCTURE")
        self.validate_identity("ANALYZE VALIDATE STRUCTURE CASCADE FAST")
        self.validate_identity(
            "ANALYZE TABLE tbl VALIDATE STRUCTURE CASCADE COMPLETE ONLINE INTO db.tbl"
        )
        self.validate_identity(
            "ANALYZE TABLE tbl VALIDATE STRUCTURE CASCADE COMPLETE OFFLINE INTO db.tbl"
        )

    def test_prior(self):
        self.validate_identity(
            "SELECT id, PRIOR name AS parent_name, name FROM tree CONNECT BY NOCYCLE PRIOR id = parent_id"
        )

        with self.assertRaises(ParseError):
            parse_one("PRIOR as foo", read="oracle")

    def test_utc_time(self):
        self.validate_identity("UTC_TIME()").assert_is(exp.UtcTime)
        self.validate_identity("UTC_TIME(6)").assert_is(exp.UtcTime)
        self.validate_identity("UTC_TIMESTAMP()").assert_is(exp.UtcTimestamp)
        self.validate_identity("UTC_TIMESTAMP(6)").assert_is(exp.UtcTimestamp)

    def test_listagg(self):
        self.validate_identity(
            "SELECT LISTAGG(last_name, '; ' ON OVERFLOW TRUNCATE '...' WITH COUNT) "
            "WITHIN GROUP (ORDER BY hire_date) FROM employees"
        )
        self.validate_identity(
            "SELECT LISTAGG(last_name, '; ' ON OVERFLOW ERROR) "
            "WITHIN GROUP (ORDER BY hire_date) FROM employees"
        )

    def test_merge(self):
        self.validate_all(
            "MERGE INTO target tgt USING (SELECT id, col1 FROM source_tbl) src ON tgt.id = src.id "
            "WHEN MATCHED THEN UPDATE SET tgt.col1 = src.col1 WHERE tgt.some_column IS NULL "
            "WHEN NOT MATCHED THEN INSERT (id, col1) VALUES (src.id, src.col1) WHERE NOT src.col1 IS NULL",
            write={
                "oracle": "MERGE INTO target tgt USING (SELECT id, col1 FROM source_tbl) src ON tgt.id = src.id "
                "WHEN MATCHED THEN UPDATE SET tgt.col1 = src.col1 WHERE tgt.some_column IS NULL "
                "WHEN NOT MATCHED THEN INSERT (id, col1) VALUES (src.id, src.col1) WHERE NOT src.col1 IS NULL",
                "": "MERGE INTO target AS tgt USING (SELECT id, col1 FROM source_tbl) AS src ON tgt.id = src.id "
                "WHEN MATCHED THEN UPDATE SET tgt.col1 = src.col1 "
                "WHEN NOT MATCHED THEN INSERT (id, col1) VALUES (src.id, src.col1)",
            },
        )

    def test_merge_builder_alias(self):
        merge_stmt = exp.merge(
            "WHEN MATCHED THEN UPDATE SET my_table.col1 = source_table.col1",
            "WHEN NOT MATCHED THEN INSERT (my_table.id, my_table.col1) VALUES (source_table.id, source_table.col1)",
            into="my_table",
            using="(SELECT * FROM something) source_table",
            on="my_table.id = source_table.id",
            dialect="oracle",
        )
        self.assertEqual(
            merge_stmt.sql("oracle"),
            "MERGE INTO my_table USING (SELECT * FROM something) source_table ON my_table.id = source_table.id WHEN MATCHED THEN UPDATE SET my_table.col1 = source_table.col1 WHEN NOT MATCHED THEN INSERT (my_table.id, my_table.col1) VALUES (source_table.id, source_table.col1)",
        )

    def test_pseudocolumns(self):
        ast = self.validate_identity(
            "WITH t AS (SELECT 1 AS COL) SELECT col, ROWID FROM t WHERE ROWNUM = 1"
        )
        self.assertIsNone(ast.find(exp.Pseudocolumn))

        qualified = qualify(ast, dialect="oracle")
        self.assertIsNotNone(qualified.find(exp.Pseudocolumn))

        self.assertEqual(
            qualified.sql(dialect="oracle"),
            'WITH "T" AS (SELECT 1 AS "COL") SELECT "T"."COL" AS "COL", ROWID AS "ROWID" FROM "T" "T" WHERE ROWNUM = 1',
        )

        schema = {"dual": {"dummy": "VARCHAR"}}
        ast = self.validate_identity("SELECT dummy, ORA_ROWSCN FROM dual WHERE ORA_ROWSCN > 0")
        self.assertEqual(
            qualify(ast, schema=schema, dialect="oracle").sql("oracle"),
            'SELECT "DUAL"."DUMMY" AS "DUMMY", ORA_ROWSCN AS "ORA_ROWSCN" '
            'FROM "DUAL" "DUAL" WHERE ORA_ROWSCN > 0',
        )

        for connect in ("", " CONNECT BY LEVEL <= 1"):
            with self.subTest(connect=connect):
                ast = self.validate_identity(
                    'SELECT h.CONNECT_BY_ISLEAF, "CONNECT_BY_ISCYCLE" FROM ('
                    "SELECT CONNECT_BY_ISLEAF, CONNECT_BY_ISCYCLE FROM dual "
                    f"CONNECT BY NOCYCLE PRIOR dummy = dummy) h{connect}"
                )
                self.assertEqual(
                    qualify(ast, schema=schema, dialect="oracle").sql("oracle"),
                    'SELECT "H"."CONNECT_BY_ISLEAF" AS "CONNECT_BY_ISLEAF", '
                    '"H"."CONNECT_BY_ISCYCLE" AS "CONNECT_BY_ISCYCLE" FROM ('
                    'SELECT CONNECT_BY_ISLEAF AS "CONNECT_BY_ISLEAF", '
                    'CONNECT_BY_ISCYCLE AS "CONNECT_BY_ISCYCLE" FROM "DUAL" "DUAL" '
                    f'CONNECT BY NOCYCLE PRIOR "DUAL"."DUMMY" = "DUAL"."DUMMY") "H"{connect}',
                )

    def test_ora_rowscn_source(self):
        schema = {"dual": {"dummy": "VARCHAR"}}
        for sql in (
            'SELECT h."ORA_ROWSCN" FROM (SELECT 1 AS "ORA_ROWSCN" FROM dual) h',
            'WITH h("ORA_ROWSCN") AS (SELECT 1 FROM dual) SELECT "ORA_ROWSCN" FROM h',
        ):
            with self.subTest(sql=sql):
                self.assertEqual(
                    optimize(sql, schema=schema, dialect="oracle").sql("oracle"),
                    'SELECT 1 AS "ORA_ROWSCN" FROM "DUAL" "DUAL"',
                )

        ast = self.validate_identity(
            'SELECT d."ORA_ROWSCN", h."ORA_ROWSCN" FROM dual d '
            'CROSS JOIN (SELECT 1 AS "ORA_ROWSCN" FROM dual) h'
        )
        qualified = qualify(ast, schema=schema, dialect="oracle", isolate_tables=True)
        self.assertIsInstance(qualified.selects[0].this, exp.Pseudocolumn)
        self.assertIs(type(qualified.selects[1].this), exp.Column)

        ast = self.validate_identity(
            'SELECT (SELECT h."ORA_ROWSCN" FROM dual) AS scn '
            'FROM (SELECT 7 AS "ORA_ROWSCN" FROM dual) h'
        )
        self.assertEqual(
            optimize(ast, schema=schema, dialect="oracle").sql("oracle"),
            'SELECT (SELECT 7 AS "ORA_ROWSCN" FROM "DUAL" "DUAL") AS "SCN" FROM "DUAL" "DUAL_2"',
        )

        sql = "SELECT (SELECT ORA_ROWSCN FROM (SELECT dummy FROM dual) v) AS scn FROM dual h"
        optimized = optimize(sql, schema=schema, dialect="oracle")
        self.assertEqual(optimized.find(exp.Pseudocolumn).table, "H")

        for sql in (
            "SELECT h.ORA_ROWSCN FROM (SELECT dummy FROM dual) h",
            "SELECT ORA_ROWSCN FROM (SELECT 1 AS ORA_ROWSCN FROM dual) a "
            "CROSS JOIN (SELECT 2 AS ORA_ROWSCN FROM dual) b CROSS JOIN dual d",
        ):
            with self.subTest(sql=sql), self.assertRaises(OptimizeError):
                optimize(sql, schema=schema, dialect="oracle")

    def test_merge_ora_rowscn(self):
        schema = {"x": {"k": "INT"}, "y": {"k": "INT"}}
        for sql, expected in (
            (
                "SELECT h.scn FROM x d CROSS JOIN (SELECT d.ORA_ROWSCN AS scn FROM y d) h",
                'SELECT D_2.ORA_ROWSCN AS "SCN" FROM "X" "D" CROSS JOIN "Y" "D_2"',
            ),
            (
                "SELECT h.scn FROM x a CROSS JOIN (SELECT ORA_ROWSCN AS scn FROM y b) h",
                'SELECT B.ORA_ROWSCN AS "SCN" FROM "X" "A" CROSS JOIN "Y" "B"',
            ),
        ):
            with self.subTest(sql=sql):
                self.assertEqual(
                    optimize(sql, schema=schema, dialect="oracle").sql("oracle"), expected
                )

    def test_user_and_uid(self):
        self.validate_all(
            "SELECT USER, UID",
            read={"redshift": "SELECT CURRENT_USER, CURRENT_USER_ID"},
            write={"redshift": "SELECT CURRENT_USER, CURRENT_USER_ID"},
        )
        ast = self.validate_identity(
            'SELECT "USER", "UID", current_user FROM (SELECT USER, UID, 1 AS current_user FROM dual) t'
        )
        self.assertEqual(
            qualify(ast, dialect="oracle").sql("oracle"),
            'SELECT "T"."USER" AS "USER", "T"."UID" AS "UID", "T"."CURRENT_USER" AS "CURRENT_USER" '
            'FROM (SELECT USER AS "USER", UID AS "UID", 1 AS "CURRENT_USER" FROM "DUAL" "DUAL") "T"',
        )

    def test_chr(self):
        self.validate_identity("SELECT CHR(187 USING NCHAR_CS)")
        self.validate_identity("SELECT CHR(187)")

    def test_alternative_quoting(self):
        for sql in (
            "SELECT q'[it's]' FROM dual",
            "SELECT q'{it's}' FROM dual",
            "SELECT q'(it's)' FROM dual",
            "SELECT q'<it's>' FROM dual",
            "SELECT q'!it's!' FROM dual",
            "SELECT Q'#it's#' FROM dual",
            "SELECT q']it's]' FROM dual",
            "SELECT q'}it's}' FROM dual",
            "SELECT q')it's)' FROM dual",
            "SELECT q'>it's>' FROM dual",
            "SELECT q''it's'' FROM dual",
            "SELECT q'ait'sa' FROM dual",
            "SELECT Q'Ait'sA' FROM dual",
            "SELECT q'0it's0' FROM dual",
        ):
            with self.subTest(sql):
                self.validate_identity(sql, "SELECT 'it''s' FROM dual")

        self.validate_identity("SELECT q'[a''b]' FROM dual", "SELECT 'a''''b' FROM dual")
        self.validate_identity("SELECT q'[a]b]' FROM dual", "SELECT 'a]b' FROM dual")
        self.validate_identity("SELECT q'|\\n|' FROM dual", "SELECT '\\n' FROM dual")

        expressions = parse(
            "INSERT INTO t VALUES (q'[a;b]'); CREATE TABLE u (id NUMBER)", read="oracle"
        )
        self.assertEqual(
            [e.sql("oracle") for e in expressions],
            ["INSERT INTO t VALUES ('a;b')", "CREATE TABLE u (id NUMBER)"],
        )

    def test_national_alternative_quoting(self):
        for prefix in ("nq", "nQ", "Nq", "NQ"):
            for quoted, expected in (
                ("'[it's]'", "N'it''s'"),
                ("'{it's}'", "N'it''s'"),
                ("'(it's)'", "N'it''s'"),
                ("'<it's>'", "N'it''s'"),
                ("'!it's!'", "N'it''s'"),
                ("']it's]'", "N'it''s'"),
                ("''it's''", "N'it''s'"),
                ("'Ait'sA'", "N'it''s'"),
                ("'0it's0'", "N'it''s'"),
                ("'[a''b]'", "N'a''''b'"),
                ("'[a]b]'", "N'a]b'"),
                ("'|\\n|'", "N'\\n'"),
                ("'[a\nb]'", "N'a\nb'"),
                ("'[é漢]'", "N'é漢'"),
                ("'[]'", "N''"),
                ("'[a;b]'", "N'a;b'"),
            ):
                with self.subTest(prefix=prefix, quoted=quoted):
                    expression = self.validate_identity(
                        f"SELECT {prefix}{quoted} FROM dual", f"SELECT {expected} FROM dual"
                    )
                    self.assertIsInstance(expression.expressions[0], exp.National)

    def test_full_procedure(self):
        sql = """
        CREATE OR REPLACE PROCEDURE query_emp(
            p_id     IN  VARCHAR2,
            p_name   OUT VARCHAR2,
            p_salary OUT NUMBER
        ) AS
        BEGIN
            SELECT last_name, salary 
            INTO p_name, p_salary
            FROM employees
            WHERE employee_id = p_id;
        END;
        """

        expected_sqls = [
            "CREATE OR REPLACE PROCEDURE query_emp(p_id IN VARCHAR2, p_name OUT VARCHAR2, p_salary OUT NUMBER) AS BEGIN SELECT last_name, salary INTO p_name, p_salary FROM employees WHERE employee_id = p_id; END",
        ]

        for expr, expected_sql in zip(parse(sql, read="oracle"), expected_sqls):
            self.assertEqual(expr.sql(dialect="oracle"), expected_sql)

        sql = """
        CREATE OR REPLACE PROCEDURE test_proc (
            a NUMBER,
            b IN NUMBER,
            c IN OUT NUMBER,
            d OUT NUMBER
        ) AS
        BEGIN
            c := c + a + b;
            d := 42 + c;
        END;
        """

        expected_sqls = [
            "CREATE OR REPLACE PROCEDURE test_proc(a NUMBER, b IN NUMBER, c IN OUT NUMBER, d OUT NUMBER) AS BEGIN c := c + a + b; d := 42 + c; END",
        ]

        for expr, expected_sql in zip(parse(sql, read="oracle"), expected_sqls):
            self.assertEqual(expr.sql(dialect="oracle"), expected_sql)

    def test_create_trigger(self):
        """Test that Oracle CREATE TRIGGER statements fall back to Command parsing."""
        self.validate_identity(
            "CREATE TRIGGER check_salary BEFORE INSERT ON employees FOR EACH ROW BEGIN :NEW.status := 'PENDING' END",
            check_command_warning=True,
        )

        self.validate_identity(
            "CREATE TRIGGER audit_trigger AFTER UPDATE ON accounts FOR EACH ROW BEGIN INSERT INTO audit_log (user_id, old_balance, new_balance, changed_at) VALUES (:OLD.id, :OLD.balance, :NEW.balance, SYSDATE) END",
            check_command_warning=True,
        )

        self.validate_identity(
            "CREATE TRIGGER view_insert INSTEAD OF INSERT ON employee_view FOR EACH ROW BEGIN INSERT INTO employees (id, name, dept_id) VALUES (:NEW.id, :NEW.name, :NEW.dept_id) END",
            check_command_warning=True,
        )

    def test_variance(self):
        self.validate_identity("SELECT VARIANCE(x) OVER (PARTITION BY y) FROM t")
        self.validate_all(
            "SELECT VARIANCE(x) FROM t",
            write={
                "duckdb": "SELECT CASE COUNT(x) WHEN 0 THEN NULL WHEN 1 THEN 0 ELSE VARIANCE(x) END FROM t",
                "oracle": "SELECT VARIANCE(x) FROM t",
                "postgres": "SELECT CASE COUNT(x) WHEN 0 THEN NULL WHEN 1 THEN 0 ELSE VAR_SAMP(x) END FROM t",
            },
        )
        self.validate_all(
            "SELECT VARIANCE(DISTINCT x) FROM t",
            write={
                "oracle": "SELECT VARIANCE(DISTINCT x) FROM t",
                "postgres": "SELECT CASE COUNT(DISTINCT x) WHEN 0 THEN NULL WHEN 1 THEN 0 ELSE VAR_SAMP(DISTINCT x) END FROM t",
            },
        )
        self.validate_all(
            "SELECT VAR_SAMP(x) FROM t",
            read={
                "duckdb": "SELECT VARIANCE(x) FROM t",
                "postgres": "SELECT VARIANCE(x) FROM t",
            },
            write={
                "duckdb": "SELECT VARIANCE(x) FROM t",
                "oracle": "SELECT VAR_SAMP(x) FROM t",
                "postgres": "SELECT VAR_SAMP(x) FROM t",
            },
        )

        for over in (
            "OVER ()",
            "OVER (PARTITION BY y)",
            "OVER (PARTITION BY y ORDER BY x ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
            "OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING)",
        ):
            with self.subTest(over=over):
                self.validate_all(
                    f"SELECT VARIANCE(x) {over} FROM t",
                    write={
                        "oracle": f"SELECT VARIANCE(x) {over} FROM t",
                        "postgres": f"SELECT CASE COUNT(x) {over} WHEN 0 THEN NULL WHEN 1 THEN 0 ELSE VAR_SAMP(x) {over} END FROM t",
                        "duckdb": f"SELECT CASE COUNT(x) {over} WHEN 0 THEN NULL WHEN 1 THEN 0 ELSE VARIANCE(x) {over} END FROM t",
                    },
                )
        self.validate_all(
            "SELECT VARIANCE(DISTINCT x) OVER (PARTITION BY y) FROM t",
            write={
                "duckdb": "SELECT CASE COUNT(DISTINCT x) OVER (PARTITION BY y) WHEN 0 THEN NULL WHEN 1 THEN 0 ELSE VARIANCE(DISTINCT x) OVER (PARTITION BY y) END FROM t",
            },
        )
        self.validate_all(
            "SELECT SUM(VARIANCE(x)) OVER () FROM t GROUP BY y",
            write={
                "postgres": "SELECT SUM(CASE COUNT(x) WHEN 0 THEN NULL WHEN 1 THEN 0 ELSE VAR_SAMP(x) END) OVER () FROM t GROUP BY y",
            },
        )
        self.validate_all(
            "SELECT VARIANCE(x) FROM (SELECT 1 AS x) t WHERE 1 = 0",
            write={
                "clickhouse": "SELECT CASE COUNT(x) WHEN 0 THEN NULL WHEN 1 THEN 0 ELSE varSamp(x) END FROM (SELECT 1 AS x) AS t WHERE 1 = 0",
            },
        )
        with self.assertRaises(UnsupportedError):
            parse_one("SELECT VAR_SAMP(DISTINCT x) FROM t", read="postgres").sql(
                "oracle", unsupported_level=ErrorLevel.RAISE
            )

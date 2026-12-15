5;
INT;

-5;
INT;

~5;
INT;

(5);
INT;

5.3;
DOUBLE;

'bla';
VARCHAR;

true;
bool;

not true;
bool;

false;
bool;

x is null;
bool;

x is not null;
bool;

EXISTS(SELECT 1);
bool;

ALL(SELECT 1);
bool;

ANY(SELECT 1);
bool;

null;
UNKNOWN;

# dialect: spark
DATE '2024-01-31' + INTERVAL '1 01' DAY TO HOUR;
TIMESTAMP;

# dialect: spark
DATE '2024-01-31' + INTERVAL '1-1' YEAR TO MONTH;
DATE;

# dialect: spark
null;
NULL;

# dialect: databricks
null;
NULL;

null and false;
bool;

null + 1;
int;

CASE WHEN x THEN NULL ELSE 1 END;
INT;

CASE WHEN x THEN 1 ELSE NULL END;
INT;

IF(true, 1, null);
INT;

IF(true, null, 1);
INT;

ARRAY();
ARRAY<NULL>;

ARRAY(ARRAY());
ARRAY<ARRAY<NULL>>;

STRUCT(ARRAY() AS a);
STRUCT<a ARRAY<NULL>>;

ARRAY(STRUCT(ARRAY() AS a));
ARRAY<STRUCT<a ARRAY<NULL>>>;

MAP(ARRAY(), ARRAY());
MAP<NULL, NULL>;

ARRAY_AGG(ARRAY());
ARRAY<ARRAY<NULL>>;

ARRAY(x);
UNKNOWN;

ARRAY(ARRAY(x));
UNKNOWN;

STRUCT(ARRAY(x) AS a);
UNKNOWN;

ARRAY(STRUCT(ARRAY(x) AS a));
UNKNOWN;

MAP(ARRAY(1), ARRAY(x));
UNKNOWN;

MAP(ARRAY(x), ARRAY(1));
UNKNOWN;

STRUCT(MAP(ARRAY(1), ARRAY(x)) AS a);
UNKNOWN;

ARRAY_AGG(ARRAY(x));
UNKNOWN;

COALESCE(ARRAY(), ARRAY());
ARRAY<NULL>;

COALESCE(ARRAY(), NULL);
ARRAY<NULL>;

COALESCE(ARRAY(1), ARRAY(x));
UNKNOWN;

COALESCE(ARRAY(x), ARRAY(1));
UNKNOWN;

COALESCE(ARRAY(1), ARRAY());
ARRAY<INT>;

COALESCE(ARRAY(), ARRAY(1));
ARRAY<INT>;

COALESCE(ARRAY(), ARRAY(), ARRAY(1));
ARRAY<INT>;

COALESCE(ARRAY(1), (ARRAY()));
ARRAY<INT>;

COALESCE(((ARRAY())), ARRAY(1));
ARRAY<INT>;

# dialect: spark
COALESCE(ARRAY(1), REVERSE(ARRAY()));
ARRAY<INT>;

# dialect: spark
COALESCE(REVERSE(ARRAY()), ARRAY(1));
ARRAY<INT>;

# dialect: spark
COALESCE(ARRAY_SORT(ARRAY()), ARRAY(1));
ARRAY<INT>;

COALESCE(IF(TRUE, ARRAY(), ARRAY()), ARRAY(1));
ARRAY<INT>;

COALESCE(COALESCE(ARRAY(), ARRAY()), ARRAY(1));
ARRAY<INT>;

IF(TRUE, ARRAY(), ARRAY(1));
ARRAY<INT>;

IF(TRUE, ARRAY(1), ARRAY());
ARRAY<INT>;

COALESCE(ARRAY(), ARRAY(STRUCT(1 AS a)));
ARRAY<STRUCT<a INT>>;

COALESCE(ARRAY(STRUCT(1 AS a)), ARRAY());
ARRAY<STRUCT<a INT>>;

# dialect: bigquery
APPROX_TOP_COUNT(x, 2);
UNKNOWN;

# dialect: bigquery
APPROX_TOP_SUM(x, 1, 2);
UNKNOWN;

# dialect: bigquery
ARRAY(SELECT AS STRUCT x AS a);
UNKNOWN;

STRUCT(1 AS col);
STRUCT<col INT>;

# Note: ensure the struct is annotated as UNKNOWN when any of its arguments are UNKNOWN
STRUCT(1, f2);
UNKNOWN;

STRUCT(1 AS col, 2.5 AS row);
STRUCT<col INT, row DOUBLE>;

STRUCT(1);
STRUCT<INT>;

STRUCT(1 AS col, 2.5 AS row, struct(3.5 AS inner_col, 4 AS inner_row) AS nested_struct);
STRUCT<col INT, row DOUBLE, nested_struct STRUCT<inner_col DOUBLE, inner_row INT>>;

STRUCT(1 AS col, 2.5, ARRAY[1, 2, 3] AS nested_array, 'foo');
STRUCT<col INT, DOUBLE, nested_array ARRAY<INT>, VARCHAR>;

STRUCT(1, 2.5, 'bar');
STRUCT<INT, DOUBLE, VARCHAR>;

STRUCT(1 AS "CaseSensitive");
STRUCT<"CaseSensitive" INT>;

# dialect: spark
NAMED_STRUCT('col', 1);
STRUCT<col INT>;

# dialect: spark
NAMED_STRUCT('col', 1, 'row', 2.5);
STRUCT<col INT, row DOUBLE>;

# dialect: databricks
NAMED_STRUCT('col', 1, 'nested', NAMED_STRUCT('inner', 'x'));
STRUCT<col INT, nested STRUCT<inner VARCHAR>>;

# dialect: duckdb
STRUCT_PACK(a := 1, b := 2.5);
STRUCT<a INT, b DOUBLE>;

# dialect: presto
ROW(1, 2.5, 'foo');
STRUCT<INT, DOUBLE, VARCHAR>;

# dialect: bigquery
EXTRACT(date from x);
DATE;

# dialect: bigquery
EXTRACT(time from x);
TIME;

# dialect: bigquery
EXTRACT(`date` FROM x);
DATE;

# dialect: bigquery
EXTRACT(`time` FROM x);
TIME;

# dialect: bigquery
EXTRACT(`DateTime` FROM x);
DATETIME;

# dialect: bigquery
EXTRACT(day from x);
INT;

# dialect: postgres
EXTRACT(SECOND FROM TIMESTAMP '2020-06-01 12:34:56.5');
DECIMAL;

# dialect: postgres, version=13
EXTRACT(SECOND FROM TIMESTAMP '2020-06-01 12:34:56.5');
DOUBLE;

# dialect: postgres, version=14
EXTRACT(SECOND FROM TIMESTAMP '2020-06-01 12:34:56.5');
DECIMAL;

# dialect: postgres
DATE_PART('year', x);
DOUBLE;

# dialect: postgres, version=14
DATE_PART('second', TIMESTAMP '2020-06-01 12:34:56.5');
DOUBLE;

# dialect: materialize, version=0.100
EXTRACT(SECOND FROM TIMESTAMP '2020-06-01 12:34:56.5');
DECIMAL;

# dialect: risingwave, version=2
EXTRACT(SECOND FROM TIMESTAMP '2020-06-01 12:34:56.5');
DECIMAL;

# dialect: redshift
DATE_PART(second, TIMESTAMP '2020-06-01 12:34:56.5');
DOUBLE;

# dialect: redshift
EXTRACT(SECOND FROM TIMESTAMP '2020-06-01 12:34:56.5');
INT;

# dialect: redshift
EXTRACT(SECOND FROM TIMESTAMPTZ '2020-06-01 12:34:56.5+00');
DOUBLE;

# dialect: redshift
EXTRACT(SECOND FROM x);
UNKNOWN;

CASE WHEN x THEN CAST(y AS DECIMAL(18, 2)) ELSE NULL END;
DECIMAL(18,2);

CASE WHEN x THEN NULL ELSE CAST(y AS DECIMAL(18, 2)) END;
DECIMAL(18,2);

# dialect: bigquery
CASE WHEN TRUE THEN '2010-01-01' ELSE DATE '2020-02-02' END;
DATE;

# dialect: bigquery
CASE WHEN TRUE THEN '2010-01-01' WHEN FALSE THEN DATE '2020-02-02' ELSE '1990-01-01' END;
DATE;

# dialect: bigquery
CASE WHEN TRUE THEN DATETIME '2020-02-02 00:00:00' ELSE '2010-01-01' END;
DATETIME;

# dialect: bigquery
CASE WHEN TRUE THEN TIMESTAMP '2020-02-02 00:00:00' ELSE '2010-01-01' END;
TIMESTAMP;

# dialect: bigquery
NULL;
INT64;

# dialect: bigquery
ARRAY(SELECT 'foo' UNION ALL SELECT 'bar');
ARRAY<STRING>;

# dialect: bigquery
ARRAY(SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3);
ARRAY<INT64>;

# dialect: bigquery
ARRAY(SELECT 1 UNION ALL SELECT 2.5);
ARRAY<FLOAT64>;

1 + (SELECT 2.5 AS c);
DOUBLE;

# dialect: bigquery
CASE WHEN TRUE THEN 2.5 ELSE CAST(3.5 AS BIGNUMERIC) END;
BIGNUMERIC;

# dialect: bigquery
CASE WHEN TRUE THEN CAST(3.5 AS BIGNUMERIC) ELSE 2.5 END;
BIGNUMERIC;

# dialect: bigquery
CASE WHEN TRUE THEN 3/10 ELSE CAST(3.5 AS BIGNUMERIC) END;
FLOAT64;

# dialect: bigquery
CASE WHEN TRUE THEN CAST(3.5 AS BIGNUMERIC) ELSE 3/10 END;
FLOAT64;

# dialect: bigquery
CASE WHEN TRUE THEN 2.4 ELSE 2.5 END;
FLOAT64;

# dialect: bigquery
CASE WHEN x < y THEN 3/10 WHEN x > y THEN 2 ELSE CAST(3.5 AS BIGNUMERIC) END;
FLOAT64;

# dialect: bigquery
CASE WHEN x < y THEN 2 WHEN x > y THEN 3/10 ELSE CAST(3.5 AS BIGNUMERIC) END;
FLOAT64;

# dialect: bigquery
CASE WHEN x < y THEN CAST(3.5 AS BIGNUMERIC) WHEN x > y THEN 3/10 ELSE 2 END;
FLOAT64;

# dialect: snowflake
BITSHIFTLEFT(255, 4);
INT;

# dialect: snowflake
BITSHIFTRIGHT(1024, 2);
INT;

# dialect: snowflake
BITSHIFTLEFT(X'FF', 4);
BINARY;

# dialect: snowflake
BITSHIFTRIGHT(X'FF', 4);
BINARY;

# dialect: snowflake
BITOR(BITSHIFTLEFT(5, 16), BITSHIFTLEFT(3, 8));
INT;

# dialect: snowflake
BITAND(BITSHIFTLEFT(255, 4), BITSHIFTLEFT(15, 2));
INT;

# dialect: bigquery
CAST(1 AS BIGNUMERIC) + 1.5;
BIGNUMERIC;

# dialect: bigquery
1.5 + CAST(1 AS BIGNUMERIC);
BIGNUMERIC;

# dialect: bigquery
1.5 + CAST(1 AS FLOAT64);
FLOAT64;

# dialect: bigquery
CAST(1 AS FLOAT64) + 1.5;
FLOAT64;

# dialect: bigquery
CAST(1 AS INT) + 1.5;
FLOAT64;

# dialect: bigquery
1.5 + CAST(1 AS INT);
FLOAT64;

# dialect: bigquery
IF(1 = 1, CAST(1 AS BIGNUMERIC) * 1.5, CAST(2 AS BIGNUMERIC));
BIGNUMERIC;

# dialect: duckdb, version=2.0.0
APPROX_QUANTILE(CAST('2019-01-10 02:03:04' AS TIMESTAMP_S), 0.5);
TIMESTAMP;

# dialect: duckdb
CAST('2019-01-10' AS DATE) AT TIME ZONE 'UTC';
TIMESTAMPTZ;

# dialect: duckdb
CAST('2019-01-10 02:03:04' AS TIMESTAMP) AT TIME ZONE 'UTC';
TIMESTAMPTZ;

# dialect: duckdb
CAST('2019-01-10 02:03:04' AS TIMESTAMP_S) AT TIME ZONE 'UTC';
TIMESTAMPTZ;

# dialect: duckdb
CAST('2019-01-10 02:03:04' AS TIMESTAMP_MS) AT TIME ZONE 'UTC';
TIMESTAMPTZ;

# dialect: duckdb
CAST('2019-01-10 02:03:04' AS TIMESTAMP_NS) AT TIME ZONE 'UTC';
TIMESTAMPTZ;

# dialect: duckdb
CAST('2019-01-10 02:03:04+00' AS TIMESTAMPTZ) AT TIME ZONE 'UTC';
TIMESTAMP;

# dialect: duckdb
CAST('02:03:04+00' AS TIMETZ) AT TIME ZONE 'UTC';
TIMETZ;

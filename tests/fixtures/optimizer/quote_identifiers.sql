SELECT a FROM x;
SELECT "a" FROM "x";

SELECT "a" FROM "x";
SELECT "a" FROM "x";

SELECT x.a AS a FROM db.x;
SELECT "x"."a" AS "a" FROM "db"."x";

SELECT @x;
SELECT @x;

# dialect: snowflake
SELECT * FROM DUAL;
SELECT * FROM DUAL;

# dialect: snowflake
SELECT * FROM "DUAL";
SELECT * FROM "DUAL";

# dialect: snowflake
SELECT * FROM "dual";
SELECT * FROM "dual";

# dialect: snowflake
SELECT dual FROM t;
SELECT "dual" FROM "t";

# dialect: snowflake
SELECT * FROM t AS dual;
SELECT * FROM "t" AS "dual";

# dialect: bigquery
SELECT `p.d.udf`(data).* FROM `p.d.t`;
SELECT `p.d.udf`(`data`).* FROM `p.d.t`;

# title: MATCH_RECOGNIZE body is not quoted
# dialect: trino
SELECT m.total FROM t MATCH_RECOGNIZE (PARTITION BY k ORDER BY ts MEASURES SUM(v) AS total PATTERN (up+) DEFINE up AS v > (SELECT MAX(v) FROM u)) AS m;
SELECT "m"."total" FROM "t" MATCH_RECOGNIZE (PARTITION BY k ORDER BY ts MEASURES SUM(v) AS total PATTERN (up+) DEFINE up AS v > (SELECT MAX("v") FROM "u")) "m";

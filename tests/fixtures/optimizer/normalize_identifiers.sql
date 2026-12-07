foo;
foo;

# dialect: snowflake
foo + "bar".baz;
FOO + "bar".BAZ;

SELECT a FROM x;
SELECT a FROM x;

# dialect: snowflake
SELECT A FROM X;
SELECT A FROM X;

SELECT "A" FROM "X";
SELECT "A" FROM "X";

SELECT a AS A FROM x;
SELECT a AS a FROM x;

# dialect: snowflake
SELECT A AS a FROM X;
SELECT A AS A FROM X;

SELECT * FROM x;
SELECT * FROM x;

SELECT A FROM x;
SELECT a FROM x;

# dialect: snowflake
SELECT a FROM X;
SELECT A FROM X;

SELECT a FROM X;
SELECT a FROM x;

# dialect: snowflake
SELECT A FROM x;
SELECT A FROM X;

SELECT A AS A FROM (SELECT a AS A FROM x);
SELECT a AS a FROM (SELECT a AS a FROM x);

SELECT a AS B FROM x ORDER BY B;
SELECT a AS b FROM x ORDER BY b;

SELECT A FROM x ORDER BY A;
SELECT a FROM x ORDER BY a;

SELECT A AS B FROM X GROUP BY A HAVING SUM(B) > 0;
SELECT a AS b FROM x GROUP BY a HAVING SUM(b) > 0;

SELECT A AS B, SUM(B) AS C FROM X GROUP BY A HAVING C > 0;
SELECT a AS b, SUM(b) AS c FROM x GROUP BY a HAVING c > 0;

SELECT A FROM X UNION SELECT A FROM X;
SELECT a FROM x UNION SELECT a FROM x;

SELECT A AS A FROM X UNION SELECT A AS A FROM X;
SELECT a AS a FROM x UNION SELECT a AS a FROM x;

(SELECT A AS A FROM X);
(SELECT a AS a FROM x);

# dialect: snowflake
SELECT a /* sqlglot.meta case_sensitive */, b FROM table /* sqlglot.meta case_sensitive */;
SELECT a /* sqlglot.meta case_sensitive */, B FROM table /* sqlglot.meta case_sensitive */;

# dialect: redshift
SELECT COALESCE(json_val.a /* sqlglot.meta case_sensitive */, json_val.A /* sqlglot.meta case_sensitive */) FROM tbl;
SELECT COALESCE(json_val.a /* sqlglot.meta case_sensitive */, json_val.A /* sqlglot.meta case_sensitive */) FROM tbl;

SELECT @X;
SELECT @X;

# dialect: bigquery,normalization_strategy=case_insensitive_uppercase
SELECT `foo`, `BaR` FROM baz CROSS JOIN `bla` CROSS JOIN bloo;
SELECT `FOO`, `BAR` FROM BAZ CROSS JOIN `BLA` CROSS JOIN BLOO;

# title: case_insensitive_except_tables keeps qualified table names' case in any dialect
# dialect: trino,normalization_strategy=case_insensitive_except_tables
WITH Cte AS (SELECT 1) SELECT o.Amount, "Foo" FROM "my-proj".Sales.Orders AS O CROSS JOIN Cte;
WITH cte AS (SELECT 1) SELECT o.amount, "foo" FROM "my-proj".Sales.Orders AS o CROSS JOIN cte;

# title: duckdb only normalizes ascii characters
# dialect: duckdb
SELECT "FoÄ" FROM "BaÜ";
SELECT "foÄ" FROM "baÜ";

# title: postgres only normalizes ascii characters
# dialect: postgres
SELECT FoÄ FROM BaÜ;
SELECT foÄ FROM baÜ;

# title: bigquery only normalizes ascii characters
# dialect: bigquery
SELECT `FoÄ` FROM `BaÜ`;
SELECT `foÄ` FROM `baÜ`;

# title: redshift only normalizes ascii characters
# dialect: redshift
SELECT "FoÄ" FROM "BaÜ";
SELECT "foÄ" FROM "baÜ";

# title: spark normalizes unicode characters
# dialect: spark
SELECT `FoÄ` FROM `BaÜ`;
SELECT `foä` FROM `baü`;

# title: sqlite only normalizes ascii characters
# dialect: sqlite
SELECT "FoÄ" FROM "BaÜ";
SELECT "foÄ" FROM "baÜ";

# dialect: teradata
SELECT "FOO" FROM BAR;
SELECT "foo" FROM bar;

# title: A BigQuery measure resolves a quoted pattern name to its DEFINE declaration
# dialect: bigquery
SELECT * FROM t MATCH_RECOGNIZE (ORDER BY Seq MEASURES SUM(`LOW`.`AMOUNT`) AS total PATTERN (`lOw`+) DEFINE `LoW` AS Amount > 1);
SELECT * FROM t MATCH_RECOGNIZE (ORDER BY seq MEASURES SUM(`LoW`.`amount`) AS total PATTERN (`lOw`+) DEFINE `LoW` AS amount > 1);

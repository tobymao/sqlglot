from __future__ import annotations

from sqlglot import exp
from sqlglot.dialects.dialect import AliasPrecedence
from sqlglot.dialects.hive import Hive
from sqlglot.generators.spark2 import Spark2Generator
from sqlglot.parsers.spark2 import Spark2Parser
from sqlglot.tokens import TokenType
from sqlglot.typing.spark2 import EXPRESSION_METADATA


class Spark2(Hive):
    DATE_INTERVAL_TYPE = exp.DType.DATE
    NATIVE_EXTRACT_UNITS = {
        "YEAR",
        "QUARTER",
        "MONTH",
        "WEEK",
        "DAY",
        "DAYOFWEEK",
        "HOUR",
        "MINUTE",
        "SECOND",
    }
    LAMBDA_INDEX_TYPE = exp.DType.INT
    # Spark includes a direct minus in the literal and rejects precision above 38.
    INT_LITERAL_TYPES = (
        (-(2**63) - 1, exp.DType.INT),
        (-(2**31) - 1, exp.DType.BIGINT),
        (2**31 - 1, exp.DType.INT),
        (2**63 - 1, exp.DType.BIGINT),
        (None, exp.DType.INT),
    )
    ALTER_TABLE_SUPPORTS_CASCADE = False
    GROUP_BY_POSITIONS = True
    COLUMN_ALIAS_PRECEDENCE = {
        **Hive.COLUMN_ALIAS_PRECEDENCE,
        exp.Having: AliasPrecedence.ALIAS,
        exp.Qualify: AliasPrecedence.ALIAS,
    }
    INTERSECT_BINDS_TIGHTER_THAN_UNION_AND_EXCEPT = True

    EXPRESSION_METADATA = EXPRESSION_METADATA.copy()

    # Spark 2.x parses MM/dd/HH/hh/mm/ss leniently (SimpleDateFormat), unlike strict Hive/Spark 3+
    TIME_MAPPING = {
        **Hive.TIME_MAPPING,
        "MM": "%m",
        "dd": "%d",
        "HH": "%H",
        "hh": "%I",
        "mm": "%M",
        "ss": "%S",
    }

    # https://spark.apache.org/docs/latest/api/sql/index.html#initcap
    # https://docs.databricks.com/aws/en/sql/language-manual/functions/initcap
    # https://github.com/apache/spark/blob/master/common/unsafe/src/main/java/org/apache/spark/unsafe/types/UTF8String.java#L859-L905
    INITCAP_DEFAULT_DELIMITER_CHARS = " "

    class Tokenizer(Hive.Tokenizer):
        HEX_STRINGS = [("X'", "'"), ("x'", "'")]

        KEYWORDS = {
            **Hive.Tokenizer.KEYWORDS,
            "TIMESTAMP": TokenType.TIMESTAMPTZ,
        }

    Parser = Spark2Parser

    Generator = Spark2Generator

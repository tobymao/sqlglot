from __future__ import annotations

import typing as t

from sqlglot import exp
from sqlglot.dialects.dialect import AliasPrecedence
from sqlglot.dialects.spark2 import Spark2
from sqlglot.helper import DATE_UNITS
from sqlglot.generators.spark import SparkGenerator
from sqlglot.parsers.spark import SparkParser
from sqlglot.tokens import TokenType
from sqlglot.typing.spark import EXPRESSION_METADATA


class Spark(Spark2):
    DATE_INTERVAL_DATE_UNITS = DATE_UNITS
    DATE_INTERVAL_TYPE = exp.DType.TIMESTAMPTZ
    COLUMN_ALIAS_PRECEDENCE = {
        **Spark2.COLUMN_ALIAS_PRECEDENCE,
        exp.Having: AliasPrecedence.GROUPED_SOURCE,
        exp.Qualify: AliasPrecedence.SOURCE,
    }
    SUPPORTS_ORDER_BY_ALL = True
    SUPPORTS_LIMIT_ALL = True
    SUPPORTS_NULL_TYPE = True
    ARRAY_FUNCS_PROPAGATES_NULLS = True
    EXPRESSION_METADATA = EXPRESSION_METADATA.copy()
    EXTRACT_DATE_PART_MAPPING = {"ISODOW": "DOW_ISO", "ISOWEEK": "WEEK", "ISOYEAR": "YEAROFWEEK"}
    NATIVE_EXTRACT_UNITS = {
        *Spark2.NATIVE_EXTRACT_UNITS,
        "Y",
        "YEARS",
        "YR",
        "YRS",
        "YEAROFWEEK",
        "QTR",
        "MON",
        "MONS",
        "MONTHS",
        "W",
        "WEEKS",
        "D",
        "DAYS",
        "DOW",
        "DAYOFWEEK_ISO",
        "DOW_ISO",
        "DOY",
        "H",
        "HOURS",
        "HR",
        "HRS",
        "M",
        "MIN",
        "MINS",
        "MINUTES",
        "S",
        "SEC",
        "SECONDS",
        "SECS",
    }

    # Spark 3+ parses MM/dd/HH/hh/mm/ss strictly, unlike Spark 2 (SimpleDateFormat)
    TIME_MAPPING = {
        **Spark2.TIME_MAPPING,
        "MM": "%mstrict",
        "dd": "%dstrict",
        "HH": "%Hstrict",
        "hh": "%Istrict",
        "mm": "%Mstrict",
        "ss": "%Sstrict",
    }

    class Tokenizer(Spark2.Tokenizer):
        NUMERIC_ESCAPES = {"u": (16, 4, 4, 0xFFFF), "U": (16, 8, 8, 0x10FFFF), "0": (8, 3, 3, 0x7F)}
        STRING_ESCAPES_ALLOWED_IN_RAW_STRINGS = False

        RAW_STRINGS = [
            (prefix + q, q)
            for q in t.cast(list[str], Spark2.Tokenizer.QUOTES)
            for prefix in ("r", "R")
        ]

        KEYWORDS = {
            **Spark2.Tokenizer.KEYWORDS,
            "DECLARE": TokenType.DECLARE,
        }

    Parser = SparkParser

    Generator = SparkGenerator

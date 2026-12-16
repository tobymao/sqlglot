from __future__ import annotations

from sqlglot import exp, tokens
from sqlglot.dialects.dialect import Dialect
from sqlglot.generators.drill import DrillGenerator
from sqlglot.parsers.drill import DrillParser
from sqlglot.typing import annotate_signed_integer_literal


class Drill(Dialect):
    # Drill rejects integer literals outside the signed BIGINT range.
    INT_LITERAL_TYPES = (
        (-(2**31) - 1, exp.DType.BIGINT),
        (2**31 - 1, exp.DType.INT),
        (2**63 - 1, exp.DType.BIGINT),
    )
    EXPRESSION_METADATA = {
        **Dialect.EXPRESSION_METADATA,
        exp.Literal: {"annotator": annotate_signed_integer_literal},
        exp.Neg: {"annotator": annotate_signed_integer_literal},
    }
    DATE_INTERVAL_DATE_UNITS = set()
    DATE_INTERVAL_TYPE = exp.DType.TIMESTAMP
    NORMALIZE_FUNCTIONS: bool | str = False
    ORIGINAL_NAME_META_KEY = "drill_name"
    NULL_ORDERING = "nulls_are_last"
    DATE_FORMAT = "'yyyy-MM-dd'"
    DATEINT_FORMAT = "'yyyyMMdd'"
    TIME_FORMAT = "'yyyy-MM-dd HH:mm:ss'"
    SUPPORTS_USER_DEFINED_TYPES = False
    TYPED_DIVISION = True
    CONCAT_COALESCE = True
    CONCAT_WS_COALESCE = True
    NATIVE_EXTRACT_UNITS = {
        "YEAR",
        "QUARTER",
        "MONTH",
        "WEEK",
        "DAY",
        "DOW",
        "DOY",
        "EPOCH",
        "HOUR",
        "MINUTE",
        "SECOND",
    }

    TIME_MAPPING = {
        "y": "%Y",
        "Y": "%Y",
        "YYYY": "%Y",
        "yyyy": "%Y",
        "YY": "%y",
        "yy": "%y",
        "MMMM": "%B",
        "MMM": "%b",
        "MM": "%m",
        "M": "%-m",
        "dd": "%d",
        "d": "%-d",
        "HH": "%H",
        "H": "%-H",
        "hh": "%I",
        "h": "%-I",
        "mm": "%M",
        "m": "%-M",
        "ss": "%S",
        "s": "%-S",
        "SSSSSS": "%f",
        "a": "%p",
        "DD": "%j",
        "D": "%-j",
        "E": "%a",
        "EE": "%a",
        "EEE": "%a",
        "EEEE": "%A",
        "''T''": "T",
    }

    class Tokenizer(tokens.Tokenizer):
        IDENTIFIERS = ["`"]
        STRING_ESCAPES = ["'"]

        KEYWORDS = tokens.Tokenizer.KEYWORDS.copy()
        KEYWORDS.pop("/*+")

    Parser = DrillParser

    Generator = DrillGenerator

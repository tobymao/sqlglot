from __future__ import annotations

from sqlglot import exp, jsonpath
from sqlglot.dialects.dialect import AliasPrecedence
from sqlglot.dialects.mysql import MySQL
from sqlglot.generators.doris import DorisGenerator
from sqlglot.parsers.doris import DorisParser
from sqlglot.tokens import TokenType
from sqlglot.typing import annotate_negated_literal
from sqlglot.typing.doris import (
    EXPRESSION_METADATA,
    LARGEINT_COERCES_TO,
    annotate_integer_arithmetic,
)


class Doris(MySQL):
    INT_LITERAL_TYPES = (
        (-(2**127) - 1, exp.DType.UNKNOWN),
        (-(2**63) - 1, exp.DType.INT128),
        (-(2**31) - 1, exp.DType.BIGINT),
        (-(2**15) - 1, exp.DType.INT),
        (-(2**7) - 1, exp.DType.SMALLINT),
        (2**7 - 1, exp.DType.TINYINT),
        (2**15 - 1, exp.DType.SMALLINT),
        (2**31 - 1, exp.DType.INT),
        (2**63 - 1, exp.DType.BIGINT),
        (2**127 - 1, exp.DType.INT128),
        (None, exp.DType.UNKNOWN),
    )
    COERCES_TO = LARGEINT_COERCES_TO
    EXPRESSION_METADATA = {
        **EXPRESSION_METADATA,
        exp.Neg: {
            "annotator": lambda self, e: annotate_negated_literal(
                self, e, exp.DType.TINYINT, exp.DType.SMALLINT, exp.DType.INT
            )
        },
        exp.Mod: {"annotator": annotate_integer_arithmetic},
    }
    COLUMN_ALIAS_PRECEDENCE = {
        **MySQL.COLUMN_ALIAS_PRECEDENCE,
        exp.Having: AliasPrecedence.ALIAS,
        exp.Qualify: AliasPrecedence.ALIAS,
    }
    DATE_FORMAT = "'yyyy-MM-dd'"
    DATEINT_FORMAT = "'yyyyMMdd'"
    TIME_FORMAT = "'yyyy-MM-dd HH:mm:ss'"

    class JSONPathTokenizer(jsonpath.JSONPathTokenizer):
        VAR_TOKENS = {*jsonpath.JSONPathTokenizer.VAR_TOKENS, TokenType.COLON, TokenType.NUMBER}

    class Tokenizer(MySQL.Tokenizer):
        DASH_COMMENT_REQUIRES_BOUNDARY = False
        COMMENTS_TERMINATE_AT_NEWLINE_ONLY = False

        KEYWORDS = {
            **MySQL.Tokenizer.KEYWORDS,
            "DATETIMEV2": TokenType.DATETIME,
            "DATEV2": TokenType.DATE,
            "DECIMALV2": TokenType.DECIMAL,
            "DECIMALV3": TokenType.DECIMAL,
            "IPV4": TokenType.IPV4,
            "IPV6": TokenType.IPV6,
            "LARGEINT": TokenType.INT128,
            "REFRESH": TokenType.REFRESH,
            "TIMESTAMP": TokenType.DATETIME,
        }

    Parser = DorisParser

    Generator = DorisGenerator

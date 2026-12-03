from __future__ import annotations

from sqlglot import exp
from sqlglot.dialects.dialect import AliasPrecedence, UsingColumnOrder
from sqlglot.dialects.mysql import MySQL
from sqlglot.generators.starrocks import StarRocksGenerator
from sqlglot.optimizer.annotate_types import TypeAnnotator
from sqlglot.parsers.starrocks import StarRocksParser
from sqlglot.tokens import TokenType
from sqlglot.typing import annotate_signed_integer_literal
from sqlglot.typing.doris import EXPRESSION_METADATA, LARGEINT_COERCES_TO, WIDER_INTEGERS


def _annotate_neg(self: TypeAnnotator, expression: exp.Neg) -> exp.Expr:
    operand = expression.this.unnest()
    while isinstance(operand, exp.Neg):
        operand = operand.this.unnest()
    if isinstance(operand, exp.Literal):
        return annotate_signed_integer_literal(self, expression)

    # Each minus widens its immediate computed operand by one integer width, up to BIGINT.
    self._annotate_unary(expression)
    if expression.type and (wider := WIDER_INTEGERS.get(expression.type.this)):
        return self._set_type(expression, wider)
    return expression


def _annotate_date_add(self: TypeAnnotator, expression: exp.DateAdd | exp.DateSub) -> exp.Expr:
    if expression.this.is_type(exp.DType.DATE):
        return self._set_type(expression, exp.DType.DATETIME)
    return self._annotate_timeunit(expression)


class StarRocks(MySQL):
    DATE_INTERVAL_DATE_UNITS = set()
    # The magnitude determines the width at the signed minima below LARGEINT.
    INT_LITERAL_TYPES = (
        (-(2**127) - 1, exp.DType.DECIMAL),
        (-(2**63), exp.DType.INT128),
        (-(2**31), exp.DType.BIGINT),
        (-(2**15), exp.DType.INT),
        (-(2**7), exp.DType.SMALLINT),
        (2**7 - 1, exp.DType.TINYINT),
        (2**15 - 1, exp.DType.SMALLINT),
        (2**31 - 1, exp.DType.INT),
        (2**63 - 1, exp.DType.BIGINT),
        (2**127 - 1, exp.DType.INT128),
        (2**127, exp.DType.UNKNOWN),  # Reserved for the negated LARGEINT minimum.
        (None, exp.DType.DECIMAL),
    )
    COERCES_TO = LARGEINT_COERCES_TO
    EXPRESSION_METADATA = {
        **EXPRESSION_METADATA,
        exp.Neg: {"annotator": _annotate_neg},
        exp.DateAdd: {"annotator": _annotate_date_add},
        exp.DateSub: {"annotator": _annotate_date_add},
    }
    STRICT_JSON_PATH_SYNTAX = False
    INDEX_OFFSET = 1
    COLUMN_ALIAS_PRECEDENCE = {
        **MySQL.COLUMN_ALIAS_PRECEDENCE,
        exp.Having: AliasPrecedence.SOURCE,
    }
    USING_COLUMN_ORDER = UsingColumnOrder.USING_LIST

    DEFAULT_FUNCTIONS_COLUMN_NAMES = {
        exp.GenerateSeries: "generate_series",
    }

    class Tokenizer(MySQL.Tokenizer):
        # Unlike MySQL, "#" doesn't start a comment
        COMMENTS = ["--", ("/*", "*/")]
        DASH_COMMENT_REQUIRES_BOUNDARY = False
        COMMENTS_TERMINATE_AT_NEWLINE_ONLY = False

        KEYWORDS = {
            **MySQL.Tokenizer.KEYWORDS,
            "ADD BACKEND BLACKLIST": TokenType.COMMAND,
            "ADD COMPUTE NODE BLACKLIST": TokenType.COMMAND,
            "ADD SQL DIGEST BLACKLIST": TokenType.COMMAND,
            "ADD SQLBLACKLIST": TokenType.COMMAND,
            "ADMIN": TokenType.COMMAND,
            "BACKUP": TokenType.COMMAND,
            "CANCEL": TokenType.COMMAND,
            "DEALLOCATE": TokenType.COMMAND,
            "DELETE BACKEND BLACKLIST": TokenType.COMMAND,
            "DELETE COMPUTE NODE BLACKLIST": TokenType.COMMAND,
            "DELETE SQL DIGEST BLACKLIST": TokenType.COMMAND,
            "DELETE SQLBLACKLIST": TokenType.COMMAND,
            "EXPORT": TokenType.COMMAND,
            "HLL": TokenType.HLLSKETCH,
            "INSTALL": TokenType.COMMAND,
            "LARGEINT": TokenType.INT128,
            "PAUSE": TokenType.COMMAND,
            "RECOVER": TokenType.COMMAND,
            "REFRESH": TokenType.REFRESH,
            "RESTORE": TokenType.COMMAND,
            "RESUME": TokenType.COMMAND,
            "STOP": TokenType.COMMAND,
            "SUBMIT": TokenType.COMMAND,
            "TRANSLATE TRINO": TokenType.COMMAND,
            "UNINSTALL": TokenType.COMMAND,
        }
        KEYWORDS.pop("IGNORE")
        KEYWORDS.pop("#>")
        KEYWORDS.pop("#>>")

    Parser = StarRocksParser

    Generator = StarRocksGenerator

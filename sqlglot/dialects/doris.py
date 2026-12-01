from __future__ import annotations

from sqlglot import exp
from sqlglot.dialects.dialect import AliasPrecedence
from sqlglot.dialects.mysql import MySQL
from sqlglot.generators.doris import DorisGenerator
from sqlglot.parsers.doris import DorisParser
from sqlglot.tokens import TokenType


class Doris(MySQL):
    COLUMN_ALIAS_PRECEDENCE = {
        **MySQL.COLUMN_ALIAS_PRECEDENCE,
        exp.Having: AliasPrecedence.ALIAS,
        exp.Qualify: AliasPrecedence.ALIAS,
    }
    DATE_FORMAT = "'yyyy-MM-dd'"
    DATEINT_FORMAT = "'yyyyMMdd'"
    TIME_FORMAT = "'yyyy-MM-dd HH:mm:ss'"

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
            "TIMESTAMP": TokenType.DATETIME,
        }

    Parser = DorisParser

    Generator = DorisGenerator

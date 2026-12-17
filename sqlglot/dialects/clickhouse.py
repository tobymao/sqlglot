from __future__ import annotations


from sqlglot import exp, tokens
from sqlglot.dialects.dialect import (
    Dialect,
    NormalizationStrategy,
)
from sqlglot.generators.clickhouse import ClickHouseGenerator
from sqlglot.optimizer.annotate_types import TypeAnnotator
from sqlglot.parsers.clickhouse import ClickHouseParser
from sqlglot.tokens import TokenType
from sqlglot.typing.clickhouse import EXPRESSION_METADATA


class ClickHouse(Dialect):
    INDEX_OFFSET = 1
    NORMALIZE_FUNCTIONS: bool | str = False
    NULL_ORDERING = "nulls_are_last"
    SUPPORTS_ORDER_BY_ALL = True
    SUPPORTS_USER_DEFINED_TYPES = False
    LOG_BASE_FIRST: bool | None = None
    FORCE_EARLY_ALIAS_REF_EXPANSION = True
    SUPPORTS_FORWARD_ALIAS_REFS = True
    PREFER_PROJECTION_ALIASES_IN_DOT_PATHS = True
    ORIGINAL_NAME_META_KEY = "clickhouse_name"
    NUMBERS_CAN_BE_UNDERSCORE_SEPARATED = True
    IDENTIFIERS_CAN_START_WITH_DIGIT = True
    HEX_STRING_IS_INTEGER_TYPE = True
    # https://github.com/ClickHouse/ClickHouse/blob/master/src/Parsers/parseIntervalKind.cpp
    NATIVE_EXTRACT_UNITS = {
        alias
        for unit, aliases in (
            ("YEAR", ("YYYY", "YY")),
            ("QUARTER", ("QQ", "Q")),
            ("MONTH", ("MM", "M")),
            ("WEEK", ("WK", "WW")),
            ("DAY", ("DD", "D")),
            ("HOUR", ("HH", "H")),
            ("MINUTE", ("MI", "N")),
            ("SECOND", ("SS", "S")),
            ("MILLISECOND", ("MS",)),
            ("MICROSECOND", ()),
            ("NANOSECOND", ("NS",)),
        )
        for alias in (unit, f"{unit}S", f"SQL_TSI_{unit}", *aliases)
    } | {
        # See parseExtractOnlyUnit in ClickHouse's src/Parsers/ExpressionListParsers.cpp.
        "EPOCH",
        "DOW",
        "DOY",
        "ISODOW",
        "ISOYEAR",
        "CENTURY",
        "DECADE",
        "MILLENNIUM",
        "TIMEZONE_HOUR",
        "TIMEZONE_MINUTE",
    }
    INT_LITERAL_TYPES = (
        (-(2**63) - 1, exp.DType.DOUBLE),
        (-(2**31) - 1, exp.DType.BIGINT),
        (-(2**15) - 1, exp.DType.INT),
        (-(2**7) - 1, exp.DType.SMALLINT),
        (-1, exp.DType.TINYINT),
        (2**8 - 1, exp.DType.UTINYINT),
        (2**16 - 1, exp.DType.USMALLINT),
        (2**32 - 1, exp.DType.UINT),
        (2**64 - 1, exp.DType.UBIGINT),
        (None, exp.DType.DOUBLE),
    )
    # Float64 can represent every integer in these unsigned types exactly.
    COERCES_TO = {
        **TypeAnnotator.COERCES_TO,
        exp.DType.UTINYINT: {exp.DType.DOUBLE},
        exp.DType.USMALLINT: {exp.DType.DOUBLE},
        exp.DType.UINT: {exp.DType.DOUBLE},
    }

    # https://clickhouse.com/docs/sql-reference/functions/date-time-functions#formatDateTime
    TIME_MAPPING = {
        "%%": "%%",
        "%M": "%B",
        "%i": "%M",
        "%W": "%A",
    }

    # https://github.com/ClickHouse/ClickHouse/issues/33935#issue-1112165779
    NORMALIZATION_STRATEGY = NormalizationStrategy.CASE_SENSITIVE

    EXPRESSION_METADATA = EXPRESSION_METADATA.copy()

    UNESCAPED_SEQUENCES = {
        "\\0": "\0",
        "\\e": "\x1b",
        "\\N": "",
        "\\/": "/",
        '\\"': '"',
        "\\=": "=",
        "\\`": "`",
        **{"\\" + chr(i): chr(i) for i in range(1, 32)},
    }

    CREATABLE_KIND_MAPPING = {"DATABASE": "SCHEMA"}

    SET_OP_DISTINCT_BY_DEFAULT: dict[type[exp.Expr], bool | None] = {
        exp.Except: False,
        exp.Intersect: False,
        exp.Union: None,
    }

    def generate_values_aliases(self, expression: exp.Values) -> list[exp.Identifier]:
        # Clickhouse allows VALUES to have an embedded structure e.g:
        # VALUES('person String, place String', ('Noah', 'Paris'), ...)
        # In this case, we don't want to qualify the columns
        values = expression.expressions[0].expressions

        structure = (
            values[0]
            if (len(values) > 1 and values[0].is_string and isinstance(values[1], exp.Tuple))
            else None
        )
        if structure:
            # Split each column definition into the column name e.g:
            # 'person String, place String' -> ['person', 'place']
            structure_coldefs = [coldef.strip() for coldef in structure.name.split(",")]
            column_aliases = [
                exp.to_identifier(coldef.split(" ")[0]) for coldef in structure_coldefs
            ]
        else:
            # Default column aliases in CH are "c1", "c2", etc.
            column_aliases = [
                exp.to_identifier(f"c{i + 1}") for i in range(len(values[0].expressions))
            ]

        return column_aliases

    class Tokenizer(tokens.Tokenizer):
        NUMERIC_ESCAPES = {"x": (16, 2, 2, 0xFF)}
        NUMERIC_ESCAPES_ARE_BYTES = True
        COMMENTS = ["--", "#", "#!", ("/*", "*/")]
        COMMENTS_TERMINATE_AT_NEWLINE_ONLY = True
        IDENTIFIERS = ['"', "`"]
        IDENTIFIER_ESCAPES = ["\\"]
        STRING_ESCAPES = ["'", "\\"]
        BIT_STRINGS = [("0b", "")]
        HEX_STRINGS = [("0x", ""), ("0X", "")]
        HEREDOC_STRINGS = ["$"]

        KEYWORDS = {
            **tokens.Tokenizer.KEYWORDS,
            "<=>": TokenType.NULLSAFE_EQ,
            ".:": TokenType.DOTCOLON,
            ".^": TokenType.DOTCARET,
            "ATTACH": TokenType.COMMAND,
            "DATE32": TokenType.DATE32,
            "DETACH": TokenType.DETACH,
            "DATETIME64": TokenType.DATETIME64,
            "DICTIONARY": TokenType.DICTIONARY,
            "DYNAMIC": TokenType.DYNAMIC,
            "ENUM8": TokenType.ENUM8,
            "ENUM16": TokenType.ENUM16,
            "EXCHANGE": TokenType.COMMAND,
            "FINAL": TokenType.FINAL,
            "FIXEDSTRING": TokenType.FIXEDSTRING,
            "FLOAT32": TokenType.FLOAT,
            "FLOAT64": TokenType.DOUBLE,
            "GLOBAL": TokenType.GLOBAL,
            "LOWCARDINALITY": TokenType.LOWCARDINALITY,
            "MAP": TokenType.MAP,
            "NESTED": TokenType.NESTED,
            "NOTHING": TokenType.NOTHING,
            "SAMPLE": TokenType.TABLE_SAMPLE,
            "TUPLE": TokenType.STRUCT,
            "UINT16": TokenType.USMALLINT,
            "UINT32": TokenType.UINT,
            "UINT64": TokenType.UBIGINT,
            "UINT8": TokenType.UTINYINT,
            "IPV4": TokenType.IPV4,
            "IPV6": TokenType.IPV6,
            "PASTE": TokenType.PASTE,
            "POINT": TokenType.POINT,
            "PROJECTION": TokenType.PROJECTION,
            "RING": TokenType.RING,
            "LINESTRING": TokenType.LINESTRING,
            "MULTILINESTRING": TokenType.MULTILINESTRING,
            "POLYGON": TokenType.POLYGON,
            "MULTIPOLYGON": TokenType.MULTIPOLYGON,
            "AGGREGATEFUNCTION": TokenType.AGGREGATEFUNCTION,
            "SIMPLEAGGREGATEFUNCTION": TokenType.SIMPLEAGGREGATEFUNCTION,
            "SYSTEM": TokenType.COMMAND,
            "PREWHERE": TokenType.PREWHERE,
        }

        KEYWORDS.pop("/*+")

        SINGLE_TOKENS = {
            **tokens.Tokenizer.SINGLE_TOKENS,
            "$": TokenType.HEREDOC_STRING,
        }

    Parser = ClickHouseParser

    Generator = ClickHouseGenerator

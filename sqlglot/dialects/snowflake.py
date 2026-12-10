from __future__ import annotations

from itertools import product

from sqlglot import exp, jsonpath, tokens
from sqlglot.dialects.dialect import (
    AliasPrecedence,
    Dialect,
    NormalizationStrategy,
)
from sqlglot.generators.snowflake import SnowflakeGenerator
from sqlglot.helper import to_int
from sqlglot.parsers.snowflake import (
    SnowflakeParser,
)
from sqlglot.tokens import TokenType
from sqlglot.typing.snowflake import (
    EXPRESSION_METADATA,
    MAX_PRECISION,
    MAX_SCALE,
    common_type,
    number_type,
)


class Snowflake(Dialect):
    DATE_INTERVAL_TYPE = exp.DType.TIMESTAMPNTZ
    FOLD_SUBDAY_DATE_INTERVALS = (exp.Add, exp.Sub, exp.DateAdd, exp.DateSub)
    # https://docs.snowflake.com/en/sql-reference/identifiers-syntax
    NORMALIZATION_STRATEGY = NormalizationStrategy.UPPERCASE
    # https://docs.snowflake.com/en/sql-reference/data-types-text#escape-sequences
    UNESCAPED_SEQUENCES = {"\\a": "a", "\\v": "v"}
    NULL_ORDERING = "nulls_are_large"
    TIME_FORMAT = "'YYYY-MM-DD HH24:MI:SS'"
    SUPPORTS_ORDER_BY_ALL = True
    SUPPORTS_USER_DEFINED_TYPES = False
    PREFER_CTE_ALIAS_COLUMN = True
    COLUMN_ALIAS_PRECEDENCE = {
        exp.Having: AliasPrecedence.SOURCE,
        exp.Qualify: AliasPrecedence.SOURCE,
    }
    SUPPORTS_POSITIONAL_COLUMN_REFS = True
    TABLESAMPLE_SIZE_IS_PERCENT = True
    COPY_PARAMS_ARE_CSV = False
    ARRAY_AGG_INCLUDES_NULLS = None
    ARRAY_FUNCS_PROPAGATES_NULLS = True
    ARRAY_REMOVE_PROPAGATES_NULLS = True
    ALTER_TABLE_ADD_REQUIRED_FOR_EACH_COLUMN = False
    ALTER_TABLE_DROP_REQUIRED_FOR_EACH_COLUMN = False
    TRY_CAST_REQUIRES_STRING = True
    SUPPORTS_ALIAS_REFS_IN_JOIN_CONDITIONS = True
    LEAST_GREATEST_IGNORES_NULLS = False
    UUID_IS_STRING_TYPE = True
    STAR_ILIKE_BACKSLASH_ESCAPE = True
    REGEXP_EXTRACT_MISSING_GROUP_RETURNS_EMPTY = True

    # https://docs.snowflake.com/en/sql-reference/functions/split_to_table
    DEFAULT_FUNCTIONS_COLUMN_NAMES = {
        exp.SplitToTable: ("seq", "index", "value"),
        exp.StrtokSplitToTable: ("seq", "index", "value"),
    }

    EXPRESSION_METADATA = EXPRESSION_METADATA.copy()

    # https://docs.snowflake.com/en/en/sql-reference/functions/initcap
    INITCAP_DEFAULT_DELIMITER_CHARS = ' \t\n\r\f\v!?@"^#$&~_,.:;+\\-*%/|\\[\\](){}<>'

    INVERSE_TIME_MAPPING = {
        "%d": "DD",
        "%-d": "DD",
        "%a": "DY",
        "T": "T",  # in TIME_MAPPING we map '"T"' with the double quotes to 'T', and we want to prevent 'T' from being mapped back to '"T"' so that 'AUTO' doesn't become 'AU"T"O'
    }

    TIME_MAPPING = {
        "".join(chars): value
        for key, value in {
            "YYYY": "%Y",
            "YY": "%y",
            "MMMM": "%B",
            "MON": "%b",
            "MM": "%m",
            "DD": "%d",
            "DY": "%a",
            "HH24": "%H",
            "HH12": "%I",
            "MI": "%M",
            "SS": "%S",
            "FF": "%f_nine",  # %f_ internal representation with precision specified
            "FF0": "%f_zero",
            "FF1": "%f_one",
            "FF2": "%f_two",
            "FF3": "%f_three",
            "FF4": "%f_four",
            "FF5": "%f_five",
            "FF6": "%f",
            "FF7": "%f_seven",
            "FF8": "%f_eight",
            "FF9": "%f_nine",
            "TZHTZM": "%z",
            "TZH:TZM": "%:z",  # internal representation for ±HH:MM
            "TZH": "%-z",  # internal representation ±HH
            # Seems like Snowflake treats AM/PM in the format string as equivalent,
            # only the time (stamp) value's AM/PM affects the output
            "AM": "%p",
            "PM": "%p",
        }.items()
        for chars in product(*zip(key.upper(), key.lower()))
    } | {'"T"': "T"}

    DATE_PART_MAPPING = {
        **Dialect.DATE_PART_MAPPING,
        "ISOWEEK": "WEEKISO",
        # The base Dialect maps EPOCH_SECOND -> EPOCH, but we need to preserve
        # EPOCH_SECOND as a distinct value for two reasons:
        # 1. Type annotation: EPOCH_SECOND returns BIGINT, while EPOCH returns DOUBLE
        # 2. Transpilation: DuckDB's EPOCH() returns float, so we cast EPOCH_SECOND
        #    to BIGINT to match Snowflake's integer behavior
        # Without this override, EXTRACT(EPOCH_SECOND FROM ts) would be normalized
        # to EXTRACT(EPOCH FROM ts) and lose the integer semantics.
        "EPOCH_SECOND": "EPOCH_SECOND",
        "EPOCH_SECONDS": "EPOCH_SECOND",
    }
    EXTRACT_DATE_PART_MAPPING = {"ISOYEAR": "YEAROFWEEKISO"}

    PSEUDOCOLUMNS = {"LEVEL"}

    def generate_values_aliases(self, expression: exp.Values) -> list[exp.Identifier]:
        return [
            exp.to_identifier(f"COLUMN{i}")
            for i in range(1, len(expression.expressions[0].expressions) + 1)
        ]

    def int_literal_type(self, expression: exp.Literal) -> exp.DataType | exp.DType:
        return self.decimal_literal_type(expression.this)

    common_type = staticmethod(common_type)

    def decimal_literal_type(self, text: str) -> exp.DataType | exp.DType:
        mantissa, scientific, power = text.lower().lstrip("+-").partition("e")
        whole, point, fraction = mantissa.partition(".")
        coefficient = whole + fraction
        if not coefficient.isdigit():
            return exp.DType.DOUBLE
        # Without an exponent, Snowflake discards an all-zero fraction before checking bounds.
        if not scientific and not fraction.strip("0"):
            fraction = ""
            coefficient = whole
        digits = coefficient.lstrip("0")
        # A larger exponent cannot be offset by the length of a Python string.
        exponent = to_int(power, max_digits=19) if scientific else 0
        if exponent is None:
            return exp.DType.DOUBLE
        shift = exponent - len(fraction)
        integer_width = max(1, len(digits) + shift) if digits else 1
        if len(digits) > MAX_PRECISION or abs(shift) > MAX_SCALE or integer_width > MAX_PRECISION:
            # Snowflake rejects oversized plain integers and promotes decimal spellings to FLOAT.
            return exp.DType.DOUBLE if point or scientific else exp.DType.UNKNOWN

        trailing_zeros = len(digits) - len(digits.rstrip("0"))
        scale = max(0, -shift - trailing_zeros) if digits else 0
        return number_type(integer_width + scale, scale)

    def pseudocolumn_in_scope(self, name: str, column: exp.Column, query: exp.Expr) -> bool:
        return name != "LEVEL" or bool(query.args.get("connect"))

    def can_quote(self, identifier: exp.Identifier, identify: str | bool = "safe") -> bool:
        # This disables quoting DUAL in SELECT ... FROM DUAL, because Snowflake treats an
        # unquoted DUAL keyword in a special way and does not map it to a user-defined table
        return super().can_quote(identifier, identify) and not (
            isinstance(identifier.parent, exp.Table)
            and not identifier.quoted
            and identifier.name.lower() == "dual"
        )

    class JSONPathTokenizer(jsonpath.JSONPathTokenizer):
        SINGLE_TOKENS = jsonpath.JSONPathTokenizer.SINGLE_TOKENS.copy()
        SINGLE_TOKENS.pop("$")

    Parser = SnowflakeParser

    class Tokenizer(tokens.Tokenizer):
        STRING_ESCAPES = ["\\", "'"]
        NUMERIC_ESCAPES = {"x": (16, 2, 2, 0xFF), "u": (16, 4, 4, 0xFFFF), "0": (8, 1, 3, 0xFF)}
        DROP_UNKNOWN_ESCAPES = True
        HEX_STRINGS = [("x'", "'"), ("X'", "'")]
        RAW_STRINGS = ["$$"]
        COMMENTS = ["--", "//", ("/*", "*/")]
        NESTED_COMMENTS = False

        KEYWORDS = {
            **tokens.Tokenizer.KEYWORDS,
            "(+)": TokenType.JOIN_MARKER,
            "@": TokenType.STAGE_PATH,
            "@~": TokenType.STAGE_PATH,
            "BYTEINT": TokenType.INT,
            "FILE://": TokenType.URI_START,
            "FILE FORMAT": TokenType.FILE_FORMAT,
            "GET": TokenType.GET,
            "INTEGRATION": TokenType.INTEGRATION,
            "LS": TokenType.LIST,
            "MATCH_CONDITION": TokenType.MATCH_CONDITION,
            "MATCH_RECOGNIZE": TokenType.MATCH_RECOGNIZE,
            "MINUS": TokenType.EXCEPT,
            "NCHAR VARYING": TokenType.VARCHAR,
            "PACKAGE": TokenType.PACKAGE,
            "POLICY": TokenType.POLICY,
            "POOL": TokenType.POOL,
            "PUT": TokenType.PUT,
            "UNDROP": TokenType.UNDROP,
            "REMOVE": TokenType.COMMAND,
            "RM": TokenType.COMMAND,
            "ROLE": TokenType.ROLE,
            "RULE": TokenType.RULE,
            "SAMPLE": TokenType.TABLE_SAMPLE,
            "SEMANTIC VIEW": TokenType.SEMANTIC_VIEW,
            "SQL_DOUBLE": TokenType.DOUBLE,
            "SQL_VARCHAR": TokenType.VARCHAR,
            "STAGE": TokenType.STAGE,
            "STORAGE INTEGRATION": TokenType.STORAGE_INTEGRATION,
            "STREAMLIT": TokenType.STREAMLIT,
            "TAG": TokenType.TAG,
            "TIMESTAMP_TZ": TokenType.TIMESTAMPTZ,
            "TOP": TokenType.TOP,
            "VOLUME": TokenType.VOLUME,
            "WAREHOUSE": TokenType.WAREHOUSE,
            # https://docs.snowflake.com/en/sql-reference/data-types-numeric#float
            # FLOAT is a synonym for DOUBLE in Snowflake
            "FLOAT": TokenType.DOUBLE,
        }
        KEYWORDS.pop("/*+")
        KEYWORDS.pop("GLOB")
        KEYWORDS.pop("RETURNING")

        SINGLE_TOKENS = {
            **tokens.Tokenizer.SINGLE_TOKENS,
            "$": TokenType.PARAMETER,
            "!": TokenType.EXCLAMATION,
        }

        VAR_SINGLE_TOKENS = {"$"}

        # https://docs.snowflake.com/en/user-guide/querying-stage
        UNQUOTED_PATH_TERMINATORS = {",", ";", "(", ")", "'", "`", "~", "<", ">", "|"}

        COMMANDS = tokens.Tokenizer.COMMANDS - {TokenType.SHOW}

    Generator = SnowflakeGenerator

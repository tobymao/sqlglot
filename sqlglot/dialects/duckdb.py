from __future__ import annotations


from sqlglot import exp, tokens

from sqlglot.dialects.dialect import (
    AliasPrecedence,
    Dialect,
    NormalizationStrategy,
    UsingColumnOrder,
)
from sqlglot.generators.duckdb import DuckDBGenerator, WS_CONTROL_CHARS_TO_DUCK  # noqa: F401
from sqlglot.helper import is_int
from sqlglot.optimizer.annotate_types import TypeAnnotator
from sqlglot.parsers.duckdb import DuckDBParser
from sqlglot.tokens import TokenType
from sqlglot.typing.duckdb import EXPRESSION_METADATA


class DuckDB(Dialect):
    FOLD_SUBDAY_DATE_INTERVALS = (exp.Add, exp.Sub)
    NULL_ORDERING = "nulls_are_last"
    SUPPORTS_USER_DEFINED_TYPES = True
    INDEX_OFFSET = 1
    LAMBDA_INDEX_TYPE = exp.DType.BIGINT
    CONCAT_COALESCE = True
    CONCAT_WS_COALESCE = True
    SUPPORTS_ORDER_BY_ALL = True
    SUPPORTS_LIMIT_ALL = True
    COLUMN_ALIAS_PRECEDENCE = {
        exp.Distinct: AliasPrecedence.MERGED_SOURCE,
        exp.Having: AliasPrecedence.GROUPED_SOURCE,
        exp.Order: AliasPrecedence.MERGED_SOURCE,
        exp.Qualify: AliasPrecedence.SOURCE,
    }
    GROUP_BY_ALL_HAVING_MIN_VERSION = (2, 0, 1)
    SUPPORTS_FIXED_SIZE_ARRAYS = True
    TABLES_REFERENCEABLE_AS_COLUMNS = True
    QUERY_RESULTS_ARE_STRUCTS = True
    STRICT_JSON_PATH_SYNTAX = False
    NUMBERS_CAN_BE_UNDERSCORE_SEPARATED = True
    UUID_IS_STRING_TYPE = False
    USING_COLUMN_ORDER = UsingColumnOrder.IN_PLACE
    REGEXP_EXTRACT_NO_MATCH_RETURNS_NULL = False
    REGEXP_EXTRACT_MISSING_GROUP_RETURNS_EMPTY = True
    INT_LITERAL_TYPES = (
        (-(2**127) - 1, exp.DType.BIGNUM),
        (-(2**63) - 1, exp.DType.INT128),
        (-(2**31), exp.DType.BIGINT),  # DuckDB reads 2147483648 as BIGINT before negation.
        (2**31 - 1, exp.DType.INT),
        (2**63 - 1, exp.DType.BIGINT),
        (2**127 - 1, exp.DType.INT128),
        (2**128 - 1, exp.DType.UINT128),
        (None, exp.DType.BIGNUM),
    )
    COERCES_TO = {
        **TypeAnnotator.COERCES_TO,
        exp.DType.INT128: TypeAnnotator.COERCES_TO[exp.DType.BIGINT] | {exp.DType.BIGNUM},
        exp.DType.UINT128: exp.DataType.FLOAT_TYPES | {exp.DType.BIGNUM},
        exp.DType.FLOAT: TypeAnnotator.COERCES_TO[exp.DType.FLOAT] | {exp.DType.BIGNUM},
        exp.DType.BIGNUM: {exp.DType.DOUBLE},
    }
    for _dtype in exp.DataType.SIGNED_INTEGER_TYPES & TypeAnnotator.COERCES_TO.keys():
        COERCES_TO[_dtype] = COERCES_TO[_dtype] | {exp.DType.INT128, exp.DType.BIGNUM}
    for _dtype in exp.DataType.UNSIGNED_INTEGER_TYPES - {exp.DType.UINT128}:
        COERCES_TO[_dtype] = {exp.DType.UINT128, exp.DType.BIGNUM}

    # https://duckdb.org/docs/sql/introduction.html#creating-a-new-table
    NORMALIZATION_STRATEGY = NormalizationStrategy.CASE_INSENSITIVE
    ASCII_ONLY_NORMALIZATION = True

    DATE_PART_MAPPING = {
        **Dialect.DATE_PART_MAPPING,
        "DAYOFWEEKISO": "ISODOW",
    }

    EXPRESSION_METADATA = EXPRESSION_METADATA.copy()

    DATE_PART_MAPPING.pop("WEEKDAY")
    EXTRACT_DATE_PART_MAPPING = {"ISOWEEK": "WEEK"}

    INVERSE_TIME_MAPPING = {
        "%e": "%-d",  # BigQuery's space-padded day (%e) -> DuckDB's no-padding day (%-d)
        "%:z": "%z",  # In DuckDB %z	can represent +/-HH:MM, +/-HHMM, or +/-HH.
        "%-z": "%z",
        "%f_zero": "%n",
        "%f_one": "%n",
        "%f_two": "%n",
        "%f_three": "%g",
        "%f_four": "%n",
        "%f_five": "%n",
        "%f_seven": "%n",
        "%f_eight": "%n",
        "%f_nine": "%n",
    }

    def generate_values_aliases(
        self, expression: exp.Values, alias: exp.TableAlias | None = None
    ) -> list[exp.Identifier]:
        width = len(expression.expressions[0].expressions)
        alias = alias or expression.args.get("alias")
        columns = alias.columns if alias else []
        if len(columns) >= width:
            return []

        # DuckDB deduplicates names in order, including the explicit prefix.
        taken: set[str] = set()
        aliases = []
        for i in range(width):
            base = columns[i].name.lower() if i < len(columns) else f"col{i}"
            name = base
            suffix = 1
            while name in taken:
                name = f"{base}_{suffix}"
                suffix += 1
            if i < len(columns):
                taken.add(name)
            else:
                aliases.append(exp.to_identifier(name))
        return aliases

    def column_alias_precedence(
        self, clause: exp.Expr, expression: exp.Expr | None = None
    ) -> AliasPrecedence:
        if isinstance(clause, (exp.Order, exp.Distinct)) and expression is not None:
            expression = expression.unnest()
            # OrderBinder also recognizes one COLLATE around a projection reference.
            if isinstance(expression, exp.Collate):
                expression = expression.this
        return super().column_alias_precedence(clause, expression)

    def to_json_path(self, path: exp.Expr | None) -> exp.Expr | None:
        if isinstance(path, exp.Literal):
            path_text = path.name
            # Unprefixed strings name a single key, so dots and brackets are literal.
            if path.is_string and path_text and not path_text.startswith(("$", "/")):
                if is_int(path_text):
                    return path

                return exp.JSONPath(
                    expressions=[
                        exp.JSONPathRoot(),
                        exp.JSONPathKey(
                            this=exp.JSONPathWildcard()
                            if path_text == "*" and self.version < (2, 0, 1)
                            else path_text
                        ),
                    ]
                )

            # DuckDB also supports the JSON pointer syntax, where every path starts with a `/`.
            # Additionally, it allows accessing the back of lists using the `[#-i]` syntax.
            # This check ensures we'll avoid trying to parse these as JSON paths, which can
            # either result in a noisy warning or in an invalid representation of the path.
            if path_text.startswith("/") or "[#" in path_text:
                return path

        return super().to_json_path(path)

    UNESCAPED_SEQUENCES = {"\\a": "a", "\\v": "v"}

    class Tokenizer(tokens.Tokenizer):
        NUMERIC_ESCAPES = {"x": (16, 1, 2, 0xFF), "0": (8, 1, 3, 0o777)}
        NUMERIC_ESCAPES_ARE_BYTES = True
        DROP_UNKNOWN_ESCAPES = True
        BYTE_STRINGS = [("e'", "'"), ("E'", "'")]
        BYTE_STRING_ESCAPES = ["'", "\\"]
        HEREDOC_STRINGS = ["$"]

        HEREDOC_TAG_IS_IDENTIFIER = True
        HEREDOC_STRING_ALTERNATIVE = TokenType.PARAMETER

        KEYWORDS = {
            **tokens.Tokenizer.KEYWORDS,
            "//": TokenType.DIV,
            "**": TokenType.DSTAR,
            "^@": TokenType.CARET_AT,
            "@>": TokenType.AT_GT,
            "<@": TokenType.LT_AT,
            "ATTACH": TokenType.ATTACH,
            "BINARY": TokenType.VARBINARY,
            "BITSTRING": TokenType.BIT,
            "BPCHAR": TokenType.TEXT,
            "CHAR": TokenType.TEXT,
            "CONNECT": TokenType.CONNECT,
            "DATETIME": TokenType.TIMESTAMPNTZ,
            "DETACH": TokenType.DETACH,
            "DISCONNECT": TokenType.DISCONNECT,
            "FORCE": TokenType.FORCE,
            "INSTALL": TokenType.INSTALL,
            "INT8": TokenType.BIGINT,
            "LOGICAL": TokenType.BOOLEAN,
            "MACRO": TokenType.FUNCTION,
            "ONLY": TokenType.ONLY,
            "PIVOT_WIDER": TokenType.PIVOT,
            "POSITIONAL": TokenType.POSITIONAL,
            "RESET": TokenType.COMMAND,
            "ROW": TokenType.STRUCT,
            "SIGNED": TokenType.INT,
            "STRING": TokenType.TEXT,
            "SUMMARIZE": TokenType.SUMMARIZE,
            "TIMESTAMP": TokenType.TIMESTAMPNTZ,
            "TIMESTAMP_S": TokenType.TIMESTAMP_S,
            "TIMESTAMP_MS": TokenType.TIMESTAMP_MS,
            "TIMESTAMP_NS": TokenType.TIMESTAMP_NS,
            "TIMESTAMP_US": TokenType.TIMESTAMP,
            "UBIGINT": TokenType.UBIGINT,
            "UINTEGER": TokenType.UINT,
            "USMALLINT": TokenType.USMALLINT,
            "UTINYINT": TokenType.UTINYINT,
            "VARCHAR": TokenType.TEXT,
        }
        KEYWORDS.pop("/*+")
        KEYWORDS.pop("SORT BY")

        SINGLE_TOKENS = {
            **tokens.Tokenizer.SINGLE_TOKENS,
            "$": TokenType.PARAMETER,
        }

        VAR_SINGLE_TOKENS = {"$"}

        COMMANDS = tokens.Tokenizer.COMMANDS - {TokenType.SHOW}

    Parser = DuckDBParser

    Generator = DuckDBGenerator

from __future__ import annotations

from sqlglot import exp, tokens
from sqlglot.dialects.dialect import Dialect, NormalizationStrategy
from sqlglot.generators.dax import DAXGenerator
from sqlglot.parsers.dax import DAXParser
from sqlglot.typing import annotate_signed_integer_literal


class DAX(Dialect):
    # DAX names are case-insensitive, quoted or not, e.g. 'Orders'[Amount] is 'orders'[amount].
    NORMALIZATION_STRATEGY = NormalizationStrategy.CASE_INSENSITIVE
    DPIPE_IS_STRING_CONCAT = False
    # Unary minus applies after typing the magnitude, so -2**63 is also a DOUBLE.
    INT_LITERAL_TYPES = (
        (-(2**63), exp.DType.DOUBLE),
        (2**63 - 1, exp.DType.BIGINT),
        (None, exp.DType.DOUBLE),
    )
    EXPRESSION_METADATA = {
        **Dialect.EXPRESSION_METADATA,
        exp.Literal: {"annotator": annotate_signed_integer_literal},
    }

    Generator = DAXGenerator

    class Tokenizer(tokens.Tokenizer):
        IDENTIFIERS = ["'", ("[", "]")]
        QUOTES = ['"']
        STRING_ESCAPES = ['"']
        COMMENTS = ["--", "//", ("/*", "*/")]

    Parser = DAXParser

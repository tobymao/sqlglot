from sqlglot import exp
from sqlglot.dialects.dialect import Dialect
from sqlglot.generators.druid import DruidGenerator
from sqlglot.parsers.druid import DruidParser
from sqlglot.typing import annotate_signed_integer_literal


class Druid(Dialect):
    LEAST_GREATEST_IGNORES_NULLS = True
    # Wider literals carry precision in Druid. Infer the unparameterized DECIMAL for now.
    INT_LITERAL_TYPES = (
        (-(2**63) - 1, exp.DType.DECIMAL),
        (-(2**31) - 1, exp.DType.BIGINT),
        (2**31 - 1, exp.DType.INT),
        (2**63 - 1, exp.DType.BIGINT),
        (None, exp.DType.DECIMAL),
    )
    EXPRESSION_METADATA = {
        **Dialect.EXPRESSION_METADATA,
        exp.Literal: {"annotator": annotate_signed_integer_literal},
        exp.Neg: {"annotator": annotate_signed_integer_literal},
    }

    Parser = DruidParser

    Generator = DruidGenerator

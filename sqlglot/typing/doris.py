from __future__ import annotations

from sqlglot import exp
from sqlglot.optimizer.annotate_types import TypeAnnotator
from sqlglot.typing import ExprMetadataType
from sqlglot.typing.mysql import EXPRESSION_METADATA as MYSQL_METADATA


# Doris and StarRocks place LARGEINT between BIGINT and DECIMAL.
LARGEINT_COERCES_TO = {
    **TypeAnnotator.COERCES_TO,
    exp.DType.INT128: TypeAnnotator.COERCES_TO[exp.DType.BIGINT],
    **{
        dtype: TypeAnnotator.COERCES_TO[dtype] | {exp.DType.INT128}
        for dtype in (exp.DType.TINYINT, exp.DType.SMALLINT, exp.DType.INT, exp.DType.BIGINT)
    },
}

_WIDER_INTEGERS = {
    exp.DType.TINYINT: exp.DType.SMALLINT,
    exp.DType.SMALLINT: exp.DType.INT,
    exp.DType.INT: exp.DType.BIGINT,
}


def annotate_integer_arithmetic(self: TypeAnnotator, expression: exp.Binary) -> exp.Expr:
    self._annotate_binary(expression)
    if (
        expression.type
        and (wider := _WIDER_INTEGERS.get(expression.type.this))
        and expression.left.is_type(*_WIDER_INTEGERS)
        and expression.right.is_type(*_WIDER_INTEGERS)
    ):
        return self._set_type(expression, wider)
    return expression


EXPRESSION_METADATA: ExprMetadataType = {
    **MYSQL_METADATA,
    **dict.fromkeys((exp.Add, exp.Sub, exp.Mul), {"annotator": annotate_integer_arithmetic}),
}

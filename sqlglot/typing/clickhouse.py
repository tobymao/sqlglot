from __future__ import annotations

import typing as t

from sqlglot import exp
from sqlglot.typing import EXPRESSION_METADATA

if t.TYPE_CHECKING:
    from sqlglot.optimizer.annotate_types import TypeAnnotator


def _annotate_quantile(self: TypeAnnotator, expression: exp.Quantile) -> exp.Expr:
    dtype = expression.this.type
    if dtype and dtype.is_type(exp.DType.LOWCARDINALITY):
        dtype = dtype.expressions[0]
    if (
        isinstance(expression, exp.ApproxQuantile)
        and dtype
        and dtype.is_type(*exp.DataType.INTEGER_TYPES, *exp.DataType.FLOAT_TYPES, exp.DType.BOOLEAN)
    ):
        dtype = exp.DataType(this=exp.DType.DOUBLE, nullable=dtype.args.get("nullable"))
    return self._set_type(expression, dtype)


EXPRESSION_METADATA = {
    **EXPRESSION_METADATA,
    **{
        expr_type: {"returns": exp.DType.UBIGINT}
        for expr_type in {
            exp.CountIf,
        }
    },
    exp.MD5Digest: {
        "annotator": lambda self, e: self._set_type(
            e, exp.DataType.build("FixedString(16)", dialect="clickhouse")
        )
    },
    exp.Corr: {
        "annotator": lambda self, e: self._set_type(
            e, exp.DataType.build("Float64", dialect="clickhouse")
        )
    },
    exp.ApproxQuantile: {"annotator": _annotate_quantile},
    exp.Quantile: {"annotator": _annotate_quantile},
}

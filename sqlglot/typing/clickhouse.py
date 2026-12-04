from __future__ import annotations

import typing as t

from sqlglot import exp
from sqlglot.typing import EXPRESSION_METADATA, annotate_signed_integer_literal

if t.TYPE_CHECKING:
    from sqlglot.optimizer.annotate_types import TypeAnnotator


_NEGATED_UNSIGNED_TYPES = {
    exp.DType.UTINYINT: exp.DType.SMALLINT,
    exp.DType.USMALLINT: exp.DType.INT,
    exp.DType.UINT: exp.DType.BIGINT,
    exp.DType.UBIGINT: exp.DType.BIGINT,
    exp.DType.UINT128: exp.DType.INT128,
    exp.DType.UINT256: exp.DType.INT256,
}


def _annotate_numeric_literal(self: TypeAnnotator, expression: exp.Literal | exp.Neg) -> exp.Expr:
    annotate_signed_integer_literal(self, expression)
    if expression.is_number and expression.type:
        expression.type.set("nullable", False)
    return expression


def _annotate_neg(self: TypeAnnotator, expression: exp.Neg) -> exp.Expr:
    operand = expression.this
    # A leading + makes the following minus an operator: -1 is Int8, but +-1 is Int16.
    if isinstance(operand, exp.Literal) and not isinstance(expression.parent, exp.Pos):
        return _annotate_numeric_literal(self, expression)

    self._annotate_unary(expression)
    dtype = operand.type
    if dtype and (signed := _NEGATED_UNSIGNED_TYPES.get(dtype.this)):
        self._set_type(expression, signed.into_expr(nullable=dtype.args.get("nullable")))
    return expression


def _annotate_subquery(self: TypeAnnotator, expression: exp.Subquery) -> exp.Expr:
    self._annotate_subquery(expression)
    dtype = expression.type
    if (
        dtype
        and dtype.args.get("nullable") is False
        and dtype.this in exp.DataType.NUMERIC_TYPES
        and not isinstance(expression.unwrap().parent, (exp.From, exp.Join))
    ):
        # A scalar subquery can return NULL even when its projection cannot.
        dtype = dtype.copy()
        dtype.set("nullable", True)
        self._set_type(expression, dtype)
    return expression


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
    exp.Literal: {"annotator": _annotate_numeric_literal},
    exp.Neg: {"annotator": _annotate_neg},
    exp.Subquery: {"annotator": _annotate_subquery},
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

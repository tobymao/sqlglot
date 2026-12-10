from __future__ import annotations

import typing as t

from sqlglot import exp
from sqlglot.helper import seq_get
from sqlglot.typing import EXPRESSION_METADATA, annotate_array_transform

if t.TYPE_CHECKING:
    from sqlglot.optimizer.annotate_types import TypeAnnotator


def _annotate_array_set_op(self: TypeAnnotator, expression: exp.Expr) -> exp.Expr:
    # The result's element type is the common type of both input arrays' elements
    element_type: exp.DataType | exp.DType | None = None
    for arg in (expression.this, *expression.expressions, expression.args.get("expression")):
        if arg is None:
            continue
        if not arg.is_type(exp.DType.ARRAY) or not arg.type.expressions:
            return self._set_type(expression, exp.DType.UNKNOWN)
        arg_type = arg.type.expressions[0]
        element_type = self._maybe_coerce(element_type or arg_type, arg_type)

    return self._set_type(
        expression,
        exp.DataType(
            this=exp.DType.ARRAY,
            expressions=[exp.DataType.build(element_type, copy=True)],
            nested=True,
        )
        if element_type
        else None,
    )


def _annotate_approx_percentile(self: TypeAnnotator, expression: exp.ApproxQuantile) -> exp.Expr:
    # Integers and untyped NULL return BIGINT, and DECIMAL returns REAL, the type its implicit
    # coercion picks
    this = expression.this
    if this.is_type(exp.DType.NULL, *exp.DataType.INTEGER_TYPES):
        value_type = exp.DType.BIGINT
    elif this.is_type(exp.DType.FLOAT, exp.DType.DECIMAL):
        value_type = exp.DType.FLOAT
    else:
        value_type = exp.DType.DOUBLE

    if expression.args["quantile"].is_type(exp.DType.ARRAY):
        return self._set_type(
            expression,
            exp.DataType(
                this=exp.DType.ARRAY, expressions=[exp.DataType.build(value_type)], nested=True
            ),
        )
    return self._set_type(expression, value_type)


EXPRESSION_METADATA = {
    **EXPRESSION_METADATA,
    **{
        expr_type: {"returns": exp.DType.BIGINT}
        for expr_type in {
            exp.BitwiseAnd,
            exp.BitwiseNot,
            exp.BitwiseOr,
            exp.BitwiseXor,
            exp.Length,
            exp.Levenshtein,
            exp.StrPosition,
            exp.WidthBucket,
        }
    },
    **{
        expr_type: {"annotator": lambda self, e: self._annotate_by_args(e, "this")}
        for expr_type in {
            exp.ArrayDistinct,
            exp.ArrayFilter,
            exp.DateTrunc,
            exp.Reverse,
            exp.Round,
            exp.Sign,
            exp.TimestampTrunc,
        }
    },
    exp.ApproxQuantile: {"annotator": _annotate_approx_percentile},
    exp.CurrentTimestamp: {"returns": exp.DType.TIMESTAMPTZ},
    exp.ArrayExcept: {"annotator": _annotate_array_set_op},
    exp.ArrayIntersect: {"annotator": _annotate_array_set_op},
    exp.RegexpExtractAll: {"returns": exp.DataType.from_str("ARRAY<VARCHAR>")},
    exp.RegexpSplit: {"returns": exp.DataType.from_str("ARRAY<VARCHAR>")},
    exp.Split: {"returns": exp.DataType.from_str("ARRAY<VARCHAR>")},
    exp.Flatten: {
        "annotator": lambda self, e: self._set_type(
            e,
            seq_get(e.this.type.expressions, 0) if e.this.is_type(exp.DType.ARRAY) else None,
        )
    },
    exp.MapKeys: {
        "annotator": lambda self, e: self._set_type(
            e,
            exp.DataType(
                this=exp.DType.ARRAY, expressions=[e.this.type.expressions[0].copy()], nested=True
            )
            if e.this.is_type(exp.DType.MAP) and e.this.type.expressions
            else None,
        )
    },
    exp.Transform: {"annotator": annotate_array_transform},
    exp.Div: {"annotator": lambda self, e: self._annotate_div(e, coerce_integer_operands=True)},
    exp.Mod: {"annotator": lambda self, e: self._annotate_by_args(e, "this", "expression")},
    exp.Rand: {
        "annotator": lambda self, e: (
            self._annotate_by_args(e, "this") if e.this else self._set_type(e, exp.DType.DOUBLE)
        )
    },
    exp.MD5Digest: {"returns": exp.DType.VARBINARY},
}

from __future__ import annotations

import typing as t

from sqlglot import exp
from sqlglot.typing import (
    EXPRESSION_METADATA,
    _common_element_type,
    annotate_array_args,
    annotate_array_of,
    annotate_array_transform,
    element_type,
)

if t.TYPE_CHECKING:
    from sqlglot.optimizer.annotate_types import TypeAnnotator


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


def _annotate_concat(self: TypeAnnotator, expression: exp.Concat) -> exp.Expr:
    args = expression.expressions
    if any(arg.is_type(exp.DType.ARRAY) for arg in args):
        # Scalars are appended or prepended as elements, so they join the element type
        return annotate_array_of(
            self,
            expression,
            _common_element_type(
                self,
                (element_type(arg) if arg.is_type(exp.DType.ARRAY) else arg.type for arg in args),
            ),
        )
    if args and all(arg.is_type(*exp.DataType.BINARY_TYPES) for arg in args):
        return self._set_type(expression, exp.DType.VARBINARY)
    # CHAR concatenation returns CHAR, so VARCHAR needs at least one non-CHAR text argument
    if all(arg.is_type(*exp.DataType.TEXT_TYPES) for arg in args) and not all(
        arg.is_type(exp.DType.CHAR, exp.DType.NCHAR) for arg in args
    ):
        return self._set_type(expression, exp.DType.VARCHAR)
    return self._set_type(expression, exp.DType.UNKNOWN)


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
            exp.ArrayFilter,
            exp.DateTrunc,
            exp.Reverse,
            exp.Round,
            exp.Shuffle,
            exp.Sign,
            exp.TimestampTrunc,
        }
    },
    exp.ApproxQuantile: {"annotator": _annotate_approx_percentile},
    exp.CurrentTimestamp: {"returns": exp.DType.TIMESTAMPTZ},
    exp.Concat: {"annotator": _annotate_concat},
    **{
        expr_type: {"annotator": lambda self, e: annotate_array_args(self, e, e.iter_expressions())}
        for expr_type in (exp.ArrayExcept, exp.ArrayIntersect)
    },
    exp.RegexpExtractAll: {"returns": exp.DataType.from_str("ARRAY<VARCHAR>")},
    exp.RegexpSplit: {"returns": exp.DataType.from_str("ARRAY<VARCHAR>")},
    exp.Split: {"returns": exp.DataType.from_str("ARRAY<VARCHAR>")},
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

from __future__ import annotations

import typing as t

from sqlglot import exp
from sqlglot.helper import seq_get
from sqlglot.typing import (
    EXPRESSION_METADATA,
    annotate_array_args,
    annotate_array_of,
    annotate_array_transform,
    coerce_element_types,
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


def _array_depth(dtype: exp.DataType | exp.DType | None) -> int:
    depth = 0
    while isinstance(dtype, exp.DataType) and dtype.is_type(exp.DType.ARRAY):
        dtype = seq_get(dtype.expressions, 0)
        depth += 1
    return depth


def _annotate_concat(self: TypeAnnotator, expression: exp.Concat) -> exp.Expr:
    args = expression.expressions
    if any(arg.is_type(exp.DType.ARRAY) for arg in args):
        if any(arg.is_type(exp.DType.UNKNOWN) for arg in args):
            # An unknown argument may be an element or an array, so only the dimensions of the
            # deepest array argument are certain
            element: exp.DataType | exp.DType = exp.DType.UNKNOWN
            for _ in range(max(_array_depth(arg.type) for arg in args) - 1):
                element = exp.DataType(
                    this=exp.DType.ARRAY, expressions=[exp.DataType.build(element)], nested=True
                )
            return annotate_array_of(self, expression, element)
        if len(args) == 2:
            # The two-argument overloads append or prepend an element, which may be a shallower
            # array
            left, right = args
            depth = _array_depth(left.type) - _array_depth(right.type)
            if depth == 1:
                return annotate_array_of(
                    self,
                    expression,
                    coerce_element_types(self, element_type(left), right.type or exp.DType.UNKNOWN),
                )
            if depth == -1:
                return annotate_array_of(
                    self,
                    expression,
                    coerce_element_types(self, left.type or exp.DType.UNKNOWN, element_type(right)),
                )
        # Every overload with an array argument returns an array, even if an element is unknown
        return annotate_array_args(self, expression, args)
    if args and all(arg.is_type(*exp.DataType.BINARY_TYPES) for arg in args):
        return self._set_type(expression, exp.DType.VARBINARY)
    # Only the two-argument CHAR overload returns CHAR(x + y), the variadic one returns VARCHAR
    if len(args) == 2 and all(arg.is_type(exp.DType.CHAR) for arg in args):
        widths = [arg.type.find(exp.Literal) if arg.type else None for arg in args]
        if all(w and w.is_int for w in widths):
            width = sum(int(w.to_py()) for w in widths if w)
            return self._set_type(expression, exp.DataType.build(f"CHAR({width})"))
    return self._set_type(expression, exp.DType.VARCHAR)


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

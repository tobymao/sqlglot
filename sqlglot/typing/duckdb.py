from __future__ import annotations

import typing as t

from sqlglot import exp
from sqlglot.helper import seq_get
from sqlglot.typing import (
    EXPRESSION_METADATA,
    annotate_array_transform,
    annotate_int_as_double,
    annotate_signed_integer_literal,
)

if t.TYPE_CHECKING:
    from sqlglot.optimizer.annotate_types import TypeAnnotator


DATETIME_WITHOUT_TZ = {
    exp.DType.DATE,
    exp.DType.TIMESTAMP,
    exp.DType.TIMESTAMPNTZ,
    exp.DType.TIMESTAMP_S,
    exp.DType.TIMESTAMP_MS,
    exp.DType.TIMESTAMP_NS,
}


def _annotate_at_time_zone(self: TypeAnnotator, expression: exp.AtTimeZone) -> exp.Expr:
    this = expression.this

    if this.is_type(*DATETIME_WITHOUT_TZ):
        return self._set_type(expression, exp.DType.TIMESTAMPTZ)
    if this.is_type(exp.DType.TIMESTAMPTZ):
        return self._set_type(expression, exp.DType.TIMESTAMP)
    if this.is_type(exp.DType.TIMETZ):
        return self._set_type(expression, exp.DType.TIMETZ)

    return self._set_type(expression, exp.DType.UNKNOWN)


def _annotate_date_trunc(
    self: TypeAnnotator, expression: exp.DateTrunc | exp.TimestampTrunc
) -> exp.Expr:
    if expression.this.is_type(
        exp.DType.DATE,
        exp.DType.TIMESTAMP_S,
        exp.DType.TIMESTAMP_MS,
        exp.DType.TIMESTAMP_NS,
    ):
        return self._set_type(expression, exp.DType.TIMESTAMP)

    return self._set_type(expression, expression.this.type)


def _annotate_floor_ceil(self: TypeAnnotator, expression: exp.Expr) -> exp.Expr:
    if expression.this.is_type(exp.DType.DECIMAL):
        return self._set_type(expression, exp.DType.UNKNOWN)
    return annotate_int_as_double(self, expression)


# The types DuckDB converts these inputs to before APPROX_QUANTILE, as (one quantile, a list of them)
APPROX_QUANTILE_COERCIONS = {
    exp.DType.NULL: (exp.DType.BIGINT, exp.DType.BIGINT),
    exp.DType.TINYINT: (exp.DType.BIGINT, exp.DType.TINYINT),
    exp.DType.UTINYINT: (exp.DType.BIGINT, exp.DType.BIGINT),
    exp.DType.USMALLINT: (exp.DType.BIGINT, exp.DType.BIGINT),
    exp.DType.UINT: (exp.DType.BIGINT, exp.DType.BIGINT),
    exp.DType.UBIGINT: (exp.DType.INT128, exp.DType.INT128),
    exp.DType.UINT128: (exp.DType.DOUBLE, exp.DType.DOUBLE),
    exp.DType.BIGNUM: (exp.DType.DOUBLE, exp.DType.DOUBLE),
    exp.DType.FLOAT: (exp.DType.DOUBLE, exp.DType.FLOAT),
    exp.DType.TIMESTAMP_S: (exp.DType.TIMESTAMP_NS, exp.DType.TIMESTAMP),
    exp.DType.TIMESTAMP_MS: (exp.DType.TIMESTAMP_NS, exp.DType.TIMESTAMP),
    exp.DType.TIMESTAMP_NS: (exp.DType.TIMESTAMP_NS, exp.DType.TIMESTAMP),
}


def _annotate_approx_quantile(self: TypeAnnotator, expression: exp.ApproxQuantile) -> exp.Expr:
    this = expression.this
    quantile = expression.args["quantile"]
    if quantile.is_type(exp.DType.UNKNOWN):
        return self._set_type(expression, exp.DType.UNKNOWN)

    is_list = quantile.is_type(exp.DType.ARRAY)
    coercion = this.type and APPROX_QUANTILE_COERCIONS.get(this.type.this)
    if coercion:
        one, many = coercion
        # Before 2.0.1, one quantile of TIMESTAMP_S, TIMESTAMP_MS or TIMESTAMP_NS returns TIMESTAMP
        if one == exp.DType.TIMESTAMP_NS and self.dialect.version < (2, 0, 1):
            one = exp.DType.TIMESTAMP
        value_type = exp.DataType.build(many if is_list else one)
        if is_list:
            value_type = exp.DataType(this=exp.DType.ARRAY, expressions=[value_type], nested=True)
        return self._set_type(expression, value_type)

    # Other inputs keep their type, and a list of quantiles returns a list
    return self._annotate_by_args(expression, "this", array=is_list)


def _annotate_add_sub(self: TypeAnnotator, expression: exp.Add | exp.Sub) -> exp.Expr:
    self._annotate_binary(expression)
    left, right = expression.left, expression.right

    if isinstance(expression, exp.Add) and left.is_type(exp.DType.INTERVAL):
        left, right = right, left

    if right.is_type(exp.DType.INTERVAL):
        if left.is_type(*DATETIME_WITHOUT_TZ):
            self._set_type(expression, exp.DType.TIMESTAMP)
        elif left.is_type(exp.DType.TIME, exp.DType.TIMETZ, exp.DType.TIMESTAMPTZ):
            self._set_type(expression, left.type)

    return expression


def _annotate_dot(self: TypeAnnotator, expression: exp.Dot) -> exp.Expr:
    this = expression.this
    if isinstance(expression.expression, exp.Identifier):
        if this.is_type(exp.DType.MAP):
            return self._set_type(expression, seq_get(this.type.expressions, 1))
        if this.is_type(exp.DType.JSON, exp.DType.VARIANT):
            return self._set_type(expression, this.type)
    return self._annotate_dot(expression)


def _annotate_bracket(self: TypeAnnotator, expression: exp.Bracket) -> exp.Expr:
    this = expression.this
    index = expression.expressions[0]
    if this.is_type(exp.DType.JSON):
        if isinstance(index, exp.Slice):
            return self._set_type(expression, exp.DType.VARCHAR)
        if index.is_type(exp.DType.ARRAY):
            return self._annotate_by_args(expression, "this", array=True)
        return self._set_type(expression, this.type)
    if this.is_type(exp.DType.VARIANT):
        return self._set_type(expression, this.type)

    self._annotate_bracket(expression)
    if expression.args.get("returns_list_for_maps") and this.is_type(exp.DType.MAP):
        return self._annotate_by_args(expression, expression, array=True)
    return expression


def _annotate_div(self: TypeAnnotator, expression: exp.Div) -> exp.Expr:
    self._annotate_div(expression)
    if expression.is_type(exp.DType.DECIMAL):
        self._set_type(expression, exp.DType.DOUBLE)
    return expression


EXPRESSION_METADATA = {
    **EXPRESSION_METADATA,
    exp.Div: {"annotator": _annotate_div},
    **{
        expr_type: {"returns": exp.DType.BIGINT}
        for expr_type in {
            exp.BitLength,
            exp.DateDiff,
            exp.Day,
            exp.DayOfMonth,
            exp.DayOfWeek,
            exp.DayOfWeekIso,
            exp.DayOfYear,
            exp.Extract,
            exp.Hour,
            exp.Length,
            exp.Minute,
            exp.Month,
            exp.Quarter,
            exp.Second,
            exp.Week,
            exp.Year,
        }
    },
    **{
        expr_type: {"returns": exp.DType.INT128}
        for expr_type in {
            exp.CountIf,
            exp.Factorial,
        }
    },
    **{
        expr_type: {"returns": exp.DType.DOUBLE}
        for expr_type in {
            exp.Atan2,
            exp.JarowinklerSimilarity,
            exp.TimeToUnix,
        }
    },
    **{
        expr_type: {"returns": exp.DType.VARCHAR}
        for expr_type in {
            exp.Format,
            exp.Reverse,
            exp.Decode,
        }
    },
    **{
        expr_type: {"returns": exp.DType.VARBINARY}
        for expr_type in {
            exp.Encode,
            exp.Unhex,
        }
    },
    **{
        expr_type: {"annotator": _annotate_floor_ceil}
        for expr_type in {
            exp.Ceil,
            exp.Floor,
        }
    },
    **{
        expr_type: {"annotator": lambda self, e: self._annotate_by_args(e, "this")}
        for expr_type in {
            exp.ArrayFilter,
            exp.BitwiseAndAgg,
            exp.BitwiseOrAgg,
            exp.BitwiseXorAgg,
            exp.PercentileDisc,
            exp.Mode,
        }
    },
    exp.ApproxQuantile: {"annotator": _annotate_approx_quantile},
    exp.Add: {"annotator": _annotate_add_sub},
    exp.Bracket: {"annotator": _annotate_bracket},
    exp.Split: {"returns": exp.DataType.from_str("ARRAY<VARCHAR>")},
    exp.Transform: {"annotator": annotate_array_transform},
    exp.Dot: {"annotator": _annotate_dot},
    exp.Sub: {"annotator": _annotate_add_sub},
    exp.Literal: {"annotator": annotate_signed_integer_literal},
    exp.Neg: {"annotator": annotate_signed_integer_literal},
    exp.AtTimeZone: {"annotator": _annotate_at_time_zone},
    exp.DateBin: {"annotator": lambda self, e: self._annotate_by_args(e, "expression")},
    exp.DateTrunc: {"annotator": _annotate_date_trunc},
    exp.TimestampTrunc: {"annotator": _annotate_date_trunc},
    exp.Localtimestamp: {"returns": exp.DType.TIMESTAMP},
    exp.ToDays: {"returns": exp.DType.INTERVAL},
    exp.TimeFromParts: {"returns": exp.DType.TIME},
    exp.TimestampFromParts: {"returns": exp.DType.TIMESTAMP},
}

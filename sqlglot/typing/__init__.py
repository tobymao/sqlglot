from __future__ import annotations

import typing as t
from decimal import Decimal

from sqlglot import exp
from sqlglot.helper import seq_get, subclasses
from builtins import type as Type

if t.TYPE_CHECKING:
    from sqlglot.optimizer.annotate_types import TypeAnnotator

ExprMetadataType = dict[Type[exp.Expr], dict[str, t.Any]]


def annotate_signed_integer_literal(
    self: TypeAnnotator,
    expression: exp.Literal | exp.Neg,
    *,
    negated_operand: exp.Expr | None = None,
) -> exp.Expr:
    # Fold nested negations before checking the dialect's bounds. For example,
    # -9223372036854775808 fits in BIGINT and 9223372036854775808 exceeds its maximum.
    operand: exp.Expr = expression if negated_operand is None else negated_operand
    negated = negated_operand is not None
    while isinstance(operand, exp.Neg):
        negated = not negated
        operand = operand.this.unnest()
    if isinstance(operand, exp.Literal) and not operand.is_string:
        text = operand.this
        digits = text[1:] if text.startswith(("+", "-")) else text
        if digits.isdecimal():
            value = t.cast("int | Decimal", operand.to_py())
            if negated:
                # Decimal's unary minus can round very long integers across a type boundary.
                value = value.copy_negate() if isinstance(value, Decimal) else -value
            expression.meta["nonnull"] = True
            return self._set_type(expression, self.dialect.integer_type_for_value(value))

    if isinstance(expression, exp.Literal):
        return self._annotate_literal(expression)
    return self._annotate_unary(expression)


def annotate_negated_literal(
    self: TypeAnnotator, expression: exp.Neg, *promote_to_bigint: exp.DType
) -> exp.Expr:
    if isinstance(expression.this, exp.Literal):
        return annotate_signed_integer_literal(self, expression)
    self._annotate_unary(expression)
    if promote_to_bigint and expression.is_type(*promote_to_bigint):
        return self._set_type(expression, exp.DType.BIGINT)
    return expression


def element_type(
    expression: exp.Expr, dtype: exp.DType = exp.DType.ARRAY, index: int = 0
) -> exp.DataType | exp.DType:
    if expression.is_type(dtype) and expression.type:
        return seq_get(expression.type.expressions, index) or exp.DType.UNKNOWN
    return exp.DType.UNKNOWN


def _array_type(element: exp.DataType | exp.DType | None) -> exp.DataType:
    return exp.DataType(
        this=exp.DType.ARRAY,
        expressions=[exp.DataType.build(element or exp.DType.UNKNOWN, copy=True)],
        nested=True,
    )


def annotate_array_of(
    self: TypeAnnotator, expression: exp.Expr, element: exp.DataType | exp.DType | None
) -> exp.Expr:
    """Annotates an expression whose result is always an array."""
    return self._set_type(expression, _array_type(element))


def annotate_array_transform(
    self: TypeAnnotator, expression: exp.Expr, lambda_arg: str = "expression"
) -> exp.Expr:
    """Annotates an array of the values a lambda argument returns, e.g. for TRANSFORM."""
    func = expression.args.get(lambda_arg)
    return annotate_array_of(
        self, expression, func.this.type if isinstance(func, exp.Lambda) else None
    )


def coerce_element_types(
    self: TypeAnnotator,
    type1: exp.DataType | exp.DType,
    type2: exp.DataType | exp.DType,
) -> exp.DataType | exp.DType:
    """
    Returns the common type of two array elements, or UNKNOWN when it isn't certain, such as
    for parameterized types that differ or scalar types neither of which coerces into the other.
    """
    type1 = exp.DataType.build(type1)
    type2 = exp.DataType.build(type2)
    if type1 == type2 or type2.this == exp.DType.NULL:
        return type1
    if type1.this == exp.DType.NULL:
        return type2
    if type1.is_type(exp.DType.ARRAY) and type2.is_type(exp.DType.ARRAY):
        return _array_type(
            coerce_element_types(
                self,
                seq_get(type1.expressions, 0) or exp.DType.UNKNOWN,
                seq_get(type2.expressions, 0) or exp.DType.UNKNOWN,
            )
        )
    if type1.expressions or type2.expressions:
        return exp.DType.UNKNOWN
    if type2.this in self.coerces_to.get(type1.this, ()):
        return type2
    if type1.this in self.coerces_to.get(type2.this, ()):
        return type1
    return exp.DType.UNKNOWN


def _common_element_type(
    self: TypeAnnotator, types: t.Iterable[exp.DataType | exp.DType | None]
) -> exp.DataType | exp.DType | None:
    common: exp.DataType | exp.DType | None = None
    for dtype in types:
        dtype = dtype or exp.DType.UNKNOWN
        common = dtype if common is None else coerce_element_types(self, common, dtype)
    return common


def annotate_array_args(
    self: TypeAnnotator, expression: exp.Expr, args: t.Iterable[exp.Expr]
) -> exp.Expr:
    """Annotates an expression as an ARRAY of the common element type of its array args."""
    return annotate_array_of(
        self, expression, _common_element_type(self, (element_type(arg) for arg in args))
    )


def _annotate_array_with_value(
    self: TypeAnnotator, expression: exp.ArrayAppend | exp.ArrayPrepend | exp.ArrayRemove
) -> exp.Expr:
    # Engines coerce the elements and the added or removed value to a common type
    element = coerce_element_types(
        self, element_type(expression.this), expression.expression.type or exp.DType.UNKNOWN
    )
    return annotate_array_of(self, expression, element)


def _annotate_array(self: TypeAnnotator, expression: exp.Array) -> exp.Expr:
    elements = expression.expressions
    if len(elements) > 1 and all(e.is_type(exp.DType.ARRAY) for e in elements):
        # Nested arrays coerce their elements to a common type
        return annotate_array_of(
            self, expression, _common_element_type(self, (e.type for e in elements))
        )
    return self._annotate_by_args(expression, "expressions", array=True)


def _annotate_flatten(self: TypeAnnotator, expression: exp.Flatten) -> exp.Expr:
    inner = element_type(expression.this)
    element = (
        seq_get(inner.expressions, 0)
        if isinstance(inner, exp.DataType) and inner.is_type(exp.DType.ARRAY)
        else None
    )
    return annotate_array_of(self, expression, element)


def annotate_binary_concat(self: TypeAnnotator, expression: exp.Concat | exp.DPipe) -> exp.Expr:
    # Binary concatenation requires all operands to be binary, so one known operand suffices.
    binary = any(arg.is_type(*exp.DataType.BINARY_TYPES) for arg in expression.iter_expressions())
    return self._set_type(expression, exp.DType.BINARY if binary else exp.DType.VARCHAR)


def annotate_by_numeric_arg(self: TypeAnnotator, expression: exp.Expr) -> exp.Expr:
    """
    Annotates math functions (e.g. FLOOR) that preserve numeric and unknown types, and return INT
    otherwise.

    Assumes `this` is set, which holds for valid ASTs because it's a required argument.
    """
    this: exp.Expr = expression.this

    self._set_type(
        expression,
        this.type
        if this.is_type(exp.DType.UNKNOWN, *exp.DataType.NUMERIC_TYPES)
        else exp.DType.INT,
    )
    return expression


def annotate_int_as_double(self: TypeAnnotator, expression: exp.Expr) -> exp.Expr:
    """
    Annotates math functions (e.g. FLOOR) that return DOUBLE for integers and strings, and the input
    type otherwise.

    Assumes `this` is set, which holds for valid ASTs because it's a required argument.
    """
    this: exp.Expr = expression.this

    self._set_type(
        expression,
        exp.DType.DOUBLE
        if this.is_type(*exp.DataType.INTEGER_TYPES, *exp.DataType.TEXT_TYPES)
        else this.type,
    )
    return expression


TIMESTAMP_EXPRESSIONS = {
    exp.CurrentTimestamp,
    exp.StrToTime,
    exp.TimeStrToTime,
    exp.TimestampAdd,
    exp.TimestampSub,
    exp.UnixToTime,
}

EXPRESSION_METADATA: ExprMetadataType = {
    **{
        expr_type: {"annotator": lambda self, e: self._annotate_binary(e)}
        for expr_type in subclasses(exp.__name__, exp.Binary)
    },
    **{
        expr_type: {"annotator": lambda self, e: self._annotate_unary(e)}
        for expr_type in subclasses(
            exp.__name__,
            (
                exp.Unary,
                exp.Alias,
                exp.IgnoreNulls,
                exp.RespectNulls,
                exp.FormatPhrase,
                exp.TeradataTitle,
            ),
        )
    },
    **{
        expr_type: {"returns": exp.DType.BIGINT}
        for expr_type in {
            exp.ApproxDistinct,
            exp.ArraySize,
            exp.CountIf,
            exp.DenseRank,
            exp.Int64,
            exp.Ntile,
            exp.Rank,
            exp.RowNumber,
            exp.UnixSeconds,
            exp.UnixMicros,
            exp.UnixMillis,
        }
    },
    **{
        expr_type: {"returns": exp.DType.BINARY}
        for expr_type in {
            exp.FromBase32,
            exp.FromBase64,
        }
    },
    **{
        expr_type: {"returns": exp.DType.BOOLEAN}
        for expr_type in {
            exp.All,
            exp.Any,
            exp.Between,
            exp.Boolean,
            exp.Contains,
            exp.EndsWith,
            exp.Exists,
            exp.In,
            exp.IsArray,
            exp.IsInf,
            exp.IsNan,
            exp.LogicalAnd,
            exp.LogicalOr,
            exp.StartsWith,
        }
    },
    **{
        expr_type: {"returns": exp.DType.DATE}
        for expr_type in {
            exp.CurrentDate,
            exp.Date,
            exp.DateFromParts,
            exp.DateStrToDate,
            exp.DiToDate,
            exp.LastDay,
            exp.StrToDate,
            exp.TimeStrToDate,
            exp.TsOrDsToDate,
        }
    },
    **{
        expr_type: {"returns": exp.DType.DATETIME}
        for expr_type in {
            exp.CurrentDatetime,
            exp.Datetime,
            exp.DatetimeAdd,
            exp.DatetimeSub,
            exp.TsOrDsToDatetime,
        }
    },
    **{
        expr_type: {"returns": exp.DType.DOUBLE}
        for expr_type in {
            exp.Asin,
            exp.Asinh,
            exp.Acos,
            exp.CovarPop,
            exp.CovarSamp,
            exp.Acosh,
            exp.ApproxQuantile,
            exp.Atan,
            exp.Atanh,
            exp.Avg,
            exp.Cbrt,
            exp.Cos,
            exp.Cosh,
            exp.Cot,
            exp.Degrees,
            exp.Exp,
            exp.Kurtosis,
            exp.Ln,
            exp.Log,
            exp.Pi,
            exp.Pow,
            exp.PercentileCont,
            exp.Quantile,
            exp.Radians,
            exp.Round,
            exp.SafeDivide,
            exp.Sin,
            exp.Sinh,
            exp.Sqrt,
            exp.Stddev,
            exp.StddevPop,
            exp.StddevSamp,
            exp.Rand,
            exp.Tan,
            exp.Tanh,
            exp.ToDouble,
            exp.CumeDist,
            exp.PercentRank,
            exp.Variance,
            exp.VariancePop,
            exp.Skewness,
        }
    },
    **{
        expr_type: {"returns": exp.DType.INT}
        for expr_type in {
            exp.Ascii,
            exp.BitLength,
            exp.DatetimeDiff,
            exp.DayOfMonth,
            exp.DayOfWeek,
            exp.DayOfYear,
            exp.Getbit,
            exp.Hour,
            exp.TimestampDiff,
            exp.TimeDiff,
            exp.Unicode,
            exp.DateToDi,
            exp.Levenshtein,
            exp.Length,
            exp.Sign,
            exp.StrPosition,
            exp.TsOrDiToDi,
            exp.Quarter,
            exp.UnixDate,
        }
    },
    **{
        expr_type: {"returns": exp.DType.INTERVAL}
        for expr_type in {
            exp.Interval,
            exp.JustifyDays,
            exp.JustifyHours,
            exp.JustifyInterval,
            exp.MakeInterval,
        }
    },
    **{
        expr_type: {"returns": exp.DType.JSON}
        for expr_type in {
            exp.ParseJSON,
        }
    },
    **{
        expr_type: {"returns": exp.DType.TIME}
        for expr_type in {
            exp.CurrentTime,
            exp.Localtime,
            exp.Time,
            exp.TimeAdd,
            exp.TimeSub,
        }
    },
    **{
        expr_type: {"returns": exp.DType.TIMESTAMPLTZ}
        for expr_type in {
            exp.TimestampLtzFromParts,
        }
    },
    **{
        expr_type: {"returns": exp.DType.TIMESTAMPTZ}
        for expr_type in {
            exp.CurrentTimestampLTZ,
            exp.TimestampTzFromParts,
        }
    },
    **{expr_type: {"returns": exp.DType.TIMESTAMP} for expr_type in TIMESTAMP_EXPRESSIONS},
    **{
        expr_type: {"returns": exp.DType.TINYINT}
        for expr_type in {
            exp.Day,
            exp.DayOfWeekIso,
            exp.Month,
            exp.Week,
            exp.WeekOfYear,
            exp.Year,
            exp.YearOfWeek,
            exp.YearOfWeekIso,
        }
    },
    **{
        expr_type: {"returns": exp.DType.VARCHAR}
        for expr_type in {
            exp.ArrayToString,
            exp.Concat,
            exp.ConcatWs,
            exp.Chr,
            exp.CurrentCatalog,
            exp.CurrentPath,
            exp.CurrentRole,
            exp.CurrentSchema,
            exp.CurrentVersion,
            exp.CurrentUser,
            exp.Dayname,
            exp.DateToDateStr,
            exp.DPipe,
            exp.GroupConcat,
            exp.Initcap,
            exp.Lower,
            exp.MD5,
            exp.Monthname,
            exp.RawString,
            exp.Repeat,
            exp.SHA,
            exp.SHA2,
            exp.SessionUser,
            exp.Space,
            exp.String,
            exp.Substring,
            exp.TimeToStr,
            exp.TimeToTimeStr,
            exp.Trim,
            exp.ToBase32,
            exp.ToBase64,
            exp.ToChar,
            exp.Translate,
            exp.TsOrDsToDateStr,
            exp.Typeof,
            exp.UnixToStr,
            exp.UnixToTimeStr,
            exp.Upper,
        }
    },
    **{
        expr_type: {"returns": exp.DType.VARIANT}
        for expr_type in {
            exp.ToVariant,
        }
    },
    **{
        expr_type: {"annotator": annotate_by_numeric_arg}
        for expr_type in {
            exp.Ceil,
            exp.Floor,
        }
    },
    **{
        expr_type: {"annotator": lambda self, e: self._annotate_by_args(e, "this")}
        for expr_type in {
            exp.Abs,
            exp.AnyValue,
            exp.ArrayConcatAgg,
            exp.ArrayReverse,
            exp.ArraySlice,
            exp.Filter,
            exp.FirstValue,
            exp.HavingMax,
            exp.LastValue,
            exp.Limit,
            exp.NthValue,
            exp.Order,
            exp.ArraySort,
            exp.Window,
        }
    },
    **{
        expr_type: {"annotator": lambda self, e: self._annotate_by_args(e, "this", "expressions")}
        for expr_type in {
            exp.ArrayConcat,
            exp.Coalesce,
            exp.Greatest,
            exp.Least,
        }
    },
    **{
        expr_type: {
            "annotator": lambda self, e: self._annotate_by_args(
                e, "this", "expressions", array=e.args.get("count") is not None
            )
        }
        for expr_type in {exp.Max, exp.Min}
    },
    **{
        expr_type: {"annotator": lambda self, e: self._annotate_by_array_element(e)}
        for expr_type in {
            exp.ArrayFirst,
            exp.ArrayLast,
        }
    },
    exp.Anonymous: {"annotator": lambda self, e: self._set_type(e, self.schema.get_udf_type(e))},
    **{
        expr_type: {"annotator": lambda self, e: self._annotate_timeunit(e)}
        for expr_type in {
            exp.DateAdd,
            exp.DateSub,
            exp.DateTrunc,
        }
    },
    **{
        expr_type: {"annotator": lambda self, e: self._set_type(e, e.args["to"])}
        for expr_type in {
            exp.Cast,
            exp.TeradataConversion,
            exp.TryCast,
        }
    },
    **{
        expr_type: {"annotator": lambda self, e: self._annotate_map(e)}
        for expr_type in {
            exp.Map,
            exp.VarMap,
        }
    },
    exp.Array: {"annotator": _annotate_array},
    exp.ArrayAgg: {"annotator": lambda self, e: self._annotate_by_args(e, "this", array=True)},
    exp.ArrayAppend: {"annotator": _annotate_array_with_value},
    exp.ArrayDistinct: {
        "annotator": lambda self, e: annotate_array_of(self, e, element_type(e.this))
    },
    exp.ArrayPrepend: {"annotator": _annotate_array_with_value},
    exp.ArrayRemove: {"annotator": _annotate_array_with_value},
    exp.ArrayUnion: {
        "annotator": lambda self, e: annotate_array_args(self, e, (e.this, e.expression))
    },
    exp.ArrayUniqueAgg: {"annotator": lambda self, e: annotate_array_of(self, e, e.this.type)},
    exp.Flatten: {"annotator": _annotate_flatten},
    exp.MapKeys: {
        "annotator": lambda self, e: annotate_array_of(self, e, element_type(e.this, exp.DType.MAP))
    },
    exp.MapValues: {
        "annotator": lambda self, e: annotate_array_of(
            self, e, element_type(e.this, exp.DType.MAP, 1)
        )
    },
    exp.ZipWith: {"annotator": lambda self, e: annotate_array_transform(self, e, "function")},
    exp.Bracket: {"annotator": lambda self, e: self._annotate_bracket(e)},
    exp.Case: {
        "annotator": lambda self, e: self._annotate_by_args(
            e, *[if_expr.args["true"] for if_expr in e.args["ifs"]], "default"
        )
    },
    exp.Count: {
        "annotator": lambda self, e: self._set_type(
            e, exp.DType.BIGINT if e.args.get("big_int") else exp.DType.INT
        )
    },
    exp.DateDiff: {
        "annotator": lambda self, e: self._set_type(
            e, exp.DType.BIGINT if e.args.get("big_int") else exp.DType.INT
        )
    },
    exp.DataType: {"annotator": lambda _, e: e},
    exp.Div: {"annotator": lambda self, e: self._annotate_div(e)},
    exp.Distinct: {"annotator": lambda self, e: self._annotate_by_args(e, "expressions")},
    exp.Dot: {"annotator": lambda self, e: self._annotate_dot(e)},
    exp.Explode: {"annotator": lambda self, e: self._annotate_explode(e)},
    exp.Extract: {"annotator": lambda self, e: self._annotate_extract(e)},
    exp.HexString: {"annotator": lambda self, e: self._set_type(e, e.literal_type)},
    exp.GenerateSeries: {
        "annotator": lambda self, e: self._annotate_by_args(e, "start", "end", "step", array=True)
    },
    exp.GenerateDateArray: {
        "annotator": lambda self, e: self._set_type(e, exp.DataType.from_str("ARRAY<DATE>"))
    },
    exp.GenerateTimestampArray: {
        "annotator": lambda self, e: self._set_type(e, exp.DataType.from_str("ARRAY<TIMESTAMP>"))
    },
    exp.If: {"annotator": lambda self, e: self._annotate_by_args(e, "true", "false")},
    exp.Lag: {"annotator": lambda self, e: self._annotate_by_args(e, "this", "default")},
    exp.Lead: {"annotator": lambda self, e: self._annotate_by_args(e, "this", "default")},
    exp.Literal: {"annotator": lambda self, e: self._annotate_literal(e)},
    exp.Null: {"returns": exp.DType.NULL},
    exp.Nullif: {"annotator": lambda self, e: self._annotate_by_args(e, "this", "expression")},
    exp.PropertyEQ: {"annotator": lambda self, e: self._annotate_by_args(e, "expression")},
    exp.Struct: {"annotator": lambda self, e: self._annotate_struct(e)},
    exp.Sum: {
        "annotator": lambda self, e: self._annotate_by_args(e, "this", "expressions", promote=True)
    },
    exp.Timestamp: {
        "annotator": lambda self, e: self._set_type(
            e,
            exp.DType.TIMESTAMPTZ if e.args.get("with_tz") else exp.DType.TIMESTAMP,
        )
    },
    exp.ToMap: {"annotator": lambda self, e: self._annotate_to_map(e)},
    exp.Unnest: {"annotator": lambda self, e: self._annotate_unnest(e)},
    exp.WithinGroup: {"annotator": lambda self, e: self._annotate_within_group(e)},
    exp.Subquery: {"annotator": lambda self, e: self._annotate_subquery(e)},
}

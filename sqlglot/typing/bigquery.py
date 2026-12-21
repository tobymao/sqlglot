from __future__ import annotations

import typing as t

from sqlglot import exp
from sqlglot.typing import (
    EXPRESSION_METADATA,
    TIMESTAMP_EXPRESSIONS,
    annotate_binary_concat,
    annotate_int_as_double,
)

if t.TYPE_CHECKING:
    from sqlglot.optimizer.annotate_types import TypeAnnotator


# DATE_ADD / DATE_SUB / *_TRUNC return the type of their first argument. BigQuery
# implicitly casts a string literal first arg to the function's own temporal type,
# so map each to that type (e.g. DATE_ADD('2020-01-01', ...) -> DATE,
# TIMESTAMP_TRUNC('...') -> TIMESTAMP).
_DateFunc = t.Union[
    exp.DateAdd,
    exp.DateSub,
    exp.DateTrunc,
    exp.DatetimeTrunc,
    exp.TimestampTrunc,
]

_DATE_FUNC_LITERAL_TYPE: dict[type[_DateFunc], exp.DType] = {
    exp.DateAdd: exp.DType.DATE,
    exp.DateSub: exp.DType.DATE,
    exp.DateTrunc: exp.DType.DATE,
    exp.DatetimeTrunc: exp.DType.DATETIME,
    exp.TimestampTrunc: exp.DType.TIMESTAMPTZ,
}


def _annotate_date_func(self: TypeAnnotator, expression: _DateFunc) -> exp.Expr:
    """Annotate DATE_ADD / DATE_SUB / *_TRUNC, which return their first arg's type.

    A typed first argument keeps its exact type (e.g. DATE_ADD(DATETIME, ...) ->
    DATETIME). For a string literal first argument, BigQuery implicitly casts it to
    the function's own temporal type, so the result is that type (e.g.
    DATE_ADD('2020-01-01', INTERVAL 1 DAY) -> DATE).
    """
    this = expression.this

    # BigQuery rejects expressions like DATE_ADD(c, ...); it requires the first argument to be a literal
    if isinstance(this, exp.Literal) and this.is_string:
        return self._set_type(expression, _DATE_FUNC_LITERAL_TYPE[type(expression)])

    return self._annotate_by_args(expression, "this")


def _annotate_datetime_or_timestamp_add(
    self: TypeAnnotator,
    expression: exp.DatetimeAdd | exp.DatetimeSub | exp.TimestampAdd | exp.TimestampSub,
) -> exp.Expr:
    """Annotate DATETIME_ADD / DATETIME_SUB / TIMESTAMP_ADD / TIMESTAMP_SUB.

    BigQuery TIMESTAMP inputs return TIMESTAMP (SQLGlot TIMESTAMPTZ). DATE and DATETIME
    inputs return DATETIME (SQLGlot TIMESTAMP). A string literal gets the function's own type.
    """
    this = expression.this
    if this.is_type(exp.DType.TIMESTAMPTZ):
        return self._set_type(expression, exp.DType.TIMESTAMPTZ)
    if this.is_type(exp.DType.DATE, exp.DType.DATETIME, exp.DType.TIMESTAMP):
        return self._set_type(expression, exp.DType.TIMESTAMP)
    if isinstance(expression, (exp.TimestampAdd, exp.TimestampSub)):
        return self._set_type(expression, exp.DType.TIMESTAMPTZ)
    return self._set_type(expression, exp.DType.TIMESTAMP)


def _annotate_int_pair_as_double(
    self: TypeAnnotator, expression: exp.SafeDivide | exp.Pow
) -> exp.Expr:
    """
    Shared by SAFE_DIVIDE and POW/POWER: both promote INT64/INT64 to FLOAT64,
    otherwise follow normal numeric coercion.

    +------------+------------+------------+-------------+---------+
    | INPUT      | INT64      | NUMERIC    | BIGNUMERIC  | FLOAT64 |
    +------------+------------+------------+-------------+---------+
    | INT64      | FLOAT64    | NUMERIC    | BIGNUMERIC  | FLOAT64 |
    | NUMERIC    | NUMERIC    | NUMERIC    | BIGNUMERIC  | FLOAT64 |
    | BIGNUMERIC | BIGNUMERIC | BIGNUMERIC | BIGNUMERIC  | FLOAT64 |
    | FLOAT64    | FLOAT64    | FLOAT64    | FLOAT64     | FLOAT64 |
    +------------+------------+------------+-------------+---------+

    NULL operands coerce the same way INT64 does, since BigQuery treats a bare NULL
    argument as an unresolved integer-family type for this promotion.
    """
    _annotate_by_args_with_coerce(self, expression)

    if expression.is_type(exp.DType.NULL, *exp.DataType.INTEGER_TYPES):
        self._set_type(expression, exp.DType.DOUBLE)

    return expression


def _annotate_by_args_with_coerce(self: TypeAnnotator, expression: exp.Expr) -> exp.Expr:
    """
    +------------+------------+------------+-------------+---------+
    | INPUT      | INT64      | NUMERIC    | BIGNUMERIC  | FLOAT64 |
    +------------+------------+------------+-------------+---------+
    | INT64      | INT64      | NUMERIC    | BIGNUMERIC  | FLOAT64 |
    | NUMERIC    | NUMERIC    | NUMERIC    | BIGNUMERIC  | FLOAT64 |
    | BIGNUMERIC | BIGNUMERIC | BIGNUMERIC | BIGNUMERIC  | FLOAT64 |
    | FLOAT64    | FLOAT64    | FLOAT64    | FLOAT64     | FLOAT64 |
    +------------+------------+------------+-------------+---------+
    """
    other = expression.expression
    self._set_type(
        expression,
        self._maybe_coerce(expression.this.type, other.type) if other else exp.DType.UNKNOWN,
    )
    return expression


def _annotate_by_args_approx_top(self: TypeAnnotator, expression: exp.ApproxTopK) -> exp.ApproxTopK:
    if not expression.this.type or expression.this.is_type(exp.DType.UNKNOWN):
        self._set_type(expression, exp.DType.UNKNOWN)
        return expression

    struct_type = exp.DataType(
        this=exp.DType.STRUCT,
        expressions=[expression.this.type, exp.DataType(this=exp.DType.BIGINT)],
        nested=True,
    )
    self._set_type(
        expression,
        exp.DataType(this=exp.DType.ARRAY, expressions=[struct_type], nested=True),
    )

    return expression


def _annotate_concat(self: TypeAnnotator, expression: exp.Concat) -> exp.Concat:
    annotated = self._annotate_by_args(expression, "expressions")

    # Args must be BYTES or types that can be cast to STRING, return type is either BYTES or STRING
    # https://cloud.google.com/bigquery/docs/reference/standard-sql/string_functions#concat
    if not annotated.is_type(exp.DType.BINARY, exp.DType.UNKNOWN):
        self._set_type(annotated, exp.DType.VARCHAR)

    return annotated


def _all_struct_kind(node: exp.Expr) -> bool:
    # True only if every leaf SELECT of this (possibly nested) UNION is SELECT AS STRUCT.
    # Iterative, not recursive, since a long UNION chain can exceed the recursion limit.
    stack = [node]
    while stack:
        n = stack.pop()
        if isinstance(n, exp.SetOperation):
            stack.append(n.this.unnest())
            stack.append(n.expression.unnest())
        elif not (isinstance(n, exp.Select) and n.args.get("kind") == "STRUCT"):
            return False

    return True


def _annotate_array(self: TypeAnnotator, expression: exp.Array) -> exp.Array:
    array_args = expression.expressions

    # BigQuery behaves as follows:
    #
    # SELECT t, TYPEOF(t) FROM (SELECT 'foo') AS t            -- foo, STRUCT<STRING>
    # SELECT ARRAY(SELECT 'foo'), TYPEOF(ARRAY(SELECT 'foo')) -- foo, ARRAY<STRING>
    # ARRAY(SELECT ... UNION ALL SELECT ...)                  -- ARRAY<type from coerced projections>
    # ARRAY(SELECT AS STRUCT 1 AS a, 'b' AS b)                -- ARRAY<STRUCT<INT64, STRING>>
    if len(array_args) == 1:
        unnested = array_args[0].unnest()
        projection_type: exp.DataType | exp.DType | None = None

        # Handle ARRAY(SELECT ...) - single SELECT query
        if isinstance(unnested, exp.Select):
            query_type = unnested.meta_get("query_type")

            if query_type and query_type.is_type(exp.DType.STRUCT):
                query_exprs = query_type.expressions

                col_defs = [
                    e
                    for e in query_exprs
                    if isinstance(e, exp.ColumnDef)
                    and not (e.kind and e.kind.is_type(exp.DType.UNKNOWN))
                ]

                if len(col_defs) == len(query_exprs):
                    if unnested.args.get("kind") == "STRUCT":
                        # ARRAY(SELECT AS STRUCT ...) -> ARRAY<STRUCT<col1, col2, ...>>
                        projection_type = query_type
                    elif len(col_defs) == 1 and (col_type := col_defs[0].kind):
                        # ARRAY(SELECT col FROM ...) -> ARRAY<col_type>
                        projection_type = col_type

        # Handle ARRAY(SELECT ... UNION ALL SELECT ...) - set operations
        elif isinstance(unnested, exp.SetOperation):
            col_types = self._get_setop_column_types(unnested)

            if col_types and _all_struct_kind(unnested):
                # Each branch's row is itself the struct value, not N separate columns
                field_types = [(name, exp.DataType.build(kind)) for name, kind in col_types]

                if not any(kind.is_type(exp.DType.UNKNOWN) for _, kind in field_types):
                    projection_type = exp.DataType(
                        this=exp.DType.STRUCT,
                        expressions=[
                            exp.ColumnDef(this=exp.to_identifier(name), kind=kind)
                            for name, kind in field_types
                        ],
                        nested=True,
                    )
            # For ARRAY constructor, there should only be one projection
            # https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/array_functions#array
            elif len(col_types) == 1:
                projection_type = col_types[0][1]

        # If we successfully determine a projection type and it's not UNKNOWN, wrap it in ARRAY
        if projection_type and not (
            (
                isinstance(projection_type, exp.DataType)
                and projection_type.is_type(exp.DType.UNKNOWN)
            )
            or projection_type == exp.DType.UNKNOWN
        ):
            element_type = (
                projection_type.copy()
                if isinstance(projection_type, exp.DataType)
                else exp.DataType(this=projection_type)
            )
            array_type = exp.DataType(
                this=exp.DType.ARRAY,
                expressions=[element_type],
                nested=True,
            )
            self._set_type(expression, array_type)
            return expression

    # BigQuery inherits field names from the first STRUCT in a literal array
    first_type = array_args[0].type if array_args else None
    if first_type and first_type.is_type(exp.DType.STRUCT) and first_type.expressions:
        self._set_type(
            expression,
            exp.DataType(this=exp.DType.ARRAY, expressions=[first_type.copy()], nested=True),
        )
        return expression

    return self._annotate_by_args(expression, "expressions", array=True)


EXPRESSION_METADATA = {
    **EXPRESSION_METADATA,
    **{
        expr_type: {"annotator": annotate_int_as_double}
        for expr_type in {
            exp.Avg,
            exp.Ceil,
            exp.Exp,
            exp.Floor,
            exp.Ln,
            exp.Log,
            exp.Round,
            exp.Sqrt,
            exp.Trunc,
        }
    },
    **{
        expr_type: {"annotator": lambda self, e: self._annotate_by_args(e, "this")}
        for expr_type in {
            exp.ArgMax,
            exp.ArgMin,
            exp.GroupConcat,
            exp.IgnoreNulls,
            exp.JSONExtract,
            exp.Left,
            exp.Lower,
            exp.NetFunc,
            exp.Pad,
            exp.PercentileDisc,
            exp.RegexpExtract,
            exp.RegexpReplace,
            exp.Repeat,
            exp.Replace,
            exp.RespectNulls,
            exp.Reverse,
            exp.Right,
            exp.SafeFunc,
            exp.SafeNegate,
            exp.Sign,
            exp.Substring,
            exp.Translate,
            exp.Trim,
            exp.Upper,
        }
    },
    **{
        expr_type: {"annotator": lambda self, e: _annotate_date_func(self, e)}
        for expr_type in _DATE_FUNC_LITERAL_TYPE
    },
    **{
        expr_type: {"returns": exp.DType.BIGINT}
        for expr_type in {
            exp.BitwiseAndAgg,
            exp.BitwiseCount,
            exp.BitwiseOrAgg,
            exp.BitwiseXorAgg,
            exp.ByteLength,
            exp.FarmFingerprint,
            exp.Grouping,
            exp.LaxInt64,
            exp.Length,
            exp.RangeBucket,
            exp.RegexpInstr,
            exp.UnixDate,
        }
    },
    **{
        expr_type: {"returns": exp.DType.BINARY}
        for expr_type in {
            exp.ByteString,
            exp.CodePointsToBytes,
            exp.MD5Digest,
            exp.SHA,
            exp.SHA2,
            exp.SHA1Digest,
            exp.SHA2Digest,
            exp.Unhex,
        }
    },
    **{
        expr_type: {"returns": exp.DType.BOOLEAN}
        for expr_type in {
            exp.JSONBool,
            exp.LaxBool,
        }
    },
    **{
        expr_type: {"returns": exp.DType.DATETIME}
        for expr_type in {
            exp.ParseDatetime,
            exp.TimestampFromParts,
        }
    },
    **{
        expr_type: {"returns": exp.DType.DOUBLE}
        for expr_type in {
            exp.Atan2,
            exp.Corr,
            exp.CosineDistance,
            exp.Coth,
            exp.Csc,
            exp.Csch,
            exp.EuclideanDistance,
            exp.Float64,
            exp.IeeeDivide,
            exp.LaxFloat64,
            exp.Sec,
            exp.Sech,
            exp.StX,
            exp.StY,
        }
    },
    **{
        expr_type: {"returns": exp.DType.GEOGRAPHY}
        for expr_type in {
            exp.StGeogPoint,
            exp.StGeogFromGeoJson,
        }
    },
    **{
        expr_type: {"returns": exp.DType.JSON}
        for expr_type in {
            exp.JSONArray,
            exp.JSONArrayAppend,
            exp.JSONArrayInsert,
            exp.JSONObject,
            exp.JSONRemove,
            exp.JSONSet,
            exp.JSONStripNulls,
        }
    },
    **{
        expr_type: {"returns": exp.DType.TIME}
        for expr_type in {
            exp.ParseTime,
            exp.TimeFromParts,
            exp.TimeTrunc,
            exp.TsOrDsToTime,
        }
    },
    **{
        expr_type: {"returns": exp.DType.VARCHAR}
        for expr_type in {
            exp.CodePointsToString,
            exp.Format,
            exp.Host,
            exp.JSONExtractScalar,
            exp.JSONType,
            exp.LaxString,
            exp.LowerHex,
            exp.Normalize,
            exp.RegDomain,
            exp.SafeConvertBytesToString,
            exp.Soundex,
            exp.Uuid,
        }
    },
    **{
        expr_type: {"annotator": lambda self, e: _annotate_by_args_with_coerce(self, e)}
        for expr_type in {
            exp.PercentileCont,
            exp.SafeAdd,
            exp.SafeDivide,
            exp.SafeMultiply,
            exp.SafeSubtract,
        }
    },
    **{
        expr_type: {"annotator": lambda self, e: self._annotate_by_args(e, "this", array=True)}
        for expr_type in {
            exp.ApproxQuantiles,
            exp.JSONExtractArray,
            exp.RegexpExtractAll,
            exp.Split,
        }
    },
    **{expr_type: {"returns": exp.DType.TIMESTAMPTZ} for expr_type in TIMESTAMP_EXPRESSIONS},
    **{
        expr_type: {"annotator": _annotate_datetime_or_timestamp_add}
        for expr_type in (exp.DatetimeAdd, exp.DatetimeSub, exp.TimestampAdd, exp.TimestampSub)
    },
    exp.ApproxTopK: {"annotator": lambda self, e: _annotate_by_args_approx_top(self, e)},
    exp.ApproxTopSum: {"annotator": lambda self, e: _annotate_by_args_approx_top(self, e)},
    exp.Array: {"annotator": _annotate_array},
    exp.Bracket: {
        "annotator": lambda self, e: (
            self._set_type(e, e.this.type)
            if e.this.is_type(exp.DType.JSON)
            else self._annotate_bracket(e)
        )
    },
    exp.Concat: {"annotator": _annotate_concat},
    exp.DPipe: {"annotator": annotate_binary_concat},
    exp.DateFromUnixDate: {"returns": exp.DType.DATE},
    exp.Dot: {
        "annotator": lambda self, e: (
            self._set_type(e, e.this.type)
            if e.this.is_type(exp.DType.JSON) and isinstance(e.expression, exp.Identifier)
            else self._annotate_dot(e)
        )
    },
    exp.GenerateTimestampArray: {
        "annotator": lambda self, e: self._set_type(
            e, exp.DataType.from_str("ARRAY<TIMESTAMP>", dialect="bigquery")
        )
    },
    exp.JSONFormat: {
        "annotator": lambda self, e: self._set_type(
            e, exp.DType.JSON if e.args.get("to_json") else exp.DType.VARCHAR
        )
    },
    exp.JSONKeysAtDepth: {
        "annotator": lambda self, e: self._set_type(
            e, exp.DataType.from_str("ARRAY<VARCHAR>", dialect="bigquery")
        )
    },
    exp.JSONValueArray: {
        "annotator": lambda self, e: self._set_type(
            e, exp.DataType.from_str("ARRAY<VARCHAR>", dialect="bigquery")
        )
    },
    exp.ParseBignumeric: {"returns": exp.DType.BIGDECIMAL},
    exp.ParseNumeric: {"returns": exp.DType.DECIMAL},
    exp.Pow: {"annotator": lambda self, e: _annotate_int_pair_as_double(self, e)},
    exp.SafeDivide: {"annotator": lambda self, e: _annotate_int_pair_as_double(self, e)},
    exp.ToCodePoints: {
        "annotator": lambda self, e: self._set_type(
            e, exp.DataType.from_str("ARRAY<BIGINT>", dialect="bigquery")
        )
    },
}

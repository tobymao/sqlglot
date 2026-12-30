from __future__ import annotations

import typing as t

from sqlglot import exp
from sqlglot.helper import ensure_list, seq_get
from sqlglot.typing import EXPRESSION_METADATA, annotate_binary_concat, annotate_by_numeric_arg

if t.TYPE_CHECKING:
    from sqlglot.optimizer.annotate_types import TypeAnnotator

DATE_PARTS = {"DAY", "WEEK", "MONTH", "QUARTER", "YEAR"}

MAX_PRECISION = 38

MAX_SCALE = 37

# A NUMBER's precision and scale
NumberSize = tuple[int, int]


def _annotate_array(self: TypeAnnotator, expression: exp.Array) -> exp.Expr:
    # Values are VARIANTs, but arrays of parsed JSON or of arrays keep that element type, so that
    # e.g. JSON's zero-based subscripts can be told apart from SQL arrays' at any nesting depth
    types = {
        exp.DataType.build(exp.DType.JSON if isinstance(v, exp.ParseJSON) else v.type)
        for v in expression.expressions
        if not v.is_type(exp.DType.NULL)
    }
    element = types.pop() if len(types) == 1 else None
    if element and element.is_type(exp.DType.JSON, exp.DType.ARRAY):
        return self._set_type(
            expression, exp.DataType.build(exp.DType.ARRAY, expressions=[element], nested=True)
        )
    return self._set_type(expression, exp.DType.ARRAY)


def _annotate_reverse(self: TypeAnnotator, expression: exp.Reverse) -> exp.Reverse:
    expression = self._annotate_by_args(expression, "this")
    if expression.is_type(exp.DType.NULL):
        # Snowflake treats REVERSE(NULL) as a VARCHAR
        self._set_type(expression, exp.DType.VARCHAR)

    return expression


def _annotate_concat_ws(self: TypeAnnotator, expression: exp.ConcatWs) -> exp.ConcatWs:
    args = expression.expressions
    self._annotate_by_args(expression, args[1] if len(args) == 2 else "expressions")
    if not expression.is_type(exp.DType.UNKNOWN, *exp.DataType.BINARY_TYPES):
        self._set_type(expression, exp.DType.VARCHAR)
    return expression


def _annotate_left_right_substring_pad(self: TypeAnnotator, expression: exp.Expr) -> exp.Expr:
    expression = self._annotate_by_args(expression, "this")
    if isinstance(expression, exp.Pad) and expression.is_type(exp.DType.NULL):
        fill = expression.args.get("fill_pattern")
        if fill is not None and fill.is_type(exp.DType.UNKNOWN):
            self._set_type(expression, exp.DType.UNKNOWN)
        elif fill is not None and fill.is_type(*exp.DataType.BINARY_TYPES):
            self._set_type(expression, exp.DType.BINARY)
        else:
            self._set_type(expression, exp.DType.VARCHAR)
    elif not expression.is_type(exp.DType.UNKNOWN, *exp.DataType.BINARY_TYPES):
        self._set_type(expression, exp.DType.VARCHAR)
    return expression


def _annotate_timestamp_from_parts(
    self: TypeAnnotator, expression: exp.TimestampFromParts
) -> exp.TimestampFromParts:
    """Annotate TimestampFromParts with correct type based on arguments.
    TIMESTAMP_FROM_PARTS with time_zone -> TIMESTAMPTZ
    TIMESTAMP_FROM_PARTS without time_zone -> TIMESTAMP (defaults to TIMESTAMP_NTZ)
    """
    if expression.args.get("zone"):
        self._set_type(expression, exp.DType.TIMESTAMPTZ)
    else:
        self._set_type(expression, exp.DType.TIMESTAMP)

    return expression


def _annotate_date_or_time_add(self: TypeAnnotator, expression: exp.Expr) -> exp.Expr:
    this = expression.this
    if this.is_type(*exp.DataType.TEXT_TYPES):
        self._set_type(expression, exp.DType.TIMESTAMPNTZ)
    elif this.is_type(exp.DType.DATE) and expression.text("unit").upper() not in DATE_PARTS:
        self._set_type(expression, exp.DType.TIMESTAMPNTZ)
    else:
        self._annotate_by_args(expression, "this")
    return expression


def _annotate_sub(self: TypeAnnotator, expression: exp.Sub) -> exp.Sub:
    _annotate_arithmetic(self, expression)
    if expression.left.is_type(exp.DType.DATE) and expression.right.is_type(exp.DType.DATE):
        self._set_type(expression, exp.DType.INT)
    return expression


def _annotate_nvl2(self: TypeAnnotator, expression: exp.Nvl2) -> exp.Expr:
    true_type = expression.args["true"].type
    false = expression.args.get("false")
    return self._set_type(
        expression,
        true_type if false is not None and true_type == false.type else exp.DType.UNKNOWN,
    )


def _annotate_decode_case(self: TypeAnnotator, expression: exp.DecodeCase) -> exp.Expr:
    """Annotate DecodeCase with the type inferred from return values only.

    DECODE uses the format: DECODE(expr, val1, ret1, val2, ret2, ..., default)
    We only look at the return values (ret1, ret2, ..., default) to determine the type,
    not the comparison values (val1, val2, ...) or the expression being compared.
    """
    expressions = expression.expressions

    # Return values are at indices 2, 4, 6, ... and the last element (if even length)
    # DECODE(expr, val1, ret1, val2, ret2, ..., default)
    return_values = [expressions[i] for i in range(2, len(expressions), 2)]

    # If the total number of expressions is even, the last one is the default
    # Example:
    #   DECODE(x, 1, 'a', 2, 'b')             -> len=5 (odd), no default
    #   DECODE(x, 1, 'a', 2, 'b', 'default')  -> len=6 (even), has default
    if len(expressions) % 2 == 0:
        return_values.append(expressions[-1])

    return _annotate_common(self, expression, *return_values)


def _annotate_arg_max_min(self, expression):
    self._set_type(
        expression,
        exp.DType.ARRAY if expression.args.get("count") else expression.this.type,
    )
    return expression


def _number_size(expression: exp.Expr) -> NumberSize | None:
    """The precision and scale of a fixed-point number, or None for other types."""
    if isinstance(expression, exp.Literal) and expression.is_int:
        return len(expression.name), 0
    if expression.is_type(*exp.DataType.INTEGER_TYPES):
        return MAX_PRECISION, 0
    if not expression.is_type(exp.DType.DECIMAL):
        return None

    sizes = [int(size.name) for size in t.cast(exp.DataType, expression.type).expressions]
    return seq_get(sizes, 0) or MAX_PRECISION, seq_get(sizes, 1) or 0


def _common_size(*sizes: NumberSize) -> NumberSize:
    scale = max(scale for _, scale in sizes)
    return max(precision - scale for precision, scale in sizes) + scale, scale


def _add_size(left: NumberSize, right: NumberSize) -> NumberSize:
    precision, scale = _common_size(left, right)
    return precision + 1, scale


def _sum_size(size: NumberSize) -> NumberSize:
    return size[0] + 12, size[1]


def _median_size(size: NumberSize) -> NumberSize:
    return size[0] + 3, size[1] + 3


def _mul_size(left: NumberSize, right: NumberSize) -> NumberSize:
    scale = min(left[1] + right[1], max(left[1], right[1], 12))
    return left[0] - left[1] + right[0] - right[1] + scale, scale


def _div_size(left: NumberSize, right: NumberSize) -> NumberSize:
    scale = max(left[1], min(left[1] + 6, 12))
    return left[0] - left[1] + right[1] + scale, scale


ARITHMETIC_SIZES: dict[type[exp.Binary], t.Callable[..., NumberSize]] = {
    exp.Add: _add_size,
    exp.Div: _div_size,
    exp.Mod: _common_size,
    exp.Mul: _mul_size,
    exp.Sub: _add_size,
}


def _set_number_type(self: TypeAnnotator, expression: exp.Expr, size: NumberSize) -> exp.Expr:
    precision, scale = size
    number = f"NUMBER({min(precision, MAX_PRECISION)}, {min(scale, MAX_SCALE)})"
    return self._set_type(expression, exp.DataType.from_str(number, dialect="snowflake"))


def _annotate_numbers(
    self: TypeAnnotator,
    expression: exp.Expr,
    operands: list[exp.Expr],
    result_size: t.Callable[..., NumberSize],
) -> exp.Expr:
    """
    Corrects the type of `expression` if all of its operands are numbers.

    See: https://docs.snowflake.com/en/sql-reference/operators-arithmetic
    """
    sizes = [size for size in map(_number_size, operands) if size]
    floats = [e for e in operands if e.is_type(exp.DType.FLOAT, exp.DType.DOUBLE)]

    if len(sizes) + len(floats) == len(operands):
        if floats:
            self._set_type(expression, exp.DType.DOUBLE)
        elif isinstance(expression, exp.Div) or any(e.is_type(exp.DType.DECIMAL) for e in operands):
            _set_number_type(self, expression, result_size(*sizes))
    return expression


def _annotate_arithmetic(self: TypeAnnotator, expression: exp.Binary) -> exp.Expr:
    if isinstance(expression, exp.Div):
        self._annotate_div(expression)
    else:
        self._annotate_binary(expression)
    return _annotate_numbers(
        self,
        expression,
        [expression.left, expression.right],
        ARITHMETIC_SIZES[type(expression)],
    )


def _annotate_common(self: TypeAnnotator, expression: exp.Expr, *args: str | exp.Expr) -> exp.Expr:
    self._annotate_by_args(expression, *args)
    operands = [
        operand
        for arg in args
        for operand in ensure_list(expression.args.get(arg) if isinstance(arg, str) else arg)
        if not operand.is_type(exp.DType.NULL)
    ]
    return _annotate_numbers(self, expression, operands, _common_size) if operands else expression


def _annotate_sum(self: TypeAnnotator, expression: exp.Sum) -> exp.Expr:
    self._annotate_by_args(expression, "this", promote=True)
    return _annotate_numbers(self, expression, [expression.this], _sum_size)


def _annotate_avg(self: TypeAnnotator, expression: exp.Avg) -> exp.Expr:
    size = _number_size(expression.this)
    if size:
        return _set_number_type(self, expression, _div_size(_sum_size(size), (MAX_PRECISION, 0)))
    return self._set_type(expression, exp.DType.DOUBLE)


def _annotate_rounded(self: TypeAnnotator, expression: exp.Expr) -> exp.Expr:
    """Corrects the type of a NUMBER rounded to a constant number of decimals."""
    decimals = expression.args.get("decimals")
    size = _number_size(expression.this)
    if size and (not decimals or decimals.is_int):
        scale = max(int(decimals.to_py()), 0) if decimals else 0
        if scale < size[1]:
            _set_number_type(self, expression, (size[0] + 1, scale))
    return expression


def _annotate_within_group(self: TypeAnnotator, expression: exp.WithinGroup) -> exp.WithinGroup:
    """Annotate WithinGroup with correct type based on the inner function.

    1) Annotate args first
    2) Check if this is PercentileDisc/PercentileCont and if so, base its type on the ordered expression's
    """

    if (
        isinstance(expression.this, (exp.PercentileDisc, exp.PercentileCont))
        and isinstance(order_expr := expression.expression, exp.Order)
        and len(order_expr.expressions) == 1
        and isinstance(ordered_expr := order_expr.expressions[0], exp.Ordered)
    ):
        self._set_type(expression, ordered_expr.this.type)
        size = _number_size(ordered_expr.this)
        if size and isinstance(expression.this, exp.PercentileCont):
            _set_number_type(self, expression, _median_size(size))
    else:
        self._set_type(expression, expression.this.type)

    return expression


def _annotate_median(self: TypeAnnotator, expression: exp.Median) -> exp.Median:
    """Annotate MEDIAN function with correct return type.

    Based on Snowflake documentation:
    - If the expr is FLOAT/DOUBLE -> annotate as DOUBLE (FLOAT is a synonym for DOUBLE)
    - If the expr is NUMBER(p, s) -> annotate as NUMBER(min(p+3, 38), min(s+3, 37))
    """
    # First annotate the argument to get its type
    expression = self._annotate_by_args(expression, "this")

    # Get the input type
    input_type = expression.this.type

    if input_type.is_type(exp.DType.DOUBLE):
        # If input is FLOAT/DOUBLE, return DOUBLE (FLOAT is normalized to DOUBLE in Snowflake)
        self._set_type(expression, exp.DType.DOUBLE)
    else:
        # If input is NUMBER(p, s), return NUMBER(min(p+3, 38), min(s+3, 37))
        size = _number_size(expression.this) or (MAX_PRECISION, 0)
        _set_number_type(self, expression, _median_size(size))

    return expression


def _annotate_variance(self: TypeAnnotator, expression: exp.Expr) -> exp.Expr:
    """Annotate variance functions (VAR_POP, VAR_SAMP, VARIANCE, VARIANCE_POP) with correct return type.

    Based on Snowflake behavior:
    - DECFLOAT -> DECFLOAT(38)
    - FLOAT/DOUBLE -> FLOAT
    - INT, NUMBER(p, 0) -> NUMBER(38, 6)
    - NUMBER(p, s) -> NUMBER(38, max(12, s))
    """
    # First annotate the argument to get its type
    expression = self._annotate_by_args(expression, "this")

    # Get the input type
    input_type = expression.this.type

    # Special case: DECFLOAT -> DECFLOAT(38)
    if input_type.is_type(exp.DType.DECFLOAT):
        self._set_type(expression, exp.DataType.from_str("DECFLOAT", dialect="snowflake"))
    # Special case: FLOAT/DOUBLE -> DOUBLE
    elif input_type.is_type(exp.DType.FLOAT, exp.DType.DOUBLE):
        self._set_type(expression, exp.DType.DOUBLE)
    # For NUMBER types: determine the scale
    else:
        exprs = input_type.expressions
        scale_expr = seq_get(exprs, 1)
        scale = scale_expr.this.to_py() if scale_expr else 0

        # If scale is 0 (INT, BIGINT, NUMBER(p,0)): return NUMBER(38, 6)
        # Otherwise, Snowflake appears to assign scale through the formula MAX(12, s)
        new_scale = 6 if scale == 0 else max(12, scale)

        # Build the new NUMBER type
        new_type = exp.DataType.from_str(
            f"NUMBER({MAX_PRECISION}, {new_scale})", dialect="snowflake"
        )
        self._set_type(expression, new_type)

    return expression


def _annotate_kurtosis(self: TypeAnnotator, expression: exp.Kurtosis) -> exp.Kurtosis:
    """Annotate KURTOSIS with correct return type.

    Based on Snowflake behavior:
    - DECFLOAT input -> DECFLOAT
    - DOUBLE or FLOAT input -> DOUBLE
    - Other numeric types (INT, NUMBER) -> NUMBER(38, 12)
    """
    expression = self._annotate_by_args(expression, "this")
    input_type = expression.this.type

    if input_type.is_type(exp.DType.DECFLOAT):
        self._set_type(expression, exp.DataType.from_str("DECFLOAT", dialect="snowflake"))
    elif input_type.is_type(exp.DType.FLOAT, exp.DType.DOUBLE):
        self._set_type(expression, exp.DType.DOUBLE)
    else:
        self._set_type(
            expression, exp.DataType.from_str(f"NUMBER({MAX_PRECISION}, 12)", dialect="snowflake")
        )

    return expression


def _annotate_math_with_float_decfloat(self: TypeAnnotator, expression: exp.Expr) -> exp.Expr:
    """Annotate math functions that preserve  DECFLOAT but return DOUBLE for others.

    In Snowflake, trigonometric and exponential math functions:
    - If input is DECFLOAT -> return DECFLOAT
    - For integer types (INT, BIGINT, etc.) -> return DOUBLE
    - For other numeric types (NUMBER, DECIMAL, DOUBLE) -> return DOUBLE
    """
    expression = self._annotate_by_args(expression, "this")

    # If input is DECFLOAT, preserve
    if expression.this.is_type(exp.DType.DECFLOAT):
        self._set_type(expression, expression.this.type)
    else:
        # For all other types (integers, decimals, etc.), return DOUBLE
        self._set_type(expression, exp.DType.DOUBLE)

    return expression


def _annotate_str_to_time(self: TypeAnnotator, expression: exp.StrToTime) -> exp.StrToTime:
    # target_type is stored as a DataType instance
    target_type_arg = expression.args.get("target_type")
    target_type = (
        target_type_arg.this if isinstance(target_type_arg, exp.DataType) else exp.DType.TIMESTAMP
    )
    self._set_type(expression, target_type)
    return expression


def _annotate_floor_ceil(self: TypeAnnotator, expression: exp.Expr) -> exp.Expr:
    if expression.this.is_type(*exp.DataType.TEXT_TYPES):
        # A scale argument changes Snowflake's implicit string coercion from FLOAT to NUMBER.
        return self._set_type(
            expression,
            exp.DType.DOUBLE if expression.args.get("decimals") is None else exp.DType.UNKNOWN,
        )
    if expression.this.is_type(exp.DType.VARIANT):
        return self._set_type(expression, exp.DType.DOUBLE)
    return _annotate_rounded(self, annotate_by_numeric_arg(self, expression))


EXPRESSION_METADATA = {
    **EXPRESSION_METADATA,
    **{expr_type: {"annotator": _annotate_floor_ceil} for expr_type in {exp.Ceil, exp.Floor}},
    exp.Sign: {
        "annotator": lambda self, e: self._set_type(
            e, exp.DType.DOUBLE if e.this.is_type(*exp.DataType.FLOAT_TYPES) else exp.DType.INT
        )
    },
    exp.HexString: {
        "annotator": lambda self, e: self._set_type(
            e, exp.DType.VARCHAR if e.args.get("is_character") else exp.DType.BINARY
        )
    },
    **{
        expr_type: {"annotator": lambda self, e: self._annotate_by_args(e, "this")}
        for expr_type in {
            exp.AddMonths,
            exp.ArrayDistinct,
            exp.ArrayExcept,
            exp.DateTrunc,
            exp.Mode,
            exp.Stuff,
            exp.TimeSlice,
            exp.TimestampTrunc,
        }
    },
    **{
        expr_type: {"annotator": _annotate_left_right_substring_pad}
        for expr_type in {exp.Left, exp.Pad, exp.Right, exp.Substring}
    },
    **{
        expr_type: {"returns": exp.DType.ARRAY}
        for expr_type in (
            exp.ApproxTopK,
            exp.ApproxTopKEstimate,
            exp.ArrayAgg,
            exp.ArrayAppend,
            exp.ArrayCompact,
            exp.ArrayConcat,
            exp.ArrayConstructCompact,
            exp.ArrayPrepend,
            exp.ArrayRemove,
            exp.ArraysZip,
            exp.ArrayUniqueAgg,
            exp.ArrayUnionAgg,
            exp.MapKeys,
            exp.RegexpExtractAll,
            exp.Split,
            exp.StringToArray,
            exp.StrtokToArray,
        )
    },
    **{
        expr_type: {"returns": exp.DType.BIGINT}
        for expr_type in {
            exp.BitmapBitPosition,
            exp.BitmapBucketNumber,
            exp.BitmapCount,
            exp.Factorial,
            exp.GroupingId,
            exp.MD5NumberLower64,
            exp.MD5NumberUpper64,
            exp.Rand,
            exp.Seq8,
            exp.Zipf,
        }
    },
    **{
        expr_type: {"returns": exp.DType.BINARY}
        for expr_type in {
            exp.Base64DecodeBinary,
            exp.BitmapConstructAgg,
            exp.BitmapOrAgg,
            exp.Compress,
            exp.DecompressBinary,
            exp.Decrypt,
            exp.DecryptRaw,
            exp.Encrypt,
            exp.EncryptRaw,
            exp.MD5Digest,
            exp.SHA1Digest,
            exp.SHA2Digest,
            exp.ToBinary,
            exp.TryBase64DecodeBinary,
            exp.TryHexDecodeBinary,
            exp.Unhex,
        }
    },
    **{
        expr_type: {"returns": exp.DType.BOOLEAN}
        for expr_type in {
            exp.Booland,
            exp.Boolnot,
            exp.Boolor,
            exp.BoolxorAgg,
            exp.EqualNull,
            exp.IsNullValue,
            exp.MapContainsKey,
            exp.Search,
            exp.SearchIp,
            exp.ToBoolean,
        }
    },
    **{
        expr_type: {"returns": exp.DType.DATE}
        for expr_type in {
            exp.NextDay,
            exp.PreviousDay,
        }
    },
    **{
        expr_type: {
            "annotator": lambda self, e: self._set_type(
                e, exp.DataType.from_str("NUMBER", dialect="snowflake")
            )
        }
        for expr_type in (
            exp.BitwiseAndAgg,
            exp.BitwiseOrAgg,
            exp.BitwiseXorAgg,
            exp.RegexpCount,
            exp.RegexpInstr,
            exp.ToNumber,
        )
    },
    **{
        expr_type: {"returns": exp.DType.DOUBLE}
        for expr_type in {
            exp.ApproxPercentileEstimate,
            exp.ApproximateSimilarity,
            exp.CosineDistance,
            exp.DotProduct,
            exp.EuclideanDistance,
            exp.ManhattanDistance,
            exp.MonthsBetween,
            exp.Normal,
            exp.StX,
            exp.StY,
        }
    },
    exp.Kurtosis: {"annotator": _annotate_kurtosis},
    **{
        expr_type: {"returns": exp.DType.DECFLOAT}
        for expr_type in {
            exp.ToDecfloat,
            exp.TryToDecfloat,
        }
    },
    **{
        expr_type: {"annotator": _annotate_math_with_float_decfloat}
        for expr_type in {
            exp.Acos,
            exp.Asin,
            exp.Atan,
            exp.Atan2,
            exp.Cbrt,
            exp.Cos,
            exp.Cot,
            exp.Degrees,
            exp.Exp,
            exp.Ln,
            exp.Log,
            exp.Pow,
            exp.Radians,
            exp.RegrAvgx,
            exp.RegrAvgy,
            exp.RegrCount,
            exp.RegrIntercept,
            exp.RegrR2,
            exp.RegrSlope,
            exp.RegrSxx,
            exp.RegrSxy,
            exp.RegrSyy,
            exp.RegrValx,
            exp.RegrValy,
            exp.Sin,
            exp.Sqrt,
            exp.Tan,
            exp.Tanh,
        }
    },
    **{
        expr_type: {"returns": exp.DType.INT}
        for expr_type in {
            exp.ByteLength,
            exp.DenseRank,
            exp.Grouping,
            exp.JarowinklerSimilarity,
            exp.MapSize,
            exp.Minute,
            exp.Ntile,
            exp.Rank,
            exp.RowNumber,
            exp.RtrimmedLength,
            exp.Second,
            exp.Seq1,
            exp.Seq2,
            exp.Seq4,
            exp.WidthBucket,
        }
    },
    **{
        expr_type: {"returns": exp.DType.OBJECT}
        for expr_type in {
            exp.ApproxPercentileAccumulate,
            exp.ApproxPercentileCombine,
            exp.ApproxTopKAccumulate,
            exp.ApproxTopKCombine,
            exp.ObjectAgg,
            exp.ParseIp,
            exp.ParseUrl,
            exp.XMLGet,
        }
    },
    **{
        expr_type: {"returns": exp.DType.MAP}
        for expr_type in {
            exp.MapCat,
            exp.MapDelete,
            exp.MapInsert,
            exp.MapPick,
        }
    },
    **{
        expr_type: {"returns": exp.DType.FILE}
        for expr_type in {
            exp.ToFile,
        }
    },
    **{
        expr_type: {"returns": exp.DType.TIME}
        for expr_type in {
            exp.TimeFromParts,
            exp.TsOrDsToTime,
        }
    },
    **{
        expr_type: {"returns": exp.DType.TIMESTAMPLTZ}
        for expr_type in {
            exp.CurrentTimestamp,
            exp.Localtimestamp,
        }
    },
    **{
        expr_type: {"returns": exp.DType.TINYINT}
        for expr_type in {
            exp.DayOfMonth,
            exp.DayOfWeek,
            exp.DayOfYear,
            exp.Quarter,
        }
    },
    **{
        expr_type: {"returns": exp.DType.VARCHAR}
        for expr_type in {
            exp.AIAgg,
            exp.AIClassify,
            exp.AISummarizeAgg,
            exp.Base64DecodeString,
            exp.Base64Encode,
            exp.CheckJson,
            exp.CheckXml,
            exp.Collate,
            exp.Collation,
            exp.CurrentAccount,
            exp.CurrentAccountName,
            exp.CurrentAvailableRoles,
            exp.CurrentClient,
            exp.CurrentDatabase,
            exp.CurrentIpAddress,
            exp.CurrentSchemas,
            exp.CurrentSecondaryRoles,
            exp.CurrentSession,
            exp.CurrentStatement,
            exp.CurrentTransaction,
            exp.CurrentWarehouse,
            exp.CurrentOrganizationUser,
            exp.CurrentRegion,
            exp.CurrentRoleType,
            exp.CurrentOrganizationName,
            exp.DecompressString,
            exp.HexDecodeString,
            exp.Hex,
            exp.JSONFormat,
            exp.Randstr,
            exp.RegexpExtract,
            exp.RegexpReplace,
            exp.Replace,
            exp.Soundex,
            exp.SoundexP123,
            exp.SplitPart,
            exp.Strtok,
            exp.TryBase64DecodeString,
            exp.TryHexDecodeString,
            exp.Uuid,
        }
    },
    **{
        expr_type: {"returns": exp.DType.VARIANT}
        for expr_type in {
            exp.Minhash,
            exp.MinhashCombine,
        }
    },
    **{
        expr_type: {"annotator": _annotate_variance}
        for expr_type in (
            exp.Variance,
            exp.VariancePop,
        )
    },
    **{
        expr_type: {"annotator": _annotate_arithmetic}
        for expr_type in (exp.Add, exp.Div, exp.Mod, exp.Mul)
    },
    **{
        expr_type: {"annotator": lambda self, e: _annotate_common(self, e, "this", "expressions")}
        for expr_type in (exp.Coalesce, exp.Greatest, exp.Least)
    },
    exp.Array: {"annotator": _annotate_array},
    exp.Avg: {"annotator": _annotate_avg},
    exp.Case: {
        "annotator": lambda self, e: _annotate_common(
            self, e, *[if_expr.args["true"] for if_expr in e.args["ifs"]], "default"
        )
    },
    exp.If: {"annotator": lambda self, e: _annotate_common(self, e, "true", "false")},
    exp.Round: {
        "annotator": lambda self, e: _annotate_rounded(self, self._annotate_by_args(e, "this"))
    },
    exp.Sum: {"annotator": _annotate_sum},
    exp.Bracket: {
        "annotator": lambda self, e: (
            self._set_type(e, exp.DType.VARIANT)
            if e.this.is_type(exp.DType.VARIANT)
            or (e.this.is_type(exp.DType.ARRAY) and not e.this.type.expressions)
            else self._set_type(e, exp.DType.JSON)
            if e.this.is_type(exp.DType.JSON)
            else self._annotate_bracket(e)
        )
    },
    exp.ArgMax: {"annotator": _annotate_arg_max_min},
    exp.ArgMin: {"annotator": _annotate_arg_max_min},
    exp.Concat: {"annotator": annotate_binary_concat},
    exp.ConcatWs: {"annotator": _annotate_concat_ws},
    exp.DPipe: {"annotator": annotate_binary_concat},
    exp.ConvertTimezone: {
        "annotator": lambda self, e: self._set_type(
            e,
            exp.DType.TIMESTAMPNTZ if e.args.get("source_tz") else exp.DType.TIMESTAMPTZ,
        )
    },
    exp.DateAdd: {"annotator": _annotate_date_or_time_add},
    exp.DecodeCase: {"annotator": _annotate_decode_case},
    exp.HashAgg: {
        "annotator": lambda self, e: self._set_type(
            e, exp.DataType.from_str("NUMBER(19, 0)", dialect="snowflake")
        )
    },
    exp.Median: {"annotator": _annotate_median},
    exp.Nvl2: {"annotator": _annotate_nvl2},
    exp.Reverse: {"annotator": _annotate_reverse},
    exp.StrToTime: {"annotator": _annotate_str_to_time},
    exp.Sub: {"annotator": _annotate_sub},
    exp.TimeAdd: {"annotator": _annotate_date_or_time_add},
    exp.TimestampFromParts: {"annotator": _annotate_timestamp_from_parts},
    exp.WithinGroup: {"annotator": _annotate_within_group},
}

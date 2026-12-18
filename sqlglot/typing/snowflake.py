from __future__ import annotations

import typing as t

from sqlglot import exp
from sqlglot.helper import seq_get, to_int
from sqlglot.typing import EXPRESSION_METADATA, annotate_by_numeric_arg

if t.TYPE_CHECKING:
    from sqlglot.optimizer.annotate_types import TypeAnnotator

DATE_PARTS = {"DAY", "WEEK", "MONTH", "QUARTER", "YEAR"}

MAX_PRECISION = 38

MAX_SCALE = 37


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


_FIXED_TYPES = {
    exp.DType.DECIMAL,
    exp.DType.TINYINT,
    exp.DType.SMALLINT,
    exp.DType.INT,
    exp.DType.BIGINT,
}
_NUMERIC_TYPES = _FIXED_TYPES | exp.DataType.FLOAT_TYPES | {exp.DType.DECFLOAT}


def number_type(precision: int, scale: int) -> exp.DataType:
    return exp.DType.DECIMAL.into_expr(
        expressions=[
            exp.DataTypeParam(this=exp.Literal.number(n))
            for n in (min(precision, MAX_PRECISION), scale)
        ]
    )


def _number_parts(dtype: exp.DataType | exp.DType | None) -> tuple[int, int] | None:
    """Return the precision and scale of a Snowflake NUMBER, including integer aliases."""
    kind = dtype.this if isinstance(dtype, exp.DataType) else dtype
    if kind not in _FIXED_TYPES:
        return None
    if not isinstance(dtype, exp.DataType) or not dtype.expressions:
        return MAX_PRECISION, 0

    params = dtype.expressions
    if len(params) > 2 or not all(
        isinstance(p, exp.DataTypeParam) and p.this.is_int for p in params
    ):
        return None
    precision = to_int(params[0].name, max_digits=2)
    scale = to_int(params[1].name, max_digits=2) if len(params) == 2 else 0
    if precision is None or not 1 <= precision <= MAX_PRECISION:
        return None
    if scale is None or not 0 <= scale <= min(precision, MAX_SCALE):
        return None
    return precision, scale


def common_type(
    left: exp.DataType | exp.DType, right: exp.DataType | exp.DType
) -> exp.DataType | exp.DType | None:
    left_kind = left.this if isinstance(left, exp.DataType) else left
    right_kind = right.this if isinstance(right, exp.DataType) else right
    if exp.DType.DECIMAL not in (left_kind, right_kind):
        return None
    if exp.DType.UNKNOWN in (left_kind, right_kind):
        return exp.DType.UNKNOWN
    if left_kind == exp.DType.NULL:
        return right
    if right_kind == exp.DType.NULL:
        return left
    if exp.DType.BOOLEAN in (left_kind, right_kind):
        return exp.DType.BOOLEAN
    if left_kind not in _NUMERIC_TYPES or right_kind not in _NUMERIC_TYPES:
        # A parameterized number should not override the type of a binary shift operand.
        return left if left_kind in exp.DataType.BINARY_TYPES else None
    if exp.DType.DECFLOAT in (left_kind, right_kind):
        return exp.DType.DECFLOAT
    if left_kind in exp.DataType.FLOAT_TYPES or right_kind in exp.DataType.FLOAT_TYPES:
        return exp.DType.DOUBLE

    first = _number_parts(left)
    second = _number_parts(right)
    if not first or not second:
        return None

    return _common_number_type(first, second)


def _common_number_type(first: tuple[int, int], second: tuple[int, int]) -> exp.DataType:
    # Each side can contribute a different maximum, e.g. (5, 0) and (4, 3) need (8, 3).
    p1, s1 = first
    p2, s2 = second
    scale = max(s1, s2)
    return number_type(max(p1 - s1, p2 - s2) + scale, scale)


def _arithmetic_type(
    expression: exp.Binary, left: tuple[int, int], right: tuple[int, int]
) -> exp.DataType:
    """Snowflake computes the integer width and scale independently for each operator."""
    p1, s1 = left
    p2, s2 = right
    leading_left, leading_right = p1 - s1, p2 - s2
    if isinstance(expression, exp.Mul):
        leading = leading_left + leading_right
        scale = min(s1 + s2, max(s1, s2, 12))
    elif isinstance(expression, exp.Div):
        leading = leading_left + s2
        scale = max(s1, min(s1 + 6, 12))
    else:
        scale = max(s1, s2)
        leading = max(leading_left, leading_right)
        if isinstance(expression, exp.Mod) or s1 != s2:
            leading = max(leading, 2)
        if isinstance(expression, (exp.Add, exp.Sub)):
            leading += 1  # Room for a carry.
    return number_type(leading + scale, scale)


def _text_number_parts(
    self: TypeAnnotator, expression: exp.Binary, operand: exp.Expr, other_scale: int
) -> tuple[int, int]:
    # Snowflake uses NUMBER(18, 5) when the text is not a numeric constant.
    value = operand.unnest()
    if not value.is_string:
        return 18, 5
    parts = _number_parts(self.dialect.decimal_literal_type(value.name))
    if not parts:
        return 18, 5
    if isinstance(expression, exp.Mod):
        return parts

    # Addition and subtraction align scales before applying the minimum precision.
    precision, scale = parts
    if isinstance(expression, (exp.Add, exp.Sub)) and scale < other_scale:
        precision += other_scale - scale
        scale = other_scale
    return min(MAX_PRECISION, max(18, precision, scale + 2)), scale


def _annotate_arithmetic(self: TypeAnnotator, expression: exp.Binary) -> exp.Expr:
    left, right = expression.left, expression.right
    if not left or not right:
        return self._annotate_binary(expression)

    if not left.is_type(exp.DType.DECIMAL) and not right.is_type(exp.DType.DECIMAL):
        if isinstance(expression, exp.Div):
            return _annotate_div(self, expression)
        if isinstance(expression, exp.Sub):
            return _annotate_sub(self, expression)
        return self._annotate_binary(expression)

    first = _number_parts(left.type)
    second = _number_parts(right.type)
    other = first or second
    if first and right.is_type(*exp.DataType.TEXT_TYPES):
        second = _text_number_parts(self, expression, right, first[1])
    elif second and left.is_type(*exp.DataType.TEXT_TYPES):
        first = _text_number_parts(self, expression, left, second[1])
    elif other and (left.is_type(exp.DType.NULL) or right.is_type(exp.DType.NULL)):
        # For addition and subtraction Snowflake aligns a bare NULL to the other scale.
        scale = other[1] if isinstance(expression, (exp.Add, exp.Sub)) else 0
        null_parts = max(18, scale + 2), scale
        first, second = first or null_parts, second or null_parts

    if first and second:
        if left.meta_get("nonnull") is True and right.meta_get("nonnull") is True:
            expression.meta["nonnull"] = True
        return self._set_type(expression, _arithmetic_type(expression, first, second))

    self._annotate_binary(expression)
    if isinstance(expression, (exp.Add, exp.Sub)) and left.is_type(exp.DType.DATE) and second:
        return self._set_type(expression, exp.DType.DATE)
    if isinstance(expression, exp.Add) and first and right.is_type(exp.DType.DATE):
        return self._set_type(expression, exp.DType.DATE)
    return expression


def _annotate_sum(self: TypeAnnotator, expression: exp.Sum) -> exp.Expr:
    arg = expression.this
    if isinstance(arg, exp.Distinct) and len(arg.expressions) == 1:
        arg = arg.expressions[0]
    if parts := _number_parts(arg.type):
        precision, scale = parts
        return self._set_type(expression, number_type(precision + 12, scale))
    if arg.is_type(exp.DType.NULL):
        return self._set_type(expression, number_type(30, 0))
    return self._annotate_by_args(expression, arg, promote=True)


def _annotate_nullif(self: TypeAnnotator, expression: exp.Nullif) -> exp.Expr:
    if parts := _number_parts(expression.this.type):
        if right := _number_parts(expression.expression.type):
            return self._set_type(expression, _common_number_type(parts, right))
        return self._set_type(expression, number_type(*parts))
    return self._set_type(expression, expression.this.type)


def _annotate_pos(self: TypeAnnotator, expression: exp.Pos) -> exp.Expr:
    self._annotate_unary(expression)
    if parts := _number_parts(expression.type):
        precision, scale = parts
        return self._set_type(expression, number_type(max(precision, scale + 2), scale))
    return expression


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
    self._annotate_binary(expression)
    if expression.left.is_type(exp.DType.DATE) and expression.right.is_type(exp.DType.DATE):
        self._set_type(expression, exp.DType.INT)
    return expression


def _annotate_nvl2(self: TypeAnnotator, expression: exp.Nvl2) -> exp.Expr:
    true_type = expression.args["true"].type
    false = expression.args.get("false")
    if false is not None:
        if true_type == false.type:
            return self._set_type(expression, true_type)
        first, second = _number_parts(true_type), _number_parts(false.type)
        if first and second and first[1] == second[1]:
            return self._set_type(expression, number_type(max(first[0], second[0]), first[1]))
    return self._set_type(expression, exp.DType.UNKNOWN)


def _annotate_decode_case(self: TypeAnnotator, expression: exp.DecodeCase) -> exp.DecodeCase:
    """Annotate DecodeCase with the type inferred from return values only.

    DECODE uses the format: DECODE(expr, val1, ret1, val2, ret2, ..., default)
    We only look at the return values (ret1, ret2, ..., default) to determine the type,
    not the comparison values (val1, val2, ...) or the expression being compared.
    """
    expressions = expression.expressions

    # Return values are at indices 2, 4, 6, ... and the last element (if even length)
    # DECODE(expr, val1, ret1, val2, ret2, ..., default)
    return_types = [expressions[i].type for i in range(2, len(expressions), 2)]

    # If the total number of expressions is even, the last one is the default
    # Example:
    #   DECODE(x, 1, 'a', 2, 'b')             -> len=5 (odd), no default
    #   DECODE(x, 1, 'a', 2, 'b', 'default')  -> len=6 (even), has default
    if len(expressions) % 2 == 0:
        return_types.append(expressions[-1].type)

    # Determine the common type from all return values
    last_type = None
    for ret_type in return_types:
        last_type = self._maybe_coerce(last_type or ret_type, ret_type)

    self._set_type(expression, last_type)
    return expression


def _annotate_arg_max_min(self, expression):
    self._set_type(
        expression,
        exp.DType.ARRAY if expression.args.get("count") else expression.this.type,
    )
    return expression


def _annotate_within_group(self: TypeAnnotator, expression: exp.WithinGroup) -> exp.WithinGroup:
    """Annotate WithinGroup with correct type based on the inner function.

    1) Annotate args first
    2) Check if this is PercentileDisc/PercentileCont and if so, re-annotate its type to match the ordered expression's type
    """

    if (
        isinstance(expression.this, (exp.PercentileDisc, exp.PercentileCont))
        and isinstance(order_expr := expression.expression, exp.Order)
        and len(order_expr.expressions) == 1
        and isinstance(ordered_expr := order_expr.expressions[0], exp.Ordered)
    ):
        self._set_type(expression, ordered_expr.this.type)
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
        exprs = input_type.expressions

        precision_expr = seq_get(exprs, 0)
        precision = precision_expr.this.to_py() if precision_expr else MAX_PRECISION

        scale_expr = seq_get(exprs, 1)
        scale = scale_expr.this.to_py() if scale_expr else 0

        new_precision = min(precision + 3, MAX_PRECISION)
        new_scale = min(scale + 3, MAX_SCALE)

        # Build the new NUMBER type
        new_type = exp.DataType.from_str(
            f"NUMBER({new_precision}, {new_scale})", dialect="snowflake"
        )
        self._set_type(expression, new_type)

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


def _annotate_rounding(self: TypeAnnotator, expression: exp.Expr) -> exp.Expr:
    arg = expression.this
    decimals = expression.args.get("decimals")
    if arg.is_type(*exp.DataType.INTEGER_TYPES) and decimals is None:
        return self._set_type(expression, arg.type)
    if arg.is_type(*exp.DataType.TEXT_TYPES):
        if isinstance(expression, exp.Round):
            return self._set_type(expression, arg.type)
        return self._set_type(
            expression, exp.DType.DOUBLE if decimals is None else exp.DType.UNKNOWN
        )
    parts = (18, 0) if arg.is_type(exp.DType.NULL) else _number_parts(arg.type)
    if parts:
        precision, scale = parts
        target = 0 if decimals is None else exp.integer_literal_value(decimals)
        if target is None:
            return self._set_type(expression, number_type(18 if precision < 12 else 38, scale))
        if target < scale:
            precision = max(precision, scale - target) + 1
            scale = max(target, 0)
        return self._set_type(expression, number_type(precision, scale))
    if expression.this.is_type(exp.DType.VARIANT):
        return self._set_type(expression, exp.DType.DOUBLE)
    return annotate_by_numeric_arg(self, expression)


def _annotate_div(self: TypeAnnotator, expression: exp.Div) -> exp.Expr:
    if all(
        arg.is_type(*exp.DataType.INTEGER_TYPES) or (arg.type and arg.type.is_integral_decimal)
        for arg in (expression.left, expression.right)
    ):
        # Snowflake adds six fractional digits when dividing scale-zero numbers.
        return self._set_type(
            expression,
            exp.DType.DECIMAL.into_expr(
                expressions=[
                    exp.DataTypeParam(this=exp.Literal.number(n)) for n in (MAX_PRECISION, 6)
                ]
            ),
        )
    return self._annotate_div(expression)


EXPRESSION_METADATA = {
    **EXPRESSION_METADATA,
    **{
        expr_type: {"annotator": _annotate_rounding}
        for expr_type in {exp.Ceil, exp.Floor, exp.Round}
    },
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
    exp.Array: {"annotator": _annotate_array},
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
    exp.ConcatWs: {"annotator": _annotate_concat_ws},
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
    exp.Pos: {"annotator": _annotate_pos},
    exp.Reverse: {"annotator": _annotate_reverse},
    exp.StrToTime: {"annotator": _annotate_str_to_time},
    **{
        kind: {"annotator": _annotate_arithmetic}
        for kind in (exp.Add, exp.Sub, exp.Mul, exp.Div, exp.Mod)
    },
    exp.Sum: {"annotator": _annotate_sum},
    exp.Nullif: {"annotator": _annotate_nullif},
    exp.TimeAdd: {"annotator": _annotate_date_or_time_add},
    exp.TimestampFromParts: {"annotator": _annotate_timestamp_from_parts},
    exp.WithinGroup: {"annotator": _annotate_within_group},
}

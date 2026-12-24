from __future__ import annotations

import datetime
import typing as t

from sqlglot import exp, generator
from sqlglot.dialects.dialect import (
    arg_max_or_min_no_count,
    array_sort_order,
    inline_array_sql,
    jarowinkler_similarity,
    json_extract_segments,
    json_path_key_only_name,
    length_or_char_length_sql,
    no_pivot_sql,
    rename_func,
    remove_from_array_using_filter,
    sha256_sql,
    strposition_sql,
    var_map_sql,
    weekstart_unit_to_str,
    unit_to_var,
    trim_sql,
    sha2_digest_sql,
)
from sqlglot.generator import unsupported_args
from sqlglot.helper import is_int
from sqlglot.optimizer.simplify import simplify, simplify_parens
from collections import defaultdict

DATETIME_DELTA = t.Union[exp.DateAdd, exp.DateDiff, exp.DateSub, exp.TimestampSub, exp.TimestampAdd]


@unsupported_args(("expression", "ClickHouse's arraySort does not support a comparator."))
def _array_sort_sql(self: ClickHouseGenerator, expression: exp.ArraySort) -> str:
    order = array_sort_order(expression)
    if order is None:
        self.unsupported("arraySort only takes literal orders")
        return self.func("arraySort", expression.this)

    asc, nulls_first = order
    if nulls_first:
        self.unsupported("arraySort and arrayReverseSort put NULLs last")
    return self.func("arraySort" if asc else "arrayReverseSort", expression.this)


def _unix_to_time_sql(self: ClickHouseGenerator, expression: exp.UnixToTime) -> str:
    scale = expression.args.get("scale")
    timestamp = expression.this

    if scale in (None, exp.UnixToTime.SECONDS):
        return self.func("fromUnixTimestamp", exp.cast(timestamp, exp.DType.BIGINT))
    if scale == exp.UnixToTime.MILLIS:
        return self.func("fromUnixTimestamp64Milli", exp.cast(timestamp, exp.DType.BIGINT))
    if scale == exp.UnixToTime.MICROS:
        return self.func("fromUnixTimestamp64Micro", exp.cast(timestamp, exp.DType.BIGINT))
    if scale == exp.UnixToTime.NANOS:
        return self.func("fromUnixTimestamp64Nano", exp.cast(timestamp, exp.DType.BIGINT))

    return self.func(
        "fromUnixTimestamp",
        exp.cast(exp.Div(this=timestamp, expression=exp.func("POW", 10, scale)), exp.DType.BIGINT),
    )


def _lower_func(sql: str) -> str:
    index = sql.index("(")
    return sql[:index].lower() + sql[index:]


def _quantile_sql(self: ClickHouseGenerator, expression: exp.Quantile) -> str:
    quantile = expression.args["quantile"]
    approx = isinstance(expression, exp.ApproxQuantile)
    args = f"({self.sql(expression, 'this')})"

    if isinstance(quantile, exp.Array):
        func = self.func("quantiles" if approx else "quantilesExact", *quantile)
    else:
        func = self.func("quantile" if approx else "quantileExact", quantile)

    return func + args


def _is_percentile_array(expression: exp.Expr) -> bool:
    # These array expressions can have UNKNOWN type in ClickHouse.
    return expression.is_type(*exp.DataType.ARRAY_TYPES) or isinstance(
        expression, (exp.Array, exp.ArrayFilter, exp.ArrayIntersect, exp.Transform)
    )


def _is_negative_discrete_level(level: exp.Expr) -> bool:
    if not isinstance(level, (exp.Binary, exp.Cast, exp.Neg)):
        return False

    # Fold a copy for sign detection only; preserve the original level for generation.
    folded = simplify(level.copy())
    negated = isinstance(folded, exp.Neg)
    value = folded.this if negated else folded
    if isinstance(value, exp.Cast) and value.to.is_type(*exp.DataType.FLOAT_TYPES):
        value = value.this

    if value.is_number:
        number = value.to_py()
    elif (
        isinstance(value, exp.Div)
        and not value.args.get("typed")
        and value.this.is_int
        and value.expression.is_int
    ):
        # simplify leaves integer literals in fractional divisions like -1 / 4.
        number = value.this.to_py() * value.expression.to_py()
    else:
        # An unresolved outer negation may still request descending order, e.g. -SQRT(0.25).
        return negated
    return number > 0 if negated else number < 0


def _percentile_sql(
    self: ClickHouseGenerator,
    expression: exp.WithinGroup | exp.PercentileCont | exp.PercentileDisc | exp.Median,
) -> str:
    if isinstance(expression, exp.WithinGroup):
        func = expression.this
        if not isinstance(func, exp.PERCENTILES):
            return self.withingroup_sql(expression)

        order = expression.expression
        value, level = order.expressions[0].this, func.this
    else:
        func = expression
        value = func.this
        level = exp.Literal.number(0.5) if isinstance(func, exp.Median) else func.expression
        if not level:
            return self.function_fallback_sql(func)

        order = level if isinstance(level, exp.Order) else None
        if order:
            level = order.this
            # DuckDB ignores argument ordering for windowed quantiles.
            parent = func.parent
            if isinstance(parent, exp.Filter):
                parent = parent.parent
            if isinstance(parent, exp.Window):
                order = None

    level = level.unnest()
    numeric_level = level.is_number
    if not numeric_level and not isinstance(level, exp.Array):
        self._with_inferred_type(level)

    discrete = isinstance(func, exp.PercentileDisc)
    desc = order and order.expressions[0].args.get("desc")
    # DuckDB also encodes descending order with a negative quantile.
    if numeric_level and isinstance(level, exp.Neg) and level.to_py() < 0:
        level, desc = level.this, True

    arg = value.this if isinstance(value, exp.Order) else value
    distinct = isinstance(arg, exp.Distinct)
    value = arg.expressions[0] if distinct else arg
    operand = value.unnest()
    if not isinstance(operand, (exp.Column, exp.Literal)):
        self._with_inferred_type(operand)

    # Overloaded list concatenations (||, CONCAT) can be inferred as text.
    if not numeric_level and (
        _is_percentile_array(level) or level.is_type(*exp.DataType.TEXT_TYPES)
    ):
        self.unsupported("ClickHouse percentiles require scalar numeric levels")
    elif not numeric_level and any(
        cast.to.is_type(exp.DType.DECIMAL, *exp.DataType.INTEGER_TYPES)
        and not cast.this.is_int
        and not cast.this.is_type(*exp.DataType.INTEGER_TYPES)
        for cast in level.find_all(exp.Cast)
    ):
        self.unsupported("ClickHouse may truncate percentile levels during numeric casts")
    elif _is_percentile_array(operand):
        self.unsupported("ClickHouse quantiles do not support array inputs")
    elif operand.is_string or operand.is_type(*exp.DataType.TEXT_TYPES):
        self.unsupported("ClickHouse quantiles do not support strings")
    elif operand.is_type(
        exp.DType.DATE32,
        exp.DType.TIME,
        exp.DType.TIMETZ,
        exp.DType.TIMESTAMPLTZ,
        exp.DType.TIMESTAMP_MS,
        exp.DType.TIMESTAMP_NS,
        exp.DType.TIMESTAMP_S,
    ):
        self.unsupported("ClickHouse quantiles do not support this temporal type")
    elif not discrete and operand.is_type(*exp.DataType.TEMPORAL_TYPES):
        # Native median is approximate but preserves dates and timestamps.
        if isinstance(func, exp.Median):
            return self.func("medianOrNull", arg)
        self.unsupported("ClickHouse continuous percentiles do not preserve temporal types")
    elif isinstance(expression.parent, exp.RespectNulls):
        self.unsupported("ClickHouse percentiles do not support RESPECT NULLS")
    elif discrete and (
        desc or (not order and not numeric_level and _is_negative_discrete_level(level))
    ):
        # Complementing the level selects the wrong rank when level * count is integral.
        self.unsupported("ClickHouse does not support descending discrete percentiles")
    else:
        # OrNull preserves NULL on empty input instead of returning NaN or zero.
        name = "quantileExactWeightedOrNull" if discrete else "quantileExactInclusiveOrNull"
        if distinct:
            name += "Distinct"

        condition = None if numeric_level else self.func("isNotNull", level)
        if desc:
            level = 1 - level
        elif not discrete and not order and not numeric_level:
            # DuckDB's unordered quantile level can be a negative constant expression.
            level = self.func("if", level < 0, 1 + level, level)
        if condition:
            # ClickHouse rejects NULL parameters. Skip all rows so OrNull returns NULL.
            level = self.func("ifNull", level, "0")
            if isinstance(expression.parent, exp.Filter):
                # FILTER already adds If, and ClickHouse rejects nested If combinators.
                value = self.func("if", condition, value, "NULL")
                condition = None
            else:
                name += "If"

        quantile = self.func(name, level)
        if discrete:
            return self.func(quantile, value, "1", condition)

        # Inclusive rejects Decimal and wide integers, including those behind untyped columns.
        if not operand.is_number and not operand.is_type(
            exp.DType.TINYINT,
            exp.DType.SMALLINT,
            exp.DType.INT,
            exp.DType.BIGINT,
            exp.DType.UTINYINT,
            exp.DType.USMALLINT,
            exp.DType.UINT,
            exp.DType.UBIGINT,
            *exp.DataType.FLOAT_TYPES,
        ):
            if not distinct:
                return self.func(quantile, self.func("toFloat64", value), condition)

            # Casting before DISTINCT can merge different values, so leave unknown inputs native.
            if operand.type and not operand.is_type(exp.DType.UNKNOWN):
                self.unsupported(
                    "ClickHouse cannot safely convert DISTINCT percentile inputs to Float64"
                )
        return self.func(quantile, value, condition)

    if isinstance(expression, exp.WithinGroup):
        return self.withingroup_sql(expression)
    return self.function_fallback_sql(expression)


def _datetime_delta_sql(name: str) -> t.Callable[[generator.Generator, DATETIME_DELTA], str]:
    def _delta_sql(self: generator.Generator, expression: DATETIME_DELTA) -> str:
        if not expression.unit:
            return rename_func(name)(self, expression)

        return self.func(
            name,
            unit_to_var(expression),
            expression.expression,
            expression.this,
            expression.args.get("zone"),
        )

    return _delta_sql


def _timestrtotime_sql(self: ClickHouseGenerator, expression: exp.TimeStrToTime):
    ts = expression.this

    tz = expression.args.get("zone")
    if tz and isinstance(ts, exp.Literal):
        # Clickhouse will not accept timestamps that include a UTC offset, so we must remove them.
        # The first step to removing is parsing the string with `datetime.datetime.fromisoformat`.
        #
        # In python <3.11, `fromisoformat()` can only parse timestamps of millisecond (3 digit)
        # or microsecond (6 digit) precision. It will error if passed any other number of fractional
        # digits, so we extract the fractional seconds and pad to 6 digits before parsing.
        ts_string = ts.name.strip()

        # separate [date and time] from [fractional seconds and UTC offset]
        ts_parts = ts_string.split(".")
        if len(ts_parts) == 2:
            # separate fractional seconds and UTC offset
            offset_sep = "+" if "+" in ts_parts[1] else "-"
            ts_frac_parts = ts_parts[1].split(offset_sep)
            num_frac_parts = len(ts_frac_parts)

            # pad to 6 digits if fractional seconds present
            ts_frac_parts[0] = ts_frac_parts[0].ljust(6, "0")
            ts_string = "".join(
                [
                    ts_parts[0],  # date and time
                    ".",
                    ts_frac_parts[0],  # fractional seconds
                    offset_sep if num_frac_parts > 1 else "",
                    ts_frac_parts[1] if num_frac_parts > 1 else "",  # utc offset (if present)
                ]
            )

        # return literal with no timezone, eg turn '2020-01-01 12:13:14-08:00' into '2020-01-01 12:13:14'
        # this is because Clickhouse encodes the timezone as a data type parameter and throws an error if
        # it's part of the timestamp string
        ts_without_tz = (
            datetime.datetime.fromisoformat(ts_string).replace(tzinfo=None).isoformat(sep=" ")
        )
        ts = exp.Literal.string(ts_without_tz)

    # Non-nullable DateTime64 with microsecond precision
    expressions = [exp.DataTypeParam(this=tz)] if tz else []
    datatype = exp.DType.DATETIME64.into_expr(
        expressions=[exp.DataTypeParam(this=exp.Literal.number(6)), *expressions],
        nullable=False,
    )

    return self.sql(exp.cast(ts, datatype, dialect=self.dialect))


def _map_sql(self: ClickHouseGenerator, expression: exp.Map | exp.VarMap) -> str:
    if not (expression.parent and expression.parent.arg_key == "settings"):
        return _lower_func(var_map_sql(self, expression))

    keys = expression.args.get("keys")
    values = expression.args.get("values")

    if not isinstance(keys, exp.Array) or not isinstance(values, exp.Array):
        self.unsupported("Cannot convert array columns into map.")
        return ""

    args = []
    for key, value in zip(keys.expressions, values.expressions):
        args.append(f"{self.sql(key)}: {self.sql(value)}")

    csv_args = ", ".join(args)

    return f"{{{csv_args}}}"


def _json_cast_sql(self: ClickHouseGenerator, expression: exp.JSONCast) -> str:
    this = self.sql(expression, "this")
    to = expression.to
    to_sql = self.sql(to)

    if to.expressions:
        to_sql = self.sql(exp.to_identifier(to_sql))

    return f"{this}.:{to_sql}"


class ClickHouseGenerator(generator.Generator):
    BYTE_STRING_FUNCTION = "unhex"
    SELECT_KINDS = ()
    TRY_SUPPORTED = False
    SUPPORTS_UESCAPE = False
    SUPPORTS_DECODE_CASE = False
    SUPPORTS_NESTED_JSON_SELECT = True

    AFTER_HAVING_MODIFIER_TRANSFORMS = generator.AFTER_HAVING_MODIFIER_TRANSFORMS

    QUERY_HINTS = False
    STRUCT_DELIMITER = ("(", ")")
    NVL2_SUPPORTED = False
    ALTER_SET_TYPE = "TYPE"
    SUPPORTS_ALTER_COLUMN_IF_EXISTS = True
    TABLESAMPLE_REQUIRES_PARENS = False
    TABLESAMPLE_SIZE_IS_ROWS = False
    TABLESAMPLE_KEYWORDS = "SAMPLE"
    LAST_DAY_SUPPORTS_DATE_PART = False
    CAN_IMPLEMENT_ARRAY_ANY = True
    SUPPORTS_TO_NUMBER = False
    JOIN_HINTS = False
    TABLE_HINTS = False
    MATCH_CONDITION_IN_ON = True
    GROUPINGS_SEP = ""
    SET_OP_MODIFIERS = False
    SET_OP_LIMITS = True
    ARRAY_SIZE_NAME = "LENGTH"
    VARIANCE_NAME = "varSamp"
    WRAP_DERIVED_VALUES = False
    AUTO_REFRESH_BARE_INTERVALS = True

    STRING_TYPE_MAPPING: t.ClassVar = {
        exp.DType.BLOB: "String",
        exp.DType.CHAR: "String",
        exp.DType.LONGBLOB: "String",
        exp.DType.LONGTEXT: "String",
        exp.DType.MEDIUMBLOB: "String",
        exp.DType.MEDIUMTEXT: "String",
        exp.DType.TINYBLOB: "String",
        exp.DType.TINYTEXT: "String",
        exp.DType.TEXT: "String",
        exp.DType.VARBINARY: "String",
        exp.DType.VARCHAR: "String",
    }

    SUPPORTED_JSON_PATH_PARTS = {
        exp.JSONPathKey,
        exp.JSONPathRoot,
        exp.JSONPathSubscript,
    }

    TYPE_MAPPING = {
        **generator.Generator.TYPE_MAPPING,
        exp.DType.BLOB: "String",
        exp.DType.CHAR: "String",
        exp.DType.LONGBLOB: "String",
        exp.DType.LONGTEXT: "String",
        exp.DType.MEDIUMBLOB: "String",
        exp.DType.MEDIUMTEXT: "String",
        exp.DType.TINYBLOB: "String",
        exp.DType.TINYTEXT: "String",
        exp.DType.TEXT: "String",
        exp.DType.VARBINARY: "String",
        exp.DType.VARCHAR: "String",
        exp.DType.ARRAY: "Array",
        exp.DType.BOOLEAN: "Bool",
        exp.DType.BIGINT: "Int64",
        exp.DType.DATE32: "Date32",
        exp.DType.DATETIME: "DateTime",
        exp.DType.DATETIME2: "DateTime",
        exp.DType.SMALLDATETIME: "DateTime",
        exp.DType.DATETIME64: "DateTime64",
        exp.DType.DECIMAL: "Decimal",
        exp.DType.DECIMAL32: "Decimal32",
        exp.DType.DECIMAL64: "Decimal64",
        exp.DType.DECIMAL128: "Decimal128",
        exp.DType.DECIMAL256: "Decimal256",
        exp.DType.TIMESTAMP: "DateTime",
        exp.DType.TIMESTAMPNTZ: "DateTime",
        exp.DType.TIMESTAMPTZ: "DateTime",
        exp.DType.DOUBLE: "Float64",
        exp.DType.ENUM: "Enum",
        exp.DType.ENUM8: "Enum8",
        exp.DType.ENUM16: "Enum16",
        exp.DType.FIXEDSTRING: "FixedString",
        exp.DType.FLOAT: "Float32",
        exp.DType.INT: "Int32",
        exp.DType.MEDIUMINT: "Int32",
        exp.DType.INT128: "Int128",
        exp.DType.INT256: "Int256",
        exp.DType.LOWCARDINALITY: "LowCardinality",
        exp.DType.MAP: "Map",
        exp.DType.NESTED: "Nested",
        exp.DType.NOTHING: "Nothing",
        exp.DType.SMALLINT: "Int16",
        exp.DType.STRUCT: "Tuple",
        exp.DType.TINYINT: "Int8",
        exp.DType.UBIGINT: "UInt64",
        exp.DType.UINT: "UInt32",
        exp.DType.UINT128: "UInt128",
        exp.DType.UINT256: "UInt256",
        exp.DType.USMALLINT: "UInt16",
        exp.DType.UTINYINT: "UInt8",
        exp.DType.IPV4: "IPv4",
        exp.DType.IPV6: "IPv6",
        exp.DType.POINT: "Point",
        exp.DType.RING: "Ring",
        exp.DType.LINESTRING: "LineString",
        exp.DType.MULTILINESTRING: "MultiLineString",
        exp.DType.POLYGON: "Polygon",
        exp.DType.MULTIPOLYGON: "MultiPolygon",
        exp.DType.AGGREGATEFUNCTION: "AggregateFunction",
        exp.DType.SIMPLEAGGREGATEFUNCTION: "SimpleAggregateFunction",
        exp.DType.DYNAMIC: "Dynamic",
    }

    TRANSFORMS = {
        **{k: v for k, v in generator.Generator.TRANSFORMS.items() if k != exp.AutoRefreshProperty},
        exp.AnyValue: rename_func("any"),
        exp.ApproxDistinct: rename_func("uniq"),
        exp.ApproxQuantile: unsupported_args("accuracy", "weight", "error_tolerance")(
            _quantile_sql
        ),
        exp.ArrayDistinct: rename_func("arrayDistinct"),
        exp.ArrayConcat: rename_func("arrayConcat"),
        exp.ArrayContains: rename_func("has"),
        exp.ArrayFilter: lambda self, e: self.func("arrayFilter", e.expression, e.this),
        exp.Transform: lambda self, e: self.func("arrayMap", e.expression, e.this),
        exp.ArrayReverse: rename_func("arrayReverse"),
        exp.ArraySort: _array_sort_sql,
        exp.ArraySlice: rename_func("arraySlice"),
        exp.ArraySum: rename_func("arraySum"),
        exp.ArrayMax: rename_func("arrayMax"),
        exp.ArrayMin: rename_func("arrayMin"),
        exp.ArgMax: arg_max_or_min_no_count("argMax"),
        exp.ArgMin: arg_max_or_min_no_count("argMin"),
        exp.Array: inline_array_sql,
        exp.BitwiseAndAgg: rename_func("groupBitAnd"),
        exp.BitwiseOrAgg: rename_func("groupBitOr"),
        exp.BitwiseXorAgg: rename_func("groupBitXor"),
        exp.CityHash64: rename_func("cityHash64"),
        exp.CastToStrType: rename_func("CAST"),
        exp.CurrentDatabase: rename_func("CURRENT_DATABASE"),
        exp.CurrentSchemas: rename_func("CURRENT_SCHEMAS"),
        exp.CountIf: rename_func("countIf"),
        exp.CosineDistance: rename_func("cosineDistance"),
        exp.CompressColumnConstraint: lambda self, e: (
            f"CODEC({self.expressions(e, key='this', flat=True)})"
        ),
        exp.ComputedColumnConstraint: lambda self, e: (
            f"{'MATERIALIZED' if e.args.get('persisted') else 'ALIAS'} {self.sql(e, 'this')}"
        ),
        exp.CurrentDate: lambda self, e: self.func("CURRENT_DATE"),
        exp.CurrentVersion: rename_func("VERSION"),
        exp.DateAdd: _datetime_delta_sql("DATE_ADD"),
        exp.DateDiff: _datetime_delta_sql("DATE_DIFF"),
        exp.DateStrToDate: rename_func("toDate"),
        exp.DateSub: _datetime_delta_sql("DATE_SUB"),
        exp.DayOfMonth: rename_func("toDayOfMonth"),
        exp.DayOfWeekIso: rename_func("toDayOfWeek"),
        exp.DayOfYear: rename_func("toDayOfYear"),
        exp.Explode: rename_func("arrayJoin"),
        exp.FarmFingerprint: rename_func("farmFingerprint64"),
        exp.Final: lambda self, e: f"{self.sql(e, 'this')} FINAL",
        exp.IsInf: rename_func("isInfinite"),
        exp.IsNan: rename_func("isNaN"),
        exp.JarowinklerSimilarity: jarowinkler_similarity("jaroWinklerSimilarity"),
        exp.JSONCast: _json_cast_sql,
        exp.JSONExtract: json_extract_segments("JSONExtractRaw", quoted_index=False),
        exp.JSONExtractScalar: json_extract_segments("JSONExtractString", quoted_index=False),
        exp.JSONPathKey: json_path_key_only_name,
        exp.JSONPathRoot: lambda *_: "",
        exp.Length: length_or_char_length_sql,
        exp.LogicalAnd: lambda self, e: self.func("minOrNull", e.this.neq(0)),
        exp.LogicalOr: lambda self, e: self.func("maxOrNull", e.this.neq(0)),
        exp.Map: _map_sql,
        exp.Median: _percentile_sql,
        exp.Nullif: rename_func("nullIf"),
        exp.PartitionedByProperty: lambda self, e: f"PARTITION BY {self.sql(e, 'this')}",
        exp.PercentileCont: _percentile_sql,
        exp.PercentileDisc: _percentile_sql,
        exp.Pivot: no_pivot_sql,
        exp.Quantile: _quantile_sql,
        exp.WithinGroup: _percentile_sql,
        exp.RegexpLike: lambda self, e: self.func("match", e.this, e.expression),
        exp.Rand: rename_func("randCanonical"),
        exp.StartsWith: rename_func("startsWith"),
        exp.Struct: rename_func("tuple"),
        exp.Trunc: rename_func("trunc"),
        exp.EndsWith: rename_func("endsWith"),
        exp.EuclideanDistance: rename_func("L2Distance"),
        exp.StrPosition: lambda self, e: strposition_sql(
            self,
            e,
            func_name="POSITION",
            supports_position=True,
            use_ansi_position=False,
        ),
        exp.TimeToStr: lambda self, e: self.func(
            "formatDateTime",
            e.this.this if isinstance(e.this, exp.TsOrDsToTimestamp) else e.this,
            self.format_time(e),
            e.args.get("zone"),
        ),
        exp.TimeStrToTime: _timestrtotime_sql,
        exp.TimestampAdd: _datetime_delta_sql("TIMESTAMP_ADD"),
        exp.TimestampSub: _datetime_delta_sql("TIMESTAMP_SUB"),
        exp.Typeof: rename_func("toTypeName"),
        exp.VarMap: _map_sql,
        exp.Xor: lambda self, e: self.func("xor", e.this, e.expression),
        exp.MD5Digest: rename_func("MD5"),
        exp.MD5: lambda self, e: self.func("LOWER", self.func("HEX", self.func("MD5", e.this))),
        exp.SHA: lambda self, e: self.func("LOWER", self.func("HEX", self.func("SHA1", e.this))),
        exp.SHA1Digest: rename_func("SHA1"),
        exp.SHA2: lambda self, e: self.func("LOWER", self.func("HEX", sha256_sql(self, e))),
        exp.SHA2Digest: sha2_digest_sql,
        exp.Split: lambda self, e: self.func(
            "splitByString", e.args.get("expression"), e.this, e.args.get("limit")
        ),
        exp.RegexpSplit: lambda self, e: self.func(
            "splitByRegexp", e.args.get("expression"), e.this, e.args.get("limit")
        ),
        exp.UnixToTime: _unix_to_time_sql,
        exp.Trim: lambda self, e: trim_sql(self, e, default_trim_type="BOTH"),
        exp.VariancePop: rename_func("varPop"),
        exp.WeekOfYear: rename_func("toISOWeek"),
        exp.YearOfWeekIso: rename_func("toISOYear"),
        exp.SchemaCommentProperty: lambda self, e: self.naked_property(e),
        exp.Stddev: rename_func("stddevSamp"),
        exp.Chr: rename_func("CHAR"),
        exp.Lag: rename_func("lag"),
        exp.Lead: rename_func("lead"),
        exp.Levenshtein: unsupported_args("ins_cost", "del_cost", "sub_cost", "max_dist")(
            rename_func("editDistance")
        ),
        exp.ParseDatetime: lambda self, e: self.func(
            "parseDateTime", e.this, self.format_time(e), e.args.get("zone")
        ),
    }

    PROPERTIES_LOCATION = {
        **generator.Generator.PROPERTIES_LOCATION,
        exp.AutoRefreshProperty: exp.Properties.Location.POST_NAME,
        exp.DefinerProperty: exp.Properties.Location.POST_SCHEMA,
        exp.OnCluster: exp.Properties.Location.POST_NAME,
        exp.PartitionedByProperty: exp.Properties.Location.POST_SCHEMA,
        exp.ToTableProperty: exp.Properties.Location.POST_NAME,
        exp.UuidProperty: exp.Properties.Location.POST_NAME,
        exp.VolatileProperty: exp.Properties.Location.UNSUPPORTED,
    }

    # There's no list in docs, but it can be found in Clickhouse code
    # see `ClickHouse/src/Parsers/ParserCreate*.cpp`
    ON_CLUSTER_TARGETS: t.ClassVar = {
        "SCHEMA",  # Transpiled CREATE SCHEMA may have OnCluster property set
        "DATABASE",
        "TABLE",
        "VIEW",
        "DICTIONARY",
        "INDEX",
        "FUNCTION",
        "NAMED COLLECTION",
    }

    # https://clickhouse.com/docs/en/sql-reference/data-types/nullable
    NON_NULLABLE_TYPES: t.ClassVar = {
        exp.DType.ARRAY,
        exp.DType.MAP,
        exp.DType.STRUCT,
        exp.DType.POINT,
        exp.DType.RING,
        exp.DType.LINESTRING,
        exp.DType.MULTILINESTRING,
        exp.DType.POLYGON,
        exp.DType.MULTIPOLYGON,
    }

    def dayofweek_sql(self, expression: exp.DayOfWeek) -> str:
        return self.func(
            "toDayOfWeek", expression.this, "2" if expression.args.get("zero_based") else "3"
        )

    def arrayremove_sql(self, expression: exp.ArrayRemove) -> str:
        return remove_from_array_using_filter(
            self,
            expression,
            keep=lambda element, target: exp.ArrayContains(
                this=exp.array(target), expression=element
            ).not_(),
            supports_nullable_arrays=False,
        )

    def dot_sql(self, expression: exp.Dot) -> str:
        if depth := expression.args.get("subcolumn_depth"):
            root: exp.Expr = expression
            fields: list[str] = []
            while isinstance(root, exp.Dot) and len(fields) < depth:
                fields.append(root.expression.name)
                root = root.this

            # expr.a.b performs two lookups, while a column path resolves the entire subcolumn.
            if len(fields) == depth and not isinstance(root, exp.Column):
                return self.func(
                    "getSubcolumn", root, exp.Literal.string(".".join(reversed(fields)))
                )

        return super().dot_sql(expression)

    @unsupported_args("json_scope")
    def contains_sql(self, expression: exp.Contains) -> str:
        # ClickHouse has no CONTAINS; keep the parentheses only where the parent needs them
        result = exp.paren(
            exp.StrPosition(this=expression.this, substr=expression.expression) > 0, copy=False
        )
        result.parent = expression.parent
        return self.sql(simplify_parens(result, self.dialect))

    def groupconcat_sql(self, expression: exp.GroupConcat) -> str:
        this = expression.this
        separator = expression.args.get("separator")

        if isinstance(this, exp.Limit) and this.this:
            limit = this
            this = limit.this.pop()
            return self.sql(
                exp.ParameterizedAgg(
                    this="groupConcat",
                    params=[this],
                    expressions=[separator, limit.expression],
                )
            )

        if separator:
            return self.sql(
                exp.ParameterizedAgg(
                    this="groupConcat",
                    params=[this],
                    expressions=[separator],
                )
            )

        return self.func("groupConcat", this)

    def select_sql(self, expression: exp.Select) -> str:
        limit = expression.args.get("limit")
        if isinstance(limit, exp.Fetch) and not expression.args.get("order"):
            count = limit.args.get("count")
            expression.set(
                "limit", exp.Limit(expression=count if count is not None else exp.Literal.number(1))
            )
        return super().select_sql(expression)

    def offset_sql(self, expression: exp.Offset) -> str:
        offset = super().offset_sql(expression)

        # OFFSET ... FETCH syntax requires a "ROW" or "ROWS" keyword
        # https://clickhouse.com/docs/sql-reference/statements/select/offset
        parent = expression.parent
        if isinstance(parent, exp.Select) and isinstance(parent.args.get("limit"), exp.Fetch):
            offset = f"{offset} ROWS"

        return offset

    def strtodate_sql(self, expression: exp.StrToDate) -> str:
        strtodate_sql = self.function_fallback_sql(expression)

        if not isinstance(expression.parent, exp.Cast):
            # StrToDate returns DATEs in other dialects (eg. postgres), so
            # this branch aims to improve the transpilation to clickhouse
            return self.cast_sql(exp.cast(expression, "DATE"))

        return strtodate_sql

    def cast_sql(self, expression: exp.Cast, safe_prefix: str | None = None) -> str:
        this = expression.this

        if isinstance(this, exp.StrToDate) and expression.to == exp.DType.DATETIME.into_expr():
            return self.sql(this)

        this = this.unnest()
        if (
            isinstance(this, exp.JSONExtract)
            and this.args.get("requires_json")
            and expression.to.is_type(*exp.DataType.TEXT_TYPES)
        ):
            return self.func("JSONExtract", this, exp.Literal.string("Nullable(String)"))

        return super().cast_sql(expression, safe_prefix=safe_prefix)

    def trycast_sql(self, expression: exp.TryCast) -> str:
        dtype = expression.to
        if not dtype.is_type(*self.NON_NULLABLE_TYPES, check_nullable=True):
            # Casting x into Nullable(T) appears to behave similarly to TRY_CAST(x AS T)
            dtype.set("nullable", True)

        return super().cast_sql(expression)

    def _jsonpathsubscript_sql(self, expression: exp.JSONPathSubscript) -> str:
        this = self.json_path_part(expression.this)
        return str(int(this) + 1) if is_int(this) else this

    def likeproperty_sql(self, expression: exp.LikeProperty) -> str:
        return f"AS {self.sql(expression, 'this')}"

    def _any_to_has(
        self,
        expression: exp.EQ | exp.NEQ,
        default: t.Callable[[t.Any], str],
        prefix: str = "",
    ) -> str:
        if isinstance(expression.left, exp.Any):
            arr = expression.left
            this = expression.right
        elif isinstance(expression.right, exp.Any):
            arr = expression.right
            this = expression.left
        else:
            return default(expression)

        if isinstance(arr.this, exp.Query):
            return default(expression)

        return prefix + self.func("has", arr.this.unnest(), this)

    def eq_sql(self, expression: exp.EQ) -> str:
        return self._any_to_has(expression, super().eq_sql)

    def neq_sql(self, expression: exp.NEQ) -> str:
        return self._any_to_has(expression, super().neq_sql, "NOT ")

    def regexpcount_sql(self, expression: exp.RegexpCount) -> str:
        this = expression.this
        pattern = expression.expression
        position = expression.args.get("position")
        parameters = expression.args.get("parameters")

        if position:
            # SUBSTRING counts bytes in ClickHouse, the position counts characters
            this = self.func("substringUTF8", this, position)

        if parameters:
            flags = parameters.name if parameters.is_string else ""
            if not parameters.is_string or set(flags) - set("cims"):
                self.unsupported("Only literal 'c', 'i', 'm' and 's' regexp flags are supported")
            # "c" (case-sensitive) is the default, and the last of "c" and "i" wins
            if flags.rfind("c") > flags.rfind("i"):
                flags = flags.replace("i", "")
            flags = "".join(f for f in flags if f in "ims")
            if flags:
                # countMatches has no flags argument, so they are embedded in the pattern
                pattern = self.func("CONCAT", exp.Literal.string(f"(?{flags})"), pattern)

        return self.func("countMatches", this, pattern)

    def regexpilike_sql(self, expression: exp.RegexpILike) -> str:
        # Manually add a flag to make the search case-insensitive
        regex = self.func("CONCAT", "'(?i)'", expression.expression)
        return self.func("match", expression.this, regex)

    def datatype_sql(self, expression: exp.DataType) -> str:
        # String is the standard ClickHouse type, every other variant is just an alias.
        # Additionally, any supplied length parameter will be ignored.
        #
        # https://clickhouse.com/docs/en/sql-reference/data-types/string
        if expression.this in self.STRING_TYPE_MAPPING:
            dtype = "String"
        else:
            dtype = super().datatype_sql(expression)

        # This section changes the type to `Nullable(...)` if the following conditions hold:
        # - It's marked as nullable - this ensures we won't wrap ClickHouse types with `Nullable`
        #   and change their semantics
        # - It's not the key type of a `Map`. This is because ClickHouse enforces the following
        #   constraint: "Type of Map key must be a type, that can be represented by integer or
        #   String or FixedString (possibly LowCardinality) or UUID or IPv6"
        # - It's not a composite type, e.g. `Nullable(Array(...))` is not a valid type
        parent = expression.parent
        nullable = expression.args.get("nullable")
        if nullable is True or (
            nullable is None
            and not (
                isinstance(parent, exp.DataType)
                and parent.is_type(exp.DType.MAP, check_nullable=True)
                and expression.index in (None, 0)
            )
            and not expression.is_type(*self.NON_NULLABLE_TYPES, check_nullable=True)
        ):
            dtype = f"Nullable({dtype})"

        return dtype

    def cte_sql(self, expression: exp.CTE) -> str:
        if expression.args.get("scalar"):
            this = self.sql(expression, "this")
            alias = self.sql(expression, "alias")
            return f"{this} AS {alias}"

        return super().cte_sql(expression)

    def after_limit_modifiers(self, expression: exp.Expr) -> list[str]:
        return super().after_limit_modifiers(expression) + [
            (
                self.seg("SETTINGS ") + self.expressions(expression, key="settings", flat=True)
                if expression.args.get("settings")
                else ""
            ),
            (
                self.seg("FORMAT ") + self.sql(expression, "format")
                if expression.args.get("format")
                else ""
            ),
        ]

    def placeholder_sql(self, expression: exp.Placeholder) -> str:
        return f"{{{expression.name}: {self.sql(expression, 'kind')}}}"

    def oncluster_sql(self, expression: exp.OnCluster) -> str:
        return f"ON CLUSTER {self.sql(expression, 'this')}"

    def _refresh_interval_sql(self, expression: exp.Expr) -> str:
        if isinstance(expression, exp.Add):
            return f"{self._refresh_interval_sql(expression.this)} {self._refresh_interval_sql(expression.expression)}"
        return self.sql(expression.assert_is(exp.Interval))

    def autorefreshproperty_sql(self, expression: exp.AutoRefreshProperty) -> str:
        cadence = self.sql(expression, "cadence")
        interval = expression.this
        schedule = (
            f" {cadence} {self._refresh_interval_sql(interval)}" if cadence and interval else ""
        )
        offset = expression.args.get("offset")
        offset = f" OFFSET {self._refresh_interval_sql(offset)}" if offset else ""
        randomize = expression.args.get("randomize")
        randomize = f" RANDOMIZE FOR {self._refresh_interval_sql(randomize)}" if randomize else ""
        dependencies = self.expressions(expression, flat=True)
        dependencies = f" DEPENDS ON {dependencies}" if dependencies else ""
        settings = self.sql(expression, "settings")
        settings = f" {settings}" if settings else ""
        append = " APPEND" if expression.args.get("append") else ""

        return f"REFRESH{schedule}{offset}{randomize}{dependencies}{settings}{append}"

    def createable_sql(self, expression: exp.Create, locations: defaultdict) -> str:
        if expression.kind in self.ON_CLUSTER_TARGETS and locations.get(
            exp.Properties.Location.POST_NAME
        ):
            this_name = self.sql(
                expression.this if isinstance(expression.this, exp.Schema) else expression,
                "this",
            )
            this_properties = " ".join(
                [self.sql(prop) for prop in locations[exp.Properties.Location.POST_NAME]]
            )
            this_schema = self.schema_columns_sql(expression.this)
            this_schema = f"{self.sep()}{this_schema}" if this_schema else ""

            return f"{this_name}{self.sep()}{this_properties}{this_schema}"

        return super().createable_sql(expression, locations)

    def create_sql(self, expression: exp.Create) -> str:
        # The comment property comes last in CTAS statements, i.e. after the query
        query = expression.expression
        if isinstance(query, exp.Query):
            comment_prop = expression.find(exp.SchemaCommentProperty)
            if comment_prop:
                comment_prop.pop()
                if not isinstance(query, exp.Subquery):
                    query.replace(exp.paren(query))
        else:
            comment_prop = None

        create_sql = super().create_sql(expression)

        comment_sql = self.sql(comment_prop)
        comment_sql = f" {comment_sql}" if comment_sql else ""

        return f"{create_sql}{comment_sql}"

    def prewhere_sql(self, expression: exp.PreWhere) -> str:
        this = self.indent(self.sql(expression, "this"))
        return f"{self.seg('PREWHERE')}{self.sep()}{this}"

    def indexcolumnconstraint_sql(self, expression: exp.IndexColumnConstraint) -> str:
        this = self.sql(expression, "this")
        this = f" {this}" if this else ""
        expr = self.sql(expression, "expression")
        expr = f" {expr}" if expr else ""
        index_type = self.sql(expression, "index_type")
        index_type = f" TYPE {index_type}" if index_type else ""
        granularity = self.sql(expression, "granularity")
        granularity = f" GRANULARITY {granularity}" if granularity else ""

        return f"INDEX{this}{expr}{index_type}{granularity}"

    def partition_sql(self, expression: exp.Partition) -> str:
        return f"PARTITION {self.expressions(expression, flat=True)}"

    def partitionid_sql(self, expression: exp.PartitionId) -> str:
        return f"ID {self.sql(expression.this)}"

    def replacepartition_sql(self, expression: exp.ReplacePartition) -> str:
        return f"REPLACE {self.sql(expression.expression)} FROM {self.sql(expression, 'source')}"

    def projectiondef_sql(self, expression: exp.ProjectionDef) -> str:
        return f"PROJECTION {self.sql(expression.this)} {self.wrap(expression.expression)}"

    def is_sql(self, expression: exp.Is) -> str:
        is_sql = super().is_sql(expression)

        if isinstance(expression.parent, exp.Not):
            # value IS NOT NULL -> NOT (value IS NULL)
            is_sql = self.wrap(is_sql)

        return is_sql

    def in_sql(self, expression: exp.In) -> str:
        in_sql = super().in_sql(expression)

        if isinstance(expression.parent, exp.Not) and expression.args.get("is_global"):
            in_sql = in_sql.replace("GLOBAL IN", "GLOBAL NOT IN", 1)

        return in_sql

    def not_sql(self, expression: exp.Not) -> str:
        if isinstance(expression.this, exp.In):
            if expression.this.args.get("is_global"):
                # let `GLOBAL IN` child interpose `NOT`
                return self.sql(expression, "this")

            expression.set("this", exp.paren(expression.this, copy=False))

        return super().not_sql(expression)

    def values_sql(self, expression: exp.Values, values_as_table: bool = True) -> str:
        # If the VALUES clause contains tuples of expressions, we need to treat it
        # as a table since Clickhouse will automatically alias it as such.
        alias = expression.args.get("alias")

        if alias and alias.args.get("columns") and expression.expressions:
            values = expression.expressions[0].expressions
            values_as_table = any(isinstance(value, exp.Tuple) for value in values)
        else:
            values_as_table = True

        # An unparenthesized VALUES in FROM is the values() table function, which takes a single
        # argument list, so a multi-row VALUES relation must be parenthesized to parse
        if (
            values_as_table
            and len(expression.expressions) > 1
            and (alias or isinstance(expression.parent, (exp.From, exp.Join, exp.Table)))
        ):
            values = f"(VALUES{self.seg('')}{self.expressions(expression)})"
            values = self.query_modifiers(expression, values)
            pivots = self.expressions(expression, key="pivots", sep="", flat=True)
            alias_sql = self.sql(alias)
            return f"{values} AS {alias_sql}{pivots}" if alias_sql else f"{values}{pivots}"

        return super().values_sql(expression, values_as_table=values_as_table)

    def timestamptrunc_sql(self, expression: exp.DateTrunc | exp.TimestampTrunc) -> str:
        unit = weekstart_unit_to_str(self, expression)
        # https://clickhouse.com/docs/whats-new/changelog/2023#improvement
        if self.dialect.version < (23, 12) and unit and unit.is_string:
            unit = exp.Literal.string(unit.name.lower())
        return self.func("dateTrunc", unit, expression.this, expression.args.get("zone"))

    def datetrunc_sql(self, expression: exp.DateTrunc) -> str:
        return self.timestamptrunc_sql(expression)

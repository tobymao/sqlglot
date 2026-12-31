from __future__ import annotations

import re
import typing as t
from decimal import Decimal
from fractions import Fraction

from sqlglot import exp, generator, transforms
from sqlglot.dialects.dialect import (
    arg_max_or_min_no_count,
    array_sort_order,
    date_add_interval_sql,
    datestrtodate_sql,
    filter_array_using_unnest,
    generate_series_sql,
    if_sql,
    inline_array_unless_query,
    is_wall_clock_at_time_zone,
    max_or_greatest,
    min_or_least,
    no_filter_sql,
    no_ilike_sql,
    regexp_replace_sql,
    rename_func,
    session_at_time_zone_sql,
    sha256_sql,
    timestrtotime_sql,
    ts_or_ds_add_cast,
    unit_to_var,
    strposition_sql,
    groupconcat_sql,
    sha2_digest_sql,
)
from sqlglot.errors import ErrorLevel
from sqlglot.generator import unsupported_args
from sqlglot.helper import seq_get
from sqlglot.optimizer.scope import find_in_scope
from sqlglot.typing import TIMESTAMP_EXPRESSIONS

if t.TYPE_CHECKING:
    from sqlglot.dialects.dialect import DialectType

JSON_EXTRACT_TYPE = t.Union[exp.JSONExtract, exp.JSONExtractScalar, exp.JSONExtractArray]

DQUOTES_ESCAPING_JSON_FUNCTIONS = ("JSON_QUERY", "JSON_VALUE", "JSON_QUERY_ARRAY")

# BigQuery's DATE_ADD, DATE_SUB, TIMESTAMP_TRUNC, TIMESTAMP_ADD and TIMESTAMP_SUB return their first
# argument's type, as parentheses do
FIRST_ARG_TYPED = (
    exp.Paren,
    exp.DateAdd,
    exp.DateSub,
    exp.TimestampTrunc,
    exp.TimestampAdd,
    exp.TimestampSub,
)

# Expressions BigQuery writes as a TIMESTAMP, e.g. AT TIME ZONE as TIMESTAMP(DATETIME(x, zone))
TIMESTAMP_TYPED = (exp.AtTimeZone, *TIMESTAMP_EXPRESSIONS)

# Types BigQuery writes as DATETIME and as TIMESTAMP
ZONELESS_TYPES = {exp.DType.DATETIME, exp.DType.TIMESTAMP, exp.DType.TIMESTAMPNTZ}
ZONED_TYPES = {exp.DType.TIMESTAMPTZ, exp.DType.TIMESTAMPLTZ}

# Types whose values have no instant
WALL_CLOCK_TYPES = {exp.DType.DATE, exp.DType.TIME, *ZONELESS_TYPES}

# Zones without daylight saving, whose hours never repeat or get skipped
FIXED_ZONE_RE = re.compile(r"(Etc/)?(UTC|GMT)|[+-]\d{2}:\d{2}")


def _cast_zoneless_operand(expression: exp.Binary) -> None:
    # BigQuery can't compare a DATETIME with a TIMESTAMP, while engines like Trino read the
    # zoneless side in the session time zone. When both sides' types are known, e.g. from
    # annotate_types, the DATETIME side is cast to TIMESTAMP, which BigQuery reads as UTC
    left, right = expression.this, expression.expression
    left_type, right_type = left.type, right.type
    if left_type is None or right_type is None:
        return

    if left_type.this in ZONELESS_TYPES and right_type.this in ZONED_TYPES:
        expression.set("this", exp.cast(left, exp.DType.TIMESTAMPTZ, copy=False))
    elif left_type.this in ZONED_TYPES and right_type.this in ZONELESS_TYPES:
        expression.set("expression", exp.cast(right, exp.DType.TIMESTAMPTZ, copy=False))


def _comparison_sql(op: str) -> t.Callable[[BigQueryGenerator, exp.Binary], str]:
    def _sql(self: BigQueryGenerator, expression: exp.Binary) -> str:
        _cast_zoneless_operand(expression)
        return self.binary(expression, op)

    return _sql


# DATE_DIFF parts that BigQuery only takes for DATE or DATETIME operands
DATE_DIFF_DATETIME_UNITS = {"WEEK", "ISOWEEK", "MONTH", "QUARTER", "YEAR", "ISOYEAR"}

# Expressions BigQuery writes as a DATETIME, e.g. DATETIME(x)
DATETIME_TYPED = (exp.CurrentDatetime, exp.TsOrDsToDatetime)


def _is_timestamp(node: exp.Expr) -> bool:
    while isinstance(node, FIRST_ARG_TYPED):
        node = node.this
    # TIME_STR_TO_TIME is written as CAST(x AS DATETIME) without a zone, whatever its type
    if isinstance(node, exp.TimeStrToTime):
        return bool(node.args.get("zone"))
    return isinstance(node, TIMESTAMP_TYPED) or node.is_type(exp.DType.TIMESTAMPTZ)


def _datetime_operand(expression: exp.Expr, dialect: DialectType) -> exp.Expr:
    if (
        isinstance(expression, DATETIME_TYPED)
        or expression.is_type(exp.DType.DATETIME)
        # TIME_STR_TO_TIME is written as CAST(x AS DATETIME) without a zone
        or (isinstance(expression, exp.TimeStrToTime) and not expression.args.get("zone"))
    ):
        return expression
    return exp.cast(expression, exp.DType.DATETIME, dialect=dialect)


def _week_start_unit(unit: exp.Expr) -> exp.Expr:
    # A bare WEEK unit starts on Monday, but BigQuery's bare WEEK starts on Sunday
    if isinstance(unit, (exp.Var, exp.Literal)) and unit.name.upper() == "WEEK":
        return exp.WeekStart(this=exp.var("MONDAY"))
    return unit


def _trunc_sql(self: BigQueryGenerator, expression: exp.TimestampTrunc | exp.DatetimeTrunc) -> str:
    unit = expression.unit
    return self.func(
        expression.sql_name(),
        expression.this,
        _week_start_unit(unit) if unit else None,
        expression.args.get("zone"),
    )


def _derived_table_values_to_unnest(self: BigQueryGenerator, expression: exp.Values) -> str:
    if not expression.find_ancestor(exp.From, exp.Join):
        return self.values_sql(expression)

    structs = []
    alias = expression.args.get("alias")
    for tup in expression.find_all(exp.Tuple):
        field_aliases = (
            alias.columns
            if alias and alias.columns
            else (f"_c{i}" for i in range(len(tup.expressions)))
        )
        expressions = [
            exp.PropertyEQ(this=exp.to_identifier(name), expression=fld)
            for name, fld in zip(field_aliases, tup.expressions)
        ]
        structs.append(exp.Struct(expressions=expressions))

    # Due to `UNNEST_COLUMN_ONLY`, it is expected that the table alias be contained in the columns expression
    alias_name_only = exp.TableAlias(columns=[alias.this]) if alias else None
    return self.unnest_sql(
        exp.Unnest(expressions=[exp.array(*structs, copy=False)], alias=alias_name_only)
    )


def _returnsproperty_sql(self: BigQueryGenerator, expression: exp.ReturnsProperty) -> str:
    this = expression.this
    if isinstance(this, exp.Schema):
        this = f"{self.sql(this, 'this')} <{self.expressions(this)}>"
    else:
        this = self.sql(this)
    return f"RETURNS {this}"


def _create_sql(self: BigQueryGenerator, expression: exp.Create) -> str:
    returns = expression.find(exp.ReturnsProperty)
    if expression.kind == "FUNCTION" and returns and returns.args.get("is_table"):
        expression.set("kind", "TABLE FUNCTION")

        if isinstance(expression.expression, (exp.Subquery, exp.Literal)):
            expression.set("expression", expression.expression.this)

    return self.create_sql(expression)


# https://issuetracker.google.com/issues/162294746
# workaround for bigquery bug when grouping by an expression and then ordering
# WITH x AS (SELECT 1 y)
# SELECT y + 1 z
# FROM x
# GROUP BY x + 1
# ORDER by z
def _alias_ordered_group(expression: exp.Expr) -> exp.Expr:
    if isinstance(expression, exp.Select):
        group = expression.args.get("group")
        order = expression.args.get("order")

        if group and order:
            aliases = {
                select.this: select.args["alias"]
                for select in expression.selects
                if isinstance(select, exp.Alias)
            }

            for grouped in group.expressions:
                if grouped.is_int:
                    continue
                alias = aliases.get(grouped)
                if alias:
                    grouped.replace(exp.column(alias))

    return expression


def _is_value_window(window: exp.Window) -> bool:
    func = window.this
    if isinstance(func, (exp.IgnoreNulls, exp.RespectNulls)):
        func = func.this
    return isinstance(func, (exp.FirstValue, exp.LastValue, exp.NthValue))


def _nondefault_null_order(ordered: exp.Expr) -> bool:
    # BigQuery sorts NULLs first in ascending order and last in descending order.
    return isinstance(ordered, exp.Ordered) and bool(ordered.args.get("nulls_first")) == bool(
        ordered.args.get("desc")
    )


def _inline_value_window_order(window: exp.Window, inherited: exp.Window) -> bool:
    order = inherited.args.get("order") or window.args.get("order")
    spec = window.args.get("spec") or inherited.args.get("spec")
    return bool(
        order
        and _is_value_window(window)
        and (not spec or spec.text("kind").upper() == "RANGE")
        and any(_nondefault_null_order(key) for key in order.expressions)
    )


def _unnest_explode_generate_series(expression: exp.Expr) -> exp.Expr:
    """
    Rewrites exploding GENERATE_SERIES projections into table references, e.g.

        SELECT GENERATE_SERIES(1, 2) AS x           -> SELECT x FROM GENERATE_SERIES(1, 2) AS x
        SELECT y, GENERATE_SERIES(1, 2) AS x FROM t -> SELECT y, x FROM t CROSS JOIN GENERATE_SERIES(1, 2) AS x

    since BigQuery can't explode in the projection and must unnest it in the FROM clause instead.
    The resulting table reference is unnested downstream by `transforms.unnest_generate_series`.
    """
    if isinstance(expression, exp.Select):
        for projection in expression.selects:
            if isinstance(series := projection.unalias(), exp.ExplodingGenerateSeries):
                column_name = projection.output_name or "_gen_series_value"

                projection.replace(exp.column(column_name))
                table = exp.Table(
                    this=series, alias=exp.TableAlias(this=exp.to_identifier(column_name))
                )

                if expression.args.get("from_"):
                    expression.join(table, copy=False, join_type="CROSS")
                else:
                    expression.set("from_", exp.From(this=table))

    return expression


def _add_single_row_source(expression: exp.Expr) -> exp.Expr:
    """
    BigQuery rejects a query without a FROM clause when it has a WHERE, GROUP BY, HAVING, QUALIFY,
    ORDER BY or WINDOW clause, SELECT DISTINCT, or an aggregate or analytic function, so we add a
    single-row source, e.g. `SELECT COUNT(*)` becomes `SELECT COUNT(*) FROM (SELECT 1)`. The
    source must stay unaliased, otherwise it captures correlated references meant for the outer
    query.
    """
    if not isinstance(expression, exp.Select) or expression.args.get("from_"):
        return expression

    if any(
        expression.args.get(arg)
        for arg in ("where", "group", "having", "qualify", "order", "distinct", "windows")
    ) or any(find_in_scope(p, exp.AggFunc, exp.Window) for p in expression.expressions):
        expression.set("from_", exp.From(this=exp.select("1").subquery()))

    return expression


def _array_contains_sql(self: BigQueryGenerator, expression: exp.ArrayContains) -> str:
    return self.sql(
        exp.Exists(
            this=exp.select("1")
            .from_(exp.Unnest(expressions=[expression.left]).as_("_unnest", table=["_col"]))
            .where(exp.column("_col").eq(expression.right))
        )
    )


def _widen_decimal(expression: exp.Expr) -> exp.Expr:
    # NUMERIC holds at most 29 integer and 9 fractional digits, e.g. DECIMAL(38, 0) needs BIGNUMERIC
    for node in expression.find_all(exp.DataType):
        if node.is_type(exp.DType.DECIMAL) and node.expressions:
            precision, *rest = (param.this for param in node.expressions)
            scale = rest[0] if rest else exp.Literal.number(0)
            if precision.is_int and scale.is_int:
                scale_digits = int(scale.name)
                if int(precision.name) - scale_digits > 29 or scale_digits > 9:
                    node.set("this", exp.DType.BIGDECIMAL)
    return expression


def _extract_part(part: str) -> t.Callable[[BigQueryGenerator, exp.Func], str]:
    return lambda self, e: self.sql(exp.func("EXTRACT", exp.var(part), e.this, copy=False))


def _day_of_week_iso_sql(self: BigQueryGenerator, expression: exp.DayOfWeekIso) -> str:
    # DAYOFWEEK is Sunday=1..Saturday=7, ISO is Monday=1..Sunday=7
    template: exp.Expr = exp.maybe_parse("(MOD(EXTRACT(DAYOFWEEK FROM :this) + 5, 7) + 1)")
    return self.sql(exp.replace_placeholders(template, this=expression.this))


def _array_agg_fold_sql(
    self: BigQueryGenerator, expression: exp.ArrayDistinct | exp.ArraySort
) -> str:
    distinct = False
    ignore_nulls = False
    sort: exp.ArraySort | None = None
    agg: exp.Expr = expression
    while isinstance(agg, (exp.ArrayDistinct, exp.ArraySort)) and not agg.expression:
        if isinstance(agg, exp.ArrayDistinct):
            distinct = True
            ignore_nulls |= agg.args.get("check_null") is False
        elif sort is None:
            sort = agg
        agg = agg.this

    order = array_sort_order(sort) if sort else None

    condition = None
    if isinstance(agg, exp.Filter):
        condition, agg = agg.expression.this, agg.this

    # An ARRAY_AGG with its own ORDER BY or LIMIT can't take another
    if (
        not isinstance(agg, exp.ArrayAgg)
        or isinstance(agg.this, (exp.Order, exp.Limit))
        or (sort is not None and order is None)
    ):
        self.unsupported(
            f"{expression.sql_name()} is only supported on an ARRAY_AGG without ORDER BY or LIMIT and with a literal order"
        )
        return self.func(expression.sql_name(), expression.this, expression.expression)

    value = agg.this
    if isinstance(value, exp.Distinct):
        distinct, value = True, value.expressions[0]
    kept_nulls: exp.Expr | None = None
    if condition is not None:
        if not ignore_nulls and not agg.args.get("nulls_excluded"):
            # A kept NULL contributes [NULL], a kept value contributes [], and a rejected row
            # contributes no array. ARRAY_CONCAT_AGG returns NULL when no rows qualify.
            nulls = exp.If(
                this=value.is_(exp.null()),
                true=exp.Array(expressions=[value.copy()], value_constructor=True),
                false=exp.array(),
            )
            kept_nulls = exp.ArrayConcatAgg(
                this=exp.If(this=condition.copy(), true=nulls, false=exp.null())
            )
            if distinct:
                kept_nulls = exp.func("ARRAY_SLICE", kept_nulls, 0, 0)

        # With DISTINCT, BigQuery only orders by the aggregated value, so the keys take the IF too
        value = exp.If(this=condition, true=value, false=exp.null())
        agg.set("nulls_excluded", None)

    folded: exp.Expr = exp.Distinct(expressions=[value]) if distinct else value
    nulls_first = False
    if order is not None:
        asc, placement = order
        nulls_first = asc if placement is None else placement
        keys = [exp.Ordered(this=value.copy(), desc=not asc or None, nulls_first=asc)]

        # Aggregate ORDER BY only puts NULLs first when ascending, so other placements need a key
        if not ignore_nulls and condition is None and nulls_first != asc:
            if distinct:
                self.unsupported("ARRAY_AGG(DISTINCT) only puts NULLs first when ascending")
            else:
                is_null = value.copy().is_(exp.null())
                keys.insert(
                    0,
                    exp.Ordered(
                        this=is_null, desc=nulls_first or None, nulls_first=not nulls_first
                    ),
                )
        folded = exp.Order(this=folded, expressions=keys)
    agg.set("this", folded)
    if ignore_nulls or condition is not None:
        agg = exp.func("COALESCE", exp.IgnoreNulls(this=agg), exp.array())
    if ignore_nulls:
        # All-NULL input yields [], but an empty input still yields NULL.
        rows = exp.CountIf(this=condition.copy()) if condition else exp.Count(this=exp.Star())
        agg = exp.If(
            this=rows.eq(0),
            true=exp.null(),
            false=agg,
        )
    elif kept_nulls is not None:
        arrays = (kept_nulls, agg) if nulls_first else (agg, kept_nulls)
        return self.func("ARRAY_CONCAT", *arrays)
    return self.sql(agg)


def _ts_or_ds_add_sql(self: BigQueryGenerator, expression: exp.TsOrDsAdd) -> str:
    return date_add_interval_sql("DATE", "ADD")(self, ts_or_ds_add_cast(expression))


def _ts_or_ds_diff_sql(self: BigQueryGenerator, expression: exp.TsOrDsDiff) -> str:
    expression.this.replace(exp.cast(expression.this, exp.DType.TIMESTAMP))
    expression.expression.replace(exp.cast(expression.expression, exp.DType.TIMESTAMP))
    unit = unit_to_var(expression)
    return self.func("DATE_DIFF", expression.this, expression.expression, unit)


def _unix_to_time_sql(self: BigQueryGenerator, expression: exp.UnixToTime) -> str:
    scale = expression.args.get("scale")
    timestamp = expression.this

    if scale in (None, exp.UnixToTime.SECONDS):
        return self.func("TIMESTAMP_SECONDS", timestamp)
    if scale == exp.UnixToTime.MILLIS:
        return self.func("TIMESTAMP_MILLIS", timestamp)
    if scale == exp.UnixToTime.MICROS:
        return self.func("TIMESTAMP_MICROS", timestamp)

    unix_seconds = exp.cast(
        exp.Div(this=timestamp, expression=exp.func("POW", 10, scale)), exp.DType.BIGINT
    )
    return self.func("TIMESTAMP_SECONDS", unix_seconds)


def _str_to_datetime_sql(self: BigQueryGenerator, expression: exp.StrToDate | exp.StrToTime) -> str:
    this = self.sql(expression, "this")
    dtype = "DATE" if isinstance(expression, exp.StrToDate) else "TIMESTAMP"

    if expression.args.get("safe"):
        fmt = self.format_time(
            expression,
            self.dialect.INVERSE_FORMAT_MAPPING,
            self.dialect.INVERSE_FORMAT_TRIE,
        )
        return f"SAFE_CAST({this} AS {dtype} FORMAT {fmt})"

    fmt = self.format_time(expression)
    return self.func(f"PARSE_{dtype}", fmt, this, expression.args.get("zone"))


@unsupported_args("ins_cost", "del_cost", "sub_cost")
def _levenshtein_sql(self: BigQueryGenerator, expression: exp.Levenshtein) -> str:
    max_dist = expression.args.get("max_dist")
    if max_dist:
        max_dist = exp.Kwarg(this=exp.var("max_distance"), expression=max_dist)

    return self.func("EDIT_DISTANCE", expression.this, expression.expression, max_dist)


def _json_extract_sql(self: BigQueryGenerator, expression: JSON_EXTRACT_TYPE) -> str:
    upper = self.function_name(expression).upper()

    dquote_escaping = upper in DQUOTES_ESCAPING_JSON_FUNCTIONS

    if dquote_escaping:
        self._quote_json_path_key_using_brackets = False

    sql = rename_func(upper)(self, expression)

    if dquote_escaping:
        self._quote_json_path_key_using_brackets = True

    return sql


class BigQueryGenerator(generator.Generator):
    TRY_SUPPORTED = False
    SUPPORTS_UESCAPE = False
    SUPPORTS_DECODE_CASE = False
    SUPPORTS_MULTI_ARG_CHR = False
    INTERVAL_ALLOWS_PLURAL_FORM = False
    JOIN_HINTS = False
    QUERY_HINTS = False
    TABLE_HINTS = False
    LIMIT_FETCH = "LIMIT"
    RENAME_TABLE_WITH_DB = False
    NVL2_SUPPORTED = False
    UNNEST_WITH_ORDINALITY = False
    CAST_TO_INT_ROUNDS = True
    COLLATE_IS_FUNC = True
    LIMIT_ONLY_LITERALS = True
    SUPPORTS_TABLE_ALIAS_COLUMNS = False
    SUPPORTS_NAMED_CTE_COLUMNS = False
    UNPIVOT_ALIASES_ARE_IDENTIFIERS = False
    JSON_KEY_VALUE_PAIR_SEP = ","
    NULL_ORDERING_SUPPORTED: bool | None = False
    IGNORE_NULLS_IN_FUNC = True
    JSON_PATH_SINGLE_QUOTE_ESCAPE = True
    CAN_IMPLEMENT_ARRAY_ANY = True
    SUPPORTS_TO_NUMBER = False
    NAMED_PLACEHOLDER_TOKEN = "@"
    HEX_FUNC = "TO_HEX"
    WITH_PROPERTIES_PREFIX = "OPTIONS"
    SUPPORTS_EXPLODING_PROJECTIONS = False
    EXCEPT_INTERSECT_SUPPORT_ALL_CLAUSE = False
    SUPPORTS_UNIX_SECONDS = True
    DECLARE_DEFAULT_ASSIGNMENT = "DEFAULT"

    SAFE_JSON_PATH_KEY_RE = re.compile(r"^[\-\w]*$")

    WINDOW_FUNCS_REQUIRING_ORDER = (
        exp.CumeDist,
        exp.DenseRank,
        exp.FirstValue,
        exp.LastValue,
        exp.NthValue,
        exp.Ntile,
        exp.PercentRank,
        exp.Rank,
    )

    WINDOW_FUNCS_WITH_NULL_ORDERING = (
        exp.CumeDist,
        exp.DenseRank,
        exp.FirstValue,
        exp.Lag,
        exp.LastValue,
        exp.Lead,
        exp.NthValue,
        exp.Ntile,
        exp.PercentRank,
        exp.Rank,
        exp.RowNumber,
    )

    TS_OR_DS_TYPES: t.ClassVar = (
        exp.TsOrDsToDatetime,
        exp.TsOrDsToTimestamp,
        exp.TsOrDsToTime,
        exp.TsOrDsToDate,
    )

    TRANSFORMS = {
        **generator.Generator.TRANSFORMS,
        exp.AIEmbed: rename_func("EMBED"),
        exp.AIGenerate: rename_func("GENERATE"),
        exp.AISimilarity: rename_func("SIMILARITY"),
        exp.ApproxTopK: rename_func("APPROX_TOP_COUNT"),
        exp.ApproxDistinct: rename_func("APPROX_COUNT_DISTINCT"),
        exp.ArgMax: arg_max_or_min_no_count("MAX_BY"),
        exp.ArgMin: arg_max_or_min_no_count("MIN_BY"),
        exp.Array: inline_array_unless_query,
        exp.ArrayContains: _array_contains_sql,
        exp.ArrayDistinct: _array_agg_fold_sql,
        exp.ArraySort: _array_agg_fold_sql,
        exp.ArrayFilter: filter_array_using_unnest,
        exp.ArrayRemove: filter_array_using_unnest,
        exp.BitwiseAndAgg: rename_func("BIT_AND"),
        exp.BitwiseOrAgg: rename_func("BIT_OR"),
        exp.BitwiseXorAgg: rename_func("BIT_XOR"),
        exp.BitwiseCount: rename_func("BIT_COUNT"),
        exp.ByteLength: rename_func("BYTE_LENGTH"),
        exp.Cast: transforms.preprocess(
            [_widen_decimal, transforms.remove_precision_parameterized_types]
        ),
        exp.TryCast: transforms.preprocess(
            [_widen_decimal, transforms.remove_precision_parameterized_types]
        ),
        exp.CollateProperty: lambda self, e: (
            f"DEFAULT COLLATE {self.sql(e, 'this')}"
            if e.args.get("default")
            else f"COLLATE {self.sql(e, 'this')}"
        ),
        exp.Commit: lambda *_: "COMMIT TRANSACTION",
        exp.CountIf: rename_func("COUNTIF"),
        exp.Create: _create_sql,
        exp.CTE: transforms.preprocess([transforms.pushdown_alias_column_names]),
        exp.DateFromParts: rename_func("DATE"),
        exp.DateStrToDate: datestrtodate_sql,
        exp.DatetimeAdd: date_add_interval_sql("DATETIME", "ADD"),
        exp.DatetimeSub: date_add_interval_sql("DATETIME", "SUB"),
        exp.DatetimeTrunc: _trunc_sql,
        exp.DateFromUnixDate: rename_func("DATE_FROM_UNIX_DATE"),
        exp.Day: _extract_part("DAY"),
        exp.DayOfMonth: _extract_part("DAY"),
        exp.DayOfWeekIso: _day_of_week_iso_sql,
        exp.DayOfYear: _extract_part("DAYOFYEAR"),
        exp.Filter: no_filter_sql,
        exp.FromTimeZone: lambda self, e: self.func(
            "DATETIME", self.func("TIMESTAMP", e.this, e.args.get("zone")), "'UTC'"
        ),
        exp.GenerateSeries: generate_series_sql("GENERATE_ARRAY"),
        exp.GroupConcat: lambda self, e: groupconcat_sql(
            self, e, func_name="STRING_AGG", within_group=False, sep=None
        ),
        exp.GT: _comparison_sql(">"),
        exp.GTE: _comparison_sql(">="),
        exp.Hex: lambda self, e: self.func("UPPER", self.func("TO_HEX", self.sql(e, "this"))),
        exp.HexString: lambda self, e: self.hexstring_sql(e, binary_function_repr="FROM_HEX"),
        exp.Hour: _extract_part("HOUR"),
        exp.If: if_sql(false_value="NULL"),
        exp.ILike: no_ilike_sql,
        exp.IntDiv: rename_func("DIV"),
        exp.Int64: rename_func("INT64"),
        exp.JSONBool: rename_func("BOOL"),
        exp.JSONExtract: _json_extract_sql,
        exp.JSONExtractArray: _json_extract_sql,
        exp.JSONExtractScalar: _json_extract_sql,
        exp.JSONFormat: lambda self, e: self.func(
            "TO_JSON" if e.args.get("to_json") else "TO_JSON_STRING",
            e.this,
            e.args.get("options"),
        ),
        exp.JSONKeysAtDepth: rename_func("JSON_KEYS"),
        exp.JSONValueArray: rename_func("JSON_VALUE_ARRAY"),
        exp.Levenshtein: _levenshtein_sql,
        exp.LT: _comparison_sql("<"),
        exp.LTE: _comparison_sql("<="),
        exp.Max: max_or_greatest,
        exp.MD5: lambda self, e: self.func("TO_HEX", self.func("MD5", e.this)),
        exp.MD5Digest: rename_func("MD5"),
        exp.Min: min_or_least,
        exp.Month: _extract_part("MONTH"),
        exp.NEQ: _comparison_sql("<>"),
        exp.Normalize: lambda self, e: self.func(
            "NORMALIZE_AND_CASEFOLD" if e.args.get("is_casefold") else "NORMALIZE",
            e.this,
            e.args.get("form"),
        ),
        exp.NullSafeEQ: _comparison_sql("IS NOT DISTINCT FROM"),
        exp.NullSafeNEQ: _comparison_sql("IS DISTINCT FROM"),
        exp.PartitionedByProperty: lambda self, e: f"PARTITION BY {self.sql(e, 'this')}",
        exp.Quarter: _extract_part("QUARTER"),
        exp.RegexpExtract: lambda self, e: self.func(
            "REGEXP_EXTRACT",
            e.this,
            e.expression,
            e.args.get("position"),
            e.args.get("occurrence"),
        ),
        exp.RegexpExtractAll: lambda self, e: self.func("REGEXP_EXTRACT_ALL", e.this, e.expression),
        exp.RegexpReplace: regexp_replace_sql,
        exp.RegexpLike: rename_func("REGEXP_CONTAINS"),
        exp.ReturnsProperty: _returnsproperty_sql,
        exp.Rollback: lambda *_: "ROLLBACK TRANSACTION",
        exp.ParseTime: lambda self, e: self.func("PARSE_TIME", self.format_time(e), e.this),
        exp.ParseDatetime: lambda self, e: self.func("PARSE_DATETIME", self.format_time(e), e.this),
        exp.Select: transforms.preprocess(
            [
                _unnest_explode_generate_series,
                transforms.explode_projection_to_unnest(),
                transforms.unqualify_unnest,
                transforms.eliminate_distinct_on,
                _alias_ordered_group,
                lambda e: transforms.eliminate_window_clause(e, _inline_value_window_order),
                transforms.eliminate_semi_and_anti_joins,
                _add_single_row_source,
            ]
        ),
        exp.SHA: rename_func("SHA1"),
        exp.SHA2: sha256_sql,
        exp.SHA1Digest: rename_func("SHA1"),
        exp.SHA2Digest: sha2_digest_sql,
        exp.StabilityProperty: lambda self, e: (
            "DETERMINISTIC" if e.name == "IMMUTABLE" else "NOT DETERMINISTIC"
        ),
        exp.String: rename_func("STRING"),
        exp.StrPosition: lambda self, e: strposition_sql(
            self, e, func_name="INSTR", supports_position=True, supports_occurrence=True
        ),
        exp.StrToDate: _str_to_datetime_sql,
        exp.StrToTime: _str_to_datetime_sql,
        exp.Subquery: transforms.preprocess([transforms.pushdown_alias_column_names]),
        exp.SessionUser: lambda *_: "SESSION_USER()",
        exp.Table: transforms.preprocess([transforms.unnest_generate_series]),
        exp.TimeAdd: date_add_interval_sql("TIME", "ADD"),
        exp.TimeFromParts: rename_func("TIME"),
        exp.TimestampFromParts: rename_func("DATETIME"),
        exp.TimeSub: date_add_interval_sql("TIME", "SUB"),
        exp.TimestampAdd: date_add_interval_sql("TIMESTAMP", "ADD"),
        exp.TimestampDiff: lambda self, e: self.func(
            "TIMESTAMP_DIFF", e.this, e.expression, e.unit
        ),
        exp.TimestampSub: date_add_interval_sql("TIMESTAMP", "SUB"),
        exp.TimestampTrunc: _trunc_sql,
        exp.TimeStrToTime: timestrtotime_sql,
        exp.Transaction: lambda *_: "BEGIN TRANSACTION",
        exp.TsOrDsAdd: _ts_or_ds_add_sql,
        exp.TsOrDsDiff: _ts_or_ds_diff_sql,
        exp.TsOrDsToTime: rename_func("TIME"),
        exp.TsOrDsToDatetime: rename_func("DATETIME"),
        exp.TsOrDsToTimestamp: rename_func("TIMESTAMP"),
        exp.Unhex: rename_func("FROM_HEX"),
        exp.UnixDate: rename_func("UNIX_DATE"),
        exp.UnixToTime: _unix_to_time_sql,
        exp.Uuid: lambda *_: "GENERATE_UUID()",
        exp.Values: _derived_table_values_to_unnest,
        exp.VariancePop: rename_func("VAR_POP"),
        exp.WeekOfYear: _extract_part("ISOWEEK"),
        exp.Year: _extract_part("YEAR"),
        exp.SafeDivide: rename_func("SAFE_DIVIDE"),
    }

    SUPPORTED_JSON_PATH_PARTS = {
        exp.JSONPathKey,
        exp.JSONPathRoot,
        exp.JSONPathSubscript,
    }

    TYPE_MAPPING = {
        **generator.Generator.TYPE_MAPPING,
        exp.DType.BIGDECIMAL: "BIGNUMERIC",
        exp.DType.BIGINT: "INT64",
        exp.DType.BINARY: "BYTES",
        exp.DType.BLOB: "BYTES",
        exp.DType.BOOLEAN: "BOOL",
        exp.DType.CHAR: "STRING",
        exp.DType.DECIMAL: "NUMERIC",
        exp.DType.DOUBLE: "FLOAT64",
        exp.DType.FLOAT: "FLOAT64",
        exp.DType.INT: "INT64",
        exp.DType.NCHAR: "STRING",
        exp.DType.NVARCHAR: "STRING",
        exp.DType.SMALLINT: "INT64",
        exp.DType.TEXT: "STRING",
        exp.DType.TIMESTAMP: "DATETIME",
        exp.DType.TIMESTAMPNTZ: "DATETIME",
        exp.DType.TIMESTAMPTZ: "TIMESTAMP",
        exp.DType.TIMESTAMPLTZ: "TIMESTAMP",
        exp.DType.TINYINT: "INT64",
        exp.DType.ROWVERSION: "BYTES",
        exp.DType.UUID: "STRING",
        exp.DType.VARBINARY: "BYTES",
        exp.DType.VARCHAR: "STRING",
        exp.DType.VARIANT: "ANY TYPE",
    }

    PROPERTIES_LOCATION = {
        **generator.Generator.PROPERTIES_LOCATION,
        exp.PartitionedByProperty: exp.Properties.Location.POST_SCHEMA,
        exp.VolatileProperty: exp.Properties.Location.UNSUPPORTED,
    }

    # WINDOW comes after QUALIFY
    # https://cloud.google.com/bigquery/docs/reference/standard-sql/query-syntax#window_clause
    # BigQuery requires QUALIFY before WINDOW
    AFTER_HAVING_MODIFIER_TRANSFORMS = {
        "qualify": generator.AFTER_HAVING_MODIFIER_TRANSFORMS["qualify"],
        "windows": generator.AFTER_HAVING_MODIFIER_TRANSFORMS["windows"],
    }

    # from: https://cloud.google.com/bigquery/docs/reference/standard-sql/lexical#reserved_keywords
    RESERVED_KEYWORDS = {
        "all",
        "and",
        "any",
        "array",
        "as",
        "asc",
        "assert_rows_modified",
        "at",
        "between",
        "by",
        "case",
        "cast",
        "collate",
        "contains",
        "create",
        "cross",
        "cube",
        "current",
        "default",
        "define",
        "desc",
        "distinct",
        "else",
        "end",
        "enum",
        "escape",
        "except",
        "exclude",
        "exists",
        "extract",
        "false",
        "fetch",
        "following",
        "for",
        "from",
        "full",
        "group",
        "grouping",
        "groups",
        "hash",
        "having",
        "if",
        "ignore",
        "in",
        "inner",
        "intersect",
        "interval",
        "into",
        "is",
        "join",
        "lateral",
        "left",
        "like",
        "limit",
        "lookup",
        "merge",
        "natural",
        "new",
        "no",
        "not",
        "null",
        "nulls",
        "of",
        "on",
        "or",
        "order",
        "outer",
        "over",
        "partition",
        "preceding",
        "proto",
        "qualify",
        "range",
        "recursive",
        "respect",
        "right",
        "rollup",
        "rows",
        "select",
        "set",
        "some",
        "struct",
        "tablesample",
        "then",
        "to",
        "treat",
        "true",
        "unbounded",
        "union",
        "unnest",
        "using",
        "when",
        "where",
        "window",
        "with",
        "within",
    }

    def __init__(
        self,
        pretty: bool | int | None = None,
        identify: str | bool = False,
        normalize: bool = False,
        pad: int = 2,
        indent: int = 2,
        normalize_functions: str | bool | None = None,
        unsupported_level: ErrorLevel = ErrorLevel.WARN,
        max_unsupported: int = 3,
        leading_comma: bool = False,
        max_text_width: int = 80,
        comments: bool = True,
        dialect: DialectType = None,
    ) -> None:
        super().__init__(
            pretty=pretty,
            identify=identify,
            normalize=normalize,
            pad=pad,
            indent=indent,
            normalize_functions=normalize_functions,
            unsupported_level=unsupported_level,
            max_unsupported=max_unsupported,
            leading_comma=leading_comma,
            max_text_width=max_text_width,
            comments=comments,
            dialect=dialect,
        )

        self._escaped_identifier_end = r"\`"

        # Escape existing backslashes before introducing new escape sequences.
        self._identifier_escaped_sequences = {
            **self._identifier_escaped_sequences,
            **self.dialect.ESCAPED_SEQUENCES,
        }

    def frombase_sql(self, expression: exp.FromBase) -> str:
        # Hex is the only base BigQuery can cast from, and the sign goes before the prefix, e.g. -0xff
        if expression.expression.name != "16":
            self.unsupported("FROM_BASE is only supported for base 16")
            return self.function_fallback_sql(expression)

        prefixed = exp.func(
            "REGEXP_REPLACE",
            expression.this,
            exp.Literal.string("^([+-]?)"),
            exp.Literal.string("\\10x"),
            copy=False,
        )
        return self.sql(exp.cast(prefixed, exp.DType.BIGINT, copy=False))

    def approxquantile_sql(self, expression: exp.ApproxQuantile) -> str:
        node: exp.Expr = expression
        while node.parent and not isinstance(node.parent, (exp.Window, exp.AggFunc, exp.Select)):
            node = node.parent
        if isinstance(node.parent, exp.Window) and node.arg_key == "this":
            self.unsupported("APPROX_QUANTILES does not support window functions")
            return self.function_fallback_sql(expression)

        # The k/n quantile is APPROX_QUANTILES(x, n)[k], e.g. 0.95 -> n = 20, k = 19. n is at most
        # 100,000, so the quantile has at most 5 decimal places, and Decimal comparisons are exact
        quantile = expression.args["quantile"]
        weight = expression.args.get("weight")
        value = Decimal(quantile.to_py()) if quantile.is_number else None
        if (
            value is None
            or not 0 <= value <= 1
            or round(value, 5) != value
            or (weight and (not weight.is_number or weight.to_py() != 1))
        ):
            self.unsupported("APPROX_QUANTILE needs a literal quantile and no weight")
            return self.function_fallback_sql(expression)

        fraction = Fraction(value)
        quantiles = exp.func("APPROX_QUANTILES", expression.this, fraction.denominator, copy=False)
        return self.sql(quantiles[fraction.numerator])

    def weekstart_sql(self, expression: exp.WeekStart) -> str:
        if expression.this.name.upper() == "SUNDAY":
            # BigQuery specific optimization since WEEK(SUNDAY) == WEEK
            return "WEEK"

        return self.func("WEEK", expression.this)

    def dateadd_sql(self, expression: exp.DateAdd | exp.DateSub) -> str:
        kind = "SUB" if isinstance(expression, exp.DateSub) else "ADD"
        this = expression.this
        if expression.text("unit") in ("WEEK", "MONTH", "QUARTER", "YEAR") and _is_timestamp(this):
            # TIMESTAMP arithmetic only takes units up to DAY, so use the UTC DATETIME instead
            shifted = (exp.DatetimeSub if kind == "SUB" else exp.DatetimeAdd)(
                this=exp.TsOrDsToDatetime(this=this),
                expression=expression.expression,
                unit=expression.unit,
            )
            return self.func("TIMESTAMP", shifted)

        return date_add_interval_sql("DATE", kind)(self, expression)

    def datesub_sql(self, expression: exp.DateSub) -> str:
        return self.dateadd_sql(expression)

    def datediff_sql(self, expression: exp.DateDiff) -> str:
        this = expression.this
        expr = expression.expression
        unit = expression.text("unit")
        if not isinstance(expression.unit, exp.WeekStart) and unit not in DATE_DIFF_DATETIME_UNITS:
            return self.func("DATE_DIFF", this, expr, unit_to_var(expression))

        zoned_types = (exp.DType.TIMESTAMPTZ, exp.DType.TIMESTAMPLTZ)
        zoned = this.unnest().is_type(*zoned_types) or expr.unnest().is_type(*zoned_types)
        if zoned:
            self.unsupported("DATE_DIFF reads TIMESTAMP WITH TIME ZONE values in UTC")

        if unit == "WEEK" and not expression.args.get("date_part_boundary"):
            self.unsupported("DATE_DIFF counts the Sundays crossed, not whole weeks")

        if not zoned and not (_is_timestamp(this) or _is_timestamp(expr)):
            return self.func("DATE_DIFF", this, expr, unit_to_var(expression))

        # These units only take DATE or DATETIME operands, so both sides are cast to DATETIME,
        # which reads a TIMESTAMP in UTC
        return self.func(
            "DATE_DIFF",
            _datetime_operand(this, self.dialect),
            _datetime_operand(expr, self.dialect),
            unit_to_var(expression),
        )

    def datetrunc_sql(self, expression: exp.DateTrunc) -> str:
        self._warn_unsupported_arg(expression, "century_from_zero")
        unit = _week_start_unit(expression.unit)
        if unit.is_string and unit.name.upper() in ("WEEK_OF_MONTH", "WEEK_OF_YEAR"):
            self.unsupported(f"Unexpected interval unit: {unit.name}")
        unit_sql = unit.name if unit.is_string else self.sql(unit)
        return self.func("DATE_TRUNC", expression.this, unit_sql, expression.args.get("zone"))

    def mod_sql(self, expression: exp.Mod) -> str:
        self.nullif_zero_divisor(expression)
        this = expression.this
        expr = expression.expression
        return self.func(
            "MOD",
            this.unnest() if isinstance(this, exp.Paren) else this,
            expr.unnest() if isinstance(expr, exp.Paren) else expr,
        )

    def column_parts(self, expression: exp.Column) -> str:
        if expression.meta_get("quoted_column"):
            # If a column reference is of the form `dataset.table`.name, we need
            # to preserve the quoted table path, otherwise the reference breaks
            table_parts = ".".join(p.name for p in expression.parts[:-1])
            table_path = self.sql(exp.Identifier(this=table_parts, quoted=True))
            return f"{table_path}.{self.sql(expression, 'this')}"

        return super().column_parts(expression)

    def table_parts(self, expression: exp.Table) -> str:
        # Depending on the context, `x.y` may not resolve to the same data source as `x`.`y`, so
        # we need to make sure the correct quoting is used in each case.
        #
        # For example, if there is a CTE x that clashes with a schema name, then the former will
        # return the table y in that schema, whereas the latter will return the CTE's y column:
        #
        # - WITH x AS (SELECT [1, 2] AS y) SELECT * FROM x, `x.y`   -> cross join
        # - WITH x AS (SELECT [1, 2] AS y) SELECT * FROM x, `x`.`y` -> implicit unnest
        if expression.meta_get("quoted_table"):
            table_parts = ".".join(p.name for p in expression.parts)
            return self.sql(exp.Identifier(this=table_parts, quoted=True))

        return super().table_parts(expression)

    def timetostr_sql(self, expression: exp.TimeToStr) -> str:
        this = expression.this
        if isinstance(this, exp.TsOrDsToDatetime):
            func_name = "FORMAT_DATETIME"
        elif isinstance(this, exp.TsOrDsToTimestamp):
            func_name = "FORMAT_TIMESTAMP"
        elif isinstance(this, exp.TsOrDsToTime):
            func_name = "FORMAT_TIME"
        else:
            func_name = "FORMAT_DATE"

        time_expr = this if isinstance(this, self.TS_OR_DS_TYPES) else expression
        return self.func(
            func_name, self.format_time(expression), time_expr.this, expression.args.get("zone")
        )

    def eq_sql(self, expression: exp.EQ) -> str:
        # Operands of = cannot be NULL in BigQuery
        if isinstance(expression.left, exp.Null) or isinstance(expression.right, exp.Null):
            if not isinstance(expression.parent, exp.Update):
                return "NULL"

        _cast_zoneless_operand(expression)
        return self.binary(expression, "=")

    def escape_sql(self, expression: exp.Escape) -> str:
        # BigQuery's LIKE has no ESCAPE clause and always escapes with a backslash, so a literal
        # pattern is rewritten to backslash escapes. UPPER/LOWER around it can't change a
        # caseless escape character, e.g. ^, so those patterns are rewritten too.
        like, char = expression.this.copy(), expression.expression.name
        pattern = like.expression
        if isinstance(pattern, (exp.Upper, exp.Lower)) and char.upper() == char.lower():
            pattern = pattern.this
        e = re.escape(char)
        if not (
            isinstance(like, exp.Like)
            and expression.expression.is_string
            and len(char) == 1
            and pattern.is_string
            and re.fullmatch(f"(?:[^{e}]|{e}[%_{e}])*", pattern.name)
        ):
            return super().escape_sql(expression)

        # Escaped %, _ and backslash, and unescaped backslash, get a backslash
        pattern.set(
            "this",
            re.sub(
                f"{e}[%_{e}]|\\\\",
                lambda m: "\\" * (m[0][-1] in "%_\\") + m[0][-1],
                pattern.name,
            ),
        )
        return self.sql(like)

    def _native_dayofweek_sql(self, expression: exp.DayOfWeek) -> str:
        return self.sql(exp.Extract(this=exp.var("DAYOFWEEK"), expression=expression.this))

    def _session_wall_clock_sql(self, expression: exp.AtTimeZone) -> str | None:
        """Returns the wall clock of a zoneless operand where it's sure to match Presto's."""
        session_zone = expression.args.get("session_zone")
        this = expression.this

        if (
            not isinstance(session_zone, str)
            or not FIXED_ZONE_RE.fullmatch(session_zone)
            or not this.is_type(*ZONELESS_TYPES)
        ):
            return None

        # A wall clock repeats when clocks go back, so only allow parents that drop the instant
        parent = expression.parent
        while isinstance(parent, exp.Paren):
            parent = parent.parent

        if isinstance(parent, exp.TimeToStr):
            fmt = parent.args["format"]
            if not fmt.is_string or "%z" in fmt.name.lower():
                return None
        elif isinstance(parent, exp.Cast):
            if parent.to.this not in WALL_CLOCK_TYPES:
                return None
        elif not isinstance(parent, exp.Date):
            return None

        timestamp = self.func("TIMESTAMP", this, exp.Literal.string(session_zone))
        return self.func("DATETIME", timestamp, expression.args.get("zone"))

    def attimezone_sql(self, expression: exp.AtTimeZone) -> str:
        sql = self._session_wall_clock_sql(expression) or session_at_time_zone_sql(self, expression)
        if sql:
            return sql

        parent = expression.parent

        # BigQuery allows CAST(.. AS {STRING|TIMESTAMP} [FORMAT <fmt> [AT TIME ZONE <tz>]]).
        # Only the TIMESTAMP one should use the below conversion, when AT TIME ZONE is included.
        if not isinstance(parent, exp.Cast) or not parent.to.is_type("text"):
            return self.func("TIMESTAMP", self._datetime_at_zone_sql(expression))

        return super().attimezone_sql(expression)

    def _datetime_at_zone_sql(self, expression: exp.AtTimeZone) -> str:
        this = expression.this
        if expression.args.get("session_zone") and not isinstance(this, exp.Timestamp):
            # DATETIME(<ts>, <zone>) only accepts a TIMESTAMP and BigQuery reads a DATETIME
            # cast to TIMESTAMP as UTC, so this assumes the source session time zone is UTC
            this = exp.cast(this, exp.DType.TIMESTAMPTZ)

        return self.func("DATETIME", this, expression.args.get("zone"))

    def trycast_sql(self, expression: exp.TryCast) -> str:
        return self.cast_sql(expression, safe_prefix="SAFE_")

    def concat_sql(self, expression: exp.Concat) -> str:
        if expression.is_type(exp.DType.ARRAY) and not expression.args.get("coalesce"):
            return self.func("ARRAY_CONCAT", *expression.expressions)
        return super().concat_sql(expression)

    def bracket_sql(self, expression: exp.Bracket) -> str:
        this = expression.this
        expressions = expression.expressions

        if len(expressions) == 1 and this and this.is_type(exp.DType.STRUCT):
            arg = exp.unwrap_text_casts(expressions[0])
            if arg.is_string:
                # BQ doesn't support bracket syntax with string values for structs
                return f"{self.sql(this)}.{self.sql(exp.to_identifier(arg.name))}"

        offset = expression.args.get("offset")
        if offset is None and expression.args.get("safe") is not None:
            offset = expression.index_offset
        if offset is None:
            expressions = self.bracket_offset_expressions(expression)
        expressions_sql = self.expressions(sqls=expressions, flat=True)

        if offset == 0:
            expressions_sql = f"OFFSET({expressions_sql})"
        elif offset == 1:
            expressions_sql = f"ORDINAL({expressions_sql})"
        elif offset is not None:
            self.unsupported(f"Unsupported array offset: {offset}")

        if expression.args.get("safe"):
            expressions_sql = f"SAFE_{expressions_sql}"

        return f"{self.sql(this)}[{expressions_sql}]"

    def in_unnest_op(self, expression: exp.Unnest) -> str:
        return self.sql(expression)

    def version_sql(self, expression: exp.Version) -> str:
        if expression.name == "TIMESTAMP":
            expression.set("this", "SYSTEM_TIME")
        return super().version_sql(expression)

    def contains_sql(self, expression: exp.Contains) -> str:
        this = expression.this
        expr = expression.expression

        if isinstance(this, exp.Lower) and isinstance(expr, exp.Lower):
            this = this.this
            expr = expr.this

        return self.func("CONTAINS_SUBSTR", this, expr, expression.args.get("json_scope"))

    def parsejson_sql(self, expression: exp.ParseJSON) -> str:
        if expression.args.get("is_literal"):
            return f"JSON {self.sql(expression, 'this')}"
        return super().parsejson_sql(expression)

    def stgeogfromgeojson_sql(self, expression: exp.StGeogFromGeoJson) -> str:
        make_valid = expression.args.get("make_valid")
        if make_valid is not None and not isinstance(make_valid, exp.Kwarg):
            make_valid = exp.Kwarg(this=exp.var("make_valid"), expression=make_valid)
        return self.func(expression.sql_name(), expression.this, make_valid)

    def cast_sql(self, expression: exp.Cast, safe_prefix: str | None = None) -> str:
        this = expression.this

        # The wall clock of <ts> AT TIME ZONE <zone> is DATETIME(<ts>, <zone>)
        if (
            isinstance(this, exp.AtTimeZone)
            and expression.to.this in ZONELESS_TYPES
            and not expression.args.get("format")
            and not safe_prefix
            and is_wall_clock_at_time_zone(this)
        ):
            return self._datetime_at_zone_sql(this)

        # This ensures that inline type-annotated ARRAY literals like ARRAY<INT64>[1, 2, 3]
        # are roundtripped unaffected. The inner check excludes ARRAY(SELECT ...) expressions,
        # because they aren't literals and so the above syntax is invalid BigQuery.
        if isinstance(this, exp.Array):
            elem = seq_get(this.expressions, 0)
            if not (elem and elem.find(exp.Query)):
                return f"{self.sql(expression, 'to')}{self.sql(this)}"

        return super().cast_sql(expression, safe_prefix=safe_prefix)

    def ordered_sql(self, expression: exp.Ordered) -> str:
        order = expression.parent
        window = order.parent if isinstance(order, exp.Order) else None
        if not isinstance(window, exp.Window) or not _nondefault_null_order(expression):
            return super().ordered_sql(expression)

        # A WINDOW definition can be used with different functions and frames.
        if isinstance(window.this, exp.Identifier):
            return super().ordered_sql(expression.copy())

        spec = window.args.get("spec")
        if not _is_value_window(window) or (spec and spec.text("kind").upper() != "RANGE"):
            return super().ordered_sql(expression)

        key = expression.this
        needs_null_key = key not in (window.args.get("partition_by") or [])
        if spec and any(isinstance(spec.args.get(bound), exp.Expr) for bound in ("start", "end")):
            # An offset RANGE allows only one key. With finite bounds, NULL keys can
            # only frame other NULLs, so their position relative to non-NULLs is immaterial.
            if needs_null_key and any(
                spec.text(bound).upper() == "UNBOUNDED" for bound in ("start", "end")
            ):
                return super().ordered_sql(expression)
            needs_null_key = False

        desc = expression.args.get("desc")
        expression = expression.copy()
        expression.set("nulls_first", not desc)
        sql = super().ordered_sql(expression)
        if not needs_null_key:
            return sql

        if isinstance(key, (exp.Not, exp.Predicate)):
            key = exp.paren(key)
        is_null = key.is_(exp.null())
        return f"{self.sql(is_null)}{' DESC' if desc else ''}, {sql}"

    def clusterproperty_sql(self, expression: exp.ClusterProperty) -> str:
        if expression.this:
            self.unsupported(f"Unsupported CLUSTER BY {self.sql(expression, 'this')}")
            return ""
        return self.op_expressions("CLUSTER BY", expression)

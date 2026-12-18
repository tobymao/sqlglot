from __future__ import annotations

import typing as t

from sqlglot import exp, generator, transforms
from sqlglot.dialects.dialect import (
    DATE_ADD_OR_SUB,
    JSON_EXTRACT_TYPE,
    any_value_to_max_sql,
    arrow_json_extract_sql,
    array_append_sql,
    array_concat_sql,
    bool_xor_sql,
    count_if_to_sum,
    date_delta_to_binary_sql,
    datestrtodate_sql,
    filter_array_using_unnest,
    generate_series_sql,
    getbit_sql,
    groupconcat_sql,
    inline_array_sql,
    json_extract_segments,
    json_path_key_only_name,
    max_or_greatest,
    merge_without_target_sql,
    min_or_least,
    no_last_day_sql,
    no_map_from_entries_sql,
    no_paren_current_date_sql,
    no_pivot_sql,
    no_timestamp_sql,
    session_at_time_zone_sql,
    no_trycast_sql,
    regexp_replace_global_modifier,
    rename_func,
    sha256_sql,
    sha2_digest_sql,
    strposition_sql,
    struct_extract_sql,
    timestamptrunc_sql,
    timestrtotime_sql,
    trim_sql,
    ts_or_ds_add_cast,
    week_unit_to_dow,
)
from sqlglot.generator import unsupported_args
from sqlglot.helper import ensure_list, seq_get, to_int
from sqlglot.time import TIMEZONES


_REGEXP_FULL_MATCH_METACHARS = frozenset(r"\|*+?{}()[].^$%_")

DATE_DIFF_FACTOR = {
    "MICROSECOND": " * 1000000",
    "MILLISECOND": " * 1000",
    "SECOND": "",
    "MINUTE": " / 60",
    "HOUR": " / 3600",
    "DAY": " / 86400",
}

DATE_DIFF_BOUNDARY_UNITS = {
    "MICROSECOND",
    "MILLISECOND",
    "SECOND",
    "MINUTE",
    "HOUR",
    "WEEK",
    "MONTH",
    "QUARTER",
    "YEAR",
}


def _date_add_sql(kind: str) -> t.Callable[[PostgresGenerator, DATE_ADD_OR_SUB], str]:
    def func(self: PostgresGenerator, expression: DATE_ADD_OR_SUB) -> str:
        if isinstance(expression, exp.TsOrDsAdd):
            expression = ts_or_ds_add_cast(expression)

        this = expression.this
        unit = expression.args.get("unit")

        e = self._simplify_unless_literal(expression.expression)
        interval: exp.Expr
        if isinstance(e, exp.Interval):
            interval = e
        elif e.is_number or e.is_string:
            interval = exp.Interval(this=exp.Literal.string(e.to_py()), unit=unit)
        else:
            one = exp.Literal.number(1)
            interval = exp.Interval(this=one, unit=unit) * e

        return date_delta_to_binary_sql(
            self, expression, this + interval if kind == "+" else this - interval
        )

    return func


def _day_month_year_sql(self: PostgresGenerator, expression: exp.Day | exp.Month | exp.Year) -> str:
    this = expression.this
    value = this.this if isinstance(this, exp.TsOrDsToDate) else this

    if value.is_type(*exp.DataType.INTEGER_TYPES) and (
        default_date := this.args.get("default_date")
    ):
        this = exp.cast(default_date, exp.DType.DATE) + value

    return self.sql(exp.Extract(this=exp.var(expression.sql_name()), expression=this))


def _date_diff_sql(self: PostgresGenerator, expression: exp.DateDiff | exp.TsOrDsDiff) -> str:
    week_start = week_unit_to_dow(expression.unit)
    unit = "WEEK" if week_start else expression.text("unit").upper() or "DAY"
    boundary = expression.args.get("date_part_boundary")

    # Dialects like MySQL count crossed day boundaries, which maps to DATE subtraction
    if unit == "DAY" and boundary:
        this = exp.cast(expression.this, exp.DType.DATE)
        expr = exp.cast(expression.expression, exp.DType.DATE)
        return self.sql(exp.paren(this - expr))

    def timestamp_sql(operand: exp.Expr) -> str:
        value: exp.Expr = exp.cast(operand, exp.DType.TIMESTAMP)
        if boundary and unit in DATE_DIFF_BOUNDARY_UNITS:
            if week_start and week_start != 1:
                # Shift the requested week start onto Monday before truncating both operands.
                shift = (1 - week_start) % 7
                value = value + exp.Interval(
                    this=exp.Literal.string(str(shift)), unit=exp.var("DAY")
                )
            value = exp.DateTrunc(this=value, unit=exp.Literal.string(unit))
        return self.sql(value)

    end = timestamp_sql(expression.this)
    start = timestamp_sql(expression.expression)
    factor = DATE_DIFF_FACTOR.get(unit)

    if factor is not None:
        return f"CAST(EXTRACT(epoch FROM {end} - {start}){factor} AS BIGINT)"

    age = f"AGE({end}, {start})"

    if unit == "WEEK":
        unit = f"EXTRACT(days FROM ({end} - {start})) / 7"
    elif unit == "MONTH":
        unit = f"EXTRACT(year FROM {age}) * 12 + EXTRACT(month FROM {age})"
    elif unit == "QUARTER":
        unit = f"EXTRACT(year FROM {age}) * 4 + EXTRACT(month FROM {age}) / 3"
    elif unit == "YEAR":
        unit = f"EXTRACT(year FROM {age})"
    else:
        unit = age

    return f"CAST({unit} AS BIGINT)"


def _substring_sql(self: PostgresGenerator, expression: exp.Substring) -> str:
    this = self.sql(expression, "this")
    start = self.sql(expression, "start")
    length = self.sql(expression, "length")

    from_part = f" FROM {start}" if start else ""
    for_part = f" FOR {length}" if length else ""

    return f"SUBSTRING({this}{from_part}{for_part})"


def _auto_increment_to_serial(expression: exp.Expr) -> exp.Expr:
    auto = expression.find(exp.AutoIncrementColumnConstraint)

    if auto:
        expression.args["constraints"].remove(auto.parent)
        kind = expression.args["kind"]

        if kind.this == exp.DType.INT:
            kind.replace(exp.DataType(this=exp.DType.SERIAL))
        elif kind.this == exp.DType.SMALLINT:
            kind.replace(exp.DataType(this=exp.DType.SMALLSERIAL))
        elif kind.this == exp.DType.BIGINT:
            kind.replace(exp.DataType(this=exp.DType.BIGSERIAL))

    return expression


def _serial_to_generated(expression: exp.Expr) -> exp.Expr:
    if not isinstance(expression, exp.ColumnDef):
        return expression
    kind = expression.kind
    if not kind:
        return expression

    if kind.this == exp.DType.SERIAL:
        data_type = exp.DataType(this=exp.DType.INT)
    elif kind.this == exp.DType.SMALLSERIAL:
        data_type = exp.DataType(this=exp.DType.SMALLINT)
    elif kind.this == exp.DType.BIGSERIAL:
        data_type = exp.DataType(this=exp.DType.BIGINT)
    else:
        data_type = None

    if data_type:
        expression.args["kind"].replace(data_type)
        constraints = expression.args["constraints"]
        generated = exp.ColumnConstraint(kind=exp.GeneratedAsIdentityColumnConstraint(this=False))
        notnull = exp.ColumnConstraint(kind=exp.NotNullColumnConstraint())

        if notnull not in constraints:
            constraints.insert(0, notnull)
        if generated not in constraints:
            constraints.insert(0, generated)

    return expression


def _json_extract_sql(
    name: str, op: str
) -> t.Callable[[PostgresGenerator, JSON_EXTRACT_TYPE], str]:
    def _generate(self: PostgresGenerator, expression: JSON_EXTRACT_TYPE) -> str:
        path = expression.expression
        # Single non-literal segment: render as infix, not JSON_EXTRACT_PATH[_TEXT] (jsonb-unsafe).
        if not isinstance(path, (exp.JSONPath, exp.Variadic)) and not ensure_list(
            expression.args.get("expressions")
        ):
            return arrow_json_extract_sql(self, expression, op=op)

        # JSON_EXTRACT_PATH requires a key, so use an empty variadic array for the root path
        if len(path.expressions) == 1 and isinstance(path.expressions[0], exp.JSONPathRoot):
            expression.set("expression", exp.Variadic(this=exp.Literal.string("{}")))

        if expression.args.get("only_json_types"):
            return json_extract_segments(name, quoted_index=False, op=op)(self, expression)
        return json_extract_segments(name)(self, expression)

    return _generate


def _unix_to_time_sql(self: PostgresGenerator, expression: exp.UnixToTime) -> str:
    scale = expression.args.get("scale")
    timestamp = expression.this

    if scale in (None, exp.UnixToTime.SECONDS):
        return self.func("TO_TIMESTAMP", timestamp, self.format_time(expression))

    return self.func(
        "TO_TIMESTAMP",
        exp.Div(this=timestamp, expression=exp.func("POW", 10, scale)),
        self.format_time(expression),
    )


def _levenshtein_sql(self: PostgresGenerator, expression: exp.Levenshtein) -> str:
    name = "LEVENSHTEIN_LESS_EQUAL" if expression.args.get("max_dist") else "LEVENSHTEIN"

    return rename_func(name)(self, expression)


def _versioned_anyvalue_sql(self: PostgresGenerator, expression: exp.AnyValue) -> str:
    # https://www.postgresql.org/docs/16/functions-aggregate.html
    # https://www.postgresql.org/about/featurematrix/
    if self.dialect.version < (16,):
        return any_value_to_max_sql(self, expression)

    return rename_func("ANY_VALUE")(self, expression)


def _round_sql(self: PostgresGenerator, expression: exp.Round) -> str:
    this = expression.this
    decimals = self.sql(expression, "decimals")

    if not decimals:
        return self.func("ROUND", this)

    # ROUND(double precision, integer) is not permitted in Postgres
    # so it's necessary to cast to decimal before rounding.
    if self._with_inferred_type(this).is_type(exp.DType.DOUBLE):
        decimal_type = exp.DType.DECIMAL.into_expr(expressions=expression.expressions)
        this = exp.cast(this, decimal_type)

    if decimals == "0" and expression.text("truncate") == "HALF_TO_EVEN":
        # PostgreSQL rounds numeric ties away from zero. When the whole part is even,
        # a tie has an absolute remainder of 0.5 modulo 2 and must round toward zero.
        source = None
        if this.find(exp.Placeholder, exp.Parameter):
            # Bind once and avoid the % operator in SQL with psycopg placeholders.
            if this.is_type(exp.DType.UNKNOWN):
                this = exp.cast(this, exp.DType.DECIMAL)
            source = exp.select(this.as_("_v")).subquery("_round")
            this = exp.column("_v")

        remainder = exp.var(self.func("MOD", this, "2")) if source else this % 2
        rounded = exp.If(
            this=exp.Abs(this=remainder).eq(exp.Literal.number("0.5")),
            true=exp.Trunc(this=this.copy()),
            false=exp.Round(this=this.copy()),
        )
        return self.sql(exp.select(rounded).from_(source).subquery() if source else rounded)

    return self.func("ROUND", this, decimals)


def _left_right_sql(self: PostgresGenerator, expression: exp.Left | exp.Right) -> str:
    length = expression.expression

    # Postgres drops characters from the other end for a negative length,
    # so clamp it to 0 to return an empty string instead
    if expression.args.get("negative_length_returns_empty"):
        length = exp.If(this=length < 0, true=exp.Literal.number(0), false=length)

    return self.func(expression.sql_name(), expression.this, length)


class PostgresGenerator(generator.Generator):
    SUPPORTS_UNCONSTRAINED_DECIMAL = True
    BARE_OPERATORS = {"<=>"}
    DAYOFWEEK_ZERO_BASED = True
    ARRAY_POSITION_RETURNS_NULL_ON_MISS = True
    SELECT_KINDS = ()
    VARIANCE_NAME = "VAR_SAMP"
    DATE_PART_WITH_EXPRESSION = "DATE_PART"
    TRY_SUPPORTED = False
    SUPPORTS_DECODE_CASE = False
    SUPPORTS_MULTI_ARG_CHR = False

    AFTER_HAVING_MODIFIER_TRANSFORMS = generator.AFTER_HAVING_MODIFIER_TRANSFORMS

    SINGLE_STRING_INTERVAL = True
    RENAME_TABLE_WITH_DB = False
    LOCKING_READS_SUPPORTED = True
    JOIN_HINTS = False
    TABLE_HINTS = False
    QUERY_HINTS = False
    NVL2_SUPPORTED = False
    PARAMETER_TOKEN = "$"
    NAMED_PLACEHOLDER_TOKEN = "%"
    TABLESAMPLE_SIZE_IS_ROWS = False
    TABLESAMPLE_SEED_KEYWORD = "REPEATABLE"
    SUPPORTS_SELECT_INTO = True
    JSON_TYPE_REQUIRED_FOR_EXTRACTION = True
    SUPPORTS_UNLOGGED_TABLES = True
    LIKE_PROPERTY_INSIDE_SCHEMA = True
    MULTI_ARG_DISTINCT = False
    CAN_IMPLEMENT_ARRAY_ANY = True
    SUPPORTS_WINDOW_EXCLUDE = True
    COPY_HAS_INTO_KEYWORD = False
    ARRAY_CONCAT_IS_VAR_LEN = False
    SUPPORTS_MEDIAN = False
    ARRAY_SIZE_DIM_REQUIRED: bool | None = True
    SUPPORTS_BETWEEN_FLAGS = True
    INOUT_SEPARATOR = ""  # PostgreSQL uses "INOUT" (no space)

    SUPPORTED_JSON_PATH_PARTS = {
        exp.JSONPathKey,
        exp.JSONPathRoot,
        exp.JSONPathSubscript,
    }

    def attimezone_sql(self, expression: exp.AtTimeZone) -> str:
        return session_at_time_zone_sql(self, expression) or super().attimezone_sql(expression)

    def timestamp_sql(self, expression: exp.Timestamp) -> str:
        zone = expression.args.get("zone")
        if zone and zone.name.lower() not in TIMEZONES:
            # AT TIME ZONE reads an offset string like '+05:30' with the POSIX sign, the reverse of ISO
            self.unsupported("TIMESTAMP is only supported with a literal named time zone")
        return no_timestamp_sql(self, expression)

    def lateral_sql(self, expression: exp.Lateral) -> str:
        sql = super().lateral_sql(expression)

        if expression.args.get("cross_apply") is not None:
            sql = f"{sql} ON TRUE"

        return sql

    def arraysize_sql(self, expression: exp.ArraySize) -> str:
        # ARRAY_LENGTH(arr, 1) returns NULL for an empty array, whereas CARDINALITY returns 0
        if not expression.expression:
            return self.func("CARDINALITY", expression.this)

        return super().arraysize_sql(expression)

    def star_sql(self, expression: exp.Star) -> str:
        if self.STAR_EXCEPT == "EXCEPT" and expression.args.get("except_"):
            self.unsupported("PostgreSQL does not support EXCEPT in the SELECT projection")

        return super().star_sql(expression)

    TYPE_MAPPING = {
        **generator.Generator.TYPE_MAPPING,
        exp.DType.TINYINT: "SMALLINT",
        exp.DType.FLOAT: "REAL",
        exp.DType.DOUBLE: "DOUBLE PRECISION",
        exp.DType.BINARY: "BYTEA",
        exp.DType.VARBINARY: "BYTEA",
        exp.DType.ROWVERSION: "BYTEA",
        exp.DType.DATETIME: "TIMESTAMP",
        exp.DType.TIMESTAMPNTZ: "TIMESTAMP",
        exp.DType.BLOB: "BYTEA",
    }

    TRANSFORMS = {
        **{
            k: v
            for k, v in generator.Generator.TRANSFORMS.items()
            if k not in (exp.CommentColumnConstraint, exp.JSONObjectAgg)
        },
        exp.AnyValue: _versioned_anyvalue_sql,
        exp.ArrayConcat: array_concat_sql("ARRAY_CAT"),
        exp.ArrayFilter: filter_array_using_unnest,
        exp.ArrayAppend: array_append_sql("ARRAY_APPEND"),
        exp.ArrayPrepend: array_append_sql("ARRAY_PREPEND", swap_params=True),
        exp.BitwiseAndAgg: rename_func("BIT_AND"),
        exp.BitwiseOrAgg: rename_func("BIT_OR"),
        exp.BitwiseXor: lambda self, e: self.binary(e, "#"),
        exp.BitwiseXorAgg: rename_func("BIT_XOR"),
        exp.ColumnDef: transforms.preprocess([_auto_increment_to_serial, _serial_to_generated]),
        exp.ConvertToCharset: lambda self, e: self.func(
            "CONVERT", e.this, e.args.get("source"), e.args["dest"]
        ),
        exp.CurrentDate: no_paren_current_date_sql,
        exp.CurrentUser: lambda *_: "CURRENT_USER",
        exp.CurrentVersion: rename_func("VERSION"),
        exp.DateAdd: _date_add_sql("+"),
        exp.DateDiff: _date_diff_sql,
        exp.DateFromParts: rename_func("MAKE_DATE"),
        exp.DateStrToDate: datestrtodate_sql,
        exp.DateSub: _date_add_sql("-"),
        exp.DatetimeAdd: _date_add_sql("+"),
        exp.DatetimeSub: _date_add_sql("-"),
        exp.Day: _day_month_year_sql,
        exp.DayOfWeekIso: lambda self, e: self.sql(
            exp.Extract(this=exp.var("ISODOW"), expression=e.this)
        ),
        exp.Explode: rename_func("UNNEST"),
        exp.ExplodingGenerateSeries: rename_func("GENERATE_SERIES"),
        exp.GenerateSeries: generate_series_sql("GENERATE_SERIES"),
        exp.Getbit: getbit_sql,
        exp.GroupConcat: lambda self, e: groupconcat_sql(
            self, e, func_name="STRING_AGG", within_group=False
        ),
        exp.IntDiv: rename_func("DIV"),
        exp.JSONArrayAgg: lambda self, e: self.func(
            "JSON_AGG",
            self.sql(e, "this"),
            suffix=f"{self.sql(e, 'order')})",
        ),
        exp.JSONExtract: _json_extract_sql("JSON_EXTRACT_PATH", "->"),
        exp.JSONExtractScalar: _json_extract_sql("JSON_EXTRACT_PATH_TEXT", "->>"),
        exp.JSONBExtract: lambda self, e: arrow_json_extract_sql(self, e, op="#>"),
        exp.JSONBExtractScalar: lambda self, e: arrow_json_extract_sql(self, e, op="#>>"),
        exp.ParseJSON: lambda self, e: self.sql(exp.cast(e.this, exp.DType.JSON)),
        exp.JSONPathKey: json_path_key_only_name,
        exp.JSONPathRoot: lambda *_: "",
        exp.JSONPathSubscript: lambda self, e: self.json_path_part(e.this),
        exp.LastDay: no_last_day_sql,
        exp.Left: _left_right_sql,
        exp.LogicalOr: rename_func("BOOL_OR"),
        exp.LogicalAnd: rename_func("BOOL_AND"),
        exp.Max: max_or_greatest,
        exp.MapFromEntries: no_map_from_entries_sql,
        exp.Min: min_or_least,
        exp.Merge: merge_without_target_sql,
        exp.Month: _day_month_year_sql,
        exp.PartitionedByProperty: lambda self, e: f"PARTITION BY {self.sql(e, 'this')}",
        exp.PercentileCont: transforms.preprocess([transforms.add_within_group_for_percentiles]),
        exp.PercentileDisc: transforms.preprocess([transforms.add_within_group_for_percentiles]),
        exp.Pivot: no_pivot_sql,
        exp.Rand: rename_func("RANDOM"),
        exp.RegexpILike: lambda self, e: self.binary(e, "~*"),
        exp.RegexpReplace: lambda self, e: self.func(
            "REGEXP_REPLACE",
            e.this,
            e.expression,
            e.args.get("replacement") or exp.Literal.string(""),
            e.args.get("position"),
            e.args.get("occurrence"),
            regexp_replace_global_modifier(e),
        ),
        exp.Right: _left_right_sql,
        exp.Round: _round_sql,
        exp.Select: transforms.preprocess(
            [
                transforms.eliminate_semi_and_anti_joins,
                transforms.eliminate_qualify,
            ]
        ),
        exp.SHA2: lambda self, e: self.func(
            "ENCODE", sha256_sql(self, e), exp.Literal.string("hex")
        ),
        exp.SHA2Digest: sha2_digest_sql,
        exp.StrPosition: lambda self, e: strposition_sql(self, e, func_name="POSITION"),
        exp.StrToDate: lambda self, e: self.func("TO_DATE", e.this, self.format_time(e)),
        exp.StrToTime: lambda self, e: self.func("TO_TIMESTAMP", e.this, self.format_time(e)),
        exp.StructExtract: struct_extract_sql,
        exp.Substring: _substring_sql,
        exp.TimeFromParts: rename_func("MAKE_TIME"),
        exp.TimestampFromParts: rename_func("MAKE_TIMESTAMP"),
        exp.TimestampTrunc: timestamptrunc_sql(zone=True),
        exp.TimestampAdd: _date_add_sql("+"),
        exp.TimestampSub: _date_add_sql("-"),
        exp.TimeStrToTime: timestrtotime_sql,
        exp.TimeToStr: lambda self, e: self.func("TO_CHAR", e.this, self.format_time(e)),
        exp.ToChar: lambda self, e: (
            self.function_fallback_sql(e) if e.args.get("format") else self.tochar_sql(e)
        ),
        exp.Trim: trim_sql,
        exp.TryCast: no_trycast_sql,
        exp.TsOrDsAdd: _date_add_sql("+"),
        exp.TsOrDsDiff: _date_diff_sql,
        exp.UnixToTime: lambda self, e: self.func("TO_TIMESTAMP", e.this),
        exp.Uuid: lambda *_: "GEN_RANDOM_UUID()",
        exp.TimeToUnix: lambda self, e: self.func("DATE_PART", exp.Literal.string("epoch"), e.this),
        exp.VariancePop: rename_func("VAR_POP"),
        exp.Xor: bool_xor_sql,
        exp.Year: _day_month_year_sql,
        exp.Unicode: rename_func("ASCII"),
        exp.UnixToTime: _unix_to_time_sql,
        exp.Levenshtein: _levenshtein_sql,
        exp.JSONBObjectAgg: rename_func("JSONB_OBJECT_AGG"),
        exp.CountIf: count_if_to_sum,
        exp.FileFormatProperty: lambda self, e: f"USING {self.sql(e, 'this')}",
        exp.TableSpaceProperty: lambda self, e: f"TABLESPACE {self.sql(e, 'this')}",
    }

    PROPERTIES_LOCATION = {
        **generator.Generator.PROPERTIES_LOCATION,
        exp.FileFormatProperty: exp.Properties.Location.POST_SCHEMA,
        exp.OnCommitProperty: exp.Properties.Location.POST_WITH,
        exp.PartitionedByProperty: exp.Properties.Location.POST_SCHEMA,
        exp.TableSpaceProperty: exp.Properties.Location.POST_WITH,
        exp.TransientProperty: exp.Properties.Location.UNSUPPORTED,
        exp.VolatileProperty: exp.Properties.Location.UNSUPPORTED,
    }

    def with_properties(self, properties: exp.Properties) -> str:
        with_properties = []
        post_with = []
        for prop in properties.expressions:
            if isinstance(prop, (exp.OnCommitProperty, exp.TableSpaceProperty)):
                post_with.append(prop)
            else:
                with_properties.append(prop)

        post_with.sort(key=lambda prop: isinstance(prop, exp.TableSpaceProperty))
        sql = super().with_properties(exp.Properties(expressions=with_properties))
        post_sql = self.expressions(sqls=post_with, sep=" ", indent=False)
        return sql + self.seg(post_sql, sep=" " if sql else "") if post_sql else sql

    def _native_dayofweek_sql(self, expression: exp.DayOfWeek) -> str:
        return self.sql(exp.Extract(this=exp.var("DOW"), expression=expression.this))

    def extract_sql(self, expression: exp.Extract) -> str:
        if not expression.args.get("date_part"):
            return super().extract_sql(expression)

        part = expression.this
        name = self.DATE_PART_WITH_EXPRESSION
        if isinstance(part, exp.Var):
            name = "DATE_PART"
            part = exp.Literal.string(part.name.lower())
        return self.func(name, part, expression.expression)

    def bytestring_sql(self, expression: exp.ByteString) -> str:
        if not expression.args.get("is_bytes"):
            return super().bytestring_sql(expression)

        return self.func(
            "DECODE",
            exp.Literal.string(expression.this.encode("latin-1").hex()),
            exp.Literal.string("hex"),
        )

    def hexstring_sql(
        self, expression: exp.HexString, binary_function_repr: str | None = None
    ) -> str:
        # PostgreSQL's X'...' syntax denotes bits, even when the digits form whole bytes.
        if (
            self.dialect.HEX_START
            and not binary_function_repr
            and expression.literal_type == exp.DType.BINARY
        ):
            digits = expression.this
            if len(digits) % 2:
                digits = f"0{digits}"
            return self.func("DECODE", exp.Literal.string(digits), exp.Literal.string("hex"))
        return super().hexstring_sql(expression, binary_function_repr)

    def encode_sql(self, expression: exp.Encode) -> str:
        charset = expression.args.get("charset")
        # PostgreSQL ENCODE takes a binary output format. CONVERT_TO encodes text as bytes.
        if charset and charset.is_string and charset.name.lower() in ("utf-8", "utf8"):
            return self.func("CONVERT_TO", expression.this, charset)
        return self.function_fallback_sql(expression)

    def _hex_md5_sql(self, expression: exp.Hex) -> str | None:
        digest = expression.this.unnest()
        if isinstance(digest, exp.MD5Digest) and not digest.expressions:
            return self.func("MD5", digest.this)
        return None

    def hex_sql(self, expression: exp.Hex) -> str:
        self._warn_unsupported_arg(expression, "case")
        md5 = self._hex_md5_sql(expression)
        return self.func("UPPER", md5) if md5 else super().hex_sql(expression)

    def lowerhex_sql(self, expression: exp.LowerHex) -> str:
        return self._hex_md5_sql(expression) or super().lowerhex_sql(expression)

    def jsonobjectagg_sql(self, expression: exp.JSONObjectAgg) -> str:
        args = expression.expressions
        pair = args[0] if len(args) == 1 else None
        # Only the SQL/JSON spelling, JSON_OBJECTAGG, accepts these clauses.
        if (
            isinstance(pair, exp.FormatJson)
            or expression.args.get("null_handling")
            or expression.args.get("unique_keys") is not None
            or expression.args.get("return_type")
            or expression.args.get("encoding")
        ):
            return self._jsonobject_sql(expression)

        if isinstance(pair, exp.JSONKeyValue):
            args = [pair.this, pair.expression]
        return self.func("JSON_OBJECT_AGG", *args)

    def schemacommentproperty_sql(self, expression: exp.SchemaCommentProperty) -> str:
        self.unsupported("Table comments are not supported in the CREATE statement")
        return ""

    def commentcolumnconstraint_sql(self, expression: exp.CommentColumnConstraint) -> str:
        self.unsupported("Column comments are not supported in the CREATE statement")
        return ""

    def columndef_sql(self, expression: exp.ColumnDef, sep: str = " ") -> str:
        # PostgreSQL places parameter modes BEFORE parameter name
        param_constraint = expression.find(exp.InOutColumnConstraint)

        if param_constraint:
            mode_sql = self.sql(param_constraint)
            param_constraint.pop()  # Remove to prevent double-rendering
            base_sql = super().columndef_sql(expression, sep)
            return f"{mode_sql} {base_sql}"

        return super().columndef_sql(expression, sep)

    def unnest_sql(self, expression: exp.Unnest) -> str:
        if len(expression.expressions) == 1:
            arg = expression.expressions[0]
            if isinstance(arg, exp.GenerateDateArray):
                generate_series: exp.Expr = exp.GenerateSeries(**arg.args)
                if isinstance(expression.parent, (exp.From, exp.Join)):
                    generate_series = (
                        exp.select("value::date")
                        .from_(exp.Table(this=generate_series).as_("_t", table=["value"]))
                        .subquery(expression.args.get("alias") or "_unnested_generate_series")
                    )
                return self.sql(generate_series)

            # Repeated casts to the same type hide a JSON source behind an array-typed cast
            inner = arg
            while (
                isinstance(inner, exp.Cast)
                and isinstance(inner.this, exp.Cast)
                and inner.this.to == inner.to
            ):
                inner = inner.this
            if inner is not arg and inner.this.is_type(exp.DType.JSON):
                arg = inner

            if (
                isinstance(arg, exp.Cast)
                and arg.to.is_type("array<json>")
                and not arg.this.is_type(exp.DType.ARRAY)
            ):
                arg_as_json = self.sql(exp.cast(arg.this, exp.DType.JSON))
                alias = self.sql(expression, "alias")
                alias = f" AS {alias}" if alias else ""

                if expression.args.get("offset"):
                    self.unsupported("Unsupported JSON_ARRAY_ELEMENTS with offset")

                return f"JSON_ARRAY_ELEMENTS({arg_as_json}){alias}"

            # PostgreSQL before 16 requires an alias for subqueries in FROM.
            if query := transforms.unnest_with_offset(expression, require_alias=True):
                if isinstance(expression.parent, exp.Join):
                    return self.sql(exp.Lateral(this=query))
                return self.sql(query)

        return super().unnest_sql(expression)

    def bracket_sql(self, expression: exp.Bracket) -> str:
        """Forms like ARRAY[1, 2, 3][3] aren't allowed; we need to wrap the ARRAY."""
        if isinstance(expression.this, exp.Array):
            expression.set("this", exp.paren(expression.this, copy=False))

        return super().bracket_sql(expression)

    def matchagainst_sql(self, expression: exp.MatchAgainst) -> str:
        this = self.sql(expression, "this")
        expressions = [f"{self.sql(e)} @@ {this}" for e in expression.expressions]
        sql = " OR ".join(expressions)
        return f"({sql})" if len(expressions) > 1 else sql

    def alterset_sql(self, expression: exp.AlterSet) -> str:
        exprs = self.expressions(expression, flat=True)
        exprs = f"({exprs})" if exprs else ""

        access_method = self.sql(expression, "access_method")
        access_method = f"ACCESS METHOD {access_method}" if access_method else ""
        tablespace = self.sql(expression, "tablespace")
        tablespace = f"TABLESPACE {tablespace}" if tablespace else ""
        option = self.sql(expression, "option")

        return f"SET {exprs}{access_method}{tablespace}{option}"

    def datatype_sql(self, expression: exp.DataType) -> str:
        if expression.is_type(exp.DType.ARRAY):
            if expression.expressions:
                values = self.expressions(expression, key="values", flat=True)
                return f"{self.expressions(expression, flat=True)}[{values}]"
            return "ARRAY"

        if expression.is_type(exp.DType.ENUM):
            return f"ENUM ({self.expressions(expression, flat=True)})"

        if expression.is_type(exp.DType.DOUBLE, exp.DType.FLOAT) and expression.expressions:
            # Postgres doesn't support precision for REAL and DOUBLE PRECISION types
            return f"FLOAT({self.expressions(expression, flat=True)})"

        return super().datatype_sql(expression)

    def cast_sql(self, expression: exp.Cast, safe_prefix: str | None = None) -> str:
        this = expression.this

        # Postgres casts DIV() to decimal for transpilation but when roundtripping it's superfluous
        if (
            isinstance(this, exp.IntDiv)
            and exp.IntDiv in self.TRANSFORMS
            and expression.to == exp.DType.DECIMAL.into_expr()
        ):
            return self.sql(this)

        return super().cast_sql(expression, safe_prefix=safe_prefix)

    def array_sql(self, expression: exp.Array) -> str:
        exprs = expression.expressions
        func_name = self.normalize_func("ARRAY")

        if isinstance(seq_get(exprs, 0), exp.Query):
            return f"{func_name}({self.sql(exprs[0])})"

        return f"{func_name}{inline_array_sql(self, expression)}"

    def struct_sql(self, expression: exp.Struct) -> str:
        fields = expression.expressions

        if any(isinstance(e, (exp.PropertyEQ, exp.Alias)) for e in fields):
            self.unsupported("PostgreSQL does not support named structs")

        return self.func(
            "ROW",
            *[e.expression if isinstance(e, exp.PropertyEQ) else e.unalias() for e in fields],
        )

    def computedcolumnconstraint_sql(self, expression: exp.ComputedColumnConstraint) -> str:
        return f"GENERATED ALWAYS AS ({self.sql(expression, 'this')}) STORED"

    def isascii_sql(self, expression: exp.IsAscii) -> str:
        return f"({self.sql(expression.this)} ~ '^[[:ascii:]]*$')"

    def ignorenulls_sql(self, expression: exp.IgnoreNulls) -> str:
        # https://www.postgresql.org/docs/current/functions-window.html
        self.unsupported("PostgreSQL does not support IGNORE NULLS.")
        return self.sql(expression.this)

    def respectnulls_sql(self, expression: exp.RespectNulls) -> str:
        # https://www.postgresql.org/docs/current/functions-window.html
        self.unsupported("PostgreSQL does not support RESPECT NULLS.")
        return self.sql(expression.this)

    @unsupported_args("options")
    def regexpfullmatch_sql(self, expression: exp.RegexpFullMatch) -> str:
        pattern = expression.expression.unnest()
        if not pattern.is_string or not _REGEXP_FULL_MATCH_METACHARS.isdisjoint(pattern.name):
            self.unsupported(
                "Only plain literal REGEXP_FULL_MATCH patterns translate to SIMILAR TO"
            )

        predicate = exp.SimilarTo(this=expression.this, expression=expression.expression)
        return self.sql(exp.paren(predicate, copy=False))

    # PostgreSQL reads adjacent +~ and ~+ as single operator names.
    def pos_sql(self, expression: exp.Pos) -> str:
        operand = self.sql(expression, "this")
        return f"+ {operand}" if operand.startswith("~") else f"+{operand}"

    def bitwisenot_sql(self, expression: exp.BitwiseNot) -> str:
        operand = self.sql(expression, "this")
        return f"~ {operand}" if operand.startswith("+") else f"~{operand}"

    def regexplike_sql(self, expression: exp.RegexpLike) -> str:
        flag = expression.args.get("flag")
        if not flag:
            return self.binary(expression, "~")

        # Postgres has no flags argument for ~, only the case-insensitive ~* operator. Of the
        # case flags, the last one wins, e.g. 'ic' is case-sensitive and 'ci' is not
        flags = flag.name if flag.is_string else ""
        if not flag.is_string or set(flags) - {"i", "c"}:
            self.unsupported("Only the case flags 'i' and 'c' are supported for ~ in Postgres")

        return self.binary(expression, "~*" if flags.rfind("i") > flags.rfind("c") else "~")

    @unsupported_args("this")
    def currentschema_sql(self, expression: exp.CurrentSchema) -> str:
        return "CURRENT_SCHEMA"

    def currenttime_sql(self, expression: exp.CurrentTime) -> str:
        precision = expression.this
        return self.func("CURRENT_TIME", precision) if precision else "CURRENT_TIME"

    def currenttimestamp_sql(self, expression: exp.CurrentTimestamp) -> str:
        # Other dialects can use this argument for a time zone instead of a precision.
        precision = expression.this
        if precision and precision.is_int:
            return self.func("CURRENT_TIMESTAMP", precision)
        return "CURRENT_TIMESTAMP"

    def interval_sql(self, expression: exp.Interval) -> str:
        unit = expression.text("unit").lower()

        this = expression.this
        if unit.startswith("quarter") and isinstance(this, exp.Literal):
            # Postgres has no QUARTER unit and no exponents in interval strings
            quarters = to_int(this.to_py())
            if quarters is None:
                self.unsupported("Postgres intervals need a whole number of quarters")
            else:
                this.replace(exp.Literal.string(quarters * 3))
                expression.args["unit"].replace(exp.var("MONTH"))

        return super().interval_sql(expression)

    def placeholder_sql(self, expression: exp.Placeholder) -> str:
        if expression.args.get("jdbc"):
            return "?"

        this = f"({expression.name})" if expression.this else ""
        return f"{self.NAMED_PLACEHOLDER_TOKEN}{this}s"

    def arraycontains_sql(self, expression: exp.ArrayContains) -> str:
        # Convert DuckDB's LIST_CONTAINS(array, value) to PostgreSQL
        # DuckDB behavior:
        #   - LIST_CONTAINS([1,2,3], 2) -> true
        #   - LIST_CONTAINS([1,2,3], 4) -> false
        #   - LIST_CONTAINS([1,2,NULL], 4) -> false (not NULL)
        #   - LIST_CONTAINS([1,2,3], NULL) -> NULL
        #
        # PostgreSQL equivalent: CASE WHEN value IS NULL THEN NULL
        #                            ELSE COALESCE(value = ANY(array), FALSE) END
        value = expression.expression
        array = expression.this

        coalesce_expr = exp.Coalesce(
            this=value.eq(exp.Any(this=exp.paren(expression=array, copy=False))),
            expressions=[exp.false()],
        )

        case_expr = (
            exp.Case()
            .when(exp.Is(this=value, expression=exp.null()), exp.null(), copy=False)
            .else_(coalesce_expr, copy=False)
        )

        return self.sql(case_expr)

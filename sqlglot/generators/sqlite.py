from __future__ import annotations

import typing as t

from sqlglot import exp, generator, transforms
from sqlglot.dialects.dialect import (
    any_value_to_max_sql,
    arrow_json_extract_sql,
    count_if_to_sum,
    generate_series_sql,
    groupconcat_sql,
    no_ilike_sql,
    no_pivot_sql,
    no_tablesample_sql,
    no_trycast_sql,
    rename_func,
    strposition_sql,
)
from sqlglot.generator import unsupported_args
from sqlglot.helper import find_new_name
from sqlglot.optimizer.helpers import projection_has_aggregate
from sqlglot.parsers.sqlite import SQLITE_NOW
from sqlglot.tokens import TokenType

DATETIME_TYPES = (
    exp.DType.DATETIME,
    exp.DType.TIMESTAMP,
    exp.DType.TIMESTAMPNTZ,
    exp.DType.TIMESTAMPTZ,
    exp.DType.TIMESTAMPLTZ,
)
DATE_PART_FORMATS = {
    "YEAR": "%Y",
    "MONTH": "%m",
    "DAY": "%d",
    "DOY": "%j",
    "DAYOFYEAR": "%j",
    "QUARTER": "%m",
}


def _division_template(sql: str) -> exp.Expr:
    # The divisions in the templates already use SQLite's native arithmetic.
    template: exp.Expr = exp.maybe_parse(sql)
    for div in template.find_all(exp.Div):
        div.set("typed", True)
    return template


def _transform_create(expression: exp.Expr) -> exp.Expr:
    """Move primary key to a column and place auto_increment after it."""
    schema = expression.this

    if isinstance(expression, exp.Create) and isinstance(schema, exp.Schema):
        defs = {}
        primary_key = None

        for e in schema.expressions:
            if isinstance(e, exp.ColumnDef):
                defs[e.name] = e
            elif isinstance(e, exp.PrimaryKey):
                primary_key = e

        if primary_key and len(primary_key.expressions) == 1:
            column = defs[primary_key.expressions[0].name]
            column.append(
                "constraints", exp.ColumnConstraint(kind=exp.PrimaryKeyColumnConstraint())
            )
            schema.expressions.remove(primary_key)

        for column in defs.values():
            primary_key_index = -1
            auto_increment = None
            auto_increment_index = -1

            for i, constraint in enumerate(column.constraints):
                if isinstance(constraint.kind, exp.PrimaryKeyColumnConstraint):
                    primary_key_index = i
                elif isinstance(constraint.kind, exp.AutoIncrementColumnConstraint):
                    auto_increment = constraint
                    auto_increment_index = i

            if auto_increment is not None and 0 <= auto_increment_index < primary_key_index:
                column.constraints.remove(auto_increment)
                column.constraints.insert(primary_key_index, auto_increment)

    return expression


def _generated_to_auto_increment(expression: exp.Expr) -> exp.Expr:
    if not isinstance(expression, exp.ColumnDef):
        return expression

    generated = expression.find(exp.GeneratedAsIdentityColumnConstraint)

    # Only rewrite true identity columns. Expression-bearing forms are computed
    # columns (GENERATED ALWAYS AS (expr)) and must keep their expression.
    if generated and generated.expression is None:
        t.cast(exp.ColumnConstraint, generated.parent).pop()

        not_null = expression.find(exp.NotNullColumnConstraint)
        if not_null:
            t.cast(exp.ColumnConstraint, not_null.parent).pop()

        expression.append(
            "constraints", exp.ColumnConstraint(kind=exp.AutoIncrementColumnConstraint())
        )

    return expression


def _date_delta_operands(expression: exp.Expr) -> tuple[exp.Expr, exp.Expr] | None:
    if isinstance(expression, (exp.DateAdd, exp.DateSub)):
        return expression.this, expression.expression
    if isinstance(expression, (exp.Add, exp.Sub)):
        base, interval = expression.left, expression.right
        if (
            isinstance(expression, exp.Add)
            and isinstance(base, exp.Interval)
            and not isinstance(interval, exp.Interval)
        ):
            base, interval = interval, base
        if isinstance(interval, exp.Interval) and interval.unit:
            return base, interval
    return None


def _uncast_timestamp(expression: exp.Expr) -> exp.Expr:
    expression = expression.unnest()
    while isinstance(expression, exp.Cast) and expression.is_type(*DATETIME_TYPES):
        if expression.to.expressions:
            precision = expression.to.expressions[0].this
            # SQLite date functions preserve milliseconds. A coarser cast can change the comparison.
            if (
                not isinstance(precision, exp.Literal)
                or not precision.is_int
                or int(precision.to_py()) < 3
            ):
                break
        expression = expression.this.unnest()
    return expression


def _comparison_sql(op: str) -> t.Callable[[SQLiteGenerator, exp.Binary], str]:
    def _sql(self: SQLiteGenerator, expression: exp.Binary) -> str:
        self._coerce_date_comparison(expression.left, expression.right)
        return self.binary(expression, op)

    return _sql


def _is_sqlite_aggregate(func: exp.AggFunc) -> bool:
    # SQLite's MIN and MAX are scalar when called with multiple arguments.
    return not isinstance(func, (exp.Min, exp.Max)) or (
        not func.expressions and func.args.get("count") is None
    )


def _has_aggregate_projection(select: exp.Select) -> bool:
    # SQLite requires a projected aggregate outside any window to allow ungrouped HAVING.
    if select.args.get("having"):
        return any(
            isinstance(node, exp.AggFunc) and _is_sqlite_aggregate(node)
            for projection in select.selects
            for node in projection.walk(prune=lambda n: isinstance(n, (exp.Query, exp.Window)))
        )

    return any(
        projection_has_aggregate(
            p, select.args.get("windows"), aggregate_filter=_is_sqlite_aggregate
        )
        for p in select.selects
    )


class SQLiteGenerator(generator.Generator):
    SELECT_KINDS = ()
    TRY_SUPPORTED = False
    SUPPORTS_UESCAPE = False
    SUPPORTS_DECODE_CASE = False
    SET_OP_PARENTHESIZED_OPERANDS = False

    AFTER_HAVING_MODIFIER_TRANSFORMS = generator.AFTER_HAVING_MODIFIER_TRANSFORMS

    JOIN_HINTS = False
    TABLE_HINTS = False
    QUERY_HINTS = False
    NVL2_SUPPORTED = False
    JSON_PATH_BRACKETED_KEY_SUPPORTED = False
    SUPPORTS_CREATE_TABLE_LIKE = False
    SUPPORTS_TABLE_ALIAS_COLUMNS = False
    SUPPORTS_TO_NUMBER = False
    SUPPORTS_WINDOW_EXCLUDE = True
    EXCEPT_INTERSECT_SUPPORT_ALL_CLAUSE = False
    SUPPORTS_MEDIAN = False
    JSON_KEY_VALUE_PAIR_SEP = ","
    PARSE_JSON_NAME: str | None = None

    SUPPORTED_JSON_PATH_PARTS = {
        exp.JSONPathKey,
        exp.JSONPathRoot,
        exp.JSONPathSubscript,
    }

    TYPE_MAPPING = {
        **{k: v for k, v in generator.Generator.TYPE_MAPPING.items() if k != exp.DType.BLOB},
        exp.DType.BOOLEAN: "INTEGER",
        exp.DType.TINYINT: "INTEGER",
        exp.DType.SMALLINT: "INTEGER",
        exp.DType.INT: "INTEGER",
        exp.DType.BIGINT: "INTEGER",
        exp.DType.FLOAT: "REAL",
        exp.DType.DOUBLE: "REAL",
        exp.DType.DECIMAL: "REAL",
        exp.DType.CHAR: "TEXT",
        exp.DType.NCHAR: "TEXT",
        exp.DType.VARCHAR: "TEXT",
        exp.DType.NVARCHAR: "TEXT",
        exp.DType.BINARY: "BLOB",
        exp.DType.VARBINARY: "BLOB",
    }

    TOKEN_MAPPING = {
        TokenType.AUTO_INCREMENT: "AUTOINCREMENT",
    }

    TRANSFORMS = {
        **generator.Generator.TRANSFORMS,
        exp.AnyValue: any_value_to_max_sql,
        exp.Chr: rename_func("CHAR"),
        exp.CountIf: count_if_to_sum,
        exp.Create: transforms.preprocess([_transform_create]),
        exp.CurrentDate: lambda *_: "CURRENT_DATE",
        exp.CurrentTime: lambda *_: "CURRENT_TIME",
        exp.CurrentTimestamp: lambda *_: "CURRENT_TIMESTAMP",
        exp.CurrentVersion: lambda *_: "SQLITE_VERSION()",
        exp.ColumnDef: transforms.preprocess([_generated_to_auto_increment]),
        exp.DateStrToDate: lambda self, e: self.sql(e, "this"),
        exp.EQ: _comparison_sql("="),
        exp.GT: _comparison_sql(">"),
        exp.GTE: _comparison_sql(">="),
        exp.If: rename_func("IIF"),
        exp.ILike: no_ilike_sql,
        exp.JSONArrayAgg: unsupported_args("order", "null_handling", "return_type", "strict")(
            rename_func("JSON_GROUP_ARRAY")
        ),
        exp.JSONObjectAgg: lambda self, e: self._jsonobject_sql(e, name="JSON_GROUP_OBJECT"),
        exp.Levenshtein: unsupported_args("ins_cost", "del_cost", "sub_cost", "max_dist")(
            rename_func("EDITDIST3")
        ),
        exp.LogicalOr: rename_func("MAX"),
        exp.LogicalAnd: rename_func("MIN"),
        exp.LT: _comparison_sql("<"),
        exp.LTE: _comparison_sql("<="),
        exp.NEQ: _comparison_sql("<>"),
        exp.NullSafeEQ: _comparison_sql("IS"),
        exp.NullSafeNEQ: _comparison_sql("IS NOT"),
        exp.Pivot: no_pivot_sql,
        exp.RegexpLike: lambda self, e: self.binary(e, "REGEXP"),
        exp.Select: transforms.preprocess(
            [
                transforms.eliminate_distinct_on,
                transforms.eliminate_qualify,
                transforms.eliminate_semi_and_anti_joins,
            ]
        ),
        exp.StrPosition: lambda self, e: strposition_sql(self, e, func_name="INSTR"),
        exp.Subquery: transforms.preprocess([transforms.pushdown_alias_column_names]),
        exp.TableSample: no_tablesample_sql,
        exp.TimeStrToTime: lambda self, e: self.sql(e, "this"),
        exp.TimeToStr: lambda self, e: self.func("STRFTIME", self.format_time(e), e.this),
        exp.TryCast: no_trycast_sql,
        exp.TsOrDsToTimestamp: lambda self, e: self.sql(e, "this"),
    }

    # SQLite doesn't generally support CREATE TABLE .. properties
    # https://www.sqlite.org/lang_createtable.html
    PROPERTIES_LOCATION = {
        **{
            prop: exp.Properties.Location.UNSUPPORTED
            for prop in generator.Generator.PROPERTIES_LOCATION
        },
        # There are a few exceptions (e.g. temporary tables) which are supported or
        # can be transpiled to SQLite, so we explicitly override them accordingly
        exp.LikeProperty: exp.Properties.Location.POST_SCHEMA,
        exp.ModuleProperty: exp.Properties.Location.POST_SCHEMA,
        exp.StrictProperty: exp.Properties.Location.POST_SCHEMA,
        exp.TemporaryProperty: exp.Properties.Location.POST_CREATE,
        exp.VirtualProperty: exp.Properties.Location.POST_CREATE,
        exp.WithoutRowidProperty: exp.Properties.Location.POST_SCHEMA,
    }

    LIMIT_FETCH = "LIMIT"

    def root_properties(self, properties: exp.Properties) -> str:
        return self.expressions(properties, indent=False, sep=", ")

    def group_sql(self, expression: exp.Group) -> str:
        if any(isinstance(e, exp.Tuple) and not e.expressions for e in expression.expressions):
            select = expression.parent
            if (
                len(expression.expressions) == 1
                and not any(
                    expression.args.get(k) for k in ("grouping_sets", "cube", "rollup", "totals")
                )
                and isinstance(select, exp.Select)
                and _has_aggregate_projection(select)
            ):
                return ""

            self.unsupported("SQLite does not support GROUP BY ()")

        return super().group_sql(expression)

    def offset_limit_modifiers(
        self, expression: exp.Expr, fetch: bool, limit: exp.Fetch | exp.Limit | None
    ) -> list[str]:
        if expression.args.get("offset") and (
            not limit or (isinstance(limit, exp.Limit) and limit.is_limit_all)
        ):
            limit = exp.Limit(expression=exp.Literal.number(-1))
        return super().offset_limit_modifiers(expression, fetch, limit)

    def subquery_sql(self, expression: exp.Subquery, sep: str = " AS ") -> str:
        if any(expression.args.get(key) for key in ("order", "limit", "offset")):
            query = expression.this
            keys = ("order", "limit", "offset", "with_")
            # Merge grouping modifiers unless doing so would overwrite an inner clause.
            if any(expression.args.get(key) and query.args.get(key) for key in keys):
                query = exp.select("*").from_(query.subquery(copy=False), copy=False)
            for key in keys:
                if value := expression.args.get(key):
                    query.set(key, value.pop())
            return self.sql(query)

        return super().subquery_sql(expression, sep=sep)

    def autoincrementcolumnconstraint_sql(
        self, expression: exp.AutoIncrementColumnConstraint
    ) -> str:
        column = expression.find_ancestor(exp.ColumnDef)
        if column and column.find(exp.PrimaryKeyColumnConstraint):
            return super().autoincrementcolumnconstraint_sql(expression)

        self.unsupported("SQLite AUTOINCREMENT requires an INTEGER PRIMARY KEY")
        return ""

    def insert_sql(self, expression: exp.Insert) -> str:
        if expression.args.get("ignore"):
            expression.set("ignore", False)
            expression.set("alternative", "IGNORE")

        return super().insert_sql(expression)

    def rand_sql(self, expression: exp.Rand) -> str:
        random = self.func("RANDOM", expression.this)
        if any(expression.args.values()):
            return random

        # Keep 53 bits so even the largest draw is exactly representable and strictly below 1 after division.
        return f"(CAST({random} & 9007199254740991 AS REAL) / 9007199254740992)"

    def bitwiseandagg_sql(self, expression: exp.BitwiseAndAgg) -> str:
        self.unsupported("BITWISE_AND aggregation is not supported in SQLite")
        return self.function_fallback_sql(expression)

    def bitwiseoragg_sql(self, expression: exp.BitwiseOrAgg) -> str:
        self.unsupported("BITWISE_OR aggregation is not supported in SQLite")
        return self.function_fallback_sql(expression)

    def bitwisexoragg_sql(self, expression: exp.BitwiseXorAgg) -> str:
        self.unsupported("BITWISE_XOR aggregation is not supported in SQLite")
        return self.function_fallback_sql(expression)

    def jsonextract_sql(self, expression: exp.JSONExtract) -> str:
        if expression.expressions:
            return self.function_fallback_sql(expression)
        return arrow_json_extract_sql(self, expression)

    def jsonextractscalar_sql(self, expression: exp.JSONExtractScalar) -> str:
        if expression.args.get("json_subtype"):
            # json_extract() keeps the JSON subtype on object/array results;
            # ->> strips it, observable when the result feeds another JSON function
            return self.func("JSON_EXTRACT", expression.this, expression.expression)
        return arrow_json_extract_sql(self, expression)

    def attimezone_sql(self, expression: exp.AtTimeZone) -> str:
        if expression == SQLITE_NOW:
            # SQLite date functions accept 'now' directly and retain its milliseconds.
            if expression.arg_key == "this" and isinstance(
                expression.parent, (exp.Date, exp.TimeToStr)
            ):
                return "'now'"
            return self.func("STRFTIME", "'%Y-%m-%d %H:%M:%f'", "'now'")
        return super().attimezone_sql(expression)

    _DIVISION_CHAIN: t.ClassVar[exp.Expr] = exp.maybe_parse(
        """(WITH RECURSIVE _division(_step, _q, _d) AS (
               SELECT 1, :numerator, :first
               UNION ALL
               SELECT _step + 1, :quotient, :divisor FROM _division WHERE _step <= :depth
           )
           SELECT _q FROM _division WHERE _step > :depth)"""
    )
    _DECIMAL_QUOTIENT: t.ClassVar[exp.Expr] = _division_template(
        "IIF(:q % :d = 0, :q, CAST(:q AS REAL)) / :d"
    )
    # PostgreSQL can round a wide NUMERIC quotient to scale zero. Round just the
    # remainder so an integral dividend (even one projected as REAL) keeps its low bits.
    _ROUNDED_QUOTIENT: t.ClassVar[exp.Expr] = _division_template(
        """CASE WHEN :q % :d = 0 THEN :q / :d
                WHEN NOT :q / :d BETWEEN -9999999999999999 AND 9999999999999999
                     AND CAST(:q AS INTEGER) = :q AND TYPEOF(:d) = 'integer'
                THEN CAST(:q AS INTEGER) / :d + CAST(ROUND(CAST(:q % :d AS REAL) / :d) AS INTEGER)
                ELSE CAST(:q AS REAL) / :d END"""
    )

    def _prepare_decimal_division(self, expression: exp.Div) -> str | None:
        chain = [expression]
        left = expression.left
        while (
            isinstance(inner := left.unnest(), exp.Div)
            and inner.kind == "decimal"
            and self._requires_decimal_promotion(inner)
        ):
            chain.append(inner)
            left = inner.left
        chain.reverse()
        rounded = (
            chain[0].args.get("typed")
            and left.type
            and (left.type.is_integral_decimal or not left.type.expressions)
        )
        # The iterative binary generator can revisit any part of this chain.
        for node in chain:
            node.set("typed", True)
            node.set("decimal_division", "dynamic")

        # SQLite maps DECIMAL casts to REAL. For literals, defer conversion
        # until the first division that actually needs fractional arithmetic.
        if isinstance(left.unnest(), exp.Cast) and left.is_type(exp.DType.DECIMAL):
            return None
        numerator = exp.integer_literal_value(left)
        for node in chain:
            value = exp.integer_literal_value(node.right)
            if numerator is None or value is None:
                break
            if not value or numerator % value:
                if node is chain[0]:
                    self._ensure_float_division(node)
                else:
                    node.set("expression", exp.cast(node.right, exp.DType.DOUBLE))
                return None
            numerator //= value
        else:
            return None

        divisors = [
            node.right
            for node in chain
            if exp.integer_literal_value(node.right) != 1 or node.right.comments
        ]
        if all(exp.integer_literal_value(d) in (-1, 1) for d in divisors):
            return None

        # Avoid wrapping each right-nested quotient in another scalar subquery.
        if len(divisors) == 1 and any(d.kind == "decimal" for d in divisors[0].find_all(exp.Div)):
            self._ensure_float_division(chain[0])
            return None

        # Subqueries are illegal in schema expressions and can change the row
        # scope of aggregates, windows and uncorrelated volatile functions.
        scope = expression.find_ancestor(exp.Query, exp.ColumnConstraintKind, exp.Index)
        if (
            expression.find(exp.Window, exp.AggFunc)
            or isinstance(scope, (exp.ColumnConstraintKind, exp.Index))
            or (
                not isinstance(left.unnest(), exp.Column)
                and expression.find(exp.Anonymous, *exp.NONDETERMINISTIC_FUNCTIONS)
            )
        ):
            for node in reversed(chain):
                if exp.integer_literal_value(node.right) in (-1, 1):
                    continue
                right = node.right
                real = exp.cast(right, exp.DType.DOUBLE)
                node.set(
                    "expression",
                    real
                    if node.find(*self.NON_REPEATABLE_DIVISION_OPERANDS)
                    else exp.If(this=(node.left % right).eq(0), true=right, false=real),
                )
            return None

        # SQLite can flatten a derived table and evaluate its projections on every reference.
        source = scope.args.get("from_") if scope else None
        derived = scope and (
            scope.args.get("with_")
            or scope.args.get("joins")
            or (source and isinstance(source.this, exp.Subquery))
        )
        quotient = self._ROUNDED_QUOTIENT if rounded else self._DECIMAL_QUOTIENT

        if len(divisors) == 1:
            right = divisors[0]
            if not derived and not any(
                arg.find(exp.Div, *self.NON_REPEATABLE_DIVISION_OPERANDS) for arg in (left, right)
            ):
                return self.sql(exp.replace_placeholders(quotient, q=left, d=right))
            # Bind operands once so repeated references don't duplicate calls or parameters.
            bound = exp.select(left.as_("_q"), right.as_("_d")).subquery()
            result = exp.replace_placeholders(quotient, q=exp.column("_q"), d=exp.column("_d"))
            return self.sql(exp.select(result).from_(bound).subquery())

        # Once the first step needs REAL, the rest of a simple chain can run natively.
        result = self._decimal_chain(expression, left, divisors, quotient)
        if (
            not rounded
            and not derived
            and isinstance(left, exp.Column)
            and exp.integer_literal_value(divisors[0]) not in (-1, 1)
            and all(isinstance(d, (exp.Column, exp.Literal)) for d in divisors)
        ):
            fractional: exp.Expr = exp.cast(left, exp.DType.DOUBLE)
            for d in divisors:
                fractional = exp.Div(this=fractional, expression=d.copy(), typed=True)
            result = exp.If(this=(left % divisors[0]).neq(0), true=fractional, false=result)
        return self.sql(result)

    def _decimal_chain(
        self, expression: exp.Div, left: exp.Expr, divisors: list[exp.Expr], quotient: exp.Expr
    ) -> exp.Expr:
        # Carry each exact quotient into the next step without copying its inputs.
        # Local CTE names must not shadow columns in a later divisor.
        names = {i.name.lower() for i in expression.find_all(exp.Identifier)}
        template = self._DIVISION_CHAIN.copy()
        for identifier in template.find_all(exp.Identifier):
            identifier.set("this", find_new_name(names, identifier.name))
        step, q, denominator = [exp.column(find_new_name(names, s)) for s in ("_step", "_q", "_d")]
        divisor = exp.case(step)
        for i, arg in enumerate(divisors[1:], 1):
            divisor.when(i, arg, copy=False)
        return exp.replace_placeholders(
            template,
            numerator=left,
            first=divisors[0],
            quotient=exp.replace_placeholders(quotient, q=q, d=denominator),
            divisor=divisor,
            depth=len(divisors),
        )

    def extract_sql(self, expression: exp.Extract) -> str:
        part = expression.name.upper()
        fmt = DATE_PART_FORMATS.get(part)
        value = expression.expression
        # PostgreSQL DATE_PART returns double precision even for integral fields.
        if fmt and value.unnest().is_type(exp.DType.DATE) and not expression.args.get("date_part"):
            field: exp.Expr = exp.TimeToStr(this=value.copy(), format=exp.Literal.string(fmt))
            if part == "QUARTER":
                # Adding 2 to the two-digit month coerces it to an integer before division.
                quarter = (field + 2) / 3
                quarter.set("typed", True)
                field = quarter
            # Default to REAL so division preserves fractions when EXTRACT is untyped.
            dtype = (
                exp.DType.INT
                if expression.is_type(*exp.DataType.INTEGER_TYPES)
                else exp.DType.DOUBLE
            )
            return self.sql(exp.cast(field, dtype, copy=False))

        return super().extract_sql(expression)

    def dateadd_sql(self, expression: exp.DateAdd) -> str:
        return self._date_delta_sql(expression, expression.this, expression.expression)

    def _date_delta_sql(self, expression: exp.Expr, base: exp.Expr, modifier: exp.Expr) -> str:
        unit_name, modifiers = self._date_modifiers(expression, modifier)
        # DATE + INTERVAL can return DATE or TIMESTAMP depending on the source dialect.
        if expression.is_type(exp.DType.DATE, exp.DType.DATE32):
            func = "DATE"
        elif expression.is_type(exp.DType.TIME, exp.DType.TIMETZ):
            func = "TIME"
        elif (
            expression.is_type(*exp.DataType.TEMPORAL_TYPES)
            or unit_name in ("HOUR", "MINUTE", "SECOND")
            or isinstance(base, exp.CurrentTimestamp)
            or base.is_type(*DATETIME_TYPES)
        ):
            func = "DATETIME"
        else:
            if unit_name in ("DAY", "WEEK", "MONTH", "QUARTER", "YEAR") and (
                not base.type or base.is_type(exp.DType.UNKNOWN, *exp.DataType.TEXT_TYPES)
            ):
                self.unsupported(
                    "SQLite DATE() may discard the time in interval arithmetic. Cast text operands "
                    "to a temporal type, or qualify untyped columns and use annotate_types "
                    "with the source schema."
                )
            func = "DATE"

        return self.func(func, base, *modifiers)

    def _date_modifiers(
        self, expression: exp.Expr, modifier: exp.Expr
    ) -> tuple[str, list[exp.Expr]]:
        unit = expression.args.get("unit")
        # An INTERVAL amount carries its own unit, e.g. DATE_ADD(d, INTERVAL 1 DAY);
        # unwrap it so the unit is not left inside the quoted modifier string.
        if isinstance(modifier, exp.Interval):
            unit = unit or modifier.unit
            modifier = modifier.this

        if isinstance(expression, (exp.Sub, exp.DateSub)):
            modifier = self._negate_date_modifier(modifier)

        # Plural units (e.g. Postgres INTERVAL '2 hours') are valid SQLite modifiers
        unit_name = unit.name.upper().removesuffix("S") if unit else ""
        if unit_name == "WEEK":
            modifier = modifier * 7
            unit = exp.var("DAY")
        elif unit_name == "QUARTER":
            modifier = modifier * 3
            unit = exp.var("MONTH")

        modifier = modifier.unnest()
        if (
            unit
            and not isinstance(modifier, exp.Literal)
            and not (isinstance(modifier, exp.Neg) and modifier.this.is_number)
        ):
            modifier = exp.DPipe(
                this=exp.paren(modifier),
                expression=exp.Literal.string(f" {unit.name}"),
            )
        else:
            value = modifier.name if modifier.is_string else self.sql(modifier)
            modifier = exp.Literal.string(f"{value} {unit.name}" if unit else value)
        modifiers: list[exp.Expr] = [modifier]
        if unit_name in ("MONTH", "QUARTER", "YEAR"):
            # SQLite otherwise rolls overflowing days into the following month.
            if self.dialect.version >= (3, 46):
                modifiers.append(exp.Literal.string("floor"))
            else:
                self.unsupported("Clamping month-end interval arithmetic requires SQLite 3.46+")
        return unit_name, modifiers

    def add_sql(self, expression: exp.Add) -> str:
        operands = _date_delta_operands(expression)
        if operands:
            return self._date_delta_sql(expression, *operands)
        return super().add_sql(expression)

    def sub_sql(self, expression: exp.Sub) -> str:
        operands = _date_delta_operands(expression)
        if operands:
            return self._date_delta_sql(expression, *operands)
        return super().sub_sql(expression)

    def datesub_sql(self, expression: exp.DateSub) -> str:
        return self._date_delta_sql(expression, expression.this, expression.expression)

    def _negate_date_modifier(self, amount: exp.Expr) -> exp.Expr:
        amount = amount.unnest()
        if isinstance(amount, exp.Neg):
            return amount.this
        if isinstance(amount, exp.Literal):
            text = amount.name.removeprefix("+")
            return exp.Literal.string(text[1:] if text.startswith("-") else f"-{text}")
        return exp.Neg(
            this=amount
            if isinstance(amount, (exp.Column, exp.Func))
            else exp.paren(amount, copy=False)
        )

    def _coerce_date_comparison(self, *operands: exp.Expr) -> None:
        for operand in operands:
            value = operand.unnest()
            # Check for interval arithmetic before inspecting the operand or cast types.
            candidate = value
            while isinstance(candidate, exp.Cast):
                candidate = candidate.this.unnest()
            if (
                _date_delta_operands(candidate)
                and value.is_type(*DATETIME_TYPES)
                and _uncast_timestamp(value) is candidate
            ):
                break
        else:
            return

        values = tuple(operand.unnest() for operand in operands)
        if not any(value.is_type(exp.DType.DATE, exp.DType.DATE32) for value in values):
            return

        # Evaluate modifiers inside JULIANDAY. An intermediate DATETIME would drop fractional seconds.
        for operand, value in zip(operands, values):
            modifiers: list[exp.Expr] = []
            while value.is_type(*DATETIME_TYPES):
                value = _uncast_timestamp(value)
                delta = _date_delta_operands(value)
                if not delta or value.is_type(
                    exp.DType.DATE, exp.DType.DATE32, exp.DType.TIME, exp.DType.TIMETZ
                ):
                    break
                base, amount = delta
                _, inner_modifiers = self._date_modifiers(value, amount)
                modifiers = inner_modifiers + modifiers
                value = base.unnest()
            operand.replace(exp.func("JULIANDAY", value, *modifiers))

    def between_sql(self, expression: exp.Between) -> str:
        self._coerce_date_comparison(
            expression.this, expression.args["low"], expression.args["high"]
        )
        return super().between_sql(expression)

    def cast_sql(self, expression: exp.Cast, safe_prefix: str | None = None) -> str:
        if expression.is_type("date"):
            return self.func("DATE", expression.this)
        if expression.is_type(*DATETIME_TYPES):
            return self.func("DATETIME", expression.this)
        if expression.is_type("time"):
            return self.func("TIME", expression.this)
        if expression.is_type("json", "jsonb"):
            return self.func("JSON", expression.this)

        return super().cast_sql(expression)

    # https://www.sqlite.org/gencol.html
    # Inline unsupported check: mypyc cannot compile @unsupported_args on an
    # override of an undecorated base-class method.
    def computedcolumnconstraint_sql(self, expression: exp.ComputedColumnConstraint) -> str:
        if expression.args.get("data_type"):
            self.unsupported("SQLite generated columns do not support a data type")

        this = expression.this
        this_sql = self.sql(this) if isinstance(this, exp.Paren) else f"({self.sql(this)})"
        storage = " STORED" if expression.args.get("persisted") else ""
        not_null = " NOT NULL" if expression.args.get("not_null") else ""
        return f"AS {this_sql}{storage}{not_null}"

    # Note: SQLite's TRUNC always returns REAL (e.g., trunc(10.99) -> 10.0), not INTEGER.
    # This creates a transpilation gap affecting division semantics, similar to Presto.
    # Unlike Presto where this only affects decimals=0, SQLite has no decimals parameter
    # so every use of TRUNC is affected. Modeling precisely would require exp.FloatTrunc.
    @unsupported_args("decimals")
    def trunc_sql(self, expression: exp.Trunc) -> str:
        return self.func("TRUNC", expression.this)

    def generateseries_sql(self, expression: exp.GenerateSeries) -> str:
        parent = expression.parent
        alias = parent and parent.args.get("alias")

        if isinstance(alias, exp.TableAlias) and alias.columns:
            column_alias = alias.columns[0]
            alias.set("columns", None)
            sql = self.sql(
                exp.select(exp.alias_("value", column_alias)).from_(expression).subquery()
            )
        else:
            sql = generate_series_sql("GENERATE_SERIES")(self, expression)

        return sql

    def datediff_sql(self, expression: exp.DateDiff) -> str:
        unit = expression.args.get("unit")
        unit = unit.name.upper() if unit else "DAY"

        modifier = (
            exp.Literal.string("start of day")
            if unit == "DAY" and expression.args.get("date_part_boundary")
            else None
        )
        end = self.func("JULIANDAY", expression.this, modifier)
        start = self.func("JULIANDAY", expression.expression, modifier)
        sql = f"({end} - {start})"

        if unit == "MONTH":
            sql = f"{sql} / 30.0"
        elif unit == "YEAR":
            sql = f"{sql} / 365.0"
        elif unit == "HOUR":
            sql = f"{sql} * 24.0"
        elif unit == "MINUTE":
            sql = f"{sql} * 1440.0"
        elif unit == "SECOND":
            sql = f"{sql} * 86400.0"
        elif unit == "MILLISECOND":
            sql = f"{sql} * 86400000.0"
        elif unit == "MICROSECOND":
            sql = f"{sql} * 86400000000.0"
        elif unit == "NANOSECOND":
            sql = f"{sql} * 86400000000000.0"
        elif unit != "DAY":
            self.unsupported(f"DATEDIFF unsupported for '{unit}'.")

        return f"CAST({sql} AS INTEGER)"

    def groupconcat_sql(self, expression: exp.GroupConcat) -> str:
        node = expression.parent if isinstance(expression.parent, exp.Filter) else expression
        window = node.parent

        if (
            isinstance(expression.this, exp.Order)
            and isinstance(window, exp.Window)
            and window.this is node
        ):
            self.unsupported(
                "SQLite GROUP_CONCAT window functions do not support argument ORDER BY"
            )
            expression.set("this", expression.this.this)

        this = expression.this
        if isinstance(this, exp.Order):
            this = this.this
        if isinstance(this, exp.Distinct) and expression.args.get(
            "separator"
        ) == exp.Literal.string(","):
            # DISTINCT aggregates accept one argument; SQLite already defaults to a comma separator.
            expression.set("separator", None)

        return groupconcat_sql(
            self, expression, func_name="GROUP_CONCAT", sep=None, within_group=False
        )

    def _greatest_least_sql(self, expression: exp.Greatest | exp.Least) -> str:
        if not expression.expressions:
            return self.sql(expression, "this")

        name = "MAX" if isinstance(expression, exp.Greatest) else "MIN"

        if expression.args.get("ignore_nulls") is False:
            return rename_func(name)(self, expression)

        # SQLite's multi-argument MAX/MIN return NULL if any argument is NULL.
        return self._rewrite_extremum_sql(expression, name, ignore_nulls=True)

    def greatest_sql(self, expression: exp.Greatest) -> str:
        return self._greatest_least_sql(expression)

    def least_sql(self, expression: exp.Least) -> str:
        return self._greatest_least_sql(expression)

    def transaction_sql(self, expression: exp.Transaction) -> str:
        this = expression.this
        this = f" {this}" if this else ""
        return f"BEGIN{this} TRANSACTION"

    def isascii_sql(self, expression: exp.IsAscii) -> str:
        return f"(NOT {self.sql(expression.this)} GLOB CAST(x'2a5b5e012d7f5d2a' AS TEXT))"

    @unsupported_args("this")
    def currentschema_sql(self, expression: exp.CurrentSchema) -> str:
        return "'main'"

    def ignorenulls_sql(self, expression: exp.IgnoreNulls) -> str:
        self.unsupported("SQLite does not support IGNORE NULLS.")
        return self.sql(expression.this)

    def respectnulls_sql(self, expression: exp.RespectNulls) -> str:
        return self.sql(expression.this)

    def windowspec_sql(self, expression: exp.WindowSpec) -> str:
        if (
            expression.text("kind").upper() == "RANGE"
            and expression.text("start").upper() == "CURRENT ROW"
            and expression.args.get("end") is None
        ):
            return "RANGE CURRENT ROW"

        return super().windowspec_sql(expression)

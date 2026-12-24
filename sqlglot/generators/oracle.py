from __future__ import annotations

from sqlglot import exp, generator, transforms
from sqlglot.dialects.dialect import (
    approx_count_distinct_sql,
    date_trunc_to_trunc_sql,
    groupconcat_sql,
    mod_func_sql,
    no_ilike_sql,
    nth_value_from_sql,
    rename_func,
    strposition_sql,
    trim_sql,
)


def _trim_sql(self: OracleGenerator, expression: exp.Trim) -> str:
    position = expression.args.get("position")

    if position and position.upper() in ("LEADING", "TRAILING"):
        return self.trim_sql(expression)

    return trim_sql(self, expression)


class OracleGenerator(generator.Generator):
    SELECT_KINDS = ()
    TRY_SUPPORTED = False
    SUPPORTS_UESCAPE = False
    SUPPORTS_MULTI_ARG_CHR = False
    LOCKING_READS_SUPPORTED = True
    SUPPORTS_MERGE_WHERE = True
    UNSUPPORTED_DROP_SIGNATURES = ("FUNCTION", "PROCEDURE")
    CAST_TO_INT_ROUNDS = True
    JOIN_HINTS = False
    TABLE_HINTS = False
    DATA_TYPE_SPECIFIERS_ALLOWED = True
    ALTER_TABLE_INCLUDE_COLUMN_KEYWORD = False
    LIMIT_FETCH = "FETCH"
    TABLESAMPLE_KEYWORDS = "SAMPLE"
    LAST_DAY_SUPPORTS_DATE_PART = False
    SUPPORTS_SELECT_INTO = True
    TZ_TO_WITH_TIME_ZONE = True
    SUPPORTS_WINDOW_EXCLUDE = True
    QUERY_HINT_SEP = " "
    SUPPORTS_DECODE_CASE = True
    UNPIVOT_ALIASES_ARE_IDENTIFIERS = False
    PIVOT_ALIAS_WITH_AS = False
    VARIANCE_RETURNS_ZERO_ON_SINGLE_VALUE = True

    AFTER_HAVING_MODIFIER_TRANSFORMS = generator.AFTER_HAVING_MODIFIER_TRANSFORMS

    TYPE_MAPPING = {
        **generator.Generator.TYPE_MAPPING,
        exp.DType.BLOB: "BLOB",
        exp.DType.TINYINT: "SMALLINT",
        exp.DType.SMALLINT: "SMALLINT",
        exp.DType.INT: "INT",
        exp.DType.BIGINT: "INT",
        exp.DType.DECIMAL: "NUMBER",
        exp.DType.DOUBLE: "DOUBLE PRECISION",
        exp.DType.VARCHAR: "VARCHAR2",
        exp.DType.NVARCHAR: "NVARCHAR2",
        exp.DType.NCHAR: "NCHAR",
        exp.DType.TEXT: "CLOB",
        exp.DType.TIMETZ: "TIME",
        exp.DType.TIMESTAMPLTZ: "TIMESTAMP",
        exp.DType.TIMESTAMPNTZ: "TIMESTAMP",
        exp.DType.TIMESTAMPTZ: "TIMESTAMP",
        exp.DType.BINARY: "BLOB",
        exp.DType.VARBINARY: "BLOB",
        exp.DType.ROWVERSION: "BLOB",
    }

    TRANSFORMS = {
        **generator.Generator.TRANSFORMS,
        exp.ApproxDistinct: approx_count_distinct_sql,
        exp.CurrentUser: generator.unsupported_args("this")(lambda *_: "USER"),
        exp.CurrentUserId: lambda *_: "UID",
        exp.Pivot: transforms.preprocess([transforms.unqualify_pivot_fields]),
        exp.GroupConcat: lambda self, e: groupconcat_sql(self, e, on_overflow=True),
        exp.DateStrToDate: lambda self, e: self.func(
            "TO_DATE", e.this, exp.Literal.string("YYYY-MM-DD")
        ),
        exp.DateTrunc: date_trunc_to_trunc_sql,
        exp.EuclideanDistance: rename_func("L2_DISTANCE"),
        exp.ILike: no_ilike_sql,
        exp.LogicalOr: rename_func("MAX"),
        exp.LogicalAnd: rename_func("MIN"),
        exp.Mod: mod_func_sql,
        exp.NthValue: nth_value_from_sql,
        exp.Rand: rename_func("DBMS_RANDOM.VALUE"),
        exp.Select: transforms.preprocess(
            [
                transforms.eliminate_distinct_on,
                transforms.eliminate_qualify,
                transforms.eliminate_semi_and_anti_joins,
            ]
        ),
        exp.StrPosition: lambda self, e: strposition_sql(
            self, e, func_name="INSTR", supports_position=True, supports_occurrence=True
        ),
        exp.StrToTime: lambda self, e: self.func(
            "TO_TIMESTAMP", e.this, self.format_time(e), e.args.get("nlsparam")
        ),
        exp.StrToDate: lambda self, e: self.func(
            "TO_DATE", e.this, self.format_time(e), e.args.get("nlsparam")
        ),
        exp.Subquery: lambda self, e: self.subquery_sql(e, sep=" "),
        exp.Substring: rename_func("SUBSTR"),
        exp.Table: lambda self, e: self.table_sql(e, sep=" "),
        exp.TableSample: lambda self, e: self.tablesample_sql(e),
        exp.TemporaryProperty: lambda _, e: f"{e.name or 'GLOBAL'} TEMPORARY",
        exp.TimeToStr: lambda self, e: self.func("TO_CHAR", e.this, self.format_time(e)),
        exp.ToChar: lambda self, e: self.function_fallback_sql(e),
        exp.Trim: _trim_sql,
        exp.Unicode: lambda self, e: f"ASCII(UNISTR({self.sql(e.this)}))",
        exp.UnixToTime: lambda self, e: (
            f"TO_DATE('1970-01-01', 'YYYY-MM-DD') + ({self.sql(e, 'this')} / 86400)"
        ),
        exp.UtcTimestamp: rename_func("UTC_TIMESTAMP"),
        exp.UtcTime: rename_func("UTC_TIME"),
        exp.VariancePop: rename_func("VAR_POP"),
        exp.Systimestamp: lambda self, e: "SYSTIMESTAMP",
        exp.TableSpaceProperty: lambda self, e: f"TABLESPACE {self.sql(e, 'this')}",
    }

    PROPERTIES_LOCATION = {
        **generator.Generator.PROPERTIES_LOCATION,
        exp.VolatileProperty: exp.Properties.Location.UNSUPPORTED,
        exp.TableSpaceProperty: exp.Properties.Location.POST_SCHEMA,
        exp.PhysicalProperty: exp.Properties.Location.POST_SCHEMA,
        exp.StorageProperty: exp.Properties.Location.POST_SCHEMA,
    }

    def datatype_sql(self, expression: exp.DataType) -> str:
        sql = super().datatype_sql(expression)
        if expression.this == exp.DType.TIMESTAMPLTZ:
            return f"{sql} WITH LOCAL TIME ZONE"
        return sql

    def variance_sql(self, expression: exp.Variance, window: exp.Window | None = None) -> str:
        if expression.args.get("single_value_returns_zero"):
            return self.func("VARIANCE", expression.this)
        if isinstance(expression.this, exp.Distinct):
            self.unsupported("Oracle's VAR_SAMP does not support DISTINCT")
        return self.func("VAR_SAMP", expression.this)

    def physicalproperty_sql(self, expression: exp.PhysicalProperty) -> str:
        value = self.sql(expression, "value")
        return f"{expression.name}{f' {value}' if value else ''}"

    def storageproperty_sql(self, expression: exp.StorageProperty) -> str:
        return f"STORAGE ({self.expressions(expression, sep=' ', flat=True)})"

    def currenttimestamp_sql(self, expression: exp.CurrentTimestamp) -> str:
        if expression.args.get("sysdate"):
            return "SYSDATE"

        this = expression.this
        return self.func("CURRENT_TIMESTAMP", this) if this else "CURRENT_TIMESTAMP"

    def version_sql(self, expression: exp.Version) -> str:
        if expression.text("kind") == "AS OF":
            value = expression.expression
            value_sql = (
                self.func("TO_TIMESTAMP", value, exp.Literal.string("YYYY-MM-DD HH24:MI:SS.FF6"))
                if expression.name == "TIMESTAMP" and value.is_string
                else self.sql(value)
            )
            return f"AS OF {expression.name} {value_sql}"
        return super().version_sql(expression)

    def offset_sql(self, expression: exp.Offset) -> str:
        return f"{super().offset_sql(expression)} ROWS"

    def queryoption_sql(self, expression: exp.QueryOption) -> str:
        option = self.sql(expression, "this")
        value = self.sql(expression, "expression")
        value = f" CONSTRAINT {value}" if value else ""

        return f"{option}{value}"

    def _extremum_coalesce_sql(self, args: list[str]) -> str:
        # COALESCE rejects mixed types; NVL converts like LEAST/GREATEST, keyed on its first argument.
        result = args[-1]
        for arg in reversed(args[:-1]):
            result = self.func("NVL", arg, result)
        return result

    def coalesce_sql(self, expression: exp.Coalesce) -> str:
        func_name = "NVL" if expression.args.get("is_nvl") else "COALESCE"
        return rename_func(func_name)(self, expression)

    def into_sql(self, expression: exp.Into) -> str:
        into = "INTO" if not expression.args.get("bulk_collect") else "BULK COLLECT INTO"
        if expression.this:
            return f"{self.seg(into)} {self.sql(expression, 'this')}"

        return f"{self.seg(into)} {self.expressions(expression)}"

    def hint_sql(self, expression: exp.Hint) -> str:
        expressions = []

        for hint in expression.expressions:
            if isinstance(hint, exp.Anonymous):
                formatted_args = self.format_args(*hint.expressions, sep=" ")
                expressions.append(f"{self.sql(hint, 'this')}({formatted_args})")
            else:
                expressions.append(self.sql(hint))

        return f" /*+ {self.expressions(sqls=expressions, sep=self.QUERY_HINT_SEP).strip()} */"

    def isascii_sql(self, expression: exp.IsAscii) -> str:
        return f"NVL(REGEXP_LIKE({self.sql(expression.this)}, '^[' || CHR(1) || '-' || CHR(127) || ']*$'), TRUE)"

    def interval_sql(self, expression: exp.Interval) -> str:
        return f"{'INTERVAL ' if isinstance(expression.this, exp.Literal) else ''}{self.sql(expression, 'this')} {self.sql(expression, 'unit')}"

    def tonumber_sql(self, expression: exp.ToNumber) -> str:
        this = self.sql(expression, "this")
        default = self.sql(expression, "default")
        if default:
            this = f"{this} DEFAULT {default} ON CONVERSION ERROR"

        return self.func(
            "TO_NUMBER", this, expression.args.get("format"), expression.args.get("nlsparam")
        )

    def columndef_sql(self, expression: exp.ColumnDef, sep: str = " ") -> str:
        param_constraint = expression.find(exp.InOutColumnConstraint)
        if param_constraint:
            sep = f" {self.sql(param_constraint)} "
            param_constraint.pop()
        return super().columndef_sql(expression, sep)

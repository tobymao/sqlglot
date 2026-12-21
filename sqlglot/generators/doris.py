from __future__ import annotations

import re
import typing as t

from sqlglot import exp, transforms
from sqlglot.dialects.dialect import (
    approx_count_distinct_sql,
    groupconcat_sql,
    map_date_part,
    no_filter_sql,
    property_sql,
    rename_func,
    time_format,
    var_map_sql,
    week_unit_to_dow,
    weekstart_unit_to_str,
)
from sqlglot.generator import unsupported_args
from sqlglot.generators.mysql import MySQLGenerator
from sqlglot.optimizer.scope import find_in_scope


_COMMENT_TEXT = {
    "'": re.compile(r"(?:[^'\\]|\\[^']|'')*"),
    '"': re.compile(r'(?:[^"\\]|\\[^"]|"")*'),
}


def _lag_lead_sql(self, expression: exp.Lag | exp.Lead) -> str:
    return self.func(
        "LAG" if isinstance(expression, exp.Lag) else "LEAD",
        expression.this,
        expression.args.get("offset") or exp.Literal.number(1),
        expression.args.get("default") or exp.null(),
    )


class DorisGenerator(MySQLGenerator):
    def match_sql(self, expression: exp.Match) -> str:
        kind = expression.text("kind")
        sql = self.binary(expression, f"MATCH_{kind}" if kind else "MATCH")
        analyzer = self.sql(expression, "analyzer")
        return f"{sql} USING ANALYZER {analyzer}" if analyzer else sql

    ARRAY_SIZE_NAME = "ARRAY_SIZE"
    LAST_DAY_SUPPORTS_DATE_PART = False
    NULL_ORDERING_SUPPORTED: bool | None = True
    SUPPORTS_ALTER_COLUMN_NULLABILITY = False
    UNSUPPORTED_DROP_SIGNATURES = ()
    VARCHAR_REQUIRES_SIZE = False
    WITH_PROPERTIES_PREFIX = "PROPERTIES"
    RENAME_TABLE_WITH_DB = False
    UPDATE_STATEMENT_SUPPORTS_FROM = True

    TYPE_MAPPING = {
        **MySQLGenerator.TYPE_MAPPING,
        exp.DType.INT128: "LARGEINT",
        exp.DType.TEXT: "STRING",
        exp.DType.TIMESTAMP: "DATETIME",
        exp.DType.TIMESTAMPTZ: "TIMESTAMPTZ",
    }

    PROPERTIES_LOCATION = {
        **MySQLGenerator.PROPERTIES_LOCATION,
        exp.UniqueKeyProperty: exp.Properties.Location.POST_SCHEMA,
        exp.PartitionedByProperty: exp.Properties.Location.POST_SCHEMA,
        exp.BuildProperty: exp.Properties.Location.POST_SCHEMA,
        exp.Property: exp.Properties.Location.POST_WITH,
    }

    CAST_MAPPING: t.ClassVar[dict[exp.DType, str]] = {}
    TIMESTAMP_FUNC_TYPES: t.ClassVar[set[exp.DType]] = set()

    TRANSFORMS = {
        **{
            k: v
            for k, v in MySQLGenerator.TRANSFORMS.items()
            if k
            not in (
                exp.ArrayAgg,
                exp.CurrentCatalog,
                exp.DateDiff,
                exp.JSONExtractScalar,
                exp.TryCast,
            )
            and k not in exp.PERCENTILES
        },
        exp.AddMonths: rename_func("MONTHS_ADD"),
        exp.ApproxDistinct: approx_count_distinct_sql,
        exp.ArgMax: rename_func("MAX_BY"),
        exp.ArgMin: rename_func("MIN_BY"),
        exp.ArrayFilter: lambda self, e: self.func("ARRAY_FILTER", e.expression, e.this),
        exp.ArrayFirst: lambda self, e: self.func("ARRAY_FIRST", e.expression, e.this),
        exp.ArrayLast: lambda self, e: self.func("ARRAY_LAST", e.expression, e.this),
        exp.ArrayToString: rename_func("ARRAY_JOIN"),
        exp.ArrayUniqueAgg: rename_func("COLLECT_SET"),
        exp.CommentColumnConstraint: lambda self, e: (
            f"COMMENT {self._comment_value_sql(e.this)}"
            if e.this and e.this.meta_get("doris_modify_comment")
            else f"COMMENT {self.sql(e.this)}"
        ),
        exp.CurrentDate: lambda self, _: self.func("CURRENT_DATE"),
        exp.CurrentTimestamp: lambda self, _: self.func("NOW"),
        exp.DateTrunc: lambda self, e: self.func(
            "DATE_TRUNC", e.this, weekstart_unit_to_str(self, e)
        ),
        exp.DayOfWeekIso: lambda self, e: self.sql(exp.paren(exp.func("WEEKDAY", e.this) + 1)),
        exp.EuclideanDistance: rename_func("L2_DISTANCE"),
        exp.GroupConcat: lambda self, e: groupconcat_sql(
            self, e, func_name="GROUP_CONCAT", within_group=False
        ),
        exp.Lag: _lag_lead_sql,
        exp.Lead: _lag_lead_sql,
        exp.Map: var_map_sql,
        exp.Property: property_sql,
        exp.Quantile: rename_func("PERCENTILE"),
        exp.RegexpLike: rename_func("REGEXP"),
        exp.RegexpSplit: rename_func("SPLIT_BY_STRING"),
        exp.Select: transforms.preprocess(
            [
                transforms.eliminate_distinct_on,
                transforms.unnest_generate_date_array_using_recursive_cte,
            ]
        ),
        exp.Split: rename_func("SPLIT_BY_STRING"),
        exp.StringToArray: rename_func("SPLIT_BY_STRING"),
        exp.StrToUnix: lambda self, e: self.func("UNIX_TIMESTAMP", e.this, self.format_time(e)),
        exp.TimeStrToDate: rename_func("TO_DATE"),
        exp.TsOrDsAdd: lambda self, e: self.func("DATE_ADD", e.this, e.expression),
        exp.TsOrDsToDate: lambda self, e: self.func("TO_DATE", e.this),
        exp.TimeToUnix: rename_func("UNIX_TIMESTAMP"),
        exp.TimestampTrunc: lambda self, e: self.func(
            "DATE_TRUNC", e.this, weekstart_unit_to_str(self, e)
        ),
        exp.UnixToStr: lambda self, e: self.func(
            "FROM_UNIXTIME", e.this, time_format("doris")(self, e)
        ),
        exp.UnixToTime: rename_func("FROM_UNIXTIME"),
        exp.VarMap: var_map_sql,
    }

    # https://github.com/apache/doris/blob/e4f41dbf1ec03f5937fdeba2ee1454a20254015b/fe/fe-core/src/main/antlr4/org/apache/doris/nereids/DorisLexer.g4#L93
    RESERVED_KEYWORDS = {
        "account_lock",
        "account_unlock",
        "add",
        "adddate",
        "admin",
        "after",
        "agg_state",
        "aggregate",
        "alias",
        "all",
        "alter",
        "analyze",
        "analyzed",
        "analyzer",
        "and",
        "anti",
        "append",
        "array",
        "array_range",
        "as",
        "asc",
        "asof",
        "at",
        "authors",
        "auto",
        "auto_increment",
        "backend",
        "backends",
        "backup",
        "begin",
        "belong",
        "between",
        "bigint",
        "bin",
        "binary",
        "binlog",
        "bitand",
        "bitmap",
        "bitmap_union",
        "bitor",
        "bitxor",
        "blob",
        "boolean",
        "both",
        "brief",
        "broker",
        "buckets",
        "build",
        "builtin",
        "bulk",
        "by",
        "cached",
        "call",
        "cancel",
        "case",
        "cast",
        "catalog",
        "catalogs",
        "chain",
        "char",
        "char_filter",
        "character",
        "charset",
        "check",
        "clean",
        "cluster",
        "clusters",
        "collate",
        "collation",
        "collect",
        "column",
        "columns",
        "comment",
        "commit",
        "committed",
        "compact",
        "complete",
        "config",
        "connection",
        "connection_id",
        "consistent",
        "constraint",
        "constraints",
        "convert",
        "copy",
        "count",
        "create",
        "creation",
        "cron",
        "cross",
        "cube",
        "current",
        "current_catalog",
        "current_date",
        "current_time",
        "current_timestamp",
        "current_user",
        "data",
        "database",
        "databases",
        "date",
        "date_add",
        "date_ceil",
        "date_diff",
        "date_floor",
        "date_sub",
        "dateadd",
        "datediff",
        "datetime",
        "datetimev2",
        "datev2",
        "datetimev1",
        "datev1",
        "day",
        "days_add",
        "days_sub",
        "decimal",
        "decimalv2",
        "decimalv3",
        "decommission",
        "default",
        "deferred",
        "delete",
        "demand",
        "desc",
        "describe",
        "diagnose",
        "disk",
        "distinct",
        "distinctpc",
        "distinctpcsa",
        "distributed",
        "distribution",
        "div",
        "do",
        "doris_internal_table_id",
        "double",
        "drop",
        "dropp",
        "dual",
        "dump",
        "duplicate",
        "dynamic",
        "else",
        "enable",
        "encryptkey",
        "encryptkeys",
        "end",
        "ends",
        "engine",
        "engines",
        "enter",
        "errors",
        "events",
        "every",
        "except",
        "exclude",
        "execute",
        "exists",
        "expired",
        "explain",
        "export",
        "extended",
        "external",
        "extract",
        "failed_login_attempts",
        "false",
        "fast",
        "feature",
        "fields",
        "file",
        "filter",
        "first",
        "float",
        "follower",
        "following",
        "for",
        "foreign",
        "force",
        "format",
        "free",
        "from",
        "frontend",
        "frontends",
        "full",
        "function",
        "functions",
        "generic",
        "global",
        "grant",
        "grants",
        "graph",
        "group",
        "grouping",
        "groups",
        "hash",
        "having",
        "hdfs",
        "help",
        "histogram",
        "hll",
        "hll_union",
        "hostname",
        "hour",
        "hub",
        "identified",
        "if",
        "ignore",
        "immediate",
        "in",
        "incremental",
        "index",
        "indexes",
        "infile",
        "inner",
        "insert",
        "install",
        "int",
        "integer",
        "intermediate",
        "intersect",
        "interval",
        "into",
        "inverted",
        "ipv4",
        "ipv6",
        "is",
        "is_not_null_pred",
        "is_null_pred",
        "isnull",
        "isolation",
        "job",
        "jobs",
        "join",
        "json",
        "jsonb",
        "key",
        "keys",
        "kill",
        "label",
        "largeint",
        "last",
        "lateral",
        "layout",
        "ldap",
        "ldap_admin_password",
        "leading",
        "left",
        "less",
        "level",
        "like",
        "limit",
        "lines",
        "link",
        "list",
        "load",
        "local",
        "localtime",
        "localtimestamp",
        "location",
        "lock",
        "logical",
        "low_priority",
        "manual",
        "map",
        "match",
        "match_all",
        "match_any",
        "match_condition",
        "match_phrase",
        "match_phrase_edge",
        "match_phrase_prefix",
        "match_regexp",
        "materialized",
        "max",
        "maxvalue",
        "memo",
        "merge",
        "migrate",
        "migrations",
        "min",
        "minus",
        "minute",
        "modify",
        "month",
        "mtmv",
        "name",
        "names",
        "natural",
        "negative",
        "never",
        "next",
        "ngram_bf",
        "no",
        "no_use_mv",
        "non_nullable",
        "not",
        "null",
        "nulls",
        "observer",
        "of",
        "offset",
        "on",
        "only",
        "open",
        "optimized",
        "or",
        "order",
        "outer",
        "outfile",
        "over",
        "overwrite",
        "parameter",
        "parsed",
        "partition",
        "partitions",
        "password",
        "password_expire",
        "password_history",
        "password_lock_time",
        "password_reuse",
        "path",
        "pause",
        "percent",
        "period",
        "permissive",
        "physical",
        "plan",
        "play",
        "process",
        "plugin",
        "plugins",
        "policy",
        "preceding",
        "prepare",
        "primary",
        "proc",
        "procedure",
        "processlist",
        "profile",
        "properties",
        "property",
        "quantile_state",
        "quantile_union",
        "query",
        "quota",
        "random",
        "range",
        "read",
        "real",
        "rebalance",
        "recover",
        "recycle",
        "refresh",
        "references",
        "regexp",
        "release",
        "rename",
        "repair",
        "repeatable",
        "replace",
        "replace_if_not_null",
        "replica",
        "repositories",
        "repository",
        "resource",
        "resources",
        "restore",
        "restrictive",
        "resume",
        "returns",
        "revoke",
        "rewritten",
        "right",
        "rlike",
        "role",
        "roles",
        "rollback",
        "rollup",
        "routine",
        "row",
        "rows",
        "s3",
        "sample",
        "schedule",
        "scheduler",
        "schema",
        "schemas",
        "second",
        "select",
        "semi",
        "sequence",
        "serializable",
        "session",
        "set",
        "sets",
        "shape",
        "show",
        "signed",
        "skew",
        "smallint",
        "snapshot",
        "soname",
        "split",
        "sql_block_rule",
        "start",
        "starts",
        "stats",
        "status",
        "stop",
        "storage",
        "stream",
        "streaming",
        "string",
        "struct",
        "subdate",
        "sum",
        "superuser",
        "switch",
        "sync",
        "system",
        "table",
        "tables",
        "tablesample",
        "tablet",
        "tablets",
        "task",
        "tasks",
        "temporary",
        "terminated",
        "text",
        "than",
        "then",
        "time",
        "timestamp",
        "timestampadd",
        "timestampdiff",
        "tinyint",
        "to",
        "token_filter",
        "tokenizer",
        "trailing",
        "transaction",
        "trash",
        "tree",
        "triggers",
        "trim",
        "true",
        "truncate",
        "try_cast",
        "type",
        "type_cast",
        "types",
        "unbounded",
        "uncommitted",
        "uninstall",
        "union",
        "unique",
        "unlock",
        "unsigned",
        "update",
        "use",
        "use_mv",
        "user",
        "using",
        "value",
        "values",
        "varchar",
        "variables",
        "variant",
        "vault",
        "verbose",
        "version",
        "view",
        "warnings",
        "week",
        "when",
        "where",
        "whitelist",
        "with",
        "work",
        "workload",
        "write",
        "xor",
        "year",
    }

    def join_sql(self, expression: exp.Join, join_op: str | None = None) -> str:
        if expression.is_semi_or_anti_join and not expression.side:
            expression.set("side", "LEFT")
        return super().join_sql(expression, join_op=join_op)

    def comment_sql(self, expression: exp.Comment) -> str:
        self._warn_unsupported_arg(expression, "exists")
        self._warn_unsupported_arg(expression, "materialized")
        kind = expression.text("kind").upper()
        target = expression.this
        if kind == "TABLE":
            table = self.sql(target)
            column = ""
        elif kind == "COLUMN" and isinstance(target, exp.Column) and target.table:
            table = ".".join(self.sql(part) for part in target.parts[:-1])
            column = f" COLUMN {self.sql(target, 'this')}"
        else:
            return super().comment_sql(expression)

        comment = self._comment_value_sql(expression.expression, column=kind == "COLUMN")
        return f"ALTER TABLE {table}{self.sep()}MODIFY{column} COMMENT {comment}"

    def schemacommentproperty_sql(self, expression: exp.SchemaCommentProperty) -> str:
        if isinstance(expression.parent, exp.Alter):
            return f"MODIFY COMMENT {self._comment_value_sql(expression.this)}"
        return self.naked_property(expression)

    def _comment_value_sql(self, value: exp.Expr | None, column: bool = False) -> str:
        if isinstance(value, exp.Literal) and value.is_string:
            # Adding escapes would change the stored text. The delimiter must work
            # both with and without backslash escapes enabled.
            text = value.this
            source = value.meta_get("doris_modify_comment")
            if source and source[0] == text:
                literal = source[1]
                text = literal[1:-1]
                double_quoted = literal.startswith('"') and ("'" in text or '"' in text)
            else:
                double_quoted = "'" in text
            for quote in ('"', "'") if double_quoted else ("'", '"'):
                if _COMMENT_TEXT[quote].fullmatch(text):
                    if column and ("\\" in text or quote in text):
                        self.unsupported("Doris versions differ on escapes in column comments")
                    return f"{quote}{self._replace_line_breaks(text)}{quote}"
            self.unsupported("Cannot preserve the comment text in Doris MODIFY COMMENT")
        return self.sql(value)

    def filter_sql(self, expression: exp.Filter) -> str:
        agg = expression.this
        arg = agg.this
        count_star = isinstance(agg, exp.Count) and (arg is None or arg == exp.Star())
        if isinstance(arg, exp.Distinct) and len(arg.expressions) == 1:
            arg = arg.expressions[0]
        if isinstance(arg, exp.Paren):
            arg = arg.unnest()

        if (
            not isinstance(agg, (exp.Count, exp.Sum, exp.Avg, exp.Min, exp.Max, exp.AnyValue))
            or (isinstance(expression.parent, exp.Window) and expression.arg_key == "this")
            or agg.expressions
            or isinstance(arg, (exp.Distinct, exp.Order, exp.Limit, exp.HavingMax, exp.Tuple))
            or (not count_star and find_in_scope(agg, exp.Star))
        ):
            self.unsupported("Cannot rewrite this aggregate FILTER for Doris")
            return super().filter_sql(expression)

        return no_filter_sql(self, expression.copy())

    def countif_sql(self, expression: exp.CountIf) -> str:
        cond = expression.this
        distinct = isinstance(cond, exp.Distinct)
        arg = exp.If(this=cond.expressions[0] if distinct else cond, true=exp.Literal.number(1))
        return self.func("COUNT", exp.Distinct(expressions=[arg]) if distinct else arg)

    @unsupported_args("accuracy", "error_tolerance")
    def approxquantile_sql(self, expression: exp.ApproxQuantile) -> str:
        weight = expression.args.get("weight")
        return self.func(
            "PERCENTILE_APPROX_WEIGHTED" if weight else "PERCENTILE_APPROX",
            expression.this,
            weight,
            expression.args["quantile"],
        )

    def jsonextractscalar_sql(self, expression: exp.JSONExtractScalar) -> str:
        value = self.func("GET_JSON_STRING", expression.this, expression.expression)
        if expression.args.get("scalar_only"):
            kind = exp.JSONType(this=expression.this, expression=expression.expression)
            return self.func("IF", kind.isin("array", "object"), exp.null(), value)
        return value

    def datediff_sql(self, expression: exp.DateDiff) -> str:
        unit = map_date_part(expression.unit)
        boundary = expression.args.get("date_part_boundary")
        if not unit or (boundary and unit.name == "DAY"):
            return MySQLGenerator.TRANSFORMS[exp.DateDiff](self, expression)

        start, end = expression.expression, expression.this
        if dow := week_unit_to_dow(unit):
            unit = exp.var("WEEK")
            if boundary and dow != 1:
                # Align the requested week start with the Monday used by DATE_TRUNC.
                shift = exp.Interval(this=exp.Literal.number(8 - dow), unit=exp.var("DAY"))
                start, end = start + shift, end + shift

        if unit.name == "MILLISECOND":
            if boundary:
                # Doris DATE_TRUNC stops at seconds. Count milliseconds from the earliest date.
                origin = exp.Literal.string("0000-01-01")
                end_ms = exp.func("MILLISECONDS_DIFF", end, origin)
                start_ms = exp.func("MILLISECONDS_DIFF", start, origin)
                return self.sql(exp.paren(end_ms - start_ms))
            return self.func("MILLISECONDS_DIFF", end, start)

        if unit.name in ("YEAR", "QUARTER", "MONTH", "WEEK", "DAY", "HOUR", "MINUTE", "SECOND"):
            if boundary:
                # TIMESTAMPDIFF counts complete units. Truncating both operands counts boundaries.
                start = exp.TimestampTrunc(this=start, unit=unit.copy())
                end = exp.TimestampTrunc(this=end, unit=unit.copy())
        elif unit.name != "MICROSECOND":
            self.unsupported(f"Unsupported Doris date difference unit: {unit.name}")

        return self.func("TIMESTAMPDIFF", unit, start, end)

    def array_sql(self, expression: exp.Array) -> str:
        args = expression.expressions
        has_single_query_arg = len(args) == 1 and isinstance(args[0], (exp.Query, exp.Values))
        if has_single_query_arg and not expression.args.get("value_constructor"):
            self.unsupported("Doris does not support ARRAY constructors from a query")
        return self.func("ARRAY", *args)

    def datatype_sql(self, expression: exp.DataType) -> str:
        if self.dialect.version < (4, 0, 3) and expression.is_type(exp.DType.TIMESTAMPTZ):
            self.unsupported("TIMESTAMPTZ requires Doris 4.0.3 or later")
            expression = expression.copy()
            expression.set("this", exp.DType.DATETIME)
        elif expression.is_type(exp.DType.STRUCT):
            expression.set(
                "expressions",
                [
                    exp.ColumnDef(this=exp.to_identifier(f"col{i}"), kind=field)
                    if isinstance(field, exp.DataType)
                    else field
                    for i, field in enumerate(expression.expressions, 1)
                ],
            )
        return super().datatype_sql(expression)

    def columndef_sql(self, expression: exp.ColumnDef, sep: str = " ") -> str:
        parent = expression.parent
        if isinstance(parent, exp.DataType) and parent.is_type(exp.DType.STRUCT):
            sep = ": "
        return super().columndef_sql(expression, sep)

    def struct_sql(self, expression: exp.Struct) -> str:
        fields = expression.expressions
        if not any(isinstance(field, exp.PropertyEQ) for field in fields):
            return self.func("STRUCT", *fields)

        args: list[exp.Expr] = []
        for i, field in enumerate(fields, 1):
            if isinstance(field, exp.PropertyEQ):
                key = field.this
                if isinstance(key, exp.Identifier):
                    key = exp.Literal.string(key.name)
                elif not key.is_string:
                    self.unsupported("Doris requires literal field names in NAMED_STRUCT")
                args.extend((key, field.expression))
            else:
                args.extend((exp.Literal.string(f"col{i}"), field))

        return self.func("NAMED_STRUCT", *args)

    def arrayagg_sql(self, expression: exp.ArrayAgg) -> str:
        name = "COLLECT_LIST" if expression.args.get("nulls_excluded") else "ARRAY_AGG"
        sql = self.func(name, expression.this)
        if isinstance(expression.this, exp.Order) or isinstance(
            expression.parent, (exp.Filter, exp.WithinGroup)
        ):
            self.unsupported(f"Doris does not support aggregate ORDER BY or FILTER on {name}")
            return sql
        if expression.args.get("null_on_empty") and not (
            isinstance(expression.parent, exp.Window) and expression.arg_key == "this"
        ):
            return self.func("NULLIF", sql, exp.array())
        return sql

    def window_sql(self, expression: exp.Window) -> str:
        sql = super().window_sql(expression)
        agg = expression.this
        if isinstance(agg, exp.ArrayAgg) and agg.args.get("null_on_empty"):
            return self.func("NULLIF", sql, exp.array())
        return sql

    def uniquekeyproperty_sql(
        self, expression: exp.UniqueKeyProperty, prefix: str = "UNIQUE KEY"
    ) -> str:
        create_stmt = expression.find_ancestor(exp.Create)
        if create_stmt and create_stmt.args["properties"].find(exp.MaterializedProperty):
            return super().uniquekeyproperty_sql(expression, prefix="KEY")

        return super().uniquekeyproperty_sql(expression)

    def partitionrange_sql(self, expression: exp.PartitionRange) -> str:
        name = self.sql(expression, "this")
        values = expression.expressions

        if len(values) != 1:
            # Multiple values: use VALUES [ ... )
            if values and isinstance(values[0], list):
                values_sql = ", ".join(
                    f"({', '.join(self.sql(v) for v in inner)})" for inner in values
                )
            else:
                values_sql = ", ".join(f"({self.sql(v)})" for v in values)

            return f"PARTITION {name} VALUES [{values_sql})"

        return f"PARTITION {name} VALUES LESS THAN ({self.sql(values[0])})"

    def partitionbyrangepropertydynamic_sql(
        self, expression: exp.PartitionByRangePropertyDynamic
    ) -> str:
        # Generates: FROM ("start") TO ("end") INTERVAL N UNIT
        start = self.sql(expression, "start")
        end = self.sql(expression, "end")
        every = expression.args.get("every")

        if every:
            number = self.sql(every, "this")
            interval = f"INTERVAL {number} {self.sql(every, 'unit')}"
        else:
            interval = ""

        return f"FROM ({start}) TO ({end}) {interval}"

    def partitionedbyproperty_sql(self, expression: exp.PartitionedByProperty) -> str:
        this = expression.this
        if isinstance(this, exp.Schema):
            return f"PARTITION BY ({self.expressions(this, flat=True)})"
        return f"PARTITION BY ({self.sql(this)})"

    @unsupported_args("partition_start", "partition_end", "force", "mode")
    def refresh_options(self, expression: exp.Refresh) -> str:
        if expression.text("kind") != "MATERIALIZED VIEW":
            return ""
        if partitions := self.expressions(expression, key="partitions", flat=True):
            return f" PARTITIONS({partitions})"
        if method := expression.text("method"):
            return f" {method}"

        self.unsupported(
            "Doris requires a refresh method or partition list for a materialized view"
        )
        return " AUTO"

    def table_sql(self, expression: exp.Table, sep: str = " AS ") -> str:
        """Override table_sql to avoid AS keyword in UPDATE and DELETE statements."""
        ancestor = expression.find_ancestor(exp.Update, exp.Delete, exp.Select)
        if not isinstance(ancestor, exp.Select):
            sep = " "
        return super().table_sql(expression, sep=sep)

    def tsordstodatetime_sql(self, expression: exp.TsOrDsToDatetime) -> str:
        if expression.this.is_string:
            # A TIMESTAMP literal infers fractional precision. A bare DATETIME cast uses zero.
            return f"TIMESTAMP {self.sql(expression, 'this')}"
        return super().tsordstodatetime_sql(expression)

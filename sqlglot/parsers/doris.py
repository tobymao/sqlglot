from __future__ import annotations

import typing as t

from sqlglot import exp, parser
from sqlglot.dialects.dialect import build_array_lambda_func, build_date_delta_with_interval
from sqlglot.errors import ParseError
from sqlglot.helper import ensure_list, seq_get
from sqlglot.parsers.mysql import MySQLParser
from sqlglot.tokens import TokenType

if t.TYPE_CHECKING:
    from sqlglot.dialects.dialect import Dialect


# Accept both DATE_TRUNC(datetime, unit) and DATE_TRUNC(unit, datetime)
def _build_date_trunc(args: list[exp.Expr]) -> exp.Expr:
    a0, a1 = seq_get(args, 0), seq_get(args, 1)

    def _is_unit_like(e: exp.Expr | None) -> bool:
        if not (isinstance(e, exp.Literal) and e.is_string):
            return False
        text = e.this
        return not any(ch.isdigit() for ch in text)

    # Determine which argument is the unit
    unit, this = (a0, a1) if _is_unit_like(a0) else (a1, a0)

    return exp.TimestampTrunc(this=this, unit=unit)


def _build_get_json_string(args: list[exp.Expr], dialect: Dialect) -> exp.JSONExtractScalar:
    if len(args) > 2:
        raise ParseError("GET_JSON_STRING requires exactly two arguments")
    return parser.build_extract_json_with_path(exp.JSONExtractScalar)(args, dialect)


def _build_named_struct(args: list[exp.Expr]) -> exp.Struct | exp.Anonymous:
    keys, values = args[::2], args[1::2]
    if len(keys) != len(values) or any(not key.is_string for key in keys):
        return exp.Anonymous(this="NAMED_STRUCT", expressions=args)

    return exp.Struct(
        expressions=[
            exp.PropertyEQ(this=exp.to_identifier(key.name), expression=value)
            for key, value in zip(keys, values)
        ]
    )


class DorisParser(MySQLParser):
    UNARY_PARSERS = {
        **MySQLParser.UNARY_PARSERS,
        TokenType.PLUS: lambda self: self.expression(exp.Pos(this=self._parse_unary())),
    }

    # Unlike MySQL, dropping a column requires the COLUMN keyword
    ALTER_DROP_REQUIRES_COLUMN = True

    # https://doris.apache.org/docs/sql-manual/basic-element/operators/conditional-operators/full-text-search-operators
    MATCH_OPERATORS = {
        "MATCH",
        "MATCH_ALL",
        "MATCH_ANY",
        "MATCH_PHRASE",
        "MATCH_PHRASE_EDGE",
        "MATCH_PHRASE_PREFIX",
        "MATCH_REGEXP",
    }

    FUNCTIONS = {
        **MySQLParser.FUNCTIONS,
        "ADDDATE": build_date_delta_with_interval(exp.DateAdd, default_unit="DAY"),
        # In Doris, ARRAY((SELECT ...)) takes the scalar result as one element.
        "ARRAY": lambda args: exp.Array(
            expressions=args, value_constructor=len(args) == 1 and isinstance(args[0], exp.Subquery)
        ),
        "ARRAY_FILTER": build_array_lambda_func(
            exp.ArrayFilter, "ARRAY_FILTER", supports_mask=True
        ),
        "ARRAY_FIRST": build_array_lambda_func(exp.ArrayFirst, "ARRAY_FIRST"),
        "ARRAY_LAST": build_array_lambda_func(exp.ArrayLast, "ARRAY_LAST"),
        # ArrayUniqueAgg has no equivalent for Doris's max_size argument.
        "COLLECT_SET": lambda args: (
            exp.AnonymousAggFunc(this="COLLECT_SET", expressions=args)
            if len(args) == 2
            else exp.ArrayUniqueAgg.from_arg_list(args)
        ),
        "DATE_ADD": build_date_delta_with_interval(exp.DateAdd, default_unit="DAY"),
        "DATE_SUB": build_date_delta_with_interval(exp.DateSub, default_unit="DAY"),
        "DATE_TRUNC": _build_date_trunc,
        "GET_JSON_STRING": _build_get_json_string,
        "L2_DISTANCE": exp.EuclideanDistance.from_arg_list,
        "MAP": parser.build_var_map,
        "MONTHS_ADD": exp.AddMonths.from_arg_list,
        "NAMED_STRUCT": _build_named_struct,
        "PERCENTILE": exp.Quantile.from_arg_list,
        "REGEXP": exp.RegexpLike.from_arg_list,
        "SUBDATE": build_date_delta_with_interval(exp.DateSub, default_unit="DAY"),
        "TO_DATE": exp.TsOrDsToDate.from_arg_list,
    }

    FUNCTION_PARSERS = {
        **MySQLParser.FUNCTION_PARSERS,
        "GROUP_CONCAT": lambda self: self._parse_string_agg(),
    }

    NO_PAREN_FUNCTIONS = {
        k: v for k, v in MySQLParser.NO_PAREN_FUNCTIONS.items() if k != TokenType.CURRENT_DATE
    }

    TYPE_LITERAL_PARSERS = {
        **MySQLParser.TYPE_LITERAL_PARSERS,
        exp.DType.DATETIME: lambda self, this, to: self.expression(
            exp.Cast(this=this, to=to) if to.expressions else exp.TsOrDsToDatetime(this=this)
        ),
    }

    PROPERTY_PARSERS = {
        **MySQLParser.PROPERTY_PARSERS,
        "PROPERTIES": lambda self: self._parse_wrapped_properties(),
        "UNIQUE": lambda self: self._parse_composite_key_property(exp.UniqueKeyProperty),
        # Plain KEY without UNIQUE/DUPLICATE/AGGREGATE prefixes should be treated as UniqueKeyProperty with unique=False
        "KEY": lambda self: self._parse_composite_key_property(exp.UniqueKeyProperty),
        "BUILD": lambda self: self._parse_build_property(),
        "REFRESH": lambda self: self._parse_refresh_property(),
    }

    def _parse_alter_table_modify(self, rename: bool = False) -> exp.Expr | None:
        if not rename and self._match(TokenType.COMMENT):
            action: exp.Expr = self.expression(exp.SchemaCommentProperty(this=self._parse_string()))
            value = action.this
        else:
            modify = super()._parse_alter_table_modify(rename=rename)
            if rename or not isinstance(modify, exp.ModifyColumn) or modify.this.kind:
                return modify
            comment = modify.this.find(exp.CommentColumnConstraint)
            if not comment:
                return modify
            action, value = modify, comment.this

        # Table comments are raw text. Doris versions differ on escapes in column
        # comments, so keep their original spelling for a Doris round trip.
        if self.sql and isinstance(value, exp.Literal) and value.is_string:
            literal = self.sql[value.meta["start"] : value.meta["end"] + 1]
            if isinstance(action, exp.SchemaCommentProperty):
                value.set("this", literal[1:-1])
            value.meta["doris_modify_comment"] = (value.this, literal)
        return action

    def _parse_types(
        self,
        check_func: bool = False,
        schema: bool = False,
        allow_identifiers: bool = True,
        with_collation: bool = False,
    ) -> exp.Expr | None:
        token = self._curr
        dtype = super()._parse_types(
            check_func=check_func,
            schema=schema,
            allow_identifiers=allow_identifiers,
            with_collation=with_collation,
        )
        if (
            isinstance(dtype, exp.DataType)
            and not dtype.expressions
            and dtype.is_type(exp.DType.DECIMAL)
        ):
            name = token.text.upper()
            if name == "DECIMALV2":
                return exp.DataType.from_str("DECIMAL(9, 0)")
            if name == "DECIMALV3":
                return exp.DataType.from_str("DECIMAL(38, 9)")
        return dtype

    def _parse_range(self, this: exp.Expr | None = None, parse_is: bool = False) -> exp.Expr | None:
        this = this or self._parse_bitwise()
        index = self._index
        negate = self._match(TokenType.NOT)

        if self._curr.token_type == TokenType.VAR and self._match_texts(self.MATCH_OPERATORS):
            kind = self._prev.text.upper().partition("_")[2] or None
            expression = self._parse_bitwise()
            if not expression:
                # Preserve implicit aliases named after MATCH operators.
                self._retreat(index)
                return super()._parse_range(this, parse_is=parse_is)

            analyzer = None
            if self._match_text_seq("USING", "ANALYZER"):
                analyzer = self._parse_string() or self._parse_id_var(any_token=False)
                if not analyzer:
                    self.raise_error("Expected an analyzer name after USING ANALYZER")

            this = self.expression(
                exp.Match(this=this, expression=expression, kind=kind, analyzer=analyzer)
            )
            if negate:
                this = self.expression(exp.Not(this=this))
        elif negate:
            self._retreat(index)

        return super()._parse_range(this, parse_is=parse_is)

    def _parse_partition_property(
        self,
    ) -> exp.Expr | None | list[exp.Expr]:
        expr = super()._parse_partition_property()

        if not expr:
            return self._parse_partitioned_by()

        if isinstance(expr, exp.Property):
            return expr

        self._match_l_paren()

        if self._match_text_seq("FROM", advance=False):
            create_expressions = self._parse_csv(self._parse_partitioning_granularity_dynamic)
        else:
            create_expressions = None

        self._match_r_paren()

        return self.expression(
            exp.PartitionByRangeProperty(
                partition_expressions=expr, create_expressions=create_expressions
            )
        )

    def _parse_partitioning_granularity_dynamic(self) -> exp.PartitionByRangePropertyDynamic:
        self._match_text_seq("FROM")
        start = self._parse_wrapped(self._parse_string)
        self._match_text_seq("TO")
        end = self._parse_wrapped(self._parse_string)
        self._match_text_seq("INTERVAL")
        number = self._parse_number()
        unit = self._parse_var(any_token=True)
        every = self.expression(exp.Interval(this=number, unit=unit))
        return self.expression(
            exp.PartitionByRangePropertyDynamic(start=start, end=end, every=every)
        )

    def _parse_partition_range_value(self) -> exp.Expr | None:
        expr = super()._parse_partition_range_value()

        if isinstance(expr, exp.Partition):
            return expr

        self._match_text_seq("VALUES")
        name = expr

        # Doris-specific bracket syntax: VALUES [(...), (...))
        self._match(TokenType.L_BRACKET)
        values = self._parse_csv(lambda: self._parse_wrapped_csv(self._parse_expression))

        self._match(TokenType.R_BRACKET)
        self._match(TokenType.R_PAREN)

        part_range = self.expression(exp.PartitionRange(this=name, expressions=values))
        return self.expression(exp.Partition(expressions=[part_range]))

    def _parse_build_property(self) -> exp.BuildProperty:
        return self.expression(exp.BuildProperty(this=self._parse_var(upper=True)))

    def _parse_refresh(self) -> exp.Refresh | exp.Command:
        if not self._match_text_seq("MATERIALIZED", "VIEW"):
            return super()._parse_refresh()

        this = self._parse_table_parts()
        method = None
        partitions = None
        if self._match_texts(("AUTO", "COMPLETE")):
            method = self._prev.text.upper()
        elif self._match_texts(("PARTITION", "PARTITIONS")):

            def parse_partition_name() -> exp.Expr | None:
                name = self._parse_id_var(any_token=False)
                if name is None:
                    self.raise_error("Expected a partition name")
                return name

            if (
                self._prev.token_type == TokenType.PARTITION
                and self._curr.token_type != TokenType.L_PAREN
            ):
                partitions = ensure_list(parse_partition_name())
            else:
                partitions = self._parse_wrapped_csv(parse_partition_name)
        else:
            self.raise_error("Expected AUTO, COMPLETE, or a partition list")

        return self.expression(
            exp.Refresh(this=this, kind="MATERIALIZED VIEW", method=method, partitions=partitions)
        )

    def _parse_refresh_property(self) -> exp.RefreshTriggerProperty:
        method = self._parse_var(upper=True)

        self._match(TokenType.ON)

        kind = self._match_texts(("MANUAL", "COMMIT", "SCHEDULE")) and self._prev.text.upper()
        every = self._match_text_seq("EVERY") and self._parse_number()
        unit = self._parse_var(any_token=True) if every else None
        starts = self._match_text_seq("STARTS") and self._parse_string()

        return self.expression(
            exp.RefreshTriggerProperty(
                method=method, kind=kind, every=every, unit=unit, starts=starts
            )
        )

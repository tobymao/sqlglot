from __future__ import annotations

import typing as t

from sqlglot import exp
from sqlglot.dialects.dialect import (
    binary_from_function,
    build_formatted_time,
    pivot_column_names,
)
from sqlglot.helper import ensure_list, seq_get
from sqlglot.parsers.hive import HiveParser
from sqlglot.parser import IsPredicatePrecedence, build_array_sort_nulls_last, build_trim
from sqlglot.tokens import TokenType


def build_as_cast(to_type: str) -> t.Callable[[list], exp.Expr]:
    return lambda args: exp.Cast(this=seq_get(args, 0), to=exp.DataType.from_str(to_type))


def build_int_div(args: list) -> exp.IntDiv | exp.Paren:
    this = seq_get(args, 0)
    expression = seq_get(args, 1)

    if this is None or expression is None:
        return exp.IntDiv(this=this, expression=expression)

    this = exp.Paren(this=this) if isinstance(this, exp.Binary) else this
    expression = exp.Paren(this=expression) if isinstance(expression, exp.Binary) else expression

    return exp.Paren(this=exp.IntDiv(this=this, expression=expression))


class Spark2Parser(HiveParser):
    IS_PREDICATE_PRECEDENCE = IsPredicatePrecedence.LOW
    COMPARISON_OPERATORS = {**HiveParser.EQUALITY, **HiveParser.COMPARISON}

    NORMALIZE_DECIMAL_LITERALS = False
    DECIMAL_LITERALS_ALLOW_NEGATIVE_SCALE = True
    TRIM_PATTERN_FIRST = True
    CHANGE_COLUMN_ALTER_SYNTAX = True
    PIVOT_COLUMN_NAMING = "agg_name_if_multiple"

    VALUES_FOLLOWED_BY_PAREN = True

    SUBQUERY_TOKENS = HiveParser.SUBQUERY_TOKENS | {TokenType.VALUES}

    VALUES_CLAUSE_START_TOKENS = HiveParser.VALUES_CLAUSE_START_TOKENS | {
        TokenType.NUMBER,
        TokenType.STRING,
        TokenType.NULL,
        TokenType.TRUE,
        TokenType.FALSE,
    }

    FUNC_TOKENS = HiveParser.FUNC_TOKENS | {TokenType.AND, TokenType.OR, TokenType.DIV}

    ID_VAR_TOKENS = HiveParser.ID_VAR_TOKENS | {
        TokenType.CROSS,
        TokenType.INNER,
        TokenType.INSERT,
        TokenType.OUTER,
    }

    ALIAS_TOKENS = HiveParser.ALIAS_TOKENS | {TokenType.INSERT}

    TABLE_ALIAS_TOKENS = HiveParser.TABLE_ALIAS_TOKENS | {TokenType.INSERT}

    UNARY_PARSERS = {
        **HiveParser.UNARY_PARSERS,
        TokenType.PLUS: lambda self: self._parse_unary_plus(),
    }

    FUNCTIONS = {
        **HiveParser.FUNCTIONS,
        "AGGREGATE": exp.Reduce.from_arg_list,
        "ARRAY_SORT": build_array_sort_nulls_last,
        "BIGINT": build_as_cast("bigint"),
        "BOOLEAN": build_as_cast("boolean"),
        "DATE": build_as_cast("date"),
        "DATE_TRUNC": lambda args: exp.TimestampTrunc(
            this=seq_get(args, 1), unit=exp.var(seq_get(args, 0))
        ),
        "DAYOFMONTH": lambda args: exp.DayOfMonth(this=exp.TsOrDsToDate(this=seq_get(args, 0))),
        "DAYOFWEEK": lambda args: exp.DayOfWeek(this=exp.TsOrDsToDate(this=seq_get(args, 0))),
        "DAYOFYEAR": lambda args: exp.DayOfYear(this=exp.TsOrDsToDate(this=seq_get(args, 0))),
        "DIV": build_int_div,
        "DOUBLE": build_as_cast("double"),
        "ELEMENT_AT": lambda args: exp.Bracket(
            this=seq_get(args, 0),
            expressions=ensure_list(seq_get(args, 1)),
            source_offset=1,
            safe=False,
        ),
        "FLOAT": build_as_cast("float"),
        "FORMAT_STRING": exp.Format.from_arg_list,
        "FROM_UTC_TIMESTAMP": lambda args, dialect: exp.AtTimeZone(
            this=exp.cast(
                seq_get(args, 0) or exp.Var(this=""),
                exp.DType.TIMESTAMP,
                dialect=dialect,
            ),
            zone=seq_get(args, 1),
        ),
        "LEFT": lambda args: exp.Left(
            this=seq_get(args, 0), expression=seq_get(args, 1), negative_length_returns_empty=True
        ),
        "LTRIM": lambda args: build_trim(args, reverse_args=True),
        "INT": build_as_cast("int"),
        "MAP_FROM_ARRAYS": exp.Map.from_arg_list,
        "MONTHS_BETWEEN": lambda args: exp.MonthsBetween(
            this=seq_get(args, 0),
            expression=seq_get(args, 1),
            roundoff=seq_get(args, 2),
            honors_string_offsets=True,
        ),
        "RIGHT": lambda args: exp.Right(
            this=seq_get(args, 0), expression=seq_get(args, 1), negative_length_returns_empty=True
        ),
        "RLIKE": exp.RegexpLike.from_arg_list,
        "RTRIM": lambda args: build_trim(args, is_left=False, reverse_args=True),
        "SHIFTLEFT": binary_from_function(exp.BitwiseLeftShift),
        "SHIFTRIGHT": binary_from_function(exp.BitwiseRightShift),
        "STRING": build_as_cast("string"),
        "SLICE": lambda args: exp.ArraySlice(
            this=seq_get(args, 0),
            start=seq_get(args, 1),
            end=seq_get(args, 2),
            is_length=True,
        ),
        "TIMESTAMP": build_as_cast("timestamp"),
        "TO_TIMESTAMP": lambda args, dialect: (
            build_as_cast("timestamp")(args)
            if len(args) == 1
            else build_formatted_time(exp.StrToTime)(args, dialect)
        ),
        "TO_UNIX_TIMESTAMP": exp.StrToUnix.from_arg_list,
        "TO_UTC_TIMESTAMP": lambda args, dialect: exp.FromTimeZone(
            this=exp.cast(
                seq_get(args, 0) or exp.Var(this=""),
                exp.DType.TIMESTAMP,
                dialect=dialect,
            ),
            zone=seq_get(args, 1),
        ),
        "TRUNC": lambda args: exp.DateTrunc(unit=seq_get(args, 1), this=seq_get(args, 0)),
        "WEEKOFYEAR": lambda args: exp.WeekOfYear(this=exp.TsOrDsToDate(this=seq_get(args, 0))),
    }

    FUNCTION_PARSERS = {
        **HiveParser.FUNCTION_PARSERS,
        "AND": lambda self: self._parse_connector_function(exp.and_),
        "APPROX_PERCENTILE": lambda self: self._parse_distinct_arg_function(exp.ApproxQuantile),
        "BROADCAST": lambda self: self._parse_join_hint("BROADCAST"),
        "BROADCASTJOIN": lambda self: self._parse_join_hint("BROADCASTJOIN"),
        "MAPJOIN": lambda self: self._parse_join_hint("MAPJOIN"),
        "MERGE": lambda self: self._parse_join_hint("MERGE"),
        "OR": lambda self: self._parse_connector_function(exp.or_),
        "SHUFFLEMERGE": lambda self: self._parse_join_hint("SHUFFLEMERGE"),
        "MERGEJOIN": lambda self: self._parse_join_hint("MERGEJOIN"),
        "SHUFFLE_HASH": lambda self: self._parse_join_hint("SHUFFLE_HASH"),
        "SHUFFLE_REPLICATE_NL": lambda self: self._parse_join_hint("SHUFFLE_REPLICATE_NL"),
    }

    def _wrap_predicate_operand(self, this: exp.Expr | None) -> exp.Expr | None:
        if isinstance(this, exp.Binary) and isinstance(this, (exp.Predicate, exp.Escape)):
            return exp.Paren(this=this)
        return this

    def _parse_statement(self) -> exp.Expr | None:
        if self._is_values_identifier() and (query := self._try_parse(self._parse_select)):
            return self._parse_query_modifiers(query)

        return super()._parse_statement()

    def _parse_equality(self, parse_is: bool = True) -> exp.Expr | None:
        # Spark groups comparisons left to right before applying a range predicate.
        this = self._parse_bitwise()
        while self._match_set(self.COMPARISON_OPERATORS):
            comments = self._prev_comments
            this = self._build_predicate(
                self.COMPARISON_OPERATORS[self._prev.token_type],
                self._wrap_predicate_operand(this),
                self._wrap_predicate_operand(self._parse_bitwise()),
                comments=comments,
            )

        if parse_is and (
            self._curr.token_type in self.RANGE_PARSERS
            or self._curr.token_type in self.IS_PREDICATE_TOKENS
        ):
            return self._parse_range(self._wrap_predicate_operand(this), parse_is=True)
        return this

    def _parse_range_rhs(self) -> exp.Expr | None:
        return self._wrap_predicate_operand(self._parse_equality(parse_is=False))

    def _parse_unary_plus(self) -> exp.Expr | None:
        operand = self._parse_unary()
        # In -+2147483648, the plus prevents the minus from being part of the integer literal.
        if isinstance(operand, exp.Literal) and not operand.is_string and operand.this.isdecimal():
            return self.expression(exp.Pos(this=operand))
        return operand

    def _parse_property(self) -> exp.Expr | list[exp.Expr] | None:
        if self._match_text_seq("OPTIONS", "(", advance=False):
            self._advance()
            return self.expression(
                exp.OptionsProperty(
                    expressions=self._parse_wrapped_csv(
                        lambda: self._parse_key_value_property(optional=True)
                    )
                )
            )

        return super()._parse_property()

    def _parse_drop_column(self) -> exp.Drop | exp.Command | None:
        if not self._match_text_seq("DROP", "COLUMNS"):
            return super()._parse_drop_column()

        exists = self._parse_exists()
        columns = self._parse_wrapped_csv(self._parse_field_def, optional=True)
        return self.expression(
            exp.Drop(kind="COLUMNS", tables=[exp.Schema(expressions=columns)], exists=exists)
        )

    def _pivot_column_names(self, aggregations: list[exp.Expr]) -> list[str]:
        if len(aggregations) == 1:
            return []
        return pivot_column_names(aggregations, dialect="spark")

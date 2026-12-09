from __future__ import annotations

import typing as t

from sqlglot import exp, parser
from sqlglot.trie import new_trie
from sqlglot.dialects.dialect import (
    binary_from_function,
    build_dayofweek_zero_based,
    build_default_decimal_type,
    build_formatted_time,
    build_regexp_extract,
    date_trunc_to_time,
    map_date_part,
    pivot_column_names,
)
from sqlglot.helper import seq_get
from sqlglot.parser import IsPredicatePrecedence, binary_range_parser
from sqlglot.tokens import TokenType
from collections.abc import Collection


def _build_list_sort(name: str, desc: bool = False) -> t.Callable[[list], exp.Expr]:
    # Orders are case-insensitive strings, e.g. LIST_SORT(x, 'desc', 'nulls first'), and NULLs default to last
    def _builder(args: list) -> exp.Expr:
        orders = [exp.Literal.string("DESC"), *args[1:]] if desc else args[1:]
        order_name = _list_sort_order_name(seq_get(orders, 0), "ASC")
        null_order_name = _list_sort_order_name(seq_get(orders, 1), "NULLS LAST")
        valid = order_name in ("ASC", "DESC") and null_order_name in ("NULLS FIRST", "NULLS LAST")
        if not valid:
            return exp.Anonymous(this=name, expressions=args)

        return exp.ArraySort(
            this=seq_get(args, 0),
            asc=exp.false() if order_name == "DESC" else None,
            nulls_first=exp.Boolean(this=null_order_name == "NULLS FIRST"),
        )

    return _builder


def _list_sort_order_name(order: exp.Expr | None, default: str) -> str | None:
    if order is None:
        return default
    return order.name.upper() if order.is_string else None


def _build_array_prepend(args: list) -> exp.Expr:
    return exp.ArrayPrepend(this=seq_get(args, 1), expression=seq_get(args, 0))


def _build_date_trunc(args: list) -> exp.DateTrunc | exp.TimestampTrunc:
    trunc = date_trunc_to_time(args)
    unit = trunc.args.get("unit")
    if isinstance(unit, (exp.Literal, exp.Var)) and map_date_part(unit).name.upper() == "CENTURY":
        # DuckDB truncates centuries to multiples of 100, rather than years 1, 101, etc.
        trunc.set("century_from_zero", True)
    return trunc


def _build_date_diff(args: list) -> exp.Expr:
    unit = seq_get(args, 0)

    # DATE_DIFF counts the unit boundaries crossed, e.g. one month from 2026-01-31 to 2026-02-01,
    # except for WEEK, which counts whole 7-day spans
    date_part_boundary = (
        isinstance(unit, (exp.Literal, exp.Var)) and unit.name.upper() not in ("WEEK", "WEEKS", "W")
    ) or None

    return exp.DateDiff(
        this=seq_get(args, 2),
        expression=seq_get(args, 1),
        unit=unit,
        date_part_boundary=date_part_boundary,
    )


def _build_generate_series(end_exclusive: bool = False) -> t.Callable[[list], exp.GenerateSeries]:
    def _builder(args: list) -> exp.GenerateSeries:
        # Check https://duckdb.org/docs/sql/functions/nested.html#range-functions
        if len(args) == 1:
            # DuckDB uses 0 as a default for the series' start when it's omitted
            args.insert(0, exp.Literal.number("0"))

        gen_series = exp.GenerateSeries.from_arg_list(args)
        gen_series.set("is_end_exclusive", end_exclusive)

        return gen_series

    return _builder


def _build_make_timestamp(args: list) -> exp.Expr:
    if len(args) == 1:
        return exp.UnixToTime(this=seq_get(args, 0), scale=exp.UnixToTime.MICROS)

    return exp.TimestampFromParts(
        year=seq_get(args, 0),
        month=seq_get(args, 1),
        day=seq_get(args, 2),
        hour=seq_get(args, 3),
        min=seq_get(args, 4),
        sec=seq_get(args, 5),
    )


def _show_parser(*args: t.Any, **kwargs: t.Any) -> t.Callable[[DuckDBParser], exp.Show]:
    def _parse(self: DuckDBParser) -> exp.Show:
        return self._parse_show_duckdb(*args, **kwargs)

    return _parse


def _convert_text_type(dtype: exp.DataType) -> exp.DataType:
    dtype.set("expressions", None)
    return dtype


_parse_regexp_like = binary_range_parser(exp.RegexpLike)
_parse_regexp_full_match = binary_range_parser(exp.RegexpFullMatch)


class DuckDBParser(parser.Parser):
    EXTRACT_FUNCTIONS = dict.fromkeys(("DAYOFWEEK", "DOW", "WEEKDAY"), build_dayofweek_zero_based)

    SUPPORTS_TABLE_QUERY = True

    IS_PREDICATE_PRECEDENCE = IsPredicatePrecedence.LOW

    MAP_KEYS_ARE_ARBITRARY_EXPRESSIONS = True
    PIVOT_COLUMN_NAMING = "agg_name_if_aliased_or_multiple"

    SUPPORTS_DIRECTED_JOIN = False

    JOIN_KINDS = parser.Parser.JOIN_KINDS - {TokenType.STRAIGHT_JOIN}

    NO_PAREN_FUNCTIONS = {
        **parser.Parser.NO_PAREN_FUNCTIONS,
        TokenType.LOCALTIME: exp.Localtime,
        TokenType.LOCALTIMESTAMP: exp.Localtimestamp,
        TokenType.CURRENT_CATALOG: exp.CurrentCatalog,
        TokenType.SESSION_USER: exp.SessionUser,
    }

    BITWISE = {
        **{k: v for k, v in parser.Parser.BITWISE.items() if k != TokenType.CARET},
        TokenType.LT_EQ_GT: exp.CosineDistance,
    }

    COLUMN_OPERATORS = {
        k: v
        for k, v in parser.Parser.COLUMN_OPERATORS.items()
        if k not in (TokenType.ARROW, TokenType.DARROW)
    }

    JSON_OPERATORS = {
        TokenType.ARROW: parser.build_json_extract,
        TokenType.DARROW: parser.build_json_extract_scalar,
    }

    RANGE_PARSERS = {
        **parser.Parser.RANGE_PARSERS,
        TokenType.DAMP: binary_range_parser(exp.ArrayOverlaps),
        TokenType.TILDE: lambda self, this: self._parse_tilde(this),
        # https://duckdb.org/docs/stable/sql/functions/pattern_matching#similar-to
        TokenType.SIMILAR_TO: _parse_regexp_full_match,
    }

    EXPONENT = {
        **parser.Parser.EXPONENT,
        TokenType.CARET: exp.Pow,
        TokenType.DSTAR: exp.Pow,
    }

    FUNCTIONS_WITH_ALIASED_ARGS = {*parser.Parser.FUNCTIONS_WITH_ALIASED_ARGS, "STRUCT_PACK"}

    SHOW_PARSERS = {
        "TABLES": _show_parser("TABLES"),
        "ALL TABLES": _show_parser("ALL TABLES"),
    }

    FUNCTIONS = {
        **{k: v for k, v in parser.Parser.FUNCTIONS.items() if k not in ("DATE_SUB", "GLOB")},
        **dict.fromkeys(
            ("ARRAY_DISTINCT", "LIST_DISTINCT"),
            lambda args: exp.ArrayDistinct(this=seq_get(args, 0), check_null=False),
        ),
        "ANY_VALUE": lambda args: exp.IgnoreNulls(this=exp.AnyValue.from_arg_list(args)),
        "ARG_MAX_NULL": parser.build_arg_max_or_min_with_nulls(exp.ArgMax),
        "ARG_MIN_NULL": parser.build_arg_max_or_min_with_nulls(exp.ArgMin),
        "ARRAY_PREPEND": _build_array_prepend,
        "ARRAY_REVERSE_SORT": _build_list_sort("ARRAY_REVERSE_SORT", desc=True),
        "ARRAY_SORT": _build_list_sort("ARRAY_SORT"),
        **dict.fromkeys(
            ("ARRAY_SLICE", "LIST_SLICE"),
            lambda args: exp.ArraySlice(
                this=seq_get(args, 0),
                start=seq_get(args, 1),
                end=seq_get(args, 2),
                step=seq_get(args, 3),
                is_length=False,
            ),
        ),
        "BIT_AND": exp.BitwiseAndAgg.from_arg_list,
        "BIT_OR": exp.BitwiseOrAgg.from_arg_list,
        "BIT_XOR": exp.BitwiseXorAgg.from_arg_list,
        "CURRENT_LOCALTIMESTAMP": exp.Localtimestamp.from_arg_list,
        "DATEDIFF": _build_date_diff,
        "DATE_DIFF": _build_date_diff,
        "DATE_TRUNC": _build_date_trunc,
        "DATETRUNC": _build_date_trunc,
        **dict.fromkeys(("DAYOFWEEK", "WEEKDAY"), build_dayofweek_zero_based),
        "DECODE": lambda args: exp.Decode(
            this=seq_get(args, 0), charset=exp.Literal.string("utf-8")
        ),
        "EDITDIST3": exp.Levenshtein.from_arg_list,
        "ENCODE": lambda args: exp.Encode(
            this=seq_get(args, 0), charset=exp.Literal.string("utf-8")
        ),
        "EPOCH": exp.TimeToUnix.from_arg_list,
        "EPOCH_MS": lambda args: exp.UnixToTime(this=seq_get(args, 0), scale=exp.UnixToTime.MILLIS),
        "FORMAT": lambda args: exp.Format(this=seq_get(args, 0), expressions=args[1:], is_fmt=True),
        "FROM_HEX": exp.Unhex.from_arg_list,
        "GENERATE_SERIES": _build_generate_series(),
        "GET_CURRENT_TIME": exp.CurrentTime.from_arg_list,
        "GET_BIT": lambda args: exp.Getbit(
            this=seq_get(args, 0), expression=seq_get(args, 1), zero_is_msb=True
        ),
        "JARO_WINKLER_SIMILARITY": exp.JarowinklerSimilarity.from_arg_list,
        "JSON": exp.ParseJSON.from_arg_list,
        "JSON_ARRAY": lambda args: exp.JSONArray(expressions=args),
        "JSON_EXTRACT_PATH": parser.build_extract_json_with_path(exp.JSONExtract),
        "JSON_EXTRACT_STRING": parser.build_extract_json_with_path(exp.JSONExtractScalar),
        "LIST": exp.ArrayAgg.from_arg_list,
        "LIST_APPEND": exp.ArrayAppend.from_arg_list,
        "LIST_CONCAT": parser.build_array_concat,
        "LIST_CONTAINS": exp.ArrayContains.from_arg_list,
        "LIST_COSINE_DISTANCE": exp.CosineDistance.from_arg_list,
        "LIST_DISTANCE": exp.EuclideanDistance.from_arg_list,
        "LIST_FILTER": exp.ArrayFilter.from_arg_list,
        "LIST_HAS": exp.ArrayContains.from_arg_list,
        "LIST_HAS_ANY": exp.ArrayOverlaps.from_arg_list,
        "LIST_INTERSECT": exp.ArrayIntersect.from_arg_list,
        "LIST_MAX": exp.ArrayMax.from_arg_list,
        "LIST_MIN": exp.ArrayMin.from_arg_list,
        "LIST_PREPEND": _build_array_prepend,
        "LIST_REVERSE_SORT": _build_list_sort("LIST_REVERSE_SORT", desc=True),
        "LIST_SORT": _build_list_sort("LIST_SORT"),
        "LIST_TRANSFORM": exp.Transform.from_arg_list,
        "LIST_VALUE": lambda args: exp.Array(
            expressions=args, value_constructor=len(args) == 1 and isinstance(args[0], exp.Query)
        ),
        "MAKE_DATE": exp.DateFromParts.from_arg_list,
        "MAKE_TIME": exp.TimeFromParts.from_arg_list,
        "MAKE_TIMESTAMP": _build_make_timestamp,
        "PRINTF": exp.Format.from_arg_list,
        "QUANTILE_CONT": exp.PercentileCont.from_arg_list,
        "QUANTILE_DISC": exp.PercentileDisc.from_arg_list,
        "RANGE": _build_generate_series(end_exclusive=True),
        "REGEXP_EXTRACT": build_regexp_extract(exp.RegexpExtract),
        "REGEXP_EXTRACT_ALL": build_regexp_extract(exp.RegexpExtractAll),
        "REGEXP_MATCHES": exp.RegexpLike.from_arg_list,
        "REGEXP_REPLACE": lambda args: exp.RegexpReplace(
            this=seq_get(args, 0),
            expression=seq_get(args, 1),
            replacement=seq_get(args, 2),
            modifiers=seq_get(args, 3),
            single_replace=True,
        ),
        "SHA256": lambda args: exp.SHA2(this=seq_get(args, 0), length=exp.Literal.number(256)),
        "STRFTIME": build_formatted_time(exp.TimeToStr),
        "STRING_SPLIT": exp.Split.from_arg_list,
        "STRING_SPLIT_REGEX": exp.RegexpSplit.from_arg_list,
        "STRING_TO_ARRAY": exp.Split.from_arg_list,
        "STRPTIME": build_formatted_time(exp.StrToTime),
        "STRUCT_PACK": exp.Struct.from_arg_list,
        "STR_SPLIT": exp.Split.from_arg_list,
        "STR_SPLIT_REGEX": exp.RegexpSplit.from_arg_list,
        "TODAY": exp.CurrentDate.from_arg_list,
        "TIME_BUCKET": exp.DateBin.from_arg_list,
        "TO_TIMESTAMP": exp.UnixToTime.from_arg_list,
        "UNNEST": exp.Explode.from_arg_list,
        "VERSION": exp.CurrentVersion.from_arg_list,
        "XOR": binary_from_function(exp.BitwiseXor),
    }

    FUNCTION_PARSERS = {
        **{k: v for k, v in parser.Parser.FUNCTION_PARSERS.items() if k != "DECODE"},
        **dict.fromkeys(
            ("GROUP_CONCAT", "LISTAGG", "STRINGAGG"), lambda self: self._parse_string_agg()
        ),
        **parser.parse_distinct_arg_functions("ARG_MAX_NULL", "ARG_MIN_NULL"),
        "APPROX_QUANTILE": lambda self: self._parse_distinct_arg_function(exp.ApproxQuantile),
        "MAX": lambda self: self._parse_min_max(exp.Max),
        "MIN": lambda self: self._parse_min_max(exp.Min),
        "QUANTILE": lambda self: self._parse_distinct_arg_function(exp.Quantile),
        "QUANTILE_CONT": lambda self: self._parse_distinct_arg_function(exp.PercentileCont),
        "QUANTILE_DISC": lambda self: self._parse_distinct_arg_function(exp.PercentileDisc),
    }

    NO_PAREN_FUNCTION_PARSERS = {
        **parser.Parser.NO_PAREN_FUNCTION_PARSERS,
        "MAP": lambda self: self._parse_map(),
        "@": lambda self: exp.Abs(this=self._parse_bitwise()),
    }

    PLACEHOLDER_PARSERS = {
        **parser.Parser.PLACEHOLDER_PARSERS,
        TokenType.PARAMETER: lambda self: (
            self.expression(
                exp.Placeholder(
                    this=self._identifier_expression(quoted=True)
                    if self._prev.token_type == TokenType.IDENTIFIER
                    else self._prev.text
                )
            )
            if self._match(TokenType.NUMBER) or self._match_set(self.ID_VAR_TOKENS)
            else None
        ),
    }

    TYPE_CONVERTERS = {
        # https://duckdb.org/docs/sql/data_types/numeric
        exp.DType.DECIMAL: build_default_decimal_type(precision=18, scale=3),
        # https://duckdb.org/docs/sql/data_types/text
        exp.DType.TEXT: _convert_text_type,
    }

    STATEMENT_PARSERS = {
        **parser.Parser.STATEMENT_PARSERS,
        TokenType.ATTACH: lambda self: self._parse_attach_detach(),
        TokenType.CONNECT: lambda self: self.expression(
            exp.ConnectTo(this=self._parse_string() or self._parse_id_var())
        ),
        TokenType.DETACH: lambda self: self._parse_attach_detach(is_attach=False),
        TokenType.DISCONNECT: lambda self: self.expression(exp.Disconnect()),
        TokenType.FORCE: lambda self: self._parse_force(),
        TokenType.INSTALL: lambda self: self._parse_install(),
        TokenType.SHOW: lambda self: self._parse_show(),
    }

    SET_PARSERS = {
        **parser.Parser.SET_PARSERS,
        "VARIABLE": lambda self: self._parse_set_item_assignment("VARIABLE"),
    }

    SHOW_TRIE = new_trie(key.split(" ") for key in SHOW_PARSERS)
    SET_TRIE = new_trie(key.split(" ") for key in SET_PARSERS)

    def _parse_min_max(self, func: type[exp.Min] | type[exp.Max]) -> exp.Min | exp.Max:
        expression = self._parse_distinct_arg_function(func)
        if len(expression.expressions) > 1:
            self.raise_error(f"Expected at most 2 arguments for {func.__name__}")
        expression.set("count", seq_get(expression.expressions, 0))
        expression.set("expressions", None)
        return expression

    def _parse_tilde(self, this: exp.Expr | None) -> exp.Expr | None:
        # ~ and !~ match anywhere in the string since DuckDB 2.0, and the whole string before it
        # https://duckdb.org/docs/2.0/sql/functions/pattern_matching
        if self.dialect.version >= (2, 0):
            return _parse_regexp_like(self, this)
        return _parse_regexp_full_match(self, this)

    def _parse_trigger_execute(self) -> exp.Expr | None:
        body = self._try_parse(self._parse_statement)
        return body if not self._curr else None

    def _parse_property(self) -> exp.Expr | list[exp.Expr] | None:
        if self._curr.text.upper() == "DEFER_BINDING" and self._match_set(
            (TokenType.VAR, TokenType.IDENTIFIER)
        ):
            if not self._match(TokenType.EQ):
                return self.expression(exp.DeferBindingProperty())
            value = self._parse_bitwise()
            if value is None:
                self.raise_error("Expected a value after DEFER_BINDING =")
            return self.expression(exp.DeferBindingProperty(this=value))
        return super()._parse_property()

    def _parse_function_properties(self) -> exp.Properties | None:
        if self._match(TokenType.TABLE):
            return exp.Properties(
                expressions=[
                    exp.ReturnsProperty(
                        this=exp.Schema(this=exp.var("TABLE")),
                        is_table=True,
                    ),
                ]
            )
        return super()._parse_function_properties()

    def _parse_lambda(self, alias: bool = False) -> exp.Expr | None:
        index = self._index
        if not self._match_text_seq("LAMBDA"):
            return super()._parse_lambda(alias=alias)

        expressions = self._parse_csv(self._parse_lambda_arg)
        if not self._match(TokenType.COLON):
            self._retreat(index)
            return None

        this = self._replace_lambda(self._parse_assignment(), expressions)
        return self.expression(exp.Lambda(this=this, expressions=expressions))

    def _parse_expression(self) -> exp.Expr | None:
        # DuckDB supports prefix aliases, e.g. foo: 1
        if self._next.token_type == TokenType.COLON:
            alias = self._parse_id_var(tokens=self.ALIAS_TOKENS)
            self._match(TokenType.COLON)
            comments = self._prev_comments

            this = self._parse_assignment()
            if isinstance(this, exp.Expr):
                # Moves the comment next to the alias in `alias: expr /* comment */`
                comments += this.pop_comments() or []

            return self.expression(exp.Alias(this=this, alias=alias), comments=comments)

        return super()._parse_expression()

    def _parse_table(
        self,
        schema: bool = False,
        joins: bool = False,
        alias_tokens: Collection[TokenType] | None = None,
        parse_bracket: bool = False,
        is_db_reference: bool = False,
        parse_partition: bool = False,
        consume_pipe: bool = False,
    ) -> exp.Expr | None:
        # DuckDB supports prefix aliases, e.g. FROM foo: bar
        if self._next.token_type == TokenType.COLON:
            alias = self._parse_table_alias(alias_tokens=alias_tokens or self.TABLE_ALIAS_TOKENS)
            self._match(TokenType.COLON)
            comments = self._prev_comments
        else:
            alias = None
            comments = []

        table = super()._parse_table(
            schema=schema,
            joins=joins,
            alias_tokens=alias_tokens,
            parse_bracket=parse_bracket,
            is_db_reference=is_db_reference,
            parse_partition=parse_partition,
        )
        if isinstance(table, exp.Expr) and isinstance(alias, exp.TableAlias):
            # Moves the comment next to the alias in `alias: table /* comment */`
            comments += table.pop_comments() or []
            alias.comments = alias.pop_comments() + comments
            table.set("alias", alias)

        return table

    def _parse_table_alias(
        self, alias_tokens: Collection[TokenType] | None = None
    ) -> exp.TableAlias | None:
        if (
            self._match_text_seq("NEAREST", advance=False)
            and self._next.token_type == TokenType.NUMBER
        ) or self._match_text_seq("APPROX", "NEAREST", advance=False):
            return None

        return super()._parse_table_alias(alias_tokens=alias_tokens)

    def _parse_join(
        self,
        skip_join_token: bool = False,
        parse_bracket: bool = False,
        alias_tokens: Collection[TokenType] | None = None,
    ) -> exp.Join | None:
        join_type = None
        if self._match_text_seq("JOIN", "BY", "(", "TYPE"):
            join_type = self._parse_var(any_token=True)
            self._match_r_paren()
            skip_join_token = True

        join = super()._parse_join(
            skip_join_token=skip_join_token,
            parse_bracket=parse_bracket,
            alias_tokens=alias_tokens,
        )
        if not join:
            return join

        if join_type:
            parts = join_type.name.upper().removesuffix("_JOIN").split("_")
            if parts[0] in ("LEFT", "RIGHT", "FULL"):
                join.set("side", parts.pop(0))
            join.set("kind", " ".join(parts) or None)

        approximate = self._match_text_seq("APPROX", "NEAREST")
        if approximate or self._match_text_seq("NEAREST"):
            if join.kind == "CROSS":
                join.set("kind", None)
            count = self._parse_number()

            if not self._match_text_seq("BY"):
                self.raise_error("Expected BY after NEAREST count")
            if not self._match_texts(("DISTANCE", "SIMILARITY")):
                self.raise_error("Expected DISTANCE or SIMILARITY after BY")

            similarity = self._prev.text.upper() == "SIMILARITY"
            join.set(
                "nearest",
                self.expression(
                    exp.Nearest(
                        this=self._parse_disjunction(),
                        count=count,
                        approximate=approximate,
                        similarity=similarity,
                    )
                ),
            )

        return join

    def _parse_table_sample(self, as_modifier: bool = False) -> exp.TableSample | None:
        # https://duckdb.org/docs/sql/samples.html
        sample = super()._parse_table_sample(as_modifier=as_modifier)
        if sample and not sample.args.get("method"):
            if sample.args.get("size"):
                sample.set("method", exp.var("RESERVOIR"))
            else:
                sample.set("method", exp.var("SYSTEM"))

        return sample

    def _parse_bracket_key_value(
        self, is_map: bool = False, is_subscript: bool = False
    ) -> exp.Expr | None:
        if is_subscript and self._match(TokenType.COLON, advance=False):
            return self._parse_slice(None)
        return super()._parse_bracket_key_value(is_map=is_map, is_subscript=is_subscript)

    def _parse_bracket(self, this: exp.Expr | None = None) -> exp.Expr | None:
        bracket = super()._parse_bracket(this)

        if self.dialect.version < (1, 2) and isinstance(bracket, exp.Bracket):
            # https://duckdb.org/2025/02/05/announcing-duckdb-120.html#breaking-changes
            bracket.set("returns_list_for_maps", True)

        return bracket

    def _parse_map(self) -> exp.ToMap | exp.Map:
        if self._match(TokenType.L_BRACE, advance=False):
            return self.expression(exp.ToMap(this=self._parse_bracket()))

        args = self._parse_wrapped_csv(self._parse_assignment)
        return self.expression(exp.Map(keys=seq_get(args, 0), values=seq_get(args, 1)))

    def _parse_struct_types(self, type_required: bool = False) -> exp.Expr | None:
        return self._parse_field_def()

    def _pivot_column_names(self, aggregations: list[exp.Expr]) -> list[str]:
        if len(aggregations) == 1:
            return super()._pivot_column_names(aggregations)
        return pivot_column_names(aggregations, dialect="duckdb")

    def _parse_attach_detach(self, is_attach: bool = True) -> exp.Attach | exp.Detach:
        def _parse_attach_option() -> exp.AttachOption:
            return self.expression(
                exp.AttachOption(
                    this=self._parse_var(any_token=True),
                    expression=self._parse_field(any_token=True),
                )
            )

        self._match(TokenType.DATABASE)
        exists = self._parse_exists(not_=is_attach)
        this = self._parse_alias(self._parse_primary_or_var(), explicit=True)

        if self._match(TokenType.L_PAREN, advance=False):
            expressions = self._parse_wrapped_csv(_parse_attach_option)
        else:
            expressions = None

        return (
            self.expression(exp.Attach(this=this, exists=exists, expressions=expressions))
            if is_attach
            else self.expression(exp.Detach(this=this, exists=exists))
        )

    def _parse_show_duckdb(self, this: str) -> exp.Show:
        from_ = self._parse_table(schema=True) if self._match(TokenType.FROM) else None
        return self.expression(exp.Show(this=this, from_=from_))

    def _parse_force(self) -> exp.Install | exp.Command:
        # FORCE can only be followed by INSTALL or CHECKPOINT
        # In the case of CHECKPOINT, we fallback
        if not self._match(TokenType.INSTALL):
            return self._parse_as_command(self._prev)

        return self._parse_install(force=True)

    def _parse_install(self, force: bool = False) -> exp.Install:
        return self.expression(
            exp.Install(
                this=self._parse_id_var(),
                from_=self._parse_var_or_string() if self._match(TokenType.FROM) else None,
                force=force,
            )
        )

    def _parse_primary(self) -> exp.Expr | None:
        if self._match_pair(TokenType.HASH, TokenType.NUMBER):
            return exp.PositionalColumn(this=exp.Literal.number(self._prev.text))

        return super()._parse_primary()

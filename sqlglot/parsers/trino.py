from __future__ import annotations

import re
import typing as t

from sqlglot import exp, parser
from sqlglot.helper import ensure_list
from sqlglot.parsers.presto import PrestoParser, _build_approx_percentile
from sqlglot.tokens import TokenType

FRACTIONAL_SECONDS_RE = re.compile(r":\d+\.(\d+)")


class TrinoParser(PrestoParser):
    STRING_AGG_DEFAULT_SEPARATOR = ""
    SUPPORTS_GROUP_BY_AUTO = True

    STATEMENT_PARSERS = {
        **PrestoParser.STATEMENT_PARSERS,
        TokenType.EXECUTE: lambda self: self._parse_execute(),
    }

    TYPE_LITERAL_PARSERS: t.ClassVar = {
        **PrestoParser.TYPE_LITERAL_PARSERS,
        exp.DType.DECIMAL: lambda self, this, to: self._parse_decimal_literal(this, to),
        **dict.fromkeys(
            (
                exp.DType.TIMESTAMP,
                exp.DType.TIMESTAMPTZ,
                exp.DType.TIME,
                exp.DType.TIMETZ,
            ),
            lambda self, this, to: self._parse_temporal_literal(this, to),
        ),
    }
    NO_PAREN_FUNCTIONS = {
        **PrestoParser.NO_PAREN_FUNCTIONS,
        TokenType.CURRENT_CATALOG: exp.CurrentCatalog,
        TokenType.CURRENT_SCHEMA: exp.CurrentSchema,
    }

    NO_PAREN_FUNCTION_PARSERS = {
        **PrestoParser.NO_PAREN_FUNCTION_PARSERS,
        "CURRENT_PATH": lambda self: self.expression(exp.CurrentPath()),
    }

    FUNCTIONS = {
        **PrestoParser.FUNCTIONS,
        "APPROX_PERCENTILE": lambda args: (
            exp.ApproxQuantile(this=args[0], weight=args[1], quantile=args[2])
            if len(args) == 3
            else _build_approx_percentile(args)
        ),
        "VERSION": exp.CurrentVersion.from_arg_list,
    }

    FUNCTION_PARSERS = {
        **PrestoParser.FUNCTION_PARSERS,
        "TRIM": lambda self: self._parse_trim(),
        "JSON_QUERY": lambda self: self._parse_json_query(),
        "JSON_VALUE": lambda self: self._parse_json_value(),
        "LISTAGG": lambda self: self._parse_string_agg(),
    }

    JSON_QUERY_OPTIONS: t.ClassVar[parser.OPTIONS_TYPE] = {
        **dict.fromkeys(
            ("WITH", "WITHOUT"),
            (
                ("WRAPPER"),
                ("ARRAY", "WRAPPER"),
                ("CONDITIONAL", "WRAPPER"),
                ("CONDITIONAL", "ARRAY", "WRAPPED"),
                ("UNCONDITIONAL", "WRAPPER"),
                ("UNCONDITIONAL", "ARRAY", "WRAPPER"),
            ),
        ),
    }

    def _parse_execute(self) -> exp.Execute:
        immediate = self._match_text_seq("IMMEDIATE", advance=False) and self._next.token_type in (
            TokenType.STRING,
            TokenType.UNICODE_STRING,
        )
        if immediate:
            self._advance()

        execute = (
            exp.ExecuteImmediate(this=self._parse_string())
            if immediate
            else exp.Execute(this=self._parse_id_var(any_token=False))
        )

        def parse_argument() -> exp.Expr | None:
            argument = self._parse_disjunction()
            if argument is None:
                self.raise_error("Expected an expression in EXECUTE USING")
            return argument

        if self._match(TokenType.USING):
            execute.set("expressions", self._parse_csv(parse_argument))

        return self.expression(execute)

    def _parse_json_query_quote(self) -> exp.JSONExtractQuote | None:
        if not (self._match_text_seq("KEEP", "QUOTES") or self._match_text_seq("OMIT", "QUOTES")):
            return None

        return self.expression(
            exp.JSONExtractQuote(
                option=self._tokens[self._index - 2].text.upper(),
                scalar=self._match_text_seq("ON", "SCALAR", "STRING"),
            )
        )

    def _parse_json_query(self) -> exp.JSONExtract:
        return self.expression(
            exp.JSONExtract(
                this=self._parse_bitwise(),
                expression=self._match(TokenType.COMMA) and self._parse_bitwise(),
                option=self._parse_var_from_options(self.JSON_QUERY_OPTIONS, raise_unmatched=False),
                json_query=True,
                quote=self._parse_json_query_quote(),
                on_condition=self._parse_on_condition(),
            )
        )

    def _parse_cte(self) -> exp.CTE | exp.FunctionSpecification | None:
        # A `WITH` clause entry that starts with `FUNCTION <name>` is an inline SQL UDF
        # specification (https://trino.io/docs/current/udf/sql.html), as opposed to a
        # CTE that happens to be named "function", e.g. `WITH function AS (SELECT 1)`
        if (
            self._match(TokenType.FUNCTION, advance=False)
            and self._next
            and self._next.token_type in self.ID_VAR_TOKENS
        ):
            self._advance()
            return self._parse_function_specification()

        return super()._parse_cte()

    def _parse_function_specification(self) -> exp.FunctionSpecification:
        this = self._parse_user_defined_function(kind=TokenType.FUNCTION)

        # Collected separately (rather than one _parse_properties() call) so the
        # generator can place `WITH (...)` in its own bracketed clause at the end,
        # instead of it blending into the bare characteristics list.
        characteristics = []
        properties = []

        while True:
            if self._match(TokenType.WITH):
                properties.extend(self._parse_wrapped_csv(self._parse_key_value_property))
                continue

            characteristic = self._parse_property()
            if not characteristic:
                break

            characteristics.extend(ensure_list(characteristic))

        return self.expression(
            exp.FunctionSpecification(
                this=this,
                characteristics=self.expression(exp.Properties(expressions=characteristics))
                if characteristics
                else None,
                properties=self.expression(exp.Properties(expressions=properties))
                if properties
                else None,
                expression=self._parse_routine_statement(),
            )
        )

    def _parse_routine_statements(self, *terminators: str) -> list[exp.Expr]:
        # Unlike _parse_block(), stops on any of `terminators` even when tokens
        # follow (Trino's own END is always followed by the enclosing query, left
        # for the caller), matching them as text rather than just TokenType.END, so
        # this same chunk-continuation loop also serves IF/ELSEIF/ELSE.
        statements: list[exp.Expr] = []

        while not self._match_texts(terminators):
            if not self._curr:
                if self._chunk_index >= len(self._chunks):
                    self.raise_error("Unexpected end of routine body")
                    break

                self._advance_chunk()
            elif not self._match(TokenType.SEMICOLON):
                statement = self._parse_routine_statement()
                if not statement:
                    break

                statements.append(statement)

        return statements

    def _parse_routine_block(self) -> exp.Block:
        self._match(TokenType.BEGIN)
        statements = self._parse_routine_statements("END")
        statements.append(exp.EndStatement())

        return self.expression(exp.Block(expressions=statements, begin=True))

    def _parse_routine_if(self) -> exp.IfBlock:
        # https://trino.io/docs/current/udf/sql/if.html
        # ELSEIF chains nest into `false` rather than a flat list, reusing the
        # existing binary IfBlock instead of a new N-way expression; each loop
        # iteration links the next branch into the previous one's `false` slot.
        def parse_branch() -> exp.IfBlock:
            condition = self._parse_disjunction()
            self._match_text_seq("THEN")
            true = self.expression(
                exp.Block(expressions=self._parse_routine_statements("ELSEIF", "ELSE", "END"))
            )
            return self.expression(exp.IfBlock(this=condition, true=true))

        this = tail = parse_branch()
        while self._prev.text.upper() == "ELSEIF":
            node = parse_branch()
            tail.set("false", node)
            tail = node

        if self._prev.text.upper() == "ELSE":
            tail.set(
                "false",
                self.expression(exp.Block(expressions=self._parse_routine_statements("END"))),
            )

        self._match_text_seq("IF")
        return this

    def _parse_routine_case(self) -> exp.CaseStatement:
        # https://trino.io/docs/current/udf/sql/case.html
        this = self._parse_disjunction()

        def parse_branch() -> exp.If:
            condition = self._parse_disjunction()
            self._match_text_seq("THEN")
            true = self.expression(
                exp.Block(expressions=self._parse_routine_statements("WHEN", "ELSE", "END"))
            )
            return self.expression(exp.If(this=condition, true=true))

        ifs = []
        self._match_text_seq("WHEN")
        while self._prev.text.upper() == "WHEN":
            ifs.append(parse_branch())

        default = None
        if self._prev.text.upper() == "ELSE":
            default = self.expression(exp.Block(expressions=self._parse_routine_statements("END")))

        self._match_text_seq("CASE")
        return self.expression(exp.CaseStatement(this=this, ifs=ifs, default=default))

    def _parse_routine_while(self, label: exp.Expr | None = None) -> exp.WhileBlock:
        # https://trino.io/docs/current/udf/sql/while.html
        condition = self._parse_disjunction()
        self._match_text_seq("DO")
        body = self.expression(exp.Block(expressions=self._parse_routine_statements("END")))
        self._match_text_seq("WHILE")
        return self.expression(exp.WhileBlock(this=condition, body=body, label=label))

    def _parse_routine_loop(self, label: exp.Expr | None = None) -> exp.LoopBlock:
        # https://trino.io/docs/current/udf/sql/loop.html
        body = self.expression(exp.Block(expressions=self._parse_routine_statements("END")))
        self._match_text_seq("LOOP")
        return self.expression(exp.LoopBlock(body=body, label=label))

    def _parse_routine_repeat(self, label: exp.Expr | None = None) -> exp.RepeatBlock:
        # https://trino.io/docs/current/udf/sql/repeat.html - unlike WHILE/LOOP,
        # the body is evaluated at least once, with UNTIL <condition> tested after
        body = self.expression(exp.Block(expressions=self._parse_routine_statements("UNTIL")))
        until = self._parse_disjunction()
        self._match_text_seq("END", "REPEAT")
        return self.expression(exp.RepeatBlock(body=body, until=until, label=label))

    def _parse_routine_statement(self) -> exp.Expr | None:
        # An optional `label :` can precede WHILE, LOOP, or REPEAT to name the block for ITERATE/LEAVE.
        # Any non-reserved keyword (SET, IF, ITERATE etc) is a valid label name, so the colon lookahead
        # has to run first, before the statement keywords are matched.
        label = None
        if self._next and self._next.token_type == TokenType.COLON:
            label = self._parse_id_var()
            self._match(TokenType.COLON)

        if self._match(TokenType.BEGIN, advance=False):
            return self._parse_routine_block()

        if self._match_text_seq("RETURN"):
            return self.expression(exp.Return(this=self._parse_disjunction()))

        if self._match_text_seq("IF"):
            return self._parse_routine_if()

        if self._match_text_seq("CASE"):
            return self._parse_routine_case()

        if self._match(TokenType.DECLARE):
            return self._parse_declare()

        if self._match(TokenType.SET):
            return self._parse_set()

        if self._match_text_seq("ITERATE"):
            return self.expression(exp.Iterate(this=self._parse_id_var()))

        if self._match_text_seq("LEAVE"):
            return self.expression(exp.Leave(this=self._parse_id_var()))

        if self._match_text_seq("WHILE"):
            return self._parse_routine_while(label=label)

        if self._match_text_seq("LOOP"):
            return self._parse_routine_loop(label=label)

        if self._match_text_seq("REPEAT"):
            return self._parse_routine_repeat(label=label)

        self.raise_error("Expected routine statement")
        return None

    def _parse_decimal_literal(self, this: exp.Literal, data_type: exp.DataType) -> exp.Cast:
        if not data_type.expressions and this.is_string:
            value = this.name
            if "_" in value:
                # Trino accepts digit separators in literals but not in VARCHAR casts.
                value = re.sub(r"(?<=\d)_(?=\d)", "", value)
                this.set("this", value)

            integer, _, fraction = value.partition(".")
            scale = len(fraction)
            precision = max(1, len(integer.lstrip("+-0")) + scale)
            data_type.set(
                "expressions",
                [exp.DataTypeParam(this=exp.Literal.number(param)) for param in (precision, scale)],
            )

        return self.expression(exp.Cast(this=this, to=data_type))

    def _parse_temporal_literal(self, this: exp.Literal, data_type: exp.DataType) -> exp.Cast:
        if not data_type.expressions:
            match = FRACTIONAL_SECONDS_RE.search(this.name)
            data_type.set(
                "expressions",
                [exp.DataTypeParam(this=exp.Literal.number(len(match.group(1)) if match else 0))],
            )

        return self.expression(exp.Cast(this=this, to=data_type))

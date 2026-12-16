from __future__ import annotations

import typing as t
from collections import Counter

from sqlglot import exp, parser
from sqlglot.errors import ParseError
from sqlglot.helper import seq_get
from sqlglot.parser import build_date_from_parts
from sqlglot.tokens import TokenType

if t.TYPE_CHECKING:
    from sqlglot.schema import Schema

T = t.TypeVar("T")


def _is_null(expression: exp.Expr | None) -> exp.Is:
    # IS binds tighter than conditions, which are wrapped.
    if isinstance(expression, (exp.Predicate, exp.Connector, exp.Not)):
        expression = exp.paren(expression, copy=False)
    return exp.Is(this=expression, expression=exp.null())


def _build_date(args: list) -> exp.DateFromParts:
    # DAX adds 1900 to years before 1900, e.g. DATE(99, 1, 1) is in 1999.
    year = seq_get(args, 0)
    if year is not None and year.is_int and 0 <= year.to_py() < 1900:
        args = [exp.Literal.number(year.to_py() + 1900), *args[1:]]
    return build_date_from_parts(args)


def _build_extreme(args: list, aggregation: type[exp.Func], scalar: type[exp.Func]) -> exp.Expr:
    # MAX and MIN of a column aggregate it; of several values, they compare them, ignoring BLANK.
    if len(args) < 2:
        return aggregation(this=seq_get(args, 0))
    return scalar(this=args[0], expressions=args[1:], ignore_nulls=True)


def _build_divide(args: list) -> exp.Expr:
    # DIVIDE is blank, or its third argument, when the divisor is 0.
    divide = exp.SafeDivide(this=seq_get(args, 0), expression=seq_get(args, 1))
    return exp.Coalesce(this=divide, expressions=args[2:3]) if len(args) > 2 else divide


def _concat(this: exp.Expr, expression: exp.Expr) -> exp.Concat:
    # & concatenates strings, to which BLANK is empty.
    head = this.expressions if isinstance(this, exp.Concat) else [this]
    return exp.Concat(expressions=[*head, expression], safe=True, coalesce=True)


class DAXParser(parser.Parser):
    CONJUNCTION = {
        **parser.Parser.CONJUNCTION,
        TokenType.DAMP: exp.And,
    }

    DISJUNCTION = {
        **parser.Parser.DISJUNCTION,
        TokenType.DPIPE: exp.Or,
    }

    # Table functions, e.g. FILTER and VALUES, are parsed as calls and translated from their arguments.
    FUNC_TOKENS = {*parser.Parser.FUNC_TOKENS, TokenType.DISTINCT, TokenType.VALUES}

    BITWISE = {**parser.Parser.BITWISE, TokenType.AMP: _concat}

    # mypyc doesn't allow FUNCTIONS.pop("FILTER") in a class body.
    FUNCTIONS = {
        **{name: f for name, f in parser.Parser.FUNCTIONS.items() if name != "FILTER"},
        "AVERAGE": exp.Avg.from_arg_list,
        "BLANK": lambda args: exp.null(),
        "COUNTA": exp.Count.from_arg_list,
        "DATE": _build_date,
        "DISTINCTCOUNT": lambda args: exp.Count(this=exp.Distinct(expressions=args)),
        "DIVIDE": _build_divide,
        "ISBLANK": lambda args: _is_null(seq_get(args, 0)),
        "MAX": lambda args: _build_extreme(args, exp.Max, exp.Greatest),
        "MIN": lambda args: _build_extreme(args, exp.Min, exp.Least),
    }

    # DAX writes TRUE, FALSE, AND and OR as functions too, e.g. TRUE() and AND(a, b)
    PRIMARY_PARSERS = {
        **parser.Parser.PRIMARY_PARSERS,
        TokenType.TRUE: lambda self, _: self._parse_truth_value(True),
        TokenType.FALSE: lambda self, _: self._parse_truth_value(False),
    }

    UNARY_PARSERS = {
        **parser.Parser.UNARY_PARSERS,
        TokenType.AND: lambda self: exp.and_(
            *self._parse_wrapped_csv(self._parse_disjunction), copy=False
        ),
        TokenType.OR: lambda self: exp.or_(
            *self._parse_wrapped_csv(self._parse_disjunction), copy=False
        ),
    }

    def _parse_batch_statements(
        self,
        parse_method: t.Callable[[parser.Parser], exp.Expr | None],
        sep_first_statement: bool = True,
    ) -> list[exp.Expr | None]:
        # A query's EVALUATEs aren't separated by semicolons: each is a statement, and they share its
        # DEFINE. Anything else, e.g. a column for exp.to_column, is parsed as usual.
        first = self._chunks[0][0] if self._chunks and self._chunks[0] else None
        if first is None or first.text.upper() not in ("DEFINE", "EVALUATE"):
            return super()._parse_batch_statements(parse_method, sep_first_statement)

        statements: list[exp.Expr | None] = []
        while self._chunk_index < len(self._chunks):
            self._advance_chunk()
            if not self._curr:
                statements.append(None)
                continue
            variables = self._parse_define()
            statements.append(self._parse_evaluate(variables))
            while self._match_text_seq("EVALUATE", advance=False):
                statements.append(self._parse_evaluate(variables))
            if self._index < self._tokens_size:
                self.raise_error("Invalid expression / Unexpected token")
            self.check_errors()
        return statements

    def _parse_define(self) -> dict[str, tuple[exp.Expr, exp.Expr]]:
        # The query's variables by upper-cased name, as DAX names are case-insensitive
        variables = {}
        if self._match_text_seq("DEFINE"):
            while self._match_text_seq("VAR"):
                name = self._parse_id_var(any_token=False)
                if (
                    not name
                    or not self._match(TokenType.EQ)
                    or not (value := self._parse_disjunction())
                ):
                    self.raise_error("Expecting VAR name = expression")
                    break
                variables[name.name.upper()] = (name, value)
        return variables

    def _parse_evaluate(self, variables: dict[str, tuple[exp.Expr, exp.Expr]]) -> exp.Expr | None:
        if not self._match_text_seq("EVALUATE"):
            self.raise_error("Expecting EVALUATE")
            return None

        token = self._prev
        query = self._parse_disjunction()
        order = self._parse_csv(self._parse_ordered) if self._match(TokenType.ORDER_BY) else []
        if not query:
            self.raise_error("Expecting a table expression")
            return None

        try:
            return _Translator(variables, self.schema).evaluate(query, order)
        except ParseError as e:
            self.raise_error(str(e), token)
            return None

    def _parse_lambda(self, alias: bool = False) -> exp.Expr | None:
        # DAX has no DISTINCT or ALL argument modifiers: DISTINCT(...) and ALL(...) are calls.
        if self._match_set((TokenType.DISTINCT, TokenType.ALL), advance=False):
            return self._parse_disjunction()
        return super()._parse_lambda(alias=alias)

    def _parse_truth_value(self, value: bool) -> exp.Boolean:
        self._match_pair(TokenType.L_PAREN, TokenType.R_PAREN)
        return self.expression(exp.Boolean(this=value))

    def _parse_in(self, this: exp.Expr | None, alias: bool = False) -> exp.In:
        if self._match(TokenType.L_BRACE):
            values = self._parse_csv(self._parse_bitwise)
            if not self._match(TokenType.R_BRACE):
                self.raise_error("Expecting }")
            return self.expression(exp.In(this=this, expressions=values))
        return super()._parse_in(this, alias=alias)

    def _parse_column(self) -> exp.Expr | None:
        this = super()._parse_column()

        # Combine adjacent identifiers into a column reference: Table[Column]
        if isinstance(this, exp.Column) and (column := self._parse_identifier()):
            this = self.expression(exp.Column(this=column, table=this.this))

        return this


def _reference(column: exp.Column) -> str | None:
    # A bare, unquoted name, e.g. __DS0Core, can name a variable: this is its upper-cased name.
    if column.table or column.this.quoted:
        return None
    return column.name.upper()


def _key(column: exp.Column) -> tuple[str, str]:
    return column.table.lower(), column.name.lower()


def _shared(a: str, a_column: exp.Column, b: str, b_column: exp.Column) -> bool:
    # Columns are shared if they hold the same model column, or are the same computed column under
    # the same name.
    if a_column.table:
        return _key(a_column) == _key(b_column)
    return a_column is b_column and a.lower() == b.lower()


def _is_measure(schema: Schema, column: exp.Column) -> bool:
    # A table's reference to none of its columns is to a measure, if the schema has the table.
    table = exp.Table(this=column.args["table"].copy())
    return bool(schema.column_names(table)) and not schema.has_column(table, column.this)


def _is_call(node: exp.Expr, name: str) -> bool:
    return isinstance(node, exp.Anonymous) and node.name.upper() == name


def _outer(expression: exp.Expr) -> t.Iterator[exp.Expr]:
    return expression.walk(prune=lambda node: isinstance(node, exp.Subquery))


def _is_calculate(node: exp.Expr) -> bool:
    # CALCULATE without filters computes its expression in the context it's in.
    return _is_call(node, "CALCULATE") and len(node.expressions) == 1


def _enclosed(node: exp.Expr) -> bool:
    return node.find_ancestor(exp.Subquery, exp.AggFunc) is not None


def _aggregations(expression: exp.Expr) -> list[exp.Expr]:
    nodes = expression.walk(prune=lambda n: isinstance(n, (exp.Subquery, exp.AggFunc)))
    return [n for n in nodes if isinstance(n, exp.AggFunc)]


def _aggregation_key(node: exp.Expr) -> tuple[str, str]:
    return _key(node.this) if isinstance(node, exp.Agg) else ("", node.sql())


def _plain(table: _Table) -> bool:
    # Reads its source's rows as they are, or joined with their measures, so its WHERE and
    # projection can still change.
    query = table.query
    return (
        all(isinstance(s, (exp.Column, exp.Star)) for s in query.selects)
        and not any(query.args.get(arg) for arg in ("group", "having", "limit", "order"))
        and (table.qualifier is not None or not query.args.get("joins"))
    )


def _grouped(table: _Table) -> bool:
    # Its rows are the model's groups, e.g. SUMMARIZECOLUMNS', which HAVING filters.
    query = table.query
    return (
        table.model
        and bool(query.args.get("group") or query.args.get("having"))
        and not query.args.get("limit")
    )


class _Table:
    """A table expression's SELECT, with its output names' DAX columns (None if unknown) and, if it
    doesn't read the model directly, the model table its rows were read from (its context)."""

    def __init__(
        self,
        query: exp.Select,
        columns: dict[str, exp.Column] | None,
        model: bool,
        schema: Schema | None = None,
        context: _Table | None = None,
        qualifier: exp.Identifier | None = None,
    ):
        self.query = query
        self.columns = columns
        self.model = model
        self.schema = schema
        self.context = context
        self.qualifier = qualifier

    @property
    def is_filter(self) -> bool:
        # A filter table, e.g. TREATAS's, is the SELECT of the model's rows it keeps: its WHERE.
        return self.model and bool(self.query.args.get("from_")) and _plain(self)

    def source(self) -> _Table | None:
        return self if self.model else self.context

    def subquery(self) -> _Table:
        query = exp.select("*").from_(self.query.subquery("_q_0", copy=False), copy=False)
        return _Table(query, self.columns, model=False, context=self.source())

    def projectable(self) -> _Table:
        if _plain(self) and not self.query.args.get("distinct"):
            return self
        return self.subquery()

    def select(self, columns: t.Sequence[tuple[exp.Column, exp.Expr]]) -> _Table:
        selects, names = _named_columns(columns)
        query = self.query.select(*selects, append=False, copy=False)
        return _Table(query, names, self.model, context=self.context)

    def _resolve(self, columns: dict[str, exp.Column], column: exp.Column) -> str | None:
        key = _key(column)
        name = None if column.table else next((n for n in columns if n.lower() == key[1]), None)
        return name or next((n for n, c in columns.items() if _key(c) == key), None)

    def lineage(self, column: exp.Column) -> exp.Column | None:
        if self.columns is None:
            return column if self.model and column.table else None
        name = self._resolve(self.columns, column)
        return None if name is None else self.columns[name]

    def scope(self, expression: exp.Expr, measures: bool = False, copy: bool = True) -> exp.Expr:
        # Resolves column references against the table's columns. Where measures can be computed, a
        # reference to none of them is a measure, e.g. [Revenue], and an aggregation that CALCULATE
        # doesn't compute in a row's context is the total.
        def computed(value: exp.Expr) -> exp.Expr:
            # A row's model columns filter it; without them, it's the total.
            if any(c.table for c in (self.columns or {}).values()):
                return value
            return _total(value, self.source())

        def resolve(node: exp.Expr) -> exp.Expr:
            if not isinstance(node, (exp.Column, exp.Func)) or _enclosed(node):
                return node
            if _is_calculate(node):
                if not measures:
                    return node.expressions[0].pop().transform(resolve, copy=False)
                value = _aggregated(node.expressions[0].pop())
                return computed(value) if _aggregations(value) else value
            if isinstance(node, exp.AggFunc):
                return _total(node, self.source()) if measures else node
            if not isinstance(node, exp.Column):
                return node
            column = node
            columns = self.columns
            if columns is None:
                return column if self.model else exp.column(column.this, copy=False)
            name = self._resolve(columns, column)
            if name is not None:
                if self.model and columns[name].table:
                    return columns[name].copy()
                return _qualified(name, self.qualifier)
            # A reference to none of them is a measure, unless the schema says it's another table's
            # column, or it's an argument of a call this doesn't translate.
            schema = self.schema
            if (
                not measures
                or column.find_ancestor(exp.Anonymous)
                or (column.table and schema is not None and not _is_measure(schema, column))
            ):
                return column
            return computed(exp.Agg(this=column))

        return expression.transform(resolve, copy=copy)

    def row_context(
        self, expressions: t.Sequence[exp.Expr], projection: bool = False
    ) -> tuple[_Table, list[exp.Expr]]:
        """Resolves expressions computed for each row, with the table to add them to. A measure is
        computed with the row's model columns, alone, filtering it."""
        scoped = [self.scope(e, measures=True) for e in expressions]
        measures = [n for e in scoped for n in _aggregations(e)]
        if not measures:
            table = self.projectable() if projection else self
            return table, scoped if table is self else [
                table.scope(e, measures=True) for e in expressions
            ]

        query = self.query
        model = {_key(c): c for c in (self.columns or {}).values() if c.table}
        # Rows unique on their model columns are grouped by them, unless other columns filter them,
        # which their measures mustn't see; others are joined with their measures.
        where = query.args.get("where")
        if not where or all(_key(c) in model for c in where.find_all(exp.Column)):
            if self.model and _plain(self) and query.args.get("distinct"):
                if query.selects == [exp.Star()] and self.columns:
                    query.select(
                        *(c.copy() for c in self.columns.values()), append=False, copy=False
                    )
                query.set("distinct", None)
                query.group_by(*(s.copy() for s in query.selects), copy=False)
                return self, scoped
            # A summary's projection can't be replaced: its columns are computed with its groups.
            group = query.args.get("group")
            groups = group.expressions if group else []
            if (
                not projection
                and _grouped(self)
                and {_key(g) if isinstance(g, exp.Column) else None for g in groups} == model.keys()
            ):
                return self, scoped
        return self._join_measures(expressions, measures, list(model.values()))

    def _join_measures(
        self,
        expressions: t.Sequence[exp.Expr],
        aggregations: list[exp.Expr],
        model: list[exp.Column],
    ) -> tuple[_Table, list[exp.Expr]]:
        measures = {_aggregation_key(a): a for a in aggregations}
        query = _measures_query(list(measures.values()), model)
        query.group_by(*(c.copy() for c in model), copy=False)
        grouped = _Table(query, None, model=True).select(
            [
                *((c, c.copy()) for c in model),
                *(
                    (m.this, _alias(m, m.this.name))
                    if isinstance(m, exp.Agg)
                    else (_qualified(f"_m{i}"), _alias(m, f"_m{i}"))
                    for i, m in enumerate(measures.values())
                ),
            ]
        )

        query, _, alias, grouped_alias = _joined(self, grouped, "LEFT")
        query.select(*(_qualified(name, alias) for name in self.columns or {}), copy=False)
        table = _Table(query, self.columns, False, self.schema, self.source(), alias)
        names = list(grouped.columns or {})[len(model) :]
        refs = {key: _qualified(name, grouped_alias) for key, name in zip(measures, names)}

        def measure(node: exp.Expr) -> exp.Expr:
            if isinstance(node, exp.AggFunc) and not _enclosed(node):
                return refs[_aggregation_key(node)].copy()
            return node

        return table, [
            table.scope(e, measures=True).transform(measure, copy=False) for e in expressions
        ]


def _named_columns(
    columns: t.Sequence[tuple[exp.Column, exp.Expr]],
) -> tuple[list[exp.Expr], dict[str, exp.Column]]:
    # Model columns whose names clash are named like Power BI names them, e.g. "Customer[Name]".
    counts = Counter(s.alias_or_name.lower() for _, s in columns)
    selects: list[exp.Expr] = []
    names: dict[str, exp.Column] = {}
    for column, select in columns:
        if counts[select.alias_or_name.lower()] > 1 and column.table:
            select = _alias(select.unalias(), f"{column.table}[{column.name}]")
        selects.append(select)
        names[select.alias_or_name] = column
    return selects, names


def _alias(expression: exp.Expr, name: str) -> exp.Alias:
    return exp.Alias(this=expression, alias=exp.to_identifier(name, quoted=True))


def _qualified(name: str, table: exp.Identifier | None = None) -> exp.Column:
    return exp.Column(
        this=exp.to_identifier(name, quoted=True), table=None if table is None else table.copy()
    )


def _ordered(this: exp.Expr, desc: bool) -> exp.Ordered:
    # BLANK sorts first ascending, last descending.
    return exp.Ordered(this=this, desc=desc or None, nulls_first=not desc)


def _order_direction(arg: exp.Expr) -> bool | None:
    if isinstance(arg, exp.Column) and _reference(arg) in ("ASC", "DESC"):
        return arg.name.upper() == "DESC"
    if (arg.is_number or isinstance(arg, exp.Boolean)) and arg.to_py() in (0, 1):
        return not arg.to_py()
    return None


def _sorted(table: _Table, ordered: list[exp.Ordered], count: exp.Expr | None = None) -> _Table:
    if table.query.args.get("limit"):
        order = table.query.args.get("order")
        scoped = [table.scope(o, measures=True) for o in ordered]
        if (
            not count
            and order
            and [(o.this, bool(o.args.get("desc"))) for o in order.expressions]
            == [(o.this, bool(o.args.get("desc"))) for o in scoped]
        ):
            return table
        table = table.subquery()

    table, scoped = table.row_context(ordered)
    query = table.query
    if scoped:
        query.order_by(*scoped, copy=False)
    if count:
        query.set(
            "limit",
            exp.Fetch(
                direction="FIRST",
                count=count,
                limit_options=exp.LimitOptions(rows=True, with_ties=bool(ordered)),
            ),
        )
    return table


def _aggregated(measure: exp.Expr) -> exp.Expr:
    # A measure expression's bare references are to measures, except in calls this doesn't translate.
    def aggregate(node: exp.Expr) -> exp.Expr:
        if not isinstance(node, (exp.Column, exp.Anonymous)) or _enclosed(node):
            return node
        if _is_calculate(node):
            return _aggregated(node.expressions[0].pop())
        if isinstance(node, exp.Column) and not node.find_ancestor(exp.Anonymous):
            return exp.Agg(this=node)
        return node

    return measure.transform(aggregate, copy=False)


def _measures_query(
    measures: t.Sequence[exp.Expr], columns: t.Iterable[exp.Column] = ()
) -> exp.Select:
    # The query reads the measures' table, through which other tables' columns are reached: that of
    # the first column they aggregate, else of their first column, else of the first of the columns.
    measure_columns = [
        c for m in measures for c in _outer(m) if isinstance(c, exp.Column) and c.table
    ]
    sources = [
        *sorted(measure_columns, key=lambda c: not isinstance(c.parent, exp.Agg)),
        *(c for c in columns if c.table),
    ]
    query = exp.select()
    if sources:
        query.from_(exp.Table(this=sources[0].args["table"].copy()), copy=False)
    return query


def _total(measure: exp.Expr, source: _Table | None = None) -> exp.Subquery:
    # Read from the rows' model table if it doesn't name its own, so it isn't computed per group.
    query = _measures_query([measure]).select(measure, copy=False)
    from_ = source.query.args.get("from_") if source else None
    if from_ and not query.args.get("from_"):
        query.from_(from_.this.copy(), copy=False)
    return query.subquery(copy=False)


def _expand_aliases(query: exp.Select, expression: exp.Expr) -> exp.Expr:
    aliases = {s.alias.lower(): s.this for s in query.selects if isinstance(s, exp.Alias)}

    def expand(node: exp.Expr) -> exp.Expr:
        if not isinstance(node, exp.Column) or node.table or node.find_ancestor(exp.Subquery):
            return node
        this = aliases.get(node.name.lower())
        if this is None:
            return node
        if isinstance(this, (exp.Binary, exp.Predicate, exp.Unary)):
            return exp.Paren(this=this.copy())
        return this.copy()

    return expression.transform(expand, copy=False)


def _target(columns: list[exp.Column]) -> exp.Expr:
    return columns[0] if len(columns) == 1 else exp.Tuple(expressions=columns)


def _arguments(args: list[exp.Expr], count: int) -> list[exp.Expr]:
    if len(args) < count:
        raise ParseError(f"Expecting {count} arguments")
    return args[:count]


def _pairs(args: list[exp.Expr], names_first: bool = True) -> list[tuple[str, exp.Expr]]:
    # "name", expression, ... or, if names aren't first, expression, "name", ...
    names, values = (args[::2], args[1::2]) if names_first else (args[1::2], args[::2])
    return [(name.name, value) for name, value in zip(names, values)]


def _summarized(table: _Table, columns: list[exp.Expr]) -> _Table:
    table = table.projectable()
    table = table.select(
        [(table.lineage(c) or c, table.scope(c)) for c in columns if isinstance(c, exp.Column)]
    )
    table.query.distinct(copy=False)
    return table


def _column_name(name: str) -> str:
    # Power BI names a column's copy after it, e.g. "'Customer'[Plan]", which names it "Plan".
    start = name.rfind("[")
    return name[start + 1 : -1].replace("]]", "]") if name.endswith("]") and start >= 0 else name


def _source(table: _Table, alias: str, taken: str = "") -> exp.Expr:
    # A table read whole, e.g. a CTE, is joined directly, under the alias if its name is taken; a
    # subquery read whole, under the alias.
    query = table.query
    source = query.args["from_"].this
    if not (
        _plain(table)
        and query.selects == [exp.Star()]
        and not query.args.get("where")
        and not query.args.get("distinct")
    ):
        return query.subquery(alias, copy=False)
    if isinstance(source, exp.Subquery) or source.name.lower() == taken:
        return exp.alias_(source, alias, table=True, copy=False)
    return source


def _matching(columns: t.Sequence[exp.Expr], table: _Table, names: t.Sequence[str]) -> exp.Exists:
    # Whether the columns' values, BLANK included, are in a row of the table's columns of the names
    source = table.query.subquery("_q_0", copy=False)
    alias = source.args["alias"].this
    on = (
        exp.NullSafeEQ(this=c.copy(), expression=_qualified(n, alias))
        for c, n in zip(columns, names)
    )
    query = exp.select(exp.Literal.number(1)).from_(source, copy=False)
    return exp.Exists(this=query.where(exp.and_(*on, copy=False), copy=False))


def _joined(
    left: _Table, right: _Table, join_type: str | None = None
) -> tuple[exp.Select, list[tuple[str, str]], exp.Identifier, exp.Identifier]:
    # Rows match on the columns the tables share, or, if they're unknown, those of the same names.
    left_columns, right_columns = left.columns, right.columns
    natural = left_columns is None or right_columns is None
    on = [
        (a, b)
        for a, a_column in (left_columns or {}).items()
        for b, b_column in (right_columns or {}).items()
        if _shared(a, a_column, b, b_column)
    ]
    left_source = _source(left, "_q_0")
    taken = left_source.alias_or_name.lower()
    right_source = _source(right, "_q_2" if taken == "_q_1" else "_q_1", taken)
    # Columns are qualified by the sources' identifiers, which keep their quotes.
    left_alias, right_alias = (
        (source.args.get("alias") or source).this for source in (left_source, right_source)
    )
    # Total rows have blank keys, which match.
    pairs = (
        exp.NullSafeEQ(this=_qualified(a, left_alias), expression=_qualified(b, right_alias))
        for a, b in on
    )
    condition: exp.Expr | None = exp.and_(*pairs, copy=False) if on else None
    if natural:
        join_type = f"NATURAL {join_type or ''}".strip()
    elif condition is None:
        condition = exp.true()
    query = (
        exp.select()
        .from_(left_source, copy=False)
        .join(right_source, on=condition, join_type=join_type, copy=False)
    )
    return query, on, left_alias, right_alias


# SUMX and co. over a model table aggregate their row expression.
_ITERATIONS: dict[str, type[exp.AggFunc]] = {
    "AVERAGEX": exp.Avg,
    "COUNTX": exp.Count,
    "MAXX": exp.Max,
    "MINX": exp.Min,
    "SUMX": exp.Sum,
}


class _Translator:
    """Translates an EVALUATE's table expression into a SELECT. A table variable used more than
    once is a CTE, unless it's a filter table, which is copied."""

    def __init__(
        self, variables: dict[str, tuple[exp.Expr, exp.Expr]], schema: Schema | None = None
    ):
        self.variables = variables
        self.schema = schema
        self.uses: Counter[str] = Counter()
        # The variables being translated, whose names, in their own expressions, name tables
        self.active: set[str] = set()
        self.tables: dict[str, _Table] = {}
        # The names of the model's columns, as the query writes them, by their lower-cased keys
        self.names: dict[tuple[str, str], exp.Identifier] = {}

    def _count_uses(self, expression: exp.Expr) -> None:
        # A variable's expression is translated once, inline or as a CTE, so its uses count once.
        for column in expression.find_all(exp.Column):
            name = self._variable(column)
            if name:
                self.uses[name] += 1
                if self.uses[name] == 1:
                    self._translate(name, self._count_uses)

    def _variable(self, node: exp.Expr) -> str | None:
        name = _reference(node) if isinstance(node, exp.Column) else None
        return name if name in self.variables and name not in self.active else None

    def _translate(self, name: str, translate: t.Callable[[exp.Expr], T]) -> T:
        self.active.add(name)
        try:
            return translate(self.variables[name][1])
        finally:
            self.active.discard(name)

    def evaluate(self, query: exp.Expr, order: list[exp.Ordered]) -> exp.Select:
        if self.schema is not None:
            expressions = [query, *order, *(value for _, value in self.variables.values())]
            for column in (c for e in expressions for c in e.find_all(exp.Column)):
                if column.table:
                    self.names.setdefault(_key(column), column.this)

        self._count_uses(query)
        table = self.table(query)
        if order:
            table = _sorted(table, [t.cast(exp.Ordered, self.scalar(o)) for o in order])

        for name, cte in self.tables.items():
            if not cte.is_filter:
                alias = exp.TableAlias(this=self.variables[name][0].copy())
                table.query.with_(alias, as_=cte.query, copy=False)

        # A measure's name is unique in its model, so its table, optional in DAX, is dropped once it
        # has chosen the query's FROM.
        for agg in table.query.find_all(exp.Agg):
            agg.this.set("table", None)
        return table.query

    def _model_table(self, name: exp.Identifier) -> _Table:
        # A model table read whole: its columns are the schema's, named as the query writes them.
        table = exp.Table(this=name.copy())
        schema = self.schema
        names = schema.column_names(table) if schema is not None else None
        query = exp.select("*").from_(table, copy=False)
        if not names:
            return _Table(query, None, model=True)
        columns = {}
        for column_name in names:
            this = self.names.get((name.name.lower(), column_name.lower()))
            column = exp.Column(
                this=this.copy() if this else exp.to_identifier(column_name, quoted=True),
                table=name.copy(),
            )
            columns[column.name] = column
        return _Table(query, columns, model=True, schema=schema)

    def table(self, node: exp.Expr) -> _Table:
        name = self._variable(node)
        if name:
            return self._table_variable(name)
        if isinstance(node, exp.Column) and not node.table:
            return self._model_table(node.this)
        translate = isinstance(node, exp.Anonymous) and self.TABLE_FUNCTIONS.get(node.name.upper())
        table = translate(self, node.expressions) if translate else None
        if table is None:
            # Anything else, e.g. a function this doesn't translate, is read as a table.
            return _Table(exp.select("*").from_(node.copy(), copy=False), None, model=False)
        return table

    def _table_variable(self, name: str) -> _Table:
        if self.uses[name] < 2:
            return self._translate(name, self.table)
        if name not in self.tables:
            self.tables[name] = self._translate(name, self.table)
        table = self.tables[name]
        if table.is_filter:
            return _Table(table.query.copy(), table.columns, model=True)
        cte = exp.Table(this=self.variables[name][0].copy())
        return _Table(
            exp.select("*").from_(cte, copy=False),
            table.columns,
            model=False,
            context=table.source(),
        )

    def scalar(self, node: exp.Expr, query_level: bool = False) -> exp.Expr:
        # Only an expression computed in the query's context, e.g. a variable's, can count a table's rows.
        def resolve(node: exp.Expr) -> exp.Expr:
            name = self._variable(node)
            if name:
                value = _aggregated(
                    self._translate(name, lambda v: self.scalar(v, query_level=True))
                )
                if not any(isinstance(n, exp.Column) for n in _outer(value)):
                    return value
                # A variable's measure is computed in the query's context: it's the query's total.
                return _total(value)
            iterated = isinstance(node, exp.Anonymous) and _ITERATIONS.get(node.name.upper())
            if iterated:
                table, value = _arguments(node.expressions, 2)
                if isinstance(table, exp.Column) and not table.table and not self._variable(table):
                    return iterated(this=self.scalar(value, query_level))
            if not (query_level and _is_call(node, "COUNTROWS")):
                return node
            (arg,) = _arguments(node.expressions, 1)
            # COUNTROWS is blank for an empty table.
            count = exp.Nullif(this=exp.Count(this=exp.Star()), expression=exp.Literal.number(0))
            query = self.table(arg).projectable().query
            return query.select(count, append=False, copy=False).subquery(copy=False)

        return node.transform(resolve)

    def _order(self, args: list[exp.Expr]) -> list[exp.Ordered]:
        # expression[, order], ...: sorts are descending unless told otherwise.
        ordered = []
        i = 0
        while i < len(args):
            desc = _order_direction(args[i + 1]) if i + 1 < len(args) else None
            ordered.append(_ordered(self.scalar(args[i]), desc is not False))
            i += 1 if desc is None else 2
        return ordered

    def _filter(self, args: list[exp.Expr]) -> _Table:
        table_arg, condition = _arguments(args, 2)
        table = self.table(table_arg)
        condition = self.scalar(condition)
        table, (scoped,) = table.row_context([condition])
        query = table.query
        if _plain(table):
            query.where(scoped, copy=False)
        elif _grouped(table):
            query.having(_expand_aliases(query, scoped), copy=False)
        else:
            table = table.subquery()
            table.query.where(table.scope(condition, measures=True), copy=False)
        return table

    def _values(self, args: list[exp.Expr], distinct: bool = False) -> _Table:
        # A column's values are distinct; a table's rows are, if they're DISTINCT's.
        (arg,) = _arguments(args, 1)
        if isinstance(arg, exp.Column) and arg.table:
            return _summarized(self._model_table(arg.args["table"]), [arg])
        table = self.table(arg)
        if not distinct:
            return table
        table = table.projectable()
        table.query.distinct(copy=False)
        return table

    def _select_columns(self, table: _Table, args: list[exp.Expr], add: bool = False) -> _Table:
        # "name", expression, ... pairs; ADDCOLUMNS keeps the table's columns before those it adds.
        pairs = [(_column_name(name), value) for name, value in _pairs(args)]
        star = add and table.columns is None
        if add:
            pairs = [*((n, _qualified(n)) for n in table.columns or {}), *pairs]
        values = [self.scalar(value) for _, value in pairs]
        table, scoped = table.row_context(values, projection=True)
        columns = []
        for (name, _), value, select in zip(pairs, values, scoped):
            # A copied column holds what its value holds.
            lineage = table.lineage(value) if isinstance(value, exp.Column) else None
            if not isinstance(select, exp.Column) or select.name.lower() != name.lower():
                select = _alias(select, name)
            columns.append((lineage or _qualified(name), select))
        if star:
            query = table.query.select(
                exp.Star(), *(s for _, s in columns), append=False, copy=False
            )
            return _Table(query, None, table.model, context=table.context)
        return table.select(columns)

    def _summarize(self, args: list[exp.Expr]) -> _Table:
        i = next((i for i, arg in enumerate(args) if arg.is_string), len(args))
        table = _summarized(self.table(_arguments(args, 1)[0]), args[1:i])
        return self._select_columns(table, args[i:], add=True) if i < len(args) else table

    def _substitute_with_index(self, args: list[exp.Expr]) -> _Table:
        table_arg, name_arg, index_arg = _arguments(args, 3)
        name = name_arg.name
        index_table = self.table(index_arg).projectable()
        # Each row's index is the 0-based position of its matching row in the index table.
        order = exp.Order(
            expressions=[index_table.scope(o, copy=False) for o in self._order(args[3:])]
        )
        window = exp.Window(this=exp.RowNumber(), order=order)
        index = _alias(exp.Sub(this=window, expression=exp.Literal.number(1)), name)
        columns = index_table.columns
        index_table = _Table(
            index_table.query.select(index, copy=False),
            None if columns is None else {**columns, name: _qualified(name)},
            index_table.model,
        )
        return self._join(self.table(table_arg), index_table, index=name)

    def _join(
        self, left: _Table, right: _Table, join_type: str | None = None, index: str | None = None
    ) -> _Table:
        # The shared columns are kept once, or, if there's an index, replaced by it.
        query, on, left_alias, right_alias = _joined(left, right, join_type)
        if left.columns is None or right.columns is None:
            return _Table(query.select("*", copy=False), None, model=False, context=left.source())
        left_columns, right_columns = left.columns, right.columns
        shared_left, shared_right = {a for a, _ in on}, {b for _, b in on}
        left_names = [n for n in left_columns if not index or n not in shared_left]
        right_names = [index] if index else [n for n in right_columns if n not in shared_right]
        columns = [
            *((left_columns[n], _qualified(n, left_alias)) for n in left_names),
            *((right_columns[n], _qualified(n, right_alias)) for n in right_names),
        ]
        # A left join's rows are its left table's.
        return _Table(query, None, model=False, context=left.source()).select(columns)

    def _treatas(self, args: list[exp.Expr]) -> _Table | None:
        # The rows of a table constructor, or of a table of known columns, filter the columns.
        source = _arguments(args, 2)[0]
        columns = t.cast(list[exp.Column], args[1:])
        if isinstance(source, exp.Struct):
            rows = self.scalar(source).expressions

            # BLANK is NULL, which IN doesn't match.
            def matches(row: exp.Expr) -> exp.Expr:
                values = row.expressions if isinstance(row, exp.Tuple) else [row]
                return exp.and_(
                    *(
                        _is_null(c.copy())
                        if isinstance(v, exp.Null)
                        else exp.EQ(this=c.copy(), expression=v)
                        for c, v in zip(columns, values)
                    ),
                    copy=False,
                )

            conditions = [matches(row) for row in rows if row.find(exp.Null)]
            if values := [row for row in rows if not row.find(exp.Null)]:
                target = _target([c.copy() for c in columns])
                conditions.append(exp.In(this=target, expressions=values))
            condition: exp.Expr = exp.or_(*conditions, copy=False)
        else:
            table = self.table(source)
            if table.columns is None:
                return None
            condition = _matching(columns, table, list(table.columns))
        query = (
            exp.select(*(c.copy() for c in columns))
            .from_(exp.Table(this=columns[0].args["table"].copy()), copy=False)
            .where(condition, copy=False)
            .distinct(copy=False)
        )
        return _Table(query, {c.name: c for c in columns}, model=True)

    def _summarize_columns(self, args: list[exp.Expr], row: bool = False) -> _Table:
        # Group-by columns and filter tables, then the "name", measure pairs. ROW is the measures alone,
        # computed in the query's context and kept even when they're blank.
        i = 0 if row else next((i for i, arg in enumerate(args) if arg.is_string), len(args))
        columns: list[tuple[exp.Column, exp.Expr]] = []
        groups: list[exp.Expr] = []
        conditions: list[exp.Expr] = []

        for arg in args[:i]:
            if _is_call(arg, "ROLLUPADDISSUBTOTAL"):
                # A level's total rows are those that roll it up; ROLLUPGROUP's columns roll up together.
                rollup = []
                for name, level in _pairs(arg.expressions, names_first=False):
                    level_columns = t.cast(
                        list[exp.Column],
                        level.expressions if _is_call(level, "ROLLUPGROUP") else [level],
                    )
                    total = exp.EQ(
                        this=exp.Grouping(expressions=[level_columns[0].copy()]),
                        expression=exp.Literal.number(1),
                    )
                    columns.extend((c, c.copy()) for c in level_columns)
                    columns.append((_qualified(name), _alias(total, name)))
                    rollup.append(_target([c.copy() for c in level_columns]))
                groups.append(exp.Rollup(expressions=rollup))
            elif self._variable(arg) or isinstance(arg, exp.Anonymous):
                conditions.extend(self._conditions(self.table(arg)))
            else:
                column = t.cast(exp.Column, arg)
                columns.append((column, column.copy()))
                groups.append(column.copy())

        measures: list[exp.Expr] = []
        nonblank: list[exp.Expr] = []
        for name, value in _pairs(args[i:]):
            ignored = _is_call(value, "IGNORE")
            measure = _aggregated(
                self.scalar(
                    _arguments(value.expressions, 1)[0] if ignored else value, query_level=row
                )
            )
            # SUMMARIZECOLUMNS leaves out rows whose measures, except IGNORE's, are all blank.
            if not (ignored or row):
                nonblank.append(exp.Not(this=_is_null(measure.copy())))
            measures.append(measure)
            columns.append((_qualified(name), _alias(measure, name)))

        query = _measures_query(measures, [c for c, _ in columns])
        if conditions:
            query.where(*conditions, copy=False)
        if groups:
            query.group_by(*groups, copy=False)
        if nonblank:
            query.having(exp.or_(*nonblank, copy=False), copy=False)
        return _Table(query, None, model=True).select(columns)

    def _conditions(self, table: _Table) -> list[exp.Expr]:
        # A filter table's condition is its WHERE; another table filters by its model columns.
        query = table.query
        if table.is_filter:
            where = query.args.get("where")
            if not where:
                return []
            return list(where.this.flatten()) if isinstance(where.this, exp.And) else [where.this]

        model = {n: c for n, c in (table.columns or {}).items() if c.table}
        return [_matching(list(model.values()), table, list(model))] if model else []

    def _topn(self, args: list[exp.Expr]) -> _Table:
        count, table = _arguments(args, 2)
        return _sorted(self.table(table), self._order(args[2:]), self.scalar(count))

    TABLE_FUNCTIONS: t.ClassVar[dict[str, t.Callable]] = {
        "ADDCOLUMNS": lambda self, args: self._select_columns(
            self.table(_arguments(args, 1)[0]), args[1:], add=True
        ),
        "DISTINCT": lambda self, args: self._values(args, distinct=True),
        "FILTER": lambda self, args: self._filter(args),
        "KEEPFILTERS": lambda self, args: self.table(_arguments(args, 1)[0]),
        "NATURALLEFTOUTERJOIN": lambda self, args: self._join(
            *map(self.table, _arguments(args, 2)), "LEFT"
        ),
        "ROW": lambda self, args: self._summarize_columns(args, row=True),
        # Power BI only thins out series longer than its first argument, so the table stands for it.
        "SAMPLEAXISWITHLOCALMINMAX": lambda self, args: self.table(_arguments(args, 2)[1]),
        "SELECTCOLUMNS": lambda self, args: self._select_columns(
            self.table(_arguments(args, 1)[0]), args[1:]
        ),
        "SUBSTITUTEWITHINDEX": lambda self, args: self._substitute_with_index(args),
        "SUMMARIZE": lambda self, args: self._summarize(args),
        "SUMMARIZECOLUMNS": lambda self, args: self._summarize_columns(args),
        "TOPN": lambda self, args: self._topn(args),
        "TREATAS": lambda self, args: self._treatas(args),
        "VALUES": lambda self, args: self._values(args),
    }

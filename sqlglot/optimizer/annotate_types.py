from __future__ import annotations

import functools
import logging
import typing as t

from sqlglot import exp
from sqlglot.dialects.dialect import Dialect
from sqlglot.helper import (
    ensure_list,
    is_date_unit,
    is_iso_date,
    is_iso_datetime,
    seq_get,
)
from sqlglot.errors import OptimizeError
from sqlglot.optimizer.scope import Scope, traverse_scope
from sqlglot.schema import MappingSchema, Schema, ensure_schema
from sqlglot.typing import element_type

if t.TYPE_CHECKING:
    from sqlglot._typing import B, E

    # TODO (mypyc): should be -> exp.DType but some coercion lambdas return DataType
    # (e.g. l.type). The original code used t.cast(exp.DType, ...) to satisfy mypy, but
    # mypyc enforces t.cast at runtime, rejecting DataType values. Widened to accept both.
    BinaryCoercionFunc = t.Callable[
        [exp.Expr, exp.Expr], t.Optional[t.Union[exp.DataType, exp.DType]]
    ]
    BinaryCoercions = dict[tuple[exp.DType, exp.DType], BinaryCoercionFunc]

    from sqlglot.dialects.dialect import DialectType
    from sqlglot.typing import ExprMetadataType

logger = logging.getLogger("sqlglot")

DATE_INTERVAL_PAIRS = {(exp.DType.DATE, exp.DType.INTERVAL), (exp.DType.INTERVAL, exp.DType.DATE)}

# EXTRACT/DATE_PART specifiers that return BIGINT instead of INT
BIGINT_EXTRACT_DATE_PARTS = {
    "EPOCH_SECOND",
    "EPOCH_MILLISECOND",
    "EPOCH_MICROSECOND",
    "EPOCH_NANOSECOND",
    "NANOSECOND",
}

DECIMAL_OPS = {exp.Abs, exp.Add, exp.Div, exp.Mod, exp.Mul, exp.Neg, exp.Pos, exp.Sub, exp.Sum}


def annotate_types(
    expression: E,
    schema: dict[str, object] | Schema | None = None,
    expression_metadata: ExprMetadataType | None = None,
    coerces_to: dict[exp.DType, set[exp.DType]] | None = None,
    dialect: DialectType = None,
    overwrite_types: bool = True,
) -> E:
    """
    Infers the types of an expression, annotating its AST accordingly.

    Example:
        >>> import sqlglot
        >>> schema = {"y": {"cola": "SMALLINT"}}
        >>> sql = "SELECT x.cola + 2.5 AS cola FROM (SELECT y.cola AS cola FROM y AS y) AS x"
        >>> annotated_expr = annotate_types(sqlglot.parse_one(sql), schema=schema)
        >>> annotated_expr.expressions[0].type.this  # Get the type of "x.cola + 2.5 AS cola"
        <DType.DOUBLE: 'DOUBLE'>

    Args:
        expression: Expr to annotate.
        schema: Database schema.
        expression_metadata: Maps expression type to corresponding annotation function.
        coerces_to: Maps expression type to set of types that it can be coerced into.
        dialect: The dialect to consult when constructing a Schema object, if needed.
        overwrite_types: Re-annotate the existing AST types.

    Returns:
        The expression annotated with types.
    """

    schema = ensure_schema(schema, dialect=dialect)

    return TypeAnnotator(
        schema=schema,
        expression_metadata=expression_metadata,
        coerces_to=coerces_to,
        overwrite_types=overwrite_types,
    ).annotate(expression)


def _projected_type(
    dtype: exp.DataType | exp.DType, projection: exp.Expr | None = None
) -> exp.DataType | exp.DType:
    if isinstance(dtype, exp.DataType) and dtype.args.get("nullable") is False:
        value = projection.unalias() if projection is not None else None
        if isinstance(value, exp.Literal) or (
            isinstance(value, exp.Column) and value.meta_get("nonnull")
        ):
            return dtype

        # A computed expression can produce NULL even when its inferred type is NOT NULL.
        dtype = dtype.copy()
        dtype.set("nullable", None)
    return dtype


def _coerce_date_literal(l: exp.Expr, unit: exp.Expr | None) -> exp.DType:
    date_text = l.name
    is_iso_date_ = is_iso_date(date_text)

    if is_iso_date_ and is_date_unit(unit):
        return exp.DType.DATE

    # An ISO date is also an ISO datetime, but not vice versa
    if is_iso_date_ or is_iso_datetime(date_text):
        return exp.DType.DATETIME

    return exp.DType.UNKNOWN


def _coerce_date(l: exp.Expr, unit: exp.Expr | None) -> exp.DataType | exp.DType:
    if l.is_type(exp.DType.DATE) and not is_date_unit(unit):
        return exp.DType.DATETIME
    return l.type or exp.DType.UNKNOWN


def _date_interval_type(interval: exp.Expr, dialect: Dialect) -> exp.DType:
    if not dialect.DATE_INTERVAL_DATE_UNITS or dialect.DATE_INTERVAL_TYPE == exp.DType.DATE:
        return dialect.DATE_INTERVAL_TYPE

    unit = interval.unnest().args.get("unit")
    if isinstance(unit, exp.IntervalSpan):
        unit = unit.expression

    if unit is None:
        return exp.DType.UNKNOWN
    if unit.name.lower().removesuffix("s") in dialect.DATE_INTERVAL_DATE_UNITS:
        return exp.DType.DATE
    return dialect.DATE_INTERVAL_TYPE


def _is_div_literal_operand(expression: exp.Expr) -> bool:
    # BigQuery only treats a single Neg directly over a Literal as literal-like;
    # don't recurse further, e.g. `-(0.5)` and `- -0.5` are not
    unnested = expression.unnest()
    if isinstance(unnested, exp.Neg):
        return isinstance(unnested.this, exp.Literal)
    return isinstance(unnested, exp.Literal)


def swap_args(func: BinaryCoercionFunc) -> BinaryCoercionFunc:
    @functools.wraps(func)
    def _swapped(l: exp.Expr, r: exp.Expr) -> exp.DataType | exp.DType | None:
        return func(r, l)

    return _swapped


def swap_all(coercions: BinaryCoercions) -> BinaryCoercions:
    return {**coercions, **{(b, a): swap_args(func) for (a, b), func in coercions.items()}}


def _build_coerces_to() -> dict[exp.DType, set[exp.DType]]:
    # Highest-to-lowest type precedence, as specified in Spark's docs (ANSI):
    # https://spark.apache.org/docs/3.2.0/sql-ref-ansi-compliance.html
    text_precedence = (
        exp.DType.TEXT,
        exp.DType.NVARCHAR,
        exp.DType.VARCHAR,
        exp.DType.NCHAR,
        exp.DType.CHAR,
    )
    numeric_precedence = (
        exp.DType.DECFLOAT,
        exp.DType.DOUBLE,
        exp.DType.FLOAT,
        exp.DType.BIGDECIMAL,
        exp.DType.DECIMAL,
        exp.DType.BIGINT,
        exp.DType.INT,
        exp.DType.SMALLINT,
        exp.DType.TINYINT,
    )
    timelike_precedence = (
        exp.DType.TIMESTAMPLTZ,
        exp.DType.TIMESTAMPTZ,
        exp.DType.TIMESTAMP,
        exp.DType.DATETIME,
        exp.DType.DATE,
    )

    result: dict[exp.DType, set[exp.DType]] = {}
    for type_precedence in (text_precedence, numeric_precedence, timelike_precedence):
        coerces_to: set[exp.DType] = set()
        for data_type in type_precedence:
            result[data_type] = coerces_to.copy()
            coerces_to |= {data_type}
    return result


_COERCES_TO = _build_coerces_to()


# Functions whose lambda parameters take their types from the function's other arguments
LAMBDA_FUNCS = (
    exp.ArrayAll,
    exp.ArrayAny,
    exp.ArrayFilter,
    exp.ArraySort,
    exp.Exists,
    exp.Reduce,
    exp.Transform,
    exp.ZipWith,
)


def _parameter_uses(expression: exp.Lambda, name: str) -> t.Iterator[exp.Identifier]:
    # Uses are identifiers, also inside nested lambdas that don't shadow the parameter
    for node in expression.this.walk(
        prune=lambda n: (
            isinstance(n, (exp.Column, exp.Query, exp.DataType))
            or (isinstance(n, exp.Lambda) and any(p.name == name for p in n.expressions))
        )
    ):
        if isinstance(node, exp.Identifier) and node.name == name:
            yield node


class TypeAnnotator:
    NESTED_TYPES: t.ClassVar = {
        exp.DType.ARRAY,
    }

    # Specifies what types a given type can be coerced into
    COERCES_TO: t.ClassVar[dict[exp.DType, set[exp.DType]]] = _COERCES_TO

    # Coercion functions for binary operations.
    # Map of type pairs to a callable that takes both sides of the binary operation and returns the resulting type.
    BINARY_COERCIONS: t.ClassVar = {
        **swap_all(
            {
                (t, exp.DType.INTERVAL): lambda l, r: _coerce_date_literal(l, r.args.get("unit"))
                for t in exp.DataType.TEXT_TYPES
            }
        ),
        **swap_all(
            {
                # text + numeric will yield the numeric type to match most dialects' semantics
                (text, numeric): lambda l, r: (
                    l.type if l.type in exp.DataType.NUMERIC_TYPES else r.type
                )
                for text in exp.DataType.TEXT_TYPES
                for numeric in exp.DataType.NUMERIC_TYPES
            }
        ),
    }

    def __init__(
        self,
        schema: Schema,
        expression_metadata: ExprMetadataType | None = None,
        coerces_to: dict[exp.DType, set[exp.DType]] | None = None,
        binary_coercions: BinaryCoercions | None = None,
        overwrite_types: bool = True,
    ) -> None:
        self.schema = schema
        dialect = schema.dialect or Dialect()
        self.dialect = dialect
        self.expression_metadata = expression_metadata or dialect.EXPRESSION_METADATA
        self.coerces_to = coerces_to or dialect.COERCES_TO or self.COERCES_TO
        self.binary_coercions = binary_coercions or self.BINARY_COERCIONS

        # Keep annotated nodes alive so their ids cannot be reused while cached
        self._visited: dict[int, exp.Expr] = {}

        # Candidates for replacing NULL types with the dialect's default after inference.
        self._null_expressions: dict[int, exp.Expr] = {}

        # Databricks and Spark ≥v3 actually support NULL (i.e., VOID) as a type
        self._supports_null_type = dialect.SUPPORTS_NULL_TYPE

        # Keep ordered output columns until a parent set operation consumes them. Source
        # queries retain their results for subsequent column lookups.
        self._setop_column_types: dict[int, list[tuple[str, exp.DataType | exp.DType]]] = {}
        self._table_column_aliases: dict[int, tuple[exp.Table, dict[str, str]]] = {}

        # When set to False, this enables partial annotation by skipping already-annotated nodes
        self._overwrite_types = overwrite_types

        # Maps (Scope, source_name) to its column projections and types
        self._scope_source_selects: dict[
            tuple[Scope, str], dict[str, exp.DataType | exp.DType]
        ] = {}

    def clear(self) -> None:
        self._visited.clear()
        self._null_expressions.clear()
        self._setop_column_types.clear()
        self._table_column_aliases.clear()
        self._scope_source_selects.clear()

    # TODO (mypyc): should be expression: E -> E but mypyc resolves the TypeVar
    # to the isinstance-narrowed type, causing runtime type check failures.
    def _set_type(
        self, expression: exp.Expr, target_type: exp.DataType | exp.DType | None
    ) -> exp.Expr:
        prev_type = expression.type
        expression_id = id(expression)

        # TODO (mypyc): expression.type = ... should work but mypyc compiles the property
        # setter to enforce the getter's return type (Optional[DataType]), rejecting DType.
        # Bypass by converting and assigning to _type directly.
        dtype = target_type or exp.DType.UNKNOWN
        expression._type = dtype if isinstance(dtype, exp.DataType) else dtype.into_expr()
        self._visited[expression_id] = expression

        if (
            not self._supports_null_type
            and t.cast(exp.DataType, expression.type).this == exp.DType.NULL
        ):
            self._null_expressions[expression_id] = expression
        elif prev_type and t.cast(exp.DataType, prev_type).this == exp.DType.NULL:
            self._null_expressions.pop(expression_id, None)

        return expression

    def annotate(self, expression: E, annotate_scope: bool = True) -> E:
        # This flag is used to avoid costly scope traversals when we only care about annotating
        # non-column expressions (partial type inference), e.g., when simplifying in the optimizer
        if annotate_scope:
            for scope in traverse_scope(expression):
                self.annotate_scope(scope)

        # This takes care of non-traversable expressions
        self.annotate_expression(expression)

        # Replace NULL type with the default type of the targeted dialect, since the former is not an actual type;
        # it is mostly used to aid type coercion, e.g. in query set operations.
        # TODO (mypyc): uses list() + _set_type instead of direct expr.type = ... because
        # mypyc's property setter bypass rejects DType, and _set_type modifies the dict.
        for expr in list(self._null_expressions.values()):
            self._set_type(expr, self.dialect.DEFAULT_NULL_TYPE)

        return expression

    def _get_scope_source_selects(
        self, scope: Scope, source_name: str
    ) -> dict[str, exp.DataType | exp.DType]:
        key = (scope, source_name)
        selects = self._scope_source_selects.get(key)

        if selects is None:
            selects = {}
            source = scope.sources.get(source_name)

            pivots: list[exp.Pivot] = next(
                (
                    pivot.parent.args["pivots"]
                    for pivot in scope.pivots
                    if pivot.parent
                    and pivot.parent.args["pivots"][-1] is pivot
                    and pivot.alias_or_name == source_name
                ),
                [],
            )

            if pivots:
                parent = pivots[-1].parent
                parent_source = scope.sources.get(parent.alias_or_name) if parent else None

                if (
                    not isinstance(parent_source, Scope)
                    and isinstance(parent, exp.Table)
                    and not parent.db
                ):
                    # A chain aliased like the CTE it reads from shadows it in
                    # `scope.sources`, so reach for the CTE's scope directly
                    parent_source = scope.cte_sources.get(parent.name)

                if isinstance(parent_source, Scope):
                    src_types = self._get_source_scope_selects(parent_source)
                elif isinstance(parent, exp.Table) and isinstance(self.schema, MappingSchema):
                    src_types = (
                        self.schema.find(parent, raise_on_missing=False, ensure_data_types=True)
                        or {}
                    )
                else:
                    src_types = {}

                for pivot in pivots:
                    src_types = (
                        self._get_unpivot_column_types(pivot, src_types)
                        if pivot.unpivot
                        else self._get_pivot_column_types(pivot, src_types)
                    )

                selects = src_types

            elif isinstance(source, Scope):
                selects = self._get_source_scope_selects(source)

            self._scope_source_selects[key] = selects

        return selects

    def _get_source_scope_selects(self, source: Scope) -> dict[str, exp.DataType | exp.DType]:
        expression = source.expression

        if source.is_cte:
            # Recursive references can point to an unfinished UNION. Use its nearest resolved
            # anchor prefix until the recursive branches have been annotated.
            while (
                isinstance(expression, exp.SetOperation)
                and id(expression) not in self._setop_column_types
            ):
                expression = expression.this.unnest()

        if isinstance(expression, exp.UDTF):
            values: list[exp.Expression] = []

            if isinstance(expression, exp.Lateral):
                if isinstance(expression.this, exp.Explode):
                    values = [expression.this]
            elif isinstance(expression, exp.Unnest):
                values = [expression]
            elif not isinstance(expression, exp.TableFromRows):
                values = expression.expressions[0].expressions

            if not values:
                return {}

            alias_column_names = expression.alias_column_names

            element_type = (
                values[0].type if isinstance(expression, (exp.Lateral, exp.Unnest)) else None
            )
            if element_type and element_type.is_type(exp.DType.STRUCT):
                result = {
                    col_def.name: t.cast(t.Union[exp.DataType, exp.DType], col_def.kind)
                    for col_def in element_type.expressions
                    if isinstance(col_def, exp.ColumnDef) and col_def.kind
                }
                if isinstance(expression, exp.Lateral):
                    result.update(dict.fromkeys(alias_column_names, element_type))
            elif isinstance(expression, exp.Values):
                # Like a set operation's, each VALUES column's type is coerced across all rows
                column_types: list[exp.DataType | exp.DType] = [exp.DType.NULL] * len(values)
                for row in expression.expressions:
                    for i, value in enumerate(row.expressions[: len(column_types)]):
                        column_types[i] = self._maybe_coerce(
                            value.type or exp.DType.UNKNOWN, column_types[i]
                        )

                result = dict(zip(alias_column_names, column_types))
            else:
                result = {
                    alias: column.type
                    for alias, column in zip(alias_column_names, values)
                    if column.type
                }

            if isinstance(expression, exp.Unnest) and isinstance(
                offset := expression.args.get("offset"), exp.Identifier
            ):
                result[offset.name] = exp.DType.BIGINT

            return result

        if isinstance(expression, exp.SetOperation):
            return dict(self._get_setop_column_types(expression))

        if isinstance(expression, exp.Selectable):
            return {
                s.alias_or_name: _projected_type(dtype, s)
                for s in expression.selects
                if (dtype := s.type)
            }

        return {}

    def annotate_scope(self, scope: Scope) -> None:
        # Iterate through all the expressions of the current scope in post-order, and annotate
        self.annotate_expression(scope.expression, scope)
        self._fixup_order_by_aliases(scope)

        if self.dialect.QUERY_RESULTS_ARE_STRUCTS and isinstance(scope.expression, exp.Query):
            scope.expression.meta.pop("query_type", None)
            column_types = (
                self._get_setop_column_types(scope.expression)
                if isinstance(scope.expression, exp.SetOperation)
                else (
                    (s.output_name, _projected_type(dtype, s) if (dtype := s.type) else None)
                    for s in scope.expression.selects
                )
            )
            struct_type = exp.DataType(
                this=exp.DType.STRUCT,
                expressions=[
                    exp.ColumnDef(
                        this=exp.to_identifier(name),
                        kind=exp.DataType.build(kind) if kind else None,
                    )
                    for name, kind in column_types
                ],
                nested=True,
            )

            if struct_type.expressions and not any(
                not cd.kind or cd.kind.is_type(exp.DType.UNKNOWN) for cd in struct_type.expressions
            ):
                # We don't use `_set_type` on purpose here. If we annotated the query directly, then
                # using it in other contexts (e.g., ARRAY(<query>)) could result in incorrect type
                # annotations, i.e., it shouldn't be interpreted as a STRUCT value.
                scope.expression.meta["query_type"] = struct_type

    def annotate_expression(
        self,
        expression: exp.Expr,
        scope: Scope | None = None,
    ) -> None:
        """Annotate an expression and its descendants using the supplied scope."""
        stack = [(expression, False)]

        while stack:
            expr, children_annotated = stack.pop()

            if id(expr) in self._visited or (
                not self._overwrite_types and expr.type and not expr.is_type(exp.DType.UNKNOWN)
            ):
                continue  # We've already inferred the expression's type

            if not children_annotated:
                stack.append((expr, True))
                children: t.Iterable[exp.Expr] = expr.iter_expressions()
                if isinstance(expr, LAMBDA_FUNCS):
                    # Push the lambda first so the arguments its parameters depend on pop first
                    children = sorted(children, key=lambda arg: not isinstance(arg, exp.Lambda))
                elif isinstance(expr, exp.Lambda):
                    self._bind_lambda_parameters(expr)
                for child_expr in children:
                    stack.append((child_expr, False))
                continue

            # A rewrite may have moved an already annotated expression across an outer join.
            if scope and expr.meta_get("nonnull"):
                expr.meta.pop("nonnull")

            if scope and isinstance(expr, exp.TableColumn):
                self._annotate_table_column(expr, scope)
                continue

            if scope and isinstance(expr, exp.Column) and expr.table and not expr.is_star:
                source = None
                source_scope: Scope | None = scope
                while source_scope and not source:
                    source = source_scope.sources.get(expr.table)
                    if not source:
                        source_scope = source_scope.parent

                if isinstance(source, exp.Table):
                    source_id = id(source)
                    if source_id not in self._table_column_aliases:
                        column_aliases: dict[str, str] = {}
                        if alias_columns := source.alias_column_names:
                            for alias, name in zip(alias_columns, self.schema.column_names(source)):
                                column_aliases.setdefault(alias, name)
                        self._table_column_aliases[source_id] = (source, column_aliases)

                    physical_name = self._table_column_aliases[source_id][1].get(expr.name)
                    column_expr = (
                        exp.column(physical_name, quoted=True)
                        if physical_name is not None
                        else expr
                    )

                    table_col_type: exp.DataType | exp.DType | None = self.schema.get_column_type(
                        source, column_expr
                    )
                    if isinstance(table_col_type, exp.DataType) and table_col_type.is_type(
                        exp.DType.DECIMAL
                    ):
                        # Projections inherit this type. Keep the shared schema object immutable.
                        table_col_type = table_col_type.copy()
                        table_col_type.meta["declared_decimal"] = True
                    elif (
                        isinstance(table_col_type, exp.DataType)
                        and table_col_type.is_type(exp.DType.UNKNOWN)
                        and source.args.get("pivots")
                    ):
                        table_col_type = (
                            self._get_scope_source_selects(source_scope or scope, expr.table).get(
                                expr.name
                            )
                            or exp.DType.UNKNOWN
                        )

                    self._set_type(expr, table_col_type)
                elif source and source_scope:
                    col_type = self._get_scope_source_selects(source_scope, expr.table).get(
                        expr.name
                    )
                    if col_type:
                        self._set_type(expr, col_type)
                    elif isinstance(source.expression, exp.Unnest):
                        self._set_type(expr, source.expression.type)
                    else:
                        self._set_type(expr, exp.DType.UNKNOWN)
                elif (
                    not source
                    and scope.pivots
                    and (
                        col_type := self._get_scope_source_selects(scope, expr.table).get(expr.name)
                    )
                ):
                    self._set_type(expr, col_type)
                else:
                    self._set_type(expr, exp.DType.UNKNOWN)

                self._restore_dot_parts(expr)

                if expr.type and expr.type.args.get("nullable") is False:
                    if scope.is_null_extended(expr.table):
                        # The schema or an inner projection may share this type.
                        expr.type = expr.type.copy()
                        expr.type.set("nullable", None)
                    else:
                        expr.meta["nonnull"] = True
                continue

            if isinstance(expr, exp.SetOperation):
                self._annotate_set_operation(expr)

            spec = self.expression_metadata.get(expr.__class__)

            if spec and (annotator := spec.get("annotator")):
                annotator(self, expr)
            elif spec and (returns := spec.get("returns")):
                self._set_type(expr, returns)
            else:
                self._set_type(expr, exp.DType.UNKNOWN)

            # Some dialects compute a fresh precision for decimal arithmetic and SUM.
            dtype = expr.type
            if (
                type(expr) in DECIMAL_OPS
                and dtype
                and dtype.is_type(exp.DType.DECIMAL)
                and not dtype.meta_get("declared_decimal")
                and any(
                    arg.type
                    and (
                        arg.type.meta_get("declared_decimal")
                        or (arg.is_type(exp.DType.DECIMAL) and isinstance(arg.unnest(), exp.Cast))
                    )
                    for arg in expr.iter_expressions()
                )
            ):
                expr.type = dtype.copy()
                expr.type.meta["declared_decimal"] = True

            self._restore_dot_parts(expr)

    def _bind_lambda_parameters(self, expression: exp.Lambda) -> None:
        func = expression.parent
        if not isinstance(func, LAMBDA_FUNCS):
            return

        param_types: list[exp.DataType | exp.DType | None]
        if isinstance(func, exp.Reduce):
            # The merge lambda takes the state and an element, the finish lambda the state
            param_types = [func.args["initial"].type, element_type(func.this)]
        elif isinstance(func, exp.ZipWith):
            param_types = [element_type(func.this), element_type(func.expression)]
        elif isinstance(func, exp.ArraySort):
            param_types = [element_type(func.this)] * 2
        else:
            # Some dialects pass the element's position as a second parameter
            param_types = [element_type(func.this), self.dialect.LAMBDA_INDEX_TYPE]

        for param, dtype in zip(expression.expressions, param_types):
            if not isinstance(param, exp.Identifier):
                continue
            if not self._overwrite_types and param.type and not param.is_type(exp.DType.UNKNOWN):
                dtype = param.type
            if not dtype:
                continue

            self._set_type(param, dtype)
            for ref in _parameter_uses(expression, param.name):
                if self._overwrite_types or ref.type is None or ref.is_type(exp.DType.UNKNOWN):
                    self._set_type(ref, dtype)

    def _annotate_table_column(self, expression: exp.TableColumn, scope: Scope) -> None:
        source = scope.sources.get(expression.name)
        column_types = None
        if any(pivot.alias == expression.name for pivot in scope.pivots):
            column_types = self._get_scope_source_selects(scope, expression.name)
        elif isinstance(source, Scope):
            if (query_type := source.expression.meta_get("query_type")) and query_type.is_type(
                exp.DType.STRUCT
            ):
                self._set_type(expression, query_type)
                return
        elif isinstance(source, exp.Table) and isinstance(self.schema, MappingSchema):
            column_types = self.schema.find(source, raise_on_missing=False, ensure_data_types=True)

        if (
            isinstance(column_types, dict)
            and column_types
            and all(
                kind is not None
                and not exp.DataType.build(kind, copy=False).is_type(exp.DType.UNKNOWN)
                for kind in column_types.values()
            )
        ):
            self._set_type(
                expression,
                exp.DataType(
                    this=exp.DType.STRUCT,
                    expressions=[
                        exp.ColumnDef(
                            this=exp.to_identifier(str(name)), kind=exp.DataType.build(kind)
                        )
                        for name, kind in column_types.items()
                    ],
                    nested=True,
                ),
            )
        else:
            self._set_type(expression, exp.DType.UNKNOWN)

    def _restore_dot_parts(self, expr: exp.Expr) -> None:
        # Dot access into semi-structured values is a case sensitive data lookup, i.e. the
        # engine doesn't resolve the keys as identifiers, so we undo their normalization.
        dot_parts = expr.meta_get("dot_parts")
        if not dot_parts or not expr.is_type(exp.DType.JSON, exp.DType.MAP, exp.DType.VARIANT):
            if dot_parts:
                # A struct field can itself contain semi-structured data. Resolve each
                # struct access before deciding whether the remaining keys are identifiers.
                if expr.is_type(exp.DType.STRUCT) and isinstance(expr.parent, exp.Dot):
                    expr.parent.meta["dot_parts"] = dot_parts[1:]
                if expr.type is None or expr.is_type(exp.DType.UNKNOWN):
                    return
                expr.meta.pop("dot_parts", None)
            return

        parent = expr.parent
        for part in dot_parts:
            if not isinstance(parent, exp.Dot):
                break

            identifier = parent.expression
            if isinstance(identifier, exp.Identifier):
                # Rename in place to preserve the identifier's meta, e.g. token positions
                identifier.set("this", part)
                identifier.set("quoted", True)
            else:
                identifier.replace(exp.to_identifier(part, quoted=True))

            parent = parent.parent

        expr.meta.pop("dot_parts", None)

    def _fixup_order_by_aliases(self, scope: Scope) -> None:
        query = scope.expression
        if not isinstance(query, exp.Query):
            return

        order = query.args.get("order")
        if not order:
            return

        # Build alias -> type map from fully-annotated projections (last match wins,
        # consistent with how _expand_alias_refs handles duplicate aliases).
        alias_types: dict[str, exp.DataType | exp.DType] = {}
        for sel in query.selects:
            if (
                isinstance(sel, exp.Alias)
                and sel.this.type
                and not sel.this.is_type(exp.DType.UNKNOWN)
            ):
                alias_types[sel.alias] = sel.this.type

        if not alias_types:
            return

        for ordered in order.expressions:
            alias_cols = [
                c for c in ordered.find_all(exp.Column) if not c.table and c.name in alias_types
            ]
            for col in alias_cols:
                self._set_type(col, alias_types[col.name])

            if alias_cols:
                for node in ordered.walk(prune=lambda n: isinstance(n, exp.Subquery)):
                    if not isinstance(node, (exp.Column, exp.Literal)):
                        self._visited.pop(id(node), None)
                self.annotate_expression(ordered, scope)

    def _maybe_coerce(
        self,
        type1: exp.DataType | exp.DType,
        type2: exp.DataType | exp.DType,
    ) -> exp.DataType | exp.DType:
        """
        Returns type2 if type1 can be coerced into it, otherwise type1.

        If either type is parameterized (e.g. DECIMAL(18, 2) contains two parameters),
        we assume type1 does not coerce into type2, so we also return it in this case.
        """
        if isinstance(type1, exp.DataType):
            if type1.expressions or not isinstance(type1.this, exp.DType):
                return type1
            type1_value = type1.this
        else:
            type1_value = type1

        if isinstance(type2, exp.DataType):
            if type2.expressions or not isinstance(type2.this, exp.DType):
                return type2
            type2_value = type2.this
        else:
            type2_value = type2

        # We propagate the UNKNOWN type upwards if found
        if exp.DType.UNKNOWN in (type1_value, type2_value):
            return exp.DType.UNKNOWN

        if type1_value == exp.DType.NULL:
            return type2_value
        if type2_value == exp.DType.NULL:
            return type1_value

        return type2_value if type2_value in self.coerces_to.get(type1_value, {}) else type1_value

    def _get_setop_column_types(
        self, expression: exp.SetOperation
    ) -> list[tuple[str, exp.DataType | exp.DType]]:
        return self._setop_column_types.get(id(expression), [])

    def _annotate_set_operation(self, expression: exp.SetOperation) -> None:
        # The expression annotation pass visits children first, including when a scope is
        # annotated independently. Preserve duplicate names until positional matching is done.
        operands: list[list[tuple[str, exp.DataType | exp.DType]]] = []
        for operand in (expression.this.unnest(), expression.expression.unnest()):
            if isinstance(operand, exp.SetOperation):
                operands.append(self._setop_column_types.pop(id(operand), []))
            else:
                operands.append(
                    [(s.alias_or_name, s.type or exp.DType.UNKNOWN) for s in operand.selects]
                )
        left, right = operands

        columns: list[tuple[str, exp.DataType | exp.DType]] = []
        if left and right:
            if expression.args.get("by_name"):
                left_types = dict(left)
                right_types = dict(right)
                if on := expression.args.get("on"):
                    names = [column.name for column in on]
                elif expression.kind == "INNER":
                    names = [name for name in left_types if name in right_types]
                elif expression.side == "LEFT":
                    names = list(left_types)
                else:
                    names = list({**left_types, **right_types})

                # Missing columns are NULL-filled, preserving the other operand's type.
                columns = [
                    (
                        name,
                        self._maybe_coerce(
                            left_types.get(name, exp.DType.NULL),
                            right_types.get(name, exp.DType.NULL),
                        ),
                    )
                    for name in names
                ]
            elif len(left) == len(right):
                columns = [
                    (name, self._maybe_coerce(left_type, right_type))
                    for (name, left_type), (_, right_type) in zip(left, right)
                ]

        self._setop_column_types[id(expression)] = [
            (name, _projected_type(dtype)) for name, dtype in columns
        ]

    def _get_unpivot_column_types(
        self, pivot: exp.Pivot, src_types: dict[str, exp.DataType | exp.DType]
    ) -> dict[str, exp.DataType | exp.DType]:
        new_types: dict[str, exp.DataType | exp.DType] = {}

        for field in pivot.fields:
            field_col = field.this
            first = seq_get(field.expressions, 0)

            if isinstance(first, exp.PivotAlias) and (alias_node := first.args.get("alias")):
                new_types[field_col.name] = alias_node.type
                in_src = first.this
            else:
                new_types[field_col.name] = exp.DType.VARCHAR.into_expr()
                in_src = first

            in_cols = in_src.expressions if isinstance(in_src, exp.Tuple) else [in_src]
            val_expr = seq_get(pivot.expressions, 0)
            val_cols = (
                val_expr.expressions if isinstance(val_expr, exp.Tuple) else pivot.expressions[:1]
            )
            for val_col, in_col in zip(val_cols, in_cols):
                # A chained operator's IN-list may name columns an earlier operator
                # produced, which carry no annotation of their own
                in_type = in_col.type
                if not in_type or in_type.is_type(exp.DType.UNKNOWN):
                    in_type = src_types.get(in_col.output_name) or in_type
                new_types[val_col.output_name] = in_type

        return {
            name: type_
            for name in pivot.output_columns(src_types)
            if (type_ := new_types.get(name) or src_types.get(name))
        }

    def _get_pivot_column_types(
        self, pivot: exp.Pivot, src_types: dict[str, exp.DataType | exp.DType]
    ) -> dict[str, exp.DataType | exp.DType]:
        first_field = seq_get(pivot.fields, 0)
        if not isinstance(first_field, exp.In):
            raise OptimizeError(f"Expected In expression for pivot field, got {type(first_field)}")

        if pivot.args.get("columns") == []:
            excluded = {column.name for column in pivot.find_all(exp.Column)}
            passthrough = [name for name in src_types if name not in excluded]
            aliases = pivot.alias_column_names
            return {
                seq_get(aliases, i) or name: src_types[name] for i, name in enumerate(passthrough)
            }

        pivot_constants = first_field.expressions

        # The first agg_cols_offset entries are source columns that pass through the PIVOT unchanged;
        # the rest are the aggregated columns, one per combination of IN value and aggregate function.
        output_to_src = pivot.output_columns(src_types)

        # Output types may be requested before the PIVOT itself has been annotated.
        agg_types: list[exp.DataType | None] = []
        for agg in pivot.expressions:
            if not agg.type or agg.is_type(exp.DType.UNKNOWN):
                agg = agg.copy()
                for column in agg.find_all(exp.Column):
                    self._set_type(column, src_types.get(column.name))
                self.annotate_expression(agg)
            agg_types.append(agg.this.type if isinstance(agg, exp.Alias) else agg.type)
        agg_cols_offset = len(output_to_src) - len(pivot_constants) * len(agg_types)
        if agg_cols_offset < 0:
            raise OptimizeError(f"Negative pivot column offset: {agg_cols_offset}")

        output_names = list(output_to_src)
        new_types: dict[str, exp.DataType | exp.DType] = {}

        for name in output_names[:agg_cols_offset]:
            if type_ := src_types.get(output_to_src[name]):
                new_types[name] = type_

        for name, agg_type in zip(
            output_names[agg_cols_offset:],
            (a for _ in pivot_constants for a in agg_types),
        ):
            if agg_type:
                new_types[name] = agg_type

        return new_types

    def _annotate_binary(self, expression: B) -> B:
        left, right = expression.left, expression.right
        if not left or not right:
            expression_sql = expression.sql(self.dialect)
            logger.warning(f"Failed to annotate badly formed binary expression: {expression_sql}")
            self._set_type(expression, None)
            return expression

        left_type = left.type.this if left.type else exp.DType.UNKNOWN
        right_type = right.type.this if right.type else exp.DType.UNKNOWN

        operand_types = (left_type, right_type)

        # TODO (mypyc): should be isinstance(expression, (exp.Connector, exp.Predicate)) but
        # mypyc narrows the variable to the first type in a tuple/or isinstance check when
        # the types are sibling @trait classes, rejecting instances of the second type.
        if issubclass(type(expression), (exp.Connector, exp.Predicate)):
            self._set_type(expression, exp.DType.BOOLEAN)
        elif (coercion := self.binary_coercions.get(operand_types)) is not None:
            self._set_type(expression, coercion(left, right))
        elif operand_types in DATE_INTERVAL_PAIRS:
            interval = right if right_type == exp.DType.INTERVAL else left
            self._set_type(expression, _date_interval_type(interval, self.dialect))
        else:
            self._annotate_by_args(expression, left, right)

        if isinstance(expression, exp.Is) or (
            left.meta_get("nonnull") is True and right.meta_get("nonnull") is True
        ):
            expression.meta["nonnull"] = True

        return expression

    def _annotate_unary(self, expression: E) -> E:
        if isinstance(expression, exp.Not):
            self._set_type(expression, exp.DType.BOOLEAN)
        else:
            self._set_type(expression, expression.this.type)

        if expression.this.meta_get("nonnull") is True:
            expression.meta["nonnull"] = True

        return expression

    def _annotate_literal(
        self,
        expression: exp.Literal,
    ) -> exp.Literal:
        if expression.is_string:
            self._set_type(expression, exp.DType.VARCHAR)
        elif expression.is_int:
            self._set_type(expression, self.dialect.int_literal_type(expression))
        else:
            self._set_type(expression, self.dialect.decimal_literal_type(expression.this))

        expression.meta["nonnull"] = True

        return expression

    def _annotate_by_args(
        self,
        expression: E,
        *args: str | exp.Expr,
        promote: bool = False,
        array: bool = False,
    ) -> E:
        literal_type = None
        non_literal_type = None
        nested_type = None

        for arg in args:
            if isinstance(arg, str):
                expressions = expression.args.get(arg)
            else:
                expressions = arg

            for expr in ensure_list(expressions):
                expr_type = expr.type

                if expr_type is None or expr_type.is_type(exp.DType.UNKNOWN):
                    self._set_type(expression, exp.DType.UNKNOWN)
                    return expression

                if nested_type:
                    # Only resolve ARRAY<NULL>; preserve existing coercion for other nested types.
                    if (
                        nested_type.is_type(exp.DType.ARRAY)
                        and nested_type.expressions
                        and nested_type.expressions[0].is_type(exp.DType.NULL)
                        and expr_type.is_type(exp.DType.ARRAY)
                        and expr_type.expressions
                    ):
                        nested_type = expr_type
                    continue

                # Prefer the first nested data type, resolving ARRAY<NULL> from later arrays.
                if expr_type.args.get("nested"):
                    nested_type = expr_type
                elif isinstance(expr, exp.Literal):
                    literal_type = self._maybe_coerce(literal_type or expr_type, expr_type)
                else:
                    non_literal_type = self._maybe_coerce(non_literal_type or expr_type, expr_type)

        result_type = None

        if nested_type:
            result_type = nested_type
        elif literal_type and non_literal_type:
            if self.dialect.PRIORITIZE_NON_LITERAL_TYPES:
                literal_this_type = (
                    literal_type.this if isinstance(literal_type, exp.DataType) else literal_type
                )
                non_literal_this_type = (
                    non_literal_type.this
                    if isinstance(non_literal_type, exp.DataType)
                    else non_literal_type
                )
                if (
                    literal_this_type in exp.DataType.INTEGER_TYPES
                    and non_literal_this_type in exp.DataType.INTEGER_TYPES
                ) or (
                    literal_this_type in exp.DataType.REAL_TYPES
                    and non_literal_this_type in exp.DataType.REAL_TYPES
                ):
                    result_type = non_literal_type

            if result_type is None:
                result_type = self._maybe_coerce(non_literal_type, literal_type)
        else:
            result_type = (
                literal_type or non_literal_type or (exp.DType.NULL if array else exp.DType.UNKNOWN)
            )

        self._set_type(expression, result_type)

        if promote:
            this_type = result_type.this if isinstance(result_type, exp.DataType) else result_type
            if this_type in exp.DataType.INTEGER_TYPES and this_type != exp.DType.BIGNUM:
                self._set_type(expression, exp.DType.BIGINT)
            elif this_type in exp.DataType.FLOAT_TYPES:
                self._set_type(expression, exp.DType.DOUBLE)

        if array and not expression.is_type(exp.DType.UNKNOWN):
            self._set_type(
                expression,
                exp.DataType(this=exp.DType.ARRAY, expressions=[expression.type], nested=True),
            )

        return expression

    def _annotate_timeunit(
        self, expression: exp.TimeUnit | exp.DateTrunc
    ) -> exp.TimeUnit | exp.DateTrunc:
        datatype: exp.DataType | exp.DType
        if expression.this.type.this in exp.DataType.TEXT_TYPES:
            datatype = _coerce_date_literal(expression.this, expression.unit)
        elif expression.this.type.this in exp.DataType.TEMPORAL_TYPES:
            datatype = _coerce_date(expression.this, expression.unit)
        else:
            datatype = exp.DType.UNKNOWN

        self._set_type(expression, datatype)
        return expression

    def _annotate_bracket(self, expression: exp.Bracket) -> exp.Bracket:
        bracket_arg = expression.expressions[0].unnest()
        this = expression.this

        if isinstance(bracket_arg, exp.Slice):
            self._set_type(expression, this.type)
        elif this.type.is_type(exp.DType.ARRAY):
            self._set_type(expression, seq_get(this.type.expressions, 0))
        elif isinstance(this, (exp.Map, exp.VarMap)) and bracket_arg in this.keys:
            index = this.keys.index(bracket_arg)
            value = seq_get(this.values, index)
            self._set_type(expression, value.type if value else None)
        elif this.is_type(exp.DType.MAP):
            self._set_type(expression, seq_get(this.type.expressions, 1))
        elif (
            this.is_type(exp.DType.STRUCT) and (key := exp.unwrap_text_casts(bracket_arg)).is_string
        ):

            def field_name(name: str) -> str:
                return self.dialect.normalize_identifier(exp.to_identifier(name, quoted=True)).name

            name = field_name(key.name)
            field = next(
                (
                    f
                    for f in this.type.expressions
                    if isinstance(f, exp.ColumnDef) and field_name(f.name) == name
                ),
                None,
            )
            self._set_type(expression, field.kind if field else None)
        elif this.is_type(exp.DType.STRUCT) and bracket_arg.is_int:
            index = bracket_arg.to_py() - expression.index_offset
            field = seq_get(this.type.expressions, index) if index >= 0 else None
            self._set_type(expression, field.kind if isinstance(field, exp.ColumnDef) else field)
        else:
            self._set_type(expression, exp.DType.UNKNOWN)

        return expression

    def _annotate_div(
        self, expression: exp.Div, *, coerce_integer_operands: bool = False
    ) -> exp.Div:
        left, right = expression.left, expression.right
        left_type = left.type.this if left.type else exp.DType.UNKNOWN
        right_type = right.type.this if right.type else exp.DType.UNKNOWN

        if (
            expression.args.get("typed")
            and left_type in exp.DataType.INTEGER_TYPES
            and right_type in exp.DataType.INTEGER_TYPES
        ):
            self._set_type(
                expression,
                self._maybe_coerce(left_type, right_type)
                if coerce_integer_operands
                else exp.DType.BIGINT,
            )
        elif (
            self.dialect.PRIORITIZE_NON_LITERAL_TYPES
            and left_type in exp.DataType.REAL_TYPES
            and right_type in exp.DataType.REAL_TYPES
            and _is_div_literal_operand(left) != _is_div_literal_operand(right)
        ):
            self._set_type(expression, right_type if _is_div_literal_operand(left) else left_type)
        else:
            self._set_type(expression, self._maybe_coerce(left_type, right_type))
            if expression.type and expression.type.this not in exp.DataType.REAL_TYPES:
                self._set_type(expression, self._maybe_coerce(expression.type, exp.DType.DOUBLE))

        return expression

    def _annotate_dot(self, expression: exp.Dot) -> exp.Dot:
        self._set_type(expression, None)

        # Propagate type from qualified UDF calls (e.g., db.my_udf(...))
        if isinstance(expression.expression, exp.Anonymous):
            self._set_type(expression, expression.expression.type)
            return expression

        this_type = expression.this.type

        if this_type and this_type.is_type(exp.DType.STRUCT):
            for e in this_type.expressions:
                if e.name == expression.expression.name:
                    self._set_type(expression, e.kind)
                    break

        return expression

    def _annotate_explode(self, expression: exp.Explode) -> exp.Explode:
        input_type = expression.this.type
        if input_type and input_type.is_type(exp.DType.ARRAY):
            self._set_type(expression, seq_get(input_type.expressions, 0))
        else:
            self._set_type(expression, None)
        return expression

    def _annotate_unnest(self, expression: exp.Unnest) -> exp.Unnest:
        child = seq_get(expression.expressions, 0)

        if child and child.is_type(exp.DType.ARRAY):
            expr_type = seq_get(child.type.expressions, 0)
        else:
            expr_type = None

        self._set_type(expression, expr_type)
        return expression

    def _annotate_subquery(self, expression: exp.Subquery) -> exp.Subquery:
        # For scalar subqueries (subqueries with a single projection), infer the type
        # from that single projection. This allows type propagation in cases like:
        # SELECT (SELECT 1 AS c) AS c
        query = expression.unnest()

        if isinstance(query, exp.Query):
            if query.args.get("kind") == "STRUCT":
                self._set_type(expression, query.meta_get("query_type"))
                return expression
            selects = query.selects
            if len(selects) == 1:
                self._set_type(expression, selects[0].type)
                return expression

        self._set_type(expression, exp.DType.UNKNOWN)
        return expression

    def _annotate_struct_value(self, expression: exp.Expr) -> exp.DataType | None | exp.ColumnDef:
        # Case: STRUCT(key AS value)
        this: exp.Expr | None = None
        kind = expression.type

        if alias := expression.args.get("alias"):
            this = alias.copy()
        elif isinstance(expression, exp.Dot):
            # Qualified function calls can also be represented as Dot.
            if isinstance(expression.expression, exp.Identifier):
                # Case: STRUCT(expr.field), e.g. STRUCT(CAST(x AS STRUCT<f INT>).f)
                this = expression.expression.copy()
        elif expression.expression:
            # Case: STRUCT(key = value) or STRUCT(key := value)
            this = expression.this.copy()
            kind = expression.expression.type
        elif isinstance(expression, exp.Column):
            # Case: STRUCT(c)
            this = expression.this.copy()

        if kind and kind.is_type(exp.DType.UNKNOWN):
            return None

        if this:
            return exp.ColumnDef(this=this, kind=kind)

        return kind

    def _annotate_struct(self, expression: exp.Struct) -> exp.Struct:
        expressions = []
        for expr in expression.expressions:
            struct_field_type = self._annotate_struct_value(expr)
            if struct_field_type is None:
                self._set_type(expression, None)
                return expression

            expressions.append(struct_field_type)

        self._set_type(
            expression,
            exp.DataType(this=exp.DType.STRUCT, expressions=expressions, nested=True),
        )
        return expression

    @t.overload
    def _annotate_map(self, expression: exp.Map) -> exp.Map: ...

    @t.overload
    def _annotate_map(self, expression: exp.VarMap) -> exp.VarMap: ...

    def _annotate_map(self, expression):
        keys = expression.args.get("keys")
        values = expression.args.get("values")

        map_type = exp.DataType(this=exp.DType.MAP)
        if isinstance(keys, exp.Array) and isinstance(values, exp.Array):
            key_type = seq_get(keys.type.expressions, 0)
            value_type = seq_get(values.type.expressions, 0)

            if (
                not key_type
                or key_type.is_type(exp.DType.UNKNOWN)
                or not value_type
                or value_type.is_type(exp.DType.UNKNOWN)
            ):
                self._set_type(expression, exp.DType.UNKNOWN)
                return expression

            map_type.set("expressions", [key_type, value_type])
            map_type.set("nested", True)

        self._set_type(expression, map_type)
        return expression

    def _annotate_to_map(self, expression: exp.ToMap) -> exp.ToMap:
        map_type = exp.DataType(this=exp.DType.MAP)
        arg = expression.this
        if arg.is_type(exp.DType.STRUCT):
            for coldef in arg.type.expressions:
                kind = coldef.kind
                if kind != exp.DType.UNKNOWN:
                    map_type.set("expressions", [exp.DType.VARCHAR.into_expr(), kind])
                    map_type.set("nested", True)
                    break

        self._set_type(expression, map_type)
        return expression

    def _annotate_extract(self, expression: exp.Extract) -> exp.Extract:
        part = expression.name
        if part == "TIME":
            self._set_type(expression, exp.DType.TIME)
        elif part == "DATE":
            self._set_type(expression, exp.DType.DATE)
        elif part == "DATETIME":
            self._set_type(expression, exp.DType.DATETIME)
        elif part in BIGINT_EXTRACT_DATE_PARTS:
            self._set_type(expression, exp.DType.BIGINT)
        else:
            self._set_type(expression, exp.DType.INT)
        return expression

    def _annotate_within_group(self, expression: exp.WithinGroup) -> exp.WithinGroup:
        if isinstance(expression.this, exp.PercentileDisc):
            order = expression.args.get("expression")
            order_expressions = order and order.expressions
            sort_type = order_expressions[0].this.type if order_expressions else exp.DType.UNKNOWN
            self._set_type(expression, sort_type)
            return expression

        return self._annotate_by_args(expression, "this")

    def _annotate_by_array_element(self, expression: exp.Expr) -> exp.Expr:
        array_arg = expression.this
        if array_arg.type.is_type(exp.DType.ARRAY):
            element_type = seq_get(array_arg.type.expressions, 0) or exp.DType.UNKNOWN
            self._set_type(expression, element_type)
        else:
            self._set_type(expression, exp.DType.UNKNOWN)

        return expression

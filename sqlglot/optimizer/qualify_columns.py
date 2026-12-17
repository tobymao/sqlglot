from __future__ import annotations

import itertools
import re
import typing as t
from collections import Counter

from sqlglot import alias, exp
from sqlglot.dialects.dialect import AliasPrecedence, Dialect, DialectType, UsingColumnOrder
from sqlglot.errors import OptimizeError, ParseError, highlight_sql
from sqlglot.helper import tsort
from sqlglot.optimizer.annotate_types import TypeAnnotator
from sqlglot.optimizer.helpers import is_implicit_group_by_all, is_table_pseudocolumn
from sqlglot.optimizer.resolver import Resolver
from sqlglot.optimizer.scope import (
    Scope,
    build_scope,
    find_all_in_scope,
    find_in_scope,
    traverse_scope,
    walk_in_scope,
)
from sqlglot.optimizer.simplify import simplify_parens
from sqlglot.schema import Schema, ensure_schema

if t.TYPE_CHECKING:
    from sqlglot._typing import E
    from collections.abc import Iterable


GROUPING_CONTAINERS = (exp.Group, exp.GroupingSets, exp.Cube, exp.Rollup, exp.Tuple, exp.Paren)


def qualify_columns(
    expression: E,
    schema: dict[str, object] | Schema,
    expand_alias_refs: bool = True,
    expand_stars: bool = True,
    allow_partial_qualification: bool = False,
    dialect: DialectType = None,
    max_nodes: int = -1,
) -> E:
    """
    Rewrite sqlglot AST to have fully qualified columns.

    Example:
        >>> import sqlglot
        >>> schema = {"tbl": {"col": "INT"}}
        >>> expression = sqlglot.parse_one("SELECT col FROM tbl")
        >>> qualify_columns(expression, schema).sql()
        'SELECT tbl.col AS col FROM tbl'

    Args:
        expression: Expr to qualify.
        schema: Database schema.
        expand_alias_refs: Whether to expand references to aliases.
        expand_stars: Whether to expand star queries. This is a necessary step
            for most of the optimizer's rules to work; do not set to False unless you
            know what you're doing!
        allow_partial_qualification: Whether to allow partial qualification.

    Returns:
        The qualified expression.

    Notes:
        - A source may carry a chain of (UN)PIVOT operators; each one is resolved against
          the output of the one before it, and the last one's alias names the result
        - Alias expansion requires known source columns when an input column could shadow
          the alias. An unresolved collision raises an OptimizeError.
    """
    schema = ensure_schema(schema, dialect=dialect)
    annotator = TypeAnnotator(schema)
    dialect = schema.dialect or Dialect()
    pseudocolumns = dialect.PSEUDOCOLUMNS
    convert_dots_early = expand_alias_refs and dialect.PREFER_PROJECTION_ALIASES_IN_DOT_PATHS
    expand_forward = expand_alias_refs and dialect.SUPPORTS_FORWARD_ALIAS_REFS
    prepare_projection_aliases = convert_dots_early or expand_forward

    # Qualified scopes that still lack types, in traversal order (sources precede dependents)
    unannotated_scopes: list[Scope] = []

    for scope in traverse_scope(expression):
        if dialect.PREFER_CTE_ALIAS_COLUMN:
            pushdown_cte_alias_columns(scope)

        scope_expression = scope.expression
        is_select = isinstance(scope_expression, exp.Select)

        _separate_pseudocolumns(scope, dialect)

        resolver = Resolver(scope, schema)

        _qualify_comprehensions(scope, resolver)

        _pop_table_column_aliases(scope.ctes)
        _pop_table_column_aliases(scope.derived_tables)

        using_column_tables, using_columns = _expand_using(scope, resolver)

        if prepare_projection_aliases:
            if convert_dots_early:
                _convert_columns_to_dots(scope, resolver, prefer_projection_aliases=True)
            if expand_forward:
                _expand_forward_alias_refs(scope, resolver, max_nodes)

        if dialect.FORCE_EARLY_ALIAS_REF_EXPANSION and expand_alias_refs:
            _expand_alias_refs(
                scope,
                resolver,
                dialect,
                expand_only_groupby=dialect.EXPAND_ONLY_GROUP_ALIAS_REF,
                max_nodes=max_nodes,
            )

        if not convert_dots_early:
            _convert_columns_to_dots(scope, resolver)

        _qualify_columns(
            scope,
            resolver,
            allow_partial_qualification=allow_partial_qualification,
        )

        # Refresh classification caches: a column just qualified in place may have been cached as external
        scope.clear_column_cache()

        if is_select and expand_stars:
            _expand_stars(
                scope,
                resolver,
                using_column_tables,
                using_columns,
                pseudocolumns,
                annotator,
                unannotated_scopes,
            )

        # HAVING precedence can depend on positional GROUP BY targets within a star.
        if expand_alias_refs:
            _expand_alias_refs(scope, resolver, dialect, max_nodes=max_nodes)

        if is_select:
            qualify_outputs(scope, dialect=dialect)

        _expand_group_by(scope, dialect)

        # DISTINCT ON and ORDER BY follow the same rules (tested in DuckDB, Postgres, ClickHouse)
        # https://www.postgresql.org/docs/current/sql-select.html#SQL-DISTINCT
        _expand_order_by_and_distinct_on(scope, resolver, using_column_tables)

        if dialect.ANNOTATE_ALL_SCOPES:
            annotator.annotate_scope(scope)
        elif dialect.SUPPORTS_STRUCT_STAR_EXPANSION:
            unannotated_scopes.append(scope)

    return expression


def validate_qualify_columns(expression: E, sql: str | None = None) -> E:
    """Raise an `OptimizeError` if any columns aren't qualified"""
    all_unqualified_columns = []
    for scope in traverse_scope(expression):
        if isinstance(scope.expression, exp.Select):
            unqualified_columns = scope.unqualified_columns

            if scope.external_columns and not scope.is_correlated_subquery and not scope.pivots:
                column = scope.external_columns[0]
                for_table = f" for table: '{column.table}'" if column.table else ""
                line = column.this.meta_get("line")
                col = column.this.meta_get("col")
                start = column.this.meta_get("start")
                end = column.this.meta_get("end")

                error_msg = f"Column '{column.name}' could not be resolved{for_table}."
                if line and col:
                    error_msg += f" Line: {line}, Col: {col}"
                if sql and start is not None and end is not None:
                    formatted_sql = highlight_sql(sql, [(start, end)])[0]
                    error_msg += f"\n  {formatted_sql}"

                raise OptimizeError(error_msg)

            all_unqualified_columns.extend(unqualified_columns)

    if all_unqualified_columns:
        first_column = all_unqualified_columns[0]
        line = first_column.this.meta_get("line")
        col = first_column.this.meta_get("col")
        start = first_column.this.meta_get("start")
        end = first_column.this.meta_get("end")

        error_msg = f"Ambiguous column '{first_column.name}'"
        if line and col:
            error_msg += f" (Line: {line}, Col: {col})"
        if sql and start is not None and end is not None:
            formatted_sql = highlight_sql(sql, [(start, end)])[0]
            error_msg += f"\n  {formatted_sql}"

        raise OptimizeError(error_msg)

    return expression


def _separate_pseudocolumns(scope: Scope, dialect: Dialect) -> None:
    pseudocolumns = dialect.PSEUDOCOLUMNS
    if not pseudocolumns:
        return

    has_pseudocolumns = False
    scope_expression = scope.expression

    for column in scope.columns:
        name = column.name.upper()
        if name in pseudocolumns and dialect.pseudocolumn_in_scope(name, column, scope_expression):
            column.replace(exp.Pseudocolumn(**column.args))
            has_pseudocolumns = True

    if has_pseudocolumns:
        scope.clear_cache()


def _pop_table_column_aliases(derived_tables: Iterable[exp.Expr]) -> None:
    """
    Remove table column aliases.

    For example, `col1` and `col2` will be dropped in SELECT ... FROM (SELECT ...) AS foo(col1, col2)
    """
    for derived_table in derived_tables:
        if isinstance(derived_table.parent, exp.With) and derived_table.parent.recursive:
            continue
        table_alias = derived_table.args.get("alias")
        if table_alias and not isinstance(derived_table.this.unnest(), (exp.Pivot, exp.Values)):
            table_alias.set("columns", None)


def _expand_using(scope: Scope, resolver: Resolver) -> tuple[dict[str, t.Any], list[str]]:
    columns = {}

    def _update_source_columns(source_name: str) -> None:
        for column_name in resolver.get_source_columns(source_name):
            if column_name not in columns:
                columns[column_name] = source_name

    joins = list(scope.find_all(exp.Join))
    if not joins:
        return {}, []

    names = {join.alias_or_name for join in joins}
    ordered = [key for key in scope.selected_sources if key not in names]

    if names and not ordered:
        raise OptimizeError(f"Joins {names} missing source table {scope.expression}")

    # Mapping of automatically joined column names to an ordered set of source names (dict).
    column_tables: dict[str, dict[str, t.Any]] = {}

    # USING columns to list first in star expansion, each join's columns preceding those of earlier
    # joins; empty when they keep their position
    using_columns: list[str] = []

    if not any(join.args.get("using") or join.method == "NATURAL" for join in joins):
        return column_tables, using_columns

    for source_name in ordered:
        _update_source_columns(source_name)

    column_order = resolver.dialect.USING_COLUMN_ORDER
    move_using_columns = column_order is not UsingColumnOrder.IN_PLACE

    for i, join in enumerate(joins):
        source_table = ordered[-1]
        if source_table:
            _update_source_columns(source_table)

        join_table = join.alias_or_name
        ordered.append(join_table)

        join_columns = resolver.get_source_columns(join_table)

        using = join.args.get("using")
        if not (using or join.args.get("on") or join.method or join.side or join.kind):
            # `,` has lower precedence than JOIN, so `a, b JOIN c USING (k)` is `a, (b JOIN c USING (k))`
            # and k should only move ahead of b's columns, not a's. That isn't modeled, so after a comma
            # join the USING columns stay in place
            move_using_columns = False

        # The order in which the left side outputs its columns
        left_columns = using_columns + [c for c in columns if c not in using_columns]

        if using is None and join.method == "NATURAL":
            # A NATURAL JOIN is a USING join over the columns common to both sides, in the
            # order the left side outputs them; when those can't be determined (unknown schema,
            # no common columns), NATURAL stays
            if columns and "*" not in columns and join_columns and "*" not in join_columns:
                using = [
                    exp.to_identifier(column_name)
                    for column_name in left_columns
                    if column_name in join_columns
                ]
                if using:
                    join.set("method", None)
        if not using:
            continue

        conditions = []
        using_identifier_count = len(using)
        is_semi_or_anti_join = join.is_semi_or_anti_join

        if move_using_columns:
            join_keys = [identifier.name for identifier in using]
            if column_order is UsingColumnOrder.LEFT_TABLE:
                join_keys = [name for name in left_columns if name in join_keys]
            using_columns = join_keys + [name for name in using_columns if name not in join_keys]

        for identifier in using:
            identifier = identifier.name
            table = columns.get(identifier)

            if not table or identifier not in join_columns:
                if (columns and "*" not in columns) and join_columns:
                    raise OptimizeError(f"Cannot automatically join: {identifier}")

            table = table or source_table

            if tables := column_tables.get(identifier):
                lhs: exp.Expr = exp.func(
                    "coalesce",
                    *[exp.column(identifier, table=t) for t in tables],
                )
            elif i == 0 or using_identifier_count == 1:
                lhs = exp.column(identifier, table=table)
            else:
                coalesce_columns = [
                    exp.column(identifier, table=t)
                    for t in ordered[:-1]
                    if identifier in resolver.get_source_columns(t)
                ]
                if len(coalesce_columns) > 1:
                    lhs = exp.func("coalesce", *coalesce_columns)
                else:
                    lhs = exp.column(identifier, table=table)

            conditions.append(lhs.eq(exp.column(identifier, table=join_table)))

            # Do not update the dict if this was a SEMI/ANTI join in
            # order to avoid generating COALESCE columns for this join pair
            if not is_semi_or_anti_join:
                # Set all values in the dict to None, because we only
                # care about the key ordering
                tables = column_tables.setdefault(identifier, {})
                if table not in tables:
                    tables[table] = None
                if join_table not in tables:
                    tables[join_table] = None

        join.set("using", None)
        join.set("on", exp.and_(*conditions, copy=False))

    if column_tables:
        for column in scope.columns:
            if not column.table and column.name in column_tables:
                tables = column_tables[column.name]
                coalesce_args = [exp.column(column.name, table=table) for table in tables]
                replacement: exp.Expr = exp.func("coalesce", *coalesce_args)

                if isinstance(column.parent, exp.Select):
                    # Ensure the USING column keeps its name if it's projected
                    replacement = alias(replacement, alias=column.name, copy=False)
                elif isinstance(column.parent, exp.Struct):
                    # Ensure the USING column keeps its name if it's an anonymous STRUCT field
                    replacement = exp.PropertyEQ(
                        this=exp.to_identifier(column.name), expression=replacement
                    )

                scope.replace(column, replacement)

    return column_tables, using_columns


def _check_max_nodes(size: int, max_nodes: int) -> None:
    if size > max_nodes:
        message = f"Maximum number of AST nodes ({max_nodes}) exceeded during alias expansion"
        raise ParseError.new(message, description=message)


def _expand_forward_alias_refs(scope: Scope, resolver: Resolver, max_nodes: int = -1) -> None:
    expression = scope.expression
    if not isinstance(expression, exp.Select) or len(expression.selects) < 2:
        return

    selects = expression.selects
    aliases = {s.alias: i for i, s in enumerate(selects) if isinstance(s, exp.Alias)}
    if not aliases:
        return

    references: dict[int, list[tuple[exp.Column, int]]] = {}
    self_references = []
    for i, projection in enumerate(selects):
        for column in walk_in_scope(projection, prune=lambda n: n.is_star):
            if not isinstance(column, exp.Column) or column.table:
                continue
            target = aliases.get(column.name)
            if target is None:
                continue
            if column.name == projection.alias:
                self_references.append(column)
            else:
                references.setdefault(i, []).append((column, target))

    if not references and not self_references:
        return

    try:
        order = tsort({i: {target for _, target in columns} for i, columns in references.items()})
    except ValueError as e:
        raise OptimizeError("Cannot expand cyclic projection aliases") from e

    # In x + 1 AS x, x is the input column. Bind it before copying the expression
    # so the subsequent alias expansion cannot substitute x a second time.
    for column in self_references:
        table = resolver.get_table(column)
        if not table and scope.can_be_correlated and not resolver.has_unknown_sources:
            table = _get_outer_column_table(column, resolver)
        if table:
            column.set("table", table)

    size = sum(1 for _ in expression.walk()) if max_nodes > -1 else 0
    for i in order:
        projection = selects[i]
        for column, target in references.get(i, ()):
            definition = selects[target].this
            old = projection if column is projection.unnest() else column
            if max_nodes > -1:
                size -= sum(1 for _ in old.walk())
            if old is projection:
                # SELECT x, 1 AS x exposes two columns named x.
                new = projection.replace(alias(definition, column.this))
            else:
                new = column.replace(exp.paren(definition))
                simplified = simplify_parens(new, resolver.dialect)
                if simplified is not new:
                    new = new.replace(simplified)
            if max_nodes > -1:
                size += sum(1 for _ in new.walk())
                _check_max_nodes(size, max_nodes)

    scope.clear_cache()


def _expand_alias_refs(
    scope: Scope,
    resolver: Resolver,
    dialect: Dialect,
    expand_only_groupby: bool = False,
    max_nodes: int = -1,
) -> None:
    """
    Expand references to aliases.
    Example:
        SELECT y.foo AS bar, bar * 2 AS baz FROM y
     => SELECT y.foo AS bar, y.foo * 2 AS baz FROM y
    """
    expression = scope.expression

    if not isinstance(expression, exp.Select) or dialect.DISABLES_ALIAS_REF_EXPANSION:
        return

    alias_to_expression: dict[str, tuple[exp.Expr, int]] = {}
    grouped_columns: set[tuple[str, str]] = set()
    group_by_all_has_star = False
    projections = {s.alias_or_name for s in expression.selects}
    replaced = False
    size = sum(1 for _ in expression.walk()) if max_nodes > -1 else 0

    def replace_columns(
        node: exp.Expr | None, resolve_table: bool = False, literal_index: bool = False
    ) -> None:
        nonlocal size, replaced
        is_group_by = isinstance(node, exp.Group)
        is_having = isinstance(node, exp.Having)
        is_qualify = isinstance(node, exp.Qualify)
        if not node or (expand_only_groupby and not is_group_by):
            return

        precedence = dialect.column_alias_precedence(node)
        for column in walk_in_scope(node, prune=lambda node: node.is_star):
            if not isinstance(column, exp.Column):
                continue

            # BigQuery's GROUP BY allows alias expansion only for standalone names, e.g:
            #   SELECT FUNC(col) AS col FROM t GROUP BY col --> Can be expanded
            #   SELECT FUNC(col) AS col FROM t GROUP BY FUNC(col)  --> Shouldn't be expanded, will result to FUNC(FUNC(col))
            # This not required for the HAVING clause as it can evaluate expressions using both the alias & the table columns
            if expand_only_groupby and is_group_by and column.parent is not node:
                continue

            skip_replace = False
            table = resolver.get_table(column) if resolve_table and not column.table else None
            alias_expr, i = alias_to_expression.get(column.name, (None, 1))

            if alias_expr:
                # An aggregate alias must not be expanded into a GROUP BY or another (non-window) aggregate.
                skip_replace = bool(
                    find_in_scope(alias_expr, exp.AggFunc)
                    and (
                        is_group_by
                        or (
                            column.find_ancestor(exp.AggFunc)
                            and not isinstance(
                                column.find_ancestor(exp.Window, exp.Select), exp.Window
                            )
                        )
                    )
                )

                # BigQuery's having clause gets confused if an alias matches a source.
                # SELECT x.a, max(x.b) as x FROM x GROUP BY 1 HAVING x > 1;
                # If "HAVING x" is expanded to "HAVING max(x.b)", BQ would blindly replace the "x" reference with the projection MAX(x.b)
                # i.e HAVING MAX(MAX(x.b).b), resulting in the error: "Aggregations of aggregations are not allowed"
                if (is_having or is_qualify) and dialect.PROJECTION_ALIASES_SHADOW_SOURCE_NAMES:
                    skip_replace = skip_replace or any(
                        node.parts[0].name in projections
                        for node in alias_expr.find_all(exp.Column)
                    )
            prefer_column = precedence in (AliasPrecedence.SOURCE, AliasPrecedence.MERGED_SOURCE)
            if table and precedence == AliasPrecedence.GROUPED_SOURCE:
                prefer_column = (
                    isinstance(column.find_ancestor(exp.AggFunc, exp.Having), exp.AggFunc)
                    or (table.name, column.name) in grouped_columns
                )
                # An unexpanded star may group this input. Let the engine resolve the collision.
                if group_by_all_has_star and alias_expr and not prefer_column:
                    continue

            if table and (not alias_expr or skip_replace or prefer_column):
                column.set("table", table)
            elif not column.table and alias_expr and not skip_replace:
                # For queries like SELECT x + 1 AS y FROM read_parquet('f') WHERE y > 1, we can't
                # determine whether y in y > 1 refers to the alias or a source column, so we bail
                if resolver.has_unknown_sources:
                    raise OptimizeError(
                        f"Cannot resolve '{column.name}' due to missing source schemas"
                    )

                if (isinstance(alias_expr, exp.Literal) or alias_expr.is_number) and (
                    literal_index or resolve_table
                ):
                    if literal_index:
                        column.replace(exp.Literal.number(i))
                        replaced = True
                else:
                    replaced = True
                    if max_nodes > -1:
                        size -= sum(1 for _ in column.walk())
                    column = column.replace(exp.paren(alias_expr))
                    simplified = simplify_parens(column, dialect)
                    if simplified is not column:
                        column.replace(simplified)
                        column = simplified
                    if max_nodes > -1:
                        size += sum(1 for _ in column.walk())
                        _check_max_nodes(size, max_nodes)

                    if resolve_table:
                        # Qualify any unqualified columns inside the spliced alias expression.
                        for inner in walk_in_scope(column):
                            if (
                                isinstance(inner, exp.Column)
                                and not inner.table
                                and (inner_table := resolver.get_table(inner))
                            ):
                                inner.set("table", inner_table)

    for i, projection in enumerate(expression.selects):
        replace_columns(projection)
        if isinstance(projection, exp.Alias):
            alias_to_expression[projection.alias] = (projection.this, i + 1)

    child_scope: Scope | None = scope
    parent_scope: Scope | None = scope
    on_right_sub_tree = False
    while parent_scope and not parent_scope.is_cte:
        child_scope = parent_scope
        if parent_scope := parent_scope.parent:
            if isinstance(parent_scope.expression, exp.Union):
                # Access the arg directly instead of the right property, because set operation
                # operands aren't guaranteed to be Query nodes, e.g. SELECT 1 UNION ALL VALUES (2).
                # Unnest to see through parenthesized operands, whose scope is the inner query
                on_right_sub_tree = (
                    parent_scope.expression.expression.unnest() is child_scope.expression
                )

    # We shouldn't expand aliases if they match the recursive CTE's columns
    # and we are in the recursive part (right sub tree) of the CTE
    if parent_scope and on_right_sub_tree:
        if cte := parent_scope.expression.parent:
            with_ = cte.find_ancestor(exp.With)
            if with_ and with_.recursive and isinstance(cte.this, exp.Selectable):
                for recursive_cte_column in cte.args["alias"].columns or cte.this.selects:
                    alias_to_expression.pop(recursive_cte_column.output_name, None)

    replace_columns(expression.args.get("where"))
    replace_columns(expression.args.get("group"), literal_index=True)

    if (
        (having := expression.args.get("having"))
        and dialect.column_alias_precedence(having) == AliasPrecedence.GROUPED_SOURCE
        and (group := expression.args.get("group"))
    ):
        # Only standalone grouping columns shadow HAVING aliases, not columns inside expressions.
        for grouping in group.walk(prune=lambda node: not isinstance(node, GROUPING_CONTAINERS)):
            if isinstance(grouping, exp.Literal) and grouping.is_int:
                index = int(grouping.to_py()) - 1
                if 0 <= index < len(expression.selects):
                    grouping = expression.selects[index].unalias().unnest()
            if isinstance(grouping, exp.Column):
                grouped_columns.add((grouping.table, grouping.name))

        min_version = dialect.GROUP_BY_ALL_HAVING_MIN_VERSION
        if min_version and dialect.version >= min_version and is_implicit_group_by_all(expression):
            for projection in expression.selects:
                grouping = projection.unalias().unnest()
                if isinstance(grouping, (exp.Star, exp.Column, exp.Dot)) and grouping.is_star:
                    group_by_all_has_star = True
                elif isinstance(grouping, exp.Column):
                    grouped_columns.add((grouping.table, grouping.name))

    replace_columns(expression.args.get("having"), resolve_table=True)
    replace_columns(expression.args.get("qualify"), resolve_table=True)

    if dialect.SUPPORTS_ALIAS_REFS_IN_JOIN_CONDITIONS:
        for join in expression.args.get("joins") or []:
            replace_columns(join)

    if dialect.PROJECTION_ALIASES_SHADOW_SOURCE_NAMES:
        # In BigQuery's GROUP BY, HAVING and QUALIFY clauses, a qualifier that collides with a
        # projection alias resolves to the projection instead of the source. For instance:
        # SELECT id, ARRAY_AGG(col) AS custom_fields FROM custom_fields GROUP BY custom_fields.id
        # fails with "Column custom_fields contains an aggregation function, which is not
        # allowed in GROUP BY", so such references must be rendered as bare names. We keep the
        # columns qualified and mark them, deferring to Generator.column_parts
        for clause in (
            expression.args.get("group"),
            expression.args.get("having"),
            expression.args.get("qualify"),
        ):
            if not clause:
                continue

            for column in find_all_in_scope(clause, exp.Column):
                if column.table and not column.db:
                    column.set("shadow", column.table in projections or None)

    if replaced:
        scope.clear_cache()


def _expand_group_by(scope: Scope, dialect: Dialect) -> None:
    expression = scope.expression
    group = expression.args.get("group")
    if not group or not dialect.GROUP_BY_POSITIONS or not isinstance(expression, exp.Selectable):
        return

    _expand_nested_positions(scope, expression, group, dialect)
    group.set("expressions", _expand_positional_references(scope, group.expressions, dialect))
    expression.set("group", group)


def _expand_nested_positions(
    scope: Scope, expression: exp.Selectable, group: exp.Group, dialect: Dialect
) -> None:
    # Numbers inside ROLLUP, CUBE and GROUPING SETS name projections, e.g. ROLLUP (1) or
    # GROUPING SETS ((1, 2), ()). Engines disagree on anything less plain, so they are expanded
    # only when the GROUP BY has no columns of its own and every number names a different column
    # projection. For example, these are left as they are:
    #   ROLLUP ((a, 0)): ClickHouse reads the 0 as a value
    #   ROLLUP (a, 1): DuckDB groups by a and 1 separately, unlike ROLLUP (a, a)
    def is_number(node: exp.Expr) -> bool:
        return isinstance(node, exp.Literal) and node.is_int

    def in_grouping(node: exp.Expr) -> bool:
        parent = node.parent
        return isinstance(parent, (exp.Rollup, exp.Cube, exp.GroupingSets)) or (
            isinstance(parent, (exp.Tuple, exp.Paren))
            and isinstance(parent.parent, exp.GroupingSets)
        )

    keys = list(group.walk(prune=lambda node: not isinstance(node, GROUPING_CONTAINERS)))
    if any(isinstance(key, exp.Column) for key in keys):
        return

    positions = [key for key in keys if is_number(key) and key.parent is not group]
    if not positions or not all(in_grouping(position) for position in positions):
        return

    # Every projection up to the last position must be a plain column, since a star or a call
    # such as DuckDB's COLUMNS(*) can produce several columns and shift the positions after it
    numbers = {int(key.to_py()) for key in keys if is_number(key)}
    projections = [select.unalias() for select in expression.selects]
    if min(numbers) < 1 or max(numbers) > len(projections):
        return

    columns = projections[: max(numbers)]
    if not all(isinstance(column, exp.Column) and not column.is_star for column in columns):
        return

    if len({(columns[n - 1].text("table"), columns[n - 1].name) for n in numbers}) < len(numbers):
        return

    # Every number, nested or not, goes through the same checks as a plain GROUP BY 1, so that
    # positions are expanded everywhere or nowhere
    literals = [key for key in keys if is_number(key)]
    expanded = _expand_positional_references(scope, literals, dialect)
    if any(node is literal for node, literal in zip(expanded, literals)):
        return

    for literal, node in zip(literals, expanded):
        if literal.parent is not group:
            literal.replace(node)


def _expand_order_by_and_distinct_on(
    scope: Scope, resolver: Resolver, using_column_tables: dict[str, dict[str, t.Any]]
) -> None:
    expression = scope.expression

    if not isinstance(expression, exp.Selectable):
        return

    alias_names = {name for name, count in Counter(expression.named_selects).items() if count == 1}

    # TODO (mypyc): rebind to exp.Expr to avoid Selectable trait vtable dispatch for .args
    expr: exp.Expr = expression

    for modifier_key in ("order", "distinct"):
        clause = expr.args.get(modifier_key)
        if not isinstance(clause, exp.Expr):
            continue

        modifier = clause.args.get("on") if isinstance(clause, exp.Distinct) else clause

        if not isinstance(modifier, exp.Expr):
            continue

        modifier_expressions = modifier.expressions
        if modifier_key == "order":
            modifier_expressions = [ordered.this for ordered in modifier_expressions]

        for original, expanded in zip(
            modifier_expressions,
            _expand_positional_references(
                scope, modifier_expressions, resolver.dialect, alias_names=alias_names
            ),
        ):
            precedence = resolver.dialect.column_alias_precedence(clause, original)
            prefer_column = precedence in (AliasPrecedence.SOURCE, AliasPrecedence.MERGED_SOURCE)
            for node in (original,) if prefer_column else find_all_in_scope(original, exp.AggFunc):
                for col in find_all_in_scope(node, exp.Column):
                    if not col.table:
                        if prefer_column and (tables := using_column_tables.get(col.name)):
                            if precedence == AliasPrecedence.SOURCE and any(
                                col.name in resolver.get_source_columns(source)
                                for source in scope.selected_sources
                                if source not in tables
                            ):
                                raise OptimizeError(f"Ambiguous column: {col.name}")
                            col.replace(
                                exp.func(
                                    "coalesce", *[exp.column(col.name, table) for table in tables]
                                )
                            )
                        elif table := resolver.get_table(col):
                            col.set("table", table)
                            col.meta.pop("dot_parts", None)
                        elif prefer_column and col.name in resolver.all_columns:
                            raise OptimizeError(f"Ambiguous column: {col.name}")

            if original is not expanded:
                original.replace(expanded)

        if expr.args.get("group"):
            selects = {s.this: s for s in expression.selects if s.alias_or_name in alias_names}

            for node in modifier_expressions:
                # Remaining ordinals reference duplicate aliases and must stay positional.
                if not node.is_int and (replacement := selects.get(node)) is not None:
                    # Normalized expressions can match despite different case-sensitive keys.
                    if not _same_dot_parts(node, replacement.this):
                        continue
                    node.replace(exp.column(replacement.alias_or_name))

        scope.clear_column_cache()


def _same_dot_parts(left: exp.Expr, right: exp.Expr) -> bool:
    """Compare original path spellings in structurally equal expressions."""
    stack = [(left, right)]
    while stack:
        left, right = stack.pop()
        if (left.meta_get("dot_parts") or None) != (right.meta_get("dot_parts") or None):
            return False
        for child in left.iter_expressions():
            assert child.arg_key is not None
            other = right.args[child.arg_key]
            if child.index is not None:
                other = other[child.index]
            stack.append((child, other))
    return True


def _expand_positional_references(
    scope: Scope,
    expressions: Iterable[exp.Expr],
    dialect: Dialect,
    alias_names: set[str] | None = None,
) -> list[exp.Expr]:
    new_nodes: list[exp.Expr] = []
    ambiguous_projections = None

    expression = scope.expression

    if not isinstance(expression, exp.Selectable):
        return new_nodes

    for node in expressions:
        if node.is_int and isinstance(node, exp.Literal):
            select = _select_by_pos(scope, expression, node)
            if not isinstance(select, exp.Alias):
                # Unaliased pivot input projections keep their implicit names, so keep the position
                new_nodes.append(node)
                continue

            if alias_names is not None:
                new_nodes.append(
                    exp.column(select.args["alias"].copy()) if select.alias in alias_names else node
                )
            else:
                # TODO (mypyc): use a separate variable to avoid reusing `select` (Alias) with a different type
                select_expr: exp.Expr = select.this

                if dialect.PROJECTION_ALIASES_SHADOW_SOURCE_NAMES:
                    if ambiguous_projections is None:
                        # When a projection name is also a source name and it is referenced in the
                        # GROUP BY clause, BQ can't understand what the identifier corresponds to
                        ambiguous_projections = {
                            s.alias_or_name
                            for s in expression.selects
                            if s.alias_or_name in scope.selected_sources
                        }

                    ambiguous = any(
                        column.parts[0].name in ambiguous_projections
                        for column in select_expr.find_all(exp.Column)
                    )
                else:
                    ambiguous = False

                if (
                    isinstance(select_expr, exp.CONSTANTS)
                    or select_expr.is_number
                    or select_expr.find(exp.Explode, exp.Unnest)
                    or ambiguous
                ):
                    new_nodes.append(node)
                else:
                    new_nodes.append(select_expr.copy())
        else:
            new_nodes.append(node)

    return new_nodes


def _select_by_pos(scope: Scope, expression: exp.Selectable, node: exp.Literal) -> exp.Expr:
    try:
        select = expression.selects[int(node.this) - 1]
    except IndexError:
        raise OptimizeError(f"Unknown output column: {node.name}")

    if not isinstance(select, exp.Alias) and (select.is_star or not scope.is_pivot_input):
        raise OptimizeError(f"Cannot resolve positional reference {node.name} to {select.sql()}")

    return select


def _qualify_comprehensions(scope: Scope, resolver: Resolver) -> None:
    converted = False
    for comprehension in scope.comprehensions:
        names = {
            variable.name
            for key in ("expression", "position")
            if (variable := comprehension.args.get(key)) is not None
        }
        for key in ("this", "condition"):
            body = comprehension.args.get(key)
            if body is None:
                continue

            for column in find_all_in_scope(body, exp.Column):
                parts = column.parts
                if parts[0].name not in names:
                    continue

                # Local table-qualified columns take precedence over lambda struct fields.
                if (
                    len(parts) > 1
                    and parts[0].name in scope.selected_sources
                    and parts[1].name in resolver.get_source_columns(parts[0].name)
                ):
                    continue

                column.replace(column.to_dot(include_dots=False))
                converted = True

    if converted:
        scope.clear_cache()


def _convert_columns_to_dots(
    scope: Scope, resolver: Resolver, prefer_projection_aliases: bool = False
) -> None:
    """
    Converts `Column` instances that represent STRUCT or JSON field lookup into chained `Dots`.

    These lookups may be parsed as columns (e.g. "col"."field"."field2"), but they need to be
    normalized to `Dot(Dot(...(<table>.<column>, field1), field2, ...))` to be qualified properly.
    """
    converted = False
    scope_sources = scope.selected_sources
    semi_or_anti_join_tables = scope.semi_or_anti_join_tables
    alias_roots = (
        resolver.select_aliases.difference(scope_sources, semi_or_anti_join_tables)
        if prefer_projection_aliases
        else None
    )
    if alias_roots:
        for outer in resolver.outer_resolvers():
            alias_roots.difference_update(outer.scope.selected_sources)

    join_columns: dict[str, set[str]] = {}
    for column in itertools.chain(scope.columns, scope.stars):
        if isinstance(column, exp.Dot):
            continue

        column_table: str | exp.Identifier | None = column.table
        is_star = isinstance(column.this, exp.Star)
        dot_parts = column.meta.pop("dot_parts", [])
        if (
            alias_roots
            and column_table
            and not is_star
            and (column.catalog or column.db or column_table) in alias_roots
            # scope.columns includes correlated references from child scopes.
            and id(column) in scope.column_index
        ):
            # Leave the root unqualified so alias expansion can resolve it.
            alias_root, *fields = column.parts
            path: exp.Expr = column
            while isinstance(path.parent, exp.Dot) and isinstance(
                path.parent.expression, exp.Identifier
            ):
                path = path.parent
                fields.append(path.expression)
            dot = exp.Dot.build([exp.column(alias_root, copy=False), *fields])
            if len(fields) > 1:
                dot.set("subcolumn_depth", len(fields))
            path.replace(dot)
            converted = True
            continue

        root_resolver: Resolver | None = None
        if semi_or_anti_join_tables and column_table:
            root = column.args.get("catalog") or column.args.get("db")
            root_name = root.name if root else column_table
            if (
                root_name in semi_or_anti_join_tables
                and isinstance(join := column.find_ancestor(exp.Join, exp.Select), exp.Join)
                and join.is_semi_or_anti_join
                and (join_name := join.alias_or_name) == root_name
            ):
                source_columns = join_columns.get(join_name)
                if source_columns is None:
                    source_columns = join_columns[join_name] = set(
                        resolver.get_source_columns(join_name)
                    )
                field = column.parts[1] if root else column.this
                if (
                    field.is_star
                    or not source_columns
                    or field.name in source_columns
                    or "*" in source_columns
                ):
                    # Prefer the join's own columns, preserving struct fallback for missing ones.
                    if not column.db:
                        continue
                    root_resolver = resolver

        if not root_resolver and not is_star and column.db and column_table in scope_sources:
            root, field = column.parts[:2]
            for candidate_resolver in itertools.chain((resolver,), resolver.outer_resolvers()):
                if root.name not in candidate_resolver.scope.selected_sources:
                    continue
                if field.name in candidate_resolver.get_source_columns(root.name):
                    root_resolver = candidate_resolver
                break
        if (
            column_table
            and (column_table not in scope_sources or (is_star and column.db) or root_resolver)
            and (
                root_resolver
                or is_star
                or not scope.parent
                or column_table not in scope.parent.sources
                or not scope.is_correlated_subquery
            )
        ):
            root, *parts = column.parts
            was_qualified = False

            # Correlated stars cannot be deferred; qualified paths use their root source's resolver.
            resolvers: t.Iterable[Resolver] = (
                itertools.chain((resolver,), resolver.outer_resolvers())
                if is_star
                else (root_resolver or resolver,)
            )
            for source_resolver in resolvers:
                selected_sources = source_resolver.scope.selected_sources
                if not column.db and column.table in selected_sources:
                    # The star is over a table, so it's expanded as is
                    column_table = None
                    break

                if isinstance(root, exp.Identifier) and (
                    root_resolver or root.name in selected_sources
                ):
                    # The struct is already qualified, but we still need to change the AST
                    column_table = root
                    root, *parts = parts
                    was_qualified = True
                    break

                if (
                    is_star
                    and root.name not in source_resolver.all_columns
                    and source_resolver.has_unknown_sources
                ):
                    # An unknown source may own the star, so it's preserved instead of inferred
                    column_table = None
                    break

                column_table = source_resolver.get_table(root.assert_is(exp.Identifier))
                if column_table:
                    break

            if column_table:
                converted = True

                # The column becomes the root of the Dots, so other scopes' references to it,
                # e.g. a correlated subquery's, stay in the tree
                placeholder = exp.Null()
                column.replace(exp.Dot.build([placeholder, *parts]))
                column.set("catalog", None)
                column.set("db", None)
                column.set("this", root)
                column.set("table", exp.to_identifier(column_table))

                if dot_parts:
                    # Remove the actual column parts from the rest of dot parts
                    column.meta["dot_parts"] = dot_parts[2 if was_qualified else 1 :]

                placeholder.replace(column)

    if converted:
        # We want to re-aggregate the converted columns, otherwise they'd be skipped in
        # a `for column in scope.columns` iteration, even though they shouldn't be
        scope.clear_cache()


def _qualify_positional_column(
    scope: Scope,
    resolver: Resolver,
    column: exp.Column,
    column_table: str,
    column_source: exp.Expr | Scope,
    source_columns: t.Sequence[str],
    pivots: t.Sequence[exp.Pivot],
    allow_partial_qualification: bool,
) -> bool:
    """Resolve a positional column, returning whether to skip further qualification."""
    if (
        not resolver.dialect.SUPPORTS_POSITIONAL_COLUMN_REFS
        or not isinstance(column.this, exp.Parameter)
        or not isinstance(position := column.this.this, exp.Literal)
        or not position.is_int
    ):
        return False

    # Pivots from unrelated sources may share this scope, so prefer an exact
    # output-alias match. For an aliasless chain, fall back to the last operator
    # on the referenced source.
    scope_pivot = next((pivot for pivot in scope.pivots if pivot.alias == column_table), None)
    if not scope_pivot:
        scope_pivot = next(
            (
                pivot
                for pivot in reversed(scope.pivots)
                if pivot.parent and pivot.parent.alias_or_name == column_table
            ),
            None,
        )

    if pivots or scope_pivot or not source_columns or "*" in source_columns:
        if scope_pivot:
            column.set("table", exp.to_identifier(scope_pivot.alias))

        return True

    position_value = int(position.to_py())
    if isinstance(column_source, exp.Table):
        alias_columns = column_source.alias_column_names
        source_columns_without_aliases = resolver.schema.column_names(
            column_source, only_visible=True
        )
        source_columns_incomplete = (
            not source_columns_without_aliases or "*" in source_columns_without_aliases
        )
    else:
        alias_columns = []
        source_columns_incomplete = False

    if alias_columns and position_value > len(alias_columns) and source_columns_incomplete:
        return True

    positional_columns = resolver.get_source_columns(column_table, only_visible=True)
    if not 1 <= position_value <= len(positional_columns):
        if allow_partial_qualification:
            return True
        raise OptimizeError(
            f"Positional reference ${position_value} is out of range for source '{column_table}'"
        )

    positional_name = positional_columns[position_value - 1]
    if positional_columns.count(positional_name) > 1:
        return True

    if isinstance(column_source, Scope):
        source_expression = column_source.expression
        if not isinstance(source_expression, exp.Query):
            return True

        source_selects = source_expression.selects
        selection = (
            source_selects[position_value - 1] if position_value <= len(source_selects) else None
        )
        source_identifier = _output_identifier(selection)
        if not source_identifier or source_identifier.name != positional_name:
            return True

        positional_identifier = source_identifier.copy()
    else:
        positional_identifier = exp.to_identifier(positional_name)
        resolver.dialect.quote_identifier(positional_identifier, identify=False)

    column.set("this", positional_identifier)

    return False


def _get_outer_column_table(column: exp.Column, resolver: Resolver) -> exp.Identifier | None:
    column_name = column.name
    scope = resolver.scope
    shadowing_sources = set(scope.selected_sources)

    # Correlated columns can reach this scope from a descendant with shadowing aliases.
    if id(column) not in scope.column_index:
        column_scope: Scope | None = next(
            (inner for inner in scope.traverse() if id(column) in inner.column_index), None
        )
        while column_scope and column_scope is not scope:
            shadowing_sources.update(column_scope.selected_sources)
            column_scope = column_scope.parent

    for outer_resolver in resolver.outer_resolvers():
        source_columns = outer_resolver._get_all_source_columns()
        # A LATERAL's scope already holds the preceding sources it can reference.
        if scope.is_subquery:
            join = scope.expression.find_ancestor(exp.Join, exp.Select)
            if (
                isinstance(join, exp.Join)
                and join.find_ancestor(exp.Select) is outer_resolver.scope.expression
            ):
                source_columns = outer_resolver._get_available_source_columns(join, join_group=True)

            if any(column_name in columns for columns in source_columns.values()):
                table = outer_resolver.get_table(column, source_columns)

                # A source in between with the same name would capture the qualified column
                return table if table and table.name not in shadowing_sources else None

        scope = outer_resolver.scope
        shadowing_sources.update(source_columns)

    return None


def _replace_table_pseudocolumn(scope: Scope, column: exp.Column) -> None:
    pseudocolumn = exp.Pseudocolumn(**column.args)
    pseudocolumn.meta["table_pseudocolumn"] = True
    scope.replace(column, pseudocolumn)


def _qualify_columns(
    scope: Scope,
    resolver: Resolver,
    allow_partial_qualification: bool,
) -> None:
    """Disambiguate columns, ensuring each column specifies a source"""
    table_pseudocolumns = resolver.dialect.TABLE_PSEUDOCOLUMNS
    for column in scope.columns:
        column_table = column.table
        column_name = column.name

        if column_table and column_table in scope.sources:
            column_source = scope.sources[column_table]
            source_columns = resolver.get_source_columns(column_table)
            pivots = (
                column_source.args.get("pivots", []) if isinstance(column_source, exp.Table) else []
            )
            if pivots and source_columns and "*" not in source_columns:
                # Each operator's input is the previous one's output
                for pivot in pivots:
                    source_columns = pivot.output_columns(source_columns)

            if _qualify_positional_column(
                scope,
                resolver,
                column,
                column_table,
                column_source,
                source_columns,
                pivots,
                allow_partial_qualification,
            ):
                continue
            column_name = column.name
            if (not allow_partial_qualification or table_pseudocolumns) and (
                column_name not in source_columns and "*" not in source_columns
            ):
                if isinstance(column_source, exp.Table) and is_table_pseudocolumn(
                    column, table_pseudocolumns
                ):
                    _replace_table_pseudocolumn(scope, column)
                elif source_columns and not allow_partial_qualification:
                    raise OptimizeError(f"Unknown column: {column_name}")

        if not column_table:
            if scope.pivots and not column.find_ancestor(exp.Pivot):
                if resolver.dialect.TABLE_ALIASES_SHADOW_COLUMN_NAMES and any(
                    pivot.alias == column_name for pivot in scope.pivots
                ):
                    scope.replace(column, exp.TableColumn(this=column.this))
                    continue

                # If the column is under the Pivot expression, we need to qualify it
                # using the name of the pivoted source instead of the pivot's alias
                column.set("table", exp.to_identifier(scope.pivots[-1].alias))
                continue

            # column_table can be a '' because bigquery unnest has no table alias
            table = resolver.get_table(column)

            if (
                table
                and isinstance(source := scope.sources.get(table.name), Scope)
                and id(column) in source.column_index
            ):
                continue

            if table:
                column.set("table", table)
            elif (
                is_table_pseudocolumn(column, table_pseudocolumns)
                and "*" not in resolver.all_columns
            ):
                if column_name in resolver.all_columns:
                    raise OptimizeError(f"Ambiguous column '{column_name}'")

                for _, source in scope.selected_sources.values():
                    if isinstance(source, exp.Table):
                        # Keep the binding if joins or subqueries are later merged or reordered.
                        if (
                            not scope.is_root
                            or len(scope.selected_sources) > 1
                            or id(column) not in scope.column_index
                        ):
                            alias = source.args.get("alias")
                            column.set("table", (alias.this if alias else source.this).copy())
                        _replace_table_pseudocolumn(scope, column)
                        break
            elif scope.can_be_correlated and resolver.has_unknown_sources:
                raise OptimizeError(f"Cannot resolve '{column_name}' due to missing source schemas")
            elif (
                resolver.dialect.TABLES_REFERENCEABLE_AS_COLUMNS
                and len(column.parts) == 1
                and column_name in scope.selected_sources
                and not resolver.has_unknown_sources
            ):
                outer_table = (
                    _get_outer_column_table(column, resolver)
                    if resolver.dialect.OUTER_COLUMNS_SHADOW_TABLE_ALIASES
                    else None
                )
                if outer_table:
                    column.set("table", outer_table)
                else:
                    # BigQuery and Postgres allow tables to be referenced as columns, treating them as structs/records
                    scope.replace(column, exp.TableColumn(this=column.this))

    pivots = scope.pivots

    # A chained operator's IN-list may name columns produced by earlier operators, which no
    # source exposes; track the chain's accumulated output to resolve them. Attribution is
    # only unambiguous when all pivots share one parent, i.e. there's a single pivoted source.
    single_chain = bool(pivots) and pivots[0].parent is pivots[-1].parent
    produced: set[str] = set()
    pivoted_source = pivots[-1].alias if single_chain else ""
    available: t.Collection[str] = (
        resolver.get_source_columns(pivoted_source) if pivoted_source in scope.sources else []
    )

    for pivot in pivots:
        for column in pivot.find_all(exp.Column):
            if column.table:
                continue
            if column.name in resolver.all_columns:
                table = resolver.get_table(column)
                if table:
                    column.set("table", table)
            elif single_chain and column.name in produced:
                column.set("table", exp.to_identifier(pivoted_source))

        if single_chain:
            available = pivot.output_columns(available)
            produced.update(available)


def _expand_struct_stars(expression: exp.Dot, dialect: Dialect) -> list[exp.Alias]:
    operand = expression.this
    requires_parens = dialect.REQUIRES_PARENTHESIZED_STRUCT_ACCESS
    if requires_parens and not isinstance(operand, exp.Paren):
        return []

    root = operand
    while isinstance(root, (exp.Dot, exp.Paren)):
        if isinstance(root, exp.Paren):
            if not requires_parens:
                return []
        elif not isinstance(root.expression, exp.Identifier):
            return []
        root = root.this

    if not isinstance(root, exp.Column) or not operand.is_type(exp.DType.STRUCT):
        return []

    taken_names = set()
    new_selections = []
    for field in t.cast(exp.DataType, operand.type).expressions:
        if not isinstance(field, exp.ColumnDef) or not isinstance(field.this, exp.Identifier):
            return []
        if field.name in taken_names:
            return []
        taken_names.add(field.name)
        new_selections.append(
            alias(
                exp.Dot(this=operand.copy(), expression=field.this.copy()),
                field.this.copy(),
                copy=False,
            ).assert_is(exp.Alias)
        )

    return new_selections


def _in_statement_pivot(scope: Scope) -> bool:
    # Follow scopes rather than AST parents: pivot IN queries are independent roots.
    parent = scope.parent
    while parent:
        if isinstance(parent.expression, exp.Pivot):
            return True
        parent = parent.parent
    return False


def _expand_stars(
    scope: Scope,
    resolver: Resolver,
    using_column_tables: dict[str, t.Any],
    using_columns: list[str],
    pseudocolumns: set[str],
    annotator: TypeAnnotator,
    unannotated_scopes: list[Scope],
) -> None:
    """Expand stars to lists of column selections"""

    new_selections: list[exp.Expr] = []

    dialect = resolver.dialect

    if dialect.SUPPORTS_STRUCT_STAR_EXPANSION:
        for struct_star in scope.stars:
            if isinstance(struct_star, exp.Dot):
                # The operand's type may come from sources that were qualified but not annotated
                for unannotated_scope in unannotated_scopes:
                    annotator.annotate_scope(unannotated_scope)
                unannotated_scopes.clear()
                annotator.annotate_expression(struct_star.this, scope)

    scope_expression = scope.expression

    if not isinstance(scope_expression, exp.Selectable):
        return

    if any(
        not pivot.unpivot and pivot.args.get("columns") == [] and not pivot.alias_column_names
        for pivot in scope.pivots
    ):
        return

    for expression in scope_expression.selects:
        tables: list[str] = []
        except_columns: dict[int, set[str]] = {}
        replace_columns: dict[int, dict[str, exp.Alias]] = {}
        rename_columns: dict[int, dict[str, exp.Identifier]] = {}
        ilike_pattern: str | None = None
        is_unqualified_star = isinstance(expression, exp.Star)
        coalesced_columns = set()

        if is_unqualified_star:
            # Only a string literal ILIKE pattern can filter the expansion at optimization time
            ilike = expression.args.get("ilike")
            if ilike and not ilike.is_string:
                new_selections.append(expression)
                continue

            tables.extend(scope.selected_sources)
            _add_except_columns(expression, tables, except_columns)
            _add_replace_columns(expression, tables, replace_columns)
            _add_rename_columns(expression, tables, rename_columns)
            ilike_pattern = _add_ilike_columns(expression, dialect)
        elif expression.is_star:
            if isinstance(expression, exp.Column):
                ilike = expression.this.args.get("ilike")
                if ilike and not ilike.is_string:
                    new_selections.append(expression)
                    continue

                tables.append(expression.table)
                _add_except_columns(expression.this, tables, except_columns)
                _add_replace_columns(expression.this, tables, replace_columns)
                _add_rename_columns(expression.this, tables, rename_columns)
                ilike_pattern = _add_ilike_columns(expression.this, dialect)
            elif isinstance(expression, exp.Dot):
                struct_fields = (
                    _expand_struct_stars(expression, dialect)
                    if dialect.SUPPORTS_STRUCT_STAR_EXPANSION
                    else []
                )

                if struct_fields:
                    star = expression.expression
                    excluded = {e.name for e in star.args.get("except_") or []}
                    replaced = {e.alias: e for e in star.args.get("replace") or []}
                    new_selections.extend(
                        replaced.get(f.alias) or f for f in struct_fields if f.alias not in excluded
                    )
                    continue

        if not tables:
            new_selections.append(expression)
            continue

        start = len(new_selections)
        # The selections of the USING columns, which go first, in order
        using_selections: dict[str, exp.Expr | None] = (
            dict.fromkeys(using_columns) if is_unqualified_star else {}
        )

        for table in tables:
            source = scope.sources.get(table)
            source_resolver = resolver
            pivots: list[exp.Pivot] | None = None
            source_table = table

            if source is None:
                # The chain's final alias names the resulting source, but only the underlying
                # source is registered in `scope.sources`, so resolve through the chain's parent.
                # Attribution is only unambiguous for a single chain (all pivots share a parent)
                chain = scope.pivots
                parent = (
                    chain[-1].parent
                    if chain and chain[0].parent is chain[-1].parent and chain[-1].alias == table
                    else None
                )
                if parent:
                    pivots = chain
                    source_table = parent.alias_or_name
                    source = scope.sources.get(source_table)

                if source is None:
                    # Correlated stars, e.g. (SELECT AS STRUCT x.* EXCEPT (a)), expand an outer source
                    for source_resolver in itertools.chain((resolver,), resolver.outer_resolvers()):
                        source = source_resolver.scope.sources.get(table)
                        if source or source_resolver.has_unknown_sources:
                            break
                    else:
                        raise OptimizeError(f"Unknown table: {table}")

                if source is None:
                    # An unknown source may own the star, so it's preserved instead of expanded
                    new_selections.append(expression)
                    break

            columns = source_resolver.get_source_columns(source_table, only_visible=True)
            if scope.parent and _in_statement_pivot(scope):
                # Aliases can rename just a prefix. An incomplete star changes implicit
                # grouping keys, and outer aliases cannot be pushed into an unresolved star.
                relation = source.expression if isinstance(source, Scope) else source
                if isinstance(relation, exp.Lateral) and isinstance(relation.this, exp.Unnest):
                    relation = relation.this

                if isinstance(relation, (exp.Table, exp.Lateral)) and isinstance(
                    relation.this, exp.GenerateSeries
                ):
                    # Both range and generate_series return one column plus optional ordinality.
                    incomplete = len(columns) != (2 if relation.args.get("ordinality") else 1)
                elif relation.args.get("ordinality"):
                    incomplete = True
                elif isinstance(relation, exp.Table):
                    table_alias = relation.args.get("alias")
                    incomplete = bool(
                        table_alias
                        and table_alias.columns
                        and not source_resolver.schema.column_names(relation, only_visible=True)
                    )
                elif isinstance(relation, exp.Lateral):
                    incomplete = isinstance(relation.this, exp.Func)
                else:
                    incomplete = (
                        isinstance(relation, exp.Unnest) and relation.args.get("offset") is True
                    )

                if scope.outer_columns and (incomplete or not columns or "*" in columns):
                    raise OptimizeError("Cannot expand a pivot input star from outer aliases alone")
                if incomplete:
                    return

            columns = columns or scope.outer_columns

            if pseudocolumns and dialect.EXCLUDES_PSEUDOCOLUMNS_FROM_STAR:
                columns = [name for name in columns if name.upper() not in pseudocolumns]

            # If a source exposes duplicate output names (e.g. a derived table re-exposing
            # colliding star-expanded columns), expanding this star would produce ambiguous
            # projections, so we leave it unexpanded.
            if not columns or "*" in columns or len(columns) != len(set(columns)):
                return

            table_id = id(table)
            columns_to_exclude = except_columns.get(table_id) or set()
            renamed_columns = rename_columns.get(table_id, {})
            replaced_columns = replace_columns.get(table_id, {})

            # Preserve case-sensitivity of quoted source columns when expanding stars,
            # so the generated alias isn't folded by dialect normalization
            source_expression = source.expression if isinstance(source, Scope) else None
            quoted_columns = (
                {
                    s.output_name
                    for s in source_expression.selects
                    if _is_output_identifier_quoted(s)
                }
                if isinstance(source_expression, exp.Query)
                else set()
            )

            # The operators belong to a specific source, so a star over a source joined
            # alongside it must expand from that source's own columns
            if pivots is None:
                selected_node, _ = scope.selected_sources.get(table, (None, None))
                if selected_node is None and isinstance(source, exp.Table):
                    # A pivoted CTE reference is registered under the pivot's alias, a name
                    # `references` doesn't know, so it's absent from `selected_sources`
                    selected_node = source

                pivots = (
                    selected_node.args.get("pivots")
                    if isinstance(selected_node, exp.Expr)
                    else None
                )

            if pivots:
                # Each operator consumes the previous one's output, so fold them in order
                pivot_columns: t.Collection[str] = columns
                for pivot in pivots:
                    pivot_columns = pivot.output_columns(pivot_columns) or pivot.alias_column_names

                if pivot_columns:
                    new_selections.extend(
                        alias(exp.column(name, table=pivots[-1].alias or None), name, copy=False)
                        for name in pivot_columns
                        if name not in columns_to_exclude
                    )
                    continue

            for name in columns:
                if name in columns_to_exclude:
                    continue
                if ilike_pattern and not re.fullmatch(ilike_pattern, name, re.IGNORECASE):
                    continue
                if (
                    is_unqualified_star
                    and (using_tables := using_column_tables.get(name))
                    and table in using_tables
                ):
                    if name in coalesced_columns:
                        continue
                    coalesced_columns.add(name)
                    coalesce_args = [exp.column(name, table=t) for t in using_tables]

                    selection = alias(exp.func("coalesce", *coalesce_args), alias=name, copy=False)
                else:
                    quoted = name in quoted_columns or (
                        # if it has characters that the dialect would have changed, infer that it was quoted.
                        isinstance(source, exp.Table) and dialect.case_sensitive(name)
                    )
                    selection = exp.column(name, table=table, quoted=quoted)

                selection = replaced_columns.get(name) or selection
                if alias_ := renamed_columns.get(name):
                    selection = alias(selection, alias_)

                if name in using_selections and using_selections[name] is None:
                    using_selections[name] = selection
                else:
                    new_selections.append(selection)

        new_selections[start:start] = [s for s in using_selections.values() if s is not None]

    # Ensures we don't overwrite the initial selections with an empty list
    if new_selections and isinstance(scope_expression, exp.Select):
        scope_expression.set("expressions", new_selections)
        # The parent scope sees this scope's columns, so they must reflect the expansions
        scope.clear_cache()


def _output_identifier(selection: exp.Expr | None) -> exp.Identifier | None:
    if isinstance(selection, exp.Alias):
        identifier = selection.args.get("alias")
    elif isinstance(selection, exp.Column):
        identifier = selection.this
    else:
        identifier = None

    return identifier if isinstance(identifier, exp.Identifier) else None


def _is_output_identifier_quoted(selection: exp.Expr) -> bool:
    """Whether a projection's output column name is a quoted (case-sensitive) identifier."""
    identifier = _output_identifier(selection)
    return bool(identifier and identifier.quoted)


def _add_ilike_columns(expression: exp.Expr, dialect: Dialect) -> str | None:
    ilike = expression.args.get("ilike")

    if not ilike:
        return None

    i = 0
    chars = []
    pattern = ilike.name
    len_pattern = len(pattern)

    while i < len_pattern:
        c = pattern[i]

        if c == "\\" and dialect.STAR_ILIKE_BACKSLASH_ESCAPE and i + 1 < len_pattern:
            i += 1
            chars.append(re.escape(pattern[i]))
        elif c == "%":
            chars.append(".*")
        elif c == "_":
            chars.append(".")
        else:
            chars.append(re.escape(c))

        i += 1

    return "".join(chars)


def _add_except_columns(expression: exp.Expr, tables, except_columns: dict[int, set[str]]) -> None:
    except_ = expression.args.get("except_")

    if not except_:
        return

    columns = set()
    qualified_columns: dict[str, set[str]] = {}

    for e in except_:
        # A qualified exclusion only applies to the source it references
        if isinstance(e, exp.Column) and e.table:
            qualified_columns.setdefault(e.table, set()).add(e.name)
        else:
            columns.add(e.name)

    for table in tables:
        table_qualified = qualified_columns.get(table)
        table_columns = columns | table_qualified if table_qualified else columns

        if table_columns:
            except_columns[id(table)] = table_columns


def _add_rename_columns(
    expression: exp.Expr, tables, rename_columns: dict[int, dict[str, exp.Identifier]]
) -> None:
    rename = expression.args.get("rename")

    if not rename:
        return

    columns = {e.this.name: e.args["alias"] for e in rename}

    for table in tables:
        rename_columns[id(table)] = columns


def _add_replace_columns(
    expression: exp.Expr, tables, replace_columns: dict[int, dict[str, exp.Alias]]
) -> None:
    replace = expression.args.get("replace")

    if not replace:
        return

    columns = {e.alias: e for e in replace}

    for table in tables:
        replace_columns[id(table)] = columns


def qualify_outputs(scope_or_expression: Scope | exp.Expr, dialect: Dialect) -> None:
    """Ensure all output columns are aliased"""
    if isinstance(scope_or_expression, exp.Expr):
        scope = build_scope(scope_or_expression)
        if not isinstance(scope, Scope):
            return
    else:
        scope = scope_or_expression

    expression = scope.expression

    if not isinstance(expression, exp.Selectable):
        return

    # UNPIVOT can expose implicit projection names as values, so don't alias them as _col_N.
    # Best effort: qualifying columns inside an unaliased projection still changes its name.
    pivot_input = scope.is_pivot_input
    if pivot_input and not scope.outer_columns:
        return

    new_selections = []

    for i, (selection, aliased_column) in enumerate(
        itertools.zip_longest(expression.selects, scope.outer_columns)
    ):
        if selection is None or isinstance(selection, exp.QueryTransform):
            break

        if pivot_input and not aliased_column:
            new_selections.append(selection)
            continue

        if isinstance(selection, exp.Subquery):
            if not selection.output_name:
                alias_identifier = exp.to_identifier(f"_col_{i}")
                dialect.normalize_identifier(alias_identifier)
                selection = exp.Alias(this=selection, alias=alias_identifier)
        elif not isinstance(selection, (exp.Alias, exp.Aliases)) and not selection.is_star:
            unwrapped = selection.unnest()
            if isinstance(unwrapped, exp.Column):
                source_identifier = unwrapped.this
            elif isinstance(unwrapped, exp.Dot):
                source_identifier = unwrapped.expression
            else:
                source_identifier = None

            selection = alias(
                selection,
                alias=selection.output_name
                or dialect.DEFAULT_PROJECTION_NAMES.get(type(selection), f"_col_{i}"),
                copy=False,
            )
            if isinstance(source_identifier, exp.Identifier):
                # The alias copies the exact spelling of an existing identifier, so folding it
                # here would desync it from other occurrences of that identifier; its casing
                # is `normalize_identifiers`' concern, which has already run (or was skipped
                # deliberately) by this point
                if source_identifier.quoted:
                    selection.args["alias"].set("quoted", True)
            else:
                dialect.normalize_identifier(selection.args["alias"])
        if aliased_column:
            selection.set("alias", exp.to_identifier(aliased_column))

        new_selections.append(selection)

    if new_selections and isinstance(expression, exp.Select):
        expression.set("expressions", new_selections)


def quote_identifiers(expression: E, dialect: DialectType = None, identify: bool = True) -> E:
    """Makes sure all identifiers that need to be quoted are quoted."""
    dialect = Dialect.get_or_raise(dialect)

    # `quote_identifier` only mutates identifiers in place, so we avoid `transform` here
    # because its node replacement machinery is wasteful for this case.
    for node in expression.walk():
        if isinstance(node, exp.Identifier):
            dialect.quote_identifier(node, identify=identify)

    return expression


def pushdown_cte_alias_columns(scope: Scope) -> None:
    """
    Pushes down the CTE alias columns into the projection,

    This step is useful in Snowflake where the CTE alias columns can be referenced in the HAVING.

    Args:
        scope: Scope to find ctes to pushdown aliases.
    """
    for cte in scope.ctes:
        if cte.alias_column_names and isinstance(cte.this, exp.Select):
            new_expressions = []
            for _alias, projection in zip(cte.args["alias"].columns, cte.this.expressions):
                if isinstance(projection, exp.Alias):
                    projection.set("alias", _alias.copy())
                else:
                    projection = alias(projection, alias=_alias)
                new_expressions.append(projection)
            cte.this.set("expressions", new_expressions)

from __future__ import annotations

from sqlglot import exp
from sqlglot.helper import name_sequence
from sqlglot.optimizer.scope import Scope, ScopeType, find_in_scope, traverse_scope
from sqlglot.optimizer.helpers import (
    is_auto_grouping_element,
    is_implicit_group_by_all,
    projection_has_aggregate,
)
from sqlglot._typing import E


_INPUT_ROW_CLAUSES = ("with_", "from_", "laterals", "joins", "where")
_SCALAR_AGGREGATES = (exp.Avg, exp.Count, exp.Max, exp.Min, exp.Sum)


def unnest_subqueries(expression: E) -> E:
    """
    Rewrite sqlglot AST to convert some predicates with subqueries into joins.

    Convert scalar subqueries into cross joins.
    Convert correlated or vectorized subqueries into a group by so it is not a many to many left join.

    Example:
        >>> import sqlglot
        >>> expression = sqlglot.parse_one("SELECT * FROM x AS x WHERE (SELECT SUM(y.a) AS a FROM y AS y WHERE x.a = y.a) = 1 ")
        >>> unnest_subqueries(expression).sql()
        'SELECT * FROM x AS x LEFT JOIN (SELECT SUM(y.a) AS a, y.a AS _u_1 FROM y AS y WHERE TRUE GROUP BY y.a) AS _u_0 ON x.a = _u_0._u_1 WHERE _u_0.a = 1'

    Args:
        expression (sqlglot.Expr): expression to unnest
    Returns:
        sqlglot.Expr: unnested expression
    """
    next_alias_name = name_sequence("_u_")

    scopes = traverse_scope(expression)
    outer_aggregates = _outer_aggregate_scopes(scopes)

    for scope in scopes:
        select = scope.expression
        parent = select.parent_select
        if not parent or (
            scope.parent
            and (
                scope.parent.is_match_recognize
                or scope.parent.has_correlated_pattern
                or scope.parent.exposes_implicit_join_columns
            )
        ):
            continue

        if isinstance(select.find_ancestor(exp.Anonymous, exp.Select), exp.Anonymous):
            continue

        if _is_post_aggregation(select, parent):
            if _has_subquery_key(parent):
                continue
            if not _has_plain_explicit_group(parent) and (
                scope.parent in outer_aggregates
                or any(
                    find_in_scope(clause, exp.Anonymous)
                    for clause in parent.iter_expressions()
                    if clause.arg_key not in _INPUT_ROW_CLAUSES
                )
                or (
                    scope.parent
                    and scope.parent.expression is parent
                    and scope.parent.is_correlated_subquery
                    and (parent.args.get("having") or projection_has_aggregate(parent))
                )
            ):
                # An ungrouped aggregate can produce a row even when the joined input is empty.
                continue

        if scope.external_columns:
            # a correlated set operation branch can't be hoisted out on its own
            if scope.scope_type != ScopeType.SET_OPERATION:
                decorrelate(select, parent, scope.external_columns, next_alias_name)
        elif scope.scope_type == ScopeType.SUBQUERY:
            unnest(select, parent, next_alias_name)

    return expression


def unnest(select, parent_select, next_alias_name):
    if len(select.selects) > 1:
        return

    predicate = select.find_ancestor(exp.Condition)
    if (
        not predicate
        # EXISTS tests row presence, so joining its potentially many or NULL-valued rows is unsafe.
        or isinstance(predicate, exp.Exists)
        # Scalar IN-list elements cannot replace the entire membership predicate.
        or (isinstance(predicate, exp.In) and predicate.expressions)
        # Do not unnest subqueries inside table-valued functions such as
        # FROM GENERATE_SERIES(...), FROM UNNEST(...) etc in order to preserve join order
        or (
            isinstance(predicate, exp.Func)
            and isinstance(predicate.parent, (exp.Table, exp.From, exp.Join))
        )
        or parent_select is not predicate.parent_select
        or not parent_select.args.get("from_")
    ):
        return

    clause = predicate.find_ancestor(exp.Having, exp.Where, exp.Join, exp.Select)
    if isinstance(clause, exp.Join) and (
        clause.parent is not parent_select
        or clause.side
        or clause.kind not in ("", "INNER")
        or clause.method
        or clause.args.get("match_condition")
        or not isinstance(predicate, (exp.In, exp.Any))
    ):
        return

    if isinstance(select, exp.SetOperation):
        inner_alias = next_alias_name()
        select = exp.select(
            *(
                exp.alias_(exp.column(s.alias_or_name, inner_alias), s.alias_or_name)
                for s in select.selects
            )
        ).from_(select.subquery(inner_alias))

    if (
        isinstance(predicate, (exp.In, exp.Any))
        and not select.args.get("group")
        and not find_in_scope(select.selects[0], exp.AggFunc)
        and find_in_scope(select.selects[0], exp.Anonymous)
    ):
        return

    alias = next_alias_name()

    # This subquery returns a scalar and can just be converted to a cross join
    if not isinstance(predicate, (exp.In, exp.Any)):
        column = exp.column(select.selects[0].alias_or_name, alias)

        # ARRAY(SELECT ...), ALL (SELECT ...) and set operations are left in place
        if not isinstance(select.parent, exp.Subquery) or not _returns_single_row(select):
            return

        if _is_post_aggregation(select, parent_select):
            # Aggregates aren't allowed in a window function's FILTER (e.g. in Postgres)
            if _has_plain_explicit_group(parent_select) and not isinstance(
                select.find_ancestor(exp.Where, exp.Select), exp.Where
            ):
                column = exp.Max(this=column)
            elif (
                parent_select.args.get("group")
                or parent_select.args.get("having")
                or projection_has_aggregate(parent_select)
            ):
                # Any other aggregation can return a row for no input rows, where MAX(...) would
                # be NULL, and whether it aggregates at all can depend on the dialect (e.g. HAVING)
                return

        _replace(select.parent, column)
        parent_select.join(select, join_type="CROSS", join_alias=alias, copy=False)

        return

    if find_in_scope(select, exp.Limit, exp.Offset):
        return

    if isinstance(predicate, exp.Any):
        predicate = predicate.parent

        if not isinstance(predicate, exp.EQ) or parent_select is not predicate.parent_select:
            return

    # Filters and searched CASE conditions treat UNKNOWN like FALSE, including through AND/OR.
    child = predicate
    ancestor = predicate.parent
    while isinstance(ancestor, (exp.And, exp.Or, exp.Paren)):
        # Moving a predicate from ON to WHERE is only safe for an inner-join conjunct.
        if isinstance(ancestor, exp.Or) and isinstance(clause, exp.Join):
            return
        child = ancestor
        ancestor = ancestor.parent
    if (
        isinstance(ancestor, exp.If)
        and ancestor.this is child
        and isinstance(ancestor.parent, exp.Case)
        and ancestor.parent.this is None
    ):
        # ON hoisting would discard ELSE rows; other clauses can be evaluated after aggregation.
        if not isinstance(clause, exp.Where):
            return
    elif not isinstance(ancestor, (exp.Where, exp.Join)) or ancestor is not clause:
        return

    if isinstance(clause, exp.Join):
        # Later joins can pad or pair rows before the hoisted WHERE filters them.
        joins = parent_select.args.get("joins") or []
        if any(
            join.side in ("RIGHT", "FULL") or join.method == "POSITIONAL" or join.kind == "PASTE"
            for join in joins[joins.index(clause) + 1 :]
        ):
            return

    column = _other_operand(predicate)
    if column is None or column.find(exp.Subquery):
        return

    value = select.selects[0]

    join_key = exp.column(value.alias, alias)
    join_key_not_null = join_key.is_(exp.null()).not_()

    if isinstance(clause, exp.Join):
        _replace(predicate, exp.true())
        parent_select.where(join_key_not_null, copy=False)
    else:
        _replace(predicate, join_key_not_null)

    group = select.args.get("group")

    if group:
        if {value.this} != set(group.expressions):
            select = (
                exp.select(exp.alias_(exp.column(value.alias, "_q"), value.alias))
                .from_(select.subquery("_q", copy=False), copy=False)
                .group_by(exp.column(value.alias, "_q"), copy=False)
            )
    elif not find_in_scope(value.this, exp.AggFunc):
        group_key = value.this
        if isinstance(group_key, exp.Expression) and group_key.is_int:
            group_key = group_key + exp.Literal.number(0)
        select = select.group_by(group_key, copy=False)

    parent_select.join(
        select,
        on=column.eq(join_key),
        join_type="LEFT",
        join_alias=alias,
        copy=False,
    )


def decorrelate(select, parent_select, external_columns, next_alias_name):
    where = select.args.get("where")

    if not where or where.find(exp.Or) or select.find(exp.Limit, exp.Offset, exp.Fetch):
        return

    parent_predicate = select.find_ancestor(exp.Predicate)

    # find_ancestor crosses query boundaries, so the predicate can belong to another query
    if parent_predicate is not None and parent_predicate.parent_select is not parent_select:
        return

    other = _other_operand(parent_predicate)
    if isinstance(parent_predicate, (exp.In, exp.Any, exp.All)) and (
        select.args.get("group")
        or select.args.get("having")
        or find_in_scope(select, exp.AggFunc, exp.Anonymous)
        or (
            isinstance(parent_predicate, exp.In)
            and parent_predicate.args.get("query") is not select.parent
        )
        # Hoisting the other operand can suppress scalar errors or put subqueries in array lambdas.
        or (other and other.find(exp.Subquery))
    ):
        return

    # A missing join match makes IN / ANY NULL instead of FALSE, which is only safe in AND/OR filters
    if isinstance(parent_predicate, (exp.In, exp.Any)):
        ancestor = parent_predicate.parent
        if isinstance(parent_predicate, exp.Any):
            ancestor = ancestor.parent
        while isinstance(ancestor, (exp.And, exp.Or, exp.Paren)):
            ancestor = ancestor.parent
        if not isinstance(ancestor, (exp.Where, exp.Having, exp.Qualify, exp.Join)):
            return

    # determine location of join that owns the ON clause whose subquery we will decorrelate
    on_clause_join_index = None
    on_clause_ancestor = (
        parent_predicate.find_ancestor(exp.Join, exp.Select) if parent_predicate else None
    )
    if (
        isinstance(on_clause_ancestor, exp.Join)
        and on_clause_ancestor.parent is parent_select
        and on_clause_ancestor.args.get("on")
        and not on_clause_ancestor.side
        and on_clause_ancestor.kind in ("", "INNER")
        and not on_clause_ancestor.method
        and not on_clause_ancestor.args.get("match_condition")
    ):
        parent_from = parent_select.args.get("from_")
        available_source_aliases = {parent_from.this.alias_or_name} if parent_from else set()
        for index, join in enumerate(parent_select.args.get("joins") or []):
            if join is on_clause_ancestor:
                if all(column.table in available_source_aliases for column in external_columns):
                    on_clause_join_index = index
                break
            if not join.is_semi_or_anti_join:
                available_source_aliases.add(join.alias_or_name)

    if isinstance(on_clause_ancestor, exp.Join) and on_clause_join_index is None:
        return

    zero_fill = False

    if isinstance(parent_predicate, exp.Exists):
        if select.args.get("having") or select.args.get("qualify"):
            return

        group = select.args.get("group")

        # GROUP BY ALL groups by the non-aggregate projections, so without any it's a no-op
        if not group or (
            is_implicit_group_by_all(select)
            and all(find_in_scope(projection, exp.AggFunc) for projection in select.selects)
        ):
            if _has_aggregate_projection(select):
                _replace(parent_predicate, exp.true())
                return
        elif not _is_plain_group(group):
            return
        if any(find_in_scope(projection, exp.Anonymous) for projection in select.selects):
            return
    elif not isinstance(parent_predicate, (exp.All, exp.Any, exp.In)):
        value = select.selects[0]
        group = select.args.get("group")
        if group and not _has_plain_explicit_group(select):
            return

        if not group and (
            select.args.get("having") or select.args.get("qualify") or _has_order_aggregate(select)
        ):
            return

        if isinstance(value.unalias(), exp.Subquery) or find_in_scope(value, exp.Window):
            return

        if find_in_scope(value, exp.AggFunc, exp.Anonymous):
            projection = value.unalias().unnest()
            if (
                not value.alias
                or len(select.selects) != 1
                or not _is_supported_scalar_aggregate(projection)
                or select.args.get("qualify")
            ):
                return

            # Key-grouped COUNT returns scalar NULL when no group matches.
            zero_fill = not group and isinstance(projection, exp.Count)
        elif parent_predicate is not None:
            # Grouping non-aggregate scalar values can suppress multiple-row errors.
            return

    # Joined columns may not be grouped, so keep post-group subqueries correlated.
    parent_group = parent_select.args.get("group")
    if parent_group and _is_post_aggregation(select, parent_select):
        return

    table_alias = next_alias_name()
    keys = []
    eq_count = 0
    external_ids = set()

    # for all external columns in the where statement, find the relevant predicate
    # keys to convert it into a join
    for column in external_columns:
        if column.find_ancestor(exp.Where) is not where:
            return

        # The predicate is replaced with TRUE below, which is only sound if its result flows
        # into the WHERE through conjunctions; wrappers like NOT would invert that TRUE.
        predicate = column.find_ancestor(exp.Predicate)
        ancestor = predicate.parent if predicate else None
        while isinstance(ancestor, (exp.And, exp.Paren)):
            ancestor = ancestor.parent

        if ancestor is not where:
            return

        # IS only accepts NULL, TRUE or FALSE on its right side, so that side can't be used as a key
        if isinstance(predicate, exp.Binary) and not isinstance(predicate, exp.Is):
            key = (
                predicate.right
                if any(node is column for node in predicate.left.walk())
                else predicate.left
            )
        else:
            return

        keys.append((key, column, predicate))
        external_ids.add(id(column))
        eq_count += isinstance(predicate, exp.EQ)

    # Non-EQ predicates are replaced with TRUE in the subquery, so they no longer filter the rows
    # feeding its projections. Their keys are instead collected with ARRAY_AGG per EQ group and
    # re-checked in the outer query with ARRAY_ANY, which is only correct for EXISTS: a projected
    # value like SUM would otherwise be computed over the unfiltered rows
    if not eq_count or (len(keys) > eq_count and not isinstance(parent_predicate, exp.Exists)):
        return

    is_subquery_projection = any(
        node is select.parent
        for node in map(lambda s: s.unalias(), parent_select.selects)
        if isinstance(node, exp.Subquery)
    )

    value = select.selects[0]
    key_aliases = {}
    group_by = []

    for key, _, predicate in keys:
        # The key is projected by the subquery and the other side is moved out of it, so
        # neither can reference columns from the opposite scope
        other_key = predicate.right if key is predicate.left else predicate.left
        if any(id(c) in external_ids for c in key.find_all(exp.Column)) or any(
            id(c) not in external_ids for c in other_key.find_all(exp.Column)
        ):
            return

        # if we filter on the value of the subquery, it needs to be unique
        if key == value.this and isinstance(predicate, exp.EQ):
            key_aliases[key] = value.alias
            group_by.append(key)
        else:
            if key not in key_aliases:
                key_aliases[key] = next_alias_name()
            # all predicates that are equalities must also be in the unique
            # so that we don't do a many to many join
            if isinstance(predicate, exp.EQ) and key not in group_by:
                group_by.append(key)

    # When the subquery is embedded inside a function (e.g. COALESCE, TRIM) in the SELECT list,
    # the ancestor chain contains no Predicate node AND the subquery is not a direct projection.
    if parent_predicate is None and not is_subquery_projection:
        return

    # if the value of the subquery is not an agg or a key, we need to collect it into an array
    # so that it can be grouped. For subquery projections, we use a MAX aggregation instead.
    agg_func = exp.Max if is_subquery_projection else exp.ArrayAgg
    if (
        not isinstance(value, exp.Subquery)
        and not find_in_scope(value, exp.AggFunc)
        and value.this not in group_by
    ):
        select.select(
            exp.alias_(agg_func(this=value.this), value.alias, quoted=False),
            append=False,
            copy=False,
        )

    # exists queries should not have any selects as it only checks if there are any rows
    # all selects will be added by the optimizer and only used for join keys
    if isinstance(parent_predicate, exp.Exists):
        select.set("expressions", [])
        # These can't change whether any row is returned, but a GROUP BY would break the
        # uniqueness of the join keys below, which is what prevents the join from fanning out
        select.set("group", None)
        select.set("distinct", None)
        select.set("order", None)

    for key in group_by:
        # add all keys to the projections of the subquery so that we can use it as a join key
        if isinstance(parent_predicate, exp.Exists) or key != value.this:
            select.select(exp.alias_(key, key_aliases[key]), copy=False)

    array_keys = [key for key in key_aliases if key not in group_by]
    use_struct = len(array_keys) > 1

    if array_keys:
        # Multiple keys are collected as one struct per row, so that all of their predicates are
        # checked against the same row below
        array_alias = next_alias_name() if use_struct else key_aliases[array_keys[0]]
        array_item = (
            exp.Struct(
                expressions=[
                    exp.PropertyEQ(this=exp.to_identifier(key_aliases[key]), expression=key.copy())
                    for key in array_keys
                ]
            )
            if use_struct
            else array_keys[0].copy()
        )
        select.select(
            exp.alias_(exp.ArrayAgg(this=array_item), array_alias, quoted=False), copy=False
        )

    alias = exp.column(value.alias, table_alias)
    op_type = type(parent_predicate.parent) if parent_predicate else None

    if isinstance(parent_predicate, exp.Exists):
        alias = exp.column(next(key_aliases[key] for key in group_by), table_alias)
        parent_predicate = _replace(parent_predicate, f"NOT {alias} IS NULL")
    elif isinstance(parent_predicate, exp.All):
        assert issubclass(op_type, exp.Binary)
        if value.this in group_by:
            predicate = op_type(this=other, expression=alias)
        else:
            predicate = exp.ArrayAll(
                this=alias,
                expression=exp.Lambda(
                    this=op_type(this=other, expression=exp.column("_x")),
                    expressions=[exp.to_identifier("_x")],
                ),
            )
        # ALL is true over an empty set, represented by a missing LEFT JOIN match.
        parent_predicate = _replace(
            parent_predicate.parent, exp.paren(alias.is_(exp.null()).or_(predicate))
        )
    elif isinstance(parent_predicate, exp.Any):
        assert issubclass(op_type, exp.Binary)
        if value.this in group_by:
            predicate = op_type(this=other, expression=alias)
            parent_predicate = _replace(parent_predicate.parent, predicate)
        else:
            predicate = op_type(this=other, expression=exp.column("_x"))
            parent_predicate = _replace(
                parent_predicate.parent, f"ARRAY_ANY({alias}, _x -> {predicate})"
            )
    elif isinstance(parent_predicate, exp.In):
        if value.this in group_by:
            parent_predicate = _replace(parent_predicate, f"{other} = {alias}")
        else:
            parent_predicate = _replace(
                parent_predicate,
                f"ARRAY_ANY({alias}, _x -> _x = {parent_predicate.this})",
            )
    else:
        if zero_fill:
            alias = exp.Coalesce(this=alias, expressions=[exp.Literal.number(0)])

        if is_subquery_projection and select.parent.alias:
            alias = exp.alias_(alias, select.parent.alias)

        select.parent.replace(alias)

    array_predicates = []

    for key, _, predicate in keys:
        predicate.replace(exp.true())

        if key in group_by:
            key.replace(exp.column(key_aliases[key], table_alias))
        else:
            key.replace(
                exp.column(key_aliases[key], "_x") if use_struct else exp.to_identifier("_x")
            )
            array_predicates.append(predicate)

    if array_predicates:
        # Built as AST rather than a SQL string, because dialect-specific operators such as
        # Postgres' `@>` can't be round-tripped through the default dialect's parser.
        right = exp.ArrayAny(
            this=exp.column(array_alias, table_alias),
            expression=exp.Lambda(
                this=exp.and_(*array_predicates, copy=False), expressions=[exp.to_identifier("_x")]
            ),
        )
        parent_predicate = _replace(
            parent_predicate, exp.paren(exp.and_(parent_predicate.copy(), right, copy=False))
        )

    group = select.args.get("group")
    parent_select.join(
        select.group_by(
            *(key for key in group_by if not group or key not in group.expressions), copy=False
        ),
        # A grouped key is constant per group, so any predicate on it can be checked in the join
        on=[predicate for key, _, predicate in keys if key in group_by],
        join_type="LEFT",
        join_alias=table_alias,
        copy=False,
    )

    if on_clause_join_index is not None:
        # Move the generated LEFT JOIN before the join that owns the ON clause
        joins = parent_select.args["joins"]
        parent_select.set("joins", joins.pop(), index=on_clause_join_index, overwrite=False)


def _replace(expression: exp.Expr, condition: exp.ExpOrStr) -> exp.Expr:
    return expression.replace(exp.condition(condition))


def _is_plain_group(group: exp.Group) -> bool:
    # Grouping sets can produce a grand total on empty input. AUTO can infer no keys at all.
    return not any(
        group.args.get(arg) for arg in ("grouping_sets", "cube", "rollup", "totals")
    ) and not any(
        isinstance(e, (exp.Rollup, exp.Cube, exp.GroupingSets))
        or is_auto_grouping_element(e)
        or (isinstance(e, exp.Tuple) and not e.expressions)
        for e in group.expressions
    )


def _has_plain_explicit_group(select: exp.Select) -> bool:
    group = select.args.get("group")
    return isinstance(group, exp.Group) and not group.args.get("all") and _is_plain_group(group)


def _has_subquery_key(select: exp.Select) -> bool:
    # GROUP BY and DISTINCT can require the same expression in two clauses. Hoisting them
    # independently produces different columns, and MAX is never valid in a grouping key.
    group = select.args.get("group")
    if group and (
        group.find(exp.Subquery)
        or any(
            key.is_int or (isinstance(key, exp.Column) and not key.table)
            for key in group.expressions
        )
    ):
        return True
    order = select.args.get("order")
    return bool(select.args.get("distinct") and order and order.find(exp.Subquery))


def _returns_single_row(select: exp.Select) -> bool:
    # A scalar subquery yields NULL on empty input. A CROSS JOIN would drop the outer row.
    if any(
        value and key not in ("expressions", "with_", "from_", "joins", "where")
        for key, value in select.args.items()
    ):
        return False

    has_aggregate = False
    pending = [select.selects[0].unalias()]
    while pending:
        node = pending.pop()
        if isinstance(node, _SCALAR_AGGREGATES) and not node.expressions:
            has_aggregate = True
        elif isinstance(node, (exp.Binary, exp.Neg, exp.Paren)):
            pending.extend(node.iter_expressions())
        elif not isinstance(node, (exp.Subquery, exp.Literal, exp.Null, exp.Boolean)):
            # A projection can itself generate rows, e.g. UNNEST or a user-defined function.
            return False

    return has_aggregate or not any(select.args.get(key) for key in ("from_", "joins", "where"))


def _outer_aggregate_scopes(scopes: list[Scope]) -> set[Scope]:
    # An aggregate in a subquery can group an outer SELECT when its arguments or FILTER
    # refer to that SELECT's rows. Resolve those references before rewriting any siblings.
    owners: set[Scope] = set()
    for scope in scopes:
        if not scope.parent:
            continue
        local_tables = {name for name, _ in scope.references}
        for column in scope.find_all(exp.Column, exp.TableColumn):
            table = column.table if isinstance(column, exp.Column) else column.name
            if table and table in local_tables:
                continue
            aggregate = column.find_ancestor(
                exp.AggFunc, exp.Anonymous, exp.Filter, exp.WithinGroup
            )
            if aggregate is None:
                continue

            aggregate_select = aggregate.parent_select
            current: Scope | None = scope.parent
            aggregate_is_nested = scope.expression is aggregate_select
            while current:
                if any(not table or table == name for name, _ in current.references):
                    if aggregate_is_nested:
                        owners.add(current)
                    if table:
                        break
                aggregate_is_nested = aggregate_is_nested or current.expression is aggregate_select
                current = current.parent
    return owners


def _is_post_aggregation(expression: exp.Expr, select: exp.Select) -> bool:
    # The nearest ordinary aggregate consumes input rows, even inside a window.
    # A window aggregate consumes post-group rows.
    ancestor = expression.find_ancestor(exp.AggFunc, exp.Filter, exp.Select)
    if isinstance(ancestor, exp.Filter):
        ancestor = ancestor.this.unnest()
    if isinstance(ancestor, exp.AggFunc):
        # Look through FILTER, IGNORE NULLS and parentheses for an enclosing window.
        while (
            ancestor.parent is not select
            and ancestor.parent
            and ancestor.arg_key == "this"
            and not isinstance(ancestor.parent, (exp.Func, exp.Window))
        ):
            ancestor = ancestor.parent
        if not (ancestor.arg_key == "this" and isinstance(ancestor.parent, exp.Window)):
            return False

    node: exp.Expr | None = expression
    while node is not None and node.parent is not select:
        node = node.parent
    return node is not None and node.arg_key not in _INPUT_ROW_CLAUSES


def _is_supported_scalar_aggregate(expression: exp.Expr) -> bool:
    expression = expression.unnest()
    if isinstance(expression, _SCALAR_AGGREGATES):
        return True
    if isinstance(expression, exp.Literal):
        return expression.is_number
    if isinstance(expression, exp.Neg):
        operands = [expression.this]
    elif isinstance(expression, (exp.Add, exp.Sub, exp.Mul, exp.Div, exp.IntDiv, exp.Mod, exp.Pow)):
        operands = [expression.this, expression.expression]
    else:
        return False
    # COUNT inside arithmetic would need a non-NULL default for missing keys
    return all(
        not isinstance(operand.unnest(), exp.Count) and _is_supported_scalar_aggregate(operand)
        for operand in operands
    )


def _has_aggregate_projection(select: exp.Select) -> bool:
    windows = select.args.get("windows")
    return any(projection_has_aggregate(projection, windows) for projection in select.selects)


def _has_order_aggregate(select: exp.Select) -> bool:
    order = select.args.get("order")
    return order is not None and projection_has_aggregate(order, select.args.get("windows"))


def _other_operand(expression: object) -> exp.Expr | None:
    if isinstance(expression, (exp.Any, exp.All)):
        expression = expression.parent

    if isinstance(expression, (exp.In, exp.Binary)):
        return expression.this

    return None

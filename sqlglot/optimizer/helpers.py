from __future__ import annotations

import typing as t
from collections.abc import Iterator

from sqlglot import exp
from sqlglot.optimizer.scope import find_all_in_scope, find_in_scope, walk_in_scope

WINDOW_HAS_AGGREGATE = "window_has_aggregate"

ORDINAL_WRAPPERS = (exp.Paren, exp.Neg, exp.Pos)
GROUPING_CONTAINERS = (exp.Group, exp.GroupingSets, exp.Cube, exp.Rollup, exp.Tuple, exp.Paren)


def iter_grouping_keys(group: exp.Group) -> Iterator[exp.Expr]:
    for node in group.walk(prune=lambda n: not isinstance(n, GROUPING_CONTAINERS)):
        if isinstance(node, exp.Paren) or not isinstance(node, GROUPING_CONTAINERS):
            yield node


def is_grouping_key(node: exp.Expr) -> bool:
    parent = node.parent
    while isinstance(parent, GROUPING_CONTAINERS):
        if isinstance(parent, exp.Group):
            return True
        parent = parent.parent
    return False


def unwrap_ordinal(node: exp.Expr) -> exp.Expr:
    """Parentheses and unary signs don't disambiguate a literal from a projection ordinal."""
    while isinstance(node, ORDINAL_WRAPPERS):
        node = node.this
    return node


def is_positional_key(node: exp.Expr) -> bool:
    parent = node.parent
    while isinstance(parent, ORDINAL_WRAPPERS):
        node = parent
        parent = node.parent

    if isinstance(parent, exp.Ordered):
        order = parent.parent
        return isinstance(order, exp.Order) and isinstance(order.parent, exp.Selectable)
    if isinstance(parent, exp.Tuple) and isinstance(parent.parent, exp.Distinct):
        return parent.arg_key == "on"

    return is_grouping_key(node)


def is_table_pseudocolumn(column: exp.Column, names: set[str]) -> bool:
    if not names or not isinstance(identifier := column.this, exp.Identifier):
        return False

    return (identifier.name if identifier.quoted else identifier.name.upper()) in names


def is_implicit_group_by_all(select: exp.Select) -> bool:
    """Bare GROUP BY ALL infers its keys from the SELECT list, unlike ALL as a
    grouping-sets modifier (e.g. GROUP BY ALL CUBE (...) or GROUP BY ALL a, b)."""
    group = select.args.get("group")
    if not group or not group.args.get("all"):
        return False

    return not (
        group.expressions
        or group.args.get("cube")
        or group.args.get("rollup")
        or group.args.get("grouping_sets")
    )


def is_auto_grouping_element(key: exp.Expr) -> bool:
    return isinstance(key, exp.Var) and key.name.upper() == "AUTO"


def has_implicit_grouping(select: exp.Select) -> bool:
    """Bare GROUP BY ALL and Trino's AUTO grouping element infer keys from the SELECT list."""
    group = select.args.get("group")
    if not group:
        return False
    if group.expressions:
        return any(is_auto_grouping_element(key) for key in group.expressions)
    return is_implicit_group_by_all(select)


def projection_has_aggregate(
    projection: exp.Expr,
    windows: list[exp.Window] | None = None,
    *,
    aggregate_filter: t.Callable[[exp.AggFunc], bool] | None = None,
) -> bool:
    windowed_aggregates: set[int] = set()
    remaining_windows = {window.name: window for window in windows or []}

    for node in walk_in_scope(projection):
        if isinstance(node, exp.Window):
            target = node.this

            # parens, FILTER and IGNORE NULLS wrap that function without changing which one it is
            while isinstance(target, exp.Expr) and not isinstance(target, exp.Func):
                target = target.this

            if isinstance(target, exp.AggFunc):
                windowed_aggregates.add(id(target))

            # WINDOW w AS (...)
            #        ^ this is the node's alias
            name = node.alias

            # The loop below handles named window inheritance, e.g.:
            # WINDOW w1 AS (PARTITION BY SUM(x)), w2 AS (w1 ORDER BY 1), w3 AS (w2)
            while name:
                window = remaining_windows.pop(name, None)
                if window is None:
                    break

                if aggregate_filter is None:
                    has_aggregate = window.meta_get(WINDOW_HAS_AGGREGATE)
                    if has_aggregate is None:
                        has_aggregate = bool(find_in_scope(window, exp.AggFunc))
                        window.meta[WINDOW_HAS_AGGREGATE] = has_aggregate
                else:
                    has_aggregate = any(
                        aggregate_filter(agg) for agg in find_all_in_scope(window, exp.AggFunc)
                    )
                if has_aggregate:
                    return True

                name = window.alias
        elif (
            isinstance(node, exp.AggFunc)
            and id(node) not in windowed_aggregates
            and (aggregate_filter is None or aggregate_filter(node))
        ):
            return True

    return False

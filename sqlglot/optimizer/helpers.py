from __future__ import annotations

import typing as t

from sqlglot import exp
from sqlglot.optimizer.scope import Scope, find_all_in_scope, find_in_scope, walk_in_scope

if t.TYPE_CHECKING:
    from collections.abc import Iterable

WINDOW_HAS_AGGREGATE = "window_has_aggregate"

# The args of a MATCH_RECOGNIZE that are not part of its body: the input relation and what
# follows the closing parenthesis
MATCH_RECOGNIZE_OUTER_ARGS = ("this", "alias", "sample", "joins")


def is_match_recognize_body_part(node: exp.Expr) -> bool:
    """
    Whether `node` is one of the parts that make up the body of a MATCH_RECOGNIZE, e.g. a
    PARTITION BY key, a measure or a DEFINE item, as opposed to its input relation or alias.
    """
    return (
        isinstance(node.parent, exp.MatchRecognize)
        and node.arg_key not in MATCH_RECOGNIZE_OUTER_ARGS
    )


def in_match_recognize_body(node: exp.Expr) -> bool:
    """
    Whether `node` is in the body of a MATCH_RECOGNIZE, which the optimizer leaves as written.

    For example, in `t MATCH_RECOGNIZE (PARTITION BY k DEFINE a AS a.v > 0) AS m` the body is
    what the parentheses hold. A query nested in the body is not part of it.
    """
    parent = node.parent
    while parent and not isinstance(parent, (exp.MatchRecognize, exp.Query)):
        node = parent
        parent = node.parent

    return is_match_recognize_body_part(node)


def match_recognize_body_identifiers(match: exp.MatchRecognize) -> set[int]:
    """The ids of the identifiers in the body of `match`, without those of nested queries."""
    return {
        id(identifier)
        for part in match.iter_expressions()
        if part.arg_key not in MATCH_RECOGNIZE_OUTER_ARGS
        for identifier in find_all_in_scope(part, exp.Identifier)
    }


def reads_match_recognize_input(scope: Scope) -> bool:
    """
    Whether a query reads the output of a MATCH_RECOGNIZE through the name of its input, e.g.
    in Databricks `SELECT t.k, t.* FROM t MATCH_RECOGNIZE (...)`. Such a clause is given no
    alias, and the columns of the query that selects from it are left as written.
    """
    source = scope.sources.get("")
    return isinstance(source, Scope) and source.is_match_recognize


def has_match_recognize(scopes: Iterable[Scope]) -> bool:
    """
    Whether a statement has a MATCH_RECOGNIZE. The rules that move, prune or rename columns
    skip such a statement, because the columns in the body of the clause are not qualified,
    e.g. `SUM(v)` in MEASURES would be taken for the `v` of any other source.
    """
    return any(scope.is_match_recognize for scope in scopes)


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

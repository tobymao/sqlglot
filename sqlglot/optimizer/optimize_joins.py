from __future__ import annotations
from collections.abc import Iterable, Iterator

from sqlglot import exp
from sqlglot._typing import E
from sqlglot.errors import OptimizeError
from sqlglot.helper import tsort
from sqlglot.optimizer.scope import traverse_scope


def optimize_joins(expression: E) -> E:
    """
    Removes cross joins if possible and reorder joins based on predicate dependencies.

    Example:
        >>> from sqlglot import parse_one
        >>> optimize_joins(parse_one("SELECT * FROM x CROSS JOIN y JOIN z ON x.a = z.a AND y.a = z.a")).sql()
        'SELECT * FROM x JOIN z ON x.a = z.a AND TRUE JOIN y ON y.a = z.a'
    """

    for _, joins in _reorderable_join_groups(expression, expression.find_all(exp.Select)):
        references: dict[str, list[exp.Join]] = {}
        cross_joins: list[tuple[str, exp.Join]] = []

        for join in joins:
            tables = other_table_names(join)

            if tables:
                for table in tables:
                    references[table] = references.get(table, []) + [join]
            else:
                cross_joins.append((join.alias_or_name, join))

        for name, join in cross_joins:
            for dep in references.get(name, []):
                # An ANTI join's ON clause is negated, i.e. NOT EXISTS(a AND b) is not
                # equivalent to b AND NOT EXISTS(a), so its conjuncts can't be extracted
                if dep.kind == "ANTI":
                    continue

                on = dep.args["on"]

                # Only conjuncts can be extracted, i.e. `a OR b` is not `b AND (a OR TRUE)`
                if isinstance(on, exp.And):
                    if len(other_table_names(dep)) < 2:
                        continue

                    for predicate in on.flatten():
                        if name in exp.column_table_names(predicate):
                            predicate.replace(exp.true())
                            predicate = exp._combine(
                                [join.args.get("on"), predicate], exp.And, copy=False
                            )
                            join.on(predicate, append=False, copy=False)

    expression = reorder_joins(expression)
    expression = normalize(expression)
    return expression


def reorder_joins(expression: E) -> E:
    """
    Reorder joins by topological sort order based on predicate references.
    """
    parents = (from_.parent for from_ in expression.find_all(exp.From))
    for parent, joins in _reorderable_join_groups(expression, parents):
        from_ = parent.args["from_"]
        joins_by_name = {join.alias_or_name: join for join in joins}
        dag = {name: other_table_names(join) for name, join in joins_by_name.items()}
        parent.set(
            "joins",
            [
                joins_by_name[name]
                for name in tsort(dag)
                if name != from_.alias_or_name and name in joins_by_name
            ],
        )
    return expression


def _reorderable_join_groups(
    expression: exp.Expr, parents: Iterable[exp.Expr | None]
) -> Iterator[tuple[exp.Expr, list[exp.Join]]]:
    scopes = None
    for parent in parents:
        if parent is None:
            raise OptimizeError("FROM clause without parent expression")
        joins = parent.args.get("joins") or []
        if not joins or not _is_reorderable(joins):
            continue
        if isinstance(parent, exp.Select) and (
            any(join.args.get("using") or join.method == "NATURAL" for join in joins)
            or any(s.find(exp.Star) for s in parent.selects)
        ):
            if scopes is None:
                scopes = {id(s.expression): s for s in traverse_scope(expression)}
            scope = scopes.get(id(parent))
            if scope and (scope.exposes_implicit_join_columns or scope.implicit_join_keys):
                continue
        yield parent, joins


def normalize(expression: E) -> E:
    """
    Remove INNER and OUTER from joins as they are optional.
    """
    natural_joins = None
    for join in expression.find_all(exp.Join):
        if join.method == "NATURAL":
            if natural_joins is None:
                natural_joins = {
                    id(j)
                    for s in traverse_scope(expression)
                    if None in s.implicit_join_keys
                    for j in s.joins
                    if j.method == "NATURAL"
                }
            if id(join) in natural_joins:
                continue
        if (
            join.kind in ("ASOF", "PASTE")
            or join.method in ("ASOF", "POSITIONAL")
            or join.args.get("nearest")
        ):
            continue

        if not any(join.args.get(k) for k in exp.Join.QUALIFIERS):
            join.set("kind", "CROSS")

        if join.kind == "CROSS":
            # SQLite and MySQL allow CROSS JOIN predicates, which must keep filtering rows.
            on = join.args.get("on")
            if join.args.get("using") or (on and on != exp.true()):
                join.set("kind", None)
            else:
                join.set("on", None)
        else:
            if join.kind in ("INNER", "OUTER"):
                join.set("kind", None)

            if not join.args.get("on") and not join.args.get("using"):
                join.set("on", exp.true())
    return expression


def other_table_names(join: exp.Join) -> set[str]:
    on = join.args.get("on")
    return exp.column_table_names(on, join.alias_or_name) if on else set()


def _is_reorderable(joins: Iterable[exp.Join]) -> bool:
    """
    Checks if joins can be reordered without changing query semantics.

    Joins with a side (LEFT, RIGHT, FULL) cannot be reordered easily,
    the order affects which rows are included in the result.
    PASTE and POSITIONAL joins pair rows by position, so reordering changes their pairings.
    ASOF and ANY joins select a match based on all their predicates and input rows.
    NEAREST joins select top-k matches, which depend on the input rows.
    Unnamed join operands, such as parenthesized joins, cannot be tracked by name.

    Example:
        >>> from sqlglot import parse_one, exp
        >>> from sqlglot.optimizer.optimize_joins import _is_reorderable
        >>> ast = parse_one("SELECT * FROM x JOIN y ON x.id = y.id JOIN z ON y.id = z.id")
        >>> _is_reorderable(ast.find(exp.Select).args.get("joins", []))
        True
        >>> ast = parse_one("SELECT * FROM x LEFT JOIN y ON x.id = y.id JOIN z ON y.id = z.id")
        >>> _is_reorderable(ast.find(exp.Select).args.get("joins", []))
        False
    """
    return not any(
        join.side
        or join.kind in ("ASOF", "ANY", "PASTE")
        or join.method in ("ASOF", "POSITIONAL")
        or join.args.get("nearest")
        or not join.alias_or_name
        for join in joins
    )

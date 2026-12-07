from __future__ import annotations

import typing as t

from sqlglot import alias, exp
from sqlglot.errors import OptimizeError
from sqlglot.optimizer.helpers import has_match_recognize, is_table_pseudocolumn
from sqlglot.optimizer.scope import traverse_scope
from sqlglot.schema import ensure_schema

if t.TYPE_CHECKING:
    from sqlglot._typing import E
    from sqlglot.schema import Schema
    from sqlglot.dialects.dialect import DialectType


def isolate_table_selects(
    expression: E,
    schema: dict[str, object] | Schema | None = None,
    dialect: DialectType = None,
) -> E:
    schema = ensure_schema(schema, dialect=dialect)

    table_pseudocolumns = schema.dialect.TABLE_PSEUDOCOLUMNS if schema.dialect else set()

    scopes = traverse_scope(expression)
    if has_match_recognize(scopes):
        return expression

    for scope in scopes:
        if len(scope.selected_sources) == 1:
            continue

        # A SELECT * wrapper hides pseudocolumns supplied by the underlying table.
        if table_pseudocolumns and any(
            is_table_pseudocolumn(c, table_pseudocolumns) for c in scope.columns
        ):
            continue

        for _, source in scope.selected_sources.values():
            assert source.parent

            if (
                not isinstance(source, exp.Table)
                or not schema.column_names(source)
                or isinstance(source.parent, exp.Subquery)
                or isinstance(source.parent.parent, exp.Table)
            ):
                continue

            if not source.alias:
                raise OptimizeError("Tables require an alias. Run qualify_tables optimization.")

            source.replace(
                exp.select("*")
                .from_(
                    alias(source, source.alias_or_name, table=True),
                    copy=False,
                )
                .subquery(source.alias, copy=False)
            )

    return expression

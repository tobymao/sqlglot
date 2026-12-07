from __future__ import annotations

import typing as t

from sqlglot import exp
from sqlglot.dialects.dialect import Dialect, DialectType
from sqlglot.optimizer.scope import find_all_in_scope

if t.TYPE_CHECKING:
    from sqlglot._typing import E


@t.overload
def normalize_identifiers(
    expression: E, dialect: DialectType = None, store_original_column_identifiers: bool = False
) -> E: ...


@t.overload
def normalize_identifiers(
    expression: str, dialect: DialectType = None, store_original_column_identifiers: bool = False
) -> exp.Identifier: ...


def normalize_identifiers(expression, dialect=None, store_original_column_identifiers=False):
    """
    Normalize identifiers by converting them to either lower or upper case,
    ensuring the semantics are preserved in each case (e.g. by respecting
    case-sensitivity).

    This transformation reflects how identifiers would be resolved by the engine corresponding
    to each SQL dialect, and plays a very important role in the standardization of the AST.

    It's possible to make this a no-op by adding a special comment next to the
    identifier of interest:

        SELECT a /* sqlglot.meta case_sensitive */ FROM table

    In this example, the identifier `a` will not be normalized.

    Note:
        Some dialects (e.g. DuckDB) treat all identifiers as case-insensitive even
        when they're quoted, so in these cases all identifiers are normalized.

    Known limitation:
        Engines that preserve case expose it as data, i.e., as output column names, so normalizing
        can change what a statement produces. E.g., `CREATE TABLE t AS SELECT 1 AS Foo` materializes
        a `foo` column in DuckDB after this transformation, instead of `Foo`.

    Example:
        >>> import sqlglot
        >>> expression = sqlglot.parse_one('SELECT Bar.A AS A FROM "Foo".Bar')
        >>> normalize_identifiers(expression).sql()
        'SELECT bar.a AS a FROM "Foo".bar'
        >>> normalize_identifiers("foo", dialect="snowflake").sql(dialect="snowflake")
        'FOO'

    Args:
        expression: The expression to transform.
        dialect: The dialect to use in order to decide how to normalize identifiers.
        store_original_column_identifiers: Whether to store the original column identifiers in
            the meta data of the expression in case we want to undo the normalization at a later point.

    Returns:
        The transformed expression.
    """
    dialect = Dialect.get_or_raise(dialect)

    if isinstance(expression, str):
        expression = exp.parse_identifier(expression, dialect=dialect)

    preserve_symbol_case = dialect.MATCH_RECOGNIZE_PRESERVE_SYMBOL_CASE
    symbol_spellings = {}
    for node in expression.walk(prune=lambda n: bool(n.meta_get("case_sensitive"))):
        if node.meta_get("case_sensitive"):
            continue

        # A dot chain is recorded once, at its outermost Dot. Ancestors are visited before
        # their descendants, so none of the names it wraps have been normalized yet
        if (
            store_original_column_identifiers
            and isinstance(node, (exp.Column, exp.Dot))
            and not isinstance(node.parent, exp.Dot)
        ):
            if isinstance(node, exp.Column):
                node.meta["dot_parts"] = [p.name for p in node.parts]
            elif not node.is_star:
                root, dot_parts = node, []
                while isinstance(root, exp.Dot):
                    dot_parts.append(root.expression.name)
                    root = root.this

                dot_parts.reverse()

                # The chain may be rooted at a column (j.k), or at an arbitrary expression (f().k)
                if isinstance(root, exp.Column):
                    dot_parts = [p.name for p in root.parts] + dot_parts

                root.meta["dot_parts"] = dot_parts

        if preserve_symbol_case and isinstance(node, exp.MatchRecognize):
            # CLASSIFIER() returns the spelling in DEFINE. Use it for every
            # reference to that symbol, including references with different casing.
            names = {}
            definitions = node.args.get("define") or []
            for definition in definitions:
                if identifier := definition.args.get("alias"):
                    names[dialect.normalize_identifier(identifier.copy()).name] = identifier.name
                    symbol_spellings[id(identifier)] = identifier.name
            for clause in [*(node.args.get("measures") or []), *definitions]:
                for column in find_all_in_scope(clause, exp.Column):
                    if column.table:
                        prefix = column.parts[0]
                        name = dialect.normalize_identifier(prefix.copy()).name
                        if name in names:
                            symbol_spellings[id(prefix)] = names[name]

        if isinstance(node, exp.Identifier):
            if symbol_spellings and id(node) in symbol_spellings:
                node.set("this", symbol_spellings[id(node)])
            else:
                dialect.normalize_identifier(node)

    return expression

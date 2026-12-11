from __future__ import annotations

import typing as t

from sqlglot import exp
from sqlglot.errors import ErrorLevel
from sqlglot.parsers.trino import TrinoParser
from sqlglot.tokens import TokenType, Token

if t.TYPE_CHECKING:
    from sqlglot.dialects.dialect import DialectType
    from sqlglot.dialects.hive import Hive
    from sqlglot.dialects.trino import Trino
    from sqlglot.schema import Schema


class AthenaTrinoParser(TrinoParser):
    SUPPORTS_GROUP_BY_AUTO = False

    STATEMENT_PARSERS = {
        **TrinoParser.STATEMENT_PARSERS,
        TokenType.EXECUTE: lambda self: self._parse_command(),
        TokenType.USING: lambda self: self._parse_as_command(self._prev),
    }

    DDL_SELECT_TOKENS = {*TrinoParser.DDL_SELECT_TOKENS, TokenType.USING}

    def _parse_ddl_select(self) -> exp.Expr | None:
        if self._match(TokenType.USING):
            return self._parse_as_command(self._prev)

        return super()._parse_ddl_select()


class AthenaParser(AthenaTrinoParser):
    def __init__(
        self,
        error_level: ErrorLevel | None = None,
        error_message_context: int = 100,
        max_errors: int = 3,
        max_nodes: int = -1,
        dialect: DialectType = None,
        hive: Hive | None = None,
        trino: Trino | None = None,
        *,
        schema: dict[str, object] | Schema | None = None,
    ) -> None:
        from sqlglot.dialects.hive import Hive
        from sqlglot.dialects.trino import Trino

        hive = hive or Hive()
        trino = trino or Trino()

        super().__init__(
            error_level=error_level,
            error_message_context=error_message_context,
            max_errors=max_errors,
            max_nodes=max_nodes,
            dialect=dialect,
            schema=schema,
        )

        self._hive_parser = hive.parser(
            schema=schema,
            error_level=error_level,
            error_message_context=error_message_context,
            max_errors=max_errors,
            max_nodes=max_nodes,
        )
        self._trino_parser = AthenaTrinoParser(
            schema=schema,
            error_level=error_level,
            error_message_context=error_message_context,
            max_errors=max_errors,
            max_nodes=max_nodes,
            dialect=trino,
        )

    def parse(self, raw_tokens: list[Token], sql: str) -> list[exp.Expr | None]:
        if raw_tokens and raw_tokens[0].token_type == TokenType.HIVE_TOKEN_STREAM:
            return self._hive_parser.parse(raw_tokens[1:], sql)

        return self._trino_parser.parse(raw_tokens, sql)

    def parse_into(
        self,
        expression_types: exp.IntoType,
        raw_tokens: list[Token],
        sql: str | None = None,
    ) -> list[exp.Expr | None]:
        if raw_tokens and raw_tokens[0].token_type == TokenType.HIVE_TOKEN_STREAM:
            return self._hive_parser.parse_into(expression_types, raw_tokens[1:], sql)

        return self._trino_parser.parse_into(expression_types, raw_tokens, sql)

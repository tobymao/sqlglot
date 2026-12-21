from __future__ import annotations

import typing as t

from sqlglot import exp, parser
from sqlglot.dialects.dialect import build_date_delta, build_formatted_time
from sqlglot.helper import seq_get
from sqlglot.parsers.spark import SparkParser
from sqlglot.tokens import TokenType


class DatabricksParser(SparkParser):
    MATCH_RECOGNIZE_APPLIES_TO_JOINS = True
    LOG_DEFAULTS_TO_LN = True
    STRICT_CAST = True
    COLON_IS_VARIANT_EXTRACT = True
    COLON_CHAIN_IS_SINGLE_EXTRACT = False

    STATEMENT_PARSERS = {
        **SparkParser.STATEMENT_PARSERS,
        TokenType.OPTIMIZE: lambda self: self._parse_optimize(),
    }

    FUNCTIONS: t.ClassVar[dict[str, t.Callable]] = {
        # Databricks searches an index and returns its columns, not BigQuery's fixed schema.
        **{k: v for k, v in SparkParser.FUNCTIONS.items() if k != "VECTOR_SEARCH"},
        "IFF": exp.If.from_arg_list,
        "GETDATE": exp.CurrentTimestamp.from_arg_list,
        "DATEDIFF": build_date_delta(exp.DateDiff),
        "DATE_DIFF": build_date_delta(exp.DateDiff),
        "NOW": exp.CurrentTimestamp.from_arg_list,
        "TO_DATE": build_formatted_time(exp.TsOrDsToDate),
        "UNIFORM": lambda args: exp.Uniform(
            this=seq_get(args, 0), expression=seq_get(args, 1), seed=seq_get(args, 2)
        ),
    }

    NO_PAREN_FUNCTION_PARSERS = {
        **SparkParser.NO_PAREN_FUNCTION_PARSERS,
        "CURDATE": lambda self: self.expression(
            self._parse_wrapped(exp.CurrentDate, optional=True)
        ),
        "CURRENT_PATH": lambda self: self.expression(
            self._parse_wrapped(exp.CurrentPath, optional=True)
        ),
    }

    FUNCTION_PARSERS = {
        **SparkParser.FUNCTION_PARSERS,
        "REGR_AVGX": lambda self: self._parse_distinct_arg_function(exp.RegrAvgx, distinct_index=1),
        "REGR_AVGY": lambda self: self._parse_distinct_arg_function(exp.RegrAvgy),
        "REGR_SXX": lambda self: self._parse_distinct_arg_function(exp.RegrSxx, distinct_index=1),
        "REGR_SXY": lambda self: self._parse_distinct_arg_function(exp.RegrSxy),
        "REGR_SYY": lambda self: self._parse_distinct_arg_function(exp.RegrSyy, distinct_index=1),
    }

    FACTOR = {
        **SparkParser.FACTOR,
        TokenType.COLON: exp.JSONExtract,
    }

    COLUMN_OPERATORS = {
        **parser.Parser.COLUMN_OPERATORS,
        TokenType.QDCOLON: lambda self, this, to: self.build_cast(
            False,
            this=this,
            to=to,
        ),
    }
    CAST_COLUMN_OPERATORS = {
        *SparkParser.CAST_COLUMN_OPERATORS,
        TokenType.QDCOLON,
    }

    def _parse_optimize(self) -> exp.Optimize | exp.Command:
        start = self._prev
        table = self._parse_table_parts_fast(allow_keywords=True)
        if table and len(table.parts) <= 3:
            optimize = exp.Optimize(this=self.validate_expression(table))
            if self._match(TokenType.FULL, expression=optimize):
                optimize.set("full", True)
            optimize.set("where", self._parse_where())
            if self._match_text_seq("ZORDER", "BY"):
                self._add_comments(optimize)
                columns = self._parse_wrapped_csv(
                    lambda: (
                        self.expression(name.to_column(copy=False), comments=name.comments)
                        if (name := self._parse_table_parts_fast(allow_keywords=True))
                        else self.raise_error("Expected a column name in ZORDER BY")
                    )
                )
                optimize.set("zorder", columns)
            if not self._curr:
                return self.expression(optimize)

        command = self._parse_as_command(start)
        command.set("this", start.text.upper())
        return self.expression(command)

    def _parse_primary_key_part(self) -> exp.Expr | None:
        this = super()._parse_primary_key_part()
        if this and self._match_text_seq("TIMESERIES"):
            return self.expression(exp.TimeseriesKey(this=this))
        return this

    def _parse_cluster_property(self):
        if self._match_texts(("AUTO", "NONE")):
            return self.expression(exp.ClusterProperty(this=self._prev.text.upper()))
        return super()._parse_cluster_property()

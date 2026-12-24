from __future__ import annotations

import re
import typing as t

from sqlglot import exp, parser
from sqlglot.parser import build_array_sort_nulls_last
from sqlglot.dialects.dialect import (
    binary_from_function,
    build_formatted_time,
    build_regexp_extract,
    build_replace_with_optional_replacement,
    date_trunc_to_time,
)
from sqlglot.helper import seq_get
from sqlglot.time import format_time
from sqlglot.tokens import TokenType

if t.TYPE_CHECKING:
    from sqlglot.dialects.dialect import Dialect


def _build_approx_percentile(args: list) -> exp.Expr:
    if len(args) == 4:
        return exp.ApproxQuantile(
            this=seq_get(args, 0),
            weight=seq_get(args, 1),
            quantile=seq_get(args, 2),
            accuracy=seq_get(args, 3),
        )
    if len(args) == 3:
        return exp.ApproxQuantile(
            this=seq_get(args, 0), quantile=seq_get(args, 1), accuracy=seq_get(args, 2)
        )
    return exp.ApproxQuantile.from_arg_list(args)


def _build_date_trunc(args: list) -> exp.DateTrunc | exp.TimestampTrunc:
    # Presto/Trino DATE_TRUNC returns the type of its input
    trunc = date_trunc_to_time(args)
    trunc.set("input_type_preserved", True)
    return trunc


def _build_from_unixtime(args: list) -> exp.Expr:
    if len(args) == 3:
        return exp.UnixToTime(
            this=seq_get(args, 0),
            hours=seq_get(args, 1),
            minutes=seq_get(args, 2),
        )
    if len(args) == 2:
        return exp.UnixToTime(this=seq_get(args, 0), zone=seq_get(args, 1))

    return exp.UnixToTime.from_arg_list(args)


# A Joda field is a run of one letter, e.g. yyyy, or seconds with milliseconds
JODA_FIELD_RE = re.compile(r"ss\.SSS|([A-Za-z])\1*")

# A plain signed decimal, e.g. 6, -1.5 or +.5
INTERVAL_DECIMAL_RE = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)")


def _build_format_datetime(args: list) -> exp.Expr:
    from sqlglot.dialects.presto import Presto

    fmt = seq_get(args, 1)

    # Formats with quoted text, a literal % or a field without a mapping are left as is
    if (
        len(args) != 2
        or not (fmt and fmt.is_string and fmt.name)
        or "'" in fmt.name
        or "%" in fmt.name
        or any(f.group(0) not in Presto.JODA_TIME_MAPPING for f in JODA_FIELD_RE.finditer(fmt.name))
    ):
        return exp.Anonymous(this="FORMAT_DATETIME", expressions=args)

    return exp.TimeToStr(
        this=seq_get(args, 0),
        format=exp.Literal.string(
            format_time(fmt.name, Presto.JODA_TIME_MAPPING, Presto.JODA_TIME_TRIE)
        ),
        joda=True,
    )


def _build_to_char(args: list, dialect: Dialect) -> exp.TimeToStr:
    fmt = seq_get(args, 1)
    if isinstance(fmt, exp.Literal):
        # We uppercase this to match Teradata's format mapping keys
        fmt.set("this", fmt.this.upper())

    # We use "teradata" on purpose here, because the time formats are different in Presto.
    # See https://prestodb.io/docs/current/functions/teradata.html?highlight=to_char#to_char
    return build_formatted_time(exp.TimeToStr, "teradata")(args, dialect)


class PrestoParser(parser.Parser):
    SUPPORTS_TABLE_QUERY = True

    VALUES_FOLLOWED_BY_PAREN = False
    ZONE_AWARE_TIMESTAMP_CONSTRUCTOR = True
    AT_TIME_ZONE_READS_SESSION_ZONE = True

    NO_PAREN_FUNCTIONS = {
        **parser.Parser.NO_PAREN_FUNCTIONS,
        TokenType.LOCALTIME: exp.Localtime,
        TokenType.LOCALTIMESTAMP: exp.Localtimestamp,
    }

    TABLE_ALIAS_TOKENS = parser.Parser.TABLE_ALIAS_TOKENS | {
        TokenType.ANTI,
        TokenType.SEMI,
    }

    FUNCTIONS = {
        **parser.Parser.FUNCTIONS,
        "ARBITRARY": exp.AnyValue.from_arg_list,
        "APPROX_DISTINCT": exp.ApproxDistinct.from_arg_list,
        "APPROX_PERCENTILE": _build_approx_percentile,
        "ARRAY_SORT": build_array_sort_nulls_last,
        "AT_TIMEZONE": lambda args, dialect: exp.AtTimeZone(
            this=seq_get(args, 0),
            zone=seq_get(args, 1),
            session_zone=dialect.settings.get("session_time_zone") or True,
        ),
        "BITWISE_AND": binary_from_function(exp.BitwiseAnd),
        "BITWISE_NOT": lambda args: exp.BitwiseNot(this=seq_get(args, 0)),
        "BITWISE_OR": binary_from_function(exp.BitwiseOr),
        "BITWISE_XOR": binary_from_function(exp.BitwiseXor),
        "CARDINALITY": exp.ArraySize.from_arg_list,
        "CONTAINS": exp.ArrayContains.from_arg_list,
        "DATE_ADD": lambda args: exp.DateAdd(
            this=seq_get(args, 2), expression=seq_get(args, 1), unit=seq_get(args, 0)
        ),
        "DATE_DIFF": lambda args: exp.DateDiff(
            this=seq_get(args, 2), expression=seq_get(args, 1), unit=seq_get(args, 0)
        ),
        "DATE_FORMAT": build_formatted_time(exp.TimeToStr),
        "DATE_PARSE": build_formatted_time(exp.StrToTime),
        "DATE_TRUNC": _build_date_trunc,
        "DAY_OF_WEEK": exp.DayOfWeekIso.from_arg_list,
        "DOW": exp.DayOfWeekIso.from_arg_list,
        "DOY": exp.DayOfYear.from_arg_list,
        "ELEMENT_AT": lambda args: exp.Bracket(
            this=seq_get(args, 0), expressions=[seq_get(args, 1)], source_offset=1, safe=True
        ),
        "FORMAT_DATETIME": _build_format_datetime,
        "FROM_HEX": exp.Unhex.from_arg_list,
        "FROM_UNIXTIME": _build_from_unixtime,
        "FROM_UTF8": lambda args: exp.Decode(
            this=seq_get(args, 0), replace=seq_get(args, 1), charset=exp.Literal.string("utf-8")
        ),
        "JSON_FORMAT": lambda args: exp.JSONFormat(
            this=seq_get(args, 0), options=seq_get(args, 1), is_json=True
        ),
        "LEVENSHTEIN_DISTANCE": exp.Levenshtein.from_arg_list,
        "NOW": exp.CurrentTimestamp.from_arg_list,
        "REGEXP_EXTRACT": build_regexp_extract(exp.RegexpExtract),
        "REGEXP_EXTRACT_ALL": build_regexp_extract(exp.RegexpExtractAll),
        "REGEXP_REPLACE": lambda args: exp.RegexpReplace(
            this=seq_get(args, 0),
            expression=seq_get(args, 1),
            replacement=seq_get(args, 2) or exp.Literal.string(""),
        ),
        "REPLACE": build_replace_with_optional_replacement,
        "ROW": exp.Struct.from_arg_list,
        "SEQUENCE": exp.GenerateSeries.from_arg_list,
        "SET_AGG": exp.ArrayUniqueAgg.from_arg_list,
        "SPLIT_TO_MAP": exp.StrToMap.from_arg_list,
        "STRPOS": lambda args: exp.StrPosition(
            this=seq_get(args, 0), substr=seq_get(args, 1), occurrence=seq_get(args, 2)
        ),
        "SLICE": lambda args: exp.ArraySlice(
            this=seq_get(args, 0),
            start=seq_get(args, 1),
            end=seq_get(args, 2),
            is_length=True,
        ),
        "TO_CHAR": _build_to_char,
        "TO_UNIXTIME": exp.TimeToUnix.from_arg_list,
        "TO_UTF8": lambda args: exp.Encode(
            this=seq_get(args, 0), charset=exp.Literal.string("utf-8")
        ),
        "MD5": exp.MD5Digest.from_arg_list,
        "SHA1": exp.SHA1Digest.from_arg_list,
        "SHA256": lambda args: exp.SHA2Digest(
            this=seq_get(args, 0), length=exp.Literal.number(256)
        ),
        "SHA512": lambda args: exp.SHA2Digest(
            this=seq_get(args, 0), length=exp.Literal.number(512)
        ),
        "WEEK": exp.WeekOfYear.from_arg_list,
        "WITH_TIMEZONE": lambda args: exp.Timestamp(
            this=seq_get(args, 0), zone=seq_get(args, 1), with_tz=True
        ),
    }

    FUNCTION_PARSERS = {k: v for k, v in parser.Parser.FUNCTION_PARSERS.items() if k != "TRIM"}

    STATEMENT_PARSERS = {
        **parser.Parser.STATEMENT_PARSERS,
        TokenType.SHOW: lambda self: self._parse_show(),
    }

    SHOW_NAME_PARTS = {"CATALOGS": 0, "SCHEMAS": 1, "TABLES": 2, "COLUMNS": 3, "STATS": 3}

    def _parse_show(self) -> exp.Show | exp.Command:
        start = self._prev
        if self._match_texts(self.SHOW_NAME_PARTS):
            show = self._parse_show_presto(self._prev.text.upper())
            if show and not self._curr:
                return show
        return self._parse_as_command(start, include_trailing_comments=True)

    def _parse_show_presto(self, this: str) -> exp.Show | None:
        show = self.expression(exp.Show(this=this))
        max_parts = self.SHOW_NAME_PARTS[this]
        stats = this == "STATS"
        if stats and not self._match(TokenType.FOR, expression=show):
            return None

        if stats or (max_parts and self._match_set((TokenType.FROM, TokenType.IN))):
            self._add_comments(show)
            catalog = db = name = None
            for _ in range(max_parts):
                catalog, db = db, name
                name = self._parse_id_var(
                    any_token=self._curr.token_type not in self.TEXT_MATCH_EXCLUDED_TOKENS
                )
                if not name:
                    return None
                if not self._match(TokenType.DOT, expression=name):
                    break
            else:
                return None
            table = self.expression(exp.Table(this=name, db=db, catalog=catalog))
            show.set("target" if stats else "from_", table)
        elif this == "COLUMNS":
            return None

        if not stats and self._match(TokenType.LIKE, expression=show):
            like = self._parse_string()
            if not like:
                return None
            if self._match(TokenType.ESCAPE, expression=like):
                escape = self._parse_string()
                if not escape:
                    return None
                like = self.expression(exp.Escape(this=like, expression=escape))
            show.set("like", like)

        return show

    def _parse_interval_span(
        self, this: exp.Expr, parse_function_unit: bool = True
    ) -> exp.Interval:
        interval = super()._parse_interval_span(this, parse_function_unit=parse_function_unit)
        amount = interval.this

        if (
            isinstance(amount, exp.Neg)
            and (literal := amount.this).is_string
            and not isinstance(interval.args.get("unit"), exp.IntervalSpan)
            and INTERVAL_DECIMAL_RE.fullmatch(literal.name)
        ):
            # Presto and Trino apply a sign that precedes a quoted amount to the number, so fold it
            # into the amount. MySQL negates the number itself, which rounds differently, so the
            # fold must not live in the base parser. A padded or compound amount stays a negation.
            value = literal.name.lstrip("+")
            literal.set("this", value[1:] if value.startswith("-") else f"-{value}")
            if amount.comments:
                literal.add_comments(amount.pop_comments(), prepend=True)
            interval.set("this", literal)

        return interval

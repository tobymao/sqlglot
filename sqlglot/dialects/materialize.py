from __future__ import annotations

import re

from sqlglot import exp
from sqlglot.dialects.postgres import Postgres
from sqlglot.generators.materialize import MaterializeGenerator
from sqlglot.parsers.materialize import MaterializeParser
from sqlglot.typing import annotate_negated_literal


class Materialize(Postgres):
    EXPRESSION_METADATA = {
        **Postgres.EXPRESSION_METADATA,
        exp.Neg: {"annotator": annotate_negated_literal},
    }
    NORMALIZE_NOT_NULL = True
    NUMBERS_CAN_BE_UNDERSCORE_SEPARATED = False
    EXTRACT_DECIMAL_MIN_VERSION = (0,)

    UNESCAPED_SEQUENCES = {"\\a": "a", "\\v": "v"}

    class Tokenizer(Postgres.Tokenizer):
        # An ASCII digit after $ starts a parameter. Other characters can start a tag.
        HEREDOC_TAG_PATTERN = re.compile(r"[^0-9$][^$]*")
        UNICODE_IDENTIFIERS = []
        NUMERIC_ESCAPES = {"u": (16, 4, 4, 0xFFFF), "U": (16, 8, 8, 0x10FFFF)}

    Parser = MaterializeParser

    Generator = MaterializeGenerator

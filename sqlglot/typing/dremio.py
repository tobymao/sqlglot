from __future__ import annotations

import typing as t

from sqlglot import exp
from sqlglot.typing import EXPRESSION_METADATA, annotate_signed_integer_literal

if t.TYPE_CHECKING:
    from sqlglot.optimizer.annotate_types import TypeAnnotator


def _annotate_mod(self: TypeAnnotator, expression: exp.Mod) -> exp.Expr:
    self._annotate_binary(expression)
    left, right = expression.left, expression.right
    if (
        left
        and right
        and left.is_type(exp.DType.INT, exp.DType.BIGINT)
        and right.is_type(exp.DType.INT, exp.DType.BIGINT)
    ):
        self._set_type(expression, right.type)
    return expression


EXPRESSION_METADATA = {
    **EXPRESSION_METADATA,
    exp.Literal: {"annotator": annotate_signed_integer_literal},
    exp.Neg: {"annotator": annotate_signed_integer_literal},
    exp.Mod: {"annotator": _annotate_mod},
}

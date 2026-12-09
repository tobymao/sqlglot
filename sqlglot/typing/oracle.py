from __future__ import annotations

from sqlglot import exp
from sqlglot.typing import EXPRESSION_METADATA

EXPRESSION_METADATA = {
    **EXPRESSION_METADATA,
    exp.StrToTime: {
        "annotator": lambda self, e: self._set_type(
            e, e.args.get("target_type") or exp.DType.TIMESTAMP
        )
    },
}

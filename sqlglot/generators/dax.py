from __future__ import annotations

from sqlglot import exp, generator
from sqlglot.dialects.dialect import rename_func


class DAXGenerator(generator.Generator):
    AFTER_HAVING_MODIFIER_TRANSFORMS = generator.AFTER_HAVING_MODIFIER_TRANSFORMS

    TRANSFORMS = {
        **generator.Generator.TRANSFORMS,
        exp.Greatest: rename_func("MAX"),
        exp.Is: lambda self, e: self.func("ISBLANK", e.this),
        exp.Least: rename_func("MIN"),
        exp.Null: lambda *_: "BLANK()",
        exp.SafeDivide: rename_func("DIVIDE"),
    }

    def concat_sql(self, expression: exp.Concat) -> str:
        return self.expressions(expression, sep=" & ", flat=True)

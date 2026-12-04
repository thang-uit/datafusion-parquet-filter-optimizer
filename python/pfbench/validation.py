"""Typed cross-engine validation for small aggregate outputs."""

from __future__ import annotations

import re
from datetime import datetime
from decimal import Decimal, InvalidOperation


def _number(value):
    if value is None:
        return None
    try:
        return Decimal(str(value))
    except InvalidOperation:
        return None


def _numeric_type(name: str) -> bool:
    # PostgreSQL type OIDs: integers, floats, numeric. Other types stay textual.
    return bool(
        re.search(r"int|float|double|decimal|numeric|real|hugeint", name, re.IGNORECASE)
    ) or name in {"20", "21", "23", "700", "701", "1700"}


def _decimal_unit(name: str) -> Decimal:
    found = re.search(
        r"(?:Decimal(?:128|256)?|NUMERIC)\(\s*\d+\s*,\s*(\d+)\s*\)", name, re.IGNORECASE
    )
    return Decimal(10) ** -int(found[1]) if found else Decimal(0)


def _integer_type(name: str) -> bool:
    return bool(re.search(r"int", name, re.IGNORECASE)) or name in {"20", "21", "23"}


def equivalent(
    left: dict, right: dict, *, relative=Decimal("1e-8"), absolute=Decimal("1e-7")
) -> bool:
    """Compare multisets, preserving NULL and duplicate multiplicity.

    Same-type decimals/integers are exact. Cross-type decimal vs float permits
    one unit at the declared decimal scale because engines choose different AVG
    output types (DataFusion truncates decimal AVG to its declared output scale).
    Floating arithmetic uses an explicit tolerance. Text remains exact.
    """
    a, b = left["rows"], right["rows"]
    width = len(left["columns"])
    if len(a) != len(b) or width != len(right["columns"]):
        return False
    lt = left.get("column_types", [""] * width)
    rt = right.get("column_types", [""] * width)
    numeric = [
        (_numeric_type(x) and _numeric_type(y)) or (not x and not y)
        for x, y in zip(lt, rt, strict=True)
    ]

    def key(row):
        cells = []
        for index, value in enumerate(row):
            number = _number(value) if numeric[index] else None
            if value is None:
                cells.append((0, ""))
            elif number is not None and number.is_finite():
                cells.append((1, number))
            else:
                cells.append((2, str(value).replace("T", " ")))
        return tuple(cells)

    if any(len(row) != width for row in a + b):
        return False
    for row_a, row_b in zip(sorted(a, key=key), sorted(b, key=key), strict=True):
        for index, (x, y) in enumerate(zip(row_a, row_b, strict=True)):
            if x is None or y is None:
                if x is not None or y is not None:
                    return False
                continue
            nx, ny = (_number(x), _number(y)) if numeric[index] else (None, None)
            if nx is not None and ny is not None:
                if not nx.is_finite() or not ny.is_finite():
                    if str(nx) != str(ny):
                        return False
                    continue
                left_unit, right_unit = _decimal_unit(lt[index]), _decimal_unit(rt[index])
                exact_integer = _integer_type(lt[index]) and _integer_type(rt[index])
                exact_decimal = left_unit > 0 and left_unit == right_unit
                if exact_integer or exact_decimal:
                    if nx != ny:
                        return False
                    continue
                decimal_unit = max(left_unit, right_unit)
                tolerance = max(decimal_unit, absolute, relative * max(abs(nx), abs(ny)))
                if abs(nx - ny) > tolerance:
                    return False
            elif str(x) != str(y):
                try:
                    if datetime.fromisoformat(str(x)) != datetime.fromisoformat(str(y)):
                        return False
                except ValueError:
                    return False
    return True

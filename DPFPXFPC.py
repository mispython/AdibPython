def fmt_sas_num(num, width=10, decimals=2, right=True):
    """Format a number the way SAS FORMAT width.decimals does.
    - SAS uses round-half-away-from-zero (ROUND_HALF_UP).
    - When value + decimals doesn't fit in width, SAS reduces decimals.
    - None -> blank string of `width` chars (OPTIONS MISSING='')."""
    if num is None:
        return " " * width
    try:
        n = float(num)
    except (TypeError, ValueError):
        return " " * width

    from decimal import Decimal, ROUND_HALF_UP
    for d in range(decimals, -1, -1):
        q = Decimal(10) ** -d
        r = Decimal(repr(n)).quantize(q, rounding=ROUND_HALF_UP)
        s = format(r, "f")
        if len(s) <= width:
            return f"{s:>{width}}" if right else f"{s:<{width}}"
    s = format(Decimal(repr(n)).quantize(Decimal(1), rounding=ROUND_HALF_UP), "f")
    s = s[:width] if len(s) > width else s
    return f"{s:>{width}}" if right else f"{s:<{width}}"

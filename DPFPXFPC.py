merged = left.join(
    right,
    on=[key, "__by_seq"],
    how=how,
    suffix=suffix,
)

merged = (
    merged
    .sort("__left_order")
    .drop(
        [
            "__left_order",
            "__right_order",
            "__by_seq",
        ],
        strict=False,
    )
)

return merged

def _prep_cra_like(df, source_name):
    if df.width == 0:
        return df
    df = df.filter(pl.col("INV_STATUS").is_in(REPORT_CONFIG["VALID_STATUSES"]))
    if len(df) == 0:
        print(f"  Note: No {source_name} records with valid status")
        return df
    df = df.with_columns([
        pl.col("CUSTICKETNO").cast(pl.Utf8).str.split("/").list.get(1).alias("PRODUCT")
    ])
    if "INVCURR" not in df.columns:
        df = df.with_columns(pl.lit(REPORT_CONFIG["MYR_CURRENCY"]).alias("INVCURR"))
    else:
        df = df.with_columns(
            pl.col("INVCURR").fill_null(REPORT_CONFIG["MYR_CURRENCY"]).alias("INVCURR")
        )
    df = df.with_columns([
        pl.lit("Outstanding").alias("STATUSIND"),
        pl.lit(0.0).alias("PREMPAID"),
        pl.lit(0.0).alias("ALTAMT"),       # FIX: matches SAS 0.00 on CRA/CFA rows
        pl.lit(None).cast(pl.Utf8).alias("TYPE"),
    ])
    return df

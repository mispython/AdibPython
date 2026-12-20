# =============================================================================
# KALMLIQ INPUT OVERRIDE: read Kapiti files as sas7bdat (KALMLIQ.py unchanged)
# =============================================================================
def _read_sas_kapiti_sas7bdat(path) -> pl.DataFrame:
    """Replacement for KALMLIQ._read_sas_kapiti. Reads sas7bdat with
    pyreadstat, forces UPPERCASE column names (KALMLIQ filters on GWMVT,
    UTSTY etc.), and converts raw SAS date serials to real dates."""
    df, _meta = pyreadstat.read_sas7bdat(str(path))
    pdf = pl.from_pandas(df)
    pdf = pdf.rename({c: c.upper() for c in pdf.columns if c != c.upper()})

    for c in ("GWMDT", "GWSDT", "MATDT", "ISSDT"):
        if c in pdf.columns and pdf[c].dtype in (pl.Float64, pl.Float32, pl.Int64, pl.Int32):
            pdf = pdf.with_columns(
                (pl.date(1960, 1, 1) +
                 pl.duration(days=pl.col(c).cast(pl.Int64, strict=False))).alias(c)
            )
    print(f"    [sas7bdat reader] {Path(path).name}: {len(pdf)} rows")
    return pdf


# Swap it into KALMLIQ at import time
KALMLIQ._read_sas_kapiti = _read_sas_kapiti_sas7bdat

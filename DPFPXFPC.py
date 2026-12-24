# =============================================================================
# CIS EQUITY (hive-partitioned parquet) -> CISEQ
# =============================================================================
def process_cis_equity(rep_date):
    """
    Reads CIS_CUST_DAILY.parquet and returns equity account records.

    Uses PyArrow to read + filter (bypasses a Polars Parquet panic
    'mid > len' that occurs on this file with the installed Polars version).
    Converted to a Polars DataFrame afterwards so the rest of the function
    is unchanged.
    """
    import pyarrow.parquet as pq
    import pyarrow.compute as pc

    y, m, d = rep_date['year'], rep_date['month'], rep_date['day_of_month']
    candidates = [
        f"{CIS_PARQUET_ROOT}year={y}/month={m:02d}/day={d:02d}/CIS_CUST_DAILY.parquet",
        f"{CIS_PARQUET_ROOT}year={y}/month={m}/day={d}/CIS_CUST_DAILY.parquet",
    ]
    cis_file = next((c for c in candidates if os.path.exists(c)), None)
    if not require(cis_file is not None,
                   f"CIS parquet not found. Tried: {candidates}"):
        return []
    print(f"  Using CIS file: {cis_file}")

    # --- Inspect schema with PyArrow (cheap, no data read) -----------------
    pf = pq.ParquetFile(cis_file)
    arrow_schema = pf.schema_arrow
    raw_names = [f.name for f in arrow_schema]
    # lowercase name -> original name
    lower_to_orig = {n.lower(): n for n in raw_names}
    low = [n.lower() for n in raw_names]

    need = ['acctcode', 'prisec', 'acctno', 'custno',
            'aliaskey', 'alias', 'custname', 'newic']
    # requested columns: use original-case names so pyarrow finds them
    requested = [lower_to_orig[c] for c in need if c in lower_to_orig]

    if not require('acctcode' in lower_to_orig and 'prisec' in lower_to_orig,
                   f"CIS parquet lacks acctcode/prisec. Columns: {low}"):
        return []

    has_newic = 'newic' in lower_to_orig

    # --- Read + filter with PyArrow (streams row groups, low memory) -------
    # We read in row-group batches to avoid loading all 33M rows at once.
    # Build the filter expressions once.
    acct_col = lower_to_orig['acctcode']
    pris_col = lower_to_orig['prisec']

    kept_tables = []
    total_read = 0
    total_kept = 0
    for batch in pf.iter_batches(columns=requested, batch_size=500_000):
        total_read += batch.num_rows

        # acctcode (string) stripped == 'EQC'
        acct_arr = batch.column(acct_col)
        # ensure string-ish -> cast to utf8 safely
        try:
            acct_utf8 = pc.cast(acct_arr, 'utf8')
        except Exception:
            acct_utf8 = acct_arr
        eqc_mask = pc.equal(
            pc.utf8_trim_whitespace(acct_utf8),
            'EQC'
        )

        # prisec numeric == 901 (handle string/float/int)
        pris_arr = batch.column(pris_col)
        try:
            pris_num = pc.cast(pris_arr, 'float64')
        except Exception:
            pris_num = pris_arr
        pris_mask = pc.equal(pris_num, pc.scalar(901, type=pris_num.type))

        mask = pc.and_(eqc_mask, pris_mask)

        filtered = batch.filter(mask)
        n_keep = filtered.num_rows
        total_kept += n_keep
        if n_keep:
            kept_tables.append(filtered)

    print(f"    CIS rows scanned: {total_read:,}  ->  kept (EQC/901): {total_kept:,}")

    if not kept_tables:
        print("    CIS equity rows after filter: 0")
        return []

    # Concatenate kept batches, then convert to Polars
    import pyarrow as pa
    table = pa.concat_tables(kept_tables)
    df = pl.from_arrow(table)

    # Normalise to lowercase column names (match original behaviour)
    ren = {c: c.lower() for c in df.columns if c != c.lower()}
    if ren:
        df = df.rename(ren)

    # Ensure the expected columns exist (default nulls) so downstream code is safe
    for c in need:
        if c not in df.columns:
            df = df.with_columns(pl.lit(None).alias(c))

    print(f"    CIS equity rows after filter: {len(df):,}")

    # --- Build records (same as original) ----------------------------------
    records = []
    for row in df.iter_rows(named=True):
        newic = row.get('newic') if has_newic else ''
        if not newic or str(newic)[:5] == '99999':
            icno = f"{_txt(row.get('aliaskey'))}{_key(row.get('custno'))}".replace(' ', '')
        else:
            icno = f"{_txt(row.get('aliaskey'))}{_txt(row.get('alias'))}".replace(' ', '')
        records.append({
            'acctno':  _key(row.get('acctno')),
            'cisno':   row.get('custno'),
            'cisname': row.get('custname'),
            'icno':    icno,
        })
    return records

def find_dated_file(folder, prefix, rep_date):
    """Locate <prefix><yymmdd>.sas7bdat (e.g. cisr1sa261201.sas7bdat)."""
    exact = f"{prefix}{rep_date['rptdt']}.sas7bdat".lower()
    try:
        files = os.listdir(folder)
    except OSError as e:
        print(f"    !! Cannot list {folder}: {e}")
        return None

    for f in files:
        if f.lower() == exact:
            return os.path.join(folder, f)

    if ALLOW_TEST_FALLBACK:
        cands = sorted(f for f in files
                       if f.lower().startswith(prefix.lower())
                       and f.lower().endswith('.sas7bdat'))
        if cands:
            print(f"    !! {exact} not found; TEST FALLBACK using {cands[-1]}")
            return os.path.join(folder, cands[-1])

    print(f"    !! {exact} not found in {folder}")
    return None


def process_cis_info(rep_date):
    """Process CIS info. CISDP = cisr1sa + cisr1fd, CISCA = cisr1ca
    (each suffixed with yymmdd). Filter SECCUST='901', keyed by ACCTNO."""
    records = {}
    keep = ['acctno', 'custno', 'seccust', 'newic', 'oldic', 'custname']
    try:
        for deptype, prefixes in CIS_DEPOSIT_SOURCES.items():
            for prefix in prefixes:
                filepath = find_dated_file(PATHS[deptype], prefix, rep_date)
                if filepath is None:
                    continue

                df = read_sas_file(filepath, keep)
                if df is None:
                    # usecols fails if a column is absent; retry with all columns
                    df = read_sas_file(filepath)
                if df is None:
                    continue

                if 'seccust' not in df.columns:
                    print(f"    !! WARNING [{prefix}]: 'seccust' column not found - "
                          f"columns: {df.columns}. Skipping this file.")
                    continue

                # seccust may be numeric (901.0) or character ('901')
                if df['seccust'].dtype in (pl.Utf8, pl.String):
                    df = df.with_columns(pl.col('seccust').str.strip_chars())
                    df = df.filter(pl.col('seccust') == '901')
                else:
                    df = df.with_columns(
                        pl.col('seccust').cast(pl.Float64, strict=False).cast(pl.Int64, strict=False)
                    )
                    df = df.filter(pl.col('seccust') == 901)

                n_before = len(records)
                for row in df.rows(named=True):
                    if row.get('acctno'):
                        records[row['acctno']] = row
                print(f"    [{prefix}] {len(df):,} rows with SECCUST=901 "
                      f"(+{len(records) - n_before:,} new accounts)")
    except Exception as e:
        print(f"  CIS info warning: {e}")
        import traceback
        traceback.print_exc()

    return records

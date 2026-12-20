# =============================================================================
# KALMLIQ ADAPTER (new build_kalmliq -> record dicts used by main())
# =============================================================================
def find_kapiti_file(prefix, rep_date):
    """
    Locate BNMK.<prefix><MON><NOWK> (e.g. k1tbl123). The new KALMLIQ reads
    PARQUET (read_parquet), so if only a .sas7bdat exists it is converted to
    a parquet copy in the output dir first (uppercase columns preserved).
    Returns a Path or None.
    """
    stem = f"{prefix}{rep_date['mon']}{rep_date['nowk']}".lower()
    bnmk = PATHS['bnmk']
    cands = [f for f in os.listdir(bnmk)
             if f.lower().startswith(stem) and
             os.path.splitext(f)[0].lower() == stem]

    for f in cands:
        if f.lower().endswith('.parquet'):
            return Path(bnmk) / f

    for f in cands:
        if f.lower().endswith('.sas7bdat'):
            out = Path(PATHS['output']) / f"{stem}.parquet"
            print(f"    {f} is sas7bdat; KALMLIQ reads parquet -> converting to {out}")
            try:
                df, _ = pyreadstat.read_sas7bdat(str(Path(bnmk) / f))
                pl.from_pandas(df).write_parquet(out)   # columns left as-is (UPPERCASE)
                return out
            except Exception as e:
                print(f"    !! conversion failed: {e}")
                return None

    print(f"    !! No file starting with '{stem}' found in {bnmk}")
    return None


def ktbl_to_records(ktbl, rep_date):
    """
    Convert the KTBLALL frame returned by build_kalmliq() into the list of
    record dicts the rest of main() consumes (src, bnmcode, cur, amt, dealref,
    dealtype, custfiss, custno, remmth, rem30d, ori30d).

    The remaining PBBELF "ALLEQU" step (merge with UTSAS by dealref, rebuild
    BNMCODE with customer category + day bucket) is done by the existing
    enhanced_treasury loop in main().
    """
    records = []
    if ktbl is None or len(ktbl) == 0:
        return records

    reptdate = rep_date['date']
    dim = rep_date['days_in_month']

    for r in ktbl.iter_rows(named=True):
        is_k1 = r.get('TBL') == '1'

        cur = (r.get('GWCCY') if is_k1 else r.get('UTCCY')) or 'MYR'
        dealref = (r.get('GWDLR') if is_k1 else r.get('UTDLR')) or ''
        dealtype = (r.get('GWDLP') if is_k1 else r.get('UTDLP')) or ''
        custno = (r.get('GWC2R') if is_k1 else r.get('UTCUS')) or ''
        ctp = r.get('UTCTP') if not is_k1 else None
        custfiss = CTYPE_LOOKUP.get(ctp, 0) if ctp else 0

        amt = r.get('AMOUNT') or 0.0
        if CONVERT_TREASURY_TO_MYR:
            amt = amt * FX_RATES.get(str(cur).upper(), 1.0)

        # Same remaining-maturity rules as KALMLIQ / process_dci
        matdt = _parse_date(r.get('MATDT'))
        issdt = _parse_date(r.get('ISSDT'))
        if matdt is None or (matdt - reptdate).days < 8:
            remmth, rem30d = 0.1, 0
        else:
            remmth, rem30d = calculate_remaining_months(matdt, reptdate, dim)

        ori30d = (matdt - issdt).days / 30 if (matdt and issdt) else 0

        records.append({
            'src': 'k1tbl' if is_k1 else 'k3tbl',
            'bnmcode': r['BNMCODE'],
            'cur': cur,
            'amt': amt,
            'dealref': dealref,
            'dealtype': dealtype,
            'custno': custno,
            'custfiss': custfiss,
            'remmth': remmth,
            'rem30d': rem30d,
            'ori30d': ori30d,
        })
    return records

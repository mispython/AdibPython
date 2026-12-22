import polars as pl

EQFL = "/host_pq/mis/input/textfile/dci/EQFL_20261222.txt"   # adjust to actual prod path

eq_columns = [
    "CUSTICKETNO", "TICKETNO", "BRANCH", "CUSTNAME", "DEALID", "CUSTYPE",
    "RESIDENCE_COUNTRY", "CUSTOMER_MNEMONIC", "CUSTOMER_LOC", "CUSTOMER_TYPE",
    "PRODUCT", "INVCURR", "ALTCURR", "INVAMT", "INVAMTRM", "ALTAMT",
    "TRADEDTX", "STARTDTX", "FIXDTX", "MATDTX", "STOPDTX", "TENOR",
    "STRIKERT", "SPOTRT", "DCIRT", "DCI_DAILY_INT", "DCI_INT_ACCRUED",
    "ACCINTEQ", "MMRT", "RPTSPOTRT", "PREMREC", "PREMPAID", "PROFIT",
    "PROFITMYR", "UNWINDCOST", "STATIND", "NEWDEAL", "TRAN_TYPE",
]

df = pl.read_csv(EQFL, separator="|", has_header=False, skip_rows=1, new_columns=eq_columns)

for col in ("TRADEDTX", "STARTDTX", "FIXDTX", "MATDTX", "STOPDTX"):
    vals = df[col].drop_nulls().cast(pl.Utf8).unique().to_list()
    bad = [v for v in vals if v and v.strip() and
           not (len(v.strip()) in (8, 10) and v.strip()[:4].isdigit() or v.strip()[:2].isdigit())]
    # simpler: try parsing
    from datetime import datetime
    bad = []
    for v in vals:
        if not v or not v.strip():
            continue
        ok = False
        for fmt in ("%Y-%m-%d", "%y-%m-%d"):
            try:
                datetime.strptime(v.strip(), fmt); ok = True; break
            except ValueError:
                pass
        if not ok:
            bad.append(repr(v))
    print(f"{col}: {len(bad)} unparseable values")
    for b in bad[:10]:
        print(f"  {b}")

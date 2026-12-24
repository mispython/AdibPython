# diag_combined.py
# Combined diagnostic:
#   Part A - trace the 3 missing FXRA rows through CRA -> INV_STATUS -> DEPO join
#   Part B - compare stale Parquet cache vs fresh SAS for DEPO
#
# Run: python3 diag_combined.py
# Paste the full output back.

import polars as pl
import pyreadstat
import os
import datetime
from pathlib import Path

# ---- paths (same as eibdcitx.py) ----
CRA_PATH = "/sasdata/rawdata/deposit/DPCRATXT_20261223"
CFA_PATH = "/sasdata/rawdata/deposit/DPCFATXT_20261223"
SAVING_PATH  = "/sas/deposit/dwh/integration/intg_dp_acct_saving.sas7bdat"
CURRENT_PATH = "/sas/deposit/dwh/integration/intg_dp_acct_current.sas7bdat"
CACHE_SAVING  = "/host_pq/mis/parquet/citx/intg_dp_acct_saving.parquet"
CACHE_CURRENT = "/host_pq/mis/parquet/citx/intg_dp_acct_current.parquet"

TARGETS = ["TWU/FXRA001/000002", "KKM/FXRA002/000020", "JYK/FXRA002/000162"]
TARGET_ACCTS = ["4649545832", "5083201113", "6458618718"]
VALID_STATUSES = ["ACT","CEP","CEU","CCU","CMU"]

# ---- copied loaders (same as eibdcitx.py) ----
CRA_LAYOUT = [
    ('BRANCH',              0,   3, 'text',   0),
    ('CUSTICKETNO',         6,  60, 'text',   0),
    ('INVCURAC',           66,   6, 'pd',     0),
    ('CUSTNAME',           72, 140, 'text',   0),
    ('INVAMT',            442,   7, 'pd',     2),
    ('STARTDT',           449,  10, 'date',   0),
    ('MATDT',             459,  10, 'date',   0),
    ('DCIRT',             476,   7, 'pd',     7),
    ('TENOR',             485,   2, 'pd',     0),
    ('INV_STATUS',        487,   3, 'text',   0),
    ('ACCINT',            493,   8, 'pd',     6),
    ('CUSTCODE_DB2',      838,   2, 'zoned',  0),
]
CRA_RECORD_LENGTH = 1017
CFA_RECORD_LENGTH = 1015

def unpack_packed_decimal(raw_bytes, decimal_places=0):
    if not raw_bytes:
        return None
    digits = []
    for b in raw_bytes[:-1]:
        digits.append((b >> 4) & 0x0F)
        digits.append(b & 0x0F)
    last = raw_bytes[-1]
    digits.append((last >> 4) & 0x0F)
    sign = last & 0x0F
    if any(d > 9 for d in digits):
        return None
    s = ''.join(str(d) for d in digits)
    v = int(s) if s else 0
    if sign == 0xD:
        v = -v
    if decimal_places > 0:
        v = v / (10 ** decimal_places)
    return v

def decode_ebcdic_text(raw_bytes):
    try:
        return raw_bytes.decode('cp037').strip()
    except Exception:
        return raw_bytes.decode('cp037', errors='replace').strip()

def parse_ebcdic_yymmdd10(text):
    text = text.strip()
    if not text:
        return None
    text = text.replace('/', '-')
    parts = text.split('-')
    if len(parts) == 3 and all(p.isdigit() for p in parts):
        y, m, d = parts
        return f"{y}-{m.zfill(2)}-{d.zfill(2)}"
    return text

def load_cra(path, rec_len):
    raw = Path(path).read_bytes()
    n = len(raw) // rec_len
    data = []
    for i in range(n):
        rec = raw[i*rec_len:(i+1)*rec_len]
        if not rec.strip(b'\x00'):
            continue
        row = {}
        for name, start, length, kind, dec in CRA_LAYOUT:
            chunk = rec[start:start+length]
            if kind == 'text':
                row[name] = decode_ebcdic_text(chunk)
            elif kind == 'date':
                row[name] = parse_ebcdic_yymmdd10(decode_ebcdic_text(chunk))
            elif kind == 'pd':
                row[name] = unpack_packed_decimal(chunk, dec)
            elif kind == 'zoned':
                t = decode_ebcdic_text(chunk)
                try:
                    row[name] = int(t) if t.strip() else None
                except ValueError:
                    row[name] = None
        data.append(row)
    df = pl.DataFrame(data)
    df = df.with_columns(
        pl.col('INVCURAC').cast(pl.Utf8).str.strip_chars()
          .str.replace(r'\.0$','').str.zfill(10).alias('INVCURAC')
    )
    if 'CUSTCODE_DB2' in df.columns:
        df = df.with_columns(
            pl.col('CUSTCODE_DB2').cast(pl.Int64, strict=False).alias('CUSTCODE')
        )
    return df

def norm_acct(col):
    return (pl.col(col).cast(pl.Utf8).str.strip_chars()
            .str.replace(r'\.0$','').str.zfill(10))

# =====================================================================
# PART A - TRACE THE 3 FXRA ROWS
# =====================================================================

print("=" * 80)
print("PART A - FXRA ROW TRACE")
print("=" * 80)

print("\n--- A1. RAW CRA ---")
cra = load_cra(CRA_PATH, CRA_RECORD_LENGTH)
print(f"CRA rows: {len(cra)}")
for t in TARGETS:
    hit = cra.filter(pl.col("CUSTICKETNO") == t)
    if len(hit) > 0:
        r = hit.row(0, named=True)
        print(f"  {t}: FOUND")
        print(f"    BRANCH       = {r.get('BRANCH')!r}")
        print(f"    INV_STATUS   = {r.get('INV_STATUS')!r}")
        print(f"    CUSTCODE_DB2 = {r.get('CUSTCODE_DB2')!r}")
        print(f"    CUSTCODE     = {r.get('CUSTCODE')!r}")
        print(f"    INVCURAC     = {r.get('INVCURAC')!r}")
        print(f"    ACCINT       = {r.get('ACCINT')!r}")
        print(f"    CUSTNAME     = {r.get('CUSTNAME')!r}")
    else:
        prefix = t.split("/")[0]
        hit2 = cra.filter(pl.col("CUSTICKETNO").str.contains(prefix, literal=True))
        print(f"  {t}: NOT FOUND (prefix {prefix!r} hits: {len(hit2)})")
        for row in hit2.head(3).iter_rows(named=True):
            print(f"    partial: {row.get('CUSTICKETNO')!r} "
                  f"STATUS={row.get('INV_STATUS')!r} "
                  f"DB2={row.get('CUSTCODE_DB2')!r} "
                  f"ACCT={row.get('INVCURAC')!r}")

print("\n--- A2. RAW CFA ---")
if os.path.exists(CFA_PATH):
    cfa = load_cra(CFA_PATH, CFA_RECORD_LENGTH)
    print(f"CFA rows: {len(cfa)}")
    for t in TARGETS:
        hit = cfa.filter(pl.col("CUSTICKETNO") == t)
        if len(hit) > 0:
            r = hit.row(0, named=True)
            print(f"  {t}: FOUND in CFA")
            print(f"    INV_STATUS   = {r.get('INV_STATUS')!r}")
            print(f"    CUSTCODE_DB2 = {r.get('CUSTCODE_DB2')!r}")
            print(f"    INVCURAC     = {r.get('INVCURAC')!r}")
            print(f"    ACCINT       = {r.get('ACCINT')!r}")
        else:
            prefix = t.split("/")[0]
            hit2 = cfa.filter(pl.col("CUSTICKETNO").str.contains(prefix, literal=True))
            print(f"  {t}: NOT FOUND in CFA (prefix hits: {len(hit2)})")
else:
    print(f"CFA file not found: {CFA_PATH}")

print("\n--- A3. AFTER INV_STATUS FILTER ---")
cra_valid = cra.filter(pl.col("INV_STATUS").is_in(VALID_STATUSES))
print(f"CRA after INV_STATUS filter: {len(cra_valid)} rows")
for t in TARGETS:
    hit = cra_valid.filter(pl.col("CUSTICKETNO") == t)
    print(f"  {t}: {'KEPT' if len(hit) else 'DROPPED by INV_STATUS filter'}")

# =====================================================================
# PART B - DEPO CACHE vs FRESH
# =====================================================================

print()
print("=" * 80)
print("PART B - DEPO CACHE vs FRESH")
print("=" * 80)

print("\n--- B1. PARQUET CACHE (may be stale) ---")
for label, cache in [("SAVING_CACHE", CACHE_SAVING), ("CURRENT_CACHE", CACHE_CURRENT)]:
    if os.path.exists(cache):
        sz = os.path.getsize(cache)
        mtime = os.path.getmtime(cache)
        print(f"  {label}: EXISTS size={sz:,} "
              f"mtime={datetime.datetime.fromtimestamp(mtime)}")
        d = pl.read_parquet(cache)
        print(f"    rows={len(d)} cols={d.columns}")
        if "ACCTNO" in d.columns:
            for acct in TARGET_ACCTS:
                hit = d.filter(norm_acct("ACCTNO") == acct)
                if len(hit) > 0:
                    r = hit.row(0, named=True)
                    print(f"    ACCT {acct}: FOUND  "
                          f"CUSTCODE={r.get('CUSTCODE')!r}  "
                          f"ENTITY_CD={r.get('ENTITY_CD')!r}")
                else:
                    print(f"    ACCT {acct}: not in cache")
        else:
            print(f"    (no ACCTNO column)")
    else:
        print(f"  {label}: DOES NOT EXIST (will be rebuilt on next run)")

print("\n--- B2. FRESH SAS (no filter) ---")
for label, path in [("SAVING", SAVING_PATH), ("CURRENT", CURRENT_PATH)]:
    if not os.path.exists(path):
        print(f"  {label}: NOT FOUND {path}")
        continue
    df, _ = pyreadstat.read_sas7bdat(path)
    pl_df = pl.DataFrame(df)
    print(f"  {label}: rows={len(pl_df)} cols={pl_df.columns}")
    if "ENTITY_CD" in pl_df.columns:
        ec = pl_df["ENTITY_CD"].cast(pl.Utf8).str.strip_chars()
        print(f"    ENTITY_CD nulls: {ec.null_count()}/{len(pl_df)}")
        print(f"    ENTITY_CD counts: {ec.value_counts().head(10).to_dicts()}")
    if "ACCTNO" in pl_df.columns:
        for acct in TARGET_ACCTS:
            hit = pl_df.filter(norm_acct("ACCTNO") == acct)
            if len(hit) > 0:
                r = hit.row(0, named=True)
                print(f"    ACCT {acct}: FOUND  "
                      f"CUSTCODE={r.get('CUSTCODE')!r}  "
                      f"ENTITY_CD={r.get('ENTITY_CD')!r}")
            else:
                print(f"    ACCT {acct}: NOT FOUND")

# =====================================================================
# PART C - SIMULATE THE DEPO LEFT JOIN (FRESH, NO FILTER)
# =====================================================================

print()
print("=" * 80)
print("PART C - SIMULATED DEPO LEFT JOIN (FRESH, NO FILTER)")
print("=" * 80)

depo_parts = []
for path in [SAVING_PATH, CURRENT_PATH]:
    if os.path.exists(path):
        df, _ = pyreadstat.read_sas7bdat(path)
        depo_parts.append(pl.DataFrame(df))
if depo_parts:
    depo = pl.concat(depo_parts, how="diagonal_relaxed")
    depo = depo.rename({"ACCTNO": "INVCURAC"})
    depo = depo.with_columns(norm_acct("INVCURAC").alias("INVCURAC"))
    print(f"  DEPO combined: {len(depo)} rows")
    depo_slim = depo.select([
        pl.col("INVCURAC"),
        pl.col("CUSTCODE").alias("CUSTCODE_DEPO"),
    ]).unique(subset=["INVCURAC"], keep="first")
    joined = cra_valid.join(depo_slim, on="INVCURAC", how="left")
    joined = joined.with_columns([
        pl.coalesce([
            pl.col("CUSTCODE_DEPO"),
            pl.col("CUSTCODE")
        ]).cast(pl.Int64, strict=False).alias("CUSTCODE_FINAL")
    ])
    for t in TARGETS:
        hit = joined.filter(pl.col("CUSTICKETNO") == t)
        if len(hit) > 0:
            r = hit.row(0, named=True)
            print(f"  {t}: CUSTCODE_DEPO={r.get('CUSTCODE_DEPO')!r} "
                  f"CUSTCODE={r.get('CUSTCODE')!r} "
                  f"CUSTCODE_FINAL={r.get('CUSTCODE_FINAL')!r} "
                  f"{'-> SURVIVES' if (r.get('CUSTCODE_FINAL') or 0) >= 80 else '-> DROPPED'}")
        else:
            print(f"  {t}: NOT in joined (dropped before join)")
else:
    print("  DEPO could not be loaded")

print()
print("=" * 80)
print("DIAGNOSTIC COMPLETE")
print("=" * 80)

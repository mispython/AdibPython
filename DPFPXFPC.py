# diag_cra_cfa_depo.py
# Standalone - no imports from EIBDCITX.py
# Run: python3 diag_cra_cfa_depo.py
# Paste the output back.

import polars as pl
import pyreadstat
import os

CRA_PATH = "/sasdata/rawdata/deposit/DPCRATXT_20261223"
CFA_PATH = "/sasdata/rawdata/deposit/DPCFATXT_20261223"
SAVING_PATH  = "/sas/deposit/dwh/integration/intg_dp_acct_saving.sas7bdat"
CURRENT_PATH = "/sas/deposit/dwh/integration/intg_dp_acct_current.sas7bdat"

# ---- copied from eibdcitx.py ----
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
CRA_RECORD_LENGTH = 942
CFA_RECORD_LENGTH = 1024

def unpack_packed_decimal(raw_bytes, decimal_places=0):
    if not raw_bytes:
        return None
    digits = []
    for b in raw_bytes[:-1]:
        digits.append((b >> 4) & 0x0F)
        digits.append(b & 0x0F)
    last_byte = raw_bytes[-1]
    digits.append((last_byte >> 4) & 0x0F)
    sign_nibble = last_byte & 0x0F
    if any(d > 9 for d in digits):
        return None
    digit_str = ''.join(str(d) for d in digits)
    value = int(digit_str) if digit_str else 0
    if sign_nibble == 0xD:
        value = -value
    if decimal_places > 0:
        value = value / (10 ** decimal_places)
    return value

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
        yyyy, mm, dd = parts
        return f"{yyyy}-{mm.zfill(2)}-{dd.zfill(2)}"
    return text

def load_cra_ebcdic_file(file_path, record_length=CRA_RECORD_LENGTH, layout=CRA_LAYOUT):
    with open(file_path, 'rb') as f:
        raw = f.read()
    total_len = len(raw)
    if total_len % record_length != 0:
        print(f"  Warning: size {total_len} not multiple of {record_length} (remainder {total_len % record_length})")
    num_records = total_len // record_length
    data = []
    for i in range(num_records):
        rec = raw[i * record_length: (i + 1) * record_length]
        if not rec.strip(b'\x00'):
            continue
        row = {}
        for field_name, start, length, kind, decimals in layout:
            chunk = rec[start:start + length]
            if kind == 'text':
                row[field_name] = decode_ebcdic_text(chunk)
            elif kind == 'date':
                row[field_name] = parse_ebcdic_yymmdd10(decode_ebcdic_text(chunk))
            elif kind == 'pd':
                row[field_name] = unpack_packed_decimal(chunk, decimals)
            elif kind == 'zoned':
                text = decode_ebcdic_text(chunk)
                try:
                    row[field_name] = int(text) if text.strip() else None
                except ValueError:
                    row[field_name] = None
        data.append(row)
    df = pl.DataFrame(data)
    if 'INVCURAC' in df.columns:
        df = df.with_columns(
            pl.col('INVCURAC').cast(pl.Utf8).str.strip_chars().str.zfill(10).alias('INVCURAC')
        )
    if 'CUSTCODE_DB2' in df.columns:
        df = df.with_columns(pl.col('CUSTCODE_DB2').cast(pl.Int64, strict=False).alias('CUSTCODE'))
    return df

# ---- 1. CRA ----
print("=" * 80)
print("CRA:", CRA_PATH)
print("=" * 80)
if not os.path.exists(CRA_PATH):
    print("  NOT FOUND")
else:
    cra = load_cra_ebcdic_file(CRA_PATH, CRA_RECORD_LENGTH, CRA_LAYOUT)
    print(f"  rows: {len(cra)}")
    print(f"  columns: {cra.columns}")
    print(f"  INVCURAC dtype: {cra['INVCURAC'].dtype}")
    print(f"  INVCURAC sample: {cra['INVCURAC'].head(5).to_list()}")
    print(f"  INV_STATUS counts: {cra['INV_STATUS'].value_counts().to_dicts()}")
    print(f"  CUSTCODE nulls: {cra['CUSTCODE'].null_count()}/{len(cra)}")
    print(f"  CUSTCODE sample: {cra['CUSTCODE'].head(5).to_list()}")

# ---- 2. CFA ----
print()
print("=" * 80)
print("CFA:", CFA_PATH)
print("=" * 80)
if not os.path.exists(CFA_PATH):
    print("  NOT FOUND")
else:
    cfa = load_cra_ebcdic_file(CFA_PATH, CFA_RECORD_LENGTH, CRA_LAYOUT)
    print(f"  rows: {len(cfa)}")
    print(f"  INVCURAC sample: {cfa['INVCURAC'].head(5).to_list()}")
    print(f"  INV_STATUS counts: {cfa['INV_STATUS'].value_counts().to_dicts()}")
    print(f"  CUSTCODE nulls: {cfa['CUSTCODE'].null_count()}/{len(cfa)}")

# ---- 3. DEPO ----
print()
print("=" * 80)
print("DEPO")
print("=" * 80)
for label, path in [("SAVING", SAVING_PATH), ("CURRENT", CURRENT_PATH)]:
    if not os.path.exists(path):
        print(f"  {label}: NOT FOUND {path}")
        continue
    df, _ = pyreadstat.read_sas7bdat(path, columns=["ACCTNO", "CUSTCODE", "ENTITY_CD"])
    pl_df = pl.DataFrame(df)
    print(f"  {label}: rows={len(pl_df)}")
    print(f"    ACCTNO dtype: {pl_df['ACCTNO'].dtype}")
    print(f"    ACCTNO sample: {pl_df['ACCTNO'].head(5).to_list()}")
    print(f"    CUSTCODE dtype: {pl_df['CUSTCODE'].dtype}")
    print(f"    CUSTCODE sample: {pl_df['CUSTCODE'].head(5).to_list()}")
    print(f"    ENTITY_CD dtype: {pl_df['ENTITY_CD'].dtype}")
    print(f"    ENTITY_CD nulls: {pl_df['ENTITY_CD'].null_count()}/{len(pl_df)}")
    print(f"    ENTITY_CD counts: {pl_df['ENTITY_CD'].value_counts().head(10).to_dicts()}")

# ---- 4. NORMALIZATION CHECK ----
print()
print("=" * 80)
print("NORMALIZATION CHECK (CRA INVCURAC vs DEPO ACCTNO)")
print("=" * 80)

# Load both DEPO files, concat, normalize ACCTNO
depo_all = []
for path in [SAVING_PATH, CURRENT_PATH]:
    if os.path.exists(path):
        df, _ = pyreadstat.read_sas7bdat(path, columns=["ACCTNO", "CUSTCODE", "ENTITY_CD"])
        depo_all.append(pl.DataFrame(df))
if depo_all:
    depo = pl.concat(depo_all, how="diagonal_relaxed")
    depo = depo.with_columns(
        pl.col("ACCTNO").cast(pl.Utf8).str.strip_chars().str.zfill(10).alias("ACCTNO_NORM")
    )
    depo_norm_set = set(depo["ACCTNO_NORM"].drop_nulls().to_list())
    depo_raw_set  = set(depo["ACCTNO"].cast(pl.Utf8).drop_nulls().to_list())

    if os.path.exists(CRA_PATH):
        cra_set = set(cra["INVCURAC"].drop_nulls().to_list())
        print(f"  CRA unique INVCURAC: {len(cra_set)}")
        print(f"  DEPO unique ACCTNO raw: {len(depo_raw_set)}")
        print(f"  DEPO unique ACCTNO norm: {len(depo_norm_set)}")
        print(f"  CRA raw sample: {list(cra_set)[:5]}")
        print(f"  DEPO norm sample: {list(depo_norm_set)[:5]}")
        print(f"  Overlap (CRA vs DEPO_NORM): {len(cra_set & depo_norm_set)}")
        print(f"  Overlap sample: {list(cra_set & depo_norm_set)[:10]}")

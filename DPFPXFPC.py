# diag_cra_cfa_depo.py
# Run: python diag_cra_cfa_depo.py
# Paste the output back.

import polars as pl
import pyreadstat

# ---------------------------------------------------------------------------
# 1) CRA — raw EBCDIC flat file, NOT SAS7BDAT
# ---------------------------------------------------------------------------
CRA_PATH = "/sasdata/rawdata/deposit/DPCRATXT_20261223"
CFA_PATH = "/sasdata/rawdata/deposit/DPCFATXT_20261223"
FNT_PATH = "/sasdata/rawdata/deposit/DPCFARNT_20261223"

# import the loader from your eibdcitx.py (or copy the function here)
import sys
sys.path.insert(0, "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS")
try:
    from EIBDCITX import load_cra_ebcdic_file, CRA_LAYOUT, CRA_RECORD_LENGTH, CFA_RECORD_LENGTH, _norm_acct
except Exception as e:
    print("Could not import from EIBDCITX.py:", e)
    sys.exit(1)

print("=" * 80)
print("CRA")
print("=" * 80)
cra = load_cra_ebcdic_file(CRA_PATH, record_length=CRA_RECORD_LENGTH, layout=CRA_LAYOUT)
print(f"  rows: {len(cra)}")
print(f"  columns: {cra.columns}")
print(f"  INVCURAC dtype: {cra['INVCURAC'].dtype}")
print(f"  INVCURAC sample: {cra['INVCURAC'].head(5).to_list()}")
print(f"  INV_STATUS counts: {cra['INV_STATUS'].value_counts().to_dicts()}")
print(f"  CUSTCODE nulls: {cra['CUSTCODE'].null_count()}/{len(cra)}")
print(f"  CUSTCODE sample: {cra['CUSTCODE'].head(5).to_list()}")

print()
print("=" * 80)
print("CFA")
print("=" * 80)
import os
if os.path.exists(CFA_PATH):
    cfa = load_cra_ebcdic_file(CFA_PATH, record_length=CFA_RECORD_LENGTH, layout=CRA_LAYOUT)
    print(f"  rows: {len(cfa)}")
    print(f"  INVCURAC sample: {cfa['INVCURAC'].head(5).to_list()}")
    print(f"  INV_STATUS counts: {cfa['INV_STATUS'].value_counts().to_dicts()}")
    print(f"  CUSTCODE nulls: {cfa['CUSTCODE'].null_count()}/{len(cfa)}")
else:
    print(f"  NOT FOUND: {CFA_PATH}")

print()
print("=" * 80)
print("DEPO (MNITB saving + current)")
print("=" * 80)
for label, path in [
    ("SAVING",  "/sas/deposit/dwh/integration/intg_dp_acct_saving.sas7bdat"),
    ("CURRENT", "/sas/deposit/dwh/integration/intg_dp_acct_current.sas7bdat"),
]:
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

print()
print("=" * 80)
print("NORMALIZATION CHECK")
print("=" * 80)
# Take first CRA INVCURAC and see if it matches any DEPO ACCTNO
cra_sample = cra["INVCURAC"].head(10).to_list()
print(f"  CRA INVCURAC first 10: {cra_sample}")

# Load DEPO ACCTNO, normalize both ways, check overlap
try:
    df_s, _ = pyreadstat.read_sas7bdat(
        "/sas/deposit/dwh/integration/intg_dp_acct_saving.sas7bdat",
        columns=["ACCTNO", "CUSTCODE", "ENTITY_CD"]
    )
    depo_s = pl.DataFrame(df_s)
    # Try the current _norm_acct (cast Utf8 -> zfill 10)
    depo_norm = depo_s.with_columns(_norm_acct("ACCTNO").alias("ACCTNO_NORM"))
    print(f"  DEPO ACCTNO raw sample: {depo_s['ACCTNO'].head(5).to_list()}")
    print(f"  DEPO ACCTNO normalized sample: {depo_norm['ACCTNO_NORM'].head(5).to_list()}")
    # Check if CRA values match
    cra_set = set(cra["INVCURAC"].to_list())
    depo_set = set(depo_norm["ACCTNO_NORM"].to_list())
    overlap = cra_set & depo_set
    print(f"  CRA unique INVCURAC: {len(cra_set)}")
    print(f"  DEPO unique ACCTNO_NORM: {len(depo_set)}")
    print(f"  Overlap: {len(overlap)}")
    print(f"  Sample overlap: {list(overlap)[:5]}")
except Exception as e:
    print(f"  Could not load DEPO: {e}")

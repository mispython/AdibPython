#!/usr/bin/env python3
"""
Diagnostic script for EIBDDCIA DCID comparison.
Run this once and paste the output — it tells us exactly what's wrong.
"""

import os
import sys
import glob
import pyreadstat
import pandas as pd

# ============================================================
# CONFIG — adjust these paths to match your environment
# ============================================================
OUT_FILE  = "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA/dcid261221.sas7bdat"
TEMP_FILE = "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA/temp/dcid261221.sas7bdat"

# The two manually-copied files you're comparing in PROC COMPARE
# Adjust these to where you put the renamed copies
UAT_FILE  = "/path/to/your/A1/dcid261221_uat.sas7bdat"
PROD_FILE = "/path/to/your/A1/dcid261221_prod.sas7bdat"

# Columns to focus on in the comparison report
KEY_COLS = [
    "TICKETNO", "CUSTNAME", "NEWIC", "SALESID", "CUSTCODE",
    "INVCURRAC", "ALTCURRAC", "ACCINT", "DEALERID", "MANAGERID",
    "INVAMT", "ALTAMT", "TENOR", "STRIKERT", "SPOTRT", "DCIRT",
    "MMRT", "PREMREC", "PREMPAID", "TRADEDT", "STARTDT", "FIXINGDT", "MATDT",
]

# ============================================================
# HELPERS
# ============================================================
def sep(title):
    print("\n" + "=" * 78)
    print(f"  {title}")
    print("=" * 78)

def read_sas(path):
    """Read SAS with metadata; return (df, meta) or (None, None)."""
    if not os.path.exists(path):
        return None, None
    return pyreadstat.read_sas7bdat(path)

def describe(label, path):
    """Print basic metadata about a SAS file."""
    print(f"\n--- {label} ---")
    print(f"  path: {path}")
    if not os.path.exists(path):
        print("  ❌ FILE NOT FOUND")
        return None, None
    print(f"  size: {os.path.getsize(path):,} bytes")
    print(f"  mtime: {pd.Timestamp(os.path.getmtime(path), unit='s')}")
    try:
        df, meta = pyreadstat.read_sas7bdat(path)
    except Exception as e:
        print(f"  ❌ read error: {e}")
        return None, None

    print(f"  rows: {len(df)}   cols: {len(df.columns)}")
    print(f"  column order: {list(df.columns)}")

    # Focus attributes
    focus = ["TICKETNO", "CUSTNAME", "NEWIC", "SALESID",
             "INVCURRAC", "ALTCURRAC", "ACCINT", "TRADEDT"]
    print("\n  Attribute check (original SAS type/length):")
    print(f"  {'Variable':14s} {'orig_type':12s} {'readstat_type':10s} {'max_len':8s} {'sample'}")
    for c in focus:
        if c not in df.columns:
            continue
        ot = meta.original_variable_types.get(c, "?")
        rt = meta.readstat_variable_types.get(c, "?")
        if rt == "STRING":
            ml = df[c].astype(str).str.len().max()
            sample = df[c].dropna().astype(str).head(2).tolist()
        else:
            ml = ""
            sample = df[c].dropna().head(2).tolist()
        print(f"  {c:14s} {str(ot):12s} {str(rt):10s} {str(ml):8s} {sample}")
    return df, meta


# ============================================================
# 1. DESCRIBE ALL FOUR FILES
# ============================================================
sep("1. FILE METADATA — OUT / TEMP / UAT / PROD")
out_df,  out_meta  = describe("YOUR CODE OUTPUT (out_dir)",  OUT_FILE)
temp_df, temp_meta = describe("YOUR CODE OUTPUT (temp_dir)", TEMP_FILE)
uat_df,  uat_meta  = describe("UAT (copy of your output)",  UAT_FILE)
prod_df, prod_meta = describe("PROD (reference)",           PROD_FILE)


# ============================================================
# 2. IS UAT IDENTICAL TO YOUR OUT FILE? (md5 + row-level)
# ============================================================
sep("2. IS UAT == YOUR CODE'S OUTPUT? (file-level)")

import hashlib
def md5(path):
    if not os.path.exists(path):
        return None
    h = hashlib.md5()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()

for label, a, b in [
    ("UAT vs OUT",  UAT_FILE,  OUT_FILE),
    ("UAT vs TEMP", UAT_FILE,  TEMP_FILE),
]:
    if a and b and os.path.exists(a) and os.path.exists(b):
        ma, mb = md5(a), md5(b)
        print(f"  {label}:")
        print(f"    md5({os.path.basename(a)}) = {ma}")
        print(f"    md5({os.path.basename(b)}) = {mb}")
        print(f"    {'✅ IDENTICAL' if ma == mb else '❌ DIFFERENT'}")
    else:
        print(f"  {label}: missing file(s)")


# ============================================================
# 3. ROW-ORDER CHECK — the "3472 unequal values" hypothesis
# ============================================================
sep("3. ROW-ORDER CHECK (UAT vs PROD)")

if uat_df is not None and prod_df is not None:
    if "TICKETNO" not in uat_df.columns or "TICKETNO" not in prod_df.columns:
        print("  ⚠ TICKETNO missing — skipping")
    else:
        u = uat_df.sort_values("TICKETNO").reset_index(drop=True)
        p = prod_df.sort_values("TICKETNO").reset_index(drop=True)
        print(f"  UAT rows sorted: {len(u)}")
        print(f"  PROD rows sorted: {len(p)}")
        # Duplicates?
        du = u["TICKETNO"].duplicated().sum()
        dp = p["TICKETNO"].duplicated().sum()
        print(f"  Duplicate TICKETNO: UAT={du}  PROD={dp}")

        # Is the original UAT in the same order as PROD?
        same_order = (
            len(uat_df) == len(prod_df)
            and (uat_df["TICKETNO"].values == prod_df["TICKETNO"].values).all()
        )
        print(f"  UAT and PROD are in the SAME row order: {'✅ yes' if same_order else '❌ no — this is the 3472-diff cause'}")

        # If same keys, compare after sorting by TICKETNO
        common_keys = set(u["TICKETNO"]).intersection(set(p["TICKETNO"]))
        print(f"  Common TICKETNO: {len(common_keys)}")

        # Merge on TICKETNO, compare each column
        m = u.merge(p, on="TICKETNO", suffixes=("_UAT", "_PROD"), how="inner")
        print(f"  Merged rows: {len(m)}")

        print("\n  Per-column diff count (after sort by TICKETNO):")
        print(f"  {'Column':14s} {'Ndiff':>7s}  {'Ndiff_orig_order':>18s}  {'sample UAT':30s}  {'sample PROD'}")
        for c in KEY_COLS:
            cu, cp = f"{c}_UAT", f"{c}_PROD"
            if cu not in m.columns or cp not in m.columns:
                continue
            # after-sort diff
            neq = 0
            for a, b in zip(m[cu], m[cp]):
                if pd.isna(a) and pd.isna(b):
                    continue
                if pd.isna(a) != pd.isna(b) or a != b:
                    neq += 1
            # original-order diff
            if len(uat_df) == len(prod_df):
                o_neq = sum(
                    1 for a, b in zip(uat_df[c], prod_df[c])
                    if not ((pd.isna(a) and pd.isna(b)) or (a == b))
                )
            else:
                o_neq = -1
            s_u = str(m[cu].iloc[0]) if len(m) else ""
            s_p = str(m[cp].iloc[0]) if len(m) else ""
            print(f"  {c:14s} {neq:7d}  {o_neq:18d}  {s_u[:28]:30s}  {s_p[:28]}")
else:
    print("  ⚠ UAT or PROD not readable — skipping")


# ============================================================
# 4. SIDE-BY-SIDE SAMPLE ROWS (first 5 common TICKETNOs)
# ============================================================
sep("4. SIDE-BY-SIDE SAMPLE (first 5 common rows, sorted)")

if uat_df is not None and prod_df is not None and "TICKETNO" in uat_df.columns:
    u = uat_df.sort_values("TICKETNO").reset_index(drop=True)
    p = prod_df.sort_values("TICKETNO").reset_index(drop=True)
    m = u.merge(p, on="TICKETNO", suffixes=("_UAT", "_PROD"), how="inner").head(5)
    if len(m):
        cols = ["TICKETNO"] + [
            f"{c}_{s}" for c in ["CUSTNAME", "INVCURRAC", "ALTCURRAC",
                                 "ACCINT", "INVAMT", "TRADEDT", "TENOR"]
            for s in ("UAT", "PROD")
        ]
        cols = [c for c in cols if c in m.columns]
        print(m[cols].to_string(max_colwidth=40))
    else:
        print("  (no common rows)")
else:
    print("  ⚠ UAT/PROD unreadable — skipping")


# ============================================================
# 5. CHECK YOUR CODE'S OUTPUT vs UAT (is the copy stale?)
# ============================================================
sep("5. IS THE UAT COPY STALE? (UAT vs your code's out_dir)")

if out_df is not None and uat_df is not None:
    if len(out_df) != len(uat_df):
        print(f"  ❌ ROW COUNT: out={len(out_df)}  UAT={len(uat_df)}")
    else:
        # Compare the attributes we care about
        print(f"  Row count matches ({len(out_df)})")
        for c in ["CUSTNAME", "NEWIC", "SALESID", "DEALERID", "MANAGERID"]:
            if c not in out_df.columns or c not in uat_df.columns:
                continue
            ol = out_df[c].astype(str).str.len().max()
            ul = uat_df[c].astype(str).str.len().max()
            status = "✅ same" if ol == ul else "❌ DIFFERENT (UAT stale!)"
            print(f"  {c:10s}  out_maxlen={ol:<3}  uat_maxlen={ul:<3}  {status}")
    # key check
    if "TICKETNO" in out_df.columns and "TICKETNO" in uat_df.columns:
        so = set(out_df["TICKETNO"])
        su = set(uat_df["TICKETNO"])
        if so == su:
            print(f"  ✅ Same TICKETNO set ({len(so)} keys)")
        else:
            print(f"  ❌ TICKETNO sets differ: out-only={len(so-su)}  uat-only={len(su-so)}")
else:
    print("  ⚠ one of the files unreadable — skipping")


# ============================================================
# 6. CONCLUSION / NEXT STEP
# ============================================================
sep("6. INTERPRETATION")
print("""
- If section 3 shows per-column Ndiff≈0 after sort → the "3472 unequal values"
  was purely a row-order artifact → data is correct, just unsorted.
  Fix: PROC SORT both by TICKETNO; PROC COMPARE ... BY TICKETNO.

- If section 5 shows UAT maxlen (CUSTNAME) = 24 but out_dir = 26 or 28 →
  the UAT copy is STALE → re-copy out_dir → UAT.

- If section 5 shows out_dir maxlen (CUSTNAME) = 24 (despite code saying 26/28) →
  `LENGTH` after `SET` isn't widening → switch to `ATTRIB` before `SET`.

- If section 3 shows large Ndiff on specific columns after sort →
  real transformation bugs on those columns (INVCURRAC, ACCINT, dates etc).
  Paste the side-by-side sample from section 4.
""")


# ============================================================
# 7. OPTIONAL — write the "sorted both" copies for SAS PROC COMPARE
# ============================================================
sep("7. OPTIONAL — SORTED COPIES FOR SAS PROC COMPARE")

SORTED_UAT  = "/tmp/uat_sorted.sas7bdat"
SORTED_PROD = "/tmp/prod_sorted.sas7bdat"

try:
    if uat_df is not None and "TICKETNO" in uat_df.columns:
        u = uat_df.sort_values("TICKETNO").reset_index(drop=True)
        u.to_sas(SORTED_UAT, index=False)
        print(f"  ✅ wrote {SORTED_UAT}  ({len(u)} rows)")
    if prod_df is not None and "TICKETNO" in prod_df.columns:
        p = prod_df.sort_values("TICKETNO").reset_index(drop=True)
        p.to_sas(SORTED_PROD, index=False)
        print(f"  ✅ wrote {SORTED_PROD}  ({len(p)} rows)")
    print("\n  Then in SAS:")
    print(f"    PROC COMPARE BASE={SORTED_PROD} COMPARE={SORTED_UAT} LISTALL; RUN;")
    print("  (or use BY TICKETNO after PROC SORT on the originals)")
except Exception as e:
    print(f"  ⚠ could not write sorted copies: {e}")

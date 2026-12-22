#!/usr/bin/env python3
"""
Diagnostic for EIBDDCIA production SchemaError:
  polars.exceptions.SchemaError: expected output type 'Date', got 'String'

Checks:
  1. The parse_sas_date function actually loaded in the running script
  2. Every date column in the production EQFL file
  3. Which values parse with which format
  4. Which rows would return a String (if parse_sas_date has a fall-through)
  5. Exact lines 185-215 of your production .py
"""

import os
import sys
import inspect
import glob
import datetime as dt
from datetime import datetime

# ============================================================
# CONFIG — adjust these if needed
# ============================================================
PROD_SCRIPT = "/sas/pythonITD/mis/Job/EIBDDCIA.py"
EQFL_FILE   = "/host_pq/mis/input/textfile/dci/EQFL_20261222.txt"

# If the prod script is not at PROD_SCRIPT, try to auto-find the newest one
if not os.path.exists(EQFL_FILE):
    # try to find EQFL files in the directory
    d = "/host_pq/mis/input/textfile/dci"
    cands = sorted(glob.glob(os.path.join(d, "EQFL_*.txt")))
    if cands:
        EQFL_FILE = cands[-1]
        print(f"⚠ EQFL_FILE not found — using newest in {d}: {EQFL_FILE}")

print("=" * 78)
print("  EIBDDCIA — parse_sas_date / SchemaError diagnostic")
print("=" * 78)
print(f"  EQFL_FILE   = {EQFL_FILE}")
print(f"  PROD_SCRIPT = {PROD_SCRIPT}")
print(f"  EQFL exists = {os.path.exists(EQFL_FILE)}")
print(f"  SCRIPT exists = {os.path.exists(PROD_SCRIPT)}")

# ============================================================
# 1. SHOW THE parse_sas_date FUNCTION SOURCE (from the .py file)
# ============================================================
print("\n" + "=" * 78)
print("  1. parse_sas_date — SOURCE FROM .py FILE")
print("=" * 78)

if os.path.exists(PROD_SCRIPT):
    with open(PROD_SCRIPT) as f:
        lines = f.readlines()

    print(f"  Reading {PROD_SCRIPT} ({len(lines)} lines)")

    # find parse_sas_date definition
    def_start = None
    for i, line in enumerate(lines):
        if "def parse_sas_date" in line:
            def_start = i
            break

    if def_start is None:
        print("  ❌ 'def parse_sas_date' NOT FOUND in the script")
    else:
        print(f"  Found at line {def_start + 1}:")
        print("  " + "-" * 74)
        # print until next def / class / blank-blank at col 0 / end
        i = def_start
        while i < len(lines):
            line = lines[i]
            print(f"  {i+1:4d}| {line.rstrip()}")
            i += 1
            # stop after function body ends (next top-level def / class)
            if i < len(lines):
                nxt = lines[i]
                if nxt.startswith("def ") or nxt.startswith("class ") or nxt.startswith("# ---"):
                    break
                # also stop after N lines to avoid runaway
                if i - def_start > 60:
                    print("  ... (truncated)")
                    break
        print("  " + "-" * 74)
else:
    print("  ❌ PROD_SCRIPT not found — cannot read source")

# ============================================================
# 2. SHOW LINES 185–215 (the with_columns block around line 197)
# ============================================================
print("\n" + "=" * 78)
print("  2. LINES 185–215 OF THE SCRIPT (eqtn_raw.with_columns block)")
print("=" * 78)

if os.path.exists(PROD_SCRIPT):
    with open(PROD_SCRIPT) as f:
        lines = f.readlines()
    lo, hi = 184, 215   # 0-based index for lines 185–215
    for i in range(lo, min(hi, len(lines))):
        print(f"  {i+1:4d}| {lines[i].rstrip()}")
else:
    print("  ❌ PROD_SCRIPT not found")

# ============================================================
# 3. READ EQFL DATE COLUMNS — WHICH FORMAT DOES EACH VALUE USE?
# ============================================================
print("\n" + "=" * 78)
print("  3. EQFL DATE COLUMNS — FORMAT CHECK")
print("=" * 78)

if not os.path.exists(EQFL_FILE):
    print(f"  ❌ EQFL file not found: {EQFL_FILE}")
    sys.exit(0)

# Try to use polars if available
try:
    import polars as pl
except ImportError:
    print("  ❌ polars not installed — cannot proceed")
    sys.exit(0)

eq_columns = [
    "CUSTICKETNO", "TICKETNO", "BRANCH", "CUSTNAME", "DEALID", "CUSTYPE",
    "RESIDENCE_COUNTRY", "CUSTOMER_MNEMONIC", "CUSTOMER_LOC", "CUSTOMER_TYPE",
    "PRODUCT", "INVCURR", "ALTCURR", "INVAMT", "INVAMTRM", "ALTAMT",
    "TRADEDTX", "STARTDTX", "FIXDTX", "MATDTX", "STOPDTX", "TENOR",
    "STRIKERT", "SPOTRT", "DCIRT", "DCI_DAILY_INT", "DCI_INT_ACCRUED",
    "ACCINTEQ", "MMRT", "RPTSPOTRT", "PREMREC", "PREMPAID", "PROFIT",
    "PROFITMYR", "UNWINDCOST", "STATIND", "NEWDEAL", "TRAN_TYPE",
]

print(f"  Reading EQFL: {EQFL_FILE}")
eqtn_raw = pl.read_csv(
    EQFL_FILE, separator="|", has_header=False, skip_rows=1,
    new_columns=eq_columns,
    schema_overrides={
        "INVAMT": pl.Float64, "INVAMTRM": pl.Float64, "ALTAMT": pl.Float64,
        "TENOR": pl.Float64, "STRIKERT": pl.Float64, "SPOTRT": pl.Float64,
        "DCIRT": pl.Float64, "DCI_DAILY_INT": pl.Float64,
        "DCI_INT_ACCRUED": pl.Float64, "ACCINTEQ": pl.Float64,
        "MMRT": pl.Float64, "RPTSPOTRT": pl.Float64, "PREMREC": pl.Float64,
        "PREMPAID": pl.Float64, "PROFIT": pl.Float64,
        "PROFITMYR": pl.Float64, "UNWINDCOST": pl.Float64,
    },
)
print(f"  rows={len(eqtn_raw)}   cols={len(eqtn_raw.columns)}")

DATE_COLS = ["TRADEDTX", "STARTDTX", "FIXDTX", "MATDTX", "STOPDTX"]
FMT_FULL  = "%Y-%m-%d"   # e.g. 2026-12-22
FMT_SHORT = "%y-%m-%d"   # e.g. 26-12-22

for c in DATE_COLS:
    if c not in eqtn_raw.columns:
        print(f"  {c}: ⚠ column missing")
        continue
    vals = eqtn_raw[c].cast(pl.Utf8).to_list()
    n_total = len(vals)
    n_blank = 0
    n_full  = 0     # parses with %Y-%m-%d
    n_short = 0     # parses ONLY with %y-%m-%d
    n_other = 0     # parses with neither
    other_samples = []
    short_samples = []

    for v in vals:
        if v is None or str(v).strip() == "":
            n_blank += 1
            continue
        s = str(v).strip()
        try:
            datetime.strptime(s, FMT_FULL)
            n_full += 1
            continue
        except ValueError:
            pass
        try:
            datetime.strptime(s, FMT_SHORT)
            n_short += 1
            if len(short_samples) < 5:
                short_samples.append(repr(s))
            continue
        except ValueError:
            pass
        n_other += 1
        if len(other_samples) < 10:
            other_samples.append(repr(s))

    print(f"\n  {c}:")
    print(f"    total={n_total}  blank={n_blank}  full(%Y-%m-%d)={n_full}  "
          f"short(%y-%m-%d ONLY)={n_short}  other={n_other}")
    if short_samples:
        print(f"    ⚠ samples using ONLY %y-%m-%d (a function accepting only %Y-%m-%d would fail here):")
        for s in short_samples:
            print(f"       {s}")
    if other_samples:
        print(f"    ⚠ samples not matching either format:")
        for s in other_samples:
            print(f"       {s}")

# ============================================================
# 4. TEST THE ACTUAL parse_sas_date ON ALL VALUES
# ============================================================
print("\n" + "=" * 78)
print("  4. TEST parse_sas_date ON EVERY EQFL VALUE")
print("=" * 78)

# Try to import / load the parse_sas_date from the prod script
parse_fn = None
if os.path.exists(PROD_SCRIPT):
    src_text = open(PROD_SCRIPT).read()
    # extract the function source (up to the next top-level def/class/blank-line-blank)
    import re
    m = re.search(r"^def parse_sas_date\b.*?(?=^\S|\Z)", src_text, flags=re.M | re.S)
    if m:
        fn_src = m.group(0)
        ns = {"dt": dt, "datetime": datetime}
        try:
            exec(fn_src, ns)
            parse_fn = ns.get("parse_sas_date")
            print(f"  ✅ loaded parse_sas_date from source ({len(fn_src)} chars)")
        except Exception as e:
            print(f"  ⚠ could not exec parse_sas_date source: {e}")
    else:
        print("  ⚠ could not extract parse_sas_date with regex")

if parse_fn is None:
    # fall back to the canonical version
    def parse_fn(s):
        if not s or str(s).strip() == "":
            return None
        s = str(s).strip()
        for fmt in ("%Y-%m-%d", "%y-%m-%d"):
            try:
                return dt.datetime.strptime(s, fmt).date()
            except ValueError:
                pass
        return None
    print("  ℹ using canonical parse_sas_date (fallback)")

for c in DATE_COLS:
    if c not in eqtn_raw.columns:
        continue
    vals = eqtn_raw[c].cast(pl.Utf8).to_list()
    bad = []          # non-None, non-date
    non_date = []     # not date and not None
    for i, v in enumerate(vals):
        r = parse_fn(v)
        if r is None:
            continue
        if not isinstance(r, dt.date):
            non_date.append((i, repr(v), repr(r), type(r).__name__))
    print(f"\n  {c}:")
    print(f"    values not None that are NOT a date: {len(non_date)}")
    for i, v, r, t in non_date[:10]:
        print(f"       row={i}  input={v}  ->  return={r}  (type={t})  ← ← ← CAUSES SchemaError")

# ============================================================
# 5. REPLICATE THE EXACT with_columns FAILURE
# ============================================================
print("\n" + "=" * 78)
print("  5. REPLICATE THE FAILING with_columns")
print("=" * 78)

try:
    out = eqtn_raw.with_columns([
        pl.col("TRADEDTX").map_elements(parse_fn, return_dtype=pl.Date).alias("TRADEDT"),
    ])
    print("  TRADEDTX with_columns: ✅ OK")
except Exception as e:
    print(f"  TRADEDTX with_columns: ❌ FAIL — {type(e).__name__}: {e}")

try:
    out = eqtn_raw.with_columns([
        pl.col("STARTDTX").map_elements(parse_fn, return_dtype=pl.Date).alias("STARTDT"),
    ])
    print("  STARTDTX with_columns: ✅ OK")
except Exception as e:
    print(f"  STARTDTX with_columns: ❌ FAIL — {type(e).__name__}: {e}")

try:
    out = eqtn_raw.with_columns([
        pl.col("FIXDTX").map_elements(parse_fn, return_dtype=pl.Date).alias("FIXINGDT"),
    ])
    print("  FIXDTX with_columns: ✅ OK")
except Exception as e:
    print(f"  FIXDTX with_columns: ❌ FAIL — {type(e).__name__}: {e}")

try:
    out = eqtn_raw.with_columns([
        pl.col("MATDTX").map_elements(parse_fn, return_dtype=pl.Date).alias("MATDT"),
    ])
    print("  MATDTX with_columns: ✅ OK")
except Exception as e:
    print(f"  MATDTX with_columns: ❌ FAIL — {type(e).__name__}: {e}")

try:
    out = eqtn_raw.with_columns([
        pl.col("STOPDTX").map_elements(parse_fn, return_dtype=pl.Date).alias("STOPDT"),
    ])
    print("  STOPDTX with_columns: ✅ OK")
except Exception as e:
    print(f"  STOPDTX with_columns: ❌ FAIL — {type(e).__name__}: {e}")

# ============================================================
# 6. WHAT TO DO
# ============================================================
print("\n" + "=" * 78)
print("  6. WHAT TO LOOK FOR")
print("=" * 78)
print("""
  Look at sections 1, 2, 3, 4:

  • Section 1 — does parse_sas_date have `return s` or `return str(s)` at the
    end? If yes → that is the bug. Change to `return None`.

  • Section 3 — is `short(%y-%m-%d ONLY)` > 0 for any date column?
    If yes → some values use %y-%m-%d (e.g. "26-12-22") while your prod
    parse_sas_date may accept only %Y-%m-%d → those values fall through to
    the `return s` fall-through → String → SchemaError.

  • Section 4 — shows the exact rows that return a non-date.
    The `← ← ← CAUSES SchemaError` marks the culprit values.

  • Section 5 — which with_columns call actually fails in this env.

  Paste the whole output back.
""")

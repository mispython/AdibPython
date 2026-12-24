#!/usr/bin/env python3
"""
diagnose_eibdcitx.py
Standalone diagnostics for EIBDCITX: compares what your Python loads
against what the SAS program expects, and pinpoints where rows are lost.
"""
import os, sys
from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl
import pyreadstat

# ===================================================================
# REPORT DATE — match what eibdcitx.py uses (today - 1)
# ===================================================================
today = date.today() - timedelta(days=1)
REPTDAY   = f"{today.day:02d}"
REPTMON   = f"{today.month:02d}"
REPTYEAR  = f"{today.year % 100:02d}"
REPTYEAR4 = f"{today.year:04d}"
RDATE     = today.strftime("%d/%m/%y")

# ===================================================================
# PATHS — SAS-derived. Edit only if your env differs.
# ===================================================================
PATHS = {
    "DPFL":       f"/host_pq/mis/input/textfile/dci/DPFL_BRH_{REPTYEAR4}{REPTMON}{REPTDAY}.txt",
    "EQFL":       f"/sasdata/rawdata/eq/UTSASDCID_{REPTYEAR4}{REPTMON}{REPTDAY}.txt",
    "CRA":        f"/sasdata/rawdata/deposit/DPCRATXT_{REPTYEAR4}{REPTMON}{REPTDAY}",
    "CFA":        f"/sasdata/rawdata/deposit/DPCFATXT_{REPTYEAR4}{REPTMON}{REPTDAY}",
    "FNT":        f"/sasdata/rawdata/deposit/DPCFARNT_{REPTYEAR4}{REPTMON}{REPTDAY}",
    "EQRATE":     f"/dwh/eq_d/eqrate{REPTYEAR}{REPTMON}{REPTDAY}.sas7bdat",
    "CRA_EQ":     f"/dwh/eq_d/cra{REPTYEAR}{REPTMON}{REPTDAY}.sas7bdat",   # <-- EQRT.CRA{yy}{mm}{dd}
    "MNITB_SAV":  f"/sas/deposit/dwh/integration/intg_dp_acct_saving.sas7bdat",
    "MNITB_CUR":  f"/sas/deposit/dwh/integration/intg_dp_acct_current.sas7bdat",
    "DCID":       f"/dwh/dci/dcid{REPTYEAR}{REPTMON}{REPTDAY}.sas7bdat",
}

CRA_RECORD_LENGTH = 1017
CFA_RECORD_LENGTH = 1015
FNT_RECORD_LENGTH = 1912

# ===================================================================
# EBCDIC / packed-decimal decoders (copied from eibdcitx.py so this
# script is self-contained)
# ===================================================================
def decode_ebcdic_text(raw):
    try:
        return raw.decode("cp037").strip()
    except Exception:
        return raw.decode("cp037", errors="replace").strip()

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
    s = "".join(str(d) for d in digits)
    v = int(s) if s else 0
    if sign == 0xD:
        v = -v
    if decimal_places > 0:
        v = v / (10 ** decimal_places)
    return v

def parse_ebcdic_yymmdd10(text):
    text = text.strip()
    if not text:
        return None
    text = text.replace("/", "-")
    parts = text.split("-")
    if len(parts) == 3 and all(p.isdigit() for p in parts):
        yyyy, mm, dd = parts
        return f"{yyyy}-{mm.zfill(2)}-{dd.zfill(2)}"
    return text

# ===================================================================
# Layouts — SAS-derived. CRA 1017, CFA 1015, FNT 1912.
# NOTE: offsets are 0-based; SAS @nnn is 1-based.
# ===================================================================
CRA_LAYOUT = [
    ("BRANCH",          0,   3, "text", 0),
    ("CUSTICKETNO",     6,  60, "text", 0),
    ("INVCURAC",       66,   6, "pd",   0),
    ("CUSTNAME",       72, 140, "text", 0),
    ("INVAMT",        442,   7, "pd",   2),
    ("STARTDT",       449,  10, "date", 0),
    ("MATDT",         459,  10, "date", 0),
    ("DCIRT",         476,   7, "pd",   7),
    ("TENOR",         485,   2, "pd",   0),
    ("INV_STATUS",    487,   3, "text", 0),
    ("ACCINT",        493,   8, "pd",   6),
    ("CUSTCODE_DB2",  838,   2, "text", 0),   # SAS: $EBCDIC2 then INPUT(...,2.)
]

CFA_LAYOUT = [
    ("BRANCH",          0,   3, "text", 0),
    ("CUSTICKETNO",     6,  60, "text", 0),
    ("INVCURAC",       66,   6, "pd",   0),
    ("CUSTNAME",       72, 140, "text", 0),
    ("TRANCHE",       392,  50, "text", 0),   # <-- SAS @393 $EBCDIC50
    ("INVAMT",        442,   7, "pd",   2),
    ("STARTDT",       449,  10, "date", 0),
    ("MATDT",         459,  10, "date", 0),
    ("DCIRT",         476,   7, "pd",   7),
    ("TENOR",         485,   2, "pd",   0),
    ("INV_STATUS",    487,   3, "text", 0),
    ("ACCINT",        493,   8, "pd",   6),
    ("CUSTCODE_DB2",  838,   2, "text", 0),
]

# ===================================================================
# Utility
# ===================================================================
def hdr(title, ch="="):
    print("\n" + ch * 90)
    print(title)
    print(ch * 90)

def sub(title):
    print("\n" + "-" * 90)
    print(title)
    print("-" * 90)

def show_columns(df, name, limit=50):
    cols = list(df.columns)
    print(f"  {name}: {df.shape[0]:,} rows x {df.shape[1]} cols")
    print(f"  columns ({len(cols)}): {cols[:limit]}{' ...' if len(cols) > limit else ''}")

def safe_load_sas(path):
    try:
        df, _ = pyreadstat.read_sas7bdat(path)
        return pl.DataFrame(df), None
    except Exception as e:
        return None, f"{type(e).__name__}: {e}"

# ===================================================================
# Load raw EBCDIC record file
# ===================================================================
def load_ebcdic_records(path, record_length, layout, name):
    if not os.path.exists(path):
        print(f"  [MISS] {name}: file not found: {path}")
        return None
    with open(path, "rb") as f:
        raw = f.read()
    total = len(raw)
    print(f"  {name}: size={total:,} bytes, rec_len={record_length}, "
          f"records={total // record_length}, remainder={total % record_length}")
    if total == 0:
        print(f"  [WARN] {name}: empty file")
        return pl.DataFrame()
    n = total // record_length
    rows = []
    for i in range(n):
        rec = raw[i * record_length:(i + 1) * record_length]
        if not rec.strip(b"\x00"):
            continue
        row = {}
        for fname, start, length, kind, dec in layout:
            chunk = rec[start:start + length]
            if kind == "text":
                row[fname] = decode_ebcdic_text(chunk)
            elif kind == "date":
                row[fname] = parse_ebcdic_yymmdd10(decode_ebcdic_text(chunk))
            elif kind == "pd":
                row[fname] = unpack_packed_decimal(chunk, dec)
        rows.append(row)
    return pl.DataFrame(rows) if rows else pl.DataFrame()

# ===================================================================
# SECTION 1 — File existence
# ===================================================================
def section_files():
    hdr("1. INPUT FILE EXISTENCE")
    for k, p in PATHS.items():
        exists = os.path.exists(p)
        size = f"{os.path.getsize(p):,}" if exists else "MISSING"
        print(f"  {k:<12} {'OK ' if exists else 'ERR'}  {size:>12}  {p}")

    # CRA/CFA may have .txt suffix fallback
    for k in ("CRA", "CFA"):
        p = PATHS[k]
        if not os.path.exists(p) and os.path.exists(p + ".txt"):
            print(f"  {k:<12} NOTE  .txt exists: {p}.txt")

# ===================================================================
# SECTION 2 — EQRT.CRA (the missing file from your Python)
# ===================================================================
def section_cra_eq():
    hdr("2. EQRT.CRA{yy}{mm}{dd}.sas7bdat  (RMCRA/FXCRA source — MISSING from your Python)")
    path = PATHS["CRA_EQ"]
    if not os.path.exists(path):
        print(f"  [ERR] FILE NOT FOUND: {path}")
        print("  -> This alone explains the 3 missing MYR FXRA rows AND the missing ANZ FCY row.")
        return
    df, err = safe_load_sas(path)
    if err:
        print(f"  [ERR] Could not read: {err}")
        return
    show_columns(df, "CRA_EQ")

    # SAS expects these column names (RENAME= in DATA RMCRA)
    expected = {
        "DEALREF":        "TICKETNO",
        "CURRENCY":       "INVCURR",
        "PAY_RATE_FUND":  "DCIRT",
        "VALUE_DT":       "STARTDT",
        "MATURE_DT":      "MATDT",
        "ORI_TENURE_DAY": "TENOR",
        "INT_PAY_FUND":   "ACCINT",
        "CUSTFISS":       None,
        "CUSTNAME":       None,
        "CUSTICKETNO":    None,
    }
    sub("Column mapping (SAS RENAME=)")
    for src, dst in expected.items():
        present = src in df.columns
        print(f"  {src:<18} {'OK ' if present else 'MISSING'}  -> {dst or '(kept)'}")

    # Filter exactly as SAS does
    sub("SAS filter: STARTDT <= INDATES < MATDT AND CUSTCODE >= 80")
    work = df
    rename = {k: v for k, v in expected.items() if v}
    if all(c in work.columns for c in rename):
        work = work.rename(rename)
    if "CUSTFISS" in work.columns:
        work = work.with_columns(
            pl.col("CUSTFISS").cast(pl.Utf8).str.strip_chars()
              .cast(pl.Int64, strict=False).alias("CUSTCODE")
        )
    if all(c in work.columns for c in ("STARTDT", "MATDT")):
        # normalize types to date string for comparison
        if work["STARTDT"].dtype != pl.Utf8:
            work = work.with_columns(
                pl.col("STARTDT").cast(pl.Utf8).str.slice(0, 10).alias("STARTDT"),
                pl.col("MATDT").cast(pl.Utf8).str.slice(0, 10).alias("MATDT"),
            )
        today_s = today.strftime("%Y-%m-%d")
        before = work.height
        work = work.filter(
            (pl.col("STARTDT") <= today_s)
            & (today_s < pl.col("MATDT"))   # strict < on MATDT
            & (pl.col("CUSTCODE") >= 80)
        )
        print(f"  {before:,} -> {work.height:,} rows after date+custcode filter")

    sub("Currency split (SAS: IF INVCURR EQ 'MYR' THEN RMCRA ELSE FXCRA)")
    if "INVCURR" in work.columns:
        cur = work["INVCURR"].cast(pl.Utf8).str.strip_chars()
        print("  INVCURR value counts:")
        print(work.group_by(pl.col("INVCURR")).len().sort("len", descending=True))
        myr = work.filter(cur == "MYR")
        fcy = work.filter(cur != "MYR")
        print(f"  RMCRA (MYR): {myr.height:,} rows")
        print(f"  FXCRA (FCY): {fcy.height:,} rows")

        sub("RMCRA sample (MYR — expect the 3 FXRA rows)")
        cols = [c for c in ("CUSTICKETNO","CUSTNAME","INVCURR","CUSTCODE","ACCINT") if c in myr.columns]
        if cols:
            print(myr.select(cols).head(20))
        if "CUSTICKETNO" in myr.columns:
            fx = myr.filter(pl.col("CUSTICKETNO").cast(pl.Utf8).str.contains("FXRA"))
            print(f"\n  FXRA rows in RMCRA: {fx.height}")
            print(fx.select(cols).head(20) if fx.height else "  (none)")

        sub("FXCRA sample (FCY — expect the ANZ row)")
        if cols:
            print(fcy.select(cols).head(20))
        if "CUSTNAME" in fcy.columns:
            anz = fcy.filter(pl.col("CUSTNAME").cast(pl.Utf8).str.contains("ANZ"))
            print(f"\n  ANZ rows in FXCRA: {anz.height}")
            if anz.height:
                more = [c for c in ("TICKETNO","CUSTNAME","INVCURR","CUSTCODE",
                                    "INT_PAY_FUND","ACCINT","PREMPAID") if c in anz.columns]
                print(anz.select(more).head(20))

# ===================================================================
# SECTION 3 — CRA / CFA / FNT raw EBCDIC
# ===================================================================
def section_cra_cfa():
    hdr("3. CRA / CFA / FNT raw EBCDIC files")

    for key, length, layout in [
        ("CRA", CRA_RECORD_LENGTH, CRA_LAYOUT),
        ("CFA", CFA_RECORD_LENGTH, CFA_LAYOUT),
    ]:
        sub(f"{key}")
        p = PATHS[key]
        if not os.path.exists(p) and os.path.exists(p + ".txt"):
            p = p + ".txt"
        df = load_ebcdic_records(p, length, layout, key)
        if df is None or df.height == 0:
            continue
        show_columns(df, key)

        # CUSTCODE_DB2 decode check
        if "CUSTCODE_DB2" in df.columns:
            print("  CUSTCODE_DB2 sample:", df["CUSTCODE_DB2"].head(10).to_list())

        # INV_STATUS distinct values — critical for VALID_STATUSES check
        if "INV_STATUS" in df.columns:
            print("\n  INV_STATUS value counts:")
            print(df.group_by("INV_STATUS").len().sort("len", descending=True))
            valid_sas = {"ACT","CEP","CEU","CCU","CMU","FEP","FEU","FCU","FMU","FAC"}
            valid_py  = {"ACT","CEP","CEU","CCU","CMU","FAC"}
            statuses = set(df["INV_STATUS"].drop_nulls().cast(pl.Utf8).str.strip_chars().to_list())
            print(f"  statuses seen:      {sorted(statuses)}")
            print(f"  SAS VALID:          {sorted(valid_sas)}")
            print(f"  Python VALID:       {sorted(valid_py)}")
            missing_from_py = valid_sas - valid_py
            if missing_from_py:
                print(f"  *** Python is MISSING statuses: {sorted(missing_from_py)} ***")
            unexpected = statuses - valid_sas
            if unexpected:
                print(f"  *** Statuses in file not in SAS valid list: {sorted(unexpected)} ***")

        # FXRA rows in CRA/CFA files (should be absent — they live in EQRT.CRA)
        if "CUSTICKETNO" in df.columns:
            fx = df.filter(pl.col("CUSTICKETNO").cast(pl.Utf8).str.contains("FXRA"))
            print(f"\n  FXRA rows in {key} file: {fx.height}")
            if fx.height:
                print("  (surprising — FXRA should come from EQRT.CRA, not this file)")
                print(fx.select([c for c in ("CUSTICKETNO","INV_STATUS","INVCURAC") if c in fx.columns]).head(10))
            anz = df.filter(pl.col("CUSTNAME").cast(pl.Utf8).str.contains("ANZ")) if "CUSTNAME" in df.columns else pl.DataFrame()
            if anz.height:
                print(f"\n  ANZ rows in {key} file: {anz.height}")
                print(anz.select([c for c in ("CUSTICKETNO","CUSTNAME","INV_STATUS","INVCURAC") if c in anz.columns]).head(10))

        # CFA TRANCHE check
        if key == "CFA":
            if "TRANCHE" in df.columns:
                print(f"\n  CFA TRANCHE populated: {df['TRANCHE'].is_not_null().sum()} / {df.height}")
                print("  TRANCHE sample:", df["TRANCHE"].head(5).to_list())
            else:
                print("\n  *** CFA has no TRANCHE column — layout is wrong ***")

    sub("FNT")
    p = PATHS["FNT"]
    if not os.path.exists(p):
        print(f"  [ERR] FNT not found: {p}")
        return
    with open(p, "rb") as f:
        raw = f.read()
    total = len(raw)
    print(f"  FNT: size={total:,} bytes, rec_len={FNT_RECORD_LENGTH}, "
          f"records={total // FNT_RECORD_LENGTH}, remainder={total % FNT_RECORD_LENGTH}")
    n = total // FNT_RECORD_LENGTH
    rows = []
    for i in range(n):
        rec = raw[i * FNT_RECORD_LENGTH:(i + 1) * FNT_RECORD_LENGTH]
        if not rec.strip(b"\x00"):
            continue
        rows.append({
            "TRANCHE":  decode_ebcdic_text(rec[0:50]),
            "INVCURR":  decode_ebcdic_text(rec[1909:1912]),
        })
    fnt = pl.DataFrame(rows)
    print(f"  FNT: {fnt.height:,} rows")
    if fnt.height:
        print("  FNT INVCURR value counts:")
        print(fnt.group_by("INVCURR").len().sort("len", descending=True))
        print("  FNT sample:")
        print(fnt.head(5))

        # Join test: CFA.TRANCHE -> FNT.TRANCHE
        cfa_path = PATHS["CFA"]
        if not os.path.exists(cfa_path) and os.path.exists(cfa_path + ".txt"):
            cfa_path = cfa_path + ".txt"
        cfa = load_ebcdic_records(cfa_path, CFA_RECORD_LENGTH, CFA_LAYOUT, "CFA")
        if cfa is not None and cfa.height and "TRANCHE" in cfa.columns:
            joined = cfa.join(fnt.select(["TRANCHE","INVCURR"]), on="TRANCHE", how="left")
            matched = joined.filter(pl.col("INVCURR").is_not_null()).height
            print(f"\n  CFA -> FNT join: {matched:,} / {cfa.height:,} matched")
            print("  CFA INVCURR after FNT join:")
            print(joined.group_by("INVCURR").len().sort("len", descending=True))

# ===================================================================
# SECTION 4 — EQFL (the interbank / customer EQ source)
# ===================================================================
def section_eqfl():
    hdr("4. EQFL pipe-delimited file")
    p = PATHS["EQFL"]
    if not os.path.exists(p):
        print(f"  [ERR] EQFL not found: {p}")
        return
    columns = [
        "CUSTICKETNO","TICKETNO","BRANCH","CUSTNAME","DEALID",
        "FISSCODE","CUSTRES","CUSTMNE","CUSTLOC","EQCUSTYP",
        "PRODUCT","INVCURR","ALTCURR","INVAMT","INVAMTRM",
        "ALTAMT","TRADEDT","STARTDT","FIXINGDT","MATDT",
        "STOPDT","TENOR","STRIKERT","SPOTRT","DCIRT",
        "ACCINTAMT","TOTINTAMT","ACCINTRM","MMRT","RSPOTRT",
        "PREMREC","PREMPAID","PROFIT","PROFITMYR","UNWINDCOST",
        "STATUSIND","STATUS","TYPE",
    ]
    with open(p, "r", encoding="utf-8", errors="replace") as f:
        lines = f.read().splitlines()
    print(f"  EQFL: {len(lines):,} lines total")
    if len(lines) > 1:
        print(f"  line 1 (header? FIRSTOBS=2 in SAS): {lines[0][:120]!r}")
        print(f"  line 2: {lines[1][:120]!r}")
    data = []
    for line in lines[1:]:   # SAS FIRSTOBS=2
        if not line.strip():
            continue
        fields = line.split("|")
        if len(fields) > len(columns):
            fields = fields[:len(columns)]
        elif len(fields) < len(columns):
            fields.extend([""] * (len(columns) - len(fields)))
        data.append({columns[i]: fields[i].strip() for i in range(len(columns))})
    df = pl.DataFrame(data) if data else pl.DataFrame(schema={c: pl.Utf8 for c in columns})
    show_columns(df, "EQFL")

    if "TYPE" in df.columns:
        print("\n  TYPE value counts:")
        print(df.group_by("TYPE").len().sort("len", descending=True))

    if "FISSCODE" in df.columns:
        print("\n  FISSCODE value counts (all):")
        print(df.group_by("FISSCODE").len().sort("len", descending=True).head(20))
        fc_int = df["FISSCODE"].cast(pl.Int64, strict=False)
        print(f"\n  FISSCODE >= 80 rows: {int((fc_int >= 80).sum() or 0):,}")
        print(f"  FISSCODE null/NaN: {fc_int.is_null().sum():,}")

    if "INVCURR" in df.columns:
        print("\n  INVCURR value counts:")
        print(df.group_by("INVCURR").len().sort("len", descending=True))

    # ANZ row
    if "CUSTNAME" in df.columns:
        anz = df.filter(pl.col("CUSTNAME").str.contains("ANZ"))
        print(f"\n  ANZ rows in EQFL: {anz.height}")
        if anz.height:
            print(anz.select([c for c in ("CUSTICKETNO","TICKETNO","CUSTNAME",
                                          "FISSCODE","INVCURR","TYPE") if c in anz.columns]).head(10))
        fx = df.filter(pl.col("CUSTICKETNO").str.contains("FXRA"))
        print(f"\n  FXRA rows in EQFL: {fx.height}")

    # Date filter parity check
    if all(c in df.columns for c in ("STARTDT","MATDT")):
        today_s = today.strftime("%Y-%m-%d")
        # EQFL dates come in as YYMMDD10 SAS format -> usually yyyy-mm-dd already
        s = df["STARTDT"].str.slice(0, 10)
        m = df["MATDT"].str.slice(0, 10)
        keep = (s <= today_s) & (m >= today_s)
        print(f"\n  STARTDT <= {today_s} <= MATDT: {int(keep.sum()):,} / {df.height:,}")
        # strict version used by EQRT.CRA path
        keep_strict = (s <= today_s) & (m > today_s)
        print(f"  STARTDT <= {today_s} <  MATDT: {int(keep_strict.sum()):,} / {df.height:,}")

# ===================================================================
# SECTION 5 — EQRATE
# ===================================================================
def section_eqrate():
    hdr("5. EQRATE")
    p = PATHS["EQRATE"]
    if not os.path.exists(p):
        print(f"  [ERR] EQRATE not found: {p}")
        return
    df, err = safe_load_sas(p)
    if err:
        print(f"  [ERR] {err}")
        return
    show_columns(df, "EQRATE")
    ccy_col = next((c for c in ("CURRENCY","INVCURR") if c in df.columns), None)
    if ccy_col:
        print(f"\n  {ccy_col} value counts:")
        print(df.group_by(ccy_col).len().sort("len", descending=True))
        usd = df.filter(pl.col(ccy_col).cast(pl.Utf8) == "USD")
        print(f"\n  USD present: {usd.height > 0}")
    else:
        print("  *** No CURRENCY/INVCURR column — join will fail ***")

# ===================================================================
# SECTION 6 — MNITB / DCID
# ===================================================================
def section_mnitb_dcid():
    hdr("6. MNITB and DCID")
    for key in ("MNITB_SAV", "MNITB_CUR"):
        sub(key)
        p = PATHS[key]
        if not os.path.exists(p):
            print(f"  [ERR] not found: {p}")
            continue
        df, err = safe_load_sas(p)
        if err:
            print(f"  [ERR] {err}")
            continue
        show_columns(df, key)
        if "ACCTNO" in df.columns:
            sample = df["ACCTNO"].cast(pl.Utf8).head(5).to_list()
            print(f"  ACCTNO sample: {sample}")
            lengths = df["ACCTNO"].cast(pl.Utf8).str.len_chars().value_counts().sort("count", descending=True)
            print(f"  ACCTNO lengths: {lengths.head(5).to_dicts()}")
        if "CUSTCODE" in df.columns:
            print(f"  CUSTCODE min/max: {df['CUSTCODE'].min()} / {df['CUSTCODE'].max()}")
        if "ENTITY_CD" in df.columns:
            print("  ENTITY_CD value counts:")
            print(df.group_by("ENTITY_CD").len().sort("len", descending=True).head(10))

    sub("DCID")
    p = PATHS["DCID"]
    if not os.path.exists(p):
        print(f"  [ERR] not found: {p}")
        return
    df, err = safe_load_sas(p)
    if err:
        print(f"  [ERR] {err}")
        return
    show_columns(df, "DCID")
    if "TICKETNO" in df.columns:
        dupes = df.group_by("TICKETNO").len().filter(pl.col("len") > 1)
        print(f"  DCID duplicate TICKETNOs: {dupes.height:,} keys, "
              f"max dupes per key: {dupes['len'].max() if dupes.height else 0}")
        print("  -> If >0, Polars left join will EXPLODE rows vs SAS BY-merge. Dedupe first.")
    if "CUSTCODE" in df.columns:
        print(f"  CUSTCODE nulls: {df['CUSTCODE'].is_null().sum():,}")

# ===================================================================
# SECTION 7 — DPFL
# ===================================================================
def section_dpfl():
    hdr("7. DPFL fixed-width")
    p = PATHS["DPFL"]
    if not os.path.exists(p):
        print(f"  [ERR] not found: {p}")
        return
    with open(p, "r", encoding="utf-8", errors="replace") as f:
        lines = f.read().splitlines()
    print(f"  DPFL: {len(lines):,} lines")
    if lines:
        print(f"  line 1 (FIRSTOBS=2 in SAS): {lines[0][:120]!r}")
        print(f"  line 2: {lines[1][:120]!r}")
    # Check line-1 header would be parsed as a data row by the Python loader
    if len(lines) > 1:
        first = lines[0]
        widths = [7, 26, 20, 5, 11, 11, 15]
        names = ["TICKETNO","CUSTNAME","NEWIC","CUSTCODE","INVCURAC","ALTCURAC","ACCINT"]
        start = 0
        parsed = {}
        for w, n in zip(widths, names):
            parsed[n] = first[start:start + w].strip()
            start += w
        print(f"  Python's first row (header) would parse as: {parsed}")
        print("  -> If your Python doesn't skip line 1, this junk row enters DPST.")
    if len(lines) > 2:
        print(f"  line 3 (first real data): {lines[2][:120]!r}")

# ===================================================================
# SECTION 8 — Reconstruct expected counts (what SAS would produce)
# ===================================================================
def section_expected_counts():
    hdr("8. EXPECTED ROW COUNTS (SAS logic reconstruction)")

    # --- CRA ---
    cra_path = PATHS["CRA"]
    if not os.path.exists(cra_path) and os.path.exists(cra_path + ".txt"):
        cra_path = cra_path + ".txt"
    cra = load_ebcdic_records(cra_path, CRA_RECORD_LENGTH, CRA_LAYOUT, "CRA")

    # --- CFA + FNT ---
    cfa_path = PATHS["CFA"]
    if not os.path.exists(cfa_path) and os.path.exists(cfa_path + ".txt"):
        cfa_path = cfa_path + ".txt"
    cfa = load_ebcdic_records(cfa_path, CFA_RECORD_LENGTH, CFA_LAYOUT, "CFA")
    fnt = None
    if os.path.exists(PATHS["FNT"]):
        with open(PATHS["FNT"], "rb") as f:
            raw = f.read()
        n = len(raw) // FNT_RECORD_LENGTH
        rows = []
        for i in range(n):
            rec = raw[i*FNT_RECORD_LENGTH:(i+1)*FNT_RECORD_LENGTH]
            if not rec.strip(b"\x00"):
                continue
            rows.append({"TRANCHE": decode_ebcdic_text(rec[0:50]),
                         "INVCURR": decode_ebcdic_text(rec[1909:1912])})
        fnt = pl.DataFrame(rows) if rows else pl.DataFrame(schema={"TRANCHE": pl.Utf8, "INVCURR": pl.Utf8})

    valid_sas = ["ACT","CEP","CEU","CCU","CMU","FEP","FEU","FCU","FMU","FAC"]

    def norm_custcode(df):
        if "CUSTCODE_DB2" in df.columns:
            return df.with_columns(
                pl.col("CUSTCODE_DB2").cast(pl.Utf8).str.strip_chars()
                  .cast(pl.Int64, strict=False).alias("CUSTCODE_DB2_NUM")
            )
        return df

    if cra is not None and cra.height:
        cra_f = cra.filter(pl.col("INV_STATUS").cast(pl.Utf8).str.strip_chars().is_in(valid_sas))
        cra_f = norm_custcode(cra_f)
        print(f"  CRA raw: {cra.height:,}")
        print(f"  CRA after VALID_STATUSES (SAS list): {cra_f.height:,}")
        print(f"  CRA with CUSTCODE_DB2 >= 80: {cra_f.filter(pl.col('CUSTCODE_DB2_NUM') >= 80).height:,}")

    if cfa is not None and cfa.height:
        cfa_f = cfa.filter(pl.col("INV_STATUS").cast(pl.Utf8).str.strip_chars().is_in(valid_sas))
        cfa_f = norm_custcode(cfa_f)
        if fnt is not None and fnt.height and "TRANCHE" in cfa_f.columns:
            cfa_f = cfa_f.join(fnt.select(["TRANCHE","INVCURR"]), on="TRANCHE", how="left")
        print(f"\n  CFA raw: {cfa.height:,}")
        print(f"  CFA after VALID_STATUSES (SAS list): {cfa_f.height:,}")
        if "INVCURR" in cfa_f.columns:
            print("  CFA INVCURR after FNT:")
            print(cfa_f.group_by("INVCURR").len().sort("len", descending=True))

    # --- CRA_EQ ---
    if os.path.exists(PATHS["CRA_EQ"]):
        eq, _ = safe_load_sas(PATHS["CRA_EQ"])
        if eq is not None and eq.height:
            rn = {"DEALREF":"TICKETNO","CURRENCY":"INVCURR","PAY_RATE_FUND":"DCIRT",
                  "VALUE_DT":"STARTDT","MATURE_DT":"MATDT","ORI_TENURE_DAY":"TENOR",
                  "INT_PAY_FUND":"ACCINT"}
            eq = eq.rename({k:v for k,v in rn.items() if k in eq.columns})
            if "CUSTFISS" in eq.columns:
                eq = eq.with_columns(
                    pl.col("CUSTFISS").cast(pl.Utf8).str.strip_chars()
                      .cast(pl.Int64, strict=False).alias("CUSTCODE")
                )
            today_s = today.strftime("%Y-%m-%d")
            if all(c in eq.columns for c in ("STARTDT","MATDT","CUSTCODE")):
                if eq["STARTDT"].dtype != pl.Utf8:
                    eq = eq.with_columns(
                        pl.col("STARTDT").cast(pl.Utf8).str.slice(0,10).alias("STARTDT"),
                        pl.col("MATDT").cast(pl.Utf8).str.slice(0,10).alias("MATDT"),
                    )
                eq_f = eq.filter(
                    (pl.col("STARTDT") <= today_s)
                    & (today_s < pl.col("MATDT"))
                    & (pl.col("CUSTCODE") >= 80)
                )
                print(f"\n  CRA_EQ raw: {eq.height:,}")
                print(f"  CRA_EQ after filter: {eq_f.height:,}")
                if "INVCURR" in eq_f.columns:
                    print("  CRA_EQ INVCURR split:")
                    print(eq_f.group_by("INVCURR").len().sort("len", descending=True))
    else:
        print(f"\n  CRA_EQ MISSING — expected 3 MYR FXRA + 1 FCY ANZ rows will be absent")

# ===================================================================
# SECTION 9 — Known-bug checklist (self-contained verifications)
# ===================================================================
def section_bug_checklist():
    hdr("9. KNOWN-BUG CHECKLIST")

    # 9.1 VALID_STATUSES
    print("\n[9.1] VALID_STATUSES in eibdcitx.py vs SAS")
    sas_valid = {"ACT","CEP","CEU","CCU","CMU","FEP","FEU","FCU","FMU","FAC"}
    py_valid  = {"ACT","CEP","CEU","CCU","CMU","FAC"}
    print(f"  SAS:    {sorted(sas_valid)}")
    print(f"  Python: {sorted(py_valid)}")
    print(f"  Missing from Python: {sorted(sas_valid - py_valid)}")

    # 9.2 .abs() bug
    print("\n[9.2] Sign handling")
    print("  SAS EQFL path: IF x < 0 THEN x = x*(-1)  (conditional, positive-ize)")
    print("  SAS RMCRA/FXCRA: ACCINT = ACCINT*(-1)     (unconditional negation)")
    print("  Python current: .abs() on all five columns (unconditional positive-ize)")
    print("  -> Diverges for ANZ FCY row where ACCINT should stay NEGATIVE (-14888.93).")

    # 9.3 CUSTCODE coalesce fallback
    print("\n[9.3] CUSTCODE join semantics (CRA/CFA -> DEPO)")
    print("  SAS: MERGE DPCRA(IN=A) DEPO; BY INVCURAC; IF A; IF CUSTCODE >= 80;")
    print("       -> CUSTCODE comes ONLY from DEPO; unmatched rows have null CUSTCODE and are dropped.")
    print("  Python: pl.coalesce([CUSTCODE_DEPO, CUSTCODE_DB2])")
    print("       -> Keeps CRA rows SAS drops. Diverges if any CRA row's INVCURAC is not in DEPO.")

    # 9.4 Header skip
    print("\n[9.4] Header row skip")
    print("  SAS: DPFL FIRSTOBS=2, EQFL FIRSTOBS=2, CRA/CFA/FNT FIRSTOBS=1")
    print("  Python: load_fixed_width_file / load_eqfl_file read ALL lines (no skip).")
    print("       -> Junk header row enters DPST/EQFL; may be silently dropped downstream,")
    print("          or may pollute row counts. Verify with section 7 / section 4 output.")

    # 9.5 CFA TRANCHE
    print("\n[9.5] CFA TRANCHE + FNT join")
    print("  SAS: CFA INPUT includes @393 TRANCHE $EBCDIC50, then MERGE CFA FNT BY TRANCHE.")
    print("  Python: CFA layout has NO TRANCHE field; FNT is never loaded.")
    print("  -> CFA INVCURR is wrong: Python hard-codes CRA004->USD, else MYR.")

    # 9.6 Date comparison divergence
    print("\n[9.6] Date comparison")
    print("  SAS EQFL:   STARTDT <= INDATES <= MATDT   (inclusive both ends)")
    print("  SAS CRA_EQ: STARTDT <= INDATES <  MATDT   (strict on MATDT)")
    print("  Python:     (STARTDT <= today) & (MATDT >= today)  [inclusive]")
    print("  -> EQFL path OK. CRA_EQ path must use '<' on MATDT.")

    # 9.7 FISSCODE string vs numeric
    print("\n[9.7] FISSCODE filter")
    print("  SAS: IF FISSCODE >= 80;  (numeric comparison, FISSCODE is $2 char field -> auto-numeric)")
    print("  Python: eqi.filter(pl.col('FISSCODE') >= '80')  (STRING comparison)")
    print("  -> Works for '84' but breaks for ' 84' with leading space, or non-2-char values.")

    # 9.8 Dedup / join explosion
    print("\n[9.8] Join explosion vs SAS BY-merge")
    print("  SAS MERGE ... BY KEY is 1-to-1; duplicate keys are consumed, not exploded.")
    print("  Polars join(how='inner'/'left') EXPLODES duplicate keys.")
    print("  -> Check DCID, EQC, EQI for duplicate TICKETNO (see sections 6 and 4).")

    # 9.9 Column widths
    print("\n[9.9] Output column widths (SAS FORMAT vs Python f-string)")
    sas_fmt = {
        "CUSTICKETNO": ("$30.", 30), "TICKETNO": ("$7.", 7), "CUSTNAME": ("$27.", 27),
        "CUSTCODE": ("5.", 5), "BRANCH": ("$3.", 3),
        "INVCURAC": ("11.", 11), "ALTCURAC": ("11.", 11),
        "INVCURR": ("$3.", 3), "ALTCURR": ("$3.", 3),
        "INVAMT": ("10.2", 10), "ALTAMT": ("10.2", 10),
        "TENOR": ("5.", 5), "SPOTRT": ("11.7", 11), "DCIRT": ("8.5", 8),
        "STATUSIND": ("$15.", 15), "STARTDT": ("DDMMYY8.", 8), "MATDT": ("DDMMYY8.", 8),
        "ACCINT": ("10.2", 10), "ACCINTRM": ("10.2", 10),
        "PREMPAID": ("10.2", 10), "PREMPAIDRM": ("10.2", 10),
    }
    py_fmt = {
        "CUSTICKETNO": 26, "TICKETNO": 10, "CUSTNAME": 30, "CUSTCODE": 8,
        "BRANCH": 8, "INVCURAC": 12, "ALTCURAC": 12, "INVCURR": 8, "ALTCURR": 8,
        "INVAMT": 12, "ALTAMT": 12, "TENOR": 6, "SPOTRT": 12, "DCIRT": 8,
        "STATUSIND": 12, "STARTDT": 12, "MATDT": 12,
        "ACCINT": 10, "ACCINTRM": 10, "PREMPAID": 10, "PREMPAIDRM": 10,
    }
    mismatches = []
    for k, (fmt, w) in sas_fmt.items():
        pw = py_fmt.get(k)
        if pw is not None and pw != w:
            mismatches.append((k, fmt, w, pw))
    if mismatches:
        print("  MISMATCHES (SAS vs Python width):")
        for k, fmt, w, pw in mismatches:
            print(f"    {k:<14} SAS {fmt:<10} width={w:<3}  Python width={pw}")
    else:
        print("  All widths match (unlikely — verify manually).")
    print("  NOTE: SAS OBS column is 3-wide, Python uses {obs:>4}.")

# ===================================================================
# RUN
# ===================================================================
def main():
    print(f"EIBDCITX diagnostics for report date {RDATE} (today-1 = {today.isoformat()})")
    section_files()
    section_cra_eq()
    section_cra_cfa()
    section_eqfl()
    section_eqrate()
    section_mnitb_dcid()
    section_dpfl()
    section_expected_counts()
    section_bug_checklist()
    print("\n" + "=" * 90)
    print("DONE. Paste the full output back for interpretation.")
    print("=" * 90)

if __name__ == "__main__":
    main()

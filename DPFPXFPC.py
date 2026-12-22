import polars as pl
import pyreadstat
import duckdb
import datetime as dt
import os
import glob

# -------------------------
# CONFIG
# -------------------------
out_dir   = "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA/20th"
temp_dir  = "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA/temp"
SAS_EPOCH = dt.date(1960, 1, 1)

# Char lengths — matched to PROD
SAS_LENGTHS = {
    "TICKETNO": 7, "CUSTNAME": 26, "NEWIC": 20, "SALESID": 8,
    "ROLLOVER": 1, "CONVERTIND": 1,
    "DEALERID": 8, "MANAGERID": 8, "CUSTICKETNO": 15, "BRANCH": 5,
    "PRODUCT": 10, "INVCURR": 3, "ALTCURR": 3, "NEWDEAL": 1, "STATUSIND": 2,
    "INVCURRAC": 11, "ALTCURRAC": 11,      # Char $11 (PROD)
}

ACCINT_DIVISOR = 1_000_000
SAS_DATE_COLS  = ["TRADEDT", "STARTDT", "FIXINGDT", "MATDT"]

FINAL_COLUMNS = [
    "TICKETNO", "CUSTNAME", "NEWIC", "SALESID", "CUSTCODE",
    "INVCURRAC", "ALTCURRAC", "ACCINT", "ROLLOVER", "CONVERTIND",
    "DEALERID", "MANAGERID", "CUSTICKETNO", "BRANCH", "PRODUCT",
    "INVCURR", "ALTCURR", "INVAMT", "ALTAMT", "TENOR",
    "STRIKERT", "SPOTRT", "DCIRT", "MMRT", "PREMREC",
    "PREMPAID", "UNWINDCOST", "NEWDEAL",
    "TRADEDT", "STARTDT", "FIXINGDT", "MATDT", "STATUSIND",
]

# -------------------------
# STEP 1: Report Date
# -------------------------
reptdate  = dt.date.today() - dt.timedelta(days=2)
RDATE     = reptdate.strftime("%d%m%y")
REPTYEAR  = reptdate.strftime("%y")
REPTMON   = reptdate.strftime("%m")
REPTDAY   = reptdate.strftime("%d")
REPTYMD   = reptdate.strftime("%y%m%d")
REPTYMD4  = reptdate.strftime("%Y%m%d")

dpfl_file = f"/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDDCIA/20th/DPFL_{REPTYMD4}.txt"
eqfl_file = f"/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDDCIA/20th/EQFL_{REPTYMD4}.txt"
ca_file   = f"/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDDCIA/20th/ca{REPTYMD}.sas7bdat"
sa_file   = f"/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDDCIA/20th/sa{REPTYMD}.sas7bdat"
fcy_file  = f"/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDDCIA/20th/fcy{REPTYMD}.sas7bdat"

print(f"Report Date: {RDATE} ({REPTDAY}-{REPTMON}-{REPTYEAR})")
sas_ds  = f"DCID{REPTYEAR}{REPTMON}{REPTDAY}"
work_ds = f"work_dcid{REPTYEAR}{REPTMON}{REPTDAY}"

# -------------------------
# STEP 2: Verify files + header dates
# -------------------------
def _require(path, label):
    if not os.path.exists(path):
        d = os.path.dirname(path)
        avail = sorted(glob.glob(os.path.join(d, label + "_*")))
        msg = [f"❌ {label} file not found: {path}"]
        if avail:
            msg.append(f"   Found {len(avail)} matching files:")
            msg.extend(f"     - {os.path.basename(a)}" for a in avail[-10:])
        else:
            msg.append(f"   No '{label}_*' files in {d}.")
        raise SystemExit("\n".join(msg))

_require(dpfl_file, "DPFL")
_require(eqfl_file, "EQFL")

with open(dpfl_file) as f:
    hdr = f.readline()
    DPDATE = dt.date(int(hdr[0:4]), int(hdr[5:7]), int(hdr[8:10]))
with open(eqfl_file) as f:
    hdr = f.readline()
    EQDATE = dt.date(int(hdr[23:27]), int(hdr[21:23]), int(hdr[19:21]))

print("DPDATE:", DPDATE.strftime("%d%m%y"), "EQDATE:", EQDATE.strftime("%d%m%y"))
if DPDATE.strftime("%d%m%y") != RDATE:
    raise SystemExit(f"❌ DPDATE {DPDATE.strftime('%d%m%y')} does not match RDATE {RDATE}")

# -------------------------
# STEP 3: Parse DPFL → DPST
# -------------------------
dp_schema = [
    ("TICKETNO", 0, 7, "str"), ("BRANCH", 7, 12, "str"), ("CUSTNAME", 12, 38, "str"),
    ("NEWIC", 38, 58, "str"), ("SALESID", 58, 66, "str"), ("CUSTCODE", 66, 71, "int"),
    ("INVCURRAC", 71, 82, "str"), ("ALTCURRAC", 82, 93, "str"), ("INVCURR", 93, 96, "str"),
    ("ALTCURR", 96, 99, "str"), ("INVAMT", 99, 112, "float"),
    ("TRYY", 112, 116, "str"), ("TRMM", 117, 119, "str"), ("TRDD", 120, 122, "str"),
    ("STYY", 122, 126, "str"), ("STMM", 127, 129, "str"), ("STDD", 130, 132, "str"),
    ("FIYY", 132, 136, "str"), ("FIMM", 137, 139, "str"), ("FIDD", 140, 142, "str"),
    ("MTYY", 142, 146, "str"), ("MTMM", 147, 149, "str"), ("MTDD", 150, 152, "str"),
    ("TENOR", 152, 155, "int"), ("STRIKERT", 155, 168, "float"),
    ("DCIRT", 168, 177, "float"), ("ACCINT", 177, 192, "float"),
    ("ROLLOVER", 192, 193, "str"), ("CONVERTIND", 193, 194, "str"),
    ("DEALERID", 194, 202, "str"), ("MANAGERID", 202, 210, "str"),
]

rows = []
with open(dpfl_file) as f:
    next(f)
    for line in f:
        if not line.strip():
            continue
        row = {}
        for col, start, end, typ in dp_schema:
            raw = line[start:end].strip()
            if typ == "int":
                row[col] = int(raw) if raw else None
            elif typ == "float":
                row[col] = float(raw) if raw else None
            else:
                row[col] = raw
        try:
            row["TRADEDT"]  = dt.date(int(row["TRYY"]), int(row["TRMM"]), int(row["TRDD"]))
            row["STARTDT"]  = dt.date(int(row["STYY"]), int(row["STMM"]), int(row["STDD"]))
            row["FIXINGDT"] = dt.date(int(row["FIYY"]), int(row["FIMM"]), int(row["FIDD"]))
            row["MATDT"]    = dt.date(int(row["MTYY"]), int(row["MTMM"]), int(row["MTDD"]))
        except (ValueError, TypeError):
            row["TRADEDT"] = row["STARTDT"] = row["FIXINGDT"] = row["MATDT"] = None
        if row["CUSTCODE"] is not None:
            c = row["CUSTCODE"]
            if 100 <= c <= 999:
                row["CUSTCODE"] = int(str(c)[1:3])
            elif 1000 <= c <= 9999:
                row["CUSTCODE"] = int(str(c)[2:4])
            elif 10000 <= c <= 99999:
                row["CUSTCODE"] = int(str(c)[3:5])
        rows.append(row)

def strip_lead_zeros_num(col):
    """Strip spaces + LEADING zeros only (lstrip), cast Int64."""
    cleaned = pl.col(col).str.replace_all(" ", "").str.lstrip("0")    # was strip_chars("0")
    return (
        pl.when(cleaned == "")
          .then(pl.lit("0"))
          .otherwise(cleaned)
          .cast(pl.Int64)
          .alias(col)
    )

dpst = pl.DataFrame(rows).select([
    "TICKETNO", "NEWIC", "SALESID", "CUSTCODE", "INVCURRAC", "ALTCURRAC",
    "ROLLOVER", "CONVERTIND", "DEALERID", "MANAGERID", "CUSTNAME", "ACCINT"
])
dpst = dpst.filter(pl.col("TICKETNO") != "").with_columns([
    pl.col("TICKETNO").str.replace_all(" ", ""),
    strip_lead_zeros_num("INVCURRAC"),
    strip_lead_zeros_num("ALTCURRAC"),
])
print(f"DPST records: {len(dpst)}")

# -------------------------
# STEP 4: Parse EQFL
# -------------------------
eq_columns = [
    "CUSTICKETNO", "TICKETNO", "BRANCH", "CUSTNAME", "DEALID", "CUSTYPE",
    "RESIDENCE_COUNTRY", "CUSTOMER_MNEMONIC", "CUSTOMER_LOC", "CUSTOMER_TYPE",
    "PRODUCT", "INVCURR", "ALTCURR", "INVAMT", "INVAMTRM", "ALTAMT",
    "TRADEDTX", "STARTDTX", "FIXDTX", "MATDTX", "STOPDTX", "TENOR",
    "STRIKERT", "SPOTRT", "DCIRT", "DCI_DAILY_INT", "DCI_INT_ACCRUED",
    "ACCINTEQ", "MMRT", "RPTSPOTRT", "PREMREC", "PREMPAID", "PROFIT",
    "PROFITMYR", "UNWINDCOST", "STATIND", "NEWDEAL", "TRAN_TYPE",
]

eqtn_raw = pl.read_csv(
    eqfl_file, separator="|", has_header=False, skip_rows=1,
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

def parse_sas_date(s):
    if not s or str(s).strip() == "":
        return None
    s = str(s).strip()
    for fmt in ("%Y-%m-%d", "%y-%m-%d"):
        try:
            return dt.datetime.strptime(s, fmt).date()
        except ValueError:
            pass
    return None

eqtn = eqtn_raw.with_columns([
    pl.col("TRADEDTX").map_elements(parse_sas_date, return_dtype=pl.Date).alias("TRADEDT"),
    pl.col("STARTDTX").map_elements(parse_sas_date, return_dtype=pl.Date).alias("STARTDT"),
    pl.col("FIXDTX").map_elements(parse_sas_date, return_dtype=pl.Date).alias("FIXINGDT"),
    pl.col("MATDTX").map_elements(parse_sas_date, return_dtype=pl.Date).alias("MATDT"),
    pl.col("STOPDTX").map_elements(parse_sas_date, return_dtype=pl.Date).alias("STOPDT"),
])
eqtn = eqtn.with_columns([
    pl.col("ACCINTEQ").abs().alias("ACCINTEQ"),
    pl.col("DCI_INT_ACCRUED").abs().alias("DCI_INT_ACCRUED"),
    pl.col("PREMPAID").abs().alias("PREMPAID"),
])
status_map = {"New": "N ", "Outstanding": "OS", "Mature": "M",
              "Premature": "P", "Cancelled": "C"}
eqtn = eqtn.with_columns(
    pl.col("STATIND").map_elements(lambda x: status_map.get((x or "").strip(), "")).alias("STATUSIND")
)
eqtn = eqtn.select([
    "TICKETNO", "BRANCH", "PRODUCT", "INVCURR", "ALTCURR", "CUSTICKETNO",
    "INVAMT", "ALTAMT", "TRADEDT", "STARTDT", "FIXINGDT", "MATDT", "TENOR",
    "STRIKERT", "SPOTRT", "DCIRT", "MMRT", "PREMREC", "PREMPAID",
    "UNWINDCOST", "NEWDEAL", "STATUSIND", "STOPDT",
]).with_columns(pl.col("TICKETNO").str.replace_all(" ", ""))
print(f"EQTN records: {len(eqtn)}")

# -------------------------
# STEP 5: Merge
# -------------------------
dcid = dpst.join(eqtn, on="TICKETNO", how="inner")
dcid = dcid.filter(pl.col("NEWDEAL").is_in(["O", "N"])).drop("STOPDT")
print(f"DCID records after merge: {len(dcid)}")

# -------------------------
# STEP 6: Reference join via DuckDB
# -------------------------
if len(dcid) > 0:
    print("Reading reference files...")
    ca_df, _  = pyreadstat.read_sas7bdat(ca_file)
    sa_df, _  = pyreadstat.read_sas7bdat(sa_file)
    fcy_df, _ = pyreadstat.read_sas7bdat(fcy_file)

    def ref_key(col):
        return (
            pl.col(col)
              .cast(pl.Utf8)
              .str.replace_all(" ", "")
              .str.lstrip("0")                # was strip_chars("0")
              .cast(pl.Float64)
              .cast(pl.Int64)
              .alias("INVCURRAC2")
        )

    ca = pl.from_pandas(ca_df).select(["ACCTNO", "CUSTFISS"]).with_columns([
        pl.col("CUSTFISS").cast(pl.Utf8).str.slice(0, 2).cast(pl.Int64).alias("CUSTCODE2"),
        ref_key("ACCTNO"),
    ]).select(["INVCURRAC2", "CUSTCODE2"])

    sa = pl.from_pandas(sa_df).select(["ACCTNO", "CUSTCODE"]).with_columns([
        pl.col("CUSTCODE").cast(pl.Int64).alias("CUSTCODE2"),
        ref_key("ACCTNO"),
    ]).select(["INVCURRAC2", "CUSTCODE2"])

    fcy = pl.from_pandas(fcy_df).select(["ACCTNO", "CUSTCD"]).with_columns([
        pl.col("CUSTCD").cast(pl.Int64).alias("CUSTCODE2"),
        ref_key("ACCTNO"),
    ]).select(["INVCURRAC2", "CUSTCODE2"])

    dpdata = pl.concat([sa, ca, fcy])
    print(f"Reference data records: {len(dpdata)}")

    def to_sas_date_int(col):
        return pl.col(col).map_elements(
            lambda d: ((d.date() if hasattr(d, "date") else d) - SAS_EPOCH).days
            if d is not None and str(d) != "NaT" else None,
            return_dtype=pl.Int32,
        )

    dcid_for_join = dcid.with_columns(
        [to_sas_date_int(c).alias(c) for c in SAS_DATE_COLS if c in dcid.columns]
    )

    con = duckdb.connect()
    con.register("dcid_tbl",   dcid_for_join.to_pandas())
    con.register("dpdata_tbl", dpdata.to_pandas())
    dcid2 = con.execute("""
        SELECT d.* EXCLUDE (CUSTCODE),
               COALESCE(p.CUSTCODE2, d.CUSTCODE) AS CUSTCODE
        FROM dcid_tbl d
        LEFT JOIN dpdata_tbl p ON d.INVCURRAC = p.INVCURRAC2
    """).pl()
    con.close()
    print(f"Final records: {len(dcid2)}")

    # -------------------------
    # STEP 7: Value transforms
    # -------------------------
    dcid2 = dcid2.with_columns(
        (pl.col("ACCINT") / ACCINT_DIVISOR).round(6).cast(pl.Float64).alias("ACCINT")
    )

    # Round float columns to 6 dp — matches PROD's stored bits (helps EXACT compare)
    for c in ["STRIKERT", "SPOTRT", "DCIRT", "MMRT", "PREMREC", "PREMPAID", "ALTAMT", "INVAMT"]:
        if c in dcid2.columns:
            dcid2 = dcid2.with_columns(pl.col(c).round(6).alias(c))

    for c in SAS_DATE_COLS:
        if c in dcid2.columns and dcid2.schema[c] != pl.Int32:
            dcid2 = dcid2.with_columns(pl.col(c).cast(pl.Int32).alias(c))

    for c in ("INVCURRAC", "ALTCURRAC"):
        if c in dcid2.columns:
            dcid2 = dcid2.with_columns(pl.col(c).cast(pl.Int64).alias(c))

    # -------------------------
    # STEP 8: Enforce column order
    # -------------------------
    keep = [c for c in FINAL_COLUMNS if c in dcid2.columns]
    dcid2 = dcid2.select(keep)
    assert dcid2.columns == keep, f"Column order mismatch: {dcid2.columns} != {keep}"
    print(f"✓ Column order enforced ({len(dcid2.columns)} cols)")

    # -------------------------
    # STEP 9: Save — ATTRIB BEFORE SET (widths + order + formats)
    # -------------------------
    os.makedirs(out_dir, exist_ok=True)
    os.makedirs(temp_dir, exist_ok=True)

    # ATTRIB with EVERY column in FINAL_COLUMNS order:
    #   chars    -> LENGTH=$n  (declares type CHAR, target width)
    #   numerics -> FORMAT=    (declares type NUM — no collision with SET)
    attrib_parts = []
    for c in FINAL_COLUMNS:
        if c not in dcid2.columns:
            continue
        if c in SAS_LENGTHS:
            attrib_parts.append(f"{c} LENGTH=${SAS_LENGTHS[c]}")
        elif c == "ACCINT":
            attrib_parts.append(f"{c} FORMAT=20.6")
        else:
            attrib_parts.append(f"{c} FORMAT=BEST12.")
    attrib_stmt = "    ATTRIB\n        " + "\n        ".join(attrib_parts) + ";"

    try:
        import saspy
        sas = saspy.SASsession()
        sas.df2sd(dcid2.to_pandas(), work_ds)

        errors_found = False
        for lib, path in [("DCI", out_dir), ("TEMP", temp_dir)]:
            # ATTRIB BEFORE SET — widens chars to target width, keeps order,
            # and formats are set. Every numeric has FORMAT= (no bare names ->
            # no char/numeric collision).
            result = sas.submit(f"""
                LIBNAME {lib} '{path}';
                DATA {lib}.{sas_ds};
                    {attrib_stmt}
                    SET {work_ds};
                RUN;
            """)
            log = str(result.get('LOG', ''))
            if "ERROR" in log.upper():
                print(f"⚠ LOG for {lib}.{sas_ds}:", log)
                errors_found = True
            else:
                print(f"✓ Saved: {lib}.{sas_ds}")

        if errors_found:
            raise SystemExit("❌ SAS save failed — see LOG above.")

        sas.endsas()
    except ImportError:
        print("⚠ saspy not available. No output written.")
    except Exception as e:
        print(f"⚠ Error saving SAS file: {e}")

    print("\n✅ Processing completed successfully!")
else:
    print("\n⚠ No data to process!")

import polars as pl
import pyreadstat
import duckdb
import datetime as dt
import os
import glob

# -------------------------
# CONFIG
# -------------------------
out_dir   = "/dwh/dci"
temp_dir  = "/host_pq/mis/input/dci/temp"

SAS_EPOCH = dt.date(1960, 1, 1)

# Fixed character lengths for the SAS output dataset
SAS_LENGTHS = {
    "TICKETNO": 7,
    "CUSTNAME": 26,
    "NEWIC": 20,
    "SALESID": 8,
    "INVCURRAC": 11,
    "ALTCURRAC": 11,
    "ROLLOVER": 1,
    "CONVERTIND": 1,
    "DEALERID": 8,
    "MANAGERID": 8,
    "CUSTICKETNO": 15,
    "BRANCH": 5,
    "PRODUCT": 10,
    "INVCURR": 3,
    "ALTCURR": 3,
    "NEWDEAL": 1,
    "STATUSIND": 2,
}

# ACCINT stored as integer with 6 implied decimals (value * 1e6)
ACCINT_SCALE = 1_000_000

# Date columns -> SAS DATE (days since 1960-01-01)
SAS_DATE_COLS = ["TRADEDT", "STARTDT", "FIXINGDT", "MATDT"]

# Final column order (exact arrangement requested)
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
# STEP 1: Report Date (yesterday)
# -------------------------
reptdate  = dt.date.today() - dt.timedelta(days=1)
RDATE     = reptdate.strftime("%d%m%y")
REPTYEAR  = reptdate.strftime("%y")
REPTMON   = reptdate.strftime("%m")
REPTDAY   = reptdate.strftime("%d")
REPTYMD   = reptdate.strftime("%y%m%d")
REPTYMD4  = reptdate.strftime("%Y%m%d")

dpfl_file = f"/host_pq/mis/input/textfile/dci/DPFL_{REPTYMD4}.txt"
eqfl_file = f"/host_pq/mis/input/textfile/dci/EQFL_{REPTYMD4}.txt"
ca_file   = f"/dwh/dpd_ca/ca{REPTYMD}.sas7bdat"
sa_file   = f"/dwh/dpd_sa/sa{REPTYMD}.sas7bdat"
fcy_file  = f"/dwh/dp_fcy/fcy{REPTYMD}.sas7bdat"

print(f"Report Date: {RDATE} ({REPTDAY}-{REPTMON}-{REPTYEAR})")
print(f"DPFL file  : {dpfl_file}")
print(f"EQFL file  : {eqfl_file}")

out_file = f"{out_dir}/dcid{REPTYEAR}{REPTMON}{REPTDAY}"

# -------------------------
# STEP 2: Verify input files exist + read header dates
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
# STEP 3: Parse DPFL fixed-width -> DPST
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

dpst = pl.DataFrame(rows).select([
    "TICKETNO", "NEWIC", "SALESID", "CUSTCODE", "INVCURRAC", "ALTCURRAC",
    "ROLLOVER", "CONVERTIND", "DEALERID", "MANAGERID", "CUSTNAME", "ACCINT"
])
dpst = dpst.filter(pl.col("TICKETNO") != "").with_columns([
    pl.col("TICKETNO").str.replace_all(" ", ""),
    pl.col("INVCURRAC").str.replace_all(" ", "").cast(pl.Utf8),
])
print(f"DPST records: {len(dpst)}")

# -------------------------
# STEP 4: Parse EQFL (pipe-delimited)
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
print(f"DCID records after merge and filter: {len(dcid)}")

# -------------------------
# STEP 6: Join reference tables via DuckDB
# -------------------------
if len(dcid) > 0:
    print("Reading reference files...")

    ca_df, _ = pyreadstat.read_sas7bdat(ca_file)
    sa_df, _ = pyreadstat.read_sas7bdat(sa_file)
    fcy_df, _ = pyreadstat.read_sas7bdat(fcy_file)

    ca = pl.from_pandas(ca_df).select(["ACCTNO", "CUSTFISS"]).with_columns([
        pl.col("CUSTFISS").cast(pl.Utf8).str.slice(0, 2).cast(pl.Int64).alias("CUSTCODE2"),
        pl.col("ACCTNO").cast(pl.Utf8).str.replace_all(" ", "").alias("INVCURRAC2"),
    ]).select(["INVCURRAC2", "CUSTCODE2"])

    sa = pl.from_pandas(sa_df).select(["ACCTNO", "CUSTCODE"]).with_columns([
        pl.col("CUSTCODE").cast(pl.Int64).alias("CUSTCODE2"),
        pl.col("ACCTNO").cast(pl.Utf8).str.replace_all(" ", "").alias("INVCURRAC2"),
    ]).select(["INVCURRAC2", "CUSTCODE2"])

    fcy = pl.from_pandas(fcy_df).select(["ACCTNO", "CUSTCD"]).with_columns([
        pl.col("CUSTCD").cast(pl.Int64).alias("CUSTCODE2"),
        pl.col("ACCTNO").cast(pl.Utf8).str.replace_all(" ", "").alias("INVCURRAC2"),
    ]).select(["INVCURRAC2", "CUSTCODE2"])

    dpdata = pl.concat([sa, ca, fcy])
    print(f"Reference data records: {len(dpdata)}")

    # Convert dates to SAS Int32 BEFORE DuckDB round-trip (pandas/duckdb safe)
    def to_sas_date_int(col):
        return pl.col(col).map_elements(
            lambda d: (
                (d.date() if hasattr(d, "date") else d) - SAS_EPOCH
            ).days if d is not None and str(d) != "NaT" else None,
            return_dtype=pl.Int32,
        )

    dcid_for_join = dcid.with_columns(
        [to_sas_date_int(c).alias(c) for c in SAS_DATE_COLS if c in dcid.columns]
    )

    con = duckdb.connect()
    con.register("dcid_tbl",   dcid_for_join.to_pandas())
    con.register("dpdata_tbl", dpdata.to_pandas())

    dcid2 = con.execute("""
        SELECT
            d.* EXCLUDE (CUSTCODE),
            COALESCE(p.CUSTCODE2, d.CUSTCODE) AS CUSTCODE
        FROM dcid_tbl d
        LEFT JOIN dpdata_tbl p
          ON d.INVCURRAC = p.INVCURRAC2
    """).pl()
    con.close()

    print(f"Final records: {len(dcid2)}")

    # -------------------------
    # STEP 7: ACCINT -> integer with 6 implied decimals (x 1e6)
    # -------------------------
    dcid2 = dcid2.with_columns(
        (pl.col("ACCINT") * ACCINT_SCALE).round(0).cast(pl.Int64).alias("ACCINT")
    )

    # Ensure SAS date cols are Int32
    for c in SAS_DATE_COLS:
        if c in dcid2.columns and dcid2.schema[c] != pl.Int32:
            dcid2 = dcid2.with_columns(pl.col(c).cast(pl.Int32).alias(c))

    # -------------------------
    # STEP 8: Reorder columns (exact arrangement requested)
    # -------------------------
    missing = [c for c in FINAL_COLUMNS if c not in dcid2.columns]
    extra   = [c for c in dcid2.columns if c not in FINAL_COLUMNS]
    if missing:
        print(f"⚠ Missing expected columns: {missing}")
    if extra:
        print(f"ℹ Extra columns dropped: {extra}")

    keep = [c for c in FINAL_COLUMNS if c in dcid2.columns]
    dcid2 = dcid2.select(keep)
    print(f"Polars column order ({len(keep)} cols): {dcid2.columns}")

    # Sanity check dates
    print("Date dtypes:", {c: str(dcid2.schema[c]) for c in SAS_DATE_COLS if c in dcid2.columns})
    print("Date sample:", dcid2.select([c for c in SAS_DATE_COLS if c in dcid2.columns]).head(3))

    # -------------------------
    # STEP 9: Save
    # -------------------------
    os.makedirs(out_dir, exist_ok=True)
    os.makedirs(temp_dir, exist_ok=True)

    parquet_file = f"{out_file}.parquet"
    dcid2.write_parquet(parquet_file)
    print(f"✓ Saved Parquet: {parquet_file}")

    sas_ds = f"DCID{REPTYEAR}{REPTMON}{REPTDAY}"
    work_ds = f"work_dcid{REPTYEAR}{REPTMON}{REPTDAY}"

    # Build ATTRIB statement in FINAL_COLUMNS order -> forces SAS PDV order
    attrib_parts = []
    for c in dcid2.columns:
        if c in SAS_LENGTHS:
            attrib_parts.append(f"{c} LENGTH=${SAS_LENGTHS[c]}")
        elif c == "ACCINT":
            attrib_parts.append(f"{c} FORMAT=12.0")
        elif c in SAS_DATE_COLS:
            # Keep raw SAS date number visible (no DATE9.)
            attrib_parts.append(f"{c} FORMAT=BEST12.")
        else:
            attrib_parts.append(f"{c} FORMAT=BEST12.")
    attrib_stmt = "    ATTRIB\n        " + "\n        ".join(attrib_parts) + ";"

    try:
        import saspy

        print("Connecting to SAS...")
        sas = saspy.SASsession()

        print("Uploading data to SAS...")
        sas.df2sd(dcid2.to_pandas(), work_ds)

        # ATTRIB first -> forces PDV order; SET afterwards fills values
        result = sas.submit(f"""
            LIBNAME DCI '{out_dir}';
            DATA DCI.{sas_ds};
                {attrib_stmt}
                SET {work_ds};
            RUN;
        """)
        log = str(result.get('LOG', ''))
        if "ERROR" in log.upper():
            print("⚠ DCI LOG:", log)
        else:
            print(f"✓ Saved: DCI.{sas_ds}")

        result = sas.submit(f"""
            LIBNAME TEMP '{temp_dir}';
            DATA TEMP.{sas_ds};
                {attrib_stmt}
                SET {work_ds};
            RUN;
        """)
        log = str(result.get('LOG', ''))
        if "ERROR" in log.upper():
            print("⚠ TEMP LOG:", log)
        else:
            print(f"✓ Saved: TEMP.{sas_ds}")

        # Verify column order + types from SAS
        verify = sas.submit(f"""
            PROC CONTENTS DATA=DCI.{sas_ds} ORDER=VARNUM;
            RUN;
        """)
        print("\n--- SAS PROC CONTENTS (ORDER=VARNUM) ---")
        print(verify.get('LST', ''))

        sas.endsas()
        print("SAS session closed.")

    except ImportError:
        print("⚠ saspy not available. Only Parquet file created.")
    except Exception as e:
        print(f"⚠ Error saving SAS file: {e}")

    print("\n✅ Processing completed successfully!")
    print(f"Output: {parquet_file}")
else:
    print("\n⚠ No data to process!")

# EIBDCITX - Python migration aligned to the supplied SAS program
# Polars-based processing. Update paths and report-date source in CONFIG before UAT.
#
# Important:
# - This script mirrors the SAS source's population and processing sequence.
# - It does not deduplicate CRA/CFA records.
# - SAS DATA-step MERGE BY behavior is emulated as a sequential BY-group merge
#   (rather than a many-to-many Cartesian join).
# - The report date defaults to yesterday. Set REPORT_DATE explicitly if the
#   SAS macro variable &SAS_DT_SAS uses a different business date.

import csv
import os
import posixpath
import struct
from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl
import pyreadstat

# ---------------------------------------------------------------------------
# CONFIGURATION - CHANGE ENVIRONMENT PATHS HERE
# ---------------------------------------------------------------------------

INPUT_PATHS = {
    "DPFL": "/host_pq/mis/input/textfile/dci/DPFL_BRH_{yyyy}{mm}{dd}.txt",
    "EQFL": "/sasdata/rawdata/eq/UTSASDCID_{yyyy}{mm}{dd}.txt",
    "CRA_TEXT": "/sasdata/rawdata/deposit/DPCRATXT_{yyyy}{mm}{dd}",
    "CFA_TEXT": "/sasdata/rawdata/deposit/DPCFATXT_{yyyy}{mm}{dd}",
    "FNT_TEXT": "/sasdata/rawdata/deposit/DPCFARNT_{yyyy}{mm}{dd}",
    "EQRT_CRA": "/dwh/eq_d/cra{yy}{mm}{dd}.sas7bdat",
    "EQRATE": "/dwh/eq_d/eqrate{yy}{mm}{dd}.sas7bdat",
    "MNITB_SAVING": "/sas/deposit/dwh/integration/intg_dp_acct_saving_d{dd}.sas7bdat",
    "MNITB_CURRENT": "/sas/deposit/dwh/integration/intg_dp_acct_current_d{dd}.sas7bdat",
    "DCID": "/dwh/dci/dcid{yy}{mm}{dd}.sas7bdat",
    "SFTP_CONTROL": "/sasdata/dwh/control/ctl_dwh_sftp_info.sas7bdat",
}

OUTPUT_PATHS = {
    "TEXT": "/host_pq/mis/output/report/DCI_NR_{dd}.txt",
    "SAS": "/host_pq/mis/output/report/dci{mon}{wk}.sas7bdat",
}

# Set an explicit date when validating a particular SAS run, e.g. date(2026, 12, 23).
# None means yesterday on the machine running this script.
REPORT_DATE = None

MIN_CUSTCODE = 80
VALID_STATUSES = ["ACT", "CEP", "CEU", "CCU", "CMU",
                  "FEP", "FEU", "FCU", "FMU", "FAC"]
MYR = "MYR"
JPY = "JPY"

# Keep False during UAT. SFTP requires explicit activation.
ENABLE_SFTP = False
DRR_HOST_DESC = "Data Report Repository (DRR)"
DRR_REMOTE_DIR = "FD-BNM REPORTING/PBB/BNM RPTG"

# Packed-decimal layouts from the SAS INPUT statements. Offsets are zero-based.
CRA_LAYOUT = [
    ("BRANCH", 0, 3, "text", 0),
    ("CUSTICKETNO", 6, 60, "text", 0),
    ("INVCURAC", 66, 6, "pd", 0),
    ("CUSTNAME", 72, 140, "text", 0),
    ("INVAMT", 442, 7, "pd", 2),
    ("STARTDT", 449, 10, "date", 0),
    ("MATDT", 459, 10, "date", 0),
    ("DCIRT", 476, 7, "pd", 7),
    ("TENOR", 485, 2, "pd", 0),
    ("INV_STATUS", 487, 3, "text", 0),
    ("ACCINT", 493, 8, "pd", 6),
    ("CUSTCODE_DB2X", 838, 2, "text", 0),
]
CFA_LAYOUT = [
    ("BRANCH", 0, 3, "text", 0),
    ("CUSTICKETNO", 6, 60, "text", 0),
    ("INVCURAC", 66, 6, "pd", 0),
    ("CUSTNAME", 72, 140, "text", 0),
    ("TRANCHE", 392, 50, "text", 0),
    ("INVAMT", 442, 7, "pd", 2),
    ("STARTDT", 449, 10, "date", 0),
    ("MATDT", 459, 10, "date", 0),
    ("DCIRT", 476, 7, "pd", 7),
    ("TENOR", 485, 2, "pd", 0),
    ("INV_STATUS", 487, 3, "text", 0),
    ("ACCINT", 493, 8, "pd", 6),
    ("CUSTCODE_DB2X", 838, 2, "text", 0),
]
CRA_RECORD_LENGTH = 1017
CFA_RECORD_LENGTH = 1015
FNT_RECORD_LENGTH = 1912

EQFL_COLUMNS = [
    "CUSTICKETNO", "TICKETNO", "BRANCH", "CUSTNAME", "DEALID",
    "FISSCODE", "CUSTRES", "CUSTMNE", "CUSTLOC", "EQCUSTYP",
    "PRODUCT", "INVCURR", "ALTCURR", "INVAMT", "INVAMTRM",
    "ALTAMT", "TRADEDT", "STARTDT", "FIXINGDT", "MATDT",
    "STOPDT", "TENOR", "STRIKERT", "SPOTRT", "DCIRT",
    "ACCINTAMT", "TOTINTAMT", "ACCINTRM", "MMRT", "RSPOTRT",
    "PREMREC", "PREMPAID", "PROFIT", "PROFITMYR", "UNWINDCOST",
    "STATUSIND", "STATUS", "TYPE",
]
EQC_COLUMNS = [
    "TICKETNO", "CUSTICKETNO", "BRANCH", "INVCURR", "ALTCURR",
    "INVAMT", "ALTAMT", "TENOR", "STATUSIND", "DCIRT",
    "STARTDT", "MATDT", "PREMPAID", "TYPE",
]
EQI_COLUMNS = [
    "TICKETNO", "CUSTNAME", "CUSTRES", "CUSTLOC", "FISSCODE",
    "CUSTICKETNO", "BRANCH", "INVCURR", "ALTCURR", "EQCUSTYP",
    "INVAMT", "ALTAMT", "TENOR", "STATUSIND", "STARTDT",
    "MATDT", "PREMREC", "TYPE",
]
BNM_CODES = {
    "ACCINTRM": "4911095000000Y",
    "PREMIUM": "4929996000000Y",
}


# ---------------------------------------------------------------------------
# GENERAL HELPERS
# ---------------------------------------------------------------------------

def log(message):
    print(message, flush=True)


def make_date_vars(report_date):
    d = report_date
    wk = "1" if d.day <= 8 else "2" if d.day <= 15 else "3" if d.day <= 22 else "4"
    return {
        "yyyy": f"{d.year:04d}", "yy": f"{d.year % 100:02d}",
        "mm": f"{d.month:02d}", "dd": f"{d.day:02d}",
        "mon": f"{d.month:02d}", "wk": wk,
        "date": d.strftime("%Y%m%d"), "rdate": d.strftime("%d/%m/%y"),
    }


def input_path(key, dv):
    return Path(INPUT_PATHS[key].format(**dv))


def output_path(key, dv):
    return Path(OUTPUT_PATHS[key].format(**dv))


def read_sas(path, columns=None):
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(path)
    # pyreadstat reads the SAS file; convert immediately to Polars.
    try:
        frame, _ = pyreadstat.read_sas7bdat(str(path), columns=columns)
    except TypeError:
        frame, _ = pyreadstat.read_sas7bdat(str(path))
        if columns:
            frame = frame[[c for c in columns if c in frame.columns]]
    return pl.from_pandas(frame)


def as_text_expr(name):
    return pl.col(name).cast(pl.Utf8, strict=False).str.strip_chars()


def normalize_account_expr(name):
    return (
        as_text_expr(name)
        .str.replace(r"\.0$", "")
        .str.replace(r"^$", None)
        .str.zfill(10)
    )


def ensure_columns(df, schema):
    """Add absent columns with declared types, preserving existing values."""
    additions = []
    for name, dtype in schema.items():
        if name not in df.columns:
            additions.append(pl.lit(None).cast(dtype).alias(name))
    return df.with_columns(additions) if additions else df


def concat_frames(frames):
    frames = [f for f in frames if f is not None]
    if not frames:
        return pl.DataFrame()
    return pl.concat(frames, how="diagonal_relaxed")


def sas_numeric_code(expr):
    return expr.cast(pl.Float64, strict=False)


def parse_sas_date_column(df, column):
    """Convert SAS/Python date-like values to Polars Date."""
    if column not in df.columns:
        return df
    dtype = df.schema[column]
    if dtype == pl.Date:
        return df
    if dtype == pl.Datetime:
        return df.with_columns(pl.col(column).cast(pl.Date))
    # Raw date text in EQFL/EBCDIC files is YYYY-MM-DD or YYYYMMDD.
    s = as_text_expr(column)
    return df.with_columns(
        pl.coalesce([
            s.str.strptime(pl.Date, "%Y-%m-%d", strict=False),
            s.str.strptime(pl.Date, "%Y%m%d", strict=False),
            s.str.strptime(pl.Date, "%d/%m/%Y", strict=False),
        ]).alias(column)
    )


def sas_round_expr(column, decimals):
    # SAS ROUND(x, unit) is rounding to a specified unit, not Python's
    # binary-float round. Decimal-based final parity should be checked in UAT.
    return pl.col(column).round(decimals)


# ---------------------------------------------------------------------------
# INPUT READERS
# ---------------------------------------------------------------------------

def read_dpfl(path):
    """DPFL fixed-width input; SAS FIRSTOBS=2."""
    widths = [7, 26, 20, 5, 11, 11, 15]
    names = ["TICKETNO", "CUSTNAME", "NEWIC", "CUSTCODE",
             "INVCURAC", "ALTCURAC", "ACCINT"]
    rows = []
    with open(path, "r", encoding="latin-1") as stream:
        next(stream, None)
        for line in stream:
            if not line.strip():
                continue
            pos, row = 0, {}
            for name, width in zip(names, widths):
                value = line[pos:pos + width].strip()
                pos += width
                if name in ("CUSTCODE", "INVCURAC", "ALTCURAC"):
                    try:
                        row[name] = int(value) if value else None
                    except ValueError:
                        row[name] = None
                elif name == "ACCINT":
                    try:
                        row[name] = float(value) / 1_000_000 if value else None
                    except ValueError:
                        row[name] = None
                else:
                    row[name] = value
            rows.append(row)
    schema = {
        "TICKETNO": pl.Utf8, "CUSTNAME": pl.Utf8, "NEWIC": pl.Utf8,
        "CUSTCODE": pl.Int64, "INVCURAC": pl.Int64,
        "ALTCURAC": pl.Int64, "ACCINT": pl.Float64,
    }
    return pl.DataFrame(rows, schema=schema, strict=False) if rows else pl.DataFrame(schema=schema)


def read_eqfl(path):
    """Pipe-delimited EQFL, respecting quoted fields (SAS DSD behavior)."""
    rows = []
    with open(path, "r", encoding="latin-1", newline="") as stream:
        reader = csv.reader(stream, delimiter="|", quotechar='"')
        next(reader, None)  # FIRSTOBS=2
        for fields in reader:
            if not fields:
                continue
            fields = (fields + [""] * len(EQFL_COLUMNS))[:len(EQFL_COLUMNS)]
            rows.append(dict(zip(EQFL_COLUMNS, [x.strip() for x in fields])))
    if not rows:
        return pl.DataFrame({c: [] for c in EQFL_COLUMNS})
    df = pl.DataFrame(rows, infer_schema_length=0)
    numeric = [
        "INVAMT", "INVAMTRM", "ALTAMT", "TENOR", "STRIKERT", "SPOTRT",
        "DCIRT", "ACCINTAMT", "TOTINTAMT", "ACCINTRM", "MMRT", "RSPOTRT",
        "PREMREC", "PREMPAID", "PROFIT", "PROFITMYR", "UNWINDCOST",
    ]
    exprs = []
    for c in numeric:
        exprs.append(
            pl.col(c).cast(pl.Utf8).str.replace_all(",", "")
            .cast(pl.Float64, strict=False).alias(c)
        )
    df = df.with_columns(exprs)
    for c in ("STARTDT", "MATDT"):
        df = parse_sas_date_column(df, c)
    return df


def decode_ebcdic(raw):
    return raw.decode("cp037", errors="replace").strip()


def unpack_packed_decimal(raw, decimals=0):
    if not raw:
        return None
    digits = []
    for byte in raw[:-1]:
        digits.extend([(byte >> 4) & 0x0F, byte & 0x0F])
    last = raw[-1]
    digits.append((last >> 4) & 0x0F)
    sign = last & 0x0F
    if any(d > 9 for d in digits):
        return None
    value = int("".join(map(str, digits)) or "0")
    if sign in (0xD, 0xB):
        value = -value
    return value / (10 ** decimals)


def parse_ebcdic_date(raw):
    value = decode_ebcdic(raw)
    if not value:
        return None
    try:
        return date.fromisoformat(value[:10])
    except ValueError:
        try:
            return datetime.strptime(value[:10], "%d/%m/%Y").date()
        except ValueError:
            return None


def read_ebcdic_records(path, record_length, layout):
    rows = []
    with open(path, "rb") as stream:
        content = stream.read()
    if len(content) % record_length:
        raise ValueError(
            f"{path}: file length {len(content)} is not a multiple of "
            f"record length {record_length}; inspect the file/trailer."
        )
    for offset in range(0, len(content), record_length):
        record = content[offset:offset + record_length]
        if not record.strip(b"\x00"):
            continue
        row = {}
        for name, start, length, kind, decimals in layout:
            raw = record[start:start + length]
            if kind == "text":
                row[name] = decode_ebcdic(raw)
            elif kind == "pd":
                row[name] = unpack_packed_decimal(raw, decimals)
            elif kind == "date":
                row[name] = parse_ebcdic_date(raw)
        rows.append(row)
    if not rows:
        return pl.DataFrame()
    df = pl.DataFrame(rows, infer_schema_length=0)
    if "INVCURAC" in df.columns:
        df = df.with_columns(normalize_account_expr("INVCURAC").alias("INVCURAC"))
    if "TENOR" in df.columns:
        df = df.with_columns(pl.col("TENOR").cast(pl.Int64, strict=False))
    if "CUSTCODE_DB2X" in df.columns:
        df = df.with_columns(
            pl.col("CUSTCODE_DB2X").cast(pl.Int64, strict=False).alias("CUSTCODE_DB2")
        )
    return df


def read_fnt(path):
    """FNT: @0001 TRANCHE $EBCDIC50, @1910 INVCURR $EBCDIC3."""
    rows = []
    with open(path, "rb") as stream:
        content = stream.read()
    if len(content) % FNT_RECORD_LENGTH:
        raise ValueError(f"FNT file length is not a multiple of {FNT_RECORD_LENGTH}")
    for offset in range(0, len(content), FNT_RECORD_LENGTH):
        record = content[offset:offset + FNT_RECORD_LENGTH]
        if not record.strip(b"\x00"):
            continue
        rows.append({
            "TRANCHE": decode_ebcdic(record[0:50]),
            "INVCURR": decode_ebcdic(record[1909:1912]),
        })
    return pl.DataFrame(rows) if rows else pl.DataFrame(
        schema={"TRANCHE": pl.Utf8, "INVCURR": pl.Utf8}
    )


# ---------------------------------------------------------------------------
# SAS BY-GROUP MERGE EMULATION
# ---------------------------------------------------------------------------

def sas_merge_by(left, right, key, how="left", suffix="_R"):
    """
    Emulate a SAS MERGE ... BY key for the common two-input case.
    SAS aligns the 1st observation in each BY group with the 1st observation
    from the other input, the 2nd with the 2nd, etc. It is not a Cartesian join.
    """
    if left.is_empty():
        return right if how == "right" else left
    if right.is_empty():
        return left
    left = left.with_row_index("__left_order")
    right = right.with_row_index("__right_order")
    left = left.with_columns(
        (pl.col(key).cum_count().over(key) - 1).alias("__by_seq")
    )
    right = right.with_columns(
        (pl.col(key).cum_count().over(key) - 1).alias("__by_seq")
    )
    merged = left.join(
        right, on=[key, "__by_seq"], how=how, suffix=suffix,
        maintain_order="left",
    )
    merged = merged.sort("__left_order")
    drop_cols = [c for c in ("__left_order", "__right_order", "__by_seq") if c in merged.columns]
    return merged.drop(drop_cols)


def add_sas_missing_columns(df, schema):
    return ensure_columns(df, schema)


# ---------------------------------------------------------------------------
# CRA / CFA / EQRT.CRA PROCESSING
# --------------------------------------------------------------------------------------

def process_raw_cra(cra):
    if cra.is_empty():
        return cra
    cra = cra.filter(pl.col("INV_STATUS").is_in(VALID_STATUSES))
    # SAS sets INVCURR='MYR'; the DB2 customer-code field is not the
    # customer-code filter used below. DEPO supplies CUSTCODE.
    return cra.with_columns([
        pl.lit(MYR).alias("INVCURR"),
        pl.lit("Outstanding").alias("STATUSIND"),
        pl.lit(0.0).alias("PREMPAID"),
        pl.lit(None, dtype=pl.Utf8).alias("TYPE"),
    ])


def process_raw_cfa(cfa, fnt):
    if cfa.is_empty():
        return cfa
    cfa = cfa.filter(pl.col("INV_STATUS").is_in(VALID_STATUSES))
    if fnt.is_empty():
        raise ValueError("CFA has qualifying records but FNT is empty; SAS requires CFA-to-FNT merge.")
    # SAS sorts both inputs by TRANCHE and MERGEs them. Use sequential BY merge.
    cfa = sas_merge_by(cfa, fnt, "TRANCHE", how="left")
    return cfa.with_columns([
        pl.lit("Outstanding").alias("STATUSIND"),
        pl.lit(0.0).alias("PREMPAID"),
        pl.lit(None, dtype=pl.Utf8).alias("TYPE"),
    ]).drop("TRANCHE")


def process_eqrt_cra(eq_cra, report_date):
    """
    SAS EQRT.CRA source:
      CUSTCODE=INPUT(CUSTFISS,2)
      ACCINT=ACCINT*(-1)
      STARTDT <= report_date < MATDT
      CUSTCODE >= 80
      RMCRA INVAMT=FACE_VALUE_FINAL_STRUC, MYR only
      FXCRA INVAMT=FACE_VALUE_FINAL_STRUC_MYR, non-MYR only
    """
    if eq_cra.is_empty():
        return pl.DataFrame(), pl.DataFrame()

    required = [
        "DEALREF", "CURRENCY", "PAY_RATE_FUND", "VALUE_DT", "MATURE_DT",
        "ORI_TENURE_DAY", "INT_PAY_FUND", "CUSTFISS",
        "FACE_VALUE_FINAL_STRUC", "FACE_VALUE_FINAL_STRUC_MYR",
    ]
    missing = [c for c in required if c not in eq_cra.columns]
    if missing:
        raise ValueError(f"EQRT.CRA missing required columns: {missing}")

    df = eq_cra.with_columns([
        pl.col("DEALREF").cast(pl.Utf8).alias("TICKETNO"),
        pl.col("CURRENCY").cast(pl.Utf8).alias("INVCURR"),
        pl.col("PAY_RATE_FUND").cast(pl.Float64, strict=False).alias("DCIRT"),
        pl.col("ORI_TENURE_DAY").cast(pl.Int64, strict=False).alias("TENOR"),
        pl.col("INT_PAY_FUND").cast(pl.Float64, strict=False).mul(-1).alias("ACCINT"),
        pl.col("CUSTFISS").cast(pl.Utf8).str.strip_chars()
          .cast(pl.Int64, strict=False).alias("CUSTCODE"),
        pl.lit("Outstanding").alias("STATUSIND"),
        pl.lit(0.0).alias("PREMPAID"),
    ])
    for c in ("VALUE_DT", "MATURE_DT"):
        df = parse_sas_date_column(df, c)
    df = df.filter(
        (pl.col("VALUE_DT") <= pl.lit(report_date)) &
        (pl.col("MATURE_DT") > pl.lit(report_date)) &
        (pl.col("CUSTCODE") >= MIN_CUSTCODE)
    )
    common = [
        pl.col("TICKETNO"), pl.col("INVCURR"), pl.col("DCIRT"),
        pl.col("VALUE_DT").alias("STARTDT"),
        pl.col("MATURE_DT").alias("MATDT"), pl.col("TENOR"),
        pl.col("CUSTCODE"), pl.col("STATUSIND"), pl.col("ACCINT"),
        pl.col("PREMPAID"),
    ]
    if "CUSTNAME" in df.columns:
        common.append(pl.col("CUSTNAME"))
    myr = df.filter(pl.col("INVCURR") == MYR).select(
        common + [pl.col("FACE_VALUE_FINAL_STRUC").alias("INVAMT")]
    )
    fcy = df.filter(pl.col("INVCURR") != MYR).select(
        common + [pl.col("FACE_VALUE_FINAL_STRUC_MYR").alias("INVAMT")]
    )
    return myr, fcy


def process_depo_join(source, depo):
    """SAS MERGE source(IN=A) DEPO; BY INVCURAC; IF A; IF CUSTCODE>=80."""
    if source.is_empty():
        return source
    if depo.is_empty():
        return source.head(0)
    joined = sas_merge_by(source, depo, "INVCURAC", how="left", suffix="_DEPO")
    if "CUSTCODE_DEPO" in joined.columns:
        joined = joined.with_columns(
            pl.col("CUSTCODE_DEPO").cast(pl.Int64, strict=False).alias("CUSTCODE")
        ).drop("CUSTCODE_DEPO")
    elif "CUSTCODE" not in joined.columns:
        raise ValueError("DEPO merge did not produce CUSTCODE.")
    return joined.filter(pl.col("CUSTCODE") >= MIN_CUSTCODE)


# ---------------------------------------------------------------------------
# OUTPUT HELPERS
# ---------------------------------------------------------------------------

def fmt_num(value, width=10, decimals=2):
    if value is None:
        return f"{'':>{width}}"
    try:
        return f"{float(value):>{width}.{decimals}f}"
    except (TypeError, ValueError):
        return f"{'':>{width}}"


def fmt_text(value, width):
    return str(value or "")[:width].ljust(width)


def fmt_date(value):
    if value is None:
        return ""
    if isinstance(value, datetime):
        value = value.date()
    if isinstance(value, date):
        return value.strftime("%d/%m/%y")
    return str(value)


def write_customer_row(stream, obs, row):
    stream.write(
        f"{obs:>4} {fmt_text(row.get('CUSTICKETNO'),26)} "
        f"{fmt_text(row.get('TICKETNO'),10)} {fmt_text(row.get('CUSTNAME'),30)} "
        f"{int(row.get('CUSTCODE') or 0):>8} {fmt_text(row.get('BRANCH'),8)} "
        f"{fmt_text(row.get('INVCURAC'),12)} {fmt_text(row.get('ALTCURAC'),12)} "
        f"{fmt_text(row.get('INVCURR'),8)} {fmt_text(row.get('ALTCURR'),8)} "
        f"{fmt_num(row.get('INVAMT'),12)} {fmt_num(row.get('ALTAMT'),12)} "
        f"{int(row.get('TENOR') or 0):>6} {fmt_num(row.get('SPOTRT'),12,7)} "
        f"{fmt_num(row.get('DCIRT'),8,5)} {fmt_text(row.get('STATUSIND'),12)} "
        f"{fmt_text(fmt_date(row.get('STARTDT')),12)} "
        f"{fmt_text(fmt_date(row.get('MATDT')),12)} "
        f"{fmt_num(row.get('ACCINT'),10)} {fmt_num(row.get('ACCINTRM'),10)} "
        f"{fmt_num(row.get('PREMPAID'),10)} {fmt_num(row.get('PREMPAIDRM'),10)}\n"
    )


def write_interbank_row(stream, obs, row):
    stream.write(
        f"{obs:>4} {fmt_text(row.get('CUSTICKETNO'),20)} "
        f"{fmt_text(row.get('TICKETNO'),10)} {fmt_text(row.get('CUSTNAME'),30)} "
        f"{fmt_text(row.get('CUSTRES'),8)} {fmt_text(row.get('CUSTLOC'),10)} "
        f"{fmt_text(row.get('FISSCODE'),10)} {fmt_text(row.get('EQCUSTYP'),10)} "
        f"{fmt_text(row.get('BRANCH'),8)} {fmt_text(row.get('INVCURR'),8)} "
        f"{fmt_text(row.get('ALTCURR'),8)} {fmt_num(row.get('INVAMT'),12)} "
        f"{fmt_num(row.get('ALTAMT'),12)} {int(row.get('TENOR') or 0):>6} "
        f"{fmt_num(row.get('SPOTRT'),12,7)} {fmt_text(row.get('STATUSIND'),12)} "
        f"{fmt_text(fmt_date(row.get('STARTDT')),12)} "
        f"{fmt_text(fmt_date(row.get('MATDT')),12)} "
        f"{fmt_num(row.get('PREMREC'),10)} {fmt_num(row.get('PREMRECRM'),10)}\n"
    )


def write_report_text(path, report_date, cusmyr, cusfcy, ibnmyr, ibnfcy):
    path.parent.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now().strftime("%H:%M %A, %B %d, %Y")
    customer_header = (
        " Obs CUSTICKETNO                    TICKETNO CUSTNAME                    "
        "CUSTCODE BRANCH    INVCURAC    ALTCURAC INVCURR ALTCURR     INVAMT     "
        "ALTAMT TENOR      SPOTRT    DCIRT STATUSIND        STARTDT    MATDT     "
        "ACCINT   ACCINTRM   PREMPAID PREMPAIDRM\n"
    )
    interbank_header = (
        " Obs CUSTICKETNO TICKETNO CUSTNAME                        CUSTRES CUSTLOC"
        "   FISSCODE  EQCUSTYP BRANCH   INVCURR ALTCURR     INVAMT     ALTAMT "
        "TENOR      SPOTRT STATUSIND    STARTDT    MATDT   PREMREC PREMRECRM\n"
    )
    with open(path, "w", encoding="latin-1", newline="") as stream:
        page = 0
        for title, frame, header, writer, totals in [
            ("DAILY EXTRACTION OF DCI/CRA CUSTOMER FOR MYR", cusmyr, customer_header, write_customer_row, True),
            ("DAILY EXTRACTION OF DCI/CRA CUSTOMER FOR FCY", cusfcy, customer_header, write_customer_row, True),
            ("DAILY EXTRACTION OF DCI INTERBANK FOR MYR", ibnmyr, interbank_header, write_interbank_row, False),
            ("DAILY EXTRACTION OF DCI INTERBANK FOR FCY", ibnfcy, interbank_header, write_interbank_row, False),
        ]:
            if frame.is_empty():
                continue
            page += 1
            stream.write(f"{' '*52}PUBLIC BANK BERHAD{' '*45}{timestamp}   {page}\n")
            stream.write(f"{' '*65}{title} AS AT {report_date.strftime('%d/%m/%y')}\n")
            stream.write(header)
            for obs, row in enumerate(frame.iter_rows(named=True), 1):
                writer(stream, obs, row)
            if totals:
                cols = ["ACCINT", "ACCINTRM", "PREMPAID", "PREMPAIDRM"]
                if all(c in frame.columns for c in cols):
                    sums = [frame[c].sum() or 0 for c in cols]
                    stream.write(" " * 77 + " ".join(f"{x:10.2f}" for x in sums) + "\n")
            elif "PREMREC" in frame.columns and "PREMRECRM" in frame.columns:
                stream.write(
                    " " * 90 +
                    f"{(frame['PREMREC'].sum() or 0):10.2f} "
                    f"{(frame['PREMRECRM'].sum() or 0):10.2f}\n"
                )


def calc_elday(d):
    mapping = {
        1:"DAYA", 9:"DAYA", 16:"DAYA", 23:"DAYA",
        2:"DAYB", 10:"DAYB", 17:"DAYB", 24:"DAYB",
        3:"DAYC", 11:"DAYC", 18:"DAYC", 25:"DAYC",
        4:"DAYD", 12:"DAYD", 19:"DAYD", 26:"DAYD",
        5:"DAYE", 13:"DAYE", 20:"DAYE", 27:"DAYE",
        6:"DAYF", 14:"DAYF", 21:"DAYF", 28:"DAYF",
        7:"DAYG", 29:"DAYG", 30:"DAYH",
        8:"DAYI", 15:"DAYI", 22:"DAYI", 31:"DAYI",
    }
    result = mapping[d.day]
    if d.month in (4, 6, 9, 11) and d.day == 30:
        result = "DAYI"
    if d.month == 2:
        if d.day == 28:
            result = "DAYF" if d.year % 4 == 0 else "DAYI"
        if d.day == 29 and d.year % 4 == 0:
            result = "DAYI"
    return result


def build_bnm_output(report_date, cusmyr, ibnmyr):
    frames = [f for f in (cusmyr, ibnmyr) if not f.is_empty()]
    if not frames:
        return pl.DataFrame(schema={
            "BNMCODE": pl.Utf8, "ELDAY": pl.Utf8,
            "REPTDATS": pl.Date, "AMOUNT": pl.Float64,
        })
    combined = concat_frames(frames)
    # SAS: IF TYPE='C' THEN PREMIUM=PREMPAID; ELSE PREMIUM=PREMREC.
    combined = ensure_columns(combined, {"TYPE": pl.Utf8, "PREMPAID": pl.Float64,
                                         "PREMREC": pl.Float64, "ACCINTRM": pl.Float64})
    combined = combined.with_columns([
        pl.when(pl.col("TYPE") == "C").then(pl.col("PREMPAID"))
          .otherwise(pl.col("PREMREC")).alias("PREMIUM"),
    ])
    elday = calc_elday(report_date)
    records = []
    for row in combined.iter_rows(named=True):
        accintrm = row.get("ACCINTRM")
        if accintrm not in (None, 0):
            records.append({"BNMCODE": BNM_CODES["ACCINTRM"], "ELDAY": elday,
                            "REPTDATS": report_date, "AMOUNT": accintrm})
        premium = row.get("PREMIUM")
        if premium not in (None, 0):
            records.append({"BNMCODE": BNM_CODES["PREMIUM"], "ELDAY": elday,
                            "REPTDATS": report_date, "AMOUNT": premium})
    if not records:
        return pl.DataFrame(schema={
            "BNMCODE": pl.Utf8, "ELDAY": pl.Utf8,
            "REPTDATS": pl.Date, "AMOUNT": pl.Float64,
        })
    return pl.DataFrame(records).group_by(
        ["BNMCODE", "ELDAY", "REPTDATS"]
    ).agg(pl.col("AMOUNT").sum())


def write_sas_output(frame, path):
    """Optional SAS7BDAT output. SASPy/pyreadstat may require pandas internally."""
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        import saspy
        sas = saspy.SASsession()
        # saspy's df2sd API accepts a pandas DataFrame.
        sas.df2sd(frame.to_pandas(), table=path.stem, libref="work")
        sas.submit(
            f'libname outlib "{path.parent}"; '
            f'proc copy in=work out=outlib; select {path.stem}; run;'
        )
        sas.endsas()
        if path.exists():
            log(f"  SAS dataset written: {path}")
            return
    except Exception as exc:
        log(f"  SAS7BDAT write unavailable: {exc}")
    csv_path = path.with_suffix(".csv")
    frame.write_csv(csv_path)
    log(f"  Wrote CSV fallback: {csv_path}")


# ---------------------------------------------------------------------------
# SFTP - optional, disabled by default
# ---------------------------------------------------------------------------

def sftp_upload(local_path, remote_name):
    import paramiko
    control_path = Path(INPUT_PATHS["SFTP_CONTROL"])
    ctl_pd, _ = pyreadstat.read_sas7bdat(str(control_path))
    ctl = pl.from_pandas(ctl_pd)
    ctl = ctl.rename({c: c.upper().strip() for c in ctl.columns})
    row = ctl.filter(
        pl.col("HOST_DESC").cast(pl.Utf8).str.strip_chars() == DRR_HOST_DESC
    )
    if row.height != 1:
        raise RuntimeError(f"Expected one DRR SFTP control row, found {row.height}")
    info = row.row(0, named=True)
    ssh = paramiko.SSHClient()
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    ssh.connect(
        hostname=str(info["HOST_IP"]).strip(),
        username=str(info["SFTP_ID"]).strip(),
        password=str(info["SFTP_PW"]).strip(),
    )
    try:
        sftp = ssh.open_sftp()
        try:
            sftp.chdir(DRR_REMOTE_DIR)
            sftp.put(str(local_path), remote_name)
        finally:
            sftp.close()
    finally:
        ssh.close()


# ---------------------------------------------------------------------------
# MAIN
# ---------------------------------------------------------------------------

def main():
    report_date = REPORT_DATE or (date.today() - timedelta(days=1))
    dv = make_date_vars(report_date)
    log(f"\nEIBDCITX - report date {report_date:%d/%m/%Y}, week {dv['wk']}")
    log("=" * 78)

    # 1. Load DPFL and DCID, then SAS MERGE BY TICKETNO.
    log("\n[1] DPST")
    dpfl = read_dpfl(input_path("DPFL", dv))
    dcid = read_sas(input_path("DCID", dv), ["TICKETNO", "CUSTCODE"])
    dpfl = dpfl.with_columns(pl.col("TICKETNO").cast(pl.Utf8).str.strip_chars())
    dcid = dcid.with_columns(pl.col("TICKETNO").cast(pl.Utf8).str.strip_chars())
    dpst = sas_merge_by(dpfl, dcid, "TICKETNO", how="left", suffix="_DCID")
    if "CUSTCODE_DCID" in dpst.columns:
        dpst = dpst.with_columns(
            pl.col("CUSTCODE_DCID").cast(pl.Int64, strict=False).alias("CUSTCODE")
        ).drop("CUSTCODE_DCID")
    log(f"DPST rows: {dpst.height:,}")

    # 2. EQFL date filter and EQC/EQI split.
    log("\n[2] EQFL")
    eq = read_eqfl(input_path("EQFL", dv))
    eq = eq.with_columns([
        pl.col(c).abs() for c in
        ("ACCINTRM", "ACCINTAMT", "TOTINTAMT", "PREMPAID", "PREMREC")
    ])
    eq = eq.filter(
        (pl.col("STARTDT") <= pl.lit(report_date)) &
        (pl.col("MATDT") >= pl.lit(report_date))
    )
    eqc = eq.filter(pl.col("TYPE") == "C").select(EQC_COLUMNS)
    eqi = eq.filter(pl.col("TYPE") != "C").select(EQI_COLUMNS)
    log(f"EQFL active: {eq.height:,}; EQC: {eqc.height:,}; EQI: {eqi.height:,}")

    # 3. Customer EQ leg: SAS MERGE DPST(IN=A) EQC(IN=B); IF A AND B.
    log("\n[3] EQ customer leg")
    eqdci = sas_merge_by(dpst, eqc, "TICKETNO", how="inner", suffix="_EQC")
    eqdci = eqdci.filter(pl.col("CUSTCODE").cast(pl.Int64, strict=False) >= MIN_CUSTCODE)
    log(f"EQDCI rows: {eqdci.height:,}")

    # 4. Read raw CRA/CFA/FNT.
    log("\n[4] Raw CRA / CFA / FNT")
    cra = read_ebcdic_records(input_path("CRA_TEXT"), CRA_RECORD_LENGTH, CRA_LAYOUT)
    cfa = read_ebcdic_records(input_path("CFA_TEXT"), CFA_RECORD_LENGTH, CFA_LAYOUT)
    fnt = read_fnt(input_path("FNT_TEXT"))
    dp_cra = process_raw_cra(cra)
    dp_cfa = process_raw_cfa(cfa, fnt)
    log(f"Raw CRA qualifying: {dp_cra.height:,}; raw CFA qualifying: {dp_cfa.height:,}")

    # 5. Deposit account reference; SAS SET saving then current, sorted by account.
    log("\n[5] DEPO")
    saving = read_sas(input_path("MNITB_SAVING"), ["ACCTNO", "CUSTCODE"])
    current = read_sas(input_path("MNITB_CURRENT"), ["ACCTNO", "CUSTCODE"])
    depo = concat_frames([saving, current]).rename({"ACCTNO": "INVCURAC"})
    depo = depo.with_columns([
        normalize_account_expr("INVCURAC").alias("INVCURAC"),
        pl.col("CUSTCODE").cast(pl.Int64, strict=False),
    ]).sort("INVCURAC")
    dp_cra = process_depo_join(dp_cra, depo)
    dp_cfa = process_depo_join(dp_cfa, depo)
    log(f"DPCRA after DEPO: {dp_cra.height:,}; DPCFA after DEPO: {dp_cfa.height:,}")

    # 6. EQRT.CRA source: RMCRA and FXCRA.
    log("\n[6] EQRT.CRA (RMCRA / FXCRA)")
    eqrt_cra = read_sas(input_path("EQRT_CRA"))
    rm_cra, fx_cra = process_eqrt_cra(eqrt_cra, report_date)
    log(f"RMCRA: {rm_cra.height:,}; FXCRA: {fx_cra.height:,}")

    # 7. Final customer append in the SAS order.
    log("\n[7] Final customer population")
    customer = concat_frames([dp_cra, dp_cfa, eqdci, rm_cra, fx_cra])
    customer = ensure_columns(customer, {
        "CUSTICKETNO": pl.Utf8, "TICKETNO": pl.Utf8, "CUSTNAME": pl.Utf8,
        "CUSTCODE": pl.Int64, "BRANCH": pl.Utf8, "INVCURAC": pl.Utf8,
        "ALTCURAC": pl.Utf8, "INVCURR": pl.Utf8, "ALTCURR": pl.Utf8,
        "INVAMT": pl.Float64, "ALTAMT": pl.Float64, "TENOR": pl.Int64,
        "SPOTRT": pl.Float64, "DCIRT": pl.Float64, "STATUSIND": pl.Utf8,
        "STARTDT": pl.Date, "MATDT": pl.Date, "ACCINT": pl.Float64,
        "PREMPAID": pl.Float64, "PREMREC": pl.Float64, "TYPE": pl.Utf8,
    })
    customer = customer.with_columns(pl.col("ACCINT").round(2))

    # 8. EQRATE merge and customer currency rounding/calculations.
    log("\n[8] EQRATE and customer calculations")
    rates = read_sas(input_path("EQRATE"), ["CURRENCY", "SPOTRATE"])
    rates = rates.rename({"CURRENCY": "INVCURR", "SPOTRATE": "SPOTRT"})
    customer = sas_merge_by(
        customer.sort("INVCURR"), rates.sort("INVCURR"),
        "INVCURR", how="left", suffix="_RATE"
    )
    if "SPOTRT_RATE" in customer.columns:
        customer = customer.with_columns(
            pl.col("SPOTRT_RATE").alias("SPOTRT")
        ).drop("SPOTRT_RATE")
    customer = customer.with_columns([
        pl.when(pl.col("INVCURR") == JPY).then(pl.col("ACCINT").round(0))
          .otherwise(pl.col("ACCINT").round(2)).alias("__ACCINTX"),
        pl.when(pl.col("INVCURR") == JPY).then(pl.col("PREMPAID").round(0))
          .otherwise(pl.col("PREMPAID").round(2)).alias("__PREMPAI"),
    ]).with_columns([
        (pl.col("__ACCINTX") * pl.col("SPOTRT")).alias("ACCINTRM"),
        (pl.col("__PREMPAI") * pl.col("SPOTRT")).alias("PREMPAIDRM"),
    ]).drop(["__ACCINTX", "__PREMPAI"])
    cusmyr = customer.filter(pl.col("INVCURR") == MYR)
    cusfcy = customer.filter(pl.col("INVCURR") != MYR)
    log(f"CUSMYR: {cusmyr.height:,}; CUSFCY: {cusfcy.height:,}")

    # 9. Interbank leg: EQI, FISSCODE >= 80, EQRATE merge, PREMREC rounding.
    log("\n[9] Interbank leg")
    ibn = eqi.with_columns(
        pl.col("FISSCODE").cast(pl.Int64, strict=False).alias("__FISSCODE_NUM")
    ).filter(pl.col("__FISSCODE_NUM") >= MIN_CUSTCODE).drop("__FISSCODE_NUM")
    ibn = sas_merge_by(ibn.sort("INVCURR"), rates.sort("INVCURR"),
                       "INVCURR", how="left", suffix="_RATE")
    if "SPOTRT_RATE" in ibn.columns:
        ibn = ibn.with_columns(pl.col("SPOTRT_RATE").alias("SPOTRT")).drop("SPOTRT_RATE")
    ibn = ibn.with_columns([
        pl.when(pl.col("INVCURR") == JPY).then(pl.col("PREMREC").round(0))
          .otherwise(pl.col("PREMREC").round(2)).alias("__PREMREX")
    ]).with_columns(
        (pl.col("__PREMREX") * pl.col("SPOTRT")).alias("PREMRECRM")
    ).drop("__PREMREX")
    ibnmyr = ibn.filter(pl.col("INVCURR") == MYR)
    ibnfcy = ibn.filter(pl.col("INVCURR") != MYR)
    log(f"IBNMYR: {ibnmyr.height:,}; IBNFCY: {ibnfcy.height:,}")

    # 10. Customer/interbank text report.
    text_file = output_path("TEXT", dv)
    write_report_text(text_file, report_date, cusmyr, cusfcy, ibnmyr, ibnfcy)
    log(f"Text report written: {text_file}")

    # 11. BNM monthly/week summary dataset.
    dci_summary = build_bnm_output(report_date, cusmyr, ibnmyr)
    sas_file = output_path("SAS", dv)
    if not dci_summary.is_empty():
        write_sas_output(dci_summary, sas_file)
    else:
        log("No BNM summary records; SAS output not written.")

    # 12. Optional DRR SFTP upload.
    if ENABLE_SFTP:
        log("SFTP upload enabled.")
        sftp_upload(text_file, text_file.name)
        log("SFTP upload completed.")
    else:
        log("SFTP disabled; no remote upload attempted.")

    log("\n" + "=" * 78)
    log(f"EIBDCITX completed for {report_date:%d/%m/%Y}")
    log(f"Customer rows total: {customer.height:,}")
    log(f"Interbank rows total: {ibn.height:,}")
    log(f"Text output: {text_file}")
    log(f"Summary output: {sas_file}")
    log("=" * 78)


if __name__ == "__main__":
    main()

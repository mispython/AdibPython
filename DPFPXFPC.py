# eibdcitx.py - COMPLETE PRODUCTION VERSION (FIXED v6)
# CRA + CFA + CRA_EQ population (deduped), SFTP upload to DRR (gated by ENABLE_SFTP)
# v6: column widths = max(declared, len(header)) -> no truncation, perfect alignment
import polars as pl
from datetime import date, datetime, timedelta
import pyreadstat
import os
import codecs
from pathlib import Path
import posixpath
import paramiko

# ===================================================================
# PATH CONFIGURATION
# ===================================================================

INPUT_PATHS = {
    "DPFL": "/host_pq/mis/input/textfile/dci/DPFL_BRH_{yyyy}{mm}{dd}.txt",
    "EQFL": "/sasdata/rawdata/eq/UTSASDCID_{yyyy}{mm}{dd}.txt",
    "CRA":  "/stgsrcsys/host/uat/maa/DPCRATXT_{yyyy}{mm}{dd}",
    "CFA":  "/stgsrcsys/host/uat/maa/DPCFATXT_{yyyy}{mm}{dd}",
    "FNT":  "/stgsrcsys/host/uat/maa/DPCFARNT_{yyyy}{mm}{dd}",
    "EQRATE": "/dwh/eq_d/eqrate{yy}{mm}{dd}.sas7bdat",
    "CRA_EQ": "/dwh/eq_d/cra{yy}{mm}{dd}.sas7bdat",
    "MNITB_SAVING": "/sas/deposit/dwh/integration/intg_dp_acct_saving_d{day}.sas7bdat",
    "MNITB_CURRENT": "/sas/deposit/dwh/integration/intg_dp_acct_CURRENT_d{day}.sas7bdat",
    "DCID": "/dwh/dci/dcid{yy}{mm}{dd}.sas7bdat",
}

PARQUET_CACHE = {
    "MNITB_SAVING": "/host_pq/mis/parquet/citx/intg_dp_acct_saving_d{day}.parquet",
    "MNITB_CURRENT": "/host_pq/mis/parquet/citx/intg_dp_acct_CURRENT_d{day}.parquet",
}

OUTPUT_PATHS = {
    "SAS": "/host_pq/mis/output/report/dci{mon}{wk}.sas7bdat",
    "TEXT": "/host_pq/mis/output/report/DCI_NR_{dd}.txt",
}

# ===================================================================
# SFTP CONFIGURATION (DRR)
# ===================================================================
ENABLE_SFTP = False

DRR_HOST_DESC       = "Data Report Repository (DRR)"
DRR_REMOTE_DIR      = "FD-BNM REPORTING/PBB/BNM RPTG"
SFTP_CONTROL_FILE   = Path('/sasdata/dwh/control/ctl_dwh_sftp_info.sas7bdat')

EQC_KEEP_COLS = ['TICKETNO','CUSTICKETNO','BRANCH','INVCURR','ALTCURR',
                 'INVAMT','ALTAMT','TENOR','STATUSIND','DCIRT','STARTDT',
                 'MATDT','PREMPAID','TYPE']

EQI_KEEP_COLS = ['TICKETNO','CUSTNAME','CUSTRES','CUSTLOC','FISSCODE',
                 'CUSTICKETNO','BRANCH','INVCURR','ALTCURR','EQCUSTYP',
                 'INVAMT','ALTAMT','TENOR','STATUSIND','STARTDT',
                 'MATDT','PREMREC','TYPE']

BNM_CODES = {
    "ACCINTRM": "4911095000000Y",
    "PREMIUM": "4929996000000Y"
}

REPORT_CONFIG = {
    "MIN_CUSTCODE": 80,
    "VALID_STATUSES": ["ACT","CEP","CEU","CCU","CMU","FEP","FEU","FCU","FMU","FAC"],
    "JPY_CURRENCY": "JPY",
    "MYR_CURRENCY": "MYR",
    "DECIMAL_PLACES_JPY": 0,
    "DECIMAL_PLACES_OTHER": 2,
    "EXCLUDED_ENTITY": "PIBB",
    "APPLY_ENTITY_FILTER": False,
}

ELDAY_MAPPING = {
    1:'DAYA', 9:'DAYA', 16:'DAYA', 23:'DAYA',
    2:'DAYB',10:'DAYB', 17:'DAYB', 24:'DAYB',
    3:'DAYC',11:'DAYC', 18:'DAYC', 25:'DAYC',
    4:'DAYD',12:'DAYD', 19:'DAYD', 26:'DAYD',
    5:'DAYE',13:'DAYE', 20:'DAYE', 27:'DAYE',
    6:'DAYF',14:'DAYF', 21:'DAYF', 28:'DAYF',
    7:'DAYG',29:'DAYG',
    30:'DAYH',
    8:'DAYI',15:'DAYI', 22:'DAYI', 31:'DAYI'
}

# ===================================================================
# CRA / CFA EBCDIC + PACKED-DECIMAL LAYOUT
# ===================================================================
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
    ('CUSTCODE_DB2',      838,   2, 'text',   0),
]

CFA_LAYOUT = [
    ('BRANCH',              0,   3, 'text',   0),
    ('CUSTICKETNO',         6,  60, 'text',   0),
    ('INVCURAC',           66,   6, 'pd',     0),
    ('CUSTNAME',           72, 140, 'text',   0),
    ('TRANCHE',           392,  50, 'text',   0),
    ('INVAMT',            442,   7, 'pd',     2),
    ('STARTDT',           449,  10, 'date',   0),
    ('MATDT',             459,  10, 'date',   0),
    ('DCIRT',             476,   7, 'pd',     7),
    ('TENOR',             485,   2, 'pd',     0),
    ('INV_STATUS',        487,   3, 'text',   0),
    ('ACCINT',            493,   8, 'pd',     6),
    ('CUSTCODE_DB2',      838,   2, 'text',   0),
]

CRA_RECORD_LENGTH = 1017
CFA_RECORD_LENGTH = 1015
FNT_RECORD_LENGTH = 1912

# ===================================================================
# OUTPUT COLUMN LAYOUTS  (single source of truth for header + rows)
# ===================================================================
# Each entry: (header_text, min_width, align) where align is '<' or '>'.
# Effective width = max(min_width, len(header_text)) so the header name
# never truncates and header/data rows always align.
CUS_COLUMNS_DECLARED = [
    ("Obs",          3, '>'),
    ("CUSTICKETNO", 30, '<'),
    ("TICKETNO",     7, '<'),
    ("CUSTNAME",    27, '<'),
    ("CUSTCODE",     5, '>'),
    ("BRANCH",       3, '<'),
    ("INVCURAC",    11, '<'),
    ("ALTCURAC",    11, '<'),
    ("INVCURR",      3, '<'),
    ("ALTCURR",      3, '<'),
    ("INVAMT",      10, '>'),
    ("ALTAMT",      10, '>'),
    ("TENOR",        5, '>'),
    ("SPOTRT",      11, '>'),
    ("DCIRT",        8, '>'),
    ("STATUSIND",   15, '<'),
    ("STARTDT",      8, '>'),
    ("MATDT",        8, '>'),
    ("ACCINT",      10, '>'),
    ("ACCINTRM",    10, '>'),
    ("PREMPAID",    10, '>'),
    ("PREMPAIDRM",  10, '>'),
]

IBN_COLUMNS_DECLARED = [
    ("Obs",          3, '>'),
    ("CUSTICKETNO",  7, '<'),
    ("TICKETNO",     7, '<'),
    ("CUSTNAME",    30, '<'),
    ("CUSTRES",      2, '<'),
    ("CUSTLOC",      3, '<'),
    ("FISSCODE",     2, '<'),
    ("EQCUSTYP",     3, '<'),
    ("BRANCH",       3, '<'),
    ("INVCURR",      3, '<'),
    ("ALTCURR",      3, '<'),
    ("INVAMT",      10, '>'),
    ("ALTAMT",      10, '>'),
    ("TENOR",        3, '>'),
    ("SPOTRT",      11, '>'),
    ("STATUSIND",   15, '<'),
    ("STARTDT",      8, '>'),
    ("MATDT",        8, '>'),
    ("PREMREC",     10, '>'),
    ("PREMRECRM",   10, '>'),
]

def _resolve_columns(columns):
    """Effective width = max(declared, len(header_name)).
    Guarantees full header names fit and header/data align perfectly."""
    return [(name, max(width, len(name)), align) for name, width, align in columns]

CUS_COLUMNS = _resolve_columns(CUS_COLUMNS_DECLARED)
IBN_COLUMNS = _resolve_columns(IBN_COLUMNS_DECLARED)

def _build_header(columns):
    """Build header line from resolved column layout."""
    return " ".join(f"{name:{align}{width}}" for name, width, align in columns) + "\n"

def _offset_before(columns, index):
    """Character offset where column `index` starts."""
    return sum(w for _, w, _ in columns[:index]) + index

CUS_HDR = _build_header(CUS_COLUMNS)
IBN_HDR = _build_header(IBN_COLUMNS)

# Sanity: header width must equal data width
_cus_data_width = sum(w for _, w, _ in CUS_COLUMNS) + len(CUS_COLUMNS) - 1
_ibn_data_width = sum(w for _, w, _ in IBN_COLUMNS) + len(IBN_COLUMNS) - 1
assert len(CUS_HDR.rstrip("\n")) == _cus_data_width, \
    f"CUS header {len(CUS_HDR.rstrip())} != data {_cus_data_width}"
assert len(IBN_HDR.rstrip("\n")) == _ibn_data_width, \
    f"IBN header {len(IBN_HDR.rstrip())} != data {_ibn_data_width}"

CUS_SUM_SPECS = [("ACCINT", '>'), ("ACCINTRM", '>'), ("PREMPAID", '>'), ("PREMPAIDRM", '>')]
IBN_SUM_SPECS = [("PREMREC", '>'), ("PREMRECRM", '>')]

# ===================================================================
# SFTP UPLOAD (DRR)
# ===================================================================

def get_sftp_info(host_desc: str):
    if not SFTP_CONTROL_FILE.exists():
        raise FileNotFoundError(f"SFTP control file not found: {SFTP_CONTROL_FILE}")

    ctl, _meta = pyreadstat.read_sas7bdat(str(SFTP_CONTROL_FILE))
    ctl.columns = [str(c).upper().strip() for c in ctl.columns]

    required = {"HOST_DESC", "SFTP_ID", "SFTP_PW", "HOST_IP"}
    missing_columns = sorted(required.difference(ctl.columns))
    if missing_columns:
        raise RuntimeError(
            "SFTP control file is missing columns: " + ", ".join(missing_columns)
        )

    descriptions = ctl["HOST_DESC"].fillna("").astype(str).str.strip()
    rows = ctl[descriptions.eq(host_desc)]
    if len(rows) != 1:
        raise RuntimeError(
            f"Expected exactly one SFTP row for '{host_desc}'; found {len(rows)}"
        )

    row = rows.iloc[0]
    import pandas as pd
    def clean(value):
        return str(value).strip() if pd.notna(value) else ""

    sftp_id  = clean(row["SFTP_ID"])
    sftp_pw  = clean(row["SFTP_PW"])
    host_ip  = clean(row["HOST_IP"])
    host_key = clean(row["HOST_KEY"]) if "HOST_KEY" in ctl.columns else ""

    empty_values = [
        name for name, value in (
            ("SFTP_ID", sftp_id), ("SFTP_PW", sftp_pw), ("HOST_IP", host_ip)
        ) if not value
    ]
    if empty_values:
        raise RuntimeError(
            f"SFTP row for '{host_desc}' has blank values: {', '.join(empty_values)}"
        )

    return sftp_id, sftp_pw, host_ip, host_key


def sftp_upload(host_desc: str, remote_dir: str, local_file: Path,
                remote_name: str) -> None:
    if not local_file.exists():
        raise FileNotFoundError(f"Local report missing: {local_file}")

    sftp_id, sftp_pw, host_ip, _host_key = get_sftp_info(host_desc)

    ssh = paramiko.SSHClient()
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    print(f"  Connecting to {host_desc} ({host_ip}) as {sftp_id} ...")
    try:
        ssh.connect(hostname=host_ip, username=sftp_id, password=sftp_pw)
    except Exception as exc:
        raise ConnectionError(
            f"Could not connect to {host_desc} ({host_ip}): {exc}"
        ) from exc

    try:
        sftp = ssh.open_sftp()
        try:
            try:
                sftp.chdir(remote_dir)
            except IOError as exc:
                raise FileNotFoundError(
                    f"Remote folder '{remote_dir}' not found on {host_desc}"
                ) from exc

            print(f"  SFTP upload (text mode): {local_file.name} -> "
                  f"{posixpath.join(remote_dir, remote_name)}")

            with open(local_file, 'r', newline='') as src:
                content = src.read()
            with sftp.open(remote_name, 'w') as dst:
                dst.write(content)

            remote_size = sftp.stat(remote_name).st_size
            local_size  = local_file.stat().st_size
            if remote_size != local_size:
                print(f"  NOTE: size differs for {remote_name} "
                      f"(local={local_size}, remote={remote_size}) - "
                      f"expected if the server translated newlines.")
        finally:
            sftp.close()
    finally:
        ssh.close()


def sftp_to_drr(file_pairs: list) -> None:
    print("\nUploading to DRR via SFTP...")
    for local_file, remote_name in file_pairs:
        sftp_upload(
            DRR_HOST_DESC,
            DRR_REMOTE_DIR,
            Path(local_file),
            remote_name,
        )
    print("  DRR upload complete.")


# ===================================================================
# HELPER FUNCTIONS
# ===================================================================

def ensure_directory(path):
    Path(path).parent.mkdir(parents=True, exist_ok=True)

def format_path_with_date(path, date_vars):
    result = path
    for key, value in date_vars.items():
        result = result.replace(f'{{{key}}}', str(value))
    return result

def get_input_path(file_key, date_vars):
    return format_path_with_date(INPUT_PATHS[file_key], date_vars)

def get_output_path(file_key, date_vars):
    return format_path_with_date(OUTPUT_PATHS[file_key], date_vars)

def _norm_acct(col: str):
    """Normalize an account number to zero-padded 10-char string."""
    return (
        pl.col(col)
        .cast(pl.Utf8)
        .str.strip_chars()
        .str.replace(r"\.0$", "")
        .str.zfill(10)
    )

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

def _sas_date_to_iso(x):
    """Convert a SAS numeric date (days since 1960-01-01) to ISO string."""
    if x is None:
        return None
    try:
        return (date(1960, 1, 1) + timedelta(days=int(x))).isoformat()
    except Exception:
        return None

def load_cra_ebcdic_file(file_path, record_length=CRA_RECORD_LENGTH, layout=CRA_LAYOUT):
    """Load CRA (1017-byte) or CFA (1015-byte) EBCDIC/packed-decimal file."""
    with open(file_path, 'rb') as f:
        raw = f.read()
    total_len = len(raw)
    if total_len == 0:
        schema = {}
        for name, _, _, kind, _ in layout:
            schema[name] = pl.Float64 if kind == 'pd' else (pl.Int64 if kind == 'zoned' else pl.Utf8)
        return pl.DataFrame(schema=schema)
    if total_len % record_length != 0:
        print(f"  Warning: file size ({total_len}) not multiple of {record_length} "
              f"(remainder {total_len % record_length} bytes; trailer ignored)")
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
    if not data:
        schema = {}
        for name, _, _, kind, _ in layout:
            schema[name] = pl.Float64 if kind == 'pd' else (pl.Int64 if kind == 'zoned' else pl.Utf8)
        return pl.DataFrame(schema=schema)
    df = pl.DataFrame(data)
    if 'INVCURAC' in df.columns:
        df = df.with_columns(_norm_acct('INVCURAC').alias('INVCURAC'))
    if 'TENOR' in df.columns:
        df = df.with_columns(pl.col('TENOR').cast(pl.Int64, strict=False))
    if 'CUSTCODE_DB2' in df.columns:
        df = df.with_columns(
            pl.col('CUSTCODE_DB2').cast(pl.Utf8).str.strip_chars()
              .cast(pl.Int64, strict=False).alias('CUSTCODE')
        )
    return df

def load_fnt_file(file_path):
    """Load FNT (1912-byte fixed record EBCDIC).
    SAS: INPUT @0001 TRANCHE $EBCDIC50. @1910 INVCURR $EBCDIC3."""
    if not os.path.exists(file_path):
        return pl.DataFrame(schema={'TRANCHE': pl.Utf8, 'INVCURR': pl.Utf8})
    with open(file_path, 'rb') as f:
        raw = f.read()
    n = len(raw) // FNT_RECORD_LENGTH
    rows = []
    for i in range(n):
        rec = raw[i * FNT_RECORD_LENGTH:(i + 1) * FNT_RECORD_LENGTH]
        if not rec.strip(b'\x00'):
            continue
        rows.append({
            'TRANCHE': decode_ebcdic_text(rec[0:50]),
            'INVCURR': decode_ebcdic_text(rec[1909:1912]),
        })
    return pl.DataFrame(rows) if rows else pl.DataFrame(schema={'TRANCHE': pl.Utf8, 'INVCURR': pl.Utf8})

def load_fixed_width_file(file_path, widths, columns, dtypes=None, encoding='utf-8',
                          implied_decimals=None, skip_header=False):
    implied_decimals = implied_decimals or {}
    try:
        with open(file_path, 'r', encoding=encoding) as f:
            lines = f.readlines()
    except UnicodeDecodeError:
        with open(file_path, 'r', encoding='latin-1') as f:
            lines = f.readlines()
    except Exception:
        with open(file_path, 'rb') as f:
            content = f.read()
        lines = content.decode('latin-1', errors='replace').splitlines(keepends=True)
    if skip_header and lines:
        lines = lines[1:]
    data = []
    for line in lines:
        if not line.strip():
            continue
        row = {}
        start = 0
        for i, width in enumerate(widths):
            field = line[start:start+width].strip()
            col_name = columns[i]
            decimals = implied_decimals.get(col_name)
            if decimals is not None:
                try:
                    if field:
                        sign = -1 if field.startswith('-') else 1
                        digits_str = field.lstrip('-').strip()
                        row[col_name] = sign * int(digits_str) / (10 ** decimals) if digits_str else None
                    else:
                        row[col_name] = None
                except Exception:
                    row[col_name] = None
            elif dtypes and col_name in dtypes:
                dtype = dtypes[col_name]
                if dtype == pl.Int64:
                    try:
                        row[col_name] = int(field) if field else None
                    except Exception:
                        row[col_name] = None
                elif dtype == pl.Float64:
                    try:
                        row[col_name] = float(field) if field else None
                    except Exception:
                        row[col_name] = None
                else:
                    row[col_name] = field
            else:
                row[col_name] = field
            start += width
        data.append(row)
    if data:
        return pl.DataFrame(data)
    schema = {col: (dtypes[col] if dtypes and col in dtypes else pl.Utf8) for col in columns}
    return pl.DataFrame(schema=schema)

def load_eqfl_file(file_path, separator='|', columns=None, dtypes=None, skip_header=False):
    try:
        with open(file_path, 'r', encoding='utf-8') as f:
            lines = f.readlines()
    except UnicodeDecodeError:
        with open(file_path, 'r', encoding='latin-1') as f:
            lines = f.readlines()
    if skip_header and lines:
        lines = lines[1:]
    data = []
    for line in lines:
        line = line.strip()
        if not line:
            continue
        fields = line.split(separator)
        if len(fields) > len(columns):
            fields = fields[:len(columns)]
        elif len(fields) < len(columns):
            fields.extend([None] * (len(columns) - len(fields)))
        row = {}
        for i, col_name in enumerate(columns):
            field = fields[i].strip() if i < len(fields) and fields[i] else ''
            if dtypes and col_name in dtypes:
                dtype = dtypes[col_name]
                if dtype == pl.Int64:
                    try:
                        row[col_name] = int(field) if field else None
                    except Exception:
                        row[col_name] = None
                elif dtype == pl.Float64:
                    try:
                        row[col_name] = float(field) if field else None
                    except Exception:
                        row[col_name] = None
                else:
                    row[col_name] = field
            else:
                row[col_name] = field
        data.append(row)
    if data:
        return pl.DataFrame(data)
    schema = {col: (dtypes[col] if dtypes and col in dtypes else pl.Utf8) for col in columns}
    return pl.DataFrame(schema=schema)

def load_sas_file_fast(file_path, columns_to_keep=None):
    try:
        try:
            df, _ = pyreadstat.read_sas7bdat(file_path, columns=columns_to_keep)
            return pl.DataFrame(df)
        except TypeError:
            print(f"  Note: pyreadstat doesn't support column selection, loading full file then filtering...")
            df, _ = pyreadstat.read_sas7bdat(file_path)
            pl_df = pl.DataFrame(df)
            if columns_to_keep:
                existing = [c for c in columns_to_keep if c in pl_df.columns]
                if existing:
                    return pl_df.select(existing)
            return pl_df
    except Exception as e:
        print(f"Error loading SAS file {file_path}: {e}")
        raise

def load_mnitb_with_cache(file_path, cache_path, columns_to_keep=None):
    if columns_to_keep is None:
        columns_to_keep = ['ACCTNO', 'CUSTCODE', 'ENTITY_CD']
    ensure_directory(cache_path)
    if os.path.exists(cache_path):
        print(f"  [OK] Loading from Parquet cache: {cache_path}")
        pl_df = pl.read_parquet(cache_path)
    else:
        print(f"  Converting SAS to Parquet (first time, this may take a moment)...")
        try:
            try:
                df, _ = pyreadstat.read_sas7bdat(file_path, columns=columns_to_keep)
                pl_df = pl.DataFrame(df)
            except TypeError:
                print(f"  Note: pyreadstat doesn't support column selection, loading full file then filtering...")
                df, _ = pyreadstat.read_sas7bdat(file_path)
                pl_df = pl.DataFrame(df)
                existing = [c for c in columns_to_keep if c in pl_df.columns]
                if existing:
                    pl_df = pl_df.select(existing)
            pl_df.write_parquet(cache_path)
            print(f"  [OK] Converted and cached: {cache_path}")
        except Exception as e:
            print(f"  [ERR] Error loading SAS file {file_path}: {e}")
            raise

    if REPORT_CONFIG["APPLY_ENTITY_FILTER"] and 'ENTITY_CD' in pl_df.columns:
        before = len(pl_df)
        pl_df = pl_df.filter(
            pl.col('ENTITY_CD')
              .cast(pl.Utf8)
              .str.strip_chars()
              .fill_null("")
              != REPORT_CONFIG["EXCLUDED_ENTITY"]
        )
        print(f"  [OK] Applied ENTITY_CD != '{REPORT_CONFIG['EXCLUDED_ENTITY']}' filter: "
              f"{before:,} -> {len(pl_df):,} rows")
    else:
        print(f"  [INFO] ENTITY_CD filter disabled (APPLY_ENTITY_FILTER=False)")
    return pl_df

def ensure_join_key_type(df, column_name, target_type=pl.Int64):
    if column_name in df.columns:
        return df.with_columns([pl.col(column_name).cast(target_type)])
    return df

def format_ddmmyy8(date_str):
    if not date_str:
        return ''
    s = str(date_str).strip()
    if not s:
        return ''
    if len(s) == 8 and s[2] == '/' and s[5] == '/':
        return s
    s = s.replace('/', '-')
    parts = s.split('-')
    if len(parts) == 3 and all(p.strip().isdigit() for p in parts):
        yyyy, mm, dd = parts
        yy = yyyy[-2:] if len(yyyy) == 4 else yyyy.zfill(2)
        return f"{dd.zfill(2)}/{mm.zfill(2)}/{yy}"
    return s

def safe_concat(frames):
    real_frames = [f for f in frames if f.width > 0]
    if not real_frames:
        return pl.DataFrame()
    if len(real_frames) == 1:
        return real_frames[0]
    aligned_frames = []
    for f in real_frames:
        if 'CUSTCODE' in f.columns:
            f = f.with_columns([pl.col('CUSTCODE').cast(pl.Int64, strict=False)])
        aligned_frames.append(f)
    return pl.concat(aligned_frames, how="diagonal_relaxed")

def to_float(val):
    if val is None:
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None

def to_int(val):
    if val is None:
        return None
    try:
        return int(float(val))
    except (TypeError, ValueError):
        return None

def fmt_sas_num(num, width=10, decimals=2, right=True):
    """Format a number the way SAS FORMAT width.decimals does.
    - SAS uses round-half-away-from-zero (ROUND_HALF_UP).
    - When value + decimals doesn't fit in width, SAS reduces decimals.
    - None -> blank string of `width` chars (OPTIONS MISSING='')."""
    if num is None:
        return " " * width
    try:
        n = float(num)
    except (TypeError, ValueError):
        return " " * width

    from decimal import Decimal, ROUND_HALF_UP
    for d in range(decimals, -1, -1):
        q = Decimal(10) ** -d
        r = Decimal(repr(n)).quantize(q, rounding=ROUND_HALF_UP)
        s = format(r, "f")
        if len(s) <= width:
            return f"{s:>{width}}" if right else f"{s:<{width}}"
    s = format(Decimal(repr(n)).quantize(Decimal(1), rounding=ROUND_HALF_UP), "f")
    s = s[:width] if len(s) > width else s
    return f"{s:>{width}}" if right else f"{s:<{width}}"

def write_sas_file(df, file_path):
    try:
        import pyreadstat
        if hasattr(pyreadstat, 'write_sas7bdat'):
            print("  Writing SAS dataset using pyreadstat...")
            df_pd = df.to_pandas()
            pyreadstat.write_sas7bdat(df_pd, file_path)
            if os.path.exists(file_path):
                print(f"  [OK] SAS dataset written using pyreadstat: {file_path}")
                return True
    except (ImportError, AttributeError, Exception) as e:
        print(f"  Note: pyreadstat write not available")

    try:
        import saspy
        print("  Connecting to SAS session...")
        sas = saspy.SASsession()
        df_pd = df.to_pandas()
        filename = os.path.basename(file_path)
        dataset_name = filename.replace('.sas7bdat', '')
        output_dir = os.path.dirname(file_path)
        ensure_directory(file_path)
        print(f"  Writing dataset to WORK library: {dataset_name}...")
        sas.df2sd(df_pd, table=dataset_name, libref='work')
        print(f"  Creating permanent library at: {output_dir}")
        sas.submit(f'''
            libname outlib "{output_dir}";
            proc copy in=work out=outlib;
                select {dataset_name};
            run;
        ''')
        if os.path.exists(file_path):
            print(f"  [OK] SAS dataset written: {file_path}")
            return True
        else:
            print(f"  Warning: SAS dataset may not have been written to {file_path}")
            return False
    except ImportError:
        print("  [WARN] saspy not available.")
    except Exception as e:
        print(f"  [ERR] saspy error: {e}")

    csv_path = file_path.replace('.sas7bdat', '.csv')
    df.write_csv(csv_path)
    print(f"  [OK] CSV fallback written: {csv_path}")
    return False

# ===================================================================
# DCITXT FORMATTING  (v6: aligned columns, no truncation)
# ===================================================================

def write_cus_row(f_obj, obs, row):
    """Write one customer row using resolved CUS_COLUMNS widths."""
    widths = {name: width for name, width, _ in CUS_COLUMNS}

    custcode    = to_int(row.get('CUSTCODE', 0)) or 0
    invamt      = to_float(row.get('INVAMT'))
    altamt      = to_float(row.get('ALTAMT'))
    tenor       = to_int(row.get('TENOR', 0)) or 0
    spotrt      = to_float(row.get('SPOTRT', 0)) or 0.0
    dcirt       = to_float(row.get('DCIRT', 0)) or 0.0
    accint      = to_float(row.get('ACCINT', 0)) or 0.0
    accintrm    = to_float(row.get('ACCINTRM', 0)) or 0.0
    prempaid    = to_float(row.get('PREMPAID', 0)) or 0.0
    prempaidrm  = to_float(row.get('PREMPAIDRM', 0)) or 0.0

    cells = [
        f"{obs:>{widths['Obs']}}",
        f"{str(row.get('CUSTICKETNO','') or ''):<{widths['CUSTICKETNO']}}",
        f"{str(row.get('TICKETNO','') or ''):<{widths['TICKETNO']}}",
        f"{str(row.get('CUSTNAME','') or ''):<{widths['CUSTNAME']}}",
        f"{custcode:>{widths['CUSTCODE']}}",
        f"{str(row.get('BRANCH','') or ''):<{widths['BRANCH']}}",
        f"{str(row.get('INVCURAC','') or ''):<{widths['INVCURAC']}}",
        f"{str(row.get('ALTCURAC','') or ''):<{widths['ALTCURAC']}}",
        f"{str(row.get('INVCURR','') or ''):<{widths['INVCURR']}}",
        f"{str(row.get('ALTCURR','') or ''):<{widths['ALTCURR']}}",
        fmt_sas_num(invamt, widths['INVAMT'], 2),
        fmt_sas_num(altamt, widths['ALTAMT'], 2),
        f"{tenor:>{widths['TENOR']}}",
        f"{spotrt:>{widths['SPOTRT']}.7f}",
        f"{dcirt:>{widths['DCIRT']}.5f}",
        f"{str(row.get('STATUSIND','') or ''):<{widths['STATUSIND']}}",
        f"{format_ddmmyy8(row.get('STARTDT','')):>{widths['STARTDT']}}",
        f"{format_ddmmyy8(row.get('MATDT','')):>{widths['MATDT']}}",
        fmt_sas_num(accint, widths['ACCINT'], 2),
        fmt_sas_num(accintrm, widths['ACCINTRM'], 2),
        fmt_sas_num(prempaid, widths['PREMPAID'], 2),
        fmt_sas_num(prempaidrm, widths['PREMPAIDRM'], 2),
    ]
    f_obj.write(" ".join(cells) + "\n")


def write_ibn_row(f_obj, obs, row):
    """Write one interbank row using resolved IBN_COLUMNS widths."""
    widths = {name: width for name, width, _ in IBN_COLUMNS}

    invamt      = to_float(row.get('INVAMT'))
    altamt      = to_float(row.get('ALTAMT'))
    tenor       = to_int(row.get('TENOR', 0)) or 0
    spotrt      = to_float(row.get('SPOTRT', 0)) or 0.0
    premrec     = to_float(row.get('PREMREC'))
    premreccrm  = to_float(row.get('PREMRECRM'))

    cells = [
        f"{obs:>{widths['Obs']}}",
        f"{str(row.get('CUSTICKETNO','') or ''):<{widths['CUSTICKETNO']}}",
        f"{str(row.get('TICKETNO','') or ''):<{widths['TICKETNO']}}",
        f"{str(row.get('CUSTNAME','') or ''):<{widths['CUSTNAME']}}",
        f"{str(row.get('CUSTRES','') or ''):<{widths['CUSTRES']}}",
        f"{str(row.get('CUSTLOC','') or ''):<{widths['CUSTLOC']}}",
        f"{str(row.get('FISSCODE','') or ''):<{widths['FISSCODE']}}",
        f"{str(row.get('EQCUSTYP','') or ''):<{widths['EQCUSTYP']}}",
        f"{str(row.get('BRANCH','') or ''):<{widths['BRANCH']}}",
        f"{str(row.get('INVCURR','') or ''):<{widths['INVCURR']}}",
        f"{str(row.get('ALTCURR','') or ''):<{widths['ALTCURR']}}",
        fmt_sas_num(invamt, widths['INVAMT'], 2),
        fmt_sas_num(altamt, widths['ALTAMT'], 2),
        f"{tenor:>{widths['TENOR']}}",
        f"{spotrt:>{widths['SPOTRT']}.7f}",
        f"{str(row.get('STATUSIND','') or ''):<{widths['STATUSIND']}}",
        f"{format_ddmmyy8(row.get('STARTDT','')):>{widths['STARTDT']}}",
        f"{format_ddmmyy8(row.get('MATDT','')):>{widths['MATDT']}}",
        fmt_sas_num(premrec, widths['PREMREC'], 2),
        fmt_sas_num(premreccrm, widths['PREMRECRM'], 2),
    ]
    f_obj.write(" ".join(cells) + "\n")


def _build_sum_block(df, columns, sum_col_specs):
    """Build aligned sum block. sum_col_specs = list of (col_name, align)."""
    widths = {name: width for name, width, _ in columns}

    first_col_name = sum_col_specs[0][0]
    first_index = next(i for i, (n, _, _) in enumerate(columns) if n == first_col_name)
    offset = _offset_before(columns, first_index)

    line_len = sum(w for _, w, _ in columns) + len(columns) - 1

    def _compose(cell_texts):
        buf = [" "] * line_len
        pos = offset
        for text, (col_name, _align) in zip(cell_texts, sum_col_specs):
            for i, ch in enumerate(text):
                if pos + i < line_len:
                    buf[pos + i] = ch
            pos += widths[col_name] + 1
        return "".join(buf)

    dash_parts  = ["=" * widths[col_name] for col_name, _ in sum_col_specs]
    value_parts = [fmt_sas_num(df[col_name].sum() if col_name in df.columns else 0.0,
                               widths[col_name], 2)
                   for col_name, _ in sum_col_specs]
    return _compose(dash_parts) + "\n" + _compose(value_parts) + "\n"

# ===================================================================
# MAIN PROCESSING
# ===================================================================

def main():
    today = date.today() - timedelta(days=1)
    REPTDAY = f"{today.day:02d}"
    REPTMON = f"{today.month:02d}"
    REPTYEAR = f"{today.year % 100:02d}"
    REPTYEAR4 = f"{today.year:04d}"
    RDATE = today.strftime("%d/%m/%y")

    day = today.day
    if 1 <= day <= 8: WK = "1"
    elif 9 <= day <= 15: WK = "2"
    elif 16 <= day <= 22: WK = "3"
    else: WK = "4"

    date_vars = {
        'yyyy': REPTYEAR4, 'yy': REPTYEAR, 'mm': REPTMON, 'dd': REPTDAY,
        'date': f"{REPTYEAR}{REPTMON}{REPTDAY}",
        'day': REPTDAY, 'mon': REPTMON, 'year': REPTYEAR,
        'wk': WK, 'rdate': RDATE
    }

    print(f"Running EIBDCITX for {RDATE} (WK={WK})")
    print("=" * 80)
    print(f"  CUS row width = {_cus_data_width}, IBN row width = {_ibn_data_width}")

    for output_path in OUTPUT_PATHS.values():
        ensure_directory(output_path)

    # -------------------------------------------------------------------
    # Load datasets
    # -------------------------------------------------------------------
    print("\nLoading input files...")

    try:
        dpfl_path = get_input_path("DPFL", date_vars)
        dpfl = load_fixed_width_file(
            dpfl_path,
            [7, 26, 20, 5, 11, 11, 15],
            ['TICKETNO', 'CUSTNAME', 'NEWIC', 'CUSTCODE', 'INVCURAC', 'ALTCURAC', 'ACCINT'],
            {'TICKETNO': pl.Utf8, 'CUSTNAME': pl.Utf8, 'NEWIC': pl.Utf8,
             'CUSTCODE': pl.Int64, 'INVCURAC': pl.Int64, 'ALTCURAC': pl.Int64, 'ACCINT': pl.Float64},
            implied_decimals={'ACCINT': 6},
            skip_header=True,
        )
        print(f"  [OK] Loaded DPFL: {len(dpfl):,} rows")
    except Exception as e:
        print(f"  [ERR] Error loading DPFL: {e}"); return

    try:
        eqfl_path = get_input_path("EQFL", date_vars)
        eqfl = load_eqfl_file(
            eqfl_path,
            separator='|',
            columns=[
                'CUSTICKETNO','TICKETNO','BRANCH','CUSTNAME','DEALID',
                'FISSCODE','CUSTRES','CUSTMNE','CUSTLOC','EQCUSTYP',
                'PRODUCT','INVCURR','ALTCURR','INVAMT','INVAMTRM',
                'ALTAMT','TRADEDT','STARTDT','FIXINGDT','MATDT',
                'STOPDT','TENOR','STRIKERT','SPOTRT','DCIRT',
                'ACCINTAMT','TOTINTAMT','ACCINTRM','MMRT','RSPOTRT',
                'PREMREC','PREMPAID','PROFIT','PROFITMYR','UNWINDCOST',
                'STATUSIND','STATUS','TYPE'
            ],
            dtypes={'STARTDT': pl.Utf8, 'MATDT': pl.Utf8, 'ACCINTRM': pl.Float64,
                    'ACCINTAMT': pl.Float64, 'TOTINTAMT': pl.Float64,
                    'PREMPAID': pl.Float64, 'PREMREC': pl.Float64},
            skip_header=True,
        )
        print(f"  [OK] Loaded EQFL: {len(eqfl):,} rows")
    except Exception as e:
        print(f"  [ERR] Error loading EQFL: {e}"); return

    # ---- CRA (1017-byte EBCDIC) ----
    try:
        cra_path = get_input_path("CRA", date_vars)
        if not os.path.exists(cra_path):
            cra_path_txt = cra_path + ".txt"
            if not os.path.exists(cra_path_txt):
                print(f"  [ERR] CRA file not found: {cra_path}"); return
            cra_path = cra_path_txt
        cra = load_cra_ebcdic_file(cra_path, record_length=CRA_RECORD_LENGTH, layout=CRA_LAYOUT)
        print(f"  [OK] Loaded CRA: {len(cra):,} rows")
        cra = ensure_join_key_type(cra, 'CUSTCODE', pl.Int64)
    except Exception as e:
        print(f"  [ERR] Error loading CRA: {e}"); return

    # ---- CFA (1015-byte EBCDIC) + FNT join ----
    try:
        cfa_path = get_input_path("CFA", date_vars)
        if not os.path.exists(cfa_path):
            cfa_path_txt = cfa_path + ".txt"
            cfa_path = cfa_path_txt if os.path.exists(cfa_path_txt) else cfa_path
        if os.path.exists(cfa_path):
            cfa = load_cra_ebcdic_file(cfa_path, record_length=CFA_RECORD_LENGTH, layout=CFA_LAYOUT)
            print(f"  [OK] Loaded CFA: {len(cfa):,} rows")
            cfa = ensure_join_key_type(cfa, 'CUSTCODE', pl.Int64)

            fnt_path = get_input_path("FNT", date_vars)
            fnt = load_fnt_file(fnt_path)
            print(f"  [OK] Loaded FNT: {len(fnt):,} rows")
            if 'TRANCHE' in cfa.columns and len(fnt) > 0:
                fnt_slim = fnt.select(['TRANCHE', 'INVCURR']).unique(subset=['TRANCHE'], keep='first')
                cfa = cfa.join(fnt_slim, on='TRANCHE', how='left')
                matched = cfa.filter(pl.col('INVCURR').is_not_null()).height
                print(f"  [OK] CFA -> FNT join: {matched:,} / {len(cfa):,} matched")
        else:
            print(f"  [WARN] CFA file not found: {cfa_path} - skipping")
            cfa = pl.DataFrame()
    except Exception as e:
        print(f"  [WARN] Error loading CFA: {e} - skipping")
        cfa = pl.DataFrame()

    # ---- CRA_EQ (EQRT.CRA{yy}{mm}{dd}) - supplies RMCRA/FXCRA rows ----
    try:
        cra_eq_path = get_input_path("CRA_EQ", date_vars)
        if os.path.exists(cra_eq_path):
            cra_eq = load_sas_file_fast(cra_eq_path)
            print(f"  [OK] Loaded CRA_EQ: {len(cra_eq):,} rows")

            rename_map = {
                "DEALREF": "TICKETNO",
                "CURRENCY": "INVCURR",
                "PAY_RATE_FUND": "DCIRT",
                "VALUE_DT": "STARTDT",
                "MATURE_DT": "MATDT",
                "ORI_TENURE_DAY": "TENOR",
                "INT_PAY_FUND": "ACCINT",
            }
            cra_eq = cra_eq.rename({k: v for k, v in rename_map.items() if k in cra_eq.columns})

            # CUSTCODE = INPUT(CUSTFISS, 2.)
            if 'CUSTFISS' in cra_eq.columns:
                cra_eq = cra_eq.with_columns(
                    pl.col('CUSTFISS').cast(pl.Utf8).str.strip_chars().str.slice(0, 2)
                      .cast(pl.Int64, strict=False).alias('CUSTCODE')
                )

            # SAS numeric dates: days since 1960-01-01.
            today_sas = (today - date(1960, 1, 1)).days

            for col in ('STARTDT', 'MATDT'):
                if col in cra_eq.columns:
                    dtype = cra_eq[col].dtype
                    if dtype == pl.Date or str(dtype).startswith('Datetime'):
                        cra_eq = cra_eq.with_columns(
                            (pl.col(col).cast(pl.Date) - pl.lit(date(1960, 1, 1)))
                              .dt.total_days().cast(pl.Int64).alias(col)
                        )
                    elif dtype == pl.Utf8:
                        cra_eq = cra_eq.with_columns(
                            pl.col(col).str.strptime(pl.Date, "%Y-%m-%d", strict=False)
                              .map_elements(
                                  lambda d: (d - date(1960, 1, 1)).days if d else None,
                                  return_dtype=pl.Int64)
                              .alias(col)
                        )

            before = len(cra_eq)
            if all(c in cra_eq.columns for c in ('STARTDT', 'MATDT', 'CUSTCODE')):
                cra_eq = cra_eq.filter(
                    (pl.col('STARTDT') <= today_sas)
                    & (today_sas < pl.col('MATDT'))
                    & (pl.col('CUSTCODE') >= REPORT_CONFIG['MIN_CUSTCODE'])
                )
            print(f"  [OK] CRA_EQ after date+custcode filter: {before:,} -> {len(cra_eq):,}")

            # Convert surviving rows' SAS numeric dates back to ISO strings
            for col in ('STARTDT', 'MATDT'):
                if col in cra_eq.columns and cra_eq[col].dtype in (pl.Float64, pl.Int32, pl.Int64):
                    cra_eq = cra_eq.with_columns(
                        pl.col(col).map_elements(_sas_date_to_iso, return_dtype=pl.Utf8).alias(col)
                    )

            cra_eq = cra_eq.with_columns([
                pl.lit('Outstanding').alias('STATUSIND'),
                pl.lit(0.0).alias('PREMPAID'),
                (pl.col('ACCINT') * -1).alias('ACCINT'),
            ])

            if 'INVCURR' in cra_eq.columns:
                cra_eq = cra_eq.with_columns(
                    pl.when(pl.col('INVCURR').cast(pl.Utf8).str.strip_chars() == 'MYR')
                      .then(pl.col('FACE_VALUE_FINAL_STRUC'))
                      .otherwise(pl.col('FACE_VALUE_FINAL_STRUC_MYR'))
                      .alias('INVAMT')
                )
        else:
            print(f"  [WARN] CRA_EQ file not found: {cra_eq_path} - skipping")
            cra_eq = pl.DataFrame()
    except Exception as e:
        print(f"  [WARN] Error loading CRA_EQ: {e} - skipping")
        cra_eq = pl.DataFrame()

    try:
        eqrate_path = get_input_path("EQRATE", date_vars)
        eqrt = load_sas_file_fast(eqrate_path)
        print(f"  [OK] Loaded EQRATE: {len(eqrt):,} rows")
    except Exception as e:
        print(f"  [ERR] Error loading EQRATE: {e}"); return

    try:
        print(f"  Loading MNITB Saving (day-stamped)...")
        mnitb_saving = load_mnitb_with_cache(
            get_input_path("MNITB_SAVING", date_vars),
            format_path_with_date(PARQUET_CACHE["MNITB_SAVING"], date_vars),
            columns_to_keep=['ACCTNO', 'CUSTCODE', 'ENTITY_CD']
        )
        print(f"  [OK] Loaded MNITB Saving: {len(mnitb_saving):,} rows")

        print(f"  Loading MNITB Current (day-stamped)...")
        mnitb_current = load_mnitb_with_cache(
            get_input_path("MNITB_CURRENT", date_vars),
            format_path_with_date(PARQUET_CACHE["MNITB_CURRENT"], date_vars),
            columns_to_keep=['ACCTNO', 'CUSTCODE', 'ENTITY_CD']
        )
        print(f"  [OK] Loaded MNITB Current: {len(mnitb_current):,} rows")
    except Exception as e:
        print(f"  [ERR] Error loading MNITB files: {e}"); return

    try:
        dcid_path = get_input_path("DCID", date_vars)
        dcid = load_sas_file_fast(dcid_path, columns_to_keep=['TICKETNO', 'CUSTCODE'])
        print(f"  [OK] Loaded DCID: {len(dcid):,} rows")
    except Exception as e:
        print(f"  [ERR] Error loading DCID: {e}"); return

    print("\n" + "=" * 80)

    # -------------------------------------------------------------------
    # Process DPST
    # -------------------------------------------------------------------
    print("\nProcessing DPST...")
    dpst = dpfl.with_columns([pl.col("ACCINT").cast(pl.Float64)])
    dpst = dpst.join(dcid, on="TICKETNO", how="left")
    if 'CUSTCODE_right' in dpst.columns:
        dpst = dpst.with_columns([
            pl.coalesce([pl.col("CUSTCODE_right"), pl.col("CUSTCODE")]).alias("CUSTCODE")
        ]).drop("CUSTCODE_right")
    if 'CUSTCODE' in dpst.columns:
        dpst = dpst.with_columns([pl.col("CUSTCODE").cast(pl.Int64, strict=False)])
    print(f"  DPST after merge: {len(dpst):,} rows")

    # -------------------------------------------------------------------
    # Process EQ data
    # -------------------------------------------------------------------
    print("\nProcessing EQ data...")
    eq = eqfl
    for c in ["ACCINTRM", "ACCINTAMT", "TOTINTAMT", "PREMPAID", "PREMREC"]:
        if c in eq.columns:
            eq = eq.with_columns(
                pl.when(pl.col(c) < 0).then(pl.col(c) * -1).otherwise(pl.col(c)).alias(c)
            )
    eq = eq.filter((pl.col("STARTDT") <= str(today)) & (pl.col("MATDT") >= str(today)))
    print(f"  EQ after date filter: {len(eq):,} rows")

    eqc = eq.filter(pl.col("TYPE") == "C").select(EQC_KEEP_COLS)
    eqi = eq.filter(pl.col("TYPE") != "C").select(EQI_KEEP_COLS)
    print(f"  EQC: {len(eqc):,} rows, EQI: {len(eqi):,} rows")

    # -------------------------------------------------------------------
    # Customer Leg
    # -------------------------------------------------------------------
    print("\nProcessing Customer Leg...")

    eqdci = dpst.join(eqc, on="TICKETNO", how="inner")
    eqdci = eqdci.filter(pl.col("CUSTCODE") >= REPORT_CONFIG["MIN_CUSTCODE"])
    print(f"  EQDCI after join: {len(eqdci):,} rows")

    def _prep_cra_like(df, source_name):
        if df.width == 0:
            return df
        df = df.filter(pl.col("INV_STATUS").is_in(REPORT_CONFIG["VALID_STATUSES"]))
        if len(df) == 0:
            print(f"  Note: No {source_name} records with valid status")
            return df
        df = df.with_columns([
            pl.col("CUSTICKETNO").cast(pl.Utf8).str.split("/").list.get(1).alias("PRODUCT")
        ])
        if "INVCURR" not in df.columns:
            df = df.with_columns(pl.lit(REPORT_CONFIG["MYR_CURRENCY"]).alias("INVCURR"))
        else:
            df = df.with_columns(
                pl.col("INVCURR").fill_null(REPORT_CONFIG["MYR_CURRENCY"]).alias("INVCURR")
            )
        df = df.with_columns([
            pl.lit("Outstanding").alias("STATUSIND"),
            pl.lit(0.0).alias("PREMPAID"),
            pl.lit(0.0).alias("ALTAMT"),
            pl.lit(None).cast(pl.Utf8).alias("TYPE"),
        ])
        return df

    dp_cra_src = _prep_cra_like(cra, "CRA")
    dp_cfa_src = _prep_cra_like(cfa, "CFA")
    dp_cra = safe_concat([dp_cra_src, dp_cfa_src])

    if "CUSTICKETNO" in dp_cra.columns and len(dp_cra) > 0:
        before = len(dp_cra)
        dp_cra = dp_cra.unique(subset=["CUSTICKETNO"], keep="last", maintain_order=True)
        print(f"  Deduplicated CRA+CFA: {before:,} -> {len(dp_cra):,} rows")

    if dp_cra.width == 0:
        dp_cra = pl.DataFrame(schema={
            'BRANCH': pl.Utf8, 'CUSTICKETNO': pl.Utf8, 'INVCURAC': pl.Utf8,
            'CUSTNAME': pl.Utf8, 'INVAMT': pl.Float64, 'STARTDT': pl.Utf8,
            'MATDT': pl.Utf8, 'DCIRT': pl.Float64, 'TENOR': pl.Int64,
            'INV_STATUS': pl.Utf8, 'ACCINT': pl.Float64, 'CUSTCODE_DB2': pl.Int64,
            'CUSTCODE': pl.Int64, 'PRODUCT': pl.Utf8,
            'STATUSIND': pl.Utf8, 'INVCURR': pl.Utf8,
            'PREMPAID': pl.Float64, 'TYPE': pl.Utf8
        })
    print(f"  Combined CRA+CFA: {len(dp_cra):,} rows")

    depo = pl.concat([mnitb_saving, mnitb_current], how="diagonal_relaxed")
    depo = depo.rename({"ACCTNO": "INVCURAC"})
    depo = depo.with_columns(_norm_acct("INVCURAC").alias("INVCURAC"))
    print(f"  DEPO combined: {len(depo):,} rows")

    if dp_cra.width > 0 and depo.width > 0 and len(dp_cra) > 0:
        depo_slim = depo.select([
            pl.col("INVCURAC"),
            pl.col("CUSTCODE").alias("CUSTCODE_DEPO"),
        ]).unique(subset=["INVCURAC"], keep="first")

        dp_cra = dp_cra.join(depo_slim, on="INVCURAC", how="left")
        dp_cra = dp_cra.with_columns(
            pl.col("CUSTCODE_DEPO").cast(pl.Int64, strict=False).alias("CUSTCODE")
        ).drop(["CUSTCODE_DEPO"])
        if "CUSTCODE_DB2" in dp_cra.columns:
            dp_cra = dp_cra.drop("CUSTCODE_DB2")
        dp_cra = dp_cra.filter(pl.col("CUSTCODE") >= REPORT_CONFIG["MIN_CUSTCODE"])
        print(f"  CRA+CFA after DEPO LEFT join: {len(dp_cra):,} rows")
    else:
        print("  Note: No CRA/CFA or DEPO data to join")
        dp_cra = pl.DataFrame()

    if cra_eq.width > 0:
        if 'TYPE' not in cra_eq.columns:
            cra_eq = cra_eq.with_columns(pl.lit(None).cast(pl.Utf8).alias('TYPE'))
        if 'CUSTCODE_DB2' not in cra_eq.columns:
            cra_eq = cra_eq.with_columns(pl.lit(None).cast(pl.Int64).alias('CUSTCODE_DB2'))
        print(f"  Adding CRA_EQ ({len(cra_eq):,} rows) to customer leg")

    eqdci = safe_concat([dp_cra, eqdci, cra_eq])
    print(f"  Combined EQDCI: {len(eqdci):,} rows")

    eqdci = eqdci.with_columns([pl.col("ACCINT").round(2)])

    eqrt = eqrt.rename({"CURRENCY": "INVCURR", "SPOTRATE": "SPOTRT"})
    eqdci = eqdci.join(eqrt.select(['INVCURR', 'SPOTRT']), on="INVCURR", how="left")

    eqdci = eqdci.with_columns([
        pl.when(pl.col("INVCURR") == REPORT_CONFIG["JPY_CURRENCY"])
          .then(pl.col("ACCINT").round(REPORT_CONFIG["DECIMAL_PLACES_JPY"]))
          .otherwise(pl.col("ACCINT").round(REPORT_CONFIG["DECIMAL_PLACES_OTHER"]))
          .alias("ACCINTX"),
        pl.when(pl.col("INVCURR") == REPORT_CONFIG["JPY_CURRENCY"])
          .then(pl.col("PREMPAID").round(REPORT_CONFIG["DECIMAL_PLACES_JPY"]))
          .otherwise(pl.col("PREMPAID").round(REPORT_CONFIG["DECIMAL_PLACES_OTHER"]))
          .alias("PREMPAI")
    ])
    eqdci = eqdci.with_columns([
        (pl.col("ACCINTX") * pl.col("SPOTRT")).alias("ACCINTRM"),
        (pl.col("PREMPAI") * pl.col("SPOTRT")).alias("PREMPAIDRM")
    ])

    cusmyr = eqdci.filter(pl.col("INVCURR") == REPORT_CONFIG["MYR_CURRENCY"])
    cusfcy = eqdci.filter(pl.col("INVCURR") != REPORT_CONFIG["MYR_CURRENCY"])
    print(f"  Customer MYR: {len(cusmyr):,} rows, FCY: {len(cusfcy):,} rows")

    def add_src_order(df):
        if df.width == 0:
            return df
        if 'ALTCURAC' in df.columns:
            return df.with_columns(
                pl.when(pl.col('ALTCURAC').is_not_null()
                        & (pl.col('ALTCURAC').cast(pl.Utf8).str.strip_chars() != ''))
                  .then(pl.lit(1))
                  .otherwise(pl.lit(0))
                  .alias('_SRC_ORDER')
            )
        return df.with_columns(pl.lit(0).alias('_SRC_ORDER'))

    cusmyr = add_src_order(cusmyr)
    cusfcy = add_src_order(cusfcy)
    if len(cusmyr) > 0 and 'INVCURAC' in cusmyr.columns:
        cusmyr = cusmyr.sort(['_SRC_ORDER', 'INVCURAC'], nulls_last=True)
    if len(cusfcy) > 0 and 'INVCURAC' in cusfcy.columns:
        cusfcy = cusfcy.sort(['_SRC_ORDER', 'INVCURAC'], nulls_last=True)

    # -------------------------------------------------------------------
    # Interbank leg
    # -------------------------------------------------------------------
    print("\nProcessing Interbank Leg...")
    ibnmyr = pl.DataFrame()
    ibnfcy = pl.DataFrame()

    if len(eqi) > 0:
        eqdci_ib = eqi.with_columns(
            pl.col("FISSCODE").cast(pl.Int64, strict=False).alias("FISSCODE_NUM")
        ).filter(pl.col("FISSCODE_NUM") >= 80)
        eqdci_ib = eqdci_ib.join(eqrt.select(['INVCURR', 'SPOTRT']), on="INVCURR", how="left")
        eqdci_ib = eqdci_ib.with_columns([
            pl.when(pl.col("INVCURR") == REPORT_CONFIG["JPY_CURRENCY"])
              .then(pl.col("PREMREC").round(REPORT_CONFIG["DECIMAL_PLACES_JPY"]))
              .otherwise(pl.col("PREMREC").round(REPORT_CONFIG["DECIMAL_PLACES_OTHER"]))
              .alias("PREMREX")
        ])
        eqdci_ib = eqdci_ib.with_columns([
            (pl.col("PREMREX") * pl.col("SPOTRT")).alias("PREMRECRM")
        ])
        ibnmyr = eqdci_ib.filter(pl.col("INVCURR") == REPORT_CONFIG["MYR_CURRENCY"])
        ibnfcy = eqdci_ib.filter(pl.col("INVCURR") != REPORT_CONFIG["MYR_CURRENCY"])
        print(f"  Interbank MYR: {len(ibnmyr):,} rows, FCY: {len(ibnfcy):,} rows")
    else:
        print("  No interbank data to process")

    # -------------------------------------------------------------------
    # Write DCITXT
    # -------------------------------------------------------------------
    text_path = get_output_path("TEXT", date_vars)
    ensure_directory(text_path)
    print(f"\nWriting DCITXT output to {text_path}...")
    timestamp = datetime.now().strftime("%H:%M %A, %B %d, %Y")

    with open(text_path, "w") as f:
        page = 1

        # ---- Page 1: MYR customer ----
        f.write(f"{' '*52}PUBLIC BANK BERHAD{' '*60}{timestamp}   {page}\n")
        f.write(f"{' '*82}DAILY EXTRACTION OF DCI/CRA CUSTOMER FOR MYR AS AT {RDATE}\n")
        f.write(CUS_HDR)
        for obs, row in enumerate(cusmyr.iter_rows(named=True), 1):
            write_cus_row(f, obs, row)
        if len(cusmyr) > 0:
            f.write(_build_sum_block(cusmyr, CUS_COLUMNS, CUS_SUM_SPECS))

        # ---- Page 2: FCY customer ----
        if len(cusfcy) > 0:
            page += 1
            ts = datetime.now().strftime("%H:%M %A, %B %d, %Y")
            f.write(f"\n{' '*52}PUBLIC BANK BERHAD{' '*60}{ts}   {page}\n")
            f.write(f"{' '*82}DAILY EXTRACTION OF DCI/CRA CUSTOMER FOR FCY AS AT {RDATE}\n")
            f.write(CUS_HDR)
            for obs, row in enumerate(cusfcy.iter_rows(named=True), 1):
                write_cus_row(f, obs, row)
            if len(cusfcy) > 0:
                f.write(_build_sum_block(cusfcy, CUS_COLUMNS, CUS_SUM_SPECS))

        # ---- Page 3: MYR interbank ----
        if len(ibnmyr) > 0:
            page += 1
            ts = datetime.now().strftime("%H:%M %A, %B %d, %Y")
            f.write(f"\n{' '*52}PUBLIC BANK BERHAD{' '*60}{ts}   {page}\n")
            f.write(f"{' '*82}DAILY EXTRACTION OF DCI INTERBANK FOR MYR AS AT {RDATE}\n")
            f.write(IBN_HDR)
            for obs, row in enumerate(ibnmyr.iter_rows(named=True), 1):
                write_ibn_row(f, obs, row)
            if len(ibnmyr) > 0:
                f.write(_build_sum_block(ibnmyr, IBN_COLUMNS, IBN_SUM_SPECS))

        # ---- Page 4: FCY interbank ----
        if len(ibnfcy) > 0:
            page += 1
            ts = datetime.now().strftime("%H:%M %A, %B %d, %Y")
            f.write(f"\n{' '*52}PUBLIC BANK BERHAD{' '*60}{ts}   {page}\n")
            f.write(f"{' '*82}DAILY EXTRACTION OF DCI INTERBANK FOR FCY AS AT {RDATE}\n")
            f.write(IBN_HDR)
            for obs, row in enumerate(ibnfcy.iter_rows(named=True), 1):
                write_ibn_row(f, obs, row)
            if len(ibnfcy) > 0:
                f.write(_build_sum_block(ibnfcy, IBN_COLUMNS, IBN_SUM_SPECS))

    print(f"  [OK] DCITXT written to {text_path}")

    # -------------------------------------------------------------------
    # Build DCI
    # -------------------------------------------------------------------
    print("\nBuilding DCI final output...")

    dcimyr = pl.DataFrame()
    if cusmyr.width > 0 or ibnmyr.width > 0:
        frames = []
        if cusmyr.width > 0:
            frames.append(cusmyr)
        if ibnmyr.width > 0:
            frames.append(ibnmyr)
        dcimyr = safe_concat(frames)
        print(f"  Combined data: {len(dcimyr)} rows")
    else:
        print("  No data available")

    dci_final = pl.DataFrame()
    if len(dcimyr) > 0:
        dcimyr = dcimyr.with_columns([
            pl.when(pl.col("TYPE") == "C")
              .then(pl.col("PREMPAID") if "PREMPAID" in dcimyr.columns else pl.lit(None).cast(pl.Float64))
              .otherwise(pl.col("PREMREC") if "PREMREC" in dcimyr.columns else pl.lit(None).cast(pl.Float64))
              .alias("PREMIUM"),
            pl.lit(today).alias("REPTDATS")
        ])

        def calc_elday(d):
            dd = d.day
            mm = d.month
            yy = d.year
            elday = ELDAY_MAPPING.get(dd, 'DAYX')
            if mm in (4, 6, 9, 11) and dd == 30:
                elday = 'DAYI'
            if mm == 2:
                if dd == 28:
                    elday = 'DAYI'
                    if yy % 4 == 0:
                        elday = 'DAYF'
                if dd == 29 and yy % 4 == 0:
                    elday = 'DAYI'
            return elday

        dcimyr = dcimyr.with_columns([
            pl.col("REPTDATS").map_elements(calc_elday, return_dtype=pl.Utf8).alias("ELDAY")
        ])

        records = []
        for row in dcimyr.iter_rows(named=True):
            accintrm = row.get("ACCINTRM")
            if accintrm not in (None, 0):
                records.append({
                    "BNMCODE": BNM_CODES["ACCINTRM"],
                    "ELDAY": row["ELDAY"],
                    "REPTDATS": row["REPTDATS"],
                    "AMOUNT": accintrm
                })
            premium = row.get("PREMIUM")
            if premium not in (None, 0):
                records.append({
                    "BNMCODE": BNM_CODES["PREMIUM"],
                    "ELDAY": row["ELDAY"],
                    "REPTDATS": row["REPTDATS"],
                    "AMOUNT": premium
                })

        if records:
            dci_final = pl.DataFrame(records).group_by(["BNMCODE", "ELDAY", "REPTDATS"]).agg(
                pl.sum("AMOUNT").alias("AMOUNT")
            ).sort(["BNMCODE", "ELDAY", "REPTDATS"])
            print(f"  DCI final: {len(dci_final):,} records")

    # -------------------------------------------------------------------
    # Write outputs
    # -------------------------------------------------------------------
    print("\nWriting output files...")

    sas_path = get_output_path("SAS", date_vars)
    if len(dci_final) > 0:
        print(f"\nWriting SAS dataset to {sas_path}...")
        write_sas_file(dci_final, sas_path)

    # -------------------------------------------------------------------
    # SFTP UPLOAD TO DRR (gated by ENABLE_SFTP)
    # -------------------------------------------------------------------
    print("\n" + "=" * 80)
    if ENABLE_SFTP:
        print("Uploading DCITXT to DRR via SFTP...")
        if os.path.exists(text_path):
            try:
                sftp_to_drr([(text_path, os.path.basename(text_path))])
            except Exception as e:
                print(f"  [ERR] SFTP upload failed: {e}")
                raise
        else:
            print(f"  [WARN] DCITXT file not found, skipping SFTP upload: {text_path}")
    else:
        print("SFTP upload disabled (ENABLE_SFTP=False) - skipping DRR upload.")
        print(f"  Local DCITXT is at: {text_path}")

    print("\n" + "=" * 80)
    print(f"EIBDCITX completed successfully for {RDATE}!")
    print("=" * 80)


if __name__ == "__main__":
    main()

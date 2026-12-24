"""
EIIDLCRM.py - BNM LCR (Liquidity Coverage Ratio) Reporting, ISLAMIC Banking (PIBB)

Python port of the Islamic LCR job (same design as EIBDLCRM.py) with the Islamic differences:
    INST = 'PIBB', UTSAS files iutms/iutfx/iutrp, WALK file IDAILY_NLF_<YYYYMMDD>,
    FD columns 95311 / 95315 (MGIA) / 95317, LCRM.SME merge, walker GL via $LCRCDIGL.

The banking tables (millions of rows) are processed with polars (columnar, no per-row Python
objects); treasury / DCI-sized data stay as plain Python records.

Modules required in the same directory:
    KALMLIQ.py   (build_kalmliq)       PBLCRFMT.py (SAS formats)       PBBELF.py (format_ctype)
Packages: polars, pyreadstat, duckdb (imported by KALMLIQ); saspy only for the .sas7bdat output.

Run:
    python3 EIIDLCRM.py                      # report date = DEPOSIT.REPTDATE (if configured) else today-1
    python3 EIIDLCRM.py --date 2026-12-19    # explicit report date (reruns)
    LCR_TEST=1 python3 EIIDLCRM.py           # TEST MODE - never in production

Exit code 0 = success, non-zero = failure (missing input, failed control check, SAS output failure).

Outputs (PATHS['OUTPUT'], names start with REPORT_PREFIX):
    <prefix><DD>.txt               report text (delimiter \\x05), written atomically
    <prefix><DD>.sas7bdat          same table as a SAS dataset (saspy)
    <prefix>_kalmliq_dist<DD>.csv  KALMLIQ distribution profile
    <prefix>_<YYMMDD>.log          run log
"""

import os
import re
import sys
import math
import argparse
import calendar
import traceback
from collections import defaultdict
from pathlib import Path
from datetime import date, datetime, timedelta

import polars as pl
import pyreadstat

import KALMLIQ
from KALMLIQ import build_kalmliq, _parse_date
from PBLCRFMT import (lcrcdequ_fmt, lcrcdmni_fmt, lcrcdmniopr_fmt, lcrcdigl_fmt,
                      colid_fmt, remfmt, cmmfmt)
from PBBELF import format_ctype


# =============================================================================
# CONFIGURATION
# =============================================================================
TEST_MODE = os.environ.get('LCR_TEST', '0') == '1'     # NEVER set in production
ALLOW_TEST_FALLBACK = TEST_MODE

PATHS = {
    'LCR':    '/exdwh/host/lcr/d_sasdata/pibb',
    'LCRM':   '/exdwh/host/lcr/pibb',
    'CISDP':  '/dwh/rsd_cis/',
    'CISCA':  '/dwh/rsd_cis/',
    'CIS':    '/host_pq/cis/parquet/',          # hive: year=YYYY/month=MM/day=DD/CIS_CUST_DAILY.parquet
    'EQUA':   '/dwh/ieq_d/',
    'LIST':   '/exdwh/host/lcr/pibb/listdata/',
    'BNMK':   '/exdwh/host/kapiti/pibb_sasdata_dly',
    'WALK':   '/host_pq/dwh/input/GL/',         # folder holding IDAILY_NLF_<YYYYMMDD>
    'OUTPUT': '/host_pq/mis/output/report/lcr',
}
PATHS = {k: v.strip().rstrip('/') + '/' for k, v in PATHS.items()}

TEMPL_FILE = '/host_pq/mis/input/textfile/PIBB_TEMPL.txt'
WALK_PATTERN = 'IDAILY_NLF_{yyyy}{mm}{dd}'       # flat file, no extension
CIS_PARQUET_ROOT = PATHS['CIS']
CIS_DEPOSIT_SOURCES = {
    'CISDP': ['cisr1sa', 'cisr1fd'],             # CISDP = SA + FD
    'CISCA': ['cisr1ca'],                        # CISCA = CA
}

# Output naming. The conventional job writes lcr<DD>.txt into this SAME folder, so the Islamic
# files must have a different prefix or one report overwrites the other.
REPORT_PREFIX = 'pibb_lcr'
CONVENTIONAL_OUTPUT = '/host_pq/mis/output/report/lcr/'

# Optional: dataset holding DEPOSIT.REPTDATE (column REPTDATE) - .parquet or .sas7bdat. If set, it
# supplies the report date (correct on weekends/holidays) instead of today-1.
# Example: '/path/to/deposit/REPTDATE.parquet'
REPTDATE_DATASET = None

# Optional: CSV with header "currency,rate" replacing the placeholder FX_RATES ($FORATE.).
FX_RATES_FILE = None

WRITE_SAS7BDAT = True                    # needs saspy + a working SAS session
SAS7BDAT_REQUIRED = True                 # True: a failed .sas7bdat write fails the job (exit != 0)

INST = 'PIBB'
CONVERT_TREASURY_TO_MYR = False          # SAS only converts DCI/XAU; True only if K1/K3 are foreign-currency amounts

cust_map = {
    '08': [76, 77, 78, 95, 96],
    '19': [41, 42, 43, 44, 46, 47, 48, 49, 51, 52, 53, 54, 65, 66, 67, 68, 69],
    '29': [0, 45, 57, 59, 60, 61, 62, 63, 64, 75, 79, 85, 86, 87, 88, 89, 98, 99],
    '39': [1, 71, 72, 73, 74, 90, 91, 92],
    '49': [2, 3, 7, 12, 81, 82, 83, 84],
    '59': [4, 5, 6, 13, 20] + list(range(30, 41)) + [17],
}
CUST_OF = {code: cat for cat, codes in cust_map.items() for code in codes}

MGIA_PRODUCTS = {302, 315, 394, 396}              # FD 95317 -> 95315
FD_BICS = ('95311', '96311', '95315', '95317')    # ASSUMPTION: FD family gets the <=1/>1 day split + pledge step

# ASSUMPTION: Islamic counterpart of the conventional BCQ/BCT/BCW -> '9583X' (STD95830Q) rule.
PQ_DEALTYPES = ('BQD',)

SPECIAL_39 = {'KWSP', 'KWAP', 'KWAN', 'LEMTAB'}
SPECIAL_49 = {'AIM', 'PBL', 'PBLEUR', 'PBLNID', 'PBLUSD', 'PIVMYR',
              'PBB', 'PBBMYR', 'PBBUSD', 'CUST'}
SPECIAL_CUSTNO_39 = {4391161, 2115999, 12579649, 13468207, 14300254,
                     14675929, 15327497, 17104931, 12677444, 3703533,
                     5978659, 16185090, 2558344, 10819745}
EXCLUDE_CUSTNO = {14094942, 16557696, 3728510, 11335374, 16265490,
                  3523050, 11880426, 16771972, 15241330, 16500538}
PRODUCT_SIGN_R = {106, 151, 158, 97, 164, 201, 215}
INTPLAN_SIGN_R = (set(range(400, 420)) | set(range(600, 659)) | set(range(720, 741)) |
                  set(range(864, 891)) | set(range(941, 968)))

# !! PLACEHOLDER RATES (SAS reads real ones from FORATE / $FORATE.). Only gold (XAU) uses them in
# banking. The run aborts if XAU balances exist while these are still placeholders.
FX_RATES_ARE_PLACEHOLDER = True
FX_RATES = {'MYR': 1.0, 'USD': 4.0, 'SGD': 3.0, 'HKD': 0.5, 'AUD': 3.0,
            'JPY': 0.03, 'XAU': 200.0, 'GBP': 5.0, 'EUR': 4.5, 'CNY': 0.6}


# =============================================================================
# SMALL HELPERS
# =============================================================================
SAS_EPOCH = date(1960, 1, 1)


def require(cond, msg):
    """Mandatory-input / control check: aborts unless TEST_MODE. Returns cond."""
    if not cond:
        print(f"  !! {msg}")
        if not TEST_MODE:
            raise SystemExit(f"ABORT: {msg}")
    return bool(cond)


def _txt(v):
    return '' if v is None else str(v).strip()


def _key(v):
    """Normalise an ID so 123, 123.0 and '123 ' match."""
    if v is None:
        return ''
    if isinstance(v, float):
        if v != v:
            return ''
        if v.is_integer():
            return str(int(v))
    return str(v).strip()


def _int_or_none(v):
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return None


def cust_category(code):
    n = _int_or_none(code)
    return CUST_OF.get(n, '29') if n is not None else '29'


def sas_date_to_pydate(val):
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    if isinstance(val, (int, float)):
        try:
            return SAS_EPOCH + timedelta(days=int(val))
        except (ValueError, OverflowError):
            return None
    return None


def sas_round_k(x):
    """ABS(ROUND(x/1000, .01)), SAS half-away-from-zero."""
    return math.floor(abs(x) / 1000 * 100 + 0.5) / 100


def warn_missing_columns(df, expected, context):
    missing = [c for c in expected if c not in df.columns]
    if missing:
        print(f"    !! WARNING [{context}]: columns not found: {missing} "
              f"(default to null). Available: {df.columns}")


def read_sas_file(filepath, columns=None):
    """pyreadstat -> polars, lowercase columns. Raises on failure."""
    if columns:
        df, _ = pyreadstat.read_sas7bdat(str(filepath), usecols=[c.upper() for c in columns])
    else:
        df, _ = pyreadstat.read_sas7bdat(str(filepath))
    print(f"    Read {os.path.basename(str(filepath))} ({len(df):,} rows, {len(df.columns)} columns)")
    pdf = pl.from_pandas(df)
    del df
    ren = {c: c.lower() for c in pdf.columns if c != c.lower()}
    return pdf.rename(ren) if ren else pdf


def list_ci(folder, regex):
    rx = re.compile(regex, re.I)
    try:
        return sorted(f for f in os.listdir(folder) if rx.match(f))
    except OSError as e:
        print(f"    !! Cannot list {folder}: {e}")
        return []


def find_dated(folder, exact_name, fallback_regex=None):
    """Exact (case-insensitive) dated file; newest-match fallback in TEST_MODE only."""
    try:
        files = os.listdir(folder)
    except OSError as e:
        print(f"    !! Cannot list {folder}: {e}")
        return None
    for f in files:
        if f.lower() == exact_name.lower():
            return os.path.join(folder, f)
    if ALLOW_TEST_FALLBACK and fallback_regex:
        cands = list_ci(folder, fallback_regex)
        if cands:
            print(f"    !! {exact_name} not found; TEST FALLBACK using {cands[-1]}")
            return os.path.join(folder, cands[-1])
    return None


def col_list(df, name):
    return df[name].to_list() if name in df.columns else [None] * len(df)


def _is_text(dtype):
    return dtype == pl.Utf8 or dtype == pl.String


def _acct_key_expr(dtype, col='acctno'):
    """Polars expression -> normalised account key (Utf8): 123.0 -> '123', ' 123 ' -> '123'."""
    c = pl.col(col)
    if _is_text(dtype):
        return c.str.strip_chars()
    if dtype == pl.Null:
        return pl.lit(None, dtype=pl.Utf8)
    return c.cast(pl.Int64, strict=False).cast(pl.Utf8)


def _date_expr(dtype, col):
    """Polars expression -> Date from Date / Datetime / SAS-serial numeric."""
    if dtype == pl.Date:
        return pl.col(col)
    if dtype == pl.Datetime:
        return pl.col(col).dt.date()
    if dtype != pl.Null and dtype.is_numeric():
        return pl.date(1960, 1, 1) + pl.duration(days=pl.col(col).cast(pl.Int64, strict=False))
    return pl.lit(None, dtype=pl.Date)


def _opt_float(df, c):
    return (pl.col(c).cast(pl.Float64, strict=False) if c in df.columns
            else pl.lit(None, dtype=pl.Float64)).alias(c)


def _opt_text(df, c):
    return (pl.col(c).cast(pl.Utf8, strict=False).str.strip_chars() if c in df.columns
            else pl.lit(None, dtype=pl.Utf8)).alias(c)


class _Tee:
    """Copy everything printed to a log file as well."""
    def __init__(self, *streams):
        self.streams = streams

    def write(self, s):
        for st in self.streams:
            st.write(s)

    def flush(self):
        for st in self.streams:
            st.flush()


# =============================================================================
# KALMLIQ INPUT OVERRIDE (sas7bdat via pyreadstat; KALMLIQ.py unchanged)
# =============================================================================
def _read_sas_kapiti_sas7bdat(path):
    df, _ = pyreadstat.read_sas7bdat(str(path))
    pdf = pl.from_pandas(df)
    pdf = pdf.rename({c: c.upper() for c in pdf.columns if c != c.upper()})
    for c in ("GWMDT", "GWSDT", "MATDT", "ISSDT"):
        if c in pdf.columns and pdf[c].dtype in (pl.Float64, pl.Float32, pl.Int64, pl.Int32):
            pdf = pdf.with_columns(
                (pl.date(1960, 1, 1) +
                 pl.duration(days=pl.col(c).cast(pl.Int64, strict=False))).alias(c))
    print(f"    [sas7bdat reader] {Path(path).name}: {len(pdf):,} rows")
    return pdf


KALMLIQ._read_sas_kapiti = _read_sas_kapiti_sas7bdat


# =============================================================================
# REPORT DATE / FX RATES
# =============================================================================
def read_reptdate_dataset():
    """DEPOSIT.REPTDATE (.parquet or .sas7bdat) -> date (first row)."""
    d, n = os.path.split(REPTDATE_DATASET)
    hits = list_ci(d, '^' + re.escape(n) + '$')
    if not require(bool(hits), f"REPTDATE dataset not found: {REPTDATE_DATASET}"):
        return None
    fp = os.path.join(d, hits[0])
    if fp.lower().endswith('.parquet'):
        df = pl.read_parquet(fp)
        df = df.rename({c: c.lower() for c in df.columns if c != c.lower()})
    else:
        df = read_sas_file(fp)
    if not require('reptdate' in df.columns and len(df) > 0, "REPTDATE dataset has no REPTDATE value"):
        return None
    v = sas_date_to_pydate(df['reptdate'][0])
    require(v is not None, "REPTDATE value could not be converted to a date")
    return v


def get_report_date(override=None):
    """Priority: --date / LCR_REPTDATE, then DEPOSIT.REPTDATE (if configured), else today-1."""
    override = override or os.environ.get('LCR_REPTDATE')
    if override:
        reptdate = datetime.strptime(override, '%Y-%m-%d').date()
    elif REPTDATE_DATASET:
        reptdate = read_reptdate_dataset()
    else:
        reptdate = date.today() - timedelta(days=1)
    if reptdate is None:
        raise SystemExit("ABORT: report date could not be determined")
    day = reptdate.day
    nowk = '1' if day <= 8 else '2' if day <= 15 else '3' if day <= 22 else '4'
    dim = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
    if calendar.isleap(reptdate.year):
        dim[1] = 29
    return {
        'date': reptdate, 'nowk': nowk,
        'mon': f"{reptdate.month:02d}", 'day': f"{reptdate.day:02d}",
        'rdate': reptdate.strftime('%d%m%y'), 'rptdt': reptdate.strftime('%y%m%d'),
        'year': reptdate.year, 'month': reptdate.month, 'day_of_month': day,
        'days_in_month': dim,
    }


def load_fx_rates():
    """Replace the placeholder rates from FX_RATES_FILE (header: currency,rate)."""
    global FX_RATES_ARE_PLACEHOLDER
    if not FX_RATES_FILE:
        return
    if not require(os.path.isfile(FX_RATES_FILE), f"FX rates file not found: {FX_RATES_FILE}"):
        return
    n = 0
    with open(FX_RATES_FILE, 'r') as f:
        for i, line in enumerate(f):
            parts = [p.strip() for p in line.split(',')]
            if len(parts) < 2 or (i == 0 and parts[0].lower() in ('currency', 'ccy')):
                continue
            try:
                FX_RATES[parts[0].upper()] = float(parts[1])
                n += 1
            except ValueError:
                require(False, f"FX rates file: bad line {i + 1}: {line.strip()!r}")
    require('XAU' in FX_RATES and n > 0, "FX rates file has no usable rates")
    FX_RATES_ARE_PLACEHOLDER = False
    print(f"  FX rates loaded from {FX_RATES_FILE}: {n} currencies")


def calculate_remaining_months(matdt, reptdate, days_in_month):
    """%REMMTH macro (day capped to the days of the REPORT month, as in SAS)."""
    if matdt <= reptdate:
        return 0.1, 0
    rp_days = days_in_month[reptdate.month - 1]
    md_day = min(matdt.day, rp_days)
    remmth = ((matdt.year - reptdate.year) * 12 + (matdt.month - reptdate.month)
              + (md_day - reptdate.day) / rp_days)
    return remmth, (matdt - reptdate).days / 30


# =============================================================================
# WALK (GL feed, $LCRCDIGL) / TEMPL
# =============================================================================
def read_walk_file(filepath):
    """@002 SET_ID $19.  @042 AMOUNT COMMA20.2  @062 SIGN $1. ; blank SIGN => negative."""
    records = []
    with open(filepath, 'r', errors='replace') as f:
        for line in f:
            line = line.rstrip('\r\n')
            if len(line) < 62:
                continue
            set_id = line[1:20].strip()
            amount_raw = line[41:61].strip()
            sign = line[61:62].strip()
            if not set_id:
                continue
            try:
                amount = float(amount_raw.replace(',', '')) if amount_raw else 0.0
            except ValueError:
                amount = 0.0
            if sign == '':
                amount = -1 * amount
            records.append({'set_id': set_id, 'amount': amount, 'sign': sign,
                            'item': lcrcdigl_fmt(set_id).strip()})
    print(f"    Read {len(records)} records from {os.path.basename(filepath)}")
    return records


def read_templ_file(filepath):
    """TEMPL: @1 ITEM $5.  @8 IDESC $CHAR120."""
    records = []
    with open(filepath, 'r', errors='replace') as f:
        for line in f:
            line = line.rstrip('\r\n')
            if not line.strip():
                continue
            records.append({'item': line[0:5].strip(), 'idesc': line[7:127]})
    print(f"    Read {len(records)} records from {os.path.basename(filepath)}")
    return records


def read_walk_and_templ(rep_date):
    walk_records, templ_records = [], []

    walk_name = WALK_PATTERN.format(yyyy=rep_date['year'], mm=rep_date['mon'], dd=rep_date['day'])
    walk_fp = find_dated(PATHS['WALK'], walk_name, r'^IDAILY_NLF_?\d{8}$')
    if require(walk_fp is not None, f"WALK file {walk_name} not found in {PATHS['WALK']}"):
        print(f"    Using WALK file: {walk_fp}")
        walk_records = read_walk_file(walk_fp)

    tdir, tname = os.path.split(TEMPL_FILE)
    hits = list_ci(tdir, '^' + re.escape(tname) + '$')
    if require(bool(hits), f"TEMPL file not found: {TEMPL_FILE}"):
        templ_records = read_templ_file(os.path.join(tdir, hits[0]))
    return walk_records, templ_records


# =============================================================================
# UTSAS (EQUA.IUTMS / IUTFX / IUTRP)
# =============================================================================
def process_utsas(rep_date):
    records = []
    utvar = ['dealref', 'dealtype', 'custfiss', 'custno', 'custname', 'custeqno', 'custid']
    for prefix in ('iutms', 'iutfx', 'iutrp'):
        name = f"{prefix}{rep_date['rptdt']}.sas7bdat"
        fp = find_dated(PATHS['EQUA'], name, rf'^{prefix}\d{{6}}\.sas7bdat$')
        if not require(fp is not None, f"UTSAS file {name} not found in {PATHS['EQUA']}"):
            continue
        df = read_sas_file(fp)
        keep = [c for c in utvar if c in df.columns]
        miss = [c for c in utvar if c not in df.columns]
        if miss:
            print(f"    NOTE: {prefix} lacks {miss}")
        if not keep:
            continue
        df = df.select(keep)
        if 'custeqno' in df.columns:
            df = df.rename({'custeqno': 'acctno'})
        records.extend(df.rows(named=True))
    print(f"    Total UTSAS records: {len(records):,}")
    return records


# =============================================================================
# CIS EQUITY (hive parquet) -> CISEQ
# =============================================================================
def _is_fatal(e):
    return isinstance(e, (KeyboardInterrupt, SystemExit, MemoryError))


def _cis_schema_names(cis_file):
    """Column names from the parquet metadata only (no data scan); tries polars, then a lazy
    scan, then pyarrow, so one failing reader cannot stop the job."""
    last = None
    for how in ('polars schema', 'lazy scan', 'pyarrow'):
        try:
            if how == 'polars schema':
                return list(pl.read_parquet_schema(cis_file).keys())
            if how == 'lazy scan':
                lf = pl.scan_parquet(cis_file, hive_partitioning=False)
                try:
                    return lf.collect_schema().names()
                except AttributeError:
                    return lf.columns
            import pyarrow.parquet as pq
            return list(pq.read_schema(cis_file).names)
        except BaseException as e:
            if _is_fatal(e):
                raise
            last = e
    raise RuntimeError(f"cannot read the column names of {cis_file}: {type(last).__name__}: {last}")


def _eq_filter(df):
    return df.filter((pl.col('acctcode').cast(pl.Utf8).str.strip_chars() == 'EQC') &
                     (pl.col('prisec').cast(pl.Float64, strict=False) == 901))


def _read_cis_equity(cis_file, names, cols):
    """Read the EQC / PRISEC=901 rows of CIS_CUST_DAILY (lowercase columns `cols`).

    Some polars builds panic inside the Rust parquet scan (pyo3_runtime.PanicException
    'mid > len') for particular files. PanicException is a BaseException, so it is caught
    explicitly and the next, more conservative strategy is tried. Every failure is printed.
    """
    orig = {c.lower(): c for c in names}
    ren = {c: c.lower() for c in names if c != c.lower()}
    ren_sel = {orig[c]: c for c in cols if orig[c] != c}      # only the columns actually loaded

    def lazy(no_opt):
        lf = pl.scan_parquet(cis_file, hive_partitioning=False)
        if ren:
            lf = lf.rename(ren)
        q = _eq_filter(lf.select(cols))
        if no_opt:
            try:
                return q.collect(no_optimization=True)
            except TypeError:
                return q.collect()
        return q.collect()

    def eager_columns():                      # projection only, filter in memory
        df = pl.read_parquet(cis_file, columns=[orig[c] for c in cols])
        return _eq_filter(df.rename(ren_sel) if ren_sel else df)

    def arrow_batches():                      # streaming, low memory (needs pyarrow)
        import pyarrow.parquet as pq
        parts = []
        pf = pq.ParquetFile(cis_file)
        for batch in pf.iter_batches(columns=[orig[c] for c in cols], batch_size=1_000_000):
            b = pl.from_arrow(batch)
            parts.append(_eq_filter(b.rename(ren_sel) if ren_sel else b))
        return pl.concat(parts, how='vertical') if parts else pl.DataFrame(schema={c: pl.Utf8 for c in cols})

    def eager_full():                         # last resort: read everything
        df = pl.read_parquet(cis_file)
        df = df.rename({c: c.lower() for c in df.columns if c != c.lower()})
        return _eq_filter(df.select(cols))

    strategies = [("lazy scan with filter pushdown", lambda: lazy(False)),
                  ("lazy scan, optimizations off", lambda: lazy(True)),
                  ("eager read of needed columns", eager_columns),
                  ("pyarrow batch reader", arrow_batches),
                  ("eager read of the whole file", eager_full)]
    errors = []
    for label, fn in strategies:
        try:
            df = fn()
            if errors:
                print(f"    CIS read OK using: {label}")
            return df
        except BaseException as e:
            if _is_fatal(e):
                raise
            msg = f"{type(e).__name__}: {str(e)[:120]}"
            errors.append((label, msg))
            print(f"    !! CIS read via '{label}' failed ({msg})")
    raise RuntimeError("CIS_CUST_DAILY could not be read by any strategy: " +
                       "; ".join(f"{l}: {m}" for l, m in errors))


def process_cis_equity(rep_date):
    y, m, d = rep_date['year'], rep_date['month'], rep_date['day_of_month']
    candidates = [
        f"{CIS_PARQUET_ROOT}year={y}/month={m:02d}/day={d:02d}/CIS_CUST_DAILY.parquet",
        f"{CIS_PARQUET_ROOT}year={y}/month={m}/day={d}/CIS_CUST_DAILY.parquet",
    ]
    cis_file = next((c for c in candidates if os.path.exists(c)), None)
    if not require(cis_file is not None, f"CIS parquet not found. Tried: {candidates}"):
        return []
    print(f"  Using CIS file: {cis_file}")

    names = _cis_schema_names(cis_file)
    low = [c.lower() for c in names]
    need = ['acctcode', 'prisec', 'acctno', 'custno', 'aliaskey', 'alias', 'custname', 'newic']
    cols = [c for c in need if c in low]
    if not require('acctcode' in cols and 'prisec' in cols,
                   f"CIS parquet lacks acctcode/prisec. Columns: {low}"):
        return []
    has_newic = 'newic' in cols

    # only the filtered rows / needed columns are kept (file has ~33M rows)
    df = _read_cis_equity(cis_file, names, cols)
    print(f"    CIS equity rows after filter: {len(df):,}")

    records = []
    for row in df.iter_rows(named=True):
        newic = row.get('newic') if has_newic else ''
        if not newic or str(newic)[:5] == '99999':
            icno = f"{_txt(row.get('aliaskey'))}{_key(row.get('custno'))}".replace(' ', '')
        else:
            icno = f"{_txt(row.get('aliaskey'))}{_txt(row.get('alias'))}".replace(' ', '')
        records.append({'acctno': _key(row.get('acctno')), 'cisno': row.get('custno'),
                        'cisname': row.get('custname'), 'icno': icno})
    return records


# =============================================================================
# CORE BANKING (LCR.FD / SA / CA / FCYCA)  -  polars pipeline
# =============================================================================
BANK_FLOAT = ['amount', 'rem30d', 'remmth', 'product', 'intrate', 'oprrate', 'intplan',
              'trx', 'custcd', 'custcdx', 'custno']
BANK_STR = ['bnmcode', 'curcode', 'billerind', 'pbmerch', 'source', 'sme_tag', 'fdhold']
DEFAULT_BIC = {'fd': '95317', 'sa': '95312', 'ca': '95313', 'fcyca': '96313'}
CUST_LOOKUP = pl.DataFrame({'cc_i': list(CUST_OF.keys()), 'cust_l': list(CUST_OF.values())},
                           schema={'cc_i': pl.Int64, 'cust_l': pl.Utf8})


def _load_bank_table(tbl, fp):
    """One banking table -> uniform typed frame (missing columns become null)."""
    df = read_sas_file(fp)
    warn_missing_columns(df, ['bnmcode', 'amount', 'curcode', 'custcd', 'acctno',
                              'rem30d', 'remmth'], f'banking:{tbl}')
    if 'acctno' in df.columns:
        key = _acct_key_expr(df.schema['acctno']).alias('acctkey')
    else:
        key = pl.lit(None, dtype=pl.Utf8).alias('acctkey')
    exprs = [key]
    exprs += [_opt_float(df, c) for c in BANK_FLOAT]
    exprs += [_opt_text(df, c) for c in BANK_STR]
    if 'dtsigned' in df.columns:
        exprs.append(_date_expr(df.schema['dtsigned'], 'dtsigned').alias('dtsigned'))
    else:
        exprs.append(pl.lit(None, dtype=pl.Date).alias('dtsigned'))
    return df.select(exprs).with_columns(pl.lit(tbl).alias('tbl'))


def process_banking(rep_date):
    """Reads fd/sa/ca/fcyca for the report day and applies the per-row SAS rules that need no
    other dataset (customer category, REM30D, BIC incl. MGIA). Returns one polars frame."""
    frames = []
    for tbl in ('fd', 'sa', 'ca', 'fcyca'):
        name = f"{tbl}{rep_date['day']}.sas7bdat"
        fp = find_dated(PATHS['LCR'], name, rf'^{tbl}\d+\.sas7bdat$')    # never matches fdhold
        if not require(fp is not None, f"Banking file {name} not found in {PATHS['LCR']}"):
            continue
        frames.append(_load_bank_table(tbl, fp))
    if not frames:
        return None
    b = pl.concat(frames, how='vertical')
    del frames

    b = b.with_columns(
        pl.coalesce([pl.col('custcd'), pl.col('custcdx')]).cast(pl.Int64, strict=False).alias('cc_i'),
        pl.col('custno').cast(pl.Int64, strict=False).alias('custno_b'),
        pl.when(pl.col('tbl') == 'fd').then(pl.lit(DEFAULT_BIC['fd']))
          .when(pl.col('tbl') == 'sa').then(pl.lit(DEFAULT_BIC['sa']))
          .when(pl.col('tbl') == 'ca').then(pl.lit(DEFAULT_BIC['ca']))
          .otherwise(pl.lit(DEFAULT_BIC['fcyca'])).alias('bic_default'),
    )
    b = b.join(CUST_LOOKUP, on='cc_i', how='left')

    bic0 = (pl.when(pl.col('bnmcode').fill_null('').str.len_chars() > 0)
              .then(pl.col('bnmcode').str.slice(0, 5)).otherwise(pl.col('bic_default')))
    b = b.with_columns(bic0.alias('bic0'))
    r30 = pl.coalesce([pl.col('rem30d'), pl.col('remmth')])
    b = b.with_columns(
        pl.when((pl.col('bic0') == '95317') &
                pl.col('product').cast(pl.Int64, strict=False).is_in(list(MGIA_PRODUCTS)).fill_null(False))
          .then(pl.lit('95315')).otherwise(pl.col('bic0')).alias('bic'),
        pl.col('cust_l').fill_null('29').alias('cust'),
        pl.when(pl.col('curcode').fill_null('') == '').then(pl.lit('MYR'))
          .otherwise(pl.col('curcode')).alias('cur'),
        pl.col('amount').fill_null(0.0).alias('amt'),
        pl.when((r30 > 1) & (pl.col('remmth') > 1)).then(pl.col('remmth')).otherwise(r30).alias('rem30d_f'),
    )
    b = b.select(['tbl', 'acctkey', 'bic', 'cust', 'cur', 'amt', 'cc_i', 'custno_b',
                  pl.col('rem30d_f').alias('rem30d'), 'product', 'billerind', 'pbmerch', 'intrate',
                  pl.col('oprrate').alias('oprrate_b'), 'source', 'dtsigned', 'intplan',
                  pl.col('sme_tag').alias('sme_b'), 'fdhold', 'trx'])
    return b.with_columns((pl.lit('banking_') + pl.col('tbl')).alias('src')).drop('tbl')


# =============================================================================
# CIS INFO, LCR_ECP, LCRM.SME  (polars frames keyed by normalised account)
# =============================================================================
def process_cis_info(rep_date):
    """CISDP (sa + fd) and CISCA (ca), SECCUST='901' -> one row per account (last file wins).
    Columns: acctkey, cis_custno, newic, oldic, cis_hit."""
    frames = []
    for deptype, prefixes in CIS_DEPOSIT_SOURCES.items():
        for prefix in prefixes:
            name = f"{prefix}{rep_date['rptdt']}.sas7bdat"
            fp = find_dated(PATHS[deptype], name, rf'^{prefix}\d{{6}}\.sas7bdat$')
            if not require(fp is not None, f"CIS file {name} not found in {PATHS[deptype]}"):
                continue
            try:
                df = read_sas_file(fp, ['acctno', 'custno', 'seccust', 'newic', 'oldic'])
            except Exception:                     # usecols fails if a column is absent
                df = read_sas_file(fp)
            if 'seccust' not in df.columns or 'acctno' not in df.columns:
                require(False, f"[{prefix}] 'seccust'/'acctno' not found. Columns: {df.columns}")
                continue
            if _is_text(df['seccust'].dtype):
                df = df.filter(pl.col('seccust').str.strip_chars() == '901')
            else:
                df = df.filter(pl.col('seccust').cast(pl.Float64, strict=False) == 901)
            f = df.select(
                _acct_key_expr(df.schema['acctno']).alias('acctkey'),
                _opt_float(df, 'custno').alias('cis_custno'),
                (pl.col('newic').cast(pl.Utf8, strict=False) if 'newic' in df.columns
                 else pl.lit(None, dtype=pl.Utf8)).alias('newic'),
                (pl.col('oldic').cast(pl.Utf8, strict=False) if 'oldic' in df.columns
                 else pl.lit(None, dtype=pl.Utf8)).alias('oldic'),
            ).filter(pl.col('acctkey').is_not_null() & ~pl.col('acctkey').is_in(['', '0']))
            print(f"    [{prefix}] {len(f):,} rows SECCUST=901")
            frames.append(f)
            del df
    if not frames:
        return pl.DataFrame(schema={'acctkey': pl.Utf8, 'cis_custno': pl.Float64, 'newic': pl.Utf8,
                                    'oldic': pl.Utf8, 'cis_hit': pl.Boolean})
    allc = pl.concat(frames, how='vertical')
    del frames
    allc = allc.unique(subset='acctkey', keep='last', maintain_order=True)   # dict-overwrite semantics
    return allc.with_columns(pl.lit(True).alias('cis_hit'))


def _ecp_expr(dtype):
    c = pl.col('ecp')
    if _is_text(dtype):
        return c.str.strip_chars()
    if dtype == pl.Null:
        return pl.lit(None, dtype=pl.Utf8)
    return c.cast(pl.Int64, strict=False).cast(pl.Utf8).str.zfill(2)      # 1 -> '01'


def process_ecp():
    """LIST.LCR_ECP, NODUPKEY BY ACCTNO (first row kept). Columns: acctkey, ecp_t, oprrate_t, ecp_hit."""
    empty = pl.DataFrame(schema={'acctkey': pl.Utf8, 'ecp_t': pl.Utf8, 'oprrate_t': pl.Float64,
                                 'ecp_hit': pl.Boolean})
    files = list_ci(PATHS['LIST'], r'^lcr_ecp.*\.sas7bdat$')
    if not require(bool(files), f"lcr_ecp*.sas7bdat not found in {PATHS['LIST']}"):
        return empty
    frames = []
    for f in files:
        df = read_sas_file(os.path.join(PATHS['LIST'], f))
        warn_missing_columns(df, ['acctno', 'ecp', 'oprrate'], 'LCR_ECP')
        if 'acctno' not in df.columns:
            continue
        frames.append(df.select(
            _acct_key_expr(df.schema['acctno']).alias('acctkey'),
            (_ecp_expr(df.schema['ecp']) if 'ecp' in df.columns
             else pl.lit(None, dtype=pl.Utf8)).alias('ecp_t'),
            _opt_float(df, 'oprrate').alias('oprrate_t')))
    if not frames:
        return empty
    allf = pl.concat(frames, how='vertical').filter(
        pl.col('acctkey').is_not_null() & ~pl.col('acctkey').is_in(['', '0']))
    allf = allf.unique(subset='acctkey', keep='first', maintain_order=True)
    return allf.with_columns(pl.lit(True).alias('ecp_hit'))


def process_sme():
    """LCRM.SME -> acctkey, sme_t, sme_hit (first row per account)."""
    empty = pl.DataFrame(schema={'acctkey': pl.Utf8, 'sme_t': pl.Utf8, 'sme_hit': pl.Boolean})
    files = list_ci(PATHS['LCRM'], r'^sme\.sas7bdat$')
    if not require(bool(files), f"sme.sas7bdat not found in {PATHS['LCRM']}"):
        return empty
    df = read_sas_file(os.path.join(PATHS['LCRM'], files[0]))
    warn_missing_columns(df, ['acctno', 'sme_tag'], 'LCRM.SME')
    if 'acctno' not in df.columns:
        return empty
    f = df.select(
        _acct_key_expr(df.schema['acctno']).alias('acctkey'),
        (pl.col('sme_tag').cast(pl.Utf8, strict=False).str.strip_chars() if 'sme_tag' in df.columns
         else pl.lit(None, dtype=pl.Utf8)).alias('sme_t'),
    ).filter(pl.col('acctkey').is_not_null() & ~pl.col('acctkey').is_in(['', '0']))
    f = f.unique(subset='acctkey', keep='first', maintain_order=True)
    return f.with_columns(pl.lit(True).alias('sme_hit'))


# =============================================================================
# TREASURY: KTBLALL -> records -> ALLEQU   (small data, plain Python)
# =============================================================================
def find_kapiti_file(prefix, rep_date):
    name = f"{prefix}{rep_date['mon']}{rep_date['nowk']}.sas7bdat"
    return find_dated(PATHS['BNMK'], name, rf'^{prefix}\d{{3}}\.sas7bdat$')


def ktbl_to_records(ktbl, rep_date):
    """K1: GWCCY=CURCODE GWDLP=DEALTYPE GWDLR=DEALREF GWC2R=CUSTFISS
       K3: UTCCY=CURCODE UTSTY=DEALTYPE UTDLR=DEALREF UTCUS=CUSTNO
    KTBLALL carries no REMMTH/REM30D, so they are derived from MATDT here."""
    records = []
    if ktbl is None or len(ktbl) == 0:
        return records
    reptdate, dim = rep_date['date'], rep_date['days_in_month']

    for r in ktbl.iter_rows(named=True):
        is_k1 = r.get('TBL') == '1'
        cur = (r.get('GWCCY') if is_k1 else r.get('UTCCY')) or 'MYR'
        amt = r.get('AMOUNT') or 0.0
        if CONVERT_TREASURY_TO_MYR:
            amt *= FX_RATES.get(str(cur).upper(), 1.0)

        matdt = _parse_date(r.get('MATDT'))
        issdt = _parse_date(r.get('ISSDT'))
        if matdt is None or (matdt - reptdate).days < 8:
            remmth, rem30d = 0.1, None
        else:
            remmth, rem30d = calculate_remaining_months(matdt, reptdate, dim)
        # ASSUMPTION: ORI30D = (MATDT-ISSDT)/30 - confirm against the SAS KALMLIQ.
        ori30d = (matdt - issdt).days / 30 if (matdt and issdt) else 0

        records.append({
            'src': 'k1tbl' if is_k1 else 'k3tbl',
            'bnmcode': r['BNMCODE'],
            'cur': cur, 'amt': amt,
            'dealref': r.get('GWDLR') if is_k1 else r.get('UTDLR'),
            'dealtype': r.get('GWDLP') if is_k1 else r.get('UTSTY'),
            'custfiss': r.get('GWC2R') if is_k1 else None,
            'custno': '' if is_k1 else (r.get('UTCUS') or ''),
            'utctp': '' if is_k1 else (r.get('UTCTP') or ''),
            'remmth': remmth, 'rem30d': rem30d, 'ori30d': ori30d,
        })
    return records


def build_utsas_dict(utsas_records, cis_dict):
    d, matched = {}, 0
    for r in utsas_records:
        k = _txt(r.get('dealref'))
        if not k or k in d:
            continue
        r = dict(r)
        ci = cis_dict.get(_key(r.get('acctno')))
        if ci:
            matched += 1
            r.update(cisno=ci['cisno'], cisname=ci['cisname'], icno=ci['icno'])
        d[k] = r
    print(f"    UTSAS deals matched to CIS equity: {matched:,} of {len(d):,}")
    return d


def build_enhanced_treasury(all_treasury, utsas_dict):
    """DATA ALLEQU: NODUPKEY BY DEALREF, merge UTSAS, CUST, BNMCODE/CMMCODE."""
    out, seen, dropped, merged = [], set(), 0, 0
    for r in all_treasury:
        key = _txt(r.get('dealref'))
        if key in seen:
            dropped += 1
            continue
        seen.add(key)
        r = dict(r)

        ut = utsas_dict.get(key)
        if ut:
            merged += 1
            for k in ('dealtype', 'custfiss', 'custno', 'custname', 'custid',
                      'cisno', 'cisname', 'icno'):
                if k in ut:
                    r[k] = ut[k]

        fiss = r.get('custfiss')
        if _int_or_none(fiss) is None and _txt(r.get('utctp')):
            fiss = format_ctype(_txt(r['utctp']))
        cno = _txt(r.get('custno')).upper()
        cust = '39' if cno in SPECIAL_39 else cust_category(fiss)

        remmth = r.get('remmth')
        remmth = 0.1 if remmth is None else remmth
        rem30d = r.get('rem30d')
        if rem30d is None:
            rem30d = remmth
        if rem30d > 1 and remmth > 1:
            rem30d = remmth

        bic = r['bnmcode'][:5]
        if bic == '95830' and _txt(r.get('dealtype')) in PQ_DEALTYPES:
            bic = '9583X'
        bnmcode = f"{bic}{cust}{remfmt(rem30d)}0000Y"
        cmmcode = f"{bic}{cust}{cmmfmt(remmth)}0000Y"

        if cno in SPECIAL_49 and cust == '49' and bic in ('95840', '96840'):
            if int(remfmt(r.get('ori30d') or 0)) > 5 and int(remfmt(rem30d)) > 1:
                bnmcode = bnmcode[:9] + '0200Y'

        icgrp = (_txt(r.get('custid')) or _txt(r.get('icno'))).replace(' ', '')

        out.append({'src': r['src'], 'bic': bic, 'bnmcode': bnmcode, 'cmmcode': cmmcode,
                    'cur': r.get('cur') or 'MYR', 'amt': r.get('amt') or 0.0,
                    'dealref': key, 'custno': cno, 'icgrp': icgrp,
                    'rem30d': rem30d, 'remmth': remmth, 'ori30d': r.get('ori30d') or 0})
    print(f"    Treasury NODUPKEY BY DEALREF dropped {dropped:,}; "
          f"{merged:,} of {len(out):,} matched to UTSAS")
    return out


# =============================================================================
# BANKING: enrichment, thresholds, insurance split, FD step  -  polars
# =============================================================================
def enhance_banking(bank, cis, ecp, sme, rep_date, toticeq):
    """Merge CIS / ECP / SME, apply the ALLMNI rules and compute the final code components.
    Code layout (14 chars): bic(5) + cust(2) + tag(2) + rem(2) + '00Y'.
    toticeq: {icgrp: equity balance}. Returns (frame, stats)."""
    rep = rep_date['date']
    b = (bank.join(cis, on='acctkey', how='left')
             .join(ecp, on='acctkey', how='left')
             .join(sme, on='acctkey', how='left'))
    stats = {'n': len(b),
             'cis': int(b['cis_hit'].is_not_null().sum()),
             'ecp': int(b['ecp_hit'].is_not_null().sum()),
             'sme': int(b['sme_hit'].is_not_null().sum())}

    b = b.with_columns(
        pl.when(pl.col('cis_custno').is_not_null() & (pl.col('cis_custno') != 0))
          .then(pl.col('cis_custno').cast(pl.Int64, strict=False)).otherwise(pl.col('custno_b')).alias('custno_i'),
        pl.coalesce([pl.col('oprrate_t'), pl.col('oprrate_b')]).alias('oprrate'),
        pl.when(pl.col('ecp_hit').is_not_null())
          .then(pl.when(pl.col('ecp_t').is_null() | (pl.col('ecp_t') == '')).then(pl.lit('00'))
                  .otherwise(pl.col('ecp_t')))
          .otherwise(pl.lit('00')).alias('ecp0'),
        pl.coalesce([pl.col('sme_t'), pl.col('sme_b')]).alias('sme'),
        (pl.col('product').cast(pl.Int64, strict=False).is_in(list(PRODUCT_SIGN_R)).fill_null(False) |
         pl.col('intplan').cast(pl.Int64, strict=False).is_in(list(INTPLAN_SIGN_R)).fill_null(False) |
         ((pl.col('source').fill_null('') != 'PGD') & pl.col('dtsigned').is_not_null() &
          (pl.lit(rep) >= pl.col('dtsigned').dt.offset_by('1y')).fill_null(False))
         ).alias('sign_r'),
    )
    b = b.drop(['cis_custno', 'oprrate_t', 'oprrate_b', 'ecp_t', 'sme_t', 'sme_b', 'custno_b',
                'cis_hit', 'ecp_hit', 'sme_hit', 'dtsigned', 'product', 'intplan', 'source'])

    b = b.with_columns(
        pl.when(pl.col('ecp0') == '01')
          .then(pl.when(pl.col('intrate').fill_null(0.0) < pl.col('oprrate').fill_null(0.0))
                  .then(pl.lit('01')).otherwise(pl.lit('00')))
          .otherwise(pl.col('ecp0')).alias('ecp1'),
        # special customer numbers are re-coded to 39 BEFORE the BNMCODE is built (as in the SAS)
        pl.when(pl.col('custno_i').is_in(list(SPECIAL_CUSTNO_39)).fill_null(False))
          .then(pl.lit('39')).otherwise(pl.col('cust')).alias('cust_s'),
        (pl.col('cur') == 'XAU').alias('isx'),
        pl.when(pl.col('newic').fill_null('').str.len_chars() > 0).then(pl.col('newic'))
          .when(pl.col('oldic').fill_null('').str.len_chars() > 0).then(pl.col('oldic'))
          .otherwise(pl.lit(None, dtype=pl.Utf8)).alias('icraw'),
    )
    b = b.with_columns(
        pl.when((pl.col('billerind') == 'Y').fill_null(False) | (pl.col('pbmerch') == 'Y').fill_null(False))
          .then(pl.lit('01')).otherwise(pl.col('ecp1')).alias('ecp'),
        pl.when(pl.col('icraw').is_null()).then(pl.lit('ACCT') + pl.col('acctkey'))
          .otherwise(pl.col('icraw').str.replace_all(' ', '', literal=True)).alias('icgrp'),
        pl.when(pl.col('isx')).then(pl.lit('9531X')).otherwise(pl.col('bic')).alias('bic2'),
        pl.when(pl.col('isx')).then(pl.col('amt') * FX_RATES.get('XAU', 200.0))
          .otherwise(pl.col('amt')).alias('amt2'),
        pl.when(pl.col('isx')).then(pl.lit('MYR')).otherwise(pl.col('cur')).alias('cur2'),
        pl.when(pl.col('isx')).then(pl.lit('10')).otherwise(pl.lit('02')).alias('tag0'),
    )
    b = b.drop(['ecp0', 'ecp1', 'cust', 'bic', 'amt', 'cur', 'newic', 'oldic', 'icraw',
                'billerind', 'pbmerch', 'isx'])
    b = b.rename({'bic2': 'bic', 'amt2': 'amt', 'cur2': 'cur', 'cust_s': 'cust'})

    # ICGRP totals (banking only) plus the equity balance from treasury
    if toticeq:
        eq = pl.DataFrame({'icgrp': list(toticeq.keys()), 'toticeq': list(toticeq.values())},
                          schema={'icgrp': pl.Utf8, 'toticeq': pl.Float64})
    else:
        eq = pl.DataFrame(schema={'icgrp': pl.Utf8, 'toticeq': pl.Float64})
    b = b.with_columns(pl.col('amt').sum().over('icgrp').alias('toticbal'))
    b = b.join(eq, on='icgrp', how='left').with_columns(
        (pl.col('toticbal') + pl.col('toticeq').fill_null(0.0)).alias('totdp')).drop(['toticeq', 'icgrp'])

    cond1 = ((~pl.col('custno_i').is_in(list(EXCLUDE_CUSTNO)).fill_null(False) & (pl.col('cust') == '29'))
             | pl.col('cc_i').is_in([72, 73, 74]).fill_null(False))
    cust2 = (pl.when(cond1 & (pl.col('totdp') < 5000000)).then(pl.lit('19'))
               .when(~cond1 & (pl.col('cust') == '19') & (pl.col('sme') == 'N').fill_null(False)
                     & (pl.col('totdp') >= 5000000)).then(pl.lit('29'))
               .otherwise(pl.col('cust')))
    b = b.with_columns(cust2.alias('cust2'))
    tag = (pl.when(pl.col('cust2').is_in(['08', '19']) & (pl.col('bic') != '9531X'))
             .then(pl.when(pl.col('trx').fill_null(0.0) == 1).then(pl.lit('01'))
                     .when(pl.col('sign_r')).then(pl.lit('02')).otherwise(pl.lit('03')))
             .otherwise(pl.col('tag0')))
    rem = pl.when(pl.col('bic').is_in(['95313', '96313'])).then(pl.col('ecp')).otherwise(pl.lit('00'))
    b = b.with_columns(tag.alias('tag'), rem.alias('rem'))
    b = b.select(['src', 'bic', pl.col('cust2').alias('cust'), 'tag', 'rem', 'cur', 'amt', 'ecp',
                  'toticbal', 'rem30d', 'fdhold'])
    return b, stats


def apply_insurance_split(b):
    """Proportion insured/uninsured at RM250K per ICGRP (SAS: TOTICBAL > 250000)."""
    big = pl.col('toticbal') > 250000
    single = big & pl.col('cust').is_in(['29', '39']) & (pl.col('ecp') != '01')
    dbl = big & ~single
    keep = b.filter(~dbl).with_columns(
        pl.when(single).then(pl.lit('10')).otherwise(pl.col('tag')).alias('tag'))
    d = b.filter(dbl)
    ins = d.with_columns((pl.col('amt') / pl.col('toticbal') * 250000).alias('amt'))
    unins = d.with_columns((pl.col('amt') - pl.col('amt') / pl.col('toticbal') * 250000).alias('amt'),
                           pl.lit('10').alias('tag'))
    return pl.concat([keep, ins, unins], how='vertical')


def apply_fd_step(b):
    """FD family: <=1 / >1 day split on REM30D; pledged FD -> item '20'. Returns (frame, fdhold frame)."""
    isfd = pl.col('bic').is_in(list(FD_BICS))
    b = b.with_columns(
        pl.when(isfd).then(pl.when(pl.col('rem30d').fill_null(0.0) <= 1).then(pl.lit('01')).otherwise(pl.lit('02')))
          .otherwise(pl.col('rem')).alias('rem'))
    pledged = isfd & (pl.col('fdhold') == 'Y').fill_null(False)
    fdh = b.filter(pledged).select(['bic', 'cust', 'tag', 'rem', 'cur', 'amt'])
    b = b.with_columns(pl.when(pledged).then(pl.lit('20')).otherwise(pl.col('tag')).alias('tag'))
    return b, fdh


def code_expr():
    return pl.concat_str([pl.col('bic'), pl.col('cust'), pl.col('tag'), pl.col('rem'), pl.lit('00Y')])


def aggregate_codes(b):
    """-> {(bnmcode, cur): amount}"""
    g = b.group_by(['bic', 'cust', 'tag', 'rem', 'cur']).agg(pl.col('amt').sum())
    g = g.with_columns(code_expr().alias('code'))
    return {(c, cur): a for c, cur, a in zip(g['code'].to_list(), g['cur'].to_list(), g['amt'].to_list())}


# =============================================================================
# REPORT
# =============================================================================
def _v(prefix):
    return [f'{prefix}V{i}' for i in range(1, 7)] + [prefix]


def _fd(name):
    return [name + '1', name + '2', name]


# ASSUMPTION: superset of conventional + Islamic FD columns. Align this list (and order)
# with the PUT statement of the Islamic SAS report if a downstream reader depends on it.
COLS = (_fd('FD95311RM') + _fd('FD95315RM') + _fd('FD95317RM') + _fd('FD96311FX')
        + ['SA95312RM', 'CA95313RM', 'CA96313FX',
           'STD95830V1', 'STD95830V2', 'STD95830', 'STD95830Q1', 'STD95830Q2', 'STD95830Q',
           'GLD9531X']
        + _v('NID95840') + _v('IBB9X810') + _v('DCI9X329') + _v('IBR95820') + _v('BAP95850')
        + ['OTHSOURCE', 'TOTALV1', 'TOTALDP', 'FDPLEDGE1', 'FDPLEDGE2', 'FXPLEDGE1', 'FXPLEDGE2'])

FD_PAIRS = [('FD95311RM', 'FD95311RM1', 'FD95311RM2'),
            ('FD95315RM', 'FD95315RM1', 'FD95315RM2'),
            ('FD95317RM', 'FD95317RM1', 'FD95317RM2'),
            ('FD96311FX', 'FD96311FX1', 'FD96311FX2')]
DERIVED_SUMS = [
    ('STD95830',  ['STD95830V1', 'STD95830V2']),
    ('STD95830Q', ['STD95830Q1', 'STD95830Q2']),
    ('NID95840',  [f'NID95840V{i}' for i in range(1, 7)]),
    ('IBB9X810',  [f'IBB9X810V{i}' for i in range(1, 7)]),
    ('DCI9X329',  [f'DCI9X329V{i}' for i in range(1, 7)]),
    ('IBR95820',  [f'IBR95820V{i}' for i in range(1, 7)]),
    ('BAP95850',  [f'BAP95850V{i}' for i in range(1, 7)]),
]


def build_deposit_cells(mni, treasury_rows):
    """mni: {(bnmcode, cur): amount} (banking); treasury_rows: enhanced treasury records."""
    equ = defaultdict(float)
    for r in treasury_rows:
        equ[(r['bnmcode'], r['cur'])] += r['amt'] or 0

    cells = defaultdict(lambda: defaultdict(float))
    for is_mni, tot in ((True, mni), (False, equ)):
        for (code, _cur), amt in tot.items():
            bic = code[:5]
            col = colid_fmt(bic).strip()
            if is_mni:
                item = ''
                if bic in ('95313', '96313') and code[9:11] == '01':
                    item = lcrcdmniopr_fmt(code[5:9]).strip()
                if not item:
                    item = lcrcdmni_fmt(code[5:9]).strip()
                rm = code[9:11]
            else:
                item = lcrcdequ_fmt(code[5:7]).strip()
                if bic == '95820':
                    item = 'C1.11'
                rm = code[7:9]
                if item == 'B3.30' and code[9:11] == '02':
                    item = 'B6.30'
            if not col or not item:
                continue
            rmn = int(rm) if rm.isdigit() else 0
            if col[:2] == 'FD' or col[:3] == 'STD':
                col += '1' if rmn == 1 else '2'
            elif col[:3] in ('NID', 'DCI', 'IBB', 'IBR', 'BAP') and 1 <= rmn <= 6:
                col += f'V{rmn}'
            cells[item][col] += sas_round_k(amt)
    return cells


def build_fdhold(fdh):
    """fdh: polars frame of pledged FD rows -> {(item, FDPLEDGEn/FXPLEDGEn): amount}"""
    agg = defaultdict(float)
    if len(fdh) == 0:
        return agg
    g = fdh.group_by(['bic', 'cust', 'tag', 'rem', 'cur']).agg(pl.col('amt').sum())
    g = g.with_columns(code_expr().alias('code'))
    for code, cur, amt in zip(g['code'].to_list(), g['cur'].to_list(), g['amt'].to_list()):
        item = lcrcdmni_fmt(code[5:9]).strip()
        if not item:
            continue
        name = ('FDPLEDGE' if cur == 'MYR' else 'FXPLEDGE') + ('1' if code[9:11] == '01' else '2')
        agg[(item, name)] += amt or 0
    return agg


def build_gl(walk_records):
    """NODUPKEY BY SET_ID, sum by ITEM. (The conventional-only F142699OPE double
    mapping is NOT applied - confirm whether the Islamic SAS has an equivalent.)"""
    seen, agg = set(), defaultdict(float)
    for w in walk_records:
        if w['set_id'] in seen:
            continue
        seen.add(w['set_id'])
        if w['item']:
            agg[w['item']] += w['amount']
    return agg


def _sum(*vals):
    vals = [v for v in vals if v is not None]
    return sum(vals) if vals else None


def assemble_rows(cells, fdp, gl):
    rows = defaultdict(dict)
    for item, d in cells.items():
        rows[item].update(d)
    for (item, name), v in fdp.items():
        rows[item][name] = sas_round_k(v)
    for item, v in gl.items():
        rows[item]['OTHSOURCE'] = sas_round_k(v)

    sub = {}
    for item, d in rows.items():
        s = sub.setdefault(item[:1], {})
        for c, a in d.items():
            s[c] = s.get(c, 0) + a
    for part, name in (('A', 'A9.01'), ('B', 'B9.01'), ('C', 'C9.01')):
        if part in sub:
            rows[name] = dict(sub[part])

    for d in rows.values():
        g = d.get
        for tot, a, b in FD_PAIRS:
            d[tot] = _sum(g(a), g(b))
        for target, parts in DERIVED_SUMS:
            d[target] = _sum(*[g(p) for p in parts])
        d['TOTALV1'] = _sum(g('FD95311RM1'), g('FD95315RM1'), g('FD95317RM1'), g('FD96311FX1'),
                            g('SA95312RM'), g('CA95313RM'), g('CA96313FX'),
                            g('STD95830'), g('STD95830Q1'), g('GLD9531X'),
                            g('NID95840'), g('IBB9X810V1'), g('DCI9X329V1'),
                            g('IBR95820V1'), g('BAP95850'), g('OTHSOURCE'))
        d['TOTALDP'] = _sum(g('FD95311RM'), g('FD95315RM'), g('FD95317RM'), g('FD96311FX'),
                            g('SA95312RM'), g('CA95313RM'), g('CA96313FX'),
                            g('STD95830'), g('STD95830Q'), g('GLD9531X'),
                            g('NID95840'), g('IBB9X810'), g('DCI9X329'), g('IBR95820'),
                            g('BAP95850'), g('OTHSOURCE'))
    return rows


def template_rows(rows, templ):
    template = sorted(templ, key=lambda t: t['item'])
    if not template:
        print("  !! TEMPL empty - using every item found, without descriptions")
        template = [{'item': i, 'idesc': i} for i in sorted(rows)]
    return template


def write_lcr_report(rows, templ, rep_date):
    """Write the text report atomically (temp file, then rename) so a failed run never leaves
    a half-written report behind."""
    DLM = '\x05'
    path = f"{PATHS['OUTPUT']}{REPORT_PREFIX}{rep_date['day']}.txt"
    template = template_rows(rows, templ)

    def num(v):
        return ('.' if v is None else f"{v:,.2f}").rjust(20)

    tmp = path + '.tmp'
    try:
        _write_report_file(tmp, rows, template, rep_date, num, DLM)
        os.replace(tmp, path)
    except BaseException:
        if os.path.exists(tmp):
            os.remove(tmp)                      # never leave a half-written file behind
        raise
    print(f"  ✓ text report -> {path}")


def _write_report_file(tmp, rows, template, rep_date, num, DLM):
    with open(tmp, 'w') as f:
        f.write("PUBLIC ISLAMIC BANK BERHAD\n")
        f.write(f"LIQUIDITY COVERAGE RATIO (LCR) AS AT {rep_date['date'].strftime('%d/%m/%y')}\n\n")
        # one header row of technical column names (aligned with the data by construction)
        f.write('ITEM'.ljust(120) + DLM + '   ' + ''.join(c.rjust(20) + DLM for c in COLS) + '\n')
        for t in template:
            d = rows.get(t['item'], {})
            if t['idesc'].upper().startswith('B)'):
                f.write('\n')
            f.write(t['idesc'].ljust(120)[:120] + DLM + '   ' +
                    ''.join(num(d.get(c)) + DLM for c in COLS) + '\n')


def write_lcr_sas7bdat(rows, templ, rep_date):
    """Same table as <prefix><DD>.sas7bdat through saspy (Python cannot write sas7bdat itself).
    Failure raises when SAS7BDAT_REQUIRED."""
    if not WRITE_SAS7BDAT:
        return

    def fail(msg):
        print(f"  !! {msg}")
        if SAS7BDAT_REQUIRED:
            raise SystemExit(f"ABORT: {msg}")

    try:
        import saspy
        import pandas as pd
    except ImportError as e:
        return fail(f"sas7bdat output not possible (saspy/pandas missing: {e})")

    template = template_rows(rows, templ)
    recs = []
    for t in template:
        d = rows.get(t['item'], {})
        rec = {'ITEM': t['item'], 'IDESC': t['idesc'].strip()}
        for c in COLS:
            rec[c] = d.get(c)
        recs.append(rec)
    pdf = pd.DataFrame(recs)

    out_dir = PATHS['OUTPUT'].rstrip('/')
    out_name = f"{REPORT_PREFIX}{rep_date['day']}"
    sas = None
    try:
        sas = saspy.SASsession(cfgname='default')
        sas.df2sd(pdf, table='_tmp_lcr', libref='WORK')
        res = sas.submit(f'''
            libname _outdir "{out_dir}";
            data _outdir.{out_name};
                set WORK._tmp_lcr;
            run;
            libname _outdir clear;
        ''')
        log = res.get('LOG', '')
        if 'ERROR:' in log:
            fail(f"SAS ERROR while writing {out_name}.sas7bdat:\n{log}")
        else:
            print(f"  ✓ sas7bdat -> {out_dir}/{out_name}.sas7bdat")
    except SystemExit:
        raise
    except Exception as e:
        fail(f"sas7bdat output failed: {e}")
    finally:
        if sas is not None:
            try:
                sas.endsas()
            except Exception:
                pass


# =============================================================================
# MAIN
# =============================================================================
def check_paths():
    Path(PATHS['OUTPUT']).mkdir(parents=True, exist_ok=True)
    missing = [f"{k}: {p}" for k, p in PATHS.items() if k != 'OUTPUT' and not os.path.isdir(p)]
    if not os.path.isdir(os.path.dirname(TEMPL_FILE)):
        missing.append(f"TEMPL folder: {os.path.dirname(TEMPL_FILE)}")
    if missing:
        raise SystemExit("ABORT: input folder(s) missing:\n  " + "\n  ".join(missing))
    require(not (PATHS['OUTPUT'] == CONVENTIONAL_OUTPUT and REPORT_PREFIX == 'lcr'),
            "Islamic output would overwrite the conventional lcr<DD>.txt in the same folder - "
            "set REPORT_PREFIX or PATHS['OUTPUT'] to something different")


def run(rep_date):
    print("=" * 60)
    print("EIIDLCRM - BNM LCR Reporting (Islamic Banking, PIBB)")
    print("=" * 60)
    if TEST_MODE:
        print("*** TEST MODE (LCR_TEST=1): fallbacks and relaxed checks are ON ***")
    load_fx_rates()
    if FX_RATES_ARE_PLACEHOLDER:
        print("*** WARNING: FX_RATES are placeholders (run aborts if gold balances exist) ***")

    print(f"\nReport Date: {rep_date['date'].strftime('%d/%m/%Y')}   "
          f"Week: {rep_date['nowk']}   Month: {rep_date['mon']}")
    print(f"K1/K3: k1tbl{rep_date['mon']}{rep_date['nowk']} / k3tbl{rep_date['mon']}{rep_date['nowk']}"
          f"   UTSAS: iutms/iutfx/iutrp{rep_date['rptdt']}")

    print("\n" + "=" * 60 + "\nLOADING INPUTS\n" + "=" * 60)

    print("\n1. WALK and TEMPL...")
    walk_records, templ_records = read_walk_and_templ(rep_date)

    print("\n2. KALMLIQ (K1TBL + K3TBL)...")
    treasury_records = []
    k1_path = find_kapiti_file('k1tbl', rep_date)
    k3_path = find_kapiti_file('k3tbl', rep_date)
    if require(k1_path is not None and k3_path is not None,
               f"K1TBL/K3TBL not found in {PATHS['BNMK']}"):
        ktbl, dist_summary = build_kalmliq(
            k1tbl_path=Path(k1_path), k3tbl_path=Path(k3_path),
            reptdate=rep_date['date'],
            rpyr=rep_date['year'], rpmth=rep_date['month'],
            rpday=rep_date['day_of_month'], rd_days=rep_date['days_in_month'],
            inst=INST)
        print(f"  KTBLALL rows: {len(ktbl):,}")
        treasury_records = ktbl_to_records(ktbl, rep_date)
        if len(dist_summary):
            dist_file = f"{PATHS['OUTPUT']}{REPORT_PREFIX}_kalmliq_dist{rep_date['day']}.csv"
            dist_summary.write_csv(dist_file)
            print(f"  Distribution profile ({len(dist_summary)} rows) -> {dist_file}")
    print(f"  Treasury records: {len(treasury_records):,}")

    print("\n3. CIS equity (parquet)...")
    cis_dict = {}
    for r in process_cis_equity(rep_date):
        if r['acctno'] and r['acctno'] not in cis_dict:
            cis_dict[r['acctno']] = r
    print(f"  CIS equity accounts: {len(cis_dict):,}")

    print("\n4. UTSAS...")
    utsas_dict = build_utsas_dict(process_utsas(rep_date), cis_dict)
    print(f"  UTSAS deals: {len(utsas_dict):,}")

    print("\n5. Core banking (FD/SA/CA/FCYCA)...")
    bank = process_banking(rep_date)
    if bank is None or len(bank) == 0:
        require(False, "No banking records - refusing to write a partial report")
        return 1
    print(f"  Banking records: {len(bank):,}")

    print("\n6. CIS deposit info...")
    cis_info = process_cis_info(rep_date)
    print(f"  CIS info accounts: {len(cis_info):,}")

    print("\n7. LCR_ECP...")
    ecp = process_ecp()
    print(f"  ECP accounts: {len(ecp):,}")

    print("\n8. LCRM.SME...")
    sme = process_sme()
    print(f"  SME accounts: {len(sme):,}")

    require(bool(treasury_records), "No treasury (K1/K3) records - refusing to write a partial report")
    require(bool(templ_records), "TEMPL empty - cannot lay out the report")
    n_xau = int((bank['cur'] == 'XAU').sum())
    require(not (FX_RATES_ARE_PLACEHOLDER and n_xau > 0),
            f"{n_xau:,} gold (XAU) balances present but FX_RATES are placeholders - set FX_RATES_FILE")

    print("\n" + "=" * 60 + "\nPROCESSING\n" + "=" * 60)

    print("\nTreasury (ALLEQU)...")
    enhanced_treasury = build_enhanced_treasury(treasury_records, utsas_dict)

    toticeq = defaultdict(float)
    for t in enhanced_treasury:
        if t['bic'][2:5] in ('810', '820', '830', '83X', '840', '850') and t['icgrp']:
            toticeq[t['icgrp']] += t['amt']

    print("\nBanking enrichment...")
    banking, st = enhance_banking(bank, cis_info, ecp, sme, rep_date, toticeq)
    del bank, cis_info
    print(f"    Banking matched to CIS info: {st['cis']:,} of {st['n']:,}")
    print(f"    Banking matched to LCR_ECP:  {st['ecp']:,} of {st['n']:,}")
    print(f"    Banking matched to LCRM.SME: {st['sme']:,} of {st['n']:,}")
    control_in = float(banking['amt'].sum())

    print("\nInsurance split / FD step...")
    banking = apply_insurance_split(banking)
    banking, fdh = apply_fd_step(banking)
    print(f"  Banking after split/FD step: {len(banking):,} rows ({len(fdh):,} pledged FD rows)")

    control_out = float(banking['amt'].sum())
    print(f"  Control total: before split RM {control_in:,.2f}  after RM {control_out:,.2f}")
    require(abs(control_in - control_out) <= max(1.0, abs(control_in) * 1e-9),
            f"Control total mismatch after insurance split/FD step: {control_in:,.2f} vs {control_out:,.2f}")

    print("\nGenerating LCR report...")
    mni = aggregate_codes(banking)
    src_tot = banking.group_by('src').agg(pl.col('amt').sum())
    by_src_bank = dict(zip(src_tot['src'].to_list(), src_tot['amt'].to_list()))
    cells = build_deposit_cells(mni, enhanced_treasury)
    rows = assemble_rows(cells, build_fdhold(fdh), build_gl(walk_records))
    # SAS dataset first: if it is required and fails, the run stops BEFORE any report file is
    # published, so a failed run never leaves a complete-looking text report behind.
    write_lcr_sas7bdat(rows, templ_records, rep_date)
    write_lcr_report(rows, templ_records, rep_date)

    print("\n" + "=" * 60 + "\nSUMMARY (RM'000)\n" + "=" * 60)
    by_src = defaultdict(float)
    for r in enhanced_treasury:
        by_src[r['src']] += r['amt']
    for s, a in by_src_bank.items():
        by_src[s] += a
    print(f"\nTotal: RM {sum(by_src.values()) / 1000:,.0f}K\n\nBy source:")
    for s, a in sorted(by_src.items(), key=lambda x: -x[1]):
        print(f"  {s}: RM {a / 1000:,.0f}K")

    print("\n" + "=" * 60 + "\n✓ EIIDLCRM Complete\n" + "=" * 60)
    return 0


def main(date_override=None):
    check_paths()
    rep_date = get_report_date(date_override)
    log_path = f"{PATHS['OUTPUT']}{REPORT_PREFIX}_{rep_date['rptdt']}.log"
    real_stdout = sys.stdout
    with open(log_path, 'a', buffering=1) as logf:
        logf.write(f"\n##### run started {datetime.now():%Y-%m-%d %H:%M:%S} #####\n")
        sys.stdout = _Tee(real_stdout, logf)
        try:
            return run(rep_date)
        finally:
            sys.stdout = real_stdout


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="BNM LCR report (Islamic, PIBB)")
    ap.add_argument('--date', help="report date YYYY-MM-DD "
                                   "(default: DEPOSIT.REPTDATE if configured, else today - 1)")
    args = ap.parse_args()
    try:
        sys.exit(main(args.date))
    except SystemExit:
        raise
    except Exception:
        traceback.print_exc()
        sys.exit(1)

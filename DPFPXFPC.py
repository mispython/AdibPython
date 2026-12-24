"""
EIIDLCRM.py - BNM LCR (Liquidity Coverage Ratio) Reporting, ISLAMIC Banking (PIBB)

Python port of the Islamic LCR job. Same design as EIBDLCRM.py (conventional),
with the Islamic differences:
    INST = 'PIBB', UTSAS files iutms/iutfx/iutrp, WALK file IDAILY_NLF_<YYYYMMDD>,
    FD columns 95311 / 95315 (MGIA) / 95317, LCRM.SME merge, walker GL via $LCRCDIGL.

Modules required in the same directory:
    KALMLIQ.py   (build_kalmliq)
    PBLCRFMT.py  (SAS PROC FORMAT equivalents)
    PBBELF.py    (format_ctype)
Also needs: polars, pyreadstat, duckdb (imported by KALMLIQ), and saspy
(only for the optional .sas7bdat output).

Run:
    python3 EIIDLCRM.py                      # report date = today - 1
    python3 EIIDLCRM.py --date 2026-12-19    # explicit report date
    LCR_TEST=1 python3 EIIDLCRM.py           # TEST MODE (see EIBDLCRM.py)

Outputs (PATHS['OUTPUT']):
    lcr<DD>.txt          report text (delimiter \\x05)
    lcr<DD>.sas7bdat     same table as a SAS dataset (via saspy; skipped if SAS unavailable)
    kalmliq_dist<DD>.csv KALMLIQ distribution profile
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
TEST_MODE = os.environ.get('LCR_TEST', '0') == '1'
ALLOW_TEST_FALLBACK = TEST_MODE
WRITE_SAS7BDAT = True                    # needs saspy + a working SAS session

PATHS = {
    'LCR':      '/exdwh/host/lcr/d_sasdata/pibb',
    'LCRM':     '/exdwh/host/lcr/pibb',
    'CISDP':    '/dwh/rsd_cis/',
    'CISCA':    '/dwh/rsd_cis/',
    'CIS':      '/host_pq/cis/parquet/',       # hive: year=YYYY/month=MM/day=DD/CIS_CUST_DAILY.parquet
    'EQUA':     '/dwh/ieq_d/',
    'LIST':     '/host_pq/mis/input/lcr/listdata', #/exdwh/host/lcr/pibb/listdata - later to use this path
    'BNMK':     '/exdwh/host/kapiti/pibb_sasdata_dly',
    'WALK':     '/host_pq/dwh/input/GL/',      # folder holding IDAILY_NLF_<YYYYMMDD>
    'OUTPUT': '/host_pq/mis/output/report/lcr',
}
PATHS = {k: v.strip().rstrip('/') + '/' for k, v in PATHS.items()}

TEMPL_FILE =   '/host_pq/mis/input/textfile/PIBB_TEMPL.txt'
WALK_PATTERN = 'IDAILY_NLF_{yyyy}{mm}{dd}'       # flat file, no extension
CIS_PARQUET_ROOT = PATHS['CIS']
CIS_DEPOSIT_SOURCES = {
    'CISDP': ['cisr1sa', 'cisr1fd'],             # CISDP = SA + FD
    'CISCA': ['cisr1ca'],                        # CISCA = CA
}

INST = 'PIBB'
CONVERT_TREASURY_TO_MYR = False   # SAS only converts DCI/XAU; set True only if K1/K3 amounts are foreign currency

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
# Your previous Islamic code singled out 'BQD'. Confirm against the Islamic SAS.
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

# !! PLACEHOLDER RATES (SAS reads real ones from FORATE / $FORATE.). Affects gold (XAU) conversion.
FX_RATES_ARE_PLACEHOLDER = True
FX_RATES = {'MYR': 1.0, 'USD': 4.0, 'SGD': 3.0, 'HKD': 0.5, 'AUD': 3.0,
            'JPY': 0.03, 'XAU': 200.0, 'GBP': 5.0, 'EUR': 4.5, 'CNY': 0.6}


# =============================================================================
# SMALL HELPERS
# =============================================================================
SAS_EPOCH = date(1960, 1, 1)


def require(cond, msg):
    """Mandatory-input check: aborts unless TEST_MODE. Returns cond."""
    if not cond:
        print(f"  !! {msg}")
        if not TEST_MODE:
            raise SystemExit(f"ABORT: {msg}")
    return bool(cond)


def _txt(v):
    return '' if v is None else str(v).strip()


def _key(v):
    """Normalise an account/ID so 123, 123.0 and '123 ' match."""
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


def years_ge_1(d0, d1):
    try:
        anniv = d0.replace(year=d0.year + 1)
    except ValueError:
        anniv = d0.replace(year=d0.year + 1, day=28)
    return d1 >= anniv


def sas_round_k(x):
    """ABS(ROUND(x/1000, .01)), SAS half-away-from-zero."""
    return math.floor(abs(x) / 1000 * 100 + 0.5) / 100


def warn_missing_columns(df, expected, context):
    missing = [c for c in expected if c not in df.columns]
    if missing:
        print(f"    !! WARNING [{context}]: columns not found: {missing} "
              f"(default to 0/''/None). Available: {df.columns}")


def read_sas_file(filepath, columns=None):
    """pyreadstat -> polars, lowercase columns. Raises on failure."""
    if columns:
        df, _ = pyreadstat.read_sas7bdat(str(filepath), usecols=[c.upper() for c in columns])
    else:
        df, _ = pyreadstat.read_sas7bdat(str(filepath))
    print(f"    Read {os.path.basename(str(filepath))} ({len(df):,} rows, {len(df.columns)} columns)")
    pdf = pl.from_pandas(df)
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
# REPORT DATE
# =============================================================================
def get_report_date(override=None):
    """SAS takes REPTDATE from DEPOSIT.REPTDATE; here: --date / LCR_REPTDATE / today-1."""
    override = override or os.environ.get('LCR_REPTDATE')
    if override:
        reptdate = datetime.strptime(override, '%Y-%m-%d').date()
    else:
        reptdate = date.today() - timedelta(days=1)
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
def process_cis_equity(rep_date):
    """
    Reads CIS_CUST_DAILY.parquet and returns equity account records.

    Uses PyArrow to read + filter (bypasses a Polars Parquet panic
    'mid > len' that occurs on this file with the installed Polars version).
    Converted to a Polars DataFrame afterwards so the rest of the function
    is unchanged.
    """
    import pyarrow.parquet as pq
    import pyarrow.compute as pc
    import pyarrow as pa

    y, m, d = rep_date['year'], rep_date['month'], rep_date['day_of_month']
    candidates = [
        f"{CIS_PARQUET_ROOT}year={y}/month={m:02d}/day={d:02d}/CIS_CUST_DAILY.parquet",
        f"{CIS_PARQUET_ROOT}year={y}/month={m}/day={d}/CIS_CUST_DAILY.parquet",
    ]
    cis_file = next((c for c in candidates if os.path.exists(c)), None)
    if not require(cis_file is not None, f"CIS parquet not found. Tried: {candidates}"):
        return []
    print(f"  Using CIS file: {cis_file}")

    # --- Inspect schema with PyArrow (cheap, no data read) -----------------
    pf = pq.ParquetFile(cis_file)
    arrow_schema = pf.schema_arrow
    raw_names = [f.name for f in arrow_schema]
    lower_to_orig = {n.lower(): n for n in raw_names}
    low = [n.lower() for n in raw_names]

    need = ['acctcode', 'prisec', 'acctno', 'custno',
            'aliaskey', 'alias', 'custname', 'newic']
    requested = [lower_to_orig[c] for c in need if c in lower_to_orig]

    if not require('acctcode' in lower_to_orig and 'prisec' in lower_to_orig,
                   f"CIS parquet lacks acctcode/prisec. Columns: {low}"):
        return []

    has_newic = 'newic' in lower_to_orig

    acct_col = lower_to_orig['acctcode']
    pris_col = lower_to_orig['prisec']

    # --- Read + filter with PyArrow (streams row groups, low memory) -------
    kept_batches = []                 # list of pyarrow.RecordBatch
    total_read = 0
    total_kept = 0
    for batch in pf.iter_batches(columns=requested, batch_size=500_000):
        total_read += batch.num_rows

        # acctcode (string) stripped == 'EQC'
        acct_arr = batch.column(acct_col)
        try:
            acct_utf8 = pc.cast(acct_arr, 'utf8')
        except Exception:
            acct_utf8 = acct_arr
        eqc_mask = pc.equal(
            pc.utf8_trim_whitespace(acct_utf8),
            'EQC'
        )

        # prisec numeric == 901 (handle string/float/int)
        pris_arr = batch.column(pris_col)
        try:
            pris_num = pc.cast(pris_arr, 'float64')
        except Exception:
            pris_num = pris_arr
        pris_mask = pc.equal(pris_num, 901)          # plain literal, auto-broadcast

        mask = pc.and_(eqc_mask, pris_mask)

        filtered = batch.filter(mask)
        n_keep = filtered.num_rows
        total_kept += n_keep
        if n_keep:
            kept_batches.append(filtered)            # keep RecordBatch

    print(f"    CIS rows scanned: {total_read:,}  ->  kept (EQC/901): {total_kept:,}")

    if not kept_batches:
        print("    CIS equity rows after filter: 0")
        return []

    # Build a single Table from the kept RecordBatches (correct API)
    table = pa.Table.from_batches(kept_batches)
    df = pl.from_arrow(table)

    # Normalise to lowercase column names (match original behaviour)
    ren = {c: c.lower() for c in df.columns if c != c.lower()}
    if ren:
        df = df.rename(ren)

    # Ensure the expected columns exist (default nulls) so downstream code is safe
    for c in need:
        if c not in df.columns:
            df = df.with_columns(pl.lit(None).alias(c))

    print(f"    CIS equity rows after filter: {len(df):,}")

    # --- Build records (same as original) ----------------------------------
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
# CORE BANKING (LCR.FD / SA / CA / FCYCA)
# =============================================================================
def process_core_banking(rep_date):
    records = []
    default_bic = {'fd': '95317', 'sa': '95312', 'ca': '95313', 'fcyca': '96313'}

    for tbl in ('fd', 'sa', 'ca', 'fcyca'):
        name = f"{tbl}{rep_date['day']}.sas7bdat"
        fp = find_dated(PATHS['LCR'], name, rf'^{tbl}\d+\.sas7bdat$')
        if not require(fp is not None, f"Banking file {name} not found in {PATHS['LCR']}"):
            continue
        df = read_sas_file(fp)
        warn_missing_columns(df, ['bnmcode', 'amount', 'curcode', 'custcd', 'acctno',
                                  'rem30d', 'remmth'], f'banking:{tbl}')

        for row in df.iter_rows(named=True):
            custcd = row.get('custcd')
            if custcd is None:
                custcd = row.get('custcdx')
            cust = cust_category(custcd)

            remmth = row.get('remmth')
            rem30d = row.get('rem30d')
            if rem30d is None:
                rem30d = remmth
            if rem30d is not None and remmth is not None and rem30d > 1 and remmth > 1:
                rem30d = remmth                                   # 15-2370

            bnm = row.get('bnmcode')
            bic = bnm[:5] if bnm else default_bic[tbl]
            if bic == '95317' and _int_or_none(row.get('product')) in MGIA_PRODUCTS:
                bic = '95315'

            records.append({
                'src': f'banking_{tbl}',
                'bic': bic,
                'bnmcode': f"{bic}{cust}020000Y",
                'cmmcode': f"{bic}{cust}{cmmfmt(remmth)}0000Y",
                'cur': row.get('curcode') or 'MYR',
                'amt': row.get('amount') or 0,
                'acctno': _key(row.get('acctno')),
                'custno': row.get('custno'),
                'custcd': custcd, 'cust': cust,
                'rem30d': rem30d, 'remmth': remmth,
                'ecp': '00',
                'product': row.get('product'),
                'billerind': row.get('billerind'), 'pbmerch': row.get('pbmerch'),
                'intrate': row.get('intrate'), 'oprrate': row.get('oprrate'),
                'source': row.get('source'),
                'dtsigned': sas_date_to_pydate(row.get('dtsigned')),
                'intplan': row.get('intplan'), 'sme_tag': row.get('sme_tag'),
                'fdhold': row.get('fdhold'), 'trx': row.get('trx'),
                'sign': '',
            })
    return records


# =============================================================================
# CIS INFO, LCR_ECP, LCRM.SME
# =============================================================================
def process_cis_info(rep_date):
    """{acctno_key: (custno, newic, oldic, custname)} for SECCUST='901'."""
    records = {}
    keep = ['acctno', 'custno', 'seccust', 'newic', 'oldic', 'custname']
    for deptype, prefixes in CIS_DEPOSIT_SOURCES.items():
        for prefix in prefixes:
            name = f"{prefix}{rep_date['rptdt']}.sas7bdat"
            fp = find_dated(PATHS[deptype], name, rf'^{prefix}\d{{6}}\.sas7bdat$')
            if not require(fp is not None, f"CIS file {name} not found in {PATHS[deptype]}"):
                continue
            try:
                df = read_sas_file(fp, keep)
            except Exception:
                df = read_sas_file(fp)
            if 'seccust' not in df.columns:
                require(False, f"[{prefix}] 'seccust' not found. Columns: {df.columns}")
                continue
            if df['seccust'].dtype in (pl.Utf8, pl.String):
                df = df.filter(pl.col('seccust').str.strip_chars() == '901')
            else:
                df = df.filter(pl.col('seccust').cast(pl.Float64, strict=False) == 901)
            n0 = len(records)
            for a, c, n, o, nm in zip(col_list(df, 'acctno'), col_list(df, 'custno'),
                                      col_list(df, 'newic'), col_list(df, 'oldic'),
                                      col_list(df, 'custname')):
                k = _key(a)
                if k and k != '0':
                    records[k] = (c, n, o, nm)
            print(f"    [{prefix}] {len(df):,} rows SECCUST=901 (+{len(records) - n0:,} accounts)")
    return records


def process_ecp():
    """LIST.LCR_ECP, NODUPKEY BY ACCTNO -> {acctno_key: (ecp, oprrate)}."""
    records = {}
    files = list_ci(PATHS['LIST'], r'^lcr_ecp.*\.sas7bdat$')
    if not require(bool(files), f"lcr_ecp*.sas7bdat not found in {PATHS['LIST']}"):
        return records
    for f in files:
        df = read_sas_file(os.path.join(PATHS['LIST'], f))
        warn_missing_columns(df, ['acctno', 'ecp', 'oprrate'], 'LCR_ECP')
        for a, e, o in zip(col_list(df, 'acctno'), col_list(df, 'ecp'), col_list(df, 'oprrate')):
            k = _key(a)
            if k and k != '0' and k not in records:
                records[k] = (_key(e), o)
    return records


def process_sme():
    """LCRM.SME -> {acctno_key: sme_tag}."""
    records = {}
    files = list_ci(PATHS['LCRM'], r'^sme\.sas7bdat$')
    if not require(bool(files), f"sme.sas7bdat not found in {PATHS['LCRM']}"):
        return records
    df = read_sas_file(os.path.join(PATHS['LCRM'], files[0]))
    warn_missing_columns(df, ['acctno', 'sme_tag'], 'LCRM.SME')
    for a, t in zip(col_list(df, 'acctno'), col_list(df, 'sme_tag')):
        k = _key(a)
        if k and k != '0' and k not in records:
            records[k] = _txt(t)
    return records


# =============================================================================
# TREASURY: KTBLALL -> records -> ALLEQU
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
# BANKING: enrichment, thresholds, insurance split, FD step
# =============================================================================
def enhance_banking(banking_records, cis_info, ecp_dict, sme_dict, rep_date, toticeq_fn):
    rep = rep_date['date']
    m_cis = m_ecp = m_sme = 0

    for r in banking_records:
        key = r['acctno']
        ci = cis_info.get(key)
        if ci:
            m_cis += 1
            custno, newic, oldic, cname = ci
            r['newic'], r['oldic'], r['custname'] = newic, oldic, cname
            if custno:
                r['custno'] = custno
        e = ecp_dict.get(key)
        if e:
            m_ecp += 1
            r['ecp'] = e[0] or '00'
            if e[1] is not None:
                r['oprrate'] = e[1]
        s = sme_dict.get(key)
        if s is not None:
            m_sme += 1
            r['sme_tag'] = s

        ecp = r['ecp'] or '00'
        if ecp == '01':
            ecp = '01' if (r['intrate'] or 0) < (r['oprrate'] or 0) else '00'
        if r['billerind'] == 'Y' or r['pbmerch'] == 'Y':
            ecp = '01'
        r['ecp'] = ecp

        if (r['product'] in PRODUCT_SIGN_R or r['intplan'] in INTPLAN_SIGN_R or
                (r['source'] != 'PGD' and r['dtsigned'] and years_ge_1(r['dtsigned'], rep))):
            r['sign'] = 'R '

        if _int_or_none(r['custno']) in SPECIAL_CUSTNO_39:
            r['cust'] = '39'

        if r['cur'] == 'XAU':
            r['bic'] = '9531X'
            r['bnmcode'] = f"9531X{r['cust']}100000Y"
            r['cmmcode'] = f"9531X{r['cust']}{cmmfmt(r['remmth'])}0000Y"
            r['amt'] = r['amt'] * FX_RATES.get('XAU', 200.0)
            r['cur'] = 'MYR'

    n = len(banking_records)
    print(f"    Banking matched to CIS info: {m_cis:,} of {n:,}")
    print(f"    Banking matched to LCR_ECP:  {m_ecp:,} of {n:,}")
    print(f"    Banking matched to LCRM.SME: {m_sme:,} of {n:,}")

    # ICGRP: SAS takes it from LCRM.TRNSCISIC (not available) -> NEWIC/OLDIC; accounts with no
    # ID get their own group instead of being lumped into one blank group.
    totals = defaultdict(float)
    for r in banking_records:
        raw = r.get('newic') or r.get('oldic') or ''
        icgrp = str(raw).replace(' ', '') if raw else ''
        if not icgrp:
            icgrp = 'ACCT' + r['acctno']
        r['icgrp'] = icgrp
        totals[icgrp] += r['amt']

    toticeq = toticeq_fn()
    for r in banking_records:
        icgrp = r['icgrp']
        r['toticbal'] = totals[icgrp]
        totdpbal = r['toticbal'] + toticeq.get(icgrp, 0)
        code = r['bnmcode']
        cn = _int_or_none(r['custno'])

        if (cn not in EXCLUDE_CUSTNO and code[5:7] == '29') or _int_or_none(r['custcd']) in (72, 73, 74):
            if totdpbal < 5000000:
                r['bnmcode'] = f"{r['bic']}19{code[7:]}"
                r['cmmcode'] = f"{r['bic']}19{r['cmmcode'][7:]}"
        elif code[5:7] == '19' and r.get('sme_tag') == 'N':
            if totdpbal >= 5000000:
                r['bnmcode'] = f"{r['bic']}29{code[7:]}"
                r['cmmcode'] = f"{r['bic']}29{r['cmmcode'][7:]}"

        if r['bnmcode'][5:7] in ('08', '19') and r['bic'] != '9531X':
            if r.get('trx') == 1:
                tag = '01'
            elif r.get('sign') in ('R', 'R '):
                tag = '02'
            else:
                tag = '03'
            r['bnmcode'] = r['bnmcode'][:7] + tag + '0000Y'

        if r['bic'] in ('95313', '96313'):
            r['bnmcode'] = r['bnmcode'][:9] + r['ecp'] + '00Y'
            r['cmmcode'] = r['cmmcode'][:9] + r['ecp'] + '00Y'
    return banking_records


def apply_insurance_split(records):
    out = []
    for r in records:
        tot = r.get('toticbal') or 0
        if tot > 250000:
            if r['bnmcode'][5:7] in ('29', '39') and r.get('ecp') != '01':
                r1 = dict(r)
                r1['bnmcode'] = r['bnmcode'][:7] + '10' + r['bnmcode'][9:14]
                out.append(r1)
            else:
                cur = r['amt']
                ins = (cur / tot) * 250000
                r1 = dict(r)
                r1['amt'] = ins
                out.append(r1)
                r2 = dict(r)
                r2['amt'] = cur - ins
                r2['bnmcode'] = r['bnmcode'][:7] + '10' + r['bnmcode'][9:14]
                out.append(r2)
        else:
            out.append(r)
    return out


def apply_fd_step(records):
    """FD family: <=1 / >1 day split on REM30D; pledged FD -> item '20'."""
    out, fdhold = [], []
    for r in records:
        if r['bic'] in FD_BICS:
            r = dict(r)
            r['bnmcode'] = r['bnmcode'][:9] + ('0100Y' if (r.get('rem30d') or 0) <= 1 else '0200Y')
            if r.get('fdhold') == 'Y':
                fdhold.append({'bnmcode': r['bnmcode'], 'cur': r['cur'], 'amt': r['amt']})
                r['bnmcode'] = r['bnmcode'][:7] + '20' + r['bnmcode'][9:14]
        out.append(r)
    return out, fdhold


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


def build_deposit_cells(banking_rows, treasury_rows):
    mni, equ = defaultdict(float), defaultdict(float)
    for r in banking_rows:
        mni[(r['bnmcode'], r['cur'])] += r['amt'] or 0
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


def build_fdhold(rows):
    agg = defaultdict(float)
    for r in rows:
        item = lcrcdmni_fmt(r['bnmcode'][5:9]).strip()
        if not item:
            continue
        name = ('FDPLEDGE' if r['cur'] == 'MYR' else 'FXPLEDGE') + \
               ('1' if r['bnmcode'][9:11] == '01' else '2')
        agg[(item, name)] += r['amt'] or 0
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
    DLM = '\x05'
    path = f"{PATHS['OUTPUT']}lcr{rep_date['day']}.txt"
    template = template_rows(rows, templ)

    def num(v):
        return ('.' if v is None else f"{v:,.2f}").rjust(20)

    with open(path, 'w') as f:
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
    print(f"  ✓ text report -> {path}")


def write_lcr_sas7bdat(rows, templ, rep_date):
    """Optional: same table as lcr<DD>.sas7bdat through saspy (Python cannot write sas7bdat itself)."""
    if not WRITE_SAS7BDAT:
        return
    try:
        import saspy
        import pandas as pd
    except ImportError as e:
        print(f"  !! sas7bdat output skipped (saspy/pandas not available: {e})")
        return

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
    out_name = f"lcr{rep_date['day']}"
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
            print(f"  !! SAS ERROR while writing {out_name}.sas7bdat:\n{log}")
        else:
            print(f"  ✓ sas7bdat -> {out_dir}/{out_name}.sas7bdat")
    except Exception as e:
        print(f"  !! sas7bdat output failed: {e}")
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
    if missing:
        raise SystemExit("ABORT: input folder(s) missing:\n  " + "\n  ".join(missing))


def main(date_override=None):
    print("=" * 60)
    print("EIIDLCRM - BNM LCR Reporting (Islamic Banking, PIBB)")
    print("=" * 60)
    if TEST_MODE:
        print("*** TEST MODE (LCR_TEST=1): fallbacks and relaxed checks are ON ***")
    if FX_RATES_ARE_PLACEHOLDER:
        print("*** WARNING: FX_RATES are placeholders - gold (XAU) amounts are NOT real ***")

    check_paths()
    rep_date = get_report_date(date_override)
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
            dist_file = f"{PATHS['OUTPUT']}kalmliq_dist{rep_date['day']}.csv"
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
    banking_records = process_core_banking(rep_date)
    print(f"  Banking records: {len(banking_records):,}")

    print("\n6. CIS deposit info...")
    cis_info = process_cis_info(rep_date)
    print(f"  CIS info accounts: {len(cis_info):,}")

    print("\n7. LCR_ECP...")
    ecp_dict = process_ecp()
    print(f"  ECP accounts: {len(ecp_dict):,}")

    print("\n8. LCRM.SME...")
    sme_dict = process_sme()
    print(f"  SME accounts: {len(sme_dict):,}")

    require(bool(treasury_records), "No treasury (K1/K3) records - refusing to write a partial report")
    require(bool(banking_records), "No banking records - refusing to write a partial report")
    require(bool(templ_records), "TEMPL empty - cannot lay out the report")

    print("\n" + "=" * 60 + "\nPROCESSING\n" + "=" * 60)

    print("\nTreasury (ALLEQU)...")
    enhanced_treasury = build_enhanced_treasury(treasury_records, utsas_dict)

    def toticeq_fn():
        tot = defaultdict(float)
        for t in enhanced_treasury:
            if t['bic'][2:5] in ('810', '820', '830', '83X', '840', '850') and t['icgrp']:
                tot[t['icgrp']] += t['amt']
        return tot

    print("\nBanking enrichment...")
    enhanced_banking = enhance_banking(banking_records, cis_info, ecp_dict, sme_dict,
                                       rep_date, toticeq_fn)

    print("\nInsurance split / FD step...")
    banking_split = apply_insurance_split(enhanced_banking)
    banking_final, fdhold_rows = apply_fd_step(banking_split)
    print(f"  Banking after split/FD step: {len(banking_final):,} records "
          f"({len(fdhold_rows):,} pledged FD rows)")

    print("\nGenerating LCR report...")
    cells = build_deposit_cells(banking_final, enhanced_treasury)
    rows = assemble_rows(cells, build_fdhold(fdhold_rows), build_gl(walk_records))
    write_lcr_report(rows, templ_records, rep_date)
    write_lcr_sas7bdat(rows, templ_records, rep_date)

    print("\n" + "=" * 60 + "\nSUMMARY (RM'000)\n" + "=" * 60)
    by_src = defaultdict(float)
    for r in enhanced_treasury:
        by_src[r['src']] += r['amt']
    for r in banking_final:
        by_src[r['src']] += r['amt']
    print(f"\nTotal: RM {sum(by_src.values()) / 1000:,.0f}K\n\nBy source:")
    for s, a in sorted(by_src.items(), key=lambda x: -x[1]):
        print(f"  {s}: RM {a / 1000:,.0f}K")

    print("\n" + "=" * 60 + "\n✓ EIIDLCRM Complete\n" + "=" * 60)
    return 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="BNM LCR report (Islamic, PIBB)")
    ap.add_argument('--date', help="report date YYYY-MM-DD (default: today - 1)")
    args = ap.parse_args()
    try:
        sys.exit(main(args.date))
    except SystemExit:
        raise
    except Exception:
        traceback.print_exc()
        sys.exit(1)

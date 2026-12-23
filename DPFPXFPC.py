"""
EIBDLCRM.py - BNM LCR (Liquidity Coverage Ratio) Reporting, Conventional Banking

Python port of EIBDLCRM.sas.

Modules required in the same directory:
    KALMLIQ.py   (treasury / Kapiti: build_kalmliq)
    PBLCRFMT.py  (SAS PROC FORMAT equivalents for LCR)
    PBBELF.py    (format_ctype etc.)
Also needs: polars, pyreadstat, duckdb (KALMLIQ imports it at the top).

Run:
    python3 EIBDLCRM.py                      # report date = today - 1
    python3 EIBDLCRM.py --date 2026-12-19    # explicit report date (reruns)
    LCR_TEST=1 python3 EIBDLCRM.py           # TEST MODE (see below)

TEST MODE (env LCR_TEST=1) is for testing against old/mismatched data only:
  * if the dated input file is missing, the newest file with the same prefix is used
  * DCI deals are not filtered by "live on report date"
  * missing mandatory inputs only warn instead of aborting
Never use it for production.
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
from PBLCRFMT import (lcrcdequ_fmt, lcrcdmni_fmt, lcrcdmniopr_fmt, lcrcdgl_fmt,
                      colid_fmt, remfmt, cmmfmt)
from PBBELF import format_ctype


# =============================================================================
# CONFIGURATION
# =============================================================================
TEST_MODE = os.environ.get('LCR_TEST', '0') == '1'
ALLOW_TEST_FALLBACK = TEST_MODE          # newest-file fallback when dated file missing
DCI_TEST_IGNORE_DATES = TEST_MODE        # skip "live on report date" filter for DCI

PATHS = {
    'lcr':    '/host_pq/mis/input/lcr',
    'lcrm':   '/host_pq/mis/input/lcr/lcrm',        # not read by this program yet
    'cisdp':  '/dwh/rsd_cis',
    'cisca':  '/dwh/rsd_cis',
    'cis':    '/host_pq/cis/parquet',
    'dciwh':  '/dwh/dci',
    'equa':   '/dwh/eq_d',
    'bnmk':   '/exdwh/host/kapiti',
    'list':   '/exdwh/host/lcr/listdata',
    'templ':  '/host_pq/mis/input/textfile',
    'walk':  '/host_pq/dwh/input/GL',
    'output': '/host_pq/mis/output/report/lcr',
}
# strip stray spaces and guarantee one trailing '/' (several paths are concatenated)
PATHS = {k: v.strip().rstrip('/') + '/' for k, v in PATHS.items()}

CIS_PARQUET_ROOT = PATHS['cis']                      # .../year=YYYY/month=MM/day=DD/CIS_CUST_DAILY.parquet
CIS_DEPOSIT_SOURCES = {                              # PATHS key -> dated file prefixes
    'cisdp': ['cisr1sa', 'cisr1fd'],                 # CISDP = SA + FD
    'cisca': ['cisr1ca'],                            # CISCA = CA
}
WALK_PATTERN = 'DAILY_NLF_{yyyy}{mm}{dd}'            # flat file, no extension

inst = 'PBB'                                         # &INST
# SAS never converts K1/K3 AMOUNT to RM (only DCI and XAU use $FORATE.).
# Set True only if GWBALC / UTAMOC turn out to be foreign-currency amounts.
CONVERT_TREASURY_TO_MYR = False

# Customer category mappings (LCR)
cust_map = {
    '08': [76, 77, 78, 95, 96],
    '19': [41, 42, 43, 44, 46, 47, 48, 49, 51, 52, 53, 54, 65, 66, 67, 68, 69],
    '29': [0, 45, 57, 59, 60, 61, 62, 63, 64, 75, 79, 85, 86, 87, 88, 89, 98, 99],
    '39': [1, 71, 72, 73, 74, 90, 91, 92],
    '49': [2, 3, 7, 12, 81, 82, 83, 84],
    '59': [4, 5, 6, 13, 20] + list(range(30, 41)) + [17],
}
CUST_OF = {code: cat for cat, codes in cust_map.items() for code in codes}

SPECIAL_39 = {'KWSP', 'KWAP', 'KWAN', 'LEMTAB'}
SPECIAL_49 = {'AIM', 'PBL', 'PBLEUR', 'PBLNID', 'PBLUSD', 'PIVMYR', 'IPBB'}

SPECIAL_CUSTNO_39 = {4391161, 2115999, 12579649, 13468207, 14300254,
                     14675929, 15327497, 17104931, 12677444, 3703533,
                     5978659, 16185090, 2558344, 10819745}
EXCLUDE_CUSTNO = {14094942, 16557696, 3728510, 11335374, 16265490,
                  3523050, 11880426, 16771972, 15241330, 16500538}

PRODUCT_SIGN_R = {106, 151, 158, 97, 164, 201, 215}
INTPLAN_SIGN_R = (set(range(400, 420)) | set(range(600, 659)) | set(range(720, 741)) |
                  set(range(864, 891)) | set(range(941, 968)))

# !! PLACEHOLDER RATES. The SAS reads real rates from the FORATE library ($FORATE.).
# They change every DCI amount and the XAU (gold) conversion. Replace before production
# and set FX_RATES_ARE_PLACEHOLDER = False.
FX_RATES_ARE_PLACEHOLDER = True
FX_RATES = {
    'MYR': 1.0, 'USD': 4.0, 'SGD': 3.0, 'HKD': 0.5, 'AUD': 3.0,
    'JPY': 0.03, 'XAU': 200.0, 'GBP': 5.0, 'EUR': 4.5, 'CNY': 0.6,
}


# =============================================================================
# SMALL HELPERS
# =============================================================================
SAS_EPOCH = date(1960, 1, 1)


def require(cond, msg):
    """Mandatory-input check. Aborts the run unless in TEST_MODE. Returns cond."""
    if not cond:
        print(f"  !! {msg}")
        if not TEST_MODE:
            raise SystemExit(f"ABORT: {msg}")
    return bool(cond)


def _txt(v):
    return '' if v is None else str(v).strip()


def _key(v):
    """Normalise an account/ID value so 123, 123.0 and '123 ' all match."""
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
    """date / datetime / raw SAS serial (days since 1960-01-01) -> date."""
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
    """YRDIF(d0, d1, 'ACT/ACT') >= 1  <=>  d1 on/after the first anniversary of d0."""
    try:
        anniv = d0.replace(year=d0.year + 1)
    except ValueError:                       # 29 Feb
        anniv = d0.replace(year=d0.year + 1, day=28)
    return d1 >= anniv


def sas_round_k(x):
    """ABS(ROUND(x/1000, .01)) with SAS half-away-from-zero rounding."""
    return math.floor(abs(x) / 1000 * 100 + 0.5) / 100


def _normalize_columns(df):
    rename_map = {c: c.lower() for c in df.columns if c != c.lower()}
    return df.rename(rename_map) if rename_map else df


def warn_missing_columns(df, expected, context):
    missing = [c for c in expected if c not in df.columns]
    if missing:
        print(f"    !! WARNING [{context}]: columns not found: {missing} "
              f"(they will default to 0/''/None). Available: {df.columns}")


def read_sas_file(filepath, columns=None):
    """pyreadstat -> polars, lowercase column names. Raises on failure."""
    if columns:
        df, _ = pyreadstat.read_sas7bdat(str(filepath), usecols=[c.upper() for c in columns])
    else:
        df, _ = pyreadstat.read_sas7bdat(str(filepath))
    print(f"    Read {os.path.basename(str(filepath))} ({len(df):,} rows, {len(df.columns)} columns)")
    return _normalize_columns(pl.from_pandas(df))


def list_ci(folder, regex):
    """Case-insensitive regex listing of a folder (sorted)."""
    rx = re.compile(regex, re.I)
    try:
        return sorted(f for f in os.listdir(folder) if rx.match(f))
    except OSError as e:
        print(f"    !! Cannot list {folder}: {e}")
        return []


def find_dated(folder, exact_name, fallback_regex=None):
    """Exact (case-insensitive) file name for the report date. In TEST_MODE only,
    falls back to the newest file matching fallback_regex."""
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
# KALMLIQ INPUT OVERRIDE: read Kapiti files as sas7bdat (KALMLIQ.py unchanged)
# =============================================================================
def _read_sas_kapiti_sas7bdat(path):
    """Replacement for KALMLIQ._read_sas_kapiti: sas7bdat via pyreadstat,
    UPPERCASE column names, raw SAS date serials converted to dates."""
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
    """REPTDATE data step + NOWK/REPTMON/REPTDAY/RPTDT macro variables.
    SAS takes REPTDATE from DEPOSIT.REPTDATE; here: --date / LCR_REPTDATE / today-1."""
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
    """%REMMTH macro. Day-of-month is capped to the days of the REPORT month (as in SAS)."""
    if matdt <= reptdate:
        return 0.1, 0
    rp_days = days_in_month[reptdate.month - 1]
    md_day = min(matdt.day, rp_days)
    remmth = ((matdt.year - reptdate.year) * 12 + (matdt.month - reptdate.month)
              + (md_day - reptdate.day) / rp_days)
    rem30d = (matdt - reptdate).days / 30
    return remmth, rem30d


# =============================================================================
# WALK (GL feed) / TEMPL (report template)
# =============================================================================
def read_walk_file(filepath):
    """WALK: @002 SET_ID $19.  @042 AMOUNT COMMA20.2  @062 SIGN $1.
    IF SIGN='' THEN AMOUNT=-AMOUNT. ITEM = PUT(SET_ID,$LCRCDGL.)."""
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
                            'item': lcrcdgl_fmt(set_id).strip()})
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
    walk_fp = find_dated(PATHS['walk'], walk_name, r'^DAILY_NLF_?\d{8}$')
    if require(walk_fp is not None, f"WALK file {walk_name} not found in {PATHS['walk']}"):
        print(f"    Using WALK file: {walk_fp}")
        walk_records = read_walk_file(walk_fp)

    templs = list_ci(PATHS['templ'], r'^PBB_TEMPL.*\.txt$')
    if require(bool(templs), f"TEMPL.TXT not found in {PATHS['templ']}"):
        templ_records = read_templ_file(os.path.join(PATHS['templ'], templs[0]))

    return walk_records, templ_records


# =============================================================================
# DCI
# =============================================================================
def process_dci(rep_date):
    """DCI data step: DCIWH.DCID<MON><DAY>."""
    records = []
    name = f"dcid{rep_date['year']}{rep_date['mon']}{rep_date['day']}.sas7bdat"
    fp = find_dated(PATHS['dciwh'], name, r'^dcid\d{4}\.sas7bdat$')
    if not require(fp is not None, f"DCI file {name} not found in {PATHS['dciwh']}"):
        return records

    df = read_sas_file(fp)
    need = ['matdt', 'startdt', 'invamt', 'invcurr']
    missing = [c for c in need if c not in df.columns]
    if missing:
        require(False, f"DCI columns missing: {missing}. Available: {df.columns}")
        return records

    rep = rep_date['date']
    n_live = 0
    for matdt_v, startdt_v, invamt_v, invcurr_v, cust_v, prod_v, tkt_v in zip(
            col_list(df, 'matdt'), col_list(df, 'startdt'), col_list(df, 'invamt'),
            col_list(df, 'invcurr'), col_list(df, 'custcode'), col_list(df, 'product'),
            col_list(df, 'ticketno')):
        matdt = sas_date_to_pydate(matdt_v)
        startdt = sas_date_to_pydate(startdt_v)
        if not (matdt and startdt):
            continue
        live = matdt > rep and startdt <= rep
        n_live += live
        if not (live or DCI_TEST_IGNORE_DATES):
            continue

        if (matdt - rep).days < 8:
            remmth, rem30d = 0.1, None
        else:
            remmth, rem30d = calculate_remaining_months(matdt, rep, rep_date['days_in_month'])

        invccy = _txt(invcurr_v).upper() or 'MYR'
        invamt = invamt_v or 0
        invamt = round(invamt) if invccy == 'JPY' else round(invamt, 2)
        amount = invamt * FX_RATES.get(invccy, 1.0)
        part = '95' if invccy == 'MYR' else '96'
        cust_n = _int_or_none(cust_v)

        records.append({
            'src': 'dci',
            'bnmcode': f"{part}32900{remfmt(remmth)}0000Y",
            'cur': invccy, 'amt': amount,
            'custfiss': f"{cust_n:02d}" if cust_n is not None else None,
            'dealtype': _txt(prod_v), 'dealref': _txt(tkt_v),
            'custno': '', 'utctp': '',
            'remmth': remmth, 'rem30d': rem30d, 'ori30d': 0,
        })
    print(f"    DCI rows live on {rep}: {n_live} of {len(df)}")
    return records


# =============================================================================
# UTSAS (EQUA.UTMS / UTFX / UTRP)
# =============================================================================
def process_utsas(rep_date):
    records = []
    utvar = ['dealref', 'dealtype', 'custfiss', 'custno', 'custname', 'custeqno', 'custid']
    for prefix in ('utms', 'utfx', 'utrp'):
        name = f"{prefix}{rep_date['rptdt']}.sas7bdat"
        fp = find_dated(PATHS['equa'], name, rf'^{prefix}\d{{6}}\.sas7bdat$')
        if not require(fp is not None, f"UTSAS file {name} not found in {PATHS['equa']}"):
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
# CIS EQUITY (hive-partitioned parquet) -> CISEQ
# =============================================================================
def process_cis_equity(rep_date):
    y, m, d = rep_date['year'], rep_date['month'], rep_date['day_of_month']
    candidates = [
        f"{CIS_PARQUET_ROOT}year={y}/month={m:02d}/day={d:02d}/CIS_CUST_DAILY.parquet",
        f"{CIS_PARQUET_ROOT}year={y}/month={m}/day={d}/CIS_CUST_DAILY.parquet",
    ]
    cis_file = next((c for c in candidates if os.path.exists(c)), None)
    if not require(cis_file is not None,
                   f"CIS parquet not found. Tried: {candidates}"):
        return []
    print(f"  Using CIS file: {cis_file}")

    lf = pl.scan_parquet(cis_file, hive_partitioning=False)
    try:
        names = lf.collect_schema().names()
    except AttributeError:
        names = lf.columns
    ren = {c: c.lower() for c in names if c != c.lower()}
    if ren:
        lf = lf.rename(ren)
    low = [c.lower() for c in names]
    need = ['acctcode', 'prisec', 'acctno', 'custno', 'aliaskey', 'alias', 'custname', 'newic']
    cols = [c for c in need if c in low]
    if not require('acctcode' in cols and 'prisec' in cols,
                   f"CIS parquet lacks acctcode/prisec. Columns: {low}"):
        return []
    has_newic = 'newic' in cols

    # only the filtered rows / needed columns are materialised (file has ~33M rows)
    df = (lf.select(cols)
            .filter((pl.col('acctcode').cast(pl.Utf8).str.strip_chars() == 'EQC') &
                    (pl.col('prisec').cast(pl.Float64, strict=False) == 901))
            .collect())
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
# CORE BANKING (LCR.FD / SA / CA / FCYCA)
# =============================================================================
def process_core_banking(rep_date):
    records = []
    default_bic = {'fd': '95311', 'sa': '95312', 'ca': '95313', 'fcyca': '96313'}

    for tbl in ('fd', 'sa', 'ca', 'fcyca'):
        name = f"{tbl}{rep_date['day']}.sas7bdat"
        fp = find_dated(PATHS['lcr'], name, rf'^{tbl}\d+\.sas7bdat$')   # never matches fdhold
        if not require(fp is not None, f"Banking file {name} not found in {PATHS['lcr']}"):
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

            records.append({
                'src': f'banking_{tbl}',
                'bic': bic,
                'bnmcode': f"{bic}{cust}020000Y",
                'cmmcode': f"{bic}{cust}{cmmfmt(remmth)}0000Y",
                'cur': row.get('curcode') or 'MYR',
                'amt': row.get('amount') or 0,
                'acctno': _key(row.get('acctno')),
                'custno': row.get('custno'),
                'custcd': custcd,
                'cust': cust,
                'rem30d': rem30d,
                'remmth': remmth,
                'ecp': '00',
                'product': row.get('product'),
                'billerind': row.get('billerind'),
                'pbmerch': row.get('pbmerch'),
                'intrate': row.get('intrate'),
                'oprrate': row.get('oprrate'),
                'source': row.get('source'),
                'dtsigned': sas_date_to_pydate(row.get('dtsigned')),
                'intplan': row.get('intplan'),
                'sme_tag': row.get('sme_tag'),
                'fdhold': row.get('fdhold'),
                'trx': row.get('trx'),
                'sign': '',
            })
    return records


# =============================================================================
# CIS INFO (CISDP = cisr1sa + cisr1fd, CISCA = cisr1ca)  and  LCR_ECP
# =============================================================================
def process_cis_info(rep_date):
    """Returns {acctno_key: (custno, newic, oldic, custname)} for SECCUST='901'."""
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
            except Exception:                     # usecols fails if a column is absent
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
    """LIST.LCR_ECP, NODUPKEY BY ACCTNO (first row kept) -> {acctno_key: (ecp, oprrate)}."""
    records = {}
    files = list_ci(PATHS['list'], r'^lcr_ecp.*\.sas7bdat$')
    if not require(bool(files), f"lcr_ecp*.sas7bdat not found in {PATHS['list']}"):
        return records
    for f in files:
        df = read_sas_file(os.path.join(PATHS['list'], f))
        warn_missing_columns(df, ['acctno', 'ecp', 'oprrate'], 'LCR_ECP')
        for a, e, o in zip(col_list(df, 'acctno'), col_list(df, 'ecp'), col_list(df, 'oprrate')):
            k = _key(a)
            if k and k != '0' and k not in records:
                records[k] = (_key(e), o)
    return records


# =============================================================================
# TREASURY: KTBLALL -> records, ALLEQU
# =============================================================================
def find_kapiti_file(prefix, rep_date):
    name = f"{prefix}{rep_date['mon']}{rep_date['nowk']}.sas7bdat"
    return find_dated(PATHS['bnmk'], name, rf'^{prefix}\d{{3}}\.sas7bdat$')


def ktbl_to_records(ktbl, rep_date):
    """KTBLALL -> record dicts. Field mapping follows the SAS RENAMEs:
       K1: GWCCY=CURCODE GWDLP=DEALTYPE GWDLR=DEALREF GWC2R=CUSTFISS
       K3: UTCCY=CURCODE UTSTY=DEALTYPE UTDLR=DEALREF UTCUS=CUSTNO"""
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
        # ASSUMPTION: ORI30D = original tenor in months-ish ((MATDT-ISSDT)/30);
        # the SAS KALMLIQ definition was not available - confirm.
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
    """UTSAS: merge CISEQ by ACCTNO, then NODUPKEY BY DEALREF (first kept)."""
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
        if bic == '95830' and _txt(r.get('dealtype')) in ('BCQ', 'BCT', 'BCW'):
            bic = '9583X'
        bnmcode = f"{bic}{cust}{remfmt(rem30d)}0000Y"
        cmmcode = f"{bic}{cust}{cmmfmt(remmth)}0000Y"

        if cno in SPECIAL_49 and cust == '49' and bic in ('95840', '96840'):   # 15-1789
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
def enhance_banking(banking_records, cis_info, ecp_dict, rep_date, toticeq_fn):
    rep = rep_date['date']
    m_cis = m_ecp = 0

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

        ecp = r['ecp'] or '00'
        if ecp == '01':
            ecp = '01' if (r['intrate'] or 0) < (r['oprrate'] or 0) else '00'
        if r['billerind'] == 'Y' or r['pbmerch'] == 'Y':
            ecp = '01'                                            # 16-2778 etc.
        r['ecp'] = ecp

        if (r['product'] in PRODUCT_SIGN_R or r['intplan'] in INTPLAN_SIGN_R or
                (r['source'] != 'PGD' and r['dtsigned'] and years_ge_1(r['dtsigned'], rep))):
            r['sign'] = 'R '                                      # 17-2949/4521

        cn = _int_or_none(r['custno'])
        if cn in SPECIAL_CUSTNO_39:
            r['cust'] = '39'
            # re-code BEFORE the XAU / threshold steps read BNMCODE (SAS builds BNMCODE after this override)
            r['bnmcode'] = f"{r['bic']}{r['cust']}{r['bnmcode'][7:]}"
            r['cmmcode'] = f"{r['bic']}{r['cust']}{r['cmmcode'][7:]}"

        if r['cur'] == 'XAU':
            r['bic'] = '9531X'
            r['bnmcode'] = f"9531X{r['cust']}100000Y"
            r['cmmcode'] = f"9531X{r['cust']}{cmmfmt(r['remmth'])}0000Y"
            r['amt'] = r['amt'] * FX_RATES.get('XAU', 200.0)
            r['cur'] = 'MYR'

    print(f"    Banking rows matched to CIS info: {m_cis:,} of {len(banking_records):,}")
    print(f"    Banking rows matched to LCR_ECP:  {m_ecp:,} of {len(banking_records):,}")

    # ICGRP / TOTICBAL (SAS takes ICGRP from LCRM.TRNSCISIC - not available, so NEWIC/OLDIC).
    # Accounts with no ID get their own group so they are not lumped into one blank group.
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
            if totdpbal < 5000000:                                # 15-1076
                r['bnmcode'] = f"{r['bic']}19{code[7:]}"
                r['cmmcode'] = f"{r['bic']}19{r['cmmcode'][7:]}"
        elif code[5:7] == '19' and r.get('sme_tag') == 'N':       # 16-4512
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

        if r['bic'] in ('95313', '96313'):                        # operational deposit
            r['bnmcode'] = r['bnmcode'][:9] + r['ecp'] + '00Y'
            r['cmmcode'] = r['cmmcode'][:9] + r['ecp'] + '00Y'
    return banking_records


def apply_insurance_split(records):
    """Proportion insured/uninsured at RM250K per ICGRP (SAS: TOTICBAL > 250000)."""
    out = []
    for r in records:
        tot = r.get('toticbal') or 0
        if tot > 250000:
            if r['bnmcode'][5:7] in ('29', '39') and r.get('ecp') != '01':
                r1 = dict(r)
                r1['bnmcode'] = r['bnmcode'][:7] + '10' + r['bnmcode'][9:14]
                out.append(r1)                                    # not fully covered
            else:
                cur = r['amt']
                ins = (cur / tot) * 250000
                r1 = dict(r)
                r1['amt'] = ins
                out.append(r1)                                    # insured
                r2 = dict(r)
                r2['amt'] = cur - ins
                r2['bnmcode'] = r['bnmcode'][:7] + '10' + r['bnmcode'][9:14]
                out.append(r2)                                    # uninsured
        else:
            out.append(r)
    return out


def apply_fd_step(records):
    """SAS 'DATA ALLMNI FDHOLD': FD split on REM30D; pledged FD -> item '20'."""
    out, fdhold = [], []
    for r in records:
        if r['bic'] in ('95311', '96311'):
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


COLS = (['FD95311RM1', 'FD95311RM2', 'FD95311RM', 'FD96311FX1', 'FD96311FX2', 'FD96311FX',
         'SA95312RM', 'CA95313RM', 'CA96313FX',
         'STD95830V1', 'STD95830V2', 'STD95830', 'STD95830Q1', 'STD95830Q2', 'STD95830Q',
         'GLD9531X']
        + _v('NID95840') + _v('IBB9X810') + _v('DCI9X329') + _v('IBR95820') + _v('BAP95850')
        + ['OTHSOURCE', 'TOTALV1', 'TOTALDP', 'FDPLEDGE1', 'FDPLEDGE2', 'FXPLEDGE1', 'FXPLEDGE2'])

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
    """LCR.ALLSRC -> DEPOSIT: cells[item][colname] in RM'000."""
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
                    item = 'C1.11'                               # 16-250
                rm = code[7:9]
                if item == 'B3.30' and code[9:11] == '02':
                    item = 'B6.30'                               # 15-1789
            if not col or not item:                              # *CONTROLLER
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
    seen, agg = set(), defaultdict(float)
    for w in walk_records:
        if w['set_id'] in seen:                                  # NODUPKEY BY SET_ID
            continue
        seen.add(w['set_id'])
        item = lcrcdgl_fmt(w['set_id']).strip()
        if item:
            agg[item] += w['amount']
        if w['set_id'] == 'F142699OPE':                          # maps to B3.30 as well
            agg['B3.30'] += -w['amount'] if w['sign'] == '-' else w['amount']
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

    sub = {}                                                     # SREPORT: part subtotals
    for item, d in rows.items():
        s = sub.setdefault(item[:1], {})
        for c, a in d.items():
            s[c] = s.get(c, 0) + a
    for part, name in (('A', 'A9.01'), ('B', 'B9.01'), ('C', 'C9.01')):
        if part in sub:
            rows[name] = dict(sub[part])

    for d in rows.values():
        g = d.get
        d['FD95311RM'] = _sum(g('FD95311RM1'), g('FD95311RM2'))
        d['FD96311FX'] = _sum(g('FD96311FX1'), g('FD96311FX2'))
        for target, parts in DERIVED_SUMS:
            d[target] = _sum(*[g(p) for p in parts])
        d['TOTALV1'] = _sum(g('FD95311RM1'), g('FD96311FX1'), g('SA95312RM'), g('CA95313RM'),
                            g('CA96313FX'), g('STD95830'), g('STD95830Q1'), g('GLD9531X'),
                            g('NID95840'), g('IBB9X810V1'), g('DCI9X329V1'),
                            g('IBR95820V1'), g('BAP95850'), g('OTHSOURCE'))
        d['TOTALDP'] = _sum(g('FD95311RM'), g('FD96311FX'), g('SA95312RM'), g('CA95313RM'),
                            g('CA96313FX'), g('STD95830'), g('STD95830Q'), g('GLD9531X'),
                            g('NID95840'), g('IBB9X810'), g('DCI9X329'), g('IBR95820'),
                            g('BAP95850'), g('OTHSOURCE'))
    return rows


def write_lcr_report(rows, templ, rep_date):
    DLM = '\x05'                                                 # DLM='05'X
    path = f"{PATHS['output']}lcr{rep_date['day']}.txt"
    template = sorted(templ, key=lambda t: t['item'])            # PROC SORT BY ITEM (stable)
    if not template:
        print("  !! TEMPL empty - writing every item found, without descriptions")
        template = [{'item': i, 'idesc': i} for i in sorted(rows)]

    H1 = [''] * 56
    for i, t in {3: 'FD (P)', 7: 'SA (Q)', 8: 'CA (R)', 12: 'SHORT TERM DEPOSIT',
                 16: 'GOLD (U)', 20: 'RM&FX NID ISSUED **',
                 26: 'RM&FX INTERBANK BORROWINGS (IBB) **',
                 33: 'DUAL CURRENCY INVESTMENTS (DCI) **',
                 41: 'RM&FX INTERBANK REPOS **', 48: 'RM&FX BAS PAYABLE **',
                 52: 'OTHER SOURCE', 53: 'TOTAL', 54: 'TOTAL', 55: 'FD PLEDGED'}.items():
        H1[i] = t
    H2 = ['', '<= 30 DAYS (O1)', ' > 30 DAYS (O2)', 'TOTAL (RM) (O)=(O1+O2)',
          '<= 30 DAYS (P1)', ' > 30 DAYS (P2)', 'TOTAL (FX) (P)=(P1+P2)', '', 'RM', 'FX',
          '<= 30 DAYS (S1)', ' > 30 DAYS (S2)', 'TOTAL (RM) (S)=(S1+S2)',
          '<= 30 DAYS (T1)', ' > 30 DAYS (T2)', 'TOTAL (FX) (T)=(T1+T2)', '']
    for L in 'VWXYZ':
        H2 += [f'<= 30 DAYS ({L}1)', f'> 30 DAYS-3 MTHS ({L}2)', f'> 3-6 MTHS ({L}3)',
               f'> 6-9 MTHS ({L}4)', f'> 9-12 MTHS ({L}5)', f'> 1 YEAR ({L}6)', f'TOTAL ({L})']
    H2 += ['(GL)', '(O1+P1+Q+R+S+T1+U+V+W1+X1+Y1+Z+GL)', '(O+P+Q+R+S+T+U+V+W+X+Y+Z+GL)',
           '<= 30 DAYS (RM)', ' > 30 DAYS (RM)', '<= 30 DAYS (FX)', ' > 30 DAYS (FX)']

    def num(v):
        return ('.' if v is None else f"{v:,.2f}").rjust(20)

    with open(path, 'w') as f:
        f.write("PUBLIC BANK BERHAD\n")
        f.write(f"LIQUIDITY COVERAGE RATIO (LCR) AS AT {rep_date['date'].strftime('%d/%m/%y')}\n\n")
        for H in (H1, H2):
            f.write(' ' * 124 + ''.join(x + DLM for x in H) + '\n')
        for t in template:
            d = rows.get(t['item'], {})
            if t['idesc'].upper().startswith('B)'):
                f.write('\n')
            f.write(t['idesc'].ljust(120)[:120] + DLM + '   ' +
                    ''.join(num(d.get(c)) + DLM for c in COLS) + '\n')
    print(f"  ✓ {os.path.basename(path)}: {len(template)} template rows -> {path}")


# =============================================================================
# MAIN
# =============================================================================
def check_paths():
    Path(PATHS['output']).mkdir(parents=True, exist_ok=True)
    missing = [f"{k}: {p}" for k, p in PATHS.items()
               if k not in ('output', 'lcrm') and not os.path.isdir(p)]
    if missing:
        raise SystemExit("ABORT: input folder(s) missing:\n  " + "\n  ".join(missing))


def main(date_override=None):
    print("=" * 60)
    print("EIBDLCRM - BNM LCR Reporting (Conventional Banking)")
    print("=" * 60)
    if TEST_MODE:
        print("*** TEST MODE (LCR_TEST=1): fallbacks and relaxed checks are ON ***")
    if FX_RATES_ARE_PLACEHOLDER:
        print("*** WARNING: FX_RATES are placeholders - DCI and gold amounts are NOT real ***")

    check_paths()
    rep_date = get_report_date(date_override)
    print(f"\nReport Date: {rep_date['date'].strftime('%d/%m/%Y')}   "
          f"Week: {rep_date['nowk']}   Month: {rep_date['mon']}")
    print(f"K1/K3: k1tbl{rep_date['mon']}{rep_date['nowk']} / k3tbl{rep_date['mon']}{rep_date['nowk']} (.sas7bdat)")
    print(f"UTSAS: utms/utfx/utrp{rep_date['rptdt']}   DCI: dcid{rep_date['year']}{rep_date['mon']}{rep_date['day']}")

    print("\n" + "=" * 60 + "\nLOADING INPUTS\n" + "=" * 60)

    print("\n1. WALK and TEMPL...")
    walk_records, templ_records = read_walk_and_templ(rep_date)

    print("\n2. KALMLIQ (K1TBL + K3TBL)...")
    treasury_records = []
    k1_path = find_kapiti_file('k1tbl', rep_date)
    k3_path = find_kapiti_file('k3tbl', rep_date)
    if require(k1_path is not None and k3_path is not None,
               f"K1TBL/K3TBL not found in {PATHS['bnmk']}"):
        ktbl, dist_summary = build_kalmliq(
            Path(k1_path), Path(k3_path), rep_date['date'],
            rep_date['year'], rep_date['month'], rep_date['day_of_month'],
            rep_date['days_in_month'], inst=inst)
        print(f"  KTBLALL rows: {len(ktbl):,}")
        treasury_records = ktbl_to_records(ktbl, rep_date)
        if len(dist_summary):
            dist_file = f"{PATHS['output']}kalmliq_dist{rep_date['day']}.csv"
            dist_summary.write_csv(dist_file)
            print(f"  Distribution profile ({len(dist_summary)} rows) -> {dist_file}")
    print(f"  Treasury records: {len(treasury_records):,}")

    print("\n3. DCI...")
    dci_records = process_dci(rep_date)
    print(f"  DCI records: {len(dci_records):,}")

    print("\n4. CIS equity (parquet)...")
    cis_records = process_cis_equity(rep_date)
    cis_dict = {}
    for r in cis_records:
        if r['acctno'] and r['acctno'] not in cis_dict:
            cis_dict[r['acctno']] = r
    print(f"  CIS equity accounts: {len(cis_dict):,}")

    print("\n5. UTSAS...")
    utsas_records = process_utsas(rep_date)
    utsas_dict = build_utsas_dict(utsas_records, cis_dict)
    print(f"  UTSAS deals: {len(utsas_dict):,}")

    print("\n6. Core banking (FD/SA/CA/FCYCA)...")
    banking_records = process_core_banking(rep_date)
    print(f"  Banking records: {len(banking_records):,}")

    print("\n7. CIS deposit info...")
    cis_info = process_cis_info(rep_date)
    print(f"  CIS info accounts: {len(cis_info):,}")

    print("\n8. LCR_ECP...")
    ecp_dict = process_ecp()
    print(f"  ECP accounts: {len(ecp_dict):,}")

    require(bool(treasury_records), "No treasury (K1/K3) records - refusing to write a partial report")
    require(bool(banking_records), "No banking records - refusing to write a partial report")
    require(bool(templ_records), "TEMPL empty - cannot lay out the report")

    print("\n" + "=" * 60 + "\nPROCESSING\n" + "=" * 60)

    print("\nTreasury (ALLEQU)...")
    enhanced_treasury = build_enhanced_treasury(treasury_records + dci_records, utsas_dict)

    def toticeq_fn():
        """TOTEQU: equity-type treasury balance per ICGRP (BIC items 810/820/830/83X/840/850)."""
        tot = defaultdict(float)
        for t in enhanced_treasury:
            if t['bic'][2:5] in ('810', '820', '830', '83X', '840', '850') and t['icgrp']:
                tot[t['icgrp']] += t['amt']
        return tot

    print("\nBanking enrichment...")
    enhanced_banking = enhance_banking(banking_records, cis_info, ecp_dict, rep_date, toticeq_fn)

    print("\nInsurance split / FD step...")
    banking_split = apply_insurance_split(enhanced_banking)
    banking_final, fdhold_rows = apply_fd_step(banking_split)
    print(f"  Banking after split/FD step: {len(banking_final):,} records "
          f"({len(fdhold_rows):,} pledged FD rows)")

    print("\nGenerating LCR report...")
    cells = build_deposit_cells(banking_final, enhanced_treasury)
    rows = assemble_rows(cells, build_fdhold(fdhold_rows), build_gl(walk_records))
    write_lcr_report(rows, templ_records, rep_date)

    print("\n" + "=" * 60 + "\nSUMMARY (RM'000)\n" + "=" * 60)
    by_src = defaultdict(float)
    for r in enhanced_treasury:
        by_src[r['src']] += r['amt']
    for r in banking_final:
        by_src[r['src']] += r['amt']
    print(f"\nTotal: RM {sum(by_src.values()) / 1000:,.0f}K\n\nBy source:")
    for s, a in sorted(by_src.items(), key=lambda x: -x[1]):
        print(f"  {s}: RM {a / 1000:,.0f}K")

    print("\n" + "=" * 60 + "\n✓ EIBDLCRM Complete\n" + "=" * 60)
    return 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="BNM LCR report (Conventional)")
    ap.add_argument('--date', help="report date YYYY-MM-DD (default: today - 1)")
    args = ap.parse_args()
    try:
        sys.exit(main(args.date))
    except SystemExit:
        raise
    except Exception:
        traceback.print_exc()
        sys.exit(1)

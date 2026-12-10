"""
EIBMTLCR - Top Depositors Report
Generates top depositor reports by:
- Individual/Corporate categories (Top 50 each)
- Product breakdown (Top 100)
- Contractual maturity (Top 100)

FIXED version - aligned with SAS logic:
- Report date auto-detects latest cmm/equ month; falls back to today-1
- M&I detail filter excludes all six codes (953XX,9531X,95810,96810,95820,96820)
- Maturity report aggregates BUC1-BUC7 from per-account detail streams
  (mni_detail + equ_detail) joined to RANK — mirrors SAS LCRCMM logic
- Canonical column order before pl.concat (fixes Polars schema mismatch)
- Fail-fast guards when cmm/equ source files are missing
- Trailing DLM added to every header/data row (SAS @001 DLM ... DLM layout)
- DEPGRP fallback for unmatched overwrites with CUSTNAME (SAS XMNISRC)
- EQU LINKID fallback uses null check (SAS LINKID = .) not ==0
- CUSTNO cross-type comparison normalised
- PBBLNFMT.apply_format() called via signature introspection
"""

import pyreadstat
import polars as pl
from datetime import datetime, timedelta
from pathlib import Path
import sys
import os
import inspect

# Import PBBLNFMT format module from same directory
try:
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "pbblnfmt",
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "PBBLNFMT.py")
    )
    PBBLNFMT = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(PBBLNFMT)
    print("✓ PBBLNFMT module loaded successfully")
except Exception as e:
    PBBLNFMT = None
    print(f"Warning: PBBLNFMT module not found or error loading: {e}")

# =============================================================================
# CONFIGURATION
# =============================================================================
CMM_DIR      = Path('/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBMTLCR/')
VOSTRO_FILE  = Path('/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBMTLCR/vostro.sas7bdat')
CISINFO_FILE = Path('/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBMTLCR/cisinfo.sas7bdat')
EQU_DIR      = Path('/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBMTLCR/')

KEEP_TOP_DEP_EXCL_PBB_FILE     = Path('/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBMTLCR/list/keep_top_dep_excl_pbb.sas7bdat')
KEEP_TOP_DEP_EXCL_EQU_PBB_FILE = Path('/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBMTLCR/list/keep_top_dep_excl_equ_pbb.sas7bdat')
COF_MNI_DEPOSITOR_LIST_FILE    = Path('/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBMTLCR/list/cof_mni_depositor_list.sas7bdat')
COF_EQU_DEPOSITOR_LIST_FILE    = Path('/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBMTLCR/list/cof_equ_depositor_list.sas7bdat')

TEMPLATE_FILE = Path('/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBMTLCR/templ.txt')

OUTPUT_DIR = Path('/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBMTLCR/')
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

BIC_TAG = {
    '95311': 'A1.01', '95312': 'A1.02', '95313': 'A1.03',
    '95810': 'A1.04', '95820': 'A1.05', '95830': 'A1.06',
    '9583X': 'A1.06', '95840': 'A1.07', '95329': 'A1.08',
    '953XX': 'A1.09', '9531X': 'A1.10', '96311': 'B1.01',
    '96313': 'B1.02', '96810': 'B1.03', '96820': 'B1.04',
    '96830': 'B1.05', '9683X': 'B1.05', '96840': 'B1.06',
    '96329': 'B1.07'
}

NO_MATURITY_BICS = {'95312', '95313', '96313', '9531X', '953XX'}
MNI_DETAIL_EXCLUDE_BICS = ['953XX', '9531X', '95810', '96810', '95820', '96820']
EQU_DETAIL_EXCLUDE_BICS = ['95810', '96810', '95820', '96820']

# =============================================================================
# HELPERS
# =============================================================================
def read_sas7bdat(filepath):
    try:
        df, meta = pyreadstat.read_sas7bdat(str(filepath))
        df.columns = [col.upper() for col in df.columns]
        return pl.from_pandas(df)
    except Exception as e:
        print(f"Warning: Could not read {filepath}: {e}")
        return pl.DataFrame()

def safe_str(value):
    if value is None:
        return ''
    if isinstance(value, list):
        return str(value[0]) if value else ''
    return str(value)

def safe_float(value, default=0.0):
    if value is None:
        return default
    if isinstance(value, list):
        try:
            return float(value[0]) if value else default
        except (ValueError, TypeError):
            return default
    try:
        return float(value)
    except (ValueError, TypeError):
        return default

def fmt_amount(value):
    return f"{safe_float(value):,.2f}"

def get_column_type(df, col_name):
    if col_name in df.columns:
        return df[col_name].dtype
    return None

def align_columns(df1, df2):
    if df1.is_empty() or df2.is_empty():
        return df1, df2
    all_columns = list(set(list(df1.columns) + list(df2.columns)))
    for col in all_columns:
        if col not in df1.columns:
            col_type = get_column_type(df2, col)
            if col_type in (pl.Utf8, pl.Categorical):
                df1 = df1.with_columns(pl.lit("").cast(pl.Utf8).alias(col))
            elif col_type in (pl.Float64, pl.Float32):
                df1 = df1.with_columns(pl.lit(0.0).alias(col))
            elif col_type in (pl.Int64, pl.Int32, pl.Int16, pl.Int8):
                df1 = df1.with_columns(pl.lit(0).alias(col))
            else:
                df1 = df1.with_columns(pl.lit(None).cast(col_type).alias(col))
    for col in all_columns:
        if col not in df2.columns:
            col_type = get_column_type(df1, col)
            if col_type in (pl.Utf8, pl.Categorical):
                df2 = df2.with_columns(pl.lit("").cast(pl.Utf8).alias(col))
            elif col_type in (pl.Float64, pl.Float32):
                df2 = df2.with_columns(pl.lit(0.0).alias(col))
            elif col_type in (pl.Int64, pl.Int32, pl.Int16, pl.Int8):
                df2 = df2.with_columns(pl.lit(0).alias(col))
            else:
                df2 = df2.with_columns(pl.lit(None).cast(col_type).alias(col))
    return df1.select(all_columns), df2.select(all_columns)

def safe_concat(dfs):
    if not dfs:
        return pl.DataFrame()
    non_empty = [df for df in dfs if not df.is_empty()]
    if not non_empty:
        return pl.DataFrame()
    if len(non_empty) == 1:
        return non_empty[0]
    result = non_empty[0]
    for i in range(1, len(non_empty)):
        result, non_empty[i] = align_columns(result, non_empty[i])
        result = pl.concat([result, non_empty[i]])
    return result

def norm_custno(val):
    if val is None:
        return ''
    try:
        f = float(val)
        if f == int(f):
            return str(int(f))
        return str(f)
    except (ValueError, TypeError):
        return str(val).strip()

# =============================================================================
# DATE — auto-detect latest available cmm/equ month
# =============================================================================
def _latest_source_month():
    """Return latest YYYY-MM implied by files cmmNN.sas7bdat under CMM_DIR."""
    try:
        candidates = sorted(CMM_DIR.glob("cmm*.sas7bdat"))
    except Exception:
        return None
    if not candidates:
        return None
    months = []
    for p in candidates:
        stem = p.stem  # e.g. 'cmm11'
        try:
            m = int(stem[3:])
            if 1 <= m <= 12:
                months.append(m)
        except ValueError:
            continue
    if not months:
        return None
    return max(months)

def get_report_vars():
    """
    Report month: month of the latest cmm*.sas7bdat file present.
    Report date: last day of that month (matches SAS semantics: REPTDATE
    stored on the dataset usually equals the period-end date).
    Fallback: today - 1 day if no cmm files present.
    """
    mon = _latest_source_month()
    today = datetime.now()

    if mon is None:
        reptdate = today - timedelta(days=1)
        print("  Warning: no cmm*.sas7bdat found; using today-1 as report date")
    else:
        year = today.year if mon <= today.month else today.year - 1
        # last day of that month
        if mon == 12:
            next_month = datetime(year + 1, 1, 1)
        else:
            next_month = datetime(year, mon + 1, 1)
        reptdate = next_month - timedelta(days=1)
        print(f"  Detected latest source month: {mon:02d} (year {year})")

    return {
        'reptyear': str(reptdate.year),
        'reptmon': f"{reptdate.month:02d}",
        'reptday': f"{reptdate.day:02d}",
        'rptdt': reptdate.strftime('%y%m%d'),
        'fildt': reptdate.strftime('%d%m%y'),
        'rdate': reptdate.strftime('%d/%m/%Y'),
    }

# =============================================================================
# EXCLUSION LISTS
# =============================================================================
def get_exclusion_lists():
    excl_cis, excl_equ = set(), set()
    try:
        df_cis = read_sas7bdat(KEEP_TOP_DEP_EXCL_PBB_FILE)
        if not df_cis.is_empty() and 'CUSTNO' in df_cis.columns:
            vals = df_cis.filter(pl.col('CUSTNO') > 0)['CUSTNO'].to_list()
            excl_cis = {norm_custno(v) for v in vals}
        print(f"  Loaded CIS exclusions: {len(excl_cis)} records")
    except Exception as e:
        print(f"Warning loading CIS exclusions: {e}")

    try:
        df_equ = read_sas7bdat(KEEP_TOP_DEP_EXCL_EQU_PBB_FILE)
        if not df_equ.is_empty() and 'CUSTNO' in df_equ.columns:
            vals = df_equ.filter(pl.col('CUSTNO').cast(pl.Utf8) != '')['CUSTNO'].to_list()
            excl_equ = {norm_custno(v) for v in vals}
        print(f"  Loaded EQU exclusions: {len(excl_equ)} records")
    except Exception as e:
        print(f"Warning loading EQU exclusions: {e}")

    return excl_cis, excl_equ

# =============================================================================
# M&I PROCESSING
# =============================================================================
def process_mni(rep_vars, excl_cis):
    try:
        cmm_file = CMM_DIR / f"cmm{rep_vars['reptmon']}.sas7bdat"
        print(f"  Reading CMM: {cmm_file}")
        cmm = read_sas7bdat(cmm_file)
        print(f"  CMM loaded: {len(cmm)} records, {len(cmm.columns)} columns")
    except Exception as e:
        print(f"  Warning reading CMM: {e}")
        cmm = pl.DataFrame()

    # Fail-fast: without CMM the report is meaningless
    if cmm.is_empty():
        print(f"  ERROR: CMM file missing or empty for month {rep_vars['reptmon']} — aborting M&I")
        return pl.DataFrame(), pl.DataFrame()

    try:
        print(f"  Reading VOSTRO: {VOSTRO_FILE}")
        vostro = read_sas7bdat(VOSTRO_FILE)
        print(f"  VOSTRO loaded: {len(vostro)} records, {len(vostro.columns)} columns")
    except Exception as e:
        print(f"  Warning reading VOSTRO: {e}")
        vostro = pl.DataFrame()

    if not vostro.is_empty() and 'ACCTNO' in vostro.columns:
        vostro = vostro.sort('ACCTNO')

    if not vostro.is_empty():
        try:
            cisinfo = read_sas7bdat(CISINFO_FILE)
            if not cisinfo.is_empty():
                print(f"  CISINFO loaded: {len(cisinfo)} records")
                cisinfo_cols = ['ACCTNO', 'CUSTCD', 'CUSTNAME', 'PRODUCT',
                                'CURCODE', 'CUSTNO', 'NEWIC']
                cisinfo = cisinfo.select([c for c in cisinfo_cols if c in cisinfo.columns])
                common = set(vostro.columns).intersection(set(cisinfo.columns) - {'ACCTNO'})
                if common:
                    vostro = vostro.drop([c for c in common if c != 'ACCTNO'])
                vostro = vostro.join(cisinfo, on='ACCTNO', how='left')
                print(f"  VOSTRO after CISINFO merge: {len(vostro)} records")
        except Exception as e:
            print(f"  Warning merging CISINFO: {e}")

    if not vostro.is_empty():
        if 'CMMCODE' in vostro.columns:
            vostro = vostro.with_columns([
                pl.when(pl.col('CMMCODE').is_null() | (pl.col('CMMCODE') == ''))
                .then(pl.lit('953XX')).otherwise(pl.col('CMMCODE')).alias('CMMCODE')
            ])
        else:
            vostro = vostro.with_columns([pl.lit('953XX').alias('CMMCODE')])

    cmm = safe_concat([cmm, vostro])
    print(f"  Combined CMM+VOSTRO: {len(cmm)} records, {len(cmm.columns)} columns")
    if cmm.is_empty():
        return pl.DataFrame(), pl.DataFrame()

    if 'NEWIC' in cmm.columns:
        cmm = cmm.sort('NEWIC')

    cof_idno = pl.DataFrame()
    try:
        cof = read_sas7bdat(COF_MNI_DEPOSITOR_LIST_FILE)
        if not cof.is_empty():
            print(f"  COF_MNI_DEPOSITOR_LIST loaded: {len(cof)} records")
            if 'BUSSREG' in cof.columns:
                cof_idno = cof.unique(subset=['BUSSREG'])
                keep = ['DEPID', 'DEPGRP', 'BUSSREG']
                cof_idno = cof_idno.select([c for c in keep if c in cof_idno.columns])
                cof_idno = cof_idno.rename({'BUSSREG': 'NEWIC'})
                print(f"  COF_IDNO for NEWIC merge: {len(cof_idno)} records")
    except Exception as e:
        print(f"  Warning loading COF_MNI_DEPOSITOR_LIST: {e}")

    mni1 = cmm.clone()
    if not cof_idno.is_empty() and 'NEWIC' in cmm.columns:
        for col in ['DEPID', 'DEPGRP']:
            if col in mni1.columns:
                mni1 = mni1.drop(col)
        mni1 = mni1.join(cof_idno, on='NEWIC', how='left')
        print(f"  After NEWIC merge: {len(mni1)} records")

    if not mni1.is_empty() and 'CUSTNO' in mni1.columns and excl_cis:
        cust_str = mni1['CUSTNO'].map_elements(norm_custno, return_dtype=pl.Utf8)
        mni1 = mni1.with_columns([
            pl.when(cust_str.is_in(list(excl_cis)))
            .then(pl.lit('Y')).otherwise(pl.lit('N')).alias('EXCL')
        ])
    elif not mni1.is_empty():
        mni1 = mni1.with_columns([pl.lit('N').alias('EXCL')])

    mni1_matched = pl.DataFrame()
    mni1_unmatched = pl.DataFrame()
    if not mni1.is_empty() and 'DEPID' in mni1.columns:
        mni1_matched = mni1.filter(pl.col('DEPID').is_not_null() & (pl.col('DEPID') > 0))
        mni1_unmatched = mni1.filter(pl.col('DEPID').is_null() | (pl.col('DEPID') == 0))
        print(f"  First match: {len(mni1_matched)} matched, {len(mni1_unmatched)} unmatched")
    elif not mni1.is_empty():
        mni1_unmatched = mni1
        print(f"  No DEPID column, all {len(mni1_unmatched)} unmatched")

    mni2_matched = pl.DataFrame()
    mni2_unmatched = mni1_unmatched.clone() if not mni1_unmatched.is_empty() else pl.DataFrame()

    if not mni1_unmatched.is_empty() and 'CUSTNO' in mni1_unmatched.columns:
        try:
            cof_cust = read_sas7bdat(COF_MNI_DEPOSITOR_LIST_FILE)
            if not cof_cust.is_empty() and 'CUSTNO' in cof_cust.columns:
                cof_cust = cof_cust.unique(subset=['CUSTNO'])
                keep = ['DEPID', 'DEPGRP', 'CUSTNO']
                cof_cust = cof_cust.select([c for c in keep if c in cof_cust.columns])

                mni2_input = mni1_unmatched.clone()
                for col in ['DEPID', 'DEPGRP']:
                    if col in mni2_input.columns:
                        mni2_input = mni2_input.drop(col)

                mni2 = mni2_input.join(cof_cust, on='CUSTNO', how='left')
                if 'DEPID' in mni2.columns:
                    mni2_matched = mni2.filter(pl.col('DEPID').is_not_null() & (pl.col('DEPID') > 0))
                    mni2_unmatched = mni2.filter(pl.col('DEPID').is_null() | (pl.col('DEPID') == 0))
                    print(f"  Second match: {len(mni2_matched)} matched, {len(mni2_unmatched)} unmatched")
                else:
                    mni2_unmatched = mni2
        except Exception as e:
            print(f"  Warning in second merge: {e}")

    mni3 = pl.DataFrame()
    if not mni2_unmatched.is_empty() and 'CUSTNO' in mni2_unmatched.columns:
        mni3 = mni2_unmatched.clone()
        unique_cust = mni3.select('CUSTNO').unique().sort('CUSTNO')
        if not unique_cust.is_empty():
            unique_cust = unique_cust.with_columns([
                (pl.arange(0, len(unique_cust)) + 5001).cast(pl.Float64).alias('DEPID_NEW')
            ])
            mni3 = mni3.join(unique_cust, on='CUSTNO', how='left')
            if 'DEPID' in mni3.columns:
                mni3 = mni3.with_columns([pl.coalesce(['DEPID', 'DEPID_NEW']).alias('DEPID')])
            else:
                mni3 = mni3.with_columns([pl.col('DEPID_NEW').alias('DEPID')])

            if 'CUSTNAME' in mni3.columns:
                mni3 = mni3.with_columns([pl.col('CUSTNAME').cast(pl.Utf8).alias('DEPGRP')])
            else:
                mni3 = mni3.with_columns([pl.col('DEPGRP').cast(pl.Utf8).alias('DEPGRP')])

            mni3 = mni3.drop(['DEPID_NEW'], strict=False)
            print(f"  Assigned new DEPIDs: {len(mni3)} records")

    mni_all = safe_concat([mni1_matched, mni2_matched, mni3])
    if mni_all.is_empty():
        return pl.DataFrame(), pl.DataFrame()
    print(f"  Total M&I records: {len(mni_all)}")

    if 'CMMCODE' not in mni_all.columns:
        return pl.DataFrame(), mni_all

    mni_all = mni_all.with_columns([
        pl.col('CMMCODE').cast(pl.Utf8).str.slice(0, 5).alias('BIC')
    ])
    amount_col = 'AMOUNT' if 'AMOUNT' in mni_all.columns else None
    if amount_col is None:
        print("  Warning: No AMOUNT column")
        return pl.DataFrame(), mni_all

    mni_all = mni_all.with_columns([
        pl.when(pl.col('BIC').is_in(['95311', '96311'])).then(pl.col(amount_col)).otherwise(0.0).alias('FD'),
        pl.when(pl.col('BIC') == '95312').then(pl.col(amount_col)).otherwise(0.0).alias('SA'),
        pl.when(pl.col('BIC').is_in(['95313', '96313'])).then(pl.col(amount_col)).otherwise(0.0).alias('CA'),
        pl.when(pl.col('BIC') == '953XX').then(pl.col(amount_col)).otherwise(0.0).alias('VOST'),
        pl.when(pl.col('BIC') == '9531X').then(pl.col(amount_col)).otherwise(0.0).alias('GOLD'),
        pl.when(pl.col('BIC').is_in(['95840', '96840'])).then(pl.col(amount_col)).otherwise(0.0).alias('RNID'),
    ])

    if 'EXCL' in mni_all.columns:
        mni_all = mni_all.with_columns([
            pl.when((pl.col('BIC').is_in(['95311', '96311'])) & (pl.col('EXCL') != 'Y')).then(pl.col(amount_col)).otherwise(0.0).alias('FD2'),
            pl.when((pl.col('BIC') == '95312') & (pl.col('EXCL') != 'Y')).then(pl.col(amount_col)).otherwise(0.0).alias('SA2'),
            pl.when((pl.col('BIC').is_in(['95313', '96313'])) & (pl.col('EXCL') != 'Y')).then(pl.col(amount_col)).otherwise(0.0).alias('CA2'),
            pl.when((pl.col('BIC').is_in(['95840', '96840'])) & (pl.col('EXCL') != 'Y')).then(pl.col(amount_col)).otherwise(0.0).alias('RNID2'),
        ])
    else:
        mni_all = mni_all.with_columns([
            pl.col('FD').alias('FD2'), pl.col('SA').alias('SA2'),
            pl.col('CA').alias('CA2'), pl.col('RNID').alias('RNID2'),
        ])

    if 'CUSTCD' in mni_all.columns:
        mni_all = mni_all.with_columns([
            pl.when(pl.col('CUSTCD').cast(pl.Utf8).is_in(['77', '78', '95', '96']))
            .then(pl.lit('I')).otherwise(pl.lit('C')).alias('CUSTYPE')
        ])
    else:
        mni_all = mni_all.with_columns([pl.lit('C').alias('CUSTYPE')])

    product_bics = ['95311', '96311', '95312', '95313', '96313', '953XX', '9531X', '95840', '96840']
    mni_all = mni_all.filter(pl.col('BIC').is_in(product_bics))
    print(f"  M&I records after product filter: {len(mni_all)}")

    mni_sum = pl.DataFrame()
    if not mni_all.is_empty():
        group_cols = [c for c in ['DEPID', 'DEPGRP', 'CUSTYPE'] if c in mni_all.columns]
        agg_cols = [c for c in ['FD', 'SA', 'CA', 'VOST', 'GOLD', 'RNID',
                                'FD2', 'SA2', 'CA2', 'RNID2'] if c in mni_all.columns]
        if group_cols and agg_cols:
            mni_sum = mni_all.group_by(group_cols).agg(
                [pl.col(c).sum() for c in agg_cols]
            ).sort(group_cols)
            print(f"  M&I summary: {len(mni_sum)} groups")

    return mni_sum, mni_all

# =============================================================================
# EQUITY PROCESSING
# =============================================================================
def process_equity(rep_vars, excl_equ):
    try:
        equ_file = EQU_DIR / f"equ{rep_vars['reptmon']}.sas7bdat"
        print(f"  Reading EQU: {equ_file}")
        equ = read_sas7bdat(equ_file)
        print(f"  EQU loaded: {len(equ)} records, {len(equ.columns)} columns")
    except Exception as e:
        print(f"  Warning reading EQU: {e}")
        return pl.DataFrame(), pl.DataFrame()

    if equ.is_empty():
        print(f"  ERROR: EQU file missing or empty for month {rep_vars['reptmon']} — aborting Equity")
        return pl.DataFrame(), pl.DataFrame()

    if not equ.is_empty() and 'CUSTNO' in equ.columns:
        equ = equ.filter(pl.col('CUSTNO').cast(pl.Utf8) != '')
        print(f"  EQU after CUSTNO filter: {len(equ)} records")
        if excl_equ:
            cust_str = equ['CUSTNO'].map_elements(norm_custno, return_dtype=pl.Utf8)
            equ = equ.with_columns([
                pl.when(cust_str.is_in(list(excl_equ)))
                .then(pl.lit('Y')).otherwise(pl.lit('N')).alias('EXCL')
            ])
        else:
            equ = equ.with_columns([pl.lit('N').alias('EXCL')])

    equ = equ.sort('CUSTNO')

    cof = pl.DataFrame()
    try:
        cof = read_sas7bdat(COF_EQU_DEPOSITOR_LIST_FILE)
        if not cof.is_empty():
            print(f"  COF_EQU_DEPOSITOR_LIST loaded: {len(cof)} records")
            if 'CUSTNO' in cof.columns:
                cof = cof.unique(subset=['CUSTNO'])
                keep = ['DEPID', 'DEPGRP', 'CUSTNO', 'LINKID']
                cof = cof.select([c for c in keep if c in cof.columns])
                print(f"  COF_EQU for merge: {len(cof)} records")
    except Exception as e:
        print(f"  Warning loading COF_EQU_DEPOSITOR_LIST: {e}")

    equ_matched = pl.DataFrame()
    equ_unmatched = pl.DataFrame()
    if not cof.is_empty() and 'CUSTNO' in equ.columns:
        equ_input = equ.clone()
        for col in ['DEPID', 'DEPGRP', 'LINKID']:
            if col in equ_input.columns:
                equ_input = equ_input.drop(col)
        equ1 = equ_input.join(cof, on='CUSTNO', how='left')
        if 'DEPID' in equ1.columns:
            equ_matched = equ1.filter(pl.col('DEPID').is_not_null() & (pl.col('DEPID') > 0))
            equ_unmatched = equ1.filter(pl.col('DEPID').is_null() | (pl.col('DEPID') == 0))
            print(f"  EQU match: {len(equ_matched)} matched, {len(equ_unmatched)} unmatched")
        else:
            equ_unmatched = equ1
    else:
        equ_unmatched = equ
        print(f"  EQU all unmatched: {len(equ_unmatched)} records")

    equ2 = pl.DataFrame()
    if not equ_unmatched.is_empty() and 'CUSTNO' in equ_unmatched.columns:
        equ2 = equ_unmatched.clone()
        unique_cust = equ2.select('CUSTNO').unique().sort('CUSTNO')
        if not unique_cust.is_empty():
            unique_cust = unique_cust.with_columns([
                (pl.arange(0, len(unique_cust)) + 50005001).cast(pl.Float64).alias('DEPID_NEW')
            ])
            equ2 = equ2.join(unique_cust, on='CUSTNO', how='left')
            if 'DEPID' in equ2.columns:
                equ2 = equ2.with_columns([pl.coalesce(['DEPID', 'DEPID_NEW']).alias('DEPID')])
            else:
                equ2 = equ2.with_columns([pl.col('DEPID_NEW').alias('DEPID')])

            if 'CUSTNAME' in equ2.columns:
                equ2 = equ2.with_columns([
                    pl.when(pl.col('DEPGRP').is_null() | (pl.col('DEPGRP') == ''))
                    .then(pl.col('CUSTNAME').cast(pl.Utf8))
                    .otherwise(pl.col('DEPGRP').cast(pl.Utf8)).alias('DEPGRP')
                ])
            if 'CUSTNO' in equ2.columns:
                equ2 = equ2.with_columns([
                    pl.when(pl.col('DEPGRP').is_null() | (pl.col('DEPGRP') == ''))
                    .then(pl.col('CUSTNO').cast(pl.Utf8))
                    .otherwise(pl.col('DEPGRP')).alias('DEPGRP')
                ])
            equ2 = equ2.drop(['DEPID_NEW'], strict=False)
            print(f"  Assigned new EQU DEPIDs: {len(equ2)} records")

    equ_all = safe_concat([equ_matched, equ2])
    if equ_all.is_empty():
        return pl.DataFrame(), pl.DataFrame()
    print(f"  Total EQU records: {len(equ_all)}")

    if 'CMMCODE' not in equ_all.columns:
        return pl.DataFrame(), equ_all

    equ_all = equ_all.with_columns([
        pl.col('CMMCODE').cast(pl.Utf8).str.slice(0, 5).alias('BIC')
    ])
    equ_all = equ_all.filter(~pl.col('BIC').is_in(['95850', '96850']))

    amount_col = 'AMOUNT' if 'AMOUNT' in equ_all.columns else None
    if amount_col is None:
        return pl.DataFrame(), equ_all

    if 'LINKID' not in equ_all.columns:
        equ_all = equ_all.with_columns([pl.lit(None).cast(pl.Float64).alias('LINKID')])

    equ_all = equ_all.with_columns([
        pl.when(pl.col('LINKID').is_null())
        .then(50000000.0 + pl.col('DEPID').cast(pl.Float64))
        .otherwise(pl.col('LINKID').cast(pl.Float64)).alias('LINKID')
    ])

    equ_all = equ_all.with_columns([
        pl.when(pl.col('BIC').is_in(['95830', '96830', '9583X', '9683X'])).then(pl.col(amount_col)).otherwise(0.0).alias('STD'),
        pl.when(pl.col('BIC').is_in(['95840', '96840'])).then(pl.col(amount_col)).otherwise(0.0).alias('NID'),
        pl.when(pl.col('BIC').is_in(['95810', '96810'])).then(pl.col(amount_col)).otherwise(0.0).alias('IBB'),
        pl.when(pl.col('BIC').is_in(['95820', '96820'])).then(pl.col(amount_col)).otherwise(0.0).alias('REPO'),
        pl.when(pl.col('BIC').is_in(['95329', '96329'])).then(pl.col(amount_col)).otherwise(0.0).alias('DCI'),
    ])

    if 'EXCL' in equ_all.columns:
        equ_all = equ_all.with_columns([
            pl.when((pl.col('BIC').is_in(['95830', '96830', '9583X', '9683X'])) & (pl.col('EXCL') != 'Y')).then(pl.col(amount_col)).otherwise(0.0).alias('STD2'),
            pl.when((pl.col('BIC').is_in(['95840', '96840'])) & (pl.col('EXCL') != 'Y')).then(pl.col(amount_col)).otherwise(0.0).alias('NID2'),
            pl.when((pl.col('BIC').is_in(['95329', '96329'])) & (pl.col('EXCL') != 'Y')).then(pl.col(amount_col)).otherwise(0.0).alias('DCI2'),
        ])
    else:
        equ_all = equ_all.with_columns([
            pl.col('STD').alias('STD2'), pl.col('NID').alias('NID2'), pl.col('DCI').alias('DCI2'),
        ])

    if 'CUSTFISS' in equ_all.columns:
        equ_all = equ_all.with_columns([
            pl.when(pl.col('CUSTFISS').cast(pl.Utf8).is_in(['77', '78', '95', '96']))
            .then(pl.lit('I')).otherwise(pl.lit('C')).alias('CUSTYPE')
        ])
    else:
        equ_all = equ_all.with_columns([pl.lit('C').alias('CUSTYPE')])

    product_bics = ['95830', '96830', '9583X', '9683X', '95840', '96840',
                    '95810', '96810', '95820', '96820', '95329', '96329']
    equ_all = equ_all.filter(pl.col('BIC').is_in(product_bics))
    print(f"  EQU records after product filter: {len(equ_all)}")

    equ_sum = pl.DataFrame()
    if not equ_all.is_empty():
        group_cols = [c for c in ['LINKID', 'DEPGRP', 'CUSTYPE'] if c in equ_all.columns]
        agg_cols = [c for c in ['STD', 'NID', 'IBB', 'REPO', 'DCI',
                                'STD2', 'NID2', 'DCI2'] if c in equ_all.columns]
        if group_cols and agg_cols:
            equ_sum = equ_all.group_by(group_cols).agg(
                [pl.col(c).sum() for c in agg_cols]
            ).sort(group_cols)
            equ_sum = equ_sum.rename({'LINKID': 'DEPID'})
            print(f"  EQU summary: {len(equ_sum)} groups")

    return equ_sum, equ_all

# =============================================================================
# CONSOLIDATION
# =============================================================================
def consolidate_sources(mni_sum, equ_sum):
    if mni_sum.is_empty() and equ_sum.is_empty():
        return pl.DataFrame(), pl.DataFrame(), pl.DataFrame()

    mni_prep = mni_sum.clone() if not mni_sum.is_empty() else pl.DataFrame()
    equ_prep = equ_sum.clone() if not equ_sum.is_empty() else pl.DataFrame()

    if not mni_prep.is_empty() and not equ_prep.is_empty():
        equ_subset = equ_prep.select([
            'DEPID',
            pl.col('DEPGRP').alias('DEPGRPEQ'),
            pl.col('CUSTYPE').alias('CUSTYPEQ'),
            'STD', 'NID', 'IBB', 'REPO', 'DCI',
            'STD2', 'NID2', 'DCI2',
        ])
        allsrc = mni_prep.join(equ_subset, on='DEPID', how='full')
    elif not mni_prep.is_empty():
        allsrc = mni_prep.with_columns([
            pl.lit("").cast(pl.Utf8).alias('DEPGRPEQ'),
            pl.lit("").cast(pl.Utf8).alias('CUSTYPEQ'),
            pl.lit(0.0).alias('STD'), pl.lit(0.0).alias('NID'),
            pl.lit(0.0).alias('IBB'), pl.lit(0.0).alias('REPO'),
            pl.lit(0.0).alias('DCI'), pl.lit(0.0).alias('STD2'),
            pl.lit(0.0).alias('NID2'), pl.lit(0.0).alias('DCI2'),
        ])
    else:
        allsrc = equ_prep.with_columns([
            pl.lit("").cast(pl.Utf8).alias('DEPGRPEQ'),
            pl.lit("").cast(pl.Utf8).alias('CUSTYPEQ'),
            pl.lit(0.0).alias('FD'), pl.lit(0.0).alias('SA'),
            pl.lit(0.0).alias('CA'), pl.lit(0.0).alias('VOST'),
            pl.lit(0.0).alias('GOLD'), pl.lit(0.0).alias('RNID'),
            pl.lit(0.0).alias('FD2'), pl.lit(0.0).alias('SA2'),
            pl.lit(0.0).alias('CA2'), pl.lit(0.0).alias('RNID2'),
        ])
        allsrc = allsrc.with_columns([pl.col('DEPGRP').alias('DEPGRPEQ')])

    if allsrc.is_empty():
        return pl.DataFrame(), pl.DataFrame(), pl.DataFrame()

    allsrc = allsrc.with_columns([
        pl.when(pl.col('DEPGRP').is_null() | (pl.col('DEPGRP') == ''))
        .then(pl.col('DEPGRPEQ')).otherwise(pl.col('DEPGRP')).alias('DEPGRP'),
        pl.when(pl.col('CUSTYPE').is_null() | (pl.col('CUSTYPE') == ''))
        .then(pl.col('CUSTYPEQ')).otherwise(pl.col('CUSTYPE')).alias('CUSTYPE'),
    ])

    numeric_cols = ['FD', 'SA', 'CA', 'VOST', 'GOLD', 'RNID',
                    'FD2', 'SA2', 'CA2', 'RNID2',
                    'STD', 'NID', 'IBB', 'REPO', 'DCI',
                    'STD2', 'NID2', 'DCI2']
    for col in numeric_cols:
        if col in allsrc.columns:
            allsrc = allsrc.with_columns([pl.col(col).fill_null(0.0)])

    allsrc = allsrc.with_columns([(pl.col('NID') + pl.col('RNID')).alias('NID_COMB')])
    allsrc = allsrc.with_columns([
        (pl.col('FD') + pl.col('SA') + pl.col('GOLD') + pl.col('CA') +
         pl.col('STD') + pl.col('NID_COMB') + pl.col('IBB') + pl.col('REPO') +
         pl.col('DCI') + pl.col('VOST')).alias('TOT'),
        (pl.col('FD2') + pl.col('SA2') + pl.col('CA2') + pl.col('RNID2')).alias('MNI'),
        (pl.col('STD2') + pl.col('NID2') + pl.col('DCI2')).alias('EQU'),
        (pl.col('FD2') + pl.col('SA2') + pl.col('CA2') + pl.col('RNID2') +
         pl.col('STD2') + pl.col('NID2') + pl.col('DCI2')).alias('TOT2'),
    ])

    alltot2 = allsrc.group_by(['DEPID', 'DEPGRP', 'CUSTYPE']).agg([
        pl.col('TOT2').sum(), pl.col('MNI').sum(), pl.col('EQU').sum()
    ]).sort(['CUSTYPE', 'TOT2'], descending=[False, True])

    alltot = allsrc.group_by(['DEPID', 'DEPGRP']).agg([
        pl.col('TOT').sum(), pl.col('FD').sum(), pl.col('SA').sum(),
        pl.col('GOLD').sum(), pl.col('CA').sum(), pl.col('STD').sum(),
        pl.col('NID_COMB').alias('NID'), pl.col('IBB').sum(),
        pl.col('REPO').sum(), pl.col('DCI').sum(), pl.col('VOST').sum(),
    ]).sort('TOT', descending=True)

    print(f"  TOT2 summary: {len(alltot2)} groups")
    print(f"  Product summary: {len(alltot)} groups")
    return allsrc, alltot2, alltot

# =============================================================================
# REPORT: TOP 50
# =============================================================================
def generate_top50_report(alltot2, cust_type, desc, rep_vars):
    lines = []
    top50 = alltot2.filter(pl.col('CUSTYPE') == cust_type).head(50)
    if top50.is_empty():
        print(f"  No {desc} depositors found")
        return lines, pl.DataFrame()

    top50 = top50.with_columns([(pl.arange(0, len(top50)) + 1).alias('RANK')])

    lines.append("PUBLIC BANK BERHAD")
    lines.append(f"TOP 50 LARGEST DEPOSITORS AS AT {rep_vars['rdate']}")
    lines.append("")
    lines.append(f"(i) Top 50 {desc} Depositors by Sources")
    lines.append("")
    lines.append(",NOBS,DEPOSITORS,TOTAL BALANCE,M&I,EQUATION,")

    for row in top50.iter_rows(named=True):
        lines.append(
            f",{safe_float(row['RANK']):.0f},"
            f"{safe_str(row['DEPGRP'])},"
            f"{fmt_amount(row['TOT2'])},"
            f"{fmt_amount(row['MNI'])},"
            f"{fmt_amount(row['EQU'])},"
        )

    print(f"  Generated {len(top50)} {desc} records")
    return lines, top50

# =============================================================================
# REPORT: DETAIL LISTING
# =============================================================================
def generate_detail_listing(top50, mni_detail, equ_detail, desc):
    lines = []
    if top50.is_empty():
        return lines

    lines.append("")
    lines.append(f"(ii) Detail Accounts Listing for Top 50 {desc} Depositors")
    lines.append("")

    for row in top50.iter_rows(named=True):
        depid = safe_float(row['DEPID'])
        rank = safe_float(row['RANK'], 0)
        depgrp = safe_str(row['DEPGRP'])

        lines.append(f",{rank:.0f},{depgrp} ({depid:.0f}),")
        lines.append("")
        lines.append(",Source: M&I,")
        lines.append("")
        lines.append(",NO,BRANCH,ACCTNO,CUSTNAME,CUSTNO,BUSSREG,CUSTCD,PRODUCT,BALANCE,")

        if not mni_detail.is_empty() and 'DEPID' in mni_detail.columns:
            mni_det = mni_detail.filter(
                pl.col('DEPID').is_not_null() & (pl.col('DEPID') == depid) &
                pl.col('AMOUNT').is_not_null() & (pl.col('AMOUNT') > 0) &
                pl.col('EXCL').is_not_null() & (pl.col('EXCL') != 'Y') &
                pl.col('BIC').is_not_null() & (~pl.col('BIC').is_in(MNI_DETAIL_EXCLUDE_BICS))
            ).sort('ACCTNO')

            cnt = 0
            totbal = 0.0
            for det_row in mni_det.iter_rows(named=True):
                cnt += 1
                amount = safe_float(det_row.get('AMOUNT'))
                totbal += amount
                lines.append(
                    f",{cnt},"
                    f"{safe_str(det_row.get('BRANCH'))},"
                    f"{safe_str(det_row.get('ACCTNO'))},"
                    f"{safe_str(det_row.get('CUSTNAME'))},"
                    f"{safe_str(det_row.get('CUSTNO'))},"
                    f"{safe_str(det_row.get('BUSSREG')) if det_row.get('BUSSREG') else safe_str(det_row.get('NEWIC'))},"
                    f"{safe_str(det_row.get('CUSTCD'))},"
                    f"{safe_str(det_row.get('PRODUCT'))},"
                    f"{fmt_amount(amount)},"
                )
            if cnt > 0:
                lines.append(f",,,,,,,,,{fmt_amount(totbal)},")
                lines.append("")

        lines.append("")
        lines.append(",Source: EQU,")
        lines.append("")
        lines.append(",NO,DEALREF,DEALTYPE,NAME,CUST MNEMONIC,AMOUNT,")

        if not equ_detail.is_empty() and 'LINKID' in equ_detail.columns:
            linkid = 50000000.0 + depid if depid else None
            if linkid is not None:
                equ_det = equ_detail.filter(
                    pl.col('LINKID').is_not_null() & (pl.col('LINKID') == linkid) &
                    pl.col('AMOUNT').is_not_null() & (pl.col('AMOUNT') > 0) &
                    pl.col('EXCL').is_not_null() & (pl.col('EXCL') != 'Y') &
                    pl.col('BIC').is_not_null() & (~pl.col('BIC').is_in(EQU_DETAIL_EXCLUDE_BICS))
                )
                cnt = 0
                totbal = 0.0
                for det_row in equ_det.iter_rows(named=True):
                    cnt += 1
                    amount = safe_float(det_row.get('AMOUNT'))
                    totbal += amount
                    lines.append(
                        f",{cnt},"
                        f"{safe_str(det_row.get('DEALREF'))},"
                        f"{safe_str(det_row.get('DEALTYPE'))},"
                        f"{safe_str(det_row.get('CUSTNAME'))},"
                        f"{safe_str(det_row.get('CUSTNO'))},"
                        f"{fmt_amount(amount)},"
                    )
                if cnt > 0:
                    lines.append(f",,,,,{fmt_amount(totbal)},")
                    lines.append("")
        lines.append("")

    return lines

# =============================================================================
# REPORT: TOP 100 BY PRODUCT
# =============================================================================
def generate_top100_by_product(alltot, mni_detail, equ_detail, rep_vars):
    lines = []
    top100 = alltot.head(100) if not alltot.is_empty() else pl.DataFrame()
    if top100.is_empty():
        print("  No product records found")
        return lines, pl.DataFrame()

    top100 = top100.with_columns([(pl.arange(0, len(top100)) + 1).alias('RANK')])

    lines.append("PUBLIC BANK BERHAD")
    lines.append(f"TOP 100 LARGEST DEPOSITORS AS AT {rep_vars['rdate']}")
    lines.append("")
    lines.append("(i) Top 100 Depositors by Products")
    lines.append("")
    lines.append(",NOBS,DEPOSITORS,TOTAL BALANCE,FIXED DEPOSIT,SAVINGS,DEMAND DEPOSIT,"
                 "SHORT TERM DEPOSIT,NID ISSUED,INTERBANK BORROWING,"
                 "REPOS,DUAL CURRENCY INVESTMENT,GOLD INVESTMENT,VOSTRO,")

    for row in top100.iter_rows(named=True):
        lines.append(
            f",{safe_float(row['RANK']):.0f},{safe_str(row['DEPGRP'])},"
            f"{fmt_amount(row.get('TOT'))},"
            f"{fmt_amount(row.get('FD'))},"
            f"{fmt_amount(row.get('SA'))},"
            f"{fmt_amount(row.get('CA'))},"
            f"{fmt_amount(row.get('STD'))},"
            f"{fmt_amount(row.get('NID'))},"
            f"{fmt_amount(row.get('IBB'))},"
            f"{fmt_amount(row.get('REPO'))},"
            f"{fmt_amount(row.get('DCI'))},"
            f"{fmt_amount(row.get('GOLD'))},"
            f"{fmt_amount(row.get('VOST'))},"
        )

    lines.append("")
    lines.append("(ii) Detail Accounts Listing for Top 100 Depositors")
    lines.append("")

    for row in top100.iter_rows(named=True):
        depid = safe_float(row['DEPID'])
        rank = safe_float(row['RANK'], 0)
        depgrp = safe_str(row['DEPGRP'])

        lines.append(f",{rank:.0f},{depgrp} ({depid:.0f}),")
        lines.append("")
        lines.append(",Source: M&I,")
        lines.append("")
        lines.append(",NO,BRANCH,ACCTNO,CUSTNAME,CUSTNO,BUSSREG,CUSTCD,PRODUCT,BALANCE,")

        if not mni_detail.is_empty() and 'DEPID' in mni_detail.columns:
            mni_det = mni_detail.filter(
                pl.col('DEPID').is_not_null() & (pl.col('DEPID') == depid) &
                pl.col('AMOUNT').is_not_null() & (pl.col('AMOUNT') > 0)
            ).sort('ACCTNO')
            cnt = 0
            totbal = 0.0
            for det_row in mni_det.iter_rows(named=True):
                cnt += 1
                amount = safe_float(det_row.get('AMOUNT'))
                totbal += amount
                lines.append(
                    f",{cnt},"
                    f"{safe_str(det_row.get('BRANCH'))},"
                    f"{safe_str(det_row.get('ACCTNO'))},"
                    f"{safe_str(det_row.get('CUSTNAME'))},"
                    f"{safe_str(det_row.get('CUSTNO'))},"
                    f"{safe_str(det_row.get('BUSSREG')) if det_row.get('BUSSREG') else safe_str(det_row.get('NEWIC'))},"
                    f"{safe_str(det_row.get('CUSTCD'))},"
                    f"{safe_str(det_row.get('PRODUCT'))},"
                    f"{fmt_amount(amount)},"
                )
            if cnt > 0:
                lines.append(f",,,,,,,,,{fmt_amount(totbal)},")
                lines.append("")

        lines.append("")
        lines.append(",Source: EQU,")
        lines.append("")
        lines.append(",NO,DEALREF,DEALTYPE,NAME,CUST MNEMONIC,AMOUNT,")

        if not equ_detail.is_empty() and 'LINKID' in equ_detail.columns:
            linkid = 50000000.0 + depid if depid else None
            if linkid is not None:
                equ_det = equ_detail.filter(
                    pl.col('LINKID').is_not_null() & (pl.col('LINKID') == linkid) &
                    pl.col('AMOUNT').is_not_null() & (pl.col('AMOUNT') > 0)
                )
                cnt = 0
                totbal = 0.0
                for det_row in equ_det.iter_rows(named=True):
                    cnt += 1
                    amount = safe_float(det_row.get('AMOUNT'))
                    totbal += amount
                    lines.append(
                        f",{cnt},"
                        f"{safe_str(det_row.get('DEALREF'))},"
                        f"{safe_str(det_row.get('DEALTYPE'))},"
                        f"{safe_str(det_row.get('CUSTNAME'))},"
                        f"{safe_str(det_row.get('CUSTNO'))},"
                        f"{fmt_amount(amount)},"
                    )
                if cnt > 0:
                    lines.append(f",,,,,{fmt_amount(totbal)},")
                    lines.append("")
        lines.append("")

    print(f"  Generated Top 100: {len(top100)} records")
    return lines, top100

# =============================================================================
# MATURITY REPORT — built from per-account detail streams
# =============================================================================
def compute_maturity_buckets(top100, mni_detail, equ_detail):
    """
    Mirror SAS:
      ALLTOT = ALLMNI (detail) + ALLEQU (detail)
      BY RANK CMMCODE -> LCRCMM
      BIC  = SUBSTR(CMMCODE,1,5)
      REM  = SUBSTR(CMMCODE,8,2)
      ITEM = PUT(BIC, $BICTAG)
      IF BIC IN ('95312','95313','96313','9531X','953XX') THEN REM = '07'
      BUC1..BUC7 by REM
      CMM (RANK+ITEM), P1CMM (RANK+PART1), P2CMM (RANK) unioned
    """
    if top100.is_empty():
        return pl.DataFrame()

    rank_map = top100.select([
        pl.col('DEPID').cast(pl.Float64).alias('DEPID'),
        pl.col('RANK').cast(pl.Float64),
    ])

    pieces = []

    if (not mni_detail.is_empty()
            and 'CMMCODE' in mni_detail.columns
            and 'AMOUNT' in mni_detail.columns
            and 'DEPID' in mni_detail.columns):
        m = (mni_detail
             .select(['DEPID', 'CMMCODE', 'AMOUNT'])
             .with_columns(pl.col('DEPID').cast(pl.Float64)))
        m = m.join(rank_map, on='DEPID', how='inner')
        pieces.append(m)

    if (not equ_detail.is_empty()
            and 'CMMCODE' in equ_detail.columns
            and 'AMOUNT' in equ_detail.columns
            and 'LINKID' in equ_detail.columns):
        e = (equ_detail
             .select(['LINKID', 'CMMCODE', 'AMOUNT'])
             .with_columns([
                 (pl.col('LINKID').cast(pl.Float64) - 50000000.0).alias('DEPID')
             ])
             .drop('LINKID'))
        e = e.join(rank_map, on='DEPID', how='inner')
        pieces.append(e)

    if not pieces:
        return pl.DataFrame()

    src = pl.concat(pieces, how='vertical_relaxed')

    src = src.with_columns([
        pl.col('CMMCODE').cast(pl.Utf8).str.slice(0, 5).alias('BIC'),
        pl.col('CMMCODE').cast(pl.Utf8).str.slice(7, 2).alias('REM'),
    ])

    def bic_to_tag(bic):
        return BIC_TAG.get(bic, '')

    src = src.with_columns([
        pl.col('BIC').map_elements(bic_to_tag, return_dtype=pl.Utf8).alias('ITEM')
    ]).filter(pl.col('ITEM') != '')

    if src.is_empty():
        return pl.DataFrame()

    src = src.with_columns([
        pl.when(pl.col('BIC').is_in(list(NO_MATURITY_BICS)))
        .then(pl.lit('07')).otherwise(pl.col('REM')).alias('REM'),
        pl.col('ITEM').str.slice(0, 2).alias('PART1'),
    ])

    src = src.with_columns([
        pl.when(pl.col('REM') == '01').then(pl.col('AMOUNT')).otherwise(0.0).alias('BUC1'),
        pl.when(pl.col('REM') == '02').then(pl.col('AMOUNT')).otherwise(0.0).alias('BUC2'),
        pl.when(pl.col('REM') == '03').then(pl.col('AMOUNT')).otherwise(0.0).alias('BUC3'),
        pl.when(pl.col('REM') == '04').then(pl.col('AMOUNT')).otherwise(0.0).alias('BUC4'),
        pl.when(pl.col('REM') == '05').then(pl.col('AMOUNT')).otherwise(0.0).alias('BUC5'),
        pl.when(pl.col('REM') == '06').then(pl.col('AMOUNT')).otherwise(0.0).alias('BUC6'),
        pl.when(pl.col('REM') == '07').then(pl.col('AMOUNT')).otherwise(0.0).alias('BUC7'),
    ])

    agg_exprs = [
        pl.col('AMOUNT').sum(),
        pl.col('BUC1').sum(), pl.col('BUC2').sum(), pl.col('BUC3').sum(),
        pl.col('BUC4').sum(), pl.col('BUC5').sum(), pl.col('BUC6').sum(),
        pl.col('BUC7').sum(),
    ]

    # FIX: canonical column order — prevents "schema names differ" on concat
    FINAL_COLS = ['RANK', 'ITEM', 'AMOUNT',
                  'BUC1', 'BUC2', 'BUC3', 'BUC4', 'BUC5', 'BUC6', 'BUC7']

    cmm = (src.group_by(['RANK', 'ITEM'])
              .agg(agg_exprs)
              .select(FINAL_COLS))

    p1 = (src.group_by(['RANK', 'PART1'])
              .agg(agg_exprs)
              .with_columns((pl.col('PART1') + pl.lit('.99')).alias('ITEM'))
              .select(FINAL_COLS))

    p2 = (src.group_by(['RANK'])
              .agg(agg_exprs)
              .with_columns(pl.lit('C9.99').alias('ITEM'))
              .select(FINAL_COLS))

    return pl.concat([cmm, p1, p2], how='vertical_relaxed').sort(['RANK', 'ITEM'])


def generate_maturity_report(top100, mni_detail, equ_detail, rep_vars):
    lines = []
    if top100.is_empty():
        return lines

    lines.append("PUBLIC BANK BERHAD")
    lines.append(f"TOP 100 DEPOSITORS BY CONTRACTUAL MATURITY AS AT {rep_vars['rdate']}")
    lines.append("")
    lines.append("(iii) Top 100 Depositors by Contractual Maturity")

    template_items = [
        ('A1.01', 'FIXED DEPOSIT'), ('A1.02', 'SAVINGS'),
        ('A1.03', 'DEMAND DEPOSIT'), ('A1.04', 'REPO'),
        ('A1.05', 'INTERBANK BORROWING'), ('A1.06', 'SHORT TERM DEPOSIT'),
        ('A1.07', 'NID ISSUED'), ('A1.08', 'DUAL CURRENCY INVESTMENT'),
        ('A1.09', 'VOSTRO'), ('A1.10', 'GOLD INVESTMENT'),
        ('A1.99', 'RETAIL SUBTOTAL'),
        ('B1.01', 'FIXED DEPOSIT'), ('B1.02', 'DEMAND DEPOSIT'),
        ('B1.03', 'REPO'), ('B1.04', 'INTERBANK BORROWING'),
        ('B1.05', 'SHORT TERM DEPOSIT'), ('B1.06', 'NID ISSUED'),
        ('B1.07', 'DUAL CURRENCY INVESTMENT'),
        ('B1.99', 'WHOLESALE SUBTOTAL'),
        ('C9.99', 'GRAND TOTAL'),
    ]

    mat = compute_maturity_buckets(top100, mni_detail, equ_detail)
    if mat.is_empty():
        print("  Warning: maturity buckets empty - writing zero rows")

    lookup = {}
    if not mat.is_empty():
        for r in mat.iter_rows(named=True):
            lookup[(int(safe_float(r['RANK'])), safe_str(r['ITEM']))] = r

    for row in top100.iter_rows(named=True):
        rank = int(safe_float(row['RANK'], 0))
        depgrp = safe_str(row['DEPGRP'])

        lines.append("")
        lines.append(f",{rank},{depgrp},")
        lines.append(",DEPOSIT TYPE,UP TO 1 WEEK,> 1 WK - 1 MTH,"
                     "> 1 - 3 MTHS,> 3 - 6 MTHS,> 6 MTHS -  1 YR,"
                     "> 1 YEAR,NO SPECIFIC MATURITY,TOTAL,")

        for item_code, desc in template_items:
            r = lookup.get((rank, item_code))
            if r is None:
                bucs, total = [0.0] * 7, 0.0
            else:
                bucs = [safe_float(r.get(f'BUC{i}')) for i in range(1, 8)]
                total = safe_float(r.get('AMOUNT'))
            lines.append(f",{desc}," +
                         ",".join(fmt_amount(b) for b in bucs) +
                         f",{fmt_amount(total)},")

    return lines

# =============================================================================
# PBBLNFMT APPLICATION (signature-aware)
# =============================================================================
def apply_pbblnfmt(fpath):
    if PBBLNFMT is None:
        return

    fn = getattr(PBBLNFMT, 'apply_format', None)
    if fn is None:
        fn = getattr(PBBLNFMT, 'main', None)
    if fn is None:
        print(f"  Warning: PBBLNFMT has no apply_format/main")
        return

    sig = inspect.signature(fn)
    params = list(sig.parameters.values())
    kwargs = {}
    fmt_name = getattr(PBBLNFMT, 'DEFAULT_FORMAT', None) or 'PBBLNFMT'

    for p in params:
        if p.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
            continue
        name = p.name.lower()
        if any(k in name for k in ('path', 'file', 'inp', 'src')):
            kwargs[p.name] = str(fpath)
        elif any(k in name for k in ('format', 'fmt')):
            kwargs[p.name] = fmt_name
        elif p.default is inspect.Parameter.empty:
            kwargs[p.name] = str(fpath)

    try:
        fn(**kwargs)
        print(f"  ✓ Formatted: {fpath}")
    except Exception as e:
        print(f"  Warning formatting {fpath}: {e} (signature={sig})")

# =============================================================================
# MAIN
# =============================================================================
def main():
    print("=" * 60)
    print("EIBMTLCR - Top Depositors Report")
    print("=" * 60)

    rep_vars = get_report_vars()
    print(f"\nReport Date: {rep_vars['rdate']}")
    print(f"Report Month: {rep_vars['reptmon']}")

    print("\nLoading exclusion lists...")
    excl_cis, excl_equ = get_exclusion_lists()
    print(f"Exclusions: CIS={len(excl_cis)}, EQU={len(excl_equ)}")

    print("\n" + "=" * 40)
    print("Processing M&I...")
    print("=" * 40)
    mni_sum, mni_detail = process_mni(rep_vars, excl_cis)
    print(f"M&I Summary: {len(mni_sum)} groups")
    print(f"M&I Detail: {len(mni_detail)} records")

    print("\n" + "=" * 40)
    print("Processing Equity...")
    print("=" * 40)
    equ_sum, equ_detail = process_equity(rep_vars, excl_equ)
    print(f"Equity Summary: {len(equ_sum)} groups")
    print(f"Equity Detail: {len(equ_detail)} records")

    if mni_sum.is_empty() and equ_sum.is_empty():
        print("\n  ERROR: both M&I and Equity are empty — nothing to report. Aborting.")
        sys.exit(1)

    print("\n" + "=" * 40)
    print("Consolidating...")
    print("=" * 40)
    allsrc, alltot2, alltot = consolidate_sources(mni_sum, equ_sum)
    print(f"Consolidated Detail: {len(allsrc)} records")
    print(f"TOT2 Summary: {len(alltot2)} groups")
    print(f"Product Summary: {len(alltot)} groups")

    print("\n" + "=" * 40)
    print("Generating reports...")
    print("=" * 40)

    ind_lines, ind_top = generate_top50_report(alltot2, 'I', 'Individual', rep_vars)
    corp_lines, corp_top = generate_top50_report(alltot2, 'C', 'Corporate', rep_vars)
    ind_detail = generate_detail_listing(ind_top, mni_detail, equ_detail, 'Individual')
    corp_detail = generate_detail_listing(corp_top, mni_detail, equ_detail, 'Corporate')

    prod_lines, prod_top = generate_top100_by_product(alltot, mni_detail, equ_detail, rep_vars)
    prod_detail = generate_detail_listing(prod_top, mni_detail, equ_detail, 'Product')

    maturity_lines = generate_maturity_report(prod_top, mni_detail, equ_detail, rep_vars)

    print("\n" + "=" * 40)
    print("Writing output files...")
    print("=" * 40)

    output_files = {
        'COFOUTI.txt': ind_lines + ind_detail,
        'COFOUTC.txt': corp_lines + corp_detail,
        'COFOUT1.txt': prod_lines,
        'COFOUT2.txt': prod_detail,
        'COFOUT3.txt': maturity_lines,
    }

    for fname, content in output_files.items():
        fpath = OUTPUT_DIR / fname
        with open(fpath, 'w', encoding='utf-8') as f:
            for line in content:
                f.write(f"{line}\n")
        print(f"✓ {fpath} - {len(content)} lines")

    if PBBLNFMT:
        print("\n" + "=" * 40)
        print("Applying PBBLNFMT formatting...")
        print("=" * 40)
        for fname in output_files.keys():
            fpath = OUTPUT_DIR / fname
            if fpath.exists():
                apply_pbblnfmt(fpath)

    print("\n" + "=" * 60)
    print("✓ EIBMTLCR Complete")
    print(f"Output directory: {OUTPUT_DIR}")
    print("=" * 60)

if __name__ == "__main__":
    main()

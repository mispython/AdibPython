"""
EIIMTLCR - Top Depositors Report (Islamic Banking)
Polars port of the SAS EIIMTLCR, aligned with EIBMTLCR style.
"""

import pyreadstat
import polars as pl
from datetime import datetime, timedelta
from pathlib import Path
import sys
import os
import inspect

# =============================================================================
# PBBLNFMT
# =============================================================================
try:
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "pbblnfmt",
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "PBBLNFMT.py")
    )
    PBBLNFMT = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(PBBLNFMT)
    print("✓ PBBLNFMT module loaded")
except Exception as e:
    PBBLNFMT = None
    print(f"Warning: PBBLNFMT not loaded: {e}")

# =============================================================================
# CONFIGURATION
# =============================================================================
CMM_DIR = Path('/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIMTLCR/')
EQU_DIR = CMM_DIR  # same dir per SAS pattern (LCR.CMM / LCR.EQU)

LIST_DIR = Path('/exdwh/host/lcr/pibb/listdata/')

KEEP_TOP_DEP_EXCL_PIBB_FILE     = LIST_DIR / 'keep_top_dep_excl_pibb.sas7bdat'
KEEP_TOP_DEP_EXCL_EQU_PIBB_FILE = LIST_DIR / 'keep_top_dep_excl_equ_pibb.sas7bdat'
ICOF_MNI_DEPOSITOR_LIST_FILE    = LIST_DIR / 'icof_mni_depositor_list.sas7bdat'
ICOF_EQU_DEPOSITOR_LIST_FILE    = LIST_DIR / 'icof_equ_depositor_list.sas7bdat'

TEMPLATE_FILE = Path('/exdwh/host/lcr/templ.txt')

OUTPUT_DIR = Path('/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIIMTLCR/')
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# SAS: LIST.ALLTOT written here
LIST_OUTPUT_DIR = LIST_DIR
LIST_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Islamic SAS BIC_TAG (A1.01..B1.06 only; NO VOST/GOLD/DCI)
BIC_TAG = {
    '95315': 'A1.01', '95317': 'A1.02', '95312': 'A1.03', '95313': 'A1.04',
    '95810': 'A1.05', '95820': 'A1.06', '95830': 'A1.07', '95840': 'A1.08',
    '96317': 'B1.01', '96313': 'B1.02', '96810': 'B1.03', '96820': 'B1.04',
    '96830': 'B1.05', '96840': 'B1.06',
}

# SAS LCRCMM: IF BIC IN ('95312','95313','96313') THEN REM = '07'
NO_MATURITY_BICS = {'95312', '95313', '96313'}

# Detail listing exclusion for both COFOUTI/COFOUTC (SAS ALLMNI+ALLEQU WHERE ...)
TOPDETAIL_EXCLUDE_BICS = {'95810', '96810', '95820', '96820'}

DLM = '\x05'

# =============================================================================
# HELPERS
# =============================================================================
def read_sas7bdat(filepath):
    try:
        df, _ = pyreadstat.read_sas7bdat(str(filepath))
        df.columns = [c.upper() for c in df.columns]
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

def get_column_type(df, col):
    return df[col].dtype if col in df.columns else None

def align_columns(df1, df2):
    if df1.is_empty() or df2.is_empty():
        return df1, df2
    all_cols = list(set(list(df1.columns) + list(df2.columns)))
    for col in all_cols:
        if col not in df1.columns:
            t = get_column_type(df2, col)
            if t in (pl.Utf8, pl.Categorical):
                df1 = df1.with_columns(pl.lit("").cast(pl.Utf8).alias(col))
            elif t in (pl.Float64, pl.Float32):
                df1 = df1.with_columns(pl.lit(0.0).alias(col))
            elif t in (pl.Int64, pl.Int32, pl.Int16, pl.Int8):
                df1 = df1.with_columns(pl.lit(0).alias(col))
            else:
                df1 = df1.with_columns(pl.lit(None).cast(t).alias(col))
    for col in all_cols:
        if col not in df2.columns:
            t = get_column_type(df1, col)
            if t in (pl.Utf8, pl.Categorical):
                df2 = df2.with_columns(pl.lit("").cast(pl.Utf8).alias(col))
            elif t in (pl.Float64, pl.Float32):
                df2 = df2.with_columns(pl.lit(0.0).alias(col))
            elif t in (pl.Int64, pl.Int32, pl.Int16, pl.Int8):
                df2 = df2.with_columns(pl.lit(0).alias(col))
            else:
                df2 = df2.with_columns(pl.lit(None).cast(t).alias(col))
    return df1.select(all_cols), df2.select(all_cols)

def safe_concat(dfs):
    if not dfs:
        return pl.DataFrame()
    non_empty = [d for d in dfs if not d.is_empty()]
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
        return str(int(f)) if f == int(f) else str(f)
    except (ValueError, TypeError):
        return str(val).strip()

# =============================================================================
# DATE — SAS LCR.REPTDATE -> we use yesterday per user
# =============================================================================
def get_report_vars():
    reptdate = datetime.now() - timedelta(days=1)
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

    # SAS: FROM LIST.KEEP_TOP_DEP_EXCL_PIBB WHERE CUSTNO > 0
    df = read_sas7bdat(KEEP_TOP_DEP_EXCL_PIBB_FILE)
    if not df.is_empty() and 'CUSTNO' in df.columns:
        vals = df.filter(pl.col('CUSTNO') > 0)['CUSTNO'].to_list()
        excl_cis = {norm_custno(v) for v in vals}
    print(f"  CIS exclusions: {len(excl_cis)}")

    # SAS: FROM LIST.KEEP_TOP_DEP_EXCL_EQU_PIBB WHERE CUSTNO NE ''
    df = read_sas7bdat(KEEP_TOP_DEP_EXCL_EQU_PIBB_FILE)
    if not df.is_empty() and 'CUSTNO' in df.columns:
        vals = df.filter(pl.col('CUSTNO').cast(pl.Utf8) != '')['CUSTNO'].to_list()
        excl_equ = {norm_custno(v) for v in vals}
    print(f"  EQU exclusions: {len(excl_equ)}")

    return excl_cis, excl_equ

# =============================================================================
# M&I PROCESSING (SAS: PROC SORT LCR.CMM&REPTMON -> merge by NEWIC, then CUSTNO)
# =============================================================================
def process_mni(rep_vars, excl_cis):
    cmm_file = CMM_DIR / f"cmm{rep_vars['reptmon']}.sas7bdat"
    print(f"  Reading CMM: {cmm_file}")
    cmm = read_sas7bdat(cmm_file)
    if cmm.is_empty():
        print(f"  ERROR: CMM missing/empty for month {rep_vars['reptmon']}")
        return pl.DataFrame(), pl.DataFrame()
    print(f"  CMM: {len(cmm)} records")

    # SAS: PROC SORT by NEWIC
    if 'NEWIC' in cmm.columns:
        cmm = cmm.sort('NEWIC', nulls_last=True)

    # COF_MNI_IDNO (by BUSSREG)
    cof_idno = pl.DataFrame()
    cof = read_sas7bdat(ICOF_MNI_DEPOSITOR_LIST_FILE)
    if not cof.is_empty() and 'BUSSREG' in cof.columns:
        cof_idno = (cof.unique(subset=['BUSSREG'])
                       .select([c for c in ['DEPID', 'DEPGRP', 'BUSSREG'] if c in cof.columns])
                       .rename({'BUSSREG': 'NEWIC'}))

    # SAS step 1: MERGE CMM(IN=A) COF_MNI_IDNO(RENAME BUSSREG=NEWIC); BY NEWIC
    mni1 = cmm.clone()
    if not cof_idno.is_empty() and 'NEWIC' in cmm.columns:
        for c in ['DEPID', 'DEPGRP']:
            if c in mni1.columns:
                mni1 = mni1.drop(c)
        mni1 = mni1.join(cof_idno, on='NEWIC', how='left')

    # SAS: IF CUSTNO IN (&EXCLCIS) THEN EXCL='Y';
    if 'CUSTNO' in mni1.columns:
        cust_str = mni1['CUSTNO'].map_elements(norm_custno, return_dtype=pl.Utf8)
        mni1 = mni1.with_columns([
            pl.when(cust_str.is_in(list(excl_cis)))
              .then(pl.lit('Y')).otherwise(pl.lit('N')).alias('EXCL')
        ])
    else:
        mni1 = mni1.with_columns([pl.lit('N').alias('EXCL')])

    # SAS: IF DEPID > 0 THEN OUTPUT MNISRC1; ELSE OUTPUT XMNISRC(DROP=DEPID DEPGRP);
    if 'DEPID' in mni1.columns:
        mni1_matched = mni1.filter(pl.col('DEPID').is_not_null() & (pl.col('DEPID') > 0))
        mni1_unmatched = mni1.filter(pl.col('DEPID').is_null() | (pl.col('DEPID') == 0))
        mni1_unmatched = mni1_unmatched.drop([c for c in ['DEPID', 'DEPGRP'] if c in mni1_unmatched.columns])
    else:
        mni1_matched = pl.DataFrame()
        mni1_unmatched = mni1

    # SAS step 2: PROC SORT XMNISRC by CUSTNO; merge with COF_MNI_CUST (by CUSTNO)
    cof_cust = pl.DataFrame()
    if not cof.is_empty() and 'CUSTNO' in cof.columns:
        cof_cust = (cof.unique(subset=['CUSTNO'])
                      .select([c for c in ['DEPID', 'DEPGRP', 'CUSTNO'] if c in cof.columns]))

    mni2_matched = pl.DataFrame()
    mni2_unmatched = mni1_unmatched
    if not mni1_unmatched.is_empty() and not cof_cust.is_empty() and 'CUSTNO' in mni1_unmatched.columns:
        mni2_in = mni1_unmatched.clone()
        for c in ['DEPID', 'DEPGRP']:
            if c in mni2_in.columns:
                mni2_in = mni2_in.drop(c)
        mni2 = mni2_in.join(cof_cust, on='CUSTNO', how='left')
        if 'DEPID' in mni2.columns:
            mni2_matched = mni2.filter(pl.col('DEPID').is_not_null() & (pl.col('DEPID') > 0))
            mni2_unmatched = mni2.filter(pl.col('DEPID').is_null() | (pl.col('DEPID') == 0))
            mni2_unmatched = mni2_unmatched.drop([c for c in ['DEPID'] if c in mni2_unmatched.columns])
        else:
            mni2_unmatched = mni2

    # SAS: XMNISRC RETAIN DEPID; IF _N_=1 THEN DEPID=5000; IF FIRST.CUSTNO THEN DEPID+1;
    #      DEPGRP = CUSTNAME
    mni3 = pl.DataFrame()
    if not mni2_unmatched.is_empty() and 'CUSTNO' in mni2_unmatched.columns:
        mni3 = mni2_unmatched.sort('CUSTNO', nulls_last=True).clone()
        uniq = mni3.select('CUSTNO').unique().sort('CUSTNO', nulls_last=True)
        if not uniq.is_empty():
            uniq = uniq.with_columns([
                (pl.arange(0, len(uniq)) + 5001).cast(pl.Float64).alias('DEPID_NEW')
            ])
            mni3 = mni3.join(uniq, on='CUSTNO', how='left')
            if 'DEPID' in mni3.columns:
                mni3 = mni3.with_columns([pl.coalesce(['DEPID', 'DEPID_NEW']).alias('DEPID')])
            else:
                mni3 = mni3.with_columns([pl.col('DEPID_NEW').alias('DEPID')])
            if 'CUSTNAME' in mni3.columns:
                mni3 = mni3.with_columns([pl.col('CUSTNAME').cast(pl.Utf8).alias('DEPGRP')])
            else:
                mni3 = mni3.with_columns([pl.lit('').alias('DEPGRP')])
            mni3 = mni3.drop(['DEPID_NEW'], strict=False)

    mni_all = safe_concat([mni1_matched, mni2_matched, mni3])
    if mni_all.is_empty():
        return pl.DataFrame(), pl.DataFrame()
    print(f"  Total M&I records: {len(mni_all)}")

    if 'CMMCODE' not in mni_all.columns or 'AMOUNT' not in mni_all.columns:
        return pl.DataFrame(), mni_all

    mni_all = mni_all.with_columns([
        pl.col('CMMCODE').cast(pl.Utf8).str.slice(0, 5).alias('BIC')
    ])

    # SAS SELECT(BIC): FD/SA/CA/RNID; OTHERWISE DELETE
    mni_all = mni_all.with_columns([
        pl.when(pl.col('BIC').is_in(['95315', '96315', '95317', '96317']))
          .then(pl.col('AMOUNT')).otherwise(0.0).alias('FD'),
        pl.when(pl.col('BIC') == '95312').then(pl.col('AMOUNT')).otherwise(0.0).alias('SA'),
        pl.when(pl.col('BIC').is_in(['95313', '96313'])).then(pl.col('AMOUNT')).otherwise(0.0).alias('CA'),
        pl.when(pl.col('BIC').is_in(['95840', '96840'])).then(pl.col('AMOUNT')).otherwise(0.0).alias('RNID'),
    ])

    # SAS: IF EXCL NE 'Y' THEN FD2=FD; SA2=SA; CA2=CA; RNID2=RNID;
    mni_all = mni_all.with_columns([
        pl.when(pl.col('EXCL') != 'Y').then(pl.col('FD')).otherwise(0.0).alias('FD2'),
        pl.when(pl.col('EXCL') != 'Y').then(pl.col('SA')).otherwise(0.0).alias('SA2'),
        pl.when(pl.col('EXCL') != 'Y').then(pl.col('CA')).otherwise(0.0).alias('CA2'),
        pl.when(pl.col('EXCL') != 'Y').then(pl.col('RNID')).otherwise(0.0).alias('RNID2'),
    ])

    # SAS: IF CUSTCD IN ('77','78','95','96') THEN CUSTYPE='I'; ELSE 'C'
    if 'CUSTCD' in mni_all.columns:
        mni_all = mni_all.with_columns([
            pl.when(pl.col('CUSTCD').cast(pl.Utf8).is_in(['77', '78', '95', '96']))
              .then(pl.lit('I')).otherwise(pl.lit('C')).alias('CUSTYPE')
        ])
    else:
        mni_all = mni_all.with_columns([pl.lit('C').alias('CUSTYPE')])

    # OTHERWISE DELETE
    keep_bics = ['95315', '96315', '95317', '96317', '95312', '95313', '96313', '95840', '96840']
    mni_all = mni_all.filter(pl.col('BIC').is_in(keep_bics))
    print(f"  M&I after product filter: {len(mni_all)}")

    mni_sum = pl.DataFrame()
    if not mni_all.is_empty():
        grp = [c for c in ['DEPID', 'DEPGRP', 'CUSTYPE'] if c in mni_all.columns]
        agg = [c for c in ['FD', 'SA', 'CA', 'RNID', 'FD2', 'SA2', 'CA2', 'RNID2']
               if c in mni_all.columns]
        mni_sum = mni_all.group_by(grp).agg([pl.col(c).sum() for c in agg]).sort(grp)

    return mni_sum, mni_all

# =============================================================================
# EQUITY PROCESSING
# =============================================================================
def process_equity(rep_vars, excl_equ):
    equ_file = EQU_DIR / f"equ{rep_vars['reptmon']}.sas7bdat"
    print(f"  Reading EQU: {equ_file}")
    equ = read_sas7bdat(equ_file)
    if equ.is_empty():
        print(f"  ERROR: EQU missing/empty for month {rep_vars['reptmon']}")
        return pl.DataFrame(), pl.DataFrame()
    print(f"  EQU: {len(equ)} records")

    # SAS: WHERE CUSTNO NE ''
    if 'CUSTNO' in equ.columns:
        equ = equ.filter(pl.col('CUSTNO').cast(pl.Utf8) != '')

    # SAS: IF CUSTNO IN (&EXCLEQU) THEN EXCL='Y';
    if 'CUSTNO' in equ.columns:
        cust_str = equ['CUSTNO'].map_elements(norm_custno, return_dtype=pl.Utf8)
        equ = equ.with_columns([
            pl.when(cust_str.is_in(list(excl_equ)))
              .then(pl.lit('Y')).otherwise(pl.lit('N')).alias('EXCL')
        ])

    equ = equ.sort('CUSTNO', nulls_last=True)

    cof = read_sas7bdat(ICOF_EQU_DEPOSITOR_LIST_FILE)
    cof_cust = pl.DataFrame()
    if not cof.is_empty() and 'CUSTNO' in cof.columns:
        cof_cust = (cof.unique(subset=['CUSTNO'])
                      .select([c for c in ['DEPID', 'DEPGRP', 'CUSTNO', 'LINKID'] if c in cof.columns]))

    equ_matched = pl.DataFrame()
    equ_unmatched = equ
    if not cof_cust.is_empty() and 'CUSTNO' in equ.columns:
        equ_in = equ.clone()
        for c in ['DEPID', 'DEPGRP', 'LINKID']:
            if c in equ_in.columns:
                equ_in = equ_in.drop(c)
        equ1 = equ_in.join(cof_cust, on='CUSTNO', how='left')
        if 'DEPID' in equ1.columns:
            equ_matched = equ1.filter(pl.col('DEPID').is_not_null() & (pl.col('DEPID') > 0))
            equ_unmatched = equ1.filter(pl.col('DEPID').is_null() | (pl.col('DEPID') == 0))
            equ_unmatched = equ_unmatched.drop([c for c in ['DEPID'] if c in equ_unmatched.columns])
        else:
            equ_unmatched = equ1

    # SAS: XEQUSRC RETAIN DEPID; IF _N_=1 THEN DEPID=50005000; IF FIRST.CUSTNO THEN DEPID+1;
    #      IF DEPGRP='' THEN DEPGRP=CUSTNAME; IF DEPGRP='' THEN DEPGRP=CUSTNO
    equ2 = pl.DataFrame()
    if not equ_unmatched.is_empty() and 'CUSTNO' in equ_unmatched.columns:
        equ2 = equ_unmatched.sort('CUSTNO', nulls_last=True).clone()
        uniq = equ2.select('CUSTNO').unique().sort('CUSTNO', nulls_last=True)
        if not uniq.is_empty():
            uniq = uniq.with_columns([
                (pl.arange(0, len(uniq)) + 50005001).cast(pl.Float64).alias('DEPID_NEW')
            ])
            equ2 = equ2.join(uniq, on='CUSTNO', how='left')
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
            equ2 = equ2.with_columns([
                pl.when(pl.col('DEPGRP').is_null() | (pl.col('DEPGRP') == ''))
                  .then(pl.col('CUSTNO').cast(pl.Utf8))
                  .otherwise(pl.col('DEPGRP')).alias('DEPGRP')
            ])
            equ2 = equ2.drop(['DEPID_NEW'], strict=False)

    equ_all = safe_concat([equ_matched, equ2])
    if equ_all.is_empty():
        return pl.DataFrame(), pl.DataFrame()
    print(f"  Total EQU records: {len(equ_all)}")

    if 'CMMCODE' not in equ_all.columns or 'AMOUNT' not in equ_all.columns:
        return pl.DataFrame(), equ_all

    equ_all = equ_all.with_columns([
        pl.col('CMMCODE').cast(pl.Utf8).str.slice(0, 5).alias('BIC')
    ])

    # SAS LINKID fill
    if 'LINKID' not in equ_all.columns:
        equ_all = equ_all.with_columns([pl.lit(None).cast(pl.Float64).alias('LINKID')])
    equ_all = equ_all.with_columns([
        pl.when(pl.col('LINKID').is_null())
          .then(50000000.0 + pl.col('DEPID').cast(pl.Float64))
          .otherwise(pl.col('LINKID').cast(pl.Float64)).alias('LINKID')
    ])
    equ_all = equ_all.with_columns([
        pl.when(pl.col('LINKID').is_null())
          .then(pl.col('DEPID').cast(pl.Float64))
          .otherwise(pl.col('LINKID')).alias('LINKID')
    ])

    # SAS SELECT(BIC): STD/NID/IBB/REPO; OTHERWISE DELETE
    equ_all = equ_all.with_columns([
        pl.when(pl.col('BIC').is_in(['95830', '96830'])).then(pl.col('AMOUNT')).otherwise(0.0).alias('STD'),
        pl.when(pl.col('BIC').is_in(['95840', '96840'])).then(pl.col('AMOUNT')).otherwise(0.0).alias('NID'),
        pl.when(pl.col('BIC').is_in(['95810', '96810'])).then(pl.col('AMOUNT')).otherwise(0.0).alias('IBB'),
        pl.when(pl.col('BIC').is_in(['95820', '96820'])).then(pl.col('AMOUNT')).otherwise(0.0).alias('REPO'),
    ])
    equ_all = equ_all.with_columns([
        pl.when(pl.col('EXCL') != 'Y').then(pl.col('STD')).otherwise(0.0).alias('STD2'),
        pl.when(pl.col('EXCL') != 'Y').then(pl.col('NID')).otherwise(0.0).alias('NID2'),
    ])

    if 'CUSTFISS' in equ_all.columns:
        equ_all = equ_all.with_columns([
            pl.when(pl.col('CUSTFISS').cast(pl.Utf8).is_in(['77', '78', '95', '96']))
              .then(pl.lit('I')).otherwise(pl.lit('C')).alias('CUSTYPE')
        ])
    else:
        equ_all = equ_all.with_columns([pl.lit('C').alias('CUSTYPE')])

    keep_bics = ['95830', '96830', '95840', '96840', '95810', '96810', '95820', '96820']
    equ_all = equ_all.filter(pl.col('BIC').is_in(keep_bics))
    print(f"  EQU after product filter: {len(equ_all)}")

    equ_sum = pl.DataFrame()
    if not equ_all.is_empty():
        grp = [c for c in ['LINKID', 'DEPGRP', 'CUSTYPE'] if c in equ_all.columns]
        agg = [c for c in ['STD', 'NID', 'IBB', 'REPO', 'STD2', 'NID2'] if c in equ_all.columns]
        equ_sum = equ_all.group_by(grp).agg([pl.col(c).sum() for c in agg]).sort(grp)
        equ_sum = equ_sum.rename({'LINKID': 'DEPID'})

    return equ_sum, equ_all

# =============================================================================
# CONSOLIDATION — MERGE LIST.MNITOT LIST.EQUTOT BY DEPID
# =============================================================================
def consolidate_sources(mni_sum, equ_sum):
    if mni_sum.is_empty() and equ_sum.is_empty():
        return pl.DataFrame(), pl.DataFrame(), pl.DataFrame()

    mni_prep = mni_sum.clone() if not mni_sum.is_empty() else pl.DataFrame()
    equ_prep = equ_sum.clone() if not equ_sum.is_empty() else pl.DataFrame()

    if not mni_prep.is_empty() and not equ_prep.is_empty():
        equ_sub = equ_prep.select([
            'DEPID',
            pl.col('DEPGRP').alias('DEPGRPEQ'),
            pl.col('CUSTYPE').alias('CUSTYPEQ'),
            'STD', 'NID', 'IBB', 'REPO', 'STD2', 'NID2',
        ])
        allsrc = mni_prep.join(equ_sub, on='DEPID', how='full')
    elif not mni_prep.is_empty():
        allsrc = mni_prep.with_columns([
            pl.lit("").cast(pl.Utf8).alias('DEPGRPEQ'),
            pl.lit("").cast(pl.Utf8).alias('CUSTYPEQ'),
            pl.lit(0.0).alias('STD'), pl.lit(0.0).alias('NID'),
            pl.lit(0.0).alias('IBB'), pl.lit(0.0).alias('REPO'),
            pl.lit(0.0).alias('STD2'), pl.lit(0.0).alias('NID2'),
        ])
    else:
        allsrc = equ_prep.with_columns([
            pl.lit("").cast(pl.Utf8).alias('DEPGRPEQ'),
            pl.lit("").cast(pl.Utf8).alias('CUSTYPEQ'),
            pl.lit(0.0).alias('FD'), pl.lit(0.0).alias('SA'),
            pl.lit(0.0).alias('CA'), pl.lit(0.0).alias('RNID'),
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

    num_cols = ['FD', 'SA', 'CA', 'RNID', 'FD2', 'SA2', 'CA2', 'RNID2',
                'STD', 'NID', 'IBB', 'REPO', 'STD2', 'NID2']
    for c in num_cols:
        if c in allsrc.columns:
            allsrc = allsrc.with_columns([pl.col(c).fill_null(0.0)])

    allsrc = allsrc.with_columns([(pl.col('NID') + pl.col('RNID')).alias('NID_COMB')])
    allsrc = allsrc.with_columns([
        (pl.col('FD') + pl.col('SA') + pl.col('CA') +
         pl.col('STD') + pl.col('NID_COMB') + pl.col('IBB') + pl.col('REPO')).alias('TOT'),
        (pl.col('FD2') + pl.col('SA2') + pl.col('CA2') + pl.col('RNID2')).alias('MNI'),
        (pl.col('STD2') + pl.col('NID2')).alias('EQU'),
        (pl.col('FD2') + pl.col('SA2') + pl.col('CA2') + pl.col('RNID2') +
         pl.col('STD2') + pl.col('NID2')).alias('TOT2'),
    ])

    alltot2 = allsrc.group_by(['DEPID', 'DEPGRP', 'CUSTYPE']).agg([
        pl.col('TOT2').sum(), pl.col('MNI').sum(), pl.col('EQU').sum()
    ]).sort(['CUSTYPE', 'TOT2'], descending=[False, True])

    alltot = allsrc.group_by(['DEPID', 'DEPGRP']).agg([
        pl.col('TOT').sum(), pl.col('FD').sum(), pl.col('SA').sum(),
        pl.col('CA').sum(), pl.col('STD').sum(),
        pl.col('NID_COMB').alias('NID'), pl.col('IBB').sum(),
        pl.col('REPO').sum(),
    ]).sort('TOT', descending=True)

    return allsrc, alltot2, alltot

# =============================================================================
# TOP 50 REPORT (COFOUTI / COFOUTC)
# =============================================================================
def generate_top50_report(alltot2, cust_type, desc, rep_vars):
    lines = []
    top50 = alltot2.filter(pl.col('CUSTYPE') == cust_type).head(50)
    if top50.is_empty():
        print(f"  No {desc} depositors")
        return lines, pl.DataFrame()

    top50 = top50.with_columns([(pl.arange(0, len(top50)) + 1).alias('RANK')])

    lines.append("PUBLIC ISLAMIC BANK BERHAD")
    lines.append(f"TOP 50 LARGEST DEPOSITORS AS AT {rep_vars['rdate']}")
    lines.append("")
    lines.append(f"(i) Top 50 {desc} Depositors by Sources")
    lines.append("")
    lines.append(f"{DLM}NOBS{DLM}DEPOSITORS{DLM}TOTAL BALANCE{DLM}M&I{DLM}EQUATION{DLM}")

    for r in top50.iter_rows(named=True):
        lines.append(
            f"{DLM}{safe_float(r['RANK']):.0f}{DLM}"
            f"{safe_str(r['DEPGRP'])}{DLM}"
            f"{fmt_amount(r['TOT2'])}{DLM}"
            f"{fmt_amount(r['MNI'])}{DLM}"
            f"{fmt_amount(r['EQU'])}{DLM}"
        )
    return lines, top50

# =============================================================================
# DETAIL LISTING
# =============================================================================
def _detail_filter_bic(mni_detail):
    """SAS: WHERE AMOUNT>0 AND EXCL NE 'Y' AND BIC NOT IN ('95810','96810','95820','96820')"""
    if mni_detail.is_empty() or 'BIC' not in mni_detail.columns:
        return mni_detail
    return mni_detail.filter(
        pl.col('AMOUNT').is_not_null() & (pl.col('AMOUNT') > 0) &
        pl.col('EXCL').is_not_null() & (pl.col('EXCL') != 'Y') &
        (~pl.col('BIC').is_in(list(TOPDETAIL_EXCLUDE_BICS)))
    )

def generate_detail_listing(top, mni_detail, equ_detail, desc):
    lines = []
    if top.is_empty():
        return lines

    lines.append("")
    lines.append(f"(ii) Detail Accounts Listing for Top {len(top)} {desc} Depositors")
    lines.append("")

    # Prepare filtered M&I detail
    mni_f = _detail_filter_bic(mni_detail) if not mni_detail.is_empty() else pl.DataFrame()

    for r in top.iter_rows(named=True):
        depid = safe_float(r['DEPID'])
        rank = safe_float(r['RANK'])
        depgrp = safe_str(r['DEPGRP'])

        lines.append(f"{DLM}{rank:.0f}{DLM}{depgrp} ({depid:.0f}){DLM}")
        lines.append("")
        lines.append(f"{DLM}Source: M&I")
        lines.append(f"{DLM}NO{DLM}BRANCH{DLM}ACCTNO{DLM}CUSTNAME{DLM}"
                     f"CUSTNO{DLM}BUSSREG{DLM}CUSTCD{DLM}PRODUCT{DLM}BALANCE{DLM}")

        if not mni_f.is_empty() and 'DEPID' in mni_f.columns:
            det = mni_f.filter(pl.col('DEPID') == depid).sort('ACCTNO', nulls_last=True)
            cnt, tot = 0, 0.0
            for d in det.iter_rows(named=True):
                cnt += 1
                amt = safe_float(d.get('AMOUNT'))
                tot += amt
                lines.append(
                    f"{DLM}{cnt}{DLM}{safe_str(d.get('BRANCH'))}{DLM}"
                    f"{safe_str(d.get('ACCTNO'))}{DLM}{safe_str(d.get('CUSTNAME'))}{DLM}"
                    f"{safe_str(d.get('CUSTNO'))}{DLM}{safe_str(d.get('NEWIC'))}{DLM}"
                    f"{safe_str(d.get('CUSTCD'))}{DLM}{safe_str(d.get('PRODUCT'))}{DLM}"
                    f"{fmt_amount(amt)}{DLM}"
                )
            if cnt > 0:
                lines.append(f"{DLM}{DLM}{DLM}{DLM}{DLM}{DLM}{DLM}{DLM}{DLM}{fmt_amount(tot)}{DLM}")
                lines.append("")

        lines.append(f"\n{DLM}Source: EQU")
        lines.append(f"{DLM}NO{DLM}DEALREF{DLM}DEALTYPE{DLM}NAME{DLM}"
                     f"CUST MNEMONIC{DLM}AMOUNT{DLM}")

        if not equ_detail.is_empty() and 'LINKID' in equ_detail.columns:
            linkid = 50000000.0 + depid
            det = equ_detail.filter(
                (pl.col('LINKID') == linkid) &
                pl.col('AMOUNT').is_not_null() & (pl.col('AMOUNT') > 0) &
                pl.col('EXCL').is_not_null() & (pl.col('EXCL') != 'Y') &
                (~pl.col('BIC').is_in(list(TOPDETAIL_EXCLUDE_BICS)))
            )
            cnt, tot = 0, 0.0
            for d in det.iter_rows(named=True):
                cnt += 1
                amt = safe_float(d.get('AMOUNT'))
                tot += amt
                dealref = safe_str(d.get('DEALREF')) or safe_str(d.get('GWDLR')) or safe_str(d.get('UTDLR'))
                dealtype = safe_str(d.get('DEALTYPE')) or safe_str(d.get('GWDLP')) or safe_str(d.get('UTSTY'))
                lines.append(
                    f"{DLM}{cnt}{DLM}{dealref}{DLM}{dealtype}{DLM}"
                    f"{safe_str(d.get('CUSTNAME'))}{DLM}{safe_str(d.get('CUSTNO'))}{DLM}"
                    f"{fmt_amount(amt)}{DLM}"
                )
            if cnt > 0:
                lines.append(f"{DLM}{DLM}{DLM}{DLM}{DLM}{DLM}{fmt_amount(tot)}{DLM}")
                lines.append("")
        lines.append("")
    return lines

# =============================================================================
# TOP 100 BY PRODUCT (COFOUT1 / COFOUT2)
# =============================================================================
def generate_top100_by_product(alltot, rep_vars):
    lines = []
    top = alltot.head(100) if not alltot.is_empty() else pl.DataFrame()
    if top.is_empty():
        print("  No product records")
        return lines, pl.DataFrame()
    top = top.with_columns([(pl.arange(0, len(top)) + 1).alias('RANK')])

    lines.append("PUBLIC ISLAMIC BANK BERHAD")
    lines.append(f"TOP 100 LARGEST DEPOSITORS AS AT {rep_vars['rdate']}")
    lines.append("")
    lines.append("(i) Top 100 Depositors by Products")
    lines.append("")
    lines.append(f"{DLM}NOBS{DLM}DEPOSITORS{DLM}TOTAL BALANCE{DLM}"
                 f"MGIA/IA/TERM DEPOSIT-I{DLM}SAVINGS{DLM}DEMAND DEPOSIT{DLM}"
                 f"SHORT TERM DEPOSIT{DLM}NID ISSUED{DLM}"
                 f"INTERBANK BORROWING{DLM}REPOS{DLM}")

    for r in top.iter_rows(named=True):
        lines.append(
            f"{DLM}{safe_float(r['RANK']):.0f}{DLM}{safe_str(r['DEPGRP'])}{DLM}"
            f"{fmt_amount(r.get('TOT'))}{DLM}"
            f"{fmt_amount(r.get('FD'))}{DLM}"
            f"{fmt_amount(r.get('SA'))}{DLM}"
            f"{fmt_amount(r.get('CA'))}{DLM}"
            f"{fmt_amount(r.get('STD'))}{DLM}"
            f"{fmt_amount(r.get('NID'))}{DLM}"
            f"{fmt_amount(r.get('IBB'))}{DLM}"
            f"{fmt_amount(r.get('REPO'))}{DLM}"
        )
    return lines, top

def generate_top100_detail(top, mni_detail, equ_detail):
    """SAS: LIST.ALLTOT + ALLTOT (no EXCL filter, only AMOUNT>0)"""
    lines = []
    if top.is_empty():
        return lines

    lines.append("PUBLIC ISLAMIC BANK BERHAD")
    lines.append("")
    lines.append("(ii) Detail Accounts Listing for Top 100 Depositors")
    lines.append("")

    for r in top.iter_rows(named=True):
        depid = safe_float(r['DEPID'])
        rank = safe_float(r['RANK'])
        depgrp = safe_str(r['DEPGRP'])

        lines.append(f"{DLM}{rank:.0f}{DLM}{depgrp} ({depid:.0f}){DLM}")
        lines.append("")
        lines.append(f"{DLM}Source: M&I")
        lines.append(f"{DLM}NO{DLM}BRANCH{DLM}ACCTNO{DLM}CUSTNAME{DLM}"
                     f"CUSTNO{DLM}BUSSREG{DLM}CUSTCD{DLM}PRODUCT{DLM}BALANCE{DLM}")

        if not mni_detail.is_empty() and 'DEPID' in mni_detail.columns:
            det = mni_detail.filter(
                pl.col('DEPID') == depid
            ).filter(pl.col('AMOUNT') > 0).sort('ACCTNO', nulls_last=True)
            cnt, tot = 0, 0.0
            for d in det.iter_rows(named=True):
                cnt += 1
                amt = safe_float(d.get('AMOUNT'))
                tot += amt
                lines.append(
                    f"{DLM}{cnt}{DLM}{safe_str(d.get('BRANCH'))}{DLM}"
                    f"{safe_str(d.get('ACCTNO'))}{DLM}{safe_str(d.get('CUSTNAME'))}{DLM}"
                    f"{safe_str(d.get('CUSTNO'))}{DLM}{safe_str(d.get('NEWIC'))}{DLM}"
                    f"{safe_str(d.get('CUSTCD'))}{DLM}{safe_str(d.get('PRODUCT'))}{DLM}"
                    f"{fmt_amount(amt)}{DLM}"
                )
            if cnt > 0:
                lines.append(f"{DLM}{DLM}{DLM}{DLM}{DLM}{DLM}{DLM}{DLM}{DLM}{fmt_amount(tot)}{DLM}")
                lines.append("")

        lines.append("")
        lines.append(f"{DLM}Source: EQU")
        lines.append(f"{DLM}NO{DLM}DEALREF{DLM}DEALTYPE{DLM}NAME{DLM}"
                     f"CUST MNEMONIC{DLM}AMOUNT{DLM}")

        if not equ_detail.is_empty() and 'LINKID' in equ_detail.columns:
            linkid = 50000000.0 + depid
            det = equ_detail.filter(
                (pl.col('LINKID') == linkid) &
                pl.col('AMOUNT').is_not_null() & (pl.col('AMOUNT') > 0)
            )
            cnt, tot = 0, 0.0
            for d in det.iter_rows(named=True):
                cnt += 1
                amt = safe_float(d.get('AMOUNT'))
                tot += amt
                dealref = safe_str(d.get('DEALREF')) or safe_str(d.get('GWDLR')) or safe_str(d.get('UTDLR'))
                dealtype = safe_str(d.get('DEALTYPE')) or safe_str(d.get('GWDLP')) or safe_str(d.get('UTSTY'))
                lines.append(
                    f"{DLM}{cnt}{DLM}{dealref}{DLM}{dealtype}{DLM}"
                    f"{safe_str(d.get('CUSTNAME'))}{DLM}{safe_str(d.get('CUSTNO'))}{DLM}"
                    f"{fmt_amount(amt)}{DLM}"
                )
            if cnt > 0:
                lines.append(f"{DLM}{DLM}{DLM}{DLM}{DLM}{DLM}{fmt_amount(tot)}{DLM}")
                lines.append("")
        lines.append("")
    return lines

# =============================================================================
# MATURITY (COFOUT3) — exact SAS LCRCMM logic
# =============================================================================
def compute_maturity_buckets(top100, mni_detail, equ_detail):
    """
    SAS: ALLTOT by RANK CMMCODE -> LCRCMM
    BIC=SUBSTR(CMMCODE,1,5); REM=SUBSTR(CMMCODE,8,2)
    ITEM=PUT(BIC,$BICTAG.); IF ITEM NE ''  (filter)
    IF BIC IN ('95312','95313','96313') THEN REM='07'  (Islamic-only)
    BUC1..BUC7 by REM
    CMM (by RANK,ITEM) / P1CMM (by RANK,PART1 -> ITEM=PART1||.99)
    P2CMM (by RANK -> ITEM=C9.99) -> union
    """
    if top100.is_empty():
        return pl.DataFrame()

    rank_map = top100.select([
        pl.col('DEPID').cast(pl.Float64),
        pl.col('RANK').cast(pl.Float64),
    ])

    SRC_COLS = ['RANK', 'CMMCODE', 'AMOUNT']
    pieces = []

    if (not mni_detail.is_empty() and
            'CMMCODE' in mni_detail.columns and
            'AMOUNT' in mni_detail.columns and
            'DEPID' in mni_detail.columns):
        m = (mni_detail.select(['DEPID', 'CMMCODE', 'AMOUNT'])
                       .with_columns(pl.col('DEPID').cast(pl.Float64))
                       .join(rank_map, on='DEPID', how='inner')
                       .select(SRC_COLS))
        pieces.append(m)

    if (not equ_detail.is_empty() and
            'CMMCODE' in equ_detail.columns and
            'AMOUNT' in equ_detail.columns and
            'LINKID' in equ_detail.columns):
        e = (equ_detail.select(['LINKID', 'CMMCODE', 'AMOUNT'])
                       .with_columns((pl.col('LINKID').cast(pl.Float64) - 50000000.0).alias('DEPID'))
                       .drop('LINKID')
                       .join(rank_map, on='DEPID', how='inner')
                       .select(SRC_COLS))
        pieces.append(e)

    if not pieces:
        return pl.DataFrame()

    src = pl.concat(pieces, how='vertical_relaxed')
    if src.is_empty():
        return pl.DataFrame()

    src = src.with_columns([
        pl.col('CMMCODE').cast(pl.Utf8).str.slice(0, 5).alias('BIC'),
        pl.col('CMMCODE').cast(pl.Utf8).str.slice(7, 2).alias('REM'),
    ])

    def bic_to_tag(bic):
        return BIC_TAG.get(bic, '     ')  # SAS OTHER -> '     '

    src = src.with_columns([
        pl.col('BIC').map_elements(bic_to_tag, return_dtype=pl.Utf8).alias('ITEM')
    ])
    # SAS: IF ITEM NE '';
    src = src.filter(pl.col('ITEM').str.strip_chars() != '')
    if src.is_empty():
        return pl.DataFrame()

    # SAS: IF BIC IN ('95312','95313','96313') THEN REM='07';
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

    agg = [pl.col('AMOUNT').sum(),
           pl.col('BUC1').sum(), pl.col('BUC2').sum(), pl.col('BUC3').sum(),
           pl.col('BUC4').sum(), pl.col('BUC5').sum(), pl.col('BUC6').sum(),
           pl.col('BUC7').sum()]
    FINAL = ['RANK', 'ITEM', 'AMOUNT', 'BUC1', 'BUC2', 'BUC3', 'BUC4', 'BUC5', 'BUC6', 'BUC7']

    cmm = src.group_by(['RANK', 'ITEM']).agg(agg).select(FINAL)
    p1 = (src.group_by(['RANK', 'PART1']).agg(agg)
             .with_columns((pl.col('PART1') + pl.lit('.99')).alias('ITEM'))
             .select(FINAL))
    p2 = (src.group_by(['RANK']).agg(agg)
             .with_columns(pl.lit('C9.99').alias('ITEM'))
             .select(FINAL))

    return pl.concat([cmm, p1, p2], how='vertical_relaxed').sort(['RANK', 'ITEM'])

def generate_maturity_report(top100, mni_detail, equ_detail, rep_vars):
    lines = []
    if top100.is_empty():
        return lines

    lines.append("PUBLIC ISLAMIC BANK BERHAD")
    lines.append(f"TOP 100 DEPOSITORS BY CONTRACTUAL MATURITY AS AT {rep_vars['rdate']}")
    lines.append("")
    lines.append("(iii) Top 100 Depositors by Contractual Maturity")

    template_items = [
        ('A1.01', 'FIXED DEPOSIT'),
        ('A1.02', 'FIXED DEPOSIT'),
        ('A1.03', 'SAVINGS'),
        ('A1.04', 'DEMAND DEPOSIT'),
        ('A1.05', 'INTERBANK BORROWING'),
        ('A1.06', 'REPO'),
        ('A1.07', 'SHORT TERM DEPOSIT'),
        ('A1.08', 'NID ISSUED'),
        ('A1.99', 'RETAIL SUBTOTAL'),
        ('B1.01', 'FIXED DEPOSIT'),
        ('B1.02', 'DEMAND DEPOSIT'),
        ('B1.03', 'INTERBANK BORROWING'),
        ('B1.04', 'REPO'),
        ('B1.05', 'SHORT TERM DEPOSIT'),
        ('B1.06', 'NID ISSUED'),
        ('B1.99', 'WHOLESALE SUBTOTAL'),
        ('C9.99', 'GRAND TOTAL'),
    ]

    mat = compute_maturity_buckets(top100, mni_detail, equ_detail)
    lookup = {}
    if not mat.is_empty():
        for r in mat.iter_rows(named=True):
            lookup[(int(safe_float(r['RANK'])), safe_str(r['ITEM']))] = r

    for r in top100.iter_rows(named=True):
        rank = int(safe_float(r['RANK']))
        depgrp = safe_str(r['DEPGRP'])

        lines.append("")
        lines.append(f"{DLM}{rank}{DLM}{depgrp}")
        lines.append(f"{DLM}DEPOSIT TYPE{DLM}UP TO 1 WEEK{DLM}"
                     f"> 1 WK - 1 MTH{DLM}> 1 - 3 MTHS{DLM}"
                     f"> 3 - 6 MTHS{DLM}> 6 MTHS -  1 YR{DLM}"
                     f"> 1 YEAR{DLM}NO SPECIFIC MATURITY{DLM}TOTAL{DLM}")

        for item_code, desc in template_items:
            row = lookup.get((rank, item_code))
            if row is None:
                bucs, total = [0.0] * 7, 0.0
            else:
                bucs = [safe_float(row.get(f'BUC{i}')) for i in range(1, 8)]
                total = safe_float(row.get('AMOUNT'))
            lines.append(
                f"{DLM}{desc}{DLM}" + DLM.join(fmt_amount(b) for b in bucs) +
                f"{DLM}{fmt_amount(total)}{DLM}"
            )
    return lines

# =============================================================================
# WRITE LIST.ALLTOT (SAS: DATA LIST.ALLTOT ALLTOT; SET ALLMNI ALLEQU; WHERE AMOUNT>0)
# =============================================================================
def write_list_alltot(mni_detail, equ_detail, alltot2):
    """SAS writes LIST.ALLTOT = detail-level rows merged to RANK."""
    if alltot2.is_empty():
        return
    rank_map = alltot2.select([
        pl.col('DEPID').cast(pl.Float64).alias('DEPID_R'),
        pl.col('DEPGRP').alias('DEPGRP_R'),
        pl.col('CUSTYPE').alias('CUSTYPE_R'),
    ])
    pieces = []
    if not mni_detail.is_empty() and 'DEPID' in mni_detail.columns:
        m = (mni_detail.with_columns(pl.col('DEPID').cast(pl.Float64))
                        .join(rank_map, left_on='DEPID', right_on='DEPID_R', how='inner')
                        .filter(pl.col('AMOUNT') > 0)
                        .with_columns(pl.lit('1 - M&I').alias('SRC')))
        pieces.append(m)
    if not equ_detail.is_empty() and 'LINKID' in equ_detail.columns:
        e = (equ_detail.with_columns(
                 (pl.col('LINKID').cast(pl.Float64) - 50000000.0).alias('DEPID_R'))
                       .join(rank_map, on='DEPID_R', how='inner')
                       .filter(pl.col('AMOUNT') > 0)
                       .with_columns(pl.lit('2 - EQU').alias('SRC')))
        pieces.append(e)
    if not pieces:
        return
    out = safe_concat(pieces)
    try:
        out.write_parquet(str(LIST_OUTPUT_DIR / 'alltot.parquet'))
        print(f"  Wrote LIST.ALLTOT -> {LIST_OUTPUT_DIR / 'alltot.parquet'} ({len(out)} rows)")
    except Exception as e:
        print(f"  Warning writing LIST.ALLTOT: {e}")

# =============================================================================
# PBBLNFMT
# =============================================================================
def apply_pbblnfmt(fpath):
    if PBBLNFMT is None:
        return
    fn = getattr(PBBLNFMT, 'apply_format', None) or getattr(PBBLNFMT, 'main', None)
    if fn is None:
        return
    sig = inspect.signature(fn)
    kwargs = {}
    fmt_name = getattr(PBBLNFMT, 'DEFAULT_FORMAT', None) or 'PBBLNFMT'
    for p in sig.parameters.values():
        if p.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
            continue
        n = p.name.lower()
        if any(k in n for k in ('path', 'file', 'inp', 'src')):
            kwargs[p.name] = str(fpath)
        elif any(k in n for k in ('format', 'fmt')):
            kwargs[p.name] = fmt_name
        elif p.default is inspect.Parameter.empty:
            kwargs[p.name] = str(fpath)
    try:
        fn(**kwargs)
        print(f"  ✓ Formatted: {fpath}")
    except Exception as e:
        print(f"  Warning formatting {fpath}: {e}")

# =============================================================================
# MAIN
# =============================================================================
def main():
    print("=" * 60)
    print("EIIMTLCR - Top Depositors Report (Islamic Banking)")
    print("=" * 60)

    rep_vars = get_report_vars()
    print(f"\nReport Date: {rep_vars['rdate']}")
    print(f"Report Month: {rep_vars['reptmon']}")

    print("\nLoading exclusion lists...")
    excl_cis, excl_equ = get_exclusion_lists()

    print("\n--- Processing M&I ---")
    mni_sum, mni_detail = process_mni(rep_vars, excl_cis)
    print(f"M&I Summary: {len(mni_sum)} groups, Detail: {len(mni_detail)}")

    print("\n--- Processing Equity ---")
    equ_sum, equ_detail = process_equity(rep_vars, excl_equ)
    print(f"EQU Summary: {len(equ_sum)} groups, Detail: {len(equ_detail)}")

    if mni_sum.is_empty() and equ_sum.is_empty():
        print("\nERROR: both M&I and Equity empty — aborting.")
        sys.exit(1)

    print("\n--- Consolidating ---")
    allsrc, alltot2, alltot = consolidate_sources(mni_sum, equ_sum)
    print(f"ALLSRC: {len(allsrc)}, ALLTOT2: {len(alltot2)}, ALLTOT: {len(alltot)}")

    # SAS: DATA LIST.ALLTOT ALLTOT; SET ALLMNI ALLEQU; WHERE AMOUNT>0;
    write_list_alltot(mni_detail, equ_detail, alltot2)

    print("\n--- Generating Reports ---")

    ind_lines, ind_top = generate_top50_report(alltot2, 'I', 'Individual', rep_vars)
    ind_detail = generate_detail_listing(ind_top, mni_detail, equ_detail, 'Individual')

    corp_lines, corp_top = generate_top50_report(alltot2, 'C', 'Corporate', rep_vars)
    corp_detail = generate_detail_listing(corp_top, mni_detail, equ_detail, 'Corporate')

    prod_lines, prod_top = generate_top100_by_product(alltot, rep_vars)
    prod_detail = generate_top100_detail(prod_top, mni_detail, equ_detail)

    maturity_lines = generate_maturity_report(prod_top, mni_detail, equ_detail, rep_vars)

    print("\n--- Writing output ---")
    out = {
        'COFOUTI.txt': ind_lines + ind_detail,
        'COFOUTC.txt': corp_lines + corp_detail,
        'COFOUT1.txt': prod_lines,
        'COFOUT2.txt': prod_detail,
        'COFOUT3.txt': maturity_lines,
    }
    for fname, content in out.items():
        fpath = OUTPUT_DIR / fname
        with open(fpath, 'w', encoding='utf-8') as f:
            for line in content:
                f.write(f"{line}\n")
        print(f"✓ {fpath} - {len(content)} lines")

    if PBBLNFMT:
        print("\n--- Applying PBBLNFMT ---")
        for fname in out.keys():
            fpath = OUTPUT_DIR / fname
            if fpath.exists():
                apply_pbblnfmt(fpath)

    print("\n" + "=" * 60)
    print("✓ EIIMTLCR Complete")
    print(f"Output: {OUTPUT_DIR}")
    print("=" * 60)

if __name__ == "__main__":
    main()

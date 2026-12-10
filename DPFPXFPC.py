#!/usr/bin/env python3
"""
Program : LNCCDW10   (included by EIFMNPLP as %INC PGM(LNCCDW10))
Function: Details for written-off A/Cs for 983 & 993, HP only (a monthly report)

Follows the SAS original:
  * LOAN1   : PRODUCT IN (983,993,678,679,698,699), BORSTAT NE 'E', CATGY by BORSTAT
  * merges  : BRHDATA (BRANCH), LNNOTE (MODELDES), WOFF.HPWOFF (ACCTNO)
              (LNNOTE is read in chunks and filtered WHERE ENTITY_CD != 'PIBB')
  * TOTWOFF = SUM(SPALLOW, IIS); IF CAPBAL > 0 THEN TOTWOFF = CAPBAL
  * OUTWOFF : detail report, all branches, sorted BRANCH CATGY DESCENDING BALANCE
              -> WOFFHP RPS, read back by EIFMNPP6 (plain 134-byte records, NO
              carriage-control byte; 'BRANCH :' in cols 25-32, branch in cols 34-36)
  * PRINT   : same detail report for CAC names starting 'NON' (print listing)
  * PROC TABULATE summary by CAC (print listing)

REPTDATE: the SAS gets &RDATE from the calling program; here it defaults to
today - timedelta(days=1).

NOTE: the PROC TABULATE summary is an approximation of the SAS layout.
"""

from datetime import date, timedelta
from pathlib import Path

import polars as pl
import pyreadstat

from PBBELF import format_brchcd, format_cacname     # CACNAME. / BRCHCD. formats (PBBELF)

# ----------------------------------------------------------------------------
# CONFIGURATION  (every path is its own Path(); nothing is derived from a base dir)
# ----------------------------------------------------------------------------
INPUT_PATH_LOANTEMP = Path("/exdwh/host/ln/pibb_ccdtemp/loantemp.sas7bdat")      # BNM.LOANTEMP
INPUT_PATH_LNNOTE = Path("/sas/ln/dwh/enrichment/enrh_ln_note.sas7bdat")         # LOAN.LNNOTE
INPUT_PATH_HPWOFF = Path("/exdwh/host/ln/npl_hp_sasdata/pibb/wofftot.sas7bdat")  # WOFF.HPWOFF
INPUT_PATH_BRANCH = Path("/sasdata/rawdata/lookup/LKP_BRANCH")                   # BRHFILE (text)

OUTPUT_PATH_WOFFHP_RPS = Path("SAP_PBB_NPL_WOFFHP_RPS.txt")                      # OUTWOFF
OUTPUT_PATH_PRINT_NONCAC = Path("SAP_PBB_NPL_WOFFHP_NONCAC_PRINT.txt")                           # PRINT
OUTPUT_PATH_PRINT_SUMMARY = Path("SAP_PBB_NPL_WOFFHP_SUMMARY_PRINT.txt")                         # PRINT (TABULATE)

LRECL_RPS = 134
WOFF_PRODUCTS = [983, 993, 678, 679, 698, 699]
# columns of BNM.LOANTEMP this program uses (only these are read)
LOANTEMP_COLS = ['ACCTNO', 'NOTENO', 'BRANCH', 'PRODUCT', 'BORSTAT', 'NAME', 'ISSDTE',
                 'DAYDIFF', 'BALANCE', 'LASTRAN', 'LSTTRNCD',
                 'WOFFDT', 'SPALLOW', 'IIS', 'CAPBAL']   # last 4 only if also in LOANTEMP
# columns of LOAN.LNNOTE this program uses
LNNOTE_COLS = ['ACCTNO', 'NOTENO', 'MODELDES']

SAS_EPOCH = date(1960, 1, 1)

# LOAN.LNNOTE is huge: read in chunks and filter  WHERE ENTITY_CD != 'PIBB'
LNNOTE_CHUNKSIZE = 2_000_000
LNNOTE_ENTITY_COL = 'ENTITY_CD'
LNNOTE_EXCLUDE_ENTITY = 'PIBB'     # WHERE ENTITY_CD != 'PIBB'  (set to None to switch the filter OFF, e.g. testing with PIBB data)


# ----------------------------------------------------------------------------
# INPUT HELPERS
# ----------------------------------------------------------------------------
def read_sas7bdat_pl(path, usecols=None):
    """
    Read a .sas7bdat with pyreadstat; upper-case column names, trim trailing blanks.
    usecols (upper-case names) reads ONLY those columns that exist in the file -
    much faster and lighter than reading every column of a wide table.
    """
    import time
    t0 = time.time()
    print(f"  reading {Path(path).name} ...", flush=True)
    kw = dict(dates_as_pandas_datetime=True)
    if usecols:
        _, meta = pyreadstat.read_sas7bdat(str(path), metadataonly=True)
        actual = {c.upper(): c for c in meta.column_names}
        kw['usecols'] = [actual[c] for c in usecols if c in actual]
        missing = [c for c in usecols if c not in actual]
        if missing:
            print(f"  NOTE: columns not in {Path(path).name}: {missing}", flush=True)
    pdf, _meta = pyreadstat.read_sas7bdat(str(path), **kw)
    df = pl.from_pandas(pdf)
    print(f"  {Path(path).name}: {df.height:,} rows x {df.width} cols "
          f"in {time.time() - t0:.0f}s", flush=True)
    df = df.rename({c: c.upper() for c in df.columns})
    str_cols = [c for c in df.columns if df.schema[c] == pl.Utf8]
    if str_cols:
        df = df.with_columns([pl.col(c).str.strip_chars_end() for c in str_cols])
    return df


def sas_date_col(df, col):
    """Make a column a polars Date (accepts SAS day numbers, datetime or date)."""
    if col not in df.columns:
        return df
    dt = df.schema[col]
    if dt.is_numeric():
        expr = (pl.lit(SAS_EPOCH) + pl.duration(days=pl.col(col).cast(pl.Int64))).cast(pl.Date)
    elif dt == pl.Datetime:
        expr = pl.col(col).cast(pl.Date)
    else:
        return df
    return df.with_columns(expr.alias(col))


def read_brhdata(path):
    """
    DATA BRHDATA; INFILE BRHFILE LRECL=80;
       INPUT @2 BRANCH 3.  @6 BRHCODE $3.;
    """
    rows = []
    with open(path, 'r', errors='replace') as fh:
        for line in fh:
            line = line.rstrip('\r\n').ljust(80)
            b = line[1:4].strip()
            if not b:
                continue
            try:
                rows.append((int(b), line[5:8]))
            except ValueError:
                continue
    df = pl.DataFrame({'BRANCH': [r[0] for r in rows],
                       'BRHCODE': [r[1] for r in rows]},
                      schema={'BRANCH': pl.Int64, 'BRHCODE': pl.Utf8})
    return df.unique(subset=['BRANCH'], keep='last', maintain_order=True)


def sas_merge_left(left, right, by):
    """
    PROC SORT left BY <by>; DATA x; MERGE left(IN=A) right; BY <by>; IF A;
    Overlapping non-key columns take the RIGHT value on matched rows.
    """
    left = left.sort(by, maintain_order=True).with_row_index('__R0')
    right = right.with_columns(pl.lit(1).alias('__M'))
    j = left.join(right, on=by, how='left', suffix='__R', coalesce=True)
    j = j.sort('__R0', maintain_order=True)
    for c in right.columns:
        if c in by or c == '__M':
            continue
        rc = c + '__R'
        if rc in j.columns:
            j = j.with_columns(pl.when(pl.col('__M').is_not_null())
                               .then(pl.col(rc)).otherwise(pl.col(c)).alias(c)).drop(rc)
    return j.drop(['__M', '__R0'])


def read_lnnote_filtered(path, keep, keys, by=('ACCTNO', 'NOTENO')):
    """
    LOAN.LNNOTE (huge) read in chunks with pyreadstat.

      WHERE ENTITY_CD != 'PIBB'            (blank / missing ENTITY_CD is kept, as in SAS)

    Each chunk is reduced to the columns in `keep` and semi-joined to `keys` (the
    ACCTNO/NOTENO pairs that exist on the report side); the entity filter is then applied
    to the matched rows (same result as filtering first, but cheaper).  Only matching rows
    are held in memory.  Chunk size is LNNOTE_CHUNKSIZE.

    Diagnostics are printed so an empty result can be explained:
      - key ranges on both sides, key dtypes and sample keys
      - rows matching the report accounts BEFORE the entity filter, split by ENTITY_CD
      - rows kept AFTER the entity filter
    """
    by = list(by)
    key0 = by[0]
    print(f"  reading {Path(path).name} in chunks of {LNNOTE_CHUNKSIZE:,} ...", flush=True)
    # actual (case-sensitive) column names of the file, without reading any data
    _, meta = pyreadstat.read_sas7bdat(str(path), metadataonly=True)
    actual = {c.upper(): c for c in meta.column_names}
    if LNNOTE_ENTITY_COL not in actual:
        print(f"  NOTICE: column {LNNOTE_ENTITY_COL} not found in LNNOTE - entity filter NOT applied",
              flush=True)
    if not LNNOTE_EXCLUDE_ENTITY:
        print(f"  NOTICE: entity filter is OFF (LNNOTE_EXCLUDE_ENTITY is None)", flush=True)
    want = [c for c in list(keep) + [LNNOTE_ENTITY_COL] if c in actual]
    usecols = [actual[c] for c in want]

    print(f"  report side: {keys.height:,} distinct {by}, {key0} range "
          f"{keys[key0].min()} - {keys[key0].max()}", flush=True)

    import time
    t0 = time.time()
    parts = []
    reader = pyreadstat.read_file_in_chunks(
        pyreadstat.read_sas7bdat, str(path), chunksize=LNNOTE_CHUNKSIZE,
        usecols=usecols, dates_as_pandas_datetime=True)
    n_chunks = n_read = n_pibb = n_match = n_kept = 0
    ent_of_match = {}
    for pdf, _m in reader:
        n_chunks += 1
        n_read += len(pdf)
        ch = pl.from_pandas(pdf)
        ch = ch.rename({c: c.upper() for c in ch.columns})
        str_cols = [c for c in ch.columns if ch.schema[c] == pl.Utf8]
        if str_cols:
            ch = ch.with_columns([pl.col(c).str.strip_chars_end() for c in str_cols])
        has_ent = LNNOTE_ENTITY_COL in ch.columns
        if has_ent:
            n_pibb += ch.filter(pl.col(LNNOTE_ENTITY_COL).cast(pl.Utf8).fill_null('')
                                == LNNOTE_EXCLUDE_ENTITY).height

        if n_chunks == 1:
            print(f"  key dtypes  LNNOTE: { {c: str(ch.schema[c]) for c in by} }"
                  f"  report: { {c: str(keys.schema[c]) for c in by} }", flush=True)
            print(f"  sample keys LNNOTE: {ch.select(by).head(3).rows()}"
                  f"  report: {keys.head(3).rows()}", flush=True)

        # align the key columns with the report side (non-strict: unconvertible -> null)
        ch = ch.with_columns([pl.col(c).cast(keys.schema[c], strict=False) for c in by])
        rng = f"{ch[key0].min()} - {ch[key0].max()}"
        ch = ch.join(keys, on=by, how='semi')                 # rows for the report accounts
        n_match += ch.height

        if has_ent:
            for v, n in (ch.group_by(pl.col(LNNOTE_ENTITY_COL).cast(pl.Utf8).fill_null('<blank>')
                                     .alias('v')).agg(pl.len().alias('n')).rows()):
                ent_of_match[v] = ent_of_match.get(v, 0) + n
        if has_ent and LNNOTE_EXCLUDE_ENTITY:
            ch = ch.filter(pl.col(LNNOTE_ENTITY_COL).cast(pl.Utf8).fill_null('')
                           != LNNOTE_EXCLUDE_ENTITY)                          # ENTITY_CD != 'PIBB'
        if has_ent:
            ch = ch.drop(LNNOTE_ENTITY_COL)
        n_kept += ch.height
        parts.append(ch)
        print(f"  LNNOTE chunk {n_chunks}: {n_read:,} rows read ({key0} {rng}), "
              f"{n_match:,} match report accounts, {n_kept:,} kept [{time.time() - t0:.0f}s]", flush=True)

    print(f"  LNNOTE: {n_chunks} chunk(s), {n_read:,} rows read in {time.time() - t0:.0f}s, "
          f"{n_pibb:,} are {LNNOTE_ENTITY_COL}='{LNNOTE_EXCLUDE_ENTITY}'", flush=True)
    print(f"  LNNOTE rows matching the report accounts BEFORE the entity filter: {n_match:,} "
          f"{ent_of_match if ent_of_match else ''}", flush=True)
    print(f"  LNNOTE rows kept AFTER {LNNOTE_ENTITY_COL} != '{LNNOTE_EXCLUDE_ENTITY}': {n_kept:,}",
          flush=True)
    if n_match == 0:
        print("  WARNING: the report accounts are NOT in this LNNOTE file at all (compare the key "
              "ranges above) - LNNOTE fields will be blank. Check the LNNOTE path / key columns.",
              flush=True)
    elif n_kept == 0:
        print(f"  WARNING: every LNNOTE row for the report accounts has {LNNOTE_ENTITY_COL}="
              f"'{LNNOTE_EXCLUDE_ENTITY}', so the filter removed them all - LNNOTE fields will be "
              "blank.", flush=True)

    if not parts:
        return pl.DataFrame({c: [] for c in keep})
    return pl.concat(parts, how='vertical_relaxed')


# ----------------------------------------------------------------------------
# SAS FORMAT HELPERS
# ----------------------------------------------------------------------------
def _best(v):
    """List-style PUT (BEST12., left-aligned); missing -> '.'"""
    if v is None:
        return '.'
    if isinstance(v, float):
        if v != v:
            return '.'
        return str(int(v)) if v.is_integer() else f"{v:.10g}"
    return str(v)


def _fixed(v, width, dec):
    """w.d format (no commas, right-aligned); missing -> '.'"""
    if v is None or (isinstance(v, float) and v != v):
        return '.'.rjust(width)
    return f"{v:.{dec}f}".rjust(width)


def _intw(v, width):
    """w. format (right-aligned integer); missing -> '.'"""
    if v is None or (isinstance(v, float) and v != v):
        return '.'.rjust(width)
    return str(int(round(v))).rjust(width)


def _comma(v, width, dec=0):
    if v is None or (isinstance(v, float) and v != v):
        return '.'.rjust(width)
    return f"{v:,.{dec}f}".rjust(width)


def _ddmmyy8(v):
    if v is None:
        return '.'.rjust(8)
    return f"{v:%d/%m/%y}"


def _str(v):
    return '' if v is None else str(v)


def _put_var(v):
    """List-style PUT of a variable carrying its own format (dates -> dd/mm/yy)."""
    if hasattr(v, 'strftime'):
        return _ddmmyy8(v)
    return _best(v) if not isinstance(v, str) else v


class LineBuf:
    """Builds one print line using SAS-style @column pointers (1-based)."""

    def __init__(self):
        self.buf = [' '] * LRECL_RPS

    def put(self, col, text):
        for i, ch in enumerate(str(text)):
            idx = col - 1 + i
            if 0 <= idx < len(self.buf):
                self.buf[idx] = ch
        return self

    def text(self):
        return ''.join(self.buf)


# ----------------------------------------------------------------------------
# MAIN PROCESS
# ----------------------------------------------------------------------------
def _select_rows(lt):
    """DATA LOAN1: PRODUCT IN (...), BORSTAT NE 'E', CATGY from BORSTAT."""
    bs = pl.col('BORSTAT').cast(pl.Utf8)
    catgy = (pl.when(bs == 'F').then(pl.lit('DEFICIT'))
             .when(bs == 'I').then(pl.lit('IRREGULAR'))
             .when(bs == 'R').then(pl.lit('REPO'))
             .when(bs == 'T').then(pl.lit('TOT LOSS'))
             .when(bs == 'E').then(pl.lit('B.STATUS=E'))
             .otherwise(pl.lit('NON REPO')))
    return (lt.filter(pl.col('PRODUCT').is_in(WOFF_PRODUCTS) & (bs.fill_null('') != 'E'))
            .with_columns(catgy.alias('CATGY')))


def lnnote_keys(lt):
    """ACCTNO/NOTENO pairs this report needs from LNNOTE (used by the orchestrator to read LNNOTE once)."""
    return _select_rows(lt).select(['ACCTNO', 'NOTENO']).unique()


def process_lnccdw10(rdate=None, output_path=None, print_path=None, summary_path=None,
                     loantemp=None, lnnote=None):
    """
    loantemp / lnnote (optional): data already read by the orchestrator and shared between
    programs (LOANTEMP polars frame; LNNOTE already filtered).  When None this program reads
    its own copy from INPUT_PATH_LOANTEMP / INPUT_PATH_LNNOTE.
    """
    print("=" * 80)
    print("LNCCDW10 - Written Off HP Report")
    print("=" * 80)

    if rdate is None:                                         # REPTDATE = timedelta - 1
        rdate = (date.today() - timedelta(days=1)).strftime('%d/%m/%y')
    output_path = Path(output_path or OUTPUT_PATH_WOFFHP_RPS)        # OUTWOFF
    print_path = Path(print_path or OUTPUT_PATH_PRINT_NONCAC)        # PRINT (non-CAC detail)
    summary_path = Path(summary_path or OUTPUT_PATH_PRINT_SUMMARY)   # PRINT (TABULATE summary)

    brh = read_brhdata(INPUT_PATH_BRANCH)

    # DATA LOAN1;  IF PRODUCT IN (...);  IF BORSTAT NE 'E';  SELECT(BORSTAT) -> CATGY
    if loantemp is None:
        lt = read_sas7bdat_pl(INPUT_PATH_LOANTEMP, LOANTEMP_COLS)
    else:                                                     # shared copy from the orchestrator
        lt = loantemp.select([c for c in LOANTEMP_COLS if c in loantemp.columns])
    for c in ('ISSDTE', 'LASTRAN'):
        lt = sas_date_col(lt, c)
    loan1 = _select_rows(lt)

    # PROC SORT BY BRANCH; MERGE BRHDATA
    brh = brh.with_columns(pl.col('BRANCH').cast(loan1.schema['BRANCH']))
    loan1 = sas_merge_left(loan1, brh, ['BRANCH'])

    # PROC SORT BY ACCTNO NOTENO; MERGE LNNOTE (KEEP=ACCTNO NOTENO MODELDES)
    #   (LNNOTE read in chunks, WHERE ENTITY_CD != 'PIBB', only the keys present in loan1)
    keys = loan1.select(['ACCTNO', 'NOTENO']).unique()
    if lnnote is None:
        lnnote = read_lnnote_filtered(INPUT_PATH_LNNOTE, LNNOTE_COLS, keys)
    else:                                                     # shared copy from the orchestrator
        lnnote = lnnote.select([c for c in LNNOTE_COLS if c in lnnote.columns])
    lnnote = lnnote.with_columns([pl.col(c).cast(loan1.schema[c]) for c in ('ACCTNO', 'NOTENO')])
    lnnote = lnnote.join(keys, on=['ACCTNO', 'NOTENO'], how='semi')
    loan1 = sas_merge_left(loan1, lnnote, ['ACCTNO', 'NOTENO'])

    # MERGER WITH HARD CODE DATA: PROC SORT BY ACCTNO; MERGE WOFF.HPWOFF BY ACCTNO
    hpwoff = read_sas7bdat_pl(INPUT_PATH_HPWOFF)
    hpwoff = sas_date_col(hpwoff, 'WOFFDT')
    loan1 = sas_merge_left(loan1, hpwoff, ['ACCTNO'])
    for c in ('SPALLOW', 'IIS', 'CAPBAL'):
        if c not in loan1.columns:
            loan1 = loan1.with_columns(pl.lit(None, dtype=pl.Float64).alias(c))

    # TOTWOFF = SUM(SPALLOW, IIS);  IF CAPBAL > 0 THEN TOTWOFF = CAPBAL
    sp, iis = pl.col('SPALLOW'), pl.col('IIS')
    tot = (pl.when(sp.is_null() & iis.is_null()).then(None)
           .otherwise(sp.fill_null(0) + iis.fill_null(0)))
    totwoff = pl.when(pl.col('CAPBAL') > 0).then(pl.col('CAPBAL')).otherwise(tot)

    branches = loan1['BRANCH'].to_list()
    cac_cache, abbr_cache = {}, {}
    for b in set(x for x in branches if x is not None):
        cac_cache[b] = format_cacname(int(b))             # CAC = PUT(BRANCH,CACNAME.)
        abbr_cache[b] = format_brchcd(int(b))             # BRABBR = PUT(BRANCH,BRCHCD.)
    loan1 = loan1.with_columns(
        totwoff.alias('TOTWOFF'),
        pl.Series('CAC', [cac_cache.get(b) for b in branches], dtype=pl.Utf8),
        pl.Series('BRABBR', [abbr_cache.get(b) for b in branches], dtype=pl.Utf8),
    )

    sort_kw = dict(descending=[False, False, True], nulls_last=[False, False, True],
                   maintain_order=True)

    # OUTPUT FOR RPS: PROC SORT BY BRANCH CATGY DESCENDING BALANCE; FILE OUTWOFF
    loan2 = loan1.sort(['BRANCH', 'CATGY', 'BALANCE'], **sort_kw)
    with open(output_path, 'w') as f:
        for text, _pg in render_detail_report(loan2.to_dicts(), rdate):
            f.write(text.ljust(LRECL_RPS)[:LRECL_RPS] + '\n')
    print(f"Generated: {output_path}")

    # DETAIL REPORT FOR NON CAC BRANCH: WHERE SUBSTR(CAC,1,3)='NON'; FILE PRINT
    noncac = loan1.filter(pl.col('CAC').str.slice(0, 3) == 'NON').sort(
        ['BRANCH', 'CATGY', 'BALANCE'], **sort_kw)
    write_print_listing(print_path, render_detail_report(noncac.to_dicts(), rdate))
    print(f"Generated: {print_path}")

    # SUMMARY REPORT (PROC TABULATE ... BY CAC)
    write_print_listing(summary_path, render_summary(loan1, rdate))
    print(f"Generated: {summary_path}")
    print("LNCCDW10 processing complete")


def write_print_listing(path, lines):
    """Print stream: ASA carriage control ('1' = new page)."""
    with open(path, 'w') as f:
        for text, page_start in lines:
            f.write(('1' if page_start else ' ') + text.rstrip() + '\n')


# ----------------------------------------------------------------------------
# %MACRO PRNRPT  (DATA _NULL_; BY BRANCH CATGY)
# returns [(text, page_start)]
# ----------------------------------------------------------------------------
def render_detail_report(rows, rdate):
    out_lines = []
    n = len(rows)

    totbrbal = totbrsa = totbriis = totbrwof = 0.0
    totbrac = 0
    brbal = brsa = briis = brwoff = 0.0
    brac = 0
    pagecnt = 0
    linecnt = 0
    sep91 = LineBuf().put(41, '-' * 91).text()

    def out(text='', page=False):
        out_lines.append((text, page))

    def newpage(row):                                         # NEWPAGE:  (PUT _PAGE_)
        nonlocal pagecnt, linecnt
        pagecnt += 1
        linecnt = 6
        out(LineBuf().put(1, 'PROGRAM-ID : LNCCDW10 - BRANCH : ')
            .put(34, _intw(row['BRANCH'], 3))
            .put(38, '(' + f"{_str(row.get('BRABBR')):<3}"[:3] + ')')
            .put(45, 'P U B L I C   B A N K   B E R H A D')
            .put(110, 'PAGE NO.: ' + str(pagecnt)).text(), True)
        out(LineBuf().put(40, 'WRITTEN OFF A/C FOR HP(983,993,678,679,698,699) '
                          + f"{_str(row['CATGY']):<10}"[:10] + ' AS AT ' + rdate).text())
        out(' ')
        out(LineBuf().put(12, 'NOTE                           ISSUE')
            .put(71, 'WRITTEN   SPECIFIC  INT.IN     TOT.WOFF')
            .put(115, 'LASTTRAN TRN  AKPK').text())
        out(LineBuf().put(1, 'ACCTNO     NUM   NAME                     DATE')
            .put(52, 'DAYS    BALANCE    -OFF DT   ALLOW(A)')
            .put(91, 'SUSP.(B)   (A+B) / CAP  DATE     CDE   TAG').text())
        out(LineBuf().put(1, '-' * 134).text())

    for idx, row in enumerate(rows):
        prev = rows[idx - 1] if idx > 0 else None
        nxt = rows[idx + 1] if idx < n - 1 else None

        first_branch = prev is None or prev['BRANCH'] != row['BRANCH']
        first_catgy = first_branch or prev['CATGY'] != row['CATGY']
        last_branch = nxt is None or nxt['BRANCH'] != row['BRANCH']
        last_catgy = last_branch or nxt['CATGY'] != row['CATGY']

        if idx == 0:                                          # IF _N_=1
            totbrbal = totbrsa = totbriis = totbrwof = 0.0
            totbrac = 0

        if first_branch:
            pagecnt = 0
            brbal = brsa = briis = brwoff = 0.0
            brac = 0
            newpage(row)

        if first_catgy:
            pagecnt = 0
            brbal = brsa = briis = brwoff = 0.0
            brac = 0
            if not first_branch:
                newpage(row)

        out(LineBuf().put(1, _best(row['ACCTNO'])).put(12, _best(row.get('NOTENO')))
            .put(18, f"{_str(row.get('NAME')):<24}"[:24])
            .put(43, _ddmmyy8(row.get('ISSDTE')))
            .put(52, _intw(row.get('DAYDIFF'), 5))
            .put(58, _fixed(row.get('BALANCE'), 12, 2))
            .put(71, _put_var(row.get('WOFFDT')))
            .put(80, _fixed(row.get('SPALLOW'), 10, 2))
            .put(91, _fixed(row.get('IIS'), 10, 2))
            .put(102, _fixed(row.get('TOTWOFF'), 12, 2))
            .put(115, _ddmmyy8(row.get('LASTRAN')))
            .put(124, f"{_str(row.get('LSTTRNCD')):<3}"[:3])
            .put(128, f"{_str(row.get('MODELDES')):<6}"[:6]).text())

        linecnt += 1
        balance = row.get('BALANCE') or 0.0                   # SUM statements ignore missing
        spallow = row.get('SPALLOW') or 0.0
        iis = row.get('IIS') or 0.0
        totwoff = row.get('TOTWOFF') or 0.0
        brbal += balance
        brsa += spallow
        briis += iis
        brwoff += totwoff
        brac += 1
        totbrbal += balance
        totbrsa += spallow
        totbriis += iis
        totbrwof += totwoff
        totbrac += 1

        if linecnt > 56:
            newpage(row)

        if last_catgy:
            out(sep91)
            out(LineBuf().put(1, 'CATEGORY TOTAL').put(29, 'NO OF A/C : ')
                .put(43, _intw(brac, 8)).put(59, _fixed(brbal, 12, 2))
                .put(82, _fixed(brsa, 10, 2)).put(93, _fixed(briis, 10, 2))
                .put(107, _fixed(brwoff, 12, 2)).text())
            out(sep91)
            out()

        if last_branch:
            out(LineBuf().put(1, 'BRANCH TOTAL').put(29, 'NO OF A/C : ')
                .put(41, _intw(totbrac, 10)).put(59, _fixed(totbrbal, 12, 2))
                .put(82, _fixed(totbrsa, 10, 2)).put(93, _fixed(totbriis, 10, 2))
                .put(107, _fixed(totbrwof, 12, 2)).text())
            out(sep91)
            out()
            totbrbal = totbrsa = totbriis = totbrwof = 0.0
            totbrac = 0

    return out_lines


# ----------------------------------------------------------------------------
# SUMMARY REPORT  (PROC TABULATE, BY CAC)  - approximation of the SAS layout
# ----------------------------------------------------------------------------
def render_summary(df, rdate):
    out_lines = []
    RTS, N_W, SUM_W = 7, 6, 15

    d = df.with_columns(pl.col('CAC').fill_null(''), pl.col('BRABBR').fill_null(''),
                        pl.col('CATGY').fill_null('')).sort('CAC', maintain_order=True)

    for cac_val in d['CAC'].unique(maintain_order=True).to_list():
        part = d.filter(pl.col('CAC') == cac_val)
        catgys = sorted(part['CATGY'].unique().to_list())
        brabbrs = sorted(part['BRABBR'].unique().to_list())

        cell = {}
        for r in (part.group_by(['BRABBR', 'CATGY'])
                  .agg(pl.col('BALANCE').count().alias('N'),
                       pl.col('BALANCE').sum().alias('S')).iter_rows(named=True)):
            cell[(r['BRABBR'], r['CATGY'])] = (r['N'], r['S'] or 0.0)

        out_lines.append(("REPORT NO : LNCCDW10", True))
        out_lines.append(("PUBLIC BANK BERHAD", False))
        out_lines.append(("SUMMARY ON WRITTEN OFF A/C FOR HP(983,993,678,679,698,699)"
                          f" AS AT {rdate}", False))
        out_lines.append(("", False))
        out_lines.append((f"CAC={cac_val}", False))           # BY line
        out_lines.append(("", False))

        cols = catgys + ['TOTAL']
        col_w = N_W + 1 + SUM_W + 1
        h1 = f"{'BRANCH':<{RTS}}" + ''.join(f"{c:^{col_w}}" for c in cols)
        h2 = ' ' * RTS + ''.join(f"{'NO.OF A/C':>{N_W}} {'AMOUNT(RM)':>{SUM_W}} " for _ in cols)
        rule = '-' * (RTS + col_w * len(cols))
        out_lines += [(h1, False), (h2, False), (rule, False)]

        tn = {c: 0 for c in catgys}
        ts = {c: 0.0 for c in catgys}
        gn, gs = 0, 0.0
        for b in brabbrs:
            rn, rs = 0, 0.0
            line = f"{b:<{RTS}}"
            for c in catgys:
                n_, s_ = cell.get((b, c), (0, 0.0))
                line += f"{_comma(n_, N_W)} {_comma(s_, SUM_W, 2)} "
                rn += n_
                rs += s_
                tn[c] += n_
                ts[c] += s_
            line += f"{_comma(rn, N_W)} {_comma(rs, SUM_W, 2)} "
            gn += rn
            gs += rs
            out_lines.append((line, False))
        out_lines.append((rule, False))
        line = f"{'TOTAL':<{RTS}}"
        for c in catgys:
            line += f"{_comma(tn[c], N_W)} {_comma(ts[c], SUM_W, 2)} "
        line += f"{_comma(gn, N_W)} {_comma(gs, SUM_W, 2)} "
        out_lines += [(line, False), (rule, False), ("", False)]

    return out_lines


if __name__ == "__main__":
    process_lnccdw10()

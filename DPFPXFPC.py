#!/usr/bin/env python3
"""
Program : LNCCDN10
Function: Details for BORSTAT F/I/R & (S & NOTENO=98010) HP ONLY (a monthly report)
Modify  : (ESMR) 2006-1048

Follows the SAS original:
  * LOANTEM2 : CAT A (F) / B (I) / C (R) for HP products; CAT E (S and NOTENO >= 98010).
               The CAT E test is OUTSIDE the "ARREAR > 4 OR BORSTAT ..." IF in the SAS,
               so it applies to every LOANTEMP row.  (CAT D, borstat T, is commented out.)
               The outer IF is always true for A/B/C (BORSTAT F/I/R is itself in the OR),
               so CENSUS9 does not change the output and is not computed.
  * merge BRHDATA, then merge LNNOTE (ISSUEDT, ORGBAL, CURBAL) -> ISTLPAID, ISSDTE
    (LNNOTE is read in chunks and filtered WHERE ENTITY_CD != 'PIBB')
  * report  : %PRNRPT with the exact @column positions

Output (OUTHP -> HP RPS, read back by EIFMNPP7): plain 134-byte records, NO
carriage-control byte, so 'BRANCH :' sits in cols 27-34 and the branch in cols
36-38 exactly as EIFMNPP7 expects.

REPTDATE: the SAS gets &RDATE from the calling program; here it defaults to
today - timedelta(days=1).
"""

from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl
import pyreadstat

from PBBELF import format_brchcd, format_cacname     # CACNAME. / BRCHCD. formats (PBBELF)

# ----------------------------------------------------------------------------
# CONFIGURATION  (every path is its own Path(); nothing is derived from a base dir)
# ----------------------------------------------------------------------------
INPUT_PATH_LOANTEMP = Path("/exdwh/host/ln/pibb_ccdtemp/loantemp.sas7bdat")   # BNM.LOANTEMP
INPUT_PATH_LNNOTE = Path("/sas/ln/dwh/enrichment/enrh_ln_note.sas7bdat")      # LOAN.LNNOTE
INPUT_PATH_BRANCH = Path("/sasdata/rawdata/lookup/LKP_BRANCH")                # BRHFILE (text)
OUTPUT_PATH_HP_RPS = Path("SAP_PBB_NPL_HP_RPS.txt")                           # OUTHP
LRECL_RPS = 134

# &HPD (defined in PBBLNFMT)
HPD_PRODUCTS = [380, 381, 700, 705, 720, 725, 128, 130, 131, 132]

# columns of BNM.LOANTEMP this program uses (only these are read)
LOANTEMP_COLS = ['ACCTNO', 'NOTENO', 'BRANCH', 'PRODUCT', 'BORSTAT', 'NAME', 'BLDATE',
                 'DAYDIFF', 'BALANCE', 'ORGBAL', 'CURBAL']
# columns of LOAN.LNNOTE this program uses
LNNOTE_COLS = ['ACCTNO', 'NOTENO', 'ISSUEDT', 'ORGBAL', 'CURBAL']

SAS_EPOCH = date(1960, 1, 1)

# LOAN.LNNOTE is huge: read in chunks and filter  WHERE ENTITY_CD != 'PIBB'
LNNOTE_CHUNKSIZE = 10_000_000   # LNNOTE has ~8.1M rows: ONE pass. Every extra chunk re-reads the file
                                # from the start, so fewer/bigger chunks = faster (more memory:
                                # the log prints the peak). If memory is tight use e.g. 5_000_000.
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
    import time
    t_meta = time.time()
    _, meta = pyreadstat.read_sas7bdat(str(path), metadataonly=True)
    print(f"  LNNOTE header/metadata read in {time.time() - t_meta:.0f}s", flush=True)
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
    try:
        import resource
        print(f"  peak memory so far: {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024:,.0f} MB", flush=True)
    except Exception:
        pass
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
    """List-style numeric PUT (BEST12., left-aligned); missing -> '.'"""
    if v is None:
        return '.'
    if isinstance(v, float):
        if v != v:
            return '.'
        return str(int(v)) if v.is_integer() else f"{v:.10g}"
    return str(v)


def _comma(v, width, dec=0):
    """COMMAw.d (right-aligned); missing -> '.'"""
    if v is None or (isinstance(v, float) and v != v):
        return '.'.rjust(width)
    return f"{v:,.{dec}f}".rjust(width)


def _intw(v, width):
    """w. format (right-aligned integer); missing -> '.'"""
    if v is None or (isinstance(v, float) and v != v):
        return '.'.rjust(width)
    return str(int(round(v))).rjust(width)


def _ddmmyy8(v):
    """DDMMYY8. (dd/mm/yy); missing -> '.' right-aligned"""
    if v is None:
        return '.'.rjust(8)
    return f"{v:%d/%m/%y}"


def _str(v):
    return '' if v is None else str(v)


def _issdte_from_issuedt(v):
    """ISSDTE = INPUT(SUBSTR(PUT(ISSUEDT,Z11.),1,8),MMDDYY8.)"""
    if v is None or (isinstance(v, float) and v != v):
        return None
    try:
        s = f"{int(v):011d}"[:8]
        return datetime.strptime(s, '%m%d%Y').date()
    except (ValueError, TypeError):
        return None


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
    """DATA LOANTEM2: CAT A (F) / B (I) / C (R) / E (S, NOTENO >= 98010); each row yields at most one output."""
    hpd = pl.col('PRODUCT').is_in(HPD_PRODUCTS)
    bs = pl.col('BORSTAT').cast(pl.Utf8)
    cat = (pl.when(hpd & (bs == 'F')).then(pl.lit('A'))
           .when(hpd & (bs == 'I')).then(pl.lit('B'))
           .when(hpd & (bs == 'R')).then(pl.lit('C'))
           .when(hpd & (bs == 'S') & (pl.col('NOTENO') >= 98010)).then(pl.lit('E'))
           .otherwise(pl.lit(None, dtype=pl.Utf8)))
    typ = (pl.when(hpd & (bs == 'F')).then(pl.lit('(DEFICIT)'))
           .when(hpd & (bs == 'I')).then(pl.lit('(IRREGULAR)'))
           .when(hpd & (bs == 'R')).then(pl.lit('(REPOSSESSED)'))
           .when(hpd & (bs == 'S') & (pl.col('NOTENO') >= 98010)).then(pl.lit('RESTRUCTURED'))
           .otherwise(pl.lit(None, dtype=pl.Utf8)))
    return lt.with_columns(cat.alias('CAT'), typ.alias('TYPE')).filter(pl.col('CAT').is_not_null())


def lnnote_keys(lt):
    """ACCTNO/NOTENO pairs this report needs from LNNOTE (used by the orchestrator to read LNNOTE once)."""
    return _select_rows(lt).select(['ACCTNO', 'NOTENO']).unique()


def process_lnccdn10(rdate=None, output_path=OUTPUT_PATH_HP_RPS, loantemp=None, lnnote=None):
    """
    loantemp / lnnote (optional): data already read by the orchestrator and shared between
    programs (LOANTEMP polars frame; LNNOTE already filtered).  When None this program reads
    its own copy from INPUT_PATH_LOANTEMP / INPUT_PATH_LNNOTE.
    """
    print("=" * 80)
    print("LNCCDN10 - HP F/I/R/T & Restructured Report")
    print("=" * 80)

    if rdate is None:                                         # REPTDATE = timedelta - 1
        rdate = (date.today() - timedelta(days=1)).strftime('%d/%m/%y')
    output_path = Path(output_path)

    brh = read_brhdata(INPUT_PATH_BRANCH)
    if loantemp is None:
        lt = read_sas7bdat_pl(INPUT_PATH_LOANTEMP, LOANTEMP_COLS)
    else:                                                     # shared copy from the orchestrator
        lt = loantemp.select([c for c in LOANTEMP_COLS if c in loantemp.columns])
    lt = sas_date_col(lt, 'BLDATE')

    # DATA LOANTEM2;  (each row yields at most one output)
    df = _select_rows(lt)

    if df.height == 0:
        print("No records found for LNCCDN10")
        output_path.write_text('')
        return

    # PROC SORT BY BRANCH; MERGE LOANTEM2(IN=PRESENT) BRHDATA; IF PRESENT
    brh = brh.with_columns(pl.col('BRANCH').cast(df.schema['BRANCH']))
    df = sas_merge_left(df, brh, ['BRANCH'])

    # MERGER WITH HARD CODE DATA: PROC SORT LOAN.LNNOTE (KEEP=...), MERGE BY ACCTNO NOTENO
    #   (LNNOTE read in chunks, WHERE ENTITY_CD != 'PIBB', only the keys present in df)
    keys = df.select(['ACCTNO', 'NOTENO']).unique()
    if lnnote is None:
        lnnote = read_lnnote_filtered(INPUT_PATH_LNNOTE, LNNOTE_COLS, keys)
    else:                                                     # shared copy from the orchestrator
        lnnote = lnnote.select([c for c in LNNOTE_COLS if c in lnnote.columns])
    lnnote = lnnote.with_columns([pl.col(c).cast(df.schema[c]) for c in ('ACCTNO', 'NOTENO')])
    lnnote = lnnote.join(keys, on=['ACCTNO', 'NOTENO'], how='semi')
    df = sas_merge_left(df, lnnote, ['ACCTNO', 'NOTENO'])
    for c in ('ORGBAL', 'CURBAL'):
        if c not in df.columns:
            df = df.with_columns(pl.lit(None, dtype=pl.Float64).alias(c))

    # ISTLPAID = (ORGBAL - CURBAL);  ISSDTE from ISSUEDT;  CAC / BRABBR formats
    issuedt = df['ISSUEDT'].to_list() if 'ISSUEDT' in df.columns else [None] * df.height
    branches = df['BRANCH'].to_list()
    cac_cache, abbr_cache = {}, {}
    for b in set(x for x in branches if x is not None):
        cac_cache[b] = format_cacname(int(b))
        abbr_cache[b] = format_brchcd(int(b))
    df = df.with_columns(
        (pl.col('ORGBAL') - pl.col('CURBAL')).alias('ISTLPAID'),
        pl.Series('ISSDTE', [_issdte_from_issuedt(v) for v in issuedt], dtype=pl.Date),
        pl.Series('CAC', [cac_cache.get(b) for b in branches], dtype=pl.Utf8),
        pl.Series('BRABBR', [abbr_cache.get(b) for b in branches], dtype=pl.Utf8),
    )

    # PROC SORT DATA=LOANTEM2 OUT=LOANTEM2; BY BRANCH CAT ACCTNO;
    df = df.sort(['BRANCH', 'CAT', 'ACCTNO'], maintain_order=True)

    with open(output_path, 'w') as f:                         # FILE OUTHP
        generate_report_output(f, df.to_dicts(), rdate)

    print(f"Generated: {output_path}")
    print("LNCCDN10 processing complete")


# ----------------------------------------------------------------------------
# REPORT (%PRNRPT in DATA _NULL_; BY BRANCH CAT)
# ----------------------------------------------------------------------------
def generate_report_output(f, rows, rdate):
    n = len(rows)

    totbrbal = totbrpd = 0.0
    totbrac = 0
    brbal = brpd = 0.0
    brac = 0
    pagecnt = 0
    linecnt = 0

    dash3 = (LineBuf().put(1, '-' * 40).put(41, '-' * 40).put(81, '-' * 40)).text()
    eq3 = (LineBuf().put(1, '=' * 40).put(41, '=' * 40).put(81, '=' * 40)).text()

    def out(text=''):
        f.write(text.ljust(LRECL_RPS)[:LRECL_RPS] + '\n')

    def newpage(row):                                         # NEWPAGE:  (PUT _PAGE_)
        nonlocal pagecnt, linecnt
        pagecnt += 1
        linecnt = 7
        out(LineBuf().put(1, 'PUBLIC   BANK    BERHAD - BRANCH : ')
            .put(36, _intw(row['BRANCH'], 3))                          # BRANCH 3.
            .put(40, '(' + f"{_str(row.get('BRABBR')):<3}"[:3] + ')')  # '(' BRABBR $3. ')'
            .put(110, 'PAGE NO.: ' + str(pagecnt)).text())
        out(LineBuf().put(1, 'DETAIL OF ACCOUNTS BY BRANCH - ')
            .put(32, f"{_str(row['TYPE']):<23}"[:23] + ' AS AT ' + rdate).text())   # TYPE $23.
        out(LineBuf().put(1, 'PROGRAM-ID : LNCCDN10').text())
        out(' ')
        out(LineBuf().put(13, 'NOTE').put(51, '  ISSUE').put(60, '  BILL')
            .put(70, 'DAYS IN').text())
        out(LineBuf().put(1, 'ACCTNO').put(13, '  NO').put(18, 'NAME').put(43, 'PRODUCT')
            .put(51, '  DATE').put(60, '  DATE').put(70, 'ARREARS').put(87, 'BALANCE')
            .put(99, 'INSTALMENT PAID').text())
        out(dash3)

    for idx, row in enumerate(rows):
        prev = rows[idx - 1] if idx > 0 else None
        nxt = rows[idx + 1] if idx < n - 1 else None

        first_branch = prev is None or prev['BRANCH'] != row['BRANCH']
        first_cat = first_branch or prev['CAT'] != row['CAT']
        last_branch = nxt is None or nxt['BRANCH'] != row['BRANCH']
        last_cat = last_branch or nxt['CAT'] != row['CAT']

        if idx == 0:                                          # IF _N_=1
            totbrbal = totbrpd = 0.0
            totbrac = 0

        if first_branch:
            pagecnt = 0
            brbal = brpd = 0.0
            brac = 0
            newpage(row)

        if first_cat:
            pagecnt = 0
            brbal = brpd = 0.0
            brac = 0
            if not first_branch:
                newpage(row)

        out(LineBuf().put(1, _best(row['ACCTNO'])).put(12, _best(row.get('NOTENO')))
            .put(18, f"{_str(row.get('NAME')):<24}"[:24])
            .put(45, _intw(row.get('PRODUCT'), 3))
            .put(51, _ddmmyy8(row.get('ISSDTE'))).put(60, _ddmmyy8(row.get('BLDATE')))
            .put(70, _comma(row.get('DAYDIFF'), 5, 0))
            .put(80, _comma(row.get('BALANCE'), 14, 2))
            .put(100, _comma(row.get('ISTLPAID'), 14, 2)).text())

        linecnt += 1
        balance = row.get('BALANCE') or 0.0                   # SUM statements ignore missing
        istlpaid = row.get('ISTLPAID') or 0.0
        brbal += balance
        brpd += istlpaid
        brac += 1
        totbrbal += balance
        totbrpd += istlpaid
        totbrac += 1

        if linecnt > 56:
            newpage(row)

        if last_cat:
            out(dash3)
            out(LineBuf().put(1, 'CATEGORY TOTAL').put(29, 'NO OF A/C : ')
                .put(38, _comma(brac, 10, 0)).put(80, _comma(brbal, 14, 2))
                .put(100, _comma(brpd, 14, 2)).text())
            out(dash3)
            brbal = brpd = 0.0
            brac = 0

        if last_branch:
            out(' ')
            out(LineBuf().put(1, 'BRANCH TOTAL').put(29, 'NO OF A/C : ')
                .put(38, _comma(totbrac, 10, 0)).put(80, _comma(totbrbal, 14, 2))
                .put(100, _comma(totbrpd, 14, 2)).text())
            out(eq3)
            # NOTE: TOTBR* are not reset at LAST.BRANCH in this SAS program


if __name__ == "__main__":
    process_lnccdn10()

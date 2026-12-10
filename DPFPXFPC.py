#!/usr/bin/env python3
"""
Program : LNCCDQ10
Date    : 31.07.01
Function: Details for NPL accounts for CCD PFB (a monthly report)
Modify  : 22 FEB 2006 ESMR 2005-610

Follows the SAS original, including its quirks:
  * LOAN step uses two separate IF ... THEN OUTPUT statements, so a row that
    meets BOTH conditions is output TWICE (no ELSE).
  * BORSTAT = 'F' sets ARREAR2 = 15 BEFORE the ARREARS label is looked up.
  * CAT A / B / C are three separate OUTPUTs (380/381 appear in both A and B).
  * FIRST./LAST. are hierarchical (CAT > BRANCH > ARREAR2).
  * PAGECNT is reset to 0 at FIRST.BRANCH even after FIRST.CAT already
    printed page 1 (so the next page in that branch prints PAGE NO.: 1 again).
  * LINECNT is only incremented for detail (+4) and SUBTOTAL (+4) blocks,
    NOT for BRANCH TOTAL / GRAND TOTAL; the page-break check comes AFTER the
    detail lines are written.
  * TOTALCAP is never reset at LAST.CAT (only TOTAL is).
  * Every PUT uses the exact @column positions of the SAS program.

Output (OUTFILE -> ARREARS RPS, read back by EIFMNPP5): plain 134-byte records,
NO carriage-control byte, so 'BRANCH :' sits in cols 25-32 and the branch in
cols 34-36 exactly as EIFMNPP5 expects.

REPTDATE: the SAS reads BNM.REPTDATE; here it is today - timedelta(days=1).
"""

from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl
import pyreadstat

# ----------------------------------------------------------------------------
# CONFIGURATION  (every path is its own Path(); nothing is derived from a base dir)
# ----------------------------------------------------------------------------
INPUT_PATH_LOANTEMP = Path("/exdwh/host/ln/pibb_ccdtemp/loantemp.sas7bdat")   # BNM.LOANTEMP
INPUT_PATH_BRANCH = Path("/sasdata/rawdata/lookup/LKP_BRANCH")                # BRHFILE (text)
OUTPUT_PATH_ARREARS_RPS = Path("SAP_PBB_NPL_ARREARS_RPS.txt")                 # OUTFILE
LRECL_RPS = 134

# &HPD (defined in PBBLNFMT)
HPD_PRODUCTS = [380, 381, 700, 705, 720, 725, 128, 130, 131, 132]

# ARRCLASS. format (defined in PBBLNFMT)
ARRCLASS_MAP = {1: 'CURRENT', 2: '1 MTH', 3: '2 MTHS', 4: '3 MTHS', 5: '4 MTHS',
                6: '5 MTHS', 7: '6 MTHS', 8: '7 MTHS', 9: '8 MTHS', 10: '9-11 MTHS',
                11: '1-<2 YRS', 12: '2-<3 YRS', 13: '3-<4 YRS', 14: '>4 YRS',
                15: 'DEFICIT'}

NPL_BORSTAT = ['R', 'I', 'T', 'F', 'Y']
CAT_A_PRODUCTS = [380, 381, 700, 705, 720, 725]
CAT_B_PRODUCTS = [380, 381]
CAT_C_PRODUCTS = [128, 130, 131, 132]

# columns of BNM.LOANTEMP this program uses (only these are read)
LOANTEMP_COLS = ['ACCTNO', 'NOTENO', 'BRANCH', 'PRODUCT', 'BORSTAT', 'NAME', 'ARREAR2',
                 'ISSDTE', 'DAYDIFF', 'BALANCE', 'NOISTLPD', 'DELQCD', 'LASTRAN',
                 'MATURDT', 'LSTTRNAM', 'PAYAMT', 'COLLDESC', 'CAP']

SAS_EPOCH = date(1960, 1, 1)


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
            b = line[1:4].strip()                         # @2  BRANCH 3.
            if not b:
                continue
            try:
                rows.append((int(b), line[5:8]))          # @6  BRHCODE $3.
            except ValueError:
                continue
    df = pl.DataFrame({'BRANCH': [r[0] for r in rows],
                       'BRHCODE': [r[1] for r in rows]},
                      schema={'BRANCH': pl.Int64, 'BRHCODE': pl.Utf8})
    # MERGE keeps the last BRHDATA values per BRANCH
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


def _ddmmyy8(v):
    """DDMMYY8. (dd/mm/yy); missing -> '.' right-aligned"""
    if v is None:
        return '.'.rjust(8)
    return f"{v:%d/%m/%y}"


def _str(v):
    return '' if v is None else str(v)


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


def _first_of_prev_month(reptdate):
    """PDATE = MDY(PMTH,1,PYEAR) -> as a date"""
    if reptdate.month == 1:
        return date(reptdate.year - 1, 12, 1)
    return date(reptdate.year, reptdate.month - 1, 1)


# ----------------------------------------------------------------------------
# MAIN PROCESS
# ----------------------------------------------------------------------------
def process_lnccdq10(rdate=None, preptdte=None, output_path=OUTPUT_PATH_ARREARS_RPS, loantemp=None):
    """loantemp (optional): LOANTEMP already read by the orchestrator and shared between programs."""
    print("=" * 80)
    print("LNCCDQ10 - NPL Accounts (3+ months) Report")
    print("=" * 80)

    reptdate = date.today() - timedelta(days=1)                 # REPTDATE = timedelta - 1
    if rdate is None:
        rdate = reptdate.strftime('%d/%m/%y')                   # PUT(REPTDATE, DDMMYY8.)
    if preptdte is None:
        preptdte = _first_of_prev_month(reptdate)               # &PREPTDTE
    prept_date = preptdte.date() if isinstance(preptdte, datetime) else preptdte
    output_path = Path(output_path)

    if loantemp is None:
        lt = read_sas7bdat_pl(INPUT_PATH_LOANTEMP, LOANTEMP_COLS)
    else:                                                     # shared copy from the orchestrator
        lt = loantemp.select([c for c in LOANTEMP_COLS if c in loantemp.columns])
    for c in ('ISSDTE', 'LASTRAN', 'MATURDT'):
        lt = sas_date_col(lt, c)
    brh = read_brhdata(INPUT_PATH_BRANCH)

    # PROC SORT DATA=BNM.LOANTEMP OUT=LNTEMP;
    #   WHERE BALANCE > 0 AND BORSTAT NE 'Z' AND PRODUCT IN &HPD;
    # (missing BORSTAT is blank in SAS, so NE 'Z' is TRUE for it)
    df = lt.with_columns(pl.col('BORSTAT').cast(pl.Utf8).fill_null(''))
    df = df.filter(
        (pl.col('BALANCE') > 0).fill_null(False)
        & (pl.col('BORSTAT') != 'Z')
        & pl.col('PRODUCT').is_in(HPD_PRODUCTS)
    )

    # DATA LNTEMP; MERGE LNTEMP(IN=PRESENT) BRHDATA; BY BRANCH; IF PRESENT=1
    brh = brh.with_columns(pl.col('BRANCH').cast(df.schema['BRANCH']))
    df = sas_merge_left(df, brh, ['BRANCH'])
    df = df.with_row_index('_ROW')

    # DATA LOAN;  two independent IF ... THEN OUTPUT  (a row can be output twice)
    cond1 = (
        (pl.col('ARREAR2') >= 3).fill_null(False)
        | pl.col('BORSTAT').is_in(NPL_BORSTAT)
    )
    cond2 = (
        (pl.col('ISSDTE') >= pl.lit(prept_date)).fill_null(False)
        & (pl.col('DAYDIFF') >= 8).fill_null(False)
    )
    loan = pl.concat([
        df.filter(cond1).with_columns(pl.lit(0).alias('_COPY')),
        df.filter(cond2).with_columns(pl.lit(1).alias('_COPY')),
    ]).sort(['_ROW', '_COPY'], maintain_order=True)

    # DATA LOAN1;  IF BORSTAT='F' THEN ARREAR2=15;  then CAT A / B / C outputs
    loan = loan.with_columns(
        pl.when(pl.col('BORSTAT') == 'F').then(pl.lit(15))
        .otherwise(pl.col('ARREAR2')).alias('ARREAR2')
    )
    parts = [
        loan.filter(pl.col('PRODUCT').is_in(CAT_A_PRODUCTS)).with_columns(
            pl.lit('A').alias('CAT'), pl.lit('HP DIRECT(CONV) ').alias('TYPE'),
            pl.lit(0).alias('_CATSEQ')),
        loan.filter(pl.col('PRODUCT').is_in(CAT_B_PRODUCTS)).with_columns(
            pl.lit('B').alias('CAT'), pl.lit('HP (380,381) ').alias('TYPE'),
            pl.lit(1).alias('_CATSEQ')),
        loan.filter(pl.col('PRODUCT').is_in(CAT_C_PRODUCTS)).with_columns(
            pl.lit('C').alias('CAT'), pl.lit('AITAB ').alias('TYPE'),
            pl.lit(2).alias('_CATSEQ')),
    ]
    loan1 = pl.concat(parts).sort(['_ROW', '_COPY', '_CATSEQ'], maintain_order=True)

    # PROC SORT DATA=LOAN1 OUT=LOAN1; BY CAT BRANCH ARREAR2 DAYDIFF;
    loan1 = loan1.sort(['CAT', 'BRANCH', 'ARREAR2', 'DAYDIFF'], maintain_order=True)

    rows = loan1.to_dicts()
    for r in rows:                      # ARREARS = PUT(ARREAR2, ARRCLASS.)
        a2 = r['ARREAR2']
        r['ARREARS'] = ARRCLASS_MAP.get(int(a2), _best(a2)) if a2 is not None else '.'

    # DATA _NULL_; ... FILE OUTFILE;   (empty input -> empty output file)
    with open(output_path, 'w') as f:
        if rows:
            generate_report_output(f, rows, rdate)
        else:
            print("No records found for LNCCDQ10")

    print(f"Generated: {output_path}")
    print("LNCCDQ10 processing complete")


# ----------------------------------------------------------------------------
# REPORT (DATA _NULL_ step)
# ----------------------------------------------------------------------------
def generate_report_output(f, rows, rdate):
    n = len(rows)

    # retained variables
    total = 0.0
    totalcap = 0.0
    pagecnt = 0
    linecnt = 0
    brharr = brhamt = brhcap = brhcapb = 0.0
    sep_line = (LineBuf().put(41, '-' * 40).put(81, '-' * 40)
                .put(121, '-' * 10).text())

    def out(text=''):
        f.write(text.ljust(LRECL_RPS)[:LRECL_RPS] + '\n')

    def newpage(row):                                    # NEWPAGE:  (PUT _PAGE_)
        nonlocal pagecnt, linecnt
        pagecnt += 1
        linecnt = 6
        out(LineBuf().put(1, 'PROGRAM-ID : LNCCDQ10 - BRANCH : ')
            .put(34, _comma(row['BRANCH'], 3))                 # BRANCH 3.
            .put(43, 'P U B L I C   B A N K   B E R H A D')
            .put(118, 'PAGE NO.: ' + str(pagecnt)).text())
        out(LineBuf().put(39, _str(row['TYPE'])
                          + '2 MTHS & ABOVE AND NEW A/C WITH ARREAR '
                          + 'AS AT ' + rdate).text())
        out()
        out(LineBuf().put(1, 'BRH').put(5, 'ACCTNO').put(16, 'NAME')
            .put(40, 'NOTENO').put(50, 'PRODUCT').put(59, 'BORSTAT')
            .put(68, 'ISSUE DT').put(78, 'DAYS').put(84, 'ARREARS')
            .put(108, 'BALANCE').put(116, 'NO ISTL').put(127, 'DELQ').text())
        out(LineBuf().put(5, 'LST TR DT').put(16, 'MAT. DATE')
            .put(36, 'LST TR AMT').put(49, 'ISTL AMT')
            .put(69, 'COLLATERAL DESCRIPTION').put(116, '   PAID')
            .put(127, 'CODE').text())
        out(LineBuf().put(35, 'CAPCLOSE').text())
        out(LineBuf().put(1, '-' * 40).put(41, '-' * 40).put(81, '-' * 40)
            .put(121, '-' * 10).text())

    for idx, row in enumerate(rows):
        prev = rows[idx - 1] if idx > 0 else None
        nxt = rows[idx + 1] if idx < n - 1 else None

        # hierarchical FIRST. / LAST. flags for BY CAT BRANCH ARREAR2 DAYDIFF
        first_cat = prev is None or prev['CAT'] != row['CAT']
        first_branch = first_cat or prev['BRANCH'] != row['BRANCH']
        first_arrear2 = first_branch or prev['ARREAR2'] != row['ARREAR2']
        last_cat = nxt is None or nxt['CAT'] != row['CAT']
        last_branch = last_cat or nxt['BRANCH'] != row['BRANCH']
        last_arrear2 = last_branch or nxt['ARREAR2'] != row['ARREAR2']

        if first_cat:
            pagecnt = 0
            brharr = brhamt = brhcap = brhcapb = 0.0
            newpage(row)

        if first_branch:
            pagecnt = 0
            brhamt = brhcapb = 0.0
            if not first_cat:
                newpage(row)

        if first_arrear2:
            brharr = brhcap = 0.0

        # detail: 4 PUT statements
        out(LineBuf().put(1, _str(row.get('BRHCODE')))
            .put(5, _best(row['ACCTNO'])).put(16, _str(row.get('NAME')))
            .put(41, _best(row.get('NOTENO'))).put(54, _best(row['PRODUCT']))
            .put(59, _str(row.get('BORSTAT')))
            .put(68, _ddmmyy8(row.get('ISSDTE')))
            .put(79, _best(row.get('DAYDIFF'))).put(84, row['ARREARS'])
            .put(98, _comma(row.get('BALANCE'), 17, 2))
            .put(116, _comma(row.get('NOISTLPD'), 7, 0))
            .put(127, _str(row.get('DELQCD'))[:5]).text())
        out(LineBuf().put(5, _ddmmyy8(row.get('LASTRAN')))
            .put(16, _ddmmyy8(row.get('MATURDT')))
            .put(29, _comma(row.get('LSTTRNAM'), 17, 2))
            .put(46, _comma(row.get('PAYAMT'), 11, 2))
            .put(59, _str(row.get('COLLDESC'))).text())
        out(LineBuf().put(35, _comma(row.get('CAP'), 16, 2)).text())
        out(' ')
        linecnt += 4

        balance = row.get('BALANCE') or 0.0       # SUM statements ignore missing
        cap = row.get('CAP') or 0.0
        brharr += balance
        brhamt += balance
        brhcap += cap
        brhcapb += cap
        totalcap += cap
        total += balance

        if linecnt > 56:
            newpage(row)

        if last_arrear2:
            out(sep_line)
            out(LineBuf().put(5, 'SUBTOTAL').put(35, _comma(brhcap, 16, 2))
                .put(100, _comma(brharr, 17, 2)).text())
            out(sep_line)
            out()
            linecnt += 4

        if linecnt > 56:
            newpage(row)

        if last_branch:
            out(sep_line)
            out(LineBuf().put(5, 'BRANCH TOTAL').put(35, _comma(brhcapb, 16, 2))
                .put(100, _comma(brhamt, 17, 2)).text())
            out(sep_line)
            out()

        if last_cat:
            out(sep_line)
            out(LineBuf().put(5, 'GRAND TOTAL').put(35, _comma(totalcap, 16, 2))
                .put(100, _comma(total, 17, 2)).text())
            out(sep_line)
            out()
            total = 0.0               # NOTE: TOTALCAP is NOT reset in the SAS


if __name__ == "__main__":
    process_lnccdq10()

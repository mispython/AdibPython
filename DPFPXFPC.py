#!/usr/bin/env python3
"""
Program : EIFMNPP1
Function: Print the IIS, SP1, SP2 into a text file for RPS use (SMR A264)

Follows the SAS original:
  * ACTIVE   : NPL6.IIS -> RPSIIS, NPL6.SP1 -> RPSSP1, NPL6.SP2 -> RPSSP2 (HP only)
  * INACTIVE : the NPOL6 (HL & FL) and NPIL6 (Islamic) sections sit inside the
               "/* STOP FR SEP 04 ... STOP */" comment blocks, so they are NOT run.

Each report is a PROC PRINT LABEL N equivalent:
    BY BRANCH LOANTYP RISK; PAGEBY BRANCH; SUMBY RISK; SUM <amount columns>;
sorted by BRANCH LOANTYP RISK DAYS ACCTNO.

NOTE: PROC PRINT's exact listing layout (column spacing, wrapping of columns
that do not fit in the line size, SUMBY/N line styling) is emulated, not
byte-identical.  Compare against one real RPS file and adjust the layout
constants below (LINESIZE, PAGESIZE, COL_SEP, CENTER) if needed.
"""

import textwrap
from datetime import datetime
from pathlib import Path

import polars as pl

# ----------------------------------------------------------------------------
# CONFIGURATION
# ----------------------------------------------------------------------------
# NPL6 library (SAP.PBB.NPL.HP.SASDATA)
INPUT_PATH_IIS = "/exdwh/host/ln/npl_hp_sasdata/pibb/iis.sas7bdat"
INPUT_PATH_SP1 = "/exdwh/host/ln/npl_hp_sasdata/pibb/sp1.sas7bdat"
INPUT_PATH_SP2 = "/exdwh/host/ln/npl_hp_sasdata/pibb/sp2.sas7bdat"

# RPSIIS / RPSSP1 / RPSSP2 (defaults match the orchestrator, EIFMNPLP)
OUTPUT_PATH_IIS_RPS = "SAP_PBB_NPL_IIS_RPS.txt"
OUTPUT_PATH_SP1_RPS = "SAP_PBB_NPL_SP1_RPS.txt"
OUTPUT_PATH_SP2_RPS = "SAP_PBB_NPL_SP2_RPS.txt"

LRECL_RPS = 134      # JCL: DCB=(RECFM=FB,LRECL=134)  -> 1 carriage-control byte + 133
LINESIZE = 132       # print line size used for column wrapping / centring
PAGESIZE = 60        # lines per page
COL_SEP = 2          # blanks between PROC PRINT columns
CENTER = False       # SAS: OPTION NOCENTER -> left-justified output and titles

SORT_BY = ['BRANCH', 'LOANTYP', 'RISK', 'DAYS', 'ACCTNO']
BY_VARS = ['BRANCH', 'LOANTYP', 'RISK']   # BY BRANCH LOANTYP RISK
PAGEBY = 'BRANCH'                         # PAGEBY BRANCH (SUMBY RISK = every BY group)

# ----------------------------------------------------------------------------
# REPORT DEFINITIONS (HP sections only)
# ----------------------------------------------------------------------------
IIS_SPEC = dict(
    input_path=INPUT_PATH_IIS,
    titles=[
        "PUBLIC BANK - (NPL FROM 3 MONTHS & ABOVE)",
        "MOVEMENTS OF INTEREST IN SUSPENSE FOR THE MONTH ENDING AS AT : {rdate}",
        "REPORT ID : EIFMNPP1",
    ],
    vars=['ACCTNO', 'NAME', 'DAYS', 'BORSTAT', 'NETPROC', 'CURBAL', 'UHC', 'NETBAL',
          'IISP', 'SUSPEND', 'RECOVER', 'RECC', 'IISPW', 'IIS', 'OIP', 'OISUSP',
          'OIRECV', 'OIRECC', 'OIW', 'OI', 'TOTIIS'],
    commas=['NETPROC', 'CURBAL', 'UHC', 'NETBAL', 'IISP', 'SUSPEND', 'RECOVER',
            'RECC', 'IISPW', 'IIS', 'OIP', 'OISUSP', 'OIRECV', 'OIRECC', 'OIW',
            'OI', 'TOTIIS'],
    sums=['NETPROC', 'CURBAL', 'UHC', 'NETBAL', 'IISP', 'SUSPEND', 'RECOVER',
          'RECC', 'IISPW', 'IIS', 'OIP', 'OISUSP', 'OIRECV', 'OIRECC', 'OIW',
          'OI', 'TOTIIS'],
    labels={
        'ACCTNO': 'MNI ACCOUNT NO',
        'DAYS': 'NO OF DAYS PAST DUE',
        'BORSTAT': "BORROWER'S STATUS",
        'NETPROC': 'LIMIT',
        'CURBAL': 'CURRENT BAL (A)',
        'UHC': 'UNEARNED HIRING CHARGES (B)',
        'NETBAL': 'NET BAL (A-B=C)',
        'IISP': 'OPENING BAL FOR FINANCIAL YEAR (D)',
        'SUSPEND': 'INTEREST SUSPENDED DURING THE PERIOD (E)',
        'RECOVER': 'WRITTEN BACK TO PROFIT & LOSS (F)',
        'RECC': 'REVERSAL OF CURRENT YEAR IIS (G)',
        'IISPW': 'WRITTEN OFF (H)',
        'IIS': 'IIS CLOSING BAL (D+E-F-G-H=I)',
        'OIP': 'OPENING BAL FOR FINANCIAL YEAR (J)',
        'OISUSP': 'OI SUSPENDED DURING THE PERIOD (K)',
        'OIRECV': 'WRITTEN BACK TO PROFIT & LOSS (L)',
        'OIRECC': 'REVERSAL OF CURRENT YEAR OI (M)',
        'OIW': 'WRITTEN OFF (N)',
        'OI': 'OI CLOSING BAL (J+K-L-M-N=O)',
        'TOTIIS': 'TOTAL CLOSING BAL AS AT RPT DATE (I+O)',
    },
)

SP1_SPEC = dict(
    input_path=INPUT_PATH_SP1,
    titles=[
        "PUBLIC BANK - (NPL FROM 3 MONTHS & ABOVE)",
        "MOVEMENTS OF SPECIFIC PROVISION FOR THE MONTH ENDING",
        "(BASED ON PURCHASE PRICE LESS DEPRECIATION) AS AT : {rdate}",
        "REPORT ID : EIFMNPP1",
    ],
    vars=['ACCTNO', 'NAME', 'DAYS', 'BORSTAT', 'NETPROC', 'CURBAL', 'UHC', 'NETBAL',
          'IIS', 'OSPRIN', 'MARKETVL', 'NETEXP', 'SPP1', 'SPPL', 'RECOVER', 'SPPW',
          'SP'],
    commas=['NETPROC', 'CURBAL', 'UHC', 'NETBAL', 'IIS', 'OSPRIN', 'MARKETVL',
            'NETEXP', 'SPP1', 'SPPL', 'RECOVER', 'SPPW', 'SP'],
    sums=['NETPROC', 'CURBAL', 'UHC', 'NETBAL', 'IIS', 'OSPRIN', 'MARKETVL',
          'NETEXP', 'SPP1', 'SPPL', 'RECOVER', 'SPPW', 'SP'],
    labels={
        'ACCTNO': 'MNI ACCOUNT NO',
        'DAYS': 'NO OF DAYS PAST DUE',
        'BORSTAT': "BORROWER'S STATUS",
        'NETPROC': 'LIMIT',
        'CURBAL': 'CURRENT BAL (A)',
        'UHC': 'UNEARNED HIRING CHARGES (B)',
        'NETBAL': 'NET BAL (A-B=C)',
        'IIS': 'IIS (E)',
        'OSPRIN': 'PRINCIPAL OUTSTANDING (C-D-E=F)',
        'MARKETVL': 'REALISABLE VALUE (G)',
        'NETEXP': 'NET EXPOSURE (F-G=H)',
        'SPP1': 'OPENING BAL FOR FINANCIAL YEAR (I)',
        'SPPL': 'PROVISION MADE AGAINST PROFIT & LOSS (J)',
        'RECOVER': 'WRITTEN BACK TO PROFIT & LOSS (K)',
        'SPPW': 'WRITTEN OFF AGAINST PROVISION (L)',
        'SP': 'CLOSING BAL AS AT RPT DATE (I+J-K-L)',
    },
)

SP2_SPEC = dict(
    input_path=INPUT_PATH_SP2,
    titles=[
        "PUBLIC BANK - (NPL FROM 3 MONTHS & ABOVE)",
        "MOVEMENTS OF SPECIFIC PROVISION FOR THE MONTH ENDING",
        "(BASED ON DEPRECIATED PP FOR UNSCHEDULED GOODS) AS AT : {rdate}",
        "REPORT ID : EIFMNPP1",
    ],
    vars=['ACCTNO', 'NAME', 'VINNO', 'DAYS', 'BORSTAT', 'NETPROC', 'CURBAL', 'UHC',
          'NETBAL', 'IIS', 'OSPRIN', 'OTHERFEE', 'MARKETVL', 'NETEXP', 'SPP2',
          'SPPL', 'RECOVER', 'SPPW', 'SP'],
    commas=['NETPROC', 'CURBAL', 'UHC', 'NETBAL', 'IIS', 'OSPRIN', 'OTHERFEE',
            'MARKETVL', 'NETEXP', 'SPP2', 'SPPL', 'RECOVER', 'SPPW', 'SP'],
    sums=['NETPROC', 'CURBAL', 'UHC', 'NETBAL', 'IIS', 'OSPRIN', 'OTHERFEE',
          'MARKETVL', 'NETEXP', 'SPP2', 'SPPL', 'RECOVER', 'SPPW', 'SP'],
    labels={
        'ACCTNO': 'MNI ACCOUNT NO',
        'VINNO': 'AA NUMBER',
        'DAYS': 'NO OF DAYS PAST DUE',
        'BORSTAT': "BORROWER'S STATUS",
        'NETPROC': 'LIMIT',
        'CURBAL': 'CURRENT BAL (A)',
        'UHC': 'UNEARNED HIRING CHARGES (B)',
        'NETBAL': 'NET BAL (A-B=C)',
        'IIS': 'IIS (E)',
        'OSPRIN': 'PRINCIPAL OUTSTANDING (C-D-E=F)',
        'OTHERFEE': 'OTHER FEES',
        'MARKETVL': 'REALISABLE VALUE (G)',
        'NETEXP': 'NET EXPOSURE (F-G=H)',
        'SPP2': 'OPENING BAL FOR FINANCIAL YEAR (I)',
        'SPPL': 'PROVISION MADE AGAINST PROFIT & LOSS (J)',
        'RECOVER': 'WRITTEN BACK TO PROFIT & LOSS (K)',
        'SPPW': 'WRITTEN OFF AGAINST PROVISION (L)',
        'SP': 'CLOSING BAL AS AT RPT DATE (I+J-K-L)',
    },
)


# ----------------------------------------------------------------------------
# LISTING WRITER (PROC PRINTTO PRINT=... NEW)
# ----------------------------------------------------------------------------
class ListingWriter:
    """Writes ASA carriage-controlled print records (cc byte + 133 chars)."""

    def __init__(self, f, titles):
        self.f = f
        self.titles = titles
        self.page = 0
        self.lines = 0

    def _write(self, text, cc=' '):
        self.f.write(cc + text[:LINESIZE].ljust(LRECL_RPS - 1) + '\n')
        self.lines += 1

    def line(self, text=''):
        self._write(text)

    def room(self, n):
        return self.lines + n <= PAGESIZE

    def new_page(self):
        self.page += 1
        self.lines = 0
        now = datetime.now()
        stamp = (f"{now:%H:%M} {now:%A}, {now:%B} {now.day}, {now.year}"
                 f"   {self.page}")
        self._write(stamp.rjust(LINESIZE), '1')          # date / page number line
        for t in self.titles:
            self._write(t.center(LINESIZE).rstrip() if CENTER else t)
        self._write('')


# ----------------------------------------------------------------------------
# PROC PRINT EMULATION
# ----------------------------------------------------------------------------
def _best(v):
    """BEST12.-style value as text; missing -> '.'"""
    if v is None:
        return '.'
    if isinstance(v, float):
        if v != v:
            return '.'
        return str(int(v)) if v.is_integer() else f"{v:.10g}"
    return str(v)


def _cell(v, s):
    if s['num']:
        if v is None or (isinstance(v, float) and v != v):
            txt = '.'
        elif s['comma']:
            txt = f"{v:,.2f}"                     # COMMA14.2
        else:
            txt = _best(v)                        # BEST12.
        return txt.rjust(s['width'])
    return ('' if v is None else str(v)).ljust(s['width'])


def _col_specs(df, vars_, labels, commas):
    specs = []
    for v in vars_:
        is_num = df.schema[v].is_numeric()
        label = labels.get(v, v)
        longest_word = max(len(w) for w in label.split())
        if is_num:
            width = 14 if v in commas else 12
        else:
            data_w = max([len(str(x)) for x in df[v].drop_nulls()] or [1])
            width = data_w
        width = max(width, longest_word)
        specs.append(dict(name=v, num=is_num, comma=v in commas, width=width,
                          hdr=textwrap.wrap(label, width=width,
                                            break_long_words=False) or ['']))
    return specs


def _split_sections(specs, obs_w):
    """Columns that do not fit in LINESIZE wrap into further sections."""
    budget = LINESIZE - obs_w
    sections, cur, used = [], [], 0
    for s in specs:
        need = s['width'] + COL_SEP
        if cur and used + need > budget:
            sections.append(cur)
            cur, used = [], 0
        cur.append(s)
        used += need
    if cur:
        sections.append(cur)
    return sections


def _sum_row_text(sec, obs_w, sum_vals):
    txt = ' ' * obs_w
    for s in sec:
        txt += ' ' * COL_SEP
        txt += _cell(sum_vals[s['name']], s) if s['name'] in sum_vals else ' ' * s['width']
    return txt.rstrip()


def _sum_sep_text(sec, obs_w, sum_vals, ch):
    txt = ' ' * obs_w
    for s in sec:
        txt += ' ' * COL_SEP
        txt += ch * s['width'] if s['name'] in sum_vals else ' ' * s['width']
    return txt.rstrip()


def _col_sum(series):
    vals = series.drop_nulls()
    return vals.sum() if len(vals) else None


def _print_group(w, g, sec, obs_w, sums):
    hdr_h = max(len(s['hdr']) for s in sec)
    by_text = ' '.join(f"{b}={_best(g[b][0])}" for b in BY_VARS)

    def header():
        w.line((' ' + by_text + ' ').center(LINESIZE, '-'))
        w.line('')
        for i in range(hdr_h):
            txt = ('Obs' if i == hdr_h - 1 else '').ljust(obs_w)
            for s in sec:
                lines = [''] * (hdr_h - len(s['hdr'])) + s['hdr']      # bottom-aligned
                txt += ' ' * COL_SEP + (lines[i].rjust(s['width']) if s['num']
                                        else lines[i].ljust(s['width']))
            w.line(txt.rstrip())

    if not w.room(2 + hdr_h + 1):
        w.new_page()
    header()

    for r in g.iter_rows(named=True):
        if not w.room(1):
            w.new_page()
            header()
        txt = str(r['_OBS']).rjust(obs_w)
        for s in sec:
            txt += ' ' * COL_SEP + _cell(r[s['name']], s)
        w.line(txt.rstrip())

    # SUMBY RISK (= end of every BY group) + N
    sum_vals = {s['name']: _col_sum(g[s['name']]) for s in sec if s['name'] in sums}
    if not w.room(5):
        w.new_page()
        header()
    if sum_vals:
        w.line(_sum_sep_text(sec, obs_w, sum_vals, '-'))
        w.line(_sum_row_text(sec, obs_w, sum_vals))
    w.line(f"N = {g.height}")
    w.line('')


def proc_print(w, df, vars_, labels, commas, sums):
    """PROC PRINT DATA=... LABEL N; BY BRANCH LOANTYP RISK; PAGEBY BRANCH;
       SUMBY RISK; SUM ...;  (df must already be sorted)"""
    for c in set(vars_ + BY_VARS):
        if c not in df.columns:
            df = df.with_columns(pl.lit(None).alias(c))

    df = df.with_row_index('_OBS', offset=1)
    specs = _col_specs(df, vars_, labels, commas)
    obs_w = max(3, len(str(df.height)))
    sections = _split_sections(specs, obs_w)

    branches = {}
    for g in df.partition_by(BY_VARS, maintain_order=True):
        branches.setdefault(g[PAGEBY][0], []).append(g)
    keys = list(branches)

    for bi, bk in enumerate(keys):
        last_branch = (bi == len(keys) - 1)
        for sec in sections:
            w.new_page()                                   # PAGEBY BRANCH
            for g in branches[bk]:
                _print_group(w, g, sec, obs_w, sums)
            if last_branch:                                # grand total (SUM)
                sum_vals = {s['name']: _col_sum(df[s['name']])
                            for s in sec if s['name'] in sums}
                if not w.room(4):
                    w.new_page()
                if sum_vals:
                    w.line(_sum_sep_text(sec, obs_w, sum_vals, '='))
                    w.line(_sum_row_text(sec, obs_w, sum_vals))
                w.line(f"TOTAL N = {df.height}")


# ----------------------------------------------------------------------------
# MAIN
# ----------------------------------------------------------------------------
def _run_report(spec, output_path, rdate, name):
    """PROC PRINTTO PRINT=<RPSxxx> NEW; PROC SORT; PROC PRINT"""
    titles = [t.format(rdate=rdate) for t in spec['titles']]
    df = None
    if Path(spec['input_path']).exists():
        df = pl.read_parquet(spec['input_path'])

    with open(output_path, 'w') as f:                      # NEW -> start empty
        if df is not None and df.height > 0:
            df = df.sort(SORT_BY, maintain_order=True)
            w = ListingWriter(f, titles)
            proc_print(w, df, spec['vars'], spec['labels'], spec['commas'],
                       spec['sums'])
            print(f"Generated: {output_path}")
        else:
            print(f"{name}: no input data - empty file {output_path}")


def process_eifmnpp1(rdate,
                     output_iis_rps=OUTPUT_PATH_IIS_RPS,
                     output_sp1_rps=OUTPUT_PATH_SP1_RPS,
                     output_sp2_rps=OUTPUT_PATH_SP2_RPS):
    print("=" * 80)
    print("EIFMNPP1 - Generating IIS, SP1, SP2 Reports (HP)")
    print("=" * 80)

    # GETTING IIS ACCOUNTS FROM HP   (PRINTTO RPSIIS)
    _run_report(IIS_SPEC, output_iis_rps, rdate, 'IIS')
    # GETTING SP1 ACCOUNTS FROM HP   (PRINTTO RPSSP1)
    _run_report(SP1_SPEC, output_sp1_rps, rdate, 'SP1')
    # GETTING SP2 ACCOUNTS FROM HP   (PRINTTO RPSSP2)
    _run_report(SP2_SPEC, output_sp2_rps, rdate, 'SP2')

    print("EIFMNPP1 processing complete")


if __name__ == "__main__":
    process_eifmnpp1("22/02/24")

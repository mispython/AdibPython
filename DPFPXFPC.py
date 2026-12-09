#!/usr/bin/env python3
"""
Program : EIFMNPP3
Function: Convert the SP1 RPS print file to CAC format, split by CAC
          (911 / 912 / 916 / 915 / 914 / 913), then combine into one CAC file.

Follows the SAS original:
  * page header    : a record starting 'PUBLIC' + 5 more header records (LINE1..LINE6); 'BRANCH=' is read from cols 1-7 of LINE6, branch from cols 12-14
  * logic          : the SAS wraps everything after the tag test in IF ... THEN DO; END;
  * FILE statement : FILE OUTFIL01 runs at the top of every record; FILE OUTFILnn then switches by CAC
  * combine step   : INFILE OUTFILnn FIRSTOBS=3 (skips the first 2 records of each
                     CAC file); header 'E255' / 'P000PBBEDPPBBEDP' @133 'Bnnn' /
                     'P000REPORT NO :  SANPLRPS REPORTS' is written once per CAC file
                     that has data, in the order 911, 912, 916, 915, 914, 913.
  * OUTFIL01-06 are temporary datasets (DISP=NEW,DELETE,DELETE) -> deleted at the end.
"""

from pathlib import Path

from PBBELF import format_cacbrch      # PUT(BRCHNUM, CACBRCH.)   (PBBELF)  <- confirm name

# ----------------------------------------------------------------------------
# CONFIGURATION  (every path is its own Path(); nothing is derived from a base dir)
# ----------------------------------------------------------------------------
INPUT_PATH_RPS = Path("SAP_PBB_NPL_SP1_RPS.txt")          # INFIL01
OUTPUT_PATH_CAC = Path("SAP_PBB_NPL_SP1_CAC.txt")        # OUTFIL0X
OUTFIL01 = Path("SAP_PBB_NPL_CAC911.txt")    # CAC 911
OUTFIL02 = Path("SAP_PBB_NPL_CAC912.txt")    # CAC 912
OUTFIL03 = Path("SAP_PBB_NPL_CAC916.txt")    # CAC 916
OUTFIL04 = Path("SAP_PBB_NPL_CAC915.txt")    # CAC 915
OUTFIL05 = Path("SAP_PBB_NPL_CAC914.txt")    # CAC 914
OUTFIL06 = Path("SAP_PBB_NPL_CAC913.txt")    # CAC 913

LRECL_RPS = 134      # INFIL01  : RECFM=FB, LRECL=134
LRECL_CAC = 138      # OUTFIL0x : RECFM=FB, LRECL=138

# CAC code -> output file, in the order the SAS combine steps run
CAC_FILES = [('911', OUTFIL01), ('912', OUTFIL02), ('916', OUTFIL03),
             ('915', OUTFIL04), ('914', OUTFIL05), ('913', OUTFIL06)]


def _to_num(s):
    """BRCHNUM = BRANCH  (character -> numeric; blank / non-numeric -> missing)"""
    try:
        return int(str(s).strip())
    except ValueError:
        return None


def _cacbrch(brchnum):
    """CAC = PUT(BRCHNUM, CACBRCH.)"""
    if brchnum is None:
        return '000'
    res = format_cacbrch(brchnum)
    return str(res).strip() if res else '000'


def _put(fh, text):
    """PUT to a CAC file (FB, LRECL=138); nothing is written if no file is current."""
    if fh is not None:
        fh.write(text.ljust(LRECL_CAC)[:LRECL_CAC] + '\n')


def process_eifmnpp3(input_file=INPUT_PATH_RPS, output_file=OUTPUT_PATH_CAC):
    print("=" * 80)
    print("EIFMNPP3 - Converting SP1 RPS to CAC Format")
    print("=" * 80)

    input_file, output_file = Path(input_file), Path(output_file)

    if input_file.exists():
        with open(input_file, 'r', errors='replace') as inf:
            lines = [ln.rstrip('\r\n') for ln in inf]
    else:
        print(f"Input file {input_file} not found - empty output.")
        lines = []

    def rec(k):                                  # $CHAR134. (blank padded)
        return lines[k].ljust(LRECL_RPS)[:LRECL_RPS]

    # ------------------------------------------------------------------ DATA A
    handles = {code: open(path, 'w') for code, path in CAC_FILES}   # DISP=NEW
    brch, cacind, cac = '   ', 0, '000'          # RETAIN BRCH '   ' CACIND 0 CAC '000'
    cur = handles['911']                           # current FILE
    n = len(lines)
    i = 0
    try:
        while i < n:
            cur = handles['911']                     # FILE OUTFIL01;  (executes every iteration)
            line1 = rec(i)
            i += 1
            if line1[:6] == 'PUBLIC':
                if i + 5 > n:                    # LOST CARD: header cut short
                    break
                hdr = [line1] + [rec(i + k) for k in range(5)]
                i += 5
                brchtag = hdr[-1][:7]                # @1 BRCHTAG $7.
                if brchtag != 'BRANCH=':
                    branch = brch                    # BRANCH = BRCH
                else:
                    branch = hdr[-1][11:14]          # INPUT @12 BRANCH $3.
                if brchtag == 'BRANCH=':        # IF ... THEN DO; (guards everything below)
                    brchnum = _to_num(branch)            # BRCHNUM = BRANCH
                    cac = _cacbrch(brchnum)              # CAC = PUT(BRCHNUM,CACBRCH.)
                    cacind = 0 if cac == '000' else 1
                    if cacind == 1:
                        cur = handles.get(cac, cur)      # IF CAC = '9nn' THEN FILE OUTFILnn
                        if brch != branch:
                            brch = branch
                        _put(cur, 'E255')
                        _put(cur, 'P000REPORT NO :  SANPLRPS REPORTS')
                        for h in hdr:                    # LINK NEWPAGE
                            _put(cur, 'P001' + h)
            else:
                cur = handles.get(cac, cur)          # IF CAC = '9nn' THEN FILE OUTFILnn
                if cacind == 1:
                    _put(cur, 'P001' + line1)        # INPUT; PUT @1 'P001' @5 _INFILE_
    finally:
        for fh in handles.values():
            fh.close()

    # ------------------------------------------------------- combine (DATA _NULL_)
    with open(output_file, 'w') as out:          # OUTFIL0X: freshly created, DISP=MOD
        for code, path in CAC_FILES:
            with open(path, 'r') as fin:
                recs = [ln.rstrip('\n') for ln in fin]
            data = recs[2:]                      # FIRSTOBS=3
            if data:                             # IF _N_ = 1 only when a record is read
                out.write('E255'.ljust(LRECL_CAC) + '\n')
                out.write(('P000PBBEDPPBBEDP'.ljust(132) + 'B' + code).ljust(LRECL_CAC) + '\n')
                out.write('P000REPORT NO :  SANPLRPS REPORTS'.ljust(LRECL_CAC) + '\n')
                for r in data:
                    out.write(r.ljust(LRECL_CAC)[:LRECL_CAC] + '\n')

    for _code, path in CAC_FILES:                # DISP=(NEW,DELETE,DELETE)
        path.unlink(missing_ok=True)

    print(f"Generated: {output_file}")
    print("EIFMNPP3 processing complete")


if __name__ == "__main__":
    process_eifmnpp3()

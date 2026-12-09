# !/usr/bin/env python3
"""
Program: LNCCDN10
Function: Details for BORSTAT F/I/R & (S & NOTENO=98010) HP ONLY (A monthly report)
Modify (ESMR): 2006-1048
"""

import polars as pl
from datetime import datetime
from pathlib import Path

# ============================================================================
# CONFIGURATION
# ============================================================================

# Input paths
INPUT_PATH_LOANTEMP = "/exdwh/host/ln/pibb_ccdtemp/loantemp.sas7bdat"
INPUT_PATH_BRANCH = "/sasdata/rawdata/lookup/LKP_BRANCH"
INPUT_PATH_LNNOTE = "/sas/ln/dwh/enrichment/enrh_ln_note.sas7bdat"

# Output path
OUTPUT_PATH_HP_RPS = "/host_pq/mis/output/report/EIFMNPLP"

# Page configuration
LRECL_RPS = 134

# %INC PGM(PBBLNFMT) - HPD products
HPD_PRODUCTS = [380, 381, 700, 705, 720, 725, 128, 130, 131, 132]

# Format mappings (placeholders - from PBBELF)
# %INC PGM(PBBELF)
CACNAME_MAP = {}  # Placeholder
BRCHCD_MAP = {}  # Placeholder


# ============================================================================
# HELPER FUNCTIONS
# ============================================================================

def format_asa_line(line_content, carriage_control=' '):
    """Format a line with ASA carriage control character."""
    return f"{carriage_control}{line_content}"


def get_branch_code(branch_num):
    """Get branch abbreviation from branch number."""
    return BRCHCD_MAP.get(branch_num, str(branch_num).zfill(3))


def get_cac_name(branch_num):
    """Get CAC name from branch number."""
    return CACNAME_MAP.get(branch_num, f"CAC-{branch_num:03d}")


# ============================================================================
# MAIN PROCESSING
# ============================================================================

def process_lnccdn10(rdate):
    """
    Main processing function for LNCCDN10.

    Args:
        rdate: Report date string in DD/MM/YY format
    """
    print("=" * 80)
    print("LNCCDN10 - HP F/I/R/T & Restructured Report")
    print("=" * 80)

    # Load branch data
    print("Loading branch data...")
    branch_df = pl.read_parquet(INPUT_PATH_BRANCH)

    # Load LOANTEMP
    print("Loading LOANTEMP...")
    loantemp_df = pl.read_parquet(INPUT_PATH_LOANTEMP)

    # Create LOANTEM2 with filtering and categorization
    print("Filtering and categorizing data...")

    # Add CENSUS9 field
    loantemp_df = loantemp_df.with_columns([
        pl.col('CENSUS').cast(str).str.slice(-1).alias('CENSUS9')
    ])

    # Filter conditions
    filtered_df = loantemp_df.filter(
        (pl.col('ARREAR') > 4) |
        (pl.col('BORSTAT') == 'R') |
        (pl.col('BORSTAT') == 'I') |
        (pl.col('BORSTAT') == 'F') |
        (pl.col('CENSUS9') == '9')
    )

    # Categorize records
    records = []
    for row in filtered_df.iter_rows(named=True):
        product = row['PRODUCT']
        borstat = row['BORSTAT']
        noteno = row['NOTENO']

        if product in HPD_PRODUCTS and borstat == 'F':
            records.append({**row, 'CAT': 'A', 'TYPE': '(DEFICIT)'})

        if product in HPD_PRODUCTS and borstat == 'I':
            records.append({**row, 'CAT': 'B', 'TYPE': '(IRREGULAR)'})

        if product in HPD_PRODUCTS and borstat == 'R':
            records.append({**row, 'CAT': 'C', 'TYPE': '(REPOSSESSED)'})

        # /*
        # IF PRODUCT IN &HPD AND BORSTAT = 'T' THEN DO;
        #    CAT  = 'D';
        #    TYPE = '(TOTAL LOSS INSURANCE CLAMIN)';
        #    OUTPUT;
        # END;
        # */

        if product in HPD_PRODUCTS and borstat == 'S' and noteno >= 98010:
            records.append({**row, 'CAT': 'E', 'TYPE': 'RESTRUCTURED'})

    if not records:
        print("No records found for LNCCDN10")
        Path(OUTPUT_PATH_HP_RPS).touch()
        return

    report_df = pl.DataFrame(records)

    # Sort by BRANCH
    report_df = report_df.sort('BRANCH')

    # Merge with branch data
    report_df = report_df.join(
        branch_df.select(['BRANCH', 'BRHCODE']),
        on='BRANCH',
        how='left'
    )

    # Merge with LNNOTE to get additional fields
    print("Merging with LNNOTE...")
    lnnote_df = pl.read_parquet(INPUT_PATH_LNNOTE).select([
        'ACCTNO', 'NOTENO', 'ISSUEDT', 'ORGBAL', 'CURBAL'
    ])

    report_df = report_df.join(
        lnnote_df,
        on=['ACCTNO', 'NOTENO'],
        how='left'
    )

    # Calculate ISTLPAID
    report_df = report_df.with_columns([
        ((pl.col('ORGBAL').fill_null(0) - pl.col('CURBAL').fill_null(0))).alias('ISTLPAID')
    ])

    # Add CAC and BRABBR
    report_df = report_df.with_columns([
        pl.col('BRANCH').map_elements(get_cac_name, return_dtype=pl.Utf8).alias('CAC'),
        pl.col('BRANCH').map_elements(get_branch_code, return_dtype=pl.Utf8).alias('BRABBR')
    ])

    # Sort by BRANCH, CAT, ACCTNO
    report_df = report_df.sort(['BRANCH', 'CAT', 'ACCTNO'])

    # Generate report
    print("Generating report...")
    with open(OUTPUT_PATH_HP_RPS, 'w') as f:
        generate_report_output(f, report_df, rdate)

    print(f"Generated: {OUTPUT_PATH_HP_RPS}")
    print("LNCCDN10 processing complete")


def generate_report_output(f, df, rdate):
    """Generate formatted output for LNCCDN10."""

    pagecnt = 0
    linecnt = 0
    totbrbal = 0
    totbrpd = 0
    totbrac = 0
    prev_branch = None
    prev_cat = None
    brbal = 0
    brpd = 0
    brac = 0

    # %MACRO PRNRPT;
    for idx, row in enumerate(df.iter_rows(named=True)):
        branch = row['BRANCH']
        cat = row['CAT']
        cat_type = row['TYPE']
        brabbr = row.get('BRHCODE', str(branch).zfill(3))

        # IF _N_=1
        if idx == 0:
            totbrbal = 0
            totbrpd = 0
            totbrac = 0

        # IF FIRST.BRANCH
        if branch != prev_branch:
            pagecnt = 0
            brbal = 0
            brpd = 0
            brac = 0
            # LINK NEWPAGE
            pagecnt += 1
            linecnt = 7
            write_page_header(f, branch, brabbr, cat_type, rdate, pagecnt)

        # IF FIRST.CAT
        if cat != prev_cat and branch == prev_branch:
            pagecnt = 0
            brbal = 0
            brpd = 0
            brac = 0
            # LINK NEWPAGE
            pagecnt += 1
            linecnt = 7
            write_page_header(f, branch, brabbr, cat_type, rdate, pagecnt)

        # Write detail line
        acctno = str(row['ACCTNO']).ljust(10)
        noteno = f"{row['NOTENO']:>6}" if row['NOTENO'] else ' ' * 6
        name = str(row.get('NAME', '')).ljust(24)[:24]
        product = f"{row['PRODUCT']:3d}" if row['PRODUCT'] else '   '
        issdte = row['ISSDTE'].strftime('%d/%m/%y') if row['ISSDTE'] else '  /  /  '
        bldate = row['BLDATE'].strftime('%d/%m/%y') if row.get('BLDATE') else '  /  /  '
        daydiff = f"{row.get('DAYDIFF', 0):5,d}" if row.get('DAYDIFF') else '     '
        balance = f"{row.get('BALANCE', 0):14,.2f}"
        istlpaid = f"{row.get('ISTLPAID', 0):14,.2f}"

        line = (f"{acctno}{noteno}  {name}  {product}  "
                f"{issdte}  {bldate}  {daydiff}  {balance}  {istlpaid}")

        f.write(format_asa_line(line.ljust(LRECL_RPS - 1)) + '\n')
        linecnt += 1

        brbal += row.get('BALANCE', 0)
        brpd += row.get('ISTLPAID', 0)
        brac += 1
        totbrbal += row.get('BALANCE', 0)
        totbrpd += row.get('ISTLPAID', 0)
        totbrac += 1

        # Check for page break
        if linecnt > 56:
            pagecnt += 1
            linecnt = 7
            write_page_header(f, branch, brabbr, cat_type, rdate, pagecnt)

        # IF LAST.CAT
        is_last_cat = (idx == len(df) - 1 or
                       df.row(idx + 1, named=True)['CAT'] != cat or
                       df.row(idx + 1, named=True)['BRANCH'] != branch)

        if is_last_cat:
            sep_line = '-' * 40 + ' ' * 40 + '-' * 40
            f.write(format_asa_line(sep_line.ljust(LRECL_RPS - 1)) + '\n')

            total_line = (f"CATEGORY TOTAL{'':14}NO OF A/C : {brac:10,d}{'':28}"
                          f"{brbal:14,.2f}  {brpd:14,.2f}")
            f.write(format_asa_line(total_line.ljust(LRECL_RPS - 1)) + '\n')

            f.write(format_asa_line(sep_line.ljust(LRECL_RPS - 1)) + '\n')
            linecnt += 3

            brbal = 0
            brpd = 0
            brac = 0

        # IF LAST.BRANCH
        is_last_branch = (idx == len(df) - 1 or
                          df.row(idx + 1, named=True)['BRANCH'] != branch)

        if is_last_branch:
            f.write(format_asa_line(' ' * (LRECL_RPS - 1)) + '\n')

            total_line = (f"BRANCH TOTAL{'':16}NO OF A/C : {totbrac:10,d}{'':28}"
                          f"{totbrbal:14,.2f}  {totbrpd:14,.2f}")
            f.write(format_asa_line(total_line.ljust(LRECL_RPS - 1)) + '\n')

            sep_line = '=' * 40 + ' ' * 40 + '=' * 40
            f.write(format_asa_line(sep_line.ljust(LRECL_RPS - 1)) + '\n')
            linecnt += 3

            totbrbal = 0
            totbrpd = 0
            totbrac = 0

        prev_branch = branch
        prev_cat = cat


def write_page_header(f, branch, brabbr, cat_type, rdate, pagecnt):
    """
    NEWPAGE: subroutine
    Write page header for LNCCDN10 report.
    """
    # PUT _PAGE_
    line1 = f"PUBLIC   BANK    BERHAD - BRANCH : {branch:3d} ({brabbr}){'':45}PAGE NO.: {pagecnt}"
    f.write(format_asa_line(line1.ljust(LRECL_RPS - 1), '1') + '\n')

    line2 = f"DETAIL OF ACCOUNTS BY BRANCH - {cat_type} AS AT {rdate}"
    f.write(format_asa_line(line2.ljust(LRECL_RPS - 1), ' ') + '\n')

    line3 = "PROGRAM-ID : LNCCDN10"
    f.write(format_asa_line(line3.ljust(LRECL_RPS - 1), ' ') + '\n')

    f.write(format_asa_line(' ' * (LRECL_RPS - 1), ' ') + '\n')

    line5 = f"{'':12}NOTE{'':36}  ISSUE  BILL  DAYS IN"
    f.write(format_asa_line(line5.ljust(LRECL_RPS - 1), ' ') + '\n')

    line6 = (f"ACCTNO{'':6}  NO  NAME{'':34}PRODUCT  DATE  DATE  ARREARS"
             f"{'':15}BALANCE  INSTALMENT PAID")
    f.write(format_asa_line(line6.ljust(LRECL_RPS - 1), ' ') + '\n')

    sep_line = '-' * 40 + ' ' * 40 + '-' * 40
    f.write(format_asa_line(sep_line.ljust(LRECL_RPS - 1), ' ') + '\n')


if __name__ == "__main__":
    # Example usage
    rdate = "22/02/24"  # Replace with actual report date
    process_lnccdn10(rdate)





*+---------------------------------------------------------------+      00010001
 |  PROGRAM  : LNCCDN10                                          |      00020001
 |  FUNCTION : DETAILS FOR BORSTAT F/I/R & (S & NOTENO=98010)    |      00030007
 |             HP ONLY                                           |      00040001
 |             (A MONTHLY REPORT)                                |      00050001
 |  MODIFY (ESMR) : 2006-1048                                    |      00051007
 +---------------------------------------------------------------+;     00060001
%INC PGM(PBBLNFMT);                                                     00070006
%INC PGM(PBBELF);                                                       00080006
                                                                        00090001
TITLE;                                                                  00100001
OPTIONS NONUMBER NODATE NOCENTER;                                       00110001
                                                                        00120001
DATA BRHDATA;                                                           00130001
   INFILE BRHFILE LRECL=80;                                             00140001
   INPUT @2 BRANCH  3.                                                  00150001
         @6 BRHCODE $3.;                                                00160001
RUN;                                                                    00170001
                                                                        00180001
DATA LOANTEM2;                                                          00190001
   FORMAT  TYPE  $23.;                                                  00200001
   SET BNM.LOANTEMP;                                                    00210001
   CENSUS9 = SUBSTR(PUT(CENSUS,8.2),7,1);                               00220001
   IF ARREAR > 4 OR BORSTAT = 'R' OR BORSTAT = 'I'                      00230001
      OR BORSTAT = 'F' OR CENSUS9 = '9' THEN DO;                        00240007
      IF (PRODUCT IN &HPD AND BORSTAT = 'F') THEN DO;                   00250001
         CAT  = 'A';                                                    00260001
         TYPE = '(DEFICIT)';                                            00270001
         OUTPUT;                                                        00280001
      END;                                                              00290001
      IF PRODUCT IN &HPD AND BORSTAT = 'I' THEN DO;                     00300001
         CAT  = 'B';                                                    00310001
         TYPE = '(IRREGULAR)';                                          00320001
         OUTPUT;                                                        00330001
      END;                                                              00340001
      IF PRODUCT IN &HPD AND BORSTAT = 'R' THEN DO;                     00350001
         CAT  = 'C';                                                    00360001
         TYPE = '(REPOSSESSED)';                                        00370001
         OUTPUT;                                                        00380001
      END;                                                              00390001
      /*                                                                00391007
      IF PRODUCT IN &HPD AND BORSTAT = 'T' THEN DO;                     00400001
         CAT  = 'D';                                                    00410001
         TYPE = '(TOTAL LOSS INSURANCE CLAMIN)';                        00420001
         OUTPUT;                                                        00430001
      END;                                                              00440001
      */                                                                00441007
   END;                                                                 00450001
   IF PRODUCT IN &HPD AND                                               00460001
      BORSTAT = 'S' AND NOTENO GE 98010 THEN DO;                        00470001
      CAT  = 'E';                                                       00480001
      TYPE = 'RESTRUCTURED';                                            00490001
      OUTPUT;                                                           00500001
   END;                                                                 00510001
RUN;                                                                    00520001
PROC SORT DATA=LOANTEM2; BY BRANCH; RUN;                                00530001
                                                                        00540001
DATA LOANTEM2;                                                          00550001
  MERGE LOANTEM2(IN=PRESENT) BRHDATA;                                   00560001
  BY BRANCH;                                                            00570001
  IF PRESENT=1 THEN OUTPUT;                                             00580001
RUN;                                                                    00590001
                                                                        00600001
*-------------------------------------*                                 00610001
* MERGER WITH HARD CODE DATA          *                                 00620001
*-------------------------------------*;                                00630001
PROC SORT DATA=LOAN.LNNOTE OUT=LOAN                                     00640001
     (KEEP=ACCTNO NOTENO ISSUEDT ORGBAL CURBAL);                        00650001
     BY ACCTNO NOTENO;                                                  00660001
RUN;                                                                    00670001
PROC SORT DATA=LOANTEM2 OUT=LOANTEM2;                                   00680001
     BY ACCTNO NOTENO;                                                  00690001
RUN;                                                                    00700001
DATA LOANTEM2;                                                          00710001
     MERGE LOANTEM2(IN=A) LOAN;                                         00720001
     BY ACCTNO NOTENO;                                                  00730001
     IF A;                                                              00740001
     ISTLPAID = (ORGBAL - CURBAL);                                      00750001
     ISSDTE = INPUT(SUBSTR(PUT(ISSUEDT,Z11.),1,8),MMDDYY8.);            00760001
     CAC = PUT(BRANCH,CACNAME.);                                        00770001
     BRABBR = PUT(BRANCH,BRCHCD.);                                      00780001
RUN;                                                                    00790001
                                                                        00800001
*-------------------------------------*                                 00810001
* REPORT FORMAT                       *                                 00820001
*-------------------------------------*;                                00830001
%MACRO PRNRPT;                                                          00840001
   IF _N_=1 THEN DO;                                                    00850001
      TOTBRBAL=0;                                                       00860001
      TOTBRPD=0;                                                        00870001
      TOTBRAC=0;                                                        00880001
   END;                                                                 00890001
                                                                        00900001
   IF FIRST.BRANCH THEN DO;                                             00910001
      PAGECNT=0;                                                        00920001
      BRBAL=0;                                                          00930001
      BRPD=0;                                                           00940001
      BRAC=0;                                                           00950001
      LINK NEWPAGE;                                                     00960001
   END;                                                                 00970001
                                                                        00980001
   IF FIRST.CAT THEN DO;                                                00990001
      PAGECNT=0;                                                        01000001
      BRBAL=0;                                                          01010001
      BRPD=0;                                                           01020001
      BRAC=0;                                                           01030001
      IF NOT FIRST.BRANCH THEN DO;                                      01040001
         LINK NEWPAGE;                                                  01050001
      END;                                                              01060001
   END;                                                                 01070001
                                                                        01080001
   PUT @1   ACCTNO              @12  NOTENO                             01090001
       @18  NAME $24.           @45  PRODUCT 3.                         01100001
       @51  ISSDTE DDMMYY8.     @60  BLDATE DDMMYY8.                    01110001
       @70  DAYDIFF COMMA5.     @80  BALANCE COMMA14.2                  01120001
       @100 ISTLPAID COMMA14.2;                                         01130001
                                                                        01140001
   LINECNT + 1;                                                         01150001
   BRBAL + BALANCE;                                                     01160001
   BRPD + ISTLPAID;                                                     01170001
   BRAC + 1;                                                            01180001
   TOTBRBAL + BALANCE;                                                  01190001
   TOTBRPD + ISTLPAID;                                                  01200001
   TOTBRAC + 1;                                                         01210001
                                                                        01220001
   IF LINECNT > 56 THEN DO;                                             01230001
      LINK NEWPAGE;                                                     01240001
   END;                                                                 01250001
                                                                        01260001
   IF LAST.CAT THEN DO;                                                 01270001
      PUT @1   '----------------------------------------'               01280001
          @41  '----------------------------------------'               01290001
          @81  '----------------------------------------'               01300001
         /@1   'CATEGORY TOTAL'        @29  'NO OF A/C : '              01310001
          @38   BRAC   COMMA10.        @80  BRBAL COMMA14.2             01320001
          @100  BRPD   COMMA14.2                                        01330001
         /@1   '----------------------------------------'               01340001
          @41  '----------------------------------------'               01350001
          @81  '----------------------------------------';              01360001
      BRBAL = 0;                                                        01370001
      BRPD = 0;                                                         01380001
      BRAC = 0;                                                         01390001
   END;                                                                 01400001
   IF LAST.BRANCH THEN DO;                                              01410001
      PUT @1   ' ';                                                     01420001
      PUT @1   'BRANCH TOTAL'          @29  'NO OF A/C : '              01430001
          @38   TOTBRAC   COMMA10.     @80  TOTBRBAL COMMA14.2          01440001
          @100  TOTBRPD   COMMA14.2                                     01450001
         /@1   '========================================'               01460001
          @41  '========================================'               01470001
          @81  '========================================';              01480001
   END;                                                                 01490001
   RETURN;                                                              01500001
                                                                        01510001
   NEWPAGE:                                                             01520001
     PUT _PAGE_;                                                        01530001
     PAGECNT+1;                                                         01540001
     LINECNT=7;                                                         01550001
     PUT @1   'PUBLIC   BANK    BERHAD - BRANCH : ' BRANCH 3.           01560002
         @40  '(' BRABBR $3. ')'                                        01570001
         @110 'PAGE NO.: ' PAGECNT                                      01580001
        /@1   'DETAIL OF ACCOUNTS BY BRANCH - '                         01590001
         @32  TYPE $23. " AS AT " "&RDATE"                              01600001
        /@1   'PROGRAM-ID : LNCCDN10'                                   01610001
        /@1   ' '                                                       01620001
        /@13  'NOTE'             @51  '  ISSUE'                         01630001
         @60  '  BILL'           @70  'DAYS IN'                         01640001
        /@1   'ACCTNO'           @13  '  NO'                            01650001
         @18  'NAME'             @43  'PRODUCT'                         01660001
         @51  '  DATE'           @60  '  DATE'                          01670001
         @70  'ARREARS'          @87  'BALANCE'                         01680001
         @99  'INSTALMENT PAID'                                         01690001
        /@1   '----------------------------------------'                01700001
         @41  '----------------------------------------'                01710001
         @81  '----------------------------------------';               01720001
   RETURN;                                                              01730001
%MEND;                                                                  01740001
                                                                        01750001
*-------------------------------------*                                 01760001
* OUTPUT FOR RPS                      *                                 01770001
*-------------------------------------*;                                01780001
PROC SORT DATA=LOANTEM2 OUT=LOANTEM2;                                   01790001
  BY BRANCH CAT ACCTNO;                                                 01800001
RUN;                                                                    01810001
                                                                        01820001
DATA _NULL_;                                                            01830001
  SET LOANTEM2 END=LAST;                                                01840001
  BY BRANCH CAT;                                                        01850001
  FILE OUTHP;                                                           01860001
  %PRNRPT;                                                              01870001
RUN;                                                                    01880001
                                                                        01890001

# !/usr/bin/env python3
"""
Program: LNCCDW10
Function: Details for written-off A/Cs for 983 & 993 HP ONLY (A monthly report)
"""

import polars as pl
from datetime import datetime
from pathlib import Path

INPUT_PATH_LOANTEMP = "BNM_LOANTEMP.parquet"
INPUT_PATH_BRANCH = "RBP2_B033_PBB_BRANCH.parquet"
INPUT_PATH_LNNOTE = "SAP_PBB_MNILN_0_LNNOTE.parquet"
INPUT_PATH_HPWOFF = "SAP_PBB_NPL_WOFF_HPWOFF.parquet"
OUTPUT_PATH_WOFFHP_RPS = "SAP_PBB_NPL_WOFFHP_RPS.txt"
LRECL_RPS = 134


def format_asa_line(line_content, carriage_control=' '):
    return f"{carriage_control}{line_content}"


def process_lnccdw10(rdate):
    print("=" * 80)
    print("LNCCDW10 - Written-Off HP Accounts Report")
    print("=" * 80)

    loantemp_df = pl.read_parquet(INPUT_PATH_LOANTEMP)
    branch_df = pl.read_parquet(INPUT_PATH_BRANCH)

    # Filter for specific products and not BORSTAT E
    filtered_df = loantemp_df.filter(
        (pl.col('PRODUCT').is_in([983, 993, 678, 679, 698, 699])) &
        (pl.col('BORSTAT') != 'E')
    )

    if len(filtered_df) == 0:
        print("No records found")
        Path(OUTPUT_PATH_WOFFHP_RPS).touch()
        return

    # Merge with branch data
    filtered_df = filtered_df.join(
        branch_df.select(['BRANCH', 'BRHCODE']),
        on='BRANCH',
        how='left'
    )

    # Load LNNOTE for model description
    lnnote_df = pl.read_parquet(INPUT_PATH_LNNOTE).select(['ACCTNO', 'NOTENO', 'MODELDES'])
    filtered_df = filtered_df.join(lnnote_df, on=['ACCTNO', 'NOTENO'], how='left')

    # Load write-off data
    hpwoff_df = pl.read_parquet(INPUT_PATH_HPWOFF).select(['ACCTNO', 'SPALLOW', 'IIS', 'CAPBAL', 'WOFFDT'])
    filtered_df = filtered_df.join(hpwoff_df, on='ACCTNO', how='left')

    # Calculate TOTWOFF
    filtered_df = filtered_df.with_columns([
        pl.when(pl.col('CAPBAL') > 0)
        .then(pl.col('CAPBAL'))
        .otherwise(pl.col('SPALLOW').fill_null(0) + pl.col('IIS').fill_null(0))
        .alias('TOTWOFF')
    ])

    # Add category based on BORSTAT
    categorized_records = []
    for row in filtered_df.iter_rows(named=True):
        borstat = row['BORSTAT']
        catgy_map = {'F': 'DEFICIT', 'I': 'IRREGULAR', 'R': 'REPO', 'T': 'TOT LOSS', 'E': 'B.STATUS=E'}
        catgy = catgy_map.get(borstat, 'NON REPO')
        categorized_records.append({**row, 'CATGY': catgy})

    report_df = pl.DataFrame(categorized_records)
    report_df = report_df.sort(['BRANCH', 'CATGY', 'BALANCE'], descending=[False, False, True])

    # Generate report
    with open(OUTPUT_PATH_WOFFHP_RPS, 'w') as f:
        generate_report_output(f, report_df, rdate)

    print(f"Generated: {OUTPUT_PATH_WOFFHP_RPS}")
    print("LNCCDW10 processing complete")


def generate_report_output(f, df, rdate):
    pagecnt = 0
    linecnt = 0
    totbrbal = totbrsa = totbriis = totbrwof = totbrac = 0
    prev_branch = prev_catgy = None
    brbal = brsa = briis = brwoff = brac = 0

    for idx, row in enumerate(df.iter_rows(named=True)):
        branch = row['BRANCH']
        catgy = row['CATGY']
        brabbr = row.get('BRHCODE', str(branch).zfill(3))

        if branch != prev_branch or catgy != prev_catgy:
            pagecnt = 1
            brbal = brsa = briis = brwoff = brac = 0
            linecnt = 6
            write_page_header(f, branch, brabbr, catgy, rdate, pagecnt)

        if linecnt > 56:
            pagecnt += 1
            linecnt = 6
            write_page_header(f, branch, brabbr, catgy, rdate, pagecnt)

        # Write detail line
        f.write(format_asa_line(
            f"{str(row['ACCTNO']):<10}  {row['NOTENO']:>6}  {str(row.get('NAME', ''))[:24]:<24}  {row['ISSDTE'].strftime('%d/%m/%y') if row['ISSDTE'] else '  /  /  '}  {row.get('DAYDIFF', 0):5d}  {row.get('BALANCE', 0):12.2f}  {row.get('WOFFDT').strftime('%d/%m/%y') if row.get('WOFFDT') else '  /  /  '}  {row.get('SPALLOW', 0):10.2f}  {row.get('IIS', 0):10.2f}  {row.get('TOTWOFF', 0):12.2f}  {row.get('LASTRAN').strftime('%d/%m/%y') if row.get('LASTRAN') else '  /  /  '}  {str(row.get('LSTTRNCD', '')):<3}  {str(row.get('MODELDES', '')):<6}".ljust(
                LRECL_RPS - 1)) + '\n')
        linecnt += 1

        brbal += row.get('BALANCE', 0)
        brsa += row.get('SPALLOW', 0)
        briis += row.get('IIS', 0)
        brwoff += row.get('TOTWOFF', 0)
        brac += 1
        totbrbal += row.get('BALANCE', 0)
        totbrsa += row.get('SPALLOW', 0)
        totbriis += row.get('IIS', 0)
        totbrwof += row.get('TOTWOFF', 0)
        totbrac += 1

        is_last_catgy = (
                    idx == len(df) - 1 or df.row(idx + 1, named=True)['CATGY'] != catgy or df.row(idx + 1, named=True)[
                'BRANCH'] != branch)
        if is_last_catgy:
            f.write(format_asa_line((' ' * 40 + '-' * 91).ljust(LRECL_RPS - 1)) + '\n')
            f.write(format_asa_line(
                f"CATEGORY TOTAL{'':14}NO OF A/C : {brac:8d}{'':18}{brbal:12.2f}  {brsa:10.2f}  {briis:10.2f}  {brwoff:12.2f}".ljust(
                    LRECL_RPS - 1)) + '\n')
            f.write(format_asa_line((' ' * 40 + '-' * 91).ljust(LRECL_RPS - 1)) + '\n')
            f.write(format_asa_line(' ' * (LRECL_RPS - 1)) + '\n')
            linecnt += 4

        is_last_branch = (idx == len(df) - 1 or df.row(idx + 1, named=True)['BRANCH'] != branch)
        if is_last_branch:
            f.write(format_asa_line(
                f"BRANCH TOTAL{'':16}NO OF A/C : {totbrac:10d}{'':8}{totbrbal:12.2f}  {totbrsa:10.2f}  {totbriis:10.2f}  {totbrwof:12.2f}".ljust(
                    LRECL_RPS - 1)) + '\n')
            f.write(format_asa_line((' ' * 40 + '-' * 91).ljust(LRECL_RPS - 1)) + '\n')
            f.write(format_asa_line(' ' * (LRECL_RPS - 1)) + '\n')
            totbrbal = totbrsa = totbriis = totbrwof = totbrac = 0

        prev_branch = branch
        prev_catgy = catgy


def write_page_header(f, branch, brabbr, catgy, rdate, pagecnt):
    f.write(format_asa_line(
        f"PROGRAM-ID : LNCCDW10 - BRANCH : {branch:3d} ({brabbr})  P U B L I C   B A N K   B E R H A D{'':29}PAGE NO.: {pagecnt}".ljust(
            LRECL_RPS - 1), '1') + '\n')
    f.write(format_asa_line(
        f"{'':39}WRITTEN OFF A/C FOR HP(983,993,678,679,698,699) {catgy:10} AS AT {rdate}".ljust(LRECL_RPS - 1),
        ' ') + '\n')
    f.write(format_asa_line(' ' * (LRECL_RPS - 1), ' ') + '\n')
    f.write(format_asa_line(
        f"{'':11}NOTE{'':27}ISSUE{'':36}WRITTEN   SPECIFIC  INT.IN     TOT.WOFF{'':15}LASTTRAN TRN  AKPK".ljust(
            LRECL_RPS - 1), ' ') + '\n')
    f.write(format_asa_line(
        f"ACCTNO     NUM   NAME{'':21}DATE  DAYS    BALANCE    -OFF DT   ALLOW(A)  SUSP.(B)   (A+B) / CAP  DATE     CDE   TAG".ljust(
            LRECL_RPS - 1), ' ') + '\n')
    f.write(format_asa_line(('-' * 134).ljust(LRECL_RPS - 1), ' ') + '\n')


if __name__ == "__main__":
    rdate = "22/02/24"
    process_lnccdw10(rdate)




*+---------------------------------------------------------------+
 |  PROGRAM  : LNCCDW10                                          |
 |  FUNCTION : DETAILS FOR WRITTEN-OFF A/CS FOR 983 & 993        |
 |             HP ONLY                                           |
 |             (A MONTHLY REPORT)                                |
 +---------------------------------------------------------------+
%INC PGM(PBBLNFMT);
%INC PGM(PBBELF);
*;
*;
TITLE;
OPTIONS NONUMBER NODATE NOCENTER;

DATA BRHDATA;
   INFILE BRHFILE LRECL=80;
   INPUT @2 BRANCH  3.
         @6 BRHCODE $3.;
RUN;

*+---------------------------------------------------------------+
 |  THIS PART IS FOR HP PRODUCT CODE 983 & 993                   |
 +---------------------------------------------------------------+;
DATA LOAN1;
  FORMAT  CATGY  $10.;
  SET BNM.LOANTEMP;
  IF PRODUCT IN (983,993,678,679,698,699);
  IF BORSTAT NE 'E';
  SELECT(BORSTAT);
     WHEN ('F') CATGY = 'DEFICIT';
     WHEN ('I') CATGY = 'IRREGULAR';
     WHEN ('R') CATGY = 'REPO';
     WHEN ('T') CATGY = 'TOT LOSS';
     WHEN ('E') CATGY = 'B.STATUS=E';
     OTHERWISE CATGY = 'NON REPO';
  END;
  * BALANCE = SUM(BALANCE, FEEDUE);
RUN;
PROC SORT DATA=LOAN1; BY BRANCH; RUN;

DATA LOAN1;
  MERGE LOAN1(IN=PRESENT) BRHDATA;
  BY BRANCH;
  IF PRESENT=1 THEN OUTPUT LOAN1;
RUN;
PROC SORT DATA=LOAN1;BY ACCTNO NOTENO; RUN;
*;
DATA LNNOTE(KEEP=ACCTNO NOTENO MODELDES);
  SET LOAN.LNNOTE;
RUN;
PROC SORT DATA=LNNOTE; BY ACCTNO NOTENO; RUN;
*;
DATA LOAN1;
  MERGE LOAN1(IN=A) LNNOTE(IN=B); BY ACCTNO NOTENO;
  IF A;
RUN;
*-------------------------------------*
* MERGER WITH HARD CODE DATA          *
*-------------------------------------*;
PROC SORT DATA=LOAN1; BY ACCTNO; RUN;
PROC SORT DATA=WOFF.HPWOFF OUT=HPWOFF; BY ACCTNO; RUN;

DATA LOAN1;
  MERGE LOAN1(IN=A) HPWOFF;
  BY ACCTNO;
  TOTWOFF = SUM(SPALLOW, IIS);
  IF CAPBAL > 0 THEN TOTWOFF = CAPBAL; /* WEF Q3-2014 REPLACE IIS/SP */
  CAC = PUT(BRANCH,CACNAME.);
  BRABBR = PUT(BRANCH,BRCHCD.);
  IF A;
RUN;

*-------------------------------------*
* REPORT FORMAT                       *
*-------------------------------------*;
%MACRO PRNRPT;
  IF _N_=1 THEN DO;
     TOTBRBAL=0;
     TOTBRSA=0;
     TOTBRIIS=0;
     TOTBRWOF=0;
     TOTBRAC=0;
  END;

  IF FIRST.BRANCH THEN DO;
     PAGECNT=0;
     BRBAL=0;
     BRSA=0;
     BRIIS=0;
     BRWOFF=0;
     BRAC=0;
     LINK NEWPAGE;
  END;

  IF FIRST.CATGY THEN DO;
     PAGECNT=0;
     BRBAL=0;
     BRSA=0;
     BRIIS=0;
     BRWOFF=0;
     BRAC=0;
     IF NOT FIRST.BRANCH THEN DO;
        LINK NEWPAGE;
     END;
  END;

  PUT  @1   ACCTNO              @12  NOTENO
       @18  NAME $24.           @43  ISSDTE DDMMYY8.
       @52  DAYDIFF  5.         @58  BALANCE 12.2
       @71  WOFFDT              @80  SPALLOW 10.2
       @91  IIS 10.2            @102 TOTWOFF 12.2
      @115  LASTRAN   DDMMYY8.  @124 LSTTRNCD $3.
      @128  MODELDES  $6.;

  LINECNT + 1;
  BRBAL + BALANCE;
  BRSA + SPALLOW;
  BRIIS + IIS;
  BRWOFF + TOTWOFF;
  BRAC + 1;
  TOTBRBAL + BALANCE;
  TOTBRSA + SPALLOW;
  TOTBRIIS + IIS;
  TOTBRWOF + TOTWOFF;
  TOTBRAC + 1;

  IF LINECNT > 56 THEN DO;
     LINK NEWPAGE;
  END;

  IF LAST.CATGY THEN DO;
     PUT @041 91*'-';
     PUT  @1   'CATEGORY TOTAL'     @29   'NO OF A/C : '
          @43   BRAC   8.           @59   BRBAL 12.2
          @82   BRSA   10.2         @93   BRIIS 10.2
          @107  BRWOFF 12.2;
     PUT @041 91*'-';
     PUT;
  END;

  IF LAST.BRANCH  THEN DO;
     PUT  @1   'BRANCH TOTAL'          @29  'NO OF A/C : '
          @41   TOTBRAC   10.          @59  TOTBRBAL 12.2
          @82   TOTBRSA   10.2         @93  TOTBRIIS 10.2
          @107  TOTBRWOF  12.2;
     PUT @041 91*'-';
     PUT;
     TOTBRBAL = 0;
     TOTBRSA = 0;
     TOTBRIIS = 0;
     TOTBRWOF = 0;
     TOTBRAC = 0;
  END;
  RETURN;

  NEWPAGE:
    PUT _PAGE_;
    PAGECNT+1;
    LINECNT=6;
    PUT @1   'PROGRAM-ID : LNCCDW10 - BRANCH : ' BRANCH  3.
        @38  '(' BRABBR $3. ')'
        @45  'P U B L I C   B A N K   B E R H A D'
        @110 'PAGE NO.: ' PAGECNT;
    PUT @040 'WRITTEN OFF A/C FOR HP(983,993,678,679,698,699) '
              CATGY   $10. " AS AT " "&RDATE";
    PUT @1   ' ';
    PUT @012 'NOTE                           ISSUE'
        @071 'WRITTEN   SPECIFIC  INT.IN     TOT.WOFF'
        @115 'LASTTRAN TRN  AKPK';
    PUT @001 'ACCTNO     NUM   NAME                     DATE'
        @052 'DAYS    BALANCE    -OFF DT   ALLOW(A)'
        @091 'SUSP.(B)   (A+B) / CAP  DATE     CDE   TAG';
    PUT @001 134*'-';
  RETURN;
%MEND;

*-------------------------------------*
* OUTPUT FOR RPS                      *
*-------------------------------------*;
PROC SORT DATA=LOAN1 OUT=LOAN2;
  BY BRANCH CATGY DESCENDING BALANCE;
RUN;

DATA _NULL_;
  SET LOAN2 END=LAST;
  BY BRANCH CATGY;
  FILE OUTWOFF;
  %PRNRPT;
RUN;

*-------------------------------------*
* DETAIL REPORT FOR NON CAC BRANCH
*-------------------------------------*;
PROC SORT DATA=LOAN1 OUT=LOAN2;
  WHERE SUBSTR(CAC,1,3) = 'NON';
  BY BRANCH CATGY DESCENDING BALANCE;

DATA _NULL_;
  SET LOAN2 END=LAST;
  BY BRANCH CATGY;
  FILE PRINT;
  %PRNRPT;
RUN;

*-------------------------------------*
* SUMMARY REPORT
*-------------------------------------*;
PROC SORT DATA=LOAN1 OUT=LOAN2;
   BY CAC;

PROC TABULATE DATA=LOAN2 MISSING;
   BY CAC;
   CLASS BRABBR CATGY;
   VAR BALANCE;
   TABLE BRABBR=' ' ALL='TOTAL',
         (CATGY=' ' ALL='TOTAL')*
         (BALANCE=' ')*
         (N='NO.OF A/C'*F=COMMA6. SUM='AMOUNT(RM)'*F=COMMA15.2)
         / BOX='BRANCH' RTS=7;
   TITLE1 'REPORT NO : LNCCDW10';
   TITLE2 'PUBLIC BANK BERHAD';
   TITLE3 'SUMMARY ON WRITTEN OFF A/C FOR HP(983,993,678,679,698,699)'
          ' AS AT' &RDATE ;
   TITLE4;
RUN;

PROC DATASETS LIB=WORK NOLIST; DELETE LOAN1 LOAN2; RUN;

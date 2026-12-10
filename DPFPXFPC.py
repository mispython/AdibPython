#!/usr/bin/env python3
"""
Program: EIFMNPLP - NPL Report Generation Job
Job: JOB02042
Purpose: Orchestrates NPL report generation in the SAME ORDER and with the
         SAME active/inactive steps as the original SAS/JCL stream.

Original SAS flow (active steps only):
    DATA REPTDATE                       (derive NOWK/RDATE/REPTYEAR/REPTMON/REPTDAY)
    /* %INC PGM(LNCCD006) */            <-- COMMENTED OUT in original
    %INC PGM(LNCCDN10)                  <-- ACTIVE   (-> HP.RPS)
    PROC DATASETS LIB=WORK KILL
    /* %INC PGM(LNCCDR10) */            <-- COMMENTED OUT in original
    %INC PGM(LNCCDQ10)                  <-- ACTIVE   (-> ARREARS.RPS)
    PROC DATASETS LIB=WORK KILL
    %INC PGM(LNCCDW10)                  <-- ACTIVE   (-> WOFFHP.RPS)
    PROC DATASETS LIB=WORK KILL

Original JCL flow:
    DELETE/CREATE IIS.RPS, SP1.RPS, SP2.RPS   (LRECL=134)
    EIFMNPP1  (NPL6 = NPL.HP.SASDATA -> IIS/SP1/SP2 RPS)
    DELETE/CREATE IIS.CAC    ; EIFMNPP2 (IIS.RPS     -> IIS.CAC)
    DELETE/CREATE SP1.CAC    ; EIFMNPP3 (SP1.RPS     -> SP1.CAC)
    DELETE/CREATE SP2.CAC    ; EIFMNPP4 (SP2.RPS     -> SP2.CAC)
    DELETE/CREATE ARREARS.CAC; EIFMNPP5 (ARREARS.RPS -> ARREARS.CAC)
    DELETE/CREATE WOFFHP.CAC ; EIFMNPP6 (WOFFHP.RPS  -> WOFFHP.CAC)
    DELETE/CREATE HP.CAC     ; EIFMNPP7 (HP.RPS      -> HP.CAC)

Notes:
  * LNCCD006 and LNCCDR10 are intentionally NOT executed (commented out in SAS).
  * LOAN.REPTDATE is NOT read.  REPTDATE = today - timedelta(days=1).
  * PREPTDTE is a Python-only helper passed to LNCCDQ10 (SAS derives it itself
    from BNM.REPTDATE).
  * None of these programs writes a SAS dataset (sas7bdat), so saspy is not needed.
"""

import sys
from datetime import datetime, date, timedelta
from pathlib import Path

# --- Active subordinate programs (matches JCL SYSIN / %INC) -----------------
import LNCCDN10
import LNCCDQ10
import LNCCDW10
import EIFMNPP1
import EIFMNPP2
import EIFMNPP3
import EIFMNPP4
import EIFMNPP5
import EIFMNPP6
import EIFMNPP7

# --- Inactive programs: commented out in original SAS -----------------------
# import LNCCD006   # /* %INC PGM(LNCCD006); ... */  -> NOT run
# import LNCCDR10   # /* %INC PGM(LNCCDR10); ... */  -> NOT run


# ============================================================================
# CONFIGURATION  (every path is its own Path(); nothing is derived from a base dir)
# ============================================================================

# RPS files (LRECL=134 in JCL)
# IIS/SP1/SP2 are DELETEd + CREATEd by this job and written by EIFMNPP1.
OUTPUT_PATH_IIS_RPS     = Path("SAP_PBB_NPL_IIS_RPS.txt")
OUTPUT_PATH_SP1_RPS     = Path("SAP_PBB_NPL_SP1_RPS.txt")
OUTPUT_PATH_SP2_RPS     = Path("SAP_PBB_NPL_SP2_RPS.txt")
# written by the LNCCD* programs
OUTPUT_PATH_ARREARS_RPS = Path("SAP_PBB_NPL_ARREARS_RPS.txt")   # LNCCDQ10
OUTPUT_PATH_WOFFHP_RPS  = Path("SAP_PBB_NPL_WOFFHP_RPS.txt")    # LNCCDW10
OUTPUT_PATH_HP_RPS      = Path("SAP_PBB_NPL_HP_RPS.txt")        # LNCCDN10

# CAC outputs (written by EIFMNPP2..7; LRECL=138 in JCL)
OUTPUT_PATH_IIS_CAC     = Path("SAP_PBB_NPL_IIS_CAC.txt")
OUTPUT_PATH_SP1_CAC     = Path("SAP_PBB_NPL_SP1_CAC.txt")
OUTPUT_PATH_SP2_CAC     = Path("SAP_PBB_NPL_SP2_CAC.txt")
OUTPUT_PATH_ARREARS_CAC = Path("SAP_PBB_NPL_ARREARS_CAC.txt")
OUTPUT_PATH_WOFFHP_CAC  = Path("SAP_PBB_NPL_WOFFHP_CAC.txt")
OUTPUT_PATH_HP_CAC      = Path("SAP_PBB_NPL_HP_CAC.txt")


# ============================================================================
# HELPER FUNCTIONS
# ============================================================================

def get_report_date_info():
    """
    Equivalent to the DATA REPTDATE step.
    LOAN.REPTDATE is replaced by: today - timedelta(days=1).
    """
    reptdate = datetime.combine(date.today() - timedelta(days=1),
                                datetime.min.time())

    day = reptdate.day

    # ---- SELECT(DAY(REPTDATE)) ------------------------------------------
    if day == 8:
        wk = '1'
    elif day == 15:
        wk = '2'
    elif day == 22:
        wk = '3'
    else:
        wk = '4'

    # ---- PREPTDTE: first day of PREVIOUS month (Python-only helper) ------
    if reptdate.month == 1:
        pmth, pyear = 12, reptdate.year - 1
    else:
        pmth, pyear = reptdate.month - 1, reptdate.year
    preptdte = datetime(pyear, pmth, 1)

    # ---- CALL SYMPUT('RDATE', PUT(REPTDATE, DDMMYY8.)) -------------------
    # DDMMYY8. => dd/mm/yy  (e.g. 08/03/24)
    rdate = f"{reptdate.day:02d}/{reptdate.month:02d}/{str(reptdate.year)[2:]}"

    return {
        'NOWK':      wk,                                  # CALL SYMPUT('NOWK')
        'RDATE':     rdate,                               # CALL SYMPUT('RDATE')
        'REPTYEAR':  f"{reptdate.year:04d}",              # CALL SYMPUT('REPTYEAR')
        'REPTMON':   f"{reptdate.month:02d}",             # CALL SYMPUT('REPTMON')
        'REPTDAY':   f"{reptdate.day:02d}",               # CALL SYMPUT('REPTDAY')
        'REPTDATE':  reptdate,
        'PREPTDTE':  preptdte,
    }


def _kill_work_like_sas():
    """
    Placeholder for 'PROC DATASETS LIB=WORK KILL NOLIST; RUN;'
    Each SAS step drops its WORK datasets before the next step.
    If your Python modules keep intermediate dataframes in module globals,
    reset them here.  Safe no-op otherwise.
    """
    return


def _jcl_delete(path):
    """JCL: EXEC PGM=IEFBR14 with DISP=(MOD,DELETE,DELETE) -> delete if exists."""
    Path(path).unlink(missing_ok=True)


def _jcl_create(path):
    """JCL: EXEC PGM=IEFBR14 with DISP=(NEW,CATLG,DELETE) -> new empty file."""
    Path(path).write_text('')


def _jcl_delete_create(*paths):
    """DELETE step followed by CREATE step for each dataset."""
    for p in paths:
        _jcl_delete(p)
    for p in paths:
        _jcl_create(p)


def _check_modules():
    """
    Print which file each program is imported from and fail early, with a clear message,
    if a copy on the Python path is an old version (wrong function signature).
    """
    import inspect
    expected = {
        LNCCDN10: ('process_lnccdn10', ['rdate', 'output_path']),
        LNCCDQ10: ('process_lnccdq10', ['rdate', 'preptdte', 'output_path']),
        LNCCDW10: ('process_lnccdw10', ['rdate', 'output_path']),
    }
    print("Program files in use:")
    for m in (LNCCDN10, LNCCDQ10, LNCCDW10, EIFMNPP1, EIFMNPP2, EIFMNPP3,
              EIFMNPP4, EIFMNPP5, EIFMNPP6, EIFMNPP7):
        print(f"  {m.__name__:<9} {m.__file__}")
    print()
    for m, (func, params) in expected.items():
        have = list(inspect.signature(getattr(m, func)).parameters)
        missing = [p for p in params if p not in have]
        if missing:
            raise RuntimeError(
                f"{m.__file__} is an OLD version: {func}{tuple(have)} has no {missing}. "
                f"Replace it with the latest {m.__name__}.py (or remove the stale copy).")


# ============================================================================
# MAIN EXECUTION
# ============================================================================

def main():
    print("\n" + "=" * 80)
    print("EIFMNPLP - NPL REPORT GENERATION JOB")
    print("JOB02042")
    print("=" * 80)
    print(f"Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print()

    try:
        _check_modules()

        # --------------------------------------------------------------
        # DATA REPTDATE  (REPTDATE = today - 1 day)
        # --------------------------------------------------------------
        print("Initializing report parameters (REPTDATE = today - 1 day)...")
        mv       = get_report_date_info()
        rdate    = mv['RDATE']
        preptdte = mv['PREPTDTE']
        print(f"Report Date : {rdate}  (REPTYEAR={mv['REPTYEAR']} "
              f"REPTMON={mv['REPTMON']} REPTDAY={mv['REPTDAY']})")
        print(f"Report Week : {mv['NOWK']}")
        print()

        # --------------------------------------------------------------
        # /* %INC PGM(LNCCD006); PROC DATASETS ... */  -> COMMENTED OUT
        # --------------------------------------------------------------
        # LNCCD006.process_lnccd006(rdate)   # DO NOT CALL

        # --------------------------------------------------------------
        # LOANS IN NPL REPORT - BY CAC  ->  HP.RPS
        # %INC PGM(LNCCDN10);  PROC DATASETS LIB=WORK KILL NOLIST;
        # --------------------------------------------------------------
        print("=" * 80)
        print("STEP: LNCCDN10 - Loans in NPL Report by CAC")
        print("=" * 80)
        LNCCDN10.process_lnccdn10(rdate, OUTPUT_PATH_HP_RPS)
        _kill_work_like_sas()
        print()

        # --------------------------------------------------------------
        # /* %INC PGM(LNCCDR10); PROC DATASETS ... */  -> COMMENTED OUT
        # --------------------------------------------------------------
        # LNCCDR10.process_lnccdr10(rdate)   # DO NOT CALL

        # --------------------------------------------------------------
        # MTHLY DETAIL LISTING FOR NPL 3 MONTHS & ABOVE FOR ALL ACCT -> ARREARS.RPS
        # %INC PGM(LNCCDQ10);  PROC DATASETS LIB=WORK KILL NOLIST;
        # --------------------------------------------------------------
        print("=" * 80)
        print("STEP: LNCCDQ10 - Monthly Detail Listing for NPL 3 Months & Above")
        print("=" * 80)
        LNCCDQ10.process_lnccdq10(rdate, preptdte, OUTPUT_PATH_ARREARS_RPS)
        _kill_work_like_sas()
        print()

        # --------------------------------------------------------------
        # MTHLY DETAIL LISTING FOR WRITTEN OFF HP 983 & 993 ACCT -> WOFFHP.RPS
        # %INC PGM(LNCCDW10);  PROC DATASETS LIB=WORK KILL NOLIST;
        # --------------------------------------------------------------
        print("=" * 80)
        print("STEP: LNCCDW10 - Monthly Detail Listing for Written Off HP")
        print("=" * 80)
        LNCCDW10.process_lnccdw10(rdate, OUTPUT_PATH_WOFFHP_RPS)
        _kill_work_like_sas()
        print()

        # /* PROC DATASETS LIB=BNM NOLIST; DELETE LOANTEMP; RUN; */ -> COMMENTED OUT

        # --------------------------------------------------------------
        # JCL: DELETE / CREATE IIS.RPS, SP1.RPS, SP2.RPS (LRECL=134)
        # JCL: EIFMNPP1 - PRINT IIS, SP1, SP2 INTO RPS TEXT FILES
        #      NPL6 = SAP.PBB.NPL.HP.SASDATA (read inside EIFMNPP1)
        # --------------------------------------------------------------
        print("=" * 80)
        print("STEP: EIFMNPP1 - Write IIS / SP1 / SP2 in RPS format")
        print("=" * 80)
        _jcl_delete_create(OUTPUT_PATH_IIS_RPS,
                           OUTPUT_PATH_SP1_RPS,
                           OUTPUT_PATH_SP2_RPS)
        EIFMNPP1.process_eifmnpp1(
            rdate          = rdate,
            output_iis_rps = OUTPUT_PATH_IIS_RPS,
            output_sp1_rps = OUTPUT_PATH_SP1_RPS,
            output_sp2_rps = OUTPUT_PATH_SP2_RPS,
        )
        print()

        # --------------------------------------------------------------
        # EIFMNPP2..EIFMNPP7: each is its own JCL block:
        #   DELETE <x>.CAC -> CREATE <x>.CAC (LRECL=138) -> run SAS step
        # (CAC911..CAC916 are temp datasets, DISP=(NEW,DELETE,DELETE),
        #  handled inside each EIFMNPPn module.)
        # --------------------------------------------------------------
        print("=" * 80)
        print("STEPS: EIFMNPP2..7 - Convert RPS to CAC format")
        print("=" * 80)

        print("  EIFMNPP2 - IIS     -> CAC")
        _jcl_delete_create(OUTPUT_PATH_IIS_CAC)
        EIFMNPP2.process_eifmnpp2(OUTPUT_PATH_IIS_RPS,     OUTPUT_PATH_IIS_CAC)

        print("  EIFMNPP3 - SP1     -> CAC")
        _jcl_delete_create(OUTPUT_PATH_SP1_CAC)
        EIFMNPP3.process_eifmnpp3(OUTPUT_PATH_SP1_RPS,     OUTPUT_PATH_SP1_CAC)

        print("  EIFMNPP4 - SP2     -> CAC")
        _jcl_delete_create(OUTPUT_PATH_SP2_CAC)
        EIFMNPP4.process_eifmnpp4(OUTPUT_PATH_SP2_RPS,     OUTPUT_PATH_SP2_CAC)

        print("  EIFMNPP5 - ARREARS -> CAC")
        _jcl_delete_create(OUTPUT_PATH_ARREARS_CAC)
        EIFMNPP5.process_eifmnpp5(OUTPUT_PATH_ARREARS_RPS, OUTPUT_PATH_ARREARS_CAC)

        print("  EIFMNPP6 - WOFFHP  -> CAC")
        _jcl_delete_create(OUTPUT_PATH_WOFFHP_CAC)
        EIFMNPP6.process_eifmnpp6(OUTPUT_PATH_WOFFHP_RPS,  OUTPUT_PATH_WOFFHP_CAC)

        print("  EIFMNPP7 - HP      -> CAC")
        _jcl_delete_create(OUTPUT_PATH_HP_CAC)
        EIFMNPP7.process_eifmnpp7(OUTPUT_PATH_HP_RPS,      OUTPUT_PATH_HP_CAC)

        print()

        # --------------------------------------------------------------
        # Done
        # --------------------------------------------------------------
        print("=" * 80)
        print("JOB COMPLETED SUCCESSFULLY")
        print("=" * 80)
        print(f"Completed at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print("Outputs: RPS (LRECL=134) + CAC (LRECL=138) files as per JCL.")

    except Exception as e:
        print("\n" + "=" * 80)
        print("JOB FAILED")
        print("=" * 80)
        print(f"Error: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)          # mirrors JCL step ABEND


if __name__ == "__main__":
    main()

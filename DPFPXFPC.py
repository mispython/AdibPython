
================================================================================
EIFMNPLP - NPL REPORT GENERATION JOB
JOB02042
================================================================================
Started at: 2026-12-10 09:58:09

Initializing report parameters (REPTDATE = today - 1 day)...
Report Date : 09/12/26  (REPTYEAR=2026 REPTMON=12 REPTDAY=09)
Report Week : 4

================================================================================
STEP: LNCCDN10 - Loans in NPL Report by CAC
================================================================================
================================================================================
LNCCDN10 - HP F/I/R/T & Restructured Report
================================================================================
  reading loantemp.sas7bdat ...
  loantemp.sas7bdat: 663,747 rows x 11 cols in 6s
  reading enrh_ln_note.sas7bdat in chunks of 2,000,000 ...
  LNNOTE chunk 1: 2,000,000 rows read, 0 kept so far
  LNNOTE chunk 2: 4,000,000 rows read, 0 kept so far
  LNNOTE chunk 3: 6,000,000 rows read, 0 kept so far
  LNNOTE chunk 4: 8,000,000 rows read, 0 kept so far
  LNNOTE chunk 5: 8,149,154 rows read, 0 kept so far
  LNNOTE: 5 chunk(s), 8,149,154 rows read, 0 kept
Generated: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIFMNPLP/SAP_PBB_NPL_HP_RPS.txt
LNCCDN10 processing complete

================================================================================
STEP: LNCCDQ10 - Monthly Detail Listing for NPL 3 Months & Above
================================================================================
================================================================================
LNCCDQ10 - NPL Accounts (3+ months) Report
================================================================================
  reading loantemp.sas7bdat ...
  loantemp.sas7bdat: 663,747 rows x 18 cols in 7s
Generated: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIFMNPLP/SAP_PBB_NPL_ARREARS_RPS.txt
LNCCDQ10 processing complete

================================================================================
STEP: LNCCDW10 - Monthly Detail Listing for Written Off HP
================================================================================

================================================================================
JOB FAILED
================================================================================
Error: process_lnccdw10() takes 1 positional argument but 2 were given
Traceback (most recent call last):
  File "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIFMNPLP.py", line 219, in main
    LNCCDW10.process_lnccdw10(rdate, OUTPUT_PATH_WOFFHP_RPS)
TypeError: process_lnccdw10() takes 1 positional argument but 2 were given

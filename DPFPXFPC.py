================================================================================
EIFMNPLP - NPL REPORT GENERATION JOB
JOB02042
================================================================================
Started at: 2026-12-10 10:27:10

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
  loantemp.sas7bdat: 663,747 rows x 11 cols in 8s
  reading enrh_ln_note.sas7bdat in chunks of 2,000,000 ...
  ENTITY_CD values in chunk 1 (value, rows): [('', 1999955), ('PIBB', 45)]
  key dtypes  LNNOTE: {'ACCTNO': 'Float64', 'NOTENO': 'Float64'}  report: {'ACCTNO': 'Float64', 'NOTENO': 'Float64'}
  sample keys LNNOTE: [(2000000125.0, 20010.0), (2000000319.0, 10.0), (2000000707.0, 10.0)]  report: [(8905363347.0, 90010.0), (8865210411.0, 90010.0), (8913831623.0, 90010.0)]
  LNNOTE chunk 1: 2,000,000 rows read, 1,999,955 after entity filter, 0 matched so far
  LNNOTE chunk 2: 4,000,000 rows read, 3,434,704 after entity filter, 0 matched so far
  LNNOTE chunk 3: 6,000,000 rows read, 5,434,701 after entity filter, 0 matched so far
  LNNOTE chunk 4: 8,000,000 rows read, 6,327,409 after entity filter, 0 matched so far
  LNNOTE chunk 5: 8,149,154 rows read, 6,327,413 after entity filter, 0 matched so far
  LNNOTE: 5 chunk(s), 8,149,154 rows read, 6,327,413 after entity filter, 0 matched to the report accounts
  WARNING: NO LNNOTE rows matched the report accounts - LNNOTE fields will be blank. Check the ENTITY_CD values / key dtypes printed above.
Generated: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIFMNPLP/SAP_PBB_NPL_HP_RPS.txt
LNCCDN10 processing complete

================================================================================
STEP: LNCCDQ10 - Monthly Detail Listing for NPL 3 Months & Above
================================================================================
================================================================================
LNCCDQ10 - NPL Accounts (3+ months) Report
================================================================================
  reading loantemp.sas7bdat ...
  loantemp.sas7bdat: 663,747 rows x 18 cols in 12s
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

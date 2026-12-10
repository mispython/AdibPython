
================================================================================
EIFMNPLP - NPL REPORT GENERATION JOB
JOB02042
================================================================================
Started at: 2026-12-10 11:09:26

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
  loantemp.sas7bdat: 663,747 rows x 11 cols in 31s
  reading enrh_ln_note.sas7bdat in chunks of 2,000,000 ...
  report side: 847 distinct ['ACCTNO', 'NOTENO'], ACCTNO range 8700035104.0 - 8989005033.0
  key dtypes  LNNOTE: {'ACCTNO': 'Float64', 'NOTENO': 'Float64'}  report: {'ACCTNO': 'Float64', 'NOTENO': 'Float64'}
  sample keys LNNOTE: [(2000000125.0, 20010.0), (2000000319.0, 10.0), (2000000707.0, 10.0)]  report: [(8910419546.0, 90010.0), (8906016022.0, 90010.0), (8765654509.0, 99010.0)]
  LNNOTE chunk 1: 2,000,000 rows read (ACCTNO 2000000125.0 - 2500115523.0), 0 match report accounts, 0 kept
  LNNOTE chunk 2: 4,000,000 rows read (ACCTNO 2500115523.0 - 8158929016.0), 0 match report accounts, 0 kept
  LNNOTE chunk 3: 6,000,000 rows read (ACCTNO 8158929333.0 - 8511954115.0), 0 match report accounts, 0 kept
  LNNOTE chunk 4: 8,000,000 rows read (ACCTNO 8511954406.0 - 8968319833.0), 844 match report accounts, 0 kept
  LNNOTE chunk 5: 8,149,154 rows read (ACCTNO 8968320409.0 - 8996997128.0), 847 match report accounts, 0 kept
  LNNOTE: 5 chunk(s), 8,149,154 rows read, 1,821,741 are ENTITY_CD='PIBB'
  LNNOTE rows matching the report accounts BEFORE the entity filter: 847 {'PIBB': 847}
  LNNOTE rows kept AFTER ENTITY_CD != 'PIBB': 0
  WARNING: every LNNOTE row for the report accounts has ENTITY_CD='PIBB', so the filter removed them all - LNNOTE fields will be blank.
Generated: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIFMNPLP/SAP_PBB_NPL_HP_RPS.txt
LNCCDN10 processing complete

================================================================================
STEP: LNCCDQ10 - Monthly Detail Listing for NPL 3 Months & Above
================================================================================
================================================================================
LNCCDQ10 - NPL Accounts (3+ months) Report
================================================================================
  reading loantemp.sas7bdat ...
  loantemp.sas7bdat: 663,747 rows x 18 cols in 21s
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

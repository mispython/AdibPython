================================================================================
EIFMNPLP - NPL REPORT GENERATION JOB
JOB02042
================================================================================
Started at: 2026-12-10 14:08:55

Program files in use:
  LNCCDN10  /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/LNCCDN10.py
  LNCCDQ10  /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/LNCCDQ10.py
  LNCCDW10  /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/LNCCDW10.py
  EIFMNPP1  /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIFMNPP1.py
  EIFMNPP2  /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIFMNPP2.py
  EIFMNPP3  /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIFMNPP3.py
  EIFMNPP4  /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIFMNPP4.py
  EIFMNPP5  /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIFMNPP5.py
  EIFMNPP6  /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIFMNPP6.py
  EIFMNPP7  /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIFMNPP7.py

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
  loantemp.sas7bdat: 2,114,542 rows x 11 cols in 54s
  reading enrh_ln_note.sas7bdat in chunks of 2,000,000 ...
  report side: 2,931 distinct ['ACCTNO', 'NOTENO'], ACCTNO range 2082604427.0 - 8699983815.0
  key dtypes  LNNOTE: {'ACCTNO': 'Float64', 'NOTENO': 'Float64'}  report: {'ACCTNO': 'Float64', 'NOTENO': 'Float64'}
  sample keys LNNOTE: [(2000000125.0, 20010.0), (2000000319.0, 10.0), (2000000707.0, 10.0)]  report: [(8015540032.0, 90010.0), (8063245831.0, 90010.0), (8637700717.0, 90010.0)]
  LNNOTE chunk 1: 2,000,000 rows read (ACCTNO 2000000125.0 - 2500115523.0), 1 match report accounts, 1 kept
  LNNOTE chunk 2: 4,000,000 rows read (ACCTNO 2500115523.0 - 8158929016.0), 1,561 match report accounts, 1,561 kept
  LNNOTE chunk 3: 6,000,000 rows read (ACCTNO 8158929333.0 - 8511954115.0), 2,062 match report accounts, 2,062 kept
  LNNOTE chunk 4: 8,000,000 rows read (ACCTNO 8511954406.0 - 8968319833.0), 2,931 match report accounts, 2,931 kept
  LNNOTE chunk 5: 8,149,154 rows read (ACCTNO 8968320409.0 - 8996997128.0), 2,931 match report accounts, 2,931 kept
  LNNOTE: 5 chunk(s), 8,149,154 rows read, 1,821,741 are ENTITY_CD='PIBB'
  LNNOTE rows matching the report accounts BEFORE the entity filter: 2,931 {'': 2931}
  LNNOTE rows kept AFTER ENTITY_CD != 'PIBB': 2,931
Generated: SAP_PBB_NPL_HP_RPS.txt
LNCCDN10 processing complete

================================================================================
STEP: LNCCDQ10 - Monthly Detail Listing for NPL 3 Months & Above
================================================================================
================================================================================
LNCCDQ10 - NPL Accounts (3+ months) Report
================================================================================
  reading loantemp.sas7bdat ...
  loantemp.sas7bdat: 2,114,542 rows x 17 cols in 41s
Generated: SAP_PBB_NPL_ARREARS_RPS.txt
LNCCDQ10 processing complete

================================================================================
STEP: LNCCDW10 - Monthly Detail Listing for Written Off HP
================================================================================
================================================================================
LNCCDW10 - Written Off HP Report
================================================================================
  reading loantemp.sas7bdat ...
  loantemp.sas7bdat: 2,114,542 rows x 11 cols in 30s
  reading enrh_ln_note.sas7bdat in chunks of 2,000,000 ...
  report side: 73,947 distinct ['ACCTNO', 'NOTENO'], ACCTNO range 2000038720.0 - 8699993032.0
  key dtypes  LNNOTE: {'ACCTNO': 'Float64', 'NOTENO': 'Float64'}  report: {'ACCTNO': 'Float64', 'NOTENO': 'Float64'}
  sample keys LNNOTE: [(2000000125.0, 20010.0), (2000000319.0, 10.0), (2000000707.0, 10.0)]  report: [(8289373736.0, 90010.0), (8305136002.0, 90010.0), (8454683021.0, 90010.0)]
  LNNOTE chunk 1: 2,000,000 rows read (ACCTNO 2000000125.0 - 2500115523.0), 293 match report accounts, 293 kept
  LNNOTE chunk 2: 4,000,000 rows read (ACCTNO 2500115523.0 - 8158929016.0), 22,679 match report accounts, 22,679 kept
  LNNOTE chunk 3: 6,000,000 rows read (ACCTNO 8158929333.0 - 8511954115.0), 66,865 match report accounts, 66,865 kept
  LNNOTE chunk 4: 8,000,000 rows read (ACCTNO 8511954406.0 - 8968319833.0), 73,947 match report accounts, 73,947 kept
  LNNOTE chunk 5: 8,149,154 rows read (ACCTNO 8968320409.0 - 8996997128.0), 73,947 match report accounts, 73,947 kept
  LNNOTE: 5 chunk(s), 8,149,154 rows read, 1,821,741 are ENTITY_CD='PIBB'
  LNNOTE rows matching the report accounts BEFORE the entity filter: 73,947 {'': 73947}
  LNNOTE rows kept AFTER ENTITY_CD != 'PIBB': 73,947
  reading wofftot.sas7bdat ...
  wofftot.sas7bdat: 41,245 rows x 6 cols in 0s
Generated: SAP_PBB_NPL_WOFFHP_RPS.txt
Generated: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIFMNPLP/LNICDW10_NONCAC.txt
Generated: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIFMNPLP/LNICDW10_SUMMARY.txt
LNCCDW10 processing complete

================================================================================
STEP: EIFMNPP1 - Write IIS / SP1 / SP2 in RPS format
================================================================================
================================================================================
EIFMNPP1 - Generating IIS, SP1, SP2 Reports (HP)
================================================================================
Generated: SAP_PBB_NPL_IIS_RPS.txt
Generated: SAP_PBB_NPL_SP1_RPS.txt
Generated: SAP_PBB_NPL_SP2_RPS.txt
EIFMNPP1 processing complete

================================================================================
STEPS: EIFMNPP2..7 - Convert RPS to CAC format
================================================================================
  EIFMNPP2 - IIS     -> CAC
================================================================================
EIFMNPP2 - Converting IIS RPS to CAC Format
================================================================================
Generated: SAP_PBB_NPL_IIS_CAC.txt
EIFMNPP2 processing complete
  EIFMNPP3 - SP1     -> CAC
================================================================================
EIFMNPP3 - Converting SP1 RPS to CAC Format
================================================================================
Generated: SAP_PBB_NPL_SP1_CAC.txt
EIFMNPP3 processing complete
  EIFMNPP4 - SP2     -> CAC
================================================================================
EIFMNPP4 - Converting SP2 RPS to CAC Format
================================================================================
Generated: SAP_PBB_NPL_SP2_CAC.txt
EIFMNPP4 processing complete
  EIFMNPP5 - ARREARS -> CAC
================================================================================
EIFMNPP5 - Converting ARREARS RPS to CAC Format
================================================================================
Generated: SAP_PBB_NPL_ARREARS_CAC.txt
EIFMNPP5 processing complete
  EIFMNPP6 - WOFFHP  -> CAC
================================================================================
EIFMNPP6 - Converting WOFFHP RPS to CAC Format
================================================================================
Generated: SAP_PBB_NPL_WOFFHP_CAC.txt
EIFMNPP6 processing complete
  EIFMNPP7 - HP      -> CAC
================================================================================
EIFMNPP7 - Converting HP RPS to CAC Format
================================================================================
Generated: SAP_PBB_NPL_HP_CAC.txt
EIFMNPP7 processing complete

================================================================================
JOB COMPLETED SUCCESSFULLY
================================================================================
Completed at: 2026-12-10 14:59:37
Outputs: RPS (LRECL=134) + CAC (LRECL=138) files as per JCL.

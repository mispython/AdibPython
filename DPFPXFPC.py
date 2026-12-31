================================================================================
LNCCDW10 - Written Off HP Report
================================================================================
  reading loantemp.sas7bdat ...
  NOTE: columns not in loantemp.sas7bdat: ['WOFFDT', 'SPALLOW', 'IIS', 'CAPBAL']
  loantemp.sas7bdat: 2,114,542 rows x 11 cols in 7s
  reading enrh_ln_note.sas7bdat in chunks of 2,000,000 ...
  report side: 73,947 distinct ['ACCTNO', 'NOTENO'], ACCTNO range 2000038720.0 - 8699993032.0
  key dtypes  LNNOTE: {'ACCTNO': 'Float64', 'NOTENO': 'Float64'}  report: {'ACCTNO': 'Float64', 'NOTENO': 'Float64'}
  sample keys LNNOTE: [(2000000125.0, 20010.0), (2000000319.0, 10.0), (2000000707.0, 10.0)]  report: [(8273589310.0, 90010.0), (8215570812.0, 98010.0), (8197556219.0, 90010.0)]
  LNNOTE chunk 1: 2,000,000 rows read (ACCTNO 2000000125.0 - 2500115523.0), 293 match report accounts, 293 kept [62s]
  LNNOTE chunk 2: 4,000,000 rows read (ACCTNO 2500115523.0 - 8158929016.0), 22,679 match report accounts, 22,679 kept [99s]
  LNNOTE chunk 3: 6,000,000 rows read (ACCTNO 8158929333.0 - 8511954115.0), 66,865 match report accounts, 66,865 kept [146s]
  LNNOTE chunk 4: 8,000,000 rows read (ACCTNO 8511954406.0 - 8968319833.0), 73,947 match report accounts, 73,947 kept [247s]
  LNNOTE chunk 5: 8,149,154 rows read (ACCTNO 8968320409.0 - 8996997128.0), 73,947 match report accounts, 73,947 kept [333s]
  LNNOTE: 5 chunk(s), 8,149,154 rows read in 333s, 1,821,741 are ENTITY_CD='PIBB'
  LNNOTE rows matching the report accounts BEFORE the entity filter: 73,947 {'': 73947}
  LNNOTE rows kept AFTER ENTITY_CD != 'PIBB': 73,947
  reading wofftot.sas7bdat ...
  wofftot.sas7bdat: 41,245 rows x 6 cols in 0s
Generated: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIFMNPLP/NPL_WOFFHP_RPS.txt
Generated: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIFMNPLP/LNICDW10_NONCAC.txt
Generated: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIFMNPLP/LNICDW10_SUMMARY.txt
LNCCDW10 processing complete

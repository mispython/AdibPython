Reading DATEFILE: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIDLOAN/DATEFILE
Islamic Daily Loan Movement - 16/11/2026
  EXTDATE  : 11162026255
  REPTDATE : 2026-11-16  (num: 261116)
  PREVDATE : 2026-11-15
  DLETDATE : 2026-11-13
  REPTMON  : 11
  REPTDAY  : 16
  LNDLY_PREVYEAR : /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIDLOAN/lndly15.sas7bdat
Using SAS Config named: default
SAS Connection established. Subprocess id is 3784306

SAS libref probe OK for /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIDLOAN
Filtering LNNOTE in SAS: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/a_lnnote/enrh_ln_note_d16.sas7bdat
  SAS step finished in 0:02:08.198746
  Ingesting lndly16.sas7bdat: 1,815,561 rows; branch col = BRANCH
    chunk 1: read 1,815,561 / 1,815,561; kept 1,815,561
  Finished loan_raw: 1,815,561 rows kept of 1,815,561 read
Reading previous day (SAS7BDAT): /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIDLOAN/lndly15.sas7bdat
  Ingesting lndly15.sas7bdat: 1,744,761 rows; branch col = BRANCH
    chunk 1: read 1,744,761 / 1,744,761; kept 1,744,761
  Finished prev_loan: 1,744,761 rows kept of 1,744,761 read
  Using previous-day source: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIDLOAN/lndly15.sas7bdat
Reading LKP_BRANCH: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIDLOAN/LKP_BRANCH
  Loaded 376 branch records
  Wrote /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIDLOAN/mloan_16-11-2026.sas7bdat (336 rows)
  Wrote /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIDLOAN/mcred_16-11-2026.sas7bdat (0 rows)
  Wrote /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIDLOAN/mhp_16-11-2026.sas7bdat (296 rows)
  Wrote /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIDLOAN/dmloan_16-11-2026.sas7bdat (3,384 rows)
  Wrote /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIDLOAN/dmcred_16-11-2026.sas7bdat (0 rows)
  Wrote /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIDLOAN/dmhp_16-11-2026.sas7bdat (11 rows)

Islamic Daily Loan Movement Report Complete
Date: 16/11/2026

Previous-day source used: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIDLOAN/lndly15.sas7bdat

Branch Summaries:
  1. MLOAN - Term Loan Outstanding by Branch
  2. MCRED - Revolving Credit Outstanding by Branch
  3. MHP   - HP Outstanding by Branch

Customer Movements (>= RM 500K):
  - Term Loans       : 3384 accounts
  - Revolving Credit : 0 accounts
  - HP Loans         : 11 accounts

Output Files (SAS7BDAT):
  - mloan_16-11-2026.sas7bdat
  - mcred_16-11-2026.sas7bdat
  - mhp_16-11-2026.sas7bdat
  - dmloan_16-11-2026.sas7bdat   (emitted only if previous-day source present)
  - dmcred_16-11-2026.sas7bdat   (emitted only if previous-day source present)
  - dmhp_16-11-2026.sas7bdat     (emitted only if previous-day source present)
  - lndly16.sas7bdat

Testing mode: OFF (MAX_ROWS = n/a)

SAS Connection terminated. Subprocess id was 3784306
Completed: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIDLOAN

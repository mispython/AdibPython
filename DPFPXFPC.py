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
SAS Connection established. Subprocess id is 3618870

SAS libref probe OK for /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIDLOAN
Reading LNNOTE (chunked): /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/a_lnnote/enrh_ln_note_d16.sas7bdat
  Ingesting enrh_ln_note_d16.sas7bdat: 8,125,473 rows; branch col = PENDBRH
    chunk 1: read 500,000 / 8,125,473; kept 27
    chunk 2: read 1,000,000 / 8,125,473; kept 41
    chunk 3: read 1,500,000 / 8,125,473; kept 45
    chunk 4: read 2,000,000 / 8,125,473; kept 45
    chunk 5: read 2,500,000 / 8,125,473; kept 491,679
    chunk 6: read 3,000,000 / 8,125,473; kept 563,913
    chunk 7: read 3,500,000 / 8,125,473; kept 563,995
    chunk 8: read 4,000,000 / 8,125,473; kept 563,997
    chunk 9: read 4,500,000 / 8,125,473; kept 563,997
    chunk 10: read 5,000,000 / 8,125,473; kept 563,998
    chunk 11: read 5,500,000 / 8,125,473; kept 563,999
    chunk 12: read 6,000,000 / 8,125,473; kept 564,000
    chunk 13: read 6,500,000 / 8,125,473; kept 564,000
100% ▕██████████████████████████████████████▏ (00:00:02.31 elapsed)     
    chunk 14: read 7,000,000 / 8,125,473; kept 690,110
    chunk 15: read 7,500,000 / 8,125,473; kept 1,190,105
    chunk 16: read 8,000,000 / 8,125,473; kept 1,690,092
    chunk 17: read 8,125,473 / 8,125,473; kept 1,815,561
  Finished loan_raw: 1,815,561 rows kept of 8,125,473 read (ENTITY_CD = 'PIBB')
  Wrote /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIDLOAN/lndly16.sas7bdat (1,815,561 rows)
Reading previous day (SAS7BDAT): /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIDLOAN/lndly15.sas7bdat
  Ingesting lndly15.sas7bdat: 1,744,761 rows; branch col = BRANCH
    chunk 1: read 500,000 / 1,744,761; kept 500,000
    chunk 2: read 1,000,000 / 1,744,761; kept 1,000,000
    chunk 3: read 1,500,000 / 1,744,761; kept 1,500,000
    chunk 4: read 1,744,761 / 1,744,761; kept 1,744,761
  Finished prev_loan: 1,744,761 rows kept of 1,744,761 read
  Using previous-day source: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIDLOAN/lndly15.sas7bdat
100% ▕██████████████████████████████████████▏ (00:00:03.80 elapsed)     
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

SAS Connection terminated. Subprocess id was 3618870
Completed: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIDLOAN

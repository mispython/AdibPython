SAS Connection established. Subprocess id is 512881

============================================================
ISLAMIC GL PROCESSING STARTED (EIIDNLGL)
============================================================
Processing date: 2026-12-10
Assigning STORE libref -> /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIIDNLGL
Input file: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIIDNLGL/IDAILY_NLF_20261210

Reading GL text file...
Read 24 rows
GL Date from file: 10/12/26
REPT Date:         10/12/26

============================================================
Processing Islamic P1
============================================================

Processing P1...
Processed 3 aggregated items for P1
✓ Written to STORE.glrmp120261210  (1 rows)
Skipping STORE.glfxp120261210: empty dataset
✓ Written to STORE.glutrmp120261210  (2 rows)
Skipping STORE.glutfxp120261210: empty dataset

============================================================
Processing Islamic P2
============================================================

Processing P2...
Processed 3 aggregated items for P2
✓ Written to STORE.glrmp220261210  (1 rows)
Skipping STORE.glfxp220261210: empty dataset
✓ Written to STORE.glutrmp220261210  (2 rows)
Skipping STORE.glutfxp220261210: empty dataset

4 .sas7bdat file(s) in /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIIDNLGL:
  • glrmp120261210.sas7bdat  (131,072 bytes)
  • glrmp220261210.sas7bdat  (131,072 bytes)
  • glutrmp120261210.sas7bdat  (131,072 bytes)
  • glutrmp220261210.sas7bdat  (131,072 bytes)

============================================================
ISLAMIC PROCESSING COMPLETE!
============================================================
SAS Connection terminated. Subprocess id was 512881

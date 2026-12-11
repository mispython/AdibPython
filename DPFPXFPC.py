SAS Connection established. Subprocess id is 502804

============================================================
GL FILE PROCESSING STARTED
============================================================
Processing date: 2026-12-10
Assigning STORE libref -> /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDNLGL/
33   ods listing close;ods html5 (id=saspy_internal) file=stdout options(bitmap_mode='inline') device=svg style=HTMLBlue; ods
33 ! graphics on / outputfmt=png;
NOTE: Writing HTML5(SASPY_INTERNAL) Body file: STDOUT
34   
35   proc sql noprint;
35 !                   select path from sashelp.vlibnam where libname='STORE'; quit;
NOTE: PROCEDURE SQL used (Total process time):
      real time           0.00 seconds
      cpu time            0.00 seconds
      
36   
37   ods html5 (id=saspy_internal) close;ods listing;
Input file: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDNLGL/DAILY_NLF_20261210

Reading GL text file...
Read 72 rows

============================================================
Processing P1
============================================================

Processing P1...
Processed 11 aggregated items for P1
✓ Written to STORE.glrmp120261210  (2 rows)
✓ Written to STORE.glfxp120261210  (1 rows)
✓ Written to STORE.glrmfxp120261210  (2 rows)
✓ Written to STORE.glutrmp120261210  (3 rows)
✓ Written to STORE.glutfxp120261210  (3 rows)

============================================================
Processing P2
============================================================

Processing P2...
Processed 11 aggregated items for P2
✓ Written to STORE.glrmp220261210  (2 rows)
✓ Written to STORE.glfxp220261210  (1 rows)
✓ Written to STORE.glrmfxp220261210  (2 rows)
✓ Written to STORE.glutrmp220261210  (3 rows)
✓ Written to STORE.glutfxp220261210  (3 rows)
/sas/python/virt_edw_dev/lib64/python3.9/site-packages/saspy/sasiostdio.py:1118: UserWarning: Noticed 'ERROR:' in LOG, you ought to take a look and see if there was a problem
  warnings.warn("Noticed 'ERROR:' in LOG, you ought to take a look and see if there was a problem")

Datasets in STORE (as SAS sees them):

699  ods listing close;ods html5 (id=saspy_internal) file=stdout options(bitmap_mode='inline') device=svg style=HTMLBlue; ods
699! graphics on / outputfmt=png;
NOTE: Writing HTML5(SASPY_INTERNAL) Body file: STDOUT
700  
701  proc sql noprint;
701!                   select memname, path from dictionary.tables where libname='STORE' and memname like 'GL%'; quit;
ERROR: The following columns were not found in the contributing tables: path.
NOTE: PROC SQL set option NOEXEC and will continue to check the syntax of statements.
NOTE: The SAS System stopped processing this step because of errors.
NOTE: PROCEDURE SQL used (Total process time):
      real time           0.00 seconds
      cpu time            0.00 seconds
      
702  
703  ods html5 (id=saspy_internal) close;ods listing;


10 .sas7bdat file(s) in /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDNLGL/:
  • glfxp120261210.sas7bdat  (131,072 bytes)
  • glfxp220261210.sas7bdat  (131,072 bytes)
  • glrmfxp120261210.sas7bdat  (131,072 bytes)
  • glrmfxp220261210.sas7bdat  (131,072 bytes)
  • glrmp120261210.sas7bdat  (131,072 bytes)
  • glrmp220261210.sas7bdat  (131,072 bytes)
  • glutfxp120261210.sas7bdat  (131,072 bytes)
  • glutfxp220261210.sas7bdat  (131,072 bytes)
  • glutrmp120261210.sas7bdat  (131,072 bytes)
  • glutrmp220261210.sas7bdat  (131,072 bytes)

============================================================
PROCESSING COMPLETE!
============================================================
SAS Connection terminated. Subprocess id was 502804

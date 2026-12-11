SAS Connection established. Subprocess id is 501478

============================================================
GL FILE PROCESSING STARTED
============================================================
Processing date: 2026-12-10

21   ods listing close;ods html5 (id=saspy_internal) file=stdout options(bitmap_mode='inline') device=svg style=HTMLBlue; ods
21 ! graphics on / outputfmt=png;
NOTE: Writing HTML5(SASPY_INTERNAL) Body file: STDOUT
22   
23   proc sql noprint;
23 !                   select libname from sashelp.vlibnam where libname='STORE'; quit;
NOTE: No rows were selected.
NOTE: PROCEDURE SQL used (Total process time):
      real time           0.00 seconds
      cpu time            0.00 seconds
      
24   
25   ods html5 (id=saspy_internal) close;ods listing;


ERROR: 'NoneType' object has no attribute 'upper'
Traceback (most recent call last):
  File "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIBDNLGL.py", line 289, in <module>
    main()
  File "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIBDNLGL.py", line 242, in main
    ensure_store_libref(sas, STORE_DIR)
  File "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIBDNLGL.py", line 174, in ensure_store_libref
    if "STORE" not in log.upper():
AttributeError: 'NoneType' object has no attribute 'upper'
SAS Connection terminated. Subprocess id was 501478

✓ PBBLNFMT module loaded successfully
============================================================
EIBMTLCR - Top Depositors Report
============================================================
  Detected latest source month: 11 (year 2026)

Report Date: 30/11/2026
Report Month: 11

Loading exclusion lists...
  Loaded CIS exclusions: 99 records
  Loaded EQU exclusions: 62 records
Exclusions: CIS=99, EQU=62

========================================
Processing M&I...
========================================
  Reading CMM: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBMTLCR/cmm11.sas7bdat
  CMM loaded: 8968532 records, 26 columns
  Reading VOSTRO: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBMTLCR/vostro.sas7bdat
  VOSTRO loaded: 26 records, 6 columns
  CISINFO loaded: 9771249 records
  VOSTRO after CISINFO merge: 26 records
  Combined CMM+VOSTRO: 8968558 records, 26 columns
  COF_MNI_DEPOSITOR_LIST loaded: 2558 records
  COF_IDNO for NEWIC merge: 1236 records
  After NEWIC merge: 8968558 records
  First match: 6477 matched, 8962081 unmatched
  Second match: 916 matched, 8961165 unmatched
  Assigned new DEPIDs: 8961165 records
  Total M&I records: 8968558
  M&I records after product filter: 8968558
  M&I summary: 4341087 groups
M&I Summary: 4341087 groups
M&I Detail: 8968558 records

========================================
Processing Equity...
========================================
  Reading EQU: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBMTLCR/equ11.sas7bdat
  EQU loaded: 6455 records, 21 columns
  EQU after CUSTNO filter: 6283 records
  COF_EQU_DEPOSITOR_LIST loaded: 2750 records
  COF_EQU for merge: 2749 records
  EQU match: 4869 matched, 1414 unmatched
  Assigned new EQU DEPIDs: 1414 records
  Total EQU records: 6283
  EQU records after product filter: 4723
  EQU summary: 655 groups
Equity Summary: 655 groups
Equity Detail: 4723 records

========================================
Consolidating...
========================================
  TOT2 summary: 4341678 groups
  Product summary: 4341654 groups
Consolidated Detail: 4341686 records
TOT2 Summary: 4341678 groups
Product Summary: 4341654 groups

========================================
Generating reports...
========================================
  Generated 50 Individual records
  Generated 50 Corporate records
  Generated Top 100: 100 records
Traceback (most recent call last):
  File "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIBMTLCR.py", line 1236, in <module>
    main()
  File "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIBMTLCR.py", line 1200, in main
    maturity_lines = generate_maturity_report(prod_top, mni_detail, equ_detail, rep_vars)
  File "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIBMTLCR.py", line 1078, in generate_maturity_report
    mat = compute_maturity_buckets(top100, mni_detail, equ_detail)
  File "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIBMTLCR.py", line 992, in compute_maturity_buckets
    src = pl.concat(pieces, how='vertical_relaxed')
  File "/sas/python/virt_edw_dev/lib64/python3.9/site-packages/polars/functions/eager.py", line 236, in concat
    out = wrap_ldf(
  File "/sas/python/virt_edw_dev/lib64/python3.9/site-packages/polars/_utils/deprecation.py", line 97, in wrapper
    return function(*args, **kwargs)
  File "/sas/python/virt_edw_dev/lib64/python3.9/site-packages/polars/lazyframe/opt_flags.py", line 328, in wrapper
    return function(*args, **kwargs)
  File "/sas/python/virt_edw_dev/lib64/python3.9/site-packages/polars/lazyframe/frame.py", line 2429, in collect
    return wrap_df(ldf.collect(engine, callback))
polars.exceptions.ComputeError: schema names differ: got DEPID, expected CMMCODE

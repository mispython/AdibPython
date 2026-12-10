✓ PBBLNFMT module loaded successfully
============================================================
EIBMTLCR - Top Depositors Report
============================================================

Report Date: 09/12/2026
Report Month: 12

Loading exclusion lists...
  Loaded CIS exclusions: 99 records
  Loaded EQU exclusions: 62 records
Exclusions: CIS=99, EQU=62

========================================
Processing M&I...
========================================
  Reading CMM: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBMTLCR/cmm12.sas7bdat
Warning: Could not read /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBMTLCR/cmm12.sas7bdat: File /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBMTLCR/cmm12.sas7bdat does not exist!
  CMM loaded: 0 records, 0 columns
  Reading VOSTRO: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBMTLCR/vostro.sas7bdat
  VOSTRO loaded: 26 records, 6 columns
  CISINFO loaded: 9771249 records
  VOSTRO after CISINFO merge: 26 records
  Combined CMM+VOSTRO: 26 records, 10 columns
  COF_MNI_DEPOSITOR_LIST loaded: 2558 records
  COF_IDNO for NEWIC merge: 1236 records
  After NEWIC merge: 26 records
  First match: 13 matched, 13 unmatched
  Second match: 7 matched, 6 unmatched
  Assigned new DEPIDs: 6 records
  Total M&I records: 26
  M&I records after product filter: 26
  M&I summary: 13 groups
M&I Summary: 13 groups
M&I Detail: 26 records

========================================
Processing Equity...
========================================
  Reading EQU: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBMTLCR/equ12.sas7bdat
Warning: Could not read /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBMTLCR/equ12.sas7bdat: File /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBMTLCR/equ12.sas7bdat does not exist!
  EQU loaded: 0 records, 0 columns
Equity Summary: 0 groups
Equity Detail: 0 records

========================================
Consolidating...
========================================
  TOT2 summary: 13 groups
  Product summary: 13 groups
Consolidated Detail: 13 records
TOT2 Summary: 13 groups
Product Summary: 13 groups

========================================
Generating reports...
========================================
  No Individual depositors found
  Generated 13 Corporate records
  Generated Top 100: 13 records
Traceback (most recent call last):
  File "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIBMTLCR.py", line 1178, in <module>
    main()
  File "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIBMTLCR.py", line 1142, in main
    maturity_lines = generate_maturity_report(prod_top, mni_detail, equ_detail, rep_vars)
  File "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIBMTLCR.py", line 1021, in generate_maturity_report
    mat = compute_maturity_buckets(top100, mni_detail, equ_detail)
  File "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIBMTLCR.py", line 993, in compute_maturity_buckets
    return pl.concat([cmm, p1, p2], how='vertical_relaxed').sort(['RANK', 'ITEM'])
  File "/sas/python/virt_edw_dev/lib64/python3.9/site-packages/polars/functions/eager.py", line 236, in concat
    out = wrap_ldf(
  File "/sas/python/virt_edw_dev/lib64/python3.9/site-packages/polars/_utils/deprecation.py", line 97, in wrapper
    return function(*args, **kwargs)
  File "/sas/python/virt_edw_dev/lib64/python3.9/site-packages/polars/lazyframe/opt_flags.py", line 328, in wrapper
    return function(*args, **kwargs)
  File "/sas/python/virt_edw_dev/lib64/python3.9/site-packages/polars/lazyframe/frame.py", line 2429, in collect
    return wrap_df(ldf.collect(engine, callback))
polars.exceptions.ComputeError: schema names differ: got ITEM, expected AMOUNT

SAS Connection established. Subprocess id is 499377

============================================================
GL FILE PROCESSING STARTED
============================================================
Processing date: 2026-12-10

Reading GL text file...
Read 72 rows

Processing P1...
Processed 11 aggregated items for P1

ERROR: `bitand` operation not supported for dtype `str`
Traceback (most recent call last):
  File "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIBDNLGL.py", line 293, in <module>
    main()
  File "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIBDNLGL.py", line 259, in main
    glrmp1 = df_p1.filter(pl.col('ITEM').str.starts_with('A') & pl.col('ITEM').str.slice(1, 1) == '1')
  File "/sas/python/virt_edw_dev/lib64/python3.9/site-packages/polars/dataframe/frame.py", line 5325, in filter
    self.lazy()
  File "/sas/python/virt_edw_dev/lib64/python3.9/site-packages/polars/_utils/deprecation.py", line 97, in wrapper
    return function(*args, **kwargs)
  File "/sas/python/virt_edw_dev/lib64/python3.9/site-packages/polars/lazyframe/opt_flags.py", line 328, in wrapper
    return function(*args, **kwargs)
  File "/sas/python/virt_edw_dev/lib64/python3.9/site-packages/polars/lazyframe/frame.py", line 2429, in collect
    return wrap_df(ldf.collect(engine, callback))
polars.exceptions.InvalidOperationError: `bitand` operation not supported for dtype `str`
SAS Connection terminated. Subprocess id was 499377

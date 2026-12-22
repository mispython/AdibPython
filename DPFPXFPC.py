Report Date: 201226 (20-12-26)
DPDATE: 201226 EQDATE: 201226
DPST records: 91955
EQTN records: 284
DCID records after merge: 142
Reading reference files...
Traceback (most recent call last):
  File "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIBDDCIA_new.py", line 224, in <module>
    ca = pl.from_pandas(ca_df).select(["ACCTNO", "CUSTFISS"]).with_columns([
  File "/sas/python/virt_edw_dev/lib64/python3.9/site-packages/polars/dataframe/frame.py", line 10314, in with_columns
    self.lazy()
  File "/sas/python/virt_edw_dev/lib64/python3.9/site-packages/polars/_utils/deprecation.py", line 97, in wrapper
    return function(*args, **kwargs)
  File "/sas/python/virt_edw_dev/lib64/python3.9/site-packages/polars/lazyframe/opt_flags.py", line 328, in wrapper
    return function(*args, **kwargs)
  File "/sas/python/virt_edw_dev/lib64/python3.9/site-packages/polars/lazyframe/frame.py", line 2429, in collect
    return wrap_df(ldf.collect(engine, callback))
polars.exceptions.InvalidOperationError: conversion from `str` to `i64` failed in column 'ACCTNO' for 859251 out of 859251 values: ["3000000333.", "3060000633.", … "3060005511."]

Did not show all failed cases as there were too many.

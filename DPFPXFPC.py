Probing input: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDDEPE/DPTRBLGS.parquet
Traceback (most recent call last):
  File "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIBDDEPE.py", line 103, in <module>
    _rd = _con.execute(f"SELECT TBDATE FROM read_parquet('{probe_path}') LIMIT 1").pl()
_duckdb.InvalidInputException: Invalid Input Error: No magic bytes found at end of file '/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDDEPE/DPTRBLGS.parquet'

LINE 1: SELECT TBDATE FROM read_parquet('/sas/python/virt_edw/Data_Warehouse/MIS/XMIS...

*************************************************
* Job:      EIBDLCRM                            *
* Location: /sas/pythonITD/mis/Job              *
*                                               *
* Modified: Tuesday, July 07, 2026, 10:19:37 PM *
*************************************************
Program start : 2026/12/22 09:10:03

1	"""
2	import polars as pl
3	from datetime import datetime, date
4	import os
5	from pathlib import Path
6	import calendar
7	    'LCR': 'data/lcr/',
8	    'LCRM': 'data/lcrm/',
9	    'DEPOSIT': 'data/deposit/',
10	    'FORATE': 'data/forate/',
11	    'CISDP': 'data/cisdp/',
12	    'CISCA': 'data/cisca/',
13	    'CIS': 'data/cis/',
14	    'DCIWH': 'data/dciwh/',
15	    'EQUA': 'data/equa/',
16	    'LIST': 'data/list/',
17	    'OUTPUT': 'output/'
18	PATHS = {
19	for path in PATHS.values():
20	    Path(path).mkdir(parents=True, exist_ok=True)
21	INST = 'PBB'  # Institution code
22	    '08': [76, 77, 78, 95, 96],  # Central banks/governments
23	    '19': [41,42,43,44,46,47,48,49,51,52,53,54,65,66,67,68,69],  # SME
24	    '29': [0,45,57,59,60,61,62,63,64,75,79,85,86,87,88,89,98,99],  # Other retail
25	    '39': [1,71,72,73,74,90,91,92],  # Sovereign funds
26	    '49': [2,3,7,12,81,82,83,84],  # Financial institutions
27	    '59': [4,5,6,13,20] + list(range(30,41)) + [17]  # Corporate
28	CUST_MAP = {
29	    '39': ['KWSP', 'KWAP', 'KWAN', 'LEMTAB'],
30	    '49': ['AIM', 'PBL', 'PBLEUR', 'PBLNID', 'PBLUSD', 'PIVMYR', 'IPBB']
31	SPECIAL_CUST = {
32	def get_report_date():
33	def get_customer_category(code, mapping, special=None, is_custno=False):
34	def calculate_remaining_months(matdt, reptdate, days_in_month):
35	def format_mth_bucket(months):
36	def format_day_bucket(days):
37	def process_dci(rep_date, fx_rates):
38	def process_treasury_k1k3(rep_date):
39	def process_cis_equity():
40	def process_utsas(rep_date):
41	def process_core_banking(rep_date):
42	def apply_insurance_split(records):
43	def consolidate_data(all_records):
44	def apply_column_mapping(row, is_banking):
45	def main():
46	if __name__ == "__main__":
47	    main()
48	    print("=" * 60)
============================================================
49	    print("EIBDLCRM - BNM LCR Reporting (Conventional Banking)")
EIBDLCRM - BNM LCR Reporting (Conventional Banking)
50	    print("=" * 60)
============================================================
51	    rep_date = get_report_date()
52	    df = pl.read_parquet(f"{PATHS['DEPOSIT']}REPTDATE.parquet")
Traceback (most recent call last):
  File "/sas/pythonITD/mis/Job/EIBDLCRM.py", line 785, in <module>
    main()
  File "/sas/pythonITD/mis/Job/EIBDLCRM.py", line 493, in main
    rep_date = get_report_date()
  File "/sas/pythonITD/mis/Job/EIBDLCRM.py", line 57, in get_report_date
    df = pl.read_parquet(f"{PATHS['DEPOSIT']}REPTDATE.parquet")
  File "/sas/pythonITD/mis/lib64/python3.9/site-packages/polars/_utils/deprecation.py", line 91, in wrapper
    return function(*args, **kwargs)
  File "/sas/pythonITD/mis/lib64/python3.9/site-packages/polars/_utils/deprecation.py", line 91, in wrapper
    return function(*args, **kwargs)
  File "/sas/pythonITD/mis/lib64/python3.9/site-packages/polars/io/parquet/functions.py", line 209, in read_parquet
    return lf.collect()
  File "/sas/pythonITD/mis/lib64/python3.9/site-packages/polars/lazyframe/frame.py", line 2032, in collect
    return wrap_df(ldf.collect(callback))
FileNotFoundError: No such file or directory (os error 2): data/deposit/REPTDATE.parquet

Total time elapsed : 00:00:04
Program end : 2026/12/22 09:10:08

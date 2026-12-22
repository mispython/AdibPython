*****************************************************
* Job:      EIBDDCIA                                *
* Location: /sas/pythonITD/mis/Job                  *
*                                                   *
* Modified: Tuesday, December 22, 2026, 08:29:35 PM *
*****************************************************
Program start : 2026/12/23 07:46:15

1	import polars as pl
2	import pyreadstat
3	import duckdb
4	import datetime as dt
5	import os
6	import glob
7	out_dir   = "/dwh/dci"
8	temp_dir  = "/host_pq/mis/input/dci/temp"
9	SAS_EPOCH = dt.date(1960, 1, 1)
10	    "TICKETNO": 7, "CUSTNAME": 26, "NEWIC": 20, "SALESID": 8,
11	    "ROLLOVER": 1, "CONVERTIND": 1,
12	    "DEALERID": 8, "MANAGERID": 8, "CUSTICKETNO": 13, "BRANCH": 3,
13	    "PRODUCT": 3, "INVCURR": 3, "ALTCURR": 3, "NEWDEAL": 1, "STATUSIND": 2,
14	SAS_LENGTHS = {
15	ACCINT_DIVISOR = 1_000_000
16	SAS_DATE_COLS  = ["TRADEDT", "STARTDT", "FIXINGDT", "MATDT"]
17	FINAL_COLUMNS = [
18	reptdate  = dt.date.today() - dt.timedelta(days=1)
19	RDATE     = reptdate.strftime("%d%m%y")
20	REPTYEAR  = reptdate.strftime("%y")
21	REPTMON   = reptdate.strftime("%m")
22	REPTDAY   = reptdate.strftime("%d")
23	REPTYMD   = reptdate.strftime("%y%m%d")
24	REPTYMD4  = reptdate.strftime("%Y%m%d")
25	dpfl_file = f"/host_pq/mis/input/textfile/dci/DPFL_{REPTYMD4}.txt"
26	eqfl_file = f"/host_pq/mis/input/textfile/dci/EQFL_{REPTYMD4}.txt"
27	ca_file   = f"/dwh/dpd_ca/ca{REPTYMD}.sas7bdat"
28	sa_file   = f"/dwh/dpd_sa/sa{REPTYMD}.sas7bdat"
29	fcy_file  = f"/dwh/dp_fcy/fcy{REPTYMD}.sas7bdat"
30	print(f"Report Date: {RDATE} ({REPTDAY}-{REPTMON}-{REPTYEAR})")
Report Date: 221226 (22-12-26)
31	sas_ds  = f"DCID{REPTYEAR}{REPTMON}{REPTDAY}"
32	work_ds = f"work_dcid{REPTYEAR}{REPTMON}{REPTDAY}"
33	def _require(path, label):
34	_require(dpfl_file, "DPFL")
35	    if not os.path.exists(path):
36	_require(eqfl_file, "EQFL")
37	with open(dpfl_file) as f:
38	    hdr = f.readline()
39	    DPDATE = dt.date(int(hdr[0:4]), int(hdr[5:7]), int(hdr[8:10]))
40	with open(eqfl_file) as f:
41	    hdr = f.readline()
42	    EQDATE = dt.date(int(hdr[23:27]), int(hdr[21:23]), int(hdr[19:21]))
43	print("DPDATE:", DPDATE.strftime("%d%m%y"), "EQDATE:", EQDATE.strftime("%d%m%y"))
DPDATE: 221226 EQDATE: 221226
44	if DPDATE.strftime("%d%m%y") != RDATE:
45	dp_schema = [
46	rows = []
47	with open(dpfl_file) as f:
48	    next(f)
49	    for line in f:
50	        if not line.strip():
51	        row = {}
52	        for col, start, end, typ in dp_schema:
53	            raw = line[start:end].strip()
54	            if typ == "int":
55	            elif typ == "float":
56	                row[col] = raw
57	                row[col] = int(raw) if raw else None
58	                row[col] = float(raw) if raw else None
59	        try:
60	            row["TRADEDT"]  = dt.date(int(row["TRYY"]), int(row["TRMM"]), int(row["TRDD"]))
61	            row["STARTDT"]  = dt.date(int(row["STYY"]), int(row["STMM"]), int(row["STDD"]))
62	            row["FIXINGDT"] = dt.date(int(row["FIYY"]), int(row["FIMM"]), int(row["FIDD"]))
63	            row["MATDT"]    = dt.date(int(row["MTYY"]), int(row["MTMM"]), int(row["MTDD"]))
64	        if row["CUSTCODE"] is not None:
65	            c = row["CUSTCODE"]
66	            if 100 <= c <= 999:
67	            elif 1000 <= c <= 9999:
68	            elif 10000 <= c <= 99999:
69	        rows.append(row)
70	                row["CUSTCODE"] = int(str(c)[1:3])
71	def strip_lead_zeros_num(col):
72	dpst = pl.DataFrame(rows).select([
73	dpst = dpst.filter(pl.col("TICKETNO") != "").with_columns([
74	    pl.col("TICKETNO").str.replace_all(" ", ""),
75	    strip_lead_zeros_num("INVCURRAC"),
76	    cleaned = pl.col(col).str.replace_all(" ", "").str.replace(r"^0+", "")
77	        pl.when(cleaned == "")
78	          .then(pl.lit("0"))
79	          .otherwise(cleaned)
80	          .cast(pl.Int64)
81	          .alias(col)
82	    return (
83	    strip_lead_zeros_num("ALTCURRAC"),
84	print(f"DPST records: {len(dpst)}")
DPST records: 91978
85	eq_columns = [
86	eqtn_raw = pl.read_csv(
87	    eqfl_file, separator="|", has_header=False, skip_rows=1,
88	    new_columns=eq_columns,
89	        "INVAMT": pl.Float64, "INVAMTRM": pl.Float64, "ALTAMT": pl.Float64,
90	        "TENOR": pl.Float64, "STRIKERT": pl.Float64, "SPOTRT": pl.Float64,
91	        "DCIRT": pl.Float64, "DCI_DAILY_INT": pl.Float64,
92	        "DCI_INT_ACCRUED": pl.Float64, "ACCINTEQ": pl.Float64,
93	        "MMRT": pl.Float64, "RPTSPOTRT": pl.Float64, "PREMREC": pl.Float64,
94	        "PREMPAID": pl.Float64, "PROFIT": pl.Float64,
95	        "PROFITMYR": pl.Float64, "UNWINDCOST": pl.Float64,
96	    schema_overrides={
97	def parse_sas_date(s):
98	eqtn = eqtn_raw.with_columns([
99	    pl.col("TRADEDTX").map_elements(parse_sas_date, return_dtype=pl.Date).alias("TRADEDT"),
100	    pl.col("STARTDTX").map_elements(parse_sas_date, return_dtype=pl.Date).alias("STARTDT"),
101	    pl.col("FIXDTX").map_elements(parse_sas_date, return_dtype=pl.Date).alias("FIXINGDT"),
102	    pl.col("MATDTX").map_elements(parse_sas_date, return_dtype=pl.Date).alias("MATDT"),
103	    pl.col("STOPDTX").map_elements(parse_sas_date, return_dtype=pl.Date).alias("STOPDT"),
Traceback (most recent call last):
  File "/sas/pythonITD/mis/Job/EIBDDCIA.py", line 197, in <module>
    eqtn = eqtn_raw.with_columns([
  File "/sas/pythonITD/mis/lib64/python3.9/site-packages/polars/dataframe/frame.py", line 9141, in with_columns
    return self.lazy().with_columns(*exprs, **named_exprs).collect(_eager=True)
  File "/sas/pythonITD/mis/lib64/python3.9/site-packages/polars/lazyframe/frame.py", line 2032, in collect
    return wrap_df(ldf.collect(callback))
polars.exceptions.SchemaError: expected output type 'Date', got 'String'; set `return_dtype` to the proper datatype

Total time elapsed : 00:00:37
Program end : 2026/12/23 07:46:53

*******************************************************
* Job:      EIBDDCIA                                  *
* Location: /sas/pythonITD/mis/Job                    *
*                                                     *
* Modified: Wednesday, December 23, 2026, 08:03:02 AM *
*******************************************************
Program start : 2026/12/23 08:05:07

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
72	dpst = pl.DataFrame(rows, infer_schema_length=None).select([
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
97	def sas_date(col, alias):
98	eqtn = eqtn_raw.with_columns([
99	    sas_date("TRADEDTX", "TRADEDT"),
100	    s = pl.col(col).cast(pl.Utf8).str.strip_chars()
101	        pl.when(s.str.contains(r"^\d{4}-"))
102	          .then(s.str.to_date("%Y-%m-%d", strict=False))
103	          .when(s.str.contains(r"^\d{2}-"))
104	          .then(s.str.to_date("%y-%m-%d", strict=False))
105	          .otherwise(None)
106	          .alias(alias)
107	    return (
108	    sas_date("STARTDTX", "STARTDT"),
109	    sas_date("FIXDTX",   "FIXINGDT"),
110	    sas_date("MATDTX",   "MATDT"),
111	eqtn = eqtn.with_columns([
112	    pl.col("ACCINTEQ").abs().alias("ACCINTEQ"),
113	    pl.col("DCI_INT_ACCRUED").abs().alias("DCI_INT_ACCRUED"),
114	    pl.col("PREMPAID").abs().alias("PREMPAID"),
115	status_map = {"New": "N ", "Outstanding": "OS", "Mature": "M",
116	              "Premature": "P", "Cancelled": "C"}
117	eqtn = eqtn.with_columns(
118	    pl.col("STATIND").cast(pl.Utf8).str.strip_chars()
119	      .replace_strict(status_map, default="", return_dtype=pl.Utf8)
120	      .alias("STATUSIND")
121	eqtn = eqtn.select([
122	]).with_columns(pl.col("TICKETNO").str.replace_all(" ", ""))
123	print(f"EQTN records: {len(eqtn)}")
EQTN records: 264
124	dcid = dpst.join(eqtn, on="TICKETNO", how="inner")
125	dcid = dcid.filter(pl.col("NEWDEAL").is_in(["O", "N"]))
126	print(f"DCID records after merge: {len(dcid)}")
DCID records after merge: 132
127	if len(dcid) > 0:
128	    print("Reading reference files...")
Reading reference files...
129	    ca_df, _  = pyreadstat.read_sas7bdat(ca_file)
Traceback (most recent call last):
  File "/sas/pythonITD/mis/Job/EIBDDCIA.py", line 237, in <module>
    ca_df, _  = pyreadstat.read_sas7bdat(ca_file)
  File "pyreadstat/pyreadstat.pyx", line 129, in pyreadstat.pyreadstat.read_sas7bdat
  File "pyreadstat/_readstat_parser.pyx", line 1104, in pyreadstat._readstat_parser.run_conversion
pyreadstat._readstat_parser.PyreadstatError: File /dwh/dpd_ca/ca261222.sas7bdat does not exist!

Total time elapsed : 00:00:38
Program end : 2026/12/23 08:05:46

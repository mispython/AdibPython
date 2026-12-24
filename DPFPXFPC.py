******************************************************
* Job:      EIBDCITX                                 *
* Location: /sas/pythonITD/mis/Job                   *
*                                                    *
* Modified: Thursday, December 24, 2026, 04:46:26 PM *
******************************************************
Program start : 2026/12/24 16:47:09

1	import csv
2	import os
3	import posixpath
4	import struct
5	from datetime import date, datetime, timedelta
6	from pathlib import Path
7	import polars as pl
8	import pyreadstat
9	    "DPFL": "/host_pq/mis/input/textfile/dci/DPFL_BRH_{yyyy}{mm}{dd}.txt",
10	    "EQFL": "/sasdata/rawdata/eq/UTSASDCID_{yyyy}{mm}{dd}.txt",
11	    "CRA_TEXT": "/sasdata/rawdata/deposit/DPCRATXT_{yyyy}{mm}{dd}",
12	    "CFA_TEXT": "/sasdata/rawdata/deposit/DPCFATXT_{yyyy}{mm}{dd}",
13	    "FNT_TEXT": "/sasdata/rawdata/deposit/DPCFARNT_{yyyy}{mm}{dd}",
14	    "EQRT_CRA": "/dwh/eq_d/cra{yy}{mm}{dd}.sas7bdat",
15	    "EQRATE": "/dwh/eq_d/eqrate{yy}{mm}{dd}.sas7bdat",
16	    "MNITB_SAVING": "/sas/deposit/dwh/integration/intg_dp_acct_saving_d{dd}.sas7bdat",
17	    "MNITB_CURRENT": "/sas/deposit/dwh/integration/intg_dp_acct_current_d{dd}.sas7bdat",
18	    "DCID": "/dwh/dci/dcid{yy}{mm}{dd}.sas7bdat",
19	    "SFTP_CONTROL": "/sasdata/dwh/control/ctl_dwh_sftp_info.sas7bdat",
20	INPUT_PATHS = {
21	    "TEXT": "/host_pq/mis/output/report/DCI_NR_{dd}.txt",
22	    "SAS": "/host_pq/mis/output/report/dci{mon}{wk}.sas7bdat",
23	OUTPUT_PATHS = {
24	REPORT_DATE = None
25	MIN_CUSTCODE = 80
26	VALID_STATUSES = ["ACT", "CEP", "CEU", "CCU", "CMU",
27	MYR = "MYR"
28	JPY = "JPY"
29	ENABLE_SFTP = False
30	DRR_HOST_DESC = "Data Report Repository (DRR)"
31	DRR_REMOTE_DIR = "FD-BNM REPORTING/PBB/BNM RPTG"
32	CRA_LAYOUT = [
33	CFA_LAYOUT = [
34	CRA_RECORD_LENGTH = 1017
35	CFA_RECORD_LENGTH = 1015
36	FNT_RECORD_LENGTH = 1912
37	EQFL_COLUMNS = [
38	EQC_COLUMNS = [
39	EQI_COLUMNS = [
40	    "ACCINTRM": "4911095000000Y",
41	    "PREMIUM": "4929996000000Y",
42	BNM_CODES = {
43	def log(message):
44	def make_date_vars(report_date):
45	def input_path(key, dv):
46	def output_path(key, dv):
47	def read_sas(path, columns=None):
48	def as_text_expr(name):
49	def normalize_account_expr(name):
50	def ensure_columns(df, schema):
51	def concat_frames(frames):
52	def sas_numeric_code(expr):
53	def parse_sas_date_column(df, column):
54	def sas_round_expr(column, decimals):
55	def read_dpfl(path):
56	def read_eqfl(path):
57	def decode_ebcdic(raw):
58	def unpack_packed_decimal(raw, decimals=0):
59	def parse_ebcdic_date(raw):
60	def read_ebcdic_records(path, record_length, layout):
61	def read_fnt(path):
62	def sas_merge_by(left, right, key, how="left", suffix="_R"):
63	def add_sas_missing_columns(df, schema):
64	def process_raw_cra(cra):
65	def process_raw_cfa(cfa, fnt):
66	def process_eqrt_cra(eq_cra, report_date):
67	def process_depo_join(source, depo):
68	def fmt_num(value, width=10, decimals=2):
69	def fmt_text(value, width):
70	def fmt_date(value):
71	def write_customer_row(stream, obs, row):
72	def write_interbank_row(stream, obs, row):
73	def write_report_text(path, report_date, cusmyr, cusfcy, ibnmyr, ibnfcy):
74	def calc_elday(d):
75	def build_bnm_output(report_date, cusmyr, ibnmyr):
76	def write_sas_output(frame, path):
77	def sftp_upload(local_path, remote_name):
78	def main():
79	if __name__ == "__main__":
80	    main()
81	    report_date = REPORT_DATE or (date.today() - timedelta(days=1))
82	    dv = make_date_vars(report_date)
83	    d = report_date
84	    wk = "1" if d.day <= 8 else "2" if d.day <= 15 else "3" if d.day <= 22 else "4"
85	        "yyyy": f"{d.year:04d}", "yy": f"{d.year % 100:02d}",
86	        "mm": f"{d.month:02d}", "dd": f"{d.day:02d}",
87	        "mon": f"{d.month:02d}", "wk": wk,
88	        "date": d.strftime("%Y%m%d"), "rdate": d.strftime("%d/%m/%y"),
89	    return {
90	    log(f"\nEIBDCITX - report date {report_date:%d/%m/%Y}, week {dv['wk']}")
91	    print(message, flush=True)

EIBDCITX - report date 23/12/2026, week 4
92	    log("=" * 78)
==============================================================================
93	    log("\n[1] DPST")

[1] DPST
94	    dpfl = read_dpfl(input_path("DPFL", dv))
95	    return Path(INPUT_PATHS[key].format(**dv))
96	    widths = [7, 26, 20, 5, 11, 11, 15]
97	    names = ["TICKETNO", "CUSTNAME", "NEWIC", "CUSTCODE",
98	    rows = []
99	    with open(path, "r", encoding="latin-1") as stream:
100	        next(stream, None)
101	        for line in stream:
102	            if not line.strip():
103	            pos, row = 0, {}
104	            for name, width in zip(names, widths):
105	                value = line[pos:pos + width].strip()
106	                pos += width
107	                if name in ("CUSTCODE", "INVCURAC", "ALTCURAC"):
108	                elif name == "ACCINT":
109	                    row[name] = value
110	                    try:
111	                        row[name] = int(value) if value else None
112	                    try:
113	                        row[name] = float(value) / 1_000_000 if value else None
114	            rows.append(row)
115	        "TICKETNO": pl.Utf8, "CUSTNAME": pl.Utf8, "NEWIC": pl.Utf8,
116	        "CUSTCODE": pl.Int64, "INVCURAC": pl.Int64,
117	        "ALTCURAC": pl.Int64, "ACCINT": pl.Float64,
118	    schema = {
119	    return pl.DataFrame(rows, schema=schema, strict=False) if rows else pl.DataFrame(schema=schema)
120	    dcid = read_sas(input_path("DCID", dv), ["TICKETNO", "CUSTCODE"])
121	    path = Path(path)
122	    if not path.exists():
123	    try:
124	        frame, _ = pyreadstat.read_sas7bdat(str(path), columns=columns)
125	    except TypeError:
126	        frame, _ = pyreadstat.read_sas7bdat(str(path))
127	        if columns:
128	            frame = frame[[c for c in columns if c in frame.columns]]
129	    return pl.from_pandas(frame)
130	    dpfl = dpfl.with_columns(pl.col("TICKETNO").cast(pl.Utf8).str.strip_chars())
131	    dcid = dcid.with_columns(pl.col("TICKETNO").cast(pl.Utf8).str.strip_chars())
132	    dpst = sas_merge_by(dpfl, dcid, "TICKETNO", how="left", suffix="_DCID")
133	    if left.is_empty():
134	    if right.is_empty():
135	    left = left.with_row_index("__left_order")
136	    right = right.with_row_index("__right_order")
137	    left = left.with_columns(
138	        (pl.col(key).cum_count().over(key) - 1).alias("__by_seq")
139	    right = right.with_columns(
140	        (pl.col(key).cum_count().over(key) - 1).alias("__by_seq")
141	    merged = left.join(
142	    right,
143	    on=[key, "__by_seq"],
144	    how=how,
145	    suffix=suffix,
146	        merged
147	        .sort("__left_order")
148	            [
149	            strict=False,
150	    merged = (
151	    return merged
152	    if "CUSTCODE_DCID" in dpst.columns:
153	        dpst = dpst.with_columns(
154	            pl.col("CUSTCODE_DCID").cast(pl.Int64, strict=False).alias("CUSTCODE")
155	        ).drop("CUSTCODE_DCID")
156	    log(f"DPST rows: {dpst.height:,}")
DPST rows: 91,993
157	    log("\n[2] EQFL")

[2] EQFL
158	    eq = read_eqfl(input_path("EQFL", dv))
159	    rows = []
160	    with open(path, "r", encoding="latin-1", newline="") as stream:
161	        reader = csv.reader(stream, delimiter="|", quotechar='"')
162	        next(reader, None)  # FIRSTOBS=2
163	        for fields in reader:
164	            if not fields:
165	            fields = (fields + [""] * len(EQFL_COLUMNS))[:len(EQFL_COLUMNS)]
166	            rows.append(dict(zip(EQFL_COLUMNS, [x.strip() for x in fields])))
167	    if not rows:
168	    df = pl.DataFrame(rows, infer_schema_length=0)
Traceback (most recent call last):
  File "/sas/pythonITD/mis/Job/EIBDCITX.py", line 918, in <module>
    main()
  File "/sas/pythonITD/mis/Job/EIBDCITX.py", line 782, in main
    eq = read_eqfl(input_path("EQFL", dv))
  File "/sas/pythonITD/mis/Job/EIBDCITX.py", line 274, in read_eqfl
    df = pl.DataFrame(rows, infer_schema_length=0)
  File "/sas/pythonITD/mis/lib64/python3.9/site-packages/polars/dataframe/frame.py", line 370, in __init__
    self._df = sequence_to_pydf(
  File "/sas/pythonITD/mis/lib64/python3.9/site-packages/polars/_utils/construction/dataframe.py", line 462, in sequence_to_pydf
    return _sequence_to_pydf_dispatcher(
  File "/usr/lib64/python3.9/functools.py", line 888, in wrapper
    return dispatch(args[0].__class__)(*args, **kw)
  File "/sas/pythonITD/mis/lib64/python3.9/site-packages/polars/_utils/construction/dataframe.py", line 714, in _sequence_of_dict_to_pydf
    pydf = PyDataFrame.from_dicts(
polars.exceptions.ComputeError: could not append value: "Z34307" of type: str to the builder; make sure that all rows have the same schema or consider increasing `infer_schema_length`

it might also be that a value overflows the data-type's capacity

Total time elapsed : 00:00:16
Program end : 2026/12/24 16:47:25

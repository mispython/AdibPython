first run

****************************************************
* Job:      EIBDDEPE                               *
* Location: /sas/pythonITD/mis/Job                 *
*                                                  *
* Modified: Monday, December 14, 2026, 08:29:51 PM *
****************************************************
Program start : 2026/12/15 08:57:11

1	"""
2	import duckdb
3	import polars as pl
4	import saspy
5	from datetime import datetime, timedelta
6	import os
7	import re
8	import time
9	import warnings
10	import PBBDPFMT
11	import PBBLNFMT
12	warnings.filterwarnings("ignore", message=".*Noticed 'ERROR:'.*")
13	INPUT_ROOT = '/host_pq/dp/parquet'
14	MIS_PATH_BASE  = '/exdwh/host/mis'        # MIS files go to /exdwh/host/mis/D{yyyy}
15	MISQ_PATH      = '/host_pq/mis/input/depe'
16	TEMP_PATH      = '/host_pq/mis/input/depe'
17	SAS_LIB_MIS  = 'MIS'
18	SAS_LIB_MISQ = 'MISQ'
19	SAS_LIB_TEMP = 'TEMP'
20	ACE_PRODUCTS = sorted(PBBDPFMT.ACE)
21	EXCL_PROD, EXCL_OPEN = [297, 298], ['B', 'C', 'P']
22	AGELIMIT, MAXAGE, AGEBELOW = 12, 18, 11
23	def parse_date(val):
24	def days_in_month(year, month):
25	def build_input_path(reptdate):
26	def find_latest_partition(root):
27	def sas_scalar(sql):
28	probe_path = find_latest_partition(INPUT_ROOT)
29	    if not os.path.isdir(root):
30	    years = sorted([d for d in os.listdir(root) if d.startswith('year=')], reverse=True)
31	    for y in years:
32	        ydir = os.path.join(root, y)
33	        months = sorted([d for d in os.listdir(ydir) if d.startswith('month=')], reverse=True)
34	        for m in months:
35	            mdir = os.path.join(ydir, m)
36	            days = sorted([d for d in os.listdir(mdir) if d.startswith('day=')], reverse=True)
37	            for d in days:
38	                fpath = os.path.join(mdir, d, 'DPTRBLGS.parquet')
39	                if os.path.isfile(fpath):
40	                    return fpath
41	if probe_path is None:
42	print(f"\nProbing input: {probe_path}")

Probing input: /host_pq/dp/parquet/year=2026/month=12/day=14/DPTRBLGS.parquet
43	_con = duckdb.connect()
44	_rd = _con.execute(f"SELECT TBDATE FROM read_parquet('{probe_path}') LIMIT 1").pl()
45	_con.close()
46	reptdate = None
47	if 'TBDATE' in _rd.columns and len(_rd) > 0:
48	    reptdate = parse_date(_rd.select('TBDATE').row(0)[0])
49	    if not val: return None
50	    s = re.sub(r'[^0-9]', '', str(int(val)) if isinstance(val, (int, float)) else str(val))
51	    if len(s) >= 8:
52	        try: return datetime.strptime(s[:8], '%Y%m%d').date()
53	        except: pass
54	    return None
55	if not reptdate:
56	    m = re.search(r'year=(\d+)/month=(\d+)/day=(\d+)', probe_path)
57	    if m:
58	        reptdate = datetime(int(m.group(1)), int(m.group(2)), int(m.group(3))).date()
59	if not reptdate:
60	reptyear = reptdate.year
61	MIS_PATH = f'{MIS_PATH_BASE}/D{reptyear}'          # /exdwh/host/mis/D2026
62	DYDP_CSV = f'{TEMP_PATH}/DYDP_import.csv'
63	for p in (MIS_PATH, MISQ_PATH, TEMP_PATH):
64	    os.makedirs(p, exist_ok=True)
65	INPUT_FILE = build_input_path(reptdate)
66	    return (f"{INPUT_ROOT}/year={reptdate.year}"
67	            f"/month={reptdate.month:02d}"
68	            f"/day={reptdate.day:02d}"
69	if not os.path.isfile(INPUT_FILE):
70	reptmon, reptday = reptdate.month, reptdate.day
71	nowk = str((reptday - 1) // 8 + 1) if reptday <= 24 else '4'
72	reptdat3 = reptdate - timedelta(days=31)
73	mth = days_in_month(reptyear, reptmon)
74	    if month == 2: return 29 if year % 4 == 0 else 28
75	    elif month in [4, 6, 9, 11]: return 30
76	    else: return 31
77	is_weekly_or_monthend = (reptday in [8, 15, 22]) or (reptday == mth)
78	print(f"  Input file: {INPUT_FILE}")
  Input file: /host_pq/dp/parquet/year=2026/month=12/day=14/DPTRBLGS.parquet
79	print(f"  Report date: {reptdate.strftime('%d/%m/%Y')}")
  Report date: 14/12/2026
80	print(f"  Week: {nowk}  Weekly/Month-end: {is_weekly_or_monthend}")
  Week: 2  Weekly/Month-end: False
81	print(f"  MIS_PATH  : {MIS_PATH}")
  MIS_PATH  : /exdwh/host/mis/D2026
82	print(f"  MISQ_PATH : {MISQ_PATH}")
  MISQ_PATH : /host_pq/mis/input/depe
83	print(f"  TEMP_PATH : {TEMP_PATH}")
  TEMP_PATH : /host_pq/mis/input/depe
84	print(f"  DDMV dedupe target (REPTDATE - 31): {reptdat3.strftime('%d/%m/%Y')}")
  DDMV dedupe target (REPTDATE - 31): 13/11/2026
85	print("\nConnecting to SAS...")

Connecting to SAS...
86	sas = saspy.SASsession(cfgname='default')
SAS Connection established. Subprocess id is 1399654

87	print("SAS session ready")
SAS session ready
88	sas.submit("""
89	for lib, path in [(SAS_LIB_MIS, MIS_PATH),
90	                  (SAS_LIB_MISQ, MISQ_PATH),
91	                  (SAS_LIB_TEMP, TEMP_PATH)]:
92	    sas.saslib(lib, engine=f'"{path}"')

31   
32   libname MIS "/exdwh/host/mis/D2026"  ;
NOTE: Libref MIS was successfully assigned as follows: 
      Engine:        V9 
      Physical Name: /exdwh/host/mis/D2026
33   
93	    print(f"  libname {lib:<5} -> {path}")
  libname MIS   -> /exdwh/host/mis/D2026

35   
36   libname MISQ "/host_pq/mis/input/depe"  ;
NOTE: Libref MISQ was successfully assigned as follows: 
      Engine:        V9 
      Physical Name: /host_pq/mis/input/depe
37   
  libname MISQ  -> /host_pq/mis/input/depe

39   
40   libname TEMP "/host_pq/mis/input/depe"  ;
NOTE: Libref TEMP refers to the same physical library as MISQ.
NOTE: Libref TEMP was successfully assigned as follows: 
      Engine:        V9 
      Physical Name: /host_pq/mis/input/depe
41   
  libname TEMP  -> /host_pq/mis/input/depe
94	rc = sas.submit("""
95	tbl = rc.get('TABLE')
96	if tbl is not None and len(tbl) > 0:
97	def _rules_to_pairs(format_name, library):
98	SAPROD_DF  = pl.DataFrame(_rules_to_pairs('SAPROD',  PBBDPFMT),
99	    rules = library.FORMATS[format_name]['rules']
100	    return [(lo, label) for lo, hi, *_rest, label, _opts in rules
101	            if isinstance(lo, int) and isinstance(hi, int) and lo == hi]
102	                          schema={'PRODUCT': pl.Int64, 'SAPROD':  pl.String}, orient='row')
103	CAPROD_DF  = pl.DataFrame(_rules_to_pairs('CAPROD',  PBBDPFMT),
104	                          schema={'PRODUCT': pl.Int64, 'CAPROD':  pl.String}, orient='row')
105	FDPRODD_DF = pl.DataFrame(_rules_to_pairs('FDPRODD', PBBDPFMT),
106	                          schema={'PRODUCT': pl.Int64, 'FDPRODD': pl.String}, orient='row')
107	ODPROD_DF  = pl.DataFrame(_rules_to_pairs('ODPROD',  PBBLNFMT),
108	                          schema={'PRODUCT': pl.Int64, 'ODPROD':  pl.String}, orient='row')
109	print("\n" + "=" * 70)

======================================================================
110	print("PHASE 1: DuckDB reads and enriches")
PHASE 1: DuckDB reads and enriches
111	print("=" * 70)
======================================================================
112	t0 = time.time()
113	con = duckdb.connect()
114	con.execute("PRAGMA threads=8;")
115	con.execute("PRAGMA memory_limit='8GB';")
116	con.execute(f"PRAGMA temp_directory='{TEMP_PATH}';")
117	con.register('saprod_lkp',  SAPROD_DF.to_arrow())
118	con.register('caprod_lkp',  CAPROD_DF.to_arrow())
119	con.register('fdprodd_lkp', FDPRODD_DF.to_arrow())
120	con.register('odprod_lkp',  ODPROD_DF.to_arrow())
121	ACE_LIST = ','.join(str(p) for p in ACE_PRODUCTS)
122	enrich_sql = f"""
123	        DATE '{reptdate.isoformat()}' AS REPTDATE,
124	    FROM read_parquet('{INPUT_FILE}')
125	        CASE WHEN OPEN_YEAR = {reptyear} AND CLOSEDT = 0 THEN 1 ELSE 0 END AS ACCYTD
126	            WHEN PRODUCT IN ({ACE_LIST}) THEN
127	con.execute(enrich_sql)
128	print(f"  Enriched table created  ({time.time()-t0:.1f}s)")
  Enriched table created  (5.0s)
129	print("\n" + "=" * 70)

======================================================================
130	print("PHASE 1A: Export DYDP to CSV via DuckDB")
PHASE 1A: Export DYDP to CSV via DuckDB
131	print("=" * 70)
======================================================================
132	t0 = time.time()
133	con.execute(f"""
134	) TO '{DYDP_CSV}' (HEADER, DELIMITER ',')
135	print(f"  âœ“ CSV: {DYDP_CSV}  ({time.time()-t0:.1f}s, {os.path.getsize(DYDP_CSV)/1e6:.1f} MB)")
  âœ“ CSV: /host_pq/mis/input/depe/DYDP_import.csv  (6.8s, 840.1 MB)
136	print("\n" + "=" * 70)

======================================================================
137	print("PHASE 1B: Summary aggregates in DuckDB")
PHASE 1B: Summary aggregates in DuckDB
138	print("=" * 70)
======================================================================
139	t0 = time.time()
140	ddmv_pl = con.execute("""
141	dyposn_pl = con.execute(f"""
142	    SELECT DATE '{reptdate.isoformat()}' AS REPTDATE,
143	        COALESCE(SUM(CASE WHEN DEPTYPE='S' AND CURBAL>=0 AND PRODUCT IN ({ACE_LIST}) THEN CURBAL END), 0) AS ACESA,
144	        COALESCE(SUM(CASE WHEN DEPTYPE IN ('D','N') AND CURBAL>=0 AND PRODUCT IN ({ACE_LIST}) THEN CURBAL END), 0) AS ACECA,
145	dyibu_pl = con.execute("""
146	dymvnt_pl = con.execute(f"""
147	              (ABS(MOVEMENT) >= 100000 AND PRODUCT IN ({ACE_LIST}))
148	dybrdp_pl = con.execute("""
149	dyddcr_pl = con.execute(f"""
150	          AND PRODUCT NOT IN ({ACE_LIST})
151	dydps_pl = con.execute(f"""
152	    WHERE DPTYPE='S' AND PRODUCT NOT IN ({ACE_LIST}) AND PRODCD='42120'
153	dyace_pl = con.execute(f"""
154	    WHERE DPTYPE='D' AND PRODUCT IN ({ACE_LIST})
155	if is_weekly_or_monthend:
156	    sdrnge_pl = pl.DataFrame([])
157	con.close()
158	print(f"  âœ“ Summaries computed  ({time.time()-t0:.1f}s)")
  âœ“ Summaries computed  (1.7s)
159	print(f"    DDMV={len(ddmv_pl):,}  DYIBU={len(dyibu_pl):,}  DYMVNT={len(dymvnt_pl):,}  "
160	      f"DYBRDP={len(dybrdp_pl):,}  DYDDCR={len(dyddcr_pl):,}  "
161	      f"DYDPS={len(dydps_pl):,}  DYACE={len(dyace_pl):,}")
    DDMV=29,325  DYIBU=264  DYMVNT=3,894  DYBRDP=586  DYDDCR=10  DYDPS=6  DYACE=7
162	print("\n" + "=" * 70)

======================================================================
163	print("PHASE 2: Writing SAS datasets")
PHASE 2: Writing SAS datasets
164	print("=" * 70)
======================================================================
165	def save_sas(df_polars, libref, table):
166	def upsert_sas(df_new, libref, table):
167	def append_ddmv(df_new):
168	def import_dydp_via_datastep(csv_path, libref, table):
169	print(f"\nImporting DYDP from {DYDP_CSV} via DATA step...")

Importing DYDP from /host_pq/mis/input/depe/DYDP_import.csv via DATA step...
170	sas.submit(f"proc datasets lib={SAS_LIB_TEMP} nolist; delete DYDP; run;")
171	import_dydp_via_datastep(DYDP_CSV, SAS_LIB_TEMP, 'DYDP')
172	    print(f"  Reading {csv_path}")
  Reading /host_pq/mis/input/depe/DYDP_import.csv
173	    print(f"  Size: {os.path.getsize(csv_path)/1e6:.1f} MB")
  Size: 840.1 MB
174	    t0 = time.time()
175	    rc = sas.submit(f"""
176	        data {libref}.{table};
177	          infile "{csv_path}" dlm=',' dsd firstobs=2 lrecl=2000 missover truncover;
178	    elapsed = time.time() - t0
179	    print(f"  âœ“ DATA step import: {elapsed:.1f}s")
  âœ“ DATA step import: 21.5s
180	    log = rc.get('LOG', '')
181	    error_count = 0
182	    for line in log.splitlines():
183	        if 'ERROR' in line.upper():
184	    if error_count > 5:
185	    n = sas_scalar(f"proc sql; select count(*) as N from {libref}.{table}")
186	    rc = sas.submit(sql.rstrip(';') + '; quit;')
187	    tbl = rc.get('TABLE')
188	    if tbl is not None and len(tbl) > 0:
189	    return None
190	    if n is not None:
191	    return elapsed
192	try:
193	    os.remove(DYDP_CSV)
194	    print(f"  âœ“ removed scratch CSV")
  âœ“ removed scratch CSV
195	save_sas(dyposn_pl, SAS_LIB_MIS, f'DYPOSN{reptmon:02d}')
196	    if len(df_polars) == 0:
197	    sas.df2sd(df_polars.to_pandas(), table=table, libref=libref, replace=True)
198	    print(f"  âœ“ {libref}.{table}  ({len(df_polars):,} rows)")
  âœ“ MIS.DYPOSN12  (1 rows)
199	upsert_sas(dymvnt_pl, SAS_LIB_MIS, f'DYMVNT{reptmon:02d}')
200	    if len(df_new) == 0:
201	    pdf = df_new.to_pandas()
202	    if reptday == 1:
203	    if not sas.exist(table, libref=libref):
204	    dt_str = reptdate.strftime('%d%b%Y').upper()
205	    sas.submit(f"""
206	        data {libref}.{table}; set {libref}.{table};
207	          if REPTDATE = '{dt_str}'d then delete; run;
208	    sas.df2sd(pdf, table=table, libref=libref, replace=False)
209	    print(f"  âœ“ {libref}.{table} (appended)")
  âœ“ MIS.DYMVNT12 (appended)
210	upsert_sas(dyibu_pl,  SAS_LIB_MIS, f'DYIBU{reptmon:02d}')
211	        sas.df2sd(pdf, table=table, libref=libref)
212	        print(f"  âœ“ {libref}.{table} (created)"); return
  âœ“ MIS.DYIBU12 (created)
213	upsert_sas(dyddcr_pl, SAS_LIB_MIS, f'DYDDCR{reptmon:02d}')
  âœ“ MIS.DYDDCR12 (appended)
214	upsert_sas(dybrdp_pl, SAS_LIB_MIS, f'DYBRDP{reptmon:02d}')
  âœ“ MIS.DYBRDP12 (created)
215	upsert_sas(dydps_pl,  SAS_LIB_MIS, f'DYDPS{reptmon:02d}')
  âœ“ MIS.DYDPS12 (appended)
216	upsert_sas(dyace_pl,  SAS_LIB_MIS, f'DYACE{reptmon:02d}')
  âœ“ MIS.DYACE12 (appended)
217	if is_weekly_or_monthend and len(sdrnge_pl) > 0:
218	append_ddmv(ddmv_pl)
219	    if len(df_new) == 0:
220	    pdf = df_new.to_pandas()
221	    if not sas.exist('DDMV', libref=SAS_LIB_MISQ):
222	        sas.df2sd(pdf, table='DDMV', libref=SAS_LIB_MISQ)
223	        print(f"  âœ“ MISQ.DDMV (created, {len(df_new):,})"); return
  âœ“ MISQ.DDMV (created, 29,325)
224	print("\n" + "=" * 70)

======================================================================
225	print("âœ“ EIBDDEPE Complete")
âœ“ EIBDDEPE Complete
226	print("=" * 70)
======================================================================
227	print(f"Report Date : {reptdate.strftime('%d/%m/%Y')} (Week {nowk})")
Report Date : 14/12/2026 (Week 2)
228	print(f"Input File  : {INPUT_FILE}")
Input File  : /host_pq/dp/parquet/year=2026/month=12/day=14/DPTRBLGS.parquet
229	print(f"DDMV dedupe : {reptdat3.strftime('%d/%m/%Y')} (REPTDATE - 31)")
DDMV dedupe : 13/11/2026 (REPTDATE - 31)
230	print(f"Output dirs : MIS  = {MIS_PATH}")
Output dirs : MIS  = /exdwh/host/mis/D2026
231	print(f"              MISQ = {MISQ_PATH}")
              MISQ = /host_pq/mis/input/depe
232	print(f"              TEMP = {TEMP_PATH}")
              TEMP = /host_pq/mis/input/depe
233	print(f"Records     : DYMVNT={len(dymvnt_pl):,}  DYIBU={len(dyibu_pl):,}  "
234	      f"DYBRDP={len(dybrdp_pl):,}  DYDDCR={len(dyddcr_pl):,}  "
235	      f"DYDPS={len(dydps_pl):,}  DYACE={len(dyace_pl):,}  "
236	      f"DDMV={len(ddmv_pl):,}"
237	      + (f"  SDRNGE={len(sdrnge_pl):,}" if is_weekly_or_monthend else ""))
Records     : DYMVNT=3,894  DYIBU=264  DYBRDP=586  DYDDCR=10  DYDPS=6  DYACE=7  DDMV=29,325
238	print("=" * 70)
======================================================================
239	sas.endsas()
SAS Connection terminated. Subprocess id was 1399654

Total time elapsed : 00:00:48
Program end : 2026/12/15 08:58:00



second run

****************************************************
* Job:      EIBDDEPE                               *
* Location: /sas/pythonITD/mis/Job                 *
*                                                  *
* Modified: Monday, December 14, 2026, 08:29:51 PM *
****************************************************
Program start : 2026/12/16 10:02:47

1	"""
2	import duckdb
3	import polars as pl
4	import saspy
5	from datetime import datetime, timedelta
6	import os
7	import re
8	import time
9	import warnings
10	import PBBDPFMT
11	import PBBLNFMT
12	warnings.filterwarnings("ignore", message=".*Noticed 'ERROR:'.*")
13	INPUT_ROOT = '/host_pq/dp/parquet'
14	MIS_PATH_BASE  = '/exdwh/host/mis'        # MIS files go to /exdwh/host/mis/D{yyyy}
15	MISQ_PATH      = '/host_pq/mis/input/depe'
16	TEMP_PATH      = '/host_pq/mis/input/depe'
17	SAS_LIB_MIS  = 'MIS'
18	SAS_LIB_MISQ = 'MISQ'
19	SAS_LIB_TEMP = 'TEMP'
20	ACE_PRODUCTS = sorted(PBBDPFMT.ACE)
21	EXCL_PROD, EXCL_OPEN = [297, 298], ['B', 'C', 'P']
22	AGELIMIT, MAXAGE, AGEBELOW = 12, 18, 11
23	def parse_date(val):
24	def days_in_month(year, month):
25	def build_input_path(reptdate):
26	def find_latest_partition(root):
27	def sas_scalar(sql):
28	probe_path = find_latest_partition(INPUT_ROOT)
29	    if not os.path.isdir(root):
30	    years = sorted([d for d in os.listdir(root) if d.startswith('year=')], reverse=True)
31	    for y in years:
32	        ydir = os.path.join(root, y)
33	        months = sorted([d for d in os.listdir(ydir) if d.startswith('month=')], reverse=True)
34	        for m in months:
35	            mdir = os.path.join(ydir, m)
36	            days = sorted([d for d in os.listdir(mdir) if d.startswith('day=')], reverse=True)
37	            for d in days:
38	                fpath = os.path.join(mdir, d, 'DPTRBLGS.parquet')
39	                if os.path.isfile(fpath):
40	                    return fpath
41	if probe_path is None:
42	print(f"\nProbing input: {probe_path}")

Probing input: /host_pq/dp/parquet/year=2026/month=12/day=15/DPTRBLGS.parquet
43	_con = duckdb.connect()
44	_rd = _con.execute(f"SELECT TBDATE FROM read_parquet('{probe_path}') LIMIT 1").pl()
45	_con.close()
46	reptdate = None
47	if 'TBDATE' in _rd.columns and len(_rd) > 0:
48	    reptdate = parse_date(_rd.select('TBDATE').row(0)[0])
49	    if not val: return None
50	    s = re.sub(r'[^0-9]', '', str(int(val)) if isinstance(val, (int, float)) else str(val))
51	    if len(s) >= 8:
52	        try: return datetime.strptime(s[:8], '%Y%m%d').date()
53	        except: pass
54	    return None
55	if not reptdate:
56	    m = re.search(r'year=(\d+)/month=(\d+)/day=(\d+)', probe_path)
57	    if m:
58	        reptdate = datetime(int(m.group(1)), int(m.group(2)), int(m.group(3))).date()
59	if not reptdate:
60	reptyear = reptdate.year
61	MIS_PATH = f'{MIS_PATH_BASE}/D{reptyear}'          # /exdwh/host/mis/D2026
62	DYDP_CSV = f'{TEMP_PATH}/DYDP_import.csv'
63	for p in (MIS_PATH, MISQ_PATH, TEMP_PATH):
64	    os.makedirs(p, exist_ok=True)
65	INPUT_FILE = build_input_path(reptdate)
66	    return (f"{INPUT_ROOT}/year={reptdate.year}"
67	            f"/month={reptdate.month:02d}"
68	            f"/day={reptdate.day:02d}"
69	if not os.path.isfile(INPUT_FILE):
70	reptmon, reptday = reptdate.month, reptdate.day
71	nowk = str((reptday - 1) // 8 + 1) if reptday <= 24 else '4'
72	reptdat3 = reptdate - timedelta(days=31)
73	mth = days_in_month(reptyear, reptmon)
74	    if month == 2: return 29 if year % 4 == 0 else 28
75	    elif month in [4, 6, 9, 11]: return 30
76	    else: return 31
77	is_weekly_or_monthend = (reptday in [8, 15, 22]) or (reptday == mth)
78	print(f"  Input file: {INPUT_FILE}")
  Input file: /host_pq/dp/parquet/year=2026/month=12/day=15/DPTRBLGS.parquet
79	print(f"  Report date: {reptdate.strftime('%d/%m/%Y')}")
  Report date: 15/12/2026
80	print(f"  Week: {nowk}  Weekly/Month-end: {is_weekly_or_monthend}")
  Week: 2  Weekly/Month-end: True
81	print(f"  MIS_PATH  : {MIS_PATH}")
  MIS_PATH  : /exdwh/host/mis/D2026
82	print(f"  MISQ_PATH : {MISQ_PATH}")
  MISQ_PATH : /host_pq/mis/input/depe
83	print(f"  TEMP_PATH : {TEMP_PATH}")
  TEMP_PATH : /host_pq/mis/input/depe
84	print(f"  DDMV dedupe target (REPTDATE - 31): {reptdat3.strftime('%d/%m/%Y')}")
  DDMV dedupe target (REPTDATE - 31): 14/11/2026
85	print("\nConnecting to SAS...")

Connecting to SAS...
86	sas = saspy.SASsession(cfgname='default')
SAS Connection established. Subprocess id is 3495350

87	print("SAS session ready")
SAS session ready
88	sas.submit("""
89	for lib, path in [(SAS_LIB_MIS, MIS_PATH),
90	                  (SAS_LIB_MISQ, MISQ_PATH),
91	                  (SAS_LIB_TEMP, TEMP_PATH)]:
92	    sas.saslib(lib, engine=f'"{path}"')

31   
32   libname MIS "/exdwh/host/mis/D2026"  ;
NOTE: Libref MIS was successfully assigned as follows: 
      Engine:        V9 
      Physical Name: /exdwh/host/mis/D2026
33   
93	    print(f"  libname {lib:<5} -> {path}")
  libname MIS   -> /exdwh/host/mis/D2026

35   
36   libname MISQ "/host_pq/mis/input/depe"  ;
NOTE: Libref MISQ was successfully assigned as follows: 
      Engine:        V9 
      Physical Name: /host_pq/mis/input/depe
37   
  libname MISQ  -> /host_pq/mis/input/depe

39   
40   libname TEMP "/host_pq/mis/input/depe"  ;
NOTE: Libref TEMP refers to the same physical library as MISQ.
NOTE: Libref TEMP was successfully assigned as follows: 
      Engine:        V9 
      Physical Name: /host_pq/mis/input/depe
41   
  libname TEMP  -> /host_pq/mis/input/depe
94	rc = sas.submit("""
95	tbl = rc.get('TABLE')
96	if tbl is not None and len(tbl) > 0:
97	def _rules_to_pairs(format_name, library):
98	SAPROD_DF  = pl.DataFrame(_rules_to_pairs('SAPROD',  PBBDPFMT),
99	    rules = library.FORMATS[format_name]['rules']
100	    return [(lo, label) for lo, hi, *_rest, label, _opts in rules
101	            if isinstance(lo, int) and isinstance(hi, int) and lo == hi]
102	                          schema={'PRODUCT': pl.Int64, 'SAPROD':  pl.String}, orient='row')
103	CAPROD_DF  = pl.DataFrame(_rules_to_pairs('CAPROD',  PBBDPFMT),
104	                          schema={'PRODUCT': pl.Int64, 'CAPROD':  pl.String}, orient='row')
105	FDPRODD_DF = pl.DataFrame(_rules_to_pairs('FDPRODD', PBBDPFMT),
106	                          schema={'PRODUCT': pl.Int64, 'FDPRODD': pl.String}, orient='row')
107	ODPROD_DF  = pl.DataFrame(_rules_to_pairs('ODPROD',  PBBLNFMT),
108	                          schema={'PRODUCT': pl.Int64, 'ODPROD':  pl.String}, orient='row')
109	print("\n" + "=" * 70)

======================================================================
110	print("PHASE 1: DuckDB reads and enriches")
PHASE 1: DuckDB reads and enriches
111	print("=" * 70)
======================================================================
112	t0 = time.time()
113	con = duckdb.connect()
114	con.execute("PRAGMA threads=8;")
115	con.execute("PRAGMA memory_limit='8GB';")
116	con.execute(f"PRAGMA temp_directory='{TEMP_PATH}';")
117	con.register('saprod_lkp',  SAPROD_DF.to_arrow())
118	con.register('caprod_lkp',  CAPROD_DF.to_arrow())
119	con.register('fdprodd_lkp', FDPRODD_DF.to_arrow())
120	con.register('odprod_lkp',  ODPROD_DF.to_arrow())
121	ACE_LIST = ','.join(str(p) for p in ACE_PRODUCTS)
122	enrich_sql = f"""
123	        DATE '{reptdate.isoformat()}' AS REPTDATE,
124	    FROM read_parquet('{INPUT_FILE}')
125	        CASE WHEN OPEN_YEAR = {reptyear} AND CLOSEDT = 0 THEN 1 ELSE 0 END AS ACCYTD
126	            WHEN PRODUCT IN ({ACE_LIST}) THEN
127	con.execute(enrich_sql)
128	print(f"  Enriched table created  ({time.time()-t0:.1f}s)")
  Enriched table created  (5.2s)
129	print("\n" + "=" * 70)

======================================================================
130	print("PHASE 1A: Export DYDP to CSV via DuckDB")
PHASE 1A: Export DYDP to CSV via DuckDB
131	print("=" * 70)
======================================================================
132	t0 = time.time()
133	con.execute(f"""
134	) TO '{DYDP_CSV}' (HEADER, DELIMITER ',')
135	print(f"  âœ“ CSV: {DYDP_CSV}  ({time.time()-t0:.1f}s, {os.path.getsize(DYDP_CSV)/1e6:.1f} MB)")
  âœ“ CSV: /host_pq/mis/input/depe/DYDP_import.csv  (7.3s, 841.5 MB)
136	print("\n" + "=" * 70)

======================================================================
137	print("PHASE 1B: Summary aggregates in DuckDB")
PHASE 1B: Summary aggregates in DuckDB
138	print("=" * 70)
======================================================================
139	t0 = time.time()
140	ddmv_pl = con.execute("""
141	dyposn_pl = con.execute(f"""
142	    SELECT DATE '{reptdate.isoformat()}' AS REPTDATE,
143	        COALESCE(SUM(CASE WHEN DEPTYPE='S' AND CURBAL>=0 AND PRODUCT IN ({ACE_LIST}) THEN CURBAL END), 0) AS ACESA,
144	        COALESCE(SUM(CASE WHEN DEPTYPE IN ('D','N') AND CURBAL>=0 AND PRODUCT IN ({ACE_LIST}) THEN CURBAL END), 0) AS ACECA,
145	dyibu_pl = con.execute("""
146	dymvnt_pl = con.execute(f"""
147	              (ABS(MOVEMENT) >= 100000 AND PRODUCT IN ({ACE_LIST}))
148	dybrdp_pl = con.execute("""
149	dyddcr_pl = con.execute(f"""
150	          AND PRODUCT NOT IN ({ACE_LIST})
151	dydps_pl = con.execute(f"""
152	    WHERE DPTYPE='S' AND PRODUCT NOT IN ({ACE_LIST}) AND PRODCD='42120'
153	dyace_pl = con.execute(f"""
154	    WHERE DPTYPE='D' AND PRODUCT IN ({ACE_LIST})
155	if is_weekly_or_monthend:
156	    sdrnge_pl = con.execute(f"""
157	                    ELSE LEAST({MAXAGE}, GREATEST({AGEBELOW},
158	                        {reptyear} - CAST(SUBSTR(REGEXP_REPLACE(CAST(BDATE AS VARCHAR), '[^0-9]', '', 'g'), 1, 4) AS BIGINT)))
Traceback (most recent call last):
  File "/sas/pythonITD/mis/Job/EIBDDEPE.py", line 444, in <module>
    sdrnge_pl = con.execute(f"""
_duckdb.BinderException: Binder Error: Column "RACE" referenced that exists in the SELECT clause - but this column cannot be referenced before it is defined
SAS Connection terminated. Subprocess id was 3495350

Total time elapsed : 00:00:21
Program end : 2026/12/16 10:03:08

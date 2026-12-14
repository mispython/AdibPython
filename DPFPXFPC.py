****************************************************
* Job:      EIFFTXT1                               *
* Location: /sas/pythonITD/mis/Job                 *
*                                                  *
* Modified: Friday, November 27, 2026, 07:31:14 PM *
****************************************************
Program start : 2026/12/02 07:10:31

1	"""
2	import gc
3	import os
4	import re
5	import sys
6	import time
7	from datetime import datetime, timedelta, date
8	from pathlib import Path
9	import polars as pl
10	import pyreadstat
11	try:
12	    import psutil
13	    def _rss_mb():
14	try:
15	    import saspy
16	    _SASPY_OK = True
17	from PBBLNFMT import (
18	try:
19	    from PBBELF import LIBRARY_PATHS, format_ddmmyy10, format_mmddyy10
20	except ImportError:
21	    def format_ddmmyy10(d):
22	    def format_mmddyy10(d):
23	HPD = HP_ACTIVE
24	RSS_GUARD_MB = 24000
25	EXPECTED_LEN = 797
26	EXCLUDED_LOANTYPES = [983, 993, 678, 679, 698, 699]
27	EXCLUDED_ENTITY_CD = 'PIBB'       # LNNOTE: WHERE ENTITY_CD != 'PIBB'
28	PATH_LN_NOTE = Path('/sas/ln/dwh/enrichment/enrh_ln_note.sas7bdat')
29	PATH_IIS     = Path('/exdwh/host/ln/npl_hp_sasdata/pibb/woff/iis.sas7bdat')
30	PATH_SP2     = Path('/exdwh/host/ln/npl_hp_sasdata/pibb/woff/sp2.sas7bdat')
31	PATH_CNAME   = Path('/dwh/rsd_cis/loan.sas7bdat')
32	PATH_LIAB    = Path('/sas/ln/dwh/staging/stg_ln_liabfile.sas7bdat')
33	PATH_LIST    = Path('/exdwh/host/ln/npl_hp_sasdata/pibb/woff/list.sas7bdat')
34	OUTPUT_DIR   = Path('/host_pq/mis/output/report/wofftxt_conv')
35	OUTPUT_FILE  = OUTPUT_DIR / 'wofftext.txt'
36	OUTPUT_FILE1 = OUTPUT_DIR / 'wofftex1.txt'
37	OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
38	reptdate = datetime.now().date() - timedelta(days=1)
39	day = reptdate.day
40	if   day == 8:  wk, wk1 = '1', '4'
41	elif day == 15: wk, wk1 = '2', '1'
42	elif day == 22: wk, wk1 = '3', '2'
43	else:           wk, wk1 = '4', '3'
44	mm, mm1 = reptdate.month, (reptdate.month - 1 if reptdate.month > 1 else 12)
45	nowk, nowks, nowk1 = wk, '4', wk1
46	reptmon, reptmon1  = f'{mm:02d}', f'{mm1:02d}'
47	reptyear = f'{reptdate.year % 100:02d}'
48	rdate    = reptdate.strftime('%d/%m/%y')
49	PATH_CCRIS = Path(
50	    f'/dwh/iccc_srb/'
51	    f'credmsubac{reptmon}{reptyear}.sas7bdat'
52	PATH_SASLN = Path(
53	    f'/dwh/dwh_m/tempsource/ln/'
54	    f'loan{reptmon1}{nowks}.sas7bdat'
55	print(f"\n{'='*60}\nBad Debt Write-Off List (Conventional Banking)\n{'='*60}")

============================================================
Bad Debt Write-Off List (Conventional Banking)
============================================================
56	print(f"Report Date: {reptdate.strftime('%d/%m/%Y')}  "
57	      f"Week: {nowk}  Prev Month: {reptmon1}")
Report Date: 01/12/2026  Week: 4  Prev Month: 11
58	print(f"Output Dir : {OUTPUT_DIR}")
Output Dir : /host_pq/mis/output/report/wofftxt_conv
59	print(f"RIND: D  BIZTYPE: C")
RIND: D  BIZTYPE: C
60	print(f"{'='*60}\n")
============================================================

61	    '001': 'PROFESSIONAL', '002': 'BUSINESSMAN', '003': 'SELF EMPLOYED',
62	    '004': 'EMPLOYEE - PRIVATE', '005': 'EMPLOYEE - GOVERNMENT',
63	    '006': 'RETIRED', '999': 'OTHERS',
64	OCCUPFMT = {
65	    'B': 'BUSINESS', 'G': 'GOVERNMENT', 'C': 'CORPORATE',
66	    'I': 'INDIVIDUAL', '  ': 'NOT SPECIFIED',
67	BGCFMT = {
68	def get_delq_desc(d):  return format_delqdes(d) if d else 'NO LEGAL ACTION TAKEN'
69	def get_occup_desc(o): return OCCUPFMT.get(o if o else '999', 'OTHERS')
70	def get_bgc_desc(b):   return BGCFMT.get(b if b else '  ', 'NOT SPECIFIED')
71	def get_branch_name(code):
72	def read_full(path, columns=None):
73	                              excluded_entity_cd=EXCLUDED_ENTITY_CD,
74	                              max_mb=RSS_GUARD_MB):
75	def read_lnnote_full_filtered(path, columns, excluded_loantypes,
76	def standardize_schema(df, schema):
77	def empty_df(schema):
78	def align(df, cols):
79	def calc_mthpdue(days):
80	def decode_z11_mmddyy(v):
81	def fmt_mmddyy10(d):
82	def _safe_float(s, default=0.0):
83	_SAS_SESSION = None
84	def get_sas_session():
85	def write_sas7bdat_saspy(df, table_name, libref='NPLOUT'):
86	NPL_COLS = ['NAME', 'ACCTNO', 'NOTENO', 'IIS', 'OI', 'TOTIIS', 'SP', 'MARKETVL', 'BRANCH']
87	print(f"STEP 1: Reading NPLA (BORSTAT='A', LOANTYPE NOT IN excluded, "
88	      f"ENTITY_CD != '{EXCLUDED_ENTITY_CD}')...")
STEP 1: Reading NPLA (BORSTAT='A', LOANTYPE NOT IN excluded, ENTITY_CD != 'PIBB')...
89	start_total = time.time()
90	loan_columns = [
91	df_npla_raw = read_lnnote_full_filtered(
92	    PATH_LN_NOTE, columns=loan_columns, excluded_loantypes=EXCLUDED_LOANTYPES,
93	    excluded_entity_cd=EXCLUDED_ENTITY_CD)
94	    path = Path(path)
95	    if not path.exists():
96	    rss_start = _rss_mb()
97	        return psutil.Process(os.getpid()).memory_info().rss / 1024**2
98	    if rss_start > max_mb:
99	    t0 = time.time()
100	    print(f"  Reading FULL {path.name} ({len(columns)} cols)...", flush=True)
  Reading FULL enrh_ln_note.sas7bdat (44 cols)...
101	    df, _ = pyreadstat.read_sas7bdat(str(path), usecols=columns)
102	    print(f"  Loaded {len(df):,} rows in {time.time()-t0:.1f}s  "
103	          f"RSS {_rss_mb():.0f}MB", flush=True)
  Loaded 8,195,852 rows in 236.5s  RSS 5292MB
104	    if _rss_mb() > max_mb:
105	    p = pl.from_pandas(df)
106	    del df
107	    gc.collect()
108	    print(f"  Converted to Polars, RSS {_rss_mb():.0f}MB", flush=True)
  Converted to Polars, RSS 4230MB
109	    p = p.with_columns([
110	        pl.col('BORSTAT').cast(pl.Utf8).str.strip_chars(),
111	        pl.col('ENTITY_CD').cast(pl.Utf8).str.strip_chars().fill_null(''),
112	        (pl.col('BORSTAT') == 'A') &
113	        (~pl.col('LOANTYPE').is_in(excluded_loantypes)) &
114	        (pl.col('ENTITY_CD') != excluded_entity_cd)
115	    print(f"  Filtered to {p.height:,} rows, RSS {_rss_mb():.0f}MB", flush=True)
  Filtered to 1,458 rows, RSS 738MB
116	    return p
117	if df_npla_raw.height == 0:
118	print(f"  NPLA survivors: {df_npla_raw.height:,}")
  NPLA survivors: 1,458
119	df_npla_raw = standardize_schema(df_npla_raw, {
120	    'ACCTNO': pl.Float64, 'NOTENO': pl.Float64,
121	    'FEEDUE': pl.Float64, 'FEEDUEMS': pl.Float64, 'FEEAMT16': pl.Float64,
122	    'MARKETVL': pl.Float64, 'NTBRCH': pl.Float64, 'LOANTYPE': pl.Float64,
123	    if df is None or df.height == 0:
124	    exprs = [pl.col(c).cast(dt) for c, dt in schema.items() if c in df.columns]
125	    return df.with_columns(exprs) if exprs else df
126	branch_vals = []
127	for n in df_npla_raw['NTBRCH'].to_list():
128	    if n is None:
129	        try:
130	            c = int(n) if isinstance(n, float) else n
131	            branch_vals.append(f"{get_branch_name(c)} {int(c):03d}")
132	    m = {1:'HQ',2:'KL',3:'PJ',4:'JB',5:'PG',6:'IP',7:'KK',8:'KU',9:'MK',10:'SB'}
133	    return m.get(code, 'BR')
134	df_npla = (df_npla_raw
135	               pl.Series('BRANCH', branch_vals),
136	               pl.lit(0.0).alias('IIS'),
137	               (pl.col('FEEDUE').fill_null(0) - pl.col('FEEDUEMS').fill_null(0)).alias('OI'),
138	               (pl.lit(0.0) + (pl.col('FEEDUE').fill_null(0) - pl.col('FEEDUEMS').fill_null(0))).alias('TOTIIS'),
139	               (pl.col('FEEDUEMS').fill_null(0) + pl.col('FEEAMT16').fill_null(0)).alias('SP'),
140	           .with_columns([
141	           .select(NPL_COLS))
142	print(f"  NPLA ready: {df_npla.height:,} rows\n")
  NPLA ready: 1,458 rows

143	print("STEP 2: IIS / SP2...")
STEP 2: IIS / SP2...
144	_iis_cols = ['ACCTNO','NOTENO','NAME','IIS','OI','TOTIIS','SP','MARKETVL','BRANCH']
145	df_iis = read_full(PATH_IIS, columns=_iis_cols)
146	    path = Path(path)
147	    if not path.exists():
148	    t0 = time.time()
149	    print(f"  Reading: {path.name}", end="", flush=True)
  Reading: iis.sas7bdat150	    try:
151	        df, _ = pyreadstat.read_sas7bdat(str(path), usecols=columns or None)
152	        print(f" - {len(df):,} rows, {time.time()-t0:.1f}s")
 - 135,279 rows, 0.5s
153	        return pl.from_pandas(df) if len(df) else None
154	df_sp  = read_full(PATH_SP2, columns=_iis_cols)
  Reading: sp2.sas7bdat - 135,279 rows, 0.5s
155	if df_iis is not None:
156	    df_iis = standardize_schema(df_iis, {'ACCTNO':pl.Float64,'NOTENO':pl.Float64,
157	        'IIS':pl.Float64,'OI':pl.Float64,'TOTIIS':pl.Float64,'SP':pl.Float64,
158	        'MARKETVL':pl.Float64}).unique(subset=['ACCTNO','NOTENO'])
159	if df_sp is not None:
160	    df_sp = standardize_schema(df_sp, {'ACCTNO':pl.Float64,'NOTENO':pl.Float64,
161	        'IIS':pl.Float64,'OI':pl.Float64,'TOTIIS':pl.Float64,'SP':pl.Float64,
162	        'MARKETVL':pl.Float64}).unique(subset=['ACCTNO','NOTENO'])
163	print(f"  IIS: {df_iis.height if df_iis is not None else 0:,}  "
164	      f"SP2: {df_sp.height if df_sp is not None else 0:,}")
  IIS: 135,279  SP2: 135,279
165	if df_iis is not None and df_sp is not None and df_iis.height == df_sp.height:
166	    print(f"  WARNING: IIS and SP2 have identical row counts ({df_iis.height:,}). "
167	          f"Verify: {PATH_IIS.name} vs {PATH_SP2.name}")
  WARNING: IIS and SP2 have identical row counts (135,279). Verify: iis.sas7bdat vs sp2.sas7bdat
168	if df_iis is not None and df_sp is not None and df_iis.height and df_sp.height:
169	    overlap = [c for c in df_iis.columns
170	               if c in df_sp.columns and c not in ('ACCTNO','NOTENO')]
171	    df_npl_data = (df_sp.join(df_iis, on=['ACCTNO','NOTENO'], how='full', suffix='_iis')
172	                        .with_columns([pl.coalesce([pl.col(f'{c}_iis'), pl.col(c)]).alias(c)
173	                                       for c in overlap])
174	                        .select(NPL_COLS))
175	del df_iis, df_sp
176	gc.collect()
177	print("\nSTEP 3: Combine NPL...")

STEP 3: Combine NPL...
178	df_npla     = align(df_npla,     NPL_COLS)
179	    for c in cols:
180	        if c not in df.columns:
181	    return df.select(cols)
182	df_npl_data = align(df_npl_data, NPL_COLS)
183	df_npla = standardize_schema(df_npla, {
184	    'ACCTNO':pl.Float64,'NOTENO':pl.Float64,'IIS':pl.Float64,
185	    'OI':pl.Float64,'TOTIIS':pl.Float64,'SP':pl.Float64,'MARKETVL':pl.Float64,
186	df_npl_data = standardize_schema(df_npl_data, {
187	    'ACCTNO':pl.Float64,'NOTENO':pl.Float64,'IIS':pl.Float64,
188	    'OI':pl.Float64,'TOTIIS':pl.Float64,'SP':pl.Float64,'MARKETVL':pl.Float64,
189	if df_npl_data.height > 0:
190	    df_npl = pl.concat([df_npla, df_npl_data], how='vertical')
191	df_npl = (df_npl
192	              pl.col('MARKETVL').fill_null(0).round(2),
193	              pl.col('BRANCH').str.slice(3, 4).alias('BRNO'),
194	              pl.col('BRANCH').str.slice(0, 3).alias('BRABBR'),
195	          .with_columns([
196	          .unique(subset=['ACCTNO','NOTENO'], keep='first'))
197	del df_npl_data
198	gc.collect()
199	print(f"  NPL combined: {df_npl.height:,}\n")
  NPL combined: 136,737

200	print("STEP 4: CCRIS (CREDMSUBAC)...")
STEP 4: CCRIS (CREDMSUBAC)...
201	    PATH_CCRIS,
202	    PATH_CCRIS.with_name(f'CREDMSUBAC{reptmon}{reptyear}.sas7bdat'),
203	    PATH_CCRIS.with_name(f'credmsubac{reptmon}0{reptyear}.sas7bdat'),
204	    PATH_CCRIS.with_name(f'CREDMSUBAC{reptmon}0{reptyear}.sas7bdat'),
205	ccris_paths = [
206	df_credsub = None
207	for p in ccris_paths:
208	    df_credsub = read_full(p)
209	        print(f"  WARNING: missing {path}")
  WARNING: missing /dwh/iccc_srb/credmsubac1226.sas7bdat
210	        return None
211	    if df_credsub is not None:
  WARNING: missing /dwh/iccc_srb/CREDMSUBAC1226.sas7bdat
  WARNING: missing /dwh/iccc_srb/credmsubac12026.sas7bdat
  WARNING: missing /dwh/iccc_srb/CREDMSUBAC12026.sas7bdat
212	if df_credsub is not None and df_credsub.height:
213	    df_credsub = empty_df({'ACCTNO':pl.Float64,'NOTENO':pl.Float64,
214	                           'DAYS':pl.Float64,'FACILITY':pl.Utf8})
215	    return pl.DataFrame(schema=schema)
216	print(f"  CCRIS: {df_credsub.height:,}\n")
  CCRIS: 0

217	print("STEP 5: Filtering HPD loan types...")
STEP 5: Filtering HPD loan types...
218	if 'LOANTYPE' in df_npla_raw.columns:
219	    df_loan_src = (df_npla_raw
220	                   .select(['ACCTNO','NOTENO','LOANTYPE'])
221	                   .unique(subset=['ACCTNO','NOTENO'])
222	                   .filter(pl.col('LOANTYPE').is_in(HPD)))
223	print(f"  HPD rows: {df_loan_src.height:,}\n")
  HPD rows: 1,458

224	print("STEP 6: MERGE NPL / CREDSUB / LOAN...")
STEP 6: MERGE NPL / CREDSUB / LOAN...
225	df_loan = df_npl.clone()
226	if df_credsub.height > 0:
227	    df_loan = df_loan.with_columns([
228	        pl.lit(None).cast(pl.Float64).alias('DAYS'),
229	        pl.lit(None).cast(pl.Utf8).alias('FACILITY'),
230	del df_credsub
231	gc.collect()
232	if df_loan_src.height > 0:
233	    ov = [c for c in df_loan_src.columns
234	          if c in df_loan.columns and c not in ('ACCTNO','NOTENO')]
235	    df_loan = (df_loan.join(df_loan_src, on=['ACCTNO','NOTENO'], how='left', suffix='_loan')
236	                      .with_columns([pl.coalesce([pl.col(f'{c}_loan'), pl.col(c)]).alias(c)
237	                                     for c in ov]))
238	del df_loan_src
239	gc.collect()
240	print("STEP 7: Derived fields...")
STEP 7: Derived fields...
241	extra_cols = ['ACCTNO','NOTENO','FEETOTAL','NFEEAMT5','FEEAMT3','FEETOT2',
242	avail = [c for c in extra_cols if c in df_npla_raw.columns]
243	df_extra = df_npla_raw.select(avail).unique(subset=['ACCTNO','NOTENO'])
244	for c in ('FEETOTAL','NFEEAMT5','FEEAMT3','FEETOT2','FEEAMTA','FEEAMT5',
245	    if c in df_extra.columns:
246	        df_extra = df_extra.with_columns(pl.col(c).cast(pl.Float64))
247	ov = [c for c in df_extra.columns
248	      if c in df_loan.columns and c not in ('ACCTNO','NOTENO')]
249	df_loan = (df_loan.join(df_extra, on=['ACCTNO','NOTENO'], how='left', suffix='_x')
250	                  .with_columns([pl.coalesce([pl.col(f'{c}_x'), pl.col(c)]).alias(c)
251	                                 for c in ov]))
252	del df_extra, df_npla_raw
253	gc.collect()
254	for c in ('FEETOTAL','NFEEAMT5','FEEAMT3','FEETOT2','FEEAMTA','FEEAMT5',
255	    if c not in df_loan.columns:
256	df_loan = df_loan.with_columns(
257	    (pl.col('FEETOTAL').fill_null(0) + pl.col('NFEEAMT5').fill_null(0)).alias('POSTAMT'))
258	df_loan = df_loan.with_columns(
259	    (pl.col('FEEAMT3').fill_null(0) - pl.col('POSTAMT')).alias('OTHERAMT'))
260	df_loan = df_loan.with_columns(
261	    (pl.col('FEETOT2').fill_null(0) - pl.col('FEEAMTA').fill_null(0) + pl.col('FEEAMT5').fill_null(0)).alias('OIFEEAMT'))
262	df_loan = df_loan.with_columns(
263	    pl.when(pl.col('ECSRRSRV').is_null() | (pl.col('ECSRRSRV') <= 0))
264	      .then(0.0).otherwise(pl.col('ECSRRSRV')).alias('ECSRRSRV'))
265	df_loan = df_loan.with_columns(
266	    pl.when(pl.col('ECSRRSRV') > 0).then(pl.lit('Y')).otherwise(pl.lit('N')).alias('ECSRIND'))
267	df_loan = df_loan.with_columns([
268	    pl.col('MATUREDT').map_elements(decode_z11_mmddyy, return_dtype=pl.Date).alias('_MATD'),
269	    pl.col('LASTTRAN').map_elements(decode_z11_mmddyy, return_dtype=pl.Date).alias('_LASTD'),
270	    pl.col('BIRTHDT').map_elements(decode_z11_mmddyy, return_dtype=pl.Date).alias('_DOBD'),
Traceback (most recent call last):
  File "/sas/pythonITD/mis/Job/EIFFTXT1.py", line 557, in <module>
    df_loan = df_loan.with_columns([
  File "/sas/pythonITD/mis/lib64/python3.9/site-packages/polars/dataframe/frame.py", line 9141, in with_columns
    return self.lazy().with_columns(*exprs, **named_exprs).collect(_eager=True)
  File "/sas/pythonITD/mis/lib64/python3.9/site-packages/polars/lazyframe/frame.py", line 2032, in collect
    return wrap_df(ldf.collect(callback))
polars.exceptions.SchemaError: expected output type 'Date', got 'Float64'; set `return_dtype` to the proper datatype

Total time elapsed : 00:04:34
Program end : 2026/12/02 07:15:05

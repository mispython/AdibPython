******************************************************
* Job:      EIBDLCRM                                 *
* Location: /sas/pythonITD/mis/Job                   *
*                                                    *
* Modified: Thursday, December 24, 2026, 06:56:30 PM *
******************************************************
Program start : 2026/12/24 18:57:24

1	"""
2	import os
3	import re
4	import sys
5	import math
6	import argparse
7	import calendar
8	import traceback
9	from collections import defaultdict
10	from pathlib import Path
11	from datetime import date, datetime, timedelta
12	import polars as pl
13	import pyreadstat
14	import KALMLIQ
15	from KALMLIQ import build_kalmliq, _parse_date
16	from PBLCRFMT import (lcrcdequ_fmt, lcrcdmni_fmt, lcrcdmniopr_fmt, lcrcdgl_fmt,
17	from PBBELF import format_ctype
18	TEST_MODE = os.environ.get('LCR_TEST', '0') == '1'
19	ALLOW_TEST_FALLBACK = TEST_MODE          # newest-file fallback when dated file missing
20	DCI_TEST_IGNORE_DATES = TEST_MODE        # skip "live on report date" filter for DCI
21	    'lcr':    '/exdwh/host/lcr/d_sasdata',
22	    'lcrm':   '/exdwh/host/lcr',        # not read by this program yet
23	    'cisdp':  '/dwh/rsd_cis',
24	    'cisca':  '/dwh/rsd_cis',
25	    'cis':    '/host_pq/cis/parquet',
26	    'dciwh':  '/dwh/dci',
27	    'equa':   '/dwh/eq_d',
28	    'bnmk':   '/exdwh/host/kapiti/sasdata_dly',
29	    'list':   '/exdwh/host/lcr/listdata',
30	    'templ':  '/host_pq/mis/input/textfile',
31	    'walk':  '/host_pq/dwh/input/GL',
32	    'output': '/host_pq/mis/output/report/lcr',
33	PATHS = {
34	PATHS = {k: v.strip().rstrip('/') + '/' for k, v in PATHS.items()}
35	CIS_PARQUET_ROOT = PATHS['cis']                      # .../year=YYYY/month=MM/day=DD/CIS_CUST_DAILY.parquet
36	    'cisdp': ['cisr1sa', 'cisr1fd'],                 # CISDP = SA + FD
37	    'cisca': ['cisr1ca'],                            # CISCA = CA
38	CIS_DEPOSIT_SOURCES = {                              # PATHS key -> dated file prefixes
39	WALK_PATTERN = 'DAILY_NLF_{yyyy}{mm}{dd}'            # flat file, no extension
40	inst = 'PBB'                                         # &INST
41	CONVERT_TREASURY_TO_MYR = False
42	    '08': [76, 77, 78, 95, 96],
43	    '19': [41, 42, 43, 44, 46, 47, 48, 49, 51, 52, 53, 54, 65, 66, 67, 68, 69],
44	    '29': [0, 45, 57, 59, 60, 61, 62, 63, 64, 75, 79, 85, 86, 87, 88, 89, 98, 99],
45	    '39': [1, 71, 72, 73, 74, 90, 91, 92],
46	    '49': [2, 3, 7, 12, 81, 82, 83, 84],
47	    '59': [4, 5, 6, 13, 20] + list(range(30, 41)) + [17],
48	cust_map = {
49	CUST_OF = {code: cat for cat, codes in cust_map.items() for code in codes}
50	SPECIAL_39 = {'KWSP', 'KWAP', 'KWAN', 'LEMTAB'}
51	SPECIAL_49 = {'AIM', 'PBL', 'PBLEUR', 'PBLNID', 'PBLUSD', 'PIVMYR', 'IPBB'}
52	SPECIAL_CUSTNO_39 = {4391161, 2115999, 12579649, 13468207, 14300254,
53	EXCLUDE_CUSTNO = {14094942, 16557696, 3728510, 11335374, 16265490,
54	PRODUCT_SIGN_R = {106, 151, 158, 97, 164, 201, 215}
55	INTPLAN_SIGN_R = (set(range(400, 420)) | set(range(600, 659)) | set(range(720, 741)) |
56	                  set(range(864, 891)) | set(range(941, 968)))
57	FX_RATES_ARE_PLACEHOLDER = True
58	    'MYR': 1.0, 'USD': 4.0, 'SGD': 3.0, 'HKD': 0.5, 'AUD': 3.0,
59	    'JPY': 0.03, 'XAU': 200.0, 'GBP': 5.0, 'EUR': 4.5, 'CNY': 0.6,
60	FX_RATES = {
61	SAS_EPOCH = date(1960, 1, 1)
62	def require(cond, msg):
63	def _txt(v):
64	def _key(v):
65	def _int_or_none(v):
66	def cust_category(code):
67	def sas_date_to_pydate(val):
68	def years_ge_1(d0, d1):
69	def sas_round_k(x):
70	def _normalize_columns(df):
71	def warn_missing_columns(df, expected, context):
72	def read_sas_file(filepath, columns=None):
73	def list_ci(folder, regex):
74	def find_dated(folder, exact_name, fallback_regex=None):
75	def col_list(df, name):
76	def _read_sas_kapiti_sas7bdat(path):
77	KALMLIQ._read_sas_kapiti = _read_sas_kapiti_sas7bdat
78	def get_report_date(override=None):
79	def calculate_remaining_months(matdt, reptdate, days_in_month):
80	def read_walk_file(filepath):
81	def read_templ_file(filepath):
82	def read_walk_and_templ(rep_date):
83	def process_dci(rep_date):
84	def process_utsas(rep_date):
85	def process_cis_equity(rep_date):
86	def process_core_banking(rep_date):
87	def process_cis_info(rep_date):
88	def process_ecp():
89	def find_kapiti_file(prefix, rep_date):
90	def ktbl_to_records(ktbl, rep_date):
91	def build_utsas_dict(utsas_records, cis_dict):
92	def build_enhanced_treasury(all_treasury, utsas_dict):
93	def enhance_banking(banking_records, cis_info, ecp_dict, rep_date, toticeq_fn):
94	def apply_insurance_split(records):
95	def apply_fd_step(records):
96	def _v(prefix):
97	COLS = (['FD95311RM1', 'FD95311RM2', 'FD95311RM', 'FD96311FX1', 'FD96311FX2', 'FD96311FX',
98	        + _v('NID95840') + _v('IBB9X810') + _v('DCI9X329') + _v('IBR95820') + _v('BAP95850')
99	    return [f'{prefix}V{i}' for i in range(1, 7)] + [prefix]
100	        + ['OTHSOURCE', 'TOTALV1', 'TOTALDP', 'FDPLEDGE1', 'FDPLEDGE2', 'FXPLEDGE1', 'FXPLEDGE2'])
101	    ('STD95830',  ['STD95830V1', 'STD95830V2']),
102	    ('STD95830Q', ['STD95830Q1', 'STD95830Q2']),
103	    ('NID95840',  [f'NID95840V{i}' for i in range(1, 7)]),
104	    ('IBB9X810',  [f'IBB9X810V{i}' for i in range(1, 7)]),
105	    ('DCI9X329',  [f'DCI9X329V{i}' for i in range(1, 7)]),
106	    ('IBR95820',  [f'IBR95820V{i}' for i in range(1, 7)]),
107	    ('BAP95850',  [f'BAP95850V{i}' for i in range(1, 7)]),
108	DERIVED_SUMS = [
109	def build_deposit_cells(banking_rows, treasury_rows):
110	def build_fdhold(rows):
111	def build_gl(walk_records):
112	def _sum(*vals):
113	def assemble_rows(cells, fdp, gl):
114	def write_lcr_report(rows, templ, rep_date):
115	def check_paths():
116	def main(date_override=None):
117	if __name__ == "__main__":
118	    ap = argparse.ArgumentParser(description="BNM LCR report (Conventional)")
119	    ap.add_argument('--date', help="report date YYYY-MM-DD (default: today - 1)")
120	    args = ap.parse_args()
121	    try:
122	        sys.exit(main(args.date))
123	    print("=" * 60)
============================================================
124	    print("EIBDLCRM - BNM LCR Reporting (Conventional Banking)")
EIBDLCRM - BNM LCR Reporting (Conventional Banking)
125	    print("=" * 60)
============================================================
126	    if TEST_MODE:
127	    if FX_RATES_ARE_PLACEHOLDER:
128	        print("*** WARNING: FX_RATES are placeholders - DCI and gold amounts are NOT real ***")
*** WARNING: FX_RATES are placeholders - DCI and gold amounts are NOT real ***
129	    check_paths()
130	    Path(PATHS['output']).mkdir(parents=True, exist_ok=True)
131	    missing = [f"{k}: {p}" for k, p in PATHS.items()
132	               if k not in ('output', 'lcrm') and not os.path.isdir(p)]
133	    if missing:
134	    rep_date = get_report_date(date_override)
135	    override = override or os.environ.get('LCR_REPTDATE')
136	    if override:
137	        reptdate = date.today() - timedelta(days=1)
138	    day = reptdate.day
139	    nowk = '1' if day <= 8 else '2' if day <= 15 else '3' if day <= 22 else '4'
140	    dim = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
141	    if calendar.isleap(reptdate.year):
142	        'date': reptdate, 'nowk': nowk,
143	        'mon': f"{reptdate.month:02d}", 'day': f"{reptdate.day:02d}",
144	        'rdate': reptdate.strftime('%d%m%y'), 'rptdt': reptdate.strftime('%y%m%d'),
145	        'year': reptdate.year, 'month': reptdate.month, 'day_of_month': day,
146	        'days_in_month': dim,
147	    return {
148	    print(f"\nReport Date: {rep_date['date'].strftime('%d/%m/%Y')}   "
149	          f"Week: {rep_date['nowk']}   Month: {rep_date['mon']}")

Report Date: 23/12/2026   Week: 4   Month: 12
150	    print(f"K1/K3: k1tbl{rep_date['mon']}{rep_date['nowk']} / k3tbl{rep_date['mon']}{rep_date['nowk']} (.sas7bdat)")
K1/K3: k1tbl124 / k3tbl124 (.sas7bdat)
151	    print(f"UTSAS: utms/utfx/utrp{rep_date['rptdt']}   DCI: dcid{rep_date['rptdt']}")
UTSAS: utms/utfx/utrp261223   DCI: dcid261223
152	    print("\n" + "=" * 60 + "\nLOADING INPUTS\n" + "=" * 60)

============================================================
LOADING INPUTS
============================================================
153	    print("\n1. WALK and TEMPL...")

1. WALK and TEMPL...
154	    walk_records, templ_records = read_walk_and_templ(rep_date)
155	    walk_records, templ_records = [], []
156	    walk_name = WALK_PATTERN.format(yyyy=rep_date['year'], mm=rep_date['mon'], dd=rep_date['day'])
157	    walk_fp = find_dated(PATHS['walk'], walk_name, r'^DAILY_NLF_?\d{8}$')
158	    try:
159	        files = os.listdir(folder)
160	    for f in files:
161	        if f.lower() == exact_name.lower():
162	            return os.path.join(folder, f)
163	    if require(walk_fp is not None, f"WALK file {walk_name} not found in {PATHS['walk']}"):
164	    if not cond:
165	    return bool(cond)
166	        print(f"    Using WALK file: {walk_fp}")
    Using WALK file: /host_pq/dwh/input/GL/DAILY_NLF_20261223
167	        walk_records = read_walk_file(walk_fp)
168	    records = []
169	    with open(filepath, 'r', errors='replace') as f:
170	        for line in f:
171	            line = line.rstrip('\r\n')
172	            if len(line) < 62:
173	            set_id = line[1:20].strip()
174	            amount_raw = line[41:61].strip()
175	            sign = line[61:62].strip()
176	            if not set_id:
177	            try:
178	                amount = float(amount_raw.replace(',', '')) if amount_raw else 0.0
179	            if sign == '':
180	                amount = -1 * amount
181	            records.append({'set_id': set_id, 'amount': amount, 'sign': sign,
182	                            'item': lcrcdgl_fmt(set_id).strip()})
183	                continue
184	            except ValueError:
185	                amount = 0.0
186	    print(f"    Read {len(records)} records from {os.path.basename(filepath)}")
    Read 73 records from DAILY_NLF_20261223
187	    return records
188	    templs = list_ci(PATHS['templ'], r'^PBB_TEMPL.*\.txt$')
189	    rx = re.compile(regex, re.I)
190	    try:
191	        return sorted(f for f in os.listdir(folder) if rx.match(f))
192	    if require(bool(templs), f"TEMPL.TXT not found in {PATHS['templ']}"):
193	        templ_records = read_templ_file(os.path.join(PATHS['templ'], templs[0]))
194	    records = []
195	    with open(filepath, 'r', errors='replace') as f:
196	        for line in f:
197	            line = line.rstrip('\r\n')
198	            if not line.strip():
199	            records.append({'item': line[0:5].strip(), 'idesc': line[7:127]})
200	    print(f"    Read {len(records)} records from {os.path.basename(filepath)}")
    Read 73 records from PBB_TEMPL.txt
201	    return records
202	    return walk_records, templ_records
203	    print("\n2. KALMLIQ (K1TBL + K3TBL)...")

2. KALMLIQ (K1TBL + K3TBL)...
204	    treasury_records = []
205	    k1_path = find_kapiti_file('k1tbl', rep_date)
206	    name = f"{prefix}{rep_date['mon']}{rep_date['nowk']}.sas7bdat"
207	    return find_dated(PATHS['bnmk'], name, rf'^{prefix}\d{{3}}\.sas7bdat$')
208	    k3_path = find_kapiti_file('k3tbl', rep_date)
209	    if require(k1_path is not None and k3_path is not None,
210	               f"K1TBL/K3TBL not found in {PATHS['bnmk']}"):
211	        ktbl, dist_summary = build_kalmliq(
212	            Path(k1_path), Path(k3_path), rep_date['date'],
213	            rep_date['year'], rep_date['month'], rep_date['day_of_month'],
214	            rep_date['days_in_month'], inst=inst)
    [_build_k1tbl] reading /exdwh/host/kapiti/sasdata_dly/k1tbl124.sas7bdat
215	    df, _ = pyreadstat.read_sas7bdat(str(path))
216	    pdf = pl.from_pandas(df)
217	    pdf = pdf.rename({c: c.upper() for c in pdf.columns if c != c.upper()})
218	    for c in ("GWMDT", "GWSDT", "MATDT", "ISSDT"):
219	        if c in pdf.columns and pdf[c].dtype in (pl.Float64, pl.Float32, pl.Int64, pl.Int32):
220	            pdf = pdf.with_columns(
221	                (pl.date(1960, 1, 1) +
222	                 pl.duration(days=pl.col(c).cast(pl.Int64, strict=False))).alias(c))
223	    print(f"    [sas7bdat reader] {Path(path).name}: {len(pdf):,} rows")
    [sas7bdat reader] k1tbl124.sas7bdat: 7,032 rows
224	    return pdf
    [_build_k1tbl] columns: ['REPTDATE', 'GWAB', 'GWAN', 'GWAS', 'GWAPP', 'GWACS', 'GWBALA', 'GWBALC', 'GWPAIA', 'GWPAIC', 'GWSHN', 'GWCTP', 'GWACT', 'GWACD', 'GWSAC', 'GWNANC', 'GWCNAL', 'GWCCY', 'GWCNAR', 'GWCNAP', 'GWDIAA', 'GWDIAC', 'GWCIAA', 'GWCIAC', 'GWRATD', 'GWRATC', 'GWDIPA', 'GWDIPC', 'GWCIPA', 'GWCIPC', 'GWPL1D', 'GWPL2D', 'GWPL1C', 'GWPL2C', 'GWPALA', 'GWPALC', 'GWDLP', 'GWDLR', 'GWSDT', 'GWRDT', 'GWRRT', 'GWPDT', 'GWPRT', 'GWPCM', 'GWMOTC', 'GWMRTC', 'GWMRT', 'GWMDT', 'GWMCM', 'GWMWM', 'GWMVT', 'GWMVTS', 'GWSRC', 'GWUC1', 'GWUC2', 'GWC2R', 'GWAMAP', 'GWEXR', 'GWOPT', 'GWOCY', 'GWCBD']
    [_build_k1tbl] rows: 7032
    [_build_k1tbl] GWMDT sample: [None, datetime.date(2026, 12, 24), datetime.date(2026, 12, 24)]
    [_build_k1tbl] GWMDT dtype: Date
    [_build_k1tbl] after filter GWMVT='P': 7013
    [_build_k1tbl] emitted rows: 4590
    [_build_k3tbl] reading /exdwh/host/kapiti/sasdata_dly/k3tbl124.sas7bdat
    [sas7bdat reader] k3tbl124.sas7bdat: 20,705 rows
    [_build_k3tbl] columns: ['REPTDATE', 'UTSTY', 'UTREF', 'UTDLP', 'UTDLR', 'UTSMN', 'UTCUS', 'UTCLC', 'UTCTP', 'UTFCV', 'UTIDT', 'UTLCD', 'UTNCD', 'UTMDT', 'UTCBD', 'UTCPR', 'UTQDS', 'UTPCP', 'UTAMOC', 'UTDPF', 'UTAICT', 'UTAICY', 'UTAIT', 'UTDPET', 'UTDPEY', 'UTDPE', 'UTASN', 'UTOSD', 'UTCA2', 'UTSAC', 'UTCNAP', 'UTCNAR', 'UTCNAL', 'UTCCY', 'UTAMTS', 'MATDT', 'ISSDT', 'DDATE', 'XDATE']
    [_build_k3tbl] rows: 20705
    [_build_k3tbl] MATDT sample: [None, datetime.date(2032, 7, 30), datetime.date(2028, 8, 7)]
    [_build_k3tbl] MATDT dtype: Date
    [_build_k3tbl] emitted rows: 1559
    [build_kalmliq] ktbl rows: 12298
    [sas7bdat reader] k1tbl124.sas7bdat: 7,032 rows
    [sas7bdat reader] k3tbl124.sas7bdat: 20,705 rows
225	        print(f"  KTBLALL rows: {len(ktbl):,}")
  KTBLALL rows: 12,298
226	        treasury_records = ktbl_to_records(ktbl, rep_date)
227	    records = []
228	    if ktbl is None or len(ktbl) == 0:
229	    reptdate, dim = rep_date['date'], rep_date['days_in_month']
230	    for r in ktbl.iter_rows(named=True):
231	        is_k1 = r.get('TBL') == '1'
232	        cur = (r.get('GWCCY') if is_k1 else r.get('UTCCY')) or 'MYR'
233	        amt = r.get('AMOUNT') or 0.0
234	        if CONVERT_TREASURY_TO_MYR:
235	        matdt = _parse_date(r.get('MATDT'))
236	        issdt = _parse_date(r.get('ISSDT'))
237	        if matdt is None or (matdt - reptdate).days < 8:
238	            remmth, rem30d = calculate_remaining_months(matdt, reptdate, dim)
239	    if matdt <= reptdate:
240	    rp_days = days_in_month[reptdate.month - 1]
241	    md_day = min(matdt.day, rp_days)
242	    remmth = ((matdt.year - reptdate.year) * 12 + (matdt.month - reptdate.month)
243	              + (md_day - reptdate.day) / rp_days)
244	    rem30d = (matdt - reptdate).days / 30
245	    return remmth, rem30d
246	        ori30d = (matdt - issdt).days / 30 if (matdt and issdt) else 0
247	        records.append({
248	            'src': 'k1tbl' if is_k1 else 'k3tbl',
249	            'bnmcode': r['BNMCODE'],
250	            'cur': cur, 'amt': amt,
251	            'dealref': r.get('GWDLR') if is_k1 else r.get('UTDLR'),
252	            'dealtype': r.get('GWDLP') if is_k1 else r.get('UTSTY'),
253	            'custfiss': r.get('GWC2R') if is_k1 else None,
254	            'custno': '' if is_k1 else (r.get('UTCUS') or ''),
255	            'utctp': '' if is_k1 else (r.get('UTCTP') or ''),
256	            'remmth': remmth, 'rem30d': rem30d, 'ori30d': ori30d,
257	            remmth, rem30d = 0.1, None
258	    return records
259	        if len(dist_summary):
260	    print(f"  Treasury records: {len(treasury_records):,}")
  Treasury records: 12,298
261	    print("\n3. DCI...")

3. DCI...
262	    dci_records = process_dci(rep_date)
263	    records = []
264	    name = f"dcid{rep_date['rptdt']}.sas7bdat"
265	    fp = find_dated(PATHS['dciwh'], name, r'^dcid\d{4}\.sas7bdat$')
266	    if not require(fp is not None, f"DCI file {name} not found in {PATHS['dciwh']}"):
267	    df = read_sas_file(fp)
268	    if columns:
269	        df, _ = pyreadstat.read_sas7bdat(str(filepath))
270	    print(f"    Read {os.path.basename(str(filepath))} ({len(df):,} rows, {len(df.columns)} columns)")
    Read dcid261223.sas7bdat (121 rows, 33 columns)
271	    return _normalize_columns(pl.from_pandas(df))
272	    rename_map = {c: c.lower() for c in df.columns if c != c.lower()}
273	    return df.rename(rename_map) if rename_map else df
274	    need = ['matdt', 'startdt', 'invamt', 'invcurr']
275	    missing = [c for c in need if c not in df.columns]
276	    if missing:
277	    rep = rep_date['date']
278	    n_live = 0
279	    for matdt_v, startdt_v, invamt_v, invcurr_v, cust_v, prod_v, tkt_v in zip(
280	            col_list(df, 'matdt'), col_list(df, 'startdt'), col_list(df, 'invamt'),
281	    return df[name].to_list() if name in df.columns else [None] * len(df)
282	            col_list(df, 'invcurr'), col_list(df, 'custcode'), col_list(df, 'product'),
283	            col_list(df, 'ticketno')):
284	        matdt = sas_date_to_pydate(matdt_v)
285	    if val is None:
286	    if isinstance(val, datetime):
287	    if isinstance(val, date):
288	    if isinstance(val, (int, float)):
289	        try:
290	            return SAS_EPOCH + timedelta(days=int(val))
291	        startdt = sas_date_to_pydate(startdt_v)
292	        if not (matdt and startdt):
293	        live = matdt > rep and startdt <= rep
294	        n_live += live
295	        if not (live or DCI_TEST_IGNORE_DATES):
296	        if (matdt - rep).days < 8:
297	            remmth, rem30d = 0.1, None
298	        invccy = _txt(invcurr_v).upper() or 'MYR'
299	    return '' if v is None else str(v).strip()
300	        invamt = invamt_v or 0
301	        invamt = round(invamt) if invccy == 'JPY' else round(invamt, 2)
302	        amount = invamt * FX_RATES.get(invccy, 1.0)
303	        part = '95' if invccy == 'MYR' else '96'
304	        cust_n = _int_or_none(cust_v)
305	    try:
306	        return int(float(v))
307	        records.append({
308	            'src': 'dci',
309	            'bnmcode': f"{part}32900{remfmt(remmth)}0000Y",
310	            'cur': invccy, 'amt': amount,
311	            'custfiss': f"{cust_n:02d}" if cust_n is not None else None,
312	            'dealtype': _txt(prod_v), 'dealref': _txt(tkt_v),
313	            'custno': '', 'utctp': '',
314	            'remmth': remmth, 'rem30d': rem30d, 'ori30d': 0,
315	            continue
316	            remmth, rem30d = calculate_remaining_months(matdt, rep, rep_date['days_in_month'])
317	    print(f"    DCI rows live on {rep}: {n_live} of {len(df)}")
    DCI rows live on 2026-12-23: 101 of 121
318	    return records
319	    print(f"  DCI records: {len(dci_records):,}")
  DCI records: 101
320	    print("\n4. CIS equity (parquet)...")

4. CIS equity (parquet)...
321	    cis_records = process_cis_equity(rep_date)
322	    import pyarrow.parquet as pq
323	    import pyarrow.compute as pc
324	    import pyarrow as pa
325	    y, m, d = rep_date['year'], rep_date['month'], rep_date['day_of_month']
326	        f"{CIS_PARQUET_ROOT}year={y}/month={m:02d}/day={d:02d}/CIS_CUST_DAILY.parquet",
327	        f"{CIS_PARQUET_ROOT}year={y}/month={m}/day={d}/CIS_CUST_DAILY.parquet",
328	    candidates = [
329	    cis_file = next((c for c in candidates if os.path.exists(c)), None)
330	    if not require(cis_file is not None,
331	                   f"CIS parquet not found. Tried: {candidates}"):
332	    print(f"  Using CIS file: {cis_file}")
  Using CIS file: /host_pq/cis/parquet/year=2026/month=12/day=23/CIS_CUST_DAILY.parquet
333	    pf = pq.ParquetFile(cis_file)
334	    arrow_schema = pf.schema_arrow
335	    raw_names = [f.name for f in arrow_schema]
336	    lower_to_orig = {n.lower(): n for n in raw_names}
337	    low = [n.lower() for n in raw_names]
338	    need = ['acctcode', 'prisec', 'acctno', 'custno',
339	    requested = [lower_to_orig[c] for c in need if c in lower_to_orig]
340	    if not require('acctcode' in lower_to_orig and 'prisec' in lower_to_orig,
341	                   f"CIS parquet lacks acctcode/prisec. Columns: {low}"):
342	    has_newic = 'newic' in lower_to_orig
343	    acct_col = lower_to_orig['acctcode']
344	    pris_col = lower_to_orig['prisec']
345	    kept_tables = []
346	    total_read = 0
347	    total_kept = 0
348	    for batch in pf.iter_batches(columns=requested, batch_size=500_000):
349	        total_read += batch.num_rows
350	        acct_arr = batch.column(acct_col)
351	        try:
352	            acct_utf8 = pc.cast(acct_arr, 'utf8')
353	        eqc_mask = pc.equal(
354	            pc.utf8_trim_whitespace(acct_utf8),
355	            'EQC'
356	        pris_arr = batch.column(pris_col)
357	        try:
358	            pris_num = pc.cast(pris_arr, 'float64')
359	        pris_mask = pc.equal(pris_num, 901)          # plain literal, auto-broadcast
360	        mask = pc.and_(eqc_mask, pris_mask)
361	        filtered = batch.filter(mask)
362	        n_keep = filtered.num_rows
363	        total_kept += n_keep
364	        if n_keep:
365	            kept_tables.append(filtered)
366	    print(f"    CIS rows scanned: {total_read:,}  ->  kept (EQC/901): {total_kept:,}")
    CIS rows scanned: 32,108,502  ->  kept (EQC/901): 18,130
367	    if not kept_tables:
368	    table = pa.concat_tables(kept_tables)
369	    except SystemExit:
370	    except Exception:
371	        traceback.print_exc()
Traceback (most recent call last):
  File "/sas/pythonITD/mis/Job/EIBDLCRM.py", line 1232, in <module>
    sys.exit(main(args.date))
  File "/sas/pythonITD/mis/Job/EIBDLCRM.py", line 1158, in main
    cis_records = process_cis_equity(rep_date)
  File "/sas/pythonITD/mis/Job/EIBDLCRM.py", line 532, in process_cis_equity
    table = pa.concat_tables(kept_tables)
  File "pyarrow/table.pxi", line 6094, in pyarrow.lib.concat_tables
TypeError: Cannot convert pyarrow.lib.RecordBatch to pyarrow.lib.Table
372	        sys.exit(1)

Total time elapsed : 00:00:53
Program end : 2026/12/24 18:58:18

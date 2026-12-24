******************************************************
* Job:      EIBDCITX                                 *
* Location: /sas/pythonITD/mis/Job                   *
*                                                    *
* Modified: Thursday, December 24, 2026, 06:07:23 PM *
******************************************************
Program start : 2026/12/24 18:08:01

1	import polars as pl
2	from datetime import date, datetime, timedelta
3	import pyreadstat
4	import os
5	import codecs
6	from pathlib import Path
7	import posixpath
8	import paramiko
9	    "DPFL": "/host_pq/mis/input/textfile/dci/DPFL_BRH_{yyyy}{mm}{dd}.txt",
10	    "EQFL": "/sasdata/rawdata/eq/UTSASDCID_{yyyy}{mm}{dd}.txt",
11	    "CRA":  "/stgsrcsys/host/uat/maa/DPCRATXT_{yyyy}{mm}{dd}",
12	    "CFA":  "/stgsrcsys/host/uat/maa/DPCFATXT_{yyyy}{mm}{dd}",
13	    "FNT":  "/stgsrcsys/host/uat/maa/DPCFARNT_{yyyy}{mm}{dd}",
14	    "EQRATE": "/dwh/eq_d/eqrate{yy}{mm}{dd}.sas7bdat",
15	    "CRA_EQ": "/dwh/eq_d/cra{yy}{mm}{dd}.sas7bdat",
16	    "MNITB_SAVING": "/sas/deposit/dwh/integration/intg_dp_acct_saving_d{day}.sas7bdat",
17	    "MNITB_CURRENT": "/sas/deposit/dwh/integration/intg_dp_acct_CURRENT_d{day}.sas7bdat",
18	    "DCID": "/dwh/dci/dcid{yy}{mm}{dd}.sas7bdat",
19	INPUT_PATHS = {
20	    "MNITB_SAVING": "/host_pq/mis/parquet/citx/intg_dp_acct_saving_d{day}.parquet",
21	    "MNITB_CURRENT": "/host_pq/mis/parquet/citx/intg_dp_acct_CURRENT_d{day}.parquet",
22	PARQUET_CACHE = {
23	    "SAS": "/host_pq/mis/output/report/dci{mon}{wk}.sas7bdat",
24	    "TEXT": "/host_pq/mis/output/report/DCI_NR_{dd}.txt",
25	OUTPUT_PATHS = {
26	ENABLE_SFTP = False
27	DRR_HOST_DESC       = "Data Report Repository (DRR)"
28	DRR_REMOTE_DIR      = "FD-BNM REPORTING/PBB/BNM RPTG"
29	SFTP_CONTROL_FILE   = Path('/sasdata/dwh/control/ctl_dwh_sftp_info.sas7bdat')
30	EQC_KEEP_COLS = ['TICKETNO','CUSTICKETNO','BRANCH','INVCURR','ALTCURR',
31	EQI_KEEP_COLS = ['TICKETNO','CUSTNAME','CUSTRES','CUSTLOC','FISSCODE',
32	    "ACCINTRM": "4911095000000Y",
33	    "PREMIUM": "4929996000000Y"
34	BNM_CODES = {
35	    "MIN_CUSTCODE": 80,
36	    "VALID_STATUSES": ["ACT","CEP","CEU","CCU","CMU","FEP","FEU","FCU","FMU","FAC"],
37	    "JPY_CURRENCY": "JPY",
38	    "MYR_CURRENCY": "MYR",
39	    "DECIMAL_PLACES_JPY": 0,
40	    "DECIMAL_PLACES_OTHER": 2,
41	    "EXCLUDED_ENTITY": "PIBB",
42	    "APPLY_ENTITY_FILTER": False,
43	REPORT_CONFIG = {
44	    1:'DAYA', 9:'DAYA', 16:'DAYA', 23:'DAYA',
45	    2:'DAYB',10:'DAYB', 17:'DAYB', 24:'DAYB',
46	    3:'DAYC',11:'DAYC', 18:'DAYC', 25:'DAYC',
47	    4:'DAYD',12:'DAYD', 19:'DAYD', 26:'DAYD',
48	    5:'DAYE',13:'DAYE', 20:'DAYE', 27:'DAYE',
49	    6:'DAYF',14:'DAYF', 21:'DAYF', 28:'DAYF',
50	    7:'DAYG',29:'DAYG',
51	    30:'DAYH',
52	    8:'DAYI',15:'DAYI', 22:'DAYI', 31:'DAYI'
53	ELDAY_MAPPING = {
54	CRA_LAYOUT = [
55	CFA_LAYOUT = [
56	CRA_RECORD_LENGTH = 1017
57	CFA_RECORD_LENGTH = 1015
58	FNT_RECORD_LENGTH = 1912
59	def get_sftp_info(host_desc: str):
60	def sftp_upload(host_desc: str, remote_dir: str, local_file: Path,
61	                remote_name: str) -> None:
62	def sftp_to_drr(file_pairs: list) -> None:
63	def ensure_directory(path):
64	def format_path_with_date(path, date_vars):
65	def get_input_path(file_key, date_vars):
66	def get_output_path(file_key, date_vars):
67	def _norm_acct(col: str):
68	def unpack_packed_decimal(raw_bytes, decimal_places=0):
69	def decode_ebcdic_text(raw_bytes):
70	def parse_ebcdic_yymmdd10(text):
71	def _sas_date_to_iso(x):
72	def load_cra_ebcdic_file(file_path, record_length=CRA_RECORD_LENGTH, layout=CRA_LAYOUT):
73	def load_fnt_file(file_path):
74	def load_fixed_width_file(file_path, widths, columns, dtypes=None, encoding='utf-8',
75	def load_eqfl_file(file_path, separator='|', columns=None, dtypes=None, skip_header=False):
76	def load_sas_file_fast(file_path, columns_to_keep=None):
77	def load_mnitb_with_cache(file_path, cache_path, columns_to_keep=None):
78	def ensure_join_key_type(df, column_name, target_type=pl.Int64):
79	def format_ddmmyy8(date_str):
80	def safe_concat(frames):
81	def to_float(val):
82	def to_int(val):
83	def write_sas_file(df, file_path):
84	def write_cus_row(f_obj, obs, row):
85	def write_ibn_row(f_obj, obs, row):
86	def main():
87	if __name__ == "__main__":
88	    main()
89	    today = date.today() - timedelta(days=1)
90	    REPTDAY = f"{today.day:02d}"
91	    REPTMON = f"{today.month:02d}"
92	    REPTYEAR = f"{today.year % 100:02d}"
93	    REPTYEAR4 = f"{today.year:04d}"
94	    RDATE = today.strftime("%d/%m/%y")
95	    day = today.day
96	    if 1 <= day <= 8: WK = "1"
97	    elif 9 <= day <= 15: WK = "2"
98	    elif 16 <= day <= 22: WK = "3"
99	    else: WK = "4"
100	        'yyyy': REPTYEAR4, 'yy': REPTYEAR, 'mm': REPTMON, 'dd': REPTDAY,
101	        'date': f"{REPTYEAR}{REPTMON}{REPTDAY}",
102	        'day': REPTDAY, 'mon': REPTMON, 'year': REPTYEAR,
103	        'wk': WK, 'rdate': RDATE
104	    date_vars = {
105	    print(f"Running EIBDCITX for {RDATE} (WK={WK})")
Running EIBDCITX for 23/12/26 (WK=4)
106	    print("=" * 80)
================================================================================
107	    for output_path in OUTPUT_PATHS.values():
108	        ensure_directory(output_path)
109	    Path(path).parent.mkdir(parents=True, exist_ok=True)
110	    print("\nLoading input files...")

Loading input files...
111	    try:
112	        dpfl_path = get_input_path("DPFL", date_vars)
113	    return format_path_with_date(INPUT_PATHS[file_key], date_vars)
114	    result = path
115	    for key, value in date_vars.items():
116	        result = result.replace(f'{{{key}}}', str(value))
117	    return result
118	        dpfl = load_fixed_width_file(
119	            dpfl_path,
120	            [7, 26, 20, 5, 11, 11, 15],
121	            ['TICKETNO', 'CUSTNAME', 'NEWIC', 'CUSTCODE', 'INVCURAC', 'ALTCURAC', 'ACCINT'],
122	            {'TICKETNO': pl.Utf8, 'CUSTNAME': pl.Utf8, 'NEWIC': pl.Utf8,
123	             'CUSTCODE': pl.Int64, 'INVCURAC': pl.Int64, 'ALTCURAC': pl.Int64, 'ACCINT': pl.Float64},
124	            implied_decimals={'ACCINT': 6},
125	            skip_header=True,
126	    implied_decimals = implied_decimals or {}
127	    try:
128	        with open(file_path, 'r', encoding=encoding) as f:
129	            lines = f.readlines()
130	    if skip_header and lines:
131	        lines = lines[1:]
132	    data = []
133	    for line in lines:
134	        if not line.strip():
135	        row = {}
136	        start = 0
137	        for i, width in enumerate(widths):
138	            field = line[start:start+width].strip()
139	            col_name = columns[i]
140	            decimals = implied_decimals.get(col_name)
141	            if decimals is not None:
142	            elif dtypes and col_name in dtypes:
143	                dtype = dtypes[col_name]
144	                if dtype == pl.Int64:
145	                elif dtype == pl.Float64:
146	                    row[col_name] = field
147	            start += width
148	                    try:
149	                        row[col_name] = int(field) if field else None
150	                try:
151	                    if field:
152	                        sign = -1 if field.startswith('-') else 1
153	                        digits_str = field.lstrip('-').strip()
154	                        row[col_name] = sign * int(digits_str) / (10 ** decimals) if digits_str else None
155	        data.append(row)
156	    if data:
157	        return pl.DataFrame(data)
158	        print(f"  [OK] Loaded DPFL: {len(dpfl):,} rows")
  [OK] Loaded DPFL: 91,993 rows
159	    try:
160	        eqfl_path = get_input_path("EQFL", date_vars)
161	        eqfl = load_eqfl_file(
162	            eqfl_path,
163	            separator='|',
164	            columns=[
165	            dtypes={'STARTDT': pl.Utf8, 'MATDT': pl.Utf8, 'ACCINTRM': pl.Float64,
166	                    'ACCINTAMT': pl.Float64, 'TOTINTAMT': pl.Float64,
167	                    'PREMPAID': pl.Float64, 'PREMREC': pl.Float64},
168	            skip_header=True,
169	    try:
170	        with open(file_path, 'r', encoding='utf-8') as f:
171	            lines = f.readlines()
172	    if skip_header and lines:
173	        lines = lines[1:]
174	    data = []
175	    for line in lines:
176	        line = line.strip()
177	        if not line:
178	        fields = line.split(separator)
179	        if len(fields) > len(columns):
180	        elif len(fields) < len(columns):
181	        row = {}
182	        for i, col_name in enumerate(columns):
183	            field = fields[i].strip() if i < len(fields) and fields[i] else ''
184	            if dtypes and col_name in dtypes:
185	                row[col_name] = field
186	                dtype = dtypes[col_name]
187	                if dtype == pl.Int64:
188	                elif dtype == pl.Float64:
189	                    row[col_name] = field
190	                    try:
191	                        row[col_name] = float(field) if field else None
192	        data.append(row)
193	    if data:
194	        return pl.DataFrame(data)
195	        print(f"  [OK] Loaded EQFL: {len(eqfl):,} rows")
  [OK] Loaded EQFL: 242 rows
196	    try:
197	        cra_path = get_input_path("CRA", date_vars)
198	        if not os.path.exists(cra_path):
199	        cra = load_cra_ebcdic_file(cra_path, record_length=CRA_RECORD_LENGTH, layout=CRA_LAYOUT)
200	    with open(file_path, 'rb') as f:
201	        raw = f.read()
202	    total_len = len(raw)
203	    if total_len == 0:
204	    if total_len % record_length != 0:
205	    num_records = total_len // record_length
206	    data = []
207	    for i in range(num_records):
208	        rec = raw[i * record_length: (i + 1) * record_length]
209	        if not rec.strip(b'\x00'):
210	        row = {}
211	        for field_name, start, length, kind, decimals in layout:
212	            chunk = rec[start:start + length]
213	            if kind == 'text':
214	                row[field_name] = decode_ebcdic_text(chunk)
215	    try:
216	        return raw_bytes.decode('cp037').strip()
217	            elif kind == 'date':
218	            elif kind == 'pd':
219	                row[field_name] = unpack_packed_decimal(chunk, decimals)
220	    if not raw_bytes:
221	    digits = []
222	    for b in raw_bytes[:-1]:
223	        digits.append((b >> 4) & 0x0F)
224	        digits.append(b & 0x0F)
225	    last_byte = raw_bytes[-1]
226	    digits.append((last_byte >> 4) & 0x0F)
227	    sign_nibble = last_byte & 0x0F
228	    if any(d > 9 for d in digits):
229	    digit_str = ''.join(str(d) for d in digits)
230	    value = int(digit_str) if digit_str else 0
231	    if sign_nibble == 0xD:
232	    if decimal_places > 0:
233	    return value
234	        value = value / (10 ** decimal_places)
235	                row[field_name] = parse_ebcdic_yymmdd10(decode_ebcdic_text(chunk))
236	    text = text.strip()
237	    if not text:
238	    text = text.replace('/', '-')
239	    parts = text.split('-')
240	    if len(parts) == 3 and all(p.isdigit() for p in parts):
241	        yyyy, mm, dd = parts
242	        return f"{yyyy}-{mm.zfill(2)}-{dd.zfill(2)}"
243	        data.append(row)
244	    if not data:
245	    df = pl.DataFrame(data)
246	    if 'INVCURAC' in df.columns:
247	        df = df.with_columns(_norm_acct('INVCURAC').alias('INVCURAC'))
248	        pl.col(col)
249	        .cast(pl.Utf8)
250	        .str.replace(r"\.0$", "")
251	        .str.zfill(10)
252	    return (
253	    if 'TENOR' in df.columns:
254	        df = df.with_columns(pl.col('TENOR').cast(pl.Int64, strict=False))
255	    if 'CUSTCODE_DB2' in df.columns:
256	        df = df.with_columns(
257	            pl.col('CUSTCODE_DB2').cast(pl.Utf8).str.strip_chars()
258	              .cast(pl.Int64, strict=False).alias('CUSTCODE')
259	    return df
260	        print(f"  [OK] Loaded CRA: {len(cra):,} rows")
  [OK] Loaded CRA: 1,800 rows
261	        cra = ensure_join_key_type(cra, 'CUSTCODE', pl.Int64)
262	    if column_name in df.columns:
263	        return df.with_columns([pl.col(column_name).cast(target_type)])
264	    try:
265	        cfa_path = get_input_path("CFA", date_vars)
266	        if not os.path.exists(cfa_path):
267	        if os.path.exists(cfa_path):
268	            cfa = load_cra_ebcdic_file(cfa_path, record_length=CFA_RECORD_LENGTH, layout=CFA_LAYOUT)
269	            print(f"  [OK] Loaded CFA: {len(cfa):,} rows")
  [OK] Loaded CFA: 73 rows
270	            cfa = ensure_join_key_type(cfa, 'CUSTCODE', pl.Int64)
271	            fnt_path = get_input_path("FNT", date_vars)
272	            fnt = load_fnt_file(fnt_path)
273	    if not os.path.exists(file_path):
274	    with open(file_path, 'rb') as f:
275	        raw = f.read()
276	    n = len(raw) // FNT_RECORD_LENGTH
277	    rows = []
278	    for i in range(n):
279	        rec = raw[i * FNT_RECORD_LENGTH:(i + 1) * FNT_RECORD_LENGTH]
280	        if not rec.strip(b'\x00'):
281	        rows.append({
282	            'TRANCHE': decode_ebcdic_text(rec[0:50]),
283	            'INVCURR': decode_ebcdic_text(rec[1909:1912]),
284	    return pl.DataFrame(rows) if rows else pl.DataFrame(schema={'TRANCHE': pl.Utf8, 'INVCURR': pl.Utf8})
285	            print(f"  [OK] Loaded FNT: {len(fnt):,} rows")
  [OK] Loaded FNT: 1 rows
286	            if 'TRANCHE' in cfa.columns and len(fnt) > 0:
287	                fnt_slim = fnt.select(['TRANCHE', 'INVCURR']).unique(subset=['TRANCHE'], keep='first')
288	                cfa = cfa.join(fnt_slim, on='TRANCHE', how='left')
289	                matched = cfa.filter(pl.col('INVCURR').is_not_null()).height
290	                print(f"  [OK] CFA -> FNT join: {matched:,} / {len(cfa):,} matched")
  [OK] CFA -> FNT join: 73 / 73 matched
291	    try:
292	        cra_eq_path = get_input_path("CRA_EQ", date_vars)
293	        if os.path.exists(cra_eq_path):
294	            cra_eq = load_sas_file_fast(cra_eq_path)
295	    try:
296	        try:
297	            df, _ = pyreadstat.read_sas7bdat(file_path, columns=columns_to_keep)
298	        except TypeError:
299	            print(f"  Note: pyreadstat doesn't support column selection, loading full file then filtering...")
  Note: pyreadstat doesn't support column selection, loading full file then filtering...
300	            df, _ = pyreadstat.read_sas7bdat(file_path)
301	            pl_df = pl.DataFrame(df)
302	            if columns_to_keep:
303	            return pl_df
304	            print(f"  [OK] Loaded CRA_EQ: {len(cra_eq):,} rows")
  [OK] Loaded CRA_EQ: 11 rows
305	                "DEALREF": "TICKETNO",
306	                "CURRENCY": "INVCURR",
307	                "PAY_RATE_FUND": "DCIRT",
308	                "VALUE_DT": "STARTDT",
309	                "MATURE_DT": "MATDT",
310	                "ORI_TENURE_DAY": "TENOR",
311	                "INT_PAY_FUND": "ACCINT",
312	            rename_map = {
313	            cra_eq = cra_eq.rename({k: v for k, v in rename_map.items() if k in cra_eq.columns})
314	            print("  [DEBUG] CRA_EQ columns:", cra_eq.columns)
  [DEBUG] CRA_EQ columns: ['DEALTYPE', 'TICKETNO', 'INVCURR', 'FACE_VALUE_ORI_STRUC', 'FACE_VALUE_ORI_FUND', 'FACE_VALUE_REDEEM_STRUC', 'FACE_VALUE_REDEEM_FUND', 'FACE_VALUE_FINAL_STRUC', 'FACE_VALUE_FINAL_FUND', 'SPOTRATE', 'FACE_VALUE_FINAL_STRUC_MYR', 'FACE_VALUE_FINAL_FUND_MYR', 'REC_PAY_TYPE_STRUC', 'REC_PAY_TYPE_FUND', 'INDEX_RATE_TYPE_STRUC', 'BENCHMARK_RATE_TYPE_STRUC', 'INDEX_RATE_TYPE_FUND', 'REC_RATE_STRUC', 'PAY_RATE_STRUC', 'REC_RATE_FUND', 'DCIRT', 'INT_PAY_STRUC', 'INT_REC_STRUC', 'ACCINT', 'INT_REC_FUND', 'MTM_GAIN_AMT', 'MTM_LOSS_AMT', 'UPFRONT_FEE_STRUC', 'UPFRONT_FEE_FUND', 'TRANSFER_PRICE_AMT', 'PENALTY_FEE', 'TRADE_DT', 'STARTDT', 'BUSDATE', 'NXT_COUPON_DT_STRUC', 'NXT_COUPON_DT_FUND', 'MATDT', 'TENOR', 'REMAIN_MAT_TENURE_DAY', 'REMAIN_MAT_TENURE_MTH', 'REMAIN_MAT_TENURE_GRP', 'PRICE_TENURE_DAY', 'PRICE_TENURE_MTH', 'PRICE_TENURE_GRP', 'ENTITY', 'PCC', 'CUSTNO', 'CUSTNAME', 'CUSTID', 'CUSTFISS', 'CUSTGRP', 'CUSTLOC', 'CUSTRESC', 'CUSTPRTC', 'DEAL_FOLDER']
315	            if 'CUSTFISS' in cra_eq.columns:
316	                print("  [DEBUG] CUSTFISS dtype/sample:", cra_eq['CUSTFISS'].dtype,
317	                      cra_eq['CUSTFISS'].head(11).to_list())
  [DEBUG] CUSTFISS dtype/sample: String ['02', '02', '02', '02', '02', '02', '02', '02', '02', '02', '84']
318	            if 'STARTDT' in cra_eq.columns:
319	                print("  [DEBUG] STARTDT dtype/sample:", cra_eq['STARTDT'].dtype,
320	                      cra_eq['STARTDT'].head(11).to_list())
  [DEBUG] STARTDT dtype/sample: Float64 [23959.0, 24336.0, 24178.0, 24246.0, 24310.0, 24448.0, 24134.0, 23911.0, 24373.0, 24442.0, 24066.0]
321	            if 'MATDT' in cra_eq.columns:
322	                print("  [DEBUG] MATDT dtype/sample:", cra_eq['MATDT'].dtype,
323	                      cra_eq['MATDT'].head(11).to_list())
  [DEBUG] MATDT dtype/sample: Float64 [25785.0, 24520.0, 25639.0, 25707.0, 25737.0, 25850.0, 25231.0, 25737.0, 24554.0, 25680.0, 25892.0]
324	            if 'INVCURR' in cra_eq.columns:
325	                print("  [DEBUG] INVCURR sample:", cra_eq['INVCURR'].head(11).to_list())
  [DEBUG] INVCURR sample: ['MYR', 'MYR', 'MYR', 'MYR', 'MYR', 'MYR', 'MYR', 'MYR', 'MYR', 'MYR', 'USD']
326	            if 'CUSTFISS' in cra_eq.columns:
327	                cra_eq = cra_eq.with_columns(
328	                    pl.col('CUSTFISS').cast(pl.Utf8).str.strip_chars().str.slice(0, 2)
329	                      .cast(pl.Int64, strict=False).alias('CUSTCODE')
330	            today_sas = (today - date(1960, 1, 1)).days
331	            for col in ('STARTDT', 'MATDT'):
332	                if col in cra_eq.columns:
333	                    dtype = cra_eq[col].dtype
334	                    if dtype == pl.Date or str(dtype).startswith('Datetime'):
335	                    elif dtype == pl.Utf8:
336	            before = len(cra_eq)
337	            if all(c in cra_eq.columns for c in ('STARTDT', 'MATDT', 'CUSTCODE')):
338	                n_start = len(cra_eq.filter(pl.col('STARTDT') <= today_sas))
339	                n_mat   = len(cra_eq.filter(today_sas < pl.col('MATDT')))
340	                n_cust  = len(cra_eq.filter(pl.col('CUSTCODE') >= REPORT_CONFIG['MIN_CUSTCODE']))
341	                print(f"  [DEBUG] pass STARTDT<={today_sas}: {n_start}/{len(cra_eq)}")
  [DEBUG] pass STARTDT<=24463: 11/11
342	                print(f"  [DEBUG] pass {today_sas}<MATDT: {n_mat}/{len(cra_eq)}")
  [DEBUG] pass 24463<MATDT: 11/11
343	                print(f"  [DEBUG] pass CUSTCODE>={REPORT_CONFIG['MIN_CUSTCODE']}: {n_cust}/{len(cra_eq)}")
  [DEBUG] pass CUSTCODE>=80: 1/11
344	                cra_eq = cra_eq.filter(
345	                    (pl.col('STARTDT') <= today_sas)
346	                    & (today_sas < pl.col('MATDT'))
347	                    & (pl.col('CUSTCODE') >= REPORT_CONFIG['MIN_CUSTCODE'])
348	            print(f"  [OK] CRA_EQ after date+custcode filter: {before:,} -> {len(cra_eq):,}")
  [OK] CRA_EQ after date+custcode filter: 11 -> 1
349	            if len(cra_eq) > 0 and 'INVCURR' in cra_eq.columns:
350	                myr_n = len(cra_eq.filter(pl.col('INVCURR').cast(pl.Utf8).str.strip_chars() == 'MYR'))
351	                fcy_n = len(cra_eq.filter(pl.col('INVCURR').cast(pl.Utf8).str.strip_chars() != 'MYR'))
352	                print(f"  [OK] CRA_EQ split: MYR={myr_n}, FCY={fcy_n}")
  [OK] CRA_EQ split: MYR=0, FCY=1
353	            for col in ('STARTDT', 'MATDT'):
354	                if col in cra_eq.columns and cra_eq[col].dtype in (pl.Float64, pl.Int32, pl.Int64):
355	                    cra_eq = cra_eq.with_columns(
356	                        pl.col(col).map_elements(_sas_date_to_iso, return_dtype=pl.Utf8).alias(col)
357	    if x is None:
358	    try:
359	        return (date(1960, 1, 1) + timedelta(days=int(x))).isoformat()
360	            cra_eq = cra_eq.with_columns([
361	                pl.lit('Outstanding').alias('STATUSIND'),
362	                pl.lit(0.0).alias('PREMPAID'),
363	                (pl.col('ACCINT') * -1).alias('ACCINT'),
364	            if 'INVCURR' in cra_eq.columns:
365	                cra_eq = cra_eq.with_columns(
366	                    pl.when(pl.col('INVCURR').cast(pl.Utf8).str.strip_chars() == 'MYR')
367	                      .then(pl.col('FACE_VALUE_FINAL_STRUC'))
368	                      .otherwise(pl.col('FACE_VALUE_FINAL_STRUC_MYR'))
369	                      .alias('INVAMT')
370	    try:
371	        eqrate_path = get_input_path("EQRATE", date_vars)
372	        eqrt = load_sas_file_fast(eqrate_path)
  Note: pyreadstat doesn't support column selection, loading full file then filtering...
373	        print(f"  [OK] Loaded EQRATE: {len(eqrt):,} rows")
  [OK] Loaded EQRATE: 57 rows
374	    try:
375	        print(f"  Loading MNITB Saving (day-stamped)...")
  Loading MNITB Saving (day-stamped)...
376	        mnitb_saving = load_mnitb_with_cache(
377	            get_input_path("MNITB_SAVING", date_vars),
378	            format_path_with_date(PARQUET_CACHE["MNITB_SAVING"], date_vars),
379	            columns_to_keep=['ACCTNO', 'CUSTCODE', 'ENTITY_CD']
380	    if columns_to_keep is None:
381	    ensure_directory(cache_path)
382	    if os.path.exists(cache_path):
383	        print(f"  [OK] Loading from Parquet cache: {cache_path}")
  [OK] Loading from Parquet cache: /host_pq/mis/parquet/citx/intg_dp_acct_saving_d23.parquet
384	        pl_df = pl.read_parquet(cache_path)
385	    if REPORT_CONFIG["APPLY_ENTITY_FILTER"] and 'ENTITY_CD' in pl_df.columns:
386	        print(f"  [INFO] ENTITY_CD filter disabled (APPLY_ENTITY_FILTER=False)")
  [INFO] ENTITY_CD filter disabled (APPLY_ENTITY_FILTER=False)
387	    return pl_df
388	        print(f"  [OK] Loaded MNITB Saving: {len(mnitb_saving):,} rows")
  [OK] Loaded MNITB Saving: 6,676,454 rows
389	        print(f"  Loading MNITB Current (day-stamped)...")
  Loading MNITB Current (day-stamped)...
390	        mnitb_current = load_mnitb_with_cache(
391	            get_input_path("MNITB_CURRENT", date_vars),
392	            format_path_with_date(PARQUET_CACHE["MNITB_CURRENT"], date_vars),
393	            columns_to_keep=['ACCTNO', 'CUSTCODE', 'ENTITY_CD']
  [OK] Loading from Parquet cache: /host_pq/mis/parquet/citx/intg_dp_acct_CURRENT_d23.parquet
  [INFO] ENTITY_CD filter disabled (APPLY_ENTITY_FILTER=False)
394	        print(f"  [OK] Loaded MNITB Current: {len(mnitb_current):,} rows")
  [OK] Loaded MNITB Current: 1,117,731 rows
395	    try:
396	        dcid_path = get_input_path("DCID", date_vars)
397	        dcid = load_sas_file_fast(dcid_path, columns_to_keep=['TICKETNO', 'CUSTCODE'])
  Note: pyreadstat doesn't support column selection, loading full file then filtering...
398	                existing = [c for c in columns_to_keep if c in pl_df.columns]
399	                if existing:
400	                    return pl_df.select(existing)
401	        print(f"  [OK] Loaded DCID: {len(dcid):,} rows")
  [OK] Loaded DCID: 121 rows
402	    print("\n" + "=" * 80)

================================================================================
403	    print("\nProcessing DPST...")

Processing DPST...
404	    dpst = dpfl.with_columns([pl.col("ACCINT").cast(pl.Float64)])
405	    dpst = dpst.join(dcid, on="TICKETNO", how="left")
406	    if 'CUSTCODE_right' in dpst.columns:
407	        dpst = dpst.with_columns([
408	            pl.coalesce([pl.col("CUSTCODE_right"), pl.col("CUSTCODE")]).alias("CUSTCODE")
409	        ]).drop("CUSTCODE_right")
410	    if 'CUSTCODE' in dpst.columns:
411	        dpst = dpst.with_columns([pl.col("CUSTCODE").cast(pl.Int64, strict=False)])
412	    print(f"  DPST after merge: {len(dpst):,} rows")
  DPST after merge: 91,993 rows
413	    print("\nProcessing EQ data...")

Processing EQ data...
414	    eq = eqfl
415	    for c in ["ACCINTRM", "ACCINTAMT", "TOTINTAMT", "PREMPAID", "PREMREC"]:
416	        if c in eq.columns:
417	            eq = eq.with_columns(
418	                pl.when(pl.col(c) < 0).then(pl.col(c) * -1).otherwise(pl.col(c)).alias(c)
419	    eq = eq.filter((pl.col("STARTDT") <= str(today)) & (pl.col("MATDT") >= str(today)))
420	    print(f"  EQ after date filter: {len(eq):,} rows")
  EQ after date filter: 202 rows
421	    eqc = eq.filter(pl.col("TYPE") == "C").select(EQC_KEEP_COLS)
422	    eqi = eq.filter(pl.col("TYPE") != "C").select(EQI_KEEP_COLS)
423	    print(f"  EQC: {len(eqc):,} rows, EQI: {len(eqi):,} rows")
  EQC: 101 rows, EQI: 101 rows
424	    print("\nProcessing Customer Leg...")

Processing Customer Leg...
425	    eqdci = dpst.join(eqc, on="TICKETNO", how="inner")
426	    eqdci = eqdci.filter(pl.col("CUSTCODE") >= REPORT_CONFIG["MIN_CUSTCODE"])
427	    print(f"  EQDCI after join: {len(eqdci):,} rows")
  EQDCI after join: 4 rows
428	    def _prep_cra_like(df, source_name):
429	    dp_cra_src = _prep_cra_like(cra, "CRA")
430	        if df.width == 0:
431	        df = df.filter(pl.col("INV_STATUS").is_in(REPORT_CONFIG["VALID_STATUSES"]))
432	        if len(df) == 0:
433	        df = df.with_columns([
434	            pl.col("CUSTICKETNO").cast(pl.Utf8).str.split("/").list.get(1).alias("PRODUCT")
435	        if "INVCURR" not in df.columns:
436	            df = df.with_columns(pl.lit(REPORT_CONFIG["MYR_CURRENCY"]).alias("INVCURR"))
437	        df = df.with_columns([
438	            pl.lit("Outstanding").alias("STATUSIND"),
439	            pl.lit(0.0).alias("PREMPAID"),
440	            pl.lit(None).cast(pl.Utf8).alias("TYPE"),
441	        return df
442	    dp_cfa_src = _prep_cra_like(cfa, "CFA")
443	            df = df.with_columns(
444	                pl.col("INVCURR").fill_null(REPORT_CONFIG["MYR_CURRENCY"]).alias("INVCURR")
445	    dp_cra = safe_concat([dp_cra_src, dp_cfa_src])
446	    real_frames = [f for f in frames if f.width > 0]
447	    if not real_frames:
448	    if len(real_frames) == 1:
449	    aligned_frames = []
450	    for f in real_frames:
451	        if 'CUSTCODE' in f.columns:
452	            f = f.with_columns([pl.col('CUSTCODE').cast(pl.Int64, strict=False)])
453	        aligned_frames.append(f)
454	    return pl.concat(aligned_frames, how="diagonal_relaxed")
455	    if "CUSTICKETNO" in dp_cra.columns and len(dp_cra) > 0:
456	        before = len(dp_cra)
457	        dp_cra = dp_cra.unique(subset=["CUSTICKETNO"], keep="last", maintain_order=True)
458	        print(f"  Deduplicated CRA+CFA: {before:,} -> {len(dp_cra):,} rows")
  Deduplicated CRA+CFA: 1,830 -> 1,830 rows
459	    if dp_cra.width == 0:
460	    print(f"  Combined CRA+CFA: {len(dp_cra):,} rows")
  Combined CRA+CFA: 1,830 rows
461	    depo = pl.concat([mnitb_saving, mnitb_current], how="diagonal_relaxed")
462	    depo = depo.rename({"ACCTNO": "INVCURAC"})
463	    depo = depo.with_columns(_norm_acct("INVCURAC").alias("INVCURAC"))
464	    print(f"  DEPO combined: {len(depo):,} rows")
  DEPO combined: 7,794,185 rows
465	    if dp_cra.width > 0 and depo.width > 0 and len(dp_cra) > 0:
466	        depo_slim = depo.select([
467	            pl.col("INVCURAC"),
468	            pl.col("CUSTCODE").alias("CUSTCODE_DEPO"),
469	        ]).unique(subset=["INVCURAC"], keep="first")
470	        dp_cra = dp_cra.join(depo_slim, on="INVCURAC", how="left")
471	        dp_cra = dp_cra.with_columns(
472	            pl.col("CUSTCODE_DEPO").cast(pl.Int64, strict=False).alias("CUSTCODE")
473	        ).drop(["CUSTCODE_DEPO"])
474	        if "CUSTCODE_DB2" in dp_cra.columns:
475	            dp_cra = dp_cra.drop("CUSTCODE_DB2")
476	        dp_cra = dp_cra.filter(pl.col("CUSTCODE") >= REPORT_CONFIG["MIN_CUSTCODE"])
477	        print(f"  CRA+CFA after DEPO LEFT join: {len(dp_cra):,} rows")
  CRA+CFA after DEPO LEFT join: 43 rows
478	    if cra_eq.width > 0:
479	        if 'TYPE' not in cra_eq.columns:
480	            cra_eq = cra_eq.with_columns(pl.lit(None).cast(pl.Utf8).alias('TYPE'))
481	        if 'CUSTCODE_DB2' not in cra_eq.columns:
482	            cra_eq = cra_eq.with_columns(pl.lit(None).cast(pl.Int64).alias('CUSTCODE_DB2'))
483	        print(f"  Adding CRA_EQ ({len(cra_eq):,} rows) to customer leg")
  Adding CRA_EQ (1 rows) to customer leg
484	    eqdci = safe_concat([dp_cra, eqdci, cra_eq])
485	    print(f"  Combined EQDCI: {len(eqdci):,} rows")
  Combined EQDCI: 48 rows
486	    eqdci = eqdci.with_columns([pl.col("ACCINT").round(2)])
487	    eqrt = eqrt.rename({"CURRENCY": "INVCURR", "SPOTRATE": "SPOTRT"})
488	    eqdci = eqdci.join(eqrt.select(['INVCURR', 'SPOTRT']), on="INVCURR", how="left")
489	    eqdci = eqdci.with_columns([
490	        pl.when(pl.col("INVCURR") == REPORT_CONFIG["JPY_CURRENCY"])
491	          .then(pl.col("ACCINT").round(REPORT_CONFIG["DECIMAL_PLACES_JPY"]))
492	          .otherwise(pl.col("ACCINT").round(REPORT_CONFIG["DECIMAL_PLACES_OTHER"]))
493	          .alias("ACCINTX"),
494	        pl.when(pl.col("INVCURR") == REPORT_CONFIG["JPY_CURRENCY"])
495	          .then(pl.col("PREMPAID").round(REPORT_CONFIG["DECIMAL_PLACES_JPY"]))
496	          .otherwise(pl.col("PREMPAID").round(REPORT_CONFIG["DECIMAL_PLACES_OTHER"]))
497	          .alias("PREMPAI")
498	    eqdci = eqdci.with_columns([
499	        (pl.col("ACCINTX") * pl.col("SPOTRT")).alias("ACCINTRM"),
500	        (pl.col("PREMPAI") * pl.col("SPOTRT")).alias("PREMPAIDRM")
501	    cusmyr = eqdci.filter(pl.col("INVCURR") == REPORT_CONFIG["MYR_CURRENCY"])
502	    cusfcy = eqdci.filter(pl.col("INVCURR") != REPORT_CONFIG["MYR_CURRENCY"])
503	    print(f"  Customer MYR: {len(cusmyr):,} rows, FCY: {len(cusfcy):,} rows")
  Customer MYR: 40 rows, FCY: 8 rows
504	    def add_src_order(df):
505	    cusmyr = add_src_order(cusmyr)
506	        if df.width == 0:
507	        if 'ALTCURAC' in df.columns:
508	            return df.with_columns(
509	                pl.when(pl.col('ALTCURAC').is_not_null()
510	                        & (pl.col('ALTCURAC').cast(pl.Utf8).str.strip_chars() != ''))
511	                  .then(pl.lit(1))
512	                  .otherwise(pl.lit(0))
513	                  .alias('_SRC_ORDER')
514	    cusfcy = add_src_order(cusfcy)
515	    if len(cusmyr) > 0 and 'INVCURAC' in cusmyr.columns:
516	        cusmyr = cusmyr.sort(['_SRC_ORDER', 'INVCURAC'], nulls_last=True)
517	    if len(cusfcy) > 0 and 'INVCURAC' in cusfcy.columns:
518	        cusfcy = cusfcy.sort(['_SRC_ORDER', 'INVCURAC'], nulls_last=True)
519	    print("\nProcessing Interbank Leg...")

Processing Interbank Leg...
520	    ibnmyr = pl.DataFrame()
521	    ibnfcy = pl.DataFrame()
522	    if len(eqi) > 0:
523	        eqdci_ib = eqi.with_columns(
524	            pl.col("FISSCODE").cast(pl.Int64, strict=False).alias("FISSCODE_NUM")
525	        ).filter(pl.col("FISSCODE_NUM") >= 80)
526	        eqdci_ib = eqdci_ib.join(eqrt.select(['INVCURR', 'SPOTRT']), on="INVCURR", how="left")
527	        eqdci_ib = eqdci_ib.with_columns([
528	            pl.when(pl.col("INVCURR") == REPORT_CONFIG["JPY_CURRENCY"])
529	              .then(pl.col("PREMREC").round(REPORT_CONFIG["DECIMAL_PLACES_JPY"]))
530	              .otherwise(pl.col("PREMREC").round(REPORT_CONFIG["DECIMAL_PLACES_OTHER"]))
531	              .alias("PREMREX")
532	        eqdci_ib = eqdci_ib.with_columns([
533	            (pl.col("PREMREX") * pl.col("SPOTRT")).alias("PREMRECRM")
534	        ibnmyr = eqdci_ib.filter(pl.col("INVCURR") == REPORT_CONFIG["MYR_CURRENCY"])
535	        ibnfcy = eqdci_ib.filter(pl.col("INVCURR") != REPORT_CONFIG["MYR_CURRENCY"])
536	        print(f"  Interbank MYR: {len(ibnmyr):,} rows, FCY: {len(ibnfcy):,} rows")
  Interbank MYR: 0 rows, FCY: 0 rows
537	    text_path = get_output_path("TEXT", date_vars)
538	    return format_path_with_date(OUTPUT_PATHS[file_key], date_vars)
539	    ensure_directory(text_path)
540	    print(f"\nWriting DCITXT output to {text_path}...")

Writing DCITXT output to /host_pq/mis/output/report/DCI_NR_23.txt...
541	    timestamp = datetime.now().strftime("%H:%M %A, %B %d, %Y")
542	        "Obs CUSTICKETNO                    TICKETNO CUSTNAME                    "
543	    CUS_HDR = (
544	        "Obs CUSTICKETNO TICKETNO CUSTNAME                      CUSTRES CUSTLOC"
545	    IBN_HDR = (
546	    with open(text_path, "w") as f:
547	        page = 1
548	        f.write(f"{' '*52}PUBLIC BANK BERHAD{' '*60}{timestamp}   {page}\n")
549	        f.write(f"{' '*82}DAILY EXTRACTION OF DCI/CRA CUSTOMER FOR MYR AS AT {RDATE}\n")
550	        f.write(CUS_HDR)
551	        for obs, row in enumerate(cusmyr.iter_rows(named=True), 1):
552	            write_cus_row(f, obs, row)
553	    custcode = to_int(row.get('CUSTCODE', 0)) or 0
554	    if val is None:
555	    try:
556	        return int(float(val))
557	    invamt = to_float(row.get('INVAMT', 0)) or 0.0
558	    if val is None:
559	    try:
560	        return float(val)
561	    altamt = to_float(row.get('ALTAMT', 0)) or 0.0
562	        return None
563	    tenor = to_int(row.get('TENOR', 0)) or 0
564	    spotrt = to_float(row.get('SPOTRT', 0)) or 0.0
565	    dcirt = to_float(row.get('DCIRT', 0)) or 0.0
566	    accint = to_float(row.get('ACCINT', 0)) or 0.0
567	    accintrm = to_float(row.get('ACCINTRM', 0)) or 0.0
568	    prempaid = to_float(row.get('PREMPAID', 0)) or 0.0
569	    prempaidrm = to_float(row.get('PREMPAIDRM', 0)) or 0.0
570	    f_obj.write(
571	        f"{obs:>3} "
572	        f"{str(row.get('CUSTICKETNO','') or ''):<30} "
573	        f"{str(row.get('TICKETNO','') or ''):<7} "
574	        f"{str(row.get('CUSTNAME','') or ''):<27} "
575	        f"{custcode:>5} "
576	        f"{str(row.get('BRANCH','') or ''):<3} "
577	        f"{str(row.get('INVCURAC','') or ''):<11} "
578	        f"{str(row.get('ALTCURAC','') or ''):<11} "
579	        f"{str(row.get('INVCURR','') or ''):<3} "
580	        f"{str(row.get('ALTCURR','') or ''):<3} "
581	        f"{invamt:>10.2f} "
582	        f"{altamt:>10.2f} "
583	        f"{tenor:>5} "
584	        f"{spotrt:>11.7f} "
585	        f"{dcirt:>8.5f} "
586	        f"{str(row.get('STATUSIND','') or ''):<15} "
587	        f"{format_ddmmyy8(row.get('STARTDT','')):>8} "
588	    if not date_str:
589	    s = str(date_str).strip()
590	    if not s:
591	    if len(s) == 8 and s[2] == '/' and s[5] == '/':
592	    s = s.replace('/', '-')
593	    parts = s.split('-')
594	    if len(parts) == 3 and all(p.strip().isdigit() for p in parts):
595	        yyyy, mm, dd = parts
596	        yy = yyyy[-2:] if len(yyyy) == 4 else yyyy.zfill(2)
597	        return f"{dd.zfill(2)}/{mm.zfill(2)}/{yy}"
598	        f"{format_ddmmyy8(row.get('MATDT','')):>8} "
599	        f"{accint:>10.2f} "
600	        f"{accintrm:>10.2f} "
601	        f"{prempaid:>10.2f} "
602	        f"{prempaidrm:>10.2f}\n"
603	        if len(cusmyr) > 0:
604	            f.write(f"{' '*77}{'='*10} {'='*10} {'='*10} {'='*10}\n")
605	            f.write(f"{' '*77}"
606	                    f"{cusmyr['ACCINT'].sum():>10.2f} "
607	                    f"{cusmyr['ACCINTRM'].sum():>10.2f} "
608	                    f"{cusmyr['PREMPAID'].sum():>10.2f} "
609	                    f"{cusmyr['PREMPAIDRM'].sum():>10.2f}\n")
610	        if len(cusfcy) > 0:
611	            page += 1
612	            ts = datetime.now().strftime("%H:%M %A, %B %d, %Y")
613	            f.write(f"\n{' '*52}PUBLIC BANK BERHAD{' '*60}{ts}   {page}\n")
614	            f.write(f"{' '*82}DAILY EXTRACTION OF DCI/CRA CUSTOMER FOR FCY AS AT {RDATE}\n")
615	            f.write(CUS_HDR)
616	            for obs, row in enumerate(cusfcy.iter_rows(named=True), 1):
617	                write_cus_row(f, obs, row)
618	            if len(cusfcy) > 0:
619	                f.write(f"{' '*77}{'='*10} {'='*10} {'='*10} {'='*10}\n")
620	                f.write(f"{' '*77}"
621	                        f"{cusfcy['ACCINT'].sum():>10.2f} "
622	                        f"{cusfcy['ACCINTRM'].sum():>10.2f} "
623	                        f"{cusfcy['PREMPAID'].sum():>10.2f} "
624	                        f"{cusfcy['PREMPAIDRM'].sum():>10.2f}\n")
625	        if len(ibnmyr) > 0:
626	        if len(ibnfcy) > 0:
627	    print(f"  [OK] DCITXT written to {text_path}")
  [OK] DCITXT written to /host_pq/mis/output/report/DCI_NR_23.txt
628	    print("\nBuilding DCI final output...")

Building DCI final output...
629	    dcimyr = pl.DataFrame()
630	    if cusmyr.width > 0 or ibnmyr.width > 0:
631	        frames = []
632	        if cusmyr.width > 0:
633	            frames.append(cusmyr)
634	        if ibnmyr.width > 0:
635	            frames.append(ibnmyr)
636	        dcimyr = safe_concat(frames)
637	        print(f"  Combined data: {len(dcimyr)} rows")
  Combined data: 40 rows
638	    dci_final = pl.DataFrame()
639	    if len(dcimyr) > 0:
640	        dcimyr = dcimyr.with_columns([
641	            pl.when(pl.col("TYPE") == "C")
642	              .then(pl.col("PREMPAID") if "PREMPAID" in dcimyr.columns else pl.lit(None).cast(pl.Float64))
643	              .otherwise(pl.col("PREMREC") if "PREMREC" in dcimyr.columns else pl.lit(None).cast(pl.Float64))
644	              .alias("PREMIUM"),
645	            pl.lit(today).alias("REPTDATS")
646	        def calc_elday(d):
647	        dcimyr = dcimyr.with_columns([
648	            pl.col("REPTDATS").map_elements(calc_elday, return_dtype=pl.Utf8).alias("ELDAY")
649	            dd = d.day
650	            mm = d.month
651	            yy = d.year
652	            elday = ELDAY_MAPPING.get(dd, 'DAYX')
653	            if mm in (4, 6, 9, 11) and dd == 30:
654	            if mm == 2:
655	            return elday
656	        records = []
657	        for row in dcimyr.iter_rows(named=True):
658	            accintrm = row.get("ACCINTRM")
659	            if accintrm not in (None, 0):
660	                records.append({
661	                    "BNMCODE": BNM_CODES["ACCINTRM"],
662	                    "ELDAY": row["ELDAY"],
663	                    "REPTDATS": row["REPTDATS"],
664	                    "AMOUNT": accintrm
665	            premium = row.get("PREMIUM")
666	            if premium not in (None, 0):
667	                records.append({
668	                    "BNMCODE": BNM_CODES["PREMIUM"],
669	                    "ELDAY": row["ELDAY"],
670	                    "REPTDATS": row["REPTDATS"],
671	                    "AMOUNT": premium
672	        if records:
673	            dci_final = pl.DataFrame(records).group_by(["BNMCODE", "ELDAY", "REPTDATS"]).agg(
674	                pl.sum("AMOUNT").alias("AMOUNT")
675	            ).sort(["BNMCODE", "ELDAY", "REPTDATS"])
676	            print(f"  DCI final: {len(dci_final):,} records")
  DCI final: 2 records
677	    print("\nWriting output files...")

Writing output files...
678	    sas_path = get_output_path("SAS", date_vars)
679	    if len(dci_final) > 0:
680	        print(f"\nWriting SAS dataset to {sas_path}...")

Writing SAS dataset to /host_pq/mis/output/report/dci124.sas7bdat...
681	        write_sas_file(dci_final, sas_path)
682	    try:
683	        import pyreadstat
684	        if hasattr(pyreadstat, 'write_sas7bdat'):
685	    try:
686	        import saspy
687	        print("  Connecting to SAS session...")
  Connecting to SAS session...
688	        sas = saspy.SASsession()
Using SAS Config named: default
SAS Connection established. Subprocess id is 3880630

689	        df_pd = df.to_pandas()
690	        filename = os.path.basename(file_path)
691	        dataset_name = filename.replace('.sas7bdat', '')
692	        output_dir = os.path.dirname(file_path)
693	        ensure_directory(file_path)
694	        print(f"  Writing dataset to WORK library: {dataset_name}...")
  Writing dataset to WORK library: dci124...
695	        sas.df2sd(df_pd, table=dataset_name, libref='work')
696	        print(f"  Creating permanent library at: {output_dir}")
  Creating permanent library at: /host_pq/mis/output/report
697	        sas.submit(f'''
698	            libname outlib "{output_dir}";
699	                select {dataset_name};
700	        if os.path.exists(file_path):
701	            print(f"  [OK] SAS dataset written: {file_path}")
  [OK] SAS dataset written: /host_pq/mis/output/report/dci124.sas7bdat
702	            return True
703	    print("\n" + "=" * 80)

================================================================================
704	    if ENABLE_SFTP:
705	        print("SFTP upload disabled (ENABLE_SFTP=False) - skipping DRR upload.")
SFTP upload disabled (ENABLE_SFTP=False) - skipping DRR upload.
706	        print(f"  Local DCITXT is at: {text_path}")
  Local DCITXT is at: /host_pq/mis/output/report/DCI_NR_23.txt
707	    print("\n" + "=" * 80)

================================================================================
708	    print(f"EIBDCITX completed successfully for {RDATE}!")
EIBDCITX completed successfully for 23/12/26!
709	    print("=" * 80)
================================================================================
SAS Connection terminated. Subprocess id was 3880630

Total time elapsed : 00:00:42
Program end : 2026/12/24 18:08:43

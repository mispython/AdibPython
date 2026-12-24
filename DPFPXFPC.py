******************************************************
* Job:      EIBDCITX                                 *
* Location: /sas/pythonITD/mis/Job                   *
*                                                    *
* Modified: Thursday, December 24, 2026, 05:18:10 PM *
******************************************************
Program start : 2026/12/24 17:20:17

1	"""
2	import os, sys
3	from datetime import date, datetime, timedelta
4	from pathlib import Path
5	import polars as pl
6	import pyreadstat
7	today = date.today() - timedelta(days=1)
8	REPTDAY   = f"{today.day:02d}"
9	REPTMON   = f"{today.month:02d}"
10	REPTYEAR  = f"{today.year % 100:02d}"
11	REPTYEAR4 = f"{today.year:04d}"
12	RDATE     = today.strftime("%d/%m/%y")
13	    "DPFL":       f"/host_pq/mis/input/textfile/dci/DPFL_BRH_{REPTYEAR4}{REPTMON}{REPTDAY}.txt",
14	    "EQFL":       f"/sasdata/rawdata/eq/UTSASDCID_{REPTYEAR4}{REPTMON}{REPTDAY}.txt",
15	    "CRA":        f"/sasdata/rawdata/deposit/DPCRATXT_{REPTYEAR4}{REPTMON}{REPTDAY}",
16	    "CFA":        f"/sasdata/rawdata/deposit/DPCFATXT_{REPTYEAR4}{REPTMON}{REPTDAY}",
17	    "FNT":        f"/sasdata/rawdata/deposit/DPCFARNT_{REPTYEAR4}{REPTMON}{REPTDAY}",
18	    "EQRATE":     f"/dwh/eq_d/eqrate{REPTYEAR}{REPTMON}{REPTDAY}.sas7bdat",
19	    "CRA_EQ":     f"/dwh/eq_d/cra{REPTYEAR}{REPTMON}{REPTDAY}.sas7bdat",
20	    "MNITB_SAV":  f"/sas/deposit/dwh/integration/intg_dp_acct_saving.sas7bdat",
21	    "MNITB_CUR":  f"/sas/deposit/dwh/integration/intg_dp_acct_current.sas7bdat",
22	    "DCID":       f"/dwh/dci/dcid{REPTYEAR}{REPTMON}{REPTDAY}.sas7bdat",
23	PATHS = {
24	CRA_RECORD_LENGTH = 1017
25	CFA_RECORD_LENGTH = 1015
26	FNT_RECORD_LENGTH = 1912
27	def decode_ebcdic_text(raw):
28	def unpack_packed_decimal(raw_bytes, decimal_places=0):
29	def parse_ebcdic_yymmdd10(text):
30	CRA_LAYOUT = [
31	CFA_LAYOUT = [
32	def hdr(title, ch="="):
33	def sub(title):
34	def show_columns(df, name, limit=50):
35	def safe_load_sas(path):
36	def load_ebcdic_records(path, record_length, layout, name):
37	def section_files():
38	def section_cra_eq():
39	def section_cra_cfa():
40	def section_eqfl():
41	def section_eqrate():
42	def section_mnitb_dcid():
43	def section_dpfl():
44	def section_expected_counts():
45	def section_bug_checklist():
46	def main():
47	if __name__ == "__main__":
48	    main()
49	    print(f"EIBDCITX diagnostics for report date {RDATE} (today-1 = {today.isoformat()})")
EIBDCITX diagnostics for report date 23/12/26 (today-1 = 2026-12-23)
50	    section_files()
51	    hdr("1. INPUT FILE EXISTENCE")
52	    print("\n" + ch * 90)

==========================================================================================
53	    print(title)
1. INPUT FILE EXISTENCE
54	    print(ch * 90)
==========================================================================================
55	    for k, p in PATHS.items():
56	        exists = os.path.exists(p)
57	        size = f"{os.path.getsize(p):,}" if exists else "MISSING"
58	        print(f"  {k:<12} {'OK ' if exists else 'ERR'}  {size:>12}  {p}")
  DPFL         OK      8,923,418  /host_pq/mis/input/textfile/dci/DPFL_BRH_20261223.txt
  EQFL         OK        110,808  /sasdata/rawdata/eq/UTSASDCID_20261223.txt
  CRA          OK      1,830,600  /sasdata/rawdata/deposit/DPCRATXT_20261223
  CFA          OK         74,095  /sasdata/rawdata/deposit/DPCFATXT_20261223
  FNT          OK          1,912  /sasdata/rawdata/deposit/DPCFARNT_20261223
  EQRATE       OK        196,608  /dwh/eq_d/eqrate261223.sas7bdat
  CRA_EQ       OK        196,608  /dwh/eq_d/cra261223.sas7bdat
  MNITB_SAV    OK   2,041,249,792  /sas/deposit/dwh/integration/intg_dp_acct_saving.sas7bdat
  MNITB_CUR    OK    464,650,240  /sas/deposit/dwh/integration/intg_dp_acct_current.sas7bdat
  DCID         OK        131,072  /dwh/dci/dcid261223.sas7bdat
59	    for k in ("CRA", "CFA"):
60	        p = PATHS[k]
61	        if not os.path.exists(p) and os.path.exists(p + ".txt"):
62	    section_cra_eq()
63	    hdr("2. EQRT.CRA{yy}{mm}{dd}.sas7bdat  (RMCRA/FXCRA source - MISSING from your Python)")

==========================================================================================
2. EQRT.CRA{yy}{mm}{dd}.sas7bdat  (RMCRA/FXCRA source - MISSING from your Python)
==========================================================================================
64	    path = PATHS["CRA_EQ"]
65	    if not os.path.exists(path):
66	    df, err = safe_load_sas(path)
67	    try:
68	        df, _ = pyreadstat.read_sas7bdat(path)
69	        return pl.DataFrame(df), None
70	    if err:
71	    show_columns(df, "CRA_EQ")
72	    cols = list(df.columns)
73	    print(f"  {name}: {df.shape[0]:,} rows x {df.shape[1]} cols")
  CRA_EQ: 11 rows x 55 cols
74	    print(f"  columns ({len(cols)}): {cols[:limit]}{' ...' if len(cols) > limit else ''}")
  columns (55): ['DEALTYPE', 'DEALREF', 'CURRENCY', 'FACE_VALUE_ORI_STRUC', 'FACE_VALUE_ORI_FUND', 'FACE_VALUE_REDEEM_STRUC', 'FACE_VALUE_REDEEM_FUND', 'FACE_VALUE_FINAL_STRUC', 'FACE_VALUE_FINAL_FUND', 'SPOTRATE', 'FACE_VALUE_FINAL_STRUC_MYR', 'FACE_VALUE_FINAL_FUND_MYR', 'REC_PAY_TYPE_STRUC', 'REC_PAY_TYPE_FUND', 'INDEX_RATE_TYPE_STRUC', 'BENCHMARK_RATE_TYPE_STRUC', 'INDEX_RATE_TYPE_FUND', 'REC_RATE_STRUC', 'PAY_RATE_STRUC', 'REC_RATE_FUND', 'PAY_RATE_FUND', 'INT_PAY_STRUC', 'INT_REC_STRUC', 'INT_PAY_FUND', 'INT_REC_FUND', 'MTM_GAIN_AMT', 'MTM_LOSS_AMT', 'UPFRONT_FEE_STRUC', 'UPFRONT_FEE_FUND', 'TRANSFER_PRICE_AMT', 'PENALTY_FEE', 'TRADE_DT', 'VALUE_DT', 'BUSDATE', 'NXT_COUPON_DT_STRUC', 'NXT_COUPON_DT_FUND', 'MATURE_DT', 'ORI_TENURE_DAY', 'REMAIN_MAT_TENURE_DAY', 'REMAIN_MAT_TENURE_MTH', 'REMAIN_MAT_TENURE_GRP', 'PRICE_TENURE_DAY', 'PRICE_TENURE_MTH', 'PRICE_TENURE_GRP', 'ENTITY', 'PCC', 'CUSTNO', 'CUSTNAME', 'CUSTID', 'CUSTFISS'] ...
75	        "DEALREF":        "TICKETNO",
76	        "CURRENCY":       "INVCURR",
77	        "PAY_RATE_FUND":  "DCIRT",
78	        "VALUE_DT":       "STARTDT",
79	        "MATURE_DT":      "MATDT",
80	        "ORI_TENURE_DAY": "TENOR",
81	        "INT_PAY_FUND":   "ACCINT",
82	        "CUSTFISS":       None,
83	        "CUSTNAME":       None,
84	        "CUSTICKETNO":    None,
85	    expected = {
86	    sub("Column mapping (SAS RENAME=)")
87	    print("\n" + "-" * 90)

------------------------------------------------------------------------------------------
88	    print(title)
Column mapping (SAS RENAME=)
89	    print("-" * 90)
------------------------------------------------------------------------------------------
90	    for src, dst in expected.items():
91	        present = src in df.columns
92	        print(f"  {src:<18} {'OK ' if present else 'MISSING'}  -> {dst or '(kept)'}")
  DEALREF            OK   -> TICKETNO
  CURRENCY           OK   -> INVCURR
  PAY_RATE_FUND      OK   -> DCIRT
  VALUE_DT           OK   -> STARTDT
  MATURE_DT          OK   -> MATDT
  ORI_TENURE_DAY     OK   -> TENOR
  INT_PAY_FUND       OK   -> ACCINT
  CUSTFISS           OK   -> (kept)
  CUSTNAME           OK   -> (kept)
  CUSTICKETNO        MISSING  -> (kept)
93	    sub("SAS filter: STARTDT <= INDATES < MATDT AND CUSTCODE >= 80")

------------------------------------------------------------------------------------------
SAS filter: STARTDT <= INDATES < MATDT AND CUSTCODE >= 80
------------------------------------------------------------------------------------------
94	    work = df
95	    rename = {k: v for k, v in expected.items() if v}
96	    if all(c in work.columns for c in rename):
97	        work = work.rename(rename)
98	    if "CUSTFISS" in work.columns:
99	        work = work.with_columns(
100	            pl.col("CUSTFISS").cast(pl.Utf8).str.strip_chars()
101	              .cast(pl.Int64, strict=False).alias("CUSTCODE")
102	    if all(c in work.columns for c in ("STARTDT", "MATDT")):
103	        if work["STARTDT"].dtype != pl.Utf8:
104	            work = work.with_columns(
105	                pl.col("STARTDT").cast(pl.Utf8).str.slice(0, 10).alias("STARTDT"),
106	                pl.col("MATDT").cast(pl.Utf8).str.slice(0, 10).alias("MATDT"),
107	        today_s = today.strftime("%Y-%m-%d")
108	        before = work.height
109	        work = work.filter(
110	            (pl.col("STARTDT") <= today_s)
111	            & (today_s < pl.col("MATDT"))
112	            & (pl.col("CUSTCODE") >= 80)
113	        print(f"  {before:,} -> {work.height:,} rows after date+custcode filter")
  11 -> 0 rows after date+custcode filter
114	    sub("Currency split (SAS: IF INVCURR EQ 'MYR' THEN RMCRA ELSE FXCRA)")

------------------------------------------------------------------------------------------
Currency split (SAS: IF INVCURR EQ 'MYR' THEN RMCRA ELSE FXCRA)
------------------------------------------------------------------------------------------
115	    if "INVCURR" in work.columns:
116	        cur = work["INVCURR"].cast(pl.Utf8).str.strip_chars()
117	        print("  INVCURR value counts:")
  INVCURR value counts:
118	        print(work.group_by(pl.col("INVCURR")).len().sort("len", descending=True))
shape: (0, 2)
â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”
â”‚ INVCURR â”† len â”‚
â”‚ ---     â”† --- â”‚
â”‚ str     â”† u32 â”‚
â•žâ•â•â•â•â•â•â•â•â•â•ªâ•â•â•â•â•â•¡
â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”˜
119	        myr = work.filter(cur == "MYR")
120	        fcy = work.filter(cur != "MYR")
121	        print(f"  RMCRA (MYR): {myr.height:,} rows")
  RMCRA (MYR): 0 rows
122	        print(f"  FXCRA (FCY): {fcy.height:,} rows")
  FXCRA (FCY): 0 rows
123	        sub("RMCRA sample (MYR - expect the 3 FXRA rows)")

------------------------------------------------------------------------------------------
RMCRA sample (MYR - expect the 3 FXRA rows)
------------------------------------------------------------------------------------------
124	        cols = [c for c in ("CUSTICKETNO","CUSTNAME","INVCURR","CUSTCODE","ACCINT") if c in myr.columns]
125	        if cols:
126	            print(myr.select(cols).head(20))
shape: (0, 4)
â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”€â”€â”
â”‚ CUSTNAME â”† INVCURR â”† CUSTCODE â”† ACCINT â”‚
â”‚ ---      â”† ---     â”† ---      â”† ---    â”‚
â”‚ str      â”† str     â”† i64      â”† f64    â”‚
â•žâ•â•â•â•â•â•â•â•â•â•â•ªâ•â•â•â•â•â•â•â•â•â•ªâ•â•â•â•â•â•â•â•â•â•â•ªâ•â•â•â•â•â•â•â•â•¡
â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”€â”€â”€â”˜
127	        if "CUSTICKETNO" in myr.columns:
128	        sub("FXCRA sample (FCY - expect the ANZ row)")

------------------------------------------------------------------------------------------
FXCRA sample (FCY - expect the ANZ row)
------------------------------------------------------------------------------------------
129	        if cols:
130	            print(fcy.select(cols).head(20))
shape: (0, 4)
â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”€â”€â”
â”‚ CUSTNAME â”† INVCURR â”† CUSTCODE â”† ACCINT â”‚
â”‚ ---      â”† ---     â”† ---      â”† ---    â”‚
â”‚ str      â”† str     â”† i64      â”† f64    â”‚
â•žâ•â•â•â•â•â•â•â•â•â•â•ªâ•â•â•â•â•â•â•â•â•â•ªâ•â•â•â•â•â•â•â•â•â•â•ªâ•â•â•â•â•â•â•â•â•¡
â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”€â”€â”€â”˜
131	        if "CUSTNAME" in fcy.columns:
132	            anz = fcy.filter(pl.col("CUSTNAME").cast(pl.Utf8).str.contains("ANZ"))
133	            print(f"\n  ANZ rows in FXCRA: {anz.height}")

  ANZ rows in FXCRA: 0
134	            if anz.height:
135	    section_cra_cfa()
136	    hdr("3. CRA / CFA / FNT raw EBCDIC files")

==========================================================================================
3. CRA / CFA / FNT raw EBCDIC files
==========================================================================================
137	        ("CRA", CRA_RECORD_LENGTH, CRA_LAYOUT),
138	        ("CFA", CFA_RECORD_LENGTH, CFA_LAYOUT),
139	    for key, length, layout in [
140	        sub(f"{key}")

------------------------------------------------------------------------------------------
CRA
------------------------------------------------------------------------------------------
141	        p = PATHS[key]
142	        if not os.path.exists(p) and os.path.exists(p + ".txt"):
143	        df = load_ebcdic_records(p, length, layout, key)
144	    if not os.path.exists(path):
145	    with open(path, "rb") as f:
146	        raw = f.read()
147	    total = len(raw)
148	    print(f"  {name}: size={total:,} bytes, rec_len={record_length}, "
149	          f"records={total // record_length}, remainder={total % record_length}")
  CRA: size=1,830,600 bytes, rec_len=1017, records=1800, remainder=0
150	    if total == 0:
151	    n = total // record_length
152	    rows = []
153	    for i in range(n):
154	        rec = raw[i * record_length:(i + 1) * record_length]
155	        if not rec.strip(b"\x00"):
156	        row = {}
157	        for fname, start, length, kind, dec in layout:
158	            chunk = rec[start:start + length]
159	            if kind == "text":
160	                row[fname] = decode_ebcdic_text(chunk)
161	    try:
162	        return raw.decode("cp037").strip()
163	            elif kind == "date":
164	            elif kind == "pd":
165	                row[fname] = unpack_packed_decimal(chunk, dec)
166	    if not raw_bytes:
167	    digits = []
168	    for b in raw_bytes[:-1]:
169	        digits.append((b >> 4) & 0x0F)
170	        digits.append(b & 0x0F)
171	    last = raw_bytes[-1]
172	    digits.append((last >> 4) & 0x0F)
173	    sign = last & 0x0F
174	    if any(d > 9 for d in digits):
175	    s = "".join(str(d) for d in digits)
176	    v = int(s) if s else 0
177	    if sign == 0xD:
178	    if decimal_places > 0:
179	    return v
180	        v = v / (10 ** decimal_places)
181	                row[fname] = parse_ebcdic_yymmdd10(decode_ebcdic_text(chunk))
182	    text = text.strip()
183	    if not text:
184	    text = text.replace("/", "-")
185	    parts = text.split("-")
186	    if len(parts) == 3 and all(p.isdigit() for p in parts):
187	        yyyy, mm, dd = parts
188	        return f"{yyyy}-{mm.zfill(2)}-{dd.zfill(2)}"
189	        rows.append(row)
190	    return pl.DataFrame(rows) if rows else pl.DataFrame()
191	        if df is None or df.height == 0:
192	        show_columns(df, key)
  CRA: 1,800 rows x 12 cols
  columns (12): ['BRANCH', 'CUSTICKETNO', 'INVCURAC', 'CUSTNAME', 'INVAMT', 'STARTDT', 'MATDT', 'DCIRT', 'TENOR', 'INV_STATUS', 'ACCINT', 'CUSTCODE_DB2']
193	        if "CUSTCODE_DB2" in df.columns:
194	            print("  CUSTCODE_DB2 sample:", df["CUSTCODE_DB2"].head(10).to_list())
  CUSTCODE_DB2 sample: ['78', '78', '78', '78', '78', '78', '78', '78', '78', '78']
195	        if "INV_STATUS" in df.columns:
196	            print("\n  INV_STATUS value counts:")

  INV_STATUS value counts:
197	            print(df.group_by("INV_STATUS").len().sort("len", descending=True))
shape: (5, 2)
â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”
â”‚ INV_STATUS â”† len  â”‚
â”‚ ---        â”† ---  â”‚
â”‚ str        â”† u32  â”‚
â•žâ•â•â•â•â•â•â•â•â•â•â•â•â•ªâ•â•â•â•â•â•â•¡
â”‚ ACT        â”† 1526 â”‚
â”‚ FAC        â”† 233  â”‚
â”‚ CCC        â”† 32   â”‚
â”‚ CES        â”† 5    â”‚
â”‚ FCC        â”† 4    â”‚
â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”€â”˜
198	            valid_sas = {"ACT","CEP","CEU","CCU","CMU","FEP","FEU","FCU","FMU","FAC"}
199	            valid_py  = {"ACT","CEP","CEU","CCU","CMU","FAC"}
200	            statuses = set(df["INV_STATUS"].drop_nulls().cast(pl.Utf8).str.strip_chars().to_list())
201	            print(f"  statuses seen:      {sorted(statuses)}")
  statuses seen:      ['ACT', 'CCC', 'CES', 'FAC', 'FCC']
202	            print(f"  SAS VALID:          {sorted(valid_sas)}")
  SAS VALID:          ['ACT', 'CCU', 'CEP', 'CEU', 'CMU', 'FAC', 'FCU', 'FEP', 'FEU', 'FMU']
203	            print(f"  Python VALID:       {sorted(valid_py)}")
  Python VALID:       ['ACT', 'CCU', 'CEP', 'CEU', 'CMU', 'FAC']
204	            missing_from_py = valid_sas - valid_py
205	            if missing_from_py:
206	                print(f"  *** Python is MISSING statuses: {sorted(missing_from_py)} ***")
  *** Python is MISSING statuses: ['FCU', 'FEP', 'FEU', 'FMU'] ***
207	            unexpected = statuses - valid_sas
208	            if unexpected:
209	                print(f"  *** Statuses in file not in SAS valid list: {sorted(unexpected)} ***")
  *** Statuses in file not in SAS valid list: ['CCC', 'CES', 'FCC'] ***
210	        if "CUSTICKETNO" in df.columns:
211	            fx = df.filter(pl.col("CUSTICKETNO").cast(pl.Utf8).str.contains("FXRA"))
212	            print(f"\n  FXRA rows in {key} file: {fx.height}")

  FXRA rows in CRA file: 237
213	            if fx.height:
214	                print("  (surprising - FXRA should come from EQRT.CRA, not this file)")
  (surprising - FXRA should come from EQRT.CRA, not this file)
215	                print(fx.select([c for c in ("CUSTICKETNO","INV_STATUS","INVCURAC") if c in fx.columns]).head(10))
shape: (10, 3)
â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”
â”‚ CUSTICKETNO        â”† INV_STATUS â”† INVCURAC   â”‚
â”‚ ---                â”† ---        â”† ---        â”‚
â”‚ str                â”† str        â”† i64        â”‚
â•žâ•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•ªâ•â•â•â•â•â•â•â•â•â•â•â•â•ªâ•â•â•â•â•â•â•â•â•â•â•â•â•¡
â”‚ JPN/FXRA002/000005 â”† FAC        â”† 3217269300 â”‚
â”‚ JPN/FXRA002/000006 â”† FAC        â”† 6455603036 â”‚
â”‚ JPN/FXRA002/000007 â”† FAC        â”† 5041978836 â”‚
â”‚ JPN/FXRA002/000008 â”† FAC        â”† 5002999932 â”‚
â”‚ JPN/FXRA002/000009 â”† FAC        â”† 3120178716 â”‚
â”‚ BCM/FXRA001/000007 â”† FAC        â”† 4574627202 â”‚
â”‚ TCS/FXRA002/000009 â”† FAC        â”† 4648382101 â”‚
â”‚ PIH/FXRA001/000007 â”† FAC        â”† 4447095514 â”‚
â”‚ PIH/FXRA002/000009 â”† FAC        â”† 5011498817 â”‚
â”‚ PIH/FXRA002/000010 â”† FAC        â”† 3072494805 â”‚
â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜
216	            anz = df.filter(pl.col("CUSTNAME").cast(pl.Utf8).str.contains("ANZ")) if "CUSTNAME" in df.columns else pl.DataFrame()
217	            if anz.height:
218	        if key == "CFA":

------------------------------------------------------------------------------------------
CFA
------------------------------------------------------------------------------------------
  CFA: size=74,095 bytes, rec_len=1015, records=73, remainder=0
  CFA: 73 rows x 13 cols
  columns (13): ['BRANCH', 'CUSTICKETNO', 'INVCURAC', 'CUSTNAME', 'TRANCHE', 'INVAMT', 'STARTDT', 'MATDT', 'DCIRT', 'TENOR', 'INV_STATUS', 'ACCINT', 'CUSTCODE_DB2']
  CUSTCODE_DB2 sample: ['78', '78', '78', '78', '78', '96', '78', '78', '78', '78']

  INV_STATUS value counts:
shape: (2, 2)
â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”
â”‚ INV_STATUS â”† len â”‚
â”‚ ---        â”† --- â”‚
â”‚ str        â”† u32 â”‚
â•žâ•â•â•â•â•â•â•â•â•â•â•â•â•ªâ•â•â•â•â•â•¡
â”‚ ACT        â”† 71  â”‚
â”‚ CCC        â”† 2   â”‚
â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”˜
  statuses seen:      ['ACT', 'CCC']
  SAS VALID:          ['ACT', 'CCU', 'CEP', 'CEU', 'CMU', 'FAC', 'FCU', 'FEP', 'FEU', 'FMU']
  Python VALID:       ['ACT', 'CCU', 'CEP', 'CEU', 'CMU', 'FAC']
  *** Python is MISSING statuses: ['FCU', 'FEP', 'FEU', 'FMU'] ***
  *** Statuses in file not in SAS valid list: ['CCC'] ***

  FXRA rows in CFA file: 0
219	            if "TRANCHE" in df.columns:
220	                print(f"\n  CFA TRANCHE populated: {df['TRANCHE'].is_not_null().sum()} / {df.height}")

  CFA TRANCHE populated: 73 / 73
221	                print("  TRANCHE sample:", df["TRANCHE"].head(5).to_list())
  TRANCHE sample: ['CRA004', 'CRA004', 'CRA004', 'CRA004', 'CRA004']
222	    sub("FNT")

------------------------------------------------------------------------------------------
FNT
------------------------------------------------------------------------------------------
223	    p = PATHS["FNT"]
224	    if not os.path.exists(p):
225	    with open(p, "rb") as f:
226	        raw = f.read()
227	    total = len(raw)
228	    print(f"  FNT: size={total:,} bytes, rec_len={FNT_RECORD_LENGTH}, "
229	          f"records={total // FNT_RECORD_LENGTH}, remainder={total % FNT_RECORD_LENGTH}")
  FNT: size=1,912 bytes, rec_len=1912, records=1, remainder=0
230	    n = total // FNT_RECORD_LENGTH
231	    rows = []
232	    for i in range(n):
233	        rec = raw[i * FNT_RECORD_LENGTH:(i + 1) * FNT_RECORD_LENGTH]
234	        if not rec.strip(b"\x00"):
235	        rows.append({
236	            "TRANCHE":  decode_ebcdic_text(rec[0:50]),
237	            "INVCURR":  decode_ebcdic_text(rec[1909:1912]),
238	    fnt = pl.DataFrame(rows)
239	    print(f"  FNT: {fnt.height:,} rows")
  FNT: 1 rows
240	    if fnt.height:
241	        print("  FNT INVCURR value counts:")
  FNT INVCURR value counts:
242	        print(fnt.group_by("INVCURR").len().sort("len", descending=True))
shape: (1, 2)
â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”
â”‚ INVCURR â”† len â”‚
â”‚ ---     â”† --- â”‚
â”‚ str     â”† u32 â”‚
â•žâ•â•â•â•â•â•â•â•â•â•ªâ•â•â•â•â•â•¡
â”‚ USD     â”† 1   â”‚
â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”˜
243	        print("  FNT sample:")
  FNT sample:
244	        print(fnt.head(5))
shape: (1, 2)
â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”€â”€â”€â”
â”‚ TRANCHE â”† INVCURR â”‚
â”‚ ---     â”† ---     â”‚
â”‚ str     â”† str     â”‚
â•žâ•â•â•â•â•â•â•â•â•â•ªâ•â•â•â•â•â•â•â•â•â•¡
â”‚ CRA004  â”† USD     â”‚
â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜
245	        cfa_path = PATHS["CFA"]
246	        if not os.path.exists(cfa_path) and os.path.exists(cfa_path + ".txt"):
247	        cfa = load_ebcdic_records(cfa_path, CFA_RECORD_LENGTH, CFA_LAYOUT, "CFA")
  CFA: size=74,095 bytes, rec_len=1015, records=73, remainder=0
248	        if cfa is not None and cfa.height and "TRANCHE" in cfa.columns:
249	            joined = cfa.join(fnt.select(["TRANCHE","INVCURR"]), on="TRANCHE", how="left")
250	            matched = joined.filter(pl.col("INVCURR").is_not_null()).height
251	            print(f"\n  CFA -> FNT join: {matched:,} / {cfa.height:,} matched")

  CFA -> FNT join: 73 / 73 matched
252	            print("  CFA INVCURR after FNT join:")
  CFA INVCURR after FNT join:
253	            print(joined.group_by("INVCURR").len().sort("len", descending=True))
shape: (1, 2)
â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”
â”‚ INVCURR â”† len â”‚
â”‚ ---     â”† --- â”‚
â”‚ str     â”† u32 â”‚
â•žâ•â•â•â•â•â•â•â•â•â•ªâ•â•â•â•â•â•¡
â”‚ USD     â”† 73  â”‚
â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”˜
254	    section_eqfl()
255	    hdr("4. EQFL pipe-delimited file")

==========================================================================================
4. EQFL pipe-delimited file
==========================================================================================
256	    p = PATHS["EQFL"]
257	    if not os.path.exists(p):
258	    columns = [
259	    with open(p, "r", encoding="utf-8", errors="replace") as f:
260	        lines = f.read().splitlines()
261	    print(f"  EQFL: {len(lines):,} lines total")
  EQFL: 243 lines total
262	    if len(lines) > 1:
263	        print(f"  line 1 (header? FIRSTOBS=2 in SAS): {lines[0][:120]!r}")
  line 1 (header? FIRSTOBS=2 in SAS): '             |     23122026|   |                                   |          |  |  |      |   |   |   |   |   |        '
264	        print(f"  line 2: {lines[1][:120]!r}")
  line 2: 'Z34307       |Z34308       |   |CIMB BANK BHD                      |WCS52854  | 2|MY|BBMB  |KL |BB |DCI|USD|AUD|      11'
265	    data = []
266	    for line in lines[1:]:
267	        if not line.strip():
268	        fields = line.split("|")
269	        if len(fields) > len(columns):
270	        elif len(fields) < len(columns):
271	        data.append({columns[i]: fields[i].strip() for i in range(len(columns))})
272	    df = pl.DataFrame(data) if data else pl.DataFrame(schema={c: pl.Utf8 for c in columns})
273	    show_columns(df, "EQFL")
  EQFL: 242 rows x 38 cols
  columns (38): ['CUSTICKETNO', 'TICKETNO', 'BRANCH', 'CUSTNAME', 'DEALID', 'FISSCODE', 'CUSTRES', 'CUSTMNE', 'CUSTLOC', 'EQCUSTYP', 'PRODUCT', 'INVCURR', 'ALTCURR', 'INVAMT', 'INVAMTRM', 'ALTAMT', 'TRADEDT', 'STARTDT', 'FIXINGDT', 'MATDT', 'STOPDT', 'TENOR', 'STRIKERT', 'SPOTRT', 'DCIRT', 'ACCINTAMT', 'TOTINTAMT', 'ACCINTRM', 'MMRT', 'RSPOTRT', 'PREMREC', 'PREMPAID', 'PROFIT', 'PROFITMYR', 'UNWINDCOST', 'STATUSIND', 'STATUS', 'TYPE']
274	    if "TYPE" in df.columns:
275	        print("\n  TYPE value counts:")

  TYPE value counts:
276	        print(df.group_by("TYPE").len().sort("len", descending=True))
shape: (2, 2)
â”Œâ”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”
â”‚ TYPE â”† len â”‚
â”‚ ---  â”† --- â”‚
â”‚ str  â”† u32 â”‚
â•žâ•â•â•â•â•â•â•ªâ•â•â•â•â•â•¡
â”‚ I    â”† 121 â”‚
â”‚ C    â”† 121 â”‚
â””â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”˜
277	    if "FISSCODE" in df.columns:
278	        print("\n  FISSCODE value counts (all):")

  FISSCODE value counts (all):
279	        print(df.group_by("FISSCODE").len().sort("len", descending=True).head(20))
shape: (2, 2)
â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”
â”‚ FISSCODE â”† len â”‚
â”‚ ---      â”† --- â”‚
â”‚ str      â”† u32 â”‚
â•žâ•â•â•â•â•â•â•â•â•â•â•ªâ•â•â•â•â•â•¡
â”‚ 0        â”† 236 â”‚
â”‚ 2        â”† 6   â”‚
â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”˜
280	        fc_int = df["FISSCODE"].cast(pl.Int64, strict=False)
281	        print(f"\n  FISSCODE >= 80 rows: {int((fc_int >= 80).sum() or 0):,}")

  FISSCODE >= 80 rows: 0
282	        print(f"  FISSCODE null/NaN: {fc_int.is_null().sum():,}")
  FISSCODE null/NaN: 0
283	    if "INVCURR" in df.columns:
284	        print("\n  INVCURR value counts:")

  INVCURR value counts:
285	        print(df.group_by("INVCURR").len().sort("len", descending=True))
shape: (8, 2)
â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”
â”‚ INVCURR â”† len â”‚
â”‚ ---     â”† --- â”‚
â”‚ str     â”† u32 â”‚
â•žâ•â•â•â•â•â•â•â•â•â•ªâ•â•â•â•â•â•¡
â”‚ MYR     â”† 180 â”‚
â”‚ USD     â”† 22  â”‚
â”‚ SGD     â”† 16  â”‚
â”‚ AUD     â”† 10  â”‚
â”‚ JPY     â”† 4   â”‚
â”‚ GBP     â”† 4   â”‚
â”‚ EUR     â”† 4   â”‚
â”‚ NZD     â”† 2   â”‚
â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”˜
286	    if "CUSTNAME" in df.columns:
287	        anz = df.filter(pl.col("CUSTNAME").str.contains("ANZ"))
288	        print(f"\n  ANZ rows in EQFL: {anz.height}")

  ANZ rows in EQFL: 0
289	        if anz.height:
290	        fx = df.filter(pl.col("CUSTICKETNO").str.contains("FXRA"))
291	        print(f"\n  FXRA rows in EQFL: {fx.height}")

  FXRA rows in EQFL: 0
292	    if all(c in df.columns for c in ("STARTDT","MATDT")):
293	        today_s = today.strftime("%Y-%m-%d")
294	        s = df["STARTDT"].str.slice(0, 10)
295	        m = df["MATDT"].str.slice(0, 10)
296	        keep = (s <= today_s) & (m >= today_s)
297	        print(f"\n  STARTDT <= {today_s} <= MATDT: {int(keep.sum()):,} / {df.height:,}")

  STARTDT <= 2026-12-23 <= MATDT: 202 / 242
298	        keep_strict = (s <= today_s) & (m > today_s)
299	        print(f"  STARTDT <= {today_s} <  MATDT: {int(keep_strict.sum()):,} / {df.height:,}")
  STARTDT <= 2026-12-23 <  MATDT: 202 / 242
300	    section_eqrate()
301	    hdr("5. EQRATE")

==========================================================================================
5. EQRATE
==========================================================================================
302	    p = PATHS["EQRATE"]
303	    if not os.path.exists(p):
304	    df, err = safe_load_sas(p)
305	    if err:
306	    show_columns(df, "EQRATE")
  EQRATE: 57 rows x 7 cols
  columns (7): ['CURRENCY', 'CCYNO', 'CCYNAME', 'SPOTRATE', 'CCYUNIT', 'RECIPROC', 'BUSDATE']
307	    ccy_col = next((c for c in ("CURRENCY","INVCURR") if c in df.columns), None)
308	    if ccy_col:
309	        print(f"\n  {ccy_col} value counts:")

  CURRENCY value counts:
310	        print(df.group_by(ccy_col).len().sort("len", descending=True))
shape: (57, 2)
â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”
â”‚ CURRENCY â”† len â”‚
â”‚ ---      â”† --- â”‚
â”‚ str      â”† u32 â”‚
â•žâ•â•â•â•â•â•â•â•â•â•â•ªâ•â•â•â•â•â•¡
â”‚ KES      â”† 1   â”‚
â”‚ MYR      â”† 1   â”‚
â”‚ CZK      â”† 1   â”‚
â”‚ BDT      â”† 1   â”‚
â”‚ LKR      â”† 1   â”‚
â”‚ â€¦        â”† â€¦   â”‚
â”‚ RON      â”† 1   â”‚
â”‚ ILS      â”† 1   â”‚
â”‚ HKD      â”† 1   â”‚
â”‚ CLP      â”† 1   â”‚
â”‚ IDR      â”† 1   â”‚
â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”˜
311	        usd = df.filter(pl.col(ccy_col).cast(pl.Utf8) == "USD")
312	        print(f"\n  USD present: {usd.height > 0}")

  USD present: True
313	    section_mnitb_dcid()
314	    hdr("6. MNITB and DCID")

==========================================================================================
6. MNITB and DCID
==========================================================================================
315	    for key in ("MNITB_SAV", "MNITB_CUR"):
316	        sub(key)

------------------------------------------------------------------------------------------
MNITB_SAV
------------------------------------------------------------------------------------------
317	        p = PATHS[key]
318	        if not os.path.exists(p):
319	        df, err = safe_load_sas(p)
320	        if err:
321	        show_columns(df, key)
  MNITB_SAV: 6,676,454 rows x 87 cols
  columns (87): ['BRANCH', 'ACCTNO', 'NAME', 'TAXNO', 'DEBIT', 'CREDIT', 'CLOSEDT', 'REOPENDT', 'CUSTCODE', 'ORGCODE', 'ORGTYPE', 'INTYTD', 'FEEPD', 'PURPOSE', 'SECTOR', 'USER2', 'USER3', 'RISKCODE', 'LEDGBAL', 'OPENIND', 'STATCD', 'LASTTRAN', 'CHGIND', 'AVGAMT', 'PRODUCT', 'RACE', 'DEPTYPE', 'INT1', 'INTPD', 'INTPLAN', 'CURBAL', 'CHQFLOAT', 'MTDLOWBA', 'BENINTPD', 'STATE', 'INTCYCODE', 'CURCODE', 'PBIND', 'INTRATE', 'YTDAVAMT', 'BDATE', 'INACTIVE', 'SECOND', 'ODXSAMT', 'BONUTYPE', 'SERVICE', 'BONUSANO', 'USER5', 'TRACKCD', 'EXODDATE'] ...
322	        if "ACCTNO" in df.columns:
323	            sample = df["ACCTNO"].cast(pl.Utf8).head(5).to_list()
324	            print(f"  ACCTNO sample: {sample}")
  ACCTNO sample: ['4000000213.0', '4000000310.0', '4000003004.0', '4000003235.0', '4000003429.0']
325	            lengths = df["ACCTNO"].cast(pl.Utf8).str.len_chars().value_counts().sort("count", descending=True)
326	            print(f"  ACCTNO lengths: {lengths.head(5).to_dicts()}")
  ACCTNO lengths: [{'ACCTNO': 12, 'count': 6676454}]
327	        if "CUSTCODE" in df.columns:
328	            print(f"  CUSTCODE min/max: {df['CUSTCODE'].min()} / {df['CUSTCODE'].max()}")
  CUSTCODE min/max: 0.0 / 96.0
329	        if "ENTITY_CD" in df.columns:
330	            print("  ENTITY_CD value counts:")
  ENTITY_CD value counts:
331	            print(df.group_by("ENTITY_CD").len().sort("len", descending=True).head(10))
shape: (2, 2)
â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”€â”€â”€â”
â”‚ ENTITY_CD â”† len     â”‚
â”‚ ---       â”† ---     â”‚
â”‚ str       â”† u32     â”‚
â•žâ•â•â•â•â•â•â•â•â•â•â•â•ªâ•â•â•â•â•â•â•â•â•â•¡
â”‚           â”† 4377037 â”‚
â”‚ PIBB      â”† 2299417 â”‚
â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜

------------------------------------------------------------------------------------------
MNITB_CUR
------------------------------------------------------------------------------------------
  MNITB_CUR: 1,117,731 rows x 149 cols
  columns (149): ['BRANCH', 'ACCTNO', 'NAME', 'TAXNO', 'DEBIT', 'CREDIT', 'CLOSEDT', 'REOPENDT', 'CUSTCODE', 'ODPLAN', 'RATE1', 'RATE2', 'RATE3', 'RATE4', 'RATE5', 'TODRATE', 'FLATRATE', 'BASERATE', 'ODSTAT', 'ORGCODE', 'ORGTYPE', 'LIMIT1', 'LIMIT2', 'LIMIT3', 'LIMIT4', 'LIMIT5', 'INTYTD', 'FEEPD', 'PURPOSE', 'COL1', 'COL2', 'COL3', 'COL4', 'COL5', 'SECTOR', 'USER2', 'USER3', 'RISKCODE', 'LEDGBAL', 'DATE_LST_DEP', 'OPENIND', 'STATCD', 'LASTTRAN', 'RETURNS_Y', 'CHGIND', 'AVGAMT', 'PRODUCT', 'RACE', 'DEPTYPE', 'INT1'] ...
  ACCTNO sample: ['3000000333.0', '3060000633.0', '3060000730.0', '3060001628.0', '3060002235.0']
  ACCTNO lengths: [{'ACCTNO': 12, 'count': 1117731}]
  CUSTCODE min/max: 0.0 / 99.0
  ENTITY_CD value counts:
shape: (2, 2)
â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”€â”€â”
â”‚ ENTITY_CD â”† len    â”‚
â”‚ ---       â”† ---    â”‚
â”‚ str       â”† u32    â”‚
â•žâ•â•â•â•â•â•â•â•â•â•â•â•ªâ•â•â•â•â•â•â•â•â•¡
â”‚           â”† 956338 â”‚
â”‚ PIBB      â”† 161393 â”‚
â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”€â”€â”€â”˜
332	    sub("DCID")

------------------------------------------------------------------------------------------
DCID
------------------------------------------------------------------------------------------
333	    p = PATHS["DCID"]
334	    if not os.path.exists(p):
335	    df, err = safe_load_sas(p)
336	    if err:
337	    show_columns(df, "DCID")
  DCID: 121 rows x 33 cols
  columns (33): ['TICKETNO', 'CUSTNAME', 'NEWIC', 'SALESID', 'CUSTCODE', 'INVCURRAC', 'ALTCURRAC', 'ACCINT', 'ROLLOVER', 'CONVERTIND', 'DEALERID', 'MANAGERID', 'CUSTICKETNO', 'BRANCH', 'PRODUCT', 'INVCURR', 'ALTCURR', 'INVAMT', 'ALTAMT', 'TENOR', 'STRIKERT', 'SPOTRT', 'DCIRT', 'MMRT', 'PREMREC', 'PREMPAID', 'UNWINDCOST', 'NEWDEAL', 'TRADEDT', 'STARTDT', 'FIXINGDT', 'MATDT', 'STATUSIND']
338	    if "TICKETNO" in df.columns:
339	        dupes = df.group_by("TICKETNO").len().filter(pl.col("len") > 1)
340	        print(f"  DCID duplicate TICKETNOs: {dupes.height:,} keys, "
341	              f"max dupes per key: {dupes['len'].max() if dupes.height else 0}")
  DCID duplicate TICKETNOs: 0 keys, max dupes per key: 0
342	        print("  -> If >0, Polars left join will EXPLODE rows vs SAS BY-merge. Dedupe first.")
  -> If >0, Polars left join will EXPLODE rows vs SAS BY-merge. Dedupe first.
343	    if "CUSTCODE" in df.columns:
344	        print(f"  CUSTCODE nulls: {df['CUSTCODE'].is_null().sum():,}")
  CUSTCODE nulls: 0
345	    section_dpfl()
346	    hdr("7. DPFL fixed-width")

==========================================================================================
7. DPFL fixed-width
==========================================================================================
347	    p = PATHS["DPFL"]
348	    if not os.path.exists(p):
349	    with open(p, "r", encoding="utf-8", errors="replace") as f:
350	        lines = f.read().splitlines()
351	    print(f"  DPFL: {len(lines):,} lines")
  DPFL: 91,994 lines
352	    if lines:
353	        print(f"  line 1 (FIRSTOBS=2 in SAS): {lines[0][:120]!r}")
  line 1 (FIRSTOBS=2 in SAS): '2026-12-23                                                                                     '
354	        print(f"  line 2: {lines[1][:120]!r}")
  line 2: '                                                     000000000000000000000000000000000000000000'
355	    if len(lines) > 1:
356	        first = lines[0]
357	        widths = [7, 26, 20, 5, 11, 11, 15]
358	        names = ["TICKETNO","CUSTNAME","NEWIC","CUSTCODE","INVCURAC","ALTCURAC","ACCINT"]
359	        start = 0
360	        parsed = {}
361	        for w, n in zip(widths, names):
362	            parsed[n] = first[start:start + w].strip()
363	            start += w
364	        print(f"  Python's first row (header) would parse as: {parsed}")
  Python's first row (header) would parse as: {'TICKETNO': '2026-12', 'CUSTNAME': '-23', 'NEWIC': '', 'CUSTCODE': '', 'INVCURAC': '', 'ALTCURAC': '', 'ACCINT': ''}
365	        print("  -> If your Python doesn't skip line 1, this junk row enters DPST.")
  -> If your Python doesn't skip line 1, this junk row enters DPST.
366	    if len(lines) > 2:
367	        print(f"  line 3 (first real data): {lines[2][:120]!r}")
  line 3 (first real data): 'N319474LIM LYE PING*             691219105284        000780414417813603593116622000000000000000'
368	    section_expected_counts()
369	    hdr("8. EXPECTED ROW COUNTS (SAS logic reconstruction)")

==========================================================================================
8. EXPECTED ROW COUNTS (SAS logic reconstruction)
==========================================================================================
370	    cra_path = PATHS["CRA"]
371	    if not os.path.exists(cra_path) and os.path.exists(cra_path + ".txt"):
372	    cra = load_ebcdic_records(cra_path, CRA_RECORD_LENGTH, CRA_LAYOUT, "CRA")
  CRA: size=1,830,600 bytes, rec_len=1017, records=1800, remainder=0
373	    cfa_path = PATHS["CFA"]
374	    if not os.path.exists(cfa_path) and os.path.exists(cfa_path + ".txt"):
375	    cfa = load_ebcdic_records(cfa_path, CFA_RECORD_LENGTH, CFA_LAYOUT, "CFA")
  CFA: size=74,095 bytes, rec_len=1015, records=73, remainder=0
376	    fnt = None
377	    if os.path.exists(PATHS["FNT"]):
378	        with open(PATHS["FNT"], "rb") as f:
379	            raw = f.read()
380	        n = len(raw) // FNT_RECORD_LENGTH
381	        rows = []
382	        for i in range(n):
383	            rec = raw[i*FNT_RECORD_LENGTH:(i+1)*FNT_RECORD_LENGTH]
384	            if not rec.strip(b"\x00"):
385	            rows.append({"TRANCHE": decode_ebcdic_text(rec[0:50]),
386	                         "INVCURR": decode_ebcdic_text(rec[1909:1912])})
387	        fnt = pl.DataFrame(rows) if rows else pl.DataFrame(schema={"TRANCHE": pl.Utf8, "INVCURR": pl.Utf8})
388	    valid_sas = ["ACT","CEP","CEU","CCU","CMU","FEP","FEU","FCU","FMU","FAC"]
389	    def norm_custcode(df):
390	    if cra is not None and cra.height:
391	        cra_f = cra.filter(pl.col("INV_STATUS").cast(pl.Utf8).str.strip_chars().is_in(valid_sas))
392	        cra_f = norm_custcode(cra_f)
393	        if "CUSTCODE_DB2" in df.columns:
394	            return df.with_columns(
395	                pl.col("CUSTCODE_DB2").cast(pl.Utf8).str.strip_chars()
396	                  .cast(pl.Int64, strict=False).alias("CUSTCODE_DB2_NUM")
397	        print(f"  CRA raw: {cra.height:,}")
  CRA raw: 1,800
398	        print(f"  CRA after VALID_STATUSES (SAS list): {cra_f.height:,}")
  CRA after VALID_STATUSES (SAS list): 1,759
399	        print(f"  CRA with CUSTCODE_DB2 >= 80: {cra_f.filter(pl.col('CUSTCODE_DB2_NUM') >= 80).height:,}")
  CRA with CUSTCODE_DB2 >= 80: 34
400	    if cfa is not None and cfa.height:
401	        cfa_f = cfa.filter(pl.col("INV_STATUS").cast(pl.Utf8).str.strip_chars().is_in(valid_sas))
402	        cfa_f = norm_custcode(cfa_f)
403	        if fnt is not None and fnt.height and "TRANCHE" in cfa_f.columns:
404	            cfa_f = cfa_f.join(fnt.select(["TRANCHE","INVCURR"]), on="TRANCHE", how="left")
405	        print(f"\n  CFA raw: {cfa.height:,}")

  CFA raw: 73
406	        print(f"  CFA after VALID_STATUSES (SAS list): {cfa_f.height:,}")
  CFA after VALID_STATUSES (SAS list): 71
407	        if "INVCURR" in cfa_f.columns:
408	            print("  CFA INVCURR after FNT:")
  CFA INVCURR after FNT:
409	            print(cfa_f.group_by("INVCURR").len().sort("len", descending=True))
shape: (1, 2)
â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”
â”‚ INVCURR â”† len â”‚
â”‚ ---     â”† --- â”‚
â”‚ str     â”† u32 â”‚
â•žâ•â•â•â•â•â•â•â•â•â•ªâ•â•â•â•â•â•¡
â”‚ USD     â”† 71  â”‚
â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”˜
410	    if os.path.exists(PATHS["CRA_EQ"]):
411	        eq, _ = safe_load_sas(PATHS["CRA_EQ"])
412	        if eq is not None and eq.height:
413	            rn = {"DEALREF":"TICKETNO","CURRENCY":"INVCURR","PAY_RATE_FUND":"DCIRT",
414	                  "VALUE_DT":"STARTDT","MATURE_DT":"MATDT","ORI_TENURE_DAY":"TENOR",
415	                  "INT_PAY_FUND":"ACCINT"}
416	            eq = eq.rename({k:v for k,v in rn.items() if k in eq.columns})
417	            if "CUSTFISS" in eq.columns:
418	                eq = eq.with_columns(
419	                    pl.col("CUSTFISS").cast(pl.Utf8).str.strip_chars()
420	                      .cast(pl.Int64, strict=False).alias("CUSTCODE")
421	            today_s = today.strftime("%Y-%m-%d")
422	            if all(c in eq.columns for c in ("STARTDT","MATDT","CUSTCODE")):
423	                if eq["STARTDT"].dtype != pl.Utf8:
424	                    eq = eq.with_columns(
425	                        pl.col("STARTDT").cast(pl.Utf8).str.slice(0,10).alias("STARTDT"),
426	                        pl.col("MATDT").cast(pl.Utf8).str.slice(0,10).alias("MATDT"),
427	                eq_f = eq.filter(
428	                    (pl.col("STARTDT") <= today_s)
429	                    & (today_s < pl.col("MATDT"))
430	                    & (pl.col("CUSTCODE") >= 80)
431	                print(f"\n  CRA_EQ raw: {eq.height:,}")

  CRA_EQ raw: 11
432	                print(f"  CRA_EQ after filter: {eq_f.height:,}")
  CRA_EQ after filter: 0
433	                if "INVCURR" in eq_f.columns:
434	                    print("  CRA_EQ INVCURR split:")
  CRA_EQ INVCURR split:
435	                    print(eq_f.group_by("INVCURR").len().sort("len", descending=True))
shape: (0, 2)
â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”
â”‚ INVCURR â”† len â”‚
â”‚ ---     â”† --- â”‚
â”‚ str     â”† u32 â”‚
â•žâ•â•â•â•â•â•â•â•â•â•ªâ•â•â•â•â•â•¡
â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”´â”€â”€â”€â”€â”€â”˜
436	    section_bug_checklist()
437	    hdr("9. KNOWN-BUG CHECKLIST")

==========================================================================================
9. KNOWN-BUG CHECKLIST
==========================================================================================
438	    print("\n[9.1] VALID_STATUSES in eibdcitx.py vs SAS")

[9.1] VALID_STATUSES in eibdcitx.py vs SAS
439	    sas_valid = {"ACT","CEP","CEU","CCU","CMU","FEP","FEU","FCU","FMU","FAC"}
440	    py_valid  = {"ACT","CEP","CEU","CCU","CMU","FAC"}
441	    print(f"  SAS:    {sorted(sas_valid)}")
  SAS:    ['ACT', 'CCU', 'CEP', 'CEU', 'CMU', 'FAC', 'FCU', 'FEP', 'FEU', 'FMU']
442	    print(f"  Python: {sorted(py_valid)}")
  Python: ['ACT', 'CCU', 'CEP', 'CEU', 'CMU', 'FAC']
443	    print(f"  Missing from Python: {sorted(sas_valid - py_valid)}")
  Missing from Python: ['FCU', 'FEP', 'FEU', 'FMU']
444	    print("\n[9.2] Sign handling")

[9.2] Sign handling
445	    print("  SAS EQFL path: IF x < 0 THEN x = x*(-1)  (conditional, positive-ize)")
  SAS EQFL path: IF x < 0 THEN x = x*(-1)  (conditional, positive-ize)
446	    print("  SAS RMCRA/FXCRA: ACCINT = ACCINT*(-1)     (unconditional negation)")
  SAS RMCRA/FXCRA: ACCINT = ACCINT*(-1)     (unconditional negation)
447	    print("  Python current: .abs() on all five columns (unconditional positive-ize)")
  Python current: .abs() on all five columns (unconditional positive-ize)
448	    print("  -> Diverges for ANZ FCY row where ACCINT should stay NEGATIVE (-14888.93).")
  -> Diverges for ANZ FCY row where ACCINT should stay NEGATIVE (-14888.93).
449	    print("\n[9.3] CUSTCODE join semantics (CRA/CFA -> DEPO)")

[9.3] CUSTCODE join semantics (CRA/CFA -> DEPO)
450	    print("  SAS: MERGE DPCRA(IN=A) DEPO; BY INVCURAC; IF A; IF CUSTCODE >= 80;")
  SAS: MERGE DPCRA(IN=A) DEPO; BY INVCURAC; IF A; IF CUSTCODE >= 80;
451	    print("       -> CUSTCODE comes ONLY from DEPO; unmatched rows have null CUSTCODE and are dropped.")
       -> CUSTCODE comes ONLY from DEPO; unmatched rows have null CUSTCODE and are dropped.
452	    print("  Python: pl.coalesce([CUSTCODE_DEPO, CUSTCODE_DB2])")
  Python: pl.coalesce([CUSTCODE_DEPO, CUSTCODE_DB2])
453	    print("       -> Keeps CRA rows SAS drops. Diverges if any CRA row's INVCURAC is not in DEPO.")
       -> Keeps CRA rows SAS drops. Diverges if any CRA row's INVCURAC is not in DEPO.
454	    print("\n[9.4] Header row skip")

[9.4] Header row skip
455	    print("  SAS: DPFL FIRSTOBS=2, EQFL FIRSTOBS=2, CRA/CFA/FNT FIRSTOBS=1")
  SAS: DPFL FIRSTOBS=2, EQFL FIRSTOBS=2, CRA/CFA/FNT FIRSTOBS=1
456	    print("  Python: load_fixed_width_file / load_eqfl_file read ALL lines (no skip).")
  Python: load_fixed_width_file / load_eqfl_file read ALL lines (no skip).
457	    print("       -> Junk header row enters DPST/EQFL; may be silently dropped downstream,")
       -> Junk header row enters DPST/EQFL; may be silently dropped downstream,
458	    print("          or may pollute row counts. Verify with section 7 / section 4 output.")
          or may pollute row counts. Verify with section 7 / section 4 output.
459	    print("\n[9.5] CFA TRANCHE + FNT join")

[9.5] CFA TRANCHE + FNT join
460	    print("  SAS: CFA INPUT includes @393 TRANCHE $EBCDIC50, then MERGE CFA FNT BY TRANCHE.")
  SAS: CFA INPUT includes @393 TRANCHE $EBCDIC50, then MERGE CFA FNT BY TRANCHE.
461	    print("  Python: CFA layout has NO TRANCHE field; FNT is never loaded.")
  Python: CFA layout has NO TRANCHE field; FNT is never loaded.
462	    print("  -> CFA INVCURR is wrong: Python hard-codes CRA004->USD, else MYR.")
  -> CFA INVCURR is wrong: Python hard-codes CRA004->USD, else MYR.
463	    print("\n[9.6] Date comparison")

[9.6] Date comparison
464	    print("  SAS EQFL:   STARTDT <= INDATES <= MATDT   (inclusive both ends)")
  SAS EQFL:   STARTDT <= INDATES <= MATDT   (inclusive both ends)
465	    print("  SAS CRA_EQ: STARTDT <= INDATES <  MATDT   (strict on MATDT)")
  SAS CRA_EQ: STARTDT <= INDATES <  MATDT   (strict on MATDT)
466	    print("  Python:     (STARTDT <= today) & (MATDT >= today)  [inclusive]")
  Python:     (STARTDT <= today) & (MATDT >= today)  [inclusive]
467	    print("  -> EQFL path OK. CRA_EQ path must use '<' on MATDT.")
  -> EQFL path OK. CRA_EQ path must use '<' on MATDT.
468	    print("\n[9.7] FISSCODE filter")

[9.7] FISSCODE filter
469	    print("  SAS: IF FISSCODE >= 80;  (numeric comparison, FISSCODE is $2 char field -> auto-numeric)")
  SAS: IF FISSCODE >= 80;  (numeric comparison, FISSCODE is $2 char field -> auto-numeric)
470	    print("  Python: eqi.filter(pl.col('FISSCODE') >= '80')  (STRING comparison)")
  Python: eqi.filter(pl.col('FISSCODE') >= '80')  (STRING comparison)
471	    print("  -> Works for '84' but breaks for ' 84' with leading space, or non-2-char values.")
  -> Works for '84' but breaks for ' 84' with leading space, or non-2-char values.
472	    print("\n[9.8] Join explosion vs SAS BY-merge")

[9.8] Join explosion vs SAS BY-merge
473	    print("  SAS MERGE ... BY KEY is 1-to-1; duplicate keys are consumed, not exploded.")
  SAS MERGE ... BY KEY is 1-to-1; duplicate keys are consumed, not exploded.
474	    print("  Polars join(how='inner'/'left') EXPLODES duplicate keys.")
  Polars join(how='inner'/'left') EXPLODES duplicate keys.
475	    print("  -> Check DCID, EQC, EQI for duplicate TICKETNO (see sections 6 and 4).")
  -> Check DCID, EQC, EQI for duplicate TICKETNO (see sections 6 and 4).
476	    print("\n[9.9] Output column widths (SAS FORMAT vs Python f-string)")

[9.9] Output column widths (SAS FORMAT vs Python f-string)
477	        "CUSTICKETNO": ("$30.", 30), "TICKETNO": ("$7.", 7), "CUSTNAME": ("$27.", 27),
478	        "CUSTCODE": ("5.", 5), "BRANCH": ("$3.", 3),
479	        "INVCURAC": ("11.", 11), "ALTCURAC": ("11.", 11),
480	        "INVCURR": ("$3.", 3), "ALTCURR": ("$3.", 3),
481	        "INVAMT": ("10.2", 10), "ALTAMT": ("10.2", 10),
482	        "TENOR": ("5.", 5), "SPOTRT": ("11.7", 11), "DCIRT": ("8.5", 8),
483	        "STATUSIND": ("$15.", 15), "STARTDT": ("DDMMYY8.", 8), "MATDT": ("DDMMYY8.", 8),
484	        "ACCINT": ("10.2", 10), "ACCINTRM": ("10.2", 10),
485	        "PREMPAID": ("10.2", 10), "PREMPAIDRM": ("10.2", 10),
486	    sas_fmt = {
487	        "CUSTICKETNO": 26, "TICKETNO": 10, "CUSTNAME": 30, "CUSTCODE": 8,
488	        "BRANCH": 8, "INVCURAC": 12, "ALTCURAC": 12, "INVCURR": 8, "ALTCURR": 8,
489	        "INVAMT": 12, "ALTAMT": 12, "TENOR": 6, "SPOTRT": 12, "DCIRT": 8,
490	        "STATUSIND": 12, "STARTDT": 12, "MATDT": 12,
491	        "ACCINT": 10, "ACCINTRM": 10, "PREMPAID": 10, "PREMPAIDRM": 10,
492	    py_fmt = {
493	    mismatches = []
494	    for k, (fmt, w) in sas_fmt.items():
495	        pw = py_fmt.get(k)
496	        if pw is not None and pw != w:
497	            mismatches.append((k, fmt, w, pw))
498	    if mismatches:
499	        print("  MISMATCHES (SAS vs Python width):")
  MISMATCHES (SAS vs Python width):
500	        for k, fmt, w, pw in mismatches:
501	            print(f"    {k:<14} SAS {fmt:<10} width={w:<3}  Python width={pw}")
    CUSTICKETNO    SAS $30.       width=30   Python width=26
    TICKETNO       SAS $7.        width=7    Python width=10
    CUSTNAME       SAS $27.       width=27   Python width=30
    CUSTCODE       SAS 5.         width=5    Python width=8
    BRANCH         SAS $3.        width=3    Python width=8
    INVCURAC       SAS 11.        width=11   Python width=12
    ALTCURAC       SAS 11.        width=11   Python width=12
    INVCURR        SAS $3.        width=3    Python width=8
    ALTCURR        SAS $3.        width=3    Python width=8
    INVAMT         SAS 10.2       width=10   Python width=12
    ALTAMT         SAS 10.2       width=10   Python width=12a
    TENOR          SAS 5.         width=5    Python width=6
    SPOTRT         SAS 11.7       width=11   Python width=12
    STATUSIND      SAS $15.       width=15   Python width=12
    STARTDT        SAS DDMMYY8.   width=8    Python width=12
    MATDT          SAS DDMMYY8.   width=8    Python width=12
502	    print("  NOTE: SAS OBS column is 3-wide, Python uses {obs:>4}.")
  NOTE: SAS OBS column is 3-wide, Python uses {obs:>4}.
503	    print("\n" + "=" * 90)

==========================================================================================
504	    print("DONE. Paste the full output back for interpretation.")
DONE. Paste the full output back for interpretation.
505	    print("=" * 90)
==========================================================================================

Total time elapsed : 00:08:36
Program end : 2026/12/24 17:28:53

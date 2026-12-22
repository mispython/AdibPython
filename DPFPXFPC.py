==============================================================================
  EIBDDCIA — parse_sas_date / SchemaError diagnostic
==============================================================================
  EQFL_FILE   = /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDDCIA/EQFL_20261222.txt
  PROD_SCRIPT = /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIBDDCIA_new.py
  EQFL exists = True
  SCRIPT exists = True

==============================================================================
  1. parse_sas_date — SOURCE FROM .py FILE
==============================================================================
  Reading /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIBDDCIA_new.py (366 lines)
  Found at line 186:
  --------------------------------------------------------------------------
   186| def parse_sas_date(s):
   187|     if not s or str(s).strip() == "":
   188|         return None
   189|     s = str(s).strip()
   190|     for fmt in ("%Y-%m-%d", "%y-%m-%d"):
   191|         try:
   192|             return dt.datetime.strptime(s, fmt).date()
   193|         except ValueError:
   194|             pass
   195|     return None
   196| 
   197| eqtn = eqtn_raw.with_columns([
   198|     pl.col("TRADEDTX").map_elements(parse_sas_date, return_dtype=pl.Date).alias("TRADEDT"),
   199|     pl.col("STARTDTX").map_elements(parse_sas_date, return_dtype=pl.Date).alias("STARTDT"),
   200|     pl.col("FIXDTX").map_elements(parse_sas_date, return_dtype=pl.Date).alias("FIXINGDT"),
   201|     pl.col("MATDTX").map_elements(parse_sas_date, return_dtype=pl.Date).alias("MATDT"),
   202|     pl.col("STOPDTX").map_elements(parse_sas_date, return_dtype=pl.Date).alias("STOPDT"),
   203| ])
   204| eqtn = eqtn.with_columns([
   205|     pl.col("ACCINTEQ").abs().alias("ACCINTEQ"),
   206|     pl.col("DCI_INT_ACCRUED").abs().alias("DCI_INT_ACCRUED"),
   207|     pl.col("PREMPAID").abs().alias("PREMPAID"),
   208| ])
   209| status_map = {"New": "N ", "Outstanding": "OS", "Mature": "M",
   210|               "Premature": "P", "Cancelled": "C"}
   211| eqtn = eqtn.with_columns(
   212|     pl.col("STATIND").map_elements(lambda x: status_map.get((x or "").strip(), "")).alias("STATUSIND")
   213| )
   214| eqtn = eqtn.select([
   215|     "TICKETNO", "BRANCH", "PRODUCT", "INVCURR", "ALTCURR", "CUSTICKETNO",
   216|     "INVAMT", "ALTAMT", "TRADEDT", "STARTDT", "FIXINGDT", "MATDT", "TENOR",
   217|     "STRIKERT", "SPOTRT", "DCIRT", "MMRT", "PREMREC", "PREMPAID",
   218|     "UNWINDCOST", "NEWDEAL", "STATUSIND", "STOPDT",
   219| ]).with_columns(pl.col("TICKETNO").str.replace_all(" ", ""))
   220| print(f"EQTN records: {len(eqtn)}")
   221| 
  --------------------------------------------------------------------------

==============================================================================
  2. LINES 185–215 OF THE SCRIPT (eqtn_raw.with_columns block)
==============================================================================
   185| 
   186| def parse_sas_date(s):
   187|     if not s or str(s).strip() == "":
   188|         return None
   189|     s = str(s).strip()
   190|     for fmt in ("%Y-%m-%d", "%y-%m-%d"):
   191|         try:
   192|             return dt.datetime.strptime(s, fmt).date()
   193|         except ValueError:
   194|             pass
   195|     return None
   196| 
   197| eqtn = eqtn_raw.with_columns([
   198|     pl.col("TRADEDTX").map_elements(parse_sas_date, return_dtype=pl.Date).alias("TRADEDT"),
   199|     pl.col("STARTDTX").map_elements(parse_sas_date, return_dtype=pl.Date).alias("STARTDT"),
   200|     pl.col("FIXDTX").map_elements(parse_sas_date, return_dtype=pl.Date).alias("FIXINGDT"),
   201|     pl.col("MATDTX").map_elements(parse_sas_date, return_dtype=pl.Date).alias("MATDT"),
   202|     pl.col("STOPDTX").map_elements(parse_sas_date, return_dtype=pl.Date).alias("STOPDT"),
   203| ])
   204| eqtn = eqtn.with_columns([
   205|     pl.col("ACCINTEQ").abs().alias("ACCINTEQ"),
   206|     pl.col("DCI_INT_ACCRUED").abs().alias("DCI_INT_ACCRUED"),
   207|     pl.col("PREMPAID").abs().alias("PREMPAID"),
   208| ])
   209| status_map = {"New": "N ", "Outstanding": "OS", "Mature": "M",
   210|               "Premature": "P", "Cancelled": "C"}
   211| eqtn = eqtn.with_columns(
   212|     pl.col("STATIND").map_elements(lambda x: status_map.get((x or "").strip(), "")).alias("STATUSIND")
   213| )
   214| eqtn = eqtn.select([
   215|     "TICKETNO", "BRANCH", "PRODUCT", "INVCURR", "ALTCURR", "CUSTICKETNO",

==============================================================================
  3. EQFL DATE COLUMNS — FORMAT CHECK
==============================================================================
  Reading EQFL: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDDCIA/EQFL_20261222.txt
  rows=264   cols=38

  TRADEDTX:
    total=264  blank=0  full(%Y-%m-%d)=264  short(%y-%m-%d ONLY)=0  other=0

  STARTDTX:
    total=264  blank=0  full(%Y-%m-%d)=264  short(%y-%m-%d ONLY)=0  other=0

  FIXDTX:
    total=264  blank=0  full(%Y-%m-%d)=264  short(%y-%m-%d ONLY)=0  other=0

  MATDTX:
    total=264  blank=0  full(%Y-%m-%d)=264  short(%y-%m-%d ONLY)=0  other=0

  STOPDTX:
    total=264  blank=264  full(%Y-%m-%d)=0  short(%y-%m-%d ONLY)=0  other=0

==============================================================================
  4. TEST parse_sas_date ON EVERY EQFL VALUE
==============================================================================
  ✅ loaded parse_sas_date from source (274 chars)

  TRADEDTX:
    values not None that are NOT a date: 0

  STARTDTX:
    values not None that are NOT a date: 0

  FIXDTX:
    values not None that are NOT a date: 0

  MATDTX:
    values not None that are NOT a date: 0

  STOPDTX:
    values not None that are NOT a date: 0

==============================================================================
  5. REPLICATE THE FAILING with_columns
==============================================================================
  TRADEDTX with_columns: ✅ OK
  STARTDTX with_columns: ✅ OK
  FIXDTX with_columns: ✅ OK
  MATDTX with_columns: ✅ OK
  STOPDTX with_columns: ✅ OK

==============================================================================
  6. WHAT TO LOOK FOR
==============================================================================

  Look at sections 1, 2, 3, 4:

  • Section 1 — does parse_sas_date have `return s` or `return str(s)` at the
    end? If yes → that is the bug. Change to `return None`.

  • Section 3 — is `short(%y-%m-%d ONLY)` > 0 for any date column?
    If yes → some values use %y-%m-%d (e.g. "26-12-22") while your prod
    parse_sas_date may accept only %Y-%m-%d → those values fall through to
    the `return s` fall-through → String → SchemaError.

  • Section 4 — shows the exact rows that return a non-date.
    The `← ← ← CAUSES SchemaError` marks the culprit values.

  • Section 5 — which with_columns call actually fails in this env.

  Paste the whole output back.


==============================================================================
  1. FILE METADATA — OUT / TEMP / UAT / PROD
==============================================================================

--- YOUR CODE OUTPUT (out_dir) ---
  path: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA/dcid261221.sas7bdat
  size: 131,072 bytes
  mtime: 2026-12-22 07:47:47.239198446
  rows: 141   cols: 33
  column order: ['TICKETNO', 'CUSTNAME', 'NEWIC', 'SALESID', 'CUSTCODE', 'INVCURRAC', 'ALTCURRAC', 'ACCINT', 'ROLLOVER', 'CONVERTIND', 'DEALERID', 'MANAGERID', 'CUSTICKETNO', 'BRANCH', 'PRODUCT', 'INVCURR', 'ALTCURR', 'INVAMT', 'ALTAMT', 'TENOR', 'STRIKERT', 'SPOTRT', 'DCIRT', 'MMRT', 'PREMREC', 'PREMPAID', 'UNWINDCOST', 'NEWDEAL', 'TRADEDT', 'STARTDT', 'FIXINGDT', 'MATDT', 'STATUSIND']

  Attribute check (original SAS type/length):
  Variable       orig_type    readstat_type max_len  sample
  TICKETNO       NULL         string              ['Z35014', 'Z34903']
  CUSTNAME       NULL         string              ['ANG KHENG SOON', 'YIEK SUNG NGO*']
  NEWIC          NULL         string              ['761018075243', '670331135368']
  SALESID        NULL         string              ['31595', '64178']
  INVCURRAC      NULL         double              [4048420727.0, 4115458215.0]
  ALTCURRAC      NULL         double              [3597925822.0, 3593227017.0]
  ACCINT         NULL         double              [26.849315, 123.69863]
  TRADEDT        NULL         double              [24454.0, 24451.0]

--- YOUR CODE OUTPUT (temp_dir) ---
  path: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA/temp/dcid261221.sas7bdat
  size: 131,072 bytes
  mtime: 2026-12-22 07:47:47.289198399
  rows: 141   cols: 33
  column order: ['TICKETNO', 'CUSTNAME', 'NEWIC', 'SALESID', 'CUSTCODE', 'INVCURRAC', 'ALTCURRAC', 'ACCINT', 'ROLLOVER', 'CONVERTIND', 'DEALERID', 'MANAGERID', 'CUSTICKETNO', 'BRANCH', 'PRODUCT', 'INVCURR', 'ALTCURR', 'INVAMT', 'ALTAMT', 'TENOR', 'STRIKERT', 'SPOTRT', 'DCIRT', 'MMRT', 'PREMREC', 'PREMPAID', 'UNWINDCOST', 'NEWDEAL', 'TRADEDT', 'STARTDT', 'FIXINGDT', 'MATDT', 'STATUSIND']

  Attribute check (original SAS type/length):
  Variable       orig_type    readstat_type max_len  sample
  TICKETNO       NULL         string              ['Z35014', 'Z34903']
  CUSTNAME       NULL         string              ['ANG KHENG SOON', 'YIEK SUNG NGO*']
  NEWIC          NULL         string              ['761018075243', '670331135368']
  SALESID        NULL         string              ['31595', '64178']
  INVCURRAC      NULL         double              [4048420727.0, 4115458215.0]
  ALTCURRAC      NULL         double              [3597925822.0, 3593227017.0]
  ACCINT         NULL         double              [26.849315, 123.69863]
  TRADEDT        NULL         double              [24454.0, 24451.0]

--- UAT (copy of your output) ---
  path: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA/A1/dcid261221_uat.sas7bdat
  size: 131,072 bytes
  mtime: 2026-12-22 08:47:13.138187885
  rows: 141   cols: 33
  column order: ['TICKETNO', 'CUSTNAME', 'NEWIC', 'SALESID', 'CUSTCODE', 'INVCURRAC', 'ALTCURRAC', 'ACCINT', 'ROLLOVER', 'CONVERTIND', 'DEALERID', 'MANAGERID', 'CUSTICKETNO', 'BRANCH', 'PRODUCT', 'INVCURR', 'ALTCURR', 'INVAMT', 'ALTAMT', 'TENOR', 'STRIKERT', 'SPOTRT', 'DCIRT', 'MMRT', 'PREMREC', 'PREMPAID', 'UNWINDCOST', 'NEWDEAL', 'TRADEDT', 'STARTDT', 'FIXINGDT', 'MATDT', 'STATUSIND']

  Attribute check (original SAS type/length):
  Variable       orig_type    readstat_type max_len  sample
  TICKETNO       NULL         string              ['Z35014', 'Z34903']
  CUSTNAME       NULL         string              ['ANG KHENG SOON', 'YIEK SUNG NGO*']
  NEWIC          NULL         string              ['761018075243', '670331135368']
  SALESID        NULL         string              ['31595', '64178']
  INVCURRAC      NULL         double              [4048420727.0, 4115458215.0]
  ALTCURRAC      NULL         double              [3597925822.0, 3593227017.0]
  ACCINT         NULL         double              [26.849315, 123.69863]
  TRADEDT        NULL         double              [24454.0, 24451.0]

--- PROD (reference) ---
  path: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA/A1/dcid261221_prod.sas7bdat
  size: 196,608 bytes
  mtime: 2026-12-22 08:47:13.344187975
  rows: 141   cols: 33
  column order: ['TICKETNO', 'CUSTNAME', 'NEWIC', 'SALESID', 'CUSTCODE', 'INVCURRAC', 'ALTCURRAC', 'ACCINT', 'ROLLOVER', 'CONVERTIND', 'DEALERID', 'MANAGERID', 'CUSTICKETNO', 'BRANCH', 'PRODUCT', 'INVCURR', 'ALTCURR', 'INVAMT', 'ALTAMT', 'TENOR', 'STRIKERT', 'SPOTRT', 'DCIRT', 'MMRT', 'PREMREC', 'PREMPAID', 'UNWINDCOST', 'NEWDEAL', 'TRADEDT', 'STARTDT', 'FIXINGDT', 'MATDT', 'STATUSIND']

  Attribute check (original SAS type/length):
  Variable       orig_type    readstat_type max_len  sample
  TICKETNO       NULL         string              ['Z35240', 'Z35243']
  CUSTNAME       NULL         string              ['', '']
  NEWIC          NULL         string              ['', '']
  SALESID        NULL         string              ['', '']
  INVCURRAC      NULL         double              [0.0, 0.0]
  ALTCURRAC      NULL         double              [0.0, 0.0]
  ACCINT         NULL         double              [0.0, 0.0]
  TRADEDT        NULL         double              [24461.0, 24461.0]

==============================================================================
  2. IS UAT == YOUR CODE'S OUTPUT? (file-level)
==============================================================================
  UAT vs OUT:
    md5(dcid261221_uat.sas7bdat) = f6b6b43847b335c42def005f8c0c7d28
    md5(dcid261221.sas7bdat) = f6b6b43847b335c42def005f8c0c7d28
    ✅ IDENTICAL
  UAT vs TEMP:
    md5(dcid261221_uat.sas7bdat) = f6b6b43847b335c42def005f8c0c7d28
    md5(dcid261221.sas7bdat) = 53659fb39ed2492a20b950d42e5d204a
    ❌ DIFFERENT

==============================================================================
  3. ROW-ORDER CHECK (UAT vs PROD)
==============================================================================
  UAT rows sorted: 141
  PROD rows sorted: 141
  Duplicate TICKETNO: UAT=0  PROD=0
  UAT and PROD are in the SAME row order: ❌ no — this is the 3472-diff cause
  Common TICKETNO: 141
  Merged rows: 141

  Per-column diff count (after sort by TICKETNO):
  Column           Ndiff    Ndiff_orig_order  sample UAT                      sample PROD
  CUSTNAME             0                 141  PAVEL PANTUCEK                  PAVEL PANTUCEK
  NEWIC                0                 141  X0Z21C03                        X0Z21C03
  SALESID              0                 139  10067                           10067
  CUSTCODE             0                  68  96.0                            96.0
  INVCURRAC           20                 141  3590117339.0                    3590117339.0
  ALTCURRAC           16                 141  512467251.0                     5124672510.0
  ACCINT              52                 135  736.438356                      736.438356
  DEALERID             0                  60  HOEBCCM                         HOEBCCM
  MANAGERID            0                  64  HOEBWCS                         HOEBWCS
  INVAMT               0                 121  320000.0                        320000.0
  ALTAMT              58                 141  1021760.0                       1021760.0
  TENOR                0                 122  30.0                            30.0
  STRIKERT            73                 140  3.193                           3.1929999999999996
  SPOTRT              73                 141  3.190928                        3.190928
  DCIRT               36                 138  2.8                             2.8
  MMRT                20                  72  1.55                            1.5499999999999998
  PREMREC             64                 141  866.98                          866.9799999999999
  PREMPAID            52                 141  328.77                          328.77
  TRADEDT              0                 131  24429.0                         24429.0
  STARTDT              0                 131  24433.0                         24433.0
  FIXINGDT             0                 129  24461.0                         24461.0
  MATDT                0                 130  24463.0                         24463.0

==============================================================================
  4. SIDE-BY-SIDE SAMPLE (first 5 common rows, sorted)
==============================================================================
  TICKETNO              CUSTNAME_UAT             CUSTNAME_PROD  INVCURRAC_UAT  INVCURRAC_PROD  ALTCURRAC_UAT  ALTCURRAC_PROD   ACCINT_UAT  ACCINT_PROD  INVAMT_UAT  INVAMT_PROD  TRADEDT_UAT  TRADEDT_PROD  TENOR_UAT  TENOR_PROD
0   Z34207            PAVEL PANTUCEK            PAVEL PANTUCEK   3.590117e+09    3.590117e+09   5.124673e+08    5.124673e+09   736.438356   736.438356    320000.0     320000.0      24429.0       24429.0       30.0        30.0
1   Z34247           CHOO CHOON GUIT           CHOO CHOON GUIT   5.124734e+09    5.124734e+09   3.590891e+09    3.590891e+09  1610.958904  1610.958904    300000.0     300000.0      24433.0       24433.0       28.0        28.0
2   Z34267  WONG M SUN & THIEN Y WEN  WONG M SUN & THIEN Y WEN   5.053415e+09    5.053415e+09   3.590815e+09    3.590815e+09   560.000000   560.000000    100000.0     100000.0      24433.0       24433.0       28.0        28.0
3   Z34269  WONG M SUN & THIEN Y WEN  WONG M SUN & THIEN Y WEN   5.053415e+09    5.053415e+09   3.590815e+09    3.590815e+09   157.260273   157.260273     50000.0      50000.0      24433.0       24433.0       28.0        28.0
4   Z34287             LIEW NYEN KEE             LIEW NYEN KEE   3.595389e+09    3.595389e+09   3.228148e+09    3.228148e+09    42.904109    42.904109     20000.0      20000.0      24434.0       24434.0       27.0        27.0

==============================================================================
  5. IS THE UAT COPY STALE? (UAT vs your code's out_dir)
==============================================================================
  Row count matches (141)
  CUSTNAME    out_maxlen=24   uat_maxlen=24   ✅ same
  NEWIC       out_maxlen=12   uat_maxlen=12   ✅ same
  SALESID     out_maxlen=5    uat_maxlen=5    ✅ same
  DEALERID    out_maxlen=7    uat_maxlen=7    ✅ same
  MANAGERID   out_maxlen=7    uat_maxlen=7    ✅ same
  ✅ Same TICKETNO set (141 keys)

==============================================================================
  6. INTERPRETATION
==============================================================================

- If section 3 shows per-column Ndiff≈0 after sort → the "3472 unequal values"
  was purely a row-order artifact → data is correct, just unsorted.
  Fix: PROC SORT both by TICKETNO; PROC COMPARE ... BY TICKETNO.

- If section 5 shows UAT maxlen (CUSTNAME) = 24 but out_dir = 26 or 28 →
  the UAT copy is STALE → re-copy out_dir → UAT.

- If section 5 shows out_dir maxlen (CUSTNAME) = 24 (despite code saying 26/28) →
  `LENGTH` after `SET` isn't widening → switch to `ATTRIB` before `SET`.

- If section 3 shows large Ndiff on specific columns after sort →
  real transformation bugs on those columns (INVCURRAC, ACCINT, dates etc).
  Paste the side-by-side sample from section 4.


==============================================================================
  7. OPTIONAL — SORTED COPIES FOR SAS PROC COMPARE
==============================================================================
  ⚠ could not write sorted copies: 'DataFrame' object has no attribute 'to_sas'

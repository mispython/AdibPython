============================================================
EIBDLCRM - BNM LCR Reporting (Conventional Banking)
============================================================

NOTE: KALMLIQ logic lives in kalmliq.py (separate module,
      mirrors the original %INC PGM(KALMLIQ) SAS structure)
      - Reading from BNMK.K1TBL{mon}{week} and BNMK.K3TBL{mon}{week}
      - Using hardcoded FX rates
      - Column names normalized to lowercase on read
============================================================

Report Date: 01/12/2026
Week: 1, Month: 12
Expected K1/K3 files: k1tbl121.sas7bdat / k3tbl121.sas7bdat
Expected UTSAS files: utms261201.sas7bdat, utfx261201.sas7bdat, utrp261201.sas7bdat

============================================================
LOADING INPUTS
============================================================

1. FX Rates (HARDCODED)...
  Loaded 10 currencies: ['MYR', 'USD', 'SGD', 'HKD', 'AUD', 'JPY', 'XAU', 'GBP', 'EUR', 'CNY']

2. Loading WALK.TXT and TEMPL.TXT...
    Read 63 records from walk.txt
    NOTE: LCRCDGL format lookup not populated - 'item' will be blank for all WALK records until ITEM_LOOKUP is filled in.
    Read 70 records from templ.txt
  WALK: 63 records
  TEMPL: 70 records

3. Processing KALMLIQ (build_kalmliq: K1TBL + K3TBL)...
    !! k1tbl121.sas7bdat not found in /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDLCRM/bnmk/
    !! k3tbl121.sas7bdat not found in /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDLCRM/bnmk/
  !! K1TBL/K3TBL not available - treasury items will be EMPTY
  Total treasury records: 0

4. Processing DCIWH.DCID...
  Using DCI file: dcid0731.sas7bdat
    Successfully read: dcid0731.sas7bdat (230 rows, 33 columns)
    Columns (33): ['ticketno', 'custname', 'newic', 'salesid', 'custcode', 'invcurrac', 'altcurrac', 'accint', 'rollover', 'convertind', 'dealerid', 'managerid', 'custicketno', 'branch', 'product', 'invcurr', 'altcurr', 'invamt', 'altamt', 'tenor', 'strikert', 'spotrt', 'dcirt', 'mmrt', 'premrec', 'prempaid', 'unwindcost', 'newdeal', 'tradedt', 'startdt', 'fixingdt', 'matdt', 'statusind']
    Sample rows (first 3):
      Row 1:
        matdt: 24321.0
        startdt: 24314.0
        invamt: 50000.0
        invcurr: MYR
        custcode: 78.0
        product: DCI
        ticketno: Z30575
      Row 2:
        matdt: 24331.0
        startdt: 24300.0
        invamt: 100000.0
        invcurr: MYR
        custcode: 78.0
        product: DCI
        ticketno: Z30173
      Row 3:
        matdt: 24335.0
        startdt: 24303.0
        invamt: 100000.0
        invcurr: MYR
        custcode: 78.0
        product: DCI
        ticketno: Z30285
  DCI records: 0

5. Processing CIS.CUSTDLY (parquet)...
  Using CIS file: CIS_CUST_DAILY.parquet
    Successfully read: CIS_CUST_DAILY.parquet (33049519 rows, 99 columns)
    CIS equity rows after filter: 17625
  CIS records: 17,611

6. Processing EQUA.UTMS/UTFX/UTRP...
  Looking for UTSAS files in: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDLCRM/equa/
    RPTDT format: 261201 (261201)
    Total files in directory: 3
    First 20 files:
      - utfx260731.sas7bdat
      - utms260731.sas7bdat
      - utrp260731.sas7bdat

    Looking for utms files...
      Pattern 'utms*.sas7bdat' matched 1 file(s):
        - utms260731.sas7bdat
      Using: utms260731.sas7bdat
    Successfully read: utms260731.sas7bdat (20096 rows, 99 columns)
      Columns in utms260731.sas7bdat (99): ['branch', 'dealref', 'dealtype', 'portref', 'depotid', 'depotfd', 'custno', 'custloc', 'custname', 'custeqno', 'custeqtp', 'custacc', 'custid', 'custfiss', 'secno', 'currency', 'sectype', 'secdesc', 'secissr', 'issrloc', 'issrname', 'issracpn', 'issreqtp', 'issracc', 'issrid', 'issrtp2', 'couponrt', 'capvalue', 'dealdesc', 'faltvalu', 'facevalu', 'capprice', 'discquot', 'saledp', 'tranno', 'trantype', 'qtyldmat', 'custanal', 'custsana', 'custresc', 'custprtc', 'custrskc', 'issrprat', 'issrarat', 'dealrcd', 'brokrcd', 'brokamt', 'sundref', 'intacr', 'acprft', 'acprftys', 'amtacrin', 'camtowne', 'amtowned', 'bookvalu', 'discprm', 'mrktvalu', 'discpltd', 'discprtd', 'undiscpr', 'discprmn', 'discprpf', 'orgdisc', 'yieldmat', 'porttype', 'baserate', 'capflat', 'coupfreq', 'couprate', 'coupspre', 'issrsund', 'issrresc', 'issrprtc', 'issracpt', 'intbear', 'issprice', 'isssize', 'priceind', 'seclegcd', 'secorgcd', 'mrktmkr1', 'stdsecdc', 'race', 'busdate', 'trddate', 'valudate', 'matdate', 'issdate', 'lstcpndt', 'nxtcpndt', 'cstlc', 'cltlc', 'deal_folder', 'reval_accrued_amt', 'type_of_deal', 'fo_deal_id', 'unrealise_profit_loss', 'exp_credit_loss', 'capital_instrument_type']
      Added 20096 records from utms260731.sas7bdat

    Looking for utfx files...
      Pattern 'utfx*.sas7bdat' matched 1 file(s):
        - utfx260731.sas7bdat
      Using: utfx260731.sas7bdat
    Successfully read: utfx260731.sas7bdat (6061 rows, 39 columns)
      Columns in utfx260731.sas7bdat (39): ['branch', 'dealtype', 'dealref', 'applcode', 'basictyp', 'custno', 'custloc', 'custname', 'custeqno', 'custeqtp', 'custacc', 'custid', 'custfiss', 'movetype', 'movesub', 'purchcur', 'salescur', 'amtpay', 'mmpriamt', 'amtrecei', 'exchrate', 'custanal', 'custsana', 'custresc', 'custprtc', 'custrskc', 'custgrp', 'dealcode', 'brokrcd', 'brokamt', 'intlsnbd', 'totint', 'optdeal', 'custpart', 'race', 'mayeqamt', 'busdate', 'strtdate', 'matdate']
      Added 6061 records from utfx260731.sas7bdat

    Looking for utrp files...
      Pattern 'utrp*.sas7bdat' matched 1 file(s):
        - utrp260731.sas7bdat
      Using: utrp260731.sas7bdat
    Successfully read: utrp260731.sas7bdat (66 rows, 79 columns)
      Columns in utrp260731.sas7bdat (79): ['branch', 'dealtype', 'dealref', 'portref', 'depotid', 'custno', 'custloc', 'custname', 'custeqno', 'custeqtp', 'custacc', 'custid', 'custfiss', 'secno', 'currency', 'sectype', 'secdesc', 'secissr', 'issrloc', 'issrname', 'issracpn', 'issreqtp', 'issracc', 'issrid', 'issrtp2', 'pchpric', 'salepric', 'cernvalu', 'certpchp', 'cersalep', 'trantype', 'facevalu', 'tpchproc', 'tsalproc', 'rpintrat', 'custanal', 'custsana', 'custresc', 'custprtc', 'custrskc', 'brokrcd', 'brokamt', 'porttype', 'origport', 'baserate', 'capflat', 'coupfreq', 'couprate', 'coupspre', 'issranal', 'issrsund', 'issrresc', 'issrprtc', 'issracpt', 'issprice', 'seclegcd', 'secorgcd', 'stdpoors', 'mrktmkr1', 'rrepref', 'rrbrpamt', 'rrsosamt', 'curowamt', 'curboamt', 'intacrdt', 'custpart', 'custfutu', 'indprc', 'indyld', 'busdate', 'reposrtd', 'repomatd', 'dealdate', 'issdate', 'matdate', 'nxtcpndt', 'lstcpndt', 'tpchproc_fcy', 'tsalproc_fcy']
      Added 66 records from utrp260731.sas7bdat

    Total UTSAS records: 26,223
  UTSAS records: 26,200

7. Processing LCR.FD/SA/CA/FCYCA...
    Successfully read: fd30.sas7bdat (2656534 rows, 11 columns)
    [fd] Columns (11): ['branch', 'acctno', 'custcd', 'amount', 'product', 'intplan', 'curcode', 'fdhold', 'remmth', 'rem30d', 'bnmcode']
    !! WARNING [core_banking:fd]: expected columns not found after normalization: ['custno']. These will default to 0/''/None and likely cause dropped/zeroed records. Check real column names below.
    Successfully read: sa30.sas7bdat (4238423 rows, 7 columns)
    [sa] Columns (7): ['custcd', 'branch', 'acctno', 'product', 'amount', 'curcode', 'bnmcode']
    !! WARNING [core_banking:sa]: expected columns not found after normalization: ['custno', 'rem30d', 'remmth']. These will default to 0/''/None and likely cause dropped/zeroed records. Check real column names below.
    Successfully read: ca30.sas7bdat (825297 rows, 9 columns)
    [ca] Columns (9): ['custcd', 'branch', 'acctno', 'product', 'amount', 'curcode', 'intrate', 'billerind', 'bnmcode']
    !! WARNING [core_banking:ca]: expected columns not found after normalization: ['custno', 'rem30d', 'remmth']. These will default to 0/''/None and likely cause dropped/zeroed records. Check real column names below.
    Successfully read: fcyca30.sas7bdat (71165 rows, 9 columns)
    [fcyca] Columns (9): ['branch', 'acctno', 'product', 'amount', 'curcode', 'intrate', 'billerind', 'custcd', 'bnmcode']
    !! WARNING [core_banking:fcyca]: expected columns not found after normalization: ['custno', 'rem30d', 'remmth']. These will default to 0/''/None and likely cause dropped/zeroed records. Check real column names below.
  Banking records: 7,791,419

8. Processing CISDP/CISCA.DEPOSIT...
    Successfully read: deposit.sas7bdat (10935758 rows, 6 columns)
    Successfully read: deposit.sas7bdat (1239129 rows, 6 columns)
  CIS info records: 9,793,303

9. Processing LIST.LCR_ECP...
    Successfully read: lcr_ecp.sas7bdat (92893 rows, 8 columns)
  ECP records: 92,893

============================================================
PROCESSING DATA
============================================================

Combined treasury + DCI: 0 records
Enhanced treasury: 0 records
Enhanced banking: 7,791,419 records

Applying insurance split...
Banking after insurance split: 9,267,786 records

Total records before consolidation: 9,267,786

Consolidating...
  Consolidated to 138 BNM code x currency combinations

Generating LCR report (text format)...
  ✓ lcr01.txt: 14 items x 5 columns

============================================================
SUMMARY
============================================================

Total: RM 279,687,425K

By Source:
  banking_fd: RM 182,170,252K
  banking_ca: RM 59,320,765K
  banking_sa: RM 35,274,335K
  banking_fcyca: RM 2,922,072K

============================================================
✓ EIBDLCRM Complete
============================================================

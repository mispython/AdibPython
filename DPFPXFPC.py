/* ============================================================
   MAIN PROGRAM : EIBWEEK3  (hardcoded report date 22DEC2026)
   Produces     : BNM.ELW123 (via PBBELP)
   ============================================================ */

/* --- 1. Paths / libraries --- */
FILENAME PGM     '/stgsrcsys/host/holding';
LIBNAME  FORATE  '/exdwh/host/forate';
LIBNAME  CISDP   '/dwh/rs_cis';
LIBNAME  NID     '/dwh/rnid';
LIBNAME  BNMK    '/exdwh/host/kapiti';
LIBNAME  DCIWH   '/exdwh/host/kapiti/sasdata_dly';
LIBNAME  UMA     '/exdwh/host/uma';
LIBNAME  BNM     '/exdwh/host/bnm';
LIBNAME  BNM1    '/stgsrcsys/host/holding';
LIBNAME  ALW     '/host_pq/mis/input/rdal1';
LIBNAME  ALWZ    '/host_pq/mis/input/rdal1';

FILENAME BNMTBL1 '/stgsrcsys/host/uat/maa/BNMTBL1.txt';
FILENAME BNMTBL3 '/stgsrcsys/host/uat/maa/BNMTBL3.txt';
FILENAME WALALW  '/stgsrcsys/host/uat/maa/WALALW.txt';

FILENAME RDAL    '/host_pq/mis/output/report/RDAL_WEEK3.TXT';
FILENAME NSRS    '/host_pq/mis/output/report/NSRS_WEEK3.TXT';

/* --- 2. EIGWRD1W FIRST (defines %CONVERT, %PROCESS; sets RDATE numeric) --- */
%INC PGM(EIGWRD1W.sas);

/* --- 3. FORCE the Walker conversion (its own gate NDATE=TODAY() vs
       RDATE=22Dec2026 will fail, so %CONVERT would be skipped).
       Calling %CONVERT directly rebuilds ALW.R1GL4000 / R1GL4100 / R1R*.  --- */
%CONVERT;

/* --- 4. Report date (hardcoded 22DEC2026) --- */
DATA REPTDATE (KEEP=REPTDATE);
  REPTDATE = '22DEC2026'D;
  SELECT(DAY(REPTDATE));
    WHEN (8)  DO; SDD = 1;  WK = '1'; WK1 = '4'; END;
    WHEN(15)  DO; SDD = 9;  WK = '2'; WK1 = '1'; END;
    WHEN(22)  DO; SDD = 16; WK = '3'; WK1 = '2'; END;
    OTHERWISE DO; SDD = 23; WK = '4'; WK1 = '3'; END;
  END;
  MM = MONTH(REPTDATE);
  IF WK = '1' THEN DO;
     MM1 = MM - 1;
     IF MM1 = 0 THEN MM1 = 12;
  END;
  ELSE MM1 = MM;
  SDATE = MDY(MM,SDD,YEAR(REPTDATE));
  SDESC = 'PUBLIC BANK BERHAD';
  CALL SYMPUT('NOWK',    PUT(WK,$1.));
  CALL SYMPUT('NOWK1',   PUT(WK1,$1.));
  CALL SYMPUT('REPTMON', PUT(MM,Z2.));
  CALL SYMPUT('REPTMON1',PUT(MM1,Z2.));
  CALL SYMPUT('REPTYEAR',PUT(REPTDATE,YEAR4.));
  CALL SYMPUT('REPTYR',  PUT(REPTDATE,YEAR2.));
  CALL SYMPUT('REPTDAY', PUT(DAY(REPTDATE),Z2.));
  CALL SYMPUT('RDATE',   PUT(REPTDATE,DDMMYY8.));
  CALL SYMPUT('ELDATE',  PUT(REPTDATE,Z5.));
  CALL SYMPUT('TDATE',   REPTDATE);
  CALL SYMPUT('SDATE',   PUT(SDATE,DDMMYY8.));
  CALL SYMPUT('SDESC',   PUT(SDESC,$26.));
RUN;

/* --- 5. ALW / LOAN / DEPOSIT / FD from SAS_DT_SAS --- */
%LET SAS_DT_SAS = '22DEC2026'D;

DATA _NULL_; REPTDATE=&SAS_DT_SAS; CALL SYMPUT('ALW',     PUT(REPTDATE,DDMMYY8.)); RUN;
DATA _NULL_; REPTDATE=&SAS_DT_SAS; CALL SYMPUT('LOAN',    PUT(REPTDATE,DDMMYY8.)); RUN;
DATA _NULL_; REPTDATE=&SAS_DT_SAS; CALL SYMPUT('DEPOSIT', PUT(REPTDATE,DDMMYY8.)); RUN;
DATA _NULL_; REPTDATE=&SAS_DT_SAS; CALL SYMPUT('FD',      PUT(REPTDATE,DDMMYY8.)); RUN;

/* --- 6. Kapiti control dates --- */
DATA _NULL_; INFILE BNMTBL1 OBS=1; INPUT @1 REPTDATE YYMMDD8.;
             CALL SYMPUT('KAPITI1', PUT(REPTDATE,DDMMYY8.)); RUN;
DATA _NULL_; INFILE BNMTBL3 OBS=1; INPUT @1 REPTDATE YYMMDD8.;
             CALL SYMPUT('KAPITI3', PUT(REPTDATE,DDMMYY8.)); RUN;

/* --- 7. Visible gate check --- */
%PUT ALW=&ALW LOAN=&LOAN DEPOSIT=&DEPOSIT FD=&FD
     KAPITI1=&KAPITI1 KAPITI3=&KAPITI3 RDATE=&RDATE;

/* --- 8. Gate + full chain (renamed macro to avoid EIGWRD1W %PROCESS clash) --- */
%MACRO RUNPROCESS;
  %IF "&ALW"="&RDATE" AND "&LOAN"="&RDATE" AND "&DEPOSIT"="&RDATE" AND
      "&FD"="&RDATE"  AND "&KAPITI1"="&RDATE" AND "&KAPITI3"="&RDATE" %THEN %DO;

      /*** REPORT ON DOMESTIC ASSETS AND LIABILITIES ***/
      %INC PGM(WALWPBBP.sas);
      PROC DATASETS LIB=WORK KILL NOLIST; RUN;

      PROC DATASETS LIB=BNM NOLIST;
        DELETE ALWGL&REPTMON&NOWK ALWJE&REPTMON&NOWK;
      RUN;

      %INC PGM(DALWPBBD.sas);
      %INC PGM(DALWBP.sas);
      PROC DATASETS LIB=WORK KILL NOLIST; RUN;

      PROC DATASETS LIB=BNM NOLIST;
        DELETE SAVG&REPTMON&NOWK CURN&REPTMON&NOWK DEPT&REPTMON&NOWK;
      RUN;

      %INC PGM(FALWPBBD.sas);
      %INC PGM(FALWPBBP.sas);

      PROC COPY IN=BNM1 OUT=BNM;
        SELECT LOAN&REPTMON&NOWK ULOAN&REPTMON&NOWK;
      RUN;

      %INC PGM(LALWPBBP.sas);
      PROC DATASETS LIB=WORK KILL NOLIST; RUN;

      PROC DATASETS LIB=BNM NOLIST;
        DELETE LOAN&REPTMON&NOWK ULOAN&REPTMON&NOWK;
      RUN;

      %INC PGM(KALWPBBP.sas);
      %INC PGM(PBBRDAL1.sas);
      %INC PGM(PBBELP.sas);
      %INC PGM(EIGWRDAL.sas);

  %END;
  %ELSE %DO;
      %PUT ERROR: Date gate failed - job not executed.;
      %PUT ALW=&ALW LOAN=&LOAN DEPOSIT=&DEPOSIT FD=&FD;
      %PUT KAPITI1=&KAPITI1 KAPITI3=&KAPITI3 RDATE=&RDATE;
      DATA _NULL_; ABORT 77; RUN;
  %END;
%MEND RUNPROCESS;
%RUNPROCESS;

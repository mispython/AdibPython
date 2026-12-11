PROC FORMAT;
   VALUE $BICTAG
      '95315'                        = 'A1.01'
      '95317'                        = 'A1.02'
      '95312'                        = 'A1.03'
      '95313'                        = 'A1.04'
      '95810'                        = 'A1.05'
      '95820'                        = 'A1.06'
      '95830'                        = 'A1.07'
      '95840'                        = 'A1.08'
      '96317'                        = 'B1.01'
      '96313'                        = 'B1.02'
      '96810'                        = 'B1.03'
      '96820'                        = 'B1.04'
      '96830'                        = 'B1.05'
      '96840'                        = 'B1.06'
       OTHER                         = '     '
       ;
RUN;

DATA _NULL_;
   SET LCR.REPTDATE;
   CALL SYMPUT('REPTYEAR',PUT(REPTDATE,YEAR4.));
   CALL SYMPUT('REPTMON',PUT(MONTH(REPTDATE),Z2.));
   CALL SYMPUT('REPTDAY',PUT(DAY(REPTDATE),Z2.));
   CALL SYMPUT('RPTDT',PUT(REPTDATE,YYMMDDN6.));
   CALL SYMPUT('FILDT',PUT(REPTDATE,DDMMYYN6.));
   CALL SYMPUT('RDATE',PUT(REPTDATE,DDMMYY10.));
RUN;

%LET EXCLCIS=%STR();
PROC SQL NOPRINT;
   SELECT DISTINCT CUSTNO INTO :EXCLCIS SEPARATED BY ','
     FROM LIST.KEEP_TOP_DEP_EXCL_PIBB
    WHERE CUSTNO > 0;
QUIT;

PROC SORT DATA=LCR.CMM&REPTMON OUT=CMM; BY NEWIC; RUN;

PROC SORT DATA=LIST.ICOF_MNI_DEPOSITOR_LIST
           OUT=COF_MNI_IDNO(KEEP=DEPID DEPGRP BUSSREG) NODUPKEY;
   BY BUSSREG;
RUN;

DATA MNISRC1 XMNISRC(DROP=DEPID DEPGRP);
   MERGE CMM(IN=A) COF_MNI_IDNO(RENAME=(BUSSREG=NEWIC));
   BY NEWIC;
   IF A;
   IF CUSTNO IN (&EXCLCIS) THEN EXCL = 'Y';
   IF DEPID > 0 THEN OUTPUT MNISRC1;
   ELSE              OUTPUT XMNISRC;
RUN;

PROC SORT DATA=XMNISRC OUT=CMM; BY CUSTNO; RUN;
PROC SORT DATA=LIST.ICOF_MNI_DEPOSITOR_LIST
           OUT=COF_MNI_CUST(KEEP=DEPID DEPGRP CUSTNO) NODUPKEY;
   BY CUSTNO;
RUN;

DATA MNISRC2 XMNISRC(DROP=DEPID);
   MERGE CMM(IN=A) COF_MNI_CUST;
   BY CUSTNO;
   IF A;
   IF DEPID > 0 THEN OUTPUT MNISRC2;
   ELSE              OUTPUT XMNISRC;
RUN;

DATA XMNISRC;
   SET XMNISRC;
   BY CUSTNO;
   RETAIN DEPID;
   IF _N_ = 1 THEN DEPID = 5000;
   IF FIRST.CUSTNO THEN DEPID = DEPID + 1;
   DEPGRP = CUSTNAME;
RUN;

DATA MNISRC;
   SET MNISRC1 MNISRC2 XMNISRC;
   BIC = SUBSTR(CMMCODE,1,5);
   SELECT(BIC);
      WHEN('95315','96315','95317','96317') FD   = AMOUNT;
      WHEN('95312')                         SA   = AMOUNT;
      WHEN('95313','96313')                 CA   = AMOUNT;
      WHEN('95840','96840')                 RNID = AMOUNT;
      OTHERWISE                             DELETE;
   END;
   IF EXCL NE 'Y' THEN DO; *19-3762;
      FD2   = FD;
      SA2   = SA;
      CA2   = CA;
      RNID2 = RNID;
   END;
   IF CUSTCD IN ('77','78','95','96') THEN CUSTYPE = 'I';
   ELSE                                    CUSTYPE = 'C';
RUN;
PROC SORT; BY DEPID DEPGRP CUSTYPE; RUN;
PROC SUMMARY DATA=MNISRC NWAY;
   BY DEPID DEPGRP CUSTYPE;
   VAR FD SA CA RNID FD2 SA2 CA2 RNID2;
   OUTPUT OUT=LIST.MNITOT(DROP=_TYPE_ _FREQ_) SUM=;
RUN;

%LET EXCLEQU=%STR();
PROC SQL NOPRINT;
   SELECT COMPRESS(CAT("'",CUSTNO,"'")) INTO :EXCLEQU SEPARATED BY ','
     FROM LIST.KEEP_TOP_DEP_EXCL_EQU_PIBB
    WHERE CUSTNO NE '';
QUIT;

DATA CMM;
   SET LCR.EQU&REPTMON;
   WHERE CUSTNO NE '';
   IF CUSTNO IN (&EXCLEQU) THEN EXCL = 'Y';
RUN;
PROC SORT; BY CUSTNO; RUN;
PROC SORT DATA=LIST.ICOF_EQU_DEPOSITOR_LIST DUPOUT=X
           OUT=COF_EQU_CUST(KEEP=DEPID DEPGRP CUSTNO LINKID) NODUPKEY;
   BY CUSTNO;
RUN;

DATA EQUSRC XEQUSRC(DROP=DEPID);
   MERGE CMM(IN=A) COF_EQU_CUST;
   BY CUSTNO;
   IF A;
   IF DEPID > 0 THEN OUTPUT EQUSRC;
   ELSE              OUTPUT XEQUSRC;
RUN;

DATA XEQUSRC;
   SET XEQUSRC;
   BY CUSTNO;
   RETAIN DEPID;
   IF _N_ = 1 THEN DEPID = 50005000;
   IF FIRST.CUSTNO THEN DEPID = DEPID + 1;
   IF DEPGRP = '' THEN DEPGRP = CUSTNAME;
   IF DEPGRP = '' THEN DEPGRP = CUSTNO;
RUN;

DATA EQUSRC;
   SET EQUSRC(IN=A) XEQUSRC;
   BIC = SUBSTR(CMMCODE,1,5);
   SELECT(BIC);
      WHEN('95830','96830') STD  = AMOUNT;
      WHEN('95840','96840') NID  = AMOUNT;
      WHEN('95810','96810') IBB  = AMOUNT;
      WHEN('95820','96820') REPO = AMOUNT;
      OTHERWISE             DELETE;
   END;
   IF EXCL NE 'Y' THEN DO; *19-3762;
      STD2  = STD;
      NID2  = NID;
   END;
   IF A & LINKID = . THEN LINKID = 50000000+DEPID;
   IF LINKID = . THEN LINKID = DEPID;
   IF CUSTFISS IN ('77','78','95','96') THEN CUSTYPE = 'I';
   ELSE                                      CUSTYPE = 'C';
RUN;
PROC SORT; BY LINKID DEPGRP CUSTYPE; RUN;
PROC SUMMARY DATA=EQUSRC NWAY;
   BY LINKID DEPGRP CUSTYPE;
   VAR STD NID IBB REPO STD2 NID2;
   OUTPUT OUT=LIST.EQUTOT(DROP=_TYPE_ _FREQ_) SUM=;
RUN;

DATA ALLSRC;
   MERGE LIST.MNITOT LIST.EQUTOT(RENAME=(LINKID=DEPID CUSTYPE=CUSTYPEQ
                                         DEPGRP=DEPGRPEQ));
   BY DEPID;
   IF DEPGRP = '' THEN DEPGRP = DEPGRPEQ;
   IF CUSTYPE= '' THEN CUSTYPE= CUSTYPEQ;
   NID = SUM(NID,RNID); *18-3852;
   TOT = SUM(FD,SA,CA,STD,NID,IBB,REPO);
   *19-3762;
   MNI = SUM(FD2,SA2,CA2,RNID2);
   EQU = SUM(STD2,NID2);
   TOT2= SUM(MNI,EQU);
RUN;
PROC SORT; BY DEPID DEPGRP CUSTYPE; RUN;

PROC SUMMARY DATA=ALLSRC NWAY;
   BY DEPID DEPGRP CUSTYPE;
   VAR TOT2 MNI EQU;
   OUTPUT OUT=ALLTOT2(DROP=_TYPE_ _FREQ_) SUM=;
RUN;
PROC SORT DATA=ALLTOT2; BY CUSTYPE DESCENDING TOT2; RUN;

%MACRO REPORT(CTYPE,DESC);
DATA ALLTOT;
   SET ALLTOT2(WHERE=(CUSTYPE="&CTYPE") OBS=50);
   RANK = _N_;
   DLM='05'X;
   FILE COFOUT&CTYPE;
   IF _N_=1 THEN DO;
      PUT @001 'PUBLIC ISLAMIC BANK BERHAD'
          /    "TOP 50 LARGEST DEPOSITORS AS AT &RDATE"
          /
          /    "(i) Top 50 &DESC Depositors by Sources"
          /
          ;
      PUT @001                                    DLM
                'NOBS'                            DLM
                'DEPOSITORS'                      DLM
                'TOTAL BALANCE'                   DLM
                'M&I'                             DLM
                'EQUATION'                        DLM
          ;
   END;
   FORMAT TOT2 MNI EQU COMMA20.2;
   PUT @001                                  DLM
             _N_                             DLM
             DEPGRP                          DLM
             TOT2                            DLM
             MNI                             DLM
             EQU                             DLM
       ;
RUN;
PROC SORT DATA=ALLTOT; BY DEPID; RUN;
PROC SORT DATA=MNISRC; BY DEPID; RUN;
PROC SORT DATA=EQUSRC; BY LINKID; RUN;

DATA ALLMNI;
   MERGE ALLTOT(IN=A) MNISRC;
   BY DEPID;
   IF A;
   SRC = '1 - M&I';
RUN;
DATA ALLEQU;
   MERGE ALLTOT(IN=A) EQUSRC(DROP=DEPID RENAME=(LINKID=DEPID
                                                CUSTNO=EQCUSTNO));
   BY DEPID;
   IF A;
   SRC = '2 - EQU';
RUN;
DATA ALLTOT;
   SET ALLMNI ALLEQU;
   WHERE AMOUNT>0 AND EXCL NE 'Y' AND
         BIC NOT IN ('95810','96810','95820','96820');
RUN;
PROC SORT; BY RANK SRC ACCTNO; RUN;

DATA _NULL_;
   SET ALLTOT END=LAST;
   IF DEALREF='' THEN DEALREF=GWDLR;
   IF DEALREF='' THEN DEALREF=UTDLR;
   IF DEALTYPE='' THEN DEALTYPE=GWDLP;
   IF DEALTYPE='' THEN DEALTYPE=UTSTY;
   BY RANK SRC ACCTNO;
   DLM='05'X;
   FILE COFOUT&CTYPE MOD;
   IF _N_=1 THEN DO;
      PUT @001
          /
          /   "(ii) Detail Accounts Listing for Top 50 &DESC Depositors"
          /
          ;
   END;
   SRCX = SUBSTR(SRC,5,3);
   RETAIN CNT;
   IF FIRST.RANK THEN DO;
      IF FIRST.SRC THEN CNT=0;
      PUT @001  RANK                              DLM
                DEPGRP '(' DEPID ')'              DLM
          /
          ;
   END;
   IF FIRST.SRC THEN DO;
      CNT=0;
      PUT @001                                    DLM
                'Source: ' SRCX
          /
          ;
      IF SRCX = 'M&I' THEN
      PUT @001                                    DLM
                'NO'                              DLM
                'BRANCH'                          DLM
                'ACCTNO'                          DLM
                'CUSTNAME'                        DLM
                'CUSTNO'                          DLM
                'BUSSREG'                         DLM
                'CUSTCD'                          DLM
                'PRODUCT'                         DLM
                'BALANCE'                         DLM
          ;
      ELSE
      PUT @001                                    DLM
                'NO'                              DLM
                'DEALREF'                         DLM
                'DEALTYPE'                        DLM
                'NAME'                            DLM
                'CUST MNEMONIC'                   DLM
                'AMOUNT'                          DLM
          ;
   END;
   IF FIRST.ACCTNO THEN CURBAL=0;
   CURBAL+AMOUNT;
   IF FIRST.RANK OR FIRST.SRC THEN TOTBAL=0;
   TOTBAL+AMOUNT;
   FORMAT CURBAL TOTBAL AMOUNT COMMA20.2;
   IF LAST.ACCTNO THEN DO;
      CNT+1;
   IF SRCX = 'M&I' THEN
   PUT @001                                    DLM
             CNT                               DLM
             BRANCH                            DLM
             ACCTNO                            DLM
             CUSTNAME                          DLM
             CUSTNO                            DLM
             NEWIC                             DLM
             CUSTCD                            DLM
             PRODUCT                           DLM
             CURBAL                            DLM
          ;
   END;
   IF SRCX NE 'M&I' THEN DO;
      CNT+1;
   PUT @001                                    DLM
             CNT                               DLM
             DEALREF                           DLM
             DEALTYPE                          DLM
             CUSTNAME                          DLM
             EQCUSTNO                          DLM
             AMOUNT                            DLM
          ;
   END;
   IF LAST.RANK OR LAST.SRC THEN
   IF SRCX = 'M&I' THEN
   PUT @001                                    DLM
                                               DLM
                                               DLM
                                               DLM
                                               DLM
                                               DLM
                                               DLM
                                               DLM
                                               DLM
             TOTBAL                            DLM
          /
          ;
   ELSE
   PUT @001                                    DLM
                                               DLM
                                               DLM
                                               DLM
                                               DLM
                                               DLM
             TOTBAL                            DLM
          /
          ;
RUN;
%MEND REPORT;
%REPORT(I,Individual);
%REPORT(C,Corporate);

PROC SUMMARY DATA=ALLSRC NWAY;
   BY DEPID DEPGRP;
   VAR TOT FD SA CA STD NID IBB REPO;
   OUTPUT OUT=ALLTOT(DROP=_TYPE_ _FREQ_) SUM=;
RUN;
PROC SORT DATA=ALLTOT; BY DESCENDING TOT; RUN;

DATA ALLTOT;
   SET ALLTOT(OBS=100);
   RANK = _N_;
   DLM='05'X;
   FILE COFOUT1;
   IF _N_=1 THEN DO;
      PUT @001 'PUBLIC ISLAMIC BANK BERHAD'
          /    "TOP 100 LARGEST DEPOSITORS AS AT &RDATE"
          /
          /    '(i) Top 100 Depositors by Products'
          /
          ;
      PUT @001                                    DLM
                'NOBS'                            DLM
                'DEPOSITORS'                      DLM
                'TOTAL BALANCE'                   DLM
                'MGIA/IA/TERM DEPOSIT-I'          DLM
                'SAVINGS'                         DLM
                'DEMAND DEPOSIT'                  DLM
                'SHORT TERM DEPOSIT'              DLM
                'NID ISSUED'                      DLM
                'INTERBANK BORROWING'             DLM
                'REPOS'                           DLM
          ;
   END;
   FORMAT TOT FD SA CA STD NID IBB REPO COMMA20.2;
   PUT @001                                  DLM
             _N_                             DLM
             DEPGRP                          DLM
             TOT                             DLM
             FD                              DLM
             SA                              DLM
             CA                              DLM
             STD                             DLM
             NID                             DLM
             IBB                             DLM
             REPO                            DLM
       ;
RUN;
PROC SORT DATA=ALLTOT; BY DEPID; RUN;
PROC SORT DATA=MNISRC; BY DEPID; RUN;
PROC SORT DATA=EQUSRC; BY LINKID; RUN;

DATA ALLMNI;
   MERGE ALLTOT(IN=A) MNISRC;
   BY DEPID;
   IF A;
   SRC = '1 - M&I';
RUN;
DATA ALLEQU;
   MERGE ALLTOT(IN=A) EQUSRC(DROP=DEPID RENAME=(LINKID=DEPID
                                                CUSTNO=EQCUSTNO));
   BY DEPID;
   IF A;
   SRC = '2 - EQU';
RUN;
DATA LIST.ALLTOT ALLTOT;
   SET ALLMNI ALLEQU;
   WHERE AMOUNT>0;
RUN;
PROC SORT; BY RANK SRC ACCTNO; RUN;

DATA _NULL_;
   SET ALLTOT END=LAST;
   IF DEALREF='' THEN DEALREF=GWDLR;
   IF DEALREF='' THEN DEALREF=UTDLR;
   IF DEALTYPE='' THEN DEALTYPE=GWDLP;
   IF DEALTYPE='' THEN DEALTYPE=UTSTY;
   BY RANK SRC ACCTNO;
   DLM='05'X;
   FILE COFOUT2;
   IF _N_=1 THEN DO;
      PUT @001 'PUBLIC ISLAMIC BANK BERHAD'
          /    "TOP 100 LARGEST DEPOSITORS AS AT &RDATE"
          /
          /    '(ii) Detail Accounts Listing for Top 100 Depositors'
          /
          ;
   END;
   SRCX = SUBSTR(SRC,5,3);
   RETAIN CNT;
   IF FIRST.RANK THEN DO;
      IF FIRST.SRC THEN CNT=0;
      PUT @001  RANK                              DLM
                DEPGRP '(' DEPID ')'              DLM
          /
          ;
   END;
   IF FIRST.SRC THEN DO;
      CNT=0;
      PUT @001                                    DLM
                'Source: ' SRCX
          /
          ;
      IF SRCX = 'M&I' THEN
      PUT @001                                    DLM
                'NO'                              DLM
                'BRANCH'                          DLM
                'ACCTNO'                          DLM
                'CUSTNAME'                        DLM
                'CUSTNO'                          DLM
                'BUSSREG'                         DLM
                'CUSTCD'                          DLM
                'PRODUCT'                         DLM
                'BALANCE'                         DLM
          ;
      ELSE
      PUT @001                                    DLM
                'NO'                              DLM
                'DEALREF'                         DLM
                'DEALTYPE'                        DLM
                'NAME'                            DLM
                'CUST MNEMONIC'                   DLM
                'AMOUNT'                          DLM
          ;
   END;
   IF FIRST.ACCTNO THEN CURBAL=0;
   CURBAL+AMOUNT;
   IF FIRST.RANK OR FIRST.SRC THEN TOTBAL=0;
   TOTBAL+AMOUNT;
   FORMAT TOT FD SA CA STD NID IBB REPO DCI GOLD VOST
          CURBAL TOTBAL AMOUNT COMMA20.2;
   IF LAST.ACCTNO THEN DO;
      CNT+1;
   IF SRCX = 'M&I' THEN
   PUT @001                                    DLM
             CNT                               DLM
             BRANCH                            DLM
             ACCTNO                            DLM
             CUSTNAME                          DLM
             CUSTNO                            DLM
             NEWIC                             DLM
             CUSTCD                            DLM
             PRODUCT                           DLM
             CURBAL                            DLM
          ;
   END;
   IF SRCX NE 'M&I' THEN DO;
      CNT+1;
   PUT @001                                    DLM
             CNT                               DLM
             DEALREF                           DLM
             DEALTYPE                          DLM
             CUSTNAME                          DLM
             EQCUSTNO                          DLM
             AMOUNT                            DLM
          ;
   END;
   IF LAST.RANK OR LAST.SRC THEN
   IF SRCX = 'M&I' THEN
   PUT @001                                    DLM
                                               DLM
                                               DLM
                                               DLM
                                               DLM
                                               DLM
                                               DLM
                                               DLM
                                               DLM
             TOTBAL                            DLM
          /
          ;
   ELSE
   PUT @001                                    DLM
                                               DLM
                                               DLM
                                               DLM
                                               DLM
                                               DLM
             TOTBAL                            DLM
          /
          ;
RUN;
PROC SORT DATA=ALLTOT; BY RANK CMMCODE; RUN;
PROC SORT DATA=ALLTOT OUT=RANKNM(KEEP=RANK DEPGRP DEPID) NODUPKEY;
BY RANK; RUN;

DATA TEMPLATE;
   INFILE TEMPL;
   INPUT @1  ITEM           $5.
         @11 IDESC     $CHAR50.
         ;
   FORMAT AMOUNT BUC1-BUC7 COMMA20.2;
   DO I=1 TO 100;
      RANK=I;
      OUTPUT;
   END;
RUN;
PROC SORT; BY RANK ITEM; RUN;
DATA TEMPLATE;
   MERGE TEMPLATE(IN=A) RANKNM;
   BY RANK;
   IF A;
RUN;

PROC SUMMARY DATA=ALLTOT NWAY;
   BY RANK CMMCODE;
   VAR AMOUNT;
   OUTPUT OUT=LCRCMM(DROP=_TYPE_ _FREQ_) SUM=;
RUN;

DATA LCRCMM;
   SET LCRCMM;
   FORMAT ITEM  $5.;
   BIC    = SUBSTR(CMMCODE,1,5);
   REM    = SUBSTR(CMMCODE,8,2);
   ITEM   = PUT(BIC,$BICTAG.);
   IF ITEM NE '';

   /* NO SPECIFIC MATURITY */
   IF BIC IN ('95312','95313','96313') THEN REM = '07';

   SELECT(REM);
      WHEN(01) BUC1 = AMOUNT;
      WHEN(02) BUC2 = AMOUNT;
      WHEN(03) BUC3 = AMOUNT;
      WHEN(04) BUC4 = AMOUNT;
      WHEN(05) BUC5 = AMOUNT;
      WHEN(06) BUC6 = AMOUNT;
      WHEN(07) BUC7 = AMOUNT;
      OTHERWISE;
   END;
   PART1 = SUBSTR(ITEM,1,2);     /* GRAND TOTAL RETAIL & NON-RETAIL */
RUN;
PROC SORT; BY RANK ITEM; RUN;

PROC SUMMARY DATA=LCRCMM NWAY;
   BY RANK ITEM;
   VAR AMOUNT BUC1-BUC7;
   OUTPUT OUT=CMM(DROP=_TYPE_ _FREQ_) SUM=;
RUN;
PROC SORT; BY RANK ITEM; RUN;

PROC SUMMARY DATA=LCRCMM NWAY;
   CLASS RANK PART1;
   VAR AMOUNT BUC1-BUC7;
   OUTPUT OUT=P1CMM(DROP=_TYPE_ _FREQ_) SUM=;
RUN;

PROC SUMMARY DATA=LCRCMM NWAY;
   CLASS RANK;
   VAR AMOUNT BUC1-BUC7;
   OUTPUT OUT=P2CMM(DROP=_TYPE_ _FREQ_) SUM=;
RUN;

DATA TOTCMM;
   SET P1CMM(IN=A) P2CMM;
   FORMAT ITEM  $5.;
   IF A THEN ITEM = COMPRESS(PART1 || '.99');
   ELSE      ITEM = 'C9.99';
RUN;
PROC SORT DATA=TOTCMM; BY RANK ITEM; RUN;

DATA _NULL_;
   MERGE TEMPLATE(IN=A) CMM TOTCMM;
   BY RANK ITEM;
   IF A;
   DLM='05'X;
   FILE COFOUT3;
   IF _N_=1 THEN DO;
      PUT @001 'PUBLIC ISLAMIC BANK BERHAD'
          /    "TOP 100 DEPOSITORS BY CONTRACTUAL MATURITY AS AT &RDATE"
          /
          /    '(iii) Top 100 Depositors by Contractual Maturity'
          ;
   END;
   IF FIRST.RANK THEN DO;
      PUT @001
          /     RANK                              DLM
                DEPGRP
          /                                       DLM
                'DEPOSIT TYPE'                    DLM
                'UP TO 1 WEEK'                    DLM
                '> 1 WK - 1 MTH'                  DLM
                '> 1 - 3 MTHS'                    DLM
                '> 3 - 6 MTHS'                    DLM
                '> 6 MTHS -  1 YR'                DLM
                '> 1 YEAR'                        DLM
                'NO SPECIFIC MATURITY'            DLM
                'TOTAL'                           DLM
          ;
   END;
   FORMAT AMOUNT BUC1-BUC7 COMMA20.2;
   PUT @001                                  DLM
             IDESC        $CHAR50.           DLM
             BUC1                            DLM
             BUC2                            DLM
             BUC3                            DLM
             BUC4                            DLM
             BUC5                            DLM
             BUC6                            DLM
             BUC7                            DLM
             AMOUNT                          DLM
       ;
RUN;

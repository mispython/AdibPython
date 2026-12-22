28         PROC SORT DATA=A1.DCID261221_UAT;  BY TICKETNO; RUN;

ERROR: User does not have appropriate authorization level for file A1.DCID261221_UAT.DATA.
NOTE: The SAS System stopped processing this step because of errors.
NOTE: PROCEDURE SORT used (Total process time):
      real time           0.00 seconds
      cpu time            0.00 seconds
      


29         PROC SORT DATA=A1.DCID261221_PROD; BY TICKETNO; RUN;

ERROR: User does not have appropriate authorization level for file A1.DCID261221_PROD.DATA.
NOTE: The SAS System stopped processing this step because of errors.
NOTE: PROCEDURE SORT used (Total process time):
      real time           0.00 seconds
      cpu time            0.00 seconds
      
30         


31         PROC COMPARE BASE=A1.DCID261221_PROD
32                      COMPARE=A1.DCID261221_UAT
33                      BY TICKETNO
                        __
                        22
                        202
ERROR 22-322: Syntax error, expecting one of the following: ;, (, ALLOBS, ALLSTATS, ALLVARS, BASE, BRIEFSUMMARY, COMPARE, 
2                                                          The SAS System                           14:12 Tuesday, December 22, 2026

              CRITERION, ERROR, FUZZ, LISTALL, LISTBASE, LISTBASEOBS, LISTBASEVAR, LISTCOMP, LISTCOMPOBS, LISTCOMPVAR, 
              LISTEQUALVAR, LISTOBS, LISTVAR, MAXPRINT, METHOD, NODATE, NOMISSBASE, NOMISSCOMP, NOMISSING, NOPRINT, NOSUMMARY, 
              NOTE, NOVALUES, OUT, OUTALL, OUTBASE, OUTCOMP, OUTDIF, OUTNOEQUAL, OUTPERCENT, OUTSTATS, PRINTALL, STATS, TRANSPOSE, 
              WARNING.  
ERROR 202-322: The option or parameter is not recognized and will be ignored.
34                      METHOD=RELATIVE(1E-12)
35                      LISTALL;
36         RUN;

NOTE: The SAS System stopped processing this step because of errors.
NOTE: PROCEDURE COMPARE used (Total process time):
      real time           0.00 seconds
      cpu time            0.00 seconds

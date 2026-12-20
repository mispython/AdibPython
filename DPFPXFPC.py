27         
28         data _null_;
29             infile "tr -cd '\11\12\15\40-\176' < /stgsrcsys/host/holding/EIIDMELW.py > /tmp/EIIDMELW_run.py; cd
29       ! /sas/python/virt_edw; source bin/activate; python /tmp/EIIDMELW_run.py 2>&1" pipe;
30             input;
31             put _infile_;
32         run;

NOTE: The infile "tr -cd '\11\12\15\40-\176' < /stgsrcsys/host/holding/EIIDMELW.py > /tmp/EIIDMELW_run.py; cd /sas/python/virt_edw; 
      source bin/activate; python /tmp/EIIDMELW_run.py 2>&1" is:
      
      Pipe command="tr -cd '\11\12\15\40-\176' < /stgsrcsys/host/holding/EIIDMELW.py > /tmp/EIIDMELW_run.py; cd 
      /sas/python/virt_edw; source bin/activate; python /tmp/EIIDMELW_run.py 2>&1"

Traceback (most recent call last):
  File "/tmp/EIIDMELW_run.py", line 48, in <module>
    import PBBDPFMT as DPF       # Islamic deposit formats
ModuleNotFoundError: No module named 'PBBDPFMT'
NOTE: 4 records were read from the infile "tr -cd '\11\12\15\40-\176' < /stgsrcsys/host/holding/EIIDMELW.py > /tmp/EIIDMELW_run.py; 
      cd /sas/python/virt_edw; source bin/activate; python /tmp/EIIDMELW_run.py 2>&1".
      The minimum record length was 34.
      The maximum record length was 58.
NOTE: DATA statement used (Total process time):
      real time           1.72 seconds
      cpu time            0.00 seconds
      

33         
34         %LET _CLIENTTASKLABEL=;
35         %LET _CLIENTPROCESSFLOWNAME=;
36         %LET _CLIENTPROJECTPATH=;
2                                                          The SAS System                            19:04 Sunday, December 20, 2026

37         %LET _CLIENTPROJECTPATHHOST=;
38         %LET _CLIENTPROJECTNAME=;
39         %LET _SASPROGRAMFILE=;
40         %LET _SASPROGRAMFILEHOST=;
41         
42         ;*';*";*/;quit;run;
43         ODS _ALL_ CLOSE;
44         
45         
46         QUIT; RUN;

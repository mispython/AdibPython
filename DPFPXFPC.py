NOTE: Writing HTML5(EGHTML) Body file: EGHTML
27         
28         data _null_;
29             infile "tr -cd '\11\12\15\40-\176' < /stgsrcsys/host/holding/EIBDMELW.py > /tmp/EIBDMELW.py; cd /sas/python/virt_edw;
29       !  source bin/activate; export PYTHONPATH=/stgsrcsys/host/holding:$PYTHONPATH; python /tmp/EIBDMELW_run.py 2>&1" pipe;
30             input;
31             put _infile_;
32         run;

NOTE: The infile "tr -cd '\11\12\15\40-\176' < /stgsrcsys/host/holding/EIBDMELW.py > /tmp/EIBDMELW.py; cd /sas/python/virt_edw; 
      source bin/activate; export PYTHONPATH=/stgsrcsys/host/holding:$PYTHONPATH; python /tmp/EIBDMELW_run.py 2>&1" is:
      
      Pipe command="tr -cd '\11\12\15\40-\176' < /stgsrcsys/host/holding/EIBDMELW.py > /tmp/EIBDMELW.py; cd /sas/python/virt_edw; 
      source bin/activate; export PYTHONPATH=/stgsrcsys/host/holding:$PYTHONPATH; python /tmp/EIBDMELW_run.py 2>&1"

Error in sitecustomize; set PYTHONVERBOSE for traceback:
FileNotFoundError: [Errno 2] No such file or directory: '/tmp/EIBDMELW_run.py'
python: can't open file '/tmp/EIBDMELW_run.py': [Errno 2] No such file or directory
NOTE: 3 records were read from the infile "tr -cd '\11\12\15\40-\176' < /stgsrcsys/host/holding/EIBDMELW.py > /tmp/EIBDMELW.py; cd 
      /sas/python/virt_edw; source bin/activate; export PYTHONPATH=/stgsrcsys/host/holding:$PYTHONPATH; python /tmp/EIBDMELW_run.py 
      2>&1".
      The minimum record length was 56.
      The maximum record length was 83.
NOTE: DATA statement used (Total process time):
      real time           0.13 seconds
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

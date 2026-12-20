NOTE: Writing HTML5(EGHTML) Body file: EGHTML
27         
28         data _null_;
29             infile "tr -cd '\11\12\15\40-\176' < /stgsrcsys/host/holding/EIIDMELW.py > /tmp/EIIDMELW_run.py && cd
29       ! /sas/python/virt_edw && source bin/activate && python /tmp/EIIDMELW_run.py 2>&1" pipe;
30             input;
31             put _infile_;
32         run;

NOTE: The infile "tr -cd '\11\12\15\40-\176' < /stgsrcsys/host/holding/EIIDMELW.py > /tmp/EIIDMELW_run.py & cd /sas/python/virt_edw 
      & source bin/activate & python /tmp/EIIDMELW_run.py 2>&1" is:
      
      Pipe command="tr -cd '\11\12\15\40-\176' < /stgsrcsys/host/holding/EIIDMELW.py > /tmp/EIIDMELW_run.py & cd 
      /sas/python/virt_edw & source bin/activate & python /tmp/EIIDMELW_run.py 2>&1"

/bin/bash: bin/activate: No such file or directory
/bin/bash: python: command not found
NOTE: 2 records were read from the infile "tr -cd '\11\12\15\40-\176' < /stgsrcsys/host/holding/EIIDMELW.py > /tmp/EIIDMELW_run.py 
      & cd /sas/python/virt_edw & source bin/activate & python /tmp/EIIDMELW_run.py 2>&1".
      The minimum record length was 36.
      The maximum record length was 50.
NOTE: DATA statement used (Total process time):
      real time           0.00 seconds
      cpu time            0.01 seconds

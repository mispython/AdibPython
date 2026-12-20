28         data _null_;
29                 infile "
30         cd /sas/python/virt_edw;
31         source bin/activate;
32         python /stgsrcsys/host/holding/EIIDMELW.py
33         " pipe;
34                 input;
35                 put _infile_;
36         run;

NOTE: The infile "cd /sas/python/virt_edw;source bin/activate;python /stgsrcsys/host/holding/EIIDMELW.py" is:
      Pipe command="cd /sas/python/virt_edw;source bin/activate;python /stgsrcsys/host/holding/EIIDMELW.py"

SyntaxError: Non-UTF-8 code starting with '\x97' in file /stgsrcsys/host/holding/EIIDMELW.py on line 59, but no encoding declared; s
ee https://python.org/dev/peps/pep-0263/ for details
NOTE: 1 record was read from the infile "cd /sas/python/virt_edw;source bin/activate;python /stgsrcsys/host/holding/EIIDMELW.py".
      The minimum record length was 184.
      The maximum record length was 184.
NOTE: DATA statement used (Total process time):
      real time           1.10 seconds
      cpu time            0.01 seconds

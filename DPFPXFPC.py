27         
28         data _null_;
29                 infile "
30         cd /sas/python/virt_edw;
31         source bin/activate;
32         python /stgsrcsys/host/uat/python/EIBDLNS2.py
33         " pipe;
34                 input;
35                 put _infile_;
36         run;

NOTE: The infile "cd /sas/python/virt_edw;source bin/activate;python /stgsrcsys/host/uat/python/EIBDLNS2.py" is:
      Pipe command="cd /sas/python/virt_edw;source bin/activate;python /stgsrcsys/host/uat/python/EIBDLNS2.py"

  File "/stgsrcsys/host/uat/python/EIBDLNS2.py", line 303
    nonlocal writer, kept_total
    ^
SyntaxError: no binding for nonlocal 'writer' found
NOTE: 4 records were read from the infile "cd /sas/python/virt_edw;source bin/activate;python 
      /stgsrcsys/host/uat/python/EIBDLNS2.py".
      The minimum record length was 5.
      The maximum record length was 57.
NOTE: DATA statement used (Total process time):
      real time           1.90 seconds
      cpu time            0.00 seconds
  

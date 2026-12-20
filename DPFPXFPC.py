27         
28         data _null_;
29             infile "tr -cd '\11\12\15\40-\176' < /stgsrcsys/host/holding/EIBDMELW.py > /tmp/EIBDMELW_run.py; cd
29       ! /sas/python/virt_edw; source bin/activate; export PYTHONPATH=/stgsrcsys/host/holding:$PYTHONPATH; python
29       ! /tmp/EIBDMELW_run.py 2>&1" pipe;
30             input;
31             put _infile_;
32         run;

NOTE: The infile "tr -cd '\11\12\15\40-\176' < /stgsrcsys/host/holding/EIBDMELW.py > /tmp/EIBDMELW_run.py; cd /sas/python/virt_edw; 
      source bin/activate; export PYTHONPATH=/stgsrcsys/host/holding:$PYTHONPATH; python /tmp/EIBDMELW_run.py 2>&1" is:
      
      Pipe command="tr -cd '\11\12\15\40-\176' < /stgsrcsys/host/holding/EIBDMELW.py > /tmp/EIBDMELW_run.py; cd 
      /sas/python/virt_edw; source bin/activate; export PYTHONPATH=/stgsrcsys/host/holding:$PYTHONPATH; python /tmp/EIBDMELW_run.py 
      2>&1"

EIBDMELW - Conventional BNM EL Daily Deposit Extract
============================================================
Probing latest partition: /host_pq/dp/parquet/year=2026/month=12/day=20/DPTRBLGS.parquet
ERROR: probe file missing: /host_pq/dp/parquet/year=2026/month=12/day=20/DPTRBLGS.parquet
NOTE: 4 records were read from the infile "tr -cd '\11\12\15\40-\176' < /stgsrcsys/host/holding/EIBDMELW.py > /tmp/EIBDMELW_run.py; 
      cd /sas/python/virt_edw; source bin/activate; export PYTHONPATH=/stgsrcsys/host/holding:$PYTHONPATH; python 
      /tmp/EIBDMELW_run.py 2>&1".
      The minimum record length was 52.
      The maximum record length was 89.
NOTE: DATA statement used (Total process time):
      real time           1.77 seconds
      cpu time            0.00 seconds


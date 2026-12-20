data _null_;
    infile "tr -cd '\11\12\15\40-\176' < /stgsrcsys/host/holding/EIIDMELW.py > /tmp/EIIDMELW_run.py; cd /sas/python/virt_edw; source bin/activate; export PYTHONPATH=/stgsrcsys/host/holding:$PYTHONPATH; python /tmp/EIIDMELW_run.py 2>&1" pipe;
    input;
    put _infile_;
run;

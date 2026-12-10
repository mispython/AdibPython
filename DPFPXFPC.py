
================================================================================
EIFMNPLP - NPL REPORT GENERATION JOB
JOB02042
================================================================================
Started at: 2026-12-10 11:53:23

Program files in use:
  LNCCDN10  /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/LNCCDN10.py
  LNCCDQ10  /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/LNCCDQ10.py
  LNCCDW10  /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/LNCCDW10.py
  EIFMNPP1  /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIFMNPP1.py
  EIFMNPP2  /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIFMNPP2.py
  EIFMNPP3  /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIFMNPP3.py
  EIFMNPP4  /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIFMNPP4.py
  EIFMNPP5  /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIFMNPP5.py
  EIFMNPP6  /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIFMNPP6.py
  EIFMNPP7  /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIFMNPP7.py


================================================================================
JOB FAILED
================================================================================
Error: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/LNCCDW10.py is an OLD version: process_lnccdw10('rdate',) has no ['output_path']. Replace it with the latest LNCCDW10.py (or remove the stale copy).
Traceback (most recent call last):
  File "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIFMNPLP.py", line 193, in main
    _check_modules()
  File "/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/EIFMNPLP.py", line 175, in _check_modules
    raise RuntimeError(
RuntimeError: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/LNCCDW10.py is an OLD version: process_lnccdw10('rdate',) has no ['output_path']. Replace it with the latest LNCCDW10.py (or remove the stale copy).

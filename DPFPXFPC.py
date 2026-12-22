Report Date: 211226 (21-12-26)
DPDATE: 211226 EQDATE: 211226
DPST records: 91970
EQTN records: 282
DCID records after merge: 141
Reading reference files...
Reference data records: 5301447
Final records: 141
✓ Column order enforced (33 cols)
Using SAS Config named: default
SAS Connection established. Subprocess id is 1696179

/sas/python/virt_edw_dev/lib64/python3.9/site-packages/saspy/sasiostdio.py:1118: UserWarning: Noticed 'ERROR:' in LOG, you ought to take a look and see if there was a problem
  warnings.warn("Noticed 'ERROR:' in LOG, you ought to take a look and see if there was a problem")
⚠ LOG for DCI.DCID261221: 
114  ods listing close;ods html5 (id=saspy_internal) file=stdout options(bitmap_mode='inline') device=svg style=HTMLBlue; ods
114! graphics on / outputfmt=png;
NOTE: Writing HTML5(SASPY_INTERNAL) Body file: STDOUT
115  
116  
117                  LIBNAME DCI '/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA';
NOTE: Libref DCI was successfully assigned as follows: 
      Engine:        V9 
      Physical Name: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA
118                  DATA DCI.DCID261221;
119                          ATTRIB
120          TICKETNO LENGTH=$7
121          CUSTNAME LENGTH=$26
122          NEWIC LENGTH=$20
123          SALESID LENGTH=$8
124          CUSTCODE FORMAT=BEST12.
125          INVCURRAC LENGTH=$11
126          ALTCURRAC LENGTH=$11
127          ACCINT FORMAT=20.6
128          ROLLOVER LENGTH=$1
129          CONVERTIND LENGTH=$1
130          DEALERID LENGTH=$8
131          MANAGERID LENGTH=$8
132          CUSTICKETNO LENGTH=$15
133          BRANCH LENGTH=$5
134          PRODUCT LENGTH=$10
135          INVCURR LENGTH=$3
136          ALTCURR LENGTH=$3
137          INVAMT FORMAT=BEST12.
138          ALTAMT FORMAT=BEST12.
139          TENOR FORMAT=BEST12.
140          STRIKERT FORMAT=BEST12.
141          SPOTRT FORMAT=BEST12.
142          DCIRT FORMAT=BEST12.
143          MMRT FORMAT=BEST12.
144          PREMREC FORMAT=BEST12.
145          PREMPAID FORMAT=BEST12.
146          UNWINDCOST FORMAT=BEST12.
147          NEWDEAL LENGTH=$1
148          TRADEDT FORMAT=BEST12.
149          STARTDT FORMAT=BEST12.
150          FIXINGDT FORMAT=BEST12.
151          MATDT FORMAT=BEST12.
152          STATUSIND LENGTH=$2;
ERROR: Variable INVCURRAC has been defined as both character and numeric.
ERROR: Variable ALTCURRAC has been defined as both character and numeric.
153                      SET work_dcid261221;
154                  RUN;
NOTE: The SAS System stopped processing this step because of errors.
WARNING: The data set DCI.DCID261221 may be incomplete.  When this step was stopped there were 0 observations and 33 variables.
WARNING: Data set DCI.DCID261221 was not replaced because this step was stopped.
NOTE: DATA statement used (Total process time):
      real time           0.00 seconds
      cpu time            0.01 seconds
      
155  
156  
157  ods html5 (id=saspy_internal) close;ods listing;

⚠ LOG for TEMP.DCID261221: 
159  ods listing close;ods html5 (id=saspy_internal) file=stdout options(bitmap_mode='inline') device=svg style=HTMLBlue; ods
159! graphics on / outputfmt=png;
NOTE: Writing HTML5(SASPY_INTERNAL) Body file: STDOUT
160  
161  
162                  LIBNAME TEMP '/sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA/temp';
NOTE: Libref TEMP was successfully assigned as follows: 
      Engine:        V9 
      Physical Name: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/output/EIBDDCIA/temp
163                  DATA TEMP.DCID261221;
164                          ATTRIB
165          TICKETNO LENGTH=$7
166          CUSTNAME LENGTH=$26
167          NEWIC LENGTH=$20
168          SALESID LENGTH=$8
169          CUSTCODE FORMAT=BEST12.
170          INVCURRAC LENGTH=$11
171          ALTCURRAC LENGTH=$11
172          ACCINT FORMAT=20.6
173          ROLLOVER LENGTH=$1
174          CONVERTIND LENGTH=$1
175          DEALERID LENGTH=$8
176          MANAGERID LENGTH=$8
177          CUSTICKETNO LENGTH=$15
178          BRANCH LENGTH=$5
179          PRODUCT LENGTH=$10
180          INVCURR LENGTH=$3
181          ALTCURR LENGTH=$3
182          INVAMT FORMAT=BEST12.
183          ALTAMT FORMAT=BEST12.
184          TENOR FORMAT=BEST12.
185          STRIKERT FORMAT=BEST12.
186          SPOTRT FORMAT=BEST12.
187          DCIRT FORMAT=BEST12.
188          MMRT FORMAT=BEST12.
189          PREMREC FORMAT=BEST12.
190          PREMPAID FORMAT=BEST12.
191          UNWINDCOST FORMAT=BEST12.
192          NEWDEAL LENGTH=$1
193          TRADEDT FORMAT=BEST12.
194          STARTDT FORMAT=BEST12.
195          FIXINGDT FORMAT=BEST12.
196          MATDT FORMAT=BEST12.
197          STATUSIND LENGTH=$2;
ERROR: Variable INVCURRAC has been defined as both character and numeric.
ERROR: Variable ALTCURRAC has been defined as both character and numeric.
198                      SET work_dcid261221;
199                  RUN;
NOTE: The SAS System stopped processing this step because of errors.
WARNING: The data set TEMP.DCID261221 may be incomplete.  When this step was stopped there were 0 observations and 33 variables.
WARNING: Data set TEMP.DCID261221 was not replaced because this step was stopped.
NOTE: DATA statement used (Total process time):
      real time           0.00 seconds
      cpu time            0.00 seconds
      
200  
201  
202  ods html5 (id=saspy_internal) close;ods listing;

❌ SAS save failed — see LOG above.
SAS Connection terminated. Subprocess id was 1696179

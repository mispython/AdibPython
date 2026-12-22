The COMPARE Procedure                                                        
                                      Comparison of A1.DCID261221_UAT with A1.DCID261221_PROD                                       
                                                           (Method=EXACT)                                                           
                                                                                                                                    
                                                         Data Set Summary                                                           
                                                                                                                                    
                                Dataset                      Created          Modified  NVar    NObs                                
                                                                                                                                    
                                A1.DCID261221_UAT   22DEC26:15:47:47  22DEC26:15:47:47    33     141                                
                                A1.DCID261221_PROD  22DEC26:15:28:14  22DEC26:15:28:14    33     141                                
                                                                                                                                    
                                                                                                                                    
                                                         Variables Summary                                                          
                                                                                                                                    
                                         Number of Variables in Common: 33.                                                         
                                         Number of Variables with Differing Attributes: 6.                                          


                                                                                                                                    
                                                                                                                                    
                                       Listing of Common Variables with Differing Attributes                                        
                                                                                                                                    
                                            Variable   Dataset             Type  Length                                             
                                                                                                                                    
                                            TICKETNO   A1.DCID261221_UAT   Char       6                                             
                                                       A1.DCID261221_PROD  Char       7                                             
                                            CUSTNAME   A1.DCID261221_UAT   Char      24                                             
                                                       A1.DCID261221_PROD  Char      26                                             
                                            NEWIC      A1.DCID261221_UAT   Char      12                                             
                                                       A1.DCID261221_PROD  Char      20                                             
                                            SALESID    A1.DCID261221_UAT   Char       5                                             
                                                       A1.DCID261221_PROD  Char       8                                             
                                            DEALERID   A1.DCID261221_UAT   Char       7                                             
                                                       A1.DCID261221_PROD  Char       8                                             
                                            MANAGERID  A1.DCID261221_UAT   Char       7                                             
                                                       A1.DCID261221_PROD  Char       8                                             


                                                                                                                                    
                                                                                                                                    
                                                        Observation Summary                                                         
                                                                                                                                    
                                                   Observation      Base  Compare                                                   
                                                                                                                                    
                                                   First Obs           1        1                                                   
                                                   First Unequal       1        1                                                   
                                                   Last  Unequal     141      141                                                   
                                                   Last  Obs         141      141                                                   
                                                                                                                                    
                                 Number of Observations in Common: 141.                                                             
                                 Total Number of Observations Read from A1.DCID261221_UAT: 141.                                     
                                 Total Number of Observations Read from A1.DCID261221_PROD: 141.                                    
                                                                                                                                    
                                 Number of Observations with Some Compared Variables Unequal: 141.                                  
                                 Number of Observations with All Compared Variables Equal: 0.                                       


                                                       The COMPARE Procedure                                                        
                                      Comparison of A1.DCID261221_UAT with A1.DCID261221_PROD                                       
                                                           (Method=EXACT)                                                           
                                                                                                                                    
                                                     Values Comparison Summary                                                      
                                                                                                                                    
                                  Number of Variables Compared with All Observations Equal: 2.                                      
                                  Number of Variables Compared with Some Observations Unequal: 31.                                  
                                  Number of Variables with Missing Value Differences: 5.                                            
                                  Total Number of Values which Compare Unequal: 3472.                                               
                                  Maximum Difference: 6435478384.                                                                   
                                                                                                                                    
                                                                                                                                    
                                                   Variables with Unequal Values                                                    
                                                                                                                                    
                                       Variable     Type  Len1 Len2  Ndif   MaxDif  MissDif                                         
                                                                                                                                    
                                       TICKETNO     CHAR     6    7   141                 0                                         
                                       CUSTNAME     CHAR    24   26   141                 4                                         
                                       NEWIC        CHAR    12   20   141                 4                                         
                                       SALESID      CHAR     5    8   139                 4                                         
                                       CUSTCODE     NUM      8    8    68   78.000        0                                         
                                       INVCURRAC    NUM      8    8   141  6.435E9        0                                         
                                       ALTCURRAC    NUM      8    8   141  5.957E9        0                                         
                                       ACCINT       NUM      8    8   135    22875        0                                         
                                       ROLLOVER     CHAR     1    1    50                 0                                         
                                       CONVERTIND   CHAR     1    1    52                 0                                         
                                       DEALERID     CHAR     7    8    60                60                                         
                                       MANAGERID    CHAR     7    8    64                60                                         
                                       CUSTICKETNO  CHAR    13   13   141                 0                                         
                                       BRANCH       CHAR     3    3   139                 0                                         
                                       INVCURR      CHAR     3    3    73                 0                                         
                                       ALTCURR      CHAR     3    3   116                 0                                         
                                       INVAMT       NUM      8    8   121   1.82E7        0                                         
                                       ALTAMT       NUM      8    8   141  1952690        0                                         
                                       TENOR        NUM      8    8   122   28.000        0                                         
                                       STRIKERT     NUM      8    8   140      159        0                                         
                                       SPOTRT       NUM      8    8   141    4.735        0                                         
                                       DCIRT        NUM      8    8   138   10.400        0                                         
                                       MMRT         NUM      8    8    72    2.310        0                                         
                                       PREMREC      NUM      8    8   141    69373        0                                         
                                       PREMPAID     NUM      8    8   141    44443        0                                         
                                       NEWDEAL      CHAR     1    1    26                 0                                         
                                       TRADEDT      NUM      8    8   131   32.000        0                                         
                                       STARTDT      NUM      8    8   131   30.000        0                                         
                                       FIXINGDT     NUM      8    8   129   32.000        0                                         
                                       MATDT        NUM      8    8   130   32.000        0                                         
                                       STATUSIND    CHAR     2    2    26                 0                                         
                                                                                              



data WORK.IMPORT;
  infile datalines truncover;
  input
    INTN_SECUR_ID $ 1-15
    SYS_SRC_CD $ 16-19
    LOT_NUM $ 21-30
    PFOLIO_CD $ 31-34
    TRD_NUM $ 35-44
    TRANS_NUM $ 45-51  ;
datalines;
US0378331005   01   1000      P10 100001    2000001
US0378331005   01   1001      P10 100002    2000002
US0378331005   01   1002      P10 100003    2000003
US0378331005   01   1000      P10 100004    2000004
US0378331005   01   1001      P10 100005    2000005
US5949181045   01   1010      P11 100006    2000006
US5949181045   01   1011      P11 100007    2000007
US5949181045   01   1012      P11 100008    2000008
US5949181045   01   1010      P11 100009    2000009
US5949181045   01   1011      P11 100010    2000010
US88160R1014   01   1020      P12 100011    2000011
US88160R1014   01   1021      P12 100012    2000012
US88160R1014   01   1022      P12 100013    2000013
US88160R1014   01   1020      P12 100014    2000014
US88160R1014   01   1021      P12 100015    2000015
US0231351067   01   1030      P13 100016    2000016
US0231351067   01   1031      P13 100017    2000017
US0231351067   01   1032      P13 100018    2000018
US0231351067   01   1030      P13 100019    2000019
US0231351067   01   1031      P13 100020    2000020
;
 run;

PROC SQL;
	CREATE TABLE MISS_GRP AS 
		SELECT t1.INTN_SECUR_ID, 
			t1.SYS_SRC_CD, 
			t1.LOT_NUM, 
			t1.PFOLIO_CD, 
			t1.TRD_NUM, 
			t1.TRANS_NUM
		FROM WORK.IMPORT t1
			GROUP BY 
			t1.INTN_SECUR_ID, 
			t1.SYS_SRC_CD, 
			t1.LOT_NUM, 
			t1.PFOLIO_CD;
QUIT;

PROC SQL;
	CREATE TABLE MISS_GRP_SRT AS 
		SELECT * FROM MISS_GRP
			ORDER BY  INTN_SECUR_ID, SYS_SRC_CD, LOT_NUM, PFOLIO_CD;
RUN;

data fisrt_rec;
	set MISS_GRP_SRT;
	by INTN_SECUR_ID SYS_SRC_CD LOT_NUM PFOLIO_CD ;

	if first.INTN_SECUR_ID or first.sys_src_cd or first.lot_num or first.pfolio_cd  then
		output;
	else delete;
run;

PROC SQL;
 CREATE TABLE FIRST_FILE_SRT AS 
 SELECT * FROM fisrt_rec
 ORDER BY INTN_SECUR_ID, SYS_SRC_CD, LOT_NUM, PFOLIO_CD, TRD_NUM, TRANS_NUM;
 RUN;
/* ---------------------------- MISS 02 FILE -----------------------------------*/
PROC SQL;
CREATE TABLE REM_REC AS 
 SELECT * FROM MISS_GRP_SRT
 except
 SELECT * FROM FIRST_FILE_SRT;
 RUN;

PROC SQL;
 	CREATE TABLE MISS_GRP_SRT2 AS 
		SELECT * FROM REM_REC
			ORDER BY  INTN_SECUR_ID, SYS_SRC_CD, LOT_NUM, PFOLIO_CD;
RUN;

data sec_rec;
	set MISS_GRP_SRT2;
	by INTN_SECUR_ID SYS_SRC_CD LOT_NUM PFOLIO_CD ;

	if first.INTN_SECUR_ID or first.sys_src_cd or first.lot_num or first.pfolio_cd  then
		output;
	else delete;
run;

PROC SQL;
 CREATE TABLE SEC_FILE_SRT AS 
 SELECT * FROM sec_rec
 ORDER BY INTN_SECUR_ID, SYS_SRC_CD, LOT_NUM, PFOLIO_CD, TRD_NUM, TRANS_NUM;
 RUN;
/* ---------------------------- END OF MISS 02 FILE -----------------------------------*/


/* ---------------------------- MISS 03 FILE -----------------------------------*/
PROC SQL;
CREATE TABLE THIRD_FILE_REC AS 
 SELECT * FROM REM_REC
 except
 SELECT * FROM SEC_FILE_SRT;
 RUN;

PROC SQL;
 	CREATE TABLE MISS_GRP_SRT3 AS 
		SELECT * FROM THIRD_FILE_REC
			ORDER BY  INTN_SECUR_ID, SYS_SRC_CD, LOT_NUM, PFOLIO_CD;
RUN;

data THIRD_REC;
	set MISS_GRP_SRT3;
	by INTN_SECUR_ID SYS_SRC_CD LOT_NUM PFOLIO_CD ;

	if first.INTN_SECUR_ID or first.sys_src_cd or first.lot_num or first.pfolio_cd  then
		output;
	else delete;
run;

PROC SQL;
 CREATE TABLE THIRD_FILE_SRT AS 
 SELECT * FROM THIRD_REC
 ORDER BY INTN_SECUR_ID, SYS_SRC_CD, LOT_NUM, PFOLIO_CD, TRD_NUM, TRANS_NUM;
 RUN;
/* ---------------------------- END OF MISS 03 FILE -----------------------------------*/


 /* ---------------------------- MISS 04 FILE -----------------------------------*/
PROC SQL;
CREATE TABLE FRTH_FILE_REC AS 
 SELECT * FROM THIRD_FILE_REC
 except
 SELECT * FROM THIRD_FILE_SRT;
 RUN;

PROC SQL;
 	CREATE TABLE MISS_GRP_SRT4 AS 
		SELECT * FROM FRTH_FILE_REC
			ORDER BY  INTN_SECUR_ID, SYS_SRC_CD, LOT_NUM, PFOLIO_CD;
RUN;

data FRTH_REC;
	set MISS_GRP_SRT4;
	by INTN_SECUR_ID SYS_SRC_CD LOT_NUM PFOLIO_CD ;

	if first.INTN_SECUR_ID or first.sys_src_cd or first.lot_num or first.pfolio_cd  then
		output;
	else delete;
run;

PROC SQL;
 CREATE TABLE FRTH_FILE_SRT AS 
 SELECT * FROM FRTH_REC
 ORDER BY INTN_SECUR_ID, SYS_SRC_CD, LOT_NUM, PFOLIO_CD, TRD_NUM, TRANS_NUM;
 RUN;
/* ---------------------------- END OF MISS 04 FILE -----------------------------------*/



 /* ---------------------------- MISS 05 FILE -----------------------------------*/
PROC SQL;
CREATE TABLE FIFTH_FILE_REC AS 
 SELECT * FROM FRTH_FILE_REC
 except
 SELECT * FROM FRTH_FILE_SRT;
 RUN;

PROC SQL;
 	CREATE TABLE MISS_GRP_SRT5 AS 
		SELECT * FROM FIFTH_FILE_REC
			ORDER BY  INTN_SECUR_ID, SYS_SRC_CD, LOT_NUM, PFOLIO_CD;
RUN;

data FIFTH_REC;
	set MISS_GRP_SRT5;
	by INTN_SECUR_ID SYS_SRC_CD LOT_NUM PFOLIO_CD ;

	if first.INTN_SECUR_ID or first.sys_src_cd or first.lot_num or first.pfolio_cd  then
		output;
	else delete;
run;

PROC SQL;
 CREATE TABLE FIFTH_FILE_SRT AS 
 SELECT * FROM FIFTH_REC
 ORDER BY INTN_SECUR_ID, SYS_SRC_CD, LOT_NUM, PFOLIO_CD, TRD_NUM, TRANS_NUM;
 RUN;


/* ---------------------------- END OF MISS 05 FILE -----------------------------------*/
 
 /* ---------------------------- MISS 06 FILE -----------------------------------*/

/********************* Output Files *************************************/


data _null_;
   set FIRST_FILE_SRT Nobs=nobs;

      file First_Fl;
	  filename First_Fl '01MISS1.txt';

   put
          INTN_SECUR_ID 0 -15
          SYS_SRC_CD 16-18
          LOT_NUM 21-30
          PFOLIO_CD 31-34
          TRD_NUM 36-45
          TRANS_NUM 46-52  ;
run;



data _null_;
 set SEC_FILE_SRT ;
   file Sec_Fl;
   filename Sec_Fl '01MISS2.txt';
   put
          INTN_SECUR_ID 0 -15
          SYS_SRC_CD 16-18
          LOT_NUM 21-30
          PFOLIO_CD 31-34
          TRD_NUM 36-45
          TRANS_NUM 46-52  ;
run;




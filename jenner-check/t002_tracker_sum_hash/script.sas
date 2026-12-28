/* sum_noncard and sum_card as written in tracker_hash.sas, run on small mock basket data */
%macro sum_noncard(dsetin,class,dsetout);
	%local segnamelen;
	%let segnamelen=$20.;
	%if &class.=%str() %then %do;
		data &dsetout.(keep=segnum segment vis val qty);
			retain segnum 0 segment "ALL" vis val qty 0;
			set &dsetin.(rename=(val=v qty=q)) end=last;
			by bskid;
			val=sum(val,v);
			qty=sum(qty,q);
			if last.bskid then vis=sum(vis,1);
			if last then output;
		run;
	%end;
	%else %do;
		data _null_;
			call symput('hashclass','"'||tranwrd(strip("&class.")," ",'","')||'"');			
		run;
		data _null_;
			retain segnum 0 segment "ALL";
			if _n_=1 or rows=0 then do;
				declare hash kvis();
				kvis.definekey("bskid",&hashclass.);
				kvis.definedone();
				declare hash hresult(ordered:"ascending");
				hresult.definekey(&hashclass.);
				hresult.definedata(&hashclass.,"segnum","segment","vis","val","qty");
				hresult.definedone();
				if rows=0 then hresult.output(dataset:"&dsetout.");
			end;
			set &dsetin.(rename=(val=v qty=q)) end=last nobs=rows;
			by bskid;
			rc=hresult.find();
			val=sum(val,v);
			qty=sum(qty,q);
			if kvis.check()^=0 then do;
				rc=kvis.add();
				vis=sum(vis,1);
			end; 
			rc=hresult.replace();
			if last.bskid then kvis.clear();
			if last then hresult.output(dataset:"&dsetout.");
		run;
	%end;
%mend sum_noncard;


%macro sum_card(dsetin,class,nseg,dsetout);
	%local segnamelen;
	%let segnamelen=$20.;
	data _null_;
		call symput('hashclass','"'||tranwrd(strip("&class.")," ",'","')||'"');			
	run;
	%if &class.=%str() %then %do;
		data _null_;
			if _n_=1 or rows=0 then do;
				%do s=0 %to &nseg.;
					declare hash hresult&s.(ordered:"ascending");
					hresult&s..definekey("seg&s.");
					hresult&s..definedata("seg&s.","vis&s.","val&s.","qty&s.","hhd&s.");
					hresult&s..definedone();
					if rows=0 then hresult&s..output(dataset: "resultseg&s.");
				%end;				
			end;
			set &dsetin.(rename=(val=v qty=q)) end=last nobs=rows;
			by hhdid bskid;
			%do s=0 %to &nseg.; format vis&s. val&s. qty&s. hhd&s. best12.; %end;
			retain seg0 "ALL";
			%do s=0 %to &nseg.;
				rc=hresult&s..find();
				val&s.=sum(val&s.,v);
				qty&s.=sum(qty&s.,q);
			%end;
				if last.bskid then do;
					%do s=0 %to &nseg.;
						vis&s.=sum(vis&s.,1);
					%end;
				end;
				if last.hhdid then do;
					%do s=0 %to &nseg.;
						hhd&s.=sum(hhd&s.,1);
					%end;
				end;
			%do s=0 %to &nseg.;
				rc=hresult&s..replace();
			%end;

			if last then do;
				%do s=0 %to &nseg.;
					hresult&s..output(dataset: "resultseg&s.");
				%end;
			end;
		run;
	%end;
	%else %do;
		data _null_;
			if _n_=1 or rows=0 then do;
				declare hash kvis();
				kvis.definekey("bskid",&hashclass.);
				kvis.definedone();
				declare hash khhd();
				khhd.definekey("hhdid",&hashclass.);
				khhd.definedone();
				%do s=0 %to &nseg.;
					declare hash hresult&s.(ordered:"ascending");
					hresult&s..definekey(&hashclass.,"seg&s.");
					hresult&s..definedata(&hashclass.,"seg&s.","vis&s.","val&s.","qty&s.","hhd&s.");
					hresult&s..definedone();
					if rows=0 then hresult&s..output(dataset: "resultseg&s.");
				%end;	
			end;
			set &dsetin.(rename=(val=v qty=q)) end=last nobs=rows;
			by hhdid bskid;
			retain seg0 "ALL";
			%do s=0 %to &nseg.; format vis&s. val&s. qty&s. hhd&s. best12.; %end;
			%do s=0 %to &nseg.;
				rc=hresult&s..find();
				val&s.=sum(val&s.,v);
				qty&s.=sum(qty&s.,q);
			%end;
			if kvis.check()^=0 then do;
				rc=kvis.add();
				%do s=0 %to &nseg.;	vis&s.=sum(vis&s.,1); %end;
				if khhd.check()^=0 then do;
					rc=khhd.add();
					%do s=0 %to &nseg.;	hhd&s.=sum(hhd&s.,1); %end;
				end;
			end;
			%do s=0 %to &nseg.;
				rc=hresult&s..replace();
			%end;
			if last.bskid then kvis.clear();
			if last.hhdid then khhd.clear();
			if last then do;
				%do s=0 %to &nseg.;
					hresult&s..output(dataset: "resultseg&s.");
				%end;
			end;
		run;
	%end;
	data &dsetout.;
		attrib &class. segnum segment label="";
		format segnum 3. segment &segnamelen.;
		set %do s=0 %to &nseg.; resultseg&s.(in=in&s. rename=(vis&s.=vis val&s.=val qty&s.=qty hhd&s.=hhd)) %end;;
		by &class.;
		%do s=0 %to &nseg.; 
			if in&s. then do;
				segnum=&s.;
				segment=strip(seg&s.);
			end;
			drop seg&s.;
		%end;
	run;
	proc delete data=%do s=0 %to &nseg.; resultseg&s. %end;;
	run;
%mend sum_card;

data noncard_items;
	length bskid $8 prdep $2 prcat $3 prbrn $3;
	input bskid $ prdep $ prcat $ prbrn $ val qty;
	datalines;
b01 01 101 201 2.50 1
b01 02 102 201 1.20 2
b02 01 101 202 3.10 1
b03 02 103 203 0.90 3
b03 02 103 203 1.10 1
b04 01 104 201 4.00 2
;
run;
data card_items;
	length hhdid $6 bskid $8 prdep $2 prcat $3 prbrn $3 seg0 seg1 $20;
	input hhdid $ bskid $ prdep $ prcat $ prbrn $ val qty seg1 $;
	seg0="ALL";
	datalines;
h1 c01 01 101 201 2.50 1 young
h1 c01 02 102 201 1.20 2 young
h1 c02 01 101 202 3.10 1 young
h2 c03 02 103 203 0.90 3 old
h2 c04 01 101 201 1.10 1 old
h3 c05 01 104 201 4.00 2 old
h3 c05 02 102 201 2.00 1 old
;
run;
proc sort data=noncard_items; by bskid prdep prcat; run;
proc sort data=card_items; by hhdid bskid prdep prcat; run;

%sum_noncard(noncard_items,,noncard_all);
%sum_noncard(noncard_items,prdep prcat,noncard_by_dep_cat);
%sum_card(card_items,prdep prcat,1,card_by_dep_cat);

proc print data=noncard_all noobs; run;
proc print data=noncard_by_dep_cat noobs; run;
proc print data=card_by_dep_cat noobs; run;

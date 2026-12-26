# Input is two groups before followed by the same two groups after.
# Columns are the exact owner series listed in run.sh.
BEGIN { if (variant != "before" && variant != "after") exit 1 }
{
    if (NF != 8) bad = 1
    for (i=1;i<=8;i++)
        if ($i !~ /^[0-9]+$/ || $i > 300000000) bad = 1
}
NR<=2 {for(i=1;i<=8;i++) before[NR-1,i]=$i; next}
NR<=4 {
  g=NR-3
  for(i=1;i<=8;i++) { d[g,i]=$i-before[g,i]; if(d[g,i]<0) bad=1 }
}
END {
  if(NR!=4 || bad) exit 1
  for(g=0;g<2;g++) {
    if(d[g,2] || d[g,4] || d[g,5] || d[g,8] || d[g,6]!=4096*d[g,3]) bad=1
    setup_calls=g==0?6:3
    setup_items=g==0?51:15
    proved=g==0?612:180
    candidate_calls=g==0?72:36
    if(variant=="before" && (d[g,1]!=setup_calls || d[g,3]!=setup_items ||
       d[g,7]!=setup_items+proved)) bad=1
    if(variant=="after" && (d[g,1]!=setup_calls+candidate_calls ||
       d[g,3]!=setup_items+proved || d[g,7]!=setup_items)) bad=1
    printf("%sgroup=%d batch_calls=%.0f batch_hits=%.0f batch_bytes=%.0f stream_origins=%.0f stream_payload_bytes=%.0f",
      (g==0 ? "" : " | "),g,d[g,1],d[g,3],d[g,6],d[g,7],4096*d[g,7])
  }
  printf "\n"
  if(bad) exit 1
}

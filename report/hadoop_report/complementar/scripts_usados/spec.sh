cd ~/trabalho-ippd/hadoop; C=resultados/tempos_q2_3nos_sem_especulacao.csv; R=resultados/progresso_spec.txt
echo "framework,base,nos,maps_alvo,execucao,map_tasks,killed,tempo_job_s,tempo_total_s" > $C; echo "inicio $(date +%T)" > $R
for CFG in "3:-D mapreduce.input.fileinputformat.split.minsize=162000000" "4:-D mapreduce.input.fileinputformat.split.minsize=1"; do
  N=${CFG%%:*}; OPT=${CFG#*:}
  for i in 1 2 3; do
    hdfs dfs -rm -r -f /saida/spec >/dev/null 2>&1; L=logs/spec_${N}_$i.log
    T0=$(date +%s.%N)
    hadoop jar consultas-logs.jar -D mapreduce.map.speculative=false $OPT q2 /dados/logs/logs_10m.csv /saida/spec > $L 2>&1
    T1=$(date +%s.%N)
    J=$(grep -o 'tempo_job_s=[0-9.]*' $L | cut -d= -f2); M=$(grep -o 'Launched map tasks=[0-9]*' $L | cut -d= -f2); K=$(grep -o 'Killed map tasks=[0-9]*' $L | cut -d= -f2)
    echo "hadoop,logs_10m,3,$N,$i,$M,${K:-0},$J,$(awk "BEGIN{printf \"%.3f\", $T1-$T0}")" >> $C
    echo "$(date +%T) $N maps exec$i job=$J lancadas=$M mortas=${K:-0}" >> $R
  done
done
echo "FIM $(date +%T)" >> $R

cd ~/trabalho-ippd/hadoop; export LC_ALL=C; mkdir -p resultados logs
R=resultados/progresso_3nos.txt; echo "inicio $(date +%T)" > $R
for Q in 1 2 3; do
  hdfs dfs -rm -r -f /saida/3nos/q$Q >/dev/null 2>&1
  hadoop jar consultas-logs.jar q$Q /dados/logs/logs_exemplo.csv /saida/3nos/q$Q > logs/val3_q$Q.log 2>&1
  hdfs dfs -cat /saida/3nos/q$Q/part-r-* | sort > resultados/obtido3_q$Q.txt
  sed -n "/^## Q$Q /,/^\$/p" resultados_esperados.txt | grep -v -e '^#' -e '^$' | sort > resultados/esperado_q$Q.txt
  diff -q resultados/esperado_q$Q.txt resultados/obtido3_q$Q.txt >/dev/null && echo "VALIDACAO Q$Q: OK" >> $R || echo "VALIDACAO Q$Q: DIFERENTE" >> $R
done
mede() {
  CSV=$1; B=$2; N=$3; shift 3
  for i in 1 2 3; do
    hdfs dfs -rm -r -f /saida/med3 >/dev/null 2>&1
    T0=$(date +%s.%N)
    hadoop jar consultas-logs.jar "$@" q2 /dados/logs/$B.csv /saida/med3 > logs/m3_${B}_${N}_$i.log 2>&1
    T1=$(date +%s.%N)
    J=$(grep -o 'tempo_job_s=[0-9.]*' logs/m3_${B}_${N}_$i.log | cut -d= -f2)
    M=$(grep -o 'Launched map tasks=[0-9]*' logs/m3_${B}_${N}_$i.log | cut -d= -f2)
    echo "hadoop,$B,3,$N,$i,$M,$J,$(awk "BEGIN{printf \"%.3f\", $T1-$T0}")" >> $CSV
    echo "$(date +%T) $B $N exec$i job=$J" >> $R
  done
}
C1=resultados/tempos_q2_3nos_r1.csv; echo "framework,base,nos,config,execucao,map_tasks,tempo_job_s,tempo_total_s" > $C1
for B in logs_10k logs_1m logs_10m; do mede $C1 $B padrao; done
C2=resultados/tempos_q2_3nos_maps.csv; echo "framework,base,nos,maps_alvo,execucao,map_tasks,tempo_job_s,tempo_total_s" > $C2
mede $C2 logs_10m 1 -D mapreduce.input.fileinputformat.split.minsize=536870912
mede $C2 logs_10m 2 -D mapreduce.input.fileinputformat.split.minsize=268435456
mede $C2 logs_10m 3 -D mapreduce.input.fileinputformat.split.minsize=162000000
mede $C2 logs_10m 4 -D mapreduce.input.fileinputformat.split.minsize=1
mede $C2 logs_10m 8 -D mapreduce.input.fileinputformat.split.maxsize=67108864
echo "FIM $(date +%T)" >> $R

cd ~/trabalho-ippd/hadoop; export LC_ALL=C; mkdir -p resultados logs
NN=${NN:-10}; R=resultados/progresso_${NN}nos.txt; echo "inicio $(date +%T)" > $R
opt() { case $1 in 1) echo -D mapreduce.input.fileinputformat.split.minsize=536870912;; 2) echo -D mapreduce.input.fileinputformat.split.minsize=268435456;; 3) echo -D mapreduce.input.fileinputformat.split.minsize=162000000;; 4) echo -D mapreduce.input.fileinputformat.split.minsize=1;; 8) echo -D mapreduce.input.fileinputformat.split.maxsize=67108864;; 10) echo -D mapreduce.input.fileinputformat.split.maxsize=50000000;; esac; }
mede() {
  CSV=$1; B=$2; N=$3; shift 3
  for i in 1 2 3; do
    hdfs dfs -rm -r -f /saida/med >/dev/null 2>&1; L=logs/m${NN}_${B}_${N}_$i.log
    T0=$(date +%s.%N)
    hadoop jar consultas-logs.jar "$@" q2 /dados/logs/$B.csv /saida/med > $L 2>&1
    T1=$(date +%s.%N)
    J=$(grep -o 'tempo_job_s=[0-9.]*' $L | cut -d= -f2); M=$(grep -o 'Launched map tasks=[0-9]*' $L | cut -d= -f2); K=$(grep -o 'Killed map tasks=[0-9]*' $L | cut -d= -f2)
    echo "hadoop,$B,$NN,$N,$i,$M,${K:-0},$J,$(awk "BEGIN{printf \"%.3f\", $T1-$T0}")" >> $CSV
    echo "$(date +%T) $B $N exec$i job=$J lancadas=$M mortas=${K:-0}" >> $R
  done
}
CAB="framework,base,nos,config,execucao,map_tasks,killed,tempo_job_s,tempo_total_s"
if [ -z "$SO_MAPS" ]; then
  for Q in 1 2 3; do
    hdfs dfs -rm -r -f /saida/val/q$Q >/dev/null 2>&1
    hadoop jar consultas-logs.jar q$Q /dados/logs/logs_exemplo.csv /saida/val/q$Q > logs/val${NN}_q$Q.log 2>&1
    hdfs dfs -cat /saida/val/q$Q/part-r-* | sort > resultados/obtido${NN}_q$Q.txt
    sed -n "/^## Q$Q /,/^\$/p" resultados_esperados.txt | grep -v -e '^#' -e '^$' | sort > resultados/esperado_q$Q.txt
    diff -q resultados/esperado_q$Q.txt resultados/obtido${NN}_q$Q.txt >/dev/null && echo "VALIDACAO Q$Q: OK" >> $R || echo "VALIDACAO Q$Q: DIFERENTE" >> $R
  done
  C1=resultados/tempos_q2_${NN}nos_r1.csv; echo $CAB > $C1
  for B in logs_10k logs_1m logs_10m; do mede $C1 $B padrao; done
fi
C2=resultados/tempos_q2_${NN}nos_maps.csv; [ -f $C2 ] || echo $CAB > $C2
for N in ${MAPS:-1 2 4 8 10}; do mede $C2 logs_10m $N $(opt $N); done
echo "FIM $(date +%T)" >> $R

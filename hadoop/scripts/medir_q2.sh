#!/usr/bin/env bash
# Mede o tempo da Q2 no Hadoop, no mesmo formato e critério do
# experiments/benchmark_spark_q2.py: tempo de parede do comando inteiro
# (hadoop jar), medido de fora, uma linha por execução.
#
# Uso: [variáveis] hadoop/scripts/medir_q2.sh <entrada no HDFS> [rótulo do cluster]
#   ex.: hadoop/scripts/medir_q2.sh /user/aluno/logs/logs_10m.csv 10_nos
#        MAPS=8 hadoop/scripts/medir_q2.sh /user/aluno/logs/logs_10m.csv 10_nos
#
# Variáveis (todas opcionais):
#   RUNS=3              execuções medidas
#   AQUEC=1             execuções de aquecimento, descartadas (a 1ª após ligar o cluster é mais lenta)
#   MAPS=               número de tarefas map; vazio = padrão do Hadoop (1 por bloco de 128 MB)
#   REDUCERS=1          número de reducers (= coluna shuffle_partitions)
#   SEM_ESPECULACAO=0   1 = desliga a execução especulativa dos maps
#   SAIDA_BASE=/user/aluno/benchmark/hadoop
#   RESULTS=experiments/results/hadoop_benchmark.csv
#
# Grava:
#   $RESULTS                    formato do benchmark do Spark:
#                               framework,input,run,shuffle_partitions,executor_cores,num_executors,elapsed_seconds,output
#   ${RESULTS%.csv}_detalhado.csv  com o rótulo do cluster, tarefas map lançadas/mortas e o tempo interno do job
set -uo pipefail
H="$(cd "$(dirname "$0")/.." && pwd)"; REPO="$(cd "$H/.." && pwd)"
JAR="$H/build/consultas-logs.jar"
ENTRADA=${1:?Uso: medir_q2.sh <entrada no HDFS> [rótulo do cluster]}
ROTULO=${2:-}
RUNS=${RUNS:-3}; AQUEC=${AQUEC:-1}; REDUCERS=${REDUCERS:-1}
SAIDA_BASE=${SAIDA_BASE:-/user/aluno/benchmark/hadoop}
CSV=${RESULTS:-$REPO/experiments/results/hadoop_benchmark.csv}
DET="${CSV%.csv}_detalhado.csv"
LOGS="$(dirname "$CSV")/hadoop_logs"; mkdir -p "$LOGS"
INPUT="$ENTRADA"; case "$INPUT" in hdfs://*) ;; *) INPUT="hdfs://$INPUT" ;; esac

[ -f "$JAR" ] || "$H/scripts/compilar.sh"

OPTS=(-D "mapreduce.job.reduces=$REDUCERS")
if [ -n "${MAPS:-}" ]; then
  TAM=$(hdfs dfs -stat %b "$ENTRADA")
  SPLIT=$(( (TAM + MAPS - 1) / MAPS ))   # mesmo tamanho mínimo e máximo => MAPS partes
  OPTS+=(-D "mapreduce.input.fileinputformat.split.minsize=$SPLIT" -D "mapreduce.input.fileinputformat.split.maxsize=$SPLIT")
fi
[ "${SEM_ESPECULACAO:-0}" = 1 ] && OPTS+=(-D mapreduce.map.speculative=false)

[ -f "$CSV" ] || echo "framework,input,run,shuffle_partitions,executor_cores,num_executors,elapsed_seconds,output" > "$CSV"
[ -f "$DET" ] || echo "framework,input,run,cluster,maps_pedidos,map_tasks,killed,reducers,especulacao,tempo_job_s,elapsed_seconds" > "$DET"

TEMPOS=()
for i in $(seq $((1 - AQUEC)) "$RUNS"); do
  if [ "$i" -le 0 ]; then OUT="$SAIDA_BASE/aquecimento"; else OUT="$SAIDA_BASE/run_$i"; fi
  hdfs dfs -rm -r -f -skipTrash "$OUT" >/dev/null 2>&1 || true
  L="$LOGS/q2_$(basename "$ENTRADA" .csv)_${ROTULO:-cluster}_maps${MAPS:-padrao}_run$i.log"
  T0=$(date +%s.%N)
  hadoop jar "$JAR" "${OPTS[@]}" q2 "$ENTRADA" "$OUT" > "$L" 2>&1
  RC=$?
  T1=$(date +%s.%N)
  T=$(awk "BEGIN{printf \"%.4f\", $T1-$T0}")
  if [ $RC -ne 0 ]; then echo "ERRO na execução $i (código $RC): veja $L"; exit 1; fi
  if [ "$i" -le 0 ]; then echo "aquecimento (descartado): ${T} s"; continue; fi
  J=$(grep -o 'tempo_job_s=[0-9.]*' "$L" | cut -d= -f2)
  M=$(grep -o 'Launched map tasks=[0-9]*' "$L" | cut -d= -f2)
  K=$(grep -o 'Killed map tasks=[0-9]*' "$L" | cut -d= -f2)
  echo "Hadoop,$INPUT,$i,$REDUCERS,,,$T,$OUT" >> "$CSV"
  echo "Hadoop,$INPUT,$i,$ROTULO,${MAPS:-padrao},$M,${K:-0},$REDUCERS,$([ "${SEM_ESPECULACAO:-0}" = 1 ] && echo desligada || echo ligada),$J,$T" >> "$DET"
  TEMPOS+=("$T")
  echo "execução $i/$RUNS: ${T} s (job: ${J:-?} s, maps lançados: ${M:-?})"
done

printf '%s\n' "${TEMPOS[@]}" | sort -n | awk '{v[NR]=$1} END{m=(NR%2)?v[(NR+1)/2]:(v[NR/2]+v[NR/2+1])/2; printf "mediana: %.4f s (%d execuções)\n", m, NR}'
echo "resultados: $CSV"

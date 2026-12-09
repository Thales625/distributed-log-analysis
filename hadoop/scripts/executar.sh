#!/usr/bin/env bash
# Executa Q1, Q2 e Q3 sobre um arquivo do HDFS.
#
# Uso: hadoop/scripts/executar.sh [entrada no HDFS] [pasta de saída no HDFS]
#   padrão: /user/aluno/logs/logs_exemplo.csv -> /user/aluno/saida/hadoop/logs_exemplo/{q1,q2,q3}
# Opções do Hadoop podem ir em HADOOP_OPTS_JOB, ex.: HADOOP_OPTS_JOB="-D mapreduce.job.reduces=2"
set -euo pipefail
H="$(cd "$(dirname "$0")/.." && pwd)"
JAR="$H/build/consultas-logs.jar"
ENTRADA=${1:-/user/aluno/logs/logs_exemplo.csv}
SAIDA=${2:-/user/aluno/saida/hadoop/$(basename "$ENTRADA" .csv)}
LOGS="$H/build/logs"; mkdir -p "$LOGS"

[ -f "$JAR" ] || "$H/scripts/compilar.sh"

for Q in q1 q2 q3; do
  echo "================ $Q ================"
  hdfs dfs -rm -r -f -skipTrash "$SAIDA/$Q" >/dev/null 2>&1 || true
  # shellcheck disable=SC2086
  hadoop jar "$JAR" ${HADOOP_OPTS_JOB:-} "$Q" "$ENTRADA" "$SAIDA/$Q" > "$LOGS/$Q.log" 2>&1 || true
  grep -E "^\[Q|Running job" "$LOGS/$Q.log" || { echo "falhou: veja $LOGS/$Q.log"; exit 1; }
done
echo
echo "Saídas no HDFS: $SAIDA/{q1,q2,q3}   (logs completos em $LOGS)"

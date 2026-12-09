#!/usr/bin/env bash
# Compila as consultas e gera hadoop/build/consultas-logs.jar.
# Usa as bibliotecas do Hadoop instalado (hadoop classpath). Para compilar sem o
# comando hadoop disponível, defina HADOOP_CP com o classpath manualmente.
set -euo pipefail
H="$(cd "$(dirname "$0")/.." && pwd)"

rm -rf "$H/build" && mkdir -p "$H/build/classes"
javac -cp "${HADOOP_CP:-$(hadoop classpath)}" -d "$H/build/classes" "$H"/src/br/ippd/logs/*.java
jar cfe "$H/build/consultas-logs.jar" br.ippd.logs.Consultas -C "$H/build/classes" .
echo "OK: $H/build/consultas-logs.jar"

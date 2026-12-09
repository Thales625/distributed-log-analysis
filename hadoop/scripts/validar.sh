#!/usr/bin/env bash
# Compara as saídas de Q1, Q2 e Q3 no HDFS com hadoop/resultados_esperados.txt.
# As duas listas são ordenadas antes do diff, porque o enunciado permite ordem
# diferente em Q2 e Q3; o que precisa coincidir são os pares chave/valor.
#
# Uso: hadoop/scripts/validar.sh [pasta de saída no HDFS]
#   padrão: /user/aluno/saida/hadoop/logs_exemplo (a saída padrão do executar.sh)
set -uo pipefail
H="$(cd "$(dirname "$0")/.." && pwd)"
SAIDA=${1:-/user/aluno/saida/hadoop/logs_exemplo}
export LC_ALL=C
falhas=0

for Q in 1 2 3; do
  esperado=$(sed -n "/^## Q$Q /,/^\$/p" "$H/resultados_esperados.txt" | grep -v -e '^#' -e '^$' | sort)
  obtido=$(hdfs dfs -cat "$SAIDA/q$Q/part-r-*" 2>/dev/null | sort)
  if [ -n "$obtido" ] && [ "$esperado" = "$obtido" ]; then
    echo "Q$Q: OK ($(printf '%s\n' "$obtido" | wc -l) linhas iguais)"
  else
    echo "Q$Q: DIFERENTE"
    diff <(printf '%s\n' "$esperado") <(printf '%s\n' "$obtido")
    falhas=1
  fi
done
exit $falhas

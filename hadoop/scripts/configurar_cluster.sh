#!/usr/bin/env bash
# Prepara o HDFS e o YARN no cluster da disciplina. Rodar no master, uma vez por sessão.
#
# Uso: hadoop/scripts/configurar_cluster.sh [número de workers]
#   0 (padrão) -> 1 nó: o master armazena e processa (replicação 1)
#   N          -> master + worker-1..worker-N, todos armazenam e processam (replicação 3)
#
# O que faz (a imagem vem configurada para 4 máquinas, com o HDFS sem formatar):
#   1. reescreve o arquivo workers com as máquinas reais da sessão;
#   2. ajusta a replicação do HDFS;
#   3. com workers, grava IP e nome de todas as máquinas no /etc/hosts de cada uma
#      (sem isso, os workers não resolvem o nome "master" e não entram no cluster);
#   4. formata o HDFS e liga HDFS e YARN.
#
# ATENÇÃO: formata o HDFS, apagando o que houver nele. As bases precisam ser reenviadas depois.
set -euo pipefail

W=${1:-0}
CONF=$HADOOP_HOME/etc/hadoop
NOS="master"; for i in $(seq 1 "$W"); do NOS="$NOS worker-$i"; done
if [ "$W" -eq 0 ]; then REP=1; else REP=3; fi

printf '%s\n' $NOS | sudo tee "$CONF/workers" >/dev/null
sudo sed -i "s#<name>dfs.replication</name><value>[0-9]*</value>#<name>dfs.replication</name><value>$REP</value>#" "$CONF/hdfs-site.xml"
echo "workers: $(tr '\n' ' ' < "$CONF/workers")| replicação: $REP"

if [ "$W" -gt 0 ]; then
  SUF=$(hostname -f | cut -d. -f2-); H=""
  for h in $NOS; do
    ip=$(ssh -o StrictHostKeyChecking=no -o BatchMode=yes -o ConnectTimeout=15 "$h" 'hostname -i' 2>/dev/null | awk '{print $1}')
    [ -n "$ip" ] || { echo "ERRO: $h não respondeu (com muitos nós, espere 1 minuto e rode de novo)"; exit 1; }
    H="$H$ip $h.$SUF $h\n"
  done
  for h in $NOS; do
    printf "$H" | ssh -o BatchMode=yes "$h" '{ grep -v -E "[[:space:]](master|worker-[0-9]+)$" /etc/hosts; cat -; } > /tmp/hosts.novo && sudo cp /tmp/hosts.novo /etc/hosts'
  done
  echo "/etc/hosts atualizado em: $NOS"
fi

hdfs namenode -format -force -nonInteractive 2>&1 | grep -iE "successfully formatted|error" || true
start-dfs.sh
start-yarn.sh
echo "Aguardando o registro dos nós (60 s)..."
sleep 60
hdfs dfsadmin -report 2>/dev/null | grep "Live datanodes" || true
yarn node -list 2>/dev/null | grep "Total Nodes" || true

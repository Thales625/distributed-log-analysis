#!/usr/bin/env bash
# Configura o YARN com o recurso real de cada máquina: 1 vCore por nó.
#
# Por que: cada contêiner da plataforma tem cota de 1 núcleo (/sys/fs/cgroup/cpu.max =
# "100000 100000"), mas a imagem faz cada NodeManager anunciar 8 vCores, e o escalonador
# padrão considera só memória. O YARN então coloca várias tarefas no mesmo nó, que se
# revezam no único núcleo. Com esta configuração, cada nó roda um contêiner por vez.
#
# Uso: hadoop/scripts/yarn_1vcore.sh [número de workers]   (o mesmo número usado no configurar_cluster.sh)
set -euo pipefail
W=${1:-0}
NOS="master"; for i in $(seq 1 "$W"); do NOS="$NOS worker-$i"; done

stop-yarn.sh >/dev/null 2>&1 || true
sleep 5
for h in $NOS; do
  # os .pid antigos apontam para processos zumbis do contêiner; sem apagá-los o Hadoop
  # acha que o serviço ainda roda e se recusa a iniciar
  ssh -o BatchMode=yes "$h" 'rm -f /tmp/hadoop-*-nodemanager.pid /tmp/hadoop-*-resourcemanager.pid
    F=/opt/hadoop/etc/hadoop/yarn-site.xml
    grep -q resource.cpu-vcores $F || sudo sed -i "s#</configuration>#  <property><name>yarn.nodemanager.resource.cpu-vcores</name><value>1</value></property>\n</configuration>#" $F'
done
sudo sed -i 's/DefaultResourceCalculator/DominantResourceCalculator/' "$HADOOP_HOME/etc/hadoop/capacity-scheduler.xml"
start-yarn.sh
echo "Aguardando o registro dos nós (60 s)..."
sleep 60
yarn node -list -showDetails 2>/dev/null | grep -E "Total Nodes|Configured Resources" | sort | uniq -c

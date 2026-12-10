# Relatório: parte Hadoop MapReduce

Q1, Q2 e Q3 foram implementadas em Java com a API MapReduce, validadas contra `resultados_esperados.txt` em clusters de 1, 3 e 10 nós, e a Q2 foi medida nas bases de 10 mil, 1 milhão e 10 milhões de registros. Com 10 nós, a Q2 sobre 10 milhões levou 38,8 s, contra 95,6 s com 1 nó; nas bases pequenas, o tempo ficou preso em 32 a 37 s, dominado pelo custo fixo do YARN.

Todos os tempos deste relatório são `elapsed_seconds` (o comando `hadoop jar` inteiro), o mesmo critério do benchmark do Spark. Os dados estão em `dados/`, no formato do benchmark do Spark.

## 1. Metodologia

### 1.1 Ambiente

- Terminal Web da disciplina, imagem `gersoncavalheiro/spark-aula:3.5.0`: Hadoop 3.5.0, OpenJDK 17, Python 3.10.
- Clusters de **1, 3 e 10 nós** (sessões separadas) e um ponto de **4 nós** (YARN ativo em 4 das 10 máquinas da sessão de 10 nós; as outras 6 só armazenavam).
- **Cada contêiner tem cota de 1 núcleo** (`/sys/fs/cgroup/cpu.max = 100000 100000`), embora o `nproc` mostre 4 ou 8 e cada NodeManager anuncie 8 vCores ao YARN. Confirmado medindo o mesmo cálculo com 1, 2, 4 e 8 processos simultâneos: 0,56, 1,16, 2,90 e 8,75 s (`complementar/nucleos_efetivos_1no.txt`). **Cluster de N nós = N núcleos efetivos.**
- Preparação a cada sessão (`hadoop/scripts/configurar_cluster.sh`): arquivo `workers` com as máquinas reais, replicação 1 (1 nó) ou 3 (3 ou mais nós), nomes das máquinas no `/etc/hosts` de cada uma (sem isso, os workers não resolviam `master` e não entravam no cluster) e formatação do HDFS.

### 1.2 Implementação

7 classes Java (`hadoop/src/br/ippd/logs/`). Os Mappers emitem `("total", 1)` (Q1), `(ip, 1)` (Q2, como pede o enunciado) e `(status, 1)` (Q3). Um único `SomaReducer` serve de Combiner e de Reducer nas três consultas: a soma é associativa e comutativa, e os tipos de entrada e saída são iguais. O cabeçalho é reconhecido pelo conteúdo e ignorado; linhas malformadas são contadas e puladas. Detalhes e justificativas: `hadoop/README.md`, Seção 6.

### 1.3 Validação

`logs_exemplo.csv` gerado com `--registros 100 --semente 42 --ips 12` (MD5 `ba774924d784c42c0e6a9820768b9711`, idêntico ao fornecido). As saídas de Q1, Q2 e Q3 no HDFS foram ordenadas e comparadas com `diff` às seções de `resultados_esperados.txt` (`hadoop/scripts/validar.sh`).

### 1.4 Medição

- **Consulta:** Q2, nas bases geradas com os parâmetros padrão (semente 42, 500 IPs), no HDFS em `/dados/logs/`.
- **Repetições:** 3 execuções por configuração; o valor reportado é a **mediana**.
- **Critério de tempo (`elapsed_seconds`):** tempo de parede do comando `hadoop jar`, medido de fora. Inclui a inicialização do cliente e a submissão do job ao YARN (ApplicationMaster e contêineres), a leitura do HDFS, map, Combiner e reduce, a ordenação por IP (feita pelo shuffle), a escrita no HDFS e o encerramento. Não inclui a geração dos dados. É o mesmo critério de `experiments/benchmark_spark_q2.py`.
- **Configuração padrão:** 1 reducer (`shuffle_partitions = 1`), Combiner ligado, 1 tarefa map por bloco de 128 MB (1 tarefa nas bases de 10 mil e 1 milhão; 4 na de 10 milhões).
- **Paralelismo:** número de tarefas map variado de 1 a 10 na base de 10 milhões, ajustando o tamanho das partes da entrada (`split.minsize`/`split.maxsize`).
- As execuções longas rodaram com `nohup`, para não depender da conexão do terminal web. As medições não descartaram uma execução de aquecimento, exceto a repetição indicada na Seção 2.4 (ver Seção 3.6).

## 2. Resultados

### 2.1 Validação

Q1, Q2 e Q3 conferiram com `resultados_esperados.txt` nos três clusters (1, 3 e 10 nós): `Q1: OK`, `Q2: OK (12 linhas)`, `Q3: OK (5 linhas)`. Os contadores mostraram 100 registros válidos e 1 cabeçalho ignorado, e o HDFS registrou `_SUCCESS` e `part-r-00000` (`evidencias/01_*` e `evidencias/02_*`).

### 2.2 Q2 por volume de dados (tabela da Seção 5 do enunciado)

| Framework | Nós | Registros | Execução 1 (s) | Execução 2 (s) | Execução 3 (s) | **Mediana (s)** |
|---|---|---|---|---|---|---|
| Hadoop | 1 | 10 mil | 33,213 | 31,915 | 32,602 | **32,602** |
| Hadoop | 1 | 1 milhão | 35,197 | 35,901 | 35,885 | **35,885** |
| Hadoop | 1 | 10 milhões | 96,392 | 95,288 | 95,648 | **95,648** |
| Hadoop | 3 | 10 mil | 32,602 | 33,903 | 32,215 | **32,602** |
| Hadoop | 3 | 1 milhão | 37,913 | 35,668 | 35,599 | **35,668** |
| Hadoop | 3 | 10 milhões | 54,861 | 52,882 | 51,108 | **52,882** |
| Hadoop | 10 | 10 mil | 43,733 | 36,840 | 36,313 | **36,840** |
| Hadoop | 10 | 1 milhão | 38,056 | 37,518 | 36,461 | **37,518** |
| Hadoop | 10 | 10 milhões | 37,626 | 38,750 | 38,767 | **38,750** |

Dados: `dados/q2_volume/<cluster>/benchmark_<base>.csv`.

### 2.3 Paralelismo: número de tarefas map (Q2, 10 milhões)

Medianas em segundos; "—" = não medido.

| Tarefas map | 1 nó | 3 nós | 4 nós | 10 nós | 10 nós, YARN com 1 vCore |
|---|---|---|---|---|---|
| 1 | **51,6** | 52,1 | 55,5 | 56,3 | — |
| 2 | 63,8 | **42,7** | **44,3** | 45,5 | — |
| 3 | — | 51,5 | — | — | — |
| 4 (padrão) | 94,7 | 50,7 | 49,9 | **38,3** | 38,3 (aquecido) |
| 8 | — | 63,5 | — | 40,9 | **35,6** |
| 10 | — | — | — | 48,5 | 37,6 |

Dados: `dados/q2_paralelismo/<cluster>/benchmark_10m_<N>maps.csv`.

### 2.4 Variação entre execuções e correção do YARN

| Configuração (10 milhões) | Execuções (s) | Amplitude (s) |
|---|---|---|
| 3 nós, 3 maps | 54,824 / 40,110 / 51,535 | 14,7 |
| 3 nós, 8 maps | 63,497 / 94,828 / 58,916 | 35,9 |
| 10 nós, 8 maps | 36,478 / 40,869 / 41,261 | 4,8 |
| 10 nós, 10 maps | 55,003 / 48,454 / 42,907 | 12,1 |
| **10 nós, 8 maps, 1 vCore por nó** | 35,563 / 35,297 / 35,753 | **0,5** |
| **10 nós, 10 maps, 1 vCore por nó** | 37,057 / 37,810 / 37,560 | **0,8** |

Com 1 vCore por nó, os 4 maps deram 45,4 / 41,7 / 38,7 s na primeira rodada após religar o YARN e 37,2 / 38,7 / 38,3 s na repetição com o cluster aquecido (`10_nos_1vcore_aquecido`).

### 2.5 Execução especulativa e posicionamento das tarefas (3 nós)

- Com 3 ou mais maps, toda execução teve tarefas descartadas (`Killed map tasks` de 1 a 3), ou seja, cópias especulativas. Com 1 e 2 maps, nenhuma.
- Desligando a especulação (`3_nos_sem_especulacao`): as cópias sumiram e a mediana caiu de 51,5 para 49,5 s (3 maps) e de 50,7 para 44,9 s (4 maps), mas a amplitude continuou alta (3 maps: de 40,1 a 51,4 s).
- Contando os contêineres de cada job nos logs dos NodeManagers (`complementar/conteineres_por_no_3nos.txt`): as três execuções de 3 maps que deixaram um nó ocioso levaram de 51,4 a 54,8 s; as duas que usaram os 3 nós de forma equilibrada levaram cerca de 40 s. A pior execução de todas (8 maps, 94,8 s) pôs 13 contêineres em 2 nós e deixou o terceiro sem nenhum.

## 3. Discussão

### 3.1 Custo fixo

Todo job paga cerca de 32 a 37 s antes de processar qualquer coisa: cliente Hadoop (cerca de 3,5 s), ApplicationMaster e contêineres no YARN, uma JVM por tarefa. Por isso a base de 1 milhão leva só cerca de 3 s a mais que a de 10 mil, e 100 registros levam o mesmo que 10 mil. Com 10 nós, o custo fixo subiu (de 32,6 para 36,8 s em 10 mil), pois há mais máquinas para preparar, e a primeira execução da sessão chegou a 43,7 s.

### 3.2 Volume e escalabilidade (lei de Amdahl)

Na base de 10 milhões: **95,6 → 52,9 → 38,8 s** com 1 → 3 → 10 nós, ou 2,5× mais rápido com 10× mais núcleos. Descontado o custo fixo (o tempo da base de 10 mil), o processamento passou de cerca de 63 s com 1 nó para cerca de 20 s com 3 nós: 3,1× mais rápido com 3× mais núcleos. A parte paralelizável escalou com os núcleos; a parte fixa não, e é ela que limita o ganho total. Com 10 nós, a base de 10 milhões leva quase o mesmo que a de 10 mil (38,8 × 36,8 s): o processamento ficou escondido atrás do custo fixo.

### 3.3 Paralelismo configurado × recurso físico

Com 1 nó (1 núcleo), dividir o trabalho em mais tarefas piorou o tempo: 51,6 s com 1 map, 63,8 s com 2 e 94,7 s com 4 (o padrão do Hadoop). As tarefas não ganham CPU: revezam-se no único núcleo e pagam cada uma sua própria inicialização. Como só há 1 nó, este experimento avalia paralelismo local, e não escalabilidade entre máquinas; essa é avaliada pelos clusters de 3, 4 e 10 nós.

### 3.4 Contêineres além dos maps

Cada job ocupa também um contêiner com o ApplicationMaster e outro com o reducer, que começa cedo (quando 5% dos maps terminam) e fica esperando. Com 3 e 4 nós, o melhor foi 2 maps; com 4 maps, são 6 contêineres para 3 ou 4 núcleos. Com 10 nós, o melhor ficou entre 4 e 8 maps, e 10 maps (12 contêineres) piorou. O paralelismo útil observado foi de cerca de (núcleos − 2) tarefas map.

### 3.5 Empilhamento de tarefas pelo YARN

Como cada nó anuncia 8 vCores e o escalonador padrão considera só memória, o YARN coloca várias tarefas no mesmo nó e deixa outros ociosos. Uma tarefa atrasada atrasa o job inteiro e dispara a execução especulativa, que é sintoma, e não causa: desligá-la não removeu a variação (Seção 2.5). Anunciar o recurso real (`yarn.nodemanager.resource.cpu-vcores=1` com o `DominantResourceCalculator`) eliminou o empilhamento: 8 maps em 10 nós passaram de uma amplitude de 4,8 s para 0,5 s, com o melhor tempo de todos os experimentos (mediana de 35,6 s), e 10 maps caíram de 48,5 para 37,6 s.

### 3.6 Limitações e cuidados de método

- **Aquecimento:** a primeira execução após (re)iniciar o cluster foi sistematicamente mais lenta (até cerca de 7 s). As medições principais não descartaram uma execução de aquecimento; a mediana de 3 reduz, mas não elimina, esse efeito. O script `hadoop/scripts/medir_q2.sh` passou a descartar uma execução por padrão.
- **Localidade dos dados:** 1 map ficou mais lento com 10 nós (56,3 s) do que com 1 nó (51,6 s). A hipótese de leitura remota foi testada nos contadores (`Data-local` × `Rack-local`) e não se confirmou: a única execução com leitura remota não foi a mais lenta. A diferença ficou dentro da variação entre execuções e sessões.
- **Sessões diferentes:** 1, 3 e 10 nós foram medidos em sessões distintas, possivelmente em servidores físicos diferentes (o `nproc` mudou entre sessões); a cota de CPU foi a mesma em todas.
- **Ponto de 4 nós:** só 4 nós processavam, mas os dados estavam em 10 DataNodes (replicação 3).

### 3.7 Expressividade

Q1 a Q3 exigiram 7 classes Java (cerca de 250 linhas, sem comentários): um parser, três Mappers, o Reducer/Combiner e um driver que declara classes, tipos de chave e valor, número de reducers e separador. Cada fase do processamento é escrita e configurada à mão. Em troca, cada uma fica sob controle explícito (Combiner, particionamento, número de reducers), o que permitiu medir e explicar o efeito de cada decisão.

## 4. Conclusões

1. A implementação MapReduce de Q1, Q2 e Q3 está correta: confere com a referência em 1, 3 e 10 nós, e a distribuição não altera o resultado.
2. Em bases pequenas, o tempo é dominado pelo custo fixo de cerca de 32 a 37 s por job; o Hadoop só compensa quando o volume é grande.
3. Mais nós aceleram a base de 10 milhões (95,6 → 52,9 → 38,8 s), com retorno decrescente, como prevê a lei de Amdahl.
4. Paralelismo só ajuda quando há recurso físico para sustentá-lo: com 1 núcleo, mais tarefas pioram; e a configuração padrão da imagem (8 vCores por nó, para nós de 1 núcleo) faz o YARN empilhar tarefas.
5. Configurar o YARN com o recurso real removeu a variação e deu o melhor tempo medido (35,6 s com 8 maps em 10 nós).

Implementações das consultas Q1, Q2 e Q3 utilizando Java e Hadoop MapReduce.

| Consulta | Descrição | Exemplo de saída |
|---|---|---|
| Q1 | Quantidade total de acessos | `100` |
| Q2 | Quantidade de acessos por IP | `10.0.0.0,9` |
| Q3 | Quantidade de acessos por status HTTP | `200,74` |

Q4 e Q5 são opcionais no Hadoop (enunciado, Seção 3) e estão implementadas só no Spark.

Ambiente: Terminal Web da disciplina (imagem `gersoncavalheiro/spark-aula:3.5.0`), com Hadoop 3.5.0 e OpenJDK 17. Os comandos abaixo rodam no `master`, a partir da raiz do repositório.

## Estrutura

```
hadoop/
├── README.md
├── resultados_esperados.txt      referência do professor, usada na validação
├── src/br/ippd/logs/
│   ├── Consultas.java            driver: escolhe q1, q2 ou q3, configura e submete o job
│   ├── RegistroLog.java          lê e valida uma linha do CSV; reconhece o cabeçalho
│   ├── Contadores.java           contadores: registros válidos, cabeçalhos, linhas inválidas
│   ├── SomaReducer.java          soma os valores de uma chave (Combiner e Reducer)
│   ├── Q1Total.java              Mapper e Reducer da Q1
│   ├── Q2PorIp.java              Mapper da Q2
│   └── Q3PorStatus.java          Mapper da Q3
└── scripts/
    ├── configurar_cluster.sh     prepara HDFS e YARN (1 nó ou N nós)
    ├── compilar.sh               gera build/consultas-logs.jar
    ├── executar.sh               roda Q1, Q2 e Q3 sobre um arquivo do HDFS
    ├── validar.sh                compara as saídas com resultados_esperados.txt
    ├── medir_q2.sh               mede a Q2 no mesmo formato do benchmark do Spark
    └── yarn_1vcore.sh            configura o YARN com 1 vCore por nó (recurso real)
```

Os resultados das medições e a análise estão em `report/hadoop_report/`.

## 1. Preparar o cluster

A imagem vem com HDFS e YARN desligados, o NameNode sem formatar e o arquivo `workers` fixo em 4 máquinas. Com mais de 1 nó, os workers também não resolvem o nome `master`. A configuração e o HDFS não são preservados pelo "Salvar Progresso", então isto se repete a cada sessão.

```bash
hadoop/scripts/configurar_cluster.sh       # 1 nó (master armazena e processa; replicação 1)
hadoop/scripts/configurar_cluster.sh 9     # 10 nós: master + worker-1..worker-9 (replicação 3)
```

O script reescreve `workers`, ajusta a replicação, grava os nomes das máquinas no `/etc/hosts` de cada uma, formata o HDFS e liga HDFS e YARN. No fim, `Live datanodes` e `Total Nodes` devem mostrar o número de nós. Se a sessão oferecer um `./iniciar-cluster.sh` (como no README da raiz), ele pode ser usado no lugar.

Depois, enviar as bases ao HDFS como no README da raiz (`hdfs dfs -put data/*.csv /user/aluno/logs/`). A base de exemplo deve ser a do repositório, gerada com `--semente 42 --ips 12` (os parâmetros de `resultados_esperados.txt`).

## 2. Compilar

```bash
hadoop/scripts/compilar.sh
```

Equivale a:

```bash
javac -cp "$(hadoop classpath)" -d hadoop/build/classes hadoop/src/br/ippd/logs/*.java
jar cfe hadoop/build/consultas-logs.jar br.ippd.logs.Consultas -C hadoop/build/classes .
```

## 3. Executar

```bash
hadoop/scripts/executar.sh                                         # logs_exemplo.csv
hadoop/scripts/executar.sh /user/aluno/logs/logs_1m.csv             # outra base
```

Ou uma consulta isolada:

```bash
hadoop jar hadoop/build/consultas-logs.jar q2 /user/aluno/logs/logs_exemplo.csv /user/aluno/saida/hadoop/q2
hdfs dfs -cat /user/aluno/saida/hadoop/q2/part-r-00000
```

O diretório de saída não pode existir antes (comportamento padrão do Hadoop). Ao final, o driver imprime:

```
[Q2] status=SUCESSO tempo_job_s=28.801
[Q2] registros_validos=100 cabecalhos_ignorados=1 linhas_invalidas=0
[Q2] map_saida=100 combiner_entrada=100 combiner_saida=12 reduce_entrada=12
```

`Running job: job_<número>_<número>` no log confirma a execução no YARN (`job_local...` indicaria modo local).

Opções aceitas pelo driver (`-D`, antes do nome da consulta):

| Opção | Efeito |
|---|---|
| `mapreduce.job.reduces=N` | número de reducers em Q2/Q3 (Q1 usa sempre 1) |
| `consultas.combiner=false` | desliga o Combiner, para comparação |
| `mapreduce.input.fileinputformat.split.minsize` / `.maxsize` | tamanho das partes da entrada, ou seja, número de tarefas map |
| `mapreduce.map.speculative=false` | desliga a execução especulativa |

## 4. Validar

```bash
hadoop/scripts/validar.sh
```

```
Q1: OK (1 linhas iguais)
Q2: OK (12 linhas iguais)
Q3: OK (5 linhas iguais)
```

O script extrai cada seção de `resultados_esperados.txt`, ordena as duas listas (o enunciado permite ordem diferente em Q2 e Q3) e compara com `diff`, mostrando as linhas divergentes quando há diferença. Validado com 1, 3 e 10 nós.

## 5. Medir a Q2

```bash
hadoop/scripts/medir_q2.sh /user/aluno/logs/logs_10m.csv 10_nos           # configuração padrão
MAPS=8 hadoop/scripts/medir_q2.sh /user/aluno/logs/logs_10m.csv 10_nos    # 8 tarefas map
```

- **Critério de tempo, igual ao de `experiments/benchmark_spark_q2.py`:** o tempo de parede do comando inteiro (`hadoop jar`), medido de fora. Inclui a inicialização do cliente e a submissão do job ao YARN (ApplicationMaster e contêineres), a leitura do HDFS, map, Combiner e reduce, a ordenação por IP (feita pelo próprio shuffle), a escrita no HDFS e o encerramento. Não inclui a geração dos dados.
- **Formato de saída, igual ao do Spark** (`experiments/results/hadoop_benchmark.csv`): `framework,input,run,shuffle_partitions,executor_cores,num_executors,elapsed_seconds,output`. `shuffle_partitions` = número de reducers; `executor_cores` e `num_executors` ficam vazios (não existem no Hadoop).
- **Detalhes extras** em `hadoop_benchmark_detalhado.csv`: rótulo do cluster, tarefas map lançadas e descartadas, especulação e o tempo interno do job (`tempo_job_s`, sem a JVM do cliente).
- Por padrão faz 1 execução de aquecimento descartada e 3 medidas, e imprime a mediana. Variáveis: `RUNS`, `AQUEC`, `MAPS`, `REDUCERS`, `SEM_ESPECULACAO`, `SAIDA_BASE`, `RESULTS` (descritas no cabeçalho do script).
- `MAPS=N` divide a entrada em N partes iguais (mesmo `split.minsize` e `split.maxsize`). Sem `MAPS`, o Hadoop usa 1 tarefa por bloco de 128 MB: 4 na base de 10 milhões.

Para repetir o experimento com o YARN usando o recurso real de cada nó:

```bash
hadoop/scripts/yarn_1vcore.sh 9      # mesmo número de workers do configurar_cluster.sh
```

## 6. Como funciona

### Fluxo de um job

```
HDFS (CSV) → splits → Mapper (1 tarefa por split) → Combiner (na máquina do map)
           → shuffle e ordenação (agrupa por chave; o hash escolhe o reducer) → Reducer → HDFS (part-r-*)
```

### Mappers

| Consulta | Classe | Emite |
|---|---|---|
| Q1 | `Q1Total.TotalMapper` | `("total", 1)` por registro válido |
| Q2 | `Q2PorIp.IpMapper` | `(ip, 1)`, como exige o enunciado |
| Q3 | `Q3PorStatus.StatusMapper` | `(status, 1)`, com chave `IntWritable` |

- **Cabeçalho:** reconhecido pelo conteúdo (`timestamp,...`), e não pela linha 0, para funcionar com vários arquivos de entrada. É ignorado e contado em `CABECALHOS_IGNORADOS`.
- **Linhas malformadas** (campos ≠ 5, status ou bytes não numéricos) são descartadas e contadas em `LINHAS_INVALIDAS`, sem derrubar a tarefa.
- **Objetos de saída reaproveitados** entre chamadas a `map()`, para não criar um objeto por registro.
- **Q3 com chave `IntWritable`**, para o shuffle ordenar os status numericamente.

### Combiner

`SomaReducer` é usado como Combiner nas três consultas. É válido porque a soma é associativa e comutativa, os tipos de entrada e saída são iguais (`(K, LongWritable) → (K, LongWritable)`) e o resultado não depende de quantas vezes o Hadoop o executa (0, 1 ou mais). Cada tarefa map passa a enviar um par por chave distinta, e não um por registro:

| Execução | Saída dos Mappers | Entrada do Reducer |
|---|---|---|
| Q1, base de exemplo | 100 | 1 |
| Q2, base de exemplo | 100 | 12 |
| Q3, base de exemplo | 100 | 5 |
| Q2, 1 milhão, 2 maps | 1.000.000 | 1.000 |
| Q2, 1 milhão, Combiner desligado | 1.000.000 | 1.000.000 |

Na Q2 sobre 10 milhões, o shuffle inteiro teve 72 KB.

### Reducers

- **Q2 e Q3:** `SomaReducer` soma as contagens parciais. O `HashPartitioner` padrão manda todos os pares de uma chave ao mesmo reducer; com N reducers, a saída fica em N arquivos `part-r-0000X`.
- **Q1:** `Q1Total.TotalReducer` escreve `(NullWritable, total)`, então a saída é só o número (`100`). O driver fixa 1 reducer, já que há uma única chave.

### Formato da saída

O driver define `mapreduce.output.textoutputformat.separator=","` (o padrão seria TAB). Com 1 reducer, a Q2 já sai em ordem lexicográfica de IP (`10.0.0.10` antes de `10.0.0.2`), igual ao arquivo de referência, porque o shuffle ordena chaves `Text` byte a byte.

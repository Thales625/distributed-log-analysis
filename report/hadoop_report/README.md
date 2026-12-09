Relatório da parte Hadoop MapReduce: metodologia, resultados, discussão e conclusões (`relatorio_hadoop.md`), com os dados das medições no mesmo formato do benchmark do Spark, para montar os gráficos.

## Conteúdo

```
hadoop_report/
├── relatorio_hadoop.md          metodologia, resultados, discussão e conclusões
├── dados/                        tempos da Q2, no formato do benchmark do Spark
│   ├── resumo_medianas.csv       mediana, mínimo e máximo de cada arquivo abaixo
│   ├── q2_volume/                Q2 por volume de dados (configuração padrão)
│   │   ├── 1_no/                 benchmark_10k.csv, benchmark_1m.csv, benchmark_10m.csv
│   │   ├── 3_nos/
│   │   └── 10_nos/
│   └── q2_paralelismo/           Q2 na base de 10 milhões, variando o número de tarefas map
│       ├── 1_no/                 benchmark_10m_<N>maps.csv (N = 1, 2, 4)
│       ├── 3_nos/                N = 1, 2, 3, 4, 8
│       ├── 3_nos_sem_especulacao/   N = 3, 4, com a execução especulativa desligada
│       ├── 4_nos/                N = 1, 2, 4
│       ├── 10_nos/               N = 1, 2, 4, 8, 10
│       ├── 10_nos_1vcore/        N = 4, 8, 10, com o YARN configurado com 1 vCore por nó
│       └── 10_nos_1vcore_aquecido/  N = 4, repetição com o cluster já aquecido
├── evidencias/                   prints do cluster (execução, validação, HDFS)
└── complementar/                 dados originais e material de rastreabilidade (abaixo)
```

## Formato dos dados (`dados/`)

Igual ao `experiments/results/spark_benchmark.csv` gerado por `experiments/benchmark_spark_q2.py`, uma linha por execução:

```
framework,input,run,shuffle_partitions,executor_cores,num_executors,elapsed_seconds,output
Hadoop,hdfs:///dados/logs/logs_10k.csv,1,1,,,33.213,/saida/medicao/logs_10k
```

| Coluna | No Hadoop |
|---|---|
| `framework` | `Hadoop` |
| `input` | base usada (no HDFS, em `/dados/logs/`; as bases são as mesmas do Spark: mesmo gerador, semente 42, 500 IPs) |
| `run` | execução (1, 2, 3) |
| `shuffle_partitions` | número de reducers (as partições após o shuffle); sempre 1 |
| `executor_cores`, `num_executors` | vazios: não existem no Hadoop |
| `elapsed_seconds` | tempo do comando `hadoop jar` inteiro, medido de fora (mesmo critério do Spark) |
| `output` | pasta de saída no HDFS usada na medição |

O formato não tem coluna para o número de nós nem para o número de tarefas map: essa informação está no caminho do arquivo (`<cluster>/benchmark_<base>.csv` e `<cluster>/benchmark_10m_<N>maps.csv`).

`resumo_medianas.csv` traz, para cada arquivo, a mediana, o mínimo e o máximo de `elapsed_seconds` (colunas `experimento, cluster, base, config, execucoes, mediana_elapsed_seconds, min, max`).

## Complementar

- `tempos_q2_*.csv`: os CSVs originais das medições, com colunas que o formato do Spark não tem: tarefas map lançadas (`map_tasks`), tarefas descartadas pela execução especulativa (`killed`, quando medido) e o tempo interno do job (`tempo_job_s`, sem a JVM do cliente). Os nomes da coluna de configuração variam entre arquivos (`reducers`, `maps_alvo`, `config`), mas os valores são os mesmos dos arquivos de `dados/`.
- `conteineres_por_no_3nos.txt`: quantos contêineres cada job usou em cada máquina, no cluster de 3 nós (base da Seção 2.5 do relatório).
- `nucleos_efetivos_1no.txt`: o teste que mostrou 1 núcleo efetivo por contêiner.
- `scripts_usados/`: os scripts exatamente como rodaram no cluster (`exp3.sh`, `exp10.sh`, `spec.sh`), com os caminhos daquela sessão. Para novas medições, usar `hadoop/scripts/medir_q2.sh`, que já grava no formato de `dados/`.

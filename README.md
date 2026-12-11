# Análise Distribuída de Registros de Acesso

Projeto desenvolvido para a disciplina de Introdução ao Processamento Paralelo e Distribuído (IPPD), da Universidade Federal de Pelotas (UFPel).

O trabalho consiste na implementação e avaliação de consultas sobre registros de acesso sintéticos, utilizando **Apache Hadoop MapReduce** e **Apache Spark**, com o objetivo de comparar o desempenho dos frameworks em diferentes volumes de dados.

## Objetivos

- Implementar consultas distribuídas sobre arquivos CSV.
- Comparar a execução utilizando Hadoop MapReduce e Apache Spark.
- Avaliar o desempenho para diferentes volumes de registros.
- Investigar a influência do paralelismo no tempo de execução.

## Consultas implementadas

| Consulta | Descrição |
|---|---|
| Q1 | Contagem total de acessos |
| Q2 | Contagem de acessos por endereço IP |
| Q3 | Contagem de registros por status HTTP |
| Q4 | Soma de bytes transferidos por recurso |
| Q5 | Dez recursos mais acessados |

## Estrutura do projeto

| Diretório | Descrição |
|---|---|
| `generator/` | Scripts para geração dos registros sintéticos. |
| `data/` | Arquivos CSV utilizados nos experimentos. |
| `hadoop/` | Implementação das consultas utilizando Hadoop MapReduce. |
| `spark/` | Implementação das consultas utilizando Apache Spark. |
| `experiments/` | Scripts e resultados dos benchmarks. |
| `report/` | Relatório com a metodologia e os resultados experimentais. |

## Volumes de dados

Foram utilizados quatro conjuntos de dados:

- `logs_exemplo.csv`: 100 registros, utilizado para validação das consultas.
- `logs_10k.csv`: 10 mil registros.
- `logs_1m.csv`: 1 milhão de registros.
- `logs_10m.csv`: 10 milhões de registros.

Os arquivos de dados são gerados pelos scripts do diretório `generator/` e não são versionados no repositório.

## Ambiente experimental

Os experimentos foram executados no cluster disponibilizado pelo Laboratório de Processamento Paralelo da UFPel, utilizando:

- Apache Hadoop 3.5.0
- Apache Spark 3.5.6
- OpenJDK 17
- HDFS para armazenamento distribuído
- YARN para gerenciamento de recursos

## Execução

As instruções específicas para geração dos dados, execução das consultas e realização dos experimentos estão documentadas nos respectivos diretórios:

- [Geração dos dados](generator/README.md)
- [Implementação Hadoop](hadoop/README.md)
- [Implementação Spark](spark/README.md)
- [Experimentos e benchmarks](experiments/README.md)

## Resultados

Os resultados dos benchmarks, incluindo a comparação entre os frameworks e os experimentos adicionais de paralelismo, estão disponíveis no [relatório de experimentos](report/README.md).

## Autores

Thales Rodrigues & João Pedro Valente

Projeto desenvolvido em dupla na disciplina de Introdução ao Processamento Paralelo e Distribuído (IPPD) — UFPel.

## Preparação do ambiente experimental

Abaixo estão alguns dos principais comandos utilizados para inicializar o cluster, verificar os nós disponíveis e preparar os arquivos de entrada no HDFS.

```bash
./iniciar-cluster.sh 
ssh worker-1 hostname
ssh worker-2 hostname
ssh worker-3 hostname
jps
hdfs dfsadmin -report
yarn node -list

# CLONAR REPO & GERAR LOGS
git clone https://github.com/Thales625/distributed-log-analysis.git
cd distributed-log-analysis/
python3 generator/gerar_logs.py --registros 10000 --saida data/logs_10k.csv
python3 generator/gerar_logs.py --registros 1000000 --saida data/logs_1m.csv
python3 generator/gerar_logs.py --registros 10000000 --saida data/logs_10m.csv

# CRIAR DIRETORIO E ENVIAR DADOS PRO HDFS 
hdfs dfs -mkdir -p /user/aluno/logs
hdfs dfs -put data/logs_exemplo.csv /user/aluno/logs/
hdfs dfs -put data/logs_10k.csv /user/aluno/logs/
hdfs dfs -put data/logs_1m.csv /user/aluno/logs/
hdfs dfs -put data/logs_10m.csv /user/aluno/logs/
hdfs dfs -ls /user/aluno/logs/
```

# Relatório de Experimentos — Hadoop MapReduce e Apache Spark

Este documento apresenta os resultados dos experimentos realizados para comparar o desempenho do Hadoop MapReduce e do Apache Spark no processamento distribuído de registros de acesso. Também são avaliados os efeitos da variação do paralelismo configurado em cada framework.

## 1. Ambiente experimental

Os experimentos foram realizados utilizando o cluster disponibilizado pelo Laboratório de Processamento Paralelo da UFPel, com execução das aplicações por meio do YARN e armazenamento dos arquivos de entrada no HDFS.

As tecnologias utilizadas foram:

- **Apache Hadoop:** versão 3.5.0.
- **Apache Spark:** versão 3.5.6.
- **Java:** OpenJDK 17.
- **Sistema de arquivos:** Hadoop Distributed File System (HDFS).
- **Gerenciamento de recursos:** YARN.

Os dados foram gerados previamente por um script Python e disponibilizados no HDFS. O tempo de geração dos arquivos não foi incluído nas medições.

A consulta utilizada nos benchmarks foi a Q2, responsável por agrupar os registros pelo endereço IP e calcular a quantidade de acessos de cada endereço.

O tempo registrado corresponde ao tempo total de execução da aplicação, incluindo inicialização, leitura dos dados, processamento, ordenação, escrita dos resultados e encerramento. Dessa forma, os valores representam o custo total observado para executar cada consulta no ambiente utilizado.

Cada configuração foi executada três vezes, e a mediana dos tempos foi utilizada como medida de referência.

## 2. Comparação entre Hadoop e Spark

O primeiro experimento compara os tempos de execução dos dois frameworks para diferentes volumes de dados: 10 mil, 1 milhão e 10 milhões de registros.

No Spark, foram utilizadas 200 partições de shuffle (`spark.sql.shuffle.partitions`) e 200 como valor de paralelismo padrão (`spark.default.parallelism`). Não foram especificadas quantidades de executores ou núcleos, sendo utilizadas as configurações padrão do ambiente.

No Hadoop, foi utilizada a configuração de execução definida para o benchmark Q2, com um reducer. Os resultados apresentados correspondem às execuções registradas para cada volume.

| Framework | Registros | Execução 1 (s) | Execução 2 (s) | Execução 3 (s) | Mediana (s) |
|---|---:|---:|---:|---:|---:|
| Spark | 10 mil | 47,31 | 48,25 | 46,99 | **47,31** |
| Spark | 1 milhão | 49,82 | 50,82 | 51,48 | **50,82** |
| Spark | 10 milhões | 77,91 | 74,27 | 73,62 | **74,27** |
| Hadoop | 10 mil | 33,21 | 31,91 | 32,60 | **32,60** |
| Hadoop | 1 milhão | 35,19 | 35,90 | 35,88 | **35,88** |
| Hadoop | 10 milhões | 96,39 | 95,28 | 95,64 | **95,64** |

### Comparação Visual

![Comparação de desempenho entre Hadoop e Spark](plots/comparacao_frameworks.png)

### Observações

- Para os volumes de 10 mil e 1 milhão de registros, o Hadoop apresentou menores tempos medianos.
- Para 10 milhões de registros, o Spark apresentou menor tempo mediano.
- O aumento do volume de dados provocou crescimento do tempo de execução nos dois frameworks, embora com comportamentos distintos.

Uma diferença metodológica relevante é que o benchmark Hadoop realizou uma execução de aquecimento descartada antes das medições, enquanto o benchmark Spark não descartou uma execução inicial. Além disso, os frameworks possuem mecanismos distintos de particionamento e execução das operações distribuídas. Portanto, os resultados representam o desempenho observado nas configurações adotadas, não uma comparação perfeitamente controlada entre os frameworks.

## 3. Experimento adicional: paralelismo no Spark

Neste experimento, foi avaliada a influência da quantidade de executores no desempenho do Spark, utilizando o arquivo com 10 milhões de registros.

Foram configurados três cenários:

- **1 executor:** um núcleo por executor, totalizando um núcleo configurado.
- **2 executores:** um núcleo por executor, totalizando dois núcleos configurados.
- **4 executores:** um núcleo por executor, totalizando quatro núcleos configurados.

As demais configurações foram mantidas constantes, incluindo as 200 partições de shuffle. Cada cenário foi executado três vezes.

| Framework | Executores | Registros | Execução 1 (s) | Execução 2 (s) | Execução 3 (s) | Mediana (s) |
|---|---:|---:|---:|---:|---:|---:|
| Spark | 1 | 10 milhões | 98,40 | 96,09 | 101,68 | **98,40** |
| Spark | 2 | 10 milhões | 76,39 | 73,21 | 88,68 | **76,39** |
| Spark | 4 | 10 milhões | 77,55 | 79,34 | 77,56 | **77,56** |

### Observações

- A configuração com dois executores apresentou o menor tempo mediano.
- O aumento de um para dois executores reduziu o tempo mediano de aproximadamente 98,40 segundos para 76,39 segundos.
- A utilização de quatro executores não proporcionou ganho adicional em relação a dois executores.
- Esse comportamento pode estar relacionado aos custos de gerenciamento e comunicação entre tarefas, além dos recursos disponíveis no cluster.

## 4. Experimento adicional: DataNodes no Hadoop

Neste experimento, foi avaliado o comportamento do Hadoop utilizando diferentes quantidades de DataNodes disponíveis no HDFS. Foram utilizados os três volumes de dados, mantendo-se três execuções por configuração.

| Framework | DataNodes | Registros | Execução 1 (s) | Execução 2 (s) | Execução 3 (s) | Mediana (s) |
|---|---:|---:|---:|---:|---:|---:|
| Hadoop | 3 | 10 mil | 32,60 | 33,90 | 32,21 | **32,60** |
| Hadoop | 3 | 1 milhão | 37,91 | 35,66 | 35,59 | **35,66** |
| Hadoop | 3 | 10 milhões | 54,86 | 52,88 | 51,10 | **52,88** |
| Hadoop | 10 | 10 mil | 43,73 | 36,84 | 36,31 | **36,84** |
| Hadoop | 10 | 1 milhão | 38,05 | 37,51 | 36,46 | **37,51** |
| Hadoop | 10 | 10 milhões | 37,62 | 38,75 | 38,76 | **38,75** |

### Observações

- Para 10 mil registros, a configuração com três DataNodes apresentou menor tempo mediano.
- Para 1 milhão de registros, os tempos foram relativamente próximos entre as duas configurações.
- Para 10 milhões de registros, a configuração com dez DataNodes apresentou menor tempo mediano.
- O aumento da quantidade de DataNodes não proporcionou melhorias uniformes para todos os volumes.

A quantidade de DataNodes representa a quantidade de processos de armazenamento registrados no HDFS, não necessariamente a quantidade de máquinas físicas distintas. Da mesma forma, a quantidade de DataNodes não deve ser interpretada diretamente como a quantidade de nós de processamento disponíveis ao YARN.

Os resultados indicam que a configuração da infraestrutura pode influenciar o desempenho, especialmente para volumes maiores de dados. Entretanto, a distribuição dos dados, a quantidade de tarefas Map e os recursos efetivamente disponibilizados também podem afetar os tempos observados.

## 5. Considerações finais

Os experimentos demonstraram que o desempenho dos frameworks depende tanto do volume de dados quanto das configurações de execução e dos recursos disponíveis.

Na comparação principal, o Hadoop apresentou menores tempos para os volumes menores, enquanto o Spark obteve melhor resultado para 10 milhões de registros. No experimento de paralelismo do Spark, a configuração com dois executores apresentou o melhor desempenho entre os cenários avaliados. Já no Hadoop, o aumento da quantidade de DataNodes favoreceu principalmente o processamento do maior volume de dados.

Os resultados reforçam que não existe uma configuração necessariamente superior para todos os cenários. O desempenho depende das características da aplicação, da infraestrutura e dos parâmetros utilizados na execução.

Por fim, as conclusões devem ser restritas às condições experimentais avaliadas, não sendo possível generalizá-las para todos os ambientes ou cargas de trabalho dos frameworks.

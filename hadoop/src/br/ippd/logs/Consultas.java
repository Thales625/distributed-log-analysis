package br.ippd.logs;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Counters;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.TaskCounter;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Driver unico das consultas Q1, Q2 e Q3.
 *
 * Uso:
 *   hadoop jar consultas-logs.jar [opcoes -D] <q1|q2|q3> <entrada HDFS> <saida HDFS>
 *
 * Opcoes uteis (genericas do Hadoop, tratadas pelo ToolRunner):
 *   -D mapreduce.job.reduces=4                 numero de reducers (Q2/Q3)
 *   -D consultas.combiner=false                desliga o Combiner (para comparacao)
 *   -D mapreduce.input.fileinputformat.split.maxsize=33554432   splits menores => mais mappers
 *
 * A saida usa "," como separador chave/valor, igual a resultados_esperados.txt.
 * O diretorio de saida nao pode existir (comportamento padrao do Hadoop).
 */
public class Consultas extends Configured implements Tool {

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("Uso: hadoop jar consultas-logs.jar [-D ...] <q1|q2|q3> <entrada> <saida>");
            return 2;
        }
        String consulta = args[0].toLowerCase();
        Path entrada = new Path(args[1]);
        Path saida = new Path(args[2]);

        Configuration conf = getConf();
        conf.set("mapreduce.output.textoutputformat.separator", ",");
        boolean usarCombiner = conf.getBoolean("consultas.combiner", true);

        Job job = Job.getInstance(conf, "IPPD " + consulta.toUpperCase() + " - " + entrada.getName());
        job.setJarByClass(Consultas.class);
        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        job.setMapOutputValueClass(LongWritable.class);

        switch (consulta) {
            case "q1":
                job.setMapperClass(Q1Total.TotalMapper.class);
                if (usarCombiner) job.setCombinerClass(SomaReducerText.class);
                job.setReducerClass(Q1Total.TotalReducer.class);
                job.setMapOutputKeyClass(Text.class);
                job.setOutputKeyClass(NullWritable.class);
                job.setOutputValueClass(LongWritable.class);
                job.setNumReduceTasks(1); // uma unica chave => um unico reducer
                break;
            case "q2":
                job.setMapperClass(Q2PorIp.IpMapper.class);
                if (usarCombiner) job.setCombinerClass(SomaReducerText.class);
                job.setReducerClass(SomaReducerText.class);
                job.setMapOutputKeyClass(Text.class);
                job.setOutputKeyClass(Text.class);
                job.setOutputValueClass(LongWritable.class);
                break;
            case "q3":
                job.setMapperClass(Q3PorStatus.StatusMapper.class);
                if (usarCombiner) job.setCombinerClass(SomaReducerInt.class);
                job.setReducerClass(SomaReducerInt.class);
                job.setMapOutputKeyClass(IntWritable.class);
                job.setOutputKeyClass(IntWritable.class);
                job.setOutputValueClass(LongWritable.class);
                break;
            default:
                System.err.println("Consulta desconhecida: " + consulta + " (use q1, q2 ou q3)");
                return 2;
        }

        FileInputFormat.addInputPath(job, entrada);
        FileOutputFormat.setOutputPath(job, saida);

        System.out.printf("[%s] entrada=%s saida=%s reducers=%d combiner=%s%n",
                consulta.toUpperCase(), entrada, saida, job.getNumReduceTasks(), usarCombiner);

        long inicio = System.nanoTime();
        boolean ok = job.waitForCompletion(true);
        double segundos = (System.nanoTime() - inicio) / 1e9;

        // Tempo do job: submissao + map + shuffle + reduce + escrita no HDFS.
        // Nao inclui a inicializacao da JVM do cliente (medir com `time` no shell para isso).
        System.out.printf("[%s] status=%s tempo_job_s=%.3f%n",
                consulta.toUpperCase(), ok ? "SUCESSO" : "FALHA", segundos);
        if (ok) {
            Counters c = job.getCounters();
            System.out.printf("[%s] registros_validos=%d cabecalhos_ignorados=%d linhas_invalidas=%d%n",
                    consulta.toUpperCase(),
                    c.findCounter(Contadores.REGISTROS_VALIDOS).getValue(),
                    c.findCounter(Contadores.CABECALHOS_IGNORADOS).getValue(),
                    c.findCounter(Contadores.LINHAS_INVALIDAS).getValue());
            System.out.printf("[%s] map_saida=%d combiner_entrada=%d combiner_saida=%d reduce_entrada=%d%n",
                    consulta.toUpperCase(),
                    c.findCounter(TaskCounter.MAP_OUTPUT_RECORDS).getValue(),
                    c.findCounter(TaskCounter.COMBINE_INPUT_RECORDS).getValue(),
                    c.findCounter(TaskCounter.COMBINE_OUTPUT_RECORDS).getValue(),
                    c.findCounter(TaskCounter.REDUCE_INPUT_RECORDS).getValue());
        }
        return ok ? 0 : 1;
    }

    // Subclasses concretas: o Hadoop instancia Combiner/Reducer por reflexao a partir
    // de uma Class, entao o tipo generico precisa estar fixado em uma classe nomeada.
    public static class SomaReducerText extends SomaReducer<Text> {}
    public static class SomaReducerInt extends SomaReducer<IntWritable> {}

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new Consultas(), args));
    }
}

package br.ippd.logs;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Q1 - Quantidade total de acessos.
 *
 * Map:     linha valida          -> ("total", 1)
 * Combine: ("total", [1,1,...])  -> ("total", parcial)      [SomaReducer]
 * Reduce:  ("total", [parciais]) -> total                   (sem chave na saida)
 *
 * Todas as linhas geram a MESMA chave, portanto existe uma unica particao e o
 * job usa exatamente 1 reducer. O Combiner e essencial aqui: sem ele, o unico
 * reducer receberia um par por registro (10 milhoes de pares na maior base).
 */
public final class Q1Total {

    private Q1Total() {}

    public static class TotalMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        private static final Text CHAVE = new Text("total");
        private static final LongWritable UM = new LongWritable(1);

        @Override
        protected void map(LongWritable offset, Text linha, Context ctx)
                throws IOException, InterruptedException {
            String s = linha.toString();
            if (RegistroLog.ehCabecalho(s)) {
                ctx.getCounter(Contadores.CABECALHOS_IGNORADOS).increment(1);
                return;
            }
            if (RegistroLog.ler(s) == null) {
                if (!s.trim().isEmpty()) ctx.getCounter(Contadores.LINHAS_INVALIDAS).increment(1);
                return;
            }
            ctx.getCounter(Contadores.REGISTROS_VALIDOS).increment(1);
            ctx.write(CHAVE, UM);
        }
    }

    /** Escreve apenas o numero (ex.: "100"), no mesmo formato de resultados_esperados.txt. */
    public static class TotalReducer extends Reducer<Text, LongWritable, NullWritable, LongWritable> {
        private final LongWritable total = new LongWritable();

        @Override
        protected void reduce(Text chave, Iterable<LongWritable> valores, Context ctx)
                throws IOException, InterruptedException {
            long soma = 0;
            for (LongWritable v : valores) soma += v.get();
            total.set(soma);
            ctx.write(NullWritable.get(), total);
        }
    }
}

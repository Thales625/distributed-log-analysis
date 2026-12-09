package br.ippd.logs;

import java.io.IOException;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Q3 - Quantidade de acessos por status HTTP.
 *
 * Map:     linha valida          -> (status, 1)
 * Combine: (status, [1,1,...])   -> (status, parcial)     [SomaReducer]
 * Reduce:  (status, [parciais])  -> (status, total)       [SomaReducer]
 *
 * A chave e IntWritable (e nao Text) para que a ordenacao do shuffle seja
 * numerica. Como ha apenas 5 codigos distintos, o Combiner reduz a saida de
 * cada mapper para no maximo 5 pares, independentemente do tamanho da base.
 */
public final class Q3PorStatus {

    private Q3PorStatus() {}

    public static class StatusMapper extends Mapper<LongWritable, Text, IntWritable, LongWritable> {
        private static final LongWritable UM = new LongWritable(1);
        private final IntWritable status = new IntWritable();

        @Override
        protected void map(LongWritable offset, Text linha, Context ctx)
                throws IOException, InterruptedException {
            String s = linha.toString();
            if (RegistroLog.ehCabecalho(s)) {
                ctx.getCounter(Contadores.CABECALHOS_IGNORADOS).increment(1);
                return;
            }
            RegistroLog r = RegistroLog.ler(s);
            if (r == null) {
                if (!s.trim().isEmpty()) ctx.getCounter(Contadores.LINHAS_INVALIDAS).increment(1);
                return;
            }
            ctx.getCounter(Contadores.REGISTROS_VALIDOS).increment(1);
            status.set(r.status);
            ctx.write(status, UM);
        }
    }
}

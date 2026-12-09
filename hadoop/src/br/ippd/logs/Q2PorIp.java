package br.ippd.logs;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Q2 - Quantidade de acessos por IP.
 *
 * Map:     linha valida       -> (ip, 1)                  [exigido pelo enunciado]
 * Combine: (ip, [1,1,...])    -> (ip, parcial)            [SomaReducer]
 * Reduce:  (ip, [parciais])   -> (ip, total)              [SomaReducer]
 *
 * O particionador padrao (HashPartitioner) envia todos os pares de um mesmo IP
 * para o mesmo reducer, entao cada reducer produz totais completos para o seu
 * subconjunto de IPs. Com N reducers, a saida fica dividida em N arquivos
 * part-r-0000X, cada um ordenado por chave.
 */
public final class Q2PorIp {

    private Q2PorIp() {}

    public static class IpMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        private static final LongWritable UM = new LongWritable(1);
        // Objeto reaproveitado: evita criar um Text novo por registro.
        private final Text ip = new Text();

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
            ip.set(r.ip);
            ctx.write(ip, UM);
        }
    }
}

package br.ippd.logs;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Reducer generico que soma todas as contagens de uma mesma chave.
 *
 * E usado em DOIS papeis:
 *  - Combiner: roda no lado do map, sobre a saida local de cada tarefa,
 *    transformando milhares de pares (ip, 1) em poucos pares (ip, parcial).
 *    Isso reduz o volume enviado pela rede no shuffle.
 *  - Reducer: recebe as somas parciais de todos os mappers e produz o total.
 *
 * Pode ser Combiner porque a soma e associativa e comutativa, e porque os tipos
 * de entrada e saida sao iguais (K, LongWritable) -> (K, LongWritable).
 * O Hadoop pode executar o Combiner zero, uma ou varias vezes; o resultado
 * final da soma nao muda em nenhum desses casos.
 *
 * @param <K> tipo da chave (Text para IP/recurso, IntWritable para status)
 */
public class SomaReducer<K> extends Reducer<K, LongWritable, K, LongWritable> {

    private final LongWritable total = new LongWritable();

    @Override
    protected void reduce(K chave, Iterable<LongWritable> valores, Context ctx)
            throws IOException, InterruptedException {
        long soma = 0;
        for (LongWritable v : valores) {
            soma += v.get();
        }
        total.set(soma);
        ctx.write(chave, total);
    }
}

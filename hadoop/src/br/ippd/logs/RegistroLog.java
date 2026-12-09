package br.ippd.logs;

/**
 * Interpreta uma linha do CSV de logs:
 *
 *     timestamp,ip,recurso,status,bytes
 *     2026-10-01T10:00:01,10.0.0.5,/index.html,200,2048
 *
 * Os campos nao contem virgulas, entao um split simples e suficiente.
 * O metodo ler() devolve null para o cabecalho e para linhas invalidas;
 * quem chama decide o que fazer (os Mappers apenas contam e ignoram).
 */
public final class RegistroLog {

    public static final String CABECALHO = "timestamp";

    public final String timestamp;
    public final String ip;
    public final String recurso;
    public final int status;
    public final long bytes;

    private RegistroLog(String timestamp, String ip, String recurso, int status, long bytes) {
        this.timestamp = timestamp;
        this.ip = ip;
        this.recurso = recurso;
        this.status = status;
        this.bytes = bytes;
    }

    /** true se a linha e o cabecalho do CSV (primeiro campo == "timestamp"). */
    public static boolean ehCabecalho(String linha) {
        return linha.startsWith(CABECALHO + ",");
    }

    /** Converte a linha em registro; devolve null se for vazia, cabecalho ou malformada. */
    public static RegistroLog ler(String linha) {
        if (linha == null) return null;
        linha = linha.trim();
        if (linha.isEmpty() || ehCabecalho(linha)) return null;

        String[] c = linha.split(",", -1);
        if (c.length != 5) return null;

        String ip = c[1].trim();
        String recurso = c[2].trim();
        if (ip.isEmpty() || recurso.isEmpty()) return null;

        try {
            int status = Integer.parseInt(c[3].trim());
            long bytes = Long.parseLong(c[4].trim());
            return new RegistroLog(c[0].trim(), ip, recurso, status, bytes);
        } catch (NumberFormatException e) {
            return null;
        }
    }
}

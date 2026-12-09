package br.ippd.logs;

/**
 * Contadores do Hadoop exibidos ao final de cada job (secao "br.ippd.logs.Contadores").
 * Servem para conferir que o cabecalho foi ignorado e que nenhuma linha foi descartada.
 */
public enum Contadores {
    REGISTROS_VALIDOS,
    CABECALHOS_IGNORADOS,
    LINHAS_INVALIDAS
}

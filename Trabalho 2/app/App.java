package app;

import CausalMulticast.CausalMulticast;
import CausalMulticast.ICausalMulticast;

/**
 * Aplicação de exemplo que usa o middleware {@link CausalMulticast} (plano §5.12).
 * Não faz parte do pacote middleware — serve apenas para desenvolvimento e
 * demonstração.
 *
 * <p>Execução (cada instância em um terminal):</p>
 * <pre>
 *   java -cp out app.App                 # usa grupo 230.0.0.1:4446
 *   java -cp out app.App 230.0.0.1 4446  # grupo explícito
 * </pre>
 *
 * <p>A interação é feita pelo menu do middleware (comandos {@code send},
 * {@code flush}, {@code state}, {@code help}, {@code quit}).</p>
 */
public class App implements ICausalMulticast {

    /** IP do grupo multicast de descoberta padrão. */
    private static final String DEFAULT_IP = "230.0.0.1";

    /** Porta do grupo multicast de descoberta padrão. */
    private static final int DEFAULT_PORT = 4446;

    /**
     * Callback de entrega: o middleware chama este método com cada mensagem já
     * ordenada causalmente.
     *
     * @param msg conteúdo entregue
     */
    @Override
    public void deliver(String msg) {
        System.out.println("<<< ENTREGUE: " + msg);
    }

    /**
     * Ponto de entrada: cria o middleware e entra no menu de teclado.
     *
     * @param args opcionalmente {@code <ipGrupo> <portaGrupo>}
     */
    public static void main(String[] args) {
        String ip = args.length > 0 ? args[0] : DEFAULT_IP;
        int port = args.length > 1 ? Integer.parseInt(args[1]) : DEFAULT_PORT;

        App app = new App();
        CausalMulticast middleware = new CausalMulticast(ip, port, app);

        // dá um instante para a descoberta inicial encontrar os demais membros
        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        middleware.runConsole(); // bloqueia na thread principal até 'quit'
    }
}

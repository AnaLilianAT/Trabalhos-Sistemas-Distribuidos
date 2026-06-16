package elc1018.grpc.chat.server;

import io.grpc.Server;
import io.grpc.ServerBuilder;

import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

/**
 * Ponto de entrada do servidor de chat.
 *
 * Uso:
 *   java elc1018.grpc.chat.server.ServerMain [porta]
 *
 * Porta default: 50051.
 */
public class ServerMain {

    private static final Logger LOG = Logger.getLogger(ServerMain.class.getName());
    private static final int DEFAULT_PORT = 50051;

    public static void main(String[] args) throws Exception {
        int port = DEFAULT_PORT;
        if (args.length >= 1) {
            try {
                port = Integer.parseInt(args[0]);
            } catch (NumberFormatException e) {
                LOG.warning("Porta invalida em args, usando default " + DEFAULT_PORT);
            }
        }

        Server server = ServerBuilder.forPort(port)
                .addService(new ChatServiceImpl())
                .build()
                .start();

        LOG.info("ChatServer iniciado na porta " + port);

        // Shutdown gracioso ao receber SIGINT/SIGTERM
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOG.info("Encerrando servidor...");
            server.shutdown();
            try {
                if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
                    server.shutdownNow();
                }
            } catch (InterruptedException e) {
                server.shutdownNow();
                Thread.currentThread().interrupt();
            }
            LOG.info("Servidor encerrado.");
        }));

        server.awaitTermination();
    }
}

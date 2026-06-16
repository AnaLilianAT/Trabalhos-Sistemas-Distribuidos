package elc1018.grpc.chat.client;

import com.google.protobuf.util.Timestamps;
import elc1018.grpc.chat.protos.Ack;
import elc1018.grpc.chat.protos.ChatMessage;
import elc1018.grpc.chat.protos.ChatServiceGrpc;
import elc1018.grpc.chat.protos.RegisterResponse;
import elc1018.grpc.chat.protos.User;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Iterator;
import java.util.Scanner;
import java.util.concurrent.TimeUnit;

/**
 * Cliente de chat.
 *
 * Uso:
 *   java elc1018.grpc.chat.client.ClientMain [host] [porta] [username]
 *
 * Defaults: host=localhost, porta=50051, username=lido do stdin.
 *
 * Comandos no chat:
 *   /quit  -> sai do chat
 */
public class ClientMain {

    private static final DateTimeFormatter TIME_FMT =
            DateTimeFormatter.ofPattern("HH:mm:ss").withZone(ZoneId.systemDefault());

    public static void main(String[] args) throws Exception {
        String host = "localhost";
        int port = 50051;
        String username = null;

        if (args.length >= 1) host = args[0];
        if (args.length >= 2) port = Integer.parseInt(args[1]);
        if (args.length >= 3) username = args[2];

        Scanner stdin = new Scanner(System.in);
        if (username == null) {
            System.out.print("Digite seu nome de usuario: ");
            username = stdin.nextLine().trim();
        }
        if (username.isEmpty()) {
            System.err.println("Nome de usuario invalido.");
            System.exit(1);
        }

        // 1) Cria canal gRPC
        ManagedChannel channel = ManagedChannelBuilder
                .forAddress(host, port)
                .usePlaintext()
                .build();

        ChatServiceGrpc.ChatServiceBlockingStub blocking =
                ChatServiceGrpc.newBlockingStub(channel);

        // 2) Register (RFA01)
        RegisterResponse rr;
        try {
            rr = blocking.register(User.newBuilder().setUsername(username).build());
        } catch (StatusRuntimeException e) {
            System.err.println("Erro ao conectar/registrar: " + e.getStatus());
            channel.shutdownNow();
            return;
        }
        if (!rr.getSuccess()) {
            System.err.println("Registro falhou. Nome '" + username + "' ja esta em uso.");
            channel.shutdownNow();
            return;
        }
        System.out.println("Registrado como '" + username + "'. Digite mensagens (ou /quit para sair).");
        System.out.println("------------------------------------------------------------");

        // 3) Thread receptora: mantem stream ReceiveMessages aberto (RFA05)
        final String me = username;
        Thread receiver = new Thread(() -> {
            try {
                Iterator<ChatMessage> it = blocking.receiveMessages(
                        User.newBuilder().setUsername(me).build());
                while (it.hasNext()) {
                    ChatMessage m = it.next();
                    printMessage(m, me);
                }
            } catch (StatusRuntimeException e) {
                Status.Code code = e.getStatus().getCode();
                if (code != Status.Code.CANCELLED && code != Status.Code.UNAVAILABLE) {
                    System.err.println("\nStream encerrado: " + e.getStatus());
                }
            }
        }, "chat-receiver");
        receiver.setDaemon(true);
        receiver.start();

        // 4) Loop de envio (thread principal le stdin)
        try {
            while (stdin.hasNextLine()) {
                String line = stdin.nextLine();
                if (line == null) break;
                if (line.equals("/quit")) break;
                if (line.isBlank()) continue;

                ChatMessage msg = ChatMessage.newBuilder()
                        .setFrom(username)
                        .setContent(line)
                        .setTimestamp(Timestamps.fromMillis(System.currentTimeMillis()))
                        .build();
                try {
                    Ack ack = blocking.sendMessage(msg);
                    if (!ack.getSuccess()) {
                        System.err.println("[Servidor] Mensagem nao foi aceita.");
                    }
                } catch (StatusRuntimeException e) {
                    System.err.println("Erro ao enviar: " + e.getStatus());
                    break;
                }
            }
        } finally {
            System.out.println("Saindo...");
            channel.shutdown();
            try {
                channel.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /** Formata e imprime uma mensagem recebida do servidor. */
    private static void printMessage(ChatMessage m, String me) {
        Instant inst = Instant.ofEpochSecond(
                m.getTimestamp().getSeconds(),
                m.getTimestamp().getNanos());
        String t = TIME_FMT.format(inst);
        String from = m.getFrom();
        String content = m.getContent();

        if ("SERVER".equals(from)) {
            System.out.printf("[%s] *** %s ***%n", t, content);
        } else if (from.equals(me)) {
            System.out.printf("[%s] (eu) %s%n", t, content);
        } else {
            System.out.printf("[%s] %s: %s%n", t, from, content);
        }
    }
}

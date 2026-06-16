package elc1018.grpc.chat.server;

import com.google.protobuf.Timestamp;
import com.google.protobuf.util.Timestamps;
import elc1018.grpc.chat.protos.Ack;
import elc1018.grpc.chat.protos.ChatMessage;
import elc1018.grpc.chat.protos.ChatServiceGrpc;
import elc1018.grpc.chat.protos.RegisterResponse;
import elc1018.grpc.chat.protos.User;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Logger;

/**
 * Implementacao do servico ChatService.
 *
 * Estado mantido em memoria:
 *  - registered: nomes ja reservados via Register (RFA01)
 *  - streams:    StreamObserver de cada usuario com ReceiveMessages aberto (RFA05)
 *
 * Garantias:
 *  - RFA01: nomes duplicados sao rejeitados.
 *  - RFA02: existe uma unica sala (mantida implicitamente neste servico).
 *  - RFA03: SendMessage faz broadcast para todos os streams ativos.
 *  - RFA04: timestamp e preenchido pelo servidor caso o cliente nao envie.
 *  - RFA06: broadcast e sincronizado, preservando ordem por remetente.
 *  - RFA07: notificacoes de entrada e saida sao enviadas como ChatMessage
 *           com from = "SERVER".
 */
public class ChatServiceImpl extends ChatServiceGrpc.ChatServiceImplBase {

    private static final Logger LOG = Logger.getLogger(ChatServiceImpl.class.getName());
    private static final String SERVER_USER = "SERVER";

    /** Nomes reservados (apos Register bem sucedido). */
    private final Set<String> registered = ConcurrentHashMap.newKeySet();

    /** Streams ativos de ReceiveMessages, indexados por username. */
    private final Map<String, StreamObserver<ChatMessage>> streams = new ConcurrentHashMap<>();

    // ---------------------------------------------------------------------
    // RFA01 - Register
    // ---------------------------------------------------------------------
    @Override
    public void register(User req, StreamObserver<RegisterResponse> respObs) {
        String username = req.getUsername() == null ? "" : req.getUsername().trim();
        boolean valid = !username.isEmpty();
        // add() retorna false se ja existir => rejeita duplicado
        boolean success = valid && registered.add(username);

        RegisterResponse resp = RegisterResponse.newBuilder()
                .setSuccess(success)
                .setUsername(username)
                .build();
        respObs.onNext(resp);
        respObs.onCompleted();

        if (success) {
            LOG.info("Usuario registrado: " + username);
        } else {
            LOG.warning("Registro rejeitado para: '" + username + "'");
        }
    }

    // ---------------------------------------------------------------------
    // RFA05 - ReceiveMessages (server streaming)
    // ---------------------------------------------------------------------
    @Override
    public void receiveMessages(User req, StreamObserver<ChatMessage> respObs) {
        String username = req.getUsername();

        if (username == null || !registered.contains(username)) {
            // Nao registrado: encerra o stream com uma mensagem de erro
            respObs.onNext(systemMsg("Usuario nao registrado. Chame Register primeiro."));
            respObs.onCompleted();
            return;
        }

        // Registra o stream. Se ja havia um anterior (reconexao), encerra-o.
        StreamObserver<ChatMessage> previous = streams.put(username, respObs);
        if (previous != null) {
            try {
                previous.onCompleted();
            } catch (Exception ignored) {
                // ja pode estar fechado
            }
        }

        // Detecta desconexao do cliente (cancelamento do stream)
        if (respObs instanceof ServerCallStreamObserver) {
            @SuppressWarnings("unchecked")
            ServerCallStreamObserver<ChatMessage> serverObs =
                    (ServerCallStreamObserver<ChatMessage>) respObs;
            serverObs.setOnCancelHandler(() -> handleDisconnect(username));
        }

        LOG.info("Stream aberto para: " + username);

        // RFA07 - notifica todos que o usuario entrou
        broadcast(systemMsg(username + " entrou na sala"));
    }

    // ---------------------------------------------------------------------
    // RFA03 - SendMessage
    // ---------------------------------------------------------------------
    @Override
    public void sendMessage(ChatMessage msg, StreamObserver<Ack> respObs) {
        String from = msg.getFrom();

        if (from == null || from.isEmpty() || !registered.contains(from)) {
            respObs.onNext(Ack.newBuilder().setSuccess(false).build());
            respObs.onCompleted();
            LOG.warning("SendMessage rejeitado: remetente nao registrado ('" + from + "')");
            return;
        }

        // RFA04 - garante que sempre haja timestamp
        ChatMessage toBroadcast = msg.hasTimestamp()
                ? msg
                : msg.toBuilder().setTimestamp(now()).build();

        broadcast(toBroadcast);

        respObs.onNext(Ack.newBuilder().setSuccess(true).build());
        respObs.onCompleted();
    }

    // ---------------------------------------------------------------------
    // Broadcast e desconexao
    // ---------------------------------------------------------------------

    /**
     * Distribui uma mensagem para todos os streams ativos.
     *
     * synchronized garante atomicidade do envio: enquanto uma mensagem
     * esta sendo entregue a todos os destinatarios, nenhuma outra mensagem
     * comeca a ser distribuida. Como o cliente usa stub bloqueante para
     * SendMessage (so envia a proxima depois do Ack da anterior), isso
     * preserva a ordem por remetente exigida no RFA06.
     */
    private synchronized void broadcast(ChatMessage msg) {
        List<String> dead = new ArrayList<>();
        for (Map.Entry<String, StreamObserver<ChatMessage>> entry : streams.entrySet()) {
            try {
                entry.getValue().onNext(msg);
            } catch (Exception e) {
                LOG.warning("Falha ao entregar para " + entry.getKey() + ": " + e.getMessage());
                dead.add(entry.getKey());
            }
        }
        // Limpa streams quebrados sem disparar broadcast recursivo daqui.
        for (String user : dead) {
            streams.remove(user);
            registered.remove(user);
        }
    }

    /**
     * Disparado pelo onCancelHandler quando o cliente fecha o canal.
     * Remove o usuario e notifica os demais (RFA07).
     */
    private void handleDisconnect(String username) {
        StreamObserver<ChatMessage> removed = streams.remove(username);
        boolean wasRegistered = registered.remove(username);
        if (removed != null || wasRegistered) {
            LOG.info("Usuario desconectado: " + username);
            broadcast(systemMsg(username + " saiu da sala"));
        }
    }

    // ---------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------
    private ChatMessage systemMsg(String content) {
        return ChatMessage.newBuilder()
                .setFrom(SERVER_USER)
                .setContent(content)
                .setTimestamp(now())
                .build();
    }

    private Timestamp now() {
        return Timestamps.fromMillis(System.currentTimeMillis());
    }
}

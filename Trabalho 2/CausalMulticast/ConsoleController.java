package CausalMulticast;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Controle por teclado: o fluxo de envio com a pergunta de
 * controle antes de cada multicast, o atraso de uma mensagem a um destino e seu
 * reenvio ({@code flush}), e a exibição de estado.
 *
 * <p>Centraliza a única leitura do teclado: o menu ({@link #runMenu()}) e os
 * prompts do envio ({@link #controlledMulticast(Message)}) usam o mesmo leitor na
 * mesma thread, evitando leituras concorrentes de {@code System.in}.</p>
 */
public class ConsoleController {

    /** Abstração de envio unicast (implementada pela fachada via {@code DataTransport}). */
    public interface Sender {
        void send(Member dest, Message m);
    }

    /** Disparo de um novo {@code mcsend} a partir do comando {@code send}. */
    public interface MessageSender {
        void sendMessage(String text);
    }

    private final MembershipTable membership;
    private final DeliveryManager deliveryManager;
    private final Sender sender;
    private final BufferedReader in;
    private final PrintStream out;

    /** Mensagens atrasadas, por ID de destino. */
    private final Map<String, List<Message>> delayedQueue = new LinkedHashMap<>();

    private MessageSender messageSender;
    private Runnable onQuit;
    private volatile boolean running = false;

    /** Usa {@code System.in}/{@code System.out}. */
    public ConsoleController(MembershipTable membership,
                             DeliveryManager deliveryManager, Sender sender) {
        this(membership, deliveryManager, sender,
                new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8)),
                System.out);
    }

    /** Fontes de entrada/saída explícitas. */
    public ConsoleController(MembershipTable membership, DeliveryManager deliveryManager,
                             Sender sender, BufferedReader in, PrintStream out) {
        this.membership = membership;
        this.deliveryManager = deliveryManager;
        this.sender = sender;
        this.in = in;
        this.out = out;
    }

    public void setMessageSender(MessageSender messageSender) {
        this.messageSender = messageSender;
    }

    public void setOnQuit(Runnable onQuit) {
        this.onQuit = onQuit;
    }

    // ------------------------------------------------------ fluxo de envio

    /**
     * Envio multicast de {@code m} sob controle do teclado: pergunta se
     * envia a todos; em "n", permite escolher um destino para atrasar (enviando
     * aos demais agora). O timestamp de {@code m} já está congelado.
     */
    public void controlledMulticast(Message m) {
        List<Member> targets = remoteTargets();
        if (targets.isEmpty()) {
            out.println("[envio] Nenhum outro membro no grupo; nada a enviar.");
            return;
        }

        out.printf("Enviar a mensagem '%s' a TODOS os membros? (s/n): ", m.getContent());
        out.flush();
        if (isYes(readLine())) {
            for (Member d : targets) {
                sendNow(d, m);
            }
            return;
        }

        out.println("Membros:");
        for (int i = 0; i < targets.size(); i++) {
            out.printf("  [%d] %s%n", i + 1, targets.get(i).getId());
        }
        out.print("Qual destino ATRASAR? (número, 0 = nenhum): ");
        out.flush();
        int k = parseInt(readLine(), 0);

        if (k >= 1 && k <= targets.size()) {
            Member delayed = targets.get(k - 1);
            for (Member d : targets) {
                if (!d.getId().equals(delayed.getId())) {
                    sendNow(d, m);
                }
            }
            delayedQueue.computeIfAbsent(delayed.getId(), id -> new ArrayList<>()).add(m);
            out.printf("[atraso] Mensagem para %s atrasada. Use 'flush' para enviá-la depois.%n",
                    delayed.getId());
        } else {
            out.println("[envio] Número inválido; enviando a todos.");
            for (Member d : targets) {
                sendNow(d, m);
            }
        }
    }

    private void sendNow(Member d, Message m) {
        sender.send(d, m);
        out.printf("[envio] -> %s%n", d.getId());
    }

    /** @return membros do grupo, exceto o próprio, ordenados por ID. */
    private List<Member> remoteTargets() {
        List<Member> targets = new ArrayList<>();
        String myId = membership.self().getId();
        for (Member mem : membership.snapshot().values()) {
            if (!mem.getId().equals(myId)) {
                targets.add(mem);
            }
        }
        targets.sort(Comparator.comparing(Member::getId));
        return targets;
    }

    // ------------------------------------------------ reenvio de atrasadas

    /** Envia todas as mensagens atrasadas e limpa a fila; descarta as de destinos ausentes. */
    public void flush() {
        if (delayedQueue.isEmpty()) {
            out.println("[flush] Não há mensagens atrasadas.");
            return;
        }
        Map<String, Member> known = membership.snapshot();
        for (Map.Entry<String, List<Message>> e : delayedQueue.entrySet()) {
            Member dest = known.get(e.getKey());
            if (dest == null) {
                out.printf("[flush] Destino %s não está mais no grupo; %d mensagem(ns) descartada(s).%n",
                        e.getKey(), e.getValue().size());
                continue;
            }
            for (Message m : e.getValue()) {
                sender.send(dest, m);
                out.printf("[flush] -> %s : '%s'%n", e.getKey(), m.getContent());
            }
        }
        delayedQueue.clear();
    }

    /** @return representação textual da fila de atraso (para o {@code printState}). */
    public String delayQueueString() {
        if (delayedQueue.isEmpty()) {
            return "{}";
        }
        StringBuilder sb = new StringBuilder("{");
        boolean first = true;
        for (Map.Entry<String, List<Message>> e : delayedQueue.entrySet()) {
            if (!first) {
                sb.append(", ");
            }
            first = false;
            sb.append(e.getKey()).append(" -> [");
            for (int i = 0; i < e.getValue().size(); i++) {
                sb.append("'").append(e.getValue().get(i).getContent()).append("'");
                if (i < e.getValue().size() - 1) {
                    sb.append(", ");
                }
            }
            sb.append("]");
        }
        return sb.append("}").toString();
    }

    // ----------------------------------------------------------- laço de comandos

    /** Inicia o laço de menu em uma thread daemon. */
    public void start() {
        Thread t = new Thread(this::runMenu, "ConsoleController-menu");
        t.setDaemon(true);
        t.start();
    }

    /** Laço de comandos: {@code send <texto>}, {@code flush}, {@code state}, {@code help}, {@code quit}. */
    public void runMenu() {
        running = true;
        printHelp();
        String line;
        while (running && (line = readLine()) != null) {
            line = line.trim();
            if (line.isEmpty()) {
                continue;
            }
            String lower = line.toLowerCase();
            if (lower.equals("quit") || lower.equals("exit")) {
                running = false;
            } else if (lower.equals("flush")) {
                flush();
            } else if (lower.equals("state")) {
                deliveryManager.printState();
            } else if (lower.equals("help")) {
                printHelp();
            } else if (lower.startsWith("send ")) {
                dispatchSend(line.substring(5).trim());
            } else if (lower.equals("send")) {
                out.println("Uso: send <texto>");
            } else {
                out.println("Comando desconhecido: '" + line + "'. Digite 'help'.");
            }
        }
        if (onQuit != null) {
            onQuit.run();
        }
    }

    private void dispatchSend(String text) {
        if (messageSender == null) {
            out.println("[send] Nenhum manipulador de envio configurado.");
            return;
        }
        if (text.isEmpty()) {
            out.println("Uso: send <texto>");
            return;
        }
        messageSender.sendMessage(text);
    }

    private void printHelp() {
        out.println("\nComandos disponíveis:");
        out.println("  send <texto>  - envia uma mensagem multicast com ordem causal");
        out.println("  flush         - envia as mensagens atrasadas pendentes");
        out.println("  state         - mostra relógios, buffers e fila de atraso");
        out.println("  help          - mostra esta ajuda");
        out.println("  quit          - encerra esta instância");
    }

    // -------------------------------------------------------------------- utils

    private String readLine() {
        try {
            return in.readLine();
        } catch (IOException e) {
            return null;
        }
    }

    private static boolean isYes(String ans) {
        if (ans == null) {
            return false;
        }
        String a = ans.trim().toLowerCase();
        return a.equals("s") || a.equals("sim") || a.equals("y") || a.equals("yes");
    }

    private static int parseInt(String s, int def) {
        if (s == null) {
            return def;
        }
        try {
            return Integer.parseInt(s.trim());
        } catch (NumberFormatException e) {
            return def;
        }
    }

}

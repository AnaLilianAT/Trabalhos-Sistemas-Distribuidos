package CausalMulticast;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * Núcleo dos algoritmos de entrega. Mantém o <b>holdback</b>
 * (recebidas aguardando ordem causal), o <b>buffer de estabilização</b> (entregues,
 * até serem descartáveis) e a <b>deduplicação</b> por {@code msgId}. Implementa
 * {@link DataTransport.Listener}.
 *
 * <p>Um único lock global ({@link #getLock()}) protege relógio e buffers; a
 * fachada usa o mesmo lock no {@code mcsend}. O callback {@code deliver} é chamado
 * fora da seção crítica para evitar deadlock.</p>
 */
public class DeliveryManager implements DataTransport.Listener {

    private final String me;
    private final MatrixClock clock;
    private final MembershipTable membership;
    private final ICausalMulticast client;

    private final ReentrantLock lock = new ReentrantLock();
    private final List<Message> holdback = new ArrayList<>();
    private final List<Message> stabilizationBuffer = new ArrayList<>();
    private final Set<String> seenMsgIds = new HashSet<>();

    private Supplier<String> delayQueueSupplier; // fila de atraso (do ConsoleController)

    public DeliveryManager(String me, MatrixClock clock,
                           MembershipTable membership, ICausalMulticast client) {
        this.me = me;
        this.clock = clock;
        this.membership = membership;
        this.client = client;
    }

    /** @return o lock global, para a fachada executar {@code mcsend} na mesma seção crítica. */
    public ReentrantLock getLock() {
        return lock;
    }

    public void setDelayQueueSupplier(Supplier<String> supplier) {
        this.delayQueueSupplier = supplier;
    }

    /** Trata uma mensagem recebida: dedup, holdback e tenta entregar. */
    @Override
    public void onReceive(Message m) {
        List<String> toDeliver;
        lock.lock();
        try {
            if (!seenMsgIds.add(m.getMsgId())) {
                return; // duplicata
            }
            holdback.add(m);
            toDeliver = drainDeliverable();
        } finally {
            lock.unlock();
        }
        for (String content : toDeliver) { // entrega FORA do lock
            client.deliver(content);
        }
        printState();
    }

    /**
     * Entrega toda mensagem entregável do holdback, repetindo enquanto houver
     * progresso (entregar uma pode habilitar outra). Chamado com o lock retido.
     *
     * @return conteúdos entregues, na ordem causal.
     */
    private List<String> drainDeliverable() {
        List<String> delivered = new ArrayList<>();
        boolean progress = true;
        while (progress) {
            progress = false;
            Iterator<Message> it = holdback.iterator();
            while (it.hasNext()) {
                Message m = it.next();
                // auto-entrega: a própria mensagem já está causalmente pronta
                // (o '==' de isDeliverable só vale para remetentes remotos)
                boolean deliverable = m.getSender().equals(me) || clock.isDeliverable(m);
                if (deliverable) {
                    clock.onDeliver(m.getSender(), m.getVc());
                    it.remove();
                    stabilizationBuffer.add(m);
                    delivered.add(m.getContent());
                    runStabilization();
                    progress = true;
                }
            }
        }
        return delivered;
    }

    /**
     * Descarta do buffer toda mensagem já entregue por todos. Como o {@code min} percorre todos os
     * membros, um membro que não envia mantém sua coluna em 0 e bloqueia o
     * descarte — a estabilização só progride enquanto todos enviam.
     */
    private void runStabilization() {
        Set<String> members = membership.ids();
        Iterator<Message> it = stabilizationBuffer.iterator();
        while (it.hasNext()) {
            if (clock.isDiscardable(members, it.next())) {
                it.remove();
            }
        }
    }

    // ------------------------------------------------------------ exibição

    /** Imprime o estado atual (relógios + buffers) no terminal. */
    public void printState() {
        String snapshot;
        lock.lock();
        try {
            snapshot = buildStateString();
        } finally {
            lock.unlock();
        }
        System.out.print(snapshot);
    }

    private String buildStateString() {
        TreeSet<String> procs = new TreeSet<>(membership.ids());
        Map<String, Map<String, Integer>> mc = clock.snapshot();
        procs.addAll(mc.keySet());
        for (Map<String, Integer> row : mc.values()) {
            procs.addAll(row.keySet());
        }

        int w = 4;
        for (String p : procs) {
            w = Math.max(w, p.length());
        }

        StringBuilder sb = new StringBuilder();
        sb.append("\n======== ESTADO DE ").append(me).append(" ========\n");
        sb.append("Membros conhecidos: ").append(membership.ids()).append("\n");
        sb.append("Relógio próprio (VC = MC[me]): ").append(clock.rowCopy(me)).append("\n");

        sb.append("Matriz de relógios MC:\n");
        sb.append(pad("", w)).append(" |");
        for (String c : procs) {
            sb.append(' ').append(pad(c, w));
        }
        sb.append('\n');
        for (String r : procs) {
            sb.append(pad(r, w)).append(" |");
            for (String c : procs) {
                sb.append(' ').append(pad(String.valueOf(clock.get(r, c)), w));
            }
            sb.append('\n');
        }

        sb.append("Holdback (aguardando ordem causal): ").append(fmt(holdback)).append("\n");
        sb.append("Buffer de estabilização (entregues, não descartadas): ")
                .append(fmt(stabilizationBuffer)).append("\n");
        if (delayQueueSupplier != null) {
            sb.append("Fila de atraso: ").append(delayQueueSupplier.get()).append("\n");
        }
        sb.append("====================================\n");
        return sb.toString();
    }

    private static String fmt(List<Message> msgs) {
        if (msgs.isEmpty()) {
            return "[]";
        }
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < msgs.size(); i++) {
            Message m = msgs.get(i);
            sb.append(m.getSender()).append(m.getVc())
                    .append("'").append(m.getContent()).append("'");
            if (i < msgs.size() - 1) {
                sb.append(", ");
            }
        }
        return sb.append("]").toString();
    }

    /** Alinha {@code s} à esquerda em largura {@code w}. */
    private static String pad(String s, int w) {
        if (s.length() >= w) {
            return s;
        }
        StringBuilder sb = new StringBuilder(s);
        while (sb.length() < w) {
            sb.append(' ');
        }
        return sb.toString();
    }

}

package CausalMulticast;

import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeSet;

/**
 * Matriz de relógios lógicos (vetor de vetores) que serve ao ordenamento causal
 * (Figura 1) e à estabilização (Figura 2).
 *
 * <p>Estrutura {@code Map<String, Map<String,Integer>>} indexada por ID: {@code mc.get(p)}
 * é a visão que este processo tem do vetor de {@code p}, e {@code mc.get(me)} é o
 * próprio relógio vetorial. Entradas ausentes valem 0.</p>
 *
 * <p>Não é thread-safe; todas as operações ocorrem sob o lock global do
 * {@code DeliveryManager}.</p>
 */
public class MatrixClock {

    private final String me;
    private final Map<String, Map<String, Integer>> mc = new HashMap<>();

    /** Inicia a matriz com a linha do próprio processo ({@code mc[me][me] = 0}). */
    public MatrixClock(String me) {
        this.me = me;
        Map<String, Integer> selfRow = new HashMap<>();
        selfRow.put(me, 0);
        mc.put(me, selfRow);
    }

    /** Lê {@code MC[p][q]} (ausente = 0). */
    public int get(String p, String q) {
        Map<String, Integer> row = mc.get(p);
        return row == null ? 0 : row.getOrDefault(q, 0);
    }

    private Map<String, Integer> ensureRow(String p) {
        return mc.computeIfAbsent(p, k -> new HashMap<>());
    }

    /** Cópia da linha de {@code p}; usada para congelar o timestamp no {@code mcsend}. */
    public Map<String, Integer> rowCopy(String p) {
        Map<String, Integer> row = mc.get(p);
        return row == null ? new HashMap<>() : new HashMap<>(row);
    }

    /** {@code MC[me][me] += 1}; chamado uma vez por {@code mcsend}*/
    public void incrementSelf() {
        Map<String, Integer> row = ensureRow(me);
        row.merge(me, 1, Integer::sum);
    }

    /**
     * Atualiza a matriz ao entregar uma mensagem de {@code sender}:
     * funde {@code MC[sender]} com o timestamp por <b>máximo componente-a-componente</b>
     * (robusto contra reordenação UDP; equivale à sobrescrita da Figura 2 sob
     * entrega causal) e, se {@code sender != me}, faz {@code MC[me][sender] += 1}.
     */
    public void onDeliver(String sender, Map<String, Integer> msgVc) {
        Map<String, Integer> senderRow = ensureRow(sender);
        for (Map.Entry<String, Integer> e : msgVc.entrySet()) {
            senderRow.merge(e.getKey(), e.getValue(), Math::max);
        }
        if (!sender.equals(me)) {
            ensureRow(me).merge(sender, 1, Integer::sum);
        }
    }

    /** {@code min_x MC[x][s]} sobre os membros — termo da estabilização. */
    public int minOver(Collection<String> members, String s) {
        int min = Integer.MAX_VALUE;
        for (String x : members) {
            min = Math.min(min, get(x, s));
        }
        return min == Integer.MAX_VALUE ? 0 : min;
    }

    /**
     * Condição de entrega causal para uma mensagem de um remetente
     * <em>remoto</em> {@code s}:
     * <pre>
     *   (1) m.vc[s] == VC(me, s)            // próxima esperada de s (FIFO)
     *   (2) para todo q != s: m.vc[q] &lt;= VC(me, q)
     * </pre>
     * O {@code ==} em (1) (em vez do {@code <=} da Figura 1) recria o FIFO por
     * remetente, necessário porque o UDP pode reordenar. A entrega da própria
     * mensagem ({@code s == me}) é tratada à parte pelo {@code DeliveryManager}.
     */
    public boolean isDeliverable(Message m) {
        String s = m.getSender();
        if (m.getVcComponent(s) != get(me, s)) {
            return false;
        }
        for (Map.Entry<String, Integer> e : m.getVc().entrySet()) {
            String q = e.getKey();
            if (q.equals(s)) {
                continue;
            }
            if (e.getValue() > get(me, q)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Condição de descarte/estabilização: {@code m.vc[s] < min_x MC[x][s]}.
     * O {@code <} <b>estrito</b> (em vez do {@code <=} da Figura 2) corrige um
     * off-by-one — o timestamp é montado antes do incremento do contador do
     * remetente, então {@code MC[s][s]} fica uma unidade atrasada e o {@code <=}
     * descartaria mensagens antes de todos as entregarem.
     */
    public boolean isDiscardable(Collection<String> members, Message m) {
        String s = m.getSender();
        return m.getVcComponent(s) < minOver(members, s);
    }

    /** Cópia profunda e ordenada da matriz, para exibição ({@code printState}). */
    public Map<String, Map<String, Integer>> snapshot() {
        Map<String, Map<String, Integer>> copy = new LinkedHashMap<>();
        for (String p : new TreeSet<>(mc.keySet())) {
            copy.put(p, new LinkedHashMap<>(new HashMap<>(mc.get(p))));
        }
        return copy;
    }
}

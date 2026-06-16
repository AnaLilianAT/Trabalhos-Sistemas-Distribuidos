package CausalMulticast;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Tabela thread-safe dos membros conhecidos, alimentada pelo
 * {@link DiscoveryService}. O próprio processo está sempre presente (necessário
 * para o {@code min} da estabilização). Suporta membership dinâmico: entrada por
 * {@link #addOrRefresh(Member)} e saída por {@link #remove(String)} (LEAVE) ou
 * {@link #expireStale(long)} (timeout).
 */
public class MembershipTable {

    private final Member self; // nunca removido
    private final Map<String, Member> members = new ConcurrentHashMap<>();
    private final Map<String, Long> lastSeen = new ConcurrentHashMap<>();

    public MembershipTable(Member self) {
        this.self = self;
        members.put(self.getId(), self);
        lastSeen.put(self.getId(), System.currentTimeMillis());
    }

    public Member self() {
        return self;
    }

    /** Insere/atualiza um membro (renova o {@code lastSeen}). @return true se é novo. */
    public boolean addOrRefresh(Member m) {
        lastSeen.put(m.getId(), System.currentTimeMillis());
        return members.put(m.getId(), m) == null;
    }

    /** Remove um membro (ignora pedidos para remover o próprio processo). */
    public void remove(String id) {
        if (self.getId().equals(id)) {
            return;
        }
        members.remove(id);
        lastSeen.remove(id);
    }

    /** Remove membros sem anúncio há mais de {@code timeoutMs} (o próprio nunca expira). */
    public void expireStale(long timeoutMs) {
        long now = System.currentTimeMillis();
        for (Map.Entry<String, Long> e : lastSeen.entrySet()) {
            String id = e.getKey();
            if (self.getId().equals(id)) {
                continue;
            }
            if (now - e.getValue() > timeoutMs) {
                remove(id);
            }
        }
    }

    /** @return conjunto ordenado dos IDs conhecidos (cópia). */
    public Set<String> ids() {
        return new TreeSet<>(members.keySet());
    }

    /** @return cópia imutável da tabela, para iteração sem segurar locks. */
    public Map<String, Member> snapshot() {
        return Collections.unmodifiableMap(new HashMap<>(members));
    }
}

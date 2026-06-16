package CausalMulticast;

import java.net.InetAddress;
import java.util.Objects;

/**
 * Um participante do grupo: sua identidade lógica ({@code "<host>:<porta>"}, usada
 * como chave dos relógios) e o endpoint unicast onde recebe mensagens de dados.
 * Igualdade definida apenas pelo {@link #id}.
 */
public class Member {

    private final String id;
    private final InetAddress unicastAddr;
    private final int unicastPort;

    public Member(String id, InetAddress unicastAddr, int unicastPort) {
        this.id = id;
        this.unicastAddr = unicastAddr;
        this.unicastPort = unicastPort;
    }

    public String getId() {
        return id;
    }

    public InetAddress getUnicastAddr() {
        return unicastAddr;
    }

    public int getUnicastPort() {
        return unicastPort;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Member)) {
            return false;
        }
        return Objects.equals(id, ((Member) o).id);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(id);
    }

    @Override
    public String toString() {
        return "Member{" + id + " @ " + unicastAddr + ":" + unicastPort + "}";
    }
}

package CausalMulticast;

import java.io.Serializable;

/**
 * Mensagem do Serviço de Descoberta, trafegada via IP multicast. Cada instância
 * anuncia presença ({@link Type#ANNOUNCE}) divulgando seu endpoint unicast, e
 * sinaliza saída ({@link Type#LEAVE}) ao desligar.
 */
public class DiscoveryMessage implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Tipo do anúncio: entrada/atualização ({@code ANNOUNCE}) ou saída ({@code LEAVE}). */
    public enum Type { ANNOUNCE, LEAVE }

    private final Type type;
    private final String memberId;     // ID do membro ("<host>:<porta>")
    private final String unicastHost;  // host onde o membro recebe dados
    private final int unicastPort;     // porta onde o membro recebe dados

    public DiscoveryMessage(Type type, String memberId, String unicastHost, int unicastPort) {
        this.type = type;
        this.memberId = memberId;
        this.unicastHost = unicastHost;
        this.unicastPort = unicastPort;
    }

    /** @return tipo do anúncio (ANNOUNCE ou LEAVE). */
    public Type getType() {
        return type;
    }

    /** @return ID do membro anunciado. */
    public String getMemberId() {
        return memberId;
    }

    /** @return host do endpoint unicast do membro. */
    public String getUnicastHost() {
        return unicastHost;
    }

    /** @return porta do endpoint unicast do membro. */
    public int getUnicastPort() {
        return unicastPort;
    }

    @Override
    public String toString() {
        return "DiscoveryMessage{" + type + ", id=" + memberId
                + ", unicast=" + unicastHost + ":" + unicastPort + "}";
    }
}

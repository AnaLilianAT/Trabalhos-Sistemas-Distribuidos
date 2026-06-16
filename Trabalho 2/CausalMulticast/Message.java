package CausalMulticast;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Mensagem de dados trafegada por unicast UDP. Carrega, por piggyback, o relógio
 * vetorial {@link #vc} do remetente no momento do envio — o timestamp usado para
 * o ordenamento causal e a estabilização.
 *
 * <p>O {@link #vc} é copiado no construtor, congelando o timestamp no instante do
 * {@code mcsend}: mesmo que a mensagem seja atrasada, o carimbo não muda — é isso
 * que produz a reordenação causal no receptor.</p>
 */
public class Message implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String msgId;   // UUID, para deduplicação
    private final String sender;
    private final Map<String, Integer> vc;
    private final String content;

    public Message(String sender, Map<String, Integer> vc, String content) {
        this.msgId = UUID.randomUUID().toString();
        this.sender = sender;
        this.vc = new HashMap<>(vc); // cópia => timestamp congelado
        this.content = content;
    }

    public String getMsgId() {
        return msgId;
    }

    public String getSender() {
        return sender;
    }

    /** @return cópia defensiva do timestamp vetorial. */
    public Map<String, Integer> getVc() {
        return new HashMap<>(vc);
    }

    /** Componente do timestamp para um processo (ausente = 0). */
    public int getVcComponent(String processId) {
        return vc.getOrDefault(processId, 0);
    }

    public String getContent() {
        return content;
    }

    @Override
    public String toString() {
        return "Message{id=" + msgId.substring(0, 8)
                + ", sender=" + sender
                + ", vc=" + vc
                + ", content='" + content + "'}";
    }
}

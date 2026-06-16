package CausalMulticast;

import java.io.IOException;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.util.Collections;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Fachada e API pública do middleware: comunicação multicast com
 * ordenamento causal e estabilização, realizada por unicast UDP, com descoberta
 * por IP multicast.
 *
 * <p>API exigida pela especificação (assinaturas literais, sem exceções verificadas):</p>
 * <pre>
 *   public CausalMulticast(String ip, Integer port, ICausalMulticast client)
 *   public void mcsend(String msg, ICausalMulticast cliente)
 * </pre>
 *
 * <p>{@code ip}/{@code port} identificam o grupo multicast de descoberta (igual
 * para todos). Cada instância abre uma porta unicast efêmera e se identifica por
 * {@code "<host>:<porta>"}.</p>
 */
public class CausalMulticast {

    private final String me;
    private final MatrixClock clock;
    private final MembershipTable membership;
    private final DataTransport transport;
    private final DiscoveryService discovery;
    private final DeliveryManager deliveryManager;
    private final ConsoleController console;

    /**
     * Cria e inicia o middleware: abre o canal unicast, entra no grupo de
     * descoberta e ativa as threads sempre ativas (descoberta e recepção).
     * IOException é embrulhada em {@link RuntimeException} para manter a
     * assinatura literal da spec.
     */
    public CausalMulticast(String ip, Integer port, ICausalMulticast client) {
        try {
            this.transport = new DataTransport();

            InetAddress host = resolveLocalHost();
            int unicastPort = transport.getLocalPort();
            this.me = host.getHostAddress() + ":" + unicastPort;

            Member self = new Member(me, host, unicastPort);
            this.clock = new MatrixClock(me);
            this.membership = new MembershipTable(self);
            this.deliveryManager = new DeliveryManager(me, clock, membership, client);
            transport.setListener(deliveryManager);

            this.discovery = new DiscoveryService(ip, port, membership);

            ConsoleController.Sender unicastSender = (dest, m) -> {
                try {
                    transport.sendUnicast(dest, m);
                } catch (IOException e) {
                    System.err.println("[mcsend] falha ao enviar a "
                            + dest.getId() + ": " + e.getMessage());
                }
            };
            this.console = new ConsoleController(membership, deliveryManager, unicastSender);
            console.setMessageSender(text -> mcsend(text, client));
            console.setOnQuit(this::close);
            deliveryManager.setDelayQueueSupplier(console::delayQueueString);

            transport.start();
            discovery.start();

            System.out.println("[CausalMulticast] iniciado. ID = " + me
                    + " | grupo de descoberta = " + ip + ":" + port);
        } catch (IOException e) {
            throw new RuntimeException("Falha ao iniciar o middleware CausalMulticast", e);
        }
    }

    /**
     * Envia uma mensagem multicast respeitando a ordem causal:
     * monta a mensagem com timestamp congelado, delega o controle por teclado ao
     * {@link ConsoleController}, incrementa o próprio contador (uma vez) e
     * auto-entrega a própria mensagem.
     */
    public void mcsend(String msg, ICausalMulticast cliente) {
        ReentrantLock lock = deliveryManager.getLock();

        Message m;
        lock.lock();
        try {
            m = new Message(me, clock.rowCopy(me), msg); // timestamp congelado
        } finally {
            lock.unlock();
        }

        console.controlledMulticast(m); // teclado + envio aos remotos (I/O fora do lock)

        lock.lock();
        try {
            clock.incrementSelf(); // uma vez por mcsend
        } finally {
            lock.unlock();
        }

        deliveryManager.onReceive(m); // auto-entrega (Figura 1)
    }

    /** Laço de menu por teclado (bloqueante); chamado pela aplicação na thread principal. */
    public void runConsole() {
        console.runMenu();
    }

    /** Encerra o middleware: sai do grupo de descoberta e fecha os sockets. */
    public void close() {
        discovery.shutdown();
        transport.close();
        System.out.println("[CausalMulticast] encerrado: " + me);
    }

    public void printState() {
        deliveryManager.printState();
    }

    /** Endereço local para o endpoint unicast: prefere IPv4 de LAN, depois getLocalHost, depois loopback. */
    private static InetAddress resolveLocalHost() {
        try {
            for (NetworkInterface ni : Collections.list(NetworkInterface.getNetworkInterfaces())) {
                if (!ni.isUp() || ni.isLoopback()) {
                    continue;
                }
                for (InetAddress addr : Collections.list(ni.getInetAddresses())) {
                    if (addr instanceof Inet4Address && addr.isSiteLocalAddress()) {
                        return addr;
                    }
                }
            }
        } catch (SocketException ignored) {
            // cai para os fallbacks abaixo
        }
        try {
            return InetAddress.getLocalHost();
        } catch (IOException e) {
            return InetAddress.getLoopbackAddress();
        }
    }
}

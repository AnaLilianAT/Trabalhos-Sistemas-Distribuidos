package CausalMulticast;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.net.DatagramPacket;
import java.net.InetAddress;
import java.net.MulticastSocket;

/**
 * Serviço de Descoberta via IP multicast, sempre ativo, permitindo
 * entrada/saída dinâmica de membros. Usa um {@link MulticastSocket} no grupo
 * {@code ip:port}, com duas threads: uma anuncia presença periodicamente
 * ({@code ANNOUNCE}) e expira membros silenciosos; outra escuta e atualiza a
 * {@link MembershipTable} ({@code ANNOUNCE} => addOrRefresh, {@code LEAVE} => remove).
 */
public class DiscoveryService {

    private static final int BUFFER_SIZE = 8 * 1024;

    private final InetAddress groupAddress;
    private final int groupPort;
    private final MembershipTable membership;
    private final String myId;

    private long announceIntervalMs = 1000;
    private long memberTimeoutMs = 5000;

    private MulticastSocket socket;
    private Thread listenerThread;
    private Thread announcerThread;
    private volatile boolean running = false;

    public DiscoveryService(String groupIp, int groupPort, MembershipTable membership)
            throws IOException {
        this.groupAddress = InetAddress.getByName(groupIp);
        this.groupPort = groupPort;
        this.membership = membership;
        this.myId = membership.self().getId();
    }

    /** Entra no grupo multicast e inicia as threads de anúncio e escuta. */
    @SuppressWarnings("deprecation") // joinGroup(InetAddress): API clássica, portátil
    public synchronized void start() throws IOException {
        if (running) {
            return;
        }
        socket = new MulticastSocket(groupPort); // reuseAddress=true por padrão
        socket.joinGroup(groupAddress);
        running = true;

        listenerThread = new Thread(this::listenLoop, "Discovery-listener");
        listenerThread.setDaemon(true);
        listenerThread.start();

        announcerThread = new Thread(this::announceLoop, "Discovery-announcer");
        announcerThread.setDaemon(true);
        announcerThread.start();
    }

    private void announceLoop() {
        sendDiscovery(DiscoveryMessage.Type.ANNOUNCE); // imediato, acelera a descoberta
        while (running) {
            try {
                Thread.sleep(announceIntervalMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            if (!running) {
                break;
            }
            sendDiscovery(DiscoveryMessage.Type.ANNOUNCE);
            membership.expireStale(memberTimeoutMs);
        }
    }

    private void listenLoop() {
        byte[] buffer = new byte[BUFFER_SIZE];
        while (running) {
            try {
                DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                socket.receive(packet);
                handle(deserialize(packet.getData(), packet.getLength()));
            } catch (IOException e) {
                if (running) {
                    System.err.println("[Discovery] erro ao receber: " + e.getMessage());
                }
            } catch (ClassNotFoundException e) {
                System.err.println("[Discovery] anúncio inválido descartado: " + e.getMessage());
            }
        }
    }

    private void handle(DiscoveryMessage dm) throws IOException {
        if (myId.equals(dm.getMemberId())) {
            return; // ignora os próprios anúncios
        }
        switch (dm.getType()) {
            case ANNOUNCE:
                membership.addOrRefresh(new Member(
                        dm.getMemberId(),
                        InetAddress.getByName(dm.getUnicastHost()),
                        dm.getUnicastPort()));
                break;
            case LEAVE:
                membership.remove(dm.getMemberId());
                break;
            default:
                break;
        }
    }

    private void sendDiscovery(DiscoveryMessage.Type type) {
        try {
            Member self = membership.self();
            DiscoveryMessage dm = new DiscoveryMessage(
                    type, self.getId(),
                    self.getUnicastAddr().getHostAddress(),
                    self.getUnicastPort());
            byte[] data = serialize(dm);
            DatagramPacket packet =
                    new DatagramPacket(data, data.length, groupAddress, groupPort);
            socket.send(packet);
        } catch (IOException e) {
            if (running) {
                System.err.println("[Discovery] erro ao anunciar: " + e.getMessage());
            }
        }
    }

    /** Envia {@code LEAVE}, sai do grupo e fecha o socket. */
    @SuppressWarnings("deprecation") // leaveGroup(InetAddress): API clássica, portátil
    public synchronized void shutdown() {
        if (!running) {
            return;
        }
        running = false;
        sendDiscovery(DiscoveryMessage.Type.LEAVE);
        try {
            socket.leaveGroup(groupAddress);
        } catch (IOException ignored) {
            // melhor esforço
        }
        socket.close(); // desbloqueia o receive() pendente
    }

    private static byte[] serialize(DiscoveryMessage dm) throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            oos.writeObject(dm);
        }
        return bos.toByteArray();
    }

    private static DiscoveryMessage deserialize(byte[] data, int length)
            throws IOException, ClassNotFoundException {
        ByteArrayInputStream bis = new ByteArrayInputStream(data, 0, length);
        try (ObjectInputStream ois = new ObjectInputStream(bis)) {
            return (DiscoveryMessage) ois.readObject();
        }
    }
}

package CausalMulticast;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.SocketException;

/**
 * Canal de dados unicast: é por aqui que o multicast é realizado
 * "por baixo", enviando uma cópia unicast UDP ({@link DatagramSocket}) a cada
 * membro. Cada instância usa uma porta efêmera, anunciada via descoberta. Uma
 * thread receptora desserializa cada {@link Message} e a entrega ao {@link Listener}
 * (o {@code DeliveryManager}).
 */
public class DataTransport {

    private static final int MAX_PACKET = 64 * 1024; // limite prático de UDP

    /** Consome as mensagens recebidas (implementado pelo {@code DeliveryManager}). */
    public interface Listener {
        void onReceive(Message m);
    }

    private final DatagramSocket socket;
    private Thread receiverThread;
    private volatile Listener listener;
    private volatile boolean running = false;

    /** Abre o socket UDP em porta efêmera (porta 0 => o SO escolhe). */
    public DataTransport() throws SocketException {
        this.socket = new DatagramSocket();
    }

    /** @return porta local efêmera (a ser anunciada na descoberta). */
    public int getLocalPort() {
        return socket.getLocalPort();
    }

    public void setListener(Listener listener) {
        this.listener = listener;
    }

    /** Inicia a thread receptora (idempotente). */
    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        receiverThread = new Thread(this::receiveLoop, "DataTransport-receiver");
        receiverThread.setDaemon(true);
        receiverThread.start();
    }

    /** Serializa e envia {@code m} por unicast UDP ao endpoint de {@code dest}. */
    public void sendUnicast(Member dest, Message m) throws IOException {
        byte[] data = serialize(m);
        DatagramPacket packet = new DatagramPacket(
                data, data.length, dest.getUnicastAddr(), dest.getUnicastPort());
        socket.send(packet);
    }

    private void receiveLoop() {
        byte[] buffer = new byte[MAX_PACKET];
        while (running) {
            try {
                DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                socket.receive(packet);
                Message m = deserialize(packet.getData(), packet.getLength());
                Listener l = listener;
                if (l != null) {
                    l.onReceive(m);
                }
            } catch (IOException e) {
                if (running) { // se !running, o socket foi fechado em close()
                    System.err.println("[DataTransport] erro ao receber: " + e.getMessage());
                }
            } catch (ClassNotFoundException e) {
                System.err.println("[DataTransport] datagrama inválido descartado: " + e.getMessage());
            }
        }
    }

    private static byte[] serialize(Message m) throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            oos.writeObject(m);
        }
        return bos.toByteArray();
    }

    private static Message deserialize(byte[] data, int length)
            throws IOException, ClassNotFoundException {
        ByteArrayInputStream bis = new ByteArrayInputStream(data, 0, length);
        try (ObjectInputStream ois = new ObjectInputStream(bis)) {
            return (Message) ois.readObject();
        }
    }

    /** Encerra a thread receptora e fecha o socket (desbloqueia o {@code receive}). */
    public synchronized void close() {
        running = false;
        socket.close();
    }
}

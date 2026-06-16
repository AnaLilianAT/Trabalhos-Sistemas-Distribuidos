package CausalMulticast;

/**
 * Interface implementada pela aplicação usuária do pacote {@code CausalMulticast}.
 * O middleware entrega as mensagens (já em ordem causal) via callback a
 * {@link #deliver(String)}. Assinatura literal exigida pela especificação.
 */
public interface ICausalMulticast {

    /** Recebe (callback) uma mensagem entregue pelo middleware em ordem causal. */
    public void deliver(String msg);
}

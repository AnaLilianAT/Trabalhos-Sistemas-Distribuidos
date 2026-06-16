# Middleware `CausalMulticast`
### ELC1018 — Sistemas Distribuídos · Trabalho II

Middleware Java para **comunicação multicast com ordenamento causal** de
mensagens e **estabilização** (descarte de mensagens do buffer) baseada em uma
**matriz de relógios lógicos** (vetor de vetores).

---

## 1. Compilação

Requer um JDK (testado com **JDK 17**).

```powershell
# A partir da raiz do projeto:
javac -d out CausalMulticast/*.java app/App.java
```

Os `.class` vão para `out/` (descartável e regenerável).

---

## 2. Execução

Abra **um terminal por instância** (rode 2 ou 3). Todas devem usar o **mesmo
grupo multicast de descoberta**.

```powershell
# Grupo padrão 230.0.0.1:4446
java -cp out app.App

# Ou informando o grupo explicitamente:
java -cp out app.App 230.0.0.1 4446
```

Ao iniciar, cada instância imprime seu `ID = <host>:<porta>` e, em segundos,
descobre as demais.

### Comandos do menu (teclado)

| Comando        | Ação                                                            |
|----------------|----------------------------------------------------------------|
| `send <texto>` | envia uma mensagem multicast com ordem causal                  |
| `flush`        | envia as mensagens que foram **atrasadas**                     |
| `state`        | mostra relógios, buffers e a fila de atraso                    |
| `help`         | mostra a ajuda                                                  |
| `quit`         | encerra a instância (envia `LEAVE` e fecha os sockets)         |

### Controle de envio (antes de cada multicast)

Ao executar `send <texto>`, o middleware pergunta:

```
Enviar a mensagem '<texto>' a TODOS os membros? (s/n):
```

- **`s`** → envia imediatamente a todos os outros membros.
- **`n`** → lista os destinos numerados e pergunta **qual atrasar**; envia a
  todos, **exceto** o escolhido. A mensagem atrasada fica na fila e é enviada
  depois com `flush` (o *timestamp* dela **não** muda — é o do momento do envio).

O conteúdo do **buffer** e dos **relógios** é exibido permanentemente após cada
evento (e sob demanda com `state`).

---

## 3. Documentação (JavaDoc)

```powershell
powershell -ExecutionPolicy Bypass -File gerar-docs.ps1
# Abre em: docs/index.html
```

Ou diretamente:

```powershell
javadoc -d docs -encoding UTF-8 -charset UTF-8 -docencoding UTF-8 CausalMulticast\*.java
```

## 4. Premissas e decisões de projeto

1. **`ip`/`port` do construtor = grupo multicast de descoberta** (todos usam o
   mesmo). A porta unicast de dados é efêmera e anunciada via descoberta.
2. **Identidade do processo:** `"<host>:<porta-unicast>"`; relógios indexados por
   esse ID (em mapas), suportando **membership dinâmico**.
3. **Serialização** das mensagens via Java `Serializable` (datagramas < 64 KB).
4. **Deduplicação** por `msgId` (UUID), pois UDP pode duplicar/reordenar.
5. **Condição de entrega:** `m.vc[s] == VC(me,s)` **e** `∀q≠s: m.vc[q] ≤ VC(me,q)`.
   A igualdade no remetente recria o FIFO por software (UDP reordena) — diferença
   intencional em relação à forma `≤` da Figura 1.
6. **Condição de descarte:** `m.vc[s] < min_x MC[x][s]` (**estrito**), corrigindo
   um off-by-one da Figura 2 que causaria descarte prematuro. Em repouso, a
   **última** mensagem de cada remetente permanece no buffer até o sistema
   progredir — comportamento inerente ao mecanismo.
   - **Dependência de feedback (importante):** o `min` percorre **todos** os
     membros conhecidos. Uma mensagem só é descartada depois que **todos** a
     entregaram **e** isso retorna via vetores piggyback de mensagens
     posteriores. Consequência: a estabilização **só progride enquanto todos os
     membros continuam enviando**. Um membro conhecido que **não envia** (uma
     instância ociosa, um entrante que ainda não falou, ou um processo que caiu
     sem `LEAVE` e ainda não expirou) mantém sua coluna em 0 e **bloqueia o
     descarte de todas as mensagens** — o buffer cresce até esse membro enviar
     algo ou sair do grupo. É fiel ao algoritmo da Figura 2 (que pressupõe
     participação de todos); a alternativa seria um *heartbeat* de vetores, não
     implementado aqui. Para observar o descarte na demonstração, mantenha
     **todos** os membros enviando mensagens (cenário T3 do roteiro).
7. **Auto-entrega:** o remetente também entrega a própria mensagem (Figura 1).
8. **Premissa de membership:** o grupo se estabiliza antes do tráfego intenso;
   entrantes tardios são tratados em *best-effort*.
9. **`stdin` centralizado** no `ConsoleController` (uma única thread de leitura):
   o cliente e o middleware não leem o teclado simultaneamente.

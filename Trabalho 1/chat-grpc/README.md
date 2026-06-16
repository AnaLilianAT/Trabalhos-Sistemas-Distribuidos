# Chat com gRPC e Protobuf - ELC1018

## Pre-requisitos

- **JDK 17+**
- **Maven 3.8+**
- Conexao com a internet na primeira build (Maven baixa dependencias e o `protoc`)

## Build

A partir da raiz do projeto:

```bash
mvn clean compile
```

Para gerar um JAR:

```bash
mvn package
```

## Execucao

### 1) Servidor

Em um terminal:

```bash
mvn exec:java@server
```

Por default escuta na porta `50051`. Para usar outra porta:

```bash
mvn exec:java@server -Dexec.args="6000"
```

### 2) Clientes

Em outros terminais, um por usuario:

```bash
mvn exec:java@client
```

O cliente perguntara o nome de usuario via stdin. Tambem da para passar
parametros:

```bash
mvn exec:java@client -Dexec.args="localhost 50051 alice"
mvn exec:java@client -Dexec.args="localhost 50051 bob"
```

Comandos no chat:
- digite qualquer texto e Enter para enviar a mensagem para a sala
- `/quit` para sair (tambem funciona Ctrl-D / Ctrl-C)

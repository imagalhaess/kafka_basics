# Pix Kafka - Projeto de Estudo Apache Kafka

Projeto desenvolvido para consolidacao de aprendizados em **Apache Kafka**, resultante da [Formacao Kafka da Alura](https://cursos.alura.com.br/formacao-kafka). Este projeto foi realizado como parte do programa de capacitacao disponibilizado pela **NTT Data** aos seus colaboradores.

## Sobre o Projeto

Este projeto simula um sistema simplificado de transacoes **Pix** (sistema de pagamentos instantaneos brasileiro), utilizando Apache Kafka como message broker para comunicacao assincrona entre microservicos.

A arquitetura segue o padrao **Producer-Consumer**, demonstrando conceitos fundamentais do Kafka em um cenario proximo ao mundo real.

## Arquitetura

```
┌─────────────────┐         ┌─────────────────┐         ┌─────────────────┐
│                 │         │                 │         │                 │
│   Cliente HTTP  │────────>│   PIX PRODUTOR  │────────>│   KAFKA BROKER  │
│   (POST /pix)   │         │   (porta 8080)  │         │   (pix-topic)   │
│                 │         │                 │         │                 │
└─────────────────┘         └─────────────────┘         └────────┬────────┘
                                                                 │
                                                                 │
                                                                 v
┌─────────────────┐         ┌─────────────────┐         ┌─────────────────┐
│                 │         │                 │         │                 │
│   PostgreSQL    │<────────│  PIX CONSUMIDOR │<────────│   KAFKA BROKER  │
│   (aulakafka)   │         │   (porta 8083)  │         │   (pix-topic)   │
│                 │         │                 │         │                 │
└─────────────────┘         └─────────────────┘         └─────────────────┘
```

## Fluxo de Dados

1. Cliente envia requisicao POST para `/pix` com dados da transferencia
2. **Produtor** gera identificador unico (UUID), define status como `EM_PROCESSAMENTO` e persiste no banco
3. **Produtor** envia mensagem para o topico `pix-topic` no Kafka
4. **Consumidor** recebe a mensagem e valida as chaves Pix (origem e destino)
5. **Consumidor** atualiza o status para `PROCESSADO` ou `ERRO` conforme validacao

## Tecnologias Utilizadas

- **Java 17**
- **Spring Boot 3.5.9**
- **Spring Kafka** - Integracao com Apache Kafka
- **Spring Data JPA** - Persistencia de dados
- **PostgreSQL** - Banco de dados relacional
- **Apache Kafka** - Message broker
- **Lombok** - Reducao de boilerplate
- **Maven** - Gerenciamento de dependencias

## Estrutura do Projeto

```
pix/
├── pom.xml                          # POM pai (multi-modulo)
├── README.md
├── pixprodutor/                     # Modulo Produtor
│   ├── pom.xml
│   └── src/main/java/com/alura/pix/
│       ├── PixApplication.java      # Classe principal
│       ├── config/
│       │   └── ProducerKafkaConfig.java
│       ├── controller/
│       │   └── PixController.java
│       ├── service/
│       │   └── PixService.java
│       ├── dto/
│       │   ├── PixDTO.java
│       │   └── PixStatus.java
│       ├── model/
│       │   ├── Pix.java
│       │   └── Key.java
│       └── repository/
│           └── PixRepository.java
│
└── pixconsumidor/                   # Modulo Consumidor
    ├── pom.xml
    └── src/main/java/com/alura/pix/
        ├── PixApplication.java      # Classe principal
        ├── config/
        │   └── ConsumerKafkaConfig.java
        ├── consumidor/
        │   └── PixValidator.java    # Kafka Listener
        ├── dto/
        │   ├── PixDTO.java
        │   └── PixStatus.java
        ├── model/
        │   ├── Pix.java
        │   └── Key.java
        └── repository/
            ├── PixRepository.java
            └── KeyRepository.java
```

## Pre-requisitos

- JDK 17+
- Maven 3.8+
- Docker e Docker Compose (para Kafka e PostgreSQL)
- Apache Kafka rodando em `localhost:9092`
- PostgreSQL rodando em `localhost:5432`

## Configuracao do Banco de Dados

Crie o banco de dados e o usuario:

```sql
CREATE DATABASE aulakafka;
CREATE USER devuser WITH PASSWORD 'dev1234';
GRANT ALL PRIVILEGES ON DATABASE aulakafka TO devuser;
```

Insira algumas chaves Pix validas para teste:

```sql
INSERT INTO keys (chave) VALUES ('11999999999');
INSERT INTO keys (chave) VALUES ('22888888888');
INSERT INTO keys (chave) VALUES ('teste@email.com');
```

## Executando o Projeto

### 1. Iniciar Kafka (via Docker)

```bash
docker-compose up -d
```

Ou manualmente:

```bash
# Zookeeper
docker run -d --name zookeeper -p 2181:2181 confluentinc/cp-zookeeper:latest

# Kafka
docker run -d --name kafka -p 9092:9092 \
  -e KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
  confluentinc/cp-kafka:latest
```

### 2. Compilar o projeto

```bash
mvn clean install
```

### 3. Executar os modulos

**Terminal 1 - Produtor:**
```bash
cd pixprodutor
mvn spring-boot:run
```

**Terminal 2 - Consumidor:**
```bash
cd pixconsumidor
mvn spring-boot:run
```

## Testando a API

### Criar uma transacao Pix

```bash
curl -X POST http://localhost:8080/pix \
  -H "Content-Type: application/json" \
  -d '{
    "chaveOrigem": "11999999999",
    "chaveDestino": "22888888888",
    "valor": 150.00
  }'
```

### Resposta esperada

```json
{
  "identifier": "550e8400-e29b-41d4-a716-446655440000",
  "chaveOrigem": "11999999999",
  "chaveDestino": "22888888888",
  "valor": 150.00,
  "dataTransferencia": "2024-01-15T10:30:00",
  "status": "EM_PROCESSAMENTO"
}
```

Apos processamento pelo consumidor, o status sera atualizado para `PROCESSADO` ou `ERRO`.

## Conceitos Kafka Demonstrados

- **Topics**: Topico `pix-topic` para mensagens de transacoes
- **Producers**: Envio de mensagens com chave (identifier) e valor (PixDTO)
- **Consumers**: Consumer Group `grupo` para processamento das mensagens
- **Serialization**: JSON Serializer/Deserializer para objetos Java
- **Consumer Groups**: Gerenciamento de offset automatico pelo Spring Kafka

## Configuracoes

### Produtor (application.yml)

| Propriedade | Valor | Descricao |
|-------------|-------|-----------|
| server.port | 8080 | Porta do servidor |
| spring.kafka.bootstrap-servers | localhost:9092 | Endereco do Kafka |

### Consumidor (application.yml)

| Propriedade | Valor | Descricao |
|-------------|-------|-----------|
| server.port | 8083 | Porta do servidor |
| spring.kafka.bootstrap-servers | localhost:9092 | Endereco do Kafka |

## Autor

**Isabela M.**
- GitHub: [@imagalhaess](https://github.com/imagalhaess)
- Email: magalhaes569@gmail.com

## Referencias

- [Formacao Kafka - Alura](https://cursos.alura.com.br/formacao-kafka)
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Spring for Apache Kafka](https://spring.io/projects/spring-kafka)

## Licenca

Este projeto foi desenvolvido para fins educacionais como parte do programa de capacitacao da NTT Data.

# Documentacao de Arquitetura e Fluxos de Negocio

## 1. Contexto

O projeto `fase_4_kafka` implementa um sistema de captacao e validacao de comentarios de usuarios. O objetivo de negocio e receber um comentario associado a uma avaliacao de 1 a 5 estrelas, encaminhar o comentario para processamento assincrono, avaliar com inteligencia artificial a coerencia, o sentimento e o tom da mensagem e disponibilizar os resultados processados.

A fase atual utiliza:

- Streamlit como interface web;
- FastAPI como API REST;
- Apache Kafka como middleware de mensageria;
- Apache Zookeeper para coordenacao do Kafka;
- MongoDB como armazenamento dos resultados processados;
- OpenAI como mecanismo de avaliacao, com suporte a mock local;
- Docker Compose para orquestracao do ambiente;
- Kowl para visualizacao dos topicos e mensagens.

## 2. Objetivos de negocio

1. Permitir que o usuario envie uma opiniao sobre um produto, atendimento ou experiencia.
2. Associar o comentario a uma avaliacao numerica de 1 a 5 estrelas.
3. Processar a opiniao sem bloquear o usuario aguardando a resposta da IA.
4. Identificar comentarios validos, agressivos, discriminatorios ou incoerentes com a avaliacao.
5. Persistir comentarios analisados para consulta posterior.
6. Consultar os resultados mais recentes sem alterar o volume armazenado.

## 3. Visao arquitetural

```mermaid
flowchart LR
    U[Usuario] --> S[Streamlit :8501]
    S -->|POST /feedback| F[FastAPI :8000]
    F -->|JSON| P[Kafka Producer]
    P -->|Topico feedback| K[Apache Kafka :9092]
    K --> C[Kafka Consumer]
    C -->|Prompt e comentario| O[OpenAI API]
    O -->|descricao + status| C
    C -->|Insercao do documento| M[(MongoDB :27017)]
    S -->|GET /get-feedback| F
    F -->|Consulta dos 10 registros| M
    W[Kowl :8080] -->|Observabilidade| K
    Z[Zookeeper :2181] <-->|Coordenacao| K
```

O fluxo usa arquitetura orientada a eventos no processamento principal:

- O front-end nao chama a OpenAI diretamente.
- A API nao persiste o comentario original imediatamente.
- O produtor publica uma mensagem no Kafka.
- O consumidor aciona a IA e persiste o documento final.
- A leitura consulta o MongoDB diretamente.

## 4. Componentes

| Componente | Responsabilidade | Implementacao |
|---|---|---|
| Streamlit | Capturar comentario e avaliacao; listar resultados | `frontend/streamlit.py` |
| FastAPI | Expor contrato HTTP e produzir eventos | `backend/fast_api.py` |
| Kafka Producer | Criar/verificar topico e publicar evento JSON | `backend/kafka_producer.py` |
| Kafka | Desacoplar recepcao da analise | Topico `feedback` |
| Kafka Consumer | Consumir, analisar e persistir eventos | `backend/kafka_consumer.py` |
| OpenAI Client | Avaliar o comentario | `backend/api_client.py` |
| MongoDB | Armazenar resultados processados | Banco `local`, colecao `feedback` |
| Kowl | Inspecionar topicos e mensagens | Porta 8080 |

### Estrutura relevante

```text
fase_4_kafka/
├── frontend/
│   ├── streamlit.py
│   ├── Dockerfile
│   └── requirements.txt
├── backend/
│   ├── fast_api.py
│   ├── kafka_producer.py
│   ├── kafka_consumer.py
│   ├── api_client.py
│   ├── mongodb.py
│   ├── config.py
│   ├── Dockerfile.fast_api
│   ├── Dockerfile.kafka_consumer
│   └── requirements.txt
├── docker-compose.yml
├── main.py
└── README_NEW.md
```

## 5. Modelo de dominio

### Entrada da avaliacao

| Campo | Tipo | Origem | Regras implementadas |
|---|---|---|---|
| `comment` | string | Streamlit/POST | Campo textual obrigatorio pelo Pydantic |
| `rating` | inteiro | Streamlit/POST | Slider com 1 a 5 no front-end |

No backend, `rating` nao possui validacao de intervalo via Pydantic. Chamadas externas podem enviar qualquer valor inteiro aceito pela conversao do modelo.

### Evento Kafka

```json
{
  "comment": "O atendimento foi rapido e eficiente.",
  "rating": 5
}
```

O topico Kafka usado por produtor e consumidor e `feedback`.

### Resultado persistido

| Campo | Tipo | Descricao |
|---|---|---|
| `_id` | ObjectId | Identificador gerado pelo MongoDB |
| `comment` | string | Comentario original recebido |
| `rating` | inteiro | Avaliacao original de 1 a 5 |
| `descricao` | string | Resumo da opiniao e sentimento |
| `status` | string | `aprovado` ou `reprovado` |

A resposta da API de consulta identifica o registro como `id`, convertendo `_id` para texto.

```json
{
  "id": "65f123...",
  "comment": "O atendimento foi rapido e eficiente.",
  "rating": 5,
  "descricao": "Comentario positivo e coerente com uma avaliacao alta.",
  "status": "aprovado"
}
```

## 6. Contratos da API

### Enviar comentario

**Endpoint:** `POST /feedback/`

**Corpo:**

```json
{
  "comment": "O atendimento poderia ser mais rapido.",
  "rating": 3
}
```

**Resposta atual:**

```json
{
  "status": "Enviado para o topico kafka",
  "descricao": "Aguardando processamento"
}
```

**Semantica:** a API confirma apenas o envio para o produtor; nao confirma o processamento da IA nem a persistencia no MongoDB.

### Consultar feedbacks

**Endpoint:** `GET /get-feedback/`

**Resposta:** lista com ate 10 registros.

**Ordenacao:** `_id` decrescente, ou seja, insercoes mais recentes primeiro.

**Semantica:** consulta diretamente o banco MongoDB. Feedbacks ainda pendentes no Kafka nao aparecem nessa consulta.

## 7. Fluxos de negocio

### 7.1 Fluxo feliz: envio e analise de comentario

```mermaid
sequenceDiagram
    actor U as Usuario
    participant S as Streamlit
    participant API as FastAPI
    participant P as Kafka Producer
    participant K as Kafka
    participant C as Kafka Consumer
    participant AI as OpenAI
    participant DB as MongoDB

    U->>S: Digita comentario e escolhe estrelas
    U->>S: Clica em Enviar
    S->>API: POST /feedback/ com JSON
    API->>API: Valida Evaluation
    API->>P: produce_feedback(comment, rating)
    P->>K: Publica mensagem no topico feedback
    P-->>API: Callback/entrega processada pelo producer
    API-->>S: Status enviado para o topico
    S-->>U: Exibe confirmacao de envio
    K-->>C: Entrega mensagem
    C->>AI: Envia comentario e avaliacao no prompt
    AI-->>C: Retorna descricao e status
    C->>DB: Insere comentario, avaliacao, descricao e status
    C->>K: Confirma offset manualmente
```

**Resultado de negocio:** o registro processado fica disponivel na aba "Ver Feedbacks".

### 7.2 Fluxo: consulta dos resultados

```mermaid
sequenceDiagram
    actor U as Usuario
    participant S as Streamlit
    participant API as FastAPI
    participant DB as MongoDB

    U->>S: Abre a aba Ver Feedbacks
    S->>API: GET /get-feedback/
    API->>DB: find().sort(_id=-1).limit(10)
    DB-->>API: Documentos encontrados
    API-->>S: Lista JSON com id, comment, rating, descricao e status
    S-->>U: Renderiza os dez resultados recentes
```

Nenhum endpoint de atualizacao ou exclusao esta implementado nesta fase.

### 7.3 Fluxo: Kafka indisponivel

1. Streamlit envia o comentario ao FastAPI.
2. `KafkaFeedbackProducer` tenta localizar ou criar o topico.
3. Uma falha de broker pode impedir a publicacao.
4. O metodo nao transforma essa falha em erro HTTP ou estado persistido claro.
5. A API retorna a mensagem de envio mesmo sem garantia de entrega visivel ao usuario.

**Risco arquitetural:** a resposta atual representa uma tentativa de envio, nao uma confirmacao transacional ponta a ponta.

### 7.4 Fluxo: IA indisponivel

Com `MOCK_OPENAPI_SERVICE=True`, o consumidor nao chama a OpenAI e gera:

```json
{
  "descricao": "Nao foi possivel avaliar, esse e o resultado padrao do sistema! Ative o servico de IA para uma analise real.",
  "status": "reprovado"
}
```

Esse documento ainda e persistido no MongoDB e o offset e confirmado.

Com o modo real, uma falha externa ou erro de parse da resposta JSON:

1. lanca uma excecao no loop do consumidor;
2. nao insere o registro;
3. nao confirma o offset;
4. registra a excecao no stdout;
5. aguarda 100 ms e tenta processar novamente a mensagem.

Isso implementa retry por redelivery dentro do mesmo loop, mas nao possui retry com backoff, limite de tentativas ou dead-letter queue.

### 7.5 Fluxo: MongoDB indisponivel

1. O consumidor recebe o comentario.
2. A OpenAI conclui a analise.
3. A insercao no MongoDB falha.
4. A excecao impede o commit manual.
5. A mensagem nao e considerada processada pelo grupo.
6. Em uma nova entrega, o processamento pode ser repetido.

O mecanismo nao distingue falha temporaria de dados invalidos.

## 8. Regras de avaliacao da IA

O prompt instruido ao modelo determina os resultados esperados:

- Uma descricao de ate 40 palavras;
- `status = aprovado` quando o comentario parece valido, nao agressivo e nao discriminatorio;
- `status = reprovado` em caso contrario;
- A avaliacao em estrelas deve fazer sentido em relacao ao texto;
- A resposta deve seguir exclusivamente um objeto JSON com `descricao` e `status`.

O resultado real depende da resposta do modelo e esta sujeito a variacao. O backend nao valida estruturalmente se `status` esta limitado aos dois valores esperados nem se `descricao` existe.

## 9. Configuracao

### Variaveis de ambiente

| Variavel | Componente | Valor Docker | Finalidade |
|---|---|---|---|
| `FASTAPI_HOST` | Streamlit | `fastapi` | Nome de rede do FastAPI |
| `MONGO_URI` | API e consumidor | `mongodb://mongodb:27017/` | Conexao MongoDB |
| `KAFKA_BROKER` | API, produtor e consumidor | `kafka:29092` | Broker interno |
| `API_KEY` | Consumidor/API backend | `.env` | Credencial OpenAI |
| `MOCK_OPENAPI_SERVICE` | Consumidor/API backend | `.env` | Ativar ou desativar mock |

No ambiente local:

- `FASTAPI_HOST` usa `localhost`;
- `MONGO_URI` usa `mongodb://localhost:27017/`;
- `KAFKA_BROKER` usa `localhost:9092`.

## 10. Execucao

### Docker Compose

Na raiz deste diretorio:

```bash
docker-compose up --build
```

Ordem logica dos componentes:

1. Zookeeper;
2. Kafka;
3. MongoDB;
4. FastAPI;
5. Kafka Consumer;
6. Streamlit;
7. Kowl.

URLs:

| Servico | URL |
|---|---|
| Interface | http://localhost:8501 |
| Documentacao FastAPI | http://localhost:8000/docs |
| Kowl | http://localhost:8080 |

### Executar localmente

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
python main.py
```

Antes da execucao local, Zookeeper, Kafka e MongoDB devem estar ativos. O script `main.py` inicia Streamlit, Kafka Consumer e FastAPI em processos ou threads independentes.

### Ativar mock da IA

Defina no `.env` usado pelo backend:

```env
MOCK_OPENAPI_SERVICE=True
```

Modo real:

```env
MOCK_OPENAPI_SERVICE=False
API_KEY=sua_chave
```

## 11. Qualidade, seguranca e operacao

### Pontos fortes

- Desacoplamento entre recepcao e processamento.
- Consumer com grupo e commit manual.
- Topico criado automaticamente pelo produtor.
- MongoDB desacoplado por nome de rede no Docker.
- Mock para desenvolvimento sem custo de API.
- Interface simples com consulta dos resultados mais recentes.

### Riscos e limitacoes atuais

1. A API nao confirma entrega do evento no Kafka.
2. O produtor nao aguarda explicitamente a entrega.
3. Nao existe identificador de correlacao entre requisicao HTTP e documento persistido.
4. Nao existe status intermediario de processamento no MongoDB.
5. Nao existe paginação na consulta.
6. Nao existe validacao de faixa de `rating` no backend.
7. Comentarios vazios ou apenas em branco nao sao rejeitados.
8. Nao existe chave de particionamento ou metadados de rastreabilidade no evento.
9. Nao existe dead-letter topic.
10. O consumidor nao registra detalhes estruturados nem metricas.
11. O modelo OpenAI nao tem timeout ou politica de retry no cliente.
12. Respostas invalidas da IA sao tratadas como erro de processamento.
13. O commit manual ocorre somente apos sucesso da analise e persistencia.

### Consideracoes de seguranca

- Nao enviar a chave OpenAI ao repositório ou ao front-end.
- Usar Docker secrets ou secret manager em ambientes nao locais.
- Restringir portas publicas de MongoDB e Kafka.
- Aplicar TLS e autenticacao ao Kafka, MongoDB e API em ambiente real.
- Validar tamanho e conteudo dos comentarios.
- Limitar taxa de requisicoes para controlar custo da API de IA.
- Remover logs que possam conter dados pessoais ou comentarios sensiveis.

### Resiliencia recomendada

Para evoluir o produto com seguranca de operacao, recomenda-se:

- adicionar um correlation ID ao evento;
- persistir estados `recebido`, `processando`, `concluido` e `falha`;
- validar `rating` entre 1 e 5;
- rejeitar comentario vazio;
- criar dead-letter topic;
- configurar retry com backoff e limite de tentativas;
- confirmar entrega do Kafka antes de responder ao cliente;
- validar o JSON da IA por schema;
- implementar health checks e observabilidade;
- isolar os bancos por ambiente e configurar volume persistente do MongoDB;
- adicionar testes de contrato HTTP, consumidor Kafka e integracao com MongoDB.

## 12. Criterios de aceite

Uma entrega da fase esta funcional quando:

1. Streamlit estiver acessivel na porta 8501.
2. FastAPI estiver acessivel na porta 8000.
3. Kafka estiver ativo e o topico `feedback` puder ser criado ou localizado.
4. Kafka Consumer estiver conectado ao grupo `feedback_process`.
5. MongoDB estiver conectado ao banco `local`.
6. Um POST com comentario e avaliacao retornar o status de envio.
7. O consumidor produzir resultado com `descricao` e `status`.
8. O resultado estiver persistido na colecao `feedback`.
9. A aba "Ver Feedbacks" listar o resultado no topo da lista.
10. O modo mock puder ser usado sem chamar a OpenAI.

# Projeto de Portfólio — Fase 1 (Engenharia de Dados Clássica)

Quero construir um projeto chamado **Real-time ETL Pipeline com dados reais da Brapi**.

## Objetivo
- Demonstrar habilidades em ETL, mensageria e observabilidade.
- Stack principal: **Python**.
- Infra local: **Docker Compose**.
- Componentes: **Kafka, PostgreSQL, Prometheus, Grafana**.
- Pipeline: **ingestão -> transformação -> carga**.
- Incluir explicações didáticas (ELI5) em cada fase.

## Escopo Fechado desta Fase
- Entregar um **MVP funcional ponta a ponta** com dados reais/semirreais da Brapi.
- Focar somente em arquitetura clássica de dados (sem agentes de decisão).
- Garantir execução local reproduzível para demo técnica.

## Fora de Escopo (nesta fase)
- LangGraph, RabbitMQ, InfluxDB.
- Projeto de multiagente com decisão crítica/fraude.
- Qualquer expansão além do MVP necessário para demo.

## Execução com Multiagentes em Paralelo (4 frentes)

[Agente A - Infra]
Responsável por:
- Criar `docker-compose.yml` com serviços necessários (`kafka`, `postgres`, `prometheus`, `grafana`, `app`).
- Configurar diretórios de infra em `infra/prometheus` e `infra/grafana`.
- Garantir que `docker compose up` suba o ambiente base sem falhas.

[Agente B - Ingestão]
Responsável por:
- Implementar cliente Brapi em `src/connectors/brapi_client.py`.
- Implementar `ingest_agent` em `src/agents/ingest_agent.py`.
- Publicar eventos brutos em `stocks.raw`.
- Adicionar retry com backoff e logs estruturados.
- Configurar variáveis em `.env.example` (sem segredos reais).

[Agente C - Transformação e Carga]
Responsável por:
- Implementar `transform_agent` em `src/agents/transform_agent.py` para normalizar e validar eventos.
- Publicar eventos válidos em `stocks.curated` e inválidos em `stocks.dlq`.
- Implementar `load_agent` em `src/agents/load_agent.py` para gravar no PostgreSQL com idempotência.
- Criar migrations iniciais em `db/migrations`.

[Agente D - Observabilidade e Documentação]
Responsável por:
- Instrumentar métricas Prometheus (latência, throughput, erros) por agente.
- Criar dashboard inicial no Grafana com visão end-to-end.
- Criar/atualizar `README.md` com:
  - arquitetura,
  - como rodar,
  - fluxo de dados,
  - validação,
  - trade-offs,
  - próximos passos.

## Critérios de Pronto (Definition of Done)
1) Ambiente sobe com `docker compose up` e serviços ficam saudáveis.
2) Pipeline completo funciona: ingestão -> transformação -> carga.
3) Eventos inválidos chegam em `stocks.dlq` de forma verificável.
4) Carga no PostgreSQL é idempotente (sem duplicação indevida).
5) Dashboard mostra métricas mínimas de operação.
6) README permite reprodução em máquina limpa.

## Regras Gerais de Execução
1) Trabalhar em fases curtas e reportar progresso por fase.
2) Não expandir escopo além de MVP.
3) Evitar editar os mesmos arquivos entre frentes sem necessidade.
4) Ao final, consolidar integração e entregar checklist de testes ponta a ponta.
5) Em cada entrega parcial, incluir ELI5:
   - o que foi feito,
   - por que isso existe,
   - como validar.

## Ordem Recomendada
1) Subir infraestrutura base.
2) Entregar ingestão.
3) Entregar transformação e carga.
4) Instrumentar observabilidade.
5) Consolidar documentação e testes E2E.

## Próxima Fase (Projeto Separado)
Após concluir esta fase, iniciar um **novo projeto independente** para **multiagente + decisão crítica**.

---

**Instrução para execução no Claude:**  
Comece agora pela execução paralela das 4 frentes e depois faça a integração final.

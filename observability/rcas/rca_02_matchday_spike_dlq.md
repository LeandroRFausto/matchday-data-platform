# RCA-02 — Preservação At-Least-Once e Roteamento DLQ no Streaming de Bilheteria Matchday

- **Data:** 24/12/2026
- **Severidade:** Média (incidente real observado e corrigido durante validação da Fase 2)
- **Componente:** Pub/Sub `matchday-ticket-events-sub` + `ingestion/streaming/pubsub_worker.py`

## 1. Sintoma Observado em Execução Real
Durante o teste de rajada com `250` eventos de bilheteria vinculados a 5 clássicos cariocas reais (`554764..554844`), o consumidor síncrono leu todos os `250` eventos nos 3 primeiros lotes (`100 + 100 + 50`), mas na 4ª iteração do loop `while` o `subscriber.pull(timeout=10.0)` aguardou em fila vazia e lançou `google.api_core.exceptions.DeadlineExceeded` antes de chegar ao passo de `acknowledge()`.

## 2. Causa Raiz
A API gRPC síncrona do Pub/Sub bloqueia até o timeout quando não há mais mensagens na fila em vez de retornar lista vazia imediatamente.

## 3. Comportamento de Resiliência Comprovado (Zero Perda de Dados)
- Como o worker aplica **ACK somente após persistência confirmada no GCS Raw + BigQuery** (semântica **At-Least-Once**), **0 das 250 mensagens foram perdidas** durante a falha.
- Após tratar `DeadlineExceeded` como condição de término de drenagem (`except DeadlineExceeded: break`), a re-execução processou exatamente as **250 mensagens**:
  - **240 eventos válidos** carregados em `raw.bilheteria_eventos` (e deduplicados por `id_evento` no `MERGE` da Silver).
  - **10 eventos corrompidos** (`4%`, valor negativo ou `tipo_movimento` inválido) isolados em `gs://matchday-data-platform-dev-dlq/bilheteria_streaming/dt=2026-12-24/dlq_20261224T142112Z.jsonl`.

## 4. Ações Preventivas
- Timeout adaptativo (`3s` após iniciar leitura) com tratamento explícito de `DeadlineExceeded` em `pubsub_worker.py`.
- Deduplicação idempotente por `id_evento` (`QUALIFY ROW_NUMBER()` + `MERGE`) em `silver.stg_bilheteria_eventos` garantindo proteção contra reentregas At-Least-Once.

# Guia Didático de MLOps & Vertex AI — Matchday Data Platform (Foco Entrevista Leega)

Este guia foi escrito para você dominar 100% a arquitetura de **MLOps na GCP** implementada na Fase 4 e responder com segurança qualquer pergunta técnica do Gestor ou do Cliente.

---

## 1. O Problema Real de Negócio que Resolvemos

> **Cenário da entrevista:** *"O time de Ciência de Dados roda um Jupyter Notebook toda segunda-feira, exporta um CSV com o risco de lesão dos jogadores e manda no WhatsApp da comissão técnica."*

**Por que isso é frágil em produção?**
1. **Dependência manual:** se o cientista faltar ou o notebook quebrar, a comissão técnica fica sem o relatório antes do treino.
2. **Sem governança/versionamento:** ninguém sabe qual versão do modelo gerou a previsão da semana passada.
3. **Risco de Data Leakage:** notebooks exploratórios frequentemente misturam dados futuros no treino e superestimam a acurácia.
4. **Custo desperdiçado se mal arquitetado:** muita gente sobe um *Vertex AI Online Endpoint* ligado 24/7 para algo que só roda 1x por semana!

---

## 2. Como Nossa Arquitetura Serverless Resolve (4 Peças-Chave)

```text
gold.fct_desempenho_partidas
   └─> ml.features_risco_lesao       (Features D+0 sem data leakage: ACWR + LAG de lesões prévias)
         └─> BigQuery ML             (Baseline Logistic Regression vs. XGBoost regularizado)
               └─> Vertex AI Model Registry (`matchday-injury-risk-model`, alias `@champion`)
                     └─> ML.EXPLAIN_PREDICT (Inferência Batch Semanal + Shapley -> gold.fct_previsao_risco_lesao)
                           ├─> Streamlit / FastAPI (Fase 5 — visualização e API)
                           └─> risk_alert_notifier.py (Alerta automático só para faixa ALTO — fim do CSV!)
```

### Mapa Mental dos 4 Serviços de Vertex AI (Cola de Entrevista)
- **Vertex AI Workbench:** onde o Cientista de Dados experimenta em notebooks gerenciados *(não vai para produção)*.
- **Vertex AI Model Registry:** o "Git/catálogo oficial de modelos" da GCP. No nosso projeto, o BigQuery ML registra o modelo XGBoost automaticamente lá via `MODEL_REGISTRY = 'VERTEX_AI'` com o alias **`@champion`**.
- **Batch Prediction vs. Online Endpoint:**
  - **Batch (o que usamos):** roda em lote 1x por semana, grava em `gold.fct_previsao_risco_lesao` e **desliga imediatamente** (**custo ocioso = R\$ 0,00**).
  - **Online Endpoint:** API ligada 24/7 para respostas em milissegundos (ex.: detecção de fraude no cartão em tempo real) — **desnecessário** para boletim semanal de lesão!
- **Orquestração:** em vez de pagar ~R\$ 1.800/mês por um Cloud Composer (GKE) ligado 24/7 só para rodar 1x por semana, usamos **Cloud Scheduler + Cloud Workflows** (centavos por mês).

---

## 3. Decisões Sêniores que Você Pode Defender na Entrevista

1. **Prevenção real de Data Leakage:**
   - Durante a exploração com `ML.DESCRIBE_DATA`, identificamos que `lesoes_anteriores_12m` acumulava o resultado da própria rodada atual.
   - Corrigimos com `LAG(lesoes_anteriores_12m) OVER (PARTITION BY id_atleta ORDER BY data_partida_utc, id_partida)` para garantir que o modelo só enxergue eventos **estritamente anteriores** à partida.
   - Além disso, usamos **split cronológico (`DATA_SPLIT_METHOD = 'SEQ'` por `data_partida`)** — nunca treinamos com jogos de setembro para prever jogos de abril!
2. **Baseline vs. Modelo Principal (`ml.model_comparison_metrics`):**
   - Sempre comparamos um modelo simples (`LOGISTIC_REG`) contra um modelo mais sofisticado (`BOOSTED_TREE_CLASSIFIER` com `MAX_TREE_DEPTH = 4` e `L2_REG = 2.0` para evitar overfitting em base média).
   - **Métrica de negócio:** em lesões esportivas, um **Falso Negativo** (não avisar que o jogador vai se lesionar) custa muito mais caro do que um **Falso Positivo** (colocar o jogador em treino regenerativo). Por isso priorizamos **Recall** e **ROC-AUC** com `AUTO_CLASS_WEIGHTS = TRUE`, e não apenas *Accuracy*.
3. **Explicabilidade para o Departamento Médico (`ML.EXPLAIN_PREDICT` — Shapley):**
   - Treinadores e fisiologistas não confiam em "caixa-preta". Ao gravar `top_fator_risco_1` e `top_fator_risco_2` (Shapley values) junto com a probabilidade, o boletim explica *por que* o risco está alto (ex.: `acwr_carga_aguda_cronica (+0.214)` e `sprints_totais (+0.118)`).

---

## 4. Perguntas Prováveis na Entrevista (e Respostas Curtas)

- **"Você usou BigQuery ML, mas e se o Cientista de Dados treinar em Python com PyTorch/LightGBM?"**
  - *Resposta:* "O padrão arquitetural não muda! Quando o modelo é tabular e os dados já estão no BigQuery, BQML + `MODEL_REGISTRY = 'VERTEX_AI'` entrega o menor TCO e zero movimentação de dados. Se o time de DS precisar de Python/PyTorch customizado, empacotamos o treino em um container Docker rodando em *Vertex AI Custom Training* (orquestrado por *Vertex AI Pipelines*), registramos o artefato no mesmo **Vertex AI Model Registry** e rodamos *Vertex AI Batch Prediction* lendo e escrevendo no BigQuery."
- **"Por que você não subiu um Endpoint Online no Vertex AI?"**
  - *Resposta:* "Por FinOps e aderência ao caso de uso. O boletim de risco de lesão é consumido antes dos treinos da semana (latência de horas, não milissegundos). Inferência batch gravando na Gold + leitura em cache pelo Streamlit/Firestore elimina custo fixo 24/7 de VM/GPU."
- **"Como vocês lidam com degradação do modelo (Data Drift) ao longo do campeonato?"**
  - *Resposta:* "Monitoramos continuamente a distribuição das features de entrada (ex.: média de ACWR e `nivel_fadiga_ck` via `ML.DESCRIBE_DATA` / Dataplex Data Profile) e comparamos semanalmente as previsões gravadas com as lesões reais registradas no departamento médico. Se o Recall ou ROC-AUC cair abaixo do limiar acordado, o pipeline dispara retreinamento, valida contra o `@champion` atual e só promove a nova versão se superar o baseline."

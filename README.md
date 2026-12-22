# Pipeline Financeiro de Câmbio e Macroeconomia (Prefect 3 + PostgreSQL)

Pipeline de dados dockerizado e orquestrado com **Prefect 3** para monitoramento diário de taxas de câmbio (`USD-BRL`, `EUR-BRL`, `GBP-BRL`) 
e séries macroeconômicas brasileiras (**PTAX** e **Meta Selic** do Banco Central do Brasil), com cálculo de indicadores técnicos, 
geração de alertas idempotentes e auditoria completa de execuções.


Escopo dos dados: consulta em 2 APIs externas e públicas para extração de dados de taxas de câmbio.

    # ENDPOINT 1. AwesomeAPI - 60 daily candles for USD-BRL
    curl -sS -i "https://economia.awesomeapi.com.br/json/daily/USD-BRL/60" | head -n 30

    # ENDPOINT 2. Banco Central (SGS) - classical series 1 (USD sell PTAX) with recent date window
    curl -sS -i "https://api.bcb.gov.br/dados/serie/bcdata.sgs.1/dados?formato=json&dataInicial=01/10/2026&dataFinal=22/12/2026" | head -n 30

    # ENDPOINT 3. Banco Central (SGS) - classical series 432 (Selic target rate)
    curl -sS -i "https://api.bcb.gov.br/dados/serie/bcdata.sgs.432/dados?formato=json&dataInicial=01/10/2026&dataFinal=22/12/2026" | head -n 30


> **Vídeo de Apresentação:
https://youtu.be/eRqjyQZpOFY


---

## 1. Problema e Contexto

Analistas financeiros, equipes de tesouraria e sistemas internos precisam acompanhar diariamente a variação de moedas estrangeiras frente ao Real, comparar cotações de mercado com a referência oficial do Banco Central (**PTAX**) e identificar movimentos atípicos (quedas/altas bruscas, sobrecompra/sobrevenda ou rompimento de bandas de volatilidade).

Fazer essa coleta manualmente ou por scripts soltos gera riscos clássicos de engenharia de dados: duplicidade de registros em reexecuções, ausência de histórico auditável, falhas silenciosas quando uma API pública oscila e falta de observabilidade sobre o status diário das cargas. Este projeto resolve esses pontos com um pipeline automatizado, resiliente, idempotente e reproduzível via `docker compose up`.

---

## 2. Arquitetura da Solução (Visualizar no [mermaid](https://mermaid.live/) )

```mermaid
flowchart LR
    subgraph Fontes["Fontes Públicas (sem API Key)"]
        A1["AwesomeAPI\n/json/daily/{par}/60"]
        A2["Banco Central (SGS)\nSéries 1 (PTAX) e 432 (Selic)"]
        A3["Fallback Offline\ndata/mock/*.json"]
    end

    subgraph Runner["Container: fx-pipeline-runner (Prefect 3.7.6)"]
        T1["extract-fx-quotes\n(retries: 3 | 5s, 10s, 20s)"]
        T2["extract-bcb-macro\n(retries: 3 | 5s, 10s, 20s)"]
        T3["load-fx-quotes\n(UPSERT)"]
        T4["load-bcb-macro\n(UPSERT)"]
        T5["compute-and-load-indicators\n(SMA-7, SMA-20, RSI-14, Bollinger)"]
        T6["evaluate-and-dispatch-alerts\n(ON CONFLICT DO NOTHING)"]
        H1["Hooks: _on_completion_hook\n_on_failure_hook"]
    end

    subgraph Infra["Observabilidade e Persistência"]
        PUI["Prefect Server\nUI :4200 (SQLite interno)"]
        DB[("PostgreSQL 16\nfinance_db")]
    end

    A1 & A3 --> T1
    A2 & A3 --> T2
    T1 --> T3 --> T5 --> T6
    T2 --> T4
    T3 & T4 & T5 & T6 --> DB
    H1 --> DB
    Runner --> PUI
```

### Camadas e Tabelas no PostgreSQL (`sql/001_init.sql`)
- **`assets`**: catálogo de pares monitorados (`USD-BRL`, `EUR-BRL`, `GBP-BRL`).
- **`raw_quotes`**: histórico diário de câmbio ancorado em meia-noite UTC do dia de negociação BRT, com `UNIQUE (asset_symbol, timeframe, candle_at, source)`.
- **`macro_series`**: séries diárias do BCB SGS (`1`: PTAX venda, `432`: Meta Selic), com chave primária `(series_code, ref_date)`.
- **`technical_indicators`**: variação percentual diária, `SMA-7`, `SMA-20`, `RSI-14` (Wilder) e Bandas de Bollinger `(20, 2)` com chave primária `(asset_symbol, timeframe, candle_at)`.
- **`alerts`**: alertas deduplicados por `(asset_symbol, timeframe, candle_at, rule_code)`.
- **`pipeline_runs`**: log de auditoria *append-only* de cada execução (`RUNNING`, `SUCCESS`, `FAILED`).
- **`vw_usd_daily_overview`**: view analítica que cruza `USD-BRL` (AwesomeAPI), indicadores técnicos, `PTAX` (calculando `spread_vs_ptax`) e `Meta Selic`.

---

## 3. Ferramentas Utilizadas e Justificativas

| Ferramenta                            | Papel                                     | Justificativa                                                                                                     |
| **Prefect 3.7.6**                     | Orquestração, agendamento, retries e UI   | Fluxos escritos em Python puro com menor *overhead* operacional e menor consumo de memória no                     |
|                                       | Docker Compose do que Apache Airflow.     |                                                                                                                   |
| **PostgreSQL 16**                     | Persistência analítica e auditoria        | Suporte robusto a `UPSERT` (`ON CONFLICT`), `JSONB` para payload bruto, constraints de integridade e views SQL.   |
| **Python 3.12 + httpx + Pydantic**    | Extração, validação e regras de negócio   | Código modular, tipado e validado na entrada, separando falhas transitórias (retentáveis) de falhas permanentes.  |
| **pytest**                            | Testes unitários                          | Valida cálculos matemáticos e casos de borda dos indicadores e regras de alerta independentemente do banco/API.   |
| **Docker Compose**                    | Empacotamento e reprodutibilidade         | Sobe banco, servidor Prefect e *runner* do pipeline com um único comando, sem configuração manual prévia.         |

---

## 4. Como Executar do Zero

### Pré-requisitos
- Docker e Docker Compose instalados.
- Portas locais `4200` (Prefect UI) e `5432` (PostgreSQL) disponíveis.

### Passos
```bash
# 1. Clone o repositório
git clone https://github.com/leonirz/fx-workflow-prefect.git
cd fx-workflow-prefect

# 2. Crie o arquivo de ambiente a partir do exemplo
cp .env.example .env

# 3. Suba todos os serviços (PostgreSQL, Prefect Server e Pipeline Runner)
docker compose up -d --build

# 4. Confira se o deployment foi registrado e está pronto
docker compose logs --tail=20 pipeline-runner
```

### Acesso à UI e Execução Manual
- **Prefect UI:** `http://localhost:4200`
- **Agendamento automático:** dias úteis às `18:00` (`America/Sao_Paulo`, configurável via `PIPELINE_CRON`).
- **Disparo manual via CLI:**
  ```bash
  # Execução normal (APIs ao vivo)
  docker compose exec pipeline-runner prefect deployment run 'fx-bcb-market-pipeline/fx-bcb-daily-monitoring'

  # Execução offline usando fixtures em data/mock/
  docker compose exec pipeline-runner prefect deployment run 'fx-bcb-market-pipeline/fx-bcb-daily-monitoring' -p provider_override=mock

  # Simulação de falha para validar retries e hook de auditoria
  docker compose exec pipeline-runner prefect deployment run 'fx-bcb-market-pipeline/fx-bcb-daily-monitoring' -p simulate_failure=true
  ```

### Executar Testes Unitários
```bash
docker compose exec pipeline-runner pytest -v
```

### Consultar Dados e Auditoria no PostgreSQL
```bash
docker compose exec postgres psql -U finance -d finance_db -c "
SELECT run_id, status, provider, rows_upserted, macro_upserted, indicators_upserted, alerts_created, error_message
FROM pipeline_runs
ORDER BY started_at DESC;"

docker compose exec postgres psql -U finance -d finance_db -c "SELECT * FROM vw_usd_daily_overview LIMIT 10;"
```

# Pausar a aplicação
```bash
docker compose stop
```

# Encerrar a aplicação (mantendo os dados intactos)
```bash
docker compose down
```
# Eliminar toda a aplicação (com perda total dos dados)
```bash
docker compose down -v
```


---

## 5. Decisões Técnicas Relevantes

1. **Prefect (`flow.serve()`) em vez de Airflow ou *Work Pool* distribuído:**
   Para um escopo de container único avaliado via `docker compose up`, o `serve()` reduz a complexidade operacional (sem precisar provisionar *work pool*, *worker* dedicado ou socket Docker). Em produção multi-serviço com escala horizontal, a evolução natural seria migrar para *work pools* e *workers* distribuídos.

2. **Idempotência garantida no banco de dados (não apenas em memória):**
   Todos os registros de câmbio e indicadores são ancorados em `candle_at` determinístico (meia-noite UTC do dia de negociação BRT). `raw_quotes`, `macro_series` e `technical_indicators` usam `ON CONFLICT ... DO UPDATE`, enquanto `alerts` usa `ON CONFLICT ... DO NOTHING` para evitar alertas duplicados.

3. **Classificação de erros no retry (`retry_condition_fn`):**
   Apenas erros transitórios (`RetryableProviderError`: timeout, erro de rede, HTTP `429`/`5xx`) acionam os 3 retries com backoff `[5, 10, 20]` segundos. Erros permanentes (`NonRetryableProviderError`: schema inválido ou HTTP `4xx`) falham imediatamente sem desperdiçar tentativas.

4. **Indicadores em Python puro (sem `pandas`/`numpy`):**
   Para séries históricas na casa de dezenas/centenas de candles diários, implementar `SMA`, `RSI-14` (Wilder) e Bandas de Bollinger com a biblioteca padrão (`Decimal`, `statistics.pstdev`) mantém a imagem Docker mais leve e facilita testes unitários rápidos.

5. **Padrão *Provider* com fallback offline (`mock`):**
   A coleta é isolada atrás da interface `FXDataProvider` (`PublicAPIDataProvider` e `MockFileDataProvider`). Se uma API pública ficar indisponível, basta passar `provider_override=mock` para testar o pipeline ponta a ponta usando snapshots reais salvos em `data/mock/`.

6. **Metadados do Prefect em SQLite interno:**
   Reservar o PostgreSQL exclusivamente para os dados de domínio (`finance_db`) simplifica o boot do Compose e evita scripts de provisionamento de múltiplos bancos.

---

## 6. Evidências de Teste Realizadas

### Testes Unitários (`pytest`)
- `4 passed in 0.24s` cobrindo série constante, limites de `RSI-14` em tendência de alta/baixa, janelas insuficientes e disparo de alertas.

### Idempotência e Resiliência (`pipeline_runs`)
| Execução (`run_id`) | Status      | `rows_upserted` | `macro_upserted` | `indicators_upserted` | `alerts_created` | Observação                                                             |
| `6172c88a-...`      | `SUCCESS`   | 180             | 152              |  180                  | **127**          | Carga inicial com *backfill*                                           |
| `13553ccb-...`      | `SUCCESS`   | 180             | 152              | 180                   | **0**            | Reexecução imediata: sem duplicatas                                    |
| `bc0ef0ce-...`      | `FAILED`    | 0               | 0                | 0                     | 0                | `simulate_failure=true`: 3 retries (`5s/10s/20s`) + `_on_failure_hook` |

Contagens finais estáveis nas tabelas de negócio após as duas execuções `SUCCESS`: `raw_quotes = 180`, `technical_indicators = 180`, `macro_series = 152`, `alerts = 127`.

---

## 7. Estrutura do Repositório

```text
fx-workflow-prefect/
├── src/
│   ├── config.py              # Configurações via Pydantic Settings (.env)
│   ├── db.py                  # Pool/operações SQL com UPSERT idempotente
│   ├── schemas.py             # Modelos Pydantic (cotações, indicadores, alertas, macro)
│   ├── indicators.py          # Cálculo puro de SMA, RSI-14 e Bollinger Bands
│   ├── alerts.py              # Regras de alerta + webhook opcional
│   ├── providers/             # Interface FXDataProvider, AwesomeAPI/BCB e Mock offline
│   └── flows/market_pipeline.py # Orquestração Prefect, retries, hooks e serve()
├── sql/001_init.sql           # Schema, constraints, view analítica e seed inicial
├── data/mock/                 # Snapshots reais das APIs para execução offline
├── tests/test_indicators.py   # Testes unitários
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── .env.example
```
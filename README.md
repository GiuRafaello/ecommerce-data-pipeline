# Pipeline de Dados de E-commerce

Pipeline completo de dados para e-commerce, construído com Airflow, dbt, BigQuery, Great Expectations e Power BI, rodando em ambiente containerizado via GitHub Codespaces.

## Arquitetura

Fontes de Dados

├── API de E-commerce (mock FastAPI) -> pedidos, produtos, clientes

├── API de Meta Ads (mock FastAPI)   -> campanhas, insights diarios

├── Banco Central (API publica)      -> cotacao USD/BRL

└── Google Sheets                    -> metas de receita
    |
    v
[ Airflow ]

|

Extracao -> BigQuery (dataset: ecommerce_raw)

|

Great Expectations -> validacao de qualidade dos dados raw

|

dbt run/test

|

v

BigQuery (datasets: ecommerce_staging, ecommerce_marts)

|

v

Power BI -> dashboards de Vendas e Marketing (ROAS, CAC)

## Stack

- **Orquestracao:** Apache Airflow (Docker Compose, LocalExecutor)
- **Data Warehouse:** Google BigQuery
- **Transformacao:** dbt (dbt-bigquery)
- **Qualidade de Dados:** Great Expectations
- **Visualizacao:** Power BI Desktop
- **Ambiente:** GitHub Codespaces + Docker

## Estrutura do Projeto
.

├── dags/                        # DAGs do Airflow

├── dbt/ecommerce_dbt/           # Projeto dbt (staging, intermediate, marts)

├── great_expectations/          # Suites e checkpoints de qualidade

├── mocks/                        # APIs ficticias (e-commerce, Meta Ads)

├── docs/screenshots/             # Prints dos dashboards

├── docker-compose.yaml

├── Dockerfile

└── requirements.txt

## DAGs

| DAG | Descricao |
|---|---|
| `ecommerce_extract_load` | Extrai produtos, clientes e pedidos da API mock de e-commerce |
| `meta_ads_extract_load` | Extrai campanhas e insights da API mock do Meta Ads |
| `bcb_extract_load` | Extrai cotacao USD/BRL do Banco Central |
| `sheets_extract_load` | Extrai metas de receita do Google Sheets |
| `data_quality_checks` | Roda o checkpoint do Great Expectations sobre as tabelas raw |
| `ecommerce_pipeline_master` | DAG mestre: orquestra extracao -> qualidade -> dbt run/test |

## Modelagem dbt

**Staging** (views, 1:1 com as fontes raw, com deduplicacao):
`stg_orders`, `stg_products`, `stg_customers`, `stg_meta_ads_insights`, `stg_bcb_usd_brl`, `stg_revenue_goals`

**Intermediate**:
`int_orders_enriched` (pedidos + produtos + clientes + margem)
`int_customer_acquisition_daily` (novos clientes por canal/dia)

**Marts** (tabelas finais para o Power BI):
- `dim_customers` - dimensao de clientes
- `dim_products` - dimensao de produtos
- `fct_orders` - fato de pedidos, com margem e conversao para USD
- `fct_marketing_daily` - metricas diarias de marketing, incluindo **ROAS** e **CAC**

### Metricas de Marketing

- **ROAS** (Return on Ad Spend) = Receita de pedidos completos / Gasto com anuncios
- **CAC** (Customer Acquisition Cost) = Gasto com anuncios / Novos clientes adquiridos via canais pagos

## Qualidade de Dados

5 suites do Great Expectations validam as tabelas raw (`orders`, `products`, `customers`, `meta_ads_insights`, `bcb_usd_brl`), checando nulos, unicidade, ranges de valores e valores aceitos. 14 testes adicionais do dbt validam os marts finais (chaves primarias, relacionamentos, valores aceitos).

## Dashboards (Power BI)

### Marketing - ROAS e CAC
![Dashboard de Marketing](docs/screenshots/dashboard_marketing.png)

## Como Executar

1. Abra o projeto em um GitHub Codespace
2. Configure a credencial do BigQuery em `include/gcp/gcp-credentials.json` (nao versionada)
3. Suba o ambiente:
```bash
   docker compose up -d --build
```
4. Acesse o Airflow em `http://localhost:8080` (usuario/senha: `admin`/`admin`)
5. Ative e dispare a DAG `ecommerce_pipeline_master`
6. Conecte o Power BI ao BigQuery e importe as tabelas do dataset `ecommerce_marts`
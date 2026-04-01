# Engenharia de Dados: Pipelines e ETL com Python

Plataforma de dados completa para e-commerce, implementando a arquitetura Medallion (Bronze → Silver → Gold) com Apache Airflow, PySpark, Delta Lake e Great Expectations.

## 🏗️ Arquitetura

```
Fontes (PostgreSQL + APIs + CSV)
         │
         ▼
   [Apache Airflow]  ← Orquestração
         │
         ▼
  Bronze Layer (Parquet/MinIO)
         │
    [PySpark ETL]
         │
         ▼
  Silver Layer (Delta Lake)
         │
    [PySpark Agg]
         │
         ▼
   Gold Layer (Delta Lake)
         │
         ▼
  [Data Warehouse / BI]
```

## 🛠️ Stack Tecnológica

| Camada | Tecnologia |
|--------|------------|
| Orquestração | Apache Airflow 2.8 |
| Processamento | PySpark 3.5 |
| Storage | MinIO + Delta Lake |
| Validação | Great Expectations |
| Banco Fonte | PostgreSQL 15 |
| Containerização | Docker Compose |

## 📁 Estrutura do Projeto

```
.
├── airflow/
│   └── dags/                  # DAGs do Airflow
├── spark/
│   └── jobs/                  # Jobs PySpark
├── src/
│   ├── extractors/            # Extratores de dados
│   ├── loaders/               # Carregadores Bronze/Silver/Gold
│   ├── quality/               # Validações Great Expectations
│   └── utils/                 # Utilitários e logging
├── data/
│   ├── seeds/                 # Dados iniciais
│   └── expectations/          # Suites GE
├── tests/                     # Testes unitários
├── scripts/                   # Scripts de setup
├── terraform/                 # Infra como código
├── docker-compose.yml
├── .env.example
└── requirements.txt
```

## 🚀 Quick Start

### Pré-requisitos

- Docker e Docker Compose instalados
- Python 3.11+
- 8GB RAM disponível

### 1. Clonar e Configurar

```bash
git clone <repo-url>
cd engenharia-de-dados-pipelines-etl-python
cp .env.example .env
```

### 2. Subir Infraestrutura

```bash
docker-compose up -d postgres-source minio redis postgres-airflow
```

### 3. Inicializar Airflow

```bash
docker-compose run --rm airflow-webserver airflow db init
docker-compose run --rm airflow-webserver airflow users create \
  --username admin --password admin \
  --firstname Admin --lastname User \
  --role Admin --email admin@example.com

docker-compose up -d
```

### 4. Configurar MinIO

```bash
pip install -r requirements.txt
python scripts/setup_minio.py
```

### 5. Acessar Serviços

| Serviço | URL | Credenciais |
|---------|-----|-------------|
| Airflow UI | http://localhost:8080 | admin/admin |
| MinIO Console | http://localhost:9001 | minioadmin/minioadmin123 |
| Spark UI | http://localhost:8081 | - |

## 📊 Pipelines Disponíveis

### 1. Ingestão (ingestion_pipeline)
- Extração incremental do PostgreSQL por watermark
- Carregamento na camada Bronze em Parquet particionado
- Agendamento: `@daily`

### 2. Transformação (transformation_pipeline)
- Bronze → Silver: limpeza, tipagem, enriquecimento
- Silver → Gold: agregações analíticas (receita diária, LTV, performance de produtos)
- Usa Delta Lake com MERGE para upsert idempotente

### 3. Qualidade (quality_checks)
- Validação com Great Expectations em cada camada
- Alertas automáticos em caso de falha
- Relatórios de qualidade gerados automaticamente

## 🧪 Testes

```bash
pytest tests/ -v --cov=src --cov-report=html
```

## 🌐 Deploy em Produção

Ver `terraform/` para provisionamento AWS e `.github/workflows/deploy.yml` para CI/CD.

## 📚 Curso

Este projeto faz parte do curso **Engenharia de Dados: Pipelines e ETL com Python** na plataforma DestinoDev.

Módulos:
1. Fundamentos de Engenharia de Dados e Arquitetura de Pipelines
2. Apache Spark e PySpark para Processamento em Larga Escala
3. Ingestão de Dados: Batch, Streaming e Change Data Capture
4. Data Warehouses, Data Lakes e Arquiteturas Modernas
5. Orquestração de Pipelines com Apache Airflow
6. Projeto Final: Pipeline ETL Completo em Produção

# ⚽ Football Data Pipeline

Pipeline de engenharia de dados para ingestão, processamento e visualização de dados de futebol em tempo real. Dados do Campeonato Brasileiro, Premier League, La Liga, Champions League e outras ligas via [football-data.org API](https://www.football-data.org/).

## Arquitetura

```
football-data.org API
        │
        ▼
┌──────────────┐     ┌─────────────────┐     ┌──────────────┐
│   Producer   │────▶│  Kafka Broker   │────▶│   Consumer   │
│  (Python)    │     │   (Streaming)   │     │   (Python)   │
└──────────────┘     └─────────────────┘     └──────┬───────┘
                                                     │
                                                     ▼
                                            ┌──────────────────┐
                                            │   PostgreSQL     │
                                            │ (Data Warehouse) │
                                            └────────┬─────────┘
                                                    │
                                      ┌──────────────┼──────────────┐
                                      ▼              ▼              ▼
                              ┌────────────┐ ┌────────────┐ ┌──────────────┐
                              │  Airflow   │ │  Streamlit │ │   Docker    │
                              │Orquestração│ │ Dashboard  │ │  Compose    │
                              └────────────┘ └────────────┘ └──────────────┘
```

## Stack Tecnológica

| Componente | Tecnologia | Função |
|---|---|---|
| **Streaming** | Apache Kafka | Mensageria em tempo real |
| **Orquestração** | Apache Airflow | DAGs de carga histórica e agregações |
| **Storage** | PostgreSQL 15 | Data Warehouse dimensional |
| **Dashboard** | Streamlit + Plotly | Visualização interativa |
| **Containerização** | Docker Compose | Infraestrutura como código |
| **API** | football-data.org v4 | Fonte de dados |

## Modelo de Dados

### Dimensões
- `dim_competition` — Ligas e campeonatos
- `dim_team` — Times e estádios
- `dim_player` — Jogadores e árbitros
- `dim_date` — Calendário para análises temporais

### Fatos
- `fact_match` — Partidas (grão: uma partida por linha)
- `fact_match_event` — Eventos: gols, cartões, substituições, VAR
- `fact_standings` — Classificação por rodada (snapshot)

### Views Analíticas
- `v_match_summary` — Partidas com labels em português
- `v_current_standings` — Classificação atual de cada liga
- `v_team_stats` — Estatísticas agregadas por time

## Funcionalidades

- ✅ Ingestão de dados em tempo real via Kafka
- ✅ Modo simulação (sem API key) com dados fictícios do Brasileirão
- ✅ Data warehouse dimensional com PostgreSQL
- ✅ DAGs no Airflow para carga histórica e agregações diárias
- ✅ Dashboard interativo com Streamlit
- ✅ 6 páginas: visão geral, jogos ao vivo, classificação, comparativo de ligas, estatísticas, sobre o pipeline
- ✅ 100% dockerizado — sobe com um comando

## Pré-requisitos

- [Docker Desktop](https://www.docker.com/products/docker-desktop/)
- (Opcional) API key do [football-data.org](https://www.football-data.org/) (free tier: 10 req/min)

## Como Rodar

```bash
# Clone o repositório
git clone https://github.com/TayschreN/football-pipeline.git
cd football-pipeline

# Configure a API key (opcional — modo simulação funciona sem)
cp .env.example .env
# Edite .env com sua FOOTBALL_API_KEY se tiver

# Suba os serviços
docker compose up -d --build
```

Acesse:

| Serviço | URL |
|---|---|
| Dashboard | http://localhost:8501 |
| Airflow | http://localhost:8080 (admin/admin) |
| Kafka | localhost:9092 |
| PostgreSQL | localhost:5432 (football/football123) |

## Scripts de Setup

```powershell
# Windows PowerShell
.\scripts\setup.ps1
```

```bash
# Linux/Mac
chmod +x scripts/setup.sh && ./scripts/setup.sh
```

## Estrutura do Projeto

```
football-pipeline/
├── docker-compose.yml         # Orquestração dos serviços
├── .env.example               # Variáveis de ambiente
├── .gitignore
├── producer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── producer.py            # Consome API → publica no Kafka
├── consumer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── consumer.py            # Kafka → PostgreSQL
├── db/
│   └── init.sql               # Schema dimensional + views
├── airflow/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── dags/
│       ├── historical_load.py # Carga de temporadas passadas
│       └── daily_aggregations.py # Agregações diárias
├── dashboard/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app.py                 # Dashboard Streamlit
└── scripts/
    ├── setup.ps1              # Setup Windows
    └── setup.sh               # Setup Linux/Mac
```

## Dashboard

O dashboard Streamlit contém:

1. **Visão Geral** — Métricas consolidadas (total de partidas, times, ligas)
2. **Jogos ao Vivo** — Partidas em andamento com placar em tempo real
3. **Classificação** — Tabela de classificação com cores (G4, rebaixamento)
4. **Comparativo de Ligas** — Métricas cruzadas entre ligas
5. **Estatísticas dos Times** — Scatter plot de aproveitamento vs gols
6. **Sobre o Pipeline** — Arquitetura, modelo de dados, instruções

## Airflow DAGs

| DAG | Schedule | Descrição |
|---|---|---|
| `football_historical_load` | Semanal (seg 03:00) | Carga de temporadas 2022-2024 |
| `football_daily_aggregations` | Diário (02:00) | Agregações de estatísticas e limpeza |

## Modo Simulação

Sem API key, o producer gera dados fictícios automaticamente:
- 5 times (Flamengo, Palmeiras, Santos, São Paulo, Corinthians)
- Partidas com status variados (agendada, ao vivo, finalizada)
- Classificação completa com pontos, saldo de gols, forma

## Licença

MIT

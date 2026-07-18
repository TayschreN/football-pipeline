import os
from datetime import datetime, timezone, timedelta

import streamlit as st
import pandas as pd
import psycopg2
import psycopg2.extras
import plotly.express as px
import plotly.graph_objects as go

st.set_page_config(
    page_title='Football Data Pipeline',
    page_icon='⚽',
    layout='wide',
    initial_sidebar_state='expanded',
)

PG_HOST = os.getenv('POSTGRES_HOST', 'localhost')
PG_PORT = int(os.getenv('POSTGRES_PORT', '5432'))
PG_DB = os.getenv('POSTGRES_DB', 'football')
PG_USER = os.getenv('POSTGRES_USER', 'football')
PG_PASSWORD = os.getenv('POSTGRES_PASSWORD', 'football123')


@st.cache_resource
def get_connection():
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    )


def query(sql, params=None):
    conn = get_connection()
    try:
        return pd.read_sql(sql, conn, params=params)
    finally:
        conn.close()


st.sidebar.markdown('# ⚽ Football Pipeline')
st.sidebar.markdown('### Pipeline de Engenharia de Dados')
st.sidebar.markdown('---')

page = st.sidebar.radio(
    'Navegacao',
    [
        'Visao Geral',
        'Jogos ao Vivo',
        'Classificacao',
        'Comparativo de Ligas',
        'Estatisticas dos Times',
        'Sobre o Pipeline',
    ],
)

st.sidebar.markdown('---')
st.sidebar.markdown('**Stack:** Kafka + Airflow + Postgres + Streamlit')
st.sidebar.markdown('**Dados:** football-data.org API')

if page == 'Visao Geral':
    col1, col2, col3, col4 = st.columns(4)

    comps_count = query("SELECT COUNT(*) as c FROM football.dim_competition").iloc[0]['c']
    teams_count = query("SELECT COUNT(*) as c FROM football.dim_team").iloc[0]['c']
    matches_count = query("SELECT COUNT(*) as c FROM football.fact_match").iloc[0]['c']
    live_count = query("SELECT COUNT(*) as c FROM football.fact_match WHERE status = 'IN_PLAY'").iloc[0]['c']

    col1.metric('Competicoes', comps_count)
    col2.metric('Times', teams_count)
    col3.metric('Partidas', matches_count)
    col4.metric('Ao Vivo Agora', live_count)

    st.markdown('---')

    recent = query("""
        SELECT
            m.match_date,
            ht.name AS home_team,
            at.name AS away_team,
            COALESCE(m.home_score::text, '?') AS home_score,
            COALESCE(m.away_score::text, '?') AS away_score,
            c.name AS competition,
            CASE
                WHEN m.status = 'FINISHED' THEN 'Finalizado'
                WHEN m.status = 'IN_PLAY' THEN 'Ao Vivo'
                WHEN m.status = 'PAUSED' THEN 'Intervalo'
                WHEN m.status = 'SCHEDULED' THEN 'Agendado'
                ELSE m.status
            END AS status
        FROM football.fact_match m
        JOIN football.dim_team ht ON m.home_team_id = ht.team_id
        JOIN football.dim_team at ON m.away_team_id = at.team_id
        JOIN football.dim_competition c ON m.competition_id = c.competition_id
        ORDER BY m.match_date DESC
        LIMIT 20
    """)

    st.subheader('Ultimas Partidas')
    st.dataframe(recent, use_container_width=True, hide_index=True)

    status_dist = query("""
        SELECT
            CASE
                WHEN status = 'FINISHED' THEN 'Finalizado'
                WHEN status = 'IN_PLAY' THEN 'Ao Vivo'
                WHEN status = 'PAUSED' THEN 'Intervalo'
                WHEN status = 'SCHEDULED' THEN 'Agendado'
                WHEN status = 'POSTPONED' THEN 'Adiado'
                ELSE status
            END AS status_br,
            COUNT(*) as total
        FROM football.fact_match
        GROUP BY status
        ORDER BY total DESC
    """)

    fig = px.pie(status_dist, values='total', names='status_br',
                 title='Distribuicao por Status',
                 color_discrete_sequence=px.colors.qualitative.Set3)
    st.plotly_chart(fig, use_container_width=True)

elif page == 'Jogos ao Vivo':
    st.subheader('⚡ Jogos ao Vivo')

    ao_vivo = query("""
        SELECT
            m.match_id,
            m.match_date,
            c.name AS competicao,
            c.emblem,
            ht.name AS mandante,
            ht.crest AS crest_mandante,
            at.name AS visitante,
            at.crest AS crest_visitante,
            m.home_score,
            m.away_score,
            m.matchday,
            m.venue_name,
            m.status
        FROM football.fact_match m
        JOIN football.dim_competition c ON m.competition_id = c.competition_id
        JOIN football.dim_team ht ON m.home_team_id = ht.team_id
        JOIN football.dim_team at ON m.away_team_id = at.team_id
        WHERE m.status IN ('IN_PLAY', 'PAUSED')
        ORDER BY m.match_date
    """)

    if ao_vivo.empty:
        st.info('Nenhum jogo ao vivo no momento.')

        proximos = query("""
            SELECT
                m.match_date,
                c.name AS competicao,
                ht.name AS mandante,
                at.name AS visitante,
                m.matchday,
                m.venue_name
            FROM football.fact_match m
            JOIN football.dim_competition c ON m.competition_id = c.competition_id
            JOIN football.dim_team ht ON m.home_team_id = ht.team_id
            JOIN football.dim_team at ON m.away_team_id = at.team_id
            WHERE m.status = 'SCHEDULED'
                AND m.match_date >= NOW()
            ORDER BY m.match_date
            LIMIT 10
        """)

        if not proximos.empty:
            st.subheader('Proximos Jogos')
            for _, row in proximos.iterrows():
                st.markdown(f"**{row['mandante']} vs {row['visitante']}** — {row['competicao']} - Rodada {row['matchday']}")
                st.caption(f"{row['match_date']} | {row['venue_name'] or 'Local nao informado'}")
                st.divider()
    else:
        for _, row in ao_vivo.iterrows():
            cols = st.columns([1, 2, 1, 2, 1])
            cols[0].markdown(f'**{row["competicao"]}**')
            cols[1].markdown(f'### {row["mandante"]}')

            score_color = 'green' if row['status'] == 'IN_PLAY' else 'orange'
            cols[2].markdown(
                f'<h2 style="text-align:center; color:{score_color};">'
                f'{row["home_score"]} x {row["away_score"]}</h2>',
                unsafe_allow_html=True,
            )

            cols[3].markdown(f'### {row["visitante"]}')

            badge = '🟢 AO VIVO' if row['status'] == 'IN_PLAY' else '🟡 INTERVALO'
            cols[4].markdown(f'**{badge}**')
            st.divider()

elif page == 'Classificacao':
    st.subheader('Classificacao')

    comps = query("""
        SELECT DISTINCT s.competition_id, c.name, c.emblem
        FROM football.fact_standings s
        JOIN football.dim_competition c ON s.competition_id = c.competition_id
        ORDER BY c.name
    """)

    if comps.empty:
        st.warning('Nenhuma classificacao disponivel. Execute o modo simulacao primeiro.')
    else:
        comp_names = comps['name'].tolist()
        selected_comp = st.selectbox('Selecione a Liga', comp_names)

        comp_id = comps[comps['name'] == selected_comp]['competition_id'].iloc[0]
        comp_emblem = comps[comps['name'] == selected_comp]['emblem'].iloc[0]

        standings = query("""
            SELECT *
            FROM football.v_current_standings
            WHERE competition_id = %s
            ORDER BY position
        """, params=[comp_id])

        if not standings.empty:
            matchday = standings['matchday'].iloc[0]
            st.caption(f'Rodada {matchday} — Atualizado em {standings["snapshot_date"].iloc[0]}')

            for _, row in standings.iterrows():
                pos = int(row['position'])
                cols = st.columns([1, 1, 5, 1, 1, 1, 1, 1, 1, 2])

                if pos <= 4:
                    bg = 'rgba(0, 200, 100, 0.15)'
                elif pos <= 6:
                    bg = 'rgba(255, 200, 0, 0.15)'
                elif pos >= len(standings) - 3:
                    bg = 'rgba(255, 50, 50, 0.15)'
                else:
                    bg = 'transparent'

                cols[0].markdown(f'<div style="background:{bg}; padding:4px;"><strong>{pos}º</strong></div>',
                               unsafe_allow_html=True)
                cols[1].markdown(f'<div style="background:{bg}; padding:4px;">{row["team_name"]}</div>',
                               unsafe_allow_html=True)

                cols[3].markdown(f'<div style="background:{bg}; padding:4px;">{row["played_games"]}</div>',
                               unsafe_allow_html=True)
                cols[4].markdown(f'<div style="background:{bg}; padding:4px;">{row["won"]}</div>',
                               unsafe_allow_html=True)
                cols[5].markdown(f'<div style="background:{bg}; padding:4px;">{row["draw"]}</div>',
                               unsafe_allow_html=True)
                cols[6].markdown(f'<div style="background:{bg}; padding:4px;">{row["lost"]}</div>',
                               unsafe_allow_html=True)
                cols[7].markdown(f'<div style="background:{bg}; padding:4px; font-weight:bold;">{row["points"]}</div>',
                               unsafe_allow_html=True)
                cols[8].markdown(f'<div style="background:{bg}; padding:4px;">{row["goals_for"]}:{row["goals_against"]}</div>',
                               unsafe_allow_html=True)

                form_str = row['form'] or ''
                form_colored = ''
                for f in form_str:
                    if f == 'W':
                        form_colored += '🟢'
                    elif f == 'D':
                        form_colored += '🟡'
                    elif f == 'L':
                        form_colored += '🔴'
                cols[9].markdown(f'<div style="background:{bg}; padding:4px;">{form_colored}</div>',
                               unsafe_allow_html=True)

            st.divider()

            fig = px.bar(
                standings.sort_values('points', ascending=True),
                x='points', y='team_name',
                orientation='h',
                title=f'Pontuacao - {selected_comp}',
                text='points',
                color='points',
                color_continuous_scale='Viridis',
            )
            fig.update_layout(yaxis={'categoryorder': 'total ascending'}, height=500)
            fig.update_traces(textposition='outside')
            st.plotly_chart(fig, use_container_width=True)

        else:
            st.warning('Classificacao nao disponivel para esta liga.')

elif page == 'Comparativo de Ligas':
    st.subheader('Comparativo entre Ligas')

    ligas = query("""
        SELECT
            c.name AS liga,
            COUNT(DISTINCT m.match_id) AS total_partidas,
            COUNT(DISTINCT m.home_team_id) AS times,
            ROUND(AVG(m.home_score + m.away_score), 2) AS media_gols,
            SUM(m.home_score + m.away_score) AS total_gols,
            ROUND(100.0 * SUM(CASE WHEN m.home_score > m.away_score THEN 1 ELSE 0 END)
                / NULLIF(COUNT(*), 0), 1) AS pct_casa
        FROM football.fact_match m
        JOIN football.dim_competition c ON m.competition_id = c.competition_id
        WHERE m.status = 'FINISHED'
        GROUP BY c.name
        ORDER BY total_partidas DESC
    """)

    if not ligas.empty:
        cols = st.columns(len(ligas))
        for i, (_, liga) in enumerate(ligas.iterrows()):
            cols[i].metric(liga['liga'], f"{liga['total_partidas']} jogos",
                          f"{liga['media_gols']:.1f} gols/jogo")

        fig1 = px.bar(ligas, x='liga', y='media_gols',
                      title='Media de Gols por Liga',
                      color='liga', text='media_gols')
        fig1.update_traces(texttemplate='%{text:.1f}', textposition='outside')
        st.plotly_chart(fig1, use_container_width=True, key='gols_liga')

        fig2 = px.pie(ligas, values='total_partidas', names='liga',
                      title='Distribuicao de Partidas por Liga')
        st.plotly_chart(fig2, use_container_width=True, key='dist_liga')

elif page == 'Estatisticas dos Times':
    st.subheader('Estatisticas dos Times')

    stats = query("""
        SELECT
            team_name,
            crest,
            total_jogos,
            vitorias,
            empates,
            derrotas,
            gols_pro,
            gols_contra,
            CASE WHEN total_jogos > 0
                THEN ROUND(100.0 * vitorias / total_jogos, 1)
                ELSE 0
            END AS aproveitamento,
            CASE WHEN total_jogos > 0
                THEN ROUND(gols_pro::numeric / total_jogos, 2)
                ELSE 0
            END AS gols_por_jogo
        FROM football.v_team_stats
        WHERE total_jogos > 0
        ORDER BY aproveitamento DESC
    """)

    if not stats.empty:
        fig = px.scatter(
            stats,
            x='gols_por_jogo',
            y='aproveitamento',
            size='total_jogos',
            text='team_name',
            title='Aproveitamento vs Gols por Jogo',
            labels={'gols_por_jogo': 'Gols por Jogo', 'aproveitamento': 'Aproveitamento (%)'},
            color='aproveitamento',
            color_continuous_scale='RdYlGn',
            size_max=50,
        )
        fig.update_traces(textposition='top center')
        fig.update_layout(height=600)
        st.plotly_chart(fig, use_container_width=True)

        st.dataframe(
            stats[['team_name', 'total_jogos', 'vitorias', 'empates', 'derrotas',
                   'gols_pro', 'gols_contra', 'aproveitamento']].head(20),
            use_container_width=True,
            hide_index=True,
        )

elif page == 'Sobre o Pipeline':
    st.subheader('Arquitetura do Pipeline')

    col1, col2 = st.columns([3, 2])

    with col1:
        st.markdown("""
        ### Fluxo dos Dados

        ```
        football-data.org API
                |
                v
        [Producer] --> Kafka Topic --> [Consumer]
                (football-matches)         |
                (football-competitions)    |
                (football-standings)       |
                        v
                +------------------+
                |   PostgreSQL     |
                | (Data Warehouse) |
                +------------------+
                   /          \\
                  v            v
           [Airflow DAGs]   [Streamlit Dashboard]
           - Carga historica  - Jogos ao vivo
           - Agregacoes       - Classificacao
           - Limpeza          - Estatisticas
        ```

        ### Stack Tecnologica

        | Componente | Tecnologia |
        |---|---|
        | Stream Processing | Apache Kafka |
        | Orquestracao | Apache Airflow |
        | Storage | PostgreSQL |
        | Dashboard | Streamlit + Plotly |
        | Containerizacao | Docker Compose |
        | API | football-data.org (v4) |
        """)

    with col2:
        st.markdown("### Modelo Dimensional")
        st.markdown("""
        **Tabelas Dimensao:**
        - `dim_competition` — Ligas e campeonatos
        - `dim_team` — Times e estadios
        - `dim_player` — Jogadores e arbitros
        - `dim_date` — Calendario

        **Tabelas Fato:**
        - `fact_match` — Partidas
        - `fact_match_event` — Gols, cartoes, substituicoes
        - `fact_standings` — Classificacao por rodada

        **Views:**
        - `v_match_summary` — Resumo pt-BR
        - `v_current_standings` — Classificacao atual
        - `v_team_stats` — Estatisticas agregadas
        """)

    st.markdown('---')
    st.markdown('### Modo Simulacao')
    st.markdown("""
    Sem uma chave da API football-data.org, o producer automaticamente gera dados simulados
    de um Campeonato Brasileiro ficticio com 5 times. Perfeito para testar o pipeline completo
    sem depender de API externa.
    """)

    st.markdown('### Como Executar')
    st.code("""
# 1. Clone o repositorio
cd football-pipeline

# 2. Configure a API key (opcional - modo simulacao funciona sem)
cp .env.example .env
# Edite .env com FOOTBALL_API_KEY se tiver

# 3. Suba tudo
docker-compose up -d

# 4. Acesse:
#    Dashboard: http://localhost:8501
#    Airflow:   http://localhost:8080 (admin/admin)
    """, language='bash')

    st.markdown('---')
    st.markdown('### Datasets e Referencias')
    st.markdown("""
    - [football-data.org API](https://www.football-data.org/)
    - [Apache Kafka Documentation](https://kafka.apache.org/)
    - [Apache Airflow](https://airflow.apache.org/)
    - [Streamlit](https://streamlit.io/)
    """)

    st.info('Projeto criado para portfolio de Engenharia de Dados. 2026.')

now = datetime.now(timezone.utc) - timedelta(hours=3)
st.sidebar.markdown('---')
st.sidebar.caption(f'Atualizado: {now.strftime("%d/%m/%Y %H:%M")} BRT')
from datetime import datetime, timedelta
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.empty import EmptyOperator

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    'owner': 'football-pipeline',
    'depends_on_past': False,
    'email_on_failure': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


dag = DAG(
    'football_daily_aggregations',
    default_args=DEFAULT_ARGS,
    description='Agregacoes diarias dos dados de futebol',
    schedule_interval='0 2 * * *',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['football', 'daily'],
)


def aggregate_team_stats(**context):
    pg_hook = PostgresHook(postgres_conn_id='football_postgres')
    conn = pg_hook.get_conn()
    cur = conn.cursor()

    cur.execute("""
        INSERT INTO football.fact_standings (competition_id, team_id, season_id, matchday,
            position, played_games, won, draw, lost, points, goals_for, goals_against,
            goal_difference, snapshot_date)
        SELECT
            m.competition_id,
            t.team_id,
            m.season_id,
            MAX(m.matchday) as matchday,
            ROW_NUMBER() OVER (PARTITION BY m.competition_id, m.season_id
                ORDER BY SUM(CASE
                    WHEN (m.home_team_id = t.team_id AND m.home_score > m.away_score)
                        OR (m.away_team_id = t.team_id AND m.away_score > m.home_score)
                    THEN 3
                    WHEN m.home_score = m.away_score THEN 1
                    ELSE 0
                END) DESC,
                SUM(CASE WHEN m.home_team_id = t.team_id THEN m.home_score
                    ELSE m.away_score END) -
                SUM(CASE WHEN m.home_team_id = t.team_id THEN m.away_score
                    ELSE m.home_score END) DESC) as position,
            COUNT(*) as played_games,
            COUNT(CASE WHEN (m.home_team_id = t.team_id AND m.home_score > m.away_score)
                OR (m.away_team_id = t.team_id AND m.away_score > m.home_score) THEN 1 END) as won,
            COUNT(CASE WHEN m.home_score = m.away_score THEN 1 END) as draw,
            COUNT(CASE WHEN (m.home_team_id = t.team_id AND m.home_score < m.away_score)
                OR (m.away_team_id = t.team_id AND m.away_score < m.home_score) THEN 1 END) as lost,
            SUM(CASE
                WHEN (m.home_team_id = t.team_id AND m.home_score > m.away_score)
                    OR (m.away_team_id = t.team_id AND m.away_score > m.home_score)
                THEN 3
                WHEN m.home_score = m.away_score THEN 1
                ELSE 0
            END) as points,
            SUM(CASE WHEN m.home_team_id = t.team_id THEN m.home_score
                ELSE m.away_score END) as goals_for,
            SUM(CASE WHEN m.home_team_id = t.team_id THEN m.away_score
                ELSE m.home_score END) as goals_against,
            SUM(CASE WHEN m.home_team_id = t.team_id THEN m.home_score
                ELSE m.away_score END) -
            SUM(CASE WHEN m.home_team_id = t.team_id THEN m.away_score
                ELSE m.home_score END) as goal_difference
        FROM football.dim_team t
        JOIN football.fact_match m ON m.home_team_id = t.team_id OR m.away_team_id = t.team_id
        WHERE m.status = 'FINISHED'
            AND m.match_date >= CURRENT_DATE - INTERVAL '30 days'
        GROUP BY m.competition_id, t.team_id, m.season_id
        ON CONFLICT (competition_id, team_id, season_id, matchday)
        DO UPDATE SET
            position = EXCLUDED.position,
            played_games = EXCLUDED.played_games,
            won = EXCLUDED.won,
            draw = EXCLUDED.draw,
            lost = EXCLUDED.lost,
            points = EXCLUDED.points,
            goals_for = EXCLUDED.goals_for,
            goals_against = EXCLUDED.goals_against,
            goal_difference = EXCLUDED.goal_difference,
            snapshot_date = CURRENT_DATE
    """)

    conn.commit()
    count = cur.rowcount
    cur.close()
    conn.close()
    logger.info(f'Team stats aggregated: {count} rows')
    return count


def aggregate_player_stats(**context):
    pg_hook = PostgresHook(postgres_conn_id='football_postgres')
    conn = pg_hook.get_conn()
    cur = conn.cursor()

    cur.execute("""
        SELECT
            p.player_id,
            p.name as player_name,
            COUNT(fme.event_id) as total_events,
            COUNT(CASE WHEN fme.event_type = 'GOAL' THEN 1 END) as total_goals,
            COUNT(CASE WHEN fme.event_type = 'CARD' THEN 1 END) as total_cards,
            COUNT(DISTINCT fme.match_id) as matches_played
        FROM football.dim_player p
        JOIN football.fact_match_event fme ON p.player_id = fme.player_id
        GROUP BY p.player_id, p.name
        ORDER BY total_goals DESC
        LIMIT 50
    """)

    rows = cur.fetchall()
    cur.close()
    conn.close()

    logger.info(f'Player stats: top 50 jogadores calculados')
    return len(rows)


def clean_old_standings(**context):
    pg_hook = PostgresHook(postgres_conn_id='football_postgres')
    conn = pg_hook.get_conn()
    cur = conn.cursor()

    cur.execute("""
        DELETE FROM football.fact_standings
        WHERE snapshot_date < CURRENT_DATE - INTERVAL '90 days'
            AND (competition_id, team_id, season_id, matchday) NOT IN (
                SELECT competition_id, team_id, season_id, matchday
                FROM football.fact_standings
                WHERE snapshot_date = CURRENT_DATE
            )
    """)

    conn.commit()
    deleted = cur.rowcount
    cur.close()
    conn.close()
    logger.info(f'Old standings cleaned: {deleted} rows')
    return deleted


start = EmptyOperator(task_id='start', dag=dag)
aggregate_teams = PythonOperator(
    task_id='aggregate_team_stats',
    python_callable=aggregate_team_stats,
    dag=dag,
)
aggregate_players = PythonOperator(
    task_id='aggregate_player_stats',
    python_callable=aggregate_player_stats,
    dag=dag,
)
cleanup = PythonOperator(
    task_id='clean_old_standings',
    python_callable=clean_old_standings,
    dag=dag,
)
end = EmptyOperator(task_id='end', dag=dag)

start >> [aggregate_teams, aggregate_players] >> cleanup >> end
from datetime import datetime, timedelta
import json
import logging

import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    'owner': 'football-pipeline',
    'depends_on_past': False,
    'email_on_failure': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

FOOTBALL_API_KEY = '{{ var.value.get("football_api_key", "") }}'
FOOTBALL_API_BASE = 'https://api.football-data.org/v4'
COMPETITIONS = ['BSA', 'PL', 'CL', 'PD', 'SA', 'BL1', 'FL1']


dag = DAG(
    'football_historical_load',
    default_args=DEFAULT_ARGS,
    description='Carga historica de dados de futebol',
    schedule_interval='0 3 * * 1',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['football', 'historical'],
)


def api_get(endpoint):
    headers = {'X-Auth-Token': FOOTBALL_API_KEY}
    url = f'{FOOTBALL_API_BASE}/{endpoint}'
    try:
        resp = requests.get(url, headers=headers, timeout=30)
        if resp.status_code == 429:
            logger.warning('Rate limit hit, waiting...')
            return None
        resp.raise_for_status()
        return resp.json()
    except requests.exceptions.RequestException as e:
        logger.error(f'API error {endpoint}: {e}')
        return None


def extract_teams_from_matches(matches):
    teams = {}
    for match in matches:
        for side in ['homeTeam', 'awayTeam']:
            team = match.get(side, {})
            if team.get('id'):
                teams[team['id']] = team
    return list(teams.values())


def load_competitions(**context):
    pg_hook = PostgresHook(postgres_conn_id='football_postgres')
    conn = pg_hook.get_conn()
    cur = conn.cursor()

    data = api_get('competitions')
    if not data:
        raise ValueError('Falha ao buscar competicoes')

    count = 0
    for comp in data.get('competitions', []):
        if comp.get('code') in COMPETITIONS or not COMPETITIONS:
            cur.execute("""
                INSERT INTO football.dim_competition
                    (competition_id, name, code, area_name, emblem,
                     current_season_id, current_season_start_date, current_season_end_date)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (competition_id) DO UPDATE SET
                    name = EXCLUDED.name, code = EXCLUDED.code,
                    area_name = EXCLUDED.area_name, emblem = EXCLUDED.emblem,
                    current_season_id = EXCLUDED.current_season_id,
                    current_season_start_date = EXCLUDED.current_season_start_date,
                    current_season_end_date = EXCLUDED.current_season_end_date,
                    updated_at = NOW()
            """, (
                comp['id'], comp.get('name'), comp.get('code'),
                comp.get('area', {}).get('name'), comp.get('emblem'),
                comp.get('currentSeason', {}).get('id'),
                comp.get('currentSeason', {}).get('startDate'),
                comp.get('currentSeason', {}).get('endDate'),
            ))
            count += 1

    conn.commit()
    cur.close()
    conn.close()
    logger.info(f'{count} competicoes carregadas')
    return count


def load_matches_by_competition(competition_code, season_years):
    pg_hook = PostgresHook(postgres_conn_id='football_postgres')
    conn = pg_hook.get_conn()
    cur = conn.cursor()
    total_matches = 0

    for season in season_years:
        date_from = f'{season}-01-01'
        date_to = f'{season}-12-31'
        endpoint = f'competitions/{competition_code}/matches?dateFrom={date_from}&dateTo={date_to}'

        data = api_get(endpoint)
        if not data:
            continue

        for match in data.get('matches', []):
            home_team = match.get('homeTeam', {})
            away_team = match.get('awayTeam', {})

            for team in [home_team, away_team]:
                if team.get('id'):
                    cur.execute("""
                        INSERT INTO football.dim_team
                            (team_id, name, short_name, tla, crest, venue)
                        VALUES (%s, %s, %s, %s, %s, %s)
                        ON CONFLICT (team_id) DO UPDATE SET
                            name = EXCLUDED.name, short_name = EXCLUDED.short_name,
                            tla = EXCLUDED.tla, crest = EXCLUDED.crest,
                            venue = EXCLUDED.venue, updated_at = NOW()
                    """, (
                        team['id'], team.get('name'), team.get('shortName'),
                        team.get('tla'), team.get('crest'), team.get('venue'),
                    ))

            score = match.get('score', {})
            ft = score.get('fullTime', {})

            cur.execute("""
                INSERT INTO football.fact_match
                    (match_id, competition_id, season_id, match_date, status,
                     matchday, stage, group_name, home_team_id, away_team_id,
                     home_score, away_score, winner, duration, venue_name)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (match_id) DO UPDATE SET
                    status = EXCLUDED.status,
                    home_score = EXCLUDED.home_score,
                    away_score = EXCLUDED.away_score,
                    winner = EXCLUDED.winner,
                    updated_at = NOW()
            """, (
                match['id'],
                match.get('competition', {}).get('id'),
                match.get('season', {}).get('id'),
                match.get('utcDate'),
                match.get('status'),
                match.get('matchday'),
                match.get('stage'),
                match.get('group'),
                home_team.get('id'),
                away_team.get('id'),
                ft.get('home'),
                ft.get('away'),
                score.get('winner'),
                score.get('duration', 'REGULAR'),
                match.get('venue'),
            ))
            total_matches += 1

        conn.commit()
        logger.info(f'{competition_code} {season}: {len(data.get("matches", []))} partidas')

    cur.close()
    conn.close()
    return total_matches


def load_historical_brasileirao(**context):
    seasons = [2022, 2023, 2024]
    total = load_matches_by_competition('BSA', seasons)
    logger.info(f'Total historico BSA: {total} partidas')
    return total


def load_historical_premier_league(**context):
    seasons = [2022, 2023, 2024]
    total = load_matches_by_competition('PL', seasons)
    logger.info(f'Total historico PL: {total} partidas')
    return total


def load_historical_la_liga(**context):
    seasons = [2022, 2023, 2024]
    total = load_matches_by_competition('PD', seasons)
    logger.info(f'Total historico PD: {total} partidas')
    return total


load_comp = PythonOperator(
    task_id='load_competitions',
    python_callable=load_competitions,
    dag=dag,
)

load_bsa = PythonOperator(
    task_id='load_brasileirao_historico',
    python_callable=load_historical_brasileirao,
    dag=dag,
)

load_pl = PythonOperator(
    task_id='load_premier_league_historico',
    python_callable=load_historical_premier_league,
    dag=dag,
)

load_pd = PythonOperator(
    task_id='load_la_liga_historico',
    python_callable=load_historical_la_liga,
    dag=dag,
)

load_comp >> [load_bsa, load_pl, load_pd]
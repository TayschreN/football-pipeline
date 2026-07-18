import os
import json
import logging
from datetime import datetime

import psycopg2
import psycopg2.extras
from confluent_kafka import Consumer, KafkaError
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger('football-consumer')

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
PG_HOST = os.getenv('POSTGRES_HOST', 'localhost')
PG_PORT = int(os.getenv('POSTGRES_PORT', '5432'))
PG_DB = os.getenv('POSTGRES_DB', 'football')
PG_USER = os.getenv('POSTGRES_USER', 'football')
PG_PASSWORD = os.getenv('POSTGRES_PASSWORD', 'football123')

TOPIC_MATCHES = 'football-matches'
TOPIC_COMPETITIONS = 'football-competitions'
TOPIC_STANDINGS = 'football-standings'

consumer_conf = {
    'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
    'group.id': 'football-consumer-group',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': True,
    'auto.commit.interval.ms': 5000,
}

consumer = Consumer(consumer_conf)
consumer.subscribe([TOPIC_MATCHES, TOPIC_COMPETITIONS, TOPIC_STANDINGS])


def get_db_connection():
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    )


def upsert_team(cur, team_data):
    if not team_data or not team_data.get('id'):
        return None
    team_id = team_data['id']
    cur.execute("""
        INSERT INTO football.dim_team (team_id, name, short_name, tla, crest, venue)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (team_id) DO UPDATE SET
            name = EXCLUDED.name,
            short_name = EXCLUDED.short_name,
            tla = EXCLUDED.tla,
            crest = EXCLUDED.crest,
            venue = EXCLUDED.venue,
            updated_at = NOW()
    """, (
        team_id,
        team_data.get('name'),
        team_data.get('shortName'),
        team_data.get('tla'),
        team_data.get('crest'),
        team_data.get('venue'),
    ))
    return team_id


def upsert_player(cur, player_data):
    if not player_data or not player_data.get('id'):
        return None
    player_id = player_data['id']
    cur.execute("""
        INSERT INTO football.dim_player (player_id, name, first_name, last_name,
            position, date_of_birth, nationality, nationality_code)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (player_id) DO UPDATE SET
            name = EXCLUDED.name,
            first_name = EXCLUDED.first_name,
            last_name = EXCLUDED.last_name,
            position = EXCLUDED.position,
            date_of_birth = EXCLUDED.date_of_birth,
            nationality = EXCLUDED.nationality,
            nationality_code = EXCLUDED.nationality_code,
            updated_at = NOW()
    """, (
        player_id,
        player_data.get('name'),
        player_data.get('firstName'),
        player_data.get('lastName'),
        player_data.get('position'),
        player_data.get('dateOfBirth'),
        player_data.get('nationality'),
        player_data.get('nationalityCode'),
    ))
    return player_id


def process_competition(cur, msg_value):
    comp = msg_value
    cur.execute("""
        INSERT INTO football.dim_competition
            (competition_id, name, code, area_name, emblem, current_season_id,
             current_season_start_date, current_season_end_date)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (competition_id) DO UPDATE SET
            name = EXCLUDED.name,
            code = EXCLUDED.code,
            area_name = EXCLUDED.area_name,
            emblem = EXCLUDED.emblem,
            current_season_id = EXCLUDED.current_season_id,
            current_season_start_date = EXCLUDED.current_season_start_date,
            current_season_end_date = EXCLUDED.current_season_end_date,
            updated_at = NOW()
    """, (
        comp['competition_id'],
        comp.get('name'),
        comp.get('code'),
        comp.get('area_name'),
        comp.get('emblem'),
        comp.get('current_season', {}).get('id'),
        comp.get('current_season', {}).get('startDate'),
        comp.get('current_season', {}).get('endDate'),
    ))
    logger.info(f"Competicao upsert: {comp.get('name')}")


def process_match(cur, msg_value):
    match = msg_value

    home_team = match.get('home_team', {})
    away_team = match.get('away_team', {})
    upsert_team(cur, home_team)
    upsert_team(cur, away_team)

    home_team_id = home_team.get('id')
    away_team_id = away_team.get('id')

    score = match.get('score', {})
    full_time = score.get('fullTime', {}) if score else {}

    cur.execute("""
        INSERT INTO football.fact_match
            (match_id, competition_id, season_id, match_date, status, matchday,
             stage, group_name, home_team_id, away_team_id,
             home_score, away_score, winner, duration, venue_name, referees)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (match_id) DO UPDATE SET
            status = EXCLUDED.status,
            home_score = EXCLUDED.home_score,
            away_score = EXCLUDED.away_score,
            winner = EXCLUDED.winner,
            duration = EXCLUDED.duration,
            updated_at = NOW()
    """, (
        match['match_id'],
        match.get('competition_id'),
        match.get('season_id'),
        match.get('match_date'),
        match.get('status'),
        match.get('matchday'),
        match.get('stage'),
        match.get('group'),
        home_team_id,
        away_team_id,
        full_time.get('home') if full_time else match.get('score', {}).get('home'),
        full_time.get('away') if full_time else match.get('score', {}).get('away'),
        match.get('winner'),
        match.get('duration', 'REGULAR'),
        match.get('venue'),
        json.dumps(match.get('referees', [])),
    ))

    referees = match.get('referees', [])
    for referee in referees:
        if referee.get('id'):
            upsert_player(cur, referee)

    logger.info(f"Match upsert: {match['match_id']} - {home_team.get('name')} x {away_team.get('name')}")


def process_standings(cur, msg_value):
    standings = msg_value
    competition_id = standings.get('competition_id')
    season_id = standings.get('season_id')
    matchday = standings.get('matchday')
    table = standings.get('table', [])

    for entry in table:
        team = entry.get('team', {})
        upsert_team(cur, team)
        team_id = team.get('id')

        if not team_id:
            continue

        cur.execute("""
            INSERT INTO football.fact_standings
                (competition_id, team_id, season_id, matchday, position,
                 played_games, won, draw, lost, points, goals_for, goals_against,
                 goal_difference, form, snapshot_date)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_DATE)
            ON CONFLICT (competition_id, team_id, season_id, matchday) DO UPDATE SET
                position = EXCLUDED.position,
                played_games = EXCLUDED.played_games,
                won = EXCLUDED.won,
                draw = EXCLUDED.draw,
                lost = EXCLUDED.lost,
                points = EXCLUDED.points,
                goals_for = EXCLUDED.goals_for,
                goals_against = EXCLUDED.goals_against,
                goal_difference = EXCLUDED.goal_difference,
                form = EXCLUDED.form,
                snapshot_date = CURRENT_DATE
        """, (
            competition_id,
            team_id,
            season_id,
            matchday,
            entry.get('position'),
            entry.get('playedGames'),
            entry.get('won'),
            entry.get('draw'),
            entry.get('lost'),
            entry.get('points'),
            entry.get('goalsFor'),
            entry.get('goalsAgainst'),
            entry.get('goalDifference'),
            entry.get('form'),
        ))

    logger.info(f"Standings upsert: comp {competition_id}, rodada {matchday}, {len(table)} times")


def main():
    logger.info('Iniciando Football Data Consumer...')

    try:
        conn = get_db_connection()
        logger.info('Conectado ao PostgreSQL')
    except Exception as e:
        logger.error(f'Falha ao conectar no PostgreSQL: {e}')
        return

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error(f'Erro no consumo: {msg.error()}')
                continue

            try:
                msg_value = json.loads(msg.value().decode('utf-8'))
            except Exception as e:
                logger.error(f'Erro ao decodificar mensagem: {e}')
                continue

            cur = conn.cursor()

            try:
                if msg.topic() == TOPIC_COMPETITIONS:
                    process_competition(cur, msg_value)
                elif msg.topic() == TOPIC_MATCHES:
                    process_match(cur, msg_value)
                elif msg.topic() == TOPIC_STANDINGS:
                    process_standings(cur, msg_value)

                conn.commit()
            except Exception as e:
                conn.rollback()
                logger.error(f'Erro processando mensagem do topico {msg.topic()}: {e}', exc_info=True)
            finally:
                cur.close()

    except KeyboardInterrupt:
        logger.info('Encerrando consumer...')
    finally:
        consumer.close()
        conn.close()


if __name__ == '__main__':
    main()
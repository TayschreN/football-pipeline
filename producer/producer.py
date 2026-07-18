import os
import json
import time
import logging
from datetime import datetime, timezone

import requests
from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger('football-producer')

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
FOOTBALL_API_KEY = os.getenv('FOOTBALL_API_KEY', '')
FOOTBALL_API_BASE_URL = os.getenv('FOOTBALL_API_BASE_URL', 'https://api.football-data.org/v4')
POLL_INTERVAL = int(os.getenv('POLL_INTERVAL_SECONDS', '60'))
SIMULATION_MODE = os.getenv('SIMULATION_MODE', 'false').lower() == 'true'

COMPETITIONS = ['BSA', 'PL', 'CL', 'PD', 'SA', 'BL1', 'FL1', 'DED']

TOPIC_MATCHES = 'football-matches'
TOPIC_COMPETITIONS = 'football-competitions'
TOPIC_STANDINGS = 'football-standings'

producer_conf = {
    'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
    'client.id': 'football-producer',
    'acks': 'all',
    'retries': 3,
}
producer = Producer(producer_conf)


def delivery_callback(err, msg):
    if err:
        logger.error(f'Falha ao entregar mensagem: {err}')
    else:
        logger.debug(f'Entregue: {msg.topic()} [{msg.partition()}] @ {msg.offset()}')


def publish(topic, key, data):
    try:
        producer.produce(
            topic=topic,
            key=str(key).encode('utf-8'),
            value=json.dumps(data, default=str).encode('utf-8'),
            callback=delivery_callback
        )
        producer.poll(0)
    except Exception as e:
        logger.error(f'Erro ao publicar em {topic}: {e}')


def api_get(endpoint):
    headers = {'X-Auth-Token': FOOTBALL_API_KEY}
    url = f'{FOOTBALL_API_BASE_URL}/{endpoint}'
    try:
        resp = requests.get(url, headers=headers, timeout=15)
        if resp.status_code == 429:
            logger.warning('Rate limit atingido, aguardando 60s...')
            time.sleep(60)
            return None
        resp.raise_for_status()
        return resp.json()
    except requests.exceptions.RequestException as e:
        logger.error(f'Erro na API {endpoint}: {e}')
        return None


def fetch_competitions():
    logger.info('Buscando competições...')
    data = api_get('competitions')
    if data and 'competitions' in data:
        for comp in data['competitions']:
            comp_data = {
                'competition_id': comp['id'],
                'name': comp.get('name'),
                'code': comp.get('code'),
                'area_name': comp.get('area', {}).get('name'),
                'emblem': comp.get('emblem'),
                'current_season': comp.get('currentSeason'),
            }
            publish(TOPIC_COMPETITIONS, comp['id'], comp_data)
            logger.info(f"Competicao: {comp.get('name')}")
        return True
    return False


def fetch_matches(competition_code=None):
    url = f'competitions/{competition_code}/matches' if competition_code else 'matches'
    params = {
        'status': 'SCHEDULED,IN_PLAY,PAUSED,FINISHED',
        'dateFrom': datetime.now(timezone.utc).strftime('%Y-%m-%d'),
        'dateTo': datetime.now(timezone.utc).strftime('%Y-%m-%d'),
        'limit': 100,
    }
    if competition_code:
        params.pop('dateFrom', None)
        params.pop('dateTo', None)

    data = api_get(f'{url}?{"&".join(f"{k}={v}" for k, v in params.items())}')
    if data and 'matches' in data:
        for match in data['matches']:
            match_data = {
                'match_id': match['id'],
                'competition_id': match.get('competition', {}).get('id'),
                'season_id': match.get('season', {}).get('id'),
                'match_date': match.get('utcDate'),
                'status': match.get('status'),
                'matchday': match.get('matchday'),
                'stage': match.get('stage'),
                'group': match.get('group'),
                'home_team': match.get('homeTeam'),
                'away_team': match.get('awayTeam'),
                'score': match.get('score'),
                'winner': match.get('score', {}).get('winner'),
                'duration': match.get('score', {}).get('duration'),
                'venue': match.get('venue'),
                'referees': match.get('referees', []),
            }
            publish(TOPIC_MATCHES, match['id'], match_data)
        logger.info(f"Partidas {competition_code or 'todas'}: {len(data['matches'])} eventos")
        return len(data['matches'])
    return 0


def fetch_standings(competition_code):
    data = api_get(f'competitions/{competition_code}/standings')
    if data and 'standings' in data:
        for standing in data['standings']:
            if standing.get('type') != 'TOTAL':
                continue
            standings_data = {
                'competition_id': data['competition']['id'],
                'competition_code': competition_code,
                'season_id': data.get('season', {}).get('id'),
                'matchday': standing.get('matchday'),
                'stage': standing.get('stage'),
                'type': standing.get('type'),
                'table': standing.get('table', []),
            }
            publish(TOPIC_STANDINGS, f"{data['competition']['id']}_{competition_code}", standings_data)
        logger.info(f"Classificacao {competition_code}: {len(data.get('standings', []))} tipos")
        return True
    return False


def simulate_data():
    from random import randint, choice

    teams = [
        {'id': 1, 'name': 'Flamengo', 'tla': 'FLA', 'crest': 'https://crests.football-data.org/1.svg'},
        {'id': 2, 'name': 'Palmeiras', 'tla': 'PAL', 'crest': 'https://crests.football-data.org/2.svg'},
        {'id': 3, 'name': 'Santos', 'tla': 'SAN', 'crest': 'https://crests.football-data.org/3.svg'},
        {'id': 4, 'name': 'Sao Paulo', 'tla': 'SAO', 'crest': 'https://crests.football-data.org/4.svg'},
        {'id': 5, 'name': 'Corinthians', 'tla': 'COR', 'crest': 'https://crests.football-data.org/5.svg'},
    ]

    competition = {
        'id': 2013,
        'name': 'Campeonato Brasileiro Série A',
        'code': 'BSA',
        'area_name': 'Brazil',
        'emblem': 'https://crests.football-data.org/764.svg',
    }

    publish(TOPIC_COMPETITIONS, competition['id'], {
        'competition_id': competition['id'],
        'name': competition['name'],
        'code': competition['code'],
        'area_name': competition['area_name'],
        'emblem': competition['emblem'],
        'current_season': {
            'id': 2024,
            'startDate': '2024-04-13',
            'endDate': '2024-12-08',
        },
    })

    match_pairs = [
        (1, 2), (3, 4), (5, 1), (2, 3), (4, 5),
        (1, 3), (2, 4), (3, 5), (4, 1), (5, 2),
    ]

    for i, (home, away) in enumerate(match_pairs):
        status = choice(['SCHEDULED', 'FINISHED', 'IN_PLAY'])
        home_score = randint(0, 4) if status in ('FINISHED', 'IN_PLAY') else None
        away_score = randint(0, 3) if status in ('FINISHED', 'IN_PLAY') else None

        match = {
            'match_id': 1000 + i,
            'competition_id': competition['id'],
            'season_id': 2024,
            'match_date': datetime.now(timezone.utc).isoformat(),
            'status': status,
            'matchday': randint(1, 38),
            'stage': 'REGULAR_SEASON',
            'group': None,
            'home_team': teams[home - 1],
            'away_team': teams[away - 1],
            'score': {
                'winner': 'HOME_TEAM' if home_score and away_score and home_score > away_score
                    else 'AWAY_TEAM' if home_score and away_score and away_score > home_score
                    else 'DRAW' if home_score is not None and away_score is not None
                    else None,
                'duration': 'REGULAR',
                'fullTime': {'home': home_score, 'away': away_score},
                'halfTime': {'home': randint(0, 2) if home_score else None,
                            'away': randint(0, 1) if away_score else None},
            },
            'winner': 'HOME_TEAM' if home_score and away_score and home_score > away_score
                else 'AWAY_TEAM' if home_score and away_score and away_score > home_score
                else 'DRAW' if home_score is not None and away_score is not None
                else None,
            'duration': 'REGULAR',
            'venue': f'Estadio do {teams[home - 1]["name"]}',
            'referees': [],
        }
        publish(TOPIC_MATCHES, match['match_id'], match)

    table = []
    for i, team in enumerate(teams):
        pg = randint(10, 20)
        w = randint(3, pg - 2)
        d = randint(1, pg - w - 1)
        l = pg - w - d
        gf = randint(10, 35)
        ga = randint(8, 30)
        table.append({
            'position': i + 1,
            'team': team,
            'playedGames': pg,
            'won': w,
            'draw': d,
            'lost': l,
            'points': w * 3 + d,
            'goalsFor': gf,
            'goalsAgainst': ga,
            'goalDifference': gf - ga,
            'form': ''.join(choice(['W', 'D', 'L']) for _ in range(5)),
        })

    publish(TOPIC_STANDINGS, f"{competition['id']}_BSA", {
        'competition_id': competition['id'],
        'competition_code': 'BSA',
        'season_id': 2024,
        'matchday': max(m['matchday'] for m in match_pairs),
        'stage': 'REGULAR_SEASON',
        'type': 'TOTAL',
        'table': table,
    })

    logger.info(f"Simulacao: {len(match_pairs)} partidas geradas")
    return len(match_pairs)


def main():
    logger.info('Iniciando Football Data Producer...')
    logger.info(f'Modo simulacao: {SIMULATION_MODE}')

    if not FOOTBALL_API_KEY and not SIMULATION_MODE:
        logger.warning('FOOTBALL_API_KEY nao definida. Ativando modo simulacao automaticamente.')
        SIMULATION_MODE_local = True
    else:
        SIMULATION_MODE_local = SIMULATION_MODE

    while True:
        try:
            if SIMULATION_MODE_local:
                simulate_data()
            else:
                fetch_competitions()
                for code in COMPETITIONS:
                    fetch_matches(code)
                    fetch_standings(code)
                    time.sleep(6)
                fetch_matches()

            producer.flush()
            logger.info(f'Ciclo completo. Aguardando {POLL_INTERVAL}s...')
            time.sleep(POLL_INTERVAL)

        except KeyboardInterrupt:
            logger.info('Encerrando...')
            producer.flush()
            break
        except Exception as e:
            logger.error(f'Erro no ciclo principal: {e}', exc_info=True)
            time.sleep(30)


if __name__ == '__main__':
    main()
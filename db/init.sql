CREATE SCHEMA IF NOT EXISTS football;

SET search_path TO football;

-- Dimensao: Competicao
CREATE TABLE IF NOT EXISTS dim_competition (
    competition_id INTEGER PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    code VARCHAR(10),
    area_name VARCHAR(100),
    emblem VARCHAR(255),
    current_season_id INTEGER,
    current_season_start_date DATE,
    current_season_end_date DATE,
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);

-- Dimensao: Time
CREATE TABLE IF NOT EXISTS dim_team (
    team_id INTEGER PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    short_name VARCHAR(50),
    tla VARCHAR(5),
    crest VARCHAR(255),
    venue VARCHAR(255),
    venue_capacity INTEGER,
    founded INTEGER,
    club_colors VARCHAR(100),
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);

-- Dimensao: Jogador
CREATE TABLE IF NOT EXISTS dim_player (
    player_id INTEGER PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    first_name VARCHAR(100),
    last_name VARCHAR(100),
    position VARCHAR(50),
    date_of_birth DATE,
    nationality VARCHAR(100),
    nationality_code VARCHAR(5),
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);

-- Dimensao: Data
CREATE TABLE IF NOT EXISTS dim_date (
    date_id INTEGER PRIMARY KEY,
    full_date DATE NOT NULL,
    year INTEGER NOT NULL,
    month INTEGER NOT NULL,
    month_name VARCHAR(20),
    day INTEGER NOT NULL,
    day_of_week INTEGER,
    day_name VARCHAR(20),
    week_of_year INTEGER,
    season VARCHAR(20)
);

-- Fato: Partida
CREATE TABLE IF NOT EXISTS fact_match (
    match_id INTEGER PRIMARY KEY,
    competition_id INTEGER NOT NULL REFERENCES dim_competition(competition_id),
    season_id INTEGER,
    match_date TIMESTAMP NOT NULL,
    status VARCHAR(20) DEFAULT 'SCHEDULED',
    matchday INTEGER,
    stage VARCHAR(50),
    group_name VARCHAR(50),
    home_team_id INTEGER NOT NULL REFERENCES dim_team(team_id),
    away_team_id INTEGER NOT NULL REFERENCES dim_team(team_id),
    home_score INTEGER,
    away_score INTEGER,
    winner VARCHAR(10),
    duration VARCHAR(20) DEFAULT 'REGULAR',
    venue_name VARCHAR(255),
    attendance INTEGER,
    referees JSONB,
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);

-- Fato: Evento de Partida (gols, cartoes, substituicoes)
CREATE TABLE IF NOT EXISTS fact_match_event (
    event_id SERIAL PRIMARY KEY,
    match_id INTEGER NOT NULL REFERENCES fact_match(match_id),
    team_id INTEGER REFERENCES dim_team(team_id),
    player_id INTEGER REFERENCES dim_player(player_id),
    assist_player_id INTEGER REFERENCES dim_player(player_id),
    event_type VARCHAR(20) NOT NULL CHECK (event_type IN ('GOAL', 'CARD', 'SUBSTITUTION', 'VAR')),
    event_subtype VARCHAR(30),
    minute INTEGER NOT NULL,
    extra_minute INTEGER,
    score_home INTEGER,
    score_away INTEGER,
    detail TEXT,
    created_at TIMESTAMP DEFAULT NOW()
);

-- Fato: Classificacao (snapshot por rodada)
CREATE TABLE IF NOT EXISTS fact_standings (
    standings_id SERIAL PRIMARY KEY,
    competition_id INTEGER NOT NULL REFERENCES dim_competition(competition_id),
    team_id INTEGER NOT NULL REFERENCES dim_team(team_id),
    season_id INTEGER,
    matchday INTEGER NOT NULL,
    position INTEGER NOT NULL,
    played_games INTEGER DEFAULT 0,
    won INTEGER DEFAULT 0,
    draw INTEGER DEFAULT 0,
    lost INTEGER DEFAULT 0,
    points INTEGER DEFAULT 0,
    goals_for INTEGER DEFAULT 0,
    goals_against INTEGER DEFAULT 0,
    goal_difference INTEGER DEFAULT 0,
    form VARCHAR(20),
    snapshot_date DATE DEFAULT CURRENT_DATE,
    created_at TIMESTAMP DEFAULT NOW(),
    UNIQUE (competition_id, team_id, season_id, matchday)
);

-- Indices para performance analitica
CREATE INDEX IF NOT EXISTS idx_fact_match_date ON fact_match(match_date);
CREATE INDEX IF NOT EXISTS idx_fact_match_competition ON fact_match(competition_id);
CREATE INDEX IF NOT EXISTS idx_fact_match_status ON fact_match(status);
CREATE INDEX IF NOT EXISTS idx_fact_match_home_team ON fact_match(home_team_id);
CREATE INDEX IF NOT EXISTS idx_fact_match_away_team ON fact_match(away_team_id);
CREATE INDEX IF NOT EXISTS idx_fact_match_event_match ON fact_match_event(match_id);
CREATE INDEX IF NOT EXISTS idx_fact_match_event_type ON fact_match_event(event_type);
CREATE INDEX IF NOT EXISTS idx_fact_standings_competition ON fact_standings(competition_id);
CREATE INDEX IF NOT EXISTS idx_fact_standings_snapshot ON fact_standings(snapshot_date);

-- View: Resumo de partidas para dashboard
CREATE OR REPLACE VIEW v_match_summary AS
SELECT
    m.match_id,
    m.match_date,
    m.status,
    m.matchday,
    c.name AS competition_name,
    c.area_name,
    ht.name AS home_team,
    ht.crest AS home_crest,
    at.name AS away_team,
    at.crest AS away_crest,
    m.home_score,
    m.away_score,
    m.winner,
    m.venue_name,
    CASE
        WHEN m.status = 'FINISHED' THEN 'Finalizado'
        WHEN m.status = 'IN_PLAY' THEN 'Ao Vivo'
        WHEN m.status = 'PAUSED' THEN 'Intervalo'
        WHEN m.status = 'SCHEDULED' THEN 'Agendado'
        WHEN m.status = 'POSTPONED' THEN 'Adiado'
        WHEN m.status = 'CANCELLED' THEN 'Cancelado'
        ELSE m.status
    END AS status_br
FROM fact_match m
JOIN dim_competition c ON m.competition_id = c.competition_id
JOIN dim_team ht ON m.home_team_id = ht.team_id
JOIN dim_team at ON m.away_team_id = at.team_id;

-- View: Classificacao atual
CREATE OR REPLACE VIEW v_current_standings AS
SELECT DISTINCT ON (s.competition_id, s.team_id)
    s.competition_id,
    c.name AS competition_name,
    c.emblem AS competition_emblem,
    s.team_id,
    t.name AS team_name,
    t.crest AS team_crest,
    s.position,
    s.played_games,
    s.won,
    s.draw,
    s.lost,
    s.points,
    s.goals_for,
    s.goals_against,
    s.goal_difference,
    s.form,
    s.matchday,
    s.snapshot_date
FROM fact_standings s
JOIN dim_competition c ON s.competition_id = c.competition_id
JOIN dim_team t ON s.team_id = t.team_id
ORDER BY s.competition_id, s.team_id, s.matchday DESC;

-- View: Estatisticas dos times
CREATE OR REPLACE VIEW v_team_stats AS
SELECT
    t.team_id,
    t.name AS team_name,
    t.crest,
    COUNT(DISTINCT m.match_id) AS total_jogos,
    SUM(CASE WHEN m.winner = 'HOME_TEAM' AND m.home_team_id = t.team_id THEN 1
             WHEN m.winner = 'AWAY_TEAM' AND m.away_team_id = t.team_id THEN 1
             WHEN m.winner = 'DRAW' THEN 0
             WHEN m.winner IS NULL THEN 0
             ELSE 0 END) AS vitorias,
    SUM(CASE WHEN m.winner = 'DRAW' THEN 1 ELSE 0 END) AS empates,
    SUM(CASE WHEN m.winner = 'HOME_TEAM' AND m.away_team_id = t.team_id THEN 1
             WHEN m.winner = 'AWAY_TEAM' AND m.home_team_id = t.team_id THEN 1
             WHEN m.winner = 'DRAW' THEN 0
             ELSE 0 END) AS derrotas,
    SUM(CASE WHEN m.home_team_id = t.team_id THEN COALESCE(m.home_score, 0)
             ELSE COALESCE(m.away_score, 0) END) AS gols_pro,
    SUM(CASE WHEN m.home_team_id = t.team_id THEN COALESCE(m.away_score, 0)
             ELSE COALESCE(m.home_score, 0) END) AS gols_contra
FROM dim_team t
LEFT JOIN fact_match m ON (m.home_team_id = t.team_id OR m.away_team_id = t.team_id)
    AND m.status = 'FINISHED'
GROUP BY t.team_id, t.name, t.crest;

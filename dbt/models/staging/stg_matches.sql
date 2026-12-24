select
    match_id,
    competition_code,
    season,
    utc_date,
    status,
    matchday,
    stage,
    home_team_id,
    away_team_id,
    home_score,
    away_score,
    winner
from {{ source('raw', 'matches') }}

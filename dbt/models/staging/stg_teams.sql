select
    team_id,
    name as team_name,
    short_name,
    tla,
    crest,
    founded,
    venue,
    area_name
from {{ source('raw', 'teams') }}

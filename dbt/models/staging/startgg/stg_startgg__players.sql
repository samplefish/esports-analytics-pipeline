-- One row per start.gg player (a person, across all tournaments).
-- Players aren't a raw file of their own: they appear inside each event's entrants. This
-- collects them and keeps each player's most recent gamer tag and sponsor, because people
-- change tags and the current one is what a ranking should show.

with appearances as (
    select
        p.value:player.id::bigint                       as player_id,
        p.value:player.gamerTag::string                 as gamer_tag,
        p.value:player.prefix::string                   as sponsor_prefix,
        p.value:user.id::bigint                         as user_id,
        p.value:user.slug::string                       as user_slug,
        raw.tournament_date,
        raw.data:_meta.extracted_at::timestamp          as extracted_at
    from {{ source('startgg', 'startgg_entrants') }} as raw,
        lateral variant_explode(raw.data:data) as e,
        -- Second explode: each entrant has a participants array (one person in singles).
        lateral variant_explode(e.value:participants) as p
)

select
    player_id,
    gamer_tag,
    nullif(sponsor_prefix, '')                          as sponsor_prefix,
    user_id,
    regexp_replace(user_slug, '^user/', '')             as user_slug,
    min(tournament_date) over (partition by player_id)  as first_seen_date,
    max(tournament_date) over (partition by player_id)  as last_seen_date
from appearances
where player_id is not null
qualify row_number() over (partition by player_id order by tournament_date desc, extracted_at desc) = 1

-- One row per event (a bracket within a tournament, e.g. "Ultimate Singles").
-- Events arrive nested inside tournament.json, so this explodes that array.
-- It lists every event of the tournament, other games included; the intermediate layer
-- picks the ones that count.

with raw as (
    select *
    from {{ source('startgg', 'startgg_tournaments') }}
    {{ latest_extract('data:data.id::bigint') }}
)

select
    e.value:id::bigint                                  as event_id,
    raw.data:data.id::bigint                            as tournament_id,
    e.value:name::string                                as event_name,
    e.value:slug::string                                as event_slug,
    e.value:type::int                                   as event_type,     -- 1 = singles, 2 = teams
    e.value:state::string                               as event_state,    -- CREATED / ACTIVE / COMPLETED
    timestamp_seconds(e.value:startAt::bigint)          as start_at,
    e.value:numEntrants::int                            as num_entrants,
    e.value:isOnline::boolean                           as is_online,
    e.value:videogame.id::bigint                        as videogame_id,
    e.value:videogame.displayName::string               as videogame_name
from raw,
    -- variant_explode turns a JSON array into rows; `value` holds each element.
    lateral variant_explode(raw.data:data.events) as e

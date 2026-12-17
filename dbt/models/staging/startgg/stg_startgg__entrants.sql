-- One row per entrant in an event: the link between an event's brackets and start.gg players.
-- Sets name *entrants* (an event-specific registration), not players. To follow someone across
-- tournaments you need the entrant's participant -> player, start.gg's stable identity.

with raw as (
    select *
    from {{ source('startgg', 'startgg_entrants') }}
    {{ latest_extract('event_id') }}
)

select
    e.value:id::bigint                                  as entrant_id,
    raw.event_id,
    e.value:name::string                                as entrant_name,      -- display name incl. sponsor prefix, e.g. "NS | BeastModePaul"
    e.value:initialSeedNum::int                         as initial_seed,
    e.value:standing.placement::int                     as placement,         -- final placement in the event (ties share a number)
    -- null in the API means "not disqualified".
    coalesce(e.value:isDisqualified::boolean, false)    as is_disqualified,
    size(e.value:participants::array<variant>)          as participant_count, -- 1 in singles, 2+ in teams
    -- Only meaningful for singles; for teams the intermediate layer ignores it.
    e.value:participants[0].player.id::bigint           as player_id,
    e.value:participants[0].player.gamerTag::string     as gamer_tag,
    e.value:participants[0].player.prefix::string       as sponsor_prefix,
    e.value:participants[0].user.id::bigint             as user_id            -- null for players without a start.gg account
from raw,
    lateral variant_explode(raw.data:data) as e

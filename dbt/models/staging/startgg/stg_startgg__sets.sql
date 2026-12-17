-- One row per set (a match between two entrants).
-- Each set has two "slots"; this spreads them into entrant_1_* / entrant_2_* columns, since
-- the sets we care about always have exactly two sides.

with raw as (
    select *
    from {{ source('startgg', 'startgg_sets') }}
    {{ latest_extract('event_id') }}
)

select
    -- String, not bigint: unstarted brackets contain placeholder sets with ids like "preview_123_4".
    s.value:id::string                                  as set_id,
    raw.event_id,
    s.value:id::string like 'preview%'                  as is_preview,
    s.value:state::int                                  as set_state,          -- 1 = not started, 2 = in progress, 3 = completed
    s.value:state::int = 3                              as is_completed,
    s.value:winnerId::bigint                            as winner_entrant_id,
    s.value:round::int                                  as round_number,       -- positive = winners side, negative = losers side
    s.value:fullRoundText::string                       as round_name,
    s.value:identifier::string                          as bracket_identifier,
    s.value:displayScore::string                        as display_score,
    s.value:totalGames::int                             as best_of,
    timestamp_seconds(s.value:startedAt::bigint)        as started_at,
    timestamp_seconds(s.value:completedAt::bigint)      as completed_at,
    s.value:phaseGroup.id::bigint                       as phase_group_id,
    s.value:phaseGroup.displayIdentifier::string        as phase_group_name,  -- the pool, e.g. "A2"
    s.value:phaseGroup.phase.id::bigint                 as phase_id,
    s.value:phaseGroup.phase.name::string               as phase_name,        -- e.g. "Pools", "Top 8"
    size(s.value:slots::array<variant>)                 as slot_count,
    s.value:slots[0].entrant.id::bigint                 as entrant_1_id,
    s.value:slots[1].entrant.id::bigint                 as entrant_2_id,
    -- Games won in the set. -1 means that side was disqualified (usually a no-show), so
    -- the set wasn't actually played. Cast via double: the API sometimes sends 3.0.
    cast(s.value:slots[0].standing.stats.score.value::double as int) as entrant_1_score,
    cast(s.value:slots[1].standing.stats.score.value::double as int) as entrant_2_score
from raw,
    lateral variant_explode(raw.data:data) as s

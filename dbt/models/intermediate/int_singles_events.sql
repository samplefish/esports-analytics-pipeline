-- The events that feed rankings and Elo: completed Smash Ultimate singles brackets.
-- Game and event type come from vars in dbt_project.yml, so the same models work for
-- another game by changing one number.

select
    e.event_id,
    e.event_name,
    e.tournament_id,
    t.tournament_name,
    t.tournament_slug,
    t.start_date_local,
    t.is_online,
    e.num_entrants,
    -- When the event started. Used as the time of any set that has no timestamps of its own.
    coalesce(e.start_at, t.start_at)                    as event_start_at
from {{ ref('stg_startgg__events') }} as e
join {{ ref('stg_startgg__tournaments') }} as t
    on e.tournament_id = t.tournament_id
where e.videogame_id = {{ var('startgg_videogame_id') }}
  and e.event_type = {{ var('startgg_singles_event_type') }}
  and e.event_state = 'COMPLETED'

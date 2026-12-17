-- One row per tournament.
-- Staging only renames, casts and flattens. No filtering or business rules here.
-- `data:data.id::bigint` is Databricks' VARIANT syntax: path into the JSON with `:`, cast with `::`.

with raw as (
    select *
    from {{ source('startgg', 'startgg_tournaments') }}
    {{ latest_extract('data:data.id::bigint') }}
)

select
    data:data.id::bigint                                   as tournament_id,
    data:data.name::string                                 as tournament_name,
    -- The API returns "tournament/<slug>"; the bare slug is what appears in start.gg URLs.
    regexp_replace(data:data.slug::string, '^tournament/', '') as tournament_slug,
    timestamp_seconds(data:data.startAt::bigint)           as start_at,   -- start.gg sends Unix seconds, UTC
    timestamp_seconds(data:data.endAt::bigint)             as end_at,
    data:data.timezone::string                             as timezone,
    -- The day it happened where it happened. A Wednesday 8pm Atlanta weekly is Thursday in UTC.
    coalesce(
        to_date(from_utc_timestamp(timestamp_seconds(data:data.startAt::bigint), data:data.timezone::string)),
        tournament_date
    )                                                      as start_date_local,
    data:data.city::string                                 as city,
    data:data.countryCode::string                          as country_code,
    data:data.isOnline::boolean                            as is_online,
    data:data.numAttendees::int                            as num_attendees,
    data:_meta.extracted_at::timestamp                     as extracted_at
from raw

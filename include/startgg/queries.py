"""GraphQL queries for the start.gg API.

Explore the schema interactively at https://developer.start.gg/explorer.

Each object in a response counts toward start.gg's limit of 1000 objects per request,
and nested objects count too. A set below is about 12 objects (set + phaseGroup + phase +
2 slots x (slot, standing, stats, score, entrant)). So 40 sets per page is about 480,
leaving headroom. If a page still comes back too big, the client halves perPage and continues.
"""

# One request: the tournament and the list of its events (no pagination needed; tournaments
# have tens of events, not thousands).
TOURNAMENT_EVENTS = """
query TournamentEvents($slug: String!) {
  tournament(slug: $slug) {
    id
    name
    slug
    startAt
    endAt
    timezone
    city
    countryCode
    isOnline
    numAttendees
    events {
      id
      name
      slug
      type
      state
      startAt
      numEntrants
      isOnline
      videogame { id name displayName }
    }
  }
}
"""

# Discovery: find past tournaments for one game, optionally in one US state / country,
# between two dates. The `events` filter keeps only that game's events: a convention
# also lists its Street Fighter, Tekken etc. events, and we don't want to pull those.
TOURNAMENT_SEARCH = """
query TournamentSearch(
  $page: Int!, $perPage: Int!, $videogameId: ID!,
  $afterDate: Timestamp, $beforeDate: Timestamp,
  $addrState: String, $countryCode: String
) {
  tournaments(query: {
    page: $page
    perPage: $perPage
    sortBy: "startAt asc"
    filter: {
      past: true
      videogameIds: [$videogameId]
      afterDate: $afterDate
      beforeDate: $beforeDate
      addrState: $addrState
      countryCode: $countryCode
    }
  }) {
    pageInfo { total totalPages }
    nodes {
      id
      slug
      name
      startAt
      endAt
      numAttendees
      city
      addrState
      countryCode
      isOnline
      events(filter: { videogameId: [$videogameId] }) {
        id
        name
        type
        state
        numEntrants
        isOnline
      }
    }
  }
}
"""

# Entrants are the people (or teams) registered in an event. Each one has participants,
# and each participant links to a *player*, start.gg's stable cross-tournament identity.
# That player.id is what lets you track someone across tournaments.
EVENT_ENTRANTS = """
query EventEntrants($eventId: ID!, $page: Int!, $perPage: Int!) {
  event(id: $eventId) {
    entrants(query: { page: $page, perPage: $perPage }) {
      pageInfo { total totalPages }
      nodes {
        id
        name
        initialSeedNum
        isDisqualified
        standing { placement }
        participants {
          id
          gamerTag
          player { id gamerTag prefix }
          user { id slug }
        }
      }
    }
  }
}
"""

# Phases are an event's stages (e.g. Pools -> Top 8, or Qualifiers -> Finals). Each phase is
# split into phase groups (a pool, or a race room). Phases whose bracketType is CUSTOM_SCHEDULE
# (free-for-all races, mogis) have no sets at all. The only results they record are each
# entrant's placement inside its group, which is what the two queries below fetch.
EVENT_PHASES = """
query EventPhases($eventId: ID!) {
  event(id: $eventId) {
    phases {
      id
      name
      phaseOrder
      bracketType
      numSeeds
      groupCount
      state
    }
  }
}
"""

PHASE_GROUPS = """
query PhaseGroups($phaseId: ID!, $page: Int!, $perPage: Int!) {
  phase(id: $phaseId) {
    phaseGroups(query: { page: $page, perPage: $perPage }) {
      pageInfo { total totalPages }
      nodes {
        id
        displayIdentifier
        bracketType
        state
      }
    }
  }
}
"""

PHASE_GROUP_STANDINGS = """
query PhaseGroupStandings($phaseGroupId: ID!, $page: Int!, $perPage: Int!) {
  phaseGroup(id: $phaseGroupId) {
    standings(query: { page: $page, perPage: $perPage }) {
      pageInfo { total totalPages }
      nodes {
        id
        placement
        entrant { id name }
        stats { score { value } }
      }
    }
  }
}
"""

# Sets are individual matches. sortType STANDARD orders them by bracket position, which
# stays stable while we page through (the default order can shift between requests).
EVENT_SETS = """
query EventSets($eventId: ID!, $page: Int!, $perPage: Int!) {
  event(id: $eventId) {
    sets(page: $page, perPage: $perPage, sortType: STANDARD) {
      pageInfo { total totalPages }
      nodes {
        id
        round
        fullRoundText
        identifier
        state
        winnerId
        displayScore
        totalGames
        startedAt
        completedAt
        phaseGroup {
          id
          displayIdentifier
          phase { id name }
        }
        slots {
          entrant { id name }
          standing {
            placement
            stats { score { value } }
          }
        }
      }
    }
  }
}
"""

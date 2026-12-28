// ESPN CDN team-logo URLs derived from the sport key + team abbreviation.
// The backend doesn't ship logo URLs, so we build them here and fall back to a
// text badge (see components/TeamLogo) when ESPN has no matching asset.

const ESPN_LEAGUE: Record<string, string> = {
  baseball_mlb: "mlb",
  basketball_nba: "nba",
  basketball_wnba: "wnba",
  americanfootball_nfl: "nfl",
  hockey_nhl: "nhl",
  // World Cup national teams live under ESPN's "countries" logo set, keyed by
  // the same 3-letter code we use (e.g. .../teamlogos/countries/500/arg.png).
  soccer_fifa_world_cup: "countries",
};

// ESPN's own NBA codes, where they differ from ours. College teams are left out:
// ESPN files those logos under numeric ids, so they show the text badge.
const ESPN_NBA_CODE: Record<string, string> = {
  BRK: "bkn",
  CHH: "cha",
  GSW: "gs",
  NOP: "no",
  NYK: "ny",
  SAS: "sa",
  UTA: "utah",
  WAS: "wsh",
};

export function teamLogoUrl(sport: string, abbr: string): string | null {
  const league = ESPN_LEAGUE[sport];
  if (!league || !abbr) return null;
  const code =
    (sport === "basketball_nba" && ESPN_NBA_CODE[abbr]) || abbr.toLowerCase();
  return `https://a.espncdn.com/i/teamlogos/${league}/500/${code}.png`;
}

-- Private pick log (see pick_log.py). Run once in the Supabase SQL editor.
create table if not exists public.pick_log (
    id             text primary key,
    source         text not null,              -- model | review
    sport          text not null,
    date           date not null,              -- game date, US Eastern
    event_id       text not null,
    commence_time  timestamptz not null,
    player         text not null,
    team           text,
    opponent       text,
    stat           text not null,
    stat_label     text,
    line           double precision not null,
    open_line      double precision,           -- line the first time we saw it
    price_over     double precision,
    price_under    double precision,
    book           text,
    side           text not null,              -- over | under
    projection     double precision,
    confidence     double precision,           -- current formula
    confidence_v1  double precision,           -- original formula, for comparison
    over_rate      double precision,           -- share of season games over the line
    games          integer,
    std_dev        double precision,
    usage_recent   double precision,           -- carries/targets/attempts, last 3 games
    usage_season   double precision,
    teammate_lift  double precision,           -- projection multiplier for regulars newly out
    injury_status  text,
    on_board       boolean not null default false,
    review_rank    integer,
    note           text,
    saved_at       timestamptz not null,
    actual         double precision,
    usage_actual   double precision,
    result         text not null default 'pending',  -- pending | won | lost | push | void
    miss_reason    text,
    graded_at      timestamptz
);
alter table public.pick_log add column if not exists teammate_lift double precision;
create index if not exists pick_log_sport_date on public.pick_log (sport, date);
create index if not exists pick_log_result on public.pick_log (result);

-- No policies on purpose: only the service-role key can read or write.
alter table public.pick_log enable row level security;

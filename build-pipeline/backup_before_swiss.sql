--
-- PostgreSQL database dump
--

\restrict C7KSKBLCAoftgSQJx9DpFh6Ak4joqXo7m5pXFfk7vKQzIxZUGGOnFIRmwQIpUnp

-- Dumped from database version 16.15 (Ubuntu 16.15-0ubuntu0.24.04.1)
-- Dumped by pg_dump version 16.15 (Ubuntu 16.15-0ubuntu0.24.04.1)

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: agents; Type: TABLE; Schema: public; Owner: poker
--

CREATE TABLE public.agents (
    agent_id bigint NOT NULL,
    team_slug text NOT NULL,
    team_name text NOT NULL,
    repo_url text NOT NULL,
    commit_sha text NOT NULL,
    image_ref text NOT NULL,
    image_digest text NOT NULL,
    added_bytes bigint,
    is_active boolean DEFAULT true NOT NULL,
    built_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT agents_added_bytes_check CHECK ((added_bytes >= 0)),
    CONSTRAINT agents_commit_sha_check CHECK ((commit_sha ~ '^[0-9a-f]{40}$'::text)),
    CONSTRAINT agents_image_digest_check CHECK ((image_digest ~ '@sha256:[0-9a-f]{64}$'::text)),
    CONSTRAINT agents_team_slug_check CHECK ((team_slug ~ '^[a-z0-9]+(-[a-z0-9]+)*$'::text))
);


ALTER TABLE public.agents OWNER TO poker;

--
-- Name: TABLE agents; Type: COMMENT; Schema: public; Owner: poker
--

COMMENT ON TABLE public.agents IS 'One row per team: its current working bot image. Written by build_submissions.py.';


--
-- Name: COLUMN agents.image_digest; Type: COMMENT; Schema: public; Owner: poker
--

COMMENT ON COLUMN public.agents.image_digest IS 'Pods must pull by digest, so a rebuilt tag can never change a scheduled match.';


--
-- Name: agents_agent_id_seq; Type: SEQUENCE; Schema: public; Owner: poker
--

CREATE SEQUENCE public.agents_agent_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE public.agents_agent_id_seq OWNER TO poker;

--
-- Name: agents_agent_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: poker
--

ALTER SEQUENCE public.agents_agent_id_seq OWNED BY public.agents.agent_id;


--
-- Name: half_results; Type: TABLE; Schema: public; Owner: poker
--

CREATE TABLE public.half_results (
    half_id bigint NOT NULL,
    match_id bigint NOT NULL,
    half smallint NOT NULL,
    status text DEFAULT 'pending'::text NOT NULL,
    k8s_job_name text,
    attempts integer DEFAULT 0 NOT NULL,
    agent1_chips integer,
    agent2_chips integer,
    result jsonb,
    error text,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    failed_agent text,
    CONSTRAINT chips_are_zero_sum CHECK (((agent1_chips IS NULL) OR (agent2_chips IS NULL) OR ((agent1_chips + agent2_chips) = 0))),
    CONSTRAINT done_needs_result CHECK (((status <> 'done'::text) OR (result IS NOT NULL))),
    CONSTRAINT half_results_failed_agent_check CHECK ((failed_agent = ANY (ARRAY['agent1'::text, 'agent2'::text, 'both'::text]))),
    CONSTRAINT half_results_half_check CHECK ((half = ANY (ARRAY[1, 2]))),
    CONSTRAINT half_results_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'running'::text, 'done'::text, 'failed'::text])))
);


ALTER TABLE public.half_results OWNER TO poker;

--
-- Name: half_results_half_id_seq; Type: SEQUENCE; Schema: public; Owner: poker
--

CREATE SEQUENCE public.half_results_half_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE public.half_results_half_id_seq OWNER TO poker;

--
-- Name: half_results_half_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: poker
--

ALTER SEQUENCE public.half_results_half_id_seq OWNED BY public.half_results.half_id;


--
-- Name: matches; Type: TABLE; Schema: public; Owner: poker
--

CREATE TABLE public.matches (
    match_id bigint NOT NULL,
    run_id bigint NOT NULL,
    agent1_id bigint NOT NULL,
    agent2_id bigint NOT NULL,
    agent1_image text NOT NULL,
    agent2_image text NOT NULL,
    match_seed text NOT NULL,
    num_deals integer NOT NULL,
    status text DEFAULT 'pending'::text NOT NULL,
    verdict text,
    points_agent1 numeric(2,1),
    points_agent2 numeric(2,1),
    mean_bb double precision,
    std_bb double precision,
    stderr_bb double precision,
    ci_low double precision,
    ci_high double precision,
    reason text,
    result jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    finished_at timestamp with time zone,
    forfeited_agent text,
    CONSTRAINT done_needs_verdict CHECK (((status <> 'done'::text) OR (verdict IS NOT NULL))),
    CONSTRAINT matches_agent1_image_check CHECK ((agent1_image ~ '@sha256:[0-9a-f]{64}$'::text)),
    CONSTRAINT matches_agent2_image_check CHECK ((agent2_image ~ '@sha256:[0-9a-f]{64}$'::text)),
    CONSTRAINT matches_forfeited_agent_check CHECK ((forfeited_agent = ANY (ARRAY['agent1'::text, 'agent2'::text, 'both'::text]))),
    CONSTRAINT matches_num_deals_check CHECK ((num_deals > 0)),
    CONSTRAINT matches_points_agent1_check CHECK ((points_agent1 = ANY (ARRAY[(0)::numeric, 0.5, (1)::numeric]))),
    CONSTRAINT matches_points_agent2_check CHECK ((points_agent2 = ANY (ARRAY[(0)::numeric, 0.5, (1)::numeric]))),
    CONSTRAINT matches_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'running'::text, 'done'::text, 'failed'::text]))),
    CONSTRAINT matches_verdict_check CHECK ((verdict = ANY (ARRAY['AGENT1_WIN'::text, 'AGENT2_WIN'::text, 'CHOP'::text]))),
    CONSTRAINT no_self_match CHECK ((agent1_id <> agent2_id)),
    CONSTRAINT points_add_up_to_1 CHECK (((verdict IS NULL) OR ((points_agent1 + points_agent2) = (1)::numeric)))
);


ALTER TABLE public.matches OWNER TO poker;

--
-- Name: matches_match_id_seq; Type: SEQUENCE; Schema: public; Owner: poker
--

CREATE SEQUENCE public.matches_match_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE public.matches_match_id_seq OWNER TO poker;

--
-- Name: matches_match_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: poker
--

ALTER SEQUENCE public.matches_match_id_seq OWNED BY public.matches.match_id;


--
-- Name: tournament_runs; Type: TABLE; Schema: public; Owner: poker
--

CREATE TABLE public.tournament_runs (
    run_id bigint NOT NULL,
    name text NOT NULL,
    num_deals integer DEFAULT 1000 NOT NULL,
    status text DEFAULT 'pending'::text NOT NULL,
    notes text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    finished_at timestamp with time zone,
    CONSTRAINT tournament_runs_num_deals_check CHECK ((num_deals > 0)),
    CONSTRAINT tournament_runs_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'running'::text, 'done'::text, 'cancelled'::text])))
);


ALTER TABLE public.tournament_runs OWNER TO poker;

--
-- Name: standings; Type: VIEW; Schema: public; Owner: poker
--

CREATE VIEW public.standings AS
 WITH sides AS (
         SELECT matches.run_id,
            matches.agent1_id AS agent_id,
            matches.points_agent1 AS points,
            matches.mean_bb AS bb_per_deal
           FROM public.matches
          WHERE ((matches.status = ANY (ARRAY['done'::text, 'failed'::text])) AND (matches.points_agent1 IS NOT NULL))
        UNION ALL
         SELECT matches.run_id,
            matches.agent2_id,
            matches.points_agent2,
            (- matches.mean_bb)
           FROM public.matches
          WHERE ((matches.status = ANY (ARRAY['done'::text, 'failed'::text])) AND (matches.points_agent2 IS NOT NULL))
        )
 SELECT r.run_id,
    r.name AS run_name,
    a.team_slug,
    a.team_name,
    count(*) AS matches_played,
    sum(((s.points = (1)::numeric))::integer) AS wins,
    sum(((s.points = 0.5))::integer) AS chops,
    sum(((s.points = (0)::numeric))::integer) AS losses,
    sum(s.points) AS points,
    round((avg(s.bb_per_deal))::numeric, 3) AS avg_bb_per_deal
   FROM ((sides s
     JOIN public.agents a ON ((a.agent_id = s.agent_id)))
     JOIN public.tournament_runs r ON ((r.run_id = s.run_id)))
  GROUP BY r.run_id, r.name, a.team_slug, a.team_name
  ORDER BY r.run_id, (sum(s.points)) DESC, (round((avg(s.bb_per_deal))::numeric, 3)) DESC NULLS LAST;


ALTER VIEW public.standings OWNER TO poker;

--
-- Name: tournament_runs_run_id_seq; Type: SEQUENCE; Schema: public; Owner: poker
--

CREATE SEQUENCE public.tournament_runs_run_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE public.tournament_runs_run_id_seq OWNER TO poker;

--
-- Name: tournament_runs_run_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: poker
--

ALTER SEQUENCE public.tournament_runs_run_id_seq OWNED BY public.tournament_runs.run_id;


--
-- Name: agents agent_id; Type: DEFAULT; Schema: public; Owner: poker
--

ALTER TABLE ONLY public.agents ALTER COLUMN agent_id SET DEFAULT nextval('public.agents_agent_id_seq'::regclass);


--
-- Name: half_results half_id; Type: DEFAULT; Schema: public; Owner: poker
--

ALTER TABLE ONLY public.half_results ALTER COLUMN half_id SET DEFAULT nextval('public.half_results_half_id_seq'::regclass);


--
-- Name: matches match_id; Type: DEFAULT; Schema: public; Owner: poker
--

ALTER TABLE ONLY public.matches ALTER COLUMN match_id SET DEFAULT nextval('public.matches_match_id_seq'::regclass);


--
-- Name: tournament_runs run_id; Type: DEFAULT; Schema: public; Owner: poker
--

ALTER TABLE ONLY public.tournament_runs ALTER COLUMN run_id SET DEFAULT nextval('public.tournament_runs_run_id_seq'::regclass);


--
-- Data for Name: agents; Type: TABLE DATA; Schema: public; Owner: poker
--

COPY public.agents (agent_id, team_slug, team_name, repo_url, commit_sha, image_ref, image_digest, added_bytes, is_active, built_at) FROM stdin;
\.


--
-- Data for Name: half_results; Type: TABLE DATA; Schema: public; Owner: poker
--

COPY public.half_results (half_id, match_id, half, status, k8s_job_name, attempts, agent1_chips, agent2_chips, result, error, started_at, finished_at, failed_agent) FROM stdin;
\.


--
-- Data for Name: matches; Type: TABLE DATA; Schema: public; Owner: poker
--

COPY public.matches (match_id, run_id, agent1_id, agent2_id, agent1_image, agent2_image, match_seed, num_deals, status, verdict, points_agent1, points_agent2, mean_bb, std_bb, stderr_bb, ci_low, ci_high, reason, result, created_at, finished_at, forfeited_agent) FROM stdin;
\.


--
-- Data for Name: tournament_runs; Type: TABLE DATA; Schema: public; Owner: poker
--

COPY public.tournament_runs (run_id, name, num_deals, status, notes, created_at, finished_at) FROM stdin;
\.


--
-- Name: agents_agent_id_seq; Type: SEQUENCE SET; Schema: public; Owner: poker
--

SELECT pg_catalog.setval('public.agents_agent_id_seq', 1, false);


--
-- Name: half_results_half_id_seq; Type: SEQUENCE SET; Schema: public; Owner: poker
--

SELECT pg_catalog.setval('public.half_results_half_id_seq', 1, false);


--
-- Name: matches_match_id_seq; Type: SEQUENCE SET; Schema: public; Owner: poker
--

SELECT pg_catalog.setval('public.matches_match_id_seq', 1, false);


--
-- Name: tournament_runs_run_id_seq; Type: SEQUENCE SET; Schema: public; Owner: poker
--

SELECT pg_catalog.setval('public.tournament_runs_run_id_seq', 1, false);


--
-- Name: agents agents_pkey; Type: CONSTRAINT; Schema: public; Owner: poker
--

ALTER TABLE ONLY public.agents
    ADD CONSTRAINT agents_pkey PRIMARY KEY (agent_id);


--
-- Name: agents agents_team_slug_key; Type: CONSTRAINT; Schema: public; Owner: poker
--

ALTER TABLE ONLY public.agents
    ADD CONSTRAINT agents_team_slug_key UNIQUE (team_slug);


--
-- Name: half_results half_results_pkey; Type: CONSTRAINT; Schema: public; Owner: poker
--

ALTER TABLE ONLY public.half_results
    ADD CONSTRAINT half_results_pkey PRIMARY KEY (half_id);


--
-- Name: matches matches_pkey; Type: CONSTRAINT; Schema: public; Owner: poker
--

ALTER TABLE ONLY public.matches
    ADD CONSTRAINT matches_pkey PRIMARY KEY (match_id);


--
-- Name: half_results one_row_per_half; Type: CONSTRAINT; Schema: public; Owner: poker
--

ALTER TABLE ONLY public.half_results
    ADD CONSTRAINT one_row_per_half UNIQUE (match_id, half);


--
-- Name: tournament_runs tournament_runs_name_key; Type: CONSTRAINT; Schema: public; Owner: poker
--

ALTER TABLE ONLY public.tournament_runs
    ADD CONSTRAINT tournament_runs_name_key UNIQUE (name);


--
-- Name: tournament_runs tournament_runs_pkey; Type: CONSTRAINT; Schema: public; Owner: poker
--

ALTER TABLE ONLY public.tournament_runs
    ADD CONSTRAINT tournament_runs_pkey PRIMARY KEY (run_id);


--
-- Name: half_results_unfinished; Type: INDEX; Schema: public; Owner: poker
--

CREATE INDEX half_results_unfinished ON public.half_results USING btree (status, match_id) WHERE (status = ANY (ARRAY['pending'::text, 'running'::text, 'failed'::text]));


--
-- Name: matches_by_status; Type: INDEX; Schema: public; Owner: poker
--

CREATE INDEX matches_by_status ON public.matches USING btree (run_id, status);


--
-- Name: matches_one_per_pair; Type: INDEX; Schema: public; Owner: poker
--

CREATE UNIQUE INDEX matches_one_per_pair ON public.matches USING btree (run_id, LEAST(agent1_id, agent2_id), GREATEST(agent1_id, agent2_id));


--
-- Name: half_results half_results_match_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: poker
--

ALTER TABLE ONLY public.half_results
    ADD CONSTRAINT half_results_match_id_fkey FOREIGN KEY (match_id) REFERENCES public.matches(match_id) ON DELETE CASCADE;


--
-- Name: matches matches_agent1_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: poker
--

ALTER TABLE ONLY public.matches
    ADD CONSTRAINT matches_agent1_id_fkey FOREIGN KEY (agent1_id) REFERENCES public.agents(agent_id) ON DELETE RESTRICT;


--
-- Name: matches matches_agent2_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: poker
--

ALTER TABLE ONLY public.matches
    ADD CONSTRAINT matches_agent2_id_fkey FOREIGN KEY (agent2_id) REFERENCES public.agents(agent_id) ON DELETE RESTRICT;


--
-- Name: matches matches_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: poker
--

ALTER TABLE ONLY public.matches
    ADD CONSTRAINT matches_run_id_fkey FOREIGN KEY (run_id) REFERENCES public.tournament_runs(run_id) ON DELETE CASCADE;


--
-- PostgreSQL database dump complete
--

\unrestrict C7KSKBLCAoftgSQJx9DpFh6Ak4joqXo7m5pXFfk7vKQzIxZUGGOnFIRmwQIpUnp


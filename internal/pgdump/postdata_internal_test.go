package pgdump

import "testing"

func TestClassifyDumpStatement(t *testing.T) {
	cases := []struct {
		sql  string
		want dumpStmtClass
	}{
		// Session settings and pg_dump's own calls.
		{`SET statement_timeout = 0`, stmtNeutral},
		{`SET client_encoding = 'UTF8'`, stmtNeutral},
		{`set search_path = public`, stmtNeutral},
		{`RESET ALL`, stmtNeutral},
		{`SET CONSTRAINTS ALL DEFERRED`, stmtBarrier},
		{`SELECT pg_catalog.set_config('search_path', '', false)`, stmtNeutral},
		{`SELECT pg_catalog.setval('public.events_id_seq', 4242, true)`, stmtNeutral},
		{`SELECT setval('public.s', 1, false)`, stmtNeutral},
		{`SELECT pg_catalog.setval('public.s'::regclass, 1)`, stmtNeutral},
		{`SELECT pg_catalog.setval('public.s', (SELECT max(id) FROM public.t))`, stmtBarrier},
		{`SELECT pg_catalog.setval('public.s', 1, true), count(*) FROM public.t`, stmtBarrier},
		{`SELECT count(*) FROM public.t`, stmtBarrier},
		{`SELECT pg_catalog.lo_create('16404')`, stmtBarrier},
		{`GRANT SELECT ON TABLE public.t TO reader`, stmtNeutral},
		{`REVOKE ALL ON SCHEMA public FROM PUBLIC`, stmtNeutral},
		{`ALTER DEFAULT PRIVILEGES FOR ROLE o IN SCHEMA public GRANT SELECT ON TABLES TO r`, stmtNeutral},

		// Data statements.
		{`INSERT INTO public.t VALUES (1, 'a select b', NULL)`, stmtNeutral},
		{`INSERT INTO public.t (id, "select") VALUES (1, 'on conflict do nothing'), (2, E'it\'s (x)')`, stmtNeutral},
		{`INSERT INTO public.t (id, n) OVERRIDING SYSTEM VALUE VALUES (1, '1.5'::numeric(10,2))`, stmtNeutral},
		{`INSERT INTO public.t VALUES (1, $q$ SELECT 1 $q$)`, stmtNeutral},
		{`INSERT INTO public.t VALUES (1, 'x') RETURNING id`, stmtNeutral},
		{`INSERT INTO public.t VALUES (1, 'x') ON CONFLICT (id) DO NOTHING`, stmtBarrier},
		{`INSERT INTO public.t SELECT * FROM public.u`, stmtBarrier},
		{`INSERT INTO public.t VALUES (nextval('public.s'), 'x')`, stmtBarrier},
		{`INSERT INTO public.t VALUES ((SELECT 1), 'x')`, stmtBarrier},
		{`UPDATE public.t SET x = 1`, stmtBarrier},
		{`DELETE FROM public.t`, stmtBarrier},
		{`TRUNCATE public.t`, stmtBarrier},
		{`CALL public.p()`, stmtBarrier},
		{`DO $$ BEGIN PERFORM 1; END $$`, stmtBarrier},
		{`WITH x AS (SELECT 1) INSERT INTO public.t SELECT * FROM x`, stmtBarrier},
		{`BEGIN`, stmtBarrier},

		// Primary keys run immediately.
		{"ALTER TABLE ONLY public.accounts\n    ADD CONSTRAINT accounts_pkey PRIMARY KEY (id)", stmtPrimaryKey},
		{`ALTER TABLE public.t ADD PRIMARY KEY (a, b)`, stmtPrimaryKey},
		{`ALTER TABLE IF EXISTS ONLY "Sch"."T" ADD CONSTRAINT "pk" PRIMARY KEY (id) USING INDEX TABLESPACE fast`, stmtPrimaryKey},
		{`ALTER TABLE ONLY public.t ADD CONSTRAINT t_pkey PRIMARY KEY USING INDEX t_idx`, stmtDeferred},

		// Post-data.
		{"ALTER TABLE ONLY public.accounts\n    ADD CONSTRAINT accounts_email_key UNIQUE (email)", stmtDeferred},
		{`ALTER TABLE ONLY public.e ADD CONSTRAINT e_fk FOREIGN KEY (a) REFERENCES public.a(id)`, stmtDeferred},
		{`ALTER TABLE ONLY public.e ADD CONSTRAINT e_x EXCLUDE USING gist (r WITH &&)`, stmtDeferred},
		{`ALTER TABLE public.e ADD CONSTRAINT e_chk CHECK ((x > 0)) NOT VALID`, stmtDeferred},
		{`ALTER TABLE ONLY public.e ADD CONSTRAINT "primary key" CHECK (true)`, stmtDeferred},
		{`ALTER TABLE public.e CLUSTER ON e_idx`, stmtDeferred},
		{`ALTER TABLE ONLY public.e REPLICA IDENTITY USING INDEX e_idx`, stmtDeferred},
		{`ALTER TABLE public.e DISABLE TRIGGER e_trg`, stmtDeferred},
		{`ALTER TABLE public.e ENABLE ALWAYS TRIGGER e_trg`, stmtDeferred},
		{`ALTER TABLE public.e ENABLE REPLICA TRIGGER e_trg`, stmtDeferred},
		{`ALTER TABLE public.e DISABLE TRIGGER ALL`, stmtDeferred},
		{`ALTER TABLE public.e DISABLE RULE e_rule`, stmtDeferred},
		{`ALTER TABLE public.e ENABLE ROW LEVEL SECURITY`, stmtDeferred},
		{`CREATE INDEX idx_e_a ON public.e USING btree (a)`, stmtDeferred},
		{`CREATE UNIQUE INDEX idx_e_b ON public.e USING btree (lower(b))`, stmtDeferred},
		{`CREATE INDEX idx_e_v ON public.e USING hnsw (v public.vector_cosine_ops)`, stmtDeferred},
		{`ALTER INDEX public.parent_idx ATTACH PARTITION public.child_idx`, stmtDeferred},
		{`ALTER INDEX public.e_idx ALTER COLUMN 2 SET STATISTICS 1000`, stmtDeferred},
		{`CREATE TRIGGER t BEFORE INSERT ON public.e FOR EACH ROW EXECUTE FUNCTION public.f()`, stmtDeferred},
		{`CREATE CONSTRAINT TRIGGER t AFTER INSERT ON public.e FOR EACH ROW EXECUTE FUNCTION public.f()`, stmtDeferred},
		{`CREATE OR REPLACE TRIGGER t AFTER INSERT ON public.e FOR EACH ROW EXECUTE FUNCTION public.f()`, stmtDeferred},
		{`CREATE RULE r AS ON INSERT TO public.e DO INSTEAD NOTHING`, stmtDeferred},
		{`CREATE POLICY p ON public.e USING (true)`, stmtDeferred},
		{`CREATE STATISTICS public.s (dependencies) ON a, b FROM public.e`, stmtDeferred},
		{`ALTER STATISTICS public.s SET STATISTICS 100`, stmtDeferred},
		{`CREATE PUBLICATION pub FOR ALL TABLES`, stmtDeferred},
		{`ALTER PUBLICATION pub ADD TABLE ONLY public.e`, stmtDeferred},
		{`CREATE SUBSCRIPTION sub CONNECTION 'x' PUBLICATION pub WITH (connect = false)`, stmtDeferred},
		{`CREATE EVENT TRIGGER et ON ddl_command_start EXECUTE FUNCTION public.f()`, stmtDeferred},
		{`ALTER EVENT TRIGGER et DISABLE`, stmtDeferred},
		{`REFRESH MATERIALIZED VIEW public.mv`, stmtDeferred},
		{`COMMENT ON INDEX public.idx_e_a IS 'by a'`, stmtDeferred},
		{`COMMENT ON CONSTRAINT e_fk ON public.e IS 'fk'`, stmtDeferred},
		{`COMMENT ON TRIGGER t ON public.e IS 'x'`, stmtDeferred},
		{`COMMENT ON EVENT TRIGGER et IS 'x'`, stmtDeferred},
		{`COMMENT ON POLICY p ON public.e IS 'x'`, stmtDeferred},
		{`SECURITY LABEL FOR selinux ON EVENT TRIGGER et IS 'x'`, stmtDeferred},

		// Pre-data and everything unknown: barriers (a no-op on an empty queue).
		{`CREATE TABLE public.t (id bigint NOT NULL, note text DEFAULT 'CREATE INDEX')`, stmtBarrier},
		{`CREATE MATERIALIZED VIEW public.mv AS SELECT 1 WITH NO DATA`, stmtBarrier},
		{`CREATE OR REPLACE VIEW public.v AS SELECT 1`, stmtBarrier},
		{`ALTER TABLE ONLY public.t ALTER COLUMN id SET DEFAULT nextval('public.s'::regclass)`, stmtBarrier},
		{`ALTER TABLE ONLY public.p ATTACH PARTITION public.c FOR VALUES IN (1)`, stmtBarrier},
		{`ALTER TABLE public.t ADD COLUMN unique_flag boolean`, stmtBarrier},
		{`ALTER TABLE public.t DROP CONSTRAINT t_key`, stmtBarrier},
		{`ALTER TABLE public.t OWNER TO someone`, stmtBarrier},
		{`DROP INDEX public.idx_e_a`, stmtBarrier},
		{`COMMENT ON TABLE public.t IS 'CREATE INDEX'`, stmtBarrier},
		{`COMMENT ON COLUMN public.t.id IS 'x'`, stmtBarrier},
		{`CREATE FUNCTION public.f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN CREATE INDEX x ON y (z); END $$`, stmtBarrier},
	}
	for _, tc := range cases {
		if got := classifyDumpStatement([]byte(tc.sql)); got != tc.want {
			t.Errorf("classifyDumpStatement(%q) = %v, want %v", tc.sql, got, tc.want)
		}
	}
}

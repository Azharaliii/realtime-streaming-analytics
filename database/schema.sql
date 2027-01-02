--
-- PostgreSQL database dump
--

\restrict n4AkMDdc2hcUOKjlZimYNkYmChNrWfiPKyB7cfmeGMa68zSIfPbJzQbkNb0FPHx

-- Dumped from database version 16.16
-- Dumped by pg_dump version 16.16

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
-- Name: sentiment_results; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.sentiment_results (
    id integer,
    text text,
    sentiment character varying(20),
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    post_id character varying(36),
    username text,
    posted_at timestamp with time zone
);


--
-- Name: uq_post_id; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_post_id ON public.sentiment_results USING btree (post_id);


--
-- PostgreSQL database dump complete
--

\unrestrict n4AkMDdc2hcUOKjlZimYNkYmChNrWfiPKyB7cfmeGMa68zSIfPbJzQbkNb0FPHx


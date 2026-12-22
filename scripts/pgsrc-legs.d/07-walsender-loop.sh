#!/usr/bin/env bash
# ci-run-block: integration-pgsrc walsender loop (keepalives, byte bound, TLS policy; blocking)
# WALSENDER LOOP
#
# (5) The walsender loop lazyview owns (S2a-tls, lv-super ruling 2026-12-03: option 4, the loop on
# the crate's PUBLIC primitives over ring-only tokio-rustls). These are the lib tests that pin what
# the owned loop owes the transport's observable contract, named one by one so renaming or dropping
# one is a red step here and not a silent gap: a keepalive that asks for a reply is answered at
# once; flush never moves ahead of the caller's fence; a read dropped mid-message loses nothing
# (the framing state lives on the reader, not in the future); a server close is transient; a
# backlogged consumer still answers keepalives; an oversized message ends the session without
# forwarding it (never resynchronise onto garbage); the queue holds the byte ceiling it states; the
# drain phase takes only whole messages (a read parked on a partial one races no clock, which is
# how an idle session gets reset by wal_sender_timeout); the socket's byte counter moves while a
# message is only half here (the message layer is silent at that moment, which is the state a
# liveness rule has to survive); and the DSN's TLS rules -- verified session
# or refusal, sslrootcert at parse time, and a splitter that loses nothing else. They need no
# server (the server is scripted in-process over a duplex), but they are this row's proof, so they
# run in the job that owns the row's subject, with the same grep gate as the source-code leg.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=pgsrc-walsender-tests
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv lib -- --color never --exact pgsrc::walsender::tests::reply_requested_keepalive_is_answered_at_once pgsrc::walsender::tests::flush_never_moves_ahead_of_the_callers_fence pgsrc::walsender::tests::dropping_a_read_mid_message_loses_nothing pgsrc::walsender::tests::a_server_close_surfaces_as_a_transient_error pgsrc::walsender::tests::backpressure_keeps_answering_keepalives pgsrc::walsender::tests::a_beat_the_queue_cannot_take_is_dropped_and_the_reply_is_still_answered pgsrc::walsender::tests::a_transaction_arrives_as_begin_its_rows_and_commit_in_the_servers_order pgsrc::walsender::tests::an_empty_transaction_is_a_begin_and_a_commit_only pgsrc::walsender::tests::a_heartbeat_arrives_between_two_commits pgsrc::walsender::tests::begin_and_heartbeat_are_charged_and_refunded pgsrc::walsender::tests::a_refund_wakes_the_parked_producer_at_once pgsrc::walsender::tests::a_second_refund_wakes_the_producer_without_a_spin pgsrc::walsender::tests::an_oversized_message_ends_the_session_without_forwarding_it pgsrc::walsender::tests::the_session_ceiling_is_the_stated_one pgsrc::walsender::tests::the_drain_phase_only_takes_whole_messages pgsrc::walsender::tests::bytes_move_while_a_message_is_half_here pgsrc::walsender::tests::the_two_positions_the_slot_gauges_are_measured_from pgsrc::transport::tests::a_dsn_that_asks_for_tls_gets_a_verified_session_or_a_refusal pgsrc::transport::tests::sslrootcert_becomes_the_trust_anchors_at_dsn_parse tls::tests::split_tls_params_leaves_everything_else_as_it_was "
PGSRC_LEGS=(
  "lib pgsrc::walsender::tests:: base pgsrc"
)

#!/usr/bin/env bash
# ci-run-block: integration-pgsrc postgres source code (parse profile + pg_catalog + source floor + slot + preflight + readiness + items + arms + fence)
# POSTGRES SOURCE CODE
#
# (1) The PG-as-source code landed so far (phase 1 + S2c + S2e + S2g + H1 + H2): the parse profile
# (S4b), the pg_catalog row mapping (#210), the source floor (16 refused with the owner's text, 17
# accepted), the slot lifecycle's rules that are pure code (S2c: the name from LAZYVIEW_INSTANCE_ID,
# the LSN text a Cursor holds, the flush point a keepalive may carry, and the statement lazyview
# sends to make a slot failover-ready), the connect preflight's refusals as words (S2e: the identity
# gate with the ALTER it prints, the two server gates with the restart they cost, the publication
# gate with the CREATE/ALTER a DBA pastes, the two flags the probes are the only home of, and the
# shape of the five statements themselves -- each a read, each naming every catalog object as
# pg_catalog's, and the covered-table probe resolving WHICH relation a published row describes by
# namespace and name together, not by name alone), the H2 readiness rules that need no server (the
# degraded line for a slot without the flag, what ready demands of the recipe in docs, the
# major-gated column list that keeps a 14-16 check alive, the Aurora invalidation as unsupported,
# the byte-stable verdict line, and the statement set this module may put on the wire -- reads
# only), and S2g's item mapping (pgsrc::stream::tests::): the events that become items, what each
# carries, the row's bytes handed over unmoved, and what is refused instead of passed on -- the
# contract the live "items + descriptions + ack" leg exercises on a real slot. And the engine's
# PostgreSQL arms (engine::stream::tests::), which S2g's part 3 adds: a change is still refused,
# because nothing hands a decoded image to the core's feeds until PR S2j's feed (the refusal names
# S2h's decode, S2j's feed and the S5d-2 config gate), the items that carry no change are accepted,
# the drain queue charges a row like a binlog row and drops a beat, and the config's postgres://
# refusal is pinned next to the arm it keeps unreachable (lv-super's ruling of 2026-12-10: the arm
# exists, compiles, is tested through the enum, and provably cannot be reached in production until
# S5d-2 lifts the refusal).
# wal_level is the one refusal proven here and not live: no CI source server can run anything but
# wal_level=logical without a restart the harness must never take (the "connect preflight" leg and
# the PR body say which, and the live leg asserts what its own server answers).
# The same leg names the H1 cursor grammar that needs no server (the numeric LSN order behind the
# Cursor, the text round trip, the carried cluster identity, the refusal of the generic resume path)
# and the copy set's two drift pins: the one that keeps its LSN grammar and the slot module's
# parser one grammar, and the one that keeps the flavor's eleven capability answers and the
# preflight's probed copy (preflight::pg_caps, which is what catalog.rs builds a Column from) one
# answer -- S2e (#668) landed that probed copy in the host, and the copy set may not read the host
# (D5), so only a test holds the two together.
# Version-independent unit tests, run once (on the pg17 pin, the floor's own major; the DSN the
# step carried is kept: the row proves what the code does with one).
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=pg-source-tests
PGSRC_SERVER=pg17
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv lib -- --color never --exact dialect::postgres::tests::parse_profile_is_the_postgresql_one dialect::postgres::tests::pg_only_constructs_are_refused pgsrc::tests::pg_catalog_rows_build_a_table_info pgsrc::tests::pg_type_inverse_matches_the_target_map pgsrc::tests::keys_need_whole_not_null_columns pgsrc::tests::foreign_keys_keep_only_the_cascading_actions pgsrc::tests::views_are_refused_naming_replica_identity pgsrc::transport::tests::the_source_floor_refuses_16_and_accepts_17 pgsrc::transport::tests::the_version_answer_must_be_one_number pgsrc::transport::tests::the_slot_is_created_failover_ready_and_exports_no_snapshot pgsrc::slot::tests::slot_name_from_instance pgsrc::slot::tests::lsn_text_round_trip pgsrc::slot::tests::keepalive_flush_never_aheads_the_fence pgsrc::slot::tests::a_slot_without_failover_is_fixed_by_altering_the_slot pgsrc::slot::tests::a_lost_slot_is_a_stop_that_names_its_position pgsrc::slot::tests::the_slot_statements_write_nothing_through_the_view pgsrc::slot::tests::max_slot_wal_keep_size_is_read_in_whichever_shape_the_server_prints_it pgsrc::slot::tests::the_keep_size_warning_fires_once_per_crossing_of_the_bound pgsrc::slot::tests::the_copy_set_and_the_slot_agree_on_one_lsn pgsrc::preflight::tests::preflight_refuses_a_table_without_full_identity pgsrc::preflight::tests::preflight_needs_logical_wal pgsrc::preflight::tests::truncate_logged_answers_the_statement_and_the_publication_is_the_gate pgsrc::preflight::tests::caps_are_set_once_at_connect pgsrc::preflight::tests::the_copy_set_and_the_preflight_agree_on_one_caps pgsrc::preflight::tests::probes_name_the_catalog_and_read_only pgsrc::preflight::tests::no_probe_row_read_can_panic pgsrc::preflight::tests::a_null_answer_is_a_finding_and_never_a_panic pgsrc::tests::the_loader_reads_every_row_without_panicking pgsrc::tests::the_loader_refuses_the_shape_its_relkind_read_found pgsrc::tests::a_key_part_without_its_position_is_refused_and_a_nameless_one_is_keyed_out pgsrc::tests::a_pgsrc_row_is_never_read_with_get pgsrc::build::tests::a_chunk_of_zero_rows_is_refused_where_it_is_made pgsrc::ha::tests::verdict_degraded_when_not_failover pgsrc::ha::tests::verdict_ready_needs_synced_and_gucs pgsrc::ha::tests::pre_17_asks_no_17_columns pgsrc::ha::tests::aurora_invalidated_is_unsupported pgsrc::ha::tests::verdict_line_is_stable_text pgsrc::ha::tests::readiness_writes_nothing pgsrc::ha::tests::the_printed_create_publication_quotes_its_name pgsrc::stream::tests::a_transaction_arrives_as_its_begin_its_rows_and_its_commit_in_the_servers_order pgsrc::stream::tests::a_commit_that_arrived_without_its_begin_is_refused_rather_than_rendering_a_cursor pgsrc::stream::tests::a_row_hands_over_the_records_own_bytes_without_copying_or_parsing_them pgsrc::stream::tests::a_record_shorter_than_its_tag_and_relation_oid_is_refused pgsrc::stream::tests::a_beat_a_truncate_and_a_said_message_are_items_that_change_no_row pgsrc::stream::tests::a_relation_message_is_the_readers_business_and_never_an_item pgsrc::stream::tests::the_slot_lag_is_the_servers_position_minus_what_this_instance_acked pgsrc::stream::tests::a_beat_moves_an_idle_stream_by_a_whole_segment_and_an_open_transaction_not_at_all pgsrc::stream::tests::a_beat_that_moves_nothing_allocates_nothing pgsrc::stream::tests::a_commit_copies_its_position_into_the_buffer_the_reader_has pgsrc::stream::tests::a_full_batch_of_invisible_commits_waits_and_is_reported_once pgsrc::fence::tests::transaction_ids_precede_by_the_modular_rule pgsrc::fence::tests::the_batch_holds_only_what_was_never_proven pgsrc::fence::tests::a_full_batch_has_room_again_once_it_is_proven pgsrc::fence::tests::a_snapshot_sees_what_is_over_also_past_the_first_epoch pgsrc::fence::tests::one_snapshot_answers_for_the_whole_batch pgsrc::fence::tests::a_running_transaction_of_a_later_epoch_is_not_yet pgsrc::fence::tests::a_failed_snapshot_read_is_unknown_and_says_why pgsrc::fence::tests::a_batch_that_owes_nothing_asks_nothing pgsrc::fence::tests::a_session_that_cannot_be_reached_is_unknown_not_a_dead_stream pgsrc::fence::tests::the_delay_flag_never_delays_the_postgresql_arm source::postgres::cursor::tests::lsn_ordering_is_numeric source::postgres::cursor::tests::identity_survives_a_timeline_change source::postgres::cursor::tests::cursor_text_round_trip source::postgres::cursor::tests::flavor_mismatch_never_orders_equal source::postgres::cursor::tests::can_resume_postgres_bails engine::stream::tests::a_truncate_that_reached_the_classifier_names_the_arm_that_owns_it engine::stream::tests::an_unreadable_postgresql_row_is_latched_by_the_catalog_shape engine::stream::tests::a_row_of_a_relation_the_transaction_resolved_allocates_nothing engine::stream::tests::the_drained_queue_charges_a_postgresql_row_and_drops_its_beat engine::stream::tests::the_postgresql_stream_is_refused_before_it_reaches_the_engine "
PGSRC_LEGS=(
  "lib dialect::postgres::tests:: base pgsrc"
  "lib pgsrc::tests:: base pgsrc"
  "lib pgsrc::transport::tests::the_source_floor_refuses_16_and_accepts_17 base pgsrc"
  "lib pgsrc::transport::tests::the_version_answer_must_be_one_number base pgsrc"
  "lib pgsrc::transport::tests::the_slot_is_created_failover_ready_and_exports_no_snapshot base pgsrc"
  "lib source::postgres::cursor::tests:: base pgsrc"
  "lib pgsrc::fence::tests:: base pgsrc"
  "lib pgsrc::slot::tests:: base pgsrc"
  "lib pgsrc::ha::tests:: base pgsrc"
  "lib pgsrc::preflight::tests:: base pgsrc"
  "lib pgsrc::build::tests:: base pgsrc"
)

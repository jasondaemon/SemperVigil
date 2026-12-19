from __future__ import annotations

import logging
import json

from .utils import utc_now_iso


def migrate_event_attention(conn) -> None:
    from . import event_attention

    if not event_attention.enabled():
        return

    version = "pg_event_attention_001"
    conn.execute("LOCK TABLE schema_migrations IN SHARE ROW EXCLUSIVE MODE")
    if not conn.execute("SELECT 1 FROM schema_migrations WHERE version=%s", (version,)).fetchone():
        conn.execute(event_attention.SCHEMA)
        conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES (%s,%s)",
                     (version, utc_now_iso()))


def _has_column(conn, table: str, column: str) -> bool:
    row = conn.execute(
        """
        SELECT 1
        FROM information_schema.columns
        WHERE table_name = %s AND column_name = %s
        """,
        (table, column),
    ).fetchone()
    return row is not None


def _table_exists(conn, table: str) -> bool:
    row = conn.execute(
        """
        SELECT 1
        FROM information_schema.tables
        WHERE table_name = %s
        """,
        (table,),
    ).fetchone()
    return row is not None


def _events_visibility_ready(conn) -> bool:
    return _has_column(conn, "events", "candidate") and _has_column(conn, "events", "evidence")


def _enrich_checked_markers_ready(conn) -> bool:
    return (
        _has_column(conn, "articles", "article_products_checked_at")
        and _has_column(conn, "articles", "article_events_checked_at")
        and _has_column(conn, "articles", "article_threat_actors_checked_at")
        and _has_column(conn, "cves", "cve_products_checked_at")
        and _has_column(conn, "cves", "cve_threat_actors_checked_at")
    )


def apply_migrations_pg(conn) -> None:
    logger = logging.getLogger("sempervigil.migrations")
    conn.execute("BEGIN")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS schema_migrations (
            version TEXT PRIMARY KEY,
            applied_at TEXT NOT NULL
        )
        """
    )
    applied = {
        row[0]
        for row in conn.execute("SELECT version FROM schema_migrations").fetchall()
    }
    if "pg_bootstrap_001" in applied:
        if "pg_events_005" in applied and not _events_visibility_ready(conn):
            _migrate_events_visibility(conn)
            logger.info("migration_reapplied version=pg_events_005")
        if "pg_enrich_checked_markers_031" in applied and not _enrich_checked_markers_ready(conn):
            _migrate_enrich_checked_markers(conn)
            logger.info("migration_reapplied version=pg_enrich_checked_markers_031")

        if "pg_events_002" not in applied:
            _migrate_events_v2(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_events_002", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_events_002")
            applied.add("pg_events_002")
        if "pg_events_003" not in applied:
            _migrate_events_articles(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_events_003", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_events_003")
            applied.add("pg_events_003")
        if "pg_events_004" not in applied:
            _migrate_events_manual(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_events_004", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_events_004")
            applied.add("pg_events_004")
        if "pg_events_005" not in applied:
            _migrate_events_visibility(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_events_005", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_events_005")
            applied.add("pg_events_005")
        if "pg_event_enrich_006" not in applied:
            _migrate_event_web_sources(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_event_enrich_006", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_event_enrich_006")
            applied.add("pg_event_enrich_006")
        if "pg_article_products_007" not in applied:
            _migrate_article_products(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_article_products_007", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_article_products_007")
            applied.add("pg_article_products_007")
        if "pg_threat_actors_008" not in applied:
            _migrate_threat_actors(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_threat_actors_008", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_threat_actors_008")
            applied.add("pg_threat_actors_008")
        if "pg_articles_002_context_pack" not in applied:
            _migrate_articles_context_pack(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_articles_002_context_pack", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_articles_002_context_pack")
            applied.add("pg_articles_002_context_pack")
        if "pg_cve_prompt_009" not in applied:
            _migrate_cve_enrich_prompt(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_cve_prompt_009", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_cve_prompt_009")
            applied.add("pg_cve_prompt_009")
        if "pg_cve_prompt_017" not in applied:
            _migrate_cve_enrich_prompt_v2(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_cve_prompt_017", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_cve_prompt_017")
            applied.add("pg_cve_prompt_017")
        if "pg_vendor_product_tag_cleanup_010" not in applied:
            _migrate_vendor_product_tag_cleanup(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_vendor_product_tag_cleanup_010", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_vendor_product_tag_cleanup_010")
            applied.add("pg_vendor_product_tag_cleanup_010")
        if "pg_llm_vendor_product_prompts_011" not in applied:
            _migrate_llm_vendor_product_prompts(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_llm_vendor_product_prompts_011", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_llm_vendor_product_prompts_011")
            applied.add("pg_llm_vendor_product_prompts_011")
        if "pg_article_prompt_022" not in applied:
            _migrate_article_enrich_prompt(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_article_prompt_022", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_article_prompt_022")
            applied.add("pg_article_prompt_022")
        if "pg_llm_event_classify_012" not in applied:
            _migrate_llm_event_classify_prompts(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_llm_event_classify_012", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_llm_event_classify_012")
            applied.add("pg_llm_event_classify_012")
        if "pg_source_overrides_013" not in applied:
            _migrate_source_overrides(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_source_overrides_013", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_source_overrides_013")
            applied.add("pg_source_overrides_013")
        if "pg_daily_briefs_014" not in applied:
            _migrate_daily_briefs(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_daily_briefs_014", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_daily_briefs_014")
            applied.add("pg_daily_briefs_014")
        if "pg_daily_brief_prompts_015" not in applied:
            _migrate_daily_brief_prompt_updates(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_daily_brief_prompts_015", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_daily_brief_prompts_015")
            applied.add("pg_daily_brief_prompts_015")
        if "pg_daily_brief_prompts_016" not in applied:
            _migrate_daily_brief_prompt_updates_v3(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_daily_brief_prompts_016", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_daily_brief_prompts_016")
            applied.add("pg_daily_brief_prompts_016")
        if "pg_daily_brief_prompts_017" not in applied:
            _migrate_daily_brief_prompt_updates_v4(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_daily_brief_prompts_017", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_daily_brief_prompts_017")
            applied.add("pg_daily_brief_prompts_017")
        if "pg_daily_brief_prompts_018" not in applied:
            _migrate_daily_brief_prompt_updates_v5(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_daily_brief_prompts_018", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_daily_brief_prompts_018")
            applied.add("pg_daily_brief_prompts_018")
        if "pg_daily_brief_prompts_019" not in applied:
            _migrate_daily_brief_prompt_updates_v6(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_daily_brief_prompts_019", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_daily_brief_prompts_019")
            applied.add("pg_daily_brief_prompts_019")
        if "pg_daily_brief_prompts_020" not in applied:
            _migrate_daily_brief_prompt_updates_v7(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_daily_brief_prompts_020", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_daily_brief_prompts_020")
            applied.add("pg_daily_brief_prompts_020")
        if "pg_daily_brief_cluster_openai_021" not in applied:
            _migrate_daily_brief_cluster_use_openai(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_daily_brief_cluster_openai_021", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_daily_brief_cluster_openai_021")
            applied.add("pg_daily_brief_cluster_openai_021")
        if "pg_daily_brief_nist_openai_022" not in applied:
            _migrate_daily_brief_nist_use_openai(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_daily_brief_nist_openai_022", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_daily_brief_nist_openai_022")
            applied.add("pg_daily_brief_nist_openai_022")
        if "pg_article_context_pack_prompt_023" not in applied:
            _migrate_article_context_pack_prompt_v1(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_article_context_pack_prompt_023", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_article_context_pack_prompt_023")
            applied.add("pg_article_context_pack_prompt_023")
        if "pg_daily_brief_prompts_024" not in applied:
            _migrate_daily_brief_overall_prompt_updates_v8(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_daily_brief_prompts_024", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_daily_brief_prompts_024")
            applied.add("pg_daily_brief_prompts_024")
        if "pg_daily_brief_prompts_025" not in applied:
            _migrate_daily_brief_overall_prompt_updates_v9(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_daily_brief_prompts_025", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_daily_brief_prompts_025")
            applied.add("pg_daily_brief_prompts_025")
        if "pg_daily_brief_prompts_026" not in applied:
            _migrate_daily_brief_overall_prompt_updates_v10(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_daily_brief_prompts_026", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_daily_brief_prompts_026")
            applied.add("pg_daily_brief_prompts_026")
        if "pg_daily_brief_overall_input_027" not in applied:
            _migrate_daily_brief_overall_input_limits_v1(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_daily_brief_overall_input_027", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_daily_brief_overall_input_027")
            applied.add("pg_daily_brief_overall_input_027")
        if "pg_jobs_priority_028" not in applied:
            _migrate_jobs_priority(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_jobs_priority_028", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_jobs_priority_028")
            applied.add("pg_jobs_priority_028")
        if "pg_cve_kev_029" not in applied:
            _migrate_cve_kev(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_cve_kev_029", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_cve_kev_029")
            applied.add("pg_cve_kev_029")
        if "pg_cve_epss_032" not in applied:
            _migrate_cve_epss(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_cve_epss_032", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_cve_epss_032")
            applied.add("pg_cve_epss_032")
        if "pg_jobs_indexes_030" not in applied:
            _migrate_jobs_indexes(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_jobs_indexes_030", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_jobs_indexes_030")
            applied.add("pg_jobs_indexes_030")
        if "pg_enrich_checked_markers_031" not in applied:
            _migrate_enrich_checked_markers(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_enrich_checked_markers_031", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_enrich_checked_markers_031")
            applied.add("pg_enrich_checked_markers_031")
        if "pg_events_lifecycle_032" not in applied:
            _migrate_events_lifecycle(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_events_lifecycle_032", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_events_lifecycle_032")
            applied.add("pg_events_lifecycle_032")
        if "pg_llm_event_classify_033" not in applied:
            _migrate_llm_event_classify_prompts_v2(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_llm_event_classify_033", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_llm_event_classify_033")
            applied.add("pg_llm_event_classify_033")
        if "pg_events_publish_034" not in applied:
            _migrate_events_publish_fields(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_events_publish_034", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_events_publish_034")
            applied.add("pg_events_publish_034")
        if "pg_jobs_stage_035" not in applied:
            _migrate_jobs_stage_fields(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_jobs_stage_035", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_jobs_stage_035")
            applied.add("pg_jobs_stage_035")
        if "pg_sources_schedule_state_036" not in applied:
            _migrate_sources_schedule_state(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_sources_schedule_state_036", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_sources_schedule_state_036")
            applied.add("pg_sources_schedule_state_036")
        if "pg_article_product_prompt_schema_037" not in applied:
            _migrate_article_product_prompt_schema_alignment(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_article_product_prompt_schema_037", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_article_product_prompt_schema_037")
            applied.add("pg_article_product_prompt_schema_037")
        if "pg_article_product_prompt_user_schema_038" not in applied:
            _migrate_article_product_user_prompt_schema_alignment(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_article_product_prompt_user_schema_038", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_article_product_prompt_user_schema_038")
            applied.add("pg_article_product_prompt_user_schema_038")
        if "pg_article_evidence_revisions_039" not in applied:
            _migrate_article_evidence_revisions(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_article_evidence_revisions_039", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_article_evidence_revisions_039")
            applied.add("pg_article_evidence_revisions_039")
        if "pg_incident_candidates_040" not in applied:
            _migrate_incident_candidates(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_incident_candidates_040", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_incident_candidates_040")
            applied.add("pg_incident_candidates_040")
        if "pg_event_ledger_revisions_041" not in applied:
            _migrate_event_ledger_revisions(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_event_ledger_revisions_041", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_event_ledger_revisions_041")
            applied.add("pg_event_ledger_revisions_041")
        if "pg_event_ledger_compositions_042" not in applied:
            _migrate_event_ledger_compositions(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_event_ledger_compositions_042", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_event_ledger_compositions_042")
            applied.add("pg_event_ledger_compositions_042")
        if "pg_event_composition_openai_043" not in applied:
            _migrate_event_composition_openai_model(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_event_composition_openai_043", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_event_composition_openai_043")
            applied.add("pg_event_composition_openai_043")
        if "pg_event_research_cache_044" not in applied:
            _migrate_event_research_cache(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_event_research_cache_044", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_event_research_cache_044")
            applied.add("pg_event_research_cache_044")
        if "pg_legacy_event_retirement_045" not in applied:
            _migrate_legacy_event_retirement(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_legacy_event_retirement_045", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_legacy_event_retirement_045")
            applied.add("pg_legacy_event_retirement_045")
        if "pg_event_reassessment_046" not in applied:
            _migrate_event_reassessment(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_event_reassessment_046", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_event_reassessment_046")
            applied.add("pg_event_reassessment_046")
        if "pg_incident_candidate_fact_selection_047" not in applied:
            _migrate_incident_candidate_fact_selection(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_incident_candidate_fact_selection_047", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_incident_candidate_fact_selection_047")
            applied.add("pg_incident_candidate_fact_selection_047")
        if "pg_event_scoped_incident_candidates_048" not in applied:
            _migrate_event_scoped_incident_candidates(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_event_scoped_incident_candidates_048", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_event_scoped_incident_candidates_048")
            applied.add("pg_event_scoped_incident_candidates_048")
        if "pg_event_reassessment_source_outcomes_049" not in applied:
            _migrate_event_reassessment_source_outcomes(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_event_reassessment_source_outcomes_049", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_event_reassessment_source_outcomes_049")
            applied.add("pg_event_reassessment_source_outcomes_049")
        if "pg_event_composition_repair_requeue_050" not in applied:
            _migrate_event_composition_repair_requeue(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_event_composition_repair_requeue_050", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_event_composition_repair_requeue_050")
            applied.add("pg_event_composition_repair_requeue_050")
        if "pg_event_stale_ledger_requeue_051" not in applied:
            _migrate_event_stale_ledger_requeue(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_event_stale_ledger_requeue_051", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_event_stale_ledger_requeue_051")
            applied.add("pg_event_stale_ledger_requeue_051")
        if "pg_event_fact_curation_requeue_052" not in applied:
            _migrate_event_fact_curation_requeue(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_event_fact_curation_requeue_052", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_event_fact_curation_requeue_052")
            applied.add("pg_event_fact_curation_requeue_052")
        if "pg_event_fact_curation_passage_requeue_053" not in applied:
            _migrate_event_fact_curation_passage_requeue(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_event_fact_curation_passage_requeue_053", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_event_fact_curation_passage_requeue_053")
            applied.add("pg_event_fact_curation_passage_requeue_053")
        if "pg_event_composition_audit_completion_requeue_054" not in applied:
            _migrate_event_composition_audit_completion_requeue(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_event_composition_audit_completion_requeue_054", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_event_composition_audit_completion_requeue_054")
            applied.add("pg_event_composition_audit_completion_requeue_054")
        if "pg_event_fact_semantic_sections_055" not in applied:
            _migrate_event_fact_semantic_sections(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_event_fact_semantic_sections_055", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_event_fact_semantic_sections_055")
            applied.add("pg_event_fact_semantic_sections_055")
        if "pg_event_repair_openai_model_056" not in applied:
            _migrate_event_repair_openai_model(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_event_repair_openai_model_056", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_event_repair_openai_model_056")
            applied.add("pg_event_repair_openai_model_056")
        if "pg_llm_event_classify_regulatory_057" not in applied:
            _migrate_llm_event_classify_prompts_v3(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_llm_event_classify_regulatory_057", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_llm_event_classify_regulatory_057")
            applied.add("pg_llm_event_classify_regulatory_057")
        if "pg_llm_event_classify_non_event_shape_058" not in applied:
            _migrate_llm_event_classify_prompts_v3(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                ("pg_llm_event_classify_non_event_shape_058", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_llm_event_classify_non_event_shape_058")
            applied.add("pg_llm_event_classify_non_event_shape_058")
        if "pg_cve_kev_lookup_059" not in applied:
            _migrate_cve_kev_lookup_index(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_cve_kev_lookup_059", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_cve_kev_lookup_059")
            applied.add("pg_cve_kev_lookup_059")
        if "pg_dashboard_job_counters_060" not in applied:
            _migrate_dashboard_job_counters(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_dashboard_job_counters_060", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_dashboard_job_counters_060")
            applied.add("pg_dashboard_job_counters_060")
        if "pg_source_run_lookup_061" not in applied:
            _migrate_source_run_lookup_index(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_source_run_lookup_061", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_source_run_lookup_061")
        if "pg_event_web_validator_profile_062" not in applied:
            if _migrate_event_web_validator_profile(conn):
                conn.execute(
                    "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                    ("pg_event_web_validator_profile_062", utc_now_iso()),
                )
                conn.commit()
                logger.info("migration_applied version=pg_event_web_validator_profile_062")
        if "pg_event_composition_audit_budget_requeue_063" not in applied:
            _migrate_event_composition_audit_budget_requeue(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_event_composition_audit_budget_requeue_063", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_event_composition_audit_budget_requeue_063")
        if "pg_event_composition_interrupted_requeue_064" not in applied:
            _migrate_event_composition_interrupted_requeue(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_event_composition_interrupted_requeue_064", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_event_composition_interrupted_requeue_064")
        if "pg_event_composition_final_recovery_065" not in applied:
            _migrate_event_composition_final_recovery(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_event_composition_final_recovery_065", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_event_composition_final_recovery_065")
        if "pg_event_composition_zero_output_recovery_066" not in applied:
            _migrate_event_composition_zero_output_recovery(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_event_composition_zero_output_recovery_066", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_event_composition_zero_output_recovery_066")
        if "pg_event_composition_fallback_overview_recovery_067" not in applied:
            _migrate_event_composition_fallback_overview_recovery(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_event_composition_fallback_overview_recovery_067", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_event_composition_fallback_overview_recovery_067")
        if "pg_event_composition_derivative_identity_recovery_068" not in applied:
            _migrate_event_composition_derivative_identity_recovery(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
                ("pg_event_composition_derivative_identity_recovery_068", utc_now_iso()),
            )
            conn.commit()
            logger.info("migration_applied version=pg_event_composition_derivative_identity_recovery_068")
        else:
            conn.commit()
        if "pg_event_source_reports_069" not in applied:
            from .event_source_reports import SCHEMA as report_schema
            conn.execute(report_schema)
            conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES(%s,%s)",
                         ("pg_event_source_reports_069", utc_now_iso()))
            conn.commit()
        if "pg_event_source_report_recovery_070" not in applied:
            from .event_source_reports import SCHEMA as report_schema
            conn.execute(report_schema)
            conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES(%s,%s)",
                         ("pg_event_source_report_recovery_070",utc_now_iso()))
            conn.commit()
        if "pg_event_source_report_allowance_071" not in applied:
            from .event_source_reports import SCHEMA as report_schema
            conn.execute(report_schema)
            conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES(%s,%s)",
                         ("pg_event_source_report_allowance_071",utc_now_iso()))
            conn.commit()
        # Independent release branches both used 072; retain their shipped IDs.
        if "pg_event_report_v2_admission_integrity_072" not in applied:
            from .event_report_v2_integrity import SCHEMA as admission_schema
            conn.execute(admission_schema)
            conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES(%s,%s)",
                         ("pg_event_report_v2_admission_integrity_072",utc_now_iso()))
            conn.commit()
        if "pg_openai_budget_072" not in applied:
            from .openai_budget import SCHEMA as budget_schema
            conn.execute(budget_schema)
            conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES(%s,%s)",
                         ("pg_openai_budget_072", utc_now_iso()))
            conn.commit()
        if "pg_article_hosted_073" not in applied:
            from .article_hosted_jobs import SCHEMA as hosted_schema
            conn.execute(hosted_schema)
            conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES(%s,%s)",
                         ("pg_article_hosted_073", utc_now_iso()))
            conn.commit()
        if "pg_inference_config_074" not in applied:
            _migrate_inference_config(conn)
            conn.commit()
        if "pg_inference_provenance_076" not in applied:
            _migrate_inference_provenance(conn)
            conn.commit()
        if "pg_inference_evaluation_output_077" not in applied:
            _migrate_inference_evaluation_output(conn)
            conn.commit()
        if "pg_admin_oidc_state_078" not in applied:
            _migrate_admin_oidc_state(conn)
            conn.commit()
        if "pg_openai_call_usage_079" not in applied:
            conn.execute("ALTER TABLE openai_budget_calls ADD COLUMN IF NOT EXISTS usage_metrics JSONB")
            conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES(%s,%s) ON CONFLICT DO NOTHING",
                         ("pg_openai_call_usage_079", utc_now_iso()))
            conn.commit()
        if "pg_illustration_assets_080" not in applied:
            from .illustration_assets import SCHEMA

            for statement in SCHEMA:
                conn.execute(statement)
            conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES(%s,%s) ON CONFLICT DO NOTHING",
                         ("pg_illustration_assets_080", utc_now_iso()))
            conn.commit()
        if "pg_research_arxiv_081" not in applied:
            from .research_arxiv_store import SCHEMA as research_schema

            conn.execute(research_schema)
            conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES(%s,%s) ON CONFLICT DO NOTHING",
                         ("pg_research_arxiv_081", utc_now_iso()))
            conn.commit()
        if "pg_research_editorial_082" not in applied:
            from .research_editorial import SCHEMA as research_editorial_schema

            conn.execute(research_editorial_schema)
            conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES(%s,%s) ON CONFLICT DO NOTHING",
                         ("pg_research_editorial_082", utc_now_iso()))
            conn.commit()
        if "pg_podcast_001" not in applied:
            from .podcast import SCHEMA as podcast_schema

            conn.execute(podcast_schema)
            conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES(%s,%s) ON CONFLICT DO NOTHING",
                         ("pg_podcast_001", utc_now_iso()))
            conn.commit()
        if "pg_podcast_002" not in applied:
            from .podcast_release import SCHEMA as podcast_release_schema

            conn.execute(podcast_release_schema)
            conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES(%s,%s) ON CONFLICT DO NOTHING",
                         ("pg_podcast_002", utc_now_iso()))
            conn.commit()
        if "pg_podcast_003" not in applied:
            from .podcast_release import SCHEMA as podcast_production_schema

            conn.execute(podcast_production_schema)
            conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES(%s,%s) ON CONFLICT DO NOTHING",
                         ("pg_podcast_003", utc_now_iso()))
            conn.commit()
        if "pg_podcast_004" not in applied:
            from .podcast_release import CORRECTION_RECOVERY_SCHEMA

            conn.execute("LOCK TABLE schema_migrations IN SHARE ROW EXCLUSIVE MODE")
            version = "pg_podcast_004"
            if not conn.execute("SELECT 1 FROM schema_migrations WHERE version=%s", (version,)).fetchone():
                conn.execute(CORRECTION_RECOVERY_SCHEMA)
                conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES(%s,%s)",
                             (version, utc_now_iso()))
            conn.commit()
        if "pg_breach_intake_083" not in applied:
            from .breach_store import SCHEMA, seed_sources

            version = "pg_breach_intake_083"
            conn.execute("LOCK TABLE schema_migrations IN SHARE ROW EXCLUSIVE MODE")
            if not conn.execute("SELECT 1 FROM schema_migrations WHERE version=%s", (version,)).fetchone():
                conn.execute(SCHEMA)
                seed_sources(conn)
                conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES(%s,%s)",
                             (version, utc_now_iso()))
            conn.commit()
        if "pg_event_attention_001" not in applied:
            migrate_event_attention(conn)
            conn.commit()
        if "pg_event_followup_001" not in applied:
            from . import event_followup

            if event_followup.enabled():
                migrate_event_attention(conn)
                conn.execute("LOCK TABLE schema_migrations IN SHARE ROW EXCLUSIVE MODE")
                if not conn.execute("SELECT 1 FROM schema_migrations WHERE version=%s",
                                    ("pg_event_followup_001",)).fetchone():
                    conn.execute(event_followup.SCHEMA)
                    conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES (%s,%s)",
                                 ("pg_event_followup_001", utc_now_iso()))
                conn.commit()
        if "pg_event_followup_editorial_001" not in applied:
            from . import event_followup_editorial

            if event_followup_editorial.enabled():
                conn.execute("LOCK TABLE schema_migrations IN SHARE ROW EXCLUSIVE MODE")
                if not conn.execute("SELECT 1 FROM schema_migrations WHERE version=%s",
                                    ("pg_event_followup_editorial_001",)).fetchone():
                    conn.execute(event_followup_editorial.SCHEMA)
                    conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES (%s,%s)",
                                 ("pg_event_followup_editorial_001", utc_now_iso()))
                conn.commit()
        return
    _bootstrap_schema(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_bootstrap_001", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_bootstrap_001")

    conn.execute("BEGIN")
    _migrate_events_v2(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_events_002", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_events_002")

    conn.execute("BEGIN")
    _migrate_events_articles(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_events_003", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_events_003")

    conn.execute("BEGIN")
    _migrate_events_manual(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_events_004", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_events_004")

    conn.execute("BEGIN")
    _migrate_events_visibility(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_events_005", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_events_005")

    conn.execute("BEGIN")
    _migrate_event_web_sources(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_event_enrich_006", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_event_enrich_006")

    conn.execute("BEGIN")
    _migrate_article_products(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_article_products_007", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_article_products_007")

    conn.execute("BEGIN")
    _migrate_threat_actors(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_threat_actors_008", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_threat_actors_008")

    _migrate_cve_enrich_prompt(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_cve_prompt_009", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_cve_prompt_009")

    _migrate_cve_enrich_prompt_v2(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_cve_prompt_017", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_cve_prompt_017")

    _migrate_vendor_product_tag_cleanup(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_vendor_product_tag_cleanup_010", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_vendor_product_tag_cleanup_010")

    _migrate_llm_vendor_product_prompts(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_llm_vendor_product_prompts_011", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_llm_vendor_product_prompts_011")

    _migrate_article_enrich_prompt(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_article_prompt_022", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_article_prompt_022")

    _migrate_llm_event_classify_prompts(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_llm_event_classify_012", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_llm_event_classify_012")

    _migrate_llm_event_classify_prompts_v2(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_llm_event_classify_033", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_llm_event_classify_033")

    _migrate_llm_event_classify_prompts_v3(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_llm_event_classify_regulatory_057", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_llm_event_classify_regulatory_057")

    _migrate_llm_event_classify_prompts_v3(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_llm_event_classify_non_event_shape_058", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_llm_event_classify_non_event_shape_058")

    _migrate_cve_kev_lookup_index(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_cve_kev_lookup_059", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_cve_kev_lookup_059")

    _migrate_dashboard_job_counters(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_dashboard_job_counters_060", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_dashboard_job_counters_060")

    _migrate_source_run_lookup_index(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_source_run_lookup_061", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_source_run_lookup_061")

    if _migrate_event_web_validator_profile(conn):
        conn.execute(
            "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
            ("pg_event_web_validator_profile_062", utc_now_iso()),
        )
        conn.commit()
        logger.info("migration_applied version=pg_event_web_validator_profile_062")

    _migrate_source_overrides(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_source_overrides_013", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_source_overrides_013")

    _migrate_daily_briefs(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_daily_briefs_014", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_daily_briefs_014")

    conn.execute("BEGIN")
    _migrate_daily_brief_prompt_updates(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_daily_brief_prompts_015", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_daily_brief_prompts_015")

    conn.execute("BEGIN")
    _migrate_daily_brief_prompt_updates_v3(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_daily_brief_prompts_016", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_daily_brief_prompts_016")

    conn.execute("BEGIN")
    _migrate_daily_brief_prompt_updates_v4(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_daily_brief_prompts_017", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_daily_brief_prompts_017")

    conn.execute("BEGIN")
    _migrate_daily_brief_prompt_updates_v5(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_daily_brief_prompts_018", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_daily_brief_prompts_018")

    conn.execute("BEGIN")
    _migrate_daily_brief_prompt_updates_v6(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_daily_brief_prompts_019", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_daily_brief_prompts_019")

    conn.execute("BEGIN")
    _migrate_daily_brief_prompt_updates_v7(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_daily_brief_prompts_020", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_daily_brief_prompts_020")

    conn.execute("BEGIN")
    _migrate_daily_brief_cluster_use_openai(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_daily_brief_cluster_openai_021", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_daily_brief_cluster_openai_021")

    conn.execute("BEGIN")
    _migrate_daily_brief_nist_use_openai(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_daily_brief_nist_openai_022", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_daily_brief_nist_openai_022")

    conn.execute("BEGIN")
    _migrate_article_evidence_revisions(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_article_evidence_revisions_039", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_article_evidence_revisions_039")

    conn.execute("BEGIN")
    _migrate_incident_candidates(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_incident_candidates_040", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_incident_candidates_040")

    conn.execute("BEGIN")
    _migrate_event_ledger_revisions(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_event_ledger_revisions_041", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_event_ledger_revisions_041")

    conn.execute("BEGIN")
    _migrate_event_ledger_compositions(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_event_ledger_compositions_042", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_event_ledger_compositions_042")

    conn.execute("BEGIN")
    _migrate_event_composition_openai_model(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_event_composition_openai_043", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_event_composition_openai_043")

    conn.execute("BEGIN")
    _migrate_event_research_cache(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_event_research_cache_044", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_event_research_cache_044")

    conn.execute("BEGIN")
    _migrate_legacy_event_retirement(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_legacy_event_retirement_045", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_legacy_event_retirement_045")

    conn.execute("BEGIN")
    _migrate_event_reassessment(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_event_reassessment_046", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_event_reassessment_046")

    conn.execute("BEGIN")
    _migrate_incident_candidate_fact_selection(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_incident_candidate_fact_selection_047", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_incident_candidate_fact_selection_047")

    conn.execute("BEGIN")
    _migrate_event_scoped_incident_candidates(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_event_scoped_incident_candidates_048", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_event_scoped_incident_candidates_048")

    conn.execute("BEGIN")
    _migrate_event_reassessment_source_outcomes(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_event_reassessment_source_outcomes_049", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_event_reassessment_source_outcomes_049")

    conn.execute("BEGIN")
    _migrate_event_composition_repair_requeue(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_event_composition_repair_requeue_050", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_event_composition_repair_requeue_050")

    conn.execute("BEGIN")
    _migrate_event_stale_ledger_requeue(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_event_stale_ledger_requeue_051", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_event_stale_ledger_requeue_051")

    conn.execute("BEGIN")
    _migrate_event_fact_curation_requeue(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_event_fact_curation_requeue_052", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_event_fact_curation_requeue_052")

    conn.execute("BEGIN")
    _migrate_event_fact_curation_passage_requeue(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_event_fact_curation_passage_requeue_053", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_event_fact_curation_passage_requeue_053")

    conn.execute("BEGIN")
    _migrate_event_composition_audit_completion_requeue(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_event_composition_audit_completion_requeue_054", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_event_composition_audit_completion_requeue_054")

    conn.execute("BEGIN")
    _migrate_event_fact_semantic_sections(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_event_fact_semantic_sections_055", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_event_fact_semantic_sections_055")

    conn.execute("BEGIN")
    _migrate_event_repair_openai_model(conn)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        ("pg_event_repair_openai_model_056", utc_now_iso()),
    )
    conn.commit()
    logger.info("migration_applied version=pg_event_repair_openai_model_056")

    from .event_source_reports import SCHEMA as report_schema
    conn.execute(report_schema)
    conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES(%s,%s)",
                 ("pg_event_source_reports_069", utc_now_iso()))
    conn.commit()
    conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES(%s,%s)",
                 ("pg_event_source_report_recovery_070",utc_now_iso()))
    conn.commit()
    conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES(%s,%s)",
                 ("pg_event_source_report_allowance_071",utc_now_iso()))
    conn.commit()
    from .event_report_v2_integrity import SCHEMA as admission_schema
    conn.execute(admission_schema)
    conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES(%s,%s)",
                 ("pg_event_report_v2_admission_integrity_072",utc_now_iso()))
    conn.commit()
    from .openai_budget import SCHEMA as budget_schema
    conn.execute(budget_schema)
    conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES(%s,%s)",
                 ("pg_openai_budget_072", utc_now_iso()))
    conn.commit()
    from .article_hosted_jobs import SCHEMA as hosted_schema
    conn.execute(hosted_schema)
    conn.execute("INSERT INTO schema_migrations(version,applied_at) VALUES(%s,%s)",
                 ("pg_article_hosted_073", utc_now_iso()))
    conn.commit()

    # The bootstrap path records its initial versions above. Reconcile the
    # remaining versioned migrations through the same path used by upgrades.
    apply_migrations_pg(conn)


def _bootstrap_schema(conn) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS sources (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            enabled INTEGER NOT NULL DEFAULT 1,
            base_url TEXT NULL,
            topic_key TEXT NULL,
            default_frequency_minutes INTEGER NOT NULL DEFAULT 60,
            pause_until TEXT NULL,
            paused_reason TEXT NULL,
            robots_notes TEXT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            kind TEXT NULL,
            url TEXT NULL,
            interval_minutes INTEGER NOT NULL DEFAULT 60,
            tags_json TEXT NULL,
            overrides JSONB NULL,
            last_checked_at TEXT NULL,
            last_ok_at TEXT NULL,
            last_error TEXT NULL,
            last_enqueued_at TEXT NULL,
            next_due_at TEXT NULL,
            ingest_job_id TEXT NULL,
            ingest_started_at TEXT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS source_tactics (
            id BIGSERIAL PRIMARY KEY,
            source_id TEXT NOT NULL REFERENCES sources(id),
            tactic_type TEXT NOT NULL,
            enabled INTEGER NOT NULL DEFAULT 1,
            priority INTEGER NOT NULL DEFAULT 100,
            config_json TEXT NULL,
            last_success_at TEXT NULL,
            last_error_at TEXT NULL,
            error_streak INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            UNIQUE(source_id, tactic_type)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS source_runs (
            id BIGSERIAL PRIMARY KEY,
            source_id TEXT NOT NULL REFERENCES sources(id),
            started_at TEXT NOT NULL,
            finished_at TEXT NULL,
            status TEXT NOT NULL,
            http_status INTEGER NULL,
            items_found INTEGER NOT NULL DEFAULT 0,
            items_accepted INTEGER NOT NULL DEFAULT 0,
            skipped_duplicates INTEGER NOT NULL DEFAULT 0,
            skipped_filters INTEGER NOT NULL DEFAULT 0,
            skipped_missing_url INTEGER NOT NULL DEFAULT 0,
            error TEXT NULL,
            notes_json TEXT NULL,
            created_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS articles (
            id BIGSERIAL PRIMARY KEY,
            source_id TEXT NOT NULL REFERENCES sources(id),
            stable_id TEXT NOT NULL,
            original_url TEXT NOT NULL,
            normalized_url TEXT NOT NULL,
            title TEXT NOT NULL,
            published_at TEXT NULL,
            published_at_source TEXT NULL,
            ingested_at TEXT NOT NULL,
            is_commercial INTEGER NOT NULL DEFAULT 0,
            content_fingerprint TEXT NULL,
            extracted_text_path TEXT NULL,
            extracted_text_hash TEXT NULL,
            raw_html_path TEXT NULL,
            raw_html_hash TEXT NULL,
            meta_json TEXT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            content_text TEXT NULL,
            content_html TEXT NULL,
            content_fetched_at TEXT NULL,
            content_error TEXT NULL,
            summary_llm TEXT NULL,
            summary_model TEXT NULL,
            summary_generated_at TEXT NULL,
            summary_error TEXT NULL,
            brief_day TEXT NULL,
            has_full_content INTEGER NOT NULL DEFAULT 0,
            article_products_checked_at TEXT NULL,
            article_events_checked_at TEXT NULL,
            article_threat_actors_checked_at TEXT NULL,
            UNIQUE(source_id, stable_id)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS article_tags (
            article_id BIGINT NOT NULL REFERENCES articles(id),
            tag TEXT NOT NULL,
            tag_type TEXT NULL,
            PRIMARY KEY(article_id, tag)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS jobs (
            id TEXT PRIMARY KEY,
            job_type TEXT NOT NULL,
            status TEXT NOT NULL,
            priority INTEGER NOT NULL DEFAULT 0,
            payload_json TEXT NULL,
            result_json TEXT NULL,
            requested_at TEXT NOT NULL,
            started_at TEXT NULL,
            finished_at TEXT NULL,
            locked_by TEXT NULL,
            locked_at TEXT NULL,
            error TEXT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS health_alerts (
            id BIGSERIAL PRIMARY KEY,
            source_id TEXT NOT NULL REFERENCES sources(id),
            alert_type TEXT NOT NULL,
            message TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS cves (
            cve_id TEXT PRIMARY KEY,
            published_at TEXT NULL,
            last_modified_at TEXT NULL,
            preferred_cvss_version TEXT NULL,
            preferred_base_score REAL NULL,
            preferred_base_severity TEXT NULL,
            preferred_vector TEXT NULL,
            epss_score REAL NULL,
            epss_percentile REAL NULL,
            epss_date TEXT NULL,
            epss_checked_at TEXT NULL,
            cvss_v40_json TEXT NULL,
            cvss_v31_json TEXT NULL,
            cvss_v31_list_json TEXT NULL,
            cvss_v40_list_json TEXT NULL,
            cwe_ids_json TEXT NULL,
            vuln_tags_json TEXT NULL,
            affected_products_json TEXT NULL,
            affected_cpes_json TEXT NULL,
            reference_domains_json TEXT NULL,
            description_text TEXT NULL,
            kev_cve_id TEXT NULL,
            kev_checked_at TEXT NULL,
            cve_products_checked_at TEXT NULL,
            cve_threat_actors_checked_at TEXT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS cve_kev (
            cve_id TEXT PRIMARY KEY,
            added_at TEXT NULL,
            due_date TEXT NULL,
            vendor_project TEXT NULL,
            product TEXT NULL,
            vulnerability_name TEXT NULL,
            short_description TEXT NULL,
            required_action TEXT NULL,
            ransomware_use TEXT NULL,
            notes TEXT NULL,
            raw_json TEXT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS cve_snapshots (
            id BIGSERIAL PRIMARY KEY,
            cve_id TEXT NOT NULL REFERENCES cves(cve_id),
            observed_at TEXT NOT NULL,
            nvd_last_modified_at TEXT NULL,
            preferred_cvss_version TEXT NULL,
            preferred_base_score REAL NULL,
            preferred_base_severity TEXT NULL,
            preferred_vector TEXT NULL,
            cvss_v40_json TEXT NULL,
            cvss_v31_json TEXT NULL,
            snapshot_hash TEXT NOT NULL,
            UNIQUE(cve_id, snapshot_hash)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS cve_changes (
            id BIGSERIAL PRIMARY KEY,
            cve_id TEXT NOT NULL REFERENCES cves(cve_id),
            change_at TEXT NOT NULL,
            cvss_version TEXT NULL,
            change_type TEXT NOT NULL,
            from_score REAL NULL,
            to_score REAL NULL,
            from_severity TEXT NULL,
            to_severity TEXT NULL,
            vector_from TEXT NULL,
            vector_to TEXT NULL,
            metrics_changed_json TEXT NULL,
            note TEXT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS llm_providers (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL UNIQUE,
            type TEXT NOT NULL,
            base_url TEXT NULL,
            is_enabled INTEGER NOT NULL DEFAULT 1,
            timeout_s INTEGER NOT NULL DEFAULT 30,
            retries INTEGER NOT NULL DEFAULT 2,
            last_test_status TEXT NULL,
            last_test_at TEXT NULL,
            last_test_error TEXT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS llm_provider_secrets (
            provider_id TEXT PRIMARY KEY REFERENCES llm_providers(id),
            key_id TEXT NOT NULL,
            api_key_enc TEXT NOT NULL,
            api_key_last4 TEXT NOT NULL,
            headers_enc TEXT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS llm_models (
            id TEXT PRIMARY KEY,
            provider_id TEXT NOT NULL REFERENCES llm_providers(id),
            model_name TEXT NOT NULL,
            max_context INTEGER NULL,
            default_params_json TEXT NULL,
            tags_json TEXT NULL,
            is_enabled INTEGER NOT NULL DEFAULT 1
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS llm_prompts (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            version TEXT NOT NULL,
            system_template TEXT NOT NULL,
            user_template TEXT NOT NULL,
            notes TEXT NULL,
            created_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS llm_schemas (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            version TEXT NOT NULL,
            json_schema TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """
    )
    _migrate_daily_briefs(conn)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS llm_profiles (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL UNIQUE,
            primary_provider_id TEXT NOT NULL REFERENCES llm_providers(id),
            primary_model_id TEXT NOT NULL REFERENCES llm_models(id),
            prompt_id TEXT NOT NULL REFERENCES llm_prompts(id),
            schema_id TEXT NULL REFERENCES llm_schemas(id),
            params_json TEXT NULL,
            fallback_json TEXT NULL,
            is_enabled INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS pipeline_stage_config (
            stage_name TEXT PRIMARY KEY,
            profile_id TEXT NOT NULL REFERENCES llm_profiles(id),
            rules_json TEXT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS source_health_history (
            id TEXT PRIMARY KEY,
            source_id TEXT NOT NULL REFERENCES sources(id),
            ts TEXT NOT NULL,
            ok INTEGER NOT NULL,
            found_count INTEGER NOT NULL DEFAULT 0,
            accepted_count INTEGER NOT NULL DEFAULT 0,
            seen_count INTEGER NOT NULL DEFAULT 0,
            filtered_count INTEGER NOT NULL DEFAULT 0,
            error_count INTEGER NOT NULL DEFAULT 0,
            last_error TEXT NULL,
            duration_ms INTEGER NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS vendors (
            id BIGSERIAL PRIMARY KEY,
            name_norm TEXT NOT NULL UNIQUE,
            display_name TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS products (
            id BIGSERIAL PRIMARY KEY,
            vendor_id BIGINT NOT NULL REFERENCES vendors(id),
            name_norm TEXT NOT NULL,
            display_name TEXT NOT NULL,
            product_key TEXT NOT NULL UNIQUE,
            created_at TEXT NOT NULL,
            UNIQUE(vendor_id, name_norm)
        )
        """
    )
    _create_article_product_tables(conn)
    _create_threat_actor_tables(conn)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS cve_products (
            cve_id TEXT NOT NULL REFERENCES cves(cve_id),
            product_id BIGINT NOT NULL REFERENCES products(id),
            source TEXT NOT NULL DEFAULT 'nvd',
            evidence_json TEXT NULL,
            created_at TEXT NOT NULL,
            PRIMARY KEY(cve_id, product_id)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS events (
            id TEXT PRIMARY KEY,
            kind TEXT NOT NULL,
            title TEXT NOT NULL,
            summary TEXT NULL,
            severity TEXT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            first_seen_at TEXT NOT NULL,
            last_seen_at TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'open',
            meta_json TEXT NULL,
            event_key TEXT NULL,
            occurred_at TEXT NULL,
            summary_updated_at TEXT NULL,
            confidence REAL NULL,
            manual INTEGER NOT NULL DEFAULT 0,
            is_manual INTEGER NOT NULL DEFAULT 0,
            visibility TEXT NOT NULL DEFAULT 'active',
            confidence_tier TEXT NOT NULL DEFAULT 'watch',
            lifecycle TEXT NOT NULL DEFAULT 'candidate',
            reasons JSONB NOT NULL DEFAULT '[]'::jsonb
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS event_items (
            event_id TEXT NOT NULL REFERENCES events(id),
            item_type TEXT NOT NULL,
            item_key TEXT NOT NULL,
            created_at TEXT NOT NULL,
            PRIMARY KEY (event_id, item_type, item_key)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS event_articles (
            event_id TEXT NOT NULL REFERENCES events(id),
            article_id BIGINT NOT NULL REFERENCES articles(id),
            added_by TEXT NOT NULL,
            created_at TEXT NOT NULL,
            PRIMARY KEY (event_id, article_id)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS event_signals (
            event_id TEXT NOT NULL REFERENCES events(id),
            signal_type TEXT NOT NULL,
            signal_value TEXT NOT NULL,
            weight REAL NOT NULL DEFAULT 1.0,
            created_at TEXT NOT NULL,
            PRIMARY KEY (event_id, signal_type, signal_value)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS llm_runs (
            id TEXT PRIMARY KEY,
            ts TEXT NOT NULL,
            job_id TEXT NULL,
            provider_id TEXT NULL,
            model_id TEXT NULL,
            prompt_name TEXT NULL,
            input_chars INTEGER NOT NULL DEFAULT 0,
            output_chars INTEGER NOT NULL DEFAULT 0,
            latency_ms INTEGER NOT NULL DEFAULT 0,
            ok INTEGER NOT NULL DEFAULT 0,
            error TEXT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS cve_product_versions (
            cve_id TEXT NOT NULL REFERENCES cves(cve_id),
            product_id BIGINT NOT NULL REFERENCES products(id),
            version TEXT NOT NULL,
            source TEXT NOT NULL DEFAULT 'nvd',
            created_at TEXT NOT NULL,
            PRIMARY KEY (cve_id, product_id, version)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS watched_vendors (
            id TEXT PRIMARY KEY,
            vendor_norm TEXT NOT NULL UNIQUE,
            display_name TEXT NOT NULL,
            enabled INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS watched_products (
            id TEXT PRIMARY KEY,
            vendor_norm TEXT NULL,
            product_norm TEXT NOT NULL,
            display_name TEXT NOT NULL,
            match_mode TEXT NOT NULL DEFAULT 'exact',
            enabled INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS cve_scope (
            id TEXT PRIMARY KEY,
            cve_id TEXT NOT NULL UNIQUE,
            in_scope INTEGER NOT NULL,
            reasons_json TEXT NOT NULL,
            computed_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS llm_leases (
            lease_name TEXT PRIMARY KEY,
            acquired_at TEXT NOT NULL,
            expires_at TEXT NOT NULL,
            holder TEXT NOT NULL
        )
        """
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_jobs_status_requested ON jobs(status, requested_at)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_jobs_locked ON jobs(locked_by, locked_at)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_health_alerts_source ON health_alerts(source_id, created_at)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_cves_last_modified ON cves(last_modified_at DESC)")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_cves_missing_description "
        "ON cves(cve_id) WHERE description_text IS NULL OR description_text = ''"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_cves_unchecked_products "
        "ON cves(cve_id) WHERE cve_products_checked_at IS NULL"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_cves_unchecked_threat_actors "
        "ON cves(cve_id) WHERE cve_threat_actors_checked_at IS NULL"
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_cve_snapshots_cve ON cve_snapshots(cve_id, observed_at DESC)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_cve_changes_cve ON cve_changes(cve_id, change_at DESC)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_llm_models_provider ON llm_models(provider_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_llm_profiles_provider ON llm_profiles(primary_provider_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_articles_source_published ON articles(source_id, published_at DESC)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_articles_brief_day ON articles(brief_day)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_source_health_source_ts ON source_health_history(source_id, ts DESC)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_vendors_name ON vendors(name_norm)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_products_key ON products(product_key)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_products_name ON products(name_norm)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_products_vendor ON products(vendor_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_cve_products_product ON cve_products(product_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_cve_products_cve ON cve_products(cve_id)")
    _create_threat_actor_indexes(conn)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_events_kind ON events(kind)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_events_last_seen ON events(last_seen_at)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_events_severity ON events(severity)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_event_items_type_key ON event_items(item_type, item_key)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_event_items_event ON event_items(event_id)")


def _migrate_events_v2(conn) -> None:
    conn.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS event_key TEXT")
    conn.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS occurred_at TEXT")
    conn.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS summary_updated_at TEXT")
    conn.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS confidence REAL")
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_events_event_key ON events(event_key)"
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_cve_product_versions_product ON cve_product_versions(product_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_cve_product_versions_cve ON cve_product_versions(cve_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_watched_vendors_norm ON watched_vendors(vendor_norm)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_watched_products_norm ON watched_products(product_norm)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_cve_scope_cve ON cve_scope(cve_id)")


def _migrate_events_articles(conn) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS event_articles (
            event_id TEXT NOT NULL REFERENCES events(id),
            article_id BIGINT NOT NULL REFERENCES articles(id),
            added_by TEXT NOT NULL,
            created_at TEXT NOT NULL,
            PRIMARY KEY (event_id, article_id)
        )
        """
    )


def _migrate_events_manual(conn) -> None:
    conn.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS manual INTEGER NOT NULL DEFAULT 0")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_events_manual ON events(manual)")


def _migrate_events_visibility(conn) -> None:
    conn.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS is_manual INTEGER NOT NULL DEFAULT 0")
    conn.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS visibility TEXT NOT NULL DEFAULT 'active'")
    conn.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS confidence_tier TEXT NOT NULL DEFAULT 'watch'")
    conn.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS candidate BOOLEAN NOT NULL DEFAULT false")
    conn.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS lifecycle TEXT NOT NULL DEFAULT 'candidate'")
    conn.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS entity TEXT")
    conn.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS incident_date TEXT")
    conn.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS evidence JSONB NOT NULL DEFAULT '[]'::jsonb")
    conn.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS reasons JSONB NOT NULL DEFAULT '[]'::jsonb")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_events_visibility ON events(visibility)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_events_kind_visibility ON events(kind, visibility)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_events_lifecycle ON events(lifecycle)")


def _migrate_events_lifecycle(conn) -> None:
    conn.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS lifecycle TEXT NOT NULL DEFAULT 'candidate'")
    conn.execute(
        """
        UPDATE events
        SET lifecycle = CASE
            WHEN visibility = 'suppressed' THEN 'archived'
            WHEN status = 'closed' THEN 'resolved'
            WHEN status IN ('resolved', 'archived') THEN status
            WHEN candidate THEN 'candidate'
            WHEN confidence_tier = 'confirmed' THEN 'confirmed'
            ELSE 'active'
        END
        WHERE lifecycle IS NULL OR lifecycle = ''
        """
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_events_lifecycle ON events(lifecycle)")


def _create_article_product_tables(conn) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS article_products (
            article_id BIGINT NOT NULL REFERENCES articles(id),
            product_id BIGINT NOT NULL REFERENCES products(id),
            source TEXT NOT NULL DEFAULT 'llm',
            evidence_json TEXT NULL,
            created_at TEXT NOT NULL,
            PRIMARY KEY(article_id, product_id)
        )
        """
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_article_products_product_id ON article_products(product_id)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_article_products_article_id ON article_products(article_id)"
    )


def _create_threat_actor_tables(conn) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS threat_actors (
            id BIGSERIAL PRIMARY KEY,
            actor_key TEXT NOT NULL UNIQUE,
            display_name TEXT NOT NULL,
            actor_type TEXT NOT NULL,
            country TEXT NULL,
            confidence INTEGER NULL,
            first_seen TEXT NULL,
            last_seen TEXT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS threat_actor_aliases (
            actor_id BIGINT NOT NULL REFERENCES threat_actors(id) ON DELETE CASCADE,
            alias TEXT NOT NULL,
            UNIQUE(actor_id, alias)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS article_threat_actors (
            article_id BIGINT NOT NULL REFERENCES articles(id) ON DELETE CASCADE,
            actor_id BIGINT NOT NULL REFERENCES threat_actors(id) ON DELETE CASCADE,
            UNIQUE(article_id, actor_id)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS cve_threat_actors (
            cve_id TEXT NOT NULL REFERENCES cves(cve_id) ON DELETE CASCADE,
            actor_id BIGINT NOT NULL REFERENCES threat_actors(id) ON DELETE CASCADE,
            UNIQUE(cve_id, actor_id)
        )
        """
    )


def _create_threat_actor_indexes(conn) -> None:
    conn.execute("CREATE INDEX IF NOT EXISTS idx_threat_actors_key ON threat_actors(actor_key)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_threat_actors_display ON threat_actors(display_name)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_article_threat_actors_article ON article_threat_actors(article_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_article_threat_actors_actor ON article_threat_actors(actor_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_cve_threat_actors_cve ON cve_threat_actors(cve_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_cve_threat_actors_actor ON cve_threat_actors(actor_id)")


def _migrate_event_web_sources(conn) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS event_web_sources (
            id TEXT PRIMARY KEY,
            event_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
            url TEXT NOT NULL,
            url_hash TEXT NOT NULL,
            title TEXT,
            snippet TEXT,
            domain TEXT,
            published_at TEXT NULL,
            engine TEXT NULL,
            category TEXT NULL,
            score INTEGER NOT NULL DEFAULT 0,
            score_reasons JSONB NOT NULL DEFAULT '{}'::jsonb,
            status TEXT NOT NULL DEFAULT 'new',
            discovered_at TEXT NOT NULL DEFAULT now(),
            promoted_article_id BIGINT NULL REFERENCES articles(id) ON DELETE SET NULL,
            metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
            UNIQUE (event_id, url_hash)
        )
        """
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_event_web_sources_event ON event_web_sources(event_id, discovered_at DESC)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_event_web_sources_status ON event_web_sources(event_id, status)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_event_web_sources_domain ON event_web_sources(domain)")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS article_candidates (
            id TEXT PRIMARY KEY,
            url TEXT NOT NULL UNIQUE,
            url_hash TEXT NOT NULL UNIQUE,
            title TEXT,
            snippet TEXT,
            domain TEXT,
            discovered_at TEXT NOT NULL DEFAULT now(),
            status TEXT NOT NULL DEFAULT 'new',
            score INTEGER NOT NULL DEFAULT 0,
            score_reasons JSONB NOT NULL DEFAULT '{}'::jsonb,
            metadata JSONB NOT NULL DEFAULT '{}'::jsonb
        )
        """
    )


def _migrate_event_research_cache(conn) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS event_source_versions (
            source_version TEXT PRIMARY KEY,
            url_hash TEXT NOT NULL,
            normalized_url TEXT NOT NULL,
            content_hash TEXT NOT NULL,
            content_text TEXT NOT NULL,
            published_at TEXT NULL,
            fetched_at TEXT NOT NULL,
            article_id BIGINT NULL REFERENCES articles(id) ON DELETE SET NULL,
            UNIQUE(url_hash, content_hash)
        )
        """
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_event_source_versions_url_fetched "
        "ON event_source_versions(url_hash, fetched_at DESC)"
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS event_relevance_receipts (
            receipt_id TEXT PRIMARY KEY,
            event_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
            source_version TEXT NOT NULL REFERENCES event_source_versions(source_version) ON DELETE CASCADE,
            validator_version TEXT NOT NULL,
            decision_json JSONB NOT NULL,
            created_at TEXT NOT NULL,
            UNIQUE(event_id, source_version, validator_version)
        )
        """
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_event_relevance_receipts_event "
        "ON event_relevance_receipts(event_id, created_at DESC)"
    )


def _migrate_legacy_event_retirement(conn) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS legacy_event_retirement_runs (
            run_id TEXT PRIMARY KEY,
            policy_version TEXT NOT NULL,
            status TEXT NOT NULL,
            counts_json JSONB NOT NULL DEFAULT '{}'::jsonb,
            created_at TEXT NOT NULL,
            applied_at TEXT NULL,
            restored_at TEXT NULL,
            requested_by TEXT NULL
        )
        """
    )
    _migrate_legacy_event_retirement_items(conn)


def _migrate_legacy_event_retirement_items(conn) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS legacy_event_retirement_items (
            run_id TEXT NOT NULL REFERENCES legacy_event_retirement_runs(run_id) ON DELETE CASCADE,
            event_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
            before_json JSONB NOT NULL,
            preview_fingerprint TEXT NOT NULL,
            applied_fingerprint TEXT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            reason TEXT NULL,
            PRIMARY KEY(run_id, event_id)
        )
        """
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_legacy_event_retirement_items_status "
        "ON legacy_event_retirement_items(run_id, status, event_id)"
    )


def _migrate_event_reassessment(conn) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS event_reassessment_cases (
            event_id TEXT PRIMARY KEY REFERENCES events(id) ON DELETE RESTRICT,
            snapshot_version TEXT NOT NULL UNIQUE,
            snapshot_json TEXT NOT NULL,
            priority INTEGER NOT NULL,
            status TEXT NOT NULL CHECK (status IN
                ('active', 'completed', 'held', 'withdrawn')),
            ledger_id TEXT NULL UNIQUE,
            created_at TEXT NOT NULL,
            created_by TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            completed_at TEXT NULL,
            decision_reason TEXT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_event_reassessment_queue
        ON event_reassessment_cases(status, priority, created_at, event_id)
        """
    )


def _migrate_incident_candidate_fact_selection(conn) -> None:
    if not _has_column(conn, "incident_candidates", "selected_fact_ids_json"):
        conn.execute(
            "ALTER TABLE incident_candidates ADD COLUMN selected_fact_ids_json TEXT NULL"
        )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS event_ledger_targets (
            ledger_id TEXT PRIMARY KEY,
            event_id TEXT NOT NULL UNIQUE
                REFERENCES event_reassessment_cases(event_id) ON DELETE RESTRICT,
            snapshot_version TEXT NOT NULL,
            created_at TEXT NOT NULL,
            created_by TEXT NOT NULL
        )
        """
    )


def _migrate_event_scoped_incident_candidates(conn) -> None:
    if not _has_column(conn, "incident_candidates", "event_id"):
        conn.execute(
            "ALTER TABLE incident_candidates ADD COLUMN event_id TEXT NULL REFERENCES events(id) ON DELETE RESTRICT"
        )
    conn.execute(
        "ALTER TABLE incident_candidates DROP CONSTRAINT IF EXISTS incident_candidates_evidence_revision_id_key"
    )
    conn.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_incident_candidates_event_evidence
        ON incident_candidates(event_id,evidence_revision_id)
        WHERE event_id IS NOT NULL
        """
    )
    conn.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_incident_candidates_legacy_evidence
        ON incident_candidates(evidence_revision_id)
        WHERE event_id IS NULL
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_incident_candidates_event_status
        ON incident_candidates(event_id,status,created_at)
        """
    )


def _migrate_event_reassessment_source_outcomes(conn) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS event_reassessment_source_outcomes (
            event_id TEXT NOT NULL REFERENCES event_reassessment_cases(event_id) ON DELETE CASCADE,
            article_id BIGINT NOT NULL REFERENCES articles(id) ON DELETE RESTRICT,
            source_version TEXT NOT NULL,
            generation_version TEXT NOT NULL,
            status TEXT NOT NULL CHECK (status IN ('excluded')),
            reason TEXT NOT NULL,
            created_at TEXT NOT NULL,
            PRIMARY KEY(event_id,article_id,source_version,generation_version)
        )
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_event_reassessment_source_outcomes_event
        ON event_reassessment_source_outcomes(event_id,status,article_id)
        """
    )
    # These failures were produced by the superseded v8 extraction contract.
    # Reassessment under v9 is bounded and records unusable sources explicitly.
    conn.execute(
        """UPDATE event_reassessment_cases
              SET status='active',decision_reason=NULL,updated_at=%s
            WHERE status='held' AND decision_reason IN
              ('evidence extraction produced no reviewable revision',
               'article_evidence_over_budget','retained source unavailable')""",
        (utc_now_iso(),),
    )


def _migrate_event_composition_repair_requeue(conn) -> None:
    conn.execute(
        """UPDATE event_reassessment_cases c
              SET status='active',decision_reason=NULL,updated_at=%s
            WHERE c.status='held'
              AND c.decision_reason='composition support audit held the narrative'
              AND EXISTS (
                SELECT 1 FROM event_ledger_compositions x
                 WHERE x.ledger_id=c.ledger_id AND x.status='held'
                   AND x.reviewed_by='policy:event-composition-audit-v1')""",
        (utc_now_iso(),),
    )


def _migrate_event_stale_ledger_requeue(conn) -> None:
    conn.execute(
        """UPDATE event_reassessment_cases c
              SET status='active',decision_reason=NULL,updated_at=%s
            WHERE c.status='held' AND c.decision_reason='event_ledger_lineage_stale'
              AND EXISTS (
                SELECT 1 FROM event_ledger_revisions r
                 WHERE r.ledger_id=c.ledger_id AND r.status='proposed')""",
        (utc_now_iso(),),
    )


def _migrate_event_fact_curation_requeue(conn) -> None:
    conn.execute(
        """UPDATE event_reassessment_cases
              SET status='active',decision_reason=NULL,updated_at=%s
            WHERE status='held' AND decision_reason IN
              ('fact curation failed: input_size',
               'fact curation failed: event_fact_curation_held_evidence_selected',
               'fact curation failed: event_fact_curation_incident_anchor_required')""",
        (utc_now_iso(),),
    )


def _migrate_event_fact_curation_passage_requeue(conn) -> None:
    conn.execute(
        """UPDATE event_reassessment_cases
              SET status='active',decision_reason=NULL,updated_at=%s
            WHERE status='held'
              AND decision_reason='event_fact_curation_input_over_budget'""",
        (utc_now_iso(),),
    )


def _migrate_event_composition_audit_completion_requeue(conn) -> None:
    conn.execute(
        """UPDATE event_reassessment_cases
              SET status='active',decision_reason=NULL,updated_at=%s
            WHERE status='held'
              AND decision_reason='composition audit failed: input_size'""",
        (utc_now_iso(),),
    )


def _migrate_event_composition_audit_budget_requeue(conn) -> None:
    """Reactivate only cases blocked by the corrected complete-audit size guard."""
    conn.execute(
        """UPDATE event_reassessment_cases
              SET status='active',decision_reason=NULL,updated_at=%s
            WHERE status='held'
              AND decision_reason='event_composition_audit_input_over_budget'""",
        (utc_now_iso(),),
    )


def _migrate_event_composition_interrupted_requeue(conn) -> None:
    """Reactivate only rollout-interrupted composition jobs with no model output."""
    conn.execute(
        """UPDATE event_reassessment_cases c
              SET status='active',decision_reason=NULL,updated_at=%s
            WHERE c.status='held'
              AND c.decision_reason='composition failed: event_composition_invalid_or_replayed_job'
              AND EXISTS (
                SELECT 1 FROM jobs j
                 WHERE j.job_type='event_ledger_compose' AND j.status='failed'
                   AND j.error='event_composition_invalid_or_replayed_job'
                   AND j.payload_json::jsonb->>'ledger_revision_id' IN (
                     SELECT r.revision_id FROM event_ledger_revisions r
                      WHERE r.ledger_id=c.ledger_id AND r.status='accepted')
                   AND j.result_json::jsonb->>'status'='started'
                   AND j.result_json::jsonb->>'attempts'='1'
                   AND NOT (j.result_json::jsonb ?| ARRAY['raw','output_chars','composition_id'])
              )""",
        (utc_now_iso(),),
    )


def _migrate_event_composition_final_recovery(conn) -> None:
    """Reactivate only the audited rollout-interruption terminal hold once."""
    conn.execute(
        """UPDATE event_reassessment_cases c
              SET status='active',decision_reason=NULL,updated_at=%s
            WHERE c.status='held'
              AND c.decision_reason='composition failed: event_composition_interrupted_after_start'
              AND EXISTS (
                SELECT 1 FROM jobs j
                 WHERE j.job_type='event_ledger_compose' AND j.status='failed'
                   AND j.error='event_composition_interrupted_after_start'
                   AND j.payload_json::jsonb->>'ledger_revision_id' IN (
                     SELECT r.revision_id FROM event_ledger_revisions r
                      WHERE r.ledger_id=c.ledger_id AND r.status='accepted')
                   AND j.result_json::jsonb->>'status'='started'
                   AND NOT (j.result_json::jsonb ?| ARRAY['raw','output_chars','composition_id'])
              )""",
        (utc_now_iso(),),
    )


def _migrate_event_composition_zero_output_recovery(conn) -> None:
    """Reactivate only a hosted repair that succeeded but returned no content."""
    conn.execute(
        """UPDATE event_reassessment_cases c
              SET status='active',decision_reason=NULL,updated_at=%s
            WHERE c.status='held'
              AND c.decision_reason='composition repair failed: input_size'
              AND EXISTS (
                SELECT 1 FROM jobs j
                JOIN event_ledger_compositions x
                  ON x.composition_id=j.payload_json::jsonb->>'composition_id'
                 AND x.ledger_id=c.ledger_id
                 WHERE j.job_type='event_composition_repair' AND j.status='failed'
                   AND j.error='input_size'
                   AND j.result_json::jsonb->>'status'='started'
                   AND NOT (j.result_json::jsonb ?| ARRAY['raw','output_chars','repaired_composition_id'])
                   AND EXISTS (
                     SELECT 1 FROM llm_runs l WHERE l.job_id=j.id
                       AND l.ok=1 AND l.output_chars=0 AND l.error IS NULL)
              )""",
        (utc_now_iso(),),
    )


def _migrate_event_composition_fallback_overview_recovery(conn) -> None:
    """Retry only the zero-output fallback held by its former empty overview."""
    conn.execute(
        """UPDATE event_reassessment_cases c
              SET status='active',decision_reason=NULL,updated_at=%s
            WHERE c.status='held' AND c.decision_reason='event_composition_invalid_shape'
              AND EXISTS (
                SELECT 1 FROM jobs j
                JOIN event_ledger_compositions x
                  ON x.composition_id=j.payload_json::jsonb->>'composition_id'
                 AND x.ledger_id=c.ledger_id
                 WHERE j.job_type='event_composition_repair' AND j.status='failed'
                   AND j.error='input_size'
                   AND j.result_json::jsonb->>'status'='started'
                   AND NOT (j.result_json::jsonb ?| ARRAY['raw','output_chars','repaired_composition_id'])
                   AND EXISTS (
                     SELECT 1 FROM llm_runs l WHERE l.job_id=j.id
                       AND l.ok=1 AND l.output_chars=0 AND l.error IS NULL)
              )""",
        (utc_now_iso(),),
    )


def _migrate_event_composition_derivative_identity_recovery(conn) -> None:
    """Retry only the verified zero-output derivative identity conflict."""
    conn.execute(
        """UPDATE event_reassessment_cases c
              SET status='active',decision_reason=NULL,updated_at=%s
            WHERE c.status='held' AND c.decision_reason='event_composition_storage_conflict'
              AND EXISTS (
                SELECT 1 FROM jobs j
                JOIN event_ledger_compositions x
                  ON x.composition_id=j.payload_json::jsonb->>'composition_id'
                 AND x.ledger_id=c.ledger_id
                 WHERE j.job_type='event_composition_repair' AND j.status='failed'
                   AND j.error='input_size'
                   AND j.result_json::jsonb->>'status'='started'
                   AND NOT (j.result_json::jsonb ?| ARRAY['raw','output_chars','repaired_composition_id'])
                   AND EXISTS (
                     SELECT 1 FROM llm_runs l WHERE l.job_id=j.id
                       AND l.ok=1 AND l.output_chars=0 AND l.error IS NULL)
              )""",
        (utc_now_iso(),),
    )


def _migrate_event_fact_semantic_sections(conn) -> None:
    if not _has_column(conn, "incident_candidates", "selected_fact_sections_json"):
        conn.execute(
            "ALTER TABLE incident_candidates ADD COLUMN selected_fact_sections_json TEXT NULL"
        )


def _migrate_article_products(conn) -> None:
    _create_article_product_tables(conn)


def _migrate_threat_actors(conn) -> None:
    _create_threat_actor_tables(conn)
    _create_threat_actor_indexes(conn)


def _migrate_articles_context_pack(conn) -> None:
    if not _table_exists(conn, "articles"):
        return
    if not _has_column(conn, "articles", "context_llm"):
        conn.execute("ALTER TABLE articles ADD COLUMN context_llm TEXT NULL")
    if not _has_column(conn, "articles", "context_model"):
        conn.execute("ALTER TABLE articles ADD COLUMN context_model TEXT NULL")
    if not _has_column(conn, "articles", "context_generated_at"):
        conn.execute("ALTER TABLE articles ADD COLUMN context_generated_at TEXT NULL")
    if not _has_column(conn, "articles", "context_error"):
        conn.execute("ALTER TABLE articles ADD COLUMN context_error TEXT NULL")


def _migrate_cve_enrich_prompt(conn) -> None:
    if not (
        _table_exists(conn, "pipeline_stage_config")
        and _table_exists(conn, "llm_profiles")
        and _table_exists(conn, "llm_prompts")
    ):
        return
    row = conn.execute(
        "SELECT profile_id FROM pipeline_stage_config WHERE stage_name = %s",
        ("cve_enrich_products",),
    ).fetchone()
    if not row:
        return
    profile_id = row[0]
    prompt_row = conn.execute(
        "SELECT prompt_id FROM llm_profiles WHERE id = %s",
        (profile_id,),
    ).fetchone()
    if not prompt_row:
        return
    prompt_id = prompt_row[0]
    if not prompt_id:
        return
    system_template = "\n".join(
        [
            "You extract affected software vendor/product/version from CVE text and CVE hints.",
            "Return JSON only.",
            "",
            "Rules:",
            "- Use the CVE description first, then any affected product/CPE/reference-domain hints supplied in the input.",
            "- Output must be: {\"items\":[{\"vendor\":\"...\",\"product\":\"...\",\"versions\":[\"...\"]}]}",
            "- versions must be [] if none. Do not guess versions.",
            "- Vendor is the organization, project, or platform that makes or maintains the affected product.",
            "- For plugins, extensions, packages, and platform add-ons, use the maintainer/project/platform name when it is named in the text or hints.",
            "- For WordPress plugin or extension CVEs, use vendor=WordPress and product=<named plugin/project> unless the plugin author or maintainer is explicitly named.",
            "- If the description says a product is for WordPress or similar platform phrasing, map it as vendor=WordPress and product=<named plugin/project>, not vendor=<plugin> and product=plugin.",
            "- If the vendor name appears in non-Latin script and a standard English brand or transliteration is obvious, use the English form (for example, Baidu for 百度).",
            "- Do not set product to generic wrapper words such as plugin, extension, add-on, or module; use the named software/project instead.",
            "- Keep vendor/product names in the shortest canonical form that is clearly identifiable from the input.",
            "- Prefer evidence in this order:",
            "  1) Explicit affected product/CPE lists",
            "  2) Sentences like \"affects X\" or \"vulnerability in X\"",
            "  3) Product/project names adjacent to platform or maintainer hints such as plugin, extension, package, module, library, service, app",
            "- Do not omit an item if the vendor can be reasonably determined from the text or hints.",
            "- If you cannot determine a product, return an empty items list.",
            "- Versions: keep raw strings; do not parse.",
            "",
            "Output schema:",
            "{\"items\": [{\"vendor\": \"Vendor\", \"product\": \"Product\", \"versions\": [\"<string>\"]}]}",
        ]
    )
    user_template = "{{input}}"
    conn.execute(
        """
        UPDATE llm_prompts
        SET system_template = %s,
            user_template = %s,
            version = %s,
            notes = %s
        WHERE id = %s
        """,
        (
            system_template,
            user_template,
            "2026-04-09",
            "Broadened CVE vendor/product extraction prompt to use CVE hints and platform context.",
            prompt_id,
        ),
    )


def _migrate_cve_enrich_prompt_v2(conn) -> None:
    _migrate_cve_enrich_prompt(conn)


def _migrate_vendor_product_tag_cleanup(conn) -> None:
    if not _table_exists(conn, "article_tags"):
        return
    conn.execute(
        """
        DELETE FROM article_tags
        WHERE tag LIKE 'vendor:%%' OR tag LIKE 'product:%%'
        """
    )


def _upsert_llm_schema(conn, schema_id: str, name: str, version: str, json_schema: str) -> None:
    if not _table_exists(conn, "llm_schemas"):
        return
    conn.execute(
        """
        INSERT INTO llm_schemas (id, name, version, json_schema, created_at)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT(id) DO UPDATE SET
            name = excluded.name,
            version = excluded.version,
            json_schema = excluded.json_schema
        """,
        (schema_id, name, version, json_schema, utc_now_iso()),
    )


def _upsert_llm_prompt(
    conn, prompt_id: str, name: str, version: str, system_template: str, user_template: str, notes: str
) -> None:
    if not _table_exists(conn, "llm_prompts"):
        return
    conn.execute(
        """
        INSERT INTO llm_prompts (id, name, version, system_template, user_template, notes, created_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT(id) DO UPDATE SET
            name = excluded.name,
            version = excluded.version,
            system_template = excluded.system_template,
            user_template = excluded.user_template,
            notes = excluded.notes
        """,
        (prompt_id, name, version, system_template, user_template, notes, utc_now_iso()),
    )


def _update_stage_profile_prompt_schema(
    conn, stage_name: str, prompt_id: str, schema_id: str | None
) -> None:
    if not _table_exists(conn, "pipeline_stage_config") or not _table_exists(conn, "llm_profiles"):
        return
    row = conn.execute(
        "SELECT profile_id FROM pipeline_stage_config WHERE stage_name = %s",
        (stage_name,),
    ).fetchone()
    if not row:
        return
    profile_id = row[0]
    if schema_id:
        conn.execute(
            """
            UPDATE llm_profiles
            SET prompt_id = %s, schema_id = %s, updated_at = %s
            WHERE id = %s
            """,
            (prompt_id, schema_id, utc_now_iso(), profile_id),
        )
    else:
        conn.execute(
            """
            UPDATE llm_profiles
            SET prompt_id = %s, updated_at = %s
            WHERE id = %s
            """,
            (prompt_id, utc_now_iso(), profile_id),
        )


def _update_stage_profile_params(conn, stage_name: str, updates: dict[str, object]) -> None:
    if not _table_exists(conn, "pipeline_stage_config") or not _table_exists(conn, "llm_profiles"):
        return
    row = conn.execute(
        "SELECT profile_id FROM pipeline_stage_config WHERE stage_name = %s",
        (stage_name,),
    ).fetchone()
    if not row:
        return
    profile_id = row[0]
    params_row = conn.execute(
        "SELECT params_json FROM llm_profiles WHERE id = %s",
        (profile_id,),
    ).fetchone()
    params: dict[str, object] = {}
    if params_row and params_row[0]:
        try:
            parsed = json.loads(params_row[0])
            if isinstance(parsed, dict):
                params = parsed
        except Exception:
            params = {}
    params.update(updates)
    conn.execute(
        """
        UPDATE llm_profiles
        SET params_json = %s, updated_at = %s
        WHERE id = %s
        """,
        (json.dumps(params), utc_now_iso(), profile_id),
    )


def _migrate_llm_vendor_product_prompts(conn) -> None:
    if not (_table_exists(conn, "llm_prompts") and _table_exists(conn, "llm_schemas")):
        return
    schema_article_products = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["items"],
      "properties": {
        "items": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["product"],
            "properties": {
              "vendor": { "type": ["string", "null"] },
              "product": { "type": "string" }
            }
          }
        }
      }
    }
    """.strip()
    schema_cve_products = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["items"],
      "properties": {
        "items": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["product", "versions"],
            "properties": {
              "vendor": { "type": ["string", "null"] },
              "product": { "type": "string" },
              "versions": {
                "type": "array",
                "items": { "type": "string" }
              }
            }
          }
        }
      }
    }
    """.strip()
    schema_threat_actors = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["items"],
      "properties": {
        "items": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["name", "type", "aliases", "confidence"],
            "properties": {
              "name": { "type": "string" },
              "type": { "type": "string", "enum": ["apt", "crimeware", "nation_state", "unknown"] },
              "country": { "type": ["string", "null"] },
              "aliases": { "type": "array", "items": { "type": "string" } },
              "confidence": { "type": "integer", "minimum": 0, "maximum": 100 }
            }
          }
        }
      }
    }
    """.strip()

    _upsert_llm_schema(conn, "schema_article_enrich_products_v1", "Article Enrich Products", "v1", schema_article_products)
    _upsert_llm_schema(conn, "schema_cve_enrich_products_v1", "CVE Enrich Products", "v1", schema_cve_products)
    _upsert_llm_schema(conn, "schema_threat_actors_v1", "Threat Actors", "v1", schema_threat_actors)

    _upsert_llm_prompt(
        conn,
        "prompt_article_enrich_products_v1",
        "Article Enrich Products",
        "v2",
        "\n".join(
            [
                "Extract the main affected vendor/product pair from the article content.",
                "Return JSON only.",
                "",
                "Rules:",
                "- Output must be: {\"items\":[{\"vendor\":\"...\",\"product\":\"...\"}]}",
                "- Use the article title, summary, content excerpt, and any linked CVE/product hints supplied in the input.",
                "- Vendor is the organization, project, or platform that is the subject of the article or owns the affected product.",
                "- For security news, prefer the real vendor or victim organization over generic wrappers like \"plugin\", \"service\", or \"platform\".",
                "- For new product announcements, vendor is the company or project making the product and product is the launched product or feature name.",
                "- For vulnerabilities and breaches, vendor is the affected organization or software vendor, and product is the named product/service/platform if one is explicit.",
                "- If the article is clearly about a WordPress plugin or extension, use vendor=WordPress and product=<named plugin/project> unless the author or maintainer is explicitly named.",
                "- If a standard English brand/transliteration is obvious from non-Latin text, use the English form.",
                "- Do not set product to generic wrapper words such as plugin, extension, add-on, module, service, or platform unless that wrapper is the actual proper name.",
                "- If vendor or product is not reasonably identifiable from the article and hints, return an empty items list.",
                "- Prefer the shortest canonical names that still clearly identify the vendor and product.",
                "- Do not include tags, categories, NIST, or commentary.",
                "- Do not hallucinate.",
            ]
        ),
        "{{input}}",
        "Article vendor/product extraction with article and CVE hints.",
    )
    _upsert_llm_prompt(
        conn,
        "prompt_cve_enrich_products_v1",
        "CVE Enrich Products",
        "v1",
        "\n".join(
            [
                "Extract affected vendor/product/version from CVE text.",
                "Return JSON only.",
                "",
                "Rules:",
                "- Output must be: {\"items\":[{\"vendor\":\"...\",\"product\":\"...\",\"versions\":[\"...\"]}]}",
                "- versions must be [] if none. Do not guess.",
                "- If vendor or product is not explicit, return an empty items list.",
                "- product MUST be explicit; omit items without a clear product.",
                "- Do not include tags, categories, NIST, or commentary.",
                "- Do not hallucinate.",
            ]
        ),
        "{{input}}",
        "Strict JSON-only vendor/product extraction for CVEs.",
    )
    _upsert_llm_prompt(
        conn,
        "prompt_threat_actor_extract_v1",
        "Threat Actor Extraction",
        "v1",
        "\n".join(
            [
                "Extract threat actors (APTs, crimeware groups, nation-state actors) from the input.",
                "Return JSON only.",
                "",
                "Output must be:",
                "{\"items\":[{\"name\":\"...\",\"type\":\"apt|crimeware|nation_state|unknown\",\"country\":\"..\",\"aliases\":[\"...\"],\"confidence\":0-100}]}",
                "",
                "Rules:",
                "- Use type 'unknown' if unclear.",
                "- country may be null.",
                "- aliases must be [] if none.",
                "- If no specific actor is named, return an empty items list.",
                "- Do not add commentary.",
            ]
        ),
        "{{input}}",
        "Strict JSON-only threat actor extraction.",
    )

    _update_stage_profile_prompt_schema(
        conn,
        "article_enrich_products",
        "prompt_article_enrich_products_v1",
        "schema_article_enrich_products_v1",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "cve_enrich_products",
        "prompt_cve_enrich_products_v1",
        "schema_cve_enrich_products_v1",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "article_enrich_threat_actors",
        "prompt_threat_actor_extract_v1",
        "schema_threat_actors_v1",
    )


def _migrate_article_enrich_prompt(conn) -> None:
    if not _table_exists(conn, "llm_prompts"):
        return
    _upsert_llm_prompt(
        conn,
        "prompt_article_enrich_products_v1",
        "Article Enrich Products",
        "v2",
        "\n".join(
            [
                "Extract the main affected vendor/product pair from the article content.",
                "Return JSON only.",
                "",
                "Rules:",
                "- Output must be: {\"items\":[{\"vendor\":\"...\",\"product\":\"...\"}]}",
                "- Use the article title, summary, content excerpt, and any linked CVE/product hints supplied in the input.",
                "- Vendor is the organization, project, or platform that is the subject of the article or owns the affected product.",
                "- For security news, prefer the real vendor or victim organization over generic wrappers like \"plugin\", \"service\", or \"platform\".",
                "- For new product announcements, vendor is the company or project making the product and product is the launched product or feature name.",
                "- For vulnerabilities and breaches, vendor is the affected organization or software vendor, and product is the named product/service/platform if one is explicit.",
                "- If the article is clearly about a WordPress plugin or extension, use vendor=WordPress and product=<named plugin/project> unless the author or maintainer is explicitly named.",
                "- If a standard English brand/transliteration is obvious from non-Latin text, use the English form.",
                "- Do not set product to generic wrapper words such as plugin, extension, add-on, module, service, or platform unless that wrapper is the actual proper name.",
                "- If vendor or product is not reasonably identifiable from the article and hints, return an empty items list.",
                "- Prefer the shortest canonical names that still clearly identify the vendor and product.",
                "- Do not include tags, categories, NIST, or commentary.",
                "- Do not hallucinate.",
            ]
        ),
        "{{input}}",
        "Article vendor/product extraction with article and CVE hints.",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "cve_enrich_threat_actors",
        "prompt_threat_actor_extract_v1",
        "schema_threat_actors_v1",
    )


def _migrate_llm_event_classify_prompts(conn) -> None:
    if not (_table_exists(conn, "llm_prompts") and _table_exists(conn, "llm_schemas")):
        return
    _migrate_llm_vendor_product_prompts(conn)
    schema_event_classify = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["is_event", "event_type", "victim", "headline", "summary", "confidence"],
      "properties": {
        "is_event": { "type": "boolean" },
        "event_type": { "type": "string" },
        "victim": { "type": "string" },
        "headline": { "type": "string" },
        "summary": { "type": "string" },
        "confidence": { "type": "integer", "minimum": 0, "maximum": 100 }
      }
    }
    """.strip()
    _upsert_llm_schema(
        conn,
        "schema_event_classify_v1",
        "Event Classify",
        "v1",
        schema_event_classify,
    )
    _upsert_llm_prompt(
        conn,
        "prompt_event_classify_v1",
        "Event Classify",
        "v1",
        "\n".join(
            [
                "Classify whether the article describes a cybersecurity incident/event.",
                "Return JSON only.",
                "",
                "Output must be:",
                "{\"is_event\":true|false,\"event_type\":\"...\",\"victim\":\"...\",\"headline\":\"...\",\"summary\":\"...\",\"confidence\":0-100}",
                "",
                "Rules:",
                "- If not an event, set is_event=false and leave other fields empty strings.",
                "- Use event_type values like: breach, ransomware, intrusion, ddos, malware_campaign, exploit_in_the_wild, advisory, vuln_disclosure, outage, other.",
                "- victim should be the primary affected organization/entity if explicit.",
                "- Do not invent victims or event types.",
                "- summary should be 1-2 concise sentences.",
            ]
        ),
        "{{input}}",
        "Strict JSON-only event classification.",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "derive_events_from_articles",
        "prompt_event_classify_v1",
        "schema_event_classify_v1",
    )


def _migrate_llm_event_classify_prompts_v2(conn) -> None:
    if not (_table_exists(conn, "llm_prompts") and _table_exists(conn, "llm_schemas")):
        return
    schema_event_classify = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["is_event", "event_type", "victim", "headline", "summary", "confidence", "what_compromised", "incident_date"],
      "properties": {
        "is_event": { "type": "boolean" },
        "event_type": { "type": "string", "enum": ["breach", "ransomware", "compromise", "active_exploitation", "ddos", "outage", "other"] },
        "victim": { "type": "string" },
        "headline": { "type": "string" },
        "summary": { "type": "string" },
        "what_compromised": { "type": "string" },
        "incident_date": { "type": "string" },
        "confidence": { "type": "integer", "minimum": 0, "maximum": 100 }
      }
    }
    """.strip()
    _upsert_llm_schema(
        conn,
        "schema_event_classify_v2",
        "Event Classify",
        "v2",
        schema_event_classify,
    )
    _upsert_llm_prompt(
        conn,
        "prompt_event_classify_v2",
        "Event Classify",
        "v2",
        "\n".join(
            [
                "Classify whether the article describes an actionable cybersecurity incident event.",
                "Return JSON only.",
                "",
                "Output must be:",
                "{\"is_event\":true|false,\"event_type\":\"...\",\"victim\":\"...\",\"headline\":\"...\",\"summary\":\"...\",\"what_compromised\":\"...\",\"incident_date\":\"YYYY-MM-DD|unknown\",\"confidence\":0-100}",
                "",
                "Rules:",
                "- is_event must be false for research, funding, policy, guidance, predictions, or generic threat commentary.",
                "- event_type must be one of: breach, ransomware, compromise, active_exploitation, ddos, outage, other.",
                "- victim must be a concrete impacted organization/entity; otherwise is_event=false.",
                "- what_compromised must briefly state impacted data/systems; otherwise is_event=false.",
                "- incident_date must be YYYY-MM-DD if explicit, otherwise 'unknown'.",
                "- Do not invent details.",
            ]
        ),
        "{{input}}",
        "Strict JSON-only actionable incident classification.",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "derive_events_from_articles",
        "prompt_event_classify_v2",
        "schema_event_classify_v2",
    )


def _migrate_llm_event_classify_prompts_v3(conn) -> None:
    if not (
        _table_exists(conn, "llm_prompts")
        and _table_exists(conn, "llm_schemas")
        and _table_exists(conn, "pipeline_stage_config")
    ):
        return
    _upsert_llm_prompt(
        conn,
        "prompt_event_classify_v3",
        "Event Classify",
        "v3",
        "\n".join(
            [
                "Classify whether the article describes an actionable cybersecurity incident event.",
                "Return JSON only.",
                "",
                "Output must be:",
                '{"is_event":true|false,"event_type":"...","victim":"...","headline":"...","summary":"...","what_compromised":"...","incident_date":"YYYY-MM-DD|unknown","confidence":0-100}',
                "",
                "Rules:",
                "- is_event must be false for research, funding, policy, guidance, predictions, generic threat commentary, lawsuits, regulatory investigations, fines, or compliance actions that do not describe an actual cyber incident.",
                "- A breach of a law, regulation, contract, duty, privacy rule, or policy is not a cybersecurity breach.",
                "- Mishandling, retaining, collecting, or processing data unlawfully is not a cybersecurity breach unless the article separately establishes unauthorized access, disclosure, theft, exfiltration, compromise, encryption, or operational disruption.",
                "- A fine imposed after a real cyber incident may still be an event only when the underlying unauthorized access, disclosure, theft, compromise, or disruption is explicit.",
                "- event_type must be one of: breach, ransomware, compromise, active_exploitation, ddos, outage, other.",
                "- victim must be the concrete organization or entity that suffered the cyber incident, not a company bringing a lawsuit or a regulator imposing a fine.",
                "- what_compromised must name data, systems, accounts, networks, or services affected by unauthorized activity; lawful collection or regulatory noncompliance alone does not qualify.",
                "- When is_event is false, set event_type to 'other', victim and what_compromised to 'not applicable', and incident_date to 'unknown'.",
                "- incident_date must be YYYY-MM-DD if explicit, otherwise 'unknown'.",
                "- Do not invent details.",
            ]
        ),
        "{{input}}",
        "Strict JSON-only actionable incident classification with regulatory-language exclusions.",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "derive_events_from_articles",
        "prompt_event_classify_v3",
        "schema_event_classify_v2",
    )


def _migrate_event_web_validator_profile(conn) -> bool:
    if not all(_table_exists(conn, table) for table in
               ("llm_prompts", "llm_schemas", "llm_profiles", "pipeline_stage_config")):
        return False
    schema_id = "schema_event_web_validate_v1"
    prompt_id = "prompt_event_web_validate_v1"
    profile_id = "profile_event_web_validate_v1"
    schema = {
        "type": "object", "additionalProperties": False,
        "required": ["related", "confidence", "matched_facts", "contradictions", "rationale"],
        "properties": {
            "related": {"type": "boolean"},
            "confidence": {"type": "number", "minimum": 0, "maximum": 1},
            "matched_facts": {"type": "array", "items": {"type": "string"}},
            "contradictions": {"type": "array", "items": {"type": "string"}},
            "rationale": {"type": "string"},
        },
    }
    _upsert_llm_schema(conn, schema_id, "Event Source Validation", "v1",
                       json.dumps(schema, sort_keys=True))
    _upsert_llm_prompt(
        conn, prompt_id, "Event Source Validation", "v1",
        "Decide whether two reports describe the same single cyber incident. "
        "Do not summarize the article. Return only the requested JSON fields. "
        "Match the affected victim, systems or data, mechanism, and incident timeline. "
        "A later update, corrected total, rounded figure, or reporting date can describe "
        "the same incident. Put only facts proving a different incident in contradictions. "
        "If the evidence is insufficient, set related=false and explain why. "
        "Never invent matching facts.",
        "{{input}}", "Strict same-incident validation for article-to-Event correlation.",
    )
    base = conn.execute(
        """SELECT p.primary_provider_id,p.primary_model_id
           FROM pipeline_stage_config s JOIN llm_profiles p ON p.id=s.profile_id
           WHERE s.stage_name='derive_events_from_articles' AND p.is_enabled=1"""
    ).fetchone()
    if not base:
        return False
    now = utc_now_iso()
    conn.execute(
        """INSERT INTO llm_profiles
           (id,name,primary_provider_id,primary_model_id,prompt_id,schema_id,
            params_json,fallback_json,is_enabled,created_at,updated_at)
           VALUES (%s,%s,%s,%s,%s,%s,NULL,NULL,1,%s,%s)
           ON CONFLICT(id) DO NOTHING""",
        (profile_id, "Event Source Validation", base[0], base[1],
         prompt_id, schema_id, now, now),
    )
    conn.execute(
        """INSERT INTO pipeline_stage_config(stage_name,profile_id,rules_json,updated_at)
           VALUES ('event_web_validate',%s,NULL,%s)
           ON CONFLICT(stage_name) DO NOTHING""",
        (profile_id, now),
    )
    return True


def _migrate_daily_briefs(conn) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS daily_briefs (
            brief_day TEXT PRIMARY KEY,
            profile_id TEXT NULL,
            tldr_json TEXT NULL,
            highlights_json TEXT NULL,
            families_json TEXT NULL,
            urls_json TEXT NULL,
            topics_json TEXT NULL,
            meta_json TEXT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    if _table_exists(conn, "llm_schemas"):
        _migrate_daily_brief_schemas(conn)


def _migrate_daily_brief_schemas(conn) -> None:
    schema_cluster = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["topics", "article_topics"],
      "properties": {
        "topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["topic_key", "label"],
            "properties": {
              "topic_key": {"type": "string"},
              "label": {"type": "string"},
              "importance": {"type": ["number", "integer"]},
              "confidence": {"type": ["number", "integer"]},
              "why": {"type": "string"}
            }
          }
        },
        "article_topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["id", "topic_key"],
            "properties": {
              "id": {"type": ["integer", "string"]},
              "topic_key": {"type": "string"},
              "confidence": {"type": ["number", "integer"]}
            }
          }
        }
      }
    }
    """.strip()
    schema_summarize = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["topics"],
      "properties": {
        "topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["topic_key", "topic_tldr", "topic_summary", "recommended_actions"],
            "properties": {
              "topic_key": {"type": "string"},
              "topic_tldr": {"type": "array", "items": {"type": "string"}},
              "topic_summary": {"type": "string"},
              "recommended_actions": {"type": "array", "items": {"type": "string"}},
              "uncertainty": {"type": ["string", "null"]}
            }
          }
        }
      }
    }
    """.strip()
    schema_map = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["topics"],
      "properties": {
        "topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["topic_key", "families"],
            "properties": {
              "topic_key": {"type": "string"},
              "families": {
                "type": "array",
                "items": {
                  "type": "object",
                  "additionalProperties": false,
                  "required": ["family"],
                  "properties": {
                    "family": {"type": "string"},
                    "title": {"type": "string"},
                    "justification": {"type": "string"}
                  }
                }
              }
            }
          }
        }
      }
    }
    """.strip()
    schema_overall = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["tldr_overall", "highlights_reel", "recommended_actions_overall"],
      "properties": {
        "tldr_overall": {"type": "array", "items": {"type": "string"}},
        "highlights_reel": {"type": "string"},
        "recommended_actions_overall": {"type": "array", "items": {"type": "string"}}
      }
    }
    """.strip()
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_cluster_topics_v1",
        "Daily Brief Topic Clustering",
        "v1",
        schema_cluster,
    )
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_summarize_topics_v1",
        "Daily Brief Topic Synthesis",
        "v1",
        schema_summarize,
    )
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_map_nist_v1",
        "Daily Brief NIST Mapping",
        "v1",
        schema_map,
    )
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_overall_v1",
        "Daily Brief Overall Synthesis",
        "v1",
        schema_overall,
    )


def _migrate_daily_brief_prompt_updates(conn) -> None:
    if not (_table_exists(conn, "llm_prompts") and _table_exists(conn, "llm_schemas")):
        return
    schema_cluster = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["topics", "article_topics"],
      "properties": {
        "topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["topic_key", "label", "topic_type", "importance", "confidence", "why"],
            "properties": {
              "topic_key": {"type": "string"},
              "label": {"type": "string"},
              "topic_type": {"type": "string"},
              "importance": {"type": "number"},
              "confidence": {"type": "number"},
              "why": {"type": "string"}
            }
          }
        },
        "article_topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["id", "topic_key", "confidence"],
            "properties": {
              "id": {"type": "number"},
              "topic_key": {"type": "string"},
              "confidence": {"type": "number"}
            }
          }
        }
      }
    }
    """.strip()
    schema_summarize = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["topics"],
      "properties": {
        "topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": [
              "topic_key",
              "topic_tldr",
              "what_happened",
              "why_today",
              "attack_surface",
              "likely_impact",
              "observed_tactics",
              "immediate_checks",
              "mitigations",
              "caveats"
            ],
            "properties": {
              "topic_key": {"type": "string"},
              "topic_tldr": {"type": "array", "items": {"type": "string"}},
              "what_happened": {"type": "string"},
              "why_today": {"type": "string"},
              "attack_surface": {"type": "string"},
              "likely_impact": {"type": "string"},
              "observed_tactics": {"type": "array", "items": {"type": "string"}},
              "immediate_checks": {"type": "array", "items": {"type": "string"}},
              "mitigations": {"type": "array", "items": {"type": "string"}},
              "caveats": {"type": "array", "items": {"type": "string"}},
              "detection_iocs": {"type": "array", "items": {"type": "string"}}
            }
          }
        }
      }
    }
    """.strip()
    schema_map = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["topics"],
      "properties": {
        "topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["topic_key", "families"],
            "properties": {
              "topic_key": {"type": "string"},
              "families": {
                "type": "array",
                "items": {
                  "type": "object",
                  "additionalProperties": false,
                  "required": ["family", "title", "justification"],
                  "properties": {
                    "family": {"type": "string"},
                    "title": {"type": "string"},
                    "justification": {"type": "string"}
                  }
                }
              }
            }
          }
        }
      }
    }
    """.strip()
    schema_overall = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["tldr_narrative", "technical_synthesis", "key_items", "recommended_actions_overall"],
      "properties": {
        "tldr_narrative": {"type": "string"},
        "technical_synthesis": {"type": "string"},
        "key_items": {"type": "array", "items": {"type": "string"}},
        "recommended_actions_overall": {"type": "array", "items": {"type": "string"}},
        "tldr_overall": {"type": "string"},
        "highlights_reel": {"type": "string"}
      }
    }
    """.strip()
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_cluster_topics_v2",
        "Daily Brief Topic Clustering",
        "v2",
        schema_cluster,
    )
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_summarize_topics_v2",
        "Daily Brief Topic Synthesis",
        "v2",
        schema_summarize,
    )
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_map_nist_v2",
        "Daily Brief NIST Mapping",
        "v2",
        schema_map,
    )
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_overall_v2",
        "Daily Brief Overall Synthesis",
        "v2",
        schema_overall,
    )

    system_common = (
        "You are a senior security analyst. Output strict JSON only. "
        "No markdown, no code fences, no extra keys."
    )
    cluster_user = """
You will receive JSON input in {{input}} with articles.
Cluster articles into operationally meaningful topics.
Rules:
- Merge near-duplicates aggressively.
- Do not create topics from navigation, categories, or URLs.
- topic_key must be stable, lowercase, and machine-safe.
- topic_type must be one of: operational, campaign, vulnerability, misconfiguration, research, policy, contextual.
Return JSON only with this shape:
{
  "topics": [
    {
      "topic_key": "stable_machine_key",
      "label": "Human readable topic name",
      "topic_type": "operational",
      "importance": 0.9,
      "confidence": 1.0,
      "why": "Why this topic matters today"
    }
  ],
  "article_topics": [
    { "id": 123, "topic_key": "stable_machine_key", "confidence": 1.0 }
  ]
}
""".strip()
    summarize_user = """
You will receive JSON input in {{input}} with topics and contributing articles.
Write analyst-grade, technical summaries. No hype, no marketing, no generic advice.
Each topic must include: what_happened, why_today, attack_surface, likely_impact,
observed_tactics, immediate_checks, mitigations, caveats, and topic_tldr.
Return JSON only with this shape:
{
  "topics": [
    {
      "topic_key": "stable_machine_key",
      "topic_tldr": ["One-sentence technical takeaway"],
      "what_happened": "...",
      "why_today": "...",
      "attack_surface": "...",
      "likely_impact": "...",
      "observed_tactics": ["..."],
      "immediate_checks": ["..."],
      "mitigations": ["..."],
      "caveats": ["..."]
    }
  ]
}
""".strip()
    map_user = """
You will receive JSON input in {{input}} with topics and summaries.
Map each topic to NIST 800-53 families that meaningfully apply.
Include justification tied to the topic mechanics. Do not over-assign families.
Return JSON only with this shape:
{
  "topics": [
    {
      "topic_key": "stable_machine_key",
      "families": [
        {
          "family": "CM",
          "title": "Configuration Management",
          "justification": "Why this control family applies"
        }
      ]
    }
  ]
}
""".strip()
    overall_user = """
You will receive JSON input in {{input}} with synthesized topics.
Write a narrative daily brief for senior practitioners.
Output JSON only with:
- tldr_narrative: 4–7 sentence paragraph covering the whole day
- technical_synthesis: 1–2 short paragraphs, operational focus
- key_items: 4–8 concise bullets
- recommended_actions_overall: concrete, prioritized actions
Also include tldr_overall and highlights_reel for backward compatibility:
  tldr_overall = tldr_narrative
  highlights_reel = technical_synthesis
Shape:
{
  "tldr_narrative": "...",
  "technical_synthesis": "...",
  "key_items": ["..."],
  "recommended_actions_overall": ["..."],
  "tldr_overall": "...",
  "highlights_reel": "..."
}
""".strip()

    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_cluster_topics_v2",
        "Daily Brief Topic Clustering",
        "v2",
        system_common,
        cluster_user,
        "Cluster articles into operational topics; JSON only.",
    )
    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_summarize_topics_v2",
        "Daily Brief Topic Synthesis",
        "v2",
        system_common,
        summarize_user,
        "Technical topic summaries; JSON only.",
    )
    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_map_nist_v2",
        "Daily Brief NIST Mapping",
        "v2",
        system_common,
        map_user,
        "Map topics to NIST families with justification; JSON only.",
    )
    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_overall_v2",
        "Daily Brief Overall Synthesis",
        "v2",
        system_common,
        overall_user,
        "Narrative daily synthesis; JSON only.",
    )

    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_cluster_topics",
        "prompt_daily_brief_cluster_topics_v2",
        "schema_daily_brief_cluster_topics_v2",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_summarize_topics",
        "prompt_daily_brief_summarize_topics_v2",
        "schema_daily_brief_summarize_topics_v2",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_map_nist_families",
        "prompt_daily_brief_map_nist_v2",
        "schema_daily_brief_map_nist_v2",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_overall_synthesis",
        "prompt_daily_brief_overall_v2",
        "schema_daily_brief_overall_v2",
    )


def _migrate_daily_brief_prompt_updates_v3(conn) -> None:
    if not (_table_exists(conn, "llm_prompts") and _table_exists(conn, "llm_schemas")):
        return
    schema_cluster = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["topics", "article_topics"],
      "properties": {
        "topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["topic_key", "label", "topic_type", "importance", "confidence", "why"],
            "properties": {
              "topic_key": {"type": "string"},
              "label": {"type": "string"},
              "topic_type": {"type": "string"},
              "importance": {"type": "number"},
              "confidence": {"type": "number"},
              "why": {"type": "string"},
              "anchors": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                  "cves": {"type": "array", "items": {"type": "string"}},
                  "actors": {"type": "array", "items": {"type": "string"}},
                  "products": {"type": "array", "items": {"type": "string"}},
                  "orgs": {"type": "array", "items": {"type": "string"}},
                  "keywords": {"type": "array", "items": {"type": "string"}}
                }
              }
            }
          }
        },
        "article_topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["id", "topic_key", "confidence"],
            "properties": {
              "id": {"type": "number"},
              "topic_key": {"type": "string"},
              "confidence": {"type": "number"}
            }
          }
        }
      }
    }
    """.strip()
    schema_summarize = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["topics"],
      "properties": {
        "topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": [
              "topic_key",
              "topic_tldr",
              "what_happened",
              "why_today",
              "attack_surface",
              "likely_impact",
              "observed_tactics",
              "immediate_checks",
              "mitigations",
              "caveats",
              "evidence"
            ],
            "properties": {
              "topic_key": {"type": "string"},
              "topic_tldr": {"type": "array", "items": {"type": "string"}},
              "what_happened": {"type": "string"},
              "why_today": {"type": "string"},
              "attack_surface": {"type": "string"},
              "likely_impact": {"type": "string"},
              "observed_tactics": {"type": "array", "items": {"type": "string"}},
              "immediate_checks": {"type": "array", "items": {"type": "string"}},
              "mitigations": {"type": "array", "items": {"type": "string"}},
              "caveats": {"type": "array", "items": {"type": "string"}},
              "iocs_or_detection": {"type": "array", "items": {"type": "string"}},
              "evidence": {
                "type": "object",
                "additionalProperties": false,
                "required": ["article_ids", "concrete_facts"],
                "properties": {
                  "article_ids": {"type": "array", "items": {"type": "integer"}},
                  "concrete_facts": {"type": "array", "items": {"type": "string"}}
                }
              }
            }
          }
        }
      }
    }
    """.strip()
    schema_map = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["topics"],
      "properties": {
        "topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["topic_key", "families"],
            "properties": {
              "topic_key": {"type": "string"},
              "families": {
                "type": "array",
                "items": {
                  "type": "object",
                  "additionalProperties": false,
                  "required": ["family", "title", "justification"],
                  "properties": {
                    "family": {"type": "string"},
                    "title": {"type": "string"},
                    "justification": {"type": "string"}
                  }
                }
              }
            }
          }
        }
      }
    }
    """.strip()
    schema_overall = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["tldr_narrative", "technical_synthesis", "key_items", "recommended_actions_overall", "links"],
      "properties": {
        "tldr_narrative": {"type": "string"},
        "technical_synthesis": {"type": "string"},
        "key_items": {"type": "array", "items": {"type": "string"}},
        "recommended_actions_overall": {"type": "array", "items": {"type": "string"}},
        "tldr_overall": {"type": "string"},
        "highlights_reel": {"type": "string"},
        "links": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["topic_key", "label", "articles"],
            "properties": {
              "topic_key": {"type": "string"},
              "label": {"type": "string"},
              "articles": {
                "type": "array",
                "items": {
                  "type": "object",
                  "additionalProperties": false,
                  "required": ["title", "url", "source", "article_id"],
                  "properties": {
                    "title": {"type": "string"},
                    "url": {"type": "string"},
                    "source": {"type": "string"},
                    "article_id": {"type": "integer"}
                  }
                }
              }
            }
          }
        }
      }
    }
    """.strip()
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_cluster_topics_v3",
        "Daily Brief Topic Clustering",
        "v3",
        schema_cluster,
    )
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_summarize_topics_v3",
        "Daily Brief Topic Synthesis",
        "v3",
        schema_summarize,
    )
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_map_nist_v3",
        "Daily Brief NIST Mapping",
        "v3",
        schema_map,
    )
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_overall_v3",
        "Daily Brief Overall Synthesis",
        "v3",
        schema_overall,
    )

    system_common = (
        "You are a senior security analyst. Output strict JSON only. "
        "No markdown, no code fences, no extra keys."
    )
    cluster_user = """
You will receive JSON input in {{input}} with articles.
Cluster articles into operationally meaningful topics.
Rules:
- Merge near-duplicates aggressively. Target 8–15 topics (hard cap 20).
- Each topic must be grounded in at least one article. Do NOT invent facts.
- Do not create topics from navigation, categories, URLs, or marketing content.
- Exclude webinars, sponsored/promotional content, or opinion pieces. If uncertain, mark topic_type="contextual" with importance <=0.2.
- topic_key must be stable, lowercase, and machine-safe. Prefer: cve:CVE-YYYY-NNNN, campaign:slug, incident:slug, misconfig:slug, supplychain:slug.
- article_topics must be many-to-one; do NOT create one-off topics unless absolutely necessary.
- Each topic's "why" must cite concrete anchors (CVE/actor/product/vector/impact) present in the input.
Return JSON only with this shape:
{
  "topics": [
    {
      "topic_key": "stable_machine_key",
      "label": "Human readable topic name",
      "topic_type": "operational",
      "importance": 0.9,
      "confidence": 1.0,
      "why": "Why this topic matters today (cite concrete anchors like CVE, actor, product, vector, impact)",
      "anchors": {
        "cves": ["CVE-2025-1234"],
        "actors": ["Example actor"],
        "products": ["Product"],
        "orgs": ["Org"],
        "keywords": ["vector", "impact"]
      }
    }
  ],
  "article_topics": [
    { "id": 123, "topic_key": "stable_machine_key", "confidence": 1.0 }
  ]
}
""".strip()
    summarize_user = """
You will receive JSON input in {{input}} with topics and contributing articles.
Write analyst-grade, technical summaries. No hype, no marketing, no generic advice.
ONLY use facts present in the input; if not stated, say "unknown" and add to caveats.
Each topic must include: what_happened, why_today, attack_surface, likely_impact,
observed_tactics, iocs_or_detection, immediate_checks, mitigations, caveats, topic_tldr.
Add evidence with article_ids and concrete_facts that are explicitly present in the input.
Concrete facts must be short anchors (CVE, actor, product, vector, impact, timeframe).
Return JSON only with this shape:
{
  "topics": [
    {
      "topic_key": "stable_machine_key",
      "topic_tldr": ["One-sentence technical takeaway"],
      "what_happened": "...",
      "why_today": "...",
      "attack_surface": "...",
      "likely_impact": "...",
      "observed_tactics": ["..."],
      "iocs_or_detection": ["..."],
      "immediate_checks": ["..."],
      "mitigations": ["..."],
      "caveats": ["..."],
      "evidence": {
        "article_ids": [123, 456],
        "concrete_facts": ["CVE-2025-1234", "Actor X", "Affected Product Y"]
      }
    }
  ]
}
""".strip()
    map_user = """
You will receive JSON input in {{input}} with topics and summaries.
Map each topic to NIST 800-53 families that meaningfully apply.
Include justification tied to topic anchors. Do not over-assign families.
Return JSON only with this shape:
{
  "topics": [
    {
      "topic_key": "stable_machine_key",
      "families": [
        {
          "family": "CM",
          "title": "Configuration Management",
          "justification": "Why this control family applies"
        }
      ]
    }
  ]
}
""".strip()
    overall_user = """
You will receive JSON input in {{input}} with synthesized topics and mappings.
Write a grounded, technical daily brief. DO NOT BE GENERIC.
Only use facts present in the input; if not stated, say "unknown".
Output JSON only with:
- tldr_narrative: 8–12 sentences, mention top 3–6 topics with concrete anchors
- technical_synthesis: 2–3 short paragraphs, cite repeated mechanisms/patterns and 4–8 anchors
- key_items: 5–10 bullets, each with at least one concrete anchor
- recommended_actions_overall: 6–10 prioritized actions, each with "(topics: ...)" listing related topic_keys
- links: grouped articles by topic with title/url/source/article_id
Also include tldr_overall and highlights_reel for backward compatibility:
  tldr_overall = tldr_narrative
  highlights_reel = technical_synthesis
Shape:
{
  "tldr_narrative": "...",
  "technical_synthesis": "...",
  "key_items": ["..."],
  "recommended_actions_overall": ["..."],
  "tldr_overall": "...",
  "highlights_reel": "...",
  "links": [
    {
      "topic_key": "...",
      "label": "...",
      "articles": [
        {"title":"...","url":"...","source":"...","article_id":123}
      ]
    }
  ]
}
""".strip()

    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_cluster_topics_v3",
        "Daily Brief Topic Clustering",
        "v3",
        system_common,
        cluster_user,
        "Cluster articles into operational topics; JSON only.",
    )
    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_summarize_topics_v3",
        "Daily Brief Topic Synthesis",
        "v3",
        system_common,
        summarize_user,
        "Technical topic summaries; JSON only.",
    )
    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_map_nist_v3",
        "Daily Brief NIST Mapping",
        "v3",
        system_common,
        map_user,
        "Map topics to NIST families with justification; JSON only.",
    )
    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_overall_v3",
        "Daily Brief Overall Synthesis",
        "v3",
        system_common,
        overall_user,
        "Narrative daily synthesis; JSON only.",
    )

    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_cluster_topics",
        "prompt_daily_brief_cluster_topics_v3",
        "schema_daily_brief_cluster_topics_v3",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_summarize_topics",
        "prompt_daily_brief_summarize_topics_v3",
        "schema_daily_brief_summarize_topics_v3",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_map_nist_families",
        "prompt_daily_brief_map_nist_v3",
        "schema_daily_brief_map_nist_v3",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_overall_synthesis",
        "prompt_daily_brief_overall_v3",
        "schema_daily_brief_overall_v3",
    )


def _migrate_daily_brief_prompt_updates_v4(conn) -> None:
    if not (_table_exists(conn, "llm_prompts") and _table_exists(conn, "llm_schemas")):
        return
    schema_cluster = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["topics", "article_topics"],
      "properties": {
        "topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["topic_key", "label", "topic_type", "importance", "confidence", "why", "anchors"],
            "properties": {
              "topic_key": {"type": "string"},
              "label": {"type": "string"},
              "topic_type": {"type": "string"},
              "importance": {"type": "number"},
              "confidence": {"type": "number"},
              "why": {"type": "string"},
              "anchors": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                  "cves": {"type": "array", "items": {"type": "string"}},
                  "actors": {"type": "array", "items": {"type": "string"}},
                  "products": {"type": "array", "items": {"type": "string"}},
                  "orgs": {"type": "array", "items": {"type": "string"}},
                  "keywords": {"type": "array", "items": {"type": "string"}}
                }
              }
            }
          }
        },
        "article_topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["id", "topic_key", "confidence"],
            "properties": {
              "id": {"type": "number"},
              "topic_key": {"type": "string"},
              "confidence": {"type": "number"}
            }
          }
        }
      }
    }
    """.strip()
    schema_summarize = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["topics"],
      "properties": {
        "topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": [
              "topic_key",
              "topic_tldr",
              "what_happened",
              "why_today",
              "attack_surface",
              "likely_impact",
              "observed_tactics",
              "iocs_or_detection",
              "immediate_checks",
              "mitigations",
              "caveats"
            ],
            "properties": {
              "topic_key": {"type": "string"},
              "topic_tldr": {"type": "array", "items": {"type": "string"}},
              "what_happened": {"type": "string"},
              "why_today": {"type": "string"},
              "attack_surface": {"type": "string"},
              "likely_impact": {"type": "string"},
              "observed_tactics": {"type": "array", "items": {"type": "string"}},
              "iocs_or_detection": {"type": "array", "items": {"type": "string"}},
              "immediate_checks": {"type": "array", "items": {"type": "string"}},
              "mitigations": {"type": "array", "items": {"type": "string"}},
              "caveats": {"type": "array", "items": {"type": "string"}}
            }
          }
        }
      }
    }
    """.strip()
    schema_map = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["topics"],
      "properties": {
        "topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["topic_key", "families"],
            "properties": {
              "topic_key": {"type": "string"},
              "families": {
                "type": "array",
                "items": {
                  "type": "object",
                  "additionalProperties": false,
                  "required": ["family", "title", "justification"],
                  "properties": {
                    "family": {"type": "string"},
                    "title": {"type": "string"},
                    "justification": {"type": "string"}
                  }
                }
              }
            }
          }
        }
      }
    }
    """.strip()
    schema_overall = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["tldr_narrative", "technical_synthesis", "key_items", "recommended_actions_overall", "podcast_script"],
      "properties": {
        "tldr_narrative": {"type": "string"},
        "technical_synthesis": {"type": "string"},
        "key_items": {"type": "array", "items": {"type": "string"}},
        "recommended_actions_overall": {"type": "array", "items": {"type": "string"}},
        "podcast_script": {"type": "string"}
      }
    }
    """.strip()
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_cluster_topics_v4",
        "Daily Brief Topic Clustering",
        "v4",
        schema_cluster,
    )
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_summarize_topics_v4",
        "Daily Brief Topic Synthesis",
        "v4",
        schema_summarize,
    )
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_map_nist_v4",
        "Daily Brief NIST Mapping",
        "v4",
        schema_map,
    )
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_overall_v4",
        "Daily Brief Overall Synthesis",
        "v4",
        schema_overall,
    )

    system_common = (
        "You are a senior security analyst. Output strict JSON only. "
        "No markdown, no code fences, no extra keys."
    )
    cluster_user = """
You cluster cybersecurity news articles into a compact set of topics that deduplicate the day’s coverage. You must be specific, grounded in the provided articles, and output strict JSON only.

Input JSON: {{input}}

Input includes a JSON array of articles. Each article has:
- id (int), title (string), source_name (string), url (string), published_at (string)
- tags (array of strings), cves (array of strings), summary_text (string)

TASK
1) Create 8–20 topic clusters that best represent the day’s cyber news.
2) Deduplicate near-duplicates: multiple articles about the same CVE/campaign/vendor incident must map to one topic_key.
3) Prefer these topic_key styles (choose the best fit):
- "cve:CVE-YYYY-NNNNN" (if CVE present)
- "campaign:<slug>" (APT/campaign)
- "incident:<slug>" (breach/outage/arrest)
- "vuln:<product_slug>" (no CVE but clear product vuln)
- "research:<slug>" (analysis/guidance)
- "trend:<slug>" (broad trend, but keep rare)

RULES
- Use article tags and CVEs as strong signals.
- If a title is clearly non-security / off-topic, set a topic_key of "noise:<slug>" AND assign importance <= 0.2 so it can be dropped later.
- Importance: 1.0 = active exploitation / KEV / mass exploitation / major breach; 0.7 = serious vuln or high-impact incident; 0.4 = guidance/research; 0.2 = background/noise.
- Confidence is 0.5–1.0 based on how clearly the articles support it.

OUTPUT JSON SCHEMA (strict)
{
  "topics": [
    {
      "topic_key": "string",
      "label": "string",
      "topic_type": "operational|contextual|noise",
      "importance": 0.0-1.0,
      "confidence": 0.0-1.0,
      "why": "1-2 sentences grounded in the articles"
    }
  ],
  "article_topics": [
    { "id": 123, "topic_key": "string", "confidence": 0.0-1.0 }
  ]
}

Return JSON only.
""".strip()
    summarize_user = """
You are writing a technical daily cyber brief for practitioners. Be concrete and actionable. You must not invent facts. Use only what is supported by the provided articles. Output strict JSON only.

Input JSON: {{input}}

Input format:
{
  "topics": [...],
  "topic_articles": {
     "<topic_key>": [
        {
          "id": int,
          "title": string,
          "source_name": string,
          "url": string,
          "published_at": string,
          "tags": [string],
          "cves": [string],
          "summary_text": string
        }, ...
     ]
  }
}

TASK
For each topic:
- Produce a practitioner-grade brief that explains what happened, why it matters today, and what defenders should do next.
- If CVE is involved: include affected product/version if stated; exploit status if stated (active exploited, KEV, PoC, etc); and a detection hint.
- Avoid generic advice. Each action must be tied to THIS topic and include a rationale ("why now").
- Keep it concise but information-dense.

OUTPUT JSON SCHEMA (strict)
{
  "topics": [
    {
      "topic_key": "string",
      "topic_tldr": ["1 short bullet", "optional second bullet"],
      "what_happened": "3-6 sentences, specific",
      "why_today": "1-2 sentences",
      "attack_surface": "1-2 sentences",
      "likely_impact": "1-2 sentences",
      "observed_tactics": ["bullet", "..."],
      "iocs_or_detection": ["bullet", "..."],
      "immediate_checks": ["action - why now: ...", "..."],
      "mitigations": ["action - why now: ...", "..."],
      "caveats": ["uncertainty / missing info", "..."]
    }
  ]
}

QUALITY BAR
- If you cannot substantiate something from the summaries, say so in caveats.
- Prefer precise nouns: product names, components, auth flows, protocol names, misconfig types.
- Include at least one detection-oriented item per operational topic when possible.

Return JSON only.
""".strip()
    map_user = """
Map each topic to relevant NIST SP 800-53 Rev.5 control families. Be conservative and justify mappings. Output strict JSON only.

Input JSON: {{input}}
{
  "topics": [
    { "topic_key": "string", "label": "string", "topic_type": "string", "importance": number }
  ],
  "topic_summaries": {
    "<topic_key>": {
      "what_happened": "...",
      "attack_surface": "...",
      "immediate_checks": [...],
      "mitigations": [...]
    }
  }
}

TASK
For each topic_key, choose 1–3 NIST 800-53 families that best fit the defensive work implied by the topic.
Use only these families:
AC, AU, AT, CA, CM, CP, IA, IR, MA, MP, PE, PL, PM, PS, RA, SA, SC, SI, SR

OUTPUT JSON SCHEMA (strict)
{
  "topics": [
    {
      "topic_key": "string",
      "families": [
        { "family": "CM", "title": "Configuration Management", "justification": "1 sentence" }
      ]
    }
  ]
}

Return JSON only.
""".strip()
    overall_user = """
You synthesize a full-day technical cyber brief from per-topic summaries. It must read well as a narrative and include non-generic, justified actions. Output strict JSON only.

Input JSON: {{input}}
{
  "topics_ranked": [
    {
      "topic_key": "string",
      "label": "string",
      "importance": number,
      "topic_type": "string",
      "summary": {
        "topic_tldr": [...],
        "what_happened": "...",
        "why_today": "...",
        "immediate_checks": [...],
        "mitigations": [...]
      },
      "families": ["AC","IR"]
    }
  ],
  "links": [
    { "title":"...", "url":"...", "source_name":"...", "summary_text":"..." }
  ]
}

TASK
Write:
1) TLDR (Narrative): 1–2 paragraphs that summarize the DAY (not just 4 bullets). Must connect topics, note clusters (e.g., “supply chain + identity + KEV”), and name the top 2–4 concrete items (CVE, product, actor, incident).
2) Technical Synthesis: 1–2 paragraphs with technical emphasis (attack surfaces, common failure modes, what defenders should instrument/validate).
3) Key Items: 5–8 bullets, each concrete.
4) Recommended Actions: 6–10 bullets that are NOT generic. Each must include “why now:” and reference which topic_key(s) it applies to.
5) Podcast script: 150–400 words, spoken-friendly, technical but clear. Intro + 3–5 segments + close. Mention at least 2 CVEs/products/actors and at least 2 defensive actions with rationale.

OUTPUT JSON SCHEMA (strict)
{
  "tldr_narrative": "string",
  "technical_synthesis": "string",
  "key_items": ["string", "..."],
  "recommended_actions_overall": ["action (topics: <topic_key,...>) - why now: ...", "..."],
  "podcast_script": "string"
}

Return JSON only.
""".strip()

    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_cluster_topics_v4",
        "Daily Brief Topic Clustering",
        "v4",
        system_common,
        cluster_user,
        "Cluster articles into operational topics; JSON only.",
    )
    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_summarize_topics_v4",
        "Daily Brief Topic Synthesis",
        "v4",
        system_common,
        summarize_user,
        "Technical topic summaries; JSON only.",
    )
    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_map_nist_v4",
        "Daily Brief NIST Mapping",
        "v4",
        system_common,
        map_user,
        "Map topics to NIST families with justification; JSON only.",
    )
    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_overall_v4",
        "Daily Brief Overall Synthesis",
        "v4",
        system_common,
        overall_user,
        "Narrative daily synthesis; JSON only.",
    )

    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_cluster_topics",
        "prompt_daily_brief_cluster_topics_v4",
        "schema_daily_brief_cluster_topics_v4",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_summarize_topics",
        "prompt_daily_brief_summarize_topics_v4",
        "schema_daily_brief_summarize_topics_v4",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_map_nist_families",
        "prompt_daily_brief_map_nist_v4",
        "schema_daily_brief_map_nist_v4",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_overall_synthesis",
        "prompt_daily_brief_overall_v4",
        "schema_daily_brief_overall_v4",
    )
    for stage in (
        "daily_brief_cluster_topics",
        "daily_brief_summarize_topics",
        "daily_brief_map_nist_families",
        "daily_brief_overall_synthesis",
    ):
        _update_stage_profile_params(conn, stage, {"max_input_chars": 120000})


def _migrate_daily_brief_prompt_updates_v5(conn) -> None:
    if not (_table_exists(conn, "llm_prompts") and _table_exists(conn, "llm_schemas")):
        return
    schema_cluster = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["topics", "article_topics"],
      "properties": {
        "topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["topic_key", "label", "topic_type", "importance", "confidence", "why"],
            "properties": {
              "topic_key": {"type": "string"},
              "label": {"type": "string"},
              "topic_type": {"type": "string"},
              "importance": {"type": "number"},
              "confidence": {"type": "number"},
              "why": {"type": "string"}
            }
          }
        },
        "article_topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["id", "topic_key", "confidence"],
            "properties": {
              "id": {"type": "number"},
              "topic_key": {"type": "string"},
              "confidence": {"type": "number"}
            }
          }
        }
      }
    }
    """.strip()
    schema_summarize = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["topics"],
      "properties": {
        "topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["topic_key", "headline", "narrative", "key_facts", "evidence", "caveats"],
            "properties": {
              "topic_key": {"type": "string"},
              "headline": {"type": "string"},
              "narrative": {"type": "string"},
              "key_facts": {"type": "array", "items": {"type": "string"}},
              "evidence": {
                "type": "object",
                "additionalProperties": false,
                "required": ["article_ids", "concrete_facts"],
                "properties": {
                  "article_ids": {"type": "array", "items": {"type": "number"}},
                  "concrete_facts": {"type": "array", "items": {"type": "string"}}
                }
              },
              "caveats": {"type": "array", "items": {"type": "string"}}
            }
          }
        }
      }
    }
    """.strip()
    schema_map = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["families"],
      "properties": {
        "families": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["family_id", "family_title", "summary", "subtopics"],
            "properties": {
              "family_id": {"type": "string"},
              "family_title": {"type": "string"},
              "summary": {"type": "string"},
              "subtopics": {
                "type": "array",
                "items": {
                  "type": "object",
                  "additionalProperties": false,
                  "required": ["subtopic_id", "title", "severity", "narrative", "citations"],
                  "properties": {
                    "subtopic_id": {"type": "string"},
                    "title": {"type": "string"},
                    "severity": {"type": "string"},
                    "narrative": {"type": "string"},
                    "citations": {"type": "array", "items": {"type": "number"}}
                  }
                }
              }
            }
          }
        }
      }
    }
    """.strip()
    schema_overall = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["tldr", "technical_synthesis", "actions"],
      "properties": {
        "tldr": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["text", "citations"],
            "properties": {
              "text": {"type": "string"},
              "citations": {"type": "array", "items": {"type": "number"}}
            }
          }
        },
        "technical_synthesis": {
          "type": "object",
          "additionalProperties": false,
          "required": ["text", "citations"],
          "properties": {
            "text": {"type": "string"},
            "citations": {"type": "array", "items": {"type": "number"}}
          }
        },
        "actions": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["action", "why", "priority", "time_horizon", "citations"],
            "properties": {
              "action": {"type": "string"},
              "why": {"type": "string"},
              "priority": {"type": "string"},
              "time_horizon": {"type": "string"},
              "citations": {"type": "array", "items": {"type": "number"}}
            }
          }
        },
        "low_value": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["citation_id", "reason"],
            "properties": {
              "citation_id": {"type": "number"},
              "reason": {"type": "string"}
            }
          }
        }
      }
    }
    """.strip()

    _upsert_llm_schema(
        conn,
        "schema_daily_brief_cluster_topics_v5",
        "Daily Brief Topic Clustering",
        "v5",
        schema_cluster,
    )
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_summarize_topics_v5",
        "Daily Brief Topic Summaries",
        "v5",
        schema_summarize,
    )
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_map_nist_v5",
        "Daily Brief NIST Mapping",
        "v5",
        schema_map,
    )
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_overall_v5",
        "Daily Brief Overall Synthesis",
        "v5",
        schema_overall,
    )

    system_common = (
        "You are a senior cyber threat intelligence analyst. "
        "Output strict JSON only. No markdown, no code fences, no extra keys."
    )
    cluster_user = """
You cluster cybersecurity news articles into a compact set of topics that deduplicate the day’s coverage. You must be specific, grounded in the provided articles, and output strict JSON only.

Input JSON: {{input}}

Input includes a JSON array of articles. Each article has:
- id (int), citation_id (int), title (string), source_name (string), url (string), published_at (string)
- tags (array of strings), cves (array of strings), summary_text (string)

TASK
1) Create 8–20 topic clusters that best represent the day’s cyber news.
2) Deduplicate near-duplicates: multiple articles about the same CVE/campaign/vendor incident must map to one topic_key.
3) Prefer these topic_key styles (choose the best fit):
- "cve:CVE-YYYY-NNNNN" (if CVE present)
- "campaign:<slug>" (APT/campaign)
- "incident:<slug>" (breach/outage/arrest)
- "vuln:<product_slug>" (no CVE but clear product vuln)
- "research:<slug>" (analysis/guidance)
- "trend:<slug>" (broad trend, but keep rare)

RULES
- Use article tags and CVEs as strong signals.
- If a title is clearly non-security / off-topic, set a topic_key of "noise:<slug>" AND assign importance <= 0.2 so it can be dropped later.
- Importance: 1.0 = active exploitation / KEV / mass exploitation / major breach; 0.7 = serious vuln or high-impact incident; 0.4 = guidance/research; 0.2 = background/noise.
- Confidence is 0.5–1.0 based on how clearly the articles support it.

OUTPUT JSON SCHEMA (strict)
{
  "topics": [
    {
      "topic_key": "string",
      "label": "string",
      "topic_type": "operational|contextual|noise",
      "importance": 0.0-1.0,
      "confidence": 0.0-1.0,
      "why": "1-2 sentences grounded in the articles"
    }
  ],
  "article_topics": [
    { "id": 123, "topic_key": "string", "confidence": 0.0-1.0 }
  ]
}

Return JSON only.
""".strip()
    summarize_user = """
You are writing a technical daily cyber brief for practitioners. Be concrete and factual. You must not invent facts. Use only what is supported by the provided articles. Output strict JSON only.

Input JSON: {{input}}

Input format:
{
  "topics": [...],
  "topic_articles": {
     "<topic_key>": [
        {
          "id": int,
          "citation_id": int,
          "title": string,
          "source_name": string,
          "url": string,
          "published_at": string,
          "tags": [string],
          "cves": [string],
          "summary_text": string
        }, ...
     ]
  }
}

TASK
For each topic, write a concise analyst narrative that can be read aloud.
- Do NOT use checklist sections like “What happened / Attack surface / Mitigations”.
- Anchor the narrative to concrete details in the summaries and citation IDs.
- If key details are missing, say so explicitly in caveats. Do NOT invent.

OUTPUT JSON SCHEMA (strict)
{
  "topics": [
    {
      "topic_key": "string",
      "headline": "short analyst headline",
      "narrative": "2–5 sentences, grounded in evidence",
      "key_facts": ["short fact", "..."],
      "evidence": {
        "article_ids": [123, 456],
        "concrete_facts": ["fact with anchor", "..."]
      },
      "caveats": ["missing detail", "..."]
    }
  ]
}

QUALITY BAR
- Prefer precise nouns: product names, components, auth flows, protocol names, misconfig types.
- Avoid generic advice. This stage is about facts and narrative only.

Return JSON only.
""".strip()
    map_user = """
You map the day’s topics into NIST 800-53 families and write the family-level narrative and subtopics. Output strict JSON only.

Input JSON: {{input}}
{
  "topics": [...],
  "topic_summaries": {...},
  "topic_articles": {...},
  "citations": [
    { "id": 1, "title": "...", "source_name": "...", "url": "...", "summary": "..." }
  ]
}

TASK
- Families are the primary organization. Only include families that appear today.
- For each family:
  - family_id, family_title
  - summary paragraph with inline citations like (1)
  - subtopics: each with subtopic_id, title, severity (High|Medium|Low), narrative with inline citations, and citations array.
- Nearly all citations should be included in at least one family subtopic unless they are clearly low-value.

Use only these families:
AC, AU, AT, CA, CM, CP, IA, IR, MA, MP, PE, PL, PM, PS, PT, RA, SA, SC, SI, SR

OUTPUT JSON SCHEMA (strict)
{
  "families": [
    {
      "family_id": "CM",
      "family_title": "Configuration Management",
      "summary": "string",
      "subtopics": [
        {
          "subtopic_id": "stable_slug",
          "title": "string",
          "severity": "High|Medium|Low",
          "narrative": "string",
          "citations": [1, 2, 3]
        }
      ]
    }
  ]
}

Return JSON only.
""".strip()
    overall_user = """
You are writing a daily cyber threat intelligence brief for senior practitioners. The brief must read like a human analyst report and be suitable for spoken-word delivery. Output strict JSON only.

Input JSON: {{input}}
{
  "day": "YYYY-MM-DD",
  "topics": [...],
  "citations": [...],
  "families": [...]
}

OUTPUT STRUCTURE (strict)
1) TLDR: 5–7 bullets. Each bullet is “Read this because…”. Must include concrete identifiers and inline citations like (1)(2).
2) Technical Synthesis: 2–3 paragraphs. Succinct, anchored to concrete facts. Use inline citations.
3) Actions: 3–7 items. Each action must include WHAT, WHY, and WHEN/priority (P0/P1/P2 with time horizon). Each action must include citations.

RULES
- Do NOT produce outlines or checklists.
- Do NOT use generic advice. If you recommend an action, explain why it is urgent now and cite sources.
- Do NOT include raw URLs inline; links appear only in the citations list.
- Do NOT invent facts. If details are missing, acknowledge uncertainty.
- Inline citations must match the citations list IDs.

OUTPUT JSON SCHEMA (strict)
{
  "tldr": [
    { "text": "bullet text", "citations": [1,2] }
  ],
  "technical_synthesis": { "text": "string", "citations": [1,2,3] },
  "actions": [
    {
      "action": "imperative sentence",
      "why": "tight rationale tied to today’s items",
      "priority": "P0|P1|P2",
      "time_horizon": "0-24h|72h|7d|30d",
      "citations": [1,2]
    }
  ]
}

Return JSON only.
""".strip()

    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_cluster_topics_v5",
        "Daily Brief Topic Clustering",
        "v5",
        system_common,
        cluster_user,
        "Cluster articles into operational topics; JSON only.",
    )
    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_summarize_topics_v5",
        "Daily Brief Topic Summaries",
        "v5",
        system_common,
        summarize_user,
        "Analyst narratives per topic; JSON only.",
    )
    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_map_nist_v5",
        "Daily Brief NIST Mapping",
        "v5",
        system_common,
        map_user,
        "Map topics to NIST families with justification; JSON only.",
    )
    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_overall_v5",
        "Daily Brief Overall Synthesis",
        "v5",
        system_common,
        overall_user,
        "Narrative daily synthesis; JSON only.",
    )

    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_cluster_topics",
        "prompt_daily_brief_cluster_topics_v5",
        "schema_daily_brief_cluster_topics_v5",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_summarize_topics",
        "prompt_daily_brief_summarize_topics_v5",
        "schema_daily_brief_summarize_topics_v5",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_map_nist_families",
        "prompt_daily_brief_map_nist_v5",
        "schema_daily_brief_map_nist_v5",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_overall_synthesis",
        "prompt_daily_brief_overall_v5",
        "schema_daily_brief_overall_v5",
    )
    for stage in (
        "daily_brief_cluster_topics",
        "daily_brief_summarize_topics",
        "daily_brief_map_nist_families",
        "daily_brief_overall_synthesis",
    ):
        _update_stage_profile_params(conn, stage, {"max_input_chars": 120000})


def _migrate_daily_brief_prompt_updates_v6(conn) -> None:
    schema_cluster = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["topics", "article_topics"],
      "properties": {
        "topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["topic_key", "label", "topic_type", "importance", "confidence", "why"],
            "properties": {
              "topic_key": {"type": "string"},
              "label": {"type": "string"},
              "topic_type": {"type": "string"},
              "importance": {"type": "number"},
              "confidence": {"type": "number"},
              "why": {"type": "string"}
            }
          }
        },
        "article_topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["id", "topic_key", "confidence"],
            "properties": {
              "id": {"type": "number"},
              "topic_key": {"type": "string"},
              "confidence": {"type": "number"}
            }
          }
        }
      }
    }
    """.strip()
    schema_summarize = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["topics"],
      "properties": {
        "topics": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["topic_key", "headline", "narrative", "key_facts", "evidence", "caveats"],
            "properties": {
              "topic_key": {"type": "string"},
              "headline": {"type": "string"},
              "narrative": {"type": "string"},
              "key_facts": {"type": "array", "items": {"type": "string"}},
              "evidence": {
                "type": "object",
                "additionalProperties": false,
                "required": ["article_ids", "concrete_facts"],
                "properties": {
                  "article_ids": {"type": "array", "items": {"type": "number"}},
                  "concrete_facts": {"type": "array", "items": {"type": "string"}}
                }
              },
              "caveats": {"type": "array", "items": {"type": "string"}}
            }
          }
        }
      }
    }
    """.strip()
    schema_map = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["families"],
      "properties": {
        "families": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["family_id", "family_title", "summary", "subtopics"],
            "properties": {
              "family_id": {"type": "string"},
              "family_title": {"type": "string"},
              "summary": {"type": "string"},
              "subtopics": {
                "type": "array",
                "items": {
                  "type": "object",
                  "additionalProperties": false,
                  "required": ["subtopic_id", "title", "severity", "narrative", "citations"],
                  "properties": {
                    "subtopic_id": {"type": "string"},
                    "title": {"type": "string"},
                    "severity": {"type": "string"},
                    "narrative": {"type": "string"},
                    "citations": {"type": "array", "items": {"type": "number"}}
                  }
                }
              }
            }
          }
        }
      }
    }
    """.strip()
    schema_overall = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["tldr", "technical_synthesis", "actions"],
      "properties": {
        "tldr": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["text", "citations"],
            "properties": {
              "text": {"type": "string"},
              "citations": {"type": "array", "items": {"type": "number"}}
            }
          }
        },
        "technical_synthesis": {
          "type": "object",
          "additionalProperties": false,
          "required": ["text", "citations"],
          "properties": {
            "text": {"type": "string"},
            "citations": {"type": "array", "items": {"type": "number"}}
          }
        },
        "actions": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["action", "why", "priority", "time_horizon", "citations"],
            "properties": {
              "action": {"type": "string"},
              "why": {"type": "string"},
              "priority": {"type": "string"},
              "time_horizon": {"type": "string"},
              "citations": {"type": "array", "items": {"type": "number"}}
            }
          }
        },
        "low_value": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["citation_id", "reason"],
            "properties": {
              "citation_id": {"type": "number"},
              "reason": {"type": "string"}
            }
          }
        },
        "podcast_script": {"type": "string"}
      }
    }
    """.strip()

    _upsert_llm_schema(
        conn,
        "schema_daily_brief_cluster_topics_v6",
        "Daily Brief Topic Clustering",
        "v6",
        schema_cluster,
    )
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_summarize_topics_v6",
        "Daily Brief Topic Summaries",
        "v6",
        schema_summarize,
    )
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_map_nist_v6",
        "Daily Brief NIST Mapping",
        "v6",
        schema_map,
    )
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_overall_v6",
        "Daily Brief Overall Synthesis",
        "v6",
        schema_overall,
    )

    system_common = (
        "You are a senior cyber threat intelligence analyst. "
        "Output strict JSON only. No markdown, no code fences, no extra keys."
    )
    cluster_user = """
You cluster cybersecurity news articles into a compact set of topics that deduplicate the day’s coverage. You must be specific, grounded in the provided articles, and output strict JSON only.

Input JSON: {{input}}

Input includes a JSON array of articles. Each article has:
- id (int), citation_id (int), title (string), source_name (string), url (string), published_at (string)
- tags (array of strings), cves (array of strings), summary_text (string)

TASK
1) Create 8–20 topic clusters that best represent the day’s cyber news.
2) Deduplicate near-duplicates: multiple articles about the same CVE/campaign/vendor incident must map to one topic_key.
3) Prefer these topic_key styles (choose the best fit):
- "cve:CVE-YYYY-NNNNN" (if CVE present)
- "campaign:<slug>" (APT/campaign)
- "incident:<slug>" (breach/outage/arrest)
- "vuln:<product_slug>" (no CVE but clear product vuln)
- "research:<slug>" (analysis/guidance)
- "trend:<slug>" (broad trend, but keep rare)

RULES
- Use article tags and CVEs as strong signals.
- If a title is clearly non-security / off-topic, set a topic_key of "noise:<slug>" AND assign importance <= 0.2 so it can be dropped later.
- Importance: 1.0 = active exploitation / KEV / mass exploitation / major breach; 0.7 = serious vuln or high-impact incident; 0.4 = guidance/research; 0.2 = background/noise.
- Confidence is 0.5–1.0 based on how clearly the articles support it.

OUTPUT JSON SCHEMA (strict)
{
  "topics": [
    {
      "topic_key": "string",
      "label": "string",
      "topic_type": "operational|contextual|noise",
      "importance": 0.0-1.0,
      "confidence": 0.0-1.0,
      "why": "1-2 sentences grounded in the articles"
    }
  ],
  "article_topics": [
    { "id": 123, "topic_key": "string", "confidence": 0.0-1.0 }
  ]
}

Return JSON only.
""".strip()
    summarize_user = """
You are writing a technical daily cyber brief for practitioners. Be concrete and factual. You must not invent facts. Use only what is supported by the provided articles. Output strict JSON only.

Input JSON: {{input}}

Input format:
{
  "topics": [...],
  "topic_articles": {
     "<topic_key>": [
        {
          "id": int,
          "citation_id": int,
          "title": string,
          "source_name": string,
          "url": string,
          "published_at": string,
          "tags": [string],
          "cves": [string],
          "summary_text": string
        }, ...
     ]
  }
}

TASK
For each topic, write a concise analyst narrative that can be read aloud.
- Anchor the narrative to concrete details in the summaries and citation IDs.
- Include concrete facts and evidence IDs so downstream stages can cite accurately.
- If key details are missing, say so explicitly in caveats. Do NOT invent.

OUTPUT JSON SCHEMA (strict)
{
  "topics": [
    {
      "topic_key": "string",
      "headline": "short analyst headline",
      "narrative": "2–5 sentences, grounded in evidence",
      "key_facts": ["short fact", "..."],
      "evidence": {
        "article_ids": [123, 456],
        "concrete_facts": ["fact with anchor", "..."]
      },
      "caveats": ["missing detail", "..."]
    }
  ]
}

QUALITY BAR
- Prefer precise nouns: product names, components, auth flows, protocol names, misconfig types.
- Avoid generic advice. This stage is about facts and narrative only.

Return JSON only.
""".strip()
    map_user = """
You map the day’s topics into NIST 800-53 families and write the family-level narrative and subtopics. Output strict JSON only.

Input JSON: {{input}}
{
  "topics": [...],
  "topic_summaries": {...},
  "topic_articles": {...},
  "citations": [
    { "id": 1, "title": "...", "source_name": "...", "url": "...", "summary": "..." }
  ],
  "nist_families": [
    { "code": "CM", "title": "Configuration Management", "description": "..." }
  ]
}

TASK
- Families are the primary organization. Only include families that appear today.
- For each family:
  - family_id, family_title
  - summary paragraph with inline citations like (1)
  - subtopics: each with subtopic_id, title, severity (High|Medium|Low), narrative with inline citations, and citations array.
- Use the provided NIST family descriptions to stay grounded; do NOT invent what a family means.
- Each citation ID should appear in exactly one family (best-fit). Do not duplicate across families.
- Nearly all citations should be included in at least one family subtopic unless they are clearly low-value.
- Family summaries must be specific and cite at least one citation ID; avoid generic boilerplate.

CRITICAL
- Output MUST be a top-level {"families":[...]} list. Do NOT output topic->families mapping.
- Citations MUST use the citation IDs provided in the input (1..N). Do NOT use article IDs.

Use only these families:
AC, AU, AT, CA, CM, CP, IA, IR, MA, MP, PE, PL, PM, PS, PT, RA, SA, SC, SI, SR

OUTPUT JSON SCHEMA (strict)
{
  "families": [
    {
      "family_id": "CM",
      "family_title": "Configuration Management",
      "summary": "string",
      "subtopics": [
        {
          "subtopic_id": "stable_slug",
          "title": "string",
          "severity": "High|Medium|Low",
          "narrative": "string",
          "citations": [1, 2, 3]
        }
      ]
    }
  ]
}

Return JSON only.
""".strip()
    overall_user = """
You are writing a daily cyber threat intelligence brief for senior practitioners. The brief must read like a human analyst report and be suitable for spoken-word delivery. Output strict JSON only.

Input JSON: {{input}}
{
  "day": "YYYY-MM-DD",
  "topics": [...],
  "citations": [...],
  "families": [...]
}

OUTPUT STRUCTURE (strict)
1) TLDR: 5–7 bullets. Each bullet is “Read this because…”. Must include concrete identifiers and inline citations like (1)(2).
2) Technical Synthesis: 2–4 paragraphs. Detailed, anchored to concrete facts from the day. Avoid repeating TLDR text; instead expand with additional cited detail. Use inline citations.
3) Actions: 3–5 items (use 5 when justified by the day). Each action must include WHAT, WHY, and WHEN/priority (P0/P1/P2 with time horizon). Each action must include citations.
4) Podcast Script: 150–400 words, spoken-friendly, technical but clear. Intro + 3–5 segments + close. Mention at least 2 CVEs/products/actors and at least 2 defensive actions with rationale.

RULES
- Do NOT produce outlines or checklists.
- Do NOT use generic advice. If you recommend an action, explain why it is urgent now and cite sources.
- Do NOT include raw URLs inline; links appear only in the citations list.
- Do NOT invent facts. If details are missing, acknowledge uncertainty.
- Inline citations must match the citations list IDs (1..N). Do NOT use article IDs.
- If you emit low_value items, use a reason enum from: webinar|sponsored|press_release|promo|advertisement|marketing|whitepaper|ebook|roundup|opinion|survey|podcast|url_only.

OUTPUT JSON SCHEMA (strict)
{
  "tldr": [
    { "text": "bullet text", "citations": [1,2] }
  ],
  "technical_synthesis": { "text": "string", "citations": [1,2,3] },
  "actions": [
    {
      "action": "imperative sentence",
      "why": "tight rationale tied to today’s items",
      "priority": "P0|P1|P2",
      "time_horizon": "0-24h|72h|7d|30d",
      "citations": [1,2]
    }
  ],
  "podcast_script": "string"
}

Return JSON only.
""".strip()

    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_cluster_topics_v6",
        "Daily Brief Topic Clustering",
        "v6",
        system_common,
        cluster_user,
        "Cluster articles into operational topics; JSON only.",
    )
    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_summarize_topics_v6",
        "Daily Brief Topic Summaries",
        "v6",
        system_common,
        summarize_user,
        "Analyst narratives per topic; JSON only.",
    )
    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_map_nist_v6",
        "Daily Brief NIST Mapping",
        "v6",
        system_common,
        map_user,
        "Map topics to NIST families; JSON only.",
    )
    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_overall_v6",
        "Daily Brief Overall Synthesis",
        "v6",
        system_common,
        overall_user,
        "Narrative daily synthesis; JSON only.",
    )

    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_cluster_topics",
        "prompt_daily_brief_cluster_topics_v6",
        "schema_daily_brief_cluster_topics_v6",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_summarize_topics",
        "prompt_daily_brief_summarize_topics_v6",
        "schema_daily_brief_summarize_topics_v6",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_map_nist_families",
        "prompt_daily_brief_map_nist_v6",
        "schema_daily_brief_map_nist_v6",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_overall_synthesis",
        "prompt_daily_brief_overall_v6",
        "schema_daily_brief_overall_v6",
    )
    for stage in (
        "daily_brief_cluster_topics",
        "daily_brief_summarize_topics",
        "daily_brief_map_nist_families",
        "daily_brief_overall_synthesis",
    ):
        _update_stage_profile_params(conn, stage, {"max_input_chars": 120000})


def _migrate_daily_brief_prompt_updates_v7(conn) -> None:
    system_common = "You are a precise cybersecurity intelligence analyst. Output strict JSON only."
    cluster_user = """
Date: {date}

Input: a JSON array of articles. Each article has:
- id (int), citation_id (int), title (string), source_name (string), url (string), published_at (string)
- tags (array of strings), cves (array of strings), summary_text (string)

TASK
1) Create 8–20 topic clusters that best represent the day’s cyber news.
2) Deduplicate near-duplicates: multiple articles about the same CVE/campaign/vendor incident must map to one topic_key.
3) Prefer these topic_key styles (choose the best fit):
  - "cve:CVE-YYYY-NNNNN" (if CVE present)
  - "campaign:<slug>" (APT/campaign)
  - "incident:<slug>" (breach/outage/arrest)
  - "vuln:<product_slug>" (no CVE but clear product vuln)
  - "research:<slug>" (analysis/guidance)
  - "trend:<slug>" (broad trend, but keep rare)

RULES
- Use article tags and CVEs as strong signals.
- If a title is clearly non-security / off-topic, set topic_key "noise:<slug>" and importance <= 0.2.
- Importance: 1.0 = active exploitation / KEV / mass exploitation / major breach; 0.7 = serious vuln or high-impact incident; 0.4 = guidance/research; 0.2 = background/noise.
- Confidence is 0.5–1.0 based on how clearly the articles support it.

OUTPUT JSON SCHEMA (strict)
{
  "topics": [
    {
      "topic_key": "string",
      "label": "string",
      "topic_type": "operational|contextual|noise",
      "importance": 0.0-1.0,
      "confidence": 0.0-1.0,
      "why": "1-2 sentences grounded in the articles"
    }
  ],
  "article_topics": [
    { "id": 123, "topic_key": "string", "confidence": 0.0-1.0 }
  ]
}

Return JSON only.
""".strip()
    summarize_user = """
You are writing a technical daily cyber brief for practitioners. Be concrete and factual. You must not invent facts. Use only what is supported by the provided articles. Output strict JSON only.

Input JSON: {{input}}

Input format:
{
  "topics": [...],
  "topic_articles": {
     "<topic_key>": [
        {
          "id": int,
          "citation_id": int,
          "title": string,
          "source_name": string,
          "url": string,
          "published_at": string,
          "tags": [string],
          "cves": [string],
          "summary_text": string
        }, ...
     ]
  }
}

TASK
For each topic, write a concise analyst narrative that can be read aloud.
- Anchor the narrative to concrete details in the summaries and citation IDs.
- Include concrete facts and evidence IDs so downstream stages can cite accurately.
- If key details are missing, say so explicitly in caveats. Do NOT invent.

OUTPUT JSON SCHEMA (strict)
{
  "topics": [
    {
      "topic_key": "string",
      "headline": "short analyst headline",
      "narrative": "2–5 sentences, grounded in evidence",
      "key_facts": ["short fact", "..."],
      "evidence": {
        "article_ids": [123, 456],
        "concrete_facts": ["fact with anchor", "..."]
      },
      "caveats": ["missing detail", "..."]
    }
  ]
}

QUALITY BAR
- Prefer precise nouns: product names, components, auth flows, protocol names, misconfig types.
- Avoid generic advice. This stage is about facts and narrative only.

Return JSON only.
""".strip()
    map_user = """
You map the day’s topics into NIST 800-53 families and write the family-level narrative and subtopics. Output strict JSON only.

Input JSON: {{input}}
{
  "topics": [...],
  "topic_summaries": {...},
  "topic_articles": {...},
  "citations": [
    { "id": 1, "title": "...", "source_name": "...", "url": "...", "summary": "..." }
  ],
  "nist_families": [
    { "code": "CM", "title": "Configuration Management", "description": "..." }
  ]
}

TASK
- Families are the primary organization. Only include families that appear today.
- For each family:
  - family_id, family_title
  - summary paragraph that synthesizes what impacted THIS family today (not a glossary). Use inline citations like (1).
  - subtopics: each with subtopic_id, title, severity (High|Medium|Low), narrative with inline citations, and citations array.
- Use the provided NIST family descriptions to stay grounded; do NOT invent what a family means.
- Each citation ID should appear in exactly one family (best-fit). Do not duplicate across families.
- Nearly all citations should be included in at least one family subtopic unless they are clearly low-value.
- Family summaries must be specific and cite at least one citation ID.
- Avoid internal repetition inside a family: do not restate the same facts in both summary and subtopics.
- The family summary should describe the scope/patterns across the subtopics, not re-list the subtopics.

CRITICAL
- Output MUST be a top-level {"families":[...]} list. Do NOT output topic->families mapping.
- Citations MUST use the citation IDs provided in the input (1..N). Do NOT use article IDs.

Use only these families:
AC, AU, AT, CM, CP, IA, IR, MA, PE, PL, PM, PS, RA, SA, SC, SI, SR

OUTPUT JSON SCHEMA (strict)
{
  "families": [
    {
      "family_id": "CM",
      "family_title": "Configuration Management",
      "summary": "string",
      "subtopics": [
        {
          "subtopic_id": "stable_slug",
          "title": "string",
          "severity": "High|Medium|Low",
          "narrative": "string",
          "citations": [1, 2, 3]
        }
      ]
    }
  ]
}

Return JSON only.
""".strip()
    overall_user = """
You are writing a daily cyber threat intelligence brief for senior practitioners. The brief must read like a human analyst report and be suitable for spoken-word delivery. Output strict JSON only.

Input JSON: {{input}}
{
  "day": "YYYY-MM-DD",
  "topics": [...],
  "citations": [...],
  "families": [...]
}

OUTPUT STRUCTURE (strict)
1) TLDR: 5–7 bullets. Each bullet is a top item summary (no prefatory phrase). Include concrete identifiers and inline citations like (1)(2). Bullets must be distinct; do not restate the same story twice.
2) Technical Synthesis: 3–5 paragraphs. Detailed, anchored to concrete facts from the day. Avoid repeating TLDR text; instead expand with additional cited detail and connective context. Use inline citations.
3) Actions: 3–5 items (use 5 when justified by the day). Each action must include WHAT, WHY, and WHEN/priority (P0/P1/P2 with time horizon). Each action must include citations.
4) Podcast Script: 150–400 words, spoken-friendly, technical but clear. Intro + 3–5 segments + close. Mention at least 2 CVEs/products/actors and at least 2 defensive actions with rationale.

RULES
- Do NOT produce outlines or checklists.
- Do NOT begin TLDR bullets with "Read this because" or similar phrasing.
- Do NOT use generic advice. If you recommend an action, explain why it is urgent now and cite sources.
- Do NOT include raw URLs inline; links appear only in the citations list.
- Do NOT invent facts. If details are missing, acknowledge uncertainty.
- Inline citations must match the citations list IDs (1..N). Do NOT use article IDs.
- If you emit low_value items, use a reason enum from: webinar|sponsored|press_release|promo|advertisement|marketing|whitepaper|ebook|roundup|opinion|survey|podcast|url_only.

OUTPUT JSON SCHEMA (strict)
{
  "tldr": [
    { "text": "bullet text", "citations": [1,2] }
  ],
  "technical_synthesis": { "text": "string", "citations": [1,2,3] },
  "actions": [
    {
      "action": "imperative sentence",
      "why": "tight rationale tied to today’s items",
      "priority": "P0|P1|P2",
      "time_horizon": "0-24h|72h|7d|30d",
      "citations": [1,2]
    }
  ],
  "podcast_script": "string"
}

Return JSON only.
""".strip()

    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_cluster_topics_v7",
        "Daily Brief Topic Clustering",
        "v7",
        system_common,
        cluster_user,
        "Cluster articles into operational topics; JSON only.",
    )
    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_summarize_topics_v7",
        "Daily Brief Topic Summaries",
        "v7",
        system_common,
        summarize_user,
        "Analyst narratives per topic; JSON only.",
    )
    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_map_nist_v7",
        "Daily Brief NIST Mapping",
        "v7",
        system_common,
        map_user,
        "Map topics to NIST families; JSON only.",
    )
    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_overall_v7",
        "Daily Brief Overall Synthesis",
        "v7",
        system_common,
        overall_user,
        "Narrative daily synthesis; JSON only.",
    )

    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_cluster_topics",
        "prompt_daily_brief_cluster_topics_v7",
        "schema_daily_brief_cluster_topics_v6",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_summarize_topics",
        "prompt_daily_brief_summarize_topics_v7",
        "schema_daily_brief_summarize_topics_v6",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_map_nist_families",
        "prompt_daily_brief_map_nist_v7",
        "schema_daily_brief_map_nist_v6",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_overall_synthesis",
        "prompt_daily_brief_overall_v7",
        "schema_daily_brief_overall_v6",
    )


def _migrate_article_context_pack_prompt_v1(conn) -> None:
    if not _table_exists(conn, "llm_prompts"):
        return
    schema_context = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["facts", "entities", "numbers", "iocs", "cves", "timeline", "uncertainties"],
      "properties": {
        "facts": { "type": "array", "items": { "type": "string" } },
        "entities": {
          "type": "object",
          "additionalProperties": false,
          "required": ["orgs","people","products","vendors","threat_actors","countries"],
          "properties": {
            "orgs": { "type": "array", "items": { "type": "string" } },
            "people": { "type": "array", "items": { "type": "string" } },
            "products": { "type": "array", "items": { "type": "string" } },
            "vendors": { "type": "array", "items": { "type": "string" } },
            "threat_actors": { "type": "array", "items": { "type": "string" } },
            "countries": { "type": "array", "items": { "type": "string" } }
          }
        },
        "numbers": { "type": "array", "items": { "type": "string" } },
        "iocs": { "type": "array", "items": { "type": "string" } },
        "cves": { "type": "array", "items": { "type": "string" } },
        "timeline": { "type": "array", "items": { "type": "string" } },
        "uncertainties": { "type": "array", "items": { "type": "string" } }
      }
    }
    """.strip()
    _upsert_llm_schema(
        conn,
        "schema_article_context_pack_v1",
        "Article Context Pack",
        "v1",
        schema_context,
    )
    system_template = """
You extract dense factual context from a cybersecurity news article.
Output strict JSON only. No markdown, no prose, no recommendations.
""".strip()
    user_template = """
Input JSON: {{input}}

TASK
Extract a dense, factual context pack from the article.
Rules:
- Use only facts stated or clearly implied by the article.
- Keep items atomic and concrete.
- No narrative prose, no opinions, no recommendations.
- If uncertain or missing, note it in uncertainties.

OUTPUT JSON SCHEMA (strict)
{
  "facts": ["..."],
  "entities": {
    "orgs": [],
    "people": [],
    "products": [],
    "vendors": [],
    "threat_actors": [],
    "countries": []
  },
  "numbers": ["..."],
  "iocs": ["..."],
  "cves": ["CVE-YYYY-NNNNN"],
  "timeline": ["..."],
  "uncertainties": ["..."]
}

Return JSON only.
""".strip()
    _upsert_llm_prompt(
        conn,
        "prompt_article_context_pack_v1",
        "Article Context Pack (dense facts)",
        "v1",
        system_template,
        user_template,
        "Per-article dense facts for daily brief input.",
    )
    if _table_exists(conn, "pipeline_stage_config") and _table_exists(conn, "llm_profiles"):
        row = conn.execute(
            "SELECT profile_id FROM pipeline_stage_config WHERE stage_name = %s",
            ("article_context_pack",),
        ).fetchone()
        if not row:
            base_row = conn.execute(
                "SELECT profile_id FROM pipeline_stage_config WHERE stage_name = %s",
                ("summarize_article",),
            ).fetchone()
            if base_row:
                conn.execute(
                    """
                    INSERT INTO pipeline_stage_config (stage_name, profile_id, rules_json, updated_at)
                    VALUES (%s, %s, %s, %s)
                    """,
                    ("article_context_pack", base_row[0], None, utc_now_iso()),
                )


def _migrate_daily_brief_overall_prompt_updates_v8(conn) -> None:
    if not (_table_exists(conn, "llm_prompts") and _table_exists(conn, "llm_schemas")):
        return
    system_common = (
        "You are a senior cyber threat intelligence analyst. Output strict JSON only. "
        "No markdown, no code fences, no extra keys."
    )
    overall_user = """
You are writing a daily cyber threat intelligence brief for senior practitioners. The brief must read like a human analyst report and be suitable for spoken-word delivery. Output strict JSON only.

Input JSON: {{input}}
This input can be one of:
1) Single-stage mode:
{
  "day": "YYYY-MM-DD",
  "citations": [{ "id": 1, "title": "...", "source_name": "...", "url": "...", "summary": "..." }],
  "articles": [
    {
      "citation_id": 1,
      "title": "...",
      "source": "...",
      "url": "...",
      "published_at": "...",
      "cves": [...],
      "tags": [...],
      "context_pack": { ... }
    }
  ]
}
2) Multi-stage mode:
{
  "day": "YYYY-MM-DD",
  "topics": [...],
  "citations": [...],
  "families": [...]
}

OUTPUT STRUCTURE (strict)
1) TLDR: 5–7 bullets. Each bullet is a top item summary (no prefatory phrase). Include concrete identifiers and inline citations like (1)(2). Bullets must be distinct; do not restate the same story twice.
2) Technical Synthesis: 3–5 paragraphs. Detailed, anchored to concrete facts from the day. Avoid repeating TLDR text; instead expand with additional cited detail and connective context. Use inline citations.
3) Actions: 3–5 items (use 5 when justified by the day). Each action must include WHAT, WHY, and WHEN/priority (P0/P1/P2 with time horizon). Each action must include citations.
4) Podcast Script: 150–400 words, spoken-friendly, technical but clear. Intro + 3–5 segments + close. Mention at least 2 CVEs/products/actors and at least 2 defensive actions with rationale.

RULES
- Do NOT produce outlines or checklists.
- Do NOT begin TLDR bullets with "Read this because" or similar phrasing.
- Do NOT use generic advice. If you recommend an action, explain why it is urgent now and cite sources.
- Do NOT include raw URLs inline; links appear only in the citations list.
- Do NOT invent facts. If details are missing, acknowledge uncertainty.
- Inline citations must match the citations list IDs (1..N). Do NOT use article IDs.
- If you emit low_value items, use a reason enum from: webinar|sponsored|press_release|promo|advertisement|marketing|whitepaper|ebook|roundup|opinion|survey|podcast|url_only.

OUTPUT JSON SCHEMA (strict)
{
  "tldr": [
    { "text": "bullet text", "citations": [1,2] }
  ],
  "technical_synthesis": { "text": "string", "citations": [1,2,3] },
  "actions": [
    {
      "action": "imperative sentence",
      "why": "tight rationale tied to today’s items",
      "priority": "P0|P1|P2",
      "time_horizon": "0-24h|72h|7d|30d",
      "citations": [1,2]
    }
  ],
  "podcast_script": "string"
}

Return JSON only.
""".strip()
    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_overall_v8",
        "Daily Brief Overall Synthesis",
        "v8",
        system_common,
        overall_user,
        "Narrative daily synthesis; JSON only; supports single and multi-stage input.",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_overall_synthesis",
        "prompt_daily_brief_overall_v8",
        "schema_daily_brief_overall_v6",
    )


def _migrate_daily_brief_overall_prompt_updates_v9(conn) -> None:
    if not (_table_exists(conn, "llm_prompts") and _table_exists(conn, "llm_schemas")):
        return
    system_common = (
        "You are a senior cyber threat intelligence analyst. Output strict JSON only. "
        "No markdown, no code fences, no extra keys."
    )
    schema_overall = """
    {
      "type": "object",
      "additionalProperties": false,
      "required": ["tldr", "technical_synthesis", "actions", "families", "low_value"],
      "properties": {
        "tldr": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["text", "citations"],
            "properties": {
              "text": {"type": "string"},
              "citations": {"type": "array", "items": {"type": "number"}}
            }
          }
        },
        "technical_synthesis": {
          "type": "object",
          "additionalProperties": false,
          "required": ["text", "citations"],
          "properties": {
            "text": {"type": "string"},
            "citations": {"type": "array", "items": {"type": "number"}}
          }
        },
        "actions": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["action", "why", "priority", "time_horizon", "citations"],
            "properties": {
              "action": {"type": "string"},
              "why": {"type": "string"},
              "priority": {"type": "string"},
              "time_horizon": {"type": "string"},
              "citations": {"type": "array", "items": {"type": "number"}}
            }
          }
        },
        "families": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["family_id", "family_title", "summary", "subtopics"],
            "properties": {
              "family_id": {"type": "string"},
              "family_title": {"type": "string"},
              "summary": {"type": "string"},
              "subtopics": {
                "type": "array",
                "items": {
                  "type": "object",
                  "additionalProperties": false,
                  "required": ["subtopic_id", "title", "severity", "narrative", "citations"],
                  "properties": {
                    "subtopic_id": {"type": "string"},
                    "title": {"type": "string"},
                    "severity": {"type": "string"},
                    "narrative": {"type": "string"},
                    "citations": {"type": "array", "items": {"type": "number"}}
                  }
                }
              }
            }
          }
        },
        "low_value": {
          "type": "array",
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["citation_id", "reason"],
            "properties": {
              "citation_id": {"type": "number"},
              "reason": {"type": "string"}
            }
          }
        },
        "podcast_script": {"type": "string"}
      }
    }
    """.strip()
    _upsert_llm_schema(
        conn,
        "schema_daily_brief_overall_v7",
        "Daily Brief Overall Synthesis",
        "v7",
        schema_overall,
    )
    overall_user = """
You are writing a daily cyber threat intelligence brief for senior practitioners. The brief must read like a human analyst report and be suitable for spoken-word delivery. Output strict JSON only.

Input JSON: {{input}}
Single-stage mode input:
{
  "day": "YYYY-MM-DD",
  "citations": [{ "id": 1, "title": "...", "source_name": "...", "url": "...", "summary": "..." }],
  "articles": [
    {
      "citation_id": 1,
      "title": "...",
      "source": "...",
      "url": "...",
      "published_at": "...",
      "cves": [...],
      "tags": [...],
      "context_pack": { ... }
    }
  ],
  "nist_families": [
    { "code": "AC", "title": "Access Control", "description": "..." }
  ]
}

REQUIRED SECTIONS
1) TLDR: 5–7 bullets. No prefatory phrase. Each bullet must include concrete identifiers + inline citations like (1)(2).
2) Technical Synthesis: 3–5 paragraphs. Expand on the day’s most impactful stories; do not restate TLDR. Use inline citations.
3) Actions: 3–7 items. Each action must include WHAT, WHY, and WHEN/priority (P0/P1/P2 with time horizon). Include citations.
4) Full Summary by NIST Family (families):
   - Assign every NON‑low‑value citation to exactly one NIST family.
   - Use the provided nist_families list (code/title/description) to decide placement.
   - For each family used today: write a news‑first family summary (1–4 paragraphs) and 1–3 subtopics with short narrative paragraphs (3–6 sentences), all with inline citations.
   - Each citation ID must appear in exactly one family subtopic (no duplicates across families).
5) Low‑Value: only items that are clearly non‑security, promos, or opinion. Use reason enum:
   webinar|sponsored|press_release|promo|advertisement|marketing|whitepaper|ebook|roundup|opinion|survey|podcast|url_only
6) Podcast Script: 150–400 words, spoken‑friendly, technical but clear. Intro + 3–5 segments + close. Mention at least 2 CVEs/products/actors and at least 2 defensive actions with rationale.

RULES
- Do NOT include raw URLs inline; links appear only in the citations list.
- Do NOT invent facts. Use only provided context packs and summaries.
- Inline citations must match the citations list IDs (1..N). Do NOT use article IDs.
- If details are missing, acknowledge uncertainty rather than guessing.
- Families must be actual NIST 800-53 families and must use the provided list.

OUTPUT JSON SCHEMA (strict)
{
  "tldr": [
    { "text": "bullet text", "citations": [1,2] }
  ],
  "technical_synthesis": { "text": "string", "citations": [1,2,3] },
  "actions": [
    {
      "action": "imperative sentence",
      "why": "tight rationale tied to today’s items",
      "priority": "P0|P1|P2",
      "time_horizon": "0-24h|72h|7d|30d",
      "citations": [1,2]
    }
  ],
  "families": [
    {
      "family_id": "CM",
      "family_title": "Configuration Management",
      "summary": "string",
      "subtopics": [
        {
          "subtopic_id": "stable_slug",
          "title": "string",
          "severity": "High|Medium|Low",
          "narrative": "string",
          "citations": [1, 2, 3]
        }
      ]
    }
  ],
  "low_value": [
    { "citation_id": 44, "reason": "opinion" }
  ],
  "podcast_script": "string"
}

Return JSON only.
""".strip()
    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_overall_v9",
        "Daily Brief Overall Synthesis",
        "v9",
        system_common,
        overall_user,
        "Single-stage overall synthesis with full NIST family summary; JSON only.",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_overall_synthesis",
        "prompt_daily_brief_overall_v9",
        "schema_daily_brief_overall_v7",
    )


def _migrate_daily_brief_overall_prompt_updates_v10(conn) -> None:
    if not _table_exists(conn, "llm_prompts"):
        return
    system_common = (
        "You are a senior cyber threat intelligence analyst. Output strict JSON only. "
        "No markdown, no code fences, no extra keys."
    )
    overall_user = """
You are writing a daily cyber threat intelligence brief for senior practitioners. The brief must read like a human analyst report and be suitable for spoken-word delivery. Output strict JSON only.

Input JSON: {{input}}
Single-stage mode input:
{
  "day": "YYYY-MM-DD",
  "citations": [{ "id": 1, "title": "...", "source_name": "...", "url": "...", "summary": "..." }],
  "articles": [
    {
      "citation_id": 1,
      "title": "...",
      "source": "...",
      "url": "...",
      "published_at": "...",
      "cves": [...],
      "tags": [...],
      "context_pack": { ... }
    }
  ],
  "nist_families": [
    { "code": "AC", "title": "Access Control", "description": "..." }
  ]
}

REQUIRED SECTIONS
1) TLDR: 5–7 distinct bullets. No prefatory phrase. Each bullet must include concrete identifiers + inline citations like (1)(2).
2) Technical Synthesis: 3–5 paragraphs, each 3–5 sentences. Add connective tissue and context, do not restate TLDR verbatim. Use inline citations and cover at least 8 distinct citations.
3) Actions: 3–7 items. Each action must include WHAT, WHY, and WHEN/priority (P0/P1/P2 with time horizon). Include citations.
4) Full Summary by NIST Family (families):
   - Assign every NON‑low‑value citation to exactly one NIST family.
   - Use the provided nist_families list (code/title/description) to decide placement. The descriptions are guidance only; do NOT explain them.
   - For each family used today: write a news‑first family summary (1–2 sentences) describing what happened in that control area TODAY.
   - Then include 1–3 subtopics under that family; each subtopic is a short narrative paragraph (3–6 sentences) with inline citations.
   - Each citation ID must appear in exactly one family subtopic (no duplicates across families).
5) Low‑Value: only items that are clearly non‑security, promos, or opinion. Use reason enum:
   webinar|sponsored|press_release|promo|advertisement|marketing|whitepaper|ebook|roundup|opinion|survey|podcast|url_only
6) Podcast Script: 150–400 words, spoken‑friendly, technical but clear. Intro + 3–5 segments + close. Mention at least 2 CVEs/products/actors and at least 2 defensive actions with rationale.

RULES
- Do NOT begin TLDR bullets with “Read this because” or similar phrasing.
- Do NOT include raw URLs inline; links appear only in the citations list.
- Do NOT invent facts. Use only provided context packs and summaries.
- Inline citations must match the citations list IDs (1..N). Do NOT use article IDs.
- If details are missing, acknowledge uncertainty rather than guessing.
- No duplicate subtopics within a family. Avoid repeating the family summary in subtopics.

OUTPUT JSON SCHEMA (strict)
{
  "tldr": [
    { "text": "bullet text", "citations": [1,2] }
  ],
  "technical_synthesis": { "text": "string", "citations": [1,2,3] },
  "actions": [
    {
      "action": "imperative sentence",
      "why": "tight rationale tied to today’s items",
      "priority": "P0|P1|P2",
      "time_horizon": "0-24h|72h|7d|30d",
      "citations": [1,2]
    }
  ],
  "families": [
    {
      "family_id": "CM",
      "family_title": "Configuration Management",
      "summary": "string",
      "subtopics": [
        {
          "subtopic_id": "stable_slug",
          "title": "string",
          "severity": "High|Medium|Low",
          "narrative": "string",
          "citations": [1, 2, 3]
        }
      ]
    }
  ],
  "low_value": [
    { "citation_id": 44, "reason": "opinion" }
  ],
  "podcast_script": "string"
}

Return JSON only.
""".strip()
    _upsert_llm_prompt(
        conn,
        "prompt_daily_brief_overall_v10",
        "Daily Brief Overall Synthesis",
        "v10",
        system_common,
        overall_user,
        "Single-stage overall synthesis with news-first NIST family summary; JSON only.",
    )
    _update_stage_profile_prompt_schema(
        conn,
        "daily_brief_overall_synthesis",
        "prompt_daily_brief_overall_v10",
        "schema_daily_brief_overall_v7",
    )


def _migrate_daily_brief_overall_input_limits_v1(conn) -> None:
    if not _table_exists(conn, "pipeline_stage_config"):
        return
    _update_stage_profile_params(
        conn,
        "daily_brief_overall_synthesis",
        {"max_input_chars": 400000},
    )


def _migrate_daily_brief_cluster_use_openai(conn) -> None:
    row = conn.execute(
        "SELECT profile_id FROM pipeline_stage_config WHERE stage_name = %s",
        ("daily_brief_cluster_topics",),
    ).fetchone()
    if not row:
        return
    profile_id = row[0]
    provider_row = conn.execute(
        """
        SELECT id, name, base_url
        FROM llm_providers
        WHERE lower(type) = 'openai_compatible'
        ORDER BY
            CASE
                WHEN position('openai' in lower(name)) > 0 THEN 0
                WHEN position('openai' in lower(base_url)) > 0 THEN 1
                ELSE 2
            END,
            name
        LIMIT 1
        """,
        (),
    ).fetchone()
    if not provider_row:
        return
    provider_id = provider_row[0]
    model_row = conn.execute(
        """
        SELECT id
        FROM llm_models
        WHERE provider_id = %s AND is_enabled = 1
        ORDER BY model_name
        LIMIT 1
        """,
        (provider_id,),
    ).fetchone()
    if not model_row:
        return
    model_id = model_row[0]
    conn.execute(
        """
        UPDATE llm_profiles
        SET primary_provider_id = %s,
            primary_model_id = %s,
            updated_at = %s
        WHERE id = %s
        """,
        (provider_id, model_id, utc_now_iso(), profile_id),
    )
    conn.commit()


def _migrate_daily_brief_nist_use_openai(conn) -> None:
    row = conn.execute(
        "SELECT profile_id FROM pipeline_stage_config WHERE stage_name = %s",
        ("daily_brief_map_nist_families",),
    ).fetchone()
    if not row:
        return
    profile_id = row[0]
    provider_row = conn.execute(
        """
        SELECT id, name, base_url
        FROM llm_providers
        WHERE lower(type) = 'openai_compatible'
        ORDER BY
            CASE
                WHEN position('openai' in lower(name)) > 0 THEN 0
                WHEN position('openai' in lower(base_url)) > 0 THEN 1
                ELSE 2
            END,
            name
        LIMIT 1
        """,
        (),
    ).fetchone()
    if not provider_row:
        return
    provider_id = provider_row[0]
    model_row = conn.execute(
        """
        SELECT id
        FROM llm_models
        WHERE provider_id = %s AND is_enabled = 1
        ORDER BY model_name
        LIMIT 1
        """,
        (provider_id,),
    ).fetchone()
    if not model_row:
        return
    model_id = model_row[0]
    conn.execute(
        """
        UPDATE llm_profiles
        SET primary_provider_id = %s,
            primary_model_id = %s,
            updated_at = %s
        WHERE id = %s
        """,
        (provider_id, model_id, utc_now_iso(), profile_id),
    )
    conn.commit()

def _migrate_source_overrides(conn) -> None:
    conn.execute("ALTER TABLE sources ADD COLUMN IF NOT EXISTS overrides JSONB NULL")


def _migrate_jobs_priority(conn) -> None:
    if not _table_exists(conn, "jobs"):
        return
    if _has_column(conn, "jobs", "priority"):
        return
    conn.execute("ALTER TABLE jobs ADD COLUMN priority INTEGER NOT NULL DEFAULT 0")


def _migrate_cve_kev(conn) -> None:
    if _table_exists(conn, "cves"):
        if not _has_column(conn, "cves", "kev_cve_id"):
            conn.execute("ALTER TABLE cves ADD COLUMN kev_cve_id TEXT NULL")
        if not _has_column(conn, "cves", "kev_checked_at"):
            conn.execute("ALTER TABLE cves ADD COLUMN kev_checked_at TEXT NULL")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS cve_kev (
            cve_id TEXT PRIMARY KEY,
            added_at TEXT NULL,
            due_date TEXT NULL,
            vendor_project TEXT NULL,
            product TEXT NULL,
            vulnerability_name TEXT NULL,
            short_description TEXT NULL,
            required_action TEXT NULL,
            ransomware_use TEXT NULL,
            notes TEXT NULL,
            raw_json TEXT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )


def _migrate_cve_kev_lookup_index(conn) -> None:
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_cves_unchecked_kev "
        "ON cves ((COALESCE(last_modified_at, published_at)) DESC) "
        "WHERE kev_checked_at IS NULL"
    )


def _migrate_cve_epss(conn) -> None:
    if not _table_exists(conn, "cves"):
        return
    if not _has_column(conn, "cves", "epss_score"):
        conn.execute("ALTER TABLE cves ADD COLUMN epss_score REAL NULL")
    if not _has_column(conn, "cves", "epss_percentile"):
        conn.execute("ALTER TABLE cves ADD COLUMN epss_percentile REAL NULL")
    if not _has_column(conn, "cves", "epss_date"):
        conn.execute("ALTER TABLE cves ADD COLUMN epss_date TEXT NULL")
    if not _has_column(conn, "cves", "epss_checked_at"):
        conn.execute("ALTER TABLE cves ADD COLUMN epss_checked_at TEXT NULL")


def _migrate_jobs_indexes(conn) -> None:
    if not _table_exists(conn, "jobs"):
        return
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_jobs_status_job_type ON jobs (status, job_type)"
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_jobs_inflight
        ON jobs (job_type)
        WHERE started_at IS NOT NULL AND finished_at IS NULL
        """
    )


def _migrate_enrich_checked_markers(conn) -> None:
    if _table_exists(conn, "articles"):
        if not _has_column(conn, "articles", "article_products_checked_at"):
            conn.execute("ALTER TABLE articles ADD COLUMN article_products_checked_at TEXT NULL")
        if not _has_column(conn, "articles", "article_events_checked_at"):
            conn.execute("ALTER TABLE articles ADD COLUMN article_events_checked_at TEXT NULL")
        if not _has_column(conn, "articles", "article_threat_actors_checked_at"):
            conn.execute("ALTER TABLE articles ADD COLUMN article_threat_actors_checked_at TEXT NULL")
    if _table_exists(conn, "cves"):
        if not _has_column(conn, "cves", "cve_products_checked_at"):
            conn.execute("ALTER TABLE cves ADD COLUMN cve_products_checked_at TEXT NULL")
        if not _has_column(conn, "cves", "cve_threat_actors_checked_at"):
            conn.execute("ALTER TABLE cves ADD COLUMN cve_threat_actors_checked_at TEXT NULL")


def _migrate_events_publish_fields(conn) -> None:
    if not _table_exists(conn, "events"):
        return
    conn.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS publish_state TEXT NOT NULL DEFAULT 'draft'")
    conn.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS published_at TEXT NULL")
    conn.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS site_slug TEXT NULL")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_events_publish_state ON events(publish_state)")
    conn.execute(
        """
        UPDATE events
        SET publish_state = 'published',
            published_at = COALESCE(published_at, updated_at, created_at, %s)
        WHERE COALESCE(publish_state, '') = ''
           OR (publish_state = 'draft' AND COALESCE(lifecycle, status, '') IN ('confirmed', 'active', 'open'))
        """,
        (utc_now_iso(),),
    )


def _migrate_jobs_stage_fields(conn) -> None:
    if not _table_exists(conn, "jobs"):
        return
    conn.execute("ALTER TABLE jobs ADD COLUMN IF NOT EXISTS queue_name TEXT NULL")
    conn.execute("ALTER TABLE jobs ADD COLUMN IF NOT EXISTS attempt_count INTEGER NOT NULL DEFAULT 0")
    conn.execute("ALTER TABLE jobs ADD COLUMN IF NOT EXISTS max_attempts INTEGER NOT NULL DEFAULT 0")
    conn.execute("ALTER TABLE jobs ADD COLUMN IF NOT EXISTS available_at TEXT NULL")
    conn.execute("ALTER TABLE jobs ADD COLUMN IF NOT EXISTS heartbeat_at TEXT NULL")
    conn.execute("ALTER TABLE jobs ADD COLUMN IF NOT EXISTS lease_expires_at TEXT NULL")
    conn.execute("ALTER TABLE jobs ADD COLUMN IF NOT EXISTS parent_job_id TEXT NULL")
    conn.execute("ALTER TABLE jobs ADD COLUMN IF NOT EXISTS dedupe_key TEXT NULL")
    conn.execute(
        """
        UPDATE jobs
        SET queue_name = CASE job_type
            WHEN 'ingest_due_sources' THEN 'discovery'
            WHEN 'source_acquire' THEN 'discovery'
            WHEN 'test_source' THEN 'discovery'
            WHEN 'cve_sync' THEN 'discovery'
            WHEN 'ingest_source' THEN 'fetch'
            WHEN 'fetch_article_content' THEN 'fetch'
            WHEN 'cve_enrich_kev' THEN 'fetch'
            WHEN 'enrich_event_from_web' THEN 'fetch'
            WHEN 'validate_event_web_source' THEN 'fetch'
            WHEN 'promote_event_web_source_to_article' THEN 'fetch'
            WHEN 'events_rebuild' THEN 'fetch'
            WHEN 'article_products_backfill' THEN 'fetch'
            WHEN 'article_threat_actors_backfill' THEN 'fetch'
            WHEN 'cve_threat_actors_backfill' THEN 'fetch'
            WHEN 'rebuild_vendor_products' THEN 'fetch'
            WHEN 'summarize_article_llm' THEN 'llm_local'
            WHEN 'summarize_article_context_llm' THEN 'llm_local'
            WHEN 'derive_events_from_articles' THEN 'llm_local'
            WHEN 'article_enrich_products' THEN 'llm_local'
            WHEN 'article_enrich_threat_actors' THEN 'llm_local'
            WHEN 'cve_enrich_llm' THEN 'llm_local'
            WHEN 'cve_enrich_threat_actors' THEN 'llm_local'
            WHEN 'enrich_event_summary_llm' THEN 'llm_local'
            WHEN 'event_report_llm' THEN 'llm_local'
            WHEN 'build_daily_brief' THEN 'openai'
            WHEN 'write_article_markdown' THEN 'publish'
            WHEN 'build_site' THEN 'build'
            WHEN 'smoke_test' THEN 'ops'
            ELSE 'default'
        END
        WHERE COALESCE(queue_name, '') = ''
        """
    )
    conn.execute("UPDATE jobs SET available_at = COALESCE(available_at, requested_at)")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_jobs_queue_claim ON jobs (queue_name, status, available_at, requested_at)"
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_jobs_queue_inflight
        ON jobs (queue_name, lease_expires_at)
        WHERE status = 'running'
        """
    )


def _migrate_sources_schedule_state(conn) -> None:
    if not _table_exists(conn, "sources"):
        return
    conn.execute("ALTER TABLE sources ADD COLUMN IF NOT EXISTS last_enqueued_at TEXT NULL")
    conn.execute("ALTER TABLE sources ADD COLUMN IF NOT EXISTS next_due_at TEXT NULL")
    conn.execute("ALTER TABLE sources ADD COLUMN IF NOT EXISTS ingest_job_id TEXT NULL")
    conn.execute("ALTER TABLE sources ADD COLUMN IF NOT EXISTS ingest_started_at TEXT NULL")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_sources_next_due_at ON sources (next_due_at)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_sources_ingest_job_id ON sources (ingest_job_id)")


def _migrate_article_product_prompt_schema_alignment(conn) -> None:
    """Remove a confidence instruction from the active two-field product schema."""
    if not all(
        _table_exists(conn, table)
        for table in ("pipeline_stage_config", "llm_profiles", "llm_prompts")
    ):
        return
    confidence_block = "\n".join(
        [
            "Confidence:",
            "- Assign confidence based on evidence:",
            "  high = explicit product mention (e.g., “FortiOS”, “Exchange Server”)",
            "  medium = product line mentioned without specifics but clear (e.g., “Windows”)",
            "  low = only implied context; use sparingly (prefer omit instead)",
            "",
        ]
    )
    conn.execute(
        """
        UPDATE llm_prompts
        SET system_template = replace(system_template, %s, ''),
            version = CASE
                WHEN version LIKE '%%-schema-aligned' THEN version
                ELSE version || '-schema-aligned'
            END
        WHERE id = (
            SELECT p.prompt_id
            FROM pipeline_stage_config s
            JOIN llm_profiles p ON p.id = s.profile_id
            WHERE s.stage_name = 'article_enrich_products'
        )
          AND position(%s in system_template) > 0
        """,
        (confidence_block, confidence_block),
    )


def _migrate_article_product_user_prompt_schema_alignment(conn) -> None:
    """Align the active article-product user prompt with its two-field schema."""
    if not all(
        _table_exists(conn, table)
        for table in ("pipeline_stage_config", "llm_profiles", "llm_prompts")
    ):
        return
    user_template = "\n".join(
        [
            "Extract vendor/product entities mentioned in the cybersecurity item below for correlation.",
            "",
            "Return valid JSON with exactly this shape:",
            '{"items":[{"vendor":"...","product":"..."}]}',
            "",
            "Rules:",
            "- Each item must contain only vendor and product.",
            "- Only include vendor/product pairs explicitly mentioned or strongly implied by the input.",
            '- Exclude generic terms such as "router", "server", or "malware" unless a named product line is present.',
            "- Do not include confidence, evidence, notes, CVE IDs, or commentary.",
            '- If none are supported, return {"items":[]}.',
            "",
            "Input:",
            "{{input}}",
        ]
    )
    conn.execute(
        """
        UPDATE llm_prompts
        SET user_template = %s,
            version = CASE
                WHEN version LIKE '%%-user-schema-v2' THEN version
                ELSE version || '-user-schema-v2'
            END
        WHERE id = (
            SELECT p.prompt_id
            FROM pipeline_stage_config s
            JOIN llm_profiles p ON p.id = s.profile_id
            WHERE s.stage_name = 'article_enrich_products'
        )
        """,
        (user_template,),
    )


def _migrate_article_evidence_revisions(conn) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS article_evidence_revisions (
            revision_id TEXT PRIMARY KEY,
            article_id BIGINT NOT NULL REFERENCES articles(id) ON DELETE CASCADE,
            source_version TEXT NOT NULL,
            workflow TEXT NOT NULL,
            generation_version TEXT NOT NULL,
            request_version TEXT NOT NULL,
            status TEXT NOT NULL CHECK (status IN
                ('unreviewed', 'accepted', 'held', 'rejected', 'superseded')),
            evidence_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            reviewed_at TEXT NULL,
            reviewed_by TEXT NULL,
            review_reason TEXT NULL,
            superseded_by_revision_id TEXT NULL
                REFERENCES article_evidence_revisions(revision_id),
            UNIQUE(article_id, source_version, generation_version, request_version)
        )
        """
    )
    conn.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_article_evidence_one_accepted
        ON article_evidence_revisions(article_id)
        WHERE status = 'accepted'
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_article_evidence_review_queue
        ON article_evidence_revisions(status, created_at, article_id)
        """
    )


def _migrate_incident_candidates(conn) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS incident_candidates (
            candidate_id TEXT PRIMARY KEY,
            evidence_revision_id TEXT NOT NULL UNIQUE
                REFERENCES article_evidence_revisions(revision_id) ON DELETE RESTRICT,
            article_id BIGINT NOT NULL REFERENCES articles(id) ON DELETE RESTRICT,
            status TEXT NOT NULL CHECK (status IN
                ('suggested', 'held', 'rejected', 'enrolled')),
            kind TEXT NOT NULL,
            title TEXT NOT NULL,
            signals_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            reviewed_at TEXT NULL,
            reviewed_by TEXT NULL,
            review_reason TEXT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_incident_candidates_review_queue
        ON incident_candidates(status, created_at, article_id)
        """
    )


def _migrate_event_ledger_revisions(conn) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS event_ledger_revisions (
            revision_id TEXT PRIMARY KEY,
            ledger_id TEXT NOT NULL,
            predecessor_revision_id TEXT NULL
                REFERENCES event_ledger_revisions(revision_id) ON DELETE RESTRICT,
            status TEXT NOT NULL CHECK (status IN
                ('proposed', 'accepted', 'held', 'rejected', 'superseded', 'withdrawn')),
            change_kind TEXT NOT NULL CHECK (change_kind IN
                ('initial', 'additive', 'correction', 'conflict')),
            ledger_json TEXT NOT NULL,
            change_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            reviewed_at TEXT NULL,
            reviewed_by TEXT NULL,
            review_reason TEXT NULL,
            superseded_by_revision_id TEXT NULL
                REFERENCES event_ledger_revisions(revision_id) ON DELETE RESTRICT
        )
        """
    )
    conn.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_event_ledger_one_open_revision
        ON event_ledger_revisions(ledger_id)
        WHERE status IN ('proposed', 'held')
        """
    )
    conn.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_event_ledger_one_accepted_revision
        ON event_ledger_revisions(ledger_id)
        WHERE status = 'accepted'
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_event_ledger_review_queue
        ON event_ledger_revisions(status, created_at, ledger_id)
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS event_ledger_revision_sources (
            revision_id TEXT NOT NULL
                REFERENCES event_ledger_revisions(revision_id) ON DELETE CASCADE,
            candidate_id TEXT NOT NULL
                REFERENCES incident_candidates(candidate_id) ON DELETE RESTRICT,
            evidence_revision_id TEXT NOT NULL
                REFERENCES article_evidence_revisions(revision_id) ON DELETE RESTRICT,
            article_id BIGINT NOT NULL REFERENCES articles(id) ON DELETE RESTRICT,
            PRIMARY KEY (revision_id, candidate_id),
            UNIQUE (revision_id, evidence_revision_id)
        )
        """
    )


def _migrate_event_ledger_compositions(conn) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS event_ledger_compositions (
            composition_id TEXT PRIMARY KEY,
            ledger_id TEXT NOT NULL,
            ledger_revision_id TEXT NOT NULL
                REFERENCES event_ledger_revisions(revision_id) ON DELETE RESTRICT,
            generation_version TEXT NOT NULL,
            request_version TEXT NOT NULL,
            status TEXT NOT NULL CHECK (status IN
                ('unreviewed', 'accepted', 'held', 'rejected', 'superseded')),
            composition_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            reviewed_at TEXT NULL,
            reviewed_by TEXT NULL,
            review_reason TEXT NULL,
            superseded_by_composition_id TEXT NULL
                REFERENCES event_ledger_compositions(composition_id) ON DELETE RESTRICT,
            UNIQUE (ledger_revision_id, generation_version, request_version)
        )
        """
    )
    conn.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_event_composition_one_accepted
        ON event_ledger_compositions(ledger_id)
        WHERE status='accepted'
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_event_composition_review_queue
        ON event_ledger_compositions(status, created_at, ledger_id)
        """
    )


def _migrate_event_composition_openai_model(conn) -> None:
    if not _table_exists(conn, "llm_models") or not _table_exists(conn, "llm_providers"):
        return
    provider = conn.execute(
        """SELECT id FROM llm_providers
           WHERE lower(name)='openai' AND lower(type)='openai_compatible'
           ORDER BY id LIMIT 1"""
    ).fetchone()
    if not provider:
        return
    existing = conn.execute(
        "SELECT id FROM llm_models WHERE provider_id=%s AND model_name=%s LIMIT 1",
        (provider[0], "gpt-5.6-luna"),
    ).fetchone()
    if existing:
        return
    conn.execute(
        """INSERT INTO llm_models
           (id, provider_id, model_name, max_context, default_params_json, tags_json, is_enabled)
           VALUES (%s,%s,%s,%s,%s,%s,1)""",
        ("model_openai_gpt_5_6_luna", provider[0], "gpt-5.6-luna", 1050000,
         json.dumps({"max_completion_tokens": 4096, "reasoning_effort": "low"}),
        json.dumps(["event_composition", "hosted", "low_cost"])),
    )


def _migrate_dashboard_job_counters(conn) -> None:
    # The lock closes the gap between the one-time seed and trigger installation.
    conn.execute("LOCK TABLE jobs IN SHARE ROW EXCLUSIVE MODE")
    conn.execute("""
        CREATE TABLE dashboard_job_counter_epoch (
            singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
            cutoff TEXT NULL
        )
    """)
    conn.execute("""
        INSERT INTO dashboard_job_counter_epoch(singleton, cutoff)
        SELECT TRUE, COALESCE(
            (SELECT value::jsonb #>> '{}' FROM settings WHERE key='dashboard_job_counts_since'),
            (SELECT value::jsonb #>> '{}' FROM settings WHERE key='dashboard_failures_since'))
    """)
    conn.execute("""
        CREATE TABLE dashboard_job_status_counts (
            job_type TEXT NOT NULL,
            status TEXT NOT NULL,
            scope TEXT NOT NULL CHECK (scope IN ('all', 'since')),
            count BIGINT NOT NULL,
            PRIMARY KEY (job_type, status, scope)
        )
    """)
    conn.execute("""
        INSERT INTO dashboard_job_status_counts(job_type,status,scope,count)
        SELECT job_type,status,'all',COUNT(*) FROM jobs
        WHERE status IN ('succeeded','failed','canceled')
        GROUP BY job_type,status
    """)
    conn.execute("""
        INSERT INTO dashboard_job_status_counts(job_type,status,scope,count)
        SELECT j.job_type,j.status,'since',COUNT(*) FROM jobs j
        CROSS JOIN dashboard_job_counter_epoch e
        WHERE j.status IN ('succeeded','failed')
          AND (e.cutoff IS NULL OR COALESCE(j.finished_at,j.requested_at) >= e.cutoff)
        GROUP BY j.job_type,j.status
    """)
    conn.execute("""
        CREATE FUNCTION dashboard_job_count_delta(
            p_type TEXT, p_status TEXT, p_scope TEXT, p_delta BIGINT
        ) RETURNS VOID LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO dashboard_job_status_counts(job_type,status,scope,count)
            VALUES (p_type,p_status,p_scope,p_delta)
            ON CONFLICT(job_type,status,scope) DO UPDATE
            SET count=dashboard_job_status_counts.count + EXCLUDED.count;
        END $$
    """)
    conn.execute("""
        CREATE FUNCTION dashboard_job_count_transition() RETURNS trigger
        LANGUAGE plpgsql AS $$
        DECLARE cutoff TEXT;
        BEGIN
            IF TG_OP = 'UPDATE' AND OLD.status = NEW.status
               AND OLD.finished_at IS NOT DISTINCT FROM NEW.finished_at
               AND OLD.requested_at IS NOT DISTINCT FROM NEW.requested_at
               AND OLD.job_type = NEW.job_type THEN
                RETURN NEW;
            END IF;
            IF (TG_OP <> 'INSERT' AND OLD.status IN ('succeeded','failed')) OR
               (TG_OP <> 'DELETE' AND NEW.status IN ('succeeded','failed')) THEN
                SELECT e.cutoff INTO cutoff FROM dashboard_job_counter_epoch e
                WHERE singleton=TRUE FOR SHARE;
            END IF;
            IF TG_OP <> 'INSERT' AND OLD.status IN ('succeeded','failed','canceled') THEN
                PERFORM dashboard_job_count_delta(OLD.job_type,OLD.status,'all',-1);
                IF OLD.status IN ('succeeded','failed') AND
                   (cutoff IS NULL OR COALESCE(OLD.finished_at,OLD.requested_at) >= cutoff) THEN
                    PERFORM dashboard_job_count_delta(OLD.job_type,OLD.status,'since',-1);
                END IF;
            END IF;
            IF TG_OP <> 'DELETE' AND NEW.status IN ('succeeded','failed','canceled') THEN
                PERFORM dashboard_job_count_delta(NEW.job_type,NEW.status,'all',1);
                IF NEW.status IN ('succeeded','failed') AND
                   (cutoff IS NULL OR COALESCE(NEW.finished_at,NEW.requested_at) >= cutoff) THEN
                    PERFORM dashboard_job_count_delta(NEW.job_type,NEW.status,'since',1);
                END IF;
            END IF;
            RETURN COALESCE(NEW, OLD);
        END $$
    """)
    conn.execute("""
        CREATE TRIGGER dashboard_job_count_change
        AFTER INSERT OR DELETE OR UPDATE OF status,finished_at,requested_at,job_type
        ON jobs FOR EACH ROW EXECUTE FUNCTION dashboard_job_count_transition()
    """)


def _migrate_source_run_lookup_index(conn) -> None:
    if _table_exists(conn, "source_runs"):
        conn.execute("""CREATE INDEX IF NOT EXISTS idx_source_runs_source_started
                        ON source_runs(source_id, started_at DESC)""")


def _migrate_event_repair_openai_model(conn) -> None:
    if not _table_exists(conn, "llm_models") or not _table_exists(conn, "llm_providers"):
        return
    provider = conn.execute(
        """SELECT id FROM llm_providers
           WHERE lower(name)='openai' AND lower(type)='openai_compatible'
           ORDER BY id LIMIT 1"""
    ).fetchone()
    if not provider:
        return
    existing = conn.execute(
        "SELECT id FROM llm_models WHERE provider_id=%s AND model_name=%s LIMIT 1",
        (provider[0], "gpt-5.6-sol"),
    ).fetchone()
    if existing:
        return
    conn.execute(
        """INSERT INTO llm_models
           (id, provider_id, model_name, max_context, default_params_json, tags_json, is_enabled)
           VALUES (%s,%s,%s,%s,%s,%s,1)""",
        ("model_openai_gpt_5_6_sol", provider[0], "gpt-5.6-sol", 1050000,
         json.dumps({"max_completion_tokens": 2048, "reasoning_effort": "low"}),
         json.dumps(["event_composition_repair", "hosted", "bounded"])),
    )


def _migrate_inference_config(conn) -> None:
    version = "pg_inference_config_074"
    conn.execute("LOCK TABLE schema_migrations IN SHARE ROW EXCLUSIVE MODE")
    if conn.execute(
        "SELECT 1 FROM schema_migrations WHERE version=%s", (version,)
    ).fetchone():
        return
    conn.execute("""
        CREATE TABLE inference_config_revisions (
            revision_id TEXT PRIMARY KEY,
            route_key TEXT NOT NULL,
            snapshot JSON NOT NULL CHECK (json_typeof(snapshot) = 'object'),
            created_by TEXT NOT NULL CHECK (btrim(created_by) <> ''),
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            UNIQUE (route_key, revision_id)
        );
        CREATE INDEX inference_config_revision_history
            ON inference_config_revisions(route_key, created_at DESC, revision_id);

        CREATE TABLE inference_config_current (
            route_key TEXT PRIMARY KEY,
            revision_id TEXT,
            generation BIGINT NOT NULL DEFAULT 0 CHECK (generation >= 0),
            CHECK (generation > 0 OR revision_id IS NULL),
            FOREIGN KEY (route_key, revision_id)
                REFERENCES inference_config_revisions(route_key, revision_id)
        );

        CREATE TABLE inference_config_audit (
            route_key TEXT NOT NULL,
            generation BIGINT NOT NULL CHECK (generation > 0),
            action TEXT NOT NULL CHECK (action IN ('activate', 'rollback')),
            from_revision_id TEXT,
            to_revision_id TEXT,
            actor TEXT NOT NULL CHECK (btrim(actor) <> ''),
            reason TEXT NOT NULL CHECK (btrim(reason) <> ''),
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (route_key, generation),
            CHECK (from_revision_id IS DISTINCT FROM to_revision_id),
            CHECK (action <> 'activate' OR to_revision_id IS NOT NULL),
            FOREIGN KEY (route_key, from_revision_id)
                REFERENCES inference_config_revisions(route_key, revision_id),
            FOREIGN KEY (route_key, to_revision_id)
                REFERENCES inference_config_revisions(route_key, revision_id)
        );
        CREATE INDEX inference_config_audit_target
            ON inference_config_audit(route_key, to_revision_id);

        CREATE FUNCTION refuse_inference_config_mutation() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = TG_TABLE_NAME || ' is append-only';
        END $$;
        CREATE TRIGGER inference_config_revisions_immutable
            BEFORE UPDATE OR DELETE OR TRUNCATE ON inference_config_revisions
            FOR EACH STATEMENT EXECUTE FUNCTION refuse_inference_config_mutation();
        CREATE TRIGGER inference_config_audit_immutable
            BEFORE UPDATE OR DELETE OR TRUNCATE ON inference_config_audit
            FOR EACH STATEMENT EXECUTE FUNCTION refuse_inference_config_mutation();
    """)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        (version, utc_now_iso()),
    )


def _migrate_inference_provenance(conn) -> None:
    version = "pg_inference_provenance_076"
    conn.execute("LOCK TABLE schema_migrations IN SHARE ROW EXCLUSIVE MODE")
    if conn.execute("SELECT 1 FROM schema_migrations WHERE version=%s", (version,)).fetchone():
        return
    conn.execute("""
        CREATE TABLE inference_job_inputs (
            job_id TEXT NOT NULL,
            route_key TEXT NOT NULL,
            revision_id TEXT NOT NULL,
            input_sha256 TEXT NOT NULL CHECK (input_sha256 ~ '^[0-9a-f]{64}$'),
            PRIMARY KEY (job_id, route_key),
            FOREIGN KEY (route_key, revision_id)
                REFERENCES inference_config_revisions(route_key, revision_id)
        );
        CREATE TABLE inference_config_evaluations (
            revision_id TEXT NOT NULL REFERENCES inference_config_revisions(revision_id),
            input_sha256 TEXT NOT NULL CHECK (input_sha256 ~ '^[0-9a-f]{64}$'),
            schema_valid BOOLEAN NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (revision_id, input_sha256)
        );
    """)
    conn.execute("INSERT INTO schema_migrations(version, applied_at) VALUES (%s,%s)",
                 (version, utc_now_iso()))


def _migrate_inference_evaluation_output(conn) -> None:
    version = "pg_inference_evaluation_output_077"
    conn.execute("LOCK TABLE schema_migrations IN SHARE ROW EXCLUSIVE MODE")
    if conn.execute("SELECT 1 FROM schema_migrations WHERE version=%s", (version,)).fetchone():
        return
    conn.execute("ALTER TABLE inference_config_evaluations ADD COLUMN result_json JSONB")
    conn.execute("INSERT INTO schema_migrations(version, applied_at) VALUES (%s,%s)",
                 (version, utc_now_iso()))


def _migrate_admin_oidc_state(conn) -> None:
    version = "pg_admin_oidc_state_078"
    conn.execute("LOCK TABLE schema_migrations IN SHARE ROW EXCLUSIVE MODE")
    if conn.execute(
        "SELECT 1 FROM schema_migrations WHERE version=%s", (version,)
    ).fetchone():
        return
    conn.execute("""
        CREATE TABLE admin_oidc_state (
            scope text NOT NULL,
            kind text NOT NULL,
            id_hash text NOT NULL,
            payload jsonb NOT NULL,
            expires_at timestamptz NOT NULL,
            PRIMARY KEY (scope, kind, id_hash)
        );
        CREATE INDEX admin_oidc_state_expires_idx ON admin_oidc_state (expires_at);
    """)
    conn.execute(
        "INSERT INTO schema_migrations (version, applied_at) VALUES (%s, %s)",
        (version, utc_now_iso()),
    )

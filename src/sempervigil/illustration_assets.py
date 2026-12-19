"""Reusable illustration metadata; API usage remains in the canonical ledger."""

import json


SCHEMA = (
    """CREATE TABLE IF NOT EXISTS illustration_assets (
        id UUID PRIMARY KEY REFERENCES openai_budget_calls(id),
        source_article_id BIGINT NOT NULL REFERENCES articles(id),
        source_job_id TEXT NOT NULL UNIQUE,
        subject TEXT NOT NULL,
        themes JSONB, depicted_objects JSONB, depicted_entities JSONB, geography JSONB,
        classification TEXT NOT NULL CHECK (classification IN ('unreviewed','conceptual','incident_specific')),
        reuse_restrictions JSONB NOT NULL,
        alt_text TEXT NOT NULL, prompt TEXT NOT NULL, style_version TEXT NOT NULL,
        model TEXT NOT NULL, quality TEXT NOT NULL, generated_at TIMESTAMPTZ NOT NULL,
        file_path TEXT NOT NULL, mime_type TEXT NOT NULL,
        width INTEGER NOT NULL, height INTEGER NOT NULL, bytes INTEGER NOT NULL, sha256 TEXT NOT NULL
    )""",
    """CREATE TABLE IF NOT EXISTS article_illustration_assignments (
        article_id BIGINT NOT NULL REFERENCES articles(id),
        asset_id UUID NOT NULL REFERENCES illustration_assets(id),
        assigned_at TIMESTAMPTZ NOT NULL DEFAULT now(), published_at TIMESTAMPTZ, retired_at TIMESTAMPTZ,
        PRIMARY KEY (article_id, asset_id)
    )""",
    """CREATE UNIQUE INDEX IF NOT EXISTS article_illustration_active_idx
        ON article_illustration_assignments(article_id) WHERE published_at IS NOT NULL AND retired_at IS NULL""",
)


def assign(conn, article_id, asset_id):
    conn.execute("""INSERT INTO article_illustration_assignments(article_id,asset_id)
        VALUES (%s,%s) ON CONFLICT DO NOTHING""", (article_id, asset_id))


def record(conn, *, asset_id, article_id, job_id, subject, prompt, style_version,
           model, quality, generated_at, metadata):
    conn.execute("""INSERT INTO illustration_assets
        (id,source_article_id,source_job_id,subject,classification,reuse_restrictions,alt_text,
         prompt,style_version,model,quality,generated_at,file_path,mime_type,width,height,bytes,sha256)
        VALUES (%s,%s,%s,%s,'unreviewed',%s::jsonb,%s,%s,%s,%s,%s,%s,%s,'image/webp',%s,%s,%s,%s)
        ON CONFLICT (id) DO NOTHING""",
                 (asset_id, article_id, job_id, subject, json.dumps(["editorial_review_required"]),
                  metadata["alt"], prompt, style_version, model, quality, generated_at, metadata["url"],
                  metadata["width"], metadata["height"], metadata["bytes"], metadata["sha256"]))
    assign(conn, article_id, asset_id)
    conn.commit()


def mark_published(conn, article_id, asset_id):
    conn.execute("""UPDATE article_illustration_assignments SET published_at=COALESCE(published_at,now())
        WHERE article_id=%s AND asset_id=%s AND retired_at IS NULL""", (article_id, asset_id))
    conn.commit()

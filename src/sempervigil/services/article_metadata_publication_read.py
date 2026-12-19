"""Read verified article tags without loading inference or provider code."""

from ..article_evidence import source_for
from .. import storage

ROUTE = "article_metadata"
MANAGED_TAGS = frozenset({"regulatory", "ai-security", "breach", "compromise"})


def publication_key(article_id):
    return f"inference.article_metadata_published.{article_id}"


def published_tags(conn, article_id):
    record = storage.get_setting(conn, publication_key(article_id), None)
    if not isinstance(record, dict) or not isinstance(record.get("tags"), list):
        return None
    current = conn.execute(
        "SELECT revision_id, generation FROM inference_config_current WHERE route_key=%s", (ROUTE,),
    ).fetchone()
    if not current or record.get("current") != {"revision_id": current[0], "generation": current[1]}:
        return None
    article = storage.get_article_by_id(conn, article_id)
    if not article or article.get("suppressed"):
        return None
    try:
        source = source_for(article)["source_version"]
    except ValueError:
        return None
    if source != record.get("source_version"):
        return None
    return {tag for tag in record["tags"] if isinstance(tag, str) and tag in MANAGED_TAGS}

import logging
import re
from typing import Optional, Sequence, Tuple, List, Dict, Any
from urllib.parse import urlparse
from base64 import b64decode
from uuid import UUID

from fastapi import HTTPException, status

from sqlalchemy import text
from sqlalchemy.orm import Session

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding

import dns.resolver
import requests
import yaml
import json
import uuid as uuid_lib
from datetime import date

from services.locks import NS_PULL_MANIFEST, advisory_lock

logger = logging.getLogger(__name__)

def refresh_manifest_for_provider(
    db: Session, provider_uuid: UUID
) -> Dict[str, Any]:
    """Acquire the per-provider advisory lock, fetch metadata, and run
    pull_manifest.

    Returns {"status": "busy", ...} when the lock is already held by another
    session. Raises HTTPException for missing providers or infrastructure
    errors. Otherwise returns the pull_manifest result dict.
    """
    provider_key = str(provider_uuid)

    with advisory_lock(db, NS_PULL_MANIFEST, provider_key) as acquired:
        if not acquired:
            return {
                "status": "busy",
                "message": "This provider is currently being processed. Please try again later.",
                "provider_uuid": provider_key,
            }

        try:
            row = db.execute(
                text("SELECT metadata FROM provider WHERE provider_uuid = :provider_uuid"),
                {"provider_uuid": provider_uuid},
            ).fetchone()

            if not row:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND, detail="Provider not found"
                )

            return pull_manifest(provider_uuid, row[0], db)

        except HTTPException:
            raise
        except Exception as e:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=f"Unexpected error: {e}",
            )

def get_private_key(db: Session) -> Optional[str]:
    result = db.execute(
        text("SELECT private_key FROM ql_cred WHERE is_active = TRUE ORDER BY created_at DESC LIMIT 1")
    ).fetchone()
    return result[0] if result else None


def decrypt_auth_value(encrypted_b64: str, private_key_pem: str) -> str:
    # SHA-1/MGF1-SHA-1 matches the pycryptodome PKCS1_OAEP default we previously
    # used, so existing clients that encrypt against our published public key
    # continue to work without re-encrypting their secrets.
    pem = private_key_pem.encode("utf-8") if isinstance(private_key_pem, str) else private_key_pem
    key = serialization.load_pem_private_key(pem, password=None)
    plaintext = key.decrypt(
        b64decode(encrypted_b64),
        padding.OAEP(
            mgf=padding.MGF1(algorithm=hashes.SHA1()),
            algorithm=hashes.SHA1(),
            label=None,
        ),
    )
    return plaintext.decode("utf-8")


def extract_schac(metadata: Dict) -> Optional[str]:
    for identifier in metadata.get("identifiers", []):
        if identifier.get("resource") == "SCHAC":
            return identifier.get("identifier")
    return None


def pull_manifest(provider_uuid: str, metadata: Dict, db: Session) -> Dict[str, Any]:
    """
    Pulls a manifest file for the given provider
    """

    schac_identifier = extract_schac(metadata)
    website_link = metadata.get("website_link")
    extra_locations = [
        row["location"] for row in list_manifest_locations(db, provider_uuid)
    ]

    if not schac_identifier and not website_link and not extra_locations:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Neither SCHAC identifier, website nor manifest location override found",
        )

    test_combinations = prepare_test_combinations(
        schac_identifier, website_link, extra_locations
    )

    manifest_url = None
    manifest_data = None

    sources_processed = False
    new_source_version_created = False

    for test in test_combinations:
        if test["domain"] is None:
            continue

        test["check"] = False
        manifest_url = None
        manifest_data = None

        if test["type"] == "DNS":
            manifest_url, manifest_data = validate_manifest_url(get_txt_records(test["domain"]))
        elif test["type"] == ".well-known":
            manifest_url, manifest_data = check_well_known(test["domain"])
        elif test["type"] == "URL":
            manifest_url, manifest_data = validate_manifest_url(test["domain"])

        if manifest_url:
            test["path"] = manifest_url
            if manifest_data:
                sources_processed, new_source_version_created = process_manifest(provider_uuid, manifest_data, db)
                if sources_processed:
                    test["check"] = True
                    break

    db.execute(
        text("""
            UPDATE provider
            SET manifest_json = CAST(:manifest_json AS jsonb),
                last_manifest_pull = NOW()
            WHERE provider_uuid = :provider_uuid
        """),
        {"manifest_json": json.dumps(test_combinations), "provider_uuid": str(provider_uuid)},
    )

    db.commit()

    return {
        "status": "success",
        "provider_uuid": str(provider_uuid),
        "schac_domain": schac_identifier,
        "website_link": website_link,
        "manifest_url": manifest_url,
        "manifest_found": sources_processed,
        "manifest_json": test_combinations,
        "sources_processed": sources_processed,
        "new_source_version_created": new_source_version_created,
    }


def _normalise_source_auth(
    source_auth: Dict[str, Any], source_uuid: Optional[str], db: Session
) -> Optional[Dict[str, Any]]:
    """Validate a source's `auth` block and decrypt any encrypted secrets.

    Returns the cleaned dict (cleartext) ready to persist into source.source_auth,
    or None if the block is malformed and should be dropped.
    """
    auth_type = source_auth.get("type")

    if auth_type == "httpheader":
        encrypted_value = source_auth.get("value")
        if encrypted_value:
            try:
                source_auth["value"] = decrypt_auth_value(
                    encrypted_value, get_private_key(db)
                )
            except Exception:
                logger.warning(f"Failed to decrypt auth for source {source_uuid}")
        return source_auth

    if auth_type == "oauth2.0":
        if not source_auth.get("token_endpoint"):
            logger.warning(
                f"Skipping oauth2.0 auth for source {source_uuid}: token_endpoint is required"
            )
            return None

        has_id = bool(source_auth.get("client_id"))
        has_secret = bool(source_auth.get("client_secret"))
        if has_id != has_secret:
            logger.warning(
                f"Skipping oauth2.0 inline credentials for source {source_uuid}: "
                "client_id and client_secret must both be present, or both omitted"
            )
            source_auth.pop("client_id", None)
            source_auth.pop("client_secret", None)
        elif has_secret:
            try:
                source_auth["client_secret"] = decrypt_auth_value(
                    source_auth["client_secret"], get_private_key(db)
                )
            except Exception:
                logger.warning(
                    f"Failed to decrypt oauth2.0 client_secret for source {source_uuid}"
                )
                source_auth.pop("client_id", None)
                source_auth.pop("client_secret", None)
        return source_auth

    return source_auth


def process_manifest(provider_uuid: str, manifest_data: Dict, db: Session) -> Tuple[bool, bool]:
    """
    Process manifest_data and update DB accordingly

    Return: has a valid list of sources?, new version created?
    """
    sources_processed = False
    new_source_version_created = False

    if isinstance(manifest_data, dict) and "sources" in manifest_data:
        sources = manifest_data["sources"]
        if sources:
            sources_processed = True

            latest_version = db.execute(
                text("""
                    SELECT source_version_uuid, version_date, version_id, source_json
                    FROM source_version
                    WHERE provider_uuid = :provider_uuid
                    ORDER BY version_date DESC, version_id DESC
                    LIMIT 1
                """),
                {"provider_uuid": provider_uuid},
            ).fetchone()

            if not (latest_version and json.dumps(latest_version[3], sort_keys=True) == json.dumps(sources, sort_keys=True)):

                today = date.today().isoformat()
                version_id = 1
                if latest_version and latest_version[1].isoformat() == today:
                    version_id = latest_version[2] + 1

                source_uuid_json = [
                    {**source, "source_uuid": str(uuid_lib.uuid4())}
                    for source in sources
                ]

                new_version_result = db.execute(
                    text("""
                        INSERT INTO source_version
                        (provider_uuid, version_date, version_id, source_json, source_uuid_json)
                        VALUES
                        (:provider_uuid, :version_date, :version_id,
                         CAST(:source_json AS jsonb), CAST(:source_uuid_json AS jsonb))
                        RETURNING source_version_uuid
                    """),
                    {
                        "provider_uuid": provider_uuid,
                        "version_date": today,
                        "version_id": version_id,
                        "source_json": json.dumps(sources),
                        "source_uuid_json": json.dumps(source_uuid_json),
                    },
                ).fetchone()

                source_version_uuid = new_version_result[0]

                source_records = []
                for item in source_uuid_json:
                    if not (item.get("source_uuid") and item.get("path") and item.get("type")):
                        continue
                    source_auth = item.pop("auth", None)
                    if isinstance(source_auth, dict):
                        source_auth = _normalise_source_auth(
                            source_auth, item.get("source_uuid"), db
                        )
                    source_records.append({
                        "source_uuid": item.pop("source_uuid"),
                        "source_version_uuid": source_version_uuid,
                        "source_id": item.pop("id", None),
                        "source_path": item.pop("path"),
                        "source_type": item.pop("type"),
                        "source_version": item.pop("version", None),
                        "source_name": item.pop("name", ""),
                        "source_refresh": int(item.pop("refresh", 0)),
                        "source_auth": json.dumps(source_auth) if source_auth else None,
                        "source_headers": json.dumps(item.pop("headers")) if "headers" in item else None,
                        "source_parameters": json.dumps(item.pop("queryParameters")) if "queryParameters" in item else None,
                        "source_other": json.dumps(item) if item else None,
                    })

                if source_records:
                    db.execute(
                        text("""
                            INSERT INTO source
                            (source_uuid, source_version_uuid, source_id, source_path, source_type, source_version, source_name, source_refresh, source_auth, source_headers, source_parameters, source_other)
                            VALUES
                            (:source_uuid, :source_version_uuid, :source_id, :source_path, :source_type, :source_version, :source_name, :source_refresh, CAST(:source_auth AS jsonb), CAST(:source_headers AS jsonb), CAST(:source_parameters AS jsonb), CAST(:source_other AS jsonb) )
                        """),
                        source_records,
                    )

                new_source_version_created = True

    return sources_processed, new_source_version_created


def get_txt_records(domain: str) -> Optional[str]:
    if not domain:
        return None
    try:
        answers = dns.resolver.resolve(domain, 'TXT')
        for rdata in answers:
            txt_record = ''.join(
                rdata.strings[0].decode() if isinstance(rdata.strings[0], bytes) else rdata.strings[0]
            )
            if "m=" in txt_record:
                return txt_record.split("m=")[-1].strip()
        return None
    except (dns.resolver.NoAnswer, dns.resolver.NXDOMAIN, Exception):
        return None


def check_well_known(domain: str) -> Tuple[Optional[str], Optional[dict]]:
    if not domain:
        return None, None

    base_url = f"https://{domain}"
    well_known_paths = [
        "/.well-known/quality-link-manifest",
        "/.well-known/quality-link-manifest.json",
        "/.well-known/quality-link-manifest.yaml",
    ]

    invalid_url = None

    for path in well_known_paths:
        manifest_url, manifest_data = validate_manifest_url(f"{base_url.rstrip('/')}{path}")
        if manifest_data is not None:
            # JSON or YAML data could be parsed
            return manifest_url, manifest_data
        elif manifest_url is not None:
            # last URL returned 200 code but could not be parsed
            invalid_url = manifest_url

    return invalid_url, None


def validate_manifest_url(url: str) -> Tuple[Optional[str], Optional[dict]]:
    if not url:
        return None, None
    try:
        manifest_resp = requests.get(url, timeout=30)
        if manifest_resp.status_code == 200:
            content_type = manifest_resp.headers.get("content-type", "")
            if content_type.startswith("application/json") or url.endswith(".json"):
                try:
                    return url, manifest_resp.json()
                except requests.exceptions.JSONDecodeError:
                    return url, None
            if (
                content_type.startswith("application/yaml")
                or content_type.startswith("application/x-yaml")
                or url.endswith(".yaml")
                or url.endswith(".yml")
            ):
                try:
                    return url, yaml.safe_load(manifest_resp.text)
                except yaml.YAMLError:
                    return url, None
            return url, None
        return None, None
    except Exception:
        return None, None


def prepare_test_combinations(
    schac_identifier: Optional[str],
    website_link: Optional[str],
    extra_locations: Sequence[str] = (),
) -> List[dict]:
    """Build the ordered list of manifest probes for a provider.

    Locally configured overrides (``extra_locations``) come first, so that a
    working override wins over the DEQAR-derived probes; those follow as a
    fallback. A location starting with ``http(s)://`` is fetched directly
    (type ``URL``), anything else is a domain probed via DNS TXT and
    ``.well-known``. Duplicate (domain, type) pairs are probed only once.
    """
    tested_combinations: set = set()
    test_combinations: List[dict] = []

    def add(domain: str, probe_type: str, override: bool = False) -> None:
        if (domain, probe_type) in tested_combinations:
            return
        tested_combinations.add((domain, probe_type))
        probe = {"domain": domain, "type": probe_type, "check": None, "path": None}
        if override:
            probe["override"] = True
        test_combinations.append(probe)

    for location in extra_locations:
        if location.startswith(("https://", "http://")):
            add(location, "URL", override=True)
        else:
            add(location, "DNS", override=True)
            add(location, ".well-known", override=True)

    if schac_identifier:
        add(schac_identifier, "DNS")
        add(schac_identifier, ".well-known")

    if website_link:
        parsed_url = urlparse(website_link)
        if not parsed_url.scheme:
            website_link = f"https://{website_link}"
            parsed_url = urlparse(website_link)

        root_domain = parsed_url.netloc
        add(root_domain, "DNS")
        add(root_domain, ".well-known")

        root_domain_no_www = root_domain.replace("www.", "")
        add(root_domain_no_www, "DNS")
        add(root_domain_no_www, ".well-known")

    return test_combinations


# --- locally maintained manifest locations (overrides) ----------------------

_HOSTNAME_RE = re.compile(
    r"^(?=.{1,253}$)(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z0-9-]{2,63}$"
)


def normalise_manifest_location(value: str) -> str:
    """Return the canonical form of a manifest location, or raise ValueError.

    Accepts a bare hostname (``test.uni.eu``) or a full ``http(s)://`` URL. A URL
    with no path (``https://test.uni.eu/``) is reduced to its hostname, so it is
    probed like a domain (DNS TXT + ``.well-known``).
    """
    value = (value or "").strip()
    parsed = urlparse(value)
    if parsed.scheme and parsed.netloc:
        if parsed.scheme not in ("https", "http"):
            raise ValueError("Only http(s):// manifest URLs are supported")
        if parsed.path not in ("", "/") or parsed.query:
            return value
        value = parsed.netloc

    host = value.rstrip("/").lower()
    if not _HOSTNAME_RE.match(host):
        raise ValueError(
            f"'{value}' is neither a hostname nor an http(s):// URL "
            "(for a host with a port or a non-standard path, give the full manifest URL)"
        )
    return host


def list_manifest_locations(
    db: Session, provider_uuid: Optional[UUID] = None
) -> List[Dict[str, Any]]:
    """Manifest location overrides of one provider, or of all providers."""
    rows = db.execute(
        text("""
            SELECT l.provider_uuid, p.provider_name, p.deqar_id, l.location, l.note, l.created_at
            FROM provider_manifest_location l
            JOIN provider p ON p.provider_uuid = l.provider_uuid
            WHERE CAST(:provider_uuid AS uuid) IS NULL OR l.provider_uuid = CAST(:provider_uuid AS uuid)
            ORDER BY p.provider_name, l.created_at
        """),
        {"provider_uuid": str(provider_uuid) if provider_uuid else None},
    ).mappings().fetchall()
    return [dict(row) for row in rows]


def add_manifest_location(
    db: Session, provider_uuid: UUID, location: str, note: Optional[str] = None
) -> str:
    """Add (or update the note of) a manifest location override.

    Returns the normalised location; raises ValueError for invalid input.
    """
    location = normalise_manifest_location(location)
    db.execute(
        text("""
            INSERT INTO provider_manifest_location (provider_uuid, location, note)
            VALUES (:provider_uuid, :location, :note)
            ON CONFLICT (provider_uuid, location) DO UPDATE SET note = EXCLUDED.note
        """),
        {"provider_uuid": str(provider_uuid), "location": location, "note": note},
    )
    db.commit()
    return location


def delete_manifest_location(db: Session, provider_uuid: UUID, location: str) -> bool:
    """Remove a manifest location override; returns whether one was deleted."""
    try:
        location = normalise_manifest_location(location)
    except ValueError:
        location = (location or "").strip()
    result = db.execute(
        text("""
            DELETE FROM provider_manifest_location
            WHERE provider_uuid = :provider_uuid AND location = :location
        """),
        {"provider_uuid": str(provider_uuid), "location": location},
    )
    db.commit()
    return bool(result.rowcount)

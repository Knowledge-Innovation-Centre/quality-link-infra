"""MOOChub (v3 and v4) data source.

Spec: https://github.com/MOOChub/schema

Both versions are JSON:API documents (`links` + `data[]`) paginated through
`links.next`. v3 carries flat course objects (dates, mode and offers on the
course); v4 is a mixed catalogue (courses, programs, credentials, persons,
organizations, locations) with dated offerings in `hasCourseInstance`.

Version negotiation follows the spec on the sending side (`Accept: …;
moochub-version=N`) but is liberal on the receiving side: the response's
`Content-Type` version wins if present, otherwise the manifest version,
otherwise the version is guessed per item from its shape.
"""

import logging
import re
import uuid
from collections import Counter
from typing import Any, Dict, Iterable, List, Optional, Tuple

import requests
from rdflib import BNode, Graph, Literal, Namespace, RDF, URIRef
from rdflib.namespace import DCTERMS, FOAF, OWL, SKOS, XSD

from services.vocabulary import language_tag_to_uri

from .base import (
    DataSourceType,
    ELM,
    country_code_to_uri,
    currency_code_to_uri,
    get_date_datatype,
    isced_f_code_to_uri,
)

logger = logging.getLogger(__name__)

QL = Namespace("http://data.quality-link.eu/ontology/v1#")

MEDIA_TYPE = "application/vnd.api+json"
SUPPORTED_VERSIONS = (3, 4)
MAX_PAGES = 1000

ECTS = URIRef("http://data.europa.eu/snb/education-credit/6fcec5c5af")
ESCO_SKILL_PREFIX = "http://data.europa.eu/esco/skill/"

_VERSION_PARAM_RE = re.compile(r"moochub-version\s*=\s*\"?v?(\d+)", re.IGNORECASE)
_MANIFEST_VERSION_RE = re.compile(r"^v?([34])$", re.IGNORECASE)
_EQF_URI_RE = re.compile(r"^https?://data\.europa\.eu/snb/eqf/([1-8])$")
_KIM_LEVEL_RE = re.compile(r"/educationalLevel/level_([5-8])$")
_ISCED_IN_URL_RE = re.compile(r"(\d{2,4})/?$")

_MODE_ONLINE = URIRef("http://data.europa.eu/snb/learning-assessment/920fbb3cbe")
_MODE_PRESENTIAL = URIRef("http://data.europa.eu/snb/learning-assessment/9191af2ed9")
_MODE_HYBRID = URIRef("http://data.europa.eu/snb/learning-assessment/c_3a90b26d")
# synchronous / asynchronous describe pacing, not place: no ELM mode.
MODE_MAP = {
    "online": _MODE_ONLINE,
    "onsite": _MODE_PRESENTIAL,
    "blended": _MODE_HYBRID,
}

# JSON:API resource types we harvest as learning opportunity specifications.
COURSE_TYPES = {"courses", "course"}
PROGRAM_TYPES = {"programs", "program"}
V4_ONLY_TYPES = {"programs", "credentials", "persons", "organizations", "locations"}

_V4_COURSE_KEYS = ("hasCourseInstance", "timeRequired", "learningOutcomeSummary", "coursePrerequisites")
_V3_COURSE_KEYS = ("learningResourceType", "workload", "offer", "access", "hollandCode",
                   "contentLocation", "courseMode", "startDate", "endDate")


# ---------------------------------------------------------------------------
# Version helpers
# ---------------------------------------------------------------------------

def parse_manifest_version(value: Any) -> Optional[int]:
    """Return 3 or 4 for a manifest version, None if unspecified.

    Raises ValueError for anything other than 3 / 4 (optionally `v`-prefixed).
    """
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    m = _MANIFEST_VERSION_RE.match(text)
    if not m:
        raise ValueError(f"MOOChub version must be 3 or 4, got {value!r}")
    return int(m.group(1))


def version_from_content_type(content_type: Optional[str]) -> Optional[int]:
    """Extract the major MOOChub version from a Content-Type header, if any."""
    if not content_type:
        return None
    m = _VERSION_PARAM_RE.search(content_type)
    if not m:
        return None
    major = int(m.group(1))
    if major not in SUPPORTED_VERSIONS:
        logger.warning("Ignoring unsupported moochub-version in Content-Type %r", content_type)
        return None
    return major


def detect_version(item: Dict) -> Tuple[int, bool]:
    """Guess the MOOChub version of one JSON:API item from its shape.

    Returns (version, confident). Ties or no signals default to v4.
    """
    v3 = v4 = 0
    if str(item.get("type") or "").lower() in V4_ONLY_TYPES:
        v4 += 3
    attrs = item.get("attributes") if isinstance(item.get("attributes"), dict) else {}

    context = attrs.get("@context")
    if context and "moochub/4" in str(context):
        v4 += 3

    name = attrs.get("name")
    if isinstance(name, dict):
        v4 += 2
    elif isinstance(name, str):
        v3 += 2

    description = attrs.get("description")
    if isinstance(description, list):
        v4 += 1
    elif isinstance(description, str):
        v3 += 1

    v4 += sum(1 for k in _V4_COURSE_KEYS if k in attrs)
    v3 += sum(1 for k in _V3_COURSE_KEYS if k in attrs)

    credits = attrs.get("numberOfCredits")
    if isinstance(credits, list):
        v4 += 1
    elif isinstance(credits, (int, float)) and not isinstance(credits, bool):
        v3 += 1

    if v3 > v4:
        return 3, True
    return 4, v4 > v3


# ---------------------------------------------------------------------------
# Value helpers
# ---------------------------------------------------------------------------

def _as_list(value: Any) -> List:
    """Wrap a single object in a list; drop None."""
    if value is None:
        return []
    if isinstance(value, list):
        return [v for v in value if v is not None]
    return [value]


def _text(value: Any) -> str:
    """Pick one string out of the localized-text shapes MOOChub uses.

    Handles plain strings, v4 LocalizedString `{"en": "…"}`, v4 RichText
    `[{text, inLanguage, encodingFormat}]` and v3 MultilingualLabel
    `[{inLanguage, name}]`. Prefers English, else the first value.
    """
    if value is None:
        return ""
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, dict):
        # LocalizedString: language → text
        for lang, text in value.items():
            if isinstance(lang, str) and lang.lower().startswith("en") and isinstance(text, str):
                return text.strip()
        for text in value.values():
            if isinstance(text, str) and text.strip():
                return text.strip()
        return ""
    if isinstance(value, list):
        candidates: List[Tuple[str, str]] = []
        for entry in value:
            if isinstance(entry, str):
                candidates.append(("", entry))
            elif isinstance(entry, dict):
                text = entry.get("text") if "text" in entry else entry.get("name")
                if isinstance(text, str) and text.strip():
                    candidates.append((str(entry.get("inLanguage") or ""), text))
        for lang, text in candidates:
            if lang.lower().startswith("en"):
                return text.strip()
        return candidates[0][1].strip() if candidates else ""
    return ""


def _semantic_id(item: Dict) -> Optional[str]:
    attrs = item.get("attributes") if isinstance(item.get("attributes"), dict) else {}
    sid = attrs.get("id") or item.get("id")
    return str(sid) if sid not in (None, "") else None


def _ref_ids(refs: Any) -> Iterable[str]:
    for ref in _as_list(refs):
        if isinstance(ref, dict) and ref.get("id"):
            yield str(ref["id"])
        elif isinstance(ref, str) and ref:
            yield ref


class MoochubDataSource(DataSourceType):
    """MOOChub (v3 and v4) data source."""

    def __init__(self, source: Dict):
        super().__init__(source)
        # semantic id / JSON:API id → QL URI of every course and program in the feed
        self._uri_by_id: Dict[str, URIRef] = {}

    # --- fetching ---------------------------------------------------------

    def _do_fetch(self, session):
        requested = parse_manifest_version(self.source.get("version"))
        url = self.source["path"]
        logger.info("MOOChub request to %s (requested version: %s)", url,
                    f"v{requested}" if requested else "unspecified")

        params: Dict[str, Any] = {}
        if self.source.get("parameters"):
            params.update(self.source["parameters"])
        if self.source.get("pageSize"):
            params.setdefault("page[size]", self.source["pageSize"])
        if requested == 4:
            params.setdefault("filter[type]", "courses,programs")

        items: List[Tuple[Dict, Optional[int]]] = []  # (item, header/manifest version)
        seen_urls = set()
        page_versions = set()
        page_count = 0
        next_url: Optional[str] = url

        while next_url:
            if next_url in seen_urls:
                logger.warning("MOOChub pagination loops back to %s — stopping", next_url)
                break
            if page_count >= MAX_PAGES:
                logger.warning("MOOChub pagination exceeded %s pages — stopping", MAX_PAGES)
                break
            seen_urls.add(next_url)

            response = self._get_page(session, next_url, params if page_count == 0 else None, requested)
            page_count += 1
            data = self._parse_json(response)

            header_version = version_from_content_type(response.headers.get("Content-Type"))
            if header_version is not None:
                if requested is not None and header_version != requested:
                    logger.warning(
                        "MOOChub: requested v%s, server sent v%s; using v%s",
                        requested, header_version, header_version,
                    )
                if page_versions and header_version not in page_versions:
                    logger.warning("MOOChub: version changed to v%s on page %s", header_version, page_count)
                page_versions.add(header_version)
            page_version = header_version or requested

            page_items = data.get("data") if isinstance(data, dict) else data
            page_items = [i for i in _as_list(page_items) if isinstance(i, dict)]
            logger.info("MOOChub page %s: %s items", page_count, len(page_items))
            items.extend((item, page_version) for item in page_items)

            links = data.get("links") if isinstance(data, dict) else None
            next_url = links.get("next") if isinstance(links, dict) else None
            if next_url is not None and not isinstance(next_url, str):
                next_url = next_url.get("href") if isinstance(next_url, dict) else None

        # Resolve versions and select harvestable items
        version_counts: Counter = Counter()
        resolved: List[Tuple[Dict, int, str]] = []  # (item, version, kind)
        for item, version in items:
            if version is None:
                version, confident = detect_version(item)
                version_counts[f"v{version} (detected{'' if confident else ', default'})"] += 1
            else:
                version_counts[f"v{version}"] += 1
            kind = self._item_kind(item, version)
            if kind is None:
                logger.debug("MOOChub: skipping item %s of type %r", item.get("id"), item.get("type"))
                continue
            resolved.append((item, version, kind))
        if version_counts:
            logger.info(
                "MOOChub version: %s",
                ", ".join(f"{n} items {label}" for label, n in sorted(version_counts.items())),
            )

        # First pass: semantic id → QL URI, so cross references resolve anywhere in the feed
        self._uri_by_id = {}
        for item, _version, kind in resolved:
            uri = self._item_uri(item, kind)
            if uri is None:
                continue
            for sid in {_semantic_id(item), str(item.get("id") or "")}:
                if sid:
                    self._uri_by_id.setdefault(sid, uri)

        graph = Graph()
        graph.bind("ql", QL)
        graph.bind("elm", ELM)
        graph.bind("dcterms", DCTERMS)

        success_count = 0
        failed_count = 0
        for item, version, kind in resolved:
            try:
                if kind == "program":
                    ok = self.map_program_to_rdf(item, graph)
                elif version == 3:
                    ok = self.map_course_v3_to_rdf(item, graph)
                else:
                    ok = self.map_course_v4_to_rdf(item, graph)
            except Exception:
                logger.exception("MOOChub: failed to map item %s", item.get("id"))
                ok = None
            if ok:
                success_count += 1
            else:
                failed_count += 1

        logger.info(
            "MOOChub fetch done: %s pages, %s ok, %s failed, %s triples",
            page_count, success_count, failed_count, len(graph),
        )
        return graph.serialize(format="turtle", encoding="utf-8"), "text/turtle"

    def _accept_header(self, version: Optional[int]) -> Dict[str, str]:
        """Accept header for a request, unless the manifest sets its own."""
        manifest_headers = self.source.get("headers") or {}
        if any(str(k).lower() == "accept" for k in manifest_headers):
            return {}
        if version:
            return {"Accept": f"{MEDIA_TYPE}; moochub-version={version}"}
        return {"Accept": f"{MEDIA_TYPE}, application/json;q=0.9"}

    def _get_page(self, session, url: str, params: Optional[Dict], requested: Optional[int]):
        response = session.get(url, params=params, headers=self._accept_header(requested), timeout=60)
        if response.status_code == requests.codes.not_acceptable and requested:
            logger.warning(
                "MOOChub: server refused v%s (406) for %s; retrying without version", requested, url,
            )
            response = session.get(url, params=params, headers=self._accept_header(None), timeout=60)
        response.raise_for_status()
        return response

    @staticmethod
    def _parse_json(response) -> Any:
        try:
            return response.json()
        except ValueError as exc:
            raise ValueError(
                f"MOOChub response from {response.url} is not JSON "
                f"(Content-Type {response.headers.get('Content-Type')!r})"
            ) from exc

    @staticmethod
    def _item_kind(item: Dict, version: int) -> Optional[str]:
        jtype = str(item.get("type") or "").lower()
        if jtype in PROGRAM_TYPES:
            return "program"
        if jtype in COURSE_TYPES or version == 3:
            return "course"
        return None

    def _item_uri(self, item: Dict, kind: str) -> Optional[URIRef]:
        local_id = item.get("id")
        if local_id in (None, ""):
            local_id = _semantic_id(item)
        if not local_id:
            return None
        return self._get_uri(f"programs/{local_id}" if kind == "program" else str(local_id))

    # --- shared mapping helpers -------------------------------------------

    def _start_los(self, graph: Graph, item: Dict, kind: str):
        uri = self._item_uri(item, kind)
        if uri is None:
            return None, None
        local_id = str(item.get("id") or _semantic_id(item))
        los_uuid = self._get_uuid(f"programs/{local_id}" if kind == "program" else local_id, uri)
        graph.add((uri, RDF.type, QL.LearningOpportunitySpecification))
        graph.add((uri, QL.sourceType, QL.MOOChubSource))
        graph.add((uri, DCTERMS.type, self.PROGRAMME_TYPE if kind == "program" else self.COURSE_TYPE))
        graph.add((URIRef(f"urn:uuid:{los_uuid}"), OWL.sameAs, uri))
        attrs = item.get("attributes") or {}
        if attrs.get("id"):
            self._add_identifier(graph, uri, attrs["id"], scheme_name="MOOChub id")
        if attrs.get("courseCode"):
            self._add_identifier(graph, uri, attrs["courseCode"], scheme_name="MOOChub courseCode")
        return uri, los_uuid

    @staticmethod
    def _add_note(graph: Graph, subject, predicate, text: str) -> None:
        if not text:
            return
        note = BNode()
        graph.add((note, RDF.type, ELM.Note))
        graph.add((note, ELM.noteLiteral, Literal(text, lang="en")))
        graph.add((subject, predicate, note))

    @staticmethod
    def _add_web_resource(graph: Graph, subject, predicate, url: Any) -> None:
        if not isinstance(url, str) or not url:
            return
        web = BNode()
        graph.add((web, RDF.type, ELM.WebResource))
        graph.add((web, ELM.contentUrl, Literal(url)))
        graph.add((subject, predicate, web))

    def _add_title_description(self, graph: Graph, subject, attrs: Dict) -> None:
        if title := _text(attrs.get("name")):
            graph.add((subject, DCTERMS.title, Literal(title, lang="en")))
        description = _text(attrs.get("description"))
        abstract = _text(attrs.get("abstract"))
        if description:
            graph.add((subject, DCTERMS.description, Literal(description, lang="en")))
            self._add_note(graph, subject, ELM.additionalNote, abstract)
        elif abstract:
            graph.add((subject, DCTERMS.description, Literal(abstract, lang="en")))

    @staticmethod
    def _add_languages(graph: Graph, subject, languages: Any) -> None:
        for tag in _as_list(languages):
            if isinstance(tag, str) and (uri := language_tag_to_uri(tag)) is not None:
                graph.add((subject, DCTERMS.language, uri))

    @staticmethod
    def _add_credit_point(graph: Graph, subject, point: Any, framework: URIRef = ECTS) -> None:
        if isinstance(point, bool) or not isinstance(point, (int, float)):
            return
        credit = BNode()
        graph.add((credit, RDF.type, ELM.CreditPoint))
        graph.add((credit, ELM.point, Literal(point, datatype=XSD.double)))
        graph.add((credit, ELM.framework, framework))
        graph.add((subject, ELM.creditPoint, credit))

    def _add_credits(self, graph: Graph, subject, credits: Any) -> None:
        """v4 `CreditPoint[]` or a v3 plain ECTS number."""
        if isinstance(credits, (int, float)):
            self._add_credit_point(graph, subject, credits)
            return
        for credit in _as_list(credits):
            if not isinstance(credit, dict):
                continue
            framework = credit.get("framework")
            fw_id = framework.get("id") if isinstance(framework, dict) else framework
            self._add_credit_point(
                graph, subject, credit.get("point"),
                URIRef(fw_id) if isinstance(fw_id, str) and fw_id else ECTS,
            )

    @staticmethod
    def _add_duration(graph: Graph, subject, predicate, value: Any) -> None:
        if isinstance(value, str) and value.startswith("P"):
            # normalize=False keeps the provider's lexical form (PT42H, not P1DT18H)
            graph.add((subject, predicate, Literal(value, datatype=XSD.duration, normalize=False)))

    @staticmethod
    def _add_modes(graph: Graph, subject, modes: Any) -> None:
        for mode in _as_list(modes):
            if isinstance(mode, str) and mode.lower() in MODE_MAP:
                graph.add((subject, ELM.mode, MODE_MAP[mode.lower()]))

    @staticmethod
    def _add_alignments(graph: Graph, subject, alignments: Any) -> None:
        """ISCED-F alignments → elm:ISCEDFCode (v4 identifier/targetUrl, v3 shortCode/targetUrl/url)."""
        for alignment in _as_list(alignments):
            if not isinstance(alignment, dict):
                continue
            framework = str(alignment.get("educationalFramework") or "").replace(" ", "").upper()
            if framework not in ("ISCED-F", "ISCEDF"):
                continue
            code = alignment.get("identifier") or alignment.get("shortCode")
            if not code:
                for key in ("targetUrl", "url"):
                    if isinstance(alignment.get(key), str) and (m := _ISCED_IN_URL_RE.search(alignment[key])):
                        code = m.group(1)
                        break
            if code and (uri := isced_f_code_to_uri(str(code))) is not None:
                graph.add((subject, ELM.ISCEDFCode, uri))

    @staticmethod
    def _add_educational_levels(graph: Graph, subject, levels: Any) -> None:
        for level in _as_list(levels):
            level_id = level.get("id") if isinstance(level, dict) else level
            if not isinstance(level_id, str):
                continue
            m = _EQF_URI_RE.match(level_id) or _KIM_LEVEL_RE.search(level_id)
            if m:
                graph.add((subject, ELM.EQFLevel, URIRef(f"http://data.europa.eu/snb/eqf/{m.group(1)}")))

    def _add_learning_outcomes(self, graph: Graph, subject, competencies: Any) -> None:
        """v4 Competency[] or v3 Skill[] → elm:learningOutcome (+ elm:relatedESCOSkill)."""
        for comp in _as_list(competencies):
            if not isinstance(comp, dict):
                continue
            title = _text(comp.get("name"))
            if not title:
                continue
            lo = BNode()
            graph.add((lo, RDF.type, ELM.LearningOutcome))
            graph.add((lo, DCTERMS.title, Literal(title, lang="en")))
            skill_ids = [s.get("id") for s in _as_list(comp.get("relatedSkill")) if isinstance(s, dict)]
            if str(comp.get("educationalFramework") or "").upper() == "ESCO":  # v3 Skill
                skill_ids += [comp.get("url"), comp.get("targetUrl")]
            for skill_id in skill_ids:
                if isinstance(skill_id, str) and skill_id.startswith(ESCO_SKILL_PREFIX):
                    graph.add((lo, ELM.relatedESCOSkill, URIRef(skill_id)))
            graph.add((subject, ELM.learningOutcome, lo))

    @staticmethod
    def _add_banner_image(graph: Graph, subject, image: Any) -> None:
        for img in _as_list(image):
            url = img.get("contentUrl") if isinstance(img, dict) else img
            if isinstance(url, str) and url:
                media = BNode()
                graph.add((media, RDF.type, ELM.MediaObject))
                graph.add((media, ELM.contentUrl, Literal(url)))
                graph.add((subject, ELM.bannerImage, media))
                return  # sh:maxCount 1

    def _add_trailer(self, graph: Graph, subject, trailer: Any) -> None:
        for t in _as_list(trailer):
            if isinstance(t, dict):
                self._add_web_resource(graph, subject, ELM.supplementaryDocument,
                                       t.get("contentUrl") or t.get("embedUrl"))

    @staticmethod
    def _add_modified(graph: Graph, subject, value: Any) -> None:
        if isinstance(value, str) and value:
            graph.add((subject, DCTERMS.modified, Literal(value, datatype=get_date_datatype(value))))

    def _add_relations(self, graph: Graph, subject, attrs: Dict) -> None:
        for ref in _ref_ids(attrs.get("isPartOf")):
            if (target := self._uri_by_id.get(ref)) is not None and target != subject:
                graph.add((subject, ELM.isPartOf, target))
                graph.add((target, ELM.hasPart, subject))
        for ref in _ref_ids(attrs.get("hasPart")):
            if (target := self._uri_by_id.get(ref)) is not None and target != subject:
                graph.add((subject, ELM.hasPart, target))
                graph.add((target, ELM.isPartOf, subject))

    def _add_location(self, graph: Graph, subject, location: Dict) -> None:
        if not isinstance(location, dict):
            return
        loc = BNode()
        graph.add((loc, RDF.type, DCTERMS.Location))
        address = location.get("address") if isinstance(location.get("address"), dict) else {}
        name = address.get("addressLocality") or _text(location.get("name"))
        if name:
            graph.add((loc, ELM.geographicName, Literal(name, lang="en")))
        country = address.get("addressCountry")
        if isinstance(country, dict):  # schema.org Country object
            country = country.get("identifier") or country.get("name")
        if isinstance(country, str) and re.fullmatch(r"[A-Za-z]{2,3}", country.strip()):
            if (country_uri := country_code_to_uri(country.strip())) is not None:
                addr = BNode()
                graph.add((addr, RDF.type, ELM.Address))
                graph.add((addr, ELM.countryCode, country_uri))
                graph.add((loc, ELM.address, addr))
        graph.add((subject, ELM.location, loc))

    def _add_offers(self, graph: Graph, subject, offers: Any) -> None:
        for offer in _as_list(offers):
            if not isinstance(offer, dict):
                continue
            price = offer.get("price")
            if isinstance(price, (int, float)) and not isinstance(price, bool):
                detail = BNode()
                graph.add((detail, RDF.type, ELM.PriceDetail))
                amount = BNode()
                graph.add((amount, RDF.type, ELM.Amount))
                graph.add((amount, ELM.value, Literal(price, datatype=XSD.decimal)))
                if (currency := currency_code_to_uri(offer.get("priceCurrency"))) is not None:
                    graph.add((amount, ELM.unit, currency))
                graph.add((detail, ELM.amount, amount))
                if category := offer.get("category"):
                    graph.add((detail, SKOS.prefLabel, Literal(f"Offer: {category}", lang="en")))
                graph.add((subject, ELM.priceDetail, detail))
            if isinstance(offer.get("url"), str) and offer["url"]:
                graph.add((subject, QL.registrationPortal, Literal(offer["url"], datatype=XSD.anyURI)))

    def _start_loi(self, graph: Graph, course_uri: URIRef, key: str) -> URIRef:
        loi = URIRef(f"{course_uri}/instances/{key}")
        graph.add((loi, RDF.type, QL.LearningOpportunityInstance))
        graph.add((loi, ELM.learningAchievementSpecification, course_uri))
        return loi

    @staticmethod
    def _add_temporal(graph: Graph, subject, start: Any, end: Any) -> None:
        start = start if isinstance(start, str) and start else None
        end = end if isinstance(end, str) and end else None
        if not (start or end):
            return
        temporal = BNode()
        graph.add((temporal, RDF.type, DCTERMS.PeriodOfTime))
        if start:
            graph.add((temporal, ELM.startDate, Literal(start, datatype=get_date_datatype(start))))
        if end:
            graph.add((temporal, ELM.endDate, Literal(end, datatype=get_date_datatype(end))))
        graph.add((subject, DCTERMS.temporal, temporal))

    @staticmethod
    def _add_application_deadline(graph: Graph, subject, value: Any) -> None:
        if isinstance(value, str) and value:
            graph.add((subject, ELM.applicationDeadline, Literal(value, datatype=get_date_datatype(value))))

    # --- v4 ----------------------------------------------------------------

    def map_course_v4_to_rdf(self, item: Dict, graph: Graph):
        course_uri, course_uuid = self._start_los(graph, item, "course")
        if course_uri is None:
            return None
        attrs = item.get("attributes") or {}

        self._add_title_description(graph, course_uri, attrs)
        self._add_web_resource(graph, course_uri, FOAF.homepage, attrs.get("url"))
        self._add_languages(graph, course_uri, attrs.get("inLanguage"))
        self._add_duration(graph, course_uri, ELM.volumeOfLearning, attrs.get("timeRequired"))
        self._add_credits(graph, course_uri, attrs.get("numberOfCredits"))
        self._add_learning_outcomes(graph, course_uri, attrs.get("teaches"))
        self._add_note(graph, course_uri, ELM.learningOutcomeSummary, _text(attrs.get("learningOutcomeSummary")))

        prerequisites = _text(attrs.get("coursePrerequisites"))
        if not prerequisites:
            names = [_text(c.get("name")) for c in _as_list(attrs.get("competencyRequired")) if isinstance(c, dict)]
            prerequisites = "; ".join(n for n in names if n)
        self._add_note(graph, course_uri, ELM.entryRequirement, prerequisites)

        self._add_alignments(graph, course_uri, attrs.get("educationalAlignment"))
        self._add_educational_levels(graph, course_uri, attrs.get("educationalLevel"))
        self._add_banner_image(graph, course_uri, attrs.get("image"))
        self._add_trailer(graph, course_uri, attrs.get("trailer"))
        self._add_modified(graph, course_uri, attrs.get("dateModified"))
        self._add_relations(graph, course_uri, attrs)

        for index, instance in enumerate(_as_list(attrs.get("hasCourseInstance"))):
            if isinstance(instance, dict):
                self._map_instance_v4(graph, course_uri, instance, index)

        return course_uuid

    def _map_instance_v4(self, graph: Graph, course_uri: URIRef, instance: Dict, index: int) -> None:
        inst_id = instance.get("id")
        key = str(uuid.uuid5(uuid.NAMESPACE_URL, str(inst_id))) if inst_id else str(index)
        loi = self._start_loi(graph, course_uri, key)
        if inst_id:
            self._add_identifier(graph, loi, inst_id, scheme_name="MOOChub id")
        if title := _text(instance.get("name")):
            graph.add((loi, DCTERMS.title, Literal(title, lang="en")))
        self._add_temporal(graph, loi, instance.get("startDate"), instance.get("endDate"))
        self._add_duration(graph, loi, ELM.duration, instance.get("duration"))
        self._add_modes(graph, loi, instance.get("courseMode"))
        self._add_languages(graph, loi, instance.get("inLanguage"))
        capacity = instance.get("maximumAttendeeCapacity")
        if isinstance(capacity, int) and not isinstance(capacity, bool) and capacity > 0:
            graph.add((loi, QL.enrolmentCapacity, Literal(capacity, datatype=XSD.nonNegativeInteger)))
        self._add_application_deadline(graph, loi, instance.get("applicationDeadline"))
        self._add_offers(graph, loi, instance.get("offers"))
        self._add_web_resource(graph, loi, FOAF.homepage, instance.get("url"))
        for location in _as_list(instance.get("location")):
            self._add_location(graph, loi, location)

    def map_program_to_rdf(self, item: Dict, graph: Graph):
        program_uri, program_uuid = self._start_los(graph, item, "program")
        if program_uri is None:
            return None
        attrs = item.get("attributes") or {}

        self._add_title_description(graph, program_uri, attrs)
        self._add_web_resource(graph, program_uri, FOAF.homepage, attrs.get("url"))
        self._add_languages(graph, program_uri, attrs.get("inLanguage"))
        self._add_credits(graph, program_uri, attrs.get("numberOfCredits"))
        self._add_duration(graph, program_uri, ELM.volumeOfLearning, attrs.get("timeToComplete"))
        self._add_modes(graph, program_uri, attrs.get("educationalProgramMode"))
        self._add_note(graph, program_uri, ELM.entryRequirement, _text(attrs.get("programPrerequisites")))
        self._add_alignments(graph, program_uri, attrs.get("educationalAlignment"))
        self._add_educational_levels(graph, program_uri, attrs.get("educationalLevel"))
        self._add_banner_image(graph, program_uri, attrs.get("image"))
        self._add_modified(graph, program_uri, attrs.get("dateModified"))

        for ref in _ref_ids(attrs.get("isPartOf")):
            if (target := self._uri_by_id.get(ref)) is not None and target != program_uri:
                graph.add((program_uri, ELM.isPartOf, target))
                graph.add((target, ELM.hasPart, program_uri))
        # hasPart[] are program parts (modules); course membership is in hasPart[].hasCourse[]
        for part in _as_list(attrs.get("hasPart")):
            if not isinstance(part, dict):
                continue
            refs = list(_ref_ids(part.get("hasCourse")))
            if part.get("id"):
                refs.append(str(part["id"]))
            for ref in refs:
                if (target := self._uri_by_id.get(ref)) is not None and target != program_uri:
                    graph.add((program_uri, ELM.hasPart, target))
                    graph.add((target, ELM.isPartOf, program_uri))

        return program_uuid

    # --- v3 ----------------------------------------------------------------

    def map_course_v3_to_rdf(self, item: Dict, graph: Graph):
        course_uri, course_uuid = self._start_los(graph, item, "course")
        if course_uri is None:
            return None
        attrs = item.get("attributes") or {}

        self._add_title_description(graph, course_uri, attrs)
        self._add_web_resource(graph, course_uri, FOAF.homepage, attrs.get("url"))
        self._add_languages(graph, course_uri, attrs.get("inLanguage") or attrs.get("languages"))
        self._add_credits(graph, course_uri, attrs.get("numberOfCredits"))
        self._add_learning_outcomes(graph, course_uri, attrs.get("teaches"))
        self._add_alignments(graph, course_uri, attrs.get("educationalAlignment"))
        self._add_banner_image(graph, course_uri, attrs.get("image"))
        self._add_trailer(graph, course_uri, attrs.get("trailer") or attrs.get("video"))
        self._add_modified(graph, course_uri, attrs.get("dateModified"))
        self._add_relations(graph, course_uri, attrs)

        workload = attrs.get("workload")
        if isinstance(workload, dict) and workload.get("timeValue") is not None:
            self._add_note(graph, course_uri, ELM.additionalNote,
                           f"Workload: {workload['timeValue']} {workload.get('timeUnit') or ''}".strip())

        # Instances: one per startDate/endDate pair, or a single undated one
        # when only mode / offers / deadlines are given.
        starts = [s for s in _as_list(attrs.get("startDate")) if isinstance(s, str)]
        ends = [e for e in _as_list(attrs.get("endDate")) if isinstance(e, str)]
        n_instances = max(len(starts), len(ends))
        if n_instances == 0 and any(attrs.get(k) for k in ("courseMode", "offer", "offers",
                                                           "applicationDeadline", "duration")):
            n_instances = 1
        for index in range(n_instances):
            loi = self._start_loi(graph, course_uri, str(index))
            self._add_temporal(
                graph, loi,
                starts[index] if index < len(starts) else None,
                ends[index] if index < len(ends) else None,
            )
            self._add_duration(graph, loi, ELM.duration, attrs.get("duration"))
            self._add_modes(graph, loi, attrs.get("courseMode"))
            self._add_languages(graph, loi, attrs.get("inLanguage") or attrs.get("languages"))
            self._add_application_deadline(graph, loi, attrs.get("applicationDeadline"))
            self._add_offers(graph, loi, attrs.get("offer") or attrs.get("offers"))

        return course_uuid

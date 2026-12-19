"""Construct an inactive v10 geography-only candidate from its exact snapshot."""

from copy import deepcopy
from hashlib import sha256


BASE_PROMPT_SHA256 = "f8a7341119a90b8ddd1a2ce26606fae9c4f2bc9a568dbeb5347915092fff9011"
OLD_SCOPE = (
    "Apply the existing rules for affected, incident_location, and legal_scope independently. "
    "Headquarters, customer markets, prospecting territory, and historical enforcement do not "
    "establish any of those roles on their own. Retain each explicitly supported affected country."
)
NEW_SCOPE = (
    "For affected geography, cite a statement that locates the affected people, systems, or "
    "deployments themselves in that country. A location given only for the organization, a device "
    "or sign-in notice, or a market is insufficient. Retain each country explicitly supported by that evidence. "
    "Keep incident_location and legal_scope separate: the evidence must locate the incident itself "
    "or establish where the authority action or rule applies, respectively."
)


def revise(snapshot: dict) -> dict:
    system = snapshot["prompt"]["system_template"]
    if sha256(system.encode()).hexdigest() != BASE_PROMPT_SHA256 or system.count(OLD_SCOPE) != 1:
        raise ValueError("v10 geography replacement does not match pinned prompt")
    revised = deepcopy(snapshot)
    revised["prompt"]["name"] = "article-metadata-v13-geography"
    revised["prompt"]["system_template"] = system.replace(OLD_SCOPE, NEW_SCOPE, 1)
    return revised

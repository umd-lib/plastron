from collections.abc import Iterable

from plastron.client import ClientError
from plastron.models.acl import ACL
from plastron.repo import ACLResource, RepositoryResource
from plastron.utils import parse_predicate_list
from rdflib import RDF, Literal, URIRef

from plastron.namespaces import acl, rdfs

ACCESS_MODES = {
    'read': (acl.Read, 'Read Authorization'),
    'write': (acl.Write, 'Write Authorization'),
    'append': (acl.Append, 'Append Authorization'),
    'control': (acl.Control, 'Control Authorization'),
}

AuthorizationOperation = tuple[str, bool, list[URIRef]]


def parse_agents(values: Iterable[str]) -> list[URIRef]:
    agents = []
    for value in values:
        for token in value.split(','):
            token = token.strip()
            if not token:
                raise ValueError('agent list cannot contain empty values')

            parsed = parse_predicate_list(token)
            if parsed is None or len(parsed) != 1 or not isinstance(parsed[0], URIRef):
                raise ValueError(f'"{token}" must be a URI or CURIE')

            agents.append(parsed[0])

    return agents


def apply_authorization_operations(
    resource: RepositoryResource,
    operations: Iterable[AuthorizationOperation],
):
    operations = list(operations)
    if not operations:
        return

    acl_resource = resource.get_acl()
    if acl_resource is None:
        if not any(not remove for _, remove, _ in operations):
            return

        if resource.url is None:
            raise RuntimeError('Unable to determine resource URI')

        acl_uri = f'{str(resource.url).rstrip("/")}/fcr:acl'

        try:
            acl_resource = resource.repo.create(
                resource_class=ACLResource,
                url=acl_uri,
                headers={'Content-Type': 'text/turtle'},
                data=ACL(uri=URIRef('')).graph.serialize(format='turtle'),
            )
        except ClientError as e:
            raise RuntimeError(f'Unable to create ACL for {resource.url}: {e}') from e
    else:
        acl_resource.read()

    if acl_resource.url is None or resource.url is None:
        raise RuntimeError('Unable to determine resource or ACL URI')

    acl_uri = URIRef(str(acl_resource.url))
    resource_uri = URIRef(str(resource.url))
    description = acl_resource.describe(ACL)

    for mode, (mode_uri, label) in ACCESS_MODES.items():
        mode_operations = [
            (remove, agents)
            for operation_mode, remove, agents in operations
            if operation_mode == mode
        ]

        if not mode_operations:
            continue

        authorization_uri = URIRef(f'{acl_uri}#{mode}')
        agents = set(description.graph.objects(authorization_uri, acl.agent))

        for remove, requested_agents in mode_operations:
            if remove:
                agents.difference_update(requested_agents)
            else:
                agents.update(requested_agents)

        if agents:
            description.graph.remove((authorization_uri, acl.agent, None))
            for agent in agents:
                description.graph.add((authorization_uri, acl.agent, agent))

            description.graph.add((authorization_uri, RDF.type, acl.Authorization))
            description.graph.remove((authorization_uri, rdfs.label, None))

            description.graph.add((authorization_uri, rdfs.label, Literal(label)))
            description.graph.remove((authorization_uri, acl.mode, None))

            description.graph.add((authorization_uri, acl.mode, mode_uri))
            description.graph.remove((authorization_uri, acl.accessTo, None))

            description.graph.add((authorization_uri, acl.accessTo, resource_uri))
        else:
            for triple in list(description.graph.triples((authorization_uri, None, None))):
                description.graph.remove(triple)

    acl_resource.attach_description(description)
    acl_resource.update()

import logging
from collections.abc import Iterable
from typing import NamedTuple, cast

from rdflib import Literal, URIRef
from rdflib.util import from_n3
from urlobject import URLObject

from plastron.client import ClientError
from plastron.models.acl import ACL, AccessMode
from plastron.namespaces import get_manager
from plastron.repo import ACLResource, RepositoryResource
from plastron.utils import parse_predicate_list

logger = logging.getLogger(__name__)
namespace_manager = get_manager()


class AuthorizationOperation(NamedTuple):
    mode: AccessMode
    op: str
    agents: list[URIRef]

    def apply(self, acl_obj: ACL):
        authz_obj = acl_obj.get_authorization(self.mode)
        match self.op:
            case 'add':
                apply_method = authz_obj.agent.add
                verb = 'added'
            case 'remove':
                apply_method = authz_obj.agent.remove
                verb = 'removed'
            case _:
                raise ValueError(f'Unknown operation "{self.op}"')

        for agent in self.agents:
            apply_method(agent)
            logger.info(f'{verb.capitalize()} {self.mode} authorization for {agent}')


def format_agent(agent: URIRef) -> str:
    return agent.n3(namespace_manager=namespace_manager)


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
    if not operations:
        return

    acl_resource = resource.get_acl()
    if acl_resource is None:
        if not any(operation.op != 'remove' for operation in operations):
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

    acl_obj = acl_resource.describe(ACL)

    for operation in operations:
        operation.apply(acl_obj)

    for authz_obj in acl_obj.authorizations:
        if len(authz_obj.agent) == 0:
            # remove this authorization since it has no agents anymore
            authz_obj.graph.remove((authz_obj.uri, None, None))
        else:
            # ensure that the mode and canonical label have been added,
            # and that the accessTo/default targets are set for the protected resource
            mode = AccessMode[URLObject(authz_obj.uri).fragment.upper()].value
            authz_obj.label = Literal(mode.label)
            authz_obj.mode = mode.uri
            authz_obj.access_to = URIRef(resource.url)
            authz_obj.default = URIRef(resource.url)

    acl_resource.update()


def join_terms(terms: Iterable[URIRef | Literal], /, separator: str = ',') -> str:
    return separator.join(t.n3(namespace_manager=namespace_manager) for t in terms)


def parse_urirefs(value: str, *, ignore_extra: bool = False) -> list[URIRef]:
    nodes = [from_n3(v.strip(), nsm=namespace_manager) for v in value.split(',')]
    if ignore_extra:
        return [node for node in nodes if isinstance(node, URIRef)]
    if any(not isinstance(node, URIRef) for node in nodes):
        raise ValueError('All values in the list must be URIs or CURIEs')
    return cast(list[URIRef], nodes)

import logging
from argparse import Action, ArgumentError, Namespace
from collections.abc import Iterable
from pathlib import Path
from urllib.parse import urljoin

from plastron.cli import parse_data_property, parse_object_property
from plastron.cli.commands import BaseCommand
from plastron.client import ClientError
from plastron.models.acl import ACL, Authorization
from plastron.utils import parse_predicate_list, uri_or_curie
from rdflib import Graph, Literal, URIRef

from plastron.namespaces import acl, dcterms, get_manager, pcdm, rdf

logger = logging.getLogger(__name__)

manager = get_manager()
AUTHORIZATION_MODES = {
    'read': acl.Read,
    'write': acl.Write,
    'append': acl.Append,
    'control': acl.Control,
}


def join_terms(terms: Iterable[URIRef | Literal], separator: str = ',') -> str:
    return separator.join(t.n3(namespace_manager=manager) for t in terms)


def parse_authorization_agents(value: str) -> list[URIRef]:
    agents: list[URIRef] = []
    for token in value.split(','):
        token = token.strip()
        if not token:
            raise ValueError('agent list cannot contain empty values')

        parsed = parse_predicate_list(token)
        if parsed is None or len(parsed) != 1 or not isinstance(parsed[0], URIRef):
            raise ValueError(f'"{token}" must be a URI or CURIE')

        agents.append(parsed[0])

    return agents


class AuthorizeAction(Action):
    def __call__(self, parser, namespace, values, option_string=None):
        mode, agent_list = values
        if mode not in AUTHORIZATION_MODES:
            choices = ', '.join(AUTHORIZATION_MODES)
            raise ArgumentError(self, f'mode must be one of: {choices}')

        try:
            agents = parse_authorization_agents(agent_list)
        except (KeyError, ValueError) as e:
            raise ArgumentError(self, str(e)) from e

        authorizations = getattr(namespace, self.dest, None)
        if authorizations is None:
            authorizations = []

        authorizations.append((mode, agents))
        setattr(namespace, self.dest, authorizations)


def configure_cli(subparsers):
    parser = subparsers.add_parser(name='create', description='Create a resource in the repository')
    parser.add_argument(
        '-D',
        '--data-property',
        help='an RDF data property to set on the newly created resource; VALUE is treated as a Literal; repeatable',
        action='append',
        nargs=2,
        dest='data_properties',
        metavar=('PREDICATE', 'VALUE'),
        default=[],
    )
    parser.add_argument(
        '-O',
        '--object-property',
        help=(
            'an RDF object property to set on the newly created resource; '
            'VALUE is treated as a CURIE or URIRef; repeatable'
        ),
        action='append',
        nargs=2,
        dest='object_properties',
        metavar=('PREDICATE', 'VALUE'),
        default=[],
    )
    parser.add_argument(
        '-T',
        '--rdf-type',
        help=(
            'RDF type to add to the newly created resource; equivalent to '
            '"-O rdf:type TYPE"; TYPE is treated as a CURIE or URIRef; '
            'repeatable'
        ),
        action='append',
        dest='types',
        metavar='TYPE',
        default=[],
    )
    parser.add_argument(
        '--collection',
        help='shortcut for "-T pcdm:collection -D dcterms:title NAME"',
        metavar='NAME',
        action='store',
        dest='collection_name',
    )
    parser.add_argument(
        '--authorize',
        '--auth',
        action=AuthorizeAction,
        nargs=2,
        dest='authorizations',
        metavar=('MODE', 'AGENT'),
        help=(
            'add an authorization to the new resource ACL; MODE is read, write, append, or control; '
            'AGENT is a comma-separated list of CURIEs; repeatable'
        ),
    )
    parser.add_argument(
        '--archival-group',
        help='create this resource as an Archival Group (Fedora 6+ only)',
        action='store_true',
    )
    container_or_path = parser.add_mutually_exclusive_group(required=True)
    container_or_path.add_argument('path', nargs='?', help='path to the new resource', action='store')
    container_or_path.add_argument(
        '--container',
        help=(
            'parent container for the new resource; use this to create a new '
            'resource with a repository-generated identifier'
        ),
        metavar='PATH',
        action='store',
    )
    parser.set_defaults(cmd_name='create')


class Command(BaseCommand):
    def __call__(self, args: Namespace):
        properties: list[tuple[URIRef, Literal | URIRef]] = [
            *(parse_data_property(p, o) for p, o in args.data_properties),
            *(parse_object_property(p, o) for p, o in args.object_properties),
        ]

        if args.collection_name is not None:
            properties.append((rdf.type, pcdm.Collection))
            properties.append((dcterms.title, Literal(args.collection_name)))

        for rdf_type in args.types:
            properties.append((rdf.type, uri_or_curie(rdf_type)))

        graph = Graph(namespace_manager=manager)
        for p, o in properties:
            graph.add((URIRef(''), p, o))

        if args.path is not None:
            resource = self.context.client.create_at_path(Path(args.path), graph, archival_group=args.archival_group)
        elif args.container is not None:
            resource = self.context.client.create_in_container(
                Path(args.container), graph, archival_group=args.archival_group
            )

        if args.authorizations:
            if resource is None:
                raise RuntimeError('Resource was not created; skipping adding authorizations')

            self.create_acl(resource.uri, args.authorizations)

    def create_acl(self, resource_uri: str, authorizations: list[tuple[str, list[URIRef]]]):
        response = self.context.client.head(resource_uri)
        if not response.ok:
            raise RuntimeError(f'Unable to get ACL link for {resource_uri}')

        acl_link = response.links.get('acl')
        if acl_link is None:
            raise RuntimeError(f'Resource {resource_uri} has no ACL link')

        acl_uri = urljoin(resource_uri, acl_link['url'])
        logger.info('Creating ACL:')
        description = ACL(uri=URIRef(acl_uri))
        for mode, agents in authorizations:
            logger.info(f'  {mode.capitalize()} authorization for {join_terms(agents)}')
            Authorization(
                uri=URIRef(acl_uri + '#' + mode),
                label=Literal(f'{mode.capitalize()} Authorization'),
                graph=description.graph,
                agent=agents,
                mode=AUTHORIZATION_MODES[mode],
                access_to=URIRef(resource_uri),
            )

        try:
            self.context.client.create(
                url=acl_uri,
                headers={'Content-Type': 'text/turtle'},
                data=description.graph.serialize(format='turtle'),
            )
            logger.info(f'Created ACL {acl_uri}')
        except (ClientError, RuntimeError) as e:
            raise RuntimeError(f'Unable to create ACL for {resource_uri}: {e}') from e

from pathlib import Path

import logging
from argparse import Action, ArgumentError, Namespace
from collections.abc import Iterable
from rdflib import Graph, Literal, URIRef

from plastron.cli import parse_data_property, parse_object_property
from plastron.cli.authorization import apply_authorization_operations, parse_agents, \
    AuthorizationOperation
from plastron.models.acl import AccessMode
from plastron.cli.commands import BaseCommand
from plastron.namespaces import dcterms, get_manager, pcdm, rdf
from plastron.utils import uri_or_curie

logger = logging.getLogger(__name__)

manager = get_manager()


def join_terms(terms: Iterable[URIRef | Literal], separator: str = ',') -> str:
    return separator.join(t.n3(namespace_manager=manager) for t in terms)


class AuthorizeAction(Action):
    def __call__(self, parser, namespace, values, option_string=None):
        mode, agent_list = values
        valid_modes = AccessMode.names()
        if mode not in valid_modes:
            choices = ', '.join(valid_modes)
            raise ArgumentError(self, f'mode must be one of: {choices}')

        try:
            agents = parse_agents([agent_list])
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

            logger.info('With authorizations:')
            for mode, agents in args.authorizations:
                logger.info(f'  {mode.capitalize()}: {join_terms(agents)}')

            repository_resource = self.context.repo.get_resource(resource.uri)
            operations = [AuthorizationOperation(mode=AccessMode[mode.upper()], op='add', agents=agents) for mode, agents in args.authorizations]

            apply_authorization_operations(repository_resource, operations)

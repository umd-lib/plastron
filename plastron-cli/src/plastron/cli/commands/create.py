import logging
from pathlib import Path

import click
from click import BadParameter
from rdflib import Graph, Literal, URIRef

from plastron.cli import option
from plastron.cli.authorization import apply_authorization_operations, AuthorizationOperation, join_terms, parse_urirefs
from plastron.cli.utils import parse_data_property, parse_object_property
from plastron.models.acl import AccessMode
from plastron.namespaces import dcterms, get_manager, pcdm, rdf
from plastron.utils import uri_or_curie

logger = logging.getLogger(__name__)

manager = get_manager()


def create_authorization_operations(
    ctx: click.Context,
    param: click.Parameter,
    value: list[tuple[str, str]],
) -> list[AuthorizationOperation]:
    try:
        return [
            AuthorizationOperation(
                mode=AccessMode[mode_name.upper()],
                op='add',
                agents=parse_urirefs(agents_list),
            )
            for mode_name, agents_list in value
        ]
    except (KeyError, ValueError) as e:
        raise BadParameter(str(e), ctx, param) from e


@click.command(help='Create a resource in the repository')
@option.data_properties(
    help='An RDF data property to set on the newly created resource; VALUE is treated as a Literal; repeatable.',
)
@option.object_properties(
    help=(
        'An RDF object property to set on the newly created resource; '
        'VALUE is treated as a CURIE or URIRef; repeatable.'
    ),
)
@option.types(
    help=(
        'RDF type to add to the newly created resource; equivalent to "-O rdf:type TYPE"; '
        'TYPE is treated as a CURIE or URIRef; repeatable.'
    ),
)
@click.option(
    '--collection',
    'collection_name',
    help='Shortcut for "-T pcdm:collection -D dcterms:title NAME".',
    metavar='NAME',
)
@click.option(
    '--authorize',
    '--auth',
    'authorizations',
    type=(str, str),
    callback=create_authorization_operations,
    multiple=True,
    help=(
        'add an authorization to the new resource ACL; MODE is read, write, append, or control; '
        'AGENT is a comma-separated list of CURIEs; repeatable'
    ),
    metavar='MODE AGENT',
)
@click.option(
    '--archival-group',
    help='Create this resource as an Archival Group (Fedora 6+ only).',
    is_flag=True,
)
@click.option(
    '--container',
    help=(
        'Parent container for the new resource; use this to create a new resource '
        'with a repository-generated identifier.'
    ),
    metavar='PATH',
)
@click.argument('path', help='Path to the new resource.', required=False)
@click.help_option('--help', '-h')
@click.pass_context
def create_command(
    ctx: click.Context,
    data_properties: list[tuple[str, str]],
    object_properties: list[tuple[str, str]],
    types: list[str],
    collection_name: str | None,
    authorizations: list[AuthorizationOperation],
    archival_group: bool,
    container: str | None,
    path: str | None,
):
    properties: list[tuple[URIRef, Literal | URIRef]] = [
        *(parse_data_property(p, o) for p, o in data_properties),
        *(parse_object_property(p, o) for p, o in object_properties),
    ]

    if collection_name is not None:
        properties.append((rdf.type, pcdm.Collection))
        properties.append((dcterms.title, Literal(collection_name)))

    for rdf_type in types:
        properties.append((rdf.type, uri_or_curie(rdf_type)))

    graph = Graph(namespace_manager=manager)
    for p, o in properties:
        graph.add((URIRef(''), p, o))

    if path is not None:
        resource = ctx.obj.client.create_at_path(Path(path), graph, archival_group=archival_group)
    elif container is not None:
        resource = ctx.obj.client.create_in_container(Path(container), graph, archival_group=archival_group)
    else:
        raise RuntimeError('Must specify either a PATH argument or a --container option')

    if authorizations:
        if resource is None:
            raise RuntimeError('Resource was not created; skipping adding authorizations')

        logger.info('With authorizations:')
        for authorization in authorizations:
            logger.info(f'  {authorization.mode.name.capitalize()}: {join_terms(authorization.agents)}')

        repository_resource = ctx.obj.repo.get_resource(resource.uri)

        apply_authorization_operations(repository_resource, authorizations)

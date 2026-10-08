import logging
from collections.abc import Iterator

import click
from rdflib import URIRef

from plastron.cli.authorization import (
    AuthorizationOperation,
    apply_authorization_operations,
    format_agent,
    parse_urirefs,
)
from plastron.models.acl import AccessMode, ACL
from plastron.repo import RepositoryResource, RepositoryError

logger = logging.getLogger(__name__)


def display_authorizations(resource: RepositoryResource, direct_only: bool):
    if direct_only:
        acl_resource = resource.get_acl()
        parent_resource = None
    else:
        acl_resource, parent_resource = resource.get_effective_acl()

    if acl_resource is None:
        logger.info(f'No ACL found at {resource.acl_url}')
        return

    acl_obj = acl_resource.read().describe(ACL)
    authorizations = list(acl_obj.authorizations)

    if parent_resource is not None:
        authorizations = [authorization for authorization in authorizations if len(authorization.default) > 0]
        logger.info(f'Inherits authorizations from {parent_resource.url}')

    logger.info(f'ACL: {acl_resource.url}')

    for mode in AccessMode:
        named_mode = mode.value
        agents = set()

        for authorization in authorizations:
            if named_mode.uri in authorization.mode.values:
                agents.update(authorization.agent.values)

        logger.info(f'{named_mode.name.title()} Authorizations:')

        if agents:
            for agent in sorted(agents, key=str):
                logger.info(f'  {format_agent(agent)}')
        else:
            logger.info('  None')


def get_operations(op_specs: dict[str, list[URIRef]]) -> Iterator[AuthorizationOperation]:
    for op_mode_pair, agents in op_specs.items():
        if len(agents) == 0:
            continue
        op, mode = op_mode_pair.split('_', 1)
        yield AuthorizationOperation(
            mode=AccessMode[mode.upper()],
            op=op,
            agents=agents,
        )


def get_agents(_ctx: click.Context, _param: click.Parameter, value: str | None) -> list[URIRef]:
    if value is None or value == '':
        return []
    return parse_urirefs(value)


@click.command(help="Create or update a resource's ACL")
@click.option(
    '--list-effective',
    '--list',
    '-l',
    is_flag=True,
    help='List authorizations from the effective ACL for this resource.',
)
@click.option(
    '--list-direct',
    is_flag=True,
    help="List authorizations from the this resource's direct ACL.",
)
@click.argument('path', help='Resource path or URI')
@click.help_option('--help', '-h')
@click.pass_context
def authorize_command(
    ctx: click.Context,
    path: str,
    list_effective: bool,
    list_direct: bool,
    **op_specs: list[URIRef],
):
    operations = list(get_operations(op_specs))
    if (list_effective or list_direct) and operations:
        raise RuntimeError('Cannot list authorizations and modify them in the same command')

    if not (list_effective or list_direct) and not operations:
        raise RuntimeError('At least one authorization option or listing option is required')

    resource: RepositoryResource = ctx.obj.repo.get_resource(path)

    try:
        if list_direct or list_effective:
            display_authorizations(resource, direct_only=list_direct)
        else:
            apply_authorization_operations(resource, operations)

    except RepositoryError as e:
        raise RuntimeError(str(e)) from e


# dynamically generate the --{mode} and --no-{mode} options
for mode_name in AccessMode.names():
    click.option(
        f'--{mode_name}',
        f'add_{mode_name}',
        callback=get_agents,
        metavar='AGENTS',
        help=f'Add {mode_name} authorization for AGENTS to the ACL for the resource.',
    )(authorize_command)
    click.option(
        f'--no-{mode_name}',
        f'remove_{mode_name}',
        callback=get_agents,
        metavar='AGENTS',
        help=f'Remove {mode_name} authorization for AGENTS to the ACL for the resource.',
    )(authorize_command)

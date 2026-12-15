import logging
from argparse import SUPPRESS, Action, ArgumentError, Namespace

from plastron.cli.authorization import (
    AuthorizationOperation,
    apply_authorization_operations,
    format_agent,
    parse_agents,
)
from plastron.cli.commands import BaseCommand
from plastron.models.acl import ACL, AccessMode
from plastron.repo import ACLResource, RepositoryError, RepositoryResource

logger = logging.getLogger(__name__)

class AgentAction(Action):
    def __init__(self, option_strings, dest, mode: str, op: str, **kwargs):
        self.mode = AccessMode[mode.upper()]
        self.op = op
        super().__init__(option_strings, dest, **kwargs)

    def __call__(self, parser, namespace, values, option_string=None):
        values = list(values)
        if getattr(namespace, 'path', None) is None and values and values[-1].startswith('/'):
            namespace.path = values.pop()

        if not values:
            raise ArgumentError(self, 'at least one agent must be specified')

        try:
            agents = parse_agents(values)
        except (KeyError, ValueError) as e:
            raise ArgumentError(self, str(e)) from e

        operations = getattr(namespace, self.dest, None)
        if operations is None:
            operations = []

        operations.append(AuthorizationOperation(self.mode, self.op, agents))
        setattr(namespace, self.dest, operations)


def configure_cli(subparsers):
    parser = subparsers.add_parser(name='authorize', description='Create or update a resource ACL')
    parser.add_argument('path', nargs='?', default=SUPPRESS, help='path or URI of the resource to authorize')
    listing = parser.add_mutually_exclusive_group()
    listing.add_argument(
        '--list-effective',
        '--list',
        '-l',
        action='store_true',
        dest='list_effective_authorizations',
        help='list authorizations from the effective ACL',
    )
    listing.add_argument(
        '--list-direct',
        action='store_true',
        dest='list_direct_authorizations',
        help="list authorizations from the resource's direct ACL",
    )

    for mode in map(str, AccessMode):
        for flag, op in ((f'--{mode}', 'add'), (f'--no-{mode}', 'remove')):
            parser.add_argument(
                flag,
                action=AgentAction,
                nargs='+',
                dest='authorization_operations',
                mode=mode,
                op=op,
                metavar='AGENT',
                help=f'{op} {mode} authorization for one or more agents',
            )

    parser.set_defaults(cmd_name='authorize')


def acl_source_path(resource: RepositoryResource, acl_resource: ACLResource) -> str:
    if acl_resource.url is None:
        return 'unknown'

    acl_uri = str(acl_resource.url)
    source_uri = acl_uri.removesuffix('/fcr:acl')
    endpoint_uri = str(resource.repo.endpoint.url).rstrip('/')

    if source_uri.startswith(endpoint_uri):
        return source_uri.removeprefix(endpoint_uri) or '/'

    return source_uri


def display_authorizations(
    acl_resource: ACLResource,
    *,
    inherited: bool = False,
    source_path: str | None = None,
):
    if acl_resource.url is None:
        raise RuntimeError('Unable to determine ACL URI')

    acl_resource.read()
    acl_obj = acl_resource.describe(ACL)
    authorizations = list(acl_obj.authorizations)

    if inherited:
        authorizations = [authorization for authorization in authorizations if len(authorization.default) > 0]

    if inherited:
        logger.info(f'Inherits authorization from {source_path}')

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


class Command(BaseCommand):
    def __call__(self, args: Namespace):
        operations = getattr(args, 'authorization_operations', None)
        list_effective = getattr(args, 'list_effective_authorizations', False)
        list_direct = getattr(args, 'list_direct_authorizations', False)

        if (list_effective or list_direct) and operations:
            raise RuntimeError('Cannot list authorizations and modify them in the same command')

        if not (list_effective or list_direct) and not operations:
            raise RuntimeError('At least one authorization option or listing option is required')

        path = getattr(args, 'path', None)
        if path is None:
            raise RuntimeError('Resource path is required')

        resource = self.context.repo.get_resource(path)

        if list_direct:
            try:
                acl_resource = resource.get_acl()
            except RepositoryError as e:
                raise RuntimeError(str(e)) from e

            if acl_resource is None:
                logger.info(f'No ACL found at {str(resource.url).rstrip("/")}/fcr:acl')
                return

            try:
                display_authorizations(acl_resource)
            except RepositoryError as e:
                raise RuntimeError(str(e)) from e

            return

        if list_effective:
            try:
                direct_acl = resource.get_acl()
                effective_acl = resource.get_effective_acl()
            except RepositoryError as e:
                raise RuntimeError(str(e)) from e

            inherited = direct_acl is None

            try:
                display_authorizations(
                    effective_acl,
                    inherited=inherited,
                    source_path=acl_source_path(resource, effective_acl) if inherited else None,
                )
            except RepositoryError as e:
                raise RuntimeError(str(e)) from e

            return

        apply_authorization_operations(resource, operations)

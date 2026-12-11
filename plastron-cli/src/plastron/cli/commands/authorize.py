from argparse import SUPPRESS, Action, ArgumentError, Namespace

from plastron.cli.authorization import apply_authorization_operations, parse_agents, AuthorizationOperation
from plastron.models.acl import AccessMode
from plastron.cli.commands import BaseCommand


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


class Command(BaseCommand):
    def __call__(self, args: Namespace):
        operations = args.authorization_operations
        if not operations:
            raise RuntimeError('At least one authorization option is required')

        path = getattr(args, 'path', None)
        if path is None:
            raise RuntimeError('Resource path is required')

        resource = self.context.repo.get_resource(path)
        apply_authorization_operations(resource, operations)

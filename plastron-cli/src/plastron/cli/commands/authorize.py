from argparse import SUPPRESS, Action, ArgumentError, Namespace

from plastron.cli.authorization import ACCESS_MODES, apply_authorization_operations, parse_agents
from plastron.cli.commands import BaseCommand


class AgentAction(Action):
    def __init__(self, option_strings, dest, mode, remove, **kwargs):
        self.mode = mode
        self.remove = remove
        super().__init__(option_strings, dest, **kwargs)

    def __call__(self, parser, namespace, values, option_string=None):
        values = list(values)
        if getattr(namespace, 'path', None) is None and values[-1].startswith('/'):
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

        operations.append((self.mode, self.remove, agents))
        setattr(namespace, self.dest, operations)


def configure_cli(subparsers):
    parser = subparsers.add_parser(name='authorize', description='Create or update a resource ACL')
    parser.add_argument('path', nargs='?', default=SUPPRESS, help='path or URI of the resource to authorize')

    for mode in ACCESS_MODES:
        for option, remove in ((f'--{mode}', False), (f'--no-{mode}', True)):
            parser.add_argument(
                option,
                action=AgentAction,
                nargs='+',
                dest='authorization_operations',
                mode=mode,
                remove=remove,
                metavar='AGENT',
                help=f'{"remove" if remove else "add"} {mode} authorization for one or more agents',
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

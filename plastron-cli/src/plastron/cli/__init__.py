import importlib.metadata
import logging
from typing import Any, cast

import click
import yaml

from plastron.cli.utils import EntryPointsGroup, DEFAULT_LOGGING_OPTIONS, configure_logging
from plastron.context import PlastronContext
from plastron.utils import check_python_version, envsubst

logger = logging.getLogger(__name__)
version = importlib.metadata.version('plastron-cli')


@click.group(
    cls=EntryPointsGroup,
    help='CLI tool for working with a Fedora repository',
    name='plastron',
    entry_points_group='plastron_commands',
)
@click.help_option('--help', '-h')
@click.version_option(version, '--version', '-V')
@click.option(
    '-c',
    '--config',
    'config_file',
    type=click.File(mode='r'),
    envvar='PLASTRON_CONFIG_FILE',
    help='Path to configuration file.',
)
@click.option('-v', '--verbose', is_flag=True, help='Increase the verbosity of the status output.')
@click.option('-q', '--quiet', is_flag=True, help='Decrease the verbosity of the status output.')
@click.option(
    '--on-behalf-of', 'delegated_user', help='Delegate repository operations to this username.', metavar='USERNAME'
)
@click.pass_context
def plastron_command(ctx: click.Context, config_file, verbose: bool, quiet: bool, delegated_user: str | None):
    config = cast(dict[str, Any], envsubst(yaml.safe_load(config_file)))
    plastron_context = PlastronContext(config=config, delegated_user=delegated_user)
    ctx.obj = plastron_context

    configure_logging(config.get('LOGGING', {}), ctx.invoked_subcommand, verbose=verbose, quiet=quiet)

    check_python_version()

    if not quiet:
        title = '|     PLASTRON     |'
        bar = '+' + '=' * (len(title) - 2) + '+'
        spacer = '|' + ' ' * (len(title) - 2) + '|'
        logger.info(f'\n{bar}\n{spacer}\n{title}\n{spacer}\n{bar}\n')

    plastron_context.client.ua_string = f'plastron/{plastron_context.version} ({ctx.invoked_subcommand})'
    logger.debug(f'Client User-Agent set to "{plastron_context.client.ua_string}"')
    logger.info(f'Loaded repo configuration from {config_file.name}')
    if delegated_user is not None:
        logger.info(f'Running repository operations on behalf of {delegated_user}')

    @ctx.call_on_close
    def footer():
        if not quiet:
            logger.info('Script complete. Goodbye!')

    # at this point, main delegates to the subcommand automatically


class ConfigError(Exception):
    def __init__(self, message):
        self.message = message

    def __str__(self):
        return self.message

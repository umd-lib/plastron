import importlib.metadata
import logging
import logging.config
from collections.abc import Iterable
from itertools import chain
from pathlib import Path
from typing import Any

import click
from rdflib import URIRef, Literal
from rdflib.util import from_n3

from plastron.utils import uri_or_curie, datetimestamp

DEFAULT_LOGGING_OPTIONS = {
    'version': 1,
    'formatters': {
        'full': {'format': '%(levelname)s|%(asctime)s|%(threadName)s|%(name)s|%(message)s'},
        'messageonly': {'format': '%(message)s'},
    },
    'handlers': {
        'console': {
            'class': 'logging.StreamHandler',
            'level': 'INFO',
            'formatter': 'messageonly',
            'stream': 'ext://sys.stderr',
        },
    },
    'loggers': {
        '__main__': {'level': 'DEBUG', 'handlers': ['console'], 'propagate': False},
        'plastron': {'level': 'DEBUG', 'handlers': ['console'], 'propagate': False},
        # suppress logging output from paramiko by default
        'paramiko': {'propagate': False},
    },
    'root': {'level': 'DEBUG'},
}

logger = logging.getLogger(__name__)


def clean_lines(*iters: Iterable[str]) -> Iterable[str]:
    """Strips surrounding whitespace and skips empty lines in the given iterables."""
    return filter(lambda s: s != '', map(str.strip, chain(*iters)))


def parse_data_property(p: str, o: str) -> tuple[URIRef, Literal]:
    """Convert a pair of strings to a URIRef predicate and Literal object."""
    return uri_or_curie(p), Literal(from_n3(o))


def parse_object_property(p: str, o: str) -> tuple[URIRef, URIRef]:
    """Convert a pair of strings to a URIRef predicate and URIRef object."""
    return uri_or_curie(p), uri_or_curie(o)


def configure_logging(
    logging_config: dict[str, Any],
    subcommand_name: str | None,
    verbose: bool = False,
    quiet: bool = False,
):
    logging_options = DEFAULT_LOGGING_OPTIONS
    # log file configuration
    log_dirname: str | None = logging_config.get('DIR')
    if log_dirname is not None:
        log_dir = Path(log_dirname)
        log_dir.mkdir(parents=True, exist_ok=True)
        log_file = log_dir / f'plastron.{subcommand_name or ""}.{datetimestamp()}.log'
        logging_options['handlers']['file'] = {
            'class': 'logging.FileHandler',
            'filename': str(log_file),
            'level': logging_config.get('LEVEL', 'DEBUG'),
            'formatter': 'full',
        }
        for logger_name in ('__main__', 'plastron'):
            logging_options['loggers'][logger_name]['handlers'].append('file')

    # manipulate console verbosity
    if verbose:
        logging_options['handlers']['console']['level'] = 'DEBUG'
    elif quiet:
        logging_options['handlers']['console']['level'] = 'WARNING'
    else:
        logging_options['handlers']['console']['level'] = 'INFO'

    logging.config.dictConfig(logging_options)


class EntryPointsGroup(click.Group):
    def __init__(self, entry_points_group: str, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.entry_points_group = entry_points_group

    def __call__(self, *args, **kwargs):
        try:
            return self.main(*args, **kwargs)
        except RuntimeError as e:
            logger.error(str(e))
            raise SystemExit(1)

    def list_commands(self, ctx):
        base = super().list_commands(ctx)
        return base + [ep.name for ep in importlib.metadata.entry_points(group=self.entry_points_group)]

    def get_command(self, ctx, cmd_name):
        try:
            entrypoint = importlib.metadata.entry_points(group=self.entry_points_group)[cmd_name]
            return entrypoint.load()
        except KeyError:
            return super().get_command(ctx, cmd_name)

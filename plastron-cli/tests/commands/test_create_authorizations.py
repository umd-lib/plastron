from unittest.mock import Mock

import click
import pytest

from plastron.cli.authorization import AuthorizationOperation
from plastron.cli.commands.authorize import get_operations, get_agents
from plastron.models.acl import AccessMode
from plastron.namespaces import ipgroup


@pytest.mark.parametrize(
    ('op_specs', 'expected'),
    [
        (
            {
                'add_read': [],
                'remove_read': [],
                'add_write': [],
                'remove_write': [],
                'add_append': [],
                'remove_append': [],
                'add_control': [],
                'remove_control': [],
            },
            [],
        ),
        (
            {'add_read': [ipgroup.world]},
            [AuthorizationOperation(mode=AccessMode.READ, op='add', agents=[ipgroup.world])],
        ),
        (
            {'add_read': [ipgroup.world], 'remove_write': [ipgroup.um]},
            [
                AuthorizationOperation(mode=AccessMode.READ, op='add', agents=[ipgroup.world]),
                AuthorizationOperation(mode=AccessMode.WRITE, op='remove', agents=[ipgroup.um]),
            ],
        ),
        (
            {
                'add_read': [ipgroup.world],
                'remove_read': [ipgroup.um],
                'add_write': [ipgroup.world],
                'remove_write': [ipgroup.um],
                'add_append': [ipgroup.world],
                'remove_append': [ipgroup.um],
                'add_control': [ipgroup.world],
                'remove_control': [ipgroup.um],
            },
            [
                AuthorizationOperation(mode=AccessMode.READ, op='add', agents=[ipgroup.world]),
                AuthorizationOperation(mode=AccessMode.READ, op='remove', agents=[ipgroup.um]),
                AuthorizationOperation(mode=AccessMode.WRITE, op='add', agents=[ipgroup.world]),
                AuthorizationOperation(mode=AccessMode.WRITE, op='remove', agents=[ipgroup.um]),
                AuthorizationOperation(mode=AccessMode.APPEND, op='add', agents=[ipgroup.world]),
                AuthorizationOperation(mode=AccessMode.APPEND, op='remove', agents=[ipgroup.um]),
                AuthorizationOperation(mode=AccessMode.CONTROL, op='add', agents=[ipgroup.world]),
                AuthorizationOperation(mode=AccessMode.CONTROL, op='remove', agents=[ipgroup.um]),
            ],
        ),
    ],
)
def test_get_operations(op_specs, expected):
    assert list(get_operations(op_specs)) == expected


@pytest.mark.parametrize(
    ('agents_string', 'expected'),
    [
        (None, []),
        ('', []),
        ('ipgroup:world', [ipgroup.world]),
        ('ipgroup:um,ipgroup:hornbake', [ipgroup.um, ipgroup.hornbake]),
    ],
)
def test_get_agents(agents_string, expected):
    assert get_agents(Mock(click.Context), Mock(click.Parameter), agents_string) == expected

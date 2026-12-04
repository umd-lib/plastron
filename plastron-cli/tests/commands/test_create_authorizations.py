from argparse import ArgumentParser
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from plastron.cli.commands.create import Command, configure_cli
from rdflib import RDF, Graph, URIRef

from plastron.namespaces import acl, foaf, ipgroup, webac


def create_parser():
    parser = ArgumentParser()
    subparsers = parser.add_subparsers()
    configure_cli(subparsers)
    return parser


def test_authorize_options_accumulate_multiple_grants():
    args = create_parser().parse_args(
        [
            'create',
            '--auth',
            'read',
            'ipgroup:world',
            '--authorize',
            'write',
            'ipgroup:mckeldin-staff',
            '--authorize',
            'append',
            'foaf:Organization',
            '--auth',
            'control',
            'foaf:Person',
            '/resource',
        ]
    )

    assert args.authorizations == [
        ('read', [ipgroup.world]),
        ('write', [ipgroup['mckeldin-staff']]),
        ('append', [foaf.Organization]),
        ('control', [foaf.Person]),
    ]


def test_authorize_rejects_unknown_mode():
    with pytest.raises(SystemExit):
        create_parser().parse_args(['create', '--auth', 'delete', 'foaf:Agent', '/resource'])


def test_create_writes_acl_authorizations():
    client = Mock()
    resource_uri = 'http://example.org/fcrepo/rest/resource'
    acl_uri = f'{resource_uri}/fcr:acl'

    client.create_at_path.return_value = SimpleNamespace(uri=resource_uri)
    client.head.return_value = SimpleNamespace(
        ok=True,
        links={'acl': {'url': '/fcrepo/rest/resource/fcr:acl'}},
    )

    context = SimpleNamespace(client=client)
    args = create_parser().parse_args(
        [
            'create',
            '--auth',
            'read',
            'ipgroup:world',
            '--auth',
            'write',
            'ipgroup:mckeldin-staff',
            '--authorize',
            'append',
            'foaf:Organization',
            '--auth',
            'control',
            'foaf:Person',
            '/resource',
        ]
    )

    Command(context)(args)

    client.create.assert_called_once()
    create_call = client.create.call_args.kwargs
    assert create_call['url'] == acl_uri
    assert create_call['headers'] == {'Content-Type': 'text/turtle'}

    graph = Graph().parse(data=create_call['data'], format='turtle')
    authorization_subjects = set(graph.subjects(RDF.type, acl.Authorization))

    assert len(authorization_subjects) == 4
    assert (URIRef(acl_uri), RDF.type, webac.Acl) in graph
    assert set(graph.objects(None, acl.accessTo)) == {URIRef(resource_uri)}
    assert {
        (mode, agent)
        for subject in authorization_subjects
        for mode in graph.objects(subject, acl.mode)
        for agent in graph.objects(subject, acl.agent)
    } == {
        (acl.Read, ipgroup.world),
        (acl.Write, ipgroup['mckeldin-staff']),
        (acl.Append, foaf.Organization),
        (acl.Control, foaf.Person),
    }

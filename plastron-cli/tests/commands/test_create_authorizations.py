from argparse import ArgumentParser
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from plastron.cli.commands.create import Command, configure_cli
from plastron.models.acl import ACL
from rdflib import RDF, Graph, Literal, URIRef

from plastron.namespaces import acl, foaf, ipgroup, rdfs, webac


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

    repository_resource = Mock(url=resource_uri)
    repository_resource.get_acl.return_value = None

    acl_resource = Mock(url=acl_uri)
    acl_resource.describe.return_value = ACL(uri=URIRef(acl_uri))

    repo = Mock()
    repo.get_resource.return_value = repository_resource
    repo.create.return_value = acl_resource

    repository_resource.repo = repo

    context = SimpleNamespace(client=client, repo=repo)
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

    repo_resource = repo.get_resource.return_value
    repo_resource.get_acl.assert_called_once()
    repo.create.assert_called_once()
    create_call = repo.create.call_args.kwargs

    assert create_call['url'] == acl_uri
    assert create_call['headers'] == {'Content-Type': 'text/turtle'}

    created_graph = Graph().parse(data=create_call['data'], format='turtle')
    assert any(created_graph.triples((None, RDF.type, webac.Acl)))

    graph = acl_resource.describe.return_value.graph
    authorization_subjects = set(graph.subjects(RDF.type, acl.Authorization))

    assert len(authorization_subjects) == 4
    assert (URIRef(acl_uri), RDF.type, webac.Acl) in graph
    assert set(graph.objects(None, acl.accessTo)) == {URIRef(resource_uri)}
    assert {
        (subject, mode, agent)
        for subject in authorization_subjects
        for mode in graph.objects(subject, acl.mode)
        for agent in graph.objects(subject, acl.agent)
    } == {
        (URIRef(f'{acl_uri}#read'), acl.Read, ipgroup.world),
        (URIRef(f'{acl_uri}#write'), acl.Write, ipgroup['mckeldin-staff']),
        (URIRef(f'{acl_uri}#append'), acl.Append, foaf.Organization),
        (URIRef(f'{acl_uri}#control'), acl.Control, foaf.Person),
    }

    assert {
        (subject, label)
        for subject in authorization_subjects
        for label in graph.objects(subject, rdfs.label)
    } == {
        (URIRef(f'{acl_uri}#read'), Literal('Read Authorization')),
        (URIRef(f'{acl_uri}#write'), Literal('Write Authorization')),
        (URIRef(f'{acl_uri}#append'), Literal('Append Authorization')),
        (URIRef(f'{acl_uri}#control'), Literal('Control Authorization')),
    }

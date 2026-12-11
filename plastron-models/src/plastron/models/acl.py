from enum import Enum

from typing import NamedTuple

from rdflib import RDF, URIRef
from plastron.namespaces import acl, webac
from plastron.rdfmapping.decorators import rdf_type
from plastron.rdfmapping.descriptors import ObjectProperty
from plastron.rdfmapping.resources import RDFResource


class Mode(NamedTuple):
    name: str
    uri: URIRef
    label: str


class AccessMode(Enum):
    READ = Mode('read', acl.Read, 'Read Authorization')
    WRITE = Mode('write', acl.Write, 'Write Authorization')
    APPEND = Mode('append', acl.Append, 'Append Authorization')
    CONTROL = Mode('control', acl.Control, 'Control Authorization')

    @classmethod
    def names(cls) -> list[str]:
        return [mode.value.name for mode in cls]

    def __str__(self):
        return self.value.name


@rdf_type(webac.Acl)
class ACL(RDFResource):
    @property
    def authorizations(self):
        for subject in self.graph.subjects(RDF.type, acl.Authorization):
            yield Authorization(uri=subject, graph=self.graph)

    def get_authorization(self, mode: AccessMode):
        uri = self.uri + '#' + str(mode)
        return Authorization(uri=uri, graph=self.graph)


@rdf_type(acl.Authorization)
class Authorization(RDFResource):
    agent = ObjectProperty(acl.agent, required=True, repeatable=True)
    mode = ObjectProperty(acl.mode, required=True, repeatable=True)
    access_to = ObjectProperty(acl.accessTo, required=True)
    default = ObjectProperty(acl.default)

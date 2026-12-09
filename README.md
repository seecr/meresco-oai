# Meresco OAI

The components to build an [OAI-PMH](https://www.openarchives.org/pmh/) repository with
[Meresco](https://github.com/seecr/meresco-components). Its own index, OaiJazz, keeps
repositories of over a million records fast.

Meresco is an open-source platform to build search engines, repositories and archives,
developed by [Seecr](https://seecr.nl) since 2007, with SURF, Kennisnet, Beeld en
Geluid and others. It is maintained and in production every day: Edurep (Kennisnet)
and HBO Kennisbank (SURF) run on Meresco.

## What's in it

- `OaiPmh`: answers all six OAI-PMH verbs (Identify, ListMetadataFormats, ListSets,
  ListIdentifiers, ListRecords, GetRecord), with resumption tokens, sets and deleted
  records.
- `OaiJazz`: the OAI index, on Lucene: which records, with which datestamps, in which
  sets and metadata formats. It hands out records in order of change, in batches.
- `OaiAddRecord`: puts records into OaiJazz as they are added, with their metadata
  format and sets.
- `SuspendRegister` and `x-wait`: a harvester that asks with `x-wait=True` keeps its
  connection open and gets new records as soon as they arrive, instead of polling.
- `OaiSetMask`, `OaiBranding`, `OaiProvenance`: a repository that shows only some sets,
  branding in Identify, provenance in each record.
- `OaiInfo`: a web page and JSON with the state of the repository.
- `meresco-oai-export` and `meresco-oai-import`: write an OaiJazz index to a file,
  and build a new one from it. `meresco-oai-dump-repo`: write the records of any OAI-PMH
  repository to a directory.

## A repository

```python
from meresco.core import Observable
from meresco.components.http import ObservableHttpServer
from meresco.oai import OaiPmh, OaiJazz, SuspendRegister
from meresco.sequentialstore import MultiSequentialStorage
from weightless.core import be

oaiJazz = OaiJazz("data/oai")
storage = MultiSequentialStorage("data/storage")
register = SuspendRegister()

server = be(
    (Observable(),
        (ObservableHttpServer(reactor, port),
            (OaiPmh(repositoryName="My Repository", adminEmail="info@example.org",
                    supportXWait=True),
                (register,),
                (oaiJazz,
                    (register,),
                ),
                (storage,),         # the records themselves, by identifier and prefix
            )
        )
    )
)

oaiJazz.updateMetadataFormat(prefix="oai_dc", schema="...", namespace="...")
storage.addData(identifier="record:1", name="oai_dc", data=b"<oai_dc:dc>...</oai_dc:dc>")
oaiJazz.addOaiRecord(identifier="record:1", metadataPrefixes=["oai_dc"])
```

OaiJazz uses Lucene through PyLucene: start the JVM first with
`from lucene import initVM; initVM()` and `from meresco_oai import initVM; initVM()`.

To harvest from an OAI-PMH repository, use `OaiDownloadProcessor` from
[meresco-oai-common](https://github.com/seecr/meresco-oai-common), or the
[metastreams-harvester](https://github.com/seecr/metastreams-harvester).

## The Meresco repositories

- [meresco-core](https://github.com/seecr/meresco-core): observables and message
  passing; the base of all the others.
- [weightless-core](https://github.com/seecr/weightless-core): the coroutine-based I/O
  Meresco runs on.
- [meresco-components](https://github.com/seecr/meresco-components): the components:
  HTTP, SRU, CQL, drilldown, logging and more.
- **meresco-oai**: this repository.
- [meresco-lucene](https://github.com/seecr/meresco-lucene): Lucene search, through
  PyLucene.
- [metastreams-harvester](https://github.com/seecr/metastreams-harvester): the harvester.

## Installing

The easiest way is with Seecr's Debian packages (`python3-meresco-oai` and its
dependencies, PyLucene included), available by subscription.
[Get in touch](https://seecr.nl/en/contact).

From source: the dependencies are in `deps.txt` and `build-deps.txt`; the Java part
(`src/`) is compiled with `src/build.sh`. Run the tests with:

```sh
cd test
./alltests.sh
```

## License

GPL-2.0, see [COPYING](COPYING).

# Production AI & RAG Data Infrastructure

**Reference implementation | Python · Pub/Sub · Dataflow/Beam · Pinecone · Neo4j**

A retrieval-focused data engineering system that turns versioned documents into searchable chunks with deterministic IDs, embedding lineage, tenant filtering and entity metadata. It supports incremental refresh and presents evidence packets with document revision citations.

## Architecture

```mermaid
flowchart LR
  A[Versioned synthetic documents] --> B[Contract validation]
  B --> C[Chunking and embedding]
  C --> D[Versioned vector index]
  C --> E[Entity relationships]
  D --> F[Tenant-filtered retrieval]
  E --> F
  F --> G[Evidence packet with revision citations]
  A -. Optional ingestion .-> H[Pub/Sub / Beam / Dataflow]
  H -.-> C
  D -. Optional snapshot .-> I[Pinecone]
  E -. Optional snapshot .-> J[Neo4j]
```

The local path is self-contained. The included embedding model is feature hashing over words: a transparent lexical baseline, not a neural embedding service. Graph metadata adds a small explicit match bonus. There is no LLM answer-generation endpoint in the core demo.

## Quick start

Python 3.11+, no additional packages or API keys for the local demo.

```bash
python rag.py --query "How do Kafka offsets support replay?"
python evaluate.py
python -m unittest discover -v
```

A sample result includes the source title, relevance score, document ID, version, chunk number, excerpt and explicit entity metadata. An unknown tenant yields insufficient_evidence.

## Data engineering properties

- Deterministic chunk IDs include source document ID, revision, ordinal and embedding-model version.
- Only a newer document revision replaces its chunks and graph edges.
- Duplicate revisions are no-ops. Conflicting same-version updates and cross-tenant mutations are rejected.
- Tombstones remove searchable content while preserving the latest document state.
- Tenant filtering is applied before scoring. Tenant identity must be authenticated in a real API; CLI accepts it for demonstration.
- Evidence is source-cited and treated as untrusted text to protect the generation boundary.

## Optional integrations

`integrations/beam_chunk_pipeline.py` runs document preprocessing using Apache Beam and emits canonical chunk events with a separate invalid-record output. Use DirectRunner for batch data or DataflowRunner with a configured GCP project, region, staging and temporary locations for managed execution. Pub/Sub mode consumes a subscription and writes valid and DLQ messages to separate topics.

`integrations/publish_snapshot.py` exports the current tenant's index to a new Pinecone namespace and Neo4j generation. Configure a 256-dimensional cosine Pinecone index and Neo4j credentials using environment variables, install the optional requirements, and use the command below. The generation is staged, not automatically activated. Validate both stores and switch reader configuration together; old generations must be retired per retention policy.

```bash
python -m pip install -r integrations/requirements.txt
python integrations/publish_snapshot.py --tenant engineering
```

The Beam and snapshot exporters are separate integration paths; connecting their outputs into an externally managed continuously refreshed index needs an orchestration layer and integration testing. No paid services are called by the core.

## Repository map

- `rag.py`: document contracts, chunking, embedding baseline, versioned retrieval and evidence packets.
- `evaluate.py`: synthetic retrieval regression metrics (Recall@3 and MRR).
- `test_rag.py`: tenant isolation, stale updates, conflicts, deletes, normalization and abstention.
- `integrations/`: Apache Beam and optional Pinecone/Neo4j publication.
- `docs/`: architecture, security, rollout and measured local validation.

## Scope

Synthetic documents only. No customer material or private data. The portfolio demonstrates retrieval infrastructure; it does not claim enterprise-scale neural embedding or a complete production LLM application.


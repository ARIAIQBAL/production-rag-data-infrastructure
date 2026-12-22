"""Small deterministic retrieval regression set. Not a production benchmark."""
import json
from rag import connect,index,retrieve,SAMPLE

def main():
    db=connect(':memory:')
    for d in SAMPLE: index(db,d)
    queries=[('Iceberg file compaction','lakehouse-guide'),('Kafka offsets replay','streaming-runbook'),('embedding model lineage vector search','rag-guide')]
    results=[]
    for query,expected in queries:
        hits=retrieve(db,query,'engineering'); rank=next((i+1 for i,h in enumerate(hits) if h['citation'].startswith(expected+'@')),None)
        results.append({'query':query,'expected_document':expected,'rank':rank})
    print(json.dumps({'queries':results,'recall_at_3':sum(r['rank'] is not None for r in results)/len(results),'mean_reciprocal_rank':sum(1/r['rank'] if r['rank'] else 0 for r in results)/len(results),'scope':'Three synthetic regression queries; not a general quality estimate'},indent=2)); db.close()

if __name__=='__main__': main()

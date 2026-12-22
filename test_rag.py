import tempfile
import unittest
from pathlib import Path
from rag import connect,index,chunk,embed,retrieve,evidence_packet,SAMPLE

class RagTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); self.db=connect(Path(self.tmp.name)/'db');
        for d in SAMPLE: index(self.db,d)
    def tearDown(self): self.db.close(); self.tmp.cleanup()
    def test_tenant_isolation_and_relevance(self):
        hits=retrieve(self.db,'Kafka offsets replay','engineering'); self.assertTrue(hits); self.assertTrue(hits[0]['citation'].startswith('streaming-runbook'))
        self.assertFalse(any(h['citation'].startswith('restricted') for h in hits)); self.assertEqual(retrieve(self.db,'Kafka','unknown'),[])
    def test_refresh_delete_replay_and_conflict(self):
        d=SAMPLE[0]; self.assertEqual(index(self.db,d),'unchanged'); updated={**d,'version':2,'body':'Zebra migration instructions','entities':['zebra']}; self.assertEqual(index(self.db,updated),'indexed')
        self.assertEqual(index(self.db,d),'stale'); self.assertEqual(self.db.execute('SELECT COUNT(*) FROM edges WHERE doc_id=? AND entity=?',(d['doc_id'],'iceberg')).fetchone()[0],0)
        with self.assertRaises(ValueError): index(self.db,{**updated,'body':'conflict'})
        with self.assertRaises(ValueError): index(self.db,{**updated,'version':3,'tenant':'finance'})
        index(self.db,{**updated,'version':3,'deleted':True,'body':''}); self.assertEqual(self.db.execute('SELECT COUNT(*) FROM chunks WHERE doc_id=?',(d['doc_id'],)).fetchone()[0],0)
    def test_chunk_and_embedding(self):
        self.assertEqual(list(chunk('one two three four five',3,1)),['one two three','three four five']); self.assertEqual(embed('Kafka'),embed('kafka')); self.assertAlmostEqual(sum(x*x for x in embed('one two')),1)
    def test_abstain(self): self.assertEqual(evidence_packet(self.db,'Kafka','unknown')['status'],'insufficient_evidence')
    def test_invalid_document_shape(self):
        with self.assertRaises(ValueError): index(self.db,[])
        with self.assertRaises(ValueError): index(self.db,{**SAMPLE[0],'version':0})

if __name__=='__main__': unittest.main()

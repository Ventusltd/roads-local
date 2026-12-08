"""Actual Parquet stage/readback fixture; requires pinned PR13 dependencies."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import pyarrow as pa
import pyarrow.parquet as pq
from shapely.geometry import box
from assignment_checkpoint import seal_verified, readback_verified
from memory_lab import checkpoint
from national_node_index import project_batch, transforms, digest
from national_topology import CODES, assignment

class ActualCheckpoint(unittest.TestCase):
    def test_interrupted_seal_and_independent_readback(self):
        with tempfile.TemporaryDirectory() as tmp:
            source, staged = Path(tmp)/'source', Path(tmp)/'staged'
            source.mkdir(); staged.mkdir()
            geoms = dict(zip(CODES,[box(-2,50,2,54),box(-5,54,-2,59),
                box(-5,50,-2,54),box(-8,54,-5.5,56)]))
            raw = pa.record_batch([pa.array([1,2,3],type=pa.int64()),
                pa.array([-1000000,-59290000,100000000],type=pa.int32()),
                pa.array([515000000,546000000,515000000],type=pa.int32())],
                names=['id','lon_e7','lat_e7'])
            original = project_batch(raw,transforms())
            good = assignment(original,geoms)
            self.assertEqual(good.num_rows,3)
            self.assertEqual(good.column(good.schema.get_field_index('crs_mask')).to_pylist()[-1],0)
            name='nodes-000.parquet'
            pq.write_table(pa.Table.from_batches([original]),source/name,compression='zstd')
            pq.write_table(pa.Table.from_batches([good]),staged/name,compression='zstd')
            receipt={'files':[{'path':name,'sha256':digest(source/name),'rows':3}],
                     'verified_nodes':3}
            contract=dict(canonical_sha256='a'*64,node_index_sha256='b'*64,
                boundary_sha256='c'*64,producer_commit='d'*40,schema='assigned.v1',
                stage='polygon_assignment',expected_rows=3,
                expected_schema=str(pq.ParquetFile(staged/name).schema_arrow))
            resources=dict(seconds=1,peak_rss_kib=1,sampled_spill_bytes=0)
            with patch.object(checkpoint.os,'replace',side_effect=OSError('interrupted')):
                with self.assertRaisesRegex(OSError,'interrupted'):
                    seal_verified(source,staged,receipt,geoms,contract,resources)
            partial=staged/'checkpoint.json.partial'
            self.assertTrue(partial.exists())
            self.assertFalse((staged/'checkpoint.json').exists())
            with self.assertRaisesRegex(ValueError,'manifest missing or untrusted'):
                readback_verified(source,staged,receipt,geoms,contract,digest(partial))
            partial.unlink()
            key=seal_verified(source,staged,receipt,geoms,contract,resources)
            self.assertEqual(readback_verified(source,staged,receipt,geoms,contract,key)['rows'],3)
            wrong=dict(contract,producer_commit='e'*40)
            with self.assertRaisesRegex(ValueError,'incompatible'):
                readback_verified(source,staged,receipt,geoms,wrong,key)
            i=good.schema.get_field_index('id')
            bad=good.set_column(i,'id',pa.array([2,1,3],type=good.schema.field(i).type))
            pq.write_table(pa.Table.from_batches([bad]),staged/name,compression='zstd')
            # Even with equal row count, a modified candidate cannot pass trusted readback.
            with self.assertRaisesRegex(ValueError,'content/count mismatch'):
                readback_verified(source,staged,receipt,geoms,contract,key)

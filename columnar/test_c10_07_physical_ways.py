"""C10-07 replacement: actual complete native ways across physical shards."""
import json
import tempfile
import unittest
from pathlib import Path
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from partition_export import records, write_part

class PhysicalWayAudit(unittest.TestCase):
    def test_two_shards_preserve_complete_ordered_references(self):
        with tempfile.TemporaryDirectory() as tmp, duckdb.connect() as db:
            out=Path(tmp)
            db.execute("""CREATE SCHEMA src;
                CREATE TABLE src.nodes(id BIGINT,lat_e7 INTEGER,lon_e7 INTEGER,tags VARCHAR);
                CREATE TABLE src.ways(id BIGINT,tags VARCHAR);
                CREATE TABLE src.way_nodes(way_id BIGINT,ordinal INTEGER,node_id BIGINT);
                CREATE TABLE src.relations(id BIGINT,tags VARCHAR);
                CREATE TABLE src.relation_members(relation_id BIGINT,ordinal INTEGER,
                    member_type VARCHAR,member_id BIGINT,role_json VARCHAR);
                CREATE TABLE owned(crs UTINYINT,i INTEGER,j INTEGER,kind VARCHAR,id BIGINT,
                    geometric BOOLEAN,primary_owner BOOLEAN);""")
            a,b=9007199254740993,9007199254740994
            db.executemany("INSERT INTO src.ways VALUES (?,'{}')",[(a,),(b,)])
            db.executemany("INSERT INTO src.way_nodes VALUES (?,?,?)",
                [(a,2,11),(b,1,22),(a,0,11),(b,0,21),(a,1,12)])
            db.executemany("INSERT INTO owned VALUES (0,1,2,'ways',?,true,true)",[(b,),(a,)])
            data=records(db).fetch_arrow_table()
            self.assertEqual(data.num_rows,2)
            inventory=out/'partition-inventory.jsonl'
            with inventory.open('w') as f:
                seq=write_part(data.slice(0,1),out,(0,1,2),0,f)
                self.assertEqual(write_part(data.slice(1,1),out,(0,1,2),seq,f),2)
            entries=[json.loads(line) for line in inventory.read_text().splitlines()]
            self.assertEqual(len({e['tile_id'] for e in entries}),1)
            self.assertEqual([e['part'] for e in entries],[0,1])
            expected=[(str(a),0,['11','12','11']),(str(b),1,['21','22'])]
            def decoded():
                actual=[]
                for e in entries:
                    pf=pq.ParquetFile(out/e['path'])
                    self.assertTrue(all(pf.metadata.row_group(i).column(j).compression=='ZSTD'
                        for i in range(pf.metadata.num_row_groups) for j in range(pf.metadata.num_columns)))
                    for row in pf.read().to_pylist():
                        record=json.loads(row['record_json'])
                        self.assertEqual(row['record_type'],'ways')
                        self.assertEqual(record['id'],row['osm_id'])
                        actual.append((row['osm_id'],row['source_ordinal'],record['nodes']))
                return actual
            self.assertEqual(decoded(),expected)
            part=out/entries[0]['path']
            table=pq.ParquetFile(part).read()
            idx=table.schema.get_field_index('record_json')
            altered=json.loads(table['record_json'][0].as_py());altered['nodes']=['11','13','11']
            pq.write_table(table.set_column(idx,'record_json',pa.array([json.dumps(altered)])),
                part,compression='zstd')
            self.assertEqual(pq.ParquetFile(part).metadata.num_rows,1)
            self.assertNotEqual(decoded(),expected)

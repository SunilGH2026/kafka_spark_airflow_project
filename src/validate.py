import sys
import pyarrow.dataset as ds
from common import run_dir

run_id = sys.argv[1]
path = run_dir(run_id) / 'orders'
table = ds.dataset(str(path), format='parquet').to_table()
rows = table.to_pylist()
assert len(rows) == 10, f'Expected 10 orders, found {len(rows)}'
assert len({r['order_id'] for r in rows}) == 10, 'Duplicate order IDs'
assert all(r['total_amount'] >= 0 for r in rows), 'Negative total amount'
print(f'Validation succeeded for {len(rows)} orders')

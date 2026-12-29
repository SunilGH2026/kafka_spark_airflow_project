import os
import sys
from decimal import Decimal
import pyarrow.dataset as ds
import psycopg2
from common import run_dir

run_id = sys.argv[1]
rows = ds.dataset(str(run_dir(run_id) / 'orders'), format='parquet').to_table().to_pylist()
summary = {}
for row in rows:
    product = row['product']
    if product not in summary:
        summary[product] = [0, Decimal('0')]
    summary[product][0] += 1
    summary[product][1] += Decimal(str(row['total_amount']))
with psycopg2.connect(os.environ['POSTGRES_DSN']) as conn:
    with conn.cursor() as cur:
        cur.execute("""CREATE TABLE IF NOT EXISTS sales_summary (
            run_id TEXT NOT NULL,
            product TEXT NOT NULL,
            order_count INTEGER NOT NULL,
            total_sales NUMERIC(18,2) NOT NULL,
            PRIMARY KEY (run_id, product)
        )""")
        for product, (count, total) in summary.items():
            cur.execute("""INSERT INTO sales_summary(run_id, product, order_count, total_sales)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (run_id, product) DO UPDATE SET
                order_count = EXCLUDED.order_count, total_sales = EXCLUDED.total_sales""",
                (run_id, product, count, total))
print(f'Upserted {len(summary)} product summaries for {run_id}')

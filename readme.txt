# Local
python main.py --config config/customer_ingestion.json \
    --input-url https://raw.githubusercontent.com/gohils/zemr_notebook/refs/heads/master/data/customers.csv \
    --project zsgbigquery1 --dataset cdw1 --table customer_raw \
    --credentials /c/temp/gcp/gcp-sa-key.json

docker build -t zpython-ingestion-runtime:1.0 .

# wsl linux terminal
docker run \
    -v /mnt/c/temp/gcp/gcp-sa-key.json:/secrets/sa-key.json:ro \
    zpython-ingestion-runtime:1.0 \
    --config https://raw.githubusercontent.com/gohils/zemr_notebook/refs/heads/master/data/config/customer_ingestion.json \
    --input-url https://raw.githubusercontent.com/gohils/zemr_notebook/refs/heads/master/data/customers.csv \
    --project zsgbigquery1 --dataset cdw1 --table customer_raw \
    --credentials /secrets/sa-key.json

docker run \
    -v /mnt/c/temp/gcp/gcp-sa-key.json:/secrets/sa-key.json:ro \
    zpython-ingestion-runtime:1.0 \
    --config https://raw.githubusercontent.com/gohils/zemr_notebook/refs/heads/master/data/config/products_ingestion.json \
    --input-url https://raw.githubusercontent.com/gohils/zemr_notebook/refs/heads/master/data/products.csv \
    --project zsgbigquery1 --dataset cdw1 --table products_raw \
    --credentials /secrets/sa-key.json

docker run \
    -v /mnt/c/temp/gcp/gcp-sa-key.json:/secrets/sa-key.json:ro \
    zpython-ingestion-runtime:1.0 \
    --config https://raw.githubusercontent.com/gohils/zemr_notebook/refs/heads/master/data/config/sales_orders_ingestion.json \
    --input-url https://raw.githubusercontent.com/gohils/zemr_notebook/refs/heads/master/data/sales_orders.csv \
    --project zsgbigquery1 --dataset cdw1 --table sales_orders_raw \
    --credentials /secrets/sa-key.json

# git bash windows
MSYS_NO_PATHCONV=1 docker run \
    -v /c/temp/gcp/gcp-sa-key.json:/secrets/sa-key.json:ro \
    zpython-ingestion-runtime:1.0 \
    --config config/customer_ingestion.json \
    --input-url https://raw.githubusercontent.com/gohils/zemr_notebook/refs/heads/master/data/customers.csv \
    --project zsgbigquery1 --dataset cdw1 --table customer_raw1 \
    --credentials /secrets/sa-key.json
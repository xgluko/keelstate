# Local S3 for development (MinIO in Docker)
docker run -d --name keelstate-minio -p 127.0.0.1:9000:9000 \
  -e MINIO_ROOT_USER=keeldemo -e MINIO_ROOT_PASSWORD=keeldemo-secret \
  quay.io/minio/minio server /data

export DEMO_S3_ENDPOINT="http://127.0.0.1:9000"
export DEMO_S3_BUCKET="keelstate-demo"
export AWS_ACCESS_KEY_ID="keeldemo"
export AWS_SECRET_ACCESS_KEY="keeldemo-secret"
# Create the bucket once, e.g. with the MinIO client: mc mb local/keelstate-demo
demo/takeover-failback-demo.sh

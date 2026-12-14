# Conformance testing binary for AWS / S3+MySQL

This binary is used for checking Tessera conformance against S3-compatible object storage and MySQL (including AWS S3 + Aurora MySQL).

To run it locally against MySQL and SeaweedFS using Docker Compose:

```bash
docker compose -f ./cmd/conformance/aws/docker/compose.yaml up --build --detach --wait
```

To deploy and run it on AWS, see the instructions in the
[README file in the /deployment/live/aws/codelab directory](/deployment/live/aws/codelab).

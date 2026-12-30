# Conformance testing binary for AWS / S3+MySQL (deprecated `storage/aws` API)

This binary stays on the deprecated [`storage/aws`](/storage/aws/) compatibility wrapper so CI continues to exercise backwards compatibility end-to-end. New deployments should use [`cmd/conformance/objstore`](../objstore/).

To run it locally against MySQL and SeaweedFS using Docker Compose:

```bash
docker compose -f ./cmd/conformance/aws/docker/compose.yaml up --build --detach --wait
```

To deploy and run it on AWS, see the instructions in the
[README file in the /deployment/live/aws/codelab directory](/deployment/live/aws/codelab).

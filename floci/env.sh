# source floci/env.sh: każde wywołanie AWS idzie do floci (bez tej zmiennej kod trafiłby do prawdziwego AWS)
export AWS_ENDPOINT_URL=http://localhost.floci.io:4566 AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=eu-central-1

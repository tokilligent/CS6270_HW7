FROM python:3.11-slim

WORKDIR /app

# Runtime dependencies only (pytest etc. are not needed in the image).
RUN pip install --no-cache-dir "boto3>=1.26" "click>=8.0" "jsonschema>=3.2"

COPY consumer/ consumer/

# AWS credentials are passed at run time with --env-file
# (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN); boto3 reads them automatically.
CMD ["python", "-m", "consumer", "-r", "us-east-1", "-rq", "cs5270-requests", "-s", "dynamodb", "-dwt", "widgets"]

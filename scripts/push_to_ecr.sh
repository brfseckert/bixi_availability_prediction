#!/usr/bin/env bash
set -euo pipefail

REGION="us-east-1"

if [ $# -lt 1 ]; then
    echo "Usage: $0 <ecr-repo-name> [image-tag]"
    echo "Example: $0 bixi-availability-prediction-dev latest"
    exit 1
fi

ECR_REPO_NAME="$1"
IMAGE_TAG="${2:-latest}"

ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
ECR_URI="${ACCOUNT_ID}.dkr.ecr.${REGION}.amazonaws.com"
FULL_IMAGE="${ECR_URI}/${ECR_REPO_NAME}:${IMAGE_TAG}"

echo "Authenticating Docker with ECR..."
aws ecr get-login-password --region "$REGION" | docker login --username AWS --password-stdin "$ECR_URI"

echo "Building image..."
docker build -t "${ECR_REPO_NAME}:${IMAGE_TAG}" .

echo "Tagging image as ${FULL_IMAGE}..."
docker tag "${ECR_REPO_NAME}:${IMAGE_TAG}" "$FULL_IMAGE"

echo "Pushing to ECR..."
docker push "$FULL_IMAGE"

echo "Done. Image pushed to ${FULL_IMAGE}"

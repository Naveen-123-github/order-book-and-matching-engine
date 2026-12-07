#!/usr/bin/env bash
# Deploy to your AWS account (needs terraform and AWS credentials configured, e.g. `aws configure`).
#   scripts/deploy-aws.sh <ec2-key-pair-name>        deploy
#   scripts/deploy-aws.sh destroy                    tear everything down (stops the billing)
set -euo pipefail
cd "$(dirname "$0")/../deploy/aws"
terraform init -input=false >/dev/null
if [[ "${1:-}" == "destroy" ]]; then
  terraform destroy -auto-approve -var "my_ip=0.0.0.0/32" -var "key_name=unused"
  exit
fi
KEY=${1:?usage: deploy-aws.sh <ec2-key-pair-name> | destroy}
MYIP="$(curl -s https://checkip.amazonaws.com)/32"
terraform apply -var "my_ip=$MYIP" -var "key_name=$KEY"
echo "First boot builds the image (~5 min). Then open the dashboard URL above."
echo "Load test from your laptop:  java -cp exchange-app/target/exchange.jar com.exchange.gateway.LoadGenerator --host=<ip> --mid=100000"

#!/usr/bin/env bash
# Stop hook: Terraform state에 AWS 리소스가 남아 있으면 비용 경고를 띄운다.
state="${CLAUDE_PROJECT_DIR:-.}/infra/terraform.tfstate"
[ -f "$state" ] || exit 0
n=$(jq '[.resources[]?] | length' "$state" 2>/dev/null || echo 0)
[ "$n" -gt 0 ] || exit 0
jq -n --arg n "$n" '{systemMessage: ("AWS 리소스 \($n)개가 Terraform state에 남아 있습니다 (전체 가동 시 약 $1.9/h). 측정이 끝났다면 ./scripts/eks/down.sh 로 삭제하세요.")}'

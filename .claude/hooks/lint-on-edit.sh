#!/usr/bin/env bash
# PostToolUse hook (Write|Edit): .tf 는 terraform fmt, .sh 는 bash -n 문법 검사.
# 문법 오류는 exit 2 로 Claude에게 알려 바로 고치게 한다.
f=$(jq -r '.tool_input.file_path // .tool_response.filePath // empty')
[ -n "$f" ] && [ -f "$f" ] || exit 0
case "$f" in
  *.tf)
    command -v terraform >/dev/null || exit 0
    out=$(terraform fmt "$f" 2>&1) || { echo "terraform fmt 실패: $f" >&2; echo "$out" >&2; exit 2; }
    ;;
  *.sh)
    out=$(bash -n "$f" 2>&1) || { echo "bash 문법 오류: $f" >&2; echo "$out" >&2; exit 2; }
    ;;
esac
exit 0

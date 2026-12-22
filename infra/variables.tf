variable "region" {
  description = "두 DC(EKS 클러스터)를 둘 리전. 1단계는 같은 리전의 VPC 2개로 IDC 2곳을 흉내 낸다."
  type        = string
  default     = "ap-northeast-2"
}

variable "name" {
  type    = string
  default = "kafka-poc"
}

variable "admin_cidrs" {
  description = "EKS API(kubectl)에 접근할 공인 IP 대역. 예: [\"203.0.113.10/32\"]. 0.0.0.0/0 사용 금지."
  type        = list(string)
}

variable "kubernetes_version" {
  type    = string
  default = "1.37"
}

variable "node_instance_types" {
  description = "DC당 노드 타입. 브로커 3 + 컨트롤러 3 + MM2 + 앱 (+ DC1은 관찰 스택)이 들어갈 크기."
  type        = list(string)
  default     = ["m6i.xlarge"]
}

variable "node_count" {
  description = "DC당 노드 수 (AZ 3개에 1대씩)"
  type        = number
  default     = 3
}

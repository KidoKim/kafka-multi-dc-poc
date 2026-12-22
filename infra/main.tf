data "aws_availability_zones" "available" {
  state = "available"
}

locals {
  azs = slice(data.aws_availability_zones.available.names, 0, 3)
  # DC1/DC2 = 서로 다른 VPC + 서로 다른 EKS 클러스터. peer는 상대 DC.
  dcs = {
    dc1 = { cidr = "10.10.0.0/16", peer = "dc2" }
    dc2 = { cidr = "10.20.0.0/16", peer = "dc1" }
  }
}

module "vpc" {
  source   = "terraform-aws-modules/vpc/aws"
  version  = "~> 5.16"
  for_each = local.dcs

  name            = "${var.name}-${each.key}"
  cidr            = each.value.cidr
  azs             = local.azs
  private_subnets = [for i in range(3) : cidrsubnet(each.value.cidr, 4, i)]
  public_subnets  = [for i in range(3) : cidrsubnet(each.value.cidr, 8, 48 + i)]

  enable_nat_gateway = true
  single_nat_gateway = true # shortcut: NAT 1개(AZ 장애 시 외부 통신 끊김), 운영 구성이면 AZ별 NAT

  # internal NLB(관찰 스택 노출)가 private 서브넷을 찾을 수 있도록
  private_subnet_tags = { "kubernetes.io/role/internal-elb" = 1 }
  public_subnet_tags  = { "kubernetes.io/role/elb" = 1 }
}

# DC 간 전용선 역할: VPC peering + private 라우팅
resource "aws_vpc_peering_connection" "dc" {
  vpc_id      = module.vpc["dc1"].vpc_id
  peer_vpc_id = module.vpc["dc2"].vpc_id
  auto_accept = true
  tags        = { Name = "${var.name}-dc1-dc2" }
}

resource "aws_route" "to_peer" {
  for_each = local.dcs

  route_table_id            = module.vpc[each.key].private_route_table_ids[0] # single_nat_gateway → private RT 1개
  destination_cidr_block    = local.dcs[each.value.peer].cidr
  vpc_peering_connection_id = aws_vpc_peering_connection.dc.id
}

# EBS CSI 드라이버 권한: EKS Pod Identity (IRSA는 for_each 모듈 간 순환 참조가 생겨 사용하지 않음)
resource "aws_iam_role" "ebs_csi" {
  for_each = local.dcs
  name     = "${var.name}-${each.key}-ebs-csi"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "pods.eks.amazonaws.com" }
      Action    = ["sts:AssumeRole", "sts:TagSession"]
    }]
  })
}

resource "aws_iam_role_policy_attachment" "ebs_csi" {
  for_each   = local.dcs
  role       = aws_iam_role.ebs_csi[each.key].name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonEBSCSIDriverPolicy"
}

module "eks" {
  source   = "terraform-aws-modules/eks/aws"
  version  = "~> 20.31"
  for_each = local.dcs

  cluster_name    = "${var.name}-${each.key}"
  cluster_version = var.kubernetes_version

  cluster_endpoint_public_access           = true
  cluster_endpoint_public_access_cidrs     = var.admin_cidrs
  enable_cluster_creator_admin_permissions = true

  vpc_id     = module.vpc[each.key].vpc_id
  subnet_ids = module.vpc[each.key].private_subnets

  cluster_addons = {
    coredns                = {}
    kube-proxy             = {}
    vpc-cni                = { before_compute = true }
    eks-pod-identity-agent = { before_compute = true }
    aws-ebs-csi-driver = {
      pod_identity_association = [{
        role_arn        = aws_iam_role.ebs_csi[each.key].arn
        service_account = "ebs-csi-controller-sa"
      }]
    }
  }

  eks_managed_node_groups = {
    default = {
      instance_types = var.node_instance_types
      min_size       = var.node_count
      max_size       = var.node_count + 3
      desired_size   = var.node_count
    }
  }

  # 상대 DC의 MM2·Alloy가 이 DC의 Kafka NodePort / internal NLB(→NodePort)로 접근
  node_security_group_additional_rules = {
    peer_nodeports = {
      description = "NodePort from peer DC"
      protocol    = "tcp"
      from_port   = 30000
      to_port     = 32767
      type        = "ingress"
      cidr_blocks = [local.dcs[each.value.peer].cidr]
    }
  }
}

resource "aws_ecr_repository" "app" {
  name         = "${var.name}-app"
  force_delete = true # 테스트 환경: destroy 시 이미지째 삭제
}

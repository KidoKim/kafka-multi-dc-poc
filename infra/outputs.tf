output "region" {
  value = var.region
}

output "cluster_names" {
  value = { for k, m in module.eks : k => m.cluster_name }
}

output "ecr_repository_url" {
  value = aws_ecr_repository.app.repository_url
}
